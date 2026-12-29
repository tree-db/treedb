package objstore_test

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	treedb "treedb.dev"
	"treedb.dev/objstore"
)

func runListBackendSuite(t *testing.T, name string, b objstore.Backend, lb objstore.ListBackend) {
	t.Helper()
	ctx := context.Background()

	keys := []string{
		"tenant-a/manifest.json",
		"tenant-a/objects/aa/seg1.log",
		"tenant-a/objects/bb/seg2.log",
		"tenant-a/snapshots/s1/manifest.json",
		"tenant-a/snapshots/s2/manifest.json",
		"tenant-a2/manifest.json",
		"tenant-b/manifest.json",
	}
	for _, k := range keys {
		if err := b.Put(ctx, k, []byte("body:"+k), "application/octet-stream"); err != nil {
			t.Fatalf("%s: Put(%q): %v", name, k, err)
		}
	}

	collectAll := func(prefix string, maxKeys int) ([]objstore.ObjectEntry, int) {
		var (
			all    []objstore.ObjectEntry
			cursor string
			pages  int
		)
		for {
			page, err := lb.List(ctx, prefix, cursor, maxKeys)
			if err != nil {
				t.Fatalf("%s: List(prefix=%q, cursor=%q, max=%d): %v", name, prefix, cursor, maxKeys, err)
			}
			pages++
			all = append(all, page.Objects...)
			if !page.Truncated {
				if page.NextCursor != "" {
					t.Fatalf("%s: expected empty NextCursor when Truncated=false, got %q", name, page.NextCursor)
				}
				break
			}
			if page.NextCursor == "" {
				t.Fatalf("%s: expected non-empty NextCursor when Truncated=true", name)
			}
			cursor = page.NextCursor
		}
		return all, pages
	}

	// Trailing-slash prefix excludes sibling "tenant-a2/".
	gotA, pagesA := collectAll("tenant-a/", 2)
	if pagesA != 3 {
		t.Fatalf("%s: expected 3 pages for 5 keys at maxKeys=2, got %d", name, pagesA)
	}
	wantA := []string{
		"tenant-a/manifest.json",
		"tenant-a/objects/aa/seg1.log",
		"tenant-a/objects/bb/seg2.log",
		"tenant-a/snapshots/s1/manifest.json",
		"tenant-a/snapshots/s2/manifest.json",
	}
	if len(gotA) != len(wantA) {
		t.Fatalf("%s: tenant-a/ count=%d want %d (%+v)", name, len(gotA), len(wantA), gotA)
	}
	for i, wantKey := range wantA {
		if gotA[i].Key != wantKey {
			t.Fatalf("%s: tenant-a/[%d] key=%q want %q", name, i, gotA[i].Key, wantKey)
		}
		if gotA[i].Size != int64(len("body:"+wantKey)) || gotA[i].ETag == "" || gotA[i].LastModified.IsZero() {
			t.Fatalf("%s: tenant-a/[%d] incomplete entry: %+v", name, i, gotA[i])
		}
	}

	// Non-trailing prefix "tenant-a" matches BOTH "tenant-a/..." AND "tenant-a2/...".
	gotNoSlash, pagesNoSlash := collectAll("tenant-a", 3)
	if pagesNoSlash != 2 {
		t.Fatalf("%s: expected 2 pages for 6 keys at maxKeys=3 (exact multiple), got %d", name, pagesNoSlash)
	}
	if len(gotNoSlash) != 6 {
		t.Fatalf("%s: tenant-a (no slash) count=%d want 6", name, len(gotNoSlash))
	}

	// Empty prefix lists all 7 keys sorted.
	gotAll, _ := collectAll("", 100)
	if len(gotAll) != len(keys) {
		t.Fatalf("%s: empty prefix count=%d want %d", name, len(gotAll), len(keys))
	}
	for i := 1; i < len(gotAll); i++ {
		if gotAll[i-1].Key >= gotAll[i].Key {
			t.Fatalf("%s: keys not strictly sorted: %q >= %q", name, gotAll[i-1].Key, gotAll[i].Key)
		}
	}

	// Missing prefix returns empty page, nil error.
	emptyPage, err := lb.List(ctx, "does-not-exist/", "", 10)
	if err != nil {
		t.Fatalf("%s: List missing prefix err=%v", name, err)
	}
	if len(emptyPage.Objects) != 0 || emptyPage.Truncated || emptyPage.NextCursor != "" {
		t.Fatalf("%s: unexpected emptyPage: %+v", name, emptyPage)
	}
}

// s3ListMockServer wraps a MemoryBackend and serves S3 ListObjectsV2 XML +
// standard GET/PUT/HEAD/DELETE endpoints, validating SigV4 auth headers.
type s3ListMockServer struct {
	mb          *objstore.MemoryBackend
	requireAuth bool
	mu          sync.Mutex
	seenQueries []string
	seenAuths   []string
}

func (s *s3ListMockServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if s.requireAuth && !strings.HasPrefix(r.Header.Get("Authorization"), "AWS4-HMAC-SHA256 ") {
		http.Error(w, "missing SigV4", http.StatusForbidden)
		return
	}
	ctx := r.Context()

	if r.Method == http.MethodGet && r.URL.Query().Get("list-type") == "2" {
		s.mu.Lock()
		s.seenQueries = append(s.seenQueries, r.URL.RawQuery)
		s.seenAuths = append(s.seenAuths, r.Header.Get("Authorization"))
		s.mu.Unlock()

		prefix := r.URL.Query().Get("prefix")
		token := r.URL.Query().Get("continuation-token")
		// Decode synthetic token containing +, /, = to verify SigV4 query encoding!
		cursor := ""
		if token != "" {
			cursor = strings.TrimPrefix(token, "tok+v2/=")
		}
		maxKeys := 1000
		if rawMax := r.URL.Query().Get("max-keys"); rawMax != "" {
			if n, err := strconv.Atoi(rawMax); err == nil && n > 0 {
				maxKeys = n
			}
		}
		page, err := s.mb.List(ctx, prefix, cursor, maxKeys)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		type contentsXML struct {
			Key          string `xml:"Key"`
			LastModified string `xml:"LastModified"`
			ETag         string `xml:"ETag"`
			Size         int64  `xml:"Size"`
			StorageClass string `xml:"StorageClass"`
		}
		type listBucketResultXML struct {
			XMLName               xml.Name      `xml:"ListBucketResult"`
			Xmlns                 string        `xml:"xmlns,attr"`
			Name                  string        `xml:"Name"`
			Prefix                string        `xml:"Prefix"`
			KeyCount              int           `xml:"KeyCount"`
			MaxKeys               int           `xml:"MaxKeys"`
			IsTruncated           bool          `xml:"IsTruncated"`
			NextContinuationToken string        `xml:"NextContinuationToken,omitempty"`
			Contents              []contentsXML `xml:"Contents"`
		}
		out := listBucketResultXML{
			Xmlns:       "http://s3.amazonaws.com/doc/2006-03-01/",
			Name:        "test-bucket",
			Prefix:      prefix,
			KeyCount:    len(page.Objects),
			MaxKeys:     maxKeys,
			IsTruncated: page.Truncated,
		}
		if page.Truncated {
			out.NextContinuationToken = "tok+v2/=" + page.NextCursor
		}
		for _, obj := range page.Objects {
			out.Contents = append(out.Contents, contentsXML{
				Key:          obj.Key,
				LastModified: obj.LastModified.UTC().Format(time.RFC3339Nano),
				ETag:         obj.ETag,
				Size:         obj.Size,
				StorageClass: "STANDARD",
			})
		}
		rawXML, err := xml.Marshal(out)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(xml.Header))
		_, _ = w.Write(rawXML)
		return
	}

	key := strings.TrimPrefix(r.URL.Path, "/")
	switch r.Method {
	case http.MethodPut:
		var buf bytes.Buffer
		_, _ = buf.ReadFrom(r.Body)
		ct := r.Header.Get("Content-Type")
		var (
			etag string
			err  error
		)
		if inm := strings.TrimSpace(r.Header.Get("If-None-Match")); inm == "*" {
			etag, err = s.mb.PutIfAbsent(ctx, key, buf.Bytes(), ct)
		} else if im := strings.TrimSpace(r.Header.Get("If-Match")); im != "" {
			etag, err = s.mb.PutIfMatch(ctx, key, buf.Bytes(), ct, im)
		} else {
			err = s.mb.Put(ctx, key, buf.Bytes(), ct)
			if err == nil {
				if meta, stErr := s.mb.Stat(ctx, key); stErr == nil {
					etag = meta.ETag
				}
			}
		}
		if errors.Is(err, objstore.ErrPreconditionFailed) {
			w.WriteHeader(http.StatusPreconditionFailed)
			return
		}
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.Header().Set("ETag", etag)
		w.WriteHeader(http.StatusOK)
	case http.MethodGet:
		if rangeHdr := r.Header.Get("Range"); strings.HasPrefix(rangeHdr, "bytes=") {
			parts := strings.SplitN(strings.TrimPrefix(rangeHdr, "bytes="), "-", 2)
			start, err1 := strconv.ParseInt(parts[0], 10, 64)
			end, err2 := strconv.ParseInt(parts[1], 10, 64)
			if err1 != nil || err2 != nil || start < 0 || end < start {
				http.Error(w, "invalid range", http.StatusRequestedRangeNotSatisfiable)
				return
			}
			rr, err := s.mb.GetRangeVerified(ctx, key, start, end-start+1, -1, "")
			if errors.Is(err, objstore.ErrNotFound) {
				http.NotFound(w, r)
				return
			}
			if err != nil {
				http.Error(w, err.Error(), http.StatusRequestedRangeNotSatisfiable)
				return
			}
			actualEnd := start + int64(len(rr.Data)) - 1
			w.Header().Set("ETag", rr.ETag)
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, actualEnd, rr.TotalSize))
			w.Header().Set("Content-Length", strconv.Itoa(len(rr.Data)))
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(rr.Data)
			return
		}
		data, err := s.mb.Get(ctx, key)
		if errors.Is(err, objstore.ErrNotFound) {
			http.NotFound(w, r)
			return
		}
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		meta, _ := s.mb.Stat(ctx, key)
		w.Header().Set("ETag", meta.ETag)
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(data)
	case http.MethodHead:
		meta, err := s.mb.Stat(ctx, key)
		if errors.Is(err, objstore.ErrNotFound) {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("ETag", meta.ETag)
		w.Header().Set("Content-Length", strconv.FormatInt(meta.Size, 10))
		w.WriteHeader(http.StatusOK)
	case http.MethodDelete:
		_ = s.mb.Delete(ctx, key)
		w.WriteHeader(http.StatusNoContent)
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func TestListBackend_MemoryFSHTTPAndSigV4ListObjectsV2(t *testing.T) {
	t.Run("MemoryBackend", func(t *testing.T) {
		mb := objstore.NewMemoryBackend()
		runListBackendSuite(t, "MemoryBackend", mb, mb)
	})

	t.Run("FSBackend_SkipsTempFiles", func(t *testing.T) {
		root := t.TempDir()
		fb, err := objstore.NewFSBackend(root)
		if err != nil {
			t.Fatalf("NewFSBackend: %v", err)
		}
		// Seed a stray .objstore-*.tmp file that must never appear in List output.
		tmpDir := filepath.Join(root, "tenant-a")
		if err := os.MkdirAll(tmpDir, 0o755); err != nil {
			t.Fatalf("MkdirAll: %v", err)
		}
		if err := os.WriteFile(filepath.Join(tmpDir, ".objstore-12345.tmp"), []byte("partial"), 0o644); err != nil {
			t.Fatalf("WriteFile tmp: %v", err)
		}
		runListBackendSuite(t, "FSBackend", fb, fb)
	})

	t.Run("FSBackend_FilePrefixENOTDIRAndLazyPage2", func(t *testing.T) {
		ctx := context.Background()
		root := t.TempDir()
		fb, err := objstore.NewFSBackend(root)
		if err != nil {
			t.Fatalf("NewFSBackend: %v", err)
		}
		// Listing beneath a regular file ("a/missing/") hits ENOTDIR on Unix
		// and must return an empty ListPage cleanly rather than an error.
		if err := fb.Put(ctx, "a", []byte("regular-file"), "text/plain"); err != nil {
			t.Fatalf("Put a: %v", err)
		}
		emptyPage, err := fb.List(ctx, "a/missing/", "", 10)
		if err != nil || len(emptyPage.Objects) != 0 || emptyPage.Truncated {
			t.Fatalf("List under regular file prefix: page=%+v err=%v", emptyPage, err)
		}

		// Page 1 (maxKeys=1) MUST NOT open page 2's file ("p/b"), so an
		// unreadable file on page 2 never causes page 1 to fail.
		if err := fb.Put(ctx, "p/a", []byte("alpha"), "text/plain"); err != nil {
			t.Fatalf("Put p/a: %v", err)
		}
		if err := fb.Put(ctx, "p/b", []byte("bravo"), "text/plain"); err != nil {
			t.Fatalf("Put p/b: %v", err)
		}
		bPath := filepath.Join(root, "p", "b")
		if err := os.Chmod(bPath, 0o000); err != nil {
			t.Skipf("chmod 000 unsupported: %v", err)
		}
		defer func() { _ = os.Chmod(bPath, 0o644) }()
		if f, openErr := os.Open(bPath); openErr == nil {
			_ = f.Close()
			t.Skip("running with privilege that bypasses chmod 000")
		}
		page1, err := fb.List(ctx, "p/", "", 1)
		if err != nil {
			t.Fatalf("List page 1 with unreadable page 2 file failed: %v", err)
		}
		if len(page1.Objects) != 1 || page1.Objects[0].Key != "p/a" || !page1.Truncated || page1.NextCursor != "p/a" {
			t.Fatalf("unexpected page 1 result: %+v", page1)
		}
	})

	t.Run("FSBackend_SymlinkedRoot", func(t *testing.T) {
		realRoot := filepath.Join(t.TempDir(), "real-root")
		if err := os.MkdirAll(realRoot, 0o755); err != nil {
			t.Fatalf("MkdirAll: %v", err)
		}
		linkRoot := filepath.Join(t.TempDir(), "symlink-root")
		if err := os.Symlink(realRoot, linkRoot); err != nil {
			t.Skipf("symlinks unsupported: %v", err)
		}
		fb, err := objstore.NewFSBackend(linkRoot)
		if err != nil {
			t.Fatalf("NewFSBackend symlink: %v", err)
		}
		runListBackendSuite(t, "FSBackend(symlink)", fb, fb)
	})

	t.Run("HTTPBackend_S3ListObjectsV2_WithSigV4", func(t *testing.T) {
		mock := &s3ListMockServer{
			mb:          objstore.NewMemoryBackend(),
			requireAuth: true,
		}
		srv := httptest.NewServer(mock)
		defer srv.Close()

		hb, err := objstore.NewS3SigV4Backend(srv.URL, objstore.SigV4Config{
			AccessKeyID:     "AKIA_LIST",
			SecretAccessKey: "SECRET_LIST",
			Region:          "us-east-1",
		}, srv.Client(), nil)
		if err != nil {
			t.Fatalf("NewS3SigV4Backend: %v", err)
		}
		runListBackendSuite(t, "HTTPBackend+SigV4", hb, hb)

		mock.mu.Lock()
		defer mock.mu.Unlock()
		foundEncodedToken := false
		for _, q := range mock.seenQueries {
			if strings.Contains(q, "list-type=2") && strings.Contains(q, "continuation-token=tok%2Bv2%2F%3D") {
				foundEncodedToken = true
			}
		}
		if !foundEncodedToken {
			t.Fatalf("expected RFC 3986 encoded continuation-token in ListObjectsV2 queries, got: %v", mock.seenQueries)
		}
	})

	t.Run("HTTPBackend_PathStyleBaseURLAndDirectoryMarkers", func(t *testing.T) {
		var (
			mu       sync.Mutex
			seenPath string
			seenAuth string
		)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			seenPath = r.URL.Path
			seenAuth = r.Header.Get("Authorization")
			mu.Unlock()
			if r.URL.Path != "/my-bucket" {
				http.Error(w, "unexpected path: "+r.URL.Path, http.StatusBadRequest)
				return
			}
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <IsTruncated>false</IsTruncated>
  <Contents>
    <Key>tenant-a/</Key>
    <LastModified>2026-12-15T06:00:00Z</LastModified>
    <ETag>&quot;d41d8cd98f00b204e9800998ecf8427e&quot;</ETag>
    <Size>0</Size>
  </Contents>
  <Contents>
    <Key>tenant-a/manifest.json</Key>
    <LastModified>2026-12-15T06:01:00Z</LastModified>
    <ETag>&quot;etag-m&quot;</ETag>
    <Size>128</Size>
  </Contents>
</ListBucketResult>`))
		}))
		defer srv.Close()

		hb, err := objstore.NewS3SigV4Backend(srv.URL+"/my-bucket", objstore.SigV4Config{
			AccessKeyID:     "AKIA_PATH",
			SecretAccessKey: "SECRET_PATH",
			Region:          "us-east-1",
		}, srv.Client(), nil)
		if err != nil {
			t.Fatalf("NewS3SigV4Backend path-style: %v", err)
		}
		page, err := hb.List(context.Background(), "tenant-a/", "", 0)
		if err != nil {
			t.Fatalf("path-style List: %v", err)
		}
		mu.Lock()
		gotPath := seenPath
		gotAuth := seenAuth
		mu.Unlock()
		if gotPath != "/my-bucket" {
			t.Fatalf("path-style List requested path=%q want /my-bucket", gotPath)
		}
		if !strings.HasPrefix(gotAuth, "AWS4-HMAC-SHA256 ") {
			t.Fatalf("expected SigV4 auth header, got %q", gotAuth)
		}
		if len(page.Objects) != 1 || page.Objects[0].Key != "tenant-a/manifest.json" {
			t.Fatalf("expected zero-byte dir marker skipped and 1 object returned, got %+v", page.Objects)
		}
	})

	t.Run("FailoverBackend", func(t *testing.T) {
		primary := objstore.NewMemoryBackend()
		fallback := objstore.NewMemoryBackend()
		fb, err := objstore.NewFailoverBackend(primary, fallback, objstore.FailoverOptions{})
		if err != nil {
			t.Fatalf("NewFailoverBackend: %v", err)
		}
		runListBackendSuite(t, "FailoverBackend", fb, fb)
	})
}

func TestHTTPBackend_ListObjectsV2_XMLAndLimitEdgeCases(t *testing.T) {
	ctx := context.Background()

	t.Run("ErrorXMLRootRejected", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`<Error><Code>AccessDenied</Code></Error>`))
		}))
		defer srv.Close()
		hb := objstore.NewHTTPBackend(srv.URL, srv.Client(), nil)
		if _, err := hb.List(ctx, "", "", 10); err == nil {
			t.Fatal("expected error for non-ListBucketResult XML root")
		}
	})

	t.Run("TruncatedWithoutTokenRejected", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`<ListBucketResult><IsTruncated>true</IsTruncated></ListBucketResult>`))
		}))
		defer srv.Close()
		hb := objstore.NewHTTPBackend(srv.URL, srv.Client(), nil)
		if _, err := hb.List(ctx, "", "", 10); err == nil {
			t.Fatal("expected error when IsTruncated=true without NextContinuationToken")
		}
	})

	t.Run("URLEncodingTypeDecodedAndOpaqueContinuationTokenPreserved", func(t *testing.T) {
		const opaqueToken = " 1ueGcx+PRx1Tr/XY%2BExHnhb== "
		var gotSecondToken string
		reqNum := 0
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			reqNum++
			w.WriteHeader(http.StatusOK)
			if reqNum == 1 {
				_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <EncodingType>url</EncodingType>
  <IsTruncated>true</IsTruncated>
  <NextContinuationToken>` + opaqueToken + `</NextContinuationToken>
  <Contents>
    <Key>dir%2Ffile+name.log</Key>
    <LastModified>2026-12-15T06:30:00.123Z</LastModified>
    <ETag>&quot;abc123&quot;</ETag>
    <Size>42</Size>
  </Contents>
</ListBucketResult>`))
				return
			}
			gotSecondToken = r.URL.Query().Get("continuation-token")
			_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <EncodingType>url</EncodingType>
  <IsTruncated>false</IsTruncated>
</ListBucketResult>`))
		}))
		defer srv.Close()
		hb := objstore.NewHTTPBackend(srv.URL, srv.Client(), nil)
		page1, err := hb.List(ctx, "", "", 10)
		if err != nil {
			t.Fatalf("List page 1 url-encoded: %v", err)
		}
		if len(page1.Objects) != 1 || page1.Objects[0].Key != "dir/file name.log" || page1.Objects[0].ETag != `"abc123"` || page1.Objects[0].Size != 42 {
			t.Fatalf("unexpected decoded entry: %+v", page1.Objects)
		}
		if !page1.Truncated || page1.NextCursor != opaqueToken {
			t.Fatalf("opaque NextContinuationToken was mutated: got %q want %q", page1.NextCursor, opaqueToken)
		}
		if _, err := hb.List(ctx, "", page1.NextCursor, 10); err != nil {
			t.Fatalf("List page 2 with opaque token: %v", err)
		}
		if gotSecondToken != opaqueToken {
			t.Fatalf("server received continuation-token=%q want %q", gotSecondToken, opaqueToken)
		}
	})

	t.Run("StrictIsTruncatedParsing", func(t *testing.T) {
		for _, tc := range []struct {
			name          string
			body          string
			wantErr       bool
			wantTruncated bool
			wantCursor    string
		}{
			{
				name:    "MalformedValueRejected",
				body:    `<ListBucketResult><IsTruncated>tru</IsTruncated><NextContinuationToken>tok</NextContinuationToken></ListBucketResult>`,
				wantErr: true,
			},
			{
				name:    "MalformedValueWithoutTokenRejected",
				body:    `<ListBucketResult><IsTruncated>tru</IsTruncated></ListBucketResult>`,
				wantErr: true,
			},
			{
				name:    "TrailingGarbageAfterCloseTagRejected",
				body:    `<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult><Error/>`,
				wantErr: true,
			},
			{
				name:          "NumericOneAccepted",
				body:          `<ListBucketResult><IsTruncated>1</IsTruncated><NextContinuationToken>tok-1</NextContinuationToken></ListBucketResult>`,
				wantTruncated: true,
				wantCursor:    "tok-1",
			},
			{
				name:          "NumericZeroAccepted",
				body:          `<ListBucketResult><IsTruncated>0</IsTruncated></ListBucketResult>`,
				wantTruncated: false,
				wantCursor:    "",
			},
			{
				name:    "MissingIsTruncatedWithoutTokenRejected",
				body:    `<ListBucketResult></ListBucketResult>`,
				wantErr: true,
			},
			{
				name:    "MissingIsTruncatedWithTokenRejected",
				body:    `<ListBucketResult><NextContinuationToken>dangling</NextContinuationToken></ListBucketResult>`,
				wantErr: true,
			},
			{
				name:    "FalseIsTruncatedWithTokenRejected",
				body:    `<ListBucketResult><IsTruncated>false</IsTruncated><NextContinuationToken>dangling</NextContinuationToken></ListBucketResult>`,
				wantErr: true,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					w.WriteHeader(http.StatusOK)
					_, _ = w.Write([]byte(tc.body))
				}))
				defer srv.Close()
				hb := objstore.NewHTTPBackend(srv.URL, srv.Client(), nil)
				page, err := hb.List(ctx, "", "", 10)
				if tc.wantErr {
					if err == nil {
						t.Fatalf("expected error for %s, got page=%+v", tc.name, page)
					}
					return
				}
				if err != nil {
					t.Fatalf("unexpected error for %s: %v", tc.name, err)
				}
				if page.Truncated != tc.wantTruncated || page.NextCursor != tc.wantCursor {
					t.Fatalf("%s: got truncated=%v cursor=%q want truncated=%v cursor=%q", tc.name, page.Truncated, page.NextCursor, tc.wantTruncated, tc.wantCursor)
				}
			})
		}
	})

	t.Run("ResponseSizeLimitEnforced", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`<ListBucketResult>`))
			chunk := []byte(`<Contents><Key>` + strings.Repeat("k", 64<<10) + `</Key><Size>1</Size><ETag>&quot;a&quot;</ETag></Contents>`)
			// Emit > 32 MiB cleanly without buffering the whole response in test.
			for written := 0; written < (33 << 20); written += len(chunk) {
				if _, err := w.Write(chunk); err != nil {
					return
				}
			}
			_, _ = w.Write([]byte(`</ListBucketResult>`))
		}))
		defer srv.Close()
		hb := objstore.NewHTTPBackend(srv.URL, srv.Client(), nil)
		if _, err := hb.List(ctx, "", "", 1000); err == nil || !strings.Contains(err.Error(), "limit") {
			t.Fatalf("expected response size limit error, got %v", err)
		}
	})
}

type minimalOnlyBackend struct {
	objstore.Backend
}

func (m *minimalOnlyBackend) Put(ctx context.Context, key string, data []byte, ct string) error {
	return m.Backend.Put(ctx, key, data, ct)
}
func (m *minimalOnlyBackend) Get(ctx context.Context, key string) ([]byte, error) {
	return m.Backend.Get(ctx, key)
}
func (m *minimalOnlyBackend) GetRange(ctx context.Context, key string, off, length int64) ([]byte, error) {
	return m.Backend.GetRange(ctx, key, off, length)
}
func (m *minimalOnlyBackend) Stat(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	return m.Backend.Stat(ctx, key)
}

type gcTestEnv struct {
	mb     *objstore.MemoryBackend
	prefix string
	now    time.Time
}

func (e *gcTestEnv) putAt(t *testing.T, relKey string, data []byte, ts time.Time) string {
	t.Helper()
	e.mb.SetNow(func() time.Time { return ts })
	fullKey := relKey
	if e.prefix != "" {
		fullKey = e.prefix + "/" + relKey
	}
	if err := e.mb.Put(context.Background(), fullKey, data, "application/octet-stream"); err != nil {
		t.Fatalf("Put %q: %v", fullKey, err)
	}
	return fullKey
}

func (e *gcTestEnv) publishSyntheticSnapshot(t *testing.T, snapID string, createdAt, uploadedAt time.Time, segPayloads map[string][]byte, assetPayloads map[string][]byte, makeLive bool) *objstore.SnapshotManifest {
	t.Helper()
	ctx := context.Background()
	e.mb.SetNow(func() time.Time { return uploadedAt })

	var segs []objstore.RemoteObjectRef
	segNames := make([]string, 0, len(segPayloads))
	for name := range segPayloads {
		segNames = append(segNames, name)
	}
	sort.Strings(segNames)
	for _, relPath := range segNames {
		data := segPayloads[relPath]
		sha := testSHA256(data)
		objRel := fmt.Sprintf("objects/%s/%s/%s", sha[:2], sha, filepath.Base(relPath))
		e.putAt(t, objRel, data, uploadedAt)
		segs = append(segs, objstore.RemoteObjectRef{
			Path:      relPath,
			ObjectKey: objRel,
			Bytes:     int64(len(data)),
			SHA256:    sha,
		})
	}

	var assets []objstore.RemoteObjectRef
	assetNames := make([]string, 0, len(assetPayloads))
	for name := range assetPayloads {
		assetNames = append(assetNames, name)
	}
	sort.Strings(assetNames)
	for _, relPath := range assetNames {
		data := assetPayloads[relPath]
		sha := testSHA256(data)
		objRel := fmt.Sprintf("objects/%s/%s/%s", sha[:2], sha, filepath.Base(relPath))
		e.putAt(t, objRel, data, uploadedAt)
		assets = append(assets, objstore.RemoteObjectRef{
			Path:      relPath,
			ObjectKey: objRel,
			Bytes:     int64(len(data)),
			SHA256:    sha,
		})
	}

	metaBytes := []byte("meta-archive-for-" + snapID)
	metaRel := fmt.Sprintf("snapshots/%s/meta.tar.zst", snapID)
	e.putAt(t, metaRel, metaBytes, uploadedAt)

	m := &objstore.SnapshotManifest{
		SchemaVersion:      objstore.SnapshotManifestSchemaVersion,
		SnapshotID:         snapID,
		CreatedAtUTC:       createdAt.UTC().Format(time.RFC3339),
		MetaFile:           metaRel,
		MetaSHA256:         testSHA256(metaBytes),
		MetaBytes:          int64(len(metaBytes)),
		BlockSize:          objstore.DefaultBlockSize,
		RemoteSegments:     segs,
		RemoteColumnAssets: assets,
	}
	raw, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		t.Fatalf("marshal manifest %s: %v", snapID, err)
	}
	raw = append(raw, '\n')
	e.putAt(t, fmt.Sprintf("snapshots/%s/manifest.json", snapID), raw, uploadedAt)
	if makeLive {
		e.putAt(t, "manifest.json", raw, uploadedAt)
	}
	_ = ctx
	return m
}

func (e *gcTestEnv) exists(relKey string) bool {
	fullKey := relKey
	if e.prefix != "" {
		fullKey = e.prefix + "/" + relKey
	}
	_, err := e.mb.Stat(context.Background(), fullKey)
	return err == nil
}

func TestGarbageCollectRemote_FailClosedCases(t *testing.T) {
	ctx := context.Background()

	// 1. Backend without ListBackend / DeleteBackend fails closed.
	base := objstore.NewMemoryBackend()
	minimal := &minimalOnlyBackend{Backend: base}
	if _, err := objstore.GarbageCollectRemote(ctx, minimal, "p", objstore.GCOptions{}); err == nil {
		t.Fatal("expected GarbageCollectRemote to fail closed for backend without List/Delete")
	}
	// FailoverBackend wrapping minimal primary also fails closed.
	fb, err := objstore.NewFailoverBackend(minimal, minimal, objstore.FailoverOptions{})
	if err != nil {
		t.Fatalf("NewFailoverBackend: %v", err)
	}
	if _, err := objstore.GarbageCollectRemote(ctx, fb, "p", objstore.GCOptions{}); err == nil {
		t.Fatal("expected GarbageCollectRemote to fail closed for FailoverBackend with minimal primary")
	}

	// 2. Missing live manifest.json aborts with 0 deletions.
	mb := objstore.NewMemoryBackend()
	_ = mb.Put(ctx, "p/objects/aa/orphan.log", []byte("orphan"), "application/octet-stream")
	if _, err := objstore.GarbageCollectRemote(ctx, mb, "p", objstore.GCOptions{}); err == nil {
		t.Fatal("expected GarbageCollectRemote to fail closed when manifest.json is missing")
	}
	if _, err := mb.Stat(ctx, "p/objects/aa/orphan.log"); err != nil {
		t.Fatalf("orphan object must NOT be deleted when live manifest is missing: %v", err)
	}

	// 3. Corrupt live manifest.json aborts with 0 deletions.
	_ = mb.Put(ctx, "p/manifest.json", []byte("{not-json"), "application/json")
	if _, err := objstore.GarbageCollectRemote(ctx, mb, "p", objstore.GCOptions{}); err == nil {
		t.Fatal("expected GarbageCollectRemote to fail closed on corrupt manifest.json")
	}
	if _, err := mb.Stat(ctx, "p/objects/aa/orphan.log"); err != nil {
		t.Fatalf("orphan object must NOT be deleted when live manifest is corrupt: %v", err)
	}

	// 4. Schema-invalid live manifest.json aborts with 0 deletions.
	_ = mb.Put(ctx, "p/manifest.json", []byte(`{"schema_version":999,"snapshot_id":"s1"}`), "application/json")
	if _, err := objstore.GarbageCollectRemote(ctx, mb, "p", objstore.GCOptions{}); err == nil {
		t.Fatal("expected GarbageCollectRemote to fail closed on invalid schema_version")
	}
	if _, err := mb.Stat(ctx, "p/objects/aa/orphan.log"); err != nil {
		t.Fatalf("orphan object must NOT be deleted when live manifest fails validation: %v", err)
	}

	// 5. Negative option durations/limits fail closed.
	env := &gcTestEnv{mb: objstore.NewMemoryBackend(), prefix: "", now: time.Now().UTC()}
	env.publishSyntheticSnapshot(t, "snap-valid", env.now.Add(-time.Hour), env.now.Add(-time.Hour), nil, nil, true)
	if _, err := objstore.GarbageCollectRemote(ctx, env.mb, "", objstore.GCOptions{MinObjectAge: -time.Second}); err == nil {
		t.Fatal("expected error for negative MinObjectAge")
	}
	if _, err := objstore.GarbageCollectRemote(ctx, env.mb, "", objstore.GCOptions{MinRetentionAge: -time.Second}); err == nil {
		t.Fatal("expected error for negative MinRetentionAge")
	}
	if _, err := objstore.GarbageCollectRemote(ctx, env.mb, "", objstore.GCOptions{MaxDeletes: -1}); err == nil {
		t.Fatal("expected error for negative MaxDeletes")
	}

	// 6. Corrupt versioned snapshot manifest under snapshots/ fails closed with 0 deletions!
	env.putAt(t, "objects/aa/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/orphan.log", []byte("orphan"), env.now.Add(-2*time.Hour))
	env.putAt(t, "snapshots/snap-corrupt/manifest.json", []byte("{corrupt"), env.now.Add(-2*time.Hour))
	if _, err := objstore.GarbageCollectRemote(ctx, env.mb, "", objstore.GCOptions{KeepRecentSnapshots: 1}); err == nil {
		t.Fatal("expected GarbageCollectRemote to fail closed on corrupt versioned snapshot manifest")
	}
	if !env.exists("objects/aa/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/orphan.log") {
		t.Fatal("orphan object must NOT be deleted when a versioned manifest is corrupt")
	}

	// 7. Empty prefix ("") works cleanly once corrupt manifest is removed.
	_ = env.mb.Delete(ctx, "snapshots/snap-corrupt/manifest.json")
	statsEmptyPrefix, err := objstore.GarbageCollectRemote(ctx, env.mb, "", objstore.GCOptions{KeepRecentSnapshots: 1})
	if err != nil {
		t.Fatalf("GC empty prefix: %v", err)
	}
	if statsEmptyPrefix.UnreferencedObjectsDeleted != 1 || env.exists("objects/aa/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/orphan.log") {
		t.Fatalf("GC empty prefix stats=%+v", statsEmptyPrefix)
	}
}

func TestGarbageCollectRemote_RetentionPinningMinAgeDryRunMaxDeletesAndPrefixIsolation(t *testing.T) {
	ctx := context.Background()
	baseNow := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)

	env := &gcTestEnv{
		mb:     objstore.NewMemoryBackend(),
		prefix: "prod/tenant-a",
		now:    baseNow,
	}

	sharedSeg := []byte("shared-segment-referenced-by-s1-and-s4")
	seg1Only := []byte("seg-only-in-snap-1")
	seg2Only := []byte("seg-only-in-snap-2-pinned")
	seg3Only := []byte("seg-only-in-snap-3-recent-age")
	seg4Only := []byte("seg-only-in-snap-4-keep-recent")
	seg5Live := []byte("seg-only-in-snap-5-live")
	asset1Only := []byte("tca-only-in-snap-1")
	asset5Live := []byte("tca-only-in-snap-5")

	// Snap 1: 10h old -> EXPIRED (not live, not pinned, outside KeepRecent=2 and MinRetentionAge=3h).
	m1 := env.publishSyntheticSnapshot(t, "snap-1", baseNow.Add(-10*time.Hour), baseNow.Add(-10*time.Hour),
		map[string][]byte{
			"value_vlog/value-l0-000001.log": sharedSeg,
			"value_vlog/value-l0-000002.log": seg1Only,
		},
		map[string][]byte{
			"column_assets/t/000001.tca": asset1Only,
		}, false)

	// Snap 2: 8h old -> PINNED via PinnedSnapshotIDs.
	m2 := env.publishSyntheticSnapshot(t, "snap-2", baseNow.Add(-8*time.Hour), baseNow.Add(-8*time.Hour),
		map[string][]byte{
			"value_vlog/value-l0-000003.log": seg2Only,
		}, nil, false)

	// Snap 3: 2h old -> retained via MinRetentionAge = 3h.
	m3 := env.publishSyntheticSnapshot(t, "snap-3", baseNow.Add(-2*time.Hour), baseNow.Add(-2*time.Hour),
		map[string][]byte{
			"value_vlog/value-l0-000004.log": seg3Only,
		}, nil, false)

	// Snap 4: 90m old -> retained via KeepRecentSnapshots = 2.
	m4 := env.publishSyntheticSnapshot(t, "snap-4", baseNow.Add(-90*time.Minute), baseNow.Add(-90*time.Minute),
		map[string][]byte{
			"value_vlog/value-l0-000001.log": sharedSeg,
			"value_vlog/value-l0-000005.log": seg4Only,
		}, nil, false)

	// Snap 5: 30m old -> LIVE manifest + retained via KeepRecentSnapshots = 2.
	m5 := env.publishSyntheticSnapshot(t, "snap-5", baseNow.Add(-30*time.Minute), baseNow.Add(-30*time.Minute),
		map[string][]byte{
			"value_vlog/value-l0-000006.log": seg5Live,
		},
		map[string][]byte{
			"column_assets/t/000002.tca": asset5Live,
		}, true)

	// Orphan old object (2h old -> eligible) and orphan in-flight upload (5m old -> protected by MinObjectAge=15m).
	env.putAt(t, "objects/ff/ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff/orphan-old.log", []byte("orphan-old-bytes"), baseNow.Add(-2*time.Hour))
	env.putAt(t, "objects/ee/eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee/inflight-new.log", []byte("inflight-upload-bytes"), baseNow.Add(-5*time.Minute))

	// Sibling prefix object MUST NEVER be touched by GC on "prod/tenant-a".
	env.mb.SetNow(func() time.Time { return baseNow.Add(-24 * time.Hour) })
	if err := env.mb.Put(ctx, "prod/tenant-a-sibling/objects/aa/keep.log", []byte("sibling"), "application/octet-stream"); err != nil {
		t.Fatalf("Put sibling: %v", err)
	}

	opts := objstore.GCOptions{
		KeepRecentSnapshots: 2,
		MinRetentionAge:     3 * time.Hour,
		MinObjectAge:        15 * time.Minute,
		PinnedSnapshotIDs:   []string{"snap-2"},
		Now:                 func() time.Time { return baseNow },
	}

	// 1. DryRun: counts exact deletions & skipped objects without deleting anything!
	dryOpts := opts
	dryOpts.DryRun = true
	dryStats, err := objstore.GarbageCollectRemote(ctx, env.mb, env.prefix, dryOpts)
	if err != nil {
		t.Fatalf("DryRun GC: %v", err)
	}
	if dryStats.SnapshotsScanned != 5 || dryStats.SnapshotsRetained != 4 {
		t.Fatalf("DryRun snapshot counts: %+v want scanned=5 retained=4", dryStats)
	}
	// Expired from snap-1: snapshots/snap-1/manifest.json (1 expired manifest),
	// plus snapshots/snap-1/meta.tar.zst, seg1Only, asset1Only, orphan-old.log = 4 unreferenced objects.
	// Skipped: inflight-new.log (1 SkippedTooNew).
	if dryStats.ExpiredManifestsDeleted != 1 || dryStats.UnreferencedObjectsDeleted != 4 || dryStats.SkippedTooNew != 1 || dryStats.BytesReclaimed <= 0 {
		t.Fatalf("DryRun unexpected stats: %+v", dryStats)
	}
	if !env.exists("snapshots/snap-1/manifest.json") || !env.exists(m1.RemoteSegments[1].ObjectKey) {
		t.Fatal("DryRun deleted objects from backend!")
	}

	// 2. MaxDeletes = 2: deletes expired manifest FIRST (1), plus 1 unreferenced object, leaving 3 unreferenced objects.
	capOpts := opts
	capOpts.MaxDeletes = 2
	capStats, err := objstore.GarbageCollectRemote(ctx, env.mb, env.prefix, capOpts)
	if err != nil {
		t.Fatalf("MaxDeletes=2 GC: %v", err)
	}
	if capStats.ExpiredManifestsDeleted != 1 || capStats.UnreferencedObjectsDeleted != 1 {
		t.Fatalf("MaxDeletes=2 stats=%+v want expired=1 unref=1", capStats)
	}
	if env.exists("snapshots/snap-1/manifest.json") {
		t.Fatal("expired snap-1 manifest must be deleted first under MaxDeletes")
	}

	// 3. Full GC pass cleans up the remaining 3 unreferenced objects.
	fullStats, err := objstore.GarbageCollectRemote(ctx, env.mb, env.prefix, opts)
	if err != nil {
		t.Fatalf("Full GC: %v", err)
	}
	if fullStats.ExpiredManifestsDeleted != 0 || fullStats.UnreferencedObjectsDeleted != 3 || fullStats.SkippedTooNew != 1 {
		t.Fatalf("Full GC stats=%+v want expired=0 unref=3 skipped=1", fullStats)
	}

	// Verify exact survival set:
	mustExist := []string{
		"manifest.json",
		"snapshots/snap-2/manifest.json",
		"snapshots/snap-2/meta.tar.zst",
		m2.RemoteSegments[0].ObjectKey,
		"snapshots/snap-3/manifest.json",
		"snapshots/snap-3/meta.tar.zst",
		m3.RemoteSegments[0].ObjectKey,
		"snapshots/snap-4/manifest.json",
		"snapshots/snap-4/meta.tar.zst",
		m4.RemoteSegments[0].ObjectKey, // sharedSeg shared with expired snap-1!
		m4.RemoteSegments[1].ObjectKey,
		"snapshots/snap-5/manifest.json",
		"snapshots/snap-5/meta.tar.zst",
		m5.RemoteSegments[0].ObjectKey,
		m5.RemoteColumnAssets[0].ObjectKey,
		"objects/ee/eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee/inflight-new.log", // protected by MinObjectAge
	}
	for _, rel := range mustExist {
		if !env.exists(rel) {
			t.Fatalf("expected live/protected object %q to survive GC", rel)
		}
	}

	mustBeDeleted := []string{
		"snapshots/snap-1/manifest.json",
		"snapshots/snap-1/meta.tar.zst",
		m1.RemoteSegments[1].ObjectKey,
		m1.RemoteColumnAssets[0].ObjectKey,
		"objects/ff/ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff/orphan-old.log",
	}
	for _, rel := range mustBeDeleted {
		if env.exists(rel) {
			t.Fatalf("expected expired/unreferenced object %q to be deleted by GC", rel)
		}
	}

	// Sibling prefix must be untouched.
	if _, err := env.mb.Stat(ctx, "prod/tenant-a-sibling/objects/aa/keep.log"); err != nil {
		t.Fatalf("sibling prefix object was disturbed by GC: %v", err)
	}

	// 4. Advance clock past MinObjectAge: previously in-flight orphan is now reclaimed!
	laterOpts := opts
	laterOpts.Now = func() time.Time { return baseNow.Add(30 * time.Minute) }
	laterStats, err := objstore.GarbageCollectRemote(ctx, env.mb, env.prefix, laterOpts)
	if err != nil {
		t.Fatalf("Later GC: %v", err)
	}
	if laterStats.UnreferencedObjectsDeleted != 1 || laterStats.SkippedTooNew != 0 {
		t.Fatalf("Later GC stats=%+v want unref=1 skipped=0", laterStats)
	}
	if env.exists("objects/ee/eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee/inflight-new.log") {
		t.Fatal("aged-out orphan should have been reclaimed")
	}
}

func TestGarbageCollectRemote_LiveRollbackProtectionAndTooNewManifestProtection(t *testing.T) {
	ctx := context.Background()
	baseNow := time.Date(2026, 12, 15, 14, 0, 0, 0, time.UTC)
	env := &gcTestEnv{
		mb:     objstore.NewMemoryBackend(),
		prefix: "rollback-test",
		now:    baseNow,
	}

	// Snap 1 is OLDEST (5h old), but live manifest.json is rolled back to snap-1!
	m1 := env.publishSyntheticSnapshot(t, "snap-1", baseNow.Add(-5*time.Hour), baseNow.Add(-5*time.Hour),
		map[string][]byte{"value_vlog/value-l0-000001.log": []byte("live-rollback-seg")}, nil, true)
	// Snap 2 is 4h old, uploaded 2m ago (within MinObjectAge=10m) -> expired by KeepRecent=1,
	// but its manifest is too new so BOTH its manifest AND its referenced segment must stay!
	m2 := env.publishSyntheticSnapshot(t, "snap-2", baseNow.Add(-4*time.Hour), baseNow.Add(-2*time.Minute),
		map[string][]byte{"value_vlog/value-l0-000002.log": []byte("too-new-expired-snap-seg")}, nil, false)
	// Snap 3 is newest (1h old) -> retained by KeepRecentSnapshots=1.
	m3 := env.publishSyntheticSnapshot(t, "snap-3", baseNow.Add(-1*time.Hour), baseNow.Add(-1*time.Hour),
		map[string][]byte{"value_vlog/value-l0-000003.log": []byte("newest-seg")}, nil, false)

	stats, err := objstore.GarbageCollectRemote(ctx, env.mb, env.prefix, objstore.GCOptions{
		KeepRecentSnapshots: 1,
		MinObjectAge:        10 * time.Minute,
		Now:                 func() time.Time { return baseNow },
	})
	if err != nil {
		t.Fatalf("GC rollback test: %v", err)
	}
	if stats.SnapshotsRetained != 2 || stats.ExpiredManifestsDeleted != 0 || stats.UnreferencedObjectsDeleted != 0 || stats.SkippedTooNew != 1 {
		t.Fatalf("unexpected rollback/too-new stats: %+v", stats)
	}
	for _, key := range []string{
		"snapshots/snap-1/manifest.json", m1.RemoteSegments[0].ObjectKey,
		"snapshots/snap-2/manifest.json", m2.RemoteSegments[0].ObjectKey,
		"snapshots/snap-3/manifest.json", m3.RemoteSegments[0].ObjectKey,
	} {
		if !env.exists(key) {
			t.Fatalf("expected %q to survive rollback + too-new manifest protection", key)
		}
	}
}

func TestGarbageCollectRemote_EndToEndFSAndHTTPWithRealTreeDB(t *testing.T) {
	ctx := context.Background()

	runE2E := func(t *testing.T, name string, backend objstore.Backend) {
		t.Helper()
		srcDir := t.TempDir()
		opts := treedb.OptionsFor(treedb.ProfileDurable, srcDir)
		opts.IndexOuterLeavesInValueLog = true
		opts.ValueLog.PointerThreshold = 64

		const prefix = "e2e/gc"
		wantLatest := make(map[string][]byte)
		var manifests []*objstore.SnapshotManifest

		for step := 1; step <= 4; step++ {
			d, err := treedb.Open(opts)
			if err != nil {
				t.Fatalf("%s: Open step %d: %v", name, step, err)
			}
			b := d.NewBatch()
			for i := 0; i < 32; i++ {
				k := fmt.Sprintf("step-%d-key-%03d", step, i)
				v := []byte(fmt.Sprintf("step-%d-val-%03d-%s", step, i, strings.Repeat("gc-payload-", 12)))
				wantLatest[k] = v
				if err := b.Set([]byte(k), v); err != nil {
					_ = d.Close()
					t.Fatalf("%s: Set: %v", name, err)
				}
			}
			if err := b.WriteSync(); err != nil {
				_ = d.Close()
				t.Fatalf("%s: WriteSync: %v", name, err)
			}
			_ = b.Close()

			m, err := objstore.PublishSnapshot(ctx, d, srcDir, backend, prefix, objstore.PublishOptions{
				SnapshotID: fmt.Sprintf("snap-00%d", step),
				BlockSize:  16 << 10,
			})
			if err := d.Close(); err != nil {
				t.Fatalf("%s: Close step %d: %v", name, step, err)
			}
			if err != nil {
				t.Fatalf("%s: PublishSnapshot step %d: %v", name, step, err)
			}
			manifests = append(manifests, m)
			// Distinct second-level CreatedAtUTC ordering is preserved by snapID tie-breaker too.
		}

		// Plant an unreferenced orphan object under the prefix.
		orphanKey := prefix + "/objects/00/0000000000000000000000000000000000000000000000000000000000000000/orphan.log"
		if err := backend.Put(ctx, orphanKey, bytes.Repeat([]byte("orphan"), 128), "application/octet-stream"); err != nil {
			t.Fatalf("%s: Put orphan: %v", name, err)
		}

		// KeepRecentSnapshots=2 retains snap-004 and snap-003, expires snap-001 and snap-002 + orphan.
		stats, err := objstore.GarbageCollectRemote(ctx, backend, prefix, objstore.GCOptions{
			KeepRecentSnapshots: 2,
		})
		if err != nil {
			t.Fatalf("%s: GarbageCollectRemote: %v", name, err)
		}
		if stats.SnapshotsScanned != 4 || stats.SnapshotsRetained != 2 || stats.ExpiredManifestsDeleted != 2 || stats.UnreferencedObjectsDeleted < 3 || stats.BytesReclaimed <= 0 {
			t.Fatalf("%s: unexpected GCStats: %+v", name, stats)
		}
		if _, err := backend.Stat(ctx, orphanKey); !errors.Is(err, objstore.ErrNotFound) {
			t.Fatalf("%s: orphan should be deleted, Stat err=%v", name, err)
		}

		// Open live snap-004 AND retained snap-003 to prove ZERO live data loss!
		h4, err := objstore.OpenRemoteSnapshot(ctx, t.TempDir(), backend, prefix, objstore.OpenOptions{})
		if err != nil {
			t.Fatalf("%s: OpenRemoteSnapshot live snap-004: %v", name, err)
		}
		defer func() { _ = h4.Close() }()
		if h4.Manifest.SnapshotID != manifests[3].SnapshotID {
			t.Fatalf("%s: live SnapshotID=%q want %q", name, h4.Manifest.SnapshotID, manifests[3].SnapshotID)
		}
		for k, wantVal := range wantLatest {
			got, err := h4.DB.Get([]byte(k))
			if err != nil || !bytes.Equal(got, wantVal) {
				t.Fatalf("%s: snap-004 Get(%q) mismatch: err=%v", name, k, err)
			}
		}

		h3, err := objstore.OpenRemoteSnapshot(ctx, t.TempDir(), backend, prefix, objstore.OpenOptions{
			ManifestKey: "snapshots/snap-003/manifest.json",
		})
		if err != nil {
			t.Fatalf("%s: OpenRemoteSnapshot retained snap-003: %v", name, err)
		}
		defer func() { _ = h3.Close() }()
		got3, err := h3.DB.Get([]byte("step-3-key-000"))
		if err != nil || !bytes.Equal(got3, wantLatest["step-3-key-000"]) {
			t.Fatalf("%s: snap-003 Get mismatch: err=%v", name, err)
		}
	}

	t.Run("FSBackend", func(t *testing.T) {
		fb, err := objstore.NewFSBackend(t.TempDir())
		if err != nil {
			t.Fatalf("NewFSBackend: %v", err)
		}
		runE2E(t, "FSBackend", fb)
	})

	t.Run("HTTPBackend_S3ListObjectsV2", func(t *testing.T) {
		mock := &s3ListMockServer{mb: objstore.NewMemoryBackend()}
		srv := httptest.NewServer(mock)
		defer srv.Close()
		hb := objstore.NewHTTPBackend(srv.URL, srv.Client(), nil)
		runE2E(t, "HTTPBackend", hb)
	})
}

type failingToggleBackend struct {
	mb      *objstore.MemoryBackend
	mu      sync.Mutex
	failGet error
}

func (b *failingToggleBackend) setFailGet(err error) {
	b.mu.Lock()
	b.failGet = err
	b.mu.Unlock()
}

func (b *failingToggleBackend) Put(ctx context.Context, key string, data []byte, contentType string) error {
	return b.mb.Put(ctx, key, data, contentType)
}

func (b *failingToggleBackend) Get(ctx context.Context, key string) ([]byte, error) {
	b.mu.Lock()
	err := b.failGet
	b.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return b.mb.Get(ctx, key)
}

func (b *failingToggleBackend) GetWithETag(ctx context.Context, key string) ([]byte, string, error) {
	b.mu.Lock()
	err := b.failGet
	b.mu.Unlock()
	if err != nil {
		return nil, "", err
	}
	return b.mb.GetWithETag(ctx, key)
}

func (b *failingToggleBackend) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	return b.mb.GetRange(ctx, key, offset, length)
}

func (b *failingToggleBackend) Stat(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	return b.mb.Stat(ctx, key)
}

func (b *failingToggleBackend) Delete(ctx context.Context, key string) error {
	return b.mb.Delete(ctx, key)
}

func (b *failingToggleBackend) List(ctx context.Context, prefix, cursor string, maxKeys int) (objstore.ListPage, error) {
	return b.mb.List(ctx, prefix, cursor, maxKeys)
}

func (b *failingToggleBackend) PutIfAbsent(ctx context.Context, key string, data []byte, contentType string) (string, error) {
	return b.mb.PutIfAbsent(ctx, key, data, contentType)
}

func (b *failingToggleBackend) PutIfMatch(ctx context.Context, key string, data []byte, contentType, expectedETag string) (string, error) {
	return b.mb.PutIfMatch(ctx, key, data, contentType, expectedETag)
}

func (b *failingToggleBackend) PutReader(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return b.mb.PutReader(ctx, key, r, size, contentType)
}

func TestGarbageCollectRemote_FailoverUsesAuthoritativePrimaryOnly(t *testing.T) {
	ctx := context.Background()
	baseNow := time.Date(2026, 12, 15, 16, 0, 0, 0, time.UTC)

	primary := &failingToggleBackend{mb: objstore.NewMemoryBackend()}
	fallback := objstore.NewMemoryBackend()

	// Primary has active live snap-primary with seg-primary + an old orphan.
	primaryEnv := &gcTestEnv{mb: primary.mb, prefix: "cluster/db", now: baseNow}
	mPrimary := primaryEnv.publishSyntheticSnapshot(t, "snap-primary", baseNow.Add(-1*time.Hour), baseNow.Add(-1*time.Hour),
		map[string][]byte{"value_vlog/value-l0-000001.log": []byte("primary-live-segment")}, nil, true)
	primaryEnv.putAt(t, "objects/aa/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/orphan.log", []byte("orphan"), baseNow.Add(-2*time.Hour))

	// Fallback has a DIVERGENT stale snapshot pointing at a completely different segment!
	fallbackEnv := &gcTestEnv{mb: fallback, prefix: "cluster/db", now: baseNow}
	fallbackEnv.publishSyntheticSnapshot(t, "snap-fallback-stale", baseNow.Add(-5*time.Hour), baseNow.Add(-5*time.Hour),
		map[string][]byte{"value_vlog/value-l0-000009.log": []byte("fallback-stale-segment")}, nil, true)

	fb, err := objstore.NewFailoverBackend(primary, fallback, objstore.FailoverOptions{
		Cooldown:         10 * time.Minute,
		FailureThreshold: 1,
		Now:              func() time.Time { return baseNow },
	})
	if err != nil {
		t.Fatalf("NewFailoverBackend: %v", err)
	}

	// 1. Trip the circuit breaker OPEN via a primary read error.
	errPrimary503 := errors.New("simulated primary 503")
	primary.setFailGet(errPrimary503)
	if _, err := fb.Get(ctx, "cluster/db/manifest.json"); err != nil {
		t.Fatalf("expected failover Get to serve fallback and open circuit: %v", err)
	}
	if !fb.Stats().CircuitOpen {
		t.Fatal("expected failover circuit to be OPEN")
	}

	// 2. While primary Get is still failing, GC MUST fail closed directly on the
	//    authoritative live-pointer manifest read with 0 deletions (must NEVER
	//    bypass Get via embedded getWithETag or read fallback's stale manifest).
	_, gcErr := objstore.GarbageCollectRemote(ctx, fb, "cluster/db", objstore.GCOptions{
		KeepRecentSnapshots: 1,
		Now:                 func() time.Time { return baseNow },
	})
	if !errors.Is(gcErr, errPrimary503) || !strings.Contains(gcErr.Error(), "cluster/db/manifest.json") {
		t.Fatalf("expected GC to fail on authoritative live manifest read with sentinel errPrimary503, got %v", gcErr)
	}
	if !primaryEnv.exists(mPrimary.RemoteSegments[0].ObjectKey) || !primaryEnv.exists("objects/aa/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/orphan.log") {
		t.Fatal("primary must have 0 deletions when primary Get fails")
	}

	// 3. Even while the FailoverBackend circuit is STILL OPEN (cooldown active, so
	//    fb.Get would still serve fallback!), once primary is healthy, GC unwraps
	//    directly to primary, preserves primary's live segment, and deletes only the orphan.
	primary.setFailGet(nil)
	if !fb.Stats().CircuitOpen {
		t.Fatal("expected circuit to still be open during cooldown")
	}
	stats, err := objstore.GarbageCollectRemote(ctx, fb, "cluster/db", objstore.GCOptions{
		KeepRecentSnapshots: 1,
		Now:                 func() time.Time { return baseNow },
	})
	if err != nil {
		t.Fatalf("GC on FailoverBackend with healthy primary during open circuit: %v", err)
	}
	if stats.UnreferencedObjectsDeleted != 1 || !primaryEnv.exists(mPrimary.RemoteSegments[0].ObjectKey) || primaryEnv.exists("objects/aa/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/orphan.log") {
		t.Fatalf("unexpected GC result on FailoverBackend: stats=%+v primaryLive=%v orphanExists=%v",
			stats, primaryEnv.exists(mPrimary.RemoteSegments[0].ObjectKey), primaryEnv.exists("objects/aa/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/orphan.log"))
	}
}

type customListGetBackend struct {
	*objstore.MemoryBackend
	extraEntries []objstore.ObjectEntry
	vanishKeys   map[string]bool
	deleteCalls  int
}

func (b *customListGetBackend) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return b.MemoryBackend.GetWithETag(ctx, key)
}

func (b *customListGetBackend) List(ctx context.Context, prefix, cursor string, maxKeys int) (objstore.ListPage, error) {
	page, err := b.MemoryBackend.List(ctx, prefix, cursor, maxKeys)
	if err != nil {
		return objstore.ListPage{}, err
	}
	if cursor == "" && prefix != "" && !strings.HasSuffix(prefix, "/snapshots/") {
		page.Objects = append(page.Objects, b.extraEntries...)
	}
	return page, nil
}

func (b *customListGetBackend) Get(ctx context.Context, key string) ([]byte, error) {
	if b.vanishKeys[key] {
		return nil, fmt.Errorf("%w: %s", objstore.ErrNotFound, key)
	}
	return b.MemoryBackend.Get(ctx, key)
}

func (b *customListGetBackend) Delete(ctx context.Context, key string) error {
	b.deleteCalls++
	return b.MemoryBackend.Delete(ctx, key)
}

func TestGarbageCollectRemote_FailClosedOnVanishedOrMissingPinnedManifest(t *testing.T) {
	ctx := context.Background()
	baseNow := time.Date(2026, 12, 15, 16, 30, 0, 0, time.UTC)

	t.Run("VanishedListedManifestAbortsWithZeroDeletions", func(t *testing.T) {
		mb := objstore.NewMemoryBackend()
		env := &gcTestEnv{mb: mb, prefix: "db", now: baseNow}
		env.publishSyntheticSnapshot(t, "snap-1", baseNow.Add(-2*time.Hour), baseNow.Add(-2*time.Hour),
			map[string][]byte{"value_vlog/value-l0-000001.log": []byte("s1")}, nil, false)
		env.publishSyntheticSnapshot(t, "snap-2", baseNow.Add(-1*time.Hour), baseNow.Add(-1*time.Hour),
			map[string][]byte{"value_vlog/value-l0-000002.log": []byte("s2")}, nil, true)
		env.putAt(t, "objects/aa/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/orphan.log", []byte("orphan"), baseNow.Add(-3*time.Hour))

		wrapped := &customListGetBackend{
			MemoryBackend: mb,
			vanishKeys:    map[string]bool{"db/snapshots/snap-1/manifest.json": true},
		}
		if _, err := objstore.GarbageCollectRemote(ctx, wrapped, "db", objstore.GCOptions{
			KeepRecentSnapshots: 1,
			Now:                 func() time.Time { return baseNow },
		}); err == nil {
			t.Fatal("expected GC to abort when a listed versioned manifest returns ErrNotFound")
		}
		if wrapped.deleteCalls != 0 || !env.exists("objects/aa/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/orphan.log") {
			t.Fatalf("expected 0 deletions when listed manifest vanished, got deleteCalls=%d", wrapped.deleteCalls)
		}
	})

	t.Run("UnresolvedPinnedSnapshotAbortsWithZeroDeletions", func(t *testing.T) {
		mb := objstore.NewMemoryBackend()
		env := &gcTestEnv{mb: mb, prefix: "db", now: baseNow}
		env.publishSyntheticSnapshot(t, "snap-live", baseNow.Add(-1*time.Hour), baseNow.Add(-1*time.Hour),
			map[string][]byte{"value_vlog/value-l0-000001.log": []byte("live")}, nil, true)
		env.putAt(t, "objects/aa/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/orphan.log", []byte("orphan"), baseNow.Add(-3*time.Hour))

		wrapped := &customListGetBackend{MemoryBackend: mb}
		if _, err := objstore.GarbageCollectRemote(ctx, wrapped, "db", objstore.GCOptions{
			KeepRecentSnapshots: 1,
			PinnedSnapshotIDs:   []string{"snap-nonexistent-pin"},
			Now:                 func() time.Time { return baseNow },
		}); err == nil {
			t.Fatal("expected GC to fail closed when PinnedSnapshotIDs contains an unresolved snapshot ID")
		}
		if wrapped.deleteCalls != 0 || !env.exists("objects/aa/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/orphan.log") {
			t.Fatalf("expected 0 deletions for unresolved pinned snapshot, got deleteCalls=%d", wrapped.deleteCalls)
		}
	})
}

func TestGarbageCollectRemote_NonCanonicalPrefixAndListedKeysFailClosed(t *testing.T) {
	ctx := context.Background()
	baseNow := time.Date(2026, 12, 15, 17, 0, 0, 0, time.UTC)

	// 1. Noncanonical caller prefixes ("tenant//db" and "./tenant/db/") canonicalize
	//    to "tenant/db" so versioned manifests are discovered and retained properly.
	for _, rawPrefix := range []string{"tenant//db", "./tenant/db/", "/tenant/db/"} {
		t.Run("CanonicalizePrefix_"+rawPrefix, func(t *testing.T) {
			mb := objstore.NewMemoryBackend()
			env := &gcTestEnv{mb: mb, prefix: "tenant/db", now: baseNow}
			m1 := env.publishSyntheticSnapshot(t, "snap-1", baseNow.Add(-3*time.Hour), baseNow.Add(-3*time.Hour),
				map[string][]byte{"value_vlog/value-l0-000001.log": []byte("seg-1")}, nil, false)
			m2 := env.publishSyntheticSnapshot(t, "snap-2", baseNow.Add(-2*time.Hour), baseNow.Add(-2*time.Hour),
				map[string][]byte{"value_vlog/value-l0-000002.log": []byte("seg-2")}, nil, false)
			m3 := env.publishSyntheticSnapshot(t, "snap-3", baseNow.Add(-1*time.Hour), baseNow.Add(-1*time.Hour),
				map[string][]byte{"value_vlog/value-l0-000003.log": []byte("seg-3")}, nil, true)

			stats, err := objstore.GarbageCollectRemote(ctx, mb, rawPrefix, objstore.GCOptions{
				KeepRecentSnapshots: 2,
				Now:                 func() time.Time { return baseNow },
			})
			if err != nil {
				t.Fatalf("GC(%q): %v", rawPrefix, err)
			}
			if stats.SnapshotsScanned != 3 || stats.SnapshotsRetained != 2 || stats.ExpiredManifestsDeleted != 1 {
				t.Fatalf("GC(%q) stats=%+v want scanned=3 retained=2 expired=1", rawPrefix, stats)
			}
			if env.exists("snapshots/snap-1/manifest.json") || env.exists(m1.RemoteSegments[0].ObjectKey) {
				t.Fatalf("GC(%q) did not delete expired snap-1", rawPrefix)
			}
			if !env.exists("snapshots/snap-2/manifest.json") || !env.exists(m2.RemoteSegments[0].ObjectKey) ||
				!env.exists("snapshots/snap-3/manifest.json") || !env.exists(m3.RemoteSegments[0].ObjectKey) {
				t.Fatalf("GC(%q) deleted retained snap-2 or live snap-3!", rawPrefix)
			}
		})
	}

	// Invalid traversal prefixes must fail closed.
	mbInvalid := objstore.NewMemoryBackend()
	for _, badPrefix := range []string{"../escape", "tenant/../db"} {
		if _, err := objstore.GarbageCollectRemote(ctx, mbInvalid, badPrefix, objstore.GCOptions{}); err == nil {
			t.Fatalf("expected error for invalid prefix %q", badPrefix)
		}
	}

	// 2. Noncanonical or out-of-prefix listed keys from a buggy/malicious backend
	//    MUST abort with 0 deletions (preventing live-object deletion via cleanObjectKey aliasing).
	badListedKeys := []struct {
		key           string
		wantErrSubstr string
	}{
		{key: "db//manifest.json", wantErrSubstr: "noncanonical object key"},
		{key: "db/objects/aa//deadbeef/orphan.log", wantErrSubstr: "noncanonical object key"},
		{key: "db/../other/manifest.json", wantErrSubstr: "noncanonical object key"},
		{key: "db/./manifest.json", wantErrSubstr: "noncanonical object key"},
		{key: "/db/manifest.json", wantErrSubstr: "noncanonical object key"},
		{key: " db/manifest.json", wantErrSubstr: "noncanonical object key"},
		{key: "other/orphan.log", wantErrSubstr: "outside prefix"},
	}
	for _, tc := range badListedKeys {
		t.Run("RejectBadListedKey_"+tc.key, func(t *testing.T) {
			mb := objstore.NewMemoryBackend()
			env := &gcTestEnv{mb: mb, prefix: "db", now: baseNow}
			env.publishSyntheticSnapshot(t, "snap-live", baseNow.Add(-1*time.Hour), baseNow.Add(-1*time.Hour),
				map[string][]byte{"value_vlog/value-l0-000001.log": []byte("live")}, nil, true)
			env.putAt(t, "objects/aa/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/orphan.log", []byte("orphan"), baseNow.Add(-3*time.Hour))

			wrapped := &customListGetBackend{
				MemoryBackend: mb,
				extraEntries: []objstore.ObjectEntry{
					{Key: tc.key, Size: 100, ETag: `"bad"`, LastModified: baseNow.Add(-4 * time.Hour)},
				},
			}
			_, err := objstore.GarbageCollectRemote(ctx, wrapped, "db", objstore.GCOptions{
				KeepRecentSnapshots: 1,
				Now:                 func() time.Time { return baseNow },
			})
			if err == nil || !strings.Contains(err.Error(), tc.wantErrSubstr) {
				t.Fatalf("expected GC error containing %q for bad listed key %q, got %v", tc.wantErrSubstr, tc.key, err)
			}
			if wrapped.deleteCalls != 0 || !env.exists("manifest.json") || !env.exists("objects/aa/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/orphan.log") {
				t.Fatalf("bad listed key %q caused deletions (deleteCalls=%d)", tc.key, wrapped.deleteCalls)
			}
		})
	}
}

// hookBackend wraps MemoryBackend with optional callbacks invoked right before
// PutIfMatch or Delete to deterministically test concurrent GC vs publish races.
type hookBackend struct {
	*objstore.MemoryBackend
	mu              sync.Mutex
	onBeforeFence   func()
	onAfterFence    func()
	onFirstList     func()
	onFirstDelete   func()
	emptyFenceETag  bool
	fenceHookFired  bool
	listHookFired   bool
	deleteHookFired bool
	deleteCalls     int
}

func (b *hookBackend) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return b.MemoryBackend.GetWithETag(ctx, key)
}

func (b *hookBackend) List(ctx context.Context, prefix, cursor string, maxKeys int) (objstore.ListPage, error) {
	b.mu.Lock()
	fn := b.onFirstList
	fired := b.listHookFired
	if fn != nil && !fired {
		b.listHookFired = true
		b.mu.Unlock()
		fn()
		return b.MemoryBackend.List(ctx, prefix, cursor, maxKeys)
	}
	b.mu.Unlock()
	return b.MemoryBackend.List(ctx, prefix, cursor, maxKeys)
}

func (b *hookBackend) PutIfMatch(ctx context.Context, key string, data []byte, ct, expectedETag string) (string, error) {
	isPtr := strings.HasSuffix(key, "/manifest.json") && !strings.Contains(key, "/snapshots/")
	b.mu.Lock()
	beforeFn := b.onBeforeFence
	afterFn := b.onAfterFence
	fired := b.fenceHookFired
	emptyETag := b.emptyFenceETag
	if isPtr && !fired {
		b.fenceHookFired = true
	}
	b.mu.Unlock()

	if isPtr && !fired && beforeFn != nil {
		beforeFn()
	}
	etag, err := b.MemoryBackend.PutIfMatch(ctx, key, data, ct, expectedETag)
	if err == nil && isPtr && !fired {
		if afterFn != nil {
			afterFn()
		}
		if emptyETag {
			return "", nil
		}
	}
	return etag, err
}

func (b *hookBackend) Delete(ctx context.Context, key string) error {
	b.mu.Lock()
	b.deleteCalls++
	fn := b.onFirstDelete
	fired := b.deleteHookFired
	if fn != nil && !fired {
		b.deleteHookFired = true
		b.mu.Unlock()
		fn()
		return b.MemoryBackend.Delete(ctx, key)
	}
	b.mu.Unlock()
	return b.MemoryBackend.Delete(ctx, key)
}

// nonConditionalListDeleteBackend implements Backend + ListBackend + DeleteBackend
// WITHOUT ConditionalBackend to test GCOptions.AllowUnfenced.
type nonConditionalListDeleteBackend struct {
	mb *objstore.MemoryBackend
}

func (b *nonConditionalListDeleteBackend) Put(ctx context.Context, key string, data []byte, ct string) error {
	return b.mb.Put(ctx, key, data, ct)
}
func (b *nonConditionalListDeleteBackend) Get(ctx context.Context, key string) ([]byte, error) {
	return b.mb.Get(ctx, key)
}
func (b *nonConditionalListDeleteBackend) GetRange(ctx context.Context, key string, off, length int64) ([]byte, error) {
	return b.mb.GetRange(ctx, key, off, length)
}
func (b *nonConditionalListDeleteBackend) Stat(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	return b.mb.Stat(ctx, key)
}
func (b *nonConditionalListDeleteBackend) List(ctx context.Context, prefix, cursor string, maxKeys int) (objstore.ListPage, error) {
	return b.mb.List(ctx, prefix, cursor, maxKeys)
}
func (b *nonConditionalListDeleteBackend) Delete(ctx context.Context, key string) error {
	return b.mb.Delete(ctx, key)
}

func TestGarbageCollectRemote_CASFenceVsConcurrentRollbackAndCrashRecovery(t *testing.T) {
	ctx := context.Background()
	const prefix = "fenced/db"

	setupPair := func(t *testing.T) (*hookBackend, *gcTestEnv, *objstore.SnapshotManifest, *objstore.SnapshotManifest, string) {
		t.Helper()
		now := time.Now().UTC()
		mb := objstore.NewMemoryBackend()
		env := &gcTestEnv{mb: mb, prefix: prefix, now: now}

		// Snapshot B: older, outside KeepRecentSnapshots=1, has unique segment segB.
		mB := env.publishSyntheticSnapshot(t, "snap-B", now.Add(-4*time.Hour), now.Add(-4*time.Hour),
			map[string][]byte{"value_vlog/value-l0-000001.log": []byte("unique-segment-B")}, nil, false)
		// Snapshot A: newer, currently live pointer manifest.json.
		mA := env.publishSyntheticSnapshot(t, "snap-A", now.Add(-1*time.Hour), now.Add(-1*time.Hour),
			map[string][]byte{"value_vlog/value-l0-000002.log": []byte("unique-segment-A")}, nil, true)

		metaA, err := mb.Stat(ctx, prefix+"/manifest.json")
		if err != nil {
			t.Fatalf("Stat manifest.json: %v", err)
		}
		return &hookBackend{MemoryBackend: mb}, env, mA, mB, metaA.ETag
	}

	// Ordering A: Concurrent rollback commits A -> B right BEFORE GC acquires its
	// CAS lease fence on manifest.json -> GC MUST abort with ErrPreconditionFailed,
	// perform 0 deletions, and leave B + segB intact!
	t.Run("OrderingA_RollbackBeforeGCFenceAbortsGC", func(t *testing.T) {
		hb, env, _, mB, eA := setupPair(t)
		var rollbackErr error
		hb.onBeforeFence = func() {
			_, rollbackErr = objstore.PublishManifestConditional(ctx, hb.MemoryBackend, prefix, mB, eA)
		}

		_, gcErr := objstore.GarbageCollectRemote(ctx, hb, prefix, objstore.GCOptions{
			KeepRecentSnapshots: 1,
			LeaseTTL:            2 * time.Minute,
		})
		if rollbackErr != nil {
			t.Fatalf("rollback PublishManifestConditional failed: %v", rollbackErr)
		}
		if !errors.Is(gcErr, objstore.ErrPreconditionFailed) {
			t.Fatalf("expected GC to abort with ErrPreconditionFailed after concurrent rollback, got %v", gcErr)
		}
		if hb.deleteCalls != 0 {
			t.Fatalf("expected 0 deletions when GC lost CAS fence, got %d", hb.deleteCalls)
		}
		if !env.exists("snapshots/snap-B/manifest.json") || !env.exists(mB.RemoteSegments[0].ObjectKey) {
			t.Fatal("rollback target snap-B or segB was deleted!")
		}
	})

	// Ordering B: GC acquires fence (eA -> eFence); during sweep, rollback attempts
	// BOTH PublishManifestConditional(B, eA) AND PublishManifestConditional(B, eFence)
	// -> BOTH MUST fail with ErrPreconditionFailed, GC completes and clears the lease,
	// and a subsequent fresh publish succeeds!
	t.Run("OrderingB_GCFenceBlocksRollbackDuringSweepThenReleases", func(t *testing.T) {
		hb, env, mA, mB, eA := setupPair(t)
		var (
			rollbackStaleETagErr     error
			rollbackFencedETagErr    error
			observedLeaseBeforeList  bool
			observedLeaseDuringSweep bool
		)
		hb.onFirstList = func() {
			// Lease MUST already be active BEFORE listing snapshots/objects!
			raw, err := hb.MemoryBackend.Get(ctx, prefix+"/manifest.json")
			if err == nil {
				var cur objstore.SnapshotManifest
				if json.Unmarshal(raw, &cur) == nil && cur.GCLeaseID != "" && cur.GCLeaseExpiresAtUTC != "" {
					observedLeaseBeforeList = true
				}
			}
		}
		hb.onFirstDelete = func() {
			// Inspect live manifest.json during active sweep: lease must be stamped!
			raw, err := hb.MemoryBackend.Get(ctx, prefix+"/manifest.json")
			if err == nil {
				var cur objstore.SnapshotManifest
				if json.Unmarshal(raw, &cur) == nil && cur.GCLeaseID != "" && cur.GCLeaseExpiresAtUTC != "" {
					observedLeaseDuringSweep = true
				}
			}
			fencedMeta, _ := hb.MemoryBackend.Stat(ctx, prefix+"/manifest.json")
			_, rollbackStaleETagErr = objstore.PublishManifestConditional(ctx, hb.MemoryBackend, prefix, mB, eA)
			_, rollbackFencedETagErr = objstore.PublishManifestConditional(ctx, hb.MemoryBackend, prefix, mB, fencedMeta.ETag)
		}

		stats, err := objstore.GarbageCollectRemote(ctx, hb, prefix, objstore.GCOptions{
			KeepRecentSnapshots: 1,
			LeaseTTL:            2 * time.Minute,
		})
		if err != nil {
			t.Fatalf("fenced GC failed: %v", err)
		}
		if !observedLeaseBeforeList {
			t.Fatal("expected GC lease to be acquired BEFORE listing snapshots/objects")
		}
		if !observedLeaseDuringSweep {
			t.Fatal("expected active GC lease on manifest.json during sweep")
		}
		if !errors.Is(rollbackStaleETagErr, objstore.ErrPreconditionFailed) {
			t.Fatalf("rollback with stale eA err=%v, want ErrPreconditionFailed", rollbackStaleETagErr)
		}
		if !errors.Is(rollbackFencedETagErr, objstore.ErrPreconditionFailed) {
			t.Fatalf("rollback with fenced ETag during active lease err=%v, want ErrPreconditionFailed", rollbackFencedETagErr)
		}
		if stats.ExpiredManifestsDeleted != 1 || env.exists("snapshots/snap-B/manifest.json") || env.exists(mB.RemoteSegments[0].ObjectKey) {
			t.Fatalf("expected snap-B and segB reclaimed after fenced GC: stats=%+v", stats)
		}

		// Lease must be cleared on manifest.json after GC returns!
		rawAfter, err := hb.MemoryBackend.Get(ctx, prefix+"/manifest.json")
		if err != nil {
			t.Fatalf("Get manifest.json after GC: %v", err)
		}
		var afterManifest objstore.SnapshotManifest
		if err := json.Unmarshal(rawAfter, &afterManifest); err != nil {
			t.Fatalf("Unmarshal afterManifest: %v", err)
		}
		if afterManifest.GCLeaseID != "" || afterManifest.GCLeaseExpiresAtUTC != "" || afterManifest.SnapshotID != mA.SnapshotID {
			t.Fatalf("expected cleared GC lease on snap-A after GC, got %+v", afterManifest)
		}

		// Subsequent fresh conditional publish must now succeed!
		postMeta, err := hb.MemoryBackend.Stat(ctx, prefix+"/manifest.json")
		if err != nil {
			t.Fatalf("Stat after GC: %v", err)
		}
		mC := makeValidTestManifest("snap-C", time.Now().UTC(), nil, nil)
		if _, err := objstore.PublishManifestConditional(ctx, hb.MemoryBackend, prefix, mC, postMeta.ETag); err != nil {
			t.Fatalf("fresh PublishManifestConditional after GC lease release failed: %v", err)
		}
	})

	// Lease-expiry before first delete: if clock advances past LeaseExpires
	// right after lease acquisition (before the first Delete runs), GC must
	// execute 0 deletions and preserve BOTH snap-B's manifest and its segment!
	t.Run("StalledGCStopsOnLeaseExpiry", func(t *testing.T) {
		var (
			clockMu sync.Mutex
			now     = time.Now().UTC()
		)
		getNow := func() time.Time {
			clockMu.Lock()
			defer clockMu.Unlock()
			return now
		}
		hb, env, _, mB, _ := setupPair(t)
		hb.onAfterFence = func() {
			clockMu.Lock()
			now = now.Add(5 * time.Minute)
			clockMu.Unlock()
		}
		_, err := objstore.GarbageCollectRemote(ctx, hb, prefix, objstore.GCOptions{
			KeepRecentSnapshots: 1,
			LeaseTTL:            time.Minute,
			Now:                 getNow,
		})
		if !errors.Is(err, objstore.ErrPreconditionFailed) {
			t.Fatalf("expected ErrPreconditionFailed when lease expires before sweep, got %v", err)
		}
		if hb.deleteCalls != 0 {
			t.Fatalf("expected 0 deletions after lease expiry, got %d", hb.deleteCalls)
		}
		if !env.exists("snapshots/snap-B/manifest.json") || !env.exists(mB.RemoteSegments[0].ObjectKey) {
			t.Fatal("GC deleted snap-B manifest or segment after lease expiry!")
		}
	})

	// Empty ETag returned by lease PutIfMatch must fail closed with 0 deletions.
	t.Run("EmptyLeaseETagFailsClosed", func(t *testing.T) {
		hb, env, _, mB, _ := setupPair(t)
		hb.emptyFenceETag = true
		if _, err := objstore.GarbageCollectRemote(ctx, hb, prefix, objstore.GCOptions{
			KeepRecentSnapshots: 1,
			LeaseTTL:            time.Minute,
		}); err == nil {
			t.Fatal("expected GC to fail closed when lease PutIfMatch returns empty ETag")
		}
		if hb.deleteCalls != 0 || !env.exists("snapshots/snap-B/manifest.json") || !env.exists(mB.RemoteSegments[0].ObjectKey) {
			t.Fatalf("expected 0 deletions when lease PutIfMatch returned empty ETag (deleteCalls=%d)", hb.deleteCalls)
		}
	})

	// Crash-recovery test: simulate a crashed GC leaving an EXPIRED lease on a real
	// TreeDB snapshot's manifest.json -> OpenRemoteSnapshot still reads cleanly AND
	// PublishManifestConditional succeeds once now >= GCLeaseExpiresAtUTC (and
	// rejects caller-supplied manifests carrying GC lease fields).
	t.Run("CrashRecovery_ExpiredLeaseReadableAndPublishable", func(t *testing.T) {
		srcDir := t.TempDir()
		dbOpts := treedb.OptionsFor(treedb.ProfileDurable, srcDir)
		dbOpts.ValueLog.PointerThreshold = 64
		d, err := treedb.Open(dbOpts)
		if err != nil {
			t.Fatalf("treedb.Open: %v", err)
		}
		if err := d.SetSync([]byte("crash-k"), bytes.Repeat([]byte("crash-v"), 32)); err != nil {
			_ = d.Close()
			t.Fatalf("SetSync: %v", err)
		}
		mb := objstore.NewMemoryBackend()
		mReal, err := objstore.PublishSnapshot(ctx, d, srcDir, mb, "crash/db", objstore.PublishOptions{SnapshotID: "snap-real-1"})
		_ = d.Close()
		if err != nil {
			t.Fatalf("PublishSnapshot: %v", err)
		}

		// Simulate crashed GC leaving an expired lease on manifest.json.
		crashedManifest := *mReal
		crashedManifest.GCLeaseID = "gc-crashed-1"
		crashedManifest.GCLeaseExpiresAtUTC = time.Now().UTC().Add(-2 * time.Minute).Format(time.RFC3339Nano)
		crashedJSON, _ := json.MarshalIndent(&crashedManifest, "", "  ")
		crashedJSON = append(crashedJSON, '\n')
		if err := mb.Put(ctx, "crash/db/manifest.json", crashedJSON, "application/json"); err != nil {
			t.Fatalf("Put crashed manifest: %v", err)
		}

		// OpenRemoteSnapshot must still open and read cleanly!
		h, err := objstore.OpenRemoteSnapshot(ctx, t.TempDir(), mb, "crash/db", objstore.OpenOptions{})
		if err != nil {
			t.Fatalf("OpenRemoteSnapshot with expired GC lease: %v", err)
		}
		got, err := h.DB.Get([]byte("crash-k"))
		_ = h.Close()
		if err != nil || !bytes.Equal(got, bytes.Repeat([]byte("crash-v"), 32)) {
			t.Fatalf("OpenRemoteSnapshot Get mismatch: err=%v", err)
		}

		// Caller-supplied manifest with GC lease fields must be rejected.
		crashedMeta, _ := mb.Stat(ctx, "crash/db/manifest.json")
		if _, err := objstore.PublishManifestConditional(ctx, mb, "crash/db", &crashedManifest, crashedMeta.ETag); err == nil {
			t.Fatal("expected PublishManifestConditional to reject manifest carrying GC lease fields")
		}

		// PublishManifestConditional with clean manifest succeeds once lease expired!
		mClean := makeValidTestManifest("snap-real-2", time.Now().UTC(), nil, nil)
		if _, err := objstore.PublishManifestConditional(ctx, mb, "crash/db", mClean, crashedMeta.ETag); err != nil {
			t.Fatalf("PublishManifestConditional after expired GC lease failed: %v", err)
		}
	})

	// Non-conditional backend requires explicit AllowUnfenced=true.
	t.Run("NonConditionalBackendRequiresAllowUnfenced", func(t *testing.T) {
		mb := objstore.NewMemoryBackend()
		env := &gcTestEnv{mb: mb, prefix: "unfence", now: time.Now().UTC()}
		env.publishSyntheticSnapshot(t, "snap-1", env.now.Add(-1*time.Hour), env.now.Add(-1*time.Hour), nil, nil, true)
		env.putAt(t, "objects/aa/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/orphan.log", []byte("orphan"), env.now.Add(-2*time.Hour))

		nc := &nonConditionalListDeleteBackend{mb: mb}
		if _, err := objstore.GarbageCollectRemote(ctx, nc, "unfence", objstore.GCOptions{KeepRecentSnapshots: 1}); err == nil {
			t.Fatal("expected non-conditional backend GC to fail closed when AllowUnfenced=false")
		}
		if !env.exists("objects/aa/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/orphan.log") {
			t.Fatal("orphan deleted despite AllowUnfenced=false failure")
		}
		stats, err := objstore.GarbageCollectRemote(ctx, nc, "unfence", objstore.GCOptions{
			KeepRecentSnapshots: 1,
			AllowUnfenced:       true,
		})
		if err != nil || stats.UnreferencedObjectsDeleted != 1 {
			t.Fatalf("AllowUnfenced=true GC failed: stats=%+v err=%v", stats, err)
		}
	})

	// ConditionalBackend without coherent GetWithETagBackend MUST fail closed
	// in fenced mode (no Stat -> Get -> Stat ABA fallback).
	t.Run("ConditionalWithoutGetWithETagFailsClosed", func(t *testing.T) {
		mb := objstore.NewMemoryBackend()
		env := &gcTestEnv{mb: mb, prefix: "nogwe", now: time.Now().UTC()}
		env.publishSyntheticSnapshot(t, "snap-1", env.now.Add(-1*time.Hour), env.now.Add(-1*time.Hour), nil, nil, true)
		env.putAt(t, "objects/aa/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/orphan.log", []byte("orphan"), env.now.Add(-2*time.Hour))

		noGWE := &conditionalWithoutGetWithETagBackend{mb: mb}
		_, err := objstore.GarbageCollectRemote(ctx, noGWE, "nogwe", objstore.GCOptions{KeepRecentSnapshots: 1})
		if !errors.Is(err, errors.ErrUnsupported) {
			t.Fatalf("expected ErrUnsupported for ConditionalBackend without GetWithETagBackend, got %v", err)
		}
		if !env.exists("objects/aa/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/orphan.log") {
			t.Fatal("orphan deleted despite missing GetWithETagBackend")
		}
	})

	// Cursor cycle (c1 -> c2 -> c1) in List MUST fail closed with 0 deletions.
	t.Run("CursorCycleAbortsWithZeroDeletions", func(t *testing.T) {
		mb := objstore.NewMemoryBackend()
		env := &gcTestEnv{mb: mb, prefix: "cycle", now: time.Now().UTC()}
		env.publishSyntheticSnapshot(t, "snap-1", env.now.Add(-1*time.Hour), env.now.Add(-1*time.Hour), nil, nil, true)
		env.putAt(t, "objects/aa/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/orphan.log", []byte("orphan"), env.now.Add(-2*time.Hour))

		cb := &cursorCycleBackend{MemoryBackend: mb}
		_, err := objstore.GarbageCollectRemote(ctx, cb, "cycle", objstore.GCOptions{KeepRecentSnapshots: 1})
		if err == nil || !strings.Contains(err.Error(), "cursor cycle") {
			t.Fatalf("expected cursor cycle error, got %v", err)
		}
		if cb.deleteCalls != 0 || !env.exists("objects/aa/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/orphan.log") {
			t.Fatalf("cursor cycle caused deletions (deleteCalls=%d)", cb.deleteCalls)
		}
	})

	// ListObjectsV2 omitting <IsTruncated> MUST fail closed in GC with 0 deletions.
	t.Run("MissingIsTruncatedAbortsGCWithZeroDeletions", func(t *testing.T) {
		mb := objstore.NewMemoryBackend()
		env := &gcTestEnv{mb: mb, prefix: "notrunc", now: time.Now().UTC()}
		env.publishSyntheticSnapshot(t, "snap-1", env.now.Add(-1*time.Hour), env.now.Add(-1*time.Hour), nil, nil, true)
		env.putAt(t, "objects/aa/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/orphan.log", []byte("orphan"), env.now.Add(-2*time.Hour))

		mock := &s3ListMockServer{mb: mb}
		var deleteMu sync.Mutex
		deleteCalls := 0
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodGet && r.URL.Query().Get("list-type") == "2" {
				w.Header().Set("Content-Type", "application/xml")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`<ListBucketResult><Contents><Key>notrunc/objects/aa/deadbeef/orphan.log</Key><Size>6</Size><ETag>&quot;a&quot;</ETag></Contents></ListBucketResult>`))
				return
			}
			if r.Method == http.MethodDelete {
				deleteMu.Lock()
				deleteCalls++
				deleteMu.Unlock()
			}
			mock.ServeHTTP(w, r)
		}))
		defer srv.Close()

		hb := objstore.NewHTTPBackend(srv.URL, srv.Client(), nil)
		_, err := objstore.GarbageCollectRemote(ctx, hb, "notrunc", objstore.GCOptions{KeepRecentSnapshots: 1})
		if err == nil || !strings.Contains(err.Error(), "IsTruncated") {
			t.Fatalf("expected GC error mentioning IsTruncated, got %v", err)
		}
		deleteMu.Lock()
		gotDeletes := deleteCalls
		deleteMu.Unlock()
		if gotDeletes != 0 || !env.exists("objects/aa/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/orphan.log") {
			t.Fatalf("missing <IsTruncated> caused deletions: deleteCalls=%d orphanExists=%v", gotDeletes, env.exists("objects/aa/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/orphan.log"))
		}
	})

	// 302 DELETE -> GET 200 redirect on an expired manifest MUST fail closed
	// in HTTPBackend.Delete and abort GC BEFORE any referenced segments are deleted!
	t.Run("DeleteRedirectToGETAbortsGCBeforeDeletingSegments", func(t *testing.T) {
		mb := objstore.NewMemoryBackend()
		now := time.Now().UTC()
		env := &gcTestEnv{mb: mb, prefix: "delredir", now: now}
		mB := env.publishSyntheticSnapshot(t, "snap-B", now.Add(-4*time.Hour), now.Add(-4*time.Hour),
			map[string][]byte{"value_vlog/value-l0-000001.log": []byte("seg-B-protected")}, nil, false)
		env.publishSyntheticSnapshot(t, "snap-A", now.Add(-1*time.Hour), now.Add(-1*time.Hour),
			map[string][]byte{"value_vlog/value-l0-000002.log": []byte("seg-A-live")}, nil, true)

		mock := &s3ListMockServer{mb: mb}
		var mu sync.Mutex
		getTargetHits := 0
		segDeleteCalls := 0
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/get-ok" {
				mu.Lock()
				getTargetHits++
				mu.Unlock()
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte("ok"))
				return
			}
			if r.Method == http.MethodDelete && strings.HasSuffix(r.URL.Path, "/snapshots/snap-B/manifest.json") {
				http.Redirect(w, r, "/get-ok", http.StatusFound)
				return
			}
			if r.Method == http.MethodDelete && strings.Contains(r.URL.Path, "/objects/") {
				mu.Lock()
				segDeleteCalls++
				mu.Unlock()
			}
			mock.ServeHTTP(w, r)
		}))
		defer srv.Close()

		hb := objstore.NewHTTPBackend(srv.URL, srv.Client(), nil)
		_, err := objstore.GarbageCollectRemote(ctx, hb, "delredir", objstore.GCOptions{KeepRecentSnapshots: 1})
		if err == nil || !strings.Contains(err.Error(), "method-changing redirect") {
			t.Fatalf("expected GC DELETE 302->GET to fail with method-changing redirect error, got %v", err)
		}
		mu.Lock()
		gotGetHits := getTargetHits
		gotSegDeletes := segDeleteCalls
		mu.Unlock()
		if gotGetHits != 0 || gotSegDeletes != 0 {
			t.Fatalf("DELETE redirect leaked GET=%d or deleted segments=%d (want 0, 0)", gotGetHits, gotSegDeletes)
		}
		if !env.exists("snapshots/snap-B/manifest.json") || !env.exists(mB.RemoteSegments[0].ObjectKey) {
			t.Fatal("expired manifest or its referenced segment was deleted despite failed redirected DELETE!")
		}
	})
}

type conditionalWithoutGetWithETagBackend struct {
	mb *objstore.MemoryBackend
}

func (b *conditionalWithoutGetWithETagBackend) Put(ctx context.Context, key string, data []byte, ct string) error {
	return b.mb.Put(ctx, key, data, ct)
}
func (b *conditionalWithoutGetWithETagBackend) Get(ctx context.Context, key string) ([]byte, error) {
	return b.mb.Get(ctx, key)
}
func (b *conditionalWithoutGetWithETagBackend) GetRange(ctx context.Context, key string, off, length int64) ([]byte, error) {
	return b.mb.GetRange(ctx, key, off, length)
}
func (b *conditionalWithoutGetWithETagBackend) Stat(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	return b.mb.Stat(ctx, key)
}
func (b *conditionalWithoutGetWithETagBackend) Delete(ctx context.Context, key string) error {
	return b.mb.Delete(ctx, key)
}
func (b *conditionalWithoutGetWithETagBackend) List(ctx context.Context, prefix, cursor string, maxKeys int) (objstore.ListPage, error) {
	return b.mb.List(ctx, prefix, cursor, maxKeys)
}
func (b *conditionalWithoutGetWithETagBackend) PutIfAbsent(ctx context.Context, key string, data []byte, ct string) (string, error) {
	return b.mb.PutIfAbsent(ctx, key, data, ct)
}
func (b *conditionalWithoutGetWithETagBackend) PutIfMatch(ctx context.Context, key string, data []byte, ct, expectedETag string) (string, error) {
	return b.mb.PutIfMatch(ctx, key, data, ct, expectedETag)
}

type cursorCycleBackend struct {
	*objstore.MemoryBackend
	deleteCalls int
}

func (b *cursorCycleBackend) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return b.MemoryBackend.GetWithETag(ctx, key)
}

func (b *cursorCycleBackend) List(ctx context.Context, prefix, cursor string, maxKeys int) (objstore.ListPage, error) {
	switch cursor {
	case "":
		return objstore.ListPage{Truncated: true, NextCursor: "c1"}, nil
	case "c1":
		return objstore.ListPage{Truncated: true, NextCursor: "c2"}, nil
	default:
		return objstore.ListPage{Truncated: true, NextCursor: "c1"}, nil
	}
}

func (b *cursorCycleBackend) Delete(ctx context.Context, key string) error {
	b.deleteCalls++
	return b.MemoryBackend.Delete(ctx, key)
}

type pausePointerPutBackend struct {
	*objstore.MemoryBackend
	pointerKey string
	pausedCh   chan struct{}
	resumeCh   chan struct{}
	once       sync.Once
}

func (b *pausePointerPutBackend) PutIfMatch(ctx context.Context, key string, data []byte, ct, expectedETag string) (string, error) {
	if key == b.pointerKey {
		b.once.Do(func() {
			close(b.pausedCh)
			<-b.resumeCh
		})
	}
	return b.MemoryBackend.PutIfMatch(ctx, key, data, ct, expectedETag)
}

func TestGarbageCollectRemote_GCGenerationPreventsStalePreGCETagReuse(t *testing.T) {
	ctx := context.Background()
	const prefix = "aba/db"
	now := time.Now().UTC()

	mb := objstore.NewMemoryBackend()
	env := &gcTestEnv{mb: mb, prefix: prefix, now: now}
	mB := env.publishSyntheticSnapshot(t, "snap-B", now.Add(-4*time.Hour), now.Add(-4*time.Hour),
		map[string][]byte{"value_vlog/value-l0-000001.log": []byte("seg-B")}, nil, false)
	mA := env.publishSyntheticSnapshot(t, "snap-A", now.Add(-1*time.Hour), now.Add(-1*time.Hour),
		map[string][]byte{"value_vlog/value-l0-000002.log": []byte("seg-A")}, nil, true)

	metaBefore, err := mb.Stat(ctx, prefix+"/manifest.json")
	if err != nil {
		t.Fatalf("Stat before GC: %v", err)
	}
	eA := metaBefore.ETag

	// Start a concurrent rollback to snap-B that passes its pre-check and
	// snapshots/snap-B/manifest.json check, then pauses RIGHT BEFORE its pointer
	// PutIfMatch(eA)!
	pausing := &pausePointerPutBackend{
		MemoryBackend: mb,
		pointerKey:    prefix + "/manifest.json",
		pausedCh:      make(chan struct{}),
		resumeCh:      make(chan struct{}),
	}
	var resumeOnce sync.Once
	releasePaused := func() {
		resumeOnce.Do(func() {
			close(pausing.resumeCh)
		})
	}
	defer releasePaused()

	rollbackErrCh := make(chan error, 1)
	go func() {
		_, err := objstore.PublishManifestConditional(ctx, pausing, prefix, mB, eA)
		rollbackErrCh <- err
	}()
	select {
	case <-pausing.pausedCh:
	case err := <-rollbackErrCh:
		t.Fatalf("rollback exited before pausing on pointer PutIfMatch: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for rollback to pause on pointer PutIfMatch")
	}

	// While rollback is paused with eA, run a FULL GC cycle (acquire lease ->
	// delete snap-B + segB -> release lease with bumped GCGeneration).
	var observedFencedETag string
	hb := &hookBackend{
		MemoryBackend: mb,
		onFirstDelete: func() {
			if st, stErr := mb.Stat(ctx, prefix+"/manifest.json"); stErr == nil {
				observedFencedETag = st.ETag
			}
		},
	}
	stats, err := objstore.GarbageCollectRemote(ctx, hb, prefix, objstore.GCOptions{
		KeepRecentSnapshots: 1,
		LeaseTTL:            2 * time.Minute,
	})
	if err != nil {
		t.Fatalf("GC failed: %v", err)
	}
	if stats.ExpiredManifestsDeleted != 1 || env.exists("snapshots/snap-B/manifest.json") || env.exists(mB.RemoteSegments[0].ObjectKey) {
		t.Fatalf("expected snap-B and segB deleted by GC: stats=%+v", stats)
	}

	metaAfter, err := mb.Stat(ctx, prefix+"/manifest.json")
	if err != nil {
		t.Fatalf("Stat after GC: %v", err)
	}
	eClean := metaAfter.ETag
	if eClean == eA || eClean == observedFencedETag || observedFencedETag == "" {
		t.Fatalf("expected strictly distinct ETags across GC cycle: eA=%q eFence=%q eClean=%q", eA, observedFencedETag, eClean)
	}
	rawAfter, err := mb.Get(ctx, prefix+"/manifest.json")
	if err != nil {
		t.Fatalf("Get manifest after GC: %v", err)
	}
	var afterManifest objstore.SnapshotManifest
	if err := json.Unmarshal(rawAfter, &afterManifest); err != nil {
		t.Fatalf("Unmarshal afterManifest: %v", err)
	}
	if afterManifest.GCGeneration != 1 || afterManifest.GCLeaseID != "" || afterManifest.GCLeaseExpiresAtUTC != "" {
		t.Fatalf("expected GCGeneration=1 and cleared lease after GC, got %+v", afterManifest)
	}

	// Intervening fresh republish of snap-A (whose caller manifest has
	// GCGeneration == 0) MUST strictly increment pointer GCGeneration (1 -> 2)
	// while keeping immutable snapshots/snap-A/manifest.json unchanged, so
	// pre-GC ETag eA (and eClean) are NEVER resurrected!
	eRepublish, err := objstore.PublishManifestConditional(ctx, mb, prefix, mA, eClean)
	if err != nil {
		t.Fatalf("intervening fresh republish of snap-A failed: %v", err)
	}
	if eRepublish == eA || eRepublish == eClean {
		t.Fatalf("intervening republish of snap-A reused an old ETag: eA=%q eClean=%q eRepublish=%q", eA, eClean, eRepublish)
	}
	rawAfterRepublish, err := mb.Get(ctx, prefix+"/manifest.json")
	if err != nil {
		t.Fatalf("Get manifest after republish: %v", err)
	}
	var repubManifest objstore.SnapshotManifest
	if err := json.Unmarshal(rawAfterRepublish, &repubManifest); err != nil {
		t.Fatalf("Unmarshal repubManifest: %v", err)
	}
	if repubManifest.GCGeneration != 2 {
		t.Fatalf("expected pointer GCGeneration=2 after conditional republish, got %d", repubManifest.GCGeneration)
	}
	rawVersionedA, err := mb.Get(ctx, prefix+"/snapshots/snap-A/manifest.json")
	if err != nil {
		t.Fatalf("Get versioned snap-A manifest: %v", err)
	}
	var versionedA objstore.SnapshotManifest
	if err := json.Unmarshal(rawVersionedA, &versionedA); err != nil {
		t.Fatalf("Unmarshal versionedA: %v", err)
	}
	if versionedA.GCGeneration != 0 {
		t.Fatalf("expected immutable versioned manifest GCGeneration=0, got %d", versionedA.GCGeneration)
	}

	// Resume paused rollback -> MUST STILL fail with ErrPreconditionFailed!
	releasePaused()
	select {
	case rbErr := <-rollbackErrCh:
		if !errors.Is(rbErr, objstore.ErrPreconditionFailed) {
			t.Fatalf("resumed stale rollback err=%v, want ErrPreconditionFailed", rbErr)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for resumed rollback result")
	}

	// Live pointer must still point cleanly to snap-A, and snap-B's deleted
	// versioned manifest must remain absent.
	rawFinal, _ := mb.Get(ctx, prefix+"/manifest.json")
	var finalManifest objstore.SnapshotManifest
	_ = json.Unmarshal(rawFinal, &finalManifest)
	if finalManifest.SnapshotID != mA.SnapshotID {
		t.Fatalf("live manifest corrupted by stale rollback: got %q want %q", finalManifest.SnapshotID, mA.SnapshotID)
	}
	if env.exists("snapshots/snap-B/manifest.json") {
		t.Fatal("snapshots/snap-B/manifest.json unexpectedly exists after paused stale rollback")
	}

	// A post-GC stale rollback holding pre-GC ETag eA that calls
	// PublishManifestConditional from scratch MUST reject the stale ETag
	// BEFORE writing snapshots/snap-B/manifest.json, leaving both the live
	// pointer intact at snap-A and snapshots/snap-B/manifest.json absent!
	if _, err := objstore.PublishManifestConditional(ctx, mb, prefix, mB, eA); !errors.Is(err, objstore.ErrPreconditionFailed) {
		t.Fatalf("post-GC stale rollback err=%v, want ErrPreconditionFailed", err)
	}
	if env.exists("snapshots/snap-B/manifest.json") {
		t.Fatal("post-GC stale rollback recreated deleted snapshots/snap-B/manifest.json before rejecting stale ETag!")
	}
	rawAfterStale, _ := mb.Get(ctx, prefix+"/manifest.json")
	var afterStale objstore.SnapshotManifest
	_ = json.Unmarshal(rawAfterStale, &afterStale)
	if afterStale.SnapshotID != mA.SnapshotID {
		t.Fatalf("live manifest corrupted by post-GC stale rollback: got %q want %q", afterStale.SnapshotID, mA.SnapshotID)
	}

	// GCGeneration == math.MaxUint64 MUST fail closed in both
	// PublishManifestConditional and GarbageCollectRemote without wrapping to 0.
	maxGenManifest := *mA
	maxGenManifest.GCGeneration = math.MaxUint64
	maxGenJSON, _ := json.MarshalIndent(&maxGenManifest, "", "  ")
	maxGenJSON = append(maxGenJSON, '\n')
	if err := mb.Put(ctx, prefix+"/manifest.json", maxGenJSON, "application/json"); err != nil {
		t.Fatalf("Put maxGenManifest: %v", err)
	}
	maxMeta, err := mb.Stat(ctx, prefix+"/manifest.json")
	if err != nil {
		t.Fatalf("Stat maxGenManifest: %v", err)
	}
	if _, err := objstore.PublishManifestConditional(ctx, mb, prefix, mA, maxMeta.ETag); err == nil || !strings.Contains(err.Error(), "overflow") {
		t.Fatalf("expected gc_generation overflow error on PublishManifestConditional, got %v", err)
	}
	if _, err := objstore.GarbageCollectRemote(ctx, mb, prefix, objstore.GCOptions{KeepRecentSnapshots: 1}); err == nil || !strings.Contains(err.Error(), "overflow") {
		t.Fatalf("expected gc_generation overflow error on GarbageCollectRemote, got %v", err)
	}
}

func TestGarbageCollectRemote_PreservesUnrelatedFilesAndNestedChildDB(t *testing.T) {
	ctx := context.Background()
	baseNow := time.Date(2026, 12, 15, 18, 0, 0, 0, time.UTC)

	for _, tc := range []struct {
		name   string
		prefix string
	}{
		{name: "NonEmptyPrefix", prefix: "org"},
		{name: "EmptyRootPrefix", prefix: ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mb := objstore.NewMemoryBackend()
			env := &gcTestEnv{mb: mb, prefix: tc.prefix, now: baseNow}

			// Parent DB has expired snap-1 + live snap-2 + orphan in parent's objects/.
			m1 := env.publishSyntheticSnapshot(t, "snap-1", baseNow.Add(-3*time.Hour), baseNow.Add(-3*time.Hour),
				map[string][]byte{"value_vlog/value-l0-000001.log": []byte("parent-old-seg")}, nil, false)
			m2 := env.publishSyntheticSnapshot(t, "snap-2", baseNow.Add(-1*time.Hour), baseNow.Add(-1*time.Hour),
				map[string][]byte{"value_vlog/value-l0-000002.log": []byte("parent-live-seg")}, nil, true)
			env.putAt(t, "objects/ff/ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff/orphan.log", []byte("parent-orphan"), baseNow.Add(-4*time.Hour))

			// Plant unrelated app files, custom pointer manifest, splitset.json,
			// and non-content-addressed files/child DBs under objects/.
			unrelatedRel := []string{
				"app/readme.txt",
				"custom-manifest.json",
				"splitset.json",
				"objects/notes.txt",
				"objects/child/manifest.json",
				"objects/child/snapshots/c1/manifest.json",
				"objects/zz/not-a-sha256-hex/keep.log",
			}
			for _, rel := range unrelatedRel {
				env.putAt(t, rel, []byte("keep:"+rel), baseNow.Add(-24*time.Hour))
			}

			// Plant a complete nested child DB under <prefix>/child/...!
			childPrefix := "child"
			if tc.prefix != "" {
				childPrefix = tc.prefix + "/child"
			}
			childEnv := &gcTestEnv{mb: mb, prefix: childPrefix, now: baseNow}
			mChild := childEnv.publishSyntheticSnapshot(t, "child-snap-1", baseNow.Add(-24*time.Hour), baseNow.Add(-24*time.Hour),
				map[string][]byte{"value_vlog/value-l0-000001.log": []byte("child-live-seg")}, nil, true)

			stats, err := objstore.GarbageCollectRemote(ctx, mb, tc.prefix, objstore.GCOptions{
				KeepRecentSnapshots: 1,
				Now:                 func() time.Time { return baseNow },
			})
			if err != nil {
				t.Fatalf("GC(%q): %v", tc.prefix, err)
			}
			// Only parent's expired snap-1 manifest (1) + snap-1 meta + snap-1 seg + parent orphan (3) deleted!
			if stats.ExpiredManifestsDeleted != 1 || stats.UnreferencedObjectsDeleted != 3 {
				t.Fatalf("GC(%q) unexpected stats=%+v want expired=1 unref=3", tc.prefix, stats)
			}
			if env.exists("snapshots/snap-1/manifest.json") || env.exists(m1.RemoteSegments[0].ObjectKey) || env.exists("objects/ff/ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff/orphan.log") {
				t.Fatalf("GC(%q) failed to reclaim parent's expired/unreferenced TreeDB objects", tc.prefix)
			}
			if !env.exists("manifest.json") || !env.exists("snapshots/snap-2/manifest.json") || !env.exists(m2.RemoteSegments[0].ObjectKey) {
				t.Fatalf("GC(%q) disturbed parent live snap-2", tc.prefix)
			}

			// Unrelated app files and custom manifests MUST be 100% preserved!
			for _, rel := range unrelatedRel {
				if !env.exists(rel) {
					t.Fatalf("GC(%q) deleted unrelated file %q!", tc.prefix, rel)
				}
			}

			// Nested child DB MUST be 100% preserved!
			for _, childRel := range []string{
				"manifest.json",
				"snapshots/child-snap-1/manifest.json",
				"snapshots/child-snap-1/meta.tar.zst",
				mChild.RemoteSegments[0].ObjectKey,
			} {
				if !childEnv.exists(childRel) {
					t.Fatalf("GC(%q) deleted nested child DB object %q!", tc.prefix, childRel)
				}
			}
		})
	}
}

type publishFenceHookBackend struct {
	*objstore.MemoryBackend
	mu                 sync.Mutex
	onGetKey           string
	onGetHook          func()
	onGetFired         bool
	onPutIfAbsentKey   string
	onPutIfAbsentHook  func() error
	putIfAbsentCalls   int
	onFirstPointerPut  func()
	firstPointerPutRan bool
}

func (b *publishFenceHookBackend) Get(ctx context.Context, key string) ([]byte, error) {
	b.mu.Lock()
	var fn func()
	if b.onGetKey != "" && key == b.onGetKey && !b.onGetFired {
		b.onGetFired = true
		fn = b.onGetHook
	}
	b.mu.Unlock()
	if fn != nil {
		fn()
	}
	return b.MemoryBackend.Get(ctx, key)
}

func (b *publishFenceHookBackend) PutIfAbsent(ctx context.Context, key string, data []byte, ct string) (string, error) {
	b.mu.Lock()
	var fn func() error
	if b.onPutIfAbsentKey == "" || key == b.onPutIfAbsentKey {
		b.putIfAbsentCalls++
		fn = b.onPutIfAbsentHook
	}
	b.mu.Unlock()
	if fn != nil {
		if err := fn(); err != nil {
			return "", err
		}
	}
	return b.MemoryBackend.PutIfAbsent(ctx, key, data, ct)
}

func (b *publishFenceHookBackend) PutIfMatch(ctx context.Context, key string, data []byte, ct, expectedETag string) (string, error) {
	etag, err := b.MemoryBackend.PutIfMatch(ctx, key, data, ct, expectedETag)
	if err != nil {
		return "", err
	}
	isPtr := strings.HasSuffix(key, "/manifest.json") && !strings.Contains(key, "/snapshots/")
	b.mu.Lock()
	var fn func()
	if isPtr && !b.firstPointerPutRan && b.onFirstPointerPut != nil {
		b.firstPointerPutRan = true
		fn = b.onFirstPointerPut
	}
	b.mu.Unlock()
	if fn != nil {
		fn()
	}
	return etag, nil
}

func TestPublishManifestConditional_VersionedWriteFencedAgainstGC(t *testing.T) {
	ctx := context.Background()
	const prefix = "pubfence/db"

	readPointer := func(t *testing.T, mb *objstore.MemoryBackend) objstore.SnapshotManifest {
		t.Helper()
		raw, err := mb.Get(ctx, prefix+"/manifest.json")
		if err != nil {
			t.Fatalf("Get pointer manifest: %v", err)
		}
		var m objstore.SnapshotManifest
		if err := json.Unmarshal(raw, &m); err != nil {
			t.Fatalf("Unmarshal pointer manifest: %v", err)
		}
		return m
	}

	// 1. Exact Codex P2 scenario: rollback publisher passes the read-only
	//    pointer ETag/lease precheck (eA), then pauses right BEFORE checking or
	//    writing snapshots/snap-B/manifest.json. While paused, a full GC cycle
	//    deletes snap-B + seg-B. On resume, PublishManifestConditional MUST fail
	//    with ErrPreconditionFailed without ever calling PutIfAbsent on snap-B
	//    or recreating snapshots/snap-B/manifest.json!
	t.Run("PausedBeforeVersionedCheckAndWriteVsFullGCCycle", func(t *testing.T) {
		now := time.Now().UTC()
		mb := objstore.NewMemoryBackend()
		env := &gcTestEnv{mb: mb, prefix: prefix, now: now}
		mB := env.publishSyntheticSnapshot(t, "snap-B", now.Add(-4*time.Hour), now.Add(-4*time.Hour),
			map[string][]byte{"value_vlog/value-l0-000001.log": []byte("seg-B")}, nil, false)
		mA := env.publishSyntheticSnapshot(t, "snap-A", now.Add(-1*time.Hour), now.Add(-1*time.Hour),
			map[string][]byte{"value_vlog/value-l0-000002.log": []byte("seg-A")}, nil, true)

		metaA, err := mb.Stat(ctx, prefix+"/manifest.json")
		if err != nil {
			t.Fatalf("Stat manifest.json: %v", err)
		}
		eA := metaA.ETag

		pausedCh := make(chan struct{})
		resumeCh := make(chan struct{})
		var resumeOnce sync.Once
		release := func() { resumeOnce.Do(func() { close(resumeCh) }) }
		defer release()

		wrapped := &publishFenceHookBackend{
			MemoryBackend:    mb,
			onGetKey:         prefix + "/snapshots/snap-B/manifest.json",
			onPutIfAbsentKey: prefix + "/snapshots/snap-B/manifest.json",
			onGetHook: func() {
				close(pausedCh)
				<-resumeCh
			},
		}

		pubErrCh := make(chan error, 1)
		go func() {
			_, pErr := objstore.PublishManifestConditional(ctx, wrapped, prefix, mB, eA)
			pubErrCh <- pErr
		}()

		select {
		case <-pausedCh:
		case pErr := <-pubErrCh:
			t.Fatalf("publisher exited before pausing prior to versioned check: %v", pErr)
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for publisher to pause before versioned check")
		}

		// Run a full GC cycle while the rollback publisher is paused.
		stats, gcErr := objstore.GarbageCollectRemote(ctx, mb, prefix, objstore.GCOptions{
			KeepRecentSnapshots: 1,
			LeaseTTL:            2 * time.Minute,
		})
		if gcErr != nil {
			t.Fatalf("GarbageCollectRemote failed: %v", gcErr)
		}
		if stats.ExpiredManifestsDeleted != 1 || env.exists("snapshots/snap-B/manifest.json") || env.exists(mB.RemoteSegments[0].ObjectKey) {
			t.Fatalf("expected GC to delete snap-B and seg-B, stats=%+v", stats)
		}

		release()
		select {
		case pErr := <-pubErrCh:
			if !errors.Is(pErr, objstore.ErrPreconditionFailed) {
				t.Fatalf("resumed publisher err=%v, want ErrPreconditionFailed", pErr)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for resumed publisher")
		}

		wrapped.mu.Lock()
		piaCalls := wrapped.putIfAbsentCalls
		wrapped.mu.Unlock()
		if piaCalls != 0 {
			t.Fatalf("expected 0 PutIfAbsent calls on snapshots/snap-B/manifest.json, got %d", piaCalls)
		}
		if env.exists("snapshots/snap-B/manifest.json") {
			t.Fatal("paused rollback recreated GC-deleted snapshots/snap-B/manifest.json!")
		}
		ptr := readPointer(t, mb)
		if ptr.SnapshotID != mA.SnapshotID || ptr.GCLeaseID != "" || ptr.GCLeaseExpiresAtUTC != "" {
			t.Fatalf("unexpected pointer manifest after failed paused rollback: %+v", ptr)
		}
	})

	// 2. Brand-new snapshot mC paused right before PutIfAbsent(snapshots/snap-C/manifest.json)
	//    AFTER acquiring the CAS publish fence: concurrent GC MUST fail closed with
	//    ErrPreconditionFailed and 0 deletions; on resume, publish commits cleanly
	//    and clears the publish lease.
	t.Run("NewSnapshotPublishFenceBlocksConcurrentGCUntilCommit", func(t *testing.T) {
		now := time.Now().UTC()
		mb := objstore.NewMemoryBackend()
		env := &gcTestEnv{mb: mb, prefix: prefix, now: now}
		mB := env.publishSyntheticSnapshot(t, "snap-B", now.Add(-4*time.Hour), now.Add(-4*time.Hour),
			map[string][]byte{"value_vlog/value-l0-000001.log": []byte("seg-B")}, nil, false)
		env.publishSyntheticSnapshot(t, "snap-A", now.Add(-1*time.Hour), now.Add(-1*time.Hour),
			map[string][]byte{"value_vlog/value-l0-000002.log": []byte("seg-A")}, nil, true)

		// Upload seg-C ahead of snapshot manifest publish (old enough that an
		// unfenced GC would treat it as an orphan and delete it).
		segCBytes := []byte("seg-C-brand-new")
		segCSHA := testSHA256(segCBytes)
		segCRelKey := fmt.Sprintf("objects/%s/%s/value-l0-000003.log", segCSHA[:2], segCSHA)
		env.putAt(t, segCRelKey, segCBytes, now.Add(-2*time.Hour))
		mC := makeValidTestManifest("snap-C", now, []objstore.RemoteObjectRef{
			{
				Path:      "value_vlog/value-l0-000003.log",
				ObjectKey: segCRelKey,
				Bytes:     int64(len(segCBytes)),
				SHA256:    segCSHA,
			},
		}, nil)

		metaA, err := mb.Stat(ctx, prefix+"/manifest.json")
		if err != nil {
			t.Fatalf("Stat manifest.json: %v", err)
		}

		pausedCh := make(chan struct{})
		resumeCh := make(chan struct{})
		var resumeOnce sync.Once
		release := func() { resumeOnce.Do(func() { close(resumeCh) }) }
		defer release()

		wrapped := &publishFenceHookBackend{
			MemoryBackend:    mb,
			onPutIfAbsentKey: prefix + "/snapshots/snap-C/manifest.json",
			onPutIfAbsentHook: func() error {
				close(pausedCh)
				<-resumeCh
				return nil
			},
		}

		pubErrCh := make(chan error, 1)
		go func() {
			_, pErr := objstore.PublishManifestConditional(ctx, wrapped, prefix, mC, metaA.ETag)
			pubErrCh <- pErr
		}()

		select {
		case <-pausedCh:
		case pErr := <-pubErrCh:
			t.Fatalf("publisher exited before pausing on PutIfAbsent(snap-C): %v", pErr)
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for publisher to pause on PutIfAbsent(snap-C)")
		}

		// Verify publish lease is stamped on manifest.json and blocks concurrent GC!
		fencedPtr := readPointer(t, mb)
		if !strings.HasPrefix(fencedPtr.GCLeaseID, "pub-") || fencedPtr.GCLeaseExpiresAtUTC == "" {
			t.Fatalf("expected active pub-* lease on manifest.json while creating versioned manifest, got %+v", fencedPtr)
		}
		if _, gcErr := objstore.GarbageCollectRemote(ctx, mb, prefix, objstore.GCOptions{
			KeepRecentSnapshots: 1,
			LeaseTTL:            2 * time.Minute,
		}); !errors.Is(gcErr, objstore.ErrPreconditionFailed) {
			t.Fatalf("expected concurrent GC blocked with ErrPreconditionFailed by active publish fence, got %v", gcErr)
		}
		if !env.exists(segCRelKey) || !env.exists("snapshots/snap-B/manifest.json") || !env.exists(mB.RemoteSegments[0].ObjectKey) {
			t.Fatal("concurrent GC deleted objects while publish fence was active!")
		}

		// Resume publisher -> commits snap-C cleanly and clears publish lease!
		release()
		select {
		case pErr := <-pubErrCh:
			if pErr != nil {
				t.Fatalf("resumed brand-new publish failed: %v", pErr)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for resumed brand-new publish")
		}

		finalPtr := readPointer(t, mb)
		if finalPtr.SnapshotID != "snap-C" || finalPtr.GCLeaseID != "" || finalPtr.GCLeaseExpiresAtUTC != "" {
			t.Fatalf("unexpected pointer manifest after snap-C commit: %+v", finalPtr)
		}
		if !env.exists("snapshots/snap-C/manifest.json") || !env.exists(segCRelKey) {
			t.Fatal("committed snap-C versioned manifest or seg-C missing")
		}
	})

	// 3. Injected error on PutIfAbsent(versionedKey) MUST cleanly release the
	//    publish lease so subsequent GC and publishes succeed immediately.
	t.Run("VersionedWriteErrorReleasesPublishLease", func(t *testing.T) {
		now := time.Now().UTC()
		mb := objstore.NewMemoryBackend()
		env := &gcTestEnv{mb: mb, prefix: prefix, now: now}
		env.publishSyntheticSnapshot(t, "snap-B", now.Add(-4*time.Hour), now.Add(-4*time.Hour),
			map[string][]byte{"value_vlog/value-l0-000001.log": []byte("seg-B")}, nil, false)
		mA := env.publishSyntheticSnapshot(t, "snap-A", now.Add(-1*time.Hour), now.Add(-1*time.Hour),
			map[string][]byte{"value_vlog/value-l0-000002.log": []byte("seg-A")}, nil, true)

		metaA, err := mb.Stat(ctx, prefix+"/manifest.json")
		if err != nil {
			t.Fatalf("Stat manifest.json: %v", err)
		}

		errInjected := errors.New("injected versioned PutIfAbsent failure")
		wrapped := &publishFenceHookBackend{
			MemoryBackend:    mb,
			onPutIfAbsentKey: prefix + "/snapshots/snap-fail/manifest.json",
			onPutIfAbsentHook: func() error {
				return errInjected
			},
		}

		mFail := makeValidTestManifest("snap-fail", now, nil, nil)
		_, pubErr := objstore.PublishManifestConditional(ctx, wrapped, prefix, mFail, metaA.ETag)
		if !errors.Is(pubErr, errInjected) {
			t.Fatalf("expected injected error, got %v", pubErr)
		}
		if env.exists("snapshots/snap-fail/manifest.json") {
			t.Fatal("failed versioned manifest unexpectedly exists")
		}
		ptr := readPointer(t, mb)
		if ptr.SnapshotID != mA.SnapshotID || ptr.GCLeaseID != "" || ptr.GCLeaseExpiresAtUTC != "" {
			t.Fatalf("expected publish lease released after error, got %+v", ptr)
		}

		// Subsequent GC and fresh publish must both succeed immediately.
		if _, gcErr := objstore.GarbageCollectRemote(ctx, mb, prefix, objstore.GCOptions{
			KeepRecentSnapshots: 1,
			LeaseTTL:            2 * time.Minute,
		}); gcErr != nil {
			t.Fatalf("GC after released publish lease failed: %v", gcErr)
		}
		metaAfterGC, err := mb.Stat(ctx, prefix+"/manifest.json")
		if err != nil {
			t.Fatalf("Stat after GC: %v", err)
		}
		mNext := makeValidTestManifest("snap-ok", now.Add(time.Minute), nil, nil)
		if _, err := objstore.PublishManifestConditional(ctx, mb, prefix, mNext, metaAfterGC.ETag); err != nil {
			t.Fatalf("PublishManifestConditional after released publish lease failed: %v", err)
		}
	})

	// 4. Expired publish fence before PutIfAbsent MUST abort without creating
	//    snapshots/<id>/manifest.json and leave no active lease on manifest.json.
	t.Run("ExpiredPublishLeaseBeforePutIfAbsentAbortsWithoutCreatingVersionedManifest", func(t *testing.T) {
		now := time.Now().UTC()
		mb := objstore.NewMemoryBackend()
		env := &gcTestEnv{mb: mb, prefix: prefix, now: now}
		mA := env.publishSyntheticSnapshot(t, "snap-A", now.Add(-1*time.Hour), now.Add(-1*time.Hour),
			map[string][]byte{"value_vlog/value-l0-000002.log": []byte("seg-A")}, nil, true)

		metaA, err := mb.Stat(ctx, prefix+"/manifest.json")
		if err != nil {
			t.Fatalf("Stat manifest.json: %v", err)
		}

		shortCtx, cancel := context.WithTimeout(ctx, 60*time.Millisecond)
		defer cancel()

		wrapped := &publishFenceHookBackend{
			MemoryBackend:    mb,
			onPutIfAbsentKey: prefix + "/snapshots/snap-expired/manifest.json",
			onFirstPointerPut: func() {
				// Wait deterministically until shortCtx (and thus pubLeaseExpires) expires.
				<-shortCtx.Done()
			},
		}

		mExp := makeValidTestManifest("snap-expired", now, nil, nil)
		_, pubErr := objstore.PublishManifestConditional(shortCtx, wrapped, prefix, mExp, metaA.ETag)
		if !errors.Is(pubErr, objstore.ErrPreconditionFailed) {
			t.Fatalf("expected ErrPreconditionFailed on expired publish lease, got %v", pubErr)
		}
		wrapped.mu.Lock()
		piaCalls := wrapped.putIfAbsentCalls
		wrapped.mu.Unlock()
		if piaCalls != 0 {
			t.Fatalf("expected 0 PutIfAbsent calls after publish lease expiry, got %d", piaCalls)
		}
		if env.exists("snapshots/snap-expired/manifest.json") {
			t.Fatal("expired publish lease still created snapshots/snap-expired/manifest.json!")
		}
		ptr := readPointer(t, mb)
		if ptr.SnapshotID != mA.SnapshotID || ptr.GCLeaseID != "" || ptr.GCLeaseExpiresAtUTC != "" {
			t.Fatalf("expected clean pointer with no active lease after expired publish abort, got %+v", ptr)
		}
	})
}

func TestGarbageCollectRemote_RollbackPointerRetention(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	const prefix = "rb-gc"

	t.Run("RetainsRollbackTargetAndReferencedObjects", func(t *testing.T) {
		mb := objstore.NewMemoryBackend()
		env := &gcTestEnv{mb: mb, prefix: prefix, now: now}

		mOld := env.publishSyntheticSnapshot(t, "snap-old", now.Add(-5*time.Hour), now.Add(-5*time.Hour),
			map[string][]byte{"value_vlog/value-l0-000001.log": []byte("seg-old")},
			map[string][]byte{"column_assets/t/000001.tca": []byte("col-old")}, false)
		mRollback := env.publishSyntheticSnapshot(t, "snap-prev", now.Add(-4*time.Hour), now.Add(-4*time.Hour),
			map[string][]byte{"value_vlog/value-l0-000002.log": []byte("seg-prev")},
			map[string][]byte{"column_assets/t/000002.tca": []byte("col-prev")}, false)
		mLive := env.publishSyntheticSnapshot(t, "snap-live", now.Add(-1*time.Hour), now.Add(-1*time.Hour),
			map[string][]byte{"value_vlog/value-l0-000003.log": []byte("seg-live")},
			map[string][]byte{"column_assets/t/000003.tca": []byte("col-live")}, true)

		env.putAt(t, "previous_snapshot.json", []byte(`{"snapshot_id":"snap-prev"}`), now.Add(-1*time.Hour))

		stats, err := objstore.GarbageCollectRemote(ctx, mb, prefix, objstore.GCOptions{
			RollbackPointerKey:  "previous_snapshot.json",
			KeepRecentSnapshots: 1,
			Now:                 func() time.Time { return now },
		})
		if err != nil {
			t.Fatalf("GarbageCollectRemote: %v", err)
		}
		if stats.SnapshotsRetained != 2 {
			t.Fatalf("SnapshotsRetained=%d want 2", stats.SnapshotsRetained)
		}
		if stats.ExpiredManifestsDeleted != 1 || stats.UnreferencedObjectsDeleted != 3 {
			t.Fatalf("unexpected deletion stats: %+v", stats)
		}
		// Rollback snapshot and all referenced objects must survive.
		for _, keep := range []string{
			"previous_snapshot.json",
			"snapshots/snap-prev/manifest.json",
			mRollback.MetaFile,
			mRollback.RemoteSegments[0].ObjectKey,
			mRollback.RemoteColumnAssets[0].ObjectKey,
			"snapshots/snap-live/manifest.json",
			mLive.MetaFile,
			mLive.RemoteSegments[0].ObjectKey,
			mLive.RemoteColumnAssets[0].ObjectKey,
		} {
			if !env.exists(keep) {
				t.Fatalf("expected retained object %q to exist", keep)
			}
		}
		// Unreferenced older snapshot and its objects must be deleted.
		for _, gone := range []string{
			"snapshots/snap-old/manifest.json",
			mOld.MetaFile,
			mOld.RemoteSegments[0].ObjectKey,
			mOld.RemoteColumnAssets[0].ObjectKey,
		} {
			if env.exists(gone) {
				t.Fatalf("expected expired object %q to be deleted", gone)
			}
		}
	})

	t.Run("MissingRollbackPointerAllowed", func(t *testing.T) {
		mb := objstore.NewMemoryBackend()
		env := &gcTestEnv{mb: mb, prefix: prefix, now: now}
		mOld := env.publishSyntheticSnapshot(t, "snap-old", now.Add(-5*time.Hour), now.Add(-5*time.Hour),
			map[string][]byte{"value_vlog/value-l0-000001.log": []byte("seg-old")}, nil, false)
		env.publishSyntheticSnapshot(t, "snap-live", now.Add(-1*time.Hour), now.Add(-1*time.Hour),
			map[string][]byte{"value_vlog/value-l0-000002.log": []byte("seg-live")}, nil, true)

		stats, err := objstore.GarbageCollectRemote(ctx, mb, prefix, objstore.GCOptions{
			RollbackPointerKey:  "previous_snapshot.json",
			KeepRecentSnapshots: 1,
			Now:                 func() time.Time { return now },
		})
		if err != nil {
			t.Fatalf("GarbageCollectRemote with missing rollback pointer: %v", err)
		}
		if stats.ExpiredManifestsDeleted != 1 || env.exists(mOld.RemoteSegments[0].ObjectKey) {
			t.Fatalf("expected snap-old deleted, stats=%+v", stats)
		}
	})

	t.Run("ExplicitNullSnapshotIDMeansNoRollbackTarget", func(t *testing.T) {
		mb := objstore.NewMemoryBackend()
		env := &gcTestEnv{mb: mb, prefix: prefix, now: now}
		mOld := env.publishSyntheticSnapshot(t, "snap-old", now.Add(-5*time.Hour), now.Add(-5*time.Hour),
			map[string][]byte{"value_vlog/value-l0-000001.log": []byte("seg-old")}, nil, false)
		env.publishSyntheticSnapshot(t, "snap-live", now.Add(-1*time.Hour), now.Add(-1*time.Hour),
			map[string][]byte{"value_vlog/value-l0-000002.log": []byte("seg-live")}, nil, true)
		env.putAt(t, "previous_snapshot.json", []byte(`{"snapshot_id": null}`), now.Add(-1*time.Hour))

		stats, err := objstore.GarbageCollectRemote(ctx, mb, prefix, objstore.GCOptions{
			RollbackPointerKey:  "previous_snapshot.json",
			KeepRecentSnapshots: 1,
			Now:                 func() time.Time { return now },
		})
		if err != nil {
			t.Fatalf("GarbageCollectRemote with null rollback snapshot_id: %v", err)
		}
		if stats.SnapshotsRetained != 1 || stats.ExpiredManifestsDeleted != 1 || env.exists(mOld.RemoteSegments[0].ObjectKey) {
			t.Fatalf("expected snap-old collected when rollback snapshot_id is null, stats=%+v", stats)
		}
	})

	t.Run("MalformedAndInvalidRollbackPointerFailClosed", func(t *testing.T) {
		cases := []struct {
			name    string
			key     string
			payload string
			setFile bool
		}{
			{name: "InvalidKeyTraversal", key: "../previous_snapshot.json", setFile: false},
			{name: "MalformedJSON", key: "previous_snapshot.json", payload: `{bad`, setFile: true},
			{name: "NullRootJSON", key: "previous_snapshot.json", payload: `null`, setFile: true},
			{name: "ArrayRootJSON", key: "previous_snapshot.json", payload: `["snap-old"]`, setFile: true},
			{name: "StringRootJSON", key: "previous_snapshot.json", payload: `"snap-old"`, setFile: true},
			{name: "MissingSnapshotIDField", key: "previous_snapshot.json", payload: `{}`, setFile: true},
			{name: "EmptySnapshotID", key: "previous_snapshot.json", payload: `{"snapshot_id":""}`, setFile: true},
			{name: "WhitespaceSnapshotID", key: "previous_snapshot.json", payload: `{"snapshot_id":" snap-old "}`, setFile: true},
			{name: "TraversalSnapshotID", key: "previous_snapshot.json", payload: `{"snapshot_id":"../evil"}`, setFile: true},
			{name: "SlashSnapshotID", key: "previous_snapshot.json", payload: `{"snapshot_id":"a/b"}`, setFile: true},
			{name: "NumericSnapshotID", key: "previous_snapshot.json", payload: `{"snapshot_id":123}`, setFile: true},
			{name: "TrailingGarbage", key: "previous_snapshot.json", payload: `{"snapshot_id":null} {}`, setFile: true},
			{name: "DuplicateSnapshotID_NullLast", key: "previous_snapshot.json", payload: `{"snapshot_id":"snap-old","snapshot_id":null}`, setFile: true},
			{name: "DuplicateSnapshotID_ValueLast", key: "previous_snapshot.json", payload: `{"snapshot_id":null,"snapshot_id":"snap-old"}`, setFile: true},
			{name: "InvalidUTF8InSnapshotID", key: "previous_snapshot.json", payload: "{\"snapshot_id\":\"snap-\xff\"}", setFile: true},
			{name: "MissingReferencedManifest", key: "previous_snapshot.json", payload: `{"snapshot_id":"snap-does-not-exist"}`, setFile: true},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				mb := objstore.NewMemoryBackend()
				env := &gcTestEnv{mb: mb, prefix: prefix, now: now}
				mOld := env.publishSyntheticSnapshot(t, "snap-old", now.Add(-5*time.Hour), now.Add(-5*time.Hour),
					map[string][]byte{"value_vlog/value-l0-000001.log": []byte("seg-old")}, nil, false)
				env.publishSyntheticSnapshot(t, "snap-live", now.Add(-1*time.Hour), now.Add(-1*time.Hour),
					map[string][]byte{"value_vlog/value-l0-000002.log": []byte("seg-live")}, nil, true)
				if tc.setFile {
					env.putAt(t, tc.key, []byte(tc.payload), now.Add(-1*time.Hour))
				}

				if _, err := objstore.GarbageCollectRemote(ctx, mb, prefix, objstore.GCOptions{
					RollbackPointerKey:  tc.key,
					KeepRecentSnapshots: 1,
					Now:                 func() time.Time { return now },
				}); err == nil {
					t.Fatalf("expected error for %s", tc.name)
				}
				if !env.exists("snapshots/snap-old/manifest.json") || !env.exists(mOld.RemoteSegments[0].ObjectKey) {
					t.Fatalf("fail-closed violation for %s: expired snapshot or object was deleted", tc.name)
				}
			})
		}
	})

	t.Run("RollbackPointerChangedDuringSweepFailsClosed", func(t *testing.T) {
		for _, tc := range []struct {
			name        string
			initialSet  bool
			initialBody string
			mutate      func(mb *objstore.MemoryBackend)
		}{
			{
				name:        "ChangedToPointAtOldSnapshot",
				initialSet:  true,
				initialBody: `{"snapshot_id":null}`,
				mutate: func(mb *objstore.MemoryBackend) {
					_ = mb.Put(ctx, prefix+"/previous_snapshot.json", []byte(`{"snapshot_id":"snap-old"}`), "application/json")
				},
			},
			{
				name:       "AppearedDuringSweep",
				initialSet: false,
				mutate: func(mb *objstore.MemoryBackend) {
					_ = mb.Put(ctx, prefix+"/previous_snapshot.json", []byte(`{"snapshot_id":"snap-old"}`), "application/json")
				},
			},
			{
				name:        "RemovedDuringSweep",
				initialSet:  true,
				initialBody: `{"snapshot_id":null}`,
				mutate: func(mb *objstore.MemoryBackend) {
					_ = mb.Delete(ctx, prefix+"/previous_snapshot.json")
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				mb := objstore.NewMemoryBackend()
				env := &gcTestEnv{mb: mb, prefix: prefix, now: now}
				mOld := env.publishSyntheticSnapshot(t, "snap-old", now.Add(-5*time.Hour), now.Add(-5*time.Hour),
					map[string][]byte{"value_vlog/value-l0-000001.log": []byte("seg-old")}, nil, false)
				env.publishSyntheticSnapshot(t, "snap-live", now.Add(-1*time.Hour), now.Add(-1*time.Hour),
					map[string][]byte{"value_vlog/value-l0-000002.log": []byte("seg-live")}, nil, true)
				if tc.initialSet {
					env.putAt(t, "previous_snapshot.json", []byte(tc.initialBody), now.Add(-1*time.Hour))
				}

				hooked := &rollbackMutatingListBackend{
					MemoryBackend: mb,
					onListPrefix:  prefix + "/snapshots/",
					hook: func() {
						tc.mutate(mb)
					},
				}

				_, err := objstore.GarbageCollectRemote(ctx, hooked, prefix, objstore.GCOptions{
					RollbackPointerKey:  "previous_snapshot.json",
					KeepRecentSnapshots: 1,
					Now:                 func() time.Time { return now },
				})
				if !errors.Is(err, objstore.ErrPreconditionFailed) {
					t.Fatalf("%s: expected ErrPreconditionFailed, got %v", tc.name, err)
				}
				if !env.exists("snapshots/snap-old/manifest.json") || !env.exists(mOld.RemoteSegments[0].ObjectKey) {
					t.Fatalf("%s: fail-closed violation: expired snapshot or object was deleted", tc.name)
				}
			})
		}
	})
}

type rollbackMutatingListBackend struct {
	*objstore.MemoryBackend
	onListPrefix string
	once         sync.Once
	hook         func()
}

func (b *rollbackMutatingListBackend) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return b.MemoryBackend.GetWithETag(ctx, key)
}

func (b *rollbackMutatingListBackend) List(ctx context.Context, prefix, cursor string, maxKeys int) (objstore.ListPage, error) {
	page, err := b.MemoryBackend.List(ctx, prefix, cursor, maxKeys)
	if err == nil && prefix == b.onListPrefix && b.hook != nil {
		b.once.Do(b.hook)
	}
	return page, err
}

func TestGarbageCollectRemote_LiveVsSnapshotManifestDriftFailClosed(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	const prefix = "drift-gc"

	cases := []struct {
		name   string
		mutate func(m *objstore.SnapshotManifest)
	}{
		{
			name: "MetaFileDrift",
			mutate: func(m *objstore.SnapshotManifest) {
				m.MetaFile = "snapshots/snap-live/other-meta.tar.zst"
			},
		},
		{
			name: "MetaSHA256Drift",
			mutate: func(m *objstore.SnapshotManifest) {
				m.MetaSHA256 = strings.Repeat("a", 64)
			},
		},
		{
			name: "MetaBytesDrift",
			mutate: func(m *objstore.SnapshotManifest) {
				m.MetaBytes++
			},
		},
		{
			name: "RemoteSegmentsDrift",
			mutate: func(m *objstore.SnapshotManifest) {
				m.RemoteSegments[0].Bytes++
			},
		},
		{
			name: "RemoteColumnAssetsDrift",
			mutate: func(m *objstore.SnapshotManifest) {
				m.RemoteColumnAssets[0].SHA256 = strings.Repeat("b", 64)
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mb := objstore.NewMemoryBackend()
			env := &gcTestEnv{mb: mb, prefix: prefix, now: now}
			mOld := env.publishSyntheticSnapshot(t, "snap-old", now.Add(-5*time.Hour), now.Add(-5*time.Hour),
				map[string][]byte{"value_vlog/value-l0-000001.log": []byte("seg-old")}, nil, false)
			mLive := env.publishSyntheticSnapshot(t, "snap-live", now.Add(-1*time.Hour), now.Add(-1*time.Hour),
				map[string][]byte{"value_vlog/value-l0-000002.log": []byte("seg-live")},
				map[string][]byte{"column_assets/t/000002.tca": []byte("col-live")}, true)

			drifted := *mLive
			drifted.RemoteSegments = append([]objstore.RemoteObjectRef(nil), mLive.RemoteSegments...)
			drifted.RemoteColumnAssets = append([]objstore.RemoteObjectRef(nil), mLive.RemoteColumnAssets...)
			tc.mutate(&drifted)
			rawDrifted, err := json.Marshal(&drifted)
			if err != nil {
				t.Fatalf("marshal drifted manifest: %v", err)
			}
			env.putAt(t, "manifest.json", rawDrifted, now.Add(-30*time.Minute))

			if _, err := objstore.GarbageCollectRemote(ctx, mb, prefix, objstore.GCOptions{
				KeepRecentSnapshots: 1,
				Now:                 func() time.Time { return now },
			}); err == nil || !strings.Contains(err.Error(), "drifted") {
				t.Fatalf("expected drift error for %s, got %v", tc.name, err)
			}
			if !env.exists("snapshots/snap-old/manifest.json") || !env.exists(mOld.RemoteSegments[0].ObjectKey) {
				t.Fatalf("fail-closed violation for %s: deleted objects despite live/snapshot drift", tc.name)
			}
		})
	}
}

func TestGarbageCollectRemote_ByteAccounting(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	const prefix = "acct-gc"

	mb := objstore.NewMemoryBackend()
	env := &gcTestEnv{mb: mb, prefix: prefix, now: now}

	// Expired old snapshot (manifest + meta + seg) -> deleted (BytesReclaimed).
	mOld := env.publishSyntheticSnapshot(t, "snap-old", now.Add(-6*time.Hour), now.Add(-6*time.Hour),
		map[string][]byte{"value_vlog/value-l0-000001.log": []byte("old-segment-bytes-12345")}, nil, false)
	// Expired-by-retention snapshot whose manifest is TOO NEW -> manifest skipped
	// (SkippedTooNewBytes); its meta & seg stay retained (BytesRetained).
	mTooNew := env.publishSyntheticSnapshot(t, "snap-too-new", now.Add(-5*time.Hour), now.Add(-5*time.Minute),
		map[string][]byte{"value_vlog/value-l0-000002.log": []byte("toonew-seg")}, nil, false)
	// Live snapshot -> all retained (BytesRetained).
	mLive := env.publishSyntheticSnapshot(t, "snap-live", now.Add(-2*time.Hour), now.Add(-2*time.Hour),
		map[string][]byte{"value_vlog/value-l0-000003.log": []byte("live-seg-payload")},
		map[string][]byte{"column_assets/t/000003.tca": []byte("live-col")}, true)

	// Unreferenced old object -> deleted (BytesReclaimed).
	oldOrphanData := []byte("orphan-old-data")
	oldOrphanSHA := testSHA256(oldOrphanData)
	oldOrphanKey := fmt.Sprintf("objects/%s/%s/orphan-old.log", oldOrphanSHA[:2], oldOrphanSHA)
	env.putAt(t, oldOrphanKey, oldOrphanData, now.Add(-6*time.Hour))

	// Unreferenced too-new object -> skipped (SkippedTooNewBytes).
	newOrphanData := []byte("orphan-new-data-987654")
	newOrphanSHA := testSHA256(newOrphanData)
	newOrphanKey := fmt.Sprintf("objects/%s/%s/orphan-new.log", newOrphanSHA[:2], newOrphanSHA)
	env.putAt(t, newOrphanKey, newOrphanData, now.Add(-2*time.Minute))

	sizeOf := func(relKey string) int64 {
		meta, err := mb.Stat(ctx, prefix+"/"+relKey)
		if err != nil {
			t.Fatalf("Stat(%q): %v", relKey, err)
		}
		return meta.Size
	}

	wantReclaimed := sizeOf("snapshots/snap-old/manifest.json") +
		sizeOf(mOld.MetaFile) +
		sizeOf(mOld.RemoteSegments[0].ObjectKey) +
		sizeOf(oldOrphanKey)

	wantSkippedBytes := sizeOf("snapshots/snap-too-new/manifest.json") +
		sizeOf(newOrphanKey)

	wantRetained := sizeOf("snapshots/snap-live/manifest.json") +
		sizeOf(mLive.MetaFile) +
		sizeOf(mLive.RemoteSegments[0].ObjectKey) +
		sizeOf(mLive.RemoteColumnAssets[0].ObjectKey) +
		sizeOf(mTooNew.MetaFile) +
		sizeOf(mTooNew.RemoteSegments[0].ObjectKey)

	stats, err := objstore.GarbageCollectRemote(ctx, mb, prefix, objstore.GCOptions{
		KeepRecentSnapshots: 1,
		MinObjectAge:        30 * time.Minute,
		Now:                 func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("GarbageCollectRemote: %v", err)
	}
	if stats.BytesReclaimed != wantReclaimed {
		t.Fatalf("BytesReclaimed=%d want %d (stats=%+v)", stats.BytesReclaimed, wantReclaimed, stats)
	}
	if stats.SkippedTooNew != 2 || stats.SkippedTooNewBytes != wantSkippedBytes {
		t.Fatalf("SkippedTooNew=%d/%d want 2/%d (stats=%+v)", stats.SkippedTooNew, stats.SkippedTooNewBytes, wantSkippedBytes, stats)
	}
	if stats.BytesRetained != wantRetained {
		t.Fatalf("BytesRetained=%d want %d (stats=%+v)", stats.BytesRetained, wantRetained, stats)
	}
	// Conservation invariant across all scanned managed objects.
	wantTotal := wantReclaimed + wantSkippedBytes + wantRetained
	if stats.BytesReclaimed+stats.SkippedTooNewBytes+stats.BytesRetained != wantTotal {
		t.Fatalf("byte conservation failed: %+v != %d", stats, wantTotal)
	}
}
