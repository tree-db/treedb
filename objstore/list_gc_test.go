package objstore_test

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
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
		if err := s.mb.Put(ctx, key, buf.Bytes(), r.Header.Get("Content-Type")); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		meta, _ := s.mb.Stat(ctx, key)
		w.Header().Set("ETag", meta.ETag)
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

	t.Run("URLEncodingTypeDecoded", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <EncodingType>url</EncodingType>
  <IsTruncated>false</IsTruncated>
  <Contents>
    <Key>dir%2Ffile+name.log</Key>
    <LastModified>2026-12-15T06:30:00.123Z</LastModified>
    <ETag>&quot;abc123&quot;</ETag>
    <Size>42</Size>
  </Contents>
</ListBucketResult>`))
		}))
		defer srv.Close()
		hb := objstore.NewHTTPBackend(srv.URL, srv.Client(), nil)
		page, err := hb.List(ctx, "", "", 10)
		if err != nil {
			t.Fatalf("List url-encoded: %v", err)
		}
		if len(page.Objects) != 1 || page.Objects[0].Key != "dir/file name.log" || page.Objects[0].ETag != `"abc123"` || page.Objects[0].Size != 42 {
			t.Fatalf("unexpected decoded entry: %+v", page.Objects)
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
	env.putAt(t, "objects/aa/deadbeef/orphan.log", []byte("orphan"), env.now.Add(-2*time.Hour))
	env.putAt(t, "snapshots/snap-corrupt/manifest.json", []byte("{corrupt"), env.now.Add(-2*time.Hour))
	if _, err := objstore.GarbageCollectRemote(ctx, env.mb, "", objstore.GCOptions{KeepRecentSnapshots: 1}); err == nil {
		t.Fatal("expected GarbageCollectRemote to fail closed on corrupt versioned snapshot manifest")
	}
	if !env.exists("objects/aa/deadbeef/orphan.log") {
		t.Fatal("orphan object must NOT be deleted when a versioned manifest is corrupt")
	}

	// 7. Empty prefix ("") works cleanly once corrupt manifest is removed.
	_ = env.mb.Delete(ctx, "snapshots/snap-corrupt/manifest.json")
	statsEmptyPrefix, err := objstore.GarbageCollectRemote(ctx, env.mb, "", objstore.GCOptions{KeepRecentSnapshots: 1})
	if err != nil {
		t.Fatalf("GC empty prefix: %v", err)
	}
	if statsEmptyPrefix.UnreferencedObjectsDeleted != 1 || env.exists("objects/aa/deadbeef/orphan.log") {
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
	env.putAt(t, "objects/ff/deadbeef/orphan-old.log", []byte("orphan-old-bytes"), baseNow.Add(-2*time.Hour))
	env.putAt(t, "objects/ee/cafebabe/inflight-new.log", []byte("inflight-upload-bytes"), baseNow.Add(-5*time.Minute))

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
		"objects/ee/cafebabe/inflight-new.log", // protected by MinObjectAge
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
		"objects/ff/deadbeef/orphan-old.log",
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
	if env.exists("objects/ee/cafebabe/inflight-new.log") {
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
		orphanKey := prefix + "/objects/00/deadbeef/orphan.log"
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
