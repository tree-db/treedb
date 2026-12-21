package objstore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestConformance(t *testing.T) {
	t.Run("MemoryBackend", func(t *testing.T) {
		runBackendConformance(t, func(t *testing.T) Backend {
			t.Helper()
			return NewMemoryBackend()
		})
	})

	t.Run("FSBackend", func(t *testing.T) {
		runBackendConformance(t, func(t *testing.T) Backend {
			t.Helper()
			b, err := NewFSBackend(t.TempDir())
			if err != nil {
				t.Fatalf("NewFSBackend: %v", err)
			}
			return b
		})
	})

	t.Run("HTTPBackend", func(t *testing.T) {
		runBackendConformance(t, func(t *testing.T) Backend {
			t.Helper()
			srv := newConformanceS3Server(t, nil)
			return NewHTTPBackend(srv.URL, srv.Client(), nil)
		})
	})

	t.Run("SigV4Transport", func(t *testing.T) {
		runBackendConformance(t, func(t *testing.T) Backend {
			t.Helper()
			const (
				accessKey = "AKIAIOSFODNN7EXAMPLE"
				secretKey = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
				region    = "us-east-1"
				service   = "s3"
			)
			fixedNow := func() time.Time {
				return time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
			}
			var verified atomic.Int64
			srv := newConformanceS3Server(t, func(t *testing.T, w http.ResponseWriter, r *http.Request) bool {
				t.Helper()
				if !verifyConformanceSigV4Request(t, w, r, accessKey, secretKey, region, service, fixedNow()) {
					return false
				}
				verified.Add(1)
				return true
			})
			t.Cleanup(func() {
				if verified.Load() == 0 {
					t.Errorf("expected at least one SigV4-verified request")
				}
			})
			b, err := NewS3SigV4Backend(srv.URL, SigV4Config{
				AccessKeyID:     accessKey,
				SecretAccessKey: secretKey,
				Region:          region,
				Service:         service,
				Now:             fixedNow,
			}, srv.Client(), nil)
			if err != nil {
				t.Fatalf("NewS3SigV4Backend: %v", err)
			}
			return b
		})
	})

	t.Run("S3Express", func(t *testing.T) {
		runBackendConformance(t, func(t *testing.T) Backend {
			t.Helper()
			const (
				baseAK     = "AKIAEXPRESSBASE"
				baseSK     = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYBASEKEY"
				sessionAK  = "ASIAEXPRESSSESSION"
				sessionSK  = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYSESSKEY"
				sessionTok = "s3express-conformance-session-token"
				region     = "us-west-2"
				bucket     = "treedb-conformance--usw2-az1--x-s3"
			)
			fixedNow := func() time.Time {
				return time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
			}
			var (
				sessionCalls atomic.Int64
				objectCalls  atomic.Int64
			)
			srv := newConformanceS3ServerWithCreateSession(t,
				func(t *testing.T, w http.ResponseWriter, r *http.Request) {
					t.Helper()
					sessionCalls.Add(1)
					if got := r.Header.Get("x-amz-create-session-mode"); got != "ReadWrite" {
						t.Errorf("CreateSession x-amz-create-session-mode = %q, want ReadWrite", got)
					}
					if !verifyConformanceSigV4Request(t, w, r, baseAK, baseSK, region, "s3express", fixedNow()) {
						return
					}
					exp := fixedNow().Add(5 * time.Minute).Format(time.RFC3339)
					w.Header().Set("Content-Type", "application/xml")
					w.WriteHeader(http.StatusOK)
					_, _ = fmt.Fprintf(w,
						`<CreateSessionResult><Credentials><AccessKeyId>%s</AccessKeyId><SecretAccessKey>%s</SecretAccessKey><SessionToken>%s</SessionToken><Expiration>%s</Expiration></Credentials></CreateSessionResult>`,
						sessionAK, sessionSK, sessionTok, exp,
					)
				},
				func(t *testing.T, w http.ResponseWriter, r *http.Request) bool {
					t.Helper()
					objectCalls.Add(1)
					if got := r.Header.Get("x-amz-s3session-token"); got != sessionTok {
						t.Errorf("S3Express x-amz-s3session-token = %q, want %q", got, sessionTok)
					}
					if got := r.Header.Get("X-Amz-Security-Token"); got != "" {
						t.Errorf("S3Express must not send X-Amz-Security-Token, got %q", got)
					}
					return verifyConformanceSigV4Request(t, w, r, sessionAK, sessionSK, region, "s3express", fixedNow())
				},
			)
			t.Cleanup(func() {
				if sessionCalls.Load() != 1 {
					t.Errorf("CreateSession calls = %d, want 1", sessionCalls.Load())
				}
				if objectCalls.Load() == 0 {
					t.Errorf("expected at least one S3Express object request")
				}
			})
			b, err := NewS3ExpressBackend(S3ExpressConfig{
				Bucket:          bucket,
				Region:          region,
				AccessKeyID:     baseAK,
				SecretAccessKey: baseSK,
				EndpointURL:     srv.URL,
				Now:             fixedNow,
			}, srv.Client(), nil)
			if err != nil {
				t.Fatalf("NewS3ExpressBackend: %v", err)
			}
			return b
		})
	})
}

func runBackendConformance(t *testing.T, factory func(t *testing.T) Backend) {
	t.Helper()
	ctx := context.Background()

	t.Run("PutGetStatRoundTripAndNotFound", func(t *testing.T) {
		b := factory(t)
		const key = "rt/hello.bin"
		payload := []byte("hello, treedb conformance!")

		if err := b.Put(ctx, key, payload, "application/octet-stream"); err != nil {
			t.Fatalf("Put(%q): %v", key, err)
		}
		got, err := b.Get(ctx, key)
		if err != nil {
			t.Fatalf("Get(%q): %v", key, err)
		}
		if !bytes.Equal(got, payload) {
			t.Fatalf("Get(%q) = %q, want %q", key, got, payload)
		}
		meta, err := b.Stat(ctx, key)
		if err != nil {
			t.Fatalf("Stat(%q): %v", key, err)
		}
		if meta.Size != int64(len(payload)) {
			t.Fatalf("Stat(%q).Size = %d, want %d", key, meta.Size, len(payload))
		}
		if meta.ETag == "" {
			t.Fatalf("Stat(%q).ETag is empty", key)
		}

		// Overwrite existing object.
		updated := []byte("updated-payload-value")
		if err := b.Put(ctx, key, updated, "application/octet-stream"); err != nil {
			t.Fatalf("Put overwrite(%q): %v", key, err)
		}
		got, err = b.Get(ctx, key)
		if err != nil {
			t.Fatalf("Get after overwrite(%q): %v", key, err)
		}
		if !bytes.Equal(got, updated) {
			t.Fatalf("Get after overwrite(%q) = %q, want %q", key, got, updated)
		}
		meta2, err := b.Stat(ctx, key)
		if err != nil {
			t.Fatalf("Stat after overwrite(%q): %v", key, err)
		}
		if meta2.Size != int64(len(updated)) {
			t.Fatalf("Stat after overwrite(%q).Size = %d, want %d", key, meta2.Size, len(updated))
		}

		// Empty object round-trip.
		const emptyKey = "rt/empty.bin"
		if err := b.Put(ctx, emptyKey, nil, "application/octet-stream"); err != nil {
			t.Fatalf("Put(%q): %v", emptyKey, err)
		}
		gotEmpty, err := b.Get(ctx, emptyKey)
		if err != nil {
			t.Fatalf("Get(%q): %v", emptyKey, err)
		}
		if len(gotEmpty) != 0 {
			t.Fatalf("Get(%q) len = %d, want 0", emptyKey, len(gotEmpty))
		}
		emptyMeta, err := b.Stat(ctx, emptyKey)
		if err != nil {
			t.Fatalf("Stat(%q): %v", emptyKey, err)
		}
		if emptyMeta.Size != 0 {
			t.Fatalf("Stat(%q).Size = %d, want 0", emptyKey, emptyMeta.Size)
		}

		// Missing object returns ErrNotFound.
		const missingKey = "rt/does-not-exist.bin"
		if _, err := b.Get(ctx, missingKey); !errors.Is(err, ErrNotFound) {
			t.Fatalf("Get(missing) err = %v, want ErrNotFound", err)
		}
		if _, err := b.Stat(ctx, missingKey); !errors.Is(err, ErrNotFound) {
			t.Fatalf("Stat(missing) err = %v, want ErrNotFound", err)
		}
	})

	t.Run("GetRange", func(t *testing.T) {
		b := factory(t)
		const key = "range/data.bin"
		data := []byte("0123456789abcdefghijklmnopqrstuvwxyz")
		if err := b.Put(ctx, key, data, "application/octet-stream"); err != nil {
			t.Fatalf("Put(%q): %v", key, err)
		}

		cases := []struct {
			name   string
			offset int64
			length int64
			want   []byte
		}{
			{name: "first-byte", offset: 0, length: 1, want: data[:1]},
			{name: "last-byte", offset: int64(len(data) - 1), length: 1, want: data[len(data)-1:]},
			{name: "full-range", offset: 0, length: int64(len(data)), want: data},
			{name: "interior", offset: 10, length: 8, want: data[10:18]},
			{name: "eof-clamp", offset: int64(len(data) - 5), length: 32, want: data[len(data)-5:]},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				got, err := b.GetRange(ctx, key, tc.offset, tc.length)
				if err != nil {
					t.Fatalf("GetRange(%d, %d): %v", tc.offset, tc.length, err)
				}
				if !bytes.Equal(got, tc.want) {
					t.Fatalf("GetRange(%d, %d) = %q, want %q", tc.offset, tc.length, got, tc.want)
				}
			})
		}

		// Invalid zero-length read.
		if _, err := b.GetRange(ctx, key, 0, 0); err == nil {
			t.Fatalf("GetRange(0, 0) expected error, got nil")
		}

		// Offset at EOF returns ErrRemoteSnapshotStale.
		if _, err := b.GetRange(ctx, key, int64(len(data)), 4); !errors.Is(err, ErrRemoteSnapshotStale) {
			t.Fatalf("GetRange(offset==len) err = %v, want ErrRemoteSnapshotStale", err)
		}

		// Empty (0-byte) object range read returns ErrRemoteSnapshotStale.
		const emptyKey = "range/empty.bin"
		if err := b.Put(ctx, emptyKey, nil, "application/octet-stream"); err != nil {
			t.Fatalf("Put(%q): %v", emptyKey, err)
		}
		if _, err := b.GetRange(ctx, emptyKey, 0, 4); !errors.Is(err, ErrRemoteSnapshotStale) {
			t.Fatalf("GetRange(empty) err = %v, want ErrRemoteSnapshotStale", err)
		}
	})

	t.Run("GetRangeVerified", func(t *testing.T) {
		b := factory(t)
		vrb, ok := b.(VerifiedRangeBackend)
		if !ok {
			t.Skip("backend does not implement VerifiedRangeBackend")
		}
		const key = "vrange/data.bin"
		data := []byte("abcdefghijklmnopqrstuvwxyz0123456789")
		if err := b.Put(ctx, key, data, "application/octet-stream"); err != nil {
			t.Fatalf("Put(%q): %v", key, err)
		}
		meta, err := b.Stat(ctx, key)
		if err != nil {
			t.Fatalf("Stat(%q): %v", key, err)
		}

		// Exact ETag and size match.
		res, err := vrb.GetRangeVerified(ctx, key, 5, 10, meta.Size, meta.ETag)
		if err != nil {
			t.Fatalf("GetRangeVerified(exact): %v", err)
		}
		if !bytes.Equal(res.Data, data[5:15]) {
			t.Fatalf("GetRangeVerified(exact) data = %q, want %q", res.Data, data[5:15])
		}
		if res.TotalSize != meta.Size {
			t.Fatalf("GetRangeVerified(exact) TotalSize = %d, want %d", res.TotalSize, meta.Size)
		}
		if res.ETag != meta.ETag {
			t.Fatalf("GetRangeVerified(exact) ETag = %q, want %q", res.ETag, meta.ETag)
		}

		// ETag drift returns ErrRemoteSnapshotStale.
		if _, err := vrb.GetRangeVerified(ctx, key, 0, 8, meta.Size, `"00000000000000000000000000000000"`); !errors.Is(err, ErrRemoteSnapshotStale) {
			t.Fatalf("GetRangeVerified(etag drift) err = %v, want ErrRemoteSnapshotStale", err)
		}

		// Size mismatch returns ErrRemoteSnapshotStale.
		if _, err := vrb.GetRangeVerified(ctx, key, 0, 8, meta.Size+1, meta.ETag); !errors.Is(err, ErrRemoteSnapshotStale) {
			t.Fatalf("GetRangeVerified(size mismatch) err = %v, want ErrRemoteSnapshotStale", err)
		}

		// Missing object without expectations.
		const missingKey = "vrange/missing.bin"
		_, isHTTP := b.(*HTTPBackend)
		wantMissingErr := ErrNotFound
		if isHTTP {
			// HTTPBackend.GetRangeVerified maps HTTP 404 to ErrRemoteSnapshotStale.
			wantMissingErr = ErrRemoteSnapshotStale
		}
		if _, err := vrb.GetRangeVerified(ctx, missingKey, 0, 4, -1, ""); !errors.Is(err, wantMissingErr) {
			t.Fatalf("GetRangeVerified(missing, no expectations) err = %v, want %v", err, wantMissingErr)
		}

		// Missing object with expectations returns ErrRemoteSnapshotStale on all backends.
		if _, err := vrb.GetRangeVerified(ctx, missingKey, 0, 4, meta.Size, meta.ETag); !errors.Is(err, ErrRemoteSnapshotStale) {
			t.Fatalf("GetRangeVerified(missing, with expectations) err = %v, want ErrRemoteSnapshotStale", err)
		}
	})

	t.Run("List", func(t *testing.T) {
		b := factory(t)
		lb, ok := b.(ListBackend)
		if !ok {
			t.Skip("backend does not implement ListBackend")
		}
		keys := []string{
			"alpha/02.bin",
			"alpha/01.bin",
			"alpha/03.bin",
			"alpha/05.bin",
			"alpha/04.bin",
			"beta/01.bin",
			"gamma.bin",
		}
		for _, k := range keys {
			if err := b.Put(ctx, k, []byte("payload:"+k), "application/octet-stream"); err != nil {
				t.Fatalf("Put(%q): %v", k, err)
			}
		}

		// Empty prefix lists all objects in deterministic lexicographical order.
		wantAll := append([]string(nil), keys...)
		sort.Strings(wantAll)
		page, err := lb.List(ctx, "", "", 100)
		if err != nil {
			t.Fatalf("List(empty prefix): %v", err)
		}
		if page.Truncated || page.NextCursor != "" {
			t.Fatalf("List(empty prefix) unexpected truncation: truncated=%v cursor=%q", page.Truncated, page.NextCursor)
		}
		if got := objectEntryKeys(page.Objects); !equalStrings(got, wantAll) {
			t.Fatalf("List(empty prefix) keys = %v, want %v", got, wantAll)
		}
		for _, entry := range page.Objects {
			wantSize := int64(len("payload:" + entry.Key))
			if entry.Size != wantSize {
				t.Fatalf("List entry %q size = %d, want %d", entry.Key, entry.Size, wantSize)
			}
			if entry.ETag == "" {
				t.Fatalf("List entry %q has empty ETag", entry.Key)
			}
		}

		// Prefix scoping with pagination (maxKeys=2).
		wantAlpha := []string{
			"alpha/01.bin",
			"alpha/02.bin",
			"alpha/03.bin",
			"alpha/04.bin",
			"alpha/05.bin",
		}
		var (
			collected []string
			cursor    string
			pages     int
		)
		for {
			pages++
			p, err := lb.List(ctx, "alpha/", cursor, 2)
			if err != nil {
				t.Fatalf("List(alpha/, cursor=%q): %v", cursor, err)
			}
			if len(p.Objects) > 2 {
				t.Fatalf("List page size = %d, exceeds maxKeys=2", len(p.Objects))
			}
			collected = append(collected, objectEntryKeys(p.Objects)...)
			if !p.Truncated {
				if p.NextCursor != "" {
					t.Fatalf("List final page has non-empty NextCursor %q", p.NextCursor)
				}
				break
			}
			if p.NextCursor == "" {
				t.Fatalf("List truncated page has empty NextCursor")
			}
			cursor = p.NextCursor
			if pages > 10 {
				t.Fatalf("List pagination did not terminate")
			}
		}
		if pages != 3 {
			t.Fatalf("List(alpha/, maxKeys=2) pages = %d, want 3", pages)
		}
		if !equalStrings(collected, wantAlpha) {
			t.Fatalf("List(alpha/) paginated keys = %v, want %v", collected, wantAlpha)
		}

		// Non-matching prefix returns empty result.
		emptyPage, err := lb.List(ctx, "no-such-prefix/", "", 10)
		if err != nil {
			t.Fatalf("List(no-such-prefix/): %v", err)
		}
		if len(emptyPage.Objects) != 0 || emptyPage.Truncated || emptyPage.NextCursor != "" {
			t.Fatalf("List(no-such-prefix/) = %+v, want empty page", emptyPage)
		}
	})

	t.Run("Conditional", func(t *testing.T) {
		b := factory(t)
		cb, ok := b.(ConditionalBackend)
		if !ok {
			t.Skip("backend does not implement ConditionalBackend")
		}
		const key = "cas/object.bin"
		v1 := []byte("version-1")
		v2 := []byte("version-2")
		v3 := []byte("version-3")

		// PutIfAbsent creates once.
		etag1, err := cb.PutIfAbsent(ctx, key, v1, "application/octet-stream")
		if err != nil {
			t.Fatalf("PutIfAbsent(create): %v", err)
		}
		if etag1 == "" {
			t.Fatalf("PutIfAbsent(create) returned empty ETag")
		}

		// PutIfAbsent conflicts when object already exists.
		if _, err := cb.PutIfAbsent(ctx, key, v2, "application/octet-stream"); !errors.Is(err, ErrPreconditionFailed) {
			t.Fatalf("PutIfAbsent(conflict) err = %v, want ErrPreconditionFailed", err)
		}
		if got, err := b.Get(ctx, key); err != nil || !bytes.Equal(got, v1) {
			t.Fatalf("Get after PutIfAbsent conflict = (%q, %v), want (%q, nil)", got, err, v1)
		}

		// PutIfMatch updates with current ETag.
		etag2, err := cb.PutIfMatch(ctx, key, v2, "application/octet-stream", etag1)
		if err != nil {
			t.Fatalf("PutIfMatch(valid): %v", err)
		}
		if etag2 == "" {
			t.Fatalf("PutIfMatch(valid) returned empty ETag")
		}
		if got, err := b.Get(ctx, key); err != nil || !bytes.Equal(got, v2) {
			t.Fatalf("Get after PutIfMatch = (%q, %v), want (%q, nil)", got, err, v2)
		}

		// PutIfMatch fails with stale ETag and preserves v2.
		if _, err := cb.PutIfMatch(ctx, key, v3, "application/octet-stream", etag1); !errors.Is(err, ErrPreconditionFailed) {
			t.Fatalf("PutIfMatch(stale) err = %v, want ErrPreconditionFailed", err)
		}
		if got, err := b.Get(ctx, key); err != nil || !bytes.Equal(got, v2) {
			t.Fatalf("Get after stale PutIfMatch = (%q, %v), want (%q, nil)", got, err, v2)
		}

		// PutIfMatch on missing key returns ErrPreconditionFailed.
		if _, err := cb.PutIfMatch(ctx, "cas/missing.bin", v1, "application/octet-stream", etag1); !errors.Is(err, ErrPreconditionFailed) {
			t.Fatalf("PutIfMatch(missing) err = %v, want ErrPreconditionFailed", err)
		}
	})

	t.Run("Delete", func(t *testing.T) {
		b := factory(t)
		db, ok := b.(DeleteBackend)
		if !ok {
			t.Skip("backend does not implement DeleteBackend")
		}
		const key = "del/object.bin"
		if err := b.Put(ctx, key, []byte("to-delete"), "application/octet-stream"); err != nil {
			t.Fatalf("Put(%q): %v", key, err)
		}
		if err := db.Delete(ctx, key); err != nil {
			t.Fatalf("Delete(existing): %v", err)
		}
		if _, err := b.Get(ctx, key); !errors.Is(err, ErrNotFound) {
			t.Fatalf("Get after Delete err = %v, want ErrNotFound", err)
		}
		if _, err := b.Stat(ctx, key); !errors.Is(err, ErrNotFound) {
			t.Fatalf("Stat after Delete err = %v, want ErrNotFound", err)
		}
		// Deleting again is idempotent.
		if err := db.Delete(ctx, key); err != nil {
			t.Fatalf("Delete(already deleted): %v", err)
		}
		// Deleting a key that never existed is idempotent.
		if err := db.Delete(ctx, "del/never-existed.bin"); err != nil {
			t.Fatalf("Delete(missing): %v", err)
		}
	})
}

func TestConformanceHTTPFaultInjection(t *testing.T) {
	ctx := context.Background()

	t.Run("HTTP404", func(t *testing.T) {
		var rangeCalls atomic.Int64
		var secondFresh atomic.Bool
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Range") != "" {
				if rangeCalls.Add(1) == 2 {
					secondFresh.Store(strings.Contains(r.Header.Get("Cache-Control"), "no-cache"))
				}
			}
			http.Error(w, "not found", http.StatusNotFound)
		}))
		defer srv.Close()

		b := NewHTTPBackend(srv.URL, srv.Client(), nil)
		if _, err := b.Get(ctx, "obj"); !errors.Is(err, ErrNotFound) {
			t.Fatalf("Get 404 err = %v, want ErrNotFound", err)
		}
		if _, err := b.Stat(ctx, "obj"); !errors.Is(err, ErrNotFound) {
			t.Fatalf("Stat 404 err = %v, want ErrNotFound", err)
		}
		if _, err := b.GetRangeVerified(ctx, "obj", 0, 10, 20, `"abc"`); !errors.Is(err, ErrRemoteSnapshotStale) {
			t.Fatalf("GetRangeVerified 404 err = %v, want ErrRemoteSnapshotStale", err)
		}
		if got := rangeCalls.Load(); got != 2 {
			t.Fatalf("GetRangeVerified 404 attempts = %d, want 2", got)
		}
		if !secondFresh.Load() {
			t.Fatalf("expected second 404 retry to set Cache-Control: no-cache")
		}
	})

	t.Run("HTTP412", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusPreconditionFailed)
		}))
		defer srv.Close()

		b := NewHTTPBackend(srv.URL, srv.Client(), nil)
		if _, err := b.PutIfAbsent(ctx, "obj", []byte("x"), "application/octet-stream"); !errors.Is(err, ErrPreconditionFailed) {
			t.Fatalf("PutIfAbsent 412 err = %v, want ErrPreconditionFailed", err)
		}
		if _, err := b.PutIfMatch(ctx, "obj", []byte("x"), "application/octet-stream", `"etag1"`); !errors.Is(err, ErrPreconditionFailed) {
			t.Fatalf("PutIfMatch 412 err = %v, want ErrPreconditionFailed", err)
		}
	})

	t.Run("HTTP416", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Range", "bytes */20")
			w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
		}))
		defer srv.Close()

		b := NewHTTPBackend(srv.URL, srv.Client(), nil)
		if _, err := b.GetRangeVerified(ctx, "obj", 30, 10, 20, `"etag1"`); !errors.Is(err, ErrRemoteSnapshotStale) {
			t.Fatalf("GetRangeVerified 416 err = %v, want ErrRemoteSnapshotStale", err)
		}
	})

	t.Run("HTTP503RetryThenSuccess", func(t *testing.T) {
		var calls atomic.Int64
		var secondFresh atomic.Bool
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			n := calls.Add(1)
			if n == 1 {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			secondFresh.Store(strings.Contains(r.Header.Get("Cache-Control"), "no-cache"))
			w.Header().Set("Content-Range", "bytes 0-3/10")
			w.Header().Set("ETag", `"v1"`)
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write([]byte("abcd"))
		}))
		defer srv.Close()

		b := NewHTTPBackend(srv.URL, srv.Client(), nil)
		res, err := b.GetRangeVerified(ctx, "obj", 0, 4, 10, `"v1"`)
		if err != nil {
			t.Fatalf("GetRangeVerified transient 503: %v", err)
		}
		if string(res.Data) != "abcd" || res.TotalSize != 10 || res.ETag != `"v1"` {
			t.Fatalf("unexpected response: %+v", res)
		}
		if got := calls.Load(); got != 2 {
			t.Fatalf("transient 503 attempts = %d, want 2", got)
		}
		if !secondFresh.Load() {
			t.Fatalf("expected retry after 503 to set Cache-Control: no-cache")
		}
	})

	t.Run("HTTP503PersistentFailure", func(t *testing.T) {
		var calls atomic.Int64
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			calls.Add(1)
			w.WriteHeader(http.StatusServiceUnavailable)
		}))
		defer srv.Close()

		b := NewHTTPBackend(srv.URL, srv.Client(), nil)
		if _, err := b.GetRangeVerified(ctx, "obj", 0, 4, 10, `"v1"`); !errors.Is(err, ErrRangeUnavailable) {
			t.Fatalf("GetRangeVerified persistent 503 err = %v, want ErrRangeUnavailable", err)
		}
		if got := calls.Load(); got != 2 {
			t.Fatalf("persistent 503 attempts = %d, want 2", got)
		}
	})

	t.Run("Truncated206Body", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Range", "bytes 0-9/20")
			w.Header().Set("ETag", `"v1"`)
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write([]byte("short")) // 5 bytes instead of 10
		}))
		defer srv.Close()

		b := NewHTTPBackend(srv.URL, srv.Client(), nil)
		if _, err := b.GetRangeVerified(ctx, "obj", 0, 10, 20, `"v1"`); !errors.Is(err, ErrRemoteSnapshotStale) {
			t.Fatalf("GetRangeVerified truncated 206 err = %v, want ErrRemoteSnapshotStale", err)
		}
	})

	t.Run("ContentRangeTotalSizeMismatch", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Range", "bytes 0-9/25")
			w.Header().Set("ETag", `"v1"`)
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write([]byte("0123456789"))
		}))
		defer srv.Close()

		b := NewHTTPBackend(srv.URL, srv.Client(), nil)
		if _, err := b.GetRangeVerified(ctx, "obj", 0, 10, 20, `"v1"`); !errors.Is(err, ErrRemoteSnapshotStale) {
			t.Fatalf("GetRangeVerified total-size mismatch err = %v, want ErrRemoteSnapshotStale", err)
		}
	})
}

type conformanceS3Object struct {
	data         []byte
	etag         string
	lastModified time.Time
}

func newConformanceS3Server(t *testing.T, inspect func(t *testing.T, w http.ResponseWriter, r *http.Request) bool) *httptest.Server {
	t.Helper()
	return newConformanceS3ServerWithCreateSession(t, nil, inspect)
}

func newConformanceS3ServerWithCreateSession(
	t *testing.T,
	createSession func(t *testing.T, w http.ResponseWriter, r *http.Request),
	inspect func(t *testing.T, w http.ResponseWriter, r *http.Request) bool,
) *httptest.Server {
	t.Helper()
	var (
		mu      sync.Mutex
		objects = make(map[string]conformanceS3Object)
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if createSession != nil && r.Method == http.MethodGet && r.URL.Path == "/" && r.URL.Query().Has("session") {
			createSession(t, w, r)
			return
		}
		if inspect != nil && !inspect(t, w, r) {
			return
		}

		// ListObjectsV2.
		if r.Method == http.MethodGet && r.URL.Query().Get("list-type") == "2" {
			handleConformanceListV2(w, r, &mu, objects)
			return
		}

		key := strings.TrimPrefix(r.URL.Path, "/")
		switch r.Method {
		case http.MethodPut:
			body, err := io.ReadAll(r.Body)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			mu.Lock()
			existing, exists := objects[key]
			if r.Header.Get("If-None-Match") == "*" && exists {
				mu.Unlock()
				w.WriteHeader(http.StatusPreconditionFailed)
				return
			}
			if ifMatch := strings.TrimSpace(r.Header.Get("If-Match")); ifMatch != "" {
				if !exists {
					mu.Unlock()
					w.WriteHeader(http.StatusNotFound)
					return
				}
				if !etagsMatch(existing.etag, ifMatch) {
					mu.Unlock()
					w.WriteHeader(http.StatusPreconditionFailed)
					return
				}
			}
			etag := formatSHA256ETag(sha256.Sum256(body))
			objects[key] = conformanceS3Object{
				data:         body,
				etag:         etag,
				lastModified: time.Now().UTC(),
			}
			mu.Unlock()
			w.Header().Set("ETag", etag)
			w.WriteHeader(http.StatusOK)

		case http.MethodHead:
			mu.Lock()
			obj, exists := objects[key]
			mu.Unlock()
			if !exists {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("ETag", obj.etag)
			w.Header().Set("Content-Length", strconv.Itoa(len(obj.data)))
			w.WriteHeader(http.StatusOK)

		case http.MethodGet:
			mu.Lock()
			obj, exists := objects[key]
			mu.Unlock()
			if !exists {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			if rangeHdr := strings.TrimSpace(r.Header.Get("Range")); rangeHdr != "" {
				start, end, ok := parseConformanceRangeHeader(rangeHdr, int64(len(obj.data)))
				if !ok {
					w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", len(obj.data)))
					w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
					return
				}
				slice := obj.data[start : end+1]
				w.Header().Set("ETag", obj.etag)
				w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(obj.data)))
				w.Header().Set("Content-Length", strconv.Itoa(len(slice)))
				w.WriteHeader(http.StatusPartialContent)
				_, _ = w.Write(slice)
				return
			}
			w.Header().Set("ETag", obj.etag)
			w.Header().Set("Content-Length", strconv.Itoa(len(obj.data)))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(obj.data)

		case http.MethodDelete:
			mu.Lock()
			delete(objects, key)
			mu.Unlock()
			w.WriteHeader(http.StatusNoContent)

		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func handleConformanceListV2(w http.ResponseWriter, r *http.Request, mu *sync.Mutex, objects map[string]conformanceS3Object) {
	q := r.URL.Query()
	prefix := q.Get("prefix")
	cursor := q.Get("continuation-token")
	maxKeys := defaultListMaxKeys
	if raw := strings.TrimSpace(q.Get("max-keys")); raw != "" {
		if parsed, err := strconv.Atoi(raw); err == nil && parsed > 0 {
			maxKeys = parsed
		}
	}

	mu.Lock()
	var entries []ObjectEntry
	for k, obj := range objects {
		if prefix != "" && !strings.HasPrefix(k, prefix) {
			continue
		}
		entries = append(entries, ObjectEntry{
			Key:          k,
			Size:         int64(len(obj.data)),
			ETag:         obj.etag,
			LastModified: obj.lastModified,
		})
	}
	mu.Unlock()

	sort.Slice(entries, func(i, j int) bool {
		return entries[i].Key < entries[j].Key
	})
	page := paginateObjectEntries(entries, cursor, maxKeys)

	type xmlContent struct {
		Key          string `xml:"Key"`
		LastModified string `xml:"LastModified"`
		ETag         string `xml:"ETag"`
		Size         int64  `xml:"Size"`
	}
	type xmlResult struct {
		XMLName               xml.Name     `xml:"ListBucketResult"`
		IsTruncated           bool         `xml:"IsTruncated"`
		NextContinuationToken string       `xml:"NextContinuationToken,omitempty"`
		Contents              []xmlContent `xml:"Contents"`
	}
	out := xmlResult{
		IsTruncated:           page.Truncated,
		NextContinuationToken: page.NextCursor,
		Contents:              make([]xmlContent, len(page.Objects)),
	}
	for i, obj := range page.Objects {
		out.Contents[i] = xmlContent{
			Key:          obj.Key,
			LastModified: obj.LastModified.UTC().Format(time.RFC3339),
			ETag:         obj.ETag,
			Size:         obj.Size,
		}
	}
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(http.StatusOK)
	_ = xml.NewEncoder(w).Encode(out)
}

func parseConformanceRangeHeader(hdr string, size int64) (start, end int64, ok bool) {
	if !strings.HasPrefix(hdr, "bytes=") {
		return 0, 0, false
	}
	spec := strings.TrimPrefix(hdr, "bytes=")
	startStr, endStr, found := strings.Cut(spec, "-")
	if !found {
		return 0, 0, false
	}
	s, err := strconv.ParseInt(startStr, 10, 64)
	if err != nil || s < 0 || s >= size {
		return 0, 0, false
	}
	e, err := strconv.ParseInt(endStr, 10, 64)
	if err != nil || e < s {
		return 0, 0, false
	}
	if e >= size {
		e = size - 1
	}
	return s, e, true
}

func verifyConformanceSigV4Request(t *testing.T, w http.ResponseWriter, r *http.Request, accessKey, secretKey, region, service string, now time.Time) bool {
	t.Helper()
	auth := r.Header.Get("Authorization")
	if !strings.HasPrefix(auth, "AWS4-HMAC-SHA256 ") {
		msg := fmt.Sprintf("%s %s: missing/invalid Authorization header: %q", r.Method, r.URL.RequestURI(), auth)
		t.Error(msg)
		http.Error(w, msg, http.StatusBadRequest)
		return false
	}
	amzDate := now.UTC().Format(sigV4TimeFormat)
	dateStamp := now.UTC().Format(sigV4DateFormat)
	if got := r.Header.Get("X-Amz-Date"); got != amzDate {
		msg := fmt.Sprintf("%s %s: X-Amz-Date = %q, want %q", r.Method, r.URL.RequestURI(), got, amzDate)
		t.Error(msg)
		http.Error(w, msg, http.StatusBadRequest)
		return false
	}

	payloadHash := strings.TrimSpace(r.Header.Get("X-Amz-Content-Sha256"))
	if payloadHash == "" {
		msg := fmt.Sprintf("%s %s: missing X-Amz-Content-Sha256 header", r.Method, r.URL.RequestURI())
		t.Error(msg)
		http.Error(w, msg, http.StatusBadRequest)
		return false
	}
	// Verify payload hash matches the request body bytes when not unsigned.
	if payloadHash != unsignedPayloadSHA256 && r.Body != nil {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			msg := fmt.Sprintf("%s %s: read body for SigV4 check: %v", r.Method, r.URL.RequestURI(), err)
			t.Error(msg)
			http.Error(w, msg, http.StatusBadRequest)
			return false
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
		sum := sha256.Sum256(body)
		wantHash := hex.EncodeToString(sum[:])
		if payloadHash != wantHash {
			msg := fmt.Sprintf("%s %s: X-Amz-Content-Sha256 = %q, want %q", r.Method, r.URL.RequestURI(), payloadHash, wantHash)
			t.Error(msg)
			http.Error(w, msg, http.StatusBadRequest)
			return false
		}
	}

	q := r.URL.Query()
	rawQuery := r.URL.RawQuery
	if rawQuery != "" {
		if parsed, err := url.ParseQuery(rawQuery); err == nil {
			q = parsed
		}
	}
	host := r.Host
	if host == "" {
		host = r.URL.Host
	}
	canonicalHeaders, signedHeaders := canonicalHeadersAndSigned(r.Header, host)
	canonicalRequest := strings.Join([]string{
		r.Method,
		canonicalS3URI(r.URL),
		canonicalQueryString(q),
		canonicalHeaders,
		signedHeaders,
		payloadHash,
	}, "\n")
	scope := fmt.Sprintf("%s/%s/%s/aws4_request", dateStamp, region, service)
	stringToSign := strings.Join([]string{
		"AWS4-HMAC-SHA256",
		amzDate,
		scope,
		sha256HexString(canonicalRequest),
	}, "\n")
	signingKey := deriveSigningKey(secretKey, dateStamp, region, service)
	wantSig := hex.EncodeToString(hmacSHA256(signingKey, stringToSign))
	wantAuth := fmt.Sprintf(
		"AWS4-HMAC-SHA256 Credential=%s/%s, SignedHeaders=%s, Signature=%s",
		accessKey,
		scope,
		signedHeaders,
		wantSig,
	)
	if auth != wantAuth {
		msg := fmt.Sprintf("%s %s: Authorization mismatch\n got: %s\nwant: %s\ncanonicalRequest:\n%s", r.Method, r.URL.RequestURI(), auth, wantAuth, canonicalRequest)
		t.Error(msg)
		http.Error(w, msg, http.StatusBadRequest)
		return false
	}
	return true
}

func objectEntryKeys(entries []ObjectEntry) []string {
	out := make([]string, len(entries))
	for i, e := range entries {
		out[i] = e.Key
	}
	return out
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
