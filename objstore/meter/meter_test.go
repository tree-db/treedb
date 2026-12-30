package meter

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	treedb "treedb.dev"
	"treedb.dev/objstore"
)

type minimalStubBackend struct {
	mu   sync.Mutex
	data map[string][]byte
	err  error
}

func (s *minimalStubBackend) Put(_ context.Context, key string, data []byte, _ string) error {
	if s.err != nil {
		return s.err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.data == nil {
		s.data = make(map[string][]byte)
	}
	s.data[key] = append([]byte(nil), data...)
	return nil
}

func (s *minimalStubBackend) Get(_ context.Context, key string) ([]byte, error) {
	if s.err != nil {
		return nil, s.err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	b, ok := s.data[key]
	if !ok {
		return nil, objstore.ErrNotFound
	}
	return append([]byte(nil), b...), nil
}

func (s *minimalStubBackend) GetRange(_ context.Context, key string, offset, length int64) ([]byte, error) {
	if s.err != nil {
		return nil, s.err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	b, ok := s.data[key]
	if !ok {
		return nil, objstore.ErrNotFound
	}
	return append([]byte(nil), b[offset:offset+length]...), nil
}

func (s *minimalStubBackend) Stat(_ context.Context, key string) (objstore.ObjectMeta, error) {
	if s.err != nil {
		return objstore.ObjectMeta{}, s.err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	b, ok := s.data[key]
	if !ok {
		return objstore.ObjectMeta{}, objstore.ErrNotFound
	}
	return objstore.ObjectMeta{Size: int64(len(b)), ETag: `"stub"`}, nil
}

type listOnlyCapStub struct {
	*minimalStubBackend
}

func (s *listOnlyCapStub) List(context.Context, string, string, int) (objstore.ListPage, error) {
	return objstore.ListPage{}, nil
}

type deleteAndStreamStub struct {
	*minimalStubBackend
	putReaderFn func(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error)
}

func (s *deleteAndStreamStub) Delete(context.Context, string) error {
	return s.err
}

func (s *deleteAndStreamStub) PutReader(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	if s.putReaderFn != nil {
		return s.putReaderFn(ctx, key, r, size, contentType)
	}
	data, err := io.ReadAll(r)
	if err != nil {
		return "", err
	}
	if err := s.Put(ctx, key, data, contentType); err != nil {
		return "", err
	}
	return `"stream-etag"`, nil
}

type capStubCSP struct {
	*minimalStubBackend
	fn func(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error)
}

func (s *capStubCSP) PutReaderIfAbsent(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	if s.fn != nil {
		return s.fn(ctx, key, r, size, contentType)
	}
	if r != nil {
		if _, err := io.ReadAll(r); err != nil {
			return "", err
		}
	}
	return `"csp-etag"`, s.err
}

func TestWrapBackend_Nil(t *testing.T) {
	w, mb := WrapBackend(nil, Meta{})
	if w != nil || mb != nil {
		t.Fatalf("WrapBackend(nil) = (%v, %v), want (nil, nil)", w, mb)
	}
}

func TestWrapBackend_MinimalStubFailsAllOptionalAssertions(t *testing.T) {
	inner := &minimalStubBackend{}
	wrapped, mb := WrapBackend(inner, Meta{Provider: "custom", Bucket: "b"})
	if mb.Unwrap() != inner {
		t.Fatal("Unwrap() did not return inner")
	}

	if _, ok := wrapped.(objstore.VerifiedRangeBackend); ok {
		t.Fatal("minimal stub must not satisfy VerifiedRangeBackend")
	}
	if _, ok := wrapped.(objstore.GetWithETagBackend); ok {
		t.Fatal("minimal stub must not satisfy GetWithETagBackend")
	}
	if _, ok := wrapped.(objstore.ListBackend); ok {
		t.Fatal("minimal stub must not satisfy ListBackend")
	}
	if _, ok := wrapped.(objstore.DeleteBackend); ok {
		t.Fatal("minimal stub must not satisfy DeleteBackend")
	}
	if _, ok := wrapped.(objstore.ConditionalBackend); ok {
		t.Fatal("minimal stub must not satisfy ConditionalBackend")
	}
	if _, ok := wrapped.(objstore.StreamingPutBackend); ok {
		t.Fatal("minimal stub must not satisfy StreamingPutBackend")
	}
	if _, ok := wrapped.(objstore.ConditionalStreamingPutBackend); ok {
		t.Fatal("minimal stub must not satisfy ConditionalStreamingPutBackend")
	}
	if _, ok := wrapped.(*wrap000); !ok {
		t.Fatalf("expected *wrap000 for 4-method stub, got %T", wrapped)
	}
	if _, ok := any(mb).(interface{ UnwrapTransparentBackend() objstore.Backend }); ok {
		t.Fatal("*MeteredBackend must not expose UnwrapTransparentBackend")
	}
}

func TestWrapBackend_PartialSubsetsExactParity(t *testing.T) {
	t.Run("list_only", func(t *testing.T) {
		w, mb := WrapBackend(&listOnlyCapStub{minimalStubBackend: &minimalStubBackend{}}, Meta{})
		if _, ok := w.(objstore.ListBackend); !ok {
			t.Fatal("expected ListBackend")
		}
		if _, ok := w.(objstore.VerifiedRangeBackend); ok {
			t.Fatal("unexpected VerifiedRangeBackend")
		}
		if _, ok := w.(objstore.GetWithETagBackend); ok {
			t.Fatal("unexpected GetWithETagBackend")
		}
		if _, ok := w.(objstore.DeleteBackend); ok {
			t.Fatal("unexpected DeleteBackend")
		}
		if _, ok := w.(objstore.ConditionalBackend); ok {
			t.Fatal("unexpected ConditionalBackend")
		}
		if _, ok := w.(objstore.StreamingPutBackend); ok {
			t.Fatal("unexpected StreamingPutBackend")
		}
		if _, ok := w.(objstore.ConditionalStreamingPutBackend); ok {
			t.Fatal("unexpected ConditionalStreamingPutBackend")
		}
		if _, err := w.(objstore.ListBackend).List(context.Background(), "", "", 10); err != nil {
			t.Fatalf("List: %v", err)
		}
		if got := mb.Snapshot().Ops[OpList].Calls; got != 1 {
			t.Fatalf("list calls = %d, want 1", got)
		}
	})

	t.Run("delete_and_streaming_put", func(t *testing.T) {
		w, _ := WrapBackend(&deleteAndStreamStub{minimalStubBackend: &minimalStubBackend{}}, Meta{})
		if _, ok := w.(objstore.DeleteBackend); !ok {
			t.Fatal("expected DeleteBackend")
		}
		if _, ok := w.(objstore.StreamingPutBackend); !ok {
			t.Fatal("expected StreamingPutBackend")
		}
		if _, ok := w.(objstore.VerifiedRangeBackend); ok {
			t.Fatal("unexpected VerifiedRangeBackend")
		}
		if _, ok := w.(objstore.GetWithETagBackend); ok {
			t.Fatal("unexpected GetWithETagBackend")
		}
		if _, ok := w.(objstore.ListBackend); ok {
			t.Fatal("unexpected ListBackend")
		}
		if _, ok := w.(objstore.ConditionalBackend); ok {
			t.Fatal("unexpected ConditionalBackend")
		}
		if _, ok := w.(objstore.ConditionalStreamingPutBackend); ok {
			t.Fatal("unexpected ConditionalStreamingPutBackend")
		}
	})

	t.Run("fsbackend_full_parity", func(t *testing.T) {
		fs, err := objstore.NewFSBackend(t.TempDir())
		if err != nil {
			t.Fatalf("NewFSBackend: %v", err)
		}
		w, _ := WrapBackend(fs, Meta{Provider: "fs"})
		assertAllSevenCaps(t, w)
	})
}

func assertAllSevenCaps(t *testing.T, w objstore.Backend) {
	t.Helper()
	if _, ok := w.(objstore.VerifiedRangeBackend); !ok {
		t.Fatal("expected VerifiedRangeBackend")
	}
	if _, ok := w.(objstore.GetWithETagBackend); !ok {
		t.Fatal("expected GetWithETagBackend")
	}
	if _, ok := w.(objstore.ListBackend); !ok {
		t.Fatal("expected ListBackend")
	}
	if _, ok := w.(objstore.DeleteBackend); !ok {
		t.Fatal("expected DeleteBackend")
	}
	if _, ok := w.(objstore.ConditionalBackend); !ok {
		t.Fatal("expected ConditionalBackend")
	}
	if _, ok := w.(objstore.StreamingPutBackend); !ok {
		t.Fatal("expected StreamingPutBackend")
	}
	if _, ok := w.(objstore.ConditionalStreamingPutBackend); !ok {
		t.Fatal("expected ConditionalStreamingPutBackend")
	}
}

func newMockS3Server(t *testing.T) *httptest.Server {
	t.Helper()
	var (
		mu      sync.Mutex
		objects = make(map[string][]byte)
		etags   = make(map[string]string)
		seq     int
	)
	nextETag := func() string {
		seq++
		return fmt.Sprintf(`"etag-%d"`, seq)
	}
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimPrefix(r.URL.Path, "/")
		switch r.Method {
		case http.MethodPut:
			body, err := io.ReadAll(r.Body)
			if err != nil {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			mu.Lock()
			defer mu.Unlock()
			if r.Header.Get("If-None-Match") == "*" {
				if _, exists := objects[key]; exists {
					w.WriteHeader(http.StatusPreconditionFailed)
					return
				}
			}
			if want := r.Header.Get("If-Match"); want != "" {
				if cur, exists := etags[key]; !exists || cur != want {
					w.WriteHeader(http.StatusPreconditionFailed)
					return
				}
			}
			objects[key] = body
			etag := nextETag()
			etags[key] = etag
			w.Header().Set("ETag", etag)
			w.WriteHeader(http.StatusOK)

		case http.MethodHead:
			mu.Lock()
			b, ok := objects[key]
			etag := etags[key]
			mu.Unlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(b)))
			w.Header().Set("ETag", etag)
			w.WriteHeader(http.StatusOK)

		case http.MethodGet:
			if r.URL.Query().Get("list-type") == "2" {
				w.Header().Set("Content-Type", "application/xml")
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?><ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>`)
				return
			}
			mu.Lock()
			b, ok := objects[key]
			etag := etags[key]
			mu.Unlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			if rng := r.Header.Get("Range"); strings.HasPrefix(rng, "bytes=") {
				var start, end int
				if _, err := fmt.Sscanf(rng, "bytes=%d-%d", &start, &end); err == nil && start >= 0 && end >= start && end < len(b) {
					w.Header().Set("ETag", etag)
					w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(b)))
					w.WriteHeader(http.StatusPartialContent)
					_, _ = w.Write(b[start : end+1])
					return
				}
				w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
				return
			}
			w.Header().Set("ETag", etag)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(b)

		case http.MethodDelete:
			mu.Lock()
			delete(objects, key)
			delete(etags, key)
			mu.Unlock()
			w.WriteHeader(http.StatusNoContent)

		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
}

func TestWrapBackend_HTTPBackendFullOpsAndMetrics(t *testing.T) {
	srv := newMockS3Server(t)
	defer srv.Close()

	httpBackend := objstore.NewHTTPBackend(srv.URL, srv.Client(), nil)
	wrapped, mb := WrapBackend(httpBackend, Meta{
		Provider: "s3",
		Region:   "us-west-2",
		Bucket:   "test-bucket",
		Prefix:   "app/",
	})
	assertAllSevenCaps(t, wrapped)

	ctx := context.Background()
	payload := []byte("hello world!")
	if err := wrapped.Put(ctx, "a.txt", payload, "text/plain"); err != nil {
		t.Fatalf("Put: %v", err)
	}
	etag, err := wrapped.(objstore.StreamingPutBackend).PutReader(ctx, "b.txt", bytes.NewReader(payload), int64(len(payload)), "text/plain")
	if err != nil || etag == "" {
		t.Fatalf("PutReader: etag=%q err=%v", etag, err)
	}
	etagCS, err := wrapped.(objstore.ConditionalStreamingPutBackend).PutReaderIfAbsent(ctx, "e.txt", bytes.NewReader(payload), int64(len(payload)), "text/plain")
	if err != nil || etagCS == "" {
		t.Fatalf("PutReaderIfAbsent: etag=%q err=%v", etagCS, err)
	}
	etagA, err := wrapped.(objstore.ConditionalBackend).PutIfAbsent(ctx, "c.txt", payload, "text/plain")
	if err != nil || etagA == "" {
		t.Fatalf("PutIfAbsent: etag=%q err=%v", etagA, err)
	}
	etagB, err := wrapped.(objstore.ConditionalBackend).PutIfMatch(ctx, "c.txt", []byte("updated!"), "text/plain", etagA)
	if err != nil || etagB == "" {
		t.Fatalf("PutIfMatch: etag=%q err=%v", etagB, err)
	}
	got, err := wrapped.Get(ctx, "a.txt")
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("Get: %q err=%v", got, err)
	}
	got2, gotETag, err := wrapped.(objstore.GetWithETagBackend).GetWithETag(ctx, "c.txt")
	if err != nil || string(got2) != "updated!" || gotETag != etagB {
		t.Fatalf("GetWithETag: %q %q err=%v", got2, gotETag, err)
	}
	rng, err := wrapped.GetRange(ctx, "a.txt", 0, 5)
	if err != nil || string(rng) != "hello" {
		t.Fatalf("GetRange: %q err=%v", rng, err)
	}
	meta, err := wrapped.Stat(ctx, "c.txt")
	if err != nil || meta.Size != 8 {
		t.Fatalf("Stat: %+v err=%v", meta, err)
	}
	rr, err := wrapped.(objstore.VerifiedRangeBackend).GetRangeVerified(ctx, "c.txt", 0, 4, meta.Size, meta.ETag)
	if err != nil || string(rr.Data) != "upda" {
		t.Fatalf("GetRangeVerified: %+v err=%v", rr, err)
	}
	if _, err := wrapped.(objstore.ListBackend).List(ctx, "", "", 10); err != nil {
		t.Fatalf("List: %v", err)
	}
	if err := wrapped.(objstore.DeleteBackend).Delete(ctx, "a.txt"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	// Missing key -> NotFound only, NOT Errors or Throttled.
	if _, err := wrapped.Stat(ctx, "missing.txt"); !errors.Is(err, objstore.ErrNotFound) {
		t.Fatalf("Stat missing err=%v, want ErrNotFound", err)
	}

	snap := mb.Snapshot()
	if snap.Provider != "s3" || snap.Region != "us-west-2" || snap.Bucket != "test-bucket" || snap.Prefix != "app/" {
		t.Fatalf("unexpected meta: %+v", snap)
	}
	if snap.TotalCalls != 13 {
		t.Fatalf("TotalCalls = %d, want 13", snap.TotalCalls)
	}
	if snap.TotalNotFound != 1 || snap.TotalErrors != 0 || snap.TotalThrottled != 0 {
		t.Fatalf("outcomes: notFound=%d errors=%d throttled=%d", snap.TotalNotFound, snap.TotalErrors, snap.TotalThrottled)
	}
	wantBytesUp := uint64(len(payload)*4 + 8)
	if snap.TotalBytesUp != wantBytesUp {
		t.Fatalf("TotalBytesUp = %d, want %d", snap.TotalBytesUp, wantBytesUp)
	}
	if st := snap.Ops[OpPutReaderIfAbsent]; st.Calls != 1 || st.BytesIn != uint64(len(payload)) || st.Errors != 0 {
		t.Fatalf("unexpected OpPutReaderIfAbsent stats: %+v", st)
	}
	wantBytesDown := uint64(len(payload) + 8 + 5 + 4)
	if snap.TotalBytesDown != wantBytesDown {
		t.Fatalf("TotalBytesDown = %d, want %d", snap.TotalBytesDown, wantBytesDown)
	}
	// Verify latency bucket sum matches TotalCalls.
	var bucketSum uint64
	for _, st := range snap.Ops {
		for _, n := range st.Buckets {
			bucketSum += n
		}
	}
	if bucketSum != snap.TotalCalls {
		t.Fatalf("bucket sum = %d, want %d", bucketSum, snap.TotalCalls)
	}
	// Verify JSON marshaling works cleanly.
	if _, err := json.Marshal(snap); err != nil {
		t.Fatalf("json.Marshal(snap): %v", err)
	}

	// Verify Delta(prev).
	if err := wrapped.Put(ctx, "d.txt", []byte("abcd"), "text/plain"); err != nil {
		t.Fatalf("Put d.txt: %v", err)
	}
	delta := mb.Delta(snap)
	if delta.TotalCalls != 1 || delta.TotalBytesUp != 4 || delta.Ops[OpPut].Calls != 1 || delta.Ops[OpPut].BytesIn != 4 {
		t.Fatalf("unexpected delta: %+v", delta)
	}
}

type partialFailReader struct {
	payload []byte
	pos     int
	failErr error
}

func (r *partialFailReader) Read(p []byte) (int, error) {
	if r.pos >= len(r.payload) {
		return 0, r.failErr
	}
	n := copy(p, r.payload[r.pos:])
	r.pos += n
	if r.pos >= len(r.payload) {
		return n, r.failErr
	}
	return n, nil
}

func TestPutReader_PartialReadRecordsExactBytes(t *testing.T) {
	boom := errors.New("disk read failed")
	stub := &deleteAndStreamStub{
		minimalStubBackend: &minimalStubBackend{},
		putReaderFn: func(_ context.Context, _ string, r io.Reader, _ int64, _ string) (string, error) {
			if _, ok := r.(io.Seeker); ok {
				t.Error("non-seekable reader must not advertise io.Seeker")
			}
			if _, ok := r.(io.ReaderAt); ok {
				t.Error("non-ReaderAt reader must not advertise io.ReaderAt")
			}
			buf := make([]byte, 4)
			for {
				_, err := r.Read(buf)
				if err != nil {
					return "", err
				}
			}
		},
	}
	wrapped, mb := WrapBackend(stub, Meta{})
	sp := wrapped.(objstore.StreamingPutBackend)
	_, err := sp.PutReader(context.Background(), "k", &partialFailReader{
		payload: []byte("1234567"),
		failErr: boom,
	}, 100, "application/octet-stream")
	if !errors.Is(err, boom) {
		t.Fatalf("err = %v, want %v", err, boom)
	}
	snap := mb.Snapshot()
	st := snap.Ops[OpPutReader]
	if st.Calls != 1 || st.Errors != 1 || st.BytesIn != 0 || snap.TotalBytesUp != 0 {
		t.Fatalf("unexpected PutReader stats on error: %+v totalUp=%d, want calls=1 errors=1 bytesIn=0", st, snap.TotalBytesUp)
	}
}

func TestPutReader_PreservesReplayableCapabilitiesAndSameOrigin307(t *testing.T) {
	// Verify wrapPutReader preserves exact io.Seeker / io.ReaderAt subsets.
	t.Run("capability_preservation", func(t *testing.T) {
		wPlain, _ := wrapPutReader(strings.NewReader("abc"))
		if _, ok := wPlain.(io.Seeker); !ok {
			t.Fatal("strings.Reader wrapper must preserve io.Seeker")
		}
		if _, ok := wPlain.(io.ReaderAt); !ok {
			t.Fatal("strings.Reader wrapper must preserve io.ReaderAt")
		}

		so := struct {
			io.Reader
			io.Seeker
		}{Reader: bytes.NewReader([]byte("abc")), Seeker: bytes.NewReader([]byte("abc"))}
		wSeek, _ := wrapPutReader(so)
		if _, ok := wSeek.(io.Seeker); !ok {
			t.Fatal("seek-only wrapper must preserve io.Seeker")
		}
		if _, ok := wSeek.(io.ReaderAt); ok {
			t.Fatal("seek-only wrapper must not advertise io.ReaderAt")
		}

		raOnly := struct {
			io.Reader
			io.ReaderAt
		}{Reader: bytes.NewReader([]byte("abc")), ReaderAt: bytes.NewReader([]byte("abc"))}
		wRA, _ := wrapPutReader(raOnly)
		if _, ok := wRA.(io.ReaderAt); !ok {
			t.Fatal("ReaderAt-only wrapper must preserve io.ReaderAt")
		}
		if _, ok := wRA.(io.Seeker); ok {
			t.Fatal("ReaderAt-only wrapper must not advertise io.Seeker")
		}
	})

	// End-to-end: metered PutReader with *bytes.Reader follows a same-origin
	// 307 Temporary Redirect and resends the full body without double-counting.
	t.Run("same_origin_307_resends_full_body", func(t *testing.T) {
		var (
			mu          sync.Mutex
			attempts    int
			firstBody   []byte
			secondBody  []byte
			redirectURL = "/dest/object.bin"
		)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, err := io.ReadAll(r.Body)
			if err != nil {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			mu.Lock()
			attempts++
			cur := attempts
			if r.URL.Path == "/orig/object.bin" {
				firstBody = body
				mu.Unlock()
				w.Header().Set("Location", redirectURL)
				w.WriteHeader(http.StatusTemporaryRedirect)
				return
			}
			if r.URL.Path == redirectURL && r.Method == http.MethodPut {
				secondBody = body
				mu.Unlock()
				w.Header().Set("ETag", `"redirected-etag"`)
				w.WriteHeader(http.StatusOK)
				return
			}
			mu.Unlock()
			t.Errorf("unexpected request %d: %s %s", cur, r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}))
		defer srv.Close()

		hb := objstore.NewHTTPBackend(srv.URL, srv.Client(), nil)
		wrapped, mb := WrapBackend(hb, Meta{Provider: "custom", Bucket: "b"})
		payload := []byte("prefix-hello-307-replay-body-0123456789")
		br := bytes.NewReader(payload)
		// Advance past "prefix-" to verify non-zero initial offset handling too.
		const skip = 7
		if _, err := br.Seek(skip, io.SeekStart); err != nil {
			t.Fatalf("Seek: %v", err)
		}
		wantBody := payload[skip:]

		etag, err := wrapped.(objstore.StreamingPutBackend).PutReader(
			context.Background(),
			"orig/object.bin",
			br,
			int64(len(wantBody)),
			"application/octet-stream",
		)
		if err != nil {
			t.Fatalf("PutReader across 307 failed: %v", err)
		}
		if etag != `"redirected-etag"` {
			t.Fatalf("etag = %q, want %q", etag, `"redirected-etag"`)
		}
		mu.Lock()
		gotAttempts := attempts
		gotFirst := firstBody
		gotSecond := secondBody
		mu.Unlock()
		if gotAttempts != 2 {
			t.Fatalf("attempts = %d, want 2", gotAttempts)
		}
		if !bytes.Equal(gotFirst, wantBody) || !bytes.Equal(gotSecond, wantBody) {
			t.Fatalf("body mismatch: first=%q second=%q want=%q", gotFirst, gotSecond, wantBody)
		}
		if br.Len() != 0 {
			t.Fatalf("reader cursor not advanced: remaining=%d want=0", br.Len())
		}
		snap := mb.Snapshot()
		st := snap.Ops[OpPutReader]
		if st.Calls != 1 || st.Errors != 0 || st.BytesIn != uint64(len(wantBody)) || snap.TotalBytesUp != uint64(len(wantBody)) {
			t.Fatalf("PutReader stats = %+v totalUp=%d, want calls=1 errors=0 bytesIn=%d (no double-count)",
				st, snap.TotalBytesUp, len(wantBody))
		}
	})
}

func TestPutReaderIfAbsent_MetricsAndReplaySafety(t *testing.T) {
	t.Run("partial_read_and_non_seekable_caps", func(t *testing.T) {
		boom := errors.New("disk read failed")
		stub := &capStubCSP{
			minimalStubBackend: &minimalStubBackend{},
			fn: func(_ context.Context, _ string, r io.Reader, _ int64, _ string) (string, error) {
				if _, ok := r.(io.Seeker); ok {
					t.Error("non-seekable reader must not advertise io.Seeker")
				}
				if _, ok := r.(io.ReaderAt); ok {
					t.Error("non-ReaderAt reader must not advertise io.ReaderAt")
				}
				buf := make([]byte, 4)
				for {
					_, err := r.Read(buf)
					if err != nil {
						return "", err
					}
				}
			},
		}
		wrapped, mb := WrapBackend(stub, Meta{})
		csp := wrapped.(objstore.ConditionalStreamingPutBackend)
		_, err := csp.PutReaderIfAbsent(context.Background(), "k", &partialFailReader{
			payload: []byte("1234567"),
			failErr: boom,
		}, 100, "application/octet-stream")
		if !errors.Is(err, boom) {
			t.Fatalf("err = %v, want %v", err, boom)
		}
		snap := mb.Snapshot()
		st := snap.Ops[OpPutReaderIfAbsent]
		if st.Calls != 1 || st.Errors != 1 || st.BytesIn != 0 || snap.TotalBytesUp != 0 {
			t.Fatalf("unexpected PutReaderIfAbsent stats on error: %+v totalUp=%d, want calls=1 errors=1 bytesIn=0", st, snap.TotalBytesUp)
		}
	})

	t.Run("reader_at_only_single_count", func(t *testing.T) {
		payload := []byte("reader-at-replay-payload-0123456789")
		stub := &capStubCSP{
			minimalStubBackend: &minimalStubBackend{},
			fn: func(_ context.Context, _ string, r io.Reader, _ int64, _ string) (string, error) {
				if _, ok := r.(io.Seeker); ok {
					t.Error("ReaderAt-only reader must not advertise io.Seeker")
				}
				ra, ok := r.(io.ReaderAt)
				if !ok {
					t.Fatal("ReaderAt-only reader must preserve io.ReaderAt")
				}
				buf := make([]byte, len(payload))
				for attempt := 0; attempt < 2; attempt++ {
					if _, err := ra.ReadAt(buf, 0); err != nil && !errors.Is(err, io.EOF) {
						return "", err
					}
				}
				return `"ra-etag"`, nil
			},
		}
		raOnly := struct {
			io.Reader
			io.ReaderAt
		}{Reader: bytes.NewReader(payload), ReaderAt: bytes.NewReader(payload)}
		wrapped, mb := WrapBackend(stub, Meta{})
		etag, err := wrapped.(objstore.ConditionalStreamingPutBackend).PutReaderIfAbsent(
			context.Background(), "k", raOnly, int64(len(payload)), "application/octet-stream",
		)
		if err != nil || etag != `"ra-etag"` {
			t.Fatalf("PutReaderIfAbsent = (%q, %v)", etag, err)
		}
		st := mb.Snapshot().Ops[OpPutReaderIfAbsent]
		if st.Calls != 1 || st.Errors != 0 || st.BytesIn != uint64(len(payload)) {
			t.Fatalf("stats = %+v, want calls=1 errors=0 bytesIn=%d", st, len(payload))
		}
	})

	t.Run("same_origin_307_resends_full_body_single_count", func(t *testing.T) {
		var (
			mu         sync.Mutex
			attempts   int
			firstBody  []byte
			secondBody []byte
		)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, err := io.ReadAll(r.Body)
			if err != nil {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			mu.Lock()
			attempts++
			if r.URL.Path == "/orig/obj.bin" {
				firstBody = body
				mu.Unlock()
				w.Header().Set("Location", "/dest/obj.bin")
				w.WriteHeader(http.StatusTemporaryRedirect)
				return
			}
			if r.URL.Path == "/dest/obj.bin" && r.Method == http.MethodPut && r.Header.Get("If-None-Match") == "*" {
				secondBody = body
				mu.Unlock()
				w.Header().Set("ETag", `"cond-redirect-etag"`)
				w.WriteHeader(http.StatusOK)
				return
			}
			mu.Unlock()
			w.WriteHeader(http.StatusBadRequest)
		}))
		defer srv.Close()

		hb := objstore.NewHTTPBackend(srv.URL, srv.Client(), nil)
		wrapped, mb := WrapBackend(hb, Meta{Provider: "custom", Bucket: "b"})
		payload := []byte("prefix-cond-stream-307-body-0123456789")
		br := bytes.NewReader(payload)
		const skip = 7
		if _, err := br.Seek(skip, io.SeekStart); err != nil {
			t.Fatalf("Seek: %v", err)
		}
		wantBody := payload[skip:]

		etag, err := wrapped.(objstore.ConditionalStreamingPutBackend).PutReaderIfAbsent(
			context.Background(), "orig/obj.bin", br, int64(len(wantBody)), "application/octet-stream",
		)
		if err != nil || etag != `"cond-redirect-etag"` {
			t.Fatalf("PutReaderIfAbsent = (%q, %v)", etag, err)
		}
		mu.Lock()
		gotAttempts := attempts
		gotFirst := firstBody
		gotSecond := secondBody
		mu.Unlock()
		if gotAttempts != 2 || !bytes.Equal(gotFirst, wantBody) || !bytes.Equal(gotSecond, wantBody) {
			t.Fatalf("attempts=%d first=%q second=%q want=%q", gotAttempts, gotFirst, gotSecond, wantBody)
		}
		st := mb.Snapshot().Ops[OpPutReaderIfAbsent]
		if st.Calls != 1 || st.Errors != 0 || st.BytesIn != uint64(len(wantBody)) {
			t.Fatalf("stats = %+v, want calls=1 errors=0 bytesIn=%d", st, len(wantBody))
		}
	})

	t.Run("errors_throttled_buckets_and_delta", func(t *testing.T) {
		srv := newMockS3Server(t)
		defer srv.Close()

		wrapped, mb, err := NewProviderMeteredBackend(ProviderOptions{
			Provider:        "custom",
			Bucket:          "b",
			Region:          "us-west-2",
			EndpointURL:     srv.URL,
			AccessKeyID:     "AKIA",
			SecretAccessKey: "SECRET",
			UsePathStyle:    true,
			HTTPClient:      srv.Client(),
		})
		if err != nil {
			t.Fatalf("NewProviderMeteredBackend: %v", err)
		}
		csp, ok := wrapped.(objstore.ConditionalStreamingPutBackend)
		if !ok {
			t.Fatal("NewProviderMeteredBackend must implement ConditionalStreamingPutBackend")
		}
		ctx := context.Background()
		body := []byte("conditional-stream")
		prev := mb.Snapshot()
		if _, err := csp.PutReaderIfAbsent(ctx, "once.bin", bytes.NewReader(body), int64(len(body)), "application/octet-stream"); err != nil {
			t.Fatalf("first PutReaderIfAbsent: %v", err)
		}
		if _, err := csp.PutReaderIfAbsent(ctx, "once.bin", bytes.NewReader(body), int64(len(body)), "application/octet-stream"); !errors.Is(err, objstore.ErrPreconditionFailed) {
			t.Fatalf("second PutReaderIfAbsent err = %v, want ErrPreconditionFailed", err)
		}

		// Verify throttled classification via 429 stub.
		throtStub := &capStubCSP{
			minimalStubBackend: &minimalStubBackend{err: errors.New(`objstore: PUT "k" failed with status 429`)},
		}
		tw, tmb := WrapBackend(throtStub, Meta{})
		_, _ = tw.(objstore.ConditionalStreamingPutBackend).PutReaderIfAbsent(ctx, "k", strings.NewReader("x"), 1, "text/plain")
		tst := tmb.Snapshot().Ops[OpPutReaderIfAbsent]
		if tst.Calls != 1 || tst.Errors != 1 || tst.Throttled != 1 {
			t.Fatalf("throttle stats = %+v, want calls=1 errors=1 throttled=1", tst)
		}

		delta := mb.Delta(prev)
		st := delta.Ops[OpPutReaderIfAbsent]
		var bsum uint64
		for _, n := range st.Buckets {
			bsum += n
		}
		if st.Calls != 2 || st.Errors != 1 || st.NotFound != 0 || st.Throttled != 0 || bsum != st.Calls {
			t.Fatalf("unexpected delta OpPutReaderIfAbsent: %+v bsum=%d", st, bsum)
		}
		if got := EstimateCostUSD(delta, 0).PutListRequestsUSD; math.Abs(got-(2.0/1000.0)*S3StandardPutListUSDPer1000) > 1e-12 {
			t.Fatalf("PutListRequestsUSD = %.15f, want %.15f", got, (2.0/1000.0)*S3StandardPutListUSDPer1000)
		}
	})
}

type stubStatusError struct {
	code int
	msg  string
}

func (e stubStatusError) Error() string   { return e.msg }
func (e stubStatusError) StatusCode() int { return e.code }

func TestErrorClassification_NotFoundVsRealErrorVsThrottle(t *testing.T) {
	cases := []struct {
		name      string
		err       error
		wantNF    uint64
		wantErr   uint64
		wantThrot uint64
	}{
		{"not_found", objstore.ErrNotFound, 1, 0, 0},
		{"wrapped_not_found", fmt.Errorf("wrap: %w", objstore.ErrNotFound), 1, 0, 0},
		{"generic_500", errors.New("status 500 internal server error"), 0, 1, 0},
		{"numeric_non_status_14290", errors.New("short read of 14290 bytes"), 0, 1, 0},
		{"numeric_non_status_5032", errors.New("offset 5032 out of range"), 0, 1, 0},
		{"key_contains_503_status_403", errors.New(`objstore: PUT "reports/503.json" failed with status 403`), 0, 1, 0},
		{"key_contains_slowdown_status_403", errors.New(`objstore: PUT "reports/slowdown.json" failed with status 403`), 0, 1, 0},
		{"etag_contains_503_status_403", errors.New(`objstore: PUT "k" (If-Match: "etag-503") status 403`), 0, 1, 0},
		{"key_contains_got_429_status_403", errors.New(`objstore: PUT "dir/got 429/obj" failed with status 403`), 0, 1, 0},
		{"short_read_got_429_bytes", errors.New("short read: got 429 bytes"), 0, 1, 0},
		{"word_forgot_429", errors.New("client forgot 429 header"), 0, 1, 0},
		{"range_expected_206_got_429", errors.New("objstore: remote snapshot stale: expected HTTP 206, got 429"), 0, 1, 1},
		{"range_expected_206_got_503", errors.New("objstore: remote snapshot stale: expected HTTP 206, got 503"), 0, 1, 1},
		{"structured_status_403_with_503_in_msg", stubStatusError{code: 403, msg: "PUT reports/503.json forbidden"}, 0, 1, 0},
		{"structured_status_429", stubStatusError{code: 429, msg: "rate limited"}, 0, 1, 1},
		{"structured_status_503", stubStatusError{code: 503, msg: "backend busy"}, 0, 1, 1},
		{"http_429", errors.New("objstore: GET \"k\" failed with status 429"), 0, 1, 1},
		{"http_503", errors.New("objstore: PUT \"reports/503.json\" failed with status 503"), 0, 1, 1},
		{"status_eq_429", errors.New("status=429"), 0, 1, 1},
		{"http_1_1_503", errors.New("HTTP/1.1 503"), 0, 1, 1},
		{"quoted_code_slowdown", errors.New(`S3 Error Code: "SlowDown"`), 0, 1, 1},
		{"slowdown_mixed_case", errors.New("S3 Error Code: SlowDown"), 0, 1, 1},
		{"throttling_exception", errors.New("ThrottlingException: rate exceeded"), 0, 1, 1},
		{"too_many_requests", errors.New("Too Many Requests"), 0, 1, 1},
		{"service_unavailable", errors.New("Service Unavailable"), 0, 1, 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stub := &minimalStubBackend{err: tc.err}
			wrapped, mb := WrapBackend(stub, Meta{})
			_, _ = wrapped.Stat(context.Background(), "k")
			st := mb.Snapshot().Ops[OpStat]
			if st.NotFound != tc.wantNF || st.Errors != tc.wantErr || st.Throttled != tc.wantThrot {
				t.Fatalf("got (nf=%d err=%d throt=%d), want (%d %d %d)",
					st.NotFound, st.Errors, st.Throttled, tc.wantNF, tc.wantErr, tc.wantThrot)
			}
		})
	}

	// End-to-end HTTPBackend regression: HTTP 403 on key "reports/503.json".
	t.Run("e2e_http_403_key_reports_503_json", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusForbidden)
		}))
		defer srv.Close()

		hb := objstore.NewHTTPBackend(srv.URL, srv.Client(), nil)
		wrapped, mb := WrapBackend(hb, Meta{Provider: "s3", Bucket: "b"})
		err := wrapped.Put(context.Background(), "reports/503.json", []byte(`{"ok":true}`), "application/json")
		if err == nil {
			t.Fatal("expected HTTP 403 error, got nil")
		}
		st := mb.Snapshot().Ops[OpPut]
		if st.Calls != 1 || st.Errors != 1 || st.Throttled != 0 || st.NotFound != 0 {
			t.Fatalf("PUT reports/503.json 403 stats = %+v, want calls=1 errors=1 throttled=0 notFound=0", st)
		}
	})

	// End-to-end HTTPBackend regression: key containing "got 429" returning HTTP 403
	// must NOT classify as throttled.
	t.Run("e2e_http_403_key_got_429", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusForbidden)
		}))
		defer srv.Close()

		hb := objstore.NewHTTPBackend(srv.URL, srv.Client(), nil)
		wrapped, mb := WrapBackend(hb, Meta{Provider: "s3", Bucket: "b"})
		if err := wrapped.Put(context.Background(), "dir/got 429/obj", []byte("x"), "text/plain"); err == nil {
			t.Fatal("expected HTTP 403 error, got nil")
		}
		st := mb.Snapshot().Ops[OpPut]
		if st.Calls != 1 || st.Errors != 1 || st.Throttled != 0 || st.NotFound != 0 {
			t.Fatalf("PUT dir/got 429/obj 403 stats = %+v, want calls=1 errors=1 throttled=0 notFound=0", st)
		}
	})

	// End-to-end HTTPBackend regression: GetRange and GetRangeVerified receiving
	// HTTP 429 and HTTP 503 return "expected HTTP 206, got <code>" and must
	// increment both Errors and Throttled.
	for _, status := range []int{http.StatusTooManyRequests, http.StatusServiceUnavailable} {
		t.Run(fmt.Sprintf("e2e_http_range_%d", status), func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(status)
			}))
			defer srv.Close()

			hb := objstore.NewHTTPBackend(srv.URL, srv.Client(), nil)
			wrapped, mb := WrapBackend(hb, Meta{Provider: "s3", Bucket: "b"})
			ctx := context.Background()

			if _, err := wrapped.GetRange(ctx, "seg.log", 0, 16); err == nil {
				t.Fatalf("expected HTTP %d GetRange error, got nil", status)
			}
			if _, err := wrapped.(objstore.VerifiedRangeBackend).GetRangeVerified(ctx, "seg.log", 0, 16, 16, ""); err == nil {
				t.Fatalf("expected HTTP %d GetRangeVerified error, got nil", status)
			}

			snap := mb.Snapshot()
			gr := snap.Ops[OpGetRange]
			if gr.Calls != 1 || gr.Errors != 1 || gr.Throttled != 1 || gr.NotFound != 0 {
				t.Fatalf("GetRange %d stats = %+v, want calls=1 errors=1 throttled=1 notFound=0", status, gr)
			}
			grv := snap.Ops[OpGetRangeVerified]
			if grv.Calls != 1 || grv.Errors != 1 || grv.Throttled != 1 || grv.NotFound != 0 {
				t.Fatalf("GetRangeVerified %d stats = %+v, want calls=1 errors=1 throttled=1 notFound=0", status, grv)
			}
		})
	}
}

func TestLatencyBuckets(t *testing.T) {
	cases := []struct {
		d    time.Duration
		want int
	}{
		{0, 0},
		{9*time.Millisecond + 999*time.Microsecond, 0},
		{10 * time.Millisecond, 1},
		{49 * time.Millisecond, 1},
		{50 * time.Millisecond, 2},
		{99 * time.Millisecond, 2},
		{100 * time.Millisecond, 3},
		{249 * time.Millisecond, 3},
		{250 * time.Millisecond, 4},
		{999 * time.Millisecond, 4},
		{time.Second, 5},
		{5 * time.Second, 5},
	}
	for _, tc := range cases {
		if got := latencyBucket(tc.d); got != tc.want {
			t.Fatalf("latencyBucket(%v) = %d, want %d", tc.d, got, tc.want)
		}
	}
}

func TestEstimateCostUSD(t *testing.T) {
	snap := Snapshot{
		Ops: map[string]OpStats{
			OpPut:               {Calls: 1000},
			OpPutReader:         {Calls: 500},
			OpPutIfAbsent:       {Calls: 250},
			OpPutIfMatch:        {Calls: 250},
			OpPutReaderIfAbsent: {Calls: 250},
			OpList:              {Calls: 1000}, // total PUT/LIST = 3250 -> $0.01625
			OpGet:               {Calls: 2000},
			OpGetWithETag:       {Calls: 1000},
			OpGetRange:          {Calls: 1000},
			OpGetRangeVerified:  {Calls: 500},
			OpStat:              {Calls: 500},  // total GET/HEAD = 5000 -> $0.002
			OpDelete:            {Calls: 9999}, // free
		},
		TotalBytesDown: 2 * bytesPerGiB, // $0.18
	}
	got := EstimateCostUSD(snap, 10*bytesPerGiB) // $0.23
	wantStorage := 0.23
	wantPutList := 0.01625
	wantGetHead := 0.002
	wantEgress := 0.18
	wantTotal := wantStorage + wantPutList + wantGetHead + wantEgress

	approxEq := func(name string, a, b float64) {
		if math.Abs(a-b) > 1e-12 {
			t.Fatalf("%s = %.15f, want %.15f", name, a, b)
		}
	}
	approxEq("StorageMonthlyPerGB", got.StorageMonthlyPerGB, 0.023)
	approxEq("StorageMonthlyUSD", got.StorageMonthlyUSD, wantStorage)
	approxEq("PutListRequestsUSD", got.PutListRequestsUSD, wantPutList)
	approxEq("GetHeadRequestsUSD", got.GetHeadRequestsUSD, wantGetHead)
	approxEq("EgressUSD", got.EgressUSD, wantEgress)
	approxEq("TotalEstimatedUSD", got.TotalEstimatedUSD, wantTotal)
}

func TestNewProviderMeteredBackend(t *testing.T) {
	srv := newMockS3Server(t)
	defer srv.Close()

	tests := []struct {
		name        string
		opts        ProviderOptions
		wantErr     bool
		wantRegion  string
		wantBaseURL string
	}{
		{
			name: "s3_with_endpoint",
			opts: ProviderOptions{
				Provider:        "s3",
				Bucket:          "my-bucket",
				Region:          "us-west-2",
				EndpointURL:     srv.URL,
				AccessKeyID:     "AKIA",
				SecretAccessKey: "SECRET",
				SessionToken:    "TOK",
				UsePathStyle:    true,
				Prefix:          "p/",
				HTTPClient:      srv.Client(),
			},
			wantRegion:  "us-west-2",
			wantBaseURL: srv.URL + "/my-bucket",
		},
		{
			name: "r2_default_endpoint",
			opts: ProviderOptions{
				Provider:        "r2",
				AccountID:       "acct123",
				Bucket:          "r2-bucket",
				AccessKeyID:     "AKIA",
				SecretAccessKey: "SECRET",
			},
			wantRegion:  "auto",
			wantBaseURL: "https://acct123.r2.cloudflarestorage.com/r2-bucket",
		},
		{
			name: "r2_custom_endpoint",
			opts: ProviderOptions{
				Provider:        "r2",
				Bucket:          "r2-bucket",
				EndpointURL:     srv.URL,
				AccessKeyID:     "AKIA",
				SecretAccessKey: "SECRET",
				UsePathStyle:    true,
				HTTPClient:      srv.Client(),
			},
			wantRegion: "auto",
		},
		{
			name: "minio",
			opts: ProviderOptions{
				Provider:        "minio",
				Bucket:          "m-bucket",
				Region:          "us-east-1",
				EndpointURL:     srv.URL,
				AccessKeyID:     "minioadmin",
				SecretAccessKey: "minioadmin",
				UsePathStyle:    true,
				HTTPClient:      srv.Client(),
			},
			wantRegion: "us-east-1",
		},
		{
			name: "gcs_defaults",
			opts: ProviderOptions{
				Provider:        "gcs",
				Bucket:          "g-bucket",
				AccessKeyID:     "GOOG1",
				SecretAccessKey: "SECRET",
			},
			wantRegion:  "auto",
			wantBaseURL: "https://g-bucket.storage.googleapis.com",
		},
		{
			name: "custom",
			opts: ProviderOptions{
				Provider:        "custom",
				Bucket:          "c-bucket",
				Region:          "eu-central-1",
				EndpointURL:     srv.URL,
				AccessKeyID:     "AKIA",
				SecretAccessKey: "SECRET",
				UsePathStyle:    true,
				HTTPClient:      srv.Client(),
			},
			wantRegion: "eu-central-1",
		},
		{
			name: "unsupported",
			opts: ProviderOptions{
				Provider: "azure",
				Bucket:   "b",
			},
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			w, mb, err := NewProviderMeteredBackend(tc.opts)
			if tc.wantErr {
				if err == nil {
					t.Fatal("expected error, got nil")
				}
				return
			}
			if err != nil {
				t.Fatalf("NewProviderMeteredBackend: %v", err)
			}
			assertAllSevenCaps(t, w)
			snap := mb.Snapshot()
			if snap.Provider != tc.opts.Provider || snap.Region != tc.wantRegion {
				t.Fatalf("meta = (%q, %q), want (%q, %q)", snap.Provider, snap.Region, tc.opts.Provider, tc.wantRegion)
			}
			if tc.wantBaseURL != "" {
				hb, ok := mb.Unwrap().(*objstore.HTTPBackend)
				if !ok {
					t.Fatalf("expected *objstore.HTTPBackend, got %T", mb.Unwrap())
				}
				if hb.BaseURL != tc.wantBaseURL {
					t.Fatalf("BaseURL = %q, want %q", hb.BaseURL, tc.wantBaseURL)
				}
			}
		})
	}
}

func TestWrapBackend_ConcurrentRace(t *testing.T) {
	srv := newMockS3Server(t)
	defer srv.Close()

	wrapped, mb := WrapBackend(objstore.NewHTTPBackend(srv.URL, srv.Client(), nil), Meta{Provider: "s3"})
	ctx := context.Background()
	const workers = 16
	const iters = 10

	var wg sync.WaitGroup
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func(id int) {
			defer wg.Done()
			key := fmt.Sprintf("k-%d", id)
			payload := []byte("0123456789")
			for j := 0; j < iters; j++ {
				if err := wrapped.Put(ctx, key, payload, "application/octet-stream"); err != nil {
					t.Errorf("Put: %v", err)
				}
				if _, err := wrapped.Get(ctx, key); err != nil {
					t.Errorf("Get: %v", err)
				}
				if _, err := wrapped.GetRange(ctx, key, 2, 4); err != nil {
					t.Errorf("GetRange: %v", err)
				}
				if _, err := wrapped.Stat(ctx, key); err != nil {
					t.Errorf("Stat: %v", err)
				}
				if _, err := wrapped.(objstore.ListBackend).List(ctx, "", "", 10); err != nil {
					t.Errorf("List: %v", err)
				}
				if err := wrapped.(objstore.DeleteBackend).Delete(ctx, key); err != nil {
					t.Errorf("Delete: %v", err)
				}
				_ = mb.Snapshot()
			}
		}(i)
	}
	wg.Wait()

	snap := mb.Snapshot()
	wantPerOp := uint64(workers * iters)
	for _, op := range []string{OpPut, OpGet, OpGetRange, OpStat, OpList, OpDelete} {
		if got := snap.Ops[op].Calls; got != wantPerOp {
			t.Fatalf("%s calls = %d, want %d", op, got, wantPerOp)
		}
	}
	if snap.TotalErrors != 0 || snap.TotalThrottled != 0 {
		t.Fatalf("unexpected errors=%d throttled=%d", snap.TotalErrors, snap.TotalThrottled)
	}
	if snap.TotalBytesUp != wantPerOp*10 || snap.TotalBytesDown != wantPerOp*14 {
		t.Fatalf("bytes up=%d down=%d, want up=%d down=%d",
			snap.TotalBytesUp, snap.TotalBytesDown, wantPerOp*10, wantPerOp*14)
	}
}

func TestMeter_ConcurrentSnapshotCoherence(t *testing.T) {
	m := NewMeter(Meta{Provider: "s3", Bucket: "b"})
	const (
		writers = 8
		readers = 4
		iters   = 2000
	)
	errs := []error{
		nil,
		objstore.ErrNotFound,
		errors.New(`objstore: GET "k" failed with status 500`),
		errors.New(`objstore: GET "k" failed with status 503`),
		errors.New(`objstore: GET "k" failed with status 429`),
	}
	durs := []time.Duration{
		time.Millisecond,
		15 * time.Millisecond,
		75 * time.Millisecond,
		150 * time.Millisecond,
		500 * time.Millisecond,
		2 * time.Second,
	}

	stop := make(chan struct{})
	var writerWG sync.WaitGroup
	var readerWG sync.WaitGroup

	checkSnap := func(snap Snapshot) {
		var totalBucketSum uint64
		for op, st := range snap.Ops {
			var bsum uint64
			for _, n := range st.Buckets {
				bsum += n
			}
			totalBucketSum += bsum
			if st.Calls != bsum {
				t.Errorf("op %s incoherent: calls=%d bucketSum=%d", op, st.Calls, bsum)
			}
			if st.Errors+st.NotFound > st.Calls {
				t.Errorf("op %s incoherent: errors=%d + notFound=%d > calls=%d", op, st.Errors, st.NotFound, st.Calls)
			}
			if st.Throttled > st.Errors {
				t.Errorf("op %s incoherent: throttled=%d > errors=%d", op, st.Throttled, st.Errors)
			}
		}
		if snap.TotalCalls != totalBucketSum {
			t.Errorf("total incoherent: calls=%d bucketSum=%d", snap.TotalCalls, totalBucketSum)
		}
		if snap.TotalErrors+snap.TotalNotFound > snap.TotalCalls {
			t.Errorf("total incoherent: errors=%d + notFound=%d > calls=%d", snap.TotalErrors, snap.TotalNotFound, snap.TotalCalls)
		}
	}

	readerWG.Add(readers)
	for r := 0; r < readers; r++ {
		go func() {
			defer readerWG.Done()
			for {
				select {
				case <-stop:
					return
				default:
					checkSnap(m.Snapshot())
				}
			}
		}()
	}

	writerWG.Add(writers)
	for w := 0; w < writers; w++ {
		go func(id int) {
			defer writerWG.Done()
			for i := 0; i < iters; i++ {
				err := errs[(id+i)%len(errs)]
				dur := durs[(id+i)%len(durs)]
				m.record(opGet, 0, uint64(i&63), dur, err)
			}
		}(w)
	}
	writerWG.Wait()
	close(stop)
	readerWG.Wait()

	final := m.Snapshot()
	checkSnap(final)
	if final.TotalCalls != writers*iters {
		t.Fatalf("final TotalCalls = %d, want %d", final.TotalCalls, writers*iters)
	}
}

type readSpyClose struct {
	onRead func()
	body   io.Reader
}

func (r *readSpyClose) Read(p []byte) (int, error) {
	if r.onRead != nil {
		r.onRead()
	}
	return r.body.Read(p)
}

func (r *readSpyClose) Close() error { return nil }

func TestPutReader_ReadBeforeFirstSeekCurrent(t *testing.T) {
	// Finding 1 (#1858 / PRRT_kwDOWSOVKs7Joc4t): reads issued before the first
	// Seek(0, io.SeekCurrent) must not be dropped from BytesIn on either
	// PutReader or PutReaderIfAbsent.
	readThenSeek := func(ctx context.Context, key string, r io.Reader, size int64, ct string) (string, error) {
		head := make([]byte, 2)
		if _, err := io.ReadFull(r, head); err != nil {
			return "", err
		}
		if _, err := r.(io.Seeker).Seek(0, io.SeekCurrent); err != nil {
			return "", err
		}
		rest, err := io.ReadAll(r)
		if err != nil {
			return "", err
		}
		if got := string(head) + string(rest); got != "12345678" {
			return "", fmt.Errorf("got %q, want 12345678", got)
		}
		return `"etag-8"`, nil
	}

	readSeekRewind := func(ctx context.Context, key string, r io.Reader, size int64, ct string) (string, error) {
		rs := r.(io.ReadSeeker)
		head := make([]byte, 2)
		if _, err := io.ReadFull(rs, head); err != nil {
			return "", err
		}
		if _, err := rs.Seek(0, io.SeekCurrent); err != nil {
			return "", err
		}
		if _, err := rs.Seek(4, io.SeekStart); err != nil {
			return "", err
		}
		all, err := io.ReadAll(rs)
		if err != nil {
			return "", err
		}
		if string(all) != "45678901" {
			return "", fmt.Errorf("got %q, want 45678901", all)
		}
		return `"etag-rw"`, nil
	}

	t.Run("PutReader", func(t *testing.T) {
		stub := &deleteAndStreamStub{
			minimalStubBackend: &minimalStubBackend{},
			putReaderFn:        readThenSeek,
		}
		w, mb := WrapBackend(stub, Meta{})
		if _, err := w.(objstore.StreamingPutBackend).PutReader(context.Background(), "k", strings.NewReader("12345678"), -1, "text/plain"); err != nil {
			t.Fatalf("PutReader: %v", err)
		}
		if st := mb.Snapshot().Ops[OpPutReader]; st.BytesIn != 8 {
			t.Fatalf("PutReader BytesIn = %d, want 8", st.BytesIn)
		}

		stubRW := &deleteAndStreamStub{
			minimalStubBackend: &minimalStubBackend{},
			putReaderFn:        readSeekRewind,
		}
		wRW, mbRW := WrapBackend(stubRW, Meta{})
		sr := strings.NewReader("XXXX45678901")
		if _, err := sr.Seek(4, io.SeekStart); err != nil {
			t.Fatalf("Seek: %v", err)
		}
		if _, err := wRW.(objstore.StreamingPutBackend).PutReader(context.Background(), "k2", sr, -1, "text/plain"); err != nil {
			t.Fatalf("PutReader rewind: %v", err)
		}
		if st := mbRW.Snapshot().Ops[OpPutReader]; st.BytesIn != 8 {
			t.Fatalf("PutReader rewind BytesIn = %d, want 8", st.BytesIn)
		}
	})

	t.Run("PutReaderIfAbsent", func(t *testing.T) {
		stub := &capStubCSP{
			minimalStubBackend: &minimalStubBackend{},
			fn:                 readThenSeek,
		}
		w, mb := WrapBackend(stub, Meta{})
		if _, err := w.(objstore.ConditionalStreamingPutBackend).PutReaderIfAbsent(context.Background(), "k", strings.NewReader("12345678"), -1, "text/plain"); err != nil {
			t.Fatalf("PutReaderIfAbsent: %v", err)
		}
		if st := mb.Snapshot().Ops[OpPutReaderIfAbsent]; st.BytesIn != 8 {
			t.Fatalf("PutReaderIfAbsent BytesIn = %d, want 8", st.BytesIn)
		}
	})
}

func TestNewProviderMeteredBackend_Gzip409ConditionalRequestConflict(t *testing.T) {
	// Finding 2 (#1858 / PRRT_kwDOWSOVKs7JogFB): conditional PUTs must leave
	// Accept-Encoding untouched so Go's transport decodes gzip-coded 409 XML
	// ConditionalRequestConflict responses into ErrPreconditionFailed while
	// marking wire egress incomplete.
	const xmlBody = `<Error><Code>ConditionalRequestConflict</Code><Message>conflict</Message></Error>`
	var gzBuf bytes.Buffer
	gw := gzip.NewWriter(&gzBuf)
	if _, err := gw.Write([]byte(xmlBody)); err != nil {
		t.Fatalf("gzip write: %v", err)
	}
	if err := gw.Close(); err != nil {
		t.Fatalf("gzip close: %v", err)
	}
	gzBytes := gzBuf.Bytes()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.Contains(r.Header.Get("Accept-Encoding"), "gzip") {
			t.Errorf("expected conditional PUT to preserve gzip Accept-Encoding negotiation, got %q", r.Header.Get("Accept-Encoding"))
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Encoding", "gzip")
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(http.StatusConflict)
		_, _ = w.Write(gzBytes)
	}))
	defer srv.Close()

	wrapped, mb, err := NewProviderMeteredBackend(ProviderOptions{
		Provider:        "custom",
		Bucket:          "b",
		Region:          "us-west-2",
		EndpointURL:     srv.URL,
		AccessKeyID:     "AKIA",
		SecretAccessKey: "SECRET",
		UsePathStyle:    true,
		HTTPClient:      srv.Client(),
	})
	if err != nil {
		t.Fatalf("NewProviderMeteredBackend: %v", err)
	}

	ctx := context.Background()
	if _, err := wrapped.(objstore.ConditionalBackend).PutIfAbsent(ctx, "m.json", []byte("{}"), "application/json"); !errors.Is(err, objstore.ErrPreconditionFailed) {
		t.Fatalf("PutIfAbsent gzip 409 err=%v, want ErrPreconditionFailed", err)
	}
	if _, err := wrapped.(objstore.ConditionalStreamingPutBackend).PutReaderIfAbsent(ctx, "s.bin", bytes.NewReader([]byte("x")), 1, "application/octet-stream"); !errors.Is(err, objstore.ErrPreconditionFailed) {
		t.Fatalf("PutReaderIfAbsent gzip 409 err=%v, want ErrPreconditionFailed", err)
	}
	snap := mb.Snapshot()
	if snap.HTTPBytesOut != 0 {
		t.Fatalf("gzip-decoded 409 body must not be billed as HTTPBytesOut, got %d", snap.HTTPBytesOut)
	}
	if snap.HTTPBodyBytesRead != uint64(2*len(xmlBody)) {
		t.Fatalf("HTTPBodyBytesRead = %d, want %d", snap.HTTPBodyBytesRead, 2*len(xmlBody))
	}
	if snap.HTTPBytesOutIncomplete != 2 || !snap.EgressEstimateIncomplete {
		t.Fatalf("expected incomplete=2/true, got %d/%v", snap.HTTPBytesOutIncomplete, snap.EgressEstimateIncomplete)
	}
}

func TestHTTPAttemptRoundTripper_ConcurrentSnapshotCoherence(t *testing.T) {
	// Finding 3 (#1858 / PRRT_kwDOWSOVKs7JogFK): related HTTP counters must be
	// captured atomically under httpMu so billable counts never exceed attempts
	// in Snapshot or Delta.
	m := NewMeter(Meta{Provider: "custom"})
	m.wireMetered = true
	rt := &httpAttemptRoundTripper{
		base: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       http.NoBody,
				Request:    req,
			}, nil
		}),
		meter: m,
	}

	const (
		writers = 8
		readers = 4
		iters   = 1000
	)
	stop := make(chan struct{})
	var writerWG, readerWG sync.WaitGroup

	check := func(label string, s Snapshot) {
		if s.HTTPPutListBillable > s.HTTPPutListAttempts {
			t.Errorf("%s incoherent put/list: billable=%d > attempts=%d", label, s.HTTPPutListBillable, s.HTTPPutListAttempts)
		}
		if s.HTTPGetHeadBillable > s.HTTPGetHeadAttempts {
			t.Errorf("%s incoherent get/head: billable=%d > attempts=%d", label, s.HTTPGetHeadBillable, s.HTTPGetHeadAttempts)
		}
	}

	baseline := m.Snapshot()
	readerWG.Add(readers)
	for range readers {
		go func() {
			defer readerWG.Done()
			for {
				select {
				case <-stop:
					return
				default:
					cur := m.Snapshot()
					check("snapshot", cur)
				}
			}
		}()
	}

	writerWG.Add(writers)
	for w := range writers {
		go func(id int) {
			defer writerWG.Done()
			for i := range iters {
				method := http.MethodGet
				if (id+i)%2 == 0 {
					method = http.MethodPut
				}
				req, err := http.NewRequest(method, "http://example.invalid/k", nil)
				if err != nil {
					t.Errorf("NewRequest: %v", err)
					return
				}
				resp, err := rt.RoundTrip(req)
				if err != nil {
					t.Errorf("RoundTrip: %v", err)
					return
				}
				_ = resp.Body.Close()
			}
		}(w)
	}
	writerWG.Wait()
	close(stop)
	readerWG.Wait()

	final := m.Snapshot()
	check("final", final)
	if final.HTTPPutListAttempts+final.HTTPGetHeadAttempts != writers*iters {
		t.Fatalf("total attempts = %d, want %d", final.HTTPPutListAttempts+final.HTTPGetHeadAttempts, writers*iters)
	}
	if final.HTTPPutListBillable != final.HTTPPutListAttempts || final.HTTPGetHeadBillable != final.HTTPGetHeadAttempts {
		t.Fatalf("final billable mismatch: put/list=%d/%d get/head=%d/%d",
			final.HTTPPutListBillable, final.HTTPPutListAttempts,
			final.HTTPGetHeadBillable, final.HTTPGetHeadAttempts)
	}
	waveDelta := m.Delta(baseline)
	check("wave_delta", waveDelta)
	if waveDelta.HTTPPutListBillable != waveDelta.HTTPPutListAttempts || waveDelta.HTTPGetHeadBillable != waveDelta.HTTPGetHeadAttempts {
		t.Fatalf("wave delta billable mismatch: put/list=%d/%d get/head=%d/%d",
			waveDelta.HTTPPutListBillable, waveDelta.HTTPPutListAttempts,
			waveDelta.HTTPGetHeadBillable, waveDelta.HTTPGetHeadAttempts)
	}
	idleDelta := m.Delta(final)
	if idleDelta.HTTPPutListAttempts != 0 || idleDelta.HTTPPutListBillable != 0 ||
		idleDelta.HTTPGetHeadAttempts != 0 || idleDelta.HTTPGetHeadBillable != 0 {
		t.Fatalf("expected zero idle delta after completed requests, got %+v", idleDelta)
	}
}

type seekTrackingReader struct {
	r     *bytes.Reader
	seeks atomic.Int64
}

func (s *seekTrackingReader) Read(p []byte) (int, error) {
	return s.r.Read(p)
}

func (s *seekTrackingReader) Seek(offset int64, whence int) (int64, error) {
	s.seeks.Add(1)
	return s.r.Seek(offset, whence)
}

func TestPutReader_ZeroLengthAndCanceledDoNotSeek(t *testing.T) {
	srv := newMockS3Server(t)
	defer srv.Close()

	httpWrapped, _ := WrapBackend(objstore.NewHTTPBackend(srv.URL, srv.Client(), nil), Meta{Provider: "s3"})
	fsBackend, err := objstore.NewFSBackend(t.TempDir())
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}
	fsWrapped, _ := WrapBackend(fsBackend, Meta{Provider: "fs"})

	cancelledCtx, cancel := context.WithCancel(context.Background())
	cancel()

	for _, b := range []struct {
		name string
		be   objstore.Backend
	}{
		{name: "http", be: httpWrapped},
		{name: "fs", be: fsWrapped},
	} {
		t.Run(b.name+"_zero_length", func(t *testing.T) {
			r1 := &seekTrackingReader{r: bytes.NewReader(nil)}
			if _, err := b.be.(objstore.StreamingPutBackend).PutReader(context.Background(), "zero-1", r1, 0, "application/octet-stream"); err != nil {
				t.Fatalf("PutReader(size=0): %v", err)
			}
			if got := r1.seeks.Load(); got != 0 {
				t.Fatalf("PutReader(size=0) called Seek %d times, want 0", got)
			}

			r2 := &seekTrackingReader{r: bytes.NewReader(nil)}
			if _, err := b.be.(objstore.ConditionalStreamingPutBackend).PutReaderIfAbsent(context.Background(), "zero-2", r2, 0, "application/octet-stream"); err != nil {
				t.Fatalf("PutReaderIfAbsent(size=0): %v", err)
			}
			if got := r2.seeks.Load(); got != 0 {
				t.Fatalf("PutReaderIfAbsent(size=0) called Seek %d times, want 0", got)
			}
		})

		t.Run(b.name+"_precanceled", func(t *testing.T) {
			payload := []byte("should-not-seek")
			r1 := &seekTrackingReader{r: bytes.NewReader(payload)}
			if _, err := b.be.(objstore.StreamingPutBackend).PutReader(cancelledCtx, "cancel-1", r1, int64(len(payload)), "application/octet-stream"); err == nil {
				t.Fatal("expected error for pre-canceled PutReader")
			}
			r2 := &seekTrackingReader{r: bytes.NewReader(payload)}
			if _, err := b.be.(objstore.ConditionalStreamingPutBackend).PutReaderIfAbsent(cancelledCtx, "cancel-2", r2, int64(len(payload)), "application/octet-stream"); err == nil {
				t.Fatal("expected error for pre-canceled PutReaderIfAbsent")
			}
			if b.name == "fs" {
				if got := r1.seeks.Load(); got != 0 {
					t.Fatalf("pre-canceled FS PutReader called Seek %d times, want 0", got)
				}
				if got := r2.seeks.Load(); got != 0 {
					t.Fatalf("pre-canceled FS PutReaderIfAbsent called Seek %d times, want 0", got)
				}
				return
			}
			// HTTPBackend.putReader currently seeks before checking ctx.Err();
			// verify meter introduces ZERO additional Seek calls relative to the
			// unwrapped backend.
			unwrapped := objstore.NewHTTPBackend(srv.URL, srv.Client(), nil)
			u1 := &seekTrackingReader{r: bytes.NewReader(payload)}
			_, _ = unwrapped.PutReader(cancelledCtx, "cancel-u1", u1, int64(len(payload)), "application/octet-stream")
			if got, want := r1.seeks.Load(), u1.seeks.Load(); got != want {
				t.Fatalf("pre-canceled HTTP PutReader seeks = %d, want unwrapped count %d", got, want)
			}
			u2 := &seekTrackingReader{r: bytes.NewReader(payload)}
			_, _ = unwrapped.PutReaderIfAbsent(cancelledCtx, "cancel-u2", u2, int64(len(payload)), "application/octet-stream")
			if got, want := r2.seeks.Load(), u2.seeks.Load(); got != want {
				t.Fatalf("pre-canceled HTTP PutReaderIfAbsent seeks = %d, want unwrapped count %d", got, want)
			}
		})
	}
}

func TestIsThrottleError_IgnoresFSPathErrorPath(t *testing.T) {
	pathErr := fmt.Errorf("objstore: mkdir: %w", &os.PathError{
		Op:   "mkdir",
		Path: "/var/data/slowdown-service-unavailable/429",
		Err:  errors.New("permission denied"),
	})
	linkErr := fmt.Errorf("objstore: link: %w", &os.LinkError{
		Op:  "link",
		Old: "/tmp/throttled/old",
		New: "/tmp/too many requests/new",
		Err: errors.New("cross-device link"),
	})

	stub := &minimalStubBackend{err: pathErr}
	wrapped, mb := WrapBackend(stub, Meta{Provider: "fs"})
	if err := wrapped.Put(context.Background(), "k1", []byte("v"), "application/octet-stream"); err == nil {
		t.Fatal("expected PathError")
	}
	stub.err = linkErr
	if err := wrapped.Put(context.Background(), "k2", []byte("v"), "application/octet-stream"); err == nil {
		t.Fatal("expected LinkError")
	}

	snap := mb.Snapshot()
	if snap.TotalErrors != 2 {
		t.Fatalf("TotalErrors = %d, want 2", snap.TotalErrors)
	}
	if snap.TotalThrottled != 0 {
		t.Fatalf("TotalThrottled = %d, want 0 (FS path text must not trigger throttle classification)", snap.TotalThrottled)
	}
}

func TestStageIncrementalSnapshot_MeteredFailoverUsesPrimaryOnly(t *testing.T) {
	ctx := context.Background()
	dbDir := filepath.Join(t.TempDir(), "db")
	opts := treedb.OptionsForEmbedded(treedb.ProfileCommandWALDurable, dbDir)
	opts.ValueLog.PointerThreshold = 64
	d, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	if err := d.SetSync([]byte("k1"), bytes.Repeat([]byte("primary-only-"), 128)); err != nil {
		t.Fatalf("SetSync: %v", err)
	}

	primary := objstore.NewMemoryBackend()
	fallback := objstore.NewMemoryBackend()
	const prefix = "tenant/p1"

	// Publish initial snapshot to primary, copy all objects to fallback, then
	// delete one segment from primary so it exists ONLY on fallback.
	prev, err := objstore.PublishSnapshot(ctx, d, dbDir, primary, prefix, objstore.PublishOptions{SnapshotID: "snap-1"})
	if err != nil {
		t.Fatalf("PublishSnapshot: %v", err)
	}
	if len(prev.RemoteSegments) == 0 {
		t.Fatal("expected at least one remote segment")
	}
	seg := prev.RemoteSegments[0]
	segKey := prefix + "/" + seg.ObjectKey
	segBytes, err := primary.Get(ctx, segKey)
	if err != nil {
		t.Fatalf("primary.Get(%q): %v", segKey, err)
	}
	if err := fallback.Put(ctx, segKey, segBytes, "application/octet-stream"); err != nil {
		t.Fatalf("fallback.Put(%q): %v", segKey, err)
	}
	if err := primary.Delete(ctx, segKey); err != nil {
		t.Fatalf("primary.Delete(%q): %v", segKey, err)
	}

	fb, err := objstore.NewFailoverBackend(primary, fallback, objstore.FailoverOptions{
		FallbackOnNotFound: true,
	})
	if err != nil {
		t.Fatalf("NewFailoverBackend: %v", err)
	}
	wrapped, _ := WrapBackend(fb, Meta{Provider: "memory", Prefix: prefix})

	if _, err := objstore.StageIncrementalSnapshot(ctx, d, dbDir, wrapped, prefix, prev, objstore.PublishOptions{
		SnapshotID:         "snap-2",
		VerifyPriorObjects: true,
	}); err != nil {
		t.Fatalf("StageIncrementalSnapshot: %v", err)
	}
	if _, err := primary.Stat(ctx, segKey); err != nil {
		t.Fatalf("expected segment %q uploaded to primary instead of reusing fallback copy: %v", segKey, err)
	}

	// Non-failover metered wrapper must keep recording operations during staging.
	meteredPrimary, mb := WrapBackend(primary, Meta{Provider: "memory", Prefix: prefix})
	if _, err := objstore.StageIncrementalSnapshot(ctx, d, dbDir, meteredPrimary, prefix, prev, objstore.PublishOptions{
		SnapshotID:         "snap-3",
		VerifyPriorObjects: true,
	}); err != nil {
		t.Fatalf("StageIncrementalSnapshot(metered primary): %v", err)
	}
	if got := mb.Snapshot().TotalCalls; got == 0 {
		t.Fatal("expected metered non-failover backend to record calls during StageIncrementalSnapshot")
	}
}

// opaqueUnwrapWrapper implements Unwrap() objstore.Backend (like a key-scoping
// wrapper) WITHOUT opting into UnwrapTransparentBackend().
type opaqueUnwrapWrapper struct {
	inner     objstore.Backend
	statCalls atomic.Int64
	getCalls  atomic.Int64
	putCalls  atomic.Int64
}

func (w *opaqueUnwrapWrapper) Unwrap() objstore.Backend { return w.inner }

func (w *opaqueUnwrapWrapper) Put(ctx context.Context, key string, data []byte, ct string) error {
	w.putCalls.Add(1)
	return w.inner.Put(ctx, key, data, ct)
}

func (w *opaqueUnwrapWrapper) Get(ctx context.Context, key string) ([]byte, error) {
	w.getCalls.Add(1)
	return w.inner.Get(ctx, key)
}

func (w *opaqueUnwrapWrapper) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	return w.inner.GetRange(ctx, key, off, n)
}

func (w *opaqueUnwrapWrapper) Stat(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	w.statCalls.Add(1)
	return w.inner.Stat(ctx, key)
}

func TestStageIncrementalSnapshot_OpaqueUnwrapWrapperNotBypassed(t *testing.T) {
	ctx := context.Background()
	dbDir := filepath.Join(t.TempDir(), "db")
	opts := treedb.OptionsForEmbedded(treedb.ProfileCommandWALDurable, dbDir)
	opts.ValueLog.PointerThreshold = 64
	d, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	defer func() { _ = d.Close() }()
	if err := d.SetSync([]byte("k1"), bytes.Repeat([]byte("opaque-unwrap-"), 128)); err != nil {
		t.Fatalf("SetSync: %v", err)
	}

	primary := objstore.NewMemoryBackend()
	fallback := objstore.NewMemoryBackend()
	const prefix = "tenant/opaque"
	prev, err := objstore.PublishSnapshot(ctx, d, dbDir, primary, prefix, objstore.PublishOptions{SnapshotID: "snap-1"})
	if err != nil {
		t.Fatalf("PublishSnapshot: %v", err)
	}
	fb, err := objstore.NewFailoverBackend(primary, fallback, objstore.FailoverOptions{FallbackOnNotFound: true})
	if err != nil {
		t.Fatalf("NewFailoverBackend: %v", err)
	}
	opaque := &opaqueUnwrapWrapper{inner: fb}
	if _, err := objstore.StageIncrementalSnapshot(ctx, d, dbDir, opaque, prefix, prev, objstore.PublishOptions{
		SnapshotID:         "snap-2",
		VerifyPriorObjects: true,
	}); err != nil {
		t.Fatalf("StageIncrementalSnapshot: %v", err)
	}
	if opaque.putCalls.Load() == 0 && opaque.getCalls.Load() == 0 && opaque.statCalls.Load() == 0 {
		t.Fatal("expected opaque wrapper implementing only Unwrap() (not UnwrapTransparentBackend()) NOT to be bypassed")
	}
}

// keyScopedEmbeddedMeter simulates an outer key-scoping wrapper that embeds
// *MeteredBackend. It must NOT inherit UnwrapTransparentBackend() and bypass
// into the wrapped failover primary.
type keyScopedEmbeddedMeter struct {
	*MeteredBackend
	prefix   string
	getCalls atomic.Int64
	putCalls atomic.Int64
	stCalls  atomic.Int64
}

func (w *keyScopedEmbeddedMeter) Put(ctx context.Context, key string, data []byte, ct string) error {
	w.putCalls.Add(1)
	return w.MeteredBackend.Put(ctx, w.prefix+key, data, ct)
}
func (w *keyScopedEmbeddedMeter) Get(ctx context.Context, key string) ([]byte, error) {
	w.getCalls.Add(1)
	return w.MeteredBackend.Get(ctx, w.prefix+key)
}
func (w *keyScopedEmbeddedMeter) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	return w.MeteredBackend.GetRange(ctx, w.prefix+key, off, n)
}
func (w *keyScopedEmbeddedMeter) Stat(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	w.stCalls.Add(1)
	return w.MeteredBackend.Stat(ctx, w.prefix+key)
}

func TestEmbeddedMeteredBackend_NotBypassedByAuthoritativeUnwrap(t *testing.T) {
	ctx := context.Background()
	primary := objstore.NewMemoryBackend()
	fallback := objstore.NewMemoryBackend()
	fb, err := objstore.NewFailoverBackend(primary, fallback, objstore.FailoverOptions{FallbackOnNotFound: true})
	if err != nil {
		t.Fatalf("NewFailoverBackend: %v", err)
	}
	_, mb := WrapBackend(fb, Meta{Provider: "custom"})
	if _, ok := any(mb).(interface{ UnwrapTransparentBackend() objstore.Backend }); ok {
		t.Fatal("*MeteredBackend must not implement UnwrapTransparentBackend")
	}
	scoped := &keyScopedEmbeddedMeter{MeteredBackend: mb, prefix: "tenant-a/"}
	if _, ok := any(scoped).(interface{ UnwrapTransparentBackend() objstore.Backend }); ok {
		t.Fatal("wrapper embedding *MeteredBackend must not inherit UnwrapTransparentBackend")
	}

	// Stage a snapshot through scoped; verify outer key-scoping wrapper was
	// used rather than bypassing to raw primary.
	dbDir := filepath.Join(t.TempDir(), "db")
	opts := treedb.OptionsForEmbedded(treedb.ProfileCommandWALDurable, dbDir)
	opts.ValueLog.PointerThreshold = 64
	d, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	defer func() { _ = d.Close() }()
	if err := d.SetSync([]byte("k1"), bytes.Repeat([]byte("scoped-embed-"), 128)); err != nil {
		t.Fatalf("SetSync: %v", err)
	}
	if _, err := objstore.StageIncrementalSnapshot(ctx, d, dbDir, scoped, "snap", nil, objstore.PublishOptions{SnapshotID: "snap-1"}); err != nil {
		t.Fatalf("StageIncrementalSnapshot: %v", err)
	}
	if scoped.putCalls.Load() == 0 && scoped.stCalls.Load() == 0 {
		t.Fatal("expected key-scoping wrapper embedding *MeteredBackend NOT to be bypassed")
	}
}

type failingRoundTripper struct {
	err error
}

func (f failingRoundTripper) RoundTrip(*http.Request) (*http.Response, error) {
	return nil, f.err
}

func TestPutReader_PrehashDoesNotCountOnTransportError(t *testing.T) {
	transportErr := errors.New("dial tcp: connection refused")
	wrapped, mb, err := NewProviderMeteredBackend(ProviderOptions{
		Provider:        "custom",
		Bucket:          "b",
		Region:          "us-west-2",
		EndpointURL:     "http://127.0.0.1:9",
		AccessKeyID:     "AKIA",
		SecretAccessKey: "SECRET",
		UsePathStyle:    true,
		HTTPClient:      &http.Client{Transport: failingRoundTripper{err: transportErr}},
	})
	if err != nil {
		t.Fatalf("NewProviderMeteredBackend: %v", err)
	}

	payload := bytes.Repeat([]byte("prehash-"), 256) // 2 KiB (<= 16 MiB SigV4 pre-hash limit)
	r1 := bytes.NewReader(payload)
	if _, err := wrapped.(objstore.StreamingPutBackend).PutReader(context.Background(), "k1", r1, int64(len(payload)), "application/octet-stream"); err == nil {
		t.Fatal("expected transport error from PutReader")
	}
	r2 := bytes.NewReader(payload)
	if _, err := wrapped.(objstore.ConditionalStreamingPutBackend).PutReaderIfAbsent(context.Background(), "k2", r2, int64(len(payload)), "application/octet-stream"); err == nil {
		t.Fatal("expected transport error from PutReaderIfAbsent")
	}

	snap := mb.Snapshot()
	if st := snap.Ops[OpPutReader]; st.Calls != 1 || st.Errors != 1 || st.BytesIn != 0 {
		t.Fatalf("PutReader stats = %+v, want calls=1 errors=1 bytesIn=0", st)
	}
	if st := snap.Ops[OpPutReaderIfAbsent]; st.Calls != 1 || st.Errors != 1 || st.BytesIn != 0 {
		t.Fatalf("PutReaderIfAbsent stats = %+v, want calls=1 errors=1 bytesIn=0", st)
	}
	if snap.TotalBytesUp != 0 {
		t.Fatalf("TotalBytesUp = %d, want 0 when transport fails before upload", snap.TotalBytesUp)
	}
}

func TestNewProviderMeteredBackend_RangeRetry404To206WireAttempts(t *testing.T) {
	payload := []byte("0123456789abcdef")
	var attempts atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := attempts.Add(1)
		if r.Method == http.MethodGet && r.Header.Get("Range") != "" {
			if n == 1 {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("ETag", `"etag-1"`)
			w.Header().Set("Content-Range", fmt.Sprintf("bytes 0-5/%d", len(payload)))
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(payload[:6])
			return
		}
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer srv.Close()

	wrapped, mb, err := NewProviderMeteredBackend(ProviderOptions{
		Provider:        "custom",
		Bucket:          "b",
		Region:          "us-west-2",
		EndpointURL:     srv.URL,
		AccessKeyID:     "AKIA",
		SecretAccessKey: "SECRET",
		UsePathStyle:    true,
		HTTPClient:      srv.Client(),
	})
	if err != nil {
		t.Fatalf("NewProviderMeteredBackend: %v", err)
	}
	got, err := wrapped.GetRange(context.Background(), "obj.bin", 0, 6)
	if err != nil || string(got) != "012345" {
		t.Fatalf("GetRange = (%q, %v), want (%q, nil)", got, err, "012345")
	}

	snap := mb.Snapshot()
	if st := snap.Ops[OpGetRange]; st.Calls != 1 || st.Errors != 0 || st.BytesOut != 6 {
		t.Fatalf("OpGetRange = %+v, want calls=1 errors=0 bytesOut=6", st)
	}
	if snap.HTTPGetHeadAttempts != 2 || snap.HTTPGetHeadBillable != 2 {
		t.Fatalf("HTTPGetHeadAttempts/Billable = %d/%d, want 2/2 (404 then 206)", snap.HTTPGetHeadAttempts, snap.HTTPGetHeadBillable)
	}
	wantGetCost := (2.0 / 1000.0) * S3StandardGetHeadUSDPer1000
	cost := EstimateCostUSD(snap, 0)
	if math.Abs(cost.GetHeadRequestsUSD-wantGetCost) > 1e-12 {
		t.Fatalf("GetHeadRequestsUSD = %.12f, want %.12f (2 wire GET attempts)", cost.GetHeadRequestsUSD, wantGetCost)
	}

	// Delta must subtract HTTP attempt and billable counters accurately and preserve WireMetered.
	delta := mb.Delta(snap)
	if !delta.WireMetered || delta.HTTPGetHeadAttempts != 0 || delta.HTTPPutListAttempts != 0 || delta.HTTPGetHeadBillable != 0 || delta.HTTPPutListBillable != 0 || delta.HTTPThrottledAttempts != 0 || delta.HTTPTransportErrors != 0 {
		t.Fatalf("expected WireMetered=true and zero delta HTTP counters, got %+v", delta)
	}
}

func TestNewProviderMeteredBackend_WireBillingEdgeCases(t *testing.T) {
	t.Run("503_to_206_excludes_5xx_from_billable_count", func(t *testing.T) {
		payload := []byte("0123456789abcdef")
		var attempts atomic.Int64
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if attempts.Add(1) == 1 {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			w.Header().Set("ETag", `"etag-1"`)
			w.Header().Set("Content-Range", fmt.Sprintf("bytes 0-5/%d", len(payload)))
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(payload[:6])
		}))
		defer srv.Close()

		wrapped, mb, err := NewProviderMeteredBackend(ProviderOptions{
			Provider:        "custom",
			Bucket:          "b",
			Region:          "us-west-2",
			EndpointURL:     srv.URL,
			AccessKeyID:     "AKIA",
			SecretAccessKey: "SECRET",
			UsePathStyle:    true,
			HTTPClient:      srv.Client(),
		})
		if err != nil {
			t.Fatalf("NewProviderMeteredBackend: %v", err)
		}
		got, err := wrapped.GetRange(context.Background(), "obj.bin", 0, 6)
		if err != nil || string(got) != "012345" {
			t.Fatalf("GetRange = (%q, %v), want (%q, nil)", got, err, "012345")
		}
		snap := mb.Snapshot()
		if !snap.WireMetered {
			t.Fatal("expected WireMetered=true")
		}
		if st := snap.Ops[OpGetRange]; st.Calls != 1 || st.Errors != 0 {
			t.Fatalf("OpGetRange = %+v, want calls=1 errors=0", st)
		}
		if snap.HTTPThrottledAttempts != 1 || snap.HTTPGetHeadAttempts != 2 || snap.HTTPGetHeadBillable != 1 || snap.HTTPTransportErrors != 0 {
			t.Fatalf("wire counters = throttled:%d attempts:%d billable:%d transportErr:%d, want 1/2/1/0",
				snap.HTTPThrottledAttempts, snap.HTTPGetHeadAttempts, snap.HTTPGetHeadBillable, snap.HTTPTransportErrors)
		}
		wantGetCost := (1.0 / 1000.0) * S3StandardGetHeadUSDPer1000
		cost := EstimateCostUSD(snap, 0)
		if math.Abs(cost.GetHeadRequestsUSD-wantGetCost) > 1e-12 {
			t.Fatalf("GetHeadRequestsUSD = %.12f, want %.12f (1 billable GET; 503 excluded)", cost.GetHeadRequestsUSD, wantGetCost)
		}
	})

	t.Run("local_rejected_zero_length_range_bills_zero", func(t *testing.T) {
		wrapped, mb, err := NewProviderMeteredBackend(ProviderOptions{
			Provider:        "custom",
			Bucket:          "b",
			Region:          "us-west-2",
			EndpointURL:     "http://127.0.0.1:9",
			AccessKeyID:     "AKIA",
			SecretAccessKey: "SECRET",
			UsePathStyle:    true,
		})
		if err != nil {
			t.Fatalf("NewProviderMeteredBackend: %v", err)
		}
		if _, err := wrapped.GetRange(context.Background(), "obj.bin", 0, 0); err == nil {
			t.Fatal("expected error for zero-length GetRange")
		}
		snap := mb.Snapshot()
		if !snap.WireMetered || snap.HTTPGetHeadAttempts != 0 || snap.HTTPPutListAttempts != 0 {
			t.Fatalf("unexpected wire counters: %+v", snap)
		}
		if cost := EstimateCostUSD(snap, 0); cost.TotalEstimatedUSD != 0 {
			t.Fatalf("TotalEstimatedUSD = %.12f, want 0 for locally rejected call", cost.TotalEstimatedUSD)
		}
	})

	t.Run("responseless_transport_error_not_billed", func(t *testing.T) {
		wrapped, mb, err := NewProviderMeteredBackend(ProviderOptions{
			Provider:        "custom",
			Bucket:          "b",
			Region:          "us-west-2",
			EndpointURL:     "http://127.0.0.1:9",
			AccessKeyID:     "AKIA",
			SecretAccessKey: "SECRET",
			UsePathStyle:    true,
			HTTPClient:      &http.Client{Transport: failingRoundTripper{err: errors.New("dns lookup failed")}},
		})
		if err != nil {
			t.Fatalf("NewProviderMeteredBackend: %v", err)
		}
		if _, err := wrapped.GetRange(context.Background(), "obj.bin", 0, 6); err == nil {
			t.Fatal("expected transport error")
		}
		snap := mb.Snapshot()
		if snap.HTTPTransportErrors != 1 || snap.HTTPGetHeadAttempts != 1 || snap.HTTPGetHeadBillable != 0 || snap.HTTPPutListAttempts != 0 || snap.HTTPPutListBillable != 0 {
			t.Fatalf("wire counters = transportErr:%d getAttempts:%d getBillable:%d putAttempts:%d putBillable:%d, want 1/1/0/0/0",
				snap.HTTPTransportErrors, snap.HTTPGetHeadAttempts, snap.HTTPGetHeadBillable, snap.HTTPPutListAttempts, snap.HTTPPutListBillable)
		}
		if cost := EstimateCostUSD(snap, 0); cost.TotalEstimatedUSD != 0 {
			t.Fatalf("TotalEstimatedUSD = %.12f, want 0 for response-less transport error", cost.TotalEstimatedUSD)
		}
	})

	t.Run("list_xml_egress_billed_from_http_bytes_out", func(t *testing.T) {
		xmlBody := `<?xml version="1.0" encoding="UTF-8"?><ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>a.bin</Key><Size>12</Size><ETag>"e1"</ETag></Contents></ListBucketResult>`
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, xmlBody)
		}))
		defer srv.Close()

		wrapped, mb, err := NewProviderMeteredBackend(ProviderOptions{
			Provider:        "custom",
			Bucket:          "b",
			Region:          "us-west-2",
			EndpointURL:     srv.URL,
			AccessKeyID:     "AKIA",
			SecretAccessKey: "SECRET",
			UsePathStyle:    true,
			HTTPClient:      srv.Client(),
		})
		if err != nil {
			t.Fatalf("NewProviderMeteredBackend: %v", err)
		}
		if _, err := wrapped.(objstore.ListBackend).List(context.Background(), "", "", 10); err != nil {
			t.Fatalf("List: %v", err)
		}
		snap := mb.Snapshot()
		if st := snap.Ops[OpList]; st.Calls != 1 || st.BytesOut != 0 {
			t.Fatalf("OpList = %+v, want calls=1 bytesOut=0", st)
		}
		if snap.HTTPBytesOut != uint64(len(xmlBody)) {
			t.Fatalf("HTTPBytesOut = %d, want %d", snap.HTTPBytesOut, len(xmlBody))
		}
		if snap.HTTPPutListAttempts != 1 || snap.HTTPGetHeadAttempts != 0 {
			t.Fatalf("wire attempts = putList:%d getHead:%d, want 1/0", snap.HTTPPutListAttempts, snap.HTTPGetHeadAttempts)
		}
		wantEgress := (float64(len(xmlBody)) / bytesPerGiB) * S3StandardEgressUSDPerGiB
		cost := EstimateCostUSD(snap, 0)
		if math.Abs(cost.EgressUSD-wantEgress) > 1e-18 || cost.EgressUSD <= 0 {
			t.Fatalf("EgressUSD = %.18f, want %.18f (> 0)", cost.EgressUSD, wantEgress)
		}
		if delta := mb.Delta(snap); delta.HTTPBytesOut != 0 {
			t.Fatalf("expected zero delta HTTPBytesOut, got %d", delta.HTTPBytesOut)
		}
		if snap.HTTPBodyBytesRead != uint64(len(xmlBody)) || snap.HTTPBytesOutIncomplete != 0 || snap.EgressEstimateIncomplete {
			t.Fatalf("identity List response expected complete egress: bodyRead=%d incomplete=%d flag=%v",
				snap.HTTPBodyBytesRead, snap.HTTPBytesOutIncomplete, snap.EgressEstimateIncomplete)
		}
	})

	t.Run("gzip_encoded_response_not_billed_and_marks_incomplete", func(t *testing.T) {
		decompressed := bytes.Repeat([]byte("decompressed-payload-"), 100)
		rt := roundTripFunc(func(req *http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode:   http.StatusOK,
				Header:       http.Header{"ETag": []string{`"gz-etag"`}, "Content-Encoding": []string{"gzip"}},
				Uncompressed: true,
				Body:         io.NopCloser(bytes.NewReader(decompressed)),
				Request:      req,
			}, nil
		})
		wrapped, mb, err := NewProviderMeteredBackend(ProviderOptions{
			Provider:        "custom",
			Bucket:          "b",
			Region:          "us-west-2",
			EndpointURL:     "http://example.invalid",
			AccessKeyID:     "AKIA",
			SecretAccessKey: "SECRET",
			UsePathStyle:    true,
			HTTPClient:      &http.Client{Transport: rt},
		})
		if err != nil {
			t.Fatalf("NewProviderMeteredBackend: %v", err)
		}
		got, err := wrapped.Get(context.Background(), "gz.bin")
		if err != nil || !bytes.Equal(got, decompressed) {
			t.Fatalf("Get: len=%d err=%v", len(got), err)
		}
		snap := mb.Snapshot()
		if snap.HTTPBytesOut != 0 {
			t.Fatalf("gzip-decoded bytes must NOT be billed as HTTPBytesOut, got %d", snap.HTTPBytesOut)
		}
		if snap.HTTPBodyBytesRead != uint64(len(decompressed)) {
			t.Fatalf("HTTPBodyBytesRead = %d, want %d", snap.HTTPBodyBytesRead, len(decompressed))
		}
		if snap.HTTPBytesOutIncomplete != 1 || !snap.EgressEstimateIncomplete {
			t.Fatalf("expected incomplete egress=1/true, got %d/%v", snap.HTTPBytesOutIncomplete, snap.EgressEstimateIncomplete)
		}
		if cost := EstimateCostUSD(snap, 0); cost.EgressUSD != 0 {
			t.Fatalf("expected EgressUSD=0 for encoded body, got %v", cost.EgressUSD)
		}
	})

	t.Run("early_closed_unread_response_marks_incomplete_without_draining", func(t *testing.T) {
		var reads atomic.Int64
		var seenAcceptEnc string
		rt := roundTripFunc(func(req *http.Request) (*http.Response, error) {
			seenAcceptEnc = req.Header.Get("Accept-Encoding")
			return &http.Response{
				StatusCode:    http.StatusOK,
				ContentLength: 1 << 20,
				Header:        http.Header{"ETag": []string{`"e200"`}},
				Body: &readSpyClose{
					onRead: func() { reads.Add(1) },
					body:   bytes.NewReader(bytes.Repeat([]byte("X"), 1<<20)),
				},
				Request: req,
			}, nil
		})
		wrapped, mb, err := NewProviderMeteredBackend(ProviderOptions{
			Provider:        "custom",
			Bucket:          "b",
			Region:          "us-west-2",
			EndpointURL:     "http://example.invalid",
			AccessKeyID:     "AKIA",
			SecretAccessKey: "SECRET",
			UsePathStyle:    true,
			HTTPClient:      &http.Client{Transport: rt},
		})
		if err != nil {
			t.Fatalf("NewProviderMeteredBackend: %v", err)
		}
		// GetRange receives HTTP 200 ignoring Range and closes without draining.
		if _, err := wrapped.GetRange(context.Background(), "seg.bin", 0, 16); err == nil {
			t.Fatal("expected GetRange error on HTTP 200")
		}
		if seenAcceptEnc != "identity" {
			t.Fatalf("expected Accept-Encoding: identity on outbound request, got %q", seenAcceptEnc)
		}
		if reads.Load() != 0 {
			t.Fatalf("early-closed response must not be drained, reads=%d", reads.Load())
		}
		snap := mb.Snapshot()
		if snap.HTTPBytesOut != 0 || snap.HTTPBytesOutIncomplete != 1 || !snap.EgressEstimateIncomplete {
			t.Fatalf("expected HTTPBytesOut=0 incomplete=1/true, got out=%d inc=%d flag=%v",
				snap.HTTPBytesOut, snap.HTTPBytesOutIncomplete, snap.EgressEstimateIncomplete)
		}
	})

	t.Run("intact_gzip_body_counts_compressed_wire_bytes", func(t *testing.T) {
		gzBytes := []byte("\x1f\x8b\x08\x00\x00\x00\x00\x00\x00\xffcompressed-wire-bytes")
		rt := roundTripFunc(func(req *http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode:    http.StatusOK,
				ContentLength: int64(len(gzBytes)),
				Header:        http.Header{"ETag": []string{`"gz-raw"`}, "Content-Encoding": []string{"gzip"}},
				Uncompressed:  false,
				Body:          io.NopCloser(bytes.NewReader(gzBytes)),
				Request:       req,
			}, nil
		})
		wrapped, mb, err := NewProviderMeteredBackend(ProviderOptions{
			Provider:        "custom",
			Bucket:          "b",
			Region:          "us-west-2",
			EndpointURL:     "http://example.invalid",
			AccessKeyID:     "AKIA",
			SecretAccessKey: "SECRET",
			UsePathStyle:    true,
			HTTPClient:      &http.Client{Transport: rt},
		})
		if err != nil {
			t.Fatalf("NewProviderMeteredBackend: %v", err)
		}
		got, err := wrapped.Get(context.Background(), "raw.gz")
		if err != nil || !bytes.Equal(got, gzBytes) {
			t.Fatalf("Get: len=%d err=%v", len(got), err)
		}
		snap := mb.Snapshot()
		if snap.HTTPBytesOut != uint64(len(gzBytes)) || snap.HTTPBodyBytesRead != uint64(len(gzBytes)) {
			t.Fatalf("expected intact gzip bytes counted: out=%d body=%d want=%d",
				snap.HTTPBytesOut, snap.HTTPBodyBytesRead, len(gzBytes))
		}
		if snap.HTTPUnmeteredBodyBytesRead != 0 || snap.HTTPBytesOutIncomplete != 0 || snap.EgressEstimateIncomplete {
			t.Fatalf("expected complete egress for intact gzip body: unmetered=%d inc=%d flag=%v",
				snap.HTTPUnmeteredBodyBytesRead, snap.HTTPBytesOutIncomplete, snap.EgressEstimateIncomplete)
		}
		wantEgress := (float64(len(gzBytes)) / bytesPerGiB) * S3StandardEgressUSDPerGiB
		if cost := EstimateCostUSD(snap, 0); math.Abs(cost.EgressUSD-wantEgress) > 1e-18 || cost.EgressUSD <= 0 {
			t.Fatalf("EgressUSD = %.18f, want %.18f", cost.EgressUSD, wantEgress)
		}
	})

	t.Run("delta_incomplete_when_unmetered_body_read_spans_snapshots", func(t *testing.T) {
		decompressed := bytes.Repeat([]byte("unmetered-span-"), 64)
		m := NewMeter(Meta{Provider: "custom"})
		m.wireMetered = true
		rt := &httpAttemptRoundTripper{
			base: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode:   http.StatusOK,
					Header:       http.Header{"Content-Encoding": []string{"gzip"}},
					Uncompressed: true,
					Body:         io.NopCloser(bytes.NewReader(decompressed)),
					Request:      req,
				}, nil
			}),
			meter: m,
		}
		req, err := http.NewRequest(http.MethodGet, "http://example.invalid/obj", nil)
		if err != nil {
			t.Fatalf("NewRequest: %v", err)
		}
		resp, err := rt.RoundTrip(req)
		if err != nil {
			t.Fatalf("RoundTrip: %v", err)
		}
		// Capture baseline AFTER RoundTrip marked HTTPBytesOutIncomplete=1,
		// but BEFORE reading the decoded body.
		baseline := m.Snapshot()
		if _, err := io.ReadAll(resp.Body); err != nil {
			t.Fatalf("ReadAll: %v", err)
		}
		_ = resp.Body.Close()

		delta := m.Delta(baseline)
		if delta.HTTPBytesOut != 0 || delta.HTTPBytesOutIncomplete != 0 {
			t.Fatalf("expected delta out=0 inc=0, got out=%d inc=%d", delta.HTTPBytesOut, delta.HTTPBytesOutIncomplete)
		}
		if delta.HTTPUnmeteredBodyBytesRead != uint64(len(decompressed)) || delta.HTTPBodyBytesRead != uint64(len(decompressed)) {
			t.Fatalf("expected unmetered/body=%d, got unmetered=%d body=%d",
				len(decompressed), delta.HTTPUnmeteredBodyBytesRead, delta.HTTPBodyBytesRead)
		}
		if !delta.EgressEstimateIncomplete {
			t.Fatal("expected Delta.EgressEstimateIncomplete=true when unmetered body bytes were read in the interval")
		}
	})

	t.Run("body_read_error_records_transport_error_once", func(t *testing.T) {
		bodyErr := errors.New("unexpected reset mid-body")
		rt := roundTripFunc(func(req *http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"ETag": []string{`"e1"`}},
				Body:       &errReadCloser{prefix: []byte("abc"), err: bodyErr},
				Request:    req,
			}, nil
		})
		wrapped, mb, err := NewProviderMeteredBackend(ProviderOptions{
			Provider:        "custom",
			Bucket:          "b",
			Region:          "us-west-2",
			EndpointURL:     "http://example.invalid",
			AccessKeyID:     "AKIA",
			SecretAccessKey: "SECRET",
			UsePathStyle:    true,
			HTTPClient:      &http.Client{Transport: rt},
		})
		if err != nil {
			t.Fatalf("NewProviderMeteredBackend: %v", err)
		}
		// (a) Truncated GET body read error.
		if _, err := wrapped.Get(context.Background(), "a.bin"); err == nil {
			t.Fatal("expected GET body read error")
		}
		snap := mb.Snapshot()
		if snap.HTTPTransportErrors != 1 || snap.HTTPGetHeadAttempts != 1 || snap.HTTPBytesOut != 3 {
			t.Fatalf("after GET body err: transportErr:%d getHead:%d bytesOut:%d, want 1/1/3",
				snap.HTTPTransportErrors, snap.HTTPGetHeadAttempts, snap.HTTPBytesOut)
		}

		// (b) PUT/DELETE whose response body drain returns an error.
		if err := wrapped.Put(context.Background(), "b.bin", []byte("hi"), "application/octet-stream"); err != nil {
			// Put may succeed or surface the drain error depending on backend;
			// either way the body read error must be recorded exactly once.
			t.Logf("Put returned drain error: %v", err)
		}
		snap2 := mb.Snapshot()
		if snap2.HTTPTransportErrors != 2 || snap2.HTTPPutListAttempts != 1 {
			t.Fatalf("after PUT drain err: transportErr:%d putList:%d, want 2/1",
				snap2.HTTPTransportErrors, snap2.HTTPPutListAttempts)
		}
		if err := wrapped.(objstore.DeleteBackend).Delete(context.Background(), "b.bin"); err != nil {
			t.Logf("Delete returned drain error: %v", err)
		}
		snap3 := mb.Snapshot()
		if snap3.HTTPTransportErrors != 3 {
			t.Fatalf("after DELETE drain err: transportErr:%d, want 3", snap3.HTTPTransportErrors)
		}
	})

	t.Run("r2_virtual_host_and_conflicting_flags", func(t *testing.T) {
		if _, _, err := NewProviderMeteredBackend(ProviderOptions{
			Provider:        "r2",
			AccountID:       "acct123",
			Bucket:          "mybucket",
			AccessKeyID:     "AKIA",
			SecretAccessKey: "SECRET",
			UsePathStyle:    true,
			UseVirtualHost:  true,
		}); err == nil {
			t.Fatal("expected error when both UsePathStyle and UseVirtualHost are true")
		}

		_, mbPath, err := NewProviderMeteredBackend(ProviderOptions{
			Provider:        "r2",
			AccountID:       "acct123",
			Bucket:          "mybucket",
			AccessKeyID:     "AKIA",
			SecretAccessKey: "SECRET",
		})
		if err != nil {
			t.Fatalf("r2 default path-style: %v", err)
		}
		hbPath := mbPath.Unwrap().(*objstore.HTTPBackend)
		if !strings.Contains(hbPath.BaseURL, "/mybucket") {
			t.Fatalf("expected path-style R2 BaseURL containing /mybucket, got %q", hbPath.BaseURL)
		}

		_, mbVHost, err := NewProviderMeteredBackend(ProviderOptions{
			Provider:        "r2",
			AccountID:       "acct123",
			Bucket:          "mybucket",
			AccessKeyID:     "AKIA",
			SecretAccessKey: "SECRET",
			UseVirtualHost:  true,
		})
		if err != nil {
			t.Fatalf("r2 virtual-host: %v", err)
		}
		hbVHost := mbVHost.Unwrap().(*objstore.HTTPBackend)
		if !strings.HasPrefix(hbVHost.BaseURL, "https://mybucket.") {
			t.Fatalf("expected virtual-host R2 BaseURL starting with https://mybucket., got %q", hbVHost.BaseURL)
		}

		// EndpointURL override preserves path-style addressing when neither flag is set.
		_, mbOverridePath, err := NewProviderMeteredBackend(ProviderOptions{
			Provider:        "r2",
			Bucket:          "mybucket",
			EndpointURL:     "https://gateway.example.com",
			AccessKeyID:     "AKIA",
			SecretAccessKey: "SECRET",
		})
		if err != nil {
			t.Fatalf("r2 override default path-style: %v", err)
		}
		if got := mbOverridePath.Unwrap().(*objstore.HTTPBackend).BaseURL; got != "https://gateway.example.com/mybucket" {
			t.Fatalf("r2 override default BaseURL = %q, want %q", got, "https://gateway.example.com/mybucket")
		}

		// EndpointURL override honors explicit UseVirtualHost=true.
		_, mbOverrideVHost, err := NewProviderMeteredBackend(ProviderOptions{
			Provider:        "r2",
			Bucket:          "mybucket",
			EndpointURL:     "https://gateway.example.com",
			AccessKeyID:     "AKIA",
			SecretAccessKey: "SECRET",
			UseVirtualHost:  true,
		})
		if err != nil {
			t.Fatalf("r2 override virtual-host: %v", err)
		}
		if got := mbOverrideVHost.Unwrap().(*objstore.HTTPBackend).BaseURL; got != "https://mybucket.gateway.example.com" {
			t.Fatalf("r2 override virtual-host BaseURL = %q, want %q", got, "https://mybucket.gateway.example.com")
		}
	})
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type errReadCloser struct {
	prefix []byte
	sent   bool
	err    error
}

func (e *errReadCloser) Read(p []byte) (int, error) {
	if !e.sent && len(e.prefix) > 0 {
		n := copy(p, e.prefix)
		e.prefix = e.prefix[n:]
		e.sent = true
		return n, e.err
	}
	return 0, e.err
}

func (e *errReadCloser) Close() error { return nil }

type keyRewriteMeterStub struct {
	*objstore.MemoryBackend
	prefix string
}

func (w keyRewriteMeterStub) PutIfAbsent(ctx context.Context, key string, data []byte, contentType string) (string, error) {
	return w.MemoryBackend.PutIfAbsent(ctx, w.prefix+key, data, contentType)
}
func (w keyRewriteMeterStub) Stat(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	return w.MemoryBackend.Stat(ctx, w.prefix+key)
}
func (w keyRewriteMeterStub) Get(ctx context.Context, key string) ([]byte, error) {
	return w.MemoryBackend.Get(ctx, w.prefix+key)
}

func TestStageIncrementalSnapshot_MeteredMemoryRetrySameID(t *testing.T) {
	localDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(localDir, "index.db"), []byte("idx-metered-retry"), 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	wrapped, mb := WrapBackend(objstore.NewMemoryBackend(), Meta{Provider: "custom"})
	ctx := context.Background()
	opts := objstore.PublishOptions{SnapshotID: "snap-metered-retry", Concurrency: 1}
	m1, err := objstore.StageIncrementalSnapshot(ctx, nil, localDir, wrapped, "pfx", nil, opts)
	if err != nil {
		t.Fatalf("first StageIncrementalSnapshot: %v", err)
	}
	m2, err := objstore.StageIncrementalSnapshot(ctx, nil, localDir, wrapped, "pfx", nil, opts)
	if err != nil {
		t.Fatalf("retry StageIncrementalSnapshot: %v", err)
	}
	if m1.MetaSHA256 != m2.MetaSHA256 {
		t.Fatalf("MetaSHA256 mismatch: %s != %s", m1.MetaSHA256, m2.MetaSHA256)
	}
	if st := mb.Snapshot().Ops[OpGetWithETag]; st.Calls == 0 {
		t.Fatalf("expected metered OpGetWithETag call during retry verification, got %+v", st)
	}

	// Inventory-backed deduplication of an existing segment through
	// meter.WrapBackend must succeed and meter OpGetWithETag.
	segData := []byte("metered-inventory-dedup-segment")
	segSum := sha256.Sum256(segData)
	segSHA := hex.EncodeToString(segSum[:])
	idxData := []byte("idx-metered-retry")
	idxSum := sha256.Sum256(idxData)
	idxSHA := hex.EncodeToString(idxSum[:])
	vlogDir := filepath.Join(localDir, "value_vlog")
	if err := os.MkdirAll(vlogDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(filepath.Join(vlogDir, "value-l255-000001.log"), segData, 0o644); err != nil {
		t.Fatalf("WriteFile seg: %v", err)
	}
	mem2 := objstore.NewMemoryBackend()
	segKey := "pfx/objects/" + segSHA[:2] + "/" + segSHA + "/value-l255-000001.log"
	wantSegETag, err := mem2.PutIfAbsent(ctx, segKey, segData, "application/octet-stream")
	if err != nil {
		t.Fatalf("seed segment: %v", err)
	}
	wrapped2, mb2 := WrapBackend(mem2, Meta{Provider: "custom"})
	inv := &objstore.SnapshotInventory{
		SchemaVersion: objstore.SnapshotManifestSchemaVersion,
		Files: []objstore.SnapshotFile{
			{Path: "index.db", Bytes: int64(len(idxData)), SHA256: idxSHA},
			{Path: "value_vlog/value-l255-000001.log", Bytes: int64(len(segData)), SHA256: segSHA},
		},
	}
	mInv, err := objstore.StageIncrementalSnapshot(ctx, nil, localDir, wrapped2, "pfx", nil, objstore.PublishOptions{
		SnapshotID:  "snap-metered-inv",
		Inventory:   inv,
		Concurrency: 1,
	})
	if err != nil {
		t.Fatalf("StageIncrementalSnapshot(inventory): %v", err)
	}
	if len(mInv.RemoteSegments) != 1 || mInv.RemoteSegments[0].ETag != wantSegETag {
		t.Fatalf("RemoteSegments=%+v, want ETag %q", mInv.RemoteSegments, wantSegETag)
	}
	if st := mb2.Snapshot().Ops[OpGetWithETag]; st.Calls == 0 {
		t.Fatalf("expected metered OpGetWithETag during inventory dedup, got %+v", st)
	}

	// Custom key-rewriting wrapper inheriting GetWithETag must NOT be promoted
	// to RoutedGetWithETagBackend through WrapBackend.
	inner := objstore.NewMemoryBackend()
	kw := keyRewriteMeterStub{MemoryBackend: inner, prefix: "ns/"}
	kwWrapped, _ := WrapBackend(kw, Meta{Provider: "custom"})
	if _, _, err := kwWrapped.(objstore.RoutedGetWithETagBackend).GetWithETagRouted(ctx, "k"); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("GetWithETagRouted on unopted wrapper err=%v, want errors.ErrUnsupported", err)
	}
}

func TestStageIncrementalSnapshot_MeteredOver16MiBSigV4SHA256(t *testing.T) {
	const segSize = (16 << 20) + 4096
	segData := bytes.Repeat([]byte("M"), segSize)
	wantSum := sha256.Sum256(segData)
	wantSHA := hex.EncodeToString(wantSum[:])

	localDir := t.TempDir()
	vlogDir := filepath.Join(localDir, "value_vlog")
	if err := os.MkdirAll(vlogDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(filepath.Join(localDir, "index.db"), []byte("idx-16m"), 0o644); err != nil {
		t.Fatalf("WriteFile index.db: %v", err)
	}
	if err := os.WriteFile(filepath.Join(vlogDir, "value-l255-000001.log"), segData, 0o644); err != nil {
		t.Fatalf("WriteFile seg: %v", err)
	}

	var (
		mu         sync.Mutex
		sawSegPut  bool
		gotPayload string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodHead:
			w.WriteHeader(http.StatusNotFound)
		case http.MethodPut:
			payloadHash := r.Header.Get("X-Amz-Content-Sha256")
			if strings.Contains(r.URL.Path, "value-l255-000001.log") {
				if payloadHash == "UNSIGNED-PAYLOAD" {
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				body, err := io.ReadAll(r.Body)
				if err != nil {
					w.WriteHeader(http.StatusInternalServerError)
					return
				}
				sum := sha256.Sum256(body)
				if hex.EncodeToString(sum[:]) != payloadHash {
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				mu.Lock()
				sawSegPut = true
				gotPayload = payloadHash
				mu.Unlock()
			} else {
				_, _ = io.Copy(io.Discard, r.Body)
			}
			w.Header().Set("ETag", `"etag-ok"`)
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer srv.Close()

	wrapped, _, err := NewProviderMeteredBackend(ProviderOptions{
		Provider:        "custom",
		Bucket:          "b",
		Region:          "us-west-2",
		EndpointURL:     srv.URL,
		AccessKeyID:     "AKIA",
		SecretAccessKey: "SECRET",
		UsePathStyle:    true,
		HTTPClient:      srv.Client(),
	})
	if err != nil {
		t.Fatalf("NewProviderMeteredBackend: %v", err)
	}
	var nested objstore.Backend = wrapped
	for range 3 {
		nested, _ = WrapBackend(nested, Meta{})
	}
	if _, err := objstore.StageIncrementalSnapshot(context.Background(), nil, localDir, nested, "pfx", nil, objstore.PublishOptions{
		SnapshotID:  "snap-metered-16m",
		Concurrency: 1,
	}); err != nil {
		t.Fatalf("StageIncrementalSnapshot: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if !sawSegPut || gotPayload != wantSHA {
		t.Fatalf("sawSegPut=%v gotPayload=%q wantSHA=%q", sawSegPut, gotPayload, wantSHA)
	}
}

type vrOnlyRoutedGWE struct {
	inner *objstore.MemoryBackend
	calls int
}

func (b *vrOnlyRoutedGWE) Put(ctx context.Context, key string, data []byte, contentType string) error {
	return b.inner.Put(ctx, key, data, contentType)
}
func (b *vrOnlyRoutedGWE) Get(ctx context.Context, key string) ([]byte, error) {
	return b.inner.Get(ctx, key)
}
func (b *vrOnlyRoutedGWE) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	return b.inner.GetRange(ctx, key, offset, length)
}
func (b *vrOnlyRoutedGWE) GetRangeVerified(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return objstore.RangeResponse{}, errors.ErrUnsupported
}
func (b *vrOnlyRoutedGWE) Stat(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	return b.inner.Stat(ctx, key)
}
func (b *vrOnlyRoutedGWE) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	b.calls++
	return b.inner.GetWithETag(ctx, key)
}

type vrOnlyRoutedStreamGWE struct {
	inner *objstore.MemoryBackend
	calls int
}

func (b *vrOnlyRoutedStreamGWE) Put(ctx context.Context, key string, data []byte, contentType string) error {
	return b.inner.Put(ctx, key, data, contentType)
}
func (b *vrOnlyRoutedStreamGWE) Get(ctx context.Context, key string) ([]byte, error) {
	return b.inner.Get(ctx, key)
}
func (b *vrOnlyRoutedStreamGWE) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	return b.inner.GetRange(ctx, key, offset, length)
}
func (b *vrOnlyRoutedStreamGWE) GetRangeVerified(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return b.inner.GetRangeVerified(ctx, key, offset, length, expectedSize, expectedETag)
}
func (b *vrOnlyRoutedStreamGWE) Stat(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	return b.inner.Stat(ctx, key)
}
func (b *vrOnlyRoutedStreamGWE) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	b.calls++
	data, etag, err := b.inner.GetWithETag(ctx, key)
	if err != nil {
		return nil, "", err
	}
	return io.NopCloser(bytes.NewReader(data)), etag, nil
}

func TestMeteredHTTP_BoundedStreamVerify(t *testing.T) {
	segData := bytes.Repeat([]byte("S"), 64<<10)
	segSum := sha256.Sum256(segData)
	segSHA := hex.EncodeToString(segSum[:])
	idxData := []byte("idx-http-stream")
	idxSum := sha256.Sum256(idxData)
	idxSHA := hex.EncodeToString(idxSum[:])
	segKey := "pfx/objects/" + segSHA[:2] + "/" + segSHA + "/value-l255-000001.log"

	localDir := t.TempDir()
	vlogDir := filepath.Join(localDir, "value_vlog")
	if err := os.MkdirAll(vlogDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(filepath.Join(localDir, "index.db"), idxData, 0o644); err != nil {
		t.Fatalf("WriteFile index.db: %v", err)
	}
	if err := os.WriteFile(filepath.Join(vlogDir, "value-l255-000001.log"), segData, 0o644); err != nil {
		t.Fatalf("WriteFile seg: %v", err)
	}

	var (
		mu      sync.Mutex
		objects = map[string][]byte{segKey: segData}
		overGET bool
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimPrefix(r.URL.Path, "/")
		mu.Lock()
		b, ok := objects[key]
		isOver := overGET
		mu.Unlock()
		switch r.Method {
		case http.MethodHead:
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(b)))
			w.Header().Set("ETag", `"etag-seg"`)
			w.WriteHeader(http.StatusOK)
		case http.MethodPut:
			body, err := io.ReadAll(r.Body)
			if err != nil {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			mu.Lock()
			objects[key] = body
			mu.Unlock()
			w.Header().Set("ETag", `"etag-put"`)
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("ETag", `"etag-seg"`)
			if isOver && key == segKey {
				// Return an oversized body without Content-Length so bounded streaming caps reads at expectedSize+1.
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write(bytes.Repeat([]byte("X"), len(b)+32768))
				return
			}
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(b)))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(b)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer srv.Close()

	wrapped, mb := WrapBackend(objstore.NewHTTPBackend(srv.URL, srv.Client(), nil), Meta{Provider: "custom"})
	ctx := context.Background()
	inv := &objstore.SnapshotInventory{
		SchemaVersion: objstore.SnapshotManifestSchemaVersion,
		Files: []objstore.SnapshotFile{
			{Path: "index.db", Bytes: int64(len(idxData)), SHA256: idxSHA},
			{Path: "value_vlog/value-l255-000001.log", Bytes: int64(len(segData)), SHA256: segSHA},
		},
	}
	m, err := objstore.StageIncrementalSnapshot(ctx, nil, localDir, wrapped, "pfx", nil, objstore.PublishOptions{
		SnapshotID:  "snap-http-bounded",
		Inventory:   inv,
		Concurrency: 1,
	})
	if err != nil {
		t.Fatalf("StageIncrementalSnapshot: %v", err)
	}
	if len(m.RemoteSegments) != 1 || m.RemoteSegments[0].ETag != `"etag-seg"` {
		t.Fatalf(`RemoteSegments=%+v, want ETag "etag-seg"`, m.RemoteSegments)
	}
	st := mb.Snapshot().Ops[OpGetWithETag]
	if st.Calls != 1 || st.BytesOut != uint64(len(segData)) {
		t.Fatalf("OpGetWithETag = %+v, want Calls=1 BytesOut=%d", st, len(segData))
	}

	// Oversized streaming body must stop at expectedSize+1 and fail with ErrPreconditionFailed.
	mu.Lock()
	overGET = true
	mu.Unlock()
	if _, err := objstore.StageIncrementalSnapshot(ctx, nil, localDir, wrapped, "pfx", nil, objstore.PublishOptions{
		SnapshotID:  "snap-http-bounded-over",
		Inventory:   inv,
		Concurrency: 1,
	}); !errors.Is(err, objstore.ErrPreconditionFailed) {
		t.Fatalf("oversized StageIncrementalSnapshot err=%v, want ErrPreconditionFailed", err)
	}
	stOver := mb.Snapshot().Ops[OpGetWithETag]
	if delta := stOver.BytesOut - st.BytesOut; delta != uint64(len(segData)+1) {
		t.Fatalf("oversized streaming read metered %d bytes, want %d (expectedSize+1)", delta, len(segData)+1)
	}
}

func TestMeteredCustomVR_IndependentRoutedETagInterfaces(t *testing.T) {
	segData := []byte("independent-routed-etag-seg")
	segSum := sha256.Sum256(segData)
	segSHA := hex.EncodeToString(segSum[:])
	idxData := []byte("idx-independent")
	idxSum := sha256.Sum256(idxData)
	idxSHA := hex.EncodeToString(idxSum[:])
	segKey := "pfx/objects/" + segSHA[:2] + "/" + segSHA + "/value-l255-000001.log"

	localDir := t.TempDir()
	vlogDir := filepath.Join(localDir, "value_vlog")
	if err := os.MkdirAll(vlogDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(filepath.Join(localDir, "index.db"), idxData, 0o644); err != nil {
		t.Fatalf("WriteFile index.db: %v", err)
	}
	if err := os.WriteFile(filepath.Join(vlogDir, "value-l255-000001.log"), segData, 0o644); err != nil {
		t.Fatalf("WriteFile seg: %v", err)
	}
	inv := &objstore.SnapshotInventory{
		SchemaVersion: objstore.SnapshotManifestSchemaVersion,
		Files: []objstore.SnapshotFile{
			{Path: "index.db", Bytes: int64(len(idxData)), SHA256: idxSHA},
			{Path: "value_vlog/value-l255-000001.log", Bytes: int64(len(segData)), SHA256: segSHA},
		},
	}
	ctx := context.Background()

	// (a) Inner implements only RoutedGetWithETagBackend (no GetWithETagBackend
	// or streaming/range verifier): inventory-backed staging must reject
	// buffered-only verification with ErrUnsupported without calling
	// GetWithETagRouted, while meter still independently forwards
	// RoutedGetWithETagBackend for non-inventory callers.
	innerGWE := &vrOnlyRoutedGWE{inner: objstore.NewMemoryBackend()}
	wantETag, err := innerGWE.inner.PutIfAbsent(ctx, segKey, segData, "application/octet-stream")
	if err != nil {
		t.Fatalf("seed innerGWE: %v", err)
	}
	wGWE, mbGWE := WrapBackend(innerGWE, Meta{Provider: "custom"})
	if _, err := objstore.StageIncrementalSnapshot(ctx, nil, localDir, wGWE, "pfx", nil, objstore.PublishOptions{
		SnapshotID:  "snap-routed-gwe-only",
		Inventory:   inv,
		Concurrency: 1,
	}); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("StageIncrementalSnapshot(vrOnlyRoutedGWE) err=%v, want ErrUnsupported", err)
	}
	if innerGWE.calls != 0 {
		t.Fatalf("vrOnlyRoutedGWE buffered calls=%d during inventory verify, want 0", innerGWE.calls)
	}
	rgwe, ok := wGWE.(objstore.RoutedGetWithETagBackend)
	if !ok {
		t.Fatalf("wrapped vrOnlyRoutedGWE does not expose RoutedGetWithETagBackend")
	}
	gotData, gotETag, err := rgwe.GetWithETagRouted(ctx, segKey)
	if err != nil || !bytes.Equal(gotData, segData) || gotETag != wantETag {
		t.Fatalf("GetWithETagRouted got=(len=%d, %q, %v), want (len=%d, %q, nil)", len(gotData), gotETag, err, len(segData), wantETag)
	}
	if innerGWE.calls != 1 {
		t.Fatalf("vrOnlyRoutedGWE calls=%d, want 1", innerGWE.calls)
	}
	if st := mbGWE.Snapshot().Ops[OpGetWithETag]; st.Calls != 1 || st.BytesOut != uint64(len(segData)) {
		t.Fatalf("vrOnlyRoutedGWE OpGetWithETag=%+v, want Calls=1 BytesOut=%d", st, len(segData))
	}

	// (b) Inner implements only RoutedStreamGetWithETagBackend (no GetWithETagBackend).
	innerStream := &vrOnlyRoutedStreamGWE{inner: objstore.NewMemoryBackend()}
	wantStreamETag, err := innerStream.inner.PutIfAbsent(ctx, segKey, segData, "application/octet-stream")
	if err != nil {
		t.Fatalf("seed innerStream: %v", err)
	}
	wStream, mbStream := WrapBackend(innerStream, Meta{Provider: "custom"})
	mStream, err := objstore.StageIncrementalSnapshot(ctx, nil, localDir, wStream, "pfx", nil, objstore.PublishOptions{
		SnapshotID:  "snap-routed-stream-only",
		Inventory:   inv,
		Concurrency: 1,
	})
	if err != nil {
		t.Fatalf("StageIncrementalSnapshot(vrOnlyRoutedStreamGWE): %v", err)
	}
	if innerStream.calls != 1 || len(mStream.RemoteSegments) != 1 || mStream.RemoteSegments[0].ETag != wantStreamETag {
		t.Fatalf("vrOnlyRoutedStreamGWE calls=%d segs=%+v wantETag=%q", innerStream.calls, mStream.RemoteSegments, wantStreamETag)
	}
	if st := mbStream.Snapshot().Ops[OpGetWithETag]; st.Calls != 1 || st.BytesOut != uint64(len(segData)) {
		t.Fatalf("vrOnlyRoutedStreamGWE OpGetWithETag=%+v, want Calls=1 BytesOut=%d", st, len(segData))
	}
}

func TestMeteredFS_BoundedStreamVerify(t *testing.T) {
	// PRRT_kwDOWSOVKs7JrKea: metered *FSBackend streams verification via
	// FSBackend.OpenGetWithETag without buffering the full file in memory.
	segData := bytes.Repeat([]byte("F"), 64<<10)
	segSum := sha256.Sum256(segData)
	segSHA := hex.EncodeToString(segSum[:])
	idxData := []byte("idx-fs-stream")
	idxSum := sha256.Sum256(idxData)
	idxSHA := hex.EncodeToString(idxSum[:])
	segKey := "pfx/objects/" + segSHA[:2] + "/" + segSHA + "/value-l255-000001.log"

	localDir := t.TempDir()
	vlogDir := filepath.Join(localDir, "value_vlog")
	if err := os.MkdirAll(vlogDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(filepath.Join(localDir, "index.db"), idxData, 0o644); err != nil {
		t.Fatalf("WriteFile index.db: %v", err)
	}
	if err := os.WriteFile(filepath.Join(vlogDir, "value-l255-000001.log"), segData, 0o644); err != nil {
		t.Fatalf("WriteFile seg: %v", err)
	}

	fsb, err := objstore.NewFSBackend(t.TempDir())
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}
	ctx := context.Background()
	wantETag, err := fsb.PutIfAbsent(ctx, segKey, segData, "application/octet-stream")
	if err != nil {
		t.Fatalf("seed fsb: %v", err)
	}
	wrapped, mb := WrapBackend(fsb, Meta{Provider: "fs"})
	var fsStreamCalls atomic.Int64
	testOpenFSStreamHook = func() { fsStreamCalls.Add(1) }
	defer func() { testOpenFSStreamHook = nil }()
	inv := &objstore.SnapshotInventory{
		SchemaVersion: objstore.SnapshotManifestSchemaVersion,
		Files: []objstore.SnapshotFile{
			{Path: "index.db", Bytes: int64(len(idxData)), SHA256: idxSHA},
			{Path: "value_vlog/value-l255-000001.log", Bytes: int64(len(segData)), SHA256: segSHA},
		},
	}
	m, err := objstore.StageIncrementalSnapshot(ctx, nil, localDir, wrapped, "pfx", nil, objstore.PublishOptions{
		SnapshotID:  "snap-fs-bounded",
		Inventory:   inv,
		Concurrency: 1,
	})
	if err != nil {
		t.Fatalf("StageIncrementalSnapshot: %v", err)
	}
	if len(m.RemoteSegments) != 1 || m.RemoteSegments[0].ETag != wantETag {
		t.Fatalf("RemoteSegments=%+v, want ETag %q", m.RemoteSegments, wantETag)
	}
	if got := fsStreamCalls.Load(); got != 1 {
		t.Fatalf("expected FSBackend.OpenGetWithETag streaming path to execute once, got %d", got)
	}
	st := mb.Snapshot().Ops[OpGetWithETag]
	if st.Calls != 1 || st.BytesOut != uint64(len(segData)) {
		t.Fatalf("OpGetWithETag=%+v, want Calls=1 BytesOut=%d", st, len(segData))
	}
	if statSt := mb.Snapshot().Ops[OpStat]; statSt.Calls != 0 {
		t.Fatalf("expected 0 redundant OpStat calls for FS single-pass verify, got %+v", statSt)
	}

	// Verify OpenGetWithETagRouted returns a stream that reports ErrPreconditionFailed
	// on content mismatch without buffering past expectedSize.
	badData := bytes.Repeat([]byte("B"), len(segData))
	if err := fsb.Put(ctx, segKey, badData, "application/octet-stream"); err != nil {
		t.Fatalf("overwrite fsb: %v", err)
	}
	if _, err := objstore.StageIncrementalSnapshot(ctx, nil, localDir, wrapped, "pfx", nil, objstore.PublishOptions{
		SnapshotID:  "snap-fs-bounded-bad",
		Inventory:   inv,
		Concurrency: 1,
	}); !errors.Is(err, objstore.ErrPreconditionFailed) {
		t.Fatalf("mismatch StageIncrementalSnapshot err=%v, want ErrPreconditionFailed", err)
	}
	if got := fsStreamCalls.Load(); got != 2 {
		t.Fatalf("expected FSBackend single-pass verify path on mismatch verify, got %d calls", got)
	}

	// Oversized file must fail before reading a single byte (BytesOut delta == 0).
	beforeOver := mb.Snapshot().Ops[OpGetWithETag].BytesOut
	if err := fsb.Put(ctx, segKey, bytes.Repeat([]byte("X"), len(segData)+4096), "application/octet-stream"); err != nil {
		t.Fatalf("overwrite oversized fsb: %v", err)
	}
	if _, err := objstore.StageIncrementalSnapshot(ctx, nil, localDir, wrapped, "pfx", nil, objstore.PublishOptions{
		SnapshotID:  "snap-fs-bounded-over",
		Inventory:   inv,
		Concurrency: 1,
	}); !errors.Is(err, objstore.ErrPreconditionFailed) {
		t.Fatalf("oversized StageIncrementalSnapshot err=%v, want ErrPreconditionFailed", err)
	}
	if delta := mb.Snapshot().Ops[OpGetWithETag].BytesOut - beforeOver; delta != 0 {
		t.Fatalf("oversized FS verify read %d bytes, want 0", delta)
	}
}

type opaqueFailoverNonVR struct {
	*objstore.FailoverBackend
}

type nonVRMeterPrimary struct {
	inner *objstore.MemoryBackend
}

func (b *nonVRMeterPrimary) Put(ctx context.Context, key string, data []byte, contentType string) error {
	return b.inner.Put(ctx, key, data, contentType)
}
func (b *nonVRMeterPrimary) PutIfAbsent(ctx context.Context, key string, data []byte, contentType string) (string, error) {
	return b.inner.PutIfAbsent(ctx, key, data, contentType)
}
func (b *nonVRMeterPrimary) PutIfMatch(ctx context.Context, key string, data []byte, contentType, expectedETag string) (string, error) {
	return b.inner.PutIfMatch(ctx, key, data, contentType, expectedETag)
}
func (b *nonVRMeterPrimary) Get(ctx context.Context, key string) ([]byte, error) {
	return b.inner.Get(ctx, key)
}
func (b *nonVRMeterPrimary) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	return b.inner.GetRange(ctx, key, offset, length)
}
func (b *nonVRMeterPrimary) Stat(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	return b.inner.Stat(ctx, key)
}

func TestMeteredOpaqueEmbeddedFailoverNonVRPrimary(t *testing.T) {
	// PRRT_kwDOWSOVKs7JsVfF: meter.WrapBackend around an opaque wrapper
	// embedding *FailoverBackend over a non-VerifiedRangeBackend primary must
	// still detect PrimarySupportsVerifiedRange()==false and return ErrUnsupported.
	segData := []byte("metered-opaque-fb-non-vr")
	segSum := sha256.Sum256(segData)
	segSHA := hex.EncodeToString(segSum[:])
	idxData := []byte("idx-metered-opaque-fb")
	idxSum := sha256.Sum256(idxData)
	idxSHA := hex.EncodeToString(idxSum[:])
	localDir := t.TempDir()
	vlogDir := filepath.Join(localDir, "value_vlog")
	if err := os.MkdirAll(vlogDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(filepath.Join(localDir, "index.db"), idxData, 0o644); err != nil {
		t.Fatalf("WriteFile index.db: %v", err)
	}
	if err := os.WriteFile(filepath.Join(vlogDir, "value-l255-000001.log"), segData, 0o644); err != nil {
		t.Fatalf("WriteFile seg: %v", err)
	}
	fb, err := objstore.NewFailoverBackend(&nonVRMeterPrimary{inner: objstore.NewMemoryBackend()}, objstore.NewMemoryBackend(), objstore.FailoverOptions{})
	if err != nil {
		t.Fatalf("NewFailoverBackend: %v", err)
	}
	wrapped, _ := WrapBackend(opaqueFailoverNonVR{FailoverBackend: fb}, Meta{Provider: "custom"})
	inv := &objstore.SnapshotInventory{
		SchemaVersion: objstore.SnapshotManifestSchemaVersion,
		Files: []objstore.SnapshotFile{
			{Path: "index.db", Bytes: int64(len(idxData)), SHA256: idxSHA},
			{Path: "value_vlog/value-l255-000001.log", Bytes: int64(len(segData)), SHA256: segSHA},
		},
	}
	if _, err := objstore.StageIncrementalSnapshot(context.Background(), nil, localDir, wrapped, "pfx", nil, objstore.PublishOptions{
		SnapshotID:  "snap-metered-opaque-fb",
		Inventory:   inv,
		Concurrency: 1,
	}); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("StageIncrementalSnapshot err=%v, want errors.ErrUnsupported", err)
	}
}

type keyRewriteFSMeterWrapper struct {
	*objstore.FSBackend
	prefix string
}

func (w keyRewriteFSMeterWrapper) PutIfAbsent(ctx context.Context, key string, data []byte, contentType string) (string, error) {
	return w.FSBackend.PutIfAbsent(ctx, w.prefix+key, data, contentType)
}
func (w keyRewriteFSMeterWrapper) Stat(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	return w.FSBackend.Stat(ctx, w.prefix+key)
}
func (w keyRewriteFSMeterWrapper) Get(ctx context.Context, key string) ([]byte, error) {
	return w.FSBackend.Get(ctx, w.prefix+key)
}
func (w keyRewriteFSMeterWrapper) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.FSBackend.GetWithETag(ctx, w.prefix+key)
}
func (w keyRewriteFSMeterWrapper) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.FSBackend.OpenGetWithETag(ctx, w.prefix+key)
}

func TestMeteredKeyRewriteFSWrapper_DoesNotPromoteSinglePass(t *testing.T) {
	// PRRT_kwDOWSOVKs7JsdsL: meter.WrapBackend around a wrapper embedding
	// *FSBackend must NOT promote VerifyObjectSHA256 to bypass key translation.
	segData := []byte("metered-fs-key-rewrite-segment")
	segSum := sha256.Sum256(segData)
	segSHA := hex.EncodeToString(segSum[:])
	idxData := []byte("idx-metered-fs-key-rewrite")
	idxSum := sha256.Sum256(idxData)
	idxSHA := hex.EncodeToString(idxSum[:])
	segKey := "pfx/objects/" + segSHA[:2] + "/" + segSHA + "/value-l255-000001.log"

	localDir := t.TempDir()
	vlogDir := filepath.Join(localDir, "value_vlog")
	if err := os.MkdirAll(vlogDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(filepath.Join(localDir, "index.db"), idxData, 0o644); err != nil {
		t.Fatalf("WriteFile index.db: %v", err)
	}
	if err := os.WriteFile(filepath.Join(vlogDir, "value-l255-000001.log"), segData, 0o644); err != nil {
		t.Fatalf("WriteFile seg: %v", err)
	}
	fsb, err := objstore.NewFSBackend(t.TempDir())
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}
	ctx := context.Background()
	wantETag, err := fsb.PutIfAbsent(ctx, "ns/"+segKey, segData, "application/octet-stream")
	if err != nil {
		t.Fatalf("seed translated key: %v", err)
	}
	if err := fsb.Put(ctx, segKey, bytes.Repeat([]byte("X"), len(segData)), "application/octet-stream"); err != nil {
		t.Fatalf("seed decoy: %v", err)
	}
	wrapped, _ := WrapBackend(keyRewriteFSMeterWrapper{FSBackend: fsb, prefix: "ns/"}, Meta{Provider: "custom"})
	inv := &objstore.SnapshotInventory{
		SchemaVersion: objstore.SnapshotManifestSchemaVersion,
		Files: []objstore.SnapshotFile{
			{Path: "index.db", Bytes: int64(len(idxData)), SHA256: idxSHA},
			{Path: "value_vlog/value-l255-000001.log", Bytes: int64(len(segData)), SHA256: segSHA},
		},
	}
	m, err := objstore.StageIncrementalSnapshot(ctx, nil, localDir, wrapped, "pfx", nil, objstore.PublishOptions{
		SnapshotID:  "snap-metered-fs-key-rewrite",
		Inventory:   inv,
		Concurrency: 1,
	})
	if err != nil {
		t.Fatalf("StageIncrementalSnapshot: %v", err)
	}
	if len(m.RemoteSegments) != 1 || m.RemoteSegments[0].ETag != wantETag {
		t.Fatalf("RemoteSegments=%+v, want ETag %q", m.RemoteSegments, wantETag)
	}
}

func TestMeteredFS_OpenGetWithETag_ImmutableAfterSourceMutation(t *testing.T) {
	tmpDir := t.TempDir()
	t.Setenv("TMPDIR", tmpDir)
	fsb, err := objstore.NewFSBackend(t.TempDir())
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}
	ctx := context.Background()
	orig := []byte("metered-orig-immutable-bytes")
	mutated := []byte("metered-mutated-other--bytes")
	wantETag, err := fsb.PutIfAbsent(ctx, "seg.log", orig, "application/octet-stream")
	if err != nil {
		t.Fatalf("PutIfAbsent: %v", err)
	}
	wrapped, _ := WrapBackend(fsb, Meta{Provider: "fs"})
	rc, gotETag, err := wrapped.(objstore.RoutedStreamGetWithETagBackend).OpenGetWithETagRouted(ctx, "seg.log")
	if err != nil {
		t.Fatalf("OpenGetWithETagRouted: %v", err)
	}
	if gotETag != wantETag {
		_ = rc.Close()
		t.Fatalf("gotETag=%q, want %q", gotETag, wantETag)
	}
	if err := fsb.Put(ctx, "seg.log", mutated, "application/octet-stream"); err != nil {
		_ = rc.Close()
		t.Fatalf("overwrite source: %v", err)
	}
	got, err := io.ReadAll(rc)
	_ = rc.Close()
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if !bytes.Equal(got, orig) {
		t.Fatalf("got=%q, want original %q", got, orig)
	}
}

func TestMeteredHTTP_MetaZstdEncodingAllowedSegmentRejected(t *testing.T) {
	// PRRT_kwDOWSOVKs7JwrEr: metered *HTTPBackend also allows raw
	// Content-Encoding: zstd for meta.tar.zst retries while rejecting it on
	// range-backed segments.
	segData := []byte("metered-seg-reject-zstd")
	segSum := sha256.Sum256(segData)
	segSHA := hex.EncodeToString(segSum[:])
	idxData := []byte("metered-idx-meta-zstd")
	idxSum := sha256.Sum256(idxData)
	idxSHA := hex.EncodeToString(idxSum[:])
	segKey := "pfx/objects/" + segSHA[:2] + "/" + segSHA + "/value-l255-000001.log"

	localDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(localDir, "index.db"), idxData, 0o644); err != nil {
		t.Fatalf("WriteFile index.db: %v", err)
	}

	var (
		mu      sync.Mutex
		objects = make(map[string][]byte)
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimPrefix(r.URL.Path, "/")
		mu.Lock()
		defer mu.Unlock()
		switch r.Method {
		case http.MethodHead:
			b, ok := objects[key]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			sum := sha256.Sum256(b)
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(b)))
			w.Header().Set("ETag", `"`+hex.EncodeToString(sum[:])+`"`)
			w.WriteHeader(http.StatusOK)
		case http.MethodPut:
			if r.Header.Get("If-None-Match") == "*" {
				if _, exists := objects[key]; exists {
					w.WriteHeader(http.StatusPreconditionFailed)
					return
				}
			}
			b, err := io.ReadAll(r.Body)
			if err != nil {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			sum := sha256.Sum256(b)
			objects[key] = b
			w.Header().Set("ETag", `"`+hex.EncodeToString(sum[:])+`"`)
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			b, ok := objects[key]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			sum := sha256.Sum256(b)
			w.Header().Set("Content-Encoding", "zstd")
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(b)))
			w.Header().Set("ETag", `"`+hex.EncodeToString(sum[:])+`"`)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(b)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer srv.Close()

	wrapped, _ := WrapBackend(objstore.NewHTTPBackend(srv.URL, srv.Client(), nil), Meta{Provider: "custom"})
	ctx := context.Background()
	metaOpts := objstore.PublishOptions{SnapshotID: "snap-metered-meta-zstd", Concurrency: 1}
	m1, err := objstore.StageIncrementalSnapshot(ctx, nil, localDir, wrapped, "pfx", nil, metaOpts)
	if err != nil {
		t.Fatalf("first metered meta StageIncrementalSnapshot: %v", err)
	}
	m2, err := objstore.StageIncrementalSnapshot(ctx, nil, localDir, wrapped, "pfx", nil, metaOpts)
	if err != nil {
		t.Fatalf("retry metered meta StageIncrementalSnapshot (raw zstd): %v", err)
	}
	if m1.MetaSHA256 != m2.MetaSHA256 {
		t.Fatalf("MetaSHA256 mismatch: %s != %s", m1.MetaSHA256, m2.MetaSHA256)
	}

	vlogDir := filepath.Join(localDir, "value_vlog")
	if err := os.MkdirAll(vlogDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(filepath.Join(vlogDir, "value-l255-000001.log"), segData, 0o644); err != nil {
		t.Fatalf("WriteFile seg: %v", err)
	}
	objects[segKey] = segData
	inv := &objstore.SnapshotInventory{
		SchemaVersion: objstore.SnapshotManifestSchemaVersion,
		Files: []objstore.SnapshotFile{
			{Path: "index.db", Bytes: int64(len(idxData)), SHA256: idxSHA},
			{Path: "value_vlog/value-l255-000001.log", Bytes: int64(len(segData)), SHA256: segSHA},
		},
	}
	if _, err := objstore.StageIncrementalSnapshot(ctx, nil, localDir, wrapped, "pfx", nil, objstore.PublishOptions{
		SnapshotID:  "snap-metered-seg-zstd-reject",
		Inventory:   inv,
		Concurrency: 1,
	}); !errors.Is(err, objstore.ErrRemoteSnapshotStale) {
		t.Fatalf("metered StageIncrementalSnapshot(segment zstd) err=%v, want ErrRemoteSnapshotStale", err)
	}
}

type condNoStreamRoutedStub struct {
	inner *objstore.MemoryBackend
}

func (b *condNoStreamRoutedStub) Put(ctx context.Context, key string, data []byte, contentType string) error {
	return b.inner.Put(ctx, key, data, contentType)
}
func (b *condNoStreamRoutedStub) PutIfAbsent(ctx context.Context, key string, data []byte, contentType string) (string, error) {
	return b.inner.PutIfAbsent(ctx, key, data, contentType)
}
func (b *condNoStreamRoutedStub) PutIfMatch(ctx context.Context, key string, data []byte, contentType, expectedETag string) (string, error) {
	return b.inner.PutIfMatch(ctx, key, data, contentType, expectedETag)
}
func (b *condNoStreamRoutedStub) Get(ctx context.Context, key string) ([]byte, error) {
	return b.inner.Get(ctx, key)
}
func (b *condNoStreamRoutedStub) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	return b.inner.GetRange(ctx, key, offset, length)
}
func (b *condNoStreamRoutedStub) Stat(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	return b.inner.Stat(ctx, key)
}
func (b *condNoStreamRoutedStub) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return b.inner.GetWithETag(ctx, key)
}

func TestDoubleWrappedMeter_UnsupportedStreamDoesNotRecordError(t *testing.T) {
	// PRRT_kwDOWSOVKs7JrlUn: double-wrapped WrapBackend around a non-streaming
	// backend must NOT record ErrUnsupported from the inner OpenGetWithETagRouted
	// probe as a failed OpGetWithETag.
	localDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(localDir, "index.db"), []byte("idx-double-wrap"), 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	innerWrapped, innerMB := WrapBackend(&condNoStreamRoutedStub{inner: objstore.NewMemoryBackend()}, Meta{Provider: "custom"})
	outerWrapped, outerMB := WrapBackend(innerWrapped, Meta{Provider: "custom"})
	ctx := context.Background()
	opts := objstore.PublishOptions{SnapshotID: "snap-double-wrap", Concurrency: 1}
	if _, err := objstore.StageIncrementalSnapshot(ctx, nil, localDir, outerWrapped, "pfx", nil, opts); err != nil {
		t.Fatalf("first StageIncrementalSnapshot: %v", err)
	}
	if _, err := objstore.StageIncrementalSnapshot(ctx, nil, localDir, outerWrapped, "pfx", nil, opts); err != nil {
		t.Fatalf("retry StageIncrementalSnapshot: %v", err)
	}
	for _, tc := range []struct {
		name string
		st   OpStats
	}{
		{"inner", innerMB.Snapshot().Ops[OpGetWithETag]},
		{"outer", outerMB.Snapshot().Ops[OpGetWithETag]},
	} {
		if tc.st.Calls != 1 || tc.st.Errors != 0 {
			t.Fatalf("%s OpGetWithETag = %+v, want Calls=1 Errors=0", tc.name, tc.st)
		}
	}
}

func TestMeteredMemory_BoundedStreamVerify(t *testing.T) {
	// PRRT_kwDOWSOVKs7JrurU: metered *MemoryBackend streams verification via
	// MemoryBackend.OpenGetWithETag without cloning the stored byte slice.
	segData := bytes.Repeat([]byte("M"), 64<<10)
	segSum := sha256.Sum256(segData)
	segSHA := hex.EncodeToString(segSum[:])
	idxData := []byte("idx-mem-stream")
	idxSum := sha256.Sum256(idxData)
	idxSHA := hex.EncodeToString(idxSum[:])
	segKey := "pfx/objects/" + segSHA[:2] + "/" + segSHA + "/value-l255-000001.log"

	localDir := t.TempDir()
	vlogDir := filepath.Join(localDir, "value_vlog")
	if err := os.MkdirAll(vlogDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(filepath.Join(localDir, "index.db"), idxData, 0o644); err != nil {
		t.Fatalf("WriteFile index.db: %v", err)
	}
	if err := os.WriteFile(filepath.Join(vlogDir, "value-l255-000001.log"), segData, 0o644); err != nil {
		t.Fatalf("WriteFile seg: %v", err)
	}

	mem := objstore.NewMemoryBackend()
	ctx := context.Background()
	wantETag, err := mem.PutIfAbsent(ctx, segKey, segData, "application/octet-stream")
	if err != nil {
		t.Fatalf("seed mem: %v", err)
	}
	wrapped, mb := WrapBackend(mem, Meta{Provider: "mem"})
	inv := &objstore.SnapshotInventory{
		SchemaVersion: objstore.SnapshotManifestSchemaVersion,
		Files: []objstore.SnapshotFile{
			{Path: "index.db", Bytes: int64(len(idxData)), SHA256: idxSHA},
			{Path: "value_vlog/value-l255-000001.log", Bytes: int64(len(segData)), SHA256: segSHA},
		},
	}
	m, err := objstore.StageIncrementalSnapshot(ctx, nil, localDir, wrapped, "pfx", nil, objstore.PublishOptions{
		SnapshotID:  "snap-mem-bounded",
		Inventory:   inv,
		Concurrency: 1,
	})
	if err != nil {
		t.Fatalf("StageIncrementalSnapshot: %v", err)
	}
	if len(m.RemoteSegments) != 1 || m.RemoteSegments[0].ETag != wantETag {
		t.Fatalf("RemoteSegments=%+v, want ETag %q", m.RemoteSegments, wantETag)
	}
	st := mb.Snapshot().Ops[OpGetWithETag]
	if st.Calls != 1 || st.BytesOut != uint64(len(segData)) {
		t.Fatalf("OpGetWithETag=%+v, want Calls=1 BytesOut=%d", st, len(segData))
	}
}

func TestStageIncrementalSnapshot_MeteredHTTPFullGETOmitsETagUsesRoutedRange(t *testing.T) {
	// PRRT_kwDOWSOVKs7Jy-_5: metered *HTTPBackend must retry with bounded
	// verified ranges via RoutedVerifiedRangeBackend when full GET omits its
	// ETag, pinning the 206 strong ETag and metering OpGetRangeVerified.
	segData := []byte("metered-http-range-etag-fallback")
	sum := sha256.Sum256(segData)
	segSHA := hex.EncodeToString(sum[:])
	idxData := []byte("idx-metered-http-range-fb")
	idxSum := sha256.Sum256(idxData)
	idxSHA := hex.EncodeToString(idxSum[:])
	localDir := t.TempDir()
	vlogDir := filepath.Join(localDir, "value_vlog")
	if err := os.MkdirAll(vlogDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(filepath.Join(localDir, "index.db"), idxData, 0o644); err != nil {
		t.Fatalf("WriteFile index.db: %v", err)
	}
	if err := os.WriteFile(filepath.Join(vlogDir, "value-l255-000001.log"), segData, 0o644); err != nil {
		t.Fatalf("WriteFile seg: %v", err)
	}
	segKey := "/pfx/objects/" + segSHA[:2] + "/" + segSHA + "/value-l255-000001.log"
	var (
		mu         sync.Mutex
		objects    = map[string][]byte{segKey: segData}
		rangeCalls int
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		switch r.Method {
		case http.MethodHead:
			data, ok := objects[r.URL.Path]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(data)))
			w.Header().Set("ETag", `"head-must-not-be-used"`)
			w.WriteHeader(http.StatusOK)
		case http.MethodPut:
			body, _ := io.ReadAll(r.Body)
			objects[r.URL.Path] = body
			w.Header().Set("ETag", `"meta-ok"`)
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			data, ok := objects[r.URL.Path]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			if r.Header.Get("Range") != "" {
				rangeCalls++
				w.Header().Set("ETag", `"strong-metered"`)
				w.Header().Set("Content-Range", fmt.Sprintf("bytes 0-%d/%d", len(data)-1, len(data)))
				w.Header().Set("Content-Length", fmt.Sprintf("%d", len(data)))
				w.WriteHeader(http.StatusPartialContent)
				_, _ = w.Write(data)
				return
			}
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(data)))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(data)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer srv.Close()

	hb := objstore.NewHTTPBackend(srv.URL, srv.Client(), nil)
	wrapped, mb := WrapBackend(hb, Meta{Provider: "custom"})
	inv := &objstore.SnapshotInventory{
		SchemaVersion: objstore.SnapshotManifestSchemaVersion,
		Files: []objstore.SnapshotFile{
			{Path: "index.db", Bytes: int64(len(idxData)), SHA256: idxSHA},
			{Path: "value_vlog/value-l255-000001.log", Bytes: int64(len(segData)), SHA256: segSHA},
		},
	}
	m, err := objstore.StageIncrementalSnapshot(context.Background(), nil, localDir, wrapped, "pfx", nil, objstore.PublishOptions{
		SnapshotID:  "snap-metered-http-range-fb",
		Inventory:   inv,
		Concurrency: 1,
	})
	if err != nil {
		t.Fatalf("StageIncrementalSnapshot: %v", err)
	}
	if len(m.RemoteSegments) != 1 || m.RemoteSegments[0].ETag != `"strong-metered"` {
		t.Fatalf("RemoteSegments=%+v, want ETag \"strong-metered\"", m.RemoteSegments)
	}
	if rangeCalls != 1 {
		t.Fatalf("rangeCalls=%d, want 1", rangeCalls)
	}
	if got := mb.Snapshot().Ops[OpGetRangeVerified]; got.Calls != 1 || got.BytesOut != uint64(len(segData)) {
		t.Fatalf("OpGetRangeVerified=%+v, want Calls=1 BytesOut=%d", got, len(segData))
	}
}

func TestStageIncrementalSnapshot_MeteredFailoverNonVRPrimaryRejected(t *testing.T) {
	// Cross-file check: meter.WrapBackend over a *FailoverBackend whose primary
	// lacks VerifiedRangeBackend must still be rejected by inventory-backed
	// staging because capVerifiedRange.ForwardsVerifiedRange() reports true.
	segData := []byte("metered-fb-non-vr-segment")
	sum := sha256.Sum256(segData)
	segSHA := hex.EncodeToString(sum[:])
	idxData := []byte("idx-metered-fb-non-vr")
	idxSum := sha256.Sum256(idxData)
	idxSHA := hex.EncodeToString(idxSum[:])
	localDir := t.TempDir()
	vlogDir := filepath.Join(localDir, "value_vlog")
	if err := os.MkdirAll(vlogDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(filepath.Join(localDir, "index.db"), idxData, 0o644); err != nil {
		t.Fatalf("WriteFile index.db: %v", err)
	}
	if err := os.WriteFile(filepath.Join(vlogDir, "value-l255-000001.log"), segData, 0o644); err != nil {
		t.Fatalf("WriteFile seg: %v", err)
	}
	primary := &nonVRMeterPrimary{inner: objstore.NewMemoryBackend()}
	fb, err := objstore.NewFailoverBackend(primary, objstore.NewMemoryBackend(), objstore.FailoverOptions{})
	if err != nil {
		t.Fatalf("NewFailoverBackend: %v", err)
	}
	wrapped, _ := WrapBackend(fb, Meta{Provider: "custom"})
	inv := &objstore.SnapshotInventory{
		SchemaVersion: objstore.SnapshotManifestSchemaVersion,
		Files: []objstore.SnapshotFile{
			{Path: "index.db", Bytes: int64(len(idxData)), SHA256: idxSHA},
			{Path: "value_vlog/value-l255-000001.log", Bytes: int64(len(segData)), SHA256: segSHA},
		},
	}
	if _, err := objstore.StageIncrementalSnapshot(context.Background(), nil, localDir, wrapped, "pfx", nil, objstore.PublishOptions{
		SnapshotID:  "snap-metered-fb-nonvr",
		Inventory:   inv,
		Concurrency: 1,
	}); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("StageIncrementalSnapshot err=%v, want errors.ErrUnsupported", err)
	}
}

type selfVerifyingWeakFullMeterInner struct {
	inner      *objstore.MemoryBackend
	rangeCalls int
}

func (b *selfVerifyingWeakFullMeterInner) Put(ctx context.Context, key string, data []byte, contentType string) error {
	return b.inner.Put(ctx, key, data, contentType)
}
func (b *selfVerifyingWeakFullMeterInner) Get(ctx context.Context, key string) ([]byte, error) {
	return b.inner.Get(ctx, key)
}
func (b *selfVerifyingWeakFullMeterInner) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	return b.inner.GetRange(ctx, key, offset, length)
}
func (b *selfVerifyingWeakFullMeterInner) Stat(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	meta, err := b.inner.Stat(ctx, key)
	meta.ETag = ""
	return meta, err
}
func (b *selfVerifyingWeakFullMeterInner) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	data, _, err := b.inner.GetWithETag(ctx, key)
	return data, `W/"weak"`, err
}
func (b *selfVerifyingWeakFullMeterInner) SelfVerifiesRange() bool { return true }
func (b *selfVerifyingWeakFullMeterInner) GetRangeVerified(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	b.rangeCalls++
	rr, err := b.inner.GetRangeVerified(ctx, key, offset, length, expectedSize, expectedETag)
	if err == nil {
		rr.ETag = `"strong-metered-sv"`
	}
	return rr, err
}

func TestStageIncrementalSnapshot_MeteredSelfVerifyingWeakFullUsesRange(t *testing.T) {
	// PRRT_kwDOWSOVKs7J07Xq: meter.WrapBackend over a SelfVerifyingRangeBackend
	// whose routed full read returns a weak ETag must forward
	// getRangeVerifiedRouted to GetRangeVerified and match unmetered staging.
	ctx := context.Background()
	segData := []byte("metered-self-verifying-weak-full")
	sum := sha256.Sum256(segData)
	segSHA := hex.EncodeToString(sum[:])
	idxData := []byte("idx-metered-sv-weak")
	idxSum := sha256.Sum256(idxData)
	idxSHA := hex.EncodeToString(idxSum[:])
	localDir := t.TempDir()
	vlogDir := filepath.Join(localDir, "value_vlog")
	if err := os.MkdirAll(vlogDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(filepath.Join(localDir, "index.db"), idxData, 0o644); err != nil {
		t.Fatalf("WriteFile index.db: %v", err)
	}
	if err := os.WriteFile(filepath.Join(vlogDir, "value-l255-000001.log"), segData, 0o644); err != nil {
		t.Fatalf("WriteFile seg: %v", err)
	}
	inner := &selfVerifyingWeakFullMeterInner{inner: objstore.NewMemoryBackend()}
	segKey := "pfx/objects/" + segSHA[:2] + "/" + segSHA + "/value-l255-000001.log"
	if err := inner.Put(ctx, segKey, segData, ""); err != nil {
		t.Fatalf("seed seg: %v", err)
	}
	wrapped, mb := WrapBackend(inner, Meta{Provider: "custom"})
	inv := &objstore.SnapshotInventory{
		SchemaVersion: objstore.SnapshotManifestSchemaVersion,
		Files: []objstore.SnapshotFile{
			{Path: "index.db", Bytes: int64(len(idxData)), SHA256: idxSHA},
			{Path: "value_vlog/value-l255-000001.log", Bytes: int64(len(segData)), SHA256: segSHA},
		},
	}
	m, err := objstore.StageIncrementalSnapshot(ctx, nil, localDir, wrapped, "pfx", nil, objstore.PublishOptions{
		SnapshotID:  "snap-metered-sv-weak",
		Inventory:   inv,
		Concurrency: 1,
	})
	if err != nil {
		t.Fatalf("StageIncrementalSnapshot: %v", err)
	}
	if len(m.RemoteSegments) != 1 || m.RemoteSegments[0].ETag != `"strong-metered-sv"` || inner.rangeCalls != 1 {
		t.Fatalf("RemoteSegments=%+v rangeCalls=%d, want ETag \"strong-metered-sv\" and rangeCalls=1", m.RemoteSegments, inner.rangeCalls)
	}
	if got := mb.Snapshot().Ops[OpGetRangeVerified]; got.Calls != 1 || got.BytesOut != uint64(len(segData)) {
		t.Fatalf("OpGetRangeVerified=%+v, want Calls=1 BytesOut=%d", got, len(segData))
	}
}

type routedUnsupSVFallbackInner struct {
	selfVerifyingWeakFullMeterInner
}

func (b *routedUnsupSVFallbackInner) GetRangeVerifiedRouted(context.Context, string, int64, int64, int64, string) (objstore.RangeResponse, error) {
	return objstore.RangeResponse{}, errors.ErrUnsupported
}

func TestStageIncrementalSnapshot_MeteredRoutedRangeUnsupFallsBackToSV(t *testing.T) {
	// PRRT_kwDOWSOVKs7J2w3G: when GetRangeVerifiedRouted returns ErrUnsupported,
	// MeteredBackend.getRangeVerifiedRouted falls through to
	// SelfVerifyingRangeBackend.GetRangeVerified.
	ctx := context.Background()
	segData := []byte("metered-routed-unsup-sv-fallback")
	sum := sha256.Sum256(segData)
	segSHA := hex.EncodeToString(sum[:])
	idxData := []byte("idx-metered-routed-unsup-sv")
	idxSum := sha256.Sum256(idxData)
	idxSHA := hex.EncodeToString(idxSum[:])
	localDir := t.TempDir()
	vlogDir := filepath.Join(localDir, "value_vlog")
	if err := os.MkdirAll(vlogDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(filepath.Join(localDir, "index.db"), idxData, 0o644); err != nil {
		t.Fatalf("WriteFile index.db: %v", err)
	}
	if err := os.WriteFile(filepath.Join(vlogDir, "value-l255-000001.log"), segData, 0o644); err != nil {
		t.Fatalf("WriteFile seg: %v", err)
	}
	inner := &routedUnsupSVFallbackInner{
		selfVerifyingWeakFullMeterInner: selfVerifyingWeakFullMeterInner{inner: objstore.NewMemoryBackend()},
	}
	segKey := "pfx/objects/" + segSHA[:2] + "/" + segSHA + "/value-l255-000001.log"
	if err := inner.Put(ctx, segKey, segData, ""); err != nil {
		t.Fatalf("seed seg: %v", err)
	}
	wrapped, mb := WrapBackend(inner, Meta{Provider: "custom"})
	inv := &objstore.SnapshotInventory{
		SchemaVersion: objstore.SnapshotManifestSchemaVersion,
		Files: []objstore.SnapshotFile{
			{Path: "index.db", Bytes: int64(len(idxData)), SHA256: idxSHA},
			{Path: "value_vlog/value-l255-000001.log", Bytes: int64(len(segData)), SHA256: segSHA},
		},
	}
	m, err := objstore.StageIncrementalSnapshot(ctx, nil, localDir, wrapped, "pfx", nil, objstore.PublishOptions{
		SnapshotID:  "snap-metered-routed-unsup-sv",
		Inventory:   inv,
		Concurrency: 1,
	})
	if err != nil {
		t.Fatalf("StageIncrementalSnapshot: %v", err)
	}
	if len(m.RemoteSegments) != 1 || m.RemoteSegments[0].ETag != `"strong-metered-sv"` || inner.rangeCalls != 1 {
		t.Fatalf("RemoteSegments=%+v rangeCalls=%d, want ETag \"strong-metered-sv\" and rangeCalls=1", m.RemoteSegments, inner.rangeCalls)
	}
	if got := mb.Snapshot().Ops[OpGetRangeVerified]; got.Calls != 1 || got.BytesOut != uint64(len(segData)) {
		t.Fatalf("OpGetRangeVerified=%+v, want Calls=1 BytesOut=%d", got, len(segData))
	}
}

func TestStageIncrementalSnapshot_MeteredHTTPStaleHeadUsesStreamGET(t *testing.T) {
	// PRRT_kwDOWSOVKs7J3PSl: metered HTTP backend recovers when HEAD returns a
	// stale size while streaming GET serves the exact committed object.
	ctx := context.Background()
	segData := []byte("metered-http-stale-head-payload")
	segSum := sha256.Sum256(segData)
	segSHA := hex.EncodeToString(segSum[:])
	idxData := []byte("idx-metered-http-stale-head")
	idxSum := sha256.Sum256(idxData)
	idxSHA := hex.EncodeToString(idxSum[:])
	localDir := t.TempDir()
	vlogDir := filepath.Join(localDir, "value_vlog")
	if err := os.MkdirAll(vlogDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(filepath.Join(localDir, "index.db"), idxData, 0o644); err != nil {
		t.Fatalf("WriteFile index.db: %v", err)
	}
	if err := os.WriteFile(filepath.Join(vlogDir, "value-l255-000001.log"), segData, 0o644); err != nil {
		t.Fatalf("WriteFile seg: %v", err)
	}
	segKey := "pfx/objects/" + segSHA[:2] + "/" + segSHA + "/value-l255-000001.log"
	var headCalls atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPut:
			if strings.HasSuffix(r.URL.Path, segKey) && r.Header.Get("If-None-Match") == "*" {
				w.WriteHeader(http.StatusPreconditionFailed)
				return
			}
			w.Header().Set("ETag", `"put-ok"`)
			w.WriteHeader(http.StatusCreated)
		case http.MethodHead:
			if strings.HasSuffix(r.URL.Path, segKey) {
				n := headCalls.Add(1)
				if n == 1 {
					// Pre-upload existence check misses so PutIfAbsent runs and hits 412.
					w.WriteHeader(http.StatusNotFound)
					return
				}
				// Any HEAD during post-conflict verify returns a stale mismatched size.
				w.Header().Set("Content-Length", strconv.Itoa(len(segData)+123))
				w.Header().Set("ETag", `"stale-head"`)
				w.WriteHeader(http.StatusOK)
				return
			}
			w.WriteHeader(http.StatusNotFound)
		case http.MethodGet:
			if strings.HasSuffix(r.URL.Path, segKey) {
				w.Header().Set("Content-Length", strconv.Itoa(len(segData)))
				w.Header().Set("ETag", `"strong-stream-ok"`)
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write(segData)
				return
			}
			w.WriteHeader(http.StatusNotFound)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer srv.Close()

	hb := objstore.NewHTTPBackend(srv.URL, srv.Client(), nil)
	wrapped, _ := WrapBackend(hb, Meta{Provider: "custom"})
	inv := &objstore.SnapshotInventory{
		SchemaVersion: objstore.SnapshotManifestSchemaVersion,
		Files: []objstore.SnapshotFile{
			{Path: "index.db", Bytes: int64(len(idxData)), SHA256: idxSHA},
			{Path: "value_vlog/value-l255-000001.log", Bytes: int64(len(segData)), SHA256: segSHA},
		},
	}
	m, err := objstore.StageIncrementalSnapshot(ctx, nil, localDir, wrapped, "pfx", nil, objstore.PublishOptions{
		SnapshotID:  "snap-metered-stale-head",
		Inventory:   inv,
		Concurrency: 1,
	})
	if err != nil {
		t.Fatalf("StageIncrementalSnapshot: %v", err)
	}
	if len(m.RemoteSegments) != 1 || m.RemoteSegments[0].ETag != `"strong-stream-ok"` {
		t.Fatalf("RemoteSegments=%+v, want ETag \"strong-stream-ok\"", m.RemoteSegments)
	}
	if headCalls.Load() != 0 {
		t.Fatalf("expected metered HTTP single-pass GET verification with zero HEAD calls, got headCalls=%d", headCalls.Load())
	}
}

func TestPublishManifestConditional_MeteredFailoverHTTPMissingETagRecovers(t *testing.T) {
	// PRRT_kwDOWSOVKs7J4q7m: meter.WrapBackend(&FailoverBackend{Primary: hb})
	// passes resolved authBackend into recoverCommittedPointerETag so a primary
	// HTTP conditional PUT committing without an ETag recovers cleanly.
	ctx := context.Background()
	var mu sync.Mutex
	objs := map[string][]byte{}
	etags := map[string]string{}
	seq := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimPrefix(r.URL.Path, "/")
		switch r.Method {
		case http.MethodPut:
			body, err := io.ReadAll(r.Body)
			if err != nil {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			mu.Lock()
			defer mu.Unlock()
			if r.Header.Get("If-None-Match") == "*" {
				if _, exists := objs[key]; exists {
					w.WriteHeader(http.StatusPreconditionFailed)
					return
				}
			}
			if want := r.Header.Get("If-Match"); want != "" {
				if cur, exists := etags[key]; !exists || cur != want {
					w.WriteHeader(http.StatusPreconditionFailed)
					return
				}
			}
			seq++
			objs[key] = body
			etags[key] = fmt.Sprintf(`"strong-http-%d"`, seq)
			// Deliberately omit ETag on successful conditional PUT.
			w.WriteHeader(http.StatusCreated)
		case http.MethodGet:
			mu.Lock()
			data, exists := objs[key]
			etag := etags[key]
			mu.Unlock()
			if !exists {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Length", strconv.Itoa(len(data)))
			w.Header().Set("ETag", etag)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(data)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer srv.Close()

	hb := objstore.NewHTTPBackend(srv.URL, srv.Client(), nil)
	fb, err := objstore.NewFailoverBackend(hb, objstore.NewMemoryBackend(), objstore.FailoverOptions{})
	if err != nil {
		t.Fatalf("NewFailoverBackend: %v", err)
	}
	wrapped, _ := WrapBackend(fb, Meta{Provider: "custom"})
	cond, ok := wrapped.(objstore.ConditionalBackend)
	if !ok {
		t.Fatalf("wrapped metered failover does not implement ConditionalBackend")
	}
	sum1 := sha256.Sum256([]byte("mf-meta-1"))
	m1 := &objstore.SnapshotManifest{
		SchemaVersion: objstore.SnapshotManifestSchemaVersion,
		SnapshotID:    "snap-mf-http-1",
		MetaFile:      "snapshots/snap-mf-http-1/meta.tar.zst",
		MetaSHA256:    hex.EncodeToString(sum1[:]),
		MetaBytes:     int64(len("mf-meta-1")),
	}
	etag1, err := objstore.PublishManifestConditional(ctx, cond, "pfx", m1, "")
	if err != nil || etag1 == "" || strings.HasPrefix(etag1, "W/") {
		t.Fatalf("initial PublishManifestConditional got=(%q, %v), want strong ETag", etag1, err)
	}
	sum2 := sha256.Sum256([]byte("mf-meta-2"))
	m2 := &objstore.SnapshotManifest{
		SchemaVersion: objstore.SnapshotManifestSchemaVersion,
		SnapshotID:    "snap-mf-http-2",
		MetaFile:      "snapshots/snap-mf-http-2/meta.tar.zst",
		MetaSHA256:    hex.EncodeToString(sum2[:]),
		MetaBytes:     int64(len("mf-meta-2")),
	}
	etag2, err := objstore.PublishManifestConditional(ctx, cond, "pfx", m2, etag1)
	if err != nil || etag2 == "" || strings.HasPrefix(etag2, "W/") {
		t.Fatalf("fenced PublishManifestConditional got=(%q, %v), want strong ETag", etag2, err)
	}
}

type countGetBodyTransport struct {
	base      http.RoundTripper
	getBodies atomic.Int64
	getReads  atomic.Int64
	getBytes  atomic.Int64
}

func (t *countGetBodyTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := t.base.RoundTrip(req)
	if err != nil || req.Method != http.MethodGet || resp.Body == nil {
		return resp, err
	}
	t.getBodies.Add(1)
	resp.Body = &trackingCountBody{rc: resp.Body, reads: &t.getReads, bytes: &t.getBytes}
	return resp, nil
}

type trackingCountBody struct {
	rc    io.ReadCloser
	reads *atomic.Int64
	bytes *atomic.Int64
}

func (b *trackingCountBody) Read(p []byte) (int, error) {
	b.reads.Add(1)
	n, err := b.rc.Read(p)
	if n > 0 {
		b.bytes.Add(int64(n))
	}
	return n, err
}

func (b *trackingCountBody) Close() error { return b.rc.Close() }

func TestStageIncrementalSnapshot_MeteredHTTPContentLengthMismatchSkipsBodyRead(t *testing.T) {
	// PRRT_kwDOWSOVKs7J_IyD: metered *HTTPBackend rejects a Content-Length
	// mismatch from the GET headers without reading the response body, and
	// reports 0 body bytes read to the meter.
	ctx := context.Background()
	segData := []byte("metered-http-cl-mismatch")
	segSum := sha256.Sum256(segData)
	segSHA := hex.EncodeToString(segSum[:])
	idxData := []byte("idx-metered-http-cl-mismatch")
	idxSum := sha256.Sum256(idxData)
	idxSHA := hex.EncodeToString(idxSum[:])
	localDir := t.TempDir()
	vlogDir := filepath.Join(localDir, "value_vlog")
	if err := os.MkdirAll(vlogDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(filepath.Join(localDir, "index.db"), idxData, 0o644); err != nil {
		t.Fatalf("WriteFile index.db: %v", err)
	}
	if err := os.WriteFile(filepath.Join(vlogDir, "value-l255-000001.log"), segData, 0o644); err != nil {
		t.Fatalf("WriteFile seg: %v", err)
	}
	segKey := "pfx/objects/" + segSHA[:2] + "/" + segSHA + "/value-l255-000001.log"
	body := bytes.Repeat([]byte("X"), len(segData)+4096)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodHead:
			w.WriteHeader(http.StatusNotFound)
		case http.MethodPut:
			if strings.HasSuffix(r.URL.Path, segKey) && r.Header.Get("If-None-Match") == "*" {
				w.WriteHeader(http.StatusPreconditionFailed)
				return
			}
			w.Header().Set("ETag", `"put-ok"`)
			w.WriteHeader(http.StatusCreated)
		case http.MethodGet:
			if strings.HasSuffix(r.URL.Path, segKey) {
				w.Header().Set("Content-Length", strconv.Itoa(len(body)))
				w.Header().Set("ETag", `"wrong-size"`)
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write(body)
				return
			}
			w.WriteHeader(http.StatusNotFound)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer srv.Close()

	tr := &countGetBodyTransport{base: srv.Client().Transport}
	if tr.base == nil {
		tr.base = http.DefaultTransport
	}
	client := &http.Client{Transport: tr}
	hb := objstore.NewHTTPBackend(srv.URL, client, nil)
	wrapped, mb := WrapBackend(hb, Meta{Provider: "custom"})
	inv := &objstore.SnapshotInventory{
		SchemaVersion: objstore.SnapshotManifestSchemaVersion,
		Files: []objstore.SnapshotFile{
			{Path: "index.db", Bytes: int64(len(idxData)), SHA256: idxSHA},
			{Path: "value_vlog/value-l255-000001.log", Bytes: int64(len(segData)), SHA256: segSHA},
		},
	}
	_, err := objstore.StageIncrementalSnapshot(ctx, nil, localDir, wrapped, "pfx", nil, objstore.PublishOptions{
		SnapshotID:  "snap-metered-cl-mismatch",
		Inventory:   inv,
		Concurrency: 1,
	})
	if !errors.Is(err, objstore.ErrPreconditionFailed) {
		t.Fatalf("StageIncrementalSnapshot err=%v, want ErrPreconditionFailed", err)
	}
	if tr.getBodies.Load() != 1 || tr.getReads.Load() != 0 || tr.getBytes.Load() != 0 {
		t.Fatalf("GET body tracking bodies=%d reads=%d bytes=%d, want (1, 0, 0)", tr.getBodies.Load(), tr.getReads.Load(), tr.getBytes.Load())
	}
	if got := mb.Snapshot().Ops[OpGetWithETag]; got.Calls != 1 || got.BytesOut != 0 || got.Errors != 1 {
		t.Fatalf("OpGetWithETag=%+v, want Calls=1 BytesOut=0 Errors=1", got)
	}
}

func TestMeter_ConditionalPutMissingETagCountsUploadedBytes(t *testing.T) {
	// Cross-file meter.go:946/957/1256: PutIfAbsent, PutIfMatch, and
	// PutReaderIfAbsent count uploaded bytes when HTTP conditional PUT commits
	// without a strong ETag (ErrConditionalPutMissingETag), while still
	// preserving the error metric and counting 0 bytes on 412 rejections.
	ctx := context.Background()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPut {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		_, _ = io.Copy(io.Discard, r.Body)
		if strings.HasSuffix(r.URL.Path, "/reject") {
			w.WriteHeader(http.StatusPreconditionFailed)
			return
		}
		if strings.HasSuffix(r.URL.Path, "/weak") {
			w.Header().Set("ETag", `W/"weak"`)
		}
		w.WriteHeader(http.StatusCreated)
	}))
	defer srv.Close()

	hb := objstore.NewHTTPBackend(srv.URL, srv.Client(), nil)
	wrapped, mb := WrapBackend(hb, Meta{Provider: "custom"})
	cond := wrapped.(objstore.ConditionalBackend)
	csp := wrapped.(objstore.ConditionalStreamingPutBackend)

	p1 := []byte("put-if-absent-missing")
	p2 := []byte("put-if-match-weak")
	p3 := []byte("put-reader-if-absent-missing")
	pRej := []byte("rejected-412")

	if _, err := cond.PutIfAbsent(ctx, "a", p1, "application/octet-stream"); !errors.Is(err, objstore.ErrConditionalPutMissingETag) {
		t.Fatalf("PutIfAbsent err=%v, want ErrConditionalPutMissingETag", err)
	}
	if _, err := cond.PutIfAbsent(ctx, "reject", pRej, "application/octet-stream"); !errors.Is(err, objstore.ErrPreconditionFailed) {
		t.Fatalf("PutIfAbsent reject err=%v, want ErrPreconditionFailed", err)
	}
	if _, err := cond.PutIfMatch(ctx, "weak", p2, "application/octet-stream", `"prev"`); !errors.Is(err, objstore.ErrConditionalPutMissingETag) {
		t.Fatalf("PutIfMatch err=%v, want ErrConditionalPutMissingETag", err)
	}
	if _, err := cond.PutIfMatch(ctx, "reject", pRej, "application/octet-stream", `"prev"`); !errors.Is(err, objstore.ErrPreconditionFailed) {
		t.Fatalf("PutIfMatch reject err=%v, want ErrPreconditionFailed", err)
	}
	if _, err := csp.PutReaderIfAbsent(ctx, "c", bytes.NewReader(p3), int64(len(p3)), "application/octet-stream"); !errors.Is(err, objstore.ErrConditionalPutMissingETag) {
		t.Fatalf("PutReaderIfAbsent err=%v, want ErrConditionalPutMissingETag", err)
	}
	if _, err := csp.PutReaderIfAbsent(ctx, "reject", bytes.NewReader(pRej), int64(len(pRej)), "application/octet-stream"); !errors.Is(err, objstore.ErrPreconditionFailed) {
		t.Fatalf("PutReaderIfAbsent reject err=%v, want ErrPreconditionFailed", err)
	}

	snap := mb.Snapshot()
	if got := snap.Ops[OpPutIfAbsent]; got.Calls != 2 || got.Errors != 2 || got.BytesIn != uint64(len(p1)) {
		t.Fatalf("OpPutIfAbsent=%+v, want Calls=2 Errors=2 BytesIn=%d", got, len(p1))
	}
	if got := snap.Ops[OpPutIfMatch]; got.Calls != 2 || got.Errors != 2 || got.BytesIn != uint64(len(p2)) {
		t.Fatalf("OpPutIfMatch=%+v, want Calls=2 Errors=2 BytesIn=%d", got, len(p2))
	}
	if got := snap.Ops[OpPutReaderIfAbsent]; got.Calls != 2 || got.Errors != 2 || got.BytesIn != uint64(len(p3)) {
		t.Fatalf("OpPutReaderIfAbsent=%+v, want Calls=2 Errors=2 BytesIn=%d", got, len(p3))
	}
}

func TestStageIncrementalSnapshot_MeteredHTTPGet403Head404UploadsConditionally(t *testing.T) {
	// PRRT_kwDOWSOVKs7KAs8D: when metered HTTP GET returns 403 (non-404 request
	// error, not mismatch or cancellation), StageIncrementalSnapshot falls back
	// to HEAD; if HEAD returns 404, conditional PUT proceeds and succeeds.
	ctx := context.Background()
	segData := []byte("metered-http-get403-head404")
	segSum := sha256.Sum256(segData)
	segSHA := hex.EncodeToString(segSum[:])
	idxData := []byte("idx-metered-http-get403-head404")
	idxSum := sha256.Sum256(idxData)
	idxSHA := hex.EncodeToString(idxSum[:])
	localDir := t.TempDir()
	vlogDir := filepath.Join(localDir, "value_vlog")
	if err := os.MkdirAll(vlogDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(filepath.Join(localDir, "index.db"), idxData, 0o644); err != nil {
		t.Fatalf("WriteFile index.db: %v", err)
	}
	if err := os.WriteFile(filepath.Join(vlogDir, "value-l255-000001.log"), segData, 0o644); err != nil {
		t.Fatalf("WriteFile seg: %v", err)
	}
	segKey := "pfx/objects/" + segSHA[:2] + "/" + segSHA + "/value-l255-000001.log"
	var headCalls, putCalls atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodGet:
			if strings.HasSuffix(r.URL.Path, segKey) {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			w.WriteHeader(http.StatusNotFound)
		case http.MethodHead:
			if strings.HasSuffix(r.URL.Path, segKey) {
				headCalls.Add(1)
			}
			w.WriteHeader(http.StatusNotFound)
		case http.MethodPut:
			_, _ = io.Copy(io.Discard, r.Body)
			if strings.HasSuffix(r.URL.Path, segKey) {
				putCalls.Add(1)
				w.Header().Set("ETag", `"created-after-head404"`)
			} else {
				w.Header().Set("ETag", `"meta-created"`)
			}
			w.WriteHeader(http.StatusCreated)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer srv.Close()

	hb := objstore.NewHTTPBackend(srv.URL, srv.Client(), nil)
	wrapped, _ := WrapBackend(hb, Meta{Provider: "custom"})
	inv := &objstore.SnapshotInventory{
		SchemaVersion: objstore.SnapshotManifestSchemaVersion,
		Files: []objstore.SnapshotFile{
			{Path: "index.db", Bytes: int64(len(idxData)), SHA256: idxSHA},
			{Path: "value_vlog/value-l255-000001.log", Bytes: int64(len(segData)), SHA256: segSHA},
		},
	}
	m, err := objstore.StageIncrementalSnapshot(ctx, nil, localDir, wrapped, "pfx", nil, objstore.PublishOptions{
		SnapshotID:  "snap-get403-head404",
		Inventory:   inv,
		Concurrency: 1,
	})
	if err != nil {
		t.Fatalf("StageIncrementalSnapshot: %v", err)
	}
	if headCalls.Load() != 1 || putCalls.Load() != 1 {
		t.Fatalf("headCalls=%d putCalls=%d, want (1, 1)", headCalls.Load(), putCalls.Load())
	}
	if len(m.RemoteSegments) != 1 || m.RemoteSegments[0].ETag != `"created-after-head404"` {
		t.Fatalf("RemoteSegments=%+v, want ETag \"created-after-head404\"", m.RemoteSegments)
	}
}

func TestStageIncrementalSnapshot_MeteredMemoryBackendExistingEmptyObject(t *testing.T) {
	// PRRT_kwDOWSOVKs7KEvIW: verify metered *MemoryBackend also deduplicates
	// an existing zero-byte object cleanly via OpenGetWithETagRouted.
	ctx := context.Background()
	idxData := []byte("idx-empty-seg-metered-mem")
	idxSum := sha256.Sum256(idxData)
	idxSHA := hex.EncodeToString(idxSum[:])
	emptySum := sha256.Sum256(nil)
	emptySHA := hex.EncodeToString(emptySum[:])
	segKey := "pfx/objects/" + emptySHA[:2] + "/" + emptySHA + "/value-l255-000001.log"

	localDir := t.TempDir()
	vlogDir := filepath.Join(localDir, "value_vlog")
	if err := os.MkdirAll(vlogDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(filepath.Join(localDir, "index.db"), idxData, 0o644); err != nil {
		t.Fatalf("WriteFile index.db: %v", err)
	}
	if err := os.WriteFile(filepath.Join(vlogDir, "value-l255-000001.log"), nil, 0o644); err != nil {
		t.Fatalf("WriteFile empty seg: %v", err)
	}

	mem := objstore.NewMemoryBackend()
	wantETag, err := mem.PutIfAbsent(ctx, segKey, nil, "application/octet-stream")
	if err != nil {
		t.Fatalf("seed empty object: %v", err)
	}
	wrapped, _ := WrapBackend(mem, Meta{Provider: "custom"})
	inv := &objstore.SnapshotInventory{
		SchemaVersion: objstore.SnapshotManifestSchemaVersion,
		Files: []objstore.SnapshotFile{
			{Path: "index.db", Bytes: int64(len(idxData)), SHA256: idxSHA},
			{Path: "value_vlog/value-l255-000001.log", Bytes: 0, SHA256: emptySHA},
		},
	}
	m, err := objstore.StageIncrementalSnapshot(ctx, nil, localDir, wrapped, "pfx", nil, objstore.PublishOptions{
		SnapshotID:  "snap-empty-metered-mem",
		Inventory:   inv,
		Concurrency: 1,
	})
	if err != nil {
		t.Fatalf("StageIncrementalSnapshot: %v", err)
	}
	if len(m.RemoteSegments) != 1 || m.RemoteSegments[0].Bytes != 0 || m.RemoteSegments[0].ETag != wantETag {
		t.Fatalf("RemoteSegments=%+v, want 0-byte segment with ETag %q", m.RemoteSegments, wantETag)
	}
}

type countingGETBody struct {
	rc   io.ReadCloser
	read *atomic.Int64
}

func (c *countingGETBody) Read(p []byte) (int, error) {
	n, err := c.rc.Read(p)
	if n > 0 {
		c.read.Add(int64(n))
	}
	return n, err
}

func (c *countingGETBody) Close() error { return c.rc.Close() }

type countingGETTransport struct {
	base     http.RoundTripper
	getBytes atomic.Int64
}

func (t *countingGETTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := t.base.RoundTrip(req)
	if err != nil || req.Method != http.MethodGet || resp.StatusCode != http.StatusOK {
		return resp, err
	}
	if strings.HasSuffix(req.URL.Path, "/manifest.json") && !strings.Contains(req.URL.Path, "/snapshots/") {
		resp.Body = &countingGETBody{rc: resp.Body, read: &t.getBytes}
	}
	return resp, nil
}

func TestPublishManifestConditional_MeteredHTTPMissingETagUsesBoundedStream(t *testing.T) {
	ctx := context.Background()
	var (
		mu       sync.Mutex
		stored   = map[string][]byte{}
		oversize atomic.Bool
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimPrefix(r.URL.Path, "/")
		switch r.Method {
		case http.MethodPut:
			body, err := io.ReadAll(r.Body)
			if err != nil {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			mu.Lock()
			stored[key] = body
			mu.Unlock()
			// Commit 201 without ETag header to trigger pointer ETag recovery.
			w.WriteHeader(http.StatusCreated)
		case http.MethodGet:
			mu.Lock()
			raw, ok := stored[key]
			data := append([]byte(nil), raw...)
			mu.Unlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			if oversize.Load() && strings.HasSuffix(key, "/manifest.json") && !strings.Contains(key, "/snapshots/") {
				data = append(data, bytes.Repeat([]byte("x"), 1<<20)...)
			}
			w.Header().Set("ETag", `"recovered-strong"`)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(data)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer srv.Close()

	rt := &countingGETTransport{base: srv.Client().Transport}
	client := &http.Client{Transport: rt}
	hb := objstore.NewHTTPBackend(srv.URL, client, nil)
	wrapped, mb := WrapBackend(hb, Meta{Provider: "custom"})

	sum := sha256.Sum256([]byte("meta"))
	m := &objstore.SnapshotManifest{
		SchemaVersion: objstore.SnapshotManifestSchemaVersion,
		SnapshotID:    "snap-bounded-recover",
		CreatedAtUTC:  time.Now().UTC().Format(time.RFC3339),
		MetaFile:      "snapshots/snap-bounded-recover/meta.tar.zst",
		MetaSHA256:    hex.EncodeToString(sum[:]),
		MetaBytes:     int64(len("meta")),
	}
	cb := wrapped.(objstore.ConditionalBackend)
	gotETag, err := objstore.PublishManifestConditional(ctx, cb, "pfx", m, "")
	if err != nil {
		t.Fatalf("PublishManifestConditional exact match: %v", err)
	}
	if gotETag != `"recovered-strong"` {
		t.Fatalf("gotETag=%q, want \"recovered-strong\"", gotETag)
	}
	mu.Lock()
	exactLen := int64(len(stored["pfx/"+objstore.DefaultManifestFileName]))
	mu.Unlock()
	if got := rt.getBytes.Load(); got != exactLen {
		t.Fatalf("exact GET bytes read=%d, want %d", got, exactLen)
	}

	// Oversized GET response must stop at exactLen+1 bytes via OpenGetWithETagRouted
	// instead of buffering the full 1 MiB body via GetWithETagRouted.
	oversize.Store(true)
	rt.getBytes.Store(0)
	beforeOut := mb.Snapshot().Ops[OpGetWithETag].BytesOut
	if _, err := objstore.PublishManifestConditional(ctx, cb, "pfx2", m, ""); err == nil {
		t.Fatalf("expected oversized recovery response to fail")
	}
	if got := rt.getBytes.Load(); got > exactLen+1 {
		t.Fatalf("oversized GET read %d bytes, want <= %d (bounded stream)", got, exactLen+1)
	}
	if delta := mb.Snapshot().Ops[OpGetWithETag].BytesOut - beforeOut; delta > uint64(exactLen+1) {
		t.Fatalf("metered BytesOut delta=%d, want <= %d", delta, exactLen+1)
	}
}

type casOnlyNoGWEBackend struct {
	*minimalStubBackend
}

func (b *casOnlyNoGWEBackend) Delete(_ context.Context, key string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.data, key)
	return nil
}

func (b *casOnlyNoGWEBackend) List(_ context.Context, prefix, _ string, _ int) (objstore.ListPage, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	var objs []objstore.ObjectEntry
	for k, v := range b.data {
		if strings.HasPrefix(k, prefix) {
			objs = append(objs, objstore.ObjectEntry{Key: k, Size: int64(len(v))})
		}
	}
	return objstore.ListPage{Objects: objs}, nil
}

func (b *casOnlyNoGWEBackend) PutIfAbsent(ctx context.Context, key string, data []byte, contentType string) (string, error) {
	if err := b.Put(ctx, key, data, contentType); err != nil {
		return "", err
	}
	return `"etag-1"`, nil
}

func (b *casOnlyNoGWEBackend) PutIfMatch(ctx context.Context, key string, data []byte, contentType, _ string) (string, error) {
	if err := b.Put(ctx, key, data, contentType); err != nil {
		return "", err
	}
	return `"etag-2"`, nil
}

func TestGarbageCollectRemote_MeteredCASOnlyAllowUnfenced(t *testing.T) {
	ctx := context.Background()
	raw := &casOnlyNoGWEBackend{minimalStubBackend: &minimalStubBackend{data: map[string][]byte{}}}
	sum := sha256.Sum256([]byte("live-meta"))
	live := &objstore.SnapshotManifest{
		SchemaVersion: objstore.SnapshotManifestSchemaVersion,
		SnapshotID:    "snap-live",
		CreatedAtUTC:  time.Now().UTC().Format(time.RFC3339),
		MetaFile:      "snapshots/snap-live/meta.tar.zst",
		MetaSHA256:    hex.EncodeToString(sum[:]),
		MetaBytes:     int64(len("live-meta")),
	}
	liveJSON, err := json.Marshal(live)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	raw.data["pfx/"+objstore.DefaultManifestFileName] = liveJSON

	wrapped, _ := WrapBackend(raw, Meta{Provider: "custom"})
	if _, err := objstore.GarbageCollectRemote(ctx, wrapped, "pfx", objstore.GCOptions{
		DryRun:        false,
		AllowUnfenced: false,
	}); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("AllowUnfenced=false err=%v, want ErrUnsupported", err)
	}
	if _, err := objstore.GarbageCollectRemote(ctx, wrapped, "pfx", objstore.GCOptions{
		DryRun:        false,
		AllowUnfenced: true,
	}); err != nil {
		t.Fatalf("AllowUnfenced=true err=%v, want nil", err)
	}
}

type routedOnlyCSPBackend struct {
	mu               sync.Mutex
	data             map[string][]byte
	routedStreamHits atomic.Int64
	putIfAbsentHits  atomic.Int64
}

func (b *routedOnlyCSPBackend) Put(_ context.Context, key string, data []byte, _ string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.data[key] = append([]byte(nil), data...)
	return nil
}

func (b *routedOnlyCSPBackend) Get(_ context.Context, key string) ([]byte, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	v, ok := b.data[key]
	if !ok {
		return nil, objstore.ErrNotFound
	}
	return append([]byte(nil), v...), nil
}

func (b *routedOnlyCSPBackend) GetRange(_ context.Context, key string, offset, length int64) ([]byte, error) {
	v, err := b.Get(context.Background(), key)
	if err != nil {
		return nil, err
	}
	return append([]byte(nil), v[offset:offset+length]...), nil
}

func (b *routedOnlyCSPBackend) Stat(_ context.Context, key string) (objstore.ObjectMeta, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	v, ok := b.data[key]
	if !ok {
		return objstore.ObjectMeta{}, objstore.ErrNotFound
	}
	sum := sha256.Sum256(v)
	return objstore.ObjectMeta{Size: int64(len(v)), ETag: `"` + hex.EncodeToString(sum[:]) + `"`}, nil
}

func (b *routedOnlyCSPBackend) PutIfAbsent(_ context.Context, key string, data []byte, _ string) (string, error) {
	b.putIfAbsentHits.Add(1)
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, exists := b.data[key]; exists {
		return "", objstore.ErrPreconditionFailed
	}
	b.data[key] = append([]byte(nil), data...)
	sum := sha256.Sum256(data)
	return `"` + hex.EncodeToString(sum[:]) + `"`, nil
}

func (b *routedOnlyCSPBackend) PutIfMatch(_ context.Context, key string, data []byte, _, expectedETag string) (string, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	cur, exists := b.data[key]
	if !exists {
		return "", objstore.ErrPreconditionFailed
	}
	curSum := sha256.Sum256(cur)
	if `"`+hex.EncodeToString(curSum[:])+`"` != expectedETag {
		return "", objstore.ErrPreconditionFailed
	}
	b.data[key] = append([]byte(nil), data...)
	sum := sha256.Sum256(data)
	return `"` + hex.EncodeToString(sum[:]) + `"`, nil
}

func (b *routedOnlyCSPBackend) PutReaderIfAbsentRouted(_ context.Context, key string, r io.Reader, _ int64, _ string) (string, error) {
	b.routedStreamHits.Add(1)
	raw, err := io.ReadAll(r)
	if err != nil {
		return "", err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, exists := b.data[key]; exists {
		return "", objstore.ErrPreconditionFailed
	}
	b.data[key] = raw
	sum := sha256.Sum256(raw)
	return `"` + hex.EncodeToString(sum[:]) + `"`, nil
}

func TestStageIncrementalSnapshot_MeteredRoutedOnlyConditionalStreamingPut(t *testing.T) {
	ctx := context.Background()
	raw := &routedOnlyCSPBackend{data: map[string][]byte{}}
	wrapped, mb := WrapBackend(raw, Meta{Provider: "custom"})

	segData := []byte("routed-only-conditional-streaming-put-payload")
	localDir := t.TempDir()
	vlogDir := filepath.Join(localDir, "value_vlog")
	if err := os.MkdirAll(vlogDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(filepath.Join(localDir, "index.db"), []byte("idx-rcsp"), 0o644); err != nil {
		t.Fatalf("WriteFile index.db: %v", err)
	}
	if err := os.WriteFile(filepath.Join(vlogDir, "value-l255-000001.log"), segData, 0o644); err != nil {
		t.Fatalf("WriteFile seg: %v", err)
	}

	m, err := objstore.StageIncrementalSnapshot(ctx, nil, localDir, wrapped, "pfx", nil, objstore.PublishOptions{
		SnapshotID:  "snap-rcsp",
		Concurrency: 1,
	})
	if err != nil {
		t.Fatalf("StageIncrementalSnapshot: %v", err)
	}
	if len(m.RemoteSegments) != 1 || m.RemoteSegments[0].Bytes != int64(len(segData)) {
		t.Fatalf("unexpected RemoteSegments=%+v", m.RemoteSegments)
	}
	if raw.routedStreamHits.Load() != 1 {
		t.Fatalf("routedStreamHits=%d, want 1", raw.routedStreamHits.Load())
	}
	st := mb.Snapshot().Ops[OpPutReaderIfAbsent]
	if st.Calls != 1 || st.BytesIn != uint64(len(segData)) || st.Errors != 0 {
		t.Fatalf("OpPutReaderIfAbsent=%+v, want Calls=1 BytesIn=%d Errors=0", st, len(segData))
	}
}

type routedOnlyVRStageBackend struct {
	mu           sync.Mutex
	data         map[string][]byte
	statETag     string
	rangeETag    string
	putETag      string
	routedVRCnt  atomic.Int64
	allowMissing bool
}

func (b *routedOnlyVRStageBackend) Put(_ context.Context, key string, data []byte, _ string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.data[key] = append([]byte(nil), data...)
	return nil
}

func (b *routedOnlyVRStageBackend) Get(_ context.Context, key string) ([]byte, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	v, ok := b.data[key]
	if !ok {
		return nil, objstore.ErrNotFound
	}
	return append([]byte(nil), v...), nil
}

func (b *routedOnlyVRStageBackend) GetRange(_ context.Context, key string, offset, length int64) ([]byte, error) {
	v, err := b.Get(context.Background(), key)
	if err != nil {
		return nil, err
	}
	return append([]byte(nil), v[offset:offset+length]...), nil
}

func (b *routedOnlyVRStageBackend) Stat(_ context.Context, key string) (objstore.ObjectMeta, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	v, ok := b.data[key]
	if !ok {
		return objstore.ObjectMeta{}, objstore.ErrNotFound
	}
	return objstore.ObjectMeta{Size: int64(len(v)), ETag: b.statETag}, nil
}

func (b *routedOnlyVRStageBackend) PutIfAbsent(_ context.Context, key string, data []byte, _ string) (string, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, exists := b.data[key]; exists {
		return "", objstore.ErrPreconditionFailed
	}
	b.data[key] = append([]byte(nil), data...)
	if b.allowMissing {
		return "", objstore.ErrConditionalPutMissingETag
	}
	return b.putETag, nil
}

func (b *routedOnlyVRStageBackend) PutIfMatch(context.Context, string, []byte, string, string) (string, error) {
	return "", errors.ErrUnsupported
}

func (b *routedOnlyVRStageBackend) GetRangeVerifiedRouted(_ context.Context, key string, offset, length, expectedSize int64, _ string) (objstore.RangeResponse, error) {
	b.routedVRCnt.Add(1)
	b.mu.Lock()
	defer b.mu.Unlock()
	v, ok := b.data[key]
	if !ok {
		return objstore.RangeResponse{}, objstore.ErrNotFound
	}
	return objstore.RangeResponse{
		Data:      append([]byte(nil), v[offset:offset+length]...),
		TotalSize: expectedSize,
		ETag:      b.rangeETag,
	}, nil
}

func (b *routedOnlyVRStageBackend) GetWithETagRouted(_ context.Context, key string) ([]byte, string, error) {
	v, err := b.Get(context.Background(), key)
	if err != nil {
		return nil, "", err
	}
	return v, b.rangeETag, nil
}

type plainNoVRStageBackend struct {
	mu   sync.Mutex
	data map[string][]byte
}

func (b *plainNoVRStageBackend) Put(_ context.Context, key string, data []byte, _ string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.data[key] = append([]byte(nil), data...)
	return nil
}
func (b *plainNoVRStageBackend) Get(_ context.Context, key string) ([]byte, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	v, ok := b.data[key]
	if !ok {
		return nil, objstore.ErrNotFound
	}
	return append([]byte(nil), v...), nil
}
func (b *plainNoVRStageBackend) GetRange(_ context.Context, key string, offset, length int64) ([]byte, error) {
	v, err := b.Get(context.Background(), key)
	if err != nil {
		return nil, err
	}
	if offset < 0 || length <= 0 || offset >= int64(len(v)) {
		return nil, objstore.ErrRemoteSnapshotStale
	}
	end := min(offset+length, int64(len(v)))
	return append([]byte(nil), v[offset:end]...), nil
}
func (b *plainNoVRStageBackend) Stat(_ context.Context, key string) (objstore.ObjectMeta, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	v, ok := b.data[key]
	if !ok {
		return objstore.ObjectMeta{}, objstore.ErrNotFound
	}
	return objstore.ObjectMeta{Size: int64(len(v))}, nil
}
func (b *plainNoVRStageBackend) PutIfAbsent(_ context.Context, key string, data []byte, _ string) (string, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, exists := b.data[key]; exists {
		return "", objstore.ErrPreconditionFailed
	}
	b.data[key] = append([]byte(nil), data...)
	return "", objstore.ErrConditionalPutMissingETag
}
func (b *plainNoVRStageBackend) PutIfMatch(context.Context, string, []byte, string, string) (string, error) {
	return "", errors.ErrUnsupported
}
func (b *plainNoVRStageBackend) OpenGetWithETagRouted(_ context.Context, key string) (io.ReadCloser, string, error) {
	v, err := b.Get(context.Background(), key)
	if err != nil {
		return nil, "", err
	}
	return io.NopCloser(bytes.NewReader(v)), "", nil
}

func TestStageIncrementalSnapshot_RoutedOnlyVerifiedRangePinsETag(t *testing.T) {
	ctx := context.Background()
	idxData := []byte("idx-rvr-pin")
	idxSum := sha256.Sum256(idxData)
	idxSHA := hex.EncodeToString(idxSum[:])
	segData := []byte("routed-only-vr-pin-etag-segment")
	segSum := sha256.Sum256(segData)
	segSHA := hex.EncodeToString(segSum[:])
	segKey := "pfx/objects/" + segSHA[:2] + "/" + segSHA + "/value-l255-000001.log"

	localDir := t.TempDir()
	vlogDir := filepath.Join(localDir, "value_vlog")
	if err := os.MkdirAll(vlogDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(filepath.Join(localDir, "index.db"), idxData, 0o644); err != nil {
		t.Fatalf("WriteFile index.db: %v", err)
	}
	if err := os.WriteFile(filepath.Join(vlogDir, "value-l255-000001.log"), segData, 0o644); err != nil {
		t.Fatalf("WriteFile seg: %v", err)
	}
	inv := &objstore.SnapshotInventory{
		SchemaVersion: objstore.SnapshotManifestSchemaVersion,
		Files: []objstore.SnapshotFile{
			{Path: "index.db", Bytes: int64(len(idxData)), SHA256: idxSHA},
			{Path: "value_vlog/value-l255-000001.log", Bytes: int64(len(segData)), SHA256: segSHA},
		},
	}

	t.Run("direct_routed_only_pins_strong_etag", func(t *testing.T) {
		raw := &routedOnlyVRStageBackend{
			data:         map[string][]byte{segKey: segData},
			statETag:     `W/"weak-stat"`,
			rangeETag:    `"strong-from-range"`,
			allowMissing: true,
		}
		m, err := objstore.StageIncrementalSnapshot(ctx, nil, localDir, raw, "pfx", nil, objstore.PublishOptions{
			SnapshotID:  "snap-rvr-direct",
			Inventory:   inv,
			Concurrency: 1,
		})
		if err != nil {
			t.Fatalf("StageIncrementalSnapshot: %v", err)
		}
		if len(m.RemoteSegments) != 1 || m.RemoteSegments[0].ETag != `"strong-from-range"` {
			t.Fatalf("RemoteSegments=%+v, want ETag \"strong-from-range\"", m.RemoteSegments)
		}
		if raw.routedVRCnt.Load() == 0 {
			t.Fatalf("expected GetRangeVerifiedRouted to be invoked")
		}
	})

	t.Run("metered_routed_only_rejects_weak_etag", func(t *testing.T) {
		raw := &routedOnlyVRStageBackend{
			data:         map[string][]byte{segKey: segData},
			statETag:     `W/"weak-stat"`,
			rangeETag:    `W/"still-weak"`,
			allowMissing: true,
		}
		wrapped, _ := WrapBackend(raw, Meta{Provider: "custom"})
		if _, err := objstore.StageIncrementalSnapshot(ctx, nil, localDir, wrapped, "pfx", nil, objstore.PublishOptions{
			SnapshotID:  "snap-rvr-metered-weak",
			Inventory:   inv,
			Concurrency: 1,
		}); err == nil {
			t.Fatalf("expected weak ETag to be rejected on metered routed-only VR backend")
		}
	})

	t.Run("metered_no_vr_allows_missing_etag", func(t *testing.T) {
		raw := &plainNoVRStageBackend{data: map[string][]byte{}}
		wrapped, _ := WrapBackend(raw, Meta{Provider: "custom"})
		m, err := objstore.StageIncrementalSnapshot(ctx, nil, localDir, wrapped, "pfx", nil, objstore.PublishOptions{
			SnapshotID:  "snap-novr-metered",
			Inventory:   inv,
			Concurrency: 1,
		})
		if err != nil {
			t.Fatalf("StageIncrementalSnapshot on metered non-VR backend: %v", err)
		}
		if len(m.RemoteSegments) != 1 || m.RemoteSegments[0].ETag != "" {
			t.Fatalf("RemoteSegments=%+v, want empty ETag allowed", m.RemoteSegments)
		}
	})
}

type statETagPlainBackend struct {
	*plainNoVRStageBackend
	etag          string
	getRangeCalls atomic.Int64
}

func (b *statETagPlainBackend) Stat(_ context.Context, key string) (objstore.ObjectMeta, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	v, ok := b.data[key]
	if !ok {
		return objstore.ObjectMeta{}, objstore.ErrNotFound
	}
	return objstore.ObjectMeta{Size: int64(len(v)), ETag: b.etag}, nil
}

func (b *statETagPlainBackend) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	b.getRangeCalls.Add(1)
	return b.plainNoVRStageBackend.GetRange(ctx, key, offset, length)
}

func TestCachedRangeReaderAt_BaseOnlyFailoverDirectAndMetered(t *testing.T) {
	ctx := context.Background()
	data := []byte("base-only-failover-cached-reader-data")
	sum := sha256.Sum256(data)
	sha := hex.EncodeToString(sum[:])

	primary := &statETagPlainBackend{plainNoVRStageBackend: &plainNoVRStageBackend{data: map[string][]byte{"seg.log": data}}, etag: `"manifest-etag"`}
	mirror := &statETagPlainBackend{plainNoVRStageBackend: &plainNoVRStageBackend{data: map[string][]byte{"seg.log": data}}, etag: `"manifest-etag"`}
	fb, err := objstore.NewFailoverBackend(primary, mirror, objstore.FailoverOptions{})
	if err != nil {
		t.Fatalf("NewFailoverBackend: %v", err)
	}
	// Direct GetRangeVerified on a base-only FailoverBackend remains fail-closed.
	if _, err := fb.GetRangeVerified(ctx, "seg.log", 0, int64(len(data)), int64(len(data)), `"manifest-etag"`); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("direct GetRangeVerified err=%v, want ErrUnsupported", err)
	}

	wrapped, mb := WrapBackend(fb, Meta{Provider: "custom"})
	for _, tc := range []struct {
		name string
		b    objstore.Backend
	}{
		{"direct", fb},
		{"metered", wrapped},
	} {
		t.Run(tc.name+"_unpinned_uses_getrange", func(t *testing.T) {
			before := mb.Snapshot().Ops[OpGetRange]
			r, err := objstore.NewCachedRangeReaderAt(tc.b, "seg.log", sha, int64(len(data)), objstore.RangeReaderOptions{
				Context: ctx,
			})
			if err != nil {
				t.Fatalf("NewCachedRangeReaderAt: %v", err)
			}
			defer func() { _ = r.Close() }()
			got := make([]byte, len(data))
			if _, err := r.ReadAt(got, 0); err != nil {
				t.Fatalf("ReadAt unpinned: %v", err)
			}
			if !bytes.Equal(got, data) {
				t.Fatalf("got=%q, want %q", got, data)
			}
			if tc.name == "metered" {
				after := mb.Snapshot().Ops[OpGetRange]
				if after.Calls-before.Calls != 1 || after.BytesOut-before.BytesOut != uint64(len(data)) || after.Errors != before.Errors {
					t.Fatalf("metered OpGetRange delta: before=%+v after=%+v, want Calls+1 BytesOut+%d Errors+0", before, after, len(data))
				}
			}
		})
		t.Run(tc.name+"_pinned_matching_stat_etag_succeeds", func(t *testing.T) {
			primary.etag = `"manifest-etag"`
			r, err := objstore.NewCachedRangeReaderAt(tc.b, "seg.log", sha, int64(len(data)), objstore.RangeReaderOptions{
				ETag:    `"manifest-etag"`,
				Context: ctx,
			})
			if err != nil {
				t.Fatalf("NewCachedRangeReaderAt: %v", err)
			}
			defer func() { _ = r.Close() }()
			got := make([]byte, len(data))
			if _, err := r.ReadAt(got, 0); err != nil {
				t.Fatalf("ReadAt pinned matching ETag: %v", err)
			}
			if !bytes.Equal(got, data) {
				t.Fatalf("got=%q, want %q", got, data)
			}
		})
		t.Run(tc.name+"_pinned_mismatched_stat_etag_rejected", func(t *testing.T) {
			primary.etag = `"different-etag"`
			beforeCalls := primary.getRangeCalls.Load()
			beforeErrs := mb.Snapshot().Ops[OpGetRange].Errors
			r, err := objstore.NewCachedRangeReaderAt(tc.b, "seg.log", sha, int64(len(data)), objstore.RangeReaderOptions{
				ETag:    `"manifest-etag"`,
				Context: ctx,
			})
			if err != nil {
				t.Fatalf("NewCachedRangeReaderAt: %v", err)
			}
			defer func() { _ = r.Close() }()
			if _, err := r.ReadAt(make([]byte, len(data)), 0); !errors.Is(err, objstore.ErrRemoteSnapshotStale) {
				t.Fatalf("ReadAt pinned mismatched ETag err=%v, want ErrRemoteSnapshotStale", err)
			}
			if primary.getRangeCalls.Load() != beforeCalls {
				t.Fatalf("GetRange called despite Stat ETag mismatch")
			}
			if tc.name == "metered" {
				if afterErrs := mb.Snapshot().Ops[OpGetRange].Errors; afterErrs-beforeErrs != 1 {
					t.Fatalf("metered OpGetRange error delta=%d, want 1", afterErrs-beforeErrs)
				}
			}
		})
	}
}

func TestCachedRangeReaderAt_BaseOnlyPrimaryDefaultNoFallbackUsesPrimary(t *testing.T) {
	ctx := context.Background()
	data := []byte("healthy-base-only-primary-default-policy")
	sum := sha256.Sum256(data)
	sha := hex.EncodeToString(sum[:])

	primary := &statETagPlainBackend{plainNoVRStageBackend: &plainNoVRStageBackend{data: map[string][]byte{"seg.log": data}}}
	mirror := objstore.NewMemoryBackend()
	if err := mirror.Put(ctx, "seg.log", bytes.Repeat([]byte("M"), len(data)), "application/octet-stream"); err != nil {
		t.Fatalf("seed mirror: %v", err)
	}
	fb, err := objstore.NewFailoverBackend(primary, mirror, objstore.FailoverOptions{FallbackOnNotFound: false})
	if err != nil {
		t.Fatalf("NewFailoverBackend: %v", err)
	}
	r, err := objstore.NewCachedRangeReaderAt(fb, "seg.log", sha, int64(len(data)), objstore.RangeReaderOptions{
		Context: ctx,
	})
	if err != nil {
		t.Fatalf("NewCachedRangeReaderAt: %v", err)
	}
	defer func() { _ = r.Close() }()
	got := make([]byte, len(data))
	if _, err := r.ReadAt(got, 0); err != nil {
		t.Fatalf("ReadAt unpinned default no-fallback: %v", err)
	}
	if !bytes.Equal(got, data) || primary.getRangeCalls.Load() == 0 {
		t.Fatalf("got=%q primaryCalls=%d, want primary bytes with >0 calls", got, primary.getRangeCalls.Load())
	}
}

type multiChunkBaseMeterBackend struct {
	data         []byte
	etag         string
	failAfterOff int64
	failErr      error
}

func (b *multiChunkBaseMeterBackend) Put(context.Context, string, []byte, string) error {
	return errors.ErrUnsupported
}
func (b *multiChunkBaseMeterBackend) Get(context.Context, string) ([]byte, error) {
	return append([]byte(nil), b.data...), nil
}
func (b *multiChunkBaseMeterBackend) Stat(context.Context, string) (objstore.ObjectMeta, error) {
	return objstore.ObjectMeta{Size: int64(len(b.data)), ETag: b.etag}, nil
}
func (b *multiChunkBaseMeterBackend) GetRange(_ context.Context, _ string, offset, length int64) ([]byte, error) {
	if b.failErr != nil && offset >= b.failAfterOff {
		return nil, b.failErr
	}
	end := min(offset+length, int64(len(b.data)))
	return append([]byte(nil), b.data[offset:end]...), nil
}

func TestMeteredFailover_VerificationIOCostAccounting(t *testing.T) {
	ctx := context.Background()
	const chunkSize = 1 << 20
	const blockSize = 64 << 10
	const objSize = chunkSize + (512 << 10) // 1.5 MiB -> 2 verification chunks
	data := make([]byte, objSize)
	for i := range data {
		data[i] = byte((i*19 + 3) & 0xff)
	}
	sum := sha256.Sum256(data)
	sha := hex.EncodeToString(sum[:])

	t.Run("non_wire_multi_chunk_success_counts_verification_io_without_double_counting", func(t *testing.T) {
		primary := &multiChunkBaseMeterBackend{data: data, etag: `"base-1"`}
		mirror := &multiChunkBaseMeterBackend{data: data, etag: `"mirror-1"`}
		fb, err := objstore.NewFailoverBackend(primary, mirror, objstore.FailoverOptions{})
		if err != nil {
			t.Fatalf("NewFailoverBackend: %v", err)
		}
		wrapped, mb := WrapBackend(fb, Meta{Provider: "custom"})
		r, err := objstore.NewCachedRangeReaderAt(wrapped, "big.log", sha, int64(len(data)), objstore.RangeReaderOptions{
			BlockSize: blockSize,
			Context:   ctx,
		})
		if err != nil {
			t.Fatalf("NewCachedRangeReaderAt: %v", err)
		}
		defer func() { _ = r.Close() }()

		got := make([]byte, blockSize)
		if _, err := r.ReadAt(got, 0); err != nil {
			t.Fatalf("ReadAt: %v", err)
		}
		snap := mb.Snapshot()
		if snap.Ops[OpGetRange].Calls != 1 || snap.Ops[OpGetRange].BytesOut != blockSize {
			t.Fatalf("logical OpGetRange = %+v, want Calls=1 BytesOut=%d", snap.Ops[OpGetRange], blockSize)
		}
		if snap.VerificationStatCalls != 1 || snap.VerificationRangeCalls != 2 || snap.VerificationBytesDown != objSize {
			t.Fatalf("verification counters = (stat=%d range=%d bytes=%d), want (1, 2, %d)",
				snap.VerificationStatCalls, snap.VerificationRangeCalls, snap.VerificationBytesDown, objSize)
		}
		if snap.VerificationCreditedCalls != 1 || snap.VerificationCreditedBytesDown != blockSize {
			t.Fatalf("verification credited = (calls=%d bytes=%d), want (1, %d)",
				snap.VerificationCreditedCalls, snap.VerificationCreditedBytesDown, blockSize)
		}
		cost := EstimateCostUSD(snap, 0)
		wantReqUSD := (3.0 / 1000.0) * S3StandardGetHeadUSDPer1000
		wantEgressUSD := (float64(objSize) / bytesPerGiB) * S3StandardEgressUSDPerGiB
		if math.Abs(cost.GetHeadRequestsUSD-wantReqUSD) > 1e-12 || math.Abs(cost.EgressUSD-wantEgressUSD) > 1e-12 {
			t.Fatalf("cost=%+v, want GetHead=%g Egress=%g", cost, wantReqUSD, wantEgressUSD)
		}
	})

	t.Run("non_wire_mid_stream_failure_counts_completed_verification_io", func(t *testing.T) {
		primary := &multiChunkBaseMeterBackend{
			data:         data,
			etag:         `"base-fail"`,
			failAfterOff: chunkSize,
			failErr:      errors.New("transient mid-stream error"),
		}
		mirror := &multiChunkBaseMeterBackend{
			data:         data,
			etag:         `"mirror-fail"`,
			failAfterOff: chunkSize,
			failErr:      errors.New("mirror mid-stream error"),
		}
		fb, err := objstore.NewFailoverBackend(primary, mirror, objstore.FailoverOptions{})
		if err != nil {
			t.Fatalf("NewFailoverBackend: %v", err)
		}
		wrapped, mb := WrapBackend(fb, Meta{Provider: "custom"})
		r, err := objstore.NewCachedRangeReaderAt(wrapped, "big.log", sha, int64(len(data)), objstore.RangeReaderOptions{
			BlockSize: blockSize,
			Context:   ctx,
		})
		if err != nil {
			t.Fatalf("NewCachedRangeReaderAt: %v", err)
		}
		defer func() { _ = r.Close() }()

		if _, err := r.ReadAt(make([]byte, blockSize), 0); err == nil {
			t.Fatal("expected mid-stream verification error")
		}
		snap := mb.Snapshot()
		if snap.Ops[OpGetRange].Calls != 1 || snap.Ops[OpGetRange].Errors != 1 || snap.Ops[OpGetRange].BytesOut != 0 {
			t.Fatalf("logical OpGetRange = %+v, want Calls=1 Errors=1 BytesOut=0", snap.Ops[OpGetRange])
		}
		// Primary did 1 Stat + 2 GetRange (chunk 0 = 1 MiB, chunk 1 failed),
		// then fallback did 1 Stat + 2 GetRange (chunk 0 = 1 MiB, chunk 1 failed).
		if snap.VerificationStatCalls != 2 || snap.VerificationRangeCalls != 4 || snap.VerificationBytesDown != 2*chunkSize {
			t.Fatalf("mid-stream verification counters = (stat=%d range=%d bytes=%d), want (2, 4, %d)",
				snap.VerificationStatCalls, snap.VerificationRangeCalls, snap.VerificationBytesDown, 2*chunkSize)
		}
		cost := EstimateCostUSD(snap, 0)
		wantReqUSD := (6.0 / 1000.0) * S3StandardGetHeadUSDPer1000
		wantEgressUSD := (float64(2*chunkSize) / bytesPerGiB) * S3StandardEgressUSDPerGiB
		if math.Abs(cost.GetHeadRequestsUSD-wantReqUSD) > 1e-12 || math.Abs(cost.EgressUSD-wantEgressUSD) > 1e-12 {
			t.Fatalf("mid-stream failure cost=%+v, want GetHead=%g Egress=%g", cost, wantReqUSD, wantEgressUSD)
		}
	})

	t.Run("wire_metered_cost_uses_http_counters_without_double_counting", func(t *testing.T) {
		snap := Snapshot{
			WireMetered:                   true,
			HTTPGetHeadBillable:           3,
			HTTPBytesOut:                  objSize,
			TotalCalls:                    1,
			TotalBytesDown:                blockSize,
			Ops:                           map[string]OpStats{OpGetRange: {Calls: 1, BytesOut: blockSize}},
			VerificationStatCalls:         1,
			VerificationRangeCalls:        2,
			VerificationBytesDown:         objSize,
			VerificationCreditedCalls:     1,
			VerificationCreditedBytesDown: blockSize,
		}
		cost := EstimateCostUSD(snap, 0)
		wantReqUSD := (3.0 / 1000.0) * S3StandardGetHeadUSDPer1000
		wantEgressUSD := (float64(objSize) / bytesPerGiB) * S3StandardEgressUSDPerGiB
		if math.Abs(cost.GetHeadRequestsUSD-wantReqUSD) > 1e-12 || math.Abs(cost.EgressUSD-wantEgressUSD) > 1e-12 {
			t.Fatalf("wire-metered cost=%+v, want exact HTTP GetHead=%g Egress=%g", cost, wantReqUSD, wantEgressUSD)
		}
	})

	t.Run("pinned_primary_failure_followed_by_mirror_digest_scan_counts_both", func(t *testing.T) {
		primary := &failingVerifiedMeterBackend{err: errors.New("primary 503")}
		mirror := objstore.NewMemoryBackend()
		if err := mirror.Put(ctx, "big.log", data, "application/octet-stream"); err != nil {
			t.Fatalf("seed mirror: %v", err)
		}
		fb, err := objstore.NewFailoverBackend(primary, mirror, objstore.FailoverOptions{})
		if err != nil {
			t.Fatalf("NewFailoverBackend: %v", err)
		}
		wrapped, mb := WrapBackend(fb, Meta{Provider: "custom"})
		r, err := objstore.NewCachedRangeReaderAt(wrapped, "big.log", sha, int64(len(data)), objstore.RangeReaderOptions{
			BlockSize: blockSize,
			ETag:      `"primary-pinned-etag"`,
			Context:   ctx,
		})
		if err != nil {
			t.Fatalf("NewCachedRangeReaderAt: %v", err)
		}
		defer func() { _ = r.Close() }()

		got := make([]byte, blockSize)
		if _, err := r.ReadAt(got, 0); err != nil {
			t.Fatalf("ReadAt pinned primary failure -> mirror scan: %v", err)
		}
		snap := mb.Snapshot()
		if snap.Ops[OpGetRangeVerified].Calls != 1 || snap.Ops[OpGetRangeVerified].BytesOut != blockSize {
			t.Fatalf("logical OpGetRangeVerified = %+v, want Calls=1 BytesOut=%d", snap.Ops[OpGetRangeVerified], blockSize)
		}
		// 1 failed pinned primary attempt + 2 verified mirror chunks = 3 range calls, 1.5 MiB downloaded.
		if snap.VerificationStatCalls != 0 || snap.VerificationRangeCalls != 3 || snap.VerificationBytesDown != objSize {
			t.Fatalf("verification counters = (stat=%d range=%d bytes=%d), want (0, 3, %d)",
				snap.VerificationStatCalls, snap.VerificationRangeCalls, snap.VerificationBytesDown, objSize)
		}
		cost := EstimateCostUSD(snap, 0)
		wantReqUSD := (3.0 / 1000.0) * S3StandardGetHeadUSDPer1000
		wantEgressUSD := (float64(objSize) / bytesPerGiB) * S3StandardEgressUSDPerGiB
		if math.Abs(cost.GetHeadRequestsUSD-wantReqUSD) > 1e-12 || math.Abs(cost.EgressUSD-wantEgressUSD) > 1e-12 {
			t.Fatalf("pinned failure + mirror scan cost=%+v, want GetHead=%g Egress=%g", cost, wantReqUSD, wantEgressUSD)
		}
	})
}

type failingVerifiedMeterBackend struct {
	err error
}

func (b *failingVerifiedMeterBackend) Put(context.Context, string, []byte, string) error {
	return b.err
}
func (b *failingVerifiedMeterBackend) Get(context.Context, string) ([]byte, error) {
	return nil, b.err
}
func (b *failingVerifiedMeterBackend) GetRange(context.Context, string, int64, int64) ([]byte, error) {
	return nil, b.err
}
func (b *failingVerifiedMeterBackend) Stat(context.Context, string) (objstore.ObjectMeta, error) {
	return objstore.ObjectMeta{}, b.err
}
func (b *failingVerifiedMeterBackend) GetRangeVerified(context.Context, string, int64, int64, int64, string) (objstore.RangeResponse, error) {
	return objstore.RangeResponse{}, b.err
}

type selfVerifyingUnsupportedVR struct {
	*minimalStubBackend
}

func (b *selfVerifyingUnsupportedVR) SelfVerifiesRange() bool { return true }

func (b *selfVerifyingUnsupportedVR) GetRangeVerified(context.Context, string, int64, int64, int64, string) (objstore.RangeResponse, error) {
	return objstore.RangeResponse{}, errors.ErrUnsupported
}

func TestMeteredSelfVerifyingRange_ErrUnsupportedNotCounted(t *testing.T) {
	raw := &selfVerifyingUnsupportedVR{minimalStubBackend: &minimalStubBackend{data: map[string][]byte{}}}
	wrapped, mb := WrapBackend(raw, Meta{Provider: "custom"})
	_, err := wrapped.(objstore.RoutedVerifiedRangeBackend).GetRangeVerifiedRouted(context.Background(), "k", 0, 4, 4, "")
	if !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("err=%v, want ErrUnsupported", err)
	}
	st := mb.Snapshot().Ops[OpGetRangeVerified]
	if st.Calls != 0 || st.Errors != 0 {
		t.Fatalf("OpGetRangeVerified=%+v, want Calls=0 Errors=0", st)
	}
}

type byteOnlyCondStageBackend struct {
	mu              sync.Mutex
	data            map[string][]byte
	putIfAbsentHits atomic.Int64
}

func (b *byteOnlyCondStageBackend) Put(_ context.Context, key string, data []byte, _ string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.data[key] = append([]byte(nil), data...)
	return nil
}
func (b *byteOnlyCondStageBackend) Get(_ context.Context, key string) ([]byte, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	v, ok := b.data[key]
	if !ok {
		return nil, objstore.ErrNotFound
	}
	return append([]byte(nil), v...), nil
}
func (b *byteOnlyCondStageBackend) GetRange(_ context.Context, key string, offset, length int64) ([]byte, error) {
	v, err := b.Get(context.Background(), key)
	if err != nil {
		return nil, err
	}
	return append([]byte(nil), v[offset:offset+length]...), nil
}
func (b *byteOnlyCondStageBackend) Stat(_ context.Context, key string) (objstore.ObjectMeta, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	v, ok := b.data[key]
	if !ok {
		return objstore.ObjectMeta{}, objstore.ErrNotFound
	}
	sum := sha256.Sum256(v)
	return objstore.ObjectMeta{Size: int64(len(v)), ETag: `"` + hex.EncodeToString(sum[:]) + `"`}, nil
}
func (b *byteOnlyCondStageBackend) PutIfAbsent(_ context.Context, key string, data []byte, _ string) (string, error) {
	b.putIfAbsentHits.Add(1)
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, exists := b.data[key]; exists {
		return "", objstore.ErrPreconditionFailed
	}
	b.data[key] = append([]byte(nil), data...)
	sum := sha256.Sum256(data)
	return `"` + hex.EncodeToString(sum[:]) + `"`, nil
}
func (b *byteOnlyCondStageBackend) PutIfMatch(context.Context, string, []byte, string, string) (string, error) {
	return "", errors.ErrUnsupported
}

func TestStageIncrementalSnapshot_MeteredByteOnlyCondNoSpool(t *testing.T) {
	ctx := context.Background()
	raw := &byteOnlyCondStageBackend{data: map[string][]byte{}}
	wrapped, _ := WrapBackend(raw, Meta{Provider: "custom"})

	segData := []byte("byte-only-metered-no-spool-segment")
	localDir := t.TempDir()
	vlogDir := filepath.Join(localDir, "value_vlog")
	if err := os.MkdirAll(vlogDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(filepath.Join(localDir, "index.db"), []byte("idx-no-spool"), 0o644); err != nil {
		t.Fatalf("WriteFile index.db: %v", err)
	}
	if err := os.WriteFile(filepath.Join(vlogDir, "value-l255-000001.log"), segData, 0o644); err != nil {
		t.Fatalf("WriteFile seg: %v", err)
	}

	// Point TempDir to a regular file so any spool temp file creation fails
	// deterministically (even when running as root).
	badTempDir := filepath.Join(t.TempDir(), "not-a-dir")
	if err := os.WriteFile(badTempDir, []byte("blocker"), 0o644); err != nil {
		t.Fatalf("WriteFile badTempDir: %v", err)
	}

	m, err := objstore.StageIncrementalSnapshot(ctx, nil, localDir, wrapped, "pfx", nil, objstore.PublishOptions{
		SnapshotID:  "snap-no-spool",
		TempDir:     badTempDir,
		Concurrency: 1,
	})
	if err != nil {
		t.Fatalf("StageIncrementalSnapshot: %v", err)
	}
	if len(m.RemoteSegments) != 1 || m.RemoteSegments[0].Bytes != int64(len(segData)) {
		t.Fatalf("unexpected RemoteSegments=%+v", m.RemoteSegments)
	}
	// Both the segment and meta.tar.zst upload via buffered PutIfAbsent without
	// ever touching the unusable TempDir for streaming spool files.
	if raw.putIfAbsentHits.Load() != 2 {
		t.Fatalf("putIfAbsentHits=%d, want 2", raw.putIfAbsentHits.Load())
	}
}

type failingPinnedPrimaryBackend struct {
	data       []byte
	etag       string
	rangeErr   error
	rangeCalls atomic.Int64
}

func (b *failingPinnedPrimaryBackend) Put(context.Context, string, []byte, string) error {
	return errors.ErrUnsupported
}
func (b *failingPinnedPrimaryBackend) Get(context.Context, string) ([]byte, error) {
	return nil, errors.ErrUnsupported
}
func (b *failingPinnedPrimaryBackend) GetRange(context.Context, string, int64, int64) ([]byte, error) {
	return nil, errors.ErrUnsupported
}
func (b *failingPinnedPrimaryBackend) Stat(context.Context, string) (objstore.ObjectMeta, error) {
	return objstore.ObjectMeta{Size: int64(len(b.data)), ETag: b.etag}, nil
}
func (b *failingPinnedPrimaryBackend) GetRangeVerified(_ context.Context, _ string, _, _, _ int64, _ string) (objstore.RangeResponse, error) {
	b.rangeCalls.Add(1)
	return objstore.RangeResponse{}, b.rangeErr
}

type baseOnlySpoolMirrorBackend struct {
	data []byte
}

func (b *baseOnlySpoolMirrorBackend) Put(context.Context, string, []byte, string) error {
	return errors.ErrUnsupported
}
func (b *baseOnlySpoolMirrorBackend) Get(context.Context, string) ([]byte, error) {
	return append([]byte(nil), b.data...), nil
}
func (b *baseOnlySpoolMirrorBackend) GetRange(_ context.Context, _ string, off, n int64) ([]byte, error) {
	end := min(off+n, int64(len(b.data)))
	return append([]byte(nil), b.data[off:end]...), nil
}
func (b *baseOnlySpoolMirrorBackend) Stat(context.Context, string) (objstore.ObjectMeta, error) {
	return objstore.ObjectMeta{Size: int64(len(b.data))}, nil
}

func TestMeteredFailover_FailedPrimaryFollowedBySpoolHitDoesNotChargeEgress(t *testing.T) {
	ctx := context.Background()
	const blockSize = 64 << 10
	want := make([]byte, 2*blockSize)
	for i := range want {
		want[i] = byte((i*19 + 3) & 0xff)
	}
	sum := sha256.Sum256(want)
	sha := hex.EncodeToString(sum[:])

	var clockMu sync.Mutex
	now := time.Unix(1700000000, 0)
	nowFn := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		clockMu.Lock()
		now = now.Add(d)
		clockMu.Unlock()
	}

	primary := &failingPinnedPrimaryBackend{
		data:     want,
		etag:     `"pinned-primary-v1"`,
		rangeErr: context.DeadlineExceeded,
	}
	mirror := &baseOnlySpoolMirrorBackend{data: want}
	fb, err := objstore.NewFailoverBackend(primary, mirror, objstore.FailoverOptions{
		FailureThreshold: 1,
		Cooldown:         5 * time.Second,
		Now:              nowFn,
	})
	if err != nil {
		t.Fatalf("NewFailoverBackend: %v", err)
	}
	wrapped, mb := WrapBackend(fb, Meta{Provider: "s3"})

	// No RAMCache so read 0 populates reader-owned verifiedSpool via mirror,
	// and read 1 misses remotereader's cache and enters rangeSource.read!
	r, err := objstore.NewCachedRangeReaderAt(wrapped, "seg.log", sha, int64(len(want)), objstore.RangeReaderOptions{
		BlockSize: blockSize,
		ETag:      `"pinned-primary-v1"`,
		Context:   ctx,
	})
	if err != nil {
		t.Fatalf("NewCachedRangeReaderAt: %v", err)
	}
	defer func() { _ = r.Close() }()

	// Read 0: primary fails (1 range call, 0 bytes), mirror downloads full 128 KiB and retains spool.
	got0 := make([]byte, 32)
	if _, err := r.ReadAt(got0, 0); err != nil {
		t.Fatalf("ReadAt block 0: %v", err)
	}
	if !bytes.Equal(got0, want[:32]) {
		t.Fatalf("block 0 mismatch")
	}

	// Snapshot baseline after read 0, then advance past cooldown so read 1 probes
	// pinned primary (fails with 1 range call, 0 bytes) and falls back to local spool!
	snapBefore := mb.Snapshot()
	bytesBefore := snapBefore.TotalBytesDown + snapBefore.VerificationBytesDown
	advance(10 * time.Second)

	got1 := make([]byte, 32)
	if _, err := r.ReadAt(got1, blockSize); err != nil {
		t.Fatalf("ReadAt block 1 (failed primary -> spool hit): %v", err)
	}
	if !bytes.Equal(got1, want[blockSize:blockSize+32]) {
		t.Fatalf("block 1 mismatch")
	}
	if primary.rangeCalls.Load() != 2 {
		t.Fatalf("expected primary to be probed on read 1, got rangeCalls=%d", primary.rangeCalls.Load())
	}

	snapAfter := mb.Snapshot()
	bytesAfter := snapAfter.TotalBytesDown + snapAfter.VerificationBytesDown
	if bytesAfter != bytesBefore {
		t.Fatalf("spool hit charged egress: before=%d after=%d (TotalBytesDown %d->%d, VerificationBytesDown %d->%d)",
			bytesBefore, bytesAfter, snapBefore.TotalBytesDown, snapAfter.TotalBytesDown, snapBefore.VerificationBytesDown, snapAfter.VerificationBytesDown)
	}
	// The failed primary range request itself MUST still be counted as 1 request!
	deltaCalls := (snapAfter.Ops[OpGetRange].Calls + snapAfter.Ops[OpGetRangeVerified].Calls) -
		(snapBefore.Ops[OpGetRange].Calls + snapBefore.Ops[OpGetRangeVerified].Calls)
	deltaVerRange := snapAfter.VerificationRangeCalls - snapBefore.VerificationRangeCalls
	deltaVerCredited := snapAfter.VerificationCreditedCalls - snapBefore.VerificationCreditedCalls
	effectiveReqs := deltaCalls + deltaVerRange - deltaVerCredited
	if effectiveReqs != 1 {
		t.Fatalf("expected 1 effective range request counted for failed primary probe, got %d (deltaCalls=%d deltaVerRange=%d deltaVerCredited=%d)",
			effectiveReqs, deltaCalls, deltaVerRange, deltaVerCredited)
	}
}

type bufferedOnlyNoVerifyMeterBackend struct {
	inner    *objstore.MemoryBackend
	putCalls atomic.Int64
}

func (b *bufferedOnlyNoVerifyMeterBackend) Put(ctx context.Context, key string, data []byte, ct string) error {
	b.putCalls.Add(1)
	return b.inner.Put(ctx, key, data, ct)
}
func (b *bufferedOnlyNoVerifyMeterBackend) Get(ctx context.Context, key string) ([]byte, error) {
	return b.inner.Get(ctx, key)
}
func (b *bufferedOnlyNoVerifyMeterBackend) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	return b.inner.GetRange(ctx, key, off, n)
}
func (b *bufferedOnlyNoVerifyMeterBackend) Stat(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	return b.inner.Stat(ctx, key)
}

func TestStageIncrementalSnapshot_MeteredBufferedOnlyInventoryRejectsBeforeUploads(t *testing.T) {
	ctx := context.Background()
	idxData := []byte("idx-metered-buf-only")
	segData := []byte("seg-metered-buf-only-payload")
	idxSum := sha256.Sum256(idxData)
	segSum := sha256.Sum256(segData)

	localDir := t.TempDir()
	vlogDir := filepath.Join(localDir, "value_vlog")
	if err := os.MkdirAll(vlogDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(filepath.Join(localDir, "index.db"), idxData, 0o644); err != nil {
		t.Fatalf("WriteFile index.db: %v", err)
	}
	if err := os.WriteFile(filepath.Join(vlogDir, "value-l255-000001.log"), segData, 0o644); err != nil {
		t.Fatalf("WriteFile seg: %v", err)
	}
	inv := &objstore.SnapshotInventory{
		SchemaVersion: objstore.SnapshotManifestSchemaVersion,
		Files: []objstore.SnapshotFile{
			{Path: "index.db", Bytes: int64(len(idxData)), SHA256: hex.EncodeToString(idxSum[:])},
			{Path: "value_vlog/value-l255-000001.log", Bytes: int64(len(segData)), SHA256: hex.EncodeToString(segSum[:])},
		},
	}

	raw := &bufferedOnlyNoVerifyMeterBackend{inner: objstore.NewMemoryBackend()}
	wrapped, _ := WrapBackend(raw, Meta{Provider: "custom"})
	if _, err := objstore.StageIncrementalSnapshot(ctx, nil, localDir, wrapped, "pfx", nil, objstore.PublishOptions{
		SnapshotID:  "snap-metered-buf-only-inv",
		Inventory:   inv,
		Concurrency: 1,
	}); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("StageIncrementalSnapshot metered buffered-only err=%v, want ErrUnsupported", err)
	}
	if raw.putCalls.Load() != 0 {
		t.Fatalf("expected 0 Put calls before upfront rejection, got %d", raw.putCalls.Load())
	}
}

type opaqueEmbedMeteredBackend struct {
	*MeteredBackend
}

func TestWrapBackend_AuthoritativeETagCapability(t *testing.T) {
	ctx := context.Background()
	mem := objstore.NewMemoryBackend()
	if err := mem.Put(ctx, "k", []byte("v"), "text/plain"); err != nil {
		t.Fatalf("Put: %v", err)
	}

	wrappedMem, mb := WrapBackend(mem, Meta{Provider: "custom"})
	if !objstore.SupportsAuthoritativeETagReads(wrappedMem) {
		t.Fatalf("expected SupportsAuthoritativeETagReads(WrapBackend(MemoryBackend)) == true")
	}
	if _, etag, err := objstore.ReadAuthoritativeWithETag(ctx, wrappedMem, "k"); err != nil || etag == "" {
		t.Fatalf("ReadAuthoritativeWithETag(wrappedMem) = (_, %q, %v), want non-empty ETag", etag, err)
	}

	rawNoETag := &bufferedOnlyNoVerifyMeterBackend{inner: mem}
	wrappedNoETag, _ := WrapBackend(rawNoETag, Meta{Provider: "custom"})
	if objstore.SupportsAuthoritativeETagReads(wrappedNoETag) {
		t.Fatalf("expected SupportsAuthoritativeETagReads(WrapBackend(noETag)) == false")
	}
	if _, _, err := objstore.ReadAuthoritativeWithETag(ctx, wrappedNoETag, "k"); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("ReadAuthoritativeWithETag(wrappedNoETag) err=%v, want ErrUnsupported", err)
	}

	// An opaque wrapper embedding *MeteredBackend must NOT inherit
	// AuthoritativeETagCapabilityBackend or promoted GetWithETag.
	opaque := &opaqueEmbedMeteredBackend{MeteredBackend: mb}
	if objstore.SupportsAuthoritativeETagReads(opaque) {
		t.Fatalf("expected SupportsAuthoritativeETagReads(opaqueEmbedMeteredBackend) == false")
	}
}
