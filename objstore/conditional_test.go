package objstore_test

import (
	"bytes"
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
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	treedb "treedb.dev"
	"treedb.dev/objstore"
)

// s3MockServer provides an in-memory S3-compatible HTTP handler supporting
// conditional PUTs (If-None-Match: * -> 412, If-Match: <etag> -> 412/404),
// GET, HEAD, DELETE, and ListObjectsV2.
type s3MockObject struct {
	data         []byte
	etag         string
	contentType  string
	lastModified time.Time
}

type s3MockServer struct {
	mu               sync.Mutex
	objects          map[string]s3MockObject
	conflictOnExists bool // return 409 instead of 412 on If-None-Match conflict
	conflictBody     string
	nowFn            func() time.Time
	lastPutHeaders   http.Header
	lastPutBodyLen   int64
}

func newS3MockServer() *s3MockServer {
	return &s3MockServer{
		objects: make(map[string]s3MockObject),
		nowFn:   func() time.Time { return time.Now().UTC() },
	}
}

func (s *s3MockServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	key := strings.TrimPrefix(r.URL.Path, "/")
	switch r.Method {
	case http.MethodPut:
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		sum := sha256.Sum256(body)
		newETag := `"` + hex.EncodeToString(sum[:]) + `"`

		s.mu.Lock()
		s.lastPutHeaders = r.Header.Clone()
		s.lastPutBodyLen = int64(len(body))
		existing, exists := s.objects[key]

		if inm := strings.TrimSpace(r.Header.Get("If-None-Match")); inm == "*" {
			if exists {
				status := http.StatusPreconditionFailed
				conflictBody := ""
				if s.conflictOnExists {
					status = http.StatusConflict
					conflictBody = s.conflictBody
				}
				s.mu.Unlock()
				w.WriteHeader(status)
				if conflictBody != "" {
					_, _ = w.Write([]byte(conflictBody))
				}
				return
			}
		}
		if im := strings.TrimSpace(r.Header.Get("If-Match")); im != "" {
			if !exists {
				s.mu.Unlock()
				w.WriteHeader(http.StatusNotFound)
				return
			}
			if existing.etag != im {
				s.mu.Unlock()
				w.WriteHeader(http.StatusPreconditionFailed)
				return
			}
		}

		s.objects[key] = s3MockObject{
			data:         body,
			etag:         newETag,
			contentType:  r.Header.Get("Content-Type"),
			lastModified: s.nowFn().UTC(),
		}
		s.mu.Unlock()

		w.Header().Set("ETag", newETag)
		w.WriteHeader(http.StatusOK)

	case http.MethodGet:
		s.mu.Lock()
		obj, exists := s.objects[key]
		s.mu.Unlock()
		if !exists {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("ETag", obj.etag)
		w.Header().Set("Content-Length", fmt.Sprintf("%d", len(obj.data)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(obj.data)

	case http.MethodHead:
		s.mu.Lock()
		obj, exists := s.objects[key]
		s.mu.Unlock()
		if !exists {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("ETag", obj.etag)
		w.Header().Set("Content-Length", fmt.Sprintf("%d", len(obj.data)))
		w.WriteHeader(http.StatusOK)

	case http.MethodDelete:
		s.mu.Lock()
		delete(s.objects, key)
		s.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)

	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func runConditionalBackendSuite(t *testing.T, name string, b objstore.Backend, cb objstore.ConditionalBackend) {
	t.Helper()
	ctx := context.Background()

	// 1. Validation: PutIfMatch rejects empty and wildcard expectedETag.
	if _, err := cb.PutIfMatch(ctx, "validate/k", []byte("x"), "text/plain", ""); err == nil || errors.Is(err, objstore.ErrPreconditionFailed) {
		t.Fatalf("%s: expected validation error (not ErrPreconditionFailed) for empty expectedETag, got %v", name, err)
	}
	if _, err := cb.PutIfMatch(ctx, "validate/k", []byte("x"), "text/plain", "   "); err == nil || errors.Is(err, objstore.ErrPreconditionFailed) {
		t.Fatalf("%s: expected validation error for whitespace expectedETag, got %v", name, err)
	}
	if _, err := cb.PutIfMatch(ctx, "validate/k", []byte("x"), "text/plain", "*"); err == nil || errors.Is(err, objstore.ErrPreconditionFailed) {
		t.Fatalf("%s: expected validation error for wildcard expectedETag, got %v", name, err)
	}

	// 2. PutIfMatch on missing key returns ErrPreconditionFailed.
	if _, err := cb.PutIfMatch(ctx, "missing/k", []byte("v1"), "text/plain", `"nonexistent"`); !errors.Is(err, objstore.ErrPreconditionFailed) {
		t.Fatalf("%s: PutIfMatch on missing key err=%v, want ErrPreconditionFailed", name, err)
	}

	// 3. Same-size rapid sequential PutIfMatch must produce distinct ETags and fence stale ETag.
	etag1, err := cb.PutIfAbsent(ctx, "cas/seq", []byte("payload-0001"), "text/plain")
	if err != nil {
		t.Fatalf("%s: PutIfAbsent: %v", name, err)
	}
	if etag1 == "" {
		t.Fatalf("%s: PutIfAbsent returned empty ETag", name)
	}
	// Duplicate PutIfAbsent fails with ErrPreconditionFailed.
	if _, err := cb.PutIfAbsent(ctx, "cas/seq", []byte("payload-0002"), "text/plain"); !errors.Is(err, objstore.ErrPreconditionFailed) {
		t.Fatalf("%s: second PutIfAbsent err=%v, want ErrPreconditionFailed", name, err)
	}
	// Update with identical length payload in same timestamp tick.
	etag2, err := cb.PutIfMatch(ctx, "cas/seq", []byte("payload-0002"), "text/plain", etag1)
	if err != nil {
		t.Fatalf("%s: PutIfMatch valid etag1: %v", name, err)
	}
	if etag2 == "" || etag2 == etag1 {
		t.Fatalf("%s: expected distinct non-empty ETag on same-size update: etag1=%q etag2=%q", name, etag1, etag2)
	}
	// Stale writer using etag1 must fail with ErrPreconditionFailed!
	if _, err := cb.PutIfMatch(ctx, "cas/seq", []byte("payload-0003"), "text/plain", etag1); !errors.Is(err, objstore.ErrPreconditionFailed) {
		t.Fatalf("%s: stale PutIfMatch err=%v, want ErrPreconditionFailed", name, err)
	}
	got, err := b.Get(ctx, "cas/seq")
	if err != nil || string(got) != "payload-0002" {
		t.Fatalf("%s: Get after stale PutIfMatch got=%q err=%v, want payload-0002", name, got, err)
	}

	// 4. 32-goroutine concurrent PutIfAbsent race: strictly 1 winner, 31 ErrPreconditionFailed.
	const workers = 32
	startAbsent := make(chan struct{})
	var (
		wgAbsent     sync.WaitGroup
		absentWins   atomic.Int64
		absentFails  atomic.Int64
		winnerVal    string
		winnerETag   string
		winnerMu     sync.Mutex
		unexpectedCh = make(chan error, workers)
	)
	for i := 0; i < workers; i++ {
		wgAbsent.Add(1)
		go func(id int) {
			defer wgAbsent.Done()
			<-startAbsent
			val := fmt.Sprintf("creator-%02d", id)
			etag, err := cb.PutIfAbsent(ctx, "race/create", []byte(val), "text/plain")
			if err == nil {
				absentWins.Add(1)
				winnerMu.Lock()
				winnerVal = val
				winnerETag = etag
				winnerMu.Unlock()
				return
			}
			if errors.Is(err, objstore.ErrPreconditionFailed) {
				absentFails.Add(1)
				return
			}
			unexpectedCh <- fmt.Errorf("worker %d unexpected PutIfAbsent err: %v", id, err)
		}(i)
	}
	close(startAbsent)
	wgAbsent.Wait()
	close(unexpectedCh)
	for err := range unexpectedCh {
		t.Fatalf("%s: %v", name, err)
	}
	if absentWins.Load() != 1 || absentFails.Load() != workers-1 {
		t.Fatalf("%s: 32-goroutine PutIfAbsent wins=%d fails=%d, want 1 and %d", name, absentWins.Load(), absentFails.Load(), workers-1)
	}
	gotWinner, err := b.Get(ctx, "race/create")
	if err != nil || string(gotWinner) != winnerVal {
		t.Fatalf("%s: stored winner=%q err=%v, want %q", name, gotWinner, err, winnerVal)
	}

	// 5. 32-goroutine concurrent PutIfMatch race across 5 CAS rounds: strictly 1 winner per round.
	currentETag := winnerETag
	for round := 0; round < 5; round++ {
		startMatch := make(chan struct{})
		var (
			wgMatch    sync.WaitGroup
			matchWins  atomic.Int64
			matchFails atomic.Int64
			nextETag   string
			nextVal    string
			roundMu    sync.Mutex
			roundErrCh = make(chan error, workers)
		)
		for i := 0; i < workers; i++ {
			wgMatch.Add(1)
			go func(id int) {
				defer wgMatch.Done()
				<-startMatch
				val := fmt.Sprintf("round-%02d-writer-%02d", round, id)
				etag, err := cb.PutIfMatch(ctx, "race/create", []byte(val), "text/plain", currentETag)
				if err == nil {
					matchWins.Add(1)
					roundMu.Lock()
					nextETag = etag
					nextVal = val
					roundMu.Unlock()
					return
				}
				if errors.Is(err, objstore.ErrPreconditionFailed) {
					matchFails.Add(1)
					return
				}
				roundErrCh <- fmt.Errorf("round %d worker %d unexpected PutIfMatch err: %v", round, id, err)
			}(i)
		}
		close(startMatch)
		wgMatch.Wait()
		close(roundErrCh)
		for err := range roundErrCh {
			t.Fatalf("%s: %v", name, err)
		}
		if matchWins.Load() != 1 || matchFails.Load() != workers-1 {
			t.Fatalf("%s: round %d 32-goroutine PutIfMatch wins=%d fails=%d, want 1 and %d", name, round, matchWins.Load(), matchFails.Load(), workers-1)
		}
		if nextETag == "" || nextETag == currentETag {
			t.Fatalf("%s: round %d ETag did not advance: old=%q new=%q", name, round, currentETag, nextETag)
		}
		gotRound, err := b.Get(ctx, "race/create")
		if err != nil || string(gotRound) != nextVal {
			t.Fatalf("%s: round %d stored=%q err=%v, want %q", name, round, gotRound, err, nextVal)
		}
		currentETag = nextETag
	}
}

func TestConditionalCAS_32GoroutineRace_MemoryFSHTTPFailover(t *testing.T) {
	t.Run("MemoryBackend", func(t *testing.T) {
		mb := objstore.NewMemoryBackend()
		runConditionalBackendSuite(t, "MemoryBackend", mb, mb)
	})

	t.Run("FSBackend", func(t *testing.T) {
		fb, err := objstore.NewFSBackend(t.TempDir())
		if err != nil {
			t.Fatalf("NewFSBackend: %v", err)
		}
		runConditionalBackendSuite(t, "FSBackend", fb, fb)
	})

	t.Run("HTTPBackend_S3Mock412", func(t *testing.T) {
		mock := newS3MockServer()
		srv := httptest.NewServer(mock)
		defer srv.Close()
		hb := objstore.NewHTTPBackend(srv.URL, srv.Client(), nil)
		runConditionalBackendSuite(t, "HTTPBackend", hb, hb)
	})

	t.Run("HTTPBackend_409ConflictOnlyConditionalRequestConflictMapped", func(t *testing.T) {
		mock := newS3MockServer()
		mock.conflictOnExists = true
		mock.conflictBody = `<?xml version="1.0" encoding="UTF-8"?><Error><Code>ConditionalRequestConflict</Code><Message>conflict</Message></Error>`
		srv := httptest.NewServer(mock)
		defer srv.Close()
		hb := objstore.NewHTTPBackend(srv.URL, srv.Client(), nil)
		ctx := context.Background()
		if _, err := hb.PutIfAbsent(ctx, "k409", []byte("v1"), "text/plain"); err != nil {
			t.Fatalf("first PutIfAbsent: %v", err)
		}
		if _, err := hb.PutIfAbsent(ctx, "k409", []byte("v2"), "text/plain"); !errors.Is(err, objstore.ErrPreconditionFailed) {
			t.Fatalf("S3 ConditionalRequestConflict 409 err=%v, want ErrPreconditionFailed", err)
		}

		// Arbitrary non-S3 proxy 409 must NOT be mapped to ErrPreconditionFailed.
		mock.mu.Lock()
		mock.conflictBody = "proxy conflict"
		mock.mu.Unlock()
		if _, err := hb.PutIfAbsent(ctx, "k409", []byte("v3"), "text/plain"); err == nil || errors.Is(err, objstore.ErrPreconditionFailed) {
			t.Fatalf("arbitrary proxy 409 err=%v, want non-ErrPreconditionFailed error", err)
		}
	})

	t.Run("FSBackend_SameMTimeSameSizeConsecutiveCAS", func(t *testing.T) {
		root := t.TempDir()
		fb, err := objstore.NewFSBackend(root)
		if err != nil {
			t.Fatalf("NewFSBackend: %v", err)
		}
		ctx := context.Background()
		fixedTS := time.Date(2026, 12, 15, 7, 0, 0, 0, time.UTC)

		etag1, err := fb.PutIfAbsent(ctx, "cas/fixed-mtime", []byte("value-AAAA"), "text/plain")
		if err != nil {
			t.Fatalf("PutIfAbsent: %v", err)
		}
		fullPath := filepath.Join(root, "cas", "fixed-mtime")
		if err := os.Chtimes(fullPath, fixedTS, fixedTS); err != nil {
			t.Fatalf("Chtimes #1: %v", err)
		}
		// Update with exact same size and pin identical mtime: ETag must still be strictly distinct.
		etag2, err := fb.PutIfMatch(ctx, "cas/fixed-mtime", []byte("value-BBBB"), "text/plain", etag1)
		if err != nil {
			t.Fatalf("PutIfMatch #1: %v", err)
		}
		if err := os.Chtimes(fullPath, fixedTS, fixedTS); err != nil {
			t.Fatalf("Chtimes #2: %v", err)
		}
		if etag2 == etag1 {
			t.Fatalf("same-size same-mtime update collided on ETag %q", etag1)
		}
		// Stale contender holding etag1 must fail with ErrPreconditionFailed.
		if _, err := fb.PutIfMatch(ctx, "cas/fixed-mtime", []byte("value-CCCC"), "text/plain", etag1); !errors.Is(err, objstore.ErrPreconditionFailed) {
			t.Fatalf("stale contender err=%v want ErrPreconditionFailed", err)
		}
		// Unquoted strong ETag matches; weak ETag W/"..." is rejected for CAS.
		unquoted2 := strings.Trim(etag2, `"`)
		if _, err := fb.PutIfMatch(ctx, "cas/fixed-mtime", []byte("value-DDDD"), "text/plain", "W/"+etag2); !errors.Is(err, objstore.ErrPreconditionFailed) {
			t.Fatalf("weak ETag err=%v want ErrPreconditionFailed", err)
		}
		etag3, err := fb.PutIfMatch(ctx, "cas/fixed-mtime", []byte("value-DDDD"), "text/plain", unquoted2)
		if err != nil || !strings.HasPrefix(etag3, `"`) || !strings.HasSuffix(etag3, `"`) {
			t.Fatalf("PutIfMatch unquoted strong ETag: etag3=%q err=%v", etag3, err)
		}
	})

	t.Run("FailoverBackend", func(t *testing.T) {
		primary := objstore.NewMemoryBackend()
		fallback := objstore.NewMemoryBackend()
		fb, err := objstore.NewFailoverBackend(primary, fallback, objstore.FailoverOptions{})
		if err != nil {
			t.Fatalf("NewFailoverBackend: %v", err)
		}
		runConditionalBackendSuite(t, "FailoverBackend", fb, fb)

		// ErrPreconditionFailed on primary must NEVER trip circuit or write to fallback.
		ctx := context.Background()
		if _, err := fb.PutIfAbsent(ctx, "race/create", []byte("conflict"), "text/plain"); !errors.Is(err, objstore.ErrPreconditionFailed) {
			t.Fatalf("expected ErrPreconditionFailed, got %v", err)
		}
		if st := fb.Stats(); st.CircuitOpen || st.CircuitTrips != 0 || st.PrimaryErrors != 0 {
			t.Fatalf("ErrPreconditionFailed must not trip circuit: %+v", st)
		}
		if _, err := fallback.Stat(ctx, "race/create"); !errors.Is(err, objstore.ErrNotFound) {
			t.Fatalf("conditional writes must not mirror to fallback, Stat err=%v", err)
		}

		// Delete and PutReader also delegate to primary.
		etag, err := fb.PutReader(ctx, "stream/k", strings.NewReader("streamed-via-failover"), 21, "text/plain")
		if err != nil || etag == "" {
			t.Fatalf("Failover PutReader: etag=%q err=%v", etag, err)
		}
		if err := fb.Delete(ctx, "stream/k"); err != nil {
			t.Fatalf("Failover Delete: %v", err)
		}
		if _, err := primary.Stat(ctx, "stream/k"); !errors.Is(err, objstore.ErrNotFound) {
			t.Fatalf("primary Stat after Delete: err=%v want ErrNotFound", err)
		}

		// Minimal primary lacking optional interfaces returns errors.ErrUnsupported.
		minimal := &minimalOnlyBackend{Backend: objstore.NewMemoryBackend()}
		fbMin, err := objstore.NewFailoverBackend(minimal, minimal, objstore.FailoverOptions{})
		if err != nil {
			t.Fatalf("NewFailoverBackend minimal: %v", err)
		}
		if _, err := fbMin.PutIfAbsent(ctx, "k", []byte("v"), ""); !errors.Is(err, errors.ErrUnsupported) {
			t.Fatalf("minimal PutIfAbsent err=%v want ErrUnsupported", err)
		}
		if _, err := fbMin.PutIfMatch(ctx, "k", []byte("v"), "", `"e"`); !errors.Is(err, errors.ErrUnsupported) {
			t.Fatalf("minimal PutIfMatch err=%v want ErrUnsupported", err)
		}
		if _, err := fbMin.PutReader(ctx, "k", nil, 0, ""); !errors.Is(err, errors.ErrUnsupported) {
			t.Fatalf("minimal PutReader err=%v want ErrUnsupported", err)
		}
		if err := fbMin.Delete(ctx, "k"); !errors.Is(err, errors.ErrUnsupported) {
			t.Fatalf("minimal Delete err=%v want ErrUnsupported", err)
		}
		if _, err := fbMin.List(ctx, "", "", 10); !errors.Is(err, errors.ErrUnsupported) {
			t.Fatalf("minimal List err=%v want ErrUnsupported", err)
		}
	})
}

func TestMemoryBackend_DefensiveCopiesAndRangeVerification(t *testing.T) {
	ctx := context.Background()
	mb := objstore.NewMemoryBackend()

	orig := []byte("0123456789abcdef-immutable-memory-object")
	input := bytes.Clone(orig)
	etag, err := mb.PutIfAbsent(ctx, "obj/a.bin", input, "application/octet-stream")
	if err != nil {
		t.Fatalf("PutIfAbsent: %v", err)
	}
	wantETag := `"` + testSHA256(orig) + `"`
	if etag != wantETag {
		t.Fatalf("ETag=%q want %q", etag, wantETag)
	}

	// Mutating input slice must not mutate stored bytes.
	input[0] = 'X'
	got, err := mb.Get(ctx, "obj/a.bin")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if !bytes.Equal(got, orig) {
		t.Fatalf("input mutation leaked into MemoryBackend: got %q", got)
	}

	// Mutating returned Get slice must not mutate stored bytes.
	got[1] = 'Y'
	gotAgain, err := mb.Get(ctx, "obj/a.bin")
	if err != nil {
		t.Fatalf("Get #2: %v", err)
	}
	if !bytes.Equal(gotAgain, orig) {
		t.Fatalf("output mutation leaked into MemoryBackend: got %q", gotAgain)
	}

	// GetRangeVerified checks size and ETag and returns defensive copy.
	rr, err := mb.GetRangeVerified(ctx, "obj/a.bin", 4, 8, int64(len(orig)), wantETag)
	if err != nil {
		t.Fatalf("GetRangeVerified: %v", err)
	}
	if string(rr.Data) != "456789ab" || rr.TotalSize != int64(len(orig)) || rr.ETag != wantETag {
		t.Fatalf("unexpected RangeResponse: %+v", rr)
	}
	rr.Data[0] = 'Z'
	rr2, err := mb.GetRange(ctx, "obj/a.bin", 4, 8)
	if err != nil || string(rr2) != "456789ab" {
		t.Fatalf("range output mutation leaked: got %q err=%v", rr2, err)
	}

	if _, err := mb.GetRangeVerified(ctx, "obj/a.bin", 0, 4, int64(len(orig))+1, wantETag); !errors.Is(err, objstore.ErrRemoteSnapshotStale) {
		t.Fatalf("size mismatch err=%v want ErrRemoteSnapshotStale", err)
	}
	if _, err := mb.GetRangeVerified(ctx, "obj/a.bin", 0, 4, int64(len(orig)), `"wrong"`); !errors.Is(err, objstore.ErrRemoteSnapshotStale) {
		t.Fatalf("etag mismatch err=%v want ErrRemoteSnapshotStale", err)
	}
	if _, err := mb.GetRangeVerified(ctx, "obj/missing.bin", 0, 4, 10, ""); !errors.Is(err, objstore.ErrRemoteSnapshotStale) {
		t.Fatalf("missing verified range err=%v want ErrRemoteSnapshotStale", err)
	}
	if _, err := mb.GetRangeVerified(ctx, "obj/missing.bin", 0, 4, -1, ""); !errors.Is(err, objstore.ErrNotFound) {
		t.Fatalf("missing unverified range err=%v want ErrNotFound", err)
	}

	// Overflow-safe int64 clipping: offset > 0 with length = math.MaxInt64 must
	// never wrap negative or panic on MemoryBackend, FSBackend, or HTTPBackend.
	maxRR, err := mb.GetRangeVerified(ctx, "obj/a.bin", 1, math.MaxInt64, int64(len(orig)), wantETag)
	if err != nil || !bytes.Equal(maxRR.Data, orig[1:]) {
		t.Fatalf("MemoryBackend GetRangeVerified(1, MaxInt64): err=%v len=%d want %d", err, len(maxRR.Data), len(orig)-1)
	}
	fsOverflow, err := objstore.NewFSBackend(t.TempDir())
	if err != nil {
		t.Fatalf("NewFSBackend overflow: %v", err)
	}
	if err := fsOverflow.Put(ctx, "obj/a.bin", orig, "application/octet-stream"); err != nil {
		t.Fatalf("FSBackend Put overflow: %v", err)
	}
	fsMaxRR, err := fsOverflow.GetRangeVerified(ctx, "obj/a.bin", 1, math.MaxInt64, int64(len(orig)), wantETag)
	if err != nil || !bytes.Equal(fsMaxRR.Data, orig[1:]) {
		t.Fatalf("FSBackend GetRangeVerified(1, MaxInt64): err=%v len=%d want %d", err, len(fsMaxRR.Data), len(orig)-1)
	}
	var httpCalls atomic.Int32
	var recordedRange string
	overflowClient := &http.Client{
		Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			httpCalls.Add(1)
			recordedRange = req.Header.Get("Range")
			body := orig[1:]
			hdr := make(http.Header)
			hdr.Set("Content-Range", fmt.Sprintf("bytes 1-%d/%d", len(orig)-1, len(orig)))
			hdr.Set("ETag", wantETag)
			return &http.Response{
				StatusCode:    http.StatusPartialContent,
				Header:        hdr,
				ContentLength: int64(len(body)),
				Body:          io.NopCloser(bytes.NewReader(body)),
				Request:       req,
			}, nil
		}),
	}
	hbOverflow := objstore.NewHTTPBackend("http://example.invalid", overflowClient, nil)
	if _, err := hbOverflow.GetRangeVerified(ctx, "obj/a.bin", 2, math.MaxInt64, -1, ""); err == nil || !strings.Contains(err.Error(), "overflow") {
		t.Fatalf("expected HTTPBackend.GetRangeVerified(2, MaxInt64) range overflow error, got %v", err)
	}
	if got := httpCalls.Load(); got != 0 {
		t.Fatalf("expected 0 HTTP requests on range overflow, got %d", got)
	}
	httpMaxRR, err := hbOverflow.GetRangeVerified(ctx, "obj/a.bin", 1, math.MaxInt64, int64(len(orig)), wantETag)
	if err != nil || !bytes.Equal(httpMaxRR.Data, orig[1:]) {
		t.Fatalf("HTTPBackend GetRangeVerified(1, MaxInt64) control failed: err=%v len=%d", err, len(httpMaxRR.Data))
	}
	if got := httpCalls.Load(); got != 1 || recordedRange != "bytes=1-9223372036854775807" {
		t.Fatalf("control HTTP range request mismatch: calls=%d Range=%q", got, recordedRange)
	}

	// PutReader with explicit size, zero-size nil reader, negative size error, and short-read error.
	if _, err := mb.PutReader(ctx, "obj/r1", strings.NewReader("hello-reader"), 12, "text/plain"); err != nil {
		t.Fatalf("PutReader sized: %v", err)
	}
	if _, err := mb.PutReader(ctx, "obj/empty", nil, 0, "text/plain"); err != nil {
		t.Fatalf("PutReader nil+zero: %v", err)
	}
	if _, err := mb.PutReader(ctx, "obj/neg", strings.NewReader("nope"), -1, "text/plain"); err == nil {
		t.Fatal("expected error for negative PutReader size")
	}
	if _, err := mb.PutReader(ctx, "obj/nilnonzero", nil, 4, "text/plain"); err == nil {
		t.Fatal("expected error for nil reader with non-zero size")
	}
	if _, err := mb.PutReader(ctx, "obj/short", strings.NewReader("tiny"), 100, "text/plain"); err == nil {
		t.Fatal("expected error for short PutReader stream")
	}

	// Idempotent Delete.
	if err := mb.Delete(ctx, "obj/a.bin"); err != nil {
		t.Fatalf("Delete existing: %v", err)
	}
	if err := mb.Delete(ctx, "obj/a.bin"); err != nil {
		t.Fatalf("Delete missing idempotent: %v", err)
	}
}

type nonSeekableReader struct {
	r io.Reader
}

func (n nonSeekableReader) Read(p []byte) (int, error) {
	return n.r.Read(p)
}

// syntheticReadSeeker simulates an arbitrary-size seekable + ReaderAt stream
// without allocating a backing byte slice of that size in memory.
type syntheticReadSeeker struct {
	size int64
	pos  int64
}

func (s *syntheticReadSeeker) Read(p []byte) (int, error) {
	if s.pos >= s.size {
		return 0, io.EOF
	}
	rem := s.size - s.pos
	if int64(len(p)) > rem {
		p = p[:rem]
	}
	for i := range p {
		p[i] = byte((s.pos + int64(i)) & 0xff)
	}
	s.pos += int64(len(p))
	return len(p), nil
}

func (s *syntheticReadSeeker) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, errors.New("negative offset")
	}
	if off >= s.size {
		return 0, io.EOF
	}
	rem := s.size - off
	want := int64(len(p))
	var err error
	if want > rem {
		p = p[:rem]
		err = io.EOF
	}
	for i := range p {
		p[i] = byte((off + int64(i)) & 0xff)
	}
	return len(p), err
}

func (s *syntheticReadSeeker) Seek(offset int64, whence int) (int64, error) {
	var next int64
	switch whence {
	case io.SeekStart:
		next = offset
	case io.SeekCurrent:
		next = s.pos + offset
	case io.SeekEnd:
		next = s.size + offset
	default:
		return 0, errors.New("invalid whence")
	}
	if next < 0 {
		return 0, errors.New("negative seek position")
	}
	s.pos = next
	return next, nil
}

// seekOnlyReader implements io.ReadSeeker without io.ReaderAt so tests can
// verify PutReader never installs an unsynchronized rewinding GetBody.
type seekOnlyReader struct {
	data []byte
	pos  int64
}

func (s *seekOnlyReader) Read(p []byte) (int, error) {
	if s.pos >= int64(len(s.data)) {
		return 0, io.EOF
	}
	n := copy(p, s.data[s.pos:])
	s.pos += int64(n)
	return n, nil
}

func (s *seekOnlyReader) Seek(offset int64, whence int) (int64, error) {
	var next int64
	switch whence {
	case io.SeekStart:
		next = offset
	case io.SeekCurrent:
		next = s.pos + offset
	case io.SeekEnd:
		next = int64(len(s.data)) + offset
	default:
		return 0, errors.New("invalid whence")
	}
	if next < 0 {
		return 0, errors.New("negative seek position")
	}
	s.pos = next
	return next, nil
}

func TestSigV4Transport_ConditionalHeadersAndStreamingPutReader(t *testing.T) {
	fixedTime := time.Date(2026, 12, 15, 7, 0, 0, 0, time.UTC)

	// 1. Verify if-match and if-none-match are included in SignedHeaders AND alter signature.
	signHeader := func(hdrName, hdrVal string) (auth string) {
		rt := &objstore.SigV4Transport{
			Config: objstore.SigV4Config{
				AccessKeyID:     "AKIA_COND",
				SecretAccessKey: "SECRET_COND",
				Region:          "us-east-1",
				Now:             func() time.Time { return fixedTime },
			},
			Base: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				auth = req.Header.Get("Authorization")
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     make(http.Header),
					Body:       io.NopCloser(strings.NewReader("")),
				}, nil
			}),
		}
		req, err := http.NewRequest(http.MethodPut, "https://bucket.s3.amazonaws.com/prefix/manifest.json", bytes.NewReader([]byte(`{"ok":true}`)))
		if err != nil {
			t.Fatal(err)
		}
		if hdrName != "" {
			req.Header.Set(hdrName, hdrVal)
		}
		resp, err := rt.RoundTrip(req)
		if err != nil {
			t.Fatalf("RoundTrip: %v", err)
		}
		_ = resp.Body.Close()
		return auth
	}

	authNone := signHeader("", "")
	authINM := signHeader("If-None-Match", "*")
	authIM1 := signHeader("If-Match", `"etag-1"`)
	authIM2 := signHeader("If-Match", `"etag-2"`)

	if !strings.Contains(authINM, "SignedHeaders=host;if-none-match;x-amz-content-sha256;x-amz-date") {
		t.Fatalf("If-None-Match missing from SignedHeaders: %s", authINM)
	}
	if !strings.Contains(authIM1, "SignedHeaders=host;if-match;x-amz-content-sha256;x-amz-date") {
		t.Fatalf("If-Match missing from SignedHeaders: %s", authIM1)
	}
	if authINM == authNone || authIM1 == authNone || authIM1 == authIM2 {
		t.Fatalf("conditional headers must cryptographically alter SigV4 signature:\nnone=%s\ninm =%s\nim1 =%s\nim2 =%s", authNone, authINM, authIM1, authIM2)
	}

	// 2. Verify HTTPBackend.PutReader through SigV4Transport for:
	//    (a) non-seekable reader -> UNSIGNED-PAYLOAD + exact Content-Length
	//    (b) seekable reader <= 16 MiB -> computed SHA-256 hex
	//    (c) seekable reader > 16 MiB -> UNSIGNED-PAYLOAD without heap buffering
	var (
		mu         sync.Mutex
		seenSHA    string
		seenAuth   string
		seenCL     int64
		seenBytes  int64
		seenExpect []byte
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n, err := io.Copy(io.Discard, r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		mu.Lock()
		seenSHA = r.Header.Get("X-Amz-Content-Sha256")
		seenAuth = r.Header.Get("Authorization")
		seenCL = r.ContentLength
		seenBytes = n
		mu.Unlock()
		w.Header().Set("ETag", `"stream-etag"`)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	backend, err := objstore.NewS3SigV4Backend(srv.URL, objstore.SigV4Config{
		AccessKeyID:     "AKIA_STREAM",
		SecretAccessKey: "SECRET_STREAM",
		Region:          "us-east-1",
		Now:             func() time.Time { return fixedTime },
	}, srv.Client(), nil)
	if err != nil {
		t.Fatalf("NewS3SigV4Backend: %v", err)
	}

	ctx := context.Background()

	// (a) Non-seekable stream -> UNSIGNED-PAYLOAD.
	nonSeekPayload := bytes.Repeat([]byte("stream-chunk-"), 1024)
	etag, err := backend.PutReader(ctx, "stream/nonseek.bin", nonSeekableReader{r: bytes.NewReader(nonSeekPayload)}, int64(len(nonSeekPayload)), "application/octet-stream")
	if err != nil || etag != `"stream-etag"` {
		t.Fatalf("non-seekable PutReader: etag=%q err=%v", etag, err)
	}
	mu.Lock()
	if seenSHA != "UNSIGNED-PAYLOAD" || seenCL != int64(len(nonSeekPayload)) || seenBytes != int64(len(nonSeekPayload)) {
		mu.Unlock()
		t.Fatalf("non-seekable PutReader saw sha=%q cl=%d bytes=%d", seenSHA, seenCL, seenBytes)
	}
	if !strings.Contains(seenAuth, "x-amz-content-sha256") {
		mu.Unlock()
		t.Fatalf("non-seekable PutReader auth missing x-amz-content-sha256: %q", seenAuth)
	}
	mu.Unlock()

	// (b) Seekable stream <= 16 MiB -> strict SHA-256 hex.
	seekPayload := []byte("strict-sigv4-seekable-payload-bytes")
	seenExpect = seekPayload
	wantSHA := testSHA256(seenExpect)
	etag, err = backend.PutReader(ctx, "stream/seeksmall.bin", bytes.NewReader(seekPayload), int64(len(seekPayload)), "application/octet-stream")
	if err != nil || etag != `"stream-etag"` {
		t.Fatalf("small seekable PutReader: etag=%q err=%v", etag, err)
	}
	mu.Lock()
	if seenSHA != wantSHA || seenCL != int64(len(seekPayload)) || seenBytes != int64(len(seekPayload)) {
		mu.Unlock()
		t.Fatalf("small seekable PutReader saw sha=%q (want %q) cl=%d bytes=%d", seenSHA, wantSHA, seenCL, seenBytes)
	}
	mu.Unlock()

	// (c) Large seekable stream (> 16 MiB) -> UNSIGNED-PAYLOAD without buffering 17 MiB in heap.
	const largeSize int64 = (16 << 20) + 4096
	etag, err = backend.PutReader(ctx, "stream/seeklarge.bin", &syntheticReadSeeker{size: largeSize}, largeSize, "application/octet-stream")
	if err != nil || etag != `"stream-etag"` {
		t.Fatalf("large seekable PutReader: etag=%q err=%v", etag, err)
	}
	mu.Lock()
	if seenSHA != "UNSIGNED-PAYLOAD" || seenCL != largeSize || seenBytes != largeSize {
		mu.Unlock()
		t.Fatalf("large seekable PutReader saw sha=%q cl=%d bytes=%d want %d", seenSHA, seenCL, seenBytes, largeSize)
	}
	mu.Unlock()

	// (d) Validation: negative size fails closed; nil reader with size==0 succeeds; nil reader with size>0 fails.
	if _, err := backend.PutReader(ctx, "stream/neg.bin", strings.NewReader("x"), -1, "application/octet-stream"); err == nil {
		t.Fatal("expected HTTPBackend.PutReader to fail closed on size < 0")
	}
	if _, err := backend.PutReader(ctx, "stream/nil-nonzero.bin", nil, 5, "application/octet-stream"); err == nil {
		t.Fatal("expected HTTPBackend.PutReader to fail on nil reader with size > 0")
	}
	if etag, err := backend.PutReader(ctx, "stream/empty.bin", nil, 0, "application/octet-stream"); err != nil || etag != `"stream-etag"` {
		t.Fatalf("HTTPBackend.PutReader nil+zero: etag=%q err=%v", etag, err)
	}

	// (e) FSBackend.PutReader also streams accurately and enforces size >= 0.
	fsb, err := objstore.NewFSBackend(t.TempDir())
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}
	if _, err := fsb.PutReader(ctx, "stream/fs-neg.bin", strings.NewReader("x"), -1, ""); err == nil {
		t.Fatal("expected FSBackend.PutReader to fail closed on size < 0")
	}
	if _, err := fsb.PutReader(ctx, "stream/fs-empty.bin", nil, 0, ""); err != nil {
		t.Fatalf("FSBackend.PutReader nil+zero: %v", err)
	}
	fsETag, err := fsb.PutReader(ctx, "stream/fs.bin", nonSeekableReader{r: bytes.NewReader(seekPayload)}, int64(len(seekPayload)), "application/octet-stream")
	if err != nil || fsETag != `"`+wantSHA+`"` {
		t.Fatalf("FSBackend.PutReader: etag=%q (want %q) err=%v", fsETag, `"`+wantSHA+`"`, err)
	}
	fsGot, err := fsb.Get(ctx, "stream/fs.bin")
	if err != nil || !bytes.Equal(fsGot, seekPayload) {
		t.Fatalf("FSBackend.Get after PutReader: got=%q err=%v", fsGot, err)
	}

	// (f) True zero-buffering proof via io.Pipe through SigV4Transport:
	// writer blocks chunk 2 until the HTTP server reads chunk 1 from r.Body.
	// If SigV4Transport or PutReader buffered the whole stream before sending,
	// this would deadlock until context timeout!
	chunk1 := bytes.Repeat([]byte("A"), 32<<10)
	chunk2 := bytes.Repeat([]byte("B"), 32<<10)
	firstChunkReceived := make(chan struct{})
	var pipeSeenSHA string
	pipeSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		pipeSeenSHA = r.Header.Get("X-Amz-Content-Sha256")
		buf := make([]byte, len(chunk1))
		if _, err := io.ReadFull(r.Body, buf); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		close(firstChunkReceived)
		rest, err := io.ReadAll(r.Body)
		if err != nil || !bytes.Equal(buf, chunk1) || !bytes.Equal(rest, chunk2) {
			http.Error(w, "body mismatch", http.StatusBadRequest)
			return
		}
		w.Header().Set("ETag", `"pipe-etag"`)
		w.WriteHeader(http.StatusOK)
	}))
	defer pipeSrv.Close()

	pipeBackend, err := objstore.NewS3SigV4Backend(pipeSrv.URL, objstore.SigV4Config{
		AccessKeyID:     "AKIA_PIPE",
		SecretAccessKey: "SECRET_PIPE",
		Region:          "us-east-1",
		Now:             func() time.Time { return fixedTime },
	}, pipeSrv.Client(), nil)
	if err != nil {
		t.Fatalf("NewS3SigV4Backend pipe: %v", err)
	}
	pr, pw := io.Pipe()
	pipeCtx, pipeCancel := context.WithTimeout(ctx, 5*time.Second)
	defer pipeCancel()
	go func() {
		if _, err := pw.Write(chunk1); err != nil {
			_ = pw.CloseWithError(err)
			return
		}
		select {
		case <-firstChunkReceived:
		case <-pipeCtx.Done():
			_ = pw.CloseWithError(pipeCtx.Err())
			return
		}
		if _, err := pw.Write(chunk2); err != nil {
			_ = pw.CloseWithError(err)
			return
		}
		_ = pw.Close()
	}()
	pipeETag, err := pipeBackend.PutReader(pipeCtx, "stream/pipe.bin", pr, int64(len(chunk1)+len(chunk2)), "application/octet-stream")
	if err != nil || pipeETag != `"pipe-etag"` || pipeSeenSHA != "UNSIGNED-PAYLOAD" {
		t.Fatalf("SigV4 io.Pipe streaming failed: etag=%q sha=%q err=%v", pipeETag, pipeSeenSHA, err)
	}
}

func TestS3Express_ConditionalHeadersAndUnsignedPayloadPreservedAcross403Retry(t *testing.T) {
	baseNow := time.Date(2026, 12, 15, 7, 10, 0, 0, time.UTC)

	type recordedAttempt struct {
		token        string
		auth         string
		ifNoneMatch  string
		ifMatch      string
		contentSHA   string
		bodyLen      int64
		bodySnapshot string
	}

	var (
		mu          sync.Mutex
		createCalls int
		activeToken string
		objects     = make(map[string]s3MockObject)
		attempts    []recordedAttempt
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Path == "/" && r.URL.Query().Has("session") {
			mu.Lock()
			createCalls++
			tok := fmt.Sprintf("express-tok-%d", createCalls)
			activeToken = tok
			mu.Unlock()
			w.Header().Set("Content-Type", "application/xml")
			_, _ = fmt.Fprintf(w, `<CreateSessionResult><Credentials>
<AccessKeyId>ASIA_EXP_%d</AccessKeyId>
<SecretAccessKey>SECRET_EXP_%d</SecretAccessKey>
<SessionToken>%s</SessionToken>
<Expiration>%s</Expiration>
</Credentials></CreateSessionResult>`, createCalls, createCalls, tok, baseNow.Add(5*time.Minute).Format(time.RFC3339))
			return
		}

		body, _ := io.ReadAll(r.Body)
		tok := r.Header.Get("x-amz-s3session-token")

		mu.Lock()
		snap := ""
		if len(body) <= 128 {
			snap = string(body)
		}
		attempts = append(attempts, recordedAttempt{
			token:        tok,
			auth:         r.Header.Get("Authorization"),
			ifNoneMatch:  r.Header.Get("If-None-Match"),
			ifMatch:      r.Header.Get("If-Match"),
			contentSHA:   r.Header.Get("X-Amz-Content-Sha256"),
			bodyLen:      int64(len(body)),
			bodySnapshot: snap,
		})
		wantTok := activeToken
		mu.Unlock()

		if tok != wantTok {
			http.Error(w, "session revoked", http.StatusForbidden)
			return
		}

		key := strings.TrimPrefix(r.URL.Path, "/")
		if r.Method == http.MethodPut {
			sum := sha256.Sum256(body)
			newETag := `"` + hex.EncodeToString(sum[:]) + `"`
			mu.Lock()
			existing, exists := objects[key]
			if r.Header.Get("If-None-Match") == "*" && exists {
				mu.Unlock()
				w.WriteHeader(http.StatusPreconditionFailed)
				return
			}
			if im := r.Header.Get("If-Match"); im != "" {
				if !exists {
					mu.Unlock()
					w.WriteHeader(http.StatusNotFound)
					return
				}
				if existing.etag != im {
					mu.Unlock()
					w.WriteHeader(http.StatusPreconditionFailed)
					return
				}
			}
			objects[key] = s3MockObject{data: body, etag: newETag}
			mu.Unlock()
			w.Header().Set("ETag", newETag)
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusMethodNotAllowed)
	}))
	defer srv.Close()

	backend, err := objstore.NewS3ExpressBackend(objstore.S3ExpressConfig{
		Bucket:          "my-bucket--usw2-az1--x-s3",
		Region:          "us-west-2",
		AccessKeyID:     "AKIA_IAM",
		SecretAccessKey: "SECRET_IAM",
		EndpointURL:     srv.URL,
		Now:             func() time.Time { return baseNow },
	}, srv.Client(), nil)
	if err != nil {
		t.Fatalf("NewS3ExpressBackend: %v", err)
	}

	ctx := context.Background()
	// Prime session 1.
	if err := backend.Put(ctx, "prime", []byte("ok"), "text/plain"); err != nil {
		t.Fatalf("prime Put: %v", err)
	}

	// 1. Revoke session -> PutIfAbsent must replay with If-None-Match: * preserved and signed!
	mu.Lock()
	activeToken = "revoked-1"
	attempts = nil
	mu.Unlock()

	etag1, err := backend.PutIfAbsent(ctx, "cas/express.json", []byte(`{"gen":1}`), "application/json")
	if err != nil {
		t.Fatalf("S3Express PutIfAbsent across 403 failed: %v", err)
	}
	mu.Lock()
	if len(attempts) != 2 {
		mu.Unlock()
		t.Fatalf("PutIfAbsent attempts=%d want 2", len(attempts))
	}
	for i, a := range attempts {
		if a.ifNoneMatch != "*" || !strings.Contains(a.auth, "if-none-match") {
			mu.Unlock()
			t.Fatalf("PutIfAbsent attempt %d lost If-None-Match or signature: %+v", i, a)
		}
		if a.bodySnapshot != `{"gen":1}` {
			mu.Unlock()
			t.Fatalf("PutIfAbsent attempt %d body=%q", i, a.bodySnapshot)
		}
	}
	mu.Unlock()

	// 2. Revoke session -> PutIfMatch must replay with If-Match: <etag1> preserved and signed!
	mu.Lock()
	activeToken = "revoked-2"
	attempts = nil
	mu.Unlock()

	etag2, err := backend.PutIfMatch(ctx, "cas/express.json", []byte(`{"gen":2}`), "application/json", etag1)
	if err != nil || etag2 == "" || etag2 == etag1 {
		t.Fatalf("S3Express PutIfMatch across 403 failed: etag2=%q err=%v", etag2, err)
	}
	mu.Lock()
	if len(attempts) != 2 {
		mu.Unlock()
		t.Fatalf("PutIfMatch attempts=%d want 2", len(attempts))
	}
	for i, a := range attempts {
		if a.ifMatch != etag1 || !strings.Contains(a.auth, "if-match") {
			mu.Unlock()
			t.Fatalf("PutIfMatch attempt %d lost If-Match or signature: %+v", i, a)
		}
		if a.bodySnapshot != `{"gen":2}` {
			mu.Unlock()
			t.Fatalf("PutIfMatch attempt %d body=%q", i, a.bodySnapshot)
		}
	}
	mu.Unlock()

	// 3. Non-seekable streaming PutReader on S3Express preserves UNSIGNED-PAYLOAD!
	mu.Lock()
	attempts = nil
	mu.Unlock()
	streamData := []byte("non-seekable-express-stream-body")
	if _, err := backend.PutReader(ctx, "stream/express-nonseek.bin", nonSeekableReader{r: bytes.NewReader(streamData)}, int64(len(streamData)), "application/octet-stream"); err != nil {
		t.Fatalf("S3Express non-seekable PutReader: %v", err)
	}
	mu.Lock()
	if len(attempts) != 1 || attempts[0].contentSHA != "UNSIGNED-PAYLOAD" || attempts[0].bodySnapshot != string(streamData) {
		mu.Unlock()
		t.Fatalf("S3Express non-seekable PutReader lost UNSIGNED-PAYLOAD: %+v", attempts)
	}
	mu.Unlock()

	// 4. True zero-buffering proof via io.Pipe through S3ExpressBackend:
	// writer blocks chunk 2 until the server reads chunk 1, proving neither
	// PutReader nor s3ExpressTransport buffers the full payload in RAM and
	// UNSIGNED-PAYLOAD is preserved.
	chunk1 := bytes.Repeat([]byte("E"), 32<<10)
	chunk2 := bytes.Repeat([]byte("X"), 32<<10)
	expressFirstSeen := make(chan struct{})
	var expressPipeSHA string
	pipeSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Path == "/" && r.URL.Query().Has("session") {
			w.Header().Set("Content-Type", "application/xml")
			_, _ = fmt.Fprintf(w, `<CreateSessionResult><Credentials>
<AccessKeyId>ASIA_PIPE</AccessKeyId>
<SecretAccessKey>SECRET_PIPE</SecretAccessKey>
<SessionToken>pipe-express-tok</SessionToken>
<Expiration>%s</Expiration>
</Credentials></CreateSessionResult>`, baseNow.Add(5*time.Minute).Format(time.RFC3339))
			return
		}
		if r.Header.Get("x-amz-s3session-token") != "pipe-express-tok" {
			http.Error(w, "bad token", http.StatusForbidden)
			return
		}
		expressPipeSHA = r.Header.Get("X-Amz-Content-Sha256")
		buf := make([]byte, len(chunk1))
		if _, err := io.ReadFull(r.Body, buf); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		close(expressFirstSeen)
		rest, err := io.ReadAll(r.Body)
		if err != nil || !bytes.Equal(buf, chunk1) || !bytes.Equal(rest, chunk2) {
			http.Error(w, "body mismatch", http.StatusBadRequest)
			return
		}
		w.Header().Set("ETag", `"express-pipe-etag"`)
		w.WriteHeader(http.StatusOK)
	}))
	defer pipeSrv.Close()

	pipeExpress, err := objstore.NewS3ExpressBackend(objstore.S3ExpressConfig{
		Bucket:          "my-bucket--usw2-az1--x-s3",
		Region:          "us-west-2",
		AccessKeyID:     "AKIA_IAM",
		SecretAccessKey: "SECRET_IAM",
		EndpointURL:     pipeSrv.URL,
		Now:             func() time.Time { return baseNow },
	}, pipeSrv.Client(), nil)
	if err != nil {
		t.Fatalf("NewS3ExpressBackend pipe: %v", err)
	}
	epr, epw := io.Pipe()
	pipeCtx, pipeCancel := context.WithTimeout(ctx, 5*time.Second)
	defer pipeCancel()
	go func() {
		if _, err := epw.Write(chunk1); err != nil {
			_ = epw.CloseWithError(err)
			return
		}
		select {
		case <-expressFirstSeen:
		case <-pipeCtx.Done():
			_ = epw.CloseWithError(pipeCtx.Err())
			return
		}
		if _, err := epw.Write(chunk2); err != nil {
			_ = epw.CloseWithError(err)
			return
		}
		_ = epw.Close()
	}()
	ePipeETag, err := pipeExpress.PutReader(pipeCtx, "stream/express-pipe.bin", epr, int64(len(chunk1)+len(chunk2)), "application/octet-stream")
	if err != nil || ePipeETag != `"express-pipe-etag"` || expressPipeSHA != "UNSIGNED-PAYLOAD" {
		t.Fatalf("S3Express io.Pipe streaming failed: etag=%q sha=%q err=%v", ePipeETag, expressPipeSHA, err)
	}

	// 5. Large ReaderAt (>16 MiB) PutReader with UNSIGNED-PAYLOAD across 403 session refresh!
	mu.Lock()
	activeToken = "revoked-3"
	attempts = nil
	mu.Unlock()
	const largeSize int64 = (16 << 20) + 1024
	if _, err := backend.PutReader(ctx, "stream/express-large.bin", &syntheticReadSeeker{size: largeSize}, largeSize, "application/octet-stream"); err != nil {
		t.Fatalf("S3Express large ReaderAt PutReader across 403 failed: %v", err)
	}
	mu.Lock()
	if len(attempts) != 2 {
		mu.Unlock()
		t.Fatalf("large PutReader attempts=%d want 2", len(attempts))
	}
	for i, a := range attempts {
		if a.contentSHA != "UNSIGNED-PAYLOAD" || a.bodyLen != largeSize {
			mu.Unlock()
			t.Fatalf("large PutReader attempt %d lost UNSIGNED-PAYLOAD or bodyLen: %+v", i, a)
		}
	}
	mu.Unlock()

	// 6. Seek-only reader (io.ReadSeeker without io.ReaderAt) must NOT install
	// an unsynchronized rewinding GetBody, so 403 is returned rather than racing.
	mu.Lock()
	activeToken = "revoked-4"
	attempts = nil
	mu.Unlock()
	seekOnlyPayload := []byte("seek-only-no-readerat")
	if _, err := backend.PutReader(ctx, "stream/express-seekonly.bin", &seekOnlyReader{data: seekOnlyPayload}, int64(len(seekOnlyPayload)), "application/octet-stream"); err == nil {
		t.Fatal("expected seek-only PutReader without io.ReaderAt not to auto-replay 403")
	}
	mu.Lock()
	if len(attempts) != 1 {
		mu.Unlock()
		t.Fatalf("seek-only PutReader attempts=%d want 1 (no unsynchronized replay)", len(attempts))
	}
	mu.Unlock()
}

type slowChunkReaderAt struct {
	data []byte
	pos  int64
}

func (s *slowChunkReaderAt) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, errors.New("negative offset")
	}
	if off >= int64(len(s.data)) {
		return 0, io.EOF
	}
	// Limit chunk size so attempt 1's HTTP writer goroutine is still actively
	// reading while the server sends an early 403 response.
	if len(p) > 4096 {
		p = p[:4096]
	}
	n := copy(p, s.data[off:])
	if off+int64(n) >= int64(len(s.data)) {
		return n, io.EOF
	}
	return n, nil
}

func (s *slowChunkReaderAt) Read([]byte) (int, error) {
	return 0, errors.New("unexpected sequential Read on io.ReaderAt+io.Seeker")
}

func (s *slowChunkReaderAt) Seek(offset int64, whence int) (int64, error) {
	var next int64
	switch whence {
	case io.SeekStart:
		next = offset
	case io.SeekCurrent:
		next = s.pos + offset
	case io.SeekEnd:
		next = int64(len(s.data)) + offset
	default:
		return 0, errors.New("invalid whence")
	}
	if next < 0 {
		return 0, errors.New("negative seek position")
	}
	s.pos = next
	return next, nil
}

func TestS3Express_PutReader_Early403ConcurrentReaderAtReplay(t *testing.T) {
	baseNow := time.Date(2026, 12, 15, 7, 15, 0, 0, time.UTC)
	payload := bytes.Repeat([]byte("readerat-race-free-replay-"), 4096) // ~106 KiB
	wantETag := `"` + testSHA256(payload) + `"`

	var (
		mu          sync.Mutex
		createCalls int
		activeToken string
		putCalls    int
		committed   []byte
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Path == "/" && r.URL.Query().Has("session") {
			mu.Lock()
			createCalls++
			tok := fmt.Sprintf("early403-tok-%d", createCalls)
			activeToken = tok
			mu.Unlock()
			w.Header().Set("Content-Type", "application/xml")
			_, _ = fmt.Fprintf(w, `<CreateSessionResult><Credentials>
<AccessKeyId>ASIA_E403_%d</AccessKeyId>
<SecretAccessKey>SECRET_E403_%d</SecretAccessKey>
<SessionToken>%s</SessionToken>
<Expiration>%s</Expiration>
</Credentials></CreateSessionResult>`, createCalls, createCalls, tok, baseNow.Add(5*time.Minute).Format(time.RFC3339))
			return
		}
		mu.Lock()
		putCalls++
		callNo := putCalls
		wantTok := activeToken
		mu.Unlock()

		// Return an immediate 403 on attempt 1 WITHOUT draining r.Body so the
		// transport's write loop is still reading attempt 1 concurrently when
		// s3ExpressTransport builds attempt 2 via req.GetBody!
		if r.Header.Get("x-amz-s3session-token") != wantTok || callNo == 1 {
			w.Header().Set("Connection", "close")
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte("early 403"))
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		mu.Lock()
		committed = body
		mu.Unlock()
		w.Header().Set("ETag", `"`+testSHA256(body)+`"`)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	backend, err := objstore.NewS3ExpressBackend(objstore.S3ExpressConfig{
		Bucket:          "my-bucket--usw2-az1--x-s3",
		Region:          "us-west-2",
		AccessKeyID:     "AKIA_IAM",
		SecretAccessKey: "SECRET_IAM",
		EndpointURL:     srv.URL,
		Now:             func() time.Time { return baseNow },
	}, srv.Client(), nil)
	if err != nil {
		t.Fatalf("NewS3ExpressBackend: %v", err)
	}

	readerAtSeeker := &slowChunkReaderAt{data: payload}
	etag, err := backend.PutReader(context.Background(), "early/replay.bin", readerAtSeeker, int64(len(payload)), "application/octet-stream")
	if err != nil {
		t.Fatalf("PutReader early 403 replay failed: %v", err)
	}
	if etag != wantETag {
		t.Fatalf("PutReader etag=%q want %q", etag, wantETag)
	}
	if curPos, seekErr := readerAtSeeker.Seek(0, io.SeekCurrent); seekErr != nil || curPos != int64(len(payload)) {
		t.Fatalf("expected PutReader to advance seeker cursor to %d, got pos=%d err=%v", len(payload), curPos, seekErr)
	}
	mu.Lock()
	gotCalls := putCalls
	gotBody := committed
	mu.Unlock()
	if gotCalls != 2 || !bytes.Equal(gotBody, payload) {
		t.Fatalf("PutReader early 403 mismatch: calls=%d bodyMatch=%v", gotCalls, bytes.Equal(gotBody, payload))
	}
}

type readerAtWithoutSeeker struct {
	data []byte
	pos  int
}

func (r *readerAtWithoutSeeker) Read(p []byte) (int, error) {
	if r.pos >= len(r.data) {
		return 0, io.EOF
	}
	n := copy(p, r.data[r.pos:])
	r.pos += n
	return n, nil
}

func (r *readerAtWithoutSeeker) ReadAt(p []byte, off int64) (int, error) {
	return 0, errors.New("unexpected ReadAt on non-Seeker io.ReaderAt")
}

func TestPutReader_ConsecutiveSequentialConsumption(t *testing.T) {
	ctx := context.Background()

	s3Mock := newS3MockServer()
	srv := httptest.NewServer(s3Mock)
	defer srv.Close()
	hb := objstore.NewHTTPBackend(srv.URL, srv.Client(), nil)

	fsb, err := objstore.NewFSBackend(t.TempDir())
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}
	mb := objstore.NewMemoryBackend()

	type putReaderGetter interface {
		objstore.Backend
		objstore.StreamingPutBackend
	}
	for _, tc := range []struct {
		name string
		b    putReaderGetter
	}{
		{name: "HTTPBackend", b: hb},
		{name: "FSBackend", b: fsb},
		{name: "MemoryBackend", b: mb},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Consecutive PutReader calls on one *bytes.Reader MUST upload "abc" then "def".
			br := bytes.NewReader([]byte("abcdef"))
			if _, err := tc.b.PutReader(ctx, "seq/part1", br, 3, "text/plain"); err != nil {
				t.Fatalf("PutReader part1: %v", err)
			}
			if _, err := tc.b.PutReader(ctx, "seq/part2", br, 3, "text/plain"); err != nil {
				t.Fatalf("PutReader part2: %v", err)
			}
			got1, err := tc.b.Get(ctx, "seq/part1")
			if err != nil || string(got1) != "abc" {
				t.Fatalf("part1 got=%q err=%v want abc", got1, err)
			}
			got2, err := tc.b.Get(ctx, "seq/part2")
			if err != nil || string(got2) != "def" {
				t.Fatalf("part2 got=%q err=%v want def", got2, err)
			}

			// io.ReaderAt without io.Seeker MUST fall back to sequential Read.
			noSeek := &readerAtWithoutSeeker{data: []byte("abcdef")}
			if _, err := tc.b.PutReader(ctx, "seq/noseek1", noSeek, 3, "text/plain"); err != nil {
				t.Fatalf("PutReader noseek1: %v", err)
			}
			if _, err := tc.b.PutReader(ctx, "seq/noseek2", noSeek, 3, "text/plain"); err != nil {
				t.Fatalf("PutReader noseek2: %v", err)
			}
			gotNS1, err := tc.b.Get(ctx, "seq/noseek1")
			if err != nil || string(gotNS1) != "abc" {
				t.Fatalf("noseek1 got=%q err=%v want abc", gotNS1, err)
			}
			gotNS2, err := tc.b.Get(ctx, "seq/noseek2")
			if err != nil || string(gotNS2) != "def" {
				t.Fatalf("noseek2 got=%q err=%v want def", gotNS2, err)
			}
		})
	}
}

func TestHTTPBackend_ConditionalPutRequiresETagHeader(t *testing.T) {
	ctx := context.Background()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.WriteHeader(http.StatusOK) // intentionally omit ETag header
	}))
	defer srv.Close()

	hb := objstore.NewHTTPBackend(srv.URL, srv.Client(), nil)
	// Unconditional Put still succeeds when server omits ETag.
	if err := hb.Put(ctx, "uncond", []byte("ok"), "text/plain"); err != nil {
		t.Fatalf("unconditional Put without ETag failed: %v", err)
	}
	// Conditional PutIfAbsent and PutIfMatch MUST fail when 2xx omits ETag.
	if _, err := hb.PutIfAbsent(ctx, "cond-absent", []byte("ok"), "text/plain"); err == nil || !strings.Contains(err.Error(), "ETag") {
		t.Fatalf("PutIfAbsent without ETag err=%v, want error mentioning ETag", err)
	}
	if _, err := hb.PutIfMatch(ctx, "cond-match", []byte("ok"), "text/plain", `"e1"`); err == nil || !strings.Contains(err.Error(), "ETag") {
		t.Fatalf("PutIfMatch without ETag err=%v, want error mentioning ETag", err)
	}
}

func TestHTTPBackend_RejectsPUTRedirectToGETAndCrossOriginSigV4(t *testing.T) {
	ctx := context.Background()

	// 1. 302 redirect converting PUT -> GET returning 200 MUST fail on Put,
	//    PutIfAbsent, PutIfMatch, and PutReader (and never issue the GET).
	var getTargetHits atomic.Int32
	redirSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/get-target" {
			getTargetHits.Add(1)
			w.Header().Set("ETag", `"fake-get-etag"`)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("ok"))
			return
		}
		if r.Method == http.MethodPut {
			http.Redirect(w, r, "/get-target", http.StatusFound)
			return
		}
		w.WriteHeader(http.StatusMethodNotAllowed)
	}))
	defer redirSrv.Close()

	hb := objstore.NewHTTPBackend(redirSrv.URL, redirSrv.Client(), nil)
	if err := hb.Put(ctx, "k1", []byte("v1"), "text/plain"); err == nil {
		t.Fatal("expected Put to reject 302 PUT->GET redirect")
	}
	if _, err := hb.PutIfAbsent(ctx, "k2", []byte("v2"), "text/plain"); err == nil {
		t.Fatal("expected PutIfAbsent to reject 302 PUT->GET redirect")
	}
	if _, err := hb.PutIfMatch(ctx, "k3", []byte("v3"), "text/plain", `"e1"`); err == nil {
		t.Fatal("expected PutIfMatch to reject 302 PUT->GET redirect")
	}
	if _, err := hb.PutReader(ctx, "k4", strings.NewReader("v4"), 2, "text/plain"); err == nil {
		t.Fatal("expected PutReader to reject 302 PUT->GET redirect")
	}
	if hits := getTargetHits.Load(); hits != 0 {
		t.Fatalf("redirected GET endpoint should receive 0 hits, got %d", hits)
	}

	// 2. Cross-origin redirect MUST be refused by NewS3SigV4Backend and
	//    NewS3ExpressBackend so Authorization / session tokens never leak.
	var foreignHits atomic.Int32
	foreignSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		foreignHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer foreignSrv.Close()

	baseNow := time.Date(2026, 12, 15, 7, 20, 0, 0, time.UTC)
	originSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Path == "/" && r.URL.Query().Has("session") {
			w.Header().Set("Content-Type", "application/xml")
			_, _ = fmt.Fprintf(w, `<CreateSessionResult><Credentials>
<AccessKeyId>ASIA_REDIR</AccessKeyId>
<SecretAccessKey>SECRET_REDIR</SecretAccessKey>
<SessionToken>secret-express-tok</SessionToken>
<Expiration>%s</Expiration>
</Credentials></CreateSessionResult>`, baseNow.Add(5*time.Minute).Format(time.RFC3339))
			return
		}
		http.Redirect(w, r, foreignSrv.URL+"/stolen", http.StatusTemporaryRedirect)
	}))
	defer originSrv.Close()

	sigBackend, err := objstore.NewS3SigV4Backend(originSrv.URL, objstore.SigV4Config{
		AccessKeyID:     "AKIA_SECRET",
		SecretAccessKey: "SECRET_KEY",
		SessionToken:    "sts-secret-token",
		Region:          "us-east-1",
		Now:             func() time.Time { return baseNow },
	}, originSrv.Client(), nil)
	if err != nil {
		t.Fatalf("NewS3SigV4Backend: %v", err)
	}
	if _, err := sigBackend.Get(ctx, "secret-obj"); err == nil || !strings.Contains(err.Error(), "cross-origin") {
		t.Fatalf("expected SigV4 Get cross-origin redirect refusal, got %v", err)
	}
	if _, err := sigBackend.PutIfAbsent(ctx, "secret-put", []byte("x"), "text/plain"); err == nil || !strings.Contains(err.Error(), "cross-origin") {
		t.Fatalf("expected SigV4 PutIfAbsent cross-origin redirect refusal, got %v", err)
	}

	expBackend, err := objstore.NewS3ExpressBackend(objstore.S3ExpressConfig{
		Bucket:          "my-bucket--usw2-az1--x-s3",
		Region:          "us-west-2",
		AccessKeyID:     "AKIA_IAM",
		SecretAccessKey: "SECRET_IAM",
		EndpointURL:     originSrv.URL,
		Now:             func() time.Time { return baseNow },
	}, originSrv.Client(), nil)
	if err != nil {
		t.Fatalf("NewS3ExpressBackend: %v", err)
	}
	if _, err := expBackend.Get(ctx, "secret-obj"); err == nil || !strings.Contains(err.Error(), "cross-origin") {
		t.Fatalf("expected S3Express Get cross-origin redirect refusal, got %v", err)
	}

	// Plain HTTPBackend with Bearer header must ALSO refuse cross-origin
	// redirects on Get and List (without mutating caller's http.Client), and
	// plain PUT without headers must refuse cross-origin redirects too.
	bearerBackend := objstore.NewHTTPBackend(originSrv.URL, originSrv.Client(), map[string]string{
		"Authorization": "Bearer super-secret-token",
	})
	if _, err := bearerBackend.Get(ctx, "secret-obj"); err == nil || !strings.Contains(err.Error(), "cross-origin") {
		t.Fatalf("expected bearer HTTPBackend Get cross-origin redirect refusal, got %v", err)
	}
	if _, err := bearerBackend.List(ctx, "", "", 10); err == nil || !strings.Contains(err.Error(), "cross-origin") {
		t.Fatalf("expected bearer HTTPBackend List cross-origin redirect refusal, got %v", err)
	}
	plainPutBackend := objstore.NewHTTPBackend(originSrv.URL, originSrv.Client(), nil)
	if err := plainPutBackend.Put(ctx, "k", []byte("v"), "text/plain"); err == nil || !strings.Contains(err.Error(), "cross-origin") {
		t.Fatalf("expected plain HTTPBackend Put cross-origin redirect refusal, got %v", err)
	}
	if hits := foreignHits.Load(); hits != 0 {
		t.Fatalf("foreign origin received %d leaked requests (want 0)", hits)
	}

	// 3. Default-port normalization (https://host -> https://host:443 allowed)
	//    and HTTPS -> HTTP scheme downgrade refusal (CWE-319).
	var downgradeHits atomic.Int32
	portClient := &http.Client{
		Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			if req.URL.Scheme == "http" {
				downgradeHits.Add(1)
				return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(strings.NewReader("leaked")), Request: req}, nil
			}
			switch req.URL.Path {
			case "/norm-port":
				hdr := make(http.Header)
				hdr.Set("Location", "https://bucket.example:443/norm-port-final")
				return &http.Response{StatusCode: http.StatusTemporaryRedirect, Header: hdr, Body: io.NopCloser(strings.NewReader("")), Request: req}, nil
			case "/norm-port-final":
				hdr := make(http.Header)
				hdr.Set("ETag", `"norm-ok"`)
				return &http.Response{StatusCode: http.StatusOK, Header: hdr, Body: io.NopCloser(strings.NewReader("port-normalized")), Request: req}, nil
			case "/downgrade":
				hdr := make(http.Header)
				hdr.Set("Location", "http://bucket.example/downgraded")
				return &http.Response{StatusCode: http.StatusTemporaryRedirect, Header: hdr, Body: io.NopCloser(strings.NewReader("")), Request: req}, nil
			default:
				return &http.Response{StatusCode: http.StatusNotFound, Header: make(http.Header), Body: io.NopCloser(strings.NewReader("")), Request: req}, nil
			}
		}),
	}
	httpsSig, err := objstore.NewS3SigV4Backend("https://bucket.example", objstore.SigV4Config{
		AccessKeyID:     "AKIA_HTTPS",
		SecretAccessKey: "SECRET_HTTPS",
		Region:          "us-east-1",
		Now:             func() time.Time { return baseNow },
	}, portClient, nil)
	if err != nil {
		t.Fatalf("NewS3SigV4Backend https: %v", err)
	}
	normGot, err := httpsSig.Get(ctx, "norm-port")
	if err != nil || string(normGot) != "port-normalized" {
		t.Fatalf("expected https://host -> https://host:443 redirect allowed, got=%q err=%v", normGot, err)
	}
	if _, err := httpsSig.Get(ctx, "downgrade"); err == nil || !strings.Contains(err.Error(), "scheme-changing") {
		t.Fatalf("expected HTTPS->HTTP downgrade refusal, got %v", err)
	}
	if hits := downgradeHits.Load(); hits != 0 {
		t.Fatalf("HTTP downgrade target received %d hits (want 0)", hits)
	}
}

func TestFSBackend_GetRangeDirectAndBoundsChecks(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	writer, err := objstore.NewFSBackend(root)
	if err != nil {
		t.Fatalf("NewFSBackend writer: %v", err)
	}
	payload := bytes.Repeat([]byte("0123456789abcdef"), 1024)
	if err := writer.Put(ctx, "range/blob.bin", payload, "application/octet-stream"); err != nil {
		t.Fatalf("Put: %v", err)
	}

	reader, err := objstore.NewFSBackend(root)
	if err != nil {
		t.Fatalf("NewFSBackend reader: %v", err)
	}
	got, err := reader.GetRange(ctx, "range/blob.bin", 16, 32)
	if err != nil || !bytes.Equal(got, payload[16:48]) {
		t.Fatalf("GetRange mismatch: err=%v len=%d", err, len(got))
	}
	gotEOF, err := reader.GetRange(ctx, "range/blob.bin", int64(len(payload))-10, 100)
	if err != nil || !bytes.Equal(gotEOF, payload[len(payload)-10:]) {
		t.Fatalf("GetRange clipped EOF mismatch: err=%v len=%d", err, len(gotEOF))
	}
	if _, err := reader.GetRange(ctx, "range/blob.bin", int64(len(payload)), 4); !errors.Is(err, objstore.ErrRemoteSnapshotStale) {
		t.Fatalf("GetRange OOB err=%v want ErrRemoteSnapshotStale", err)
	}
	if _, err := reader.GetRange(ctx, "range/missing.bin", 0, 4); !errors.Is(err, objstore.ErrNotFound) {
		t.Fatalf("GetRange missing err=%v want ErrNotFound", err)
	}
	if _, err := reader.GetRangeVerified(ctx, "range/blob.bin", 0, 4, int64(len(payload))+1, ""); !errors.Is(err, objstore.ErrRemoteSnapshotStale) {
		t.Fatalf("GetRangeVerified size mismatch err=%v want ErrRemoteSnapshotStale", err)
	}
	if _, err := reader.GetRangeVerified(ctx, "range/blob.bin", int64(len(payload)), 4, int64(len(payload)), ""); !errors.Is(err, objstore.ErrRemoteSnapshotStale) {
		t.Fatalf("GetRangeVerified OOB err=%v want ErrRemoteSnapshotStale", err)
	}
}

func makeValidTestManifest(snapID string, createdAt time.Time, segs []objstore.RemoteObjectRef, assets []objstore.RemoteObjectRef) *objstore.SnapshotManifest {
	metaHash := testSHA256([]byte("meta-" + snapID))
	return &objstore.SnapshotManifest{
		SchemaVersion:      objstore.SnapshotManifestSchemaVersion,
		SnapshotID:         snapID,
		CreatedAtUTC:       createdAt.UTC().Format(time.RFC3339),
		MetaFile:           fmt.Sprintf("snapshots/%s/meta.tar.zst", snapID),
		MetaSHA256:         metaHash,
		MetaBytes:          128,
		BlockSize:          objstore.DefaultBlockSize,
		RemoteSegments:     segs,
		RemoteColumnAssets: assets,
	}
}

func TestPublishManifestConditional_FencingAndConsensusWatermark(t *testing.T) {
	ctx := context.Background()
	mb := objstore.NewMemoryBackend()
	const prefix = "cluster/part-07"
	t0 := time.Date(2026, 12, 15, 7, 0, 0, 0, time.UTC)

	// 1. Additive consensus watermark fields omit when zero and populate when set.
	plainManifest := makeValidTestManifest("snap-plain", t0, nil, nil)
	plainJSON, err := json.Marshal(plainManifest)
	if err != nil {
		t.Fatalf("marshal plain: %v", err)
	}
	for _, field := range []string{"partition_id", "consensus_epoch", "consensus_term", "consensus_index"} {
		if strings.Contains(string(plainJSON), field) {
			t.Fatalf("zero-value consensus field %q must be omitted from JSON: %s", field, plainJSON)
		}
	}

	// Verify PublishSnapshot populates consensus watermark fields from PublishOptions.
	dbDir := t.TempDir()
	dbOpts := treedb.OptionsFor(treedb.ProfileDurable, dbDir)
	dbOpts.ValueLog.PointerThreshold = 64
	d, err := treedb.Open(dbOpts)
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	if err := d.SetSync([]byte("k1"), bytes.Repeat([]byte("v"), 128)); err != nil {
		_ = d.Close()
		t.Fatalf("SetSync: %v", err)
	}
	pubManifest, err := objstore.PublishSnapshot(ctx, d, dbDir, mb, "wm-test", objstore.PublishOptions{
		SnapshotID:     "snap-wm-1",
		PartitionID:    "part-07",
		ConsensusEpoch: 3,
		ConsensusTerm:  11,
		ConsensusIndex: 4200,
	})
	_ = d.Close()
	if err != nil {
		t.Fatalf("PublishSnapshot with watermark: %v", err)
	}
	if pubManifest.PartitionID != "part-07" || pubManifest.ConsensusEpoch != 3 || pubManifest.ConsensusTerm != 11 || pubManifest.ConsensusIndex != 4200 {
		t.Fatalf("unexpected published watermark fields: %+v", pubManifest)
	}
	rawPub, err := mb.Get(ctx, "wm-test/manifest.json")
	if err != nil {
		t.Fatalf("Get published manifest: %v", err)
	}
	var roundTripped objstore.SnapshotManifest
	if err := json.Unmarshal(rawPub, &roundTripped); err != nil {
		t.Fatalf("Unmarshal published manifest: %v", err)
	}
	if roundTripped.PartitionID != "part-07" || roundTripped.ConsensusEpoch != 3 || roundTripped.ConsensusTerm != 11 || roundTripped.ConsensusIndex != 4200 {
		t.Fatalf("watermark round-trip mismatch: %+v", roundTripped)
	}

	// 2. Competing publishers fencing on initial publish (expectedETag == "").
	const racers = 16
	startCh := make(chan struct{})
	var (
		wg         sync.WaitGroup
		wins       atomic.Int64
		fenced     atomic.Int64
		winETag    string
		winSnapID  string
		winMu      sync.Mutex
		otherErrCh = make(chan error, racers)
	)
	for i := 0; i < racers; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			<-startCh
			snapID := fmt.Sprintf("snap-init-%02d", id)
			m := makeValidTestManifest(snapID, t0, nil, nil)
			m.PartitionID = "part-07"
			m.ConsensusEpoch = 1
			m.ConsensusTerm = uint64(id + 1)
			m.ConsensusIndex = 100
			etag, err := objstore.PublishManifestConditional(ctx, mb, prefix, m, "")
			if err == nil {
				wins.Add(1)
				winMu.Lock()
				winETag = etag
				winSnapID = snapID
				winMu.Unlock()
				return
			}
			if errors.Is(err, objstore.ErrPreconditionFailed) {
				fenced.Add(1)
				return
			}
			otherErrCh <- err
		}(i)
	}
	close(startCh)
	wg.Wait()
	close(otherErrCh)
	for err := range otherErrCh {
		t.Fatalf("unexpected PublishManifestConditional error: %v", err)
	}
	if wins.Load() != 1 || fenced.Load() != racers-1 {
		t.Fatalf("initial fencing wins=%d fenced=%d, want 1 and %d", wins.Load(), fenced.Load(), racers-1)
	}

	// 3. Epoch 2: valid leader advances pointer using winETag; stale writer with winETag is fenced!
	mNext := makeValidTestManifest("snap-epoch-2", t0.Add(time.Minute), nil, nil)
	mNext.PartitionID = "part-07"
	mNext.ConsensusEpoch = 2
	mNext.ConsensusTerm = 20
	mNext.ConsensusIndex = 200
	etag2, err := objstore.PublishManifestConditional(ctx, mb, prefix, mNext, winETag)
	if err != nil || etag2 == "" || etag2 == winETag {
		t.Fatalf("leader advance failed: etag2=%q err=%v", etag2, err)
	}

	mStale := makeValidTestManifest("snap-stale-leader", t0.Add(2*time.Minute), nil, nil)
	mStale.PartitionID = "part-07"
	mStale.ConsensusEpoch = 1
	if _, err := objstore.PublishManifestConditional(ctx, mb, prefix, mStale, winETag); !errors.Is(err, objstore.ErrPreconditionFailed) {
		t.Fatalf("stale writer err=%v, want ErrPreconditionFailed", err)
	}

	// Pointer must still be snap-epoch-2 (not snap-stale-leader or winSnapID).
	rawLive, err := mb.Get(ctx, prefix+"/manifest.json")
	if err != nil {
		t.Fatalf("Get live manifest: %v", err)
	}
	var live objstore.SnapshotManifest
	if err := json.Unmarshal(rawLive, &live); err != nil {
		t.Fatalf("Unmarshal live manifest: %v", err)
	}
	if live.SnapshotID != "snap-epoch-2" || live.ConsensusEpoch != 2 || winSnapID == "" {
		t.Fatalf("unexpected live manifest after stale fencing: %+v", live)
	}

	// 4. Idempotent retry when versioned manifest already exists with IDENTICAL bytes,
	//    plus A -> B -> A rollback MUST increment GCGeneration and never restore an old ETag.
	mInitRollback := makeValidTestManifest(winSnapID, t0, nil, nil)
	mInitRollback.PartitionID = "part-07"
	mInitRollback.ConsensusEpoch = 1
	// Read immutable versioned manifest of winSnapID so bytes match exactly for rollback.
	rawWinVer, err := mb.Get(ctx, prefix+"/snapshots/"+winSnapID+"/manifest.json")
	if err != nil {
		t.Fatalf("Get versioned winSnapID: %v", err)
	}
	if err := json.Unmarshal(rawWinVer, mInitRollback); err != nil {
		t.Fatalf("Unmarshal winSnapID: %v", err)
	}
	etagRollback, err := objstore.PublishManifestConditional(ctx, mb, prefix, mInitRollback, etag2)
	if err != nil || etagRollback == "" || etagRollback == winETag || etagRollback == etag2 {
		t.Fatalf("A->B->A rollback must produce strictly new ETag: win=%q etag2=%q rollback=%q err=%v", winETag, etag2, etagRollback, err)
	}
	rawRolled, _ := mb.Get(ctx, prefix+"/manifest.json")
	var rolledManifest objstore.SnapshotManifest
	_ = json.Unmarshal(rawRolled, &rolledManifest)
	if rolledManifest.GCGeneration < 2 {
		t.Fatalf("expected strictly incremented GCGeneration >= 2 after A->B->A rollback, got %d", rolledManifest.GCGeneration)
	}
	// Stale writer holding winETag MUST still fail with ErrPreconditionFailed even after rollback to winSnapID!
	if _, err := objstore.PublishManifestConditional(ctx, mb, prefix, mStale, winETag); !errors.Is(err, objstore.ErrPreconditionFailed) {
		t.Fatalf("stale writer with pre-rollback winETag err=%v, want ErrPreconditionFailed", err)
	}
	etag2 = etagRollback

	mRetry := makeValidTestManifest("snap-epoch-3", t0.Add(3*time.Minute), nil, nil)
	mRetry.PartitionID = "part-07"
	mRetry.ConsensusEpoch = 3
	mRetryJSON, _ := json.MarshalIndent(mRetry, "", "  ")
	mRetryJSON = append(mRetryJSON, '\n')
	if _, err := mb.PutIfAbsent(ctx, prefix+"/snapshots/snap-epoch-3/manifest.json", mRetryJSON, "application/json"); err != nil {
		t.Fatalf("pre-seed versioned manifest: %v", err)
	}
	etag3, err := objstore.PublishManifestConditional(ctx, mb, prefix, mRetry, etag2)
	if err != nil || etag3 == "" {
		t.Fatalf("idempotent retry of identical versioned manifest failed: etag3=%q err=%v", etag3, err)
	}

	// 5. Conflicting versioned manifest (same SnapshotID, DIFFERENT content) MUST fail closed!
	mConflict := makeValidTestManifest("snap-epoch-3", t0.Add(4*time.Minute), nil, nil)
	mConflict.ConsensusEpoch = 999
	if _, err := objstore.PublishManifestConditional(ctx, mb, prefix, mConflict, etag3); !errors.Is(err, objstore.ErrPreconditionFailed) {
		t.Fatalf("conflicting versioned manifest err=%v, want ErrPreconditionFailed", err)
	}

	// 6. Strict single-component canonical SnapshotID validation rejects backslashes,
	//    slashes, leading/trailing whitespace, ".", "..", and empty IDs.
	for _, badID := range []string{"", " snap1 ", "snap1\t", `group\snap`, "group/snap", ".", ".."} {
		mBad := makeValidTestManifest("valid-placeholder", t0, nil, nil)
		mBad.SnapshotID = badID
		if _, err := objstore.PublishManifestConditional(ctx, mb, prefix, mBad, etag3); err == nil {
			t.Fatalf("expected PublishManifestConditional to reject invalid snapshot_id %q", badID)
		}
	}

	// 7. ConditionalBackend-only wrapper (without Get): expectedETag=="" succeeds,
	//    while expectedETag!="" fails closed with errors.ErrUnsupported so GC lease
	//    verification cannot be bypassed.
	condOnly := conditionalOnlyBackend{cb: objstore.NewMemoryBackend()}
	mInit := makeValidTestManifest("snap-cond-only-1", t0, nil, nil)
	initETag, err := objstore.PublishManifestConditional(ctx, condOnly, "cond-only", mInit, "")
	if err != nil || initETag == "" {
		t.Fatalf("PublishManifestConditional initial without Get: etag=%q err=%v", initETag, err)
	}
	mUpdate := makeValidTestManifest("snap-cond-only-2", t0.Add(time.Minute), nil, nil)
	if _, err := objstore.PublishManifestConditional(ctx, condOnly, "cond-only", mUpdate, initETag); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("PublishManifestConditional update without Get err=%v, want ErrUnsupported", err)
	}
}

type conditionalOnlyBackend struct {
	cb objstore.ConditionalBackend
}

func (c conditionalOnlyBackend) PutIfAbsent(ctx context.Context, key string, data []byte, ct string) (string, error) {
	return c.cb.PutIfAbsent(ctx, key, data, ct)
}

func (c conditionalOnlyBackend) PutIfMatch(ctx context.Context, key string, data []byte, ct, expectedETag string) (string, error) {
	return c.cb.PutIfMatch(ctx, key, data, ct, expectedETag)
}

func TestFSBackend_CrossInstanceConcurrentCASSerialization(t *testing.T) {
	ctx := context.Background()
	realRoot := filepath.Join(t.TempDir(), "bucket-root")
	fb1, err := objstore.NewFSBackend(realRoot)
	if err != nil {
		t.Fatalf("NewFSBackend fb1: %v", err)
	}
	// Construct an independent second FSBackend via a symlink (fallback to cleaned path
	// with trailing slash if symlinks are unsupported).
	aliasRoot := filepath.Join(t.TempDir(), "bucket-symlink")
	if err := os.Symlink(realRoot, aliasRoot); err != nil {
		aliasRoot = realRoot + string(filepath.Separator)
	}
	fb2, err := objstore.NewFSBackend(aliasRoot)
	if err != nil {
		t.Fatalf("NewFSBackend fb2: %v", err)
	}

	const workers = 32
	startCreate := make(chan struct{})
	var (
		wgCreate     sync.WaitGroup
		createWins   atomic.Int64
		createFails  atomic.Int64
		winETag      string
		winMu        sync.Mutex
		unexpectedCh = make(chan error, workers)
	)
	for i := 0; i < workers; i++ {
		wgCreate.Add(1)
		go func(id int) {
			defer wgCreate.Done()
			<-startCreate
			b := fb1
			if id%2 == 1 {
				b = fb2
			}
			etag, err := b.PutIfAbsent(ctx, "shared/cas.json", []byte(fmt.Sprintf("init-%02d", id)), "application/json")
			if err == nil {
				createWins.Add(1)
				winMu.Lock()
				winETag = etag
				winMu.Unlock()
				return
			}
			if errors.Is(err, objstore.ErrPreconditionFailed) {
				createFails.Add(1)
				return
			}
			unexpectedCh <- fmt.Errorf("worker %d PutIfAbsent err: %v", id, err)
		}(i)
	}
	close(startCreate)
	wgCreate.Wait()
	close(unexpectedCh)
	for err := range unexpectedCh {
		t.Fatal(err)
	}
	if createWins.Load() != 1 || createFails.Load() != workers-1 {
		t.Fatalf("cross-instance PutIfAbsent wins=%d fails=%d, want 1 and %d", createWins.Load(), createFails.Load(), workers-1)
	}

	// 5 rounds of 32-goroutine PutIfMatch split across independent fb1 and fb2 instances.
	curETag := winETag
	for round := 0; round < 5; round++ {
		startMatch := make(chan struct{})
		var (
			wgMatch    sync.WaitGroup
			matchWins  atomic.Int64
			matchFails atomic.Int64
			nextETag   string
			roundMu    sync.Mutex
			roundErrs  = make(chan error, workers)
		)
		for i := 0; i < workers; i++ {
			wgMatch.Add(1)
			go func(id int) {
				defer wgMatch.Done()
				<-startMatch
				b := fb1
				if id%2 == 1 {
					b = fb2
				}
				etag, err := b.PutIfMatch(ctx, "shared/cas.json", []byte(fmt.Sprintf("r%02d-w%02d", round, id)), "application/json", curETag)
				if err == nil {
					matchWins.Add(1)
					roundMu.Lock()
					nextETag = etag
					roundMu.Unlock()
					return
				}
				if errors.Is(err, objstore.ErrPreconditionFailed) {
					matchFails.Add(1)
					return
				}
				roundErrs <- fmt.Errorf("round %d worker %d PutIfMatch err: %v", round, id, err)
			}(i)
		}
		close(startMatch)
		wgMatch.Wait()
		close(roundErrs)
		for err := range roundErrs {
			t.Fatal(err)
		}
		if matchWins.Load() != 1 || matchFails.Load() != workers-1 {
			t.Fatalf("round %d cross-instance PutIfMatch wins=%d fails=%d, want 1 and %d", round, matchWins.Load(), matchFails.Load(), workers-1)
		}
		if nextETag == "" || nextETag == curETag {
			t.Fatalf("round %d ETag did not advance: old=%q new=%q", round, curETag, nextETag)
		}
		curETag = nextETag
	}

	// List must never expose internal lock or temp files, and none may remain on disk.
	page, err := fb1.List(ctx, "", "", 100)
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(page.Objects) != 1 || page.Objects[0].Key != "shared/cas.json" {
		t.Fatalf("unexpected List objects: %+v", page.Objects)
	}
	assertNoFSInternalFiles(t, realRoot)
}

func TestFSBackend_StatSizeAndETagAtomicPerVersion(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	writer, err := objstore.NewFSBackend(root)
	if err != nil {
		t.Fatalf("NewFSBackend writer: %v", err)
	}
	// Separate reader instance exercises cold Stat hashing from the opened fd.
	reader, err := objstore.NewFSBackend(root)
	if err != nil {
		t.Fatalf("NewFSBackend reader: %v", err)
	}

	payloadA := bytes.Repeat([]byte("A"), 4096)
	payloadB := bytes.Repeat([]byte("B"), 12288)
	etagA := `"` + testSHA256(payloadA) + `"`
	etagB := `"` + testSHA256(payloadB) + `"`

	if err := writer.Put(ctx, "atomic/obj.bin", payloadA, "application/octet-stream"); err != nil {
		t.Fatalf("initial Put: %v", err)
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	errCh := make(chan error, 16)

	wg.Add(1)
	go func() {
		defer wg.Done()
		defer close(stop)
		for i := 0; i < 120; i++ {
			p := payloadA
			if i%2 == 1 {
				p = payloadB
			}
			if err := writer.Put(ctx, "atomic/obj.bin", p, "application/octet-stream"); err != nil {
				errCh <- err
				return
			}
		}
	}()

	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				meta, err := reader.Stat(ctx, "atomic/obj.bin")
				if err != nil {
					errCh <- err
					return
				}
				matchA := meta.Size == int64(len(payloadA)) && meta.ETag == etagA
				matchB := meta.Size == int64(len(payloadB)) && meta.ETag == etagB
				if !matchA && !matchB {
					errCh <- fmt.Errorf("Stat mixed version metadata: size=%d etag=%q (want A=(%d,%s) or B=(%d,%s))",
						meta.Size, meta.ETag, len(payloadA), etagA, len(payloadB), etagB)
					return
				}
			}
		}()
	}

	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

type failingReader struct {
	prefix []byte
	sent   bool
	err    error
}

func (f *failingReader) Read(p []byte) (int, error) {
	if !f.sent && len(f.prefix) > 0 {
		f.sent = true
		n := copy(p, f.prefix)
		return n, nil
	}
	return 0, f.err
}

func assertNoFSInternalFiles(t *testing.T, root string) {
	t.Helper()
	err := filepath.WalkDir(root, func(p string, d os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			return nil
		}
		base := d.Name()
		if strings.HasPrefix(base, ".objstore-") && strings.HasSuffix(base, ".tmp") {
			t.Fatalf("leaked temporary FSBackend file: %s", p)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk %s: %v", root, err)
	}
}

func TestFSBackend_FailedWritesLeakNoTempOrLockFiles(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	fb, err := objstore.NewFSBackend(root)
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}

	// 1. Failing reader mid-stream in PutReader.
	if _, err := fb.PutReader(ctx, "fail/reader.bin", &failingReader{
		prefix: []byte("partial-bytes"),
		err:    errors.New("simulated read error"),
	}, 1024, "application/octet-stream"); err == nil {
		t.Fatal("expected PutReader error on failing reader")
	}

	// 2. Short reader in PutReader.
	if _, err := fb.PutReader(ctx, "fail/short.bin", strings.NewReader("too-short"), 1024, "application/octet-stream"); err == nil {
		t.Fatal("expected PutReader error on short reader")
	}

	// 3. Failed PutIfAbsent and PutIfMatch.
	if _, err := fb.PutIfAbsent(ctx, "fail/cas.bin", []byte("v1"), ""); err != nil {
		t.Fatalf("initial PutIfAbsent: %v", err)
	}
	if _, err := fb.PutIfAbsent(ctx, "fail/cas.bin", []byte("v2"), ""); !errors.Is(err, objstore.ErrPreconditionFailed) {
		t.Fatalf("expected ErrPreconditionFailed on duplicate PutIfAbsent, got %v", err)
	}
	if _, err := fb.PutIfMatch(ctx, "fail/cas.bin", []byte("v2"), "", `"wrong-etag"`); !errors.Is(err, objstore.ErrPreconditionFailed) {
		t.Fatalf("expected ErrPreconditionFailed on stale PutIfMatch, got %v", err)
	}

	// 4. Failed rename onto an existing non-empty directory.
	if err := fb.Put(ctx, "fail/dir-collision/child.bin", []byte("child"), ""); err != nil {
		t.Fatalf("seed child: %v", err)
	}
	if err := fb.Put(ctx, "fail/dir-collision", []byte("cannot-replace-dir"), ""); err == nil {
		t.Fatal("expected Put error when target path is a non-empty directory")
	}

	assertNoFSInternalFiles(t, root)
}

func TestFSBackend_PutIfMatchRejectsStaleCacheOnInPlaceOverwriteWithRestoredMTime(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	fb, err := objstore.NewFSBackend(root)
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}

	origPayload := []byte("AAAA")
	if err := fb.Put(ctx, "cas/inplace.bin", origPayload, "application/octet-stream"); err != nil {
		t.Fatalf("Put: %v", err)
	}
	meta, err := fb.Stat(ctx, "cas/inplace.bin")
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	origETag := meta.ETag

	fullPath := filepath.Join(root, "cas", "inplace.bin")
	origInfo, err := os.Stat(fullPath)
	if err != nil {
		t.Fatalf("os.Stat: %v", err)
	}
	origMod := origInfo.ModTime()

	// Overwrite the file in-place with same size and restore exact mtime so
	// (inode, size, mtime) matches fb's etagCache entry!
	inPlacePayload := []byte("BBBB")
	f, err := os.OpenFile(fullPath, os.O_WRONLY, 0)
	if err != nil {
		t.Fatalf("OpenFile in-place: %v", err)
	}
	if _, err := f.WriteAt(inPlacePayload, 0); err != nil {
		_ = f.Close()
		t.Fatalf("WriteAt in-place: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("Close in-place: %v", err)
	}
	if err := os.Chtimes(fullPath, origMod, origMod); err != nil {
		t.Fatalf("Chtimes restore: %v", err)
	}

	// PutIfMatch with stale origETag MUST hash the open FD directly and reject!
	if _, err := fb.PutIfMatch(ctx, "cas/inplace.bin", []byte("CCCC"), "application/octet-stream", origETag); !errors.Is(err, objstore.ErrPreconditionFailed) {
		t.Fatalf("PutIfMatch with stale cached ETag after in-place overwrite err=%v, want ErrPreconditionFailed", err)
	}
	got, err := fb.Get(ctx, "cas/inplace.bin")
	if err != nil || !bytes.Equal(got, inPlacePayload) {
		t.Fatalf("file corrupted by stale PutIfMatch: got=%q err=%v want %q", got, err, inPlacePayload)
	}

	// PutIfMatch with the actual on-disk content ETag MUST succeed.
	etagB := `"` + testSHA256(inPlacePayload) + `"`
	if _, err := fb.PutIfMatch(ctx, "cas/inplace.bin", []byte("CCCC"), "application/octet-stream", etagB); err != nil {
		t.Fatalf("PutIfMatch with true on-disk ETag failed: %v", err)
	}
	got2, err := fb.Get(ctx, "cas/inplace.bin")
	if err != nil || string(got2) != "CCCC" {
		t.Fatalf("Get after valid PutIfMatch: got=%q err=%v want CCCC", got2, err)
	}
}

type condStreamNonSeekReader struct {
	r io.Reader
}

func (n condStreamNonSeekReader) Read(p []byte) (int, error) { return n.r.Read(p) }

func TestPutReaderIfAbsent_HTTPBackend(t *testing.T) {
	ctx := context.Background()
	payload := []byte("0123456789abcdef-cond-stream-payload")
	wantETag := `"` + testSHA256(payload) + `"`

	var (
		mu             sync.Mutex
		gotIfNoneMatch []string
		gotPayloadSHA  []string
		redirHits      atomic.Int32
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		gotIfNoneMatch = append(gotIfNoneMatch, r.Header.Get("If-None-Match"))
		gotPayloadSHA = append(gotPayloadSHA, r.Header.Get("X-Amz-Content-Sha256"))
		mu.Unlock()

		switch r.URL.Path {
		case "/ok":
			body, _ := io.ReadAll(r.Body)
			if !bytes.Equal(body, payload) {
				http.Error(w, "body mismatch", http.StatusBadRequest)
				return
			}
			w.Header().Set("ETag", `"`+testSHA256(body)+`"`)
			w.WriteHeader(http.StatusOK)
		case "/missing-etag":
			_, _ = io.Copy(io.Discard, r.Body)
			w.WriteHeader(http.StatusOK)
		case "/precond-412":
			_, _ = io.Copy(io.Discard, r.Body)
			w.WriteHeader(http.StatusPreconditionFailed)
		case "/conflict-409":
			_, _ = io.Copy(io.Discard, r.Body)
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusConflict)
			_, _ = w.Write([]byte(`<Error><Code>ConditionalRequestConflict</Code><Message>conflict</Message></Error>`))
		case "/empty":
			body, _ := io.ReadAll(r.Body)
			if len(body) != 0 || r.ContentLength != 0 {
				http.Error(w, "expected empty body", http.StatusBadRequest)
				return
			}
			w.Header().Set("ETag", `"empty-etag"`)
			w.WriteHeader(http.StatusOK)
		case "/nonseek":
			body, _ := io.ReadAll(r.Body)
			w.Header().Set("ETag", `"`+testSHA256(body)+`"`)
			w.WriteHeader(http.StatusOK)
		case "/redir-src":
			redirHits.Add(1)
			http.Redirect(w, r, "/redir-dst", http.StatusTemporaryRedirect)
		case "/redir-dst":
			body, _ := io.ReadAll(r.Body)
			if !bytes.Equal(body, payload) {
				http.Error(w, "redirect body mismatch", http.StatusBadRequest)
				return
			}
			if r.Header.Get("If-None-Match") != "*" {
				http.Error(w, "missing If-None-Match after 307", http.StatusBadRequest)
				return
			}
			w.Header().Set("ETag", `"`+testSHA256(body)+`"`)
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	hb := objstore.NewHTTPBackend(srv.URL, srv.Client(), nil)
	var _ objstore.ConditionalStreamingPutBackend = hb

	// 1. 200 + ETag
	br := bytes.NewReader(payload)
	etag, err := hb.PutReaderIfAbsent(ctx, "ok", br, int64(len(payload)), "application/octet-stream")
	if err != nil || etag != wantETag {
		t.Fatalf("ok: etag=%q err=%v want %q", etag, err, wantETag)
	}
	if pos, seekErr := br.Seek(0, io.SeekCurrent); seekErr != nil || pos != int64(len(payload)) {
		t.Fatalf("expected seeker cursor advanced to %d, got %d err=%v", len(payload), pos, seekErr)
	}

	// 2. 200 missing ETag error
	if _, err := hb.PutReaderIfAbsent(ctx, "missing-etag", bytes.NewReader(payload), int64(len(payload)), "application/octet-stream"); err == nil || !strings.Contains(err.Error(), "ETag") {
		t.Fatalf("missing-etag: err=%v, want error mentioning ETag", err)
	}

	// 3. 412 -> ErrPreconditionFailed (and seeker cursor must NOT advance)
	br412 := bytes.NewReader(payload)
	if _, err := hb.PutReaderIfAbsent(ctx, "precond-412", br412, int64(len(payload)), "application/octet-stream"); !errors.Is(err, objstore.ErrPreconditionFailed) {
		t.Fatalf("precond-412: err=%v, want ErrPreconditionFailed", err)
	}
	if pos, seekErr := br412.Seek(0, io.SeekCurrent); seekErr != nil || pos != 0 {
		t.Fatalf("expected seeker cursor unchanged on 412, got %d err=%v", pos, seekErr)
	}

	// 4. 409 ConditionalRequestConflict -> ErrPreconditionFailed
	if _, err := hb.PutReaderIfAbsent(ctx, "conflict-409", bytes.NewReader(payload), int64(len(payload)), "application/octet-stream"); !errors.Is(err, objstore.ErrPreconditionFailed) {
		t.Fatalf("conflict-409: err=%v, want ErrPreconditionFailed", err)
	}

	// 5. Short reader fails cleanly
	if _, err := hb.PutReaderIfAbsent(ctx, "ok", bytes.NewReader(payload[:5]), int64(len(payload)), "application/octet-stream"); err == nil {
		t.Fatal("expected short reader error")
	}

	// 6. nil reader + size == 0
	if etag, err := hb.PutReaderIfAbsent(ctx, "empty", nil, 0, "application/octet-stream"); err != nil || etag != `"empty-etag"` {
		t.Fatalf("empty: etag=%q err=%v want %q", etag, err, `"empty-etag"`)
	}

	// 7. Non-seekable reader sends X-Amz-Content-Sha256: UNSIGNED-PAYLOAD
	mu.Lock()
	nonSeekIdx := len(gotPayloadSHA)
	mu.Unlock()
	if etag, err := hb.PutReaderIfAbsent(ctx, "nonseek", condStreamNonSeekReader{r: bytes.NewReader(payload)}, int64(len(payload)), "application/octet-stream"); err != nil || etag != wantETag {
		t.Fatalf("nonseek: etag=%q err=%v want %q", etag, err, wantETag)
	}
	mu.Lock()
	if gotPayloadSHA[nonSeekIdx] != "UNSIGNED-PAYLOAD" {
		t.Fatalf("nonseek X-Amz-Content-Sha256=%q, want UNSIGNED-PAYLOAD", gotPayloadSHA[nonSeekIdx])
	}
	mu.Unlock()

	// 8. ReaderAt + Seeker cursor advance & 307 replay preserving If-None-Match: *
	prefixed := append([]byte("HEAD"), payload...)
	rs307 := bytes.NewReader(prefixed)
	if _, err := rs307.Seek(4, io.SeekStart); err != nil {
		t.Fatalf("Seek(4): %v", err)
	}
	etag, err = hb.PutReaderIfAbsent(ctx, "redir-src", rs307, int64(len(payload)), "application/octet-stream")
	if err != nil || etag != wantETag {
		t.Fatalf("307 replay: etag=%q err=%v want %q", etag, err, wantETag)
	}
	if redirHits.Load() != 1 {
		t.Fatalf("expected 1 redirect hit, got %d", redirHits.Load())
	}
	if pos, seekErr := rs307.Seek(0, io.SeekCurrent); seekErr != nil || pos != int64(len(prefixed)) {
		t.Fatalf("307 replay seeker cursor=%d err=%v, want %d", pos, seekErr, len(prefixed))
	}

	mu.Lock()
	for i, inm := range gotIfNoneMatch {
		if inm != "*" {
			t.Fatalf("request %d had If-None-Match=%q, want *", i, inm)
		}
	}
	mu.Unlock()
}

func TestPutReaderIfAbsent_FSBackend(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	fb, err := objstore.NewFSBackend(root)
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}
	var _ objstore.ConditionalStreamingPutBackend = fb

	payload := []byte("fs-conditional-streaming-object-bytes")
	wantETag := `"` + testSHA256(payload) + `"`

	// 1. Success
	etag, err := fb.PutReaderIfAbsent(ctx, "stream/one.bin", bytes.NewReader(payload), int64(len(payload)), "application/octet-stream")
	if err != nil || etag != wantETag {
		t.Fatalf("PutReaderIfAbsent: etag=%q err=%v want %q", etag, err, wantETag)
	}
	got, err := fb.Get(ctx, "stream/one.bin")
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("Get: got=%q err=%v want %q", got, err, payload)
	}

	// 2. Collision returns ErrPreconditionFailed and preserves original bytes
	if _, err := fb.PutReaderIfAbsent(ctx, "stream/one.bin", bytes.NewReader([]byte("overwrite")), 9, "application/octet-stream"); !errors.Is(err, objstore.ErrPreconditionFailed) {
		t.Fatalf("collision err=%v, want ErrPreconditionFailed", err)
	}
	gotAfter, err := fb.Get(ctx, "stream/one.bin")
	if err != nil || !bytes.Equal(gotAfter, payload) {
		t.Fatalf("collision modified existing object: got=%q err=%v", gotAfter, err)
	}

	// 3. Short reader fails without creating object
	if _, err := fb.PutReaderIfAbsent(ctx, "stream/short.bin", bytes.NewReader([]byte("abc")), 10, "application/octet-stream"); err == nil {
		t.Fatal("expected short reader error")
	}
	if _, err := fb.Stat(ctx, "stream/short.bin"); !errors.Is(err, objstore.ErrNotFound) {
		t.Fatalf("short reader created object: err=%v", err)
	}

	// 4. nil + 0 succeeds
	emptyETag, err := fb.PutReaderIfAbsent(ctx, "stream/empty.bin", nil, 0, "application/octet-stream")
	if err != nil || emptyETag != `"`+testSHA256(nil)+`"` {
		t.Fatalf("empty PutReaderIfAbsent: etag=%q err=%v", emptyETag, err)
	}

	// 5. No leaked .tmp files
	err = filepath.WalkDir(root, func(p string, d os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if !d.IsDir() && strings.HasSuffix(d.Name(), ".tmp") {
			t.Fatalf("leaked temp file: %s", p)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("WalkDir: %v", err)
	}
}

func TestStageIncrementalSnapshot_LargeStreamPreservesSigV4Hash(t *testing.T) {
	// Item 3 (#1860): >16 MiB streamed snapshot uploads must send the exact
	// precomputed SHA-256 digest in X-Amz-Content-Sha256 (never UNSIGNED-PAYLOAD).
	const largeSize = (17 << 20) + 123
	localDir := t.TempDir()
	segDir := filepath.Join(localDir, "leaf_vlog")
	if err := os.MkdirAll(segDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	segData := make([]byte, largeSize)
	for i := range segData {
		segData[i] = byte((i*31 + 7) & 0xff)
	}
	wantSegSHA := testSHA256(segData)
	if err := os.WriteFile(filepath.Join(segDir, "value-l255-000001.log"), segData, 0o644); err != nil {
		t.Fatalf("WriteFile segment: %v", err)
	}
	if err := os.WriteFile(filepath.Join(localDir, "index.db"), []byte("idx"), 0o644); err != nil {
		t.Fatalf("WriteFile index: %v", err)
	}

	var (
		mu             sync.Mutex
		sawLargeUpload bool
		largeHeaderSHA string
		largeBodySHA   string
		rejectReason   string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodHead:
			w.WriteHeader(http.StatusNotFound)
		case http.MethodPut:
			hdrSHA := strings.TrimSpace(r.Header.Get("X-Amz-Content-Sha256"))
			if strings.EqualFold(hdrSHA, "UNSIGNED-PAYLOAD") {
				mu.Lock()
				rejectReason = "rejected UNSIGNED-PAYLOAD for " + r.URL.Path
				mu.Unlock()
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			h := sha256.New()
			n, err := io.Copy(h, r.Body)
			if err != nil {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			bodySHA := hex.EncodeToString(h.Sum(nil))
			if strings.Contains(r.URL.Path, "value-l255-000001.log") {
				mu.Lock()
				sawLargeUpload = true
				largeHeaderSHA = hdrSHA
				largeBodySHA = bodySHA
				mu.Unlock()
			}
			if n != r.ContentLength || !strings.EqualFold(hdrSHA, bodySHA) {
				mu.Lock()
				rejectReason = fmt.Sprintf("digest mismatch path=%s hdr=%q body=%q", r.URL.Path, hdrSHA, bodySHA)
				mu.Unlock()
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			w.Header().Set("ETag", `"`+bodySHA+`"`)
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer srv.Close()

	hb, err := objstore.NewS3SigV4Backend(srv.URL+"/bucket", objstore.SigV4Config{
		AccessKeyID:     "AKIAEXAMPLE",
		SecretAccessKey: "SECRETEXAMPLE",
		Region:          "us-east-1",
		Service:         "s3",
	}, srv.Client(), nil)
	if err != nil {
		t.Fatalf("NewS3SigV4Backend: %v", err)
	}

	manifest, err := objstore.StageIncrementalSnapshot(context.Background(), nil, localDir, hb, "pfx", nil, objstore.PublishOptions{
		SnapshotID:  "snap-large-sigv4",
		Concurrency: 1,
	})
	if err != nil {
		t.Fatalf("StageIncrementalSnapshot: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if rejectReason != "" {
		t.Fatalf("server rejected request: %s", rejectReason)
	}
	if !sawLargeUpload {
		t.Fatal("expected large segment upload")
	}
	if !strings.EqualFold(largeHeaderSHA, wantSegSHA) || !strings.EqualFold(largeBodySHA, wantSegSHA) {
		t.Fatalf("large SHA mismatch hdr=%q body=%q want=%q", largeHeaderSHA, largeBodySHA, wantSegSHA)
	}
	if len(manifest.RemoteSegments) != 1 || manifest.RemoteSegments[0].Bytes != largeSize {
		t.Fatalf("unexpected manifest RemoteSegments: %+v", manifest.RemoteSegments)
	}
}

func TestHTTPBackend_ConditionalRequestConflictWrapsPreconditionFailed(t *testing.T) {
	// Item 8 (#1860): 409 ConditionalRequestConflict must wrap both
	// ErrConditionalRequestConflict and ErrPreconditionFailed; 412 must NOT
	// match ErrConditionalRequestConflict.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "conflict-409") {
			w.WriteHeader(http.StatusConflict)
			_, _ = w.Write([]byte(`<Error><Code>ConditionalRequestConflict</Code></Error>`))
			return
		}
		w.WriteHeader(http.StatusPreconditionFailed)
	}))
	defer srv.Close()

	hb := objstore.NewHTTPBackend(srv.URL, srv.Client(), nil)
	ctx := context.Background()

	_, err409 := hb.PutReaderIfAbsent(ctx, "conflict-409", bytes.NewReader([]byte("x")), 1, "application/octet-stream")
	if !errors.Is(err409, objstore.ErrConditionalRequestConflict) {
		t.Fatalf("409 PutReaderIfAbsent err=%v, want ErrConditionalRequestConflict", err409)
	}
	if !errors.Is(err409, objstore.ErrPreconditionFailed) {
		t.Fatalf("409 PutReaderIfAbsent err=%v, must also wrap ErrPreconditionFailed", err409)
	}

	_, err409b := hb.PutIfAbsent(ctx, "conflict-409", []byte("x"), "application/octet-stream")
	if !errors.Is(err409b, objstore.ErrConditionalRequestConflict) || !errors.Is(err409b, objstore.ErrPreconditionFailed) {
		t.Fatalf("409 PutIfAbsent err=%v, want ErrConditionalRequestConflict wrapping ErrPreconditionFailed", err409b)
	}

	_, err412 := hb.PutReaderIfAbsent(ctx, "precond-412", bytes.NewReader([]byte("x")), 1, "application/octet-stream")
	if !errors.Is(err412, objstore.ErrPreconditionFailed) {
		t.Fatalf("412 PutReaderIfAbsent err=%v, want ErrPreconditionFailed", err412)
	}
	if errors.Is(err412, objstore.ErrConditionalRequestConflict) {
		t.Fatalf("412 PutReaderIfAbsent err=%v must not match ErrConditionalRequestConflict", err412)
	}
}

type cancelAfterOneRead struct {
	cancel context.CancelFunc
	reads  int
}

func (r *cancelAfterOneRead) Read(p []byte) (int, error) {
	if r.reads == 1 {
		r.cancel()
	}
	r.reads++
	for i := range p {
		p[i] = byte(i)
	}
	return len(p), nil
}

func TestFSBackend_CtxCancellationDuringWriteAndStat(t *testing.T) {
	// Item 7 (#1860): writeTempFileReader stops promptly when ctx is canceled
	// between chunks and leaves no leaked .tmp files.
	root := t.TempDir()
	fb, err := objstore.NewFSBackend(root)
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	r := &cancelAfterOneRead{cancel: cancel}
	if _, err := fb.PutReader(ctx, "big.bin", r, 10<<20, "application/octet-stream"); !errors.Is(err, context.Canceled) {
		t.Fatalf("PutReader err=%v, want context.Canceled", err)
	}
	if r.reads > 4 {
		t.Fatalf("PutReader read too many chunks after cancel: %d", r.reads)
	}
	// Pre-canceled Stat returns context.Canceled immediately.
	if _, err := fb.Stat(ctx, "big.bin"); !errors.Is(err, context.Canceled) {
		t.Fatalf("Stat err=%v, want context.Canceled", err)
	}
	_ = filepath.WalkDir(root, func(p string, d os.DirEntry, walkErr error) error {
		if walkErr == nil && !d.IsDir() && strings.HasSuffix(d.Name(), ".tmp") {
			t.Fatalf("leaked temp file: %s", p)
		}
		return nil
	})
}

func TestStageIncrementalSnapshot_MetaArchiveRetryAcceptsHTTP200(t *testing.T) {
	// P2 (#1861): same-ID retry of StageIncrementalSnapshot against an HTTP
	// endpoint that ignores Range and returns HTTP 200 on meta.tar.zst must
	// still succeed via bounded streaming GET verification.
	localDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(localDir, "index.db"), []byte("idx-meta-200"), 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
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
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(b)))
			w.Header().Set("ETag", `"`+testSHA256(b)+`"`)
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
			objects[key] = b
			w.Header().Set("ETag", `"`+testSHA256(b)+`"`)
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			// Intentionally ignore Range header and always return HTTP 200.
			b, ok := objects[key]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(b)))
			w.Header().Set("ETag", `"`+testSHA256(b)+`"`)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(b)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer srv.Close()

	hb := objstore.NewHTTPBackend(srv.URL, srv.Client(), nil)
	ctx := context.Background()
	opts := objstore.PublishOptions{SnapshotID: "snap-meta-200", Concurrency: 1}
	m1, err := objstore.StageIncrementalSnapshot(ctx, nil, localDir, hb, "pfx", nil, opts)
	if err != nil {
		t.Fatalf("first StageIncrementalSnapshot: %v", err)
	}
	m2, err := objstore.StageIncrementalSnapshot(ctx, nil, localDir, hb, "pfx", nil, opts)
	if err != nil {
		t.Fatalf("retry StageIncrementalSnapshot (HTTP 200 on meta GET): %v", err)
	}
	if m1.MetaSHA256 != m2.MetaSHA256 {
		t.Fatalf("MetaSHA256 mismatch: %s != %s", m1.MetaSHA256, m2.MetaSHA256)
	}
}

func TestStageIncrementalSnapshot_HTTPSegmentVerifyAcceptsHTTP200NoETag(t *testing.T) {
	// Item 2 / #5074287536: HTTPBackend staging verification for segments must
	// accept HTTP 200 (ignoring Range) and missing HEAD ETag via bounded
	// streaming GET, binding the GET response ETag directly.
	segData := bytes.Repeat([]byte("H"), (1<<20)+256)
	segSHA := testSHA256(segData)
	localDir := t.TempDir()
	segDir := filepath.Join(localDir, "leaf_vlog")
	if err := os.MkdirAll(segDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	idxData := []byte("idx-http-seg-200")
	if err := os.WriteFile(filepath.Join(localDir, "index.db"), idxData, 0o644); err != nil {
		t.Fatalf("WriteFile index: %v", err)
	}
	if err := os.WriteFile(filepath.Join(segDir, "value-l255-000001.log"), segData, 0o644); err != nil {
		t.Fatalf("WriteFile seg: %v", err)
	}

	var (
		mu      sync.Mutex
		objects = map[string][]byte{
			"pfx/objects/" + segSHA[:2] + "/" + segSHA + "/value-l255-000001.log": segData,
		}
		getETag = `"` + segSHA + `"`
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
			// Omit ETag on HEAD intentionally.
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(b)))
			w.WriteHeader(http.StatusOK)
		case http.MethodPut:
			b, err := io.ReadAll(r.Body)
			if err != nil {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			objects[key] = b
			w.Header().Set("ETag", `"`+testSHA256(b)+`"`)
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			// Always return HTTP 200 ignoring Range.
			b, ok := objects[key]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(b)))
			w.Header().Set("ETag", getETag)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(b)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer srv.Close()

	hb := objstore.NewHTTPBackend(srv.URL, srv.Client(), nil)
	inv := &objstore.SnapshotInventory{
		SchemaVersion: objstore.SnapshotManifestSchemaVersion,
		Files: []objstore.SnapshotFile{
			{Path: "index.db", Bytes: int64(len(idxData)), SHA256: testSHA256(idxData)},
			{Path: "leaf_vlog/value-l255-000001.log", Bytes: int64(len(segData)), SHA256: segSHA},
		},
	}
	manifest, err := objstore.StageIncrementalSnapshot(context.Background(), nil, localDir, hb, "pfx", nil, objstore.PublishOptions{
		SnapshotID:  "snap-http-seg-200",
		Inventory:   inv,
		Concurrency: 1,
	})
	if err != nil {
		t.Fatalf("StageIncrementalSnapshot: %v", err)
	}
	if len(manifest.RemoteSegments) != 1 || manifest.RemoteSegments[0].ETag != getETag {
		t.Fatalf("RemoteSegments=%+v, want ETag=%q from GET", manifest.RemoteSegments, getETag)
	}
}

type transformingCondStreamWrapper struct {
	*objstore.HTTPBackend
	transformed []byte
}

func (w *transformingCondStreamWrapper) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.PutReaderIfAbsent(ctx, key, r, size, contentType)
}

func (w *transformingCondStreamWrapper) PutReaderIfAbsent(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	// Substitute a completely different seekable reader while forwarding ctx
	// unchanged; HTTPBackend must NOT reuse the original file's SHA-256 hint.
	return w.HTTPBackend.PutReaderIfAbsent(ctx, key, bytes.NewReader(w.transformed), int64(len(w.transformed)), contentType)
}

func TestStageIncrementalSnapshot_PrecomputedSHA256IgnoredOnReaderSubstitution(t *testing.T) {
	orig := bytes.Repeat([]byte("O"), 4096)
	transformed := bytes.Repeat([]byte("T"), 4096)
	wantTransformedSHA := testSHA256(transformed)

	localDir := t.TempDir()
	segDir := filepath.Join(localDir, "leaf_vlog")
	if err := os.MkdirAll(segDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(filepath.Join(localDir, "index.db"), []byte("idx"), 0o644); err != nil {
		t.Fatalf("WriteFile index: %v", err)
	}
	if err := os.WriteFile(filepath.Join(segDir, "value-l255-000001.log"), orig, 0o644); err != nil {
		t.Fatalf("WriteFile seg: %v", err)
	}

	var (
		mu         sync.Mutex
		gotSegSHA  string
		bodySegSHA string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodHead:
			w.WriteHeader(http.StatusNotFound)
		case http.MethodPut:
			b, err := io.ReadAll(r.Body)
			if err != nil {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			sha := testSHA256(b)
			if strings.Contains(r.URL.Path, "value-l255-000001.log") {
				mu.Lock()
				gotSegSHA = strings.TrimSpace(r.Header.Get("X-Amz-Content-Sha256"))
				bodySegSHA = sha
				mu.Unlock()
			}
			w.Header().Set("ETag", `"`+sha+`"`)
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer srv.Close()

	hb := objstore.NewHTTPBackend(srv.URL, srv.Client(), nil)
	wrapped := &transformingCondStreamWrapper{
		HTTPBackend: hb,
		transformed: transformed,
	}
	if _, err := objstore.StageIncrementalSnapshot(context.Background(), nil, localDir, wrapped, "pfx", nil, objstore.PublishOptions{
		SnapshotID:  "snap-hint-bound",
		Concurrency: 1,
	}); err != nil {
		t.Fatalf("StageIncrementalSnapshot: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if !strings.EqualFold(gotSegSHA, wantTransformedSHA) || !strings.EqualFold(bodySegSHA, wantTransformedSHA) {
		t.Fatalf("header SHA=%q body SHA=%q, want transformed SHA=%q", gotSegSHA, bodySegSHA, wantTransformedSHA)
	}
}

type wrappedHTTPBackend struct {
	*objstore.HTTPBackend
}

func (w *wrappedHTTPBackend) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.HTTPBackend.GetWithETag(ctx, key)
}
func (w *wrappedHTTPBackend) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.HTTPBackend.OpenGetWithETag(ctx, key)
}

func TestStageIncrementalSnapshot_WrappedHTTP200RangeFallback(t *testing.T) {
	// Item 2 / #5074529100: a wrapped *HTTPBackend (not matching direct
	// *HTTPBackend type assertion) returning HTTP 200 to Range must fall back
	// to a full read and succeed.
	segData := bytes.Repeat([]byte("W"), (1<<20)+128)
	segSHA := testSHA256(segData)
	localDir := t.TempDir()
	segDir := filepath.Join(localDir, "leaf_vlog")
	if err := os.MkdirAll(segDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	idxData := []byte("idx-wrapped-http-200")
	if err := os.WriteFile(filepath.Join(localDir, "index.db"), idxData, 0o644); err != nil {
		t.Fatalf("WriteFile index: %v", err)
	}
	if err := os.WriteFile(filepath.Join(segDir, "value-l255-000001.log"), segData, 0o644); err != nil {
		t.Fatalf("WriteFile seg: %v", err)
	}

	var (
		mu      sync.Mutex
		objects = map[string][]byte{
			"pfx/objects/" + segSHA[:2] + "/" + segSHA + "/value-l255-000001.log": segData,
		}
		segETag = `"` + segSHA + `"`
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
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(b)))
			w.Header().Set("ETag", `"`+testSHA256(b)+`"`)
			w.WriteHeader(http.StatusOK)
		case http.MethodPut:
			b, err := io.ReadAll(r.Body)
			if err != nil {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			objects[key] = b
			w.Header().Set("ETag", `"`+testSHA256(b)+`"`)
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			// Ignore Range header and always return HTTP 200.
			b, ok := objects[key]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(b)))
			w.Header().Set("ETag", `"`+testSHA256(b)+`"`)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(b)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer srv.Close()

	wrapped := &wrappedHTTPBackend{HTTPBackend: objstore.NewHTTPBackend(srv.URL, srv.Client(), nil)}
	inv := &objstore.SnapshotInventory{
		SchemaVersion: objstore.SnapshotManifestSchemaVersion,
		Files: []objstore.SnapshotFile{
			{Path: "index.db", Bytes: int64(len(idxData)), SHA256: testSHA256(idxData)},
			{Path: "leaf_vlog/value-l255-000001.log", Bytes: int64(len(segData)), SHA256: segSHA},
		},
	}
	manifest, err := objstore.StageIncrementalSnapshot(context.Background(), nil, localDir, wrapped, "pfx", nil, objstore.PublishOptions{
		SnapshotID:  "snap-wrapped-http-200",
		Inventory:   inv,
		Concurrency: 1,
	})
	if err != nil {
		t.Fatalf("StageIncrementalSnapshot: %v", err)
	}
	if len(manifest.RemoteSegments) != 1 || manifest.RemoteSegments[0].ETag != segETag {
		t.Fatalf("RemoteSegments=%+v, want ETag %q from OpenGetWithETagRouted", manifest.RemoteSegments, segETag)
	}
}

func TestStageIncrementalSnapshot_MetaConflictWithoutHeadSupport(t *testing.T) {
	// Finding 3 (#5074739042): conflict verification of an existing metadata
	// archive on a wrapped *HTTPBackend must succeed even when HEAD/Stat fails
	// (e.g. HTTP 405 Method Not Allowed) while GET succeeds.
	localDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(localDir, "index.db"), []byte("idx-no-head"), 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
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
			w.WriteHeader(http.StatusMethodNotAllowed)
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
			objects[key] = b
			w.Header().Set("ETag", `"`+testSHA256(b)+`"`)
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			b, ok := objects[key]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(b)))
			w.Header().Set("ETag", `"`+testSHA256(b)+`"`)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(b)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer srv.Close()

	wrapped := &wrappedHTTPBackend{HTTPBackend: objstore.NewHTTPBackend(srv.URL, srv.Client(), nil)}
	ctx := context.Background()
	opts := objstore.PublishOptions{SnapshotID: "snap-meta-no-head", Concurrency: 1}
	m1, err := objstore.StageIncrementalSnapshot(ctx, nil, localDir, wrapped, "pfx", nil, opts)
	if err != nil {
		t.Fatalf("first StageIncrementalSnapshot: %v", err)
	}
	m2, err := objstore.StageIncrementalSnapshot(ctx, nil, localDir, wrapped, "pfx", nil, opts)
	if err != nil {
		t.Fatalf("retry StageIncrementalSnapshot (HEAD 405, GET 200): %v", err)
	}
	if m1.MetaSHA256 != m2.MetaSHA256 {
		t.Fatalf("MetaSHA256 mismatch: %s != %s", m1.MetaSHA256, m2.MetaSHA256)
	}
}

func TestStageIncrementalSnapshot_RejectsUnpinnedSegmentETagOnRangeBackend(t *testing.T) {
	// PRRT_kwDOWSOVKs7JqFsi: staging a range-backed RemoteObjectRef whose
	// verifying GET omits ETag must fail cleanly (even when HEAD sends an ETag),
	// while digest-only metadata archive verification still succeeds without an ETag.
	segData := []byte("unpinned-segment-bytes")
	segSHA := testSHA256(segData)
	idxData := []byte("idx-unpinned-etag")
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
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(b)))
			// Intentionally send an ETag on HEAD while omitting it on GET.
			w.Header().Set("ETag", `"`+testSHA256(b)+`"`)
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
			objects[key] = b
			w.Header().Set("ETag", `"`+testSHA256(b)+`"`)
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			b, ok := objects[key]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(b)))
			// Deliberately omit ETag on GET.
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(b)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer srv.Close()

	hb := objstore.NewHTTPBackend(srv.URL, srv.Client(), nil)
	ctx := context.Background()

	// Seed the segment directly so inventory verification runs via GET.
	segKey := "pfx/objects/" + segSHA[:2] + "/" + segSHA + "/value-l255-000001.log"
	objects[segKey] = segData

	inv := &objstore.SnapshotInventory{
		SchemaVersion: objstore.SnapshotManifestSchemaVersion,
		Files: []objstore.SnapshotFile{
			{Path: "index.db", Bytes: int64(len(idxData)), SHA256: testSHA256(idxData)},
			{Path: "value_vlog/value-l255-000001.log", Bytes: int64(len(segData)), SHA256: segSHA},
		},
	}
	if _, err := objstore.StageIncrementalSnapshot(ctx, nil, localDir, hb, "pfx", nil, objstore.PublishOptions{
		SnapshotID:  "snap-unpinned-seg",
		Inventory:   inv,
		Concurrency: 1,
	}); !errors.Is(err, objstore.ErrPreconditionFailed) {
		t.Fatalf("StageIncrementalSnapshot(segment GET missing ETag) err=%v, want ErrPreconditionFailed", err)
	}

	// Metadata-only retry whose verifying GET omits ETag must still succeed.
	metaOnlyDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(metaOnlyDir, "index.db"), idxData, 0o644); err != nil {
		t.Fatalf("WriteFile metaOnly index.db: %v", err)
	}
	metaOpts := objstore.PublishOptions{SnapshotID: "snap-meta-no-get-etag", Concurrency: 1}
	m1, err := objstore.StageIncrementalSnapshot(ctx, nil, metaOnlyDir, hb, "pfx", nil, metaOpts)
	if err != nil {
		t.Fatalf("first meta-only StageIncrementalSnapshot: %v", err)
	}
	m2, err := objstore.StageIncrementalSnapshot(ctx, nil, metaOnlyDir, hb, "pfx", nil, metaOpts)
	if err != nil {
		t.Fatalf("retry meta-only StageIncrementalSnapshot (GET omits ETag): %v", err)
	}
	if m1.MetaSHA256 != m2.MetaSHA256 {
		t.Fatalf("MetaSHA256 mismatch: %s != %s", m1.MetaSHA256, m2.MetaSHA256)
	}
}

type plainBackendNoETag struct {
	inner *objstore.MemoryBackend
}

func (b *plainBackendNoETag) Put(ctx context.Context, key string, data []byte, contentType string) error {
	return b.inner.Put(ctx, key, data, contentType)
}
func (b *plainBackendNoETag) Get(ctx context.Context, key string) ([]byte, error) {
	return b.inner.Get(ctx, key)
}
func (b *plainBackendNoETag) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	return b.inner.GetRange(ctx, key, offset, length)
}
func (b *plainBackendNoETag) Stat(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	m, err := b.inner.Stat(ctx, key)
	m.ETag = ""
	return m, err
}

func TestStageIncrementalSnapshot_FailoverPlainPrimaryRejectsEmptyETag(t *testing.T) {
	// PRRT_kwDOWSOVKs7Jqlqd / PRRT_kwDOWSOVKs7JrKeu: when the original serving
	// backend is a *FailoverBackend (VerifiedRangeBackend) whose unwrapped
	// primary does NOT implement VerifiedRangeBackend, inventory-backed
	// staging must fail clearly with errors.ErrUnsupported (whether the
	// primary omits ETag or returns a strong ETag).
	segData := []byte("failover-plain-primary-segment")
	segSHA := testSHA256(segData)
	idxData := []byte("idx-failover-plain")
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
	inv := &objstore.SnapshotInventory{
		SchemaVersion: objstore.SnapshotManifestSchemaVersion,
		Files: []objstore.SnapshotFile{
			{Path: "index.db", Bytes: int64(len(idxData)), SHA256: testSHA256(idxData)},
			{Path: "value_vlog/value-l255-000001.log", Bytes: int64(len(segData)), SHA256: segSHA},
		},
	}

	// (a) Plain Backend-only primary omitting ETag.
	primary := &plainBackendNoETag{inner: objstore.NewMemoryBackend()}
	if err := primary.Put(context.Background(), segKey, segData, "application/octet-stream"); err != nil {
		t.Fatalf("seed primary: %v", err)
	}
	fb, err := objstore.NewFailoverBackend(primary, objstore.NewMemoryBackend(), objstore.FailoverOptions{})
	if err != nil {
		t.Fatalf("NewFailoverBackend: %v", err)
	}
	if _, err := objstore.StageIncrementalSnapshot(context.Background(), nil, localDir, fb, "pfx", nil, objstore.PublishOptions{
		SnapshotID:  "snap-fb-plain-primary",
		Inventory:   inv,
		Concurrency: 1,
	}); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("StageIncrementalSnapshot(no-ETag plain primary) err=%v, want errors.ErrUnsupported", err)
	}

	// (b) Plain Backend-only primary returning a strong ETag.
	strongPrimary := &plainBackendStrongETag{inner: objstore.NewMemoryBackend()}
	if err := strongPrimary.Put(context.Background(), segKey, segData, "application/octet-stream"); err != nil {
		t.Fatalf("seed strongPrimary: %v", err)
	}
	fbStrong, err := objstore.NewFailoverBackend(strongPrimary, objstore.NewMemoryBackend(), objstore.FailoverOptions{})
	if err != nil {
		t.Fatalf("NewFailoverBackend(strong): %v", err)
	}
	if _, err := objstore.StageIncrementalSnapshot(context.Background(), nil, localDir, fbStrong, "pfx", nil, objstore.PublishOptions{
		SnapshotID:  "snap-fb-strong-plain-primary",
		Inventory:   inv,
		Concurrency: 1,
	}); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("StageIncrementalSnapshot(strong-ETag plain primary) err=%v, want errors.ErrUnsupported", err)
	}
}

type plainBackendStrongETag struct {
	inner *objstore.MemoryBackend
}

func (b *plainBackendStrongETag) Put(ctx context.Context, key string, data []byte, contentType string) error {
	return b.inner.Put(ctx, key, data, contentType)
}
func (b *plainBackendStrongETag) Get(ctx context.Context, key string) ([]byte, error) {
	return b.inner.Get(ctx, key)
}
func (b *plainBackendStrongETag) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	return b.inner.GetRange(ctx, key, offset, length)
}
func (b *plainBackendStrongETag) Stat(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	return b.inner.Stat(ctx, key)
}

func TestStageIncrementalSnapshot_WeakETagRules(t *testing.T) {
	// PRRT_kwDOWSOVKs7JrKeN / PRRT_kwDOWSOVKs7JrKeh: weak ETags must be rejected
	// for range-backed segment references (on verify or conditional PUT),
	// falling back to a verifying read after weak conditional PUT, while
	// digest-only metadata archive retries remain exempt.
	segData := []byte("weak-etag-segment-payload")
	segSHA := testSHA256(segData)
	idxData := []byte("idx-weak-etag")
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
			{Path: "index.db", Bytes: int64(len(idxData)), SHA256: testSHA256(idxData)},
			{Path: "value_vlog/value-l255-000001.log", Bytes: int64(len(segData)), SHA256: segSHA},
		},
	}

	var (
		mu         sync.Mutex
		objects    = make(map[string][]byte)
		putETag    = `W/"put-weak"`
		getETag    = `W/"get-weak"`
		segGetSeen int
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
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(b)))
			w.Header().Set("ETag", `"`+testSHA256(b)+`"`)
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
			objects[key] = b
			w.Header().Set("ETag", putETag)
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			b, ok := objects[key]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			if key == segKey {
				segGetSeen++
			}
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(b)))
			w.Header().Set("ETag", getETag)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(b)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer srv.Close()

	hb := objstore.NewHTTPBackend(srv.URL, srv.Client(), nil)
	ctx := context.Background()

	// (a) Weak PUT ETag + weak GET ETag -> fails with ErrPreconditionFailed.
	if _, err := objstore.StageIncrementalSnapshot(ctx, nil, localDir, hb, "pfx", nil, objstore.PublishOptions{
		SnapshotID:  "snap-weak-both",
		Inventory:   inv,
		Concurrency: 1,
	}); !errors.Is(err, objstore.ErrPreconditionFailed) {
		t.Fatalf("weak PUT + weak GET err=%v, want ErrPreconditionFailed", err)
	}
	mu.Lock()
	if segGetSeen == 0 {
		mu.Unlock()
		t.Fatalf("expected verifying GET after weak conditional PUT")
	}
	// (b) Existing object whose verifying GET returns weak ETag -> fails.
	objects[segKey] = segData
	mu.Unlock()
	if _, err := objstore.StageIncrementalSnapshot(ctx, nil, localDir, hb, "pfx", nil, objstore.PublishOptions{
		SnapshotID:  "snap-weak-get",
		Inventory:   inv,
		Concurrency: 1,
	}); !errors.Is(err, objstore.ErrPreconditionFailed) {
		t.Fatalf("existing weak GET err=%v, want ErrPreconditionFailed", err)
	}

	// (c) Weak conditional PUT + strong verifying GET -> succeeds and binds GET's strong ETag.
	mu.Lock()
	delete(objects, segKey)
	getETag = `"` + segSHA + `"`
	mu.Unlock()
	m, err := objstore.StageIncrementalSnapshot(ctx, nil, localDir, hb, "pfx", nil, objstore.PublishOptions{
		SnapshotID:  "snap-weak-put-strong-get",
		Inventory:   inv,
		Concurrency: 1,
	})
	if err != nil {
		t.Fatalf("weak PUT + strong GET err=%v, want nil", err)
	}
	if len(m.RemoteSegments) != 1 || m.RemoteSegments[0].ETag != `"`+segSHA+`"` {
		t.Fatalf("RemoteSegments=%+v, want strong ETag %q", m.RemoteSegments, `"`+segSHA+`"`)
	}

	// (d) Digest-only metadata archive retry with weak GET ETag still succeeds.
	metaOnlyDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(metaOnlyDir, "index.db"), idxData, 0o644); err != nil {
		t.Fatalf("WriteFile metaOnly: %v", err)
	}
	mu.Lock()
	getETag = `W/"meta-weak"`
	mu.Unlock()
	metaOpts := objstore.PublishOptions{SnapshotID: "snap-meta-weak-etag", Concurrency: 1}
	m1, err := objstore.StageIncrementalSnapshot(ctx, nil, metaOnlyDir, hb, "pfx", nil, metaOpts)
	if err != nil {
		t.Fatalf("first meta StageIncrementalSnapshot: %v", err)
	}
	m2, err := objstore.StageIncrementalSnapshot(ctx, nil, metaOnlyDir, hb, "pfx", nil, metaOpts)
	if err != nil {
		t.Fatalf("retry meta StageIncrementalSnapshot (weak GET ETag): %v", err)
	}
	if m1.MetaSHA256 != m2.MetaSHA256 {
		t.Fatalf("MetaSHA256 mismatch: %s != %s", m1.MetaSHA256, m2.MetaSHA256)
	}
}

type customVRNoRoutedETag struct {
	inner *objstore.MemoryBackend
}

func (b *customVRNoRoutedETag) Put(ctx context.Context, key string, data []byte, contentType string) error {
	return b.inner.Put(ctx, key, data, contentType)
}
func (b *customVRNoRoutedETag) PutIfAbsent(ctx context.Context, key string, data []byte, contentType string) (string, error) {
	return b.inner.PutIfAbsent(ctx, key, data, contentType)
}
func (b *customVRNoRoutedETag) PutIfMatch(ctx context.Context, key string, data []byte, contentType, expectedETag string) (string, error) {
	return b.inner.PutIfMatch(ctx, key, data, contentType, expectedETag)
}
func (b *customVRNoRoutedETag) Get(ctx context.Context, key string) ([]byte, error) {
	return b.inner.Get(ctx, key)
}
func (b *customVRNoRoutedETag) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	return b.inner.GetRange(ctx, key, offset, length)
}
func (b *customVRNoRoutedETag) GetRangeVerified(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return objstore.RangeResponse{}, errors.ErrUnsupported
}
func (b *customVRNoRoutedETag) Stat(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	return b.inner.Stat(ctx, key)
}

func TestStageIncrementalSnapshot_MetaRetryAllowsCustomVRWithoutRoutedETag(t *testing.T) {
	// PRRT_kwDOWSOVKs7Jqlqh: digest-only metadata archive retries must succeed
	// via plain Get on a custom VerifiedRangeBackend wrapper lacking routed
	// ETag reads, while segment verification still fails closed.
	idxData := []byte("idx-meta-plain-vr")
	localDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(localDir, "index.db"), idxData, 0o644); err != nil {
		t.Fatalf("WriteFile index.db: %v", err)
	}
	b := &customVRNoRoutedETag{inner: objstore.NewMemoryBackend()}
	ctx := context.Background()
	opts := objstore.PublishOptions{SnapshotID: "snap-meta-vr-no-routed", Concurrency: 1}
	m1, err := objstore.StageIncrementalSnapshot(ctx, nil, localDir, b, "pfx", nil, opts)
	if err != nil {
		t.Fatalf("first meta StageIncrementalSnapshot: %v", err)
	}
	m2, err := objstore.StageIncrementalSnapshot(ctx, nil, localDir, b, "pfx", nil, opts)
	if err != nil {
		t.Fatalf("retry meta StageIncrementalSnapshot: %v", err)
	}
	if m1.MetaSHA256 != m2.MetaSHA256 {
		t.Fatalf("MetaSHA256 mismatch: %s != %s", m1.MetaSHA256, m2.MetaSHA256)
	}

	// Segment verification on the same wrapper must still fail closed.
	segData := []byte("seg-vr-no-routed")
	segSHA := testSHA256(segData)
	vlogDir := filepath.Join(localDir, "value_vlog")
	if err := os.MkdirAll(vlogDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(filepath.Join(vlogDir, "value-l255-000001.log"), segData, 0o644); err != nil {
		t.Fatalf("WriteFile seg: %v", err)
	}
	segKey := "pfx/objects/" + segSHA[:2] + "/" + segSHA + "/value-l255-000001.log"
	if err := b.Put(ctx, segKey, segData, "application/octet-stream"); err != nil {
		t.Fatalf("seed seg: %v", err)
	}
	inv := &objstore.SnapshotInventory{
		SchemaVersion: objstore.SnapshotManifestSchemaVersion,
		Files: []objstore.SnapshotFile{
			{Path: "index.db", Bytes: int64(len(idxData)), SHA256: testSHA256(idxData)},
			{Path: "value_vlog/value-l255-000001.log", Bytes: int64(len(segData)), SHA256: segSHA},
		},
	}
	if _, err := objstore.StageIncrementalSnapshot(ctx, nil, localDir, b, "pfx", nil, objstore.PublishOptions{
		SnapshotID:  "snap-seg-vr-no-routed",
		Inventory:   inv,
		Concurrency: 1,
	}); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("StageIncrementalSnapshot(segment) err=%v, want errors.ErrUnsupported", err)
	}
}

func TestFSBackend_OpenGetAndRangeVerified_DetectRestoredMtimeOverwrite(t *testing.T) {
	// PRRT_kwDOWSOVKs7JrlUY: same-size in-place overwrite with restored mtime
	// must NOT return changed bytes under a stale cached ETag.
	root := t.TempDir()
	fsb, err := objstore.NewFSBackend(root)
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}
	ctx := context.Background()
	orig := []byte("0123456789abcdef")
	changed := []byte("fedcba9876543210")
	oldETag, err := fsb.PutIfAbsent(ctx, "seg.log", orig, "application/octet-stream")
	if err != nil {
		t.Fatalf("PutIfAbsent: %v", err)
	}
	// Prime the ETag cache via Stat.
	meta, err := fsb.Stat(ctx, "seg.log")
	if err != nil || meta.ETag != oldETag {
		t.Fatalf("Stat = (%+v, %v), want ETag %q", meta, err, oldETag)
	}
	fullPath := filepath.Join(root, "seg.log")
	origInfo, err := os.Stat(fullPath)
	if err != nil {
		t.Fatalf("os.Stat: %v", err)
	}
	// Same-size in-place overwrite (preserving inode) with restored mtime.
	f, err := os.OpenFile(fullPath, os.O_WRONLY, 0)
	if err != nil {
		t.Fatalf("OpenFile: %v", err)
	}
	if _, err := f.WriteAt(changed, 0); err != nil {
		_ = f.Close()
		t.Fatalf("WriteAt: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := os.Chtimes(fullPath, origInfo.ModTime(), origInfo.ModTime()); err != nil {
		t.Fatalf("Chtimes: %v", err)
	}

	// GetRangeVerified must reject the changed bytes against oldETag.
	if _, err := fsb.GetRangeVerified(ctx, "seg.log", 0, int64(len(orig)), int64(len(orig)), oldETag); !errors.Is(err, objstore.ErrRemoteSnapshotStale) {
		t.Fatalf("GetRangeVerified(oldETag) err=%v, want ErrRemoteSnapshotStale", err)
	}
	// OpenGetWithETag must return the new ETag matching the changed bytes.
	rc, gotETag, err := fsb.OpenGetWithETag(ctx, "seg.log")
	if err != nil {
		t.Fatalf("OpenGetWithETag: %v", err)
	}
	gotBytes, err := io.ReadAll(rc)
	_ = rc.Close()
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	wantETag := `"` + testSHA256(changed) + `"`
	if !bytes.Equal(gotBytes, changed) || gotETag != wantETag {
		t.Fatalf("OpenGetWithETag = (%q, %q), want (%q, %q)", gotBytes, gotETag, changed, wantETag)
	}
}

type opaqueEmbeddedFailover struct {
	*objstore.FailoverBackend
}

type condPlainNonVRBackend struct {
	inner *objstore.MemoryBackend
}

func (b *condPlainNonVRBackend) Put(ctx context.Context, key string, data []byte, contentType string) error {
	return b.inner.Put(ctx, key, data, contentType)
}
func (b *condPlainNonVRBackend) PutIfAbsent(ctx context.Context, key string, data []byte, contentType string) (string, error) {
	return b.inner.PutIfAbsent(ctx, key, data, contentType)
}
func (b *condPlainNonVRBackend) PutIfMatch(ctx context.Context, key string, data []byte, contentType, expectedETag string) (string, error) {
	return b.inner.PutIfMatch(ctx, key, data, contentType, expectedETag)
}
func (b *condPlainNonVRBackend) Get(ctx context.Context, key string) ([]byte, error) {
	return b.inner.Get(ctx, key)
}
func (b *condPlainNonVRBackend) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	return b.inner.GetRange(ctx, key, offset, length)
}
func (b *condPlainNonVRBackend) Stat(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	return b.inner.Stat(ctx, key)
}

func TestStageIncrementalSnapshot_OpaqueEmbeddedFailoverNonVRPrimary(t *testing.T) {
	// PRRT_kwDOWSOVKs7JrurH: PrimarySupportsVerifiedRange promoted through an
	// opaque embedded *FailoverBackend detects a non-VerifiedRangeBackend
	// primary and rejects inventory-backed staging with errors.ErrUnsupported.
	segData := []byte("opaque-fb-non-vr-segment")
	segSHA := testSHA256(segData)
	idxData := []byte("idx-opaque-fb")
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
	primary := &condPlainNonVRBackend{inner: objstore.NewMemoryBackend()}
	fb, err := objstore.NewFailoverBackend(primary, objstore.NewMemoryBackend(), objstore.FailoverOptions{})
	if err != nil {
		t.Fatalf("NewFailoverBackend: %v", err)
	}
	wrapped := opaqueEmbeddedFailover{FailoverBackend: fb}
	if wrapped.PrimarySupportsVerifiedRange() {
		t.Fatalf("expected PrimarySupportsVerifiedRange() == false")
	}
	inv := &objstore.SnapshotInventory{
		SchemaVersion: objstore.SnapshotManifestSchemaVersion,
		Files: []objstore.SnapshotFile{
			{Path: "index.db", Bytes: int64(len(idxData)), SHA256: testSHA256(idxData)},
			{Path: "value_vlog/value-l255-000001.log", Bytes: int64(len(segData)), SHA256: segSHA},
		},
	}
	if _, err := objstore.StageIncrementalSnapshot(context.Background(), nil, localDir, wrapped, "pfx", nil, objstore.PublishOptions{
		SnapshotID:  "snap-opaque-fb-non-vr",
		Inventory:   inv,
		Concurrency: 1,
	}); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("StageIncrementalSnapshot err=%v, want errors.ErrUnsupported", err)
	}
}

type noStreamHTTPWrapper struct {
	*objstore.HTTPBackend
}

func (w noStreamHTTPWrapper) PutReaderIfAbsent(context.Context, string, io.Reader, int64, string) (string, error) {
	return "", errors.ErrUnsupported
}
func (w noStreamHTTPWrapper) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.HTTPBackend.GetWithETag(ctx, key)
}
func (w noStreamHTTPWrapper) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.HTTPBackend.OpenGetWithETag(ctx, key)
}

func TestStageIncrementalSnapshot_ConditionalPutMissingETagVerifiesViaGET(t *testing.T) {
	// PRRT_kwDOWSOVKs7JrurZ: HTTP 2xx conditional PUT committing without ETag
	// returns ErrConditionalPutMissingETag for CAS callers, while
	// inventory-backed staging recovers by verifying stored bytes via GET and
	// binding that read's strong ETag (on both PutReaderIfAbsent and PutIfAbsent).
	segData := []byte("missing-etag-committed-segment")
	segSHA := testSHA256(segData)
	idxData := []byte("idx-missing-put-etag")
	segKey := "pfx/objects/" + segSHA[:2] + "/" + segSHA + "/value-l255-000001.log"
	wantETag := `"` + segSHA + `"`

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
			{Path: "index.db", Bytes: int64(len(idxData)), SHA256: testSHA256(idxData)},
			{Path: "value_vlog/value-l255-000001.log", Bytes: int64(len(segData)), SHA256: segSHA},
		},
	}

	var (
		mu         sync.Mutex
		objects    = make(map[string][]byte)
		segGetSeen int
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
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(b)))
			w.Header().Set("ETag", `"`+testSHA256(b)+`"`)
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
			objects[key] = b
			// Deliberately omit ETag on ALL conditional PUTs (segments, meta.tar.zst, and CAS).
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			b, ok := objects[key]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			if key == segKey {
				segGetSeen++
			}
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(b)))
			w.Header().Set("ETag", `"`+testSHA256(b)+`"`)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(b)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer srv.Close()

	hb := objstore.NewHTTPBackend(srv.URL, srv.Client(), nil)
	ctx := context.Background()

	// Direct CAS caller still receives ErrConditionalPutMissingETag.
	if _, err := hb.PutIfAbsent(ctx, "cas.json", []byte("{}"), "application/json"); !errors.Is(err, objstore.ErrConditionalPutMissingETag) {
		t.Fatalf("PutIfAbsent missing ETag err=%v, want ErrConditionalPutMissingETag", err)
	}
	// Streaming PutReaderIfAbsent path in StageIncrementalSnapshot recovers via GET.
	mStream, err := objstore.StageIncrementalSnapshot(ctx, nil, localDir, hb, "pfx", nil, objstore.PublishOptions{
		SnapshotID:  "snap-missing-etag-stream",
		Inventory:   inv,
		Concurrency: 1,
	})
	if err != nil {
		t.Fatalf("StageIncrementalSnapshot(stream missing ETag): %v", err)
	}
	if len(mStream.RemoteSegments) != 1 || mStream.RemoteSegments[0].ETag != wantETag {
		t.Fatalf("stream RemoteSegments=%+v, want ETag %q", mStream.RemoteSegments, wantETag)
	}
	// Buffered PutIfAbsent fallback path also recovers via GET.
	mu.Lock()
	delete(objects, segKey)
	prevGets := segGetSeen
	mu.Unlock()
	mBuf, err := objstore.StageIncrementalSnapshot(ctx, nil, localDir, noStreamHTTPWrapper{HTTPBackend: hb}, "pfx", nil, objstore.PublishOptions{
		SnapshotID:  "snap-missing-etag-buf",
		Inventory:   inv,
		Concurrency: 1,
	})
	if err != nil {
		t.Fatalf("StageIncrementalSnapshot(buf missing ETag): %v", err)
	}
	if len(mBuf.RemoteSegments) != 1 || mBuf.RemoteSegments[0].ETag != wantETag {
		t.Fatalf("buf RemoteSegments=%+v, want ETag %q", mBuf.RemoteSegments, wantETag)
	}
	mu.Lock()
	if segGetSeen <= prevGets {
		mu.Unlock()
		t.Fatalf("expected verifying GET after PutIfAbsent omitted ETag")
	}
	mu.Unlock()
}

type transparentFailoverWrapper struct {
	*objstore.FailoverBackend
}

func (w transparentFailoverWrapper) UnwrapTransparentBackend() objstore.Backend {
	return w.FailoverBackend
}

func TestFSBackend_VerifyObjectSHA256_SizeMismatchReadsZeroBytes(t *testing.T) {
	root := t.TempDir()
	fsb, err := objstore.NewFSBackend(root)
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}
	ctx := context.Background()
	data := bytes.Repeat([]byte("A"), 64<<10)
	sha := testSHA256(data)
	if _, err := fsb.PutIfAbsent(ctx, "seg.log", data, "application/octet-stream"); err != nil {
		t.Fatalf("PutIfAbsent: %v", err)
	}
	// Wrong expected size must fail with 0 bytes read.
	if _, n, err := fsb.VerifyObjectSHA256(ctx, "seg.log", int64(len(data))-1, sha); !errors.Is(err, objstore.ErrPreconditionFailed) || n != 0 {
		t.Fatalf("VerifyObjectSHA256(size mismatch) = (n=%d, err=%v), want (0, ErrPreconditionFailed)", n, err)
	}
	// Exact size + SHA succeeds and returns strong ETag in one pass.
	etag, n, err := fsb.VerifyObjectSHA256(ctx, "seg.log", int64(len(data)), sha)
	if err != nil || n != int64(len(data)) || etag != `"`+sha+`"` {
		t.Fatalf("VerifyObjectSHA256 = (%q, %d, %v), want (%q, %d, nil)", etag, n, err, `"`+sha+`"`, len(data))
	}
}

func TestStageIncrementalSnapshot_TransparentFailoverWrapperRetries(t *testing.T) {
	// PRRT_kwDOWSOVKs7JsVe2: a transparent wrapper implementing
	// UnwrapTransparentBackend() around *FailoverBackend retries the same
	// inventory cleanly, while opaque wrappers must opt into Routed*ETag reads.
	segData := []byte("transparent-fb-segment")
	segSHA := testSHA256(segData)
	idxData := []byte("idx-transparent-fb")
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
	fb, err := objstore.NewFailoverBackend(objstore.NewMemoryBackend(), objstore.NewMemoryBackend(), objstore.FailoverOptions{})
	if err != nil {
		t.Fatalf("NewFailoverBackend: %v", err)
	}
	wrapped := transparentFailoverWrapper{FailoverBackend: fb}
	inv := &objstore.SnapshotInventory{
		SchemaVersion: objstore.SnapshotManifestSchemaVersion,
		Files: []objstore.SnapshotFile{
			{Path: "index.db", Bytes: int64(len(idxData)), SHA256: testSHA256(idxData)},
			{Path: "value_vlog/value-l255-000001.log", Bytes: int64(len(segData)), SHA256: segSHA},
		},
	}
	opts := objstore.PublishOptions{SnapshotID: "snap-transparent-fb", Inventory: inv, Concurrency: 1}
	m1, err := objstore.StageIncrementalSnapshot(context.Background(), nil, localDir, wrapped, "pfx", nil, opts)
	if err != nil {
		t.Fatalf("first StageIncrementalSnapshot: %v", err)
	}
	m2, err := objstore.StageIncrementalSnapshot(context.Background(), nil, localDir, wrapped, "pfx", nil, opts)
	if err != nil {
		t.Fatalf("retry StageIncrementalSnapshot: %v", err)
	}
	if m1.RemoteSegments[0].ETag != m2.RemoteSegments[0].ETag {
		t.Fatalf("ETag mismatch: %q != %q", m1.RemoteSegments[0].ETag, m2.RemoteSegments[0].ETag)
	}
}

type keyRewriteFSWrapper struct {
	*objstore.FSBackend
	prefix string
}

func (w keyRewriteFSWrapper) PutIfAbsent(ctx context.Context, key string, data []byte, contentType string) (string, error) {
	return w.FSBackend.PutIfAbsent(ctx, w.prefix+key, data, contentType)
}
func (w keyRewriteFSWrapper) Stat(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	return w.FSBackend.Stat(ctx, w.prefix+key)
}
func (w keyRewriteFSWrapper) Get(ctx context.Context, key string) ([]byte, error) {
	return w.FSBackend.Get(ctx, w.prefix+key)
}
func (w keyRewriteFSWrapper) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.FSBackend.GetWithETag(ctx, w.prefix+key)
}
func (w keyRewriteFSWrapper) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.FSBackend.OpenGetWithETag(ctx, w.prefix+key)
}

func TestStageIncrementalSnapshot_KeyRewriteFSWrapperDoesNotPromoteSinglePass(t *testing.T) {
	// PRRT_kwDOWSOVKs7JsdsL: embedding *FSBackend must NOT promote
	// VerifyObjectSHA256 to bypass key translation during staging verification.
	segData := []byte("fs-key-rewrite-translated-segment")
	segSHA := testSHA256(segData)
	idxData := []byte("idx-fs-key-rewrite")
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
	// Seed a wrong decoy at the untranslated key.
	if err := fsb.Put(ctx, segKey, bytes.Repeat([]byte("X"), len(segData)), "application/octet-stream"); err != nil {
		t.Fatalf("seed untranslated decoy: %v", err)
	}
	w := keyRewriteFSWrapper{FSBackend: fsb, prefix: "ns/"}
	inv := &objstore.SnapshotInventory{
		SchemaVersion: objstore.SnapshotManifestSchemaVersion,
		Files: []objstore.SnapshotFile{
			{Path: "index.db", Bytes: int64(len(idxData)), SHA256: testSHA256(idxData)},
			{Path: "value_vlog/value-l255-000001.log", Bytes: int64(len(segData)), SHA256: segSHA},
		},
	}
	m, err := objstore.StageIncrementalSnapshot(ctx, nil, localDir, w, "pfx", nil, objstore.PublishOptions{
		SnapshotID:  "snap-fs-key-rewrite",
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

func TestFSBackend_OpenGetWithETag_ImmutableAfterSourceMutation(t *testing.T) {
	// PRRT_kwDOWSOVKs7JtL1W: OpenGetWithETag returns an immutable spool file
	// so mutating the source file after OpenGetWithETag cannot disagree with
	// the returned ETag.
	tmpDir := t.TempDir()
	t.Setenv("TMPDIR", tmpDir)
	fsb, err := objstore.NewFSBackend(t.TempDir())
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}
	ctx := context.Background()
	orig := []byte("original-immutable-bytes")
	mutated := []byte("mutated--different-bytes")
	wantETag, err := fsb.PutIfAbsent(ctx, "seg.log", orig, "application/octet-stream")
	if err != nil {
		t.Fatalf("PutIfAbsent: %v", err)
	}
	rc, gotETag, err := fsb.OpenGetWithETag(ctx, "seg.log")
	if err != nil {
		t.Fatalf("OpenGetWithETag: %v", err)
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
	if err != nil {
		_ = rc.Close()
		t.Fatalf("ReadAll: %v", err)
	}
	if err := rc.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if !bytes.Equal(got, orig) {
		t.Fatalf("got=%q, want original %q matching ETag %q", got, orig, gotETag)
	}
	entries, err := os.ReadDir(tmpDir)
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	if len(entries) != 0 {
		t.Fatalf("leaked spool temp files: %v", entries)
	}
}

func TestHTTPBackend_OpenGetAndVerify_RejectNonIdentityEncoding(t *testing.T) {
	// PRRT_kwDOWSOVKs7JtL1c: origin ignoring Accept-Encoding: identity and
	// serving Content-Encoding: gzip must be rejected with ErrRemoteSnapshotStale.
	segData := []byte("identity-only-segment-bytes")
	segSHA := testSHA256(segData)
	idxData := []byte("idx-non-identity")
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

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodHead:
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(segData)))
			w.Header().Set("ETag", `"`+segSHA+`"`)
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			w.Header().Set("Content-Encoding", "gzip")
			w.Header().Set("ETag", `"`+segSHA+`"`)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("not-identity-bytes"))
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer srv.Close()

	hb := objstore.NewHTTPBackend(srv.URL, srv.Client(), nil)
	ctx := context.Background()
	if rc, _, err := hb.OpenGetWithETag(ctx, segKey); !errors.Is(err, objstore.ErrRemoteSnapshotStale) || rc != nil {
		if rc != nil {
			_ = rc.Close()
		}
		t.Fatalf("OpenGetWithETag(gzip) = (%v, %v), want (nil, ErrRemoteSnapshotStale)", rc, err)
	}
	inv := &objstore.SnapshotInventory{
		SchemaVersion: objstore.SnapshotManifestSchemaVersion,
		Files: []objstore.SnapshotFile{
			{Path: "index.db", Bytes: int64(len(idxData)), SHA256: testSHA256(idxData)},
			{Path: "value_vlog/value-l255-000001.log", Bytes: int64(len(segData)), SHA256: segSHA},
		},
	}
	if _, err := objstore.StageIncrementalSnapshot(ctx, nil, localDir, hb, "pfx", nil, objstore.PublishOptions{
		SnapshotID:  "snap-gzip-reject",
		Inventory:   inv,
		Concurrency: 1,
	}); !errors.Is(err, objstore.ErrRemoteSnapshotStale) {
		t.Fatalf("StageIncrementalSnapshot(gzip GET) err=%v, want ErrRemoteSnapshotStale", err)
	}
}

func TestFSBackend_GetRangeVerified_ColdCacheLargeRangeSpool(t *testing.T) {
	// PRRT_kwDOWSOVKs7JuYGY / PRRT_kwDOWSOVKs7JwRHi: on platforms with file
	// identity (Linux/BSD/macOS/Windows), cold-cache >1 MiB GetRangeVerified
	// hashes first with zero scratch file writes and validates expectedETag
	// before allocating/reading the returned slice.
	tmpDir := t.TempDir()
	t.Setenv("TMPDIR", tmpDir)
	root := t.TempDir()
	data := bytes.Repeat([]byte("R"), (1<<20)+4096)
	wantETag := `"` + testSHA256(data) + `"`
	if err := os.WriteFile(filepath.Join(root, "big.bin"), data, 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	fsb, err := objstore.NewFSBackend(root)
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}
	ctx := context.Background()
	if resp, err := fsb.GetRangeVerified(ctx, "big.bin", 0, int64(len(data)), int64(len(data)), `"wrong"`); !errors.Is(err, objstore.ErrRemoteSnapshotStale) || len(resp.Data) != 0 {
		t.Fatalf("GetRangeVerified(mismatch) = (len=%d, err=%v), want (0, ErrRemoteSnapshotStale)", len(resp.Data), err)
	}
	if entries, err := os.ReadDir(tmpDir); err != nil || len(entries) != 0 {
		t.Fatalf("expected zero scratch files on mismatch, got entries=%v err=%v", entries, err)
	}
	fsb2, err := objstore.NewFSBackend(root)
	if err != nil {
		t.Fatalf("NewFSBackend2: %v", err)
	}
	resp, err := fsb2.GetRangeVerified(ctx, "big.bin", 0, int64(len(data)), int64(len(data)), wantETag)
	if err != nil {
		t.Fatalf("GetRangeVerified(match): %v", err)
	}
	if resp.ETag != wantETag || !bytes.Equal(resp.Data, data) {
		t.Fatalf("GetRangeVerified(match) etag=%q len=%d, want etag=%q len=%d", resp.ETag, len(resp.Data), wantETag, len(data))
	}
	if entries, err := os.ReadDir(tmpDir); err != nil || len(entries) != 0 {
		t.Fatalf("expected zero scratch files on match, got entries=%v err=%v", entries, err)
	}
}

type transparentSimpleWrapper struct {
	inner objstore.Backend
}

type transparentVRWrapper struct {
	transparentSimpleWrapper
}

func (w transparentVRWrapper) ForwardsVerifiedRange() bool {
	return true
}

func (w transparentVRWrapper) GetRangeVerified(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.inner.(objstore.VerifiedRangeBackend).GetRangeVerified(ctx, key, offset, length, expectedSize, expectedETag)
}

func (w transparentSimpleWrapper) Put(ctx context.Context, key string, data []byte, contentType string) error {
	return w.inner.Put(ctx, key, data, contentType)
}
func (w transparentSimpleWrapper) Get(ctx context.Context, key string) ([]byte, error) {
	return w.inner.Get(ctx, key)
}
func (w transparentSimpleWrapper) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	return w.inner.GetRange(ctx, key, offset, length)
}
func (w transparentSimpleWrapper) Stat(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	return w.inner.Stat(ctx, key)
}
func (w transparentSimpleWrapper) UnwrapTransparentBackend() objstore.Backend {
	return w.inner
}

func TestPrimarySupportsVerifiedRange_ChainsAndNestedOpaque(t *testing.T) {
	// PRRT_kwDOWSOVKs7Ju320 / PRRT_kwDOWSOVKs7Ju32_:
	// (a) 17-link concrete failover chain over verified-range leaf -> true.
	var chain objstore.Backend = objstore.NewMemoryBackend()
	for range 17 {
		fb, err := objstore.NewFailoverBackend(chain, objstore.NewMemoryBackend(), objstore.FailoverOptions{})
		if err != nil {
			t.Fatalf("NewFailoverBackend(chain): %v", err)
		}
		chain = fb
	}
	if !chain.(*objstore.FailoverBackend).PrimarySupportsVerifiedRange() {
		t.Fatalf("17-link concrete failover chain over MemoryBackend returned false")
	}

	// (b) 16 transparent VR wrappers over verified-range leaf -> true.
	var tw objstore.Backend = objstore.NewMemoryBackend()
	for range 16 {
		tw = transparentVRWrapper{transparentSimpleWrapper: transparentSimpleWrapper{inner: tw}}
	}
	fbTW, err := objstore.NewFailoverBackend(tw, objstore.NewMemoryBackend(), objstore.FailoverOptions{})
	if err != nil {
		t.Fatalf("NewFailoverBackend(tw): %v", err)
	}
	if !fbTW.PrimarySupportsVerifiedRange() {
		t.Fatalf("16 transparent VR wrappers over MemoryBackend returned false")
	}

	// (d) PRRT_kwDOWSOVKs7Jx1Xi: a transparent wrapper that does NOT itself
	// implement VerifiedRangeBackend over MemoryBackend must return false so
	// capability checks match failover.go's actual dispatch.
	fbNonVRWrap, err := objstore.NewFailoverBackend(transparentSimpleWrapper{inner: objstore.NewMemoryBackend()}, objstore.NewMemoryBackend(), objstore.FailoverOptions{})
	if err != nil {
		t.Fatalf("NewFailoverBackend(nonVRWrap): %v", err)
	}
	if fbNonVRWrap.PrimarySupportsVerifiedRange() {
		t.Fatalf("transparent wrapper without VerifiedRangeBackend over MemoryBackend returned true")
	}

	// (c) Concrete failover whose primary embeds a failover over a non-VR primary -> false / ErrUnsupported.
	innerFB, err := objstore.NewFailoverBackend(&condPlainNonVRBackend{inner: objstore.NewMemoryBackend()}, objstore.NewMemoryBackend(), objstore.FailoverOptions{})
	if err != nil {
		t.Fatalf("NewFailoverBackend(inner): %v", err)
	}
	outerFB, err := objstore.NewFailoverBackend(opaqueEmbeddedFailover{FailoverBackend: innerFB}, objstore.NewMemoryBackend(), objstore.FailoverOptions{})
	if err != nil {
		t.Fatalf("NewFailoverBackend(outer): %v", err)
	}
	if outerFB.PrimarySupportsVerifiedRange() {
		t.Fatalf("nested opaque embedded failover over non-VR primary returned true")
	}
	segData := []byte("nested-opaque-fb-seg")
	segSHA := testSHA256(segData)
	idxData := []byte("idx-nested-opaque-fb")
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
			{Path: "index.db", Bytes: int64(len(idxData)), SHA256: testSHA256(idxData)},
			{Path: "value_vlog/value-l255-000001.log", Bytes: int64(len(segData)), SHA256: segSHA},
		},
	}
	if _, err := objstore.StageIncrementalSnapshot(context.Background(), nil, localDir, outerFB, "pfx", nil, objstore.PublishOptions{
		SnapshotID:  "snap-nested-opaque-fb",
		Inventory:   inv,
		Concurrency: 1,
	}); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("StageIncrementalSnapshot err=%v, want errors.ErrUnsupported", err)
	}
}

func TestFSBackend_GetRangeVerified_SpoolCreateFailFallsBackToMemory(t *testing.T) {
	// PRRT_kwDOWSOVKs7Ju327 / PRRT_kwDOWSOVKs7JvT7z: when TMPDIR is unavailable,
	// cold-cache >1 MiB GetRangeVerified validates expectedETag before
	// allocating the returned slice, returning ErrRemoteSnapshotStale on
	// mismatch and exact bytes via identity-guarded ReadAt on match.
	t.Setenv("TMPDIR", filepath.Join(t.TempDir(), "does-not-exist"))
	root := t.TempDir()
	data := bytes.Repeat([]byte("M"), (1<<20)+4096)
	wantETag := `"` + testSHA256(data) + `"`
	if err := os.WriteFile(filepath.Join(root, "big.bin"), data, 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	fsbMismatch, err := objstore.NewFSBackend(root)
	if err != nil {
		t.Fatalf("NewFSBackend(mismatch): %v", err)
	}
	if resp, err := fsbMismatch.GetRangeVerified(context.Background(), "big.bin", 0, int64(len(data)), int64(len(data)), `"wrong"`); !errors.Is(err, objstore.ErrRemoteSnapshotStale) || len(resp.Data) != 0 {
		t.Fatalf("GetRangeVerified(no TMPDIR, mismatch) = (len=%d, err=%v), want (0, ErrRemoteSnapshotStale)", len(resp.Data), err)
	}
	fsb, err := objstore.NewFSBackend(root)
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}
	resp, err := fsb.GetRangeVerified(context.Background(), "big.bin", 0, int64(len(data)), int64(len(data)), wantETag)
	if err != nil {
		t.Fatalf("GetRangeVerified(no TMPDIR): %v", err)
	}
	if resp.ETag != wantETag || !bytes.Equal(resp.Data, data) {
		t.Fatalf("GetRangeVerified(no TMPDIR) etag=%q len=%d, want etag=%q len=%d", resp.ETag, len(resp.Data), wantETag, len(data))
	}
}

type racingConflictVRWrapper struct {
	inner     *objstore.MemoryBackend
	conflict  bool
	didInject bool
}

func (w *racingConflictVRWrapper) Put(ctx context.Context, key string, data []byte, contentType string) error {
	return w.inner.Put(ctx, key, data, contentType)
}
func (w *racingConflictVRWrapper) PutIfAbsent(ctx context.Context, key string, data []byte, contentType string) (string, error) {
	if w.conflict && !w.didInject && strings.Contains(key, "value-l255-000001.log") {
		w.didInject = true
		if _, err := w.inner.PutIfAbsent(ctx, key, data, contentType); err != nil {
			return "", err
		}
		return "", objstore.ErrPreconditionFailed
	}
	return w.inner.PutIfAbsent(ctx, key, data, contentType)
}
func (w *racingConflictVRWrapper) PutIfMatch(ctx context.Context, key string, data []byte, contentType, expectedETag string) (string, error) {
	return w.inner.PutIfMatch(ctx, key, data, contentType, expectedETag)
}
func (w *racingConflictVRWrapper) Get(ctx context.Context, key string) ([]byte, error) {
	return w.inner.Get(ctx, key)
}
func (w *racingConflictVRWrapper) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	return w.inner.GetRange(ctx, key, offset, length)
}
func (w *racingConflictVRWrapper) GetRangeVerified(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return objstore.RangeResponse{}, errors.ErrUnsupported
}
func (w *racingConflictVRWrapper) Stat(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	return w.inner.Stat(ctx, key)
}

type racingConflictPlainWrapper struct {
	inner     *objstore.MemoryBackend
	conflict  bool
	didInject bool
}

func (w *racingConflictPlainWrapper) Put(ctx context.Context, key string, data []byte, contentType string) error {
	return w.inner.Put(ctx, key, data, contentType)
}
func (w *racingConflictPlainWrapper) PutIfAbsent(ctx context.Context, key string, data []byte, contentType string) (string, error) {
	if w.conflict && !w.didInject && strings.Contains(key, "value-l255-000001.log") {
		w.didInject = true
		if _, err := w.inner.PutIfAbsent(ctx, key, data, contentType); err != nil {
			return "", err
		}
		return "", objstore.ErrPreconditionFailed
	}
	return w.inner.PutIfAbsent(ctx, key, data, contentType)
}
func (w *racingConflictPlainWrapper) PutIfMatch(ctx context.Context, key string, data []byte, contentType, expectedETag string) (string, error) {
	return w.inner.PutIfMatch(ctx, key, data, contentType, expectedETag)
}
func (w *racingConflictPlainWrapper) Get(ctx context.Context, key string) ([]byte, error) {
	return w.inner.Get(ctx, key)
}
func (w *racingConflictPlainWrapper) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	return w.inner.GetRange(ctx, key, offset, length)
}
func (w *racingConflictPlainWrapper) Stat(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	return w.inner.Stat(ctx, key)
}

func TestStageIncrementalSnapshot_NonInventoryConflictRaceWithoutRoutedETag(t *testing.T) {
	// Cross-file #1861: after a segment conditional-create conflict (even
	// without an inventory), a non-VerifiedRangeBackend wrapper succeeds via
	// plain Get, while an unopted VerifiedRangeBackend wrapper fails clearly
	// instead of persisting an unpinned RemoteObjectRef with empty ETag.
	segData := []byte("non-inv-conflict-race-segment")
	idxData := []byte("idx-non-inv-conflict")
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
	plain := &racingConflictPlainWrapper{
		inner:    objstore.NewMemoryBackend(),
		conflict: true,
	}
	if _, err := objstore.StageIncrementalSnapshot(context.Background(), nil, localDir, plain, "pfx", nil, objstore.PublishOptions{
		SnapshotID:  "snap-non-inv-plain-race",
		Concurrency: 1,
	}); err != nil {
		t.Fatalf("StageIncrementalSnapshot(plain non-VR conflict): %v", err)
	}
	if !plain.didInject {
		t.Fatalf("expected simulated conditional create conflict on plain wrapper")
	}

	vr := &racingConflictVRWrapper{
		inner:    objstore.NewMemoryBackend(),
		conflict: true,
	}
	if _, err := objstore.StageIncrementalSnapshot(context.Background(), nil, localDir, vr, "pfx", nil, objstore.PublishOptions{
		SnapshotID:  "snap-non-inv-vr-race",
		Concurrency: 1,
	}); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("StageIncrementalSnapshot(unopted VR conflict) err=%v, want errors.ErrUnsupported", err)
	}
	if !vr.didInject {
		t.Fatalf("expected simulated conditional create conflict on VR wrapper")
	}
}

func TestFSBackend_ListSkipsOpenSpoolTempFiles(t *testing.T) {
	// PRRT_kwDOWSOVKs7Jv0Xc: spool temp files created under the backend root
	// must use the reserved .objstore-*.tmp pattern so FSBackend.List skips them.
	root := t.TempDir()
	t.Setenv("TMPDIR", root)
	fsb, err := objstore.NewFSBackend(root)
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}
	ctx := context.Background()
	data := []byte("list-skip-spool-payload")
	if err := fsb.Put(ctx, "visible.bin", data, "application/octet-stream"); err != nil {
		t.Fatalf("Put: %v", err)
	}
	rc, _, err := fsb.OpenGetWithETag(ctx, "visible.bin")
	if err != nil {
		t.Fatalf("OpenGetWithETag: %v", err)
	}
	defer func() { _ = rc.Close() }()

	page, err := fsb.List(ctx, "", "", 100)
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(page.Objects) != 1 || page.Objects[0].Key != "visible.bin" {
		t.Fatalf("List objects = %+v, want only visible.bin (spool file must be skipped)", page.Objects)
	}
}

func TestFSBackend_GetRangeVerified_RespectsCanceledContext(t *testing.T) {
	// PRRT_kwDOWSOVKs7Jv0XV: canceled context must return ctx.Err().
	root := t.TempDir()
	data := bytes.Repeat([]byte("C"), (1<<20)+4096)
	wantETag := `"` + testSHA256(data) + `"`
	if err := os.WriteFile(filepath.Join(root, "big.bin"), data, 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	fsb, err := objstore.NewFSBackend(root)
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := fsb.GetRangeVerified(ctx, "big.bin", 0, int64(len(data)), int64(len(data)), wantETag); !errors.Is(err, context.Canceled) {
		t.Fatalf("GetRangeVerified(canceled) err=%v, want context.Canceled", err)
	}
	// Prime the cache and verify canceled ctx on the cache-hit path also returns context.Canceled.
	if _, err := fsb.GetRangeVerified(context.Background(), "big.bin", 0, int64(len(data)), int64(len(data)), wantETag); err != nil {
		t.Fatalf("prime cache: %v", err)
	}
	if _, err := fsb.GetRangeVerified(ctx, "big.bin", 0, int64(len(data)), int64(len(data)), wantETag); !errors.Is(err, context.Canceled) {
		t.Fatalf("GetRangeVerified(cache hit, canceled) err=%v, want context.Canceled", err)
	}
}

func TestStageIncrementalSnapshot_MetaZstdEncodingAllowedSegmentRejected(t *testing.T) {
	// PRRT_kwDOWSOVKs7JwrEr: digest-only meta.tar.zst retry accepts raw
	// (non-Uncompressed) Content-Encoding: zstd, while range-backed segments
	// still reject non-identity Content-Encoding with ErrRemoteSnapshotStale.
	segData := []byte("seg-reject-zstd-encoding")
	segSHA := testSHA256(segData)
	idxData := []byte("idx-meta-zstd")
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
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(b)))
			w.Header().Set("ETag", `"`+testSHA256(b)+`"`)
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
			objects[key] = b
			w.Header().Set("ETag", `"`+testSHA256(b)+`"`)
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			b, ok := objects[key]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Encoding", "zstd")
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(b)))
			w.Header().Set("ETag", `"`+testSHA256(b)+`"`)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(b)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer srv.Close()

	hb := objstore.NewHTTPBackend(srv.URL, srv.Client(), nil)
	ctx := context.Background()
	metaOpts := objstore.PublishOptions{SnapshotID: "snap-meta-zstd", Concurrency: 1}
	m1, err := objstore.StageIncrementalSnapshot(ctx, nil, localDir, hb, "pfx", nil, metaOpts)
	if err != nil {
		t.Fatalf("first meta StageIncrementalSnapshot: %v", err)
	}
	m2, err := objstore.StageIncrementalSnapshot(ctx, nil, localDir, hb, "pfx", nil, metaOpts)
	if err != nil {
		t.Fatalf("retry meta StageIncrementalSnapshot (raw Content-Encoding: zstd): %v", err)
	}
	if m1.MetaSHA256 != m2.MetaSHA256 {
		t.Fatalf("MetaSHA256 mismatch: %s != %s", m1.MetaSHA256, m2.MetaSHA256)
	}

	// Segment with Content-Encoding: zstd must still be rejected.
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
			{Path: "index.db", Bytes: int64(len(idxData)), SHA256: testSHA256(idxData)},
			{Path: "value_vlog/value-l255-000001.log", Bytes: int64(len(segData)), SHA256: segSHA},
		},
	}
	if _, err := objstore.StageIncrementalSnapshot(ctx, nil, localDir, hb, "pfx", nil, objstore.PublishOptions{
		SnapshotID:  "snap-seg-zstd-reject",
		Inventory:   inv,
		Concurrency: 1,
	}); !errors.Is(err, objstore.ErrRemoteSnapshotStale) {
		t.Fatalf("StageIncrementalSnapshot(segment zstd) err=%v, want ErrRemoteSnapshotStale", err)
	}
}

func TestStageIncrementalSnapshot_MetadataOnlyInventoryOnNonVRFailoverPrimary(t *testing.T) {
	// PRRT_kwDOWSOVKs7JxP-O: a metadata-only inventory (no remote segments or
	// column assets) succeeds on a *FailoverBackend whose primary does not
	// implement VerifiedRangeBackend.
	idxData := []byte("metadata-only-index")
	localDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(localDir, "index.db"), idxData, 0o644); err != nil {
		t.Fatalf("WriteFile index.db: %v", err)
	}
	primary := &condPlainNonVRBackend{inner: objstore.NewMemoryBackend()}
	fb, err := objstore.NewFailoverBackend(primary, objstore.NewMemoryBackend(), objstore.FailoverOptions{})
	if err != nil {
		t.Fatalf("NewFailoverBackend: %v", err)
	}
	inv := &objstore.SnapshotInventory{
		SchemaVersion: objstore.SnapshotManifestSchemaVersion,
		Files: []objstore.SnapshotFile{
			{Path: "index.db", Bytes: int64(len(idxData)), SHA256: testSHA256(idxData)},
		},
	}
	m, err := objstore.StageIncrementalSnapshot(context.Background(), nil, localDir, fb, "pfx", nil, objstore.PublishOptions{
		SnapshotID:  "snap-meta-only-non-vr-fb",
		Inventory:   inv,
		Concurrency: 1,
	})
	if err != nil {
		t.Fatalf("StageIncrementalSnapshot(metadata-only): %v", err)
	}
	if len(m.RemoteSegments) != 0 || len(m.RemoteColumnAssets) != 0 {
		t.Fatalf("expected zero remote objects, got seg=%d asset=%d", len(m.RemoteSegments), len(m.RemoteColumnAssets))
	}
}

type condConflictNonVRBackend struct {
	inner *objstore.MemoryBackend
}

func (b *condConflictNonVRBackend) Put(ctx context.Context, key string, data []byte, contentType string) error {
	return b.inner.Put(ctx, key, data, contentType)
}
func (b *condConflictNonVRBackend) PutIfAbsent(ctx context.Context, key string, data []byte, contentType string) (string, error) {
	if _, err := b.inner.Stat(ctx, key); err == nil {
		return "", objstore.ErrPreconditionFailed
	}
	return b.inner.PutIfAbsent(ctx, key, data, contentType)
}
func (b *condConflictNonVRBackend) PutIfMatch(ctx context.Context, key string, data []byte, contentType, expectedETag string) (string, error) {
	return b.inner.PutIfMatch(ctx, key, data, contentType, expectedETag)
}
func (b *condConflictNonVRBackend) Get(ctx context.Context, key string) ([]byte, error) {
	return b.inner.Get(ctx, key)
}
func (b *condConflictNonVRBackend) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	return b.inner.GetRange(ctx, key, offset, length)
}
func (b *condConflictNonVRBackend) Stat(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	meta, err := b.inner.Stat(ctx, key)
	meta.ETag = ""
	return meta, err
}

type panickingReader struct{}

func (panickingReader) Read([]byte) (int, error) { panic("boom reader") }

func TestStageIncrementalSnapshot_NonInventoryConflictOnNonVRFailoverPrimary(t *testing.T) {
	// PRRT_kwDOWSOVKs7Jxi2_: non-inventory conflict verification over a
	// *FailoverBackend whose primary lacks VerifiedRangeBackend must not
	// demand a strong ETag from the verifying read.
	segData := []byte("non-inv-conflict-non-vr-segment")
	segSHA := testSHA256(segData)
	idxData := []byte("idx-non-inv-conflict")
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
	segKey := "pfx/objects/" + segSHA[:2] + "/" + segSHA + "/value-l255-000001.log"
	if err := mem.Put(context.Background(), segKey, segData, ""); err != nil {
		t.Fatalf("seed seg: %v", err)
	}
	primary := &condConflictNonVRBackend{inner: mem}
	fb, err := objstore.NewFailoverBackend(primary, objstore.NewMemoryBackend(), objstore.FailoverOptions{})
	if err != nil {
		t.Fatalf("NewFailoverBackend: %v", err)
	}
	m, err := objstore.StageIncrementalSnapshot(context.Background(), nil, localDir, fb, "pfx", nil, objstore.PublishOptions{
		SnapshotID:  "snap-non-inv-conflict-non-vr-fb",
		Concurrency: 1,
	})
	if err != nil {
		t.Fatalf("StageIncrementalSnapshot: %v", err)
	}
	if len(m.RemoteSegments) != 1 || m.RemoteSegments[0].SHA256 != segSHA {
		t.Fatalf("unexpected RemoteSegments: %+v", m.RemoteSegments)
	}
}

func TestFSBackend_PutReaderPanicCleansUpTempFile(t *testing.T) {
	root := t.TempDir()
	b, err := objstore.NewFSBackend(root)
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}
	var recovered any
	func() {
		defer func() { recovered = recover() }()
		_, _ = b.PutReader(context.Background(), "panic-obj", panickingReader{}, 16, "")
	}()
	if recovered == nil {
		t.Fatalf("expected panic from panickingReader")
	}
	entries, err := os.ReadDir(root)
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), ".objstore-") {
			t.Fatalf("leaked temp file after panic: %s", entry.Name())
		}
	}
}

func TestStageIncrementalSnapshot_HTTPFullGETOmitsETagFallsBackToVerifiedRange(t *testing.T) {
	// PRRT_kwDOWSOVKs7Jy-_5: when a full GET verifies size+SHA-256 but omits a
	// required strong ETag, staging retries with bounded verified ranges on the
	// same authoritative backend and pins the strong ETag shared by every 206.
	// Metadata (requireETag=false) must NOT trigger a range retry.
	serveCase := func(t *testing.T, segData []byte, rangeETagFn func(call int) string) (*objstore.SnapshotManifest, int, int, error) {
		t.Helper()
		segSHA := testSHA256(segData)
		idxData := []byte("idx-http-range-fallback")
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
			mu            sync.Mutex
			objects       = map[string][]byte{segKey: segData}
			segRangeCalls int
			metaRangeCall int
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
				w.Header().Set("ETag", `"head-etag-must-not-be-used"`)
				w.WriteHeader(http.StatusOK)
			case http.MethodPut:
				body, _ := io.ReadAll(r.Body)
				objects[r.URL.Path] = body
				w.Header().Set("ETag", `"meta-put-etag"`)
				w.WriteHeader(http.StatusOK)
			case http.MethodGet:
				data, ok := objects[r.URL.Path]
				if !ok {
					w.WriteHeader(http.StatusNotFound)
					return
				}
				rng := r.Header.Get("Range")
				if rng != "" {
					if r.URL.Path == segKey {
						segRangeCalls++
						etag := rangeETagFn(segRangeCalls)
						if etag != "" {
							w.Header().Set("ETag", etag)
						}
					} else {
						metaRangeCall++
					}
					var start, end int64
					_, _ = fmt.Sscanf(rng, "bytes=%d-%d", &start, &end)
					if end >= int64(len(data)) {
						end = int64(len(data)) - 1
					}
					w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(data)))
					w.Header().Set("Content-Length", fmt.Sprintf("%d", end-start+1))
					w.WriteHeader(http.StatusPartialContent)
					_, _ = w.Write(data[start : end+1])
					return
				}
				// Full GET intentionally omits ETag.
				w.Header().Set("Content-Length", fmt.Sprintf("%d", len(data)))
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write(data)
			default:
				w.WriteHeader(http.StatusMethodNotAllowed)
			}
		}))
		t.Cleanup(srv.Close)

		hb := objstore.NewHTTPBackend(srv.URL, srv.Client(), nil)
		inv := &objstore.SnapshotInventory{
			SchemaVersion: objstore.SnapshotManifestSchemaVersion,
			Files: []objstore.SnapshotFile{
				{Path: "index.db", Bytes: int64(len(idxData)), SHA256: testSHA256(idxData)},
				{Path: "value_vlog/value-l255-000001.log", Bytes: int64(len(segData)), SHA256: segSHA},
			},
		}
		m, stageErr := objstore.StageIncrementalSnapshot(context.Background(), nil, localDir, hb, "pfx", nil, objstore.PublishOptions{
			SnapshotID:  "snap-http-range-fb",
			Inventory:   inv,
			Concurrency: 1,
		})
		mu.Lock()
		sc, mc := segRangeCalls, metaRangeCall
		mu.Unlock()
		return m, sc, mc, stageErr
	}

	t.Run("range_provides_strong_etag", func(t *testing.T) {
		m, sc, mc, err := serveCase(t, []byte("range-strong-etag-seg"), func(int) string { return `"strong-seg"` })
		if err != nil {
			t.Fatalf("StageIncrementalSnapshot: %v", err)
		}
		if len(m.RemoteSegments) != 1 || m.RemoteSegments[0].ETag != `"strong-seg"` {
			t.Fatalf("RemoteSegments=%+v, want ETag \"strong-seg\"", m.RemoteSegments)
		}
		if sc == 0 || mc != 0 {
			t.Fatalf("rangeCalls seg=%d meta=%d, want seg>0 meta=0", sc, mc)
		}
	})

	t.Run("range_changes_etag_mid_stream", func(t *testing.T) {
		big := bytes.Repeat([]byte("X"), (1<<20)+16)
		_, sc, _, err := serveCase(t, big, func(call int) string {
			if call == 1 {
				return `"strong-v1"`
			}
			return `"strong-v2"`
		})
		if !errors.Is(err, objstore.ErrPreconditionFailed) {
			t.Fatalf("err=%v, want ErrPreconditionFailed", err)
		}
		if sc < 2 {
			t.Fatalf("expected >=2 range calls, got %d", sc)
		}
	})

	t.Run("range_also_omits_etag", func(t *testing.T) {
		_, sc, _, err := serveCase(t, []byte("no-etag-anywhere-seg"), func(int) string { return "" })
		if !errors.Is(err, objstore.ErrPreconditionFailed) {
			t.Fatalf("err=%v, want ErrPreconditionFailed", err)
		}
		if sc == 0 {
			t.Fatalf("expected range retry attempt, got 0")
		}
	})

	t.Run("metadata_omits_etag_skips_range_retry", func(t *testing.T) {
		idxData := []byte("meta-only-no-etag")
		localDir := t.TempDir()
		if err := os.WriteFile(filepath.Join(localDir, "index.db"), idxData, 0o644); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
		var (
			mu         sync.Mutex
			objects    = map[string][]byte{}
			rangeCalls int
		)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			defer mu.Unlock()
			switch r.Method {
			case http.MethodPut:
				body, _ := io.ReadAll(r.Body)
				objects[r.URL.Path] = body
				w.WriteHeader(http.StatusPreconditionFailed)
			case http.MethodGet:
				if r.Header.Get("Range") != "" {
					rangeCalls++
				}
				data, ok := objects[r.URL.Path]
				if !ok {
					w.WriteHeader(http.StatusNotFound)
					return
				}
				w.Header().Set("Content-Length", fmt.Sprintf("%d", len(data)))
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write(data)
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer srv.Close()
		hb := objstore.NewHTTPBackend(srv.URL, srv.Client(), nil)
		// Seed meta.tar.zst using a local dry run on a MemoryBackend.
		mb := objstore.NewMemoryBackend()
		mSeed, err := objstore.StageIncrementalSnapshot(context.Background(), nil, localDir, mb, "pfx", nil, objstore.PublishOptions{
			SnapshotID:  "snap-meta-no-etag",
			Concurrency: 1,
		})
		if err != nil {
			t.Fatalf("seed meta: %v", err)
		}
		metaBytes, err := mb.Get(context.Background(), "pfx/"+mSeed.MetaFile)
		if err != nil {
			t.Fatalf("get seed meta: %v", err)
		}
		objects["/pfx/"+mSeed.MetaFile] = metaBytes
		if _, err := objstore.StageIncrementalSnapshot(context.Background(), nil, localDir, hb, "pfx", nil, objstore.PublishOptions{
			SnapshotID:  "snap-meta-no-etag",
			Concurrency: 1,
		}); err != nil {
			t.Fatalf("metadata retry without ETag err=%v", err)
		}
		if rangeCalls != 0 {
			t.Fatalf("expected 0 range calls for metadata requireETag=false, got %d", rangeCalls)
		}
	})
}

type selfVerifyingTransparentWrapper struct {
	inner      *condPlainNonVRBackend
	rangeCalls int
}

func (w *selfVerifyingTransparentWrapper) Put(ctx context.Context, key string, data []byte, contentType string) error {
	return w.inner.Put(ctx, key, data, contentType)
}
func (w *selfVerifyingTransparentWrapper) PutIfAbsent(ctx context.Context, key string, data []byte, contentType string) (string, error) {
	return w.inner.inner.PutIfAbsent(ctx, key, data, contentType)
}
func (w *selfVerifyingTransparentWrapper) PutIfMatch(ctx context.Context, key string, data []byte, contentType, expectedETag string) (string, error) {
	return w.inner.inner.PutIfMatch(ctx, key, data, contentType, expectedETag)
}
func (w *selfVerifyingTransparentWrapper) Get(ctx context.Context, key string) ([]byte, error) {
	return w.inner.Get(ctx, key)
}
func (w *selfVerifyingTransparentWrapper) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	return w.inner.GetRange(ctx, key, offset, length)
}
func (w *selfVerifyingTransparentWrapper) Stat(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	return w.inner.Stat(ctx, key)
}
func (w *selfVerifyingTransparentWrapper) GetRangeVerified(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	w.rangeCalls++
	return w.inner.inner.GetRangeVerified(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *selfVerifyingTransparentWrapper) UnwrapTransparentBackend() objstore.Backend {
	return w.inner
}

func TestStageIncrementalSnapshot_SelfVerifyingTransparentPrimaryOnFailover(t *testing.T) {
	// PRRT_kwDOWSOVKs7Jz7Bq: a *FailoverBackend whose primary is a
	// self-verifying transparent wrapper over a non-VerifiedRangeBackend inner
	// backend must be accepted by inventory-backed staging and dispatch
	// GetRangeVerified through the wrapper, while a non-VR transparent wrapper
	// over a non-VR inner backend remains rejected with ErrUnsupported.
	segData := []byte("self-verifying-transparent-primary-seg")
	segSHA := testSHA256(segData)
	idxData := []byte("idx-self-verifying-tp")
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
			{Path: "index.db", Bytes: int64(len(idxData)), SHA256: testSHA256(idxData)},
			{Path: "value_vlog/value-l255-000001.log", Bytes: int64(len(segData)), SHA256: segSHA},
		},
	}

	// (a) Self-verifying transparent wrapper over non-VR backend -> accepted.
	svPrimary := &selfVerifyingTransparentWrapper{inner: &condPlainNonVRBackend{inner: objstore.NewMemoryBackend()}}
	fbOK, err := objstore.NewFailoverBackend(svPrimary, objstore.NewMemoryBackend(), objstore.FailoverOptions{})
	if err != nil {
		t.Fatalf("NewFailoverBackend(sv): %v", err)
	}
	if !fbOK.PrimarySupportsVerifiedRange() {
		t.Fatalf("expected PrimarySupportsVerifiedRange() == true for self-verifying transparent primary")
	}
	m, err := objstore.StageIncrementalSnapshot(context.Background(), nil, localDir, fbOK, "pfx", nil, objstore.PublishOptions{
		SnapshotID:  "snap-sv-tp-fb",
		Inventory:   inv,
		Concurrency: 1,
	})
	if err != nil {
		t.Fatalf("StageIncrementalSnapshot(sv): %v", err)
	}
	if len(m.RemoteSegments) != 1 {
		t.Fatalf("unexpected RemoteSegments: %+v", m.RemoteSegments)
	}
	rr, err := fbOK.GetRangeVerified(context.Background(), "pfx/"+m.RemoteSegments[0].ObjectKey, 0, int64(len(segData)), int64(len(segData)), m.RemoteSegments[0].ETag)
	if err != nil || string(rr.Data) != string(segData) || svPrimary.rangeCalls != 1 {
		t.Fatalf("GetRangeVerified = (%q, %v) rangeCalls=%d, want (%q, nil, 1)", rr.Data, err, svPrimary.rangeCalls, segData)
	}

	// (b) Non-VR transparent wrapper over non-VR backend -> still rejected.
	nonVRPrimary := transparentSimpleWrapper{inner: &condPlainNonVRBackend{inner: objstore.NewMemoryBackend()}}
	fbReject, err := objstore.NewFailoverBackend(nonVRPrimary, objstore.NewMemoryBackend(), objstore.FailoverOptions{})
	if err != nil {
		t.Fatalf("NewFailoverBackend(nonVR): %v", err)
	}
	if fbReject.PrimarySupportsVerifiedRange() {
		t.Fatalf("expected PrimarySupportsVerifiedRange() == false for non-VR transparent primary")
	}
	if _, err := objstore.StageIncrementalSnapshot(context.Background(), nil, localDir, fbReject, "pfx", nil, objstore.PublishOptions{
		SnapshotID:  "snap-nonvr-tp-fb",
		Inventory:   inv,
		Concurrency: 1,
	}); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("StageIncrementalSnapshot(nonVR) err=%v, want errors.ErrUnsupported", err)
	}
}

type opaqueSelfVerifyingEmbeddedFailover struct {
	*objstore.FailoverBackend
	mem        *objstore.MemoryBackend
	rangeCalls int
}

func (w *opaqueSelfVerifyingEmbeddedFailover) SelfVerifiesRange() bool { return true }
func (w *opaqueSelfVerifyingEmbeddedFailover) GetRangeVerified(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	w.rangeCalls++
	return w.mem.GetRangeVerified(ctx, key, offset, length, expectedSize, expectedETag)
}

type transparentEmbeddedFailoverNoOverride struct {
	*objstore.FailoverBackend
}

func (w transparentEmbeddedFailoverNoOverride) UnwrapTransparentBackend() objstore.Backend {
	return w.FailoverBackend
}

type cycleEmbeddedFailover struct {
	*objstore.FailoverBackend
}

func TestStageIncrementalSnapshot_VerifiedRangeCapabilityEdgeCases(t *testing.T) {
	// PRRT_kwDOWSOVKs7J0ZTK / PRRT_kwDOWSOVKs7J0ZTN / PRRT_kwDOWSOVKs7J0ZTR
	segData := []byte("vr-cap-edge-case-seg")
	segSHA := testSHA256(segData)
	idxData := []byte("idx-vr-cap-edge")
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
			{Path: "index.db", Bytes: int64(len(idxData)), SHA256: testSHA256(idxData)},
			{Path: "value_vlog/value-l255-000001.log", Bytes: int64(len(segData)), SHA256: segSHA},
		},
	}

	// (a) Opaque wrapper embedding *FailoverBackend (non-VR primary) that
	// declares SelfVerifiesRange() == true -> accepted.
	mem := objstore.NewMemoryBackend()
	nonVRInner, err := objstore.NewFailoverBackend(&condPlainNonVRBackend{inner: mem}, objstore.NewMemoryBackend(), objstore.FailoverOptions{})
	if err != nil {
		t.Fatalf("NewFailoverBackend(nonVRInner): %v", err)
	}
	svOpaque := &opaqueSelfVerifyingEmbeddedFailover{FailoverBackend: nonVRInner, mem: mem}
	outerSV, err := objstore.NewFailoverBackend(svOpaque, objstore.NewMemoryBackend(), objstore.FailoverOptions{})
	if err != nil {
		t.Fatalf("NewFailoverBackend(outerSV): %v", err)
	}
	if !outerSV.PrimarySupportsVerifiedRange() {
		t.Fatalf("expected PrimarySupportsVerifiedRange() == true for SelfVerifyingRangeBackend")
	}
	if _, err := objstore.StageIncrementalSnapshot(context.Background(), nil, localDir, outerSV, "pfx", nil, objstore.PublishOptions{
		SnapshotID:  "snap-opaque-sv-fb",
		Inventory:   inv,
		Concurrency: 1,
	}); err != nil {
		t.Fatalf("StageIncrementalSnapshot(opaque self-verifying): %v", err)
	}

	// (b) Transparent wrapper embedding *FailoverBackend (non-VR primary)
	// without overriding GetRangeVerified or SelfVerifiesRange -> rejected.
	tpNoOverride := transparentEmbeddedFailoverNoOverride{FailoverBackend: nonVRInner}
	outerTP, err := objstore.NewFailoverBackend(tpNoOverride, objstore.NewMemoryBackend(), objstore.FailoverOptions{})
	if err != nil {
		t.Fatalf("NewFailoverBackend(outerTP): %v", err)
	}
	if outerTP.PrimarySupportsVerifiedRange() {
		t.Fatalf("expected PrimarySupportsVerifiedRange() == false for transparent wrapper embedding non-VR failover")
	}
	if _, err := objstore.StageIncrementalSnapshot(context.Background(), nil, localDir, outerTP, "pfx", nil, objstore.PublishOptions{
		SnapshotID:  "snap-tp-embed-nonvr",
		Inventory:   inv,
		Concurrency: 1,
	}); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("StageIncrementalSnapshot(tp embed non-VR) err=%v, want errors.ErrUnsupported", err)
	}

	// (c) Cycle: opaque wrapper embedding the exact *FailoverBackend that uses
	// it as primary -> returns false cleanly without stack overflow.
	cyc := &cycleEmbeddedFailover{}
	cycFB, err := objstore.NewFailoverBackend(cyc, objstore.NewMemoryBackend(), objstore.FailoverOptions{})
	if err != nil {
		t.Fatalf("NewFailoverBackend(cycFB): %v", err)
	}
	cyc.FailoverBackend = cycFB
	if cycFB.PrimarySupportsVerifiedRange() {
		t.Fatalf("expected PrimarySupportsVerifiedRange() == false on cycle")
	}
}

func TestStageIncrementalSnapshot_PrecomputedSHA256OverridesUnsignedPayload(t *testing.T) {
	// PRRT_kwDOWSOVKs7J0ZTF: preset X-Amz-Content-Sha256: UNSIGNED-PAYLOAD is
	// overridden by a validated staging precomputed SHA-256 digest hint, while
	// an explicit hex digest preset is preserved.
	const segSize = (16 << 20) + 4096
	segData := bytes.Repeat([]byte("U"), segSize)
	wantSHA := testSHA256(segData)
	customHex := strings.Repeat("a", 64)

	runWithPreset := func(t *testing.T, preset string) string {
		t.Helper()
		localDir := t.TempDir()
		vlogDir := filepath.Join(localDir, "value_vlog")
		if err := os.MkdirAll(vlogDir, 0o755); err != nil {
			t.Fatalf("MkdirAll: %v", err)
		}
		if err := os.WriteFile(filepath.Join(localDir, "index.db"), []byte("idx-preset"), 0o644); err != nil {
			t.Fatalf("WriteFile index.db: %v", err)
		}
		if err := os.WriteFile(filepath.Join(vlogDir, "value-l255-000001.log"), segData, 0o644); err != nil {
			t.Fatalf("WriteFile seg: %v", err)
		}
		var (
			mu   sync.Mutex
			seen string
		)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodHead {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			if r.Method == http.MethodPut {
				_, _ = io.Copy(io.Discard, r.Body)
				if strings.Contains(r.URL.Path, "value-l255-000001.log") {
					mu.Lock()
					seen = r.Header.Get("X-Amz-Content-Sha256")
					mu.Unlock()
				}
				w.Header().Set("ETag", `"etag-ok"`)
				w.WriteHeader(http.StatusOK)
				return
			}
			w.WriteHeader(http.StatusMethodNotAllowed)
		}))
		defer srv.Close()
		hb := objstore.NewHTTPBackend(srv.URL, srv.Client(), map[string]string{
			"X-Amz-Content-Sha256": preset,
		})
		if _, err := objstore.StageIncrementalSnapshot(context.Background(), nil, localDir, hb, "pfx", nil, objstore.PublishOptions{
			SnapshotID:  "snap-preset-sha",
			Concurrency: 1,
		}); err != nil {
			t.Fatalf("StageIncrementalSnapshot(%q): %v", preset, err)
		}
		mu.Lock()
		defer mu.Unlock()
		return seen
	}

	if got := runWithPreset(t, "UNSIGNED-PAYLOAD"); got != wantSHA {
		t.Fatalf("preset UNSIGNED-PAYLOAD sent %q, want %q", got, wantSHA)
	}
	if got := runWithPreset(t, customHex); got != customHex {
		t.Fatalf("explicit hex preset sent %q, want %q", got, customHex)
	}
}

func TestHTTPBackend_PutReaderIfAbsent_SeekerCursorOnCommittedMissingETag(t *testing.T) {
	ctx := context.Background()
	prefix := []byte("leading-header-")
	payload := []byte("conditional-streaming-body-bytes")
	full := append(append([]byte(nil), prefix...), payload...)
	startOff := int64(len(prefix))
	wantEnd := startOff + int64(len(payload))

	cases := []struct {
		name        string
		status      int
		etag        string
		wantErr     error
		wantPos     int64
		expectExist bool
	}{
		{
			name:    "committed_missing_etag_advances_cursor",
			status:  http.StatusOK,
			etag:    "",
			wantErr: objstore.ErrConditionalPutMissingETag,
			wantPos: wantEnd,
		},
		{
			name:    "committed_weak_etag_advances_cursor",
			status:  http.StatusCreated,
			etag:    `W/"weak-v1"`,
			wantErr: objstore.ErrConditionalPutMissingETag,
			wantPos: wantEnd,
		},
		{
			name:    "precondition_failed_leaves_cursor_unchanged",
			status:  http.StatusPreconditionFailed,
			etag:    "",
			wantErr: objstore.ErrPreconditionFailed,
			wantPos: startOff,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				if tc.etag != "" {
					w.Header().Set("ETag", tc.etag)
				}
				w.WriteHeader(tc.status)
			}))
			defer srv.Close()

			hb := objstore.NewHTTPBackend(srv.URL, srv.Client(), nil)
			br := bytes.NewReader(full)
			if _, err := br.Seek(startOff, io.SeekStart); err != nil {
				t.Fatalf("Seek start: %v", err)
			}
			_, err := hb.PutReaderIfAbsent(ctx, "obj.bin", br, int64(len(payload)), "application/octet-stream")
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("PutReaderIfAbsent err=%v, want %v", err, tc.wantErr)
			}
			pos, err := br.Seek(0, io.SeekCurrent)
			if err != nil {
				t.Fatalf("Seek current: %v", err)
			}
			if pos != tc.wantPos {
				t.Fatalf("seeker cursor=%d, want %d", pos, tc.wantPos)
			}
		})
	}
}
