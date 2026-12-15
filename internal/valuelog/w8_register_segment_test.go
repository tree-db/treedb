package valuelog

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"treedb.dev/engine/page"
	templ "treedb.dev/internal/template"
)

func writeW8TestSegment(t *testing.T, dir string, lane, seq uint32, rid uint64, payload []byte) (string, uint32, page.ValuePtr) {
	t.Helper()
	fileID, err := EncodeFileID(lane, seq)
	if err != nil {
		t.Fatalf("EncodeFileID(%d, %d): %v", lane, seq, err)
	}
	path := SegmentPath(dir, fileID)
	w, err := NewWriter(path, fileID)
	if err != nil {
		t.Fatalf("NewWriter(%s): %v", path, err)
	}
	ptrs, _, err := w.AppendFrameWithStats(0, nil, []Record{{RID: rid, Value: payload}})
	if err != nil {
		_ = w.Close()
		t.Fatalf("AppendFrameWithStats: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Writer.Close: %v", err)
	}
	if len(ptrs) != 1 {
		t.Fatalf("len(ptrs)=%d, want 1", len(ptrs))
	}
	return path, fileID, ptrs[0]
}

func TestW8RegisterSegmentConcurrentOffLock(t *testing.T) {
	t.Run("16_distinct_segments_concurrent_off_lock", func(t *testing.T) {
		dir := t.TempDir()
		mgr, err := NewManager(dir)
		if err != nil {
			t.Fatalf("NewManager: %v", err)
		}
		defer func() { _ = mgr.Close() }()

		const numSegs = 16
		type segSpec struct {
			path    string
			fileID  uint32
			ptr     page.ValuePtr
			payload []byte
		}
		specs := make([]segSpec, numSegs)
		for i := 0; i < numSegs; i++ {
			payload := bytes.Repeat([]byte(fmt.Sprintf("w8-seg-%02d-", i)), 16)
			path, fileID, ptr := writeW8TestSegment(t, dir, uint32(i), 1, uint64(i+1), payload)
			specs[i] = segSpec{path: path, fileID: fileID, ptr: ptr, payload: payload}
		}

		// Prove openSegmentFile executes concurrently off m.mu by waiting for
		// at least 4 concurrent openers (with a bounded timeout so regressions
		// fail fast instead of deadlocking).
		var inflight atomic.Int32
		var maxInflight atomic.Int32
		gateReady := make(chan struct{})
		var gateOnce sync.Once

		origOpen := currentOpenSegmentFile()
		prev := swapOpenSegmentFileForTest(func(path string, id uint32, dictLookup DictLookup, templateLookup TemplateLookup, templateOpts templ.DecodeOptions, templateCache *templateDefCache) (*File, error) {
			cur := inflight.Add(1)
			for {
				p := maxInflight.Load()
				if cur <= p || maxInflight.CompareAndSwap(p, cur) {
					break
				}
			}
			if cur >= 4 {
				gateOnce.Do(func() { close(gateReady) })
			}
			select {
			case <-gateReady:
			case <-time.After(2 * time.Second):
			}
			defer inflight.Add(-1)
			return origOpen(path, id, dictLookup, templateLookup, templateOpts, templateCache)
		})
		defer swapOpenSegmentFileForTest(prev)

		errs := make([]error, numSegs)
		var wg sync.WaitGroup
		for i := 0; i < numSegs; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				errs[idx] = mgr.RegisterSegment(specs[idx].path, specs[idx].fileID)
			}(i)
		}
		wg.Wait()

		if peak := maxInflight.Load(); peak < 4 {
			t.Fatalf("peak concurrent openSegmentFile=%d, want >= 4 (RegisterSegment appears to hold m.mu during open)", peak)
		}
		for i, err := range errs {
			if err != nil {
				t.Fatalf("RegisterSegment(%d): %v", i, err)
			}
			got, err := mgr.Read(specs[i].ptr)
			if err != nil {
				t.Fatalf("mgr.Read(%d): %v", i, err)
			}
			if !bytes.Equal(got, specs[i].payload) {
				t.Fatalf("mgr.Read(%d) mismatch", i)
			}
		}
	})

	t.Run("concurrent_same_id_zero_fd_leak", func(t *testing.T) {
		dir := t.TempDir()
		mgr, err := NewManager(dir)
		if err != nil {
			t.Fatalf("NewManager: %v", err)
		}
		defer func() { _ = mgr.Close() }()

		payload := bytes.Repeat([]byte("w8-same-id-payload-"), 16)
		path, fileID, ptr := writeW8TestSegment(t, dir, 0, 1, 1, payload)

		const racers = 8
		var mu sync.Mutex
		opened := make([]*File, 0, racers)
		var entered atomic.Int32
		release := make(chan struct{})
		var releaseOnce sync.Once

		origOpen := currentOpenSegmentFile()
		prev := swapOpenSegmentFileForTest(func(path string, id uint32, dictLookup DictLookup, templateLookup TemplateLookup, templateOpts templ.DecodeOptions, templateCache *templateDefCache) (*File, error) {
			if entered.Add(1) >= racers {
				releaseOnce.Do(func() { close(release) })
			}
			select {
			case <-release:
			case <-time.After(2 * time.Second):
			}
			f, err := origOpen(path, id, dictLookup, templateLookup, templateOpts, templateCache)
			if err == nil && f != nil {
				mu.Lock()
				opened = append(opened, f)
				mu.Unlock()
			}
			return f, err
		})
		defer swapOpenSegmentFileForTest(prev)

		errs := make([]error, racers)
		var wg sync.WaitGroup
		for i := 0; i < racers; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				errs[idx] = mgr.RegisterSegment(path, fileID)
			}(i)
		}
		wg.Wait()

		for i, err := range errs {
			if err != nil {
				t.Fatalf("racer %d RegisterSegment: %v", i, err)
			}
		}
		if len(opened) < 2 {
			t.Fatalf("expected >= 2 concurrent openSegmentFile calls for same ID, got %d", len(opened))
		}
		openCount := 0
		closedCount := 0
		for _, f := range opened {
			if f.closed.Load() {
				closedCount++
			} else {
				openCount++
			}
		}
		if openCount != 1 || closedCount != len(opened)-1 {
			t.Fatalf("same-ID race file states: open=%d closed=%d total=%d, want 1 open and %d closed",
				openCount, closedCount, len(opened), len(opened)-1)
		}
		got, err := mgr.Read(ptr)
		if err != nil {
			t.Fatalf("mgr.Read after same-ID race: %v", err)
		}
		if !bytes.Equal(got, payload) {
			t.Fatalf("mgr.Read payload mismatch")
		}
	})

	t.Run("close_during_open_safety", func(t *testing.T) {
		dir := t.TempDir()
		mgr, err := NewManager(dir)
		if err != nil {
			t.Fatalf("NewManager: %v", err)
		}

		payload := bytes.Repeat([]byte("w8-close-during-open-"), 16)
		path, fileID, _ := writeW8TestSegment(t, dir, 1, 1, 1, payload)

		inOpen := make(chan struct{})
		releaseOpen := make(chan struct{})
		var openedFile atomic.Pointer[File]

		origOpen := currentOpenSegmentFile()
		prev := swapOpenSegmentFileForTest(func(path string, id uint32, dictLookup DictLookup, templateLookup TemplateLookup, templateOpts templ.DecodeOptions, templateCache *templateDefCache) (*File, error) {
			close(inOpen)
			<-releaseOpen
			f, err := origOpen(path, id, dictLookup, templateLookup, templateOpts, templateCache)
			if f != nil {
				openedFile.Store(f)
			}
			return f, err
		})
		defer swapOpenSegmentFileForTest(prev)

		regErrCh := make(chan error, 1)
		var releaseOnce sync.Once
		release := func() { releaseOnce.Do(func() { close(releaseOpen) }) }
		regDrained := false
		defer func() {
			release()
			if !regDrained {
				<-regErrCh
			}
		}()
		go func() {
			regErrCh <- mgr.RegisterSegment(path, fileID)
		}()

		<-inOpen
		closeDone := make(chan error, 1)
		go func() {
			closeDone <- mgr.Close()
		}()

		select {
		case err := <-closeDone:
			if err != nil {
				t.Fatalf("mgr.Close during off-lock open: %v", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("mgr.Close blocked while RegisterSegment was in openSegmentFile")
		}

		release()
		regErr := <-regErrCh
		regDrained = true
		if !errors.Is(regErr, os.ErrClosed) {
			t.Fatalf("RegisterSegment error=%v, want os.ErrClosed", regErr)
		}
		f := openedFile.Load()
		if f == nil {
			t.Fatal("expected opened *File to be recorded")
		}
		if !f.closed.Load() {
			t.Fatal("opened *File was not closed when Manager closed during openSegmentFile")
		}
	})

	t.Run("concurrent_lookup_update_during_open", func(t *testing.T) {
		dir := t.TempDir()
		mgr, err := NewManager(dir)
		if err != nil {
			t.Fatalf("NewManager: %v", err)
		}
		defer func() { _ = mgr.Close() }()

		payload := bytes.Repeat([]byte("w8-lookup-refresh-"), 16)
		path, fileID, _ := writeW8TestSegment(t, dir, 2, 1, 1, payload)

		inOpen := make(chan struct{})
		releaseOpen := make(chan struct{})
		origOpen := currentOpenSegmentFile()
		prev := swapOpenSegmentFileForTest(func(path string, id uint32, dictLookup DictLookup, templateLookup TemplateLookup, templateOpts templ.DecodeOptions, templateCache *templateDefCache) (*File, error) {
			close(inOpen)
			<-releaseOpen
			return origOpen(path, id, dictLookup, templateLookup, templateOpts, templateCache)
		})
		defer swapOpenSegmentFileForTest(prev)

		regErrCh := make(chan error, 1)
		go func() {
			regErrCh <- mgr.RegisterSegment(path, fileID)
		}()

		<-inOpen
		var dictCalled atomic.Bool
		var templCalled atomic.Bool
		mgr.SetDictLookup(func(uint64) ([]byte, error) {
			dictCalled.Store(true)
			return nil, nil
		})
		wantOpts := templ.DecodeOptions{MaxDecodedBytes: 1 << 20, DefCacheSize: 11}
		mgr.SetTemplateLookup(func(uint64) ([]byte, error) {
			templCalled.Store(true)
			return nil, nil
		}, wantOpts)

		close(releaseOpen)
		if err := <-regErrCh; err != nil {
			t.Fatalf("RegisterSegment: %v", err)
		}

		mgr.mu.RLock()
		f := mgr.files[fileID]
		wantCache := mgr.templateDefCache
		mgr.mu.RUnlock()
		if f == nil {
			t.Fatalf("registered file %d missing", fileID)
		}
		if f.dictLookup == nil {
			t.Fatal("published *File missed concurrent SetDictLookup update")
		}
		_, _ = f.dictLookup(1)
		if !dictCalled.Load() {
			t.Fatal("published *File did not observe updated dictLookup")
		}
		if f.templateLookup == nil {
			t.Fatal("published *File missed concurrent SetTemplateLookup update")
		}
		_, _ = f.templateLookup(1)
		if !templCalled.Load() {
			t.Fatal("published *File did not observe updated templateLookup")
		}
		if f.templateDecodeOpts != wantOpts {
			t.Fatalf("published *File templateDecodeOpts=%+v, want %+v", f.templateDecodeOpts, wantOpts)
		}
		if f.templateDefCache != wantCache {
			t.Fatal("published *File did not observe updated templateDefCache")
		}
	})
}
