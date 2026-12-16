package stableio

import (
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
)

func TestSharedReadFileLifecycleAndConcurrency(t *testing.T) {
	path := filepath.Join(t.TempDir(), "seg.log")
	if err := os.WriteFile(path, []byte("hello-shared-fd"), 0o644); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	var zeroCalls atomic.Int32
	sf := NewSharedReadFile(f, func(got *SharedReadFile) {
		zeroCalls.Add(1)
	})
	if sf.File() != f || sf.Refs() != 1 {
		t.Fatalf("unexpected initial state: file=%v refs=%d", sf.File(), sf.Refs())
	}

	const workers = 16
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < workers; i++ {
		if !sf.Retain() {
			t.Fatal("Retain failed while live")
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			var buf [15]byte
			n, err := sf.File().ReadAt(buf[:], 0)
			if err != nil || n != len(buf) || string(buf[:]) != "hello-shared-fd" {
				t.Errorf("ReadAt failed: n=%d err=%v data=%q", n, err, string(buf[:n]))
			}
			if err := sf.Release(); err != nil {
				t.Errorf("worker Release: %v", err)
			}
		}()
	}
	close(start)
	wg.Wait()

	if zeroCalls.Load() != 0 || sf.Refs() != 1 {
		t.Fatalf("expected refs=1 zeroCalls=0 before final release, got refs=%d zeroCalls=%d", sf.Refs(), zeroCalls.Load())
	}
	if err := sf.Release(); err != nil {
		t.Fatalf("final Release: %v", err)
	}
	if zeroCalls.Load() != 1 || sf.Refs() != 0 {
		t.Fatalf("expected refs=0 zeroCalls=1 after final release, got refs=%d zeroCalls=%d", sf.Refs(), zeroCalls.Load())
	}
	if sf.Retain() {
		t.Fatal("Retain succeeded after final release")
	}
	if _, err := f.Stat(); err == nil {
		t.Fatal("underlying file still open after final release")
	}
}
