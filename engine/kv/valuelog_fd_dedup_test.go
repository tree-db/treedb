package kv

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"treedb.dev/engine/db"
)

func vlogFDDedupListSegments(t *testing.T, dir, prefix string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		t.Fatalf("ReadDir(%s): %v", dir, err)
	}
	var names []string
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		if strings.HasPrefix(e.Name(), prefix) && strings.HasSuffix(e.Name(), ".log") {
			names = append(names, e.Name())
		}
	}
	sort.Strings(names)
	return names
}

func vlogFDDedupCreateSealedSegments(t *testing.T, dir string, minSegments int, outerLeavesInVlog bool) ([]string, []string, []byte) {
	t.Helper()
	opts := Options{
		Dir:                        dir,
		IndexOuterLeavesInValueLog: outerLeavesInVlog,
		ValueLog: db.ValueLogOptions{
			ForcePointers:    true,
			PointerThreshold: 64,
			Compression:      db.ValueLogCompressionOff,
			Generational: db.ValueLogGenerationConfig{
				HotSegmentTargetBytes:  16 << 10,
				WarmSegmentTargetBytes: 16 << 10,
				ColdSegmentTargetBytes: 16 << 10,
			},
		},
	}
	d, err := Open(opts)
	if err != nil {
		t.Fatalf("Open(create): %v", err)
	}
	vlogDir := filepath.Join(dir, "value_vlog")
	val := bytes.Repeat([]byte("v"), 4096)
	var keys []string
	for round := 0; round < minSegments+4; round++ {
		for i := 0; i < 6; i++ {
			k := fmt.Sprintf("k-%04d-%02d", round, i)
			if err := d.Set([]byte(k), val); err != nil {
				_ = d.Close()
				t.Fatalf("Set: %v", err)
			}
			keys = append(keys, k)
		}
		if err := d.Checkpoint(); err != nil {
			_ = d.Close()
			t.Fatalf("Checkpoint(%d): %v", round, err)
		}
		if segs := vlogFDDedupListSegments(t, vlogDir, "value-"); len(segs) >= minSegments {
			break
		}
	}

	// Check live FD counts while DB is still open (before Close).
	liveSegs := vlogFDDedupListSegments(t, vlogDir, "value-")
	if liveCounts, supported, err := vlogFDDedupCountOpenFDsByPath(vlogDir); err != nil {
		_ = d.Close()
		t.Fatalf("count live open FDs: %v", err)
	} else if supported && len(liveSegs) > 1 {
		maxSealedLive := 0
		for _, name := range liveSegs[:len(liveSegs)-1] {
			if c := liveCounts[name]; c > maxSealedLive {
				maxSealedLive = c
			}
		}
		activeCount := liveCounts[liveSegs[len(liveSegs)-1]]
		t.Logf("Live(before Close): segments=%d maxSealedPerSeg=%d activeSeg=%s:%d", len(liveSegs), maxSealedLive, liveSegs[len(liveSegs)-1], activeCount)
		if maxSealedLive > 2 {
			_ = d.Close()
			t.Fatalf("Live(before Close): max open FDs per sealed value_vlog segment = %d (want <= 2)", maxSealedLive)
		}
	}

	if err := d.Close(); err != nil {
		t.Fatalf("Close(create): %v", err)
	}
	segs := vlogFDDedupListSegments(t, vlogDir, "value-")
	if len(segs) < minSegments {
		t.Fatalf("expected at least %d value_vlog segments, got %d (%v)", minSegments, len(segs), segs)
	}
	return segs, keys, val
}

func vlogFDDedupVerifyReadsKV(t *testing.T, d *DB, keys []string, want []byte) {
	t.Helper()
	for _, k := range keys {
		got, err := d.Get([]byte(k))
		if err != nil {
			t.Fatalf("Get(%s): %v", k, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("Get(%s): value mismatch (len=%d want=%d)", k, len(got), len(want))
		}
	}
}

func vlogFDDedupVerifyReadsBackend(t *testing.T, b *db.DB, keys []string, want []byte) {
	t.Helper()
	for _, k := range keys {
		got, err := b.Get([]byte(k))
		if err != nil {
			t.Fatalf("backend.Get(%s): %v", k, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("backend.Get(%s): value mismatch (len=%d want=%d)", k, len(got), len(want))
		}
	}
}

func TestVlogFDDedupOpenAndReopen(t *testing.T) {
	dir := t.TempDir()
	segs, keys, wantVal := vlogFDDedupCreateSealedSegments(t, dir, 16, false)
	vlogDir := filepath.Join(dir, "value_vlog")

	countsAfterCreateClose, supported, err := vlogFDDedupCountOpenFDsByPath(vlogDir)
	if err != nil {
		t.Fatalf("count open FDs after create close: %v", err)
	}
	if !supported {
		t.Skip("OS open FD inspection unsupported on this platform")
	}
	if len(countsAfterCreateClose) != 0 {
		t.Fatalf("expected 0 open value_vlog FDs after create Close, got %v", countsAfterCreateClose)
	}

	assertBounded := func(label string, counts map[string]int) {
		t.Helper()
		total, maxPerSeg := 0, 0
		for _, name := range segs {
			c := counts[name]
			total += c
			if c > maxPerSeg {
				maxPerSeg = c
			}
		}
		t.Logf("%s: segments=%d totalFDs=%d maxPerSeg=%d sample=%s:%d", label, len(segs), total, maxPerSeg, segs[0], counts[segs[0]])
		if maxPerSeg > 1 {
			t.Errorf("%s: max open FDs per sealed value_vlog segment = %d (want <= 1); total=%d across %d segments", label, maxPerSeg, total, len(segs))
		}
	}

	assertZeroLeaks := func(label string) {
		t.Helper()
		afterClose, _, err := vlogFDDedupCountOpenFDsByPath(vlogDir)
		if err != nil {
			t.Fatalf("%s: count open FDs after Close: %v", label, err)
		}
		if len(afterClose) != 0 {
			t.Fatalf("%s: FD leak after Close: %v", label, afterClose)
		}
	}

	// Case 1: Reopen via OpenBackend (no caching layer).
	{
		backend, closeFn, err := OpenBackend(Options{Dir: dir})
		if err != nil {
			t.Fatalf("OpenBackend: %v", err)
		}
		counts, _, err := vlogFDDedupCountOpenFDsByPath(vlogDir)
		if err != nil {
			_ = closeFn()
			t.Fatalf("count open FDs on OpenBackend: %v", err)
		}
		assertBounded("OpenBackend", counts)
		vlogFDDedupVerifyReadsBackend(t, backend, keys, wantVal)
		if err := closeFn(); err != nil {
			t.Fatalf("Close(OpenBackend): %v", err)
		}
		assertZeroLeaks("OpenBackend")
	}

	// Case 2: Reopen via Open(ReadOnly: true).
	{
		d, err := Open(Options{Dir: dir, ReadOnly: true})
		if err != nil {
			t.Fatalf("Open(ReadOnly): %v", err)
		}
		counts, _, err := vlogFDDedupCountOpenFDsByPath(vlogDir)
		if err != nil {
			_ = d.Close()
			t.Fatalf("count open FDs on Open(ReadOnly): %v", err)
		}
		assertBounded("Open(ReadOnly)", counts)
		vlogFDDedupVerifyReadsKV(t, d, keys, wantVal)
		if err := d.Close(); err != nil {
			t.Fatalf("Close(ReadOnly): %v", err)
		}
		assertZeroLeaks("Open(ReadOnly)")
	}

	// Case 3: Reopen via Open (cached mode).
	{
		d, err := Open(Options{Dir: dir})
		if err != nil {
			t.Fatalf("Open(reopen): %v", err)
		}
		counts, _, err := vlogFDDedupCountOpenFDsByPath(vlogDir)
		if err != nil {
			_ = d.Close()
			t.Fatalf("count open FDs on Open: %v", err)
		}
		assertBounded("Open", counts)
		vlogFDDedupVerifyReadsKV(t, d, keys, wantVal)
		if err := d.Close(); err != nil {
			t.Fatalf("Close(reopen): %v", err)
		}
		assertZeroLeaks("Open")
	}

	// Case 4: Reopen via OpenBackendWithCachedLeafLog.
	{
		backend, closeFn, err := OpenBackendWithCachedLeafLog(Options{Dir: dir})
		if err != nil {
			t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
		}
		counts, _, err := vlogFDDedupCountOpenFDsByPath(vlogDir)
		if err != nil {
			_ = closeFn()
			t.Fatalf("count open FDs on OpenBackendWithCachedLeafLog: %v", err)
		}
		assertBounded("OpenBackendWithCachedLeafLog", counts)
		vlogFDDedupVerifyReadsBackend(t, backend, keys, wantVal)
		if err := closeFn(); err != nil {
			t.Fatalf("Close(OpenBackendWithCachedLeafLog): %v", err)
		}
		assertZeroLeaks("OpenBackendWithCachedLeafLog")
	}
}

func TestVlogFDDedupOuterLeafAndValueLogGC(t *testing.T) {
	dir := t.TempDir()
	segs, keys, wantVal := vlogFDDedupCreateSealedSegments(t, dir, 16, true)
	vlogDir := filepath.Join(dir, "value_vlog")
	leafDir := filepath.Join(dir, "leaf_vlog")

	if _, supported, err := vlogFDDedupCountOpenFDsByPath(vlogDir); err != nil {
		t.Fatalf("count open FDs: %v", err)
	} else if !supported {
		t.Skip("OS open FD inspection unsupported on this platform")
	}

	d, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	counts, _, err := vlogFDDedupCountOpenFDsByPath(vlogDir)
	if err != nil {
		_ = d.Close()
		t.Fatalf("count open value_vlog FDs: %v", err)
	}
	maxPerSeg := 0
	for _, name := range segs {
		if c := counts[name]; c > maxPerSeg {
			maxPerSeg = c
		}
	}
	if maxPerSeg > 1 {
		_ = d.Close()
		t.Fatalf("Open(outer-leaf): max open FDs per sealed value_vlog segment = %d (want <= 1)", maxPerSeg)
	}

	leafSegs := vlogFDDedupListSegments(t, leafDir, "leaf-")
	if len(leafSegs) > 0 {
		leafCounts, _, err := vlogFDDedupCountOpenFDsByPath(leafDir)
		if err != nil {
			_ = d.Close()
			t.Fatalf("count open leaf_vlog FDs: %v", err)
		}
		maxLeafPerSeg := 0
		for _, name := range leafSegs {
			if c := leafCounts[name]; c > maxLeafPerSeg {
				maxLeafPerSeg = c
			}
		}
		t.Logf("Open(outer-leaf): value_segs=%d maxVlogFD=%d leaf_segs=%d maxLeafFD=%d", len(segs), maxPerSeg, len(leafSegs), maxLeafPerSeg)
		if maxLeafPerSeg > 2 {
			_ = d.Close()
			t.Fatalf("Open(outer-leaf): max open FDs per leaf_vlog segment = %d (want <= 2)", maxLeafPerSeg)
		}
	}

	// Delete half the keys, checkpoint, and run ValueLogGC to verify deletion
	// and handle retirement work cleanly with shared read FDs.
	half := len(keys) / 2
	for _, k := range keys[:half] {
		if err := d.Delete([]byte(k)); err != nil {
			_ = d.Close()
			t.Fatalf("Delete(%s): %v", k, err)
		}
	}
	if err := d.Checkpoint(); err != nil {
		_ = d.Close()
		t.Fatalf("Checkpoint(after delete): %v", err)
	}
	if _, err := d.ValueLogGC(context.Background(), ValueLogGCOptions{}); err != nil {
		_ = d.Close()
		t.Fatalf("ValueLogGC: %v", err)
	}
	vlogFDDedupVerifyReadsKV(t, d, keys[half:], wantVal)

	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if afterVlog, _, err := vlogFDDedupCountOpenFDsByPath(vlogDir); err != nil {
		t.Fatalf("count value_vlog FDs after Close: %v", err)
	} else if len(afterVlog) != 0 {
		t.Fatalf("value_vlog FD leak after GC+Close: %v", afterVlog)
	}
	if afterLeaf, _, err := vlogFDDedupCountOpenFDsByPath(leafDir); err != nil {
		t.Fatalf("count leaf_vlog FDs after Close: %v", err)
	} else if len(afterLeaf) != 0 {
		t.Fatalf("leaf_vlog FD leak after GC+Close: %v", afterLeaf)
	}
}
