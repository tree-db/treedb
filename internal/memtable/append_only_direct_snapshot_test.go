package memtable

import (
	"bytes"
	"fmt"
	"testing"
)

func TestBuildSortedLatestSnapshotAvoidsIndexBufAllocation(t *testing.T) {
	m := NewAppendOnlyWithEntryCapacity(512)
	for i := 0; i < 400; i++ {
		seq := (i * 197) % 400
		k := []byte(fmt.Sprintf("tenant:%02d/entity:%06d", seq%7, seq))
		m.Set(k, []byte(fmt.Sprintf("val-%d", i)))
	}
	m.Freeze()

	m.mu.Lock()
	if cap(m.indexBuf) != 0 {
		m.mu.Unlock()
		t.Fatalf("expected fresh memtable indexBuf cap=0, got %d", cap(m.indexBuf))
	}
	m.rebuildLatestIndexLocked()
	if len(m.sortedRuns) != 0 {
		m.mu.Unlock()
		t.Fatalf("expected sortedRuns cleared before direct-sort test, got %d", len(m.sortedRuns))
	}
	snap := m.buildSortedLatestSnapshotLocked()
	indexBufCap := cap(m.indexBuf)
	view := m.dataViewLocked()
	m.mu.Unlock()

	if indexBufCap != 0 {
		t.Fatalf("buildSortedLatestSnapshotLocked allocated m.indexBuf (cap=%d), want 0", indexBufCap)
	}
	if len(snap) != 400 {
		t.Fatalf("snapshot len = %d, want 400", len(snap))
	}
	for i := 1; i < len(snap); i++ {
		if bytes.Compare(view.entryKey(snap[i-1]), view.entryKey(snap[i])) >= 0 {
			t.Fatalf("snapshot keys not strictly sorted at %d", i)
		}
	}
}

func BenchmarkBuildSortedLatestSnapshotVarlen(b *testing.B) {
	const n = 4096
	keys := make([][]byte, n)
	val := []byte("value-payload-0123456789abcdef")
	for i := 0; i < n; i++ {
		seq := (i * 7919) % n
		keys[i] = []byte(fmt.Sprintf("tenant:%03d/stream:%03d/entity:%08d", seq%16, seq%97, seq))
	}
	b.ReportAllocs()
	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		b.StopTimer()
		m := NewAppendOnlyWithEntryCapacity(n)
		for i := 0; i < n; i++ {
			m.Set(keys[i], val)
		}
		m.Freeze()
		b.StartTimer()
		m.mu.Lock()
		snap := m.buildSortedLatestSnapshotLocked()
		m.mu.Unlock()
		if len(snap) != n {
			b.Fatalf("len=%d want %d", len(snap), n)
		}
	}
}
