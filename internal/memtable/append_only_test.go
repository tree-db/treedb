package memtable

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/cespare/xxhash/v2"
	batchpkg "treedb.dev/engine/batch"
	"treedb.dev/engine/page"
	"treedb.dev/internal/node"
)

func TestAppendOnlyNextCapacityGrowthPolicy(t *testing.T) {
	tests := []struct {
		name    string
		current int
		want    int
	}{
		{name: "below-min", current: appendOnlyMinInitialEntries - 1, want: appendOnlyMinInitialEntries},
		{name: "below-cutoff-quadruples", current: appendOnlyMinInitialEntries, want: appendOnlyMinInitialEntries * 4},
		{name: "just-below-cutoff-quadruples", current: appendOnlyAggressiveGrowCutoff - 1, want: (appendOnlyAggressiveGrowCutoff - 1) * 4},
		{name: "at-cutoff-doubles", current: appendOnlyAggressiveGrowCutoff, want: appendOnlyAggressiveGrowCutoff * 2},
		{name: "above-cutoff-doubles", current: appendOnlyAggressiveGrowCutoff + 1, want: (appendOnlyAggressiveGrowCutoff + 1) * 2},
	}

	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			if got := appendOnlyNextCapacity(tc.current); got != tc.want {
				t.Fatalf("appendOnlyNextCapacity(%d)=%d want=%d", tc.current, got, tc.want)
			}
		})
	}
}

func TestAppendOnlyInlineGrowthSkipsIntermediateDoublingBelowCutoff(t *testing.T) {
	mt := &AppendOnly{
		entries:        make([]appendOnlyEntry, appendOnlyMinInitialEntries),
		baseEntriesLen: appendOnlyMinInitialEntries,
		ordered:        true,
		lastIdx:        -1,
	}
	if got := cap(mt.entries); got != appendOnlyMinInitialEntries {
		t.Fatalf("initial cap(entries)=%d want=%d", got, appendOnlyMinInitialEntries)
	}

	growthCaps := make([]int, 0, 2)
	lastCap := cap(mt.entries)
	value := []byte("v")
	for i := 0; i < appendOnlyMinInitialEntries*2+1; i++ {
		var key [8]byte
		binary.BigEndian.PutUint64(key[:], uint64(i))
		mt.Set(key[:], value)
		if got := cap(mt.entries); got != lastCap {
			growthCaps = append(growthCaps, got)
			lastCap = got
		}
	}

	if len(growthCaps) != 1 {
		t.Fatalf("growth caps=%v want exactly one growth step", growthCaps)
	}
	if growthCaps[0] < appendOnlyMinInitialEntries*4 {
		t.Fatalf("growth cap=%d want >= %d", growthCaps[0], appendOnlyMinInitialEntries*4)
	}
}

func BenchmarkAppendOnlyBatchReserveGrowth(b *testing.B) {
	const (
		batchEntries = 500
		batches      = 400
	)

	b.ReportAllocs()
	before := AppendOnlyEntryReserveStatsSnapshot()
	for i := 0; i < b.N; i++ {
		DropAppendOnlyEntryPools()
		mt := NewAppendOnlyWithEntryCapacity(appendOnlyMinInitialEntries)
		var key [appendOnlyInlineKeyLen]byte
		seq := uint64(0)
		for batch := 0; batch < batches; batch++ {
			mt.mu.Lock()
			mt.reserveAdditionalEntriesLocked(batchEntries)
			for j := 0; j < batchEntries; j++ {
				binary.BigEndian.PutUint64(key[:], seq)
				mt.appendEntryLocked(key[:], nil, page.ValuePtr{}, node.FlagInline, page.EntryRevision(seq+1), false, true)
				seq++
			}
			mt.mu.Unlock()
		}
		mt.ReleaseDropEntries()
	}
	after := AppendOnlyEntryReserveStatsSnapshot()
	if b.N > 0 {
		b.ReportMetric(float64(after.GrowCallsTotal-before.GrowCallsTotal)/float64(b.N), "reserve_grows/op")
		b.ReportMetric(float64(after.GrowBytesTotal-before.GrowBytesTotal)/float64(b.N)/(1<<20), "reserve_grow_MiB/op")
	}
}

func BenchmarkAppendOnlyEntryPoolLargeHintReuse(b *testing.B) {
	const entries = 1 << 17

	DropAppendOnlyEntryPools()
	b.Cleanup(DropAppendOnlyEntryPools)
	putAppendOnlyEntries(make([]appendOnlyEntry, 0, entries))

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		reused := getAppendOnlyEntries(entries)
		putAppendOnlyEntries(reused[:0])
	}
}

func BenchmarkAppendOnlySetBorrowValueSmallKeyAllocs(b *testing.B) {
	DropAppendOnlyEntryPools()
	b.Cleanup(DropAppendOnlyEntryPools)

	mt := NewAppendOnlyWithEntryCapacity(b.N)
	mt.ReserveAdditionalEntries(b.N)
	value := []byte("borrowed-value")
	var key [16]byte

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		binary.BigEndian.PutUint64(key[8:], uint64(i))
		mt.SetEntryBorrowValue(key[:], value, page.ValuePtr{}, node.FlagInline)
	}
}

func TestAppendOnlyInitialEntriesForCapacity(t *testing.T) {
	t.Run("pointer-estimate", func(t *testing.T) {
		capacity := defaultMemtableCapacity
		got := appendOnlyInitialEntriesForCapacity(capacity, appendOnlyEstimatedBytesPerEntryPointer)
		want := capacity / appendOnlyEstimatedBytesPerEntryPointer
		if got != want {
			t.Fatalf("pointer estimate entries=%d want=%d", got, want)
		}
	})

	t.Run("custom-estimate", func(t *testing.T) {
		capacity := 96 * 200
		got := appendOnlyInitialEntriesForCapacity(capacity, 96)
		if got != 200 {
			t.Fatalf("custom estimate entries=%d want=%d", got, 200)
		}
	})

	t.Run("minimum-clamp", func(t *testing.T) {
		got := appendOnlyInitialEntriesForCapacity(1, 1<<20)
		if got != appendOnlyMinInitialEntries {
			t.Fatalf("min clamp entries=%d want=%d", got, appendOnlyMinInitialEntries)
		}
	})
}

func TestAppendOnlyInitialEntriesForCount(t *testing.T) {
	t.Run("exact-count", func(t *testing.T) {
		got := appendOnlyInitialEntriesForCount(200)
		if got != 200 {
			t.Fatalf("entry count=%d want=%d", got, 200)
		}
	})

	t.Run("minimum-clamp", func(t *testing.T) {
		got := appendOnlyInitialEntriesForCount(1)
		if got != appendOnlyMinInitialEntries {
			t.Fatalf("min clamp entries=%d want=%d", got, appendOnlyMinInitialEntries)
		}
	})

	t.Run("maximum-clamp", func(t *testing.T) {
		got := appendOnlyInitialEntriesForCount(appendOnlyMaxInitialEntries + 1)
		if got != appendOnlyMaxInitialEntries {
			t.Fatalf("max clamp entries=%d want=%d", got, appendOnlyMaxInitialEntries)
		}
	})
}

func TestAppendOnlyTrimEntryCapacityPreservesUnorderedEntries(t *testing.T) {
	m := NewAppendOnlyWithEntryCapacity(4096)

	m.Set([]byte("k3"), []byte("old3"))
	m.Set([]byte("k1"), []byte("old1"))
	m.Set([]byte("k2"), []byte("v2"))
	m.Set([]byte("k1"), []byte("new1"))
	m.Delete([]byte("k3"))

	beforeCap := m.EntryCapacity()
	beforeBytes := m.EntryBackingBytes()
	if beforeCap <= appendOnlyMinInitialEntries {
		t.Fatalf("test setup capacity=%d want above min=%d", beforeCap, appendOnlyMinInitialEntries)
	}

	before, after := m.TrimEntryCapacity(1)
	if before != beforeBytes {
		t.Fatalf("trim before bytes=%d want %d", before, beforeBytes)
	}
	if after >= before {
		t.Fatalf("trim after bytes=%d want below before=%d", after, before)
	}
	if got := m.EntryCapacity(); got < m.Len() {
		t.Fatalf("entry capacity after trim=%d below len=%d", got, m.Len())
	}

	if got, del, ok := m.Get([]byte("k1")); !ok || del || string(got) != "new1" {
		t.Fatalf("Get(k1)=(%q,%v,%v), want (new1,false,true)", string(got), del, ok)
	}
	if got, del, ok := m.Get([]byte("k2")); !ok || del || string(got) != "v2" {
		t.Fatalf("Get(k2)=(%q,%v,%v), want (v2,false,true)", string(got), del, ok)
	}
	if got, del, ok := m.Get([]byte("k3")); !ok || !del || got != nil {
		t.Fatalf("Get(k3)=(%v,%v,%v), want tombstone", got, del, ok)
	}

	it := m.NewIterator(nil, nil)
	defer func() { _ = it.Close() }()
	want := []struct {
		key     string
		value   string
		deleted bool
	}{
		{key: "k1", value: "new1"},
		{key: "k2", value: "v2"},
		{key: "k3", deleted: true},
	}
	for i, w := range want {
		if !it.Valid() {
			t.Fatalf("iterator ended at %d", i)
		}
		if got := string(it.Key()); got != w.key {
			t.Fatalf("iterator key[%d]=%q want %q", i, got, w.key)
		}
		if got := it.IsDeleted(); got != w.deleted {
			t.Fatalf("iterator deleted[%d]=%v want %v", i, got, w.deleted)
		}
		if !w.deleted && string(it.Value()) != w.value {
			t.Fatalf("iterator value[%d]=%q want %q", i, string(it.Value()), w.value)
		}
		it.Next()
	}
	if it.Valid() {
		t.Fatalf("iterator has extra key %q", string(it.Key()))
	}
}

func TestAppendOnlyCRUD(t *testing.T) {
	m := NewAppendOnlyWithCapacity(0)

	m.Set([]byte("k2"), []byte("v2"))
	m.Set([]byte("k1"), []byte("v1"))
	m.Set([]byte("k1"), []byte("v1b"))
	m.Delete([]byte("k2"))

	val, del, ok := m.Get([]byte("k1"))
	if !ok || del || string(val) != "v1b" {
		t.Fatalf("Get(k1) = (%q,%v,%v), want (v1b,false,true)", string(val), del, ok)
	}

	val, del, ok = m.Get([]byte("k2"))
	if !ok || !del || val != nil {
		t.Fatalf("Get(k2) = (%v,%v,%v), want (nil,true,true)", val, del, ok)
	}
}

func TestAppendOnlyKeyPartsOwnsKeyBytes(t *testing.T) {
	m := NewAppendOnlyWithCapacity(0)
	first := []byte("city\x00\x00")
	second := []byte("user-0001")
	m.SetInlineNilKeyParts(first, second)

	first[0] = 'x'
	second[0] = 'x'

	key := []byte("city\x00\x00user-0001")
	value, _, flags, found := m.GetEntry(key)
	if !found {
		t.Fatalf("missing key built from original parts")
	}
	if flags != node.FlagInline {
		t.Fatalf("flags=%08b want inline", flags)
	}
	if value != nil {
		t.Fatalf("value=%q want nil", value)
	}
	if _, _, _, found := m.GetEntry([]byte("xity\x00\x00xser-0001")); found {
		t.Fatalf("mutated caller key parts affected stored key")
	}
}

func TestAppendOnlyDeleteKeyPartsOwnsKeyBytes(t *testing.T) {
	m := NewAppendOnlyWithCapacity(0)
	first := []byte("city\x00\x00")
	second := []byte("user-0001")
	m.DeleteKeyParts(first, second)

	first[0] = 'x'
	second[0] = 'x'

	_, deleted, found := m.Get([]byte("city\x00\x00user-0001"))
	if !found || !deleted {
		t.Fatalf("Get(original)=(deleted=%v,found=%v) want tombstone", deleted, found)
	}
	if _, _, found := m.Get([]byte("xity\x00\x00xser-0001")); found {
		t.Fatalf("mutated caller key parts affected stored tombstone")
	}
}

func TestAppendOnlyApplyStealEntryFunc(t *testing.T) {
	m := NewAppendOnlyWithEntryCapacity(3)
	err := m.ApplyStealEntryFunc(3, func(i int) (key, value []byte, ptr page.ValuePtr, flags byte, err error) {
		return []byte{byte('a' + i)}, []byte{byte('v' + i)}, page.ValuePtr{}, node.FlagInline, nil
	})
	if err != nil {
		t.Fatalf("ApplyStealEntryFunc: %v", err)
	}
	for i := 0; i < 3; i++ {
		key := []byte{byte('a' + i)}
		value, _, flags, found := m.GetEntry(key)
		if !found {
			t.Fatalf("missing key %q", key)
		}
		if flags != node.FlagInline {
			t.Fatalf("key %q flags=%08b want inline", key, flags)
		}
		if got, want := string(value), string([]byte{byte('v' + i)}); got != want {
			t.Fatalf("key %q value=%q want=%q", key, got, want)
		}
	}
}

func TestAppendOnlyApplyStealEntryFuncStopsOnError(t *testing.T) {
	m := NewAppendOnlyWithEntryCapacity(3)
	errStop := errors.New("stop")
	err := m.ApplyStealEntryFunc(3, func(i int) (key, value []byte, ptr page.ValuePtr, flags byte, err error) {
		if i == 1 {
			return nil, nil, page.ValuePtr{}, 0, errStop
		}
		return []byte{byte('a' + i)}, []byte{byte('v' + i)}, page.ValuePtr{}, node.FlagInline, nil
	})
	if !errors.Is(err, errStop) {
		t.Fatalf("ApplyStealEntryFunc err=%v want %v", err, errStop)
	}
	if got := m.Len(); got != 1 {
		t.Fatalf("Len=%d want 1", got)
	}
}

func TestAppendOnlyApplyStealEntryFuncRejectsNilEmitter(t *testing.T) {
	m := NewAppendOnlyWithEntryCapacity(3)
	if err := m.ApplyStealEntryFunc(1, nil); err == nil {
		t.Fatalf("ApplyStealEntryFunc with nil emitter returned nil")
	}
}

func TestAppendOnlyIteratorSortedLatest(t *testing.T) {
	m := NewAppendOnlyWithCapacity(0)

	// Out-of-order + duplicate key forces sort/dedup snapshot path.
	m.Set([]byte("k2"), []byte("v2"))
	m.Set([]byte("k1"), []byte("v1"))
	m.Set([]byte("k1"), []byte("v1b"))
	m.Delete([]byte("k2"))

	it := m.NewIterator(nil, nil)
	defer func() { _ = it.Close() }()

	if !it.Valid() || string(it.Key()) != "k1" {
		t.Fatalf("first key = %q, want k1", string(it.Key()))
	}
	if got := string(it.Value()); got != "v1b" {
		t.Fatalf("k1 value = %q, want v1b", got)
	}
	it.Next()

	if !it.Valid() || string(it.Key()) != "k2" {
		t.Fatalf("second key = %q, want k2", string(it.Key()))
	}
	_, _, flags := it.UnsafeEntry()
	if flags&node.FlagTombstone == 0 {
		t.Fatalf("k2 should be tombstone, flags=%d", flags)
	}
	it.Next()

	if it.Valid() {
		t.Fatalf("iterator should be exhausted")
	}
}

func TestAppendOnlySortedRunsFrozenLookupsIteratorDuplicatesAndTombstones(t *testing.T) {
	m := NewAppendOnlyWithCapacity(0)
	m.Set([]byte("k3"), []byte("old3"))
	m.Set([]byte("k1"), []byte("old1")) // order break: [k3], [k1]
	m.Set([]byte("k2"), []byte("v2"))   // extends second sorted run
	m.Set([]byte("k1"), []byte("new1")) // duplicate starts a newer run
	m.Delete([]byte("k3"))              // tombstone extends duplicate run

	if m.ordered {
		t.Fatalf("expected unordered sorted-run state")
	}
	if got := len(m.sortedRuns); got != 3 {
		t.Fatalf("sorted run count=%d want=3", got)
	}
	if got := m.latest.len() + m.latest64.len(); got != 0 {
		t.Fatalf("hash latest index len=%d want 0 before fallback", got)
	}

	m.Freeze()
	if got, del, ok := m.Get([]byte("k1")); !ok || del || string(got) != "new1" {
		t.Fatalf("frozen Get(k1)=(%q,%v,%v), want (new1,false,true)", string(got), del, ok)
	}
	if got, del, ok := m.Get([]byte("k3")); !ok || !del || got != nil {
		t.Fatalf("frozen Get(k3)=(%v,%v,%v), want tombstone", got, del, ok)
	}
	if got, ptr, flags, ok := m.GetEntry([]byte("k2")); !ok || string(got) != "v2" || ptr != (page.ValuePtr{}) || flags != node.FlagInline {
		t.Fatalf("frozen GetEntry(k2)=(%q,%+v,%d,%v), want (v2,zero,%d,true)", string(got), ptr, flags, ok, node.FlagInline)
	}

	it := m.NewIterator(nil, nil)
	defer func() { _ = it.Close() }()
	want := []struct {
		key     string
		value   string
		deleted bool
	}{
		{key: "k1", value: "new1"},
		{key: "k2", value: "v2"},
		{key: "k3", deleted: true},
	}
	for i, w := range want {
		if !it.Valid() {
			t.Fatalf("iterator ended at %d", i)
		}
		if got := string(it.Key()); got != w.key {
			t.Fatalf("iterator key[%d]=%q want %q", i, got, w.key)
		}
		if got := it.IsDeleted(); got != w.deleted {
			t.Fatalf("iterator deleted[%d]=%v want %v", i, got, w.deleted)
		}
		if !w.deleted && string(it.Value()) != w.value {
			t.Fatalf("iterator value[%d]=%q want %q", i, string(it.Value()), w.value)
		}
		it.Next()
	}
	if it.Valid() {
		t.Fatalf("iterator has extra key %q", string(it.Key()))
	}
}

func TestAppendOnlySortedRunsFallbackBuildsHashIndexAfterRunCap(t *testing.T) {
	m := NewAppendOnlyWithCapacity(0)
	for i := 0; i < appendOnlySortedRunMaxCount+2; i++ {
		v := appendOnlySortedRunMaxCount + 2 - i
		key := []byte{byte(v >> 8), byte(v)}
		m.Set(key, []byte{byte(i)})
	}
	m.mu.RLock()
	runCount := len(m.sortedRuns)
	latestDirty := m.latestDirty
	latestLen := m.latest.len() + m.latest64.len()
	count := m.count
	m.mu.RUnlock()
	if runCount != 0 {
		t.Fatalf("sorted run count after cap fallback=%d want 0", runCount)
	}
	if latestDirty {
		t.Fatalf("latestDirty=true after cap fallback")
	}
	if latestLen != count {
		t.Fatalf("latest index len=%d want count=%d", latestLen, count)
	}
}

func TestAppendOnlyResetClearsLatestIndex(t *testing.T) {
	m := NewAppendOnlyWithCapacity(0)
	m.Set([]byte("k1"), []byte("v1"))
	m.Set([]byte("k2"), []byte("v2"))
	m.Reset()

	if v, del, ok := m.Get([]byte("k1")); ok || del || v != nil {
		t.Fatalf("Get(k1) after reset = (%v,%v,%v), want (nil,false,false)", v, del, ok)
	}

	it := m.NewIterator(nil, nil)
	if it.Valid() {
		t.Fatalf("iterator should be empty after reset")
	}
	if err := it.Close(); err != nil {
		t.Fatalf("iterator close after reset: %v", err)
	}

	m.Set([]byte("k1"), []byte("v1b"))
	v, del, ok := m.Get([]byte("k1"))
	if !ok || del || string(v) != "v1b" {
		t.Fatalf("Get(k1) after reset+set = (%q,%v,%v), want (v1b,false,true)", string(v), del, ok)
	}
}

func TestAppendOnlyGetOnly8ByteKeysNoPanic(t *testing.T) {
	m := NewAppendOnlyWithCapacity(0)

	var k2 [8]byte
	var k1 [8]byte
	binary.BigEndian.PutUint64(k2[:], 2)
	binary.BigEndian.PutUint64(k1[:], 1)

	m.Set(k2[:], []byte("v2"))
	m.Set(k1[:], []byte("v1"))
	m.Set(k1[:], []byte("v1b"))

	// Build latest index cache; with only 8-byte keys this populates latest64 but
	// may leave latest nil.
	it := m.NewIterator(nil, nil)
	_ = it.Close()

	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("unexpected panic for 8-byte-key lookup fast path: %v", r)
		}
	}()

	if v, del, ok := m.Get(k1[:]); !ok || del || string(v) != "v1b" {
		t.Fatalf("Get(k1)=(%q,%v,%v), want (v1b,false,true)", string(v), del, ok)
	}
	if _, _, ok := m.Get([]byte("not-8-byte-key")); ok {
		t.Fatalf("expected non-8-byte key miss")
	}
	if _, _, _, ok := m.GetEntry([]byte("another-miss")); ok {
		t.Fatalf("expected GetEntry miss")
	}
}

func TestAppendOnlyOrderedGetAndGetEntryFastPath(t *testing.T) {
	keyKinds := []struct {
		name    string
		makeKey func(uint64) []byte
	}{
		{
			name: "non-8-byte",
			makeKey: func(v uint64) []byte {
				return []byte{byte('a' + v)}
			},
		},
		{
			name: "8-byte",
			makeKey: func(v uint64) []byte {
				k := make([]byte, 8)
				binary.BigEndian.PutUint64(k, v)
				return k
			},
		},
	}
	states := []struct {
		name   string
		frozen bool
	}{
		{name: "mutable", frozen: false},
		{name: "frozen", frozen: true},
	}

	for _, kk := range keyKinds {
		kk := kk
		for _, state := range states {
			state := state
			t.Run(kk.name+"/"+state.name, func(t *testing.T) {
				m := NewAppendOnlyWithCapacity(0)

				hitKey := kk.makeKey(1)
				tombstoneKey := kk.makeKey(2)
				emptyKey := kk.makeKey(3)
				pointerKey := kk.makeKey(4)
				missKey := kk.makeKey(5)

				m.Set(hitKey, []byte("value-hit"))
				m.Delete(tombstoneKey)
				m.Set(emptyKey, []byte{})
				ptrWant := page.ValuePtr{Offset: 123, Length: 456, FileID: 7}
				m.SetEntry(pointerKey, nil, ptrWant, node.FlagPointer)

				if !m.ordered {
					t.Fatalf("expected memtable to stay ordered for fast path")
				}
				if state.frozen {
					m.Freeze()
				}

				if got, del, ok := m.Get(hitKey); !ok || del || string(got) != "value-hit" {
					t.Fatalf("Get(hit) = (%q,%v,%v), want (value-hit,false,true)", string(got), del, ok)
				}
				if got, del, ok := m.Get(tombstoneKey); !ok || !del || got != nil {
					t.Fatalf("Get(tombstone) = (%v,%v,%v), want (nil,true,true)", got, del, ok)
				}
				if got, del, ok := m.Get(emptyKey); !ok || del || got != nil {
					t.Fatalf("Get(empty) = (%v,%v,%v), want (nil,false,true)", got, del, ok)
				}
				if got, del, ok := m.Get(pointerKey); !ok || del || got != nil {
					t.Fatalf("Get(pointer) = (%v,%v,%v), want (nil,false,true)", got, del, ok)
				}
				if got, del, ok := m.Get(missKey); ok || del || got != nil {
					t.Fatalf("Get(miss) = (%v,%v,%v), want (nil,false,false)", got, del, ok)
				}

				if got, ptr, flags, ok := m.GetEntry(hitKey); !ok || string(got) != "value-hit" || ptr != (page.ValuePtr{}) || flags != node.FlagInline {
					t.Fatalf("GetEntry(hit) = (%q,%+v,%d,%v), want (value-hit,zero,%d,true)", string(got), ptr, flags, ok, node.FlagInline)
				}
				if got, ptr, flags, ok := m.GetEntry(tombstoneKey); !ok || got != nil || ptr != (page.ValuePtr{}) || flags != node.FlagTombstone {
					t.Fatalf("GetEntry(tombstone) = (%v,%+v,%d,%v), want (nil,zero,%d,true)", got, ptr, flags, ok, node.FlagTombstone)
				}
				if got, ptr, flags, ok := m.GetEntry(emptyKey); !ok || got != nil || ptr != (page.ValuePtr{}) || flags != node.FlagInline {
					t.Fatalf("GetEntry(empty) = (%v,%+v,%d,%v), want (nil,zero,%d,true)", got, ptr, flags, ok, node.FlagInline)
				}
				if got, ptr, flags, ok := m.GetEntry(pointerKey); !ok || got != nil || ptr != ptrWant || flags != node.FlagPointer {
					t.Fatalf("GetEntry(pointer) = (%v,%+v,%d,%v), want (nil,%+v,%d,true)", got, ptr, flags, ok, ptrWant, node.FlagPointer)
				}
				if got, ptr, flags, ok := m.GetEntry(missKey); ok || got != nil || ptr != (page.ValuePtr{}) || flags != 0 {
					t.Fatalf("GetEntry(miss) = (%v,%+v,%d,%v), want (nil,zero,0,false)", got, ptr, flags, ok)
				}
			})
		}
	}
}

func TestAppendOnlyPreferSortedPointProbesForSparseFrozenBatches(t *testing.T) {
	m := NewAppendOnlyWithCapacity(0)
	var key [8]byte
	for i := uint64(0); i < 1000; i++ {
		binary.BigEndian.PutUint64(key[:], i)
		m.Set(key[:], []byte("v"))
	}
	m.Freeze()

	binary.BigEndian.PutUint64(key[:], 10)
	first := append([]byte(nil), key[:]...)
	binary.BigEndian.PutUint64(key[:], 900)
	last := append([]byte(nil), key[:]...)
	if !m.PreferSortedPointProbes(first, last, 16) {
		t.Fatal("expected sparse frozen batch to prefer point probes")
	}

	binary.BigEndian.PutUint64(key[:], 10)
	first = append(first[:0], key[:]...)
	binary.BigEndian.PutUint64(key[:], 40)
	last = append(last[:0], key[:]...)
	if m.PreferSortedPointProbes(first, last, 16) {
		t.Fatal("expected dense frozen batch to keep iterator scan")
	}
}

func TestAppendOnlyGetUsesSortedRunsAfterOrderBreak(t *testing.T) {
	keyKinds := []struct {
		name    string
		makeKey func(v uint64) []byte
	}{
		{
			name: "non-8-byte",
			makeKey: func(v uint64) []byte {
				return []byte{byte('a' + v)}
			},
		},
		{
			name: "8-byte",
			makeKey: func(v uint64) []byte {
				k := make([]byte, 8)
				binary.BigEndian.PutUint64(k, v)
				return k
			},
		},
	}

	for _, kk := range keyKinds {
		kk := kk
		t.Run(kk.name, func(t *testing.T) {
			m := NewAppendOnlyWithCapacity(0)

			hi := kk.makeKey(2)
			lo := kk.makeKey(1)

			m.Set(hi, []byte("hi"))
			m.Set(lo, []byte("lo")) // force unordered

			m.mu.RLock()
			ordered := m.ordered
			dirty := m.latestDirty
			runCount := len(m.sortedRuns)
			latestSize := m.latest.len() + m.latest64.len()
			m.mu.RUnlock()
			if ordered {
				t.Fatalf("expected memtable to become unordered")
			}
			if dirty {
				t.Fatalf("expected sorted-run index to stay clean after order break")
			}
			if runCount != 2 {
				t.Fatalf("sorted run count after order break=%d want=2", runCount)
			}
			if latestSize != 0 {
				t.Fatalf("hash latest index size after order break=%d want=0", latestSize)
			}

			if got, del, ok := m.Get(lo); !ok || del || string(got) != "lo" {
				t.Fatalf("Get(lo) = (%q,%v,%v), want (lo,false,true)", string(got), del, ok)
			}

			m.Set(lo, []byte("lo2"))

			m.mu.RLock()
			dirty = m.latestDirty
			runCount = len(m.sortedRuns)
			latestSize = m.latest.len() + m.latest64.len()
			m.mu.RUnlock()
			if dirty {
				t.Fatalf("expected duplicate write to keep sorted-run index clean")
			}
			if runCount != 3 {
				t.Fatalf("sorted run count after duplicate write=%d want=3", runCount)
			}
			if latestSize != 0 {
				t.Fatalf("hash latest index size after duplicate write=%d want=0", latestSize)
			}
			if got, del, ok := m.Get(lo); !ok || del || string(got) != "lo2" {
				t.Fatalf("Get(lo after overwrite) = (%q,%v,%v), want (lo2,false,true)", string(got), del, ok)
			}

			m.Delete(lo)

			m.mu.RLock()
			dirty = m.latestDirty
			runCount = len(m.sortedRuns)
			latestSize = m.latest.len() + m.latest64.len()
			m.mu.RUnlock()
			if dirty {
				t.Fatalf("expected delete to keep sorted-run index clean")
			}
			if runCount != 4 {
				t.Fatalf("sorted run count after delete=%d want=4", runCount)
			}
			if latestSize != 0 {
				t.Fatalf("hash latest index size after delete=%d want=0", latestSize)
			}
			if got, del, ok := m.Get(lo); !ok || !del || got != nil {
				t.Fatalf("Get(lo after delete) = (%v,%v,%v), want (nil,true,true)", got, del, ok)
			}
		})
	}
}

func TestAppendOnlyGet_EmptyKey_IncrementalLatestIndex(t *testing.T) {
	m := NewAppendOnlyWithCapacity(0)

	// Force the memtable into the unordered path so it uses the sorted-run latest
	// index before adding a smaller empty-key run.
	m.Set([]byte("b"), []byte("1"))
	m.Set([]byte("a"), []byte("2"))

	// Trigger a point read against the sorted-run index before adding the empty key.
	if got, del, ok := m.Get([]byte("a")); !ok || del || string(got) != "2" {
		t.Fatalf("precondition Get(a) = (%q,%v,%v), want (2,false,true)", string(got), del, ok)
	}

	m.Set([]byte{}, []byte("empty"))

	if got, del, ok := m.Get([]byte{}); !ok || del || string(got) != "empty" {
		t.Fatalf("Get(empty key) = (%q,%v,%v), want (empty,false,true)", string(got), del, ok)
	}
	if got, ptr, flags, ok := m.GetEntry([]byte{}); !ok || string(got) != "empty" || ptr != (page.ValuePtr{}) || flags != node.FlagInline {
		t.Fatalf("GetEntry(empty key) = (%q,%+v,%d,%v), want (empty,zero,%d,true)", string(got), ptr, flags, ok, node.FlagInline)
	}
}

var appendOnlyGetBenchSink []byte
var appendOnlyGetBenchSinkBool bool

func benchmarkAppendOnlyOrderedGetMemtable(b *testing.B, count int) *AppendOnly {
	b.Helper()
	m := NewAppendOnlyWithCapacity(0)
	for i := 0; i < count; i++ {
		var key [8]byte
		binary.BigEndian.PutUint64(key[:], uint64(i))
		m.Set(key[:], []byte("v"))
	}
	if !m.ordered {
		b.Fatalf("expected ordered memtable for benchmark")
	}
	return m
}

func benchmarkAppendOnlyGetOrderedVsReverseScan(b *testing.B, count int) {
	ordered := benchmarkAppendOnlyOrderedGetMemtable(b, count)
	reverse := benchmarkAppendOnlyOrderedGetMemtable(b, count)
	reverse.mu.Lock()
	reverse.ordered = false
	reverse.latestDirty = true
	reverse.latest.clear()
	reverse.latest64.clear()
	reverse.mu.Unlock()

	var first [8]byte
	binary.BigEndian.PutUint64(first[:], 0)
	var miss [8]byte
	binary.BigEndian.PutUint64(miss[:], uint64(count+1))

	b.Run("ordered_hit_first", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			v, del, ok := ordered.Get(first[:])
			appendOnlyGetBenchSink = v
			appendOnlyGetBenchSinkBool = del || ok
		}
	})
	b.Run("reverse_scan_pattern_hit_first", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			v, del, ok := reverse.Get(first[:])
			appendOnlyGetBenchSink = v
			appendOnlyGetBenchSinkBool = del || ok
		}
	})
	b.Run("ordered_miss", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			v, del, ok := ordered.Get(miss[:])
			appendOnlyGetBenchSink = v
			appendOnlyGetBenchSinkBool = del || ok
		}
	})
	b.Run("reverse_scan_pattern_miss", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			v, del, ok := reverse.Get(miss[:])
			appendOnlyGetBenchSink = v
			appendOnlyGetBenchSinkBool = del || ok
		}
	})
}

func BenchmarkAppendOnlyGetOrderedVsReverseScan_10K(b *testing.B) {
	benchmarkAppendOnlyGetOrderedVsReverseScan(b, 10_000)
}

func BenchmarkAppendOnlyGetOrderedVsReverseScan_100K(b *testing.B) {
	benchmarkAppendOnlyGetOrderedVsReverseScan(b, 100_000)
}

func TestAppendOnlyIteratorUnorderedDoesNotBlockWriter(t *testing.T) {
	m := NewAppendOnlyWithCapacity(0)
	m.Set([]byte("k2"), []byte("v2"))
	m.Set([]byte("k1"), []byte("v1")) // force unordered path

	it := m.NewIterator(nil, nil)
	defer func() { _ = it.Close() }()

	done := make(chan struct{})
	go func() {
		m.Set([]byte("k3"), []byte("v3"))
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(500 * time.Millisecond):
		t.Fatalf("writer blocked while unordered iterator was open")
	}
}

func TestAppendOnlyApplyCopyEntryFuncAndHasAnySortedLiveFunc(t *testing.T) {
	m := NewAppendOnlyWithCapacity(0)
	if m.HasAnySortedLiveFunc(1, func(int) []byte { return []byte("a") }) {
		t.Fatal("empty table reported live key")
	}

	keys := [][]byte{[]byte("k01"), []byte("k02"), []byte("k03")}
	vals := [][]byte{[]byte("v01"), []byte("v02"), []byte("v03")}
	m.ApplyCopyEntryFunc(len(keys), func(i int) ([]byte, []byte, page.ValuePtr, byte) {
		return keys[i], vals[i], page.ValuePtr{}, node.FlagInline
	})
	// Mutate caller buffers to prove ApplyCopyEntryFunc copied both keys and values.
	keys[0][0] = 'x'
	vals[0][0] = 'x'
	if got, _, flags, ok := m.GetEntry([]byte("k01")); !ok || flags != node.FlagInline || !bytes.Equal(got, []byte("v01")) {
		t.Fatalf("k01 got=%q flags=%d ok=%t, want v01/inline/true", got, flags, ok)
	}

	// Strictly greater monotonic batch hits O(1) disjoint check.
	disjoint := [][]byte{[]byte("k04"), []byte("k05")}
	if m.HasAnySortedLiveFunc(len(disjoint), func(i int) []byte { return disjoint[i] }) {
		t.Fatal("disjoint strictly-greater batch reported live key")
	}

	// Overlapping batch detects live key.
	overlap := [][]byte{[]byte("k00"), []byte("k02"), []byte("k09")}
	if !m.HasAnySortedLiveFunc(len(overlap), func(i int) []byte { return overlap[i] }) {
		t.Fatal("overlapping batch missed live key k02")
	}

	// Tombstoned key must not count as live.
	m.Delete([]byte("k02"))
	onlyDeleted := [][]byte{[]byte("k02"), []byte("k09")}
	if m.HasAnySortedLiveFunc(len(onlyDeleted), func(i int) []byte { return onlyDeleted[i] }) {
		t.Fatal("tombstoned key k02 reported as live")
	}

	// Unordered writes (dirty latest map fallback) must still detect live keys.
	m.Set([]byte("k00"), []byte("v00"))
	if !m.HasAnySortedLiveFunc(2, func(i int) []byte { return [][]byte{[]byte("k00"), []byte("k99")}[i] }) {
		t.Fatal("unordered fallback missed live key k00")
	}
	if m.HasAnySortedLiveFunc(2, func(i int) []byte { return [][]byte{[]byte("k02"), []byte("k99")}[i] }) {
		t.Fatal("unordered fallback reported tombstoned/missing keys as live")
	}
}

func TestAppendOnlyApplyIndexedBatch(t *testing.T) {
	t.Run("trusted-sorted-ordered-and-order-break", func(t *testing.T) {
		m := NewAppendOnlyWithCapacity(0)
		entries := []batchpkg.Entry{
			{Type: batchpkg.OpPut, Key: []byte("varlen/a-01"), Value: []byte("va1"), Revision: 11},
			{Type: batchpkg.OpPut, Key: []byte("other-shard/skip"), Value: []byte("skip"), Revision: 12},
			{Type: batchpkg.OpPut, Key: []byte("varlen/b-02"), Value: []byte("vb2"), Revision: 13},
			{Type: batchpkg.OpPut, Key: []byte("varlen/c-03"), Value: []byte("vc3"), ValuePtr: page.ValuePtr{FileID: 7, Offset: 42, Length: 3}, IsPtr: true, Revision: 14},
			{Type: batchpkg.OpDelete, Key: []byte("varlen/d-04"), Revision: 15},
		}
		idxs := []int{0, 2, 3, 4}
		hashes := make([]uint64, len(entries))
		for i := range entries {
			hashes[i] = xxhash.Sum64(entries[i].Key)
		}

		// First sorted batch on empty table keeps m.ordered == true and borrows values.
		borrowed := m.ApplyIndexedBatch(entries, idxs, hashes, true, true, true, nil, false)
		if !borrowed {
			t.Fatal("expected borrowed=true for inline values with borrowValues=true")
		}
		if !m.ordered {
			t.Fatal("expected m.ordered=true after strictly sorted batch on empty table")
		}
		if !m.HasPointerEntries() {
			t.Fatal("expected HasPointerEntries=true after pointer entry")
		}

		// Verify skipped entry was not written.
		if _, _, _, found := m.GetEntry([]byte("other-shard/skip")); found {
			t.Fatal("unexpected skipped entry present in memtable")
		}
		// Verify inline, pointer (without inline value), tombstone, and revisions.
		val, _, flags, rev, ok := m.GetEntryWithRevision([]byte("varlen/a-01"))
		if !ok || flags != node.FlagInline || !bytes.Equal(val, []byte("va1")) || rev != 11 {
			t.Fatalf("a-01 = (%q, flags=%d, rev=%d, ok=%v)", val, flags, rev, ok)
		}
		val, ptr, flags, rev, ok := m.GetEntryWithRevision([]byte("varlen/c-03"))
		if !ok || flags != node.FlagPointer || val != nil || ptr != (page.ValuePtr{FileID: 7, Offset: 42, Length: 3}) || rev != 14 {
			t.Fatalf("c-03 = (%q, ptr=%+v, flags=%d, rev=%d, ok=%v)", val, ptr, flags, rev, ok)
		}
		_, _, flags, rev, ok = m.GetEntryWithRevision([]byte("varlen/d-04"))
		if !ok || flags&node.FlagTombstone == 0 || rev != 15 {
			t.Fatalf("d-04 = (flags=%d, rev=%d, ok=%v), want tombstone rev=15", flags, rev, ok)
		}

		// Second strictly greater sorted batch stays ordered.
		entries2 := []batchpkg.Entry{
			{Type: batchpkg.OpPut, Key: []byte("varlen/e-05"), Value: []byte("ve5"), Revision: 21},
			{Type: batchpkg.OpPut, Key: []byte("varlen/f-06"), Value: []byte("vf6"), ValuePtr: page.ValuePtr{FileID: 9, Offset: 100, Length: 3}, IsPtr: true, Revision: 22},
		}
		borrowed2 := m.ApplyIndexedBatch(entries2, []int{0, 1}, nil, false, true, false, nil, true)
		if borrowed2 {
			t.Fatal("expected borrowed=false when borrowValues=false")
		}
		if !m.ordered {
			t.Fatal("expected m.ordered=true after strictly greater sorted batch")
		}
		val, ptr, flags, rev, ok = m.GetEntryWithRevision([]byte("varlen/f-06"))
		if !ok || flags != node.FlagPointer || !bytes.Equal(val, []byte("vf6")) || ptr.FileID != 9 || rev != 22 {
			t.Fatalf("f-06 with storeInlinePtrValues=true = (%q, ptr=%+v, flags=%d, rev=%d, ok=%v)", val, ptr, flags, rev, ok)
		}

		// Overlapping batch breaks order and updates keys via sortedRuns/hash index.
		entries3 := []batchpkg.Entry{
			{Type: batchpkg.OpPut, Key: []byte("varlen/b-02"), Value: []byte("vb2-updated"), Revision: 31},
			{Type: batchpkg.OpDelete, Key: []byte("varlen/a-01"), Revision: 32},
		}
		hashes3 := []uint64{xxhash.Sum64(entries3[0].Key), xxhash.Sum64(entries3[1].Key)}
		m.ApplyIndexedBatch(entries3, []int{0, 1}, hashes3, true, true, false, nil, false)
		if m.ordered {
			t.Fatal("expected m.ordered=false after overlapping batch")
		}
		val, _, flags, rev, ok = m.GetEntryWithRevision([]byte("varlen/b-02"))
		if !ok || flags != node.FlagInline || !bytes.Equal(val, []byte("vb2-updated")) || rev != 31 {
			t.Fatalf("b-02 updated = (%q, flags=%d, rev=%d, ok=%v)", val, flags, rev, ok)
		}
		_, _, flags, rev, ok = m.GetEntryWithRevision([]byte("varlen/a-01"))
		if !ok || flags&node.FlagTombstone == 0 || rev != 32 {
			t.Fatalf("a-01 deleted = (flags=%d, rev=%d, ok=%v)", flags, rev, ok)
		}
	})

	t.Run("unsorted-hash-index-and-value-copier", func(t *testing.T) {
		m := NewAppendOnlyWithCapacity(0)
		// Force hash-index mode by exceeding appendOnlySortedRunMaxCount order breaks.
		for i := appendOnlySortedRunMaxCount + 10; i >= 0; i-- {
			k := []byte{byte('z'), byte(i >> 8), byte(i)}
			m.Set(k, []byte("seed"))
		}
		if m.ordered || len(m.sortedRuns) != 0 {
			t.Fatalf("expected hash-index mode (ordered=%v sortedRuns=%d)", m.ordered, len(m.sortedRuns))
		}

		srcVals := [][]byte{
			[]byte("copied-val-0"),
			[]byte("copied-val-1"),
			[]byte("copied-val-2"),
		}
		entries := []batchpkg.Entry{
			{Type: batchpkg.OpPut, Key: []byte("unsorted-key-ccc"), Value: srcVals[0], Revision: 101},
			{Type: batchpkg.OpPut, Key: []byte("unsorted-key-aaa"), Value: srcVals[1], Revision: 102},
			{Type: batchpkg.OpDelete, Key: []byte("unsorted-key-ccc"), Revision: 103},
			{Type: batchpkg.OpPut, Key: []byte("unsorted-key-bbb"), Value: srcVals[2], Revision: 104},
		}
		hashes := make([]uint64, len(entries))
		for i := range entries {
			hashes[i] = xxhash.Sum64(entries[i].Key)
		}
		var arena []byte
		copier := func(v []byte) []byte {
			start := len(arena)
			arena = append(arena, v...)
			return arena[start:len(arena):len(arena)]
		}
		borrowed := m.ApplyIndexedBatch(entries, []int{0, 1, 2, 3}, hashes, true, false, false, copier, false)
		if borrowed {
			t.Fatal("expected borrowed=false when using copyValue")
		}
		// Mutate caller buffers to prove copyValue isolated stored values.
		for i := range srcVals {
			srcVals[i][0] = 'X'
		}

		val, _, flags, rev, ok := m.GetEntryWithRevisionHash([]byte("unsorted-key-aaa"), hashes[1])
		if !ok || flags != node.FlagInline || !bytes.Equal(val, []byte("copied-val-1")) || rev != 102 {
			t.Fatalf("aaa = (%q, flags=%d, rev=%d, ok=%v)", val, flags, rev, ok)
		}
		val, _, flags, rev, ok = m.GetEntryWithRevisionHash([]byte("unsorted-key-bbb"), hashes[3])
		if !ok || flags != node.FlagInline || !bytes.Equal(val, []byte("copied-val-2")) || rev != 104 {
			t.Fatalf("bbb = (%q, flags=%d, rev=%d, ok=%v)", val, flags, rev, ok)
		}
		_, _, flags, rev, ok = m.GetEntryWithRevisionHash([]byte("unsorted-key-ccc"), hashes[2])
		if !ok || flags&node.FlagTombstone == 0 || rev != 103 {
			t.Fatalf("ccc = (flags=%d, rev=%d, ok=%v), want tombstone rev=103", flags, rev, ok)
		}
	})

	t.Run("borrow-false-on-delete-only", func(t *testing.T) {
		m := NewAppendOnlyWithCapacity(0)
		entries := []batchpkg.Entry{
			{Type: batchpkg.OpDelete, Key: []byte("del-1"), Revision: 1},
			{Type: batchpkg.OpDelete, Key: []byte("del-2"), Revision: 2},
		}
		if borrowed := m.ApplyIndexedBatch(entries, []int{0, 1}, nil, false, true, true, nil, false); borrowed {
			t.Fatal("expected borrowed=false when no non-empty values were written")
		}
	})
}

func TestAppendOnlyLazyLatestIndexReadWriteResetDropAndConcurrentFrozenRebuild(t *testing.T) {
	runCapExceed := appendOnlySortedRunMaxCount + 8

	// 1. Standalone default keeps lazyLatest == false (eager hash-index build).
	// Use != 8-byte keys so entries route to m.latest (appendOnlyHashIndex) rather than latest64.
	eager := NewAppendOnlyWithCapacity(0)
	for i := runCapExceed; i >= 1; i-- {
		eager.Set([]byte(fmt.Sprintf("varlen-key-%04d", i)), []byte("v1"))
	}
	eager.mu.RLock()
	if eager.lazyLatest || eager.latestDirty || eager.latest.len() != runCapExceed {
		eager.mu.RUnlock()
		t.Fatalf("standalone default should stay eager: lazy=%v dirty=%v len=%d want=%d",
			eager.lazyLatest, eager.latestDirty, eager.latest.len(), runCapExceed)
	}
	eager.mu.RUnlock()

	// 2. Opt-in SetLazyLatestIndex(true) defers hash-index construction across >appendOnlySortedRunMaxCount runs.
	m := NewAppendOnlyWithCapacity(0)
	m.SetLazyLatestIndex(true)
	for i := runCapExceed; i >= 1; i-- {
		k := []byte(fmt.Sprintf("lazy-key-%04d", i))
		m.SetEntryWithRevisionHash(k, []byte("val-1"), page.ValuePtr{}, node.FlagInline, page.EntryRevision(i), xxhash.Sum64(k))
	}
	// Overwrite and delete while write-only without allocating m.latest.
	k10 := []byte("lazy-key-0010")
	m.SetEntryWithRevisionHash(k10, []byte("val-2"), page.ValuePtr{}, node.FlagInline, 1000, xxhash.Sum64(k10))
	k05 := []byte("lazy-key-0005")
	m.DeleteWithRevisionHash(k05, 1001, xxhash.Sum64(k05))

	m.mu.RLock()
	if m.ordered || len(m.sortedRuns) != 0 || !m.latestDirty || m.latest.len() != 0 || m.hasPointReaders.Load() {
		m.mu.RUnlock()
		t.Fatalf("expected deferred write-only state: ordered=%v runs=%d dirty=%v latest=%d readers=%v",
			m.ordered, len(m.sortedRuns), m.latestDirty, m.latest.len(), m.hasPointReaders.Load())
	}
	m.mu.RUnlock()

	// 3. First point reader promotes hasPointReaders=true and rebuilds m.latest once;
	// subsequent writes maintain m.latest inline.
	got, deleted, found := m.Get(k10)
	if !found || deleted || !bytes.Equal(got, []byte("val-2")) {
		t.Fatalf("Get(k10)=(%q, deleted=%v, found=%v), want (val-2, false, true)", got, deleted, found)
	}
	_, deleted, found = m.Get(k05)
	if !found || !deleted {
		t.Fatalf("Get(k05)=(deleted=%v, found=%v), want (true, true)", deleted, found)
	}
	m.mu.RLock()
	if m.latestDirty || !m.hasPointReaders.Load() || m.latest.len() != runCapExceed {
		m.mu.RUnlock()
		t.Fatalf("expected reader promotion: dirty=%v readers=%v latest=%d want=%d",
			m.latestDirty, m.hasPointReaders.Load(), m.latest.len(), runCapExceed)
	}
	m.mu.RUnlock()

	kNew := []byte("lazy-key-9999")
	m.SetEntryWithRevisionHash(kNew, []byte("inline-after-reader"), page.ValuePtr{}, node.FlagInline, 1002, xxhash.Sum64(kNew))
	m.mu.RLock()
	if m.latestDirty || m.latest.len() != runCapExceed+1 {
		m.mu.RUnlock()
		t.Fatalf("expected inline maintenance after reader promotion: dirty=%v latest=%d want=%d",
			m.latestDirty, m.latest.len(), runCapExceed+1)
	}
	m.mu.RUnlock()

	// 3b. A mutable point read (even a miss) before crossing appendOnlySortedRunMaxCount
	// marks hasPointReaders=true so the cap-crossing write builds m.latest immediately.
	preCap := NewAppendOnlyWithCapacity(0)
	preCap.SetLazyLatestIndex(true)
	for i := 1; i <= 4; i++ {
		preCap.Set([]byte(fmt.Sprintf("precap-key-%04d", i)), []byte("v1"))
	}
	if _, _, missFound := preCap.Get([]byte("precap-missing")); missFound {
		t.Fatal("unexpected hit on missing key")
	}
	if !preCap.hasPointReaders.Load() {
		t.Fatal("expected mutable Get miss on ordered lazy table to set hasPointReaders=true")
	}
	for i := runCapExceed; i >= 5; i-- {
		preCap.Set([]byte(fmt.Sprintf("precap-key-%04d", i)), []byte("v1"))
	}
	preCap.mu.RLock()
	if preCap.latestDirty || preCap.latest.len() != runCapExceed {
		preCap.mu.RUnlock()
		t.Fatalf("expected cap-crossing write to build m.latest after pre-cap read: dirty=%v len=%d want=%d",
			preCap.latestDirty, preCap.latest.len(), runCapExceed)
	}
	preCap.mu.RUnlock()
	preCap.ReleaseDropEntries()

	// 4. ResetDropEntries() preserves lazyLatest=true while clearing hasPointReaders=false.
	m.ResetDropEntries()
	m.mu.RLock()
	if !m.lazyLatest || m.hasPointReaders.Load() || m.latestDirty {
		m.mu.RUnlock()
		t.Fatalf("ResetDropEntries state: lazy=%v readers=%v dirty=%v", m.lazyLatest, m.hasPointReaders.Load(), m.latestDirty)
	}
	m.mu.RUnlock()

	for i := runCapExceed; i >= 1; i-- {
		k := []byte(fmt.Sprintf("post-reset-%04d", i))
		m.SetEntryWithRevisionHash(k, []byte(fmt.Sprintf("v-%04d", i)), page.ValuePtr{}, node.FlagInline, page.EntryRevision(i), xxhash.Sum64(k))
	}
	// Also mix 8-byte uint64 keys to exercise latest64 under concurrent frozen rebuild.
	const u64Count = 20
	for i := u64Count; i >= 1; i-- {
		var u64Key [8]byte
		binary.BigEndian.PutUint64(u64Key[:], uint64(i))
		m.Set(u64Key[:], []byte{byte(i)})
	}
	m.mu.RLock()
	if !m.latestDirty || m.latest.len() != 0 || m.latest64.len() != 0 {
		m.mu.RUnlock()
		t.Fatalf("expected lazy deferral after ResetDropEntries: dirty=%v latest=%d latest64=%d",
			m.latestDirty, m.latest.len(), m.latest64.len())
	}
	m.mu.RUnlock()

	// 5. Freeze() syncs the bounded unindexed tail (< AppendOnlyLazyLatestMaxDirtyEntries)
	// and publishes frozenFast=true immediately so rotated immutable tables never trigger
	// synchronous index rebuilds on point-read misses, remaining race-free under concurrent readers.
	m.Freeze()
	if !m.frozenFast.Load() {
		t.Fatal("Freeze() must sync bounded dirty tail and publish frozenFast=true")
	}
	m.mu.RLock()
	if m.latestDirty {
		m.mu.RUnlock()
		t.Fatal("Freeze() must leave latestDirty=false")
	}
	m.mu.RUnlock()
	beforeConcurrentBuilt := m.LatestIndexEntriesBuilt()

	wantTotal := runCapExceed + u64Count
	startCh := make(chan struct{})
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			<-startCh
			for iter := 0; iter < 16; iter++ {
				idx := ((worker + iter) % runCapExceed) + 1
				k := []byte(fmt.Sprintf("post-reset-%04d", idx))
				want := []byte(fmt.Sprintf("v-%04d", idx))
				switch (worker + iter) % 4 {
				case 0:
					val, del, ok := m.Get(k)
					if !ok || del || !bytes.Equal(val, want) {
						t.Errorf("concurrent Get(%s)=(%q,%v,%v)", k, val, del, ok)
						return
					}
				case 1:
					val, _, flags, _, ok := m.GetEntryWithRevisionHash(k, xxhash.Sum64(k))
					if !ok || flags&node.FlagTombstone != 0 || !bytes.Equal(val, want) {
						t.Errorf("concurrent GetEntryWithRevisionHash(%s)=(%q,%d,%v)", k, val, flags, ok)
						return
					}
				case 2:
					sk, val, _, flags, _, ok := m.SeekGE(k, nil)
					if !ok || flags&node.FlagTombstone != 0 || !bytes.Equal(sk, k) || !bytes.Equal(val, want) {
						t.Errorf("concurrent SeekGE(%s)=(%q,%q,%d,%v)", k, sk, val, flags, ok)
						return
					}
				case 3:
					it := m.NewIterator(nil, nil)
					count := 0
					for it.Valid() {
						count++
						it.Next()
					}
					_ = it.Close()
					if count != wantTotal {
						t.Errorf("concurrent iterator count=%d want %d", count, wantTotal)
						return
					}
				}
			}
		}(g)
	}
	close(startCh)
	wg.Wait()

	if got := m.LatestIndexEntriesBuilt(); got != beforeConcurrentBuilt {
		t.Fatalf("frozen concurrent reads unexpectedly triggered index rebuild work: before=%d after=%d", beforeConcurrentBuilt, got)
	}

	// 6. ReleaseDropEntries() clears lazyLatest=false.
	m.ReleaseDropEntries()
	m.mu.RLock()
	if m.lazyLatest || m.hasPointReaders.Load() {
		m.mu.RUnlock()
		t.Fatalf("ReleaseDropEntries should clear config: lazy=%v readers=%v", m.lazyLatest, m.hasPointReaders.Load())
	}
	m.mu.RUnlock()
}

func TestAppendOnlyLazyLatestBoundsSynchronousReadWorkAcrossRotatedGenerations(t *testing.T) {
	const (
		rotatedGenerations = 5
		entriesPerGen      = AppendOnlyLazyLatestMaxDirtyEntries*2 + 1234 // 9,426 entries/gen
	)

	frozen := make([]*AppendOnly, rotatedGenerations)
	for gen := 0; gen < rotatedGenerations; gen++ {
		mt := NewAppendOnlyWithCapacity(0)
		mt.SetLazyLatestIndex(true)
		for i := entriesPerGen; i >= 1; i-- {
			k := []byte(fmt.Sprintf("gen-%02d-key-%06d", gen, i))
			v := []byte(fmt.Sprintf("gen-%02d-val-%06d", gen, i))
			mt.SetEntryWithRevisionHash(k, v, page.ValuePtr{}, node.FlagInline, page.EntryRevision(gen*entriesPerGen+i), xxhash.Sum64(k))
		}
		mt.mu.RLock()
		unindexedBeforeFreeze := mt.count - mt.latestIndexedCount
		mt.mu.RUnlock()
		if unindexedBeforeFreeze <= 0 || unindexedBeforeFreeze >= AppendOnlyLazyLatestMaxDirtyEntries {
			t.Fatalf("gen %d unindexed tail before Freeze=%d, want in (0, %d)", gen, unindexedBeforeFreeze, AppendOnlyLazyLatestMaxDirtyEntries)
		}
		mt.Freeze()
		frozen[gen] = mt
		t.Cleanup(func() { mt.ReleaseDropEntries() })
	}

	mutable := NewAppendOnlyWithCapacity(0)
	mutable.SetLazyLatestIndex(true)
	t.Cleanup(func() { mutable.ReleaseDropEntries() })
	for i := entriesPerGen; i >= 1; i-- {
		k := []byte(fmt.Sprintf("mutable-key-%06d", i))
		v := []byte(fmt.Sprintf("mutable-val-%06d", i))
		mutable.SetEntryWithRevisionHash(k, v, page.ValuePtr{}, node.FlagInline, page.EntryRevision(1_000_000+i), xxhash.Sum64(k))
	}

	totalBuilt := func() (mutableBuilt uint64, frozenBuilt uint64) {
		mutableBuilt = mutable.LatestIndexEntriesBuilt()
		for _, fg := range frozen {
			frozenBuilt += fg.LatestIndexEntriesBuilt()
		}
		return mutableBuilt, frozenBuilt
	}

	mutBefore, frozBefore := totalBuilt()

	// Probe newest-first (mutable -> frozen[last..0]) for a missing key, matching caching.DB.
	missKey := []byte("definitely-missing-key")
	missHash := xxhash.Sum64(missKey)
	if _, _, _, _, found := mutable.GetEntryWithRevisionHash(missKey, missHash); found {
		t.Fatal("unexpected hit in mutable table")
	}
	for gen := len(frozen) - 1; gen >= 0; gen-- {
		if _, _, _, _, found := frozen[gen].GetEntryWithRevisionHash(missKey, missHash); found {
			t.Fatalf("unexpected hit in frozen gen %d", gen)
		}
	}

	mutAfter, frozAfter := totalBuilt()
	if frozAfter != frozBefore {
		t.Fatalf("point miss rebuilt %d entries across frozen generations, want 0", frozAfter-frozBefore)
	}
	readWork := mutAfter - mutBefore
	if readWork == 0 || readWork >= AppendOnlyLazyLatestMaxDirtyEntries {
		t.Fatalf("synchronous point-miss index work=%d, want in (0, %d)", readWork, AppendOnlyLazyLatestMaxDirtyEntries)
	}

	// Subsequent misses do 0 index rebuild work.
	missKey2 := []byte("definitely-missing-key-2")
	missHash2 := xxhash.Sum64(missKey2)
	if _, _, _, _, found := mutable.GetEntryWithRevisionHash(missKey2, missHash2); found {
		t.Fatal("unexpected hit in mutable table on second miss")
	}
	for gen := len(frozen) - 1; gen >= 0; gen-- {
		if _, _, _, _, found := frozen[gen].GetEntryWithRevisionHash(missKey2, missHash2); found {
			t.Fatalf("unexpected hit in frozen gen %d on second miss", gen)
		}
	}
	mutAfter2, frozAfter2 := totalBuilt()
	if mutAfter2 != mutAfter || frozAfter2 != frozAfter {
		t.Fatalf("second point miss triggered unexpected index work: mutDelta=%d frozDelta=%d", mutAfter2-mutAfter, frozAfter2-frozAfter)
	}
}

func TestAppendOnlyLazyLatestWriteReservesHeadroomSoFirstReadNeverGrowsIndex(t *testing.T) {
	// 44 * 4096 = 180,224 distinct non-8-byte keys sits just below 262,144 * 0.7 = 183,500.
	// Appending another 3,277 keys (< 4,096 dirty tail) crosses 183,500 (to 183,501).
	// Write-path sync at 180,224 must pre-reserve headroom for the upcoming dirty batch so
	// neither revision-aware point lookups nor Freeze() resize/rehash the hash index.
	const (
		writeSyncedEntries = 44 * AppendOnlyLazyLatestMaxDirtyEntries // 180,224
		dirtyTailEntries   = 3277                                     // total = 183,501 > 183,500
		totalEntries       = writeSyncedEntries + dirtyTailEntries
	)

	populateNearLoadLimit := func(t *testing.T) *AppendOnly {
		t.Helper()
		mt := NewAppendOnlyWithCapacity(0)
		mt.SetLazyLatestIndex(true)
		t.Cleanup(func() { mt.ReleaseDropEntries() })

		var keyBuf [12]byte
		copy(keyBuf[:4], "k12:")
		val := []byte("v")
		for i := totalEntries; i >= 1; i-- {
			binary.BigEndian.PutUint64(keyBuf[4:], uint64(i))
			k := keyBuf[:]
			mt.SetEntryWithRevisionHash(k, val, page.ValuePtr{}, node.FlagInline, page.EntryRevision(i), xxhash.Sum64(k))
		}
		return mt
	}

	t.Run("revision_aware_point_lookup_does_not_resize", func(t *testing.T) {
		mt := populateNearLoadLimit(t)
		mt.mu.RLock()
		capBefore := mt.latest.cap()
		mt.mu.RUnlock()
		builtBefore := mt.LatestIndexEntriesBuilt()
		relocBefore := mt.LatestIndexRelocatedEntries()

		missKey := []byte("k12:missing!")
		if _, _, _, _, found := mt.GetEntryWithRevisionHash(missKey, xxhash.Sum64(missKey)); found {
			t.Fatal("unexpected hit on missing key")
		}
		if _, _, _, _, found := mt.GetEntryWithRevision(missKey); found {
			t.Fatal("unexpected hit on GetEntryWithRevision")
		}

		mt.mu.RLock()
		capAfter := mt.latest.cap()
		mt.mu.RUnlock()
		builtDelta := mt.LatestIndexEntriesBuilt() - builtBefore
		relocDelta := mt.LatestIndexRelocatedEntries() - relocBefore
		if capAfter != capBefore {
			t.Fatalf("point lookup resized latest hash index: capBefore=%d capAfter=%d", capBefore, capAfter)
		}
		if builtDelta != dirtyTailEntries {
			t.Fatalf("read-path builtDelta=%d, want %d", builtDelta, dirtyTailEntries)
		}
		if relocDelta != 0 {
			t.Fatalf("first lazy point read triggered whole-index grow relocations: relocDelta=%d, want 0", relocDelta)
		}
	})

	t.Run("freeze_does_not_resize", func(t *testing.T) {
		mt := populateNearLoadLimit(t)
		mt.mu.RLock()
		capBefore := mt.latest.cap()
		mt.mu.RUnlock()
		builtBefore := mt.LatestIndexEntriesBuilt()
		relocBefore := mt.LatestIndexRelocatedEntries()

		mt.Freeze()
		if !mt.frozenFast.Load() {
			t.Fatal("expected frozenFast=true after Freeze()")
		}

		mt.mu.RLock()
		capAfter := mt.latest.cap()
		mt.mu.RUnlock()
		builtDelta := mt.LatestIndexEntriesBuilt() - builtBefore
		relocDelta := mt.LatestIndexRelocatedEntries() - relocBefore
		if capAfter != capBefore {
			t.Fatalf("Freeze() resized latest hash index: capBefore=%d capAfter=%d", capBefore, capAfter)
		}
		if builtDelta != dirtyTailEntries {
			t.Fatalf("Freeze() builtDelta=%d, want %d", builtDelta, dirtyTailEntries)
		}
		if relocDelta != 0 {
			t.Fatalf("Freeze() triggered whole-index grow relocations: relocDelta=%d, want 0", relocDelta)
		}
	})

	populateIteratorThenAppendNearLoadLimit := func(t *testing.T) (*AppendOnly, uint64) {
		t.Helper()
		const (
			preIterEntries  = 180_000
			postIterEntries = 3_501 // 183,501 > 183,500 load limit, while 3,501 < 4,096 dirty-tail threshold
		)
		mt := NewAppendOnlyWithCapacity(0)
		mt.SetLazyLatestIndex(true)
		t.Cleanup(func() { mt.ReleaseDropEntries() })

		var keyBuf [12]byte
		copy(keyBuf[:4], "i12:")
		val := []byte("v")
		total := preIterEntries + postIterEntries
		for i := total; i > postIterEntries; i-- {
			binary.BigEndian.PutUint64(keyBuf[4:], uint64(i))
			k := keyBuf[:]
			mt.SetEntryWithRevisionHash(k, val, page.ValuePtr{}, node.FlagInline, page.EntryRevision(i), xxhash.Sum64(k))
		}
		it := mt.NewIterator(nil, nil)
		if !it.Valid() {
			_ = it.Close()
			t.Fatal("expected valid iterator after 180k writes")
		}
		if err := it.Close(); err != nil {
			t.Fatalf("it.Close(): %v", err)
		}
		for i := postIterEntries; i >= 1; i-- {
			binary.BigEndian.PutUint64(keyBuf[4:], uint64(i))
			k := keyBuf[:]
			mt.SetEntryWithRevisionHash(k, val, page.ValuePtr{}, node.FlagInline, page.EntryRevision(i), xxhash.Sum64(k))
		}
		return mt, postIterEntries
	}

	t.Run("iterator_then_append_point_lookup_does_not_resize", func(t *testing.T) {
		mt, wantTail := populateIteratorThenAppendNearLoadLimit(t)
		mt.mu.RLock()
		capBefore := mt.latest.cap()
		mt.mu.RUnlock()
		builtBefore := mt.LatestIndexEntriesBuilt()
		relocBefore := mt.LatestIndexRelocatedEntries()

		missKey := []byte("i12:missing!")
		if _, _, _, _, found := mt.GetEntryWithRevisionHash(missKey, xxhash.Sum64(missKey)); found {
			t.Fatal("unexpected hit on missing key")
		}

		mt.mu.RLock()
		capAfter := mt.latest.cap()
		mt.mu.RUnlock()
		if capAfter != capBefore {
			t.Fatalf("point lookup after mutable iteration resized latest hash index: capBefore=%d capAfter=%d", capBefore, capAfter)
		}
		if got := mt.LatestIndexEntriesBuilt() - builtBefore; got != wantTail {
			t.Fatalf("point lookup builtDelta=%d, want %d", got, wantTail)
		}
		if got := mt.LatestIndexRelocatedEntries() - relocBefore; got != 0 {
			t.Fatalf("point lookup after mutable iteration relocated %d slots, want 0", got)
		}
	})

	t.Run("iterator_then_append_freeze_does_not_resize", func(t *testing.T) {
		mt, wantTail := populateIteratorThenAppendNearLoadLimit(t)
		mt.mu.RLock()
		capBefore := mt.latest.cap()
		mt.mu.RUnlock()
		builtBefore := mt.LatestIndexEntriesBuilt()
		relocBefore := mt.LatestIndexRelocatedEntries()

		mt.Freeze()

		mt.mu.RLock()
		capAfter := mt.latest.cap()
		mt.mu.RUnlock()
		if capAfter != capBefore {
			t.Fatalf("Freeze() after mutable iteration resized latest hash index: capBefore=%d capAfter=%d", capBefore, capAfter)
		}
		if got := mt.LatestIndexEntriesBuilt() - builtBefore; got != wantTail {
			t.Fatalf("Freeze() builtDelta=%d, want %d", got, wantTail)
		}
		if got := mt.LatestIndexRelocatedEntries() - relocBefore; got != 0 {
			t.Fatalf("Freeze() after mutable iteration relocated %d slots, want 0", got)
		}
	})

	t.Run("u64_8byte_keys_near_load_limit_never_resize_on_read_or_freeze", func(t *testing.T) {
		for _, op := range []string{"read", "freeze"} {
			t.Run(op, func(t *testing.T) {
				mt := NewAppendOnlyWithCapacity(0)
				mt.SetLazyLatestIndex(true)
				t.Cleanup(func() { mt.ReleaseDropEntries() })

				var keyBuf [8]byte
				val := []byte("v")
				for i := totalEntries; i >= 1; i-- {
					// Include key == 0 on the final iteration to exercise zero-key sentinel safety.
					binary.BigEndian.PutUint64(keyBuf[:], uint64(i-1))
					mt.SetEntryWithRevisionHash(keyBuf[:], val, page.ValuePtr{}, node.FlagInline, page.EntryRevision(i), xxhash.Sum64(keyBuf[:]))
				}

				_, u64CapBefore := mt.LatestIndexCaps()
				relocBefore := mt.LatestIndexRelocatedEntries()
				builtBefore := mt.LatestIndexEntriesBuilt()

				if op == "read" {
					var missKey [8]byte
					binary.BigEndian.PutUint64(missKey[:], ^uint64(0))
					if _, _, _, _, found := mt.GetEntryWithRevisionHash(missKey[:], xxhash.Sum64(missKey[:])); found {
						t.Fatal("unexpected hit on missing 8-byte key")
					}
					var zeroKey [8]byte
					got, _, _, _, found := mt.GetEntryWithRevision(zeroKey[:])
					if !found || !bytes.Equal(got, val) {
						t.Fatalf("8-byte zero-key lookup=(%q, found=%t), want %q", got, found, val)
					}
				} else {
					mt.Freeze()
				}

				_, u64CapAfter := mt.LatestIndexCaps()
				if u64CapAfter != u64CapBefore {
					t.Fatalf("8-byte %s resized latest64: capBefore=%d capAfter=%d", op, u64CapBefore, u64CapAfter)
				}
				if got := mt.LatestIndexRelocatedEntries() - relocBefore; got != 0 {
					t.Fatalf("8-byte %s relocated %d entries, want 0", op, got)
				}
				if got := mt.LatestIndexEntriesBuilt() - builtBefore; got != dirtyTailEntries {
					t.Fatalf("8-byte %s builtDelta=%d, want %d", op, got, dirtyTailEntries)
				}
			})
		}
	})

	t.Run("u64_only_tail_does_not_grow_generic_index", func(t *testing.T) {
		// 176,128 distinct generic keys fit in 262,144 slots (max load 183,500) with
		// 4,096 headroom (180,224 <= 183,500). Appending a full 4,096-entry tail of
		// ONLY 8-byte keys must not grow or rehash the generic index.
		const genericPrefix = 43 * AppendOnlyLazyLatestMaxDirtyEntries // 176,128
		mt := NewAppendOnlyWithCapacity(0)
		mt.SetLazyLatestIndex(true)
		t.Cleanup(func() { mt.ReleaseDropEntries() })

		var genKey [12]byte
		copy(genKey[:4], "g12:")
		val := []byte("v")
		for i := genericPrefix; i >= 1; i-- {
			binary.BigEndian.PutUint64(genKey[4:], uint64(i))
			mt.SetEntryWithRevisionHash(genKey[:], val, page.ValuePtr{}, node.FlagInline, page.EntryRevision(i), xxhash.Sum64(genKey[:]))
		}
		genCapBefore, _ := mt.LatestIndexCaps()
		genRelocBefore := mt.latest.relocated.Load()

		var u64Key [8]byte
		for i := AppendOnlyLazyLatestMaxDirtyEntries; i >= 1; i-- {
			binary.BigEndian.PutUint64(u64Key[:], uint64(i))
			mt.SetEntryWithRevisionHash(u64Key[:], val, page.ValuePtr{}, node.FlagInline, page.EntryRevision(genericPrefix+i), xxhash.Sum64(u64Key[:]))
		}
		genCapAfter, _ := mt.LatestIndexCaps()
		genRelocAfter := mt.latest.relocated.Load()
		if genCapAfter != genCapBefore || genRelocAfter != genRelocBefore {
			t.Fatalf("8-byte-only tail grew generic index: cap %d->%d, reloc %d->%d",
				genCapBefore, genCapAfter, genRelocBefore, genRelocAfter)
		}
	})

	t.Run("reserved_u64_prefix_plus_single_generic_tail_does_not_overallocate", func(t *testing.T) {
		const reservedU64 = 131_072 // 32 * 4,096
		mt := NewAppendOnlyWithCapacity(0)
		mt.SetLazyLatestIndex(true)
		mt.ReserveAdditionalEntries(reservedU64 + 16)
		t.Cleanup(func() { mt.ReleaseDropEntries() })

		var u64Key [8]byte
		val := []byte("v")
		for i := reservedU64; i >= 1; i-- {
			binary.BigEndian.PutUint64(u64Key[:], uint64(i))
			mt.Set(u64Key[:], val)
		}
		mt.Set([]byte("single-generic-tail-key"), val)

		if got, del, ok := mt.Get([]byte("single-generic-tail-key")); !ok || del || !bytes.Equal(got, val) {
			t.Fatalf("Get(single-generic-tail-key)=(%q,%v,%v)", got, del, ok)
		}
		genCap, _ := mt.LatestIndexCaps()
		if genCap != appendOnlyHashMinCap {
			t.Fatalf("1-entry generic tail allocated %d slots, want min cap %d", genCap, appendOnlyHashMinCap)
		}
	})

	t.Run("duplicate_heavy_sorted_runs_overflow_keeps_index_allocation_capped", func(t *testing.T) {
		const distinctKeys = 4096
		mt := NewAppendOnlyWithCapacity(0)
		mt.SetLazyLatestIndex(true)
		t.Cleanup(func() { mt.ReleaseDropEntries() })

		var genKey [12]byte
		copy(genKey[:4], "dup:")
		val := []byte("v")
		// 256 ascending runs over the same 4,096 generic keys (1,048,576 entries),
		// plus 1 write of the 257th run to overflow appendOnlySortedRunMaxCount.
		for run := 0; run < appendOnlySortedRunMaxCount; run++ {
			for k := 0; k < distinctKeys; k++ {
				binary.BigEndian.PutUint64(genKey[4:], uint64(k))
				mt.Set(genKey[:], val)
			}
		}
		binary.BigEndian.PutUint64(genKey[4:], 0)
		mt.Set(genKey[:], val)

		genCap, _ := mt.LatestIndexCaps()
		// 4,096 distinct keys + 4,096 headroom = 8,192 -> 16,384 slots (256 KiB, not 32 MiB).
		wantMaxCap := appendOnlyHashCapForEntries(distinctKeys + AppendOnlyLazyLatestMaxDirtyEntries)
		if genCap > wantMaxCap {
			t.Fatalf("duplicate-heavy run overflow allocated %d slots, want <= %d", genCap, wantMaxCap)
		}
	})

	t.Run("eager_table_honors_reserved_and_configured_capacity_on_sorted_run_overflow_without_rehashing", func(t *testing.T) {
		const batchKeys = 16_384
		val := []byte("v")

		// 1. Explicit batch reservation (generic keys only): must pre-size generic
		// index for the full batch when sorted runs overflow at entry 257, leave
		// latest64 unallocated, and complete the rest of the batch with 0 rehashes.
		mtGen := NewAppendOnlyWithEntryCapacity(16)
		mtGen.ReserveAdditionalEntries(batchKeys)
		t.Cleanup(func() { mtGen.ReleaseDropEntries() })

		var genKey [12]byte
		copy(genKey[:4], "eag:")
		for i := batchKeys; i >= 1; i-- {
			binary.BigEndian.PutUint64(genKey[4:], uint64(i))
			mtGen.Set(genKey[:], val)
			if batchKeys-i+1 == appendOnlySortedRunMaxCount+1 {
				genCapAtOverflow, u64CapAtOverflow := mtGen.LatestIndexCaps()
				if want := appendOnlyHashCapForEntries(batchKeys); genCapAtOverflow != want {
					t.Fatalf("generic cap at sorted-run overflow=%d, want %d", genCapAtOverflow, want)
				}
				if u64CapAtOverflow != 0 {
					t.Fatalf("u64 cap on generic-only eager batch=%d, want 0", u64CapAtOverflow)
				}
			}
		}
		if got := mtGen.LatestIndexRelocatedEntries(); got != 0 {
			t.Fatalf("reserved generic eager batch relocated %d entries, want 0", got)
		}

		// 2. Explicit batch reservation (8-byte keys only): must pre-size latest64
		// for the full batch, leave generic index unallocated, and do 0 rehashes.
		mtU64 := NewAppendOnlyWithEntryCapacity(16)
		mtU64.ReserveAdditionalEntries(batchKeys)
		t.Cleanup(func() { mtU64.ReleaseDropEntries() })

		var u64Key [8]byte
		for i := batchKeys; i >= 1; i-- {
			binary.BigEndian.PutUint64(u64Key[:], uint64(i))
			mtU64.Set(u64Key[:], val)
			if batchKeys-i+1 == appendOnlySortedRunMaxCount+1 {
				genCapAtOverflow, u64CapAtOverflow := mtU64.LatestIndexCaps()
				if want := appendOnlyHashCapForEntries(batchKeys); u64CapAtOverflow != want {
					t.Fatalf("u64 cap at sorted-run overflow=%d, want %d", u64CapAtOverflow, want)
				}
				if genCapAtOverflow != 0 {
					t.Fatalf("generic cap on u64-only eager batch=%d, want 0", genCapAtOverflow)
				}
			}
		}
		if got := mtU64.LatestIndexRelocatedEntries(); got != 0 {
			t.Fatalf("reserved u64 eager batch relocated %d entries, want 0", got)
		}

		// 3. Configured entry capacity without ReserveAdditionalEntries: must honor
		// baseEntriesLen (up to appendOnlyLatestIndexMaxReserve) on run overflow.
		const configuredKeys = 4_096
		mtCfg := NewAppendOnlyWithEntryCapacity(configuredKeys)
		t.Cleanup(func() { mtCfg.ReleaseDropEntries() })
		for i := configuredKeys; i >= 1; i-- {
			binary.BigEndian.PutUint64(genKey[4:], uint64(i))
			mtCfg.Set(genKey[:], val)
		}
		if got := mtCfg.LatestIndexRelocatedEntries(); got != 0 {
			t.Fatalf("configured-capacity eager table relocated %d entries, want 0", got)
		}
	})

	t.Run("active_u64_index_reserves_second_batch_without_relocating_or_allocating_generic", func(t *testing.T) {
		const (
			seedKeys   = 512
			secondKeys = 16_384
		)
		val := []byte("v")

		mt := NewAppendOnlyWithEntryCapacity(16)
		t.Cleanup(func() { mt.ReleaseDropEntries() })

		var u64Key [8]byte
		for i := seedKeys; i >= 1; i-- {
			binary.BigEndian.PutUint64(u64Key[:], uint64(i))
			mt.Set(u64Key[:], val)
		}
		genCapSeed, u64CapSeed := mt.LatestIndexCaps()
		if genCapSeed != 0 || u64CapSeed == 0 {
			t.Fatalf("after 8-byte seed caps=(gen=%d, u64=%d), want (0, >0)", genCapSeed, u64CapSeed)
		}

		// Reserve capacity for a second large 8-byte batch on the already-active
		// latest64 index: must pre-size latest64 once without allocating latest,
		// and all subsequent writes in the second batch must do 0 relocations.
		mt.ReserveAdditionalEntries(secondKeys)
		genCapReserved, u64CapReserved := mt.LatestIndexCaps()
		if genCapReserved != 0 {
			t.Fatalf("ReserveAdditionalEntries on 8-byte-only table allocated generic cap=%d, want 0", genCapReserved)
		}
		if wantMin := appendOnlyHashCapForEntries(seedKeys + secondKeys); u64CapReserved < wantMin {
			t.Fatalf("u64 cap after second-batch reservation=%d, want >= %d", u64CapReserved, wantMin)
		}
		relocAfterReserve := mt.LatestIndexRelocatedEntries()

		for i := seedKeys + secondKeys; i > seedKeys; i-- {
			binary.BigEndian.PutUint64(u64Key[:], uint64(i))
			mt.Set(u64Key[:], val)
		}
		if got := mt.LatestIndexRelocatedEntries() - relocAfterReserve; got != 0 {
			t.Fatalf("second reserved 8-byte batch relocated %d entries during insertion, want 0", got)
		}
		if genCapFinal, _ := mt.LatestIndexCaps(); genCapFinal != 0 {
			t.Fatalf("generic cap after 8-byte-only second batch=%d, want 0", genCapFinal)
		}
	})

	t.Run("count_only_reservation_preserves_capacity_when_key_widths_shift_after_overflow", func(t *testing.T) {
		const batchKeys = 16_384
		val := []byte("v")
		var genKey [12]byte
		copy(genKey[:4], "shf:")
		var u64Key [8]byte

		// 1. 256 descending generic keys + 1 8-byte key trigger sorted-run overflow
		// at entry 257 on a count-only 16,384-entry reservation, followed by 16,127
		// distinct 8-byte keys: must complete with 0 relocations.
		mtMixedOverflow := NewAppendOnlyWithEntryCapacity(16)
		mtMixedOverflow.ReserveAdditionalEntries(batchKeys)
		t.Cleanup(func() { mtMixedOverflow.ReleaseDropEntries() })

		for i := appendOnlySortedRunMaxCount; i >= 1; i-- {
			binary.BigEndian.PutUint64(genKey[4:], uint64(1_000_000+i))
			mtMixedOverflow.Set(genKey[:], val)
		}
		u64Total := batchKeys - appendOnlySortedRunMaxCount
		for i := u64Total; i >= 1; i-- {
			binary.BigEndian.PutUint64(u64Key[:], uint64(i))
			mtMixedOverflow.Set(u64Key[:], val)
		}
		if got := mtMixedOverflow.LatestIndexRelocatedEntries(); got != 0 {
			t.Fatalf("256-generic + 16128-u64 count-only reserved batch relocated %d entries, want 0", got)
		}

		// 2. 257 descending generic keys trigger sorted-run overflow with 0 8-byte
		// keys present, and entry 258 shifts to 16,127 distinct 8-byte keys:
		// latest64 stays unallocated at overflow and sizes to remaining reserved
		// entries on first 8-byte write with 0 relocations.
		mtPostOverflowShift := NewAppendOnlyWithEntryCapacity(16)
		mtPostOverflowShift.ReserveAdditionalEntries(batchKeys)
		t.Cleanup(func() { mtPostOverflowShift.ReleaseDropEntries() })

		genericPrefix := appendOnlySortedRunMaxCount + 1
		for i := genericPrefix; i >= 1; i-- {
			binary.BigEndian.PutUint64(genKey[4:], uint64(1_000_000+i))
			mtPostOverflowShift.Set(genKey[:], val)
		}
		if _, u64CapAtOverflow := mtPostOverflowShift.LatestIndexCaps(); u64CapAtOverflow != 0 {
			t.Fatalf("u64 cap before any 8-byte key=%d, want 0", u64CapAtOverflow)
		}
		for i := batchKeys - genericPrefix; i >= 1; i-- {
			binary.BigEndian.PutUint64(u64Key[:], uint64(i))
			mtPostOverflowShift.Set(u64Key[:], val)
		}
		if got := mtPostOverflowShift.LatestIndexRelocatedEntries(); got != 0 {
			t.Fatalf("post-overflow width shift relocated %d entries, want 0", got)
		}

		// 3. Single trailing 8-byte key at the very end of a 16,384-entry generic
		// reservation uses remaining reservation (1) rather than over-allocating.
		mtSingleTail := NewAppendOnlyWithEntryCapacity(16)
		mtSingleTail.ReserveAdditionalEntries(batchKeys)
		t.Cleanup(func() { mtSingleTail.ReleaseDropEntries() })

		for i := batchKeys - 1; i >= 1; i-- {
			binary.BigEndian.PutUint64(genKey[4:], uint64(1_000_000+i))
			mtSingleTail.Set(genKey[:], val)
		}
		binary.BigEndian.PutUint64(u64Key[:], 42)
		mtSingleTail.Set(u64Key[:], val)
		if _, u64CapTail := mtSingleTail.LatestIndexCaps(); u64CapTail != appendOnlyHashMinCap {
			t.Fatalf("single trailing 8-byte key allocated u64 cap=%d, want %d", u64CapTail, appendOnlyHashMinCap)
		}
		if got := mtSingleTail.LatestIndexRelocatedEntries(); got != 0 {
			t.Fatalf("single-tail reserved batch relocated %d entries, want 0", got)
		}
	})

	t.Run("exact_batch_apply_uses_per_width_counts_on_width_shift_and_active_indexes", func(t *testing.T) {
		const (
			genericKeys = appendOnlySortedRunMaxCount // 256
			u64Keys     = 16_128
			totalKeys   = genericKeys + u64Keys
		)
		val := []byte("v")
		entries := make([]batchpkg.Entry, 0, totalKeys)
		idxs := make([]int, totalKeys)
		for i := genericKeys; i >= 1; i-- {
			k := make([]byte, 12)
			copy(k[:4], "bat:")
			binary.BigEndian.PutUint64(k[4:], uint64(i))
			idxs[len(entries)] = len(entries)
			entries = append(entries, batchpkg.Entry{Type: batchpkg.OpPut, Key: k, Value: val})
		}
		for i := u64Keys; i >= 1; i-- {
			k := make([]byte, 8)
			binary.BigEndian.PutUint64(k, uint64(i))
			idxs[len(entries)] = len(entries)
			entries = append(entries, batchpkg.Entry{Type: batchpkg.OpPut, Key: k, Value: val})
		}

		// ApplyStealSortedBatch (trustedOrder=false) and ApplyIndexedBatch
		// (trustedSorted=false) have the full batch slice and must size each width
		// from its exact batch count (512 generic slots for 256 generic keys,
		// 32,768 u64 slots for 16,128 8-byte keys) with 0 relocations.
		mtBatch := NewAppendOnlyWithEntryCapacity(16)
		t.Cleanup(func() { mtBatch.ReleaseDropEntries() })
		mtBatch.ApplyStealSortedBatch(entries, nil)
		if got := mtBatch.LatestIndexRelocatedEntries(); got != 0 {
			t.Fatalf("ApplyStealSortedBatch width-shift relocated %d entries, want 0", got)
		}
		genCap, u64Cap := mtBatch.LatestIndexCaps()
		if wantGen := appendOnlyHashCapForEntries(genericKeys); genCap != wantGen {
			t.Fatalf("exact batch generic cap=%d, want %d", genCap, wantGen)
		}
		if wantU64 := appendOnlyHashCapForEntries(u64Keys); u64Cap != wantU64 {
			t.Fatalf("exact batch u64 cap=%d, want %d", u64Cap, wantU64)
		}

		// Calling count-only ReserveAdditionalEntries(totalKeys) immediately before
		// ApplyIndexedBatch (matching caching.Batch shard apply) must still use the
		// batch's exact per-width counts rather than over-allocating generic slots.
		mtPreReserved := NewAppendOnlyWithEntryCapacity(16)
		t.Cleanup(func() { mtPreReserved.ReleaseDropEntries() })
		mtPreReserved.ReserveAdditionalEntries(totalKeys)
		mtPreReserved.ApplyIndexedBatch(entries, idxs, nil, false, false, false, nil, false)
		if got := mtPreReserved.LatestIndexRelocatedEntries(); got != 0 {
			t.Fatalf("pre-reserved ApplyIndexedBatch relocated %d entries, want 0", got)
		}
		genCapPre, u64CapPre := mtPreReserved.LatestIndexCaps()
		if wantGen := appendOnlyHashCapForEntries(genericKeys); genCapPre != wantGen {
			t.Fatalf("pre-reserved batch generic cap=%d, want %d", genCapPre, wantGen)
		}
		if wantU64 := appendOnlyHashCapForEntries(u64Keys); u64CapPre != wantU64 {
			t.Fatalf("pre-reserved batch u64 cap=%d, want %d", u64CapPre, wantU64)
		}

		// Active mixed table receiving an 8-byte-only ApplyIndexedBatch must grow
		// only latest64 before insertion (0 generic growth, 0 post-reserve relocations).
		mtMixedActive := NewAppendOnlyWithEntryCapacity(16)
		t.Cleanup(func() { mtMixedActive.ReleaseDropEntries() })
		for i := 300; i >= 1; i-- {
			var gk [12]byte
			copy(gk[:4], "act:")
			binary.BigEndian.PutUint64(gk[4:], uint64(i))
			mtMixedActive.Set(gk[:], val)
			var uk [8]byte
			binary.BigEndian.PutUint64(uk[:], uint64(100_000+i))
			mtMixedActive.Set(uk[:], val)
		}
		genCapBefore, _ := mtMixedActive.LatestIndexCaps()
		genRelocBefore := mtMixedActive.latest.relocated.Load()

		u64OnlyEntries := entries[genericKeys:]
		u64OnlyIdxs := make([]int, len(u64OnlyEntries))
		for i := range u64OnlyIdxs {
			u64OnlyIdxs[i] = i
		}
		mtMixedActive.ApplyIndexedBatch(u64OnlyEntries, u64OnlyIdxs, nil, false, false, false, nil, false)
		genCapAfter, _ := mtMixedActive.LatestIndexCaps()
		if genCapAfter != genCapBefore || mtMixedActive.latest.relocated.Load() != genRelocBefore {
			t.Fatalf("8-byte-only ApplyIndexedBatch grew active generic index: cap %d->%d", genCapBefore, genCapAfter)
		}
		// Only the single pre-insertion reserve relocation of the 300 seeded 8-byte
		// entries may occur; inserting the 16,128 new 8-byte keys must not rehash.
		if got := mtMixedActive.latest64.relocated.Load(); got > 300 {
			t.Fatalf("8-byte-only ApplyIndexedBatch relocated %d u64 entries, want <= 300 (single pre-size)", got)
		}

		// Even a count-only ReserveAdditionalEntries on an already-mixed table
		// (where both latest and latest64 are populated near their 512-slot max
		// load of 358) must not speculatively grow the unused generic index.
		mtCountOnlyMixed := NewAppendOnlyWithEntryCapacity(16)
		t.Cleanup(func() { mtCountOnlyMixed.ReleaseDropEntries() })
		for i := 350; i >= 1; i-- {
			var gk [12]byte
			copy(gk[:4], "cnt:")
			binary.BigEndian.PutUint64(gk[4:], uint64(i))
			mtCountOnlyMixed.Set(gk[:], val)
			var uk [8]byte
			binary.BigEndian.PutUint64(uk[:], uint64(200_000+i))
			mtCountOnlyMixed.Set(uk[:], val)
		}
		countGenCapBefore, _ := mtCountOnlyMixed.LatestIndexCaps()
		countGenRelocBefore := mtCountOnlyMixed.latest.relocated.Load()
		mtCountOnlyMixed.ReserveAdditionalEntries(1024)
		for i := 1024; i >= 1; i-- {
			var uk [8]byte
			binary.BigEndian.PutUint64(uk[:], uint64(300_000+i))
			mtCountOnlyMixed.Set(uk[:], val)
		}
		countGenCapAfter, _ := mtCountOnlyMixed.LatestIndexCaps()
		if countGenCapAfter != countGenCapBefore || mtCountOnlyMixed.latest.relocated.Load() != countGenRelocBefore {
			t.Fatalf("count-only ReserveAdditionalEntries on mixed table grew unused generic index: cap %d->%d",
				countGenCapBefore, countGenCapAfter)
		}
	})

	t.Run("per_entry_width_hints_have_no_batch_pointers_and_clear_on_end", func(t *testing.T) {
		entryType := reflect.TypeFor[batchpkg.Entry]()
		entryPtrType := reflect.PointerTo(entryType)
		entrySliceType := reflect.SliceOf(entryType)
		aoType := reflect.TypeFor[AppendOnly]()
		for i := 0; i < aoType.NumField(); i++ {
			ft := aoType.Field(i).Type
			if ft == entryType || ft == entryPtrType || ft == entrySliceType {
				t.Fatalf("AppendOnly field %s (%v) retains a GC-visible batch.Entry reference", aoType.Field(i).Name, ft)
			}
		}

		val := []byte("v")
		mt := NewAppendOnlyWithEntryCapacity(16)
		t.Cleanup(func() { mt.ReleaseDropEntries() })
		for i := 350; i >= 1; i-- {
			var gk [12]byte
			copy(gk[:4], "per:")
			binary.BigEndian.PutUint64(gk[4:], uint64(i))
			mt.Set(gk[:], val)
			var uk [8]byte
			binary.BigEndian.PutUint64(uk[:], uint64(500_000+i))
			mt.Set(uk[:], val)
		}
		genCapBefore, _ := mt.LatestIndexCaps()
		genRelocBefore := mt.latest.relocated.Load()

		const subsetDeletes = 1024
		fullEntries := make([]batchpkg.Entry, subsetDeletes*2)
		idxs := make([]int, 0, subsetDeletes)
		for i := 0; i < subsetDeletes; i++ {
			var gk [12]byte
			copy(gk[:4], "oth:")
			binary.BigEndian.PutUint64(gk[4:], uint64(i+1))
			fullEntries[2*i] = batchpkg.Entry{Type: batchpkg.OpDelete, Key: append([]byte(nil), gk[:]...)}

			var uk [8]byte
			binary.BigEndian.PutUint64(uk[:], uint64(600_000+subsetDeletes-i))
			fullEntries[2*i+1] = batchpkg.Entry{Type: batchpkg.OpDelete, Key: append([]byte(nil), uk[:]...)}
			idxs = append(idxs, 2*i+1)
		}

		mt.ReserveEntryCapacity(len(idxs))
		mt.BeginPerEntryIndexedBatchWidths(fullEntries, idxs, false)
		for _, idx := range idxs {
			mt.Delete(fullEntries[idx].Key)
		}
		mt.EndPerEntryBatchWidths()

		genCapAfter, _ := mt.LatestIndexCaps()
		if genCapAfter != genCapBefore || mt.latest.relocated.Load() != genRelocBefore {
			t.Fatalf("8-byte per-entry delete subset grew unused generic index: cap %d->%d", genCapBefore, genCapAfter)
		}
		if mt.batchReserveStart != 0 || mt.batchReserveEnd != 0 || mt.batchReserveGeneric != 0 || mt.batchReserveU64 != 0 {
			t.Fatalf("EndPerEntryBatchWidths left stale numeric width reservation: start=%d end=%d gen=%d u64=%d",
				mt.batchReserveStart, mt.batchReserveEnd, mt.batchReserveGeneric, mt.batchReserveU64)
		}
	})
}
