package merging

import (
	"bytes"
	"fmt"
	"sort"
	"testing"

	"treedb.dev/engine/page"
	"treedb.dev/internal/node"
)

type siftKV struct {
	k []byte
	v []byte
}

type siftSliceIter struct {
	items []siftKV
	idx   int
}

func (it *siftSliceIter) Domain() (start, end []byte) { return nil, nil }
func (it *siftSliceIter) Valid() bool                 { return it.idx >= 0 && it.idx < len(it.items) }
func (it *siftSliceIter) Next()                       { it.idx++ }
func (it *siftSliceIter) Seek(key []byte) {
	it.idx = sort.Search(len(it.items), func(i int) bool {
		return bytes.Compare(it.items[i].k, key) >= 0
	})
}
func (it *siftSliceIter) Key() []byte                 { return it.items[it.idx].k }
func (it *siftSliceIter) Value() []byte               { return it.items[it.idx].v }
func (it *siftSliceIter) KeyCopy(dst []byte) []byte   { return append(dst[:0], it.items[it.idx].k...) }
func (it *siftSliceIter) ValueCopy(dst []byte) []byte { return append(dst[:0], it.items[it.idx].v...) }
func (it *siftSliceIter) UnsafeKey() []byte           { return it.items[it.idx].k }
func (it *siftSliceIter) UnsafeValue() []byte         { return it.items[it.idx].v }
func (it *siftSliceIter) UnsafeEntry() ([]byte, page.ValuePtr, byte) {
	return it.items[it.idx].v, page.ValuePtr{}, node.FlagInline
}
func (it *siftSliceIter) IsDeleted() bool { return false }
func (it *siftSliceIter) Error() error    { return nil }
func (it *siftSliceIter) Close() error    { return nil }

func TestIteratorHeapSiftHoleInvariants(t *testing.T) {
	var h iteratorHeap
	for p := 7; p >= 0; p-- {
		for k := 0; k < 32; k++ {
			key := []byte(fmt.Sprintf("tenant:%02d/key:%04d", (k*7+p)%5, (k*13)%19))
			h.push(heapItem{key: key, priority: p})
		}
	}
	var prev heapItem
	hasPrev := false
	for len(h) > 0 {
		got := h.pop()
		if hasPrev {
			cmp := bytes.Compare(prev.key, got.key)
			if cmp > 0 || (cmp == 0 && prev.priority > got.priority) {
				t.Fatalf("heap order violated: prev=(%q,%d) > got=(%q,%d)", prev.key, prev.priority, got.key, got.priority)
			}
		}
		prev = got
		hasPrev = true
	}
}

func BenchmarkMergingIteratorNextVarlen(b *testing.B) {
	const numSources = 8
	const keysPerSource = 256
	sourcesData := make([][]siftKV, numSources)
	for s := 0; s < numSources; s++ {
		items := make([]siftKV, keysPerSource)
		for i := 0; i < keysPerSource; i++ {
			seq := i*numSources + s
			items[i] = siftKV{
				k: []byte(fmt.Sprintf("tenant:%03d/stream:%03d/entity:%08d", seq%13, seq%97, seq)),
				v: []byte("payload-value-0123456789"),
			}
		}
		sort.Slice(items, func(i, j int) bool {
			return bytes.Compare(items[i].k, items[j].k) < 0
		})
		sourcesData[s] = items
	}
	b.ReportAllocs()
	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		srcs := make([]IteratorSource, numSources)
		for s := 0; s < numSources; s++ {
			srcs[s] = IteratorSource{
				Iter:     &siftSliceIter{items: sourcesData[s]},
				Priority: s,
			}
		}
		mi := NewMergingIterator(srcs, nil, nil)
		count := 0
		for mi.Valid() {
			_ = mi.Key()
			count++
			mi.Next()
		}
		if err := mi.Close(); err != nil {
			b.Fatal(err)
		}
		if count != numSources*keysPerSource {
			b.Fatalf("count=%d want %d", count, numSources*keysPerSource)
		}
	}
}
