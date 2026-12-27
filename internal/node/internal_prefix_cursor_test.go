package node

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"testing"

	"treedb.dev/engine/page"
)

type internalPrefixTestItem struct {
	key []byte
	ref page.ChildRef
}

func buildCursorTestInternalPrefixNode(t testing.TB, count int, leafLog, compact bool, keyPrefix string) (*Node, []internalPrefixTestItem) {
	t.Helper()
	buf := make([]byte, page.PageSize)
	b := NewBuilderWithOptions(buf, page.PageTypeInternal, BuilderOptions{
		InternalPrefixCompression: true,
		InternalCompactChildRefs:  compact,
	})
	b.SetPageID(42)

	items := make([]internalPrefixTestItem, 0, count)
	for i := 0; i < count; i++ {
		var k []byte
		if i == 0 {
			k = []byte{}
		} else {
			k = []byte(fmt.Sprintf("%s%06d", keyPrefix, i))
		}
		var ref page.ChildRef
		if leafLog {
			fileID := uint32(10 + (i / 16))
			offset := uint64(4096 * (1000 + i*3 - (i%5)*2))
			lenHint := uint32(1024 + (i%7)*128)
			subIdx := uint16(0)
			if i%3 == 0 {
				lenHint |= 1 << 31
				subIdx = uint16(i % 16)
			}
			ref = page.LeafLogChildRef(page.LogRecordRef{
				FileID:           fileID,
				Offset:           offset,
				RecordLengthHint: lenHint,
				SubIndex:         subIdx,
			})
		} else {
			pid := uint64(5000 + i*7)
			if i == 5 {
				pid = 100
			} else if i == 17 {
				pid = 50
			}
			ref = page.PageChildRef(pid)
		}
		if err := b.AddInternalChildRef(k, ref); err != nil {
			t.Fatalf("AddInternalChildRef(%d/%d, leafLog=%v, compact=%v): %v", i, count, leafLog, compact, err)
		}
		items = append(items, internalPrefixTestItem{key: k, ref: ref})
	}

	n := b.Finish()
	if !n.InternalPrefixCompressedEnabled() {
		t.Fatalf("expected InternalPrefixCompressedEnabled=true")
	}
	if int(n.Count()) != count {
		t.Fatalf("count=%d want %d", n.Count(), count)
	}
	return n, items
}

func assertEntryMatches(t *testing.T, n *Node, items []internalPrefixTestItem, idx int, label string) {
	t.Helper()
	gotKey, gotRef, err := n.GetInternalEntryRefView(uint16(idx))
	if err != nil {
		t.Fatalf("%s: GetInternalEntryRefView(%d): %v", label, idx, err)
	}
	if !bytes.Equal(gotKey, items[idx].key) {
		t.Fatalf("%s: key[%d] = %q, want %q", label, idx, gotKey, items[idx].key)
	}
	if gotRef != items[idx].ref {
		t.Fatalf("%s: ref[%d] = %+v, want %+v", label, idx, gotRef, items[idx].ref)
	}
}

func TestGetInternalPrefixEntryRefViewCursorParity(t *testing.T) {
	for _, leafLog := range []bool{false, true} {
		for _, compact := range []bool{false, true} {
			name := fmt.Sprintf("leafLog=%v/compact=%v", leafLog, compact)
			t.Run(name, func(t *testing.T) {
				n, items := buildCursorTestInternalPrefixNode(t, 64, leafLog, compact, "tenant/0001/collection/orders/key-")

				// Sequential forward across multiple restart boundaries (16, 32, 48).
				for i := 0; i < len(items); i++ {
					assertEntryMatches(t, n, items, i, "seq-forward")
				}

				// Repeated same-index hits at start, mid-block, restart boundary, and end.
				for _, idx := range []int{0, 1, 15, 16, 17, 31, 32, 48, len(items) - 1} {
					assertEntryMatches(t, n, items, idx, "same-index-1")
					assertEntryMatches(t, n, items, idx, "same-index-2")
					if idx+1 < len(items) {
						assertEntryMatches(t, n, items, idx+1, "after-same-index-next")
					}
				}

				// Backward scan.
				for i := len(items) - 1; i >= 0; i-- {
					assertEntryMatches(t, n, items, i, "backward")
				}

				// Random-access jumps + short sequential runs.
				order := []int{33, 34, 35, 12, 0, 1, 47, 48, 49, 63, 16, 17, 5, 5, 6, 31, 32}
				for _, idx := range order {
					assertEntryMatches(t, n, items, idx, "random")
				}
			})
		}
	}
}

func TestGetInternalPrefixEntryRefViewInvalidation(t *testing.T) {
	n1, items1 := buildCursorTestInternalPrefixNode(t, 48, true, true, "alpha/bucket/key-")
	n2, items2 := buildCursorTestInternalPrefixNode(t, 48, true, true, "omega/bucket/key-")

	// 1. InitNodeView must invalidate cursor so reading n2 does not return n1's cached entry.
	var view Node
	InitNodeView(&view, n1.Data())
	assertEntryMatches(t, &view, items1, 10, "init-n1-10")
	if !view.internalPrefixEntryValid || view.internalPrefixEntryIndex != 10 {
		t.Fatalf("expected valid cursor at idx=10, got valid=%v idx=%d", view.internalPrefixEntryValid, view.internalPrefixEntryIndex)
	}
	assertEntryMatches(t, &view, items1, 11, "init-n1-11")

	InitNodeView(&view, n2.Data())
	if view.internalPrefixEntryValid {
		t.Fatalf("expected InitNodeView to invalidate cursor")
	}
	assertEntryMatches(t, &view, items2, 11, "init-n2-same-idx-11")
	assertEntryMatches(t, &view, items2, 12, "init-n2-next-idx-12")

	// 2. SetKeyScratch must invalidate cursor.
	assertEntryMatches(t, &view, items2, 15, "pre-set-scratch-15")
	view.SetKeyScratch(make([]byte, 0, 128))
	if view.internalPrefixEntryValid {
		t.Fatalf("expected SetKeyScratch to invalidate cursor")
	}
	assertEntryMatches(t, &view, items2, 15, "post-set-scratch-same-15")
	assertEntryMatches(t, &view, items2, 16, "post-set-scratch-next-16")

	// 3. TakeKeyScratch must invalidate cursor.
	assertEntryMatches(t, &view, items2, 20, "pre-take-scratch-20")
	detached := view.TakeKeyScratch()
	if cap(detached) == 0 {
		t.Fatalf("expected non-empty detached scratch")
	}
	if view.internalPrefixEntryValid {
		t.Fatalf("expected TakeKeyScratch to invalidate cursor")
	}
	assertEntryMatches(t, &view, items2, 20, "post-take-scratch-same-20")
	assertEntryMatches(t, &view, items2, 21, "post-take-scratch-next-21")

	// 4. ensureKeyScratch mutating n.keyScratch must invalidate cursor.
	assertEntryMatches(t, &view, items2, 25, "pre-ensure-scratch-25")
	scratch := view.ensureKeyScratch(32)
	if view.internalPrefixEntryValid {
		t.Fatalf("expected ensureKeyScratch to invalidate cursor")
	}
	for i := range scratch {
		scratch[i] = 'X'
	}
	assertEntryMatches(t, &view, items2, 25, "post-ensure-scratch-same-25")
	assertEntryMatches(t, &view, items2, 26, "post-ensure-scratch-next-26")

	// 5. Mutators (SetType, setRawFlags, SetCount, setOffset) must invalidate cursor.
	bufCopy := append([]byte(nil), n1.Data()...)
	mNode := NewNode(bufCopy)
	assertEntryMatches(t, mNode, items1, 5, "mut-seed")
	origFlags := mNode.rawFlags()
	mNode.SetType(page.PageTypeLeaf)
	if mNode.internalPrefixEntryValid {
		t.Fatalf("expected SetType to invalidate cursor")
	}
	mNode.SetType(page.PageTypeInternal)
	mNode.setRawFlags(origFlags)
	assertEntryMatches(t, mNode, items1, 5, "post-type-flags-5")
	mNode.setRawFlags(origFlags)
	if mNode.internalPrefixEntryValid {
		t.Fatalf("expected setRawFlags to invalidate cursor")
	}
	assertEntryMatches(t, mNode, items1, 6, "post-type-flags-6")

	mNode.SetCount(mNode.Count() - 1)
	if mNode.internalPrefixEntryValid {
		t.Fatalf("expected SetCount to invalidate cursor")
	}
	assertEntryMatches(t, mNode, items1, 6, "post-set-count-6")
	mNode.SetCount(uint16(len(items1)))

	assertEntryMatches(t, mNode, items1, 6, "pre-set-offset-6")
	off0 := getUint16At(mNode.Data(), NodeHeaderSize)
	mNode.setOffset(0, off0)
	if mNode.internalPrefixEntryValid {
		t.Fatalf("expected setOffset to invalidate cursor")
	}
	assertEntryMatches(t, mNode, items1, 6, "post-set-offset-6")
	assertEntryMatches(t, mNode, items1, 7, "post-set-offset-7")

	// 6. uint16 wraparound guard: internalPrefixEntryIndex == 65535 must NOT treat index == 0 as sequential-next.
	assertEntryMatches(t, mNode, items1, 1, "wrap-seed")
	mNode.internalPrefixEntryIndex = ^uint16(0)
	assertEntryMatches(t, mNode, items1, 0, "wrap-index-0")
}

func TestGetInternalPrefixEntryRefViewFixedKeyScratch(t *testing.T) {
	n, items := buildCursorTestInternalPrefixNode(t, 40, false, true, "prefix/fixed-scratch/key-")

	// Scratch too small for non-empty keys (key len is 31, cap is 8).
	n.SetFixedKeyScratch(make([]byte, 0, 8))
	// Index 0 has empty key, which fits in cap=8.
	assertEntryMatches(t, n, items, 0, "fixed-0")

	// Sequential next (index 1) exceeds fixed scratch capacity -> ErrCorruptedNode.
	if _, _, err := n.GetInternalEntryRefView(1); !errors.Is(err, ErrCorruptedNode) {
		t.Fatalf("expected ErrCorruptedNode on fixed scratch overflow at idx=1, got %v", err)
	}
	if n.internalPrefixEntryValid {
		t.Fatalf("expected cursor invalid after fixed scratch overflow")
	}

	// Cold miss at restart boundary (index 16) also fails with ErrCorruptedNode.
	if _, _, err := n.GetInternalEntryRefView(16); !errors.Is(err, ErrCorruptedNode) {
		t.Fatalf("expected ErrCorruptedNode on fixed scratch overflow at idx=16, got %v", err)
	}

	// Install sufficiently large fixed scratch and verify sequential scan succeeds.
	n.SetFixedKeyScratch(make([]byte, 0, 64))
	for i := 0; i < len(items); i++ {
		assertEntryMatches(t, n, items, i, "fixed-sufficient")
	}
}

func TestGetInternalPrefixEntryRefViewCorruptErrors(t *testing.T) {
	n, items := buildCursorTestInternalPrefixNode(t, 40, true, true, "corrupt/test/key-")

	// Seed cursor at last valid entry, then query out-of-bounds index.
	assertEntryMatches(t, n, items, len(items)-1, "seed-last")
	if _, _, err := n.GetInternalEntryRefView(uint16(len(items))); !errors.Is(err, ErrCorruptedNode) {
		t.Fatalf("expected ErrCorruptedNode for index==count, got %v", err)
	}
	if n.internalPrefixEntryValid {
		t.Fatalf("expected cursor invalid after out-of-bounds error")
	}
	assertEntryMatches(t, n, items, 0, "recover-after-oob")

	// Corrupt restart offset for block 1 (index 16) so sequential crossing 15->16 fails cleanly.
	corruptData := append([]byte(nil), n.Data()...)
	cn := NewNode(corruptData)
	assertEntryMatches(t, cn, items, 15, "seed-15")
	// Overwrite restart[1] offset to an out-of-range offset (0).
	binary.LittleEndian.PutUint16(corruptData[NodeHeaderSize+1*DirectoryEntrySize:], 0)
	if _, _, err := cn.GetInternalEntryRefView(16); !errors.Is(err, ErrCorruptedNode) {
		t.Fatalf("expected ErrCorruptedNode on corrupt restart[1] offset, got %v", err)
	}
	if cn.internalPrefixEntryValid {
		t.Fatalf("expected cursor invalid after corrupt restart offset error")
	}
	// Cursor must not be left in a broken state; reading block 0 still works.
	assertEntryMatches(t, cn, items, 0, "after-corrupt-restart-0")
	assertEntryMatches(t, cn, items, 1, "after-corrupt-restart-1")
}

func TestGetInternalPrefixEntryRefViewValueCopyIsolation(t *testing.T) {
	nPtr, items := buildCursorTestInternalPrefixNode(t, 48, true, true, "k-")
	nPtr.SetKeyScratch(make([]byte, 0, 128))
	orig := *nPtr

	// Reproduce zipper's stabilizeReadOnlyChildSeparatorBounds(oldNode node.Node, ...):
	// caller decodes i, then i+1 on orig, then passes orig BY VALUE to a helper that
	// decodes i on the value copy (overwriting the shared keyScratch backing array),
	// then caller continues with i+1 and i+2 on orig.
	readByValue := func(copyNode Node, idx uint16) ([]byte, page.ChildRef) {
		k, ref, err := copyNode.GetInternalEntryRefView(idx)
		if err != nil {
			t.Fatalf("copyNode.GetInternalEntryRefView(%d): %v", idx, err)
		}
		return append([]byte(nil), k...), ref
	}

	for i := 0; i < len(items)-1; i++ {
		assertEntryMatches(t, &orig, items, i, "orig-i")
		assertEntryMatches(t, &orig, items, i+1, "orig-i+1")

		// Value copy decodes index i, clobbering the shared keyScratch backing array.
		gotK, gotRef := readByValue(orig, uint16(i))
		if !bytes.Equal(gotK, items[i].key) || gotRef != items[i].ref {
			t.Fatalf("value copy idx=%d got (%q, %+v), want (%q, %+v)", i, gotK, gotRef, items[i].key, items[i].ref)
		}

		// Re-reading i+1 (same-index hit) and advancing to i+2 (sequential-next hit)
		// on orig must still return exact keys despite shared keyScratch clobbering.
		assertEntryMatches(t, &orig, items, i+1, "orig-after-copy-same-idx")
		if i+2 < len(items) {
			assertEntryMatches(t, &orig, items, i+2, "orig-after-copy-next-idx")
		}
	}
}

func TestGetInternalPrefixEntryRefViewOversizedKeys(t *testing.T) {
	// Keys > 256 bytes exceed inline internalPrefixEntryKeyBuf and must fall back
	// cleanly without caching stale state.
	longPrefix := string(bytes.Repeat([]byte("a"), 270)) + "/key-"
	n, items := buildCursorTestInternalPrefixNode(t, 24, false, true, longPrefix)
	for i := 0; i < len(items); i++ {
		assertEntryMatches(t, n, items, i, "oversized-seq")
		if i > 0 && n.internalPrefixEntryValid {
			t.Fatalf("expected oversized key (>256B) at idx=%d not to set cursor valid", i)
		}
	}
	for i := len(items) - 1; i >= 0; i-- {
		assertEntryMatches(t, n, items, i, "oversized-rev")
	}
}

func BenchmarkGetInternalPrefixEntryRefView_Sequential(b *testing.B) {
	cases := []struct {
		name    string
		count   int
		leafLog bool
		compact bool
	}{
		{name: "page_id/128", count: 128, leafLog: false, compact: true},
		{name: "page_id/256", count: 256, leafLog: false, compact: true},
		{name: "leaf_log/128", count: 128, leafLog: true, compact: true},
		{name: "leaf_log/256", count: 256, leafLog: true, compact: true},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			n, _ := buildCursorTestInternalPrefixNode(b, tc.count, tc.leafLog, tc.compact, "tenant/0001/orders/k-")
			n.SetKeyScratch(make([]byte, 0, 128))
			count := n.Count()

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				for j := uint16(0); j < count; j++ {
					k, _, err := n.GetInternalEntryRefView(j)
					if err != nil {
						b.Fatal(err)
					}
					if j > 0 && len(k) == 0 {
						b.Fatal("empty key")
					}
				}
			}
		})
	}
}
