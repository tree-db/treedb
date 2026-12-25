package node

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"unsafe"

	"treedb.dev/engine/page"
)

func TestShortestSeparator(t *testing.T) {
	cases := []struct {
		left, right string
		want        string
	}{
		{"compiler/pkg/File.ts::sym_001\x00tailA", "compiler/pkg/File.ts::sym_002\x00tailB", "compiler/pkg/File.ts::sym_002"},
		{"compiler/pkg/File.ts::sym_001\x00tailA", "compiler/pkg/File.ts::sym_009\x00tailB", "compiler/pkg/File.ts::sym_009"},
		{"abc", "abcdef", "abcd"},
		{"", "xyz", "xyz"},
		{"same", "same", "same"},
		{"zzz", "aaa", "aaa"},
	}
	for _, tc := range cases {
		got := ShortestSeparator([]byte(tc.left), []byte(tc.right))
		if string(got) != tc.want {
			t.Fatalf("ShortestSeparator(%q, %q) = %q, want %q", tc.left, tc.right, got, tc.want)
		}
		if tc.left != "" && bytes.Compare([]byte(tc.left), []byte(tc.right)) < 0 {
			if bytes.Compare([]byte(tc.left), got) >= 0 || bytes.Compare(got, []byte(tc.right)) > 0 {
				t.Fatalf("invalid separator %q not in (%q, %q]", got, tc.left, tc.right)
			}
		}
		var arena []byte
		gotArena := ShortestSeparatorInto([]byte(tc.left), []byte(tc.right), &arena)
		if !bytes.Equal(got, gotArena) {
			t.Fatalf("ShortestSeparatorInto mismatch: %q vs %q", gotArena, got)
		}
	}
}

func TestInternalPrefixRoundTripAndSearch(t *testing.T) {
	for _, leafLog := range []bool{false, true} {
		for _, compact := range []bool{false, true} {
			name := fmt.Sprintf("leafLog=%v/compact=%v", leafLog, compact)
			t.Run(name, func(t *testing.T) {
				buf := make([]byte, page.PageSize)
				b := NewBuilderWithOptions(buf, page.PageTypeInternal, BuilderOptions{
					InternalPrefixCompression: true,
					InternalCompactChildRefs:  compact,
				})
				b.SetPageID(42)

				type item struct {
					key []byte
					ref page.ChildRef
				}
				var items []item

				// Start with empty key (leftmost branch invariant)
				for i := 0; i < 200; i++ {
					var k []byte
					if i == 0 {
						k = []byte{}
					} else {
						k = []byte(fmt.Sprintf("e\x00compiler/packages/babel-plugin-react-compiler/src/Validation/ValidateNoDerivedComputationsInEffects.ts::sym_%04d", i))
					}
					var ref page.ChildRef
					if leafLog {
						// Mix multiple files (>15 when i gets large), grouped subindex, and varying lengths
						fileID := uint32(10 + (i / 10))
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
						// Include decreasing page IDs to exercise minChild recomputation and negative zigzag deltas
						pid := uint64(5000 + i*7)
						if i == 5 {
							pid = 100
						} else if i == 17 {
							pid = 50
						}
						ref = page.PageChildRef(pid)
					}
					if err := b.AddInternalChildRef(k, ref); err != nil {
						if err == ErrNodeFull {
							break
						}
						t.Fatalf("AddInternalChildRef(%d): %v", i, err)
					}
					items = append(items, item{key: k, ref: ref})
				}

				if len(items) < 40 {
					t.Fatalf("expected high fanout (>=40), got only %d", len(items))
				}

				n := b.Finish()
				if !n.InternalPrefixCompressedEnabled() {
					t.Fatalf("expected InternalPrefixCompressedEnabled=true")
				}
				if int(n.Count()) != len(items) {
					t.Fatalf("count=%d want %d", n.Count(), len(items))
				}

				// Verify GetInternalEntryRefView and GetInternalChildRef
				for i, want := range items {
					gotKey, gotRef, err := n.GetInternalEntryRefView(uint16(i))
					if err != nil {
						t.Fatalf("GetInternalEntryRefView(%d): %v", i, err)
					}
					if !bytes.Equal(gotKey, want.key) {
						t.Fatalf("key[%d] = %q, want %q", i, gotKey, want.key)
					}
					if gotRef != want.ref {
						t.Fatalf("ref[%d] = %+v, want %+v", i, gotRef, want.ref)
					}
					gotRef2, err := n.GetInternalChildRef(uint16(i))
					if err != nil || gotRef2 != want.ref {
						t.Fatalf("GetInternalChildRef(%d) = %+v, %v; want %+v", i, gotRef2, err, want.ref)
					}
				}

				// Verify WalkInternalChildren
				var walkedPages []uint64
				var walkedLogs []page.LeafLogPtr
				if err := n.WalkInternalChildren(&walkedPages, func(ptr page.LeafLogPtr) error {
					walkedLogs = append(walkedLogs, ptr)
					return nil
				}); err != nil {
					t.Fatalf("WalkInternalChildren: %v", err)
				}
				if leafLog {
					if len(walkedLogs) != len(items) {
						t.Fatalf("walkedLogs=%d want %d", len(walkedLogs), len(items))
					}
					for i, w := range items {
						if walkedLogs[i] != w.ref.Log {
							t.Fatalf("walkedLogs[%d]=%+v want %+v", i, walkedLogs[i], w.ref.Log)
						}
					}
				} else {
					if len(walkedPages) != len(items) {
						t.Fatalf("walkedPages=%d want %d", len(walkedPages), len(items))
					}
					for i, w := range items {
						if walkedPages[i] != w.ref.Page {
							t.Fatalf("walkedPages[%d]=%d want %d", i, walkedPages[i], w.ref.Page)
						}
					}
				}

				// Verify SearchInternal and SearchInternalChildRef on exact keys, between keys, and after last key
				for i, want := range items {
					idx, found := n.SearchInternal(want.key)
					if !found || int(idx) != i {
						t.Fatalf("SearchInternal(exact %d) = (%d, %v), want (%d, true)", i, idx, found, i)
					}
					ref, found2, err := n.SearchInternalChildRef(want.key)
					if err != nil || !found2 || ref != want.ref {
						t.Fatalf("SearchInternalChildRef(exact %d) = (%+v, %v, %v), want (%+v, true, nil)", i, ref, found2, err, want.ref)
					}
					// Slightly greater key should still route to i
					probe := append(append([]byte(nil), want.key...), byte(0))
					if i+1 < len(items) && bytes.Compare(probe, items[i+1].key) < 0 {
						idx, found = n.SearchInternal(probe)
						if !found || int(idx) != i {
							t.Fatalf("SearchInternal(between %d) = (%d, %v), want (%d, true)", i, idx, found, i)
						}
					}
				}
				// Key greater than all entries
				idx, found := n.SearchInternal([]byte("zzzzzzzz"))
				if !found || int(idx) != len(items)-1 {
					t.Fatalf("SearchInternal(max) = (%d, %v), want (%d, true)", idx, found, len(items)-1)
				}

				// Verify Split
				rightBuf := make([]byte, page.PageSize)
				rightNode := NewNode(rightBuf)
				rightNode.SetPageID(43)
				pivot, err := n.Split(rightNode)
				if err != nil {
					t.Fatalf("Split: %v", err)
				}
				if int(n.Count())+int(rightNode.Count()) != len(items) {
					t.Fatalf("split counts %d + %d != %d", n.Count(), rightNode.Count(), len(items))
				}
				r0, _, err := rightNode.GetInternalEntryRefView(0)
				if err != nil || !bytes.Equal(pivot, r0) {
					t.Fatalf("split pivot=%q right[0]=%q err=%v", pivot, r0, err)
				}
			})
		}
	}
}

func TestInternalPrefixLiveBytesAndFreeSpace(t *testing.T) {
	for _, leafLog := range []bool{false, true} {
		for _, compact := range []bool{false, true} {
			name := fmt.Sprintf("leafLog=%t_compact=%t", leafLog, compact)
			t.Run(name, func(t *testing.T) {
				buf := make([]byte, page.PageSize)
				b := NewBuilderWithOptions(buf, page.PageTypeInternal, BuilderOptions{
					InternalPrefixCompression: true,
					InternalCompactChildRefs:  compact,
				})
				b.SetPageID(10)
				ref := page.PageChildRef(100)
				if leafLog {
					ref = page.LeafLogChildRef(page.LogRecordRef{
						FileID:           7,
						Offset:           4096,
						RecordLengthHint: 1200,
						SubIndex:         0,
					})
				}
				if err := b.AddInternalChildRef([]byte("only-key"), ref); err != nil {
					t.Fatalf("AddInternalChildRef: %v", err)
				}
				builderFree := b.heapStart - b.dirEnd
				n := b.Finish()
				if !n.InternalPrefixCompressedEnabled() {
					t.Fatalf("expected prefix compression enabled")
				}
				gotFree := n.FreeSpace()
				if gotFree != builderFree || gotFree < 4000 {
					t.Fatalf("FreeSpace()=%d want %d (>4000)", gotFree, builderFree)
				}
			})
		}
	}
}

func TestInternalPrefixRepeatedFinishPreservesFlags(t *testing.T) {
	buf := make([]byte, page.PageSize)
	b := NewBuilderWithOptions(buf, page.PageTypeInternal, BuilderOptions{
		InternalPrefixCompression: true,
		InternalCompactChildRefs:  true,
	})
	b.SetPageID(10)
	for i := 0; i < 20; i++ {
		k := []byte(fmt.Sprintf("pkg/sub/key_%04d", i))
		if err := b.AddInternalChildRef(k, page.PageChildRef(uint64(1000+i))); err != nil {
			t.Fatalf("add %d: %v", i, err)
		}
	}
	n1 := b.Finish()
	if !n1.InternalPrefixCompressedEnabled() || !n1.InternalCompactChildRefsEnabled() {
		t.Fatalf("first Finish: prefix=%t compact=%t, want true/true",
			n1.InternalPrefixCompressedEnabled(), n1.InternalCompactChildRefsEnabled())
	}
	// Simulate BuildWithScan calling Finish a second time (with updated page ID).
	b.SetPageID(20)
	n2 := b.Finish()
	if !n2.InternalPrefixCompressedEnabled() || !n2.InternalCompactChildRefsEnabled() {
		t.Fatalf("second Finish: prefix=%t compact=%t, want true/true",
			n2.InternalPrefixCompressedEnabled(), n2.InternalCompactChildRefsEnabled())
	}
	if !n2.VerifyChecksum() {
		t.Fatalf("second Finish checksum mismatch")
	}
	if n2.PageID() != 20 || n2.Count() != 20 {
		t.Fatalf("second Finish pageID=%d count=%d, want 20/20", n2.PageID(), n2.Count())
	}
	for i := 0; i < 20; i++ {
		wantK := []byte(fmt.Sprintf("pkg/sub/key_%04d", i))
		k, ref, err := n2.GetInternalEntryRefView(uint16(i))
		if err != nil || !bytes.Equal(k, wantK) || ref != page.PageChildRef(uint64(1000+i)) {
			t.Fatalf("entry %d after second Finish: k=%q ref=%+v err=%v", i, k, ref, err)
		}
	}
}

func TestAddInternalLeafLogChildFromNodePrefixToPlain(t *testing.T) {
	srcBuf := make([]byte, page.PageSize)
	sb := NewBuilderWithOptions(srcBuf, page.PageTypeInternal, BuilderOptions{
		InternalPrefixCompression: true,
		InternalCompactChildRefs:  true,
	})
	sb.SetPageID(1)
	type item struct {
		key []byte
		ref page.ChildRef
	}
	var items []item
	for i := 0; i < 24; i++ {
		k := []byte(fmt.Sprintf("alpha/beta/key_%03d", i))
		r := page.LeafLogChildRef(page.LogRecordRef{
			FileID:           uint32(3 + i%2),
			Offset:           uint64(i * 512),
			RecordLengthHint: 400,
			SubIndex:         uint16(i % 4),
		})
		items = append(items, item{key: k, ref: r})
		if err := sb.AddInternalChildRef(k, r); err != nil {
			t.Fatalf("src add %d: %v", i, err)
		}
	}
	src := sb.Finish()

	// Copy from prefix-compressed source into a PLAIN destination builder.
	dstBuf := make([]byte, page.PageSize)
	db := NewBuilderWithOptions(dstBuf, page.PageTypeInternal, BuilderOptions{
		InternalPrefixCompression: false,
		InternalCompactChildRefs:  false,
	})
	db.SetPageID(2)
	for i := uint16(0); i < src.Count(); i++ {
		if err := db.AddInternalLeafLogChildFromNode(src, i); err != nil {
			t.Fatalf("AddInternalLeafLogChildFromNode(%d): %v", i, err)
		}
	}
	dst := db.Finish()
	if dst.InternalPrefixCompressedEnabled() {
		t.Fatalf("expected plain destination node")
	}
	if dst.Count() != src.Count() {
		t.Fatalf("dst.Count()=%d want %d", dst.Count(), src.Count())
	}
	for i, want := range items {
		k, ref, err := dst.GetInternalEntryRefView(uint16(i))
		if err != nil || !bytes.Equal(k, want.key) || ref != want.ref {
			t.Fatalf("dst[%d] = (%q, %+v, %v), want (%q, %+v, nil)", i, k, ref, err, want.key, want.ref)
		}
	}
}

func TestInternalPrefixFourthEntryReserves32ByteHeadroom(t *testing.T) {
	for _, leafLog := range []bool{false, true} {
		name := fmt.Sprintf("leafLog=%t", leafLog)
		t.Run(name, func(t *testing.T) {
			buf := make([]byte, page.PageSize)
			b := NewBuilderWithOptions(buf, page.PageTypeInternal, BuilderOptions{
				InternalPrefixCompression: true,
				InternalCompactChildRefs:  true,
			})
			b.SetPageID(1)
			makeRef := func(i int) page.ChildRef {
				if leafLog {
					return page.LeafLogChildRef(page.LogRecordRef{
						FileID:           1,
						Offset:           uint64((i + 1) * 64),
						RecordLengthHint: 64,
					})
				}
				return page.PageChildRef(uint64(100 + i))
			}
			// Fill 3 entries consuming most of the page.
			for i := 0; i < 3; i++ {
				k := make([]byte, 1200)
				k[0] = byte('a' + i)
				if err := b.AddInternalChildRef(k, makeRef(i)); err != nil {
					t.Fatalf("add %d: %v", i, err)
				}
			}
			// Compute remaining bytes before adding the 4th entry.
			freeBefore := b.heapStart - b.dirEnd
			// Craft a 4th key that would fit without the 32-byte headroom
			// (leaving e.g. 16 bytes free) but must be rejected once headroom=32 applies.
			k4Len := freeBefore - 24
			if k4Len <= 0 {
				t.Fatalf("unexpected freeBefore=%d", freeBefore)
			}
			k4 := make([]byte, k4Len)
			k4[0] = 'd'
			err := b.AddInternalChildRef(k4, makeRef(3))
			if !errors.Is(err, ErrNodeFull) {
				t.Fatalf("4th entry with <32B headroom: got err=%v, want ErrNodeFull (freeBefore=%d)", err, freeBefore)
			}
			if b.Count() != 3 {
				t.Fatalf("rejected 4th entry mutated count to %d", b.Count())
			}
			// A slightly smaller 4th entry leaving >=32B free must succeed.
			k4Small := make([]byte, freeBefore-48)
			k4Small[0] = 'd'
			if err := b.AddInternalChildRef(k4Small, makeRef(3)); err != nil {
				t.Fatalf("4th entry with >=32B headroom failed: %v", err)
			}
			n := b.Finish()
			if n.FreeSpace() < 32 {
				t.Fatalf("4-entry page FreeSpace()=%d, want >= 32", n.FreeSpace())
			}
		})
	}
}

func TestInternalPrefixFixedKeyScratchLimit(t *testing.T) {
	buf := make([]byte, page.PageSize)
	b := NewBuilderWithOptions(buf, page.PageTypeInternal, BuilderOptions{
		InternalPrefixCompression: true,
		InternalCompactChildRefs:  true,
	})
	b.SetPageID(1)
	if err := b.AddInternalChildRef([]byte("ab"), page.PageChildRef(10)); err != nil {
		t.Fatalf("add: %v", err)
	}
	n := b.Finish()
	scratch := make([]byte, 1)
	n.SetFixedKeyScratch(scratch)
	if _, _, err := n.GetInternalEntryRefView(0); !errors.Is(err, ErrCorruptedNode) {
		t.Fatalf("expected ErrCorruptedNode with 1-byte fixed scratch for 2-byte key, got %v", err)
	}
}

func TestInternalPrefixCorruptVarintLengthOverflow(t *testing.T) {
	buf := make([]byte, page.PageSize)
	b := NewBuilderWithOptions(buf, page.PageTypeInternal, BuilderOptions{
		InternalPrefixCompression: true,
		InternalCompactChildRefs:  true,
	})
	b.SetPageID(1)
	if err := b.AddInternalChildRef([]byte("key0"), page.PageChildRef(10)); err != nil {
		t.Fatalf("add 0: %v", err)
	}
	if err := b.AddInternalChildRef([]byte("key1"), page.PageChildRef(11)); err != nil {
		t.Fatalf("add 1: %v", err)
	}
	n := b.Finish()

	// Overwrite restart entry 0's keyLen varint with uint64 max (10 bytes, >= 1<<63).
	streamStart := NodeHeaderSize + DirectoryEntrySize
	var maxVarint [binary.MaxVarintLen64]byte
	vn := binary.PutUvarint(maxVarint[:], ^uint64(0))
	// Ensure streamEnd covers the overwritten varint.
	tailPos := len(buf) - internalPrefixFooterTailSize
	putUint16At(buf, tailPos, uint16(streamStart+vn+8))
	copy(buf[streamStart:], maxVarint[:vn])

	if _, _, err := n.SearchInternalChildRef([]byte("key0")); !errors.Is(err, ErrCorruptedNode) {
		t.Fatalf("SearchInternalChildRef overflow: got %v, want ErrCorruptedNode", err)
	}
	if _, err := n.GetInternalChildRef(0); !errors.Is(err, ErrCorruptedNode) {
		t.Fatalf("GetInternalChildRef overflow: got %v, want ErrCorruptedNode", err)
	}
	if _, _, err := n.GetInternalEntryRefView(0); !errors.Is(err, ErrCorruptedNode) {
		t.Fatalf("GetInternalEntryRefView overflow: got %v, want ErrCorruptedNode", err)
	}
	var stack []uint64
	if err := n.WalkInternalChildren(&stack, nil); !errors.Is(err, ErrCorruptedNode) {
		t.Fatalf("WalkInternalChildren overflow: got %v, want ErrCorruptedNode", err)
	}
	if err := n.ForEachInternalChildID(func(uint64) error { return nil }); !errors.Is(err, ErrCorruptedNode) {
		t.Fatalf("ForEachInternalChildID overflow: got %v, want ErrCorruptedNode", err)
	}
}

func TestInternalChildCursor_MatchesGetInternalChildRef(t *testing.T) {
	for _, leafLog := range []bool{false, true} {
		t.Run(fmt.Sprintf("leafLog=%t", leafLog), func(t *testing.T) {
			buf := make([]byte, page.PageSize)
			b := NewBuilderWithOptions(buf, page.PageTypeInternal, BuilderOptions{
				InternalPrefixCompression: true,
				InternalCompactChildRefs:  true,
			})
			const pageID = uint64(42)
			b.SetPageID(pageID)
			const count = 40 // spans multiple 16-entry restart blocks
			for i := 0; i < count; i++ {
				k := []byte(fmt.Sprintf("shared/prefix/key-%04d", i))
				var ref page.ChildRef
				if leafLog {
					ref = page.LeafLogChildRef(page.LogRecordRef{
						FileID:           uint32(1 + (i % 3)),
						Offset:           uint64((i + 1) * 4096),
						RecordLengthHint: 4096,
					})
				} else {
					ref = page.PageChildRef(uint64(1000 + i*3))
				}
				if err := b.AddInternalChildRef(k, ref); err != nil {
					t.Fatalf("AddInternalChildRef(%d): %v", i, err)
				}
			}
			n := b.Finish()

			var cur InternalChildCursor
			// Sequential forward walk across restart boundaries.
			for i := 0; i < count; i++ {
				want, err := n.GetInternalChildRef(uint16(i))
				if err != nil {
					t.Fatalf("GetInternalChildRef(%d): %v", i, err)
				}
				got, err := cur.ChildRef(n, pageID, uint16(i))
				if err != nil {
					t.Fatalf("ChildRef(%d): %v", i, err)
				}
				if got != want {
					t.Fatalf("sequential ChildRef(%d) = %+v, want %+v", i, got, want)
				}
			}
			// Non-sequential jump + resume forward.
			for _, i := range []int{7, 8, 9, 31, 32, 33, 0, 1} {
				want, err := n.GetInternalChildRef(uint16(i))
				if err != nil {
					t.Fatalf("GetInternalChildRef(%d): %v", i, err)
				}
				got, err := cur.ChildRef(n, pageID, uint16(i))
				if err != nil {
					t.Fatalf("ChildRef(%d): %v", i, err)
				}
				if got != want {
					t.Fatalf("jump ChildRef(%d) = %+v, want %+v", i, got, want)
				}
			}
		})
	}
}

func TestBuilderInternalPrefixPoolsScratchAndClearsKeyAliases(t *testing.T) {
	opts := BuilderOptions{
		InternalPrefixCompression: true,
		InternalBaseDelta:         true, // Must NOT borrow internalBaseEntriesPool when prefix compression is enabled.
		InternalCompactChildRefs:  true,
	}

	buf1 := make([]byte, page.PageSize)
	b := NewBuilderWithOptions(buf1, page.PageTypeInternal, opts)
	defer b.ReleaseScratch()
	b.SetPageID(101)

	if b.internalBaseEntriesH != nil || b.internalBaseEntries != nil {
		t.Fatalf("InternalPrefixCompression builder erroneously borrowed internalBaseEntriesPool (h=%p cap=%d)", b.internalBaseEntriesH, cap(b.internalBaseEntries))
	}
	if cap(b.internalPrefixEntries) == 0 {
		t.Fatalf("expected internalPrefixEntries to be pre-borrowed from pool, got cap=0")
	}
	if cap(b.internalPrefixFiles) == 0 {
		t.Fatalf("expected internalPrefixFiles to be pre-borrowed from pool, got cap=0")
	}

	const count = 64
	keys1 := make([][]byte, count)
	for i := 0; i < count; i++ {
		k := []byte(fmt.Sprintf("tenant-a/users/profile-%06d", i))
		keys1[i] = k
		ref := page.LeafLogChildRef(page.LogRecordRef{
			FileID:           uint32(10 + (i / 16)),
			Offset:           uint64((i + 1) * 4096),
			RecordLengthHint: 4096,
		})
		if err := b.AddInternalChildRef(k, ref); err != nil {
			t.Fatalf("build 1 AddInternalChildRef(%d): %v", i, err)
		}
	}

	capturedEntries := b.internalPrefixEntries[:len(b.internalPrefixEntries)]
	entriesPtr1 := unsafe.SliceData(b.internalPrefixEntries)
	filesPtr1 := unsafe.SliceData(b.internalPrefixFiles)

	n1 := b.Finish()

	for i, e := range capturedEntries {
		if e.key != nil || e.ref != (page.ChildRef{}) {
			t.Fatalf("Finish() did not clear internalPrefixEntries[%d] (arena alias leak): %+v", i, e)
		}
	}
	if b.internalPrefixEntries != nil || b.internalPrefixFiles != nil || b.internalBaseArena != nil {
		t.Fatalf("Finish() left scratch slices attached: entries=%v files=%v arena=%v",
			b.internalPrefixEntries != nil, b.internalPrefixFiles != nil, b.internalBaseArena != nil)
	}

	// Build subsequent pages on the same builder with completely different keys;
	// backing slices must be reused from the pool (retry across a few cycles
	// because Go's -race detector intentionally drops ~25% of sync.Pool.Put calls)
	// and neither page may alias the other.
	buf2 := make([]byte, page.PageSize)
	keys2 := make([][]byte, count)
	var n2 *Node
	reusedEntries := false
	reusedFiles := false
	prevEntriesPtr := entriesPtr1
	prevFilesPtr := filesPtr1
	for attempt := 0; attempt < 16; attempt++ {
		b.ResetWithOptions(buf2, page.PageTypeInternal, opts)
		b.SetPageID(uint64(102 + attempt))

		if b.internalBaseEntriesH != nil || b.internalBaseEntries != nil {
			t.Fatalf("reset InternalPrefixCompression builder erroneously borrowed internalBaseEntriesPool")
		}
		if cap(b.internalPrefixEntries) == 0 || cap(b.internalPrefixFiles) == 0 {
			t.Fatalf("expected pooled internalPrefixEntries/Files on reset, got caps=%d/%d",
				cap(b.internalPrefixEntries), cap(b.internalPrefixFiles))
		}
		curEntriesPtr := unsafe.SliceData(b.internalPrefixEntries[:1])
		curFilesPtr := unsafe.SliceData(b.internalPrefixFiles[:1])
		if curEntriesPtr == prevEntriesPtr {
			reusedEntries = true
		}
		if curFilesPtr == prevFilesPtr {
			reusedFiles = true
		}

		for i := 0; i < count; i++ {
			k := []byte(fmt.Sprintf("tenant-z/orders/invoice-%02d-%06d", attempt, i))
			keys2[i] = k
			ref := page.LeafLogChildRef(page.LogRecordRef{
				FileID:           uint32(50 + (i / 16)),
				Offset:           uint64((i + 1) * 8192),
				RecordLengthHint: 2048,
			})
			if err := b.AddInternalChildRef(k, ref); err != nil {
				t.Fatalf("build 2 attempt %d AddInternalChildRef(%d): %v", attempt, i, err)
			}
		}
		prevEntriesPtr = unsafe.SliceData(b.internalPrefixEntries)
		prevFilesPtr = unsafe.SliceData(b.internalPrefixFiles)
		n2 = b.Finish()
		if reusedEntries && reusedFiles {
			break
		}
	}
	if !reusedEntries {
		t.Fatalf("expected internalPrefixEntries backing slice to be reused across ResetWithOptions")
	}
	if !reusedFiles {
		t.Fatalf("expected internalPrefixFiles backing slice to be reused across ResetWithOptions")
	}

	for i := 0; i < count; i++ {
		got1, _, err := n1.GetInternalEntryRefView(uint16(i))
		if err != nil {
			t.Fatalf("n1.GetInternalEntryRefView(%d): %v", i, err)
		}
		if !bytes.Equal(got1, keys1[i]) {
			t.Fatalf("n1 key[%d] = %q want %q", i, got1, keys1[i])
		}
		got2, _, err := n2.GetInternalEntryRefView(uint16(i))
		if err != nil {
			t.Fatalf("n2.GetInternalEntryRefView(%d): %v", i, err)
		}
		if !bytes.Equal(got2, keys2[i]) {
			t.Fatalf("n2 key[%d] = %q want %q", i, got2, keys2[i])
		}
	}
}

func TestBuilderInternalPrefixConcurrentResetAndFinish(t *testing.T) {
	const (
		goroutines = 8
		iters      = 32
	)
	var wg sync.WaitGroup
	wg.Add(goroutines)
	for g := 0; g < goroutines; g++ {
		go func(id int) {
			defer wg.Done()
			buf := make([]byte, page.PageSize)
			var b Builder
			defer b.ReleaseScratch()
			for iter := 0; iter < iters; iter++ {
				if (id+iter)%3 == 0 {
					// Mix in InternalBaseDelta-only builds to test pool separation.
					b.ResetWithOptions(buf, page.PageTypeInternal, BuilderOptions{
						InternalBaseDelta: true,
					})
					b.SetPageID(uint64(id*1000 + iter))
					for i := 0; i < 32; i++ {
						k := []byte(fmt.Sprintf("bd-%02d-%03d-%04d", id, iter, i))
						if err := b.AddInternalChildRef(k, page.PageChildRef(uint64(100+i))); err != nil {
							t.Errorf("baseDelta AddInternalChildRef: %v", err)
							return
						}
					}
					n := b.Finish()
					if n.Count() != 32 {
						t.Errorf("baseDelta count=%d want 32", n.Count())
						return
					}
					continue
				}

				b.ResetWithOptions(buf, page.PageTypeInternal, BuilderOptions{
					InternalPrefixCompression: true,
					InternalBaseDelta:         true,
					InternalCompactChildRefs:  iter%2 == 0,
				})
				b.SetPageID(uint64(id*1000 + iter))
				for i := 0; i < 48; i++ {
					k := []byte(fmt.Sprintf("pfx-%02d-%03d/item-%04d", id, iter, i))
					ref := page.LeafLogChildRef(page.LogRecordRef{
						FileID:           uint32(1 + (i % 4)),
						Offset:           uint64((i + 1) * 4096),
						RecordLengthHint: 4096,
					})
					if err := b.AddInternalChildRef(k, ref); err != nil {
						t.Errorf("prefix AddInternalChildRef: %v", err)
						return
					}
				}
				n := b.Finish()
				if n.Count() != 48 {
					t.Errorf("prefix count=%d want 48", n.Count())
					return
				}
				got, _, err := n.GetInternalEntryRefView(47)
				want := fmt.Sprintf("pfx-%02d-%03d/item-%04d", id, iter, 47)
				if err != nil || string(got) != want {
					t.Errorf("prefix key[47]=%q err=%v want %q", got, err, want)
					return
				}
			}
		}(g)
	}
	wg.Wait()
}

func TestBuilderInternalPrefixScratchBoundsOversizedCapacity(t *testing.T) {
	// Entries capacity cap
	for _, capacity := range []int{internalPrefixEntriesPoolMaxCap, internalPrefixEntriesPoolMaxCap + 1} {
		h := &internalPrefixEntriesHandle{}
		entries := make([]internalPrefixEntry, 1, capacity)
		entries[0] = internalPrefixEntry{key: []byte("alias-key"), ref: page.PageChildRef(7)}
		b := &Builder{
			internalPrefixEntriesH: h,
			internalPrefixEntries:  entries,
		}
		b.releaseInternalPrefixScratch()

		if capacity > internalPrefixEntriesPoolMaxCap {
			if h.entries != nil {
				t.Fatalf("oversized internalPrefixEntries cap=%d remained reachable from pooled handle", cap(h.entries))
			}
		} else {
			if cap(h.entries) != capacity || len(h.entries) != 0 {
				t.Fatalf("eligible internalPrefixEntries len=%d cap=%d want len=0 cap=%d", len(h.entries), cap(h.entries), capacity)
			}
			if entries[0].key != nil || entries[0].ref != (page.ChildRef{}) {
				t.Fatalf("eligible internalPrefixEntries[0] not cleared before pooling: %+v", entries[0])
			}
		}
	}

	// Files capacity cap
	for _, capacity := range []int{internalPrefixFilesPoolMaxCap, internalPrefixFilesPoolMaxCap + 1} {
		h := &internalPrefixFilesHandle{}
		files := make([]uint32, 1, capacity)
		files[0] = 42
		b := &Builder{
			internalPrefixFilesH: h,
			internalPrefixFiles:  files,
		}
		b.releaseInternalPrefixScratch()

		if capacity > internalPrefixFilesPoolMaxCap {
			if h.files != nil {
				t.Fatalf("oversized internalPrefixFiles cap=%d remained reachable from pooled handle", cap(h.files))
			}
		} else {
			if cap(h.files) != capacity || len(h.files) != 0 {
				t.Fatalf("eligible internalPrefixFiles len=%d cap=%d want len=0 cap=%d", len(h.files), cap(h.files), capacity)
			}
			if files[0] != 0 {
				t.Fatalf("eligible internalPrefixFiles[0] not cleared before pooling: %d", files[0])
			}
		}
	}
}

func TestBuilderInternalBaseDeltaOnlyBorrowsBaseEntries(t *testing.T) {
	buf := make([]byte, page.PageSize)
	b := NewBuilderWithOptions(buf, page.PageTypeInternal, BuilderOptions{
		InternalBaseDelta: true,
	})
	defer b.ReleaseScratch()

	if b.internalBaseEntriesH == nil || cap(b.internalBaseEntries) == 0 {
		t.Fatalf("expected InternalBaseDelta builder to borrow internalBaseEntriesPool")
	}
	if b.internalPrefixEntriesH != nil || b.internalPrefixEntries != nil {
		t.Fatalf("InternalBaseDelta builder erroneously borrowed internalPrefixEntriesPool")
	}
	if b.internalPrefixFilesH != nil || b.internalPrefixFiles != nil {
		t.Fatalf("InternalBaseDelta builder erroneously borrowed internalPrefixFilesPool")
	}
}

func TestForEachInternalEntryRef_MatchesGetInternalEntryRefView(t *testing.T) {
	for _, leafRefs := range []bool{false, true} {
		name := "page_refs"
		if leafRefs {
			name = "leaf_log_refs"
		}
		t.Run(name, func(t *testing.T) {
			buf := make([]byte, page.PageSize)
			b := NewBuilderWithOptions(buf, page.PageTypeInternal, BuilderOptions{
				InternalPrefixCompression: true,
				InternalCompactChildRefs:  true,
			})
			defer b.ReleaseScratch()
			b.SetPageID(11)
			const nEntries = 48 // crosses multiple 16-entry restart intervals
			for i := 0; i < nEntries; i++ {
				key := []byte(fmt.Sprintf("tenant/prefix/%04d/suffix", i))
				var ref page.ChildRef
				if leafRefs {
					ref = page.LeafLogChildRef(page.LeafLogPtr{
						FileID:           uint32(10 + i/10),
						Offset:           uint64(64 + i*128),
						RecordLengthHint: 128,
					})
				} else {
					ref = page.PageChildRef(uint64(1000 + i*3))
				}
				if err := b.AddInternalChildRef(key, ref); err != nil {
					t.Fatalf("AddInternalChildRef %d: %v", i, err)
				}
			}
			n := b.Finish()
			var gotKeys [][]byte
			var gotRefs []page.ChildRef
			if err := n.ForEachInternalEntryRef(func(k []byte, ref page.ChildRef) error {
				gotKeys = append(gotKeys, append([]byte(nil), k...))
				gotRefs = append(gotRefs, ref)
				return nil
			}); err != nil {
				t.Fatalf("ForEachInternalEntryRef: %v", err)
			}
			if len(gotKeys) != nEntries {
				t.Fatalf("visited %d entries, want %d", len(gotKeys), nEntries)
			}
			for i := 0; i < nEntries; i++ {
				wantKey, wantRef, err := n.GetInternalEntryRefView(uint16(i))
				if err != nil {
					t.Fatalf("GetInternalEntryRefView(%d): %v", i, err)
				}
				if !bytes.Equal(gotKeys[i], wantKey) || gotRefs[i] != wantRef {
					t.Fatalf("entry %d mismatch: got (%q, %+v) want (%q, %+v)", i, gotKeys[i], gotRefs[i], wantKey, wantRef)
				}
			}
		})
	}
}

func TestForEachInternalEntryRef_IsolatedFromSameNodeReadsInCallback(t *testing.T) {
	cases := []struct {
		name string
		opts BuilderOptions
	}{
		{
			name: "prefix_compressed",
			opts: BuilderOptions{
				InternalPrefixCompression: true,
				InternalCompactChildRefs:  true,
			},
		},
		{
			name: "base_delta",
			opts: BuilderOptions{
				InternalBaseDelta: true,
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			buf := make([]byte, page.PageSize)
			b := NewBuilderWithOptions(buf, page.PageTypeInternal, tc.opts)
			defer b.ReleaseScratch()
			b.SetPageID(19)
			const nEntries = 40
			wantKeys := make([][]byte, nEntries)
			for i := 0; i < nEntries; i++ {
				k := []byte(fmt.Sprintf("tenant/shared-prefix/%04d/val", i))
				wantKeys[i] = k
				if err := b.AddInternalChildRef(k, page.PageChildRef(uint64(2000+i*2))); err != nil {
					t.Fatalf("AddInternalChildRef %d: %v", i, err)
				}
			}
			n := b.Finish()
			// Attach reusable fixed scratch to verify same-node reads inside fn
			// cannot corrupt the callback key or subsequent prefix reconstruction.
			scratch := make([]byte, 0, 128)
			n.SetFixedKeyScratch(scratch)
			idx := 0
			if err := n.ForEachInternalEntryRef(func(k []byte, ref page.ChildRef) error {
				otherIdx := uint16((idx + 17) % nEntries)
				otherKey, _, err := n.GetInternalEntryRefView(otherIdx)
				if err != nil {
					return fmt.Errorf("nested GetInternalEntryRefView(%d): %w", otherIdx, err)
				}
				if !bytes.Equal(otherKey, wantKeys[otherIdx]) {
					return fmt.Errorf("nested read %d mismatch: got %q want %q", otherIdx, otherKey, wantKeys[otherIdx])
				}
				if !bytes.Equal(k, wantKeys[idx]) {
					return fmt.Errorf("callback key %d corrupted after same-node read: got %q want %q", idx, k, wantKeys[idx])
				}
				if ref != page.PageChildRef(uint64(2000+idx*2)) {
					return fmt.Errorf("callback ref %d mismatch: got %+v", idx, ref)
				}
				idx++
				return nil
			}); err != nil {
				t.Fatalf("ForEachInternalEntryRef: %v", err)
			}
			if idx != nEntries {
				t.Fatalf("visited %d entries, want %d", idx, nEntries)
			}
		})
	}
}

type e1InternalFixtureEntry struct {
	key []byte
	ref page.ChildRef
}

func e1BaselineReadUvarintFast(data []byte, pos, limit int) (uint64, int, bool) {
	if pos >= limit {
		return 0, pos, false
	}
	b := data[pos]
	if b < 0x80 {
		return uint64(b), pos + 1, true
	}
	v, n := binary.Uvarint(data[pos:limit])
	if n <= 0 {
		return 0, pos, false
	}
	return v, pos + n, true
}

// e1BaselineWalkInternalPrefixLeafLogPtrs preserves the pre-E1 per-entry
// decodeInternalPrefixChild + per-entry callback walk for characterization
// parity and before/after benchmark comparison.
func e1BaselineWalkInternalPrefixLeafLogPtrs(n *Node, visit func(page.LeafLogPtr) error) error {
	m, err := n.parseInternalPrefixMeta()
	if err != nil {
		return err
	}
	if m.count == 0 {
		return nil
	}
	data := n.data
	limit := m.streamEnd
	pos := m.streamStart
	var st internalPrefixChildDecodeState
	for i := 0; i < m.count; i++ {
		isRestart := i%internalPrefixRestartInterval == 0
		if !isRestart {
			_, npos, ok := e1BaselineReadUvarintFast(data, pos, limit)
			if !ok {
				return ErrCorruptedNode
			}
			pos = npos
		}
		sufV, npos, ok := e1BaselineReadUvarintFast(data, pos, limit)
		if !ok || sufV > uint64(limit-npos) {
			return ErrCorruptedNode
		}
		pos = npos + int(sufV)
		ref, np, derr := e1BaselineDecodeInternalPrefixChild(data, pos, limit, isRestart, &m, &st)
		if derr != nil {
			return derr
		}
		pos = np
		if m.leafLogRefs && visit != nil {
			if err := visit(ref.Log); err != nil {
				return err
			}
		}
	}
	return nil
}

func e1BaselineAdvanceInternalPrefixChild(
	data []byte,
	pos int,
	limit int,
	isRestart bool,
	m *internalPrefixMeta,
	st *internalPrefixChildDecodeState,
) (int, error) {
	if m.leafLogRefs {
		if !m.compactChildRefs {
			if pos+page.LogRecordRefSize > limit {
				return 0, ErrCorruptedNode
			}
			st.rawPos = pos
			return pos + page.LogRecordRefSize, nil
		}
		if pos >= limit {
			return 0, ErrCorruptedNode
		}
		if isRestart {
			st.prevOffset = 0
			st.prevLenFlags = 0
			st.prevLen24 = 0
		}
		tag := data[pos]
		pos++
		var fileIdx int
		var subIdx uint16
		lenFlags := st.prevLenFlags
		len24 := st.prevLen24
		if tag < 0x0F {
			fileIdx = int(tag)
			if fileIdx >= m.numFiles {
				return 0, ErrCorruptedNode
			}
		} else {
			fileIdx = int(tag & 0x0F)
			if fileIdx == 0x0F {
				fv, npos, ok := e1BaselineReadUvarintFast(data, pos, limit)
				if !ok || fv > uint64(^uint(0)>>1) {
					return 0, ErrCorruptedNode
				}
				fileIdx = int(fv)
				pos = npos
			}
			if fileIdx < 0 || fileIdx >= m.numFiles {
				return 0, ErrCorruptedNode
			}
			if tag&0x10 != 0 {
				sv, npos, ok := e1BaselineReadUvarintFast(data, pos, limit)
				if !ok || sv > uint64(^uint16(0)) {
					return 0, ErrCorruptedNode
				}
				subIdx = uint16(sv)
				pos = npos
			}
			if tag&0x20 != 0 {
				if pos >= limit {
					return 0, ErrCorruptedNode
				}
				lenFlags = data[pos]
				pos++
			}
			if tag&0x40 != 0 {
				lv, npos, ok := e1BaselineReadUvarintFast(data, pos, limit)
				if !ok || lv > 0x00FFFFFF {
					return 0, ErrCorruptedNode
				}
				len24 = uint32(lv)
				pos = npos
			}
		}
		ov, npos, ok := e1BaselineReadUvarintFast(data, pos, limit)
		if !ok {
			return 0, ErrCorruptedNode
		}
		pos = npos
		var offset uint64
		if isRestart {
			offset = ov
		} else {
			offset = uint64(int64(st.prevOffset) + zigzagDecode64(ov))
		}
		st.prevOffset = offset
		st.prevLenFlags = lenFlags
		st.prevLen24 = len24
		st.fileIdx = fileIdx
		st.subIdx = subIdx
		return pos, nil
	}
	if !m.compactChildRefs {
		if pos+8 > limit {
			return 0, ErrCorruptedNode
		}
		st.rawPos = pos
		return pos + 8, nil
	}
	dv, npos, ok := e1BaselineReadUvarintFast(data, pos, limit)
	if !ok {
		return 0, ErrCorruptedNode
	}
	var childID uint64
	if isRestart {
		childID = m.baseChildID + dv
	} else {
		childID = uint64(int64(st.prevChildID) + zigzagDecode64(dv))
	}
	st.prevChildID = childID
	return npos, nil
}

func e1BaselineDecodeInternalPrefixChild(
	data []byte,
	pos int,
	limit int,
	isRestart bool,
	m *internalPrefixMeta,
	st *internalPrefixChildDecodeState,
) (page.ChildRef, int, error) {
	npos, err := e1BaselineAdvanceInternalPrefixChild(data, pos, limit, isRestart, m, st)
	if err != nil {
		return page.ChildRef{}, 0, err
	}
	return materializeInternalPrefixChild(data, m, st), npos, nil
}

func e1BuildInternalNode(
	tb testing.TB,
	pageSize int,
	opts BuilderOptions,
	entries []e1InternalFixtureEntry,
) (*Node, []e1InternalFixtureEntry) {
	tb.Helper()
	buf := make([]byte, pageSize)
	b := NewBuilderWithOptions(buf, page.PageTypeInternal, opts)
	defer b.ReleaseScratch()
	b.SetPageID(77)
	var added []e1InternalFixtureEntry
	for i, e := range entries {
		if err := b.AddInternalChildRef(e.key, e.ref); err != nil {
			if errors.Is(err, ErrNodeFull) {
				break
			}
			tb.Fatalf("AddInternalChildRef(%d): %v", i, err)
		}
		added = append(added, e)
	}
	return b.Finish(), added
}

func e1AssertInternalWalkParity(
	t *testing.T,
	n *Node,
	want []e1InternalFixtureEntry,
	leafLog bool,
	expectCompactHandled bool,
) {
	t.Helper()
	if int(n.Count()) != len(want) {
		t.Fatalf("Count()=%d want %d", n.Count(), len(want))
	}

	if !leafLog {
		wantPages := make([]uint64, len(want))
		for i, e := range want {
			ref, err := n.GetInternalChildRef(uint16(i))
			if err != nil {
				t.Fatalf("GetInternalChildRef(%d): %v", i, err)
			}
			if ref != e.ref {
				t.Fatalf("GetInternalChildRef(%d)=%+v want %+v", i, ref, e.ref)
			}
			wantPages[i] = e.ref.Page
		}

		seed := []uint64{900001, 900002}
		stack1 := append([]uint64(nil), seed...)
		leafCalled := false
		if err := n.WalkInternalChildren(&stack1, func(page.LeafLogPtr) error {
			leafCalled = true
			return nil
		}); err != nil {
			t.Fatalf("WalkInternalChildren: %v", err)
		}
		if leafCalled {
			t.Fatalf("WalkInternalChildren invoked leaf callback on !leafLogRefs node")
		}
		wantWithSeed := append(append([]uint64(nil), seed...), wantPages...)
		if !slices.Equal(stack1, wantWithSeed) {
			t.Fatalf("WalkInternalChildren pages=%v want %v", stack1, wantWithSeed)
		}

		stack2 := append([]uint64(nil), seed...)
		batchCalled := false
		if err := n.WalkInternalChildrenBatch(&stack2, func([]page.LeafLogPtr) error {
			batchCalled = true
			return nil
		}); err != nil {
			t.Fatalf("WalkInternalChildrenBatch: %v", err)
		}
		if batchCalled {
			t.Fatalf("WalkInternalChildrenBatch invoked leaf batch callback on !leafLogRefs node")
		}
		if !slices.Equal(stack2, wantWithSeed) {
			t.Fatalf("WalkInternalChildrenBatch pages=%v want %v", stack2, wantWithSeed)
		}

		if n.InternalPrefixCompressedEnabled() {
			stack3 := append([]uint64(nil), seed...)
			if err := n.walkInternalPrefixPageChildren(&stack3); err != nil {
				t.Fatalf("walkInternalPrefixPageChildren: %v", err)
			}
			if !slices.Equal(stack3, wantWithSeed) {
				t.Fatalf("walkInternalPrefixPageChildren pages=%v want %v", stack3, wantWithSeed)
			}
			if err := n.walkInternalPrefixLeafLogPtrsBatch(nil); !errors.Is(err, ErrInvalidType) {
				t.Fatalf("walkInternalPrefixLeafLogPtrsBatch on page node=%v want ErrInvalidType", err)
			}
		}

		handled, err := n.ForEachInternalCompactLeafLogFileID(func(uint32) error {
			t.Fatalf("ForEachInternalCompactLeafLogFileID invoked callback on !leafLogRefs node")
			return nil
		})
		if err != nil || handled {
			t.Fatalf("ForEachInternalCompactLeafLogFileID=(%v, %v) want (false, nil)", handled, err)
		}
		if err := n.ForEachInternalLeafLogFileID(func(uint32) error {
			t.Fatalf("ForEachInternalLeafLogFileID invoked callback on !leafLogRefs node")
			return nil
		}); err != nil {
			t.Fatalf("ForEachInternalLeafLogFileID=%v want nil", err)
		}
		return
	}

	wantPtrs := make([]page.LeafLogPtr, len(want))
	wantFileSet := make(map[uint32]struct{}, len(want))
	var wantDedupOrder []uint32
	for i, e := range want {
		ref, err := n.GetInternalChildRef(uint16(i))
		if err != nil {
			t.Fatalf("GetInternalChildRef(%d): %v", i, err)
		}
		if ref != e.ref {
			t.Fatalf("GetInternalChildRef(%d)=%+v want %+v", i, ref, e.ref)
		}
		wantPtrs[i] = e.ref.Log
		if _, ok := wantFileSet[e.ref.Log.FileID]; !ok {
			wantFileSet[e.ref.Log.FileID] = struct{}{}
			wantDedupOrder = append(wantDedupOrder, e.ref.Log.FileID)
		}
	}

	var gotWalk []page.LeafLogPtr
	var stack1 []uint64
	if err := n.WalkInternalChildren(&stack1, func(ptr page.LeafLogPtr) error {
		gotWalk = append(gotWalk, ptr)
		return nil
	}); err != nil {
		t.Fatalf("WalkInternalChildren: %v", err)
	}
	if len(stack1) != 0 {
		t.Fatalf("WalkInternalChildren appended page children %v on leafLogRefs node", stack1)
	}
	if !slices.Equal(gotWalk, wantPtrs) {
		t.Fatalf("WalkInternalChildren ptrs mismatch: got len=%d want len=%d", len(gotWalk), len(wantPtrs))
	}

	var gotBatch []page.LeafLogPtr
	var batchSizes []int
	var stack2 []uint64
	if err := n.WalkInternalChildrenBatch(&stack2, func(ptrs []page.LeafLogPtr) error {
		if len(ptrs) == 0 || len(ptrs) > 64 {
			return fmt.Errorf("unexpected batch size %d", len(ptrs))
		}
		batchSizes = append(batchSizes, len(ptrs))
		gotBatch = append(gotBatch, ptrs...)
		return nil
	}); err != nil {
		t.Fatalf("WalkInternalChildrenBatch: %v", err)
	}
	if len(stack2) != 0 {
		t.Fatalf("WalkInternalChildrenBatch appended page children %v on leafLogRefs node", stack2)
	}
	if !slices.Equal(gotBatch, wantPtrs) {
		for i := 0; i < min(len(gotBatch), len(wantPtrs)); i++ {
			if gotBatch[i] != wantPtrs[i] {
				t.Fatalf("WalkInternalChildrenBatch[%d]=%+v (noVPtr=%v sub=%d) want %+v (noVPtr=%v sub=%d)",
					i,
					gotBatch[i], gotBatch[i].HasKnownNoValuePtrs(), gotBatch[i].GroupedSubIndex(),
					wantPtrs[i], wantPtrs[i].HasKnownNoValuePtrs(), wantPtrs[i].GroupedSubIndex())
			}
		}
		t.Fatalf("WalkInternalChildrenBatch len=%d want %d", len(gotBatch), len(wantPtrs))
	}
	for i := 0; i+1 < len(batchSizes); i++ {
		if batchSizes[i] != 64 {
			t.Fatalf("non-final batch[%d] size=%d want 64 (all=%v)", i, batchSizes[i], batchSizes)
		}
	}

	// Nil callback still validates without error.
	if err := n.WalkInternalChildrenBatch(nil, nil); err != nil {
		t.Fatalf("WalkInternalChildrenBatch(nil, nil): %v", err)
	}

	if n.InternalPrefixCompressedEnabled() {
		var dummy []uint64
		if err := n.walkInternalPrefixPageChildren(&dummy); !errors.Is(err, ErrInvalidType) {
			t.Fatalf("walkInternalPrefixPageChildren on leafLog node=%v want ErrInvalidType", err)
		}
	}

	var compactFiles []uint32
	handled, err := n.ForEachInternalCompactLeafLogFileID(func(fid uint32) error {
		compactFiles = append(compactFiles, fid)
		return nil
	})
	if err != nil {
		t.Fatalf("ForEachInternalCompactLeafLogFileID: %v", err)
	}
	if handled != expectCompactHandled {
		t.Fatalf("ForEachInternalCompactLeafLogFileID handled=%v want %v", handled, expectCompactHandled)
	}
	if expectCompactHandled {
		if !slices.Equal(compactFiles, wantDedupOrder) {
			t.Fatalf("ForEachInternalCompactLeafLogFileID=%v want exact deduplicated footer %v", compactFiles, wantDedupOrder)
		}
	} else if len(compactFiles) != 0 {
		t.Fatalf("ForEachInternalCompactLeafLogFileID emitted %v when handled=false", compactFiles)
	}

	gotFileSet := make(map[uint32]struct{}, len(wantFileSet))
	if err := n.ForEachInternalLeafLogFileID(func(fid uint32) error {
		gotFileSet[fid] = struct{}{}
		return nil
	}); err != nil {
		t.Fatalf("ForEachInternalLeafLogFileID: %v", err)
	}
	if len(gotFileSet) != len(wantFileSet) {
		t.Fatalf("ForEachInternalLeafLogFileID set=%v want %v", gotFileSet, wantFileSet)
	}
	for fid := range wantFileSet {
		if _, ok := gotFileSet[fid]; !ok {
			t.Fatalf("ForEachInternalLeafLogFileID missing FileID %d (got=%v want=%v)", fid, gotFileSet, wantFileSet)
		}
	}
}

func TestInternalPrefixWalkBatchAndCompactFooterFileIDs_ExactParityAndCorruptionRejection(t *testing.T) {
	t.Run("page_children_encodings_and_long_varint_keys", func(t *testing.T) {
		configs := []struct {
			name string
			opts BuilderOptions
		}{
			{name: "prefix_compact", opts: BuilderOptions{InternalPrefixCompression: true, InternalCompactChildRefs: true}},
			{name: "prefix_plain_refs", opts: BuilderOptions{InternalPrefixCompression: true, InternalCompactChildRefs: false}},
			{name: "base_delta", opts: BuilderOptions{InternalBaseDelta: true}},
			{name: "plain_slotted", opts: BuilderOptions{}},
		}
		for _, cfg := range configs {
			for _, targetCount := range []int{1, 15, 16, 17, 64, 65, 140} {
				t.Run(fmt.Sprintf("%s/count=%d", cfg.name, targetCount), func(t *testing.T) {
					entries := make([]e1InternalFixtureEntry, 0, targetCount)
					for i := 0; i < targetCount; i++ {
						var k []byte
						switch {
						case i == 0:
							k = []byte{}
						case i == 3 || i == 16 || i == 18:
							// Exercise >128B shared prefix and >128B suffix varints on both
							// restart (i==16) and non-restart (i==3, 18) entries.
							longPrefix := strings.Repeat("p", 140)
							longSuffix := strings.Repeat("s", 135)
							k = []byte(fmt.Sprintf("a/%s/%04d/%s", longPrefix, i, longSuffix))
						default:
							k = []byte(fmt.Sprintf("m/tenant/collection/item_%05d", i))
						}
						pid := uint64(10000 + i*13)
						switch {
						case i == 5:
							pid = 120 // negative delta + minChild recompute
						case i == 17:
							pid = 40 // negative delta across restart
						case i%11 == 0:
							pid = uint64(200000 + i*1024) // >u16 delta for base-delta u32 & multi-byte varint
						}
						entries = append(entries, e1InternalFixtureEntry{
							key: k,
							ref: page.PageChildRef(pid),
						})
					}
					n, added := e1BuildInternalNode(t, page.PageSize, cfg.opts, entries)
					if len(added) == 0 {
						t.Fatalf("expected non-empty node")
					}
					e1AssertInternalWalkParity(t, n, added, false, false)
				})
			}
		}
	})

	t.Run("leaf_log_numFiles_1_to_32_and_mixed_flags", func(t *testing.T) {
		encodings := []struct {
			name          string
			opts          BuilderOptions
			expectCompact bool
		}{
			{
				name:          "prefix_compact",
				opts:          BuilderOptions{InternalPrefixCompression: true, InternalCompactChildRefs: true},
				expectCompact: true,
			},
			{
				name:          "prefix_plain_refs",
				opts:          BuilderOptions{InternalPrefixCompression: true, InternalCompactChildRefs: false},
				expectCompact: false,
			},
			{
				name:          "plain_slotted",
				opts:          BuilderOptions{InternalPrefixCompression: false, InternalCompactChildRefs: false},
				expectCompact: false,
			},
		}
		for _, enc := range encodings {
			t.Run(enc.name, func(t *testing.T) {
				for numFiles := 1; numFiles <= 32; numFiles++ {
					// Ensure >=65 entries (crosses 64-entry batch + 16-entry restarts)
					// and touches every fileIdx in 0..numFiles-1 (covering tag < 0x0F,
					// tag&0x0F == 0x0F with inlineFiles[15], and fileIdx >= 16).
					total := max(70, numFiles*3)
					entries := make([]e1InternalFixtureEntry, 0, total)
					for i := 0; i < total; i++ {
						var k []byte
						if i == 0 {
							k = []byte{}
						} else {
							k = []byte(fmt.Sprintf("t\x00repo/pkg/subpkg/symbol_%05d", i))
						}
						// Include synthetic FileID == 0 when numFiles == 32 to verify
						// FileID == 0 parity with WalkInternalChildren.
						var fid uint32
						if numFiles == 32 && i%numFiles == 0 {
							fid = 0
						} else {
							fid = uint32(1000 + (i%numFiles)*7)
						}
						offset := uint64(4096 * (50 + i*2 - (i%4)*3))
						var lenHint uint32
						switch i % 5 {
						case 0:
							lenHint = (uint32(0x80) << 24) | 4096 // grouped flag + 2-byte len24
						case 1:
							lenHint = (uint32(0x80) << 24) | 4096 // unchanged flags & len24
						case 2:
							lenHint = (uint32(0x00) << 24) | 4096 // changed flags only (tag&0x20)
						case 3:
							lenHint = (uint32(0x00) << 24) | 96 // changed len24 < 128 only (tag&0x40)
						default:
							lenHint = (uint32(0xC0) << 24) | 0x00AB1234 // both changed + 3-byte len24
						}
						ptr := page.LeafLogPtr{
							FileID:           fid,
							Offset:           offset,
							RecordLengthHint: lenHint,
							SubIndex:         uint16((i * 17) % 255),
						}.WithKnownNoValuePtrs(i%2 == 1 || i%7 == 0)
						entries = append(entries, e1InternalFixtureEntry{
							key: k,
							ref: page.LeafLogChildRef(ptr),
						})
					}
					n, added := e1BuildInternalNode(t, page.PageSize, enc.opts, entries)
					if enc.expectCompact && len(added) < 65 {
						t.Fatalf("numFiles=%d fitted only %d entries, want >=65", numFiles, len(added))
					}
					e1AssertInternalWalkParity(t, n, added, true, enc.expectCompact)
				}
			})
		}
	})

	t.Run("grouped_K_1_to_255_and_batch_boundaries", func(t *testing.T) {
		for _, kGroup := range []int{1, 2, 15, 16, 17, 63, 64, 65, 128, 129, 255} {
			t.Run(fmt.Sprintf("K=%d", kGroup), func(t *testing.T) {
				entries := make([]e1InternalFixtureEntry, 0, kGroup)
				const sharedFrameOffset = uint64(64 * 1024)
				const sharedFrameLen = (uint32(0x80) << 24) | 12288
				for sub := 0; sub < kGroup; sub++ {
					k := []byte(fmt.Sprintf("grp/%04d", sub))
					ptr := page.LeafLogPtr{
						FileID:           uint32(42 + (sub / 128)),
						Offset:           sharedFrameOffset,
						RecordLengthHint: sharedFrameLen,
						SubIndex:         uint16(sub),
					}.WithKnownNoValuePtrs(sub%3 != 0)
					entries = append(entries, e1InternalFixtureEntry{
						key: k,
						ref: page.LeafLogChildRef(ptr),
					})
				}
				n, added := e1BuildInternalNode(t, page.PageSize, BuilderOptions{
					InternalPrefixCompression: true,
					InternalCompactChildRefs:  true,
				}, entries)
				if len(added) != kGroup {
					t.Fatalf("K=%d fitted %d entries in 4KiB page, want all %d", kGroup, len(added), kGroup)
				}
				e1AssertInternalWalkParity(t, n, added, true, true)

				var basePtrs []page.LeafLogPtr
				if err := e1BaselineWalkInternalPrefixLeafLogPtrs(n, func(ptr page.LeafLogPtr) error {
					basePtrs = append(basePtrs, ptr)
					return nil
				}); err != nil {
					t.Fatalf("e1BaselineWalkInternalPrefixLeafLogPtrs: %v", err)
				}
				var candPtrs []page.LeafLogPtr
				if err := n.walkInternalPrefixLeafLogPtrsBatch(func(ptrs []page.LeafLogPtr) error {
					candPtrs = append(candPtrs, ptrs...)
					return nil
				}); err != nil {
					t.Fatalf("walkInternalPrefixLeafLogPtrsBatch: %v", err)
				}
				if !slices.Equal(candPtrs, basePtrs) {
					t.Fatalf("K=%d candidate != baseline", kGroup)
				}
			})
		}
	})

	t.Run("empty_nodes_and_early_stop_errors_and_invalid_type", func(t *testing.T) {
		// Leaf node rejects all internal walk/FileID methods with ErrInvalidType.
		leafBuf := make([]byte, page.PageSize)
		lb := NewBuilderWithOptions(leafBuf, page.PageTypeLeaf, BuilderOptions{})
		lb.SetPageID(1)
		leafNode := lb.Finish()
		var stack []uint64
		if err := leafNode.WalkInternalChildren(&stack, nil); !errors.Is(err, ErrInvalidType) {
			t.Fatalf("leaf WalkInternalChildren=%v want ErrInvalidType", err)
		}
		if err := leafNode.WalkInternalChildrenBatch(&stack, nil); !errors.Is(err, ErrInvalidType) {
			t.Fatalf("leaf WalkInternalChildrenBatch=%v want ErrInvalidType", err)
		}
		if _, err := leafNode.ForEachInternalCompactLeafLogFileID(nil); !errors.Is(err, ErrInvalidType) {
			t.Fatalf("leaf ForEachInternalCompactLeafLogFileID=%v want ErrInvalidType", err)
		}
		if err := leafNode.ForEachInternalLeafLogFileID(nil); !errors.Is(err, ErrInvalidType) {
			t.Fatalf("leaf ForEachInternalLeafLogFileID=%v want ErrInvalidType", err)
		}

		// Empty compact prefix leaf-log internal node (m.count == 0, m.numFiles == 0)
		// handles cleanly with 0 callbacks and nil error.
		emptyBuf := make([]byte, page.PageSize)
		emptyNode := NewNode(emptyBuf)
		emptyNode.SetPageID(2)
		emptyNode.SetType(page.PageTypeInternal)
		emptyNode.setRawFlags(uint16(page.PageTypeInternal) | internalPrefixCompressedFlag | internalCompactChildRefsFlag | internalLeafLogRefsFlag)
		emptyNode.SetCount(0)
		tailPos := len(emptyBuf) - internalPrefixFooterTailSize
		metaStart := tailPos - 2
		putUint16At(emptyBuf, metaStart, 0) // numFiles = 0
		putUint16At(emptyBuf, tailPos, uint16(NodeHeaderSize))
		putUint16At(emptyBuf, tailPos+2, 2) // metaSize = 2

		handled, err := emptyNode.ForEachInternalCompactLeafLogFileID(func(uint32) error {
			t.Fatalf("unexpected callback on empty compact node")
			return nil
		})
		if err != nil || !handled {
			t.Fatalf("empty compact ForEachInternalCompactLeafLogFileID=(%v, %v) want (true, nil)", handled, err)
		}
		if err := emptyNode.ForEachInternalLeafLogFileID(func(uint32) error {
			t.Fatalf("unexpected callback on empty compact node")
			return nil
		}); err != nil {
			t.Fatalf("empty compact ForEachInternalLeafLogFileID=%v want nil", err)
		}
		if err := emptyNode.WalkInternalChildrenBatch(&stack, func([]page.LeafLogPtr) error {
			t.Fatalf("unexpected batch callback on empty compact node")
			return nil
		}); err != nil {
			t.Fatalf("empty compact WalkInternalChildrenBatch=%v want nil", err)
		}

		// Early-stop error propagation from batch callback and FileID callback.
		stopErr := errors.New("stop walk sentinel")
		entries := make([]e1InternalFixtureEntry, 90)
		for i := range entries {
			entries[i] = e1InternalFixtureEntry{
				key: []byte(fmt.Sprintf("k/%04d", i)),
				ref: page.LeafLogChildRef(page.LeafLogPtr{
					FileID:           uint32(10 + i%4),
					Offset:           uint64(i * 4096),
					RecordLengthHint: 4096,
				}),
			}
		}
		n, _ := e1BuildInternalNode(t, page.PageSize, BuilderOptions{
			InternalPrefixCompression: true,
			InternalCompactChildRefs:  true,
		}, entries)
		batchesSeen := 0
		if err := n.WalkInternalChildrenBatch(nil, func([]page.LeafLogPtr) error {
			batchesSeen++
			if batchesSeen == 2 {
				return stopErr
			}
			return nil
		}); !errors.Is(err, stopErr) || batchesSeen != 2 {
			t.Fatalf("early stop WalkInternalChildrenBatch=(%v, batches=%d) want (%v, 2)", err, batchesSeen, stopErr)
		}
		filesSeen := 0
		if err := n.ForEachInternalLeafLogFileID(func(uint32) error {
			filesSeen++
			if filesSeen == 2 {
				return stopErr
			}
			return nil
		}); !errors.Is(err, stopErr) || filesSeen != 2 {
			t.Fatalf("early stop ForEachInternalLeafLogFileID=(%v, files=%d) want (%v, 2)", err, filesSeen, stopErr)
		}
	})

	t.Run("corruption_rejection", func(t *testing.T) {
		cloneNode := func(src *Node) (*Node, []byte) {
			cp := append([]byte(nil), src.Data()...)
			return NewNode(cp), cp
		}

		// Build a clean 20-entry compact leaf-log prefix node and 20-entry page-ref prefix node.
		leafEntries := make([]e1InternalFixtureEntry, 20)
		pageEntries := make([]e1InternalFixtureEntry, 20)
		for i := 0; i < 20; i++ {
			k := []byte(fmt.Sprintf("corrupt/test/key_%04d", i))
			leafEntries[i] = e1InternalFixtureEntry{
				key: k,
				ref: page.LeafLogChildRef(page.LeafLogPtr{
					FileID:           uint32(5 + (i % 3)),
					Offset:           uint64((i + 1) * 4096),
					RecordLengthHint: (uint32(0x80) << 24) | 4096,
					SubIndex:         uint16(i % 4),
				}.WithKnownNoValuePtrs(i%2 == 1)),
			}
			pageEntries[i] = e1InternalFixtureEntry{
				key: k,
				ref: page.PageChildRef(uint64(500 + i*5)),
			}
		}
		baseLeafCompact, _ := e1BuildInternalNode(t, page.PageSize, BuilderOptions{
			InternalPrefixCompression: true,
			InternalCompactChildRefs:  true,
		}, leafEntries)
		baseLeafPlain, _ := e1BuildInternalNode(t, page.PageSize, BuilderOptions{
			InternalPrefixCompression: true,
			InternalCompactChildRefs:  false,
		}, leafEntries)
		basePageCompact, _ := e1BuildInternalNode(t, page.PageSize, BuilderOptions{
			InternalPrefixCompression: true,
			InternalCompactChildRefs:  true,
		}, pageEntries)
		basePagePlain, _ := e1BuildInternalNode(t, page.PageSize, BuilderOptions{
			InternalPrefixCompression: true,
			InternalCompactChildRefs:  false,
		}, pageEntries)

		// 1. m.count > 0 && m.numFiles == 0 in compact leaf-log footer -> ErrCorruptedNode.
		{
			cn, raw := cloneNode(baseLeafCompact)
			tailPos := len(raw) - internalPrefixFooterTailSize
			metaStart := tailPos - 2
			putUint16At(raw, metaStart, 0) // numFiles = 0
			putUint16At(raw, tailPos+2, 2) // metaSize = 2 + 0*4
			if getUint16At(raw, tailPos) > uint16(metaStart) {
				putUint16At(raw, tailPos, uint16(metaStart))
			}
			if _, err := cn.ForEachInternalCompactLeafLogFileID(func(uint32) error { return nil }); !errors.Is(err, ErrCorruptedNode) {
				t.Fatalf("numFiles=0 ForEachInternalCompactLeafLogFileID=%v want ErrCorruptedNode", err)
			}
			if err := cn.ForEachInternalLeafLogFileID(func(uint32) error { return nil }); !errors.Is(err, ErrCorruptedNode) {
				t.Fatalf("numFiles=0 ForEachInternalLeafLogFileID=%v want ErrCorruptedNode", err)
			}
			if err := cn.WalkInternalChildrenBatch(nil, func([]page.LeafLogPtr) error { return nil }); !errors.Is(err, ErrCorruptedNode) {
				t.Fatalf("numFiles=0 WalkInternalChildrenBatch=%v want ErrCorruptedNode", err)
			}
		}

		// 2. Truncated / mismatched footer bounds -> ErrCorruptedNode.
		{
			// Buffer shorter than header + tail.
			shortBuf := append([]byte(nil), baseLeafCompact.Data()[:NodeHeaderSize+internalPrefixFooterTailSize-1]...)
			shortNode := NewNode(shortBuf)
			if _, err := shortNode.ForEachInternalCompactLeafLogFileID(nil); !errors.Is(err, ErrCorruptedNode) {
				t.Fatalf("short buffer ForEachInternalCompactLeafLogFileID=%v want ErrCorruptedNode", err)
			}
			if err := shortNode.WalkInternalChildrenBatch(nil, nil); !errors.Is(err, ErrCorruptedNode) {
				t.Fatalf("short buffer WalkInternalChildrenBatch=%v want ErrCorruptedNode", err)
			}

			// metaSize inconsistent with 2 + numFiles*4 (truncated footer table).
			cn, raw := cloneNode(baseLeafCompact)
			tailPos := len(raw) - internalPrefixFooterTailSize
			origMetaSize := getUint16At(raw, tailPos+2)
			putUint16At(raw, tailPos+2, origMetaSize-2)
			if _, err := cn.ForEachInternalCompactLeafLogFileID(nil); !errors.Is(err, ErrCorruptedNode) {
				t.Fatalf("truncated metaSize ForEachInternalCompactLeafLogFileID=%v want ErrCorruptedNode", err)
			}
			if err := cn.ForEachInternalLeafLogFileID(nil); !errors.Is(err, ErrCorruptedNode) {
				t.Fatalf("truncated metaSize ForEachInternalLeafLogFileID=%v want ErrCorruptedNode", err)
			}

			// metaSize == 1 (< 2).
			cn2, raw2 := cloneNode(baseLeafCompact)
			putUint16At(raw2, tailPos+2, 1)
			putUint16At(raw2, tailPos, uint16(NodeHeaderSize+4))
			if _, err := cn2.ForEachInternalCompactLeafLogFileID(nil); !errors.Is(err, ErrCorruptedNode) {
				t.Fatalf("metaSize=1 ForEachInternalCompactLeafLogFileID=%v want ErrCorruptedNode", err)
			}

			// streamEnd == streamStart when count > 0 -> ErrCorruptedNode even on footer scan.
			cn3, raw3 := cloneNode(baseLeafCompact)
			m3, err := cn3.parseInternalPrefixMeta()
			if err != nil {
				t.Fatalf("parseInternalPrefixMeta: %v", err)
			}
			putUint16At(raw3, tailPos, uint16(m3.streamStart))
			if _, err := cn3.ForEachInternalCompactLeafLogFileID(nil); !errors.Is(err, ErrCorruptedNode) {
				t.Fatalf("empty stream with count>0 ForEachInternalCompactLeafLogFileID=%v want ErrCorruptedNode", err)
			}
		}

		// 3. Exhaustive every-byte streamEnd truncation across all 4 prefix layouts -> ErrCorruptedNode.
		for _, tc := range []struct {
			name    string
			base    *Node
			leafLog bool
		}{
			{name: "leaf_compact", base: baseLeafCompact, leafLog: true},
			{name: "leaf_plain", base: baseLeafPlain, leafLog: true},
			{name: "page_compact", base: basePageCompact, leafLog: false},
			{name: "page_plain", base: basePagePlain, leafLog: false},
		} {
			m, err := tc.base.parseInternalPrefixMeta()
			if err != nil {
				t.Fatalf("%s parseInternalPrefixMeta: %v", tc.name, err)
			}
			for truncEnd := m.streamStart; truncEnd < m.streamEnd; truncEnd++ {
				cn, raw := cloneNode(tc.base)
				tailPos := len(raw) - internalPrefixFooterTailSize
				putUint16At(raw, tailPos, uint16(truncEnd))
				var stack []uint64
				if err := cn.WalkInternalChildrenBatch(&stack, nil); !errors.Is(err, ErrCorruptedNode) {
					t.Fatalf("%s truncEnd=%d/%d WalkInternalChildrenBatch=%v want ErrCorruptedNode",
						tc.name, truncEnd, m.streamEnd, err)
				}
				if err := cn.WalkInternalChildren(&stack, nil); !errors.Is(err, ErrCorruptedNode) {
					t.Fatalf("%s truncEnd=%d/%d WalkInternalChildren=%v want ErrCorruptedNode",
						tc.name, truncEnd, m.streamEnd, err)
				}
			}
		}

		// 4. Out-of-range fileIdx (inline tag < 0x0F, low nibble < 0x0F with flags, and 0x0F varint),
		// out-of-range subIdx (> 0xFFFF), and out-of-range len24 (> 0x00FFFFFF).
		{
			oneEntry, _ := e1BuildInternalNode(t, page.PageSize, BuilderOptions{
				InternalPrefixCompression: true,
				InternalCompactChildRefs:  true,
			}, []e1InternalFixtureEntry{
				{
					key: []byte("a"),
					ref: page.LeafLogChildRef(page.LeafLogPtr{
						FileID:           9,
						Offset:           64,
						RecordLengthHint: 64,
					}),
				},
			})
			m, err := oneEntry.parseInternalPrefixMeta()
			if err != nil {
				t.Fatalf("oneEntry meta: %v", err)
			}
			// Entry 0 layout: suffixLen=1 ('a') => tag is at streamStart + 2.
			tagPos := m.streamStart + 2
			tailPos := len(oneEntry.Data()) - internalPrefixFooterTailSize

			// 4a. tag = 1 (>= numFiles=1, < 0x0F).
			{
				cn, raw := cloneNode(oneEntry)
				raw[tagPos] = 1
				if err := cn.WalkInternalChildrenBatch(nil, nil); !errors.Is(err, ErrCorruptedNode) {
					t.Fatalf("inline tag fileIdx>=numFiles: got %v want ErrCorruptedNode", err)
				}
			}
			// 4b. tag = 0x10 | 2 (low nibble 2 >= numFiles=1).
			{
				cn, raw := cloneNode(oneEntry)
				raw[tagPos] = 0x10 | 2
				if err := cn.WalkInternalChildrenBatch(nil, nil); !errors.Is(err, ErrCorruptedNode) {
					t.Fatalf("flagged tag low>=numFiles: got %v want ErrCorruptedNode", err)
				}
			}
			// 4c. tag = 0x0F followed by varint fileIdx = 1 (>= numFiles=1).
			{
				cn, raw := cloneNode(oneEntry)
				pos := tagPos
				raw[pos] = 0x0F
				pos++
				pos += binary.PutUvarint(raw[pos:], 1)
				pos += binary.PutUvarint(raw[pos:], 64)
				putUint16At(raw, tailPos, uint16(pos))
				if err := cn.WalkInternalChildrenBatch(nil, nil); !errors.Is(err, ErrCorruptedNode) {
					t.Fatalf("varint fileIdx>=numFiles: got %v want ErrCorruptedNode", err)
				}
			}
			// 4d. tag = 0x10 with subIdx = 0x10000 (> 0xFFFF).
			{
				cn, raw := cloneNode(oneEntry)
				pos := tagPos
				raw[pos] = 0x10 // fileIdx=0, has subIdx
				pos++
				pos += binary.PutUvarint(raw[pos:], 0x10000)
				pos += binary.PutUvarint(raw[pos:], 64)
				putUint16At(raw, tailPos, uint16(pos))
				if err := cn.WalkInternalChildrenBatch(nil, nil); !errors.Is(err, ErrCorruptedNode) {
					t.Fatalf("subIdx>0xFFFF: got %v want ErrCorruptedNode", err)
				}
			}
			// 4e. tag = 0x40 with len24 = 0x01000000 (> 0x00FFFFFF).
			{
				cn, raw := cloneNode(oneEntry)
				pos := tagPos
				raw[pos] = 0x40 // fileIdx=0, has len24
				pos++
				pos += binary.PutUvarint(raw[pos:], 0x01000000)
				pos += binary.PutUvarint(raw[pos:], 64)
				putUint16At(raw, tailPos, uint16(pos))
				if err := cn.WalkInternalChildrenBatch(nil, nil); !errors.Is(err, ErrCorruptedNode) {
					t.Fatalf("len24>0x00FFFFFF: got %v want ErrCorruptedNode", err)
				}
			}
		}
	})
}

func e1BuildBenchCompactLeafLogNode(b *testing.B, numFiles int, groupK int, knownNoValuePtrs bool) *Node {
	b.Helper()
	buf := make([]byte, page.PageSize)
	bld := NewBuilderWithOptions(buf, page.PageTypeInternal, BuilderOptions{
		InternalPrefixCompression: true,
		InternalCompactChildRefs:  true,
	})
	defer bld.ReleaseScratch()
	bld.SetPageID(101)
	for i := 0; i < 256; i++ {
		var k []byte
		if i == 0 {
			k = []byte{}
		} else {
			k = []byte(fmt.Sprintf("c\x00traces/spans/2026-12-24/service-api/span_%08d", i*17))
		}
		frameIdx := i / groupK
		subIdx := i % groupK
		ptr := page.LeafLogPtr{
			FileID:           uint32(100 + (frameIdx % numFiles)),
			Offset:           uint64(frameIdx * 16384),
			RecordLengthHint: (uint32(0x80) << 24) | 12288,
			SubIndex:         uint16(subIdx),
		}.WithKnownNoValuePtrs(knownNoValuePtrs)
		if err := bld.AddInternalChildRef(k, page.LeafLogChildRef(ptr)); err != nil {
			if errors.Is(err, ErrNodeFull) {
				break
			}
			b.Fatalf("AddInternalChildRef(%d): %v", i, err)
		}
	}
	n := bld.Finish()
	if n.Count() < 120 {
		b.Fatalf("unexpectedly small benchmark page count=%d", n.Count())
	}
	return n
}

var e1BenchSink uint64

func BenchmarkWalkInternalPrefixLeafLogPtrsBatch(b *testing.B) {
	n := e1BuildBenchCompactLeafLogNode(b, 4, 16, true)

	b.Run("baseline_per_entry_child_ref", func(b *testing.B) {
		b.ReportAllocs()
		var acc uint64
		for i := 0; i < b.N; i++ {
			if err := e1BaselineWalkInternalPrefixLeafLogPtrs(n, func(ptr page.LeafLogPtr) error {
				acc += ptr.Offset + uint64(ptr.FileID) + uint64(ptr.SubIndex)
				return nil
			}); err != nil {
				b.Fatal(err)
			}
		}
		e1BenchSink = acc
	})

	b.Run("walk_internal_children_delegated", func(b *testing.B) {
		b.ReportAllocs()
		var acc uint64
		var stack []uint64
		for i := 0; i < b.N; i++ {
			if err := n.WalkInternalChildren(&stack, func(ptr page.LeafLogPtr) error {
				acc += ptr.Offset + uint64(ptr.FileID) + uint64(ptr.SubIndex)
				return nil
			}); err != nil {
				b.Fatal(err)
			}
		}
		e1BenchSink = acc
	})

	b.Run("batch_64", func(b *testing.B) {
		b.ReportAllocs()
		var acc uint64
		var stack []uint64
		for i := 0; i < b.N; i++ {
			if err := n.WalkInternalChildrenBatch(&stack, func(ptrs []page.LeafLogPtr) error {
				for j := range ptrs {
					p := ptrs[j]
					acc += p.Offset + uint64(p.FileID) + uint64(p.SubIndex)
				}
				return nil
			}); err != nil {
				b.Fatal(err)
			}
		}
		e1BenchSink = acc
	})
}

func BenchmarkForEachInternalCompactLeafLogFileID(b *testing.B) {
	n := e1BuildBenchCompactLeafLogNode(b, 4, 16, true)

	b.Run("baseline_full_entry_walk", func(b *testing.B) {
		b.ReportAllocs()
		var acc uint64
		for i := 0; i < b.N; i++ {
			if err := e1BaselineWalkInternalPrefixLeafLogPtrs(n, func(ptr page.LeafLogPtr) error {
				acc += uint64(ptr.FileID)
				return nil
			}); err != nil {
				b.Fatal(err)
			}
		}
		e1BenchSink = acc
	})

	b.Run("compact_footer_scan", func(b *testing.B) {
		b.ReportAllocs()
		var acc uint64
		for i := 0; i < b.N; i++ {
			if err := n.ForEachInternalLeafLogFileID(func(fid uint32) error {
				acc += uint64(fid)
				return nil
			}); err != nil {
				b.Fatal(err)
			}
		}
		e1BenchSink = acc
	})
}
