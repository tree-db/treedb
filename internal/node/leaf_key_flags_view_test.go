package node

import (
	"bytes"
	"testing"

	"treedb.dev/engine/page"
)

func TestGetLeafKeyFlagsView_RoundTripAcrossLayouts(t *testing.T) {
	type variant struct {
		name string
		opts BuilderOptions
	}

	variants := []variant{
		{name: "plain", opts: BuilderOptions{}},
		{name: "prefix_v2", opts: BuilderOptions{LeafPrefixCompression: true}},
		{name: "columnar_v2", opts: BuilderOptions{LeafColumnar: true}},
		{name: "columnar_prefix_v2", opts: BuilderOptions{LeafPrefixCompression: true, LeafColumnar: true}},
		{name: "columnar_prefix_v2_packed", opts: BuilderOptions{LeafPrefixCompression: true, LeafColumnar: true, PackedValuePtr: true}},
	}

	keys := makeBenchKeys(32, 16)
	for _, v := range variants {
		t.Run(v.name, func(t *testing.T) {
			buf := make([]byte, page.PageSize)
			b := NewBuilderWithOptions(buf, page.PageTypeLeaf, v.opts)
			b.SetPageID(1)

			flagsWant := make([]byte, len(keys))
			for i := range keys {
				var value []byte
				var ptr page.ValuePtr
				switch i % 3 {
				case 0:
					flagsWant[i] = FlagInline
					value = []byte{byte(i), byte(i + 1), byte(i + 2)}
				case 1:
					flagsWant[i] = FlagPointer
					ptr = page.ValuePtr{Offset: uint64(i + 1), Length: uint32(10 + i), FileID: 7}
				default:
					flagsWant[i] = FlagTombstone
				}
				if err := b.AddLeafEntry(keys[i], value, flagsWant[i], ptr); err != nil {
					t.Fatalf("AddLeafEntry(%d): %v", i, err)
				}
			}
			n := b.Finish()

			for i := range keys {
				k, flags, err := n.GetLeafKeyFlagsView(uint16(i))
				if err != nil {
					t.Fatalf("GetLeafKeyFlagsView(%d): %v", i, err)
				}
				if !bytes.Equal(k, keys[i]) {
					t.Fatalf("key mismatch idx=%d got=%x want=%x", i, k, keys[i])
				}
				if flags != flagsWant[i] {
					t.Fatalf("flags mismatch idx=%d got=%d want=%d", i, flags, flagsWant[i])
				}

				entryKey, _, _, entryFlags, err := n.GetLeafEntryView(uint16(i))
				if err != nil {
					t.Fatalf("GetLeafEntryView(%d): %v", i, err)
				}
				if !bytes.Equal(entryKey, k) || entryFlags != flags {
					t.Fatalf("view mismatch idx=%d key=%x/%x flags=%d/%d", i, entryKey, k, entryFlags, flags)
				}
			}
		})
	}
}

func TestPlainLeafFastPath_RoundTripAndCorruption(t *testing.T) {
	variants := []struct {
		name string
		opts BuilderOptions
	}{
		{name: "plain_unpacked", opts: BuilderOptions{}},
		{name: "plain_packed", opts: BuilderOptions{PackedValuePtr: true}},
		{name: "plain_unpacked_rev", opts: BuilderOptions{EntryRevisions: true}},
		{name: "plain_packed_rev", opts: BuilderOptions{PackedValuePtr: true, EntryRevisions: true}},
	}
	keys := makeBenchKeys(6, 12)
	for _, v := range variants {
		t.Run(v.name, func(t *testing.T) {
			buf := make([]byte, page.PageSize)
			b := NewBuilderWithOptions(buf, page.PageTypeLeaf, v.opts)
			b.SetPageID(1)
			for i := range keys {
				var value []byte
				var ptr page.ValuePtr
				var flags byte
				switch i % 3 {
				case 0:
					flags = FlagInline
					value = []byte{byte(i), byte(i + 1), byte(i + 2), byte(i + 3)}
				case 1:
					flags = FlagPointer
					ptr = page.ValuePtr{Offset: uint64(i + 1), Length: uint32(16 + i), FileID: 3}
				default:
					flags = FlagTombstone
				}
				rev := page.LegacyEntryRevision
				if v.opts.EntryRevisions {
					rev = page.EntryRevision(100 + i)
				}
				if err := b.AddLeafEntryWithRevision(keys[i], value, flags, ptr, rev); err != nil {
					t.Fatalf("AddLeafEntryWithRevision(%d): %v", i, err)
				}
			}
			n := b.Finish()
			for i := range keys {
				gotK, gotFlags, err := n.GetLeafKeyFlagsView(uint16(i))
				if err != nil {
					t.Fatalf("GetLeafKeyFlagsView(%d): %v", i, err)
				}
				gotVal, gotPtr, gotVFlags, err := n.GetLeafValueView(uint16(i))
				if err != nil {
					t.Fatalf("GetLeafValueView(%d): %v", i, err)
				}
				ek, ev, ep, ef, erev, err := n.GetLeafEntryViewWithRevision(uint16(i))
				if err != nil {
					t.Fatalf("GetLeafEntryViewWithRevision(%d): %v", i, err)
				}
				if !bytes.Equal(gotK, keys[i]) || !bytes.Equal(ek, keys[i]) {
					t.Fatalf("key mismatch idx=%d", i)
				}
				if gotFlags != ef || gotVFlags != ef {
					t.Fatalf("flags mismatch idx=%d: keyFlags=%d valFlags=%d entryFlags=%d", i, gotFlags, gotVFlags, ef)
				}
				if !bytes.Equal(gotVal, ev) || gotPtr != ep {
					t.Fatalf("value/ptr mismatch idx=%d", i)
				}
				wantRev := page.LegacyEntryRevision
				if v.opts.EntryRevisions {
					wantRev = page.EntryRevision(100 + i)
				}
				if erev != wantRev {
					t.Fatalf("revision mismatch idx=%d got=%d want=%d", i, erev, wantRev)
				}
			}
			// Truncated entry buffer must fail closed on all three paths.
			off, err := n.getOffset(0)
			if err != nil {
				t.Fatalf("getOffset(0): %v", err)
			}
			trunc := NewNode(append([]byte(nil), n.data[:int(off)+7]...))
			if _, _, err := trunc.GetLeafKeyFlagsView(0); err != ErrCorruptedNode {
				t.Fatalf("truncated GetLeafKeyFlagsView err=%v want ErrCorruptedNode", err)
			}
			if _, _, _, err := trunc.GetLeafValueView(0); err != ErrCorruptedNode {
				t.Fatalf("truncated GetLeafValueView err=%v want ErrCorruptedNode", err)
			}
			if _, _, _, _, _, err := trunc.GetLeafEntryViewWithRevision(0); err != ErrCorruptedNode {
				t.Fatalf("truncated GetLeafEntryViewWithRevision err=%v want ErrCorruptedNode", err)
			}
			if v.opts.EntryRevisions {
				valPtrSize := page.ValuePtrSize
				if v.opts.PackedValuePtr {
					valPtrSize = page.PackedValuePtrSize
				}
				cases := []struct {
					name    string
					idx     uint16
					valSize int
				}{
					{name: "inline", idx: 0, valSize: 4},
					{name: "pointer", idx: 1, valSize: valPtrSize},
					{name: "tombstone", idx: 2, valSize: 0},
				}
				for _, tc := range cases {
					t.Run("truncated_rev_"+tc.name, func(t *testing.T) {
						entryOff, err := n.getOffset(tc.idx)
						if err != nil {
							t.Fatalf("getOffset(%d): %v", tc.idx, err)
						}
						// Keep header, key, and full payload intact, but cut off 1 byte of the revision.
						cut := int(entryOff) + 7 + len(keys[tc.idx]) + tc.valSize + page.EntryRevisionSize - 1
						tn := NewNode(append([]byte(nil), n.data[:cut]...))
						if _, _, err := tn.GetLeafKeyFlagsView(tc.idx); err != ErrCorruptedNode {
							t.Fatalf("GetLeafKeyFlagsView(%d) err=%v want ErrCorruptedNode", tc.idx, err)
						}
						if _, _, _, err := tn.GetLeafValueView(tc.idx); err != ErrCorruptedNode {
							t.Fatalf("GetLeafValueView(%d) err=%v want ErrCorruptedNode", tc.idx, err)
						}
						if _, _, _, _, _, err := tn.GetLeafEntryViewWithRevision(tc.idx); err != ErrCorruptedNode {
							t.Fatalf("GetLeafEntryViewWithRevision(%d) err=%v want ErrCorruptedNode", tc.idx, err)
						}
					})
				}
				t.Run("tombstone_pointer_combined", func(t *testing.T) {
					cbuf := make([]byte, page.PageSize)
					cb := NewBuilderWithOptions(cbuf, page.PageTypeLeaf, v.opts)
					cb.SetPageID(2)
					ckey := []byte("combined-k")
					cptr := page.ValuePtr{Offset: 99, Length: 40, FileID: 5}
					const wantRev = page.EntryRevision(777)
					if err := cb.AddLeafEntryWithRevision(ckey, nil, FlagTombstone|FlagPointer, cptr, wantRev); err != nil {
						t.Fatalf("AddLeafEntryWithRevision: %v", err)
					}
					cn := cb.Finish()
					if _, flags, err := cn.GetLeafKeyFlagsView(0); err != nil || flags != FlagTombstone|FlagPointer {
						t.Fatalf("GetLeafKeyFlagsView flags=%d err=%v", flags, err)
					}
					if val, ptr, flags, err := cn.GetLeafValueView(0); err != nil || val != nil || ptr != (page.ValuePtr{}) || flags != FlagTombstone|FlagPointer {
						t.Fatalf("GetLeafValueView val=%x ptr=%+v flags=%d err=%v", val, ptr, flags, err)
					}
					ek, ev, ep, ef, erev, err := cn.GetLeafEntryViewWithRevision(0)
					if err != nil || !bytes.Equal(ek, ckey) || ev != nil || ep != (page.ValuePtr{}) || ef != FlagTombstone|FlagPointer || erev != wantRev {
						t.Fatalf("GetLeafEntryViewWithRevision key=%x val=%x ptr=%+v flags=%d rev=%d err=%v", ek, ev, ep, ef, erev, err)
					}
					off, err := cn.getOffset(0)
					if err != nil {
						t.Fatalf("getOffset(0): %v", err)
					}
					cut := int(off) + 7 + len(ckey) + valPtrSize + page.EntryRevisionSize - 1
					tn := NewNode(append([]byte(nil), cn.data[:cut]...))
					if _, _, err := tn.GetLeafKeyFlagsView(0); err != ErrCorruptedNode {
						t.Fatalf("truncated GetLeafKeyFlagsView err=%v want ErrCorruptedNode", err)
					}
					if _, _, _, err := tn.GetLeafValueView(0); err != ErrCorruptedNode {
						t.Fatalf("truncated GetLeafValueView err=%v want ErrCorruptedNode", err)
					}
					if _, _, _, _, _, err := tn.GetLeafEntryViewWithRevision(0); err != ErrCorruptedNode {
						t.Fatalf("truncated GetLeafEntryViewWithRevision err=%v want ErrCorruptedNode", err)
					}
				})
			}
		})
	}
}
