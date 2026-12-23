package node

import (
	"bytes"
	"errors"
	"fmt"
	"reflect"
	"testing"

	"treedb.dev/engine/page"
)

func buildTestLeaf(t testing.TB, opts BuilderOptions, n int, mode string) []byte {
	t.Helper()
	buf := make([]byte, page.PageSize)
	b := NewBuilderWithOptions(buf, page.PageTypeLeaf, opts)
	b.SetPageID(42)
	for i := 0; i < n; i++ {
		key := []byte(fmt.Sprintf("prefix/common/key/%04d", i))
		rev := page.EntryRevision(i + 1)
		switch mode {
		case "inline":
			val := []byte(fmt.Sprintf("inline-value-%04d", i))
			if err := b.AddLeafEntryWithRevision(key, val, FlagInline, page.ValuePtr{}, rev); err != nil {
				t.Fatalf("AddLeafEntryWithRevision inline: %v", err)
			}
		case "pointer":
			ptr := page.ValuePtr{
				FileID: page.ValueLogFileID(uint32(1 + i%5)),
				Offset: uint64(100 + i*64),
				Length: uint32(256 + i),
			}
			if err := b.AddLeafEntryWithRevision(key, nil, FlagPointer, ptr, rev); err != nil {
				t.Fatalf("AddLeafEntryWithRevision pointer: %v", err)
			}
		case "mixed":
			switch i % 4 {
			case 0:
				ptr := page.ValuePtr{
					FileID: page.ValueLogFileID(uint32(1 + i%7)),
					Offset: uint64(200 + i*128),
					Length: uint32(512 + i),
				}
				if err := b.AddLeafEntryWithRevision(key, nil, FlagPointer, ptr, rev); err != nil {
					t.Fatalf("AddLeafEntryWithRevision pointer: %v", err)
				}
			case 1:
				if err := b.AddLeafEntryWithRevision(key, nil, FlagTombstone, page.ValuePtr{}, rev); err != nil {
					t.Fatalf("AddLeafEntryWithRevision tombstone: %v", err)
				}
			default:
				val := []byte(fmt.Sprintf("inline-mixed-%04d", i))
				if err := b.AddLeafEntryWithRevision(key, val, FlagInline, page.ValuePtr{}, rev); err != nil {
					t.Fatalf("AddLeafEntryWithRevision inline: %v", err)
				}
			}
		}
	}
	b.Finish()
	return buf
}

func collectPtrsViaGetLeafValueView(t testing.TB, n *Node) []page.ValuePtr {
	t.Helper()
	var got []page.ValuePtr
	count := n.Count()
	for i := uint16(0); i < count; i++ {
		_, ptr, flags, err := n.GetLeafValueView(i)
		if err != nil {
			t.Fatalf("GetLeafValueView(%d): %v", i, err)
		}
		if flags&(FlagPointer|FlagTombstone) == FlagPointer {
			got = append(got, ptr)
		}
	}
	return got
}

func TestForEachLeafValuePtr_MatchesGetLeafValueView(t *testing.T) {
	configs := []struct {
		name string
		opts BuilderOptions
	}{
		{"legacy", BuilderOptions{}},
		{"legacy_packed", BuilderOptions{PackedValuePtr: true}},
		{"legacy_rev", BuilderOptions{EntryRevisions: true}},
		{"columnar_v2", BuilderOptions{LeafColumnar: true}},
		{"columnar_v2_packed", BuilderOptions{LeafColumnar: true, PackedValuePtr: true}},
		{"columnar_v2_rev", BuilderOptions{LeafColumnar: true, EntryRevisions: true}},
		{"columnar_v2_packed_rev", BuilderOptions{LeafColumnar: true, PackedValuePtr: true, EntryRevisions: true}},
		{"columnar_prefix_v2", BuilderOptions{LeafColumnar: true, LeafPrefixCompression: true}},
		{"columnar_prefix_v2_packed", BuilderOptions{LeafColumnar: true, LeafPrefixCompression: true, PackedValuePtr: true}},
		{"columnar_prefix_v2_rev", BuilderOptions{LeafColumnar: true, LeafPrefixCompression: true, EntryRevisions: true}},
		{"columnar_prefix_v2_packed_rev", BuilderOptions{LeafColumnar: true, LeafPrefixCompression: true, PackedValuePtr: true, EntryRevisions: true}},
	}
	modes := []string{"inline", "pointer", "mixed"}

	for _, cfg := range configs {
		for _, mode := range modes {
			t.Run(cfg.name+"/"+mode, func(t *testing.T) {
				for _, count := range []int{0, 1, 20} {
					buf := buildTestLeaf(t, cfg.opts, count, mode)
					n := NewNodeView(buf)
					want := collectPtrsViaGetLeafValueView(t, &n)

					var got []page.ValuePtr
					if err := n.ForEachLeafValuePtr(func(ptr page.ValuePtr) error {
						got = append(got, ptr)
						return nil
					}); err != nil {
						t.Fatalf("ForEachLeafValuePtr(count=%d): %v", count, err)
					}
					if !reflect.DeepEqual(got, want) {
						t.Fatalf("count=%d got=%v want=%v", count, got, want)
					}
					if gotHas, wantHas := n.HasAnyLeafValuePtr(), len(want) > 0; gotHas != wantHas {
						t.Fatalf("HasAnyLeafValuePtr(count=%d)=%t want %t", count, gotHas, wantHas)
					}
				}
			})
		}
	}
}

func TestHasAnyLeafValuePtr_TombstoneOnlyAndConservativeErrors(t *testing.T) {
	for _, cfg := range []struct {
		name string
		opts BuilderOptions
	}{
		{"legacy", BuilderOptions{}},
		{"columnar_v2", BuilderOptions{LeafColumnar: true}},
		{"columnar_prefix_v2", BuilderOptions{LeafColumnar: true, LeafPrefixCompression: true}},
	} {
		t.Run(cfg.name, func(t *testing.T) {
			buf := make([]byte, page.PageSize)
			b := NewBuilderWithOptions(buf, page.PageTypeLeaf, cfg.opts)
			b.SetPageID(7)
			if err := b.AddLeafEntry([]byte("k1"), nil, FlagTombstone|FlagPointer, page.ValuePtr{FileID: page.ValueLogFileID(1), Offset: 64, Length: 32}); err != nil {
				t.Fatalf("AddLeafEntry tombstone pointer: %v", err)
			}
			if err := b.AddLeafEntry([]byte("k2"), []byte("inline"), FlagInline, page.ValuePtr{}); err != nil {
				t.Fatalf("AddLeafEntry inline: %v", err)
			}
			b.Finish()
			n := NewNodeView(buf)
			if n.HasAnyLeafValuePtr() {
				t.Fatalf("expected tombstone+inline leaf to report HasAnyLeafValuePtr=false")
			}
		})
	}

	// Non-leaf node must conservatively return true.
	internalBuf := make([]byte, page.PageSize)
	ib := NewBuilder(internalBuf, page.PageTypeInternal)
	ib.SetPageID(8)
	ib.Finish()
	in := NewNodeView(internalBuf)
	if !in.HasAnyLeafValuePtr() {
		t.Fatalf("expected internal node to conservatively report HasAnyLeafValuePtr=true")
	}
}

func TestForEachLeafValuePtr_Errors(t *testing.T) {
	// Non-leaf page must return ErrInvalidType.
	intBuf := make([]byte, page.PageSize)
	ib := NewBuilderWithOptions(intBuf, page.PageTypeInternal, BuilderOptions{})
	ib.SetPageID(1)
	ib.Finish()
	intNode := NewNodeView(intBuf)
	if err := intNode.ForEachLeafValuePtr(func(page.ValuePtr) error { return nil }); !errors.Is(err, ErrInvalidType) {
		t.Fatalf("internal node err=%v want ErrInvalidType", err)
	}

	// Callback error propagates.
	buf := buildTestLeaf(t, BuilderOptions{LeafColumnar: true, LeafPrefixCompression: true}, 10, "pointer")
	sentinel := errors.New("stop")
	calls := 0
	ptrNode := NewNodeView(buf)
	err := ptrNode.ForEachLeafValuePtr(func(page.ValuePtr) error {
		calls++
		if calls == 2 {
			return sentinel
		}
		return nil
	})
	if !errors.Is(err, sentinel) || calls != 2 {
		t.Fatalf("callback error: err=%v calls=%d want sentinel, 2", err, calls)
	}

	// Corrupted FlagPointer entry value length returns ErrCorruptedNode.
	corrupt := bytes.Clone(buf)
	n := NewNodeView(corrupt)
	if err := n.leafColumnarPrefixV2EnsureMeta(); err != nil {
		t.Fatalf("leafColumnarPrefixV2EnsureMeta: %v", err)
	}
	// Make entry 0's valStart == valEnd (0-byte pointer).
	putUint16(corrupt[n.leafColPrefixValDirStart+2:n.leafColPrefixValDirStart+4], getUint16At(corrupt, n.leafColPrefixValDirStart))
	corruptNode := NewNodeView(corrupt)
	if err := corruptNode.ForEachLeafValuePtr(func(page.ValuePtr) error { return nil }); !errors.Is(err, ErrCorruptedNode) {
		t.Fatalf("corrupted pointer err=%v want ErrCorruptedNode", err)
	}
}

func BenchmarkForEachLeafValuePtr_InlineHeavy(b *testing.B) {
	buf := buildTestLeaf(b, BuilderOptions{LeafColumnar: true, LeafPrefixCompression: true, PackedValuePtr: true}, 80, "inline")
	b.ReportAllocs()
	b.ResetTimer()
	var sink uint64
	for i := 0; i < b.N; i++ {
		n := NewNodeView(buf)
		if err := n.ForEachLeafValuePtr(func(ptr page.ValuePtr) error {
			sink += ptr.Offset
			return nil
		}); err != nil {
			b.Fatal(err)
		}
	}
	_ = sink
}

func BenchmarkGetLeafValueView_InlineHeavy(b *testing.B) {
	buf := buildTestLeaf(b, BuilderOptions{LeafColumnar: true, LeafPrefixCompression: true, PackedValuePtr: true}, 80, "inline")
	b.ReportAllocs()
	b.ResetTimer()
	var sink uint64
	for i := 0; i < b.N; i++ {
		n := NewNodeView(buf)
		count := n.Count()
		for k := uint16(0); k < count; k++ {
			_, ptr, flags, err := n.GetLeafValueView(k)
			if err != nil {
				b.Fatal(err)
			}
			if flags&(FlagPointer|FlagTombstone) == FlagPointer {
				sink += ptr.Offset
			}
		}
	}
	_ = sink
}
