package tree

import (
	"path/filepath"
	"testing"

	"treedb.dev/engine/page"
	"treedb.dev/internal/node"
	"treedb.dev/internal/pager"
)

// A split DATA root exercises strict bounds, crossing back over an empty leaf,
// tombstone metadata and pointer metadata without reading pointer values.
func TestOwnedPredecessorSplitBoundsAndMetadata(t *testing.T) {
	p, err := pager.Open(filepath.Join(t.TempDir(), "index.db"), 65536)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if _, err = p.Alloc(2); err != nil {
		t.Fatal(err)
	}
	keys := []string{"a", "m", "z"}
	children := make([]uint64, 3)
	ptr := page.ValuePtr{FileID: 7, Offset: 12, Length: 19}
	for i, k := range keys {
		children[i], err = p.Alloc(1)
		if err != nil {
			t.Fatal(err)
		}
		image, e := p.GetForWrite(children[i])
		if e != nil {
			t.Fatal(e)
		}
		b := node.NewBuilder(image, page.PageTypeLeaf)
		b.SetPageID(children[i])
		if i != 1 {
			flags := byte(node.FlagTombstone)
			if i == 2 {
				flags = node.FlagPointer
			}
			if e = b.AddLeafEntryWithRevision([]byte(k), nil, flags, ptr, page.EntryRevision(i+1)); e != nil {
				t.Fatal(e)
			}
		}
		b.FinishNoNode()
	}
	root, err := p.Alloc(1)
	if err != nil {
		t.Fatal(err)
	}
	image, err := p.GetForWrite(root)
	if err != nil {
		t.Fatal(err)
	}
	b := node.NewBuilder(image, page.PageTypeInternal)
	b.SetPageID(root)
	for i, k := range keys {
		if err = b.AddInternalChild([]byte(k), children[i]); err != nil {
			t.Fatal(err)
		}
	}
	b.FinishNoNode()
	tr := New(p, nil, root)
	var key, leaf [page.PageSize]byte
	var scratch OwnedSuccessorScratch
	for _, tc := range []struct{ start, end, want string }{
		{"", "", "z"}, {"", "z", "a"}, {"", "m", "a"}, {"a", "b", "a"}, {"b", "z", ""}, {"", "a", ""}, {"z", "z", ""},
	} {
		var start, end []byte
		if tc.start != "" {
			start = []byte(tc.start)
		}
		if tc.end != "" {
			end = []byte(tc.end)
		}
		got, ok, e := tr.SeekLTWithFixedScratch(start, end, key[:], leaf[:], &scratch, nil)
		if e != nil || ok != (tc.want != "") || (ok && string(got.Key) != tc.want) {
			t.Fatalf("[%q,%q): key=%q found=%v err=%v", tc.start, tc.end, got.Key, ok, e)
		}
		if ok && tc.want == "a" && (got.Flags&node.FlagTombstone == 0 || got.Revision != 1) {
			t.Fatal("tombstone metadata lost")
		}
		if ok && tc.want == "z" && (got.Flags&node.FlagPointer == 0 || got.ValuePtr != ptr || got.Revision != 3) {
			t.Fatal("pointer metadata lost")
		}
	}
}

func TestOwnedPredecessorExternalLeafBorrowedBuffer(t *testing.T) {
	ptr := page.LeafLogPtr{FileID: 1, Offset: 8}
	data := make([]byte, page.PageSize)
	n := node.NewNode(data)
	n.SetType(page.PageTypeLeaf)
	n.AddLeafEntry([]byte("k"), []byte("v"), node.FlagInline, page.ValuePtr{})
	n.UpdateChecksum()
	reader := &trackedValueReader{mapValueReader: newMapValueReader()}
	reader.values[ptr.ValuePtr()] = data
	tr, closeTree := newTreeWithLeafLogRoot(t, reader, nil, ptr)
	defer closeTree()
	var key, leaf [page.PageSize]byte
	var scratch OwnedSuccessorScratch
	for _, read := range []func(page.LeafLogPtr, []byte) ([]byte, error){nil, func(_ page.LeafLogPtr, _ []byte) ([]byte, error) { return data, nil }} {
		if _, _, err := tr.SeekLTWithFixedScratch(nil, nil, key[:], leaf[:], &scratch, read); err != ErrOwnedIteratorLeafReader {
			t.Fatalf("unowned buffer accepted: %v", err)
		}
	}
	read := func(_ page.LeafLogPtr, dst []byte) ([]byte, error) {
		copy(dst[:page.PageSize], data)
		return dst[:page.PageSize], nil
	}
	got, ok, err := tr.SeekLTWithFixedScratch(nil, nil, key[:], leaf[:], &scratch, read)
	if err != nil || !ok || string(got.Key) != "k" || string(got.Value) != "v" {
		t.Fatalf("bounded leaf key=%q value=%q found=%v err=%v", got.Key, got.Value, ok, err)
	}
	if reader.readUnsafeCalls != 0 {
		t.Fatal("global reader used")
	}
}

func TestOwnedPredecessorDirtyTwigHeight1AndHeight2(t *testing.T) {
	for _, height2 := range []bool{false, true} {
		name := "height1"
		if height2 {
			name = "height2"
		}
		t.Run(name, func(t *testing.T) {
			tr, readLeaf, reader, cleanup := buildDirtyTwigFixture(t, height2)
			defer cleanup()

			var keyBuf, leafBuf [page.PageSize]byte
			var scratch OwnedSuccessorScratch

			// Unowned buffer and nil reader MUST fail closed with ErrOwnedIteratorLeafReader.
			unowned := make([]byte, page.PageSize)
			for _, badRead := range []func(page.LeafLogPtr, []byte) ([]byte, error){
				nil,
				func(ptr page.LeafLogPtr, _ []byte) ([]byte, error) {
					copy(unowned, reader.values[ptr.ValuePtr()])
					return unowned, nil
				},
			} {
				if _, _, err := tr.SeekLTWithFixedScratch(nil, nil, keyBuf[:], leafBuf[:], &scratch, badRead); err != ErrOwnedIteratorLeafReader {
					t.Fatalf("unowned read accepted: got %v want ErrOwnedIteratorLeafReader", err)
				}
			}

			type wantEntry struct {
				key string
				val string
				del bool
			}
			expectedAsc := []wantEntry{
				{key: "b00", val: "r0-00"},
				{key: "b02", val: "base-02"},
				{key: "b05", del: true},
				{key: "b07", val: "r2-07"},
				{key: "b10", val: "r3-10"},
				{key: "b15", val: "base-15"},
				{key: "b18", val: "r0-18"},
			}
			if height2 {
				expectedAsc = append(expectedAsc,
					wantEntry{key: "c02", val: "r1-c02"},
					wantEntry{key: "c05", del: true},
					wantEntry{key: "c10", val: "base-c10"},
					wantEntry{key: "c12", val: "r1-c12"},
				)
			}

			// Walk full domain in reverse via repeated SeekLTWithFixedScratch.
			var curEnd []byte
			for i := len(expectedAsc) - 1; i >= 0; i-- {
				want := expectedAsc[i]
				got, ok, err := tr.SeekLTWithFixedScratch(nil, curEnd, keyBuf[:], leafBuf[:], &scratch, readLeaf)
				if err != nil || !ok {
					t.Fatalf("rev step %d end=%q: found=%v err=%v", i, curEnd, ok, err)
				}
				if string(got.Key) != want.key {
					t.Fatalf("rev step %d end=%q: key=%q want %q", i, curEnd, got.Key, want.key)
				}
				isDel := got.Flags&node.FlagTombstone != 0
				if isDel != want.del {
					t.Fatalf("rev step %d key=%q: del=%v want %v", i, got.Key, isDel, want.del)
				}
				if !want.del && string(got.Value) != want.val {
					t.Fatalf("rev step %d key=%q: val=%q want %q", i, got.Key, got.Value, want.val)
				}
				curEnd = append([]byte(nil), got.Key...)
			}
			if got, ok, err := tr.SeekLTWithFixedScratch(nil, curEnd, keyBuf[:], leafBuf[:], &scratch, readLeaf); err != nil || ok {
				t.Fatalf("before first end=%q: got=%+v ok=%v err=%v", curEnd, got, ok, err)
			}

			// Inclusive lower-bound start checks + sibling climb from twig1 to twig0.
			if got, ok, err := tr.SeekLTWithFixedScratch([]byte("b08"), []byte("b10"), keyBuf[:], leafBuf[:], &scratch, readLeaf); err != nil || ok {
				t.Fatalf("[b08,b10): got=%+v ok=%v err=%v", got, ok, err)
			}
			if got, ok, err := tr.SeekLTWithFixedScratch([]byte("b05"), []byte("b06"), keyBuf[:], leafBuf[:], &scratch, readLeaf); err != nil || !ok || string(got.Key) != "b05" || got.Flags&node.FlagTombstone == 0 {
				t.Fatalf("[b05,b06): got=%+v ok=%v err=%v want tombstone b05", got, ok, err)
			}
			if height2 {
				// Before first key of twig1 (c02), climbs back to twig0's delta-only key b18!
				if got, ok, err := tr.SeekLTWithFixedScratch([]byte("b17"), []byte("c02"), keyBuf[:], leafBuf[:], &scratch, readLeaf); err != nil || !ok || string(got.Key) != "b18" || string(got.Value) != "r0-18" {
					t.Fatalf("[b17,c02): got=%+v ok=%v err=%v want b18/r0-18", got, ok, err)
				}
			}
			if reader.readUnsafeCalls != 0 {
				t.Fatalf("global valueReader.ReadUnsafe called %d times, want 0", reader.readUnsafeCalls)
			}
		})
	}
}
