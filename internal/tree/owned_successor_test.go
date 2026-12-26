package tree

import (
	"bytes"
	"crypto/sha256"
	"path/filepath"
	"testing"
	"treedb.dev/engine/page"
	"treedb.dev/internal/node"
	"treedb.dev/internal/pager"
)

func TestOwnedSuccessorPrimarySelectionAndErrors(t *testing.T) {
	for _, kind := range []string{"put", "absence", "bad_base", "bad_base_type", "bad_component"} {
		t.Run(kind, func(t *testing.T) {
			p, err := pager.Open(filepath.Join(t.TempDir(), "index.db"), 65536)
			if err != nil {
				t.Fatal(err)
			}
			defer p.Close()
			if _, err := p.Alloc(2); err != nil {
				t.Fatal(err)
			}
			makeLeaf := func(keys, values []string) (uint64, []byte) {
				id, e := p.Alloc(1)
				if e != nil {
					t.Fatal(e)
				}
				image, e := p.GetForWrite(id)
				if e != nil {
					t.Fatal(e)
				}
				b := node.NewBuilder(image, page.PageTypeLeaf)
				b.SetPageID(id)
				for i, k := range keys {
					if e = b.AddLeafEntryWithRevision([]byte(k), []byte(values[i]), node.FlagInline, page.ValuePtr{}, 1); e != nil {
						t.Fatal(e)
					}
				}
				b.FinishNoNode()
				return id, image
			}
			baseID, baseImage := makeLeaf([]string{"a", "c"}, []string{"base-a", "base-c"})
			componentID, component := makeLeaf([]string{"c"}, []string{"delta-c"})
			if kind == "bad_base_type" {
				n := node.NewNode(baseImage)
				n.SetType(page.PageType(15))
				n.UpdateChecksum()
			}
			base := node.PrimaryOperand{Ref: page.PageChildRef(baseID), Digest: sha256.Sum256(baseImage)}
			entry := node.PrimaryDirectoryEntry{Key: []byte("c"), Revision: 1, Kind: node.PrimaryPut, Operand: node.PrimaryOperand{Ref: page.PageChildRef(componentID), Digest: sha256.Sum256(component)}}
			if kind == "absence" {
				entry = node.PrimaryDirectoryEntry{Key: []byte("c"), Revision: 1, Kind: node.PrimaryAbsence}
			}
			if kind == "bad_base" {
				base.Digest[0] ^= 1
			}
			if kind == "bad_component" {
				entry.Operand.Digest[0] ^= 1
			}
			root, e := p.Alloc(1)
			if e != nil {
				t.Fatal(e)
			}
			image, e := p.GetForWrite(root)
			if e != nil {
				t.Fatal(e)
			}
			if e = node.EncodePrimaryDirectory(image, root, 1, base, []node.PrimaryDirectoryEntry{entry}); e != nil {
				t.Fatal(e)
			}
			tr := New(p, nil, root)
			var key, leaf [page.PageSize]byte
			var scratch OwnedSuccessorScratch
			scratch.BeginLeafBatch()
			defer scratch.EndLeafBatch()
			got, ok, e := tr.SeekGEWithFixedScratch([]byte("b"), nil, key[:], leaf[:], &scratch, nil)
			if kind == "bad_base" || kind == "bad_base_type" || kind == "bad_component" {
				if kind == "bad_base_type" && e != node.ErrPrimaryDirectory {
					t.Fatalf("unsupported PRIMARY base type: %v", e)
				}
				if e == nil {
					t.Fatal("corrupt operand accepted")
				}
				return
			}
			if scratch.batchLeaf != nil {
				t.Fatal("PRIMARY retained a reusable leaf")
			}
			if e != nil || !ok || string(got.Key) != "c" {
				t.Fatalf("entry=%+v found=%v err=%v", got, ok, e)
			}
			if kind == "absence" {
				if got.Flags&node.FlagTombstone == 0 {
					t.Fatal("absence lost")
				}
			} else if string(got.Value) != "delta-c" {
				t.Fatal("equal-key PRIMARY precedence lost")
			}
			if _, ok, e = tr.SeekGEWithFixedScratch([]byte("d"), nil, key[:], leaf[:], &scratch, nil); e != nil || ok {
				t.Fatalf("absence=%v %v", ok, e)
			}
			if _, ok, e = tr.SeekGEWithFixedScratch([]byte("b"), []byte("c"), key[:], leaf[:], &scratch, nil); e != nil || ok {
				t.Fatalf("exclusive end=%v %v", ok, e)
			}
		})
	}
}

func TestOwnedSuccessorExternalLeafRefusesUnownedBuffer(t *testing.T) {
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
		if _, _, e := tr.SeekGEWithFixedScratch([]byte("k"), nil, key[:], leaf[:], &scratch, read); e != ErrOwnedIteratorLeafReader {
			t.Fatalf("unowned read accepted: %v", e)
		}
	}
	reads := 0
	read := func(_ page.LeafLogPtr, dst []byte) ([]byte, error) {
		reads++
		copy(dst[:page.PageSize], data)
		return dst[:page.PageSize], nil
	}
	if got, ok, e := tr.SeekGEWithFixedScratch([]byte("j"), nil, key[:], leaf[:], &scratch, read); e != nil || !ok || string(got.Value) != "v" {
		t.Fatalf("bounded leaf: %+v %v %v", got, ok, e)
	}
	if reads != 1 {
		t.Fatalf("external child read %d times, want one", reads)
	}
	if _, ok, e := tr.SeekGEWithFixedScratch([]byte("j"), []byte("k"), key[:], leaf[:], &scratch, read); e != nil || ok {
		t.Fatalf("exclusive external bound: found=%v err=%v", ok, e)
	}
	data[len(data)-1] ^= 1
	if _, _, e := tr.SeekGEWithFixedScratch([]byte("j"), nil, key[:], leaf[:], &scratch, read); e == nil {
		t.Fatal("corrupt external child accepted after a successful seek")
	}
	if reader.readUnsafeCalls != 0 {
		t.Fatal("global reader used")
	}
}

// The initial view is valid only inside one seek. A later seek must verify
// its root again, and reusing the caller's scratch must not cross tree owners.
func TestOwnedSuccessorCapturedRootsAndCorruption(t *testing.T) {
	for _, mode := range []string{"DATA_leaf", "DATA_internal", "PRIMARY"} {
		t.Run(mode, func(t *testing.T) {
			p, err := pager.Open(filepath.Join(t.TempDir(), "index.db"), 65536)
			if err != nil {
				t.Fatal(err)
			}
			defer p.Close()
			if _, err = p.Alloc(2); err != nil {
				t.Fatal(err)
			}
			alloc := func() (uint64, []byte) {
				id, e := p.Alloc(1)
				if e != nil {
					t.Fatal(e)
				}
				image, e := p.GetForWrite(id)
				if e != nil {
					t.Fatal(e)
				}
				return id, image
			}
			makeLeaf := func(k, v string) (uint64, []byte) {
				id, image := alloc()
				b := node.NewBuilder(image, page.PageTypeLeaf)
				b.SetPageID(id)
				if k != "" {
					if e := b.AddLeafEntryWithRevision([]byte(k), []byte(v), node.FlagInline, page.ValuePtr{}, 7); e != nil {
						t.Fatal(e)
					}
				}
				b.FinishNoNode()
				return id, image
			}
			emptyID, _ := makeLeaf("", "")
			oldLeafID, oldLeaf := makeLeaf("m", "old")
			newLeafID, _ := makeLeaf("m", "new")
			makeRoot := func(leafID uint64) (uint64, []byte, []byte) {
				if mode == "DATA_leaf" {
					image, e := p.Get(leafID)
					if e != nil {
						t.Fatal(e)
					}
					return leafID, image, image
				}
				baseID, baseImage := alloc()
				b := node.NewBuilder(baseImage, page.PageTypeInternal)
				b.SetPageID(baseID)
				if e := b.AddInternalChild([]byte("a"), emptyID); e != nil {
					t.Fatal(e)
				}
				if e := b.AddInternalChild([]byte("m"), leafID); e != nil {
					t.Fatal(e)
				}
				b.FinishNoNode()
				if mode != "PRIMARY" {
					return baseID, baseImage, baseImage
				}
				id, image := alloc()
				base := node.PrimaryOperand{Ref: page.PageChildRef(baseID), Digest: sha256.Sum256(baseImage)}
				if e := node.EncodePrimaryDirectory(image, id, 1, base, nil); e != nil {
					t.Fatal(e)
				}
				return id, image, baseImage
			}
			oldRootID, oldRoot, oldBase := makeRoot(oldLeafID)
			newRootID, _, _ := makeRoot(newLeafID)
			oldTree, newTree := New(p, nil, oldRootID), New(p, nil, newRootID)
			var key, leaf [page.PageSize]byte
			var scratch OwnedSuccessorScratch
			seek := func(tr *Tree, start, want string) {
				t.Helper()
				got, ok, e := tr.SeekGEWithFixedScratch([]byte(start), nil, key[:], leaf[:], &scratch, nil)
				if e != nil || !ok || string(got.Key) != "m" || string(got.Value) != want || got.Revision != 7 {
					t.Fatalf("seek %q: %+v %v %v", start, got, ok, e)
				}
			}
			// Both direct descent and an empty first child followed by ancestor
			// reload must preserve the captured immutable root's result.
			for _, start := range []string{"a", "m"} {
				seek(oldTree, start, "old")
				seek(newTree, start, "new")
				seek(oldTree, start, "old")
			}
			for _, image := range [][]byte{oldRoot, oldBase, oldLeaf} {
				// Corrupt bytes outside the structural fields without updating CRC.
				image[len(image)-1] ^= 1
				if _, _, e := oldTree.SeekGEWithFixedScratch([]byte("m"), nil, key[:], leaf[:], &scratch, nil); e == nil {
					t.Fatal("corruption accepted after previous successful seek")
				}
				seek(newTree, "m", "new")
				image[len(image)-1] ^= 1
				seek(oldTree, "m", "old")
			}
		})
	}
}

func TestOwnedSuccessorUnsupportedRootType(t *testing.T) {
	p, err := pager.Open(filepath.Join(t.TempDir(), "index.db"), 65536)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if _, err = p.Alloc(3); err != nil {
		t.Fatal(err)
	}
	image, err := p.GetForWrite(2)
	if err != nil {
		t.Fatal(err)
	}
	n := node.NewNode(image)
	n.SetPageID(2)
	n.SetType(page.PageTypeFreelist)
	n.UpdateChecksum()
	tr := New(p, nil, 2)
	var key, leaf [page.PageSize]byte
	var scratch OwnedSuccessorScratch
	if _, _, err = tr.SeekGEWithFixedScratch(nil, nil, key[:], leaf[:], &scratch, nil); err != page.ErrInvalidPageType {
		t.Fatalf("unsupported root: got %v want %v", err, page.ErrInvalidPageType)
	}
}

type dirtyTwigLeafSpec struct {
	key string
	val string
	del bool
	rev page.EntryRevision
}

// buildDirtyTwigFixture constructs a height-1 (if singleTwig) or height-2
// (two sibling dirty twigs under a height-2 root) leaf-log tree with
// multi-run delta overlays (overwrites, tombstones, inserts before/between/after
// base keys) and returns the Tree, a caller-admitted readLeaf callback, and
// a trackedValueReader that must never be invoked via ReadUnsafe.
func buildDirtyTwigFixture(t *testing.T, height2 bool) (*Tree, func(page.LeafLogPtr, []byte) ([]byte, error), *trackedValueReader, func()) {
	t.Helper()
	p, err := pager.Open(filepath.Join(t.TempDir(), "index.db"), 65536)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := p.Alloc(2); err != nil {
		_ = p.Close()
		t.Fatal(err)
	}
	reader := &trackedValueReader{mapValueReader: newMapValueReader()}
	nextOff := uint64(4096)
	putLeaf := func(entries []dirtyTwigLeafSpec) page.LeafLogPtr {
		buf := make([]byte, page.PageSize)
		b := node.NewBuilderWithOptions(buf, page.PageTypeLeaf, node.BuilderOptions{
			LeafPrefixCompression: true,
			LeafColumnar:          true,
		})
		for _, e := range entries {
			flags := byte(node.FlagInline)
			var val []byte
			if e.del {
				flags = node.FlagTombstone
			} else {
				val = []byte(e.val)
			}
			if err := b.AddLeafEntryWithRevision([]byte(e.key), val, flags, page.ValuePtr{}, e.rev); err != nil {
				t.Fatalf("AddLeafEntryWithRevision(%q): %v", e.key, err)
			}
		}
		b.FinishNoNode()
		ptr := page.LeafLogPtr{
			FileID:           3,
			Offset:           nextOff,
			RecordLengthHint: page.PageSize,
		}.WithKnownNoValuePtrs(true)
		nextOff += page.PageSize
		reader.values[ptr.ValuePtr()] = buf
		return ptr
	}

	buildDirtyTwig := func(baseLeaves [][]dirtyTwigLeafSpec, runSpecs [node.TwigMetaRunCount][]struct {
		entries    []dirtyTwigLeafSpec
		firstChild uint16
		lastChild  uint16
	}) uint64 {
		twigID, err := p.Alloc(1)
		if err != nil {
			t.Fatal(err)
		}
		metaID, err := p.Alloc(1)
		if err != nil {
			t.Fatal(err)
		}
		bloomID, err := p.Alloc(1)
		if err != nil {
			t.Fatal(err)
		}
		cleanBuf := make([]byte, page.PageSize)
		b := node.NewBuilderWithOptions(cleanBuf, page.PageTypeInternal, node.BuilderOptions{
			InternalPrefixCompression: true,
			InternalCompactChildRefs:  true,
		})
		b.SetPageID(twigID)
		for _, entries := range baseLeaves {
			ptr := putLeaf(entries)
			if err := b.AddInternalChildRef([]byte(entries[0].key), page.LeafLogChildRef(ptr)); err != nil {
				t.Fatalf("AddInternalChildRef: %v", err)
			}
		}
		cleanNode := b.Finish()

		var meta node.TwigMetaData
		for r := 0; r < node.TwigMetaRunCount; r++ {
			for _, rs := range runSpecs[r] {
				ptr := putLeaf(rs.entries)
				if err := meta.AddRunDesc(r, node.TwigDeltaPageDesc{
					Ptr:        ptr,
					FirstChild: rs.firstChild,
					LastChild:  rs.lastChild,
				}); err != nil {
					t.Fatalf("AddRunDesc(%d): %v", r, err)
				}
				for _, e := range rs.entries {
					meta.AddBloomHash(r, node.TwigBloomHash([]byte(e.key)))
				}
			}
		}
		metaImg, err := p.GetForWrite(metaID)
		if err != nil {
			t.Fatal(err)
		}
		bloomImg, err := p.GetForWrite(bloomID)
		if err != nil {
			t.Fatal(err)
		}
		if err := meta.EncodeInto(metaImg, metaID, bloomImg, bloomID); err != nil {
			t.Fatalf("EncodeInto: %v", err)
		}
		twigImg, err := p.GetForWrite(twigID)
		if err != nil {
			t.Fatal(err)
		}
		ok, err := node.CopyInternalWithTwigMeta(twigImg, cleanNode, twigID, metaID)
		if err != nil || !ok {
			t.Fatalf("CopyInternalWithTwigMeta ok=%v err=%v", ok, err)
		}
		return twigID
	}

	// Twig 0: base keys b02, b05 | b10, b15
	//   run[0]: b00 (insert before base), b05 (overwrite v1), b10 (overwrite v1), b18 (insert after base)
	//   run[2]: b05 (tombstone masks run[0] & base!), b07 (insert between leaves)
	//   run[3]: b10 (overwrite v3 wins over run[0] & base!)
	twig0 := buildDirtyTwig(
		[][]dirtyTwigLeafSpec{
			{{key: "b02", val: "base-02", rev: 1}, {key: "b05", val: "base-05", rev: 1}},
			{{key: "b10", val: "base-10", rev: 1}, {key: "b15", val: "base-15", rev: 1}},
		},
		[node.TwigMetaRunCount][]struct {
			entries    []dirtyTwigLeafSpec
			firstChild uint16
			lastChild  uint16
		}{
			0: {
				{entries: []dirtyTwigLeafSpec{{key: "b00", val: "r0-00", rev: 2}, {key: "b05", val: "r0-05", rev: 2}}, firstChild: 0, lastChild: 0},
				{entries: []dirtyTwigLeafSpec{{key: "b10", val: "r0-10", rev: 2}, {key: "b18", val: "r0-18", rev: 2}}, firstChild: 1, lastChild: 1},
			},
			2: {
				{entries: []dirtyTwigLeafSpec{{key: "b05", del: true, rev: 3}, {key: "b07", val: "r2-07", rev: 3}}, firstChild: 0, lastChild: 0},
			},
			3: {
				{entries: []dirtyTwigLeafSpec{{key: "b10", val: "r3-10", rev: 4}}, firstChild: 1, lastChild: 1},
			},
		},
	)

	rootID := twig0
	if height2 {
		// Twig 1: base keys c05, c10
		//   run[1]: c02 (insert before base), c05 (tombstone), c12 (insert after base)
		twig1 := buildDirtyTwig(
			[][]dirtyTwigLeafSpec{
				{{key: "c05", val: "base-c05", rev: 1}, {key: "c10", val: "base-c10", rev: 1}},
			},
			[node.TwigMetaRunCount][]struct {
				entries    []dirtyTwigLeafSpec
				firstChild uint16
				lastChild  uint16
			}{
				1: {
					{entries: []dirtyTwigLeafSpec{{key: "c02", val: "r1-c02", rev: 2}, {key: "c05", del: true, rev: 2}, {key: "c12", val: "r1-c12", rev: 2}}, firstChild: 0, lastChild: 0},
				},
			},
		)
		rootID, err = p.Alloc(1)
		if err != nil {
			t.Fatal(err)
		}
		rootImg, err := p.GetForWrite(rootID)
		if err != nil {
			t.Fatal(err)
		}
		rb := node.NewBuilderWithOptions(rootImg, page.PageTypeInternal, node.BuilderOptions{
			InternalPrefixCompression: true,
			InternalCompactChildRefs:  true,
		})
		rb.SetPageID(rootID)
		if err := rb.AddInternalChild([]byte("b00"), twig0); err != nil {
			t.Fatal(err)
		}
		if err := rb.AddInternalChild([]byte("c00"), twig1); err != nil {
			t.Fatal(err)
		}
		rb.FinishNoNode()
		node.SetTwigSubtreeDirtyFlag(rootImg)
	}

	tr := New(p, reader, rootID)
	readLeaf := func(ptr page.LeafLogPtr, dst []byte) ([]byte, error) {
		raw, ok := reader.values[ptr.ValuePtr()]
		if !ok {
			return nil, ErrKeyNotFound
		}
		copy(dst[:page.PageSize], raw)
		return dst[:page.PageSize], nil
	}
	return tr, readLeaf, reader, func() { _ = p.Close() }
}

func TestOwnedSuccessorDirtyTwigHeight1AndHeight2(t *testing.T) {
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
			scratch.BeginLeafBatch()
			defer scratch.EndLeafBatch()

			// Unowned buffer and nil reader MUST fail closed with ErrOwnedIteratorLeafReader
			// (covering both delta runs and base leaves).
			unowned := make([]byte, page.PageSize)
			for _, badRead := range []func(page.LeafLogPtr, []byte) ([]byte, error){
				nil,
				func(ptr page.LeafLogPtr, _ []byte) ([]byte, error) {
					copy(unowned, reader.values[ptr.ValuePtr()])
					return unowned, nil
				},
			} {
				if _, _, err := tr.SeekGEWithFixedScratch([]byte("b00"), nil, keyBuf[:], leafBuf[:], &scratch, badRead); err != ErrOwnedIteratorLeafReader {
					t.Fatalf("unowned read accepted: got %v want ErrOwnedIteratorLeafReader", err)
				}
			}

			type wantEntry struct {
				key string
				val string
				del bool
			}
			expected := []wantEntry{
				{key: "b00", val: "r0-00"},
				{key: "b02", val: "base-02"},
				{key: "b05", del: true},
				{key: "b07", val: "r2-07"},
				{key: "b10", val: "r3-10"},
				{key: "b15", val: "base-15"},
				{key: "b18", val: "r0-18"},
			}
			if height2 {
				expected = append(expected,
					wantEntry{key: "c02", val: "r1-c02"},
					wantEntry{key: "c05", del: true},
					wantEntry{key: "c10", val: "base-c10"},
					wantEntry{key: "c12", val: "r1-c12"},
				)
			}

			// Walk full domain using repeated SeekGEWithFixedScratch (with BeginLeafBatch active).
			var cur []byte
			for i, want := range expected {
				got, ok, err := tr.SeekGEWithFixedScratch(cur, nil, keyBuf[:], leafBuf[:], &scratch, readLeaf)
				if err != nil || !ok {
					t.Fatalf("step %d start=%q: found=%v err=%v", i, cur, ok, err)
				}
				if scratch.batchLeaf != nil {
					t.Fatalf("step %d: dirty twig cached unmerged batchLeaf", i)
				}
				if string(got.Key) != want.key {
					t.Fatalf("step %d start=%q: key=%q want %q", i, cur, got.Key, want.key)
				}
				isDel := got.Flags&node.FlagTombstone != 0
				if isDel != want.del {
					t.Fatalf("step %d key=%q: del=%v want %v", i, got.Key, isDel, want.del)
				}
				if !want.del && string(got.Value) != want.val {
					t.Fatalf("step %d key=%q: val=%q want %q", i, got.Key, got.Value, want.val)
				}
				cur = append(append([]byte(nil), got.Key...), 0x00)
			}
			if got, ok, err := tr.SeekGEWithFixedScratch(cur, nil, keyBuf[:], leafBuf[:], &scratch, readLeaf); err != nil || ok {
				t.Fatalf("past end start=%q: got=%+v ok=%v err=%v", cur, got, ok, err)
			}

			// Exclusive upper bound tests.
			if got, ok, err := tr.SeekGEWithFixedScratch([]byte("b06"), []byte("b07"), keyBuf[:], leafBuf[:], &scratch, readLeaf); err != nil || ok {
				t.Fatalf("[b06,b07): got=%+v ok=%v err=%v", got, ok, err)
			}
			if got, ok, err := tr.SeekGEWithFixedScratch([]byte("b05"), []byte("b06"), keyBuf[:], leafBuf[:], &scratch, readLeaf); err != nil || !ok || string(got.Key) != "b05" || got.Flags&node.FlagTombstone == 0 {
				t.Fatalf("[b05,b06): got=%+v ok=%v err=%v want tombstone b05", got, ok, err)
			}
			if height2 {
				// Past end of twig0, lands on twig1's delta-only key c02!
				if got, ok, err := tr.SeekGEWithFixedScratch([]byte("b99"), []byte("c03"), keyBuf[:], leafBuf[:], &scratch, readLeaf); err != nil || !ok || string(got.Key) != "c02" || string(got.Value) != "r1-c02" {
					t.Fatalf("[b99,c03): got=%+v ok=%v err=%v want c02/r1-c02", got, ok, err)
				}
			}
			if reader.readUnsafeCalls != 0 {
				t.Fatalf("global valueReader.ReadUnsafe called %d times, want 0", reader.readUnsafeCalls)
			}
		})
	}
}

func TestSeekGEAndSeekLTWithFixedScratchDirtyTwigLongKeysZeroAlloc(t *testing.T) {
	p, err := pager.Open(filepath.Join(t.TempDir(), "index.db"), 65536)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = p.Close() }()
	if _, err := p.Alloc(2); err != nil {
		t.Fatal(err)
	}
	reader := &trackedValueReader{mapValueReader: newMapValueReader()}
	nextOff := uint64(4096)
	putLeaf := func(entries []dirtyTwigLeafSpec) page.LeafLogPtr {
		buf := make([]byte, page.PageSize)
		b := node.NewBuilderWithOptions(buf, page.PageTypeLeaf, node.BuilderOptions{
			LeafPrefixCompression: true,
			LeafColumnar:          true,
			EntryRevisions:        true,
		})
		for _, e := range entries {
			flags := byte(node.FlagInline)
			var val []byte
			if e.del {
				flags = node.FlagTombstone
			} else {
				val = []byte(e.val)
			}
			if err := b.AddLeafEntryWithRevision([]byte(e.key), val, flags, page.ValuePtr{}, e.rev); err != nil {
				t.Fatalf("AddLeafEntryWithRevision: %v", err)
			}
		}
		b.FinishNoNode()
		ptr := page.LeafLogPtr{
			FileID:           5,
			Offset:           nextOff,
			RecordLengthHint: page.PageSize,
		}.WithKnownNoValuePtrs(true)
		nextOff += page.PageSize
		reader.values[ptr.ValuePtr()] = buf
		return ptr
	}

	pad := string(bytes.Repeat([]byte("L"), 580))
	k0 := "long-00-" + pad
	k1 := "long-01-" + pad
	k2 := "long-02-" + pad
	k3 := "long-03-" + pad

	twigID, err := p.Alloc(1)
	if err != nil {
		t.Fatal(err)
	}
	metaID, err := p.Alloc(1)
	if err != nil {
		t.Fatal(err)
	}
	bloomID, err := p.Alloc(1)
	if err != nil {
		t.Fatal(err)
	}

	cleanBuf := make([]byte, page.PageSize)
	ib := node.NewBuilderWithOptions(cleanBuf, page.PageTypeInternal, node.BuilderOptions{
		InternalPrefixCompression: true,
		InternalCompactChildRefs:  true,
	})
	ib.SetPageID(twigID)
	basePtr := putLeaf([]dirtyTwigLeafSpec{
		{key: k1, val: "base-1", rev: 1},
		{key: k3, val: "base-3", rev: 1},
	})
	if err := ib.AddInternalChildRef([]byte(k1), page.LeafLogChildRef(basePtr)); err != nil {
		t.Fatal(err)
	}
	cleanNode := ib.Finish()

	deltaPtr := putLeaf([]dirtyTwigLeafSpec{
		{key: k0, val: "delta-0", rev: 2},
		{key: k1, del: true, rev: 2},
		{key: k2, val: "delta-2", rev: 2},
	})
	var meta node.TwigMetaData
	meta.RunKeys[0] = 3
	if err := meta.AddRunDesc(0, node.TwigDeltaPageDesc{Ptr: deltaPtr, FirstChild: 0, LastChild: 0}); err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{k0, k1, k2} {
		meta.AddBloomHash(0, node.TwigBloomHash([]byte(k)))
	}
	metaImg, err := p.GetForWrite(metaID)
	if err != nil {
		t.Fatal(err)
	}
	bloomImg, err := p.GetForWrite(bloomID)
	if err != nil {
		t.Fatal(err)
	}
	if err := meta.EncodeInto(metaImg, metaID, bloomImg, bloomID); err != nil {
		t.Fatal(err)
	}
	twigImg, err := p.GetForWrite(twigID)
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := node.CopyInternalWithTwigMeta(twigImg, cleanNode, twigID, metaID); err != nil || !ok {
		t.Fatalf("CopyInternalWithTwigMeta ok=%v err=%v", ok, err)
	}

	tr := New(p, reader, twigID)
	readLeaf := func(ptr page.LeafLogPtr, dst []byte) ([]byte, error) {
		raw, ok := reader.values[ptr.ValuePtr()]
		if !ok {
			return nil, ErrKeyNotFound
		}
		copy(dst[:page.PageSize], raw)
		return dst[:page.PageSize], nil
	}

	var keyBuf, leafBuf [page.PageSize]byte
	var scratch OwnedSuccessorScratch
	k0b, k1b, k2b, k3b := []byte(k0), []byte(k1), []byte(k2), []byte(k3)

	// Verify exact parity for 600-byte keys (GE & LT).
	if got, ok, err := tr.SeekGEWithFixedScratch(k0b, nil, keyBuf[:], leafBuf[:], &scratch, readLeaf); err != nil || !ok || !bytes.Equal(got.Key, k0b) || string(got.Value) != "delta-0" {
		t.Fatalf("SeekGE(k0): got=%q/%q ok=%v err=%v", got.Key, got.Value, ok, err)
	}
	if got, ok, err := tr.SeekGEWithFixedScratch(k1b, nil, keyBuf[:], leafBuf[:], &scratch, readLeaf); err != nil || !ok || !bytes.Equal(got.Key, k1b) || got.Flags&node.FlagTombstone == 0 {
		t.Fatalf("SeekGE(k1): got=%q flags=%d ok=%v err=%v want tombstone", got.Key, got.Flags, ok, err)
	}
	if got, ok, err := tr.SeekLTWithFixedScratch(nil, k3b, keyBuf[:], leafBuf[:], &scratch, readLeaf); err != nil || !ok || !bytes.Equal(got.Key, k2b) || string(got.Value) != "delta-2" {
		t.Fatalf("SeekLT(k3): got=%q/%q ok=%v err=%v", got.Key, got.Value, ok, err)
	}
	if got, ok, err := tr.SeekLTWithFixedScratch(nil, k2b, keyBuf[:], leafBuf[:], &scratch, readLeaf); err != nil || !ok || !bytes.Equal(got.Key, k1b) || got.Flags&node.FlagTombstone == 0 {
		t.Fatalf("SeekLT(k2): got=%q flags=%d ok=%v err=%v want tombstone", got.Key, got.Flags, ok, err)
	}

	// Verify 0 heap allocations on >512 B keys for BOTH SeekGEWithFixedScratch and SeekLTWithFixedScratch!
	geAllocs := testing.AllocsPerRun(50, func() {
		got, ok, err := tr.SeekGEWithFixedScratch(k0b, nil, keyBuf[:], leafBuf[:], &scratch, readLeaf)
		if err != nil || !ok || !bytes.Equal(got.Key, k0b) {
			t.Fatalf("SeekGE zero-alloc check failed: ok=%v err=%v", ok, err)
		}
	})
	if geAllocs != 0 {
		t.Fatalf("SeekGEWithFixedScratch dirty-twig long key allocs=%v, want 0", geAllocs)
	}
	ltAllocs := testing.AllocsPerRun(50, func() {
		got, ok, err := tr.SeekLTWithFixedScratch(nil, k3b, keyBuf[:], leafBuf[:], &scratch, readLeaf)
		if err != nil || !ok || !bytes.Equal(got.Key, k2b) {
			t.Fatalf("SeekLT zero-alloc check failed: ok=%v err=%v", ok, err)
		}
	})
	if ltAllocs != 0 {
		t.Fatalf("SeekLTWithFixedScratch dirty-twig long key allocs=%v, want 0", ltAllocs)
	}
	if reader.readUnsafeCalls != 0 {
		t.Fatalf("global valueReader.ReadUnsafe called %d times, want 0", reader.readUnsafeCalls)
	}
}
