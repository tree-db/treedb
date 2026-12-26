package tree

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"treedb.dev/engine/page"
	"treedb.dev/internal/iterator"
	"treedb.dev/internal/node"
)

func TestOwnedProjectionWorkspaceReuseAndAdmission(t *testing.T) {
	for _, options := range []node.BuilderOptions{{EntryRevisions: true}, {LeafPrefixCompression: true, EntryRevisions: true}, {LeafColumnar: true, EntryRevisions: true}, {LeafPrefixCompression: true, LeafColumnar: true, EntryRevisions: true}} {
		tr, keys, _, read := ownedSeekTree(t, options)
		var workspace OwnedPointerProjectionWorkspace
		calls := 0
		admit := func(n uint64) error {
			calls++
			if n != OwnedPointerProjectionAllocationSize() {
				t.Fatalf("raw storage charge %d", n)
			}
			return nil
		}
		var previous iterator.UnsafeIterator
		for _, i := range []int{7, 31, 3, 69} {
			it, err := tr.OwnedPointerProjectionIteratorWithWorkspace(keys[1], keys[70], read, &workspace, admit)
			if err != nil {
				t.Fatal(err)
			}
			if previous != nil && it != previous {
				t.Fatal("ordinary backing was replaced")
			}
			it.Seek(keys[i])
			if !it.Valid() || !bytes.Equal(it.UnsafeKey(), keys[i]) {
				t.Fatalf("seek %d: %v", i, it.Error())
			}
			_, ptr, flags, revision := iterator.UnsafeEntryWithRevision(it)
			if revision != page.EntryRevision(i+1) || (i%3 == 1 && (flags&node.FlagPointer == 0 || ptr.FileID != 7)) || (i%3 == 2 && flags&node.FlagTombstone == 0) {
				t.Fatal("reused entry metadata changed")
			}
			clone := it.KeyCopy(nil)
			if other, err := tr.OwnedPointerProjectionIteratorWithWorkspace(nil, nil, read, &workspace, admit); !errors.Is(err, ErrOwnedProjectionWorkspaceBusy) || other != nil {
				t.Fatal("overlapping workspace loan accepted")
			}
			sibling := tr.OwnedPointerProjectionIterator(nil, nil, read)
			sibling.Seek(keys[48])
			if !bytes.Equal(it.UnsafeKey(), keys[i]) {
				t.Fatal("independent constructor changed borrowed key")
			}
			_ = sibling.Close()
			if err := it.Close(); err != nil {
				t.Fatal(err)
			}
			workspace.Reset()
			if workspace.InUse() || workspace.ordinary.iterator.tree != nil || workspace.ordinary.iterator.boundedLeafReader != nil {
				t.Fatal("reset retains iterator owner")
			}
			for _, frame := range workspace.ordinary.stack {
				if frame.Node.Data() != nil {
					t.Fatal("reset retains stack page")
				}
			}
			if !bytes.Equal(clone, keys[i]) {
				t.Fatal("owned key changed after reset")
			}
			previous = it
		}
		if calls != 1 || workspace.primary != nil {
			t.Fatalf("ordinary layouts calls=%d full=%v", calls, workspace.primary != nil)
		}
		var blocked OwnedPointerProjectionWorkspace
		sentinel := errors.New("refused")
		if it, err := tr.OwnedPointerProjectionIteratorWithWorkspace(nil, nil, read, &blocked, func(uint64) error { return sentinel }); !errors.Is(err, sentinel) || it != nil || blocked.InUse() || blocked.ordinary != nil {
			t.Fatal("refused construction allocated storage")
		}
	}
}

func TestOwnedProjectionWorkspacePrimaryAuthentication(t *testing.T) {
	var workspace OwnedPointerProjectionWorkspace
	calls := 0
	admit := func(uint64) error { calls++; return nil }
	for _, corrupt := range []string{"", "base", "component", "directory", ""} {
		tr, keys, read := ownedProjectionLayoutPrimary(t, corrupt)
		it, err := tr.OwnedPointerProjectionIteratorWithWorkspace(nil, nil, read, &workspace, admit)
		if err != nil {
			t.Fatal(err)
		}
		if it.Error() == nil {
			it.Seek(keys[7])
		}
		if corrupt != "" {
			if it.Valid() || it.Error() == nil {
				t.Fatal("cached workspace bypassed original PRIMARY authentication")
			}
		} else {
			value, _, flags, rev := iterator.UnsafeEntryWithRevision(it)
			if !it.Valid() || string(value) != "delta" || flags != node.FlagInline || rev != 99 {
				t.Fatalf("PRIMARY override: %v", it.Error())
			}
			it.Seek(keys[17])
			_, _, flags, rev = iterator.UnsafeEntryWithRevision(it)
			if !it.Valid() || flags&node.FlagTombstone == 0 || rev != 100 {
				t.Fatal("PRIMARY absence lost")
			}
		}
		_ = it.Close()
		workspace.Reset()
		p := &workspace.primary.primary
		if p.base != nil || p.readLeaf != nil || p.leafScratch != nil || p.start != nil || p.end != nil || p.delta.tree != nil || workspace.primary.iterator.tree != nil {
			t.Fatal("PRIMARY reset retained owner/delta/callback")
		}
		for _, frame := range workspace.primary.stack {
			if frame.Node.Data() != nil {
				t.Fatal("PRIMARY reset retained page")
			}
		}
	}
	if calls < 1 || calls > 2 || workspace.primary == nil {
		t.Fatalf("actual retained layouts=%d", calls)
	}
}

// A retained workspace admits each encountered shape before allocating it.
func TestOwnedProjectionWorkspaceShapeTransitionRefusal(t *testing.T) {
	ordinary, _, _ := ownedProjectionShapeFixture(t, false)
	primary, _, _ := ownedProjectionShapeFixture(t, true)
	var workspace OwnedPointerProjectionWorkspace
	calls := 0
	admit := func(n uint64) error {
		calls++
		if n != OwnedPointerProjectionAllocationSize() {
			t.Fatalf("raw maximum admission=%d", n)
		}
		return nil
	}
	it, err := ordinary.OwnedPointerProjectionIteratorWithWorkspace(nil, nil, nil, &workspace, admit)
	if err != nil || !it.Valid() || string(it.UnsafeKey()) != "a" {
		t.Fatalf("ordinary constructor: %v", err)
	}
	_ = it.Close()
	workspace.Reset()
	ordinaryBacking := workspace.ordinary
	if ordinaryBacking == nil || workspace.primary != nil || calls != 1 {
		t.Fatal("ordinary allocated PRIMARY backing or missed admission")
	}
	refused := errors.New("second shape refused")
	it, err = primary.OwnedPointerProjectionIteratorWithWorkspace(nil, nil, nil, &workspace, func(n uint64) error {
		if n != OwnedPointerProjectionAllocationSize() {
			t.Fatalf("second shape raw maximum admission=%d", n)
		}
		return refused
	})
	if !errors.Is(err, refused) || it != nil || workspace.InUse() || workspace.primary != nil || workspace.ordinary != ordinaryBacking {
		t.Fatal("refused second shape changed retained storage or lent a handle")
	}
	for _, tr := range []*Tree{ordinary, primary, ordinary, primary} {
		it, err = tr.OwnedPointerProjectionIteratorWithWorkspace([]byte("b"), []byte("e"), nil, &workspace, admit)
		if err != nil {
			t.Fatal(err)
		}
		it.Seek([]byte("c"))
		value, _, flags := it.UnsafeEntry()
		want := "base"
		if tr == primary {
			want = "delta"
		}
		if !it.Valid() || string(it.UnsafeKey()) != "c" || string(value) != want || flags&node.FlagTombstone != 0 || it.Error() != nil {
			t.Fatalf("shape reuse c: value=%q want=%q err=%v", value, want, it.Error())
		}
		it.Next()
		if !it.Valid() || string(it.UnsafeKey()) != "d" || it.IsDeleted() != (tr == primary) {
			t.Fatal("shape reuse lost PRIMARY absence or ordinary base")
		}
		it.Next()
		if it.Valid() || it.Error() != nil {
			t.Fatalf("exclusive bound: %v", it.Error())
		}
		_ = it.Close()
		workspace.Reset()
		if workspace.InUse() || workspace.ordinary != ordinaryBacking || workspace.ordinary.iterator.tree != nil {
			t.Fatal("reset retained a root or replaced the ordinary cohort")
		}
		if workspace.primary != nil && (workspace.primary.primary.base != nil || workspace.primary.primary.readLeaf != nil || workspace.primary.iterator.tree != nil) {
			t.Fatal("reset retained PRIMARY owner/callback")
		}
	}
	if calls != 2 || workspace.primary == nil {
		t.Fatalf("successful backing admissions=%d, want two encountered shapes", calls)
	}
}

func TestOwnedProjectionWorkspaceDirtyTwigAdmissionAndZeroAllocReuse(t *testing.T) {
	for _, height2 := range []bool{false, true} {
		name := "height1"
		if height2 {
			name = "height2"
		}
		t.Run(name, func(t *testing.T) {
			tr, readLeaf, reader, cleanup := buildDirtyTwigFixture(t, height2)
			defer cleanup()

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

			// 1. Refused admission must fail before allocating workspace.twig.
			var refusedWS OwnedPointerProjectionWorkspace
			sentinel := errors.New("dirty twig storage refused")
			if it, err := tr.OwnedPointerProjectionIteratorWithWorkspace(nil, nil, readLeaf, &refusedWS, func(n uint64) error {
				if n != OwnedPointerProjectionAllocationSize() {
					t.Fatalf("admission charge=%d want %d", n, OwnedPointerProjectionAllocationSize())
				}
				return sentinel
			}); !errors.Is(err, sentinel) || it != nil || refusedWS.InUse() || refusedWS.twig != nil {
				t.Fatalf("refused dirty twig workspace: it=%v err=%v inUse=%v twig=%v", it, err, refusedWS.InUse(), refusedWS.twig != nil)
			}

			// 2. Admitted workspace allocates once, iterates exact merged overlay
			//    (including tombstones), and detaches all references on Reset.
			var ws OwnedPointerProjectionWorkspace
			admitCalls := 0
			admit := func(n uint64) error {
				admitCalls++
				if n != OwnedPointerProjectionAllocationSize() {
					t.Fatalf("admission charge=%d want %d", n, OwnedPointerProjectionAllocationSize())
				}
				return nil
			}
			for pass := 0; pass < 3; pass++ {
				it, err := tr.OwnedPointerProjectionIteratorWithWorkspace(nil, nil, readLeaf, &ws, admit)
				if err != nil {
					t.Fatalf("pass %d: %v", pass, err)
				}
				gotIdx := 0
				for it.Valid() {
					if gotIdx >= len(expected) {
						t.Fatalf("pass %d: unexpected extra key %q", pass, it.UnsafeKey())
					}
					val, _, flags := it.UnsafeEntry()
					want := expected[gotIdx]
					if string(it.UnsafeKey()) != want.key {
						t.Fatalf("pass %d idx=%d: key=%q want %q", pass, gotIdx, it.UnsafeKey(), want.key)
					}
					isDel := flags&node.FlagTombstone != 0
					if isDel != want.del {
						t.Fatalf("pass %d key=%q: del=%v want %v", pass, want.key, isDel, want.del)
					}
					if !want.del && string(val) != want.val {
						t.Fatalf("pass %d key=%q: val=%q want %q", pass, want.key, val, want.val)
					}
					gotIdx++
					it.Next()
				}
				if err := it.Error(); err != nil {
					t.Fatalf("pass %d iter err: %v", pass, err)
				}
				if gotIdx != len(expected) {
					t.Fatalf("pass %d yielded %d entries, want %d", pass, gotIdx, len(expected))
				}
				if err := it.Close(); err != nil {
					t.Fatalf("pass %d Close: %v", pass, err)
				}
				ws.Reset()
				if ws.InUse() || ws.twig == nil || ws.twig.iterator.tree != nil || ws.twig.iterator.boundedLeafReader != nil {
					t.Fatalf("pass %d Reset retained iterator owner", pass)
				}
				if ws.twig.twig.twigNode.Data() != nil || ws.twig.twig.active {
					t.Fatalf("pass %d Reset retained twigNode/active state", pass)
				}
				for s := range ws.twig.twig.sources {
					if ws.twig.twig.sources[s].node.Data() != nil || ws.twig.twig.sources[s].key != nil || ws.twig.twig.sources[s].val != nil {
						t.Fatalf("pass %d Reset retained twig source %d view", pass, s)
					}
				}
			}
			if admitCalls != 1 || ws.ordinary != nil || ws.primary != nil {
				t.Fatalf("admitCalls=%d ordinary=%v primary=%v", admitCalls, ws.ordinary != nil, ws.primary != nil)
			}

			// 3. Unowned leaf reader buffer MUST be rejected with ErrOwnedIteratorLeafReader.
			unowned := make([]byte, page.PageSize)
			badRead := func(ptr page.LeafLogPtr, _ []byte) ([]byte, error) {
				copy(unowned, reader.values[ptr.ValuePtr()])
				return unowned, nil
			}
			badIt, err := tr.OwnedPointerProjectionIteratorWithWorkspace(nil, nil, badRead, &ws, admit)
			if err != nil {
				t.Fatalf("badRead constructor: %v", err)
			}
			if badIt.Valid() || !errors.Is(badIt.Error(), ErrOwnedIteratorLeafReader) {
				t.Fatalf("unowned readLeaf accepted on dirty twig: valid=%v err=%v", badIt.Valid(), badIt.Error())
			}
			_ = badIt.Close()
			ws.Reset()

			// 4. Allocation discipline:
			//    - Warm workspace reuse performs 0 allocations across full scan!
			//    - Standalone OwnedPointerProjectionIterator performs exactly 1 allocation!
			warmAllocs := testing.AllocsPerRun(50, func() {
				it, err := tr.OwnedPointerProjectionIteratorWithWorkspace(nil, nil, readLeaf, &ws, admit)
				if err != nil {
					t.Fatal(err)
				}
				for it.Valid() {
					it.Next()
				}
				if err := it.Error(); err != nil {
					t.Fatal(err)
				}
				_ = it.Close()
				ws.Reset()
			})
			if warmAllocs != 0 {
				t.Fatalf("warm dirty-twig workspace scan allocs=%v, want 0", warmAllocs)
			}
			singleAllocs := testing.AllocsPerRun(50, func() {
				it := tr.OwnedPointerProjectionIterator(nil, nil, readLeaf)
				for it.Valid() {
					it.Next()
				}
				if err := it.Error(); err != nil {
					t.Fatal(err)
				}
				_ = it.Close()
			})
			if singleAllocs != 1 {
				t.Fatalf("standalone OwnedPointerProjectionIterator dirty-twig allocs=%v, want 1", singleAllocs)
			}
			if reader.readUnsafeCalls != 0 {
				t.Fatalf("global valueReader.ReadUnsafe called %d times, want 0", reader.readUnsafeCalls)
			}
		})
	}
}

func TestCountRangeWithFixedScratchDirtyTwigFallsBackZeroAlloc(t *testing.T) {
	for _, height2 := range []bool{false, true} {
		name := "height1"
		if height2 {
			name = "height2"
		}
		t.Run(name, func(t *testing.T) {
			tr, readLeaf, _, cleanup := buildDirtyTwigFixture(t, height2)
			defer cleanup()

			wantLive := int64(6) // b00, b02, b07, b10, b15, b18 (b05 tombstoned)
			if height2 {
				wantLive = 9 // + c02, c10, c12 (c05 tombstoned)
			}

			// CountRange (unbounded path) still counts dirty twigs directly.
			gotCount, supported, err := tr.CountRange(context.Background(), nil, nil, 0, 0, readLeaf)
			if err != nil || !supported || gotCount != wantLive {
				t.Fatalf("CountRange: count=%d supported=%v err=%v, want %d,true,nil", gotCount, supported, err, wantLive)
			}

			// CountRangeWithFixedScratch MUST return supported=false, err=nil with 0 allocs!
			var keyScratch, leafScratch [page.PageSize]byte
			allocs := testing.AllocsPerRun(100, func() {
				c, ok, err := tr.CountRangeWithFixedScratch(context.Background(), nil, nil, 0, 0, keyScratch[:], leafScratch[:], readLeaf)
				if err != nil || ok || c != 0 {
					t.Fatalf("CountRangeWithFixedScratch on dirty twig: count=%d ok=%v err=%v, want 0,false,nil", c, ok, err)
				}
			})
			if allocs != 0 {
				t.Fatalf("CountRangeWithFixedScratch dirty-twig fallback allocs=%v, want 0", allocs)
			}
		})
	}
}
