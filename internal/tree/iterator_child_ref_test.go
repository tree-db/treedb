package tree

import (
	"fmt"
	"testing"

	"treedb.dev/engine/page"
	"treedb.dev/internal/node"
	"treedb.dev/internal/pager"
)

type stubSkipLeafLogReader struct {
	pages map[page.LeafLogPtr][]byte
	reads map[page.LeafLogPtr]int
}

func (r *stubSkipLeafLogReader) Read(ptr page.ValuePtr) ([]byte, error) {
	key, err := page.LeafLogPtrFromValuePtr(ptr)
	if err != nil {
		return nil, err
	}
	r.reads[key]++
	data, ok := r.pages[key]
	if !ok {
		return nil, fmt.Errorf("unexpected leaf read for %+v", key)
	}
	out := make([]byte, len(data))
	copy(out, data)
	return out, nil
}

func (r *stubSkipLeafLogReader) ReadUnsafe(ptr page.ValuePtr) ([]byte, error) {
	return r.Read(ptr)
}

func (r *stubSkipLeafLogReader) ReadLeafLogPageUnsafeTo(ptr page.LeafLogPtr, dst []byte) ([]byte, bool, error) {
	key := ptr.WithKnownNoValuePtrs(false)
	r.reads[key]++
	data, ok := r.pages[key]
	if !ok {
		return nil, false, fmt.Errorf("unexpected leaf read for %+v", ptr)
	}
	return append(dst[:0], data...), true, nil
}

func TestSameChildRefGroupedLeafLogSubIndex(t *testing.T) {
	base := page.LeafLogChildRef(page.LogRecordRef{
		FileID:           7,
		Offset:           4096,
		RecordLengthHint: 1024,
		SubIndex:         0,
	})
	same := page.LeafLogChildRef(page.LogRecordRef{
		FileID:           7,
		Offset:           4096,
		RecordLengthHint: 2048,
		SubIndex:         0,
	})
	diffSubIndex := page.LeafLogChildRef(page.LogRecordRef{
		FileID:           7,
		Offset:           4096,
		RecordLengthHint: 1024,
		SubIndex:         1,
	})
	flagged := page.LeafLogChildRef(base.Log.WithKnownNoValuePtrs(true))
	if !sameChildRef(base, same) {
		t.Fatalf("expected identical (FileID, Offset, SubIndex) leaf-log refs to match")
	}
	if !sameChildRef(base, flagged) {
		t.Fatalf("expected KnownNoValuePtrs flag not to split sameChildRef")
	}
	if !childRefEqual(base, flagged) {
		t.Fatalf("expected KnownNoValuePtrs flag not to split childRefEqual")
	}
	if childRefHash(base) != childRefHash(flagged) {
		t.Fatalf("expected KnownNoValuePtrs flag not to split childRefHash")
	}
	if sameChildRef(base, diffSubIndex) {
		t.Fatalf("expected distinct grouped leaf-log SubIndex refs not to match")
	}
	if sameChildRef(base, page.PageChildRef(4096)) {
		t.Fatalf("expected distinct ChildRefKind not to match")
	}
}

func TestIteratorSkipKnownInlineOnlyOuterLeaves(t *testing.T) {
	p, err := pager.Open(t.TempDir()+"/index.db", 1<<16)
	if err != nil {
		t.Fatalf("pager.Open: %v", err)
	}
	defer func() { _ = p.Close() }()

	buildLeaf := func(key, val []byte, ptr page.ValuePtr, isPtr bool) []byte {
		buf := make([]byte, page.PageSize)
		b := node.NewBuilderWithOptions(buf, page.PageTypeLeaf, node.BuilderOptions{LeafColumnar: true, LeafPrefixCompression: true})
		b.SetPageID(100)
		flags := byte(node.FlagInline)
		if isPtr {
			flags = node.FlagPointer
			val = nil
		}
		if err := b.AddLeafEntry(key, val, flags, ptr); err != nil {
			t.Fatalf("AddLeafEntry: %v", err)
		}
		b.Finish()
		return buf
	}

	ptr0 := page.LeafLogPtr{FileID: 1, Offset: 100, RecordLengthHint: 128, SubIndex: 0}.WithKnownNoValuePtrs(true)
	ptr1 := page.LeafLogPtr{FileID: 1, Offset: 200, RecordLengthHint: 128, SubIndex: 1}
	ptr2 := page.LeafLogPtr{FileID: 1, Offset: 300, RecordLengthHint: 128, SubIndex: 2}.WithKnownNoValuePtrs(true)
	ptr3 := page.LeafLogPtr{FileID: 1, Offset: 400, RecordLengthHint: 128, SubIndex: 3}
	ptr4 := page.LeafLogPtr{FileID: 1, Offset: 500, RecordLengthHint: 128, SubIndex: 4}.WithKnownNoValuePtrs(true)

	vptr1 := page.ValuePtr{FileID: page.ValueLogFileID(2), Offset: 64, Length: 64}
	vptr3 := page.ValuePtr{FileID: page.ValueLogFileID(2), Offset: 128, Length: 64}

	reader := &stubSkipLeafLogReader{
		pages: map[page.LeafLogPtr][]byte{
			ptr0.WithKnownNoValuePtrs(false): buildLeaf([]byte("a"), []byte("inline-a"), page.ValuePtr{}, false),
			ptr1:                             buildLeaf([]byte("b"), nil, vptr1, true),
			ptr2.WithKnownNoValuePtrs(false): buildLeaf([]byte("c"), []byte("inline-c"), page.ValuePtr{}, false),
			ptr3:                             buildLeaf([]byte("d"), nil, vptr3, true),
			ptr4.WithKnownNoValuePtrs(false): buildLeaf([]byte("e"), []byte("inline-e"), page.ValuePtr{}, false),
		},
		reads: make(map[page.LeafLogPtr]int),
	}

	rootID, err := p.Alloc(1)
	if err != nil {
		t.Fatalf("Alloc: %v", err)
	}
	rootBuf := make([]byte, page.PageSize)
	ib := node.NewBuilderWithOptions(rootBuf, page.PageTypeInternal, node.BuilderOptions{})
	ib.SetPageID(rootID)
	for _, entry := range []struct {
		key string
		ref page.LeafLogPtr
	}{
		{"a", ptr0},
		{"b", ptr1},
		{"c", ptr2},
		{"d", ptr3},
		{"e", ptr4},
	} {
		if err := ib.AddInternalChildRef([]byte(entry.key), page.LeafLogChildRef(entry.ref)); err != nil {
			t.Fatalf("AddInternalChildRef(%s): %v", entry.key, err)
		}
	}
	ib.Finish()
	if err := p.Write(rootID, rootBuf); err != nil {
		t.Fatalf("p.Write: %v", err)
	}

	tr := New(p, reader, rootID)
	it := tr.IteratorWithOptions(nil, nil, IteratorOptions{
		Mode:                           IteratorModePointerProjection,
		SkipKnownInlineOnlyOuterLeaves: true,
	})
	var gotKeys []string
	for ; it.Valid(); it.Next() {
		gotKeys = append(gotKeys, string(it.UnsafeKey()))
	}
	if err := it.Error(); err != nil {
		t.Fatalf("forward iterator error: %v", err)
	}
	if err := it.Close(); err != nil {
		t.Fatalf("forward iterator close: %v", err)
	}
	if len(gotKeys) != 2 || gotKeys[0] != "b" || gotKeys[1] != "d" {
		t.Fatalf("forward gotKeys=%v want [b d]", gotKeys)
	}
	for _, skipped := range []page.LeafLogPtr{ptr0, ptr2, ptr4} {
		if n := reader.reads[skipped.WithKnownNoValuePtrs(false)]; n != 0 {
			t.Fatalf("forward iterator read skipped inline leaf %+v %d times", skipped, n)
		}
	}

	// Reverse iteration must also skip inline-only leaves without reading them.
	clear(reader.reads)
	rev := tr.ReverseIteratorWithOptions(nil, nil, IteratorOptions{
		Mode:                           IteratorModePointerProjection,
		SkipKnownInlineOnlyOuterLeaves: true,
	})
	gotKeys = nil
	for ; rev.Valid(); rev.Next() {
		gotKeys = append(gotKeys, string(rev.UnsafeKey()))
	}
	if err := rev.Error(); err != nil {
		t.Fatalf("reverse iterator error: %v", err)
	}
	if err := rev.Close(); err != nil {
		t.Fatalf("reverse iterator close: %v", err)
	}
	if len(gotKeys) != 2 || gotKeys[0] != "d" || gotKeys[1] != "b" {
		t.Fatalf("reverse gotKeys=%v want [d b]", gotKeys)
	}
	for _, skipped := range []page.LeafLogPtr{ptr0, ptr2, ptr4} {
		if n := reader.reads[skipped.WithKnownNoValuePtrs(false)]; n != 0 {
			t.Fatalf("reverse iterator read skipped inline leaf %+v %d times", skipped, n)
		}
	}

	// Pooled iterator must NOT leak skipKnownInlineOnlyOuterLeaves to callers
	// with default options.
	clear(reader.reads)
	full := tr.IteratorWithOptions(nil, nil, IteratorOptions{Mode: IteratorModePointerProjection})
	gotKeys = nil
	for ; full.Valid(); full.Next() {
		gotKeys = append(gotKeys, string(full.UnsafeKey()))
	}
	if err := full.Close(); err != nil {
		t.Fatalf("full iterator close: %v", err)
	}
	if len(gotKeys) != 5 {
		t.Fatalf("default pooled iterator gotKeys=%v want 5 keys", gotKeys)
	}

	// Reverse seek/end bound into inline-only prefix must stay exhausted instead
	// of restarting at seekRightMost() beyond the requested key/end bound.
	clear(reader.reads)
	revBounded := tr.ReverseIteratorWithOptions(nil, []byte("a"), IteratorOptions{
		Mode:                           IteratorModePointerProjection,
		SkipKnownInlineOnlyOuterLeaves: true,
	})
	if revBounded.Valid() {
		t.Fatalf("reverse bounded at \"a\" unexpectedly valid at %q", string(revBounded.UnsafeKey()))
	}
	if err := revBounded.Error(); err != nil {
		t.Fatalf("reverse bounded at \"a\" error: %v", err)
	}
	_ = revBounded.Close()

	revSeek := tr.ReverseIteratorWithOptions(nil, nil, IteratorOptions{
		Mode:                           IteratorModePointerProjection,
		SkipKnownInlineOnlyOuterLeaves: true,
	})
	revSeek.Seek([]byte("a"))
	if revSeek.Valid() {
		t.Fatalf("reverse Seek(\"a\") unexpectedly valid at %q", string(revSeek.UnsafeKey()))
	}
	if err := revSeek.Error(); err != nil {
		t.Fatalf("reverse Seek(\"a\") error: %v", err)
	}
	_ = revSeek.Close()

	revMid := tr.ReverseIteratorWithOptions(nil, []byte("c"), IteratorOptions{
		Mode:                           IteratorModePointerProjection,
		SkipKnownInlineOnlyOuterLeaves: true,
	})
	gotKeys = nil
	for ; revMid.Valid(); revMid.Next() {
		gotKeys = append(gotKeys, string(revMid.UnsafeKey()))
	}
	if err := revMid.Error(); err != nil {
		t.Fatalf("reverse bounded at \"c\" error: %v", err)
	}
	_ = revMid.Close()
	if len(gotKeys) != 1 || gotKeys[0] != "b" {
		t.Fatalf("reverse bounded at \"c\" gotKeys=%v want [b]", gotKeys)
	}
	for _, skipped := range []page.LeafLogPtr{ptr0, ptr2, ptr4} {
		if n := reader.reads[skipped.WithKnownNoValuePtrs(false)]; n != 0 {
			t.Fatalf("reverse bounded/seek read skipped inline leaf %+v %d times", skipped, n)
		}
	}
}

func TestIteratorSkipKnownInlineOnlyOuterLeaves_MultiLevelSubtree(t *testing.T) {
	p, err := pager.Open(t.TempDir()+"/index.db", 1<<16)
	if err != nil {
		t.Fatalf("pager.Open: %v", err)
	}
	defer func() { _ = p.Close() }()

	buildLeaf := func(key, val []byte, ptr page.ValuePtr, isPtr bool) []byte {
		buf := make([]byte, page.PageSize)
		b := node.NewBuilderWithOptions(buf, page.PageTypeLeaf, node.BuilderOptions{LeafColumnar: true, LeafPrefixCompression: true})
		b.SetPageID(100)
		flags := byte(node.FlagInline)
		if isPtr {
			flags = node.FlagPointer
			val = nil
		}
		if err := b.AddLeafEntry(key, val, flags, ptr); err != nil {
			t.Fatalf("AddLeafEntry: %v", err)
		}
		b.Finish()
		return buf
	}

	writeInternal := func(entries []struct {
		key string
		ref page.ChildRef
	}) uint64 {
		id, err := p.Alloc(1)
		if err != nil {
			t.Fatalf("Alloc: %v", err)
		}
		buf := make([]byte, page.PageSize)
		ib := node.NewBuilderWithOptions(buf, page.PageTypeInternal, node.BuilderOptions{})
		ib.SetPageID(id)
		for _, e := range entries {
			if err := ib.AddInternalChildRef([]byte(e.key), e.ref); err != nil {
				t.Fatalf("AddInternalChildRef(%s): %v", e.key, err)
			}
		}
		ib.Finish()
		if err := p.Write(id, buf); err != nil {
			t.Fatalf("p.Write: %v", err)
		}
		return id
	}

	ptrA := page.LeafLogPtr{FileID: 1, Offset: 100, RecordLengthHint: 128, SubIndex: 0} // pointer-bearing (a)
	ptrB := page.LeafLogPtr{FileID: 1, Offset: 200, RecordLengthHint: 128, SubIndex: 1}.WithKnownNoValuePtrs(true)
	ptrC := page.LeafLogPtr{FileID: 1, Offset: 300, RecordLengthHint: 128, SubIndex: 2}.WithKnownNoValuePtrs(true)
	ptrD := page.LeafLogPtr{FileID: 1, Offset: 400, RecordLengthHint: 128, SubIndex: 3} // pointer-bearing (d)

	vptrA := page.ValuePtr{FileID: page.ValueLogFileID(2), Offset: 64, Length: 64}
	vptrD := page.ValuePtr{FileID: page.ValueLogFileID(2), Offset: 128, Length: 64}

	reader := &stubSkipLeafLogReader{
		pages: map[page.LeafLogPtr][]byte{
			ptrA:                             buildLeaf([]byte("a"), nil, vptrA, true),
			ptrB.WithKnownNoValuePtrs(false): buildLeaf([]byte("b"), []byte("inline-b"), page.ValuePtr{}, false),
			ptrC.WithKnownNoValuePtrs(false): buildLeaf([]byte("c"), []byte("inline-c"), page.ValuePtr{}, false),
			ptrD:                             buildLeaf([]byte("d"), nil, vptrD, true),
		},
		reads: make(map[page.LeafLogPtr]int),
	}

	// Left subtree has pointer leaf "a" followed by flagged rightmost leaf "b".
	// Right subtree has flagged leftmost leaf "c" followed by pointer leaf "d".
	leftID := writeInternal([]struct {
		key string
		ref page.ChildRef
	}{
		{"a", page.LeafLogChildRef(ptrA)},
		{"b", page.LeafLogChildRef(ptrB)},
	})
	rightID := writeInternal([]struct {
		key string
		ref page.ChildRef
	}{
		{"c", page.LeafLogChildRef(ptrC)},
		{"d", page.LeafLogChildRef(ptrD)},
	})
	rootID := writeInternal([]struct {
		key string
		ref page.ChildRef
	}{
		{"a", page.PageChildRef(leftID)},
		{"c", page.PageChildRef(rightID)},
	})

	tr := New(p, reader, rootID)

	// Reverse: descending into leftID hits flagged rightmost leaf "b" first;
	// must keep leftID on stack and still visit pointer leaf "a".
	rev := tr.ReverseIteratorWithOptions(nil, nil, IteratorOptions{
		Mode:                           IteratorModePointerProjection,
		SkipKnownInlineOnlyOuterLeaves: true,
	})
	var revKeys []string
	for ; rev.Valid(); rev.Next() {
		revKeys = append(revKeys, string(rev.UnsafeKey()))
	}
	if err := rev.Error(); err != nil {
		t.Fatalf("reverse error: %v", err)
	}
	_ = rev.Close()
	if len(revKeys) != 2 || revKeys[0] != "d" || revKeys[1] != "a" {
		t.Fatalf("reverse gotKeys=%v want [d a]", revKeys)
	}
	for _, skipped := range []page.LeafLogPtr{ptrB, ptrC} {
		if n := reader.reads[skipped.WithKnownNoValuePtrs(false)]; n != 0 {
			t.Fatalf("reverse read skipped inline leaf %+v %d times", skipped, n)
		}
	}

	// Forward: descending into rightID hits flagged leftmost leaf "c" first;
	// must keep rightID on stack and still visit pointer leaf "d".
	clear(reader.reads)
	fwd := tr.IteratorWithOptions(nil, nil, IteratorOptions{
		Mode:                           IteratorModePointerProjection,
		SkipKnownInlineOnlyOuterLeaves: true,
	})
	var fwdKeys []string
	for ; fwd.Valid(); fwd.Next() {
		fwdKeys = append(fwdKeys, string(fwd.UnsafeKey()))
	}
	if err := fwd.Error(); err != nil {
		t.Fatalf("forward error: %v", err)
	}
	_ = fwd.Close()
	if len(fwdKeys) != 2 || fwdKeys[0] != "a" || fwdKeys[1] != "d" {
		t.Fatalf("forward gotKeys=%v want [a d]", fwdKeys)
	}
	for _, skipped := range []page.LeafLogPtr{ptrB, ptrC} {
		if n := reader.reads[skipped.WithKnownNoValuePtrs(false)]; n != 0 {
			t.Fatalf("forward read skipped inline leaf %+v %d times", skipped, n)
		}
	}
}
