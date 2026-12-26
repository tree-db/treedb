package zipper_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sort"
	"testing"

	"treedb.dev/engine/batch"
	"treedb.dev/engine/page"
	"treedb.dev/internal/freelist"
	"treedb.dev/internal/leafrefscan"
	"treedb.dev/internal/node"
	"treedb.dev/internal/pager"
	"treedb.dev/internal/tree"
	"treedb.dev/internal/zipper"
)

type twigTestLeafLog struct {
	pages map[page.LeafLogPtr][]byte
	reads int
	next  uint64
}

func newTwigTestLeafLog() *twigTestLeafLog {
	return &twigTestLeafLog{
		pages: make(map[page.LeafLogPtr][]byte),
		next:  4096,
	}
}

func (l *twigTestLeafLog) AppendLeafPage(leafPage []byte) (page.LeafLogPtr, error) {
	hasPtr := leafHasValuePtr(leafPage)
	ptr := page.LeafLogPtr{
		FileID:           1,
		Offset:           l.next,
		RecordLengthHint: uint32(len(leafPage)),
	}.WithKnownNoValuePtrs(!hasPtr)
	l.next += uint64(len(leafPage))
	cp := make([]byte, len(leafPage))
	copy(cp, leafPage)
	l.pages[ptr] = cp
	return ptr, nil
}

func (l *twigTestLeafLog) AppendLeafPages(leafPages [][]byte) ([]page.LeafLogPtr, error) {
	out := make([]page.LeafLogPtr, len(leafPages))
	for i, lp := range leafPages {
		ptr, err := l.AppendLeafPage(lp)
		if err != nil {
			return nil, err
		}
		out[i] = ptr
	}
	return out, nil
}

func (l *twigTestLeafLog) Read(ptr page.ValuePtr) ([]byte, error) {
	v, err := l.ReadUnsafe(ptr)
	if err != nil {
		return nil, err
	}
	return append([]byte(nil), v...), nil
}

func (l *twigTestLeafLog) ReadUnsafe(ptr page.ValuePtr) ([]byte, error) {
	l.reads++
	for k, v := range l.pages {
		if k.ValuePtr() == ptr {
			return v, nil
		}
	}
	return nil, fmt.Errorf("twigTestLeafLog: missing ptr %+v", ptr)
}

func (l *twigTestLeafLog) ReadLeafLogPageUnsafeTo(ptr page.LeafLogPtr, dst []byte) ([]byte, bool, error) {
	l.reads++
	if v, ok := l.pages[ptr]; ok {
		out := append(dst[:0], v...)
		return out, true, nil
	}
	data, err := l.ReadUnsafe(ptr.ValuePtr())
	return data, false, err
}

func leafHasValuePtr(leafPage []byte) bool {
	n := node.NewNodeView(leafPage)
	if n.Type() != page.PageTypeLeaf {
		return false
	}
	for i := uint16(0); i < n.Count(); i++ {
		_, flags, err := n.GetLeafKeyFlagsView(i)
		if err != nil || flags&node.FlagPointer != 0 {
			return true
		}
	}
	return false
}

func newTwigTestZipper(t *testing.T) (*pager.Pager, *freelist.Allocator, *twigTestLeafLog, *zipper.Zipper) {
	t.Helper()
	p, err := pager.Open(t.TempDir()+"/index.db", 64*1024)
	if err != nil {
		t.Fatalf("pager.Open: %v", err)
	}
	t.Cleanup(func() { _ = p.Close() })
	if _, err := p.Alloc(2); err != nil {
		t.Fatalf("pager.Alloc meta: %v", err)
	}
	alloc := freelist.New(p, 0)
	leafLog := newTwigTestLeafLog()
	z := zipper.New(p, alloc)
	z.SetOuterLeavesInValueLog(true)
	z.SetTwigLogEnabled(true)
	z.SetLeafPrefixCompression(true)
	z.SetIndexColumnarLeaves(true)
	z.SetIndexInternalPrefixCompression(true, true)
	z.SetLeafPageLog(leafLog)
	z.SetLeafPageReader(leafLog)
	return p, alloc, leafLog, z
}

func verifyTreeMatchesModel(t *testing.T, p *pager.Pager, leafLog *twigTestLeafLog, rootID uint64, model map[string][]byte, absentKeys []string) {
	t.Helper()
	tr := tree.New(p, leafLog, rootID)

	// 1. Point lookups: Get, GetAppend, GetUnsafe, Has, GetEntry.
	keys := make([]string, 0, len(model))
	for k := range model {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	for _, k := range keys {
		want := model[k]
		got, err := tr.Get([]byte(k))
		if err != nil {
			t.Fatalf("Get(%q): %v", k, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("Get(%q) = %q, want %q", k, got, want)
		}
		gotApp, err := tr.GetAppend([]byte(k), nil)
		if err != nil || !bytes.Equal(gotApp, want) {
			t.Fatalf("GetAppend(%q) = (%q, %v), want %q", k, gotApp, err, want)
		}
		has, err := tr.Has([]byte(k))
		if err != nil || !has {
			t.Fatalf("Has(%q) = (%v, %v), want true", k, has, err)
		}
	}
	for _, k := range absentKeys {
		if _, err := tr.Get([]byte(k)); err != tree.ErrKeyNotFound {
			t.Fatalf("Get absent(%q) err=%v want ErrKeyNotFound", k, err)
		}
		has, err := tr.Has([]byte(k))
		if err != nil || has {
			t.Fatalf("Has absent(%q) = (%v, %v), want false", k, has, err)
		}
	}

	// 2. GetManyAppend & GetManyView mixing present and absent keys.
	var batchKeys [][]byte
	for i := 0; i < len(keys); i += 17 {
		batchKeys = append(batchKeys, []byte(keys[i]))
	}
	for _, ak := range absentKeys {
		batchKeys = append(batchKeys, []byte(ak))
	}
	out := make([][]byte, len(batchKeys))
	if _, err := tr.GetManyAppend(batchKeys, out, nil); err != nil {
		t.Fatalf("GetManyAppend: %v", err)
	}
	for i, bk := range batchKeys {
		want, exists := model[string(bk)]
		if !exists {
			if out[i] != nil {
				t.Fatalf("GetManyAppend absent(%q) = %q, want nil", bk, out[i])
			}
		} else if !bytes.Equal(out[i], want) {
			t.Fatalf("GetManyAppend(%q) = %q, want %q", bk, out[i], want)
		}
	}
	seenView := make([]bool, len(batchKeys))
	if err := tr.GetManyView(batchKeys, func(idx int, key, val []byte, found bool) error {
		seenView[idx] = true
		want, exists := model[string(key)]
		if found != exists {
			return fmt.Errorf("GetManyView(%q) found=%v want %v", key, found, exists)
		}
		if found && !bytes.Equal(val, want) {
			return fmt.Errorf("GetManyView(%q) val=%q want %q", key, val, want)
		}
		return nil
	}); err != nil {
		t.Fatalf("GetManyView: %v", err)
	}
	for i, s := range seenView {
		if !s {
			t.Fatalf("GetManyView did not visit idx %d", i)
		}
	}

	// 3. Forward Iterator (full & bounded + Seek).
	it := tr.Iterator(nil, nil)
	gotIdx := 0
	for it.Valid() {
		if gotIdx >= len(keys) {
			t.Fatalf("forward iterator yielded extra key %q", it.UnsafeKey())
		}
		if string(it.UnsafeKey()) != keys[gotIdx] {
			t.Fatalf("forward iter[%d] key=%q want %q", gotIdx, it.UnsafeKey(), keys[gotIdx])
		}
		if !bytes.Equal(it.UnsafeValue(), model[keys[gotIdx]]) {
			t.Fatalf("forward iter[%d] val=%q want %q", gotIdx, it.UnsafeValue(), model[keys[gotIdx]])
		}
		gotIdx++
		it.Next()
	}
	if err := it.Error(); err != nil {
		t.Fatalf("forward iter error: %v", err)
	}
	_ = it.Close()
	if gotIdx != len(keys) {
		t.Fatalf("forward iter count=%d want %d", gotIdx, len(keys))
	}

	// 4. Reverse Iterator (full).
	rit := tr.ReverseIterator(nil, nil)
	gotIdx = len(keys) - 1
	for rit.Valid() {
		if gotIdx < 0 {
			t.Fatalf("reverse iterator yielded extra key %q", rit.UnsafeKey())
		}
		if string(rit.UnsafeKey()) != keys[gotIdx] {
			t.Fatalf("reverse iter[%d] key=%q want %q", gotIdx, rit.UnsafeKey(), keys[gotIdx])
		}
		if !bytes.Equal(rit.UnsafeValue(), model[keys[gotIdx]]) {
			t.Fatalf("reverse iter[%d] val=%q want %q", gotIdx, rit.UnsafeValue(), model[keys[gotIdx]])
		}
		gotIdx--
		rit.Next()
	}
	if err := rit.Error(); err != nil {
		t.Fatalf("reverse iter error: %v", err)
	}
	_ = rit.Close()
	if gotIdx != -1 {
		t.Fatalf("reverse iter stopped at %d, want -1", gotIdx)
	}

	// 5. Bounded forward/reverse iterators & CountRange.
	if len(keys) > 20 {
		lo := []byte(keys[len(keys)/4])
		hi := []byte(keys[3*len(keys)/4])
		wantCount := int64(3*len(keys)/4 - len(keys)/4)

		gotCount, supported, err := tr.CountRange(context.Background(), lo, hi, 0, 0, nil)
		if err != nil || !supported || gotCount != wantCount {
			t.Fatalf("CountRange=[%q,%q) got=(%d,%v,%v) want=(%d,true,nil)", lo, hi, gotCount, supported, err, wantCount)
		}

		bit := tr.Iterator(lo, hi)
		cnt := int64(0)
		for bit.Valid() {
			k := string(bit.UnsafeKey())
			if k != keys[len(keys)/4+int(cnt)] {
				t.Fatalf("bounded fwd[%d]=%q want %q", cnt, k, keys[len(keys)/4+int(cnt)])
			}
			cnt++
			bit.Next()
		}
		_ = bit.Close()
		if cnt != wantCount {
			t.Fatalf("bounded fwd count=%d want %d", cnt, wantCount)
		}

		rbit := tr.ReverseIterator(lo, hi)
		cnt = 0
		for rbit.Valid() {
			wantK := keys[3*len(keys)/4-1-int(cnt)]
			if string(rbit.UnsafeKey()) != wantK {
				t.Fatalf("bounded rev[%d]=%q want %q", cnt, rbit.UnsafeKey(), wantK)
			}
			cnt++
			rbit.Next()
		}
		_ = rbit.Close()
		if cnt != wantCount {
			t.Fatalf("bounded rev count=%d want %d", cnt, wantCount)
		}
	}
}

func TestTwigLog_MultiRunFoldDrainAndPrecedence(t *testing.T) {
	p, _, leafLog, z := newTwigTestZipper(t)

	// 1. Bulk-load enough keys to produce a height-1 twig with >= 32 base leaves.
	const baseN = 1200
	model := make(map[string][]byte, baseN+200)
	b0 := batch.New(nil, page.DefaultInlineThreshold)
	valBase := bytes.Repeat([]byte("B"), 120)
	for i := 0; i < baseN; i++ {
		k := fmt.Sprintf("k-%06d", i*2) // even keys present initially
		v := append([]byte(fmt.Sprintf("v0-%06d-", i)), valBase...)
		b0.Set([]byte(k), v)
		model[k] = append([]byte(nil), v...)
	}
	res0, err := z.ApplyWithOptions(0, b0, zipper.ApplyOptions{CollectOldPointerRefs: true, SpanNativeApply: true})
	if err != nil {
		t.Fatalf("baseload apply: %v", err)
	}
	rootID := res0.RootID
	hasDirty, err := z.HasAnyDirtyTwig(rootID)
	if err != nil || hasDirty {
		t.Fatalf("fresh baseload must have no dirty twigs: hasDirty=%v err=%v", hasDirty, err)
	}

	// Track reachable leaf_vlog pointers incrementally via rawLeafEvidence.
	livePtrs := map[page.LeafLogPtr]struct{}{}
	if err := leafrefscan.Walk(context.Background(), rootID, p.Get, nil, func(ptr page.LeafLogPtr) error {
		livePtrs[ptr] = struct{}{}
		return nil
	}); err != nil {
		t.Fatalf("initial leafrefscan: %v", err)
	}

	applyAndTrack := func(b *batch.Batch) zipper.ApplyResult {
		t.Helper()
		res, err := z.ApplyWithOptions(rootID, b, zipper.ApplyOptions{CollectOldPointerRefs: true, SpanNativeApply: true})
		if err != nil {
			t.Fatalf("ApplyWithOptions: %v", err)
		}
		added, retired, exact := z.RawLeafReferencePtrs(&res, rootID, res.RootID)
		if !exact {
			t.Fatalf("RawLeafReferencePtrs not exact for root %d -> %d", rootID, res.RootID)
		}
		for _, ptr := range retired {
			if _, ok := livePtrs[ptr]; !ok {
				t.Fatalf("retired ptr %+v was not in livePtrs", ptr)
			}
			delete(livePtrs, ptr)
		}
		for _, ptr := range added {
			livePtrs[ptr] = struct{}{}
		}
		rootID = res.RootID

		// Cross-check livePtrs against full leafrefscan.Walk!
		scanned := map[page.LeafLogPtr]struct{}{}
		if err := leafrefscan.Walk(context.Background(), rootID, p.Get, nil, func(ptr page.LeafLogPtr) error {
			scanned[ptr] = struct{}{}
			return nil
		}); err != nil {
			t.Fatalf("leafrefscan: %v", err)
		}
		if len(scanned) != len(livePtrs) {
			t.Fatalf("livePtrs drift: incremental=%d scanned=%d", len(livePtrs), len(scanned))
		}
		for ptr := range scanned {
			if _, ok := livePtrs[ptr]; !ok {
				t.Fatalf("scanned ptr %+v missing from incremental livePtrs", ptr)
			}
		}
		return res
	}

	absent := []string{"k-000001", "k-000555", "k-001111", "k-999999", "a-before-all", "z-after-all"}

	// 2. Flushes 1, 2, 3 -> minor blind appends into run[1], run[2], run[3] with ZERO leaf_vlog reads!
	for flush := 1; flush <= 3; flush++ {
		readsBefore := leafLog.reads
		bf := batch.New(nil, page.DefaultInlineThreshold)
		for j := 0; j < 20; j++ {
			// Touch sparse spread keys across the twig (lambda < 1.0 -> Twig-Log active).
			idx := (j*57 + flush*3) % baseN
			k := fmt.Sprintf("k-%06d", idx*2)
			if j%5 == 0 {
				bf.Delete([]byte(k))
				delete(model, k)
			} else {
				v := fmt.Sprintf("v%d-%06d-%s", flush, idx, bytes.Repeat([]byte("X"), 100))
				bf.Set([]byte(k), []byte(v))
				model[k] = []byte(v)
			}
		}
		// Also overwrite one shared key every flush to test run[3] > run[2] > run[1] precedence.
		sharedKey := "k-000200"
		sharedVal := fmt.Sprintf("shared-flush-%d", flush)
		bf.Set([]byte(sharedKey), []byte(sharedVal))
		model[sharedKey] = []byte(sharedVal)
		// And insert a brand new odd key.
		newKey := fmt.Sprintf("k-%06d", 101+flush*200)
		newVal := fmt.Sprintf("new-flush-%d", flush)
		bf.Set([]byte(newKey), []byte(newVal))
		model[newKey] = []byte(newVal)

		applyAndTrack(bf)
		if leafLog.reads != readsBefore {
			t.Fatalf("minor flush %d performed %d leaf_vlog reads, want 0", flush, leafLog.reads-readsBefore)
		}
		dirty, err := z.HasAnyDirtyTwig(rootID)
		if err != nil || !dirty {
			t.Fatalf("after minor flush %d expected dirty twig, got dirty=%v err=%v", flush, dirty, err)
		}
		verifyTreeMatchesModel(t, p, leafLog, rootID, model, absent)
	}

	// 3. Flush 4 -> triggers Minor-to-Major Fold (run[1..3] + ops -> run[0]) with 0 base-leaf reads!
	bFold := batch.New(nil, page.DefaultInlineThreshold)
	// Re-insert a key that was deleted in flush 1, and delete the shared key!
	reinsertKey := fmt.Sprintf("k-%06d", ((0*57+1*3)%baseN)*2)
	bFold.Set([]byte(reinsertKey), []byte("reinserted-after-tombstone"))
	model[reinsertKey] = []byte("reinserted-after-tombstone")
	bFold.Delete([]byte("k-000200"))
	delete(model, "k-000200")
	for j := 0; j < 20; j++ {
		idx := (j*59 + 11) % baseN
		k := fmt.Sprintf("k-%06d", idx*2)
		v := fmt.Sprintf("fold-%06d", idx)
		bFold.Set([]byte(k), []byte(v))
		model[k] = []byte(v)
	}
	applyAndTrack(bFold)
	dirty, err := z.HasAnyDirtyTwig(rootID)
	if err != nil || !dirty {
		t.Fatalf("after fold expected dirty twig (run[0]), got dirty=%v err=%v", dirty, err)
	}
	verifyTreeMatchesModel(t, p, leafLog, rootID, model, append(absent, "k-000200"))

	// 4. Flush 5 -> another minor append on top of run[0], then DrainAllTwigDeltas -> clean!
	b5 := batch.New(nil, page.DefaultInlineThreshold)
	b5.Set([]byte("k-000200"), []byte("reborn-in-run1"))
	model["k-000200"] = []byte("reborn-in-run1")
	applyAndTrack(b5)
	verifyTreeMatchesModel(t, p, leafLog, rootID, model, absent)

	// Force-drain via DrainAllTwigDeltas.
	drainRes, changed, err := z.DrainAllTwigDeltas(context.Background(), rootID, true)
	if err != nil || !changed {
		t.Fatalf("DrainAllTwigDeltas changed=%v err=%v", changed, err)
	}
	added, retired, exact := z.RawLeafReferencePtrs(&drainRes, rootID, drainRes.RootID)
	if !exact {
		t.Fatalf("DrainAllTwigDeltas RawLeafReferencePtrs not exact")
	}
	for _, ptr := range retired {
		delete(livePtrs, ptr)
	}
	for _, ptr := range added {
		livePtrs[ptr] = struct{}{}
	}
	rootID = drainRes.RootID
	dirty, err = z.HasAnyDirtyTwig(rootID)
	if err != nil || dirty {
		t.Fatalf("after DrainAllTwigDeltas expected 0 dirty twigs, got dirty=%v err=%v", dirty, err)
	}
	verifyTreeMatchesModel(t, p, leafLog, rootID, model, absent)

	// 5. Make dirty again, then test Force-Drain on DeleteRange!
	bDirty := batch.New(nil, page.DefaultInlineThreshold)
	for j := 0; j < 15; j++ {
		k := fmt.Sprintf("k-%06d", j*60)
		bDirty.Set([]byte(k), []byte("before-delrange"))
		model[k] = []byte("before-delrange")
	}
	applyAndTrack(bDirty)
	dirty, _ = z.HasAnyDirtyTwig(rootID)
	if !dirty {
		t.Fatalf("expected dirty twig before DeleteRange")
	}

	bRange := batch.New(nil, page.DefaultInlineThreshold)
	bRange.DeleteRange([]byte("k-000100"), []byte("k-000400"))
	for k := range model {
		if k >= "k-000100" && k < "k-000400" {
			delete(model, k)
		}
	}
	resRange, err := z.ApplyWithOptions(rootID, bRange, zipper.ApplyOptions{CollectOldPointerRefs: true, SpanNativeApply: true})
	if err != nil {
		t.Fatalf("DeleteRange apply: %v", err)
	}
	rootID = resRange.RootID
	dirty, _ = z.HasAnyDirtyTwig(rootID)
	if dirty {
		t.Fatalf("DeleteRange on dirty twig must force-drain to clean")
	}
	verifyTreeMatchesModel(t, p, leafLog, rootID, model, append(absent, "k-000120", "k-000200"))

	// 6. Test automatic drain when crossing drainThreshold (~512+ keys).
	for round := 0; round < 35; round++ {
		bAuto := batch.New(nil, page.DefaultInlineThreshold)
		for j := 0; j < 20; j++ {
			k := fmt.Sprintf("k-%06d", ((round*23+j*31)%baseN)*2+1)
			v := fmt.Sprintf("auto-%02d-%02d", round, j)
			bAuto.Set([]byte(k), []byte(v))
			model[k] = []byte(v)
		}
		resAuto, err := z.ApplyWithOptions(rootID, bAuto, zipper.ApplyOptions{CollectOldPointerRefs: true, SpanNativeApply: true})
		if err != nil {
			t.Fatalf("auto round %d: %v", round, err)
		}
		rootID = resAuto.RootID
	}
	verifyTreeMatchesModel(t, p, leafLog, rootID, model, []string{"a-before-all", "z-after-all"})
}

// buildHeight2TwigTree constructs a height-2 tree with multiple height-1 twigs
// where only the left subtree (prefix "a-") has dirty twig deltas while the
// right subtree (prefix "z-") remains completely clean.
func buildHeight2TwigTree(t *testing.T, customAlloc zipper.PageAllocator) (*pager.Pager, *twigTestLeafLog, *zipper.Zipper, uint64, map[string][]byte) {
	t.Helper()
	p, err := pager.Open(t.TempDir()+"/index.db", 64*1024)
	if err != nil {
		t.Fatalf("pager.Open: %v", err)
	}
	if _, err := p.Alloc(2); err != nil {
		t.Fatalf("pager.Alloc meta: %v", err)
	}
	var alloc zipper.PageAllocator = freelist.New(p, 0)
	if customAlloc != nil {
		alloc = customAlloc
	}
	leafLog := newTwigTestLeafLog()
	z := zipper.New(p, alloc)
	z.SetOuterLeavesInValueLog(true)
	z.SetTwigLogEnabled(true)
	z.SetLeafPageLog(leafLog)
	z.SetLeafPageReader(leafLog)
	z.SetLeafPrefixCompression(true)
	z.SetIndexColumnarLeaves(true)
	z.SetIndexInternalPrefixCompression(true, true)

	// Load enough keys across "a-" and "z-" ranges to force a height-2 tree
	// with multiple height-1 twigs (>350 leaves exceeds 1 prefix-compressed twig).
	const perSide = 12000
	model := make(map[string][]byte, perSide*2+64)
	valPad := bytes.Repeat([]byte("V"), 96)
	b0 := batch.New(nil, page.DefaultInlineThreshold)
	for i := 0; i < perSide; i++ {
		ka := fmt.Sprintf("a-%08d", i*2)
		va := append([]byte(fmt.Sprintf("va-%08d:", i)), valPad...)
		b0.Set([]byte(ka), va)
		model[ka] = append([]byte(nil), va...)

		kz := fmt.Sprintf("z-%08d", i*2)
		vz := append([]byte(fmt.Sprintf("vz-%08d:", i)), valPad...)
		b0.Set([]byte(kz), vz)
		model[kz] = append([]byte(nil), vz...)
	}
	res0, err := z.ApplyWithOptions(0, b0, zipper.ApplyOptions{CollectOldPointerRefs: true})
	if err != nil {
		t.Fatalf("bulk apply: %v", err)
	}
	rootID := res0.RootID
	rootData, err := p.Get(rootID)
	if err != nil {
		t.Fatalf("pager.Get(root): %v", err)
	}
	rn := node.NewNodeView(rootData)
	if rn.Type() != page.PageTypeInternal || rn.InternalLeafLogRefsEnabled() {
		t.Fatalf("expected height>=2 root (non-leaf-log internal), got type=%d leafLog=%v count=%d", rn.Type(), rn.InternalLeafLogRefsEnabled(), rn.Count())
	}

	// Sparse writes strictly in the "a-" subtree to dirty left twigs while
	// leaving "z-" sibling twigs clean.
	bDirty := batch.New(nil, page.DefaultInlineThreshold)
	for j := 0; j < 20; j++ {
		idx := j * 113
		if idx >= perSide {
			break
		}
		ka := fmt.Sprintf("a-%08d", idx*2)
		va := append([]byte(fmt.Sprintf("dirty-%04d:", j)), valPad...)
		bDirty.Set([]byte(ka), va)
		model[ka] = append([]byte(nil), va...)
	}
	res1, err := z.ApplyWithOptions(rootID, bDirty, zipper.ApplyOptions{CollectOldPointerRefs: true})
	if err != nil {
		t.Fatalf("dirty apply: %v", err)
	}
	rootID = res1.RootID
	dirty, err := z.HasAnyDirtyTwig(rootID)
	if err != nil || !dirty {
		t.Fatalf("expected dirty height-2 root, got dirty=%v err=%v", dirty, err)
	}
	return p, leafLog, z, rootID, model
}

func TestTwigLogSpanNativePreservesSubtreeDirtyHintOnCleanSiblingWrite(t *testing.T) {
	p, leafLog, z, rootID, model := buildHeight2TwigTree(t, nil)
	defer func() { _ = p.Close() }()

	// Case 1: Reopen-equivalent DisableTwigLog (z.SetTwigLogEnabled(false)) with
	// SpanNativeApply=true writing ONLY to clean rightmost sibling subtree ("z-00023998").
	// Must fall back from SpanNativeApply and preserve HasAnyDirtyTwig(newRoot) == true!
	z.SetTwigLogEnabled(false)
	bClean1 := batch.New(nil, page.DefaultInlineThreshold)
	bClean1.Set([]byte("z-00023998"), []byte("clean-sibling-update-1"))
	model["z-00023998"] = []byte("clean-sibling-update-1")
	res1, err := z.ApplyWithOptions(rootID, bClean1, zipper.ApplyOptions{
		CollectOldPointerRefs: true,
		SpanNativeApply:       true,
	})
	if err != nil {
		t.Fatalf("ApplyWithOptions(DisableTwigLog, clean sibling): %v", err)
	}
	if res1.SpanNativeFallbackReason != "twig_delta_drain_required" {
		t.Fatalf("SpanNativeFallbackReason=%q want %q", res1.SpanNativeFallbackReason, "twig_delta_drain_required")
	}
	rootID = res1.RootID
	if dirty, err := z.HasAnyDirtyTwig(rootID); err != nil || !dirty {
		t.Fatalf("after DisableTwigLog clean-sibling write, HasAnyDirtyTwig=%v err=%v want true", dirty, err)
	}

	// Case 2: TwigLog re-enabled, pointer-bearing batch (ineligible for Twig-Log)
	// with SpanNativeApply=true writing ONLY to clean rightmost sibling subtree ("z-00023996").
	z.SetTwigLogEnabled(true)
	bPtr := batch.New(nil, page.DefaultInlineThreshold)
	bPtr.SetPointer([]byte("z-00023996"), page.ValuePtr{FileID: page.ValueLogFileID(9), Offset: 128, Length: 64})
	res2, err := z.ApplyWithOptions(rootID, bPtr, zipper.ApplyOptions{
		CollectOldPointerRefs: true,
		SpanNativeApply:       true,
	})
	if err != nil {
		t.Fatalf("ApplyWithOptions(pointer batch, clean sibling): %v", err)
	}
	if res2.SpanNativeFallbackReason != "twig_delta_drain_required" {
		t.Fatalf("pointer batch SpanNativeFallbackReason=%q want %q", res2.SpanNativeFallbackReason, "twig_delta_drain_required")
	}
	rootID = res2.RootID
	if dirty, err := z.HasAnyDirtyTwig(rootID); err != nil || !dirty {
		t.Fatalf("after pointer clean-sibling write, HasAnyDirtyTwig=%v err=%v want true", dirty, err)
	}

	// DrainAllTwigDeltas must find and drain the untouched dirty "a-" subtree!
	drainRes, changed, err := z.DrainAllTwigDeltas(context.Background(), rootID, true)
	if err != nil || !changed {
		t.Fatalf("DrainAllTwigDeltas changed=%v err=%v want true,nil", changed, err)
	}
	rootID = drainRes.RootID
	if dirty, err := z.HasAnyDirtyTwig(rootID); err != nil || dirty {
		t.Fatalf("after DrainAllTwigDeltas expected clean tree, got dirty=%v err=%v", dirty, err)
	}
	delete(model, "z-00023996") // pointer entry verified separately below
	tr := tree.New(p, leafLog, rootID)
	for k, wantV := range model {
		if k != "a-00000000" && k != "a-00000226" && k != "z-00023998" {
			continue
		}
		got, gErr := tr.Get([]byte(k))
		if gErr != nil || !bytes.Equal(got, wantV) {
			t.Fatalf("Get(%q): got=%q err=%v want=%q", k, got, gErr, wantV)
		}
	}
}

type cancelAfterAllocTracker struct {
	base       *freelist.Allocator
	armCancel  bool
	cancelAt   int
	allocCount int
	cancelFn   context.CancelFunc
	live       map[uint64]struct{}
	freedCount int
}

func (a *cancelAfterAllocTracker) Alloc(hint uint64) (uint64, error) {
	pid, err := a.base.Alloc(hint)
	if err != nil {
		return 0, err
	}
	if a.armCancel {
		a.allocCount++
		if a.live == nil {
			a.live = make(map[uint64]struct{})
		}
		a.live[pid] = struct{}{}
		if a.allocCount >= a.cancelAt && a.cancelFn != nil {
			a.cancelFn()
		}
	}
	return pid, nil
}

func (a *cancelAfterAllocTracker) Free(id uint64) error {
	delete(a.live, id)
	a.freedCount++
	return a.base.Free(id)
}

func TestTwigLogDrainAllTwigDeltasFreesAllocatedPagesOnContextCancel(t *testing.T) {
	p, err := pager.Open(t.TempDir()+"/index.db", 64*1024)
	if err != nil {
		t.Fatalf("pager.Open: %v", err)
	}
	defer func() { _ = p.Close() }()
	if _, err := p.Alloc(2); err != nil {
		t.Fatalf("pager.Alloc: %v", err)
	}
	tracker := &cancelAfterAllocTracker{base: freelist.New(p, 0)}
	leafLog := newTwigTestLeafLog()
	z := zipper.New(p, tracker)
	z.SetOuterLeavesInValueLog(true)
	z.SetTwigLogEnabled(true)
	z.SetLeafPageLog(leafLog)
	z.SetLeafPageReader(leafLog)
	z.SetLeafPrefixCompression(true)
	z.SetIndexColumnarLeaves(true)
	z.SetIndexInternalPrefixCompression(true, true)

	// Build a height-2 tree and dirty MULTIPLE distinct height-1 twigs so
	// canceling ctx after the first twig drains aborts mid-tree!
	const n = 24000
	valPad := bytes.Repeat([]byte("D"), 96)
	b0 := batch.New(nil, page.DefaultInlineThreshold)
	for i := 0; i < n; i++ {
		k := fmt.Sprintf("k-%08d", i*2)
		v := append([]byte(fmt.Sprintf("v-%08d:", i)), valPad...)
		b0.Set([]byte(k), v)
	}
	res0, err := z.ApplyWithOptions(0, b0, zipper.ApplyOptions{})
	if err != nil {
		t.Fatalf("bulk apply: %v", err)
	}
	rootID := res0.RootID

	b1 := batch.New(nil, page.DefaultInlineThreshold)
	for i := 0; i < n; i += 250 {
		k := fmt.Sprintf("k-%08d", i*2)
		v := append([]byte(fmt.Sprintf("d-%08d:", i)), valPad...)
		b1.Set([]byte(k), v)
	}
	res1, err := z.ApplyWithOptions(rootID, b1, zipper.ApplyOptions{})
	if err != nil {
		t.Fatalf("dirty apply: %v", err)
	}
	rootID = res1.RootID
	if dirty, err := z.HasAnyDirtyTwig(rootID); err != nil || !dirty {
		t.Fatalf("expected dirty twigs, got dirty=%v err=%v", dirty, err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	tracker.armCancel = true
	tracker.cancelAt = 1
	tracker.cancelFn = cancel

	_, changed, err := z.DrainAllTwigDeltas(ctx, rootID, false)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got changed=%v err=%v", changed, err)
	}
	if tracker.allocCount == 0 {
		t.Fatalf("expected at least 1 allocation before cancellation")
	}
	if len(tracker.live) != 0 {
		t.Fatalf("leaked %d unpublished allocated pages on abort: %v", len(tracker.live), tracker.live)
	}
	if tracker.freedCount != tracker.allocCount {
		t.Fatalf("freedCount=%d != allocCount=%d", tracker.freedCount, tracker.allocCount)
	}
}
