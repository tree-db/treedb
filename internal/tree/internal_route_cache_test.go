package tree

import (
	"bytes"
	"encoding/hex"
	"fmt"
	"path/filepath"
	"runtime"
	"sort"
	"sync"
	"testing"
	"time"
	"weak"

	"treedb.dev/engine/page"
	"treedb.dev/internal/node"
	"treedb.dev/internal/pager"
)

func buildTestInternalNode(t *testing.T, pageID uint64, opts node.BuilderOptions, seps [][]byte, children []uint64, fenceLow, fenceHigh []byte, setFence bool) *node.Node {
	t.Helper()
	buf := make([]byte, page.PageSize)
	b := node.NewBuilderWithOptions(buf, page.PageTypeInternal, opts)
	b.SetPageID(pageID)
	if setFence {
		b.SetInternalFenceBounds(fenceLow, fenceHigh)
	}
	for i := range seps {
		if err := b.AddInternalChildRef(seps[i], page.PageChildRef(children[i])); err != nil {
			t.Fatalf("AddInternalChildRef(%d): %v", i, err)
		}
	}
	return b.Finish()
}

func TestInternalRouteEntryEquivalenceVarlenKeys(t *testing.T) {
	encodings := []struct {
		name string
		opts node.BuilderOptions
	}{
		{name: "plain", opts: node.BuilderOptions{}},
		{name: "base_delta", opts: node.BuilderOptions{InternalBaseDelta: true}},
		{name: "prefix_compressed", opts: node.BuilderOptions{InternalPrefixCompression: true, InternalCompactChildRefs: true}},
	}

	keySets := []struct {
		name   string
		seps   [][]byte
		probes [][]byte
	}{
		{
			name: "empty_and_short_mixed",
			seps: [][]byte{
				{},
				[]byte("a"),
				[]byte("ab"),
				[]byte("abc"),
				[]byte("b"),
				[]byte("zzzzzzzzzz"),
			},
			probes: [][]byte{
				{},
				{0x00},
				[]byte("a"),
				[]byte("aa"),
				[]byte("ab"),
				[]byte("abb"),
				[]byte("abc"),
				[]byte("abcd"),
				[]byte("b"),
				[]byte("ba"),
				[]byte("zzzzzzzzzz"),
				[]byte("zzzzzzzzzzz"),
				{0xff, 0xff},
			},
		},
		{
			name: "shared_prefix_varlen_1B_to_200B",
			seps: func() [][]byte {
				pfx := "tenant/prod/collection/orders/2026/"
				out := [][]byte{
					[]byte(pfx + "a"),
					[]byte(pfx + "aa"),
					[]byte(pfx + "ab/item-0001"),
					[]byte(pfx + "b/" + string(bytes.Repeat([]byte("x"), 64))),
					[]byte(pfx + "c/" + string(bytes.Repeat([]byte("y"), 140))),
					[]byte(pfx + "d/end"),
				}
				return out
			}(),
			probes: func() [][]byte {
				pfx := "tenant/prod/collection/orders/2026/"
				return [][]byte{
					{},
					[]byte("a"),
					[]byte("tenant"),
					[]byte("tenant/prod/collection/orders/2026"),
					[]byte("tenant/prod/collection/orders/2025/z"),
					[]byte("tenant/prod/collection/orders/2027/a"),
					[]byte("z"),
					[]byte(pfx),
					[]byte(pfx + "0"),
					[]byte(pfx + "a"),
					[]byte(pfx + "a0"),
					[]byte(pfx + "aa"),
					[]byte(pfx + "aa0"),
					[]byte(pfx + "ab/item-0000"),
					[]byte(pfx + "ab/item-0001"),
					[]byte(pfx + "ab/item-0002"),
					[]byte(pfx + "b/" + string(bytes.Repeat([]byte("x"), 63))),
					[]byte(pfx + "b/" + string(bytes.Repeat([]byte("x"), 64))),
					[]byte(pfx + "b/" + string(bytes.Repeat([]byte("x"), 65))),
					[]byte(pfx + "c/" + string(bytes.Repeat([]byte("y"), 140))),
					[]byte(pfx + "d/end"),
					[]byte(pfx + "d/end2"),
					[]byte(pfx + "z"),
				}
			}(),
		},
		{
			name: "single_entry_with_prefix",
			seps: [][]byte{
				[]byte("only-separator-key"),
			},
			probes: [][]byte{
				{},
				[]byte("a"),
				[]byte("only"),
				[]byte("only-separator-key"),
				[]byte("only-separator-key-2"),
				[]byte("zzz"),
			},
		},
		{
			name: "hex32_keys",
			seps: func() [][]byte {
				var seps [][]byte
				for i := 0; i < 40; i++ {
					raw := make([]byte, 16)
					raw[0] = byte(i * 6)
					raw[1] = byte(i * 3)
					raw[15] = byte(i)
					seps = append(seps, []byte(hex.EncodeToString(raw)))
				}
				sort.Slice(seps, func(i, j int) bool { return bytes.Compare(seps[i], seps[j]) < 0 })
				return seps
			}(),
			probes: func() [][]byte {
				var probes [][]byte
				probes = append(probes, []byte{}, []byte("0"), []byte("ffffffffffffffffffffffffffffffff"))
				for i := 0; i < 40; i++ {
					raw := make([]byte, 16)
					raw[0] = byte(i * 6)
					raw[1] = byte(i * 3)
					raw[15] = byte(i)
					k := []byte(hex.EncodeToString(raw))
					probes = append(probes, k)
					k2 := append([]byte(nil), k...)
					k2[len(k2)-1]++
					probes = append(probes, k2)
				}
				return probes
			}(),
		},
	}

	for _, enc := range encodings {
		for _, ks := range keySets {
			t.Run(enc.name+"/"+ks.name, func(t *testing.T) {
				children := make([]uint64, len(ks.seps))
				for i := range children {
					children[i] = uint64(100 + i)
				}
				n := buildTestInternalNode(t, 7, enc.opts, ks.seps, children, nil, nil, false)
				entry := buildInternalRouteEntry(7, n)
				if entry == nil {
					t.Fatalf("buildInternalRouteEntry returned nil for eligible page")
				}
				for _, probe := range ks.probes {
					want, _, err := n.SearchInternalChildID(probe)
					if err != nil {
						t.Fatalf("SearchInternalChildID(%q): %v", probe, err)
					}
					got := searchInternalRoute(entry, probe)
					if got != want {
						t.Fatalf("probe=%q: searchInternalRoute=%d, want %d", probe, got, want)
					}
				}
			})
		}
	}
}

func TestInternalRouteEntryOwnedMemoryNoMmapAlias(t *testing.T) {
	seps := [][]byte{
		[]byte("doc/alpha/1"),
		[]byte("doc/alpha/2"),
		[]byte("doc/alpha/3"),
	}
	children := []uint64{10, 20, 30}
	n := buildTestInternalNode(t, 5, node.BuilderOptions{InternalBaseDelta: true}, seps, children, []byte("doc/alpha/0"), []byte("doc/alpha/9"), true)
	entry := buildInternalRouteEntry(5, n)
	if entry == nil {
		t.Fatal("expected non-nil entry")
	}

	// Clobber the original page bytes completely.
	data := n.Data()
	for i := range data {
		data[i] = 0xFF
	}

	if got := searchInternalRoute(entry, []byte("doc/alpha/2")); got != 20 {
		t.Fatalf("after clobbering source page, got child %d, want 20", got)
	}
	if !entry.HasFenceBounds || string(entry.FenceLow) != "doc/alpha/0" || string(entry.FenceHigh) != "doc/alpha/9" {
		t.Fatalf("fence bounds aliased source page: low=%q high=%q", entry.FenceLow, entry.FenceHigh)
	}
}

func TestInternalRouteCacheIneligibleZeroAllocs(t *testing.T) {
	// 1. Leaf page -> ineligible, 0 allocs.
	leafBuf := make([]byte, page.PageSize)
	lb := node.NewBuilder(leafBuf, page.PageTypeLeaf)
	lb.SetPageID(10)
	if err := lb.AddLeafEntry([]byte("k1"), []byte("v1"), node.FlagInline, page.ValuePtr{}); err != nil {
		t.Fatalf("AddLeafEntry: %v", err)
	}
	leafNode := lb.Finish()
	if allocs := testing.AllocsPerRun(500, func() {
		if buildInternalRouteEntry(10, leafNode) != nil {
			t.Fatal("expected nil for leaf page")
		}
	}); allocs != 0 {
		t.Fatalf("leaf buildInternalRouteEntry allocs = %v, want 0", allocs)
	}

	// 2. Internal page with leaf-log refs -> ineligible, 0 allocs.
	llBuf := make([]byte, page.PageSize)
	llb := node.NewBuilder(llBuf, page.PageTypeInternal)
	llb.SetPageID(11)
	if err := llb.AddInternalChildRef([]byte("k1"), page.LeafLogChildRef(page.LogRecordRef{FileID: 1, Offset: 64})); err != nil {
		t.Fatalf("AddInternalChildRef: %v", err)
	}
	llNode := llb.Finish()
	if !llNode.InternalLeafLogRefsEnabled() {
		t.Fatalf("expected InternalLeafLogRefsEnabled=true")
	}
	if allocs := testing.AllocsPerRun(500, func() {
		if buildInternalRouteEntry(11, llNode) != nil {
			t.Fatal("expected nil for leaf-log-ref internal page")
		}
	}); allocs != 0 {
		t.Fatalf("leaf-log-ref buildInternalRouteEntry allocs = %v, want 0", allocs)
	}

	// 3. Empty internal page -> ineligible, 0 allocs.
	emptyBuf := make([]byte, page.PageSize)
	eb := node.NewBuilder(emptyBuf, page.PageTypeInternal)
	eb.SetPageID(12)
	emptyNode := eb.Finish()
	if allocs := testing.AllocsPerRun(500, func() {
		if buildInternalRouteEntry(12, emptyNode) != nil {
			t.Fatal("expected nil for empty internal page")
		}
	}); allocs != 0 {
		t.Fatalf("empty internal buildInternalRouteEntry allocs = %v, want 0", allocs)
	}
}

type testThreeLevelTree struct {
	pager   *pager.Pager
	tree    *Tree
	rootID  uint64
	midIDs  []uint64
	leafIDs []uint64
	keys    [][]byte
	vals    [][]byte
}

func buildTestThreeLevelVarlenTree(t testing.TB, internalOpts node.BuilderOptions, withRootFence bool) *testThreeLevelTree {
	t.Helper()
	dir := t.TempDir()
	p, err := pager.Open(filepath.Join(dir, "index.db"), 256*1024)
	if err != nil {
		t.Fatalf("pager.Open: %v", err)
	}
	t.Cleanup(func() { _ = p.Close() })

	// Reserve pages 0, 1 for meta pages.
	if _, err := p.Alloc(2); err != nil {
		t.Fatalf("Alloc meta: %v", err)
	}

	const (
		numMids        = 8
		leavesPerMid   = 8
		keysPerLeaf    = 16
		totalLeafPages = numMids * leavesPerMid
	)

	var (
		leafIDs []uint64
		leafMin [][]byte
		allKeys [][]byte
		allVals [][]byte
	)

	for l := 0; l < totalLeafPages; l++ {
		pid, err := p.Alloc(1)
		if err != nil {
			t.Fatalf("Alloc leaf: %v", err)
		}
		buf := make([]byte, page.PageSize)
		lb := node.NewBuilder(buf, page.PageTypeLeaf)
		lb.SetPageID(pid)
		for j := 0; j < keysPerLeaf; j++ {
			idx := l*keysPerLeaf + j
			// Varying-length keys from ~24B to ~96B with shared prefix.
			padLen := (idx * 7) % 64
			k := []byte(fmt.Sprintf("app/v2/records/%04d/%02d/%s", l, j, bytes.Repeat([]byte{'a' + byte(idx%26)}, padLen)))
			v := []byte(fmt.Sprintf("val-%06d", idx))
			if err := lb.AddLeafEntry(k, v, node.FlagInline, page.ValuePtr{}); err != nil {
				t.Fatalf("AddLeafEntry(%d): %v", idx, err)
			}
			if j == 0 {
				leafMin = append(leafMin, k)
			}
			allKeys = append(allKeys, k)
			allVals = append(allVals, v)
		}
		lb.Finish()
		if err := p.Write(pid, buf); err != nil {
			t.Fatalf("Write leaf %d: %v", pid, err)
		}
		leafIDs = append(leafIDs, pid)
	}

	var (
		midIDs []uint64
		midMin [][]byte
	)
	for m := 0; m < numMids; m++ {
		pid, err := p.Alloc(1)
		if err != nil {
			t.Fatalf("Alloc mid: %v", err)
		}
		buf := make([]byte, page.PageSize)
		ib := node.NewBuilderWithOptions(buf, page.PageTypeInternal, internalOpts)
		ib.SetPageID(pid)
		for k := 0; k < leavesPerMid; k++ {
			li := m*leavesPerMid + k
			if k == 0 {
				midMin = append(midMin, leafMin[li])
			}
			if err := ib.AddInternalChildRef(leafMin[li], page.PageChildRef(leafIDs[li])); err != nil {
				t.Fatalf("AddInternalChildRef mid: %v", err)
			}
		}
		ib.Finish()
		if err := p.Write(pid, buf); err != nil {
			t.Fatalf("Write mid %d: %v", pid, err)
		}
		midIDs = append(midIDs, pid)
	}

	rootID, err := p.Alloc(1)
	if err != nil {
		t.Fatalf("Alloc root: %v", err)
	}
	rootBuf := make([]byte, page.PageSize)
	rb := node.NewBuilderWithOptions(rootBuf, page.PageTypeInternal, internalOpts)
	rb.SetPageID(rootID)
	if withRootFence {
		rb.SetInternalFenceBounds(allKeys[0], []byte("app/v2/records/9999"))
	}
	for m := 0; m < numMids; m++ {
		if err := rb.AddInternalChildRef(midMin[m], page.PageChildRef(midIDs[m])); err != nil {
			t.Fatalf("AddInternalChildRef root: %v", err)
		}
	}
	rb.Finish()
	if err := p.Write(rootID, rootBuf); err != nil {
		t.Fatalf("Write root: %v", err)
	}

	return &testThreeLevelTree{
		pager:   p,
		tree:    New(p, nil, rootID),
		rootID:  rootID,
		midIDs:  midIDs,
		leafIDs: leafIDs,
		keys:    allKeys,
		vals:    allVals,
	}
}

func TestInternalRouteCacheEndToEndZeroAllocsAndInvalidation(t *testing.T) {
	tt := buildTestThreeLevelVarlenTree(t, node.BuilderOptions{InternalBaseDelta: true}, true)

	// Cold lookups populate the route cache for root and all mid internal nodes.
	dst := make([]byte, 0, 64)
	for i, k := range tt.keys {
		got, err := tt.tree.GetAppend(k, dst[:0])
		if err != nil {
			t.Fatalf("GetAppend(%d): %v", i, err)
		}
		if !bytes.Equal(got, tt.vals[i]) {
			t.Fatalf("GetAppend(%d) = %q, want %q", i, got, tt.vals[i])
		}
	}

	if tt.pager.GetInternalRoute(tt.rootID) == nil {
		t.Fatalf("expected root %d to be cached", tt.rootID)
	}
	for _, midID := range tt.midIDs {
		if tt.pager.GetInternalRoute(midID) == nil {
			t.Fatalf("expected mid %d to be cached", midID)
		}
	}

	// Fence bounds must still reject out-of-range keys on warm cache hit.
	if _, err := tt.tree.GetAppend([]byte("app/v1/before"), dst[:0]); err != ErrKeyNotFound {
		t.Fatalf("below low fence: err = %v, want ErrKeyNotFound", err)
	}
	if _, err := tt.tree.GetAppend([]byte("app/v2/records/9999"), dst[:0]); err != ErrKeyNotFound {
		t.Fatalf("at high fence: err = %v, want ErrKeyNotFound", err)
	}

	// Verify 0 allocations on warm cache hit via GetAppend.
	probeKey := tt.keys[len(tt.keys)/2]
	wantVal := tt.vals[len(tt.vals)/2]
	allocs := testing.AllocsPerRun(500, func() {
		got, err := tt.tree.GetAppend(probeKey, dst[:0])
		if err != nil || !bytes.Equal(got, wantVal) {
			t.Fatalf("warm GetAppend failed: got=%q err=%v", got, err)
		}
	})
	if allocs != 0 {
		t.Fatalf("warm GetAppend allocs = %v, want 0", allocs)
	}

	// Verify GetUnsafe and GetEntry also match on warm cache.
	if got, err := tt.tree.GetUnsafe(probeKey); err != nil || !bytes.Equal(got, wantVal) {
		t.Fatalf("GetUnsafe = %q, %v; want %q", got, err, wantVal)
	}
	if ent, err := tt.tree.GetEntry(probeKey); err != nil || !bytes.Equal(ent.Value, wantVal) {
		t.Fatalf("GetEntry = %q, %v; want %q", ent.Value, err, wantVal)
	}

	// Verify VerifyOnRead(true) bypasses route cache and catches corruption.
	tt.pager.SetVerifyOnRead(true)
	raw, err := tt.pager.Get(tt.rootID)
	if err != nil {
		t.Fatalf("pager.Get(root): %v", err)
	}
	savedByte := raw[page.PageSize-1]
	raw[page.PageSize-1] ^= 0xFF
	if _, err := tt.tree.GetAppend(probeKey, dst[:0]); err == nil {
		t.Fatalf("expected checksum error with VerifyOnRead=true on corrupted root")
	}
	raw[page.PageSize-1] = savedByte
	tt.pager.SetVerifyOnRead(false)

	// COW invalidation: overwriting root via pager.Write invalidates route cache immediately.
	newRootBuf := make([]byte, page.PageSize)
	rb := node.NewBuilderWithOptions(newRootBuf, page.PageTypeInternal, node.BuilderOptions{InternalBaseDelta: true})
	rb.SetPageID(tt.rootID)
	// Point everything to leafIDs[0] only.
	if err := rb.AddInternalChildRef(tt.keys[0], page.PageChildRef(tt.leafIDs[0])); err != nil {
		t.Fatalf("AddInternalChildRef: %v", err)
	}
	rb.Finish()
	if err := tt.pager.Write(tt.rootID, newRootBuf); err != nil {
		t.Fatalf("pager.Write(root): %v", err)
	}
	if tt.pager.GetInternalRoute(tt.rootID) != nil {
		t.Fatalf("expected root route cache invalidated after Write")
	}
	// Now probeKey (from middle of tree) must return ErrKeyNotFound, while keys[0] is still found.
	if _, err := tt.tree.GetAppend(probeKey, dst[:0]); err != ErrKeyNotFound {
		t.Fatalf("after root rewrite, probeKey err = %v, want ErrKeyNotFound", err)
	}
	if got, err := tt.tree.GetAppend(tt.keys[0], dst[:0]); err != nil || !bytes.Equal(got, tt.vals[0]) {
		t.Fatalf("after root rewrite, keys[0] = %q, %v; want %q", got, err, tt.vals[0])
	}
}

func TestInternalRouteCacheConcurrentTreeReads(t *testing.T) {
	tt := buildTestThreeLevelVarlenTree(t, node.BuilderOptions{InternalBaseDelta: true}, false)

	var wg sync.WaitGroup
	for g := 0; g < 6; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			dst := make([]byte, 0, 64)
			for i := 0; i < 400; i++ {
				idx := (i*13 + id*7) % len(tt.keys)
				got, err := tt.tree.GetAppend(tt.keys[idx], dst[:0])
				if err != nil {
					t.Errorf("GetAppend(%d): %v", idx, err)
					return
				}
				if !bytes.Equal(got, tt.vals[idx]) {
					t.Errorf("GetAppend(%d) = %q, want %q", idx, got, tt.vals[idx])
					return
				}
			}
		}(g)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 200; i++ {
			tt.pager.InvalidateInternalRoute(tt.midIDs[i%len(tt.midIDs)])
			if i%25 == 0 {
				tt.pager.ClearInternalRouteCache()
			}
		}
	}()
	wg.Wait()
}

func BenchmarkTreeVarlenLookup(b *testing.B) {
	for _, enc := range []struct {
		name string
		opts node.BuilderOptions
	}{
		{name: "base_delta", opts: node.BuilderOptions{InternalBaseDelta: true}},
		{name: "plain", opts: node.BuilderOptions{}},
	} {
		b.Run(enc.name, func(b *testing.B) {
			tt := buildTestThreeLevelVarlenTree(b, enc.opts, false)
			dst := make([]byte, 0, 64)
			// Warm route cache.
			for _, k := range tt.keys {
				if _, err := tt.tree.GetAppend(k, dst[:0]); err != nil {
					b.Fatalf("warm GetAppend: %v", err)
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				idx := (i * 17) % len(tt.keys)
				var err error
				dst, err = tt.tree.GetAppend(tt.keys[idx], dst[:0])
				if err != nil {
					b.Fatalf("GetAppend: %v", err)
				}
			}
		})
	}
}

func TestInternalRouteCacheWideKeyPrefixAndColdMissZeroAllocs(t *testing.T) {
	dir := t.TempDir()
	p, err := pager.Open(filepath.Join(dir, "wide_cold.db"), 64*1024)
	if err != nil {
		t.Fatalf("pager.Open: %v", err)
	}
	defer p.Close()

	// Wide keys (>256B, <=512B) exercise the widened 512B prefixStack in buildInternalRouteEntry.
	widePrefix := string(bytes.Repeat([]byte("tenant-wide-key-prefix/"), 14)) // 322 bytes
	seps := [][]byte{
		[]byte(widePrefix + "0001"),
		[]byte(widePrefix + "0002"),
		[]byte(widePrefix + "0003"),
		[]byte(widePrefix + "0004"),
	}
	children := []uint64{10, 20, 30, 40}
	n := buildTestInternalNode(t, 50000, node.BuilderOptions{InternalBaseDelta: true}, seps, children, nil, nil, false)

	entry := buildInternalRouteEntry(50000, n)
	if entry == nil {
		t.Fatalf("expected non-nil entry for wide-key internal node")
	}
	if len(entry.Prefix) != len(widePrefix)+3 {
		t.Fatalf("unexpected prefix len=%d want %d", len(entry.Prefix), len(widePrefix)+3)
	}
	for i, k := range seps {
		if got := searchInternalRoute(entry, k); got != children[i] {
			t.Fatalf("searchInternalRoute(%d) = %d, want %d", i, got, children[i])
		}
	}

	// Fill all 8192 x 2 = 16384 ways in the pager cache so every set is full.
	// Use a deterministic pageID range well below 50000.
	for id := uint64(2); id < 2+32768; id++ {
		if p.ShouldCacheInternalRoute(id) {
			p.PutInternalRoute(id, &pager.InternalRouteEntry{PageID: id, Children: []uint64{1}})
		}
	}

	tr := New(p, nil, 2)
	probeKey := seps[2]
	var coldID uint64 = 100000
	allocs := testing.AllocsPerRun(500, func() {
		coldID++
		if _, ok := tr.cacheInternalRouteAndSearch(coldID, n, probeKey, false); ok {
			t.Fatalf("expected 1-hit cold page %d to skip route allocation", coldID)
		}
	})
	if allocs != 0 {
		t.Fatalf("cold 1-hit cacheInternalRouteAndSearch allocs = %v, want 0", allocs)
	}
}

func buildWideMultiLevelTree(b *testing.B, numL2 int) (*pager.Pager, *Tree, [][]byte) {
	b.Helper()
	dir := b.TempDir()
	p, err := pager.Open(filepath.Join(dir, "wide_tree.db"), 4*1024*1024)
	if err != nil {
		b.Fatalf("pager.Open: %v", err)
	}
	b.Cleanup(func() { _ = p.Close() })

	if _, err := p.Alloc(2); err != nil {
		b.Fatalf("Alloc meta: %v", err)
	}

	// Build a 4-level tree: 1 root -> L1 pages -> numL2 L2 pages -> leaves.
	// Keys are ~120B varlen_wide keys so internal pages have realistic fanout.
	const (
		keysPerLeaf   = 16
		l2PerL1       = 16
		l1FanoutLimit = 24
	)
	numLeaves := (numL2 + keysPerLeaf - 1) / keysPerLeaf
	widePad := string(bytes.Repeat([]byte("w"), 88))
	keys := make([][]byte, numL2)
	leafIDs := make([]uint64, numLeaves)

	for l := 0; l < numLeaves; l++ {
		pid, err := p.Alloc(1)
		if err != nil {
			b.Fatalf("Alloc leaf: %v", err)
		}
		buf := make([]byte, page.PageSize)
		lb := node.NewBuilder(buf, page.PageTypeLeaf)
		lb.SetPageID(pid)
		start := l * keysPerLeaf
		end := start + keysPerLeaf
		if end > numL2 {
			end = numL2
		}
		for i := start; i < end; i++ {
			k := []byte(fmt.Sprintf("wide/tenant/%06d/%s", i, widePad))
			v := []byte(fmt.Sprintf("v%06d", i))
			if err := lb.AddLeafEntry(k, v, node.FlagInline, page.ValuePtr{}); err != nil {
				b.Fatalf("AddLeafEntry(%d): %v", i, err)
			}
			keys[i] = k
		}
		lb.Finish()
		if err := p.Write(pid, buf); err != nil {
			b.Fatalf("Write leaf %d: %v", pid, err)
		}
		leafIDs[l] = pid
	}

	opts := node.BuilderOptions{InternalBaseDelta: true}
	l2IDs := make([]uint64, numL2)
	for i := 0; i < numL2; i++ {
		pid, err := p.Alloc(1)
		if err != nil {
			b.Fatalf("Alloc L2: %v", err)
		}
		buf := make([]byte, page.PageSize)
		ib := node.NewBuilderWithOptions(buf, page.PageTypeInternal, opts)
		ib.SetPageID(pid)
		if err := ib.AddInternalChildRef(keys[i], page.PageChildRef(leafIDs[i/keysPerLeaf])); err != nil {
			b.Fatalf("AddInternalChildRef L2(%d): %v", i, err)
		}
		ib.Finish()
		if err := p.Write(pid, buf); err != nil {
			b.Fatalf("Write L2 %d: %v", pid, err)
		}
		l2IDs[i] = pid
	}

	// Build internal levels bottom-up until a single root remains.
	currIDs := l2IDs
	currMins := keys
	for len(currIDs) > 1 {
		fanout := l2PerL1
		if len(currIDs) <= l1FanoutLimit {
			fanout = len(currIDs)
		}
		nextCount := (len(currIDs) + fanout - 1) / fanout
		nextIDs := make([]uint64, nextCount)
		nextMins := make([][]byte, nextCount)
		for g := 0; g < nextCount; g++ {
			pid, err := p.Alloc(1)
			if err != nil {
				b.Fatalf("Alloc internal: %v", err)
			}
			buf := make([]byte, page.PageSize)
			ib := node.NewBuilderWithOptions(buf, page.PageTypeInternal, opts)
			ib.SetPageID(pid)
			start := g * fanout
			end := start + fanout
			if end > len(currIDs) {
				end = len(currIDs)
			}
			nextMins[g] = currMins[start]
			for j := start; j < end; j++ {
				if err := ib.AddInternalChildRef(currMins[j], page.PageChildRef(currIDs[j])); err != nil {
					b.Fatalf("AddInternalChildRef internal: %v", err)
				}
			}
			ib.Finish()
			if err := p.Write(pid, buf); err != nil {
				b.Fatalf("Write internal %d: %v", pid, err)
			}
			nextIDs[g] = pid
		}
		currIDs = nextIDs
		currMins = nextMins
	}

	return p, New(p, nil, currIDs[0]), keys
}

func BenchmarkInternalRouteCacheWideWorkingSet(b *testing.B) {
	for _, tc := range []struct {
		name  string
		numL2 int
	}{
		{name: "6000_internal_pages", numL2: 6000},
		{name: "20000_internal_pages", numL2: 20000},
	} {
		b.Run(tc.name, func(b *testing.B) {
			_, tr, keys := buildWideMultiLevelTree(b, tc.numL2)
			dst := make([]byte, 0, 64)
			// Warmup pass across all keys.
			for _, k := range keys {
				var err error
				dst, err = tr.GetAppend(k, dst[:0])
				if err != nil {
					b.Fatalf("warmup GetAppend: %v", err)
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				idx := (i * 1009) % len(keys)
				var err error
				dst, err = tr.GetAppend(keys[idx], dst[:0])
				if err != nil {
					b.Fatalf("GetAppend(%d): %v", idx, err)
				}
			}
		})
	}
}

func cbRoutePrefixBuildSepsDistinct(count int, sharedPrefix string) [][]byte {
	seps := make([][]byte, count)
	for i := 0; i < count; i++ {
		if count > 256 {
			// Compact 3-byte suffixes so 370 entries fit comfortably in a 4KiB internal page.
			b0 := byte('0' + (i/100)%10)
			b1 := byte('0' + (i/10)%10)
			b2 := byte('0' + i%10)
			seps[i] = append([]byte(sharedPrefix), b0, b1, b2)
		} else {
			seps[i] = []byte(fmt.Sprintf("%s%04x/item-%04d", sharedPrefix, i*17, i))
		}
	}
	return seps
}

func cbRoutePrefixBuildSepsWithTieRun(total, tieStart, tieLen int, sharedPrefix string) [][]byte {
	seps := make([][]byte, total)
	for i := 0; i < total; i++ {
		switch {
		case i < tieStart:
			seps[i] = []byte(fmt.Sprintf("%sA%03d/k", sharedPrefix, i))
		case i < tieStart+tieLen:
			seps[i] = []byte(fmt.Sprintf("%sTIE4/item-%04d", sharedPrefix, i-tieStart))
		default:
			seps[i] = []byte(fmt.Sprintf("%sZ%03d/k", sharedPrefix, i))
		}
	}
	return seps
}

func cbRoutePrefixVerifyParity(t *testing.T, n *node.Node, entry *pager.InternalRouteEntry, probes [][]byte) {
	t.Helper()
	if len(entry.KeyPrefixes) != len(entry.Children) {
		t.Fatalf("KeyPrefixes len=%d, want %d", len(entry.KeyPrefixes), len(entry.Children))
	}
	for i := range entry.KeyPrefixes {
		start := 0
		if i > 0 {
			start = int(entry.SuffixEnds[i-1])
		}
		end := int(entry.SuffixEnds[i])
		wantPfx := packPrefix4(entry.SuffixData[start:end])
		if entry.KeyPrefixes[i] != wantPfx {
			t.Fatalf("KeyPrefixes[%d]=0x%08x, want 0x%08x", i, entry.KeyPrefixes[i], wantPfx)
		}
	}
	for _, probe := range probes {
		wantChild, _, err := n.SearchInternalChildID(probe)
		if err != nil {
			t.Fatalf("SearchInternalChildID(%q): %v", probe, err)
		}
		wantIdx, _ := n.SearchInternal(probe)
		gotChild := searchInternalRoute(entry, probe)
		if gotChild != wantChild {
			t.Fatalf("probe=%x (%q): searchInternalRoute=%d, want %d", probe, probe, gotChild, wantChild)
		}
		gotIdx := searchInternalRouteIndex(entry, probe)
		if gotIdx != int(wantIdx) {
			t.Fatalf("probe=%x (%q): searchInternalRouteIndex=%d, want %d", probe, probe, gotIdx, wantIdx)
		}
		// Verify dispatch path matches scalar path on every probe's prefix.
		if len(entry.KeyPrefixes) > 0 && len(probe) >= len(entry.Prefix) && bytes.Equal(probe[:len(entry.Prefix)], entry.Prefix) {
			kpfx := packPrefix4(probe[len(entry.Prefix):])
			lo, hi := searchKeyPrefixBounds(entry.KeyPrefixes, kpfx)
			sLo, sHi := searchKeyPrefixBoundsScalar(entry.KeyPrefixes, kpfx)
			if lo != sLo || hi != sHi {
				t.Fatalf("probe=%x kpfx=0x%08x: searchKeyPrefixBounds=(%d,%d), scalar=(%d,%d)", probe, kpfx, lo, hi, sLo, sHi)
			}
		}
	}
}

func TestInternalRoutePrefixTieAndZeroPadEdgeCases(t *testing.T) {
	compactOpts := node.BuilderOptions{
		InternalPrefixCompression: true,
		InternalCompactChildRefs:  true,
	}

	// 1. Multi-block 4-byte prefix tie runs (80+ keys with a 50+ key tie spanning
	//    block boundaries 31..32 and 63..64, plus exact boundary starts/ends).
	tieCases := []struct {
		name         string
		total        int
		tieStart     int
		tieLen       int
		sharedPrefix string
	}{
		{name: "span_31_32_and_63_64_no_prefix", total: 90, tieStart: 10, tieLen: 60, sharedPrefix: ""},
		{name: "span_31_32_and_63_64_with_prefix", total: 90, tieStart: 10, tieLen: 60, sharedPrefix: "tenant/prod/orders/"},
		{name: "tie_ends_at_31", total: 80, tieStart: 20, tieLen: 12, sharedPrefix: ""},
		{name: "tie_starts_at_32", total: 80, tieStart: 32, tieLen: 16, sharedPrefix: ""},
		{name: "tie_ends_at_63", total: 80, tieStart: 48, tieLen: 16, sharedPrefix: ""},
		{name: "tie_starts_at_64", total: 80, tieStart: 64, tieLen: 16, sharedPrefix: ""},
		{name: "tie_all_entries_85", total: 85, tieStart: 0, tieLen: 85, sharedPrefix: ""},
	}
	for _, tc := range tieCases {
		t.Run("tie/"+tc.name, func(t *testing.T) {
			seps := cbRoutePrefixBuildSepsWithTieRun(tc.total, tc.tieStart, tc.tieLen, tc.sharedPrefix)
			children := make([]uint64, len(seps))
			for i := range children {
				children[i] = uint64(1000 + i)
			}
			n := buildTestInternalNode(t, 42, compactOpts, seps, children, nil, nil, false)
			entry := buildInternalRouteEntry(42, n)
			if entry == nil {
				t.Fatalf("buildInternalRouteEntry returned nil")
			}

			probes := make([][]byte, 0, len(seps)*2+16)
			probes = append(probes,
				[]byte{},
				[]byte{0x00},
				[]byte("tenant"),
				[]byte("tenant/prod/orders"),
				[]byte("tenant/prod/orderr"),
				[]byte("tenant/prod/ordert"),
				[]byte(tc.sharedPrefix),
				[]byte(tc.sharedPrefix+"0000"),
				[]byte(tc.sharedPrefix+"TIE3/zzzz"),
				// Shorter / lexicographically less than all TIE4/item-* entries while sharing "TIE4".
				[]byte(tc.sharedPrefix+"TIE4"),
				[]byte(tc.sharedPrefix+"TIE4/"),
				[]byte(tc.sharedPrefix+"TIE4/a"),
				[]byte(tc.sharedPrefix+"TIE4/item-"),
				// Greater than all TIE4/item-* entries while sharing "TIE4".
				[]byte(tc.sharedPrefix+"TIE4/zzzz"),
				[]byte(tc.sharedPrefix+"TIE5/aaaa"),
				[]byte{0xff, 0xff, 0xff, 0xff},
			)
			for _, s := range seps {
				probes = append(probes, s)
				mid := append(append([]byte(nil), s...), '!')
				probes = append(probes, mid)
			}
			cbRoutePrefixVerifyParity(t, n, entry, probes)
		})
	}

	// 2. Zero-padded short suffixes ("a", "a\x00", "a\x00\x00\x00", etc.) + unsigned high-bit keys.
	zeroPadSuffixes := [][]byte{
		{},
		{0x00},
		{0x00, 0x00},
		{0x00, 0x00, 0x00},
		{0x00, 0x00, 0x00, 0x00},
		{0x00, 0x00, 0x00, 0x00, 0x00},
		{0x00, 0x00, 0x00, 0x00, 0x01},
		[]byte("a"),
		[]byte("a\x00"),
		[]byte("a\x00\x00"),
		[]byte("a\x00\x00\x00"),
		[]byte("a\x00\x00\x00\x00"),
		[]byte("a\x00\x00\x00\x01"),
		[]byte("a\x00\x00\x00a"),
		[]byte("a\x00\x00\x01"),
		[]byte("a\x00\x01"),
		[]byte("a\x01"),
		[]byte("ab"),
		[]byte("ab\x00"),
		[]byte("ab\x00\x00"),
		[]byte("ab\x00\x00\x00"),
		[]byte("abc"),
		[]byte("abc\x00"),
		[]byte("abc\x00\x00"),
		[]byte("abcd"),
		[]byte("abcde"),
		{0x7f, 0xff, 0xff, 0xfe},
		{0x7f, 0xff, 0xff, 0xff},
		{0x7f, 0xff, 0xff, 0xff, 0x00},
		{0x80, 0x00, 0x00, 0x00},
		{0x80, 0x00, 0x00, 0x00, 0x01},
		{0x80, 0x00, 0x00, 0x01},
		{0xff},
		{0xff, 0x00},
		{0xff, 0x00, 0x00, 0x00},
		{0xff, 0xff, 0xff, 0xfe},
		{0xff, 0xff, 0xff, 0xff},
		{0xff, 0xff, 0xff, 0xff, 0x00},
	}
	for _, pfx := range []string{"", "shared/pfx/"} {
		name := "no_prefix"
		if pfx != "" {
			name = "with_prefix"
		}
		t.Run("zeropad/"+name, func(t *testing.T) {
			seps := make([][]byte, len(zeroPadSuffixes))
			children := make([]uint64, len(zeroPadSuffixes))
			for i, suf := range zeroPadSuffixes {
				seps[i] = append([]byte(pfx), suf...)
				children[i] = uint64(2000 + i)
			}
			n := buildTestInternalNode(t, 43, compactOpts, seps, children, nil, nil, false)
			entry := buildInternalRouteEntry(43, n)
			if entry == nil {
				t.Fatalf("buildInternalRouteEntry returned nil")
			}

			probes := [][]byte{
				{},
				[]byte("s"),
				[]byte("shared/pfw"),
				[]byte("shared/pfx"),
				[]byte("shared/pfy"),
				[]byte("shared/pfx/"),
				[]byte(pfx + "a"),
				[]byte(pfx + "a\x00"),
				[]byte(pfx + "a\x00\x00"),
				[]byte(pfx + "a\x00\x00\x00"),
				[]byte(pfx + "a\x00\x00\x00\x00"),
				[]byte(pfx + "a\x00\x00\x00\x00\x00"),
				[]byte(pfx + "a\x00\x00\x00\x02"),
				[]byte(pfx + "aa"),
				[]byte(pfx + "ab\x00\x00\x01"),
				[]byte(pfx + "abc\x00\x01"),
				[]byte(pfx + "abcdd"),
				append([]byte(pfx), 0x7f, 0xff, 0xff, 0xff, 0x01),
				append([]byte(pfx), 0x80),
				append([]byte(pfx), 0x80, 0x00, 0x00, 0x00, 0x00),
				append([]byte(pfx), 0xff, 0x00, 0x00),
				append([]byte(pfx), 0xff, 0xff, 0xff, 0xff, 0xff),
			}
			probes = append(probes, seps...)
			cbRoutePrefixVerifyParity(t, n, entry, probes)
		})
	}

	// 3. Fanout boundary counts: 1, 31, 32, 33, 64, 65, 256, 370.
	for _, count := range []int{1, 31, 32, 33, 64, 65, 256, 370} {
		t.Run(fmt.Sprintf("count_%d", count), func(t *testing.T) {
			seps := cbRoutePrefixBuildSepsDistinct(count, "pfx/")
			children := make([]uint64, count)
			for i := range children {
				children[i] = uint64(3000 + i)
			}
			n := buildTestInternalNode(t, uint64(100+count), compactOpts, seps, children, nil, nil, false)
			entry := buildInternalRouteEntry(uint64(100+count), n)
			if entry == nil {
				t.Fatalf("buildInternalRouteEntry returned nil for count=%d", count)
			}

			probes := make([][]byte, 0, count*2+8)
			probes = append(probes,
				[]byte{},
				[]byte("p"),
				[]byte("pfw"),
				[]byte("pfx"),
				[]byte("pfy"),
				[]byte("pfx/"),
				[]byte("pfx/zzzz"),
				[]byte{0xff, 0xff},
			)
			for _, s := range seps {
				probes = append(probes, s)
				probes = append(probes, append(append([]byte(nil), s...), 0x00))
			}
			cbRoutePrefixVerifyParity(t, n, entry, probes)

			// Verify 0 allocs/op on search paths.
			probe := seps[count/2]
			if allocs := testing.AllocsPerRun(200, func() {
				_ = searchInternalRoute(entry, probe)
			}); allocs != 0 {
				t.Fatalf("count=%d searchInternalRoute allocs=%v, want 0", count, allocs)
			}
			if allocs := testing.AllocsPerRun(200, func() {
				_ = searchInternalRouteIndex(entry, probe)
			}); allocs != 0 {
				t.Fatalf("count=%d searchInternalRouteIndex allocs=%v, want 0", count, allocs)
			}
		})
	}

	// 4. Exhaustive searchKeyPrefixBounds parity (AVX2 vs scalar vs reference linear count)
	//    across lengths 1..130, 255, 256, 257, 370 with boundary values & multi-block ties.
	t.Run("bounds_parity", func(t *testing.T) {
		refBounds := func(s []uint32, kpfx uint32) (int, int) {
			lo, hi := 0, 0
			for _, v := range s {
				if v < kpfx {
					lo++
				}
				if v <= kpfx {
					hi++
				}
			}
			return lo, hi
		}
		lengths := make([]int, 0, 134)
		for n := 1; n <= 130; n++ {
			lengths = append(lengths, n)
		}
		lengths = append(lengths, 255, 256, 257, 370)
		targets := []uint32{0, 1, 0x00000005, 0x7fffffff, 0x80000000, 0x80000001, 0xfffffffe, 0xffffffff}

		for _, n := range lengths {
			// Pattern A: distinct values spanning signed/unsigned boundary.
			s := make([]uint32, n)
			for i := 0; i < n; i++ {
				if i < n/3 {
					s[i] = uint32(i * 3)
				} else if i < (2*n)/3 {
					s[i] = 0x7ffffff0 + uint32(i)
				} else {
					s[i] = 0xfffffe00 + uint32(i)
				}
			}
			for _, tgt := range append(targets, s[0], s[n/2], s[n-1]) {
				wL, wU := refBounds(s, tgt)
				sL, sU := searchKeyPrefixBoundsScalar(s, tgt)
				if sL != wL || sU != wU {
					t.Fatalf("patternA n=%d tgt=0x%08x: scalar=(%d,%d), want (%d,%d)", n, tgt, sL, sU, wL, wU)
				}
				gL, gU := searchKeyPrefixBounds(s, tgt)
				if gL != wL || gU != wU {
					t.Fatalf("patternA n=%d tgt=0x%08x: dispatch=(%d,%d), want (%d,%d)", n, tgt, gL, gU, wL, wU)
				}
			}

			// Pattern B: wide tie run spanning into the tail block.
			tie := make([]uint32, n)
			tieVal := uint32(0x80000000)
			for i := 0; i < n; i++ {
				switch {
				case i < n/5:
					tie[i] = 0x7fffffff
				case i < n-n/10:
					tie[i] = tieVal
				default:
					tie[i] = 0xffffffff
				}
			}
			for _, tgt := range []uint32{0, 0x7ffffffe, 0x7fffffff, tieVal, tieVal + 1, 0xfffffffe, 0xffffffff} {
				wL, wU := refBounds(tie, tgt)
				sL, sU := searchKeyPrefixBoundsScalar(tie, tgt)
				if sL != wL || sU != wU {
					t.Fatalf("patternB n=%d tgt=0x%08x: scalar=(%d,%d), want (%d,%d)", n, tgt, sL, sU, wL, wU)
				}
				gL, gU := searchKeyPrefixBounds(tie, tgt)
				if gL != wL || gU != wU {
					t.Fatalf("patternB n=%d tgt=0x%08x: dispatch=(%d,%d), want (%d,%d)", n, tgt, gL, gU, wL, wU)
				}
			}
		}
	})
}

func cbRoutePrefixBuildBenchEntry(b *testing.B, mode string, count int) (*node.Node, *pager.InternalRouteEntry, [][]byte) {
	b.Helper()
	seps := make([][]byte, count)
	children := make([]uint64, count)
	probes := make([][]byte, count*2)
	for i := 0; i < count; i++ {
		children[i] = uint64(10000 + i)
		switch mode {
		case "varlen":
			// 24B..48B varlen keys with shared 15B prefix and distinct 4B suffix prefixes.
			if count > 128 {
				// Keep suffix <= 9B so 256 entries fit inside a single 4KiB internal page.
				seps[i] = []byte(fmt.Sprintf("app/v2/records/%04x/k%03d", i*19, i))
				probes[2*i] = seps[i]
				probes[2*i+1] = []byte(fmt.Sprintf("app/v2/records/%04x/m%03d", i*19+9, i))
			} else {
				seps[i] = []byte(fmt.Sprintf("app/v2/records/%04x/item-%04d/%s", i*19, i, bytes.Repeat([]byte{'a' + byte(i%26)}, (i*5)%12)))
				probes[2*i] = seps[i]
				probes[2*i+1] = []byte(fmt.Sprintf("app/v2/records/%04x/item-%04d/mid", i*19+9, i))
			}
		case "key8B":
			// 8-byte big-endian keys.
			k := make([]byte, 8)
			v := uint64(i+1) * 0x000102030405
			k[0] = byte(v >> 56)
			k[1] = byte(v >> 48)
			k[2] = byte(v >> 40)
			k[3] = byte(v >> 32)
			k[4] = byte(v >> 24)
			k[5] = byte(v >> 16)
			k[6] = byte(v >> 8)
			k[7] = byte(v)
			seps[i] = k
			probes[2*i] = k
			p := make([]byte, 8)
			v2 := v + 0x000080000000
			p[0] = byte(v2 >> 56)
			p[1] = byte(v2 >> 48)
			p[2] = byte(v2 >> 40)
			p[3] = byte(v2 >> 32)
			p[4] = byte(v2 >> 24)
			p[5] = byte(v2 >> 16)
			p[6] = byte(v2 >> 8)
			p[7] = byte(v2)
			probes[2*i+1] = p
		case "colliding":
			// Groups of 8 entries share an identical 4-byte suffix prefix (100% 8-way tie fallback).
			// Use a strictly increasing ASCII first byte ('0'+grp, valid for grp=0..31) so the
			// page-wide common prefix stops at "app/v2/records/" and every group packs identically.
			grp := i / 8
			tag := fmt.Sprintf("%c___", byte('0'+grp))
			seps[i] = []byte(fmt.Sprintf("app/v2/records/%s/%03d", tag, i))
			probes[2*i] = seps[i]
			probes[2*i+1] = []byte(fmt.Sprintf("app/v2/records/%s/%03dx", tag, i))
		default:
			b.Fatalf("unknown mode %q", mode)
		}
	}
	opts := node.BuilderOptions{InternalPrefixCompression: true, InternalCompactChildRefs: true}
	buf := make([]byte, page.PageSize)
	nb := node.NewBuilderWithOptions(buf, page.PageTypeInternal, opts)
	nb.SetPageID(777)
	for i := range seps {
		if err := nb.AddInternalChildRef(seps[i], page.PageChildRef(children[i])); err != nil {
			b.Fatalf("AddInternalChildRef(%s, %d, i=%d): %v", mode, count, i, err)
		}
	}
	n := nb.Finish()
	entry := buildInternalRouteEntry(777, n)
	if entry == nil {
		b.Fatalf("buildInternalRouteEntry returned nil for mode=%s count=%d", mode, count)
	}
	return n, entry, probes
}

func BenchmarkSearchInternalRoute(b *testing.B) {
	for _, mode := range []string{"varlen", "key8B", "colliding"} {
		for _, count := range []int{32, 64, 128, 256} {
			b.Run(fmt.Sprintf("%s_%d", mode, count), func(b *testing.B) {
				_, entry, probes := cbRoutePrefixBuildBenchEntry(b, mode, count)
				nProbes := len(probes)
				b.ReportAllocs()
				b.ResetTimer()
				var sink uint64
				for i := 0; i < b.N; i++ {
					sink ^= searchInternalRoute(entry, probes[((i%nProbes)*131)%nProbes])
				}
				if sink == 0xdeadbeefcafebabe {
					b.Fatalf("unreachable")
				}
			})
		}
	}

	for _, count := range []int{32, 64, 128, 256} {
		b.Run(fmt.Sprintf("build_%d", count), func(b *testing.B) {
			n, _, _ := cbRoutePrefixBuildBenchEntry(b, "varlen", count)
			b.ReportAllocs()
			b.ResetTimer()
			var sink *pager.InternalRouteEntry
			for i := 0; i < b.N; i++ {
				sink = buildInternalRouteEntry(777, n)
			}
			if sink == nil {
				b.Fatalf("nil entry")
			}
		})
	}
}

func cbSwizzleRouteSlot(pageID uint64) uint64 {
	return ((pageID * 11400714819323198485) >> 51) & 8191
}

func cbSwizzleFindCollidingPageIDs(target uint64, minID uint64, want int) []uint64 {
	slot := cbSwizzleRouteSlot(target)
	out := make([]uint64, 0, want)
	for id := minID; len(out) < want; id++ {
		if id == target {
			continue
		}
		if cbSwizzleRouteSlot(id) == slot {
			out = append(out, id)
		}
	}
	return out
}

func TestInternalRouteSwizzleHashEvictionAndPageReuseRace(t *testing.T) {
	t.Run("swizzle_activation_hash_eviction_and_page_reuse", func(t *testing.T) {
		tt := buildTestThreeLevelVarlenTree(t, node.BuilderOptions{InternalBaseDelta: true}, true)
		dst := make([]byte, 0, 64)

		// Pass 1 populates internal route cache; pass 2 lazily swizzles root -> mid child pointers.
		for pass := 0; pass < 2; pass++ {
			for i, k := range tt.keys {
				got, err := tt.tree.GetAppend(k, dst[:0])
				if err != nil || !bytes.Equal(got, tt.vals[i]) {
					t.Fatalf("pass=%d GetAppend(%d) = %q, %v; want %q", pass, i, got, err, tt.vals[i])
				}
			}
		}

		rootRoute := tt.pager.GetInternalRoute(tt.rootID)
		if rootRoute == nil {
			t.Fatalf("expected root route cached")
		}
		for i, midID := range tt.midIDs {
			midRoute := tt.pager.GetInternalRoute(midID)
			if midRoute == nil {
				t.Fatalf("expected mid %d cached", midID)
			}
			swizzled := rootRoute.SwizzledChild(i)
			if swizzled != midRoute {
				t.Fatalf("rootRoute.SwizzledChild(%d) = %p, want swizzled %p", i, swizzled, midRoute)
			}
		}

		// Verify warm swizzled lookup remains strictly 0 allocs/op.
		probeKey := tt.keys[0]
		probeVal := tt.vals[0]
		if allocs := testing.AllocsPerRun(500, func() {
			got, err := tt.tree.GetAppend(probeKey, dst[:0])
			if err != nil || !bytes.Equal(got, probeVal) {
				t.Fatalf("warm swizzled GetAppend failed: %q %v", got, err)
			}
		}); allocs != 0 {
			t.Fatalf("warm swizzled GetAppend allocs = %v, want 0", allocs)
		}

		// CRITICAL: Hash-evict midIDs[0] from pager.internalRoutes while rootRoute.ChildRoutes[0]
		// still holds the swizzled pointer, then REUSE midIDs[0] on disk with different content!
		mid0ID := tt.midIDs[0]
		oldMid0Route := rootRoute.SwizzledChild(0)
		if oldMid0Route == nil {
			t.Fatalf("expected swizzled mid0 pointer")
		}
		evictors := cbSwizzleFindCollidingPageIDs(mid0ID, 10000, 3)
		for _, evID := range evictors {
			tt.pager.PutInternalRoute(evID, &pager.InternalRouteEntry{
				PageID:   evID,
				Children: []uint64{1},
			})
		}
		if !oldMid0Route.IsInvalidated() {
			t.Fatalf("expected hash-evicted mid0 route to be marked invalidated")
		}
		if tt.pager.GetInternalRoute(mid0ID) != nil {
			t.Fatalf("expected mid0 evicted from internalRoutes")
		}

		// Reuse mid0ID on disk: point all of mid0's keys to a newly written leaf with updated value.
		newLeafID, err := tt.pager.Alloc(1)
		if err != nil {
			t.Fatalf("Alloc new leaf: %v", err)
		}
		updatedVal := []byte("reused-mid0-val-v2")
		leafBuf := make([]byte, page.PageSize)
		lb := node.NewBuilder(leafBuf, page.PageTypeLeaf)
		lb.SetPageID(newLeafID)
		if err := lb.AddLeafEntry(probeKey, updatedVal, node.FlagInline, page.ValuePtr{}); err != nil {
			t.Fatalf("AddLeafEntry: %v", err)
		}
		lb.Finish()
		if err := tt.pager.Write(newLeafID, leafBuf); err != nil {
			t.Fatalf("Write new leaf: %v", err)
		}

		newMidBuf := make([]byte, page.PageSize)
		mb := node.NewBuilderWithOptions(newMidBuf, page.PageTypeInternal, node.BuilderOptions{InternalBaseDelta: true})
		mb.SetPageID(mid0ID)
		if err := mb.AddInternalChildRef(probeKey, page.PageChildRef(newLeafID)); err != nil {
			t.Fatalf("AddInternalChildRef: %v", err)
		}
		mb.Finish()
		if err := tt.pager.Write(mid0ID, newMidBuf); err != nil {
			t.Fatalf("Write reused mid0: %v", err)
		}

		// Lookup MUST NOT follow stale swizzled oldMid0Route; must return updatedVal.
		got, err := tt.tree.GetAppend(probeKey, dst[:0])
		if err != nil || !bytes.Equal(got, updatedVal) {
			t.Fatalf("after hash-eviction + page reuse, GetAppend = %q, %v; want %q", got, err, updatedVal)
		}
		// Keys that were in old mid0's other leaves must now return ErrKeyNotFound.
		if _, err := tt.tree.GetAppend(tt.keys[1], dst[:0]); err != ErrKeyNotFound {
			t.Fatalf("after mid0 reuse, stale key err = %v, want ErrKeyNotFound", err)
		}

		// Verify VerifyOnRead(true) bypasses swizzled routes and catches corruption on mid1.
		mid1ID := tt.midIDs[1]
		mid1Key := tt.keys[128] // first key under mid1 (8 leaves * 16 keys/leaf)
		mid1Val := tt.vals[128]
		if got, err := tt.tree.GetAppend(mid1Key, dst[:0]); err != nil || !bytes.Equal(got, mid1Val) {
			t.Fatalf("pre-corrupt mid1 GetAppend = %q, %v", got, err)
		}
		tt.pager.SetVerifyOnRead(true)
		rawMid1, err := tt.pager.Get(mid1ID)
		if err != nil {
			t.Fatalf("pager.Get(mid1): %v", err)
		}
		saved := rawMid1[page.PageSize-1]
		rawMid1[page.PageSize-1] ^= 0xFF
		if _, err := tt.tree.GetAppend(mid1Key, dst[:0]); err == nil {
			t.Fatalf("expected checksum error with VerifyOnRead=true on corrupted swizzled mid1")
		}
		rawMid1[page.PageSize-1] = saved
		tt.pager.SetVerifyOnRead(false)

		// Verify ClearInternalRouteCache invalidates via routeEpoch bump.
		tt.pager.ClearInternalRouteCache()
		if got, err := tt.tree.GetAppend(mid1Key, dst[:0]); err != nil || !bytes.Equal(got, mid1Val) {
			t.Fatalf("post-clear mid1 GetAppend = %q, %v", got, err)
		}
	})

	t.Run("overlay_fallback_never_swizzles_across_pagers", func(t *testing.T) {
		tt := buildTestThreeLevelVarlenTree(t, node.BuilderOptions{InternalBaseDelta: true}, false)
		overlay, err := pager.NewOverlay(256*1024, 10000, tt.pager)
		if err != nil {
			t.Fatalf("NewOverlay: %v", err)
		}
		defer func() { _ = overlay.Close() }()

		// Allocate a new root in overlay pointing directly to tt.midIDs (which live in fallback tt.pager).
		ovRootID, err := overlay.Alloc(1)
		if err != nil {
			t.Fatalf("overlay.Alloc: %v", err)
		}
		rootBuf := make([]byte, page.PageSize)
		rb := node.NewBuilderWithOptions(rootBuf, page.PageTypeInternal, node.BuilderOptions{InternalBaseDelta: true})
		rb.SetPageID(ovRootID)
		for m, midID := range tt.midIDs {
			if err := rb.AddInternalChildRef(tt.keys[m*128], page.PageChildRef(midID)); err != nil {
				t.Fatalf("AddInternalChildRef: %v", err)
			}
		}
		rb.Finish()
		if err := overlay.Write(ovRootID, rootBuf); err != nil {
			t.Fatalf("overlay.Write: %v", err)
		}

		ovTree := New(overlay, nil, ovRootID)
		dst := make([]byte, 0, 64)
		for pass := 0; pass < 3; pass++ {
			for i, k := range tt.keys {
				got, err := ovTree.GetAppend(k, dst[:0])
				if err != nil || !bytes.Equal(got, tt.vals[i]) {
					t.Fatalf("overlay pass=%d GetAppend(%d) = %q, %v; want %q", pass, i, got, err, tt.vals[i])
				}
			}
		}

		ovRootRoute := overlay.GetInternalRoute(ovRootID)
		if ovRootRoute == nil {
			t.Fatalf("expected overlay root cached")
		}
		for i := range ovRootRoute.ChildRoutes {
			if got := ovRootRoute.SwizzledChild(i); got != nil {
				t.Fatalf("overlay root SwizzledChild(%d) = %p, must NOT swizzle across overlay->fallback pagers", i, got)
			}
		}
	})

	t.Run("concurrent_swizzle_readers_and_invalidators_race", func(t *testing.T) {
		tt := buildTestThreeLevelVarlenTree(t, node.BuilderOptions{InternalBaseDelta: true}, false)
		colliding := cbSwizzleFindCollidingPageIDs(tt.midIDs[0], 20000, 4)

		var wg sync.WaitGroup
		for g := 0; g < 6; g++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				dst := make([]byte, 0, 64)
				for i := 0; i < 600; i++ {
					idx := (i*13 + id*7) % len(tt.keys)
					switch (i + id) % 3 {
					case 0:
						got, err := tt.tree.GetAppend(tt.keys[idx], dst[:0])
						if err != nil || !bytes.Equal(got, tt.vals[idx]) {
							t.Errorf("GetAppend(%d) = %q, %v; want %q", idx, got, err, tt.vals[idx])
							return
						}
					case 1:
						got, err := tt.tree.GetUnsafe(tt.keys[idx])
						if err != nil || !bytes.Equal(got, tt.vals[idx]) {
							t.Errorf("GetUnsafe(%d) = %q, %v; want %q", idx, got, err, tt.vals[idx])
							return
						}
					case 2:
						ent, err := tt.tree.GetEntry(tt.keys[idx])
						if err != nil || !bytes.Equal(ent.Value, tt.vals[idx]) {
							t.Errorf("GetEntry(%d) = %q, %v; want %q", idx, ent.Value, err, tt.vals[idx])
							return
						}
					}
				}
			}(g)
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 300; i++ {
				switch i % 4 {
				case 0:
					evIdx := (i / 4) % len(colliding)
					evID0 := colliding[evIdx]
					evID1 := colliding[(evIdx+1)%len(colliding)]
					tt.pager.PutInternalRoute(evID0, &pager.InternalRouteEntry{
						PageID:   evID0,
						Children: []uint64{1},
					})
					tt.pager.PutInternalRoute(evID1, &pager.InternalRouteEntry{
						PageID:   evID1,
						Children: []uint64{1},
					})
				case 1:
					tt.pager.InvalidateInternalRoute(tt.midIDs[i%len(tt.midIDs)])
				case 2:
					tt.pager.InvalidateInternalRoute(tt.rootID)
				case 3:
					if (i+1)%20 == 0 {
						tt.pager.ClearInternalRouteCache()
					}
				}
			}
		}()
		wg.Wait()
	})

	t.Run("evicted_swizzled_subtree_reclaimed_by_gc", func(t *testing.T) {
		tt := buildTestThreeLevelVarlenTree(t, node.BuilderOptions{InternalBaseDelta: true}, false)
		dst := make([]byte, 0, 64)
		for pass := 0; pass < 2; pass++ {
			for i, k := range tt.keys {
				got, err := tt.tree.GetAppend(k, dst[:0])
				if err != nil || !bytes.Equal(got, tt.vals[i]) {
					t.Fatalf("pass=%d GetAppend(%d): %q %v", pass, i, got, err)
				}
			}
		}
		rootRoute := tt.pager.GetInternalRoute(tt.rootID)
		if rootRoute == nil {
			t.Fatalf("expected root route cached")
		}
		mid0ID := tt.midIDs[0]
		cleaned := make(chan struct{}, 1)
		var mid0WP weak.Pointer[pager.InternalRouteEntry]
		func() {
			mid0 := rootRoute.SwizzledChild(0)
			if mid0 == nil {
				t.Fatalf("expected swizzled mid0")
			}
			mid0WP = weak.Make(mid0)
			runtime.AddCleanup(mid0, func(ch chan struct{}) {
				select {
				case ch <- struct{}{}:
				default:
				}
			}, cleaned)
		}()

		// Hash-evict mid0 from pager.internalRoutes while rootRoute remains live and
		// rootRoute.ChildRoutes[0] is NOT traversed again.
		for _, evID := range cbSwizzleFindCollidingPageIDs(mid0ID, 30000, 3) {
			tt.pager.PutInternalRoute(evID, &pager.InternalRouteEntry{
				PageID:   evID,
				Children: []uint64{1},
			})
		}
		// Immediately after eviction, rootRoute's swizzled link must already be unlinked.
		if rootRoute.SwizzledChild(0) != nil {
			t.Fatalf("expected rootRoute.SwizzledChild(0) == nil immediately upon mid0 eviction")
		}
		for i := 0; i < 20; i++ {
			runtime.GC()
			runtime.Gosched()
			if mid0WP.Value() == nil {
				break
			}
		}
		if mid0WP.Value() != nil {
			t.Fatalf("evicted swizzled mid0 was retained by live rootRoute (weak still non-nil)")
		}
		select {
		case <-cleaned:
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for AddCleanup callback after mid0 weak.Pointer cleared")
		}
		if rootRoute.SwizzledChild(0) != nil {
			t.Fatalf("expected rootRoute.SwizzledChild(0) == nil after GC reclamation")
		}
		runtime.KeepAlive(rootRoute)
	})
}

func TestInternalRouteCacheRejectsEmptyNonFirstAndNonMonotonicSeparators811(t *testing.T) {
	// Reproduces tree-db/treedb#811: on a legacy pre-#781 internal page where
	// index 21 carries an empty separator key (key=""), caching the page in
	// internalRoutes caused searchKeyPrefixBounds's monotonic prefix counter to
	// count both index 0 and index 21 as < 0x02000000, returning child 1 instead
	// of child 0 and failing lookups for the text-v2 format record {0x02, 0x00}.
	buildRawInternal := func(t *testing.T, pageID uint64, opts node.BuilderOptions, seps [][]byte, children []uint64) *node.Node {
		t.Helper()
		buf := make([]byte, page.PageSize)
		b := node.NewBuilderWithOptions(buf, page.PageTypeInternal, opts)
		b.SetPageID(pageID)
		for i := range seps {
			if err := b.AddInternalChild(seps[i], children[i]); err != nil {
				t.Fatalf("AddInternalChild(%d): %v", i, err)
			}
		}
		return b.Finish()
	}

	makePosKey := func(ord uint64, term string) []byte {
		k := make([]byte, 0, 10+1+len(term))
		k = append(k, 0x02, 0x22)
		k = append(k, 0, 0, 0, 0, 0, 0, byte(ord>>8), byte(ord))
		k = append(k, byte(len(term)))
		k = append(k, term...)
		return k
	}

	t.Run("rejects_malformed_with_zero_allocs", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			opts node.BuilderOptions
		}{
			{name: "plain", opts: node.BuilderOptions{}},
			{name: "prefix_compact", opts: node.BuilderOptions{InternalPrefixCompression: true, InternalCompactChildRefs: true}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				emptyNonFirst := buildRawInternal(t, 50, tc.opts,
					[][]byte{{}, makePosKey(0x2e33, "comp"), {}, makePosKey(0xf23b, "s")},
					[]uint64{10, 11, 12, 13},
				)
				if allocs := testing.AllocsPerRun(200, func() {
					if buildInternalRouteEntry(50, emptyNonFirst) != nil {
						t.Fatal("expected nil route for empty non-first separator")
					}
				}); allocs != 0 {
					t.Fatalf("empty non-first allocs=%v, want 0", allocs)
				}

				nonMonotonic := buildRawInternal(t, 51, tc.opts,
					[][]byte{{}, makePosKey(0x4000, "z"), makePosKey(0x3000, "a")},
					[]uint64{10, 11, 12},
				)
				if allocs := testing.AllocsPerRun(200, func() {
					if buildInternalRouteEntry(51, nonMonotonic) != nil {
						t.Fatal("expected nil route for non-monotonic separator")
					}
				}); allocs != 0 {
					t.Fatalf("non-monotonic allocs=%v, want 0", allocs)
				}

				duplicate := buildRawInternal(t, 52, tc.opts,
					[][]byte{{}, makePosKey(0x4000, "a"), makePosKey(0x4000, "a")},
					[]uint64{10, 11, 12},
				)
				if buildInternalRouteEntry(52, duplicate) != nil {
					t.Fatal("expected nil route for duplicate separator")
				}

				// Wide (>512 B) non-monotonic keys exercise the pass-2 suffixData guard.
				wideA := append([]byte{0x02, 0x22}, bytes.Repeat([]byte("a"), 600)...)
				wideB := append([]byte{0x02, 0x22}, bytes.Repeat([]byte("b"), 600)...)
				wideOutOfOrder := buildRawInternal(t, 53, tc.opts,
					[][]byte{{}, wideB, wideA},
					[]uint64{10, 11, 12},
				)
				if buildInternalRouteEntry(53, wideOutOfOrder) != nil {
					t.Fatal("expected nil route for >512B non-monotonic separator")
				}

				// Healthy page with empty entry 0 remains cacheable.
				healthy := buildRawInternal(t, 54, tc.opts,
					[][]byte{{}, makePosKey(0x2e33, "comp"), makePosKey(0x52f2, "s")},
					[]uint64{10, 11, 12},
				)
				if buildInternalRouteEntry(54, healthy) == nil {
					t.Fatal("expected healthy page with empty entry 0 to remain cacheable")
				}
			})
		}
	})

	t.Run("text_v2_format_key_readable_through_corrupt_p117_shape", func(t *testing.T) {
		p, err := pager.Open(filepath.Join(t.TempDir(), "index.db"), 256*1024)
		if err != nil {
			t.Fatalf("pager.Open: %v", err)
		}
		defer func() { _ = p.Close() }()

		const count = 24
		children := make([]uint64, count)
		seps := make([][]byte, count)
		formatKey := []byte{0x02, 0x00}
		formatVal := []byte("positions-format-v1")

		for i := 0; i < count; i++ {
			leafID, err := p.Alloc(1)
			if err != nil {
				t.Fatalf("Alloc leaf %d: %v", i, err)
			}
			children[i] = leafID
			data, err := p.GetForWrite(leafID)
			if err != nil {
				t.Fatalf("GetForWrite leaf %d: %v", i, err)
			}
			lb := node.NewBuilder(data, page.PageTypeLeaf)
			lb.SetPageID(leafID)
			if i == 0 {
				if err := lb.AddLeafEntry(formatKey, formatVal, node.FlagInline, page.ValuePtr{}); err != nil {
					t.Fatalf("AddLeafEntry format: %v", err)
				}
				if err := lb.AddLeafEntry(makePosKey(0x0010, "a"), []byte("p0"), node.FlagInline, page.ValuePtr{}); err != nil {
					t.Fatalf("AddLeafEntry pos0: %v", err)
				}
				seps[i] = []byte{}
			} else if i == 21 {
				// Pre-#781 empty non-first separator key at index 21 of 24.
				if err := lb.AddLeafEntry(makePosKey(0x8eee, "t"), []byte("p21"), node.FlagInline, page.ValuePtr{}); err != nil {
					t.Fatalf("AddLeafEntry pos21: %v", err)
				}
				seps[i] = []byte{}
			} else {
				ord := uint64(0x2e00 + i*0x0200)
				if i >= 22 {
					ord = uint64(0xf200 + (i-22)*0x0200)
				}
				k := makePosKey(ord, "term")
				if err := lb.AddLeafEntry(k, []byte("pv"), node.FlagInline, page.ValuePtr{}); err != nil {
					t.Fatalf("AddLeafEntry pos %d: %v", i, err)
				}
				seps[i] = k
			}
			lb.FinishNoNode()
		}

		rootID, err := p.Alloc(1)
		if err != nil {
			t.Fatalf("Alloc root: %v", err)
		}
		rootData, err := p.GetForWrite(rootID)
		if err != nil {
			t.Fatalf("GetForWrite root: %v", err)
		}
		rb := node.NewBuilderWithOptions(rootData, page.PageTypeInternal, node.BuilderOptions{
			InternalPrefixCompression: true,
			InternalCompactChildRefs:  true,
		})
		rb.SetPageID(rootID)
		for i := 0; i < count; i++ {
			if err := rb.AddInternalChild(seps[i], children[i]); err != nil {
				t.Fatalf("AddInternalChild(%d): %v", i, err)
			}
		}
		rb.FinishNoNode()

		tr := New(p, nil, rootID)
		for iter := 0; iter < 8; iter++ {
			got, err := tr.GetAppend(formatKey, nil)
			if err != nil || !bytes.Equal(got, formatVal) {
				t.Fatalf("iter=%d GetAppend(formatKey) = %q, %v; want %q, nil", iter, got, err, formatVal)
			}
			if p.GetInternalRoute(rootID) != nil {
				t.Fatalf("iter=%d malformed root %d was unexpectedly cached in internalRoutes", iter, rootID)
			}

			it := tr.Iterator(formatKey, nil)
			valid := it.Valid()
			var gotK, gotV []byte
			if valid {
				gotK = append([]byte(nil), it.UnsafeKey()...)
				gotV = append([]byte(nil), it.UnsafeValue()...)
			}
			itErr := it.Error()
			_ = it.Close()
			if !valid || itErr != nil || !bytes.Equal(gotK, formatKey) || !bytes.Equal(gotV, formatVal) {
				t.Fatalf("iter=%d Seek(formatKey) valid=%v err=%v key=%x val=%q", iter, valid, itErr, gotK, gotV)
			}
			if p.GetInternalRoute(rootID) != nil {
				t.Fatalf("iter=%d malformed root %d was unexpectedly cached by Iterator.Seek", iter, rootID)
			}
		}
	})
}
