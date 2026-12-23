package db

import (
	"bytes"
	"cmp"
	"context"
	"fmt"
	"os"
	"reflect"
	"slices"
	"testing"

	"treedb.dev/engine/page"
	"treedb.dev/internal/crypto"
	"treedb.dev/internal/node"
	"treedb.dev/internal/tree"
	"treedb.dev/internal/valuelog"
)

func mustCloseTB(t testing.TB, c interface{ Close() error }) {
	t.Helper()
	if c == nil {
		return
	}
	if err := c.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func newTestKeyRingTB(t testing.TB, keyID uint32, fill byte) *crypto.StaticKeyRing {
	t.Helper()
	var key [crypto.AES256KeySize]byte
	for i := range key {
		key[i] = fill ^ byte(i)
	}
	kr, err := crypto.NewSingleKeyRing(keyID, key[:])
	if err != nil {
		t.Fatalf("NewSingleKeyRing: %v", err)
	}
	return kr
}

type mixedLeafFixture struct {
	dir          string
	opts         Options
	vlogFileID   uint32
	leafCount    int
	inlineLeaves int
	ptrLeaves    int
	totalPtrs    int64
	expectedKV   map[string][]byte
	inlinePtrs   []page.LeafLogPtr
}

func buildMixedInlineAndPointerDB(t testing.TB, dir string, totalLeaves int, encrypted bool, compressed bool) mixedLeafFixture {
	t.Helper()
	opts := Options{
		Dir:                        dir,
		Durability:                 DurabilityWALOffRelaxed,
		DisableBackgroundPrune:     true,
		IndexOuterLeavesInValueLog: true,
		LeafPrefixCompression:      true,
		IndexColumnarLeaves:        true,
		IndexPackedValuePtr:        true,
		ValueLog: ValueLogOptions{
			PointerThreshold: 4096,
			ForcePointers:    false,
			ReadIntegrity:    IntegrityVerify,
		},
	}
	if encrypted {
		opts.EncryptionKeyRing = newTestKeyRingTB(t, 1, 0x7a)
	}

	d, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	vlogDir := ValueLogDirPath(dir)
	if err := os.MkdirAll(vlogDir, 0o755); err != nil {
		t.Fatalf("MkdirAll(vlogDir): %v", err)
	}
	vlogFileID, err := valuelog.EncodeFileID(0, 1)
	if err != nil {
		t.Fatalf("EncodeFileID: %v", err)
	}
	vw, err := valuelog.NewWriter(valuelog.SegmentPath(vlogDir, vlogFileID), vlogFileID)
	if err != nil {
		t.Fatalf("valuelog.NewWriter: %v", err)
	}
	vw.SetCipher(d.frameCipher)

	leafLog := newRewriteWriter(vlogDir, 0, 0, 64<<20)
	leafLog.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 1)
	leafLog.cipher = d.frameCipher
	leafLog.blockCompression = compressed
	d.SetLeafPageLog(leafLog)

	// Target 80% inline-only outer leaves and 20% pointer-bearing outer leaves.
	// Use ~950B inline values (3 keys fill most of a 4 KiB leaf) or 1 pointer
	// entry flanked by large inline values so leaf boundaries are deterministic.
	inlineVal := bytes.Repeat([]byte("inline-leaf-value-padding-"), 42) // ~1092B
	ptrVal := bytes.Repeat([]byte("pointer-value-body-"), 64)
	expectedKV := make(map[string][]byte, totalLeaves*3)
	var totalPtrs int64

	b := d.NewBatch().(*Batch)
	var nextRID uint64 = 1
	const keysPerLeaf = 3
	for leafIdx := 0; leafIdx < totalLeaves; leafIdx++ {
		isPtrLeaf := leafIdx%5 == 0
		for j := 0; j < keysPerLeaf; j++ {
			key := fmt.Sprintf("k/%06d/%d", leafIdx, j)
			if isPtrLeaf && j == 1 {
				val := append([]byte(nil), ptrVal...)
				val[0] = byte(leafIdx)
				vptr, err := vw.Append(0, nil, nextRID, val)
				if err != nil {
					t.Fatalf("vw.Append(%s): %v", key, err)
				}
				nextRID++
				if err := b.SetPointer([]byte(key), vptr); err != nil {
					t.Fatalf("SetPointer(%s): %v", key, err)
				}
				expectedKV[key] = val
				totalPtrs++
			} else {
				val := append([]byte(nil), inlineVal...)
				val[0] = byte(leafIdx)
				val[1] = byte(j)
				if err := b.Set([]byte(key), val); err != nil {
					t.Fatalf("Set(%s): %v", key, err)
				}
				expectedKV[key] = val
			}
		}
	}
	mustCloseTB(t, vw)
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}
	if err := b.WriteSync(); err != nil {
		t.Fatalf("WriteSync: %v", err)
	}
	mustCloseTB(t, b)
	d.SetLeafPageLog(nil)
	mustCloseTB(t, leafLog)

	// Measure actual stamped leaf distribution in the persisted B-tree.
	snap := d.AcquireSnapshot()
	if snap == nil {
		t.Fatal("AcquireSnapshot returned nil")
	}
	var inlineLeaves, ptrLeaves int
	var inlinePtrs []page.LeafLogPtr
	visited := make(map[uint64]struct{})
	var walk func(id uint64)
	walk = func(id uint64) {
		if id == 0 {
			return
		}
		if _, ok := visited[id]; ok {
			return
		}
		visited[id] = struct{}{}
		data, err := snap.idx.pager.Get(id)
		if err != nil {
			t.Fatalf("pager.Get(%d): %v", id, err)
		}
		n := node.NewNodeView(data)
		if n.Type() != page.PageTypeInternal {
			return
		}
		var children []uint64
		if err := n.WalkInternalChildren(&children, func(ptr page.LeafLogPtr) error {
			if ptr.HasKnownNoValuePtrs() {
				inlineLeaves++
				inlinePtrs = append(inlinePtrs, ptr)
			} else {
				ptrLeaves++
			}
			return nil
		}); err != nil {
			t.Fatalf("WalkInternalChildren(%d): %v", id, err)
		}
		for _, childID := range children {
			walk(childID)
		}
	}
	walk(snap.state.RootPageID)
	mustCloseTB(t, snap)
	mustCloseTB(t, d)

	return mixedLeafFixture{
		dir:          dir,
		opts:         opts,
		vlogFileID:   vlogFileID,
		leafCount:    inlineLeaves + ptrLeaves,
		inlineLeaves: inlineLeaves,
		ptrLeaves:    ptrLeaves,
		totalPtrs:    totalPtrs,
		expectedKV:   expectedKV,
		inlinePtrs:   inlinePtrs,
	}
}

func stripKnownNoValuePtrsFromTree(t testing.TB, d *DB) int {
	t.Helper()
	snap := d.AcquireSnapshot()
	if snap == nil {
		t.Fatal("AcquireSnapshot returned nil")
	}
	rootID := snap.state.RootPageID
	mustCloseTB(t, snap)

	stripped := 0
	visited := make(map[uint64]struct{})
	var rewrite func(id uint64)
	rewrite = func(id uint64) {
		if id == 0 {
			return
		}
		if _, ok := visited[id]; ok {
			return
		}
		visited[id] = struct{}{}
		data, err := d.Pager().Get(id)
		if err != nil {
			t.Fatalf("pager.Get(%d): %v", id, err)
		}
		n := node.NewNodeView(data)
		if n.Type() != page.PageTypeInternal {
			return
		}
		count := n.Count()
		buf := make([]byte, page.PageSize)
		ib := node.NewBuilderWithOptions(buf, page.PageTypeInternal, node.BuilderOptions{
			InternalPrefixCompression: n.InternalPrefixCompressedEnabled(),
			InternalCompactChildRefs:  n.InternalCompactChildRefsEnabled(),
		})
		ib.SetPageID(id)
		changed := false
		var childPages []uint64
		for i := uint16(0); i < count; i++ {
			k, ref, err := n.GetInternalEntryRefView(i)
			if err != nil {
				t.Fatalf("GetInternalEntryRefView(%d, %d): %v", id, i, err)
			}
			if ref.IsLeafLog() && ref.Log.HasKnownNoValuePtrs() {
				ref.Log = ref.Log.WithKnownNoValuePtrs(false)
				changed = true
				stripped++
			} else if ref.IsPage() {
				childPages = append(childPages, ref.Page)
			}
			if err := ib.AddInternalChildRef(k, ref); err != nil {
				t.Fatalf("AddInternalChildRef(%d, %d): %v", id, i, err)
			}
		}
		if changed {
			ib.Finish()
			if err := d.Pager().Write(id, buf); err != nil {
				t.Fatalf("pager.Write(%d): %v", id, err)
			}
		}
		for _, childID := range childPages {
			rewrite(childID)
		}
	}
	rewrite(rootID)
	return stripped
}

func TestKnownNoValuePtrs_SkipsInlineOuterLeafReadsAndPreservesLegacyZeroFallback(t *testing.T) {
	dir := t.TempDir()
	fx := buildMixedInlineAndPointerDB(t, dir, 100, true, true)
	if fx.inlineLeaves == 0 || fx.ptrLeaves == 0 {
		t.Fatalf("expected mixed inline and pointer outer leaves, got inline=%d ptr=%d", fx.inlineLeaves, fx.ptrLeaves)
	}
	if fx.inlineLeaves < fx.ptrLeaves*2 {
		t.Fatalf("expected majority inline-only leaves (~80/20), got inline=%d ptr=%d", fx.inlineLeaves, fx.ptrLeaves)
	}

	openFresh := func(targetDir string) *DB {
		opts := fx.opts
		opts.Dir = targetDir
		d, err := Open(opts)
		if err != nil {
			t.Fatalf("reopen(%s): %v", targetDir, err)
		}
		if err := d.RefreshValueLogSet(); err != nil {
			t.Fatalf("RefreshValueLogSet(%s): %v", targetDir, err)
		}
		return d
	}

	// Open the DB once so both flagged and stripped-legacy scans run against the
	// exact same value_vlog / leaf_vlog segments and offsets (avoiding inode/path
	// identity mismatch from copying a directory tree).
	db := openFresh(dir)
	defer closeNoErr(t, db)

	collectors := maintenanceReachabilityLeafGenerationTotals |
		maintenanceReachabilityValueLogRefCounts |
		maintenanceReachabilityValueLogLiveBytes

	flaggedSnap := db.AcquireSnapshot()
	flaggedRes, err := db.maintenanceReachabilityScan(context.Background(), flaggedSnap, maintenanceReachabilityScanOptions{Collectors: collectors})
	closeNoErr(t, flaggedSnap)
	if err != nil {
		t.Fatalf("flagged maintenanceReachabilityScan: %v", err)
	}
	flaggedChunkPlan, err := db.ValueLogRewriteChunkPlan(context.Background(), ValueLogRewriteOnlineOptions{SourceFileIDs: []uint32{fx.vlogFileID}}, 64<<10)
	if err != nil {
		t.Fatalf("flagged ValueLogRewriteChunkPlan: %v", err)
	}

	stripped := stripKnownNoValuePtrsFromTree(t, db)
	if stripped != fx.inlineLeaves {
		t.Fatalf("stripped=%d want %d", stripped, fx.inlineLeaves)
	}

	legacySnap := db.AcquireSnapshot()
	legacyRes, err := db.maintenanceReachabilityScan(context.Background(), legacySnap, maintenanceReachabilityScanOptions{Collectors: collectors})
	closeNoErr(t, legacySnap)
	if err != nil {
		t.Fatalf("legacy maintenanceReachabilityScan: %v", err)
	}
	legacyChunkPlan, err := db.ValueLogRewriteChunkPlan(context.Background(), ValueLogRewriteOnlineOptions{SourceFileIDs: []uint32{fx.vlogFileID}}, 64<<10)
	if err != nil {
		t.Fatalf("legacy ValueLogRewriteChunkPlan: %v", err)
	}

	// Verify 0 payload scans on inline-only leaves for flagged DB, while legacy
	// 0-flag pointers still scan 100% of outer leaves.
	if flaggedRes.outerLeafRecords != int64(fx.ptrLeaves) {
		t.Fatalf("flagged outerLeafRecords=%d want %d (inline=%d must be skipped)", flaggedRes.outerLeafRecords, fx.ptrLeaves, fx.inlineLeaves)
	}
	if legacyRes.outerLeafRecords != int64(fx.leafCount) {
		t.Fatalf("legacy outerLeafRecords=%d want %d (all leaves must still be scanned)", legacyRes.outerLeafRecords, fx.leafCount)
	}
	if !reflect.DeepEqual(flaggedRes.valueLogRefCounts, legacyRes.valueLogRefCounts) {
		t.Fatalf("valueLogRefCounts mismatch: flagged=%v legacy=%v", flaggedRes.valueLogRefCounts, legacyRes.valueLogRefCounts)
	}
	if !reflect.DeepEqual(flaggedRes.valueLogLiveBytesBySegment, legacyRes.valueLogLiveBytesBySegment) {
		t.Fatalf("valueLogLiveBytesBySegment mismatch: flagged=%v legacy=%v", flaggedRes.valueLogLiveBytesBySegment, legacyRes.valueLogLiveBytesBySegment)
	}
	if !reflect.DeepEqual(flaggedRes.valueLogLiveCopyBytesBySegment, legacyRes.valueLogLiveCopyBytesBySegment) {
		t.Fatalf("valueLogLiveCopyBytesBySegment mismatch: flagged=%v legacy=%v", flaggedRes.valueLogLiveCopyBytesBySegment, legacyRes.valueLogLiveCopyBytesBySegment)
	}
	if !reflect.DeepEqual(flaggedRes.leafGenerationLive.Generations, legacyRes.leafGenerationLive.Generations) {
		t.Fatalf("leafGenerationLive mismatch: flagged=%+v legacy=%+v", flaggedRes.leafGenerationLive.Generations, legacyRes.leafGenerationLive.Generations)
	}
	if flaggedRes.valueLogRefCounts[fx.vlogFileID] != uint64(fx.totalPtrs) {
		t.Fatalf("refCount[%d]=%d want %d", fx.vlogFileID, flaggedRes.valueLogRefCounts[fx.vlogFileID], fx.totalPtrs)
	}
	if flaggedChunkPlan.SelectedBytesTotal != legacyChunkPlan.SelectedBytesTotal ||
		flaggedChunkPlan.SelectedBytesLive != legacyChunkPlan.SelectedBytesLive ||
		flaggedChunkPlan.BytesLive != legacyChunkPlan.BytesLive ||
		!reflect.DeepEqual(flaggedChunkPlan.SourceChunks, legacyChunkPlan.SourceChunks) {
		t.Fatalf("chunk plan mismatch: flagged=%+v legacy=%+v", flaggedChunkPlan, legacyChunkPlan)
	}

	// Verify ValueLogRewriteOnline preserves exact KV state on both flagged and
	// legacy 0-flag databases.
	attachLeafLog := func(target *DB, targetDir string, seq uint32) func() {
		ll := newRewriteWriter(ValueLogDirPath(targetDir), 0, 0, 64<<20)
		ll.ConfigureLeafLog(LeafLogDirPath(targetDir), rewriteLeafLogLaneID, seq)
		ll.cipher = target.frameCipher
		ll.blockCompression = true
		target.SetLeafPageLog(ll)
		return func() {
			target.SetLeafPageLog(nil)
			closeNoErr(t, ll)
		}
	}
	rewriteOpts := ValueLogRewriteOnlineOptions{
		SourceFileIDs: []uint32{fx.vlogFileID},
		BatchSize:     16,
	}
	detachLegacy := attachLeafLog(db, dir, 10)
	_, err = db.ValueLogRewriteOnline(context.Background(), rewriteOpts)
	detachLegacy()
	if err != nil {
		t.Fatalf("legacy ValueLogRewriteOnline: %v", err)
	}
	for k, want := range fx.expectedKV {
		gotLegacy, err := db.Get([]byte(k))
		if err != nil || !bytes.Equal(gotLegacy, want) {
			t.Fatalf("legacy DB Get(%s) err=%v len=%d want len=%d", k, err, len(gotLegacy), len(want))
		}
	}

	flaggedRewriteDir := t.TempDir()
	flaggedRewriteFx := buildMixedInlineAndPointerDB(t, flaggedRewriteDir, 100, true, true)
	flaggedRewriteDB := openFresh(flaggedRewriteDir)
	defer closeNoErr(t, flaggedRewriteDB)
	detachFlagged := attachLeafLog(flaggedRewriteDB, flaggedRewriteDir, 10)
	_, err = flaggedRewriteDB.ValueLogRewriteOnline(context.Background(), ValueLogRewriteOnlineOptions{
		SourceFileIDs: []uint32{flaggedRewriteFx.vlogFileID},
		BatchSize:     16,
	})
	detachFlagged()
	if err != nil {
		t.Fatalf("flagged ValueLogRewriteOnline: %v", err)
	}
	for k, want := range flaggedRewriteFx.expectedKV {
		gotFlagged, err := flaggedRewriteDB.Get([]byte(k))
		if err != nil || !bytes.Equal(gotFlagged, want) {
			t.Fatalf("flagged DB Get(%s) err=%v len=%d want len=%d", k, err, len(gotFlagged), len(want))
		}
	}

	// Verify ungrouped inline-only leaf payloads are never even read, decrypted,
	// or decompressed when KnownNoValuePtrs is set: corrupt the payload body of
	// an ungrouped inline-only leaf (keeping header valid for accumulateLeafRun)
	// and confirm flagged scans succeed while legacy 0-flag scans fail.
	buildPoisoned := func(pDir string) (Options, uint32) {
		pOpts := Options{
			Dir:                        pDir,
			Durability:                 DurabilityWALOffRelaxed,
			DisableBackgroundPrune:     true,
			IndexOuterLeavesInValueLog: true,
			LeafPrefixCompression:      true,
			IndexColumnarLeaves:        true,
			IndexPackedValuePtr:        true,
			ValueLog: ValueLogOptions{
				PointerThreshold: 4096,
				ForcePointers:    false,
				ReadIntegrity:    IntegrityVerify,
			},
			EncryptionKeyRing: newTestEncryptionKeyRing(t, 1, 0x3c),
		}
		d, err := Open(pOpts)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		vlogDir := ValueLogDirPath(pDir)
		if err := os.MkdirAll(vlogDir, 0o755); err != nil {
			t.Fatalf("MkdirAll: %v", err)
		}
		vlogFileID, err := valuelog.EncodeFileID(0, 1)
		if err != nil {
			t.Fatalf("EncodeFileID: %v", err)
		}
		vw, err := valuelog.NewWriter(valuelog.SegmentPath(vlogDir, vlogFileID), vlogFileID)
		if err != nil {
			t.Fatalf("NewWriter: %v", err)
		}
		vw.SetCipher(d.frameCipher)
		vptr, err := vw.Append(0, nil, 1, bytes.Repeat([]byte("ptr-val-"), 64))
		if err != nil {
			t.Fatalf("vw.Append: %v", err)
		}
		closeNoErr(t, vw)

		leafLog := newRewriteWriter(vlogDir, 0, 0, 64<<20)
		leafLog.ConfigureLeafLog(LeafLogDirPath(pDir), rewriteLeafLogLaneID, 1)
		leafLog.cipher = d.frameCipher
		leafLog.blockCompression = true
		d.SetLeafPageLog(leafLog)

		if err := d.RefreshValueLogSet(); err != nil {
			t.Fatalf("RefreshValueLogSet: %v", err)
		}
		inlineVal := bytes.Repeat([]byte("inline-poison-"), 80)
		b1 := d.NewBatch().(*Batch)
		for i := 0; i < 12; i++ {
			if err := b1.Set([]byte(fmt.Sprintf("a/%03d", i)), inlineVal); err != nil {
				t.Fatalf("Set inline: %v", err)
			}
		}
		if err := b1.WriteSync(); err != nil {
			t.Fatalf("WriteSync inline: %v", err)
		}
		closeNoErr(t, b1)

		b2 := d.NewBatch().(*Batch)
		if err := b2.SetPointer([]byte("z/ptr"), vptr); err != nil {
			t.Fatalf("SetPointer: %v", err)
		}
		if err := b2.WriteSync(); err != nil {
			t.Fatalf("WriteSync ptr: %v", err)
		}
		closeNoErr(t, b2)
		d.SetLeafPageLog(nil)
		closeNoErr(t, leafLog)

		snap := d.AcquireSnapshot()
		type loc struct {
			fileID uint32
			offset uint64
		}
		ptrLocs := make(map[loc]bool)
		var inlinePtrs []page.LeafLogPtr
		visited := make(map[uint64]struct{})
		var walk func(id uint64)
		walk = func(id uint64) {
			if id == 0 {
				return
			}
			if _, ok := visited[id]; ok {
				return
			}
			visited[id] = struct{}{}
			data, err := snap.idx.pager.Get(id)
			if err != nil {
				t.Fatalf("pager.Get(%d): %v", id, err)
			}
			n := node.NewNodeView(data)
			if n.Type() != page.PageTypeInternal {
				return
			}
			var children []uint64
			if err := n.WalkInternalChildren(&children, func(ptr page.LeafLogPtr) error {
				if ptr.HasKnownNoValuePtrs() {
					inlinePtrs = append(inlinePtrs, ptr)
				} else {
					ptrLocs[loc{fileID: ptr.FileID, offset: ptr.Offset}] = true
				}
				return nil
			}); err != nil {
				t.Fatalf("WalkInternalChildren: %v", err)
			}
			for _, childID := range children {
				walk(childID)
			}
		}
		walk(snap.state.RootPageID)
		closeNoErr(t, snap)
		closeNoErr(t, d)

		poisoned := 0
		for _, ptr := range inlinePtrs {
			if ptrLocs[loc{fileID: ptr.FileID, offset: ptr.Offset}] {
				continue
			}
			recLen := int64(ptr.RecordLength())
			if recLen <= valuelog.HeaderSize+4 {
				continue
			}
			segPath := valuelog.SegmentPath(LeafLogDirPath(pDir), ptr.ValueLogFileID())
			f, err := os.OpenFile(segPath, os.O_RDWR, 0)
			if err != nil {
				t.Fatalf("OpenFile(%s): %v", segPath, err)
			}
			pos := int64(ptr.Offset) + recLen - 1
			var b [1]byte
			if _, err := f.ReadAt(b[:], pos); err != nil {
				_ = f.Close()
				t.Fatalf("ReadAt(%d): %v", pos, err)
			}
			b[0] ^= 0xFF
			if _, err := f.WriteAt(b[:], pos); err != nil {
				_ = f.Close()
				t.Fatalf("WriteAt(%d): %v", pos, err)
			}
			if err := f.Close(); err != nil {
				t.Fatalf("Close(%s): %v", segPath, err)
			}
			poisoned++
		}
		if poisoned == 0 {
			t.Fatal("expected at least 1 ungrouped inline-only leaf to poison")
		}
		return pOpts, vlogFileID
	}

	t.Run("poisoned_inline_payload_never_read", func(t *testing.T) {
		pDir := t.TempDir()
		pOpts, vlogFileID := buildPoisoned(pDir)
		pFlagged, err := Open(pOpts)
		if err != nil {
			t.Fatalf("reopen poisoned flagged: %v", err)
		}
		defer closeNoErr(t, pFlagged)
		if err := pFlagged.RefreshValueLogSet(); err != nil {
			t.Fatalf("RefreshValueLogSet flagged: %v", err)
		}
		ps := pFlagged.AcquireSnapshot()
		pRes, err := pFlagged.maintenanceReachabilityScan(context.Background(), ps, maintenanceReachabilityScanOptions{
			Collectors: maintenanceReachabilityLeafGenerationTotals |
				maintenanceReachabilityValueLogRefCounts |
				maintenanceReachabilityValueLogLiveBytes,
		})
		closeNoErr(t, ps)
		if err != nil {
			t.Fatalf("flagged maintenanceReachabilityScan must not read poisoned inline-only leaves: %v", err)
		}
		if pRes.valueLogRefCounts[vlogFileID] != 1 {
			t.Fatalf("flagged refCount=%d want 1", pRes.valueLogRefCounts[vlogFileID])
		}
		if _, err := pFlagged.ValueLogRewriteChunkPlan(context.Background(), ValueLogRewriteOnlineOptions{SourceFileIDs: []uint32{vlogFileID}}, 64<<10); err != nil {
			t.Fatalf("flagged ValueLogRewriteChunkPlan must not read poisoned inline-only leaves: %v", err)
		}
		// Directly exercise the exact tree.Iterator options used by
		// valueLogRewriteOnlineOnceWithOwner (bypassing the unrelated EOF RID
		// scan in ValueLogRewriteOnline, which scans raw physical segments).
		ps = pFlagged.AcquireSnapshot()
		it := tree.New(ps.idx.pager, &ps.reader, ps.state.RootPageID).
			IteratorWithOptions(nil, nil, tree.IteratorOptions{
				Mode:                           tree.IteratorModePointerProjection,
				SkipKnownInlineOnlyOuterLeaves: true,
			})
		var ptrKeys int
		for ; it.Valid(); it.Next() {
			_, ptr, flags := it.UnsafeEntry()
			if flags&node.FlagPointer != 0 && page.IsValueLogFileID(ptr.FileID) {
				ptrKeys++
			}
		}
		itErr := it.Error()
		_ = it.Close()
		closeNoErr(t, ps)
		if itErr != nil {
			t.Fatalf("flagged SkipKnownInlineOnlyOuterLeaves iterator must not read poisoned inline-only leaves: %v", itErr)
		}
		if ptrKeys != 1 {
			t.Fatalf("flagged SkipKnownInlineOnlyOuterLeaves iterator saw %d pointer keys, want 1", ptrKeys)
		}

		pLegacyDir := t.TempDir()
		pLegacyOpts, _ := buildPoisoned(pLegacyDir)
		pLegacy, err := Open(pLegacyOpts)
		if err != nil {
			t.Fatalf("reopen poisoned legacy: %v", err)
		}
		defer closeNoErr(t, pLegacy)
		if err := pLegacy.RefreshValueLogSet(); err != nil {
			t.Fatalf("RefreshValueLogSet legacy: %v", err)
		}
		stripKnownNoValuePtrsFromTree(t, pLegacy)
		pls := pLegacy.AcquireSnapshot()
		_, legacyErr := pLegacy.maintenanceReachabilityScan(context.Background(), pls, maintenanceReachabilityScanOptions{
			Collectors: maintenanceReachabilityLeafGenerationTotals |
				maintenanceReachabilityValueLogRefCounts |
				maintenanceReachabilityValueLogLiveBytes,
		})
		closeNoErr(t, pls)
		if legacyErr == nil {
			t.Fatal("expected legacy 0-flag maintenanceReachabilityScan to read poisoned inline-only leaf and fail")
		}
	})
}

func TestKnownNoValuePtrs_CacheKeyAndPackLiveByteContributionMaskFlag(t *testing.T) {
	cache := newLeafPageReadCache(16)
	leafBuf := make([]byte, page.PageSize)
	b := node.NewBuilderWithOptions(leafBuf, page.PageTypeLeaf, node.BuilderOptions{LeafColumnar: true, LeafPrefixCompression: true})
	b.SetPageID(1)
	if err := b.AddLeafEntry([]byte("k"), []byte("v"), node.FlagInline, page.ValuePtr{}); err != nil {
		t.Fatalf("AddLeafEntry: %v", err)
	}
	b.Finish()

	unflagged := page.LeafLogPtr{
		FileID:           3,
		Offset:           4096,
		RecordLengthHint: page.ValuePtrMarkGrouped(1024, 5),
		SubIndex:         5,
	}
	flagged := unflagged.WithKnownNoValuePtrs(true)
	cache.store(flagged, leafBuf)

	got, _, hit := cache.getTo(unflagged, nil)
	if !hit || !bytes.Equal(got, leafBuf) {
		t.Fatalf("cache lookup via unflagged LeafLogPtrFromValuePtr missed entry stored with KnownNoValuePtrs flag (hit=%t)", hit)
	}
	// And vice versa.
	cache2 := newLeafPageReadCache(16)
	cache2.store(unflagged, leafBuf)
	got2, _, hit2 := cache2.getTo(flagged, nil)
	if !hit2 || !bytes.Equal(got2, leafBuf) {
		t.Fatalf("cache lookup via flagged ptr missed entry stored without flag (hit=%t)", hit2)
	}
}

func TestKnownNoValuePtrs_PendingOuterLeafSortOrderPreservesFlagAndGroupedSubIndex(t *testing.T) {
	items := []pendingOuterLeaf{
		makePendingOuterLeaf(1, page.LeafLogPtr{FileID: 1, Offset: 100, RecordLengthHint: 1024, SubIndex: 3}, 0),
		makePendingOuterLeaf(1, page.LeafLogPtr{FileID: 1, Offset: 100, RecordLengthHint: 1024, SubIndex: 0}.WithKnownNoValuePtrs(true), 0),
		makePendingOuterLeaf(1, page.LeafLogPtr{FileID: 1, Offset: 100, RecordLengthHint: 1024, SubIndex: 2}.WithKnownNoValuePtrs(true), 0),
		makePendingOuterLeaf(1, page.LeafLogPtr{FileID: 1, Offset: 100, RecordLengthHint: 1024, SubIndex: 1}, 0),
	}
	slices.SortFunc(items, func(a, b pendingOuterLeaf) int {
		if a.fileID != b.fileID {
			return cmp.Compare(a.fileID, b.fileID)
		}
		if a.offset != b.offset {
			return cmp.Compare(a.offset, b.offset)
		}
		if a.groupedSubIndex() != b.groupedSubIndex() {
			return cmp.Compare(a.groupedSubIndex(), b.groupedSubIndex())
		}
		return cmp.Compare(a.pageID, b.pageID)
	})
	wantSub := []uint8{0, 1, 2, 3}
	wantFlag := []bool{true, false, true, false}
	for i, item := range items {
		if got := item.groupedSubIndex(); got != wantSub[i] {
			t.Fatalf("items[%d].groupedSubIndex()=%d want %d", i, got, wantSub[i])
		}
		if got := item.ptr().HasKnownNoValuePtrs(); got != wantFlag[i] {
			t.Fatalf("items[%d].HasKnownNoValuePtrs()=%t want %t", i, got, wantFlag[i])
		}
	}
}

func BenchmarkMaintenanceReachability_MixedInlineAndPointerOuterLeaves(b *testing.B) {
	dir := b.TempDir()
	fx := buildMixedInlineAndPointerDB(b, dir, 400, true, true)
	collectors := maintenanceReachabilityLeafGenerationTotals |
		maintenanceReachabilityValueLogRefCounts |
		maintenanceReachabilityValueLogLiveBytes

	opts := fx.opts
	opts.Dir = dir
	opts.LeafPageReadCacheEntries = -1
	d, err := Open(opts)
	if err != nil {
		b.Fatalf("Open: %v", err)
	}
	defer mustCloseTB(b, d)
	if err := d.RefreshValueLogSet(); err != nil {
		b.Fatalf("RefreshValueLogSet: %v", err)
	}
	snap := d.AcquireSnapshot()
	if snap == nil {
		b.Fatal("AcquireSnapshot returned nil")
	}
	defer mustCloseTB(b, snap)

	b.Run("known_no_vptr_flag", func(b *testing.B) {
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			res, err := d.maintenanceReachabilityScan(context.Background(), snap, maintenanceReachabilityScanOptions{Collectors: collectors})
			if err != nil {
				b.Fatalf("maintenanceReachabilityScan: %v", err)
			}
			if res.valueLogRefCounts[fx.vlogFileID] != uint64(fx.totalPtrs) {
				b.Fatalf("refCount=%d want %d", res.valueLogRefCounts[fx.vlogFileID], fx.totalPtrs)
			}
		}
	})

	_ = stripKnownNoValuePtrsFromTree(b, d)
	b.Run("legacy_zero_flag", func(b *testing.B) {
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			res, err := d.maintenanceReachabilityScan(context.Background(), snap, maintenanceReachabilityScanOptions{Collectors: collectors})
			if err != nil {
				b.Fatalf("maintenanceReachabilityScan: %v", err)
			}
			if res.valueLogRefCounts[fx.vlogFileID] != uint64(fx.totalPtrs) {
				b.Fatalf("refCount=%d want %d", res.valueLogRefCounts[fx.vlogFileID], fx.totalPtrs)
			}
		}
	})
}
