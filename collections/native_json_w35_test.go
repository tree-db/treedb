package collections

import (
	"bytes"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"testing"

	treedb "treedb.dev"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/commitlog"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/node"
)

func TestW35_CombinedNativeMutsFastCacheAndBounds(t *testing.T) {
	if combinedNativeMutsPoolMaxCap != 20480 {
		t.Fatalf("combinedNativeMutsPoolMaxCap = %d, want 20480", combinedNativeMutsPoolMaxCap)
	}
	t.Cleanup(func() {
		combinedNativeMutsFastCache.Store(nil)
	})

	// Clear any prior cached buffer so the test controls the fast slot state.
	combinedNativeMutsFastCache.Store(nil)

	// 1. n == 0 round-trip stays pooled and safe.
	buf0, muts0 := acquireCombinedNativeMuts(0)
	if buf0 == nil || len(muts0) != 0 {
		t.Fatalf("acquireCombinedNativeMuts(0) = (%v, len=%d), want non-nil buf and len 0", buf0, len(muts0))
	}
	releaseCombinedNativeMuts(buf0, muts0)

	// 2. Max capacity (20480) zeroes elements on release and survives GC.
	const maxN = combinedNativeMutsPoolMaxCap
	buf, muts := acquireCombinedNativeMuts(maxN)
	if buf == nil || len(muts) != maxN || cap(muts) < maxN {
		t.Fatalf("acquireCombinedNativeMuts(%d) = (%v, len=%d, cap=%d)", maxN, buf, len(muts), cap(muts))
	}
	sentinelKey := []byte("k-sentinel")
	sentinelVal := []byte("v-sentinel")
	for i := range muts {
		muts[i] = memtable.COWMutation{Key: sentinelKey, Value: sentinelVal, Flags: node.FlagInline}
	}
	firstPtr := &muts[0]
	releaseCombinedNativeMuts(buf, muts)

	// Backing slice must be zeroed before reuse so no references leak.
	raw := buf.muts[:maxN]
	for i := range raw {
		if raw[i].Key != nil || raw[i].Value != nil || raw[i].Flags != 0 {
			t.Fatalf("released mutation slot %d not zeroed: %+v", i, raw[i])
		}
	}

	runtime.GC()
	runtime.GC()

	reusedBuf, reusedMuts := acquireCombinedNativeMuts(maxN)
	if reusedBuf != buf {
		t.Fatalf("expected GC-surviving fast cache hit %p, got %p", buf, reusedBuf)
	}
	if len(reusedMuts) != maxN || &reusedMuts[0] != firstPtr {
		t.Fatalf("expected reused backing array %p len=%d, got %p len=%d", firstPtr, maxN, &reusedMuts[0], len(reusedMuts))
	}
	releaseCombinedNativeMuts(reusedBuf, reusedMuts)

	// 3. Oversized request (> 20480) bypasses pool and release is a safe no-op.
	overBuf, overMuts := acquireCombinedNativeMuts(maxN + 1)
	if overBuf != nil || len(overMuts) != maxN+1 {
		t.Fatalf("acquireCombinedNativeMuts(%d) = (%v, len=%d), want (nil, %d)", maxN+1, overBuf, len(overMuts), maxN+1)
	}
	releaseCombinedNativeMuts(overBuf, overMuts)

	// 4. Oversized buffer passed to release is dropped rather than retained.
	huge := &combinedNativeMutsBuf{muts: make([]memtable.COWMutation, maxN+1)}
	combinedNativeMutsFastCache.Store(nil)
	releaseCombinedNativeMuts(huge, huge.muts)
	if got := combinedNativeMutsFastCache.Load(); got != nil {
		t.Fatalf("expected oversized buffer to be dropped, got %p", got)
	}

	// 5. Concurrent acquire/release stress under -race.
	var wg sync.WaitGroup
	sizes := []int{0, 16, 64, 1024, maxN, maxN + 1}
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; i < 32; i++ {
				n := sizes[(worker+i)%len(sizes)]
				b, m := acquireCombinedNativeMuts(n)
				if len(m) != n {
					t.Errorf("worker %d iter %d: len=%d want %d", worker, i, len(m), n)
					return
				}
				if n > 0 {
					m[0] = memtable.COWMutation{Key: sentinelKey, Flags: node.FlagInline}
					m[n-1] = memtable.COWMutation{Value: sentinelVal, Flags: node.FlagInline}
				}
				releaseCombinedNativeMuts(b, m)
			}
		}(g)
	}
	wg.Wait()
}

func TestW35_StageWaveRebasedIntentScratchPoolAndImmutability(t *testing.T) {
	dir := t.TempDir()
	rawDB, err := backenddb.Open(backenddb.Options{
		Dir:        dir,
		CommandWAL: true,
		Durability: backenddb.DurabilityDurable,
	})
	if err != nil {
		t.Fatalf("open raw db: %v", err)
	}
	defer func() {
		if cErr := rawDB.Close(); cErr != nil {
			t.Errorf("close raw db: %v", cErr)
		}
	}()

	makeGroup := func(counts []int, incBase uint64) (*nativeJSONLogicalGroup, [][]commitlog.CollectionDocument) {
		bindings := make([]nativeJSONTxnBinding, len(counts))
		origMembers := make([]commitlog.CompositeMutationMember, len(counts))
		rebaseBindings := make([]nativeWaveRebaseBindingMeta, len(counts))
		var entries []nativeWaveRebaseEntry
		origDocs := make([][]commitlog.CollectionDocument, len(counts))
		for bi, n := range counts {
			inc := incBase + uint64(bi)
			name := fmt.Sprintf("w35_col_%d", bi)
			muts := make([]memtable.COWMutation, n)
			docs := make([]commitlog.CollectionDocument, n)
			for j := 0; j < n; j++ {
				k := []byte(fmt.Sprintf("k-%02d-%04d", bi, j))
				v := []byte(fmt.Sprintf(`{"c":%d,"i":%d,"v":"orig-%d"}`, bi, j, j))
				muts[j] = memtable.COWMutation{Key: k, Value: v, Flags: node.FlagInline}
				docs[j] = commitlog.CollectionDocument{ID: k, Document: v}
				entries = append(entries, nativeWaveRebaseEntry{incarnation: inc, key: k, stagedDoc: v})
			}
			bindings[bi].name = name
			bindings[bi].incarnation = inc
			bindings[bi].probe.meta = CollectionMeta{Name: name, Options: CollectionOptions{DocumentFormat: DocumentFormatJSON}}
			bindings[bi].plan = &nativeJSONLogicalInsert{mutations: muts}
			origDocs[bi] = docs
			mp, encErr := commitlog.EncodeCollectionUpdateBatchByIDPayload(name, docs)
			if encErr != nil {
				t.Fatalf("encode orig member %d: %v", bi, encErr)
			}
			origMembers[bi] = commitlog.CompositeMutationMember{
				Kind:          commitlog.CommandKindCollectionUpdateBatchByID,
				Incarnation:   inc,
				PayloadFormat: commitlog.PayloadFormatCollectionUpdateBatchByIDV1,
				Payload:       mp,
			}
			rebaseBindings[bi] = nativeWaveRebaseBindingMeta{hasRebase: true}
		}
		grp := &nativeJSONLogicalGroup{
			bindings: bindings,
			count:    len(counts),
			custody:  new(nativeMutationCustody),
			rebase: &nativeJSONWaveRebasePlan{
				entries:     entries,
				bindings:    rebaseBindings,
				origMembers: origMembers,
			},
		}
		return grp, origDocs
	}

	makeRebasedDocs := func(grp *nativeJSONLogicalGroup, tag string, counts []int) ([]backenddb.NativeWaveRebasedDoc, [][]commitlog.CollectionDocument) {
		var rebased []backenddb.NativeWaveRebasedDoc
		want := make([][]commitlog.CollectionDocument, grp.count)
		for bi := 0; bi < grp.count; bi++ {
			g := &grp.bindings[bi]
			want[bi] = make([]commitlog.CollectionDocument, len(g.plan.mutations))
			for j, mut := range g.plan.mutations {
				doc := mut.Value
				if j < counts[bi] {
					doc = []byte(fmt.Sprintf(`{"c":%d,"i":%d,"tag":%q}`, bi, j, tag))
					rebased = append(rebased, backenddb.NativeWaveRebasedDoc{
						Incarnation: g.incarnation,
						Key:         mut.Key,
						Doc:         doc,
					})
				}
				want[bi][j] = commitlog.CollectionDocument{ID: mut.Key, Document: doc}
			}
		}
		return rebased, want
	}

	poisonPooledScratch := func() {
		sc := waveRebaseIntentScratchPool.Get().(*waveRebaseIntentScratch)
		for i := range sc.memberBufs {
			b := sc.memberBufs[i]
			if cap(b) > 0 {
				full := b[:cap(b)]
				for k := range full {
					full[k] = 0xAA
				}
			}
		}
		waveRebaseIntentScratchPool.Put(sc)
	}

	// 1. Single-binding: repeated calls across <=8 and >8 rebased docs + error restore.
	singleGrp, singleOrig := makeGroup([]int{16}, 10)
	singleOrigPayload, err := commitlog.EncodeCollectionUpdateBatchByIDPayload(singleGrp.bindings[0].name, singleOrig[0])
	if err != nil {
		t.Fatalf("encode single orig: %v", err)
	}
	intentS1, err := rawDB.NewTrustedCommandWALIntent(
		commitlog.CommandKindCollectionUpdateBatchByID,
		commitlog.CommandScopeCollection,
		commitlog.PayloadFormatCollectionUpdateBatchByIDV1,
		singleOrigPayload,
	)
	if err != nil {
		t.Fatalf("new single intent1: %v", err)
	}
	defer intentS1.Release()
	rebS1, wantS1 := makeRebasedDocs(singleGrp, "single-first", []int{16})
	backupS1, changed, err := singleGrp.StageWaveRebasedIntent(intentS1, rebS1)
	if err != nil || !changed {
		t.Fatalf("single StageWaveRebasedIntent #1: changed=%v err=%v", changed, err)
	}
	poisonPooledScratch()

	// Empty replacement doc rejects cleanly without corrupting pool state.
	intentSErr, err := rawDB.NewTrustedCommandWALIntent(
		commitlog.CommandKindCollectionUpdateBatchByID,
		commitlog.CommandScopeCollection,
		commitlog.PayloadFormatCollectionUpdateBatchByIDV1,
		singleOrigPayload,
	)
	if err != nil {
		t.Fatalf("new single err intent: %v", err)
	}
	defer intentSErr.Release()
	if _, _, err := singleGrp.StageWaveRebasedIntent(intentSErr, []backenddb.NativeWaveRebasedDoc{
		{Incarnation: singleGrp.bindings[0].incarnation, Key: singleOrig[0][0].ID, Doc: nil},
	}); err != backenddb.ErrCommandWALRejected {
		t.Fatalf("expected ErrCommandWALRejected on empty doc, got %v", err)
	}

	// Second call reuses scratch with <=8 docs; intentS1 payload must stay intact.
	intentS2, err := rawDB.NewTrustedCommandWALIntent(
		commitlog.CommandKindCollectionUpdateBatchByID,
		commitlog.CommandScopeCollection,
		commitlog.PayloadFormatCollectionUpdateBatchByIDV1,
		singleOrigPayload,
	)
	if err != nil {
		t.Fatalf("new single intent2: %v", err)
	}
	defer intentS2.Release()
	rebS2, wantS2 := makeRebasedDocs(singleGrp, "single-second", []int{4})
	if _, changed, err := singleGrp.StageWaveRebasedIntent(intentS2, rebS2); err != nil || !changed {
		t.Fatalf("single StageWaveRebasedIntent #2: changed=%v err=%v", changed, err)
	}
	_ = backupS1

	// 2. Multi-binding: binding 0 has 16 docs, binding 1 has 3 docs (exercises maxDocsLen clear).
	multiGrp, _ := makeGroup([]int{16, 3}, 20)
	multiOrigPayload, err := commitlog.EncodeCompositeMutationPayloadTrustedTo(nil, multiGrp.rebase.origMembers)
	if err != nil {
		t.Fatalf("encode multi orig: %v", err)
	}
	intentM1, err := rawDB.NewTrustedCommandWALIntent(
		commitlog.CommandKindCompositeMutation,
		commitlog.CommandScopeSystem,
		commitlog.PayloadFormatCompositeMutationV1,
		multiOrigPayload,
	)
	if err != nil {
		t.Fatalf("new multi intent1: %v", err)
	}
	defer intentM1.Release()
	rebM1, wantM1 := makeRebasedDocs(multiGrp, "multi-first", []int{16, 3})
	if _, changed, err := multiGrp.StageWaveRebasedIntent(intentM1, rebM1); err != nil || !changed {
		t.Fatalf("multi StageWaveRebasedIntent #1: changed=%v err=%v", changed, err)
	}
	// Poison pooled memberBufs before running a second call to prove zero aliasing.
	poisonPooledScratch()

	// Second multi-binding call updates ONLY binding 1 (binding 0 keeps origMembers[0]).
	intentM2, err := rawDB.NewTrustedCommandWALIntent(
		commitlog.CommandKindCompositeMutation,
		commitlog.CommandScopeSystem,
		commitlog.PayloadFormatCompositeMutationV1,
		multiOrigPayload,
	)
	if err != nil {
		t.Fatalf("new multi intent2: %v", err)
	}
	defer intentM2.Release()
	rebM2, wantM2 := makeRebasedDocs(multiGrp, "multi-second-only-b1", []int{0, 3})
	if _, changed, err := multiGrp.StageWaveRebasedIntent(intentM2, rebM2); err != nil || !changed {
		t.Fatalf("multi StageWaveRebasedIntent #2: changed=%v err=%v", changed, err)
	}
	poisonPooledScratch()

	// Oversized rebasedDocs (>4096) triggers map drop path cleanly.
	intentBig, err := rawDB.NewTrustedCommandWALIntent(
		commitlog.CommandKindCompositeMutation,
		commitlog.CommandScopeSystem,
		commitlog.PayloadFormatCompositeMutationV1,
		multiOrigPayload,
	)
	if err != nil {
		t.Fatalf("new multi big intent: %v", err)
	}
	defer intentBig.Release()
	bigRebased := make([]backenddb.NativeWaveRebasedDoc, 4097)
	bigRebased[0] = backenddb.NativeWaveRebasedDoc{
		Incarnation: multiGrp.bindings[1].incarnation,
		Key:         multiGrp.bindings[1].plan.mutations[0].Key,
		Doc:         []byte(`{"c":1,"i":0,"tag":"big-drop"}`),
	}
	for i := 1; i < len(bigRebased); i++ {
		bigRebased[i] = backenddb.NativeWaveRebasedDoc{
			Incarnation: multiGrp.bindings[1].incarnation,
			Key:         []byte(fmt.Sprintf("extra-%05d", i)),
			Doc:         []byte(`{"extra":true}`),
		}
	}
	if _, changed, err := multiGrp.StageWaveRebasedIntent(intentBig, bigRebased); err != nil || !changed {
		t.Fatalf("multi StageWaveRebasedIntent(big): changed=%v err=%v", changed, err)
	}

	// Parallel StageWaveRebasedIntent calls under -race verify pool isolation.
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			localIntent, iErr := rawDB.NewTrustedCommandWALIntent(
				commitlog.CommandKindCompositeMutation,
				commitlog.CommandScopeSystem,
				commitlog.PayloadFormatCompositeMutationV1,
				multiOrigPayload,
			)
			if iErr != nil {
				t.Errorf("worker %d new intent: %v", worker, iErr)
				return
			}
			defer localIntent.Release()
			reb, _ := makeRebasedDocs(multiGrp, fmt.Sprintf("par-%d", worker), []int{12, 2})
			for iter := 0; iter < 8; iter++ {
				bk, ch, sErr := multiGrp.StageWaveRebasedIntent(localIntent, reb)
				if sErr != nil || !ch {
					t.Errorf("worker %d iter %d: changed=%v err=%v", worker, iter, ch, sErr)
					return
				}
				localIntent.RestoreTrustedPayload(bk)
			}
		}(g)
	}
	wg.Wait()

	// Append intents to WAL AFTER pool reuse and poisoning, then decode and verify.
	for _, tc := range []struct {
		label  string
		intent *backenddb.CommandWALIntent
	}{
		{"S1", intentS1},
		{"S2", intentS2},
		{"M1", intentM1},
		{"M2", intentM2},
	} {
		if _, err := rawDB.AppendCommandWALIntent(tc.intent, true); err != nil {
			t.Fatalf("AppendCommandWALIntent(%s): %v", tc.label, err)
		}
	}

	frames := readAllCommandWALFrames(t, backenddb.WALDirPath(dir))
	if len(frames) != 4 {
		t.Fatalf("read %d WAL frames, want 4", len(frames))
	}

	assertBatchDocs := func(label string, payload []byte, wantName string, want []commitlog.CollectionDocument) {
		t.Helper()
		decoded, dErr := commitlog.DecodeCollectionUpdateBatchByIDPayload(payload)
		if dErr != nil {
			t.Fatalf("%s decode batch: %v", label, dErr)
		}
		if decoded.Collection != wantName || len(decoded.Documents) != len(want) {
			t.Fatalf("%s header=(%s,%d) want (%s,%d)", label, decoded.Collection, len(decoded.Documents), wantName, len(want))
		}
		for i := range want {
			if !bytes.Equal(decoded.Documents[i].ID, want[i].ID) || !bytes.Equal(decoded.Documents[i].Document, want[i].Document) {
				t.Fatalf("%s doc[%d]=(%s,%s) want (%s,%s)", label, i, decoded.Documents[i].ID, decoded.Documents[i].Document, want[i].ID, want[i].Document)
			}
		}
	}

	assertBatchDocs("S1", frames[0].Payload, singleGrp.bindings[0].name, wantS1[0])
	assertBatchDocs("S2", frames[1].Payload, singleGrp.bindings[0].name, wantS2[0])

	for _, tc := range []struct {
		label string
		frame commitlog.CommandEnvelope
		want  [][]commitlog.CollectionDocument
	}{
		{"M1", frames[2], wantM1},
		{"M2", frames[3], wantM2},
	} {
		members, dErr := commitlog.DecodeCompositeMutationPayloadView(tc.frame.Payload)
		if dErr != nil {
			t.Fatalf("%s decode composite: %v", tc.label, dErr)
		}
		if len(members) != len(tc.want) {
			t.Fatalf("%s members=%d want %d", tc.label, len(members), len(tc.want))
		}
		for bi := range tc.want {
			assertBatchDocs(fmt.Sprintf("%s[%d]", tc.label, bi), members[bi].Payload, multiGrp.bindings[bi].name, tc.want[bi])
		}
	}
}

func TestW35_ReplaceExistingPrimaryBatchNoResultSkipWALCompress(t *testing.T) {
	// 1. Nil receiver returns ErrClosed without panicking.
	var nilTxn *NativeJSONTxn
	if err := nilTxn.replaceExistingPrimaryBatchNoResultSkipWALCompress("c", nil, nil); err != backenddb.ErrClosed {
		t.Fatalf("nil receiver err=%v, want ErrClosed", err)
	}

	dir := t.TempDir()
	pubDB, err := treedb.Open(treedb.OptionsForSemantic(treedb.ProfileCommandWALDurable, dir))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	closed := false
	defer func() {
		if !closed {
			_ = pubDB.Close()
		}
	}()
	db, err := pubDB.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := NewCollectionManager(db)
	defer func() {
		if !closed {
			_ = mgr.Close()
		}
	}()

	const colName = "w35_rep"
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    colName,
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}

	// Build 16 compressible docs whose raw payload exceeds 16 KiB so ZSTD policy
	// compresses regular durable updates.
	const n = 16
	padding := strings.Repeat("compressible-wave-payload-", 48)
	ids := make([][]byte, n)
	initDocs := make([][]byte, n)
	compDocs := make([][]byte, n)
	rawDocs := make([][]byte, n)
	wantRawBatch := make([]commitlog.CollectionDocument, n)
	for i := 0; i < n; i++ {
		ids[i] = w31EncodeInt64Key(int64(i + 1))
		initDocs[i] = []byte(fmt.Sprintf(`{"id":%d,"tag":"init","pad":"%s"}`, i+1, padding))
		compDocs[i] = []byte(fmt.Sprintf(`{"id":%d,"tag":"compressed","pad":"%s"}`, i+1, padding))
		rawDocs[i] = []byte(fmt.Sprintf(`{"id":%d,"tag":"raw-skip","pad":"%s"}`, i+1, padding))
		wantRawBatch[i] = commitlog.CollectionDocument{ID: ids[i], Document: rawDocs[i]}
	}
	if err := w31InsertBatch(t, mgr, colName, ids, initDocs); err != nil {
		t.Fatalf("seed insert: %v", err)
	}

	// 2. Closed txn returns ErrClosed.
	closedTx, err := mgr.nativeJSON.Begin(colName)
	if err != nil {
		t.Fatalf("Begin(closed): %v", err)
	}
	if err := closedTx.Close(); err != nil {
		t.Fatalf("Close(closed): %v", err)
	}
	if err := closedTx.replaceExistingPrimaryBatchNoResultSkipWALCompress(colName, ids, rawDocs); err != backenddb.ErrClosed {
		t.Fatalf("closed txn err=%v, want ErrClosed", err)
	}

	// 3. Regular replaceExistingPrimaryBatchNoResult stays compressed.
	wantCompRaw, err := commitlog.EncodeCollectionUpdateBatchByIDPayload(colName, func() []commitlog.CollectionDocument {
		out := make([]commitlog.CollectionDocument, n)
		for i := 0; i < n; i++ {
			out[i] = commitlog.CollectionDocument{ID: ids[i], Document: compDocs[i]}
		}
		return out
	}())
	if err != nil {
		t.Fatalf("encode comp raw: %v", err)
	}
	if len(wantCompRaw) < 16<<10 {
		t.Fatalf("expected compressible payload >= 16384 bytes, got %d", len(wantCompRaw))
	}
	txComp, err := mgr.nativeJSON.Begin(colName)
	if err != nil {
		t.Fatalf("Begin(comp): %v", err)
	}
	if err := txComp.replaceExistingPrimaryBatchNoResult(colName, ids, compDocs); err != nil {
		_ = txComp.Close()
		t.Fatalf("replaceExistingPrimaryBatchNoResult: %v", err)
	}
	if len(txComp.members) != 1 {
		_ = txComp.Close()
		t.Fatalf("comp members=%d, want 1", len(txComp.members))
	}
	compPayload := txComp.members[0].Payload
	if bytes.Equal(compPayload, wantCompRaw) {
		_ = txComp.Close()
		t.Fatalf("expected replaceExistingPrimaryBatchNoResult to compress payload (len=%d)", len(compPayload))
	}
	if len(compPayload) >= len(wantCompRaw) {
		_ = txComp.Close()
		t.Fatalf("expected compressed len %d < raw len %d", len(compPayload), len(wantCompRaw))
	}
	if _, err := commitlog.DecodeCollectionUpdateBatchByIDPayload(compPayload); err != nil {
		_ = txComp.Close()
		t.Fatalf("decode compressed payload: %v", err)
	}
	if err := txComp.Commit(); err != nil {
		_ = txComp.Close()
		t.Fatalf("Commit(comp): %v", err)
	}
	_ = txComp.Close()

	// 4. SkipWALCompress emits raw uncompressed CollectionUpdateBatchByIDV1
	// payload, computes payload CRC when pooled & >=4KiB, and replays cleanly.
	wantRawPayload, err := commitlog.EncodeCollectionUpdateBatchByIDPayload(colName, wantRawBatch)
	if err != nil {
		t.Fatalf("encode raw payload: %v", err)
	}
	txRaw, err := mgr.nativeJSON.Begin(colName)
	if err != nil {
		t.Fatalf("Begin(raw): %v", err)
	}
	if err := txRaw.replaceExistingPrimaryBatchNoResultSkipWALCompress(colName, ids, rawDocs); err != nil {
		_ = txRaw.Close()
		t.Fatalf("replaceExistingPrimaryBatchNoResultSkipWALCompress: %v", err)
	}
	if len(txRaw.members) != 1 {
		_ = txRaw.Close()
		t.Fatalf("raw members=%d, want 1", len(txRaw.members))
	}
	gotRawPayload := txRaw.members[0].Payload
	if !bytes.Equal(gotRawPayload, wantRawPayload) {
		_ = txRaw.Close()
		t.Fatalf("SkipWALCompress payload mismatch: got %d bytes, want exact raw %d bytes", len(gotRawPayload), len(wantRawPayload))
	}
	if txRaw.pooled && len(gotRawPayload) >= 4096 {
		wantCRC := commitlog.ChecksumCommandPayload(wantRawPayload)
		if !txRaw.hasPrecomputedPayloadCRC || txRaw.precomputedPayloadCRC != wantCRC {
			_ = txRaw.Close()
			t.Fatalf("precomputedPayloadCRC=(%v,%#x), want (true,%#x)", txRaw.hasPrecomputedPayloadCRC, txRaw.precomputedPayloadCRC, wantCRC)
		}
	}
	if err := txRaw.Commit(); err != nil {
		_ = txRaw.Close()
		t.Fatalf("Commit(raw): %v", err)
	}
	_ = txRaw.Close()

	// Snapshot DB directory before Close so reopen replays the raw WAL frame.
	crashDir := t.TempDir()
	w28CopyDirSkipLock(t, dir, crashDir)

	if err := mgr.Close(); err != nil {
		t.Fatalf("mgr.Close: %v", err)
	}
	if err := pubDB.Close(); err != nil {
		t.Fatalf("pubDB.Close: %v", err)
	}
	closed = true

	reopenCheck := func(label, path string) {
		t.Helper()
		rdb, rErr := treedb.Open(treedb.OptionsForSemantic(treedb.ProfileCommandWALDurable, path))
		if rErr != nil {
			t.Fatalf("%s reopen: %v", label, rErr)
		}
		defer func() {
			if cErr := rdb.Close(); cErr != nil {
				t.Errorf("%s close db: %v", label, cErr)
			}
		}()
		backend, bErr := rdb.NativeSemanticBackend()
		if bErr != nil {
			t.Fatalf("%s backend: %v", label, bErr)
		}
		rmgr := NewCollectionManager(backend)
		defer func() {
			if cErr := rmgr.Close(); cErr != nil {
				t.Errorf("%s close mgr: %v", label, cErr)
			}
		}()
		col, oErr := rmgr.OpenCollection(colName)
		if oErr != nil {
			t.Fatalf("%s open col: %v", label, oErr)
		}
		for i := 0; i < n; i++ {
			got, gErr := col.Get(ids[i])
			if gErr != nil || !bytes.Equal(got, rawDocs[i]) {
				t.Fatalf("%s Get(%d): err=%v got=%s want=%s", label, i+1, gErr, got, rawDocs[i])
			}
		}
	}

	reopenCheck("crash_replay", crashDir)
	reopenCheck("clean_reopen", dir)
}
