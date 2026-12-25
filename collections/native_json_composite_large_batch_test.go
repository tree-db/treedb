package collections

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"testing"

	"treedb.dev"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/commitlog"
	"treedb.dev/internal/compresspolicy"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/workstats"
)

func openLargeCompositeDurableDB(t testing.TB, dir string) (*treedb.DB, *CollectionManager) {
	t.Helper()
	opts := treedb.OptionsForSemantic(treedb.ProfileCommandWALDurable, dir)
	opts.DisableBackgroundPrune = true
	db, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	handle, err := db.NativeSemanticBackend()
	if err != nil {
		_ = db.Close()
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := NewCollectionManager(handle)
	return db, mgr
}

func makeTemplateV1AccountDoc(enc *TemplateV1Encoder, id int, balance int64) ([]byte, error) {
	return enc.EncodeDocument(
		[]string{"account_id", "owner", "region", "currency", "status", "balance"},
		[]any{
			fmt.Sprintf("acct-%05d", id),
			fmt.Sprintf("owner-profile-%05d", id),
			fmt.Sprintf("us-region-%02d", id%4),
			"USD",
			"active",
			balance,
		},
	)
}

func makeTemplateV1TransferDoc(enc *TemplateV1Encoder, id int, fromAcct, toAcct int, amount int64) ([]byte, error) {
	return enc.EncodeDocument(
		[]string{"transfer_id", "from_acct", "to_acct", "amount", "currency", "status", "memo", "audit_ref"},
		[]any{
			fmt.Sprintf("xfer-%06d", id),
			fmt.Sprintf("acct-%05d", fromAcct),
			fmt.Sprintf("acct-%05d", toAcct),
			amount,
			"USD",
			"settled",
			fmt.Sprintf("ledger-batch-settlement-entry-channel=ach-clearing-window=daily-batch-%04d", id%64),
			fmt.Sprintf("audit:org=acme-financial:ledger=core-checking:region=us-east-1:ver=v2:shard=%02d", id%16),
		},
	)
}

func createAccountsAndTransfersCollections(t testing.TB, mgr *CollectionManager) (*Collection, *Collection) {
	t.Helper()
	accountsMeta := CollectionMeta{
		Name: "accounts",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatTemplateV1,
		},
		Indexes: []IndexDefinition{
			{Name: "account_id", Field: "account_id", ValueType: IndexValueString, Unique: true},
		},
	}
	transfersMeta := CollectionMeta{
		Name: "transfers",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatTemplateV1,
		},
		Indexes: []IndexDefinition{
			{Name: "from_acct", Field: "from_acct", ValueType: IndexValueString},
		},
	}
	if _, err := mgr.CreateCollection(&accountsMeta); err != nil {
		t.Fatalf("CreateCollection(accounts): %v", err)
	}
	if _, err := mgr.CreateCollection(&transfersMeta); err != nil {
		t.Fatalf("CreateCollection(transfers): %v", err)
	}
	accounts, err := mgr.OpenCollection("accounts")
	if err != nil {
		t.Fatalf("OpenCollection(accounts): %v", err)
	}
	transfers, err := mgr.OpenCollection("transfers")
	if err != nil {
		t.Fatalf("OpenCollection(transfers): %v", err)
	}
	return accounts, transfers
}

func readAllCommandWALFrames(t testing.TB, walDir string) []commitlog.CommandEnvelope {
	t.Helper()
	entries, err := os.ReadDir(walDir)
	if err != nil {
		t.Fatalf("ReadDir(%q): %v", walDir, err)
	}
	var segs []string
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		if commitlog.IsCommandSegmentName(e.Name()) {
			segs = append(segs, filepath.Join(walDir, e.Name()))
		}
	}
	sort.Strings(segs)
	var frames []commitlog.CommandEnvelope
	for _, path := range segs {
		r, err := commitlog.NewReader(path)
		if err != nil {
			continue
		}
		for {
			env, err := r.ReadCommandFrame()
			if errors.Is(err, io.EOF) || errors.Is(err, commitlog.ErrCorrupt) {
				break
			}
			if err != nil {
				break
			}
			frames = append(frames, env)
		}
		_ = r.Close()
	}
	return frames
}

func TestNativeJSONTxnLargeMultiCollectionBatch4096CommitsAndReplays(t *testing.T) {
	const (
		numAccounts  = 512
		numTransfers = 4096
	)
	dir := t.TempDir()
	db, mgr := openLargeCompositeDurableDB(t, dir)
	closed := false
	defer func() {
		if !closed {
			_ = mgr.Close()
			_ = db.Close()
		}
	}()

	accounts, _ := createAccountsAndTransfersCollections(t, mgr)
	var acctEnc TemplateV1Encoder
	seedIDs := make([][]byte, numAccounts)
	seedDocs := make([][]byte, numAccounts)
	for i := 0; i < numAccounts; i++ {
		seedIDs[i] = []byte(fmt.Sprintf("a-%05d", i))
		doc, err := makeTemplateV1AccountDoc(&acctEnc, i, 100000)
		if err != nil {
			t.Fatalf("makeTemplateV1AccountDoc(%d): %v", i, err)
		}
		seedDocs[i] = doc
	}
	if _, err := accounts.InsertBatchWithTemplateV1Encoder(seedIDs, seedDocs, &acctEnc); err != nil {
		t.Fatalf("seed accounts: %v", err)
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint after seed: %v", err)
	}

	// Capture index.db at the post-seed checkpoint so we can force genuine
	// crash-recovery WAL replay of the large composite frame on reopen.
	indexPath := filepath.Join(dir, "index.db")
	savedIndex, err := os.ReadFile(indexPath)
	if err != nil {
		t.Fatalf("ReadFile index.db: %v", err)
	}

	var updateEnc TemplateV1Encoder
	updatedAcctDocs := make([][]byte, numAccounts)
	for i := 0; i < numAccounts; i++ {
		doc, err := makeTemplateV1AccountDoc(&updateEnc, i, int64(100000-(i+1)*10))
		if err != nil {
			t.Fatalf("encode updated account %d: %v", i, err)
		}
		updatedAcctDocs[i] = doc
	}

	var xferEnc TemplateV1Encoder
	xferIDs := make([][]byte, numTransfers)
	xferDocs := make([][]byte, numTransfers)
	for i := 0; i < numTransfers; i++ {
		xferIDs[i] = []byte(fmt.Sprintf("t-%06d", i))
		doc, err := makeTemplateV1TransferDoc(&xferEnc, i, i%numAccounts, (i+1)%numAccounts, int64(100+i%50))
		if err != nil {
			t.Fatalf("encode transfer %d: %v", i, err)
		}
		xferDocs[i] = doc
	}

	updates := make([]UpdateBatchItem, numAccounts)
	for i := 0; i < numAccounts; i++ {
		repl := updatedAcctDocs[i]
		updates[i] = UpdateBatchItem{
			DocumentID: seedIDs[i],
			Update: func(current []byte) ([]byte, bool, error) {
				return repl, true, nil
			},
		}
	}

	ntx, err := mgr.nativeJSON.Begin("accounts", "transfers")
	if err != nil {
		t.Fatalf("nativeJSON.Begin: %v", err)
	}
	defer func() { _ = ntx.Close() }()
	if _, err := ntx.UpdateBatchInto("accounts", updates); err != nil {
		t.Fatalf("ntx.UpdateBatchInto(accounts): %v", err)
	}
	if err := ntx.InsertBatchInto("transfers", xferIDs, xferDocs); err != nil {
		t.Fatalf("ntx.InsertBatchInto(transfers): %v", err)
	}
	if err := ntx.Commit(); err != nil {
		t.Fatalf("ntx.Commit (512 account updates + 4096 transfer inserts): %v", err)
	}

	// Snapshot WAL segments containing the committed CompositeMutationV1 frame
	// before Close checkpoints/truncates them.
	walDir := backenddb.WALDirPath(dir)
	walBackup := t.TempDir()
	copyDirExcludingLocks(t, walDir, walBackup)

	frames := readAllCommandWALFrames(t, walBackup)
	var compositeFrames []commitlog.CommandEnvelope
	for _, f := range frames {
		if f.Kind == commitlog.CommandKindCompositeMutation {
			compositeFrames = append(compositeFrames, f)
		}
	}
	if len(compositeFrames) != 1 {
		t.Fatalf("expected exactly 1 CompositeMutationV1 frame in WAL, got %d (total frames=%d)", len(compositeFrames), len(frames))
	}
	compFrame := compositeFrames[0]
	if len(compFrame.Payload) >= commitlog.MaxCompositeMutationPayloadBytesV1 {
		t.Fatalf("CompositeMutationV1 payload bytes=%d >= cap=%d", len(compFrame.Payload), commitlog.MaxCompositeMutationPayloadBytesV1)
	}
	members, err := commitlog.DecodeCompositeMutationPayloadView(compFrame.Payload)
	if err != nil {
		t.Fatalf("DecodeCompositeMutationPayloadView: %v", err)
	}
	if len(members) != 2 {
		t.Fatalf("expected 2 composite members (accounts update + transfers insert), got %d", len(members))
	}
	for i, m := range members {
		decodedLen, err := commitlog.CollectionBatchDecodedPayloadLen(m.Payload)
		if err != nil {
			t.Fatalf("member[%d] CollectionBatchDecodedPayloadLen: %v", i, err)
		}
		ver := binary.LittleEndian.Uint16(m.Payload[:2])
		t.Logf("member[%d] kind=%d ver=%d wire_bytes=%d decoded_bytes=%d", i, m.Kind, ver, len(m.Payload), decodedLen)
		if ver == 1 || len(m.Payload) >= decodedLen {
			t.Fatalf("member[%d] expected compressed payload: ver=%d wire=%d decoded=%d", i, ver, len(m.Payload), decodedLen)
		}
	}
	t.Logf("CompositeMutationV1 wire_payload_bytes=%d (cap=%d)", len(compFrame.Payload), commitlog.MaxCompositeMutationPayloadBytesV1)

	// Record expected post-commit stored documents before crash-reopen.
	wantAccounts := make([][]byte, numAccounts)
	for i := 0; i < numAccounts; i++ {
		got, err := accounts.Get(seedIDs[i])
		if err != nil || got == nil {
			t.Fatalf("pre-close accounts.Get(%d): got=%v err=%v", i, got, err)
		}
		wantAccounts[i] = bytes.Clone(got)
	}
	transfers, err := mgr.OpenCollection("transfers")
	if err != nil {
		t.Fatalf("OpenCollection(transfers): %v", err)
	}
	wantTransfers := make([][]byte, numTransfers)
	for i := 0; i < numTransfers; i++ {
		got, err := transfers.Get(xferIDs[i])
		if err != nil || got == nil {
			t.Fatalf("pre-close transfers.Get(%d): got=%v err=%v", i, got, err)
		}
		wantTransfers[i] = bytes.Clone(got)
	}

	closed = true
	if err := mgr.Close(); err != nil {
		t.Fatalf("mgr.Close: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("db.Close: %v", err)
	}

	// Restore pre-tx index.db and backed-up WAL directory to force genuine replay.
	if err := os.WriteFile(indexPath, savedIndex, 0o600); err != nil {
		t.Fatalf("restore index.db: %v", err)
	}
	if err := os.RemoveAll(walDir); err != nil {
		t.Fatalf("RemoveAll walDir: %v", err)
	}
	copyDirExcludingLocks(t, walBackup, walDir)

	beforeReplay := workstats.Read().Replay
	db2, mgr2 := openLargeCompositeDurableDB(t, dir)
	afterReplay := workstats.Read().Replay
	defer func() {
		_ = mgr2.Close()
		_ = db2.Close()
	}()
	if afterReplay.FramesApplied-beforeReplay.FramesApplied < 1 {
		t.Fatalf("expected WAL replay to apply CompositeMutationV1 frame: before=%+v after=%+v", beforeReplay, afterReplay)
	}
	if afterReplay.FrameErrors != beforeReplay.FrameErrors {
		t.Fatalf("unexpected WAL replay frame errors: before=%+v after=%+v", beforeReplay, afterReplay)
	}

	accounts2, err := mgr2.OpenCollection("accounts")
	if err != nil {
		t.Fatalf("reopened OpenCollection(accounts): %v", err)
	}
	for i := 0; i < numAccounts; i++ {
		got, err := accounts2.Get(seedIDs[i])
		if err != nil || !bytes.Equal(got, wantAccounts[i]) {
			t.Fatalf("replayed account[%d] mismatch: err=%v got_len=%d want_len=%d", i, err, len(got), len(wantAccounts[i]))
		}
	}
	transfers2, err := mgr2.OpenCollection("transfers")
	if err != nil {
		t.Fatalf("reopened OpenCollection(transfers): %v", err)
	}
	for i := 0; i < numTransfers; i++ {
		got, err := transfers2.Get(xferIDs[i])
		if err != nil || !bytes.Equal(got, wantTransfers[i]) {
			t.Fatalf("replayed transfer[%d] mismatch: err=%v got_len=%d want_len=%d", i, err, len(got), len(wantTransfers[i]))
		}
	}
	// Verify secondary indexes survived crash-recovery WAL replay intact.
	acctHits, err := accounts2.FindByIndexValue("account_id", "acct-00042")
	if err != nil || len(acctHits) != 1 || string(acctHits[0]) != "a-00042" {
		t.Fatalf("replayed account_id index lookup mismatch: hits=%q err=%v", acctHits, err)
	}
	xferHits, err := transfers2.FindByIndexValue("from_acct", "acct-00007")
	wantXferHits := numTransfers / numAccounts
	if err != nil || len(xferHits) != wantXferHits {
		t.Fatalf("replayed from_acct index lookup mismatch: got=%d want=%d err=%v", len(xferHits), wantXferHits, err)
	}
}

func TestNativeJSONTxnReleasesCompressionWorkspaceAfterEncode(t *testing.T) {
	const numTransfers = 512
	dir := t.TempDir()
	db, mgr := openLargeCompositeDurableDB(t, dir)
	defer func() {
		_ = mgr.Close()
		_ = db.Close()
	}()
	createAccountsAndTransfersCollections(t, mgr)

	var enc TemplateV1Encoder
	ids := make([][]byte, numTransfers)
	docs := make([][]byte, numTransfers)
	var rawPayload uint64 = uint64(10 + len("transfers"))
	for i := 0; i < numTransfers; i++ {
		ids[i] = []byte(fmt.Sprintf("t-%06d", i))
		doc, err := makeTemplateV1TransferDoc(&enc, i, i%64, (i+1)%64, int64(100+i))
		if err != nil {
			t.Fatal(err)
		}
		docs[i] = doc
		rawPayload += uint64(8 + len(ids[i]) + len(docs[i]))
	}
	ws := commitlog.CollectionInsertBatchByIDCompressionWorkspaceBytesForDurability(numTransfers, rawPayload, compresspolicy.DurabilityStrictFsync)
	if ws == 0 {
		t.Fatalf("expected non-zero compression workspace for rawPayload=%d", rawPayload)
	}

	ntx, err := mgr.nativeJSON.Begin("transfers")
	if err != nil {
		t.Fatalf("nativeJSON.Begin: %v", err)
	}
	defer func() { _ = ntx.Close() }()

	if err := ntx.InsertBatchInto("transfers", ids, docs); err != nil {
		t.Fatalf("InsertBatchInto: %v", err)
	}
	statsOwner, ok := ntx.core.NativeAllocator().(interface{ Stats() memtable.COWStats })
	if !ok {
		t.Fatal("NativeAllocator does not implement Stats() memtable.COWStats")
	}
	stageBefore := ntx.bindings[0].stageCharge
	statsBefore := statsOwner.Stats()
	synthDocs := []commitlog.CollectionDocument{
		{ID: ids[0], Document: make([]byte, int(rawPayload))},
		{ID: ids[1], Document: nil},
	}
	releaseWS, err := ntx.admitMemberCompressionWorkspace(&ntx.bindings[0], synthDocs)
	if err != nil {
		t.Fatalf("admitMemberCompressionWorkspace: %v", err)
	}
	if releaseWS == nil {
		t.Fatal("expected non-nil release func")
	}
	statsHeld := statsOwner.Stats()
	if ntx.bindings[0].stageCharge != stageBefore {
		t.Fatalf("workspace polluted stageCharge while held: before=%d held=%d", stageBefore, ntx.bindings[0].stageCharge)
	}
	releaseWS()
	statsAfter := statsOwner.Stats()
	// Unrelated background DB cleanup on the shared live COWBudget may
	// asynchronously drop leases between samples; verify releaseWS() released
	// at least the admitted workspace lease/bytes and neither releaseWS() nor
	// a second InsertBatchInto increases live external leases/bytes.
	if statsHeld.ExternalLeases <= statsAfter.ExternalLeases || statsHeld.ExternalBytes < statsAfter.ExternalBytes+ws {
		t.Fatalf("workspace not transiently admitted: before=%+v held=%+v after=%+v ws=%d", statsBefore, statsHeld, statsAfter, ws)
	}
	if statsAfter.ExternalLeases > statsBefore.ExternalLeases || statsAfter.ExternalBytes > statsBefore.ExternalBytes {
		t.Fatalf("workspace lease leaked after release: before=%+v after=%+v", statsBefore, statsAfter)
	}
	if ntx.bindings[0].stageCharge != stageBefore {
		t.Fatalf("stageCharge changed after release: before=%d after=%d", stageBefore, ntx.bindings[0].stageCharge)
	}
	// Verify a second InsertBatchInto does not leak an external workspace lease.
	ids2 := make([][]byte, numTransfers)
	for i := 0; i < numTransfers; i++ {
		ids2[i] = []byte(fmt.Sprintf("u-%06d", i))
	}
	if err := ntx.InsertBatchInto("transfers", ids2, docs); err != nil {
		t.Fatalf("second InsertBatchInto: %v", err)
	}
	statsAfterSecond := statsOwner.Stats()
	if statsAfterSecond.ExternalLeases > statsAfter.ExternalLeases {
		t.Fatalf("second InsertBatchInto leaked external lease: before=%d after=%d", statsAfter.ExternalLeases, statsAfterSecond.ExternalLeases)
	}
}

func TestNativeJSONTxnCompressionWorkspaceCapacityFallsBackToRaw(t *testing.T) {
	const (
		maxInFlight = uint64(8 << 20)
		numDocs     = 16
	)
	pad := bytes.Repeat([]byte("a"), 20<<10)
	doc := append(append([]byte(`{"memo":"`), pad...), []byte(`"}`)...)
	ids := make([][]byte, numDocs)
	docs := make([][]byte, numDocs)
	var rawPayload uint64 = uint64(10 + len("docs"))
	for i := 0; i < numDocs; i++ {
		ids[i] = []byte(fmt.Sprintf("d-%04d", i))
		docs[i] = doc
		rawPayload += uint64(8 + len(ids[i]) + len(docs[i]))
	}
	ws := commitlog.CollectionInsertBatchByIDCompressionWorkspaceBytesForDurability(numDocs, rawPayload, compresspolicy.DurabilityStrictFsync)
	if ws == 0 {
		t.Fatalf("expected non-zero compression workspace for rawPayload=%d", rawPayload)
	}

	dir := t.TempDir()
	opts := treedb.OptionsForSemantic(treedb.ProfileCommandWALDurable, dir)
	limits := treedb.DefaultCOWMemtableLimits()
	limits.MaxInFlightBytes = maxInFlight
	limits.MaxGenerationBytes = maxInFlight
	limits.MaxTotalBytes = maxInFlight * 2
	limits.MaxRetiredBytes = maxInFlight * 2
	opts.COWMemtableLimits = limits
	opts.DisableBackgroundPrune = true
	db, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	handle, err := db.NativeSemanticBackend()
	if err != nil {
		_ = db.Close()
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := NewCollectionManager(handle)
	defer func() {
		_ = mgr.Close()
		_ = db.Close()
	}()
	meta := CollectionMeta{Name: "docs", Options: CollectionOptions{DocumentFormat: DocumentFormatJSON}}
	if _, err := mgr.CreateCollection(&meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("docs")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	// Reserve enough of the COW budget so raw staging fits while the additional
	// compression workspace (~ws) hits ErrCOWCapacity.
	runTight := func(name string, headroom uint64, fn func(ntx *NativeJSONTxn) error) {
		t.Helper()
		ntx, err := mgr.nativeJSON.Begin("docs")
		if err != nil {
			t.Fatalf("%s nativeJSON.Begin: %v", name, err)
		}
		defer func() { _ = ntx.Close() }()
		statsOwner, ok := ntx.core.NativeAllocator().(interface{ Stats() memtable.COWStats })
		if !ok {
			t.Fatalf("%s NativeAllocator does not implement Stats() memtable.COWStats", name)
		}
		stats0 := statsOwner.Stats()
		used := stats0.ReservedBytes
		if used >= maxInFlight || maxInFlight-used <= headroom {
			t.Fatalf("%s unexpected COW budget state: used=%d max=%d headroom=%d ws=%d", name, used, maxInFlight, headroom, ws)
		}
		fillerBytes := maxInFlight - used - headroom
		filler, err := ntx.core.NativeAllocator().AdmitNativeBytes(fillerBytes)
		if err != nil {
			t.Fatalf("%s AdmitNativeBytes(filler=%d): %v", name, fillerBytes, err)
		}
		beforeFn := statsOwner.Stats()
		fnErr := fn(ntx)
		afterFn := statsOwner.Stats()
		filler.Close()
		if fnErr != nil {
			t.Fatalf("%s failed instead of falling back to raw: %v (rawPayload=%d ws=%d headroom=%d)", name, fnErr, rawPayload, ws, headroom)
		}
		if len(ntx.members) != 1 || len(ntx.members[0].Payload) < 2 {
			t.Fatalf("%s expected 1 member payload, got %d", name, len(ntx.members))
		}
		if ver := binary.LittleEndian.Uint16(ntx.members[0].Payload[:2]); ver != 1 {
			t.Fatalf("%s expected raw v1 fallback, got ver=%d", name, ver)
		}
		if afterFn.ExternalLeases > beforeFn.ExternalLeases+1 {
			t.Fatalf("%s leaked external lease: before=%d after=%d", name, beforeFn.ExternalLeases, afterFn.ExternalLeases)
		}
		if err := ntx.Commit(); err != nil {
			t.Fatalf("%s Commit: %v", name, err)
		}
	}

	runTight("insert", ws+128<<10, func(ntx *NativeJSONTxn) error {
		return ntx.InsertBatchInto("docs", ids, docs)
	})
	for i := 0; i < numDocs; i++ {
		got, err := col.Get(ids[i])
		if err != nil || !bytes.Equal(got, doc) {
			t.Fatalf("inserted doc[%d] mismatch: err=%v got_len=%d", i, err, len(got))
		}
	}

	// Verify UpdateBatchInto falls back cleanly to raw v1 too.
	pad2 := bytes.Repeat([]byte("b"), 20<<10)
	doc2 := append(append([]byte(`{"memo":"`), pad2...), []byte(`"}`)...)
	updates := make([]UpdateBatchItem, numDocs)
	for i := 0; i < numDocs; i++ {
		updates[i] = UpdateBatchItem{
			DocumentID: ids[i],
			Update: func(current []byte) ([]byte, bool, error) {
				return doc2, true, nil
			},
		}
	}
	runTight("update", 5*rawPayload+512<<10, func(ntx *NativeJSONTxn) error {
		_, err := ntx.UpdateBatchInto("docs", updates)
		return err
	})
	for i := 0; i < numDocs; i++ {
		got, err := col.Get(ids[i])
		if err != nil || !bytes.Equal(got, doc2) {
			t.Fatalf("updated doc[%d] mismatch: err=%v got_len=%d", i, err, len(got))
		}
	}
}

func TestNativeJSONTxnIncompressibleCompositeOverCapRefusesPrePublication(t *testing.T) {
	dir := t.TempDir()
	db, mgr := openLargeCompositeDurableDB(t, dir)
	defer func() {
		_ = mgr.Close()
		_ = db.Close()
	}()

	accountsMeta := CollectionMeta{Name: "accounts", Options: CollectionOptions{DocumentFormat: DocumentFormatJSON}}
	blobsMeta := CollectionMeta{Name: "blobs", Options: CollectionOptions{DocumentFormat: DocumentFormatJSON}}
	if _, err := mgr.CreateCollection(&accountsMeta); err != nil {
		t.Fatalf("CreateCollection(accounts): %v", err)
	}
	if _, err := mgr.CreateCollection(&blobsMeta); err != nil {
		t.Fatalf("CreateCollection(blobs): %v", err)
	}
	accounts, err := mgr.OpenCollection("accounts")
	if err != nil {
		t.Fatalf("OpenCollection(accounts): %v", err)
	}
	blobs, err := mgr.OpenCollection("blobs")
	if err != nil {
		t.Fatalf("OpenCollection(blobs): %v", err)
	}
	origAcct := []byte(`{"balance":1000}`)
	if _, err := accounts.Insert([]byte("a-1"), origAcct); err != nil {
		t.Fatalf("seed account: %v", err)
	}

	ntx, err := mgr.nativeJSON.Begin("accounts", "blobs")
	if err != nil {
		t.Fatalf("nativeJSON.Begin: %v", err)
	}
	defer func() { _ = ntx.Close() }()
	if _, err := ntx.UpdateBatchInto("accounts", []UpdateBatchItem{{
		DocumentID: []byte("a-1"),
		Update: func(current []byte) ([]byte, bool, error) {
			return []byte(`{"balance":999}`), true, nil
		},
	}}); err != nil {
		t.Fatalf("ntx.UpdateBatchInto: %v", err)
	}
	// ~900 KiB of hex-encoded cryptographic random payloads cannot compress below 768 KiB.
	const numBlobs = 180
	blobIDs := make([][]byte, numBlobs)
	blobDocs := make([][]byte, numBlobs)
	rawBuf := make([]byte, 2560)
	for i := 0; i < numBlobs; i++ {
		if _, err := rand.Read(rawBuf); err != nil {
			t.Fatalf("rand.Read: %v", err)
		}
		blobIDs[i] = []byte(fmt.Sprintf("b-%04d", i))
		blobDocs[i] = []byte(`{"data":"` + hex.EncodeToString(rawBuf) + `"}`)
	}
	if err := ntx.InsertBatchInto("blobs", blobIDs, blobDocs); err != nil {
		t.Fatalf("ntx.InsertBatchInto(blobs): %v", err)
	}
	err = ntx.Commit()
	if !errors.Is(err, commitlog.ErrRecordTooLarge) && !errors.Is(err, memtable.ErrCOWCapacity) {
		t.Fatalf("expected ErrRecordTooLarge or ErrCOWCapacity for incompressible >768KiB composite, got: %v", err)
	}

	// Verify zero partial mutations published in either collection and no composite WAL frame written.
	gotAcct, err := accounts.Get([]byte("a-1"))
	if err != nil || !bytes.Equal(gotAcct, origAcct) {
		t.Fatalf("account mutated despite refused commit: got=%q err=%v", gotAcct, err)
	}
	for i := 0; i < numBlobs; i++ {
		gotBlob, err := blobs.Get(blobIDs[i])
		if err != nil || gotBlob != nil {
			t.Fatalf("blob[%d] appeared despite refused commit: got=%q err=%v", i, gotBlob, err)
		}
	}
	frames := readAllCommandWALFrames(t, backenddb.WALDirPath(dir))
	for _, f := range frames {
		if f.Kind == commitlog.CommandKindCompositeMutation {
			t.Fatalf("unexpected CompositeMutationV1 frame persisted for refused txn: len=%d", len(f.Payload))
		}
	}
}

func BenchmarkNativeJSONTxnLargeMultiCollectionBatch(b *testing.B) {
	for _, batchSize := range []int{1024, 4096} {
		b.Run(fmt.Sprintf("batch=%d", batchSize), func(b *testing.B) {
			const numAccounts = 512
			dir := b.TempDir()
			db, mgr := openLargeCompositeDurableDB(b, dir)
			defer func() {
				_ = mgr.Close()
				_ = db.Close()
			}()

			accounts, _ := createAccountsAndTransfersCollections(b, mgr)
			var acctEnc TemplateV1Encoder
			seedIDs := make([][]byte, numAccounts)
			seedDocs := make([][]byte, numAccounts)
			for i := 0; i < numAccounts; i++ {
				seedIDs[i] = []byte(fmt.Sprintf("a-%05d", i))
				doc, err := makeTemplateV1AccountDoc(&acctEnc, i, 1_000_000)
				if err != nil {
					b.Fatal(err)
				}
				seedDocs[i] = doc
			}
			if _, err := accounts.InsertBatchWithTemplateV1Encoder(seedIDs, seedDocs, &acctEnc); err != nil {
				b.Fatal(err)
			}

			// Measure WAL payload bytes once using the last committed frame.
			var walBytes int
			b.ReportAllocs()
			b.ResetTimer()
			for iter := 0; iter < b.N; iter++ {
				var xferEnc TemplateV1Encoder
				var iterAcctEnc TemplateV1Encoder
				updates := make([]UpdateBatchItem, numAccounts)
				for i := 0; i < numAccounts; i++ {
					doc, err := makeTemplateV1AccountDoc(&iterAcctEnc, i, int64(900_000-iter-i))
					if err != nil {
						b.Fatal(err)
					}
					repl := doc
					updates[i] = UpdateBatchItem{
						DocumentID: seedIDs[i],
						Update: func(current []byte) ([]byte, bool, error) {
							return repl, true, nil
						},
					}
				}
				base := iter * batchSize
				xferIDs := make([][]byte, batchSize)
				xferDocs := make([][]byte, batchSize)
				for i := 0; i < batchSize; i++ {
					xferIDs[i] = []byte(fmt.Sprintf("t-%08d", base+i))
					doc, err := makeTemplateV1TransferDoc(&xferEnc, base+i, i%numAccounts, (i+1)%numAccounts, int64(100+i%50))
					if err != nil {
						b.Fatal(err)
					}
					xferDocs[i] = doc
				}
				ntx, err := mgr.nativeJSON.Begin("accounts", "transfers")
				if err != nil {
					b.Fatal(err)
				}
				if _, err := ntx.UpdateBatchInto("accounts", updates); err != nil {
					_ = ntx.Close()
					b.Fatal(err)
				}
				if err := ntx.InsertBatchInto("transfers", xferIDs, xferDocs); err != nil {
					_ = ntx.Close()
					b.Fatal(err)
				}
				if err := ntx.Commit(); err != nil {
					_ = ntx.Close()
					b.Fatal(err)
				}
				_ = ntx.Close()
				if iter == 0 {
					frames := readAllCommandWALFrames(b, backenddb.WALDirPath(dir))
					for i := len(frames) - 1; i >= 0; i-- {
						if frames[i].Kind == commitlog.CommandKindCompositeMutation {
							walBytes = len(frames[i].Payload)
							break
						}
					}
				}
			}
			b.StopTimer()
			if walBytes > 0 {
				b.ReportMetric(float64(walBytes), "wal_bytes/op")
			}
		})
	}
}
