package db

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"treedb.dev/engine/page"
	"treedb.dev/internal/commitlog"
	"treedb.dev/internal/node"
	"treedb.dev/internal/pager"
	"treedb.dev/internal/rootpublication"
)

func TestStoreIDRootZeroFallsBackToFormatStoreIDForWALValidation(t *testing.T) {
	dir := t.TempDir()
	const fmtStoreID uint64 = 0x1111222233334444
	const foreignWALStoreID uint64 = 0x5555666677778888

	// 1. Build a valid durable root with StoreID == 0 (legacy root) + format.json with fmtStoreID.
	indexPath := filepath.Join(dir, indexFileName)
	p, err := pager.Open(indexPath, 64<<20)
	if err != nil {
		t.Fatalf("pager.Open: %v", err)
	}
	meta := page.MetaPageBody{
		CommitSeq:        1,
		UserRootPageID:   2,
		SystemRootPageID: 3,
		TotalPages:       4,
	}
	// Allocate and initialize valid empty leaf pages for user (2) & system (3) roots.
	if _, err := p.Alloc(4); err != nil {
		_ = p.Close()
		t.Fatalf("pager.Alloc: %v", err)
	}
	for _, rootID := range []uint64{2, 3} {
		data, err := p.GetForWrite(rootID)
		if err != nil {
			_ = p.Close()
			t.Fatalf("pager.GetForWrite(%d): %v", rootID, err)
		}
		n := node.NewNode(data)
		n.SetPageID(rootID)
		n.SetType(page.PageTypeLeaf)
		n.UpdateChecksum()
	}
	if err := writeRebuiltDurableRootV1WithFreeAndStoreID(dir, indexPath, p, meta, nil, nil, 0); err != nil {
		_ = p.Close()
		t.Fatalf("writeRebuiltDurableRootV1WithFreeAndStoreID: %v", err)
	}
	if err := p.Close(); err != nil {
		t.Fatalf("pager.Close: %v", err)
	}
	if err := writeFormatConfig(dir, FormatConfig{
		RequiredFeatures:  []string{RequiredFeatureFreelistPatriciaV2, RequiredFeatureCommandWALV2},
		DurabilityProfile: ProfileCommandWALDurable,
		StoreID:           fmtStoreID,
	}); err != nil {
		t.Fatalf("writeFormatConfig: %v", err)
	}

	gotEff, err := effectiveStoreIDForWALValidation(dir, 0)
	if err != nil || gotEff != fmtStoreID {
		t.Fatalf("effectiveStoreIDForWALValidation(root=0) = (%#x, %v), want (%#x, nil)", gotEff, err, fmtStoreID)
	}

	// Plant a foreign WAL segment carrying foreignWALStoreID != fmtStoreID.
	walDir := filepath.Join(dir, "wal")
	if err := os.MkdirAll(walDir, 0o755); err != nil {
		t.Fatalf("mkdir wal: %v", err)
	}
	foreignPath := filepath.Join(walDir, commitlog.CommandSegmentName(0, 1))
	sw, err := commitlog.NewWriterWithOptions(foreignPath, commitlog.Options{StoreID: foreignWALStoreID})
	if err != nil {
		t.Fatalf("NewWriterWithOptions: %v", err)
	}
	payload, err := commitlog.EncodeRawKVBatchPayload([]commitlog.RawKVOperation{
		{Op: commitlog.RawKVOpSet, Key: []byte("k"), Value: []byte("v")},
	})
	if err != nil {
		_ = sw.Close()
		t.Fatalf("EncodeRawKVBatchPayload: %v", err)
	}
	if err := sw.AppendCommandV2(commitlog.CommandEnvelope{
		Version:         commitlog.CommandFrameVersionV2,
		DurabilityClass: commitlog.CommandDurabilityDurable,
		LSN:             1,
		Kind:            commitlog.CommandKindRawKVBatch,
		Scope:           commitlog.CommandScopeRawKV,
		PayloadFormat:   commitlog.PayloadFormatRawKVBatchV1,
		Payload:         payload,
	}); err != nil {
		_ = sw.Close()
		t.Fatalf("AppendCommandV2: %v", err)
	}
	if err := sw.Close(); err != nil {
		t.Fatalf("sw.Close: %v", err)
	}

	// Both RW Open and OpenReadOnly must fail closed with ErrStoreIdentityMismatch.
	opts := Options{
		Dir:             dir,
		CommandWAL:      true,
		ResolvedProfile: ProfileCommandWALDurable,
	}
	if opened, err := Open(opts); err == nil {
		_ = opened.Close()
		t.Fatalf("Open(root=0, format=A, wal=B) succeeded, want ErrStoreIdentityMismatch")
	} else if !errors.Is(err, ErrStoreIdentityMismatch) {
		t.Fatalf("Open(root=0, format=A, wal=B) err=%v, want ErrStoreIdentityMismatch", err)
	}

	roOpts := opts
	roOpts.ReadOnly = true
	if opened, err := Open(roOpts); err == nil {
		_ = opened.Close()
		t.Fatalf("OpenReadOnly(root=0, format=A, wal=B) succeeded, want ErrStoreIdentityMismatch")
	} else if !errors.Is(err, ErrStoreIdentityMismatch) {
		t.Fatalf("OpenReadOnly(root=0, format=A, wal=B) err=%v, want ErrStoreIdentityMismatch", err)
	}
}

func TestStoreIDForeignWALRejectedBeforeOuterLeafDirectIntentCleanup(t *testing.T) {
	dir := t.TempDir()
	opts := Options{
		Dir:                        dir,
		CommandWAL:                 true,
		ResolvedProfile:            ProfileCommandWALDurable,
		IndexOuterLeavesInValueLog: true,
		DisableBackgroundPrune:     true,
	}
	d, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := d.SetSync([]byte("k1"), []byte("v1")); err != nil {
		_ = d.Close()
		t.Fatalf("SetSync: %v", err)
	}
	origID := d.storeID
	if origID == 0 {
		_ = d.Close()
		t.Fatalf("expected non-zero storeID")
	}
	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Plant an unpublished direct-intent marker + segment in leaf_vlog/.
	leafDir := filepath.Join(dir, "leaf_vlog")
	if err := os.MkdirAll(leafDir, 0o755); err != nil {
		t.Fatalf("mkdir leaf_vlog: %v", err)
	}
	fakeSegName := "value-l254-009999.log"
	fakeSegPath := filepath.Join(leafDir, fakeSegName)
	fakeMarkerPath := filepath.Join(leafDir, leafGenerationPackDirectIntentName(fakeSegName))
	if err := os.WriteFile(fakeSegPath, []byte("unpublished-direct-segment"), 0o600); err != nil {
		t.Fatalf("write fakeSeg: %v", err)
	}
	if err := os.WriteFile(fakeMarkerPath, []byte("intent"), 0o600); err != nil {
		t.Fatalf("write fakeMarker: %v", err)
	}

	// Plant a foreign WAL segment carrying a different StoreID.
	foreignPath := filepath.Join(dir, "wal", commitlog.CommandSegmentName(0, 888))
	sw, err := commitlog.NewWriterWithOptions(foreignPath, commitlog.Options{StoreID: origID ^ 0xdeadbeef})
	if err != nil {
		t.Fatalf("NewWriterWithOptions foreign: %v", err)
	}
	payload, err := commitlog.EncodeRawKVBatchPayload([]commitlog.RawKVOperation{
		{Op: commitlog.RawKVOpSet, Key: []byte("fk"), Value: []byte("fv")},
	})
	if err != nil {
		_ = sw.Close()
		t.Fatalf("EncodeRawKVBatchPayload: %v", err)
	}
	if err := sw.AppendCommandV2(commitlog.CommandEnvelope{
		Version:         commitlog.CommandFrameVersionV2,
		DurabilityClass: commitlog.CommandDurabilityDurable,
		LSN:             99,
		Kind:            commitlog.CommandKindRawKVBatch,
		Scope:           commitlog.CommandScopeRawKV,
		PayloadFormat:   commitlog.PayloadFormatRawKVBatchV1,
		Payload:         payload,
	}); err != nil {
		_ = sw.Close()
		t.Fatalf("AppendCommandV2: %v", err)
	}
	if err := sw.Close(); err != nil {
		t.Fatalf("sw.Close: %v", err)
	}

	// Open must fail closed with ErrStoreIdentityMismatch BEFORE touching outer-leaf cleanup.
	if reopened, err := Open(opts); err == nil {
		_ = reopened.Close()
		t.Fatalf("expected ErrStoreIdentityMismatch, got nil")
	} else if !errors.Is(err, ErrStoreIdentityMismatch) {
		t.Fatalf("Open err=%v, want ErrStoreIdentityMismatch", err)
	}

	// Both the unpublished direct segment and its intent marker must still exist untouched.
	if _, err := os.Stat(fakeSegPath); err != nil {
		t.Fatalf("unpublished direct segment was removed before WAL StoreID check: %v", err)
	}
	if _, err := os.Stat(fakeMarkerPath); err != nil {
		t.Fatalf("direct intent marker was removed before WAL StoreID check: %v", err)
	}
}

func TestStoreIDRebindRollsBackIndexOnFormatUpdateFailure(t *testing.T) {
	if !rootpublication.StableNamespaceCreationSupported() {
		t.Skip("stable namespace creation unsupported on this platform")
	}
	dir := t.TempDir()
	opts := Options{
		Dir:                    dir,
		CommandWAL:             true,
		ResolvedProfile:        ProfileCommandWALDurable,
		DisableBackgroundPrune: true,
	}
	d, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := d.SetSync([]byte("k1"), []byte("v1")); err != nil {
		_ = d.Close()
		t.Fatalf("SetSync: %v", err)
	}
	origID := d.storeID
	if origID == 0 {
		_ = d.Close()
		t.Fatalf("expected non-zero storeID")
	}
	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	origFormatBytes, err := os.ReadFile(filepath.Join(dir, formatConfigFileName))
	if err != nil {
		t.Fatalf("read format.json: %v", err)
	}
	origIndexBytes, err := os.ReadFile(filepath.Join(dir, indexFileName))
	if err != nil {
		t.Fatalf("read index.db: %v", err)
	}

	// Replace format.json with invalid JSON so updateFormatConfigStoreID fails
	// AFTER index.db has been swapped into place, exercising rollback custody.
	if err := os.WriteFile(filepath.Join(dir, formatConfigFileName), []byte("{corrupt"), 0o600); err != nil {
		t.Fatalf("corrupt format.json: %v", err)
	}
	if err := RebindDurableRootSnapshotV1(dir); err == nil {
		t.Fatalf("expected RebindDurableRootSnapshotV1 to fail when format.json is corrupt")
	}

	// Verify index.db AND retained WAL headers were rolled back to original values
	// and no backup temp files remain.
	afterIndexBytes, err := os.ReadFile(filepath.Join(dir, indexFileName))
	if err != nil {
		t.Fatalf("read index.db after rollback: %v", err)
	}
	if len(afterIndexBytes) != len(origIndexBytes) || string(afterIndexBytes) != string(origIndexBytes) {
		t.Fatalf("index.db was not rolled back after format.json update failure")
	}
	segs, err := listRecoverySegmentsWithOptions(dir, true)
	if err != nil {
		t.Fatalf("listRecoverySegmentsWithOptions: %v", err)
	}
	for _, seg := range segs {
		if seg.valueLog || !isCommandWALLaneSegment(seg) {
			continue
		}
		gotWALID, err := commitlog.ReadSegmentStoreID(seg.path, commitlog.Options{
			LaneID:    uint32(seg.lane),
			SegmentID: uint32(seg.seq),
		})
		if err != nil {
			t.Fatalf("ReadSegmentStoreID(%s): %v", seg.path, err)
		}
		if gotWALID != 0 && gotWALID != origID {
			t.Fatalf("WAL %s StoreID=%#x after rollback, want original %#x", filepath.Base(seg.path), gotWALID, origID)
		}
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), ".durable-root-rebind-") || strings.HasPrefix(entry.Name(), ".primary-rebind-") {
			t.Fatalf("leftover rollback/temp file after failed rebind: %s", entry.Name())
		}
	}

	// Restoring original format.json allows normal Open with original StoreID.
	if err := os.WriteFile(filepath.Join(dir, formatConfigFileName), origFormatBytes, 0o600); err != nil {
		t.Fatalf("restore format.json: %v", err)
	}
	reopened, err := Open(opts)
	if err != nil {
		t.Fatalf("Open after rollback and format.json restore: %v", err)
	}
	defer reopened.Close()
	if reopened.storeID != origID {
		t.Fatalf("reopened.storeID=%#x, want original %#x", reopened.storeID, origID)
	}
}
