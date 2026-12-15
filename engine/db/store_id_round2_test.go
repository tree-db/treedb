package db

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"treedb.dev/engine/page"
	"treedb.dev/internal/commitlog"
	"treedb.dev/internal/crypto"
	"treedb.dev/internal/durabilitycut"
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

func TestStoreIDRebindRollsBackFormatJSONOnCommittedReplacementFailure(t *testing.T) {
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

	// Fault-inject a post-rename error on format.json so atomicfile.Write
	// returns ReplacementMayHaveCommitted(err) == true after installing the new
	// format.json. Rebind must roll back format.json, index.db, and WAL headers.
	injectedErr := errors.New("injected format.json post-rename observer failure")
	restore := durabilitycut.Install(func(event durabilitycut.Event) error {
		if event.Namespace == durabilitycut.NamespaceRename && filepath.Base(event.NewPath) == formatConfigFileName {
			return injectedErr
		}
		return nil
	})
	rebindErr := RebindDurableRootSnapshotV1(dir)
	restore()
	if !errors.Is(rebindErr, injectedErr) {
		t.Fatalf("RebindDurableRootSnapshotV1 err=%v, want injected %v", rebindErr, injectedErr)
	}

	afterFormatBytes, err := os.ReadFile(filepath.Join(dir, formatConfigFileName))
	if err != nil {
		t.Fatalf("read format.json after rollback: %v", err)
	}
	if !bytes.Equal(afterFormatBytes, origFormatBytes) {
		t.Fatalf("format.json was not rolled back after committed replacement failure:\ngot:  %s\nwant: %s", afterFormatBytes, origFormatBytes)
	}
	afterIndexBytes, err := os.ReadFile(filepath.Join(dir, indexFileName))
	if err != nil {
		t.Fatalf("read index.db after rollback: %v", err)
	}
	if !bytes.Equal(afterIndexBytes, origIndexBytes) {
		t.Fatalf("index.db was not rolled back after format.json committed replacement failure")
	}
	reopened, err := Open(opts)
	if err != nil {
		t.Fatalf("Open after committed-replacement rollback: %v", err)
	}
	defer reopened.Close()
	if reopened.storeID != origID {
		t.Fatalf("reopened.storeID=%#x, want original %#x", reopened.storeID, origID)
	}
}

func TestStoreIDRootZeroAdoptsFormatStoreIDOnRWOpen(t *testing.T) {
	dir := t.TempDir()
	const fmtStoreID uint64 = 0x2468ace013579bdf

	indexPath := filepath.Join(dir, indexFileName)
	p, err := pager.Open(indexPath, 64<<20)
	if err != nil {
		t.Fatalf("pager.Open: %v", err)
	}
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
	meta := page.MetaPageBody{
		CommitSeq:        1,
		UserRootPageID:   2,
		SystemRootPageID: 3,
		TotalPages:       4,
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
	if d.storeID != fmtStoreID {
		_ = d.Close()
		t.Fatalf("d.storeID=%#x, want adopted format StoreID %#x", d.storeID, fmtStoreID)
	}
	if err := d.SetSync([]byte("adopted"), []byte("val")); err != nil {
		_ = d.Close()
		t.Fatalf("SetSync: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	segs, err := listRecoverySegmentsWithOptions(dir, true)
	if err != nil {
		t.Fatalf("listRecoverySegmentsWithOptions: %v", err)
	}
	foundBound := false
	for _, seg := range segs {
		if seg.valueLog || !isCommandWALLaneSegment(seg) {
			continue
		}
		sid, err := commitlog.ReadSegmentStoreID(seg.path, commitlog.Options{
			LaneID:    uint32(seg.lane),
			SegmentID: uint32(seg.seq),
		})
		if err != nil {
			t.Fatalf("ReadSegmentStoreID(%s): %v", seg.path, err)
		}
		if sid != fmtStoreID {
			t.Fatalf("newly written WAL %s StoreID=%#x, want adopted %#x", filepath.Base(seg.path), sid, fmtStoreID)
		}
		foundBound = true
	}
	if !foundBound {
		t.Fatalf("expected at least one newly written Command WAL segment")
	}
}

func TestStoreIDReadSegmentAllowsTruncatedFixedWALWithMatchingIdentity(t *testing.T) {
	if !commitlog.FixedWALCreationSupported() {
		t.Skip("fixed WAL creation unsupported on this platform")
	}
	walDir := t.TempDir()
	const storeA uint64 = 0x1020304050607080
	const storeB uint64 = 0x8070605040302010

	j, err := commitlog.OpenCommandJournal(walDir, commitlog.CommandJournalOptions{
		AllowFixedOnAPFS: true,
		StoreID:          storeA,
	})
	if err != nil {
		t.Fatalf("OpenCommandJournal: %v", err)
	}
	segPath := j.Path()
	if err := j.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	fi, err := os.Stat(segPath)
	if err != nil {
		t.Fatalf("Stat(%s): %v", segPath, err)
	}
	if fi.Size() < 4096 {
		t.Skipf("command WAL selected a stream container on this filesystem (size=%d)", fi.Size())
	}

	// Simulate crash truncation of a non-active fixed WAL segment (header intact,
	// file size smaller than header's declared capacity).
	if err := os.Truncate(segPath, 4096+128); err != nil {
		t.Fatalf("Truncate: %v", err)
	}

	gotID, err := commitlog.ReadSegmentStoreID(segPath, commitlog.Options{})
	if err != nil || gotID != storeA {
		t.Fatalf("ReadSegmentStoreID(truncated matching fixed WAL)=(%#x, %v), want (%#x, nil)", gotID, err, storeA)
	}

	// Matching expected StoreID passes validateCommandWALSegmentsStoreID so
	// covered-tail recovery remains reachable; foreign expected StoreID still
	// fails closed immediately with ErrStoreIdentityMismatch.
	seg := logSegment{path: segPath, lane: 0, seq: 1}
	if err := validateCommandWALSegmentsStoreID([]logSegment{seg}, storeA, 0, nil); err != nil {
		t.Fatalf("validateCommandWALSegmentsStoreID(matching truncated)=%v, want nil", err)
	}
	if err := validateCommandWALSegmentsStoreID([]logSegment{seg}, storeB, 0, nil); !errors.Is(err, ErrStoreIdentityMismatch) {
		t.Fatalf("validateCommandWALSegmentsStoreID(foreign truncated)=%v, want ErrStoreIdentityMismatch", err)
	}
}

func TestStoreIDApplyRetainedWALIncludesFailingSegmentInRollback(t *testing.T) {
	dir := t.TempDir()
	seg1 := filepath.Join(dir, commitlog.CommandSegmentName(0, 1))
	const origID uint64 = 0x1111111111111111
	const newID uint64 = 0x2222222222222222
	sw, err := commitlog.NewWriterWithOptions(seg1, commitlog.Options{StoreID: origID})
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

	hdrOff, hdrRaw, err := commitlog.CaptureSegmentStoreIDHeader(seg1)
	if err != nil {
		t.Fatalf("CaptureSegmentStoreIDHeader: %v", err)
	}
	missingSeg2 := filepath.Join(dir, commitlog.CommandSegmentName(0, 2))
	retained := []snapshotRetainedWAL{
		{path: seg1, origStoreID: origID, laneID: 0, segmentID: 1, origHeaderOffset: hdrOff, origHeaderBytes: hdrRaw},
		{path: missingSeg2, origStoreID: origID, laneID: 0, segmentID: 2},
	}
	updated, err := applySnapshotRetainedWALStoreIDs(retained, newID, nil)
	if err == nil {
		t.Fatalf("expected error on missing second segment, got nil")
	}
	if len(updated) != 2 || updated[1].path != missingSeg2 {
		t.Fatalf("updated=%+v, want failing segment %q included for rollback custody", updated, missingSeg2)
	}
	// Simulate a torn/corrupted header write on seg1 and prove raw-byte
	// rollback restores the exact original identity header cleanly.
	f, err := os.OpenFile(seg1, os.O_RDWR, 0)
	if err != nil {
		t.Fatalf("OpenFile seg1: %v", err)
	}
	if _, err := f.WriteAt([]byte{0xff, 0xff}, hdrOff); err != nil {
		_ = f.Close()
		t.Fatalf("corrupt seg1 header: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close seg1: %v", err)
	}
	if rbErr := rollbackSnapshotRetainedWALStoreIDs(updated[:1]); rbErr != nil {
		t.Fatalf("rollback first segment after torn write: %v", rbErr)
	}
	gotID, err := commitlog.ReadSegmentStoreID(seg1, commitlog.Options{})
	if err != nil || gotID != origID {
		t.Fatalf("seg1 StoreID after rollback=(%#x, %v), want (%#x, nil)", gotID, err, origID)
	}
}

func TestStoreIDRebindEncryptedRetainedStreamWAL(t *testing.T) {
	if !rootpublication.StableNamespaceCreationSupported() {
		t.Skip("stable namespace creation unsupported on this platform")
	}
	key := bytes.Repeat([]byte{0x5a}, crypto.AES256KeySize)
	ring, err := crypto.NewSingleKeyRing(1, key)
	if err != nil {
		t.Fatalf("NewSingleKeyRing: %v", err)
	}
	fc, err := crypto.NewFrameCipher(ring)
	if err != nil {
		t.Fatalf("NewFrameCipher: %v", err)
	}

	srcDir := t.TempDir()
	opts := Options{
		Dir:                    srcDir,
		CommandWAL:             true,
		ResolvedProfile:        ProfileCommandWALDurable,
		DisableBackgroundPrune: true,
		EncryptionKeyRing:      ring,
	}
	d, err := Open(opts)
	if err != nil {
		t.Fatalf("Open encrypted src: %v", err)
	}
	if err := d.SetSync([]byte("k1"), []byte("v1")); err != nil {
		_ = d.Close()
		t.Fatalf("SetSync: %v", err)
	}
	if err := d.Checkpoint(); err != nil {
		_ = d.Close()
		t.Fatalf("Checkpoint: %v", err)
	}
	origID := d.storeID
	nextLSN := d.CommandWALNextLSN()
	if origID == 0 {
		_ = d.Close()
		t.Fatalf("expected non-zero storeID")
	}
	if err := d.Close(); err != nil {
		t.Fatalf("Close encrypted src: %v", err)
	}

	// Add an encrypted stream Command WAL V2 segment carrying origID into srcDir/wal/.
	const encSegSeq = 500
	encSegName := commitlog.CommandSegmentName(0, encSegSeq)
	encSegPath := filepath.Join(srcDir, "wal", encSegName)
	sw, err := commitlog.NewWriterWithOptions(encSegPath, commitlog.Options{
		StoreID:   origID,
		Cipher:    fc,
		LaneID:    0,
		SegmentID: encSegSeq,
	})
	if err != nil {
		t.Fatalf("NewWriterWithOptions encrypted stream: %v", err)
	}
	payload, err := commitlog.EncodeRawKVBatchPayload([]commitlog.RawKVOperation{
		{Op: commitlog.RawKVOpSet, Key: []byte("k2"), Value: []byte("v2")},
	})
	if err != nil {
		_ = sw.Close()
		t.Fatalf("EncodeRawKVBatchPayload: %v", err)
	}
	if err := sw.AppendCommandV2(commitlog.CommandEnvelope{
		Version:         commitlog.CommandFrameVersionV2,
		DurabilityClass: commitlog.CommandDurabilityDurable,
		LSN:             nextLSN,
		Kind:            commitlog.CommandKindRawKVBatch,
		Scope:           commitlog.CommandScopeRawKV,
		PayloadFormat:   commitlog.PayloadFormatRawKVBatchV1,
		Payload:         payload,
	}); err != nil {
		_ = sw.Close()
		t.Fatalf("AppendCommandV2 encrypted stream: %v", err)
	}
	if err := sw.Close(); err != nil {
		t.Fatalf("sw.Close: %v", err)
	}

	copyTree := func(src, dst string) {
		t.Helper()
		err := filepath.WalkDir(src, func(path string, entry os.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			rel, err := filepath.Rel(src, path)
			if err != nil || rel == "." {
				return err
			}
			if entry.IsDir() {
				return os.MkdirAll(filepath.Join(dst, rel), 0o755)
			}
			if filepath.Base(rel) == "LOCK" {
				return nil
			}
			in, err := os.Open(path)
			if err != nil {
				return err
			}
			defer in.Close()
			out, err := os.OpenFile(filepath.Join(dst, rel), os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
			if err != nil {
				return err
			}
			if _, err := io.Copy(out, in); err != nil {
				_ = out.Close()
				return err
			}
			return out.Close()
		})
		if err != nil {
			t.Fatalf("copyTree: %v", err)
		}
	}

	// 1. Unkeyed rebind must FAIL CLOSED with crypto.ErrMissingKeyRing before
	//    rotating roots or format.json.
	unkeyedDir := t.TempDir()
	copyTree(srcDir, unkeyedDir)
	if err := RebindDurableRootSnapshotV1(unkeyedDir); !errors.Is(err, crypto.ErrMissingKeyRing) {
		t.Fatalf("unkeyed RebindDurableRootSnapshotV1 err=%v, want crypto.ErrMissingKeyRing", err)
	}
	afterUnkeyedID, ok, err := LoadPersistedStoreID(unkeyedDir)
	if err != nil || !ok || afterUnkeyedID != origID {
		t.Fatalf("unkeyed format store_id=(%#x, %v, %v), want unchanged %#x", afterUnkeyedID, ok, err, origID)
	}

	// 2. Keyed rebind validates and re-seals the encrypted stream WAL StoreID to
	//    the newly minted identity so keyed Open succeeds cleanly.
	keyedDir := t.TempDir()
	copyTree(srcDir, keyedDir)
	if err := RebindDurableRootSnapshotLayoutWithEncryptionV1(context.Background(), keyedDir, "", nil, ring); err != nil {
		t.Fatalf("keyed RebindDurableRootSnapshotLayoutWithEncryptionV1: %v", err)
	}
	newID, ok, err := LoadPersistedStoreID(keyedDir)
	if err != nil || !ok || newID == 0 || newID == origID {
		t.Fatalf("keyed format store_id=(%#x, %v, %v), want fresh != %#x", newID, ok, err, origID)
	}
	gotEncWALID, err := commitlog.ReadSegmentStoreID(filepath.Join(keyedDir, "wal", encSegName), commitlog.Options{
		Cipher:    fc,
		LaneID:    0,
		SegmentID: encSegSeq,
	})
	if err != nil || gotEncWALID != newID {
		t.Fatalf("rebound encrypted stream WAL StoreID=(%#x, %v), want (%#x, nil)", gotEncWALID, err, newID)
	}
	reopenOpts := opts
	reopenOpts.Dir = keyedDir
	reopened, err := Open(reopenOpts)
	if err != nil {
		t.Fatalf("Open keyed rebound snapshot: %v", err)
	}
	defer reopened.Close()
	if reopened.storeID != newID {
		t.Fatalf("reopened.storeID=%#x, want %#x", reopened.storeID, newID)
	}
	gotK2, err := reopened.Get([]byte("k2"))
	if err != nil || string(gotK2) != "v2" {
		t.Fatalf("reopened.Get(k2)=(%q, %v), want (\"v2\", nil)", gotK2, err)
	}
}
