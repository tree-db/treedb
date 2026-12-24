package db

import (
	"bytes"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"treedb.dev/internal/commitlog"
	"treedb.dev/internal/crc"
	"treedb.dev/internal/crypto"
)

func encodeRawKVTestEnvelope(t *testing.T, lsn uint64, class commitlog.CommandDurabilityClass, key, val []byte) commitlog.CommandEnvelope {
	t.Helper()
	payload, err := commitlog.EncodeRawKVBatchPayload([]commitlog.RawKVOperation{{
		Op:    commitlog.RawKVOpSet,
		Key:   key,
		Value: val,
	}})
	if err != nil {
		t.Fatalf("EncodeRawKVBatchPayload: %v", err)
	}
	return commitlog.CommandEnvelope{
		Version:         commitlog.CommandFrameVersionV2,
		LSN:             lsn,
		Kind:            commitlog.CommandKindRawKVBatch,
		Scope:           commitlog.CommandScopeRawKV,
		DurabilityClass: class,
		PayloadFormat:   commitlog.PayloadFormatRawKVBatchV1,
		Payload:         payload,
	}
}

// tearLastFixedWALExtentZeroPayloadAndFooter locates the last fixed-WAL extent
// ("TDBEXT\x03\x00" ... "TDBEND\x03\x00") in segPath, keeps its 96-byte start
// witness + 8-byte segmentHeader + 56-byte V2 header intact, and zeroes the
// remaining payload bytes, padding, and 96-byte footer.
func tearLastFixedWALExtentZeroPayloadAndFooter(t *testing.T, segPath string) (physStart, physEnd int64) {
	t.Helper()
	image, err := os.ReadFile(segPath)
	if err != nil {
		t.Fatalf("ReadFile(%s): %v", filepath.Base(segPath), err)
	}
	extMagic := []byte{'T', 'D', 'B', 'E', 'X', 'T', 3, 0}
	pos := bytes.LastIndex(image, extMagic)
	if pos < 4096 || pos+96 > len(image) {
		t.Fatalf("fixed WAL %s missing extent start witness", filepath.Base(segPath))
	}
	end := int64(binary.LittleEndian.Uint64(image[pos+48 : pos+56]))
	if end <= int64(pos)+96+8+56 || end > int64(len(image)) {
		t.Fatalf("fixed WAL %s invalid extent end=%d for start=%d len=%d", filepath.Base(segPath), end, pos, len(image))
	}
	tearStart := int64(pos) + 96 + 8 + 56
	clear(image[tearStart:end])
	if err := os.WriteFile(segPath, image, 0o600); err != nil {
		t.Fatalf("WriteFile(%s): %v", filepath.Base(segPath), err)
	}
	return int64(pos), end
}

func TestFixedWAL_TornTerminalDurableTail_ErrorAndExplicitDrop(t *testing.T) {
	if !commitlog.FixedWALCreationSupported() {
		t.Skip("fixed-container publication is unsupported on this platform")
	}
	dir := t.TempDir()
	restoreAPFS := commitlog.UseFixedWALOnAPFSForTest(WALDirPath(dir))
	defer restoreAPFS()

	opts := Options{
		Dir:                          dir,
		Durability:                   DurabilityDurable,
		CommandWAL:                   true,
		JournalLanes:                 1,
		CommandWALSegmentTargetBytes: 4 << 20,
	}
	database, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := database.SetSync([]byte("ack-index"), []byte("ack-index-val")); err != nil {
		_ = database.Close()
		t.Fatalf("SetSync(ack-index): %v", err)
	}
	if err := database.Checkpoint(); err != nil {
		_ = database.Close()
		t.Fatalf("Checkpoint: %v", err)
	}
	appliedLSN := database.meta.AppliedCommandLSN
	storeID := database.storeID
	activePath := database.commandJournal.ActivePath()
	if err := database.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Verify the active segment was created as a fixed WAL container.
	f, err := os.Open(activePath)
	if err != nil {
		t.Fatalf("Open(%s): %v", filepath.Base(activePath), err)
	}
	isFixed, err := commitlog.HasFixedWALMagic(f)
	_ = f.Close()
	if err != nil || !isFixed {
		t.Fatalf("expected fixed WAL segment %s, isFixed=%v err=%v", filepath.Base(activePath), isFixed, err)
	}

	// Append one acknowledged durable commit (appliedLSN+1) and one durable
	// commit (appliedLSN+2) to a fresh fixed WAL segment, then tear the terminal
	// durable record (intact start witness + V2 header, zeroed payload + footer).
	ackLSN := appliedLSN + 1
	tornLSN := appliedLSN + 2
	j, err := commitlog.OpenCommandJournal(WALDirPath(dir), commitlog.CommandJournalOptions{
		InitialLSN:         appliedLSN,
		SegmentSeq:         10,
		SegmentTargetBytes: 4 << 20,
		StoreID:            storeID,
	})
	if err != nil {
		t.Fatalf("OpenCommandJournal: %v", err)
	}
	segPath := j.ActivePath()
	gotAckLSN, err := j.AppendCommand(encodeRawKVTestEnvelope(t, 0, commitlog.CommandDurabilityDurable, []byte("ack-wal"), []byte("ack-wal-val")))
	if err != nil {
		_ = j.Close()
		t.Fatalf("AppendCommand(ackLSN): %v", err)
	}
	if gotAckLSN != ackLSN {
		_ = j.Close()
		t.Fatalf("gotAckLSN=%d want %d", gotAckLSN, ackLSN)
	}
	if err := j.Sync(); err != nil {
		_ = j.Close()
		t.Fatalf("Sync(ackLSN): %v", err)
	}
	gotTornLSN, err := j.AppendCommand(encodeRawKVTestEnvelope(t, 0, commitlog.CommandDurabilityDurable, []byte("torn-wal"), bytes.Repeat([]byte("T"), 256)))
	if err != nil {
		_ = j.Close()
		t.Fatalf("AppendCommand(tornLSN): %v", err)
	}
	if gotTornLSN != tornLSN {
		_ = j.Close()
		t.Fatalf("gotTornLSN=%d want %d", gotTornLSN, tornLSN)
	}
	if err := j.Sync(); err != nil {
		_ = j.Close()
		t.Fatalf("Sync(tornLSN): %v", err)
	}
	if err := j.Close(); err != nil {
		t.Fatalf("Close journal: %v", err)
	}

	// Confirm the new segment is fixed WAL and tear its last durable extent.
	sf, err := os.Open(segPath)
	if err != nil {
		t.Fatalf("Open(%s): %v", filepath.Base(segPath), err)
	}
	segFixed, err := commitlog.HasFixedWALMagic(sf)
	_ = sf.Close()
	if err != nil || !segFixed {
		t.Fatalf("expected fixed WAL segment %s, segFixed=%v err=%v", filepath.Base(segPath), segFixed, err)
	}

	physStart, physEnd := tearLastFixedWALExtentZeroPayloadAndFooter(t, segPath)
	tornImage, err := os.ReadFile(segPath)
	if err != nil {
		t.Fatalf("ReadFile torn: %v", err)
	}

	// 1. Default Open() must fail closed with *CommandWALTornDurableTailError
	// wrapping commitlog.ErrCorrupt, naming segment, LSN, and terminal tail.
	reopened, err := Open(opts)
	if err == nil {
		_ = reopened.Close()
		t.Fatalf("Open() unexpectedly succeeded with torn terminal durable tail")
	}
	if !errors.Is(err, commitlog.ErrCorrupt) {
		t.Fatalf("Open() err=%v want errors.Is(commitlog.ErrCorrupt)", err)
	}
	var tornErr *CommandWALTornDurableTailError
	if !errors.As(err, &tornErr) {
		t.Fatalf("Open() err=%v want *CommandWALTornDurableTailError", err)
	}
	if tornErr.Segment != filepath.Base(segPath) || tornErr.LSN != tornLSN || tornErr.DurableFrontier != ackLSN {
		t.Fatalf("tornErr=%+v want segment=%s lsn=%d durable_frontier=%d", tornErr, filepath.Base(segPath), tornLSN, ackLSN)
	}
	msg := err.Error()
	if !strings.Contains(msg, filepath.Base(segPath)) || !strings.Contains(msg, "no complete record follows") {
		t.Fatalf("tornErr message=%q missing segment or terminal-tail explanation", msg)
	}
	afterFailImage, err := os.ReadFile(segPath)
	if err != nil || !bytes.Equal(afterFailImage, tornImage) {
		t.Fatalf("failed-closed Open() mutated fixed WAL segment (err=%v)", err)
	}

	// Read-only Open() must also fail closed with ErrCorrupt on a torn durable
	// fixed-WAL extent (must not silently stop at ErrCommandWALTerminalTail).
	roOpts := opts
	roOpts.ReadOnly = true
	if roDB, roErr := Open(roOpts); roErr == nil {
		_ = roDB.Close()
		t.Fatalf("read-only Open() unexpectedly succeeded with torn durable fixed-WAL extent")
	} else if !errors.Is(roErr, commitlog.ErrCorrupt) {
		t.Fatalf("read-only Open() err=%v want commitlog.ErrCorrupt", roErr)
	}

	// 2. Read-only inspection returns exact plan without mutating storage.
	plan, err := InspectTerminalTornDurableWALRecord(opts)
	if err != nil {
		t.Fatalf("InspectTerminalTornDurableWALRecord: %v", err)
	}
	if plan.Segment != filepath.Base(segPath) || plan.LSN != tornLSN || plan.DurableFrontier != ackLSN || !plan.IsFixedWAL {
		t.Fatalf("unexpected plan: %+v", plan)
	}
	if plan.PhysicalStart != physStart || plan.PhysicalEnd != physEnd || plan.RemovedBytes != physEnd-physStart {
		t.Fatalf("plan physical range=%d..%d (%d) want %d..%d", plan.PhysicalStart, plan.PhysicalEnd, plan.RemovedBytes, physStart, physEnd)
	}
	if plan.Warning == "" {
		t.Fatalf("plan.Warning must be non-empty")
	}
	afterInspectImage, err := os.ReadFile(segPath)
	if err != nil || !bytes.Equal(afterInspectImage, tornImage) {
		t.Fatalf("InspectTerminalTornDurableWALRecord mutated fixed WAL segment (err=%v)", err)
	}

	// 3. Explicit escape hatch backs up removed bytes, drops ONLY the torn
	// terminal durable record, and allows clean Open() with prior commits intact.
	backupPath := filepath.Join(t.TempDir(), "torn-durable-tail.bak")
	res, err := DropTerminalTornDurableWALRecord(opts, backupPath)
	if err != nil {
		t.Fatalf("DropTerminalTornDurableWALRecord: %v", err)
	}
	if res.Segment != filepath.Base(segPath) || res.LSN != tornLSN || res.BackupPath != backupPath || !res.IsFixedWAL {
		t.Fatalf("unexpected drop result: %+v", res)
	}
	if res.RemovedBytes != physEnd-physStart || res.Warning != TornDurableWALDropWarning {
		t.Fatalf("unexpected drop bytes/warning: %+v", res)
	}
	backupBytes, err := os.ReadFile(backupPath)
	if err != nil {
		t.Fatalf("ReadFile backup: %v", err)
	}
	if !bytes.Equal(backupBytes, tornImage[physStart:physEnd]) {
		t.Fatalf("backup bytes mismatch: got %d bytes want %d", len(backupBytes), physEnd-physStart)
	}

	// 4. Open() now succeeds cleanly and preserves all prior acknowledged commits.
	recovered, err := Open(opts)
	if err != nil {
		t.Fatalf("Open() after DropTerminalTornDurableWALRecord: %v", err)
	}
	defer recovered.Close()

	if got, err := recovered.Get([]byte("ack-index")); err != nil || !bytes.Equal(got, []byte("ack-index-val")) {
		t.Fatalf("Get(ack-index)=%q err=%v want ack-index-val", got, err)
	}
	if got, err := recovered.Get([]byte("ack-wal")); err != nil || !bytes.Equal(got, []byte("ack-wal-val")) {
		t.Fatalf("Get(ack-wal)=%q err=%v want ack-wal-val", got, err)
	}
	if got, err := recovered.Get([]byte("torn-wal")); err != nil || got != nil {
		t.Fatalf("Get(torn-wal)=%q err=%v want nil", got, err)
	}
}

func TestStreamWAL_TornTerminalDurableTail_ErrorAndExplicitDrop(t *testing.T) {
	dir := t.TempDir()
	opts := Options{
		Dir:                          dir,
		Durability:                   DurabilityDurable,
		CommandWAL:                   true,
		JournalLanes:                 1,
		CommandWALSegmentTargetBytes: 1 << 20,
	}
	database, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := database.SetSync([]byte("ack-index"), []byte("ack-index-val")); err != nil {
		_ = database.Close()
		t.Fatalf("SetSync(ack-index): %v", err)
	}
	if err := database.Checkpoint(); err != nil {
		_ = database.Close()
		t.Fatalf("Checkpoint: %v", err)
	}
	appliedLSN := database.meta.AppliedCommandLSN
	if err := database.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Write a growing/stream WAL segment with one complete durable commit
	// (appliedLSN+1) followed by a torn durable record (appliedLSN+2).
	ackLSN := appliedLSN + 1
	tornLSN := appliedLSN + 2
	segPath := filepath.Join(WALDirPath(dir), commitlog.CommandSegmentName(0, 10))
	completeEnd := writeStreamSegmentWithTornTail(t, segPath, ackLSN, tornLSN, commitlog.CommandDurabilityDurable)
	tornImage, err := os.ReadFile(segPath)
	if err != nil {
		t.Fatalf("ReadFile torn stream: %v", err)
	}

	reopened, err := Open(opts)
	if err == nil {
		_ = reopened.Close()
		t.Fatalf("Open() unexpectedly succeeded on torn stream durable tail")
	}
	var tornErr *CommandWALTornDurableTailError
	if !errors.Is(err, commitlog.ErrCorrupt) || !errors.As(err, &tornErr) {
		t.Fatalf("Open() err=%v want *CommandWALTornDurableTailError wrapping ErrCorrupt", err)
	}
	if tornErr.Segment != filepath.Base(segPath) || tornErr.LSN != tornLSN || tornErr.DurableFrontier != ackLSN || tornErr.StartOffset != completeEnd {
		t.Fatalf("tornErr=%+v want segment=%s lsn=%d frontier=%d start=%d", tornErr, filepath.Base(segPath), tornLSN, ackLSN, completeEnd)
	}

	backupPath := filepath.Join(t.TempDir(), "stream-torn.bak")
	res, err := DropTerminalTornDurableWALRecord(opts, backupPath)
	if err != nil {
		t.Fatalf("DropTerminalTornDurableWALRecord: %v", err)
	}
	if res.IsFixedWAL || res.PhysicalStart != completeEnd || res.PhysicalEnd != int64(len(tornImage)) {
		t.Fatalf("unexpected stream drop result: %+v", res)
	}
	backupBytes, err := os.ReadFile(backupPath)
	if err != nil || !bytes.Equal(backupBytes, tornImage[completeEnd:]) {
		t.Fatalf("backup mismatch (err=%v)", err)
	}

	recovered, err := Open(opts)
	if err != nil {
		t.Fatalf("Open() after stream drop: %v", err)
	}
	defer recovered.Close()
	if got, err := recovered.Get([]byte("ack-index")); err != nil || !bytes.Equal(got, []byte("ack-index-val")) {
		t.Fatalf("Get(ack-index)=%q err=%v want ack-index-val", got, err)
	}
}

func TestTornDurableTail_RefusesWhenHigherLSNOrBelowFrontier(t *testing.T) {
	setupTwoLaneBase := func(t *testing.T) (string, Options, uint64) {
		t.Helper()
		dir := t.TempDir()
		opts := Options{
			Dir:                          dir,
			Durability:                   DurabilityDurable,
			CommandWAL:                   true,
			JournalLanes:                 2,
			CommandWALSegmentTargetBytes: 1 << 20,
		}
		database, err := Open(opts)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		if err := database.SetSync([]byte("base"), []byte("val")); err != nil {
			_ = database.Close()
			t.Fatalf("SetSync: %v", err)
		}
		if err := database.Checkpoint(); err != nil {
			_ = database.Close()
			t.Fatalf("Checkpoint: %v", err)
		}
		applied := database.meta.AppliedCommandLSN
		if err := database.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		return dir, opts, applied
	}

	t.Run("below_durable_frontier_higher_durable_lsn", func(t *testing.T) {
		dir, opts, applied := setupTwoLaneBase(t)
		seg0 := filepath.Join(WALDirPath(dir), commitlog.CommandSegmentName(0, 10))
		seg1 := filepath.Join(WALDirPath(dir), commitlog.CommandSegmentName(1, 10))

		// Lane 0: complete durable applied+1, torn durable applied+2.
		writeStreamSegmentWithTornTail(t, seg0, applied+1, applied+2, commitlog.CommandDurabilityDurable)
		// Lane 1: complete durable applied+3 (raises DurableFrontier to applied+3!).
		w1, err := commitlog.NewWriter(seg1)
		if err != nil {
			t.Fatalf("NewWriter(seg1): %v", err)
		}
		if err := w1.AppendCommand(encodeRawKVTestEnvelope(t, applied+3, commitlog.CommandDurabilityDurable, []byte("k3"), []byte("v3"))); err != nil {
			_ = w1.Close()
			t.Fatalf("AppendCommandFrameV2: %v", err)
		}
		if err := w1.Flush(); err != nil {
			_ = w1.Close()
			t.Fatalf("Flush: %v", err)
		}
		_ = w1.Close()

		seg0Before, _ := os.ReadFile(seg0)
		_, openErr := Open(opts)
		if !errors.Is(openErr, commitlog.ErrCorrupt) {
			t.Fatalf("Open() err=%v want ErrCorrupt", openErr)
		}
		var tornErr *CommandWALTornDurableTailError
		if errors.As(openErr, &tornErr) {
			t.Fatalf("Open() returned *CommandWALTornDurableTailError for damage below DurableFrontier: %v", openErr)
		}

		backupPath := filepath.Join(t.TempDir(), "should-not-exist.bak")
		if _, err := DropTerminalTornDurableWALRecord(opts, backupPath); err == nil {
			t.Fatalf("DropTerminalTornDurableWALRecord unexpectedly succeeded below DurableFrontier")
		}
		if _, err := os.Stat(backupPath); !os.IsNotExist(err) {
			t.Fatalf("refused DropTerminalTornDurableWALRecord created backup file")
		}
		seg0After, _ := os.ReadFile(seg0)
		if !bytes.Equal(seg0Before, seg0After) {
			t.Fatalf("refused DropTerminalTornDurableWALRecord mutated segment")
		}
	})

	t.Run("followed_by_higher_relaxed_lsn", func(t *testing.T) {
		dir, opts, applied := setupTwoLaneBase(t)
		seg0 := filepath.Join(WALDirPath(dir), commitlog.CommandSegmentName(0, 10))
		seg1 := filepath.Join(WALDirPath(dir), commitlog.CommandSegmentName(1, 10))

		// Lane 0: complete durable applied+1, torn durable applied+2.
		writeStreamSegmentWithTornTail(t, seg0, applied+1, applied+2, commitlog.CommandDurabilityDurable)
		// Lane 1: complete RELAXED applied+3 (higher LSN exists in another segment!).
		w1, err := commitlog.NewWriter(seg1)
		if err != nil {
			t.Fatalf("NewWriter(seg1): %v", err)
		}
		if err := w1.AppendCommand(encodeRawKVTestEnvelope(t, applied+3, commitlog.CommandDurabilityRelaxed, []byte("k3"), []byte("v3"))); err != nil {
			_ = w1.Close()
			t.Fatalf("AppendCommandFrameV2: %v", err)
		}
		if err := w1.Flush(); err != nil {
			_ = w1.Close()
			t.Fatalf("Flush: %v", err)
		}
		_ = w1.Close()

		seg0Before, _ := os.ReadFile(seg0)
		_, openErr := Open(opts)
		if !errors.Is(openErr, commitlog.ErrCorrupt) {
			t.Fatalf("Open() err=%v want ErrCorrupt", openErr)
		}
		var tornErr *CommandWALTornDurableTailError
		if errors.As(openErr, &tornErr) {
			t.Fatalf("Open() returned *CommandWALTornDurableTailError when higher relaxed LSN follows: %v", openErr)
		}

		backupPath := filepath.Join(t.TempDir(), "should-not-exist.bak")
		if _, err := DropTerminalTornDurableWALRecord(opts, backupPath); err == nil {
			t.Fatalf("DropTerminalTornDurableWALRecord unexpectedly succeeded when higher LSN exists")
		}
		seg0After, _ := os.ReadFile(seg0)
		if !bytes.Equal(seg0Before, seg0After) {
			t.Fatalf("refused DropTerminalTornDurableWALRecord mutated segment")
		}
	})

	t.Run("clean_db_no_torn_tail", func(t *testing.T) {
		_, opts, _ := setupTwoLaneBase(t)
		if _, err := InspectTerminalTornDurableWALRecord(opts); !errors.Is(err, ErrNoTerminalTornDurableWALTail) {
			t.Fatalf("Inspect clean DB err=%v want ErrNoTerminalTornDurableWALTail", err)
		}
		backupPath := filepath.Join(t.TempDir(), "clean.bak")
		if _, err := DropTerminalTornDurableWALRecord(opts, backupPath); !errors.Is(err, ErrNoTerminalTornDurableWALTail) {
			t.Fatalf("Drop clean DB err=%v want ErrNoTerminalTornDurableWALTail", err)
		}
		if _, err := os.Stat(backupPath); !os.IsNotExist(err) {
			t.Fatalf("clean DB drop created backup file")
		}
	})

	t.Run("existing_backup_file_refused_without_mutation", func(t *testing.T) {
		dir, opts, applied := setupTwoLaneBase(t)
		seg0 := filepath.Join(WALDirPath(dir), commitlog.CommandSegmentName(0, 10))
		writeStreamSegmentWithTornTail(t, seg0, applied+1, applied+2, commitlog.CommandDurabilityDurable)
		seg0Before, _ := os.ReadFile(seg0)

		existingBackup := filepath.Join(t.TempDir(), "existing.bak")
		if err := os.WriteFile(existingBackup, []byte("keep-me"), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := DropTerminalTornDurableWALRecord(opts, existingBackup); err == nil {
			t.Fatalf("expected error when backupPath already exists")
		}
		seg0After, _ := os.ReadFile(seg0)
		if !bytes.Equal(seg0Before, seg0After) {
			t.Fatalf("segment mutated when backup creation failed")
		}
	})

	t.Run("foreign_store_id_refused_without_mutation", func(t *testing.T) {
		if !commitlog.FixedWALCreationSupported() {
			t.Skip("fixed-container publication is unsupported on this platform")
		}
		dir := t.TempDir()
		restoreAPFS := commitlog.UseFixedWALOnAPFSForTest(WALDirPath(dir))
		defer restoreAPFS()

		opts := Options{
			Dir:                          dir,
			Durability:                   DurabilityDurable,
			CommandWAL:                   true,
			JournalLanes:                 1,
			CommandWALSegmentTargetBytes: 4 << 20,
		}
		database, err := Open(opts)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		if err := database.SetSync([]byte("base"), []byte("val")); err != nil {
			_ = database.Close()
			t.Fatalf("SetSync: %v", err)
		}
		if err := database.Checkpoint(); err != nil {
			_ = database.Close()
			t.Fatalf("Checkpoint: %v", err)
		}
		applied := database.meta.AppliedCommandLSN
		storeID := database.storeID
		if storeID == 0 {
			_ = database.Close()
			t.Fatalf("expected non-zero storeID")
		}
		if err := database.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		// Write a fixed WAL segment tagged with a FOREIGN StoreID containing a
		// terminal torn durable record.
		foreignStoreID := storeID + 1
		if foreignStoreID == 0 {
			foreignStoreID = 1
		}
		j, err := commitlog.OpenCommandJournal(WALDirPath(dir), commitlog.CommandJournalOptions{
			InitialLSN:         applied,
			SegmentSeq:         10,
			SegmentTargetBytes: 4 << 20,
			StoreID:            foreignStoreID,
		})
		if err != nil {
			t.Fatalf("OpenCommandJournal(foreign): %v", err)
		}
		segPath := j.ActivePath()
		if _, err := j.AppendCommand(encodeRawKVTestEnvelope(t, 0, commitlog.CommandDurabilityDurable, []byte("foreign-ack"), []byte("v1"))); err != nil {
			_ = j.Close()
			t.Fatalf("AppendCommand(1): %v", err)
		}
		if err := j.Sync(); err != nil {
			_ = j.Close()
			t.Fatalf("Sync(1): %v", err)
		}
		if _, err := j.AppendCommand(encodeRawKVTestEnvelope(t, 0, commitlog.CommandDurabilityDurable, []byte("foreign-torn"), bytes.Repeat([]byte("F"), 256))); err != nil {
			_ = j.Close()
			t.Fatalf("AppendCommand(2): %v", err)
		}
		if err := j.Sync(); err != nil {
			_ = j.Close()
			t.Fatalf("Sync(2): %v", err)
		}
		if err := j.Close(); err != nil {
			t.Fatalf("Close foreign journal: %v", err)
		}
		tearLastFixedWALExtentZeroPayloadAndFooter(t, segPath)
		before, err := os.ReadFile(segPath)
		if err != nil {
			t.Fatalf("ReadFile foreign seg: %v", err)
		}

		if _, err := InspectTerminalTornDurableWALRecord(opts); !errors.Is(err, ErrStoreIdentityMismatch) {
			t.Fatalf("Inspect(foreign StoreID) err=%v want ErrStoreIdentityMismatch", err)
		}
		backupPath := filepath.Join(t.TempDir(), "foreign.bak")
		if _, err := DropTerminalTornDurableWALRecord(opts, backupPath); !errors.Is(err, ErrStoreIdentityMismatch) {
			t.Fatalf("Drop(foreign StoreID) err=%v want ErrStoreIdentityMismatch", err)
		}
		if _, err := os.Stat(backupPath); !os.IsNotExist(err) {
			t.Fatalf("refused foreign-StoreID drop created backup file")
		}
		after, err := os.ReadFile(segPath)
		if err != nil || !bytes.Equal(before, after) {
			t.Fatalf("refused foreign-StoreID drop mutated segment (err=%v)", err)
		}
	})

	t.Run("backup_inside_db_dir_refused_without_mutation", func(t *testing.T) {
		dir, opts, applied := setupTwoLaneBase(t)
		seg0 := filepath.Join(WALDirPath(dir), commitlog.CommandSegmentName(0, 10))
		writeStreamSegmentWithTornTail(t, seg0, applied+1, applied+2, commitlog.CommandDurabilityDurable)
		seg0Before, _ := os.ReadFile(seg0)

		for _, badBackup := range []string{
			filepath.Join(dir, "torn.bak"),
			filepath.Join(WALDirPath(dir), commitlog.CommandSegmentName(0, 99)),
		} {
			if _, err := DropTerminalTornDurableWALRecord(opts, badBackup); !errors.Is(err, os.ErrInvalid) {
				t.Fatalf("Drop(backup=%s) err=%v want os.ErrInvalid", badBackup, err)
			}
			if _, err := os.Stat(badBackup); !os.IsNotExist(err) {
				t.Fatalf("refused inside-dir backup created %s", badBackup)
			}
		}
		seg0After, _ := os.ReadFile(seg0)
		if !bytes.Equal(seg0Before, seg0After) {
			t.Fatalf("segment mutated when inside-dir backupPath was refused")
		}
	})

	t.Run("covered_non_active_relaxed_tail_refused_without_mutation", func(t *testing.T) {
		dir, opts, applied := setupTwoLaneBase(t)
		if applied < 2 {
			// Ensure we have at least 2 applied LSNs so seg9 can hold a covered
			// relaxed frame + covered torn relaxed tail below applied.
			d2, err := Open(opts)
			if err != nil {
				t.Fatalf("reopen: %v", err)
			}
			if err := d2.SetSync([]byte("base2"), []byte("val2")); err != nil {
				_ = d2.Close()
				t.Fatalf("SetSync(base2): %v", err)
			}
			if err := d2.Checkpoint(); err != nil {
				_ = d2.Close()
				t.Fatalf("Checkpoint(2): %v", err)
			}
			applied = d2.meta.AppliedCommandLSN
			if err := d2.Close(); err != nil {
				t.Fatalf("Close(2): %v", err)
			}
		}
		// Clear any existing WAL segments so lane 0 has only seg9 (non-active)
		// and seg10 (active).
		if entries, err := os.ReadDir(WALDirPath(dir)); err == nil {
			for _, entry := range entries {
				if !entry.IsDir() && strings.HasPrefix(entry.Name(), "commit-") {
					_ = os.Remove(filepath.Join(WALDirPath(dir), entry.Name()))
				}
			}
		}

		// Non-active segment (seq 9) on lane 0: complete covered relaxed frame
		// (applied-1) + covered torn relaxed tail (applied), which produces a
		// coveredTailRepairs entry in readCommandWALV2PhysicalFramesWithRepair
		// because seg10 starts at firstCompleteLSN = applied+1.
		seg9 := filepath.Join(WALDirPath(dir), commitlog.CommandSegmentName(0, 9))
		w9, err := commitlog.NewWriter(seg9)
		if err != nil {
			t.Fatalf("NewWriter(seg9): %v", err)
		}
		if err := w9.AppendCommand(encodeRawKVTestEnvelope(t, applied-1, commitlog.CommandDurabilityRelaxed, []byte("cov-r1"), []byte("v1"))); err != nil {
			_ = w9.Close()
			t.Fatalf("AppendCommand(seg9 complete): %v", err)
		}
		if err := w9.AppendCommand(encodeRawKVTestEnvelope(t, applied, commitlog.CommandDurabilityRelaxed, []byte("cov-r2"), bytes.Repeat([]byte("R"), 128))); err != nil {
			_ = w9.Close()
			t.Fatalf("AppendCommand(seg9 tail): %v", err)
		}
		if err := w9.Close(); err != nil {
			t.Fatalf("Close(seg9): %v", err)
		}
		info9, err := os.Stat(seg9)
		if err != nil {
			t.Fatalf("Stat(seg9): %v", err)
		}
		if err := os.Truncate(seg9, info9.Size()-4); err != nil {
			t.Fatalf("Truncate(seg9): %v", err)
		}

		// Active segment (seq 10) on lane 0: complete durable applied+1 +
		// terminal torn durable applied+2.
		seg10 := filepath.Join(WALDirPath(dir), commitlog.CommandSegmentName(0, 10))
		w10, err := commitlog.NewWriter(seg10)
		if err != nil {
			t.Fatalf("NewWriter(seg10): %v", err)
		}
		if err := w10.AppendCommand(encodeRawKVTestEnvelope(t, applied+1, commitlog.CommandDurabilityDurable, []byte("ack-10"), []byte("v10"))); err != nil {
			_ = w10.Close()
			t.Fatalf("AppendCommand(seg10 complete): %v", err)
		}
		if err := w10.AppendCommand(encodeRawKVTestEnvelope(t, applied+2, commitlog.CommandDurabilityDurable, []byte("torn-10"), bytes.Repeat([]byte("T"), 128))); err != nil {
			_ = w10.Close()
			t.Fatalf("AppendCommand(seg10 tail): %v", err)
		}
		if err := w10.Close(); err != nil {
			t.Fatalf("Close(seg10): %v", err)
		}
		info10, err := os.Stat(seg10)
		if err != nil {
			t.Fatalf("Stat(seg10): %v", err)
		}
		if err := os.Truncate(seg10, info10.Size()-4); err != nil {
			t.Fatalf("Truncate(seg10): %v", err)
		}

		seg9Before, _ := os.ReadFile(seg9)
		seg10Before, _ := os.ReadFile(seg10)

		if _, err := InspectTerminalTornDurableWALRecord(opts); !errors.Is(err, ErrRecoveryRequired) {
			t.Fatalf("Inspect(covered non-active relaxed tail) err=%v want ErrRecoveryRequired", err)
		}
		backupPath := filepath.Join(t.TempDir(), "should-not-exist.bak")
		if _, err := DropTerminalTornDurableWALRecord(opts, backupPath); !errors.Is(err, ErrRecoveryRequired) {
			t.Fatalf("Drop(covered non-active relaxed tail) err=%v want ErrRecoveryRequired", err)
		}
		if _, err := os.Stat(backupPath); !os.IsNotExist(err) {
			t.Fatalf("refused drop created backup file")
		}
		seg9After, _ := os.ReadFile(seg9)
		seg10After, _ := os.ReadFile(seg10)
		if !bytes.Equal(seg9Before, seg9After) || !bytes.Equal(seg10Before, seg10After) {
			t.Fatalf("refused drop mutated WAL segments")
		}
	})

	t.Run("inflated_stream_outer_length_hiding_successor_refused", func(t *testing.T) {
		dir, opts, applied := setupTwoLaneBase(t)
		if entries, err := os.ReadDir(WALDirPath(dir)); err == nil {
			for _, entry := range entries {
				if !entry.IsDir() && strings.HasPrefix(entry.Name(), "commit-") {
					_ = os.Remove(filepath.Join(WALDirPath(dir), entry.Name()))
				}
			}
		}
		seg10 := filepath.Join(WALDirPath(dir), commitlog.CommandSegmentName(0, 10))
		w, err := commitlog.NewWriter(seg10)
		if err != nil {
			t.Fatalf("NewWriter(seg10): %v", err)
		}
		if err := w.AppendCommand(encodeRawKVTestEnvelope(t, applied+1, commitlog.CommandDurabilityDurable, []byte("k1"), []byte("v1"))); err != nil {
			_ = w.Close()
			t.Fatalf("AppendCommand(1): %v", err)
		}
		if err := w.Flush(); err != nil {
			_ = w.Close()
			t.Fatalf("Flush(1): %v", err)
		}
		info1, err := os.Stat(seg10)
		if err != nil {
			_ = w.Close()
			t.Fatalf("Stat(1): %v", err)
		}
		rec2Start := info1.Size()
		if err := w.AppendCommand(encodeRawKVTestEnvelope(t, applied+2, commitlog.CommandDurabilityDurable, []byte("k2"), []byte("v2"))); err != nil {
			_ = w.Close()
			t.Fatalf("AppendCommand(2): %v", err)
		}
		if err := w.AppendCommand(encodeRawKVTestEnvelope(t, applied+3, commitlog.CommandDurabilityDurable, []byte("k3"), []byte("v3"))); err != nil {
			_ = w.Close()
			t.Fatalf("AppendCommand(3): %v", err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("Close(seg10): %v", err)
		}

		// Inflate record 2's outer length so it spans past EOF, hiding the
		// complete successor record 3 in the same stream segment.
		raw, err := os.ReadFile(seg10)
		if err != nil {
			t.Fatalf("ReadFile(seg10): %v", err)
		}
		inflatedLen := uint32(int64(len(raw))-rec2Start) + 64
		binary.LittleEndian.PutUint32(raw[rec2Start:rec2Start+4], inflatedLen)
		if err := os.WriteFile(seg10, raw, 0o600); err != nil {
			t.Fatalf("WriteFile(seg10): %v", err)
		}

		// Open() must fail closed with plain ErrCorrupt (NOT
		// *CommandWALTornDurableTailError) when an inflated outer length hides
		// a complete successor frame.
		if reopened, openErr := Open(opts); openErr == nil {
			_ = reopened.Close()
			t.Fatalf("Open(inflated outer length) unexpectedly succeeded")
		} else {
			if !errors.Is(openErr, commitlog.ErrCorrupt) {
				t.Fatalf("Open(inflated outer length) err=%v want commitlog.ErrCorrupt", openErr)
			}
			var tornErr *CommandWALTornDurableTailError
			if errors.As(openErr, &tornErr) {
				t.Fatalf("Open(inflated outer length) returned *CommandWALTornDurableTailError: %v", openErr)
			}
		}

		if _, err := InspectTerminalTornDurableWALRecord(opts); !errors.Is(err, commitlog.ErrCorrupt) {
			t.Fatalf("Inspect(inflated outer length) err=%v want commitlog.ErrCorrupt", err)
		}
		backupPath := filepath.Join(t.TempDir(), "inflated.bak")
		if _, err := DropTerminalTornDurableWALRecord(opts, backupPath); !errors.Is(err, commitlog.ErrCorrupt) {
			t.Fatalf("Drop(inflated outer length) err=%v want commitlog.ErrCorrupt", err)
		}
		if _, err := os.Stat(backupPath); !os.IsNotExist(err) {
			t.Fatalf("refused inflated-length drop created backup file")
		}
		after, err := os.ReadFile(seg10)
		if err != nil || !bytes.Equal(raw, after) {
			t.Fatalf("refused inflated-length drop mutated segment (err=%v)", err)
		}
	})

	t.Run("tdbwal4_other_lane_current_identity_witness_refused", func(t *testing.T) {
		dir, opts, applied := setupTwoLaneBase(t)
		seg0 := filepath.Join(WALDirPath(dir), commitlog.CommandSegmentName(0, 10))
		writeStreamSegmentWithTornTail(t, seg0, applied+1, applied+2, commitlog.CommandDurabilityDurable)

		// Lane 1: logically empty TDBWAL4 container with a valid current-identity
		// extent witness sitting past a gap at 8192.
		const capacity = int64(64 << 10)
		const headerSize = 4096
		const witnessSize = 96
		const align = 64
		alignUp := func(n int64) int64 { return (n + align - 1) &^ (align - 1) }

		buf := make([]byte, capacity)
		var idLane1 [16]byte
		for i := range idLane1 {
			idLane1[i] = byte(0x55 + i)
		}
		copy(buf[0:8], []byte{'T', 'D', 'B', 'W', 'A', 'L', 4, 0})
		copy(buf[8:24], idLane1[:])
		binary.LittleEndian.PutUint64(buf[24:32], uint64(capacity))
		binary.LittleEndian.PutUint32(buf[32:36], crc.Checksum(buf[:32]))

		body, err := commitlog.EncodeCommandFrameV2(encodeRawKVTestEnvelope(t, applied+3, commitlog.CommandDurabilityDurable, []byte("hidden"), []byte("val")))
		if err != nil {
			t.Fatalf("EncodeCommandFrameV2: %v", err)
		}
		rec := make([]byte, 8+len(body))
		binary.LittleEndian.PutUint32(rec[0:4], uint32(len(body)))
		binary.LittleEndian.PutUint32(rec[4:8], crc.Checksum(body))
		copy(rec[8:], body)

		hiddenPos := int64(headerSize + 4096) // gap at 4096..8192 makes container appear logically empty
		footerOff := alignUp(hiddenPos + witnessSize + int64(len(rec)))
		end := footerOff + witnessSize
		extentCRC := crc.Checksum(rec)
		writeWitness := func(off int64, magic []byte) {
			w := buf[off : off+witnessSize]
			clear(w)
			copy(w[0:8], magic)
			copy(w[8:24], idLane1[:])
			binary.LittleEndian.PutUint64(w[24:32], uint64(hiddenPos))
			binary.LittleEndian.PutUint64(w[32:40], 0)
			binary.LittleEndian.PutUint64(w[40:48], uint64(len(rec)))
			binary.LittleEndian.PutUint64(w[48:56], uint64(end))
			binary.LittleEndian.PutUint64(w[56:64], applied+3)
			binary.LittleEndian.PutUint64(w[64:72], applied+3)
			binary.LittleEndian.PutUint32(w[72:76], extentCRC)
			binary.LittleEndian.PutUint32(w[92:96], crc.Checksum(w[:92]))
		}
		writeWitness(hiddenPos, []byte{'T', 'D', 'B', 'E', 'X', 'T', 3, 0})
		copy(buf[hiddenPos+witnessSize:], rec)
		writeWitness(footerOff, []byte{'T', 'D', 'B', 'E', 'N', 'D', 3, 0})

		seg1 := filepath.Join(WALDirPath(dir), commitlog.CommandSegmentName(1, 10))
		if err := os.WriteFile(seg1, buf, 0o600); err != nil {
			t.Fatalf("WriteFile seg1: %v", err)
		}
		seg0Before, _ := os.ReadFile(seg0)

		if _, err := InspectTerminalTornDurableWALRecord(opts); !errors.Is(err, commitlog.ErrCorrupt) {
			t.Fatalf("Inspect(other lane TDBWAL4 witness) err=%v want ErrCorrupt", err)
		}
		backupPath := filepath.Join(t.TempDir(), "lane1-witness.bak")
		if _, err := DropTerminalTornDurableWALRecord(opts, backupPath); !errors.Is(err, commitlog.ErrCorrupt) {
			t.Fatalf("Drop(other lane TDBWAL4 witness) err=%v want ErrCorrupt", err)
		}
		if _, err := os.Stat(backupPath); !os.IsNotExist(err) {
			t.Fatalf("refused drop created backup file")
		}
		seg0After, _ := os.ReadFile(seg0)
		if !bytes.Equal(seg0Before, seg0After) {
			t.Fatalf("refused drop mutated seg0")
		}
	})

	t.Run("conflicting_materialized_rid_refused_without_mutation", func(t *testing.T) {
		dir, opts, applied := setupTwoLaneBase(t)
		if entries, err := os.ReadDir(WALDirPath(dir)); err == nil {
			for _, entry := range entries {
				if !entry.IsDir() && strings.HasPrefix(entry.Name(), "commit-") {
					_ = os.Remove(filepath.Join(WALDirPath(dir), entry.Name()))
				}
			}
		}
		seg10 := filepath.Join(WALDirPath(dir), commitlog.CommandSegmentName(0, 10))
		w, err := commitlog.NewWriter(seg10)
		if err != nil {
			t.Fatalf("NewWriter(seg10): %v", err)
		}
		const rid uint64 = 777
		p1, err := commitlog.EncodeRawKVBatchPayload([]commitlog.RawKVOperation{{
			Op:    commitlog.RawKVOpSetMaterializedRID,
			Key:   []byte("mk1"),
			Value: []byte("value-alpha"),
			RID:   rid,
		}})
		if err != nil {
			_ = w.Close()
			t.Fatal(err)
		}
		p2, err := commitlog.EncodeRawKVBatchPayload([]commitlog.RawKVOperation{{
			Op:    commitlog.RawKVOpSetMaterializedRID,
			Key:   []byte("mk2"),
			Value: []byte("value-beta-conflict"),
			RID:   rid,
		}})
		if err != nil {
			_ = w.Close()
			t.Fatal(err)
		}
		for _, env := range []commitlog.CommandEnvelope{
			{
				Version:         commitlog.CommandFrameVersionV2,
				LSN:             applied + 1,
				Kind:            commitlog.CommandKindRawKVBatch,
				Scope:           commitlog.CommandScopeRawKV,
				DurabilityClass: commitlog.CommandDurabilityDurable,
				PayloadFormat:   commitlog.PayloadFormatRawKVBatchV2,
				Payload:         p1,
			},
			{
				Version:         commitlog.CommandFrameVersionV2,
				LSN:             applied + 2,
				Kind:            commitlog.CommandKindRawKVBatch,
				Scope:           commitlog.CommandScopeRawKV,
				DurabilityClass: commitlog.CommandDurabilityDurable,
				PayloadFormat:   commitlog.PayloadFormatRawKVBatchV2,
				Payload:         p2,
			},
			encodeRawKVTestEnvelope(t, applied+3, commitlog.CommandDurabilityDurable, []byte("torn"), bytes.Repeat([]byte("M"), 128)),
		} {
			if err := w.AppendCommand(env); err != nil {
				_ = w.Close()
				t.Fatalf("AppendCommand(%d): %v", env.LSN, err)
			}
		}
		if err := w.Close(); err != nil {
			t.Fatalf("Close(seg10): %v", err)
		}
		info, err := os.Stat(seg10)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.Truncate(seg10, info.Size()-4); err != nil {
			t.Fatal(err)
		}
		seg10Before, _ := os.ReadFile(seg10)

		if _, err := InspectTerminalTornDurableWALRecord(opts); !errors.Is(err, ErrCommandWALConflictingValueLogRID) {
			t.Fatalf("Inspect(conflicting materialized RID) err=%v want ErrCommandWALConflictingValueLogRID", err)
		}
		backupPath := filepath.Join(t.TempDir(), "conflict-rid.bak")
		if _, err := DropTerminalTornDurableWALRecord(opts, backupPath); !errors.Is(err, ErrCommandWALConflictingValueLogRID) {
			t.Fatalf("Drop(conflicting materialized RID) err=%v want ErrCommandWALConflictingValueLogRID", err)
		}
		if _, err := os.Stat(backupPath); !os.IsNotExist(err) {
			t.Fatalf("refused conflicting-RID drop created backup file")
		}
		seg10After, _ := os.ReadFile(seg10)
		if !bytes.Equal(seg10Before, seg10After) {
			t.Fatalf("refused conflicting-RID drop mutated segment")
		}
	})
}

func TestEncryptedStreamWAL_TornTerminalDurableTail_ErrorAndExplicitDrop(t *testing.T) {
	dir := t.TempDir()
	key := bytes.Repeat([]byte{0x4b}, 32)
	kr, err := crypto.NewStaticKeyRing(1, map[uint32][]byte{1: key})
	if err != nil {
		t.Fatalf("NewStaticKeyRing: %v", err)
	}
	fc, err := crypto.NewFrameCipher(kr)
	if err != nil {
		t.Fatalf("NewFrameCipher: %v", err)
	}
	opts := Options{
		Dir:                          dir,
		Durability:                   DurabilityDurable,
		CommandWAL:                   true,
		JournalLanes:                 1,
		CommandWALSegmentTargetBytes: 1 << 20,
		EncryptionKeyRing:            kr,
	}
	database, err := Open(opts)
	if err != nil {
		t.Fatalf("Open(encrypted): %v", err)
	}
	if err := database.SetSync([]byte("enc-base"), []byte("enc-base-val")); err != nil {
		_ = database.Close()
		t.Fatalf("SetSync: %v", err)
	}
	if err := database.Checkpoint(); err != nil {
		_ = database.Close()
		t.Fatalf("Checkpoint: %v", err)
	}
	applied := database.meta.AppliedCommandLSN
	if err := database.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	if entries, err := os.ReadDir(WALDirPath(dir)); err == nil {
		for _, entry := range entries {
			if !entry.IsDir() && strings.HasPrefix(entry.Name(), "commit-") {
				_ = os.Remove(filepath.Join(WALDirPath(dir), entry.Name()))
			}
		}
	}
	ackLSN := applied + 1
	tornLSN := applied + 2
	segPath := filepath.Join(WALDirPath(dir), commitlog.CommandSegmentName(0, 10))
	w, err := commitlog.NewWriterWithOptions(segPath, commitlog.Options{
		Cipher:    fc,
		LaneID:    0,
		SegmentID: 10,
	})
	if err != nil {
		t.Fatalf("NewWriterWithOptions(encrypted): %v", err)
	}
	if err := w.AppendCommand(encodeRawKVTestEnvelope(t, ackLSN, commitlog.CommandDurabilityDurable, []byte("enc-wal-ack"), []byte("enc-wal-ack-val"))); err != nil {
		_ = w.Close()
		t.Fatalf("AppendCommand(ack): %v", err)
	}
	if err := w.Flush(); err != nil {
		_ = w.Close()
		t.Fatalf("Flush(ack): %v", err)
	}
	info1, err := os.Stat(segPath)
	if err != nil {
		_ = w.Close()
		t.Fatalf("Stat(ack): %v", err)
	}
	completeEnd := info1.Size()
	if err := w.AppendCommand(encodeRawKVTestEnvelope(t, tornLSN, commitlog.CommandDurabilityDurable, []byte("enc-wal-torn"), bytes.Repeat([]byte("E"), 256))); err != nil {
		_ = w.Close()
		t.Fatalf("AppendCommand(torn): %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close(encrypted writer): %v", err)
	}
	fullInfo, err := os.Stat(segPath)
	if err != nil {
		t.Fatalf("Stat(full): %v", err)
	}
	if err := os.Truncate(segPath, fullInfo.Size()-8); err != nil {
		t.Fatalf("Truncate(encrypted torn): %v", err)
	}
	tornImage, err := os.ReadFile(segPath)
	if err != nil {
		t.Fatalf("ReadFile(encrypted torn): %v", err)
	}

	// Open must return *CommandWALTornDurableTailError.
	if reopened, openErr := Open(opts); openErr == nil {
		_ = reopened.Close()
		t.Fatalf("Open(encrypted torn) unexpectedly succeeded")
	} else {
		var tornErr *CommandWALTornDurableTailError
		if !errors.Is(openErr, commitlog.ErrCorrupt) || !errors.As(openErr, &tornErr) || tornErr.LSN != tornLSN {
			t.Fatalf("Open(encrypted torn) err=%v want *CommandWALTornDurableTailError lsn=%d", openErr, tornLSN)
		}
	}

	plan, err := InspectTerminalTornDurableWALRecord(opts)
	if err != nil {
		t.Fatalf("Inspect(encrypted torn): %v", err)
	}
	if plan.LSN != tornLSN || plan.PhysicalStart != completeEnd || plan.PhysicalEnd != int64(len(tornImage)) {
		t.Fatalf("unexpected encrypted plan: %+v", plan)
	}

	backupPath := filepath.Join(t.TempDir(), "enc-torn.bak")
	res, err := DropTerminalTornDurableWALRecord(opts, backupPath)
	if err != nil {
		t.Fatalf("Drop(encrypted torn): %v", err)
	}
	if res.LSN != tornLSN || res.RemovedBytes != int64(len(tornImage))-completeEnd {
		t.Fatalf("unexpected encrypted drop result: %+v", res)
	}
	backupBytes, err := os.ReadFile(backupPath)
	if err != nil || !bytes.Equal(backupBytes, tornImage[completeEnd:]) {
		t.Fatalf("encrypted backup mismatch (err=%v)", err)
	}

	recovered, err := Open(opts)
	if err != nil {
		t.Fatalf("Open(encrypted) after drop: %v", err)
	}
	defer recovered.Close()
	if got, err := recovered.Get([]byte("enc-base")); err != nil || !bytes.Equal(got, []byte("enc-base-val")) {
		t.Fatalf("Get(enc-base)=%q err=%v want enc-base-val", got, err)
	}
	if got, err := recovered.Get([]byte("enc-wal-ack")); err != nil || !bytes.Equal(got, []byte("enc-wal-ack-val")) {
		t.Fatalf("Get(enc-wal-ack)=%q err=%v want enc-wal-ack-val", got, err)
	}
	if got, err := recovered.Get([]byte("enc-wal-torn")); err != nil || got != nil {
		t.Fatalf("Get(enc-wal-torn)=%q err=%v want nil", got, err)
	}
}

func TestPooledOpen_CoveredTornDurableFixedWALExtentFailsClosed(t *testing.T) {
	if !commitlog.FixedWALCreationSupported() {
		t.Skip("fixed-container publication is unsupported on this platform")
	}
	dir := t.TempDir()
	restoreAPFS := commitlog.UseFixedWALOnAPFSForTest(WALDirPath(dir))
	defer restoreAPFS()

	opts := Options{
		Dir:                          dir,
		Durability:                   DurabilityDurable,
		CommandWAL:                   true,
		JournalLanes:                 2,
		CommandWALSegmentTargetBytes: 4 << 20,
	}
	database, err := Open(opts)
	if err != nil {
		t.Fatalf("Open(2 lanes): %v", err)
	}
	for i := 0; i < 3; i++ {
		if err := database.SetSync([]byte{byte('a' + i)}, []byte("val")); err != nil {
			_ = database.Close()
			t.Fatalf("SetSync(%d): %v", i, err)
		}
	}
	if err := database.Checkpoint(); err != nil {
		_ = database.Close()
		t.Fatalf("Checkpoint: %v", err)
	}
	if err := database.CleanupCommandWALCoveredSegments(true); err != nil {
		_ = database.Close()
		t.Fatalf("CleanupCommandWALCoveredSegments: %v", err)
	}
	applied := database.meta.AppliedCommandLSN
	storeID := database.storeID
	if err := database.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Clear covered WAL segments so OpenCommandJournal assigns exact covered
	// LSNs (applied-1 and applied) in a fresh fixed WAL segment.
	if entries, err := os.ReadDir(WALDirPath(dir)); err == nil {
		for _, entry := range entries {
			if !entry.IsDir() && strings.HasPrefix(entry.Name(), "commit-") {
				_ = os.Remove(filepath.Join(WALDirPath(dir), entry.Name()))
			}
		}
	}

	// Write a fixed WAL segment on lane 0 with a covered torn durable extent
	// (LSN == applied, CommandDurabilityDurable).
	j, err := commitlog.OpenCommandJournal(WALDirPath(dir), commitlog.CommandJournalOptions{
		InitialLSN:         applied - 2,
		SegmentSeq:         20,
		SegmentTargetBytes: 4 << 20,
		StoreID:            storeID,
	})
	if err != nil {
		t.Fatalf("OpenCommandJournal: %v", err)
	}
	segPath := j.ActivePath()
	gotLSN1, err := j.AppendCommand(encodeRawKVTestEnvelope(t, 0, commitlog.CommandDurabilityDurable, []byte("cov-1"), []byte("v1")))
	if err != nil {
		_ = j.Close()
		t.Fatalf("AppendCommand(1): %v", err)
	}
	if gotLSN1 != applied-1 {
		_ = j.Close()
		t.Fatalf("gotLSN1=%d want %d", gotLSN1, applied-1)
	}
	if err := j.Sync(); err != nil {
		_ = j.Close()
		t.Fatalf("Sync(1): %v", err)
	}
	gotLSN2, err := j.AppendCommand(encodeRawKVTestEnvelope(t, 0, commitlog.CommandDurabilityDurable, []byte("cov-torn"), bytes.Repeat([]byte("C"), 256)))
	if err != nil {
		_ = j.Close()
		t.Fatalf("AppendCommand(2): %v", err)
	}
	if gotLSN2 != applied {
		_ = j.Close()
		t.Fatalf("gotLSN2=%d want %d (covered)", gotLSN2, applied)
	}
	if err := j.Sync(); err != nil {
		_ = j.Close()
		t.Fatalf("Sync(2): %v", err)
	}
	if err := j.Close(); err != nil {
		t.Fatalf("Close journal: %v", err)
	}
	tearLastFixedWALExtentZeroPayloadAndFooter(t, segPath)
	before, err := os.ReadFile(segPath)
	if err != nil {
		t.Fatalf("ReadFile torn covered fixed WAL: %v", err)
	}

	reopened, err := Open(opts)
	if err == nil {
		_ = reopened.Close()
		t.Fatalf("pooled Open() unexpectedly succeeded and auto-repaired a covered torn durable fixed-WAL extent")
	}
	if !errors.Is(err, commitlog.ErrCorrupt) {
		t.Fatalf("pooled Open() err=%v want commitlog.ErrCorrupt", err)
	}
	// Single-lane Open(), read-only Open(), and explicit Drop must all fail
	// closed on a covered torn durable fixed-WAL extent without mutation.
	singleOpts := opts
	singleOpts.JournalLanes = 1
	if singleDB, sErr := Open(singleOpts); sErr == nil {
		_ = singleDB.Close()
		t.Fatalf("single-lane Open() unexpectedly succeeded on covered torn durable fixed-WAL extent")
	} else if !errors.Is(sErr, commitlog.ErrCorrupt) {
		t.Fatalf("single-lane Open() err=%v want commitlog.ErrCorrupt", sErr)
	}
	roOpts := singleOpts
	roOpts.ReadOnly = true
	if roDB, roErr := Open(roOpts); roErr == nil {
		_ = roDB.Close()
		t.Fatalf("read-only Open() unexpectedly succeeded on covered torn durable fixed-WAL extent")
	} else if !errors.Is(roErr, commitlog.ErrCorrupt) {
		t.Fatalf("read-only Open() err=%v want commitlog.ErrCorrupt", roErr)
	}
	backupPath := filepath.Join(t.TempDir(), "covered-durable.bak")
	if _, dErr := DropTerminalTornDurableWALRecord(singleOpts, backupPath); !errors.Is(dErr, commitlog.ErrCorrupt) {
		t.Fatalf("Drop(covered torn durable extent) err=%v want commitlog.ErrCorrupt", dErr)
	}
	if _, statErr := os.Stat(backupPath); !os.IsNotExist(statErr) {
		t.Fatalf("refused covered-durable drop created backup file")
	}
	after, err := os.ReadFile(segPath)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatalf("covered torn durable fixed-WAL segment was mutated (err=%v)", err)
	}
}

func TestPrimaryArena_TornTerminalDurableTail_InspectAndDrop(t *testing.T) {
	dir := t.TempDir()
	opts := Options{
		Dir:                          dir,
		Durability:                   DurabilityDurable,
		CommandWAL:                   true,
		IndexPrimaryDirectory:        true,
		JournalLanes:                 1,
		CommandWALSegmentTargetBytes: 1 << 20,
	}
	database, err := Open(opts)
	if err != nil {
		t.Fatalf("Open(primary): %v", err)
	}
	if err := database.SetSync([]byte("primary-ack"), []byte("primary-val")); err != nil {
		_ = database.Close()
		t.Fatalf("SetSync: %v", err)
	}
	if err := database.Checkpoint(); err != nil {
		_ = database.Close()
		t.Fatalf("Checkpoint: %v", err)
	}
	applied := database.meta.AppliedCommandLSN
	if err := database.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	ackLSN := applied + 1
	tornLSN := applied + 2
	segPath := filepath.Join(WALDirPath(dir), commitlog.CommandSegmentName(0, 10))
	writeStreamSegmentWithTornTail(t, segPath, ackLSN, tornLSN, commitlog.CommandDurabilityDurable)

	plan, err := InspectTerminalTornDurableWALRecord(opts)
	if err != nil {
		t.Fatalf("InspectTerminalTornDurableWALRecord(primary): %v", err)
	}
	if plan.LSN != tornLSN || plan.DurableFrontier != ackLSN {
		t.Fatalf("unexpected primary plan: %+v", plan)
	}

	backupPath := filepath.Join(t.TempDir(), "primary-torn.bak")
	res, err := DropTerminalTornDurableWALRecord(opts, backupPath)
	if err != nil {
		t.Fatalf("DropTerminalTornDurableWALRecord(primary): %v", err)
	}
	if res.LSN != tornLSN {
		t.Fatalf("unexpected primary drop result: %+v", res)
	}

	recovered, err := Open(opts)
	if err != nil {
		t.Fatalf("Open(primary) after drop: %v", err)
	}
	defer recovered.Close()
	if got, err := recovered.Get([]byte("primary-ack")); err != nil || !bytes.Equal(got, []byte("primary-val")) {
		t.Fatalf("Get(primary-ack)=%q err=%v want primary-val", got, err)
	}
}

func TestFixedWALTDBWAL4_TornTerminalDurableTail_IgnoresStaleReuseBytes(t *testing.T) {
	if !commitlog.FixedWALCreationSupported() {
		t.Skip("fixed-container publication is unsupported on this platform")
	}
	dir := t.TempDir()
	restoreAPFS := commitlog.UseFixedWALOnAPFSForTest(WALDirPath(dir))
	defer restoreAPFS()

	opts := Options{
		Dir:                          dir,
		Durability:                   DurabilityDurable,
		CommandWAL:                   true,
		JournalLanes:                 1,
		CommandWALSegmentTargetBytes: 4 << 20,
	}
	database, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := database.SetSync([]byte("ack-index"), []byte("ack-index-val")); err != nil {
		_ = database.Close()
		t.Fatalf("SetSync: %v", err)
	}
	if err := database.Checkpoint(); err != nil {
		_ = database.Close()
		t.Fatalf("Checkpoint: %v", err)
	}
	appliedLSN := database.meta.AppliedCommandLSN
	if err := database.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Build a synthetic TDBWAL4 fixed WAL segment containing:
	//   - complete durable ackLSN = appliedLSN + 1 (current identity)
	//   - torn durable tornLSN = appliedLSN + 2 (current identity, stale footer)
	//   - stale higher-LSN extent (LSN 999) from an EARLIER reuse identity
	const capacity = int64(64 << 10)
	const headerSize = 4096
	const witnessSize = 96
	const align = 64
	alignUp := func(n int64) int64 { return (n + align - 1) &^ (align - 1) }

	buf := make([]byte, capacity)
	var idOld, idNew [16]byte
	for i := range idOld {
		idOld[i] = byte(0x11 + i)
		idNew[i] = byte(0x88 + i)
	}
	copy(buf[0:8], []byte{'T', 'D', 'B', 'W', 'A', 'L', 4, 0})
	copy(buf[8:24], idNew[:])
	binary.LittleEndian.PutUint64(buf[24:32], uint64(capacity))
	binary.LittleEndian.PutUint32(buf[32:36], crc.Checksum(buf[:32]))

	encodeRecord := func(env commitlog.CommandEnvelope) []byte {
		body, err := commitlog.EncodeCommandFrameV2(env)
		if err != nil {
			t.Fatalf("EncodeCommandFrameV2: %v", err)
		}
		rec := make([]byte, 8+len(body))
		binary.LittleEndian.PutUint32(rec[0:4], uint32(len(body)))
		binary.LittleEndian.PutUint32(rec[4:8], crc.Checksum(body))
		copy(rec[8:], body)
		return rec
	}
	writeExtent := func(id [16]byte, pos, logical int64, rec []byte, lsn uint64) int64 {
		footerOff := alignUp(pos + witnessSize + int64(len(rec)))
		end := footerOff + witnessSize
		extentCRC := crc.Checksum(rec)
		writeWitness := func(off int64, magic []byte) {
			w := buf[off : off+witnessSize]
			clear(w)
			copy(w[0:8], magic)
			copy(w[8:24], id[:])
			binary.LittleEndian.PutUint64(w[24:32], uint64(pos))
			binary.LittleEndian.PutUint64(w[32:40], uint64(logical))
			binary.LittleEndian.PutUint64(w[40:48], uint64(len(rec)))
			binary.LittleEndian.PutUint64(w[48:56], uint64(end))
			binary.LittleEndian.PutUint64(w[56:64], lsn)
			binary.LittleEndian.PutUint64(w[64:72], lsn)
			binary.LittleEndian.PutUint32(w[72:76], extentCRC)
			binary.LittleEndian.PutUint32(w[92:96], crc.Checksum(w[:92]))
		}
		writeWitness(pos, []byte{'T', 'D', 'B', 'E', 'X', 'T', 3, 0})
		copy(buf[pos+witnessSize:], rec)
		writeWitness(footerOff, []byte{'T', 'D', 'B', 'E', 'N', 'D', 3, 0})
		return end
	}

	ackLSN := appliedLSN + 1
	tornLSN := appliedLSN + 2
	rec1 := encodeRecord(encodeRawKVTestEnvelope(t, ackLSN, commitlog.CommandDurabilityDurable, []byte("ack-v4"), []byte("ack-v4-val")))
	ext1End := writeExtent(idNew, headerSize, 0, rec1, ackLSN)

	rec2 := encodeRecord(encodeRawKVTestEnvelope(t, tornLSN, commitlog.CommandDurabilityDurable, []byte("torn-v4"), bytes.Repeat([]byte("V"), 256)))
	ext2Pos := ext1End
	ext2End := writeExtent(idNew, ext2Pos, int64(len(rec1)), rec2, tornLSN)

	staleRec := encodeRecord(encodeRawKVTestEnvelope(t, 999, commitlog.CommandDurabilityDurable, []byte("stale"), []byte("stale-val")))
	writeExtent(idOld, ext2End, int64(len(rec1)+len(rec2)), staleRec, 999)

	// Tear ext2: keep start witness + 8-byte segmentHeader + 56-byte V2 header,
	// zero remaining payload, and overwrite footer with stale non-current-identity bytes.
	clear(buf[ext2Pos+witnessSize+8+56 : ext2End-witnessSize])
	copy(buf[ext2End-witnessSize:ext2End], bytes.Repeat([]byte{0x42}, witnessSize))

	segPath := filepath.Join(WALDirPath(dir), commitlog.CommandSegmentName(0, 10))
	if err := os.WriteFile(segPath, buf, 0o600); err != nil {
		t.Fatalf("WriteFile TDBWAL4: %v", err)
	}

	// Open must report *CommandWALTornDurableTailError (stale LSN 999 does NOT count).
	_, openErr := Open(opts)
	var tornErr *CommandWALTornDurableTailError
	if !errors.Is(openErr, commitlog.ErrCorrupt) || !errors.As(openErr, &tornErr) {
		t.Fatalf("Open(TDBWAL4) err=%v want *CommandWALTornDurableTailError", openErr)
	}
	if tornErr.LSN != tornLSN || tornErr.DurableFrontier != ackLSN {
		t.Fatalf("tornErr=%+v want lsn=%d frontier=%d", tornErr, tornLSN, ackLSN)
	}

	// Explicit drop succeeds despite stale reuse bytes from earlier identity,
	// and backs up the full replaced tail [ext2Pos, capacity) including stale
	// prior-identity bytes beyond ext2End.
	backupPath := filepath.Join(t.TempDir(), "tdbwal4-torn.bak")
	res, err := DropTerminalTornDurableWALRecord(opts, backupPath)
	if err != nil {
		t.Fatalf("DropTerminalTornDurableWALRecord(TDBWAL4): %v", err)
	}
	if !res.IsFixedWAL || res.LSN != tornLSN || res.PhysicalStart != ext2Pos || res.PhysicalEnd != capacity || res.RemovedBytes != capacity-ext2Pos {
		t.Fatalf("unexpected TDBWAL4 drop result: %+v want range %d..%d", res, ext2Pos, capacity)
	}
	backupBytes, err := os.ReadFile(backupPath)
	if err != nil {
		t.Fatalf("ReadFile TDBWAL4 backup: %v", err)
	}
	if !bytes.Equal(backupBytes, buf[ext2Pos:capacity]) {
		t.Fatalf("TDBWAL4 backup bytes mismatch: got %d bytes want %d", len(backupBytes), capacity-ext2Pos)
	}

	recovered, err := Open(opts)
	if err != nil {
		t.Fatalf("Open() after TDBWAL4 drop: %v", err)
	}
	defer recovered.Close()
	if got, err := recovered.Get([]byte("ack-v4")); err != nil || !bytes.Equal(got, []byte("ack-v4-val")) {
		t.Fatalf("Get(ack-v4)=%q err=%v want ack-v4-val", got, err)
	}
	if got, err := recovered.Get([]byte("torn-v4")); err != nil || got != nil {
		t.Fatalf("Get(torn-v4)=%q err=%v want nil", got, err)
	}
}
