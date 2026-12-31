package commitlog

import (
	"bufio"
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"treedb.dev/internal/crypto"
)

func makeWaveTestPayload(t *testing.T, idx int, size int) []byte {
	t.Helper()
	val := bytes.Repeat([]byte{byte('a' + (idx % 26))}, size)
	payload, err := EncodeRawKVSingleOperationPayload(RawKVOperation{
		Op:    RawKVOpSet,
		Key:   []byte{byte('k'), byte(idx >> 8), byte(idx)},
		Value: val,
	})
	if err != nil {
		t.Fatalf("encode payload %d: %v", idx, err)
	}
	return payload
}

func makeWaveTestItems(t *testing.T, count, valSize int, class CommandDurabilityClass) []CommandWaveItem {
	t.Helper()
	items := make([]CommandWaveItem, count)
	for i := 0; i < count; i++ {
		payload := makeWaveTestPayload(t, i, valSize)
		items[i] = CommandWaveItem{
			Env: CommandEnvelope{
				Version:         CommandFrameVersionV2,
				DurabilityClass: class,
				Kind:            CommandKindRawKVBatch,
				Scope:           CommandScopeRawKV,
				PayloadFormat:   PayloadFormatRawKVBatchV1,
				Payload:         payload,
			},
			TrustedPayload:        true,
			TrustedNoExternalRIDs: true,
			PayloadCRC:            ChecksumCommandPayload(payload),
			HasPayloadCRC:         true,
		}
	}
	return items
}

func openStreamCommandJournalForTest(t *testing.T, dir string, opts CommandJournalOptions) *CommandJournal {
	t.Helper()
	j, err := openCommandJournal(dir, opts, false)
	if err != nil {
		t.Fatalf("openStreamCommandJournalForTest: %v", err)
	}
	if j.writer.fixed != nil {
		// Force an empty explicit stream segment (fixedCapacity=0) so stream
		// writev tests run identically on ext4, tmpfs, XFS, overlay, and APFS.
		oldBudget := j.writer.fixedBudget
		oldSeq := j.writer.segmentSeq
		path := j.path
		if err := j.writer.Close(); err != nil {
			_ = j.owner.Close()
			t.Fatalf("close initial fixed writer: %v", err)
		}
		if err := os.Remove(path); err != nil {
			_ = j.owner.Close()
			t.Fatalf("remove initial fixed segment: %v", err)
		}
		sw, err := NewWriterWithOptions(path, Options{
			MaxSegmentSize:                  opts.MaxSegmentSize,
			BufferSize:                      opts.BufferSize,
			DeferredCommandBufferSize:       opts.DeferredCommandBufferSize,
			DeferredCommandBufferRetainSize: opts.DeferredCommandBufferRetainSize,
			Compress:                        opts.Compress,
			Cipher:                          opts.Cipher,
			LaneID:                          uint32(opts.Lane),
			SegmentID:                       uint32(oldSeq),
			StoreID:                         opts.StoreID,
		})
		if err != nil {
			_ = j.owner.Close()
			t.Fatalf("NewWriterWithOptions(explicit stream): %v", err)
		}
		sw.fixedBudget = oldBudget
		sw.segmentSeq = oldSeq
		sw.journalFileSync = &j.fileSync
		j.writer = sw
		j.syncAdvisoryActiveBytesLocked()
	}
	if j.writer.fixed != nil {
		_ = j.Close()
		t.Fatalf("expected stream writer, got fixed container")
	}
	return j
}

func TestCommitLog_WaveWritevRoundTripAndPartialFailure(t *testing.T) {
	t.Run("stream_m16_byte_identical_single_writev_zero_copy", func(t *testing.T) {
		dirWave := t.TempDir()
		dirSingle := t.TempDir()

		jWave := openStreamCommandJournalForTest(t, dirWave, CommandJournalOptions{})
		defer func() { _ = jWave.Close() }()

		jSingle := openStreamCommandJournalForTest(t, dirSingle, CommandJournalOptions{})
		defer func() { _ = jSingle.Close() }()

		const m = 16
		items := makeWaveTestItems(t, m, 256, CommandDurabilityRelaxed)

		var capturedCalls int
		var capturedPartsLen int
		var capturedPayloadPtrs []*byte
		jWave.writer.writevFn = func(f *os.File, parts [][]byte) (writevStats, error) {
			capturedCalls++
			capturedPartsLen = len(parts)
			capturedPayloadPtrs = make([]*byte, 0, m)
			for i := 0; i < m; i++ {
				if 2*i+1 < len(parts) && len(parts[2*i+1]) > 0 {
					capturedPayloadPtrs = append(capturedPayloadPtrs, &parts[2*i+1][0])
				}
			}
			return writevFull(f, parts)
		}

		var hookFirst, hookLast uint64
		res, err := jWave.AppendCommandWaveV2(items, false, func(firstLSN, lastLSN uint64, rotations []*CommandJournalStableRotation) error {
			hookFirst, hookLast = firstLSN, lastLSN
			if len(rotations) != 0 {
				t.Errorf("expected zero rotations, got %d", len(rotations))
			}
			return nil
		})
		if !NativeWritevSupported() {
			if !errors.Is(err, ErrCommandWaveFallback) || res.AssignedCount != 0 || jWave.owner.nextLSNValue(false) != 1 {
				t.Fatalf("!unix expected ErrCommandWaveFallback with 0 LSNs consumed: res=%+v err=%v nextLSN=%d",
					res, err, jWave.owner.nextLSNValue(false))
			}
			return
		}
		if err != nil {
			t.Fatalf("AppendCommandWaveV2: %v", err)
		}
		if res.AssignedCount != m || res.FirstLSN != 1 || res.LastLSN != m {
			t.Fatalf("unexpected result: %+v", res)
		}
		if hookFirst != 1 || hookLast != m {
			t.Fatalf("unexpected afterAppend range [%d,%d]", hookFirst, hookLast)
		}
		if capturedCalls != 1 {
			t.Fatalf("writev calls = %d, want 1", capturedCalls)
		}
		if capturedPartsLen != 2*m {
			t.Fatalf("writev parts = %d, want %d", capturedPartsLen, 2*m)
		}
		for i := 0; i < m; i++ {
			if capturedPayloadPtrs[i] != &items[i].Env.Payload[0] {
				t.Fatalf("member %d payload was copied (ptr=%p want=%p)", i, capturedPayloadPtrs[i], &items[i].Env.Payload[0])
			}
		}

		for i := 0; i < m; i++ {
			if _, err := jSingle.AppendCommand(items[i].Env); err != nil {
				t.Fatalf("single AppendCommand[%d]: %v", i, err)
			}
		}
		if err := jSingle.Flush(); err != nil {
			t.Fatalf("single Flush: %v", err)
		}

		waveBytes, err := os.ReadFile(jWave.Path())
		if err != nil {
			t.Fatalf("read wave segment: %v", err)
		}
		singleBytes, err := os.ReadFile(jSingle.Path())
		if err != nil {
			t.Fatalf("read single segment: %v", err)
		}
		if !bytes.Equal(waveBytes, singleBytes) {
			t.Fatalf("wave segment bytes (%d) differ from sequential single appends (%d)", len(waveBytes), len(singleBytes))
		}
		if jWave.writer.writtenFileBytes != int64(len(waveBytes)) {
			t.Fatalf("writtenFileBytes = %d, want %d", jWave.writer.writtenFileBytes, len(waveBytes))
		}

		waveFrames, err := ScanCommandFramesV2(jWave.Path(), Options{})
		if err != nil {
			t.Fatalf("ScanCommandFramesV2(wave): %v", err)
		}
		singleFrames, err := ScanCommandFramesV2(jSingle.Path(), Options{})
		if err != nil {
			t.Fatalf("ScanCommandFramesV2(single): %v", err)
		}
		if len(waveFrames) != m || len(singleFrames) != m {
			t.Fatalf("frame count mismatch: wave=%d single=%d want=%d", len(waveFrames), len(singleFrames), m)
		}
		for i := 0; i < m; i++ {
			if waveFrames[i].LSN != singleFrames[i].LSN || !bytes.Equal(waveFrames[i].Payload, singleFrames[i].Payload) {
				t.Fatalf("frame %d mismatch", i)
			}
		}
	})

	t.Run("stream_iov_max_chunking", func(t *testing.T) {
		if !NativeWritevSupported() {
			return
		}
		dir := t.TempDir()
		j := openStreamCommandJournalForTest(t, dir, CommandJournalOptions{})
		defer func() { _ = j.Close() }()

		const m = 520 // 2*m = 1040 > IOV_MAX (1024) -> 2 writev calls
		items := makeWaveTestItems(t, m, 32, CommandDurabilityRelaxed)
		var calls int
		j.writer.writevFn = func(f *os.File, parts [][]byte) (writevStats, error) {
			calls++
			if len(parts) > maxWritevIOVec {
				t.Errorf("writev chunk len=%d exceeds IOV_MAX cap %d", len(parts), maxWritevIOVec)
			}
			return writevFull(f, parts)
		}

		res, err := j.AppendCommandWaveV2(items, false, nil)
		if err != nil {
			t.Fatalf("AppendCommandWaveV2(m=%d): %v", m, err)
		}
		if res.AssignedCount != m || res.FirstLSN != 1 || res.LastLSN != m {
			t.Fatalf("unexpected result: %+v", res)
		}
		if calls != 2 {
			t.Fatalf("writev calls = %d, want 2", calls)
		}

		frames, err := ScanCommandFramesV2(j.Path(), Options{})
		if err != nil {
			t.Fatalf("ScanCommandFramesV2: %v", err)
		}
		if len(frames) != m {
			t.Fatalf("scanned %d frames, want %d", len(frames), m)
		}
		for i := 0; i < m; i++ {
			if frames[i].LSN != uint64(i+1) || !bytes.Equal(frames[i].Payload, items[i].Env.Payload) {
				t.Fatalf("frame %d mismatch", i)
			}
		}
	})

	t.Run("stream_partial_writev_truncates_and_poisons", func(t *testing.T) {
		if !NativeWritevSupported() {
			return
		}
		dir := t.TempDir()
		j := openStreamCommandJournalForTest(t, dir, CommandJournalOptions{})
		defer func() { _ = j.Close() }()

		// Seed one good frame and flush it so pre-wave size is non-zero.
		seedPayload := makeWaveTestPayload(t, 0, 128)
		seedLSN, err := j.AppendCommand(CommandEnvelope{
			Version:         CommandFrameVersionV2,
			DurabilityClass: CommandDurabilityRelaxed,
			Kind:            CommandKindRawKVBatch,
			Scope:           CommandScopeRawKV,
			PayloadFormat:   PayloadFormatRawKVBatchV1,
			Payload:         seedPayload,
		})
		if err != nil || seedLSN != 1 {
			t.Fatalf("seed AppendCommand: lsn=%d err=%v", seedLSN, err)
		}
		if err := j.Flush(); err != nil {
			t.Fatalf("seed Flush: %v", err)
		}
		goodSize := j.writer.size

		const m = 8
		items := makeWaveTestItems(t, m, 256, CommandDurabilityRelaxed)
		injectedErr := errors.New("injected mid-writev EIO")
		j.writer.writevFn = func(f *os.File, parts [][]byte) (writevStats, error) {
			// Write frame 0 completely plus half of frame 1 header, then fail.
			partial := append([]byte(nil), parts[0]...)
			partial = append(partial, parts[1]...)
			partial = append(partial, parts[2][:len(parts[2])/2]...)
			n, _ := f.Write(partial)
			return writevStats{syscalls: 1, bytes: uint64(max(n, 0))}, injectedErr
		}

		res, err := j.AppendCommandWaveV2(items, false, nil)
		if !errors.Is(err, injectedErr) {
			t.Fatalf("err = %v, want %v", err, injectedErr)
		}
		if res.AssignedCount != m || res.FirstLSN != 2 || res.LastLSN != 1+m {
			t.Fatalf("unexpected partial-write result: %+v", res)
		}
		if j.writer.commandErr == nil {
			t.Fatalf("expected writer.commandErr to be poisoned")
		}
		info, statErr := os.Stat(j.Path())
		if statErr != nil {
			t.Fatalf("stat: %v", statErr)
		}
		if info.Size() != goodSize {
			t.Fatalf("file size after partial writev = %d, want truncated to %d", info.Size(), goodSize)
		}
		// Subsequent append must fail closed.
		if _, err := j.AppendCommand(items[0].Env); err == nil {
			t.Fatalf("expected subsequent append to fail closed after poisoned writev")
		}
	})

	t.Run("pre_lsn_validation_and_fallbacks", func(t *testing.T) {
		if !NativeWritevSupported() {
			return
		}
		dir := t.TempDir()
		j := openStreamCommandJournalForTest(t, dir, CommandJournalOptions{
			SegmentTargetBytes: 1024,
		})
		defer func() { _ = j.Close() }()

		// Invalid member k > 0 (pre-assigned LSN) must reject with AssignedCount == 0.
		badItems := makeWaveTestItems(t, 4, 64, CommandDurabilityRelaxed)
		badItems[2].Env.LSN = 99
		res, err := j.AppendCommandWaveV2(badItems, false, nil)
		if err == nil || res.AssignedCount != 0 {
			t.Fatalf("expected pre-LSN reject: res=%+v err=%v", res, err)
		}
		if got := j.owner.nextLSNValue(false); got != 1 {
			t.Fatalf("nextLSN = %d, want 1 (zero LSNs consumed)", got)
		}

		// Segment boundary crossing must return ErrCommandWaveFallback with AssignedCount == 0.
		seed := makeWaveTestItems(t, 1, 512, CommandDurabilityRelaxed)
		if _, err := j.AppendCommand(seed[0].Env); err != nil {
			t.Fatalf("seed: %v", err)
		}
		if err := j.Flush(); err != nil {
			t.Fatalf("flush: %v", err)
		}
		bigWave := makeWaveTestItems(t, 4, 256, CommandDurabilityRelaxed)
		res, err = j.AppendCommandWaveV2(bigWave, false, nil)
		if !errors.Is(err, ErrCommandWaveFallback) || res.AssignedCount != 0 {
			t.Fatalf("expected segment-boundary fallback: res=%+v err=%v", res, err)
		}
		if got := j.owner.nextLSNValue(false); got != 2 {
			t.Fatalf("nextLSN = %d, want 2", got)
		}

		// Encryption-at-rest must return ErrCommandWaveFallback with AssignedCount == 0.
		encDir := t.TempDir()
		var key [32]byte
		if _, err := rand.Read(key[:]); err != nil {
			t.Fatalf("rand key: %v", err)
		}
		ring, err := crypto.NewSingleKeyRing(1, key[:])
		if err != nil {
			t.Fatalf("NewSingleKeyRing: %v", err)
		}
		cipher, err := crypto.NewFrameCipher(ring)
		if err != nil {
			t.Fatalf("NewFrameCipher: %v", err)
		}
		jEnc := openStreamCommandJournalForTest(t, encDir, CommandJournalOptions{
			Cipher: cipher,
		})
		defer func() { _ = jEnc.Close() }()
		encItems := makeWaveTestItems(t, 4, 64, CommandDurabilityRelaxed)
		res, err = jEnc.AppendCommandWaveV2(encItems, false, nil)
		if !errors.Is(err, ErrCommandWaveFallback) || res.AssignedCount != 0 {
			t.Fatalf("expected cipher fallback: res=%+v err=%v", res, err)
		}

		// Empty segment where cumulative wave bytes exceed SegmentTargetBytes must
		// return ErrCommandWaveFallback pre-LSN (only frame 0 may exceed target).
		emptyDir := t.TempDir()
		jEmpty := openStreamCommandJournalForTest(t, emptyDir, CommandJournalOptions{
			SegmentTargetBytes: 1024,
		})
		defer func() { _ = jEmpty.Close() }()
		crossItems := makeWaveTestItems(t, 2, 600, CommandDurabilityRelaxed)
		res, err = jEmpty.AppendCommandWaveV2(crossItems, false, nil)
		if !errors.Is(err, ErrCommandWaveFallback) || res.AssignedCount != 0 {
			t.Fatalf("expected empty-segment crossing fallback: res=%+v err=%v", res, err)
		}
		if got := jEmpty.owner.nextLSNValue(false); got != 1 {
			t.Fatalf("empty-segment nextLSN = %d, want 1", got)
		}

		// Non-empty pendingStableRotations must fall back pre-LSN without
		// consuming LSNs or invoking the wave hook.
		rotDir := t.TempDir()
		jRot := openStreamCommandJournalForTest(t, rotDir, CommandJournalOptions{
			CaptureStableResources: true,
		})
		defer func() { _ = jRot.Close() }()
		jRot.pendingStableRotations = append(jRot.pendingStableRotations, &CommandJournalStableRotation{})
		rotItems := makeWaveTestItems(t, 2, 64, CommandDurabilityRelaxed)
		hookCalled := false
		res, err = jRot.AppendCommandWaveV2(rotItems, false, func(uint64, uint64, []*CommandJournalStableRotation) error {
			hookCalled = true
			return nil
		})
		jRot.pendingStableRotations = nil
		if !errors.Is(err, ErrCommandWaveFallback) || res.AssignedCount != 0 || hookCalled {
			t.Fatalf("expected pendingStableRotations fallback: res=%+v err=%v hookCalled=%v", res, err, hookCalled)
		}
		if got := jRot.owner.nextLSNValue(false); got != 1 {
			t.Fatalf("rot journal nextLSN = %d, want 1", got)
		}
	})

	t.Run("bulk_stream_mixed_wave_return_threshold_and_trailing_streak", func(t *testing.T) {
		if !NativeWritevSupported() {
			return
		}
		if !FixedWALCreationSupported() {
			t.Skip("fixed-container WAL unsupported on this platform")
		}
		// (a) Streak one below threshold + [small, large] must return
		//     ErrCommandWaveFallback pre-LSN without mutating streak or LSNs.
		dirA := t.TempDir()
		jA := openStreamCommandJournalForTest(t, dirA, CommandJournalOptions{})
		defer func() { _ = jA.Close() }()
		jA.writer.containerSelection.bulkStream = true
		jA.writer.fixedBudget = fixedWALDefaultCapacity
		seed := makeWaveTestItems(t, 1, 64, CommandDurabilityRelaxed)
		if _, err := jA.AppendCommand(seed[0].Env); err != nil {
			t.Fatalf("seed jA: %v", err)
		}
		if err := jA.Flush(); err != nil {
			t.Fatalf("flush jA: %v", err)
		}
		jA.bulkStreamSmallPointStreak = bulkStreamSmallPointReturnThreshold - 1
		smallPayload := makeWaveTestPayload(t, 1, 64)
		largePayload := makeWaveTestPayload(t, 2, fixedWALBulkStreamMinIncoming)
		mixedA := []CommandWaveItem{
			{
				Env: CommandEnvelope{
					Version:         CommandFrameVersionV2,
					DurabilityClass: CommandDurabilityRelaxed,
					Kind:            CommandKindRawKVBatch,
					Scope:           CommandScopeRawKV,
					PayloadFormat:   PayloadFormatRawKVBatchV1,
					Payload:         smallPayload,
				},
				TrustedPayload:        true,
				TrustedNoExternalRIDs: true,
			},
			{
				Env: CommandEnvelope{
					Version:         CommandFrameVersionV2,
					DurabilityClass: CommandDurabilityRelaxed,
					Kind:            CommandKindRawKVBatch,
					Scope:           CommandScopeRawKV,
					PayloadFormat:   PayloadFormatRawKVBatchV1,
					Payload:         largePayload,
				},
				TrustedPayload:        true,
				TrustedNoExternalRIDs: true,
			},
		}
		resA, err := jA.AppendCommandWaveV2(mixedA, false, nil)
		if !errors.Is(err, ErrCommandWaveFallback) || resA.AssignedCount != 0 {
			t.Fatalf("expected mixed small+large fallback: res=%+v err=%v", resA, err)
		}
		if jA.bulkStreamSmallPointStreak != bulkStreamSmallPointReturnThreshold-1 {
			t.Fatalf("streak mutated on fallback: got %d want %d", jA.bulkStreamSmallPointStreak, bulkStreamSmallPointReturnThreshold-1)
		}
		if got := jA.owner.nextLSNValue(false); got != 2 {
			t.Fatalf("jA nextLSN = %d, want 2", got)
		}

		// (a2) deferFixedFlush=true makes relaxed-on-wire non-relaxed for rotation,
		//      so even with a pending bulk-return ahead slot, threshold falls back.
		jA.fixedAhead = &fixedWALAheadSlot{fromBulkStream: true, signal: make(chan struct{})}
		resA2, err := jA.AppendCommandWaveV2(mixedA, true, nil)
		if !errors.Is(err, ErrCommandWaveFallback) || resA2.AssignedCount != 0 {
			t.Fatalf("expected deferFixedFlush fallback behind pending bulk ahead: res=%+v err=%v", resA2, err)
		}
		if jA.fixedAhead.cancelled {
			t.Fatalf("pending bulk ahead must not be cancelled on pre-LSN fallback")
		}

		// (b) [large, small, small] succeeds, preserves trailing streak=2, and
		//     cancels any invalidated bulk-return fixedAhead slot.
		mixedB := []CommandWaveItem{
			mixedA[1],
			mixedA[0],
			mixedA[0],
		}
		jA.bulkStreamSmallPointStreak = 5
		slot := &fixedWALAheadSlot{fromBulkStream: true, signal: make(chan struct{})}
		jA.fixedAhead = slot
		resB, err := jA.AppendCommandWaveV2(mixedB, false, nil)
		if err != nil {
			t.Fatalf("AppendCommandWaveV2(large, small, small): %v", err)
		}
		if resB.AssignedCount != 3 || resB.FirstLSN != 2 || resB.LastLSN != 4 {
			t.Fatalf("unexpected resB: %+v", resB)
		}
		if jA.bulkStreamSmallPointStreak != 2 {
			t.Fatalf("trailing streak = %d, want 2", jA.bulkStreamSmallPointStreak)
		}
		if !slot.cancelled {
			t.Fatalf("expected bulk-return fixedAhead slot to be cancelled after large frame")
		}
		jA.fixedAhead = nil
	})

	t.Run("store_id_header_and_successor_prep_error_and_lookahead", func(t *testing.T) {
		if !NativeWritevSupported() {
			return
		}
		// (a) StoreID header (24B) counted on fresh empty stream: two frames
		//     whose encoded sizes total exactly SegmentTargetBytes must fall back.
		sidDir := t.TempDir()
		jSID := openStreamCommandJournalForTest(t, sidDir, CommandJournalOptions{
			StoreID: 42,
		})
		defer func() { _ = jSID.Close() }()
		two := makeWaveTestItems(t, 2, 128, CommandDurabilityRelaxed)
		var exactWave int64
		for i := range two {
			p, err := prepareCommandFrameV2EncodingWithTrustOptions(CommandEnvelope{
				Version:         CommandFrameVersionV2,
				DurabilityClass: two[i].Env.DurabilityClass,
				LSN:             1,
				Kind:            two[i].Env.Kind,
				Scope:           two[i].Env.Scope,
				PayloadFormat:   two[i].Env.PayloadFormat,
				Payload:         two[i].Env.Payload,
			}, two[i].TrustedPayload, two[i].TrustedNoExternalRIDs)
			if err != nil {
				t.Fatalf("prepare[%d]: %v", i, err)
			}
			exactWave += int64(segmentHeaderSize + p.total)
		}
		jSID.segmentTargetBytes = exactWave
		res, err := jSID.AppendCommandWaveV2(two, false, nil)
		if !errors.Is(err, ErrCommandWaveFallback) || res.AssignedCount != 0 {
			t.Fatalf("expected StoreID exact-boundary fallback: res=%+v err=%v", res, err)
		}
		if got := jSID.owner.nextLSNValue(false); got != 1 {
			t.Fatalf("jSID nextLSN = %d, want 1", got)
		}

		// (b) Completed fixedWALAhead prep error rejects pre-LSN without reserving.
		prepErr := errors.New("injected fixed-WAL ahead prep error")
		jSID.segmentTargetBytes = 0
		jSID.fixedAheadErr = prepErr
		res, err = jSID.AppendCommandWaveV2(two, false, nil)
		if !errors.Is(err, prepErr) || res.AssignedCount != 0 {
			t.Fatalf("expected fixedAheadErr pre-LSN reject: res=%+v err=%v", res, err)
		}
		if got := jSID.owner.nextLSNValue(false); got != 1 {
			t.Fatalf("jSID nextLSN after prep err = %d, want 1", got)
		}

		// (c) Accepted wave on bulkStream crossing ahead-start threshold triggers
		//     bulk-return lookahead (maybeStartFixedWALAheadLocked), including when
		//     ActiveBytes() < SegmentTargetBytes <= ActiveBytes()+lastTotal (no
		//     double-counting of the final frame).
		if !FixedWALCreationSupported() {
			return
		}
		laDir := t.TempDir()
		jLA := openStreamCommandJournalForTest(t, laDir, CommandJournalOptions{
			SegmentTargetBytes: exactWave + 1,
		})
		defer func() {
			jLA.mu.Lock()
			if jLA.fixedAhead != nil {
				jLA.cancelFixedWALAheadLocked()
				done := jLA.fixedAhead.initDone
				jLA.mu.Unlock()
				if done != nil {
					<-done
				}
			} else {
				jLA.mu.Unlock()
			}
			_ = jLA.Close()
		}()
		jLA.writer.containerSelection.ext4Stream = false
		jLA.writer.containerSelection.bulkStream = true
		jLA.writer.fixedBudget = fixedWALDefaultCapacity
		jLA.bulkStreamSmallPointStreak = bulkStreamSmallPointAheadStartThreshold - 2
		res, err = jLA.AppendCommandWaveV2(two, false, nil)
		if err != nil || res.AssignedCount != 2 {
			t.Fatalf("AppendCommandWaveV2(lookahead): res=%+v err=%v", res, err)
		}
		if jLA.bulkStreamSmallPointStreak != bulkStreamSmallPointAheadStartThreshold {
			t.Fatalf("streak = %d, want %d", jLA.bulkStreamSmallPointStreak, bulkStreamSmallPointAheadStartThreshold)
		}
		if jLA.fixedAhead == nil || !jLA.fixedAhead.fromBulkStream {
			t.Fatalf("expected accepted wave to trigger fromBulkStream fixed-WAL lookahead")
		}
	})

	t.Run("fixed_wal_wave_round_trip_and_capacity_fallback", func(t *testing.T) {
		if !FixedWALCreationSupported() {
			t.Skip("fixed-container WAL unsupported on this platform")
		}
		dir := t.TempDir()
		fixedPath := filepath.Join(dir, CommandSegmentName(0, 1))
		// Pre-create fixed container directly so this test exercises fixed_wal on
		// both Linux and APFS/Darwin test hosts when supported.
		fw, err := NewFixedWriterWithCapacity(fixedPath, fixedWALDefaultCapacity)
		if err != nil {
			t.Fatalf("NewFixedWriterWithCapacity: %v", err)
		}
		if err := fw.Close(); err != nil {
			t.Fatalf("close initial fixed writer: %v", err)
		}
		j, err := OpenCommandJournal(dir, CommandJournalOptions{})
		if err != nil {
			t.Fatalf("OpenCommandJournal: %v", err)
		}
		defer func() { _ = j.Close() }()
		if j.writer.fixed == nil {
			t.Fatalf("expected fixed writer on pre-created fixed container")
		}

		const m = 8
		items := makeWaveTestItems(t, m, 256, CommandDurabilityRelaxed)
		res, err := j.AppendCommandWaveV2(items, true, nil)
		if err != nil {
			t.Fatalf("AppendCommandWaveV2(fixed defer): %v", err)
		}
		if res.AssignedCount != m || res.FirstLSN != 1 || res.LastLSN != m || !res.FixedFlushDeferred {
			t.Fatalf("unexpected fixed wave result: %+v", res)
		}
		if err := j.Flush(); err != nil {
			t.Fatalf("Flush: %v", err)
		}
		frames, err := ScanCommandFramesV2(j.Path(), Options{})
		if err != nil {
			t.Fatalf("ScanCommandFramesV2(fixed): %v", err)
		}
		if len(frames) != m {
			t.Fatalf("scanned %d frames, want %d", len(frames), m)
		}
		for i := 0; i < m; i++ {
			if frames[i].LSN != uint64(i+1) || !bytes.Equal(frames[i].Payload, items[i].Env.Payload) {
				t.Fatalf("fixed frame %d mismatch", i)
			}
		}

		// Oversized wave that cannot fit remaining fixed capacity must fall back pre-LSN.
		huge := makeWaveTestItems(t, 2, fixedWALDefaultCapacity, CommandDurabilityRelaxed)
		res, err = j.AppendCommandWaveV2(huge, true, nil)
		if !errors.Is(err, ErrCommandWaveFallback) || res.AssignedCount != 0 {
			t.Fatalf("expected fixed capacity fallback: res=%+v err=%v", res, err)
		}
		if got := j.owner.nextLSNValue(false); got != m+1 {
			t.Fatalf("nextLSN = %d, want %d", got, m+1)
		}
	})

	t.Run("nil_rawkv_payload_discards_caller_crc", func(t *testing.T) {
		if !NativeWritevSupported() {
			return
		}
		dir := t.TempDir()
		j := openStreamCommandJournalForTest(t, dir, CommandJournalOptions{})
		defer func() { _ = j.Close() }()

		items := []CommandWaveItem{
			{
				Env: CommandEnvelope{
					Version:         CommandFrameVersionV2,
					DurabilityClass: CommandDurabilityRelaxed,
					Kind:            CommandKindRawKVBatch,
					Scope:           CommandScopeRawKV,
					PayloadFormat:   PayloadFormatRawKVBatchV1,
					Payload:         nil,
				},
				PayloadCRC:    0xdeadbeef,
				HasPayloadCRC: true,
			},
			makeWaveTestItems(t, 1, 64, CommandDurabilityRelaxed)[0],
		}
		res, err := j.AppendCommandWaveV2(items, false, nil)
		if err != nil || res.AssignedCount != 2 {
			t.Fatalf("AppendCommandWaveV2(nil rawkv + bad crc): res=%+v err=%v", res, err)
		}
		frames, err := ScanCommandFramesV2(j.Path(), Options{})
		if err != nil {
			t.Fatalf("ScanCommandFramesV2: %v", err)
		}
		if len(frames) != 2 {
			t.Fatalf("scanned %d frames, want 2", len(frames))
		}
		wantPayload, err := EncodeRawKVBatchPayload(nil)
		if err != nil {
			t.Fatalf("EncodeRawKVBatchPayload(nil): %v", err)
		}
		if !bytes.Equal(frames[0].Payload, wantPayload) {
			t.Fatalf("frame 0 payload mismatch: got %x want %x", frames[0].Payload, wantPayload)
		}
	})

	t.Run("fixed_wal_large_then_small_wave_triggers_lookahead", func(t *testing.T) {
		if !FixedWALCreationSupported() {
			t.Skip("fixed-container WAL unsupported on this platform")
		}
		dir := t.TempDir()
		fixedPath := filepath.Join(dir, CommandSegmentName(0, 1))
		fw, err := NewFixedWriterWithCapacity(fixedPath, fixedWALDefaultCapacity)
		if err != nil {
			t.Fatalf("NewFixedWriterWithCapacity: %v", err)
		}
		if err := fw.Close(); err != nil {
			t.Fatalf("close initial fixed writer: %v", err)
		}
		j, err := OpenCommandJournal(dir, CommandJournalOptions{AllowFixedOnAPFS: true})
		if err != nil {
			t.Fatalf("OpenCommandJournal: %v", err)
		}
		defer func() {
			j.mu.Lock()
			if j.fixedAhead != nil {
				j.cancelFixedWALAheadLocked()
				done := j.fixedAhead.initDone
				j.mu.Unlock()
				if done != nil {
					<-done
				}
			} else {
				j.mu.Unlock()
			}
			_ = j.Close()
		}()
		if j.writer.fixed == nil {
			t.Fatalf("expected fixed writer")
		}
		large := makeWaveTestItems(t, 1, 1280<<10, CommandDurabilityDurable)[0]
		small := makeWaveTestItems(t, 1, 64, CommandDurabilityDurable)[0]
		res, err := j.AppendCommandWaveV2([]CommandWaveItem{large, small}, false, nil)
		if err != nil || res.AssignedCount != 2 {
			t.Fatalf("AppendCommandWaveV2(large+small): res=%+v err=%v", res, err)
		}
		j.mu.Lock()
		ahead := j.fixedAhead
		occ := j.writer.fixed.physical - fixedWALHeaderSize
		thresh := fixedWALAheadOccupancyThreshold(j.writer.fixed.capacity)
		j.mu.Unlock()
		if occ >= thresh {
			t.Fatalf("test setup expected occupancy %d < durable threshold %d", occ, thresh)
		}
		if ahead == nil {
			t.Fatalf("expected large-then-small wave below occupancy threshold to trigger fixed-WAL lookahead")
		}
	})

	t.Run("stream_wave_scratch_zero_allocs_and_cleared", func(t *testing.T) {
		dir := t.TempDir()
		j := openStreamCommandJournalForTest(t, dir, CommandJournalOptions{})
		defer func() { _ = j.Close() }()

		const m = 8
		items := makeWaveTestItems(t, m, 256, CommandDurabilityRelaxed)
		plans := make([]commandFrameV2Encoding, m)
		for i := range items {
			env := items[i].Env
			env.LSN = uint64(i + 1)
			p, err := prepareCommandFrameV2EncodingWithTrustOptions(env, items[i].TrustedPayload, items[i].TrustedNoExternalRIDs)
			if err != nil {
				t.Fatalf("prepare[%d]: %v", i, err)
			}
			plans[i] = p
		}
		var sawPartsLen int
		j.writer.writevFn = func(_ *os.File, parts [][]byte) (writevStats, error) {
			sawPartsLen = len(parts)
			var total uint64
			for _, p := range parts {
				total += uint64(len(p))
			}
			return writevStats{syscalls: 1, bytes: total}, nil
		}
		// Warm writer-owned scratch once.
		if err := j.writer.appendStreamCommandV2Wave(plans); err != nil {
			t.Fatalf("warmup appendStreamCommandV2Wave: %v", err)
		}
		if sawPartsLen != 2*m {
			t.Fatalf("writev parts len = %d, want %d", sawPartsLen, 2*m)
		}
		for i, p := range j.writer.wavePartsScratch[:2*m] {
			if p != nil {
				t.Fatalf("wavePartsScratch[%d] not cleared after writev", i)
			}
		}
		allocs := testing.AllocsPerRun(50, func() {
			if err := j.writer.appendStreamCommandV2Wave(plans); err != nil {
				t.Fatalf("appendStreamCommandV2Wave: %v", err)
			}
		})
		if allocs != 0 {
			t.Fatalf("appendStreamCommandV2Wave allocs/op = %v, want 0", allocs)
		}
	})

	t.Run("store_id_partial_flush_no_extend", func(t *testing.T) {
		if !NativeWritevSupported() {
			return
		}
		dir := t.TempDir()
		j := openStreamCommandJournalForTest(t, dir, CommandJournalOptions{StoreID: 42})
		path := j.Path()

		simErr := errors.New("simulated short StoreID write")
		j.writer.bw = bufio.NewWriterSize(&partialStoreIDWriter{
			f:     j.writer.f,
			limit: segmentHeaderSize + len(fixedWALStoreIDMagic), // 16B: header + magic, missing 8B StoreID
			err:   simErr,
		}, 64)

		items := makeWaveTestItems(t, 2, 64, CommandDurabilityRelaxed)
		res, err := j.AppendCommandWaveV2(items, false, nil)
		if !errors.Is(err, simErr) {
			t.Fatalf("expected %v, got res=%+v err=%v", simErr, res, err)
		}
		if res.AssignedCount != 2 {
			t.Fatalf("assigned = %d, want 2", res.AssignedCount)
		}
		info, statErr := os.Stat(path)
		if statErr != nil {
			t.Fatalf("stat segment: %v", statErr)
		}
		if info.Size() != 0 {
			t.Fatalf("segment size = %d after partial StoreID flush, want 0 (must not extend torn StoreID to 24B)", info.Size())
		}
		_ = j.Close()

		// Reopening must succeed without ErrCorrupt.
		reopened, err := OpenCommandJournal(dir, CommandJournalOptions{StoreID: 42})
		if err != nil {
			t.Fatalf("reopen after partial StoreID rollback: %v", err)
		}
		_ = reopened.Close()
		frames, err := ScanCommandFramesV2(path, Options{})
		if err != nil {
			t.Fatalf("ScanCommandFramesV2 after partial StoreID rollback: %v", err)
		}
		if len(frames) != 0 {
			t.Fatalf("expected 0 recovered frames, got %d", len(frames))
		}
	})

	t.Run("pre_wave_short_flush_no_extend", func(t *testing.T) {
		if !NativeWritevSupported() {
			return
		}
		dir := t.TempDir()
		j := openStreamCommandJournalForTest(t, dir, CommandJournalOptions{})
		path := j.Path()

		// Inject a short writer beneath w.bw, then buffer a normal command frame
		// (advancing w.size before bytes reach disk).
		simErr := errors.New("simulated short pre-wave flush")
		j.writer.bw = bufio.NewWriterSize(&partialStoreIDWriter{
			f:     j.writer.f,
			limit: 16,
			err:   simErr,
		}, 4096)
		prior := makeWaveTestItems(t, 1, 64, CommandDurabilityRelaxed)[0]
		priorEnv := prior.Env
		priorEnv.LSN = 1
		if err := j.writer.AppendCommandV2(priorEnv); err != nil {
			t.Fatalf("buffer prior frame: %v", err)
		}
		if j.writer.bw.Buffered() == 0 || j.writer.size <= 0 {
			t.Fatalf("expected prior frame buffered (buffered=%d size=%d)", j.writer.bw.Buffered(), j.writer.size)
		}

		items := makeWaveTestItems(t, 2, 64, CommandDurabilityRelaxed)
		res, err := j.AppendCommandWaveV2(items, false, nil)
		if !errors.Is(err, simErr) {
			t.Fatalf("expected %v, got res=%+v err=%v", simErr, res, err)
		}
		info, statErr := os.Stat(path)
		if statErr != nil {
			t.Fatalf("stat segment: %v", statErr)
		}
		if info.Size() != 0 {
			t.Fatalf("segment size = %d after short pre-wave flush, want 0 (must not zero-extend)", info.Size())
		}
		_ = j.Close()

		reopened, err := OpenCommandJournal(dir, CommandJournalOptions{})
		if err != nil {
			t.Fatalf("reopen after short pre-wave flush rollback: %v", err)
		}
		_ = reopened.Close()
		frames, err := ScanCommandFramesV2(path, Options{})
		if err != nil {
			t.Fatalf("ScanCommandFramesV2 after short pre-wave flush rollback: %v", err)
		}
		if len(frames) != 0 {
			t.Fatalf("expected 0 recovered frames, got %d", len(frames))
		}
	})

	t.Run("dual_buffer_bw_and_commandBuf_short_flush_no_extend", func(t *testing.T) {
		if !NativeWritevSupported() {
			return
		}
		dir := t.TempDir()
		j := openStreamCommandJournalForTest(t, dir, CommandJournalOptions{
			DeferredCommandBufferSize: 4096,
		})
		path := j.Path()

		// Populate BOTH w.bw (via AppendCommandV2) AND w.commandBuf (via
		// AppendCommandV2Buffered), then trigger flushBufferedCommandFrames
		// inside AppendCommandWaveV2 with a short underlying writer.
		simErr := errors.New("simulated short dual-buffer flush")
		j.writer.bw = bufio.NewWriterSize(&partialStoreIDWriter{
			f:     j.writer.f,
			limit: 16,
			err:   simErr,
		}, 4096)

		prior := makeWaveTestItems(t, 1, 64, CommandDurabilityRelaxed)[0]
		priorEnv := prior.Env
		priorEnv.LSN = 1
		if err := j.writer.AppendCommandV2(priorEnv); err != nil {
			t.Fatalf("buffer prior frame in w.bw: %v", err)
		}
		if j.writer.bw.Buffered() == 0 {
			t.Fatal("expected bytes buffered in w.bw")
		}

		bufItem := makeWaveTestItems(t, 1, 64, CommandDurabilityRelaxed)[0]
		bufEnv := bufItem.Env
		bufEnv.LSN = 2
		plan, err := prepareCommandFrameV2EncodingWithTrustOptions(bufEnv, bufItem.TrustedPayload, bufItem.TrustedNoExternalRIDs)
		if err != nil {
			t.Fatalf("prepare bufEnv: %v", err)
		}
		total := segmentHeaderSize + plan.total
		off, err := j.writer.reserveCommandBufferSpace(total)
		if err != nil {
			t.Fatalf("reserveCommandBufferSpace: %v", err)
		}
		dst := j.writer.commandBuf[off : off+total]
		binary.LittleEndian.PutUint32(dst[0:4], uint32(plan.total))
		plan.encodeHeaderTo(dst[segmentHeaderSize : segmentHeaderSize+commandFrameHeaderSize])
		copy(dst[segmentHeaderSize+commandFrameHeaderSize:], plan.env.Payload)
		if len(j.writer.commandBuf) == 0 {
			t.Fatal("expected bytes buffered in w.commandBuf")
		}

		items := makeWaveTestItems(t, 2, 64, CommandDurabilityRelaxed)
		res, err := j.AppendCommandWaveV2(items, false, nil)
		if !errors.Is(err, simErr) {
			t.Fatalf("expected %v, got res=%+v err=%v", simErr, res, err)
		}
		info, statErr := os.Stat(path)
		if statErr != nil {
			t.Fatalf("stat segment: %v", statErr)
		}
		if info.Size() != 0 {
			t.Fatalf("segment size = %d after short dual-buffer flush, want 0 (must not zero-extend)", info.Size())
		}
		_ = j.Close()

		reopened, err := OpenCommandJournal(dir, CommandJournalOptions{})
		if err != nil {
			t.Fatalf("reopen after dual-buffer short flush rollback: %v", err)
		}
		_ = reopened.Close()
		frames, err := ScanCommandFramesV2(path, Options{})
		if err != nil {
			t.Fatalf("ScanCommandFramesV2 after dual-buffer short flush rollback: %v", err)
		}
		if len(frames) != 0 {
			t.Fatalf("expected 0 recovered frames, got %d", len(frames))
		}
	})

	t.Run("stream_wave_scratch_purged_when_idle", func(t *testing.T) {
		if !NativeWritevSupported() {
			return
		}
		dir := t.TempDir()
		j := openStreamCommandJournalForTest(t, dir, CommandJournalOptions{})
		defer func() { _ = j.Close() }()

		items := makeWaveTestItems(t, 4, 128, CommandDurabilityRelaxed)
		res, err := j.AppendCommandWaveV2(items, false, nil)
		if err != nil || res.AssignedCount != 4 {
			t.Fatalf("AppendCommandWaveV2: res=%+v err=%v", res, err)
		}
		if err := j.Flush(); err != nil {
			t.Fatalf("Flush: %v", err)
		}
		if cap(j.writer.waveHdrScratch) == 0 || cap(j.writer.wavePartsScratch) == 0 {
			t.Fatalf("expected retained wave scratch before purge (hdrCap=%d partsCap=%d)",
				cap(j.writer.waveHdrScratch), cap(j.writer.wavePartsScratch))
		}
		if !j.writer.HasRetainedIdleBuffers() {
			t.Fatal("expected HasRetainedIdleBuffers() == true when wave scratch is retained")
		}
		j.writer.PurgeIdleBuffers()
		if cap(j.writer.waveHdrScratch) != 0 || cap(j.writer.wavePartsScratch) != 0 {
			t.Fatalf("expected wave scratch purged (hdrCap=%d partsCap=%d)",
				cap(j.writer.waveHdrScratch), cap(j.writer.wavePartsScratch))
		}
		if j.writer.HasRetainedIdleBuffers() {
			t.Fatal("expected HasRetainedIdleBuffers() == false after PurgeIdleBuffers()")
		}
	})

	t.Run("split_record_across_bufio_short_flush_rolls_back_to_complete_record", func(t *testing.T) {
		if !NativeWritevSupported() {
			return
		}
		dir := t.TempDir()
		j := openStreamCommandJournalForTest(t, dir, CommandJournalOptions{})
		path := j.Path()

		// Frame 1 fits cleanly inside a 128B bufio buffer and is flushed completely.
		sw := &failOnWriteWriter{f: j.writer.f}
		j.writer.bw = bufio.NewWriterSize(sw, 128)
		frame1 := makeWaveTestItems(t, 1, 16, CommandDurabilityRelaxed)[0]
		f1Env := frame1.Env
		f1Env.LSN = 1
		if err := j.writer.AppendCommandV2(f1Env); err != nil {
			t.Fatalf("AppendCommandV2(frame1): %v", err)
		}
		if err := j.Flush(); err != nil {
			t.Fatalf("Flush(frame1): %v", err)
		}
		frame1End := j.writer.size
		if frame1End <= 0 || j.writer.lastCompleteRecordEnd != frame1End {
			t.Fatalf("expected lastCompleteRecordEnd=%d == size=%d", j.writer.lastCompleteRecordEnd, frame1End)
		}

		// Split frame 2 across the 128B bufio buffer so a prefix of frame 2 is
		// auto-flushed onto disk while its suffix remains buffered. Arm sw to
		// fail partway through the suffix flush inside AppendCommandWaveV2.
		simErr := errors.New("simulated short suffix flush")
		sw.failWriteNum = sw.writes + 2 // write +1 is the auto-flush prefix; +2 is the suffix flush
		sw.limit = 8
		sw.err = simErr
		frame2 := makeWaveTestItems(t, 1, 200, CommandDurabilityRelaxed)[0]
		f2Env := frame2.Env
		f2Env.LSN = 2
		plan2, err := prepareCommandFrameV2EncodingWithTrustOptions(f2Env, frame2.TrustedPayload, frame2.TrustedNoExternalRIDs)
		if err != nil {
			t.Fatalf("prepare frame2: %v", err)
		}
		raw2 := make([]byte, segmentHeaderSize+plan2.total)
		binary.LittleEndian.PutUint32(raw2[0:4], uint32(plan2.total))
		plan2.encodeHeaderTo(raw2[segmentHeaderSize : segmentHeaderSize+commandFrameHeaderSize])
		copy(raw2[segmentHeaderSize+commandFrameHeaderSize:], plan2.env.Payload)
		if _, err := j.writer.bw.Write(raw2[:128]); err != nil {
			t.Fatalf("write frame2 prefix: %v", err)
		}
		if _, err := j.writer.bw.Write(raw2[128:220]); err != nil {
			t.Fatalf("write frame2 split: %v", err)
		}
		j.writer.size += int64(len(raw2))
		if sw.writes == 0 || j.writer.bw.Buffered() == 0 {
			t.Fatalf("expected split frame2 (writes=%d buffered=%d)", sw.writes, j.writer.bw.Buffered())
		}
		if j.writer.lastCompleteRecordEnd != frame1End {
			t.Fatalf("lastCompleteRecordEnd advanced mid-record: got %d want %d", j.writer.lastCompleteRecordEnd, frame1End)
		}

		wave := makeWaveTestItems(t, 2, 32, CommandDurabilityRelaxed)
		res, err := j.AppendCommandWaveV2(wave, false, nil)
		if !errors.Is(err, simErr) {
			t.Fatalf("expected %v, got res=%+v err=%v", simErr, res, err)
		}
		info, statErr := os.Stat(path)
		if statErr != nil {
			t.Fatalf("stat segment: %v", statErr)
		}
		if info.Size() != frame1End {
			t.Fatalf("segment size = %d after split-record short flush, want %d (lastCompleteRecordEnd)", info.Size(), frame1End)
		}
		_ = j.Close()

		reopened, err := OpenCommandJournal(dir, CommandJournalOptions{})
		if err != nil {
			t.Fatalf("reopen after split-record rollback: %v", err)
		}
		_ = reopened.Close()
		frames, err := ScanCommandFramesV2(path, Options{})
		if err != nil {
			t.Fatalf("ScanCommandFramesV2 after split-record rollback: %v", err)
		}
		if len(frames) != 1 || frames[0].LSN != 1 {
			t.Fatalf("expected 1 recovered frame (LSN=1), got %d frames", len(frames))
		}
	})

	t.Run("direct_append_store_id_short_flush_poisons_and_truncates", func(t *testing.T) {
		if !NativeWritevSupported() {
			return
		}
		dir := t.TempDir()
		j := openStreamCommandJournalForTest(t, dir, CommandJournalOptions{StoreID: 42})
		path := j.Path()

		simErr := errors.New("simulated short direct StoreID flush")
		j.writer.bw = bufio.NewWriterSize(&partialStoreIDWriter{
			f:     j.writer.f,
			limit: segmentHeaderSize + len(fixedWALStoreIDMagic), // 16B: header + magic, missing 8B StoreID
			err:   simErr,
		}, 64)

		item := makeWaveTestItems(t, 1, 64, CommandDurabilityRelaxed)[0]
		env := item.Env
		env.LSN = 1
		plan, err := prepareCommandFrameV2EncodingWithTrustOptions(env, item.TrustedPayload, item.TrustedNoExternalRIDs)
		if err != nil {
			t.Fatalf("prepare direct plan: %v", err)
		}
		err = j.writer.appendStreamCommandV2Direct(plan)
		if !errors.Is(err, simErr) {
			t.Fatalf("expected %v, got %v", simErr, err)
		}
		if j.writer.commandErr == nil {
			t.Fatal("expected writer to be poisoned after failed direct preliminary flush")
		}
		info, statErr := os.Stat(path)
		if statErr != nil {
			t.Fatalf("stat segment: %v", statErr)
		}
		if info.Size() != 0 {
			t.Fatalf("segment size = %d after direct partial StoreID flush, want 0", info.Size())
		}
		_ = j.Close()

		reopened, err := OpenCommandJournal(dir, CommandJournalOptions{StoreID: 42})
		if err != nil {
			t.Fatalf("reopen after direct StoreID rollback: %v", err)
		}
		_ = reopened.Close()
		frames, err := ScanCommandFramesV2(path, Options{})
		if err != nil {
			t.Fatalf("ScanCommandFramesV2 after direct StoreID rollback: %v", err)
		}
		if len(frames) != 0 {
			t.Fatalf("expected 0 recovered frames, got %d", len(frames))
		}
	})

	t.Run("ensure_stream_bufio_growth_advances_last_complete_record_end", func(t *testing.T) {
		if !NativeWritevSupported() {
			return
		}
		dir := t.TempDir()
		j := openStreamCommandJournalForTest(t, dir, CommandJournalOptions{BufferSize: 128 << 10})
		path := j.Path()

		// Buffer frame 1 inside the initial small bufio buffer (do not call Flush yet).
		frame1 := makeWaveTestItems(t, 1, 16, CommandDurabilityRelaxed)[0]
		f1Env := frame1.Env
		f1Env.LSN = 1
		if err := j.writer.AppendCommandV2(f1Env); err != nil {
			t.Fatalf("AppendCommandV2(frame1): %v", err)
		}
		frame1End := j.writer.size
		if j.writer.bw.Buffered() == 0 || frame1End <= 0 {
			t.Fatalf("expected frame1 buffered (buffered=%d size=%d)", j.writer.bw.Buffered(), frame1End)
		}
		if j.writer.lastCompleteRecordEnd != 0 {
			t.Fatalf("expected lastCompleteRecordEnd=0 before growth flush, got %d", j.writer.lastCompleteRecordEnd)
		}

		// Grow the buffer; ensureStreamBufioCapacity flushes frame 1 and must
		// advance lastCompleteRecordEnd to frame1End.
		initialSize := j.writer.bw.Size()
		if err := j.writer.ensureStreamBufioCapacity(initialSize + 1024); err != nil {
			t.Fatalf("ensureStreamBufioCapacity: %v", err)
		}
		if j.writer.bw.Size() <= initialSize {
			t.Fatalf("expected bufio buffer to grow: initial=%d after=%d", initialSize, j.writer.bw.Size())
		}
		if j.writer.lastCompleteRecordEnd != frame1End {
			t.Fatalf("lastCompleteRecordEnd = %d after growth flush, want %d", j.writer.lastCompleteRecordEnd, frame1End)
		}

		// Now fail a subsequent buffered flush; frame 1 must survive rollback.
		simErr := errors.New("simulated short post-growth flush")
		j.writer.bw = bufio.NewWriterSize(&partialStoreIDWriter{
			f:     j.writer.f,
			limit: 8,
			err:   simErr,
		}, 512)
		frame2 := makeWaveTestItems(t, 1, 32, CommandDurabilityRelaxed)[0]
		f2Env := frame2.Env
		f2Env.LSN = 2
		if err := j.writer.AppendCommandV2(f2Env); err != nil {
			t.Fatalf("AppendCommandV2(frame2): %v", err)
		}
		wave := makeWaveTestItems(t, 2, 32, CommandDurabilityRelaxed)
		res, err := j.AppendCommandWaveV2(wave, false, nil)
		if !errors.Is(err, simErr) {
			t.Fatalf("expected %v, got res=%+v err=%v", simErr, res, err)
		}
		info, statErr := os.Stat(path)
		if statErr != nil {
			t.Fatalf("stat segment: %v", statErr)
		}
		if info.Size() != frame1End {
			t.Fatalf("segment size = %d after post-growth short flush, want %d", info.Size(), frame1End)
		}
		_ = j.Close()

		frames, err := ScanCommandFramesV2(path, Options{})
		if err != nil {
			t.Fatalf("ScanCommandFramesV2 after post-growth rollback: %v", err)
		}
		if len(frames) != 1 || frames[0].LSN != 1 {
			t.Fatalf("expected 1 recovered frame (LSN=1), got %d frames", len(frames))
		}
	})

	t.Run("auto_flushed_earlier_record_preserved_on_short_flush", func(t *testing.T) {
		if !NativeWritevSupported() {
			return
		}
		dir := t.TempDir()
		j := openStreamCommandJournalForTest(t, dir, CommandJournalOptions{})
		path := j.Path()

		// Use the writer's real fileSink beneath a small bufio buffer so
		// implicit bufio auto-flushes advance w.writtenFileBytes just like
		// production. Wrap fileSink with a fault injector on write #2.
		// Frame 1 fits completely inside 4 KiB; appending frame 2 fills 4 KiB
		// so bufio auto-flushes frame 1 (plus a prefix of frame 2) on write #1,
		// leaving frame 2's suffix buffered. Then AppendCommandWaveV2 triggers
		// a short write #2 while flushing frame 2's suffix.
		sw := &failOnWriteFileSink{
			sink:         &j.writer.fileSink,
			failWriteNum: 2,
			limit:        8,
			err:          errors.New("simulated short pre-wave flush after auto-flush"),
		}
		j.writer.bw = bufio.NewWriterSize(sw, 4096)
		j.writer.bwConfiguredSize = 0 // keep fixed 4096B buffer so frame 2 triggers auto-flush

		frame1 := makeWaveTestItems(t, 1, 1024, CommandDurabilityRelaxed)[0]
		f1Env := frame1.Env
		f1Env.LSN = 1
		if err := j.writer.AppendCommandV2(f1Env); err != nil {
			t.Fatalf("AppendCommandV2(frame1): %v", err)
		}
		frame1End := j.writer.size
		if j.writer.lastCompleteRecordEnd != 0 {
			t.Fatalf("expected lastCompleteRecordEnd=0 while frame1 buffered, got %d", j.writer.lastCompleteRecordEnd)
		}

		frame2 := makeWaveTestItems(t, 1, 3500, CommandDurabilityRelaxed)[0]
		f2Env := frame2.Env
		f2Env.LSN = 2
		if err := j.writer.AppendCommandV2(f2Env); err != nil {
			t.Fatalf("AppendCommandV2(frame2 auto-flush trigger): %v", err)
		}
		if sw.writes == 0 || j.writer.writtenFileBytes < frame1End || j.writer.bw.Buffered() == 0 {
			t.Fatalf("expected frame1 auto-flushed and frame2 suffix buffered (writes=%d written=%d frame1End=%d buffered=%d)",
				sw.writes, j.writer.writtenFileBytes, frame1End, j.writer.bw.Buffered())
		}

		wave := makeWaveTestItems(t, 2, 32, CommandDurabilityRelaxed)
		res, err := j.AppendCommandWaveV2(wave, false, nil)
		if !errors.Is(err, sw.err) {
			t.Fatalf("expected %v, got res=%+v err=%v", sw.err, res, err)
		}
		info, statErr := os.Stat(path)
		if statErr != nil {
			t.Fatalf("stat segment: %v", statErr)
		}
		if info.Size() != frame1End {
			t.Fatalf("segment size = %d after auto-flush rollback, want %d (must preserve auto-flushed frame1)", info.Size(), frame1End)
		}
		_ = j.Close()

		reopened, err := OpenCommandJournal(dir, CommandJournalOptions{})
		if err != nil {
			t.Fatalf("reopen after auto-flush rollback: %v", err)
		}
		_ = reopened.Close()
		frames, err := ScanCommandFramesV2(path, Options{})
		if err != nil {
			t.Fatalf("ScanCommandFramesV2 after auto-flush rollback: %v", err)
		}
		if len(frames) != 1 || frames[0].LSN != 1 {
			t.Fatalf("expected 1 recovered frame (LSN=1), got %d frames", len(frames))
		}
	})

	t.Run("pending_record_ends_retired_across_auto_flushes_and_direct_flush", func(t *testing.T) {
		if !NativeWritevSupported() {
			return
		}
		dir := t.TempDir()
		j := openStreamCommandJournalForTest(t, dir, CommandJournalOptions{BufferSize: 4096})
		defer func() { _ = j.Close() }()

		const totalAppends = 64
		item := makeWaveTestItems(t, 1, 256, CommandDurabilityRelaxed)[0]
		for i := 0; i < totalAppends; i++ {
			env := item.Env
			env.LSN = uint64(i + 1)
			if err := j.writer.AppendCommandV2(env); err != nil {
				t.Fatalf("AppendCommandV2[%d]: %v", i, err)
			}
		}
		if got := len(j.writer.pendingRecordEnds); got >= totalAppends/2 {
			t.Fatalf("pendingRecordEnds grew unbounded across auto-flushes: len=%d totalAppends=%d", got, totalAppends)
		}
		if j.writer.lastCompleteRecordEnd == 0 {
			t.Fatal("expected lastCompleteRecordEnd to advance across auto-flushes")
		}
		// Trigger a direct write path flush and confirm pendingRecordEnds clears.
		bigPayload := makeWaveTestPayload(t, totalAppends+1, directCommandPayloadMinLen+64)
		if err := j.writer.AppendCommandV2(CommandEnvelope{
			Version:         CommandFrameVersionV2,
			DurabilityClass: CommandDurabilityRelaxed,
			LSN:             totalAppends + 1,
			Kind:            CommandKindRawKVBatch,
			Scope:           CommandScopeRawKV,
			PayloadFormat:   PayloadFormatRawKVBatchV1,
			Payload:         bigPayload,
		}); err != nil {
			t.Fatalf("AppendCommandV2(direct): %v", err)
		}
		if got := len(j.writer.pendingRecordEnds); got != 0 {
			t.Fatalf("expected pendingRecordEnds cleared after direct flush, got len=%d", got)
		}
	})

	t.Run("pending_store_id_counted_with_deferred_buffered_frames", func(t *testing.T) {
		if !NativeWritevSupported() {
			return
		}
		dir := t.TempDir()
		j := openStreamCommandJournalForTest(t, dir, CommandJournalOptions{
			StoreID:                   42,
			DeferredCommandBufferSize: 4096,
		})
		defer func() { _ = j.Close() }()

		// Buffer one valid frame in commandBuf so ActiveBytes() > 0 while
		// w.size == 0 and the 24B StoreID header is still unwritten.
		bufItem := makeWaveTestItems(t, 1, 64, CommandDurabilityRelaxed)[0]
		bufEnv := bufItem.Env
		bufEnv.LSN = 1
		bufPlan, err := prepareCommandFrameV2EncodingWithTrustOptions(bufEnv, bufItem.TrustedPayload, bufItem.TrustedNoExternalRIDs)
		if err != nil {
			t.Fatalf("prepare deferred frame: %v", err)
		}
		deferredLen := segmentHeaderSize + bufPlan.total
		off, err := j.writer.reserveCommandBufferSpace(deferredLen)
		if err != nil {
			t.Fatalf("reserveCommandBufferSpace: %v", err)
		}
		dst := j.writer.commandBuf[off : off+deferredLen]
		binary.LittleEndian.PutUint32(dst[0:4], uint32(bufPlan.total))
		bufPlan.encodeHeaderTo(dst[segmentHeaderSize : segmentHeaderSize+commandFrameHeaderSize])
		copy(dst[segmentHeaderSize+commandFrameHeaderSize:], bufPlan.env.Payload)

		waveItems := makeWaveTestItems(t, 2, 64, CommandDurabilityRelaxed)
		var waveBytes int64
		for _, it := range waveItems {
			env := it.Env
			env.LSN = 1
			p, err := prepareCommandFrameV2EncodingWithTrustOptions(env, it.TrustedPayload, it.TrustedNoExternalRIDs)
			if err != nil {
				t.Fatalf("prepare wave item: %v", err)
			}
			waveBytes += int64(segmentHeaderSize + p.total)
		}
		if j.writer.ActiveBytes() <= 0 || j.writer.size != 0 || j.writer.pendingStreamStoreIDBytes() != int64(segmentHeaderSize+16) {
			t.Fatalf("unexpected setup: active=%d size=%d pendingStoreID=%d",
				j.writer.ActiveBytes(), j.writer.size, j.writer.pendingStreamStoreIDBytes())
		}
		// Exact boundary: fits without the 24B pending StoreID record, crosses with it.
		j.segmentTargetBytes = j.writer.ActiveBytes() + waveBytes

		// Wait: keep waveItems LSN==0 and seed owner past deferred frame LSN=1.
		if err := j.owner.seedInitialLSN(2); err != nil {
			t.Fatalf("seedInitialLSN: %v", err)
		}
		res, err := j.AppendCommandWaveV2(waveItems, false, nil)
		if !errors.Is(err, ErrCommandWaveFallback) || res.AssignedCount != 0 {
			t.Fatalf("expected ErrCommandWaveFallback with pending StoreID counted: res=%+v err=%v", res, err)
		}

		// Set target so adding the first sequential frame crosses ONLY when the
		// pending 24B StoreID record is counted, and confirm it rotates cleanly.
		firstEnv := waveItems[0].Env
		firstEnv.LSN = 1
		firstPlan, err := prepareCommandFrameV2EncodingWithTrustOptions(firstEnv, waveItems[0].TrustedPayload, waveItems[0].TrustedNoExternalRIDs)
		if err != nil {
			t.Fatalf("prepare first sequential frame: %v", err)
		}
		firstFrameBytes := int64(segmentHeaderSize + firstPlan.total)
		j.segmentTargetBytes = j.writer.ActiveBytes() + firstFrameBytes
		seqBefore := j.segmentSeq
		if _, err := j.AppendCommand(waveItems[0].Env); err != nil {
			t.Fatalf("AppendCommand sequential fallback: %v", err)
		}
		if j.segmentSeq <= seqBefore {
			t.Fatalf("expected sequential fallback append to rotate past SegmentTargetBytes (seqBefore=%d after=%d)", seqBefore, j.segmentSeq)
		}
	})
}

type failOnWriteFileSink struct {
	sink         *writerFileSink
	writes       int
	failWriteNum int
	limit        int
	err          error
}

func (s *failOnWriteFileSink) Write(p []byte) (int, error) {
	s.writes++
	if s.failWriteNum > 0 && s.writes >= s.failWriteNum {
		n := len(p)
		if s.limit > 0 && n > s.limit {
			n = s.limit
		}
		written, _ := s.sink.Write(p[:n])
		return written, s.err
	}
	return s.sink.Write(p)
}

type failOnWriteWriter struct {
	f            *os.File
	writes       int
	failWriteNum int
	limit        int
	err          error
}

func (w *failOnWriteWriter) Write(p []byte) (int, error) {
	w.writes++
	if w.failWriteNum > 0 && w.writes >= w.failWriteNum {
		n := len(p)
		if w.limit > 0 && n > w.limit {
			n = w.limit
		}
		written, _ := w.f.Write(p[:n])
		return written, w.err
	}
	return w.f.Write(p)
}

type partialStoreIDWriter struct {
	f     *os.File
	limit int
	wrote int
	err   error
}

func (w *partialStoreIDWriter) Write(p []byte) (int, error) {
	if w.wrote >= w.limit {
		return 0, w.err
	}
	n := len(p)
	if w.wrote+n > w.limit {
		n = w.limit - w.wrote
	}
	written, err := w.f.Write(p[:n])
	w.wrote += written
	if err != nil {
		return written, err
	}
	if w.wrote >= w.limit {
		return written, w.err
	}
	return written, nil
}
