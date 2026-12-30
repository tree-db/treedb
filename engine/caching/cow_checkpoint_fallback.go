package caching

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/compresspolicy"
	"treedb.dev/internal/rootpublication"
	"treedb.dev/internal/valuelog"
)

// RefreshCOWCommandWALCheckpointFallback converges recovery slots through the
// same complete-cut physical build and exact Snapshot handoff as a checkpoint.
// It never grants the ordinary backend publisher cache-owner authority.
func (db *DB) RefreshCOWCommandWALCheckpointFallback() error {
	return db.RefreshCOWCommandWALCheckpointFallbackContext(context.Background())
}

// RefreshCOWCommandWALCheckpointFallbackContext is RefreshCOWCommandWALCheckpointFallback
// with cooperative cancellation while waiting for maintenance admission, flush
// locks, and accepted prefix custody.
func (db *DB) RefreshCOWCommandWALCheckpointFallbackContext(ctx context.Context) error {
	if db == nil || db.cow == nil {
		return ErrCOWUnsupported
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return db.runWithBackendMaintenanceOptions(backendMaintenanceOptions{
		ctx: ctx, skipCheckpoint: true, cowCheckpointFallback: true,
	}, nil)
}

// refreshCOWAutomaticCheckpointFallback runs under the original checkpoint or
// physical maintenance's flushMu, with post-frontier writers still admitted.
// Only the original applied basis's captured T may
// be republished: mutable suffixes remain outside frozen coverage and are
// preserved by the same accepted Snapshot handoff as the first publication.
// If a newer suffix already rolled over, leave it for the next checkpoint.
func (db *DB) refreshCOWAutomaticCheckpointFallback(ctx context.Context, through rootpublication.SealedPrefix) (retErr error) {
	c := db.cow
	cut := c.retainCut()
	defer func() { retErr = joinCOWCleanupError(retErr, c.releaseCut(cut)) }()
	if cut == nil || c.prefix == nil {
		return backenddb.ErrClosed
	}
	basis, live := cut.basis.snapshot.StateToken()
	if !live {
		return backenddb.ErrClosed
	}
	if through.CanonicalLSN == 0 || len(cut.frozen) != 0 ||
		cut.basis.logicalSeq != through.LogicalSequence || basis.AppliedCommandLSN != through.CanonicalLSN ||
		cut.frozenLogicalSeq != through.LogicalSequence || cut.frozenCommandLSN != through.CanonicalLSN {
		return nil
	}
	backend, ok := db.backend.(interface {
		CommandWALCheckpointFallbackNeedsRefresh(backenddb.StateToken) (bool, error)
	})
	if !ok {
		return ErrCOWUnsupported
	}
	needed, err := backend.CommandWALCheckpointFallbackNeedsRefresh(basis)
	if err != nil || !needed {
		return err
	}
	// Physical completion may precede the original accepted custody's release.
	// Join that same T before capturing an empty accepted cut for convergence.
	if err = c.prefix.WaitAccepted(ctx, through); err != nil {
		return err
	}
	if c.prefix.LogicalFrontiers().S != through {
		return nil
	}
	// WaitAccepted can return immediately for an already accepted prefix even
	// after this optional slice expired. Do not start another physical build in
	// that case. Once begun, native I/O and accepted custody must finish under
	// the original owner; this remains a cooperative, not a syscall deadline.
	if err = ctx.Err(); err != nil {
		return err
	}
	err = db.flushCOWFrozenCutForFallback(true, nil, cut, true)
	cut = nil // the existing flush owner consumed this exact retained cut
	if err != nil {
		return err
	}
	// Writers can replace the current cut throughout this pass. Retain the
	// installed basis before inspecting it, just as for the opening predicate.
	cut = c.retainCut()
	if cut == nil {
		return backenddb.ErrClosed
	}
	basis, live = cut.basis.snapshot.StateToken()
	if !live {
		return backenddb.ErrClosed
	}
	needed, err = backend.CommandWALCheckpointFallbackNeedsRefresh(basis)
	if err != nil {
		return err
	}
	if needed || basis.AppliedCommandLSN != through.CanonicalLSN || cut.basis.logicalSeq != through.LogicalSequence {
		return backenddb.ErrRootPublicationBasisMismatch
	}
	return nil
}

// Called only under maintenance admission and flushMu, after admitted writers
// and the previous accepted handoff drain. No generic post-maintenance capture
// follows: the build itself preadmits and binds its exact successor Snapshot.
func (db *DB) refreshCOWCheckpointFallback() error {
	return db.refreshCOWCheckpointFallbackContext(context.Background())
}

func (db *DB) refreshCOWCheckpointFallbackContext(ctx context.Context) (retErr error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	c := db.cow
	backend, ok := db.backend.(interface {
		CommandWALCheckpointFallbackNeedsRefresh(backenddb.StateToken) (bool, error)
	})
	if !ok {
		return ErrCOWUnsupported
	}
	cut := c.retainCut()
	defer func() { retErr = joinCOWCleanupError(retErr, c.releaseCut(cut)) }()
	if cut == nil || c.prefix == nil {
		return backenddb.ErrClosed
	}
	basis, live := cut.basis.snapshot.StateToken()
	if !live {
		return backenddb.ErrClosed
	}
	needed, err := backend.CommandWALCheckpointFallbackNeedsRefresh(basis)
	if err != nil {
		return err
	}
	// An automatic pass may install this exact basis after the preceding
	// explicit checkpoint joined its own endpoint. The backend predicate has
	// completed physical sealing and released its publication gates; join the
	// original accepted custody before comparing the two completion frontiers.
	// flushMu keeps direct Close from detaching the original prefix meanwhile.
	through := rootpublication.SealedPrefix{LogicalSequence: cut.basis.logicalSeq, CanonicalLSN: basis.AppliedCommandLSN}
	if err = c.prefix.WaitAccepted(ctx, through); err != nil {
		return err
	}
	frontiers := c.prefix.LogicalFrontiers()
	if cut.logicalSeq == frontiers.V && cut.basis.logicalSeq == frontiers.S.LogicalSequence &&
		cut.visibleCommandLSN >= frontiers.S.CanonicalLSN && cut.visibleCommandLSN < frontiers.C {
		// A delayed durable group may close a root-neutral suffix after the
		// checkpoint captured its finite endpoint. Maintenance has drained all
		// admitted writers; prove that exact suffix under the original writer
		// exclusion rather than rewriting this immutable cut's command identity.
		c.writerMu.Lock()
		_, proofErr := c.prefix.MarkAcceptedRootNeutralBoundary(rootpublication.SealedPrefix{LogicalSequence: cut.logicalSeq, CanonicalLSN: cut.visibleCommandLSN})
		c.writerMu.Unlock()
		if proofErr != nil {
			return proofErr
		}
		// Optional fallback convergence cannot seal this newer suffix. The next
		// checkpoint (or ordinary recovery) carries its real barrier identity.
		return nil
	}
	if cut.logicalSeq != frontiers.V || cut.visibleCommandLSN != frontiers.C || cut.basis.logicalSeq != frontiers.S.LogicalSequence || cut.logicalSeq < frontiers.S.LogicalSequence || cut.visibleCommandLSN < frontiers.S.CanonicalLSN {
		return fmt.Errorf("%w: fallback cut logical=%d canonical=%d basis=%d frontiers=%+v", backenddb.ErrRootPublicationBasisMismatch, cut.logicalSeq, cut.visibleCommandLSN, cut.basis.logicalSeq, frontiers)
	}
	if !needed {
		return nil
	}
	// A writer admitted after Checkpoint may already own a newer suffix.
	// Optional idle convergence must neither fail that completed boundary nor
	// seal the suffix. Its next explicit checkpoint will carry the coverage.
	if cut.logicalSeq > frontiers.S.LogicalSequence || cut.visibleCommandLSN > frontiers.S.CanonicalLSN {
		return nil
	}
	if len(cut.frozen) != 0 {
		return backenddb.ErrRootPublicationBasisMismatch
	}
	err = db.flushCOWFrozenCutForFallback(true, nil, cut, true)
	cut = nil // the same flush owner consumed the original retained cut
	if err != nil {
		return err
	}
	basis, live = c.cut.basis.snapshot.StateToken()
	if !live {
		return backenddb.ErrClosed
	}
	needed, err = backend.CommandWALCheckpointFallbackNeedsRefresh(basis)
	if err != nil {
		return err
	}
	if needed {
		return backenddb.ErrRootPublicationBasisMismatch
	}
	return nil
}

// cowHasNoUnflushedWritesLocked reports whether the current COW read cut has
// zero unflushed raw or semantic writes relative to its backend basis. Callers
// must hold the maintenance fence (maintenanceActive + flushMu with writeMu
// drained) so no concurrent writer can mutate the cut while this holds.
func (db *DB) cowHasNoUnflushedWritesLocked() bool {
	if db == nil || db.cow == nil {
		return false
	}
	cut := db.cow.retainCut()
	if cut == nil {
		return false
	}
	defer func() { _ = db.cow.releaseCut(cut) }()
	if cut.basis == nil || len(cut.frozen) != 0 || cut.logicalSeq != cut.basis.logicalSeq {
		return false
	}
	for i := range cut.shards {
		if cut.shards[i].Len() > 0 {
			return false
		}
	}
	return true
}

// RunBackendMaintenanceIfCOWIdle executes fn under the COW maintenance writer
// fence only when no unflushed COW memtable writes exist. When concurrent
// writers have appended after Checkpoint(), it returns (false, nil) without
// invoking fn so unprotected value-log GC can never delete segments referenced
// only by unflushed COW memtables.
func (db *DB) RunBackendMaintenanceIfCOWIdle(fn func() error) (ran bool, err error) {
	return db.RunBackendMaintenanceIfCOWIdleContext(context.Background(), fn)
}

func (db *DB) RunBackendMaintenanceIfCOWIdleContext(ctx context.Context, fn func() error) (ran bool, err error) {
	if db == nil || db.cow == nil {
		return false, ErrCOWUnsupported
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	err = db.runWithBackendMaintenanceOptions(backendMaintenanceOptions{ctx: ctx, skipCheckpoint: true, completeAdmittedCOW: true}, func() error {
		if db.closing.Load() {
			return backenddb.ErrClosed
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if !db.cowHasNoUnflushedWritesLocked() {
			return nil
		}
		ran = true
		if fn != nil {
			return fn()
		}
		return nil
	})
	return ran, err
}

// RefreshCOWNoWALCheckpointFallback converges the alternate durable meta slot
// for NoWAL private-COW stores under the maintenance fence so older durable
// slots no longer retain unreferenced value-log segments after maintenance.
func (db *DB) RefreshCOWNoWALCheckpointFallback() (converged bool, err error) {
	return db.RefreshCOWNoWALCheckpointFallbackContext(context.Background())
}

func (db *DB) RefreshCOWNoWALCheckpointFallbackContext(ctx context.Context) (converged bool, err error) {
	if db == nil || db.cow == nil {
		return false, ErrCOWUnsupported
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if db.externalCommandWAL {
		return true, db.RefreshCOWCommandWALCheckpointFallbackContext(ctx)
	}
	if ctx.Done() == nil {
		db.checkpointMu.Lock()
		for db.checkpointing.Load() || db.maintenanceActive.Load() {
			db.checkpointCond.Wait()
		}
	} else {
		ticker := time.NewTicker(time.Millisecond)
		defer ticker.Stop()
		for {
			if db.checkpointMu.TryLock() {
				if !db.checkpointing.Load() && !db.maintenanceActive.Load() {
					break
				}
				db.checkpointMu.Unlock()
			}
			select {
			case <-ctx.Done():
				return false, ctx.Err()
			case <-ticker.C:
			}
		}
	}
	if db.closing.Load() {
		db.checkpointMu.Unlock()
		return false, backenddb.ErrClosed
	}
	db.maintenanceActive.Store(true)
	db.maintenanceOwnerGID.Store(currentMaintenanceGoroutineID())
	db.checkpointMu.Unlock()
	defer func() {
		db.checkpointMu.Lock()
		db.maintenanceOwnerGID.Store(0)
		db.maintenanceActive.Store(false)
		db.checkpointCond.Broadcast()
		db.checkpointMu.Unlock()
	}()

	if err := lockCheckpointMutexContext(ctx, &db.flushMu); err != nil {
		return false, err
	}
	defer db.flushMu.Unlock()
	if db.closing.Load() {
		return false, backenddb.ErrClosed
	}
	if err := lockCheckpointWriteMutexContext(ctx, &db.writeMu); err != nil {
		return false, err
	}
	db.writeMu.Unlock()
	if err := db.completeCOWHandoff(); err != nil {
		return false, err
	}
	if db.cow.refreshRequired.Load() {
		return false, backenddb.ErrRecoveryRequired
	}
	cut := db.cow.retainCut()
	if cut == nil {
		return false, backenddb.ErrClosed
	}
	through := rootpublication.SealedPrefix{LogicalSequence: cut.basis.logicalSeq}
	if err := db.cow.releaseCut(cut); err != nil {
		return false, err
	}
	return db.refreshNoWALPrivateCOWLeafPackFallback(ctx, through, true)
}

// RotateActiveValueLogLanesIfCOWIdle seals any active data value-log lane whose
// current segment size is at least minActiveBytes under the COW maintenance
// writer fence, and only when the COW memtables are completely empty so no
// unflushed pointers can reference any newly sealed segment.
func (db *DB) RotateActiveValueLogLanesIfCOWIdle(minActiveBytes int64) (rotated int, clean bool, err error) {
	return db.RotateActiveValueLogLanesIfCOWIdleContext(context.Background(), minActiveBytes)
}

func (db *DB) RotateActiveValueLogLanesIfCOWIdleContext(ctx context.Context, minActiveBytes int64) (rotated int, clean bool, err error) {
	if db == nil || db.cow == nil {
		return 0, false, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return 0, false, err
	}
	err = db.runWithBackendMaintenanceOptions(backendMaintenanceOptions{ctx: ctx, skipCheckpoint: true, completeAdmittedCOW: true}, func() error {
		if db.closing.Load() {
			return backenddb.ErrClosed
		}
		if !db.cowHasNoUnflushedWritesLocked() {
			return nil
		}
		clean = true
		rotateLaneIfLarge := func(l *lane) error {
			l.vlogMu.Lock()
			defer l.vlogMu.Unlock()
			if l.vlogPath == "" {
				return nil
			}
			if minActiveBytes > 0 {
				var size int64
				if l.vlog != nil {
					size = l.vlog.Size()
				}
				if info, statErr := os.Stat(l.vlogPath); statErr == nil && info.Size() > size {
					size = info.Size()
				}
				if size < minActiveBytes {
					return nil
				}
			}
			if rotErr := db.rotateValueLogMuHeld(l); rotErr != nil {
				return rotErr
			}
			rotated++
			return nil
		}
		for i := range db.lanes {
			if rotErr := rotateLaneIfLarge(&db.lanes[i]); rotErr != nil {
				return rotErr
			}
		}
		for _, l := range db.nativeRootValueLogAppendAuxLanesSnapshot() {
			if rotErr := rotateLaneIfLarge(l); rotErr != nil {
				return rotErr
			}
		}
		return nil
	})
	return rotated, clean, err
}

func (db *DB) rotateValueLogForCodecUpgradeMuHeld(l *lane) error {
	if db.isSharedNativeRootValueLogAppendLane(l) {
		cur := db.nativeRootValueLogAppendSeq.Load()
		if db.seqRecycler != nil && db.seqRecycler.ShouldRecycle(uint32(l.id), cur) {
			nextSeq, fromRecycler, allowWrap, err := db.nextNativeRootValueLogAppendSeqWithRecycle()
			if err != nil {
				return err
			}
			if fromRecycler {
				defer db.seqRecycler.Release(uint32(l.id), uint32(nextSeq))
			}
			return db.rotateValueLogMuHeldToSeqCaptureWrap(l, nextSeq, nil, allowWrap)
		}
		// Advance by 2 sequence numbers so the newly sealed segment is outside
		// the recent-segment guard (valueLogKeepRecentSegmentsPerLane = 2)
		// while remaining protected until all live pointers are rewritten.
		first, firstFromRecycler, _, err := db.nextNativeRootValueLogAppendSeqWithRecycle()
		if err != nil {
			return err
		}
		if firstFromRecycler && db.seqRecycler != nil {
			db.seqRecycler.Release(uint32(l.id), uint32(first))
		}
		nextSeq, fromRecycler, allowWrap, err := db.nextNativeRootValueLogAppendSeqWithRecycle()
		if err != nil {
			return err
		}
		if fromRecycler && db.seqRecycler != nil {
			defer db.seqRecycler.Release(uint32(l.id), uint32(nextSeq))
		}
		return db.rotateValueLogMuHeldToSeqCaptureWrap(l, nextSeq, nil, allowWrap)
	}
	if db.seqRecycler != nil && db.seqRecycler.ShouldRecycle(uint32(l.id), uint32(l.vlogSeq)) {
		nextSeq, fromRecycler, allowWrap, err := db.nextValueLogSeqMuHeld(l)
		if err != nil {
			return err
		}
		if fromRecycler {
			defer db.seqRecycler.Release(uint32(l.id), uint32(nextSeq))
		}
		return db.rotateValueLogMuHeldToSeqCaptureWrap(l, nextSeq, nil, allowWrap)
	}
	return db.rotateValueLogMuHeldToSeqCapture(l, l.vlogSeq+2, nil)
}

// suboptimalGen0CodecsForIntent returns the non-target block codecs considered
// eligible for warm/cold background promotion under intent.
func suboptimalGen0CodecsForIntent(intent compresspolicy.Intent) []valuelog.BlockCodec {
	if intent.Goal == compresspolicy.GoalOff || intent.Override.DisableGenerational {
		return nil
	}
	dec := compresspolicy.Resolve(intent, compresspolicy.StreamObservation{})
	if !dec.Enabled || dec.Codec == valuelog.BlockCodecNone {
		return nil
	}
	// When the target tier uses ZSTD (warm/cold promotion), any fast Gen0
	// codec (MinLZ, LZ4, Snappy) is a candidate for timed multi-candidate
	// promotion evaluation.
	if compresspolicy.IsZSTDCodec(dec.Codec) || compresspolicy.TargetCodecIsZSTD(intent) {
		return []valuelog.BlockCodec{
			valuelog.BlockCodecMinLZ,
			valuelog.BlockCodecLZ4,
			valuelog.BlockCodecSnappy,
		}
	}
	switch dec.Codec {
	case valuelog.BlockCodecMinLZ:
		return []valuelog.BlockCodec{valuelog.BlockCodecLZ4, valuelog.BlockCodecSnappy}
	case valuelog.BlockCodecLZ4:
		return []valuelog.BlockCodec{valuelog.BlockCodecSnappy}
	default:
		return nil
	}
}

// rewritableCodecUpgradeCodecs narrows suboptimal Gen0 codecs to those that
// engine/db's ValueLogRewritePlan currently handles under CodecUpgradeToZSTD.
// Wiring LZ4/Snappy into ValueLogRewritePlan is tracked on #1187 (CP9a);
// sealing them earlier would cause infinite +2 / sealed_no_target rotations.
func rewritableCodecUpgradeCodecs(codecs []valuelog.BlockCodec) []valuelog.BlockCodec {
	for _, c := range codecs {
		if c == valuelog.BlockCodecMinLZ {
			return []valuelog.BlockCodec{valuelog.BlockCodecMinLZ}
		}
	}
	return nil
}

// valuelogRecordFlagGrouped mirrors internal/valuelog's unexported recordFlagGrouped.
const valuelogRecordFlagGrouped byte = 1 << 0

// readerAtHasAnyNonDictBlockCodecFramesContext scans a value-log segment reader
// for any compressed non-dictionary (DictID == 0) grouped frame encoded with
// one of targets. Unlike valuelog.ReaderAtHasAnyBlockCodecFramesContext, this
// guards DictID == 0 so dict_lz4 frames (Reserved == BlockCodecLZ4, DictID != 0)
// are never misclassified as plain LZ4 block frames.
func readerAtHasAnyNonDictBlockCodecFramesContext(ctx context.Context, r io.ReaderAt, size int64, targets ...valuelog.BlockCodec) (has bool, complete bool, err error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return false, false, err
		}
	}
	if len(targets) == 0 || r == nil || size < int64(valuelog.HeaderSize+valuelog.FrameHeaderSize) {
		return false, true, nil
	}
	var targetMask uint64
	hasHighTarget := false
	for _, target := range targets {
		if target < 64 {
			targetMask |= 1 << uint(target)
		} else {
			hasHighTarget = true
		}
	}
	matchesTarget := func(codec valuelog.BlockCodec) bool {
		if codec < 64 {
			return targetMask&(1<<uint(codec)) != 0
		}
		if !hasHighTarget {
			return false
		}
		for _, target := range targets {
			if codec == target {
				return true
			}
		}
		return false
	}
	const (
		headerAndFrameSize = valuelog.HeaderSize + valuelog.FrameHeaderSize
		maxScanBufBytes    = 256 << 10
	)
	bufSize := size
	if bufSize > maxScanBufBytes {
		bufSize = maxScanBufBytes
	}
	if bufSize < headerAndFrameSize {
		bufSize = headerAndFrameSize
	}
	buf := make([]byte, int(bufSize))
	var (
		bufStart int64
		bufEnd   int64
		off      int64
		steps    int
		prevSpan int64
	)
	for size-off >= int64(headerAndFrameSize) {
		if ctx != nil && steps&255 == 0 {
			if err := ctx.Err(); err != nil {
				return false, false, err
			}
		}
		steps++
		if off < bufStart || off+int64(headerAndFrameSize) > bufEnd {
			want := int64(len(buf))
			if prevSpan >= maxScanBufBytes {
				want = headerAndFrameSize
			}
			if rem := size - off; rem < want {
				want = rem
			}
			n, err := r.ReadAt(buf[:want], off)
			if n < headerAndFrameSize {
				if err == nil || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
					return false, true, nil
				}
				return false, false, err
			}
			bufStart = off
			bufEnd = off + int64(n)
		}
		hdr := buf[off-bufStart : off-bufStart+int64(headerAndFrameSize)]
		if hdr[4] != valuelog.Version {
			return false, true, nil
		}
		bodyLen := int64(binary.LittleEndian.Uint32(hdr[16:20]))
		if bodyLen < 0 || bodyLen > size-off-int64(valuelog.HeaderSize) {
			return false, true, nil
		}
		if hdr[5]&valuelogRecordFlagGrouped != 0 && bodyLen >= int64(valuelog.FrameHeaderSize) {
			frameHeader := hdr[valuelog.HeaderSize:]
			if frameHeader[0] == valuelog.FrameVersion &&
				frameHeader[1]&valuelog.FrameFlagCompressed != 0 &&
				binary.LittleEndian.Uint64(frameHeader[4:12]) == 0 &&
				matchesTarget(valuelog.BlockCodec(frameHeader[3])) {
				return true, true, nil
			}
		}
		prevSpan = int64(valuelog.HeaderSize) + bodyLen
		off += prevSpan
	}
	return false, true, nil
}

func fileHasAnyBlockCodecFrames(ctx context.Context, path string, codecs ...valuelog.BlockCodec) (bool, error) {
	if path == "" || len(codecs) == 0 {
		return false, nil
	}
	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return false, nil
		}
		return false, err
	}
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	if err != nil {
		return false, err
	}
	has, _, scanErr := readerAtHasAnyNonDictBlockCodecFramesContext(ctx, f, info.Size(), codecs...)
	return has, scanErr
}

// segmentEncodingSuboptimalForTier reports whether the segment at path contains
// frames encoded with a Gen0 codec suboptimal for the target compresspolicy
// tier/intent (e.g. MinLZ, LZ4, or Snappy when warm/cold ZSTD is preferred).
func segmentEncodingSuboptimalForTier(ctx context.Context, path string, intent compresspolicy.Intent) (bool, error) {
	targets := suboptimalGen0CodecsForIntent(intent)
	if len(targets) == 0 {
		return false, nil
	}
	return fileHasAnyBlockCodecFrames(ctx, path, targets...)
}

func fileHasBlockCodecFrames(ctx context.Context, path string, codec valuelog.BlockCodec) (bool, error) {
	return fileHasAnyBlockCodecFrames(ctx, path, codec)
}

type minLZLaneCandidate struct {
	l                *lane
	expectedPath     string // l.vlogPath observed under l.vlogMu ("" for unopened reopened lane)
	expectedSeq      int    // l.vlogSeq observed under l.vlogMu
	inspectPath      string // on-disk file path containing suboptimal codec frames
	isSharedUnopened bool
}

// inspectSuboptimalLaneOffLock checks one ordinary value-log lane off-lock
// (never holding l.vlogMu across disk reads) and returns a candidate if the
// lane's current segment (or seq-1 behind an active open segment, or an
// unopened reopened lane's persisted seq segment) contains non-dict frames
// encoded with any codec suboptimal for intent with size >= minActiveBytes.
func (db *DB) inspectSuboptimalLaneOffLock(ctx context.Context, l *lane, isAux bool, minActiveBytes int64, intent compresspolicy.Intent) (cand minLZLaneCandidate, activePath string, found bool, err error) {
	return db.inspectLaneForBlockCodecsOffLock(ctx, l, isAux, minActiveBytes, suboptimalGen0CodecsForIntent(intent))
}

// inspectLaneForBlockCodecsOffLock checks one ordinary value-log lane off-lock
// for non-dict frames encoded with any codec in targets.
func (db *DB) inspectLaneForBlockCodecsOffLock(ctx context.Context, l *lane, isAux bool, minActiveBytes int64, targets []valuelog.BlockCodec) (cand minLZLaneCandidate, activePath string, found bool, err error) {
	if db == nil || l == nil || db.isLeafLogAppendLane(l) {
		return minLZLaneCandidate{}, "", false, nil
	}
	if ctx != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return minLZLaneCandidate{}, "", false, ctxErr
		}
	}
	if len(targets) == 0 {
		return minLZLaneCandidate{}, "", false, nil
	}
	l.vlogMu.Lock()
	path := l.vlogPath
	seq := l.vlogSeq
	var size int64
	if l.vlog != nil {
		size = l.vlog.Size()
		if size > 0 {
			if flushErr := l.vlog.Flush(); flushErr != nil {
				l.vlogMu.Unlock()
				return minLZLaneCandidate{}, "", false, flushErr
			}
			size = l.vlog.Size()
		}
	}
	l.vlogMu.Unlock()

	checkFile := func(filePath string, knownSize int64) (bool, error) {
		if filePath == "" {
			return false, nil
		}
		fileSize := knownSize
		if info, statErr := os.Stat(filePath); statErr == nil && info.Size() > fileSize {
			fileSize = info.Size()
		}
		if fileSize <= 0 || (minActiveBytes > 0 && fileSize < minActiveBytes) {
			return false, nil
		}
		return fileHasAnyBlockCodecFrames(ctx, filePath, targets...)
	}

	if path != "" {
		hasSub, scanErr := checkFile(path, size)
		if scanErr != nil {
			return minLZLaneCandidate{}, path, false, scanErr
		}
		if hasSub {
			return minLZLaneCandidate{
				l:            l,
				expectedPath: path,
				expectedSeq:  seq,
				inspectPath:  path,
			}, path, true, nil
		}
		// recentValueLogIDsForProtectedPaths(..., keep=2) also protects seq-1
		// whenever path (seq) is active, so check seq-1 off-lock as well.
		if seq > 1 {
			prevPath := filepath.Join(db.valueLogDirForLane(l), valueLogName(l.id, seq-1))
			hasPrevSub, prevErr := checkFile(prevPath, 0)
			if prevErr != nil {
				return minLZLaneCandidate{}, path, false, prevErr
			}
			if hasPrevSub {
				return minLZLaneCandidate{
					l:            l,
					expectedPath: path,
					expectedSeq:  seq,
					inspectPath:  prevPath,
				}, path, true, nil
			}
		}
		return minLZLaneCandidate{}, path, false, nil
	}

	// Unopened reopened lane (l.vlogPath == "" && l.vlogSeq > 0): skip aux
	// lanes so shared lane 0 is never scanned or rotated redundantly.
	if isAux || seq <= 0 {
		return minLZLaneCandidate{}, "", false, nil
	}
	isShared := db.isSharedNativeRootValueLogAppendLane(l)
	if isShared && uint32(seq) < db.nativeRootValueLogAppendSeq.Load() {
		return minLZLaneCandidate{}, "", false, nil
	}
	inspectPath := filepath.Join(db.valueLogDirForLane(l), valueLogName(l.id, seq))
	hasSub, scanErr := checkFile(inspectPath, 0)
	if scanErr != nil {
		return minLZLaneCandidate{}, "", false, scanErr
	}
	if !hasSub {
		return minLZLaneCandidate{}, "", false, nil
	}
	return minLZLaneCandidate{
		l:                l,
		expectedPath:     "",
		expectedSeq:      seq,
		inspectPath:      inspectPath,
		isSharedUnopened: isShared,
	}, "", true, nil
}

// inspectMinLZLaneOffLock checks one ordinary value-log lane for rewritable
// warm-promotion suboptimal codecs (currently MinLZ; #1187 CP9a covers LZ4/Snappy).
func (db *DB) inspectMinLZLaneOffLock(ctx context.Context, l *lane, isAux bool, minActiveBytes int64) (cand minLZLaneCandidate, activePath string, found bool, err error) {
	warmIntent := db.compressPolicyIntent(compresspolicy.TierGen1WarmRewrite, db.valueLogBlockCodec)
	return db.inspectLaneForBlockCodecsOffLock(ctx, l, isAux, minActiveBytes, rewritableCodecUpgradeCodecs(suboptimalGen0CodecsForIntent(warmIntent)))
}

// SealActiveMinLZValueLogLanesIfCOWIdle seals any active or unopened reopened
// ordinary value-log lane whose current segment size is at least minActiveBytes
// and contains rewritable non-dict suboptimal Gen0 codec frames (currently
// MinLZ; #1187 CP9a covers LZ4/Snappy) under the COW maintenance writer fence,
// only when COW memtables are completely empty.
func (db *DB) SealActiveMinLZValueLogLanesIfCOWIdle(minActiveBytes int64) (rotated int, clean bool, err error) {
	return db.SealActiveMinLZValueLogLanesIfCOWIdleContext(context.Background(), minActiveBytes)
}

// SealActiveMinLZValueLogLanesIfCOWIdleContext is the context-aware variant of
// SealActiveMinLZValueLogLanesIfCOWIdle. Disk scanning is performed off-lock
// before acquiring the COW maintenance writer fence, honoring ctx cancellation,
// and each lane's current path and sequence are re-verified under l.vlogMu
// before rotating.
func (db *DB) SealActiveMinLZValueLogLanesIfCOWIdleContext(ctx context.Context, minActiveBytes int64) (rotated int, clean bool, err error) {
	if db == nil || db.cow == nil {
		return 0, false, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return 0, false, err
	}
	warmIntent := db.compressPolicyIntent(compresspolicy.TierGen1WarmRewrite, db.valueLogBlockCodec)
	// Only seal segments whose codec engine/db ValueLogRewritePlan can currently
	// rewrite under CodecUpgradeToZSTD (MinLZ); follow-up #1187 (CP9a) adds LZ4/Snappy.
	rewritableTargets := rewritableCodecUpgradeCodecs(suboptimalGen0CodecsForIntent(warmIntent))
	var (
		candidates     []minLZLaneCandidate
		activePathSnap = make(map[string]struct{})
		closedSubList  []string
	)
	for i := range db.lanes {
		cand, activePath, found, scanErr := db.inspectLaneForBlockCodecsOffLock(ctx, &db.lanes[i], false, minActiveBytes, rewritableTargets)
		if scanErr != nil {
			return 0, false, scanErr
		}
		if activePath != "" {
			activePathSnap[activePath] = struct{}{}
		}
		if found {
			candidates = append(candidates, cand)
		}
	}
	for _, l := range db.nativeRootValueLogAppendAuxLanesSnapshot() {
		cand, activePath, found, scanErr := db.inspectLaneForBlockCodecsOffLock(ctx, l, true, minActiveBytes, rewritableTargets)
		if scanErr != nil {
			return 0, false, scanErr
		}
		if activePath != "" {
			activePathSnap[activePath] = struct{}{}
		}
		if found {
			candidates = append(candidates, cand)
		}
	}
	for _, retainedPath := range db.valueOnlyLogPaths(db.valueLogRetainedPaths()) {
		if err := ctx.Err(); err != nil {
			return 0, false, err
		}
		if _, isActive := activePathSnap[retainedPath]; isActive {
			continue
		}
		isSub, scanErr := fileHasAnyBlockCodecFrames(ctx, retainedPath, rewritableTargets...)
		if scanErr != nil {
			if ctx.Err() != nil {
				return 0, false, scanErr
			}
			continue
		}
		if isSub {
			closedSubList = append(closedSubList, retainedPath)
		}
	}
	if err := ctx.Err(); err != nil {
		return 0, false, err
	}
	if len(candidates) == 0 && len(closedSubList) == 0 {
		return 0, true, nil
	}

	err = db.runWithBackendMaintenanceOptions(backendMaintenanceOptions{skipCheckpoint: true, completeAdmittedCOW: true}, func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if db.closing.Load() {
			return backenddb.ErrClosed
		}
		if !db.cowHasNoUnflushedWritesLocked() {
			return nil
		}
		clean = true
		activePaths := make(map[string]struct{})
		for _, cand := range candidates {
			l := cand.l
			l.vlogMu.Lock()
			if l.vlogPath != cand.expectedPath || l.vlogSeq != cand.expectedSeq ||
				(cand.isSharedUnopened && !db.nativeRootValueLogSeqWrapped.Load() && uint32(l.vlogSeq) < db.nativeRootValueLogAppendSeq.Load()) {
				if l.vlogPath != "" {
					activePaths[l.vlogPath] = struct{}{}
				}
				l.vlogMu.Unlock()
				continue
			}
			if cand.expectedPath != "" && l.vlogRetainedPath == cand.expectedPath {
				l.vlogRetainedPath = ""
			}
			rotErr := db.rotateValueLogForCodecUpgradeMuHeld(l)
			newPath := l.vlogPath
			l.vlogMu.Unlock()
			if newPath != "" {
				activePaths[newPath] = struct{}{}
			}
			if rotErr != nil {
				return rotErr
			}
			if cand.inspectPath != "" && (cand.expectedPath == "" || cand.inspectPath == cand.expectedPath) {
				db.forgetValueLogRetain(cand.inspectPath)
			}
			rotated++
		}
		// Since cowHasNoUnflushedWritesLocked() holds under the COW maintenance
		// fence, no unflushed pointers reference any already-closed ordinary
		// suboptimal segment either; drop retained pins on closed segments so
		// CompactStorageFull can rewrite and GC them in the same pass.
		for _, retainedPath := range closedSubList {
			if _, isActive := activePaths[retainedPath]; isActive {
				continue
			}
			db.forgetValueLogRetain(retainedPath)
		}
		return nil
	})
	return rotated, clean, err
}
