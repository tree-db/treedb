package db

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"treedb.dev/internal/collectionwal"
	"treedb.dev/internal/commitlog"
	"treedb.dev/internal/crc"
	"treedb.dev/internal/crypto"
	"treedb.dev/internal/lockfile"
	"treedb.dev/internal/rootpublication"
	"treedb.dev/internal/valuelog"
)

// SnapshotPolicy controls preparation of a closed, private build directory.
type SnapshotPolicy struct {
	// SegmentTargetBytes controls the consolidation decision and offline rotation.
	// Zero selects 128 MiB. Individual frames can exceed the target.
	SegmentTargetBytes int64
	// VerifyOnly forbids rewriting, including on command-WAL stores.
	VerifyOnly bool
	// ReadOnlySource requires VerifyOnly and shares an existing LOCK without
	// creating or modifying it. Use this when copying a borrowed source.
	ReadOnlySource bool
	// EncryptionKeyRing optionally supplies decryption keys for VerifyOnly
	// inspection of encrypted stores.
	EncryptionKeyRing crypto.KeyRing
	// Stage may read the verified files while the database lock is held.
	// It must not reopen or modify the DB. Publish only after PrepareSnapshot succeeds.
	Stage func(context.Context, SnapshotPreparation) error
}

// SnapshotLayout counts nonempty segment files, including system value logs.
type SnapshotLayout struct {
	ValueFiles, LeafFiles int
	ValueBytes, LeafBytes int64
}

// SnapshotPreparation describes the verified local artifact.
type SnapshotPreparation struct {
	Before, After SnapshotLayout
	// NeedsRewrite reports whether Before meets the consolidation threshold
	// (including when VerifyOnly prevents the operation) or, during writable
	// preparation, contains oversized grouped frames.
	NeedsRewrite bool
	Rewritten    bool
	SkipReason   string
	Rewrite      ValueLogRewriteStats
}

func snapshotLayout(dir string, target int64) (SnapshotLayout, bool, error) {
	var result SnapshotLayout
	segments, err := listValueLogSegments(dir)
	if err != nil {
		return result, false, err
	}
	var ordinary SnapshotLayout
	leafDir := resolveStorageLayout(dir).leafVLogDir
	for _, seg := range segments {
		if seg.size == 0 {
			continue
		}
		if filepath.Dir(seg.path) == leafDir {
			result.LeafFiles++
			result.LeafBytes += seg.size
		} else {
			result.ValueFiles++
			result.ValueBytes += seg.size
			if uint32(seg.lane) != SystemValueLogLaneID {
				ordinary.ValueFiles++
				ordinary.ValueBytes += seg.size
			}
		}
	}
	// Require room to eliminate at least one file per affected stream.
	// Individually full segments are not evidence of fragmentation.
	sparse := func(files int, size int64) bool {
		return files > 1 && (size-1)/target < int64(files-1)
	}
	return result, sparse(ordinary.ValueFiles, ordinary.ValueBytes) || sparse(result.LeafFiles, result.LeafBytes), nil
}

// PrepareSnapshot verifies a checkpointed, closed store. Rewriting requires sole ownership.
// It never runs recovery on a dirty input. On failure discard the working copy.
func PrepareSnapshot(ctx context.Context, dir string, policy SnapshotPolicy) (out SnapshotPreparation, retErr error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return out, err
	}
	if dir == "" {
		return out, errors.New("snapshot directory required")
	}
	target := policy.SegmentTargetBytes
	if target < 0 {
		return out, errors.New("negative snapshot segment target")
	}
	if target == 0 {
		target = defaultValueLogRewriteSegmentBytes
	}
	dir = filepath.Clean(dir)
	fi, err := os.Lstat(filepath.Join(dir, indexFileName))
	if err != nil {
		return out, err
	}
	if !fi.Mode().IsRegular() {
		return out, errors.New("snapshot requires regular index.db")
	}
	if policy.EncryptionKeyRing != nil && !policy.VerifyOnly {
		return out, errors.New("snapshot encryption key ring requires VerifyOnly")
	}
	acquire := lockfile.Acquire
	if policy.ReadOnlySource {
		if !policy.VerifyOnly {
			return out, errors.New("read-only snapshot source requires VerifyOnly")
		}
		acquire = lockfile.AcquireShared
	}
	lock, err := acquire(filepath.Join(dir, "LOCK"))
	if err != nil {
		return out, err
	}
	defer func() {
		if !recoveryCleanupOwnsLockV6(retErr, lock) {
			retErr = errors.Join(retErr, lock.Close())
		}
	}()
	for _, name := range []string{indexNewFileName, indexBakFileName, indexReadyFileName} {
		if _, err := os.Lstat(filepath.Join(dir, name)); err == nil {
			return out, fmt.Errorf("%w: unfinished swap %s", ErrRecoveryRequired, name)
		} else if !os.IsNotExist(err) {
			return out, err
		}
	}
	profile, _, err := LoadPersistedDurabilityProfile(dir)
	if err != nil {
		return out, err
	}
	opts := Options{
		Dir:                    dir,
		ResolvedProfile:        profile,
		ReadOnly:               true,
		DisableBackgroundPrune: true,
		ChunkSize:              defaultChunkSize,
		EncryptionKeyRing:      policy.EncryptionKeyRing,
	}
	if err := applyFormatConfigForMaintenanceWithOptions(&opts, policy.VerifyOnly); err != nil {
		return out, err
	}
	if err := collectionwal.RequireCleanForOfflineMaintenance(dir); err != nil {
		return out, err
	}
	wal, err := listRecoverySegmentsWithOptions(dir, opts.CommandWAL)
	if err != nil {
		return out, err
	}
	for _, seg := range wal {
		if !seg.valueLog && !(opts.CommandWAL && commitlog.IsCommandSegmentName(filepath.Base(seg.path))) {
			return out, fmt.Errorf("%w: dirty log %s", ErrRecoveryRequired, filepath.Base(seg.path))
		}
	}
	layout, rewrite, err := snapshotLayout(dir, target)
	if err != nil {
		return out, err
	}
	out.Before, out.After, out.NeedsRewrite = layout, layout, rewrite
	before, err := inspectPreparedSnapshot(ctx, opts, lock, !policy.VerifyOnly)
	if err != nil {
		return out, err
	}
	if !policy.VerifyOnly && !rewrite {
		// Enforce the portable 256 KiB grouped-frame cap (#747) even when a
		// single-segment store does not need segment consolidation.
		oversized, err := snapshotHasOversizedGroupedFrame(ctx, dir, rewriteBlockBatchZSTDMaxRawBytes)
		if err != nil {
			return out, err
		}
		if oversized {
			rewrite = true
			out.NeedsRewrite = true
		}
	}
	switch {
	case policy.VerifyOnly:
		out.SkipReason = "verification only"
	case !rewrite:
		out.SkipReason = "no excess segments at the rewrite target"
	default:
		if err := ctx.Err(); err != nil {
			return out, err
		}
		rewriteOpts := opts
		// The offline writer takes its segment target from this legacy option.
		rewriteOpts.WALMaxSegmentBytes = target
		// Keep portable grouped frames bounded to 256 KiB (#747) so readonly's
		// 4 MiB FIFO cache is not thrashed, without altering ordinary defaults.
		out.Rewrite, err = valueLogRewriteOfflineLocked(rewriteOpts, lock, rewriteBlockBatchZSTDMaxRawBytes)
		if err != nil {
			return out, err
		}
		out.Rewritten = true
		if err := ctx.Err(); err != nil {
			return out, err
		}
		after, err := inspectPreparedSnapshot(ctx, opts, lock, true)
		if err != nil {
			return out, err
		}
		if before != after {
			return out, errors.New("snapshot visible data changed during rewrite")
		}
		out.After, _, err = snapshotLayout(dir, target)
		if err != nil {
			return out, err
		}
	}
	if err := ctx.Err(); err != nil {
		return out, err
	}
	if policy.Stage != nil {
		if err := policy.Stage(ctx, out); err != nil {
			return out, err
		}
	}
	return out, ctx.Err()
}

func snapshotHasOversizedGroupedFrame(ctx context.Context, dir string, maxRawBytes int) (bool, error) {
	if maxRawBytes <= 0 {
		return false, nil
	}
	segments, err := listValueLogSegments(dir)
	if err != nil {
		return false, err
	}
	leafDir := resolveStorageLayout(dir).leafVLogDir
	for _, seg := range segments {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if seg.size == 0 || filepath.Dir(seg.path) == leafDir || uint32(seg.lane) == SystemValueLogLaneID {
			continue
		}
		oversized, err := segmentHasOversizedGroupedFrame(ctx, seg.path, maxRawBytes)
		if err != nil {
			return false, err
		}
		if oversized {
			return true, nil
		}
	}
	return false, nil
}

func segmentHasOversizedGroupedFrame(ctx context.Context, path string, maxRawBytes int) (bool, error) {
	const (
		recordFlagGrouped byte = 1 << 0
		maxFramePrefixLen      = valuelog.FrameHeaderSize + (valuelog.MaxFrameK * 8) + ((valuelog.MaxFrameK + 1) * 4)
	)
	f, err := os.Open(path)
	if err != nil {
		return false, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return false, err
	}
	size := info.Size()
	if size < int64(valuelog.HeaderSize+valuelog.FrameHeaderSize) {
		return false, nil
	}
	br := bufio.NewReaderSize(f, 64<<10)
	var (
		recordHeader [valuelog.HeaderSize]byte
		prefixBuf    [maxFramePrefixLen]byte
		crcBuf       [32 << 10]byte
		off          int64
	)
	for off+int64(valuelog.HeaderSize+valuelog.FrameHeaderSize) <= size {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if _, err := io.ReadFull(br, recordHeader[:]); err != nil {
			return false, err
		}
		if recordHeader[4] != valuelog.Version {
			return false, fmt.Errorf("%w: invalid record version %d in %s at offset %d", valuelog.ErrCorrupt, recordHeader[4], filepath.Base(path), off)
		}
		bodyLen := int64(binary.LittleEndian.Uint32(recordHeader[16:20]))
		if bodyLen < 0 || bodyLen > size-off-int64(valuelog.HeaderSize) {
			return false, fmt.Errorf("%w: out-of-bounds record body length %d in %s at offset %d", valuelog.ErrCorrupt, bodyLen, filepath.Base(path), off)
		}
		isGrouped := recordHeader[5]&recordFlagGrouped != 0
		if isGrouped && bodyLen < int64(valuelog.FrameHeaderSize) {
			return false, fmt.Errorf("%w: truncated grouped record body length %d in %s at offset %d", valuelog.ErrCorrupt, bodyLen, filepath.Base(path), off)
		}
		// Stream-verify record CRC32C while retaining the bounded frame prefix
		// so grouped-frame inspection requires zero extra file reads.
		wantCRC := binary.LittleEndian.Uint32(recordHeader[0:4])
		sum := crc.Update(0, recordHeader[4:])
		prefixCaptured := 0
		rem := bodyLen
		if isGrouped {
			prefixWant := len(prefixBuf)
			if rem < int64(prefixWant) {
				prefixWant = int(rem)
			}
			for prefixCaptured < prefixWant {
				if err := ctx.Err(); err != nil {
					return false, err
				}
				n, err := br.Read(prefixBuf[prefixCaptured:prefixWant])
				if n > 0 {
					sum = crc.Update(sum, prefixBuf[prefixCaptured:prefixCaptured+n])
					prefixCaptured += n
					rem -= int64(n)
				}
				if err != nil {
					return false, err
				}
			}
		}
		for rem > 0 {
			if err := ctx.Err(); err != nil {
				return false, err
			}
			n := len(crcBuf)
			if rem < int64(n) {
				n = int(rem)
			}
			if _, err := io.ReadFull(br, crcBuf[:n]); err != nil {
				return false, err
			}
			sum = crc.Update(sum, crcBuf[:n])
			rem -= int64(n)
		}
		if sum != wantCRC {
			return false, fmt.Errorf("%w: record crc mismatch in %s at offset %d", valuelog.ErrCorrupt, filepath.Base(path), off)
		}
		if isGrouped {
			frameHeader := prefixBuf[:valuelog.FrameHeaderSize]
			if frameHeader[0] == valuelog.FrameVersion {
				k := int(frameHeader[2])
				if k > 1 && k <= valuelog.MaxFrameK {
					prefixLen := valuelog.FrameHeaderSize + (k * 8) + ((k + 1) * 4)
					if bodyLen < int64(prefixLen) || prefixCaptured < prefixLen {
						return false, fmt.Errorf("%w: truncated grouped frame prefix length %d < %d in %s at offset %d", valuelog.ErrCorrupt, bodyLen, prefixLen, filepath.Base(path), off)
					}
					if uint64(binary.LittleEndian.Uint32(prefixBuf[prefixLen-4:prefixLen])) > uint64(maxRawBytes) {
						return true, nil
					}
				}
			}
		}
		off += int64(valuelog.HeaderSize) + bodyLen
	}
	return false, nil
}

func inspectPreparedSnapshot(ctx context.Context, opts Options, lock *lockfile.Lock, rewriteMode bool) (digest [32]byte, retErr error) {
	d, err := openReadOnlyNoLockWithRegistryV6(opts, nil, lock)
	if err != nil {
		return digest, err
	}
	source := d.idx.Load()
	source.retainOfflineSourceV1(d, lock)
	defer func() {
		metadata, charge, completionErr := source.finishOfflineSourceV1(retErr)
		retErr = completionErr
		if metadata != nil && charge != 0 {
			metadata.RemovePending(charge)
		}
	}()
	if rewriteMode && d.hasSystemTemplateDefs(source.pager, d.valueLogManager) {
		return digest, fmt.Errorf("%w: template definitions require verification-only preparation", rootpublication.ErrUnresolvedResource)
	}
	roots, err := d.CaptureRecoverableRootSetForInspection(ctx)
	if err != nil {
		return digest, err
	}
	defer func() { retErr = errors.Join(retErr, roots.ReleaseWithError()) }()
	visible := false
	for _, root := range roots.Roots() {
		snap := roots.AcquireSnapshotForRoot(root)
		if snap == nil {
			return digest, ErrRecoveryRequired
		}
		// Only this private snapshot traverses immutable logs under the preparation lock.
		if set, ok := snap.reader.vlogs.(*valuelog.Set); ok && set != nil {
			snap.reader.vlogs = snapshotLogs{set}
		}
		sum, err := snapshotRootDigest(ctx, snap, root)
		if err := errors.Join(err, snap.Close()); err != nil {
			return digest, err
		}
		if root.Visible {
			visible = true
			digest = sum
		}
	}
	if !visible {
		return digest, ErrRecoveryRequired
	}
	return digest, roots.Revalidate()
}

type snapshotLogs struct{ *valuelog.Set }

// A collections-only store can have an empty user tree. Include its system
// catalog and every referenced tree. Physical page IDs change on rewrite,
// so replace them with first-seen ordinals, preserving descriptor aliases.
func snapshotRootDigest(ctx context.Context, snap *Snapshot, root RecoverableRoot) (out [32]byte, err error) {
	ids := []uint64{root.UserRootPageID, root.SystemRootPageID}
	ordinals := map[uint64]uint64{}
	total := sha256.New()
	var sizes [16]byte
	for i := 0; i < len(ids); i++ {
		if err := ctx.Err(); err != nil {
			return out, err
		}
		h := sha256.New()
		if ids[i] != 0 {
			it, err := snap.IteratorAtRoot(ids[i], nil, nil)
			if err != nil {
				return out, err
			}
			scan := func() error {
				for ; it.Valid(); it.Next() {
					if err := ctx.Err(); err != nil {
						return err
					}
					k, v := it.Key(), it.Value()
					// A failed value read invalidates the iterator. Next would panic.
					if err := it.Error(); err != nil {
						return err
					}
					if i == 1 {
						overlay := bytes.HasPrefix(k, vacuumCollectionRootOverlayDescriptorPrefixBytes)
						if overlay || bytes.HasPrefix(k, vacuumCollectionRootDescriptorPrefixBytes) {
							targets, err := decodeCollectionRootDescriptorRootIDs(k, v, overlay)
							if err != nil {
								return err
							}
							v = make([]byte, len(v))
							for j, id := range targets {
								if id == 0 {
									continue
								}
								if ordinals[id] == 0 {
									ids = append(ids, id)
									ordinals[id] = uint64(len(ids) - 2)
								}
								binary.BigEndian.PutUint64(v[j*8:], ordinals[id])
							}
						}
					}
					binary.BigEndian.PutUint64(sizes[:8], uint64(len(k)))
					binary.BigEndian.PutUint64(sizes[8:], uint64(len(v)))
					h.Write(sizes[:])
					h.Write(k)
					h.Write(v)
				}
				return it.Error()
			}
			if err := errors.Join(scan(), it.Close()); err != nil {
				return out, err
			}
		}
		total.Write(h.Sum(nil))
	}
	copy(out[:], total.Sum(nil))
	return out, nil
}
