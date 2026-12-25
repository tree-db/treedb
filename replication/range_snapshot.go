package replication

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"io"
	"os"
	"strconv"

	treedb "treedb.dev"
)

const (
	rangeSnapMagic       = "TDRS"
	rangeSnapVersionV1   = uint8(1)
	rangeSnapFlagSysNS   = uint8(1 << 0)
	rangeSnapTagRecord   = uint8(1)
	rangeSnapTagTrailer  = uint8(2)
	defaultRangeBatchLen = 64 << 10
	maxInMemStageBytes   = 4 << 20
	maxRangeSnapKeyBytes = 64 << 10
	maxRangeSnapValBytes = 64 << 20
)

const (
	subspaceRaw    uint8 = 1
	subspaceIntent uint8 = 2
	subspaceTxn    uint8 = 3
	subspaceMVCC   uint8 = 4
	subspaceMeta   uint8 = 5
)

// RangeSnapshotCutOptions configures streaming export, install, and purge of a
// single logical key-range inside a shared *treedb.DB.
type RangeSnapshotCutOptions struct {
	// Bounds defines the logical [StartKey, EndKey) exported, installed, or purged.
	Bounds RangeBounds
	// KeyPrefix selects the legacy replication metadata namespace when
	// UseSystemRangeNamespace is false.
	KeyPrefix string
	// UseSystemRangeNamespace selects "\x00sys/range/<PartitionID>/..." for
	// persisted watermark and idempotency records.
	UseSystemRangeNamespace bool
	// Applier, when non-nil, briefly serializes watermark verification +
	// point-in-time Snapshot capture (on export) or range install against
	// concurrent Apply calls for the same partition, releasing the lock before
	// streaming bytes so sibling and same-range writes are not stalled.
	Applier *StateApplier
	// Sync commits install/purge batches synchronously when true.
	Sync bool
	// BatchBytes bounds per-batch memory during install/purge (default 64 KiB).
	BatchBytes int
}

// RangeSnapshotStats reports counts and integrity metadata for an exported or
// installed range snapshot stream.
type RangeSnapshotStats struct {
	Watermark    Watermark
	Bounds       RangeBounds
	RawKeys      uint64
	IntentKeys   uint64
	TxnKeys      uint64
	MVCCKeys     uint64
	MetaKeys     uint64
	TotalBytes   uint64
	StreamCRC32C uint32
}

// RangePurgeStats reports keys deleted and batches committed by PurgeRangeKeys.
type RangePurgeStats struct {
	RawKeys    uint64
	IntentKeys uint64
	TxnKeys    uint64
	MVCCKeys   uint64
	MetaKeys   uint64
	Batches    uint64
}

func resolveRangeNamespace(db *treedb.DB, opts RangeSnapshotCutOptions) (useSysRange bool, keyPrefix string, err error) {
	if opts.Applier != nil {
		if opts.Applier.db != db {
			return false, "", errors.New("replication: opts.Applier does not match db")
		}
		if opts.UseSystemRangeNamespace && !opts.Applier.useSysRange {
			return false, "", errors.New("replication: opts.UseSystemRangeNamespace does not match opts.Applier")
		}
		if !opts.UseSystemRangeNamespace && opts.KeyPrefix != "" {
			norm, pErr := normalizeAndValidateKeyPrefix(opts.KeyPrefix)
			if pErr != nil {
				return false, "", pErr
			}
			if opts.Applier.useSysRange || norm != opts.Applier.keyPrefix {
				return false, "", fmt.Errorf("replication: opts.KeyPrefix %q does not match Applier namespace", norm)
			}
		}
		return opts.Applier.useSysRange, opts.Applier.keyPrefix, nil
	}
	if opts.UseSystemRangeNamespace {
		if opts.KeyPrefix != "" && opts.KeyPrefix != SystemRangePrefix {
			return false, "", fmt.Errorf("replication: custom KeyPrefix %q cannot be combined with UseSystemRangeNamespace", opts.KeyPrefix)
		}
		return true, SystemRangePrefix, nil
	}
	norm, pErr := normalizeAndValidateKeyPrefix(opts.KeyPrefix)
	if pErr != nil {
		return false, "", pErr
	}
	return false, norm, nil
}

func legacyMetaNamespacePrefix(keyPrefix string) []byte {
	out := make([]byte, 0, len(keyPrefix)+1)
	out = append(out, keyPrefix...)
	out = append(out, 0x00)
	return out
}

func rawSubspaceFilter(useSysRange bool, keyPrefix string) func([]byte) bool {
	if useSysRange {
		return nil
	}
	legacyPrefix := legacyMetaNamespacePrefix(keyPrefix)
	return func(k []byte) bool {
		return !bytes.HasPrefix(k, legacyPrefix)
	}
}

func legacyPartitionMetaPrefixes(keyPrefix, partitionID string) (wmKey, idemPrefix, ringPrefix []byte) {
	wmKey = watermarkKeyFor(false, keyPrefix, partitionID)
	partLen := strconv.Itoa(len(partitionID))

	idemPrefix = make([]byte, 0, len(keyPrefix)+6+len(partLen)+1+len(partitionID)+1)
	idemPrefix = append(idemPrefix, keyPrefix...)
	idemPrefix = append(idemPrefix, 0)
	idemPrefix = append(idemPrefix, "idem/"...)
	idemPrefix = append(idemPrefix, partLen...)
	idemPrefix = append(idemPrefix, ':')
	idemPrefix = append(idemPrefix, partitionID...)
	idemPrefix = append(idemPrefix, '/')

	ringPrefix = make([]byte, 0, len(keyPrefix)+6+len(partLen)+1+len(partitionID)+1)
	ringPrefix = append(ringPrefix, keyPrefix...)
	ringPrefix = append(ringPrefix, 0)
	ringPrefix = append(ringPrefix, "ring/"...)
	ringPrefix = append(ringPrefix, partLen...)
	ringPrefix = append(ringPrefix, ':')
	ringPrefix = append(ringPrefix, partitionID...)
	ringPrefix = append(ringPrefix, '/')
	return wmKey, idemPrefix, ringPrefix
}

func keyMatchesPartitionMeta(key []byte, useSysRange bool, keyPrefix, partitionID string) bool {
	if useSysRange {
		return bytes.HasPrefix(key, systemRangeMetaPrefix(partitionID))
	}
	wmKey, idemPrefix, ringPrefix := legacyPartitionMetaPrefixes(keyPrefix, partitionID)
	return bytes.Equal(key, wmKey) || bytes.HasPrefix(key, idemPrefix) || bytes.HasPrefix(key, ringPrefix)
}

type hashTeeWriter struct {
	bw *bufio.Writer
	h  hash.Hash32
	n  uint64
}

func (w *hashTeeWriter) Write(p []byte) (int, error) {
	_, _ = w.h.Write(p)
	n, err := w.bw.Write(p)
	w.n += uint64(n)
	return n, err
}

func writeRangeSnapHeader(dst io.Writer, wm Watermark, bounds RangeBounds, useSysRange bool) error {
	var flags uint8
	if useSysRange {
		flags |= rangeSnapFlagSysNS
	}
	bodyLen := 4 + 1 + 1 + 8*3 + 4*3 + len(wm.PartitionID) + len(bounds.StartKey) + len(bounds.EndKey)
	buf := make([]byte, bodyLen+4)
	copy(buf[0:4], rangeSnapMagic)
	buf[4] = rangeSnapVersionV1
	buf[5] = flags
	binary.BigEndian.PutUint64(buf[6:14], wm.Epoch)
	binary.BigEndian.PutUint64(buf[14:22], wm.Term)
	binary.BigEndian.PutUint64(buf[22:30], wm.Index)
	binary.BigEndian.PutUint32(buf[30:34], uint32(len(wm.PartitionID)))
	binary.BigEndian.PutUint32(buf[34:38], uint32(len(bounds.StartKey)))
	binary.BigEndian.PutUint32(buf[38:42], uint32(len(bounds.EndKey)))
	off := 42
	off += copy(buf[off:], wm.PartitionID)
	off += copy(buf[off:], bounds.StartKey)
	off += copy(buf[off:], bounds.EndKey)
	binary.BigEndian.PutUint32(buf[off:off+4], crc32cSum(buf[:off]))
	_, err := dst.Write(buf)
	return err
}

func writeRangeSnapRecord(dst io.Writer, subspace uint8, key, val []byte, scratch *[]byte) error {
	recLen := 1 + 1 + 4 + 4 + len(key) + len(val) + 4
	if cap(*scratch) < recLen {
		*scratch = make([]byte, recLen)
	}
	buf := (*scratch)[:recLen]
	buf[0] = rangeSnapTagRecord
	buf[1] = subspace
	binary.BigEndian.PutUint32(buf[2:6], uint32(len(key)))
	binary.BigEndian.PutUint32(buf[6:10], uint32(len(val)))
	off := 10
	off += copy(buf[off:], key)
	off += copy(buf[off:], val)
	binary.BigEndian.PutUint32(buf[off:off+4], crc32cSum(buf[:off]))
	_, err := dst.Write(buf)
	return err
}

func writeRangeSnapTrailer(dst io.Writer, recordCount uint64, streamCRC uint32) error {
	var buf [1 + 8 + 4 + 4]byte
	buf[0] = rangeSnapTagTrailer
	binary.BigEndian.PutUint64(buf[1:9], recordCount)
	binary.BigEndian.PutUint32(buf[9:13], streamCRC)
	binary.BigEndian.PutUint32(buf[13:17], crc32cSum(buf[:13]))
	_, err := dst.Write(buf[:])
	return err
}

// ExportRangeSnapshotCutStream acquires a point-in-time COW snapshot of db at
// consensus watermark wm and streams all keys belonging to opts.Bounds across:
//   - raw non-NUL user keys in [StartKey, EndKey),
//   - co-located \x00sys/intent/ and \x00sys/txn/ keys in [StartKey, EndKey),
//   - physical \x00TDBMVCC\x01 versions for logical [StartKey, EndKey), and
//   - persisted watermark/idempotency metadata for wm.PartitionID.
//
// When opts.Applier is non-nil, the partition apply lock is held only long
// enough to verify wm and capture db.AcquireSnapshot(), then released before
// streaming bytes so foreground writes on this range and sibling ranges are
// never blocked.
func ExportRangeSnapshotCutStream(
	ctx context.Context,
	db *treedb.DB,
	w io.Writer,
	wm Watermark,
	opts RangeSnapshotCutOptions,
) (RangeSnapshotStats, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return RangeSnapshotStats{}, err
	}
	if db == nil {
		return RangeSnapshotStats{}, errors.New("replication: db is nil")
	}
	if w == nil {
		return RangeSnapshotStats{}, errors.New("replication: writer is nil")
	}
	if err := validateWatermark(wm); err != nil {
		return RangeSnapshotStats{}, err
	}
	if err := opts.Bounds.Validate(); err != nil {
		return RangeSnapshotStats{}, err
	}
	mvccStart, mvccEnd, err := opts.Bounds.MVCCPhysicalBounds()
	if err != nil {
		return RangeSnapshotStats{}, err
	}
	useSysRange, keyPrefix, err := resolveRangeNamespace(db, opts)
	if err != nil {
		return RangeSnapshotStats{}, err
	}

	var unlock func()
	if opts.Applier != nil {
		var lockErr error
		unlock, lockErr = acquirePartitionLock(ctx, db, keyPrefix, wm.PartitionID)
		if lockErr != nil {
			return RangeSnapshotStats{}, lockErr
		}
	}

	// Verify persisted watermark and capture immutable point-in-time COW
	// snapshot under the partition lock, then release the lock immediately.
	meta, hasWM, err := readPersistedWatermarkFor(db, useSysRange, keyPrefix, wm.PartitionID)
	if err != nil {
		if unlock != nil {
			unlock()
		}
		return RangeSnapshotStats{}, err
	}
	if !hasWM {
		if unlock != nil {
			unlock()
		}
		return RangeSnapshotStats{}, fmt.Errorf("%w: partition %q has no persisted watermark (want %+v)", ErrWatermarkMismatch, wm.PartitionID, wm)
	}
	persistedWM := Watermark{
		PartitionID: wm.PartitionID,
		Epoch:       meta.epoch,
		Term:        meta.term,
		Index:       meta.index,
	}
	if persistedWM != wm {
		if unlock != nil {
			unlock()
		}
		return RangeSnapshotStats{}, fmt.Errorf("%w: partition %q persisted watermark %+v != requested %+v", ErrWatermarkMismatch, wm.PartitionID, persistedWM, wm)
	}

	snap := db.AcquireSnapshot()
	if unlock != nil {
		unlock()
	}
	if snap == nil {
		return RangeSnapshotStats{}, treedb.ErrClosed
	}
	defer func() { _ = snap.Close() }()

	bw := bufio.NewWriterSize(w, 64<<10)
	tee := &hashTeeWriter{bw: bw, h: newCRC32CHash()}
	if err := writeRangeSnapHeader(tee, wm, opts.Bounds, useSysRange); err != nil {
		return RangeSnapshotStats{}, err
	}

	stats := RangeSnapshotStats{
		Watermark: wm,
		Bounds:    opts.Bounds.Clone(),
	}
	var (
		recordCount uint64
		scratch     []byte
	)

	streamRange := func(subspace uint8, start, end []byte, filter func(k []byte) bool) error {
		it, itErr := snap.Iterator(start, end)
		if itErr != nil {
			return itErr
		}
		defer func() { _ = it.Close() }()
		for ; it.Valid(); it.Next() {
			if err := ctx.Err(); err != nil {
				return err
			}
			k := it.Key()
			if filter != nil && !filter(k) {
				continue
			}
			v := it.Value()
			if err := writeRangeSnapRecord(tee, subspace, k, v, &scratch); err != nil {
				return err
			}
			recordCount++
			switch subspace {
			case subspaceRaw:
				stats.RawKeys++
			case subspaceIntent:
				stats.IntentKeys++
			case subspaceTxn:
				stats.TxnKeys++
			case subspaceMVCC:
				stats.MVCCKeys++
			case subspaceMeta:
				stats.MetaKeys++
			}
		}
		return it.Error()
	}

	rawStart, rawEnd := opts.Bounds.RawSubspaceBounds()
	if err := streamRange(subspaceRaw, rawStart, rawEnd, rawSubspaceFilter(useSysRange, keyPrefix)); err != nil {
		return RangeSnapshotStats{}, err
	}
	intentStart, intentEnd := opts.Bounds.intentSubspaceBounds()
	if err := streamRange(subspaceIntent, intentStart, intentEnd, opts.Bounds.AllowsBatchKey); err != nil {
		return RangeSnapshotStats{}, err
	}
	txnStart, txnEnd := opts.Bounds.txnSubspaceBounds()
	if err := streamRange(subspaceTxn, txnStart, txnEnd, opts.Bounds.AllowsBatchKey); err != nil {
		return RangeSnapshotStats{}, err
	}
	if err := streamRange(subspaceMVCC, mvccStart, mvccEnd, nil); err != nil {
		return RangeSnapshotStats{}, err
	}

	if useSysRange {
		metaStart := systemRangeMetaPrefix(wm.PartitionID)
		metaEnd := prefixUpperBound(metaStart)
		if err := streamRange(subspaceMeta, metaStart, metaEnd, nil); err != nil {
			return RangeSnapshotStats{}, err
		}
	} else {
		wmKey, idemPrefix, ringPrefix := legacyPartitionMetaPrefixes(keyPrefix, wm.PartitionID)
		if wmRaw, getErr := snap.Get(wmKey); getErr == nil && len(wmRaw) > 0 {
			if err := writeRangeSnapRecord(tee, subspaceMeta, wmKey, wmRaw, &scratch); err != nil {
				return RangeSnapshotStats{}, err
			}
			recordCount++
			stats.MetaKeys++
		} else if getErr != nil && !errors.Is(getErr, treedb.ErrKeyNotFound) {
			return RangeSnapshotStats{}, getErr
		}
		if err := streamRange(subspaceMeta, idemPrefix, prefixUpperBound(idemPrefix), nil); err != nil {
			return RangeSnapshotStats{}, err
		}
		if err := streamRange(subspaceMeta, ringPrefix, prefixUpperBound(ringPrefix), nil); err != nil {
			return RangeSnapshotStats{}, err
		}
	}

	streamCRC := tee.h.Sum32()
	if err := writeRangeSnapTrailer(bw, recordCount, streamCRC); err != nil {
		return RangeSnapshotStats{}, err
	}
	if err := bw.Flush(); err != nil {
		return RangeSnapshotStats{}, err
	}
	stats.TotalBytes = tee.n + 17
	stats.StreamCRC32C = streamCRC
	return stats, nil
}

type stagedKV struct {
	subspace uint8
	key      []byte
	val      []byte
}

// stagedRangeRecords buffers verified snapshot records in memory up to
// maxInMemStageBytes and transparently spills to a temporary file for larger
// ranges so InstallRangeSnapshotCutStream guarantees zero partial DB installs
// on corrupt/truncated streams without exhausting RAM.
type stagedRangeRecords struct {
	memBytes int
	mem      []stagedKV
	file     *os.File
	fileBW   *bufio.Writer
	count    uint64
}

func (s *stagedRangeRecords) append(subspace uint8, key, val []byte) error {
	s.count++
	entrySize := 1 + 4 + 4 + len(key) + len(val)
	if s.file == nil && s.memBytes+entrySize <= maxInMemStageBytes {
		kCopy := make([]byte, len(key))
		copy(kCopy, key)
		vCopy := make([]byte, len(val))
		copy(vCopy, val)
		s.mem = append(s.mem, stagedKV{subspace: subspace, key: kCopy, val: vCopy})
		s.memBytes += entrySize
		return nil
	}
	if s.file == nil {
		f, err := os.CreateTemp("", "treedb-rangesnap-stage-*")
		if err != nil {
			return err
		}
		s.file = f
		s.fileBW = bufio.NewWriterSize(f, 64<<10)
		for _, rec := range s.mem {
			if err := writeStagedRecord(s.fileBW, rec.subspace, rec.key, rec.val); err != nil {
				return err
			}
		}
		s.mem = nil
		s.memBytes = 0
	}
	return writeStagedRecord(s.fileBW, subspace, key, val)
}

func writeStagedRecord(w io.Writer, subspace uint8, key, val []byte) error {
	var hdr [9]byte
	hdr[0] = subspace
	binary.BigEndian.PutUint32(hdr[1:5], uint32(len(key)))
	binary.BigEndian.PutUint32(hdr[5:9], uint32(len(val)))
	if _, err := w.Write(hdr[:]); err != nil {
		return err
	}
	if _, err := w.Write(key); err != nil {
		return err
	}
	_, err := w.Write(val)
	return err
}

func (s *stagedRangeRecords) replay(fn func(subspace uint8, key, val []byte) error) error {
	if s.file == nil {
		for _, rec := range s.mem {
			if err := fn(rec.subspace, rec.key, rec.val); err != nil {
				return err
			}
		}
		return nil
	}
	if err := s.fileBW.Flush(); err != nil {
		return err
	}
	if _, err := s.file.Seek(0, io.SeekStart); err != nil {
		return err
	}
	br := bufio.NewReaderSize(s.file, 64<<10)
	var (
		hdr  [9]byte
		kBuf []byte
		vBuf []byte
	)
	for i := uint64(0); i < s.count; i++ {
		if _, err := io.ReadFull(br, hdr[:]); err != nil {
			return err
		}
		sub := hdr[0]
		kLen := int(binary.BigEndian.Uint32(hdr[1:5]))
		vLen := int(binary.BigEndian.Uint32(hdr[5:9]))
		if cap(kBuf) < kLen {
			kBuf = make([]byte, kLen)
		}
		k := kBuf[:kLen]
		if _, err := io.ReadFull(br, k); err != nil {
			return err
		}
		if cap(vBuf) < vLen {
			vBuf = make([]byte, vLen)
		}
		v := vBuf[:vLen]
		if _, err := io.ReadFull(br, v); err != nil {
			return err
		}
		if err := fn(sub, k, v); err != nil {
			return err
		}
	}
	return nil
}

func (s *stagedRangeRecords) close() {
	if s.file != nil {
		name := s.file.Name()
		_ = s.file.Close()
		_ = os.Remove(name)
		s.file = nil
		s.fileBW = nil
	}
	s.mem = nil
}

type hashTeeReader struct {
	br *bufio.Reader
	h  hash.Hash32
	n  uint64
}

func (r *hashTeeReader) ReadFull(p []byte) error {
	n, err := io.ReadFull(r.br, p)
	if n > 0 {
		_, _ = r.h.Write(p[:n])
		r.n += uint64(n)
	}
	return err
}

// InstallRangeSnapshotCutStream reads, checksum-verifies, and installs a range
// snapshot stream produced by ExportRangeSnapshotCutStream into db without
// touching sibling ranges outside opts.Bounds.
//
// The entire stream (per-record CRCs, key bounds, record count, and EOF trailer
// running CRC32C) is validated before any mutation is applied to db, so
// truncated or corrupted streams fail closed with ErrCorruptEnvelope and leave
// zero partial mutations in db.
func InstallRangeSnapshotCutStream(
	ctx context.Context,
	db *treedb.DB,
	r io.Reader,
	opts RangeSnapshotCutOptions,
) (RangeSnapshotStats, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return RangeSnapshotStats{}, err
	}
	if db == nil {
		return RangeSnapshotStats{}, errors.New("replication: db is nil")
	}
	if r == nil {
		return RangeSnapshotStats{}, errors.New("replication: reader is nil")
	}
	if err := opts.Bounds.Validate(); err != nil {
		return RangeSnapshotStats{}, err
	}
	mvccStart, mvccEnd, err := opts.Bounds.MVCCPhysicalBounds()
	if err != nil {
		return RangeSnapshotStats{}, err
	}
	useSysRange, keyPrefix, err := resolveRangeNamespace(db, opts)
	if err != nil {
		return RangeSnapshotStats{}, err
	}

	br := bufio.NewReaderSize(r, 64<<10)
	tee := &hashTeeReader{br: br, h: newCRC32CHash()}

	var fixedHdr [42]byte
	if err := tee.ReadFull(fixedHdr[:]); err != nil {
		return RangeSnapshotStats{}, fmt.Errorf("%w: truncated range snapshot header: %v", ErrCorruptEnvelope, err)
	}
	if string(fixedHdr[0:4]) != rangeSnapMagic {
		return RangeSnapshotStats{}, fmt.Errorf("%w: invalid range snapshot magic", ErrCorruptEnvelope)
	}
	if fixedHdr[4] != rangeSnapVersionV1 {
		return RangeSnapshotStats{}, fmt.Errorf("%w: unsupported range snapshot version %d", ErrCorruptEnvelope, fixedHdr[4])
	}
	streamSysNS := (fixedHdr[5] & rangeSnapFlagSysNS) != 0
	if streamSysNS != useSysRange {
		return RangeSnapshotStats{}, fmt.Errorf("%w: stream metadata namespace mismatch (stream sys=%v, opts sys=%v)", ErrCorruptEnvelope, streamSysNS, useSysRange)
	}
	epoch := binary.BigEndian.Uint64(fixedHdr[6:14])
	term := binary.BigEndian.Uint64(fixedHdr[14:22])
	index := binary.BigEndian.Uint64(fixedHdr[22:30])
	partLen := binary.BigEndian.Uint32(fixedHdr[30:34])
	startLen := binary.BigEndian.Uint32(fixedHdr[34:38])
	endLen := binary.BigEndian.Uint32(fixedHdr[38:42])
	if partLen == 0 || partLen > MaxPartitionIDBytes || startLen > maxRangeSnapKeyBytes || endLen > maxRangeSnapKeyBytes {
		return RangeSnapshotStats{}, fmt.Errorf("%w: invalid range snapshot header lengths", ErrCorruptEnvelope)
	}

	varBuf := make([]byte, int(partLen)+int(startLen)+int(endLen)+4)
	if err := tee.ReadFull(varBuf); err != nil {
		return RangeSnapshotStats{}, fmt.Errorf("%w: truncated range snapshot header payload: %v", ErrCorruptEnvelope, err)
	}
	hdrHash := newCRC32CHash()
	_, _ = hdrHash.Write(fixedHdr[:])
	_, _ = hdrHash.Write(varBuf[:len(varBuf)-4])
	wantHdrCRC := binary.BigEndian.Uint32(varBuf[len(varBuf)-4:])
	if hdrHash.Sum32() != wantHdrCRC {
		return RangeSnapshotStats{}, fmt.Errorf("%w: range snapshot header crc32c mismatch", ErrCorruptEnvelope)
	}

	off := 0
	partID := string(varBuf[off : off+int(partLen)])
	off += int(partLen)
	streamStart := varBuf[off : off+int(startLen)]
	off += int(startLen)
	streamEnd := varBuf[off : off+int(endLen)]

	wm := Watermark{
		PartitionID: partID,
		Epoch:       epoch,
		Term:        term,
		Index:       index,
	}
	if err := validateWatermark(wm); err != nil {
		return RangeSnapshotStats{}, fmt.Errorf("%w: %v", ErrCorruptEnvelope, err)
	}
	if !bytes.Equal(streamStart, opts.Bounds.StartKey) || !bytes.Equal(streamEnd, opts.Bounds.EndKey) {
		return RangeSnapshotStats{}, fmt.Errorf("%w: stream bounds [%x,%x) != requested [%x,%x)",
			ErrOutOfRangeBounds, streamStart, streamEnd, opts.Bounds.StartKey, opts.Bounds.EndKey)
	}

	staged := &stagedRangeRecords{}
	defer staged.close()

	stats := RangeSnapshotStats{
		Watermark: wm,
		Bounds:    opts.Bounds.Clone(),
	}
	var (
		recordCount uint64
		hasWMRecord bool
		wmKeyBytes  = watermarkKeyFor(useSysRange, keyPrefix, partID)
		rawFilter   = rawSubspaceFilter(useSysRange, keyPrefix)
		recHdr      [10]byte
		tagBuf      [1]byte
		crcBuf      [4]byte
		kBuf        []byte
		vBuf        []byte
	)

	for {
		if err := ctx.Err(); err != nil {
			return RangeSnapshotStats{}, err
		}
		if _, err := io.ReadFull(br, tagBuf[:]); err != nil {
			return RangeSnapshotStats{}, fmt.Errorf("%w: unexpected EOF before trailer: %v", ErrCorruptEnvelope, err)
		}
		if tagBuf[0] == rangeSnapTagTrailer {
			var tail [8 + 4 + 4]byte
			if _, err := io.ReadFull(br, tail[:]); err != nil {
				return RangeSnapshotStats{}, fmt.Errorf("%w: truncated range snapshot trailer: %v", ErrCorruptEnvelope, err)
			}
			var tailFull [1 + 8 + 4]byte
			tailFull[0] = rangeSnapTagTrailer
			copy(tailFull[1:], tail[:12])
			wantTailCRC := binary.BigEndian.Uint32(tail[12:16])
			if crc32cSum(tailFull[:]) != wantTailCRC {
				return RangeSnapshotStats{}, fmt.Errorf("%w: range snapshot trailer crc32c mismatch", ErrCorruptEnvelope)
			}
			wantCount := binary.BigEndian.Uint64(tail[0:8])
			wantStreamCRC := binary.BigEndian.Uint32(tail[8:12])
			gotStreamCRC := tee.h.Sum32()
			if wantCount != recordCount {
				return RangeSnapshotStats{}, fmt.Errorf("%w: record count mismatch (got %d want %d)", ErrCorruptEnvelope, recordCount, wantCount)
			}
			if wantStreamCRC != gotStreamCRC {
				return RangeSnapshotStats{}, fmt.Errorf("%w: stream crc32c mismatch (got 0x%08x want 0x%08x)", ErrCorruptEnvelope, gotStreamCRC, wantStreamCRC)
			}
			// Reject any trailing unverified bytes past the EOF trailer.
			if _, peekErr := br.ReadByte(); peekErr != io.EOF {
				return RangeSnapshotStats{}, fmt.Errorf("%w: unexpected trailing bytes after trailer", ErrCorruptEnvelope)
			}
			stats.TotalBytes = tee.n + 17
			stats.StreamCRC32C = gotStreamCRC
			break
		}
		if tagBuf[0] != rangeSnapTagRecord {
			return RangeSnapshotStats{}, fmt.Errorf("%w: unknown range snapshot frame tag %d", ErrCorruptEnvelope, tagBuf[0])
		}
		recHdr[0] = tagBuf[0]
		_, _ = tee.h.Write(tagBuf[:])
		tee.n++
		if err := tee.ReadFull(recHdr[1:]); err != nil {
			return RangeSnapshotStats{}, fmt.Errorf("%w: truncated record header: %v", ErrCorruptEnvelope, err)
		}
		subspace := recHdr[1]
		kLen := binary.BigEndian.Uint32(recHdr[2:6])
		vLen := binary.BigEndian.Uint32(recHdr[6:10])
		if kLen == 0 || kLen > maxRangeSnapKeyBytes || vLen > maxRangeSnapValBytes {
			return RangeSnapshotStats{}, fmt.Errorf("%w: invalid record key/value length (%d/%d)", ErrCorruptEnvelope, kLen, vLen)
		}
		if cap(kBuf) < int(kLen) {
			kBuf = make([]byte, kLen)
		}
		k := kBuf[:kLen]
		if err := tee.ReadFull(k); err != nil {
			return RangeSnapshotStats{}, fmt.Errorf("%w: truncated record key: %v", ErrCorruptEnvelope, err)
		}
		if cap(vBuf) < int(vLen) {
			vBuf = make([]byte, vLen)
		}
		v := vBuf[:vLen]
		if err := tee.ReadFull(v); err != nil {
			return RangeSnapshotStats{}, fmt.Errorf("%w: truncated record value: %v", ErrCorruptEnvelope, err)
		}
		if err := tee.ReadFull(crcBuf[:]); err != nil {
			return RangeSnapshotStats{}, fmt.Errorf("%w: truncated record crc32c: %v", ErrCorruptEnvelope, err)
		}
		recHash := newCRC32CHash()
		_, _ = recHash.Write(recHdr[:])
		_, _ = recHash.Write(k)
		_, _ = recHash.Write(v)
		if recHash.Sum32() != binary.BigEndian.Uint32(crcBuf[:]) {
			return RangeSnapshotStats{}, fmt.Errorf("%w: record crc32c mismatch", ErrCorruptEnvelope)
		}

		// Validate subspace membership and range bounds strictly before staging.
		switch subspace {
		case subspaceRaw:
			if !opts.Bounds.ContainsKey(k) || (rawFilter != nil && !rawFilter(k)) {
				return RangeSnapshotStats{}, fmt.Errorf("%w: raw key outside range bounds", ErrOutOfRangeBounds)
			}
			stats.RawKeys++
		case subspaceIntent:
			if !bytes.HasPrefix(k, systemIntentPrefixBytes) || !opts.Bounds.AllowsBatchKey(k) {
				return RangeSnapshotStats{}, fmt.Errorf("%w: intent key outside range bounds", ErrOutOfRangeBounds)
			}
			stats.IntentKeys++
		case subspaceTxn:
			if !bytes.HasPrefix(k, systemTxnPrefixBytes) || !opts.Bounds.AllowsBatchKey(k) {
				return RangeSnapshotStats{}, fmt.Errorf("%w: txn key outside range bounds", ErrOutOfRangeBounds)
			}
			stats.TxnKeys++
		case subspaceMVCC:
			if bytes.Compare(k, mvccStart) < 0 || bytes.Compare(k, mvccEnd) >= 0 {
				return RangeSnapshotStats{}, fmt.Errorf("%w: MVCC key outside range physical bounds", ErrOutOfRangeBounds)
			}
			stats.MVCCKeys++
		case subspaceMeta:
			if !keyMatchesPartitionMeta(k, useSysRange, keyPrefix, partID) {
				return RangeSnapshotStats{}, fmt.Errorf("%w: metadata key does not belong to partition %q", ErrOutOfRangeBounds, partID)
			}
			if bytes.Equal(k, wmKeyBytes) {
				meta, decErr := decodeWatermarkMeta(v)
				if decErr != nil {
					return RangeSnapshotStats{}, decErr
				}
				if meta.epoch != wm.Epoch || meta.term != wm.Term || meta.index != wm.Index {
					return RangeSnapshotStats{}, fmt.Errorf("%w: embedded watermark metadata does not match stream header", ErrWatermarkMismatch)
				}
				hasWMRecord = true
			}
			stats.MetaKeys++
		default:
			return RangeSnapshotStats{}, fmt.Errorf("%w: unknown subspace %d", ErrCorruptEnvelope, subspace)
		}

		if err := staged.append(subspace, k, v); err != nil {
			return RangeSnapshotStats{}, err
		}
		recordCount++
	}

	if !hasWMRecord {
		return RangeSnapshotStats{}, fmt.Errorf("%w: range snapshot stream missing persisted watermark record", ErrWatermarkMismatch)
	}

	// Stream is 100% verified. Now acquire the partition lock (if configured),
	// purge any stale keys in opts.Bounds, and install the verified records with
	// watermark committed last so crash recovery cannot observe a watermark
	// ahead of installed data.
	var unlock func()
	if opts.Applier != nil {
		var lockErr error
		unlock, lockErr = acquirePartitionLock(ctx, db, keyPrefix, partID)
		if lockErr != nil {
			return RangeSnapshotStats{}, lockErr
		}
		defer unlock()
	}

	batchBytes := opts.BatchBytes
	if batchBytes <= 0 {
		batchBytes = defaultRangeBatchLen
	}
	purgeOpts := opts
	purgeOpts.UseSystemRangeNamespace = useSysRange
	purgeOpts.KeyPrefix = keyPrefix
	purgeOpts.Applier = nil // already holding lock if opts.Applier != nil
	if _, err := PurgeRangeKeys(ctx, db, opts.Bounds, partID, purgeOpts); err != nil {
		return RangeSnapshotStats{}, err
	}

	commit := func(b treedb.Batch) error {
		if opts.Sync {
			return b.WriteSync()
		}
		return b.Write()
	}

	var (
		batch    = db.NewBatch()
		curBytes int
		wmVal    []byte
	)
	if batch == nil {
		return RangeSnapshotStats{}, treedb.ErrClosed
	}
	defer func() {
		if batch != nil {
			_ = batch.Close()
		}
	}()

	err = staged.replay(func(subspace uint8, key, val []byte) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if subspace == subspaceMeta && bytes.Equal(key, wmKeyBytes) {
			wmVal = append(wmVal[:0], val...)
			return nil
		}
		if err := batch.Set(key, val); err != nil {
			return err
		}
		curBytes += len(key) + len(val)
		if curBytes >= batchBytes {
			if err := commit(batch); err != nil {
				return err
			}
			_ = batch.Close()
			batch = db.NewBatch()
			if batch == nil {
				return treedb.ErrClosed
			}
			curBytes = 0
		}
		return nil
	})
	if err != nil {
		return RangeSnapshotStats{}, err
	}

	if err := batch.Set(wmKeyBytes, wmVal); err != nil {
		return RangeSnapshotStats{}, err
	}
	if err := commit(batch); err != nil {
		return RangeSnapshotStats{}, err
	}
	return stats, nil
}

// PurgeRangeKeys deletes all keys in bounds across raw user keys, co-located
// \x00sys/intent/ and \x00sys/txn/ keys, physical \x00TDBMVCC\x01 versions, and
// (when partitionID != "") the partition's replication metadata, committing in
// bounded BatchBytes (default 64 KiB) batches so sibling ranges on the shared
// *treedb.DB are never starved.
func PurgeRangeKeys(
	ctx context.Context,
	db *treedb.DB,
	bounds RangeBounds,
	partitionID string,
	opts RangeSnapshotCutOptions,
) (RangePurgeStats, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return RangePurgeStats{}, err
	}
	if db == nil {
		return RangePurgeStats{}, errors.New("replication: db is nil")
	}
	if err := bounds.Validate(); err != nil {
		return RangePurgeStats{}, err
	}
	if partitionID != "" {
		if err := validatePartitionID(partitionID); err != nil {
			return RangePurgeStats{}, err
		}
	}
	mvccStart, mvccEnd, err := bounds.MVCCPhysicalBounds()
	if err != nil {
		return RangePurgeStats{}, err
	}
	useSysRange, keyPrefix, err := resolveRangeNamespace(db, opts)
	if err != nil {
		return RangePurgeStats{}, err
	}

	if opts.Applier != nil && partitionID != "" {
		unlock, lockErr := acquirePartitionLock(ctx, db, keyPrefix, partitionID)
		if lockErr != nil {
			return RangePurgeStats{}, lockErr
		}
		defer unlock()
	}

	batchBytes := opts.BatchBytes
	if batchBytes <= 0 {
		batchBytes = defaultRangeBatchLen
	}
	commit := func(b treedb.Batch) error {
		if opts.Sync {
			return b.WriteSync()
		}
		return b.Write()
	}

	var stats RangePurgeStats

	// Purge one physical scan interval in bounded batches, closing the iterator
	// between batches so we never pin a long-lived snapshot while deleting.
	purgeSpan := func(subspace uint8, start, end []byte, filter func(k []byte) bool) error {
		cursor := append([]byte(nil), start...)
		for {
			if err := ctx.Err(); err != nil {
				return err
			}
			it, itErr := db.Iterator(cursor, end)
			if itErr != nil {
				return itErr
			}
			var (
				keys     [][]byte
				accBytes int
				lastKey  []byte
				more     bool
			)
			for ; it.Valid(); it.Next() {
				k := it.Key()
				if filter != nil && !filter(k) {
					continue
				}
				kCopy := it.KeyCopy(nil)
				keys = append(keys, kCopy)
				lastKey = kCopy
				accBytes += len(kCopy) + len(it.Value())
				if accBytes >= batchBytes {
					more = true
					break
				}
			}
			iterErr := it.Error()
			_ = it.Close()
			if iterErr != nil {
				return iterErr
			}
			if len(keys) == 0 {
				return nil
			}
			batch := db.NewBatch()
			if batch == nil {
				return treedb.ErrClosed
			}
			for _, k := range keys {
				if err := batch.Delete(k); err != nil {
					_ = batch.Close()
					return err
				}
			}
			if err := commit(batch); err != nil {
				_ = batch.Close()
				return err
			}
			_ = batch.Close()
			stats.Batches++
			switch subspace {
			case subspaceRaw:
				stats.RawKeys += uint64(len(keys))
			case subspaceIntent:
				stats.IntentKeys += uint64(len(keys))
			case subspaceTxn:
				stats.TxnKeys += uint64(len(keys))
			case subspaceMVCC:
				stats.MVCCKeys += uint64(len(keys))
			case subspaceMeta:
				stats.MetaKeys += uint64(len(keys))
			}
			if !more {
				return nil
			}
			// Advance cursor strictly past lastKey.
			cursor = append(append([]byte(nil), lastKey...), 0x00)
			if len(end) > 0 && bytes.Compare(cursor, end) >= 0 {
				return nil
			}
		}
	}

	rawStart, rawEnd := bounds.RawSubspaceBounds()
	if err := purgeSpan(subspaceRaw, rawStart, rawEnd, rawSubspaceFilter(useSysRange, keyPrefix)); err != nil {
		return RangePurgeStats{}, err
	}
	intentStart, intentEnd := bounds.intentSubspaceBounds()
	if err := purgeSpan(subspaceIntent, intentStart, intentEnd, bounds.AllowsBatchKey); err != nil {
		return RangePurgeStats{}, err
	}
	txnStart, txnEnd := bounds.txnSubspaceBounds()
	if err := purgeSpan(subspaceTxn, txnStart, txnEnd, bounds.AllowsBatchKey); err != nil {
		return RangePurgeStats{}, err
	}
	if err := purgeSpan(subspaceMVCC, mvccStart, mvccEnd, nil); err != nil {
		return RangePurgeStats{}, err
	}

	if partitionID != "" {
		if useSysRange {
			metaStart := systemRangeMetaPrefix(partitionID)
			metaEnd := prefixUpperBound(metaStart)
			if err := purgeSpan(subspaceMeta, metaStart, metaEnd, nil); err != nil {
				return RangePurgeStats{}, err
			}
		} else {
			wmKey, idemPrefix, ringPrefix := legacyPartitionMetaPrefixes(keyPrefix, partitionID)
			if hasWM, hasErr := db.Has(wmKey); hasErr != nil {
				return RangePurgeStats{}, hasErr
			} else if hasWM {
				batch := db.NewBatch()
				if batch == nil {
					return RangePurgeStats{}, treedb.ErrClosed
				}
				if err := batch.Delete(wmKey); err != nil {
					_ = batch.Close()
					return RangePurgeStats{}, err
				}
				if err := commit(batch); err != nil {
					_ = batch.Close()
					return RangePurgeStats{}, err
				}
				_ = batch.Close()
				stats.Batches++
				stats.MetaKeys++
			}
			if err := purgeSpan(subspaceMeta, idemPrefix, prefixUpperBound(idemPrefix), nil); err != nil {
				return RangePurgeStats{}, err
			}
			if err := purgeSpan(subspaceMeta, ringPrefix, prefixUpperBound(ringPrefix), nil); err != nil {
				return RangePurgeStats{}, err
			}
		}
	}

	return stats, nil
}
