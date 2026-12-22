package commitlog

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"os"

	"github.com/tree-db/compress/zstd"
	"treedb.dev/internal/crc"
	"treedb.dev/internal/crypto"
	"treedb.dev/internal/rootpublication"
)

type Reader struct {
	f                      *os.File
	dstFile                dstFile
	input                  io.ReadSeeker
	fixed                  *fixedWAL
	validatedFrameIdx      int
	ownsFile               bool
	maxSegmentSize         int64
	dec                    *zstd.Decoder
	scanHeader             [segmentHeaderSize]byte
	scanRaw                []byte
	scanDecoded            []byte
	cipher                 *crypto.FrameCipher
	laneID                 uint32
	segmentID              uint32
	storeID                uint64
	strictEncryptedStoreID bool
	cipherScratch          []byte
}

func NewReader(path string) (*Reader, error) {
	return NewReaderWithOptions(path, Options{})
}

func NewReaderWithOptions(path string, opts Options) (*Reader, error) {
	if opts.World != nil {
		return openReaderWithWorld(path, opts)
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	state, _, err := loadFixedWAL(f)
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	var input io.ReadSeeker = f
	if state != nil {
		input = &fixedWALStream{file: f, state: state}
	}
	r := &Reader{input: input, fixed: state,
		f:              f,
		ownsFile:       true,
		maxSegmentSize: normalizeMaxSegmentSize(opts.MaxSegmentSize),
		cipher:         opts.Cipher,
		laneID:         opts.LaneID,
		segmentID:      opts.SegmentID,
	}
	if err := r.initStoreID(); err != nil {
		_ = r.Close()
		return nil, err
	}
	return r, nil
}

// NewReaderFromFileWithOptions streams from an already-open exact file handle.
// The caller retains ownership of file; Close releases only reader-owned
// decoder state. This is used by destructive maintenance so classification and
// later identity validation refer to the same physical segment.
func NewReaderFromFileWithOptions(file *os.File, opts Options) (*Reader, error) {
	if file == nil {
		return nil, os.ErrInvalid
	}
	state, _, err := loadFixedWAL(file)
	if err != nil {
		return nil, err
	}
	var input io.ReadSeeker = file
	if state != nil {
		input = &fixedWALStream{file: file, state: state}
	}
	r := &Reader{input: input, fixed: state,
		f:              file,
		maxSegmentSize: normalizeMaxSegmentSize(opts.MaxSegmentSize),
		cipher:         opts.Cipher,
		laneID:         opts.LaneID,
		segmentID:      opts.SegmentID,
	}
	if err := r.initStoreID(); err != nil {
		return nil, err
	}
	return r, nil
}

// StoreID returns the persistent store identity bound into this WAL segment's
// header, or 0 for unbound legacy or raw-KV segments.
func (r *Reader) StoreID() uint64 {
	if r == nil {
		return 0
	}
	return r.storeID
}

// ReadSegmentStoreID inspects a WAL segment's header (fixed container or
// stream V2) in O(1) I/O and returns its authenticated StoreID (0 if unbound).
// Corrupted StoreID headers fail deterministically with ErrCorrupt.
func ReadSegmentStoreID(path string, opts Options) (uint64, error) {
	if opts.World != nil {
		return 0, errors.New("commitlog: dst.World unsupported for ReadSegmentStoreID")
	}
	f, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	fixed, err := HasFixedWALMagic(f)
	if err != nil {
		return 0, err
	}
	if fixed {
		info, statErr := f.Stat()
		if statErr != nil {
			return 0, statErr
		}
		if info.Size() < fixedWALHeaderSize {
			return 0, ErrCorrupt
		}
		var header [fixedWALHeaderSize]byte
		if _, readErr := f.ReadAt(header[:], 0); readErr != nil {
			return 0, readErr
		}
		storeID, storeIDErr := decodeFixedWALStoreIDHeader(header[:])
		if storeIDErr != nil {
			return 0, storeIDErr
		}
		capacity := int64(binary.LittleEndian.Uint64(header[24:32]))
		// Authenticate the fixed-WAL header (magic, CRC, padding, and StoreID
		// CRC) without rejecting capacity-vs-size truncation here so a matching
		// StoreID on a crash-truncated non-active segment can still reach
		// covered-tail recovery. Foreign StoreIDs and corrupted headers still
		// fail closed immediately.
		if capacity < fixedWALHeaderSize ||
			crc.Checksum(header[:32]) != binary.LittleEndian.Uint32(header[32:36]) ||
			!allZeroBytes(header[36:fixedWALRelaxedFrontierOffset]) ||
			!allZeroBytes(header[fixedWALStoreIDEndOffset:]) {
			return 0, ErrCorrupt
		}
		return storeID, nil
	}
	r := &Reader{
		f:                      f,
		input:                  f,
		cipher:                 opts.Cipher,
		laneID:                 opts.LaneID,
		segmentID:              opts.SegmentID,
		strictEncryptedStoreID: true,
	}
	if err := r.initStoreID(); err != nil {
		return 0, err
	}
	return r.storeID, nil
}

// RebindSegmentStoreID updates the authenticated StoreID header in place on an
// unpublished snapshot WAL segment (fixed container, plaintext stream V2, or
// encrypted stream V2 when opts includes Cipher/LaneID/SegmentID) and syncs the
// file. It never modifies unbound (StoreID==0) stream segments and fails closed
// with ErrCorrupt if the existing header is invalid (or crypto.ErrMissingKeyRing
// if an encrypted stream identity candidate is encountered without a cipher).
func RebindSegmentStoreID(path string, newStoreID uint64, opts ...Options) error {
	if newStoreID == 0 {
		return os.ErrInvalid
	}
	var opt Options
	if len(opts) > 0 {
		opt = opts[0]
	}
	if opt.World != nil {
		return errors.New("commitlog: dst.World unsupported for RebindSegmentStoreID")
	}
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	closeErr := func(opErr error) error {
		return errors.Join(opErr, f.Close())
	}
	fixed, err := HasFixedWALMagic(f)
	if err != nil {
		return closeErr(err)
	}
	if fixed {
		info, statErr := f.Stat()
		if statErr != nil {
			return closeErr(statErr)
		}
		if info.Size() < fixedWALHeaderSize {
			return closeErr(ErrCorrupt)
		}
		var header [fixedWALHeaderSize]byte
		if _, readErr := f.ReadAt(header[:], 0); readErr != nil {
			return closeErr(readErr)
		}
		if _, storeIDErr := decodeFixedWALStoreIDHeader(header[:]); storeIDErr != nil {
			return closeErr(storeIDErr)
		}
		capacity := int64(binary.LittleEndian.Uint64(header[24:32]))
		if capacity != info.Size() || capacity < fixedWALHeaderSize ||
			crc.Checksum(header[:32]) != binary.LittleEndian.Uint32(header[32:36]) ||
			!allZeroBytes(header[36:fixedWALRelaxedFrontierOffset]) ||
			!allZeroBytes(header[fixedWALStoreIDEndOffset:]) {
			return closeErr(ErrCorrupt)
		}
		encodeFixedWALStoreIDHeader(header[:], newStoreID)
		n, writeErr := f.WriteAt(header[fixedWALStoreIDMagicOffset:fixedWALStoreIDEndOffset], fixedWALStoreIDMagicOffset)
		if writeErr != nil {
			return closeErr(writeErr)
		}
		if n != fixedWALStoreIDEndOffset-fixedWALStoreIDMagicOffset {
			return closeErr(io.ErrShortWrite)
		}
		if syncErr := rootpublication.SyncStableFile(f); syncErr != nil {
			return closeErr(syncErr)
		}
		return f.Close()
	}
	const rawStoreIDPayloadLen = 16
	var hdr [segmentHeaderSize]byte
	if _, readErr := f.ReadAt(hdr[:], 0); readErr != nil {
		if errors.Is(readErr, io.EOF) || errors.Is(readErr, io.ErrUnexpectedEOF) {
			return f.Close()
		}
		return closeErr(readErr)
	}
	lengthField := binary.LittleEndian.Uint32(hdr[0:4])
	wantCRC := binary.LittleEndian.Uint32(hdr[4:8])
	compressed := lengthField&segmentFlagCompressed != 0
	encrypted := lengthField&segmentFlagEncrypted != 0
	length := lengthField & segmentLenMask
	if compressed {
		return f.Close()
	}
	if !encrypted && length == rawStoreIDPayloadLen {
		var rec [segmentHeaderSize + rawStoreIDPayloadLen]byte
		copy(rec[:segmentHeaderSize], hdr[:])
		if _, readErr := f.ReadAt(rec[segmentHeaderSize:], segmentHeaderSize); readErr != nil {
			if errors.Is(readErr, io.EOF) || errors.Is(readErr, io.ErrUnexpectedEOF) {
				return f.Close()
			}
			return closeErr(readErr)
		}
		payload := rec[segmentHeaderSize:]
		if !bytes.Equal(payload[0:8], fixedWALStoreIDMagic[:]) {
			return f.Close()
		}
		if crc.Checksum(payload) != wantCRC {
			return closeErr(ErrCorrupt)
		}
		if binary.LittleEndian.Uint64(payload[8:16]) == 0 {
			return closeErr(ErrCorrupt)
		}
		binary.LittleEndian.PutUint64(payload[8:16], newStoreID)
		binary.LittleEndian.PutUint32(rec[4:8], crc.Checksum(payload))
		n, writeErr := f.WriteAt(rec[:], 0)
		if writeErr != nil {
			return closeErr(writeErr)
		}
		if n != len(rec) {
			return closeErr(io.ErrShortWrite)
		}
		if syncErr := rootpublication.SyncStableFile(f); syncErr != nil {
			return closeErr(syncErr)
		}
		return f.Close()
	}
	if encrypted && length == uint32(rawStoreIDPayloadLen+crypto.FrameOverhead) {
		rec := make([]byte, segmentHeaderSize+int(length))
		copy(rec[:segmentHeaderSize], hdr[:])
		sealed := rec[segmentHeaderSize:]
		if _, readErr := f.ReadAt(sealed, segmentHeaderSize); readErr != nil {
			if errors.Is(readErr, io.EOF) || errors.Is(readErr, io.ErrUnexpectedEOF) {
				return f.Close()
			}
			return closeErr(readErr)
		}
		if crc.Checksum(sealed) != wantCRC {
			return closeErr(ErrCorrupt)
		}
		if opt.Cipher == nil {
			return closeErr(crypto.ErrMissingKeyRing)
		}
		plain, openErr := openWALPayloadAt(opt.Cipher, opt.LaneID, opt.SegmentID, 0, nil, sealed)
		if openErr != nil {
			return closeErr(openErr)
		}
		if len(plain) != rawStoreIDPayloadLen || !bytes.Equal(plain[0:8], fixedWALStoreIDMagic[:]) {
			return f.Close()
		}
		if binary.LittleEndian.Uint64(plain[8:16]) == 0 {
			return closeErr(ErrCorrupt)
		}
		binary.LittleEndian.PutUint64(plain[8:16], newStoreID)
		var aadBuf [20]byte
		aad := crypto.AppendWALAAD(aadBuf[:0], opt.LaneID, opt.SegmentID, 0)
		reSealed, sealErr := opt.Cipher.SealFrame(nil, plain, aad)
		if sealErr != nil {
			return closeErr(sealErr)
		}
		if len(reSealed) != len(sealed) {
			return closeErr(ErrCorrupt)
		}
		copy(sealed, reSealed)
		binary.LittleEndian.PutUint32(rec[4:8], crc.Checksum(sealed))
		n, writeErr := f.WriteAt(rec, 0)
		if writeErr != nil {
			return closeErr(writeErr)
		}
		if n != len(rec) {
			return closeErr(io.ErrShortWrite)
		}
		if syncErr := rootpublication.SyncStableFile(f); syncErr != nil {
			return closeErr(syncErr)
		}
		return f.Close()
	}
	return f.Close()
}

// CaptureSegmentStoreIDHeader reads the exact on-disk identity header/record
// bytes (and their file offset) from a fixed-WAL or stream Command WAL V2
// segment so snapshot-rebind rollback can restore the original bytes directly
// even after a torn/partial write.
func CaptureSegmentStoreIDHeader(path string) (int64, []byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, nil, err
	}
	defer f.Close()
	fixed, err := HasFixedWALMagic(f)
	if err != nil {
		return 0, nil, err
	}
	if fixed {
		raw := make([]byte, fixedWALStoreIDEndOffset-fixedWALStoreIDMagicOffset)
		if _, err := f.ReadAt(raw, fixedWALStoreIDMagicOffset); err != nil {
			return 0, nil, err
		}
		return fixedWALStoreIDMagicOffset, raw, nil
	}
	const rawStoreIDPayloadLen = 16
	var hdr [segmentHeaderSize]byte
	if _, err := f.ReadAt(hdr[:], 0); err != nil {
		return 0, nil, err
	}
	lengthField := binary.LittleEndian.Uint32(hdr[0:4])
	compressed := lengthField&segmentFlagCompressed != 0
	encrypted := lengthField&segmentFlagEncrypted != 0
	length := lengthField & segmentLenMask
	if compressed {
		return 0, nil, ErrCorrupt
	}
	expectedLen := uint32(rawStoreIDPayloadLen)
	if encrypted {
		expectedLen = uint32(rawStoreIDPayloadLen + crypto.FrameOverhead)
	}
	if length != expectedLen {
		return 0, nil, ErrCorrupt
	}
	raw := make([]byte, segmentHeaderSize+int(length))
	if _, err := f.ReadAt(raw, 0); err != nil {
		return 0, nil, err
	}
	return 0, raw, nil
}

// RestoreSegmentStoreIDHeader unconditionally writes previously captured
// original identity header/record bytes back at offset and syncs the file.
// Unlike RebindSegmentStoreID, it does not require the current on-disk header
// to validate, allowing rollback to recover from a partial/torn write.
func RestoreSegmentStoreIDHeader(path string, offset int64, raw []byte) error {
	if offset < 0 || len(raw) == 0 {
		return os.ErrInvalid
	}
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	closeErr := func(opErr error) error {
		return errors.Join(opErr, f.Close())
	}
	n, err := f.WriteAt(raw, offset)
	if err != nil {
		return closeErr(err)
	}
	if n != len(raw) {
		return closeErr(io.ErrShortWrite)
	}
	if err := rootpublication.SyncStableFile(f); err != nil {
		return closeErr(err)
	}
	return f.Close()
}

func (r *Reader) initStoreID() error {
	if r == nil {
		return nil
	}
	if r.fixed != nil {
		r.storeID = r.fixed.storeID
		return nil
	}
	curOff, err := r.input.Seek(0, io.SeekCurrent)
	if err != nil || curOff != 0 {
		return nil
	}
	// Probe offset 0 for an optional stream Command WAL V2 StoreID identity
	// record ([4B len][4B crc]["TDBSID1\x00" || LE u64 StoreID]). Raw-KV
	// batches and legacy TDCM segments do not carry this record and are
	// rewound back to offset 0 transparently.
	var hdr [segmentHeaderSize]byte
	if _, err := io.ReadFull(r.input, hdr[:]); err != nil {
		_, _ = r.input.Seek(0, io.SeekStart)
		return nil
	}
	lengthField := binary.LittleEndian.Uint32(hdr[0:4])
	wantCRC := binary.LittleEndian.Uint32(hdr[4:8])
	compressed := lengthField&segmentFlagCompressed != 0
	encrypted := lengthField&segmentFlagEncrypted != 0
	length := lengthField & segmentLenMask
	const rawStoreIDPayloadLen = 16
	if !compressed && !encrypted && length == rawStoreIDPayloadLen {
		var payload [rawStoreIDPayloadLen]byte
		if _, err := io.ReadFull(r.input, payload[:]); err != nil {
			_, _ = r.input.Seek(0, io.SeekStart)
			return nil
		}
		if !bytes.Equal(payload[0:8], fixedWALStoreIDMagic[:]) {
			_, _ = r.input.Seek(0, io.SeekStart)
			return nil
		}
		if crc.Checksum(payload[:]) != wantCRC {
			return ErrCorrupt
		}
		sid := binary.LittleEndian.Uint64(payload[8:16])
		if sid == 0 {
			return ErrCorrupt
		}
		r.storeID = sid
		return nil
	}
	if !compressed && encrypted && length == uint32(rawStoreIDPayloadLen+crypto.FrameOverhead) {
		if r.cipher == nil && !r.strictEncryptedStoreID {
			_, _ = r.input.Seek(0, io.SeekStart)
			return nil
		}
		sealed := make([]byte, length)
		if _, err := io.ReadFull(r.input, sealed); err != nil {
			_, _ = r.input.Seek(0, io.SeekStart)
			return nil
		}
		if crc.Checksum(sealed) != wantCRC {
			_, _ = r.input.Seek(0, io.SeekStart)
			return ErrCorrupt
		}
		if r.cipher == nil {
			_, _ = r.input.Seek(0, io.SeekStart)
			return crypto.ErrMissingKeyRing
		}
		plain, err := openWALPayloadAt(r.cipher, r.laneID, r.segmentID, 0, nil, sealed)
		if err != nil {
			_, _ = r.input.Seek(0, io.SeekStart)
			return err
		}
		if len(plain) != rawStoreIDPayloadLen || !bytes.Equal(plain[0:8], fixedWALStoreIDMagic[:]) {
			_, _ = r.input.Seek(0, io.SeekStart)
			return nil
		}
		sid := binary.LittleEndian.Uint64(plain[8:16])
		if sid == 0 {
			return ErrCorrupt
		}
		r.storeID = sid
		return nil
	}
	_, _ = r.input.Seek(0, io.SeekStart)
	return nil
}

// FixedLogicalSize reports the logical length from this reader's validated
// fixed container. For a stream the caller can use its descriptor's file size.
func (r *Reader) FixedLogicalSize() (int64, bool) {
	if r == nil || r.f == nil || r.fixed == nil {
		return 0, false
	}
	return r.fixed.logical, true
}

// IsEmptyFixedContainer reports a positively validated frame-free fixed
// container, not an empty stream or an EOF observation. Reader construction
// validated the complete header and reserve on this exact descriptor; callers
// must retain their existing append exclusion and identity/deletion custody.
func (r *Reader) IsEmptyFixedContainer() bool {
	return r != nil && r.f != nil && r.fixed != nil && r.fixed.logical == 0 &&
		r.fixed.physical == fixedWALHeaderSize && len(r.fixed.extents) == 0 &&
		len(r.fixed.incomplete) == 0 && r.fixed.reconstructedFooters == 0
}

// ReadBatch reads the next batch segment.
func (r *Reader) ReadBatch() ([]Record, error) {
	payload, err := r.readSegmentPayload(false)
	if err != nil {
		return nil, err
	}
	return decodeBatch(payload)
}

func (r *Reader) Offset() (int64, error) {
	if r == nil || (r.f == nil && r.dstFile == nil) {
		return 0, os.ErrInvalid
	}
	return r.input.Seek(0, io.SeekCurrent)
}

func (r *Reader) readSegmentPayload(commandMode bool) ([]byte, error) {
	return r.readSegmentPayloadWithCompression(commandMode, true)
}

func (r *Reader) readSegmentPayloadWithCompression(commandMode, allowCompressed bool) ([]byte, error) {
	var header [segmentHeaderSize]byte
	return r.readSegmentPayloadWithCompressionBuffers(commandMode, allowCompressed, &header, nil, nil)
}

func (r *Reader) readSegmentPayloadForCommandScan() ([]byte, error) {
	return r.readSegmentPayloadWithCompressionBuffers(true, true, &r.scanHeader, &r.scanRaw, &r.scanDecoded)
}

func (r *Reader) readSegmentPayloadWithCompressionBuffers(commandMode, allowCompressed bool, header *[segmentHeaderSize]byte, rawBuf, decodedBuf *[]byte) ([]byte, error) {
	var segOffset int64
	if r.cipher != nil {
		var offErr error
		segOffset, offErr = r.Offset()
		if offErr != nil {
			return nil, offErr
		}
	}
	if commandMode && r.fixed != nil {
		offset, err := r.Offset()
		if err != nil {
			return nil, err
		}
		if partial := r.fixed.incomplete[offset]; partial != nil {
			if _, err = r.input.Seek(partial.EndOffset, io.SeekStart); err != nil {
				return nil, err
			}
			return nil, partial
		}
		segOffset = offset
	}
	if n, err := io.ReadFull(r.input, header[:]); err != nil {
		if commandMode && n > 0 && (err == io.EOF || err == io.ErrUnexpectedEOF) {
			return nil, ErrCommandWALTerminalTail
		}
		return nil, err
	}

	lengthField := binary.LittleEndian.Uint32(header[0:4])
	wantCRC := binary.LittleEndian.Uint32(header[4:8])
	compressed := lengthField&segmentFlagCompressed != 0
	encrypted := lengthField&segmentFlagEncrypted != 0
	if compressed && !allowCompressed {
		return nil, ErrCommandWALV2CompressedRecordUnsupported
	}
	if encrypted && r.cipher == nil {
		return nil, crypto.ErrMissingKeyRing
	}
	length := lengthField & segmentLenMask
	if r.maxSegmentSize > 0 && int64(length) > r.maxSegmentSize {
		return nil, ErrCorrupt
	}
	if uint64(length) > uint64(^uint(0)>>1) {
		return nil, ErrCorrupt
	}

	payload := resizeReaderBuffer(rawBuf, int(length))
	if _, err := io.ReadFull(r.input, payload); err != nil {
		if commandMode && (err == io.EOF || err == io.ErrUnexpectedEOF) {
			return nil, ErrCommandWALTerminalTail
		}
		return nil, err
	}
	if crc.Checksum(payload) != wantCRC {
		return nil, ErrCorrupt
	}

	if encrypted {
		var dst []byte
		if rawBuf != nil || compressed {
			dst = r.cipherScratch[:0]
		}
		plain, openErr := openWALPayloadAt(r.cipher, r.laneID, r.segmentID, uint64(segOffset), dst, payload)
		if openErr != nil {
			return nil, openErr
		}
		if rawBuf != nil || compressed {
			r.cipherScratch = plain[:0]
		}
		payload = plain
	}

	if compressed {
		if len(payload) < 4 {
			return nil, ErrCorrupt
		}
		rawLen := binary.LittleEndian.Uint32(payload[:4])
		if r.maxSegmentSize > 0 && int64(rawLen) > r.maxSegmentSize {
			return nil, ErrCorrupt
		}
		maxInt := uint64(^uint(0) >> 1)
		if uint64(rawLen) > maxInt {
			return nil, ErrCorrupt
		}
		if r.dec == nil {
			dec, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1))
			if err != nil {
				return nil, ErrCorrupt
			}
			r.dec = dec
		}
		dst := resizeReaderBuffer(decodedBuf, commitlogZstdDecodeDstCap(rawLen))[:0]
		decoded, err := r.dec.DecodeAll(payload[4:], dst)
		if err != nil || uint32(len(decoded)) != rawLen {
			return nil, ErrCorrupt
		}
		if decodedBuf != nil {
			*decodedBuf = decoded
		}
		payload = decoded
	}

	return payload, nil
}

// commitlogZstdDecodeFastSlack is the trailing capacity slack (>= zstd's
// compressedBlockOverAlloc = 32 B) needed so zstd.DecodeAll selects its fast
// unrolled assembly path instead of the bounds-exact _safe_ fallback.
const commitlogZstdDecodeFastSlack = 32

func commitlogZstdDecodeDstCap(rawLen uint32) int {
	maxInt := int(^uint(0) >> 1)
	n := int(rawLen)
	if n > maxInt-commitlogZstdDecodeFastSlack {
		return n
	}
	return n + commitlogZstdDecodeFastSlack
}

func resizeReaderBuffer(buf *[]byte, size int) []byte {
	if buf == nil {
		return make([]byte, size)
	}
	if cap(*buf) < size {
		if cap(*buf) >= fixedWALExtentBufPoolMinSize {
			releaseFixedWALPendingBuf(*buf)
		}
		if pooled := acquireFixedWALPendingBuf(size); pooled != nil {
			*buf = pooled
		} else {
			*buf = make([]byte, size)
		}
	} else {
		*buf = (*buf)[:size]
	}
	return *buf
}

func decodeBatch(payload []byte) ([]Record, error) {
	if len(payload) < batchHeaderSize {
		return nil, ErrCorrupt
	}
	switch payload[0] {
	case Version:
		return decodeBatchRecords(payload, false)
	case zeroInlineBatchVersion:
		return decodeZeroInlineBatch(payload)
	case recordRevisionBatchVersion:
		return decodeBatchRecords(payload, true)
	default:
		return nil, ErrCorrupt
	}
}

func decodeBatchV1(payload []byte) ([]Record, error) {
	return decodeBatchRecords(payload, false)
}

func decodeBatchRecords(payload []byte, withRevision bool) ([]Record, error) {
	count := binary.LittleEndian.Uint32(payload[1:5])
	headerSize := recordHeaderSize
	if withRevision {
		headerSize = recordRevisionHeaderSize
	}
	minBytes := int64(count) * int64(headerSize)
	if minBytes < 0 || minBytes > int64(len(payload)) {
		return nil, ErrCorrupt
	}
	if count > uint32(len(payload)/headerSize) {
		return nil, ErrCorrupt
	}

	records := make([]Record, 0, count)
	off := batchHeaderSize
	for i := uint32(0); i < count; i++ {
		if off+headerSize > len(payload) {
			return nil, ErrCorrupt
		}
		op := payload[off]
		keyLen := binary.LittleEndian.Uint16(payload[off+1 : off+3])
		valLen := binary.LittleEndian.Uint32(payload[off+3 : off+7])
		rid := binary.LittleEndian.Uint64(payload[off+7 : off+15])
		seq := binary.LittleEndian.Uint64(payload[off+15 : off+23])
		revision := uint64(0)
		if withRevision {
			revision = binary.LittleEndian.Uint64(payload[off+23 : off+31])
		}
		if recordSizeExceedsMaxWithHeader(headerSize, keyLen, valLen) {
			return nil, ErrRecordTooLarge
		}
		recSize := headerSize + int(keyLen) + int(valLen)
		if op == OpSetInlineZero {
			recSize = headerSize + int(keyLen)
		}
		if off+recSize > len(payload) {
			return nil, ErrCorrupt
		}
		keyStart := off + headerSize
		valStart := keyStart + int(keyLen)
		key := payload[keyStart:valStart]
		var val []byte
		if op != OpSetInlineZero {
			val = payload[valStart : valStart+int(valLen)]
		}

		switch op {
		case OpDelete:
			if valLen != 0 || rid != 0 {
				return nil, ErrCorrupt
			}
		case OpSetRID:
			if valLen != 0 || rid == 0 {
				return nil, ErrCorrupt
			}
		case OpSetInline:
			if rid != 0 {
				return nil, ErrCorrupt
			}
		case OpSetInlineZero:
			if rid != 0 {
				return nil, ErrCorrupt
			}
			val = make([]byte, int(valLen))
			op = OpSetInline
		default:
			return nil, ErrCorrupt
		}

		records = append(records, Record{Op: op, Key: key, Value: val, RID: rid, Seq: seq, Revision: revision})
		off += recSize
	}
	if off != len(payload) {
		return nil, ErrCorrupt
	}
	return records, nil
}

func decodeZeroInlineBatch(payload []byte) ([]Record, error) {
	if len(payload) < zeroInlineBatchHeaderSize {
		return nil, ErrCorrupt
	}
	count := binary.LittleEndian.Uint32(payload[1:5])
	seq := binary.LittleEndian.Uint64(payload[5:13])
	valLen := binary.LittleEndian.Uint32(payload[13:17])
	minBytes := int64(count) * int64(zeroInlineRecordHeaderSize)
	if minBytes < 0 || minBytes > int64(len(payload)-zeroInlineBatchHeaderSize) {
		return nil, ErrCorrupt
	}
	if recordSizeExceedsMax(0, valLen) {
		return nil, ErrRecordTooLarge
	}
	records := make([]Record, 0, count)
	value := make([]byte, int(valLen))
	off := zeroInlineBatchHeaderSize
	for i := uint32(0); i < count; i++ {
		if off+zeroInlineRecordHeaderSize > len(payload) {
			return nil, ErrCorrupt
		}
		keyLen := binary.LittleEndian.Uint16(payload[off : off+2])
		if recordSizeExceedsMax(keyLen, valLen) {
			return nil, ErrRecordTooLarge
		}
		off += zeroInlineRecordHeaderSize
		if off+int(keyLen) > len(payload) {
			return nil, ErrCorrupt
		}
		key := payload[off : off+int(keyLen)]
		off += int(keyLen)
		records = append(records, Record{Op: OpSetInline, Key: key, Value: value, Seq: seq})
	}
	if off != len(payload) {
		return nil, ErrCorrupt
	}
	return records, nil
}

func (r *Reader) Close() error {
	if r == nil || (r.f == nil && r.dstFile == nil) {
		return nil
	}
	if r.dec != nil {
		r.dec.Close()
		r.dec = nil
	}
	if cap(r.scanRaw) >= fixedWALExtentBufPoolMinSize {
		releaseFixedWALPendingBuf(r.scanRaw)
	}
	if cap(r.scanDecoded) >= fixedWALExtentBufPoolMinSize {
		releaseFixedWALPendingBuf(r.scanDecoded)
	}
	r.scanRaw = nil
	r.scanDecoded = nil
	if r.fixed != nil {
		r.fixed.releaseReaderSlices()
		r.fixed = nil
	}
	r.input = nil
	if !r.ownsFile {
		return nil
	}
	if r.dstFile != nil {
		err := closeWorldFile(r.dstFile)
		r.dstFile = nil
		return err
	}
	err := r.f.Close()
	r.f = nil
	return err
}
