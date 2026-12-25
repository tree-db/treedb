package replication

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"hash/crc32"
	"math"
	"strings"
	"unicode/utf8"
)

const (
	// EnvelopeVersionV1 is the canonical wire format version for replicated command envelopes.
	EnvelopeVersionV1 uint8 = 1

	// NoIdempotencyTokenV1 is the reserved sentinel token that is never accepted
	// as a valid idempotency key, preserving exact parity with collections/vectorpartition.
	NoIdempotencyTokenV1 = "NoIdempotencyV1"

	// MaxIdempotencyKeyBytesV1 bounds the maximum byte length of an idempotency key,
	// preserving exact parity with collections/vectorpartition.
	MaxIdempotencyKeyBytesV1 = 1024

	// MaxPartitionIDBytes bounds the maximum UTF-8 byte length of a Watermark
	// PartitionID so replication metadata keys stay well below storage key limits.
	MaxPartitionIDBytes = 1024

	envelopeMagic         = "TDBE"
	envelopeHeaderBytes   = 4 + 1 + 8 + 8 + 8 + 4 + 4 + 4 // magic + ver + epoch + term + index + 3 lengths = 41
	envelopeChecksumBytes = 4
	envelopeMinBytes      = envelopeHeaderBytes + envelopeChecksumBytes
)

var (
	// ErrWatermarkRegression is returned when an envelope carries a lower Term
	// than the partition's already-applied watermark within the same Epoch.
	ErrWatermarkRegression = errors.New("replication: non-monotonic watermark")
	// ErrEpochMismatch is returned when an envelope carries an Epoch strictly
	// lower than the partition's already-applied Epoch.
	ErrEpochMismatch = errors.New("replication: fenced consensus epoch mismatch")
	// ErrCorruptEnvelope is returned when an encoded CommandEnvelope fails
	// framing, version, length, or CRC32C verification.
	ErrCorruptEnvelope = errors.New("replication: corrupt command envelope")
	// ErrInvalidWatermark is returned when a Watermark has an empty, invalid UTF-8,
	// NUL-containing, or oversized PartitionID, or a zero Index.
	ErrInvalidWatermark = errors.New("replication: invalid watermark")
	// ErrInvalidIdempotency is returned when an IdempotencyKey equals
	// NoIdempotencyTokenV1 or exceeds MaxIdempotencyKeyBytesV1 bytes.
	ErrInvalidIdempotency = errors.New("replication: invalid idempotency key")
	// ErrWatermarkMismatch is returned by ExportSnapshotCut when the DB's
	// persisted watermark for wm.PartitionID does not match wm.
	ErrWatermarkMismatch = errors.New("replication: snapshot watermark does not match DB state")
	// ErrBatchCommitForbidden is returned when an ApplyFunc attempts to call Write,
	// WriteSync, or Close on the StateApplier-managed treedb.Batch.
	ErrBatchCommitForbidden = errors.New("replication: ApplyFunc must not commit or close the apply batch")

	castagnoliTable = crc32.MakeTable(crc32.Castagnoli)
)

func crc32cSum(data []byte) uint32 {
	return crc32.Checksum(data, castagnoliTable)
}

func newCRC32CHash() hash.Hash32 {
	return crc32.New(castagnoliTable)
}

// Watermark identifies the exact consensus position applied to a partition.
type Watermark struct {
	PartitionID string `json:"partition_id"`
	Epoch       uint64 `json:"epoch"`
	Term        uint64 `json:"term"`
	Index       uint64 `json:"index"`
}

// CommandEnvelope is the deterministic, consensus-agnostic apply unit delivered
// by any Loglet (Safekeeper Raft, Multi-Raft, or S3 CAS) to a TreeDB owner.
type CommandEnvelope struct {
	Version        uint8
	Watermark      Watermark
	IdempotencyKey string // optional; <= MaxIdempotencyKeyBytesV1 bytes and != NoIdempotencyTokenV1
	Payload        []byte // opaque application/collection command payload
}

func validatePartitionID(partitionID string) error {
	if partitionID == "" {
		return fmt.Errorf("%w: partition_id is empty", ErrInvalidWatermark)
	}
	if len(partitionID) > MaxPartitionIDBytes {
		return fmt.Errorf("%w: partition_id length %d exceeds %d", ErrInvalidWatermark, len(partitionID), MaxPartitionIDBytes)
	}
	if !utf8.ValidString(partitionID) {
		return fmt.Errorf("%w: partition_id is not valid UTF-8", ErrInvalidWatermark)
	}
	if strings.IndexByte(partitionID, 0) >= 0 {
		return fmt.Errorf("%w: partition_id must not contain NUL byte", ErrInvalidWatermark)
	}
	return nil
}

func validateWatermark(wm Watermark) error {
	if err := validatePartitionID(wm.PartitionID); err != nil {
		return err
	}
	if wm.Index == 0 {
		return fmt.Errorf("%w: index must be >= 1", ErrInvalidWatermark)
	}
	return nil
}

func validateIdempotencyKey(key string, required bool) error {
	if key == "" {
		if required {
			return fmt.Errorf("%w: key is empty", ErrInvalidIdempotency)
		}
		return nil
	}
	if key == NoIdempotencyTokenV1 {
		return fmt.Errorf("%w: reserved token %q is not allowed", ErrInvalidIdempotency, NoIdempotencyTokenV1)
	}
	if len(key) > MaxIdempotencyKeyBytesV1 {
		return fmt.Errorf("%w: length %d exceeds %d", ErrInvalidIdempotency, len(key), MaxIdempotencyKeyBytesV1)
	}
	return nil
}

// EncodeEnvelope serializes env deterministically with length-prefixed binary
// framing and a trailing Castagnoli CRC32C checksum.
func EncodeEnvelope(env CommandEnvelope) ([]byte, error) {
	ver := env.Version
	if ver == 0 {
		ver = EnvelopeVersionV1
	}
	if ver != EnvelopeVersionV1 {
		return nil, fmt.Errorf("%w: unsupported envelope version %d", ErrCorruptEnvelope, ver)
	}
	if err := validateWatermark(env.Watermark); err != nil {
		return nil, err
	}
	if err := validateIdempotencyKey(env.IdempotencyKey, false); err != nil {
		return nil, err
	}
	if uint64(len(env.Payload)) > math.MaxUint32 {
		return nil, fmt.Errorf("%w: payload length %d exceeds uint32", ErrCorruptEnvelope, len(env.Payload))
	}

	totalLen := envelopeHeaderBytes + len(env.Watermark.PartitionID) + len(env.IdempotencyKey) + len(env.Payload) + envelopeChecksumBytes
	buf := make([]byte, totalLen)
	copy(buf[0:4], envelopeMagic)
	buf[4] = ver
	binary.BigEndian.PutUint64(buf[5:13], env.Watermark.Epoch)
	binary.BigEndian.PutUint64(buf[13:21], env.Watermark.Term)
	binary.BigEndian.PutUint64(buf[21:29], env.Watermark.Index)
	binary.BigEndian.PutUint32(buf[29:33], uint32(len(env.Watermark.PartitionID)))
	binary.BigEndian.PutUint32(buf[33:37], uint32(len(env.IdempotencyKey)))
	binary.BigEndian.PutUint32(buf[37:41], uint32(len(env.Payload)))

	off := envelopeHeaderBytes
	off += copy(buf[off:], env.Watermark.PartitionID)
	off += copy(buf[off:], env.IdempotencyKey)
	off += copy(buf[off:], env.Payload)

	sum := crc32.Checksum(buf[:off], castagnoliTable)
	binary.BigEndian.PutUint32(buf[off:off+4], sum)
	return buf, nil
}

// DecodeEnvelope verifies the framing, length bounds, version, and Castagnoli
// CRC32C checksum of raw and returns the decoded CommandEnvelope.
func DecodeEnvelope(raw []byte) (CommandEnvelope, error) {
	if len(raw) < envelopeMinBytes {
		return CommandEnvelope{}, fmt.Errorf("%w: envelope truncated (%d < %d bytes)", ErrCorruptEnvelope, len(raw), envelopeMinBytes)
	}
	if string(raw[0:4]) != envelopeMagic {
		return CommandEnvelope{}, fmt.Errorf("%w: invalid envelope magic", ErrCorruptEnvelope)
	}

	bodyEnd := len(raw) - envelopeChecksumBytes
	wantCRC := binary.BigEndian.Uint32(raw[bodyEnd:])
	gotCRC := crc32.Checksum(raw[:bodyEnd], castagnoliTable)
	if gotCRC != wantCRC {
		return CommandEnvelope{}, fmt.Errorf("%w: crc32c mismatch (got 0x%08x want 0x%08x)", ErrCorruptEnvelope, gotCRC, wantCRC)
	}

	ver := raw[4]
	if ver != EnvelopeVersionV1 {
		return CommandEnvelope{}, fmt.Errorf("%w: unsupported envelope version %d", ErrCorruptEnvelope, ver)
	}

	epoch := binary.BigEndian.Uint64(raw[5:13])
	term := binary.BigEndian.Uint64(raw[13:21])
	index := binary.BigEndian.Uint64(raw[21:29])
	partLen := uint64(binary.BigEndian.Uint32(raw[29:33]))
	idemLen := uint64(binary.BigEndian.Uint32(raw[33:37]))
	payloadLen := uint64(binary.BigEndian.Uint32(raw[37:41]))

	expectedTotal := uint64(envelopeHeaderBytes) + partLen + idemLen + payloadLen + uint64(envelopeChecksumBytes)
	if expectedTotal != uint64(len(raw)) {
		return CommandEnvelope{}, fmt.Errorf("%w: length mismatch (header expects %d bytes, got %d)", ErrCorruptEnvelope, expectedTotal, len(raw))
	}

	if partLen > MaxPartitionIDBytes {
		return CommandEnvelope{}, fmt.Errorf("%w: partition_id length %d exceeds %d", ErrInvalidWatermark, partLen, MaxPartitionIDBytes)
	}
	if idemLen > MaxIdempotencyKeyBytesV1 {
		return CommandEnvelope{}, fmt.Errorf("%w: length %d exceeds %d", ErrInvalidIdempotency, idemLen, MaxIdempotencyKeyBytesV1)
	}

	off := uint64(envelopeHeaderBytes)
	partID := string(raw[off : off+partLen])
	off += partLen
	idemKey := string(raw[off : off+idemLen])
	off += idemLen

	env := CommandEnvelope{
		Version: ver,
		Watermark: Watermark{
			PartitionID: partID,
			Epoch:       epoch,
			Term:        term,
			Index:       index,
		},
		IdempotencyKey: idemKey,
	}
	if err := validateWatermark(env.Watermark); err != nil {
		return CommandEnvelope{}, err
	}
	if err := validateIdempotencyKey(env.IdempotencyKey, false); err != nil {
		return CommandEnvelope{}, err
	}
	if payloadLen > 0 {
		env.Payload = make([]byte, payloadLen)
		copy(env.Payload, raw[off:off+payloadLen])
	}
	return env, nil
}
