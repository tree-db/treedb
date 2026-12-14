package page

import (
	"encoding/binary"
	"errors"
	"unsafe"

	"treedb.dev/internal/crc"
)

var ErrInvalidPageType = errors.New("invalid page type")

const (
	// PageSize is the fixed size of a page in bytes.
	PageSize = 4096

	// DefaultInlineThreshold determines when a value is stored in the value log.
	DefaultInlineThreshold = 512

	// PageHeaderSize is the size of the PageHeader struct.
	PageHeaderSize = 16

	// ValuePtrSize is the size of the ValuePtr struct.
	ValuePtrSize = 16

	// PackedValuePtrSize is the on-disk size of a packed ValuePtr encoding.
	//
	// Layout: Offset32 (u32 LE) | Length (u32 LE) | FileID (u32 LE).
	// This is used by experimental leaf encodings to reduce pointer payload.
	PackedValuePtrSize = 12

	// EntryRevisionSize is the on-page size of a native raw-KV entry revision.
	EntryRevisionSize = 8
)

var nativeLittleEndian = func() bool {
	var v uint16 = 1
	return *(*byte)(unsafe.Pointer(&v)) == 1
}()

// PageType represents the type of page (Meta, Freelist, Internal, Leaf).
type PageType uint16

const (
	PageTypeMeta     PageType = 0x01
	PageTypeFreelist PageType = 0x02
	PageTypeInternal PageType = 0x03
	PageTypeLeaf     PageType = 0x04
	// Page types 0x05-0x08 are reserved by the standalone COW freelist V1
	// codec. Production metas do not reference them until the format cutover.
	PageTypeFreelistGeneration  PageType = 0x05
	PageTypeFreelistIndex       PageType = 0x06
	PageTypeFreelistChunk       PageType = 0x07
	PageTypeFreelistReservation PageType = 0x08
	PageTypeDependencyManifest  PageType = 0x09
	PageTypeDurableRootRecord   PageType = 0x0a
	PageTypePrimaryDirectory    PageType = 0x0b
	PageTypePrimaryCapsule      PageType = 0x0c
)

// PageHeader represents the 16-byte header of a page.
// | PageID   (8 bytes)       |
// | Checksum (4 bytes)       |
// | Flags    (2 bytes)       |
// | Count    (2 bytes)       |
type PageHeader struct {
	PageID   uint64
	Checksum uint32
	Flags    uint16
	Count    uint16
}

// ValuePtr points to data stored in the value log.
// | Offset   (8 bytes)      |  // 8-byte aligned
// | Length   (4 bytes)      |
// | FileID   (4 bytes)      |
type ValuePtr struct {
	Offset uint64
	Length uint32
	FileID uint32
}

// EntryRevision is TreeDB's monotonic visible-entry token for raw KV values.
//
// A zero revision means legacy/no-revision metadata. Non-zero revisions travel
// with native write data and leaf entries instead of through a side index.
type EntryRevision uint64

const LegacyEntryRevision EntryRevision = 0

// pageChecksumFieldZeroNibble is the precomputed 4-bit nibble lookup table for
// Z^(PageSize-8), cancelling a non-zero 4-byte checksum field at bytes [8:12]
// of a standard PageSize page in 8 branchless table lookups.
var pageChecksumFieldZeroNibble [8][16]uint32

func init() {
	var mat [32]uint32
	for i := 0; i < 32; i++ {
		mat[i] = crc.Combine(uint32(1)<<i, 0, PageSize-8)
	}
	for nib := 0; nib < 8; nib++ {
		base := nib * 4
		b0, b1, b2, b3 := mat[base], mat[base+1], mat[base+2], mat[base+3]
		pageChecksumFieldZeroNibble[nib] = [16]uint32{
			0, b0, b1, b0 ^ b1,
			b2, b2 ^ b0, b2 ^ b1, b2 ^ b0 ^ b1,
			b3, b3 ^ b0, b3 ^ b1, b3 ^ b0 ^ b1,
			b3 ^ b2, b3 ^ b2 ^ b0, b3 ^ b2 ^ b1, b3 ^ b2 ^ b0 ^ b1,
		}
	}
}

func cancelPageChecksumField(stored uint32) uint32 {
	return pageChecksumFieldZeroNibble[0][stored&0xf] ^
		pageChecksumFieldZeroNibble[1][(stored>>4)&0xf] ^
		pageChecksumFieldZeroNibble[2][(stored>>8)&0xf] ^
		pageChecksumFieldZeroNibble[3][(stored>>12)&0xf] ^
		pageChecksumFieldZeroNibble[4][(stored>>16)&0xf] ^
		pageChecksumFieldZeroNibble[5][(stored>>20)&0xf] ^
		pageChecksumFieldZeroNibble[6][(stored>>24)&0xf] ^
		pageChecksumFieldZeroNibble[7][stored>>28]
}

// Checksum returns the CRC-32/IEEE checksum of data.
func Checksum(data []byte) uint32 {
	return crc.Checksum(data)
}

// CalculateChecksum computes the checksum of the page data,
// treating checksum bytes 8-11 (data[8:12]) as zero.
func CalculateChecksum(data []byte) uint32 {
	if len(data) < PageHeaderSize {
		return 0
	}
	// Hash the full contiguous page once and cancel bytes 8-11 algebraically
	// over GF(2) so non-mutating verification avoids splitting the page across
	// unaligned chunks:
	//   CRC(data with [8:12]=0) == CRC(data) ^ Z^(len(data)-8)(LE32(data[8:12])).
	sum := crc.Checksum(data)
	if stored := binary.LittleEndian.Uint32(data[8:12]); stored != 0 {
		if len(data) == PageSize {
			sum ^= cancelPageChecksumField(stored)
		} else {
			sum ^= crc.Combine(stored, 0, len(data)-8)
		}
	}
	return sum
}

// CalculateChecksumWithZeroGap computes the checksum for a logical page made of
// prefix + zero-filled gap + suffix. The prefix must include the checksum field
// at bytes 8-11, which is treated as zero.
func CalculateChecksumWithZeroGap(prefix []byte, gapLen int, suffix []byte) uint32 {
	if len(prefix) < PageHeaderSize {
		panic("page: checksum zero-gap prefix is shorter than page header")
	}
	if gapLen < 0 {
		panic("page: checksum zero-gap length is negative")
	}
	sum := crc.Checksum(prefix)
	stored := binary.LittleEndian.Uint32(prefix[8:12])
	isFullPage := len(prefix) <= PageSize && gapLen <= PageSize-len(prefix) && len(suffix) == PageSize-len(prefix)-gapLen
	if stored != 0 && !isFullPage {
		sum ^= crc.Combine(stored, 0, len(prefix)-8)
	}
	if gapLen > 0 {
		sum = crc.AppendZeros(sum, gapLen)
	}
	if len(suffix) > 0 {
		sum = crc.Update(sum, suffix)
	}
	if stored != 0 && isFullPage {
		sum ^= cancelPageChecksumField(stored)
	}
	return sum
}

// UpdateChecksum computes CRC-32/IEEE for the page while treating checksum bytes
// 8-11 (data[8:12]) as zero, then writes the computed checksum back into the
// page header.
// It mutates data in-place and returns the computed checksum.
func UpdateChecksum(data []byte) uint32 {
	if len(data) < PageHeaderSize {
		return 0
	}
	data[8] = 0
	data[9] = 0
	data[10] = 0
	data[11] = 0
	sum := crc.Checksum(data)
	binary.LittleEndian.PutUint32(data[8:12], sum)
	return sum
}

// VerifyChecksumNonMutating verifies that the page checksum matches the data,
// assuming checksum bytes 8-11 (data[8:12]) are zero for the calculation.
// It avoids modifying the underlying buffer.
func VerifyChecksumNonMutating(data []byte) bool {
	if len(data) < PageHeaderSize {
		return false
	}
	stored := binary.LittleEndian.Uint32(data[8:12])
	computed := CalculateChecksum(data)
	return stored == computed
}

// EncodeHeader encodes the PageHeader into the provided buffer.
// The buffer must be at least PageHeaderSize bytes.
func (h *PageHeader) Encode(buf []byte) {
	_ = buf[PageHeaderSize-1] // Bounds check elimination
	if nativeLittleEndian {
		*(*[PageHeaderSize]byte)(unsafe.Pointer(&buf[0])) = *(*[PageHeaderSize]byte)(unsafe.Pointer(h))
		return
	}
	binary.LittleEndian.PutUint64(buf[0:8], h.PageID)
	binary.LittleEndian.PutUint32(buf[8:12], h.Checksum)
	binary.LittleEndian.PutUint16(buf[12:14], h.Flags)
	binary.LittleEndian.PutUint16(buf[14:16], h.Count)
}

// DecodeHeader decodes the PageHeader from the provided buffer.
func DecodeHeader(buf []byte) PageHeader {
	_ = buf[PageHeaderSize-1] // Bounds check elimination
	if nativeLittleEndian {
		var h PageHeader
		*(*[PageHeaderSize]byte)(unsafe.Pointer(&h)) = *(*[PageHeaderSize]byte)(unsafe.Pointer(&buf[0]))
		return h
	}
	return PageHeader{
		PageID:   binary.LittleEndian.Uint64(buf[0:8]),
		Checksum: binary.LittleEndian.Uint32(buf[8:12]),
		Flags:    binary.LittleEndian.Uint16(buf[12:14]),
		Count:    binary.LittleEndian.Uint16(buf[14:16]),
	}
}

// EncodeValuePtr encodes the ValuePtr into the provided buffer.
// The buffer must be at least ValuePtrSize bytes.
func (v *ValuePtr) Encode(buf []byte) {
	_ = buf[ValuePtrSize-1] // Bounds check elimination
	if nativeLittleEndian {
		*(*[ValuePtrSize]byte)(unsafe.Pointer(&buf[0])) = *(*[ValuePtrSize]byte)(unsafe.Pointer(v))
		return
	}
	binary.LittleEndian.PutUint64(buf[0:8], v.Offset)
	binary.LittleEndian.PutUint32(buf[8:12], v.Length)
	binary.LittleEndian.PutUint32(buf[12:16], v.FileID)
}

// DecodeValuePtr decodes the ValuePtr from the provided buffer.
func DecodeValuePtr(buf []byte) ValuePtr {
	_ = buf[ValuePtrSize-1] // Bounds check elimination
	if nativeLittleEndian {
		var v ValuePtr
		*(*[ValuePtrSize]byte)(unsafe.Pointer(&v)) = *(*[ValuePtrSize]byte)(unsafe.Pointer(&buf[0]))
		return v
	}
	return ValuePtr{
		Offset: binary.LittleEndian.Uint64(buf[0:8]),
		Length: binary.LittleEndian.Uint32(buf[8:12]),
		FileID: binary.LittleEndian.Uint32(buf[12:16]),
	}
}

// EncodePackedValuePtr encodes ptr into dst using the packed 12-byte encoding.
// dst must be at least PackedValuePtrSize bytes.
//
// Packed pointers store Offset as u32. Callers must ensure ptr.Offset fits.
func EncodePackedValuePtr(dst []byte, ptr ValuePtr) {
	_ = dst[PackedValuePtrSize-1] // Bounds check elimination
	if ptr.Offset > uint64(^uint32(0)) {
		panic("page: packed ValuePtr offset overflows u32")
	}
	binary.LittleEndian.PutUint32(dst[0:4], uint32(ptr.Offset))
	binary.LittleEndian.PutUint32(dst[4:8], ptr.Length)
	binary.LittleEndian.PutUint32(dst[8:12], ptr.FileID)
}

// DecodePackedValuePtr decodes a packed 12-byte ValuePtr from src.
// src must be at least PackedValuePtrSize bytes.
func DecodePackedValuePtr(src []byte) ValuePtr {
	_ = src[PackedValuePtrSize-1] // Bounds check elimination
	return ValuePtr{
		Offset: uint64(binary.LittleEndian.Uint32(src[0:4])),
		Length: binary.LittleEndian.Uint32(src[4:8]),
		FileID: binary.LittleEndian.Uint32(src[8:12]),
	}
}

// CastHeader casts the beginning of a byte slice to a PageHeader struct pointer.
// Use with caution: implies unsafe access and assumes strict layout matching.
// This is an alternative to Encode/Decode for zero-copy access if needed,
// but requires the struct memory layout to match the wire format (packing).
// Go structs usually have padding/alignment.
// PageHeader: 8 + 4 + 2 + 2 = 16 bytes. Naturally aligned.
// ValuePtr: 8 + 4 + 2 + 2 = 16 bytes. Naturally aligned.
// So, we can use unsafe casting if endianness matches the machine's endianness.
// However, the spec requires LittleEndian. If the host is BigEndian, this fails.
// For now, we stick to Encode/Decode or binary.LittleEndian read/write for safety across archs
// unless zero-copy is strictly required and we add endianness checks.
// The spec mentions: "Implementation Note: To maximize throughput... use unsafe.Pointer casting".
// This implies the on-disk format should match the in-memory struct layout,
// AND the machine is likely LittleEndian (standard for Cosmos/x86/ARM).
// Let's implement a UnsafeCastHeader for when we have the mmap slice.
func UnsafeCastHeader(data []byte) *PageHeader {
	if !nativeLittleEndian {
		panic("UnsafeCastHeader requires little-endian host")
	}
	return (*PageHeader)(unsafe.Pointer(&data[0]))
}

// PrimaryBankNamespace separates complete immutable primary banks from DATA
// page IDs. The physical bank file uses the low local page ID; native page
// headers and directory operands retain this exact logical namespace.
const PrimaryBankNamespace uint64 = 1 << 62
