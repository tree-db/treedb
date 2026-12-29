// Package crc is TreeDB's audited CRC-32 facade.
//
// Checksum, ChecksumParts, and Update use the CRC-32/IEEE polynomial and
// preserve the byte-for-byte values produced by hash/crc32.ChecksumIEEE and
// hash/crc32.Update. ChecksumCastagnoli, ChecksumCastagnoliParts, and
// UpdateCastagnoli use the CRC-32C (Castagnoli) polynomial and preserve the
// byte-for-byte values produced by hash/crc32 with hash/crc32.Castagnoli.
// TreeDB stores these checksum bytes on disk, so this package centralizes
// routing through github.com/tree-db/go-crc32-asm without changing polynomial
// or verification semantics.
//
// go-crc32-asm selects architecture-specific acceleration where available and
// uses its bit-compatible fallback on unsupported architectures; callers must
// treat either path as the same fail-closed verification primitive.
package crc

import (
	"hash"
	"runtime"

	crc32 "github.com/tree-db/go-crc32-asm"
)

const (
	// IEEE is the IEEE 802.3 CRC-32 polynomial.
	IEEE = crc32.IEEE
	// Castagnoli is the Castagnoli CRC-32C polynomial.
	Castagnoli = crc32.Castagnoli
)

var (
	table           = crc32.MakeTable(crc32.IEEE)
	castagnoliTable = crc32.MakeTable(crc32.Castagnoli)
)

// NewIEEE returns a new hash.Hash32 computing the CRC-32/IEEE checksum via
// go-crc32-asm.
func NewIEEE() hash.Hash32 {
	return crc32.NewIEEE()
}

// NewCastagnoli returns a new hash.Hash32 computing the CRC-32C (Castagnoli)
// checksum via go-crc32-asm.
func NewCastagnoli() hash.Hash32 {
	return crc32.New(castagnoliTable)
}

// Checksum returns the CRC-32/IEEE checksum of data.
func Checksum(data []byte) uint32 {
	if len(data) < crcSlicing8MaxLen {
		return updateIEEESlicing8(0, data)
	}
	if runtime.GOARCH == "amd64" && len(data) > 256 && len(data)&511 >= 128 {
		return updateAMD64Stepped(0, data)
	}
	return crc32.Checksum(data, table)
}

// ChecksumParts returns the CRC-32/IEEE checksum over the concatenation of parts.
func ChecksumParts(parts ...[]byte) uint32 {
	sum := uint32(0)
	for _, p := range parts {
		if len(p) == 0 {
			continue
		}
		sum = Update(sum, p)
	}
	return sum
}

// Update extends sum with data using the CRC-32/IEEE polynomial.
func Update(sum uint32, data []byte) uint32 {
	if len(data) == 0 {
		return sum
	}
	if len(data) < crcSlicing8MaxLen {
		return updateIEEESlicing8(sum, data)
	}
	if runtime.GOARCH == "arm64" && sum != 0 && len(data) >= 576 {
		return Combine(sum, crc32.Checksum(data, table), len(data))
	}
	if runtime.GOARCH == "amd64" && len(data) > 256 && len(data)&511 >= 128 {
		return updateAMD64Stepped(sum, data)
	}
	return crc32.Update(sum, table, data)
}

// updateAMD64Stepped splits non-512B-aligned amd64 buffers into 512B/256B/128B
// aligned chunks so go-crc32-asm uses VPCLMUL512/VPCLMUL256/PCLMUL8 for the
// tail instead of falling back to slicing-by-8 for 128..511B remainders.
func updateAMD64Stepped(sum uint32, data []byte) uint32 {
	if n := len(data) &^ 511; n > 0 {
		sum = crc32.Update(sum, table, data[:n])
		data = data[n:]
	}
	if len(data) >= 256 {
		sum = crc32.Update(sum, table, data[:256])
		data = data[256:]
	}
	if len(data) >= 128 {
		sum = crc32.Update(sum, table, data[:128])
		data = data[128:]
	}
	if len(data) > 0 {
		if len(data) < crcSlicing8MaxLen {
			sum = updateIEEESlicing8(sum, data)
		} else {
			sum = crc32.Update(sum, table, data)
		}
	}
	return sum
}

// ChecksumCastagnoli returns the CRC-32C (Castagnoli) checksum of data.
func ChecksumCastagnoli(data []byte) uint32 {
	return crc32.Checksum(data, castagnoliTable)
}

// ChecksumCastagnoliParts returns the CRC-32C (Castagnoli) checksum over the
// concatenation of parts.
func ChecksumCastagnoliParts(parts ...[]byte) uint32 {
	sum := uint32(0)
	for _, p := range parts {
		if len(p) == 0 {
			continue
		}
		sum = crc32.Update(sum, castagnoliTable, p)
	}
	return sum
}

// UpdateCastagnoli extends sum with data using the CRC-32C (Castagnoli) polynomial.
func UpdateCastagnoli(sum uint32, data []byte) uint32 {
	if len(data) == 0 {
		return sum
	}
	return crc32.Update(sum, castagnoliTable, data)
}
