package memtable

import (
	"encoding/binary"
	"math"
	"math/bits"
)

// Split-block Bloom filter for immutable cowBulkRun layers.
//
// Each 64-bit word is split into four 16-bit lanes. One deterministic 64-bit
// wyhash per lookup supplies both the power-of-2 word index (upper 48 bits)
// and the 4-bit lane mask (lower 16 bits), allowing (*cowBulkRuns).get to hash
// once outside the run loop and reject ~99% of non-matching runs with a single
// cache-line probe and zero heap allocations (100% pure Go / treedb_safe).
const (
	cowBulkBloomBitsPerKey = 12

	cowBulkWyS0   uint64 = 0xa0761d6478bd642f
	cowBulkWyS1   uint64 = 0xe7037ed1a0b428db
	cowBulkWyS2   uint64 = 0x8ebc6af09c88c6e3
	cowBulkWyS3   uint64 = 0x589965cc75374cc3
	cowBulkWySeed uint64 = 0x9e3779b97f4a7c15
)

type cowBulkBloom struct {
	words []uint64
}

// cowBulkBloomWords returns the power-of-2 count of 64-bit words sized for
// numEntries keys (>= cowBulkBloomBitsPerKey bits/key).
// Power-of-2 sizing ensures single-cycle bitmask indexing on probe and strictly
// monotonic cowAllocation(uint64(words)*8) on both 32-bit and 64-bit targets.
func cowBulkBloomWords(numEntries int) int {
	if numEntries <= 0 {
		return 0
	}
	n := uint64(numEntries)
	if n > (math.MaxUint64-63)/cowBulkBloomBitsPerKey {
		return 0
	}
	minWords := (n*cowBulkBloomBitsPerKey + 63) / 64
	if minWords <= 1 {
		return 1
	}
	shift := bits.Len64(minWords - 1)
	if shift >= 63 {
		return 0
	}
	pow2 := uint64(1) << shift
	maxInt := uint64(int(^uint(0) >> 1))
	if pow2 > maxInt/8 {
		return 0
	}
	return int(pow2)
}

// cowBulkBloomCharge returns the exact COWBudget allocation charge for a
// split-block Bloom filter sized for numEntries keys.
func cowBulkBloomCharge(numEntries int) uint64 {
	if numEntries <= 0 {
		return 0
	}
	words := cowBulkBloomWords(numEntries)
	if words == 0 {
		return math.MaxUint64
	}
	return cowAllocation(uint64(words) * 8)
}

func cowBulkWyMix(a, b uint64) uint64 {
	hi, lo := bits.Mul64(a, b)
	return hi ^ lo
}

func cowBulkReadU32String(s string, off int) uint64 {
	b := s[off : off+4]
	_ = b[3]
	return uint64(b[0]) | uint64(b[1])<<8 | uint64(b[2])<<16 | uint64(b[3])<<24
}

func cowBulkReadU64String(s string, off int) uint64 {
	b := s[off : off+8]
	_ = b[7]
	return uint64(b[0]) | uint64(b[1])<<8 | uint64(b[2])<<16 | uint64(b[3])<<24 |
		uint64(b[4])<<32 | uint64(b[5])<<40 | uint64(b[6])<<48 | uint64(b[7])<<56
}

// cowBulkBloomHashBytes computes a fast deterministic 64-bit hash over key bytes.
// Produces the exact same digest as cowBulkBloomHashString(string(p)).
func cowBulkBloomHashBytes(p []byte) uint64 {
	n := len(p)
	seed := cowBulkWySeed
	var a, b uint64
	switch {
	case n == 0:
	case n <= 3:
		a = (uint64(p[0]) << 16) | (uint64(p[n>>1]) << 8) | uint64(p[n-1])
	case n <= 8:
		a = uint64(binary.LittleEndian.Uint32(p[:4]))
		b = uint64(binary.LittleEndian.Uint32(p[n-4:]))
	case n <= 16:
		a = binary.LittleEndian.Uint64(p[:8])
		b = binary.LittleEndian.Uint64(p[n-8:])
	default:
		i := n
		off := 0
		if i > 48 {
			see1 := seed
			see2 := seed
			for i > 48 {
				seed = cowBulkWyMix(binary.LittleEndian.Uint64(p[off:])^cowBulkWyS1, binary.LittleEndian.Uint64(p[off+8:])^seed)
				see1 = cowBulkWyMix(binary.LittleEndian.Uint64(p[off+16:])^cowBulkWyS2, binary.LittleEndian.Uint64(p[off+24:])^see1)
				see2 = cowBulkWyMix(binary.LittleEndian.Uint64(p[off+32:])^cowBulkWyS3, binary.LittleEndian.Uint64(p[off+40:])^see2)
				off += 48
				i -= 48
			}
			seed ^= see1 ^ see2
		}
		for i > 16 {
			seed = cowBulkWyMix(binary.LittleEndian.Uint64(p[off:])^cowBulkWyS1, binary.LittleEndian.Uint64(p[off+8:])^seed)
			off += 16
			i -= 16
		}
		a = binary.LittleEndian.Uint64(p[n-16:])
		b = binary.LittleEndian.Uint64(p[n-8:])
	}
	a ^= cowBulkWyS1
	b ^= seed
	hi, lo := bits.Mul64(a, b)
	return cowBulkWyMix(lo^cowBulkWyS0^uint64(n), hi^cowBulkWyS1)
}

// cowBulkBloomHashString computes the exact same 64-bit hash as
// cowBulkBloomHashBytes without allocating or using unsafe.
func cowBulkBloomHashString(s string) uint64 {
	n := len(s)
	seed := cowBulkWySeed
	var a, b uint64
	switch {
	case n == 0:
	case n <= 3:
		a = (uint64(s[0]) << 16) | (uint64(s[n>>1]) << 8) | uint64(s[n-1])
	case n <= 8:
		a = cowBulkReadU32String(s, 0)
		b = cowBulkReadU32String(s, n-4)
	case n <= 16:
		a = cowBulkReadU64String(s, 0)
		b = cowBulkReadU64String(s, n-8)
	default:
		i := n
		off := 0
		if i > 48 {
			see1 := seed
			see2 := seed
			for i > 48 {
				seed = cowBulkWyMix(cowBulkReadU64String(s, off)^cowBulkWyS1, cowBulkReadU64String(s, off+8)^seed)
				see1 = cowBulkWyMix(cowBulkReadU64String(s, off+16)^cowBulkWyS2, cowBulkReadU64String(s, off+24)^see1)
				see2 = cowBulkWyMix(cowBulkReadU64String(s, off+32)^cowBulkWyS3, cowBulkReadU64String(s, off+40)^see2)
				off += 48
				i -= 48
			}
			seed ^= see1 ^ see2
		}
		for i > 16 {
			seed = cowBulkWyMix(cowBulkReadU64String(s, off)^cowBulkWyS1, cowBulkReadU64String(s, off+8)^seed)
			off += 16
			i -= 16
		}
		a = cowBulkReadU64String(s, n-16)
		b = cowBulkReadU64String(s, n-8)
	}
	a ^= cowBulkWyS1
	b ^= seed
	hi, lo := bits.Mul64(a, b)
	return cowBulkWyMix(lo^cowBulkWyS0^uint64(n), hi^cowBulkWyS1)
}

func cowBulkBloomMask(h uint32) uint64 {
	return (uint64(1) << (h & 15)) |
		((uint64(1) << 16) << ((h >> 4) & 15)) |
		((uint64(1) << 32) << ((h >> 8) & 15)) |
		((uint64(1) << 48) << ((h >> 12) & 15))
}

func cowBulkBloomBuildEntries(entries []cowDeltaEntry) cowBulkBloom {
	numWords := cowBulkBloomWords(len(entries))
	if numWords == 0 {
		return cowBulkBloom{}
	}
	words := make([]uint64, numWords)
	wordMask := uint(numWords - 1)
	for i := range entries {
		h := cowBulkBloomHashString(entries[i].key)
		words[uint(h>>16)&wordMask] |= cowBulkBloomMask(uint32(h))
	}
	return cowBulkBloom{words: words}
}

func (f cowBulkBloom) empty() bool {
	return len(f.words) == 0
}

func (f cowBulkBloom) mayContainHash(h uint64) bool {
	return f.mayContainPrepared(uint(h>>16), cowBulkBloomMask(uint32(h)))
}

func (f cowBulkBloom) mayContainPrepared(wordHash uint, mask uint64) bool {
	n := len(f.words)
	if n == 0 {
		return true
	}
	return f.words[wordHash&uint(n-1)]&mask == mask
}

func (f cowBulkBloom) mayContainBytes(key []byte) bool {
	if len(f.words) == 0 {
		return true
	}
	return f.mayContainHash(cowBulkBloomHashBytes(key))
}
