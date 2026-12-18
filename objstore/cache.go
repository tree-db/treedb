package objstore

import "treedb.dev/internal/remotereader"

const DefaultRAMCacheBytes = remotereader.DefaultRAMCacheBytes

// BlockKey identifies a cached block by immutable content hash, alignment
// size, and index.
type BlockKey = remotereader.BlockKey

// SharedRangeBlockCache is a bounded in-memory LRU of immutable blocks.
type SharedRangeBlockCache = remotereader.RAMCache

// NewSharedRangeBlockCache creates a bounded in-memory LRU cache. If maxBytes
// is <= 0, DefaultRAMCacheBytes is used.
func NewSharedRangeBlockCache(maxBytes int64) *SharedRangeBlockCache {
	return remotereader.NewRAMCache(maxBytes)
}

// DiskRangeBlockCache is an optional persistent local-disk block cache keyed
// strictly by (SegmentSHA256, BlockIdx) with CRC32C (Castagnoli) verification
// via TreeDB/internal/crc. Corrupt or truncated entries are ignored and deleted
// so callers cleanly fall back to remote fetches.
type DiskRangeBlockCache = remotereader.DiskRangeBlockCache

func NewDiskRangeBlockCache(dir string) (*DiskRangeBlockCache, error) {
	return remotereader.NewDiskRangeBlockCache(dir)
}
func isValidSHA256Hex(s string) bool              { return remotereader.ValidSHA256Hex(s) }
func normalizeSHA256Hex(s string) (string, error) { return remotereader.NormalizeSHA256Hex(s) }
