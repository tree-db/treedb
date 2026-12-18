package objstore

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"treedb.dev/internal/crc"
	"treedb.dev/internal/remotereader"
)

const (
	// DefaultRAMCacheBytes is the default capacity of SharedRangeBlockCache (64 MiB).
	DefaultRAMCacheBytes = remotereader.DefaultRAMCacheBytes

	diskBlockMagic0 = 'T'
	diskBlockMagic1 = 'D'
	diskBlockMagic2 = 'B'
	diskBlockMagic3 = '1'
	diskBlockHeader = 8 // 4-byte magic + 4-byte little-endian CRC32C
)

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
type DiskRangeBlockCache struct {
	dir string
}

// NewDiskRangeBlockCache initializes a persistent disk block cache under dir.
func NewDiskRangeBlockCache(dir string) (*DiskRangeBlockCache, error) {
	cleaned := filepath.Clean(strings.TrimSpace(dir))
	if cleaned == "" || cleaned == "." {
		return nil, errors.New("objstore: DiskRangeBlockCache directory is empty")
	}
	if err := os.MkdirAll(cleaned, 0o755); err != nil {
		return nil, err
	}
	return &DiskRangeBlockCache{dir: cleaned}, nil
}

// Dir returns the root directory of the disk cache.
func (d *DiskRangeBlockCache) Dir() string {
	if d == nil {
		return ""
	}
	return d.dir
}

func isValidSHA256Hex(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')) {
			return false
		}
	}
	return true
}

func normalizeSHA256Hex(s string) (string, error) {
	trimmed := strings.ToLower(strings.TrimSpace(s))
	if !isValidSHA256Hex(trimmed) {
		return "", fmt.Errorf("objstore: invalid sha256 hex %q", s)
	}
	return trimmed, nil
}

func (d *DiskRangeBlockCache) blockPath(key BlockKey) (string, error) {
	if d == nil || d.dir == "" {
		return "", errors.New("objstore: disk cache is nil")
	}
	if key.BlockSize <= 0 {
		return "", fmt.Errorf("objstore: non-positive block size %d", key.BlockSize)
	}
	if key.BlockIdx < 0 {
		return "", fmt.Errorf("objstore: negative block index %d", key.BlockIdx)
	}
	sha, err := normalizeSHA256Hex(key.SegmentSHA256)
	if err != nil {
		return "", err
	}
	return filepath.Join(d.dir, sha[:2], sha, "b"+strconv.FormatInt(key.BlockSize, 10), "blk-"+strconv.FormatInt(key.BlockIdx, 10)+".bin"), nil
}

// BlockPathForTest returns the on-disk path for key (useful for verifying
// corruption handling or cache isolation).
func (d *DiskRangeBlockCache) BlockPath(key BlockKey) (string, error) {
	return d.blockPath(key)
}

// Get reads and CRC32C-verifies a cached block from disk. If the file is
// missing, truncated, or fails CRC32C verification, Get returns (nil, false)
// (removing corrupt entries best-effort).
func (d *DiskRangeBlockCache) Get(key BlockKey) ([]byte, bool) {
	if d == nil {
		return nil, false
	}
	p, err := d.blockPath(key)
	if err != nil {
		return nil, false
	}
	raw, err := os.ReadFile(p)
	if err != nil {
		return nil, false
	}
	if len(raw) < diskBlockHeader ||
		raw[0] != diskBlockMagic0 ||
		raw[1] != diskBlockMagic1 ||
		raw[2] != diskBlockMagic2 ||
		raw[3] != diskBlockMagic3 {
		_ = os.Remove(p)
		return nil, false
	}
	wantCRC := binary.LittleEndian.Uint32(raw[4:8])
	payload := raw[diskBlockHeader:]
	if crc.ChecksumCastagnoli(payload) != wantCRC {
		_ = os.Remove(p)
		return nil, false
	}
	return payload, true
}

// Put writes data to the persistent disk cache with a CRC32C header using an
// atomic temporary-file rename.
func (d *DiskRangeBlockCache) Put(key BlockKey, data []byte) error {
	if d == nil || len(data) == 0 {
		return nil
	}
	p, err := d.blockPath(key)
	if err != nil {
		return err
	}
	parent := filepath.Dir(p)
	if err := os.MkdirAll(parent, 0o755); err != nil {
		return err
	}
	buf := make([]byte, diskBlockHeader+len(data))
	buf[0] = diskBlockMagic0
	buf[1] = diskBlockMagic1
	buf[2] = diskBlockMagic2
	buf[3] = diskBlockMagic3
	binary.LittleEndian.PutUint32(buf[4:8], crc.ChecksumCastagnoli(data))
	copy(buf[diskBlockHeader:], data)

	tmp, err := os.CreateTemp(parent, ".blk-*.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if _, err := tmp.Write(buf); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, p); err != nil {
		return err
	}
	cleanup = false
	return nil
}
