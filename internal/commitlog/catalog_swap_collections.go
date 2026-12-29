package commitlog

import (
	"bytes"
	"encoding/binary"
)

const (
	catalogSwapCollectionsPayloadVersion    = uint16(1)
	catalogSwapCollectionsPayloadHeaderSize = 2 + 4
	catalogSwapCollectionEntryHeaderSize    = 4 + 4 + 4
)

// CatalogSwapCollectionEntry describes one atomic replacement within
// CommandKindCatalogSwapCollections (PayloadFormatCatalogSwapCollectionsV1):
// Target is moved to Backup (or dropped if Backup is empty) and Replacement is
// installed under Target in the same catalog commit.
type CatalogSwapCollectionEntry struct {
	Target      string
	Replacement string
	Backup      string
}

// CatalogSwapCollectionsPayload is the deterministic payload for
// CommandKindCatalogSwapCollections (PayloadFormatCatalogSwapCollectionsV1).
type CatalogSwapCollectionsPayload struct {
	Swaps []CatalogSwapCollectionEntry
}

func validateCatalogSwapEntries(swaps []CatalogSwapCollectionEntry) error {
	if len(swaps) == 0 {
		return ErrCorrupt
	}
	seen := make(map[string]struct{}, 3*len(swaps))
	addName := func(name string) bool {
		if len(bytes.TrimSpace([]byte(name))) == 0 {
			return false
		}
		if _, dup := seen[name]; dup {
			return false
		}
		seen[name] = struct{}{}
		return true
	}
	for _, s := range swaps {
		if !addName(s.Target) || !addName(s.Replacement) {
			return ErrCorrupt
		}
		if s.Backup != "" && !addName(s.Backup) {
			return ErrCorrupt
		}
	}
	return nil
}

// EncodeCatalogSwapCollectionsPayload encodes a deterministic
// PayloadFormatCatalogSwapCollectionsV1 command-WAL payload.
func EncodeCatalogSwapCollectionsPayload(swaps []CatalogSwapCollectionEntry) ([]byte, error) {
	if err := validateCatalogSwapEntries(swaps); err != nil {
		return nil, err
	}
	if commandFrameIntExceedsUint32(len(swaps)) {
		return nil, ErrRecordTooLarge
	}
	total := uint64(catalogSwapCollectionsPayloadHeaderSize)
	for _, s := range swaps {
		if commandFrameIntExceedsUint32(len(s.Target)) ||
			commandFrameIntExceedsUint32(len(s.Replacement)) ||
			commandFrameIntExceedsUint32(len(s.Backup)) {
			return nil, ErrRecordTooLarge
		}
		entryLen := uint64(catalogSwapCollectionEntryHeaderSize) +
			uint64(len(s.Target)) + uint64(len(s.Replacement)) + uint64(len(s.Backup))
		if entryLen > maxCommandFrameUint32 || total > maxCommandFrameUint32-entryLen {
			return nil, ErrRecordTooLarge
		}
		total += entryLen
	}
	if total > uint64(int(^uint(0)>>1)) {
		return nil, ErrRecordTooLarge
	}
	out := make([]byte, int(total))
	binary.LittleEndian.PutUint16(out[0:2], catalogSwapCollectionsPayloadVersion)
	binary.LittleEndian.PutUint32(out[2:6], uint32(len(swaps)))
	off := catalogSwapCollectionsPayloadHeaderSize
	for _, s := range swaps {
		binary.LittleEndian.PutUint32(out[off:off+4], uint32(len(s.Target)))
		binary.LittleEndian.PutUint32(out[off+4:off+8], uint32(len(s.Replacement)))
		binary.LittleEndian.PutUint32(out[off+8:off+12], uint32(len(s.Backup)))
		off += catalogSwapCollectionEntryHeaderSize
		copy(out[off:off+len(s.Target)], s.Target)
		off += len(s.Target)
		copy(out[off:off+len(s.Replacement)], s.Replacement)
		off += len(s.Replacement)
		copy(out[off:off+len(s.Backup)], s.Backup)
		off += len(s.Backup)
	}
	return out, nil
}

// DecodeCatalogSwapCollectionsPayload decodes and validates a
// PayloadFormatCatalogSwapCollectionsV1 command-WAL payload.
func DecodeCatalogSwapCollectionsPayload(payload []byte) (CatalogSwapCollectionsPayload, error) {
	if len(payload) < catalogSwapCollectionsPayloadHeaderSize {
		return CatalogSwapCollectionsPayload{}, ErrCorrupt
	}
	version := binary.LittleEndian.Uint16(payload[0:2])
	if version != catalogSwapCollectionsPayloadVersion {
		return CatalogSwapCollectionsPayload{}, ErrCommandWALUnsupportedVersion
	}
	count := binary.LittleEndian.Uint32(payload[2:6])
	if count == 0 {
		return CatalogSwapCollectionsPayload{}, ErrCorrupt
	}
	rem := uint64(len(payload) - catalogSwapCollectionsPayloadHeaderSize)
	if uint64(count) > rem/uint64(catalogSwapCollectionEntryHeaderSize) {
		return CatalogSwapCollectionsPayload{}, ErrCorrupt
	}
	swaps := make([]CatalogSwapCollectionEntry, 0, int(count))
	off := catalogSwapCollectionsPayloadHeaderSize
	for i := uint32(0); i < count; i++ {
		if len(payload)-off < catalogSwapCollectionEntryHeaderSize {
			return CatalogSwapCollectionsPayload{}, ErrCorrupt
		}
		targetLen := binary.LittleEndian.Uint32(payload[off : off+4])
		replLen := binary.LittleEndian.Uint32(payload[off+4 : off+8])
		backupLen := binary.LittleEndian.Uint32(payload[off+8 : off+12])
		off += catalogSwapCollectionEntryHeaderSize
		need := uint64(targetLen) + uint64(replLen) + uint64(backupLen)
		if need > uint64(len(payload)-off) {
			return CatalogSwapCollectionsPayload{}, ErrCorrupt
		}
		target := string(payload[off : off+int(targetLen)])
		off += int(targetLen)
		repl := string(payload[off : off+int(replLen)])
		off += int(replLen)
		backup := string(payload[off : off+int(backupLen)])
		off += int(backupLen)
		swaps = append(swaps, CatalogSwapCollectionEntry{
			Target:      target,
			Replacement: repl,
			Backup:      backup,
		})
	}
	if off != len(payload) {
		return CatalogSwapCollectionsPayload{}, ErrCorrupt
	}
	if err := validateCatalogSwapEntries(swaps); err != nil {
		return CatalogSwapCollectionsPayload{}, err
	}
	return CatalogSwapCollectionsPayload{Swaps: swaps}, nil
}
