package commitlog

import (
	"bytes"
	"encoding/binary"
)

const (
	catalogSwapCollectionsPayloadVersion    = uint16(1)
	catalogSwapCollectionsPayloadVersionV2  = uint16(2)
	catalogSwapCollectionsPayloadVersionV3  = uint16(3)
	catalogSwapCollectionsPayloadHeaderSize = 2 + 4
	catalogSwapCollectionEntryHeaderSize    = 4 + 4 + 4
	catalogSwapCollectionEntryHeaderSizeV3  = 4 + 4 + 4 + 1
	catalogSwapEntryFlagFenceBackup         = uint8(1 << 0)
	catalogSwapEntryFlagAllocateBackupInc   = uint8(1 << 1)
	catalogSwapEntryFlagRequireBackupRLS    = uint8(1 << 2)
	catalogSwapEntryFlagRequireTargetRLS    = uint8(1 << 3)
	catalogSwapEntryFlagOverrideTargetRLS   = uint8(1 << 4)
	catalogSwapEntryFlagTargetRequiresRLS   = uint8(1 << 5)
	catalogSwapEntryFlagMask                = catalogSwapEntryFlagFenceBackup | catalogSwapEntryFlagAllocateBackupInc | catalogSwapEntryFlagRequireBackupRLS | catalogSwapEntryFlagRequireTargetRLS | catalogSwapEntryFlagOverrideTargetRLS | catalogSwapEntryFlagTargetRequiresRLS
)

// CatalogSwapCollectionEntry describes one atomic replacement within
// CommandKindCatalogSwapCollections (PayloadFormatCatalogSwapCollectionsV1):
// Target is moved to Backup (or dropped if Backup is empty) and Replacement is
// installed under Target in the same catalog commit.
type CatalogSwapCollectionEntry struct {
	Target                    string
	Replacement               string
	Backup                    string
	FenceBackupPrivateStaging bool
	AllocateBackupIncarnation bool
	RequireBackupRLS          bool
	RequireTargetRLS          bool
	OverrideTargetRLS         bool
	TargetRequiresRLS         bool
}

// CatalogSwapCollectionsPayload is the deterministic payload for
// CommandKindCatalogSwapCollections (PayloadFormatCatalogSwapCollectionsV1).
// Version 1 encodes Swaps only; Version 2 atomically co-encodes optional
// non-overlapping TxnBatches published in the same storage commit; Version 3
// adds per-entry flags (e.g. FenceBackupPrivateStaging) plus optional
// TxnBatches (txnLen == 0 when absent).
type CatalogSwapCollectionsPayload struct {
	Swaps      []CatalogSwapCollectionEntry
	TxnBatches []CollectionTxnBatch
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
		if s.Backup != "" {
			if !addName(s.Backup) {
				return ErrCorrupt
			}
		} else if s.FenceBackupPrivateStaging || s.AllocateBackupIncarnation || s.RequireBackupRLS {
			return ErrCorrupt
		}
	}
	return nil
}

func validateCatalogSwapTxnBatchesDisjoint(swaps []CatalogSwapCollectionEntry, batches []CollectionTxnBatch) error {
	if len(batches) == 0 {
		return nil
	}
	swapNames := make(map[string]struct{}, 3*len(swaps))
	for _, s := range swaps {
		swapNames[s.Target] = struct{}{}
		swapNames[s.Replacement] = struct{}{}
		if s.Backup != "" {
			swapNames[s.Backup] = struct{}{}
		}
	}
	for _, b := range batches {
		if _, clash := swapNames[b.Collection]; clash {
			return ErrCorrupt
		}
	}
	return nil
}

// EncodeCatalogSwapCollectionsPayload encodes a deterministic
// PayloadFormatCatalogSwapCollectionsV1 command-WAL payload (swaps only).
func EncodeCatalogSwapCollectionsPayload(swaps []CatalogSwapCollectionEntry) ([]byte, error) {
	return EncodeCatalogSwapCollectionsWithTxnPayload(swaps, nil)
}

// EncodeCatalogSwapCollectionsWithTxnPayload encodes a deterministic
// PayloadFormatCatalogSwapCollectionsV1 command-WAL payload. Entries without
// per-entry flags emit version 1 (swaps only) or version 2 (swaps + txnBatches);
// entries with per-entry flags (such as FenceBackupPrivateStaging) emit
// version 3 carrying the flags byte and optional txnBatches.
func EncodeCatalogSwapCollectionsWithTxnPayload(swaps []CatalogSwapCollectionEntry, txnBatches []CollectionTxnBatch) ([]byte, error) {
	if err := validateCatalogSwapEntries(swaps); err != nil {
		return nil, err
	}
	if err := validateCatalogSwapTxnBatchesDisjoint(swaps, txnBatches); err != nil {
		return nil, err
	}
	if commandFrameIntExceedsUint32(len(swaps)) {
		return nil, ErrRecordTooLarge
	}
	hasFlags := false
	for _, s := range swaps {
		if s.FenceBackupPrivateStaging || s.AllocateBackupIncarnation || s.RequireBackupRLS || s.RequireTargetRLS || s.OverrideTargetRLS || s.TargetRequiresRLS {
			hasFlags = true
			break
		}
	}
	var txnPayload []byte
	if len(txnBatches) > 0 {
		var err error
		txnPayload, err = EncodeCollectionTxnBatchPayload(txnBatches)
		if err != nil {
			return nil, err
		}
		if commandFrameIntExceedsUint32(len(txnPayload)) {
			return nil, ErrRecordTooLarge
		}
	}
	entryHdrSize := uint64(catalogSwapCollectionEntryHeaderSize)
	if hasFlags {
		entryHdrSize = uint64(catalogSwapCollectionEntryHeaderSizeV3)
	}
	total := uint64(catalogSwapCollectionsPayloadHeaderSize)
	for _, s := range swaps {
		if commandFrameIntExceedsUint32(len(s.Target)) ||
			commandFrameIntExceedsUint32(len(s.Replacement)) ||
			commandFrameIntExceedsUint32(len(s.Backup)) {
			return nil, ErrRecordTooLarge
		}
		entryLen := entryHdrSize +
			uint64(len(s.Target)) + uint64(len(s.Replacement)) + uint64(len(s.Backup))
		if entryLen > maxCommandFrameUint32 || total > maxCommandFrameUint32-entryLen {
			return nil, ErrRecordTooLarge
		}
		total += entryLen
	}
	version := catalogSwapCollectionsPayloadVersion
	if hasFlags {
		version = catalogSwapCollectionsPayloadVersionV3
		extra := uint64(4) + uint64(len(txnPayload))
		if extra > maxCommandFrameUint32 || total > maxCommandFrameUint32-extra {
			return nil, ErrRecordTooLarge
		}
		total += extra
	} else if len(txnPayload) > 0 {
		version = catalogSwapCollectionsPayloadVersionV2
		extra := uint64(4) + uint64(len(txnPayload))
		if extra > maxCommandFrameUint32 || total > maxCommandFrameUint32-extra {
			return nil, ErrRecordTooLarge
		}
		total += extra
	}
	if total > uint64(int(^uint(0)>>1)) {
		return nil, ErrRecordTooLarge
	}
	out := make([]byte, int(total))
	binary.LittleEndian.PutUint16(out[0:2], version)
	binary.LittleEndian.PutUint32(out[2:6], uint32(len(swaps)))
	off := catalogSwapCollectionsPayloadHeaderSize
	for _, s := range swaps {
		binary.LittleEndian.PutUint32(out[off:off+4], uint32(len(s.Target)))
		binary.LittleEndian.PutUint32(out[off+4:off+8], uint32(len(s.Replacement)))
		binary.LittleEndian.PutUint32(out[off+8:off+12], uint32(len(s.Backup)))
		off += catalogSwapCollectionEntryHeaderSize
		if hasFlags {
			var flags uint8
			if s.FenceBackupPrivateStaging {
				flags |= catalogSwapEntryFlagFenceBackup
			}
			if s.AllocateBackupIncarnation {
				flags |= catalogSwapEntryFlagAllocateBackupInc
			}
			if s.RequireBackupRLS {
				flags |= catalogSwapEntryFlagRequireBackupRLS
			}
			if s.RequireTargetRLS {
				flags |= catalogSwapEntryFlagRequireTargetRLS
			}
			if s.OverrideTargetRLS {
				flags |= catalogSwapEntryFlagOverrideTargetRLS
			}
			if s.TargetRequiresRLS {
				flags |= catalogSwapEntryFlagTargetRequiresRLS
			}
			out[off] = flags
			off++
		}
		copy(out[off:off+len(s.Target)], s.Target)
		off += len(s.Target)
		copy(out[off:off+len(s.Replacement)], s.Replacement)
		off += len(s.Replacement)
		copy(out[off:off+len(s.Backup)], s.Backup)
		off += len(s.Backup)
	}
	if version == catalogSwapCollectionsPayloadVersionV2 || version == catalogSwapCollectionsPayloadVersionV3 {
		binary.LittleEndian.PutUint32(out[off:off+4], uint32(len(txnPayload)))
		off += 4
		copy(out[off:off+len(txnPayload)], txnPayload)
	}
	return out, nil
}

// DecodeCatalogSwapCollectionsPayload decodes and validates a
// PayloadFormatCatalogSwapCollectionsV1 command-WAL payload (v1 swaps-only,
// v2 swaps + co-committed DML batches, or v3 swaps with per-entry flags +
// optional DML batches).
func DecodeCatalogSwapCollectionsPayload(payload []byte) (CatalogSwapCollectionsPayload, error) {
	if len(payload) < catalogSwapCollectionsPayloadHeaderSize {
		return CatalogSwapCollectionsPayload{}, ErrCorrupt
	}
	version := binary.LittleEndian.Uint16(payload[0:2])
	if version != catalogSwapCollectionsPayloadVersion &&
		version != catalogSwapCollectionsPayloadVersionV2 &&
		version != catalogSwapCollectionsPayloadVersionV3 {
		return CatalogSwapCollectionsPayload{}, ErrCommandWALUnsupportedVersion
	}
	count := binary.LittleEndian.Uint32(payload[2:6])
	if count == 0 {
		return CatalogSwapCollectionsPayload{}, ErrCorrupt
	}
	entryHdrSize := catalogSwapCollectionEntryHeaderSize
	if version == catalogSwapCollectionsPayloadVersionV3 {
		entryHdrSize = catalogSwapCollectionEntryHeaderSizeV3
	}
	rem := uint64(len(payload) - catalogSwapCollectionsPayloadHeaderSize)
	if uint64(count) > rem/uint64(entryHdrSize) {
		return CatalogSwapCollectionsPayload{}, ErrCorrupt
	}
	swaps := make([]CatalogSwapCollectionEntry, 0, int(count))
	off := catalogSwapCollectionsPayloadHeaderSize
	for i := uint32(0); i < count; i++ {
		if len(payload)-off < entryHdrSize {
			return CatalogSwapCollectionsPayload{}, ErrCorrupt
		}
		targetLen := binary.LittleEndian.Uint32(payload[off : off+4])
		replLen := binary.LittleEndian.Uint32(payload[off+4 : off+8])
		backupLen := binary.LittleEndian.Uint32(payload[off+8 : off+12])
		off += catalogSwapCollectionEntryHeaderSize
		var flags uint8
		if version == catalogSwapCollectionsPayloadVersionV3 {
			flags = payload[off]
			off++
			if flags&^catalogSwapEntryFlagMask != 0 {
				return CatalogSwapCollectionsPayload{}, ErrCorrupt
			}
		}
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
			Target:                    target,
			Replacement:               repl,
			Backup:                    backup,
			FenceBackupPrivateStaging: flags&catalogSwapEntryFlagFenceBackup != 0,
			AllocateBackupIncarnation: flags&catalogSwapEntryFlagAllocateBackupInc != 0,
			RequireBackupRLS:          flags&catalogSwapEntryFlagRequireBackupRLS != 0,
			RequireTargetRLS:          flags&catalogSwapEntryFlagRequireTargetRLS != 0,
			OverrideTargetRLS:         flags&catalogSwapEntryFlagOverrideTargetRLS != 0,
			TargetRequiresRLS:         flags&catalogSwapEntryFlagTargetRequiresRLS != 0,
		})
	}
	if err := validateCatalogSwapEntries(swaps); err != nil {
		return CatalogSwapCollectionsPayload{}, err
	}
	if version == catalogSwapCollectionsPayloadVersion {
		if off != len(payload) {
			return CatalogSwapCollectionsPayload{}, ErrCorrupt
		}
		return CatalogSwapCollectionsPayload{Swaps: swaps}, nil
	}
	if len(payload)-off < 4 {
		return CatalogSwapCollectionsPayload{}, ErrCorrupt
	}
	txnLen := binary.LittleEndian.Uint32(payload[off : off+4])
	off += 4
	if version == catalogSwapCollectionsPayloadVersionV3 && txnLen == 0 {
		if off != len(payload) {
			return CatalogSwapCollectionsPayload{}, ErrCorrupt
		}
		return CatalogSwapCollectionsPayload{Swaps: swaps}, nil
	}
	if txnLen == 0 || uint64(txnLen) != uint64(len(payload)-off) {
		return CatalogSwapCollectionsPayload{}, ErrCorrupt
	}
	batches, err := DecodeCollectionTxnBatchPayload(payload[off : off+int(txnLen)])
	if err != nil {
		return CatalogSwapCollectionsPayload{}, err
	}
	if err := validateCatalogSwapTxnBatchesDisjoint(swaps, batches); err != nil {
		return CatalogSwapCollectionsPayload{}, err
	}
	return CatalogSwapCollectionsPayload{Swaps: swaps, TxnBatches: batches}, nil
}
