package commitlog

import (
	"bytes"
	"encoding/binary"
)

const (
	CommandKindCompositeMutation     CommandKind   = 2
	PayloadFormatCompositeMutationV1 PayloadFormat = 17

	// Like the existing bounded native source-import command, the complete
	// command stays below the secure native 1 MiB frame profile. Journal and
	// transport owners still apply their own, possibly narrower admission.
	MaxCompositeMutationCommandBytesV1 = 768 << 10
	MaxCompositeMutationPayloadBytesV1 = MaxCompositeMutationCommandBytesV1 - commandFrameHeaderSize
	// Bound aggregate decoded member bytes across a single composite frame so
	// up to MaxCompositeMutationMembersV1 highly compressed members cannot
	// amplify startup replay memory to 128 * collectionBatchS2MaxDecodedBytes.
	MaxCompositeMutationDecodedBytesV1 = 16 << 20
	MaxCompositeMutationMembersV1      = 128
	compositeMutationHeaderBytesV1     = 2 + 2
	compositeMutationMemberBytesV1     = 2 + 2 + 8 + 4
)

// CompositeMutationMember is one ordered native mutation, not a child command
// frame. It has no independent identity, publication, extensions, or callback.
// Collection incarnation is the accepted logical identity, never a root ID.
// Raw members have zero incarnation; collection members require a nonzero one.
// Preparing/replaying members must aggregate their final effects before the
// enclosing command's single outer installation.
type CompositeMutationMember struct {
	Kind          CommandKind
	PayloadFormat PayloadFormat
	Incarnation   uint64
	Payload       []byte
}

func isAllowedCompositeCollectionBatchVersion(ver uint16) bool {
	switch ver {
	case collectionBatchPayloadVersionRaw,
		collectionBatchPayloadVersionS2,
		collectionBatchPayloadVersionZstd,
		collectionBatchPayloadVersionMinLZ,
		collectionBatchPayloadVersionBSONColumnarZstd,
		collectionBatchPayloadVersionBSONColumnarMinLZ:
		return true
	default:
		return false
	}
}

func checkCompositeMutationMemberDecodedBudget(member CompositeMutationMember, decodedTotal int) (int, error) {
	decodedLen := len(member.Payload)
	if (member.Kind == CommandKindCollectionInsertBatchByID && member.PayloadFormat == PayloadFormatCollectionInsertBatchByIDV1) ||
		(member.Kind == CommandKindCollectionUpdateBatchByID && member.PayloadFormat == PayloadFormatCollectionUpdateBatchByIDV1) {
		if member.Incarnation == 0 {
			return 0, ErrCorrupt
		}
		if len(member.Payload) < 2 {
			return 0, ErrCommandWALUnsupportedVersion
		}
		var err error
		decodedLen, err = CollectionBatchDecodedPayloadLen(member.Payload)
		if err != nil {
			return 0, err
		}
	}
	if decodedLen > MaxCompositeMutationDecodedBytesV1-decodedTotal {
		return 0, ErrRecordTooLarge
	}
	return decodedTotal + decodedLen, nil
}

func validateCompositeMutationMember(member CompositeMutationMember) error {
	_, err := validateCompositeMutationMemberMax(member, MaxCompositeMutationDecodedBytesV1)
	return err
}

func validateCompositeMutationMemberMax(member CompositeMutationMember, remainingDecoded int) (int, error) {
	switch member.Kind {
	case CommandKindRawKVBatch:
		if member.Incarnation != 0 || (member.PayloadFormat != PayloadFormatRawKVBatchV1 && member.PayloadFormat != PayloadFormatRawKVBatchV2) {
			return 0, ErrCorrupt
		}
	case CommandKindCollectionInsertBatchByID:
		if member.Incarnation == 0 || (member.PayloadFormat != PayloadFormatCollectionInsertBatchByIDV1 && member.PayloadFormat != PayloadFormatCollectionTypedBatchByIDV1) {
			return 0, ErrCorrupt
		}
	case CommandKindCollectionUpdateBatchByID:
		if member.Incarnation == 0 || (member.PayloadFormat != PayloadFormatCollectionUpdateBatchByIDV1 && member.PayloadFormat != PayloadFormatCollectionTypedBatchByIDV1) {
			return 0, ErrCorrupt
		}
	case CommandKindCollectionReplaceSourceByID:
		if member.Incarnation == 0 || (member.PayloadFormat != PayloadFormatCollectionTypedSourceByIDV1 && member.PayloadFormat != PayloadFormatCollectionReplaceSourceByIDV1) {
			return 0, ErrCorrupt
		}
	case CommandKindCollectionDeleteBatchByID:
		if member.Incarnation == 0 || member.PayloadFormat != PayloadFormatCollectionDeleteBatchByIDV1 {
			return 0, ErrCorrupt
		}
	default:
		// This excludes recursion, staged catalog/DDL, source import/progress,
		// graph, split-vector, partition, and durability control commands.
		return 0, ErrCommandWALUnsupportedKind
	}
	if member.Kind == CommandKindCollectionReplaceSourceByID && member.PayloadFormat == PayloadFormatCollectionReplaceSourceByIDV1 {
		return validateCompositeDeleteOnlySourceMax(member.Payload, uint64(remainingDecoded))
	}
	if member.Kind != CommandKindRawKVBatch && member.PayloadFormat != PayloadFormatCollectionTypedBatchByIDV1 && member.PayloadFormat != PayloadFormatCollectionTypedSourceByIDV1 {
		if len(member.Payload) < 2 {
			return 0, ErrCommandWALUnsupportedVersion
		}
		ver := binary.LittleEndian.Uint16(member.Payload[:2])
		if member.Kind == CommandKindCollectionDeleteBatchByID {
			if ver != collectionBatchPayloadVersionRaw {
				// Version-two colocated vector mutations carry standalone attempt and
				// outcome control. They cannot enter as apparently ordinary row members.
				return 0, ErrCommandWALUnsupportedVersion
			}
		} else if !isAllowedCompositeCollectionBatchVersion(ver) {
			// Version-two colocated vector mutations carry standalone attempt and
			// outcome control. They cannot enter as apparently ordinary row members.
			return 0, ErrCommandWALUnsupportedVersion
		}
	}
	if (member.Kind == CommandKindCollectionInsertBatchByID && member.PayloadFormat == PayloadFormatCollectionInsertBatchByIDV1) ||
		(member.Kind == CommandKindCollectionUpdateBatchByID && member.PayloadFormat == PayloadFormatCollectionUpdateBatchByIDV1) {
		return validateCollectionInsertBatchByIDPayloadMax(member.Payload, uint64(remainingDecoded))
	}
	if len(member.Payload) > remainingDecoded {
		return 0, ErrRecordTooLarge
	}
	// Only the existing payload validator is used, without assigning any child
	// identity or invoking a command application path.
	if err := validateCommandEnvelopePayload(CommandEnvelope{Kind: member.Kind,
		PayloadFormat: member.PayloadFormat, Payload: member.Payload}); err != nil {
		return 0, err
	}
	return len(member.Payload), nil
}

// The maintained typed producer uses the original source codec for a delete-
// only replacement. Reuse its existing non-owning section/header validators;
// ordinary JSON source inserts and colocated control envelopes stay fenced.
func validateCompositeDeleteOnlySourceMax(payload []byte, maxDecodedBytes uint64) (int, error) {
	deleted, inserted, err := collectionTypedSourceSections(payload)
	if err != nil {
		return 0, err
	}
	if len(deleted) < 2 || binary.LittleEndian.Uint16(deleted) != 1 {
		return 0, ErrCommandWALUnsupportedVersion
	}
	if err = validateCollectionDeleteBatchByIDPayload(deleted); err != nil {
		return 0, err
	}
	if uint64(len(deleted)) > maxDecodedBytes {
		return 0, ErrRecordTooLarge
	}
	remaining := maxDecodedBytes - uint64(len(deleted))
	if len(inserted) >= 2 {
		ver := binary.LittleEndian.Uint16(inserted[:2])
		if ver == collectionBatchPayloadVersionBSONColumnarZstd || ver == collectionBatchPayloadVersionBSONColumnarMinLZ {
			// Delete-only sources carry zero inserted documents; columnar codecs require >= 2.
			return 0, ErrCommandWALUnsupportedVersion
		}
	}
	insertedDecodedLen, err := CollectionBatchDecodedPayloadLen(inserted)
	if err != nil {
		return 0, err
	}
	if uint64(insertedDecodedLen) > remaining {
		return 0, ErrRecordTooLarge
	}
	insertedRaw, scratch, err := decompressCollectionBatchPayloadIfS2Borrowed(inserted)
	if err != nil {
		return 0, err
	}
	if scratch != nil {
		defer releaseCollectionBatchScratch(&collectionBatchRawScratchPool, scratch)
	}
	if err = validateCollectionInsertBatchByIDRawPayload(insertedRaw); err != nil {
		return 0, err
	}
	oldName, _, _, err := parseCollectionBatchHeader(deleted)
	if err != nil {
		return 0, err
	}
	newName, count, _, err := parseCollectionBatchHeader(insertedRaw)
	if err != nil {
		return 0, err
	}
	if count != 0 {
		return 0, ErrCommandWALUnsupportedKind
	}
	if !bytes.Equal(oldName, newName) {
		return 0, ErrCorrupt
	}
	return len(deleted) + len(insertedRaw), nil
}

// PlanCompositeMutationPayload validates every member before returning the
// exact bounded payload charge. It does not allocate the output command.
func PlanCompositeMutationPayload(members []CompositeMutationMember) (int, error) {
	if len(members) == 0 || len(members) > MaxCompositeMutationMembersV1 {
		return 0, ErrRecordTooLarge
	}
	total := compositeMutationHeaderBytesV1
	decodedTotal := 0
	for _, member := range members {
		if len(member.Payload) > MaxCompositeMutationPayloadBytesV1-compositeMutationMemberBytesV1-total {
			return 0, ErrRecordTooLarge
		}
		if _, err := checkCompositeMutationMemberDecodedBudget(member, decodedTotal); err != nil {
			return 0, err
		}
		memberDecoded, err := validateCompositeMutationMemberMax(member, MaxCompositeMutationDecodedBytesV1-decodedTotal)
		if err != nil {
			return 0, err
		}
		decodedTotal += memberDecoded
		total += compositeMutationMemberBytesV1 + len(member.Payload)
	}
	return total, nil
}

// isTrustedCompositeFastPathMember reports whether member is an ordinary
// non-columnar InsertBatch/UpdateBatch payload eligible for O(1) decoded-budget
// checking in PlanCompositeMutationPayloadTrusted. BSON-columnar v6/v7 are
// excluded because CollectionBatchDecodedPayloadLen reports columnar colBody
// bytes whereas WAL replay counts reconstructed v1 BSON bytes.
func isTrustedCompositeFastPathMember(member CompositeMutationMember) bool {
	if member.Incarnation == 0 || len(member.Payload) < 2 {
		return false
	}
	isBatch := (member.Kind == CommandKindCollectionInsertBatchByID && member.PayloadFormat == PayloadFormatCollectionInsertBatchByIDV1) ||
		(member.Kind == CommandKindCollectionUpdateBatchByID && member.PayloadFormat == PayloadFormatCollectionUpdateBatchByIDV1)
	if !isBatch {
		return false
	}
	switch binary.LittleEndian.Uint16(member.Payload[:2]) {
	case collectionBatchPayloadVersionRaw,
		collectionBatchPayloadVersionS2,
		collectionBatchPayloadVersionZstd,
		collectionBatchPayloadVersionMinLZ:
		return true
	default:
		return false
	}
}

// PlanCompositeMutationPayloadTrusted validates framing, member bounds, and
// aggregate decoded byte budget without decompressing freshly encoded
// non-columnar InsertBatch/UpdateBatch payloads produced in-process by
// commitlog batch encoders.
//
// Callers MUST only pass payloads produced in-process by commitlog batch
// encoders. Untrusted, external, or replayed payloads MUST use
// PlanCompositeMutationPayload / EncodeCompositeMutationPayloadTo /
// ScanCompositeMutationPayload.
//
// BSON-columnar members (v6/v7) and all other member kinds/formats fall back
// to full validateCompositeMutationMemberMax so reconstructed BSON accounting
// and sentinel errors match WAL replay identically.
func PlanCompositeMutationPayloadTrusted(members []CompositeMutationMember) (int, error) {
	if len(members) == 0 || len(members) > MaxCompositeMutationMembersV1 {
		return 0, ErrRecordTooLarge
	}
	total := compositeMutationHeaderBytesV1
	decodedTotal := 0
	for _, member := range members {
		if len(member.Payload) > MaxCompositeMutationPayloadBytesV1-compositeMutationMemberBytesV1-total {
			return 0, ErrRecordTooLarge
		}
		if isTrustedCompositeFastPathMember(member) {
			var err error
			decodedTotal, err = checkCompositeMutationMemberDecodedBudget(member, decodedTotal)
			if err != nil {
				return 0, err
			}
		} else {
			if _, err := checkCompositeMutationMemberDecodedBudget(member, decodedTotal); err != nil {
				return 0, err
			}
			memberDecoded, err := validateCompositeMutationMemberMax(member, MaxCompositeMutationDecodedBytesV1-decodedTotal)
			if err != nil {
				return 0, err
			}
			decodedTotal += memberDecoded
		}
		total += compositeMutationMemberBytesV1 + len(member.Payload)
	}
	return total, nil
}

func encodeCompositeMutationPayloadUncheckedTo(dst []byte, total int, members []CompositeMutationMember) []byte {
	if cap(dst) < total {
		dst = make([]byte, total)
	} else {
		dst = dst[:total]
	}
	binary.LittleEndian.PutUint16(dst[:2], 1)
	binary.LittleEndian.PutUint16(dst[2:4], uint16(len(members)))
	off := compositeMutationHeaderBytesV1
	for _, member := range members {
		binary.LittleEndian.PutUint16(dst[off:off+2], uint16(member.Kind))
		binary.LittleEndian.PutUint16(dst[off+2:off+4], uint16(member.PayloadFormat))
		binary.LittleEndian.PutUint64(dst[off+4:off+12], member.Incarnation)
		binary.LittleEndian.PutUint32(dst[off+12:off+16], uint32(len(member.Payload)))
		off += compositeMutationMemberBytesV1
		copy(dst[off:], member.Payload)
		off += len(member.Payload)
	}
	return dst
}

// EncodeCompositeMutationPayloadTo performs whole validation before changing
// caller-owned capacity, then copies payloads into one original command image.
// Source member payloads must not alias dst's writable capacity.
func EncodeCompositeMutationPayloadTo(dst []byte, members []CompositeMutationMember) ([]byte, error) {
	total, err := PlanCompositeMutationPayload(members)
	if err != nil {
		return nil, err
	}
	return encodeCompositeMutationPayloadUncheckedTo(dst, total, members), nil
}

// EncodeCompositeMutationPayloadTrustedTo encodes members into dst using
// PlanCompositeMutationPayloadTrusted for validation. It returns (nil, err)
// without mutating dst on error, and produces byte-for-byte identical output
// to EncodeCompositeMutationPayloadTo.
//
// Callers MUST only pass payloads produced in-process by commitlog batch
// encoders. Untrusted, external, or replayed payloads MUST use
// EncodeCompositeMutationPayloadTo / ScanCompositeMutationPayload.
// Source member payloads must not alias dst's writable capacity.
func EncodeCompositeMutationPayloadTrustedTo(dst []byte, members []CompositeMutationMember) ([]byte, error) {
	total, err := PlanCompositeMutationPayloadTrusted(members)
	if err != nil {
		return nil, err
	}
	return encodeCompositeMutationPayloadUncheckedTo(dst, total, members), nil
}

// validateCompositeMutationPayload checks the complete payload, including its
// final member and exact end, before any caller can observe a borrowed member.
func validateCompositeMutationPayload(raw []byte) (int, error) {
	if len(raw) < compositeMutationHeaderBytesV1 || len(raw) > MaxCompositeMutationPayloadBytesV1 {
		return 0, ErrCorrupt
	}
	if binary.LittleEndian.Uint16(raw[:2]) != 1 {
		return 0, ErrCommandWALUnsupportedVersion
	}
	count := int(binary.LittleEndian.Uint16(raw[2:4]))
	if count == 0 || count > MaxCompositeMutationMembersV1 {
		return 0, ErrCorrupt
	}
	off := compositeMutationHeaderBytesV1
	decodedTotal := 0
	for range count {
		member, next, err := compositeMutationMemberView(raw, off)
		if err != nil {
			return 0, err
		}
		if _, err := checkCompositeMutationMemberDecodedBudget(member, decodedTotal); err != nil {
			return 0, err
		}
		memberDecoded, err := validateCompositeMutationMemberMax(member, MaxCompositeMutationDecodedBytesV1-decodedTotal)
		if err != nil {
			return 0, err
		}
		decodedTotal += memberDecoded
		off = next
	}
	if off != len(raw) {
		return 0, ErrCorrupt
	}
	return count, nil
}

func compositeMutationMemberView(raw []byte, off int) (CompositeMutationMember, int, error) {
	if off < 0 || off > len(raw) || len(raw)-off < compositeMutationMemberBytesV1 {
		return CompositeMutationMember{}, 0, ErrCorrupt
	}
	n := uint64(binary.LittleEndian.Uint32(raw[off+12 : off+16]))
	start := off + compositeMutationMemberBytesV1
	if n > uint64(len(raw)-start) {
		return CompositeMutationMember{}, 0, ErrCorrupt
	}
	end := start + int(n)
	return CompositeMutationMember{
		Kind:          CommandKind(binary.LittleEndian.Uint16(raw[off : off+2])),
		PayloadFormat: PayloadFormat(binary.LittleEndian.Uint16(raw[off+2 : off+4])),
		Incarnation:   binary.LittleEndian.Uint64(raw[off+4 : off+12]), Payload: raw[start:end],
	}, end, nil
}

// DecodeCompositeMutationPayloadView returns a bounded descriptor array only
// after complete validation. Payload byte views borrow raw; its original owner
// must outlive member preparation and scrub every borrowed alias afterward.
func DecodeCompositeMutationPayloadView(raw []byte) ([]CompositeMutationMember, error) {
	count, err := validateCompositeMutationPayload(raw)
	if err != nil {
		return nil, err
	}
	members := make([]CompositeMutationMember, count)
	off := compositeMutationHeaderBytesV1
	for i := range members {
		members[i], off, _ = compositeMutationMemberView(raw, off)
	}
	return members, nil
}

// ScanCompositeMutationPayload visits ordered borrowed members only after
// validating the entire command. A malformed suffix invokes no visitor, so
// callers cannot accidentally prepare/publish a valid prefix during decoding.
func ScanCompositeMutationPayload(raw []byte, visit func(CompositeMutationMember) error) error {
	count, err := validateCompositeMutationPayload(raw)
	if err != nil || visit == nil {
		return err
	}
	off := compositeMutationHeaderBytesV1
	for range count {
		member, next, _ := compositeMutationMemberView(raw, off)
		if err := visit(member); err != nil {
			return err
		}
		off = next
	}
	return nil
}
