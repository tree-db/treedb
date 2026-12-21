package commitlog

import (
	"bytes"
	"encoding/binary"
)

// CatalogIndexMutationPayload carries a logical schema transition. Physical
// roots and interpretation counters are reconstructed from the accepted cut.
type CatalogIndexMutationPayload struct {
	Collection               string
	Incarnation              uint64
	BeforeMetadata, Metadata []byte
}

func EncodeCatalogIndexMutationPayload(p CatalogIndexMutationPayload) ([]byte, error) {
	if p.Collection == "" || p.Incarnation == 0 || len(p.BeforeMetadata) == 0 || len(p.Metadata) == 0 {
		return nil, ErrCorrupt
	}
	n := uint64(22) + uint64(len(p.Collection)) + uint64(len(p.BeforeMetadata)) + uint64(len(p.Metadata))
	if n > uint64(^uint32(0)) || n > uint64(int(^uint(0)>>1)) {
		return nil, ErrRecordTooLarge
	}
	b := make([]byte, int(n))
	binary.LittleEndian.PutUint16(b, 1)
	binary.LittleEndian.PutUint64(b[2:], p.Incarnation)
	binary.LittleEndian.PutUint32(b[10:], uint32(len(p.Collection)))
	binary.LittleEndian.PutUint32(b[14:], uint32(len(p.BeforeMetadata)))
	binary.LittleEndian.PutUint32(b[18:], uint32(len(p.Metadata)))
	i := 22
	i += copy(b[i:], p.Collection)
	i += copy(b[i:], p.BeforeMetadata)
	copy(b[i:], p.Metadata)
	return b, nil
}

func validateCatalogIndexMutationPayload(b []byte) error {
	if len(b) < 22 || binary.LittleEndian.Uint16(b) != 1 || binary.LittleEndian.Uint64(b[2:]) == 0 {
		return ErrCorrupt
	}
	a, c, d := uint64(binary.LittleEndian.Uint32(b[10:])), uint64(binary.LittleEndian.Uint32(b[14:])), uint64(binary.LittleEndian.Uint32(b[18:]))
	if a == 0 || c == 0 || d == 0 || 22+a+c+d != uint64(len(b)) {
		return ErrCorrupt
	}
	return nil
}

func DecodeCatalogIndexMutationPayload(b []byte) (CatalogIndexMutationPayload, error) {
	if err := validateCatalogIndexMutationPayload(b); err != nil {
		return CatalogIndexMutationPayload{}, err
	}
	a, c := int(binary.LittleEndian.Uint32(b[10:])), int(binary.LittleEndian.Uint32(b[14:]))
	return CatalogIndexMutationPayload{Collection: string(b[22 : 22+a]), Incarnation: binary.LittleEndian.Uint64(b[2:]), BeforeMetadata: append([]byte(nil), b[22+a:22+a+c]...), Metadata: append([]byte(nil), b[22+a+c:]...)}, nil
}

const (
	catalogCollectionIndexMutationPayloadVersion    = uint16(1)
	catalogCollectionIndexMutationPayloadHeaderSize = 2 + 1 + 4 + 4 + 4
)

// CatalogCollectionIndexMutationOp identifies a scalar/range secondary index
// catalog mutation for non-native (legacy) command_wal_v2 collections.
type CatalogCollectionIndexMutationOp uint8

const (
	CatalogCollectionIndexMutationCreate CatalogCollectionIndexMutationOp = iota + 1
	CatalogCollectionIndexMutationDrop
	CatalogCollectionIndexMutationDropAll
)

// CatalogCollectionIndexMutationPayload is the deterministic payload for
// CommandKindCatalogCollectionIndexMutation
// (PayloadFormatCatalogCollectionIndexMutationV1).
type CatalogCollectionIndexMutationPayload struct {
	Op         CatalogCollectionIndexMutationOp
	Collection string
	IndexJSON  []byte
	Names      []string
}

// EncodeCatalogCollectionIndexMutationPayload encodes a deterministic
// PayloadFormatCatalogCollectionIndexMutationV1 command-WAL payload.
func EncodeCatalogCollectionIndexMutationPayload(p CatalogCollectionIndexMutationPayload) ([]byte, error) {
	if len(bytes.TrimSpace([]byte(p.Collection))) == 0 {
		return nil, ErrCorrupt
	}
	switch p.Op {
	case CatalogCollectionIndexMutationCreate:
		if len(p.IndexJSON) == 0 || len(p.Names) != 0 {
			return nil, ErrCorrupt
		}
	case CatalogCollectionIndexMutationDrop:
		if len(p.IndexJSON) != 0 || len(p.Names) == 0 {
			return nil, ErrCorrupt
		}
		for i, name := range p.Names {
			if len(bytes.TrimSpace([]byte(name))) == 0 {
				return nil, ErrCorrupt
			}
			if i > 0 && p.Names[i-1] >= name {
				return nil, ErrCorrupt
			}
		}
	case CatalogCollectionIndexMutationDropAll:
		if len(p.IndexJSON) != 0 || len(p.Names) != 0 {
			return nil, ErrCorrupt
		}
	default:
		return nil, ErrCorrupt
	}
	total := uint64(catalogCollectionIndexMutationPayloadHeaderSize) + uint64(len(p.Collection)) + uint64(len(p.IndexJSON))
	for _, name := range p.Names {
		if uint64(len(name)) > maxCommandFrameUint32 {
			return nil, ErrRecordTooLarge
		}
		total += 4 + uint64(len(name))
		if total > maxCommandFrameUint32 || total > uint64(int(^uint(0)>>1)) {
			return nil, ErrRecordTooLarge
		}
	}
	if total > maxCommandFrameUint32 || total > uint64(int(^uint(0)>>1)) {
		return nil, ErrRecordTooLarge
	}
	out := make([]byte, int(total))
	binary.LittleEndian.PutUint16(out[0:2], catalogCollectionIndexMutationPayloadVersion)
	out[2] = byte(p.Op)
	binary.LittleEndian.PutUint32(out[3:7], uint32(len(p.Collection)))
	binary.LittleEndian.PutUint32(out[7:11], uint32(len(p.IndexJSON)))
	binary.LittleEndian.PutUint32(out[11:15], uint32(len(p.Names)))
	off := catalogCollectionIndexMutationPayloadHeaderSize
	off += copy(out[off:], p.Collection)
	off += copy(out[off:], p.IndexJSON)
	for _, name := range p.Names {
		binary.LittleEndian.PutUint32(out[off:off+4], uint32(len(name)))
		off += 4
		off += copy(out[off:], name)
	}
	return out, nil
}

// DecodeCatalogCollectionIndexMutationPayload decodes and validates a
// PayloadFormatCatalogCollectionIndexMutationV1 command-WAL payload.
func DecodeCatalogCollectionIndexMutationPayload(payload []byte) (CatalogCollectionIndexMutationPayload, error) {
	if len(payload) < catalogCollectionIndexMutationPayloadHeaderSize {
		return CatalogCollectionIndexMutationPayload{}, ErrCorrupt
	}
	if binary.LittleEndian.Uint16(payload[0:2]) != catalogCollectionIndexMutationPayloadVersion {
		return CatalogCollectionIndexMutationPayload{}, ErrCommandWALUnsupportedVersion
	}
	op := CatalogCollectionIndexMutationOp(payload[2])
	collLen := uint64(binary.LittleEndian.Uint32(payload[3:7]))
	indexJSONLen := uint64(binary.LittleEndian.Uint32(payload[7:11]))
	nameCount := uint64(binary.LittleEndian.Uint32(payload[11:15]))
	off := uint64(catalogCollectionIndexMutationPayloadHeaderSize)
	if collLen == 0 || off+collLen > uint64(len(payload)) {
		return CatalogCollectionIndexMutationPayload{}, ErrCorrupt
	}
	collection := string(payload[off : off+collLen])
	if len(bytes.TrimSpace([]byte(collection))) == 0 {
		return CatalogCollectionIndexMutationPayload{}, ErrCorrupt
	}
	off += collLen
	if off+indexJSONLen > uint64(len(payload)) {
		return CatalogCollectionIndexMutationPayload{}, ErrCorrupt
	}
	var indexJSON []byte
	if indexJSONLen > 0 {
		indexJSON = append([]byte(nil), payload[off:off+indexJSONLen]...)
	}
	off += indexJSONLen
	var names []string
	if nameCount > 0 {
		if nameCount > uint64(len(payload)-int(off))/4 {
			return CatalogCollectionIndexMutationPayload{}, ErrCorrupt
		}
		names = make([]string, 0, int(nameCount))
		for i := uint64(0); i < nameCount; i++ {
			if off+4 > uint64(len(payload)) {
				return CatalogCollectionIndexMutationPayload{}, ErrCorrupt
			}
			nLen := uint64(binary.LittleEndian.Uint32(payload[off : off+4]))
			off += 4
			if nLen == 0 || off+nLen > uint64(len(payload)) {
				return CatalogCollectionIndexMutationPayload{}, ErrCorrupt
			}
			name := string(payload[off : off+nLen])
			off += nLen
			if len(bytes.TrimSpace([]byte(name))) == 0 {
				return CatalogCollectionIndexMutationPayload{}, ErrCorrupt
			}
			if i > 0 && names[i-1] >= name {
				return CatalogCollectionIndexMutationPayload{}, ErrCorrupt
			}
			names = append(names, name)
		}
	}
	if off != uint64(len(payload)) {
		return CatalogCollectionIndexMutationPayload{}, ErrCorrupt
	}
	switch op {
	case CatalogCollectionIndexMutationCreate:
		if indexJSONLen == 0 || nameCount != 0 {
			return CatalogCollectionIndexMutationPayload{}, ErrCorrupt
		}
	case CatalogCollectionIndexMutationDrop:
		if indexJSONLen != 0 || nameCount == 0 {
			return CatalogCollectionIndexMutationPayload{}, ErrCorrupt
		}
	case CatalogCollectionIndexMutationDropAll:
		if indexJSONLen != 0 || nameCount != 0 {
			return CatalogCollectionIndexMutationPayload{}, ErrCorrupt
		}
	default:
		return CatalogCollectionIndexMutationPayload{}, ErrCorrupt
	}
	return CatalogCollectionIndexMutationPayload{
		Op:         op,
		Collection: collection,
		IndexJSON:  indexJSON,
		Names:      names,
	}, nil
}
