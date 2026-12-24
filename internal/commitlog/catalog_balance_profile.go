package commitlog

import (
	"bytes"
	"encoding/binary"
)

const (
	catalogCollectionBalanceProfilePayloadVersion    = uint16(1)
	catalogCollectionBalanceProfilePayloadHeaderSize = 2 + 1 + 4
	catalogCollectionBalanceProfileMax               = uint8(7) // matches compresspolicy.BalanceOff
)

// CatalogCollectionBalanceProfilePayload is the deterministic payload for
// CommandKindCatalogCollectionBalanceProfile
// (PayloadFormatCatalogCollectionBalanceProfileV1).
type CatalogCollectionBalanceProfilePayload struct {
	Collection     string
	BalanceProfile uint8
}

// EncodeCatalogCollectionBalanceProfilePayload encodes a deterministic
// PayloadFormatCatalogCollectionBalanceProfileV1 command-WAL payload.
func EncodeCatalogCollectionBalanceProfilePayload(p CatalogCollectionBalanceProfilePayload) ([]byte, error) {
	if len(bytes.TrimSpace([]byte(p.Collection))) == 0 || p.BalanceProfile > catalogCollectionBalanceProfileMax {
		return nil, ErrCorrupt
	}
	n := uint64(catalogCollectionBalanceProfilePayloadHeaderSize) + uint64(len(p.Collection))
	if n > uint64(^uint32(0)) || n > uint64(int(^uint(0)>>1)) {
		return nil, ErrRecordTooLarge
	}
	b := make([]byte, int(n))
	binary.LittleEndian.PutUint16(b, catalogCollectionBalanceProfilePayloadVersion)
	b[2] = p.BalanceProfile
	binary.LittleEndian.PutUint32(b[3:], uint32(len(p.Collection)))
	copy(b[catalogCollectionBalanceProfilePayloadHeaderSize:], p.Collection)
	return b, nil
}

// DecodeCatalogCollectionBalanceProfilePayload decodes and validates a
// PayloadFormatCatalogCollectionBalanceProfileV1 command-WAL payload.
func DecodeCatalogCollectionBalanceProfilePayload(b []byte) (CatalogCollectionBalanceProfilePayload, error) {
	if len(b) < catalogCollectionBalanceProfilePayloadHeaderSize ||
		binary.LittleEndian.Uint16(b) != catalogCollectionBalanceProfilePayloadVersion ||
		b[2] > catalogCollectionBalanceProfileMax {
		return CatalogCollectionBalanceProfilePayload{}, ErrCorrupt
	}
	nameLen := uint64(binary.LittleEndian.Uint32(b[3:]))
	if nameLen == 0 || uint64(catalogCollectionBalanceProfilePayloadHeaderSize)+nameLen != uint64(len(b)) {
		return CatalogCollectionBalanceProfilePayload{}, ErrCorrupt
	}
	name := string(b[catalogCollectionBalanceProfilePayloadHeaderSize:])
	if len(bytes.TrimSpace([]byte(name))) == 0 {
		return CatalogCollectionBalanceProfilePayload{}, ErrCorrupt
	}
	return CatalogCollectionBalanceProfilePayload{
		Collection:     name,
		BalanceProfile: b[2],
	}, nil
}
