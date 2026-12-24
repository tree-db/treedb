package commitlog

import (
	"bytes"
	"encoding/binary"
)

const (
	catalogCollectionColumnSidecarsPayloadVersion    = uint16(1)
	catalogCollectionColumnSidecarsPayloadHeaderSize = 2 + 4 + 4
)

// CatalogCollectionColumnSidecarsPayload is the deterministic payload for
// CommandKindCatalogCollectionColumnSidecars
// (PayloadFormatCatalogCollectionColumnSidecarsV1).
type CatalogCollectionColumnSidecarsPayload struct {
	Collection  string
	ColumnsJSON []byte
}

// EncodeCatalogCollectionColumnSidecarsPayload encodes a deterministic
// PayloadFormatCatalogCollectionColumnSidecarsV1 command-WAL payload.
func EncodeCatalogCollectionColumnSidecarsPayload(p CatalogCollectionColumnSidecarsPayload) ([]byte, error) {
	if len(bytes.TrimSpace([]byte(p.Collection))) == 0 || len(p.ColumnsJSON) == 0 {
		return nil, ErrCorrupt
	}
	n := uint64(catalogCollectionColumnSidecarsPayloadHeaderSize) + uint64(len(p.Collection)) + uint64(len(p.ColumnsJSON))
	if n > uint64(^uint32(0)) || n > uint64(int(^uint(0)>>1)) {
		return nil, ErrRecordTooLarge
	}
	b := make([]byte, int(n))
	binary.LittleEndian.PutUint16(b, catalogCollectionColumnSidecarsPayloadVersion)
	binary.LittleEndian.PutUint32(b[2:], uint32(len(p.Collection)))
	binary.LittleEndian.PutUint32(b[6:], uint32(len(p.ColumnsJSON)))
	off := catalogCollectionColumnSidecarsPayloadHeaderSize
	copy(b[off:], p.Collection)
	off += len(p.Collection)
	copy(b[off:], p.ColumnsJSON)
	return b, nil
}

// DecodeCatalogCollectionColumnSidecarsPayload decodes and validates a
// PayloadFormatCatalogCollectionColumnSidecarsV1 command-WAL payload.
func DecodeCatalogCollectionColumnSidecarsPayload(b []byte) (CatalogCollectionColumnSidecarsPayload, error) {
	if len(b) < catalogCollectionColumnSidecarsPayloadHeaderSize ||
		binary.LittleEndian.Uint16(b) != catalogCollectionColumnSidecarsPayloadVersion {
		return CatalogCollectionColumnSidecarsPayload{}, ErrCorrupt
	}
	nameLen := uint64(binary.LittleEndian.Uint32(b[2:]))
	colsLen := uint64(binary.LittleEndian.Uint32(b[6:]))
	if nameLen == 0 || colsLen == 0 || uint64(catalogCollectionColumnSidecarsPayloadHeaderSize)+nameLen+colsLen != uint64(len(b)) {
		return CatalogCollectionColumnSidecarsPayload{}, ErrCorrupt
	}
	off := catalogCollectionColumnSidecarsPayloadHeaderSize
	name := string(b[off : off+int(nameLen)])
	if len(bytes.TrimSpace([]byte(name))) == 0 {
		return CatalogCollectionColumnSidecarsPayload{}, ErrCorrupt
	}
	off += int(nameLen)
	colsJSON := bytes.Clone(b[off : off+int(colsLen)])
	return CatalogCollectionColumnSidecarsPayload{
		Collection:  name,
		ColumnsJSON: colsJSON,
	}, nil
}
