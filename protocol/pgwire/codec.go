package pgwire

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"treedb.dev/collections"
	"treedb.dev/query"
	tdbsql "treedb.dev/sql"
)

const (
	// DefaultMaxFrameBytes is the default maximum incoming PG wire frame length (64 MiB).
	DefaultMaxFrameBytes = 64 << 20

	// ProtocolVersion30 is PostgreSQL Wire Protocol v3.0 (3 << 16).
	ProtocolVersion30 uint32 = 196608
	// SSLRequestCode is the PostgreSQL SSLRequest startup code.
	SSLRequestCode uint32 = 80877103
	// CancelRequestCode is the PostgreSQL CancelRequest startup code.
	CancelRequestCode uint32 = 80877102
	// GSSENCRequestCode is the PostgreSQL GSSAPI encryption request code.
	GSSENCRequestCode uint32 = 80877104
)

// PostgreSQL type OID constants.
const (
	OIDBool             uint32 = 16
	OIDBytea            uint32 = 17
	OIDName             uint32 = 19
	OIDInt8             uint32 = 20
	OIDInt2             uint32 = 21
	OIDInt4             uint32 = 23
	OIDText             uint32 = 25
	OIDOID              uint32 = 26
	OIDJSON             uint32 = 114
	OIDJSONArray        uint32 = 199
	OIDFloat4           uint32 = 700
	OIDFloat8           uint32 = 701
	OIDBoolArray        uint32 = 1000
	OIDByteaArray       uint32 = 1001
	OIDNameArray        uint32 = 1003
	OIDInt2Array        uint32 = 1005
	OIDInt4Array        uint32 = 1007
	OIDTextArray        uint32 = 1009
	OIDVoid             uint32 = 2278
	OIDBPCharArray      uint32 = 1014
	OIDVarcharArray     uint32 = 1015
	OIDInt8Array        uint32 = 1016
	OIDFloat4Array      uint32 = 1021
	OIDFloat8Array      uint32 = 1022
	OIDArrayOID         uint32 = 1028
	OIDVarchar          uint32 = 1043
	OIDDate             uint32 = 1082
	OIDTimestamp        uint32 = 1114
	OIDTimestampArray   uint32 = 1115
	OIDDateArray        uint32 = 1182
	OIDTimestamptz      uint32 = 1184
	OIDTimestamptzArray uint32 = 1185
	OIDNumericArray     uint32 = 1231
	OIDUUID             uint32 = 2950
	OIDUUIDArray        uint32 = 2951
	OIDJSONB            uint32 = 3802
	OIDJSONBArray       uint32 = 3807
)

// PostgreSQL wire format codes.
const (
	FormatText   int16 = 0
	FormatBinary int16 = 1
)

// PostgreSQL SQLSTATE error codes.
const (
	SQLStateSyntaxError            = "42601"
	SQLStateFeatureNotSupported    = "0A000"
	SQLStateSerializationFailure   = "40001"
	SQLStateUniqueViolation        = "23505"
	SQLStateReadOnlySQLTransaction = "25006"
	SQLStateNoActiveSQLTransaction = "25P01"
	SQLStateInFailedTxn            = "25P02"
	SQLStateInvalidSavepointSpec   = "3B001"
	SQLStateUndefinedTable         = "42P01"
	SQLStateDuplicateTable         = "42P07"
	SQLStateUndefinedObject        = "42704"
	SQLStateInvalidColumnReference = "42P10"
	SQLStateCardinalityViolation   = "21000"
	SQLStateNotNullViolation       = "23502"
	SQLStateForeignKeyViolation    = "23503"
	SQLStateCheckViolation         = "23514"
	SQLStateInvalidParameter       = "22023"
	SQLStateInvalidTextRepr        = "22P02"
	SQLStateProgramLimitExceeded   = "54000"
	SQLStateLockNotAvailable       = "55P03"
	SQLStateQueryCanceled          = "57014"
	SQLStateProtocolViolation      = "08P01"
	SQLStateInternalError          = "XX000"
)

// Frontend message type bytes.
const (
	msgQuery     byte = 'Q'
	msgParse     byte = 'P'
	msgBind      byte = 'B'
	msgDescribe  byte = 'D'
	msgExecute   byte = 'E'
	msgClose     byte = 'C'
	msgSync      byte = 'S'
	msgFlush     byte = 'H'
	msgTerminate byte = 'X'
	msgCopyData  byte = 'd'
	msgCopyDone  byte = 'c'
	msgCopyFail  byte = 'f'
)

// Backend message type bytes.
const (
	respAuth             byte = 'R'
	respParamStatus      byte = 'S'
	respBackendKeyData   byte = 'K'
	respReadyForQuery    byte = 'Z'
	respRowDescription   byte = 'T'
	respDataRow          byte = 'D'
	respCommandComplete  byte = 'C'
	respEmptyQuery       byte = 'I'
	respError            byte = 'E'
	respParseComplete    byte = '1'
	respBindComplete     byte = '2'
	respCloseComplete    byte = '3'
	respNoData           byte = 'n'
	respParamDescription byte = 't'
	respPortalSuspended  byte = 's'
	respCopyInResponse   byte = 'G'
)

// PGError represents a PostgreSQL wire protocol error with a 5-char SQLSTATE code.
type PGError struct {
	Code    string
	Message string
}

func (e *PGError) Error() string {
	if e == nil {
		return ""
	}
	return fmt.Sprintf("ERROR: %s (SQLSTATE %s)", e.Message, e.Code)
}

// ErrFrameTooLarge is returned when an incoming PG wire frame exceeds MaxFrameBytes.
var ErrFrameTooLarge = &PGError{
	Code:    SQLStateProtocolViolation,
	Message: "wire frame length exceeds maximum allowed size",
}

// ErrInFailedTxn is returned for commands issued while a transaction is in the failed ('E') state.
var ErrInFailedTxn = &PGError{
	Code:    SQLStateInFailedTxn,
	Message: "current transaction is aborted, commands ignored until end of transaction block",
}

// MapError maps a Go/TreeDB error into a PostgreSQL PGError with the appropriate SQLSTATE.
func MapError(err error) *PGError {
	if err == nil {
		return nil
	}
	var pgErr *PGError
	if errors.As(err, &pgErr) {
		return pgErr
	}
	var postCompactErr *tdbsql.CopyPostCompactError
	if errors.As(err, &postCompactErr) {
		code := postCompactErr.SQLState()
		if errors.Is(err, collections.ErrCommitAmbiguous) {
			code = SQLStateInternalError
		}
		return &PGError{Code: code, Message: err.Error()}
	}
	if errors.Is(err, collections.ErrRLSMissingPrincipal) || errors.Is(err, collections.ErrRLSDenied) {
		return &PGError{Code: SQLStateInsufficientPrivilege, Message: err.Error()}
	}
	var stateErr *tdbsql.SQLStateError
	if errors.As(err, &stateErr) {
		return &PGError{Code: stateErr.Code, Message: stateErr.Message}
	}
	var stater interface{ SQLState() string }
	if errors.As(err, &stater) {
		return &PGError{Code: stater.SQLState(), Message: err.Error()}
	}
	if errors.Is(err, context.Canceled) {
		return &PGError{Code: SQLStateQueryCanceled, Message: "canceling statement due to user request"}
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return &PGError{Code: SQLStateQueryCanceled, Message: "canceling statement due to statement timeout"}
	}
	if errors.Is(err, tdbsql.ErrSyntax) {
		return &PGError{Code: SQLStateSyntaxError, Message: err.Error()}
	}
	if errors.Is(err, tdbsql.ErrReadOnlyTransaction) {
		return &PGError{Code: SQLStateReadOnlySQLTransaction, Message: err.Error()}
	}
	if errors.Is(err, tdbsql.ErrNoActiveTransaction) {
		return &PGError{Code: SQLStateNoActiveSQLTransaction, Message: err.Error()}
	}
	if errors.Is(err, tdbsql.ErrActiveSQLTransaction) {
		return &PGError{Code: SQLStateActiveSQLTransaction, Message: err.Error()}
	}
	if errors.Is(err, collections.ErrSavepointNotFound) || errors.Is(err, tdbsql.ErrSavepointNotFound) {
		return &PGError{Code: SQLStateInvalidSavepointSpec, Message: err.Error()}
	}
	if errors.Is(err, tdbsql.ErrInvalidOnConflictTarget) {
		return &PGError{Code: SQLStateInvalidColumnReference, Message: err.Error()}
	}
	if errors.Is(err, tdbsql.ErrOnConflictSecondUpdate) {
		return &PGError{Code: SQLStateCardinalityViolation, Message: err.Error()}
	}
	if errors.Is(err, tdbsql.ErrCheckViolation) {
		return &PGError{Code: SQLStateCheckViolation, Message: err.Error()}
	}
	if errors.Is(err, tdbsql.ErrForeignKeyViolation) {
		return &PGError{Code: SQLStateForeignKeyViolation, Message: err.Error()}
	}
	if errors.Is(err, tdbsql.ErrUnsupportedSQL) ||
		errors.Is(err, tdbsql.ErrTransactionsUnsupported) ||
		errors.Is(err, collections.ErrTxnUnsupportedSchema) {
		return &PGError{Code: SQLStateFeatureNotSupported, Message: err.Error()}
	}
	if errors.Is(err, collections.ErrCommitAmbiguous) {
		return &PGError{Code: SQLStateInternalError, Message: fmt.Sprintf("commit outcome ambiguous: %v", err)}
	}
	if errors.Is(err, collections.ErrLockNotAvailable) {
		return &PGError{Code: SQLStateLockNotAvailable, Message: err.Error()}
	}
	if errors.Is(err, collections.ErrTxnConflict) {
		return &PGError{Code: SQLStateSerializationFailure, Message: err.Error()}
	}
	if errors.Is(err, collections.ErrCollectionNotFound) {
		return &PGError{Code: SQLStateUndefinedTable, Message: err.Error()}
	}
	if errors.Is(err, collections.ErrDocumentExists) ||
		errors.Is(err, collections.ErrDuplicateDocumentID) ||
		errors.Is(err, collections.ErrUniqueIndexConflict) {
		return &PGError{Code: SQLStateUniqueViolation, Message: err.Error()}
	}

	msg := err.Error()
	lower := strings.ToLower(msg)
	if strings.Contains(lower, "txn conflict") ||
		strings.Contains(lower, "transaction conflict") ||
		strings.Contains(lower, "serialization") ||
		strings.Contains(lower, "write conflict") {
		return &PGError{Code: SQLStateSerializationFailure, Message: msg}
	}
	if strings.Contains(lower, "not null") || strings.Contains(lower, "cannot be null") {
		return &PGError{Code: SQLStateNotNullViolation, Message: msg}
	}
	if strings.Contains(lower, "duplicate index") {
		return &PGError{Code: SQLStateDuplicateTable, Message: msg}
	}
	if strings.Contains(lower, "duplicate") || strings.Contains(lower, "already exists") || strings.Contains(lower, "unique") {
		return &PGError{Code: SQLStateUniqueViolation, Message: msg}
	}
	if strings.Contains(lower, "not found") && (strings.Contains(lower, "collection") || strings.Contains(lower, "table")) {
		return &PGError{Code: SQLStateUndefinedTable, Message: msg}
	}
	return &PGError{Code: SQLStateInternalError, Message: msg}
}

type colDesc struct {
	Name     string
	OID      uint32
	Format   int16
	populate bool // follows SQL memTable.populateCols through derived projections
}

func oidTypeSize(oid uint32) int16 {
	switch oid {
	case OIDBool:
		return 1
	case OIDInt2:
		return 2
	case OIDInt4, OIDOID, OIDFloat4, OIDVoid, OIDDate:
		return 4
	case OIDInt8, OIDFloat8, OIDTimestamp, OIDTimestamptz:
		return 8
	case OIDUUID:
		return 16
	default:
		return -1
	}
}

func rowColTypeToOID(t collections.RowColumnType) uint32 {
	switch t {
	case collections.RowColInt64:
		return OIDInt8
	case collections.RowColUint64:
		// PostgreSQL bigint (OIDInt8) is signed 64-bit and cannot represent
		// uint64 values above math.MaxInt64. Advertise OIDText so the full
		// uint64 range encodes losslessly as ASCII decimal in text and binary.
		return OIDText
	case collections.RowColFloat64:
		return OIDFloat8
	case collections.RowColBool:
		return OIDBool
	case collections.RowColString:
		return OIDText
	case collections.RowColBytes:
		return OIDBytea
	case collections.RowColJSON:
		return OIDJSON
	default:
		return OIDText
	}
}

func arrayElementTypeToOID(elemType string) uint32 {
	switch strings.ToUpper(strings.TrimSpace(elemType)) {
	case "INT2":
		return OIDInt2Array
	case "INT4":
		return OIDInt4Array
	case "INT8":
		return OIDInt8Array
	case "OID":
		return OIDArrayOID
	case "FLOAT4":
		return OIDFloat4Array
	case "FLOAT8":
		return OIDFloat8Array
	case "NUMERIC":
		return OIDNumericArray
	case "BOOL":
		return OIDBoolArray
	case "BYTEA":
		return OIDByteaArray
	case "NAME":
		return OIDNameArray
	case "JSON":
		return OIDJSONArray
	case "JSONB":
		return OIDJSONBArray
	case "UUID":
		return OIDUUIDArray
	default:
		return OIDTextArray
	}
}

func scalarOIDToArrayOID(oid uint32) uint32 {
	switch oid {
	case OIDBool:
		return OIDBoolArray
	case OIDBytea:
		return OIDByteaArray
	case OIDName:
		return OIDNameArray
	case OIDInt2:
		return OIDInt2Array
	case OIDInt4:
		return OIDInt4Array
	case OIDText:
		return OIDTextArray
	case OIDVarchar:
		return OIDVarcharArray
	case OIDDate:
		return OIDDateArray
	case OIDTimestamp:
		return OIDTimestampArray
	case OIDTimestamptz:
		return OIDTimestamptzArray
	case OIDInt8:
		return OIDInt8Array
	case OIDFloat4:
		return OIDFloat4Array
	case OIDFloat8:
		return OIDFloat8Array
	case OIDOID:
		return OIDArrayOID
	case OIDJSON:
		return OIDJSONArray
	case OIDJSONB:
		return OIDJSONBArray
	case OIDUUID:
		return OIDUUIDArray
	default:
		return 0
	}
}

func arrayOIDToElemOID(arrayOID uint32) uint32 {
	switch arrayOID {
	case OIDBoolArray:
		return OIDBool
	case OIDByteaArray:
		return OIDBytea
	case OIDNameArray:
		return OIDName
	case OIDInt2Array:
		return OIDInt2
	case OIDInt4Array:
		return OIDInt4
	case OIDTextArray:
		return OIDText
	case OIDBPCharArray:
		return 1042
	case OIDVarcharArray:
		return OIDVarchar
	case OIDDateArray:
		return OIDDate
	case OIDTimestampArray:
		return OIDTimestamp
	case OIDTimestamptzArray:
		return OIDTimestamptz
	case OIDInt8Array:
		return OIDInt8
	case OIDFloat4Array:
		return OIDFloat4
	case OIDFloat8Array:
		return OIDFloat8
	case OIDNumericArray:
		return 1700
	case OIDArrayOID:
		return OIDOID
	case OIDJSONArray:
		return OIDJSON
	case OIDJSONBArray:
		return OIDJSONB
	case OIDUUIDArray:
		return OIDUUID
	default:
		return 0
	}
}

func isPGArrayOID(oid uint32) bool {
	return arrayOIDToElemOID(oid) != 0
}

func decodePGArrayBinaryToText(data []byte, arrayOID uint32) ([]byte, error) {
	if len(data) < 12 {
		return nil, &PGError{Code: SQLStateInvalidParameter, Message: fmt.Sprintf("invalid binary array header length %d", len(data))}
	}
	ndim := int(int32(binary.BigEndian.Uint32(data[0:4])))
	// data[4:8] is hasNull flag; we check per-element length == -1 directly.
	elemOID := binary.BigEndian.Uint32(data[8:12])
	if ndim < 0 || ndim > pgMaxArrayDimensions {
		return nil, &PGError{Code: "2202E", Message: fmt.Sprintf("invalid binary array dimensions %d", ndim)}
	}
	if ndim == 0 {
		if len(data) != 12 {
			return nil, &PGError{Code: SQLStateInvalidParameter, Message: fmt.Sprintf("unexpected trailing bytes in empty binary array: %d", len(data)-12)}
		}
		return []byte("{}"), nil
	}
	off := 12
	if off+ndim*8 > len(data) {
		return nil, &PGError{Code: SQLStateInvalidParameter, Message: "truncated binary array dimension headers"}
	}
	dims := make([]int, ndim)
	for i := 0; i < ndim; i++ {
		d := int(int32(binary.BigEndian.Uint32(data[off : off+4])))
		if d < 0 {
			return nil, &PGError{Code: SQLStateInvalidParameter, Message: fmt.Sprintf("invalid binary array dimension length %d", d)}
		}
		dims[i] = d
		off += 8 // skip lower bound
	}
	if pgArrayHasZeroDim(dims) {
		return []byte("{}"), nil
	}
	// Format elements using exact element OID from header (falling back to arrayOID if 0).
	if elemOID == 0 {
		elemOID = arrayOIDToElemOID(arrayOID)
	}
	var out []byte
	var writeDim func(depth int) error
	writeDim = func(depth int) error {
		out = append(out, '{')
		n := dims[depth]
		for i := 0; i < n; i++ {
			if i > 0 {
				out = append(out, ',')
			}
			if depth+1 < len(dims) {
				if err := writeDim(depth + 1); err != nil {
					return err
				}
				continue
			}
			if off+4 > len(data) {
				return &PGError{Code: SQLStateInvalidParameter, Message: "truncated binary array element length"}
			}
			eLen := int(int32(binary.BigEndian.Uint32(data[off : off+4])))
			off += 4
			if eLen == -1 {
				out = append(out, "NULL"...)
				continue
			}
			if eLen < 0 || off+eLen > len(data) {
				return &PGError{Code: SQLStateInvalidParameter, Message: "truncated binary array element payload"}
			}
			raw := data[off : off+eLen]
			off += eLen
			switch elemOID {
			case OIDBool:
				if len(raw) != 1 {
					return &PGError{Code: SQLStateInvalidParameter, Message: fmt.Sprintf("invalid binary bool array element length %d", len(raw))}
				}
				if raw[0] != 0 {
					out = append(out, "true"...)
				} else {
					out = append(out, "false"...)
				}
			case OIDInt2:
				if len(raw) != 2 {
					return &PGError{Code: SQLStateInvalidParameter, Message: fmt.Sprintf("invalid binary int2 array element length %d", len(raw))}
				}
				out = strconv.AppendInt(out, int64(int16(binary.BigEndian.Uint16(raw))), 10)
			case OIDInt4:
				if len(raw) != 4 {
					return &PGError{Code: SQLStateInvalidParameter, Message: fmt.Sprintf("invalid binary int4 array element length %d", len(raw))}
				}
				out = strconv.AppendInt(out, int64(int32(binary.BigEndian.Uint32(raw))), 10)
			case OIDOID:
				if len(raw) != 4 {
					return &PGError{Code: SQLStateInvalidParameter, Message: fmt.Sprintf("invalid binary oid array element length %d", len(raw))}
				}
				out = strconv.AppendUint(out, uint64(binary.BigEndian.Uint32(raw)), 10)
			case OIDInt8:
				if len(raw) != 8 {
					return &PGError{Code: SQLStateInvalidParameter, Message: fmt.Sprintf("invalid binary int8 array element length %d", len(raw))}
				}
				out = strconv.AppendInt(out, int64(binary.BigEndian.Uint64(raw)), 10)
			case OIDFloat4:
				if len(raw) != 4 {
					return &PGError{Code: SQLStateInvalidParameter, Message: fmt.Sprintf("invalid binary float4 array element length %d", len(raw))}
				}
				out = strconv.AppendFloat(out, float64(math.Float32frombits(binary.BigEndian.Uint32(raw))), 'g', -1, 32)
			case OIDFloat8:
				if len(raw) != 8 {
					return &PGError{Code: SQLStateInvalidParameter, Message: fmt.Sprintf("invalid binary float8 array element length %d", len(raw))}
				}
				out = strconv.AppendFloat(out, math.Float64frombits(binary.BigEndian.Uint64(raw)), 'g', -1, 64)
			case OIDBytea:
				hexStr := `\x` + hex.EncodeToString(raw)
				out = appendPGTextArrayElem(out, hexStr)
			case OIDJSONB:
				if len(raw) > 0 && raw[0] == 1 {
					raw = raw[1:]
				}
				out = appendPGTextArrayElem(out, string(raw))
			case OIDUUID:
				if len(raw) != 16 {
					return &PGError{Code: SQLStateInvalidParameter, Message: fmt.Sprintf("invalid binary uuid array element length %d", len(raw))}
				}
				var buf [36]byte
				hex.Encode(buf[0:8], raw[0:4])
				buf[8] = '-'
				hex.Encode(buf[9:13], raw[4:6])
				buf[13] = '-'
				hex.Encode(buf[14:18], raw[6:8])
				buf[18] = '-'
				hex.Encode(buf[19:23], raw[8:10])
				buf[23] = '-'
				hex.Encode(buf[24:36], raw[10:16])
				out = append(out, buf[:]...)
			case OIDDate:
				s, err := decodePGDateBinary(raw)
				if err != nil {
					return err
				}
				out = append(out, s...)
			case OIDTimestamp, OIDTimestamptz:
				s, err := decodePGTimestampBinary(raw, elemOID)
				if err != nil {
					return err
				}
				out = appendPGTextArrayElem(out, s)
			case OIDText, OIDVarchar, OIDName, OIDJSON, 1042:
				out = appendPGTextArrayElem(out, string(raw))
			default:
				return &PGError{Code: SQLStateFeatureNotSupported, Message: fmt.Sprintf("unsupported binary array element OID %d", elemOID)}
			}
		}
		out = append(out, '}')
		return nil
	}
	if err := writeDim(0); err != nil {
		return nil, err
	}
	if off != len(data) {
		return nil, &PGError{Code: SQLStateInvalidParameter, Message: fmt.Sprintf("unexpected trailing bytes in binary array: %d", len(data)-off)}
	}
	return out, nil
}

func declaredTemporalOID(declared string) (uint32, bool) {
	s := strings.ToUpper(strings.TrimSpace(declared))
	if idx := strings.IndexByte(s, '('); idx >= 0 {
		prefix := strings.TrimSpace(s[:idx])
		if end := strings.IndexByte(s[idx+1:], ')'); end >= 0 {
			suffix := strings.TrimSpace(s[idx+1+end+1:])
			if suffix != "" {
				s = prefix + " " + suffix
			} else {
				s = prefix
			}
		} else {
			s = prefix
		}
	}
	switch s {
	case "DATE":
		return OIDDate, true
	case "TIMESTAMP", "TIMESTAMP WITHOUT TIME ZONE":
		return OIDTimestamp, true
	case "TIMESTAMPTZ", "TIMESTAMP WITH TIME ZONE":
		return OIDTimestamptz, true
	default:
		return 0, false
	}
}

func rowColDefToOID(sc collections.RowColumnDef) uint32 {
	if sc.ArrayElementType != "" {
		if t := tdbsql.TypeFromRowColumn(sc); t.Kind == tdbsql.SQLTypeArray {
			if oid := sqlTypeToWireOID(t); oid != 0 {
				return oid
			}
		}
		return arrayElementTypeToOID(sc.ArrayElementType)
	}
	if sc.Type == collections.RowColJSON {
		return sqlTypeToWireOID(tdbsql.TypeFromRowColumn(sc))
	}
	if sc.Type == collections.RowColString && sc.DeclaredType != "" {
		if strings.EqualFold(strings.TrimSpace(sc.DeclaredType), "UUID") {
			return OIDUUID
		}
		if oid, ok := declaredTemporalOID(sc.DeclaredType); ok {
			return oid
		}
	}
	return rowColTypeToOID(sc.Type)
}

func rowColDefToParamOID(sc collections.RowColumnDef) uint32 {
	if sc.ArrayElementType != "" {
		if t := tdbsql.TypeFromRowColumn(sc); t.Kind == tdbsql.SQLTypeArray {
			if oid := sqlTypeToParamOID(t); oid != 0 {
				return oid
			}
		}
		return OIDText
	}
	if sc.Type == collections.RowColJSON {
		return sqlTypeToParamOID(tdbsql.TypeFromRowColumn(sc))
	}
	if sc.Type == collections.RowColString && sc.DeclaredType != "" {
		if strings.EqualFold(strings.TrimSpace(sc.DeclaredType), "UUID") {
			return OIDUUID
		}
		if oid, ok := declaredTemporalOID(sc.DeclaredType); ok {
			return oid
		}
	}
	return rowColTypeToParamOID(sc.Type)
}

func rowColTypeToParamOID(t collections.RowColumnType) uint32 {
	if t == collections.RowColUint64 {
		// Decode untyped text parameters against uint64 columns as numeric
		// int64 (OIDInt8) rather than OIDText so predicates like `u = $1`
		// compare numerically instead of as strings.
		return OIDInt8
	}
	return rowColTypeToOID(t)
}

func valueToOID(v any) uint32 {
	switch v.(type) {
	case int64, int, int32, uint32:
		return OIDInt8
	case float64, float32:
		return OIDFloat8
	case bool:
		return OIDBool
	case []byte:
		return OIDBytea
	case string:
		return OIDText
	default:
		return OIDText
	}
}

func queryValueToOID(v query.Value) uint32 {
	switch v.Kind {
	case query.KindInt64:
		return OIDInt8
	case query.KindUint64:
		if v.U64 <= math.MaxInt64 {
			return OIDInt8
		}
		return OIDText
	case query.KindFloat64:
		return OIDFloat8
	case query.KindBool:
		return OIDBool
	case query.KindBytes:
		return OIDBytea
	case query.KindString:
		return OIDText
	default:
		return OIDText
	}
}

const (
	wireBufSize       = 32 * 1024
	maxRetainedBufCap = 1 << 20 // 1 MiB
)

type wireConn struct {
	r             *bufio.Reader
	w             *bufio.Writer
	maxFrameBytes int

	readBuf  []byte
	writeBuf []byte
	hdr      [5]byte
}

func newWireConn(rw io.ReadWriter, maxFrameBytes int) *wireConn {
	if maxFrameBytes <= 0 {
		maxFrameBytes = DefaultMaxFrameBytes
	}
	return &wireConn{
		r:             bufio.NewReaderSize(rw, wireBufSize),
		w:             bufio.NewWriterSize(rw, wireBufSize),
		maxFrameBytes: maxFrameBytes,
		readBuf:       make([]byte, 0, 4096),
		writeBuf:      make([]byte, 0, 4096),
	}
}

func (wc *wireConn) ensureReadBuf(n int) []byte {
	if cap(wc.readBuf) < n {
		wc.readBuf = make([]byte, n)
	}
	return wc.readBuf[:n]
}

func (wc *wireConn) shrinkReadBufIfHuge() {
	if cap(wc.readBuf) > maxRetainedBufCap {
		wc.readBuf = make([]byte, 0, 4096)
	}
}

// nextMsgIsSync reports whether the next already-buffered client message is a
// PostgreSQL Sync ('S', length 4) without blocking on the underlying socket.
// When true during an extended-protocol Execute outside an explicit or already-
// open implicit transaction, the Execute is a single-statement autocommit DML
// and can bypass implicit MVCC transaction wrapping to hit the collection's
// native group-commit write path directly.
func (wc *wireConn) nextMsgIsSync() bool {
	if wc == nil || wc.r == nil || wc.r.Buffered() < 5 {
		return false
	}
	peek, err := wc.r.Peek(5)
	if err != nil || len(peek) < 5 {
		return false
	}
	return peek[0] == 'S' && peek[1] == 0 && peek[2] == 0 && peek[3] == 0 && peek[4] == 4
}

type startupPacket struct {
	code   uint32
	params map[string]string
	pid    int32
	secret int32
}

func (wc *wireConn) readStartupPacket() (startupPacket, error) {
	if _, err := io.ReadFull(wc.r, wc.hdr[:4]); err != nil {
		return startupPacket{}, err
	}
	length := int(int32(binary.BigEndian.Uint32(wc.hdr[:4])))
	if length < 8 {
		return startupPacket{}, &PGError{Code: SQLStateProtocolViolation, Message: fmt.Sprintf("invalid startup packet length %d", length)}
	}
	if length > wc.maxFrameBytes {
		return startupPacket{}, ErrFrameTooLarge
	}
	payloadLen := length - 4
	buf := wc.ensureReadBuf(payloadLen)
	if _, err := io.ReadFull(wc.r, buf); err != nil {
		return startupPacket{}, err
	}
	code := binary.BigEndian.Uint32(buf[:4])
	pkt := startupPacket{code: code}
	switch code {
	case SSLRequestCode, GSSENCRequestCode:
		return pkt, nil
	case CancelRequestCode:
		if length != 16 {
			return startupPacket{}, &PGError{Code: SQLStateProtocolViolation, Message: "invalid cancel request length"}
		}
		pkt.pid = int32(binary.BigEndian.Uint32(buf[4:8]))
		pkt.secret = int32(binary.BigEndian.Uint32(buf[8:12]))
		return pkt, nil
	case ProtocolVersion30:
		params := make(map[string]string, 4)
		rest := buf[4:]
		for len(rest) > 0 {
			if rest[0] == 0 {
				break
			}
			kEnd := indexByte(rest, 0)
			if kEnd < 0 {
				return startupPacket{}, &PGError{Code: SQLStateProtocolViolation, Message: "unterminated startup parameter key"}
			}
			k := string(rest[:kEnd])
			rest = rest[kEnd+1:]
			vEnd := indexByte(rest, 0)
			if vEnd < 0 {
				return startupPacket{}, &PGError{Code: SQLStateProtocolViolation, Message: "unterminated startup parameter value"}
			}
			v := string(rest[:vEnd])
			rest = rest[vEnd+1:]
			params[k] = v
		}
		pkt.params = params
		return pkt, nil
	default:
		return startupPacket{}, &PGError{Code: SQLStateProtocolViolation, Message: fmt.Sprintf("unsupported protocol version %d", code)}
	}
}

// readMessage reads one PG v3 frontend message into wc.readBuf.
// The returned payload slice is valid only until the next readMessage call.
func (wc *wireConn) readMessage() (byte, []byte, error) {
	wc.shrinkReadBufIfHuge()
	if wc.w != nil && wc.w.Buffered() > 0 && wc.r.Buffered() < 5 {
		if err := wc.flush(); err != nil {
			return 0, nil, err
		}
	}
	if _, err := io.ReadFull(wc.r, wc.hdr[:5]); err != nil {
		return 0, nil, err
	}
	msgType := wc.hdr[0]
	length := int(int32(binary.BigEndian.Uint32(wc.hdr[1:5])))
	if length < 4 {
		return 0, nil, &PGError{Code: SQLStateProtocolViolation, Message: fmt.Sprintf("invalid message length %d for type %q", length, msgType)}
	}
	if length > wc.maxFrameBytes {
		return 0, nil, ErrFrameTooLarge
	}
	payloadLen := length - 4
	if payloadLen == 0 {
		return msgType, nil, nil
	}
	if wc.w != nil && wc.w.Buffered() > 0 && wc.r.Buffered() < payloadLen {
		if err := wc.flush(); err != nil {
			return 0, nil, err
		}
	}
	buf := wc.ensureReadBuf(payloadLen)
	if _, err := io.ReadFull(wc.r, buf); err != nil {
		return 0, nil, err
	}
	return msgType, buf, nil
}

func (wc *wireConn) flush() error {
	return wc.w.Flush()
}

func (wc *wireConn) writeRawByte(b byte) error {
	return wc.w.WriteByte(b)
}

func (wc *wireConn) writeHeader(msgType byte, bodyLen int) error {
	wc.hdr[0] = msgType
	binary.BigEndian.PutUint32(wc.hdr[1:5], uint32(bodyLen+4))
	_, err := wc.w.Write(wc.hdr[:5])
	return err
}

func (wc *wireConn) writeMsg(msgType byte, body []byte) error {
	if err := wc.writeHeader(msgType, len(body)); err != nil {
		return err
	}
	if len(body) > 0 {
		_, err := wc.w.Write(body)
		return err
	}
	return nil
}

func (wc *wireConn) writeAuthOK() error {
	var body [4]byte
	return wc.writeMsg(respAuth, body[:])
}

func (wc *wireConn) writeParamStatus(key, val string) error {
	b := wc.writeBuf[:0]
	b = append(b, key...)
	b = append(b, 0)
	b = append(b, val...)
	b = append(b, 0)
	wc.writeBuf = b
	return wc.writeMsg(respParamStatus, b)
}

func (wc *wireConn) writeBackendKeyData(pid, secret int32) error {
	var body [8]byte
	binary.BigEndian.PutUint32(body[0:4], uint32(pid))
	binary.BigEndian.PutUint32(body[4:8], uint32(secret))
	return wc.writeMsg(respBackendKeyData, body[:])
}

var readyForQueryStateBytes = [3]byte{'I', 'T', 'E'}

func (wc *wireConn) writeReadyForQuery(state byte) error {
	switch state {
	case 'I':
		return wc.writeMsg(respReadyForQuery, readyForQueryStateBytes[0:1])
	case 'T':
		return wc.writeMsg(respReadyForQuery, readyForQueryStateBytes[1:2])
	case 'E':
		return wc.writeMsg(respReadyForQuery, readyForQueryStateBytes[2:3])
	default:
		b := append(wc.writeBuf[:0], state)
		wc.writeBuf = b
		return wc.writeMsg(respReadyForQuery, b)
	}
}

func (wc *wireConn) writeErrorResponse(code, msg string) error {
	if len(code) != 5 {
		code = SQLStateInternalError
	}
	b := wc.writeBuf[:0]
	b = append(b, 'S')
	b = append(b, "ERROR"...)
	b = append(b, 0)
	b = append(b, 'V')
	b = append(b, "ERROR"...)
	b = append(b, 0)
	b = append(b, 'C')
	b = append(b, code...)
	b = append(b, 0)
	b = append(b, 'M')
	b = append(b, msg...)
	b = append(b, 0)
	b = append(b, 0)
	wc.writeBuf = b
	return wc.writeMsg(respError, b)
}

func (wc *wireConn) writeCommandComplete(tag string) error {
	b := wc.writeBuf[:0]
	b = append(b, tag...)
	b = append(b, 0)
	wc.writeBuf = b
	return wc.writeMsg(respCommandComplete, b)
}

func (wc *wireConn) writeCommandCompleteCount(prefix string, count int64) error {
	b := wc.writeBuf[:0]
	b = append(b, prefix...)
	b = strconv.AppendInt(b, count, 10)
	b = append(b, 0)
	wc.writeBuf = b
	return wc.writeMsg(respCommandComplete, b)
}

func (wc *wireConn) writeEmptyQueryResponse() error {
	return wc.writeHeader(respEmptyQuery, 0)
}

func (wc *wireConn) writeParseComplete() error {
	return wc.writeHeader(respParseComplete, 0)
}

func (wc *wireConn) writeBindComplete() error {
	return wc.writeHeader(respBindComplete, 0)
}

func (wc *wireConn) writeCloseComplete() error {
	return wc.writeHeader(respCloseComplete, 0)
}

func (wc *wireConn) writeNoData() error {
	return wc.writeHeader(respNoData, 0)
}

func (wc *wireConn) writePortalSuspended() error {
	return wc.writeHeader(respPortalSuspended, 0)
}

func (wc *wireConn) writeParameterDescription(oids []uint32) error {
	if len(oids) > math.MaxUint16 {
		return &PGError{
			Code:    SQLStateProgramLimitExceeded,
			Message: fmt.Sprintf("number of parameters (%d) exceeds wire protocol maximum (%d)", len(oids), math.MaxUint16),
		}
	}
	b := wc.writeBuf[:0]
	b = binary.BigEndian.AppendUint16(b, uint16(len(oids)))
	for _, oid := range oids {
		b = binary.BigEndian.AppendUint32(b, oid)
	}
	wc.writeBuf = b
	return wc.writeMsg(respParamDescription, b)
}

func (wc *wireConn) writeRowDescription(cols []colDesc) error {
	b := wc.writeBuf[:0]
	b = binary.BigEndian.AppendUint16(b, uint16(len(cols)))
	for _, col := range cols {
		b = append(b, col.Name...)
		b = append(b, 0)
		b = binary.BigEndian.AppendUint32(b, 0)                            // table OID
		b = binary.BigEndian.AppendUint16(b, 0)                            // column attr number
		b = binary.BigEndian.AppendUint32(b, col.OID)                      // type OID
		b = binary.BigEndian.AppendUint16(b, uint16(oidTypeSize(col.OID))) // type size
		b = binary.BigEndian.AppendUint32(b, 0xffffffff)                   // type modifier (-1)
		b = binary.BigEndian.AppendUint16(b, uint16(col.Format))           // format code
	}
	wc.writeBuf = b
	return wc.writeMsg(respRowDescription, b)
}

func (wc *wireConn) writeDataRow(vals []any, cols []colDesc) error {
	b := wc.writeBuf[:0]
	b = binary.BigEndian.AppendUint16(b, uint16(len(vals)))
	for i, v := range vals {
		if v == nil {
			b = binary.BigEndian.AppendUint32(b, 0xffffffff) // -1 = NULL
			continue
		}
		var oid uint32 = OIDText
		var format int16 = FormatText
		if i < len(cols) {
			oid = cols[i].OID
			format = cols[i].Format
		}
		if oid == OIDVoid {
			b = binary.BigEndian.AppendUint32(b, 0)
			continue
		}
		lenPos := len(b)
		b = append(b, 0, 0, 0, 0)
		startPos := len(b)
		var err error
		b, err = appendEncodedValue(b, v, oid, format)
		if err != nil {
			wc.writeBuf = b[:0]
			return err
		}
		binary.BigEndian.PutUint32(b[lenPos:lenPos+4], uint32(len(b)-startPos))
	}
	wc.writeBuf = b
	return wc.writeMsg(respDataRow, b)
}

type valueEncodeError struct {
	err error
}

func (e valueEncodeError) Error() string { return e.err.Error() }
func (e valueEncodeError) Unwrap() error { return e.err }

const dataRowBatchFlushThreshold = 24 * 1024

// appendQueryValueDataRowFramed appends a complete framed PG wire DataRow
// message ('D' + int32 length + int16 ncols + column payloads) to b.
// On encode error, b is truncated back to its original length so no partial
// DataRow frame is left in the buffer.
func appendQueryValueDataRowFramed(b []byte, vals []query.Value, cols []colDesc) ([]byte, error) {
	frameStart := len(b)
	b = append(b, respDataRow, 0, 0, 0, 0)
	b = binary.BigEndian.AppendUint16(b, uint16(len(vals)))
	for i := range vals {
		v := &vals[i]
		switch v.Kind {
		case query.KindMissing, query.KindNull, query.KindObjectID:
			b = binary.BigEndian.AppendUint32(b, 0xffffffff) // -1 = NULL
			continue
		}
		var oid uint32 = OIDText
		var format int16 = FormatText
		if i < len(cols) {
			oid = cols[i].OID
			format = cols[i].Format
		}
		if oid == OIDVoid {
			b = binary.BigEndian.AppendUint32(b, 0)
			continue
		}
		// The binary integer path otherwise boxes each value into any.
		// Write the known length and network byte order directly, using
		// the same narrowing as appendEncodedBinary. Other OIDs and kinds
		// retain the generic conversion and error path.
		if format == FormatBinary && v.Kind == query.KindInt64 {
			switch oid {
			case OIDInt8:
				b = binary.BigEndian.AppendUint32(b, 8)
				b = binary.BigEndian.AppendUint64(b, uint64(v.I64))
				continue
			case OIDInt4:
				b = binary.BigEndian.AppendUint32(b, 4)
				b = binary.BigEndian.AppendUint32(b, uint32(v.I64))
				continue
			case OIDInt2:
				b = binary.BigEndian.AppendUint32(b, 2)
				b = binary.BigEndian.AppendUint16(b, uint16(v.I64))
				continue
			}
		}
		if v.Kind == query.KindString && (oid == OIDText || oid == OIDVarchar) {
			b = binary.BigEndian.AppendUint32(b, uint32(len(v.Bytes)))
			b = append(b, v.Bytes...)
			continue
		}
		lenPos := len(b)
		b = append(b, 0, 0, 0, 0)
		startPos := len(b)
		var err error
		if format == FormatBinary {
			b, err = appendEncodedQueryValueBinary(b, *v, oid)
		} else {
			b, err = appendEncodedQueryValueText(b, *v, oid)
		}
		if err != nil {
			return b[:frameStart], valueEncodeError{err: err}
		}
		binary.BigEndian.PutUint32(b[lenPos:lenPos+4], uint32(len(b)-startPos))
	}
	binary.BigEndian.PutUint32(b[frameStart+1:frameStart+5], uint32(len(b)-frameStart-1))
	return b, nil
}

// writeQueryValueDataRow writes a PG wire DataRow directly from typed
// query.Value slices without boxing through database/sql driver.Value or any.
func (wc *wireConn) writeQueryValueDataRow(vals []query.Value, cols []colDesc) error {
	b, err := appendQueryValueDataRowFramed(wc.writeBuf[:0], vals, cols)
	if err != nil {
		wc.writeBuf = b[:0]
		return err
	}
	wc.writeBuf = b
	_, err = wc.w.Write(b)
	return err
}

func (wc *wireConn) beginDataRowBatch() {
	wc.writeBuf = wc.writeBuf[:0]
}

func (wc *wireConn) appendBatchedQueryValueDataRow(vals []query.Value, cols []colDesc) error {
	b, err := appendQueryValueDataRowFramed(wc.writeBuf, vals, cols)
	wc.writeBuf = b
	if err != nil {
		return err
	}
	if len(wc.writeBuf) >= dataRowBatchFlushThreshold {
		return wc.flushDataRowBatch()
	}
	return nil
}

func (wc *wireConn) flushDataRowBatch() error {
	if len(wc.writeBuf) == 0 {
		return nil
	}
	_, err := wc.w.Write(wc.writeBuf)
	if cap(wc.writeBuf) > maxRetainedBufCap {
		wc.writeBuf = make([]byte, 0, 4096)
	} else {
		wc.writeBuf = wc.writeBuf[:0]
	}
	return err
}

func appendEncodedQueryValueText(dst []byte, v query.Value, oid uint32) ([]byte, error) {
	switch v.Kind {
	case query.KindBool:
		if v.Bool {
			return append(dst, 't'), nil
		}
		return append(dst, 'f'), nil
	case query.KindInt64:
		return strconv.AppendInt(dst, v.I64, 10), nil
	case query.KindUint64:
		return strconv.AppendUint(dst, v.U64, 10), nil
	case query.KindFloat64:
		if oid == OIDFloat4 {
			f32 := float32(v.F64)
			if !math.IsInf(v.F64, 0) && math.IsInf(float64(f32), 0) {
				return dst, &PGError{
					Code:    "22003",
					Message: fmt.Sprintf("value %g is out of range for type real", v.F64),
				}
			}
			return strconv.AppendFloat(dst, float64(f32), 'g', -1, 32), nil
		}
		return strconv.AppendFloat(dst, v.F64, 'g', -1, 64), nil
	case query.KindString:
		if isPGArrayOID(oid) {
			if elems, ok := decodeJSONArrayBytes(v.Bytes); ok {
				return appendPGAnyArrayText(dst, elems, oid)
			}
		}
		return appendEncodedTextCoerced(dst, v.Bytes, oid, true)
	case query.KindBytes:
		if isPGArrayOID(oid) {
			if elems, ok := decodeJSONArrayBytes(v.Bytes); ok {
				return appendPGAnyArrayText(dst, elems, oid)
			}
		}
		if oid == OIDBytea || oid == 0 {
			return appendHexBytea(dst, v.Bytes), nil
		}
		return appendEncodedTextCoerced(dst, v.Bytes, oid, false)
	case query.KindArray:
		if isPGArrayOID(oid) {
			return appendPGQueryValueArrayText(dst, v.Elems, oid)
		}
		raw, err := json.Marshal(queryValueToAnyForJSONArray(v))
		if err != nil {
			return dst, err
		}
		return append(dst, raw...), nil
	case query.KindObject:
		raw, err := json.Marshal(queryValueToAnyForJSON(v))
		if err != nil {
			return dst, err
		}
		return append(dst, raw...), nil
	default:
		return dst, nil
	}
}

func isUnsupportedBinaryArrayOID(oid uint32) bool {
	return oid != OIDNameArray && isPGArrayOID(oid)
}

const (
	pgEpochUnixSec  int64 = 946684800 // 2000-01-01T00:00:00Z
	pgEpochUnixDays int64 = 10957     // days from 1970-01-01 to 2000-01-01
)

func isPGInfinityLiteral(s string) bool {
	lower := strings.ToLower(s)
	return lower == "infinity" || lower == "-infinity" || lower == "+infinity"
}

func parsePGTimestampForOID(raw string, oid uint32) (time.Time, int64, error) {
	typeName := "timestamp"
	if oid == OIDTimestamptz {
		typeName = "timestamptz"
	}
	trimmed := strings.TrimSpace(raw)
	t, _, ok := query.ParsePGTimestampW7(trimmed)
	if !ok {
		return time.Time{}, 0, &PGError{
			Code:    SQLStateInvalidTextRepr,
			Message: fmt.Sprintf("invalid input syntax for type %s: %q", typeName, raw),
		}
	}
	if oid == OIDTimestamp {
		t = time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), t.Minute(), t.Second(), t.Nanosecond(), time.UTC)
	} else {
		t = t.UTC()
	}
	t = t.Round(time.Microsecond)
	sec := t.Unix() - pgEpochUnixSec
	usec := int64(t.Nanosecond() / 1000)
	// Reject int64 overflow and PG infinity sentinels (math.MinInt64 / math.MaxInt64).
	if sec > (math.MaxInt64-1-usec)/1_000_000 ||
		sec < -9223372036855 ||
		(sec == -9223372036855 && usec <= 224192) {
		return time.Time{}, 0, &PGError{
			Code:    "22003",
			Message: fmt.Sprintf("%s out of range: %q", typeName, raw),
		}
	}
	return t, sec*1_000_000 + usec, nil
}

func appendEncodedTimestampBinary(dst []byte, raw string, oid uint32) ([]byte, error) {
	typeName := "timestamp"
	if oid == OIDTimestamptz {
		typeName = "timestamptz"
	}
	trimmed := strings.TrimSpace(raw)
	if isPGInfinityLiteral(trimmed) {
		return dst, &PGError{
			Code:    SQLStateFeatureNotSupported,
			Message: fmt.Sprintf("binary format is not supported for %s value %q", typeName, raw),
		}
	}
	_, micros, err := parsePGTimestampForOID(raw, oid)
	if err != nil {
		return dst, err
	}
	return binary.BigEndian.AppendUint64(dst, uint64(micros)), nil
}

func isLeapYearGregorian(y int64) bool {
	return (y%4 == 0 && y%100 != 0) || y%400 == 0
}

func daysInMonthGregorian(y int64, m int) int {
	switch m {
	case 1, 3, 5, 7, 8, 10, 12:
		return 31
	case 4, 6, 9, 11:
		return 30
	case 2:
		if isLeapYearGregorian(y) {
			return 29
		}
		return 28
	default:
		return 0
	}
}

// daysFromCivil returns days since 1970-01-01 for a proleptic Gregorian date.
func daysFromCivil(y int64, m, d int) int64 {
	if m <= 2 {
		y--
	}
	era := y / 400
	if y < 0 && y%400 != 0 {
		era--
	}
	yoe := y - era*400
	mp := int64(m)
	if mp > 2 {
		mp -= 3
	} else {
		mp += 9
	}
	doy := (153*mp+2)/5 + int64(d) - 1
	doe := yoe*365 + yoe/4 - yoe/100 + doy
	return era*146097 + doe - 719468
}

func appendEncodedDateBinary(dst []byte, raw string) ([]byte, error) {
	trimmed := strings.TrimSpace(raw)
	if isPGInfinityLiteral(trimmed) {
		return dst, &PGError{
			Code:    SQLStateFeatureNotSupported,
			Message: fmt.Sprintf("binary format is not supported for date value %q", raw),
		}
	}
	if t, err := time.Parse("2006-01-02", trimmed); err == nil {
		days := (t.Unix() - pgEpochUnixSec) / 86400
		if days <= math.MinInt32 || days >= math.MaxInt32 {
			return dst, &PGError{
				Code:    "22003",
				Message: fmt.Sprintf("date out of range: %q", raw),
			}
		}
		return binary.BigEndian.AppendUint32(dst, uint32(int32(days))), nil
	}
	// Handle extended ISO years (e.g. "6000000-01-01" or "-6000000-01-01")
	// to report SQLSTATE 22003 for day counts outside int32 range.
	neg := false
	rest := trimmed
	if strings.HasPrefix(rest, "-") {
		neg = true
		rest = rest[1:]
	}
	parts := strings.Split(rest, "-")
	if len(parts) != 3 || len(parts[0]) < 4 || len(parts[1]) != 2 || len(parts[2]) != 2 {
		return dst, &PGError{
			Code:    SQLStateInvalidTextRepr,
			Message: fmt.Sprintf("invalid input syntax for type date: %q", raw),
		}
	}
	for _, p := range parts {
		for i := 0; i < len(p); i++ {
			if p[i] < '0' || p[i] > '9' {
				return dst, &PGError{
					Code:    SQLStateInvalidTextRepr,
					Message: fmt.Sprintf("invalid input syntax for type date: %q", raw),
				}
			}
		}
	}
	m, merr := strconv.Atoi(parts[1])
	d, derr := strconv.Atoi(parts[2])
	if merr != nil || derr != nil || m < 1 || m > 12 {
		return dst, &PGError{
			Code:    SQLStateInvalidTextRepr,
			Message: fmt.Sprintf("invalid input syntax for type date: %q", raw),
		}
	}
	y, yerr := strconv.ParseInt(parts[0], 10, 64)
	if yerr != nil {
		return dst, &PGError{
			Code:    "22003",
			Message: fmt.Sprintf("date out of range: %q", raw),
		}
	}
	if neg {
		y = -y
	}
	if d < 1 || d > daysInMonthGregorian(y, m) {
		return dst, &PGError{
			Code:    SQLStateInvalidTextRepr,
			Message: fmt.Sprintf("invalid input syntax for type date: %q", raw),
		}
	}
	const maxPGDateYear int64 = 5881580
	const minPGDateYear int64 = -5877641
	if y > maxPGDateYear || y < minPGDateYear {
		return dst, &PGError{
			Code:    "22003",
			Message: fmt.Sprintf("date out of range: %q", raw),
		}
	}
	days := daysFromCivil(y, m, d) - pgEpochUnixDays
	if days <= math.MinInt32 || days >= math.MaxInt32 {
		return dst, &PGError{
			Code:    "22003",
			Message: fmt.Sprintf("date out of range: %q", raw),
		}
	}
	return binary.BigEndian.AppendUint32(dst, uint32(int32(days))), nil
}

func appendEncodedQueryValueBinary(dst []byte, v query.Value, oid uint32) ([]byte, error) {
	if isUnsupportedBinaryArrayOID(oid) {
		return dst, &PGError{
			Code:    SQLStateFeatureNotSupported,
			Message: fmt.Sprintf("binary result format is not supported for array type OID %d", oid),
		}
	}
	switch oid {
	case OIDText, OIDVarchar, OIDJSON:
		return appendEncodedQueryValueText(dst, v, oid)
	case OIDTimestamp, OIDTimestamptz:
		return appendEncodedTimestampBinary(dst, v.AsString(), oid)
	case OIDDate:
		return appendEncodedDateBinary(dst, v.AsString())
	case OIDUUID:
		s := v.AsString()
		b, ok := query.ParseUUIDBytes(s)
		if !ok {
			return dst, &PGError{
				Code:    SQLStateInvalidTextRepr,
				Message: fmt.Sprintf("invalid input syntax for type uuid: %q", s),
			}
		}
		return append(dst, b[:]...), nil
	case OIDJSONB:
		dst = append(dst, 1)
		return appendEncodedQueryValueText(dst, v, oid)
	}
	switch v.Kind {
	case query.KindInt64:
		return appendEncodedBinary(dst, v.I64, oid)
	case query.KindUint64:
		if v.U64 <= math.MaxInt64 {
			return appendEncodedBinary(dst, int64(v.U64), oid)
		}
		return appendEncodedBinary(dst, strconv.FormatUint(v.U64, 10), oid)
	case query.KindFloat64:
		return appendEncodedBinary(dst, v.F64, oid)
	case query.KindBool:
		return appendEncodedBinary(dst, v.Bool, oid)
	case query.KindBytes:
		if oid == OIDNameArray {
			if elems, ok := decodeNullableStringArrayValue(v.Bytes); ok {
				return appendPGNullableNameArrayBinary(dst, elems), nil
			}
			return dst, &PGError{
				Code:    SQLStateFeatureNotSupported,
				Message: fmt.Sprintf("binary result format is not supported for array type OID %d", oid),
			}
		}
		return appendEncodedBinaryTextCoerced(dst, v.Bytes, oid, false)
	case query.KindString:
		if oid == OIDNameArray {
			if elems, ok := decodeNullableStringArrayValue(v.Bytes); ok {
				return appendPGNullableNameArrayBinary(dst, elems), nil
			}
			return dst, &PGError{
				Code:    SQLStateFeatureNotSupported,
				Message: fmt.Sprintf("binary result format is not supported for array type OID %d", oid),
			}
		}
		return appendEncodedBinaryTextCoerced(dst, v.Bytes, oid, true)
	case query.KindArray:
		if oid == OIDNameArray {
			elems := make([]*string, len(v.Elems))
			for i, e := range v.Elems {
				if e.IsNullOrMissing() {
					continue
				}
				if e.Kind == query.KindArray {
					return dst, &PGError{
						Code:    SQLStateFeatureNotSupported,
						Message: fmt.Sprintf("binary result format is not supported for multidimensional array type OID %d", oid),
					}
				}
				s := e.AsString()
				elems[i] = &s
			}
			return appendPGNullableNameArrayBinary(dst, elems), nil
		}
		raw, err := json.Marshal(queryValueToAnyForJSONArray(v))
		if err != nil {
			return dst, err
		}
		return append(dst, raw...), nil
	case query.KindObject:
		raw, err := json.Marshal(queryValueToAnyForJSON(v))
		if err != nil {
			return dst, err
		}
		return append(dst, raw...), nil
	default:
		return dst, nil
	}
}

func queryValueArrayHasBytesLeaf(v query.Value) bool {
	if v.Kind == query.KindBytes {
		return true
	}
	if v.Kind != query.KindArray {
		return false
	}
	for _, e := range v.Elems {
		if queryValueArrayHasBytesLeaf(e) {
			return true
		}
	}
	return false
}

func queryValueToAnyForJSONArray(v query.Value) any {
	if queryValueArrayHasBytesLeaf(v) {
		return queryValueToAnyForJSONByteaHex(v)
	}
	return queryValueToAnyForJSON(v)
}

func queryValueToAnyForJSONByteaHex(v query.Value) any {
	switch v.Kind {
	case query.KindArray:
		out := make([]any, len(v.Elems))
		for i, e := range v.Elems {
			out[i] = queryValueToAnyForJSONByteaHex(e)
		}
		return out
	case query.KindBytes:
		return `\x` + hex.EncodeToString(v.Bytes)
	default:
		return queryValueToAnyForJSON(v)
	}
}

func queryValueToAnyForJSON(v query.Value) any {
	switch v.Kind {
	case query.KindMissing, query.KindNull:
		return nil
	case query.KindBool:
		return v.Bool
	case query.KindInt64:
		return v.I64
	case query.KindUint64:
		return v.U64
	case query.KindFloat64:
		return v.F64
	case query.KindString:
		return v.AsString()
	case query.KindBytes:
		return v.Bytes
	case query.KindArray:
		out := make([]any, len(v.Elems))
		for i, e := range v.Elems {
			out[i] = queryValueToAnyForJSON(e)
		}
		return out
	case query.KindObject:
		m := make(map[string]any, len(v.Elems)/2)
		for i := 0; i+1 < len(v.Elems); i += 2 {
			m[v.Elems[i].AsString()] = queryValueToAnyForJSON(v.Elems[i+1])
		}
		return m
	default:
		return nil
	}
}

func (wc *wireConn) writeCopyInResponse(overallFormat int8, colFormats []int16) error {
	b := wc.writeBuf[:0]
	b = append(b, byte(overallFormat))
	b = binary.BigEndian.AppendUint16(b, uint16(len(colFormats)))
	for _, f := range colFormats {
		b = binary.BigEndian.AppendUint16(b, uint16(f))
	}
	wc.writeBuf = b
	return wc.writeMsg(respCopyInResponse, b)
}

// appendEncodedValue appends the PG wire text or binary representation of a non-nil Go value.
func appendEncodedValue(dst []byte, v any, oid uint32, format int16) ([]byte, error) {
	if format == FormatBinary {
		return appendEncodedBinary(dst, v, oid)
	}
	return appendEncodedText(dst, v, oid)
}

func appendEncodedBinary(dst []byte, v any, oid uint32) ([]byte, error) {
	if isUnsupportedBinaryArrayOID(oid) {
		return dst, &PGError{
			Code:    SQLStateFeatureNotSupported,
			Message: fmt.Sprintf("binary result format is not supported for array type OID %d", oid),
		}
	}
	// When the advertised column OID is a text or JSON type, PostgreSQL binary
	// format transmits UTF-8 text bytes (prefixed with version 1 for JSONB),
	// matching the advertised OID even if the Go runtime value is numeric/bool.
	switch oid {
	case OIDText, OIDVarchar, OIDJSON:
		return appendEncodedText(dst, v, oid)
	case OIDTimestamp, OIDTimestamptz:
		var s string
		switch x := v.(type) {
		case string:
			s = x
		case []byte:
			s = string(x)
		default:
			typeName := "timestamp"
			if oid == OIDTimestamptz {
				typeName = "timestamptz"
			}
			return dst, &PGError{
				Code:    SQLStateInvalidTextRepr,
				Message: fmt.Sprintf("invalid input syntax for type %s: %T", typeName, v),
			}
		}
		return appendEncodedTimestampBinary(dst, s, oid)
	case OIDDate:
		var s string
		switch x := v.(type) {
		case string:
			s = x
		case []byte:
			s = string(x)
		default:
			return dst, &PGError{
				Code:    SQLStateInvalidTextRepr,
				Message: fmt.Sprintf("invalid input syntax for type date: %T", v),
			}
		}
		return appendEncodedDateBinary(dst, s)
	case OIDUUID:
		var s string
		switch x := v.(type) {
		case string:
			s = x
		case []byte:
			s = string(x)
		default:
			return dst, &PGError{
				Code:    SQLStateInvalidTextRepr,
				Message: fmt.Sprintf("invalid input syntax for type uuid: %T", v),
			}
		}
		b, ok := query.ParseUUIDBytes(s)
		if !ok {
			return dst, &PGError{
				Code:    SQLStateInvalidTextRepr,
				Message: fmt.Sprintf("invalid input syntax for type uuid: %q", s),
			}
		}
		return append(dst, b[:]...), nil
	case OIDJSONB:
		dst = append(dst, 1) // jsonb binary format version 1
		return appendEncodedText(dst, v, oid)
	case OIDOID:
		var x int64
		switch n := v.(type) {
		case int64:
			x = n
		case int:
			x = int64(n)
		case int32:
			x = int64(n)
		case string:
			parsed, err := parseOIDOIDText(n)
			if err != nil {
				return dst, err
			}
			x = parsed
		case []byte:
			parsed, err := parseOIDOIDText(string(n))
			if err != nil {
				return dst, err
			}
			x = parsed
		default:
			return dst, &PGError{
				Code:    SQLStateInvalidTextRepr,
				Message: fmt.Sprintf("invalid input syntax for type oid: %T", v),
			}
		}
		if x < 0 || x > math.MaxUint32 {
			return dst, &PGError{
				Code:    "22003",
				Message: fmt.Sprintf("oid out of range: %d", x),
			}
		}
		return binary.BigEndian.AppendUint32(dst, uint32(x)), nil
	case OIDNameArray:
		if elems, ok := decodeNullableStringArrayValue(v); ok {
			return appendPGNullableNameArrayBinary(dst, elems), nil
		}
		return dst, &PGError{
			Code:    SQLStateFeatureNotSupported,
			Message: fmt.Sprintf("binary result format is not supported for array type OID %d", oid),
		}
	}
	switch x := v.(type) {
	case int64:
		switch oid {
		case OIDInt4:
			return binary.BigEndian.AppendUint32(dst, uint32(int32(x))), nil
		case OIDInt2:
			return binary.BigEndian.AppendUint16(dst, uint16(int16(x))), nil
		case OIDFloat8:
			return binary.BigEndian.AppendUint64(dst, math.Float64bits(float64(x))), nil
		case OIDFloat4:
			return binary.BigEndian.AppendUint32(dst, math.Float32bits(float32(x))), nil
		default:
			return binary.BigEndian.AppendUint64(dst, uint64(x)), nil
		}
	case int:
		return appendEncodedBinary(dst, int64(x), oid)
	case int32:
		return appendEncodedBinary(dst, int64(x), oid)
	case float64:
		if oid == OIDFloat4 {
			f32 := float32(x)
			if !math.IsInf(x, 0) && math.IsInf(float64(f32), 0) {
				return dst, &PGError{
					Code:    "22003",
					Message: fmt.Sprintf("value %g is out of range for type real", x),
				}
			}
			return binary.BigEndian.AppendUint32(dst, math.Float32bits(f32)), nil
		}
		return binary.BigEndian.AppendUint64(dst, math.Float64bits(x)), nil
	case float32:
		if oid == OIDFloat4 {
			return binary.BigEndian.AppendUint32(dst, math.Float32bits(x)), nil
		}
		return binary.BigEndian.AppendUint64(dst, math.Float64bits(float64(x))), nil
	case bool:
		if x {
			return append(dst, 1), nil
		}
		return append(dst, 0), nil
	case []byte:
		return appendEncodedBinaryTextCoerced(dst, x, oid, false)
	case string:
		return appendEncodedBinaryTextCoerced(dst, []byte(x), oid, true)
	default:
		return append(dst, fmt.Sprint(x)...), nil
	}
}

func appendEncodedBinaryTextCoerced(dst []byte, raw []byte, oid uint32, isText bool) ([]byte, error) {
	switch oid {
	case OIDInt2, OIDInt4, OIDInt8, OIDOID, OIDFloat4, OIDFloat8, OIDBool:
		decoded, err := decodeParamText(raw, oid)
		if err != nil {
			return dst, err
		}
		return appendEncodedBinary(dst, decoded, oid)
	case OIDBytea:
		if isText {
			decoded, err := decodePGByteaText(raw)
			if err != nil {
				return dst, &PGError{
					Code:    SQLStateInvalidTextRepr,
					Message: err.Error(),
				}
			}
			return append(dst, decoded...), nil
		}
		return append(dst, raw...), nil
	default:
		return append(dst, raw...), nil
	}
}

func appendHexBytea(dst, raw []byte) []byte {
	dst = append(dst, '\\', 'x')
	encLen := hex.EncodedLen(len(raw))
	start := len(dst)
	if cap(dst)-start < encLen {
		grown := make([]byte, start+encLen)
		copy(grown, dst)
		dst = grown
	} else {
		dst = dst[:start+encLen]
	}
	hex.Encode(dst[start:], raw)
	return dst
}

func isValidPGNumericText(s string) bool {
	if s == "" {
		return false
	}
	lower := strings.ToLower(s)
	if lower == "nan" || isPGInfinityLiteral(lower) {
		return true
	}
	i := 0
	if s[i] == '+' || s[i] == '-' {
		i++
	}
	digits := 0
	for i < len(s) && s[i] >= '0' && s[i] <= '9' {
		digits++
		i++
	}
	if i < len(s) && s[i] == '.' {
		i++
		for i < len(s) && s[i] >= '0' && s[i] <= '9' {
			digits++
			i++
		}
	}
	if digits == 0 {
		return false
	}
	if i < len(s) && (s[i] == 'e' || s[i] == 'E') {
		i++
		if i < len(s) && (s[i] == '+' || s[i] == '-') {
			i++
		}
		expDigits := 0
		for i < len(s) && s[i] >= '0' && s[i] <= '9' {
			expDigits++
			i++
		}
		if expDigits == 0 {
			return false
		}
	}
	return i == len(s)
}

func appendEncodedTextCoerced(dst []byte, raw []byte, oid uint32, isText bool) ([]byte, error) {
	if isPGArrayOID(oid) {
		parsed, err := query.EvalPGArrayToStringCast(query.StringValue(string(raw)), "TEXT[]", nil)
		if err != nil {
			code := SQLStateInvalidTextRepr
			var stater interface{ SQLState() string }
			if errors.As(err, &stater) && stater.SQLState() != "" {
				code = stater.SQLState()
			}
			return dst, &PGError{Code: code, Message: err.Error()}
		}
		return appendPGQueryValueArrayText(dst, parsed.Elems, oid)
	}
	switch oid {
	case OIDInt2, OIDInt4, OIDInt8, OIDOID, OIDFloat4, OIDFloat8, OIDBool:
		decoded, err := decodeParamText(raw, oid)
		if err != nil {
			return dst, err
		}
		return appendEncodedText(dst, decoded, oid)
	case 1700: // numeric
		trimmed := strings.TrimSpace(string(raw))
		if !isValidPGNumericText(trimmed) {
			return dst, &PGError{
				Code:    SQLStateInvalidTextRepr,
				Message: fmt.Sprintf("invalid input syntax for type numeric: %q", string(raw)),
			}
		}
		return append(dst, trimmed...), nil
	case OIDBytea:
		if isText {
			decoded, err := decodePGByteaText(raw)
			if err != nil {
				return dst, &PGError{
					Code:    SQLStateInvalidTextRepr,
					Message: err.Error(),
				}
			}
			return appendHexBytea(dst, decoded), nil
		}
		return appendHexBytea(dst, raw), nil
	case OIDUUID:
		s := strings.TrimSpace(string(raw))
		b, ok := query.ParseUUIDBytes(s)
		if !ok {
			return dst, &PGError{
				Code:    SQLStateInvalidTextRepr,
				Message: fmt.Sprintf("invalid input syntax for type uuid: %q", string(raw)),
			}
		}
		return append(dst, query.FormatUUIDBytes(b)...), nil
	case OIDDate:
		s := string(raw)
		trimmed := strings.TrimSpace(s)
		if !isPGInfinityLiteral(trimmed) {
			var scratch [8]byte
			if _, err := appendEncodedDateBinary(scratch[:0], s); err != nil {
				return dst, err
			}
		}
		return append(dst, trimmed...), nil
	case OIDTimestamp, OIDTimestamptz:
		s := string(raw)
		trimmed := strings.TrimSpace(s)
		if isPGInfinityLiteral(trimmed) {
			return append(dst, trimmed...), nil
		}
		t, _, err := parsePGTimestampForOID(s, oid)
		if err != nil {
			return dst, err
		}
		var layout string
		if oid == OIDTimestamp {
			if t.Nanosecond() == 0 {
				layout = "2006-01-02 15:04:05"
			} else {
				layout = "2006-01-02 15:04:05.999999"
			}
		} else {
			if t.Nanosecond() == 0 {
				layout = "2006-01-02 15:04:05+00"
			} else {
				layout = "2006-01-02 15:04:05.999999+00"
			}
		}
		return t.AppendFormat(dst, layout), nil
	case OIDJSON, OIDJSONB:
		if !json.Valid(raw) {
			typeName := "json"
			if oid == OIDJSONB {
				typeName = "jsonb"
			}
			return dst, &PGError{
				Code:    SQLStateInvalidTextRepr,
				Message: fmt.Sprintf("invalid input syntax for type %s: %q", typeName, string(raw)),
			}
		}
		return append(dst, raw...), nil
	default:
		return append(dst, raw...), nil
	}
}

func appendPGArrayCoercedElem(dst []byte, raw []byte, elemOID uint32, isText bool) ([]byte, error) {
	switch elemOID {
	case 0, OIDText, OIDVarchar, OIDName, 1042:
		return appendPGTextArrayElem(dst, string(raw)), nil
	case OIDBool:
		decoded, err := decodeParamText(raw, OIDBool)
		if err != nil {
			return dst, err
		}
		if decoded.(bool) {
			return append(dst, "true"...), nil
		}
		return append(dst, "false"...), nil
	default:
		var scratch [64]byte
		validated, err := appendEncodedTextCoerced(scratch[:0], raw, elemOID, isText)
		if err != nil {
			return dst, err
		}
		return appendPGTextArrayElem(dst, string(validated)), nil
	}
}

func appendEncodedText(dst []byte, v any, oid uint32) ([]byte, error) {
	if isPGArrayOID(oid) {
		if elems, ok := decodeAnyArrayValue(v); ok {
			return appendPGAnyArrayText(dst, elems, oid)
		}
	}
	switch x := v.(type) {
	case int64:
		return strconv.AppendInt(dst, x, 10), nil
	case int:
		return strconv.AppendInt(dst, int64(x), 10), nil
	case int32:
		return strconv.AppendInt(dst, int64(x), 10), nil
	case float64:
		if oid == OIDFloat4 {
			f32 := float32(x)
			if !math.IsInf(x, 0) && math.IsInf(float64(f32), 0) {
				return dst, &PGError{
					Code:    "22003",
					Message: fmt.Sprintf("value %g is out of range for type real", x),
				}
			}
			return strconv.AppendFloat(dst, float64(f32), 'g', -1, 32), nil
		}
		return strconv.AppendFloat(dst, x, 'g', -1, 64), nil
	case float32:
		return strconv.AppendFloat(dst, float64(x), 'g', -1, 32), nil
	case bool:
		if x {
			return append(dst, 't'), nil
		}
		return append(dst, 'f'), nil
	case []byte:
		if oid == OIDBytea || oid == 0 {
			return appendHexBytea(dst, x), nil
		}
		return appendEncodedTextCoerced(dst, x, oid, false)
	case string:
		return appendEncodedTextCoerced(dst, []byte(x), oid, true)
	default:
		return append(dst, fmt.Sprint(x)...), nil
	}
}

func decodeNullableStringArrayValue(v any) ([]*string, bool) {
	switch x := v.(type) {
	case []*string:
		return x, true
	case []string:
		out := make([]*string, len(x))
		for i := range x {
			s := x[i]
			out[i] = &s
		}
		return out, true
	case []byte:
		var elems []*string
		if err := json.Unmarshal(x, &elems); err == nil {
			return elems, true
		}
	case string:
		var elems []*string
		if err := json.Unmarshal([]byte(x), &elems); err == nil {
			return elems, true
		}
	}
	return nil, false
}

func pgArrayElemNeedsQuotes(s string) bool {
	if s == "" || strings.EqualFold(s, "NULL") {
		return true
	}
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '{', '}', ',', '"', '\\', ' ', '\t', '\n', '\r', '\v', '\f':
			return true
		}
	}
	return false
}

func appendPGTextArrayElem(dst []byte, s string) []byte {
	if pgArrayElemNeedsQuotes(s) {
		dst = append(dst, '"')
		for j := 0; j < len(s); j++ {
			if s[j] == '"' || s[j] == '\\' {
				dst = append(dst, '\\')
			}
			dst = append(dst, s[j])
		}
		return append(dst, '"')
	}
	return append(dst, s...)
}

func pgArrayHasZeroDim(dims []int) bool {
	for _, d := range dims {
		if d == 0 {
			return true
		}
	}
	return false
}

func appendPGQueryValueArrayText(dst []byte, elems []query.Value, oid uint32) ([]byte, error) {
	dims, err := validatePGQueryValueArrayRect(elems)
	if err != nil {
		return dst, err
	}
	if pgArrayHasZeroDim(dims) {
		return append(dst, "{}"...), nil
	}
	elemOID := arrayOIDToElemOID(oid)
	dst = append(dst, '{')
	for i, e := range elems {
		if i > 0 {
			dst = append(dst, ',')
		}
		switch e.Kind {
		case query.KindMissing, query.KindNull:
			dst = append(dst, "NULL"...)
		case query.KindArray:
			var err error
			dst, err = appendPGQueryValueArrayText(dst, e.Elems, oid)
			if err != nil {
				return dst, err
			}
		case query.KindBool:
			if e.Bool {
				dst = append(dst, "true"...)
			} else {
				dst = append(dst, "false"...)
			}
		case query.KindInt64:
			dst = strconv.AppendInt(dst, e.I64, 10)
		case query.KindUint64:
			dst = strconv.AppendUint(dst, e.U64, 10)
		case query.KindFloat64:
			var err error
			dst, err = appendEncodedText(dst, e.F64, elemOID)
			if err != nil {
				return dst, err
			}
		case query.KindString:
			var err error
			dst, err = appendPGArrayCoercedElem(dst, e.Bytes, elemOID, true)
			if err != nil {
				return dst, err
			}
		case query.KindBytes:
			var err error
			dst, err = appendPGArrayCoercedElem(dst, e.Bytes, elemOID, false)
			if err != nil {
				return dst, err
			}
		default:
			if raw, err := json.Marshal(queryValueToAnyForJSON(e)); err == nil {
				dst = appendPGTextArrayElem(dst, string(raw))
			} else {
				dst = appendPGTextArrayElem(dst, e.AsString())
			}
		}
	}
	return append(dst, '}'), nil
}

const pgMaxArrayDimensions = 6

func validatePGArrayDims(n int, firstDims []int) ([]int, error) {
	dims := make([]int, 1+len(firstDims))
	dims[0] = n
	copy(dims[1:], firstDims)
	if len(dims) > pgMaxArrayDimensions {
		return nil, &PGError{
			Code:    "54000",
			Message: fmt.Sprintf("number of array dimensions exceeds the maximum allowed (%d)", pgMaxArrayDimensions),
		}
	}
	return dims, nil
}

func validatePGQueryValueArrayRect(elems []query.Value) ([]int, error) {
	var hasArray, hasScalar bool
	var firstDims []int
	for _, e := range elems {
		if e.Kind == query.KindArray {
			hasArray = true
			childDims, err := validatePGQueryValueArrayRect(e.Elems)
			if err != nil {
				return nil, err
			}
			if firstDims == nil {
				firstDims = childDims
			} else if !slices.Equal(childDims, firstDims) {
				return nil, &PGError{
					Code:    "2202E",
					Message: "multidimensional arrays must have array expressions with matching dimensions",
				}
			}
		} else {
			hasScalar = true
		}
		if hasArray && hasScalar {
			return nil, &PGError{
				Code:    "2202E",
				Message: "multidimensional arrays must have array expressions with matching dimensions",
			}
		}
	}
	return validatePGArrayDims(len(elems), firstDims)
}

func decodeJSONArrayBytes(b []byte) ([]any, bool) {
	trimmed := bytes.TrimSpace(b)
	if len(trimmed) == 0 || trimmed[0] != '[' {
		return nil, false
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()
	var elems []any
	if err := dec.Decode(&elems); err != nil {
		return nil, false
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, false
	}
	return elems, true
}

func decodeAnyArrayValue(v any) ([]any, bool) {
	switch x := v.(type) {
	case []any:
		return x, true
	case []*string:
		out := make([]any, len(x))
		for i, e := range x {
			if e != nil {
				out[i] = *e
			}
		}
		return out, true
	case []string:
		out := make([]any, len(x))
		for i, s := range x {
			out[i] = s
		}
		return out, true
	case []byte:
		return decodeJSONArrayBytes(x)
	case string:
		return decodeJSONArrayBytes([]byte(x))
	}
	return nil, false
}

func appendPGAnyArrayText(dst []byte, elems []any, oid uint32) ([]byte, error) {
	dims, err := validatePGAnyArrayRect(elems)
	if err != nil {
		return dst, err
	}
	if pgArrayHasZeroDim(dims) {
		return append(dst, "{}"...), nil
	}
	elemOID := arrayOIDToElemOID(oid)
	dst = append(dst, '{')
	for i, e := range elems {
		if i > 0 {
			dst = append(dst, ',')
		}
		switch x := e.(type) {
		case nil:
			dst = append(dst, "NULL"...)
		case []any:
			var err error
			dst, err = appendPGAnyArrayText(dst, x, oid)
			if err != nil {
				return dst, err
			}
		case []byte:
			var err error
			dst, err = appendPGArrayCoercedElem(dst, x, elemOID, false)
			if err != nil {
				return dst, err
			}
		case string:
			var err error
			dst, err = appendPGArrayCoercedElem(dst, []byte(x), elemOID, true)
			if err != nil {
				return dst, err
			}
		case json.Number:
			var err error
			dst, err = appendPGArrayCoercedElem(dst, []byte(x.String()), elemOID, true)
			if err != nil {
				return dst, err
			}
		case bool:
			if x {
				dst = append(dst, "true"...)
			} else {
				dst = append(dst, "false"...)
			}
		case map[string]any:
			if raw, err := json.Marshal(x); err == nil {
				dst = appendPGTextArrayElem(dst, string(raw))
			} else {
				dst = appendPGTextArrayElem(dst, fmt.Sprint(x))
			}
		default:
			dst = appendPGTextArrayElem(dst, fmt.Sprint(x))
		}
	}
	return append(dst, '}'), nil
}

func validatePGAnyArrayRect(elems []any) ([]int, error) {
	var hasArray, hasScalar bool
	var firstDims []int
	for _, e := range elems {
		if sub, ok := e.([]any); ok {
			hasArray = true
			childDims, err := validatePGAnyArrayRect(sub)
			if err != nil {
				return nil, err
			}
			if firstDims == nil {
				firstDims = childDims
			} else if !slices.Equal(childDims, firstDims) {
				return nil, &PGError{
					Code:    "2202E",
					Message: "multidimensional arrays must have array expressions with matching dimensions",
				}
			}
		} else {
			hasScalar = true
		}
		if hasArray && hasScalar {
			return nil, &PGError{
				Code:    "2202E",
				Message: "multidimensional arrays must have array expressions with matching dimensions",
			}
		}
	}
	return validatePGArrayDims(len(elems), firstDims)
}

func appendPGArrayText(dst []byte, elems []string) []byte {
	dst = append(dst, '{')
	for i, e := range elems {
		if i > 0 {
			dst = append(dst, ',')
		}
		if pgArrayElemNeedsQuotes(e) {
			dst = append(dst, '"')
			for j := 0; j < len(e); j++ {
				if e[j] == '"' || e[j] == '\\' {
					dst = append(dst, '\\')
				}
				dst = append(dst, e[j])
			}
			dst = append(dst, '"')
		} else {
			dst = append(dst, e...)
		}
	}
	dst = append(dst, '}')
	return dst
}

func appendPGNameArrayBinary(dst []byte, elems []string) []byte {
	nullable := make([]*string, len(elems))
	for i := range elems {
		s := elems[i]
		nullable[i] = &s
	}
	return appendPGNullableNameArrayBinary(dst, nullable)
}

func appendPGNullableNameArrayBinary(dst []byte, elems []*string) []byte {
	if len(elems) == 0 {
		dst = binary.BigEndian.AppendUint32(dst, 0)       // ndim = 0
		dst = binary.BigEndian.AppendUint32(dst, 0)       // has_null = 0
		dst = binary.BigEndian.AppendUint32(dst, OIDName) // element OID = name (19)
		return dst
	}
	var hasNull uint32
	for _, e := range elems {
		if e == nil {
			hasNull = 1
			break
		}
	}
	dst = binary.BigEndian.AppendUint32(dst, 1)                  // ndim = 1
	dst = binary.BigEndian.AppendUint32(dst, hasNull)            // has_null
	dst = binary.BigEndian.AppendUint32(dst, OIDName)            // element OID = name (19)
	dst = binary.BigEndian.AppendUint32(dst, uint32(len(elems))) // dim length
	dst = binary.BigEndian.AppendUint32(dst, 1)                  // lower bound = 1
	for _, e := range elems {
		if e == nil {
			dst = binary.BigEndian.AppendUint32(dst, 0xffffffff) // length -1 = NULL
			continue
		}
		dst = binary.BigEndian.AppendUint32(dst, uint32(len(*e)))
		dst = append(dst, (*e)...)
	}
	return dst
}

// decodeParam decodes a PG Bind parameter value according to its OID and format code.
// Returned []byte slices are always copied away from the reusable read buffer.
func decodeParam(data []byte, isNull bool, oid uint32, format int16) (any, error) {
	if isNull {
		return nil, nil
	}
	if format == FormatBinary {
		return decodeParamBinary(data, oid)
	}
	return decodeParamText(data, oid)
}

func decodeParamBinary(data []byte, oid uint32) (any, error) {
	switch oid {
	case OIDInt8:
		if len(data) != 8 {
			return nil, &PGError{Code: SQLStateInvalidParameter, Message: fmt.Sprintf("invalid binary int8 length %d", len(data))}
		}
		return int64(binary.BigEndian.Uint64(data)), nil
	case OIDInt4:
		if len(data) != 4 {
			return nil, &PGError{Code: SQLStateInvalidParameter, Message: fmt.Sprintf("invalid binary int4 length %d", len(data))}
		}
		return int64(int32(binary.BigEndian.Uint32(data))), nil
	case OIDOID:
		if len(data) != 4 {
			return nil, &PGError{Code: SQLStateInvalidParameter, Message: fmt.Sprintf("invalid binary oid length %d", len(data))}
		}
		return int64(binary.BigEndian.Uint32(data)), nil
	case OIDInt2:
		if len(data) != 2 {
			return nil, &PGError{Code: SQLStateInvalidParameter, Message: fmt.Sprintf("invalid binary int2 length %d", len(data))}
		}
		return int64(int16(binary.BigEndian.Uint16(data))), nil
	case OIDFloat8:
		if len(data) != 8 {
			return nil, &PGError{Code: SQLStateInvalidParameter, Message: fmt.Sprintf("invalid binary float8 length %d", len(data))}
		}
		return math.Float64frombits(binary.BigEndian.Uint64(data)), nil
	case OIDFloat4:
		if len(data) != 4 {
			return nil, &PGError{Code: SQLStateInvalidParameter, Message: fmt.Sprintf("invalid binary float4 length %d", len(data))}
		}
		return float64(math.Float32frombits(binary.BigEndian.Uint32(data))), nil
	case OIDBool:
		if len(data) != 1 {
			return nil, &PGError{Code: SQLStateInvalidParameter, Message: fmt.Sprintf("invalid binary bool length %d", len(data))}
		}
		return data[0] != 0, nil
	case OIDBytea:
		cp := make([]byte, len(data))
		copy(cp, data)
		return cp, nil
	case OIDJSONB:
		if len(data) > 0 && data[0] == 1 {
			return string(data[1:]), nil
		}
		return string(data), nil
	case OIDText, OIDVarchar, OIDJSON:
		return string(data), nil
	case OIDTimestamp, OIDTimestamptz:
		return decodePGTimestampBinary(data, oid)
	case OIDDate:
		return decodePGDateBinary(data)
	case OIDUUID:
		if len(data) != 16 {
			return nil, &PGError{Code: SQLStateInvalidTextRepr, Message: fmt.Sprintf("invalid binary uuid length %d", len(data))}
		}
		var u [16]byte
		copy(u[:], data)
		return query.FormatUUIDBytes(u), nil
	default:
		// Unspecified OID in binary format: preserve raw bytes copy.
		cp := make([]byte, len(data))
		copy(cp, data)
		return cp, nil
	}
}

func decodePGTimestampBinary(data []byte, oid uint32) (string, error) {
	typeName := "timestamp"
	if oid == OIDTimestamptz {
		typeName = "timestamptz"
	}
	if len(data) != 8 {
		return "", &PGError{Code: SQLStateInvalidParameter, Message: fmt.Sprintf("invalid binary %s length %d", typeName, len(data))}
	}
	micros := int64(binary.BigEndian.Uint64(data))
	if micros == math.MinInt64 || micros == math.MaxInt64 {
		return "", &PGError{Code: SQLStateFeatureNotSupported, Message: fmt.Sprintf("binary %s infinity is not supported", typeName)}
	}
	sec := micros / 1_000_000
	rem := micros % 1_000_000
	if rem < 0 {
		sec--
		rem += 1_000_000
	}
	t := time.Unix(pgEpochUnixSec+sec, rem*1000).UTC()
	return query.FormatPGTimestampW7(t, oid == OIDTimestamptz), nil
}

func decodePGDateBinary(data []byte) (string, error) {
	if len(data) != 4 {
		return "", &PGError{Code: SQLStateInvalidParameter, Message: fmt.Sprintf("invalid binary date length %d", len(data))}
	}
	days := int32(binary.BigEndian.Uint32(data))
	if days == math.MinInt32 || days == math.MaxInt32 {
		return "", &PGError{Code: SQLStateFeatureNotSupported, Message: "binary date infinity is not supported"}
	}
	t := time.Unix((pgEpochUnixDays+int64(days))*86400, 0).UTC()
	return t.Format("2006-01-02"), nil
}

var emptyNonNilBytes = []byte{}

// decodeParamValue decodes a PG Bind parameter directly into a typed
// tdbsql.ParamValue without boxing into any. Any string or bytea payload bytes
// are copied into arena (away from the reusable wire read buffer) and the
// updated arena slice is returned.
func decodeParamValue(data []byte, isNull bool, oid uint32, format int16, arena []byte) (tdbsql.ParamValue, []byte, error) {
	if isNull {
		return tdbsql.ParamValue{Val: query.NullValue()}, arena, nil
	}
	if format == FormatBinary {
		return decodeParamValueBinary(data, oid, arena)
	}
	return decodeParamValueText(data, oid, arena)
}

func appendArenaCopy(arena, src []byte) ([]byte, []byte) {
	if len(src) == 0 {
		return arena, nil
	}
	start := len(arena)
	arena = append(arena, src...)
	return arena, arena[start:len(arena):len(arena)]
}

func decodeParamValueBinary(data []byte, oid uint32, arena []byte) (tdbsql.ParamValue, []byte, error) {
	switch oid {
	case OIDInt8:
		if len(data) != 8 {
			return tdbsql.ParamValue{}, arena, &PGError{Code: SQLStateInvalidParameter, Message: fmt.Sprintf("invalid binary int8 length %d", len(data))}
		}
		return tdbsql.ParamValue{Val: query.Int64Value(int64(binary.BigEndian.Uint64(data)))}, arena, nil
	case OIDInt4:
		if len(data) != 4 {
			return tdbsql.ParamValue{}, arena, &PGError{Code: SQLStateInvalidParameter, Message: fmt.Sprintf("invalid binary int4 length %d", len(data))}
		}
		return tdbsql.ParamValue{Val: query.Int64Value(int64(int32(binary.BigEndian.Uint32(data))))}, arena, nil
	case OIDOID:
		if len(data) != 4 {
			return tdbsql.ParamValue{}, arena, &PGError{Code: SQLStateInvalidParameter, Message: fmt.Sprintf("invalid binary oid length %d", len(data))}
		}
		return tdbsql.ParamValue{Val: query.Int64Value(int64(binary.BigEndian.Uint32(data)))}, arena, nil
	case OIDInt2:
		if len(data) != 2 {
			return tdbsql.ParamValue{}, arena, &PGError{Code: SQLStateInvalidParameter, Message: fmt.Sprintf("invalid binary int2 length %d", len(data))}
		}
		return tdbsql.ParamValue{Val: query.Int64Value(int64(int16(binary.BigEndian.Uint16(data))))}, arena, nil
	case OIDFloat8:
		if len(data) != 8 {
			return tdbsql.ParamValue{}, arena, &PGError{Code: SQLStateInvalidParameter, Message: fmt.Sprintf("invalid binary float8 length %d", len(data))}
		}
		return tdbsql.ParamValue{Val: query.Float64Value(math.Float64frombits(binary.BigEndian.Uint64(data)))}, arena, nil
	case OIDFloat4:
		if len(data) != 4 {
			return tdbsql.ParamValue{}, arena, &PGError{Code: SQLStateInvalidParameter, Message: fmt.Sprintf("invalid binary float4 length %d", len(data))}
		}
		return tdbsql.ParamValue{Val: query.Float64Value(float64(math.Float32frombits(binary.BigEndian.Uint32(data))))}, arena, nil
	case OIDBool:
		if len(data) != 1 {
			return tdbsql.ParamValue{}, arena, &PGError{Code: SQLStateInvalidParameter, Message: fmt.Sprintf("invalid binary bool length %d", len(data))}
		}
		return tdbsql.ParamValue{Val: query.BoolValue(data[0] != 0)}, arena, nil
	case OIDBytea:
		if len(data) == 0 {
			return tdbsql.ParamValue{Val: query.BytesValue(emptyNonNilBytes)}, arena, nil
		}
		var cp []byte
		arena, cp = appendArenaCopy(arena, data)
		return tdbsql.ParamValue{Val: query.BytesValue(cp)}, arena, nil
	case OIDJSONB:
		if len(data) > 0 && data[0] == 1 {
			data = data[1:]
		}
		var cp []byte
		arena, cp = appendArenaCopy(arena, data)
		return tdbsql.ParamValue{Val: query.StringBytesValue(cp)}, arena, nil
	case OIDText, OIDVarchar, OIDJSON:
		var cp []byte
		arena, cp = appendArenaCopy(arena, data)
		return tdbsql.ParamValue{Val: query.StringBytesValue(cp)}, arena, nil
	case OIDTimestamp, OIDTimestamptz:
		s, err := decodePGTimestampBinary(data, oid)
		if err != nil {
			return tdbsql.ParamValue{}, arena, err
		}
		var cp []byte
		arena, cp = appendArenaCopy(arena, []byte(s))
		return tdbsql.ParamValue{Val: query.StringBytesValue(cp)}, arena, nil
	case OIDDate:
		s, err := decodePGDateBinary(data)
		if err != nil {
			return tdbsql.ParamValue{}, arena, err
		}
		var cp []byte
		arena, cp = appendArenaCopy(arena, []byte(s))
		return tdbsql.ParamValue{Val: query.StringBytesValue(cp)}, arena, nil
	case OIDUUID:
		if len(data) != 16 {
			return tdbsql.ParamValue{}, arena, &PGError{Code: SQLStateInvalidTextRepr, Message: fmt.Sprintf("invalid binary uuid length %d", len(data))}
		}
		var u [16]byte
		copy(u[:], data)
		var cp []byte
		arena, cp = appendArenaCopy(arena, []byte(query.FormatUUIDBytes(u)))
		return tdbsql.ParamValue{Val: query.StringBytesValue(cp)}, arena, nil
	default:
		if len(data) == 0 {
			return tdbsql.ParamValue{Val: query.BytesValue(emptyNonNilBytes)}, arena, nil
		}
		var cp []byte
		arena, cp = appendArenaCopy(arena, data)
		return tdbsql.ParamValue{Val: query.BytesValue(cp)}, arena, nil
	}
}

func decodeParamValueText(data []byte, oid uint32, arena []byte) (tdbsql.ParamValue, []byte, error) {
	switch oid {
	case OIDInt2:
		if v, ok := parseIntBytes(data, 16); ok {
			return tdbsql.ParamValue{Val: query.Int64Value(v)}, arena, nil
		}
		s := string(data)
		v, err := strconv.ParseInt(strings.TrimSpace(s), 10, 16)
		if err != nil {
			return tdbsql.ParamValue{}, arena, &PGError{Code: SQLStateInvalidTextRepr, Message: fmt.Sprintf("invalid input syntax for type smallint: %q", s)}
		}
		return tdbsql.ParamValue{Val: query.Int64Value(v)}, arena, nil
	case OIDInt4:
		if v, ok := parseIntBytes(data, 32); ok {
			return tdbsql.ParamValue{Val: query.Int64Value(v)}, arena, nil
		}
		s := string(data)
		v, err := strconv.ParseInt(strings.TrimSpace(s), 10, 32)
		if err != nil {
			return tdbsql.ParamValue{}, arena, &PGError{Code: SQLStateInvalidTextRepr, Message: fmt.Sprintf("invalid input syntax for type integer: %q", s)}
		}
		return tdbsql.ParamValue{Val: query.Int64Value(v)}, arena, nil
	case OIDOID:
		v, err := parseOIDOIDText(string(data))
		if err != nil {
			return tdbsql.ParamValue{}, arena, err
		}
		return tdbsql.ParamValue{Val: query.Int64Value(v)}, arena, nil
	case OIDInt8:
		if v, ok := parseIntBytes(data, 64); ok {
			return tdbsql.ParamValue{Val: query.Int64Value(v)}, arena, nil
		}
		s := string(data)
		v, err := strconv.ParseInt(strings.TrimSpace(s), 10, 64)
		if err != nil {
			return tdbsql.ParamValue{}, arena, &PGError{Code: SQLStateInvalidTextRepr, Message: fmt.Sprintf("invalid input syntax for type bigint: %q", s)}
		}
		return tdbsql.ParamValue{Val: query.Int64Value(v)}, arena, nil
	case OIDFloat8, OIDFloat4:
		v, err := parsePGFloatText(data, oid)
		if err != nil {
			return tdbsql.ParamValue{}, arena, err
		}
		return tdbsql.ParamValue{Val: query.Float64Value(v)}, arena, nil
	case OIDBool:
		if b, ok := parsePGBoolBytes(data); ok {
			return tdbsql.ParamValue{Val: query.BoolValue(b)}, arena, nil
		}
		s := string(data)
		b, ok := parsePGBool(s)
		if !ok {
			return tdbsql.ParamValue{}, arena, &PGError{Code: SQLStateInvalidTextRepr, Message: fmt.Sprintf("invalid input syntax for type boolean: %q", s)}
		}
		return tdbsql.ParamValue{Val: query.BoolValue(b)}, arena, nil
	case OIDUUID:
		s := string(data)
		norm, ok := query.NormalizeUUID(s)
		if !ok {
			return tdbsql.ParamValue{}, arena, &PGError{Code: SQLStateInvalidTextRepr, Message: fmt.Sprintf("invalid input syntax for type uuid: %q", s)}
		}
		var cp []byte
		arena, cp = appendArenaCopy(arena, []byte(norm))
		return tdbsql.ParamValue{Val: query.StringBytesValue(cp)}, arena, nil
	case OIDBytea:
		var out []byte
		var err error
		arena, out, err = decodePGByteaTextInto(arena, data)
		if err != nil {
			return tdbsql.ParamValue{}, arena, &PGError{Code: SQLStateInvalidTextRepr, Message: err.Error()}
		}
		if len(out) == 0 {
			out = emptyNonNilBytes
		}
		return tdbsql.ParamValue{Val: query.BytesValue(out)}, arena, nil
	default:
		var cp []byte
		arena, cp = appendArenaCopy(arena, data)
		return tdbsql.ParamValue{Val: query.StringBytesValue(cp)}, arena, nil
	}
}

func parseOIDOIDText(s string) (int64, error) {
	v, err := strconv.ParseInt(strings.TrimSpace(s), 10, 64)
	if err != nil {
		if errors.Is(err, strconv.ErrRange) {
			return 0, &PGError{Code: "22003", Message: fmt.Sprintf("value %q is out of range for type oid", s)}
		}
		return 0, &PGError{Code: SQLStateInvalidTextRepr, Message: fmt.Sprintf("invalid input syntax for type oid: %q", s)}
	}
	if v < 0 || v > math.MaxUint32 {
		return 0, &PGError{Code: "22003", Message: fmt.Sprintf("value %q is out of range for type oid", s)}
	}
	return v, nil
}

func floatStringHasNonZeroMantissa(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c == 'e' || c == 'E' {
			break
		}
		if c >= '1' && c <= '9' {
			return true
		}
	}
	return false
}

func parsePGFloatText(data []byte, oid uint32) (float64, error) {
	s := string(data)
	trimmed := strings.TrimSpace(s)
	bitSize := 64
	typeName := "double precision"
	if oid == OIDFloat4 {
		bitSize = 32
		typeName = "real"
	}
	v, err := strconv.ParseFloat(trimmed, bitSize)
	if err != nil {
		if errors.Is(err, strconv.ErrRange) {
			return 0, &PGError{Code: "22003", Message: fmt.Sprintf("value %q is out of range for type %s", s, typeName)}
		}
		return 0, &PGError{Code: SQLStateInvalidTextRepr, Message: fmt.Sprintf("invalid input syntax for type %s: %q", typeName, s)}
	}
	if ((oid == OIDFloat4 && float32(v) == 0) || (oid == OIDFloat8 && v == 0)) && floatStringHasNonZeroMantissa(trimmed) {
		return 0, &PGError{Code: "22003", Message: fmt.Sprintf("value %q is out of range for type %s", s, typeName)}
	}
	return v, nil
}

func decodeParamText(data []byte, oid uint32) (any, error) {
	switch oid {
	case OIDInt2:
		if v, ok := parseIntBytes(data, 16); ok {
			return v, nil
		}
		s := string(data)
		v, err := strconv.ParseInt(strings.TrimSpace(s), 10, 16)
		if err != nil {
			return nil, &PGError{Code: SQLStateInvalidTextRepr, Message: fmt.Sprintf("invalid input syntax for type smallint: %q", s)}
		}
		return v, nil
	case OIDInt4:
		if v, ok := parseIntBytes(data, 32); ok {
			return v, nil
		}
		s := string(data)
		v, err := strconv.ParseInt(strings.TrimSpace(s), 10, 32)
		if err != nil {
			if errors.Is(err, strconv.ErrRange) {
				return nil, &PGError{Code: "22003", Message: fmt.Sprintf("value %q is out of range for type integer", s)}
			}
			return nil, &PGError{Code: SQLStateInvalidTextRepr, Message: fmt.Sprintf("invalid input syntax for type integer: %q", s)}
		}
		return v, nil
	case OIDOID:
		return parseOIDOIDText(string(data))
	case OIDInt8:
		if v, ok := parseIntBytes(data, 64); ok {
			return v, nil
		}
		s := string(data)
		v, err := strconv.ParseInt(strings.TrimSpace(s), 10, 64)
		if err != nil {
			if errors.Is(err, strconv.ErrRange) {
				return nil, &PGError{Code: "22003", Message: fmt.Sprintf("value %q is out of range for type bigint", s)}
			}
			return nil, &PGError{Code: SQLStateInvalidTextRepr, Message: fmt.Sprintf("invalid input syntax for type bigint: %q", s)}
		}
		return v, nil
	case OIDFloat4, OIDFloat8:
		return parsePGFloatText(data, oid)
	case OIDBool:
		if b, ok := parsePGBoolBytes(data); ok {
			return b, nil
		}
		s := string(data)
		b, ok := parsePGBool(s)
		if !ok {
			return nil, &PGError{Code: SQLStateInvalidTextRepr, Message: fmt.Sprintf("invalid input syntax for type boolean: %q", s)}
		}
		return b, nil
	case OIDUUID:
		s := string(data)
		norm, ok := query.NormalizeUUID(s)
		if !ok {
			return nil, &PGError{Code: SQLStateInvalidTextRepr, Message: fmt.Sprintf("invalid input syntax for type uuid: %q", s)}
		}
		return norm, nil
	case OIDBytea:
		b, err := decodePGByteaText(data)
		if err != nil {
			return nil, &PGError{Code: SQLStateInvalidTextRepr, Message: err.Error()}
		}
		return b, nil
	default:
		return string(data), nil
	}
}

func isASCIISpace(b byte) bool {
	return b == ' ' || b == '\t' || b == '\n' || b == '\r' || b == '\v' || b == '\f'
}

func trimASCIISpaceBytes(data []byte) []byte {
	start := 0
	for start < len(data) && isASCIISpace(data[start]) {
		start++
	}
	end := len(data)
	for end > start && isASCIISpace(data[end-1]) {
		end--
	}
	return data[start:end]
}

// parseIntBytes parses a base-10 signed integer from ASCII bytes with zero
// allocations. Returns ok=false on invalid syntax, overflow, or non-ASCII
// whitespace so callers can fall back to strconv.ParseInt for exact error
// formatting.
func parseIntBytes(data []byte, bitSize int) (int64, bool) {
	b := trimASCIISpaceBytes(data)
	if len(b) == 0 {
		return 0, false
	}
	neg := false
	switch b[0] {
	case '-':
		neg = true
		b = b[1:]
	case '+':
		b = b[1:]
	}
	if len(b) == 0 {
		return 0, false
	}
	var maxMag uint64
	switch bitSize {
	case 16:
		if neg {
			maxMag = 1 << 15
		} else {
			maxMag = math.MaxInt16
		}
	case 32:
		if neg {
			maxMag = 1 << 31
		} else {
			maxMag = math.MaxInt32
		}
	case 64:
		if neg {
			maxMag = 1 << 63
		} else {
			maxMag = math.MaxInt64
		}
	default:
		return 0, false
	}
	cutoff := maxMag / 10
	var acc uint64
	for _, ch := range b {
		if ch < '0' || ch > '9' {
			return 0, false
		}
		d := uint64(ch - '0')
		if acc > cutoff {
			return 0, false
		}
		acc *= 10
		if acc > maxMag-d {
			return 0, false
		}
		acc += d
	}
	if neg {
		if acc == 1<<63 {
			return math.MinInt64, true
		}
		return -int64(acc), true
	}
	return int64(acc), true
}

func parsePGBoolBytes(data []byte) (bool, bool) {
	b := trimASCIISpaceBytes(data)
	switch len(b) {
	case 1:
		switch b[0] | 0x20 {
		case 't', 'y':
			return true, true
		case 'f', 'n':
			return false, true
		}
		if b[0] == '1' {
			return true, true
		}
		if b[0] == '0' {
			return false, true
		}
	case 2:
		if (b[0]|0x20) == 'o' && (b[1]|0x20) == 'n' {
			return true, true
		}
		if (b[0]|0x20) == 'n' && (b[1]|0x20) == 'o' {
			return false, true
		}
	case 3:
		if (b[0]|0x20) == 'y' && (b[1]|0x20) == 'e' && (b[2]|0x20) == 's' {
			return true, true
		}
		if (b[0]|0x20) == 'o' && (b[1]|0x20) == 'f' && (b[2]|0x20) == 'f' {
			return false, true
		}
	case 4:
		if (b[0]|0x20) == 't' && (b[1]|0x20) == 'r' && (b[2]|0x20) == 'u' && (b[3]|0x20) == 'e' {
			return true, true
		}
	case 5:
		if (b[0]|0x20) == 'f' && (b[1]|0x20) == 'a' && (b[2]|0x20) == 'l' && (b[3]|0x20) == 's' && (b[4]|0x20) == 'e' {
			return false, true
		}
	}
	return false, false
}

func parsePGBool(s string) (bool, bool) {
	return query.ParsePGBool(s)
}

// decodePGByteaTextInto decodes PostgreSQL bytea text input directly into dst.
func decodePGByteaTextInto(dst, data []byte) ([]byte, []byte, error) {
	start := len(dst)
	if len(data) >= 2 && data[0] == '\\' && (data[1] == 'x' || data[1] == 'X') {
		hexPart := data[2:]
		if len(hexPart)%2 != 0 {
			return dst, nil, fmt.Errorf("invalid hexadecimal data: odd number of digits")
		}
		decLen := hex.DecodedLen(len(hexPart))
		if cap(dst)-start < decLen {
			grown := make([]byte, start+decLen)
			copy(grown, dst)
			dst = grown
		} else {
			dst = dst[:start+decLen]
		}
		if _, err := hex.Decode(dst[start:], hexPart); err != nil {
			return dst[:start], nil, fmt.Errorf("invalid hexadecimal data: %w", err)
		}
		return dst, dst[start:len(dst):len(dst)], nil
	}
	for i := 0; i < len(data); i++ {
		if data[i] != '\\' {
			dst = append(dst, data[i])
			continue
		}
		if i+1 >= len(data) {
			return dst[:start], nil, fmt.Errorf("invalid bytea escape sequence at end of input")
		}
		if data[i+1] == '\\' {
			dst = append(dst, '\\')
			i++
			continue
		}
		if i+3 < len(data) &&
			data[i+1] >= '0' && data[i+1] <= '3' &&
			isOctal(data[i+2]) && isOctal(data[i+3]) {
			v := (data[i+1]-'0')*64 + (data[i+2]-'0')*8 + (data[i+3] - '0')
			dst = append(dst, v)
			i += 3
			continue
		}
		return dst[:start], nil, fmt.Errorf("invalid input syntax for type bytea")
	}
	return dst, dst[start:len(dst):len(dst)], nil
}

// decodePGByteaText decodes PostgreSQL bytea text input (hex `\x...` or escape/plain format).
func decodePGByteaText(data []byte) ([]byte, error) {
	if len(data) == 0 {
		return []byte{}, nil
	}
	_, out, err := decodePGByteaTextInto(make([]byte, 0, len(data)), data)
	return out, err
}

func isOctal(b byte) bool {
	return b >= '0' && b <= '7'
}

func indexByte(b []byte, c byte) int {
	for i, x := range b {
		if x == c {
			return i
		}
	}
	return -1
}

// readCStringBytes extracts a NUL-terminated byte slice from payload starting
// at off without allocating a string copy. The returned slice aliases payload.
func readCStringBytes(payload []byte, off int) ([]byte, int, error) {
	if off > len(payload) {
		return nil, off, &PGError{Code: SQLStateProtocolViolation, Message: "unexpected end of message"}
	}
	idx := indexByte(payload[off:], 0)
	if idx < 0 {
		return nil, off, &PGError{Code: SQLStateProtocolViolation, Message: "unterminated string in message"}
	}
	return payload[off : off+idx], off + idx + 1, nil
}

// readCString extracts a NUL-terminated string from payload starting at off.
func readCString(payload []byte, off int) (string, int, error) {
	b, next, err := readCStringBytes(payload, off)
	if err != nil {
		return "", off, err
	}
	if len(b) == 0 {
		return "", next, nil
	}
	return string(b), next, nil
}
