package collections

import (
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"sort"
	"strconv"
	"time"
	"unicode/utf8"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

const maxBSONExtJSONDepth = 256

// BSONCoreValueRelaxedExtJSONLen computes the exact relaxed Extended JSON byte
// length for v with zero heap allocations, returning ErrIndexedRawDocBudgetExceeded
// as soon as the running length exceeds maxBytes (when maxBytes >= 0).
func BSONCoreValueRelaxedExtJSONLen(v bsoncore.Value, maxBytes int64) (int64, error) {
	return bsonCoreValueExtJSONLenMode(v, maxBytes, false)
}

// AppendBSONCoreValueRelaxedExtJSON appends relaxed Extended JSON for v directly
// into dst without allocating an intermediate document wrapper or internal
// encoder buffer, rejecting if output would exceed maxBytes (when maxBytes >= 0).
func AppendBSONCoreValueRelaxedExtJSON(dst []byte, v bsoncore.Value, maxBytes int64) ([]byte, error) {
	return appendBSONCoreValueExtJSONWithMaxBytesMode(dst, v, maxBytes, false)
}

func appendBSONCoreDocExtJSONWithMaxBytesMode(dst []byte, raw bson.Raw, maxBytes int64, canonical bool) ([]byte, error) {
	if maxBytes < 0 {
		return nil, ErrIndexedRawDocBudgetExceeded
	}
	exactLen, err := bsonCoreDocExtJSONLenMode([]byte(raw), maxBytes, canonical)
	if err != nil {
		return nil, err
	}
	if exactLen > maxBytes || exactLen > int64(math.MaxInt-len(dst)) {
		return nil, ErrIndexedRawDocBudgetExceeded
	}
	start := len(dst)
	need := start + int(exactLen)
	if cap(dst) < need {
		buf := make([]byte, start, need)
		copy(buf, dst)
		dst = buf
	}
	em := bsonExtJSONEmitter{
		buf:       dst,
		start:     start,
		limit:     exactLen,
		canonical: canonical,
	}
	if err := em.emitDocument([]byte(raw), 0); err != nil {
		return nil, err
	}
	if int64(len(em.buf)-start) > maxBytes {
		return nil, ErrIndexedRawDocBudgetExceeded
	}
	return em.buf, nil
}

func appendBSONCoreValueExtJSONWithMaxBytesMode(dst []byte, v bsoncore.Value, maxBytes int64, canonical bool) ([]byte, error) {
	if maxBytes < 0 {
		return nil, ErrIndexedRawDocBudgetExceeded
	}
	exactLen, err := bsonCoreValueExtJSONLenMode(v, maxBytes, canonical)
	if err != nil {
		return nil, err
	}
	if exactLen > maxBytes || exactLen > int64(math.MaxInt-len(dst)) {
		return nil, ErrIndexedRawDocBudgetExceeded
	}
	start := len(dst)
	need := start + int(exactLen)
	if cap(dst) < need {
		buf := make([]byte, start, need)
		copy(buf, dst)
		dst = buf
	}
	em := bsonExtJSONEmitter{
		buf:       dst,
		start:     start,
		limit:     exactLen,
		canonical: canonical,
	}
	if err := em.emitValue(v, 0); err != nil {
		return nil, err
	}
	if int64(len(em.buf)-start) > maxBytes {
		return nil, ErrIndexedRawDocBudgetExceeded
	}
	return em.buf, nil
}

func bsonCoreDocExtJSONLenMode(raw []byte, maxBytes int64, canonical bool) (int64, error) {
	if maxBytes < 0 {
		return 0, ErrIndexedRawDocBudgetExceeded
	}
	em := bsonExtJSONEmitter{
		countOnly: true,
		limit:     maxBytes,
		canonical: canonical,
	}
	if err := em.emitDocument(raw, 0); err != nil {
		return 0, err
	}
	return em.total, nil
}

func bsonCoreValueExtJSONLenMode(v bsoncore.Value, maxBytes int64, canonical bool) (int64, error) {
	if maxBytes < 0 {
		return 0, ErrIndexedRawDocBudgetExceeded
	}
	em := bsonExtJSONEmitter{
		countOnly: true,
		limit:     maxBytes,
		canonical: canonical,
	}
	if err := em.emitValue(v, 0); err != nil {
		return 0, err
	}
	return em.total, nil
}

// bsonExtJSONEmitter streams MongoDB Extended JSON v2 directly from bsoncore
// bytes without any internal full-document buffer. In countOnly mode it
// computes the exact byte length with zero heap allocations.
type bsonExtJSONEmitter struct {
	buf       []byte
	start     int
	total     int64
	limit     int64
	canonical bool
	countOnly bool
	scratch   [64]byte
}

func (e *bsonExtJSONEmitter) writeByte(b byte) error {
	if e.total+1 > e.limit {
		return ErrIndexedRawDocBudgetExceeded
	}
	e.total++
	if !e.countOnly {
		e.buf = append(e.buf, b)
	}
	return nil
}

func (e *bsonExtJSONEmitter) writeString(s string) error {
	n := int64(len(s))
	if n > e.limit-e.total {
		return ErrIndexedRawDocBudgetExceeded
	}
	e.total += n
	if !e.countOnly {
		e.buf = append(e.buf, s...)
	}
	return nil
}

func (e *bsonExtJSONEmitter) writeBytes(p []byte) error {
	n := int64(len(p))
	if n > e.limit-e.total {
		return ErrIndexedRawDocBudgetExceeded
	}
	e.total += n
	if !e.countOnly {
		e.buf = append(e.buf, p...)
	}
	return nil
}

func (e *bsonExtJSONEmitter) writeJSONString(s string) error {
	if err := e.writeByte('"'); err != nil {
		return err
	}
	const hexDigits = "0123456789abcdef"
	segStart := 0
	for i := 0; i < len(s); {
		b := s[i]
		if b < utf8.RuneSelf {
			if b >= 0x20 && b != '"' && b != '\\' {
				i++
				continue
			}
			if segStart < i {
				if err := e.writeString(s[segStart:i]); err != nil {
					return err
				}
			}
			var err error
			switch b {
			case '"':
				err = e.writeString(`\"`)
			case '\\':
				err = e.writeString(`\\`)
			case '\b':
				err = e.writeString(`\b`)
			case '\f':
				err = e.writeString(`\f`)
			case '\n':
				err = e.writeString(`\n`)
			case '\r':
				err = e.writeString(`\r`)
			case '\t':
				err = e.writeString(`\t`)
			default:
				esc := [6]byte{'\\', 'u', '0', '0', hexDigits[b>>4], hexDigits[b&0x0f]}
				err = e.writeBytes(esc[:])
			}
			if err != nil {
				return err
			}
			i++
			segStart = i
			continue
		}
		_, size := utf8.DecodeRuneInString(s[i:])
		i += size
	}
	if segStart < len(s) {
		if err := e.writeString(s[segStart:]); err != nil {
			return err
		}
	}
	return e.writeByte('"')
}

func (e *bsonExtJSONEmitter) emitDocument(raw []byte, depth int) error {
	if depth > maxBSONExtJSONDepth {
		return errors.New("collections: BSON nesting depth exceeded")
	}
	if len(raw) < 5 {
		return errors.New("collections: invalid BSON document")
	}
	docLen := int(uint32(raw[0]) | uint32(raw[1])<<8 | uint32(raw[2])<<16 | uint32(raw[3])<<24)
	if docLen < 5 || docLen > len(raw) || raw[docLen-1] != 0 {
		return errors.New("collections: invalid BSON document length")
	}
	if err := e.writeByte('{'); err != nil {
		return err
	}
	body := raw[4 : docLen-1]
	first := true
	for len(body) > 0 {
		el, rest, ok := bsoncore.ReadElement(body)
		if !ok {
			return errors.New("collections: invalid BSON document element")
		}
		body = rest
		if !first {
			if err := e.writeByte(','); err != nil {
				return err
			}
		}
		first = false
		if err := e.writeJSONString(el.Key()); err != nil {
			return err
		}
		if err := e.writeByte(':'); err != nil {
			return err
		}
		if err := e.emitValue(el.Value(), depth+1); err != nil {
			return err
		}
	}
	return e.writeByte('}')
}

func (e *bsonExtJSONEmitter) emitArray(raw []byte, depth int) error {
	if depth > maxBSONExtJSONDepth {
		return errors.New("collections: BSON nesting depth exceeded")
	}
	if len(raw) < 5 {
		return errors.New("collections: invalid BSON array")
	}
	docLen := int(uint32(raw[0]) | uint32(raw[1])<<8 | uint32(raw[2])<<16 | uint32(raw[3])<<24)
	if docLen < 5 || docLen > len(raw) || raw[docLen-1] != 0 {
		return errors.New("collections: invalid BSON array length")
	}
	if err := e.writeByte('['); err != nil {
		return err
	}
	body := raw[4 : docLen-1]
	first := true
	for len(body) > 0 {
		el, rest, ok := bsoncore.ReadElement(body)
		if !ok {
			return errors.New("collections: invalid BSON array element")
		}
		body = rest
		if !first {
			if err := e.writeByte(','); err != nil {
				return err
			}
		}
		first = false
		if err := e.emitValue(el.Value(), depth+1); err != nil {
			return err
		}
	}
	return e.writeByte(']')
}

func appendBSONFloatString(dst []byte, f float64) []byte {
	dst = strconv.AppendFloat(dst, f, 'g', -1, 64)
	hasDotOrExp := false
	for _, c := range dst {
		if c == '.' || c == 'e' || c == 'E' {
			hasDotOrExp = true
			break
		}
	}
	if !hasDotOrExp {
		dst = append(dst, '.', '0')
	}
	return dst
}

func (e *bsonExtJSONEmitter) emitValue(v bsoncore.Value, depth int) error {
	switch v.Type {
	case bsoncore.TypeDouble:
		f, ok := v.DoubleOK()
		if !ok {
			return errors.New("collections: invalid BSON double")
		}
		switch {
		case math.IsNaN(f):
			return e.writeString(`{"$numberDouble":"NaN"}`)
		case math.IsInf(f, 1):
			return e.writeString(`{"$numberDouble":"Infinity"}`)
		case math.IsInf(f, -1):
			return e.writeString(`{"$numberDouble":"-Infinity"}`)
		}
		num := appendBSONFloatString(e.scratch[:0], f)
		if e.canonical {
			if err := e.writeString(`{"$numberDouble":"`); err != nil {
				return err
			}
			if err := e.writeBytes(num); err != nil {
				return err
			}
			return e.writeString(`"}`)
		}
		return e.writeBytes(num)

	case bsoncore.TypeString:
		s, ok := v.StringValueOK()
		if !ok {
			return errors.New("collections: invalid BSON string")
		}
		return e.writeJSONString(s)

	case bsoncore.TypeEmbeddedDocument:
		sub, ok := v.DocumentOK()
		if !ok {
			return errors.New("collections: invalid BSON embedded document")
		}
		return e.emitDocument(sub, depth)

	case bsoncore.TypeArray:
		arr, ok := v.ArrayOK()
		if !ok {
			return errors.New("collections: invalid BSON array")
		}
		return e.emitArray(arr, depth)

	case bsoncore.TypeBinary:
		subtype, data, ok := v.BinaryOK()
		if !ok {
			return errors.New("collections: invalid BSON binary")
		}
		if err := e.writeString(`{"$binary":{"base64":"`); err != nil {
			return err
		}
		encLen := int64(base64.StdEncoding.EncodedLen(len(data)))
		if encLen > e.limit-e.total {
			return ErrIndexedRawDocBudgetExceeded
		}
		e.total += encLen
		if !e.countOnly && encLen > 0 {
			pos := len(e.buf)
			e.buf = e.buf[:pos+int(encLen)]
			base64.StdEncoding.Encode(e.buf[pos:], data)
		}
		if err := e.writeString(`","subType":"`); err != nil {
			return err
		}
		const hexDigits = "0123456789abcdef"
		st := [2]byte{hexDigits[subtype>>4], hexDigits[subtype&0x0f]}
		if err := e.writeBytes(st[:]); err != nil {
			return err
		}
		return e.writeString(`"}}`)

	case bsoncore.TypeUndefined:
		return e.writeString(`{"$undefined":true}`)

	case bsoncore.TypeObjectID:
		oid, ok := v.ObjectIDOK()
		if !ok {
			return errors.New("collections: invalid BSON objectID")
		}
		if err := e.writeString(`{"$oid":"`); err != nil {
			return err
		}
		var hexBuf [24]byte
		hex.Encode(hexBuf[:], oid[:])
		if err := e.writeBytes(hexBuf[:]); err != nil {
			return err
		}
		return e.writeString(`"}`)

	case bsoncore.TypeBoolean:
		b, ok := v.BooleanOK()
		if !ok {
			return errors.New("collections: invalid BSON boolean")
		}
		if b {
			return e.writeString("true")
		}
		return e.writeString("false")

	case bsoncore.TypeDateTime:
		ms, ok := v.DateTimeOK()
		if !ok {
			return errors.New("collections: invalid BSON datetime")
		}
		// MongoDB relaxed Extended JSON uses ISO-8601 UTC for years [1970, 9999].
		const maxRelaxedDateMS = 253402300799999
		if !e.canonical && ms >= 0 && ms <= maxRelaxedDateMS {
			t := time.UnixMilli(ms).UTC()
			formatted := t.AppendFormat(e.scratch[:0], "2006-01-02T15:04:05.999Z")
			if err := e.writeString(`{"$date":"`); err != nil {
				return err
			}
			if err := e.writeBytes(formatted); err != nil {
				return err
			}
			return e.writeString(`"}`)
		}
		num := strconv.AppendInt(e.scratch[:0], ms, 10)
		if err := e.writeString(`{"$date":{"$numberLong":"`); err != nil {
			return err
		}
		if err := e.writeBytes(num); err != nil {
			return err
		}
		return e.writeString(`"}}`)

	case bsoncore.TypeNull:
		return e.writeString("null")

	case bsoncore.TypeRegex:
		pat, opts, ok := v.RegexOK()
		if !ok {
			return errors.New("collections: invalid BSON regex")
		}
		if err := e.writeString(`{"$regularExpression":{"pattern":`); err != nil {
			return err
		}
		if err := e.writeJSONString(pat); err != nil {
			return err
		}
		if err := e.writeString(`,"options":`); err != nil {
			return err
		}
		// Sort ASCII regex option flags without allocating for short option strings.
		if len(opts) > 1 {
			var optBuf [16]byte
			var sorted []byte
			if len(opts) <= len(optBuf) {
				sorted = append(optBuf[:0], opts...)
			} else {
				sorted = []byte(opts)
			}
			sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
			if err := e.writeJSONString(string(sorted)); err != nil {
				return err
			}
		} else {
			if err := e.writeJSONString(opts); err != nil {
				return err
			}
		}
		return e.writeString(`}}`)

	case bsoncore.TypeDBPointer:
		ns, oid, ok := v.DBPointerOK()
		if !ok {
			return errors.New("collections: invalid BSON DBPointer")
		}
		if err := e.writeString(`{"$dbPointer":{"$ref":`); err != nil {
			return err
		}
		if err := e.writeJSONString(ns); err != nil {
			return err
		}
		if err := e.writeString(`,"$id":{"$oid":"`); err != nil {
			return err
		}
		var hexBuf [24]byte
		hex.Encode(hexBuf[:], oid[:])
		if err := e.writeBytes(hexBuf[:]); err != nil {
			return err
		}
		return e.writeString(`"}}}`)

	case bsoncore.TypeJavaScript:
		js, ok := v.JavaScriptOK()
		if !ok {
			return errors.New("collections: invalid BSON JavaScript")
		}
		if err := e.writeString(`{"$code":`); err != nil {
			return err
		}
		if err := e.writeJSONString(js); err != nil {
			return err
		}
		return e.writeByte('}')

	case bsoncore.TypeSymbol:
		sym, ok := v.SymbolOK()
		if !ok {
			return errors.New("collections: invalid BSON symbol")
		}
		if err := e.writeString(`{"$symbol":`); err != nil {
			return err
		}
		if err := e.writeJSONString(sym); err != nil {
			return err
		}
		return e.writeByte('}')

	case bsoncore.TypeCodeWithScope:
		code, scope, ok := v.CodeWithScopeOK()
		if !ok {
			return errors.New("collections: invalid BSON codeWithScope")
		}
		if err := e.writeString(`{"$code":`); err != nil {
			return err
		}
		if err := e.writeJSONString(code); err != nil {
			return err
		}
		if err := e.writeString(`,"$scope":`); err != nil {
			return err
		}
		if err := e.emitDocument(scope, depth+1); err != nil {
			return err
		}
		return e.writeByte('}')

	case bsoncore.TypeInt32:
		n, ok := v.Int32OK()
		if !ok {
			return errors.New("collections: invalid BSON int32")
		}
		num := strconv.AppendInt(e.scratch[:0], int64(n), 10)
		if e.canonical {
			if err := e.writeString(`{"$numberInt":"`); err != nil {
				return err
			}
			if err := e.writeBytes(num); err != nil {
				return err
			}
			return e.writeString(`"}`)
		}
		return e.writeBytes(num)

	case bsoncore.TypeTimestamp:
		tVal, iVal, ok := v.TimestampOK()
		if !ok {
			return errors.New("collections: invalid BSON timestamp")
		}
		if err := e.writeString(`{"$timestamp":{"t":`); err != nil {
			return err
		}
		if err := e.writeBytes(strconv.AppendUint(e.scratch[:0], uint64(tVal), 10)); err != nil {
			return err
		}
		if err := e.writeString(`,"i":`); err != nil {
			return err
		}
		if err := e.writeBytes(strconv.AppendUint(e.scratch[:0], uint64(iVal), 10)); err != nil {
			return err
		}
		return e.writeString(`}}`)

	case bsoncore.TypeInt64:
		n, ok := v.Int64OK()
		if !ok {
			return errors.New("collections: invalid BSON int64")
		}
		num := strconv.AppendInt(e.scratch[:0], n, 10)
		if e.canonical {
			if err := e.writeString(`{"$numberLong":"`); err != nil {
				return err
			}
			if err := e.writeBytes(num); err != nil {
				return err
			}
			return e.writeString(`"}`)
		}
		return e.writeBytes(num)

	case bsoncore.TypeDecimal128:
		h, l, ok := v.Decimal128OK()
		if !ok {
			return errors.New("collections: invalid BSON decimal128")
		}
		d := bson.NewDecimal128(h, l)
		if err := e.writeString(`{"$numberDecimal":"`); err != nil {
			return err
		}
		if err := e.writeString(d.String()); err != nil {
			return err
		}
		return e.writeString(`"}`)

	case bsoncore.TypeMinKey:
		return e.writeString(`{"$minKey":1}`)

	case bsoncore.TypeMaxKey:
		return e.writeString(`{"$maxKey":1}`)

	default:
		return fmt.Errorf("collections: unsupported BSON type 0x%02x", byte(v.Type))
	}
}
