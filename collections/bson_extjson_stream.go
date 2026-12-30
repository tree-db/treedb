package collections

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"strconv"
	"time"
	"unicode/utf8"
	"unsafe"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

// BSONCoreValueRelaxedExtJSONLen computes the exact relaxed Extended JSON byte
// length for v with zero heap allocations on flat values, returning
// ErrIndexedRawDocBudgetExceeded as soon as the running length exceeds
// maxBytes (when maxBytes >= 0).
func BSONCoreValueRelaxedExtJSONLen(v bsoncore.Value, maxBytes int64) (int64, error) {
	return bsonCoreValueExtJSONLenMode(v, maxBytes, false)
}

// AppendBSONCoreValueRelaxedExtJSON appends relaxed Extended JSON for v directly
// into dst without allocating an intermediate document wrapper or internal
// encoder buffer, rejecting if output would exceed maxBytes (when maxBytes >= 0).
func AppendBSONCoreValueRelaxedExtJSON(dst []byte, v bsoncore.Value, maxBytes int64) ([]byte, error) {
	return appendBSONCoreValueExtJSONWithMaxBytesMode(dst, v, maxBytes, false)
}

func byteSlicesOverlap(a, b []byte) bool {
	if len(a) == 0 || len(b) == 0 {
		return false
	}
	aStart := uintptr(unsafe.Pointer(unsafe.SliceData(a)))
	aEnd := aStart + uintptr(len(a))
	bStart := uintptr(unsafe.Pointer(unsafe.SliceData(b)))
	bEnd := bStart + uintptr(len(b))
	return aStart < bEnd && bStart < aEnd
}

func prepareDisjointExtJSONDst(dst []byte, src []byte, exactLen int64) []byte {
	start := len(dst)
	need := start + int(exactLen)
	if cap(dst) < need {
		buf := make([]byte, start, need)
		copy(buf, dst)
		return buf
	}
	// Check whether the destination write range overlaps the BSON input.
	// If so, allocate a separate output buffer so encoding never clobbers src.
	writeWindow := dst[start:need]
	if byteSlicesOverlap(writeWindow, src) {
		buf := make([]byte, start, need)
		copy(buf, dst)
		return buf
	}
	return dst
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
	dst = prepareDisjointExtJSONDst(dst, []byte(raw), exactLen)
	em := bsonExtJSONEmitter{
		buf:       dst,
		start:     start,
		limit:     exactLen,
		canonical: canonical,
	}
	if err := em.emitDocumentIterative([]byte(raw)); err != nil {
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
	dst = prepareDisjointExtJSONDst(dst, v.Data, exactLen)
	em := bsonExtJSONEmitter{
		buf:       dst,
		start:     start,
		limit:     exactLen,
		canonical: canonical,
	}
	if err := em.emitValueIterative(v); err != nil {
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
	if err := em.emitDocumentIterative(raw); err != nil {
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
	if err := em.emitValueIterative(v); err != nil {
		return 0, err
	}
	return em.total, nil
}

type bsonExtJSONFrame struct {
	body       []byte
	closeByte  byte
	isArray    bool
	first      bool
	extraClose byte
}

// bsonExtJSONEmitter streams MongoDB Extended JSON v2 directly from bsoncore
// bytes without any internal full-document buffer or recursion depth cutoff.
// In countOnly mode it computes the exact byte length without copying string
// payloads.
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
	if e.total >= e.limit {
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

var utf8ReplacementBytes = []byte(`\ufffd`)

func (e *bsonExtJSONEmitter) writeJSONByteEscaped(b byte) error {
	const hexDigits = "0123456789abcdef"
	switch b {
	case '"':
		return e.writeString(`\"`)
	case '\\':
		return e.writeString(`\\`)
	case '\b':
		return e.writeString(`\b`)
	case '\f':
		return e.writeString(`\f`)
	case '\n':
		return e.writeString(`\n`)
	case '\r':
		return e.writeString(`\r`)
	case '\t':
		return e.writeString(`\t`)
	default:
		if b < 0x20 {
			esc := [6]byte{'\\', 'u', '0', '0', hexDigits[b>>4], hexDigits[b&0x0f]}
			return e.writeBytes(esc[:])
		}
		if b >= utf8.RuneSelf {
			return e.writeBytes(utf8ReplacementBytes)
		}
		return e.writeByte(b)
	}
}

func (e *bsonExtJSONEmitter) writeJSONStringBytes(s []byte) error {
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
				if err := e.writeBytes(s[segStart:i]); err != nil {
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
		r, size := utf8.DecodeRune(s[i:])
		if r == utf8.RuneError && size == 1 {
			if segStart < i {
				if err := e.writeBytes(s[segStart:i]); err != nil {
					return err
				}
			}
			if err := e.writeBytes(utf8ReplacementBytes); err != nil {
				return err
			}
			i++
			segStart = i
			continue
		}
		if r == '\u2028' || r == '\u2029' {
			if segStart < i {
				if err := e.writeBytes(s[segStart:i]); err != nil {
					return err
				}
			}
			if r == '\u2028' {
				if err := e.writeString(`\u2028`); err != nil {
					return err
				}
			} else {
				if err := e.writeString(`\u2029`); err != nil {
					return err
				}
			}
			i += size
			segStart = i
			continue
		}
		i += size
	}
	if segStart < len(s) {
		if err := e.writeBytes(s[segStart:]); err != nil {
			return err
		}
	}
	return e.writeByte('"')
}

// writeRegexOptionsBytes sorts BSON regex option bytes using a fixed-size
// stack histogram (zero heap allocation regardless of input size) and checks
// budget before scanning.
func (e *bsonExtJSONEmitter) writeRegexOptionsBytes(opts []byte) error {
	// Even unescaped, quoted options require at least len(opts)+2 bytes.
	if int64(len(opts))+2 > e.limit-e.total {
		return ErrIndexedRawDocBudgetExceeded
	}
	if len(opts) <= 1 {
		return e.writeJSONStringBytes(opts)
	}
	var counts [256]int
	for _, b := range opts {
		counts[b]++
	}
	if err := e.writeByte('"'); err != nil {
		return err
	}
	for b := 0; b < 256; b++ {
		c := counts[b]
		if c == 0 {
			continue
		}
		for k := 0; k < c; k++ {
			if err := e.writeJSONByteEscaped(byte(b)); err != nil {
				return err
			}
		}
	}
	return e.writeByte('"')
}

func bsonCoreStringBytes(data []byte) ([]byte, bool) {
	if len(data) < 5 {
		return nil, false
	}
	n32 := binary.LittleEndian.Uint32(data[:4])
	if n32 == 0 || n32 > uint32(len(data)-4) {
		return nil, false
	}
	n := int(n32)
	if data[4+n-1] != 0 {
		return nil, false
	}
	return data[4 : 4+n-1], true
}

func bsonCoreCStringBytes(data []byte) (cstr []byte, rem []byte, ok bool) {
	idx := bytes.IndexByte(data, 0)
	if idx < 0 {
		return nil, nil, false
	}
	return data[:idx], data[idx+1:], true
}

func bsonCoreRegexBytes(data []byte) (pat, opts []byte, ok bool) {
	pat, rem, ok := bsonCoreCStringBytes(data)
	if !ok {
		return nil, nil, false
	}
	opts, _, ok = bsonCoreCStringBytes(rem)
	if !ok {
		return nil, nil, false
	}
	return pat, opts, true
}

func bsonCoreDBPointerBytes(data []byte) (ns []byte, oid [12]byte, ok bool) {
	if len(data) < 5+12 {
		return nil, oid, false
	}
	n32 := binary.LittleEndian.Uint32(data[:4])
	if n32 == 0 || uint64(4)+uint64(n32)+12 > uint64(len(data)) {
		return nil, oid, false
	}
	n := int(n32)
	if data[4+n-1] != 0 {
		return nil, oid, false
	}
	copy(oid[:], data[4+n:4+n+12])
	return data[4 : 4+n-1], oid, true
}

func bsonCoreCodeWithScopeBytes(data []byte) (code []byte, scope []byte, ok bool) {
	if len(data) < 4+5+5 {
		return nil, nil, false
	}
	totalLen := binary.LittleEndian.Uint32(data[:4])
	if totalLen < 14 || totalLen > uint32(len(data)) {
		return nil, nil, false
	}
	body := data[4:totalLen]
	codeLen := binary.LittleEndian.Uint32(body[:4])
	if codeLen == 0 || uint64(4)+uint64(codeLen)+5 > uint64(len(body)) {
		return nil, nil, false
	}
	n := int(codeLen)
	if body[4+n-1] != 0 {
		return nil, nil, false
	}
	code = body[4 : 4+n-1]
	scopeRaw := body[4+n:]
	scopeLen := binary.LittleEndian.Uint32(scopeRaw[:4])
	if scopeLen < 5 || scopeLen > uint32(len(scopeRaw)) || scopeRaw[scopeLen-1] != 0 {
		return nil, nil, false
	}
	return code, scopeRaw[:scopeLen], true
}

func (e *bsonExtJSONEmitter) pushContainer(stack []bsonExtJSONFrame, raw []byte, isArray bool, extraClose byte) ([]bsonExtJSONFrame, error) {
	if len(raw) < 5 {
		if isArray {
			return stack, errors.New("collections: invalid BSON array")
		}
		return stack, errors.New("collections: invalid BSON document")
	}
	docLen := int(binary.LittleEndian.Uint32(raw[:4]))
	if docLen < 5 || docLen > len(raw) || raw[docLen-1] != 0 {
		if isArray {
			return stack, errors.New("collections: invalid BSON array length")
		}
		return stack, errors.New("collections: invalid BSON document length")
	}
	openByte := byte('{')
	closeByte := byte('}')
	if isArray {
		openByte = '['
		closeByte = ']'
	}
	if err := e.writeByte(openByte); err != nil {
		return stack, err
	}
	// Every open frame must eventually write at least its closing delimiter;
	// fail closed before growing the stack past what can fit in e.limit.
	pendingCloses := int64(len(stack) + 1)
	if extraClose != 0 {
		pendingCloses++
	}
	if pendingCloses > e.limit-e.total {
		return stack, ErrIndexedRawDocBudgetExceeded
	}
	stack = append(stack, bsonExtJSONFrame{
		body:       raw[4 : docLen-1],
		closeByte:  closeByte,
		isArray:    isArray,
		first:      true,
		extraClose: extraClose,
	})
	return stack, nil
}

func (e *bsonExtJSONEmitter) emitDocumentIterative(raw []byte) error {
	var stackBuf [16]bsonExtJSONFrame
	stack, err := e.pushContainer(stackBuf[:0], raw, false, 0)
	if err != nil {
		return err
	}
	return e.drainStack(stack)
}

func (e *bsonExtJSONEmitter) emitValueIterative(v bsoncore.Value) error {
	var stackBuf [16]bsonExtJSONFrame
	stack, err := e.emitOneValue(stackBuf[:0], v)
	if err != nil {
		return err
	}
	return e.drainStack(stack)
}

func (e *bsonExtJSONEmitter) drainStack(stack []bsonExtJSONFrame) error {
	for len(stack) > 0 {
		top := &stack[len(stack)-1]
		if len(top.body) == 0 {
			closeByte := top.closeByte
			extraClose := top.extraClose
			stack = stack[:len(stack)-1]
			if err := e.writeByte(closeByte); err != nil {
				return err
			}
			if extraClose != 0 {
				if err := e.writeByte(extraClose); err != nil {
					return err
				}
			}
			continue
		}
		el, rest, ok := bsoncore.ReadElement(top.body)
		if !ok {
			if top.isArray {
				return errors.New("collections: invalid BSON array element")
			}
			return errors.New("collections: invalid BSON document element")
		}
		top.body = rest
		if !top.first {
			if err := e.writeByte(','); err != nil {
				return err
			}
		}
		top.first = false
		if !top.isArray {
			if err := e.writeJSONStringBytes(el.KeyBytes()); err != nil {
				return err
			}
			if err := e.writeByte(':'); err != nil {
				return err
			}
		}
		var err error
		stack, err = e.emitOneValue(stack, el.Value())
		if err != nil {
			return err
		}
	}
	return nil
}

func appendBSONFloatString(dst []byte, f float64) []byte {
	dst = strconv.AppendFloat(dst, f, 'G', -1, 64)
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

func (e *bsonExtJSONEmitter) emitOneValue(stack []bsonExtJSONFrame, v bsoncore.Value) ([]bsonExtJSONFrame, error) {
	switch v.Type {
	case bsoncore.TypeEmbeddedDocument:
		sub, ok := v.DocumentOK()
		if !ok {
			return stack, errors.New("collections: invalid BSON embedded document")
		}
		return e.pushContainer(stack, sub, false, 0)

	case bsoncore.TypeArray:
		arr, ok := v.ArrayOK()
		if !ok {
			return stack, errors.New("collections: invalid BSON array")
		}
		return e.pushContainer(stack, arr, true, 0)

	case bsoncore.TypeCodeWithScope:
		code, scope, ok := bsonCoreCodeWithScopeBytes(v.Data)
		if !ok {
			return stack, errors.New("collections: invalid BSON codeWithScope")
		}
		if err := e.writeString(`{"$code":`); err != nil {
			return stack, err
		}
		if err := e.writeJSONStringBytes(code); err != nil {
			return stack, err
		}
		if err := e.writeString(`,"$scope":`); err != nil {
			return stack, err
		}
		return e.pushContainer(stack, scope, false, '}')
	}
	return stack, e.emitScalarValue(v)
}

func (e *bsonExtJSONEmitter) emitScalarValue(v bsoncore.Value) error {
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
		s, ok := bsonCoreStringBytes(v.Data)
		if !ok {
			return errors.New("collections: invalid BSON string")
		}
		return e.writeJSONStringBytes(s)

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
		pat, opts, ok := bsonCoreRegexBytes(v.Data)
		if !ok {
			return errors.New("collections: invalid BSON regex")
		}
		if err := e.writeString(`{"$regularExpression":{"pattern":`); err != nil {
			return err
		}
		if err := e.writeJSONStringBytes(pat); err != nil {
			return err
		}
		if err := e.writeString(`,"options":`); err != nil {
			return err
		}
		if err := e.writeRegexOptionsBytes(opts); err != nil {
			return err
		}
		return e.writeString(`}}`)

	case bsoncore.TypeDBPointer:
		ns, oid, ok := bsonCoreDBPointerBytes(v.Data)
		if !ok {
			return errors.New("collections: invalid BSON DBPointer")
		}
		if err := e.writeString(`{"$dbPointer":{"$ref":`); err != nil {
			return err
		}
		if err := e.writeJSONStringBytes(ns); err != nil {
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
		js, ok := bsonCoreStringBytes(v.Data)
		if !ok {
			return errors.New("collections: invalid BSON JavaScript")
		}
		if err := e.writeString(`{"$code":`); err != nil {
			return err
		}
		if err := e.writeJSONStringBytes(js); err != nil {
			return err
		}
		return e.writeByte('}')

	case bsoncore.TypeSymbol:
		sym, ok := bsonCoreStringBytes(v.Data)
		if !ok {
			return errors.New("collections: invalid BSON symbol")
		}
		if err := e.writeString(`{"$symbol":`); err != nil {
			return err
		}
		if err := e.writeJSONStringBytes(sym); err != nil {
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
