package query

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"math/big"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/buger/jsonparser"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
	"treedb.dev/collections"
	"treedb.dev/internal/ordinalset"
)

const lookupIndexBatchSize = 512

// streamUnnestDocument extracts array elements at spec.Path natively for JSON,
// BSON, or template-v1 (via MaterializeJSONInto) and invokes emit(elem, idx)
// for each element (or emit(NullValue(), -1) when PreserveEmpty is true and
// the array is missing, null, or empty).
func streamUnnestDocument(
	format collections.DocumentFormat,
	doc []byte,
	pathParts []string,
	literalKeys bool,
	preserveEmpty bool,
	preserveScalar bool,
	mat *collections.StoredDocumentJSONMaterializer,
	scratch *ExecutorScratch,
	emit func(elem Value, idx int64) error,
) error {
	switch format {
	case collections.DocumentFormatBSON:
		return streamUnnestBSON(doc, pathParts, literalKeys, preserveEmpty, preserveScalar, &scratch.RowArena, emit)
	case collections.DocumentFormatTemplateV1:
		if mat == nil {
			return fmt.Errorf("%w: template-v1 unnest requires JSON materializer", ErrUnsupportedPlan)
		}
		var err error
		scratch.JSONBuf, err = mat.MaterializeJSONInto(scratch.JSONBuf[:0], doc)
		if err != nil {
			return err
		}
		return streamUnnestJSON(scratch.JSONBuf, pathParts, literalKeys, preserveEmpty, preserveScalar, &scratch.RowArena, emit)
	default:
		return streamUnnestJSON(doc, pathParts, literalKeys, preserveEmpty, preserveScalar, &scratch.RowArena, emit)
	}
}

func lookupLiteralJSONObjectPath(doc []byte, keys []string) ([]byte, jsonparser.ValueType, bool) {
	if len(keys) == 0 {
		return nil, jsonparser.NotExist, false
	}
	cur := bytes.TrimLeft(doc, " \t\r\n")
	if len(cur) == 0 || cur[0] != '{' {
		return nil, jsonparser.NotExist, false
	}
	dt := jsonparser.Object
	for _, k := range keys {
		if dt == jsonparser.Array {
			var idxKey string
			if len(k) >= 3 && k[0] == '[' && k[len(k)-1] == ']' {
				idxStr := k[1 : len(k)-1]
				if u, err := strconv.ParseUint(idxStr, 10, strconv.IntSize); err == nil && u <= uint64(math.MaxInt) {
					idxKey = k
				}
			} else if isCanonicalNonNegInt(k) {
				if u, err := strconv.ParseUint(k, 10, strconv.IntSize); err == nil && u <= uint64(math.MaxInt) {
					idxKey = "[" + k + "]"
				}
			}
			if idxKey == "" {
				return nil, jsonparser.NotExist, false
			}
			nextRaw, nextType, _, err := jsonparser.Get(cur, idxKey)
			if err != nil {
				return nil, jsonparser.NotExist, false
			}
			cur = nextRaw
			dt = nextType
			continue
		}
		if dt != jsonparser.Object {
			return nil, jsonparser.NotExist, false
		}
		// jsonparser.Get interprets "[N]" as an array index rather than a literal
		// object key, and compares raw JSON key bytes without unescaping
		// backslashes/quotes. Walk the object directly in those cases.
		if (len(k) >= 2 && k[0] == '[' && k[len(k)-1] == ']') || strings.ContainsAny(k, `\"`) {
			var foundRaw []byte
			var foundType jsonparser.ValueType
			found := false
			err := jsonparser.ObjectEach(cur, func(key []byte, value []byte, dataType jsonparser.ValueType, _ int) error {
				if found {
					return nil
				}
				// jsonparser.ObjectEach already unescapes keys before invoking
				// the callback; do not unescape a second time.
				if string(key) == k {
					foundRaw = value
					foundType = dataType
					found = true
				}
				return nil
			})
			if err != nil || !found {
				return nil, jsonparser.NotExist, false
			}
			cur = foundRaw
			dt = foundType
			continue
		}
		nextRaw, nextType, _, err := jsonparser.Get(cur, k)
		if err != nil {
			return nil, jsonparser.NotExist, false
		}
		cur = nextRaw
		dt = nextType
	}
	return cur, dt, true
}

func streamUnnestJSON(
	doc []byte,
	pathParts []string,
	literalKeys bool,
	preserveEmpty bool,
	preserveScalar bool,
	arena *ByteArena,
	emit func(elem Value, idx int64) error,
) error {
	var (
		raw []byte
		dt  jsonparser.ValueType
		err error
	)
	if literalKeys {
		var ok bool
		raw, dt, ok = lookupLiteralJSONObjectPath(doc, pathParts)
		if !ok {
			err = jsonparser.KeyPathNotFoundError
		}
	} else {
		raw, dt, _, err = jsonparser.Get(doc, pathParts...)
	}
	if err != nil {
		if preserveEmpty {
			if preserveScalar {
				return emit(MissingValue(), -1)
			}
			return emit(NullValue(), -1)
		}
		return nil
	}
	if dt != jsonparser.Array {
		if preserveScalar && dt != jsonparser.Null && dt != jsonparser.NotExist {
			v, perr := parseJSONParserValueOpts(raw, dt, arena, preserveScalar)
			if perr != nil {
				return perr
			}
			return emit(v, -1)
		}
		if preserveEmpty {
			return emit(NullValue(), -1)
		}
		return nil
	}
	var idx int64
	var emitErr error
	_, parseErr := jsonparser.ArrayEach(raw, func(val []byte, vdt jsonparser.ValueType, _ int, err error) {
		if emitErr != nil {
			return
		}
		if err != nil {
			emitErr = err
			return
		}
		v, perr := parseJSONParserValueOpts(val, vdt, arena, preserveScalar)
		if perr != nil {
			emitErr = perr
			return
		}
		if e := emit(v, idx); e != nil {
			emitErr = e
			return
		}
		idx++
	})
	if emitErr != nil {
		return emitErr
	}
	if parseErr != nil {
		return parseErr
	}
	if idx == 0 && preserveEmpty {
		if preserveScalar {
			return emit(MissingValue(), -1)
		}
		return emit(NullValue(), -1)
	}
	return nil
}

func isCanonicalNonNegInt(s string) bool {
	if len(s) == 0 {
		return false
	}
	if len(s) > 1 && s[0] == '0' {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func lookupBSONUnnestPath(doc []byte, pathParts []string, literalKeys bool) (bsoncore.Value, bool) {
	if len(pathParts) == 0 {
		return bsoncore.Value{}, false
	}
	if !literalKeys {
		// Preserve legacy UnnestSpec.Path semantics via bsoncore.Document.LookupErr
		// (so noncanonical array segments such as "01" do not match index "1").
		rv, err := bsoncore.Document(doc).LookupErr(pathParts...)
		if err != nil {
			return bsoncore.Value{}, false
		}
		return rv, true
	}
	cur := bsoncore.Value{Type: bsoncore.TypeEmbeddedDocument, Data: doc}
	for _, part := range pathParts {
		switch cur.Type {
		case bsoncore.TypeEmbeddedDocument:
			d, ok := cur.DocumentOK()
			if !ok {
				return bsoncore.Value{}, false
			}
			next, err := d.LookupErr(part)
			if err != nil {
				return bsoncore.Value{}, false
			}
			cur = next
		case bsoncore.TypeArray:
			var idxStr string
			if len(part) >= 3 && part[0] == '[' && part[len(part)-1] == ']' {
				idxStr = part[1 : len(part)-1]
			} else if isCanonicalNonNegInt(part) || (!literalKeys && len(part) > 0) {
				idxStr = part
			} else {
				return bsoncore.Value{}, false
			}
			u, parseErr := strconv.ParseUint(idxStr, 10, strconv.IntSize)
			if parseErr != nil {
				return bsoncore.Value{}, false
			}
			arr, ok := cur.ArrayOK()
			if !ok {
				return bsoncore.Value{}, false
			}
			next, err := arr.IndexErr(uint(u))
			if err != nil {
				return bsoncore.Value{}, false
			}
			cur = next
		default:
			return bsoncore.Value{}, false
		}
	}
	return cur, true
}

func streamUnnestBSON(
	doc []byte,
	pathParts []string,
	literalKeys bool,
	preserveEmpty bool,
	preserveScalar bool,
	arena *ByteArena,
	emit func(elem Value, idx int64) error,
) error {
	rv, found := lookupBSONUnnestPath(doc, pathParts, literalKeys)
	if !found {
		if preserveEmpty {
			if preserveScalar {
				return emit(MissingValue(), -1)
			}
			return emit(NullValue(), -1)
		}
		return nil
	}
	if rv.Type != bsoncore.TypeArray {
		if preserveScalar && rv.Type != bsoncore.TypeNull && rv.Type != bsoncore.TypeUndefined {
			v, verr := bsonCoreValueToQueryValueOpts(rv, arena, preserveScalar)
			if verr != nil {
				return verr
			}
			return emit(v, -1)
		}
		if preserveEmpty {
			return emit(NullValue(), -1)
		}
		return nil
	}
	arr, ok := rv.ArrayOK()
	if !ok {
		if preserveEmpty {
			return emit(NullValue(), -1)
		}
		return nil
	}
	vals, err := arr.Values()
	if err != nil {
		return err
	}
	if len(vals) == 0 {
		if preserveEmpty {
			if preserveScalar {
				return emit(MissingValue(), -1)
			}
			return emit(NullValue(), -1)
		}
		return nil
	}
	for i, bv := range vals {
		v, err := bsonCoreValueToQueryValueOpts(bv, arena, preserveScalar)
		if err != nil {
			return err
		}
		if err := emit(v, int64(i)); err != nil {
			return err
		}
	}
	return nil
}

func bsonCoreValueToQueryValue(rv bsoncore.Value, arena *ByteArena) (Value, error) {
	return bsonCoreValueToQueryValueOpts(rv, arena, true)
}

func bsonCoreValueToQueryValueOpts(rv bsoncore.Value, arena *ByteArena, mongoMode bool) (Value, error) {
	switch rv.Type {
	case bsoncore.TypeNull, bsoncore.TypeUndefined:
		return NullValue(), nil
	case bsoncore.TypeBoolean:
		b, _ := rv.BooleanOK()
		return BoolValue(b), nil
	case bsoncore.TypeInt32:
		n, _ := rv.Int32OK()
		return Int64Value(int64(n)), nil
	case bsoncore.TypeInt64:
		n, _ := rv.Int64OK()
		return Int64Value(n), nil
	case bsoncore.TypeDouble:
		f, _ := rv.DoubleOK()
		return Float64Value(f), nil
	case bsoncore.TypeDecimal128:
		if h, l, ok := rv.Decimal128OK(); ok {
			d := bson.NewDecimal128(h, l)
			ds := d.String()
			if u, err := strconv.ParseUint(ds, 10, 64); err == nil && u > math.MaxInt64 {
				return Uint64Value(u), nil
			}
			if r, rok := new(big.Rat).SetString(ds); rok && r.IsInt() {
				num := r.Num()
				if num.IsInt64() {
					return Int64Value(num.Int64()), nil
				}
				if num.IsUint64() {
					return Uint64Value(num.Uint64()), nil
				}
			}
		}
		return Value{}, fmt.Errorf("%w: unsupported BSON type %s", ErrUnsupportedPlan, rv.Type)
	case bsoncore.TypeDateTime:
		dt, _ := rv.DateTimeOK()
		if !mongoMode {
			return Int64Value(dt), nil
		}
		return DateTimeValue(dt), nil
	case bsoncore.TypeObjectID:
		oid, _ := rv.ObjectIDOK()
		return ObjectIDValue(oid), nil
	case bsoncore.TypeString:
		s, _ := rv.StringValueOK()
		if arena != nil {
			cp, err := arena.CopyString(s)
			if err != nil {
				return Value{}, err
			}
			return StringBytesValue(cp), nil
		}
		return StringValue(s), nil
	case bsoncore.TypeBinary:
		subtype, b, _ := rv.BinaryOK()
		if arena != nil {
			cp, err := arena.CopyBytes(b)
			if err != nil {
				return Value{}, err
			}
			return BytesWithSubtypeValue(cp, subtype), nil
		}
		return BytesWithSubtypeValue(bytes.Clone(b), subtype), nil
	case bsoncore.TypeArray:
		arr, _ := rv.ArrayOK()
		vals, err := arr.Values()
		if err != nil {
			return NullValue(), err
		}
		elems := make([]Value, len(vals))
		for i, ev := range vals {
			qv, err := bsonCoreValueToQueryValueOpts(ev, arena, mongoMode)
			if err != nil {
				return Value{}, err
			}
			elems[i] = qv
		}
		return ArrayValue(elems), nil
	case bsoncore.TypeEmbeddedDocument:
		sub, _ := rv.DocumentOK()
		elems, err := sub.Elements()
		if err != nil {
			return NullValue(), err
		}
		kv := make([]Value, 0, len(elems)*2)
		for _, el := range elems {
			k := el.Key()
			qv, err := bsonCoreValueToQueryValueOpts(el.Value(), arena, mongoMode)
			if err != nil {
				return Value{}, err
			}
			kv = append(kv, StringValue(k), qv)
		}
		return ObjectValue(kv), nil
	default:
		return Value{}, fmt.Errorf("%w: unsupported BSON type %s", ErrUnsupportedPlan, rv.Type)
	}
}

func bsonCoreValueToQueryValueOptsBounded(rv bsoncore.Value, arena *ByteArena, mongoMode bool, budget *lookupMemBudget) (Value, error) {
	if budget == nil {
		return bsonCoreValueToQueryValueOpts(rv, arena, mongoMode)
	}
	switch rv.Type {
	case bsoncore.TypeArray:
		arr, ok := rv.ArrayOK()
		if !ok || len(arr) < 5 {
			return NullValue(), fmt.Errorf("query: invalid BSON array")
		}
		// Count elements first with zero allocations so the exact backing slice
		// is charged and allocated once without slice-doubling overrun.
		body := arr[4 : len(arr)-1]
		var count int
		for scan := body; len(scan) > 0; {
			_, rest, ok := bsoncore.ReadElement(scan)
			if !ok {
				return NullValue(), fmt.Errorf("query: invalid BSON array element")
			}
			scan = rest
			count++
		}
		if count == 0 {
			return ArrayValue(nil), nil
		}
		if err := budget.chargeBytes(int64(count) * valueElemSize); err != nil {
			return Value{}, err
		}
		elems := make([]Value, 0, count)
		for len(body) > 0 {
			el, rest, ok := bsoncore.ReadElement(body)
			if !ok {
				return NullValue(), fmt.Errorf("query: invalid BSON array element")
			}
			body = rest
			qv, err := bsonCoreValueToQueryValueOptsBounded(el.Value(), arena, mongoMode, budget)
			if err != nil {
				return Value{}, err
			}
			elems = append(elems, qv)
		}
		return ArrayValue(elems), nil
	case bsoncore.TypeEmbeddedDocument:
		sub, ok := rv.DocumentOK()
		if !ok || len(sub) < 5 {
			return NullValue(), fmt.Errorf("query: invalid BSON embedded document")
		}
		body := sub[4 : len(sub)-1]
		var count int
		var keyBytes int64
		for scan := body; len(scan) > 0; {
			el, rest, ok := bsoncore.ReadElement(scan)
			if !ok {
				return NullValue(), fmt.Errorf("query: invalid BSON document element")
			}
			scan = rest
			count++
			keyBytes += int64(len(el.Key()))
		}
		if count == 0 {
			return ObjectValue(nil), nil
		}
		if err := budget.chargeBytes(int64(count)*2*valueElemSize + keyBytes); err != nil {
			return Value{}, err
		}
		kv := make([]Value, 0, count*2)
		for len(body) > 0 {
			el, rest, ok := bsoncore.ReadElement(body)
			if !ok {
				return NullValue(), fmt.Errorf("query: invalid BSON document element")
			}
			body = rest
			k := el.Key()
			qv, err := bsonCoreValueToQueryValueOptsBounded(el.Value(), arena, mongoMode, budget)
			if err != nil {
				return Value{}, err
			}
			kv = append(kv, StringValue(k), qv)
		}
		return ObjectValue(kv), nil
	case bsoncore.TypeString:
		s, _ := rv.StringValueOK()
		if arena != nil {
			cp, err := arena.CopyString(s)
			if err != nil {
				return Value{}, err
			}
			return StringBytesValue(cp), nil
		}
		if err := budget.chargeBytes(int64(len(s))); err != nil {
			return Value{}, err
		}
		return StringValue(s), nil
	case bsoncore.TypeBinary:
		subtype, b, _ := rv.BinaryOK()
		if arena != nil {
			cp, err := arena.CopyBytes(b)
			if err != nil {
				return Value{}, err
			}
			return BytesWithSubtypeValue(cp, subtype), nil
		}
		if err := budget.chargeBytes(int64(len(b))); err != nil {
			return Value{}, err
		}
		return BytesWithSubtypeValue(bytes.Clone(b), subtype), nil
	default:
		return bsonCoreValueToQueryValueOpts(rv, arena, mongoMode)
	}
}

// decodeDocumentAsObject decodes a stored document into a KindObject Value,
// injecting the storage document ID as "_id" when absent.
type lookupMemBudget struct {
	charge    func(int64) error
	release   func(int64)
	remaining func() int64
}

func (b *lookupMemBudget) chargeBytes(n int64) error {
	if b == nil || b.charge == nil || n <= 0 {
		return nil
	}
	return b.charge(n)
}

func (b *lookupMemBudget) releaseBytes(n int64) {
	if b == nil || b.release == nil || n <= 0 {
		return
	}
	b.release(n)
}

func (b *lookupMemBudget) remBytes() int64 {
	if b == nil || b.remaining == nil {
		return 0
	}
	return b.remaining()
}

func decodeDocumentAsObject(
	format collections.DocumentFormat,
	id []byte,
	doc []byte,
	mat *collections.StoredDocumentJSONMaterializer,
	scratch *ExecutorScratch,
	decodeExtJSON bool,
) (Value, error) {
	return decodeDocumentAsObjectOpts(format, id, doc, mat, scratch, decodeExtJSON, true, nil)
}

func bsonCoreValueToLookupRawDocValue(rv bsoncore.Value, decodeExtJSON bool) (Value, error) {
	return bsonCoreValueToLookupRawDocValueWithArena(rv, nil, decodeExtJSON)
}

func bsonCoreValueToLookupRawDocValueBounded(rv bsoncore.Value, arena *ByteArena, decodeExtJSON bool, budget *lookupMemBudget) (Value, error) {
	charge := func(n int64) error {
		return budget.chargeBytes(n)
	}
	switch rv.Type {
	case bsoncore.TypeArray:
		arr, ok := rv.ArrayOK()
		if !ok || len(arr) < 5 {
			return NullValue(), fmt.Errorf("query: invalid BSON array")
		}
		// Count elements with zero allocations so exact backing-slice storage
		// is charged and allocated once without slice-doubling overrun.
		body := arr[4 : len(arr)-1]
		var count int
		for scan := body; len(scan) > 0; {
			_, rest, ok := bsoncore.ReadElement(scan)
			if !ok {
				return NullValue(), fmt.Errorf("query: invalid BSON array element")
			}
			scan = rest
			count++
		}
		if count == 0 {
			return ArrayValue(nil), nil
		}
		if err := charge(int64(count) * valueElemSize); err != nil {
			return Value{}, err
		}
		elems := make([]Value, 0, count)
		for len(body) > 0 {
			el, rest, ok := bsoncore.ReadElement(body)
			if !ok {
				return NullValue(), fmt.Errorf("query: invalid BSON array element")
			}
			body = rest
			qv, err := bsonCoreValueToLookupRawDocValueBounded(el.Value(), arena, decodeExtJSON, budget)
			if err != nil {
				return Value{}, err
			}
			elems = append(elems, qv)
		}
		return ArrayValue(elems), nil
	case bsoncore.TypeEmbeddedDocument:
		sub, ok := rv.DocumentOK()
		if !ok || len(sub) < 5 {
			return NullValue(), fmt.Errorf("query: invalid BSON embedded document")
		}
		// Count elements and key bytes with zero allocations so exact backing
		// storage is charged and allocated once without slice-doubling overrun.
		body := sub[4 : len(sub)-1]
		var count int
		var keyBytes int64
		for scan := body; len(scan) > 0; {
			el, rest, ok := bsoncore.ReadElement(scan)
			if !ok {
				return NullValue(), fmt.Errorf("query: invalid BSON document element")
			}
			scan = rest
			count++
			keyBytes += int64(len(el.Key()))
		}
		if count == 0 {
			return ObjectValue(nil), nil
		}
		if err := charge(int64(count)*2*valueElemSize + keyBytes); err != nil {
			return Value{}, err
		}
		kv := make([]Value, 0, count*2)
		for len(body) > 0 {
			el, rest, ok := bsoncore.ReadElement(body)
			if !ok {
				return NullValue(), fmt.Errorf("query: invalid BSON document element")
			}
			body = rest
			k := el.Key()
			qv, err := bsonCoreValueToLookupRawDocValueBounded(el.Value(), arena, decodeExtJSON, budget)
			if err != nil {
				return Value{}, err
			}
			kv = append(kv, StringValue(k), qv)
		}
		return ObjectValue(kv), nil
	}
	if err := charge(int64(len(rv.Data))); err != nil {
		return Value{}, err
	}
	qv, err := bsonCoreValueToQueryValueOpts(rv, arena, decodeExtJSON)
	if err == nil || decodeExtJSON || !errors.Is(err, ErrUnsupportedPlan) {
		if err == nil {
			if extra := ValueApproxBytes(qv) - valueElemSize - int64(len(rv.Data)); extra > 0 {
				if cErr := charge(extra); cErr != nil {
					return Value{}, cErr
				}
			}
		}
		return qv, err
	}
	// Encode rv directly via the zero-internal-buffer bsoncore ExtJSON streamer
	// without allocating any synthetic {"v": ...} BSON wrapper document.
	var (
		extJSON []byte
		mErr    error
	)
	if budget != nil {
		rem := budget.remBytes()
		if rem <= 0 {
			return Value{}, ErrMemoryLimitExceeded
		}
		exactLen, lErr := collections.BSONCoreValueRelaxedExtJSONLen(rv, rem)
		if lErr != nil {
			if errors.Is(lErr, collections.ErrIndexedRawDocBudgetExceeded) {
				return Value{}, ErrMemoryLimitExceeded
			}
			return Value{}, err
		}
		if exactLen > 0 {
			if cErr := charge(exactLen); cErr != nil {
				return Value{}, cErr
			}
			defer budget.releaseBytes(exactLen)
			extJSON = make([]byte, 0, int(exactLen))
		}
		extJSON, mErr = collections.AppendBSONCoreValueRelaxedExtJSON(extJSON, rv, exactLen)
		if errors.Is(mErr, collections.ErrIndexedRawDocBudgetExceeded) {
			return Value{}, ErrMemoryLimitExceeded
		}
	} else {
		extJSON, mErr = collections.AppendBSONCoreValueRelaxedExtJSON(nil, rv, math.MaxInt64)
	}
	if mErr != nil {
		return Value{}, err
	}
	raw, dt, _, gErr := jsonparser.Get(extJSON)
	if gErr != nil {
		return NullValue(), nil
	}
	return parseJSONParserValueCharged(raw, dt, decodeExtJSON, budget)
}

func bsonCoreValueToLookupRawDocValueWithArena(rv bsoncore.Value, arena *ByteArena, decodeExtJSON bool) (Value, error) {
	switch rv.Type {
	case bsoncore.TypeArray:
		arr, _ := rv.ArrayOK()
		vals, err := arr.Values()
		if err != nil {
			return NullValue(), err
		}
		elems := make([]Value, len(vals))
		for i, ev := range vals {
			qv, err := bsonCoreValueToLookupRawDocValueWithArena(ev, arena, decodeExtJSON)
			if err != nil {
				return Value{}, err
			}
			elems[i] = qv
		}
		return ArrayValue(elems), nil
	case bsoncore.TypeEmbeddedDocument:
		sub, _ := rv.DocumentOK()
		elems, err := sub.Elements()
		if err != nil {
			return NullValue(), err
		}
		kv := make([]Value, 0, len(elems)*2)
		for _, el := range elems {
			qv, err := bsonCoreValueToLookupRawDocValueWithArena(el.Value(), arena, decodeExtJSON)
			if err != nil {
				return Value{}, err
			}
			kv = append(kv, StringValue(el.Key()), qv)
		}
		return ObjectValue(kv), nil
	}
	qv, err := bsonCoreValueToQueryValueOpts(rv, arena, decodeExtJSON)
	if err == nil || decodeExtJSON || !errors.Is(err, ErrUnsupportedPlan) {
		return qv, err
	}
	// Preserve unsupported BSON leaf types (e.g. fractional Decimal128) as
	// relaxed Extended JSON in SQL lookup/raw-doc slots without downgrading
	// sibling native leaves inside the same container or building a wrapper doc.
	var (
		extJSON []byte
		mErr    error
	)
	if arena != nil && (arena.maxBytes > 0 || arena.onReserve != nil) {
		limit := arena.reclaimableRemainingBudgetBytes()
		if limit < 0 {
			limit = math.MaxInt64
		}
		if limit == 0 {
			return Value{}, ErrMemoryLimitExceeded
		}
		exactLen, lErr := collections.BSONCoreValueRelaxedExtJSONLen(rv, limit)
		if lErr != nil {
			if errors.Is(lErr, collections.ErrIndexedRawDocBudgetExceeded) {
				return Value{}, ErrMemoryLimitExceeded
			}
			return Value{}, err
		}
		if exactLen > 0 {
			if !arena.reserveHeapBytes(exactLen) {
				return Value{}, ErrMemoryLimitExceeded
			}
			defer arena.releaseHeapBytes(exactLen)
			extJSON = make([]byte, 0, int(exactLen))
		}
		extJSON, mErr = collections.AppendBSONCoreValueRelaxedExtJSON(extJSON, rv, exactLen)
		if errors.Is(mErr, collections.ErrIndexedRawDocBudgetExceeded) {
			return Value{}, ErrMemoryLimitExceeded
		}
	} else {
		extJSON, mErr = collections.AppendBSONCoreValueRelaxedExtJSON(nil, rv, math.MaxInt64)
	}
	if mErr != nil {
		return Value{}, err
	}
	raw, dt, _, gErr := jsonparser.Get(extJSON)
	if gErr != nil {
		return NullValue(), nil
	}
	val, pErr := parseJSONParserValue(raw, dt, arena)
	if pErr != nil {
		return Value{}, pErr
	}
	return detachValueBytesFromExtJSON(val, arena)
}

func extractLookupStructuredFieldValue(
	format collections.DocumentFormat,
	rawDoc []byte,
	fieldPath string,
	mat *collections.StoredDocumentJSONMaterializer,
	scratch *ExecutorScratch,
	decodeExtJSON bool,
) (Value, error) {
	return extractLookupStructuredFieldValueBounded(format, rawDoc, fieldPath, mat, scratch, decodeExtJSON, nil)
}

func resolveStructuredJSONPathRawBytes(jsonDoc []byte, parts []string, allowArrayIndex bool) ([]byte, jsonparser.ValueType, bool, error) {
	needsWalk := false
	for _, seg := range parts {
		if (len(seg) >= 2 && seg[0] == '[' && seg[len(seg)-1] == ']') || strings.ContainsAny(seg, `\"`) {
			needsWalk = true
			break
		}
	}
	if !needsWalk {
		val, dt, _, err := jsonparser.Get(jsonDoc, parts...)
		if err != nil {
			if err == jsonparser.KeyPathNotFoundError {
				return nil, jsonparser.NotExist, false, nil
			}
			return nil, jsonparser.NotExist, false, err
		}
		return val, dt, true, nil
	}
	cur := bytes.TrimSpace(jsonDoc)
	if len(cur) == 0 {
		return nil, jsonparser.NotExist, false, nil
	}
	var dt jsonparser.ValueType
	switch cur[0] {
	case '{':
		dt = jsonparser.Object
	case '[':
		if !allowArrayIndex {
			return nil, jsonparser.NotExist, false, nil
		}
		dt = jsonparser.Array
	default:
		return nil, jsonparser.NotExist, false, nil
	}
	for _, seg := range parts {
		isBracket := len(seg) >= 2 && seg[0] == '[' && seg[len(seg)-1] == ']'
		if dt == jsonparser.Array {
			if !allowArrayIndex || !isBracket {
				return nil, jsonparser.NotExist, false, nil
			}
			idx, err := strconv.Atoi(seg[1 : len(seg)-1])
			if err != nil || idx < 0 {
				return nil, jsonparser.NotExist, false, nil
			}
			val, vdt, _, err := jsonparser.Get(cur, seg)
			if err != nil {
				if err == jsonparser.KeyPathNotFoundError {
					return nil, jsonparser.NotExist, false, nil
				}
				return nil, jsonparser.NotExist, false, err
			}
			cur = val
			dt = vdt
			continue
		}
		if dt != jsonparser.Object {
			return nil, jsonparser.NotExist, false, nil
		}
		if isBracket || strings.ContainsAny(seg, `\"`) {
			var foundVal []byte
			var foundType jsonparser.ValueType
			found := false
			err := jsonparser.ObjectEach(cur, func(key, value []byte, dataType jsonparser.ValueType, _ int) error {
				if found {
					return nil
				}
				// jsonparser.ObjectEach already unescapes keys before invoking
				// the callback; do not unescape a second time.
				if string(key) == seg {
					foundVal = value
					foundType = dataType
					found = true
				}
				return nil
			})
			if err != nil {
				return nil, jsonparser.NotExist, false, err
			}
			if !found {
				return nil, jsonparser.NotExist, false, nil
			}
			cur = foundVal
			dt = foundType
		} else {
			val, vdt, _, err := jsonparser.Get(cur, seg)
			if err != nil {
				if err == jsonparser.KeyPathNotFoundError {
					return nil, jsonparser.NotExist, false, nil
				}
				return nil, jsonparser.NotExist, false, err
			}
			cur = val
			dt = vdt
		}
	}
	return cur, dt, true, nil
}

func extractLookupStructuredFieldValueBounded(
	format collections.DocumentFormat,
	rawDoc []byte,
	fieldPath string,
	mat *collections.StoredDocumentJSONMaterializer,
	scratch *ExecutorScratch,
	decodeExtJSON bool,
	budget *lookupMemBudget,
) (Value, error) {
	if len(rawDoc) == 0 {
		return MissingValue(), nil
	}
	parts, err := collections.SplitEscapedFieldPath(fieldPath)
	if err != nil {
		parts = splitUnnestPath(fieldPath)
	}
	if len(parts) == 0 {
		return MissingValue(), nil
	}
	if format != collections.DocumentFormatBSON {
		jsonDoc := rawDoc
		var tplReserved int64
		if format == collections.DocumentFormatTemplateV1 && rawDoc[0] != '{' {
			if mat == nil {
				return NullValue(), nil
			}
			var mErr error
			if budget != nil {
				rem := budget.remBytes()
				if rem <= 0 {
					return Value{}, ErrMemoryLimitExceeded
				}
				scratch.JSONBuf, mErr = mat.MaterializeJSONIntoWithMaxBytes(scratch.JSONBuf[:0], rawDoc, rem)
				if errors.Is(mErr, collections.ErrIndexedRawDocBudgetExceeded) {
					scratch.JSONBuf = nil
					return Value{}, ErrMemoryLimitExceeded
				}
			} else {
				scratch.JSONBuf, mErr = mat.MaterializeJSONInto(scratch.JSONBuf[:0], rawDoc)
			}
			if mErr != nil {
				if budget != nil {
					scratch.JSONBuf = nil
				}
				return Value{}, mErr
			}
			jsonDoc = scratch.JSONBuf
			if budget != nil {
				tplReserved = int64(cap(scratch.JSONBuf))
				if cErr := budget.chargeBytes(tplReserved); cErr != nil {
					scratch.JSONBuf = nil
					return Value{}, cErr
				}
				defer func() {
					scratch.JSONBuf = nil
					budget.releaseBytes(tplReserved)
				}()
			} else {
				defer func() { scratch.JSONBuf = jsonDoc[:0] }()
			}
		}
		rawVal, dt, found, rErr := resolveStructuredJSONPathRawBytes(jsonDoc, parts, false)
		if rErr != nil {
			return Value{}, rErr
		}
		if !found {
			return MissingValue(), nil
		}
		return parseJSONParserValueCharged(rawVal, dt, decodeExtJSON, budget)
	}
	rv, err := bsoncore.Document(rawDoc).LookupErr(parts...)
	if err != nil {
		return MissingValue(), nil
	}
	if budget != nil {
		return bsonCoreValueToLookupRawDocValueBounded(rv, nil, decodeExtJSON, budget)
	}
	v, err := bsonCoreValueToLookupRawDocValueWithArena(rv, &scratch.RowArena, decodeExtJSON)
	if err != nil {
		return Value{}, err
	}
	return CloneValueOwned(v), nil
}

func parseJSONParserValueCharged(raw []byte, dt jsonparser.ValueType, decodeExtJSON bool, budget *lookupMemBudget) (Value, error) {
	switch dt {
	case jsonparser.Null, jsonparser.NotExist:
		return NullValue(), nil
	case jsonparser.Boolean:
		b, err := jsonparser.ParseBoolean(raw)
		if err != nil {
			return NullValue(), nil
		}
		return BoolValue(b), nil
	case jsonparser.Number:
		if i64, err := jsonparser.ParseInt(raw); err == nil {
			return Int64Value(i64), nil
		}
		if u64, err := strconv.ParseUint(string(raw), 10, 64); err == nil {
			return Uint64Value(u64), nil
		}
		if f64, err := jsonparser.ParseFloat(raw); err == nil {
			return Float64Value(f64), nil
		}
		return NullValue(), nil
	case jsonparser.String:
		if err := budget.chargeBytes(int64(len(raw))); err != nil {
			return Value{}, err
		}
		if bytes.IndexByte(raw, '\\') < 0 {
			return StringBytesValue(bytes.Clone(raw)), nil
		}
		u, err := jsonparser.Unescape(raw, nil)
		if err != nil {
			return StringBytesValue(bytes.Clone(raw)), nil
		}
		return StringBytesValue(u), nil
	case jsonparser.Array:
		var count int
		var countErr error
		_, parseErr := jsonparser.ArrayEach(raw, func(_ []byte, _ jsonparser.ValueType, _ int, err error) {
			if countErr != nil {
				return
			}
			if err != nil {
				countErr = err
				return
			}
			count++
		})
		if countErr != nil {
			return Value{}, countErr
		}
		if parseErr != nil {
			return Value{}, parseErr
		}
		if count == 0 {
			return ArrayValue(nil), nil
		}
		if err := budget.chargeBytes(int64(count) * valueElemSize); err != nil {
			return Value{}, err
		}
		elems := make([]Value, 0, count)
		var recErr error
		_, parseErr = jsonparser.ArrayEach(raw, func(val []byte, vdt jsonparser.ValueType, _ int, err error) {
			if recErr != nil {
				return
			}
			if err != nil {
				recErr = err
				return
			}
			ev, perr := parseJSONParserValueCharged(val, vdt, decodeExtJSON, budget)
			if perr != nil {
				recErr = perr
				return
			}
			elems = append(elems, ev)
		})
		if recErr != nil {
			return Value{}, recErr
		}
		if parseErr != nil {
			return Value{}, parseErr
		}
		return ArrayValue(elems), nil
	case jsonparser.Object:
		var count int
		var keyBytes int64
		if err := jsonparser.ObjectEach(raw, func(key, _ []byte, _ jsonparser.ValueType, _ int) error {
			count++
			keyBytes += int64(len(key))
			return nil
		}); err != nil {
			return Value{}, err
		}
		if count == 0 {
			return ObjectValue(nil), nil
		}
		if err := budget.chargeBytes(int64(count)*2*valueElemSize + keyBytes); err != nil {
			return Value{}, err
		}
		kv := make([]Value, 0, count*2)
		err := jsonparser.ObjectEach(raw, func(key, val []byte, vdt jsonparser.ValueType, _ int) error {
			ev, perr := parseJSONParserValueCharged(val, vdt, decodeExtJSON, budget)
			if perr != nil {
				return perr
			}
			kv = append(kv, StringBytesValue(bytes.Clone(key)), ev)
			return nil
		})
		if err != nil {
			return Value{}, err
		}
		if decodeExtJSON && len(kv) == 2 && kv[0].Kind == KindString {
			switch string(kv[0].Bytes) {
			case "$numberInt", "$numberLong":
				if kv[1].Kind == KindString {
					if n, err := strconv.ParseInt(string(kv[1].Bytes), 10, 64); err == nil {
						return Int64Value(n), nil
					}
				}
			case "$numberDouble":
				if kv[1].Kind == KindString {
					if f, err := strconv.ParseFloat(string(kv[1].Bytes), 64); err == nil {
						return Float64Value(f), nil
					}
				}
			case "$oid":
				if kv[1].Kind == KindString && len(kv[1].Bytes) == 24 {
					var oid [12]byte
					if _, err := hex.Decode(oid[:], kv[1].Bytes); err == nil {
						return ObjectIDValue(oid), nil
					}
				}
			case "$date":
				if kv[1].Kind == KindInt64 {
					return DateTimeValue(kv[1].I64), nil
				}
			}
		}
		return ObjectValue(kv), nil
	default:
		return NullValue(), nil
	}
}

func decodeDocumentAsObjectOpts(
	format collections.DocumentFormat,
	id []byte,
	doc []byte,
	mat *collections.StoredDocumentJSONMaterializer,
	scratch *ExecutorScratch,
	decodeExtJSON bool,
	includeSyntheticID bool,
	budget *lookupMemBudget,
) (Value, error) {
	switch format {
	case collections.DocumentFormatBSON:
		if len(doc) < 5 {
			return ObjectValue(nil), nil
		}
		body := doc[4 : len(doc)-1]
		var kv []Value
		hasID := false
		for len(body) > 0 {
			el, rest, ok := bsoncore.ReadElement(body)
			if !ok {
				return NullValue(), fmt.Errorf("query: invalid BSON document element")
			}
			body = rest
			k := el.Key()
			if k == "_id" {
				hasID = true
			}
			if err := budget.chargeBytes(2*valueElemSize + int64(len(k))); err != nil {
				return Value{}, err
			}
			qv, err := bsonCoreValueToLookupRawDocValueBounded(el.Value(), nil, decodeExtJSON, budget)
			if err != nil {
				return Value{}, err
			}
			kv = append(kv, StringValue(k), qv)
		}
		if includeSyntheticID && !hasID && len(id) > 0 {
			if err := budget.chargeBytes(2*valueElemSize + int64(len("_id")) + int64(len(id))); err != nil {
				return Value{}, err
			}
			kv = append(kv, StringValue("_id"), StringValue(string(id)))
		}
		return ObjectValue(kv), nil

	case collections.DocumentFormatTemplateV1:
		if mat == nil {
			return NullValue(), fmt.Errorf("%w: template-v1 object decode requires JSON materializer", ErrUnsupportedPlan)
		}
		var (
			err         error
			tplReserved int64
		)
		if budget != nil {
			rem := budget.remBytes()
			if rem <= 0 {
				return NullValue(), ErrMemoryLimitExceeded
			}
			scratch.JSONBuf, err = mat.MaterializeJSONIntoWithMaxBytes(scratch.JSONBuf[:0], doc, rem)
			if errors.Is(err, collections.ErrIndexedRawDocBudgetExceeded) {
				scratch.JSONBuf = nil
				return NullValue(), ErrMemoryLimitExceeded
			}
		} else {
			scratch.JSONBuf, err = mat.MaterializeJSONInto(scratch.JSONBuf[:0], doc)
		}
		if err != nil {
			if budget != nil {
				scratch.JSONBuf = nil
			}
			return NullValue(), err
		}
		if budget != nil {
			tplReserved = int64(cap(scratch.JSONBuf))
			if cErr := budget.chargeBytes(tplReserved); cErr != nil {
				scratch.JSONBuf = nil
				return NullValue(), cErr
			}
		}
		val, decErr := decodeJSONBytesAsObjectOpts(id, scratch.JSONBuf, decodeExtJSON, includeSyntheticID, budget)
		if budget != nil {
			scratch.JSONBuf = nil
			budget.releaseBytes(tplReserved)
		}
		return val, decErr

	default:
		return decodeJSONBytesAsObjectOpts(id, doc, decodeExtJSON, includeSyntheticID, budget)
	}
}

func decodeJSONBytesAsObject(id, jsonDoc []byte, decodeExtJSON bool) (Value, error) {
	return decodeJSONBytesAsObjectOpts(id, jsonDoc, decodeExtJSON, true, nil)
}

func decodeJSONBytesAsObjectOpts(id, jsonDoc []byte, decodeExtJSON, includeSyntheticID bool, budget *lookupMemBudget) (Value, error) {
	var kv []Value
	hasID := false
	err := jsonparser.ObjectEach(jsonDoc, func(key, val []byte, dt jsonparser.ValueType, _ int) error {
		if string(key) == "_id" {
			hasID = true
		}
		if err := budget.chargeBytes(2*valueElemSize + int64(len(key))); err != nil {
			return err
		}
		qv, err := parseJSONParserValueCharged(val, dt, decodeExtJSON, budget)
		if err != nil {
			return err
		}
		kv = append(kv, StringValue(string(key)), qv)
		return nil
	})
	if err != nil {
		return NullValue(), err
	}
	if includeSyntheticID && !hasID && len(id) > 0 {
		if err := budget.chargeBytes(2*valueElemSize + int64(len("_id")) + int64(len(id))); err != nil {
			return NullValue(), err
		}
		kv = append(kv, StringValue("_id"), StringValue(string(id)))
	}
	return ObjectValue(kv), nil
}

// --- Indexed Same-DB Lookup ---

type stagedRow struct {
	id       []byte
	tuple    []Value
	doc      []byte
	score    float64
	hasScore bool
}

func (cp *CompiledPlan) applyLookup(
	ctx context.Context,
	rows []stagedRow,
	stats *ExecutionStats,
) ([]stagedRow, error) {
	out, _, err := cp.applyLookupWithMem(ctx, rows, stats)
	return out, err
}

func calcStagedRowsMem(rows []stagedRow) int64 {
	var total int64
	for i := range rows {
		total += int64(len(rows[i].id)) + int64(len(rows[i].doc)) + int64(len(rows[i].tuple))*valueElemSize
		for _, tv := range rows[i].tuple {
			if extra := ValueApproxBytes(tv) - valueElemSize; extra > 0 {
				total += extra
			}
		}
	}
	return total
}

func (cp *CompiledPlan) applyLookupWithMem(
	ctx context.Context,
	rows []stagedRow,
	stats *ExecutionStats,
) ([]stagedRow, int64, error) {
	spec := cp.plan.Lookup
	if spec == nil || len(rows) == 0 {
		return rows, calcStagedRowsMem(rows), nil
	}
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	foreignCol, err := cp.resolver.OpenCollection(spec.ForeignCollection)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) && spec.JoinKind == JoinLeftArray {
			for i := range rows {
				rows[i].tuple[cp.lookupAsIdx] = ArrayValue([]Value{})
				if cp.lookupRawDocIdx >= 0 {
					rows[i].tuple[cp.lookupRawDocIdx] = NullValue()
				}
				if cp.lookupRawBSONDocIdx >= 0 {
					rows[i].tuple[cp.lookupRawBSONDocIdx] = NullValue()
				}
			}
			return rows, calcStagedRowsMem(rows), nil
		}
		return nil, 0, fmt.Errorf("%w: open foreign collection %q: %v", ErrUnsupportedPlan, spec.ForeignCollection, err)
	}
	if foreignCol == nil {
		return nil, 0, fmt.Errorf("%w: foreign collection %q is nil", ErrUnsupportedPlan, spec.ForeignCollection)
	}

	var (
		foreignRLSEnforced bool
		foreignRLSRes      collections.RLSResolvedRead
	)
	if foreignCol.RLSEnabled() {
		rlsRes, rlsErr := foreignCol.ResolveRLSRead(ctx)
		if rlsErr != nil {
			return nil, 0, rlsErr
		}
		if !rlsRes.Bypass {
			foreignRLSEnforced = true
			foreignRLSRes = rlsRes
		}
	}

	maxMem := cp.opts.effectiveMaxMemoryBytes()
	foreignView, err := foreignCol.OpenCollectionReadViewContext(ctx)
	if err != nil {
		return nil, 0, err
	}
	defer func() { _ = foreignView.Close() }()
	foreignMeta, err := foreignView.Meta()
	if err != nil {
		return nil, 0, err
	}
	foreignFmt := foreignMeta.Options.DocumentFormat

	// Collect unique non-null local join keys.
	uniqueKeys := make([]Value, 0, min(len(rows), 256))
	seenHashes := make(map[uint64][]int, min(len(rows), 256))
	for i := range rows {
		var lv Value
		if cp.lookupLocalIdx == specialSlotID {
			lv = StringBytesValue(rows[i].id)
		} else if cp.lookupLocalIdx >= 0 && cp.lookupLocalIdx < len(rows[i].tuple) {
			lv = rows[i].tuple[cp.lookupLocalIdx]
			if len(cp.lookupLocalSubPath) > 0 {
				lv = traverseObjectPath(lv, cp.lookupLocalSubPath)
			}
		}
		if cp.opts.NullSemantics == NullSemanticsSQL && lv.IsNullOrMissing() {
			continue
		}
		addUniqueKey := func(k Value) {
			h := HashValue(k)
			for _, idx := range seenHashes[h] {
				if ValuesEqualForGroup(uniqueKeys[idx], k, cp.opts.NullSemantics) {
					return
				}
			}
			seenHashes[h] = append(seenHashes[h], len(uniqueKeys))
			uniqueKeys = append(uniqueKeys, k)
		}
		if cp.opts.NullSemantics == NullSemanticsMongo && lv.Kind == KindArray && len(lv.Elems) == 0 {
			lv = NullValue()
		}
		if cp.opts.NullSemantics == NullSemanticsMongo && lv.Kind == KindArray {
			for _, elem := range lv.Elems {
				addUniqueKey(elem)
			}
		} else {
			addUniqueKey(lv)
		}
	}

	// Build join match index: hash -> list of (docSeq, foreignKey, foreignObject).
	// Optional raw documents are stored in a side slice indexed by docSeq-1 only
	// when RawDocAs is configured so ordinary lookups pay zero extra storage.
	needRawDoc := cp.lookupRawDocIdx >= 0
	hasRawBSONSlot := cp.lookupRawBSONDocIdx >= 0
	needRawBSONDoc := hasRawBSONSlot && foreignFmt == collections.DocumentFormatBSON
	needAnyRaw := needRawDoc || needRawBSONDoc
	type foreignMatch struct {
		docSeq int
		key    Value
		obj    Value
	}
	foreignMap := make(map[uint64][]foreignMatch, len(uniqueKeys))
	var foreignRawDocs []Value
	var foreignRawBSONDocs []Value
	nextForeignSeq := 0
	var memUsed int64
	for i := range rows {
		memUsed += int64(len(rows[i].id)) + int64(len(rows[i].doc)) + int64(len(rows[i].tuple))*valueElemSize
		for _, tv := range rows[i].tuple {
			if extra := ValueApproxBytes(tv) - valueElemSize; extra > 0 {
				memUsed += extra
			}
		}
	}

	checkForeignMem := func() error {
		if memUsed > stats.MemoryBytesUsed {
			stats.MemoryBytesUsed = memUsed
		}
		if maxMem > 0 && memUsed > maxMem {
			return ErrMemoryLimitExceeded
		}
		return nil
	}
	addForeignMatch := func(k, obj, raw, rawBSON Value) error {
		nextForeignSeq++
		seq := nextForeignSeq
		if needRawDoc {
			memUsed += ValueApproxBytes(raw) + valueElemSize
			if err := checkForeignMem(); err != nil {
				return err
			}
			foreignRawDocs = append(foreignRawDocs, raw)
		}
		if needRawBSONDoc {
			memUsed += ValueApproxBytes(rawBSON) + valueElemSize
			if err := checkForeignMem(); err != nil {
				return err
			}
			foreignRawBSONDocs = append(foreignRawBSONDocs, rawBSON)
		}
		if cp.opts.NullSemantics == NullSemanticsMongo && k.Kind == KindArray {
			var seenForeignKeys map[uint64][]Value
			if len(k.Elems) > 8 {
				seenForeignKeys = make(map[uint64][]Value, len(k.Elems))
			}
			for ei, elem := range k.Elems {
				h := HashValue(elem)
				dup := false
				if seenForeignKeys != nil {
					for _, prev := range seenForeignKeys[h] {
						if ValuesEqualForGroup(prev, elem, cp.opts.NullSemantics) {
							dup = true
							break
						}
					}
					if !dup {
						seenForeignKeys[h] = append(seenForeignKeys[h], elem)
					}
				} else {
					for pi := 0; pi < ei; pi++ {
						if ValuesEqualForGroup(k.Elems[pi], elem, cp.opts.NullSemantics) {
							dup = true
							break
						}
					}
				}
				if dup {
					continue
				}
				memUsed += ValueApproxBytes(elem) + 32
				if err := checkForeignMem(); err != nil {
					return err
				}
				foreignMap[h] = append(foreignMap[h], foreignMatch{docSeq: seq, key: elem, obj: obj})
			}
		}
		memUsed += ValueApproxBytes(k) + ValueApproxBytes(obj) + 32
		if err := checkForeignMem(); err != nil {
			return err
		}
		h := HashValue(k)
		foreignMap[h] = append(foreignMap[h], foreignMatch{docSeq: seq, key: k, obj: obj})
		return nil
	}

	// Check which lookup strategy applies.
	foreignIdxName, foreignIdxVT := findSingleOrPrefixIndex(foreignMeta, spec.ForeignField)
	if foreignRLSEnforced && (foreignRLSRes.RowCheckRequired || len(foreignRLSRes.Predicates) == 0) {
		// Keep opaque ReadPredicate (and defensive empty-predicate cases) fail-closed
		// on Strategy 1 or Strategy 3 where full foreign documents are verified via CheckRLSRead.
		foreignIdxName = ""
	}
	if foreignIdxName != "" {
		for _, k := range uniqueKeys {
			if !valueCompatibleForIndexEquality(foreignIdxVT, foreignFmt, k) {
				foreignIdxName = ""
				break
			}
		}
	}

	switch {
	case len(uniqueKeys) == 0:
		// Short-circuit: no non-null local keys to look up (RLS principal already verified above).

	case spec.ForeignField == "_id" && foreignFmt != collections.DocumentFormatBSON && cp.opts.NullSemantics != NullSemanticsMongo:
		// Strategy 1: direct _id point lookups.
		scratch := AcquireExecutorScratch(maxMem)
		defer scratch.Release()
		var mat *collections.StoredDocumentJSONMaterializer
		if foreignFmt == collections.DocumentFormatTemplateV1 {
			mat, err = foreignCol.NewStoredDocumentJSONMaterializer()
			if err != nil {
				return nil, 0, err
			}
			defer mat.Close()
		}
		var proj *collections.RowFieldProjector
		if len(spec.ForeignFields) > 0 {
			proj, err = foreignCol.NewRowFieldProjector(spec.ForeignFields, collections.RowFieldProjectorOptions{})
			if err != nil {
				return nil, 0, err
			}
			defer proj.Close()
			scratch.EnsureTuple(len(spec.ForeignFields))
		}
		for i, k := range uniqueKeys {
			if i&1023 == 0 {
				if err := ctx.Err(); err != nil {
					return nil, 0, err
				}
			}
			// Foreign document IDs on JSON/TemplateV1 collections are KindString;
			// non-string local keys (e.g. int64, float64, bytes, bool) never match.
			if k.Kind != KindString {
				continue
			}
			keyBytes := k.Bytes
			var found bool
			var docFmt collections.DocumentFormat
			if maxMem > 0 {
				remFn := func() (int64, error) {
					rem := maxMem - memUsed
					if rem <= 0 {
						return 0, collections.ErrIndexedRawDocBudgetExceeded
					}
					return rem, nil
				}
				scratch.DocBuf, docFmt, found, err = foreignView.GetIntoWithFormatBounded(keyBytes, scratch.DocBuf[:0], maxMem, remFn)
				if errors.Is(err, collections.ErrIndexedRawDocBudgetExceeded) {
					scratch.DocBuf = nil
					return nil, 0, ErrMemoryLimitExceeded
				}
			} else {
				scratch.DocBuf, docFmt, found, err = foreignView.GetIntoWithFormat(keyBytes, scratch.DocBuf[:0])
			}
			if err != nil {
				return nil, 0, err
			}
			stats.PrimaryDocsRead++
			if cp.opts.MaxScanDocs > 0 && stats.PrimaryDocsRead > cp.opts.MaxScanDocs {
				return nil, 0, ErrScanLimitExceeded
			}
			if !found {
				scratch.RowArena.Reset()
				continue
			}
			docLiveBytes := int64(len(scratch.DocBuf))
			if maxMem > 0 && memUsed+docLiveBytes > maxMem {
				scratch.DocBuf = nil
				return nil, 0, ErrMemoryLimitExceeded
			}
			if foreignRLSEnforced {
				checkDoc := scratch.DocBuf
				var rlsMatCap int64
				if docFmt == collections.DocumentFormatTemplateV1 && mat != nil && len(checkDoc) > 0 && checkDoc[0] != '{' {
					var matErr error
					if maxMem > 0 {
						rem := maxMem - memUsed - docLiveBytes
						if rem <= 0 {
							scratch.DocBuf = nil
							return nil, 0, ErrMemoryLimitExceeded
						}
						scratch.JSONBuf, matErr = mat.MaterializeJSONIntoWithMaxBytes(scratch.JSONBuf[:0], checkDoc, rem)
						if errors.Is(matErr, collections.ErrIndexedRawDocBudgetExceeded) {
							scratch.DocBuf = nil
							scratch.JSONBuf = nil
							return nil, 0, ErrMemoryLimitExceeded
						}
						checkDoc = scratch.JSONBuf
					} else {
						checkDoc, matErr = mat.StoredDocumentJSON(checkDoc)
					}
					if matErr != nil {
						return nil, 0, matErr
					}
				} else if maxMem > 0 && docFmt == collections.DocumentFormatTemplateV1 {
					rem := maxMem - memUsed - docLiveBytes
					if rem <= 0 {
						scratch.DocBuf = nil
						return nil, 0, ErrMemoryLimitExceeded
					}
					rlsMatCap = rem
				}
				allowed, rlsErr := foreignCol.CheckRLSReadBounded(ctx, foreignRLSRes.Principal, foreignRLSRes.Policy, checkDoc, rlsMatCap)
				if maxMem > 0 {
					scratch.JSONBuf = nil
				}
				if errors.Is(rlsErr, collections.ErrIndexedRawDocBudgetExceeded) {
					scratch.DocBuf = nil
					return nil, 0, ErrMemoryLimitExceeded
				}
				if rlsErr != nil {
					return nil, 0, rlsErr
				}
				if !allowed {
					if maxMem > 0 {
						scratch.DocBuf = nil
					}
					scratch.RowArena.Reset()
					continue
				}
			}
			var obj Value
			var rawObj Value
			if proj != nil {
				_, err = proj.Extract(scratch.DocBuf, scratch.Projected)
				if err != nil {
					return nil, 0, err
				}
				var projBudget *lookupMemBudget
				if maxMem > 0 {
					rem := maxMem - memUsed - docLiveBytes - int64(len(spec.ForeignFields))*valueElemSize
					if rem < 0 {
						scratch.DocBuf = nil
						return nil, 0, ErrMemoryLimitExceeded
					}
					projBudget = &lookupMemBudget{
						charge: func(n int64) error {
							if n <= 0 {
								return nil
							}
							rem -= n
							if rem < 0 {
								return ErrMemoryLimitExceeded
							}
							return nil
						},
						release: func(n int64) {
							if n > 0 {
								rem += n
							}
						},
						remaining: func() int64 { return rem },
					}
				}
				fVals := make([]Value, len(spec.ForeignFields))
				for fi, fn := range spec.ForeignFields {
					var fv Value
					if scratch.Projected[fi].Kind == collections.ProjectedScalarOther {
						if projBudget != nil {
							fv, err = extractLookupStructuredFieldValueBounded(docFmt, scratch.DocBuf, fn, mat, scratch, cp.opts.NullSemantics == NullSemanticsMongo, projBudget)
						} else {
							fv, err = extractLookupStructuredFieldValue(docFmt, scratch.DocBuf, fn, mat, scratch, cp.opts.NullSemantics == NullSemanticsMongo)
						}
						if err != nil {
							if maxMem > 0 {
								scratch.DocBuf = nil
								scratch.JSONBuf = nil
							}
							return nil, 0, err
						}
					} else {
						fv = ValueFromProjectedScalar(scratch.Projected[fi])
						if projBudget != nil {
							if extra := ValueApproxBytes(fv) - valueElemSize; extra > 0 {
								if cErr := projBudget.chargeBytes(extra); cErr != nil {
									scratch.DocBuf = nil
									return nil, 0, cErr
								}
							}
						}
					}
					fVals[fi] = CloneValueOwned(fv)
				}
				obj = buildProjectedForeignObject(spec.ForeignFields, fVals)
			} else {
				var rowBudget *lookupMemBudget
				if maxMem > 0 {
					rem := maxMem - memUsed - docLiveBytes
					if rem <= 0 {
						scratch.DocBuf = nil
						return nil, 0, ErrMemoryLimitExceeded
					}
					rowBudget = &lookupMemBudget{
						charge: func(n int64) error {
							if n <= 0 {
								return nil
							}
							rem -= n
							if rem < 0 {
								return ErrMemoryLimitExceeded
							}
							return nil
						},
						release: func(n int64) {
							if n > 0 {
								rem += n
							}
						},
						remaining: func() int64 { return rem },
					}
				}
				obj, err = decodeDocumentAsObjectOpts(docFmt, keyBytes, scratch.DocBuf, mat, scratch, cp.opts.NullSemantics == NullSemanticsMongo, true, rowBudget)
				if err != nil {
					if maxMem > 0 {
						scratch.DocBuf = nil
						scratch.JSONBuf = nil
					}
					return nil, 0, err
				}
			}
			var tailBudget *lookupMemBudget
			if maxMem > 0 {
				rem := maxMem - memUsed - docLiveBytes - ValueApproxBytes(obj)
				if rem <= 0 {
					scratch.DocBuf = nil
					return nil, 0, ErrMemoryLimitExceeded
				}
				tailBudget = &lookupMemBudget{
					charge: func(n int64) error {
						if n <= 0 {
							return nil
						}
						rem -= n
						if rem < 0 {
							return ErrMemoryLimitExceeded
						}
						return nil
					},
					release: func(n int64) {
						if n > 0 {
							rem += n
						}
					},
					remaining: func() int64 { return rem },
				}
			}
			if needRawDoc {
				rawObj, err = decodeLookupRawDoc(docFmt, scratch.DocBuf, spec.RawDocFields, mat, scratch, cp.opts.NullSemantics == NullSemanticsMongo, tailBudget)
				if err != nil {
					if maxMem > 0 {
						scratch.DocBuf = nil
						scratch.JSONBuf = nil
					}
					return nil, 0, err
				}
			}
			rawBSONVal := NullValue()
			if needRawBSONDoc && docFmt == collections.DocumentFormatBSON && len(scratch.DocBuf) > 0 {
				if err := tailBudget.chargeBytes(int64(len(scratch.DocBuf)) + 2*valueElemSize); err != nil {
					scratch.DocBuf = nil
					return nil, 0, err
				}
				rawBSONVal = BytesValue(bytes.Clone(scratch.DocBuf))
			}
			stats.FullDocsMaterialized++
			if maxMem > 0 {
				scratch.DocBuf = nil
				scratch.JSONBuf = nil
			}
			if err := addForeignMatch(CloneValueOwned(k), obj, rawObj, rawBSONVal); err != nil {
				return nil, 0, err
			}
			scratch.RowArena.Reset()
		}

	case foreignIdxName != "":
		// Strategy 2: chunked IndexedPredicateIn (512 keys/batch) via VisitRowsWithIndexes.
		// Both indexed visitor backends check RLS on the pinned raw document
		// before invoking the callback, so trust their raw-document decision.
		projFields := spec.ForeignFields
		needFullObj := len(projFields) == 0
		var reqFields []string
		if !needFullObj {
			reqFields = append([]string{spec.ForeignField}, projFields...)
		} else {
			reqFields = []string{spec.ForeignField}
		}

		scratch := AcquireExecutorScratch(maxMem)
		defer scratch.Release()
		var mat *collections.StoredDocumentJSONMaterializer
		if foreignFmt == collections.DocumentFormatTemplateV1 {
			mat, err = foreignCol.NewStoredDocumentJSONMaterializer()
			if err != nil {
				return nil, 0, err
			}
			defer mat.Close()
		}

		for start := 0; start < len(uniqueKeys); start += lookupIndexBatchSize {
			if err := ctx.Err(); err != nil {
				return nil, 0, err
			}
			end := start + lookupIndexBatchSize
			if end > len(uniqueKeys) {
				end = len(uniqueKeys)
			}
			batchVals := make([]any, end-start)
			for i := start; i < end; i++ {
				batchVals[i-start] = ValueToAny(uniqueKeys[i])
			}
			includeRawDoc := needFullObj || needAnyRaw
			var maxSingleRawBytes int64
			var maxDecodeBytes int64
			var chargeLiveRaw func(int64) error
			var remDecodeBytes func() (int64, error)
			if maxMem > 0 {
				rem := maxMem - memUsed
				if rem <= 0 {
					return nil, 0, ErrMemoryLimitExceeded
				}
				maxDecodeBytes = rem
				if includeRawDoc {
					maxSingleRawBytes = rem
				}
				chargeLiveRaw = func(delta int64) error {
					if delta == 0 {
						return nil
					}
					if delta > 0 {
						next := memUsed + delta
						if next > maxMem {
							return ErrMemoryLimitExceeded
						}
						memUsed = next
						if memUsed > stats.MemoryBytesUsed {
							stats.MemoryBytesUsed = memUsed
						}
						return nil
					}
					memUsed += delta
					return nil
				}
				remDecodeBytes = func() (int64, error) {
					r := maxMem - memUsed
					if r <= 0 {
						return 0, ErrMemoryLimitExceeded
					}
					return r, nil
				}
			}
			var remScanDocs int64
			var enforceScanDocs bool
			if cp.opts.MaxScanDocs > 0 {
				enforceScanDocs = true
				remScanDocs = cp.opts.MaxScanDocs - stats.PrimaryDocsRead
				if remScanDocs < 0 {
					remScanDocs = 0
				}
			}
			var batchVisited int64
			var batchExtraReads int64
			diag, err := foreignView.VisitRowsWithIndexes(ctx, collections.IndexedRowQueryRequest{
				Predicates: []collections.IndexedScalarPredicate{
					{
						IndexName: foreignIdxName,
						Op:        collections.IndexedPredicateIn,
						Values:    batchVals,
					},
				},
				ProjectFields:             reqFields,
				IncludeRawDoc:             includeRawDoc,
				IncludeRawDocOnStructured: true,
				MaxRawDocBytes:            maxSingleRawBytes,
				MaxDecodeBytes:            maxDecodeBytes,
				RemainingDecodeBytes:      remDecodeBytes,
				MaxScanDocs:               remScanDocs,
				EnforceMaxScanDocs:        enforceScanDocs,
				ChargeLiveRawBytes:        chargeLiveRaw,
			}, func(r collections.IndexedRowResult) (bool, error) {
				batchVisited++
				if cp.opts.MaxScanDocs > 0 && stats.PrimaryDocsRead+batchVisited+batchExtraReads > cp.opts.MaxScanDocs {
					return false, ErrScanLimitExceeded
				}
				var rowBudget *lookupMemBudget
				var rowCharged int64
				if maxMem > 0 {
					rowBudget = &lookupMemBudget{
						charge: func(n int64) error {
							if n <= 0 {
								return nil
							}
							if memUsed+rowCharged+n > maxMem {
								return ErrMemoryLimitExceeded
							}
							rowCharged += n
							return nil
						},
						release: func(n int64) {
							if n > 0 {
								rowCharged -= n
								if rowCharged < 0 {
									rowCharged = 0
								}
							}
						},
						remaining: func() int64 {
							return maxMem - memUsed - rowCharged
						},
					}
				}
				fkBorrowed := ValueFromProjectedScalar(r.Values[0])
				if err := rowBudget.chargeBytes(ValueApproxBytes(fkBorrowed)); err != nil {
					return false, err
				}
				fk := CloneValueOwned(fkBorrowed)
				var obj Value
				var rawObj Value
				if !needFullObj {
					var docLoaded, docFound bool
					var rowFmt collections.DocumentFormat
					var docBytes []byte
					if len(r.RawDoc) > 0 {
						docBytes = r.RawDoc
						rowFmt = r.DocFormat
						docLoaded = true
						docFound = true
					}
					var templateJSONCharged int64
					defer func() {
						if templateJSONCharged > 0 {
							memUsed -= templateJSONCharged
							templateJSONCharged = 0
						}
						if maxMem > 0 && scratch.JSONBuf != nil {
							scratch.JSONBuf = nil
						}
					}()
					ensureBoundedTemplateJSON := func() error {
						if !docFound || len(docBytes) == 0 || rowFmt != collections.DocumentFormatTemplateV1 || docBytes[0] == '{' {
							return nil
						}
						if mat == nil {
							return fmt.Errorf("%w: template-v1 decode requires JSON materializer", ErrUnsupportedPlan)
						}
						var mErr error
						if maxMem > 0 {
							rem := maxMem - memUsed - rowCharged
							if rem <= 0 {
								return ErrMemoryLimitExceeded
							}
							scratch.JSONBuf, mErr = mat.MaterializeJSONIntoWithMaxBytes(scratch.JSONBuf[:0], docBytes, rem)
							if errors.Is(mErr, collections.ErrIndexedRawDocBudgetExceeded) {
								scratch.JSONBuf = nil
								return ErrMemoryLimitExceeded
							}
							if mErr != nil {
								scratch.JSONBuf = nil
								return mErr
							}
							bufCap := int64(cap(scratch.JSONBuf))
							if memUsed+rowCharged+bufCap > maxMem {
								scratch.JSONBuf = nil
								return ErrMemoryLimitExceeded
							}
							memUsed += bufCap
							templateJSONCharged = bufCap
							if memUsed+rowCharged > stats.MemoryBytesUsed {
								stats.MemoryBytesUsed = memUsed + rowCharged
							}
						} else {
							scratch.JSONBuf, mErr = mat.MaterializeJSONInto(scratch.JSONBuf[:0], docBytes)
							if mErr != nil {
								return mErr
							}
						}
						docBytes = scratch.JSONBuf
						rowFmt = collections.DocumentFormatJSON
						return nil
					}
					fVals := make([]Value, len(projFields))
					for fi, fn := range projFields {
						var fv Value
						if r.Values[fi+1].Kind == collections.ProjectedScalarOther {
							if !docLoaded {
								if cp.opts.MaxScanDocs > 0 && stats.PrimaryDocsRead+batchVisited+batchExtraReads >= cp.opts.MaxScanDocs {
									return false, ErrScanLimitExceeded
								}
								scratch.DocBuf, rowFmt, docFound, err = foreignView.GetIntoWithFormat(r.ID, scratch.DocBuf[:0])
								if err != nil {
									return false, err
								}
								batchExtraReads++
								docBytes = scratch.DocBuf
								docLoaded = true
							}
							if docFound && len(docBytes) > 0 {
								if err := ensureBoundedTemplateJSON(); err != nil {
									return false, err
								}
								fv, err = extractLookupStructuredFieldValueBounded(rowFmt, docBytes, fn, mat, scratch, cp.opts.NullSemantics == NullSemanticsMongo, rowBudget)
								if err != nil {
									return false, err
								}
							} else {
								fv = NullValue()
							}
							fVals[fi] = fv
						} else {
							fvBorrowed := ValueFromProjectedScalar(r.Values[fi+1])
							if err := rowBudget.chargeBytes(ValueApproxBytes(fvBorrowed)); err != nil {
								return false, err
							}
							fVals[fi] = CloneValueOwned(fvBorrowed)
						}
					}
					obj = buildProjectedForeignObject(projFields, fVals)
					rawBSONVal := NullValue()
					if needAnyRaw {
						if !docLoaded {
							if cp.opts.MaxScanDocs > 0 && stats.PrimaryDocsRead+batchVisited+batchExtraReads >= cp.opts.MaxScanDocs {
								return false, ErrScanLimitExceeded
							}
							scratch.DocBuf, rowFmt, docFound, err = foreignView.GetIntoWithFormat(r.ID, scratch.DocBuf[:0])
							if err != nil {
								return false, err
							}
							batchExtraReads++
							docBytes = scratch.DocBuf
							docLoaded = true
						}
						if !docFound {
							scratch.RowArena.Reset()
							return true, nil
						}
						if needRawDoc {
							if err := ensureBoundedTemplateJSON(); err != nil {
								return false, err
							}
							rawObj, err = decodeLookupRawDoc(rowFmt, docBytes, spec.RawDocFields, mat, scratch, cp.opts.NullSemantics == NullSemanticsMongo, rowBudget)
							if err != nil {
								return false, err
							}
							if len(spec.RawDocFields) == 0 {
								stats.FullDocsMaterialized++
							}
						}
						if needRawBSONDoc && rowFmt == collections.DocumentFormatBSON && len(docBytes) > 0 {
							if err := rowBudget.chargeBytes(int64(len(docBytes)) + 2*valueElemSize); err != nil {
								return false, err
							}
							rawBSONVal = BytesValue(bytes.Clone(docBytes))
						}
					}
					if err := addForeignMatch(fk, obj, rawObj, rawBSONVal); err != nil {
						return false, err
					}
					scratch.RowArena.Reset()
					return true, nil
				}
				var (
					found    bool
					docFmt   collections.DocumentFormat
					docBytes []byte
				)
				if len(r.RawDoc) > 0 {
					docBytes = r.RawDoc
					docFmt = r.DocFormat
					found = true
				} else {
					if cp.opts.MaxScanDocs > 0 && stats.PrimaryDocsRead+batchVisited+batchExtraReads >= cp.opts.MaxScanDocs {
						return false, ErrScanLimitExceeded
					}
					scratch.DocBuf, docFmt, found, err = foreignView.GetIntoWithFormat(r.ID, scratch.DocBuf[:0])
					if err != nil {
						return false, err
					}
					batchExtraReads++
					docBytes = scratch.DocBuf
				}
				if !found {
					return true, nil
				}
				if foreignRLSEnforced {
					checkDoc := docBytes
					if docFmt == collections.DocumentFormatTemplateV1 && mat != nil && len(checkDoc) > 0 {
						var matErr error
						if maxMem > 0 {
							rem := maxMem - memUsed - rowCharged
							if rem <= 0 {
								return false, ErrMemoryLimitExceeded
							}
							checkDoc, matErr = mat.MaterializeJSONIntoWithMaxBytes(nil, checkDoc, rem)
							if errors.Is(matErr, collections.ErrIndexedRawDocBudgetExceeded) {
								return false, ErrMemoryLimitExceeded
							}
						} else {
							checkDoc, matErr = mat.StoredDocumentJSON(checkDoc)
						}
						if matErr != nil {
							return false, matErr
						}
					}
					allowed, rlsErr := foreignCol.CheckRLSRead(ctx, foreignRLSRes.Principal, foreignRLSRes.Policy, checkDoc)
					if rlsErr != nil {
						return false, rlsErr
					}
					if !allowed {
						scratch.RowArena.Reset()
						return true, nil
					}
				}
				obj, err = decodeDocumentAsObjectOpts(docFmt, r.ID, docBytes, mat, scratch, cp.opts.NullSemantics == NullSemanticsMongo, true, rowBudget)
				if err != nil {
					return false, err
				}
				if needRawDoc {
					rawObj, err = decodeLookupRawDoc(docFmt, docBytes, spec.RawDocFields, mat, scratch, cp.opts.NullSemantics == NullSemanticsMongo, rowBudget)
					if err != nil {
						return false, err
					}
				}
				rawBSONVal := NullValue()
				if needRawBSONDoc && docFmt == collections.DocumentFormatBSON && len(docBytes) > 0 {
					if err := rowBudget.chargeBytes(int64(len(docBytes)) + 2*valueElemSize); err != nil {
						return false, err
					}
					rawBSONVal = BytesValue(bytes.Clone(docBytes))
				}
				stats.FullDocsMaterialized++
				if err := addForeignMatch(fk, obj, rawObj, rawBSONVal); err != nil {
					return false, err
				}
				scratch.RowArena.Reset()
				return true, nil
			})
			stats.IndexCandidates += diag.IndexCandidates
			batchScanned := diag.DocsScanned
			if diag.RowsFetched > batchScanned {
				batchScanned = diag.RowsFetched
			}
			if batchVisited > batchScanned {
				batchScanned = batchVisited
			}
			stats.PrimaryDocsRead += batchScanned + batchExtraReads
			if err != nil {
				if errors.Is(err, collections.ErrIndexedRawDocBudgetExceeded) {
					return nil, 0, ErrMemoryLimitExceeded
				}
				if errors.Is(err, collections.ErrIndexedScanLimitExceeded) {
					return nil, 0, ErrScanLimitExceeded
				}
				return nil, 0, err
			}
		}

	default:
		// Strategy 3: columnar semi-join IN pushdown (when eligible) or parallel
		// bounded-memory row scan fallback.
		workers := cp.opts.Workers
		if workers <= 0 {
			workers = runtime.GOMAXPROCS(0)
			if workers < 1 {
				workers = 1
			}
		}

		checkKeyNeeded := func(cand Value) bool {
			fh := HashValue(cand)
			for _, idx := range seenHashes[fh] {
				if ValuesEqualForGroup(uniqueKeys[idx], cand, cp.opts.NullSemantics) {
					return true
				}
			}
			return false
		}

		usedColumnar := false
		if colMatches, handled, colErr := cp.tryLookupColumnarSemiJoin(
			ctx, foreignCol, foreignMeta, spec, uniqueKeys, checkKeyNeeded,
			foreignRLSEnforced, foreignRLSRes, workers, memUsed, maxMem, stats,
		); colErr != nil {
			return nil, 0, colErr
		} else if handled {
			usedColumnar = true
			sort.Slice(colMatches, func(i, j int) bool {
				if colMatches[i].partIdx != colMatches[j].partIdx {
					return colMatches[i].partIdx < colMatches[j].partIdx
				}
				return colMatches[i].rowIdx < colMatches[j].rowIdx
			})
			for _, m := range colMatches {
				if err := addForeignMatch(m.key, m.obj, Value{}, Value{}); err != nil {
					return nil, 0, err
				}
			}
		}

		if !usedColumnar {
			projFields := append([]string{spec.ForeignField}, spec.ForeignFields...)
			needFullObj := len(spec.ForeignFields) == 0

			type rowLookupMatch struct {
				docID []byte
				key   Value
				obj   Value
			}
			type rowLookupRawMatch struct {
				rowLookupMatch
				raw     Value
				rawBSON Value
			}
			var (
				mergeMu          sync.Mutex
				mergedMatches    []rowLookupMatch
				mergedRawMatches []rowLookupRawMatch
				totalDocs        atomic.Int64
				totalFullMats    atomic.Int64
				totalMem         atomic.Int64
			)
			totalMem.Store(memUsed)
			prevDocs := stats.PrimaryDocsRead

			scanOpts := collections.ParallelRowScanOptions{Workers: workers}
			var countedInRLS atomic.Bool
			if foreignRLSEnforced {
				scanOpts.BeforeRLSCheck = func() error {
					countedInRLS.Store(true)
					if cp.opts.MaxScanDocs > 0 {
						if prevDocs+totalDocs.Add(1) > cp.opts.MaxScanDocs {
							return ErrScanLimitExceeded
						}
					} else {
						totalDocs.Add(1)
					}
					return nil
				}
				if maxMem > 0 {
					scanOpts.MaxRLSMaterializeBytes = func() (int64, error) {
						return maxMem, nil
					}
					scanOpts.AdmitRLSMaterializeBytes = func(delta int64) error {
						if delta == 0 {
							return nil
						}
						if delta < 0 {
							totalMem.Add(delta)
							return nil
						}
						for {
							cur := totalMem.Load()
							if cur+delta > maxMem {
								return ErrMemoryLimitExceeded
							}
							if totalMem.CompareAndSwap(cur, cur+delta) {
								return nil
							}
						}
					}
				}
			}
			err = foreignCol.ScanBorrowedDocumentsParallel(ctx, scanOpts, func(_ int, next func() (collections.BorrowedDocumentRecord, bool, error)) error {
				proj, pErr := foreignCol.NewRowFieldProjector(projFields, collections.RowFieldProjectorOptions{})
				if pErr != nil {
					return pErr
				}
				defer proj.Close()

				var mat *collections.StoredDocumentJSONMaterializer
				if foreignFmt == collections.DocumentFormatTemplateV1 {
					mat, pErr = foreignCol.NewStoredDocumentJSONMaterializer()
					if pErr != nil {
						return pErr
					}
					defer mat.Close()
				}

				scratch := AcquireExecutorScratch(maxMem)
				defer scratch.Release()
				scratch.EnsureTuple(len(projFields))

				var (
					localMatches    []rowLookupMatch
					localRawMatches []rowLookupRawMatch
					localDocs       int64
					localFullMats   int64
					n               int64
				)
				for {
					if n&1023 == 0 {
						if err := ctx.Err(); err != nil {
							return err
						}
					}
					rec, ok, err := next()
					if err != nil {
						if errors.Is(err, collections.ErrIndexedRawDocBudgetExceeded) {
							return ErrMemoryLimitExceeded
						}
						return err
					}
					if !ok {
						break
					}
					if !countedInRLS.Load() {
						if cp.opts.MaxScanDocs > 0 {
							if prevDocs+totalDocs.Add(1) > cp.opts.MaxScanDocs {
								return ErrScanLimitExceeded
							}
						} else {
							localDocs++
						}
					}
					// Reserve against shared totalMem before decoding structured
					// foreign keys, fallback RLS materialization, full objects,
					// or cloning RawBSONDocAs so concurrent scan workers cannot
					// oversubscribe MaxMemoryBytes.
					var reserved int64
					reserveShared := func(want int64) error {
						if maxMem <= 0 || want <= 0 {
							return nil
						}
						for {
							cur := totalMem.Load()
							if cur+want > maxMem {
								return ErrMemoryLimitExceeded
							}
							if totalMem.CompareAndSwap(cur, cur+want) {
								reserved += want
								return nil
							}
						}
					}
					releaseReserved := func() {
						if reserved > 0 {
							totalMem.Add(-reserved)
							reserved = 0
						}
					}
					var workerBudget *lookupMemBudget
					if maxMem > 0 {
						workerBudget = &lookupMemBudget{
							charge: reserveShared,
							release: func(n int64) {
								if n > 0 {
									if n > reserved {
										n = reserved
									}
									totalMem.Add(-n)
									reserved -= n
								}
							},
							remaining: func() int64 {
								return maxMem - totalMem.Load()
							},
						}
					}
					if foreignRLSEnforced && !countedInRLS.Load() {
						checkDoc := rec.Document
						if foreignFmt == collections.DocumentFormatTemplateV1 && mat != nil && len(checkDoc) > 0 {
							var matErr error
							if maxMem > 0 {
								rem := maxMem - totalMem.Load()
								if rem <= 0 {
									releaseReserved()
									return ErrMemoryLimitExceeded
								}
								exactLen, lenErr := mat.MaterializedJSONLen(checkDoc, rem)
								if lenErr != nil {
									releaseReserved()
									if errors.Is(lenErr, collections.ErrIndexedRawDocBudgetExceeded) {
										return ErrMemoryLimitExceeded
									}
									return lenErr
								}
								if err := reserveShared(exactLen); err != nil {
									releaseReserved()
									return err
								}
								scratch.JSONBuf, matErr = mat.MaterializeJSONIntoWithMaxBytes(scratch.JSONBuf[:0], checkDoc, exactLen)
								if errors.Is(matErr, collections.ErrIndexedRawDocBudgetExceeded) {
									scratch.JSONBuf = nil
									releaseReserved()
									return ErrMemoryLimitExceeded
								}
								checkDoc = scratch.JSONBuf
							} else {
								checkDoc, matErr = mat.StoredDocumentJSON(checkDoc)
							}
							if matErr != nil {
								releaseReserved()
								return matErr
							}
						}
						allowed, rlsErr := foreignCol.CheckRLSRead(ctx, foreignRLSRes.Principal, foreignRLSRes.Policy, checkDoc)
						if rlsErr != nil {
							releaseReserved()
							return rlsErr
						}
						if !allowed {
							releaseReserved()
							continue
						}
						releaseReserved()
					}
					n++
					_, err = proj.Extract(rec.Document, scratch.Projected)
					if err != nil {
						releaseReserved()
						return err
					}
					var fk Value
					var fkCharged int64
					if scratch.Projected[0].Kind == collections.ProjectedScalarOther {
						fk, err = extractLookupStructuredFieldValueBounded(foreignFmt, rec.Document, spec.ForeignField, mat, scratch, cp.opts.NullSemantics == NullSemanticsMongo, workerBudget)
						if err != nil {
							releaseReserved()
							return err
						}
						fkCharged = reserved
					} else {
						fk = ValueFromProjectedScalar(scratch.Projected[0])
					}
					if cp.opts.NullSemantics == NullSemanticsSQL && fk.IsNullOrMissing() {
						releaseReserved()
						scratch.RowArena.Reset()
						continue
					}
					// Only retain foreign rows whose join key is needed by at least one local row!
					needed := checkKeyNeeded(fk)
					if !needed && cp.opts.NullSemantics == NullSemanticsMongo && fk.Kind == KindArray {
						for _, elem := range fk.Elems {
							if checkKeyNeeded(elem) {
								needed = true
								break
							}
						}
					}
					if !needed {
						releaseReserved()
						scratch.RowArena.Reset()
						continue
					}
					var obj Value
					if !needFullObj {
						fVals := make([]Value, len(spec.ForeignFields))
						for fi, fn := range spec.ForeignFields {
							var fv Value
							if scratch.Projected[fi+1].Kind == collections.ProjectedScalarOther {
								fv, err = extractLookupStructuredFieldValueBounded(foreignFmt, rec.Document, fn, mat, scratch, cp.opts.NullSemantics == NullSemanticsMongo, workerBudget)
								if err != nil {
									releaseReserved()
									return err
								}
								fVals[fi] = fv
							} else {
								fvBorrowed := ValueFromProjectedScalar(scratch.Projected[fi+1])
								if err := workerBudget.chargeBytes(ValueApproxBytes(fvBorrowed)); err != nil {
									releaseReserved()
									return err
								}
								fVals[fi] = CloneValueOwned(fvBorrowed)
							}
						}
						obj = buildProjectedForeignObject(spec.ForeignFields, fVals)
					} else {
						obj, err = decodeDocumentAsObjectOpts(foreignFmt, rec.ID, rec.Document, mat, scratch, cp.opts.NullSemantics == NullSemanticsMongo, true, workerBudget)
						if err != nil {
							releaseReserved()
							return err
						}
						localFullMats++
					}
					var rawObj Value
					if needRawDoc {
						rawObj, err = decodeLookupRawDoc(foreignFmt, rec.Document, spec.RawDocFields, mat, scratch, cp.opts.NullSemantics == NullSemanticsMongo, workerBudget)
						if err != nil {
							releaseReserved()
							return err
						}
						if !needFullObj && len(spec.RawDocFields) == 0 {
							localFullMats++
						}
					}
					rawBSONVal := NullValue()
					if needRawBSONDoc && foreignFmt == collections.DocumentFormatBSON && len(rec.Document) > 0 {
						if err := reserveShared(int64(len(rec.Document)) + 2*valueElemSize); err != nil {
							releaseReserved()
							return err
						}
						rawBSONVal = BytesValue(bytes.Clone(rec.Document))
					}
					fkExtra := ValueApproxBytes(fk) - fkCharged
					if fkExtra < 0 {
						fkExtra = 0
					}
					if err := reserveShared(fkExtra + int64(len(rec.ID)) + 32); err != nil {
						releaseReserved()
						return err
					}
					fkOwned := CloneValueOwned(fk)
					idCopy := bytes.Clone(rec.ID)
					rawBytes := int64(0)
					if needRawDoc {
						rawBytes += ValueApproxBytes(rawObj) + valueElemSize
					}
					if needRawBSONDoc {
						rawBytes += ValueApproxBytes(rawBSONVal) + valueElemSize
					}
					delta := ValueApproxBytes(fkOwned) + ValueApproxBytes(obj) + rawBytes + int64(len(idCopy)) + 32
					if maxMem > 0 {
						diff := delta - reserved
						if diff > 0 {
							if err := reserveShared(diff); err != nil {
								releaseReserved()
								return err
							}
						} else if diff < 0 {
							totalMem.Add(diff)
						}
						reserved = 0
					}
					match := rowLookupMatch{
						docID: idCopy,
						key:   fkOwned,
						obj:   obj,
					}
					if needAnyRaw {
						localRawMatches = append(localRawMatches, rowLookupRawMatch{
							rowLookupMatch: match,
							raw:            rawObj,
							rawBSON:        rawBSONVal,
						})
					} else {
						localMatches = append(localMatches, match)
					}
					scratch.RowArena.Reset()
				}
				if localDocs > 0 {
					totalDocs.Add(localDocs)
				}
				if localFullMats > 0 {
					totalFullMats.Add(localFullMats)
				}
				if len(localMatches) > 0 || len(localRawMatches) > 0 {
					mergeMu.Lock()
					if len(localMatches) > 0 {
						mergedMatches = append(mergedMatches, localMatches...)
					}
					if len(localRawMatches) > 0 {
						mergedRawMatches = append(mergedRawMatches, localRawMatches...)
					}
					mergeMu.Unlock()
				}
				return nil
			})
			if err != nil {
				return nil, 0, err
			}
			stats.PrimaryDocsRead += totalDocs.Load()
			stats.FullDocsMaterialized += totalFullMats.Load()

			if needAnyRaw {
				sort.Slice(mergedRawMatches, func(i, j int) bool {
					return bytes.Compare(mergedRawMatches[i].docID, mergedRawMatches[j].docID) < 0
				})
				for _, m := range mergedRawMatches {
					if err := addForeignMatch(m.key, m.obj, m.raw, m.rawBSON); err != nil {
						return nil, 0, err
					}
				}
			} else {
				sort.Slice(mergedMatches, func(i, j int) bool {
					return bytes.Compare(mergedMatches[i].docID, mergedMatches[j].docID) < 0
				})
				for _, m := range mergedMatches {
					if err := addForeignMatch(m.key, m.obj, Value{}, Value{}); err != nil {
						return nil, 0, err
					}
				}
			}
		}
	}

	if memUsed > stats.MemoryBytesUsed {
		stats.MemoryBytesUsed = memUsed
	}

	// Probe foreignMap for each local row and emit joined rows according to JoinKind.
	out := make([]stagedRow, 0, len(rows))
	var matchScratch []Value
	var matchRawScratch []Value
	var matchRawBSONScratch []Value
	outMem := memUsed
	for i := range rows {
		if i&1023 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, 0, err
			}
		}
		r := rows[i]
		var lv Value
		if cp.lookupLocalIdx == specialSlotID {
			lv = StringBytesValue(r.id)
		} else if cp.lookupLocalIdx >= 0 && cp.lookupLocalIdx < len(r.tuple) {
			lv = r.tuple[cp.lookupLocalIdx]
			if len(cp.lookupLocalSubPath) > 0 {
				lv = traverseObjectPath(lv, cp.lookupLocalSubPath)
			}
		}
		matchScratch = matchScratch[:0]
		if needRawDoc {
			matchRawScratch = matchRawScratch[:0]
		}
		if needRawBSONDoc {
			matchRawBSONScratch = matchRawBSONScratch[:0]
		}
		if cp.opts.NullSemantics == NullSemanticsMongo && lv.Kind == KindArray && len(lv.Elems) == 0 {
			lv = NullValue()
		}
		if cp.opts.NullSemantics == NullSemanticsMongo && lv.Kind == KindArray {
			var seenSeqs []int
			var seenSeqSet map[int]struct{}
			var seenLocalKeys map[uint64][]Value
			if len(lv.Elems) > 8 {
				seenLocalKeys = make(map[uint64][]Value, len(lv.Elems))
			}
			for ei, elem := range lv.Elems {
				h := HashValue(elem)
				dup := false
				if seenLocalKeys != nil {
					for _, prev := range seenLocalKeys[h] {
						if ValuesEqualForGroup(prev, elem, cp.opts.NullSemantics) {
							dup = true
							break
						}
					}
					if !dup {
						seenLocalKeys[h] = append(seenLocalKeys[h], elem)
					}
				} else {
					for pi := 0; pi < ei; pi++ {
						if ValuesEqualForGroup(lv.Elems[pi], elem, cp.opts.NullSemantics) {
							dup = true
							break
						}
					}
				}
				if dup {
					continue
				}
				for _, m := range foreignMap[h] {
					if ValuesEqualForGroup(m.key, elem, cp.opts.NullSemantics) {
						if seenSeqSet != nil {
							if _, ok := seenSeqSet[m.docSeq]; !ok {
								seenSeqSet[m.docSeq] = struct{}{}
								matchScratch = append(matchScratch, m.obj)
								if needRawDoc {
									matchRawScratch = append(matchRawScratch, foreignRawDocs[m.docSeq-1])
								}
								if needRawBSONDoc {
									matchRawBSONScratch = append(matchRawBSONScratch, foreignRawBSONDocs[m.docSeq-1])
								}
							}
						} else {
							already := false
							for _, s := range seenSeqs {
								if s == m.docSeq {
									already = true
									break
								}
							}
							if !already {
								seenSeqs = append(seenSeqs, m.docSeq)
								if len(seenSeqs) > 8 {
									seenSeqSet = make(map[int]struct{}, len(seenSeqs)*2)
									for _, s := range seenSeqs {
										seenSeqSet[s] = struct{}{}
									}
								}
								matchScratch = append(matchScratch, m.obj)
								if needRawDoc {
									matchRawScratch = append(matchRawScratch, foreignRawDocs[m.docSeq-1])
								}
								if needRawBSONDoc {
									matchRawBSONScratch = append(matchRawBSONScratch, foreignRawBSONDocs[m.docSeq-1])
								}
							}
						}
					}
				}
			}
		} else if cp.opts.NullSemantics != NullSemanticsSQL || !lv.IsNullOrMissing() {
			h := HashValue(lv)
			for _, m := range foreignMap[h] {
				if ValuesEqualForGroup(m.key, lv, cp.opts.NullSemantics) {
					matchScratch = append(matchScratch, m.obj)
					if needRawDoc {
						matchRawScratch = append(matchRawScratch, foreignRawDocs[m.docSeq-1])
					}
					if needRawBSONDoc {
						matchRawBSONScratch = append(matchRawBSONScratch, foreignRawBSONDocs[m.docSeq-1])
					}
				}
			}
		}

		switch spec.JoinKind {
		case JoinLeftArray:
			if len(matchScratch) > 0 {
				outMem += int64(len(matchScratch)) * valueElemSize
				if maxMem > 0 && outMem > maxMem {
					return nil, 0, ErrMemoryLimitExceeded
				}
			}
			arr := make([]Value, len(matchScratch))
			copy(arr, matchScratch)
			r.tuple[cp.lookupAsIdx] = ArrayValue(arr)
			if needRawDoc {
				r.tuple[cp.lookupRawDocIdx] = NullValue()
			}
			if hasRawBSONSlot {
				r.tuple[cp.lookupRawBSONDocIdx] = NullValue()
			}
			out = append(out, r)

		case JoinInner:
			for mi, obj := range matchScratch {
				if mi&1023 == 0 {
					if err := ctx.Err(); err != nil {
						return nil, 0, err
					}
				}
				outMem += int64(len(r.tuple))*valueElemSize + int64(len(r.id)) + 64
				if maxMem > 0 && outMem > maxMem {
					return nil, 0, ErrMemoryLimitExceeded
				}
				tup := make([]Value, len(r.tuple))
				copy(tup, r.tuple)
				tup[cp.lookupAsIdx] = obj
				if needRawDoc {
					tup[cp.lookupRawDocIdx] = matchRawScratch[mi]
				}
				if needRawBSONDoc {
					tup[cp.lookupRawBSONDocIdx] = matchRawBSONScratch[mi]
				} else if hasRawBSONSlot {
					tup[cp.lookupRawBSONDocIdx] = NullValue()
				}
				out = append(out, stagedRow{
					id:       r.id,
					tuple:    tup,
					doc:      r.doc,
					score:    r.score,
					hasScore: r.hasScore,
				})
			}

		case JoinLeft:
			if len(matchScratch) == 0 {
				r.tuple[cp.lookupAsIdx] = NullValue()
				if needRawDoc {
					r.tuple[cp.lookupRawDocIdx] = NullValue()
				}
				if hasRawBSONSlot {
					r.tuple[cp.lookupRawBSONDocIdx] = NullValue()
				}
				out = append(out, r)
			} else {
				for mi, obj := range matchScratch {
					if mi&1023 == 0 {
						if err := ctx.Err(); err != nil {
							return nil, 0, err
						}
					}
					outMem += int64(len(r.tuple))*valueElemSize + int64(len(r.id)) + 64
					if maxMem > 0 && outMem > maxMem {
						return nil, 0, ErrMemoryLimitExceeded
					}
					tup := make([]Value, len(r.tuple))
					copy(tup, r.tuple)
					tup[cp.lookupAsIdx] = obj
					if needRawDoc {
						tup[cp.lookupRawDocIdx] = matchRawScratch[mi]
					}
					if needRawBSONDoc {
						tup[cp.lookupRawBSONDocIdx] = matchRawBSONScratch[mi]
					} else if hasRawBSONSlot {
						tup[cp.lookupRawBSONDocIdx] = NullValue()
					}
					out = append(out, stagedRow{
						id:       r.id,
						tuple:    tup,
						doc:      r.doc,
						score:    r.score,
						hasScore: r.hasScore,
					})
				}
			}
		}
	}
	if outMem > stats.MemoryBytesUsed {
		stats.MemoryBytesUsed = outMem
	}
	return out, outMem, nil
}

type columnarLookupMatch struct {
	partIdx int
	rowIdx  int
	key     Value
	obj     Value
}

func isColumnarIntZoneType(vt collections.ColumnStoreValueType) bool {
	switch vt {
	case collections.ColumnStoreValueInt64,
		collections.ColumnStoreValueInt32,
		collections.ColumnStoreValueInt16,
		collections.ColumnStoreValueInt8,
		collections.ColumnStoreValueUint32,
		collections.ColumnStoreValueUint16,
		collections.ColumnStoreValueUint8:
		return true
	default:
		return false
	}
}

func projectedScalarMatchesRLSPredicate(ps collections.ProjectedScalar, pred collections.RLSPredicate) (matched bool, needFullDoc bool) {
	if pred.Field == "" {
		return false, false
	}
	if pred.IsInt64 {
		switch ps.Kind {
		case collections.ProjectedScalarInt64:
			if pred.Op == collections.RLSPredicateEq {
				return ps.Int64 == pred.IntVal, false
			}
			if pred.Op == collections.RLSPredicateIn {
				for _, want := range pred.IntVals {
					if ps.Int64 == want {
						return true, false
					}
				}
				return false, false
			}
			return false, false
		case collections.ProjectedScalarMissing, collections.ProjectedScalarNull:
			return false, false
		default:
			return false, true
		}
	}
	switch ps.Kind {
	case collections.ProjectedScalarString:
		s := string(ps.Bytes)
		if pred.Op == collections.RLSPredicateEq {
			return s == pred.StrVal, false
		}
		if pred.Op == collections.RLSPredicateIn {
			for _, want := range pred.StrVals {
				if s == want {
					return true, false
				}
			}
			return false, false
		}
		return false, false
	case collections.ProjectedScalarMissing, collections.ProjectedScalarNull:
		return false, false
	default:
		return false, true
	}
}

// tryLookupColumnarSemiJoin pushes a small (<= 64 keys), homogeneous, non-Mongo
// scalar lookup IN predicate directly into ScanProjectedColumnsParallel with
// EnforceRLS: true so non-matching foreign parts/granules are pruned with
// PrimaryDocsRead == 0. Returns (nil, false, nil) to fall back to parallel row
// scan when ineligible or unsupported.
func (cp *CompiledPlan) tryLookupColumnarSemiJoin(
	ctx context.Context,
	foreignCol *collections.Collection,
	foreignMeta collections.CollectionMeta,
	spec *LookupSpec,
	uniqueKeys []Value,
	checkKeyNeeded func(Value) bool,
	foreignRLSEnforced bool,
	foreignRLSRes collections.RLSResolvedRead,
	workers int,
	baseMem int64,
	maxMem int64,
	stats *ExecutionStats,
) ([]columnarLookupMatch, bool, error) {
	if cp.opts.NullSemantics == NullSemanticsMongo || len(spec.ForeignFields) == 0 || spec.RawDocAs != "" || spec.RawBSONDocAs != "" {
		return nil, false, nil
	}
	if len(uniqueKeys) == 0 {
		return nil, false, nil
	}
	if foreignRLSEnforced && foreignRLSRes.RowCheckRequired {
		return nil, false, nil
	}
	if spec.ForeignField == "_id" || isMetadataField(spec.ForeignField) {
		return nil, false, nil
	}
	for _, fn := range spec.ForeignFields {
		if isMetadataField(fn) {
			return nil, false, nil
		}
	}

	// Require homogeneous key type: all KindInt64 or all KindString.
	firstKind := uniqueKeys[0].Kind
	if firstKind != KindInt64 && firstKind != KindString {
		return nil, false, nil
	}
	for i := 1; i < len(uniqueKeys); i++ {
		if uniqueKeys[i].Kind != firstKind {
			return nil, false, nil
		}
	}
	// Above 64 keys, only int64 domains whose span fits in uint32 use the
	// columnar path (via Int64DomainSet + O(1) [min, max] zone predicates).
	var domainSet *ordinalset.Int64DomainSet
	if len(uniqueKeys) > 64 {
		if firstKind != KindInt64 {
			return nil, false, nil
		}
		intKeys := make([]int64, len(uniqueKeys))
		for i, k := range uniqueKeys {
			intKeys[i] = k.I64
		}
		var ok bool
		domainSet, ok = ordinalset.NewInt64DomainSet(intKeys)
		if !ok {
			return nil, false, nil
		}
		defer domainSet.Release()
	}

	layout, err := collections.ResolveTypedStorageLayout(foreignMeta)
	if err != nil || !layout.Enabled || len(layout.Fields) == 0 {
		return nil, false, nil
	}
	fieldIdxByPath := make(map[string]int, len(layout.Fields))
	ambiguousPath := make(map[string]bool)
	for i, f := range layout.Fields {
		key := f.Path
		if key == "" {
			key = f.Name
		}
		if key == "" {
			continue
		}
		if _, exists := fieldIdxByPath[key]; exists {
			ambiguousPath[key] = true
			continue
		}
		fieldIdxByPath[key] = i
	}

	resolveCol := func(reqPath string) (collections.TypedStorageField, string, bool) {
		if reqPath == "" || ambiguousPath[reqPath] {
			return collections.TypedStorageField{}, "", false
		}
		idx, ok := fieldIdxByPath[reqPath]
		if !ok {
			return collections.TypedStorageField{}, "", false
		}
		f := layout.Fields[idx]
		if f.Owner != collections.TypedStorageOwnerColumnPart || !collections.ColumnarProjectedScanSupportsType(f.ValueType) {
			return collections.TypedStorageField{}, "", false
		}
		colName := f.Name
		if colName == "" {
			colName = f.Path
		}
		if colName == "" {
			return collections.TypedStorageField{}, "", false
		}
		// Reject order-independently if either the requested document path or
		// the resolved physical storage column name collides with any other
		// field's Name or Path across layout.Fields, since
		// ScanProjectedColumnsParallel resolves columns through a shared
		// Name/Path map.
		for fi := range layout.Fields {
			if fi == idx {
				continue
			}
			other := &layout.Fields[fi]
			if other.Name == reqPath || other.Path == reqPath ||
				other.Name == colName || other.Path == colName {
				return collections.TypedStorageField{}, "", false
			}
		}
		return f, colName, true
	}

	fkField, fkName, ok := resolveCol(spec.ForeignField)
	if !ok {
		return nil, false, nil
	}
	if firstKind == KindInt64 && !isColumnarIntZoneType(fkField.ValueType) {
		return nil, false, nil
	}
	if firstKind == KindString && fkField.ValueType != collections.ColumnStoreValueString {
		return nil, false, nil
	}

	colNames := make([]string, 1+len(spec.ForeignFields))
	colNames[0] = fkName
	for i, path := range spec.ForeignFields {
		_, name, exists := resolveCol(path)
		if !exists {
			return nil, false, nil
		}
		colNames[i+1] = name
	}

	var zonePreds []collections.ColumnZonePredicate
	if domainSet != nil {
		zonePreds = []collections.ColumnZonePredicate{
			{Column: colNames[0], Op: collections.ColumnZoneOpGte, IntVal: domainSet.MinKey()},
			{Column: colNames[0], Op: collections.ColumnZoneOpLte, IntVal: domainSet.MaxKey()},
		}
	} else {
		zp := collections.ColumnZonePredicate{
			Column: colNames[0],
			Op:     collections.ColumnZoneOpIn,
		}
		if firstKind == KindString {
			zp.IsString = true
			zp.StrSet = make([]string, len(uniqueKeys))
			for i, k := range uniqueKeys {
				zp.StrSet[i] = string(k.Bytes)
			}
		} else {
			zp.IntSet = make([]int64, len(uniqueKeys))
			for i, k := range uniqueKeys {
				zp.IntSet[i] = k.I64
			}
		}
		zonePreds = []collections.ColumnZonePredicate{zp}
	}

	var (
		scanCount     atomic.Int64
		totalMem      atomic.Int64
		workerTuples  = make([][]Value, workers)
		workerMatches = make([][]columnarLookupMatch, workers)
	)
	initialMem := baseMem
	if domainSet != nil {
		initialMem += int64(domainSet.MemBytes())
		if maxMem > 0 && initialMem > maxMem {
			return nil, false, ErrMemoryLimitExceeded
		}
	}
	totalMem.Store(initialMem)

	scanStats, err := foreignCol.ScanProjectedColumnsParallel(ctx, colNames, collections.ColumnarBatchScanOptions{
		Workers:                       workers,
		ZonePredicates:                zonePreds,
		EnforceRLS:                    true,
		SkipStringDictMaterialization: true,
		SkipDictBytesMaterialization:  true,
	}, func(workerID int, batch *collections.ProjectedColumnBatch) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if workerID < 0 || workerID >= workers {
			return collections.ErrColumnQueryPlanUnsupported
		}
		visCount := columnarBatchVisibleRows(batch)
		if n := scanCount.Add(visCount); cp.opts.MaxScanDocs > 0 && n > cp.opts.MaxScanDocs {
			return ErrScanLimitExceeded
		}
		if batch.Rows == 0 || visCount == 0 {
			return nil
		}
		tuple := workerTuples[workerID]
		if len(tuple) < len(colNames) {
			tuple = make([]Value, len(colNames))
			workerTuples[workerID] = tuple
		}
		local := workerMatches[workerID]
		for r := 0; r < batch.Rows; r++ {
			if r&1023 == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			if batch.Visible != nil && !batch.Visible[r] {
				continue
			}
			if domainSet != nil && batch.Columns[0].Kind == collections.ProjectedColumnInt64 {
				fkCol := &batch.Columns[0]
				if (fkCol.Missing != nil && fkCol.Missing[r]) || (fkCol.Valid != nil && !fkCol.Valid[r]) || r >= len(fkCol.Int64s) {
					continue
				}
				if !domainSet.ContainsInt64(fkCol.Int64s[r]) {
					continue
				}
			} else {
				fillTupleFromColumnBatch(tuple[:1], batch.Columns[:1], r)
				fk := tuple[0]
				if fk.IsNullOrMissing() || !checkKeyNeeded(fk) {
					continue
				}
			}
			fillTupleFromColumnBatch(tuple, batch.Columns, r)
			est := ValueApproxBytes(tuple[0]) + int64(len(spec.ForeignFields))*2*valueElemSize + 32
			for fi, fn := range spec.ForeignFields {
				est += int64(len(fn)) + ValueApproxBytes(tuple[fi+1])
			}
			var reservedCol int64
			if maxMem > 0 && est > 0 {
				for {
					cur := totalMem.Load()
					if cur+est > maxMem {
						return ErrMemoryLimitExceeded
					}
					if totalMem.CompareAndSwap(cur, cur+est) {
						reservedCol = est
						break
					}
				}
			}
			fkOwned := CloneValueOwned(tuple[0])
			fVals := make([]Value, len(spec.ForeignFields))
			for fi := range spec.ForeignFields {
				fVals[fi] = CloneValueOwned(tuple[fi+1])
			}
			obj := buildProjectedForeignObject(spec.ForeignFields, fVals)
			delta := ValueApproxBytes(fkOwned) + ValueApproxBytes(obj) + 32
			if maxMem > 0 {
				diff := delta - reservedCol
				if diff > 0 {
					for {
						cur := totalMem.Load()
						if cur+diff > maxMem {
							totalMem.Add(-reservedCol)
							return ErrMemoryLimitExceeded
						}
						if totalMem.CompareAndSwap(cur, cur+diff) {
							break
						}
					}
				} else if diff < 0 {
					totalMem.Add(diff)
				}
			}
			local = append(local, columnarLookupMatch{
				partIdx: batch.PartIdx,
				rowIdx:  r,
				key:     fkOwned,
				obj:     obj,
			})
		}
		workerMatches[workerID] = local
		return nil
	})
	if err != nil {
		if errors.Is(err, collections.ErrColumnQueryPlanUnsupported) {
			return nil, false, nil
		}
		return nil, false, err
	}

	stats.RowsExamined += scanCount.Load()
	recordColumnarScanStats(stats, scanStats)
	var mergedMatches []columnarLookupMatch
	for _, wm := range workerMatches {
		mergedMatches = append(mergedMatches, wm...)
	}
	return mergedMatches, true, nil
}

func decodeJSONBytesAsObjectSelected(jsonDoc []byte, fields []string, decodeExtJSON bool, budget *lookupMemBudget) (Value, error) {
	wanted := make(map[string]struct{}, len(fields))
	for _, fn := range fields {
		wanted[fn] = struct{}{}
	}
	// Pass 1: count matching key occurrences (including duplicates) and total
	// key bytes so we admit and allocate an exact-capacity kv slice with zero
	// geometric over-allocation or overlapping backing arrays.
	var (
		matchCount int
		keyBytes   int64
	)
	if err := jsonparser.ObjectEach(jsonDoc, func(key, _ []byte, _ jsonparser.ValueType, _ int) error {
		if _, ok := wanted[string(key)]; !ok {
			return nil
		}
		matchCount++
		keyBytes += int64(len(key))
		return nil
	}); err != nil {
		return NullValue(), err
	}
	if matchCount == 0 {
		return ObjectValue(nil), nil
	}
	if err := budget.chargeBytes(int64(matchCount)*2*valueElemSize + keyBytes); err != nil {
		return NullValue(), err
	}
	kv := make([]Value, 0, matchCount*2)
	err := jsonparser.ObjectEach(jsonDoc, func(key, val []byte, dt jsonparser.ValueType, _ int) error {
		k := string(key)
		if _, ok := wanted[k]; !ok {
			return nil
		}
		qv, err := parseJSONParserValueCharged(val, dt, decodeExtJSON, budget)
		if err != nil {
			return err
		}
		kv = append(kv, StringValue(k), qv)
		return nil
	})
	if err != nil {
		return NullValue(), err
	}
	return ObjectValue(kv), nil
}

func decodeLookupRawDoc(
	format collections.DocumentFormat,
	rawDoc []byte,
	fields []string,
	mat *collections.StoredDocumentJSONMaterializer,
	scratch *ExecutorScratch,
	decodeExtJSON bool,
	budget *lookupMemBudget,
) (Value, error) {
	if len(fields) == 0 {
		return decodeDocumentAsObjectOpts(format, nil, rawDoc, mat, scratch, decodeExtJSON, false, budget)
	}
	if len(rawDoc) == 0 {
		return ObjectValue(nil), nil
	}
	switch format {
	case collections.DocumentFormatBSON:
		if len(rawDoc) < 5 {
			return ObjectValue(nil), nil
		}
		want := make(map[string]struct{}, len(fields))
		for _, fn := range fields {
			want[fn] = struct{}{}
		}
		// Pass 1: count matching key occurrences (including repeated keys) and
		// key byte length so we admit and allocate an exact-capacity kv slice
		// before decoding values (zero geometric over-allocation).
		body := rawDoc[4 : len(rawDoc)-1]
		var (
			matchCount int
			keyBytes   int64
		)
		for scan := body; len(scan) > 0; {
			el, rest, ok := bsoncore.ReadElement(scan)
			if !ok {
				return NullValue(), fmt.Errorf("query: invalid BSON document element")
			}
			scan = rest
			k := el.Key()
			if _, ok := want[k]; !ok {
				continue
			}
			matchCount++
			keyBytes += int64(len(k))
		}
		if matchCount == 0 {
			return ObjectValue(nil), nil
		}
		if err := budget.chargeBytes(int64(matchCount)*2*valueElemSize + keyBytes); err != nil {
			return Value{}, err
		}
		kv := make([]Value, 0, matchCount*2)
		for len(body) > 0 {
			el, rest, ok := bsoncore.ReadElement(body)
			if !ok {
				return NullValue(), fmt.Errorf("query: invalid BSON document element")
			}
			body = rest
			k := el.Key()
			if _, ok := want[k]; !ok {
				continue
			}
			qv, err := bsonCoreValueToLookupRawDocValueBounded(el.Value(), nil, decodeExtJSON, budget)
			if err != nil {
				return Value{}, err
			}
			kv = append(kv, StringValue(k), qv)
		}
		return ObjectValue(kv), nil
	case collections.DocumentFormatTemplateV1:
		if mat == nil {
			return NullValue(), fmt.Errorf("%w: template-v1 object decode requires JSON materializer", ErrUnsupportedPlan)
		}
		var (
			err         error
			tplReserved int64
		)
		if budget != nil {
			rem := budget.remBytes()
			if rem <= 0 {
				return NullValue(), ErrMemoryLimitExceeded
			}
			scratch.JSONBuf, err = mat.MaterializeJSONIntoWithMaxBytes(scratch.JSONBuf[:0], rawDoc, rem)
			if errors.Is(err, collections.ErrIndexedRawDocBudgetExceeded) {
				scratch.JSONBuf = nil
				return NullValue(), ErrMemoryLimitExceeded
			}
		} else {
			scratch.JSONBuf, err = mat.MaterializeJSONInto(scratch.JSONBuf[:0], rawDoc)
		}
		if err != nil {
			if budget != nil {
				scratch.JSONBuf = nil
			}
			return NullValue(), err
		}
		if budget != nil {
			tplReserved = int64(cap(scratch.JSONBuf))
			if cErr := budget.chargeBytes(tplReserved); cErr != nil {
				scratch.JSONBuf = nil
				return NullValue(), cErr
			}
		}
		val, decErr := decodeJSONBytesAsObjectSelected(scratch.JSONBuf, fields, decodeExtJSON, budget)
		if budget != nil {
			scratch.JSONBuf = nil
			budget.releaseBytes(tplReserved)
		}
		return val, decErr
	default:
		return decodeJSONBytesAsObjectSelected(rawDoc, fields, decodeExtJSON, budget)
	}
}

func buildProjectedForeignObject(fields []string, vals []Value) Value {
	hasNestedOrEscaped := false
	for _, fn := range fields {
		if strings.ContainsAny(fn, ".\\") {
			hasNestedOrEscaped = true
			break
		}
	}
	if !hasNestedOrEscaped {
		kv := make([]Value, 0, len(fields)*2)
		for i, fn := range fields {
			kv = append(kv, StringValue(fn), vals[i])
		}
		return ObjectValue(kv)
	}
	var root []Value
	for i, fn := range fields {
		parts, err := collections.SplitEscapedFieldPath(fn)
		if err != nil {
			parts = []string{fn}
		}
		root = setNestedObjectField(root, parts, vals[i])
	}
	return ObjectValue(root)
}

func setNestedObjectField(kv []Value, parts []string, val Value) []Value {
	if len(parts) == 0 {
		return kv
	}
	key := parts[0]
	if len(parts) == 1 {
		for i := 0; i+1 < len(kv); i += 2 {
			if kv[i].Kind == KindString && string(kv[i].Bytes) == key {
				kv[i+1] = val
				return kv
			}
		}
		return append(kv, StringValue(key), val)
	}
	for i := 0; i+1 < len(kv); i += 2 {
		if kv[i].Kind == KindString && string(kv[i].Bytes) == key {
			if kv[i+1].Kind != KindObject {
				if val.Kind == KindMissing {
					return kv
				}
				kv[i+1] = ObjectValue(setNestedObjectField(nil, parts[1:], val))
				return kv
			}
			kv[i+1] = ObjectValue(setNestedObjectField(kv[i+1].Elems, parts[1:], val))
			return kv
		}
	}
	child := setNestedObjectField(nil, parts[1:], val)
	return append(kv, StringValue(key), ObjectValue(child))
}

func findSingleOrPrefixIndex(meta collections.CollectionMeta, field string) (string, collections.IndexValueType) {
	for _, idx := range meta.Indexes {
		if idx.Sparse || idx.PartialFilter != nil || idx.MultiKey || meta.Options.AllowArrayValuesInIndex {
			continue
		}
		comps := indexComponentFields(idx)
		if len(comps) > 0 && comps[0] == field {
			return idx.Name, idx.ValueType
		}
	}
	return "", ""
}

func splitUnnestPath(path string) []string {
	p := strings.TrimSpace(path)
	p = strings.TrimPrefix(p, "$.")
	p = strings.TrimPrefix(p, "$")
	if p == "" {
		return nil
	}
	return strings.Split(p, ".")
}

// extractStructuredFieldValue decodes a non-scalar (array or object) field from
// rawDoc into a typed KindArray/KindObject Value when RowFieldProjector emits
// ProjectedScalarOther. Scalar fields never invoke this helper.
func extractStructuredFieldValueBounded(
	format collections.DocumentFormat,
	rawDoc []byte,
	fieldPath string,
	mat *collections.StoredDocumentJSONMaterializer,
	scratch *ExecutorScratch,
	decodeExtJSON bool,
	budget *lookupMemBudget,
) (Value, error) {
	if budget == nil {
		return extractStructuredFieldValue(format, rawDoc, fieldPath, mat, scratch, decodeExtJSON)
	}
	if len(rawDoc) == 0 {
		return MissingValue(), nil
	}
	parts, err := collections.SplitEscapedFieldPath(fieldPath)
	if err != nil {
		parts = splitUnnestPath(fieldPath)
	}
	if len(parts) == 0 {
		return MissingValue(), nil
	}
	if format == collections.DocumentFormatBSON {
		rv, err := bsoncore.Document(rawDoc).LookupErr(parts...)
		if err != nil {
			return MissingValue(), nil
		}
		if rv.Type == bsoncore.TypeDecimal128 {
			h, l, ok := rv.Decimal128OK()
			if !ok {
				return Value{}, fmt.Errorf("%w: invalid BSON Decimal128", ErrUnsupportedPlan)
			}
			ds := bson.NewDecimal128(h, l).String()
			if r, rok := new(big.Rat).SetString(ds); rok && r.IsInt() {
				if num := r.Num(); num.IsInt64() {
					return Int64Value(num.Int64()), nil
				}
			}
			return Value{}, fmt.Errorf("%w: BSON Decimal128 %s is not an exact int64", ErrUnsupportedPlan, ds)
		}
		return bsonCoreValueToQueryValueOptsBounded(rv, nil, decodeExtJSON, budget)
	}
	jsonDoc := rawDoc
	var tplReserved int64
	if format == collections.DocumentFormatTemplateV1 && rawDoc[0] != '{' {
		if mat == nil {
			return NullValue(), nil
		}
		rem := budget.remBytes()
		if rem <= 0 {
			return Value{}, ErrMemoryLimitExceeded
		}
		var mErr error
		scratch.JSONBuf, mErr = mat.MaterializeJSONIntoWithMaxBytes(scratch.JSONBuf[:0], rawDoc, rem)
		if errors.Is(mErr, collections.ErrIndexedRawDocBudgetExceeded) {
			scratch.JSONBuf = nil
			return Value{}, ErrMemoryLimitExceeded
		}
		if mErr != nil {
			scratch.JSONBuf = nil
			return Value{}, mErr
		}
		jsonDoc = scratch.JSONBuf
		tplReserved = int64(cap(scratch.JSONBuf))
		if cErr := budget.chargeBytes(tplReserved); cErr != nil {
			scratch.JSONBuf = nil
			return Value{}, cErr
		}
		defer func() {
			scratch.JSONBuf = nil
			budget.releaseBytes(tplReserved)
		}()
	}
	rawVal, dt, found, rErr := resolveStructuredJSONPathRawBytes(jsonDoc, parts, false)
	if rErr != nil {
		return Value{}, rErr
	}
	if !found {
		return MissingValue(), nil
	}
	return parseJSONParserValueCharged(rawVal, dt, decodeExtJSON, budget)
}

func extractStructuredFieldValue(
	format collections.DocumentFormat,
	rawDoc []byte,
	fieldPath string,
	mat *collections.StoredDocumentJSONMaterializer,
	scratch *ExecutorScratch,
	decodeExtJSON bool,
) (Value, error) {
	if len(rawDoc) == 0 {
		return MissingValue(), nil
	}
	parts, err := collections.SplitEscapedFieldPath(fieldPath)
	if err != nil {
		parts = splitUnnestPath(fieldPath)
	}
	if len(parts) == 0 {
		return MissingValue(), nil
	}
	if format == collections.DocumentFormatBSON {
		rv, err := bsoncore.Document(rawDoc).LookupErr(parts...)
		if err != nil {
			return MissingValue(), nil
		}
		if rv.Type == bsoncore.TypeDecimal128 {
			h, l, ok := rv.Decimal128OK()
			if !ok {
				return Value{}, fmt.Errorf("%w: invalid BSON Decimal128", ErrUnsupportedPlan)
			}
			ds := bson.NewDecimal128(h, l).String()
			if r, rok := new(big.Rat).SetString(ds); rok && r.IsInt() {
				if num := r.Num(); num.IsInt64() {
					return Int64Value(num.Int64()), nil
				}
			}
			return Value{}, fmt.Errorf("%w: BSON Decimal128 %s is not an exact int64", ErrUnsupportedPlan, ds)
		}
		return bsonCoreValueToQueryValueOpts(rv, &scratch.RowArena, decodeExtJSON)
	}
	jsonDoc := rawDoc
	if format == collections.DocumentFormatTemplateV1 {
		if mat == nil {
			return NullValue(), nil
		}
		var err error
		scratch.JSONBuf, err = mat.MaterializeJSONInto(scratch.JSONBuf[:0], rawDoc)
		jsonDoc = scratch.JSONBuf
		if err != nil {
			return Value{}, err
		}
		scratch.JSONBuf = jsonDoc[:0]
	}
	needsObjectWalk := false
	for _, seg := range parts {
		if (len(seg) >= 2 && seg[0] == '[' && seg[len(seg)-1] == ']') || strings.ContainsAny(seg, `\"`) {
			needsObjectWalk = true
			break
		}
	}
	if !needsObjectWalk {
		val, dt, _, err := jsonparser.Get(jsonDoc, parts...)
		if err != nil {
			if err == jsonparser.KeyPathNotFoundError {
				return MissingValue(), nil
			}
			return Value{}, err
		}
		return parseJSONParserValueOpts(val, dt, &scratch.RowArena, decodeExtJSON)
	}
	cur := jsonDoc
	dt := jsonparser.Object
	for _, seg := range parts {
		if dt != jsonparser.Object {
			return MissingValue(), nil
		}
		if (len(seg) >= 2 && seg[0] == '[' && seg[len(seg)-1] == ']') || strings.ContainsAny(seg, `\"`) {
			var foundVal []byte
			var foundType jsonparser.ValueType
			found := false
			err := jsonparser.ObjectEach(cur, func(key, value []byte, dataType jsonparser.ValueType, _ int) error {
				if found {
					return nil
				}
				if string(key) == seg {
					foundVal = value
					foundType = dataType
					found = true
				}
				return nil
			})
			if err != nil {
				return Value{}, err
			}
			if !found {
				return MissingValue(), nil
			}
			cur = foundVal
			dt = foundType
			continue
		}
		nextVal, nextType, _, err := jsonparser.Get(cur, seg)
		if err != nil {
			if err == jsonparser.KeyPathNotFoundError {
				return MissingValue(), nil
			}
			return Value{}, err
		}
		cur = nextVal
		dt = nextType
	}
	return parseJSONParserValueOpts(cur, dt, &scratch.RowArena, decodeExtJSON)
}
