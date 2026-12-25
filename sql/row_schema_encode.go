package sql

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"unicode/utf8"

	"treedb.dev/collections"
)

const rowSchemaJSONHexDigits = "0123456789abcdef"

// rowSchemaJSONHTMLSafeSet mirrors Go's encoding/json htmlSafeSet for ASCII bytes.
var rowSchemaJSONHTMLSafeSet = [utf8.RuneSelf]bool{
	' ':      true,
	'!':      true,
	'"':      false,
	'#':      true,
	'$':      true,
	'%':      true,
	'&':      false,
	'\'':     true,
	'(':      true,
	')':      true,
	'*':      true,
	'+':      true,
	',':      true,
	'-':      true,
	'.':      true,
	'/':      true,
	'0':      true,
	'1':      true,
	'2':      true,
	'3':      true,
	'4':      true,
	'5':      true,
	'6':      true,
	'7':      true,
	'8':      true,
	'9':      true,
	':':      true,
	';':      true,
	'<':      false,
	'=':      true,
	'>':      false,
	'?':      true,
	'@':      true,
	'A':      true,
	'B':      true,
	'C':      true,
	'D':      true,
	'E':      true,
	'F':      true,
	'G':      true,
	'H':      true,
	'I':      true,
	'J':      true,
	'K':      true,
	'L':      true,
	'M':      true,
	'N':      true,
	'O':      true,
	'P':      true,
	'Q':      true,
	'R':      true,
	'S':      true,
	'T':      true,
	'U':      true,
	'V':      true,
	'W':      true,
	'X':      true,
	'Y':      true,
	'Z':      true,
	'[':      true,
	'\\':     false,
	']':      true,
	'^':      true,
	'_':      true,
	'`':      true,
	'a':      true,
	'b':      true,
	'c':      true,
	'd':      true,
	'e':      true,
	'f':      true,
	'g':      true,
	'h':      true,
	'i':      true,
	'j':      true,
	'k':      true,
	'l':      true,
	'm':      true,
	'n':      true,
	'o':      true,
	'p':      true,
	'q':      true,
	'r':      true,
	's':      true,
	't':      true,
	'u':      true,
	'v':      true,
	'w':      true,
	'x':      true,
	'y':      true,
	'z':      true,
	'{':      true,
	'|':      true,
	'}':      true,
	'~':      true,
	'\u007f': true,
}

// appendRowSchemaJSONString appends s as a JSON string literal with exact
// encoding/json.Marshal semantics (HTML escaping for <, >, &, \u00xx for
// control chars other than \n/\r/\t, \u2028/\u2029, and \ufffd for invalid UTF-8).
func appendRowSchemaJSONString(dst []byte, s string) []byte {
	dst = append(dst, '"')
	n := len(s)
	i := 0
	for i+4 <= n {
		b0, b1, b2, b3 := s[i], s[i+1], s[i+2], s[i+3]
		if (b0|b1|b2|b3) < utf8.RuneSelf &&
			rowSchemaJSONHTMLSafeSet[b0] &&
			rowSchemaJSONHTMLSafeSet[b1] &&
			rowSchemaJSONHTMLSafeSet[b2] &&
			rowSchemaJSONHTMLSafeSet[b3] {
			i += 4
			continue
		}
		break
	}
	for i < n {
		b := s[i]
		if b < utf8.RuneSelf && rowSchemaJSONHTMLSafeSet[b] {
			i++
			continue
		}
		break
	}
	if i == n {
		dst = append(dst, s...)
		return append(dst, '"')
	}

	start := 0
	for i < n {
		if b := s[i]; b < utf8.RuneSelf {
			if rowSchemaJSONHTMLSafeSet[b] {
				i++
				continue
			}
			if start < i {
				dst = append(dst, s[start:i]...)
			}
			switch b {
			case '\\', '"':
				dst = append(dst, '\\', b)
			case '\b':
				dst = append(dst, '\\', 'b')
			case '\f':
				dst = append(dst, '\\', 'f')
			case '\n':
				dst = append(dst, '\\', 'n')
			case '\r':
				dst = append(dst, '\\', 'r')
			case '\t':
				dst = append(dst, '\\', 't')
			default:
				dst = append(dst, '\\', 'u', '0', '0', rowSchemaJSONHexDigits[b>>4], rowSchemaJSONHexDigits[b&0xF])
			}
			i++
			start = i
			continue
		}
		c, size := utf8.DecodeRuneInString(s[i:])
		if c == utf8.RuneError && size == 1 {
			if start < i {
				dst = append(dst, s[start:i]...)
			}
			dst = append(dst, `\ufffd`...)
			i += size
			start = i
			continue
		}
		if c == '\u2028' || c == '\u2029' {
			if start < i {
				dst = append(dst, s[start:i]...)
			}
			dst = append(dst, `\u202`...)
			dst = append(dst, rowSchemaJSONHexDigits[c&0xF])
			i += size
			start = i
			continue
		}
		i += size
	}
	if start < n {
		dst = append(dst, s[start:]...)
	}
	return append(dst, '"')
}

func appendRowSchemaJSONFloat64(dst []byte, f float64, colName string) ([]byte, error) {
	if math.IsInf(f, 0) || math.IsNaN(f) {
		return nil, fmt.Errorf("treedb/sql: unsupported float64 value %v for column %q", f, colName)
	}
	abs := math.Abs(f)
	fmtByte := byte('f')
	if abs != 0 && (abs < 1e-6 || abs >= 1e21) {
		fmtByte = 'e'
	}
	start := len(dst)
	dst = strconv.AppendFloat(dst, f, fmtByte, -1, 64)
	if fmtByte == 'e' {
		n := len(dst) - start
		if n >= 4 && dst[len(dst)-4] == 'e' && dst[len(dst)-3] == '-' && dst[len(dst)-2] == '0' {
			dst[len(dst)-2] = dst[len(dst)-1]
			dst = dst[:len(dst)-1]
		}
	}
	return dst, nil
}

func appendRowSchemaJSONFloat32(dst []byte, f32 float32, colName string) ([]byte, error) {
	f := float64(f32)
	if math.IsInf(f, 0) || math.IsNaN(f) {
		return nil, fmt.Errorf("treedb/sql: unsupported float32 value %v for column %q", f32, colName)
	}
	abs := math.Abs(f)
	fmtByte := byte('f')
	if abs != 0 && (float32(abs) < 1e-6 || float32(abs) >= 1e21) {
		fmtByte = 'e'
	}
	start := len(dst)
	dst = strconv.AppendFloat(dst, f, fmtByte, -1, 32)
	if fmtByte == 'e' {
		n := len(dst) - start
		if n >= 4 && dst[len(dst)-4] == 'e' && dst[len(dst)-3] == '-' && dst[len(dst)-2] == '0' {
			dst[len(dst)-2] = dst[len(dst)-1]
			dst = dst[:len(dst)-1]
		}
	}
	return dst, nil
}

// appendRowSchemaJSONRaw validates raw as a single JSON value with no trailing
// non-whitespace bytes and compacts it directly into dst with HTML escaping
// (<, >, &, U+2028, U+2029), matching encoding/json.Marshal(json.RawMessage).
// Nil raw encodes as null; non-nil empty []byte{} is rejected as invalid JSON.
func appendRowSchemaJSONRaw(dst []byte, raw []byte, colName string) ([]byte, error) {
	if raw == nil {
		return append(dst, "null"...), nil
	}
	if len(raw) == 0 || !json.Valid(raw) {
		return nil, fmt.Errorf("treedb/sql: invalid JSON payload for column %q", colName)
	}
	start := 0
	inString := false
	n := len(raw)
	for i := 0; i < n; {
		c := raw[i]
		if !inString {
			if c == ' ' || c == '\t' || c == '\r' || c == '\n' {
				if start < i {
					dst = append(dst, raw[start:i]...)
				}
				i++
				start = i
				continue
			}
			if c == '"' {
				inString = true
			}
			i++
			continue
		}
		switch c {
		case '\\':
			// json.Valid guarantees a byte follows '\'.
			i += 2
		case '"':
			inString = false
			i++
		case '<', '>', '&':
			if start < i {
				dst = append(dst, raw[start:i]...)
			}
			dst = append(dst, '\\', 'u', '0', '0', rowSchemaJSONHexDigits[c>>4], rowSchemaJSONHexDigits[c&0xF])
			i++
			start = i
		case 0xe2:
			if i+2 < n && raw[i+1] == 0x80 && (raw[i+2] == 0xa8 || raw[i+2] == 0xa9) {
				if start < i {
					dst = append(dst, raw[start:i]...)
				}
				dst = append(dst, '\\', 'u', '2', '0', '2', rowSchemaJSONHexDigits[raw[i+2]&0xF])
				i += 3
				start = i
			} else {
				i++
			}
		default:
			i++
		}
	}
	if start < n {
		dst = append(dst, raw[start:n]...)
	}
	return dst, nil
}

func appendRowSchemaCellJSON(dst []byte, col collections.RowColumnDef, rv collections.RowValue, widenFloat32Vector bool) ([]byte, error) {
	if rv.IsNull {
		return append(dst, "null"...), nil
	}
	switch col.Type {
	case collections.RowColInt64:
		return strconv.AppendInt(dst, rv.Int64, 10), nil
	case collections.RowColUint64:
		return strconv.AppendUint(dst, rv.Uint64, 10), nil
	case collections.RowColFloat64:
		return appendRowSchemaJSONFloat64(dst, rv.Float64, col.Name)
	case collections.RowColBool:
		if rv.Bool {
			return append(dst, "true"...), nil
		}
		return append(dst, "false"...), nil
	case collections.RowColString:
		return appendRowSchemaJSONString(dst, rv.String), nil
	case collections.RowColBytes:
		dst = append(dst, '"')
		dst = base64.StdEncoding.AppendEncode(dst, rv.Bytes)
		return append(dst, '"'), nil
	case collections.RowColJSON:
		raw := rv.Bytes
		if len(raw) == 0 && rv.String != "" {
			raw = []byte(rv.String)
		}
		return appendRowSchemaJSONRaw(dst, raw, col.Name)
	case collections.RowColFloat32Vector:
		if rv.Float32Vector == nil {
			return append(dst, "null"...), nil
		}
		dst = append(dst, '[')
		var err error
		for i, elem := range rv.Float32Vector {
			if i > 0 {
				dst = append(dst, ',')
			}
			if widenFloat32Vector {
				dst, err = appendRowSchemaJSONFloat64(dst, float64(elem), col.Name)
			} else {
				dst, err = appendRowSchemaJSONFloat32(dst, elem, col.Name)
			}
			if err != nil {
				return nil, err
			}
		}
		return append(dst, ']'), nil
	default:
		return nil, fmt.Errorf("treedb/sql: unsupported row_schema type %q for column %q", col.Type, col.Name)
	}
}

func rowSchemaSortedColumnOrderInto(dst []int, schema *collections.RowSchema) []int {
	cols := schema.Columns
	n := len(cols)
	if cap(dst) >= n {
		dst = dst[:n]
	} else {
		dst = make([]int, n)
	}
	sorted := true
	for i := 0; i < n; i++ {
		dst[i] = i
		if i > 0 && cols[i-1].Name > cols[i].Name {
			sorted = false
		}
	}
	if !sorted {
		if n <= 32 {
			for i := 1; i < n; i++ {
				cur := dst[i]
				curName := cols[cur].Name
				j := i - 1
				for j >= 0 && cols[dst[j]].Name > curName {
					dst[j+1] = dst[j]
					j--
				}
				dst[j+1] = cur
			}
		} else {
			slices.SortStableFunc(dst, func(a, b int) int {
				return strings.Compare(cols[a].Name, cols[b].Name)
			})
		}
	}
	// Deduplicate any duplicate column names keeping the last index so output
	// matches map[string]any last-write-wins semantics.
	if n > 1 {
		hasDup := false
		for i := 1; i < n; i++ {
			if cols[dst[i-1]].Name == cols[dst[i]].Name {
				hasDup = true
				break
			}
		}
		if hasDup {
			w := 0
			for i := 0; i < n; i++ {
				if w > 0 && cols[dst[w-1]].Name == cols[dst[i]].Name {
					dst[w-1] = dst[i]
				} else {
					dst[w] = dst[i]
					w++
				}
			}
			dst = dst[:w]
		}
	}
	return dst
}

func appendRowSchemaJSON(dst []byte, schema *collections.RowSchema, sortedOrder []int, cells []collections.RowValue) ([]byte, error) {
	if schema == nil {
		return nil, fmt.Errorf("treedb/sql: nil row_schema")
	}
	if len(cells) != len(schema.Columns) {
		return nil, fmt.Errorf("treedb/sql: row_schema cell count %d != column count %d", len(cells), len(schema.Columns))
	}
	if len(sortedOrder) == 0 {
		return append(dst, '{', '}'), nil
	}
	dst = append(dst, '{')
	var err error
	for i, ci := range sortedOrder {
		if i > 0 {
			dst = append(dst, ',')
		}
		col := schema.Columns[ci]
		dst = appendRowSchemaJSONString(dst, col.Name)
		dst = append(dst, ':')
		dst, err = appendRowSchemaCellJSON(dst, col, cells[ci], false)
		if err != nil {
			return nil, err
		}
	}
	return append(dst, '}'), nil
}

func appendRowSchemaJSONWithPrefixes(dst []byte, schema *collections.RowSchema, sortedOrder []int, keyPrefixes [][]byte, cells []collections.RowValue, widenFloat32Vector bool) ([]byte, error) {
	if len(cells) != len(schema.Columns) {
		return nil, fmt.Errorf("treedb/sql: row_schema cell count %d != column count %d", len(cells), len(schema.Columns))
	}
	if len(sortedOrder) == 0 {
		return append(dst, '{', '}'), nil
	}
	var err error
	for i, ci := range sortedOrder {
		dst = append(dst, keyPrefixes[i]...)
		dst, err = appendRowSchemaCellJSON(dst, schema.Columns[ci], cells[ci], widenFloat32Vector)
		if err != nil {
			return nil, err
		}
	}
	return append(dst, '}'), nil
}

func jsonValueMayContainObject(raw []byte) bool {
	limit := len(raw)
	if limit > 64 {
		limit = 64
	}
	for i := 0; i < limit; i++ {
		switch raw[i] {
		case ' ', '\t', '\r', '\n':
			continue
		case '{', '[':
			return true
		default:
			return false
		}
	}
	return false
}

func jsonStringMayContainObject(raw string) bool {
	limit := len(raw)
	if limit > 64 {
		limit = 64
	}
	for i := 0; i < limit; i++ {
		switch raw[i] {
		case ' ', '\t', '\r', '\n':
			continue
		case '{', '[':
			return true
		default:
			return false
		}
	}
	return false
}

const (
	rowSchemaJSONCellPreallocCap         = 4096
	rowSchemaJSONTotalPreallocCap        = 256 << 10
	rowSchemaJSONNestedRecPreallocBudget = 64 << 10
	rowSchemaMaxSlabChunkBytes           = 1 << 20   // 1 MiB cap per slab chunk
	rowSchemaOversizedRowThreshold       = 256 << 10 // dedicated buffer for single rows > 256 KiB
	rowSchemaSlabBoundSaturation         = rowSchemaMaxSlabChunkBytes + 1
	rowSchemaChunkLookaheadMaxRows       = 256

	// Strict mathematical upper bounds for scalar JSON representations.
	rowSchemaJSONFloat64EstBytes = 24
	rowSchemaJSONFloat64MaxBytes = 32 // covers fixed-point -0.0000010000000000000002 (25B) with margin
	rowSchemaJSONFloat32MaxBytes = 24 // covers fixed-point -999999984306749440000 (22B) with margin
)

func rowSchemaUvarintLen(v uint64) int {
	n := 1
	for v >= 0x80 {
		v >>= 7
		n++
	}
	return n
}

func addSaturatingBound(a, b int) int {
	if a >= rowSchemaSlabBoundSaturation || b >= rowSchemaSlabBoundSaturation {
		return rowSchemaSlabBoundSaturation
	}
	if a > rowSchemaSlabBoundSaturation-b {
		return rowSchemaSlabBoundSaturation
	}
	return a + b
}

func mulSaturatingBound(n, factor, extra int) int {
	if n <= 0 {
		return extra
	}
	if n > (rowSchemaSlabBoundSaturation-extra)/factor {
		return rowSchemaSlabBoundSaturation
	}
	return n*factor + extra
}

const rowSchemaFloat32VecSampleLimit = 16

func estimateFloat32JSONElemBytes(f float32, widenFloat64 bool) int {
	if f == 0 {
		if math.Signbit(float64(f)) {
			return 3 // "-0,"
		}
		return 2 // "0,"
	}
	if f >= -999 && f <= 9999 {
		if i := int32(f); float32(i) == f {
			if i >= 0 && i <= 9 {
				return 2 // "9,"
			}
			if i >= -9 && i < 0 {
				return 3 // "-9,"
			}
			return 5 // "-999," / "9999,"
		}
	}
	if widenFloat64 {
		return 16
	}
	return 12
}

func float32VectorJSONEstElemWidth(v []float32, widenFloat64 bool) int {
	n := len(v)
	if n <= rowSchemaFloat32VecSampleLimit {
		total := 0
		for _, elem := range v {
			total += estimateFloat32JSONElemBytes(elem, widenFloat64)
		}
		return (total + n - 1) / n
	}
	total := 0
	const samples = rowSchemaFloat32VecSampleLimit
	for k := 0; k < samples; k++ {
		idx := int(uint64(k) * uint64(n-1) / (samples - 1))
		total += estimateFloat32JSONElemBytes(v[idx], widenFloat64)
	}
	return (total + samples - 1) / samples
}

// float32VectorJSONBounds returns (min, typicalEst, strictMax) encoded JSON
// byte sizes for a RowColFloat32Vector cell, including brackets and commas.
// typicalEst uses O(1) evenly-spaced value sampling so compact vectors (such as
// zero or small-integer vectors) avoid reserving 16-24 bytes per element, while
// strictMax remains a mathematical upper bound. When widenFloat64 is true
// (TemplateV1 staging JSON sidecar), vector elements are widened to float64 to
// match stored TemplateV1 JSON materialization, so strictMax uses
// rowSchemaJSONFloat64MaxBytes (32 + 1 comma).
func float32VectorJSONBounds(v []float32, widenFloat64 bool) (minB, estB, maxB int) {
	if v == nil {
		return 4, 4, 4
	}
	n := len(v)
	if n == 0 {
		return 2, 2, 2
	}
	// Each element renders as >=1 byte plus (n-1) commas + 2 brackets.
	minB = addSaturatingBound(1, mulSaturatingBound(n, 2, 0))
	estWidth := float32VectorJSONEstElemWidth(v, widenFloat64)
	maxWidth := rowSchemaJSONFloat32MaxBytes
	if widenFloat64 {
		maxWidth = rowSchemaJSONFloat64MaxBytes
	}
	estB = mulSaturatingBound(n, estWidth, 2)
	// Worst-case element width + 1 comma per element + brackets.
	maxB = mulSaturatingBound(n, maxWidth+1, 2)
	return minB, estB, maxB
}

// rowColJSONTemplateV1MaxBytes returns a strict saturating upper bound on the
// TemplateV1 encoded byte length of a non-null RowColJSON payload. Accounts for
// 3-byte U+FFFD replacement of invalid UTF-8 bytes inside quoted JSON strings
// by json.Decoder as well as nested object TD1T record expansion.
func rowColJSONTemplateV1MaxBytes(raw []byte, rawStr string) (maxB int, mayObj bool) {
	rawLen := len(raw)
	if rawLen == 0 && rawStr != "" {
		rawLen = len(rawStr)
	}
	if rawLen == 0 {
		return 1, false
	}
	if len(raw) > 0 {
		mayObj = jsonValueMayContainObject(raw)
	} else if rawStr != "" {
		mayObj = jsonStringMayContainObject(rawStr)
	}
	if mayObj || rawLen > 64 {
		return mulSaturatingBound(rawLen, 128, 128), mayObj
	}
	// Short scalar JSON: quoted string with invalid UTF-8 bytes expands up to
	// 3 bytes per raw byte (U+FFFD = 0xEF 0xBF 0xBD) plus kind + uvarint (11B).
	return mulSaturatingBound(rawLen, 3, 11), false
}

type rowSchemaBatchSlabEstimate struct {
	wantTemplateV1  bool
	jsonTotal       int
	jsonMaxTotal    int
	maxJSONRowMax   int
	docTotal        int
	docMaxTotal     int
	maxDocRowMax    int
	fixedJSONEst    int
	fixedJSONMin    int
	fixedJSONMax    int
	fixedDocPerRow  int
	hasVarCol       bool
	hasOversizedMax bool
}

type rowSchemaSingleRowBounds struct {
	jsonMin     int
	jsonBaseEst int
	jsonRawSpec int
	jsonMax     int
	docMin      int
	docBaseEst  int
	docRawSpec  int
	docMax      int
}

func estimateRowSchemaBatchSlabs(schema *collections.RowSchema, rows [][]collections.RowValue, jsonKeyOverhead int, wantTemplateV1 bool) (int, int) {
	est := computeRowSchemaBatchSlabEstimate(schema, rows, jsonKeyOverhead, wantTemplateV1)
	return est.jsonTotal, est.docTotal
}

func computeRowSchemaBatchSlabEstimate(schema *collections.RowSchema, rows [][]collections.RowValue, jsonKeyOverhead int, wantTemplateV1 bool) rowSchemaBatchSlabEstimate {
	cols := schema.Columns
	numRows := len(rows)
	if numRows == 0 {
		return rowSchemaBatchSlabEstimate{}
	}
	fixedJSONEst := jsonKeyOverhead + 1 // closing '}' (or "{}" when empty)
	fixedJSONMin := jsonKeyOverhead + 1
	fixedJSONMax := jsonKeyOverhead + 1
	if len(cols) == 0 {
		fixedJSONEst = 2
		fixedJSONMin = 2
		fixedJSONMax = 2
	}
	// Exact TD1I+TD1H single-record prefix length for this schema.
	recRawLen := 4 + rowSchemaUvarintLen(uint64(len(cols)))
	for i := range cols {
		recRawLen += rowSchemaUvarintLen(uint64(len(cols[i].Name))) + len(cols[i].Name)
	}
	fixedDocPerRow := 4 + 1 + 32 + rowSchemaUvarintLen(uint64(recRawLen)) + recRawLen + 4 + 32
	hasVarCol := false
	for i := range cols {
		col := cols[i]
		switch col.Type {
		case collections.RowColInt64, collections.RowColUint64:
			fixedJSONEst += 20
			fixedJSONMin += 1
			fixedJSONMax += 20
			fixedDocPerRow += 9
		case collections.RowColFloat64:
			fixedJSONEst += rowSchemaJSONFloat64EstBytes
			fixedJSONMin += 1
			fixedJSONMax += rowSchemaJSONFloat64MaxBytes
			fixedDocPerRow += 9
		case collections.RowColBool:
			fixedJSONEst += 5
			fixedJSONMin += 4
			fixedJSONMax += 5
			fixedDocPerRow += 1
		default:
			hasVarCol = true
		}
	}
	if !hasVarCol {
		jsonEst := numRows * fixedJSONEst
		jsonMaxTotal := mulSaturatingBound(numRows, fixedJSONMax, 0)
		docEst := 0
		docMaxTotal := 0
		if wantTemplateV1 {
			docEst = numRows * fixedDocPerRow
			docMaxTotal = mulSaturatingBound(numRows, fixedDocPerRow, 0)
		}
		return rowSchemaBatchSlabEstimate{
			wantTemplateV1:  wantTemplateV1,
			jsonTotal:       jsonEst,
			jsonMaxTotal:    jsonMaxTotal,
			maxJSONRowMax:   fixedJSONMax,
			docTotal:        docEst,
			docMaxTotal:     docMaxTotal,
			maxDocRowMax:    fixedDocPerRow,
			fixedJSONEst:    fixedJSONEst,
			fixedJSONMin:    fixedJSONMin,
			fixedJSONMax:    fixedJSONMax,
			fixedDocPerRow:  fixedDocPerRow,
			hasOversizedMax: fixedJSONMax > rowSchemaOversizedRowThreshold || (wantTemplateV1 && fixedDocPerRow > rowSchemaOversizedRowThreshold),
		}
	}

	jsonEst := numRows * fixedJSONEst
	jsonMaxTotal := mulSaturatingBound(numRows, fixedJSONMax, 0)
	docEst := 0
	docMaxTotal := 0
	if wantTemplateV1 {
		docEst = numRows * fixedDocPerRow
		docMaxTotal = mulSaturatingBound(numRows, fixedDocPerRow, 0)
	}
	jsonRawBudget := rowSchemaJSONTotalPreallocCap
	docRawBudget := rowSchemaJSONTotalPreallocCap
	jsonNestedRecBudget := rowSchemaJSONNestedRecPreallocBudget
	hasOversizedMax := false
	maxJSONRowMax := 0
	maxDocRowMax := 0
	for _, cells := range rows {
		if len(cells) != len(cols) {
			break
		}
		rowJSONMax := fixedJSONMax
		rowDocMax := fixedDocPerRow
		for ci, col := range cols {
			rv := cells[ci]
			if rv.IsNull {
				switch col.Type {
				case collections.RowColString, collections.RowColBytes, collections.RowColJSON, collections.RowColFloat32Vector:
					jsonEst += 4
					jsonMaxTotal = addSaturatingBound(jsonMaxTotal, 4)
					rowJSONMax = addSaturatingBound(rowJSONMax, 4)
					if wantTemplateV1 {
						docEst++
						docMaxTotal = addSaturatingBound(docMaxTotal, 1)
						rowDocMax = addSaturatingBound(rowDocMax, 1)
					}
				}
				continue
			}
			switch col.Type {
			case collections.RowColString:
				sLen := len(rv.String)
				jsonEst += sLen + 2
				// Worst-case JSON string escape expands each byte to 6 bytes (\u00xx / \ufffd).
				jMax := mulSaturatingBound(sLen, 6, 2)
				jsonMaxTotal = addSaturatingBound(jsonMaxTotal, jMax)
				rowJSONMax = addSaturatingBound(rowJSONMax, jMax)
				if wantTemplateV1 {
					dExact := 1 + rowSchemaUvarintLen(uint64(sLen)) + sLen
					docEst += dExact
					docMaxTotal = addSaturatingBound(docMaxTotal, dExact)
					rowDocMax = addSaturatingBound(rowDocMax, dExact)
				}
			case collections.RowColBytes:
				jExact := base64.StdEncoding.EncodedLen(len(rv.Bytes)) + 2
				jsonEst += jExact
				jsonMaxTotal = addSaturatingBound(jsonMaxTotal, jExact)
				rowJSONMax = addSaturatingBound(rowJSONMax, jExact)
				if wantTemplateV1 {
					dExact := 1 + rowSchemaUvarintLen(uint64(len(rv.Bytes))) + len(rv.Bytes)
					docEst += dExact
					docMaxTotal = addSaturatingBound(docMaxTotal, dExact)
					rowDocMax = addSaturatingBound(rowDocMax, dExact)
				}
			case collections.RowColJSON:
				// Cap raw-JSON preallocation contribution against independent
				// per-output batch budgets so whitespace-heavy JSON never pins
				// huge oversized slab backing arrays; encoded-size upper bounds
				// remain exact and independent of the prealloc budget.
				raw := rv.Bytes
				rawLen := len(raw)
				if rawLen == 0 && rv.String != "" {
					rawLen = len(rv.String)
				}
				cellSpec := rawLen
				if cellSpec > rowSchemaJSONCellPreallocCap {
					cellSpec = rowSchemaJSONCellPreallocCap
				}
				jSpec := cellSpec
				if jSpec > jsonRawBudget {
					jSpec = jsonRawBudget
				}
				jsonRawBudget -= jSpec
				jsonEst += jSpec + 4
				jMax := mulSaturatingBound(rawLen, 6, 4)
				jsonMaxTotal = addSaturatingBound(jsonMaxTotal, jMax)
				rowJSONMax = addSaturatingBound(rowJSONMax, jMax)
				if wantTemplateV1 {
					dSpec := cellSpec
					if dSpec > docRawBudget {
						dSpec = docRawBudget
					}
					docRawBudget -= dSpec
					dAdd := 1 + dSpec
					dMax, mayObj := rowColJSONTemplateV1MaxBytes(raw, rv.String)
					if mayObj && jsonNestedRecBudget >= 64 {
						dAdd += 64
						jsonNestedRecBudget -= 64
					}
					docEst += dAdd
					docMaxTotal = addSaturatingBound(docMaxTotal, dMax)
					rowDocMax = addSaturatingBound(rowDocMax, dMax)
				}
			case collections.RowColFloat32Vector:
				_, jEst, jMax := float32VectorJSONBounds(rv.Float32Vector, wantTemplateV1)
				jsonEst += jEst
				jsonMaxTotal = addSaturatingBound(jsonMaxTotal, jMax)
				rowJSONMax = addSaturatingBound(rowJSONMax, jMax)
				if wantTemplateV1 {
					dExact := 1
					if rv.Float32Vector != nil {
						n := len(rv.Float32Vector)
						dExact = mulSaturatingBound(n, 9, 1+rowSchemaUvarintLen(uint64(n)))
					}
					docEst += dExact
					docMaxTotal = addSaturatingBound(docMaxTotal, dExact)
					rowDocMax = addSaturatingBound(rowDocMax, dExact)
				}
			}
		}
		if rowJSONMax > maxJSONRowMax {
			maxJSONRowMax = rowJSONMax
		}
		if wantTemplateV1 && rowDocMax > maxDocRowMax {
			maxDocRowMax = rowDocMax
		}
		if rowJSONMax > rowSchemaOversizedRowThreshold || (wantTemplateV1 && rowDocMax > rowSchemaOversizedRowThreshold) {
			hasOversizedMax = true
		}
	}
	return rowSchemaBatchSlabEstimate{
		wantTemplateV1:  wantTemplateV1,
		jsonTotal:       jsonEst,
		jsonMaxTotal:    jsonMaxTotal,
		maxJSONRowMax:   maxJSONRowMax,
		docTotal:        docEst,
		docMaxTotal:     docMaxTotal,
		maxDocRowMax:    maxDocRowMax,
		fixedJSONEst:    fixedJSONEst,
		fixedJSONMin:    fixedJSONMin,
		fixedJSONMax:    fixedJSONMax,
		fixedDocPerRow:  fixedDocPerRow,
		hasVarCol:       true,
		hasOversizedMax: hasOversizedMax,
	}
}

func computeSingleRowSlabBounds(cols []collections.RowColumnDef, cells []collections.RowValue, est rowSchemaBatchSlabEstimate, wantTemplateV1 bool) rowSchemaSingleRowBounds {
	if !est.hasVarCol || len(cells) != len(cols) {
		b := rowSchemaSingleRowBounds{
			jsonMin:     est.fixedJSONMin,
			jsonBaseEst: est.fixedJSONEst,
			jsonMax:     est.fixedJSONMax,
		}
		if wantTemplateV1 {
			b.docMin = est.fixedDocPerRow
			b.docBaseEst = est.fixedDocPerRow
			b.docMax = est.fixedDocPerRow
		}
		return b
	}
	b := rowSchemaSingleRowBounds{
		jsonMin:     est.fixedJSONMin,
		jsonBaseEst: est.fixedJSONEst,
		jsonMax:     est.fixedJSONMax,
	}
	if wantTemplateV1 {
		b.docMin = est.fixedDocPerRow
		b.docBaseEst = est.fixedDocPerRow
		b.docMax = est.fixedDocPerRow
	}
	for ci, col := range cols {
		rv := cells[ci]
		if rv.IsNull {
			switch col.Type {
			case collections.RowColString, collections.RowColBytes, collections.RowColJSON, collections.RowColFloat32Vector:
				b.jsonMin = addSaturatingBound(b.jsonMin, 4)
				b.jsonBaseEst += 4
				b.jsonMax = addSaturatingBound(b.jsonMax, 4)
				if wantTemplateV1 {
					b.docMin = addSaturatingBound(b.docMin, 1)
					b.docBaseEst++
					b.docMax = addSaturatingBound(b.docMax, 1)
				}
			}
			continue
		}
		switch col.Type {
		case collections.RowColString:
			sLen := len(rv.String)
			b.jsonMin = addSaturatingBound(b.jsonMin, addSaturatingBound(sLen, 2))
			b.jsonBaseEst += sLen + 2
			b.jsonMax = addSaturatingBound(b.jsonMax, mulSaturatingBound(sLen, 6, 2))
			if wantTemplateV1 {
				dExact := 1 + rowSchemaUvarintLen(uint64(sLen)) + sLen
				b.docMin = addSaturatingBound(b.docMin, dExact)
				b.docBaseEst += dExact
				b.docMax = addSaturatingBound(b.docMax, dExact)
			}
		case collections.RowColBytes:
			jExact := base64.StdEncoding.EncodedLen(len(rv.Bytes)) + 2
			b.jsonMin = addSaturatingBound(b.jsonMin, jExact)
			b.jsonBaseEst += jExact
			b.jsonMax = addSaturatingBound(b.jsonMax, jExact)
			if wantTemplateV1 {
				dExact := 1 + rowSchemaUvarintLen(uint64(len(rv.Bytes))) + len(rv.Bytes)
				b.docMin = addSaturatingBound(b.docMin, dExact)
				b.docBaseEst += dExact
				b.docMax = addSaturatingBound(b.docMax, dExact)
			}
		case collections.RowColJSON:
			raw := rv.Bytes
			rawLen := len(raw)
			if rawLen == 0 && rv.String != "" {
				rawLen = len(rv.String)
			}
			capped := rawLen
			if capped > rowSchemaJSONCellPreallocCap {
				capped = rowSchemaJSONCellPreallocCap
			}
			b.jsonMin = addSaturatingBound(b.jsonMin, 1)
			b.jsonBaseEst += 4
			b.jsonRawSpec += capped
			b.jsonMax = addSaturatingBound(b.jsonMax, mulSaturatingBound(rawLen, 6, 4))
			if wantTemplateV1 {
				b.docMin = addSaturatingBound(b.docMin, 1)
				b.docBaseEst += 1
				b.docRawSpec += capped
				dMax, _ := rowColJSONTemplateV1MaxBytes(raw, rv.String)
				b.docMax = addSaturatingBound(b.docMax, dMax)
			}
		case collections.RowColFloat32Vector:
			jMin, jEst, jMax := float32VectorJSONBounds(rv.Float32Vector, est.wantTemplateV1)
			b.jsonMin = addSaturatingBound(b.jsonMin, jMin)
			b.jsonBaseEst += jEst
			b.jsonMax = addSaturatingBound(b.jsonMax, jMax)
			if wantTemplateV1 {
				dExact := 1
				if rv.Float32Vector != nil {
					n := len(rv.Float32Vector)
					dExact = mulSaturatingBound(n, 9, 1+rowSchemaUvarintLen(uint64(n)))
				}
				b.docMin = addSaturatingBound(b.docMin, dExact)
				b.docBaseEst += dExact
				b.docMax = addSaturatingBound(b.docMax, dExact)
			}
		}
	}
	return b
}

type rowSchemaChunkEntry struct {
	rowIdx int
	end    int
}

func flushRowSchemaChunkEntries(out [][]byte, slab []byte, entries []rowSchemaChunkEntry) {
	if len(entries) == 0 {
		return
	}
	offset := 0
	for _, e := range entries {
		out[e.rowIdx] = slab[offset:e.end:e.end]
		offset = e.end
	}
}

func nextChunkCapForRows(cols []collections.RowColumnDef, rows [][]collections.RowValue, startRow int, est rowSchemaBatchSlabEstimate, forDoc bool, rawJSONBudget *int, minCap int) int {
	capBytes, _ := nextChunkCapForRowsCounted(cols, rows, startRow, est, forDoc, rawJSONBudget, minCap)
	return capBytes
}

func nextChunkCapForRowsCounted(cols []collections.RowColumnDef, rows [][]collections.RowValue, startRow int, est rowSchemaBatchSlabEstimate, forDoc bool, rawJSONBudget *int, minCap int) (int, int) {
	sum := 0
	inspected := 0
	endRow := len(rows)
	if endRow-startRow > rowSchemaChunkLookaheadMaxRows {
		endRow = startRow + rowSchemaChunkLookaheadMaxRows
	}
	for j := startRow; j < endRow; j++ {
		if j == startRow && minCap > 0 {
			// startRow was already measured into scratch and fits in this slab;
			// charge its exact measured length instead of re-estimating it.
			sum += minCap
			if sum >= rowSchemaMaxSlabChunkBytes {
				sum = rowSchemaMaxSlabChunkBytes
				break
			}
			continue
		}
		inspected++
		b := computeSingleRowSlabBounds(cols, rows[j], est, forDoc)
		rowMax, rowBase, rowRawSpec := b.jsonMax, b.jsonBaseEst, b.jsonRawSpec
		if forDoc {
			rowMax, rowBase, rowRawSpec = b.docMax, b.docBaseEst, b.docRawSpec
		}
		if rowMax > rowSchemaOversizedRowThreshold {
			// Skip unmeasured rows whose upper bound exceeds the dedicated-row
			// threshold so candidates that may take dedicated buffers do not
			// inflate shared-slab preallocation.
			continue
		}
		spec := 0
		if rawJSONBudget != nil && *rawJSONBudget > 0 && rowRawSpec > 0 {
			spec = rowRawSpec
			if spec > *rawJSONBudget {
				spec = *rawJSONBudget
			}
		}
		rowEst := rowBase + spec
		if sum > 0 && sum+rowEst > rowSchemaMaxSlabChunkBytes {
			break
		}
		if spec > 0 {
			*rawJSONBudget -= spec
		}
		sum += rowEst
		if sum >= rowSchemaMaxSlabChunkBytes {
			sum = rowSchemaMaxSlabChunkBytes
			break
		}
	}
	if sum < minCap {
		sum = minCap
	}
	if sum <= 0 {
		return 4096, inspected
	}
	if sum > rowSchemaMaxSlabChunkBytes && minCap <= rowSchemaMaxSlabChunkBytes {
		return rowSchemaMaxSlabChunkBytes, inspected
	}
	return sum, inspected
}

func growSlabUpTo(slab []byte, need, maxCap int) []byte {
	if len(slab)+need <= cap(slab) {
		return slab
	}
	newCap := cap(slab) * 2
	if newCap < len(slab)+need {
		newCap = len(slab) + need
	}
	if newCap > maxCap {
		newCap = maxCap
	}
	grown := make([]byte, len(slab), newCap)
	copy(grown, slab)
	return grown
}

func growBoundedChunkSlab(slab []byte, need int) []byte {
	return growSlabUpTo(slab, need, rowSchemaMaxSlabChunkBytes)
}

func initialSingleSlabCap(est, maxBound int) int {
	if maxBound > rowSchemaMaxSlabChunkBytes {
		maxBound = rowSchemaMaxSlabChunkBytes
	}
	if est > maxBound {
		est = maxBound
	}
	if est < 0 {
		return 0
	}
	return est
}

func encodeRowSchemaValuesBSON(schema *collections.RowSchema, rows [][]collections.RowValue) ([][]byte, [][]byte, error) {
	docs := make([][]byte, len(rows))
	for ri, cells := range rows {
		m := make(map[string]any, len(schema.Columns))
		for ci, col := range schema.Columns {
			rv := cells[ci]
			if rv.IsNull {
				m[col.Name] = nil
				continue
			}
			switch col.Type {
			case collections.RowColInt64:
				m[col.Name] = rv.Int64
			case collections.RowColUint64:
				m[col.Name] = rv.Uint64
			case collections.RowColFloat64:
				m[col.Name] = rv.Float64
			case collections.RowColBool:
				m[col.Name] = rv.Bool
			case collections.RowColString:
				m[col.Name] = rv.String
			case collections.RowColBytes:
				if rv.Bytes == nil {
					m[col.Name] = []byte{}
				} else {
					m[col.Name] = rv.Bytes
				}
			case collections.RowColJSON:
				raw := rv.Bytes
				if len(raw) == 0 && rv.String != "" {
					raw = []byte(rv.String)
				}
				m[col.Name] = json.RawMessage(raw)
			case collections.RowColFloat32Vector:
				m[col.Name] = rv.Float32Vector
			default:
				return nil, nil, fmt.Errorf("treedb/sql: unsupported row_schema type %q for column %q", col.Type, col.Name)
			}
		}
		raw, err := encodeMapForFormat(m, collections.DocumentFormatBSON)
		if err != nil {
			return nil, nil, err
		}
		docs[ri] = raw
	}
	return docs, nil, nil
}

const (
	rowSchemaEncodePoolMaxRowCap    = 16384    // <= 384 KiB per [][]byte header slice
	rowSchemaEncodePoolMaxEndsCap   = 32768    // <= 256 KiB per []int slice
	rowSchemaEncodePoolMaxPrefixCap = 64 << 10 // <= 64 KiB for precomputed JSON key prefixes
)

// rowSchemaEncodeLease holds bounded reusable backing buffers for
// encodeRowSchemaValuesFastPooled. Callers MUST invoke release() (nil-safe)
// once the returned docs and rawJSONs slices are no longer referenced.
type rowSchemaEncodeLease struct {
	inUse       bool
	docs        [][]byte
	rawJSONs    [][]byte
	jsonSlab    []byte
	docSlab     []byte
	jsonScratch []byte
	docScratch  []byte
	prefixBytes []byte
	ends        []int
}

var rowSchemaEncodePool = sync.Pool{
	New: func() any {
		return &rowSchemaEncodeLease{}
	},
}

func acquireRowSchemaEncodeLease() *rowSchemaEncodeLease {
	l := rowSchemaEncodePool.Get().(*rowSchemaEncodeLease)
	l.inUse = true
	return l
}

func (l *rowSchemaEncodeLease) release() {
	if l == nil || !l.inUse {
		return
	}
	l.inUse = false
	if cap(l.docs) > rowSchemaEncodePoolMaxRowCap {
		l.docs = nil
	} else if cap(l.docs) > 0 {
		full := l.docs[:cap(l.docs)]
		clear(full)
		l.docs = full[:0]
	}
	if cap(l.rawJSONs) > rowSchemaEncodePoolMaxRowCap {
		l.rawJSONs = nil
	} else if cap(l.rawJSONs) > 0 {
		full := l.rawJSONs[:cap(l.rawJSONs)]
		clear(full)
		l.rawJSONs = full[:0]
	}
	if cap(l.jsonSlab) > rowSchemaMaxSlabChunkBytes {
		l.jsonSlab = nil
	} else {
		l.jsonSlab = l.jsonSlab[:0]
	}
	if cap(l.docSlab) > rowSchemaMaxSlabChunkBytes {
		l.docSlab = nil
	} else {
		l.docSlab = l.docSlab[:0]
	}
	if cap(l.jsonScratch) > rowSchemaMaxSlabChunkBytes {
		l.jsonScratch = nil
	} else {
		l.jsonScratch = l.jsonScratch[:0]
	}
	if cap(l.docScratch) > rowSchemaMaxSlabChunkBytes {
		l.docScratch = nil
	} else {
		l.docScratch = l.docScratch[:0]
	}
	if cap(l.prefixBytes) > rowSchemaEncodePoolMaxPrefixCap {
		l.prefixBytes = nil
	} else {
		l.prefixBytes = l.prefixBytes[:0]
	}
	if cap(l.ends) > rowSchemaEncodePoolMaxEndsCap {
		l.ends = nil
	} else {
		l.ends = l.ends[:0]
	}
	rowSchemaEncodePool.Put(l)
}

func encodeRowSchemaValuesFast(schema *collections.RowSchema, rows [][]collections.RowValue, format collections.DocumentFormat) ([][]byte, [][]byte, error) {
	return encodeRowSchemaValuesFastWithBoundsCount(schema, rows, format, nil)
}

func encodeRowSchemaValuesFastWithBoundsCount(schema *collections.RowSchema, rows [][]collections.RowValue, format collections.DocumentFormat, boundsCount *int) ([][]byte, [][]byte, error) {
	docs, rawJSONs, _, err := encodeRowSchemaValuesFastCore(schema, rows, format, boundsCount, false)
	return docs, rawJSONs, err
}

// encodeRowSchemaValuesFastPooled encodes rows identically to
// encodeRowSchemaValuesFast while borrowing reusable single-slab buffers from
// rowSchemaEncodePool when !useChunked. On BSON, empty batches, or chunked
// oversized batches it returns lease == nil. Callers MUST call lease.release()
// (nil-safe) and MUST NOT retain any returned slice references after release().
func encodeRowSchemaValuesFastPooled(schema *collections.RowSchema, rows [][]collections.RowValue, format collections.DocumentFormat) ([][]byte, [][]byte, *rowSchemaEncodeLease, error) {
	return encodeRowSchemaValuesFastCore(schema, rows, format, nil, true)
}

func encodeRowSchemaValuesFastCore(schema *collections.RowSchema, rows [][]collections.RowValue, format collections.DocumentFormat, boundsCount *int, usePool bool) ([][]byte, [][]byte, *rowSchemaEncodeLease, error) {
	if schema == nil {
		return nil, nil, nil, fmt.Errorf("treedb/sql: nil row_schema")
	}
	if format == collections.DocumentFormatBSON {
		docs, rawJSONs, err := encodeRowSchemaValuesBSON(schema, rows)
		return docs, rawJSONs, nil, err
	}
	wantTemplateV1 := format == collections.DocumentFormatTemplateV1
	if len(rows) == 0 {
		docs := make([][]byte, 0)
		var rawJSONs [][]byte
		if wantTemplateV1 {
			rawJSONs = make([][]byte, 0)
		}
		return docs, rawJSONs, nil, nil
	}

	var orderBuf [32]int
	sortedOrder := rowSchemaSortedColumnOrderInto(orderBuf[:0], schema)

	var lease *rowSchemaEncodeLease
	var prefixBytes []byte
	if usePool {
		lease = acquireRowSchemaEncodeLease()
		prefixBytes = lease.prefixBytes[:0]
	} else {
		var prefixByteBuf [512]byte
		prefixBytes = prefixByteBuf[:0]
	}
	var prefixEndBuf [32]int
	var prefixEnds []int
	if len(sortedOrder) <= len(prefixEndBuf) {
		prefixEnds = prefixEndBuf[:len(sortedOrder)]
	} else {
		prefixEnds = make([]int, len(sortedOrder))
	}
	for i, ci := range sortedOrder {
		if i == 0 {
			prefixBytes = append(prefixBytes, '{')
		} else {
			prefixBytes = append(prefixBytes, ',')
		}
		prefixBytes = appendRowSchemaJSONString(prefixBytes, schema.Columns[ci].Name)
		prefixBytes = append(prefixBytes, ':')
		prefixEnds[i] = len(prefixBytes)
	}
	if lease != nil {
		lease.prefixBytes = prefixBytes[:0]
	}
	var prefixSliceBuf [32][]byte
	var keyPrefixes [][]byte
	if len(sortedOrder) <= len(prefixSliceBuf) {
		keyPrefixes = prefixSliceBuf[:len(sortedOrder)]
	} else {
		keyPrefixes = make([][]byte, len(sortedOrder))
	}
	pStart := 0
	for i, pEnd := range prefixEnds {
		keyPrefixes[i] = prefixBytes[pStart:pEnd:pEnd]
		pStart = pEnd
	}

	est := computeRowSchemaBatchSlabEstimate(schema, rows, len(prefixBytes), wantTemplateV1)
	// Take the single-slab fast path ONLY when the strict mathematical worst-case
	// encoded upper bound (including 6x JSON escaping expansion) guarantees every
	// row is <= 256 KiB and the entire batch fits in <= 1 MiB.
	useChunked := est.hasOversizedMax || est.jsonMaxTotal > rowSchemaMaxSlabChunkBytes || (wantTemplateV1 && est.docMaxTotal > rowSchemaMaxSlabChunkBytes)

	// Fast single-slab path for normal batches (<= 1 MiB worst-case encoded,
	// no row > 256 KiB worst-case encoded): record per-row end offsets during
	// the encoding loop and construct 3-index-clipped slices after all appends
	// finish so slab growth never retains earlier backing arrays.
	// Worst-case row bounds decide direct-vs-scratch only (never as slab
	// growth sizes): when cap(slab)-len(slab) < maxRowMax, encode into reusable
	// scratch and grow using the measured byte length so padded/escapable rows
	// never inflate backing storage to worst-case bounds.
	if !useChunked {
		var docs [][]byte
		if lease != nil && cap(lease.docs) >= len(rows) {
			docs = lease.docs[:len(rows)]
		} else {
			docs = make([][]byte, len(rows))
			if lease != nil {
				lease.docs = docs
			}
		}

		jsonLimit := est.jsonMaxTotal
		if jsonLimit > rowSchemaMaxSlabChunkBytes {
			jsonLimit = rowSchemaMaxSlabChunkBytes
		}
		if !wantTemplateV1 {
			var jsonEnds []int
			if lease != nil {
				if cap(lease.ends) >= len(rows) {
					jsonEnds = lease.ends[:len(rows)]
				} else {
					jsonEnds = make([]int, len(rows))
					lease.ends = jsonEnds
				}
			} else {
				var endsBuf [64]int
				if len(rows) <= len(endsBuf) {
					jsonEnds = endsBuf[:len(rows)]
				} else {
					jsonEnds = make([]int, len(rows))
				}
			}
			initJSONCap := initialSingleSlabCap(est.jsonTotal, jsonLimit)
			var jsonSlab []byte
			var jsonScratch []byte
			if lease != nil {
				if cap(lease.jsonSlab) >= initJSONCap {
					jsonSlab = lease.jsonSlab[:0]
				} else {
					jsonSlab = make([]byte, 0, initJSONCap)
				}
				jsonScratch = lease.jsonScratch[:0]
			} else {
				jsonSlab = make([]byte, 0, initJSONCap)
			}
			var err error
			for ri, cells := range rows {
				if cap(jsonSlab)-len(jsonSlab) >= est.maxJSONRowMax {
					jsonSlab, err = appendRowSchemaJSONWithPrefixes(jsonSlab, schema, sortedOrder, keyPrefixes, cells, false)
					if err != nil {
						if lease != nil {
							lease.jsonSlab = jsonSlab[:0]
							lease.jsonScratch = jsonScratch[:0]
							lease.release()
						}
						return nil, nil, nil, err
					}
				} else {
					jsonScratch, err = appendRowSchemaJSONWithPrefixes(jsonScratch[:0], schema, sortedOrder, keyPrefixes, cells, false)
					if err != nil {
						if lease != nil {
							lease.jsonSlab = jsonSlab[:0]
							lease.jsonScratch = jsonScratch[:0]
							lease.release()
						}
						return nil, nil, nil, err
					}
					jsonSlab = growSlabUpTo(jsonSlab, len(jsonScratch), jsonLimit)
					jsonSlab = append(jsonSlab, jsonScratch...)
				}
				jsonEnds[ri] = len(jsonSlab)
			}
			if lease != nil {
				lease.jsonSlab = jsonSlab[:0]
				lease.jsonScratch = jsonScratch[:0]
			}
			jStart := 0
			for ri, jEnd := range jsonEnds {
				docs[ri] = jsonSlab[jStart:jEnd:jEnd]
				jStart = jEnd
			}
			return docs, nil, lease, nil
		}

		var rawJSONs [][]byte
		if lease != nil && cap(lease.rawJSONs) >= len(rows) {
			rawJSONs = lease.rawJSONs[:len(rows)]
		} else {
			rawJSONs = make([][]byte, len(rows))
			if lease != nil {
				lease.rawJSONs = rawJSONs
			}
		}

		docLimit := est.docMaxTotal
		if docLimit > rowSchemaMaxSlabChunkBytes {
			docLimit = rowSchemaMaxSlabChunkBytes
		}
		var ends []int
		needEnds := 2 * len(rows)
		if lease != nil {
			if cap(lease.ends) >= needEnds {
				ends = lease.ends[:needEnds]
			} else {
				ends = make([]int, needEnds)
				lease.ends = ends
			}
		} else {
			var endsBuf [128]int
			if needEnds <= len(endsBuf) {
				ends = endsBuf[:needEnds]
			} else {
				ends = make([]int, needEnds)
			}
		}
		jsonEnds := ends[:len(rows)]
		docEnds := ends[len(rows):]
		initJSONCap := initialSingleSlabCap(est.jsonTotal, jsonLimit)
		initDocCap := initialSingleSlabCap(est.docTotal, docLimit)
		var jsonSlab []byte
		var docSlab []byte
		var jsonScratch []byte
		var docScratch []byte
		if lease != nil {
			if cap(lease.jsonSlab) >= initJSONCap {
				jsonSlab = lease.jsonSlab[:0]
			} else {
				jsonSlab = make([]byte, 0, initJSONCap)
			}
			if cap(lease.docSlab) >= initDocCap {
				docSlab = lease.docSlab[:0]
			} else {
				docSlab = make([]byte, 0, initDocCap)
			}
			jsonScratch = lease.jsonScratch[:0]
			docScratch = lease.docScratch[:0]
		} else {
			jsonSlab = make([]byte, 0, initJSONCap)
			docSlab = make([]byte, 0, initDocCap)
		}
		var enc collections.TemplateV1Encoder
		var err error
		for ri, cells := range rows {
			if cap(jsonSlab)-len(jsonSlab) >= est.maxJSONRowMax {
				jsonSlab, err = appendRowSchemaJSONWithPrefixes(jsonSlab, schema, sortedOrder, keyPrefixes, cells, true)
				if err != nil {
					if lease != nil {
						lease.jsonSlab = jsonSlab[:0]
						lease.docSlab = docSlab[:0]
						lease.jsonScratch = jsonScratch[:0]
						lease.docScratch = docScratch[:0]
						lease.release()
					}
					return nil, nil, nil, err
				}
			} else {
				jsonScratch, err = appendRowSchemaJSONWithPrefixes(jsonScratch[:0], schema, sortedOrder, keyPrefixes, cells, true)
				if err != nil {
					if lease != nil {
						lease.jsonSlab = jsonSlab[:0]
						lease.docSlab = docSlab[:0]
						lease.jsonScratch = jsonScratch[:0]
						lease.docScratch = docScratch[:0]
						lease.release()
					}
					return nil, nil, nil, err
				}
				jsonSlab = growSlabUpTo(jsonSlab, len(jsonScratch), jsonLimit)
				jsonSlab = append(jsonSlab, jsonScratch...)
			}
			jsonEnds[ri] = len(jsonSlab)

			if cap(docSlab)-len(docSlab) >= est.maxDocRowMax {
				docSlab, err = enc.EncodeRowSchemaValuesSelfContainedInto(docSlab, schema, cells)
				if err != nil {
					if lease != nil {
						lease.jsonSlab = jsonSlab[:0]
						lease.docSlab = docSlab[:0]
						lease.jsonScratch = jsonScratch[:0]
						lease.docScratch = docScratch[:0]
						lease.release()
					}
					return nil, nil, nil, err
				}
			} else {
				docScratch, err = enc.EncodeRowSchemaValuesSelfContainedInto(docScratch[:0], schema, cells)
				if err != nil {
					if lease != nil {
						lease.jsonSlab = jsonSlab[:0]
						lease.docSlab = docSlab[:0]
						lease.jsonScratch = jsonScratch[:0]
						lease.docScratch = docScratch[:0]
						lease.release()
					}
					return nil, nil, nil, err
				}
				docSlab = growSlabUpTo(docSlab, len(docScratch), docLimit)
				docSlab = append(docSlab, docScratch...)
			}
			docEnds[ri] = len(docSlab)
		}
		if lease != nil {
			lease.jsonSlab = jsonSlab[:0]
			lease.docSlab = docSlab[:0]
			lease.jsonScratch = jsonScratch[:0]
			lease.docScratch = docScratch[:0]
		}
		jStart := 0
		dStart := 0
		for ri := range rows {
			jEnd := jsonEnds[ri]
			rawJSONs[ri] = jsonSlab[jStart:jEnd:jEnd]
			jStart = jEnd

			dEnd := docEnds[ri]
			docs[ri] = docSlab[dStart:dEnd:dEnd]
			dStart = dEnd
		}
		return docs, rawJSONs, lease, nil
	}

	// Chunked path does not lend pooled output slabs to the caller; release
	// the prefix lease once the chunked loop finishes and return lease == nil.
	if lease != nil {
		defer lease.release()
	}

	docs := make([][]byte, len(rows))
	var rawJSONs [][]byte
	if wantTemplateV1 {
		rawJSONs = make([][]byte, len(rows))
	}

	// Chunked path using strict encoded-byte bounds:
	// - Append directly into the active shared slab ONLY when the worst-case
	//   upper bound proves encoded size <= 256 KiB, len(slab)+rowMax <= 1 MiB,
	//   AND rowMax fits in the slab's existing capacity (zero growth).
	// - Otherwise encode into reusable per-call scratch to measure exact encoded
	//   length n: > 256 KiB gets an exact-sized dedicated slice (cap == len,
	//   keeping the shared slab open); <= 256 KiB flushes the shared slab first
	//   if len(slab)+n > 1 MiB, then sizes/grows strictly using measured n so
	//   every shared slab stays <= 1 MiB without worst-case over-reservation.
	var jsonEntriesBuf [64]rowSchemaChunkEntry
	jsonEntries := jsonEntriesBuf[:0]
	var jsonSlab []byte
	var jsonScratch []byte
	jsonRawPreallocBudget := rowSchemaJSONTotalPreallocCap

	if !wantTemplateV1 {
		var err error
		for ri, cells := range rows {
			if boundsCount != nil {
				*boundsCount++
			}
			b := computeSingleRowSlabBounds(schema.Columns, cells, est, false)
			if b.jsonMax <= rowSchemaOversizedRowThreshold && len(jsonSlab)+b.jsonMax <= rowSchemaMaxSlabChunkBytes {
				if jsonSlab == nil {
					capBytes, inspected := nextChunkCapForRowsCounted(schema.Columns, rows, ri, est, false, &jsonRawPreallocBudget, 0)
					if boundsCount != nil {
						*boundsCount += inspected
					}
					jsonSlab = make([]byte, 0, capBytes)
				}
				if cap(jsonSlab)-len(jsonSlab) >= b.jsonMax {
					jsonSlab, err = appendRowSchemaJSONWithPrefixes(jsonSlab, schema, sortedOrder, keyPrefixes, cells, false)
					if err != nil {
						return nil, nil, nil, err
					}
					jsonEntries = append(jsonEntries, rowSchemaChunkEntry{rowIdx: ri, end: len(jsonSlab)})
					continue
				}
			}
			jsonScratch, err = appendRowSchemaJSONWithPrefixes(jsonScratch[:0], schema, sortedOrder, keyPrefixes, cells, false)
			if err != nil {
				return nil, nil, nil, err
			}
			n := len(jsonScratch)
			if n > rowSchemaOversizedRowThreshold {
				owned := make([]byte, n)
				copy(owned, jsonScratch)
				docs[ri] = owned[:n:n]
				continue
			}
			if len(jsonSlab) > 0 && len(jsonSlab)+n > rowSchemaMaxSlabChunkBytes {
				flushRowSchemaChunkEntries(docs, jsonSlab, jsonEntries)
				jsonSlab = nil
				jsonEntries = jsonEntries[:0]
			}
			if jsonSlab == nil {
				capBytes, inspected := nextChunkCapForRowsCounted(schema.Columns, rows, ri, est, false, &jsonRawPreallocBudget, n)
				if boundsCount != nil {
					*boundsCount += inspected
				}
				jsonSlab = make([]byte, 0, capBytes)
			} else {
				jsonSlab = growBoundedChunkSlab(jsonSlab, n)
			}
			jsonSlab = append(jsonSlab, jsonScratch...)
			jsonEntries = append(jsonEntries, rowSchemaChunkEntry{rowIdx: ri, end: len(jsonSlab)})
		}
		flushRowSchemaChunkEntries(docs, jsonSlab, jsonEntries)
		return docs, nil, nil, nil
	}

	var docEntriesBuf [64]rowSchemaChunkEntry
	docEntries := docEntriesBuf[:0]
	var docSlab []byte
	var docScratch []byte
	docRawPreallocBudget := rowSchemaJSONTotalPreallocCap
	var enc collections.TemplateV1Encoder
	var err error
	for ri, cells := range rows {
		if boundsCount != nil {
			*boundsCount++
		}
		b := computeSingleRowSlabBounds(schema.Columns, cells, est, true)

		// Encode JSON side (rawJSONs[ri]).
		directJSON := false
		if b.jsonMax <= rowSchemaOversizedRowThreshold && len(jsonSlab)+b.jsonMax <= rowSchemaMaxSlabChunkBytes {
			if jsonSlab == nil {
				capBytes, inspected := nextChunkCapForRowsCounted(schema.Columns, rows, ri, est, false, &jsonRawPreallocBudget, 0)
				if boundsCount != nil {
					*boundsCount += inspected
				}
				jsonSlab = make([]byte, 0, capBytes)
			}
			if cap(jsonSlab)-len(jsonSlab) >= b.jsonMax {
				jsonSlab, err = appendRowSchemaJSONWithPrefixes(jsonSlab, schema, sortedOrder, keyPrefixes, cells, true)
				if err != nil {
					return nil, nil, nil, err
				}
				jsonEntries = append(jsonEntries, rowSchemaChunkEntry{rowIdx: ri, end: len(jsonSlab)})
				directJSON = true
			}
		}
		if !directJSON {
			jsonScratch, err = appendRowSchemaJSONWithPrefixes(jsonScratch[:0], schema, sortedOrder, keyPrefixes, cells, true)
			if err != nil {
				return nil, nil, nil, err
			}
			n := len(jsonScratch)
			if n > rowSchemaOversizedRowThreshold {
				owned := make([]byte, n)
				copy(owned, jsonScratch)
				rawJSONs[ri] = owned[:n:n]
			} else {
				if len(jsonSlab) > 0 && len(jsonSlab)+n > rowSchemaMaxSlabChunkBytes {
					flushRowSchemaChunkEntries(rawJSONs, jsonSlab, jsonEntries)
					jsonSlab = nil
					jsonEntries = jsonEntries[:0]
				}
				if jsonSlab == nil {
					capBytes, inspected := nextChunkCapForRowsCounted(schema.Columns, rows, ri, est, false, &jsonRawPreallocBudget, n)
					if boundsCount != nil {
						*boundsCount += inspected
					}
					jsonSlab = make([]byte, 0, capBytes)
				} else {
					jsonSlab = growBoundedChunkSlab(jsonSlab, n)
				}
				jsonSlab = append(jsonSlab, jsonScratch...)
				jsonEntries = append(jsonEntries, rowSchemaChunkEntry{rowIdx: ri, end: len(jsonSlab)})
			}
		}

		// Encode TemplateV1 side (docs[ri]).
		directDoc := false
		if b.docMax <= rowSchemaOversizedRowThreshold && len(docSlab)+b.docMax <= rowSchemaMaxSlabChunkBytes {
			if docSlab == nil {
				capBytes, inspected := nextChunkCapForRowsCounted(schema.Columns, rows, ri, est, true, &docRawPreallocBudget, 0)
				if boundsCount != nil {
					*boundsCount += inspected
				}
				docSlab = make([]byte, 0, capBytes)
			}
			if cap(docSlab)-len(docSlab) >= b.docMax {
				docSlab, err = enc.EncodeRowSchemaValuesSelfContainedInto(docSlab, schema, cells)
				if err != nil {
					return nil, nil, nil, err
				}
				docEntries = append(docEntries, rowSchemaChunkEntry{rowIdx: ri, end: len(docSlab)})
				directDoc = true
			}
		}
		if !directDoc {
			docScratch, err = enc.EncodeRowSchemaValuesSelfContainedInto(docScratch[:0], schema, cells)
			if err != nil {
				return nil, nil, nil, err
			}
			n := len(docScratch)
			if n > rowSchemaOversizedRowThreshold {
				owned := make([]byte, n)
				copy(owned, docScratch)
				docs[ri] = owned[:n:n]
			} else {
				if len(docSlab) > 0 && len(docSlab)+n > rowSchemaMaxSlabChunkBytes {
					flushRowSchemaChunkEntries(docs, docSlab, docEntries)
					docSlab = nil
					docEntries = docEntries[:0]
				}
				if docSlab == nil {
					capBytes, inspected := nextChunkCapForRowsCounted(schema.Columns, rows, ri, est, true, &docRawPreallocBudget, n)
					if boundsCount != nil {
						*boundsCount += inspected
					}
					docSlab = make([]byte, 0, capBytes)
				} else {
					docSlab = growBoundedChunkSlab(docSlab, n)
				}
				docSlab = append(docSlab, docScratch...)
				docEntries = append(docEntries, rowSchemaChunkEntry{rowIdx: ri, end: len(docSlab)})
			}
		}
	}
	flushRowSchemaChunkEntries(rawJSONs, jsonSlab, jsonEntries)
	flushRowSchemaChunkEntries(docs, docSlab, docEntries)
	return docs, rawJSONs, nil, nil
}
