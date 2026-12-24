package sql

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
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
func appendRowSchemaJSONRaw(dst []byte, raw []byte, colName string) ([]byte, error) {
	if len(raw) == 0 {
		return append(dst, "null"...), nil
	}
	if !json.Valid(raw) {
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

func appendRowSchemaCellJSON(dst []byte, col collections.RowColumnDef, rv collections.RowValue) ([]byte, error) {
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
		if raw == nil && rv.String != "" {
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
			dst, err = appendRowSchemaJSONFloat32(dst, elem, col.Name)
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
		dst, err = appendRowSchemaCellJSON(dst, col, cells[ci])
		if err != nil {
			return nil, err
		}
	}
	return append(dst, '}'), nil
}

func appendRowSchemaJSONWithPrefixes(dst []byte, schema *collections.RowSchema, sortedOrder []int, keyPrefixes [][]byte, cells []collections.RowValue) ([]byte, error) {
	if len(cells) != len(schema.Columns) {
		return nil, fmt.Errorf("treedb/sql: row_schema cell count %d != column count %d", len(cells), len(schema.Columns))
	}
	if len(sortedOrder) == 0 {
		return append(dst, '{', '}'), nil
	}
	var err error
	for i, ci := range sortedOrder {
		dst = append(dst, keyPrefixes[i]...)
		dst, err = appendRowSchemaCellJSON(dst, schema.Columns[ci], cells[ci])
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
)

type rowSchemaBatchSlabEstimate struct {
	jsonTotal       int
	docTotal        int
	fixedJSONPerRow int
	fixedDocPerRow  int
	hasVarCol       bool
	hasOversized    bool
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
	fixedJSONPerRow := jsonKeyOverhead + 1 // closing '}' (or "{}" when empty)
	if len(cols) == 0 {
		fixedJSONPerRow = 2
	}
	fixedDocPerRow := 81 // TD1I + count + hash + reclen + TD1T + fieldcount + TD1H + hash
	hasVarCol := false
	for i := range cols {
		col := cols[i]
		fixedDocPerRow += 2 + len(col.Name)
		switch col.Type {
		case collections.RowColInt64, collections.RowColUint64:
			fixedJSONPerRow += 20
			fixedDocPerRow += 9
		case collections.RowColFloat64:
			fixedJSONPerRow += 24
			fixedDocPerRow += 9
		case collections.RowColBool:
			fixedJSONPerRow += 5
			fixedDocPerRow += 1
		default:
			hasVarCol = true
		}
	}
	if !hasVarCol {
		jsonEst := numRows * fixedJSONPerRow
		docEst := 0
		if wantTemplateV1 {
			docEst = numRows * fixedDocPerRow
		}
		return rowSchemaBatchSlabEstimate{
			jsonTotal:       jsonEst,
			docTotal:        docEst,
			fixedJSONPerRow: fixedJSONPerRow,
			fixedDocPerRow:  fixedDocPerRow,
			hasOversized:    fixedJSONPerRow > rowSchemaOversizedRowThreshold || (wantTemplateV1 && fixedDocPerRow > rowSchemaOversizedRowThreshold),
		}
	}

	jsonEst := numRows * fixedJSONPerRow
	docEst := 0
	if wantTemplateV1 {
		docEst = numRows * fixedDocPerRow
	}
	jsonRawBudget := rowSchemaJSONTotalPreallocCap
	jsonNestedRecBudget := rowSchemaJSONNestedRecPreallocBudget
	hasOversized := false
	for _, cells := range rows {
		if len(cells) != len(cols) {
			break
		}
		rowJSON := fixedJSONPerRow
		rowDoc := fixedDocPerRow
		for ci, col := range cols {
			rv := cells[ci]
			if rv.IsNull {
				switch col.Type {
				case collections.RowColString, collections.RowColBytes, collections.RowColJSON, collections.RowColFloat32Vector:
					jsonEst += 4
					rowJSON += 4
					if wantTemplateV1 {
						docEst++
						rowDoc++
					}
				}
				continue
			}
			switch col.Type {
			case collections.RowColString:
				jAdd := len(rv.String) + 8
				jsonEst += jAdd
				rowJSON += jAdd
				if wantTemplateV1 {
					dAdd := 5 + len(rv.String)
					docEst += dAdd
					rowDoc += dAdd
				}
			case collections.RowColBytes:
				jAdd := base64.StdEncoding.EncodedLen(len(rv.Bytes)) + 2
				jsonEst += jAdd
				rowJSON += jAdd
				if wantTemplateV1 {
					dAdd := 5 + len(rv.Bytes)
					docEst += dAdd
					rowDoc += dAdd
				}
			case collections.RowColJSON:
				// Cap raw-JSON preallocation contribution so whitespace-heavy
				// JSON payloads never pin huge oversized slab backing arrays
				// when compacted output is small; append grows naturally if needed.
				raw := rv.Bytes
				rawLen := len(raw)
				if raw == nil && rv.String != "" {
					rawLen = len(rv.String)
				}
				est := rawLen
				if est > rowSchemaJSONCellPreallocCap {
					est = rowSchemaJSONCellPreallocCap
				}
				if est > jsonRawBudget {
					est = jsonRawBudget
				}
				jsonRawBudget -= est
				jsonEst += est + 4
				rowJSON += est + 4
				if wantTemplateV1 {
					dAdd := 1 + est
					if jsonNestedRecBudget >= 64 {
						var mayObj bool
						if raw != nil {
							mayObj = jsonValueMayContainObject(raw)
						} else if rv.String != "" {
							mayObj = jsonStringMayContainObject(rv.String)
						}
						if mayObj {
							dAdd += 64
							jsonNestedRecBudget -= 64
						}
					}
					docEst += dAdd
					rowDoc += dAdd
				}
			case collections.RowColFloat32Vector:
				jAdd := 2 + len(rv.Float32Vector)*16
				jsonEst += jAdd
				rowJSON += jAdd
				if wantTemplateV1 {
					dAdd := 5 + len(rv.Float32Vector)*9
					docEst += dAdd
					rowDoc += dAdd
				}
			}
		}
		if rowJSON > rowSchemaOversizedRowThreshold || (wantTemplateV1 && rowDoc > rowSchemaOversizedRowThreshold) {
			hasOversized = true
		}
	}
	return rowSchemaBatchSlabEstimate{
		jsonTotal:       jsonEst,
		docTotal:        docEst,
		fixedJSONPerRow: fixedJSONPerRow,
		fixedDocPerRow:  fixedDocPerRow,
		hasVarCol:       true,
		hasOversized:    hasOversized,
	}
}

func estimateSingleRowSlabBytes(cols []collections.RowColumnDef, cells []collections.RowValue, est rowSchemaBatchSlabEstimate, wantTemplateV1 bool) (int, int) {
	if !est.hasVarCol || len(cells) != len(cols) {
		if wantTemplateV1 {
			return est.fixedJSONPerRow, est.fixedDocPerRow
		}
		return est.fixedJSONPerRow, 0
	}
	rowJSON := est.fixedJSONPerRow
	rowDoc := 0
	if wantTemplateV1 {
		rowDoc = est.fixedDocPerRow
	}
	for ci, col := range cols {
		rv := cells[ci]
		if rv.IsNull {
			switch col.Type {
			case collections.RowColString, collections.RowColBytes, collections.RowColJSON, collections.RowColFloat32Vector:
				rowJSON += 4
				if wantTemplateV1 {
					rowDoc++
				}
			}
			continue
		}
		switch col.Type {
		case collections.RowColString:
			rowJSON += len(rv.String) + 8
			if wantTemplateV1 {
				rowDoc += 5 + len(rv.String)
			}
		case collections.RowColBytes:
			rowJSON += base64.StdEncoding.EncodedLen(len(rv.Bytes)) + 2
			if wantTemplateV1 {
				rowDoc += 5 + len(rv.Bytes)
			}
		case collections.RowColJSON:
			rawLen := len(rv.Bytes)
			if rv.Bytes == nil && rv.String != "" {
				rawLen = len(rv.String)
			}
			if rawLen > rowSchemaJSONCellPreallocCap {
				rawLen = rowSchemaJSONCellPreallocCap
			}
			rowJSON += rawLen + 4
			if wantTemplateV1 {
				rowDoc += 1 + rawLen
			}
		case collections.RowColFloat32Vector:
			rowJSON += 2 + len(rv.Float32Vector)*16
			if wantTemplateV1 {
				rowDoc += 5 + len(rv.Float32Vector)*9
			}
		}
	}
	return rowJSON, rowDoc
}

func flushRowSchemaSlabChunk(out [][]byte, slab []byte, ends []int, startRow, endRow int) {
	if startRow >= endRow {
		return
	}
	offset := 0
	for ri := startRow; ri < endRow; ri++ {
		end := ends[ri]
		out[ri] = slab[offset:end:end]
		offset = end
	}
}

func nextSlabChunkCap(remainingEst int) int {
	if remainingEst <= 0 {
		return 4096
	}
	if remainingEst > rowSchemaMaxSlabChunkBytes {
		return rowSchemaMaxSlabChunkBytes
	}
	return remainingEst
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
				m[col.Name] = json.RawMessage(rv.Bytes)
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

func encodeRowSchemaValuesFast(schema *collections.RowSchema, rows [][]collections.RowValue, format collections.DocumentFormat) ([][]byte, [][]byte, error) {
	if schema == nil {
		return nil, nil, fmt.Errorf("treedb/sql: nil row_schema")
	}
	if format == collections.DocumentFormatBSON {
		return encodeRowSchemaValuesBSON(schema, rows)
	}
	docs := make([][]byte, len(rows))
	wantTemplateV1 := format == collections.DocumentFormatTemplateV1
	var rawJSONs [][]byte
	if wantTemplateV1 {
		rawJSONs = make([][]byte, len(rows))
	}
	if len(rows) == 0 {
		return docs, rawJSONs, nil
	}

	var orderBuf [32]int
	sortedOrder := rowSchemaSortedColumnOrderInto(orderBuf[:0], schema)

	var prefixByteBuf [512]byte
	prefixBytes := prefixByteBuf[:0]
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
	useChunked := est.hasOversized || est.jsonTotal > rowSchemaMaxSlabChunkBytes || (wantTemplateV1 && est.docTotal > rowSchemaMaxSlabChunkBytes)

	// Record per-row end offsets during the encoding loop and construct
	// 3-index-clipped slices after each chunk finishes so slab growth never
	// retains earlier backing arrays and huge batches never copy multi-MiB slabs.
	if !wantTemplateV1 {
		var endsBuf [64]int
		var jsonEnds []int
		if len(rows) <= len(endsBuf) {
			jsonEnds = endsBuf[:len(rows)]
		} else {
			jsonEnds = make([]int, len(rows))
		}
		jsonRemaining := est.jsonTotal
		jsonSlab := make([]byte, 0, nextSlabChunkCap(jsonRemaining))
		jsonChunkStart := 0
		var err error
		for ri, cells := range rows {
			if useChunked {
				rowJSONEst, _ := estimateSingleRowSlabBytes(schema.Columns, cells, est, false)
				jsonRemaining -= rowJSONEst
				if rowJSONEst > rowSchemaOversizedRowThreshold {
					flushRowSchemaSlabChunk(docs, jsonSlab, jsonEnds, jsonChunkStart, ri)
					jsonSlab = nil
					jsonChunkStart = ri + 1
					rowBuf := make([]byte, 0, rowJSONEst)
					rowBuf, err = appendRowSchemaJSONWithPrefixes(rowBuf, schema, sortedOrder, keyPrefixes, cells)
					if err != nil {
						return nil, nil, err
					}
					docs[ri] = rowBuf[:len(rowBuf):len(rowBuf)]
					continue
				}
				if len(jsonSlab) > 0 && len(jsonSlab)+rowJSONEst > rowSchemaMaxSlabChunkBytes {
					flushRowSchemaSlabChunk(docs, jsonSlab, jsonEnds, jsonChunkStart, ri)
					jsonSlab = make([]byte, 0, nextSlabChunkCap(jsonRemaining+rowJSONEst))
					jsonChunkStart = ri
				} else if jsonSlab == nil {
					jsonSlab = make([]byte, 0, nextSlabChunkCap(jsonRemaining+rowJSONEst))
				}
			} else if jsonSlab == nil {
				jsonSlab = make([]byte, 0, nextSlabChunkCap(est.jsonTotal))
			}
			jsonSlab, err = appendRowSchemaJSONWithPrefixes(jsonSlab, schema, sortedOrder, keyPrefixes, cells)
			if err != nil {
				return nil, nil, err
			}
			jsonEnds[ri] = len(jsonSlab)
			if len(jsonSlab) >= rowSchemaMaxSlabChunkBytes {
				flushRowSchemaSlabChunk(docs, jsonSlab, jsonEnds, jsonChunkStart, ri+1)
				jsonSlab = nil
				jsonChunkStart = ri + 1
			}
		}
		flushRowSchemaSlabChunk(docs, jsonSlab, jsonEnds, jsonChunkStart, len(rows))
		return docs, nil, nil
	}

	var endsBuf [128]int
	var ends []int
	if 2*len(rows) <= len(endsBuf) {
		ends = endsBuf[:2*len(rows)]
	} else {
		ends = make([]int, 2*len(rows))
	}
	jsonEnds := ends[:len(rows)]
	docEnds := ends[len(rows):]

	jsonRemaining := est.jsonTotal
	docRemaining := est.docTotal
	jsonSlab := make([]byte, 0, nextSlabChunkCap(jsonRemaining))
	docSlab := make([]byte, 0, nextSlabChunkCap(docRemaining))
	jsonChunkStart := 0
	docChunkStart := 0
	var enc collections.TemplateV1Encoder
	var err error
	for ri, cells := range rows {
		var rowJSONEst, rowDocEst int
		if useChunked {
			rowJSONEst, rowDocEst = estimateSingleRowSlabBytes(schema.Columns, cells, est, true)
			jsonRemaining -= rowJSONEst
			docRemaining -= rowDocEst
		}

		// Encode JSON side (rawJSONs[ri]).
		if useChunked && rowJSONEst > rowSchemaOversizedRowThreshold {
			flushRowSchemaSlabChunk(rawJSONs, jsonSlab, jsonEnds, jsonChunkStart, ri)
			jsonSlab = nil
			jsonChunkStart = ri + 1
			rowBuf := make([]byte, 0, rowJSONEst)
			rowBuf, err = appendRowSchemaJSONWithPrefixes(rowBuf, schema, sortedOrder, keyPrefixes, cells)
			if err != nil {
				return nil, nil, err
			}
			rawJSONs[ri] = rowBuf[:len(rowBuf):len(rowBuf)]
		} else {
			if useChunked && len(jsonSlab) > 0 && len(jsonSlab)+rowJSONEst > rowSchemaMaxSlabChunkBytes {
				flushRowSchemaSlabChunk(rawJSONs, jsonSlab, jsonEnds, jsonChunkStart, ri)
				jsonSlab = make([]byte, 0, nextSlabChunkCap(jsonRemaining+rowJSONEst))
				jsonChunkStart = ri
			} else if jsonSlab == nil {
				jsonSlab = make([]byte, 0, nextSlabChunkCap(jsonRemaining+rowJSONEst))
			}
			jsonSlab, err = appendRowSchemaJSONWithPrefixes(jsonSlab, schema, sortedOrder, keyPrefixes, cells)
			if err != nil {
				return nil, nil, err
			}
			jsonEnds[ri] = len(jsonSlab)
			if len(jsonSlab) >= rowSchemaMaxSlabChunkBytes {
				flushRowSchemaSlabChunk(rawJSONs, jsonSlab, jsonEnds, jsonChunkStart, ri+1)
				jsonSlab = nil
				jsonChunkStart = ri + 1
			}
		}

		// Encode TemplateV1 side (docs[ri]).
		if useChunked && rowDocEst > rowSchemaOversizedRowThreshold {
			flushRowSchemaSlabChunk(docs, docSlab, docEnds, docChunkStart, ri)
			docSlab = nil
			docChunkStart = ri + 1
			rowBuf := make([]byte, 0, rowDocEst)
			rowBuf, err = enc.EncodeRowSchemaValuesSelfContainedInto(rowBuf, schema, cells)
			if err != nil {
				return nil, nil, err
			}
			docs[ri] = rowBuf[:len(rowBuf):len(rowBuf)]
		} else {
			if useChunked && len(docSlab) > 0 && len(docSlab)+rowDocEst > rowSchemaMaxSlabChunkBytes {
				flushRowSchemaSlabChunk(docs, docSlab, docEnds, docChunkStart, ri)
				docSlab = make([]byte, 0, nextSlabChunkCap(docRemaining+rowDocEst))
				docChunkStart = ri
			} else if docSlab == nil {
				docSlab = make([]byte, 0, nextSlabChunkCap(docRemaining+rowDocEst))
			}
			docSlab, err = enc.EncodeRowSchemaValuesSelfContainedInto(docSlab, schema, cells)
			if err != nil {
				return nil, nil, err
			}
			docEnds[ri] = len(docSlab)
			if len(docSlab) >= rowSchemaMaxSlabChunkBytes {
				flushRowSchemaSlabChunk(docs, docSlab, docEnds, docChunkStart, ri+1)
				docSlab = nil
				docChunkStart = ri + 1
			}
		}
	}
	flushRowSchemaSlabChunk(rawJSONs, jsonSlab, jsonEnds, jsonChunkStart, len(rows))
	flushRowSchemaSlabChunk(docs, docSlab, docEnds, docChunkStart, len(rows))
	return docs, rawJSONs, nil
}
