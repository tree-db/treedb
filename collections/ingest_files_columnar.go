package collections

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
)

func canUseCompactIngestColumnBucket(cfg ColumnStoreConfig) bool {
	if !cfg.Enabled || len(cfg.Columns) == 0 {
		return false
	}
	for _, col := range cfg.Columns {
		if !isIngestDirectScalarColumnType(col.ValueType) {
			return false
		}
	}
	return true
}

func compactBucketColumnFixedRowBytesSum(cfg ColumnStoreConfig) int64 {
	var total int64
	for _, col := range cfg.Columns {
		switch col.ValueType {
		case ColumnStoreValueInt64, ColumnStoreValueUint64, ColumnStoreValueDouble:
			total += 8
		case ColumnStoreValueInt32, ColumnStoreValueUint32, ColumnStoreValueFloat32, ColumnStoreValueString:
			total += 4
		case ColumnStoreValueInt16, ColumnStoreValueUint16:
			total += 2
		case ColumnStoreValueInt8, ColumnStoreValueUint8, ColumnStoreValueBool:
			total += 1
		default:
			total += 64
		}
	}
	return total
}

func compactBucketRowAssetIndices(allCols, rowAssetCols []ColumnStoreColumn) ([]int, error) {
	if len(rowAssetCols) == 0 {
		return nil, nil
	}
	byPath := make(map[string]int, len(allCols))
	byName := make(map[string]int, len(allCols))
	for i, c := range allCols {
		if c.Path != "" {
			byPath[c.Path] = i
		}
		if c.Name != "" {
			byName[c.Name] = i
		}
	}
	out := make([]int, len(rowAssetCols))
	for i, rc := range rowAssetCols {
		if rc.Path != "" {
			if idx, ok := byPath[rc.Path]; ok {
				out[i] = idx
				continue
			}
		}
		if rc.Name != "" {
			if idx, ok := byName[rc.Name]; ok {
				out[i] = idx
				continue
			}
		}
		return nil, fmt.Errorf("collections: compact ingest missing row-asset column %q (path=%q)", rc.Name, rc.Path)
	}
	return out, nil
}

func compactBucketRollbackRow(b *compactSortBucket, prevRows, prevIDArenaLen int) {
	if b == nil {
		return
	}
	b.rows = prevRows
	if len(b.idArena) > prevIDArenaLen {
		b.idArena = b.idArena[:prevIDArenaLen]
	}
	if len(b.idOffsets) > prevRows+1 {
		b.idOffsets = b.idOffsets[:prevRows+1]
	}
	for i := range b.cols {
		col := &b.cols[i]
		if col.flags != nil && len(col.flags) > prevRows {
			col.flags = col.flags[:prevRows]
		}
		switch col.spec.ValueType {
		case ColumnStoreValueInt64:
			if len(col.i64) > prevRows {
				col.i64 = col.i64[:prevRows]
			}
		case ColumnStoreValueInt32:
			if len(col.i32) > prevRows {
				col.i32 = col.i32[:prevRows]
			}
		case ColumnStoreValueInt16:
			if len(col.i16) > prevRows {
				col.i16 = col.i16[:prevRows]
			}
		case ColumnStoreValueInt8:
			if len(col.i8) > prevRows {
				col.i8 = col.i8[:prevRows]
			}
		case ColumnStoreValueUint64:
			if len(col.u64) > prevRows {
				col.u64 = col.u64[:prevRows]
			}
		case ColumnStoreValueUint32:
			if len(col.u32) > prevRows {
				col.u32 = col.u32[:prevRows]
			}
		case ColumnStoreValueUint16:
			if len(col.u16) > prevRows {
				col.u16 = col.u16[:prevRows]
			}
		case ColumnStoreValueUint8:
			if len(col.u8) > prevRows {
				col.u8 = col.u8[:prevRows]
			}
		case ColumnStoreValueDouble:
			if len(col.f64) > prevRows {
				col.f64 = col.f64[:prevRows]
			}
		case ColumnStoreValueFloat32:
			if len(col.f32) > prevRows {
				col.f32 = col.f32[:prevRows]
			}
		case ColumnStoreValueBool:
			if len(col.bools) > prevRows {
				col.bools = col.bools[:prevRows]
			}
		case ColumnStoreValueString:
			if len(col.codes) > prevRows {
				col.codes = col.codes[:prevRows]
				col.dictDirty = true
			}
		}
	}
}

func appendCompactBucketColZero(col *compactBucketColumn) {
	switch col.spec.ValueType {
	case ColumnStoreValueInt64:
		col.i64 = append(col.i64, 0)
	case ColumnStoreValueInt32:
		col.i32 = append(col.i32, 0)
	case ColumnStoreValueInt16:
		col.i16 = append(col.i16, 0)
	case ColumnStoreValueInt8:
		col.i8 = append(col.i8, 0)
	case ColumnStoreValueUint64:
		col.u64 = append(col.u64, 0)
	case ColumnStoreValueUint32:
		col.u32 = append(col.u32, 0)
	case ColumnStoreValueUint16:
		col.u16 = append(col.u16, 0)
	case ColumnStoreValueUint8:
		col.u8 = append(col.u8, 0)
	case ColumnStoreValueDouble:
		col.f64 = append(col.f64, 0)
	case ColumnStoreValueFloat32:
		col.f32 = append(col.f32, 0)
	case ColumnStoreValueBool:
		col.bools = append(col.bools, false)
	case ColumnStoreValueString:
		col.codes = append(col.codes, 0)
	}
}

func appendCompactBucketColFlag(col *compactBucketColumn, prevRows int, flag uint8) int64 {
	if flag == compactFlagPresent {
		if col.flags != nil {
			col.flags = append(col.flags, compactFlagPresent)
			return 1
		}
		return 0
	}
	var extra int64
	if col.flags == nil {
		col.ensureFlags(prevRows)
		extra = int64(prevRows)
	}
	col.flags = append(col.flags, flag)
	return extra + 1
}

// decodeTSVIntoCompactBucket parses a TSV line directly into column-major
// pointer-free slices in b without staging row-major columnDeclaredValue
// structs or constructing JSON documents. On parse error, b is cleanly rolled
// back to its exact pre-row length.
func (w *ingestWorkerState) decodeTSVIntoCompactBucket(
	plan *ingestTSVPlan,
	fields []ingestTSVField,
	b *compactSortBucket,
) (deltaBytes int64, err error) {
	prevRows := b.rows
	prevIDArenaLen := len(b.idArena)
	rolledBack := false
	rollback := func() {
		if !rolledBack {
			rolledBack = true
			compactBucketRollbackRow(b, prevRows, prevIDArenaLen)
		}
	}

	var extraBytes int64
	for _, uIdx := range plan.unboundColIndices {
		col := &b.cols[uIdx]
		extraBytes += appendCompactBucketColFlag(col, prevRows, compactFlagMissing)
		appendCompactBucketColZero(col)
	}

	var idRaw []byte
	for i := range plan.cols {
		spec := &plan.cols[i]
		f := fields[i]
		if spec.isID {
			if f.isNull || len(f.data) == 0 {
				rollback()
				return 0, errors.New("TSV _id column cannot be NULL or empty")
			}
			idRaw = f.data
		}
		dIdx := spec.declaredColIdx
		if dIdx < 0 {
			continue
		}
		col := &b.cols[dIdx]
		vt := spec.valType
		if f.isNull {
			extraBytes += appendCompactBucketColFlag(col, prevRows, compactFlagNull)
			appendCompactBucketColZero(col)
			continue
		}
		switch vt {
		case ColumnStoreValueInt64:
			v, parseErr := parseIngestInt64Bytes(f.data, 64, true)
			if parseErr != nil {
				rollback()
				return 0, fmt.Errorf("TSV column %q invalid %s %q: %w", spec.name, vt, string(f.data), parseErr)
			}
			extraBytes += appendCompactBucketColFlag(col, prevRows, compactFlagPresent)
			col.i64 = append(col.i64, v)
		case ColumnStoreValueInt32:
			v, parseErr := parseIngestInt64Bytes(f.data, 32, true)
			if parseErr != nil {
				rollback()
				return 0, fmt.Errorf("TSV column %q invalid %s %q: %w", spec.name, vt, string(f.data), parseErr)
			}
			extraBytes += appendCompactBucketColFlag(col, prevRows, compactFlagPresent)
			col.i32 = append(col.i32, int32(v))
		case ColumnStoreValueInt16:
			v, parseErr := parseIngestInt64Bytes(f.data, 16, true)
			if parseErr != nil {
				rollback()
				return 0, fmt.Errorf("TSV column %q invalid %s %q: %w", spec.name, vt, string(f.data), parseErr)
			}
			extraBytes += appendCompactBucketColFlag(col, prevRows, compactFlagPresent)
			col.i16 = append(col.i16, int16(v))
		case ColumnStoreValueInt8:
			v, parseErr := parseIngestInt64Bytes(f.data, 8, true)
			if parseErr != nil {
				rollback()
				return 0, fmt.Errorf("TSV column %q invalid %s %q: %w", spec.name, vt, string(f.data), parseErr)
			}
			extraBytes += appendCompactBucketColFlag(col, prevRows, compactFlagPresent)
			col.i8 = append(col.i8, int8(v))
		case ColumnStoreValueUint64:
			v, parseErr := parseIngestUint64Bytes(f.data, 64, true)
			if parseErr != nil {
				rollback()
				return 0, fmt.Errorf("TSV column %q invalid %s %q: %w", spec.name, vt, string(f.data), parseErr)
			}
			extraBytes += appendCompactBucketColFlag(col, prevRows, compactFlagPresent)
			col.u64 = append(col.u64, v)
		case ColumnStoreValueUint32:
			v, parseErr := parseIngestUint64Bytes(f.data, 32, true)
			if parseErr != nil {
				rollback()
				return 0, fmt.Errorf("TSV column %q invalid %s %q: %w", spec.name, vt, string(f.data), parseErr)
			}
			extraBytes += appendCompactBucketColFlag(col, prevRows, compactFlagPresent)
			col.u32 = append(col.u32, uint32(v))
		case ColumnStoreValueUint16:
			v, parseErr := parseIngestUint64Bytes(f.data, 16, true)
			if parseErr != nil {
				rollback()
				return 0, fmt.Errorf("TSV column %q invalid %s %q: %w", spec.name, vt, string(f.data), parseErr)
			}
			extraBytes += appendCompactBucketColFlag(col, prevRows, compactFlagPresent)
			col.u16 = append(col.u16, uint16(v))
		case ColumnStoreValueUint8:
			v, parseErr := parseIngestUint64Bytes(f.data, 8, true)
			if parseErr != nil {
				rollback()
				return 0, fmt.Errorf("TSV column %q invalid %s %q: %w", spec.name, vt, string(f.data), parseErr)
			}
			extraBytes += appendCompactBucketColFlag(col, prevRows, compactFlagPresent)
			col.u8 = append(col.u8, uint8(v))
		case ColumnStoreValueDouble:
			trimmed, asciiOK := trimASCIIWhitespaceBytes(f.data)
			var s string
			if asciiOK {
				s = string(trimmed)
			} else {
				s = strings.TrimSpace(string(f.data))
			}
			v, parseErr := strconv.ParseFloat(s, 64)
			if parseErr != nil || math.IsNaN(v) || math.IsInf(v, 0) {
				rollback()
				return 0, fmt.Errorf("TSV column %q invalid %s %q", spec.name, vt, string(f.data))
			}
			extraBytes += appendCompactBucketColFlag(col, prevRows, compactFlagPresent)
			col.f64 = append(col.f64, v)
		case ColumnStoreValueFloat32:
			trimmed, asciiOK := trimASCIIWhitespaceBytes(f.data)
			var s string
			if asciiOK {
				s = string(trimmed)
			} else {
				s = strings.TrimSpace(string(f.data))
			}
			v, parseErr := strconv.ParseFloat(s, 32)
			if parseErr != nil || math.IsNaN(v) || math.IsInf(v, 0) {
				rollback()
				return 0, fmt.Errorf("TSV column %q invalid %s %q", spec.name, vt, string(f.data))
			}
			extraBytes += appendCompactBucketColFlag(col, prevRows, compactFlagPresent)
			col.f32 = append(col.f32, float32(v))
		case ColumnStoreValueBool:
			bv, ok := parseIngestTSVDocBoolBytes(f.data)
			if !ok {
				rollback()
				return 0, fmt.Errorf("TSV column %q invalid bool %q", spec.name, string(f.data))
			}
			extraBytes += appendCompactBucketColFlag(col, prevRows, compactFlagPresent)
			col.bools = append(col.bools, bv)
		default:
			// String columns are deferred until all fallible columns validate so
			// rejected rows never intern new dictionary entries.
		}
	}

	for _, i := range plan.stringColIndices {
		f := fields[i]
		if f.isNull {
			continue
		}
		dIdx := plan.cols[i].declaredColIdx
		col := &b.cols[dIdx]
		var norm []byte
		norm, w.tsvUTF8Buf = normalizeIngestTSVUTF8Bytes(w.tsvUTF8Buf, f.data)
		code, isNew, internErr := col.strDict.intern(norm)
		if internErr != nil {
			rollback()
			return 0, internErr
		}
		if isNew {
			// Account for arena bytes + uint32 offset + uint64 hash + hash-table slot.
			extraBytes += int64(len(norm)) + 20
		}
		extraBytes += appendCompactBucketColFlag(col, prevRows, compactFlagPresent)
		col.codes = append(col.codes, code)
	}

	var genIDBuf [40]byte
	idSlice := idRaw
	if len(idSlice) == 0 {
		w.seq++
		var raw [20]byte
		copy(raw[0:8], w.runPrefix[:])
		binary.BigEndian.PutUint32(raw[8:12], w.workerID)
		binary.BigEndian.PutUint64(raw[12:20], w.seq)
		hex.Encode(genIDBuf[:], raw[:])
		idSlice = genIDBuf[:]
	}
	if uint64(len(b.idArena))+uint64(len(idSlice)) > math.MaxUint32 {
		rollback()
		return 0, errors.New("collections: compact ingest ID arena exceeds uint32 offset capacity")
	}
	if prevRows > 0 && w.batchCompactPresorted {
		if bytes.Compare(b.idAt(prevRows-1), idSlice) > 0 {
			w.batchCompactPresorted = false
		}
	}
	b.idArena = append(b.idArena, idSlice...)
	b.idOffsets = append(b.idOffsets, uint32(len(b.idArena)))
	b.rows = prevRows + 1

	delta := plan.compactFixedRowBytes + int64(len(idSlice)) + 4 + extraBytes
	b.approxBytes += delta
	return delta, nil
}

func compactBucketDuplicateCheckAndOrder(bucket *compactSortBucket, presorted bool) ([]uint32, error) {
	if bucket == nil || bucket.rows <= 1 {
		return nil, nil
	}
	if presorted {
		for i := 1; i < bucket.rows; i++ {
			if bytes.Equal(bucket.idAt(i-1), bucket.idAt(i)) {
				return nil, ErrDuplicateDocumentID
			}
		}
		return nil, nil
	}
	order := make([]uint32, bucket.rows)
	for i := range order {
		order[i] = uint32(i)
	}
	sort.Slice(order, func(i, j int) bool {
		return bytes.Compare(bucket.idAt(int(order[i])), bucket.idAt(int(order[j]))) < 0
	})
	for i := 1; i < len(order); i++ {
		if bytes.Equal(bucket.idAt(int(order[i-1])), bucket.idAt(int(order[i]))) {
			return nil, ErrDuplicateDocumentID
		}
	}
	return order, nil
}

func reconstructIngestDocumentsFromCompactBucket(cfg ColumnStoreConfig, bucket *compactSortBucket, order []uint32) ([][]byte, [][]byte, error) {
	if bucket == nil {
		return nil, nil, errors.New("collections: ingest prebuilt missing compact bucket for document reconstruction")
	}
	n := bucket.rows
	if order != nil {
		n = len(order)
	}
	outIDs := make([][]byte, n)
	outDocs := make([][]byte, n)
	numCols := len(cfg.Columns)
	if len(bucket.cols) != numCols {
		return nil, nil, fmt.Errorf("collections: compact bucket columns=%d want %d", len(bucket.cols), numCols)
	}
	rowVals := make([]columnDeclaredValue, numCols)
	var arena []byte
	for i := 0; i < n; i++ {
		r := i
		if order != nil {
			r = int(order[i])
		}
		for c := 0; c < numCols; c++ {
			rowVals[c] = bucket.cols[c].valueAt(r)
		}
		var doc []byte
		var err error
		arena, doc, err = reconstructColumnJSONDocumentProjectedInto(arena, cfg, nil, rowVals, nil, nil)
		if err != nil {
			return nil, nil, err
		}
		outIDs[i] = bytes.Clone(bucket.idAt(r))
		outDocs[i] = doc
	}
	return outIDs, outDocs, nil
}
