package query

import (
	"context"
	"errors"
	"fmt"
	"math"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"

	"treedb.dev/collections"
)

// ErrColumnStreamUnsupported is returned when a query or collection cannot be
// served directly from typed columnar parts as Arrow-ready batches. Callers
// should fall back to standard row-based database/sql execution. No partial
// batches are emitted when this error is returned.
var ErrColumnStreamUnsupported = errors.New("treedb/query: query unsupported for direct column batch streaming")

// MaxColumnStreamBatchRows caps the number of rows in any emitted ColumnBatch.
const MaxColumnStreamBatchRows = 65536

// ColumnBatchKind identifies the Arrow-ready vector layout carried by a
// ColumnVector.
type ColumnBatchKind uint8

const (
	ColumnBatchUnknown ColumnBatchKind = iota
	ColumnBatchInt64
	ColumnBatchUint64
	ColumnBatchFloat64
	ColumnBatchBool
	ColumnBatchUTF8
	ColumnBatchBytes
)

// ColumnVector holds one projected column in Arrow-compatible layout for a
// bounded batch of rows.
type ColumnVector struct {
	Name     string
	SQLType  string // canonical SQL type name matching ColumnTypeDatabaseTypeName()
	Kind     ColumnBatchKind
	Validity []byte // Arrow polarity: 1=valid, 0=null (nil when HasNulls==false), LSB-first
	HasNulls bool
	Int64s   []int64
	Uint64s  []uint64 // avoids silent int64 overflow for values > math.MaxInt64
	Float64s []float64
	Bools    []byte  // Arrow LSB-first packed bits
	Offsets  []int32 // signed Arrow Utf8/Binary offsets, len = Rows+1 (overflow check -> ErrColumnStreamUnsupported)
	Data     []byte
}

// ColumnBatch is a bounded Arrow-ready batch of projected columns.
//
// Lifetime contract: all slices inside Columns are BORROWED and valid only for
// the duration of the emit callback. Consumers must copy or retain any data
// before returning from emit.
type ColumnBatch struct {
	Rows    int
	Columns []ColumnVector
}

// ColumnStreamColumn describes one projected column requested from
// StreamColumnBatches.
type ColumnStreamColumn struct {
	Name       string          // declared column name in typed storage
	OutputName string          // projected SQL output column name / alias
	SQLType    string          // canonical SQL type name matching ColumnTypeDatabaseTypeName()
	Kind       ColumnBatchKind // target Arrow-ready batch kind
}

// ColumnStreamRequest configures direct parallel columnar batch streaming over
// a single collection's active typedcolumn parts.
type ColumnStreamRequest struct {
	Collection *collections.Collection
	Columns    []ColumnStreamColumn
	// Limit caps total emitted rows when >= 0. A negative value streams all
	// visible rows.
	Limit int64
	// Workers controls scan concurrency when <= 0 defaults apply.
	Workers int
}

var errColumnStreamLimitReached = errors.New("treedb/query: column stream limit reached")

type columnStreamColBuf struct {
	validity []byte
	int64s   []int64
	uint64s  []uint64
	float64s []float64
	bools    []byte
	offsets  []int32
	data     []byte
}

type columnStreamWorkerBuf struct {
	batch ColumnBatch
	cols  []columnStreamColBuf
}

func (wb *columnStreamWorkerBuf) init(cols []ColumnStreamColumn) {
	wb.batch.Columns = make([]ColumnVector, len(cols))
	wb.cols = make([]columnStreamColBuf, len(cols))
	for i, c := range cols {
		wb.batch.Columns[i] = ColumnVector{
			Name:    c.OutputName,
			SQLType: c.SQLType,
			Kind:    c.Kind,
		}
	}
}

func ensureBitmapLen(buf []byte, nRows int) []byte {
	nBytes := (nRows + 7) >> 3
	if cap(buf) < nBytes {
		buf = make([]byte, nBytes)
	} else {
		buf = buf[:nBytes]
		clear(buf)
	}
	return buf
}

func setBitLSB(buf []byte, idx int) {
	buf[idx>>3] |= 1 << (uint(idx) & 7)
}

func setBitmapAllValid(buf []byte, nRows int) {
	nBytes := (nRows + 7) >> 3
	for i := 0; i < nBytes; i++ {
		buf[i] = 0xff
	}
	if rem := nRows & 7; rem != 0 {
		buf[nBytes-1] = (1 << uint(rem)) - 1
	}
}

func columnBatchKindForStorageType(vt collections.ColumnStoreValueType) ColumnBatchKind {
	if !collections.ColumnarProjectedScanSupportsType(vt) {
		return ColumnBatchUnknown
	}
	switch vt {
	case collections.ColumnStoreValueInt64,
		collections.ColumnStoreValueInt32,
		collections.ColumnStoreValueInt16,
		collections.ColumnStoreValueInt8:
		return ColumnBatchInt64
	case collections.ColumnStoreValueUint64,
		collections.ColumnStoreValueUint32,
		collections.ColumnStoreValueUint16,
		collections.ColumnStoreValueUint8:
		return ColumnBatchUint64
	case collections.ColumnStoreValueDouble,
		collections.ColumnStoreValueFloat32:
		return ColumnBatchFloat64
	case collections.ColumnStoreValueBool:
		return ColumnBatchBool
	case collections.ColumnStoreValueString:
		return ColumnBatchUTF8
	case collections.ColumnStoreValueBytes:
		return ColumnBatchBytes
	default:
		return ColumnBatchUnknown
	}
}

func validateColumnStreamKinds(col *collections.Collection, cols []ColumnStreamColumn) error {
	meta := col.Meta()
	if meta.Options.ColumnStore == nil || !meta.Options.ColumnStore.Enabled {
		return fmt.Errorf("%w: typed storage not enabled", ErrColumnStreamUnsupported)
	}
	byName := make(map[string]collections.ColumnStoreValueType, len(meta.Options.ColumnStore.Columns)*2)
	for _, cs := range meta.Options.ColumnStore.Columns {
		if cs.Name != "" {
			byName[cs.Name] = cs.ValueType
		}
		if cs.Path != "" {
			byName[cs.Path] = cs.ValueType
		}
	}
	for _, reqCol := range cols {
		vt, ok := byName[reqCol.Name]
		if !ok {
			return fmt.Errorf("%w: column %q not declared in typed storage", ErrColumnStreamUnsupported, reqCol.Name)
		}
		wantKind := columnBatchKindForStorageType(vt)
		if wantKind == ColumnBatchUnknown || reqCol.Kind != wantKind {
			return fmt.Errorf("%w: column %q requested kind %d does not match storage type %q (expected kind %d)", ErrColumnStreamUnsupported, reqCol.Name, reqCol.Kind, vt, wantKind)
		}
	}
	return nil
}

// StreamColumnBatches streams projected columns directly from typedcolumn parts
// as bounded Arrow-ready batches (<= MaxColumnStreamBatchRows rows each).
//
// All eligibility checks (collection presence, RLS non-bypass, active
// typedcolumn parts, column coverage, and type support) run before the first
// emit call. If any check fails before any emit, ErrColumnStreamUnsupported is
// returned with zero emits. Once any emit has been invoked,
// ErrColumnStreamUnsupported is never returned.
func StreamColumnBatches(
	ctx context.Context,
	req ColumnStreamRequest,
	emit func(*ColumnBatch) error,
) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if req.Collection == nil {
		return fmt.Errorf("%w: nil collection", ErrColumnStreamUnsupported)
	}
	if emit == nil {
		return errors.New("treedb/query: nil column batch emit callback")
	}
	if len(req.Columns) == 0 {
		return fmt.Errorf("%w: no projected columns", ErrColumnStreamUnsupported)
	}
	for _, c := range req.Columns {
		if c.Name == "" || c.Kind == ColumnBatchUnknown {
			return fmt.Errorf("%w: unsupported column %q", ErrColumnStreamUnsupported, c.Name)
		}
	}
	if err := validateColumnStreamKinds(req.Collection, req.Columns); err != nil {
		return err
	}
	if req.Limit == 0 {
		return nil
	}

	colNames := make([]string, len(req.Columns))
	for i, c := range req.Columns {
		colNames[i] = c.Name
	}

	workers := req.Workers
	if workers <= 0 {
		if req.Limit >= 0 {
			workers = 1
		} else {
			workers = runtime.GOMAXPROCS(0)
			if workers > 8 {
				workers = 8
			}
			if workers < 1 {
				workers = 1
			}
		}
	}

	scanOpts := collections.ColumnarBatchScanOptions{
		Workers:                       workers,
		SkipStringDictMaterialization: true,
		SkipDictBytesMaterialization:  true,
		AcceptDictCodesU32:            true,
		ZeroCopyGranules:              true,
		EnforceRLS:                    true,
	}

	// Pre-validate uint64 columns across all parts before any emit callback runs
	// so an out-of-range uint64 (> math.MaxInt64) in a later part fails closed
	// with ErrColumnStreamUnsupported and zero partial emits.
	var uint64Cols []string
	for _, c := range req.Columns {
		if c.Kind == ColumnBatchUint64 {
			uint64Cols = append(uint64Cols, c.Name)
		}
	}
	if len(uint64Cols) > 0 {
		if _, preErr := req.Collection.ScanProjectedColumnsParallel(
			ctx,
			uint64Cols,
			scanOpts,
			func(_ int, _ *collections.ProjectedColumnBatch) error { return nil },
		); preErr != nil {
			if errors.Is(preErr, collections.ErrColumnQueryPlanUnsupported) ||
				strings.Contains(preErr.Error(), "no typed_column_part") ||
				strings.Contains(preErr.Error(), "requires active column manifest") ||
				strings.Contains(preErr.Error(), "typed storage not enabled") ||
				strings.Contains(preErr.Error(), "RLS is enforced") {
				return fmt.Errorf("%w: %v", ErrColumnStreamUnsupported, preErr)
			}
			return preErr
		}
	}

	workerBufs := make([]columnStreamWorkerBuf, workers)
	for i := range workerBufs {
		workerBufs[i].init(req.Columns)
	}

	var (
		emitMu     sync.Mutex
		emittedAny bool
		remaining  = req.Limit // < 0 means unlimited
		stopped    atomic.Bool
		stopErr    error
	)

	setStopErr := func(err error) {
		if err == nil {
			return
		}
		emitMu.Lock()
		if stopErr == nil {
			stopErr = err
		}
		stopped.Store(true)
		emitMu.Unlock()
	}

	_, err := req.Collection.ScanProjectedColumnsParallel(
		ctx,
		colNames,
		scanOpts,
		func(workerID int, batch *collections.ProjectedColumnBatch) error {
			if stopped.Load() {
				return errColumnStreamLimitReached
			}
			if batch == nil || batch.Rows <= 0 {
				return nil
			}
			if workerID < 0 || workerID >= len(workerBufs) {
				workerID = 0
			}
			wb := &workerBufs[workerID]
			srcRows := batch.Rows
			visible := batch.Visible

			pos := 0
			for pos < srcRows {
				if stopped.Load() {
					return errColumnStreamLimitReached
				}
				chunkCap := MaxColumnStreamBatchRows
				if req.Limit >= 0 {
					emitMu.Lock()
					rem := remaining
					emitMu.Unlock()
					if rem <= 0 {
						stopped.Store(true)
						return errColumnStreamLimitReached
					}
					if rem < int64(chunkCap) {
						chunkCap = int(rem)
					}
				}
				// Find up to chunkCap visible rows for this chunk before encoding.
				start := pos
				end := start
				outRows := 0
				hasInvisible := false
				for end < srcRows && outRows < chunkCap {
					if visible == nil || visible[end] {
						outRows++
					} else {
						hasInvisible = true
					}
					end++
				}
				pos = end
				if outRows == 0 {
					continue
				}

				// Encode chunk into worker-local reusable Arrow-ready vectors.
				if err := encodeProjectedChunk(wb, batch, req.Columns, start, end, outRows, hasInvisible); err != nil {
					setStopErr(err)
					return err
				}

				emitMu.Lock()
				if stopped.Load() {
					emitMu.Unlock()
					return errColumnStreamLimitReached
				}
				if remaining == 0 {
					stopped.Store(true)
					emitMu.Unlock()
					return errColumnStreamLimitReached
				}
				if remaining > 0 && int64(outRows) > remaining {
					trimBatch(&wb.batch, int(remaining))
					outRows = int(remaining)
				}
				emittedAny = true
				emitErr := emit(&wb.batch)
				if emitErr != nil {
					if stopErr == nil {
						stopErr = emitErr
					}
					stopped.Store(true)
					emitMu.Unlock()
					return emitErr
				}
				if remaining > 0 {
					remaining -= int64(outRows)
					if remaining == 0 {
						stopped.Store(true)
						emitMu.Unlock()
						return errColumnStreamLimitReached
					}
				}
				emitMu.Unlock()
			}
			return nil
		},
	)

	emitMu.Lock()
	hadEmit := emittedAny
	recordedStopErr := stopErr
	emitMu.Unlock()

	if err != nil {
		finalErr := err
		if errors.Is(err, errColumnStreamLimitReached) {
			if recordedStopErr == nil || errors.Is(recordedStopErr, errColumnStreamLimitReached) {
				return nil
			}
			finalErr = recordedStopErr
		} else if recordedStopErr != nil && !errors.Is(recordedStopErr, errColumnStreamLimitReached) {
			finalErr = recordedStopErr
		}

		if hadEmit {
			// Never return ErrColumnStreamUnsupported after any batch has been emitted.
			if errors.Is(finalErr, ErrColumnStreamUnsupported) || errors.Is(finalErr, collections.ErrColumnQueryPlanUnsupported) {
				return fmt.Errorf("treedb/query: column stream aborted after partial emit: %s", finalErr.Error())
			}
			return finalErr
		}

		if errors.Is(finalErr, ErrColumnStreamUnsupported) {
			return finalErr
		}
		if errors.Is(finalErr, collections.ErrColumnQueryPlanUnsupported) ||
			strings.Contains(finalErr.Error(), "no typed_column_part") ||
			strings.Contains(finalErr.Error(), "requires active column manifest") ||
			strings.Contains(finalErr.Error(), "typed storage not enabled") ||
			strings.Contains(finalErr.Error(), "RLS is enforced") {
			return fmt.Errorf("%w: %v", ErrColumnStreamUnsupported, finalErr)
		}
		return finalErr
	}
	return nil
}

func trimBatch(b *ColumnBatch, nRows int) {
	b.Rows = nRows
	bitmapBytes := (nRows + 7) >> 3
	for i := range b.Columns {
		v := &b.Columns[i]
		if v.HasNulls && len(v.Validity) > bitmapBytes {
			v.Validity = v.Validity[:bitmapBytes]
			if rem := nRows & 7; rem != 0 && bitmapBytes > 0 {
				v.Validity[bitmapBytes-1] &= (1 << uint(rem)) - 1
			}
		}
		switch v.Kind {
		case ColumnBatchInt64:
			if len(v.Int64s) > nRows {
				v.Int64s = v.Int64s[:nRows]
			}
		case ColumnBatchUint64:
			if len(v.Uint64s) > nRows {
				v.Uint64s = v.Uint64s[:nRows]
			}
		case ColumnBatchFloat64:
			if len(v.Float64s) > nRows {
				v.Float64s = v.Float64s[:nRows]
			}
		case ColumnBatchBool:
			if len(v.Bools) > bitmapBytes {
				v.Bools = v.Bools[:bitmapBytes]
				if rem := nRows & 7; rem != 0 && bitmapBytes > 0 {
					v.Bools[bitmapBytes-1] &= (1 << uint(rem)) - 1
				}
			}
		case ColumnBatchUTF8, ColumnBatchBytes:
			if len(v.Offsets) > nRows+1 {
				v.Offsets = v.Offsets[:nRows+1]
				v.Data = v.Data[:v.Offsets[nRows]]
			}
		}
	}
}

func encodeProjectedChunk(
	wb *columnStreamWorkerBuf,
	batch *collections.ProjectedColumnBatch,
	colSpecs []ColumnStreamColumn,
	start, end, outRows int,
	hasInvisible bool,
) error {
	visible := batch.Visible
	wb.batch.Rows = outRows
	for ci := range colSpecs {
		src := &batch.Columns[ci]
		dst := &wb.batch.Columns[ci]
		buf := &wb.cols[ci]
		dst.HasNulls = false
		dst.Validity = nil
		dst.Int64s = nil
		dst.Uint64s = nil
		dst.Float64s = nil
		dst.Bools = nil
		dst.Offsets = nil
		dst.Data = nil

		valid := src.Valid
		missing := src.Missing
		mayHaveNull := valid != nil || missing != nil

		switch dst.Kind {
		case ColumnBatchInt64:
			if cap(buf.int64s) < outRows {
				buf.int64s = make([]int64, outRows)
			} else {
				buf.int64s = buf.int64s[:outRows]
			}
			dst.Int64s = buf.int64s
			srcVals := src.Int64s
			if !hasInvisible && !mayHaveNull {
				copy(dst.Int64s, srcVals[start:end])
			} else {
				outIdx := 0
				hasNull := false
				var validity []byte
				for r := start; r < end; r++ {
					if visible != nil && !visible[r] {
						continue
					}
					isValid := (valid == nil || valid[r]) && (missing == nil || !missing[r])
					if isValid {
						if r < len(srcVals) {
							dst.Int64s[outIdx] = srcVals[r]
						} else {
							dst.Int64s[outIdx] = 0
						}
						if hasNull {
							setBitLSB(validity, outIdx)
						}
					} else {
						if !hasNull {
							hasNull = true
							buf.validity = ensureBitmapLen(buf.validity, outRows)
							validity = buf.validity
							setBitmapAllValid(validity, outIdx)
						}
						dst.Int64s[outIdx] = 0
					}
					outIdx++
				}
				if hasNull {
					dst.HasNulls = true
					dst.Validity = validity
				}
			}

		case ColumnBatchUint64:
			if cap(buf.uint64s) < outRows {
				buf.uint64s = make([]uint64, outRows)
			} else {
				buf.uint64s = buf.uint64s[:outRows]
			}
			dst.Uint64s = buf.uint64s
			srcVals := src.Int64s
			if !hasInvisible && !mayHaveNull {
				for i := 0; i < outRows; i++ {
					dst.Uint64s[i] = uint64(srcVals[start+i])
				}
			} else {
				outIdx := 0
				hasNull := false
				var validity []byte
				for r := start; r < end; r++ {
					if visible != nil && !visible[r] {
						continue
					}
					isValid := (valid == nil || valid[r]) && (missing == nil || !missing[r])
					if isValid {
						if r < len(srcVals) {
							dst.Uint64s[outIdx] = uint64(srcVals[r])
						} else {
							dst.Uint64s[outIdx] = 0
						}
						if hasNull {
							setBitLSB(validity, outIdx)
						}
					} else {
						if !hasNull {
							hasNull = true
							buf.validity = ensureBitmapLen(buf.validity, outRows)
							validity = buf.validity
							setBitmapAllValid(validity, outIdx)
						}
						dst.Uint64s[outIdx] = 0
					}
					outIdx++
				}
				if hasNull {
					dst.HasNulls = true
					dst.Validity = validity
				}
			}

		case ColumnBatchFloat64:
			if cap(buf.float64s) < outRows {
				buf.float64s = make([]float64, outRows)
			} else {
				buf.float64s = buf.float64s[:outRows]
			}
			dst.Float64s = buf.float64s
			srcVals := src.Float64s
			if !hasInvisible && !mayHaveNull {
				copy(dst.Float64s, srcVals[start:end])
			} else {
				outIdx := 0
				hasNull := false
				var validity []byte
				for r := start; r < end; r++ {
					if visible != nil && !visible[r] {
						continue
					}
					isValid := (valid == nil || valid[r]) && (missing == nil || !missing[r])
					if isValid {
						if r < len(srcVals) {
							dst.Float64s[outIdx] = srcVals[r]
						} else {
							dst.Float64s[outIdx] = 0
						}
						if hasNull {
							setBitLSB(validity, outIdx)
						}
					} else {
						if !hasNull {
							hasNull = true
							buf.validity = ensureBitmapLen(buf.validity, outRows)
							validity = buf.validity
							setBitmapAllValid(validity, outIdx)
						}
						dst.Float64s[outIdx] = 0
					}
					outIdx++
				}
				if hasNull {
					dst.HasNulls = true
					dst.Validity = validity
				}
			}

		case ColumnBatchBool:
			buf.bools = ensureBitmapLen(buf.bools, outRows)
			bools := buf.bools
			srcVals := src.Bools
			outIdx := 0
			hasNull := false
			var validity []byte
			for r := start; r < end; r++ {
				if visible != nil && !visible[r] {
					continue
				}
				isValid := (valid == nil || valid[r]) && (missing == nil || !missing[r])
				if isValid {
					if r < len(srcVals) && srcVals[r] {
						setBitLSB(bools, outIdx)
					}
					if hasNull {
						setBitLSB(validity, outIdx)
					}
				} else {
					if !hasNull {
						hasNull = true
						buf.validity = ensureBitmapLen(buf.validity, outRows)
						validity = buf.validity
						setBitmapAllValid(validity, outIdx)
					}
				}
				outIdx++
			}
			dst.Bools = bools
			if hasNull {
				dst.HasNulls = true
				dst.Validity = validity
			}

		case ColumnBatchUTF8:
			if err := encodeStringChunk(dst, buf, src, visible, valid, missing, start, end, outRows); err != nil {
				return err
			}

		case ColumnBatchBytes:
			if err := encodeBytesChunk(dst, buf, src, visible, valid, missing, start, end, outRows); err != nil {
				return err
			}

		default:
			return fmt.Errorf("%w: unsupported column batch kind %d for %q", ErrColumnStreamUnsupported, dst.Kind, dst.Name)
		}
	}
	return nil
}

func encodeStringChunk(
	dst *ColumnVector,
	buf *columnStreamColBuf,
	src *collections.ProjectedColumnSlice,
	visible, valid, missing []bool,
	start, end, outRows int,
) error {
	needOff := outRows + 1
	if cap(buf.offsets) < needOff {
		buf.offsets = make([]int32, needOff)
	} else {
		buf.offsets = buf.offsets[:needOff]
	}
	offsets := buf.offsets
	data := buf.data[:0]
	offsets[0] = 0

	hasArena := len(src.DictOffsets) > 1
	hasCodesU32 := len(src.DictCodesU32) > 0
	hasCodesI64 := len(src.DictCodes) > 0
	hasDictBytes := len(src.DictBytes) > 0
	hasDict := len(src.Dict) > 0

	outIdx := 0
	hasNull := false
	var validity []byte
	for r := start; r < end; r++ {
		if visible != nil && !visible[r] {
			continue
		}
		isValid := (valid == nil || valid[r]) && (missing == nil || !missing[r])
		if isValid {
			var b []byte
			var s string
			useBytes := false
			if hasArena && (hasCodesU32 || hasCodesI64) {
				var code uint64
				if hasCodesU32 {
					code = uint64(src.DictCodesU32[r])
				} else {
					code = uint64(src.DictCodes[r])
				}
				if code+1 < uint64(len(src.DictOffsets)) {
					lo := src.DictOffsets[code]
					hi := src.DictOffsets[code+1]
					b = src.DictArena[lo:hi]
					useBytes = true
				}
			} else if hasDictBytes && (hasCodesU32 || hasCodesI64) {
				var code int
				if hasCodesU32 {
					code = int(src.DictCodesU32[r])
				} else {
					code = int(src.DictCodes[r])
				}
				if code >= 0 && code < len(src.DictBytes) {
					b = src.DictBytes[code]
					useBytes = true
				}
			} else if hasDict && (hasCodesU32 || hasCodesI64) {
				var code int
				if hasCodesU32 {
					code = int(src.DictCodesU32[r])
				} else {
					code = int(src.DictCodes[r])
				}
				if code >= 0 && code < len(src.Dict) {
					s = src.Dict[code]
				}
			} else if r < len(src.Strings) {
				s = src.Strings[r]
			}
			var addLen int
			if useBytes {
				addLen = len(b)
			} else {
				addLen = len(s)
			}
			if int64(len(data))+int64(addLen) > math.MaxInt32 {
				return fmt.Errorf("%w: UTF8 batch byte size exceeds int32 Arrow offset limit for column %q", ErrColumnStreamUnsupported, dst.Name)
			}
			if useBytes {
				data = append(data, b...)
			} else {
				data = append(data, s...)
			}
			if hasNull {
				setBitLSB(validity, outIdx)
			}
		} else {
			if !hasNull {
				hasNull = true
				buf.validity = ensureBitmapLen(buf.validity, outRows)
				validity = buf.validity
				setBitmapAllValid(validity, outIdx)
			}
		}
		outIdx++
		offsets[outIdx] = int32(len(data))
	}
	buf.data = data
	dst.Offsets = offsets
	dst.Data = data
	if hasNull {
		dst.HasNulls = true
		dst.Validity = validity
	}
	return nil
}

func encodeBytesChunk(
	dst *ColumnVector,
	buf *columnStreamColBuf,
	src *collections.ProjectedColumnSlice,
	visible, valid, missing []bool,
	start, end, outRows int,
) error {
	needOff := outRows + 1
	if cap(buf.offsets) < needOff {
		buf.offsets = make([]int32, needOff)
	} else {
		buf.offsets = buf.offsets[:needOff]
	}
	offsets := buf.offsets
	data := buf.data[:0]
	offsets[0] = 0

	srcVals := src.Bytes
	outIdx := 0
	hasNull := false
	var validity []byte
	for r := start; r < end; r++ {
		if visible != nil && !visible[r] {
			continue
		}
		isValid := (valid == nil || valid[r]) && (missing == nil || !missing[r])
		if isValid {
			var b []byte
			if r < len(srcVals) {
				b = srcVals[r]
			}
			if int64(len(data))+int64(len(b)) > math.MaxInt32 {
				return fmt.Errorf("%w: binary batch byte size exceeds int32 Arrow offset limit for column %q", ErrColumnStreamUnsupported, dst.Name)
			}
			data = append(data, b...)
			if hasNull {
				setBitLSB(validity, outIdx)
			}
		} else {
			if !hasNull {
				hasNull = true
				buf.validity = ensureBitmapLen(buf.validity, outRows)
				validity = buf.validity
				setBitmapAllValid(validity, outIdx)
			}
		}
		outIdx++
		offsets[outIdx] = int32(len(data))
	}
	buf.data = data
	dst.Offsets = offsets
	dst.Data = data
	if hasNull {
		dst.HasNulls = true
		dst.Validity = validity
	}
	return nil
}
