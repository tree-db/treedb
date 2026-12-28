package collections

import (
	"bytes"
	"context"
	"errors"
	"sort"
	"unsafe"

	backenddb "treedb.dev/engine/db"
)

type columnPhysicalVisibleRow struct {
	Preserved         *columnRowCoordinates
	Generation        uint64
	PartID            uint64
	AppliedCommandLSN uint64
	Operation         ColumnPublishOperation
	RowIndex          int
	ID                []byte
	Values            []columnDeclaredValue
	Deleted           bool
}

type columnPhysicalVisibilityResult struct {
	Rows        []columnPhysicalVisibleRow
	Diagnostics columnPhysicalScanDiagnostics
}

func (c *Collection) scanColumnPhysicalVisibleRows(projected []string) (columnPhysicalVisibilityResult, error) {
	return c.scanColumnPhysicalVisibleRowsWithReadIntegrity(projected, ColumnAssetReadIntegrityVerify)
}

func (c *Collection) scanColumnPhysicalVisibleRowsWithReadIntegrity(projected []string, readIntegrity ColumnAssetReadIntegrity) (columnPhysicalVisibilityResult, error) {
	if c == nil {
		return columnPhysicalVisibilityResult{}, errCollectionNil
	}
	if c.db == nil {
		return columnPhysicalVisibilityResult{}, errCollectionDBNil
	}
	snap := c.db.AcquireSnapshot()
	if snap == nil {
		return columnPhysicalVisibilityResult{}, errCollectionDBNil
	}
	defer func() { _ = snap.Close() }()
	snap.MarkForegroundRead()
	collectionName := c.collectionName()
	catalog, err := loadCollectionCatalog(snap, collectionName)
	if err != nil {
		return columnPhysicalVisibilityResult{}, err
	}
	if catalog == nil {
		return columnPhysicalVisibilityResult{}, errCollectionNotFound
	}
	rootName := collectionColumnManifestRootName(collectionName)
	rootID := catalog.rootID(rootName)
	cfgPtr := catalog.meta.Options.ColumnStore
	columnStoreEnabled := cfgPtr != nil
	var cfg ColumnStoreConfig
	if cfgPtr != nil {
		cfg = cfgPtr.copy()
	}
	return c.scanColumnPhysicalVisibleRowsAtSnapshotWithReadIntegrity(snap, catalog, collectionName, rootID, cfg, columnStoreEnabled, projected, readIntegrity)
}

func (c *Collection) scanColumnPhysicalVisibleRowsAtSnapshot(
	snap *backenddb.Snapshot,
	catalog *collectionCatalog,
	collectionName string,
	rootID uint64,
	cfg ColumnStoreConfig,
	columnStoreEnabled bool,
	projected []string,
) (columnPhysicalVisibilityResult, error) {
	return c.scanColumnPhysicalVisibleRowsAtSnapshotWithReadIntegrity(snap, catalog, collectionName, rootID, cfg, columnStoreEnabled, projected, ColumnAssetReadIntegrityVerify)
}

func (c *Collection) scanColumnPhysicalVisibleRowsAtSnapshotWithReadIntegrity(
	snap *backenddb.Snapshot,
	catalog *collectionCatalog,
	collectionName string,
	rootID uint64,
	cfg ColumnStoreConfig,
	columnStoreEnabled bool,
	projected []string,
	readIntegrity ColumnAssetReadIntegrity,
) (columnPhysicalVisibilityResult, error) {
	return c.scanColumnPhysicalVisibleRowsAtSnapshotForTargetsWithReadIntegrity(snap, catalog, collectionName, rootID, cfg, columnStoreEnabled, nil, projected, readIntegrity)
}

func (c *Collection) scanColumnPhysicalVisibleRowsAtSnapshotForTargets(
	snap *backenddb.Snapshot,
	catalog *collectionCatalog,
	collectionName string,
	rootID uint64,
	cfg ColumnStoreConfig,
	columnStoreEnabled bool,
	targets *columnPhysicalVisibilityTargetIDs,
	projected []string,
) (columnPhysicalVisibilityResult, error) {
	return c.scanColumnPhysicalVisibleRowsAtSnapshotForTargetsWithReadIntegrity(snap, catalog, collectionName, rootID, cfg, columnStoreEnabled, targets, projected, ColumnAssetReadIntegrityVerify)
}

func (c *Collection) scanColumnPhysicalVisibleRowsAtSnapshotForTargetsWithReadIntegrity(
	snap *backenddb.Snapshot,
	catalog *collectionCatalog,
	collectionName string,
	rootID uint64,
	cfg ColumnStoreConfig,
	columnStoreEnabled bool,
	targets *columnPhysicalVisibilityTargetIDs,
	projected []string,
	readIntegrity ColumnAssetReadIntegrity,
) (columnPhysicalVisibilityResult, error) {
	return c.scanColumnPhysicalVisibleRowsAtSnapshotForTargetsWithReadCache(snap, catalog, collectionName, rootID, cfg, columnStoreEnabled, targets, projected, readIntegrity, nil, nil, 0)
}

func (c *Collection) scanColumnPhysicalVisibleRowsAtSnapshotForTargetsWithReadCache(
	snap *backenddb.Snapshot,
	catalog *collectionCatalog,
	collectionName string,
	rootID uint64,
	cfg ColumnStoreConfig,
	columnStoreEnabled bool,
	targets *columnPhysicalVisibilityTargetIDs,
	projected []string,
	readIntegrity ColumnAssetReadIntegrity,
	ctx context.Context,
	readCache *columnPhysicalAssetReadCache,
	reserveValuesPerRow int,
) (columnPhysicalVisibilityResult, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return columnPhysicalVisibilityResult{}, err
		}
	}
	var shouldCancel func() bool
	if ctx != nil {
		shouldCancel = func() bool { return ctx.Err() != nil }
	}
	rowsSinceContextCheck := 0
	latest := columnPhysicalVisibilityIndex{reserveValuesPerRow: reserveValuesPerRow}
	diag, err := c.scanColumnPhysicalRowsAtSnapshot(snap, catalog, collectionName, rootID, cfg, columnStoreEnabled, columnPhysicalScanRequest{
		ProjectedColumns: projected,
		ReadIntegrity:    readIntegrity,
		ReadCache:        readCache,
		ShouldCancel:     shouldCancel,
		Visitor: func(row columnPhysicalScanRowView) error {
			if ctx != nil {
				rowsSinceContextCheck++
				if rowsSinceContextCheck&63 == 0 {
					if err := ctx.Err(); err != nil {
						return err
					}
				}
			}
			if targets != nil && !targets.contains(row.ID) {
				return nil
			}
			latest.upsert(row)
			return nil
		},
	})
	if err != nil {
		if ctx != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return columnPhysicalVisibilityResult{Diagnostics: diag}, ctxErr
			}
		}
		return columnPhysicalVisibilityResult{Diagnostics: diag}, err
	}
	rows := latest.rows
	// Metadata versions retain full-row authority in older manifest assets.
	// Resolve only the surviving metadata rows, not every historical version.
	if err := c.resolveColumnMetadataRows(ctx, snap, catalog, cfg, projected, readIntegrity, rows); err != nil {
		return columnPhysicalVisibilityResult{Diagnostics: diag}, err
	}
	sort.Slice(rows, func(i, j int) bool {
		return bytes.Compare(rows[i].ID, rows[j].ID) < 0
	})
	return columnPhysicalVisibilityResult{
		Rows:        rows,
		Diagnostics: diag,
	}, nil
}

type columnPhysicalVisibilityTargetIDs struct {
	byHash map[uint64][][]byte
}

func newColumnPhysicalVisibilityTargetIDs(ids [][]byte) *columnPhysicalVisibilityTargetIDs {
	if len(ids) == 0 {
		return nil
	}
	targets := &columnPhysicalVisibilityTargetIDs{
		byHash: make(map[uint64][][]byte, len(ids)),
	}
	for _, id := range ids {
		hash := columnPhysicalQueryHashBytes(id)
		targets.byHash[hash] = append(targets.byHash[hash], id)
	}
	return targets
}

func (targets *columnPhysicalVisibilityTargetIDs) contains(id []byte) bool {
	if targets == nil {
		return true
	}
	candidates := targets.byHash[columnPhysicalQueryHashBytes(id)]
	for _, candidate := range candidates {
		if bytes.Equal(candidate, id) {
			return true
		}
	}
	return false
}

func (c *Collection) latestColumnPhysicalVisibleRowAtSnapshot(
	snap *backenddb.Snapshot,
	catalog *collectionCatalog,
	id []byte,
	projected []string,
) (columnPhysicalVisibleRow, columnPhysicalScanDiagnostics, bool, error) {
	if catalog == nil {
		return columnPhysicalVisibleRow{}, columnPhysicalScanDiagnostics{}, false, errCollectionNotFound
	}
	if cfg := catalog.meta.Options.ColumnStore; cfg != nil && cfg.ActiveManifest != nil && cfg.ActiveManifest.Format == columnSourceDirectoryFormatV2 {
		return c.sourceDirectoryVisibleRowAtSnapshotV2(snap, catalog, id, projected)
	}
	cfgPtr := catalog.meta.Options.ColumnStore
	columnStoreEnabled := cfgPtr != nil
	var cfg ColumnStoreConfig
	if cfgPtr != nil {
		cfg = cfgPtr.copy()
	}
	collectionName := catalog.meta.Name
	rootID := catalog.rootID(collectionColumnManifestRootName(collectionName))
	var latest columnPhysicalVisibleRow
	found := false
	diag, err := c.scanColumnPhysicalRowsAtSnapshot(snap, catalog, collectionName, rootID, cfg, columnStoreEnabled, columnPhysicalScanRequest{
		ProjectedColumns: projected,
		Visitor: func(row columnPhysicalScanRowView) error {
			if !bytes.Equal(row.ID, id) {
				return nil
			}
			if !found {
				latest.ID = bytes.Clone(row.ID)
			}
			if !found || columnPhysicalScanRowViewNewer(row, latest) {
				assignColumnPhysicalVisibleRow(&latest, row)
				found = true
			}
			return nil
		},
	})
	if err == nil && found && latest.Preserved != nil {
		rows := []columnPhysicalVisibleRow{latest}
		err = c.resolveColumnMetadataRows(nil, snap, catalog, cfg, projected, ColumnAssetReadIntegrityVerify, rows)
		latest = rows[0]
	}
	return latest, diag, found, err
}

func (c *Collection) resolveColumnMetadataRows(ctx context.Context, snap *backenddb.Snapshot, catalog *collectionCatalog, cfg ColumnStoreConfig, projected []string, readIntegrity ColumnAssetReadIntegrity, rows []columnPhysicalVisibleRow) (resultErr error) {
	var view *CollectionReadView
	defer func() {
		if view != nil {
			closeErr := view.Close()
			if c.nativeOperationLocalReads {
				resultErr = errors.Join(resultErr, closeErr)
			}
		}
	}()
	var scratch columnPhysicalRowReaderScratch
	for i := range rows {
		if rows[i].Preserved == nil || rows[i].Deleted {
			continue
		}
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		if view == nil {
			view = newCollectionReadViewAtSnapshot(c, snap, catalog, false, "")
			if err := view.ensureAssetReadCaches(cfg, readIntegrity); err != nil {
				return err
			}
			if c.nativeOperationLocalReads {
				// These secondary reconstruction caches borrow the same native
				// query receipt. Keep their buffers local and avoid mmap custody.
				view.rowAssetReadCache.forceReadAtFallback = true
				view.typedColumnAssetReadCache.forceReadAtFallback = true
			}
		}
		physical, err := view.materializerColumnSnapshotView(cfg)
		if err != nil {
			return err
		}
		projection, err := view.pointRowScanProjection(physical, projected)
		if err != nil {
			return err
		}
		ref := DocumentRowRef{DocumentID: rows[i].ID, Generation: rows[i].Generation, PartID: rows[i].PartID, RowIndex: rows[i].RowIndex, AppliedCommandLSN: rows[i].AppliedCommandLSN}
		resolved, err := view.fetchDocumentPointRow(physical, ref, projection, &scratch, nil)
		if err != nil {
			return err
		}
		rows[i].Values = cloneColumnDeclaredValuesInto(rows[i].Values, resolved.Values)
	}
	return nil
}

type columnPhysicalVisibilityIndex struct {
	rows        []columnPhysicalVisibleRow
	byHash      map[uint64][]int
	bytesArena  []byte
	valuesArena []columnDeclaredValue
	// Compaction reserves full reconstructed rows; ordinary scans leave this zero.
	reserveValuesPerRow int
}

const (
	columnPhysicalVisibilityBytesArenaChunk  = 64 << 10
	columnPhysicalVisibilityValuesArenaChunk = 4096
)

func (idx *columnPhysicalVisibilityIndex) upsert(row columnPhysicalScanRowView) {
	hash := columnPhysicalQueryHashBytes(row.ID)
	if idx.byHash != nil {
		for _, pos := range idx.byHash[hash] {
			if bytes.Equal(idx.rows[pos].ID, row.ID) {
				if columnPhysicalScanRowViewNewer(row, idx.rows[pos]) {
					idx.assignColumnPhysicalVisibleRow(&idx.rows[pos], row)
				}
				return
			}
		}
	}
	if idx.byHash == nil {
		idx.byHash = make(map[uint64][]int, 1024)
	}
	idx.rows = append(idx.rows, columnPhysicalVisibleRow{ID: idx.cloneBytes(row.ID)})
	pos := len(idx.rows) - 1
	idx.assignColumnPhysicalVisibleRow(&idx.rows[pos], row)
	idx.byHash[hash] = append(idx.byHash[hash], pos)
}

func (idx *columnPhysicalVisibilityIndex) assignColumnPhysicalVisibleRow(dst *columnPhysicalVisibleRow, row columnPhysicalScanRowView) {
	dst.Preserved = row.Preserved
	dst.Generation = row.Generation
	dst.PartID = row.PartID
	dst.AppliedCommandLSN = row.AppliedCommandLSN
	dst.Operation = row.Operation
	dst.RowIndex = row.RowIndex
	dst.Deleted = row.Deleted
	if row.Deleted {
		clear(dst.Values)
		dst.Values = nil
		return
	}
	dst.Values = idx.cloneColumnDeclaredValues(dst.Values, row.Values)
}

func (idx *columnPhysicalVisibilityIndex) cloneColumnDeclaredValues(out, values []columnDeclaredValue) []columnDeclaredValue {
	width := max(len(values), idx.reserveValuesPerRow)
	if width == 0 {
		clear(out)
		return nil
	}
	stale := out
	if cap(out) >= width {
		stale = out[min(len(out), len(values)):]
		out = out[:len(values)]
	} else {
		if cap(idx.valuesArena)-len(idx.valuesArena) < width {
			idx.valuesArena = make([]columnDeclaredValue, 0, max(columnPhysicalVisibilityValuesArenaChunk, width))
		}
		start := len(idx.valuesArena)
		idx.valuesArena = idx.valuesArena[:start+width]
		// Each row may expand only into its own reserved span during reconstruction.
		out = idx.valuesArena[start : start+len(values) : start+width]
	}
	copy(out, values)
	for i := range out {
		if out[i].Float32Vector != nil {
			out[i].Float32Vector = append([]float32(nil), out[i].Float32Vector...)
		}
		if out[i].DenseNumericVector != nil {
			out[i].DenseNumericVector = idx.cloneBytes(out[i].DenseNumericVector)
		}
		if out[i].Uint32List != nil {
			out[i].Uint32List = append([]uint32(nil), out[i].Uint32List...)
		}
		if out[i].AdjacencyList != nil {
			out[i].AdjacencyList = append([]uint32(nil), out[i].AdjacencyList...)
		}
		if out[i].Bytes != nil {
			out[i].Bytes = idx.cloneBytes(out[i].Bytes)
		}
		if out[i].StringBytes != nil {
			out[i].StringBytes = idx.cloneBytes(out[i].StringBytes)
			out[i].String = ""
		}
	}
	// Clear after cloning so an input alias of the old span remains readable.
	clear(stale)
	return out
}

func (idx *columnPhysicalVisibilityIndex) cloneBytes(raw []byte) []byte {
	if len(raw) == 0 {
		return nil
	}
	if cap(idx.bytesArena)-len(idx.bytesArena) < len(raw) {
		chunk := columnPhysicalVisibilityBytesArenaChunk
		if len(raw) > chunk {
			chunk = len(raw)
		}
		idx.bytesArena = make([]byte, 0, chunk)
	}
	start := len(idx.bytesArena)
	idx.bytesArena = append(idx.bytesArena, raw...)
	return idx.bytesArena[start:len(idx.bytesArena)]
}

func assignColumnPhysicalVisibleRow(dst *columnPhysicalVisibleRow, row columnPhysicalScanRowView) {
	dst.Preserved = row.Preserved
	dst.Generation = row.Generation
	dst.PartID = row.PartID
	dst.AppliedCommandLSN = row.AppliedCommandLSN
	dst.Operation = row.Operation
	dst.RowIndex = row.RowIndex
	dst.Deleted = row.Deleted
	if row.Deleted {
		dst.Values = dst.Values[:0]
		return
	}
	dst.Values = cloneColumnDeclaredValuesInto(dst.Values, row.Values)
}

func columnPhysicalScanRowViewNewer(a columnPhysicalScanRowView, b columnPhysicalVisibleRow) bool {
	if a.AppliedCommandLSN != b.AppliedCommandLSN {
		return a.AppliedCommandLSN > b.AppliedCommandLSN
	}
	if a.Generation != b.Generation {
		return a.Generation > b.Generation
	}
	if a.PartID != b.PartID {
		return a.PartID > b.PartID
	}
	return a.RowIndex > b.RowIndex
}

func columnPhysicalVisibleRowNewer(a, b columnPhysicalVisibleRow) bool {
	if a.AppliedCommandLSN != b.AppliedCommandLSN {
		return a.AppliedCommandLSN > b.AppliedCommandLSN
	}
	if a.Generation != b.Generation {
		return a.Generation > b.Generation
	}
	if a.PartID != b.PartID {
		return a.PartID > b.PartID
	}
	return a.RowIndex > b.RowIndex
}

const (
	cloneDeclaredValueMinRetainFloat32Cap = 64
	cloneDeclaredValueMinRetainUint32Cap  = 64
	cloneDeclaredValueMinRetainByteCap    = 256
)

func cloneDeclaredValueCanReuseCap(prevCap, needLen, minRetainCap int) bool {
	if prevCap < needLen {
		return false
	}
	maxCap := minRetainCap
	if needLen > maxCap/2 {
		if needLen > int(^uint(0)>>1)/2 {
			return true
		}
		maxCap = needLen * 2
	}
	return prevCap <= maxCap
}

func cloneColumnDeclaredValues(values []columnDeclaredValue) []columnDeclaredValue {
	if len(values) == 0 {
		return nil
	}
	return cloneColumnDeclaredValuesInto(make([]columnDeclaredValue, 0, len(values)), values)
}

const (
	cloneDeclaredValueFieldFloat32 uint8 = iota + 1
	cloneDeclaredValueFieldDenseNumeric
	cloneDeclaredValueFieldUint32List
	cloneDeclaredValueFieldAdjacencyList
	cloneDeclaredValueFieldBytes
	cloneDeclaredValueFieldStringBytes
)

type cloneDeclaredValueByteRange struct {
	start    uintptr
	end      uintptr
	rowIdx   int
	fieldTag uint8
}

func cloneDeclaredValueSliceByteRange[T any](s []T) (start, end uintptr) {
	if len(s) == 0 {
		return 0, 0
	}
	var zero T
	start = uintptr(unsafe.Pointer(unsafe.SliceData(s)))
	end = start + uintptr(len(s))*unsafe.Sizeof(zero)
	return start, end
}

func cloneDeclaredValueByteRangesOverlap(aStart, aEnd, bStart, bEnd uintptr) bool {
	return aStart < bEnd && bStart < aEnd
}

func cloneDeclaredValueHeadersShiftedOverlap(out, values []columnDeclaredValue) bool {
	if len(out) == 0 || len(values) == 0 {
		return false
	}
	outStart, outEnd := cloneDeclaredValueSliceByteRange(out)
	valStart, valEnd := cloneDeclaredValueSliceByteRange(values)
	return outStart != valStart && cloneDeclaredValueByteRangesOverlap(outStart, outEnd, valStart, valEnd)
}

func cloneDeclaredValueCollectSourceRanges(values []columnDeclaredValue, dst []cloneDeclaredValueByteRange) ([]cloneDeclaredValueByteRange, uintptr, uintptr) {
	var minStart, maxEnd uintptr
	add := func(start, end uintptr, rowIdx int, fieldTag uint8) {
		if start == end {
			return
		}
		if len(dst) == 0 {
			minStart = start
			maxEnd = end
		} else {
			if start < minStart {
				minStart = start
			}
			if end > maxEnd {
				maxEnd = end
			}
		}
		dst = append(dst, cloneDeclaredValueByteRange{
			start:    start,
			end:      end,
			rowIdx:   rowIdx,
			fieldTag: fieldTag,
		})
	}
	for i := range values {
		v := &values[i]
		s, e := cloneDeclaredValueSliceByteRange(v.Float32Vector)
		add(s, e, i, cloneDeclaredValueFieldFloat32)
		s, e = cloneDeclaredValueSliceByteRange(v.DenseNumericVector)
		add(s, e, i, cloneDeclaredValueFieldDenseNumeric)
		s, e = cloneDeclaredValueSliceByteRange(v.Uint32List)
		add(s, e, i, cloneDeclaredValueFieldUint32List)
		s, e = cloneDeclaredValueSliceByteRange(v.AdjacencyList)
		add(s, e, i, cloneDeclaredValueFieldAdjacencyList)
		s, e = cloneDeclaredValueSliceByteRange(v.Bytes)
		add(s, e, i, cloneDeclaredValueFieldBytes)
		s, e = cloneDeclaredValueSliceByteRange(v.StringBytes)
		add(s, e, i, cloneDeclaredValueFieldStringBytes)
	}
	return dst, minStart, maxEnd
}

// cloneDeclaredValueReuseHasAlias reports whether any reusable out[i] backing
// buffer (for i < prevLen) overlaps either:
//   - a different source slice (j != i or field != dstField) in values, such as
//     shifted mixed-owner compaction merging [B, C] into [A, B, C], or
//   - another reusable out backing buffer.
//
// Same-index, same-field aliasing (e.g. out[i] == values[i]) remains allowed
// because Go's copy handles single-slice overlap safely.
func cloneDeclaredValueReuseHasAlias(out []columnDeclaredValue, prevLen int, values []columnDeclaredValue) bool {
	if prevLen <= 0 || len(values) == 0 {
		return false
	}
	limit := prevLen
	if limit > len(values) {
		limit = len(values)
	}

	var srcStack [32]cloneDeclaredValueByteRange
	srcRanges, srcMin, srcMax := cloneDeclaredValueCollectSourceRanges(values, srcStack[:0])

	var dstStack [32]cloneDeclaredValueByteRange
	dstRanges := dstStack[:0]
	var dstMin, dstMax uintptr

	checkDst := func(start, end uintptr, rowIdx int, fieldTag uint8) bool {
		if len(srcRanges) > 0 && cloneDeclaredValueByteRangesOverlap(start, end, srcMin, srcMax) {
			for k := range srcRanges {
				r := srcRanges[k]
				if r.rowIdx == rowIdx && r.fieldTag == fieldTag {
					continue
				}
				if cloneDeclaredValueByteRangesOverlap(start, end, r.start, r.end) {
					return true
				}
			}
		}
		if len(dstRanges) > 0 && cloneDeclaredValueByteRangesOverlap(start, end, dstMin, dstMax) {
			for k := range dstRanges {
				r := dstRanges[k]
				if cloneDeclaredValueByteRangesOverlap(start, end, r.start, r.end) {
					return true
				}
			}
		}
		if len(dstRanges) == 0 {
			dstMin = start
			dstMax = end
		} else {
			if start < dstMin {
				dstMin = start
			}
			if end > dstMax {
				dstMax = end
			}
		}
		dstRanges = append(dstRanges, cloneDeclaredValueByteRange{
			start:    start,
			end:      end,
			rowIdx:   rowIdx,
			fieldTag: fieldTag,
		})
		return false
	}

	for i := 0; i < limit; i++ {
		v := &values[i]
		prev := &out[i]
		if n := len(v.Float32Vector); n > 0 && cloneDeclaredValueCanReuseCap(cap(prev.Float32Vector), n, cloneDeclaredValueMinRetainFloat32Cap) {
			s, e := cloneDeclaredValueSliceByteRange(prev.Float32Vector[:n])
			if checkDst(s, e, i, cloneDeclaredValueFieldFloat32) {
				return true
			}
		}
		if n := len(v.DenseNumericVector); n > 0 && cloneDeclaredValueCanReuseCap(cap(prev.DenseNumericVector), n, cloneDeclaredValueMinRetainByteCap) {
			s, e := cloneDeclaredValueSliceByteRange(prev.DenseNumericVector[:n])
			if checkDst(s, e, i, cloneDeclaredValueFieldDenseNumeric) {
				return true
			}
		}
		if n := len(v.Uint32List); n > 0 && cloneDeclaredValueCanReuseCap(cap(prev.Uint32List), n, cloneDeclaredValueMinRetainUint32Cap) {
			s, e := cloneDeclaredValueSliceByteRange(prev.Uint32List[:n])
			if checkDst(s, e, i, cloneDeclaredValueFieldUint32List) {
				return true
			}
		}
		if n := len(v.AdjacencyList); n > 0 && cloneDeclaredValueCanReuseCap(cap(prev.AdjacencyList), n, cloneDeclaredValueMinRetainUint32Cap) {
			s, e := cloneDeclaredValueSliceByteRange(prev.AdjacencyList[:n])
			if checkDst(s, e, i, cloneDeclaredValueFieldAdjacencyList) {
				return true
			}
		}
		if n := len(v.Bytes); n > 0 && cloneDeclaredValueCanReuseCap(cap(prev.Bytes), n, cloneDeclaredValueMinRetainByteCap) {
			s, e := cloneDeclaredValueSliceByteRange(prev.Bytes[:n])
			if checkDst(s, e, i, cloneDeclaredValueFieldBytes) {
				return true
			}
		}
	}
	return false
}

func cloneColumnDeclaredValuesInto(out []columnDeclaredValue, values []columnDeclaredValue) []columnDeclaredValue {
	if len(values) == 0 {
		return out[:0]
	}
	prevLen := len(out)
	if cap(out) < len(values) {
		out = make([]columnDeclaredValue, len(values))
		prevLen = 0
	} else {
		out = out[:len(values)]
		if cloneDeclaredValueHeadersShiftedOverlap(out, values) {
			out = make([]columnDeclaredValue, len(values))
			prevLen = 0
		} else if prevLen > 0 && cloneDeclaredValueReuseHasAlias(out, prevLen, values) {
			prevLen = 0
		}
	}

	// Pass 1: count total fresh slab elements needed for fields that cannot
	// safely reuse an existing out[i] slice (only i < prevLen may be reused).
	freshFloat32 := 0
	freshBytes := 0
	freshUint32 := 0
	for i := range values {
		v := &values[i]
		if n := len(v.Float32Vector); n > 0 {
			if i >= prevLen || !cloneDeclaredValueCanReuseCap(cap(out[i].Float32Vector), n, cloneDeclaredValueMinRetainFloat32Cap) {
				freshFloat32 += n
			}
		}
		if n := len(v.DenseNumericVector); n > 0 {
			if i >= prevLen || !cloneDeclaredValueCanReuseCap(cap(out[i].DenseNumericVector), n, cloneDeclaredValueMinRetainByteCap) {
				freshBytes += n
			}
		}
		if n := len(v.Bytes); n > 0 {
			if i >= prevLen || !cloneDeclaredValueCanReuseCap(cap(out[i].Bytes), n, cloneDeclaredValueMinRetainByteCap) {
				freshBytes += n
			}
		}
		if n := len(v.Uint32List); n > 0 {
			if i >= prevLen || !cloneDeclaredValueCanReuseCap(cap(out[i].Uint32List), n, cloneDeclaredValueMinRetainUint32Cap) {
				freshUint32 += n
			}
		}
		if n := len(v.AdjacencyList); n > 0 {
			if i >= prevLen || !cloneDeclaredValueCanReuseCap(cap(out[i].AdjacencyList), n, cloneDeclaredValueMinRetainUint32Cap) {
				freshUint32 += n
			}
		}
	}

	var float32Slab []float32
	if freshFloat32 > 0 {
		float32Slab = make([]float32, freshFloat32)
	}
	var byteSlab []byte
	if freshBytes > 0 {
		byteSlab = make([]byte, freshBytes)
	}
	var uint32Slab []uint32
	if freshUint32 > 0 {
		uint32Slab = make([]uint32, freshUint32)
	}
	float32Off := 0
	byteOff := 0
	uint32Off := 0

	// Pass 2: populate out[i]. For i < prevLen, reuse prev slice backing without
	// zeroing first so aliased self-clones (e.g. mergeColumnReconstructionValuesInto)
	// remain overlap-safe. Pack fresh clones into contiguous slabs with 3-index caps.
	for i := range values {
		var prev columnDeclaredValue
		if i < prevLen {
			prev = out[i]
		}
		v := values[i]
		out[i] = v

		if n := len(v.Float32Vector); n > 0 {
			if i < prevLen && cloneDeclaredValueCanReuseCap(cap(prev.Float32Vector), n, cloneDeclaredValueMinRetainFloat32Cap) {
				dst := prev.Float32Vector[:n]
				copy(dst, v.Float32Vector)
				out[i].Float32Vector = dst
			} else {
				dst := float32Slab[float32Off : float32Off+n : float32Off+n]
				float32Off += n
				copy(dst, v.Float32Vector)
				out[i].Float32Vector = dst
			}
		} else if v.Float32Vector != nil {
			out[i].Float32Vector = nil
		}

		if n := len(v.DenseNumericVector); n > 0 {
			if i < prevLen && cloneDeclaredValueCanReuseCap(cap(prev.DenseNumericVector), n, cloneDeclaredValueMinRetainByteCap) {
				dst := prev.DenseNumericVector[:n]
				copy(dst, v.DenseNumericVector)
				out[i].DenseNumericVector = dst
			} else {
				dst := byteSlab[byteOff : byteOff+n : byteOff+n]
				byteOff += n
				copy(dst, v.DenseNumericVector)
				out[i].DenseNumericVector = dst
			}
		} else if v.DenseNumericVector != nil {
			out[i].DenseNumericVector = nil
		}

		if n := len(v.Uint32List); n > 0 {
			if i < prevLen && cloneDeclaredValueCanReuseCap(cap(prev.Uint32List), n, cloneDeclaredValueMinRetainUint32Cap) {
				dst := prev.Uint32List[:n]
				copy(dst, v.Uint32List)
				out[i].Uint32List = dst
			} else {
				dst := uint32Slab[uint32Off : uint32Off+n : uint32Off+n]
				uint32Off += n
				copy(dst, v.Uint32List)
				out[i].Uint32List = dst
			}
		} else if v.Uint32List != nil {
			out[i].Uint32List = nil
		}

		if n := len(v.AdjacencyList); n > 0 {
			if i < prevLen && cloneDeclaredValueCanReuseCap(cap(prev.AdjacencyList), n, cloneDeclaredValueMinRetainUint32Cap) {
				dst := prev.AdjacencyList[:n]
				copy(dst, v.AdjacencyList)
				out[i].AdjacencyList = dst
			} else {
				dst := uint32Slab[uint32Off : uint32Off+n : uint32Off+n]
				uint32Off += n
				copy(dst, v.AdjacencyList)
				out[i].AdjacencyList = dst
			}
		} else if v.AdjacencyList != nil {
			out[i].AdjacencyList = nil
		}

		if n := len(v.Bytes); n > 0 {
			if i < prevLen && cloneDeclaredValueCanReuseCap(cap(prev.Bytes), n, cloneDeclaredValueMinRetainByteCap) {
				dst := prev.Bytes[:n]
				copy(dst, v.Bytes)
				out[i].Bytes = dst
			} else {
				dst := byteSlab[byteOff : byteOff+n : byteOff+n]
				byteOff += n
				copy(dst, v.Bytes)
				out[i].Bytes = dst
			}
		} else if v.Bytes != nil {
			out[i].Bytes = nil
		}

		if v.StringBytes != nil {
			out[i].String = string(v.StringBytes)
			out[i].StringBytes = nil
		}
	}
	return out
}
