package collections

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/buger/jsonparser"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/memtable"
)

func columnStoreNeedsRetainedPayloadTransform(meta CollectionMeta) bool {
	cfg := meta.Options.ColumnStore
	return cfg != nil && cfg.Enabled && cfg.RetainedPayload != ColumnRetainedPayloadFull
}

func columnStoreCanReconstructDocument(meta CollectionMeta) bool {
	cfg := meta.Options.ColumnStore
	return cfg != nil &&
		cfg.Enabled &&
		cfg.RetainedPayload != ColumnRetainedPayloadFull &&
		cfg.Reconstruction == ColumnReconstructionRetainedPayloadAndColumns &&
		cfg.ActiveManifest != nil &&
		cfg.RecoveryAuthoritativeManifest != nil &&
		(normalizedDocumentFormat(meta.Options.DocumentFormat) == DocumentFormatJSON ||
			(normalizedDocumentFormat(meta.Options.DocumentFormat) == DocumentFormatTemplateV1 &&
				columnStoreRetainedPayloadUsesTemplateV1(cfg)))
}

type columnDocumentReconstructionDiagnostics struct {
	VisibilityRows       int
	ReconstructionRows   int
	PhysicalBytesScanned int64
	VisibilityNanos      int64
	ReconstructionNanos  int64
}

func columnRetainedPayloadJSONFromJSONDocument(cfg ColumnStoreConfig, document []byte) ([]byte, error) {
	switch cfg.RetainedPayload {
	case ColumnRetainedPayloadFull:
		return bytes.Clone(document), nil
	case ColumnRetainedPayloadNone:
		return []byte("{}"), nil
	case ColumnRetainedPayloadNonColumn:
		if retained, ok, err := columnRetainedPayloadTopLevelJSON(cfg, document); ok || err != nil {
			return retained, err
		}
		obj, err := columnRetainedPayloadJSONObjectFromJSONDocument(cfg, document)
		if err != nil {
			return nil, err
		}
		out, err := json.Marshal(obj)
		if err != nil {
			return nil, fmt.Errorf("collections: encode retained column payload: %w", err)
		}
		return out, nil
	default:
		return nil, fmt.Errorf("collections: unsupported retained payload policy %q", cfg.RetainedPayload)
	}
}

// columnRetainedPayloadTopLevelJSON avoids decoding large declared arrays into
// interface values when every declared column is a top-level JSON member. The
// RawMessage values retain the standard JSON decoder's validation and duplicate
// key semantics while the nested-path case keeps using the established walker.
func columnRetainedPayloadTopLevelJSON(cfg ColumnStoreConfig, document []byte) ([]byte, bool, error) {
	for _, col := range cfg.Columns {
		if col.Path == "" || strings.Contains(col.Path, ".") {
			return nil, false, nil
		}
	}
	obj := make(map[string]json.RawMessage)
	if err := json.Unmarshal(document, &obj); err != nil {
		return nil, true, fmt.Errorf("collections: invalid JSON document for column retained payload: %w", err)
	}
	if obj == nil {
		return nil, true, errors.New("collections: column retained payload root must be a JSON object")
	}
	for _, col := range cfg.Columns {
		delete(obj, col.Path)
	}
	out, err := json.Marshal(obj)
	if err != nil {
		return nil, true, fmt.Errorf("collections: encode retained column payload: %w", err)
	}
	return out, true, nil
}

func columnRetainedPayloadJSONObjectFromJSONDocument(cfg ColumnStoreConfig, document []byte) (map[string]any, error) {
	switch cfg.RetainedPayload {
	case ColumnRetainedPayloadNone:
		return map[string]any{}, nil
	case ColumnRetainedPayloadNonColumn:
		obj, err := decodeColumnJSONObject(document)
		if err != nil {
			return nil, err
		}
		for _, col := range cfg.Columns {
			deleteColumnJSONPath(obj, col.Path)
		}
		return obj, nil
	default:
		return nil, fmt.Errorf("collections: retained payload policy %q cannot produce object payload", cfg.RetainedPayload)
	}
}

func columnRetainedPayloadFromJSONDocument(cfg ColumnStoreConfig, document []byte) ([]byte, error) {
	retained, err := columnRetainedPayloadJSONFromJSONDocument(cfg, document)
	if err != nil {
		return nil, err
	}
	if cfg.RetainedPayload == ColumnRetainedPayloadNonColumn && columnRetainedPayloadEffectiveEncoding(&cfg) == ColumnRetainedPayloadEncodingTemplateV1 {
		encoded, err := EncodeTemplateV1DocumentJSON(retained)
		if err != nil {
			return nil, fmt.Errorf("collections: encode template-v1 retained payload: %w", err)
		}
		return encoded, nil
	}
	return retained, nil
}

type columnRetainedPayloadStorageDocuments struct {
	documents                    [][]byte
	templateRecords              []templateV1Record
	semanticStreamBlocks         memtable.Table
	semanticStreamPrepareMetrics columnRetainedSemanticStreamV1PrepareMetrics
	declaredRows                 []columnDeclaredRow
	declaredValueSlabs           [][]columnDeclaredValue
	declaredRowsReady            bool
	declaredStringBackingBytes   int64
}

func prepareColumnRetainedPayloadStorageDocuments(cfg ColumnStoreConfig, documents [][]byte, fallback templateV1Resolver) (columnRetainedPayloadStorageDocuments, error) {
	out := columnRetainedPayloadStorageDocuments{documents: make([][]byte, len(documents))}
	if len(documents) == 0 {
		return out, nil
	}
	if cfg.RetainedPayload == ColumnRetainedPayloadNonColumn && columnRetainedPayloadEffectiveEncoding(&cfg) == ColumnRetainedPayloadEncodingTemplateV1 {
		encoded := make([][]byte, len(documents))
		for i, document := range documents {
			var next []byte
			var err error
			if hasTemplateV1Magic(document, templateV1StoredMagic) ||
				hasTemplateV1Magic(document, templateV1InputMagic) ||
				hasTemplateV1Magic(document, templateV1InsertDocumentMagic) {
				next, err = templateV1StoredDocumentToRetainedInput(cfg, document, fallback)
			} else {
				var retained []byte
				retained, err = columnRetainedPayloadJSONFromJSONDocument(cfg, document)
				if err == nil {
					next, err = EncodeTemplateV1DocumentJSON(retained)
				}
			}
			if err != nil {
				return columnRetainedPayloadStorageDocuments{}, fmt.Errorf("collections: encode template-v1 retained payload: %w", err)
			}
			encoded[i] = next
		}
		prepared, records, _, _, err := prepareTemplateV1InsertDocuments(encoded, fallback, false, false)
		if err != nil {
			return columnRetainedPayloadStorageDocuments{}, fmt.Errorf("collections: prepare template-v1 retained payload: %w", err)
		}
		out.documents = prepared
		out.templateRecords = records
		return out, nil
	}
	retainedJSON := make([][]byte, len(documents))
	for i, document := range documents {
		retained, err := columnRetainedPayloadJSONFromJSONDocument(cfg, document)
		if err != nil {
			return columnRetainedPayloadStorageDocuments{}, err
		}
		retainedJSON[i] = retained
	}
	out.documents = retainedJSON
	return out, nil
}

func columnRetainedPayloadTemplateResolver(snap *backenddb.Snapshot, catalog *collectionCatalog) templateV1Resolver {
	if snap == nil || catalog == nil || !columnStoreRetainedPayloadUsesTemplateV1(catalog.meta.Options.ColumnStore) {
		return nil
	}
	return &templateV1SnapshotResolver{
		snap:   snap,
		rootID: catalog.rootID(collectionTemplateRootName(catalog.meta.Name)),
		byID:   make(map[uint64]*templateV1Template),
		byHash: make(map[[32]byte]*templateV1Template),
	}
}

// ColumnRetainedPayloadFromJSONDocument applies the production retained-payload
// transform used when column-store declared fields are stripped from primary
// row payloads.
func ColumnRetainedPayloadFromJSONDocument(cfg ColumnStoreConfig, document []byte) ([]byte, error) {
	return columnRetainedPayloadFromJSONDocument(cfg, document)
}

func (c *Collection) reconstructColumnDocumentAtSnapshot(snap *backenddb.Snapshot, catalog *collectionCatalog, documentID []byte, retained []byte) ([]byte, error) {
	out, _, err := c.reconstructColumnDocumentAtSnapshotWithDiagnosticsBounded(snap, catalog, documentID, retained, nil, 0, 0)
	return out, err
}

func (c *Collection) reconstructColumnDocumentAtSnapshotBounded(snap *backenddb.Snapshot, catalog *collectionCatalog, documentID []byte, retained []byte, maxOutputBytes, maxBlockDecodeBytes int64) ([]byte, error) {
	return c.reconstructColumnDocumentAtSnapshotBoundedWithScratch(snap, catalog, documentID, retained, maxOutputBytes, maxBlockDecodeBytes, nil)
}

func (c *Collection) reconstructColumnDocumentAtSnapshotBoundedWithScratch(snap *backenddb.Snapshot, catalog *collectionCatalog, documentID []byte, retained []byte, maxOutputBytes, maxBlockDecodeBytes int64, admitScratch func(int64) error) ([]byte, error) {
	out, _, err := c.reconstructColumnDocumentAtSnapshotWithDiagnosticsBoundedWithScratch(snap, catalog, documentID, retained, nil, maxOutputBytes, maxBlockDecodeBytes, admitScratch)
	return out, err
}

func (c *Collection) reconstructColumnDocumentAtSnapshotWithObjectBounded(snap *backenddb.Snapshot, catalog *collectionCatalog, documentID []byte, retained []byte, retainedObj map[string]any, maxOutputBytes int64) ([]byte, error) {
	out, _, err := c.reconstructColumnDocumentAtSnapshotWithDiagnosticsBoundedWithScratch(snap, catalog, documentID, retained, retainedObj, maxOutputBytes, 0, nil)
	return out, err
}

func (c *Collection) reconstructColumnDocumentAtSnapshotWithDiagnostics(snap *backenddb.Snapshot, catalog *collectionCatalog, documentID []byte, retained []byte) ([]byte, columnDocumentReconstructionDiagnostics, error) {
	return c.reconstructColumnDocumentAtSnapshotWithDiagnosticsBoundedWithScratch(snap, catalog, documentID, retained, nil, 0, 0, nil)
}

func (c *Collection) reconstructColumnDocumentAtSnapshotWithDiagnosticsBounded(snap *backenddb.Snapshot, catalog *collectionCatalog, documentID []byte, retained []byte, retainedObj map[string]any, maxOutputBytes, maxBlockDecodeBytes int64) ([]byte, columnDocumentReconstructionDiagnostics, error) {
	return c.reconstructColumnDocumentAtSnapshotWithDiagnosticsBoundedWithScratch(snap, catalog, documentID, retained, retainedObj, maxOutputBytes, maxBlockDecodeBytes, nil)
}

func (c *Collection) reconstructColumnDocumentAtSnapshotWithDiagnosticsBoundedWithScratch(snap *backenddb.Snapshot, catalog *collectionCatalog, documentID []byte, retained []byte, retainedObj map[string]any, maxOutputBytes, maxBlockDecodeBytes int64, admitScratch func(int64) error) ([]byte, columnDocumentReconstructionDiagnostics, error) {
	var diag columnDocumentReconstructionDiagnostics
	if catalog == nil || catalog.meta.Options.ColumnStore == nil || !catalog.meta.Options.ColumnStore.Enabled {
		if maxOutputBytes > 0 && int64(len(retained)) > maxOutputBytes {
			return nil, diag, ErrIndexedRawDocBudgetExceeded
		}
		return bytes.Clone(retained), diag, nil
	}
	cfg := catalog.meta.Options.ColumnStore.copy()
	if cfg.RetainedPayload == ColumnRetainedPayloadFull {
		if maxOutputBytes > 0 && int64(len(retained)) > maxOutputBytes {
			return nil, diag, ErrIndexedRawDocBudgetExceeded
		}
		return bytes.Clone(retained), diag, nil
	}
	if retainedObj == nil && columnStoreRetainedPayloadUsesSemanticStreamV1(&cfg) && cfg.Reconstruction == ColumnReconstructionRetainedPayloadAndColumns {
		// Decode semantic-stream retained payload directly to map[string]any
		// so bounded reconstruction never marshals an intermediate JSON copy.
		// Apply maxBlockDecodeBytes (decode/live-memory budget) to the shared
		// multi-row storage block rather than the returned-row output cap.
		obj, ok, err := resolveColumnRetainedPayloadObjectAtSnapshotBoundedWithScratch(snap, catalog, cfg, retained, maxBlockDecodeBytes, admitScratch)
		if err != nil {
			return nil, diag, err
		}
		if ok {
			retainedObj = obj
		}
	}
	if retainedObj == nil {
		resolvedRetained, err := resolveColumnRetainedPayloadAtSnapshotBoundedWithScratch(snap, catalog, cfg, retained, maxBlockDecodeBytes, admitScratch)
		if err != nil {
			return nil, diag, err
		}
		retained = resolvedRetained
		if maxOutputBytes > 0 && hasTemplateV1Magic(retained, templateV1StoredMagic) {
			if _, err := templateV1StoredDocumentJSONLen(retained, columnRetainedPayloadTemplateResolver(snap, catalog), maxOutputBytes); err != nil {
				return nil, diag, err
			}
		}
	}
	if cfg.Reconstruction != ColumnReconstructionRetainedPayloadAndColumns {
		return nil, diag, fmt.Errorf("collections: unsupported column reconstruction policy %q", cfg.Reconstruction)
	}
	layout, err := ResolveTypedStorageLayout(catalog.meta)
	if err != nil {
		return nil, diag, err
	}
	if err := layout.EnsureReadSupported(); err != nil {
		return nil, diag, err
	}
	visibilityStart := time.Now()
	row, scanDiag, found, err := c.latestColumnPhysicalVisibleRowAtSnapshot(snap, catalog, documentID, nil)
	diag.VisibilityNanos = time.Since(visibilityStart).Nanoseconds()
	diag.PhysicalBytesScanned = scanDiag.PhysicalBytesScanned
	if err != nil {
		return nil, diag, err
	}
	if !found {
		return nil, diag, fmt.Errorf("collections: column reconstruction missing visible physical row for id %q", string(documentID))
	}
	diag.VisibilityRows = 1
	if row.Deleted {
		return nil, diag, fmt.Errorf("collections: column reconstruction latest physical row is deleted for id %q", string(documentID))
	}
	reconstructionStart := time.Now()
	manifestRootID := catalog.rootID(collectionColumnManifestRootName(catalog.meta.Name))
	typedValues, err := c.typedColumnPartValuesForVisibleRowAtSnapshot(snap, manifestRootID, cfg, row)
	if err != nil {
		return nil, diag, err
	}
	fullValues, err := mergeColumnReconstructionValues(cfg, row.Values, typedValues.Values)
	if err != nil {
		return nil, diag, err
	}
	var out []byte
	if retainedObj != nil {
		if maxOutputBytes > 0 {
			if err := columnDeclaredValuesMinJSONBytes(cfg, fullValues, maxOutputBytes); err != nil {
				return nil, diag, err
			}
		}
		_, out, err = reconstructColumnJSONDocumentFromObjectProjectedIntoBounded(nil, 0, cfg, retainedObj, fullValues, nil, nil, maxOutputBytes)
	} else {
		_, out, err = reconstructColumnDocumentFromVisibleRowValuesProjectedIntoWithResolverBounded(nil, cfg, retained, row, fullValues, nil, nil, columnRetainedPayloadTemplateResolver(snap, catalog), maxOutputBytes)
	}
	if err != nil {
		return nil, diag, err
	}
	diag.ReconstructionNanos = time.Since(reconstructionStart).Nanoseconds()
	diag.ReconstructionRows = 1
	return out, diag, nil
}

func reconstructColumnDocumentFromVisibleRow(cfg ColumnStoreConfig, retained []byte, row columnPhysicalVisibleRow) ([]byte, error) {
	if row.Deleted {
		return nil, errors.New("collections: column reconstruction latest physical row is deleted")
	}
	values, err := mergeColumnReconstructionValues(cfg, row.Values, nil)
	if err != nil {
		return nil, err
	}
	return reconstructColumnJSONDocument(cfg, retained, values)
}

func reconstructColumnDocumentFromVisibleRowValues(cfg ColumnStoreConfig, retained []byte, row columnPhysicalVisibleRow, values []columnDeclaredValue) ([]byte, error) {
	return reconstructColumnDocumentFromVisibleRowValuesProjected(cfg, retained, row, values, nil, nil)
}

func reconstructColumnDocumentFromVisibleRowValuesProjected(cfg ColumnStoreConfig, retained []byte, row columnPhysicalVisibleRow, values []columnDeclaredValue, projection *documentProjection, stats *DocumentMaterializationStats) ([]byte, error) {
	_, doc, err := reconstructColumnDocumentFromVisibleRowValuesProjectedInto(nil, cfg, retained, row, values, projection, stats)
	return doc, err
}

func reconstructColumnDocumentFromVisibleRowValuesProjectedInto(arena []byte, cfg ColumnStoreConfig, retained []byte, row columnPhysicalVisibleRow, values []columnDeclaredValue, projection *documentProjection, stats *DocumentMaterializationStats) ([]byte, []byte, error) {
	return reconstructColumnDocumentFromVisibleRowValuesProjectedIntoWithResolver(arena, cfg, retained, row, values, projection, stats, nil)
}

func reconstructColumnDocumentFromVisibleRowValuesProjectedIntoWithResolver(arena []byte, cfg ColumnStoreConfig, retained []byte, row columnPhysicalVisibleRow, values []columnDeclaredValue, projection *documentProjection, stats *DocumentMaterializationStats, resolver templateV1Resolver) ([]byte, []byte, error) {
	return reconstructColumnDocumentFromVisibleRowValuesProjectedIntoWithResolverBounded(arena, cfg, retained, row, values, projection, stats, resolver, 0)
}

func reconstructColumnDocumentFromVisibleRowValuesProjectedIntoWithResolverBounded(arena []byte, cfg ColumnStoreConfig, retained []byte, row columnPhysicalVisibleRow, values []columnDeclaredValue, projection *documentProjection, stats *DocumentMaterializationStats, resolver templateV1Resolver, maxBytes int64) ([]byte, []byte, error) {
	start := len(arena)
	if row.Deleted {
		return arena[:start], nil, errors.New("collections: column reconstruction latest physical row is deleted")
	}
	arena, doc, err := reconstructColumnJSONDocumentProjectedIntoWithResolverBounded(arena, cfg, retained, values, projection, stats, resolver, maxBytes)
	if err != nil {
		return arena[:start], nil, err
	}
	return arena, doc, nil
}

func mergeColumnReconstructionValues(cfg ColumnStoreConfig, rowValues, typedColumnValues []columnDeclaredValue) ([]columnDeclaredValue, error) {
	return mergeColumnReconstructionValuesInto(cfg, rowValues, typedColumnValues, nil)
}

func mergeColumnReconstructionValuesInto(cfg ColumnStoreConfig, rowValues, typedColumnValues, dst []columnDeclaredValue) ([]columnDeclaredValue, error) {
	return mergeColumnReconstructionValuesProjectedInto(cfg, rowValues, typedColumnValues, nil, dst)
}

func mergeColumnReconstructionValuesProjectedInto(cfg ColumnStoreConfig, rowValues, typedColumnValues []columnDeclaredValue, selected []bool, dst []columnDeclaredValue) ([]columnDeclaredValue, error) {
	if selected != nil && len(selected) != len(cfg.Columns) {
		return nil, fmt.Errorf("collections: column reconstruction projection columns=%d want %d", len(selected), len(cfg.Columns))
	}
	var values []columnDeclaredValue
	if cap(dst) < len(cfg.Columns) {
		values = make([]columnDeclaredValue, len(cfg.Columns))
	} else {
		values = dst[:len(cfg.Columns)]
		if selected != nil {
			clear(values)
		}
	}
	rowIdx := 0
	typedIdx := 0
	for i, col := range cfg.Columns {
		switch columnStoreColumnOwnerOrRowAsset(col) {
		case TypedStorageOwnerRowAsset:
			if selected != nil && !selected[i] {
				continue
			}
			if rowIdx >= len(rowValues) {
				return nil, fmt.Errorf("collections: column reconstruction missing typed_row_asset value for column %q", col.Name)
			}
			values[i] = rowValues[rowIdx]
			rowIdx++
		case TypedStorageOwnerColumnPart:
			if typedIdx >= len(typedColumnValues) {
				return nil, fmt.Errorf("collections: column reconstruction missing typed_column_part value for column %q", col.Name)
			}
			values[i] = typedColumnValues[typedIdx]
			typedIdx++
		default:
			return nil, fmt.Errorf("collections: column reconstruction unsupported owner %q for column %q", col.Owner, col.Name)
		}
	}
	if rowIdx != len(rowValues) {
		return nil, fmt.Errorf("collections: column reconstruction unused typed_row_asset values=%d", len(rowValues)-rowIdx)
	}
	if typedIdx != len(typedColumnValues) {
		return nil, fmt.Errorf("collections: column reconstruction unused typed_column_part values=%d", len(typedColumnValues)-typedIdx)
	}
	return values, nil
}

func decodeColumnRetainedPayloadObject(cfg ColumnStoreConfig, retained []byte, resolver templateV1Resolver) (map[string]any, error) {
	if cfg.RetainedPayload == ColumnRetainedPayloadNonColumn && columnRetainedPayloadEffectiveEncoding(&cfg) == ColumnRetainedPayloadEncodingSemanticStreamV1 {
		if _, _, ok, err := parseColumnRetainedSemanticStreamV1Locator(retained); err != nil {
			return nil, err
		} else if ok {
			return nil, errors.New("collections: unresolved semantic-stream-v1 retained payload locator")
		}
		if len(retained) == 0 {
			return make(map[string]any), nil
		}
		// Binary template-v1 payloads can legitimately end with ASCII whitespace
		// bytes (e.g. '\n' or ' ' at the end of the last string field), so never
		// call bytes.TrimSpace before checking or decoding template-v1 bytes.
		if hasTemplateV1Magic(retained, templateV1StoredMagic) || hasTemplateV1Magic(retained, templateV1InputMagic) || hasTemplateV1Magic(retained, templateV1InsertDocumentMagic) {
			obj, err := decodeTemplateV1RetainedPayloadObject(retained, resolver)
			if err != nil {
				return nil, fmt.Errorf("collections: decode template-v1 retained payload: %w", err)
			}
			return obj, nil
		}
		trimmed := bytes.TrimSpace(retained)
		if len(trimmed) == 0 {
			return make(map[string]any), nil
		}
		return decodeColumnJSONObject(trimmed)
	}
	if len(retained) == 0 {
		return make(map[string]any), nil
	}
	if cfg.RetainedPayload == ColumnRetainedPayloadNonColumn && columnRetainedPayloadEffectiveEncoding(&cfg) == ColumnRetainedPayloadEncodingTemplateV1 {
		obj, err := decodeTemplateV1RetainedPayloadObject(retained, resolver)
		if err != nil {
			return nil, fmt.Errorf("collections: decode template-v1 retained payload: %w", err)
		}
		return obj, nil
	}
	trimmed := bytes.TrimSpace(retained)
	if len(trimmed) == 0 {
		return make(map[string]any), nil
	}
	return decodeColumnJSONObject(trimmed)
}

func decodeTemplateV1RetainedPayloadObject(retained []byte, resolver templateV1Resolver) (map[string]any, error) {
	switch {
	case hasTemplateV1Magic(retained, templateV1StoredMagic):
		if resolver == nil {
			return nil, errTemplateV1MissingResolver
		}
		return templateV1StoredDocumentObject(retained, resolver)
	case hasTemplateV1Magic(retained, templateV1InputMagic), hasTemplateV1Magic(retained, templateV1InsertDocumentMagic):
		prepared, _, _, preparedResolver, err := prepareTemplateV1InsertDocuments([][]byte{retained}, resolver, false, false)
		if err != nil {
			return nil, err
		}
		if len(prepared) != 1 {
			return nil, errors.New("collections: template-v1 retained payload prepared unexpected document count")
		}
		return templateV1StoredDocumentObject(prepared[0], preparedResolver)
	default:
		return nil, errors.New("collections: retained payload is not template-v1 encoded")
	}
}

func reconstructColumnJSONDocument(cfg ColumnStoreConfig, retained []byte, values []columnDeclaredValue) ([]byte, error) {
	return reconstructColumnJSONDocumentBounded(cfg, retained, values, 0)
}

func reconstructColumnJSONDocumentBounded(cfg ColumnStoreConfig, retained []byte, values []columnDeclaredValue, maxBytes int64) ([]byte, error) {
	_, doc, err := reconstructColumnJSONDocumentProjectedIntoWithResolverBounded(nil, cfg, retained, values, nil, nil, nil, maxBytes)
	return doc, err
}

func reconstructColumnJSONDocumentProjected(cfg ColumnStoreConfig, retained []byte, values []columnDeclaredValue, projection *documentProjection, stats *DocumentMaterializationStats) ([]byte, error) {
	_, doc, err := reconstructColumnJSONDocumentProjectedInto(nil, cfg, retained, values, projection, stats)
	return doc, err
}

func reconstructColumnJSONDocumentProjectedInto(arena []byte, cfg ColumnStoreConfig, retained []byte, values []columnDeclaredValue, projection *documentProjection, stats *DocumentMaterializationStats) ([]byte, []byte, error) {
	return reconstructColumnJSONDocumentProjectedIntoWithResolver(arena, cfg, retained, values, projection, stats, nil)
}

func columnDeclaredValuesMinJSONBytes(cfg ColumnStoreConfig, values []columnDeclaredValue, maxBytes int64) error {
	if maxBytes <= 0 || len(values) != len(cfg.Columns) {
		return nil
	}
	total := int64(2) // {}
	present := 0
	for i, col := range cfg.Columns {
		v := values[i]
		if !v.Present {
			continue
		}
		if present > 0 {
			total++ // ','
		}
		present++
		// Top-level key or leaf segment exact JSON-quoted length + ':'.
		keyName := col.Path
		if dot := strings.LastIndexByte(col.Path, '.'); dot >= 0 {
			keyName = col.Path[dot+1:]
		}
		total += jsonQuotedStringLen(keyName) + 1
		if v.Null {
			total += 4 // null
		} else {
			switch v.Type {
			case ColumnStoreValueString:
				if v.StringBytes != nil {
					total += jsonQuotedStringLen(string(v.StringBytes))
				} else {
					total += jsonQuotedStringLen(v.String)
				}
			case ColumnStoreValueFloat32Vector:
				if n := len(v.Float32Vector); n > 0 {
					total += 2 + int64(n)*2 - 1
				} else {
					total += 2
				}
			case ColumnStoreValueByteVector, ColumnStoreValueBytes:
				if n := len(v.Bytes); n > 0 {
					total += 2 + int64(n)*2 - 1
				} else {
					total += 2
				}
			case ColumnStoreValueUint8Vector, ColumnStoreValueInt8Vector, ColumnStoreValueUint16Vector, ColumnStoreValueInt16Vector, ColumnStoreValueUint32Vector, ColumnStoreValueInt32Vector, ColumnStoreValueUint64Vector, ColumnStoreValueInt64Vector, ColumnStoreValueFloat16Vector, ColumnStoreValueBFloat16Vector, ColumnStoreValueFloat64Vector:
				if w, ok := columnStoreDenseNumericVectorWidth(v.Type); ok && w > 0 {
					if n := len(v.DenseNumericVector) / w; n > 0 {
						total += 2 + int64(n)*2 - 1
					} else {
						total += 2
					}
				} else {
					total += 2
				}
			case ColumnStoreValuePackedBitVector, ColumnStoreValuePackedUint2Vector, ColumnStoreValuePackedUint4Vector:
				if n := v.ElementsPerRow; n > 0 {
					total += 2 + int64(n)*2 - 1
				} else {
					total += 2
				}
			case ColumnStoreValueUint32List:
				if n := len(v.Uint32List); n > 0 {
					total += 2 + int64(n)*2 - 1
				} else {
					total += 2
				}
			case ColumnStoreValueStringList:
				total += 2 // []
				for si, s := range v.StringList {
					if si > 0 {
						total++
					}
					total += jsonQuotedStringLen(s)
					if total > maxBytes {
						return ErrIndexedRawDocBudgetExceeded
					}
				}
			case ColumnStoreValueAdjacencyList:
				if n := len(v.AdjacencyList); n > 0 {
					total += 2 + int64(n)*2 - 1
				} else {
					total += 2
				}
			case ColumnStoreValueBool:
				if v.Bool {
					total += 4
				} else {
					total += 5
				}
			default:
				total++
			}
		}
		if total > maxBytes {
			return ErrIndexedRawDocBudgetExceeded
		}
	}
	return nil
}

func columnStoreProjectionWantsAnyDeclaredColumn(cfg ColumnStoreConfig, projection *documentProjection) bool {
	if !projection.active() {
		return true
	}
	for _, col := range cfg.Columns {
		if projection.wantsPath(col.Path) {
			return true
		}
	}
	return false
}

func reconstructColumnJSONDocumentProjectedIntoWithResolver(arena []byte, cfg ColumnStoreConfig, retained []byte, values []columnDeclaredValue, projection *documentProjection, stats *DocumentMaterializationStats, resolver templateV1Resolver) ([]byte, []byte, error) {
	return reconstructColumnJSONDocumentProjectedIntoWithResolverBounded(arena, cfg, retained, values, projection, stats, resolver, 0)
}

func reconstructColumnJSONDocumentProjectedIntoWithResolverBounded(arena []byte, cfg ColumnStoreConfig, retained []byte, values []columnDeclaredValue, projection *documentProjection, stats *DocumentMaterializationStats, resolver templateV1Resolver, maxBytes int64) ([]byte, []byte, error) {
	start := len(arena)
	projectionActive := projection.active()
	if !projectionActive && maxBytes > 0 {
		if err := columnDeclaredValuesMinJSONBytes(cfg, values, maxBytes); err != nil {
			return arena[:start], nil, err
		}
		if resolver != nil && hasTemplateV1Magic(retained, templateV1StoredMagic) {
			if _, err := templateV1StoredDocumentJSONLen(retained, resolver, maxBytes); err != nil {
				return arena[:start], nil, err
			}
		}
	}
	if projectionActive &&
		cfg.RetainedPayload == ColumnRetainedPayloadNonColumn &&
		columnRetainedPayloadEffectiveEncoding(&cfg) == ColumnRetainedPayloadEncodingTemplateV1 &&
		!columnStoreProjectionWantsAnyDeclaredColumn(cfg, projection) {
		if hasTemplateV1Magic(retained, templateV1StoredMagic) {
			if stats != nil {
				stats.FieldsSkipped += uint64(len(cfg.Columns))
			}
			nextArena, err := appendTemplateV1StoredDocumentJSONProjected(arena, retained, resolver, projection, stats)
			if err != nil {
				return arena[:start], nil, err
			}
			arena = nextArena
			doc := arena[start:len(arena):len(arena)]
			if maxBytes > 0 && int64(len(doc)) > maxBytes {
				return arena[:start], nil, ErrIndexedRawDocBudgetExceeded
			}
			return arena, doc, nil
		}
	}
	obj, err := decodeColumnRetainedPayloadObject(cfg, retained, resolver)
	if err != nil {
		return arena[:start], nil, err
	}
	return reconstructColumnJSONDocumentFromObjectProjectedIntoBounded(arena, start, cfg, obj, values, projection, stats, maxBytes)
}

func reconstructColumnJSONDocumentFromObjectProjectedInto(arena []byte, start int, cfg ColumnStoreConfig, obj map[string]any, values []columnDeclaredValue, projection *documentProjection, stats *DocumentMaterializationStats) ([]byte, []byte, error) {
	return reconstructColumnJSONDocumentFromObjectProjectedIntoBounded(arena, start, cfg, obj, values, projection, stats, 0)
}

func reconstructColumnJSONDocumentFromObjectProjectedIntoBounded(arena []byte, start int, cfg ColumnStoreConfig, obj map[string]any, values []columnDeclaredValue, projection *documentProjection, stats *DocumentMaterializationStats, maxBytes int64) ([]byte, []byte, error) {
	projectionActive := projection.active()
	if obj == nil {
		obj = make(map[string]any)
	}
	if len(values) != len(cfg.Columns) {
		return arena[:start], nil, fmt.Errorf("collections: column reconstruction values=%d columns=%d", len(values), len(cfg.Columns))
	}
	declared := make([]columnReconstructedDeclaredValue, len(cfg.Columns))
	toJSONValue := columnDeclaredValueToJSON
	if maxBytes > 0 {
		toJSONValue = columnDeclaredValueToBoundedJSON
	}
	if projectionActive {
		for i, col := range cfg.Columns {
			if !projection.wantsPath(col.Path) {
				if stats != nil {
					stats.FieldsSkipped++
				}
				continue
			}
			raw, err := toJSONValue(values[i])
			if err != nil {
				return arena[:start], nil, fmt.Errorf("collections: column reconstruction column %q: %w", col.Name, err)
			}
			declared[i] = columnReconstructedDeclaredValue{
				Value:   raw,
				Present: values[i].Present,
			}
			if !values[i].Present {
				continue
			}
			recordEmbeddingVectorMaterialization(stats, col, values[i])
			if strings.Contains(col.Path, ".") {
				if err := setColumnJSONPath(obj, col.Path, raw); err != nil {
					return arena[:start], nil, fmt.Errorf("collections: column reconstruction column %q: %w", col.Name, err)
				}
			}
		}
	} else {
		for i, col := range cfg.Columns {
			raw, err := toJSONValue(values[i])
			if err != nil {
				return arena[:start], nil, fmt.Errorf("collections: column reconstruction column %q: %w", col.Name, err)
			}
			declared[i] = columnReconstructedDeclaredValue{
				Value:   raw,
				Present: values[i].Present,
			}
			recordEmbeddingVectorMaterialization(stats, col, values[i])
			if !values[i].Present {
				continue
			}
			if strings.Contains(col.Path, ".") {
				if err := setColumnJSONPath(obj, col.Path, raw); err != nil {
					return arena[:start], nil, fmt.Errorf("collections: column reconstruction column %q: %w", col.Name, err)
				}
			}
		}
	}
	var err error
	arena, err = marshalColumnReconstructedJSONObjectProjectedIntoBounded(arena, cfg, obj, declared, projection, stats, maxBytes)
	if err != nil {
		if errors.Is(err, ErrIndexedRawDocBudgetExceeded) {
			return arena[:start], nil, ErrIndexedRawDocBudgetExceeded
		}
		return arena[:start], nil, fmt.Errorf("collections: encode reconstructed column payload: %w", err)
	}
	doc := arena[start:len(arena):len(arena)]
	return arena, doc, nil
}

type columnReconstructedDeclaredValue struct {
	Value   any
	Present bool
}

func recordEmbeddingVectorMaterialization(stats *DocumentMaterializationStats, col ColumnStoreColumn, value columnDeclaredValue) {
	if stats == nil || col.Path != "embedding" || !value.Present || value.Null || value.Type != ColumnStoreValueFloat32Vector {
		return
	}
	stats.EmbeddingVectorReads++
	stats.EmbeddingVectorBytes += uint64(len(value.Float32Vector)) * 4
}

func marshalColumnReconstructedJSONObject(cfg ColumnStoreConfig, retained map[string]any, declared []columnReconstructedDeclaredValue) ([]byte, error) {
	return marshalColumnReconstructedJSONObjectProjected(cfg, retained, declared, nil, nil)
}

func marshalColumnReconstructedJSONObjectProjected(cfg ColumnStoreConfig, retained map[string]any, declared []columnReconstructedDeclaredValue, projection *documentProjection, stats *DocumentMaterializationStats) ([]byte, error) {
	out, err := marshalColumnReconstructedJSONObjectProjectedInto(nil, cfg, retained, declared, projection, stats)
	if err != nil {
		return nil, err
	}
	return out[:len(out):len(out)], nil
}

func marshalColumnReconstructedJSONObjectProjectedInto(arena []byte, cfg ColumnStoreConfig, retained map[string]any, declared []columnReconstructedDeclaredValue, projection *documentProjection, stats *DocumentMaterializationStats) ([]byte, error) {
	return marshalColumnReconstructedJSONObjectProjectedIntoBounded(arena, cfg, retained, declared, projection, stats, 0)
}

func appendBoundedJSONBytes(arena []byte, start int, maxBytes int64, reserveTail int64, p []byte) ([]byte, error) {
	if maxBytes > 0 {
		used := int64(len(arena) - start)
		rem := maxBytes - used - reserveTail
		if int64(len(p)) > rem {
			return arena, ErrIndexedRawDocBudgetExceeded
		}
	}
	return append(arena, p...), nil
}

func appendBoundedJSONByte(arena []byte, start int, maxBytes int64, reserveTail int64, b byte) ([]byte, error) {
	if maxBytes > 0 {
		used := int64(len(arena) - start)
		if 1 > maxBytes-used-reserveTail {
			return arena, ErrIndexedRawDocBudgetExceeded
		}
	}
	return append(arena, b), nil
}

func appendBoundedJSONString(arena []byte, start int, maxBytes int64, reserveTail int64, s string) ([]byte, error) {
	if maxBytes > 0 {
		used := int64(len(arena) - start)
		if jsonQuotedStringLen(s) > maxBytes-used-reserveTail {
			return arena, ErrIndexedRawDocBudgetExceeded
		}
	}
	arena = append(arena, '"')
	for i := 0; i < len(s); {
		if b := s[i]; b < utf8.RuneSelf {
			if templateV1JSONHTMLSafeSet[b] {
				arena = append(arena, b)
				i++
				continue
			}
			switch b {
			case '\\', '"':
				arena = append(arena, '\\', b)
			case '\b':
				arena = append(arena, '\\', 'b')
			case '\f':
				arena = append(arena, '\\', 'f')
			case '\n':
				arena = append(arena, '\\', 'n')
			case '\r':
				arena = append(arena, '\\', 'r')
			case '\t':
				arena = append(arena, '\\', 't')
			default:
				arena = append(arena, '\\', 'u', '0', '0', templateV1JSONHexDigits[b>>4], templateV1JSONHexDigits[b&0x0f])
			}
			i++
			continue
		}
		c, size := utf8.DecodeRuneInString(s[i:])
		if c == utf8.RuneError && size == 1 {
			arena = append(arena, `\ufffd`...)
		} else if c == '\u2028' {
			arena = append(arena, `\u2028`...)
		} else if c == '\u2029' {
			arena = append(arena, `\u2029`...)
		} else {
			arena = append(arena, s[i:i+size]...)
		}
		i += size
	}
	arena = append(arena, '"')
	return arena, nil
}

func appendBoundedJSONFloat(arena []byte, start int, maxBytes int64, reserveTail int64, f float64, bitSize int) ([]byte, error) {
	if math.IsInf(f, 0) || math.IsNaN(f) {
		return arena, fmt.Errorf("json: unsupported value: %v", f)
	}
	var scratch [64]byte
	abs := math.Abs(f)
	fmtByte := byte('f')
	if abs != 0 && (bitSize == 64 && (abs < 1e-6 || abs >= 1e21) || bitSize == 32 && (float32(abs) < 1e-6 || float32(abs) >= 1e21)) {
		fmtByte = 'e'
	}
	b := strconv.AppendFloat(scratch[:0], f, fmtByte, -1, bitSize)
	if fmtByte == 'e' {
		// Match encoding/json exponent formatting: strip leading '+'/'0' from e+07 -> e+7 / e-07 -> e-7.
		n := len(b)
		if n >= 4 && b[n-4] == 'e' && (b[n-3] == '+' || b[n-3] == '-') && b[n-2] == '0' {
			b[n-2] = b[n-1]
			b = b[:n-1]
		}
	}
	return appendBoundedJSONBytes(arena, start, maxBytes, reserveTail, b)
}

func appendBoundedJSONValue(arena []byte, start int, maxBytes int64, reserveTail int64, value any) ([]byte, error) {
	var err error
	var numBuf [64]byte
	switch v := value.(type) {
	case nil:
		return appendBoundedJSONBytes(arena, start, maxBytes, reserveTail, []byte("null"))
	case bool:
		if v {
			return appendBoundedJSONBytes(arena, start, maxBytes, reserveTail, []byte("true"))
		}
		return appendBoundedJSONBytes(arena, start, maxBytes, reserveTail, []byte("false"))
	case string:
		return appendBoundedJSONString(arena, start, maxBytes, reserveTail, v)
	case json.Number:
		s := v.String()
		if s == "" {
			s = "0"
		}
		if !json.Valid([]byte(s)) {
			return arena, fmt.Errorf("json: invalid number literal %q", s)
		}
		return appendBoundedJSONBytes(arena, start, maxBytes, reserveTail, []byte(s))
	case int:
		return appendBoundedJSONBytes(arena, start, maxBytes, reserveTail, strconv.AppendInt(numBuf[:0], int64(v), 10))
	case int8:
		return appendBoundedJSONBytes(arena, start, maxBytes, reserveTail, strconv.AppendInt(numBuf[:0], int64(v), 10))
	case int16:
		return appendBoundedJSONBytes(arena, start, maxBytes, reserveTail, strconv.AppendInt(numBuf[:0], int64(v), 10))
	case int32:
		return appendBoundedJSONBytes(arena, start, maxBytes, reserveTail, strconv.AppendInt(numBuf[:0], int64(v), 10))
	case int64:
		return appendBoundedJSONBytes(arena, start, maxBytes, reserveTail, strconv.AppendInt(numBuf[:0], v, 10))
	case uint:
		return appendBoundedJSONBytes(arena, start, maxBytes, reserveTail, strconv.AppendUint(numBuf[:0], uint64(v), 10))
	case uint8:
		return appendBoundedJSONBytes(arena, start, maxBytes, reserveTail, strconv.AppendUint(numBuf[:0], uint64(v), 10))
	case uint16:
		return appendBoundedJSONBytes(arena, start, maxBytes, reserveTail, strconv.AppendUint(numBuf[:0], uint64(v), 10))
	case uint32:
		return appendBoundedJSONBytes(arena, start, maxBytes, reserveTail, strconv.AppendUint(numBuf[:0], uint64(v), 10))
	case uint64:
		return appendBoundedJSONBytes(arena, start, maxBytes, reserveTail, strconv.AppendUint(numBuf[:0], v, 10))
	case float32:
		return appendBoundedJSONFloat(arena, start, maxBytes, reserveTail, float64(v), 32)
	case float64:
		return appendBoundedJSONFloat(arena, start, maxBytes, reserveTail, v, 64)
	case map[string]any:
		if v == nil {
			return appendBoundedJSONBytes(arena, start, maxBytes, reserveTail, []byte("null"))
		}
		if arena, err = appendBoundedJSONByte(arena, start, maxBytes, reserveTail+1, '{'); err != nil {
			return arena, err
		}
		if maxBytes > 0 && len(v) > 0 {
			// Preflight minimum serialized size before allocating/sorting keys:
			// closing '}' + (n-1) commas + at least 4 bytes ("":x) + len(k) per entry.
			rem := maxBytes - int64(len(arena)-start) - reserveTail
			minNeed := int64(1)
			if len(v) > 1 {
				minNeed += int64(len(v) - 1)
			}
			for k := range v {
				minNeed += int64(len(k)) + 4
				if minNeed > rem {
					return arena, ErrIndexedRawDocBudgetExceeded
				}
			}
		}
		var stackKeys [16]string
		var keys []string
		if len(v) <= len(stackKeys) {
			keys = stackKeys[:0]
		} else {
			keys = make([]string, 0, len(v))
		}
		for k := range v {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for i, k := range keys {
			if i > 0 {
				if arena, err = appendBoundedJSONByte(arena, start, maxBytes, reserveTail+1, ','); err != nil {
					return arena, err
				}
			}
			if arena, err = appendBoundedJSONString(arena, start, maxBytes, reserveTail+2, k); err != nil {
				return arena, err
			}
			if arena, err = appendBoundedJSONByte(arena, start, maxBytes, reserveTail+1, ':'); err != nil {
				return arena, err
			}
			if arena, err = appendBoundedJSONValue(arena, start, maxBytes, reserveTail+1, v[k]); err != nil {
				return arena, err
			}
		}
		return appendBoundedJSONByte(arena, start, maxBytes, reserveTail, '}')
	case []any:
		if v == nil {
			return appendBoundedJSONBytes(arena, start, maxBytes, reserveTail, []byte("null"))
		}
		if arena, err = appendBoundedJSONByte(arena, start, maxBytes, reserveTail+1, '['); err != nil {
			return arena, err
		}
		for i, el := range v {
			if i > 0 {
				if arena, err = appendBoundedJSONByte(arena, start, maxBytes, reserveTail+1, ','); err != nil {
					return arena, err
				}
			}
			if arena, err = appendBoundedJSONValue(arena, start, maxBytes, reserveTail+1, el); err != nil {
				return arena, err
			}
		}
		return appendBoundedJSONByte(arena, start, maxBytes, reserveTail, ']')
	case []int:
		if v == nil {
			return appendBoundedJSONBytes(arena, start, maxBytes, reserveTail, []byte("null"))
		}
		if arena, err = appendBoundedJSONByte(arena, start, maxBytes, reserveTail+1, '['); err != nil {
			return arena, err
		}
		for i, el := range v {
			if i > 0 {
				if arena, err = appendBoundedJSONByte(arena, start, maxBytes, reserveTail+1, ','); err != nil {
					return arena, err
				}
			}
			if arena, err = appendBoundedJSONBytes(arena, start, maxBytes, reserveTail+1, strconv.AppendInt(numBuf[:0], int64(el), 10)); err != nil {
				return arena, err
			}
		}
		return appendBoundedJSONByte(arena, start, maxBytes, reserveTail, ']')
	case []int8:
		if v == nil {
			return appendBoundedJSONBytes(arena, start, maxBytes, reserveTail, []byte("null"))
		}
		if arena, err = appendBoundedJSONByte(arena, start, maxBytes, reserveTail+1, '['); err != nil {
			return arena, err
		}
		for i, el := range v {
			if i > 0 {
				if arena, err = appendBoundedJSONByte(arena, start, maxBytes, reserveTail+1, ','); err != nil {
					return arena, err
				}
			}
			if arena, err = appendBoundedJSONBytes(arena, start, maxBytes, reserveTail+1, strconv.AppendInt(numBuf[:0], int64(el), 10)); err != nil {
				return arena, err
			}
		}
		return appendBoundedJSONByte(arena, start, maxBytes, reserveTail, ']')
	case []int16:
		if v == nil {
			return appendBoundedJSONBytes(arena, start, maxBytes, reserveTail, []byte("null"))
		}
		if arena, err = appendBoundedJSONByte(arena, start, maxBytes, reserveTail+1, '['); err != nil {
			return arena, err
		}
		for i, el := range v {
			if i > 0 {
				if arena, err = appendBoundedJSONByte(arena, start, maxBytes, reserveTail+1, ','); err != nil {
					return arena, err
				}
			}
			if arena, err = appendBoundedJSONBytes(arena, start, maxBytes, reserveTail+1, strconv.AppendInt(numBuf[:0], int64(el), 10)); err != nil {
				return arena, err
			}
		}
		return appendBoundedJSONByte(arena, start, maxBytes, reserveTail, ']')
	case []int32:
		if v == nil {
			return appendBoundedJSONBytes(arena, start, maxBytes, reserveTail, []byte("null"))
		}
		if arena, err = appendBoundedJSONByte(arena, start, maxBytes, reserveTail+1, '['); err != nil {
			return arena, err
		}
		for i, el := range v {
			if i > 0 {
				if arena, err = appendBoundedJSONByte(arena, start, maxBytes, reserveTail+1, ','); err != nil {
					return arena, err
				}
			}
			if arena, err = appendBoundedJSONBytes(arena, start, maxBytes, reserveTail+1, strconv.AppendInt(numBuf[:0], int64(el), 10)); err != nil {
				return arena, err
			}
		}
		return appendBoundedJSONByte(arena, start, maxBytes, reserveTail, ']')
	case []int64:
		if v == nil {
			return appendBoundedJSONBytes(arena, start, maxBytes, reserveTail, []byte("null"))
		}
		if arena, err = appendBoundedJSONByte(arena, start, maxBytes, reserveTail+1, '['); err != nil {
			return arena, err
		}
		for i, el := range v {
			if i > 0 {
				if arena, err = appendBoundedJSONByte(arena, start, maxBytes, reserveTail+1, ','); err != nil {
					return arena, err
				}
			}
			if arena, err = appendBoundedJSONBytes(arena, start, maxBytes, reserveTail+1, strconv.AppendInt(numBuf[:0], el, 10)); err != nil {
				return arena, err
			}
		}
		return appendBoundedJSONByte(arena, start, maxBytes, reserveTail, ']')
	case []uint16:
		if v == nil {
			return appendBoundedJSONBytes(arena, start, maxBytes, reserveTail, []byte("null"))
		}
		if arena, err = appendBoundedJSONByte(arena, start, maxBytes, reserveTail+1, '['); err != nil {
			return arena, err
		}
		for i, el := range v {
			if i > 0 {
				if arena, err = appendBoundedJSONByte(arena, start, maxBytes, reserveTail+1, ','); err != nil {
					return arena, err
				}
			}
			if arena, err = appendBoundedJSONBytes(arena, start, maxBytes, reserveTail+1, strconv.AppendUint(numBuf[:0], uint64(el), 10)); err != nil {
				return arena, err
			}
		}
		return appendBoundedJSONByte(arena, start, maxBytes, reserveTail, ']')
	case []uint32:
		if v == nil {
			return appendBoundedJSONBytes(arena, start, maxBytes, reserveTail, []byte("null"))
		}
		if arena, err = appendBoundedJSONByte(arena, start, maxBytes, reserveTail+1, '['); err != nil {
			return arena, err
		}
		for i, el := range v {
			if i > 0 {
				if arena, err = appendBoundedJSONByte(arena, start, maxBytes, reserveTail+1, ','); err != nil {
					return arena, err
				}
			}
			if arena, err = appendBoundedJSONBytes(arena, start, maxBytes, reserveTail+1, strconv.AppendUint(numBuf[:0], uint64(el), 10)); err != nil {
				return arena, err
			}
		}
		return appendBoundedJSONByte(arena, start, maxBytes, reserveTail, ']')
	case []uint64:
		if v == nil {
			return appendBoundedJSONBytes(arena, start, maxBytes, reserveTail, []byte("null"))
		}
		if arena, err = appendBoundedJSONByte(arena, start, maxBytes, reserveTail+1, '['); err != nil {
			return arena, err
		}
		for i, el := range v {
			if i > 0 {
				if arena, err = appendBoundedJSONByte(arena, start, maxBytes, reserveTail+1, ','); err != nil {
					return arena, err
				}
			}
			if arena, err = appendBoundedJSONBytes(arena, start, maxBytes, reserveTail+1, strconv.AppendUint(numBuf[:0], el, 10)); err != nil {
				return arena, err
			}
		}
		return appendBoundedJSONByte(arena, start, maxBytes, reserveTail, ']')
	case []float32:
		if v == nil {
			return appendBoundedJSONBytes(arena, start, maxBytes, reserveTail, []byte("null"))
		}
		if arena, err = appendBoundedJSONByte(arena, start, maxBytes, reserveTail+1, '['); err != nil {
			return arena, err
		}
		for i, el := range v {
			if i > 0 {
				if arena, err = appendBoundedJSONByte(arena, start, maxBytes, reserveTail+1, ','); err != nil {
					return arena, err
				}
			}
			if arena, err = appendBoundedJSONFloat(arena, start, maxBytes, reserveTail+1, float64(el), 32); err != nil {
				return arena, err
			}
		}
		return appendBoundedJSONByte(arena, start, maxBytes, reserveTail, ']')
	case []float64:
		if v == nil {
			return appendBoundedJSONBytes(arena, start, maxBytes, reserveTail, []byte("null"))
		}
		if arena, err = appendBoundedJSONByte(arena, start, maxBytes, reserveTail+1, '['); err != nil {
			return arena, err
		}
		for i, el := range v {
			if i > 0 {
				if arena, err = appendBoundedJSONByte(arena, start, maxBytes, reserveTail+1, ','); err != nil {
					return arena, err
				}
			}
			if arena, err = appendBoundedJSONFloat(arena, start, maxBytes, reserveTail+1, el, 64); err != nil {
				return arena, err
			}
		}
		return appendBoundedJSONByte(arena, start, maxBytes, reserveTail, ']')
	case []string:
		if v == nil {
			return appendBoundedJSONBytes(arena, start, maxBytes, reserveTail, []byte("null"))
		}
		if arena, err = appendBoundedJSONByte(arena, start, maxBytes, reserveTail+1, '['); err != nil {
			return arena, err
		}
		for i, el := range v {
			if i > 0 {
				if arena, err = appendBoundedJSONByte(arena, start, maxBytes, reserveTail+1, ','); err != nil {
					return arena, err
				}
			}
			if arena, err = appendBoundedJSONString(arena, start, maxBytes, reserveTail+1, el); err != nil {
				return arena, err
			}
		}
		return appendBoundedJSONByte(arena, start, maxBytes, reserveTail, ']')
	case columnPackedUintVectorJSONValue:
		if arena, err = appendBoundedJSONByte(arena, start, maxBytes, reserveTail+1, '['); err != nil {
			return arena, err
		}
		mask := byte((1 << uint(v.bitsPerElement)) - 1)
		for element := 0; element < v.elementsPerRow; element++ {
			if element > 0 {
				if arena, err = appendBoundedJSONByte(arena, start, maxBytes, reserveTail+1, ','); err != nil {
					return arena, err
				}
			}
			bitOffset := element * v.bitsPerElement
			el := int((v.bytes[bitOffset/8] >> uint(bitOffset%8)) & mask)
			if arena, err = appendBoundedJSONBytes(arena, start, maxBytes, reserveTail+1, strconv.AppendInt(numBuf[:0], int64(el), 10)); err != nil {
				return arena, err
			}
		}
		return appendBoundedJSONByte(arena, start, maxBytes, reserveTail, ']')
	case columnByteArrayJSONValue:
		if arena, err = appendBoundedJSONByte(arena, start, maxBytes, reserveTail+1, '['); err != nil {
			return arena, err
		}
		for i, b := range v {
			if i > 0 {
				if arena, err = appendBoundedJSONByte(arena, start, maxBytes, reserveTail+1, ','); err != nil {
					return arena, err
				}
			}
			if arena, err = appendBoundedJSONBytes(arena, start, maxBytes, reserveTail+1, strconv.AppendUint(numBuf[:0], uint64(b), 10)); err != nil {
				return arena, err
			}
		}
		return appendBoundedJSONByte(arena, start, maxBytes, reserveTail, ']')
	case columnDenseNumericVectorJSONValue:
		if arena, err = appendBoundedJSONByte(arena, start, maxBytes, reserveTail+1, '['); err != nil {
			return arena, err
		}
		elements := len(v.bytes) / v.width
		for i := 0; i < elements; i++ {
			if i > 0 {
				if arena, err = appendBoundedJSONByte(arena, start, maxBytes, reserveTail+1, ','); err != nil {
					return arena, err
				}
			}
			off := i * v.width
			switch v.valueType {
			case ColumnStoreValueUint8Vector:
				arena, err = appendBoundedJSONBytes(arena, start, maxBytes, reserveTail+1, strconv.AppendUint(numBuf[:0], uint64(v.bytes[off]), 10))
			case ColumnStoreValueInt8Vector:
				arena, err = appendBoundedJSONBytes(arena, start, maxBytes, reserveTail+1, strconv.AppendInt(numBuf[:0], int64(int8(v.bytes[off])), 10))
			case ColumnStoreValueUint16Vector, ColumnStoreValueFloat16Vector, ColumnStoreValueBFloat16Vector:
				arena, err = appendBoundedJSONBytes(arena, start, maxBytes, reserveTail+1, strconv.AppendUint(numBuf[:0], uint64(binary.LittleEndian.Uint16(v.bytes[off:])), 10))
			case ColumnStoreValueInt16Vector:
				arena, err = appendBoundedJSONBytes(arena, start, maxBytes, reserveTail+1, strconv.AppendInt(numBuf[:0], int64(int16(binary.LittleEndian.Uint16(v.bytes[off:]))), 10))
			case ColumnStoreValueUint32Vector:
				arena, err = appendBoundedJSONBytes(arena, start, maxBytes, reserveTail+1, strconv.AppendUint(numBuf[:0], uint64(binary.LittleEndian.Uint32(v.bytes[off:])), 10))
			case ColumnStoreValueInt32Vector:
				arena, err = appendBoundedJSONBytes(arena, start, maxBytes, reserveTail+1, strconv.AppendInt(numBuf[:0], int64(int32(binary.LittleEndian.Uint32(v.bytes[off:]))), 10))
			case ColumnStoreValueUint64Vector:
				arena, err = appendBoundedJSONBytes(arena, start, maxBytes, reserveTail+1, strconv.AppendUint(numBuf[:0], binary.LittleEndian.Uint64(v.bytes[off:]), 10))
			case ColumnStoreValueInt64Vector:
				arena, err = appendBoundedJSONBytes(arena, start, maxBytes, reserveTail+1, strconv.AppendInt(numBuf[:0], int64(binary.LittleEndian.Uint64(v.bytes[off:])), 10))
			case ColumnStoreValueFloat64Vector:
				arena, err = appendBoundedJSONFloat(arena, start, maxBytes, reserveTail+1, math.Float64frombits(binary.LittleEndian.Uint64(v.bytes[off:])), 64)
			default:
				return arena, fmt.Errorf("unsupported dense numeric vector value type %q", v.valueType)
			}
			if err != nil {
				return arena, err
			}
		}
		return appendBoundedJSONByte(arena, start, maxBytes, reserveTail, ']')
	case json.RawMessage:
		return appendBoundedCompactJSON(arena, start, maxBytes, reserveTail, v)
	case []byte:
		if v == nil {
			return appendBoundedJSONBytes(arena, start, maxBytes, reserveTail, []byte("null"))
		}
		encLen := int64(base64.StdEncoding.EncodedLen(len(v)))
		totalLen := encLen + 2
		if maxBytes > 0 {
			used := int64(len(arena) - start)
			if totalLen > maxBytes-used-reserveTail {
				return arena, ErrIndexedRawDocBudgetExceeded
			}
		}
		pos := len(arena)
		if cap(arena)-pos < int(totalLen) {
			grow := make([]byte, pos+int(totalLen))
			copy(grow, arena)
			arena = grow
		} else {
			arena = arena[:pos+int(totalLen)]
		}
		arena[pos] = '"'
		base64.StdEncoding.Encode(arena[pos+1:pos+1+int(encLen)], v)
		arena[pos+1+int(encLen)] = '"'
		return arena, nil
	default:
		valueBytes, mErr := json.Marshal(value)
		if mErr != nil {
			return arena, mErr
		}
		return appendBoundedJSONBytes(arena, start, maxBytes, reserveTail, valueBytes)
	}
}

// appendBoundedCompactJSON validates and compacts raw JSON directly into arena
// (matching encoding/json's HTML-safe escaping for <, >, &, U+2028, U+2029)
// while enforcing maxBytes before exceeding the caller's budget.
func appendBoundedCompactJSON(arena []byte, start int, maxBytes int64, reserveTail int64, raw []byte) ([]byte, error) {
	if len(raw) == 0 {
		return appendBoundedJSONBytes(arena, start, maxBytes, reserveTail, []byte("null"))
	}
	if !json.Valid(raw) {
		return arena, errors.New("json: invalid RawMessage")
	}
	var err error
	inString := false
	escaped := false
	for i := 0; i < len(raw); {
		b := raw[i]
		if !inString {
			switch b {
			case ' ', '\t', '\r', '\n':
				i++
				continue
			case '"':
				inString = true
			}
			if arena, err = appendBoundedJSONByte(arena, start, maxBytes, reserveTail, b); err != nil {
				return arena, err
			}
			i++
			continue
		}
		if escaped {
			escaped = false
			if arena, err = appendBoundedJSONByte(arena, start, maxBytes, reserveTail, b); err != nil {
				return arena, err
			}
			i++
			continue
		}
		switch b {
		case '\\':
			escaped = true
			if arena, err = appendBoundedJSONByte(arena, start, maxBytes, reserveTail, b); err != nil {
				return arena, err
			}
			i++
		case '"':
			inString = false
			if arena, err = appendBoundedJSONByte(arena, start, maxBytes, reserveTail, b); err != nil {
				return arena, err
			}
			i++
		case '<':
			if arena, err = appendBoundedJSONBytes(arena, start, maxBytes, reserveTail, []byte(`\u003c`)); err != nil {
				return arena, err
			}
			i++
		case '>':
			if arena, err = appendBoundedJSONBytes(arena, start, maxBytes, reserveTail, []byte(`\u003e`)); err != nil {
				return arena, err
			}
			i++
		case '&':
			if arena, err = appendBoundedJSONBytes(arena, start, maxBytes, reserveTail, []byte(`\u0026`)); err != nil {
				return arena, err
			}
			i++
		default:
			if b == 0xe2 && i+2 < len(raw) && raw[i+1] == 0x80 && (raw[i+2] == 0xa8 || raw[i+2] == 0xa9) {
				if raw[i+2] == 0xa8 {
					arena, err = appendBoundedJSONBytes(arena, start, maxBytes, reserveTail, []byte(`\u2028`))
				} else {
					arena, err = appendBoundedJSONBytes(arena, start, maxBytes, reserveTail, []byte(`\u2029`))
				}
				if err != nil {
					return arena, err
				}
				i += 3
				continue
			}
			if arena, err = appendBoundedJSONByte(arena, start, maxBytes, reserveTail, b); err != nil {
				return arena, err
			}
			i++
		}
	}
	return arena, nil
}

func marshalColumnReconstructedJSONObjectProjectedIntoBounded(arena []byte, cfg ColumnStoreConfig, retained map[string]any, declared []columnReconstructedDeclaredValue, projection *documentProjection, stats *DocumentMaterializationStats, maxBytes int64) ([]byte, error) {
	start := len(arena)
	if maxBytes > 0 && maxBytes < 2 {
		return arena[:start], ErrIndexedRawDocBudgetExceeded
	}
	projectionActive := projection.active()
	arena = append(arena, '{')
	written := make(map[string]struct{}, len(cfg.Columns))
	first := true
	reconstructed := uint64(0)
	writeField := func(key string, value any) error {
		var err error
		if maxBytes > 0 {
			if !first {
				if arena, err = appendBoundedJSONByte(arena, start, maxBytes, 1, ','); err != nil {
					return err
				}
			}
			first = false
			if arena, err = appendBoundedJSONString(arena, start, maxBytes, 2, key); err != nil {
				return err
			}
			if arena, err = appendBoundedJSONByte(arena, start, maxBytes, 1, ':'); err != nil {
				return err
			}
			if arena, err = appendBoundedJSONValue(arena, start, maxBytes, 1, value); err != nil {
				return err
			}
			reconstructed++
			return nil
		}
		valueBytes, err := json.Marshal(value)
		if err != nil {
			return err
		}
		if !first {
			arena = append(arena, ',')
		}
		first = false
		if arena, err = appendBoundedJSONString(arena, 0, 0, 0, key); err != nil {
			return err
		}
		arena = append(arena, ':')
		arena = append(arena, valueBytes...)
		reconstructed++
		return nil
	}
	if projectionActive {
		for i, col := range cfg.Columns {
			if strings.Contains(col.Path, ".") {
				continue
			}
			if !projection.wantsPath(col.Path) {
				written[col.Path] = struct{}{}
				continue
			}
			if !declared[i].Present {
				continue
			}
			before := len(arena)
			if err := writeField(col.Path, declared[i].Value); err != nil {
				return arena, err
			}
			if stats != nil && col.Path == "embedding" {
				stats.EmbeddingOutputBytes += uint64(len(arena) - before)
			}
			written[col.Path] = struct{}{}
		}
	} else {
		for i, col := range cfg.Columns {
			if strings.Contains(col.Path, ".") {
				continue
			}
			if !declared[i].Present {
				continue
			}
			before := len(arena)
			if err := writeField(col.Path, declared[i].Value); err != nil {
				return arena, err
			}
			if stats != nil && col.Path == "embedding" {
				stats.EmbeddingOutputBytes += uint64(len(arena) - before)
			}
			written[col.Path] = struct{}{}
		}
	}
	var keyStack [16]string
	var keys []string
	if maxBytes > 0 {
		selectedCount := 0
		remBudget := maxBytes - int64(len(arena)-start) - 1 // reserve closing '}'
		minNeeded := int64(0)
		firstRetained := first
		for key := range retained {
			if _, ok := written[key]; ok {
				continue
			}
			if projectionActive && !projection.wantsPath(key) {
				continue
			}
			selectedCount++
			if !firstRetained {
				minNeeded++ // ','
			}
			firstRetained = false
			// Exact JSON-quoted key + ':' + at least 1 byte for value.
			minNeeded += jsonQuotedStringLen(key) + 2
			if minNeeded > remBudget {
				return arena, ErrIndexedRawDocBudgetExceeded
			}
		}
		if selectedCount <= len(keyStack) {
			keys = keyStack[:0]
		} else {
			keys = make([]string, 0, selectedCount)
		}
	} else {
		keys = make([]string, 0, len(retained))
	}
	for key := range retained {
		if _, ok := written[key]; ok {
			continue
		}
		if projectionActive && !projection.wantsPath(key) {
			if stats != nil {
				stats.FieldsSkipped++
			}
			continue
		}
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		if err := writeField(key, retained[key]); err != nil {
			return arena, err
		}
	}
	arena = append(arena, '}')
	if stats != nil {
		stats.FieldsReconstructed += reconstructed
	}
	return arena, nil
}

func projectJSONDocument(raw []byte, projection *documentProjection, stats *DocumentMaterializationStats) ([]byte, error) {
	if !json.Valid(raw) {
		return nil, errors.New("collections: invalid JSON document for column retained payload")
	}
	obj := make(map[string]json.RawMessage)
	if err := jsonparser.ObjectEach(raw, func(key, value []byte, valueType jsonparser.ValueType, valueEndOffset int) error {
		value, err := columnRetainedSemanticStreamV1JSONParserRawValue(raw, value, valueType, valueEndOffset)
		if err != nil {
			return err
		}
		keyString := string(key)
		if !utf8.ValidString(keyString) {
			keyString = string([]rune(keyString))
		}
		obj[keyString] = value
		return nil
	}); err != nil {
		obj = make(map[string]json.RawMessage)
		if err := json.Unmarshal(raw, &obj); err != nil || obj == nil {
			return nil, errors.New("collections: column retained payload root must be a JSON object")
		}
	}
	keys := make([]string, 0, len(obj))
	outCap := 2
	for key := range obj {
		if !projection.wantsPath(key) {
			delete(obj, key)
			if stats != nil {
				stats.FieldsSkipped++
			}
			continue
		}
		if len(keys) > 0 {
			outCap++
		}
		outCap += len(key) + len(obj[key]) + 3
		keys = append(keys, key)
	}
	sort.Strings(keys)
	out := make([]byte, 0, outCap)
	out = append(out, '{')
	for i, key := range keys {
		if i != 0 {
			out = append(out, ',')
		}
		var err error
		if out, err = appendBoundedJSONString(out, 0, 0, 0, key); err != nil {
			return nil, err
		}
		out = append(out, ':')
		value := obj[key]
		if !utf8.Valid(value) || bytes.Contains(value, []byte(`\u`)) {
			var decoded any
			decoder := json.NewDecoder(bytes.NewReader(value))
			decoder.UseNumber()
			if err := decoder.Decode(&decoded); err != nil {
				return nil, err
			}
			value, err = json.Marshal(decoded)
			if err != nil {
				return nil, err
			}
		} else {
			value, err = json.Marshal(value)
			if err != nil {
				return nil, err
			}
		}
		out = append(out, value...)
	}
	out = append(out, '}')
	if cap(out) > len(out)+64 {
		out = bytes.Clone(out)
	}
	if stats != nil {
		stats.FieldsReconstructed += uint64(len(keys))
	}
	return out, nil
}

func marshalProjectedJSONObject(obj map[string]any, projection *documentProjection, stats *DocumentMaterializationStats) ([]byte, error) {
	keys := make([]string, 0, len(obj))
	capHint := 2
	for key := range obj {
		if !projection.wantsPath(key) {
			if stats != nil {
				stats.FieldsSkipped++
			}
			continue
		}
		if len(keys) > 0 {
			capHint++
		}
		capHint += len(key) + 4
		keys = append(keys, key)
	}
	sort.Strings(keys)
	out := make([]byte, 0, capHint)
	out = append(out, '{')
	for i, key := range keys {
		if i != 0 {
			out = append(out, ',')
		}
		valueBytes, err := json.Marshal(obj[key])
		if err != nil {
			return nil, err
		}
		if out, err = appendBoundedJSONString(out, 0, 0, 0, key); err != nil {
			return nil, err
		}
		out = append(out, ':')
		out = append(out, valueBytes...)
	}
	out = append(out, '}')
	if stats != nil {
		stats.FieldsReconstructed += uint64(len(keys))
	}
	return out, nil
}

func decodeColumnJSONObject(raw []byte) (map[string]any, error) {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var root any
	if err := decoder.Decode(&root); err != nil {
		return nil, fmt.Errorf("collections: invalid JSON document for column retained payload: %w", err)
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		if err == nil {
			err = errors.New("trailing JSON value")
		}
		return nil, fmt.Errorf("collections: invalid JSON document for column retained payload: %w", err)
	}
	obj, ok := root.(map[string]any)
	if !ok {
		return nil, errors.New("collections: column retained payload root must be a JSON object")
	}
	return obj, nil
}

func deleteColumnJSONPath(obj map[string]any, path string) {
	if obj == nil || path == "" {
		return
	}
	parts := strings.Split(path, ".")
	current := obj
	for _, part := range parts[:len(parts)-1] {
		next, ok := current[part].(map[string]any)
		if !ok {
			return
		}
		current = next
	}
	delete(current, parts[len(parts)-1])
}

func setColumnJSONPath(obj map[string]any, path string, value any) error {
	if obj == nil || path == "" {
		return nil
	}
	parts := strings.Split(path, ".")
	current := obj
	for _, part := range parts[:len(parts)-1] {
		existing, ok := current[part]
		if !ok {
			next := make(map[string]any)
			current[part] = next
			current = next
			continue
		}
		next, ok := existing.(map[string]any)
		if !ok {
			return fmt.Errorf("path %q has non-object ancestor %q", path, part)
		}
		current = next
	}
	current[parts[len(parts)-1]] = value
	return nil
}

func columnDeclaredValueToJSON(value columnDeclaredValue) (any, error) {
	if value.Null {
		return nil, nil
	}
	switch value.Type {
	case ColumnStoreValueBool:
		return value.Bool, nil
	case ColumnStoreValueInt64:
		return value.Int64, nil
	case ColumnStoreValueFloat32:
		return value.Float32, nil
	case ColumnStoreValueDouble:
		return value.Double, nil
	case ColumnStoreValueString:
		if value.StringBytes != nil {
			return string(value.StringBytes), nil
		}
		return value.String, nil
	case ColumnStoreValueInt8:
		return value.Int8, nil
	case ColumnStoreValueUint8:
		return value.Uint8, nil
	case ColumnStoreValueInt16:
		return value.Int16, nil
	case ColumnStoreValueUint16:
		return value.Uint16, nil
	case ColumnStoreValueInt32:
		return value.Int32, nil
	case ColumnStoreValueUint32:
		return value.Uint32, nil
	case ColumnStoreValueUint64:
		return value.Uint64, nil
	case ColumnStoreValueFloat16:
		return value.Float16, nil
	case ColumnStoreValueBFloat16:
		return value.BFloat16, nil
	case ColumnStoreValueFloat32Vector:
		return value.Float32Vector, nil
	case ColumnStoreValueUint8Vector, ColumnStoreValueInt8Vector, ColumnStoreValueUint16Vector, ColumnStoreValueInt16Vector, ColumnStoreValueUint32Vector, ColumnStoreValueInt32Vector, ColumnStoreValueUint64Vector, ColumnStoreValueInt64Vector, ColumnStoreValueFloat16Vector, ColumnStoreValueBFloat16Vector, ColumnStoreValueFloat64Vector:
		return columnDeclaredDenseNumericVectorToJSONArray(value)
	case ColumnStoreValueByteVector:
		return columnDeclaredBytesToJSONArray(value.Bytes), nil
	case ColumnStoreValuePackedBitVector, ColumnStoreValuePackedUint2Vector, ColumnStoreValuePackedUint4Vector:
		return columnDeclaredPackedUintVectorToJSONArray(value)
	case ColumnStoreValueUint32List:
		return value.Uint32List, nil
	case ColumnStoreValueStringList:
		if value.StringList == nil {
			return []string{}, nil
		}
		return value.StringList, nil
	case ColumnStoreValueBytes:
		return columnDeclaredBytesToJSONArray(value.Bytes), nil
	case ColumnStoreValueAdjacencyList:
		return value.AdjacencyList, nil
	default:
		return nil, fmt.Errorf("unsupported declared value type %q", value.Type)
	}
}

// columnPackedUintVectorJSONValue streams packed unsigned-integer vectors
// directly into the bounded JSON writer without allocating an intermediate
// []int slice.
type columnPackedUintVectorJSONValue struct {
	bitsPerElement int
	elementsPerRow int
	bytes          []byte
}

func (v columnPackedUintVectorJSONValue) MarshalJSON() ([]byte, error) {
	return appendBoundedJSONValue(nil, 0, 0, 0, v)
}

// columnByteArrayJSONValue streams byte slices as JSON numeric arrays without
// allocating an intermediate []int slice.
type columnByteArrayJSONValue []byte

func (v columnByteArrayJSONValue) MarshalJSON() ([]byte, error) {
	return appendBoundedJSONValue(nil, 0, 0, 0, v)
}

// columnDenseNumericVectorJSONValue streams dense little-endian numeric vectors
// directly into the bounded JSON writer without allocating an intermediate
// typed Go slice.
type columnDenseNumericVectorJSONValue struct {
	valueType ColumnStoreValueType
	width     int
	bytes     []byte
}

func (v columnDenseNumericVectorJSONValue) MarshalJSON() ([]byte, error) {
	return appendBoundedJSONValue(nil, 0, 0, 0, v)
}

func columnDeclaredValueToBoundedJSON(value columnDeclaredValue) (any, error) {
	if value.Null {
		return nil, nil
	}
	switch value.Type {
	case ColumnStoreValuePackedBitVector, ColumnStoreValuePackedUint2Vector, ColumnStoreValuePackedUint4Vector:
		return columnDeclaredPackedUintVectorToBoundedJSON(value)
	case ColumnStoreValueByteVector, ColumnStoreValueBytes:
		return columnByteArrayJSONValue(value.Bytes), nil
	case ColumnStoreValueUint8Vector, ColumnStoreValueInt8Vector, ColumnStoreValueUint16Vector, ColumnStoreValueInt16Vector, ColumnStoreValueUint32Vector, ColumnStoreValueInt32Vector, ColumnStoreValueUint64Vector, ColumnStoreValueInt64Vector, ColumnStoreValueFloat16Vector, ColumnStoreValueBFloat16Vector, ColumnStoreValueFloat64Vector:
		return columnDeclaredDenseNumericVectorToBoundedJSON(value)
	default:
		return columnDeclaredValueToJSON(value)
	}
}

func columnDeclaredPackedUintVectorToBoundedJSON(value columnDeclaredValue) (columnPackedUintVectorJSONValue, error) {
	bitsPerElement, ok := columnStorePackedUintVectorBits(value.Type)
	if !ok {
		return columnPackedUintVectorJSONValue{}, fmt.Errorf("unsupported packed declared value type %q", value.Type)
	}
	if value.BitsPerElement != 0 && value.BitsPerElement != bitsPerElement {
		return columnPackedUintVectorJSONValue{}, fmt.Errorf("%s bits_per_element=%d want %d", value.Type, value.BitsPerElement, bitsPerElement)
	}
	if value.ElementsPerRow <= 0 {
		return columnPackedUintVectorJSONValue{}, fmt.Errorf("%s missing positive elements_per_row", value.Type)
	}
	rowBytes, err := columnDeclaredPackedUintVectorBytesPerRow(value.Type, value.ElementsPerRow)
	if err != nil {
		return columnPackedUintVectorJSONValue{}, err
	}
	if len(value.Bytes) != rowBytes {
		return columnPackedUintVectorJSONValue{}, fmt.Errorf("%s bytes=%d want row_bytes=%d", value.Type, len(value.Bytes), rowBytes)
	}
	for bitOffset := value.ElementsPerRow * bitsPerElement; bitOffset < rowBytes*8; bitOffset++ {
		if (value.Bytes[bitOffset/8]>>uint(bitOffset%8))&1 != 0 {
			return columnPackedUintVectorJSONValue{}, fmt.Errorf("%s non-zero padding bit at bit offset %d", value.Type, bitOffset)
		}
	}
	return columnPackedUintVectorJSONValue{
		bitsPerElement: bitsPerElement,
		elementsPerRow: value.ElementsPerRow,
		bytes:          value.Bytes,
	}, nil
}

func columnDeclaredDenseNumericVectorToBoundedJSON(value columnDeclaredValue) (columnDenseNumericVectorJSONValue, error) {
	width, ok := columnStoreDenseNumericVectorWidth(value.Type)
	if !ok {
		return columnDenseNumericVectorJSONValue{}, fmt.Errorf("unsupported dense numeric vector value type %q", value.Type)
	}
	if width <= 0 || len(value.DenseNumericVector)%width != 0 {
		return columnDenseNumericVectorJSONValue{}, fmt.Errorf("%s bytes=%d not divisible by width=%d", value.Type, len(value.DenseNumericVector), width)
	}
	return columnDenseNumericVectorJSONValue{
		valueType: value.Type,
		width:     width,
		bytes:     value.DenseNumericVector,
	}, nil
}

func columnDeclaredPackedUintVectorToJSONArray(value columnDeclaredValue) (any, error) {
	bitsPerElement, ok := columnStorePackedUintVectorBits(value.Type)
	if !ok {
		return nil, fmt.Errorf("unsupported packed declared value type %q", value.Type)
	}
	if value.BitsPerElement != 0 && value.BitsPerElement != bitsPerElement {
		return nil, fmt.Errorf("%s bits_per_element=%d want %d", value.Type, value.BitsPerElement, bitsPerElement)
	}
	if value.ElementsPerRow <= 0 {
		return nil, fmt.Errorf("%s missing positive elements_per_row", value.Type)
	}
	rowBytes, err := columnDeclaredPackedUintVectorBytesPerRow(value.Type, value.ElementsPerRow)
	if err != nil {
		return nil, err
	}
	if len(value.Bytes) != rowBytes {
		return nil, fmt.Errorf("%s bytes=%d want row_bytes=%d", value.Type, len(value.Bytes), rowBytes)
	}
	out := make([]int, value.ElementsPerRow)
	mask := byte((1 << uint(bitsPerElement)) - 1)
	for element := 0; element < value.ElementsPerRow; element++ {
		bitOffset := element * bitsPerElement
		byteOffset := bitOffset / 8
		shift := uint(bitOffset % 8)
		out[element] = int((value.Bytes[byteOffset] >> shift) & mask)
	}
	for bitOffset := value.ElementsPerRow * bitsPerElement; bitOffset < rowBytes*8; bitOffset++ {
		if (value.Bytes[bitOffset/8]>>uint(bitOffset%8))&1 != 0 {
			return nil, fmt.Errorf("%s non-zero padding bit at bit offset %d", value.Type, bitOffset)
		}
	}
	return out, nil
}

func columnDeclaredBytesToJSONArray(value []byte) []int {
	out := make([]int, len(value))
	for i, b := range value {
		out[i] = int(b)
	}
	return out
}

func columnDeclaredDenseNumericVectorToJSONArray(value columnDeclaredValue) (any, error) {
	width, ok := columnStoreDenseNumericVectorWidth(value.Type)
	if !ok {
		return nil, fmt.Errorf("unsupported dense numeric vector value type %q", value.Type)
	}
	if width <= 0 || len(value.DenseNumericVector)%width != 0 {
		return nil, fmt.Errorf("%s bytes=%d not divisible by width=%d", value.Type, len(value.DenseNumericVector), width)
	}
	elements := len(value.DenseNumericVector) / width
	switch value.Type {
	case ColumnStoreValueUint8Vector:
		out := make([]int, elements)
		for i, b := range value.DenseNumericVector {
			out[i] = int(b)
		}
		return out, nil
	case ColumnStoreValueInt8Vector:
		out := make([]int8, elements)
		for i, b := range value.DenseNumericVector {
			out[i] = int8(b)
		}
		return out, nil
	case ColumnStoreValueUint16Vector, ColumnStoreValueFloat16Vector, ColumnStoreValueBFloat16Vector:
		out := make([]uint16, elements)
		for i := range out {
			out[i] = binary.LittleEndian.Uint16(value.DenseNumericVector[i*2:])
		}
		return out, nil
	case ColumnStoreValueInt16Vector:
		out := make([]int16, elements)
		for i := range out {
			out[i] = int16(binary.LittleEndian.Uint16(value.DenseNumericVector[i*2:]))
		}
		return out, nil
	case ColumnStoreValueUint32Vector:
		out := make([]uint32, elements)
		for i := range out {
			out[i] = binary.LittleEndian.Uint32(value.DenseNumericVector[i*4:])
		}
		return out, nil
	case ColumnStoreValueInt32Vector:
		out := make([]int32, elements)
		for i := range out {
			out[i] = int32(binary.LittleEndian.Uint32(value.DenseNumericVector[i*4:]))
		}
		return out, nil
	case ColumnStoreValueUint64Vector:
		out := make([]uint64, elements)
		for i := range out {
			out[i] = binary.LittleEndian.Uint64(value.DenseNumericVector[i*8:])
		}
		return out, nil
	case ColumnStoreValueInt64Vector:
		out := make([]int64, elements)
		for i := range out {
			out[i] = int64(binary.LittleEndian.Uint64(value.DenseNumericVector[i*8:]))
		}
		return out, nil
	case ColumnStoreValueFloat64Vector:
		out := make([]float64, elements)
		for i := range out {
			out[i] = math.Float64frombits(binary.LittleEndian.Uint64(value.DenseNumericVector[i*8:]))
		}
		return out, nil
	default:
		return nil, fmt.Errorf("unsupported dense numeric vector value type %q", value.Type)
	}
}
