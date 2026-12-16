package collections

import (
	"context"
	"errors"
	"slices"
)

// RowSecondaryRange selects a bounded primary-key range inside one equality
// prefix of an ascending compound index on an ordered int64 row primary key.
type RowSecondaryRange struct {
	PrefixField, PrimaryField string
	Prefix, Lower, Upper      int64
	LowerInclusive            bool
	UpperInclusive            bool
}

// RowSecondaryRead is an ordered row projection tied to one collection
// snapshot. It must be closed and used by one goroutine at a time.
type RowSecondaryRead struct {
	view       *CollectionReadView
	index      *IndexDefinition
	start, end []byte
	prefix     int64
	fields     []string
	primary    [16]bool
	covered    bool
	empty      bool
	fast       RowSchemaFastProjection
}

// OpenRowSecondaryRead returns nil when the live collection has no compatible
// index or row schema. Index selection, bounds, and payload reads use the same
// catalog snapshot. The caller owns the returned read.
func (c *Collection) OpenRowSecondaryRead(bounds RowSecondaryRange, fields []string) (_ *RowSecondaryRead, resultErr error) {
	if c == nil || c.nativeJSON != nil || c.RLSEnabled() || len(fields) == 0 || len(fields) > 16 {
		return nil, nil
	}
	view, err := c.OpenCollectionReadView()
	if errors.Is(err, ErrRLSMissingPrincipal) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	owned := false
	defer func() {
		if !owned {
			resultErr = errors.Join(resultErr, view.Close())
		}
	}()
	meta := view.catalog.meta
	schema := meta.Options.RowSchema
	if meta.Options.Engine != EngineRow || meta.Options.DocumentFormat != DocumentFormatTemplateV1 ||
		schema == nil || !schema.OrderedPrimaryKeyIDs || columnStoreCanReconstructDocument(meta) {
		return nil, nil
	}
	prefix, pk := false, false
	for _, col := range schema.Columns {
		if col.Type == RowColInt64 && !col.Nullable {
			prefix = prefix || col.Name == bounds.PrefixField
			pk = pk || (col.Name == bounds.PrimaryField && col.PrimaryKey)
		}
	}
	if !prefix || !pk || bounds.PrefixField == bounds.PrimaryField {
		return nil, nil
	}
	var idx *IndexDefinition
	for i := range meta.Indexes {
		def := &meta.Indexes[i]
		if def.ValueType == IndexValueBSONOrderedV2 && !def.MultiKey && !def.Sparse && def.PartialFilter == nil &&
			len(def.Components) == 2 &&
			def.Components[0] == (IndexComponent{Field: bounds.PrefixField, Direction: IndexDirectionAscending}) &&
			def.Components[1] == (IndexComponent{Field: bounds.PrimaryField, Direction: IndexDirectionAscending}) {
			idx = def
			break
		}
	}
	if idx == nil {
		return nil, nil
	}
	read := &RowSecondaryRead{
		view:    view,
		index:   idx,
		prefix:  bounds.Prefix,
		fields:  slices.Clone(fields),
		covered: true,
	}
	for i, field := range fields {
		read.primary[i] = field == bounds.PrimaryField
		if read.primary[i] || field == bounds.PrefixField {
			continue
		}
		read.covered = false
		ok := slices.ContainsFunc(schema.Columns, func(col RowColumnDef) bool {
			return col.Name == field && col.Type == RowColBytes && col.ArrayElementType == ""
		})
		if !ok {
			return nil, nil
		}
	}
	if !read.covered {
		fast, _, ok := c.BuildRowSchemaFastProjectionWithPK(fields, nil)
		if ok && fast.Schema == schema {
			read.fast = fast
		}
	}
	read.start, read.end, read.empty, err = coveringQueryScanBounds(*idx, []any{bounds.Prefix},
		IndexRangeBound{Value: bounds.Lower, Inclusive: bounds.LowerInclusive},
		IndexRangeBound{Value: bounds.Upper, Inclusive: bounds.UpperInclusive})
	if err != nil {
		return nil, err
	}
	owned = true
	return read, nil
}

// Schema returns the immutable row schema from the captured catalog.
func (r *RowSecondaryRead) Schema() *RowSchema { return r.view.catalog.meta.Options.RowSchema }

// Close releases the captured snapshot.
func (r *RowSecondaryRead) Close() error { return r.view.Close() }

// Visit emits rows in ascending primary-key order, reusing the output slice and
// any payload bytes after the callback returns. It returns the number of
// primary documents fetched. Callback errors stop the scan.
func (r *RowSecondaryRead) Visit(ctx context.Context, emit func([]ProjectedScalar) error) (_ int, resultErr error) {
	v := r.view
	if err := v.validateOpen(); err != nil {
		return 0, err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if v.rlsPostOpenUnauthenticated() {
		return 0, ErrRLSMissingPrincipal
	}
	if r.empty {
		return 0, nil
	}
	endRead := v.beginForegroundRead()
	defer endRead()
	var projected [16]ProjectedScalar
	row := projected[:len(r.fields)]
	var fallback *RowFieldProjector
	defer func() {
		if fallback != nil {
			resultErr = errors.Join(resultErr, fallback.Close())
		}
	}()
	var doc []byte
	docsRead := 0
	err := visitLegacySecondaryIndexRangeWithSnapshotLocked(ctx, v.snapshot, v.catalog, nil, r.index.Name, r.start, r.end, false, func(key []byte) (bool, error) {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if v.rlsPostOpenUnauthenticated() {
			return false, ErrRLSMissingPrincipal
		}
		if r.covered {
			id, _, found, err := decodeSecondaryIndexKeyTargetWithPrefixEnd(*r.index, key, 1)
			if err != nil {
				return false, err
			}
			if !found || id.Kind != ProjectedScalarInt64 || id.IsTime {
				return false, errBSONIndexKeyV2Malformed
			}
			for i, primary := range r.primary[:len(row)] {
				value := r.prefix
				if primary {
					value = id.Int64
				}
				row[i] = ProjectedScalar{Kind: ProjectedScalarInt64, Int64: value}
			}
		} else {
			id, err := indexKeyDocumentID(IndexValueBSONOrderedV2, key)
			if err != nil {
				return false, err
			}
			raw, found, err := collectionGetAppendAtCatalogRoot(v.snapshot, v.catalog, v.catalog.primaryRootName, id, doc[:0])
			if err != nil || !found {
				return err == nil, err
			}
			doc = raw
			docsRead++
			matched := false
			if r.fast.RowTemplateID != 0 {
				matched, err = r.fast.Extract(doc, row)
				if err != nil {
					return false, err
				}
			}
			if !matched {
				if fallback == nil {
					fallback, err = v.collection.newRowFieldProjectorWithSnapshot(r.fields, RowFieldProjectorOptions{}, v.snapshot, v.catalog)
					if err != nil {
						return false, err
					}
				}
				if _, err := fallback.Extract(doc, row); err != nil {
					return false, err
				}
			}
		}
		if err := emit(row); err != nil {
			return false, err
		}
		return true, nil
	})
	if err == nil {
		err = ctx.Err()
	}
	return docsRead, err
}
