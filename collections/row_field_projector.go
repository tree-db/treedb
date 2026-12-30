package collections

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"unicode/utf16"
	"unicode/utf8"
	"unsafe"
	"weak"

	"go.mongodb.org/mongo-driver/v2/bson"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/jsonsimd"
	"treedb.dev/internal/memtable"
)

// ProjectedScalarKind classifies a scalar value extracted by RowFieldProjector.
type ProjectedScalarKind uint8

const (
	ProjectedScalarMissing ProjectedScalarKind = iota
	ProjectedScalarNull
	ProjectedScalarBool
	ProjectedScalarInt64
	ProjectedScalarFloat64
	ProjectedScalarString
	ProjectedScalarOther
	ProjectedScalarBytes
	ProjectedScalarUint64
)

// ProjectedScalar holds one field value projected from a stored document.
// For ProjectedScalarString, Bytes is a borrowed slice valid only until the
// next Extract or Close call on the projector and while the input doc slice
// remains valid.
type ProjectedScalar struct {
	Kind    ProjectedScalarKind
	Bool    bool
	Int64   int64
	Uint64  uint64
	Float64 float64
	Bytes   []byte
}

// RowFieldProjectorOptions configures NewRowFieldProjector.
type RowFieldProjectorOptions struct {
	// RequiredRawJSONSubstrings specifies optional raw byte substrings that
	// must all appear in a JSON document for Extract to parse it. Empty needles
	// are ignored. On non-JSON formats (template-v1, bson) this option is a
	// no-op. For printable ASCII needles without '"', '\', or '/', fast
	// rejection only falls back when the document contains "\\u"; for other
	// needles it falls back when the document contains any '\' byte.
	RequiredRawJSONSubstrings [][]byte

	// RequiredAnyRawJSONSubstrings specifies optional raw byte substrings of
	// which at least one non-empty needle must appear in a JSON document for
	// Extract to parse it (disjunctive prefilter). Empty needles are ignored;
	// if no non-empty needles remain, this option is a no-op.
	RequiredAnyRawJSONSubstrings [][]byte

	// NormalizeExtendedJSONNumbers normalizes single-key Extended JSON numeric
	// wrapper objects ({"$numberInt":...}, {"$numberLong":...}, {"$numberDouble":...})
	// into ProjectedScalarInt64 / ProjectedScalarFloat64 on JSON and template-v1
	// documents, matching secondary index numeric extraction semantics.
	NormalizeExtendedJSONNumbers bool

	// DocumentFormatOverride, when non-empty, overrides the collection's stored
	// document format (e.g., DocumentFormatJSON when projecting reconstructed
	// column-store TemplateV1 rows that have already been materialized to JSON).
	DocumentFormatOverride DocumentFormat

	// FullJSONObjectScan disables early exit once all target slots are first
	// populated when scanning JSON objects so duplicate object keys resolve
	// with canonical last-key-wins semantics (matching encoding/json and RLS).
	// Automatically enabled when the collection has RLS enabled.
	FullJSONObjectScan bool
}

type projNeedle struct {
	bytes                 []byte
	safeFromSimpleEscapes bool
}

var projUnicodeEscapeSeq = []byte(`\u`)

func projNeedleSafeFromSimpleEscapes(needle []byte) bool {
	for _, b := range needle {
		if b < 0x20 || b > 0x7E || b == '"' || b == '\\' || b == '/' {
			return false
		}
	}
	return true
}

type projectorPathEdge struct {
	key      string
	keyBytes []byte
	child    *projectorPathNode
}

type projectorPathNode struct {
	slotIndices []int
	totalSlots  int
	children    []projectorPathEdge
}

type templateV1PlanKey struct {
	templateID uint64
	node       *projectorPathNode
}

type templateV1PlanStep struct {
	child *projectorPathNode // nil means skip this field
}

type projSlottedStep struct {
	slotIdx int
	child   *projectorPathNode
}

type templateV1NodePlan struct {
	fieldCount int
	// steps has length lastRelevantSlot+1 (or 0 if no fields match node).
	steps []templateV1PlanStep
	// slottedSteps holds only the non-nil projected slots for O(k) jumps.
	slottedSteps []projSlottedStep
}

// RowFieldProjector extracts a fixed set of dotted field paths directly from
// stored collection documents (JSON, template-v1, or BSON) into caller-owned
// ProjectedScalar slices without materializing intermediate maps or JSON.
type sharedProjectorTemplateState struct {
	refs                atomic.Int32
	mu                  sync.RWMutex
	templates           map[uint64]*templateV1Template
	nativeRead          *NativeJSONRead
	templateResolver    templateV1Resolver
	beginForegroundRead func() func()
	closeFn             func() error
}

func (st *sharedProjectorTemplateState) retain() bool {
	for {
		cur := st.refs.Load()
		if cur <= 0 {
			return false
		}
		if st.refs.CompareAndSwap(cur, cur+1) {
			return true
		}
	}
}

func (st *sharedProjectorTemplateState) release() error {
	if st.refs.Add(-1) == 0 {
		if st.closeFn != nil {
			return st.closeFn()
		}
	}
	return nil
}

// rowFieldProjectorCold holds JSON-only and slow-path template-v1 state so warm
// RowSchema projectors keep a compact hot struct (<= 96 B).
type rowFieldProjectorCold struct {
	requiredNeedles    []projNeedle
	requiredAnyNeedles []projNeedle
	unescapeBuf        []byte
	keyBuf             []byte
	templateByID       map[uint64]*templateV1Template
	templatePlans      map[templateV1PlanKey]*templateV1NodePlan
	lastRootID         uint64
	lastRootPlan       *templateV1NodePlan
}

// rowFieldProjectorWithCold co-allocates RowFieldProjector and its cold state
// in a single heap object for JSON and non-fast-plan TemplateV1 projectors.
type rowFieldProjectorWithCold struct {
	proj RowFieldProjector
	cold rowFieldProjectorCold
}

// RowFieldProjector is single-goroutine owned; concurrent workers should each
// create their own projector or call Clone on a shared parent projector. Close
// must be called on the parent and each clone when finished to release any
// retained snapshot or native capture.
type RowFieldProjector struct {
	format                       DocumentFormat
	numPaths                     int
	root                         *projectorPathNode
	shared                       *sharedProjectorTemplateState
	lazyCol                      *Collection
	externalNativeRead           *NativeJSONRead // unowned caller/tx snapshot; never closed by Close()
	rowSchemaFastID              uint64
	rowSchemaFastPlan            *templateV1NodePlan
	cold                         *rowFieldProjectorCold
	normalizeExtendedJSONNumbers bool
	fullJSONObjectScan           bool
	closed                       bool
}

func (p *RowFieldProjector) ensureCold() *rowFieldProjectorCold {
	if p.cold == nil {
		p.cold = &rowFieldProjectorCold{}
	}
	return p.cold
}

const (
	projectorTrieCacheSets           = 128 // 128 * 2-way = 256 bounded entries
	projectorTrieCacheMaxPaths       = 64
	projectorTrieCacheMaxPathBytes   = 2048 // 2 KiB total path bytes per cached entry
	projectorTrieCacheMaxNodes       = 64   // max trie nodes per cached entry
	rowSchemaFastPlanCacheSlots      = 256
	rowSchemaFastPlanCacheMaxColumns = 64   // max RowSchema columns for caching fast plan
	rowSchemaFastPlanCacheMaxNameB   = 4096 // max total column name bytes in cached compiled schema
	rowSchemaFastPlanCacheMaxSteps   = 64   // max root children / slotted steps per cached fast plan
)

type projectorTrieCacheEntry struct {
	paths []string
	root  *projectorPathNode
}

type rowSchemaFastPlanCacheEntry struct {
	compiled weak.Pointer[compiledRowSchema]
	root     *projectorPathNode
	plan     *templateV1NodePlan
}

var (
	emptyProjectorPathNode projectorPathNode
	projectorTrieCache     [projectorTrieCacheSets][2]atomic.Pointer[projectorTrieCacheEntry]
	rowSchemaFastPlanCache [rowSchemaFastPlanCacheSlots]atomic.Pointer[rowSchemaFastPlanCacheEntry]
)

func hashProjectorPaths(paths []string) uint64 {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	h := uint64(offset64)
	h ^= uint64(len(paths))
	h *= prime64
	for _, p := range paths {
		h ^= uint64(len(p))
		h *= prime64
		for i := 0; i < len(p); i++ {
			h ^= uint64(p[i])
			h *= prime64
		}
	}
	return h
}

func projectorPathsEqual(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func rowSchemaFastPlanCacheSlot(compiled *compiledRowSchema, root *projectorPathNode) uint64 {
	a := uint64(uintptr(unsafe.Pointer(compiled))) >> 4
	b := uint64(uintptr(unsafe.Pointer(root))) >> 4
	h := a*11400714819323198485 ^ b*14029467366897019727
	h ^= h >> 33
	return h & (rowSchemaFastPlanCacheSlots - 1)
}

func compiledRowSchemaWithinFastPlanCacheBounds(compiled *compiledRowSchema) bool {
	if compiled == nil || len(compiled.schema.Columns) > rowSchemaFastPlanCacheMaxColumns {
		return false
	}
	totalNameBytes := 0
	for i := range compiled.schema.Columns {
		totalNameBytes += len(compiled.schema.Columns[i].Name)
		if totalNameBytes > rowSchemaFastPlanCacheMaxNameB {
			return false
		}
	}
	return true
}

func (c *Collection) tryBuildRowSchemaFastPlan(root *projectorPathNode, opts RowFieldProjectorOptions) (uint64, *templateV1NodePlan, bool) {
	return c.tryBuildRowSchemaFastPlanForRead(root, false, opts, nil)
}

func (c *Collection) tryBuildRowSchemaFastPlanForRead(root *projectorPathNode, rootCacheable bool, opts RowFieldProjectorOptions, externalNativeRead *NativeJSONRead) (uint64, *templateV1NodePlan, bool) {
	if opts.NormalizeExtendedJSONNumbers {
		return 0, nil, false
	}
	if externalNativeRead != nil {
		if externalNativeRead.collection == nil ||
			externalNativeRead.collection.schema == nil ||
			externalNativeRead.collection.incarnation == 0 ||
			c.nativeIncarnation == 0 ||
			externalNativeRead.collection.incarnation != c.nativeIncarnation ||
			externalNativeRead.meta.Options.RowSchema == nil ||
			normalizedDocumentFormat(externalNativeRead.meta.Options.DocumentFormat) != DocumentFormatTemplateV1 {
			return 0, nil, false
		}
	}
	rowTplID := c.rowTemplateID.Load()
	if rowTplID == 0 {
		return 0, nil, false
	}
	compiled, err := c.compiledRowSchema()
	if err != nil || compiled == nil {
		return 0, nil, false
	}
	if externalNativeRead != nil {
		if !rowSchemaEqual(&compiled.schema, externalNativeRead.meta.Options.RowSchema) {
			return 0, nil, false
		}
	}
	var slot uint64
	if rootCacheable {
		slot = rowSchemaFastPlanCacheSlot(compiled, root)
		if cached := rowSchemaFastPlanCache[slot].Load(); cached != nil && cached.compiled.Value() == compiled && cached.root == root {
			return rowTplID, cached.plan, true
		}
	}
	for i := range root.children {
		edge := &root.children[i]
		if len(edge.child.children) > 0 {
			return 0, nil, false
		}
		if colIdx, ok := compiled.colByName[edge.key]; ok {
			if compiled.schema.Columns[colIdx].Type == RowColJSON {
				return 0, nil, false
			}
		}
	}
	slottedSteps := make([]projSlottedStep, 0, len(root.children))
	for i := range root.children {
		edge := &root.children[i]
		colIdx, ok := compiled.colByName[edge.key]
		if !ok {
			continue
		}
		slottedSteps = append(slottedSteps, projSlottedStep{
			slotIdx: compiled.colToSorted[colIdx],
			child:   edge.child,
		})
	}
	plan := &templateV1NodePlan{
		fieldCount:   len(compiled.sortedFields),
		slottedSteps: slottedSteps,
	}
	if rootCacheable && len(root.children) <= rowSchemaFastPlanCacheMaxSteps && compiledRowSchemaWithinFastPlanCacheBounds(compiled) {
		rowSchemaFastPlanCache[slot].Store(&rowSchemaFastPlanCacheEntry{
			compiled: weak.Make(compiled),
			root:     root,
			plan:     plan,
		})
	}
	return rowTplID, plan, true
}

// SplitEscapedFieldPath decodes a RowFieldProjector escaped field path (where
// `\.` represents a literal `.` and `\\` represents a literal `\`) into its
// unescaped path segments.
func SplitEscapedFieldPath(rawPath string) ([]string, error) {
	return projSplitEscapedFieldPath(rawPath)
}

func projSplitEscapedFieldPath(rawPath string) ([]string, error) {
	if rawPath == "" {
		return nil, errors.New("collections: invalid empty field path")
	}
	if strings.IndexByte(rawPath, '\\') < 0 {
		segs := strings.Split(rawPath, ".")
		for _, seg := range segs {
			if seg == "" {
				return nil, fmt.Errorf("collections: invalid field path %q", rawPath)
			}
		}
		return segs, nil
	}
	var segs []string
	var buf strings.Builder
	buf.Grow(len(rawPath))
	for i := 0; i < len(rawPath); i++ {
		c := rawPath[i]
		switch c {
		case '.':
			if buf.Len() == 0 {
				return nil, fmt.Errorf("collections: invalid field path %q", rawPath)
			}
			segs = append(segs, buf.String())
			buf.Reset()
		case '\\':
			i++
			if i >= len(rawPath) {
				return nil, fmt.Errorf("collections: invalid field path %q: trailing escape", rawPath)
			}
			switch rawPath[i] {
			case '.', '\\':
				buf.WriteByte(rawPath[i])
			default:
				return nil, fmt.Errorf("collections: invalid field path %q: unknown escape \\%c", rawPath, rawPath[i])
			}
		default:
			buf.WriteByte(c)
		}
	}
	if buf.Len() == 0 {
		return nil, fmt.Errorf("collections: invalid field path %q", rawPath)
	}
	segs = append(segs, buf.String())
	return segs, nil
}

func buildProjectorTrie(paths []string) (*projectorPathNode, error) {
	root, _, err := buildProjectorTrieCached(paths)
	return root, err
}

func buildProjectorTrieCached(paths []string) (*projectorPathNode, bool, error) {
	if len(paths) == 0 {
		return &emptyProjectorPathNode, true, nil
	}
	cacheable := len(paths) <= projectorTrieCacheMaxPaths
	if cacheable {
		totalPathBytes := 0
		for _, p := range paths {
			totalPathBytes += len(p)
			if totalPathBytes > projectorTrieCacheMaxPathBytes {
				cacheable = false
				break
			}
		}
	}
	var set uint64
	if cacheable {
		set = hashProjectorPaths(paths) & (projectorTrieCacheSets - 1)
		if e0 := projectorTrieCache[set][0].Load(); e0 != nil && projectorPathsEqual(e0.paths, paths) {
			return e0.root, true, nil
		}
		if e1 := projectorTrieCache[set][1].Load(); e1 != nil && projectorPathsEqual(e1.paths, paths) {
			return e1.root, true, nil
		}
	}
	// Clone path strings before splitting when cacheable so cached trie edges
	// never alias a large caller-owned backing string.
	buildPaths := paths
	var copied []string
	if cacheable {
		copied = make([]string, len(paths))
		for i, p := range paths {
			copied[i] = strings.Clone(p)
		}
		buildPaths = copied
	}
	root := &projectorPathNode{}
	nodeCount := 1
	for slotIdx, rawPath := range buildPaths {
		if rawPath == "" {
			return nil, false, fmt.Errorf("collections: invalid empty field path at index %d", slotIdx)
		}
		segs, err := projSplitEscapedFieldPath(rawPath)
		if err != nil {
			return nil, false, err
		}
		cur := root
		cur.totalSlots++
		for _, seg := range segs {
			var next *projectorPathNode
			for i := range cur.children {
				if cur.children[i].key == seg {
					next = cur.children[i].child
					break
				}
			}
			if next == nil {
				next = &projectorPathNode{}
				nodeCount++
				cur.children = append(cur.children, projectorPathEdge{
					key:      seg,
					keyBytes: []byte(seg),
					child:    next,
				})
			}
			cur = next
			cur.totalSlots++
		}
		cur.slotIndices = append(cur.slotIndices, slotIdx)
	}
	cacheable = cacheable && nodeCount <= projectorTrieCacheMaxNodes
	if cacheable {
		entry := &projectorTrieCacheEntry{
			paths: copied,
			root:  root,
		}
		if prev0 := projectorTrieCache[set][0].Load(); prev0 != nil {
			projectorTrieCache[set][1].Store(prev0)
		}
		projectorTrieCache[set][0].Store(entry)
	}
	return root, cacheable, nil
}

// NewRowFieldProjector constructs a reusable single-goroutine field projector
// for the collection's document format.
func (c *Collection) NewRowFieldProjector(paths []string, opts RowFieldProjectorOptions) (*RowFieldProjector, error) {
	return c.newRowFieldProjectorWithSnapshot(paths, opts, nil, nil)
}

func (c *Collection) newRowFieldProjectorWithNativeRead(paths []string, opts RowFieldProjectorOptions, externalNativeRead *NativeJSONRead) (*RowFieldProjector, error) {
	return c.newRowFieldProjectorWithBounds(paths, opts, externalNativeRead, nil, nil)
}

func (c *Collection) newRowFieldProjectorWithSnapshot(paths []string, opts RowFieldProjectorOptions, externalSnap *backenddb.Snapshot, externalCatalog *collectionCatalog) (*RowFieldProjector, error) {
	return c.newRowFieldProjectorWithBounds(paths, opts, nil, externalSnap, externalCatalog)
}

func (c *Collection) newRowFieldProjectorWithBounds(paths []string, opts RowFieldProjectorOptions, externalNativeRead *NativeJSONRead, externalSnap *backenddb.Snapshot, externalCatalog *collectionCatalog) (*RowFieldProjector, error) {
	if c == nil {
		return nil, errCollectionNil
	}
	root, rootCacheable, err := buildProjectorTrieCached(paths)
	if err != nil {
		return nil, err
	}
	if c.nativeJSON == nil && c.db == nil {
		return nil, errCollectionDBNil
	}
	fullJSONObjectScan := opts.FullJSONObjectScan || c.RLSEnabled()

	// Fast path for warm RowSchema (ENGINE = row) collections: when the row
	// template ID is already known and all requested paths are top-level
	// non-JSON RowSchema columns, precompute the slotted-TD1D jump plan
	// directly from the compiled RowSchema and defer snapshot/NativeJSONRead
	// template state lazily (only acquired if a non-matching template ID is
	// ever seen, forwarding externalNativeRead to preserve tx snapshot isolation).
	if opts.DocumentFormatOverride == "" && externalSnap == nil && (externalNativeRead == nil || c.nativeJSON != nil) {
		meta := c.currentMeta()
		if externalNativeRead != nil {
			meta = externalNativeRead.meta
		}
		if meta.Options.RowSchema != nil && normalizedDocumentFormat(meta.Options.DocumentFormat) == DocumentFormatTemplateV1 {
			if rowFastID, rowFastPlan, ok := c.tryBuildRowSchemaFastPlanForRead(root, rootCacheable, opts, externalNativeRead); ok {
				return &RowFieldProjector{
					format:             DocumentFormatTemplateV1,
					numPaths:           len(paths),
					root:               root,
					fullJSONObjectScan: fullJSONObjectScan,
					lazyCol:            c,
					externalNativeRead: externalNativeRead,
					rowSchemaFastID:    rowFastID,
					rowSchemaFastPlan:  rowFastPlan,
				}, nil
			}
		}
	}

	var (
		format DocumentFormat
		shared *sharedProjectorTemplateState
	)
	if opts.DocumentFormatOverride != "" && opts.DocumentFormatOverride != DocumentFormatTemplateV1 {
		format = opts.DocumentFormatOverride
	} else {
		format, shared, err = c.acquireProjectorTemplateState(externalNativeRead, externalSnap, externalCatalog)
		if err != nil {
			return nil, err
		}
		if opts.DocumentFormatOverride != "" {
			format = opts.DocumentFormatOverride
		}
	}

	var needles []projNeedle
	var anyNeedles []projNeedle
	if format == DocumentFormatJSON {
		for _, needle := range opts.RequiredRawJSONSubstrings {
			if len(needle) == 0 {
				continue
			}
			cloned := bytes.Clone(needle)
			needles = append(needles, projNeedle{
				bytes:                 cloned,
				safeFromSimpleEscapes: projNeedleSafeFromSimpleEscapes(cloned),
			})
		}
		for _, needle := range opts.RequiredAnyRawJSONSubstrings {
			if len(needle) == 0 {
				continue
			}
			cloned := bytes.Clone(needle)
			anyNeedles = append(anyNeedles, projNeedle{
				bytes:                 cloned,
				safeFromSimpleEscapes: projNeedleSafeFromSimpleEscapes(cloned),
			})
		}
	}

	var (
		rowFastID   uint64
		rowFastPlan *templateV1NodePlan
		hasFastPlan bool
	)
	if format == DocumentFormatTemplateV1 {
		rowFastID, rowFastPlan, hasFastPlan = c.tryBuildRowSchemaFastPlanForRead(root, rootCacheable, opts, externalNativeRead)
	}

	var proj *RowFieldProjector
	if format == DocumentFormatJSON || (format == DocumentFormatTemplateV1 && !hasFastPlan) {
		w := &rowFieldProjectorWithCold{
			proj: RowFieldProjector{
				format:                       format,
				numPaths:                     len(paths),
				root:                         root,
				normalizeExtendedJSONNumbers: opts.NormalizeExtendedJSONNumbers,
				fullJSONObjectScan:           fullJSONObjectScan,
			},
			cold: rowFieldProjectorCold{
				requiredNeedles:    needles,
				requiredAnyNeedles: anyNeedles,
			},
		}
		w.proj.cold = &w.cold
		proj = &w.proj
	} else {
		proj = &RowFieldProjector{
			format:                       format,
			numPaths:                     len(paths),
			root:                         root,
			normalizeExtendedJSONNumbers: opts.NormalizeExtendedJSONNumbers,
			fullJSONObjectScan:           fullJSONObjectScan,
		}
	}
	if format == DocumentFormatTemplateV1 {
		proj.shared = shared
		proj.lazyCol = c
		proj.externalNativeRead = externalNativeRead
		if hasFastPlan {
			proj.rowSchemaFastID = rowFastID
			proj.rowSchemaFastPlan = rowFastPlan
		}
	}
	return proj, nil
}

func (c *Collection) borrowProjectorDocumentFormat() (format DocumentFormat, found bool, err error) {
	cut, borrowErr := c.nativeJSON.db.BorrowNativeSemanticCut()
	if borrowErr != nil {
		return "", false, nil
	}
	defer func() {
		if relErr := cut.Release(); relErr != nil {
			err = joinErrors(err, relErr)
		}
	}()
	engine, isEngine := cut.State().(*nativeEngineVersion)
	if !isEngine || engine == nil || engine.inventory != nil {
		return "", false, nil
	}
	colState, ok := engine.names.Get(c.collectionName())
	if !ok || colState == nil || colState.schema == nil || colState.schema.meta == nil {
		return "", false, nil
	}
	return normalizedDocumentFormat(colState.schema.meta.Options.DocumentFormat), true, nil
}

func (c *Collection) acquireProjectorTemplateState(externalNativeRead *NativeJSONRead, externalSnap *backenddb.Snapshot, externalCatalog *collectionCatalog) (DocumentFormat, *sharedProjectorTemplateState, error) {
	var format DocumentFormat
	var nativeRead *NativeJSONRead
	var templateResolver templateV1Resolver
	var beginForegroundRead func() func()
	var closeFn func() error
	var err error

	if c.nativeJSON != nil {
		read := externalNativeRead
		ownsRead := read == nil
		if ownsRead && c.nativeJSON.db != nil {
			fastFormat, foundLive, relErr := c.borrowProjectorDocumentFormat()
			if relErr != nil {
				return "", nil, relErr
			}
			if foundLive && (fastFormat == DocumentFormatJSON || fastFormat == DocumentFormatBSON) {
				return fastFormat, nil, nil
			}
		}
		if ownsRead {
			read, err = c.nativeJSON.Capture(c.name)
			if err != nil {
				return "", nil, err
			}
		}
		format = normalizedDocumentFormat(read.meta.Options.DocumentFormat)
		if format == DocumentFormatTemplateV1 {
			nativeRead = read
			if ownsRead {
				closeFn = read.Close
			}
		} else {
			if ownsRead {
				if err := read.Close(); err != nil {
					return "", nil, err
				}
			}
			if format != DocumentFormatJSON && format != DocumentFormatBSON {
				return "", nil, backenddb.ErrNativeSemanticUnsupported
			}
		}
	} else {
		if c.db == nil {
			return "", nil, errCollectionDBNil
		}
		meta := c.currentMeta()
		format, err = normalizeDocumentFormat(meta.Options.DocumentFormat)
		if err != nil {
			return "", nil, err
		}
		switch format {
		case DocumentFormatJSON, DocumentFormatBSON:
		case DocumentFormatTemplateV1:
			ownsSnap := externalSnap == nil
			snap := externalSnap
			if ownsSnap {
				snap = c.db.AcquireSnapshot()
				if snap == nil {
					return "", nil, backenddb.ErrClosed
				}
			}
			closeOnErr := true
			var bufferedTemplateRuns []memtable.Table
			defer func() {
				if closeOnErr {
					resetCollectionTables(bufferedTemplateRuns)
					if ownsSnap {
						_ = snap.Close()
					}
				}
			}()
			catalog := externalCatalog
			if catalog == nil {
				var err error
				catalog, err = c.catalogForSnapshot(snap)
				if err != nil {
					return "", nil, err
				}
				if catalog == nil {
					return "", nil, errCollectionNotFound
				}
			}
			plannerOptions, err := collectionPlannerOptionsForDB(c.db, meta)
			if err != nil {
				return "", nil, err
			}
			plannerOptions = collectionOptionsWithTemplateV1Resolver(plannerOptions, snap, catalog)
			bufferedTemplateRuns, err = cloneBufferedTemplateV1Runs(c.writeDomain, meta.Name)
			if err != nil {
				return "", nil, err
			}
			if ownsSnap && templateV1PlanningSnapshotNeedsRefresh(c.writeDomain, snap, bufferedTemplateRuns) {
				_, _, plannerOptions, err = c.refreshTemplateV1PlanningSnapshot(&snap, false, bufferedTemplateRuns, false)
				if err != nil {
					return "", nil, err
				}
			}
			if ownsSnap {
				snap.DetachForegroundRead()
			}
			closeOnErr = false
			templateResolver = plannerOptions.templateResolver
			beginForegroundRead = c.db.BeginForegroundRead
			closeFn = func() error {
				resetCollectionTables(bufferedTemplateRuns)
				if ownsSnap {
					return snap.Close()
				}
				return nil
			}
		default:
			return "", nil, fmt.Errorf("collections: unsupported document format %q", meta.Options.DocumentFormat)
		}
	}

	if format != DocumentFormatTemplateV1 {
		return format, nil, nil
	}
	shared := &sharedProjectorTemplateState{
		nativeRead:          nativeRead,
		templateResolver:    templateResolver,
		beginForegroundRead: beginForegroundRead,
		closeFn:             closeFn,
	}
	shared.refs.Store(1)
	return format, shared, nil
}

func (p *RowFieldProjector) ensureTemplateState() error {
	if p.shared != nil {
		return nil
	}
	if p.lazyCol == nil {
		return errTemplateV1MissingResolver
	}
	_, shared, err := p.lazyCol.acquireProjectorTemplateState(p.externalNativeRead, nil, nil)
	if err != nil {
		return err
	}
	p.shared = shared
	return nil
}

// Clone returns an independent single-goroutine RowFieldProjector sharing the
// immutable path trie and (for template-v1 collections) a thread-safe shared
// template cache and reference-counted snapshot/native-read lifetime. Each
// clone owns its own zero-lock plan cache and scratch buffers. Clone is safe
// to call concurrently from multiple worker goroutines on an open parent
// projector that is not being closed or concurrently used for Extract.
func (p *RowFieldProjector) Clone() (*RowFieldProjector, error) {
	if p == nil {
		return nil, errors.New("collections: row field projector is nil")
	}
	if p.closed {
		return nil, backenddb.ErrClosed
	}
	if p.shared != nil && !p.shared.retain() {
		return nil, backenddb.ErrClosed
	}
	var localTpls map[uint64]*templateV1Template
	if p.shared != nil {
		p.shared.mu.RLock()
		if len(p.shared.templates) > 0 {
			localTpls = make(map[uint64]*templateV1Template, len(p.shared.templates))
			for id, tpl := range p.shared.templates {
				localTpls[id] = tpl
			}
		}
		p.shared.mu.RUnlock()
	}
	var needles, anyNeedles []projNeedle
	if p.cold != nil {
		needles = p.cold.requiredNeedles
		anyNeedles = p.cold.requiredAnyNeedles
	}
	coallocCold := p.format == DocumentFormatJSON ||
		(p.format == DocumentFormatTemplateV1 && p.rowSchemaFastPlan == nil) ||
		len(needles) > 0 || len(anyNeedles) > 0 || len(localTpls) > 0
	var clone *RowFieldProjector
	if coallocCold {
		w := &rowFieldProjectorWithCold{
			proj: RowFieldProjector{
				format:                       p.format,
				numPaths:                     p.numPaths,
				root:                         p.root,
				shared:                       p.shared,
				lazyCol:                      p.lazyCol,
				externalNativeRead:           p.externalNativeRead,
				rowSchemaFastID:              p.rowSchemaFastID,
				rowSchemaFastPlan:            p.rowSchemaFastPlan,
				normalizeExtendedJSONNumbers: p.normalizeExtendedJSONNumbers,
				fullJSONObjectScan:           p.fullJSONObjectScan,
			},
			cold: rowFieldProjectorCold{
				requiredNeedles:    needles,
				requiredAnyNeedles: anyNeedles,
				templateByID:       localTpls,
			},
		}
		w.proj.cold = &w.cold
		clone = &w.proj
	} else {
		clone = &RowFieldProjector{
			format:                       p.format,
			numPaths:                     p.numPaths,
			root:                         p.root,
			shared:                       p.shared,
			lazyCol:                      p.lazyCol,
			externalNativeRead:           p.externalNativeRead,
			rowSchemaFastID:              p.rowSchemaFastID,
			rowSchemaFastPlan:            p.rowSchemaFastPlan,
			normalizeExtendedJSONNumbers: p.normalizeExtendedJSONNumbers,
			fullJSONObjectScan:           p.fullJSONObjectScan,
		}
	}
	return clone, nil
}

// Close releases any snapshot or native capture held by the projector.
// Close is idempotent.
func (p *RowFieldProjector) Close() error {
	if p == nil || p.closed {
		return nil
	}
	p.closed = true
	if p.cold != nil {
		*p.cold = rowFieldProjectorCold{}
		p.cold = nil
	}
	p.lazyCol = nil
	p.externalNativeRead = nil
	p.rowSchemaFastID = 0
	p.rowSchemaFastPlan = nil
	shared := p.shared
	p.shared = nil
	if shared != nil {
		return shared.release()
	}
	return nil
}

// Extract projects the configured paths from doc into out[:len(paths)].
// When RequiredRawJSONSubstrings fast-rejects a JSON document, Extract returns
// (false, nil). Otherwise it populates out and returns (true, nil).
func (p *RowFieldProjector) Extract(doc []byte, out []ProjectedScalar) (bool, error) {
	if p == nil {
		return false, errors.New("collections: row field projector is nil")
	}
	if p.closed {
		return false, backenddb.ErrClosed
	}
	if len(out) < p.numPaths {
		return false, fmt.Errorf("collections: projector output slice length %d < %d", len(out), p.numPaths)
	}
	if p.numPaths > 0 {
		clear(out[:p.numPaths])
	}
	switch p.format {
	case DocumentFormatJSON:
		return p.extractJSON(doc, out)
	case DocumentFormatTemplateV1:
		return p.extractTemplateV1(doc, out)
	case DocumentFormatBSON:
		return p.extractBSON(doc, out)
	default:
		return false, fmt.Errorf("collections: unsupported document format %q", p.format)
	}
}

// --- Number parsing (zero-alloc) ---

func parseProjectedNumberBytes(b []byte) (ProjectedScalar, error) {
	if len(b) == 0 {
		return ProjectedScalar{}, errors.New("collections: malformed number")
	}
	if v, ok := parseASCIIInt64(b); ok {
		return ProjectedScalar{Kind: ProjectedScalarInt64, Int64: v}, nil
	}
	if u, ok := parseASCIIUint64(b); ok {
		return ProjectedScalar{Kind: ProjectedScalarUint64, Uint64: u}, nil
	}
	s := unsafe.String(unsafe.SliceData(b), len(b))
	f, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return ProjectedScalar{}, fmt.Errorf("collections: malformed number: %w", err)
	}
	return ProjectedScalar{Kind: ProjectedScalarFloat64, Float64: f}, nil
}

func parseASCIIUint64(b []byte) (uint64, bool) {
	if len(b) == 0 {
		return 0, false
	}
	var acc uint64
	for i := 0; i < len(b); i++ {
		c := b[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		d := uint64(c - '0')
		if acc > (math.MaxUint64-d)/10 {
			return 0, false
		}
		acc = acc*10 + d
	}
	return acc, true
}

func parseASCIIInt64(b []byte) (int64, bool) {
	i := 0
	neg := false
	if b[0] == '-' {
		neg = true
		i = 1
		if i >= len(b) {
			return 0, false
		}
	}
	var limit uint64 = math.MaxInt64
	if neg {
		limit = math.MaxInt64 + 1
	}
	var acc uint64
	for ; i < len(b); i++ {
		c := b[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		d := uint64(c - '0')
		if acc > (limit-d)/10 {
			return 0, false
		}
		acc = acc*10 + d
	}
	if neg {
		if acc == math.MaxInt64+1 {
			return math.MinInt64, true
		}
		return -int64(acc), true
	}
	return int64(acc), true
}

// --- JSON projector ---

func (p *RowFieldProjector) extractJSON(doc []byte, out []ProjectedScalar) (bool, error) {
	if p.fullJSONObjectScan && !json.Valid(doc) {
		return false, errors.New("collections: malformed JSON document")
	}
	if cold := p.cold; cold != nil && (len(cold.requiredNeedles) > 0 || len(cold.requiredAnyNeedles) > 0) {
		hasBackslash := -1
		hasUnicodeEscape := -1
		for _, needle := range cold.requiredNeedles {
			if bytes.Index(doc, needle.bytes) < 0 {
				if needle.safeFromSimpleEscapes {
					if hasUnicodeEscape < 0 {
						if bytes.Index(doc, projUnicodeEscapeSeq) < 0 {
							hasUnicodeEscape = 0
						} else {
							hasUnicodeEscape = 1
						}
					}
					if hasUnicodeEscape == 0 {
						return false, nil
					}
				} else {
					if hasBackslash < 0 {
						if bytes.IndexByte(doc, '\\') < 0 {
							hasBackslash = 0
						} else {
							hasBackslash = 1
						}
					}
					if hasBackslash == 0 {
						return false, nil
					}
				}
			}
		}
		if len(cold.requiredAnyNeedles) > 0 {
			matched := false
			anyUnsafe := false
			for _, needle := range cold.requiredAnyNeedles {
				if bytes.Index(doc, needle.bytes) >= 0 {
					matched = true
					break
				}
				if !needle.safeFromSimpleEscapes {
					anyUnsafe = true
				}
			}
			if !matched {
				if anyUnsafe {
					if hasBackslash < 0 {
						if bytes.IndexByte(doc, '\\') < 0 {
							hasBackslash = 0
						} else {
							hasBackslash = 1
						}
					}
					if hasBackslash == 0 {
						return false, nil
					}
				} else {
					if hasUnicodeEscape < 0 {
						if bytes.Index(doc, projUnicodeEscapeSeq) < 0 {
							hasUnicodeEscape = 0
						} else {
							hasUnicodeEscape = 1
						}
					}
					if hasUnicodeEscape == 0 {
						return false, nil
					}
				}
			}
		}
	}
	if p.numPaths == 0 {
		return true, nil
	}
	if p.cold != nil {
		p.cold.unescapeBuf = p.cold.unescapeBuf[:0]
	}
	pos := skipJSONWhitespace(doc, 0)
	if pos >= len(doc) || doc[pos] != '{' {
		return false, errors.New("collections: malformed JSON document")
	}
	var slotErrs []error
	if _, err := p.scanJSONObject(doc, &pos, p.root, out, p.fullJSONObjectScan, &slotErrs); err != nil {
		return false, err
	}
	for _, slotErr := range slotErrs {
		if slotErr != nil {
			return false, slotErr
		}
	}
	return true, nil
}

func resetProjectorSubtreeSlots(node *projectorPathNode, out []ProjectedScalar, slotErrs []error) {
	for _, slot := range node.slotIndices {
		out[slot] = ProjectedScalar{}
		if slot < len(slotErrs) {
			slotErrs[slot] = nil
		}
	}
	for i := range node.children {
		resetProjectorSubtreeSlots(node.children[i].child, out, slotErrs)
	}
}

func resetProjectorDescendantSlots(node *projectorPathNode, out []ProjectedScalar, slotErrs []error) {
	for i := range node.children {
		resetProjectorSubtreeSlots(node.children[i].child, out, slotErrs)
	}
}

func skipJSONWhitespace(doc []byte, pos int) int {
	for pos < len(doc) {
		switch doc[pos] {
		case ' ', '\t', '\n', '\r':
			pos++
		default:
			return pos
		}
	}
	return pos
}

func (p *RowFieldProjector) scanJSONObject(doc []byte, pos *int, node *projectorPathNode, out []ProjectedScalar, needAdvance bool, slotErrs *[]error) (int, error) {
	n := len(doc)
	i := *pos
	if i >= n || doc[i] != '{' {
		return 0, errors.New("collections: expected JSON object")
	}
	i++
	i = skipJSONWhitespace(doc, i)
	if i >= n {
		return 0, errors.New("collections: truncated JSON object")
	}
	if doc[i] == '}' {
		*pos = i + 1
		return 0, nil
	}

	remaining := node.totalSlots
	foundTotal := 0

	for {
		if i >= n || doc[i] != '"' {
			return foundTotal, errors.New("collections: expected JSON object key")
		}
		keyBytes, nextPos, err := p.scanJSONKey(doc, i)
		if err != nil {
			return foundTotal, err
		}
		i = skipJSONWhitespace(doc, nextPos)
		if i >= n || doc[i] != ':' {
			return foundTotal, errors.New("collections: expected ':' after JSON object key")
		}
		i = skipJSONWhitespace(doc, i+1)
		if i >= n {
			return foundTotal, errors.New("collections: truncated JSON value")
		}

		var child *projectorPathNode
		for idx := range node.children {
			edge := &node.children[idx]
			if len(edge.keyBytes) == len(keyBytes) && bytes.Equal(edge.keyBytes, keyBytes) {
				child = edge.child
				break
			}
		}

		if child == nil {
			next, err := skipJSONValue(doc, i)
			if err != nil {
				return foundTotal, err
			}
			i = next
		} else {
			ch := doc[i]
			if ch == '{' {
				valScalar := ProjectedScalar{Kind: ProjectedScalarOther}
				extEnd := -1
				if p.normalizeExtendedJSONNumbers && len(child.slotIndices) > 0 {
					if sc, endPos, ok := p.tryParseJSONExtendedNumericObject(doc, i); ok {
						valScalar = sc
						extEnd = endPos
					}
				}
				for _, slot := range child.slotIndices {
					if out[slot].Kind == ProjectedScalarMissing {
						foundTotal++
						remaining--
					}
					out[slot] = valScalar
					if slot < len(*slotErrs) {
						(*slotErrs)[slot] = nil
					}
				}
				if len(child.children) > 0 {
					if p.fullJSONObjectScan {
						resetProjectorDescendantSlots(child, out, *slotErrs)
					}
					subSlots := child.totalSlots - len(child.slotIndices)
					subAdvance := needAdvance || remaining > subSlots
					subFound, err := p.scanJSONObject(doc, &i, child, out, subAdvance, slotErrs)
					if err != nil {
						return foundTotal, err
					}
					foundTotal += subFound
					remaining -= subFound
					if !subAdvance {
						// No more targets exist outside child and caller does not
						// require *pos to advance past this object; return now so
						// we never inspect a mid-object position left by child.
						*pos = i
						return foundTotal, nil
					}
				} else if needAdvance || remaining > 0 {
					if extEnd >= 0 {
						i = extEnd
					} else {
						next, err := skipJSONValue(doc, i)
						if err != nil {
							return foundTotal, err
						}
						i = next
					}
				}
			} else if len(child.slotIndices) > 0 {
				descSlots := child.totalSlots - len(child.slotIndices)
				val, next, err := p.parseJSONScalar(doc, i, needAdvance || remaining > child.totalSlots)
				if err != nil {
					if !p.fullJSONObjectScan {
						return foundTotal, err
					}
					// Defer per-slot scalar conversion errors (e.g., out-of-range
					// numbers like 1e1000) under FullJSONObjectScan so a later
					// duplicate key can overwrite and clear the error cleanly.
					skipped, skipErr := skipJSONValue(doc, i)
					if skipErr != nil {
						return foundTotal, err
					}
					i = skipped
					if *slotErrs == nil {
						*slotErrs = make([]error, p.numPaths)
					}
					for _, slot := range child.slotIndices {
						out[slot] = ProjectedScalar{}
						(*slotErrs)[slot] = err
					}
					if len(child.children) > 0 {
						resetProjectorDescendantSlots(child, out, *slotErrs)
					}
				} else {
					i = next
					for _, slot := range child.slotIndices {
						if out[slot].Kind == ProjectedScalarMissing {
							foundTotal++
							remaining--
						}
						out[slot] = val
						if slot < len(*slotErrs) {
							(*slotErrs)[slot] = nil
						}
					}
					if p.fullJSONObjectScan && len(child.children) > 0 {
						resetProjectorDescendantSlots(child, out, *slotErrs)
					}
				}
				if descSlots > 0 {
					foundTotal += descSlots
					remaining -= descSlots
				}
			} else {
				// Target expected nested object fields, but value is not an object.
				// Descendant slots under child are resolved as Missing.
				if p.fullJSONObjectScan {
					resetProjectorDescendantSlots(child, out, *slotErrs)
				}
				foundTotal += child.totalSlots
				remaining -= child.totalSlots
				if needAdvance || remaining > 0 {
					next, err := skipJSONValue(doc, i)
					if err != nil {
						return foundTotal, err
					}
					i = next
				}
			}
		}

		if !needAdvance && remaining <= 0 {
			*pos = i
			return foundTotal, nil
		}

		i = skipJSONWhitespace(doc, i)
		if i >= n {
			return foundTotal, errors.New("collections: truncated JSON object")
		}
		if doc[i] == ',' {
			i = skipJSONWhitespace(doc, i+1)
			continue
		}
		if doc[i] == '}' {
			*pos = i + 1
			return foundTotal, nil
		}
		return foundTotal, errors.New("collections: expected ',' or '}' in JSON object")
	}
}

func (p *RowFieldProjector) scanJSONKey(doc []byte, pos int) ([]byte, int, error) {
	// doc[pos] == '"'
	start := pos + 1
	i := jsonsimd.ScanStringEnd(doc, start)
	if i >= len(doc) {
		return nil, 0, errors.New("collections: unterminated JSON string")
	}
	c := doc[i]
	if c == '"' {
		raw := doc[start:i]
		if utf8.Valid(raw) {
			return raw, i + 1, nil
		}
		cold := p.ensureCold()
		cold.keyBuf = appendNormalizedJSONUTF8(cold.keyBuf[:0], raw)
		return cold.keyBuf, i + 1, nil
	}
	if c == '\\' {
		cold := p.ensureCold()
		cold.keyBuf = cold.keyBuf[:0]
		var err error
		cold.keyBuf, i, err = appendUnescapedJSONString(cold.keyBuf, doc, start, i)
		if err != nil {
			return nil, 0, err
		}
		return cold.keyBuf, i, nil
	}
	return nil, 0, errors.New("collections: invalid control character in JSON string")
}

func (p *RowFieldProjector) parseJSONScalar(doc []byte, pos int, needSkipComplex bool) (ProjectedScalar, int, error) {
	n := len(doc)
	switch doc[pos] {
	case '"':
		start := pos + 1
		i := jsonsimd.ScanStringEnd(doc, start)
		if i >= n {
			return ProjectedScalar{}, 0, errors.New("collections: unterminated JSON string")
		}
		c := doc[i]
		if c == '"' {
			raw := doc[start:i]
			if utf8.Valid(raw) {
				return ProjectedScalar{Kind: ProjectedScalarString, Bytes: raw}, i + 1, nil
			}
			cold := p.ensureCold()
			bufStart := len(cold.unescapeBuf)
			cold.unescapeBuf = appendNormalizedJSONUTF8(cold.unescapeBuf, raw)
			return ProjectedScalar{Kind: ProjectedScalarString, Bytes: cold.unescapeBuf[bufStart:]}, i + 1, nil
		}
		if c == '\\' {
			cold := p.ensureCold()
			bufStart := len(cold.unescapeBuf)
			var err error
			cold.unescapeBuf, i, err = appendUnescapedJSONString(cold.unescapeBuf, doc, start, i)
			if err != nil {
				return ProjectedScalar{}, 0, err
			}
			return ProjectedScalar{Kind: ProjectedScalarString, Bytes: cold.unescapeBuf[bufStart:]}, i, nil
		}
		return ProjectedScalar{}, 0, errors.New("collections: invalid control character in JSON string")
	case 't':
		if pos+4 <= n && doc[pos+1] == 'r' && doc[pos+2] == 'u' && doc[pos+3] == 'e' {
			return ProjectedScalar{Kind: ProjectedScalarBool, Bool: true}, pos + 4, nil
		}
		return ProjectedScalar{}, 0, errors.New("collections: malformed JSON true literal")
	case 'f':
		if pos+5 <= n && doc[pos+1] == 'a' && doc[pos+2] == 'l' && doc[pos+3] == 's' && doc[pos+4] == 'e' {
			return ProjectedScalar{Kind: ProjectedScalarBool, Bool: false}, pos + 5, nil
		}
		return ProjectedScalar{}, 0, errors.New("collections: malformed JSON false literal")
	case 'n':
		if pos+4 <= n && doc[pos+1] == 'u' && doc[pos+2] == 'l' && doc[pos+3] == 'l' {
			return ProjectedScalar{Kind: ProjectedScalarNull}, pos + 4, nil
		}
		return ProjectedScalar{}, 0, errors.New("collections: malformed JSON null literal")
	case '[':
		next := pos
		if needSkipComplex {
			var err error
			next, err = skipJSONValue(doc, pos)
			if err != nil {
				return ProjectedScalar{}, 0, err
			}
		}
		return ProjectedScalar{Kind: ProjectedScalarOther}, next, nil
	case '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
		end := scanJSONNumberEnd(doc, pos)
		if end <= pos {
			return ProjectedScalar{}, 0, errors.New("collections: malformed JSON number")
		}
		sc, err := parseProjectedNumberBytes(doc[pos:end])
		if err != nil {
			return ProjectedScalar{}, 0, err
		}
		return sc, end, nil
	default:
		return ProjectedScalar{}, 0, errors.New("collections: unexpected JSON token")
	}
}

func scanJSONNumberEnd(doc []byte, pos int) int {
	n := len(doc)
	i := pos
	for i < n {
		switch doc[i] {
		case '0', '1', '2', '3', '4', '5', '6', '7', '8', '9', '-', '+', '.', 'e', 'E':
			i++
		default:
			return i
		}
	}
	return i
}

func skipJSONValue(doc []byte, pos int) (int, error) {
	n := len(doc)
	if pos >= n {
		return 0, errors.New("collections: truncated JSON value")
	}
	switch doc[pos] {
	case '"':
		return skipJSONString(doc, pos)
	case '{', '[':
		depth := 0
		i := pos
		for i < n {
			switch doc[i] {
			case '"':
				next, err := skipJSONString(doc, i)
				if err != nil {
					return 0, err
				}
				i = next
				continue
			case '{', '[':
				depth++
			case '}', ']':
				depth--
				if depth == 0 {
					return i + 1, nil
				}
			}
			i++
		}
		return 0, errors.New("collections: unterminated JSON container")
	case 't':
		if pos+4 <= n && doc[pos+1] == 'r' && doc[pos+2] == 'u' && doc[pos+3] == 'e' {
			return pos + 4, nil
		}
		return 0, errors.New("collections: malformed JSON true literal")
	case 'f':
		if pos+5 <= n && doc[pos+1] == 'a' && doc[pos+2] == 'l' && doc[pos+3] == 's' && doc[pos+4] == 'e' {
			return pos + 5, nil
		}
		return 0, errors.New("collections: malformed JSON false literal")
	case 'n':
		if pos+4 <= n && doc[pos+1] == 'u' && doc[pos+2] == 'l' && doc[pos+3] == 'l' {
			return pos + 4, nil
		}
		return 0, errors.New("collections: malformed JSON null literal")
	case '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
		return scanJSONNumberEnd(doc, pos), nil
	default:
		return 0, errors.New("collections: unexpected JSON token")
	}
}

func skipJSONString(doc []byte, pos int) (int, error) {
	i := pos + 1
	n := len(doc)
	for i < n {
		i = jsonsimd.ScanStringEnd(doc, i)
		if i >= n {
			break
		}
		c := doc[i]
		if c == '"' {
			return i + 1, nil
		}
		if c == '\\' {
			i += 2
			continue
		}
		i++
	}
	return 0, errors.New("collections: unterminated JSON string")
}

// appendNormalizedJSONUTF8 copies raw into dst while replacing each invalid
// UTF-8 byte sequence individually with U+FFFD, matching Go's encoding/json
// unquoteBytes behavior (which does not collapse consecutive invalid bytes).
func appendNormalizedJSONUTF8(dst, raw []byte) []byte {
	for len(raw) > 0 {
		if raw[0] < utf8.RuneSelf {
			dst = append(dst, raw[0])
			raw = raw[1:]
			continue
		}
		r, size := utf8.DecodeRune(raw)
		if r == utf8.RuneError && size == 1 {
			dst = utf8.AppendRune(dst, utf8.RuneError)
			raw = raw[1:]
			continue
		}
		dst = append(dst, raw[:size]...)
		raw = raw[size:]
	}
	return dst
}

func appendUnescapedJSONString(dst, doc []byte, start, escPos int) ([]byte, int, error) {
	prefix := doc[start:escPos]
	if utf8.Valid(prefix) {
		dst = append(dst, prefix...)
	} else {
		dst = appendNormalizedJSONUTF8(dst, prefix)
	}
	i := escPos
	n := len(doc)
	for i < n {
		c := doc[i]
		if c == '"' {
			return dst, i + 1, nil
		}
		if c != '\\' {
			if c < 0x20 {
				return nil, 0, errors.New("collections: invalid control character in JSON string")
			}
			if c < utf8.RuneSelf {
				dst = append(dst, c)
				i++
				continue
			}
			r, size := utf8.DecodeRune(doc[i:])
			if r == utf8.RuneError && size == 1 {
				dst = utf8.AppendRune(dst, utf8.RuneError)
				i++
				continue
			}
			dst = append(dst, doc[i:i+size]...)
			i += size
			continue
		}
		i++
		if i >= n {
			return nil, 0, errors.New("collections: truncated JSON escape")
		}
		switch doc[i] {
		case '"', '\\', '/':
			dst = append(dst, doc[i])
			i++
		case 'b':
			dst = append(dst, '\b')
			i++
		case 'f':
			dst = append(dst, '\f')
			i++
		case 'n':
			dst = append(dst, '\n')
			i++
		case 'r':
			dst = append(dst, '\r')
			i++
		case 't':
			dst = append(dst, '\t')
			i++
		case 'u':
			if i+5 > n {
				return nil, 0, errors.New("collections: truncated JSON unicode escape")
			}
			r1, ok := parseHex4(doc[i+1 : i+5])
			if !ok {
				return nil, 0, errors.New("collections: invalid JSON unicode escape")
			}
			i += 5
			if utf16.IsSurrogate(r1) && i+6 <= n && doc[i] == '\\' && doc[i+1] == 'u' {
				if r2, ok2 := parseHex4(doc[i+2 : i+6]); ok2 {
					combined := utf16.DecodeRune(r1, r2)
					if combined != utf8.RuneError {
						dst = utf8.AppendRune(dst, combined)
						i += 6
						continue
					}
				}
			}
			dst = utf8.AppendRune(dst, r1)
		default:
			return nil, 0, errors.New("collections: invalid JSON escape sequence")
		}
	}
	return nil, 0, errors.New("collections: unterminated JSON string")
}

func parseHex4(b []byte) (rune, bool) {
	var v rune
	for i := 0; i < 4; i++ {
		c := b[i]
		var d rune
		switch {
		case c >= '0' && c <= '9':
			d = rune(c - '0')
		case c >= 'a' && c <= 'f':
			d = rune(c-'a') + 10
		case c >= 'A' && c <= 'F':
			d = rune(c-'A') + 10
		default:
			return 0, false
		}
		v = (v << 4) | d
	}
	return v, true
}

// --- Template-V1 projector ---

func (p *RowFieldProjector) cacheTemplate(id uint64, tpl *templateV1Template) {
	cold := p.ensureCold()
	if cold.templateByID == nil {
		cold.templateByID = make(map[uint64]*templateV1Template, 4)
	}
	cold.templateByID[id] = tpl
}

func (p *RowFieldProjector) lookupTemplate(id uint64) (*templateV1Template, error) {
	if p.cold != nil {
		if tpl, ok := p.cold.templateByID[id]; ok {
			return tpl, nil
		}
	}
	shared := p.shared
	if shared == nil {
		return nil, errTemplateV1MissingResolver
	}
	shared.mu.RLock()
	if tpl, ok := shared.templates[id]; ok {
		shared.mu.RUnlock()
		p.cacheTemplate(id, tpl)
		return tpl, nil
	}
	shared.mu.RUnlock()

	shared.mu.Lock()
	if tpl, ok := shared.templates[id]; ok {
		shared.mu.Unlock()
		p.cacheTemplate(id, tpl)
		return tpl, nil
	}
	var tpl *templateV1Template
	var err error
	if shared.nativeRead != nil {
		tpl, err = shared.nativeRead.lookupTemplateV1(id)
	} else if shared.templateResolver != nil {
		if shared.beginForegroundRead != nil {
			endRead := shared.beginForegroundRead()
			defer endRead()
		}
		tpl, err = shared.templateResolver.lookupTemplateV1(id)
	} else {
		shared.mu.Unlock()
		return nil, errTemplateV1MissingResolver
	}
	if err != nil {
		shared.mu.Unlock()
		return nil, err
	}
	if shared.templates == nil {
		shared.templates = make(map[uint64]*templateV1Template, 4)
	}
	shared.templates[id] = tpl
	shared.mu.Unlock()
	p.cacheTemplate(id, tpl)
	canLearnRowTpl := p.lazyCol != nil && p.lazyCol.rowTemplateID.Load() == 0
	var learnDC *DocumentConstraints
	if canLearnRowTpl && p.externalNativeRead != nil {
		extMeta := p.externalNativeRead.meta
		extOK := p.externalNativeRead.collection != nil &&
			p.externalNativeRead.collection.schema != nil &&
			p.externalNativeRead.collection.incarnation != 0 &&
			p.lazyCol.nativeIncarnation != 0 &&
			p.externalNativeRead.collection.incarnation == p.lazyCol.nativeIncarnation &&
			normalizedDocumentFormat(extMeta.Options.DocumentFormat) == DocumentFormatTemplateV1
		if extOK {
			if extMeta.Options.RowSchema != nil {
				canLearnRowTpl = true
			} else if dc := extMeta.Options.DocumentConstraints; dc != nil && dc.OrderedPrimaryKeyIDs && len(dc.Columns) > 0 {
				learnDC = dc
				canLearnRowTpl = true
			} else {
				canLearnRowTpl = false
			}
		} else {
			canLearnRowTpl = false
		}
	}
	if canLearnRowTpl {
		compiled, ok := p.lazyCol.compiledFastProjectionSchema()
		if ok && compiled != nil && len(tpl.fields) == len(compiled.sortedFields) {
			extMatch := p.externalNativeRead == nil
			if !extMatch {
				if learnDC != nil {
					extMatch = documentConstraintsEqual(learnDC, p.lazyCol.currentMeta().Options.DocumentConstraints)
				} else {
					extMatch = rowSchemaEqual(&compiled.schema, p.externalNativeRead.meta.Options.RowSchema)
				}
			}
			if extMatch {
				match := true
				for i, f := range compiled.sortedFields {
					if tpl.fields[i] != f {
						match = false
						break
					}
				}
				if match {
					p.lazyCol.storeRowTemplateID(id)
				}
			}
		}
	}
	return tpl, nil
}

func (p *RowFieldProjector) planForTemplate(templateID uint64, node *projectorPathNode) (*templateV1NodePlan, error) {
	key := templateV1PlanKey{templateID: templateID, node: node}
	if p.cold != nil {
		if node == p.root && templateID == p.cold.lastRootID && p.cold.lastRootPlan != nil {
			return p.cold.lastRootPlan, nil
		}
		if plan, ok := p.cold.templatePlans[key]; ok {
			if node == p.root {
				p.cold.lastRootID = templateID
				p.cold.lastRootPlan = plan
			}
			return plan, nil
		}
	}
	tpl, err := p.lookupTemplate(templateID)
	if err != nil {
		return nil, err
	}
	lastRelevant := -1
	var steps []templateV1PlanStep
	var slottedSteps []projSlottedStep
	for i, fieldName := range tpl.fields {
		var matchedChild *projectorPathNode
		for j := range node.children {
			if node.children[j].key == fieldName {
				matchedChild = node.children[j].child
				break
			}
		}
		if matchedChild != nil {
			if steps == nil {
				steps = make([]templateV1PlanStep, len(tpl.fields))
			}
			steps[i].child = matchedChild
			slottedSteps = append(slottedSteps, projSlottedStep{slotIdx: i, child: matchedChild})
			lastRelevant = i
		}
	}
	if lastRelevant >= 0 {
		steps = steps[:lastRelevant+1]
	}
	plan := &templateV1NodePlan{
		fieldCount:   len(tpl.fields),
		steps:        steps,
		slottedSteps: slottedSteps,
	}
	cold := p.ensureCold()
	if cold.templatePlans == nil {
		cold.templatePlans = make(map[templateV1PlanKey]*templateV1NodePlan, 4)
	}
	cold.templatePlans[key] = plan
	if node == p.root {
		cold.lastRootID = templateID
		cold.lastRootPlan = plan
	}
	return plan, nil
}

func (p *RowFieldProjector) extractTemplateV1(doc []byte, out []ProjectedScalar) (bool, error) {
	if p.numPaths == 0 {
		return true, nil
	}
	if hasTemplateV1Magic(doc, templateV1InputMagic) || hasTemplateV1Magic(doc, templateV1InsertDocumentMagic) {
		prepared, _, _, nextResolver, err := prepareTemplateV1InsertDocuments([][]byte{doc}, nil, false, false)
		if err != nil {
			return false, err
		}
		w := &rowFieldProjectorWithCold{
			proj: RowFieldProjector{
				format:                       p.format,
				numPaths:                     p.numPaths,
				root:                         p.root,
				normalizeExtendedJSONNumbers: p.normalizeExtendedJSONNumbers,
				shared: &sharedProjectorTemplateState{
					templates:        make(map[uint64]*templateV1Template, 4),
					templateResolver: nextResolver,
				},
			},
			cold: rowFieldProjectorCold{
				templateByID:  make(map[uint64]*templateV1Template, 4),
				templatePlans: make(map[templateV1PlanKey]*templateV1NodePlan, 4),
			},
		}
		w.proj.cold = &w.cold
		return w.proj.extractTemplateV1(prepared[0], out)
	}
	rootRef, err := parseTemplateV1StoredDocument(doc)
	if err != nil {
		return false, err
	}
	if rootRef.slotted && p.rowSchemaFastID != 0 && rootRef.templateID == p.rowSchemaFastID {
		if err := p.projExtractSlottedPlan(p.rowSchemaFastPlan, rootRef.values, rootRef.wide, out); err != nil {
			return false, err
		}
		return true, nil
	}
	if p.shared == nil {
		if err := p.ensureTemplateState(); err != nil {
			return false, err
		}
	}
	if rootRef.slotted {
		if err := p.projExtractSlottedObject(rootRef.templateID, rootRef.values, rootRef.wide, p.root, out); err != nil {
			return false, err
		}
		return true, nil
	}
	pos := 0
	if err := p.extractTemplateV1Object(rootRef.templateID, rootRef.values, &pos, p.root, out, false); err != nil {
		return false, err
	}
	return true, nil
}

func (p *RowFieldProjector) projExtractSlottedObject(templateID uint64, body []byte, wide bool, node *projectorPathNode, out []ProjectedScalar) error {
	plan, err := p.planForTemplate(templateID, node)
	if err != nil {
		return err
	}
	return p.projExtractSlottedPlan(plan, body, wide, out)
}

func (p *RowFieldProjector) projExtractSlottedPlan(plan *templateV1NodePlan, body []byte, wide bool, out []ProjectedScalar) error {
	if len(plan.slottedSteps) == 0 {
		return nil
	}
	nFields := plan.fieldCount
	table, fieldValues, err := td1sSplitSlottedBody(body, wide, nFields)
	if err != nil {
		return err
	}
	vLen := len(fieldValues)
	lastSlot := nFields - 1
	if !wide {
		for i := range plan.slottedSteps {
			step := plan.slottedSteps[i]
			slot := step.slotIdx
			start := 0
			if slot > 0 {
				off := (slot - 1) * 2
				start = int(binary.LittleEndian.Uint16(table[off : off+2]))
			}
			end := vLen
			if slot < lastSlot {
				off := slot * 2
				end = int(binary.LittleEndian.Uint16(table[off : off+2]))
			}
			if start > end || end > vLen {
				return errors.New("collections: malformed slotted template-v1 offset table")
			}
			pos := start
			if err := p.extractTemplateV1Value(fieldValues[:end], &pos, step.child, out, false); err != nil {
				return err
			}
		}
		return nil
	}
	for i := range plan.slottedSteps {
		step := plan.slottedSteps[i]
		start, end, err := td1sSlotRange(table, fieldValues, true, nFields, step.slotIdx)
		if err != nil {
			return err
		}
		pos := start
		if err := p.extractTemplateV1Value(fieldValues[:end], &pos, step.child, out, false); err != nil {
			return err
		}
	}
	return nil
}

func (p *RowFieldProjector) extractTemplateV1Object(templateID uint64, raw []byte, pos *int, node *projectorPathNode, out []ProjectedScalar, needAdvance bool) error {
	plan, err := p.planForTemplate(templateID, node)
	if err != nil {
		return err
	}
	nSteps := len(plan.steps)
	for i := 0; i < nSteps; i++ {
		child := plan.steps[i].child
		if child == nil {
			if err := p.skipTemplateV1ValueFast(raw, pos); err != nil {
				return err
			}
			continue
		}
		moreFields := needAdvance || i+1 < nSteps
		if err := p.extractTemplateV1Value(raw, pos, child, out, moreFields); err != nil {
			return err
		}
	}
	if needAdvance {
		for i := nSteps; i < plan.fieldCount; i++ {
			if err := p.skipTemplateV1ValueFast(raw, pos); err != nil {
				return err
			}
		}
	}
	return nil
}

func (p *RowFieldProjector) extractTemplateV1Value(raw []byte, pos *int, child *projectorPathNode, out []ProjectedScalar, needAdvance bool) error {
	if *pos >= len(raw) {
		return errors.New("collections: malformed template-v1 value")
	}
	kind := raw[*pos]
	*pos++
	switch kind {
	case templateV1KindNull:
		for _, slot := range child.slotIndices {
			out[slot] = ProjectedScalar{Kind: ProjectedScalarNull}
		}
		return nil
	case templateV1KindFalse:
		for _, slot := range child.slotIndices {
			out[slot] = ProjectedScalar{Kind: ProjectedScalarBool, Bool: false}
		}
		return nil
	case templateV1KindTrue:
		for _, slot := range child.slotIndices {
			out[slot] = ProjectedScalar{Kind: ProjectedScalarBool, Bool: true}
		}
		return nil
	case templateV1KindFloat64:
		if len(raw)-*pos < 8 {
			return errors.New("collections: malformed template-v1 number")
		}
		v := math.Float64frombits(binary.BigEndian.Uint64(raw[*pos:]))
		*pos += 8
		for _, slot := range child.slotIndices {
			out[slot] = ProjectedScalar{Kind: ProjectedScalarFloat64, Float64: v}
		}
		return nil
	case templateV1KindInt64:
		if len(raw)-*pos < 8 {
			return errors.New("collections: malformed template-v1 int64")
		}
		v := int64(binary.LittleEndian.Uint64(raw[*pos:]))
		*pos += 8
		for _, slot := range child.slotIndices {
			out[slot] = ProjectedScalar{Kind: ProjectedScalarInt64, Int64: v}
		}
		return nil
	case templateV1KindUint64:
		if len(raw)-*pos < 8 {
			return errors.New("collections: malformed template-v1 uint64")
		}
		u := binary.LittleEndian.Uint64(raw[*pos:])
		*pos += 8
		// Project exact int64 up to math.MaxInt64 and lossless ProjectedScalarUint64
		// above math.MaxInt64 so comparisons, grouping, and BSONOrderedV2 index
		// pushdown preserve full 64-bit unsigned precision without float64 rounding.
		var sc ProjectedScalar
		if u <= math.MaxInt64 {
			sc = ProjectedScalar{Kind: ProjectedScalarInt64, Int64: int64(u)}
		} else {
			sc = ProjectedScalar{Kind: ProjectedScalarUint64, Uint64: u}
		}
		for _, slot := range child.slotIndices {
			out[slot] = sc
		}
		return nil
	case templateV1KindBytes:
		var n uint64
		if *pos < len(raw) && raw[*pos] < 0x80 {
			n = uint64(raw[*pos])
			*pos++
		} else {
			var err error
			n, err = readTemplateV1Uvarint(raw, pos)
			if err != nil {
				return err
			}
		}
		if n > uint64(len(raw)-*pos) {
			return errors.New("collections: malformed template-v1 bytes")
		}
		binBytes := raw[*pos : *pos+int(n)]
		*pos += int(n)
		for _, slot := range child.slotIndices {
			out[slot] = ProjectedScalar{Kind: ProjectedScalarBytes, Bytes: binBytes}
		}
		return nil
	case templateV1KindJSONNumber:
		var n uint64
		if *pos < len(raw) && raw[*pos] < 0x80 {
			n = uint64(raw[*pos])
			*pos++
		} else {
			var err error
			n, err = readTemplateV1Uvarint(raw, pos)
			if err != nil {
				return err
			}
		}
		if n > uint64(len(raw)-*pos) {
			return errors.New("collections: malformed template-v1 JSON number")
		}
		numBytes := raw[*pos : *pos+int(n)]
		*pos += int(n)
		if len(child.slotIndices) > 0 {
			sc, err := parseProjectedNumberBytes(numBytes)
			if err != nil {
				return err
			}
			for _, slot := range child.slotIndices {
				out[slot] = sc
			}
		}
		return nil
	case templateV1KindString:
		var n uint64
		if *pos < len(raw) && raw[*pos] < 0x80 {
			n = uint64(raw[*pos])
			*pos++
		} else {
			var err error
			n, err = readTemplateV1Uvarint(raw, pos)
			if err != nil {
				return err
			}
		}
		if n > uint64(len(raw)-*pos) {
			return errors.New("collections: malformed template-v1 string")
		}
		strBytes := raw[*pos : *pos+int(n)]
		*pos += int(n)
		for _, slot := range child.slotIndices {
			out[slot] = ProjectedScalar{Kind: ProjectedScalarString, Bytes: strBytes}
		}
		return nil
	case templateV1KindArray:
		for _, slot := range child.slotIndices {
			out[slot] = ProjectedScalar{Kind: ProjectedScalarOther}
		}
		if !needAdvance {
			return nil
		}
		count, err := readTemplateV1Uvarint(raw, pos)
		if err != nil {
			return err
		}
		if err := validateTemplateV1ArrayCount(raw, pos, count); err != nil {
			return err
		}
		for i := uint64(0); i < count; i++ {
			if err := p.skipTemplateV1ValueFast(raw, pos); err != nil {
				return err
			}
		}
		return nil
	case templateV1KindObject:
		id, err := readTemplateV1TemplateID(raw, pos)
		if err != nil {
			return fmt.Errorf("collections: malformed template-v1 object: %w", err)
		}
		valScalar := ProjectedScalar{Kind: ProjectedScalarOther}
		if p.normalizeExtendedJSONNumbers && len(child.slotIndices) > 0 {
			tpl, tplErr := p.lookupTemplate(id)
			if tplErr != nil {
				return tplErr
			}
			if len(tpl.fields) == 1 && isExtendedJSONNumberField(tpl.fields[0]) {
				if sc, ok := parseTemplateV1ExtendedNumericField(tpl.fields[0], raw[*pos:]); ok {
					valScalar = sc
				}
			}
		}
		for _, slot := range child.slotIndices {
			out[slot] = valScalar
		}
		if len(child.children) > 0 {
			return p.extractTemplateV1Object(id, raw, pos, child, out, needAdvance)
		}
		if !needAdvance {
			return nil
		}
		tpl, err := p.lookupTemplate(id)
		if err != nil {
			return err
		}
		for range tpl.fields {
			if err := p.skipTemplateV1ValueFast(raw, pos); err != nil {
				return err
			}
		}
		return nil
	case templateV1KindSlottedObject:
		ref, err := td1sReadStoredSlottedObject(raw, pos)
		if err != nil {
			return err
		}
		valScalar := ProjectedScalar{Kind: ProjectedScalarOther}
		if p.normalizeExtendedJSONNumbers && len(child.slotIndices) > 0 {
			tpl, tplErr := p.lookupTemplate(ref.templateID)
			if tplErr != nil {
				return tplErr
			}
			if len(tpl.fields) == 1 && isExtendedJSONNumberField(tpl.fields[0]) {
				_, fieldValues, splitErr := td1sSplitSlottedBody(ref.values, ref.wide, 1)
				if splitErr != nil {
					return splitErr
				}
				if sc, ok := parseTemplateV1ExtendedNumericField(tpl.fields[0], fieldValues); ok {
					valScalar = sc
				}
			}
		}
		for _, slot := range child.slotIndices {
			out[slot] = valScalar
		}
		if len(child.children) > 0 {
			return p.projExtractSlottedObject(ref.templateID, ref.values, ref.wide, child, out)
		}
		return nil
	default:
		return fmt.Errorf("collections: unknown template-v1 value kind %d", kind)
	}
}

func (p *RowFieldProjector) skipTemplateV1ValueFast(raw []byte, pos *int) error {
	if *pos >= len(raw) {
		return errors.New("collections: malformed template-v1 value")
	}
	kind := raw[*pos]
	*pos++
	switch kind {
	case templateV1KindNull, templateV1KindFalse, templateV1KindTrue:
		return nil
	case templateV1KindFloat64, templateV1KindInt64, templateV1KindUint64:
		if len(raw)-*pos < 8 {
			return errors.New("collections: malformed template-v1 number")
		}
		*pos += 8
		return nil
	case templateV1KindString, templateV1KindJSONNumber, templateV1KindBytes:
		if *pos < len(raw) && raw[*pos] < 0x80 {
			n := int(raw[*pos])
			next := *pos + 1 + n
			if next > len(raw) {
				return errors.New("collections: malformed template-v1 value")
			}
			*pos = next
			return nil
		}
		n, err := readTemplateV1Uvarint(raw, pos)
		if err != nil {
			return err
		}
		if n > uint64(len(raw)-*pos) {
			return errors.New("collections: malformed template-v1 value")
		}
		*pos += int(n)
		return nil
	case templateV1KindArray:
		count, err := readTemplateV1Uvarint(raw, pos)
		if err != nil {
			return err
		}
		if err := validateTemplateV1ArrayCount(raw, pos, count); err != nil {
			return err
		}
		for i := uint64(0); i < count; i++ {
			if err := p.skipTemplateV1ValueFast(raw, pos); err != nil {
				return err
			}
		}
		return nil
	case templateV1KindObject:
		id, err := readTemplateV1TemplateID(raw, pos)
		if err != nil {
			return fmt.Errorf("collections: malformed template-v1 object: %w", err)
		}
		tpl, err := p.lookupTemplate(id)
		if err != nil {
			return err
		}
		for range tpl.fields {
			if err := p.skipTemplateV1ValueFast(raw, pos); err != nil {
				return err
			}
		}
		return nil
	case templateV1KindSlottedObject:
		if _, err := td1sReadStoredSlottedObject(raw, pos); err != nil {
			return err
		}
		return nil
	default:
		return fmt.Errorf("collections: unknown template-v1 value kind %d", kind)
	}
}

// --- BSON projector ---

func (p *RowFieldProjector) extractBSON(doc []byte, out []ProjectedScalar) (bool, error) {
	if p.numPaths == 0 {
		return true, nil
	}
	if err := p.scanBSONObject(doc, p.root, out); err != nil {
		return false, err
	}
	return true, nil
}

func (p *RowFieldProjector) scanBSONObject(doc []byte, node *projectorPathNode, out []ProjectedScalar) error {
	if len(doc) < 5 {
		return errors.New("collections: malformed BSON document")
	}
	docLen := int(int32(binary.LittleEndian.Uint32(doc[:4])))
	if docLen < 5 || docLen > len(doc) || doc[docLen-1] != 0 {
		return errors.New("collections: malformed BSON document")
	}
	rem := doc[4 : docLen-1]
	remaining := node.totalSlots
	for len(rem) > 0 && remaining > 0 {
		elemType, key, val, next, ok := readBSONElementFast(rem)
		if !ok {
			return errors.New("collections: malformed BSON element")
		}
		rem = next
		var child *projectorPathNode
		for i := range node.children {
			edge := &node.children[i]
			if len(edge.keyBytes) == len(key) && bytes.Equal(edge.keyBytes, key) {
				child = edge.child
				break
			}
		}
		if child == nil {
			continue
		}
		var sc ProjectedScalar
		switch bson.Type(elemType) {
		case bson.TypeString:
			if len(val) < 5 || val[len(val)-1] != 0 {
				return errors.New("collections: malformed BSON string")
			}
			sc = ProjectedScalar{Kind: ProjectedScalarString, Bytes: val[4 : len(val)-1]}
		case bson.TypeInt32:
			sc = ProjectedScalar{Kind: ProjectedScalarInt64, Int64: int64(int32(binary.LittleEndian.Uint32(val)))}
		case bson.TypeInt64:
			sc = ProjectedScalar{Kind: ProjectedScalarInt64, Int64: int64(binary.LittleEndian.Uint64(val))}
		case bson.TypeDouble:
			sc = ProjectedScalar{Kind: ProjectedScalarFloat64, Float64: math.Float64frombits(binary.LittleEndian.Uint64(val))}
		case bson.TypeDecimal128:
			sc = ProjectedScalar{Kind: ProjectedScalarOther}
			if len(val) == 16 {
				l := binary.LittleEndian.Uint64(val[:8])
				h := binary.LittleEndian.Uint64(val[8:16])
				d := bson.NewDecimal128(h, l)
				if u, err := strconv.ParseUint(d.String(), 10, 64); err == nil && u > math.MaxInt64 {
					sc = ProjectedScalar{Kind: ProjectedScalarUint64, Uint64: u}
				}
			}
		case bson.TypeBoolean:
			sc = ProjectedScalar{Kind: ProjectedScalarBool, Bool: val[0] != 0}
		case bson.TypeNull:
			sc = ProjectedScalar{Kind: ProjectedScalarNull}
		default:
			sc = ProjectedScalar{Kind: ProjectedScalarOther}
		}

		// Top-level leaves agree with BSON lookup and secondary index extraction.
		// Keep the existing overwrite behavior for nested paths and mixed parents.
		for _, slot := range child.slotIndices {
			if out[slot].Kind == ProjectedScalarMissing {
				remaining--
			} else if node == p.root && len(child.children) == 0 {
				continue
			}
			out[slot] = sc
		}
		if bson.Type(elemType) == bson.TypeEmbeddedDocument && len(child.children) > 0 {
			if err := p.scanBSONObject(val, child, out); err != nil {
				return err
			}
			remaining -= child.totalSlots - len(child.slotIndices)
		}
	}
	return nil
}

func parseExtendedJSONNumericScalar(field, raw string) (ProjectedScalar, bool) {
	switch field {
	case "$numberInt", "$numberLong":
		v, err := parseJSONInt64IndexValue(raw)
		if err != nil {
			return ProjectedScalar{}, false
		}
		return ProjectedScalar{Kind: ProjectedScalarInt64, Int64: v}, true
	case "$numberDouble":
		f, err := parseJSONDoubleIndexValue(raw)
		if err != nil {
			return ProjectedScalar{}, false
		}
		if f == 0 {
			f = 0
		}
		return ProjectedScalar{Kind: ProjectedScalarFloat64, Float64: f}, true
	default:
		return ProjectedScalar{}, false
	}
}

func (p *RowFieldProjector) tryParseJSONExtendedNumericObject(doc []byte, pos int) (ProjectedScalar, int, bool) {
	n := len(doc)
	if pos >= n || doc[pos] != '{' {
		return ProjectedScalar{}, 0, false
	}
	i := skipJSONWhitespace(doc, pos+1)
	if i >= n || doc[i] != '"' {
		return ProjectedScalar{}, 0, false
	}
	keyBytes, next, err := p.scanJSONKey(doc, i)
	if err != nil {
		return ProjectedScalar{}, 0, false
	}
	var field string
	switch {
	case bytes.Equal(keyBytes, []byte("$numberInt")):
		field = "$numberInt"
	case bytes.Equal(keyBytes, []byte("$numberLong")):
		field = "$numberLong"
	case bytes.Equal(keyBytes, []byte("$numberDouble")):
		field = "$numberDouble"
	default:
		return ProjectedScalar{}, 0, false
	}
	i = skipJSONWhitespace(doc, next)
	if i >= n || doc[i] != ':' {
		return ProjectedScalar{}, 0, false
	}
	i = skipJSONWhitespace(doc, i+1)
	if i >= n || doc[i] != '"' {
		return ProjectedScalar{}, 0, false
	}
	strVal, valNext, err := p.parseJSONScalar(doc, i, false)
	if err != nil || strVal.Kind != ProjectedScalarString {
		return ProjectedScalar{}, 0, false
	}
	i = skipJSONWhitespace(doc, valNext)
	if i >= n || doc[i] != '}' {
		return ProjectedScalar{}, 0, false
	}
	sc, ok := parseExtendedJSONNumericScalar(field, string(strVal.Bytes))
	if !ok {
		return ProjectedScalar{}, 0, false
	}
	return sc, i + 1, true
}

func parseTemplateV1ExtendedNumericField(field string, raw []byte) (ProjectedScalar, bool) {
	if len(raw) == 0 || raw[0] != templateV1KindString {
		return ProjectedScalar{}, false
	}
	pos := 1
	n, err := readTemplateV1Uvarint(raw, &pos)
	if err != nil || n > uint64(len(raw)-pos) {
		return ProjectedScalar{}, false
	}
	return parseExtendedJSONNumericScalar(field, string(raw[pos:pos+int(n)]))
}

// RowSchemaFastProjection is a stateless, goroutine-safe projection over a
// warm ENGINE = row collection's canonical TD1D (unslotted) and TD1S (slotted)
// records.
type RowSchemaFastProjection struct {
	RowTemplateID uint64
	FieldCount    int
	SlotIndices   []int
	Schema        *RowSchema
	cachedSchema  *RowSchema // private ref for DocumentConstraints cache so callers cannot mutate shared state
}

// MatchesSchema reports whether p was compiled against a RowSchema matching
// schema, checking fast pointer equality before falling back to structural
// equality when a caller holds a separate copy of the same schema.
func (p *RowSchemaFastProjection) MatchesSchema(schema *RowSchema) bool {
	if p == nil || schema == nil {
		return false
	}
	ref := p.Schema
	if ref == nil {
		ref = p.cachedSchema
	}
	if ref == nil {
		return false
	}
	return ref == schema || rowSchemaEqual(ref, schema)
}

const compiledDocConstraintsCacheSlots = 64

type compiledDocConstraintsEntry struct {
	dc       DocumentConstraints
	compiled *compiledRowSchema
}

var compiledDocConstraintsCache [compiledDocConstraintsCacheSlots]atomic.Pointer[compiledDocConstraintsEntry]

func docConstraintsHash(dc *DocumentConstraints) uint64 {
	var h uint64 = 14695981039346656037
	if dc.OrderedPrimaryKeyIDs {
		h = fnv64aAddByte(h, 1)
	} else {
		h = fnv64aAddByte(h, 0)
	}
	for i := range dc.Columns {
		col := &dc.Columns[i]
		h = fnv64aAddString(h, col.Name)
		h = fnv64aAddString(h, string(col.Type))
		h = fnv64aAddString(h, col.DeclaredType)
		var flags byte
		if col.FoldName {
			flags |= 1 << 0
		}
		if col.NotNull {
			flags |= 1 << 1
		}
		if col.PrimaryKey {
			flags |= 1 << 2
		}
		if col.AutoIncrement {
			flags |= 1 << 3
		}
		h = fnv64aAddByte(h, flags)
		if col.DefaultExpr != "" {
			h = fnv64aAddString(h, col.DefaultExpr)
		}
	}
	return h
}

func compileDocConstraintsCached(dc *DocumentConstraints) (*compiledRowSchema, bool) {
	if dc == nil || !dc.OrderedPrimaryKeyIDs || len(dc.Columns) == 0 {
		return nil, false
	}
	slot := docConstraintsHash(dc) & (compiledDocConstraintsCacheSlots - 1)
	if cached := compiledDocConstraintsCache[slot].Load(); cached != nil && documentConstraintsEqual(&cached.dc, dc) {
		return cached.compiled, true
	}
	cols := make([]RowColumnDef, len(dc.Columns))
	for i := range dc.Columns {
		cols[i] = dc.Columns[i].ToRowColumnDef()
	}
	compiled, err := compileRowSchema(&RowSchema{
		Columns:              cols,
		OrderedPrimaryKeyIDs: dc.OrderedPrimaryKeyIDs,
	})
	if err != nil {
		return nil, false
	}
	entry := &compiledDocConstraintsEntry{
		dc:       *copyDocumentConstraints(dc),
		compiled: compiled,
	}
	compiledDocConstraintsCache[slot].Store(entry)
	return compiled, true
}

func (c *Collection) compiledFastProjectionSchema() (*compiledRowSchema, bool) {
	meta := c.currentMeta()
	if normalizedDocumentFormat(meta.Options.DocumentFormat) != DocumentFormatTemplateV1 {
		return nil, false
	}
	if meta.Options.RowSchema != nil {
		compiled, err := c.compiledRowSchema()
		if err != nil || compiled == nil {
			return nil, false
		}
		return compiled, true
	}
	if dc := meta.Options.DocumentConstraints; dc != nil && dc.OrderedPrimaryKeyIDs && len(dc.Columns) > 0 {
		return compileDocConstraintsCached(dc)
	}
	return nil, false
}

func isSafeDocConstraintFastProjName(name string) bool {
	return strings.IndexByte(name, '.') < 0 && strings.IndexByte(name, '\\') < 0
}

func isSafeDocConstraintFastProjCol(col RowColumnDef) bool {
	if !isSafeDocConstraintFastProjName(col.Name) {
		return false
	}
	if strings.EqualFold(col.DeclaredType, "JSON") || strings.EqualFold(col.DeclaredType, "JSONB") {
		return false
	}
	// Restrict DocumentConstraints fast projection to lossless template-v1 scalar
	// encodings so callers without query.Kind coercion (e.g., sql/pk_fastpath.go)
	// never observe base64 strings for RowColBytes or int64 for RowColUint64/Float64.
	switch col.Type {
	case RowColInt64, RowColBool, RowColString:
		return true
	default:
		return false
	}
}

func (c *Collection) buildRowSchemaFastProjectionWithCompiled(rowTplID uint64, compiled *compiledRowSchema, schema *RowSchema, isDocConstraints bool, colNames []string, slotBuf []int) (RowSchemaFastProjection, bool) {
	var slots []int
	if cap(slotBuf) >= len(colNames) {
		slots = slotBuf[:len(colNames)]
	} else {
		slots = make([]int, len(colNames))
	}
	for i, name := range colNames {
		if isDocConstraints && !isSafeDocConstraintFastProjName(name) {
			return RowSchemaFastProjection{}, false
		}
		colIdx, ok := compiled.colByName[name]
		if !ok {
			return RowSchemaFastProjection{}, false
		}
		colDef := schema.Columns[colIdx]
		if isDocConstraints {
			if !isSafeDocConstraintFastProjCol(colDef) {
				return RowSchemaFastProjection{}, false
			}
		} else {
			switch colDef.Type {
			case RowColInt64, RowColUint64, RowColFloat64, RowColBool, RowColString, RowColBytes:
			default:
				return RowSchemaFastProjection{}, false
			}
		}
		slots[i] = compiled.colToSorted[colIdx]
	}
	fp := RowSchemaFastProjection{
		RowTemplateID: rowTplID,
		FieldCount:    len(compiled.sortedFields),
		SlotIndices:   slots,
	}
	if isDocConstraints {
		fp.cachedSchema = schema
	} else {
		fp.Schema = schema
	}
	return fp, true
}

func (c *Collection) buildRowSchemaFastProjectionWithSchema(rowTplID uint64, schema *RowSchema, colNames []string, slotBuf []int) (RowSchemaFastProjection, bool) {
	compiled, err := c.compiledRowSchema()
	if err != nil || compiled == nil {
		return RowSchemaFastProjection{}, false
	}
	return c.buildRowSchemaFastProjectionWithCompiled(rowTplID, compiled, schema, false, colNames, slotBuf)
}

func (c *Collection) loadRowTemplateID() uint64 {
	if tid := c.rowTemplateID.Load(); tid != 0 {
		return tid
	}
	if rtc := c.rowTemplateCache; rtc != nil {
		if tid := rtc.rowTemplateID.Load(); tid != 0 {
			c.rowTemplateID.Store(tid)
			return tid
		}
	}
	return 0
}

// BuildRowSchemaFastProjection compiles a zero-allocation stateless fast
// projection for top-level non-JSON RowSchema columns when the collection's
// canonical rowTemplateID is warm (without requiring OrderedPrimaryKeyIDs).
// slotBuf is used as backing storage for SlotIndices when cap(slotBuf) >= len(colNames).
func (c *Collection) BuildRowSchemaFastProjection(colNames []string, slotBuf []int) (RowSchemaFastProjection, bool) {
	if c == nil || len(colNames) == 0 {
		return RowSchemaFastProjection{}, false
	}
	rowTplID := c.rowTemplateID.Load()
	if rowTplID == 0 {
		return RowSchemaFastProjection{}, false
	}
	meta := c.currentMeta()
	schema := meta.Options.RowSchema
	if schema == nil || normalizedDocumentFormat(meta.Options.DocumentFormat) != DocumentFormatTemplateV1 {
		return RowSchemaFastProjection{}, false
	}
	return c.buildRowSchemaFastProjectionWithSchema(rowTplID, schema, colNames, slotBuf)
}

// BuildRowSchemaFastProjectionWithPK compiles a zero-allocation stateless fast
// projection for top-level non-JSON RowSchema columns when the collection's
// canonical rowTemplateID is warm and OrderedPrimaryKeyIDs is enabled.
// slotBuf is used as backing storage for SlotIndices when cap(slotBuf) >= len(colNames).
func (c *Collection) BuildRowSchemaFastProjectionWithPK(colNames []string, slotBuf []int) (RowSchemaFastProjection, RowColumnDef, bool) {
	if c == nil || len(colNames) == 0 {
		return RowSchemaFastProjection{}, RowColumnDef{}, false
	}
	rowTplID := c.rowTemplateID.Load()
	if rowTplID == 0 {
		return RowSchemaFastProjection{}, RowColumnDef{}, false
	}
	meta := c.currentMeta()
	schema := meta.Options.RowSchema
	if schema == nil || !schema.OrderedPrimaryKeyIDs || normalizedDocumentFormat(meta.Options.DocumentFormat) != DocumentFormatTemplateV1 {
		return RowSchemaFastProjection{}, RowColumnDef{}, false
	}
	var pkCol RowColumnDef
	hasPK := false
	for i := range schema.Columns {
		col := schema.Columns[i]
		if col.PrimaryKey && col.Name != "" && col.Name != "_id" {
			pkCol = col
			hasPK = true
			break
		}
	}
	if !hasPK {
		return RowSchemaFastProjection{}, RowColumnDef{}, false
	}
	fp, ok := c.buildRowSchemaFastProjectionWithSchema(rowTplID, schema, colNames, slotBuf)
	if !ok {
		return RowSchemaFastProjection{}, RowColumnDef{}, false
	}
	return fp, pkCol, true
}

// BuildDirectPKFastProjection compiles a zero-allocation stateless fast
// projection for single-row direct PK point lookups on template-v1 collections
// declaring either RowSchema or DocumentConstraints{OrderedPrimaryKeyIDs: true}.
// Kept separate from BuildRowSchemaFastProjection so non-transactional range
// scan callers (e.g., sql/pk_fastpath.go) stay strictly RowSchema-only.
func (c *Collection) BuildDirectPKFastProjection(colNames []string, slotBuf []int) (RowSchemaFastProjection, bool) {
	if c == nil || len(colNames) == 0 {
		return RowSchemaFastProjection{}, false
	}
	rowTplID := c.loadRowTemplateID()
	if rowTplID == 0 {
		return RowSchemaFastProjection{}, false
	}
	meta := c.currentMeta()
	if normalizedDocumentFormat(meta.Options.DocumentFormat) != DocumentFormatTemplateV1 {
		return RowSchemaFastProjection{}, false
	}
	if schema := meta.Options.RowSchema; schema != nil {
		return c.buildRowSchemaFastProjectionWithSchema(rowTplID, schema, colNames, slotBuf)
	}
	if dc := meta.Options.DocumentConstraints; dc != nil && dc.OrderedPrimaryKeyIDs && len(dc.Columns) > 0 {
		compiled, ok := compileDocConstraintsCached(dc)
		if !ok {
			return RowSchemaFastProjection{}, false
		}
		return c.buildRowSchemaFastProjectionWithCompiled(rowTplID, compiled, &compiled.schema, true, colNames, slotBuf)
	}
	return RowSchemaFastProjection{}, false
}

// BuildDirectPKFastProjectionWithPK is the OrderedPrimaryKeyIDs variant of
// BuildDirectPKFastProjection for single-row direct PK point lookups.
// Kept separate from BuildRowSchemaFastProjectionWithPK so non-transactional
// range scan callers (e.g., sql/pk_fastpath.go) stay strictly RowSchema-only.
func (c *Collection) BuildDirectPKFastProjectionWithPK(colNames []string, slotBuf []int) (RowSchemaFastProjection, RowColumnDef, bool) {
	if c == nil || len(colNames) == 0 {
		return RowSchemaFastProjection{}, RowColumnDef{}, false
	}
	rowTplID := c.loadRowTemplateID()
	if rowTplID == 0 {
		return RowSchemaFastProjection{}, RowColumnDef{}, false
	}
	meta := c.currentMeta()
	if normalizedDocumentFormat(meta.Options.DocumentFormat) != DocumentFormatTemplateV1 {
		return RowSchemaFastProjection{}, RowColumnDef{}, false
	}
	var (
		compiled         *compiledRowSchema
		schema           *RowSchema
		isDocConstraints bool
	)
	if rs := meta.Options.RowSchema; rs != nil {
		if !rs.OrderedPrimaryKeyIDs {
			return RowSchemaFastProjection{}, RowColumnDef{}, false
		}
		var err error
		compiled, err = c.compiledRowSchema()
		if err != nil || compiled == nil {
			return RowSchemaFastProjection{}, RowColumnDef{}, false
		}
		schema = rs
	} else if dc := meta.Options.DocumentConstraints; dc != nil && dc.OrderedPrimaryKeyIDs && len(dc.Columns) > 0 {
		var ok bool
		compiled, ok = compileDocConstraintsCached(dc)
		if !ok {
			return RowSchemaFastProjection{}, RowColumnDef{}, false
		}
		schema = &compiled.schema
		isDocConstraints = true
	} else {
		return RowSchemaFastProjection{}, RowColumnDef{}, false
	}
	var pkCol RowColumnDef
	hasPK := false
	for i := range schema.Columns {
		col := schema.Columns[i]
		if col.PrimaryKey && col.Name != "" && col.Name != "_id" {
			pkCol = col
			hasPK = true
			break
		}
	}
	if !hasPK {
		return RowSchemaFastProjection{}, RowColumnDef{}, false
	}
	if isDocConstraints && !isSafeDocConstraintFastProjName(pkCol.Name) {
		return RowSchemaFastProjection{}, RowColumnDef{}, false
	}
	fp, ok := c.buildRowSchemaFastProjectionWithCompiled(rowTplID, compiled, schema, isDocConstraints, colNames, slotBuf)
	if !ok {
		return RowSchemaFastProjection{}, RowColumnDef{}, false
	}
	return fp, pkCol, true
}

// Extract decodes the projected TD1D (unslotted) or TD1S (slotted) slots from
// doc directly into out[:len(p.SlotIndices)] without clearing out or mutating p.
// Returns (true, nil) on canonical template hit, (false, nil) when doc uses a
// different template or non-scalar value (caller should fall back to
// RowFieldProjector), or (false, err) on malformed record.
func (p *RowSchemaFastProjection) Extract(doc []byte, out []ProjectedScalar) (bool, error) {
	if len(out) < len(p.SlotIndices) {
		return false, fmt.Errorf("collections: fast projection output slice length %d < %d", len(out), len(p.SlotIndices))
	}
	if hasTemplateV1Magic(doc, templateV1InputMagic) || hasTemplateV1Magic(doc, templateV1InsertDocumentMagic) {
		return false, nil
	}
	rootRef, err := parseTemplateV1StoredDocument(doc)
	if err != nil {
		return false, err
	}
	if rootRef.templateID != p.RowTemplateID {
		return false, nil
	}
	if !rootRef.slotted {
		return p.extractUnslotted(rootRef.values, out)
	}
	nFields := p.FieldCount
	table, fieldValues, err := td1sSplitSlottedBody(rootRef.values, rootRef.wide, nFields)
	if err != nil {
		return false, err
	}
	vLen := len(fieldValues)
	lastSlot := nFields - 1
	if !rootRef.wide {
		for i, slot := range p.SlotIndices {
			start := 0
			if slot > 0 {
				off := (slot - 1) * 2
				start = int(binary.LittleEndian.Uint16(table[off : off+2]))
			}
			end := vLen
			if slot < lastSlot {
				off := slot * 2
				end = int(binary.LittleEndian.Uint16(table[off : off+2]))
			}
			if start > end || end > vLen {
				return false, errors.New("collections: malformed slotted template-v1 offset table")
			}
			ok, derr := decodeTD1SScalarLeaf(fieldValues[start:end], &out[i])
			if derr != nil {
				return false, derr
			}
			if !ok {
				return false, nil
			}
		}
		return true, nil
	}
	for i, slot := range p.SlotIndices {
		start, end, serr := td1sSlotRange(table, fieldValues, true, nFields, slot)
		if serr != nil {
			return false, serr
		}
		ok, derr := decodeTD1SScalarLeaf(fieldValues[start:end], &out[i])
		if derr != nil {
			return false, derr
		}
		if !ok {
			return false, nil
		}
	}
	return true, nil
}

func (p *RowSchemaFastProjection) extractUnslotted(values []byte, out []ProjectedScalar) (bool, error) {
	nFields := p.FieldCount
	if nFields < 0 {
		return false, errors.New("collections: malformed template-v1 field count")
	}
	var wantMask uint64
	useMask := nFields <= 64
	for _, slot := range p.SlotIndices {
		if slot < 0 || slot >= nFields {
			return false, errors.New("collections: malformed template-v1 slot index")
		}
		if useMask {
			wantMask |= uint64(1) << uint(slot)
		}
	}
	pos := 0
	for slot := 0; slot < nFields; slot++ {
		wanted := false
		if useMask {
			wanted = (wantMask & (uint64(1) << uint(slot))) != 0
		} else {
			for _, s := range p.SlotIndices {
				if s == slot {
					wanted = true
					break
				}
			}
		}
		if wanted {
			var sc ProjectedScalar
			ok, derr := decodeTD1DScalarAt(values, &pos, &sc)
			if derr != nil {
				return false, derr
			}
			if !ok {
				return false, nil
			}
			for i, s := range p.SlotIndices {
				if s == slot {
					out[i] = sc
				}
			}
		} else {
			if serr := skipTemplateV1Value(values, &pos, nil); serr != nil {
				if strings.Contains(serr.Error(), "cannot skip template-v1 object without resolver") {
					return false, nil
				}
				return false, serr
			}
		}
	}
	if pos != len(values) {
		return false, errors.New("collections: malformed template-v1 trailing bytes")
	}
	return true, nil
}

func decodeTD1DScalarAt(raw []byte, pos *int, dst *ProjectedScalar) (bool, error) {
	if *pos >= len(raw) {
		return false, errors.New("collections: malformed template-v1 value")
	}
	kind := raw[*pos]
	*pos++
	switch kind {
	case templateV1KindNull:
		*dst = ProjectedScalar{Kind: ProjectedScalarNull}
		return true, nil
	case templateV1KindFalse:
		*dst = ProjectedScalar{Kind: ProjectedScalarBool, Bool: false}
		return true, nil
	case templateV1KindTrue:
		*dst = ProjectedScalar{Kind: ProjectedScalarBool, Bool: true}
		return true, nil
	case templateV1KindInt64:
		if len(raw)-*pos < 8 {
			return false, errors.New("collections: malformed template-v1 int64")
		}
		v := int64(binary.LittleEndian.Uint64(raw[*pos : *pos+8]))
		*pos += 8
		*dst = ProjectedScalar{Kind: ProjectedScalarInt64, Int64: v}
		return true, nil
	case templateV1KindUint64:
		if len(raw)-*pos < 8 {
			return false, errors.New("collections: malformed template-v1 uint64")
		}
		u := binary.LittleEndian.Uint64(raw[*pos : *pos+8])
		*pos += 8
		if u <= math.MaxInt64 {
			*dst = ProjectedScalar{Kind: ProjectedScalarInt64, Int64: int64(u)}
		} else {
			*dst = ProjectedScalar{Kind: ProjectedScalarUint64, Uint64: u}
		}
		return true, nil
	case templateV1KindFloat64:
		if len(raw)-*pos < 8 {
			return false, errors.New("collections: malformed template-v1 number")
		}
		f := math.Float64frombits(binary.BigEndian.Uint64(raw[*pos : *pos+8]))
		*pos += 8
		*dst = ProjectedScalar{Kind: ProjectedScalarFloat64, Float64: f}
		return true, nil
	case templateV1KindString:
		var n uint64
		if *pos < len(raw) && raw[*pos] < 0x80 {
			n = uint64(raw[*pos])
			*pos++
		} else {
			var err error
			n, err = readTemplateV1Uvarint(raw, pos)
			if err != nil {
				return false, err
			}
		}
		if n > uint64(len(raw)-*pos) {
			return false, errors.New("collections: malformed template-v1 string")
		}
		start := *pos
		*pos += int(n)
		*dst = ProjectedScalar{Kind: ProjectedScalarString, Bytes: raw[start:*pos]}
		return true, nil
	case templateV1KindBytes:
		var n uint64
		if *pos < len(raw) && raw[*pos] < 0x80 {
			n = uint64(raw[*pos])
			*pos++
		} else {
			var err error
			n, err = readTemplateV1Uvarint(raw, pos)
			if err != nil {
				return false, err
			}
		}
		if n > uint64(len(raw)-*pos) {
			return false, errors.New("collections: malformed template-v1 bytes")
		}
		start := *pos
		*pos += int(n)
		*dst = ProjectedScalar{Kind: ProjectedScalarBytes, Bytes: raw[start:*pos]}
		return true, nil
	case templateV1KindJSONNumber:
		var n uint64
		if *pos < len(raw) && raw[*pos] < 0x80 {
			n = uint64(raw[*pos])
			*pos++
		} else {
			var err error
			n, err = readTemplateV1Uvarint(raw, pos)
			if err != nil {
				return false, err
			}
		}
		if n > uint64(len(raw)-*pos) {
			return false, errors.New("collections: malformed template-v1 JSON number")
		}
		start := *pos
		*pos += int(n)
		sc, err := parseProjectedNumberBytes(raw[start:*pos])
		if err != nil {
			return false, err
		}
		*dst = sc
		return true, nil
	case templateV1KindArray, templateV1KindObject, templateV1KindSlottedObject:
		return false, nil
	default:
		return false, fmt.Errorf("collections: unknown template-v1 value kind %d", kind)
	}
}

func decodeTD1SScalarLeaf(raw []byte, dst *ProjectedScalar) (bool, error) {
	if len(raw) == 0 {
		return false, errors.New("collections: malformed template-v1 value")
	}
	switch raw[0] {
	case templateV1KindNull:
		dst.Kind = ProjectedScalarNull
		return true, nil
	case templateV1KindFalse:
		dst.Kind = ProjectedScalarBool
		dst.Bool = false
		return true, nil
	case templateV1KindTrue:
		dst.Kind = ProjectedScalarBool
		dst.Bool = true
		return true, nil
	case templateV1KindInt64:
		if len(raw) < 9 {
			return false, errors.New("collections: malformed template-v1 int64")
		}
		dst.Kind = ProjectedScalarInt64
		dst.Int64 = int64(binary.LittleEndian.Uint64(raw[1:9]))
		return true, nil
	case templateV1KindUint64:
		if len(raw) < 9 {
			return false, errors.New("collections: malformed template-v1 uint64")
		}
		u := binary.LittleEndian.Uint64(raw[1:9])
		if u <= math.MaxInt64 {
			dst.Kind = ProjectedScalarInt64
			dst.Int64 = int64(u)
		} else {
			dst.Kind = ProjectedScalarUint64
			dst.Uint64 = u
		}
		return true, nil
	case templateV1KindFloat64:
		if len(raw) < 9 {
			return false, errors.New("collections: malformed template-v1 number")
		}
		dst.Kind = ProjectedScalarFloat64
		dst.Float64 = math.Float64frombits(binary.BigEndian.Uint64(raw[1:9]))
		return true, nil
	case templateV1KindString:
		var n uint64
		pos := 1
		if pos < len(raw) && raw[pos] < 0x80 {
			n = uint64(raw[pos])
			pos++
		} else {
			var err error
			n, err = readTemplateV1Uvarint(raw, &pos)
			if err != nil {
				return false, err
			}
		}
		if n > uint64(len(raw)-pos) {
			return false, errors.New("collections: malformed template-v1 string")
		}
		dst.Kind = ProjectedScalarString
		dst.Bytes = raw[pos : pos+int(n)]
		return true, nil
	case templateV1KindBytes:
		var n uint64
		pos := 1
		if pos < len(raw) && raw[pos] < 0x80 {
			n = uint64(raw[pos])
			pos++
		} else {
			var err error
			n, err = readTemplateV1Uvarint(raw, &pos)
			if err != nil {
				return false, err
			}
		}
		if n > uint64(len(raw)-pos) {
			return false, errors.New("collections: malformed template-v1 bytes")
		}
		dst.Kind = ProjectedScalarBytes
		dst.Bytes = raw[pos : pos+int(n)]
		return true, nil
	case templateV1KindJSONNumber:
		var n uint64
		pos := 1
		if pos < len(raw) && raw[pos] < 0x80 {
			n = uint64(raw[pos])
			pos++
		} else {
			var err error
			n, err = readTemplateV1Uvarint(raw, &pos)
			if err != nil {
				return false, err
			}
		}
		if n > uint64(len(raw)-pos) {
			return false, errors.New("collections: malformed template-v1 JSON number")
		}
		sc, err := parseProjectedNumberBytes(raw[pos : pos+int(n)])
		if err != nil {
			return false, err
		}
		*dst = sc
		return true, nil
	default:
		return false, nil
	}
}
