package sql

import (
	"context"
	stdsql "database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	treedb "treedb.dev"
	"treedb.dev/collections"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/query"
)

func init() {
	stdsql.Register("treedb", &treedbDriver{})
}

// Option configures a TreeDB SQL Connector or *sql.DB.
type Option func(*connectorConfig)

type connectorConfig struct {
	queryOpts                 query.QueryOptions
	dmlChunkSize              int
	defaultFormat             collections.DocumentFormat
	defaultCompressionProfile collections.CompressionBalanceProfile
	parseCache                *ParseCache
	allowCopyFromFile         bool
	copyFromRoots             []string
}

// WithMaxMemoryBytes sets the per-query memory budget (defaults to 64 MiB).
func WithMaxMemoryBytes(n int64) Option {
	return func(c *connectorConfig) { c.queryOpts.MaxMemoryBytes = n }
}

// WithMaxScanDocs sets the maximum number of documents scanned per query.
func WithMaxScanDocs(n int64) Option {
	return func(c *connectorConfig) { c.queryOpts.MaxScanDocs = n }
}

// WithMaxResultBytes sets the maximum materialized result size per query.
func WithMaxResultBytes(n int64) Option {
	return func(c *connectorConfig) { c.queryOpts.MaxResultBytes = n }
}

// WithWorkers sets the worker concurrency for parallel projected scans.
func WithWorkers(n int) Option {
	return func(c *connectorConfig) { c.queryOpts.Workers = n }
}

// WithDMLChunkSize sets the batch chunk size for query-wide UPDATE/DELETE.
func WithDMLChunkSize(n int) Option {
	return func(c *connectorConfig) { c.dmlChunkSize = n }
}

// WithDefaultFormat sets the default DocumentFormat used when auto-creating
// a collection on INSERT via DSN or configured Connector.
func WithDefaultFormat(f collections.DocumentFormat) Option {
	return func(c *connectorConfig) { c.defaultFormat = f }
}

// WithDefaultCompressionProfile sets the default CompressionBalanceProfile
// applied to CREATE TABLE statements that omit an explicit compression_profile
// or compression_goal option (and do not inherit one via PARTITION OF or
// LIKE ... INCLUDING STORAGE/ALL).
func WithDefaultCompressionProfile(p collections.CompressionBalanceProfile) Option {
	return func(c *connectorConfig) { c.defaultCompressionProfile = p }
}

// WithParseCache overrides the default 256-entry LRU parsed-AST cache.
func WithParseCache(cache *ParseCache) Option {
	return func(c *connectorConfig) { c.parseCache = cache }
}

// Connector implements database/sql/driver.Connector and io.Closer.
type Connector struct {
	mgr       *collections.CollectionManager
	owned     bool
	cleanup   func() error
	cfg       connectorConfig
	closeOnce sync.Once
	closeErr  error

	statsMu     sync.Mutex
	updateStats UpdateStats

	colCacheMu     sync.Mutex
	colCache       map[string]*cachedCollectionHandle
	colCacheClosed bool

	vecOrdFilterHits   atomic.Int64
	vecOrdFilterMisses atomic.Int64
	qrGenHits          atomic.Int64
	qrGenMisses        atomic.Int64

	roles roleRegistry // CREATE/ALTER/DROP ROLE catalog (roles.go)

	advisoryMu    sync.Mutex
	advisoryLocks *advisoryLockTable

	selectPlanCacheMu     sync.RWMutex
	selectPlanCache       map[selectPlanCacheKey]*selectPlanCacheEntry
	selectPlanCacheClosed bool
	selectPlanCacheClock  atomic.Uint64
	selectPlanHits        atomic.Int64
	selectPlanMisses      atomic.Int64
}

const maxSelectPlanCacheEntries = 256

type selectPlanCacheKey struct {
	sel                      *SelectStmt
	col                      *collections.Collection
	colName                  string
	metaPtr                  *collections.CollectionMeta
	databaseName             string
	maxMemoryBytes           int64
	maxScanDocs              int64
	maxResultBytes           int64
	workers                  int
	exactIntSumString        bool
	omitRowID                bool
	skipOrderByDocIDTieBreak bool
	disableAggregateMetadata bool
	vecOrdCache              query.VectorOrdinalFilterCache
}

type selectPlanCacheEntry struct {
	cs       *CompiledSelect
	lastUsed atomic.Uint64
}

func cloneRowSchema(s *collections.RowSchema) *collections.RowSchema {
	if s == nil {
		return nil
	}
	out := &collections.RowSchema{
		OrderedPrimaryKeyIDs: s.OrderedPrimaryKeyIDs,
	}
	if len(s.Columns) > 0 {
		out.Columns = make([]collections.RowColumnDef, len(s.Columns))
		copy(out.Columns, s.Columns)
	}
	if len(s.TypedColumnOrderBy) > 0 {
		out.TypedColumnOrderBy = append([]string(nil), s.TypedColumnOrderBy...)
	}
	if len(s.CheckConstraints) > 0 {
		out.CheckConstraints = append([]collections.RowCheckConstraint(nil), s.CheckConstraints...)
	}
	if len(s.ForeignKeys) > 0 {
		out.ForeignKeys = make([]collections.RowForeignKeyConstraint, len(s.ForeignKeys))
		for i, fk := range s.ForeignKeys {
			fkCopy := fk
			if len(fk.Columns) > 0 {
				fkCopy.Columns = append([]string(nil), fk.Columns...)
			}
			if len(fk.RefColumns) > 0 {
				fkCopy.RefColumns = append([]string(nil), fk.RefColumns...)
			}
			out.ForeignKeys[i] = fkCopy
		}
	}
	return out
}

func parseCacheContainsStmt(cache *ParseCache, target *SelectStmt) bool {
	if cache == nil || target == nil {
		return false
	}
	for i := range cache.shards {
		s := &cache.shards[i]
		s.mu.RLock()
		count := int(s.count)
		found := false
		if count > 0 {
			for j := range s.entries {
				if s.entries[j].stmt == target {
					found = true
					break
				}
			}
		}
		s.mu.RUnlock()
		if found {
			return true
		}
	}
	return false
}

func (c *Connector) isImmutableCachedSelectStmt(sel *SelectStmt) bool {
	if c == nil || sel == nil {
		return false
	}
	if parseCacheContainsStmt(c.cfg.parseCache, sel) {
		return true
	}
	if c.cfg.parseCache != defaultParseCache && parseCacheContainsStmt(defaultParseCache, sel) {
		return true
	}
	return false
}

// SelectPlanCacheStats returns cumulative read-only CompiledSelect plan cache
// hit and miss counts observed by this Connector.
func (c *Connector) SelectPlanCacheStats() (hits, misses int64) {
	if c == nil {
		return 0, 0
	}
	return c.selectPlanHits.Load(), c.selectPlanMisses.Load()
}

func (c *Connector) selectPlanCacheEligible(col *collections.Collection, sel *SelectStmt, params []ParamValue, ctx context.Context) bool {
	if c == nil || col == nil || sel == nil || len(params) > 0 || sel.NumParam > 0 {
		return false
	}
	// Never cache ephemeral / uncached SelectStmt ASTs or extended/join/view/explain/distinct shapes.
	if sel.ephemeralArena != nil || sel.Explain || sel.HasExtended || sel.Distinct ||
		len(sel.With) > 0 || sel.From.Name == "" || sel.From.Subquery != nil || sel.From.TableFunc != nil ||
		sel.Join != nil || len(sel.ExtraJoins) > 0 || sel.Unnest != nil || sel.Locking != nil ||
		sel.recursive != nil || sel.setOp != nil || len(sel.Values) > 0 {
		return false
	}
	if col.RLSEnabled() {
		return false
	}
	if selectNeedsSession(sel) || selectUsesRegisteredFunc(c.mgr, sel) {
		return false
	}
	// Reject queries with volatile, temporal, session, catalog, or vector-GUC-dependent functions.
	if selectExprsDisqualifyPlanCache(sel) {
		return false
	}
	// Reject casts to non-builtin types (e.g. user-defined domains/enums whose
	// definitions can change without replacing CollectionMeta), or any cast
	// when a session param lookup is attached.
	if selectHasCustomOrSessionCast(sel, SessionParamLookupFromContext(ctx) != nil) {
		return false
	}
	return true
}

func isBuiltinCacheableCastType(targetType string) bool {
	t := strings.ToUpper(strings.TrimSpace(targetType))
	if idx := strings.IndexByte(t, '('); idx > 0 {
		t = strings.TrimSpace(t[:idx])
	}
	switch t {
	case "INT", "INT2", "INT4", "INT8", "SMALLINT", "INTEGER", "BIGINT",
		"FLOAT", "FLOAT4", "FLOAT8", "REAL", "DOUBLE", "DOUBLE PRECISION",
		"NUMERIC", "DECIMAL",
		"TEXT", "VARCHAR", "CHAR", "CHARACTER", "CHARACTER VARYING",
		"BOOL", "BOOLEAN", "BYTEA",
		"DATE", "TIMESTAMP", "TIMESTAMPTZ", "TIMESTAMP WITH TIME ZONE", "TIMESTAMP WITHOUT TIME ZONE", "TIME", "INTERVAL",
		"UUID", "JSON", "JSONB":
		return true
	default:
		return false
	}
}

func selectHasCustomOrSessionCast(sel *SelectStmt, hasSessionLookup bool) bool {
	for _, it := range sel.Select {
		if exprHasCustomOrSessionCast(it.Expr, hasSessionLookup) {
			return true
		}
	}
	if exprHasCustomOrSessionCast(sel.Where, hasSessionLookup) ||
		exprHasCustomOrSessionCast(sel.Having, hasSessionLookup) ||
		exprHasCustomOrSessionCast(sel.Limit, hasSessionLookup) ||
		exprHasCustomOrSessionCast(sel.Offset, hasSessionLookup) {
		return true
	}
	for _, g := range sel.GroupBy {
		if exprHasCustomOrSessionCast(g, hasSessionLookup) {
			return true
		}
	}
	for _, o := range sel.OrderBy {
		if exprHasCustomOrSessionCast(o.Expr, hasSessionLookup) {
			return true
		}
	}
	return false
}

func isTemporalCastType(targetType string) bool {
	t := strings.ToUpper(strings.TrimSpace(targetType))
	if idx := strings.IndexByte(t, '('); idx > 0 {
		t = strings.TrimSpace(t[:idx])
	}
	switch t {
	case "DATE", "TIME", "TIMESTAMP", "TIMESTAMPTZ",
		"TIMESTAMP WITH TIME ZONE", "TIMESTAMP WITHOUT TIME ZONE":
		return true
	default:
		return false
	}
}

func isRelativeTemporalLiteral(e Expr) bool {
	lit, ok := e.(*LiteralExpr)
	if !ok || lit == nil || lit.Val.Kind != query.KindString {
		return false
	}
	switch strings.ToLower(strings.TrimSpace(lit.Val.AsString())) {
	case "now", "today", "tomorrow", "yesterday":
		return true
	default:
		return false
	}
}

func exprHasCustomOrSessionCast(e Expr, hasSessionLookup bool) bool {
	switch n := e.(type) {
	case nil:
		return false
	case *CastExpr:
		if hasSessionLookup || !isBuiltinCacheableCastType(n.TargetType) {
			return true
		}
		if isTemporalCastType(n.TargetType) && isRelativeTemporalLiteral(n.Expr) {
			return true
		}
		return exprHasCustomOrSessionCast(n.Expr, hasSessionLookup)
	case *BinaryExpr:
		return exprHasCustomOrSessionCast(n.Left, hasSessionLookup) || exprHasCustomOrSessionCast(n.Right, hasSessionLookup)
	case *UnaryExpr:
		return exprHasCustomOrSessionCast(n.Child, hasSessionLookup)
	case *BetweenExpr:
		return exprHasCustomOrSessionCast(n.Child, hasSessionLookup) || exprHasCustomOrSessionCast(n.Low, hasSessionLookup) || exprHasCustomOrSessionCast(n.High, hasSessionLookup)
	case *InExpr:
		if exprHasCustomOrSessionCast(n.Child, hasSessionLookup) {
			return true
		}
		for _, a := range n.List {
			if exprHasCustomOrSessionCast(a, hasSessionLookup) {
				return true
			}
		}
	case *LikeExpr:
		return exprHasCustomOrSessionCast(n.Child, hasSessionLookup) || exprHasCustomOrSessionCast(n.Pattern, hasSessionLookup)
	case *JSONPathExpr:
		return exprHasCustomOrSessionCast(n.Target, hasSessionLookup)
	case *FuncExpr:
		for _, a := range n.Args {
			if exprHasCustomOrSessionCast(a, hasSessionLookup) {
				return true
			}
		}
	case *ArrayExpr:
		for _, a := range n.Elements {
			if exprHasCustomOrSessionCast(a, hasSessionLookup) {
				return true
			}
		}
	case *SubscriptExpr:
		return exprHasCustomOrSessionCast(n.Target, hasSessionLookup) || exprHasCustomOrSessionCast(n.Index, hasSessionLookup)
	case *CaseExpr:
		if exprHasCustomOrSessionCast(n.Operand, hasSessionLookup) || exprHasCustomOrSessionCast(n.Else, hasSessionLookup) {
			return true
		}
		for _, w := range n.Whens {
			if exprHasCustomOrSessionCast(w.Cond, hasSessionLookup) || exprHasCustomOrSessionCast(w.Result, hasSessionLookup) {
				return true
			}
		}
	}
	return false
}

func selectExprsDisqualifyPlanCache(sel *SelectStmt) bool {
	for _, it := range sel.Select {
		if exprDisqualifiesPlanCache(it.Expr) {
			return true
		}
	}
	if exprDisqualifiesPlanCache(sel.Where) || exprDisqualifiesPlanCache(sel.Having) ||
		exprDisqualifiesPlanCache(sel.Limit) || exprDisqualifiesPlanCache(sel.Offset) {
		return true
	}
	for _, g := range sel.GroupBy {
		if exprDisqualifiesPlanCache(g) {
			return true
		}
	}
	for _, o := range sel.OrderBy {
		if exprDisqualifiesPlanCache(o.Expr) {
			return true
		}
	}
	return false
}

func exprDisqualifiesPlanCache(e Expr) bool {
	switch n := e.(type) {
	case nil:
		return false
	case *ParamExpr, *SubqueryExpr, *InSubqueryExpr, *ExistsExpr, *WindowExpr:
		return true
	case *FuncExpr:
		upper := strings.ToUpper(strings.TrimSpace(n.Name))
		if isVolatileGeneratedFuncName(upper) || upper == "VECTOR_DISTANCE" ||
			upper == "PG_GET_VIEWDEF" || upper == "PG_CATALOG.PG_GET_VIEWDEF" ||
			upper == "PG_GET_INDEXDEF" || upper == "PG_CATALOG.PG_GET_INDEXDEF" ||
			upper == "PG_TABLE_IS_VISIBLE" || upper == "PG_MY_TEMP_SCHEMA" ||
			upper == "PG_CATALOG.PG_MY_TEMP_SCHEMA" || upper == "PG_IS_OTHER_TEMP_SCHEMA" ||
			upper == "PG_CATALOG.PG_IS_OTHER_TEMP_SCHEMA" ||
			upper == "JSONB_BUILD_OBJECT" || upper == "PG_CATALOG.JSONB_BUILD_OBJECT" ||
			upper == "UUIDV4" || upper == "UUIDV7" || upper == "CURRENT_ROLE" || upper == "USER" {
			return true
		}
		for _, a := range n.Args {
			if exprDisqualifiesPlanCache(a) {
				return true
			}
		}
	case *BinaryExpr:
		return exprDisqualifiesPlanCache(n.Left) || exprDisqualifiesPlanCache(n.Right)
	case *UnaryExpr:
		return exprDisqualifiesPlanCache(n.Child)
	case *BetweenExpr:
		return exprDisqualifiesPlanCache(n.Child) || exprDisqualifiesPlanCache(n.Low) || exprDisqualifiesPlanCache(n.High)
	case *InExpr:
		if exprDisqualifiesPlanCache(n.Child) {
			return true
		}
		for _, a := range n.List {
			if exprDisqualifiesPlanCache(a) {
				return true
			}
		}
	case *LikeExpr:
		return exprDisqualifiesPlanCache(n.Child) || exprDisqualifiesPlanCache(n.Pattern)
	case *JSONPathExpr:
		return exprDisqualifiesPlanCache(n.Target)
	case *CastExpr:
		return exprDisqualifiesPlanCache(n.Expr)
	case *ArrayExpr:
		for _, a := range n.Elements {
			if exprDisqualifiesPlanCache(a) {
				return true
			}
		}
	case *SubscriptExpr:
		return exprDisqualifiesPlanCache(n.Target) || exprDisqualifiesPlanCache(n.Index)
	case *CaseExpr:
		if exprDisqualifiesPlanCache(n.Operand) || exprDisqualifiesPlanCache(n.Else) {
			return true
		}
		for _, w := range n.Whens {
			if exprDisqualifiesPlanCache(w.Cond) || exprDisqualifiesPlanCache(w.Result) {
				return true
			}
		}
	}
	return false
}

func makeSelectPlanCacheKey(
	sel *SelectStmt,
	col *collections.Collection,
	colName string,
	metaPtr *collections.CollectionMeta,
	databaseName string,
	qopts query.QueryOptions,
) selectPlanCacheKey {
	return selectPlanCacheKey{
		sel:                      sel,
		col:                      col,
		colName:                  colName,
		metaPtr:                  metaPtr,
		databaseName:             databaseName,
		maxMemoryBytes:           qopts.MaxMemoryBytes,
		maxScanDocs:              qopts.MaxScanDocs,
		maxResultBytes:           qopts.MaxResultBytes,
		workers:                  qopts.Workers,
		exactIntSumString:        qopts.ExactIntSumString,
		omitRowID:                qopts.OmitRowID,
		skipOrderByDocIDTieBreak: qopts.SkipOrderByDocIDTieBreak,
		disableAggregateMetadata: qopts.DisableAggregateMetadata,
		vecOrdCache:              qopts.VectorOrdinalFilterCache,
	}
}

func (c *Connector) lookupOrCompileSelectPlan(
	ctx context.Context,
	col *collections.Collection,
	sel *SelectStmt,
	params []ParamValue,
	qopts query.QueryOptions,
	databaseName string,
) (*CompiledSelect, error) {
	if c == nil || !c.selectPlanCacheEligible(col, sel, params, ctx) {
		return compileSelectWithContext(ctx, col, c.mgr, sel, params, qopts, databaseName)
	}
	metaPtr := col.CachedMeta()
	if metaPtr == nil {
		return compileSelectWithContext(ctx, col, c.mgr, sel, params, qopts, databaseName)
	}
	colName := metaPtr.Name
	if colName == "" {
		colName = col.Name()
	}
	key := makeSelectPlanCacheKey(sel, col, colName, metaPtr, databaseName, qopts)

	c.selectPlanCacheMu.RLock()
	if !c.selectPlanCacheClosed {
		if entry := c.selectPlanCache[key]; entry != nil {
			cs := entry.cs
			entry.lastUsed.Store(c.selectPlanCacheClock.Add(1))
			c.selectPlanCacheMu.RUnlock()
			c.selectPlanHits.Add(1)
			return cs, nil
		}
	}
	c.selectPlanCacheMu.RUnlock()

	// Only cache ASTs proven to be owned by a ParseCache (immutable by contract).
	// ParseUncached and caller-constructed ASTs may be mutated between calls.
	if !c.isImmutableCachedSelectStmt(sel) {
		return compileSelectWithContext(ctx, col, c.mgr, sel, params, qopts, databaseName)
	}

	c.selectPlanMisses.Add(1)
	cs, err := compileSelectWithContext(ctx, col, c.mgr, sel, params, qopts, databaseName)
	if err != nil {
		return nil, err
	}
	// Do not cache plans that require post-processing features or carry
	// collection/query-plan state unsuitable for shared read-only reuse.
	if cs == nil || cs.Explain || cs.PostDistinct || cs.PostLimit > 0 || cs.PostOffset > 0 ||
		len(cs.JoinExtracts) > 0 {
		return cs, nil
	}
	// Re-check RLS and metaPtr identity after compilation so a concurrent DDL
	// or RLS enablement never populates a stale plan.
	if col.RLSEnabled() || col.CachedMeta() != metaPtr {
		return cs, nil
	}

	c.selectPlanCacheMu.Lock()
	if !c.selectPlanCacheClosed {
		if c.selectPlanCache == nil {
			c.selectPlanCache = make(map[selectPlanCacheKey]*selectPlanCacheEntry, 32)
		}
		tick := c.selectPlanCacheClock.Add(1)
		if existing := c.selectPlanCache[key]; existing != nil {
			existing.cs = cs
			existing.lastUsed.Store(tick)
		} else {
			if len(c.selectPlanCache) >= maxSelectPlanCacheEntries {
				var (
					evictKey   selectPlanCacheKey
					evictFound bool
					minUsed    uint64
				)
				for k, v := range c.selectPlanCache {
					used := v.lastUsed.Load()
					if !evictFound || used < minUsed {
						evictKey = k
						minUsed = used
						evictFound = true
					}
				}
				if evictFound {
					delete(c.selectPlanCache, evictKey)
				}
			}
			entry := &selectPlanCacheEntry{cs: cs}
			entry.lastUsed.Store(tick)
			c.selectPlanCache[key] = entry
		}
	}
	c.selectPlanCacheMu.Unlock()
	return cs, nil
}

func (c *Connector) closeSelectPlanCache() {
	if c == nil {
		return
	}
	c.selectPlanCacheMu.Lock()
	c.selectPlanCacheClosed = true
	c.selectPlanCache = nil
	c.selectPlanCacheMu.Unlock()
}

func (c *Connector) clearSelectPlanCache() {
	if c == nil {
		return
	}
	c.selectPlanCacheMu.Lock()
	c.selectPlanCache = nil
	c.selectPlanCacheMu.Unlock()
}

func (c *Connector) invalidateSelectPlanCacheForCollection(name string) {
	if c == nil || name == "" {
		return
	}
	c.selectPlanCacheMu.Lock()
	for k := range c.selectPlanCache {
		if k.colName == name {
			delete(c.selectPlanCache, k)
		}
	}
	c.selectPlanCacheMu.Unlock()
}

const maxVectorOrdinalFilterCacheEntries = 64

type cachedVectorOrdinalFilterKey struct {
	indexName       string
	filterSignature string
}

type cachedVectorOrdinalFilterEntry struct {
	filter     *collections.PreparedVectorOrdinalFilter
	allowCount int64
	lastUsed   uint64
}

type cachedCollectionHandle struct {
	owner   *Connector
	col     *collections.Collection
	token   collections.CollectionStateToken
	refs    int
	retired bool

	ordFilterMu    sync.Mutex
	ordFilterClock uint64
	ordFilters     map[cachedVectorOrdinalFilterKey]*cachedVectorOrdinalFilterEntry

	qrMu          sync.Mutex
	qrEntry       *qrPreparedEntry
	qrRetiring    bool
	qrInflight    map[qrPreparedCacheKey]*qrInflightBuild
	qrPrepareHook func(context.Context, collections.QueryReadyColumnPreparationOptions) (*collections.QueryReadyColumnPreparedGeneration, error)
}

// VectorOrdinalFilterCacheStats returns cumulative PreparedVectorOrdinalFilter
// cache hit and miss counts observed by this Connector.
func (c *Connector) VectorOrdinalFilterCacheStats() (hits, misses int64) {
	if c == nil {
		return 0, 0
	}
	return c.vecOrdFilterHits.Load(), c.vecOrdFilterMisses.Load()
}

func (h *cachedCollectionHandle) GetVectorOrdinalFilter(indexName, filterSignature string) (*collections.PreparedVectorOrdinalFilter, int64, bool) {
	if h == nil || h.col == nil || !h.token.Available() {
		return nil, 0, false
	}
	curTok, err := h.col.CaptureStateToken()
	if err != nil || curTok != h.token {
		h.ordFilterMu.Lock()
		h.ordFilters = nil
		h.ordFilterMu.Unlock()
		if h.owner != nil {
			h.owner.vecOrdFilterMisses.Add(1)
		}
		return nil, 0, false
	}
	key := cachedVectorOrdinalFilterKey{
		indexName:       indexName,
		filterSignature: filterSignature,
	}
	h.ordFilterMu.Lock()
	entry := h.ordFilters[key]
	if entry != nil && entry.filter != nil {
		h.ordFilterClock++
		entry.lastUsed = h.ordFilterClock
		f, allowCount := entry.filter, entry.allowCount
		h.ordFilterMu.Unlock()
		if h.owner != nil {
			h.owner.vecOrdFilterHits.Add(1)
		}
		return f, allowCount, true
	}
	h.ordFilterMu.Unlock()
	if h.owner != nil {
		h.owner.vecOrdFilterMisses.Add(1)
	}
	return nil, 0, false
}

func (h *cachedCollectionHandle) PutVectorOrdinalFilter(indexName, filterSignature string, filter *collections.PreparedVectorOrdinalFilter, allowCount int64) {
	if h == nil || h.col == nil || filter == nil || !h.token.Available() {
		return
	}
	curTok, err := h.col.CaptureStateToken()
	if err != nil || curTok != h.token {
		h.ordFilterMu.Lock()
		h.ordFilters = nil
		h.ordFilterMu.Unlock()
		return
	}
	key := cachedVectorOrdinalFilterKey{
		indexName:       indexName,
		filterSignature: filterSignature,
	}
	h.ordFilterMu.Lock()
	if h.ordFilters == nil {
		h.ordFilters = make(map[cachedVectorOrdinalFilterKey]*cachedVectorOrdinalFilterEntry)
	}
	h.ordFilterClock++
	if existing := h.ordFilters[key]; existing != nil {
		existing.filter = filter
		existing.allowCount = allowCount
		existing.lastUsed = h.ordFilterClock
		h.ordFilterMu.Unlock()
		return
	}
	if len(h.ordFilters) >= maxVectorOrdinalFilterCacheEntries {
		var (
			evictKey   cachedVectorOrdinalFilterKey
			evictFound bool
			minUsed    uint64
		)
		for k, v := range h.ordFilters {
			if !evictFound || v.lastUsed < minUsed {
				evictKey = k
				minUsed = v.lastUsed
				evictFound = true
			}
		}
		if evictFound {
			delete(h.ordFilters, evictKey)
		}
	}
	h.ordFilters[key] = &cachedVectorOrdinalFilterEntry{
		filter:     filter,
		allowCount: allowCount,
		lastUsed:   h.ordFilterClock,
	}
	h.ordFilterMu.Unlock()
}

func (c *Connector) acquireCollection(name string) (*collections.Collection, *cachedCollectionHandle, error) {
	if c == nil || c.mgr == nil {
		return nil, nil, errors.New("treedb/sql: nil CollectionManager")
	}
	c.colCacheMu.Lock()
	var entry *cachedCollectionHandle
	if !c.colCacheClosed {
		entry = c.colCache[name]
	}
	if entry != nil && !entry.retired {
		entry.refs++
		c.colCacheMu.Unlock()
		curTok, err := entry.col.CaptureStateToken()
		if err == nil && entry.token.Available() && curTok == entry.token {
			return entry.col, entry, nil
		}
		c.colCacheMu.Lock()
		if c.colCache[name] == entry {
			delete(c.colCache, name)
		}
		entry.retired = true
		entry.refs--
		shouldClose := entry.refs == 0
		c.colCacheMu.Unlock()
		if shouldClose {
			entry.closeCaches()
		}
	} else {
		c.colCacheMu.Unlock()
	}

	col, err := c.mgr.OpenCollection(name)
	if err != nil {
		return nil, nil, err
	}
	tok, tokErr := col.CaptureStateToken()
	if tokErr != nil || !tok.Available() {
		return col, nil, nil
	}
	newEntry := &cachedCollectionHandle{
		owner: c,
		col:   col,
		token: tok,
		refs:  1,
	}
	var closeOld *cachedCollectionHandle
	c.colCacheMu.Lock()
	if c.colCacheClosed {
		// Connector.Close() already drained the cache; do not re-populate it.
		// Mark newEntry retired so releaseCollectionHandle closes its prepared
		// search cache as soon as this in-flight call finishes.
		newEntry.retired = true
		c.colCacheMu.Unlock()
		return col, newEntry, nil
	}
	if c.colCache == nil {
		c.colCache = make(map[string]*cachedCollectionHandle)
	}
	if prev := c.colCache[name]; prev != nil {
		prev.retired = true
		if prev.refs == 0 {
			closeOld = prev
		}
	}
	c.colCache[name] = newEntry
	c.colCacheMu.Unlock()
	if closeOld != nil {
		closeOld.closeCaches()
	}
	return col, newEntry, nil
}

func (c *Connector) releaseCollectionHandle(entry *cachedCollectionHandle) {
	if c == nil || entry == nil {
		return
	}
	var closeEntry *cachedCollectionHandle
	c.colCacheMu.Lock()
	entry.refs--
	if entry.retired && entry.refs == 0 {
		closeEntry = entry
	}
	c.colCacheMu.Unlock()
	if closeEntry != nil {
		closeEntry.closeCaches()
	}
}

func (c *Connector) invalidateCollection(name string) {
	if c == nil || name == "" {
		return
	}
	c.invalidateSelectPlanCacheForCollection(name)
	var closeEntry *cachedCollectionHandle
	c.colCacheMu.Lock()
	if entry := c.colCache[name]; entry != nil {
		delete(c.colCache, name)
		entry.retired = true
		if entry.refs == 0 {
			closeEntry = entry
		}
	}
	c.colCacheMu.Unlock()
	if closeEntry != nil {
		closeEntry.closeCaches()
	}
}

func (c *Connector) closeCollectionCache() {
	if c == nil {
		return
	}
	var toClose []*cachedCollectionHandle
	c.colCacheMu.Lock()
	c.colCacheClosed = true
	for name, entry := range c.colCache {
		delete(c.colCache, name)
		if entry != nil {
			entry.retired = true
			if entry.refs == 0 {
				toClose = append(toClose, entry)
			}
		}
	}
	c.colCacheMu.Unlock()
	for _, entry := range toClose {
		entry.closeCaches()
	}
}

// NewConnector creates a driver.Connector backed by a caller-owned
// CollectionManager. Calling Close on the Connector or *sql.DB will NOT close mgr.
func NewConnector(mgr *collections.CollectionManager, opts ...Option) *Connector {
	cfg := connectorConfig{
		dmlChunkSize: defaultDMLChunkSize,
		parseCache:   defaultParseCache,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if cfg.parseCache == nil {
		cfg.parseCache = defaultParseCache
	}
	return &Connector{
		mgr:   mgr,
		owned: false,
		cfg:   cfg,
	}
}

// OpenDB opens a *database/sql.DB backed by a caller-owned CollectionManager.
// Calling db.Close() will NOT close mgr.
func OpenDB(mgr *collections.CollectionManager, opts ...Option) *stdsql.DB {
	return stdsql.OpenDB(NewConnector(mgr, opts...))
}

// Connect implements driver.Connector.
func (c *Connector) Connect(ctx context.Context) (driver.Conn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &sqlConn{connector: c}, nil
}

// Driver implements driver.Connector.
func (c *Connector) Driver() driver.Driver {
	return &treedbDriver{}
}

// Close closes the underlying CollectionManager and TreeDB database if and only
// if this Connector owns them (opened via sql.Open("treedb", dsn)).
// Borrowed CollectionManagers created via NewConnector/OpenDB are never closed.
func (c *Connector) Close() error {
	c.closeCollectionCache()
	c.closeSelectPlanCache()
	c.clearAdvisoryLockTableCache()
	if !c.owned {
		return nil
	}
	c.closeOnce.Do(func() {
		var firstErr error
		if c.mgr != nil {
			if err := c.mgr.Close(); err != nil {
				firstErr = err
			}
		}
		if c.cleanup != nil {
			if err := c.cleanup(); err != nil && firstErr == nil {
				firstErr = err
			}
		}
		c.closeErr = firstErr
	})
	return c.closeErr
}

// UpdateStats returns a snapshot of accumulated DML UPDATE execution counters
// (including TemplateV1PatchStats.FastPathSpliced).
func (c *Connector) UpdateStats() UpdateStats {
	c.statsMu.Lock()
	s := c.updateStats
	c.statsMu.Unlock()
	return s
}

// ResetUpdateStats clears accumulated DML UPDATE counters.
func (c *Connector) ResetUpdateStats() {
	c.statsMu.Lock()
	c.updateStats = UpdateStats{}
	c.statsMu.Unlock()
}

// StreamSelect executes a simple single-table SELECT directly against the
// Connector's CollectionManager without database/sql.Stmt/Rows wrapper
// overhead, streaming each row's typed query.Value slice directly into emit.
// The slice passed to emit (and any borrowed Bytes inside its Values) is valid
// only for the duration of the callback.
//
// Returns (cols, true, err) when handled directly, or (nil, false, nil) when
// the statement requires the full database/sql driver path (e.g. EXPLAIN,
// joins, views, CTEs, DISTINCT, post-filters, or mismatched column count).
func (c *Connector) StreamSelect(
	ctx context.Context,
	sel *SelectStmt,
	args []any,
	validateCols func(cols []string, schema *collections.RowSchema) bool,
	emit func(row []query.Value) error,
) ([]string, bool, error) {
	if c == nil || c.mgr == nil || sel == nil || emit == nil {
		return nil, false, nil
	}
	if sel.NumParam >= 0 && len(args) != sel.NumParam {
		return nil, false, nil
	}
	var paramStack [8]ParamValue
	params, err := convertAnyValuesInto(paramStack[:0], args)
	if err != nil {
		return nil, false, nil
	}
	return c.StreamSelectParams(ctx, sel, params, validateCols, emit)
}

// StreamSelectParams executes a simple single-table SELECT directly against the
// Connector's CollectionManager using pre-typed ParamValue arguments, avoiding
// []any boxing and convertAnyValues allocation on hot pgwire Bind+Execute paths.
func (c *Connector) StreamSelectParams(
	ctx context.Context,
	sel *SelectStmt,
	params []ParamValue,
	validateCols func(cols []string, schema *collections.RowSchema) bool,
	emit func(row []query.Value) error,
) ([]string, bool, error) {
	if c == nil || c.mgr == nil || sel == nil || emit == nil {
		return nil, false, nil
	}
	if sel.Explain || sel.HasExtended || sel.Distinct || len(sel.With) > 0 ||
		sel.From.Name == "" || sel.From.Subquery != nil ||
		sel.Join != nil || len(sel.ExtraJoins) > 0 || sel.Unnest != nil || selectNeedsSession(sel) || selectHasSessionDomainCast(SessionParamLookupFromContext(ctx), sel) || selectUsesRegisteredFunc(c.mgr, sel) {
		return nil, false, nil
	}
	if isPart, pErr := selectInvolvesPartitionedParent(c.mgr, sel); pErr != nil || isPart {
		return nil, false, nil
	}
	if sel.NumParam >= 0 && len(params) != sel.NumParam {
		return nil, false, nil
	}
	col, colHandle, err := c.acquireCollection(sel.From.Name)
	if err != nil {
		return nil, false, nil
	}
	defer c.releaseCollectionHandle(colHandle)
	var pkFast preparedPKFastExec
	if preparePKFastExec(col, sel, params, validateCols, &pkFast) {
		handled, rerr := runPKFastExec(ctx, col, &pkFast, c.cfg.queryOpts.MaxScanDocs, emit)
		if handled {
			return slices.Clone(pkFast.shape.outCols), true, rerr
		}
	}
	qopts := c.cfg.queryOpts
	qopts.OmitRowID = true
	qopts.SkipOrderByDocIDTieBreak = true
	if colHandle != nil {
		qopts.VectorOrdinalFilterCache = colHandle
	}
	qopts.MaxMemoryBytes = effectiveMaxMemBytesFromCtx(ctx, qopts.MaxMemoryBytes)
	if effectiveAggMetaModeFromCtx(ctx) == aggMetaOff {
		qopts.DisableAggregateMetadata = true
	}
	if read, cols, err := prepareSecondaryRead(ctx, col, sel, params, qopts); err != nil {
		return nil, true, err
	} else if read != nil {
		if validateCols == nil || validateCols(cols, read.Schema()) {
			return cols, true, emitBufferedSecondaryRead(ctx, read, cols, qopts.MaxMemoryBytes, emit)
		}
		if err := read.Close(); err != nil {
			return nil, true, err
		}
	}
	if cols, handled, rerr := tryStreamQueryReadySQL(ctx, col, colHandle, sel, params, qopts, validateCols, emit); handled {
		return cols, true, rerr
	}
	cs, err := c.lookupOrCompileSelectPlan(ctx, col, sel, params, qopts, DatabaseNameFromContext(ctx))
	if err != nil {
		return nil, false, nil
	}
	if cs.Explain || cs.PostDistinct || cs.PostLimit > 0 || cs.PostOffset > 0 ||
		len(cs.JoinExtracts) > 0 || cs.DocColIdx >= 0 {
		return nil, false, nil
	}
	for _, asText := range cs.AsTextCols {
		if asText {
			return nil, false, nil
		}
	}
	for _, asArr := range cs.AsPGArrayCols {
		if asArr {
			return nil, false, nil
		}
	}
	if validateCols != nil {
		var rs *collections.RowSchema
		if mp := col.CachedMeta(); mp != nil {
			rs = cloneRowSchema(mp.Options.RowSchema)
		}
		if !validateCols(slices.Clone(cs.Columns), rs) {
			return nil, false, nil
		}
	}
	if cs.LimitZero {
		return slices.Clone(cs.Columns), true, nil
	}
	if _, err := cs.Plan.Stream(ctx, emit); err != nil {
		return slices.Clone(cs.Columns), true, err
	}
	return slices.Clone(cs.Columns), true, nil
}

func convertAnyValues(args []any) ([]ParamValue, error) {
	return convertAnyValuesInto(nil, args)
}

func convertAnyValuesInto(dst []ParamValue, args []any) ([]ParamValue, error) {
	if len(args) == 0 {
		return nil, nil
	}
	var params []ParamValue
	if cap(dst) >= len(args) {
		params = dst[:len(args)]
	} else {
		params = make([]ParamValue, len(args))
	}
	for i, raw := range args {
		switch v := raw.(type) {
		case nil:
			params[i] = ParamValue{Val: query.NullValue()}
		case bool:
			params[i] = ParamValue{Val: query.BoolValue(v)}
		case int:
			params[i] = ParamValue{Val: query.Int64Value(int64(v))}
		case int8:
			params[i] = ParamValue{Val: query.Int64Value(int64(v))}
		case int16:
			params[i] = ParamValue{Val: query.Int64Value(int64(v))}
		case int32:
			params[i] = ParamValue{Val: query.Int64Value(int64(v))}
		case int64:
			params[i] = ParamValue{Val: query.Int64Value(v)}
		case uint:
			if uint64(v) > math.MaxInt64 {
				return nil, fmt.Errorf("treedb/sql: uint parameter %d overflows int64", v)
			}
			params[i] = ParamValue{Val: query.Int64Value(int64(v))}
		case uint8:
			params[i] = ParamValue{Val: query.Int64Value(int64(v))}
		case uint16:
			params[i] = ParamValue{Val: query.Int64Value(int64(v))}
		case uint32:
			params[i] = ParamValue{Val: query.Int64Value(int64(v))}
		case uint64:
			if v > math.MaxInt64 {
				return nil, fmt.Errorf("treedb/sql: uint64 parameter %d overflows int64", v)
			}
			params[i] = ParamValue{Val: query.Int64Value(int64(v))}
		case float32:
			params[i] = ParamValue{Val: query.Float64Value(float64(v))}
		case float64:
			params[i] = ParamValue{Val: query.Float64Value(v)}
		case string:
			params[i] = ParamValue{Val: query.StringValue(v)}
		case []byte:
			params[i] = ParamValue{Val: query.BytesValue(v)}
		case time.Time:
			params[i] = ParamValue{Val: query.StringValue(v.Format(time.RFC3339Nano))}
		case []float32:
			params[i] = ParamValue{Vec: v, IsVec: true}
		default:
			return nil, fmt.Errorf("treedb/sql: unsupported parameter type %T", raw)
		}
	}
	return params, nil
}

func (c *Connector) recordUpdateStats(s UpdateStats) {
	c.statsMu.Lock()
	c.updateStats.add(s)
	c.statsMu.Unlock()
}

// --- database/sql/driver.Driver & DriverContext ---

type treedbDriver struct{}

func (d *treedbDriver) Open(dsn string) (driver.Conn, error) {
	conn, err := d.OpenConnector(dsn)
	if err != nil {
		return nil, err
	}
	c := conn.(*Connector)
	return &sqlConn{connector: c, closeConnectorOnConnClose: true}, nil
}

// OpenConnector implements driver.DriverContext so database/sql calls
// Connector.Close() when sql.DB.Close() is invoked.
func (d *treedbDriver) OpenConnector(dsn string) (driver.Connector, error) {
	dir, format, durability, compProfile, err := parseDSNWithCompression(dsn)
	if err != nil {
		return nil, err
	}
	var (
		backend *backenddb.DB
		cleanup func() error
	)
	if durability == "wal_off_relaxed" {
		opts := treedb.OptionsFor(treedb.ProfileFast, dir)
		opts.BackgroundCheckpointInterval = -1
		opts.BackgroundCheckpointIdleDuration = -1
		if compProfile != treedb.CompressionBalanceAuto {
			opts.ValueLog.BalanceProfile = compProfile
		}
		backend, cleanup, err = treedb.OpenBackendWithCachedLeafLog(opts)
		if err != nil {
			return nil, err
		}
	} else {
		opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, dir)
		opts.MemtableMode = "cow_btree"
		opts.COWMemtableLimits = treedb.StandaloneCOWMemtableLimits()
		opts.BackgroundCheckpointInterval = -1
		opts.BackgroundCheckpointIdleDuration = -1
		if compProfile != treedb.CompressionBalanceAuto {
			opts.ValueLog.BalanceProfile = compProfile
		}
		owner, oerr := treedb.Open(opts)
		if oerr != nil {
			return nil, oerr
		}
		backend, err = owner.NativeSemanticBackend()
		if err != nil {
			_ = owner.Close()
			return nil, err
		}
		cleanup = owner.Close
	}
	mgr := collections.NewCollectionManager(backend)
	return &Connector{
		mgr:     mgr,
		owned:   true,
		cleanup: cleanup,
		cfg: connectorConfig{
			dmlChunkSize:              defaultDMLChunkSize,
			defaultFormat:             format,
			defaultCompressionProfile: compProfile,
			parseCache:                defaultParseCache,
		},
	}, nil
}

func parseDSNQueryParams(rawQuery string) (collections.DocumentFormat, string, collections.CompressionBalanceProfile, error) {
	format := collections.DocumentFormatJSON
	compProfile := collections.CompressionBalanceAuto
	q, qerr := url.ParseQuery(rawQuery)
	if qerr != nil {
		return "", "", collections.CompressionBalanceAuto, fmt.Errorf("treedb/sql: invalid DSN query: %w", qerr)
	}
	if f := q.Get("format"); f != "" {
		switch collections.DocumentFormat(strings.ToLower(strings.TrimSpace(f))) {
		case collections.DocumentFormatJSON:
			format = collections.DocumentFormatJSON
		case collections.DocumentFormatTemplateV1:
			format = collections.DocumentFormatTemplateV1
		case collections.DocumentFormatBSON:
			format = collections.DocumentFormatBSON
		default:
			return "", "", collections.CompressionBalanceAuto, fmt.Errorf("treedb/sql: unsupported DSN format %q", f)
		}
	}
	durability := strings.ToLower(strings.TrimSpace(q.Get("durability")))
	var hasProfile bool
	var prevKey string
	for _, key := range []string{"compression_profile", "compression_goal"} {
		vals, ok := q[key]
		if !ok {
			continue
		}
		for _, raw := range vals {
			parsed, err := treedb.ParseCompressionBalanceProfile(raw)
			if err != nil {
				return "", "", collections.CompressionBalanceAuto, fmt.Errorf("treedb/sql: invalid DSN %s %q: %w", key, raw, err)
			}
			if hasProfile && parsed != compProfile {
				return "", "", collections.CompressionBalanceAuto, fmt.Errorf("treedb/sql: conflicting DSN %s (%s) and %s (%s)", prevKey, compProfile, key, parsed)
			}
			compProfile = parsed
			hasProfile = true
			prevKey = key
		}
	}
	return format, durability, compProfile, nil
}

func parseDSN(dsn string) (dir string, format collections.DocumentFormat, durability string, err error) {
	dir, format, durability, _, err = parseDSNWithCompression(dsn)
	return dir, format, durability, err
}

func parseDSNWithCompression(dsn string) (dir string, format collections.DocumentFormat, durability string, compProfile collections.CompressionBalanceProfile, err error) {
	dsn = strings.TrimSpace(dsn)
	if dsn == "" {
		return "", "", "", collections.CompressionBalanceAuto, fmt.Errorf("treedb/sql: empty DSN")
	}
	format = collections.DocumentFormatJSON
	compProfile = collections.CompressionBalanceAuto
	if strings.HasPrefix(dsn, "file://") {
		rest := strings.TrimPrefix(dsn, "file://")
		var rawQuery string
		if isRawWindowsDrivePath(rest) {
			// Accept raw Windows paths passed directly as file://C:\path?query
			// without failing url.Parse on the drive colon.
			if qIdx := strings.IndexByte(rest, '?'); qIdx >= 0 {
				rawQuery = rest[qIdx+1:]
				rest = rest[:qIdx]
			}
			dir = rest
		} else {
			u, uerr := url.Parse(dsn)
			if uerr != nil {
				return "", "", "", collections.CompressionBalanceAuto, fmt.Errorf("treedb/sql: invalid DSN %q: %w", dsn, uerr)
			}
			dir = u.Host + u.Path
			if u.Host == "" && len(dir) >= 3 && dir[0] == '/' && isASCIIAlpha(dir[1]) && dir[2] == ':' {
				// Standard triple-slash Windows file URI (file:///C:/Users/Jane%20Doe/db):
				// preserve url.Parse percent-decoding and strip the leading slash.
				dir = dir[1:]
			}
			rawQuery = u.RawQuery
		}
		format, durability, compProfile, err = parseDSNQueryParams(rawQuery)
		if err != nil {
			return "", "", "", collections.CompressionBalanceAuto, err
		}
	} else {
		// Bare directory path (optionally with ?query).
		if qIdx := strings.IndexByte(dsn, '?'); qIdx >= 0 {
			dir = dsn[:qIdx]
			format, durability, compProfile, err = parseDSNQueryParams(dsn[qIdx+1:])
			if err != nil {
				return "", "", "", collections.CompressionBalanceAuto, err
			}
		} else {
			dir = dsn
		}
	}
	if dir == "" {
		return "", "", "", collections.CompressionBalanceAuto, fmt.Errorf("treedb/sql: DSN missing directory path")
	}
	return dir, format, durability, compProfile, nil
}

func isRawWindowsDrivePath(p string) bool {
	return len(p) >= 2 && isASCIIAlpha(p[0]) && p[1] == ':'
}

func isASCIIAlpha(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z')
}

// --- Connection ---

type sqlLocalSessionUndo struct {
	key                string
	prevVal            string
	hadPrev            bool
	local              bool
	isSearchPath       bool
	prevSearchPath     []string
	prevSearchPathSet  bool
	isBuiltin          bool
	prevAggMetaMode    aggregateMetadataMode
	prevAggMetaModeSet bool
	prevMaxMemBytes    int64
}

type sqlSavepoint struct {
	name                    string
	stagedTemplateJSON      map[string]map[string][]byte
	txDDLOpsLen             int
	txTempTables            map[string]bool
	txStagedCreateRefs      map[string]struct{}
	txStagedSerial          map[string]map[string]int64
	txTypeBindings          map[string]map[string]string
	txTypeSnapshots         map[string]map[string][]byte
	txCompressionProfilesTx *collections.Transaction
	txCompressionProfiles   map[string]collections.CompressionBalanceProfile
	txConstraintMode        map[string]bool
	txConstraintAllDeferred *bool
	txDeferredFKChecksLen   int
	txLocalSessionUndoLen   int
	searchPath              []string
	searchPathSet           bool
	xactAdvLocks            map[advisoryHoldKey]int
}

type sqlConn struct {
	connector                   *Connector
	closeConnectorOnConnClose   bool
	activeTx                    *collections.Transaction
	txStartMicros               int64
	inReadOnlyTx                bool
	txManagedByDriver           bool
	inAutocommitConstraintTx    bool
	stagedTemplateJSON          map[string]map[string][]byte
	stagedTemplateJSONReuse     map[string]map[string][]byte
	stagedTemplateJSONSlab      []byte
	stagedTemplateJSONChunks    [][]byte
	stagedTemplateJSONOversized bool
	stagedTemplateJSONTooLarge  bool
	savepoints                  []sqlSavepoint
	txDDLOps                    []txDDLOp
	txTempTables                map[string]bool
	txStagedCreateRefs          map[string]struct{}
	txStagedSerial              map[string]map[string]int64
	txTypeBindings              map[string]map[string]string
	txTypeSnapshots             map[string]map[string][]byte
	txCompressionProfilesTx     *collections.Transaction
	txCompressionProfiles       map[string]collections.CompressionBalanceProfile
	txConstraintMode            map[string]bool
	txConstraintAllDeferred     *bool
	txDeferredFKChecks          []deferredFKCheck
	txDDLUnlock                 func()
	tempMu                      sync.Mutex
	tempTables                  map[string]uint64
	advisoryMu                  sync.Mutex
	advClosed                   bool
	advTable                    *advisoryLockTable
	advTableShared              bool
	advAutoXactDepth            int
	txAbortedByDeadlock         bool
	sessAdvLocks                map[advisoryHoldKey]int
	xactAdvLocks                map[advisoryHoldKey]int
	beforeCommitTestHook        func()
	seqSess                     *seqSession
	prepared                    map[string]*PrepareStmt // SQL-level PREPARE registry (prepare_stmt.go)
	searchPath                  []string                // session search_path (schema_ddl_w7.go)
	searchPathSet               bool
	sessionParams               map[string]string
	txLocalSessionUndo          []sqlLocalSessionUndo
	inStmtSessionUndo           bool
	lastOnConflictInserted      int64
	lastOnConflictUpdated       int64
	aggMetaMode                 aggregateMetadataMode
	aggMetaModeSet              bool
	sessionMaxMemBytes          int64
	sessionSettingsCache        connSessionSettingsCache

	paramBuf        []ParamValue
	streamRows      streamedRows
	streamRowsInUse bool
}

var (
	_ driver.Conn               = (*sqlConn)(nil)
	_ driver.QueryerContext     = (*sqlConn)(nil)
	_ driver.ExecerContext      = (*sqlConn)(nil)
	_ driver.ConnPrepareContext = (*sqlConn)(nil)
	_ driver.ConnBeginTx        = (*sqlConn)(nil)
	_ driver.SessionResetter    = (*sqlConn)(nil)
	_ driver.NamedValueChecker  = (*sqlConn)(nil)
)

func (c *sqlConn) Prepare(queryStr string) (driver.Stmt, error) {
	return c.PrepareContext(context.Background(), queryStr)
}

func (c *sqlConn) PrepareContext(ctx context.Context, queryStr string) (driver.Stmt, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	stmt, err := c.connector.cfg.parseCache.Parse(queryStr)
	if err != nil {
		return nil, err
	}
	return &sqlStmt{
		conn: c,
		raw:  queryStr,
		ast:  stmt,
	}, nil
}

func (c *sqlConn) trackTempTable(name string, ownerToken uint64) {
	if ownerToken == 0 {
		return
	}
	c.tempMu.Lock()
	if c.tempTables == nil {
		c.tempTables = make(map[string]uint64)
	}
	c.tempTables[name] = ownerToken
	c.tempMu.Unlock()
}

func (c *sqlConn) untrackTempTable(name string) {
	c.tempMu.Lock()
	delete(c.tempTables, name)
	c.tempMu.Unlock()
}

func (c *sqlConn) dropTempTables(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	c.tempMu.Lock()
	if len(c.tempTables) == 0 {
		c.tempMu.Unlock()
		return nil
	}
	type ownedTemp struct {
		name  string
		token uint64
	}
	tracked := make([]ownedTemp, 0, len(c.tempTables))
	for name, token := range c.tempTables {
		tracked = append(tracked, ownedTemp{name: name, token: token})
	}
	c.tempMu.Unlock()

	if c.connector == nil || c.connector.mgr == nil {
		c.tempMu.Lock()
		for _, item := range tracked {
			if c.tempTables[item.name] == item.token {
				delete(c.tempTables, item.name)
			}
		}
		c.tempMu.Unlock()
		return nil
	}
	var firstErr error
	for _, item := range tracked {
		err := execDropOwnedTempTable(ctx, c.connector.mgr, item.name, item.token)
		if err == nil || errors.Is(err, collections.ErrCollectionNotFound) {
			c.connector.invalidateCollection(item.name)
			c.tempMu.Lock()
			if c.tempTables[item.name] == item.token {
				delete(c.tempTables, item.name)
			}
			c.tempMu.Unlock()
			continue
		}
		if firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func validateExplainOptions(opts *ExplainOptions) error {
	if opts == nil || opts.Format == "" || strings.EqualFold(opts.Format, "TEXT") {
		return nil
	}
	return fmt.Errorf("%w: EXPLAIN FORMAT %s is not supported (only TEXT is supported)", ErrUnsupportedSQL, opts.Format)
}

func countDriverRows(rows driver.Rows) (int, error) {
	defer func() { _ = rows.Close() }()
	dest := make([]driver.Value, len(rows.Columns()))
	count := 0
	for {
		err := rows.Next(dest)
		if errors.Is(err, io.EOF) {
			return count, nil
		}
		if err != nil {
			return 0, err
		}
		count++
	}
}

func appendExplainAnalyzeNotes(plan query.ExplainPlan, opts *ExplainOptions, rowCount int, elapsed time.Duration) query.ExplainPlan {
	notes := make([]string, len(plan.Notes), len(plan.Notes)+2)
	copy(notes, plan.Notes)
	notes = append(notes, fmt.Sprintf("analyze: rows=%d", rowCount))
	if opts == nil || opts.Timing == nil || *opts.Timing {
		notes = append(notes, fmt.Sprintf("actual_time=%s", elapsed))
	}
	plan.Notes = notes
	return plan
}

func canonicalSessionParamKey(key string) string {
	lower := strings.ToLower(strings.TrimSpace(key))
	if lower == "treedb.max_memory_bytes" {
		return "max_memory_bytes"
	}
	return lower
}

func isUnsupportedDirectTxnSetting(key string) bool {
	switch key {
	case "default_transaction_isolation",
		"transaction_isolation",
		"default_transaction_read_only",
		"transaction_read_only",
		"default_transaction_deferrable",
		"transaction_deferrable":
		return true
	}
	return false
}

func (c *sqlConn) resetConnSessionParam(key string, isLocal bool) error {
	key = canonicalSessionParamKey(key)
	if isUnsupportedDirectTxnSetting(key) {
		return schemaErr("0A000", "set_config(%q, NULL, ...) is not supported on direct database/sql connections", key)
	}
	if isLocal && c.activeTx == nil && !c.inStmtSessionUndo {
		return nil
	}
	isBuiltin := key == "treedb.aggregate_metadata" || key == "max_memory_bytes"
	if c.activeTx != nil || c.inStmtSessionUndo {
		prevVal, hadPrev := c.sessionParams[key]
		c.txLocalSessionUndo = append(c.txLocalSessionUndo, sqlLocalSessionUndo{
			key:                key,
			prevVal:            prevVal,
			hadPrev:            hadPrev,
			local:              isLocal,
			isBuiltin:          isBuiltin,
			prevAggMetaMode:    c.aggMetaMode,
			prevAggMetaModeSet: c.aggMetaModeSet,
			prevMaxMemBytes:    c.sessionMaxMemBytes,
		})
	}
	if c.sessionParams != nil {
		delete(c.sessionParams, key)
	}
	switch key {
	case "treedb.aggregate_metadata":
		c.aggMetaMode = aggMetaAuto
		c.aggMetaModeSet = false
	case "max_memory_bytes":
		c.sessionMaxMemBytes = 0
	}
	c.invalidateSessionSettingsCache()
	return nil
}

func (c *sqlConn) setConnSessionParam(key, value string, isLocal bool) (string, error) {
	key = canonicalSessionParamKey(key)
	switch key {
	case "max_memory_bytes":
		if _, err := parseMemoryBytesValue(value); err != nil {
			return "", err
		}
	case "treedb.aggregate_metadata":
		if _, err := parseAggMetaMode(value); err != nil {
			return "", err
		}
	default:
		if isUnsupportedDirectTxnSetting(key) {
			return "", schemaErr("0A000", "set_config(%q, ...) is not supported on direct database/sql connections", key)
		}
	}
	if isLocal && c.activeTx == nil && !c.inStmtSessionUndo {
		return value, nil
	}
	if c.activeTx != nil || c.inStmtSessionUndo {
		prevVal, hadPrev := c.sessionParams[key]
		c.txLocalSessionUndo = append(c.txLocalSessionUndo, sqlLocalSessionUndo{
			key:     key,
			prevVal: prevVal,
			hadPrev: hadPrev,
			local:   isLocal,
		})
	}
	if c.sessionParams == nil {
		c.sessionParams = make(map[string]string)
	}
	c.sessionParams[key] = value
	c.invalidateSessionSettingsCache()
	return value, nil
}

func (c *sqlConn) detachTxLocalSessionUndo() []sqlLocalSessionUndo {
	undo := c.txLocalSessionUndo
	c.txLocalSessionUndo = nil
	return undo
}

func (c *sqlConn) restoreLocalSessionParams() {
	c.rollbackLocalSessionParamsTo(0)
}

func (c *sqlConn) setSearchPathWithUndo(stmt *SetSearchPathStmt, allowLocal bool) {
	if stmt.Local && c.activeTx == nil && !allowLocal && !c.inStmtSessionUndo {
		return
	}
	if c.activeTx != nil || c.inStmtSessionUndo {
		c.txLocalSessionUndo = append(c.txLocalSessionUndo, sqlLocalSessionUndo{
			key:               "search_path",
			local:             stmt.Local,
			isSearchPath:      true,
			prevSearchPath:    append([]string(nil), c.searchPath...),
			prevSearchPathSet: c.searchPathSet,
		})
	}
	if stmt.ResetToDefault {
		c.searchPath, c.searchPathSet = nil, false
		c.invalidateSessionSettingsCache()
		return
	}
	c.searchPath = append([]string(nil), stmt.Schemas...)
	c.searchPathSet = true
	c.invalidateSessionSettingsCache()
}

func (c *sqlConn) applySessionUndoSlice(undo []sqlLocalSessionUndo, committed bool) {
	if len(undo) == 0 {
		return
	}
	var nonLocalSeen map[string]struct{}
	for i := len(undo) - 1; i >= 0; i-- {
		u := undo[i]
		if committed {
			if !u.local {
				if nonLocalSeen == nil {
					nonLocalSeen = make(map[string]struct{})
				}
				nonLocalSeen[u.key] = struct{}{}
				continue
			}
			if _, skip := nonLocalSeen[u.key]; skip {
				continue
			}
		}
		if u.isSearchPath {
			c.searchPath = append([]string(nil), u.prevSearchPath...)
			c.searchPathSet = u.prevSearchPathSet
			continue
		}
		if u.isBuiltin {
			switch u.key {
			case "treedb.aggregate_metadata":
				c.aggMetaMode = u.prevAggMetaMode
				c.aggMetaModeSet = u.prevAggMetaModeSet
			case "max_memory_bytes":
				c.sessionMaxMemBytes = u.prevMaxMemBytes
			}
		}
		if u.hadPrev {
			if c.sessionParams == nil {
				c.sessionParams = make(map[string]string)
			}
			c.sessionParams[u.key] = u.prevVal
		} else {
			delete(c.sessionParams, u.key)
		}
	}
	c.invalidateSessionSettingsCache()
}

func (c *sqlConn) rollbackLocalSessionParamsTo(undoLen int) {
	if undoLen < 0 || undoLen > len(c.txLocalSessionUndo) {
		return
	}
	for i := len(c.txLocalSessionUndo) - 1; i >= undoLen; i-- {
		u := c.txLocalSessionUndo[i]
		if u.isSearchPath {
			c.searchPath = append([]string(nil), u.prevSearchPath...)
			c.searchPathSet = u.prevSearchPathSet
			continue
		}
		if u.isBuiltin {
			switch u.key {
			case "treedb.aggregate_metadata":
				c.aggMetaMode = u.prevAggMetaMode
				c.aggMetaModeSet = u.prevAggMetaModeSet
			case "max_memory_bytes":
				c.sessionMaxMemBytes = u.prevMaxMemBytes
			}
		}
		if u.hadPrev {
			if c.sessionParams == nil {
				c.sessionParams = make(map[string]string)
			}
			c.sessionParams[u.key] = u.prevVal
		} else {
			delete(c.sessionParams, u.key)
		}
	}
	c.txLocalSessionUndo = c.txLocalSessionUndo[:undoLen]
	c.invalidateSessionSettingsCache()
}

func (c *sqlConn) Close() error {
	c.clearSessionSettingsCache()
	c.seqSess = nil
	c.searchPath = nil
	c.searchPathSet = false
	c.sessionParams = nil
	c.txLocalSessionUndo = nil
	c.prepared = nil
	c.advAutoXactDepth = 0
	c.txAbortedByDeadlock = false
	abortErr := c.abortActiveTx()
	c.stagedTemplateJSONReuse = nil
	c.stagedTemplateJSONSlab = nil
	c.stagedTemplateJSONChunks = nil
	c.stagedTemplateJSONOversized = false
	c.stagedTemplateJSONTooLarge = false
	c.txManagedByDriver = false
	c.releaseAllAdvisoryLocks(true)
	if err := c.dropTempTables(context.Background()); err != nil && abortErr == nil {
		abortErr = err
	}
	if c.closeConnectorOnConnClose {
		if err := c.connector.Close(); err != nil && abortErr == nil {
			abortErr = err
		}
	}
	return abortErr
}

func (c *sqlConn) ResetSession(ctx context.Context) error {
	c.invalidateSessionSettingsCache()
	c.seqSess = nil
	c.prepared = nil
	c.searchPath = nil
	c.searchPathSet = false
	c.sessionParams = nil
	c.txLocalSessionUndo = nil
	c.aggMetaMode = aggMetaAuto
	c.aggMetaModeSet = false
	c.sessionMaxMemBytes = 0
	c.advAutoXactDepth = 0
	c.txAbortedByDeadlock = false
	abortErr := c.abortActiveTxWithContext(ctx)
	c.txManagedByDriver = false
	c.releaseAllAdvisoryLocks(false)
	if err := c.dropTempTables(ctx); err != nil {
		return driver.ErrBadConn
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	return abortErr
}

func (c *sqlConn) Begin() (driver.Tx, error) {
	return c.beginMVCC(context.Background(), driver.TxOptions{})
}

func (c *sqlConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	return c.beginMVCC(ctx, opts)
}

// CheckNamedValue implements driver.NamedValueChecker so []float32 vectors
// (and standard Go scalars) pass directly without string conversion.
func (c *sqlConn) CheckNamedValue(nv *driver.NamedValue) error {
	return checkNamedValue(nv)
}

func checkNamedValue(nv *driver.NamedValue) error {
	switch v := nv.Value.(type) {
	case nil, bool, int, int8, int16, int32, int64,
		uint8, uint16, uint32,
		float32, float64, string, []byte, time.Time,
		[]float32:
		return nil
	case uint:
		if uint64(v) > math.MaxInt64 {
			return fmt.Errorf("treedb/sql: uint parameter %d overflows int64", v)
		}
		return nil
	case uint64:
		if v > math.MaxInt64 {
			return fmt.Errorf("treedb/sql: uint64 parameter %d overflows int64", v)
		}
		return nil
	default:
		return driver.ErrSkip
	}
}

func (c *sqlConn) QueryContext(ctx context.Context, queryStr string, args []driver.NamedValue) (driver.Rows, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c.txAbortedByDeadlock {
		return nil, schemaErr("25P02", "current transaction is aborted due to deadlock, commands ignored until end of transaction block")
	}
	if showKind, ok := matchSQLSessionShow(queryStr); ok {
		return c.querySessionShow(ctx, showKind, args)
	}
	stmt, err := c.connector.cfg.parseCache.Parse(queryStr)
	if err != nil {
		return nil, err
	}
	undoActive, prevInStmt, undoStart := c.beginAutocommitSessionUndo(ctx)
	rows, err := c.execQueryAST(ctx, stmt, args)
	c.finishAutocommitSessionUndo(undoActive, prevInStmt, undoStart, err)
	return rows, err
}

func (c *sqlConn) beginAutocommitSessionUndo(ctx context.Context) (active, prevInStmt bool, undoStart int) {
	if ImplicitBatchFromContext(ctx) {
		return false, false, 0
	}
	prev := c.inStmtSessionUndo
	start := len(c.txLocalSessionUndo)
	if c.activeTx == nil {
		c.inStmtSessionUndo = true
	}
	return true, prev, start
}

func (c *sqlConn) finishAutocommitSessionUndo(active, prevInStmt bool, undoStart int, err error) {
	if !active {
		return
	}
	c.inStmtSessionUndo = prevInStmt
	if c.activeTx == nil {
		if undoStart <= len(c.txLocalSessionUndo) {
			undo := append([]sqlLocalSessionUndo(nil), c.txLocalSessionUndo[undoStart:]...)
			c.txLocalSessionUndo = c.txLocalSessionUndo[:undoStart]
			if len(undo) > 0 {
				c.applySessionUndoSlice(undo, err == nil)
			}
		}
		return
	}
	if err != nil {
		c.rollbackLocalSessionParamsTo(undoStart)
	}
}

func (c *sqlConn) ExecContext(ctx context.Context, queryStr string, args []driver.NamedValue) (driver.Result, error) {
	return c.execContextCore(ctx, queryStr, nil, false, args)
}

func (c *sqlConn) execContextParams(ctx context.Context, queryStr string, params []ParamValue) (driver.Result, error) {
	return c.execContextCore(ctx, queryStr, params, true, nil)
}

func (c *sqlConn) execContextCore(ctx context.Context, queryStr string, params []ParamValue, useParams bool, args []driver.NamedValue) (driver.Result, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	parts, err := splitSQLStatements(queryStr)
	if err != nil {
		return nil, err
	}
	argCount := len(args)
	if useParams {
		argCount = len(params)
	}
	if c.txAbortedByDeadlock {
		if len(parts) <= 1 {
			if kind, ok := matchSQLTxnControl(queryStr); ok {
				rawArgs := args
				if useParams && len(params) > 0 {
					rawArgs = paramValuesToNamedValues(params)
				}
				return c.execSQLTxnControl(ctx, kind, rawArgs)
			}
			if kind, spName, matched, err := matchSQLSavepointControl(queryStr); matched {
				if err != nil {
					return nil, err
				}
				rawArgs := args
				if useParams && len(params) > 0 {
					rawArgs = paramValuesToNamedValues(params)
				}
				return c.execSQLSavepointControl(ctx, kind, spName, rawArgs)
			}
		}
		return nil, schemaErr("25P02", "current transaction is aborted due to deadlock, commands ignored until end of transaction block")
	}
	if len(parts) > 1 {
		if c.activeTx != nil || c.inReadOnlyTx {
			return nil, fmt.Errorf("%w: multi-statement batches are not permitted inside a transaction", ErrTransactionsUnsupported)
		}
		type parsedBatchPart struct {
			txnKind    sqlTxnControlKind
			isTxn      bool
			sessionCmd sqlSessionSettingCmd
			isSession  bool
			stmt       Stmt
			parseErr   error
			nParams    int
		}
		parsed := make([]parsedBatchPart, len(parts))
		remainingParams := argCount
		tooManyParams := false
		hasParseErr := false
		for i, part := range parts {
			if kind, ok := matchSQLTxnControl(part); ok {
				parsed[i] = parsedBatchPart{txnKind: kind, isTxn: true}
				continue
			}
			if sessCmd, matched, sessErr := matchSQLSessionSet(part); matched {
				if sessErr != nil {
					parsed[i] = parsedBatchPart{parseErr: sessErr}
					hasParseErr = true
					continue
				}
				parsed[i] = parsedBatchPart{sessionCmd: sessCmd, isSession: true}
				continue
			}
			stmt, err := c.connector.cfg.parseCache.Parse(part)
			if err != nil {
				parsed[i] = parsedBatchPart{parseErr: err}
				hasParseErr = true
				continue
			}
			nParams := stmtNumParams(stmt)
			if nParams > 0 {
				if nParams > remainingParams {
					tooManyParams = true
				} else {
					remainingParams -= nParams
				}
			}
			parsed[i] = parsedBatchPart{stmt: stmt, nParams: nParams}
		}
		if !hasParseErr && (tooManyParams || remainingParams != 0) {
			if tooManyParams {
				return nil, fmt.Errorf("%w: statement batch requires more than %d arguments", ErrSyntax, argCount)
			}
			expected := argCount - remainingParams
			return nil, fmt.Errorf("%w: expected %d statement arguments, got %d", ErrSyntax, expected, argCount)
		}
		// Any transaction opened during this batch must be rolled back if a
		// subsequent statement in the batch fails, so a failed batch never
		// leaves an orphaned open transaction on the connection.
		rollbackBatchTx := func() {
			if c.activeTx != nil || c.inReadOnlyTx {
				_ = c.abortActiveTxWithContext(ctx)
			}
		}
		var lastRes driver.Result = driver.RowsAffected(0)
		argOff := 0
		for _, p := range parsed {
			if err := ctx.Err(); err != nil {
				rollbackBatchTx()
				return nil, err
			}
			if p.isTxn {
				res, err := c.execSQLTxnControl(ctx, p.txnKind, nil)
				if err != nil {
					rollbackBatchTx()
					return nil, err
				}
				lastRes = res
				continue
			}
			if p.isSession {
				res, err := c.execSessionSetting(p.sessionCmd, nil)
				if err != nil {
					rollbackBatchTx()
					return nil, err
				}
				lastRes = res
				continue
			}
			if p.parseErr != nil {
				rollbackBatchTx()
				return nil, p.parseErr
			}
			undoActive, prevInStmt, undoStart := c.beginAutocommitSessionUndo(ctx)
			var (
				res driver.Result
				err error
			)
			if useParams {
				var stmtParams []ParamValue
				if p.nParams > 0 {
					if p.nParams > len(params)-argOff {
						c.finishAutocommitSessionUndo(undoActive, prevInStmt, undoStart, ErrSyntax)
						rollbackBatchTx()
						return nil, fmt.Errorf("%w: statement requires %d arguments, only %d remaining", ErrSyntax, p.nParams, len(params)-argOff)
					}
					stmtParams = params[argOff : argOff+p.nParams]
					argOff += p.nParams
				}
				res, err = c.execDMLASTParams(ctx, p.stmt, stmtParams)
			} else {
				var stmtArgs []driver.NamedValue
				if p.nParams > 0 {
					if p.nParams > len(args)-argOff {
						c.finishAutocommitSessionUndo(undoActive, prevInStmt, undoStart, ErrSyntax)
						rollbackBatchTx()
						return nil, fmt.Errorf("%w: statement requires %d arguments, only %d remaining", ErrSyntax, p.nParams, len(args)-argOff)
					}
					stmtArgs = args[argOff : argOff+p.nParams]
					argOff += p.nParams
				}
				res, err = c.execDMLAST(ctx, p.stmt, stmtArgs)
			}
			c.finishAutocommitSessionUndo(undoActive, prevInStmt, undoStart, err)
			if err != nil {
				rollbackBatchTx()
				return nil, err
			}
			lastRes = res
		}
		if argOff != argCount {
			rollbackBatchTx()
			return nil, fmt.Errorf("%w: expected %d statement arguments, got %d", ErrSyntax, argOff, argCount)
		}
		return lastRes, nil
	}
	if kind, ok := matchSQLTxnControl(queryStr); ok {
		rawArgs := args
		if useParams && len(params) > 0 {
			rawArgs = paramValuesToNamedValues(params)
		}
		return c.execSQLTxnControl(ctx, kind, rawArgs)
	}
	if kind, spName, matched, err := matchSQLSavepointControl(queryStr); matched {
		if err != nil {
			return nil, err
		}
		rawArgs := args
		if useParams && len(params) > 0 {
			rawArgs = paramValuesToNamedValues(params)
		}
		return c.execSQLSavepointControl(ctx, kind, spName, rawArgs)
	}
	if sessCmd, matched, err := matchSQLSessionSet(queryStr); matched {
		if err != nil {
			return nil, err
		}
		rawArgs := args
		if useParams && len(params) > 0 {
			rawArgs = paramValuesToNamedValues(params)
		}
		return c.execSessionSetting(sessCmd, rawArgs)
	}
	if IsCopyFromFileStatement(queryStr) {
		rawArgs := args
		if useParams && len(params) > 0 {
			rawArgs = paramValuesToNamedValues(params)
		}
		return c.execCopyFromFile(ctx, queryStr, rawArgs)
	}
	stmt, err := c.connector.cfg.parseCache.Parse(queryStr)
	if err != nil {
		return nil, err
	}
	undoActive, prevInStmt, undoStart := c.beginAutocommitSessionUndo(ctx)
	var res driver.Result
	if useParams {
		res, err = c.execDMLASTParams(ctx, stmt, params)
	} else {
		res, err = c.execDMLAST(ctx, stmt, args)
	}
	c.finishAutocommitSessionUndo(undoActive, prevInStmt, undoStart, err)
	return res, err
}

func (c *sqlConn) execQueryAST(ctx context.Context, stmt Stmt, args []driver.NamedValue) (driver.Rows, error) {
	return c.execQueryASTCore(ctx, stmt, nil, false, args)
}

func (c *sqlConn) execQueryASTParams(ctx context.Context, stmt Stmt, params []ParamValue) (driver.Rows, error) {
	return c.execQueryASTCore(ctx, stmt, params, true, nil)
}

func (c *sqlConn) execQueryASTCore(ctx context.Context, stmt Stmt, params []ParamValue, useParams bool, args []driver.NamedValue) (driver.Rows, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c.txAbortedByDeadlock {
		return nil, schemaErr("25P02", "current transaction is aborted due to deadlock, commands ignored until end of transaction block")
	}
	if c.activeTx == nil && c.advAutoXactDepth == 0 {
		c.advAutoXactDepth++
		defer func() {
			c.advAutoXactDepth--
			if c.activeTx == nil {
				c.releaseAllXactAdvisoryLocks()
			}
		}()
	}
	argCount := len(args)
	if useParams {
		argCount = len(params)
	}
	if isPreparedCommandStmt(stmt) {
		rawArgs := args
		if useParams {
			rawArgs = paramValuesToNamedValues(params)
		}
		return c.queryPreparedCommand(ctx, stmt, rawArgs)
	}
	if _, ok := stmt.(*ShowSearchPathStmt); ok {
		if argCount != 0 {
			return nil, fmt.Errorf("%w: SHOW search_path takes no arguments, got %d", ErrSyntax, argCount)
		}
		return &showSearchPathRows{val: c.formatSearchPath()}, nil
	}
	ctx = c.withConnStatementContext(ctx, stmt)
	if resolved, err := c.resolveStmtSearchPath(ctx, stmt); err != nil {
		return nil, err
	} else {
		stmt = resolved
	}
	if expDML, ok := stmt.(*ExplainDMLStmt); ok {
		rawArgs := args
		if useParams {
			rawArgs = paramValuesToNamedValues(params)
		}
		return c.execExplainDML(ctx, expDML, rawArgs)
	}
	if expanded, err := expandUserFunctionsInStmt(ctx, c.connector.mgr, stmt); err != nil {
		return nil, err
	} else {
		stmt = expanded
	}
	if err := checkNotMatViewDML(ctx, c.connector.mgr, stmt); err != nil {
		return nil, err
	}
	if sel, ok := stmt.(*SelectStmt); ok {
		if err := checkSelectMatViewsPopulated(ctx, c.connector.mgr, sel); err != nil {
			return nil, err
		}
	}
	if c.activeTx != nil {
		if useParams {
			return c.execQueryASTInTxParams(ctx, stmt, params)
		}
		return c.execQueryASTInTx(ctx, stmt, args)
	}
	if s, ok := stmt.(*ShowCreateTableStmt); ok {
		if argCount != 0 {
			return nil, fmt.Errorf("%w: SHOW CREATE TABLE takes no arguments, got %d", ErrSyntax, argCount)
		}
		return execShowCreateTableWithDefault(ctx, c.connector.mgr, s.Table, c.connector.cfg.defaultCompressionProfile)
	}
	if _, ok := stmt.(*ShowTablesStmt); ok {
		if argCount != 0 {
			return nil, fmt.Errorf("%w: SHOW TABLES takes no arguments, got %d", ErrSyntax, argCount)
		}
		tables, err := ListTables(ctx, c.connector.mgr)
		if err != nil {
			return nil, err
		}
		return &showTablesRows{tables: tables}, nil
	}
	switch s := stmt.(type) {
	case *InsertStmt:
		if len(s.Returning) == 0 {
			return nil, fmt.Errorf("%w: Query requires a SELECT, EXPLAIN SELECT, SHOW TABLES, or DML RETURNING statement", ErrSyntax)
		}
		if c.inReadOnlyTx {
			return nil, fmt.Errorf("%w: write statements are not permitted in read-only transactions", ErrTransactionsUnsupported)
		}
		if argCount != s.NumParam {
			return nil, fmt.Errorf("%w: expected %d query arguments, got %d", ErrSyntax, s.NumParam, argCount)
		}
		var err error
		s, err = rewriteInsertForView(ctx, c.connector.mgr, s)
		if err != nil {
			return nil, err
		}
		stmt = s
		if _, isPart, pErr := lookupPartitionedParent(c.connector.mgr, s.Table); pErr != nil {
			return nil, pErr
		} else if isPart || c.tableInvolvesConstraints(s.Table, s.OnConflict != nil) || tableHasTriggers(c.connector.mgr, s.Table) {
			return c.execAutocommitQueryInConstraintTx(ctx, func() (driver.Rows, error) {
				if useParams {
					return c.execQueryASTInTxParams(ctx, stmt, params)
				}
				return c.execQueryASTInTx(ctx, stmt, args)
			})
		}
		if !useParams {
			params, err = convertNamedValues(args)
			if err != nil {
				return nil, err
			}
		}
		return execInsertReturning(ctx, c.connector.mgr, s, params, c.connector.cfg.defaultFormat, c.effectiveQueryOptsWithCtx(ctx))
	case *UpdateStmt:
		if len(s.Returning) == 0 {
			return nil, fmt.Errorf("%w: Query requires a SELECT, EXPLAIN SELECT, SHOW TABLES, or DML RETURNING statement", ErrSyntax)
		}
		if c.inReadOnlyTx {
			return nil, fmt.Errorf("%w: write statements are not permitted in read-only transactions", ErrTransactionsUnsupported)
		}
		if argCount != s.NumParam {
			return nil, fmt.Errorf("%w: expected %d query arguments, got %d", ErrSyntax, s.NumParam, argCount)
		}
		var err error
		s, err = rewriteUpdateForView(ctx, c.connector.mgr, s)
		if err != nil {
			return nil, err
		}
		stmt = s
		if _, isPart, pErr := lookupPartitionedParent(c.connector.mgr, s.Table); pErr != nil {
			return nil, pErr
		} else if isPart || c.tableInvolvesConstraints(s.Table, true) || c.updateTouchesTablePrimaryKey(s.Table, s.Assignments) || tableHasTriggers(c.connector.mgr, s.Table) {
			return c.execAutocommitQueryInConstraintTx(ctx, func() (driver.Rows, error) {
				if useParams {
					return c.execQueryASTInTxParams(ctx, stmt, params)
				}
				return c.execQueryASTInTx(ctx, stmt, args)
			})
		}
		if !useParams {
			params, err = convertNamedValues(args)
			if err != nil {
				return nil, err
			}
		}
		rows, st, err := execUpdateReturning(ctx, c.connector.mgr, s, params, c.effectiveQueryOptsWithCtx(ctx), c.connector.cfg.dmlChunkSize)
		c.connector.recordUpdateStats(st)
		return rows, err
	case *DeleteStmt:
		if len(s.Returning) == 0 {
			return nil, fmt.Errorf("%w: Query requires a SELECT, EXPLAIN SELECT, SHOW TABLES, or DML RETURNING statement", ErrSyntax)
		}
		if c.inReadOnlyTx {
			return nil, fmt.Errorf("%w: write statements are not permitted in read-only transactions", ErrTransactionsUnsupported)
		}
		if argCount != s.NumParam {
			return nil, fmt.Errorf("%w: expected %d query arguments, got %d", ErrSyntax, s.NumParam, argCount)
		}
		var err error
		s, err = rewriteDeleteForView(ctx, c.connector.mgr, s)
		if err != nil {
			return nil, err
		}
		stmt = s
		if _, isPart, pErr := lookupPartitionedParent(c.connector.mgr, s.Table); pErr != nil {
			return nil, pErr
		} else if isPart || c.tableInvolvesConstraints(s.Table, true) || tableHasTriggers(c.connector.mgr, s.Table) {
			return c.execAutocommitQueryInConstraintTx(ctx, func() (driver.Rows, error) {
				if useParams {
					return c.execQueryASTInTxParams(ctx, stmt, params)
				}
				return c.execQueryASTInTx(ctx, stmt, args)
			})
		}
		if !useParams {
			params, err = convertNamedValues(args)
			if err != nil {
				return nil, err
			}
		}
		return execDeleteReturning(ctx, c.connector.mgr, s, params, c.effectiveQueryOptsWithCtx(ctx), c.connector.cfg.dmlChunkSize)
	}
	sel, ok := stmt.(*SelectStmt)
	if !ok {
		return nil, fmt.Errorf("%w: Query requires a SELECT, EXPLAIN SELECT, SHOW TABLES, or DML RETURNING statement", ErrSyntax)
	}
	if argCount != sel.NumParam {
		return nil, fmt.Errorf("%w: expected %d query arguments, got %d", ErrSyntax, sel.NumParam, argCount)
	}
	if !useParams {
		var err error
		params, err = c.convertNamedValuesReuse(args)
		if err != nil {
			return nil, err
		}
		defer c.releaseParamBuf()
	}
	selIsPart, pErr := selectInvolvesPartitionedParent(c.connector.mgr, sel)
	if pErr != nil {
		return nil, pErr
	}
	qopts := c.effectiveQueryOptsWithCtx(ctx)
	if sel.HasExtended || selIsPart || resolvesToVirtualCatalog(ctx, c.connector.mgr, sel.From.Name) || (sel.Join != nil && resolvesToVirtualCatalog(ctx, c.connector.mgr, sel.Join.Table)) {
		if !selectStmtReferencesIDOrDoc(sel) {
			qopts.OmitRowID = true
			qopts.SkipOrderByDocIDTieBreak = true
		}
		return execExtendedSelect(ctx, c.connector.mgr, sel, params, qopts)
	}
	col, colHandle, err := c.connector.acquireCollection(sel.From.Name)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			if _, isView, vErr := lookupView(ctx, c.connector.mgr, sel.From.Name); vErr == nil && isView {
				return execExtendedSelect(ctx, c.connector.mgr, sel, params, qopts)
			}
		}
		return nil, err
	}
	defer c.connector.releaseCollectionHandle(colHandle)
	if sel.Join != nil {
		if _, jErr := c.connector.mgr.OpenCollection(sel.Join.Table); errors.Is(jErr, collections.ErrCollectionNotFound) {
			if _, isView, vErr := lookupView(ctx, c.connector.mgr, sel.Join.Table); vErr == nil && isView {
				return execExtendedSelect(ctx, c.connector.mgr, sel, params, qopts)
			}
		}
		if postJoinUnnestResolvesToJoin(c.connector.mgr, sel, nil) {
			return execExtendedSelect(ctx, c.connector.mgr, sel, params, qopts)
		}
	}
	qopts.OmitRowID = true
	qopts.SkipOrderByDocIDTieBreak = true
	if colHandle != nil {
		qopts.VectorOrdinalFilterCache = colHandle
	}
	if sel.Explain && sel.Join == nil {
		if rows, handled, rerr := tryExecColumnarExplain(ctx, c, col, colHandle, sel, params, qopts); handled {
			return rows, rerr
		}
	}
	if !sel.Explain && sel.Join == nil {
		var pkFast preparedPKFastExec
		if preparePKFastExec(col, sel, params, nil, &pkFast) {
			outCols := slices.Clone(pkFast.shape.outCols)
			sr := c.acquireStreamedRows(outCols, qopts.MaxMemoryBytes)
			sr.setColTypes(inferSelectOutputSQLTypes(col, sel, outCols))
			handled, rerr := runPKFastExec(ctx, col, &pkFast, qopts.MaxScanDocs, sr.appendFn)
			if handled {
				if rerr != nil {
					_ = sr.Close()
					return nil, rerr
				}
				sr.finalize()
				return sr, nil
			}
			_ = sr.Close()
		}
		if read, cols, err := prepareSecondaryRead(ctx, col, sel, params, qopts); err != nil {
			return nil, err
		} else if read != nil {
			sr := c.acquireStreamedRows(cols, qopts.MaxMemoryBytes)
			sr.setColTypes(inferSelectOutputSQLTypes(col, sel, cols))
			if err := streamSecondaryRead(ctx, read, sr.appendFn); err != nil {
				_ = sr.Close()
				return nil, err
			}
			sr.finalize()
			return sr, nil
		}
		if rows, handled, rerr := tryExecQueryReadySQL(ctx, c, col, colHandle, sel, params, qopts); handled {
			return rows, rerr
		}
	}
	cs, err := c.connector.lookupOrCompileSelectPlan(ctx, col, sel, params, qopts, DatabaseNameFromContext(ctx))
	if err != nil {
		return nil, err
	}
	if cs.Explain {
		if err := validateExplainOptions(sel.ExplainOpts); err != nil {
			return nil, err
		}
		plan := cs.Plan.Explain()
		aggMode := c.effectiveAggMetaMode(ctx)
		if sel.ExplainOpts != nil && sel.ExplainOpts.Analyze {
			rowCount := 0
			var execStats *query.ExecutionStats
			start := time.Now()
			if !cs.LimitZero {
				res, err := cs.Plan.Execute(ctx)
				if err != nil {
					return nil, err
				}
				st := res.Stats
				execStats = &st
				n, err := countDriverRows(newQueryRows(cs, res))
				if err != nil {
					return nil, err
				}
				rowCount = n
			}
			elapsed := time.Since(start)
			plan, err = enrichStandardExplainPlan(ctx, cs.Collection, plan, sel.ExplainOpts, aggMode, execStats, elapsed, true)
			if err != nil {
				return nil, err
			}
			plan = appendExplainAnalyzeNotes(plan, sel.ExplainOpts, rowCount, elapsed)
		} else {
			var err error
			plan, err = enrichStandardExplainPlan(ctx, cs.Collection, plan, sel.ExplainOpts, aggMode, nil, 0, false)
			if err != nil {
				return nil, err
			}
		}
		return newExplainRows(cs.Collection, plan), nil
	}
	if cs.LimitZero {
		csCopy := *cs
		csCopy.Columns = slices.Clone(cs.Columns)
		return newQueryRowsWithSelect(&csCopy, sel, nil), nil
	}
	if canStreamSelectRows(cs) {
		cols := cs.Columns
		if len(cols) == 0 {
			cols = cs.Plan.OutputColumns()
		}
		if len(cols) > 0 {
			colsCopy := slices.Clone(cols)
			sr := c.acquireStreamedRows(colsCopy, qopts.MaxMemoryBytes)
			sr.setColTypes(inferSelectOutputSQLTypes(col, sel, colsCopy))
			if _, err := cs.Plan.Stream(ctx, sr.appendFn); err != nil {
				_ = sr.Close()
				return nil, err
			}
			sr.finalize()
			return sr, nil
		}
	}
	res, err := cs.Plan.Execute(ctx)
	if err != nil {
		return nil, err
	}
	csCopy := *cs
	csCopy.Columns = slices.Clone(cs.Columns)
	return newQueryRowsWithSelect(&csCopy, sel, res), nil
}

func (c *sqlConn) applyDefaultCompressionProfile(stmt Stmt) Stmt {
	s, ok := stmt.(*CreateTableStmt)
	if !ok || s == nil {
		return stmt
	}
	if defProf := c.connector.cfg.defaultCompressionProfile; defProf != collections.CompressionBalanceAuto &&
		s.PartitionOf == nil && !hasLikeIncludeStorage(s) && !hasExplicitCompressionOption(s.Options) {
		cp := *s
		opts := append([]DDLOption(nil), s.Options...)
		opts = append(opts, DDLOption{Key: "compression_profile", Value: defProf.String()})
		cp.Options = opts
		return &cp
	}
	return stmt
}

func (c *sqlConn) execDMLAST(ctx context.Context, stmt Stmt, args []driver.NamedValue) (driver.Result, error) {
	return c.execDMLASTCore(ctx, stmt, nil, false, args)
}

func (c *sqlConn) execDMLASTParams(ctx context.Context, stmt Stmt, params []ParamValue) (driver.Result, error) {
	return c.execDMLASTCore(ctx, stmt, params, true, nil)
}

func (c *sqlConn) execDMLASTCore(ctx context.Context, stmt Stmt, params []ParamValue, useParams bool, args []driver.NamedValue) (driver.Result, error) {
	if c.txAbortedByDeadlock {
		return nil, schemaErr("25P02", "current transaction is aborted due to deadlock, commands ignored until end of transaction block")
	}
	if c.activeTx == nil && c.advAutoXactDepth == 0 {
		c.advAutoXactDepth++
		defer func() {
			c.advAutoXactDepth--
			if c.activeTx == nil {
				c.releaseAllXactAdvisoryLocks()
			}
		}()
	}
	argCount := len(args)
	if useParams {
		argCount = len(params)
	}
	if isPreparedCommandStmt(stmt) {
		rawArgs := args
		if useParams {
			rawArgs = paramValuesToNamedValues(params)
		}
		return c.execPreparedCommandResult(ctx, stmt, rawArgs)
	}
	if sp, ok := stmt.(*SetSearchPathStmt); ok {
		if argCount != 0 {
			return nil, fmt.Errorf("%w: SET search_path takes no arguments, got %d", ErrSyntax, argCount)
		}
		return c.execSetSearchPath(ctx, sp)
	}
	ctx = c.withConnStatementContext(ctx, stmt)
	if m, ok := stmt.(*MaintenanceStmt); ok {
		rawArgs := args
		if useParams {
			rawArgs = paramValuesToNamedValues(params)
		}
		return c.execMaintenance(ctx, m, rawArgs)
	}
	if c.inReadOnlyTx {
		return nil, ErrReadOnlyTransaction
	}
	if rs, ok := stmt.(*RoleStmt); ok {
		rawArgs := args
		if useParams {
			rawArgs = paramValuesToNamedValues(params)
		}
		return c.execRoleStmt(ctx, rs, rawArgs)
	}
	if g, ok := stmt.(*GrantStmt); ok {
		rawArgs := args
		if useParams {
			rawArgs = paramValuesToNamedValues(params)
		}
		return c.execGrant(ctx, g, rawArgs) // validated no-op, also inside transactions
	}
	if resolved, err := c.resolveStmtSearchPath(ctx, stmt); err != nil {
		return nil, err
	} else {
		stmt = resolved
	}
	if expanded, err := expandUserFunctionsInStmt(ctx, c.connector.mgr, stmt); err != nil {
		return nil, err
	} else {
		stmt = expanded
	}
	if err := checkNotMatViewDML(ctx, c.connector.mgr, stmt); err != nil {
		return nil, err
	}
	if c.activeTx != nil {
		stmt = c.applyDefaultCompressionProfile(stmt)
		if useParams {
			return c.execDMLASTInTxParams(ctx, stmt, params)
		}
		return c.execDMLASTInTx(ctx, stmt, args)
	}
	if expected := stmtNumParams(stmt); expected >= 0 && argCount != expected {
		return nil, fmt.Errorf("%w: expected %d statement arguments, got %d", ErrSyntax, expected, argCount)
	}
	var err error
	if !useParams {
		params, err = c.convertNamedValuesReuse(args)
		if err != nil {
			return nil, err
		}
		defer c.releaseParamBuf()
	}
	switch s := stmt.(type) {
	case *SetConstraintsStmt:
		return c.execSetConstraints(ctx, s)

	case *InsertStmt:
		s, err = rewriteInsertForView(ctx, c.connector.mgr, s)
		if err != nil {
			return nil, err
		}
		stmt = s
		if _, isPart, pErr := lookupPartitionedParent(c.connector.mgr, s.Table); pErr != nil {
			return nil, pErr
		} else if isPart || c.tableInvolvesConstraints(s.Table, s.OnConflict != nil) || tableHasTriggers(c.connector.mgr, s.Table) {
			return c.execAutocommitInConstraintTx(ctx, func() (driver.Result, error) {
				if useParams {
					return c.execDMLASTInTxParams(ctx, stmt, params)
				}
				return c.execDMLASTInTx(ctx, stmt, args)
			})
		}
		if len(s.Returning) > 0 {
			rows, err := execInsertReturning(ctx, c.connector.mgr, s, params, c.connector.cfg.defaultFormat, c.effectiveQueryOptsWithCtx(ctx))
			if err != nil {
				return nil, err
			}
			n, err := countAndCloseReturningRows(rows)
			if err != nil {
				return nil, err
			}
			return driver.RowsAffected(n), nil
		}
		n, err := execInsertWithQueryOpts(ctx, c.connector.mgr, s, params, c.connector.cfg.defaultFormat, c.effectiveQueryOptsWithCtx(ctx))
		if err != nil {
			return nil, err
		}
		return driver.RowsAffected(n), nil

	case *UpdateStmt:
		s, err = rewriteUpdateForView(ctx, c.connector.mgr, s)
		if err != nil {
			return nil, err
		}
		stmt = s
		if _, isPart, pErr := lookupPartitionedParent(c.connector.mgr, s.Table); pErr != nil {
			return nil, pErr
		} else if isPart || c.tableInvolvesConstraints(s.Table, true) || c.updateTouchesTablePrimaryKey(s.Table, s.Assignments) || tableHasTriggers(c.connector.mgr, s.Table) {
			return c.execAutocommitInConstraintTx(ctx, func() (driver.Result, error) {
				if useParams {
					return c.execDMLASTInTxParams(ctx, stmt, params)
				}
				return c.execDMLASTInTx(ctx, stmt, args)
			})
		}
		if s.From != nil && len(s.Returning) == 0 && c.connector.mgr.UsesNativeCommandWALApply() {
			if eligible, targetFmt, viewVolatile := updateFromEligibleForMVCCTx(ctx, c.connector.mgr, s.Table, s.From, s.FromJoins); eligible {
				execCtx := ctx
				if viewVolatile || updateFromHasVolatileSource(s.From, s.FromJoins) {
					fromCache := &multiDMLFromCache{}
					execCtx = withMultiDMLFromCache(execCtx, fromCache)
					defer fromCache.release()
				}
				res, err := c.execAutocommitUpdateFromTx(execCtx, s.Table, autocommitUpdateFromOptions(execCtx), func(txCtx context.Context) (driver.Result, error) {
					if useParams {
						return c.execDMLASTInTxParams(txCtx, stmt, params)
					}
					return c.execDMLASTInTx(txCtx, stmt, args)
				})
				if err == nil && res != nil {
					if n, nErr := res.RowsAffected(); nErr == nil && n > 0 {
						c.connector.recordUpdateStats(autocommitUpdateFromStats(targetFmt, n))
					}
				}
				return res, err
			}
		}
		if len(s.Returning) > 0 {
			rows, st, err := execUpdateReturning(ctx, c.connector.mgr, s, params, c.effectiveQueryOptsWithCtx(ctx), c.connector.cfg.dmlChunkSize)
			c.connector.recordUpdateStats(st)
			if err != nil {
				return nil, err
			}
			n, err := countAndCloseReturningRows(rows)
			if err != nil {
				return nil, err
			}
			return driver.RowsAffected(n), nil
		}
		n, st, err := ExecUpdate(ctx, c.connector.mgr, s, params, c.effectiveQueryOptsWithCtx(ctx), c.connector.cfg.dmlChunkSize)
		c.connector.recordUpdateStats(st)
		if err != nil {
			return nil, err
		}
		return driver.RowsAffected(n), nil

	case *DeleteStmt:
		s, err = rewriteDeleteForView(ctx, c.connector.mgr, s)
		if err != nil {
			return nil, err
		}
		stmt = s
		if _, isPart, pErr := lookupPartitionedParent(c.connector.mgr, s.Table); pErr != nil {
			return nil, pErr
		} else if isPart || c.tableInvolvesConstraints(s.Table, true) || tableHasTriggers(c.connector.mgr, s.Table) {
			return c.execAutocommitInConstraintTx(ctx, func() (driver.Result, error) {
				if useParams {
					return c.execDMLASTInTxParams(ctx, stmt, params)
				}
				return c.execDMLASTInTx(ctx, stmt, args)
			})
		}
		if len(s.Returning) > 0 {
			rows, err := execDeleteReturning(ctx, c.connector.mgr, s, params, c.effectiveQueryOptsWithCtx(ctx), c.connector.cfg.dmlChunkSize)
			if err != nil {
				return nil, err
			}
			n, err := countAndCloseReturningRows(rows)
			if err != nil {
				return nil, err
			}
			return driver.RowsAffected(n), nil
		}
		n, err := ExecDelete(ctx, c.connector.mgr, s, params, c.effectiveQueryOptsWithCtx(ctx), c.connector.cfg.dmlChunkSize)
		if err != nil {
			return nil, err
		}
		return driver.RowsAffected(n), nil

	case *CreateTableStmt:
		createStmt := c.applyDefaultCompressionProfile(s).(*CreateTableStmt)
		var tempOwner uint64
		if createStmt.AsSelect != nil {
			n, err := execCreateTableAsSelect(ctx, c.connector.mgr, createStmt, params, c.connector.cfg.defaultFormat, c.effectiveQueryOptsWithCtx(ctx), &tempOwner)
			if tempOwner != 0 {
				c.trackTempTable(createStmt.Name, tempOwner)
			}
			if err != nil {
				return nil, err
			}
			return driver.RowsAffected(n), nil
		}
		if err := execCreateTable(ctx, c.connector.mgr, createStmt, &tempOwner); err != nil {
			return nil, err
		}
		if tempOwner != 0 {
			c.trackTempTable(createStmt.Name, tempOwner)
		}
		return driver.RowsAffected(0), nil

	case *DropTableStmt:
		if err := ExecDropTable(ctx, c.connector.mgr, s); err != nil {
			return nil, err
		}
		c.connector.invalidateCollection(s.Name)
		c.untrackTempTable(s.Name)
		return driver.RowsAffected(0), nil

	case *CreateIndexStmt:
		if err := ExecCreateIndex(ctx, c.connector.mgr, s); err != nil {
			return nil, err
		}
		c.connector.invalidateCollection(s.Table)
		return driver.RowsAffected(0), nil

	case *DropIndexStmt:
		return c.execDropIndexStmt(ctx, s)

	case *ReindexStmt:
		if err := ExecReindex(ctx, c.connector.mgr, s); err != nil {
			return nil, err
		}
		c.connector.invalidateCollection(s.Table)
		return driver.RowsAffected(0), nil

	case *CommentStmt:
		if err := ExecComment(ctx, c.connector.mgr, s); err != nil {
			return nil, err
		}
		return driver.RowsAffected(0), nil

	case *TruncateTableStmt:
		if err := ExecTruncateTable(ctx, c.connector.mgr, s); err != nil {
			return nil, err
		}
		c.connector.invalidateCollection(s.Table)
		return driver.RowsAffected(0), nil

	case *AlterTableAddColumnStmt:
		if err := ExecAlterTableAddColumn(ctx, c.connector.mgr, s); err != nil {
			return nil, err
		}
		c.connector.invalidateCollection(s.Table)
		return driver.RowsAffected(0), nil

	case *AlterTableStmt:
		if err := ExecAlterTable(ctx, c.connector.mgr, s); err != nil {
			return nil, err
		}
		c.connector.invalidateCollection(s.Table)
		return driver.RowsAffected(0), nil

	case *CreateViewStmt:
		if err := ExecCreateView(ctx, c.connector.mgr, s); err != nil {
			return nil, err
		}
		return driver.RowsAffected(0), nil

	case *DropViewStmt:
		if err := ExecDropView(ctx, c.connector.mgr, s); err != nil {
			return nil, err
		}
		return driver.RowsAffected(0), nil

	case *CreateMaterializedViewStmt:
		n, err := ExecCreateMaterializedView(ctx, c.connector.mgr, s, c.connector.cfg.defaultFormat, c.effectiveQueryOptsWithCtx(ctx))
		if err != nil {
			return nil, err
		}
		c.connector.invalidateCollection(s.Name)
		return driver.RowsAffected(n), nil

	case *RefreshMaterializedViewStmt:
		if err := ExecRefreshMaterializedView(ctx, c.connector.mgr, s, c.connector.cfg.defaultFormat, c.effectiveQueryOptsWithCtx(ctx)); err != nil {
			return nil, err
		}
		c.connector.invalidateCollection(s.Name)
		return driver.RowsAffected(0), nil

	case *DropMaterializedViewStmt:
		dropped, err := ExecDropMaterializedView(ctx, c.connector.mgr, s)
		if err != nil {
			return nil, err
		}
		for _, name := range dropped {
			c.connector.invalidateCollection(name)
		}
		return driver.RowsAffected(0), nil

	case *CreateTypeStmt:
		if err := ExecCreateType(ctx, c.connector.mgr, s); err != nil {
			return nil, err
		}
		return driver.RowsAffected(0), nil

	case *DropTypeStmt:
		if err := ExecDropType(ctx, c.connector.mgr, s); err != nil {
			return nil, err
		}
		return driver.RowsAffected(0), nil

	case *CreateDomainStmt:
		if err := ExecCreateDomain(ctx, c.connector.mgr, s); err != nil {
			return nil, err
		}
		return driver.RowsAffected(0), nil

	case *DropDomainStmt:
		if err := ExecDropDomain(ctx, c.connector.mgr, s); err != nil {
			return nil, err
		}
		return driver.RowsAffected(0), nil

	case *AlterTypeAddValueStmt:
		if err := ExecAlterTypeAddValue(ctx, c.connector.mgr, s); err != nil {
			return nil, err
		}
		return driver.RowsAffected(0), nil

	case *CreateFunctionStmt:
		if err := ExecCreateFunction(ctx, c.connector.mgr, s); err != nil {
			return nil, err
		}
		return driver.RowsAffected(0), nil

	case *DropFunctionStmt:
		if err := ExecDropFunction(ctx, c.connector.mgr, s); err != nil {
			return nil, err
		}
		return driver.RowsAffected(0), nil

	case *CreateSchemaStmt:
		if err := ExecCreateSchema(ctx, c.connector.mgr, s); err != nil {
			return nil, err
		}
		return driver.RowsAffected(0), nil

	case *DropSchemaStmt:
		if err := ExecDropSchema(ctx, c.connector.mgr, s, func(tbl string) {
			c.connector.invalidateCollection(tbl)
			c.untrackTempTable(tbl)
		}); err != nil {
			return nil, err
		}
		return driver.RowsAffected(0), nil

	case *CreateTriggerStmt:
		if err := ExecCreateTrigger(ctx, c.connector.mgr, s); err != nil {
			return nil, err
		}
		return driver.RowsAffected(0), nil

	case *DropTriggerStmt:
		if err := ExecDropTrigger(ctx, c.connector.mgr, s); err != nil {
			return nil, err
		}
		return driver.RowsAffected(0), nil

	default:
		return nil, fmt.Errorf("%w: Exec requires INSERT, UPDATE, DELETE, CREATE, DROP, ALTER, or TRUNCATE", ErrSyntax)
	}
}

// --- Prepared Statement ---

type sqlStmt struct {
	conn *sqlConn
	raw  string
	ast  Stmt
}

var (
	_ driver.Stmt              = (*sqlStmt)(nil)
	_ driver.StmtQueryContext  = (*sqlStmt)(nil)
	_ driver.StmtExecContext   = (*sqlStmt)(nil)
	_ driver.NamedValueChecker = (*sqlStmt)(nil)
)

func (s *sqlStmt) Close() error { return nil }

func stmtNumParams(ast Stmt) int {
	switch n := ast.(type) {
	case *ExplainDMLStmt:
		return stmtNumParams(n.Target)
	case *SelectStmt:
		return n.NumParam
	case *InsertStmt:
		return n.NumParam
	case *UpdateStmt:
		return n.NumParam
	case *DeleteStmt:
		return n.NumParam
	case *CreateTableStmt:
		return n.NumParam
	case *DropTableStmt, *CreateIndexStmt, *DropIndexStmt, *ReindexStmt,
		*TruncateTableStmt, *AlterTableAddColumnStmt, *AlterTableStmt, *CreateViewStmt, *DropViewStmt, *CreateMaterializedViewStmt, *RefreshMaterializedViewStmt, *DropMaterializedViewStmt, *CreateFunctionStmt, *DropFunctionStmt, *CreateTriggerStmt, *DropTriggerStmt, *CreateTypeStmt, *DropTypeStmt, *CreateDomainStmt, *DropDomainStmt, *AlterTypeAddValueStmt, *CreateSchemaStmt, *DropSchemaStmt, *SetSearchPathStmt, *ShowSearchPathStmt, *ShowTablesStmt, *ShowCreateTableStmt, *SetConstraintsStmt, *CommentStmt:
		return 0
	default:
		return -1
	}
}

func (s *sqlStmt) NumInput() int {
	return stmtNumParams(s.ast)
}

func (s *sqlStmt) CheckNamedValue(nv *driver.NamedValue) error {
	return checkNamedValue(nv)
}

func (s *sqlStmt) Exec(args []driver.Value) (driver.Result, error) {
	return s.ExecContext(context.Background(), valuesToNamed(args))
}

func (s *sqlStmt) Query(args []driver.Value) (driver.Rows, error) {
	return s.QueryContext(context.Background(), valuesToNamed(args))
}

func (s *sqlStmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	undoActive, prevInStmt, undoStart := s.conn.beginAutocommitSessionUndo(ctx)
	res, err := s.conn.execDMLAST(ctx, s.ast, args)
	s.conn.finishAutocommitSessionUndo(undoActive, prevInStmt, undoStart, err)
	return res, err
}

func (s *sqlStmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	undoActive, prevInStmt, undoStart := s.conn.beginAutocommitSessionUndo(ctx)
	rows, err := s.conn.execQueryAST(ctx, s.ast, args)
	s.conn.finishAutocommitSessionUndo(undoActive, prevInStmt, undoStart, err)
	return rows, err
}

func valuesToNamed(args []driver.Value) []driver.NamedValue {
	out := make([]driver.NamedValue, len(args))
	for i, a := range args {
		out[i] = driver.NamedValue{Ordinal: i + 1, Value: a}
	}
	return out
}

func convertNamedValues(args []driver.NamedValue) ([]ParamValue, error) {
	return convertNamedValuesInto(nil, args)
}

func (c *sqlConn) convertNamedValuesReuse(args []driver.NamedValue) ([]ParamValue, error) {
	if len(args) == 0 {
		return nil, nil
	}
	params, err := convertNamedValuesInto(c.paramBuf, args)
	if err != nil {
		return nil, err
	}
	c.paramBuf = params
	return params, nil
}

func (c *sqlConn) releaseParamBuf() {
	if len(c.paramBuf) == 0 {
		return
	}
	clear(c.paramBuf)
	if cap(c.paramBuf) > maxRetainedParamBuf {
		c.paramBuf = nil
	} else {
		c.paramBuf = c.paramBuf[:0]
	}
}

func convertNamedValuesInto(dst []ParamValue, args []driver.NamedValue) ([]ParamValue, error) {
	if len(args) == 0 {
		return nil, nil
	}
	var params []ParamValue
	if cap(dst) >= len(args) {
		params = dst[:len(args)]
	} else {
		params = make([]ParamValue, len(args))
	}
	for i, a := range args {
		switch v := a.Value.(type) {
		case nil:
			params[i] = ParamValue{Val: query.NullValue()}
		case bool:
			params[i] = ParamValue{Val: query.BoolValue(v)}
		case int:
			params[i] = ParamValue{Val: query.Int64Value(int64(v))}
		case int8:
			params[i] = ParamValue{Val: query.Int64Value(int64(v))}
		case int16:
			params[i] = ParamValue{Val: query.Int64Value(int64(v))}
		case int32:
			params[i] = ParamValue{Val: query.Int64Value(int64(v))}
		case int64:
			params[i] = ParamValue{Val: query.Int64Value(v)}
		case uint:
			if uint64(v) > math.MaxInt64 {
				return nil, fmt.Errorf("treedb/sql: uint parameter %d overflows int64", v)
			}
			params[i] = ParamValue{Val: query.Int64Value(int64(v))}
		case uint8:
			params[i] = ParamValue{Val: query.Int64Value(int64(v))}
		case uint16:
			params[i] = ParamValue{Val: query.Int64Value(int64(v))}
		case uint32:
			params[i] = ParamValue{Val: query.Int64Value(int64(v))}
		case uint64:
			if v > math.MaxInt64 {
				return nil, fmt.Errorf("treedb/sql: uint64 parameter %d overflows int64", v)
			}
			params[i] = ParamValue{Val: query.Int64Value(int64(v))}
		case float32:
			params[i] = ParamValue{Val: query.Float64Value(float64(v))}
		case float64:
			params[i] = ParamValue{Val: query.Float64Value(v)}
		case string:
			params[i] = ParamValue{Val: query.StringValue(v)}
		case []byte:
			params[i] = ParamValue{Val: query.BytesValue(v)}
		case time.Time:
			params[i] = ParamValue{Val: query.StringValue(v.Format(time.RFC3339Nano))}
		case []float32:
			params[i] = ParamValue{Vec: v, IsVec: true}
		default:
			return nil, fmt.Errorf("treedb/sql: unsupported parameter type %T", a.Value)
		}
	}
	return params, nil
}

const (
	maxRetainedStreamCells = 16384
	maxRetainedStreamBytes = 1 << 20
	maxRetainedParamBuf    = 64
)

// streamCell is a pointer-free compact representation of a single result cell
// captured via CompiledPlan.Stream. Because it contains no Go pointers, the GC
// does not scan the cell slab.
type streamCell struct {
	kind query.ValueKind
	i64  int64
	size int
}

// streamedRows buffers rows directly from CompiledPlan.Stream into flat,
// reusable pointer-free slabs (cells + byteBuf) and a single-copy string slab
// (strBuilder -> strSlab), eliminating []query.Row / QueryResult / ExplainPlan
// allocations and redundant string copies.
type streamedRows struct {
	owner       *sqlConn
	cols        []string
	colTypes    []string
	numCols     int
	numRows     int
	pos         int
	closed      bool
	maxMemBytes int64
	usedBytes   int64
	lastStrCap  int
	cells       []streamCell
	strBuilder  strings.Builder
	strSlab     string
	byteBuf     []byte
	appendFn    func([]query.Value) error
}

func canStreamSelectRows(cs *CompiledSelect) bool {
	if cs == nil || cs.Explain || cs.LimitZero || cs.PostDistinct ||
		cs.PostLimit > 0 || cs.PostOffset > 0 || len(cs.JoinExtracts) > 0 || cs.DocColIdx >= 0 {
		return false
	}
	if cs.Plan != nil && cs.Plan.ScanNeedsRawDoc() && cs.Plan.Explain().Route == query.RouteIndexedRowScan {
		return false
	}
	for _, asText := range cs.AsTextCols {
		if asText {
			return false
		}
	}
	for _, asArr := range cs.AsPGArrayCols {
		if asArr {
			return false
		}
	}
	return true
}

const streamCellBytes int64 = 24

func (c *sqlConn) acquireStreamedRows(cols []string, maxMemBytes int64) *streamedRows {
	var r *streamedRows
	if !c.streamRowsInUse {
		c.streamRowsInUse = true
		r = &c.streamRows
		r.owner = c
	} else {
		r = &streamedRows{}
	}
	if maxMemBytes <= 0 {
		maxMemBytes = query.DefaultMaxMemoryBytes
	}
	r.cols = cols
	r.colTypes = nil
	r.numCols = len(cols)
	r.numRows = 0
	r.pos = 0
	r.closed = false
	r.maxMemBytes = maxMemBytes
	r.usedBytes = 0
	r.cells = r.cells[:0]
	r.strBuilder = strings.Builder{}
	r.strSlab = ""
	r.byteBuf = r.byteBuf[:0]
	if r.appendFn == nil {
		r.appendFn = r.appendRow
	}
	return r
}

func (r *streamedRows) writeStrBytes(b []byte) int {
	if r.strBuilder.Len() == 0 && r.lastStrCap > 0 {
		grow := r.lastStrCap
		if len(b) > grow {
			grow = len(b)
		}
		if int64(grow) > r.maxMemBytes {
			grow = int(r.maxMemBytes)
		}
		if grow > 0 {
			r.strBuilder.Grow(grow)
		}
	}
	off := r.strBuilder.Len()
	_, _ = r.strBuilder.Write(b)
	return off
}

func (r *streamedRows) appendRow(vals []query.Value) error {
	nCols := r.numCols
	used := r.usedBytes + int64(nCols)*streamCellBytes
	if used > r.maxMemBytes {
		return query.ErrMemoryLimitExceeded
	}
	base := len(r.cells)
	need := base + nCols
	if need > cap(r.cells) {
		newCap := cap(r.cells) * 2
		if newCap < need {
			newCap = need
		}
		if newCap < 64*nCols {
			newCap = 64 * nCols
		}
		grown := make([]streamCell, need, newCap)
		copy(grown, r.cells)
		r.cells = grown
	} else {
		r.cells = r.cells[:need]
	}
	rowCells := r.cells[base:need]
	nVals := len(vals)
	for i := 0; i < nCols; i++ {
		if i >= nVals {
			rowCells[i] = streamCell{kind: query.KindNull}
			continue
		}
		v := &vals[i]
		switch v.Kind {
		case query.KindMissing, query.KindNull:
			rowCells[i] = streamCell{kind: query.KindNull}
		case query.KindBool:
			var b int64
			if v.Bool {
				b = 1
			}
			rowCells[i] = streamCell{kind: query.KindBool, i64: b}
		case query.KindInt64:
			rowCells[i] = streamCell{kind: query.KindInt64, i64: v.I64}
		case query.KindUint64:
			if v.U64 <= math.MaxInt64 {
				rowCells[i] = streamCell{kind: query.KindInt64, i64: int64(v.U64)}
			} else {
				var numBuf [24]byte
				s := strconv.AppendUint(numBuf[:0], v.U64, 10)
				used += int64(len(s))
				if used > r.maxMemBytes {
					r.cells = r.cells[:base]
					return query.ErrMemoryLimitExceeded
				}
				off := r.writeStrBytes(s)
				rowCells[i] = streamCell{kind: query.KindString, i64: int64(off), size: len(s)}
			}
		case query.KindFloat64:
			rowCells[i] = streamCell{kind: query.KindFloat64, i64: int64(math.Float64bits(v.F64))}
		case query.KindString:
			if len(v.Bytes) == 0 {
				rowCells[i] = streamCell{kind: query.KindString}
			} else {
				used += int64(len(v.Bytes))
				if used > r.maxMemBytes {
					r.cells = r.cells[:base]
					return query.ErrMemoryLimitExceeded
				}
				off := r.writeStrBytes(v.Bytes)
				rowCells[i] = streamCell{kind: query.KindString, i64: int64(off), size: len(v.Bytes)}
			}
		case query.KindBytes:
			if len(v.Bytes) == 0 {
				rowCells[i] = streamCell{kind: query.KindBytes}
			} else {
				used += int64(len(v.Bytes))
				if used > r.maxMemBytes {
					r.cells = r.cells[:base]
					return query.ErrMemoryLimitExceeded
				}
				off := len(r.byteBuf)
				r.byteBuf = append(r.byteBuf, v.Bytes...)
				rowCells[i] = streamCell{kind: query.KindBytes, i64: int64(off), size: len(v.Bytes)}
			}
		case query.KindArray:
			b, err := json.Marshal(queryValueToJSONAnyArray(*v))
			if err != nil {
				r.cells = r.cells[:base]
				return err
			}
			if len(b) == 0 {
				rowCells[i] = streamCell{kind: query.KindString}
			} else {
				used += int64(len(b))
				if used > r.maxMemBytes {
					r.cells = r.cells[:base]
					return query.ErrMemoryLimitExceeded
				}
				off := r.writeStrBytes(b)
				rowCells[i] = streamCell{kind: query.KindString, i64: int64(off), size: len(b)}
			}
		case query.KindObject:
			b, err := json.Marshal(queryValueToJSONAny(*v))
			if err != nil {
				r.cells = r.cells[:base]
				return err
			}
			if len(b) == 0 {
				rowCells[i] = streamCell{kind: query.KindString}
			} else {
				used += int64(len(b))
				if used > r.maxMemBytes {
					r.cells = r.cells[:base]
					return query.ErrMemoryLimitExceeded
				}
				off := r.writeStrBytes(b)
				rowCells[i] = streamCell{kind: query.KindString, i64: int64(off), size: len(b)}
			}
		default:
			rowCells[i] = streamCell{kind: query.KindNull}
		}
	}
	r.usedBytes = used
	r.numRows++
	return nil
}

func (r *streamedRows) finalize() {
	if n := r.strBuilder.Len(); n > 0 {
		r.strSlab = r.strBuilder.String()
		r.strBuilder = strings.Builder{}
		if n > maxRetainedStreamBytes {
			n = maxRetainedStreamBytes
		}
		r.lastStrCap = n
	}
}

func (r *streamedRows) setColTypes(colTypes []string) {
	r.colTypes = colTypes
}

func (r *streamedRows) Columns() []string {
	return r.cols
}

func (r *streamedRows) ColumnTypeDatabaseTypeName(index int) string {
	if index < 0 || index >= len(r.cols) {
		return ""
	}
	if index < len(r.colTypes) && r.colTypes[index] != "" {
		return r.colTypes[index]
	}
	nCols := r.numCols
	if nCols <= 0 {
		return ""
	}
	for row := 0; row < r.numRows; row++ {
		cellIdx := row*nCols + index
		if cellIdx >= len(r.cells) {
			break
		}
		if st := sqlTypeNameFromQueryValueKind(r.cells[cellIdx].kind); st != "" {
			return st
		}
	}
	return ""
}

func (r *streamedRows) Close() error {
	if r.closed {
		return nil
	}
	r.closed = true
	r.cols = nil
	r.colTypes = nil
	r.strBuilder = strings.Builder{}
	r.strSlab = ""
	r.numRows = 0
	r.pos = 0
	r.usedBytes = 0
	if cap(r.cells) > maxRetainedStreamCells {
		r.cells = nil
	} else {
		r.cells = r.cells[:0]
	}
	if cap(r.byteBuf) > maxRetainedStreamBytes {
		r.byteBuf = nil
	} else {
		r.byteBuf = r.byteBuf[:0]
	}
	if r.owner != nil {
		r.owner.streamRowsInUse = false
		r.owner = nil
	}
	return nil
}

func (r *streamedRows) Next(dest []driver.Value) error {
	if r.pos >= r.numRows {
		return io.EOF
	}
	base := r.pos * r.numCols
	r.pos++
	for i := range dest {
		if i >= r.numCols {
			dest[i] = nil
			continue
		}
		cell := r.cells[base+i]
		switch cell.kind {
		case query.KindBool:
			dest[i] = cell.i64 != 0
		case query.KindInt64:
			dest[i] = cell.i64
		case query.KindFloat64:
			dest[i] = math.Float64frombits(uint64(cell.i64))
		case query.KindString:
			if cell.size == 0 {
				dest[i] = ""
			} else {
				off := int(cell.i64)
				dest[i] = r.strSlab[off : off+cell.size]
			}
		case query.KindBytes:
			if cell.size == 0 {
				dest[i] = []byte(nil)
			} else {
				off := int(cell.i64)
				end := off + cell.size
				dest[i] = r.byteBuf[off:end:end]
			}
		default:
			dest[i] = nil
		}
	}
	return nil
}

func countAndCloseReturningRows(rows driver.Rows) (int64, error) {
	if rows == nil {
		return 0, nil
	}
	defer rows.Close()
	if mr, ok := rows.(*memTableRows); ok {
		return int64(len(mr.rows)), nil
	}
	vals := make([]driver.Value, len(rows.Columns()))
	var n int64
	for {
		err := rows.Next(vals)
		if errors.Is(err, io.EOF) {
			return n, nil
		}
		if err != nil {
			return 0, err
		}
		n++
	}
}
