package sql

import (
	"context"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"reflect"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"treedb.dev/collections"
	"treedb.dev/query"
)

// aggregateMetadataMode controls whether analytical SQL queries may use
// declared collection aggregate metadata shortcuts or must run pure scans.
type aggregateMetadataMode uint8

const (
	aggMetaAuto aggregateMetadataMode = iota
	aggMetaOff
)

func (m aggregateMetadataMode) String() string {
	if m == aggMetaOff {
		return "off"
	}
	return "auto"
}

// --- Connector-level QueryReadyColumnPreparedGeneration cache (#6957) ---

// QueryReadyCacheStats returns cumulative QueryReadyColumnPreparedGeneration
// cache hit and miss counts observed by this Connector.
func (c *Connector) QueryReadyCacheStats() (hits, misses int64) {
	if c == nil {
		return 0, 0
	}
	return c.qrGenHits.Load(), c.qrGenMisses.Load()
}

func (h *cachedCollectionHandle) closeCaches() {
	if h == nil {
		return
	}
	h.closeQueryReadyPrepared()
	if h.col != nil {
		_ = h.col.CloseVectorIndexPreparedSearchCache()
		_ = h.col.CloseQueryReadyColumnGenerationCache()
	}
}

type qrPreparedCacheKey struct {
	token       collections.CollectionStateToken
	cipherStamp collections.ColumnAssetCipherPolicyStamp
}

type qrPreparedEntry struct {
	key      qrPreparedCacheKey
	prepared *collections.QueryReadyColumnPreparedGeneration
	refs     int
	retired  bool
}

func (h *cachedCollectionHandle) closeQueryReadyPrepared() {
	if h == nil {
		return
	}
	h.qrMu.Lock()
	h.qrRetiring = true
	var toClose *collections.QueryReadyColumnPreparedGeneration
	if h.qrEntry != nil {
		h.qrEntry.retired = true
		if h.qrEntry.refs == 0 {
			toClose = h.qrEntry.prepared
		}
		h.qrEntry = nil
	}
	h.qrMu.Unlock()
	if toClose != nil {
		_ = toClose.Close()
	}
}

func (h *cachedCollectionHandle) cachedQueryReadyStats() (collections.QueryReadyColumnPreparationStats, bool) {
	if h == nil {
		return collections.QueryReadyColumnPreparationStats{}, false
	}
	h.qrMu.Lock()
	var prep *collections.QueryReadyColumnPreparedGeneration
	if h.qrEntry != nil && !h.qrRetiring {
		prep = h.qrEntry.prepared
	}
	h.qrMu.Unlock()
	if prep == nil {
		return collections.QueryReadyColumnPreparationStats{}, false
	}
	return prep.Stats(), true
}

// qrInflightBuild deduplicates concurrent QueryReadyColumnPreparedGeneration
// builds for the same cachedCollectionHandle, CollectionStateToken, and
// handle-scoped ColumnAssetCipherPolicyStamp.
type qrInflightBuild struct {
	key  qrPreparedCacheKey
	done chan struct{}
	err  error
}

func (h *cachedCollectionHandle) acquireQueryReadyPrepared(
	ctx context.Context,
	maxMemBytes int64,
) (*collections.QueryReadyColumnPreparedGeneration, func(), error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
	}
	if h == nil || h.col == nil || !h.token.Available() {
		return nil, nil, collections.ErrColumnQueryPlanUnsupported
	}
	curTok, err := h.col.CaptureStateToken()
	if err != nil || !curTok.Available() || curTok != h.token {
		h.qrMu.Lock()
		var stale *collections.QueryReadyColumnPreparedGeneration
		if h.qrEntry != nil {
			h.qrEntry.retired = true
			if h.qrEntry.refs == 0 {
				stale = h.qrEntry.prepared
			}
			h.qrEntry = nil
		}
		h.qrMu.Unlock()
		if stale != nil {
			_ = stale.Close()
		}
		return nil, nil, collections.ErrColumnQueryPlanUnsupported
	}

	for {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return nil, nil, err
			}
		}
		var staleClose *collections.QueryReadyColumnPreparedGeneration
		h.qrMu.Lock()
		if h.qrRetiring {
			h.qrMu.Unlock()
			return nil, nil, collections.ErrColumnQueryPlanUnsupported
		}
		// Sample the live handle cipher policy stamp under qrMu so lookup,
		// stale-entry retirement, and per-key inflight registration observe a
		// consistent stamp (explicitColumnAssetCiphersMu is a leaf lock).
		curKey := qrPreparedCacheKey{
			token:       curTok,
			cipherStamp: h.col.ColumnAssetCipherPolicyStamp(),
		}
		if h.qrEntry != nil && h.qrEntry.key == curKey {
			entry := h.qrEntry
			entry.refs++
			h.qrMu.Unlock()
			if ctx != nil {
				if err := ctx.Err(); err != nil {
					h.releaseQueryReadyPreparedEntry(entry)
					return nil, nil, err
				}
			}
			if h.owner != nil {
				h.owner.qrGenHits.Add(1)
			}
			return entry.prepared, func() { h.releaseQueryReadyPreparedEntry(entry) }, nil
		}
		if h.qrEntry != nil && h.qrEntry.key != curKey {
			h.qrEntry.retired = true
			if h.qrEntry.refs == 0 {
				staleClose = h.qrEntry.prepared
			}
			h.qrEntry = nil
		}
		if wait := h.qrInflight[curKey]; wait != nil {
			h.qrMu.Unlock()
			if staleClose != nil {
				_ = staleClose.Close()
			}
			if ctx != nil {
				select {
				case <-wait.done:
				case <-ctx.Done():
					return nil, nil, ctx.Err()
				}
			} else {
				<-wait.done
			}
			if wait.err != nil {
				if h.col != nil && h.col.ColumnAssetCipherPolicyStamp() != curKey.cipherStamp {
					continue
				}
				return nil, nil, wait.err
			}
			continue
		}
		// Bound concurrent query-ready builds per cachedCollectionHandle across
		// cipher policy changes (cap = 1): wait cancelably for any in-flight
		// build under a different key, then resample live policy and retry
		// without propagating the other key's error.
		if len(h.qrInflight) > 0 {
			var activeWait *qrInflightBuild
			for _, b := range h.qrInflight {
				activeWait = b
				break
			}
			h.qrMu.Unlock()
			if staleClose != nil {
				_ = staleClose.Close()
			}
			if ctx != nil {
				select {
				case <-activeWait.done:
				case <-ctx.Done():
					return nil, nil, ctx.Err()
				}
			} else {
				<-activeWait.done
			}
			continue
		}
		build := &qrInflightBuild{
			key:  curKey,
			done: make(chan struct{}),
		}
		if h.qrInflight == nil {
			h.qrInflight = make(map[qrPreparedCacheKey]*qrInflightBuild)
		}
		h.qrInflight[curKey] = build
		prepareFn := h.qrPrepareHook
		h.qrMu.Unlock()
		if staleClose != nil {
			_ = staleClose.Close()
		}

		prepOpts := collections.QueryReadyColumnPreparationOptions{}
		if maxMemBytes > 0 {
			prepOpts.MaxInFlightBytes = maxMemBytes
		}
		buildCtx := context.Background()
		if ctx != nil {
			buildCtx = context.WithoutCancel(ctx)
		}
		var (
			built    *collections.QueryReadyColumnPreparedGeneration
			buildErr error
		)
		if prepareFn != nil {
			built, buildErr = prepareFn(buildCtx, prepOpts)
		} else {
			built, buildErr = h.col.PrepareQueryReadyColumnGeneration(buildCtx, prepOpts)
		}

		h.qrMu.Lock()
		if h.qrInflight[curKey] == build {
			delete(h.qrInflight, curKey)
		}
		if buildErr != nil {
			if !h.qrRetiring && h.col != nil && h.col.ColumnAssetCipherPolicyStamp() != curKey.cipherStamp {
				close(build.done)
				h.qrMu.Unlock()
				continue
			}
			build.err = buildErr
			close(build.done)
			h.qrMu.Unlock()
			return nil, nil, buildErr
		}
		if h.qrRetiring {
			build.err = collections.ErrColumnQueryPlanUnsupported
			close(build.done)
			h.qrMu.Unlock()
			_ = built.Close()
			return nil, nil, collections.ErrColumnQueryPlanUnsupported
		}
		// Atomically verify under qrMu that the build executed under
		// curKey.cipherStamp AND that the live handle policy stamp still
		// matches curKey.cipherStamp before publishing.
		liveStamp := h.col.ColumnAssetCipherPolicyStamp()
		builtStamp := built.CipherPolicyStamp()
		if builtStamp != curKey.cipherStamp || liveStamp != curKey.cipherStamp {
			close(build.done)
			h.qrMu.Unlock()
			_ = built.Close()
			continue
		}
		if h.qrEntry != nil && h.qrEntry.key == curKey {
			entry := h.qrEntry
			entry.refs++
			close(build.done)
			h.qrMu.Unlock()
			_ = built.Close()
			if ctx != nil {
				if err := ctx.Err(); err != nil {
					h.releaseQueryReadyPreparedEntry(entry)
					return nil, nil, err
				}
			}
			if h.owner != nil {
				h.owner.qrGenHits.Add(1)
			}
			return entry.prepared, func() { h.releaseQueryReadyPreparedEntry(entry) }, nil
		}
		var old *collections.QueryReadyColumnPreparedGeneration
		if h.qrEntry != nil {
			h.qrEntry.retired = true
			if h.qrEntry.refs == 0 {
				old = h.qrEntry.prepared
			}
		}
		entry := &qrPreparedEntry{
			key:      curKey,
			prepared: built,
			refs:     1,
		}
		h.qrEntry = entry
		close(build.done)
		h.qrMu.Unlock()
		if old != nil {
			_ = old.Close()
		}
		if h.owner != nil {
			h.owner.qrGenMisses.Add(1)
		}
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				h.releaseQueryReadyPreparedEntry(entry)
				return nil, nil, err
			}
		}
		return built, func() { h.releaseQueryReadyPreparedEntry(entry) }, nil
	}
}

func (h *cachedCollectionHandle) releaseQueryReadyPreparedEntry(entry *qrPreparedEntry) {
	if h == nil || entry == nil {
		return
	}
	var toClose *collections.QueryReadyColumnPreparedGeneration
	h.qrMu.Lock()
	if entry.refs > 0 {
		entry.refs--
	}
	if entry.refs == 0 && (entry.retired || h.qrRetiring) {
		if h.qrEntry == entry {
			h.qrEntry = nil
		}
		toClose = entry.prepared
		entry.prepared = nil
	}
	h.qrMu.Unlock()
	if toClose != nil {
		_ = toClose.Close()
	}
}

// --- Session SET / RESET / SHOW ergonomics (#6957) ---

type sqlSessionSettingKind uint8

const (
	sqlSessionSettingNone sqlSessionSettingKind = iota
	sqlSessionSettingSetAggMeta
	sqlSessionSettingSetMaxMem
	sqlSessionSettingResetAggMeta
	sqlSessionSettingResetMaxMem
	sqlSessionSettingResetAll
	sqlSessionSettingShowAggMeta
	sqlSessionSettingShowMaxMem
)

type sqlSessionSettingCmd struct {
	kind    sqlSessionSettingKind
	aggMode aggregateMetadataMode
	memVal  int64
}

func (c *sqlConn) effectiveQueryOpts() query.QueryOptions {
	qopts := c.connector.cfg.queryOpts
	if c.sessionMaxMemBytes > 0 {
		qopts.MaxMemoryBytes = c.sessionMaxMemBytes
	}
	if c.aggMetaModeSet && c.aggMetaMode == aggMetaOff {
		qopts.DisableAggregateMetadata = true
	}
	return qopts
}

func (c *sqlConn) effectiveQueryOptsWithCtx(ctx context.Context) query.QueryOptions {
	qopts := c.connector.cfg.queryOpts
	if c.sessionParams != nil {
		if raw, ok := c.sessionParams["max_memory_bytes"]; ok {
			if n, err := parseMemoryBytesValue(raw); err == nil && n >= 0 {
				if n == 0 {
					if qopts.MaxMemoryBytes <= 0 {
						qopts.MaxMemoryBytes = query.DefaultMaxMemoryBytes
					}
				} else {
					qopts.MaxMemoryBytes = n
				}
				goto gotMaxMem
			}
		}
	}
	if c.sessionMaxMemBytes > 0 {
		qopts.MaxMemoryBytes = c.sessionMaxMemBytes
	} else {
		qopts.MaxMemoryBytes = effectiveMaxMemBytesFromCtx(ctx, qopts.MaxMemoryBytes)
	}
gotMaxMem:
	if c.effectiveAggMetaMode(ctx) == aggMetaOff {
		qopts.DisableAggregateMetadata = true
	}
	return qopts
}

func (c *sqlConn) effectiveAggMetaMode(ctx context.Context) aggregateMetadataMode {
	if c != nil && c.sessionParams != nil {
		if raw, ok := c.sessionParams["treedb.aggregate_metadata"]; ok {
			if m, err := parseAggMetaMode(raw); err == nil {
				return m
			}
		}
	}
	if c != nil && c.aggMetaModeSet {
		return c.aggMetaMode
	}
	if raw, ok := lookupSessionParamFromCtx(ctx, "treedb.aggregate_metadata"); ok {
		if m, err := parseAggMetaMode(raw); err == nil {
			return m
		}
	}
	return aggMetaAuto
}

func effectiveAggMetaModeFromCtx(ctx context.Context) aggregateMetadataMode {
	if raw, ok := lookupSessionParamFromCtx(ctx, "treedb.aggregate_metadata"); ok {
		if m, err := parseAggMetaMode(raw); err == nil {
			return m
		}
	}
	return aggMetaAuto
}

func effectiveMaxMemBytesFromCtx(ctx context.Context, base int64) int64 {
	if raw, ok := lookupSessionParamFromCtx(ctx, "max_memory_bytes"); ok {
		if v, err := parseMemoryBytesValue(raw); err == nil && v > 0 {
			return v
		}
	}
	if raw, ok := lookupSessionParamFromCtx(ctx, "treedb.max_memory_bytes"); ok {
		if v, err := parseMemoryBytesValue(raw); err == nil && v > 0 {
			return v
		}
	}
	return base
}

var defaultMaxMemoryBytesStr = strconv.FormatInt(query.DefaultMaxMemoryBytes, 10)

const stmtPrevCacheSlots = 4

type stmtCatalogContext struct {
	context.Context
	conn       *sqlConn
	prevLookup func(string) (string, bool)
	lookup     func(string) (string, bool)
	lazyFn     func(string) (string, bool)
	lazyOnce   sync.Once
	lazyReady  atomic.Bool
}

func (c *stmtCatalogContext) lookupParam(key string) (string, bool) {
	return c.conn.lookupConnStatementParam(c.prevLookup, key)
}

func (c *stmtCatalogContext) getLazyLookup() func(string) (string, bool) {
	c.lazyOnce.Do(func() {
		if c.conn != nil {
			c.lazyFn = c.conn.cachedStmtLookupForPrev(c.prevLookup)
		} else {
			c.lazyFn = c.lookupParam
		}
		c.lazyReady.Store(true)
	})
	return c.lazyFn
}

func (c *stmtCatalogContext) Value(key any) any {
	switch key.(type) {
	case sessionParamLookupCtxKey:
		if c.lookup != nil {
			return c.lookup
		}
		if c.lazyReady.Load() {
			return c.lazyFn
		}
		return c.getLazyLookup()
	case catalogKey:
		return c.conn
	}
	return c.Context.Value(key)
}

func lookupSessionParamFromCtx(ctx context.Context, key string) (string, bool) {
	if sc, ok := ctx.(*stmtCatalogContext); ok {
		return sc.conn.lookupConnStatementParam(sc.prevLookup, key)
	}
	if lookup := SessionParamLookupFromContext(ctx); lookup != nil {
		return lookup(key)
	}
	return "", false
}

type stmtPrevCacheEntry struct {
	parent  context.Context
	wrapped *stmtCatalogContext
}

type stmtPrevBoundLookupEntry struct {
	prev    func(string) (string, bool)
	prevPtr unsafe.Pointer
	bound   func(string) (string, bool)
}

type sessionLookupCtx struct {
	context.Context
	lookup func(string) (string, bool)
}

func (s *sessionLookupCtx) Value(key any) any {
	if _, ok := key.(sessionParamLookupCtxKey); ok {
		return s.lookup
	}
	return s.Context.Value(key)
}

type connSessionSettingsCache struct {
	mu                  sync.Mutex
	defaultLookup       func(string) (string, bool)
	bgCtx               atomic.Pointer[sessionLookupCtx]
	lastNoPrevParent    context.Context
	lastNoPrevWrapped   context.Context
	lastPrevParent      context.Context
	lastPrevWrapped     context.Context
	defaultStmtLookup   func(string) (string, bool)
	bgStmtCtx           atomic.Pointer[stmtCatalogContext]
	lastStmtNoPrev      [stmtPrevCacheSlots]stmtPrevCacheEntry
	lastStmtPrev        [stmtPrevCacheSlots]stmtPrevCacheEntry
	lastPrevBound       [stmtPrevCacheSlots]stmtPrevBoundLookupEntry
	cachedMaxMemVal     int64
	cachedMaxMemStr     string
	cachedTxTableLoader extendedTableLoader
	txDDLGuard          tableLockGuard
	txDDLUnlockBound    func()
	poolQueryRows       bool
}

func (c *sqlConn) restorePoolQueryRows(prev bool) {
	c.sessionSettingsCache.poolQueryRows = prev
}

var (
	bgSessionCtxType   = reflect.TypeOf(context.Background())
	todoSessionCtxType = reflect.TypeOf(context.TODO())
)

func isBackgroundSessionCtx(ctx context.Context) bool {
	return ctx != nil && reflect.TypeOf(ctx) == bgSessionCtxType
}

// isComparableSessionCtx restricts cached context key comparisons to pointer
// dynamic types (e.g. *context.valueCtx, *context.cancelCtx, *sessionLookupCtx)
// and the zero-field stdlib singletons context.Background() / context.TODO().
// Never use reflect.Type.Comparable() here: a non-pointer struct containing an
// interface field (such as context.Context or any) reports Comparable()==true
// even when its dynamic interface payload holds an uncomparable func/slice/map,
// which would panic on `==`.
func isComparableSessionCtx(ctx context.Context) bool {
	if ctx == nil {
		return true
	}
	t := reflect.TypeOf(ctx)
	return t != nil && (t.Kind() == reflect.Pointer || t == bgSessionCtxType || t == todoSessionCtxType)
}

func (c *sqlConn) ensureDefaultSessionLookupLocked() (func(string) (string, bool), *sessionLookupCtx) {
	cache := &c.sessionSettingsCache
	if cache.defaultLookup == nil {
		cache.defaultLookup = func(key string) (string, bool) {
			return c.lookupSessionSetting(nil, key)
		}
	}
	bg := cache.bgCtx.Load()
	if bg == nil {
		bg = &sessionLookupCtx{Context: context.Background(), lookup: cache.defaultLookup}
		cache.bgCtx.Store(bg)
	}
	return cache.defaultLookup, bg
}

func (c *sqlConn) invalidateSessionSettingsCache() {
	if c == nil {
		return
	}
	cache := &c.sessionSettingsCache
	cache.mu.Lock()
	cache.lastNoPrevParent = nil
	cache.lastNoPrevWrapped = nil
	cache.lastPrevParent = nil
	cache.lastPrevWrapped = nil
	cache.lastStmtNoPrev = [stmtPrevCacheSlots]stmtPrevCacheEntry{}
	cache.lastStmtPrev = [stmtPrevCacheSlots]stmtPrevCacheEntry{}
	cache.mu.Unlock()
}

func (c *sqlConn) clearSessionSettingsCache() {
	if c == nil {
		return
	}
	cache := &c.sessionSettingsCache
	cache.mu.Lock()
	cache.bgCtx.Store(nil)
	cache.defaultLookup = nil
	cache.lastNoPrevParent = nil
	cache.lastNoPrevWrapped = nil
	cache.lastPrevParent = nil
	cache.lastPrevWrapped = nil
	cache.bgStmtCtx.Store(nil)
	cache.defaultStmtLookup = nil
	cache.lastStmtNoPrev = [stmtPrevCacheSlots]stmtPrevCacheEntry{}
	cache.lastStmtPrev = [stmtPrevCacheSlots]stmtPrevCacheEntry{}
	cache.lastPrevBound = [stmtPrevCacheSlots]stmtPrevBoundLookupEntry{}
	cache.cachedMaxMemVal = 0
	cache.cachedMaxMemStr = ""
	cache.cachedTxTableLoader = nil
	if cache.txDDLGuard.entry == nil {
		cache.txDDLUnlockBound = nil
	}
	cache.poolQueryRows = false
	cache.mu.Unlock()
}

func (c *sqlConn) formatMaxMemoryBytes(mem int64) string {
	if mem == query.DefaultMaxMemoryBytes {
		return defaultMaxMemoryBytesStr
	}
	cache := &c.sessionSettingsCache
	cache.mu.Lock()
	if cache.cachedMaxMemVal == mem && cache.cachedMaxMemStr != "" {
		s := cache.cachedMaxMemStr
		cache.mu.Unlock()
		return s
	}
	s := strconv.FormatInt(mem, 10)
	cache.cachedMaxMemVal = mem
	cache.cachedMaxMemStr = s
	cache.mu.Unlock()
	return s
}

func (c *sqlConn) lookupSessionSetting(prev func(string) (string, bool), key string) (string, bool) {
	lower := canonicalSessionParamKey(key)
	if lower != "search_path" && c.sessionParams != nil {
		if v, ok := c.sessionParams[lower]; ok {
			return v, true
		}
	}
	switch lower {
	case "search_path":
		if c.searchPathSet {
			return c.formatSearchPath(), true
		}
		return pgDefaultSettings["search_path"], true
	case "treedb.aggregate_metadata":
		if c.aggMetaModeSet {
			return c.aggMetaMode.String(), true
		}
		if prev != nil {
			if v, ok := prev(key); ok {
				return v, true
			}
		}
		return aggMetaAuto.String(), true
	case "max_memory_bytes", "treedb.max_memory_bytes":
		if c.sessionMaxMemBytes > 0 {
			return c.formatMaxMemoryBytes(c.sessionMaxMemBytes), true
		}
		if prev != nil {
			if v, ok := prev("max_memory_bytes"); ok {
				return v, true
			}
			if v, ok := prev("treedb.max_memory_bytes"); ok {
				return v, true
			}
		}
		var mem int64
		if c.connector != nil {
			mem = c.connector.cfg.queryOpts.MaxMemoryBytes
		}
		if mem <= 0 {
			mem = query.DefaultMaxMemoryBytes
		}
		return c.formatMaxMemoryBytes(mem), true
	}
	if prev != nil {
		return prev(key)
	}
	return "", false
}

func (c *sqlConn) withSessionSettings(ctx context.Context) context.Context {
	if c == nil {
		return ctx
	}
	if ctx == nil {
		ctx = context.Background()
	}
	cache := &c.sessionSettingsCache
	if isBackgroundSessionCtx(ctx) {
		if bg := cache.bgCtx.Load(); bg != nil {
			return bg
		}
		cache.mu.Lock()
		_, bg := c.ensureDefaultSessionLookupLocked()
		cache.mu.Unlock()
		return bg
	}
	prev := SessionParamLookupFromContext(ctx)
	cacheable := isComparableSessionCtx(ctx) && catalogConn(ctx) == nil
	if prev == nil {
		cache.mu.Lock()
		defaultLookup, _ := c.ensureDefaultSessionLookupLocked()
		if cacheable {
			if cache.lastNoPrevParent == ctx && cache.lastNoPrevWrapped != nil {
				out := cache.lastNoPrevWrapped
				cache.mu.Unlock()
				return out
			}
			wrapped := &sessionLookupCtx{Context: ctx, lookup: defaultLookup}
			cache.lastNoPrevParent = ctx
			cache.lastNoPrevWrapped = wrapped
			cache.mu.Unlock()
			return wrapped
		}
		cache.mu.Unlock()
		return &sessionLookupCtx{Context: ctx, lookup: defaultLookup}
	}
	if cacheable {
		cache.mu.Lock()
		if cache.lastPrevParent == ctx && cache.lastPrevWrapped != nil {
			out := cache.lastPrevWrapped
			cache.mu.Unlock()
			return out
		}
		lookup := func(key string) (string, bool) {
			return c.lookupSessionSetting(prev, key)
		}
		wrapped := &sessionLookupCtx{Context: ctx, lookup: lookup}
		cache.lastPrevParent = ctx
		cache.lastPrevWrapped = wrapped
		cache.mu.Unlock()
		return wrapped
	}
	lookup := func(key string) (string, bool) {
		return c.lookupSessionSetting(prev, key)
	}
	return &sessionLookupCtx{Context: ctx, lookup: lookup}
}

func (c *sqlConn) ensureDefaultStmtLookupLocked() (func(string) (string, bool), *stmtCatalogContext) {
	cache := &c.sessionSettingsCache
	if cache.defaultStmtLookup == nil {
		cache.defaultStmtLookup = func(key string) (string, bool) {
			return c.lookupConnStatementParam(nil, key)
		}
	}
	bg := cache.bgStmtCtx.Load()
	if bg == nil {
		bg = &stmtCatalogContext{Context: context.Background(), conn: c, lookup: cache.defaultStmtLookup}
		cache.bgStmtCtx.Store(bg)
	}
	return cache.defaultStmtLookup, bg
}

func (c *sqlConn) bindStmtLookupForPrev(prev func(string) (string, bool)) func(string) (string, bool) {
	return func(key string) (string, bool) {
		return c.lookupConnStatementParam(prev, key)
	}
}

// cachedStmtLookupForPrev returns a connection-bound lookup closure for prev,
// reusing up to stmtPrevCacheSlots closures per connection. Keeping prev alive
// in the cache slot guarantees its funcval pointer remains unique while cached.
func (c *sqlConn) cachedStmtLookupForPrev(prev func(string) (string, bool)) func(string) (string, bool) {
	if c == nil {
		return nil
	}
	if prev == nil {
		cache := &c.sessionSettingsCache
		cache.mu.Lock()
		fn, _ := c.ensureDefaultStmtLookupLocked()
		cache.mu.Unlock()
		return fn
	}
	prevCopy := prev
	prevPtr := *(*unsafe.Pointer)(unsafe.Pointer(&prevCopy))
	cache := &c.sessionSettingsCache
	cache.mu.Lock()
	for i := 0; i < stmtPrevCacheSlots; i++ {
		if cache.lastPrevBound[i].prevPtr == prevPtr && cache.lastPrevBound[i].bound != nil {
			hit := cache.lastPrevBound[i]
			if i > 0 {
				copy(cache.lastPrevBound[1:i+1], cache.lastPrevBound[0:i])
				cache.lastPrevBound[0] = hit
			}
			cache.mu.Unlock()
			runtime.KeepAlive(prev)
			return hit.bound
		}
	}
	bound := c.bindStmtLookupForPrev(prev)
	copy(cache.lastPrevBound[1:], cache.lastPrevBound[:stmtPrevCacheSlots-1])
	cache.lastPrevBound[0] = stmtPrevBoundLookupEntry{
		prev:    prev,
		prevPtr: prevPtr,
		bound:   bound,
	}
	cache.mu.Unlock()
	runtime.KeepAlive(prev)
	return bound
}

// lookupConnStatementParam fuses the per-statement lookup precedence stack
// (sessionSettings -> searchPathSession -> typeSession -> seqSession -> prev)
// into a single connection-bound method with zero per-statement allocations.
func (c *sqlConn) lookupConnStatementParam(prev func(string) (string, bool), key string) (string, bool) {
	if len(key) > 0 && key[0] == 0 {
		if c.sessionParams != nil {
			if v, ok := c.sessionParams[canonicalSessionParamKey(key)]; ok {
				return v, true
			}
		}
		if strings.HasPrefix(key, typeLookupPrefix) {
			var mgr *collections.CollectionManager
			if c.connector != nil {
				mgr = c.connector.mgr
			}
			if mgr == nil {
				return "", false
			}
			rawName := key[len(typeLookupPrefix):]
			if c.searchPathSet && !strings.Contains(rawName, ".") {
				if resolved, found := resolveExistingType(mgr, c.currentSearchPath(), rawName); found {
					if ut, ok, err := lookupUserType(mgr, resolved); err == nil && ok {
						if b, merr := json.Marshal(ut); merr == nil {
							return string(b), true
						}
					}
				}
				// Unqualified type miss under explicit search_path shadows withTypeSession/prev.
				return "", false
			}
			ut, ok, err := lookupUserType(mgr, rawName)
			if err != nil || !ok {
				return "", false
			}
			b, err := json.Marshal(ut)
			if err != nil {
				return "", false
			}
			return string(b), true
		}
		if strings.HasPrefix(key, typeTxColLookupPrefix) && c.activeTx != nil && c.txTypeBindings != nil {
			tbl := key[len(typeTxColLookupPrefix):]
			if cols, ok := c.txTypeBindings[tbl]; ok {
				if len(cols) == 0 {
					return "", true
				}
				b, err := json.Marshal(cols)
				if err != nil {
					return "", false
				}
				return string(b), true
			}
		}
		if strings.HasPrefix(key, seqLookupPrefix) {
			s := c.ensureSeqSession()
			parts := strings.SplitN(key[len(seqLookupPrefix):], "\x00", 3)
			for len(parts) < 3 {
				parts = append(parts, "")
			}
			v, err := s.op(parts[0], parts[1], parts[2])
			if err != nil {
				return "e:" + err.Error(), true
			}
			return "v:" + strconv.FormatInt(v, 10), true
		}
		if prev != nil {
			return prev(key)
		}
		return "", false
	}
	return c.lookupSessionSetting(prev, key)
}

func lookupStmtPrevCacheLocked(slots *[stmtPrevCacheSlots]stmtPrevCacheEntry, parent context.Context) (*stmtCatalogContext, bool) {
	if slots[0].parent == parent && slots[0].wrapped != nil {
		return slots[0].wrapped, true
	}
	for i := 1; i < stmtPrevCacheSlots; i++ {
		if slots[i].parent == parent && slots[i].wrapped != nil {
			hit := slots[i]
			copy(slots[1:i+1], slots[0:i])
			slots[0] = hit
			return hit.wrapped, true
		}
	}
	return nil, false
}

func insertStmtPrevCacheLocked(slots *[stmtPrevCacheSlots]stmtPrevCacheEntry, parent context.Context, wrapped *stmtCatalogContext) {
	copy(slots[1:], slots[:stmtPrevCacheSlots-1])
	slots[0] = stmtPrevCacheEntry{parent: parent, wrapped: wrapped}
}

// withConnStatementContext fuses withInsertStatementTimestamp, withSeqSession,
// withTypeSession, withSearchPathSession, and withSessionSettings into a single
// cached per-connection *stmtCatalogContext wrapper so repeated statements
// reusing up to four alternating connection contexts incur zero allocations.
func (c *sqlConn) withConnStatementContext(ctx context.Context, stmt Stmt) context.Context {
	if c == nil {
		return ctx
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if sc, ok := ctx.(*stmtCatalogContext); ok && sc.conn == c {
		if c.txStartMicros == 0 && HasInsertCurrentTimestamp(stmt) {
			return c.withInsertStatementTimestamp(sc, stmt)
		}
		return sc
	}
	cache := &c.sessionSettingsCache
	var wrapped context.Context
	if isBackgroundSessionCtx(ctx) {
		if bg := cache.bgStmtCtx.Load(); bg != nil {
			wrapped = bg
		} else {
			cache.mu.Lock()
			_, wrapped = c.ensureDefaultStmtLookupLocked()
			cache.mu.Unlock()
		}
	} else {
		prev := SessionParamLookupFromContext(ctx)
		cacheable := isComparableSessionCtx(ctx) && catalogConn(ctx) == nil
		if prev == nil {
			if !cacheable {
				var defaultLookup func(string) (string, bool)
				if bg := cache.bgStmtCtx.Load(); bg != nil {
					defaultLookup = bg.lookup
				} else {
					cache.mu.Lock()
					defaultLookup, _ = c.ensureDefaultStmtLookupLocked()
					cache.mu.Unlock()
				}
				wrapped = &stmtCatalogContext{Context: ctx, conn: c, lookup: defaultLookup}
			} else {
				cache.mu.Lock()
				defaultLookup, _ := c.ensureDefaultStmtLookupLocked()
				if hit, ok := lookupStmtPrevCacheLocked(&cache.lastStmtNoPrev, ctx); ok {
					wrapped = hit
					cache.mu.Unlock()
				} else {
					w := &stmtCatalogContext{Context: ctx, conn: c, lookup: defaultLookup}
					insertStmtPrevCacheLocked(&cache.lastStmtNoPrev, ctx, w)
					cache.mu.Unlock()
					wrapped = w
				}
			}
		} else if cacheable {
			cache.mu.Lock()
			if hit, ok := lookupStmtPrevCacheLocked(&cache.lastStmtPrev, ctx); ok {
				wrapped = hit
				cache.mu.Unlock()
			} else {
				w := &stmtCatalogContext{Context: ctx, conn: c, prevLookup: prev}
				insertStmtPrevCacheLocked(&cache.lastStmtPrev, ctx, w)
				cache.mu.Unlock()
				wrapped = w
			}
		} else {
			wrapped = &stmtCatalogContext{Context: ctx, conn: c, prevLookup: prev}
		}
	}
	if c.txStartMicros == 0 && HasInsertCurrentTimestamp(stmt) {
		return c.withInsertStatementTimestamp(wrapped, stmt)
	}
	return wrapped
}

func parseAggMetaMode(raw string) (aggregateMetadataMode, error) {
	v := strings.ToLower(strings.TrimSpace(unquoteSQLSettingValue(raw)))
	switch v {
	case "auto", "on", "default":
		return aggMetaAuto, nil
	case "off", "false", "0":
		return aggMetaOff, nil
	default:
		return aggMetaAuto, fmt.Errorf("%w: invalid treedb.aggregate_metadata value %q (expected 'auto' or 'off')", ErrSyntax, raw)
	}
}

func parseMemoryBytesValue(raw string) (int64, error) {
	v := strings.TrimSpace(unquoteSQLSettingValue(raw))
	if strings.EqualFold(v, "default") {
		return 0, nil
	}
	if v == "" {
		return 0, fmt.Errorf("%w: empty max_memory_bytes value", ErrSyntax)
	}
	upper := strings.ToUpper(v)
	mult := int64(1)
	numStr := upper
	switch {
	case strings.HasSuffix(upper, "GIB"):
		mult = 1 << 30
		numStr = strings.TrimSpace(upper[:len(upper)-3])
	case strings.HasSuffix(upper, "GB"):
		mult = 1 << 30
		numStr = strings.TrimSpace(upper[:len(upper)-2])
	case strings.HasSuffix(upper, "MIB"):
		mult = 1 << 20
		numStr = strings.TrimSpace(upper[:len(upper)-3])
	case strings.HasSuffix(upper, "MB"):
		mult = 1 << 20
		numStr = strings.TrimSpace(upper[:len(upper)-2])
	case strings.HasSuffix(upper, "KIB"):
		mult = 1 << 10
		numStr = strings.TrimSpace(upper[:len(upper)-3])
	case strings.HasSuffix(upper, "KB"):
		mult = 1 << 10
		numStr = strings.TrimSpace(upper[:len(upper)-2])
	case strings.HasSuffix(upper, "B") && len(upper) > 1:
		mult = 1
		numStr = strings.TrimSpace(upper[:len(upper)-1])
	}
	n, err := strconv.ParseInt(numStr, 10, 64)
	if err != nil || n <= 0 {
		return 0, fmt.Errorf("%w: invalid max_memory_bytes value %q (must be positive integer bytes)", ErrSyntax, raw)
	}
	if mult > 1 && n > math.MaxInt64/mult {
		return 0, fmt.Errorf("%w: max_memory_bytes value %q overflows int64", ErrSyntax, raw)
	}
	return n * mult, nil
}

func unquoteSQLSettingValue(s string) string {
	s = strings.TrimSpace(s)
	if len(s) >= 2 && ((s[0] == '\'' && s[len(s)-1] == '\'') || (s[0] == '"' && s[len(s)-1] == '"')) {
		return s[1 : len(s)-1]
	}
	return s
}

func stripTrailingSemicolon(s string) string {
	s = strings.TrimSpace(s)
	s = strings.TrimSuffix(s, ";")
	return strings.TrimSpace(s)
}

// matchSQLSessionSet checks whether queryStr is a session SET or RESET command
// for treedb.aggregate_metadata or max_memory_bytes.
func matchSQLSessionSet(queryStr string) (sqlSessionSettingCmd, bool, error) {
	i, ok := skipSQLSpaceAndComments(queryStr, 0)
	if !ok || i >= len(queryStr) {
		return sqlSessionSettingCmd{}, false, nil
	}
	switch queryStr[i] {
	case 's', 'S', 'r', 'R':
	default:
		return sqlSessionSettingCmd{}, false, nil
	}
	rest := stripTrailingSemicolon(queryStr[i:])
	fields := strings.Fields(rest)
	if len(fields) < 2 {
		return sqlSessionSettingCmd{}, false, nil
	}
	kw := strings.ToUpper(fields[0])
	if kw == "RESET" {
		target := strings.ToLower(strings.TrimSpace(fields[1]))
		if len(fields) != 2 {
			return sqlSessionSettingCmd{}, false, nil
		}
		switch target {
		case "treedb.aggregate_metadata":
			return sqlSessionSettingCmd{kind: sqlSessionSettingResetAggMeta}, true, nil
		case "max_memory_bytes", "treedb.max_memory_bytes":
			return sqlSessionSettingCmd{kind: sqlSessionSettingResetMaxMem}, true, nil
		case "all":
			return sqlSessionSettingCmd{kind: sqlSessionSettingResetAll}, true, nil
		default:
			return sqlSessionSettingCmd{}, false, nil
		}
	}
	if kw != "SET" {
		return sqlSessionSettingCmd{}, false, nil
	}
	// Strip leading "SET" and optional "SESSION" / "LOCAL".
	afterSet := strings.TrimSpace(rest[len(fields[0]):])
	upperAfter := strings.ToUpper(afterSet)
	isLocal := false
	if strings.HasPrefix(upperAfter, "SESSION ") || strings.HasPrefix(upperAfter, "SESSION\t") {
		afterSet = strings.TrimSpace(afterSet[len("SESSION"):])
	} else if strings.HasPrefix(upperAfter, "LOCAL ") || strings.HasPrefix(upperAfter, "LOCAL\t") {
		isLocal = true
		afterSet = strings.TrimSpace(afterSet[len("LOCAL"):])
	}

	// Split name and value on '=' or 'TO'.
	var namePart, valPart string
	if eqIdx := strings.IndexByte(afterSet, '='); eqIdx >= 0 {
		namePart = strings.TrimSpace(afterSet[:eqIdx])
		valPart = strings.TrimSpace(afterSet[eqIdx+1:])
	} else {
		subFields := strings.Fields(afterSet)
		if len(subFields) >= 3 && strings.EqualFold(subFields[1], "TO") {
			namePart = subFields[0]
			valPart = strings.Join(subFields[2:], " ")
		} else {
			return sqlSessionSettingCmd{}, false, nil
		}
	}
	normName := strings.ToLower(strings.Trim(namePart, `"`))
	switch normName {
	case "treedb.aggregate_metadata":
		if isLocal {
			return sqlSessionSettingCmd{}, true, fmt.Errorf("%w: SET LOCAL %s is not supported", ErrUnsupportedSQL, normName)
		}
		mode, err := parseAggMetaMode(valPart)
		if err != nil {
			return sqlSessionSettingCmd{}, true, err
		}
		return sqlSessionSettingCmd{kind: sqlSessionSettingSetAggMeta, aggMode: mode}, true, nil
	case "max_memory_bytes", "treedb.max_memory_bytes":
		if isLocal {
			return sqlSessionSettingCmd{}, true, fmt.Errorf("%w: SET LOCAL %s is not supported", ErrUnsupportedSQL, normName)
		}
		val, err := parseMemoryBytesValue(valPart)
		if err != nil {
			return sqlSessionSettingCmd{}, true, err
		}
		return sqlSessionSettingCmd{kind: sqlSessionSettingSetMaxMem, memVal: val}, true, nil
	default:
		return sqlSessionSettingCmd{}, false, nil
	}
}

// matchSQLSessionShow checks whether queryStr is SHOW treedb.aggregate_metadata
// or SHOW max_memory_bytes.
func matchSQLSessionShow(queryStr string) (sqlSessionSettingKind, bool) {
	i, ok := skipSQLSpaceAndComments(queryStr, 0)
	if !ok || i >= len(queryStr) {
		return sqlSessionSettingNone, false
	}
	if queryStr[i] != 's' && queryStr[i] != 'S' {
		return sqlSessionSettingNone, false
	}
	rest := stripTrailingSemicolon(queryStr[i:])
	fields := strings.Fields(rest)
	if len(fields) != 2 || !strings.EqualFold(fields[0], "SHOW") {
		return sqlSessionSettingNone, false
	}
	switch strings.ToLower(strings.Trim(fields[1], `"`)) {
	case "treedb.aggregate_metadata":
		return sqlSessionSettingShowAggMeta, true
	case "max_memory_bytes", "treedb.max_memory_bytes":
		return sqlSessionSettingShowMaxMem, true
	default:
		return sqlSessionSettingNone, false
	}
}

func (c *sqlConn) execSessionSetting(cmd sqlSessionSettingCmd, args []driver.NamedValue) (driver.Result, error) {
	if len(args) != 0 {
		return nil, fmt.Errorf("%w: SET/RESET takes no arguments, got %d", ErrSyntax, len(args))
	}
	switch cmd.kind {
	case sqlSessionSettingSetAggMeta:
		_ = c.resetConnSessionParam("treedb.aggregate_metadata", false)
		c.aggMetaMode = cmd.aggMode
		c.aggMetaModeSet = true
	case sqlSessionSettingSetMaxMem:
		_ = c.resetConnSessionParam("max_memory_bytes", false)
		_ = c.resetConnSessionParam("treedb.max_memory_bytes", false)
		c.sessionMaxMemBytes = cmd.memVal
	case sqlSessionSettingResetAggMeta:
		_ = c.resetConnSessionParam("treedb.aggregate_metadata", false)
		c.aggMetaMode = aggMetaAuto
		c.aggMetaModeSet = false
	case sqlSessionSettingResetMaxMem:
		_ = c.resetConnSessionParam("max_memory_bytes", false)
		_ = c.resetConnSessionParam("treedb.max_memory_bytes", false)
		c.sessionMaxMemBytes = 0
	case sqlSessionSettingResetAll:
		seen := map[string]bool{
			"treedb.aggregate_metadata": true,
			"max_memory_bytes":          true,
		}
		keys := []string{"treedb.aggregate_metadata", "max_memory_bytes"}
		for k := range c.sessionParams {
			if !seen[k] {
				seen[k] = true
				keys = append(keys, k)
			}
		}
		for _, k := range keys {
			_ = c.resetConnSessionParam(k, false)
		}
		c.setSearchPathWithUndo(&SetSearchPathStmt{ResetToDefault: true}, false)
		c.aggMetaMode = aggMetaAuto
		c.aggMetaModeSet = false
		c.sessionMaxMemBytes = 0
	}
	c.invalidateSessionSettingsCache()
	return driver.RowsAffected(0), nil
}

type sessionShowRows struct {
	col  string
	val  string
	done bool
}

func (r *sessionShowRows) Columns() []string { return []string{r.col} }
func (r *sessionShowRows) ColumnTypeDatabaseTypeName(index int) string {
	if index != 0 {
		return ""
	}
	return "TEXT"
}
func (r *sessionShowRows) Close() error { r.done = true; return nil }
func (r *sessionShowRows) Next(dest []driver.Value) error {
	if r.done {
		return io.EOF
	}
	r.done = true
	dest[0] = r.val
	return nil
}

func (c *sqlConn) querySessionShow(ctx context.Context, kind sqlSessionSettingKind, args []driver.NamedValue) (driver.Rows, error) {
	if len(args) != 0 {
		return nil, fmt.Errorf("%w: SHOW takes no arguments, got %d", ErrSyntax, len(args))
	}
	switch kind {
	case sqlSessionSettingShowAggMeta:
		return &sessionShowRows{col: "treedb.aggregate_metadata", val: c.effectiveAggMetaMode(ctx).String()}, nil
	case sqlSessionSettingShowMaxMem:
		mem := c.effectiveQueryOptsWithCtx(ctx).MaxMemoryBytes
		if mem <= 0 {
			mem = query.DefaultMaxMemoryBytes
		}
		return &sessionShowRows{col: "max_memory_bytes", val: strconv.FormatInt(mem, 10)}, nil
	default:
		return nil, fmt.Errorf("%w: unknown SHOW setting", ErrSyntax)
	}
}

// --- QueryReady Analytical SQL Matcher & Direct Executor (#6957) ---

type qrdColKind uint8

const (
	qrdColGroupKey qrdColKind = iota
	qrdColHour
	qrdColCount
	qrdColDistinctCount
	qrdColInt64 // MIN, MAX, SUM, Span, or SumSecondOfDaySquare
)

type qrdOrderSpec struct {
	colIdx int
	desc   bool
}

type queryReadySQLPlan struct {
	req             collections.ColumnPhysicalQueryRequest
	matchedAggMeta  string
	aggMetaMode     aggregateMetadataMode
	outCols         []string
	outKinds        []qrdColKind
	outSpanDivs     []int64 // per-output-column divisor (>= 1); for q5 date_diff unit scaling
	orderBy         []qrdOrderSpec
	limit           int
	pushedPreds     []string
	alreadyOrdered  bool // true when kernel TopK already returns exact SQL order
	isScalarSumExpr bool // true for qexpr (returns 1 row, NULL if 0 rows)
}

type qrdColumnInfo struct {
	name       string
	path       string
	valueType  string
	dictionary bool
	nullable   bool
}

type qrdCollectionSchema struct {
	byPath            map[string]qrdColumnInfo
	columnCount       int
	aggregates        []collections.ColumnAggregateMetadata
	hasMutations      bool
	totalParts        int
	hasColumnShredded bool
	hasTypedStorage   bool
}

const qrdSchemaCacheSize = 128 // must be power of 2

type qrdSchemaCacheEntry struct {
	metaPtr *collections.CollectionMeta
	schema  qrdCollectionSchema
	ok      bool
}

var qrdSchemaCacheTable [qrdSchemaCacheSize]atomic.Pointer[qrdSchemaCacheEntry]

func inspectQRDCollectionSchemaCached(metaPtr *collections.CollectionMeta) (qrdCollectionSchema, bool) {
	if metaPtr == nil {
		return qrdCollectionSchema{}, false
	}
	h := uint64(uintptr(unsafe.Pointer(metaPtr))) * 0x9e3779b97f4a7c15
	slot := int((h ^ (h >> 16)) & (qrdSchemaCacheSize - 1))
	if entry := qrdSchemaCacheTable[slot].Load(); entry != nil && entry.metaPtr == metaPtr {
		return entry.schema, entry.ok
	}
	schema, ok := inspectQRDCollectionSchema(*metaPtr)
	qrdSchemaCacheTable[slot].Store(&qrdSchemaCacheEntry{
		metaPtr: metaPtr,
		schema:  schema,
		ok:      ok,
	})
	return schema, ok
}

func inspectQRDCollectionSchema(meta collections.CollectionMeta) (qrdCollectionSchema, bool) {
	var schema qrdCollectionSchema
	schema.byPath = make(map[string]qrdColumnInfo)
	seenCols := make(map[string]struct{})

	addCol := func(name, path, vt string, dict, nullable bool) {
		if name == "" {
			name = path
		}
		if path == "" {
			path = name
		}
		if name != "" {
			if _, seen := seenCols[name]; !seen {
				seenCols[name] = struct{}{}
				schema.columnCount++
			}
		}
		info := qrdColumnInfo{
			name:       name,
			path:       path,
			valueType:  strings.ToLower(vt),
			dictionary: dict,
			nullable:   nullable,
		}
		if path != "" {
			schema.byPath[path] = info
		}
		if name != "" {
			schema.byPath[name] = info
		}
	}

	if cs := meta.Options.ColumnStore; cs != nil && cs.Enabled {
		schema.hasColumnShredded = true
		schema.hasTypedStorage = true
		schema.hasMutations = cs.PhysicalMutationParts > 0
		for _, c := range cs.Columns {
			addCol(c.Name, c.Path, string(c.ValueType), c.Dictionary, c.Nullable)
		}
		schema.aggregates = cs.AggregateMetadata
	}
	if sc := meta.Options.ColumnSidecars; sc != nil && len(sc.Columns) > 0 {
		schema.hasTypedStorage = true
		for _, c := range sc.Columns {
			addCol(c.Name, c.Path, string(c.ValueType), c.Dictionary, c.Nullable)
		}
		if len(sc.AggregateMetadata) > 0 {
			schema.aggregates = sc.AggregateMetadata
		}
	}
	if !schema.hasTypedStorage || len(schema.byPath) == 0 {
		return qrdCollectionSchema{}, false
	}
	// Fallback JSON extraction of aggregate_metadata if not populated directly.
	if len(schema.aggregates) == 0 {
		if raw, err := json.Marshal(meta.Options); err == nil {
			var env struct {
				Typed struct {
					AggregateMetadata []collections.ColumnAggregateMetadata `json:"aggregate_metadata"`
				} `json:"column_store"`
			}
			if json.Unmarshal(raw, &env) == nil && len(env.Typed.AggregateMetadata) > 0 {
				schema.aggregates = env.Typed.AggregateMetadata
			}
		}
	}
	return schema, true
}

func (s *qrdCollectionSchema) matchAggregateMetadata(req collections.ColumnPhysicalQueryRequest) string {
	if len(s.aggregates) == 0 {
		return ""
	}
	for _, agg := range s.aggregates {
		if agg.Name == "" || agg.GroupColumn != req.GroupColumn || agg.Column != req.ValueColumn {
			continue
		}
		kindMatch := false
		switch req.Kind {
		case collections.ColumnPhysicalQueryGroupCount:
			kindMatch = agg.Kind == collections.ColumnAggregateCount
		case collections.ColumnPhysicalQueryGroupHourCount:
			kindMatch = agg.Kind == collections.ColumnAggregateGroupHourCount
		case collections.ColumnPhysicalQueryGroupMinInt64:
			kindMatch = agg.Kind == collections.ColumnAggregateMin
		case collections.ColumnPhysicalQueryGroupMaxInt64:
			kindMatch = agg.Kind == collections.ColumnAggregateMax
		case collections.ColumnPhysicalQueryGroupInt64Span:
			kindMatch = agg.Kind == collections.ColumnAggregateMin || agg.Kind == collections.ColumnAggregateMax
		}
		if !kindMatch {
			continue
		}
		if qrdPredicatesEqual(agg.Predicates, req.Predicates) {
			return agg.Name
		}
	}
	return ""
}

func qrdPredicatesEqual(a, b []collections.ColumnPhysicalQueryPredicate) bool {
	if len(a) != len(b) {
		return false
	}
	used := make([]bool, len(b))
	for _, pa := range a {
		ka := pa.Kind
		if ka == "" {
			ka = collections.ColumnPhysicalQueryPredicateEqual
		}
		matched := false
		for j, pb := range b {
			if used[j] || pa.Column != pb.Column {
				continue
			}
			kb := pb.Kind
			if kb == "" {
				kb = collections.ColumnPhysicalQueryPredicateEqual
			}
			if ka != kb {
				continue
			}
			if ka == collections.ColumnPhysicalQueryPredicateEqual {
				if pa.Value != pb.Value {
					continue
				}
			} else {
				if len(pa.Values) != len(pb.Values) {
					continue
				}
				setA := make(map[string]struct{}, len(pa.Values))
				for _, v := range pa.Values {
					setA[v] = struct{}{}
				}
				if len(setA) != len(pa.Values) {
					continue
				}
				setB := make(map[string]struct{}, len(pb.Values))
				same := true
				for _, v := range pb.Values {
					if _, ok := setA[v]; !ok {
						same = false
						break
					}
					setB[v] = struct{}{}
				}
				if !same || len(setB) != len(setA) {
					continue
				}
			}
			used[j] = true
			matched = true
			break
		}
		if !matched {
			return false
		}
	}
	return true
}

// matchQueryReadySQLPlan inspects a parsed SelectStmt and attempts to lower it
// directly onto a parallel QueryReadyColumnGeneration (or AutoAggregateMetadata)
// physical query plan without constructing a full generic CompiledPlan.
func matchQueryReadySQLPlan(
	col *collections.Collection,
	sel *SelectStmt,
	params []ParamValue,
	aggMode aggregateMetadataMode,
) (*queryReadySQLPlan, qrdCollectionSchema, bool) {
	if col == nil || sel == nil || col.RLSEnabled() {
		return nil, qrdCollectionSchema{}, false
	}
	if sel.Distinct || sel.HasExtended || len(sel.With) > 0 ||
		sel.From.Name == "" || sel.From.Subquery != nil || sel.From.TableFunc != nil ||
		sel.Join != nil || len(sel.ExtraJoins) > 0 || sel.Unnest != nil ||
		sel.Having != nil || sel.Offset != nil || len(sel.Select) == 0 {
		return nil, qrdCollectionSchema{}, false
	}

	schema, ok := inspectQRDCollectionSchemaCached(col.CachedMeta())
	if !ok {
		return nil, qrdCollectionSchema{}, false
	}

	// Parse optional LIMIT.
	limit := 0
	if sel.Limit != nil {
		v, ok := qrdEvalConstInt64(sel.Limit, params)
		if !ok || v <= 0 || v > math.MaxInt32 {
			return nil, schema, false
		}
		limit = int(v)
	}

	primaryTable := sel.From.Name
	primaryAlias := sel.From.Alias

	// Helper to normalize an IdentExpr by stripping table/alias prefix.
	normPath := func(e Expr) (string, bool) {
		id, ok := e.(*IdentExpr)
		if !ok || len(id.Parts) == 0 {
			return "", false
		}
		parts := id.Parts
		if len(parts) > 1 {
			base := parts[0]
			if base == "_doc" || base == "doc" || (primaryAlias != "" && base == primaryAlias) || base == primaryTable {
				parts = parts[1:]
			}
		}
		if len(parts) == 1 {
			return parts[0], true
		}
		return strings.Join(parts, "."), true
	}

	// Parse WHERE predicates: only conjunctive equality, IN-list, and col != '' on dictionary string columns.
	var preds []collections.ColumnPhysicalQueryPredicate
	var pushed []string
	filteredNonNull := make(map[string]bool)
	skipEmptyCols := make(map[string]bool)

	var parseWhere func(e Expr) bool
	parseWhere = func(e Expr) bool {
		if e == nil {
			return true
		}
		switch x := e.(type) {
		case *BinaryExpr:
			if x.Op == query.OpAnd {
				return parseWhere(x.Left) && parseWhere(x.Right)
			}
			if x.Op == query.OpEq || x.Op == query.OpNeq {
				var fieldPath string
				var strVal string
				var gotField, gotVal bool
				if p, ok := normPath(x.Left); ok {
					if v, ok2 := qrdEvalConstString(x.Right, params); ok2 {
						fieldPath, strVal, gotField, gotVal = p, v, true, true
					}
				} else if p, ok := normPath(x.Right); ok {
					if v, ok2 := qrdEvalConstString(x.Left, params); ok2 {
						fieldPath, strVal, gotField, gotVal = p, v, true, true
					}
				}
				if !gotField || !gotVal {
					return false
				}
				ci, exists := schema.byPath[fieldPath]
				if !exists || !ci.dictionary || ci.valueType != "string" {
					return false
				}
				if x.Op == query.OpNeq {
					if strVal != "" {
						return false
					}
					skipEmptyCols[ci.name] = true
					filteredNonNull[ci.name] = true
					pushed = append(pushed, fmt.Sprintf("%s != ''", ci.name))
					return true
				}
				if ci.nullable && strVal == "" {
					return false
				}
				preds = append(preds, collections.ColumnPhysicalQueryPredicate{
					Column: ci.name,
					Kind:   collections.ColumnPhysicalQueryPredicateEqual,
					Value:  strVal,
				})
				filteredNonNull[ci.name] = true
				pushed = append(pushed, fmt.Sprintf("%s = %q", ci.name, strVal))
				return true
			}
			return false
		case *InExpr:
			if x.Negated || len(x.List) == 0 {
				return false
			}
			fieldPath, ok := normPath(x.Child)
			if !ok {
				return false
			}
			ci, exists := schema.byPath[fieldPath]
			if !exists || !ci.dictionary || ci.valueType != "string" {
				return false
			}
			vals := make([]string, 0, len(x.List))
			for _, item := range x.List {
				v, ok := qrdEvalConstString(item, params)
				if !ok {
					return false
				}
				if ci.nullable && v == "" {
					return false
				}
				vals = append(vals, v)
			}
			preds = append(preds, collections.ColumnPhysicalQueryPredicate{
				Column: ci.name,
				Kind:   collections.ColumnPhysicalQueryPredicateInList,
				Values: vals,
			})
			filteredNonNull[ci.name] = true
			pushed = append(pushed, fmt.Sprintf("%s IN (%d values)", ci.name, len(vals)))
			return true
		default:
			return false
		}
	}
	if !parseWhere(sel.Where) {
		return nil, schema, false
	}

	// Build alias map from SELECT items for resolving GROUP BY and ORDER BY references.
	aliasExpr := make(map[string]Expr, len(sel.Select))
	outCols := make([]string, len(sel.Select))
	for i, item := range sel.Select {
		if item.Star || item.Expr == nil {
			return nil, schema, false
		}
		if item.Alias != "" {
			outCols[i] = item.Alias
			aliasExpr[item.Alias] = item.Expr
		} else {
			outCols[i] = defaultExprName(item.Expr, fmt.Sprintf("col%d", i))
		}
	}

	resolveAlias := func(e Expr) Expr {
		if id, ok := e.(*IdentExpr); ok && len(id.Parts) == 1 {
			if ae, exists := aliasExpr[id.Parts[0]]; exists {
				return ae
			}
		}
		return e
	}

	// Case A: Unfiltered scalar expression scan (qexpr):
	// SELECT SUM((intDiv(time_us, 1000000) % 86400) * (intDiv(time_us, 1000000) % 86400)) FROM tbl
	if len(sel.GroupBy) == 0 {
		if len(preds) != 0 || len(skipEmptyCols) != 0 || len(sel.Select) != 1 || len(sel.OrderBy) != 0 {
			return nil, schema, false
		}
		fn, ok := sel.Select[0].Expr.(*FuncExpr)
		if !ok || fn.Name != "SUM" || fn.Distinct || fn.Star || len(fn.Args) != 1 {
			return nil, schema, false
		}
		valPath, ok := qrdMatchSecondOfDaySquare(fn.Args[0], normPath)
		if !ok {
			return nil, schema, false
		}
		vf, exists := schema.byPath[valPath]
		if !exists || vf.valueType != "int64" || vf.nullable {
			return nil, schema, false
		}
		req := collections.ColumnPhysicalQueryRequest{
			Kind:        collections.ColumnPhysicalQuerySumSecondOfDaySquare,
			ValueColumn: vf.name,
		}
		plan := &queryReadySQLPlan{
			req:             req,
			aggMetaMode:     aggMode,
			outCols:         outCols,
			outKinds:        []qrdColKind{qrdColInt64},
			outSpanDivs:     []int64{1},
			limit:           limit,
			pushedPreds:     pushed,
			alreadyOrdered:  true,
			isScalarSumExpr: true,
		}
		return plan, schema, true
	}

	// Case B: Grouped analytical queries (q1-q5).
	allowNullableString := func(ci qrdColumnInfo, coalescedEmpty bool) bool {
		if !ci.nullable {
			return true
		}
		return coalescedEmpty || filteredNonNull[ci.name]
	}

	// Parse GROUP BY keys.
	var (
		hasGroupStr  bool
		groupCol     qrdColumnInfo
		groupStrExpr Expr
		hasGroupHour bool
		hourCol      qrdColumnInfo
		hourExpr     Expr
	)

	if len(sel.GroupBy) == 1 {
		ge := resolveAlias(sel.GroupBy[0])
		p, coalescedEmpty, ok := qrdUnwrapStringField(ge, normPath)
		if !ok {
			return nil, schema, false
		}
		ci, exists := schema.byPath[p]
		if !exists || !ci.dictionary || ci.valueType != "string" {
			return nil, schema, false
		}
		if !allowNullableString(ci, coalescedEmpty) {
			return nil, schema, false
		}
		hasGroupStr = true
		groupCol = ci
		groupStrExpr = ge
	} else if len(sel.GroupBy) == 2 {
		for _, rawGE := range sel.GroupBy {
			ge := resolveAlias(rawGE)
			if hp, ok := qrdMatchHourExpr(ge, normPath); ok {
				if hasGroupHour {
					return nil, schema, false
				}
				vf, exists := schema.byPath[hp]
				if !exists || vf.valueType != "int64" || vf.nullable {
					return nil, schema, false
				}
				hasGroupHour = true
				hourCol = vf
				hourExpr = ge
			} else if sp, coalescedEmpty, ok := qrdUnwrapStringField(ge, normPath); ok {
				if hasGroupStr {
					return nil, schema, false
				}
				ci, exists := schema.byPath[sp]
				if !exists || !ci.dictionary || ci.valueType != "string" {
					return nil, schema, false
				}
				if !allowNullableString(ci, coalescedEmpty) {
					return nil, schema, false
				}
				hasGroupStr = true
				groupCol = ci
				groupStrExpr = ge
			} else {
				return nil, schema, false
			}
		}
		if !hasGroupStr || !hasGroupHour {
			return nil, schema, false
		}
	} else {
		return nil, schema, false
	}

	// Verify any col != '' predicate targets the group column.
	skipEmptyGroupKey := false
	for sc := range skipEmptyCols {
		if sc != groupCol.name {
			return nil, schema, false
		}
		skipEmptyGroupKey = true
	}

	// Inspect SELECT list items against the group keys and supported aggregates.
	outKinds := make([]qrdColKind, len(sel.Select))
	outSpanDivs := make([]int64, len(sel.Select))
	for i := range outSpanDivs {
		outSpanDivs[i] = 1
	}
	var (
		hasCount    bool
		hasDistinct bool
		distinctCol qrdColumnInfo
		hasMin      bool
		hasMax      bool
		hasSum      bool
		hasSpan     bool
		valueCol    qrdColumnInfo
		hasValueCol bool
		aggColIdx   = -1
	)

	setValueCol := func(path string) bool {
		vf, exists := schema.byPath[path]
		if !exists || vf.valueType != "int64" || vf.nullable {
			return false
		}
		if hasValueCol && valueCol.name != vf.name {
			return false
		}
		valueCol = vf
		hasValueCol = true
		return true
	}

	for i, item := range sel.Select {
		e := item.Expr
		// Check if it matches group string key.
		if sp, ce, ok := qrdUnwrapStringField(e, normPath); ok {
			if ci, exists := schema.byPath[sp]; exists && ci.name == groupCol.name && allowNullableString(ci, ce) {
				outKinds[i] = qrdColGroupKey
				continue
			}
		}
		// Check if it matches group hour key.
		if hasGroupHour {
			if hp, ok := qrdMatchHourExpr(e, normPath); ok {
				if vf, exists := schema.byPath[hp]; exists && vf.name == hourCol.name {
					outKinds[i] = qrdColHour
					continue
				}
			}
		}
		// Check span expression: MAX(ts) - MIN(ts) or date_diff(unit, MIN(ts), MAX(ts)).
		if vp, div, ok := qrdMatchSpanExpr(e, normPath); ok {
			if !setValueCol(vp) {
				return nil, schema, false
			}
			hasSpan = true
			outSpanDivs[i] = div
			outKinds[i] = qrdColInt64
			aggColIdx = i
			continue
		}
		// Check aggregate function calls.
		fn, ok := e.(*FuncExpr)
		if !ok {
			return nil, schema, false
		}
		switch fn.Name {
		case "COUNT":
			if fn.Star || len(fn.Args) == 0 {
				if fn.Distinct {
					return nil, schema, false
				}
				hasCount = true
				outKinds[i] = qrdColCount
				if aggColIdx < 0 {
					aggColIdx = i
				}
			} else if len(fn.Args) == 1 && fn.Distinct {
				dp, ce, ok := qrdUnwrapStringField(fn.Args[0], normPath)
				if !ok {
					return nil, schema, false
				}
				dc, exists := schema.byPath[dp]
				if !exists || !dc.dictionary || dc.valueType != "string" || !allowNullableString(dc, ce) {
					return nil, schema, false
				}
				if hasDistinct && distinctCol.name != dc.name {
					return nil, schema, false
				}
				hasDistinct = true
				distinctCol = dc
				outKinds[i] = qrdColDistinctCount
				if aggColIdx < 0 {
					aggColIdx = i
				}
			} else {
				return nil, schema, false
			}
		case "UNIQEXACT":
			if len(fn.Args) != 1 {
				return nil, schema, false
			}
			dp, ce, ok := qrdUnwrapStringField(fn.Args[0], normPath)
			if !ok {
				return nil, schema, false
			}
			dc, exists := schema.byPath[dp]
			if !exists || !dc.dictionary || dc.valueType != "string" || !allowNullableString(dc, ce) {
				return nil, schema, false
			}
			if hasDistinct && distinctCol.name != dc.name {
				return nil, schema, false
			}
			hasDistinct = true
			distinctCol = dc
			outKinds[i] = qrdColDistinctCount
			if aggColIdx < 0 {
				aggColIdx = i
			}
		case "MIN":
			if fn.Distinct || fn.Star || len(fn.Args) != 1 {
				return nil, schema, false
			}
			vp, ok := qrdUnwrapInt64Field(fn.Args[0], normPath)
			if !ok || !setValueCol(vp) {
				return nil, schema, false
			}
			hasMin = true
			outKinds[i] = qrdColInt64
			aggColIdx = i
		case "MAX":
			if fn.Distinct || fn.Star || len(fn.Args) != 1 {
				return nil, schema, false
			}
			vp, ok := qrdUnwrapInt64Field(fn.Args[0], normPath)
			if !ok || !setValueCol(vp) {
				return nil, schema, false
			}
			hasMax = true
			outKinds[i] = qrdColInt64
			aggColIdx = i
		case "SUM":
			if fn.Distinct || fn.Star || len(fn.Args) != 1 {
				return nil, schema, false
			}
			vp, ok := qrdUnwrapInt64Field(fn.Args[0], normPath)
			if !ok || !setValueCol(vp) {
				return nil, schema, false
			}
			hasSum = true
			outKinds[i] = qrdColInt64
			aggColIdx = i
		default:
			return nil, schema, false
		}
	}

	_ = groupStrExpr
	_ = hourExpr

	// Determine physical query kind.
	req := collections.ColumnPhysicalQueryRequest{
		GroupColumn:       groupCol.name,
		Predicates:        preds,
		SkipEmptyGroupKey: skipEmptyGroupKey,
	}

	switch {
	case hasGroupHour:
		if !hasCount || hasDistinct || hasMin || hasMax || hasSum || hasSpan {
			return nil, schema, false
		}
		req.Kind = collections.ColumnPhysicalQueryGroupHourCount
		req.ValueColumn = hourCol.name
	case hasSpan:
		if hasCount || hasDistinct || hasMin || hasMax || hasSum {
			return nil, schema, false
		}
		req.Kind = collections.ColumnPhysicalQueryGroupInt64Span
		req.ValueColumn = valueCol.name
	case hasMin && !hasMax && !hasSum && !hasCount && !hasDistinct:
		req.Kind = collections.ColumnPhysicalQueryGroupMinInt64
		req.ValueColumn = valueCol.name
	case hasMax && !hasMin && !hasSum && !hasCount && !hasDistinct:
		req.Kind = collections.ColumnPhysicalQueryGroupMaxInt64
		req.ValueColumn = valueCol.name
	case hasSum && !hasMin && !hasMax && !hasCount && !hasDistinct:
		req.Kind = collections.ColumnPhysicalQueryGroupSumInt64
		req.ValueColumn = valueCol.name
	case hasCount && hasDistinct && !hasMin && !hasMax && !hasSum:
		if distinctCol.name == groupCol.name {
			return nil, schema, false
		}
		req.Kind = collections.ColumnPhysicalQueryGroupCountAndDistinct
		req.DistinctColumn = distinctCol.name
	case hasDistinct && !hasCount && !hasMin && !hasMax && !hasSum:
		if distinctCol.name == groupCol.name {
			return nil, schema, false
		}
		req.Kind = collections.ColumnPhysicalQueryGroupCountDistinct
		req.DistinctColumn = distinctCol.name
	case hasCount && !hasDistinct && !hasMin && !hasMax && !hasSum:
		req.Kind = collections.ColumnPhysicalQueryGroupCount
	default:
		return nil, schema, false
	}

	// Resolve ORDER BY items against output columns.
	orderBy := make([]qrdOrderSpec, 0, len(sel.OrderBy))
	for _, ob := range sel.OrderBy {
		if ob.HasNullsOrder {
			return nil, schema, false
		}
		idx := qrdResolveOrderByCol(ob.Expr, sel.Select, outCols, normPath)
		if idx < 0 {
			return nil, schema, false
		}
		orderBy = append(orderBy, qrdOrderSpec{colIdx: idx, desc: ob.Desc})
	}

	// Push TopK directly into QueryReadyOperator (#6885 dynamic Top-K + zone-map pruning)
	// when ordering by the single int64 aggregate (MIN, MAX, SUM, Span) with LIMIT K.
	alreadyOrdered := false
	if limit > 0 && len(orderBy) == 1 && orderBy[0].colIdx >= 0 && orderBy[0].colIdx < len(outKinds) && outKinds[orderBy[0].colIdx] == qrdColInt64 {
		switch req.Kind {
		case collections.ColumnPhysicalQueryGroupMinInt64,
			collections.ColumnPhysicalQueryGroupMaxInt64,
			collections.ColumnPhysicalQueryGroupSumInt64,
			collections.ColumnPhysicalQueryGroupInt64Span:
			req.TopK = limit
			if orderBy[0].desc {
				req.TopKOrder = collections.ColumnPhysicalQueryTopKInt64Desc
			} else {
				req.TopKOrder = collections.ColumnPhysicalQueryTopKInt64Asc
			}
			// When the ordered column divisor == 1, kernel TopK order is exact.
			if outSpanDivs[orderBy[0].colIdx] == 1 {
				alreadyOrdered = true
			}
		}
	}
	_ = aggColIdx

	matchedAggMeta := ""
	if !schema.hasMutations {
		matchedAggMeta = schema.matchAggregateMetadata(req)
	}

	return &queryReadySQLPlan{
		req:            req,
		matchedAggMeta: matchedAggMeta,
		aggMetaMode:    aggMode,
		outCols:        outCols,
		outKinds:       outKinds,
		outSpanDivs:    outSpanDivs,
		orderBy:        orderBy,
		limit:          limit,
		pushedPreds:    pushed,
		alreadyOrdered: alreadyOrdered,
	}, schema, true
}

// --- AST expression helpers for QueryReady SQL matching ---

func qrdEvalConstInt64(e Expr, params []ParamValue) (int64, bool) {
	switch x := e.(type) {
	case *LiteralExpr:
		if x.Val.Kind == query.KindInt64 {
			return x.Val.I64, true
		}
		if x.Val.Kind == query.KindUint64 && x.Val.U64 <= math.MaxInt64 {
			return int64(x.Val.U64), true
		}
	case *ParamExpr:
		if x.Index >= 0 && x.Index < len(params) && !params[x.Index].IsVec && params[x.Index].Val.Kind == query.KindInt64 {
			return params[x.Index].Val.I64, true
		}
	}
	return 0, false
}

func qrdEvalConstString(e Expr, params []ParamValue) (string, bool) {
	switch x := e.(type) {
	case *LiteralExpr:
		if x.Val.Kind == query.KindString {
			return x.Val.AsString(), true
		}
	case *ParamExpr:
		if x.Index >= 0 && x.Index < len(params) && !params[x.Index].IsVec && params[x.Index].Val.Kind == query.KindString {
			return params[x.Index].Val.AsString(), true
		}
	}
	return "", false
}

func qrdExprIsInt64(e Expr, want int64) bool {
	lit, ok := e.(*LiteralExpr)
	return ok && lit.Val.Kind == query.KindInt64 && lit.Val.I64 == want
}

func qrdUnwrapStringField(e Expr, normPath func(Expr) (string, bool)) (path string, coalescedEmpty bool, ok bool) {
	if e == nil {
		return "", false, false
	}
	switch x := e.(type) {
	case *IdentExpr:
		p, ok := normPath(x)
		return p, false, ok
	case *CastExpr:
		switch strings.ToUpper(x.TargetType) {
		case "TEXT", "STRING", "VARCHAR", "CHARACTER VARYING":
			return qrdUnwrapStringField(x.Expr, normPath)
		}
	case *FuncExpr:
		if x.Name == "COALESCE" && len(x.Args) == 2 {
			if s, ok := qrdEvalConstString(x.Args[1], nil); ok && s == "" {
				p, _, ok2 := qrdUnwrapStringField(x.Args[0], normPath)
				return p, true, ok2
			}
		}
	}
	return "", false, false
}

func qrdUnwrapInt64Field(e Expr, normPath func(Expr) (string, bool)) (string, bool) {
	if e == nil {
		return "", false
	}
	switch x := e.(type) {
	case *IdentExpr:
		return normPath(x)
	case *FuncExpr:
		if (x.Name == "FROMUNIXTIMESTAMP64MICRO" || x.Name == "FROM_UNIX_TIMESTAMP64_MICRO") && len(x.Args) == 1 {
			return normPath(x.Args[0])
		}
	}
	return "", false
}

func qrdMatchWholeDiv(e Expr, divisor int64, normPath func(Expr) (string, bool)) (string, bool) {
	fn, ok := e.(*FuncExpr)
	if !ok {
		return "", false
	}
	switch fn.Name {
	case "FLOOR":
		if len(fn.Args) == 1 {
			if bin, ok := fn.Args[0].(*BinaryExpr); ok && bin.Op == query.OpDiv && qrdExprIsInt64(bin.Right, divisor) {
				return normPath(bin.Left)
			}
		}
	case "DIV", "INTDIV":
		if len(fn.Args) == 2 && qrdExprIsInt64(fn.Args[1], divisor) {
			return normPath(fn.Args[0])
		}
	}
	return "", false
}

func qrdMatchMod(e Expr, modulus int64) (Expr, bool) {
	if bin, ok := e.(*BinaryExpr); ok && bin.Op == query.OpMod && qrdExprIsInt64(bin.Right, modulus) {
		return bin.Left, true
	}
	if fn, ok := e.(*FuncExpr); ok && fn.Name == "MOD" && len(fn.Args) == 2 && qrdExprIsInt64(fn.Args[1], modulus) {
		return fn.Args[0], true
	}
	return nil, false
}

func qrdMatchHourExpr(e Expr, normPath func(Expr) (string, bool)) (string, bool) {
	if e == nil {
		return "", false
	}
	if fn, ok := e.(*FuncExpr); ok {
		switch fn.Name {
		case "TOHOUR", "TO_HOUR":
			if len(fn.Args) == 1 {
				if inner, ok := fn.Args[0].(*FuncExpr); ok &&
					(inner.Name == "FROMUNIXTIMESTAMP64MICRO" || inner.Name == "FROM_UNIX_TIMESTAMP64_MICRO") &&
					len(inner.Args) == 1 {
					return normPath(inner.Args[0])
				}
			}
		case "EXTRACT":
			if len(fn.Args) == 2 {
				if unit, ok := qrdEvalConstString(fn.Args[0], nil); ok && strings.EqualFold(strings.TrimSpace(unit), "hour") {
					if inner, ok := fn.Args[1].(*FuncExpr); ok &&
						(inner.Name == "FROMUNIXTIMESTAMP64MICRO" || inner.Name == "FROM_UNIX_TIMESTAMP64_MICRO") &&
						len(inner.Args) == 1 {
						return normPath(inner.Args[0])
					}
				}
			}
		}
	}
	if lhs, ok := qrdMatchMod(e, 24); ok {
		if bin, ok := lhs.(*BinaryExpr); ok && bin.Op == query.OpAdd && qrdExprIsInt64(bin.Right, 24) {
			if inner, ok2 := qrdMatchMod(bin.Left, 24); ok2 {
				return qrdMatchWholeDiv(inner, 3_600_000_000, normPath)
			}
		}
		return qrdMatchWholeDiv(lhs, 3_600_000_000, normPath)
	}
	return "", false
}

func qrdMatchSecondOfDayExpr(e Expr, normPath func(Expr) (string, bool)) (string, bool) {
	lhs, ok := qrdMatchMod(e, 86400)
	if !ok || lhs == nil {
		return "", false
	}
	if bin, ok := lhs.(*BinaryExpr); ok && bin.Op == query.OpAdd && qrdExprIsInt64(bin.Right, 86400) {
		return qrdMatchSecondOfDayExpr(bin.Left, normPath)
	}
	if p, ok := qrdMatchWholeDiv(lhs, 1_000_000, normPath); ok {
		return p, true
	}
	if fn, ok := lhs.(*FuncExpr); ok && (fn.Name == "TOUNIXTIMESTAMP" || fn.Name == "TO_UNIX_TIMESTAMP") && len(fn.Args) == 1 {
		if inner, ok := fn.Args[0].(*FuncExpr); ok &&
			(inner.Name == "FROMUNIXTIMESTAMP64MICRO" || inner.Name == "FROM_UNIX_TIMESTAMP64_MICRO") &&
			len(inner.Args) == 1 {
			return normPath(inner.Args[0])
		}
	}
	return "", false
}

func qrdMatchSecondOfDaySquare(e Expr, normPath func(Expr) (string, bool)) (string, bool) {
	switch x := e.(type) {
	case *BinaryExpr:
		if x.Op == query.OpMul {
			p1, ok1 := qrdMatchSecondOfDayExpr(x.Left, normPath)
			p2, ok2 := qrdMatchSecondOfDayExpr(x.Right, normPath)
			if ok1 && ok2 && p1 == p2 {
				return p1, true
			}
		}
	case *FuncExpr:
		if (x.Name == "POWER" || x.Name == "POW") && len(x.Args) == 2 {
			if qrdExprIsInt64(x.Args[1], 2) {
				return qrdMatchSecondOfDayExpr(x.Args[0], normPath)
			}
			if lit, ok := x.Args[1].(*LiteralExpr); ok && lit.Val.Kind == query.KindFloat64 && lit.Val.F64 == 2.0 {
				return qrdMatchSecondOfDayExpr(x.Args[0], normPath)
			}
		}
	}
	return "", false
}

func qrdMatchSpanExpr(e Expr, normPath func(Expr) (string, bool)) (path string, divisor int64, ok bool) {
	// Form 1: MAX(col) - MIN(col)
	if bin, isBin := e.(*BinaryExpr); isBin && bin.Op == query.OpSub {
		maxFn, okMax := bin.Left.(*FuncExpr)
		minFn, okMin := bin.Right.(*FuncExpr)
		if okMax && okMin && maxFn.Name == "MAX" && minFn.Name == "MIN" &&
			!maxFn.Distinct && !minFn.Distinct && len(maxFn.Args) == 1 && len(minFn.Args) == 1 {
			pMax, ok1 := qrdUnwrapInt64Field(maxFn.Args[0], normPath)
			pMin, ok2 := qrdUnwrapInt64Field(minFn.Args[0], normPath)
			if ok1 && ok2 && pMax == pMin {
				return pMax, 1, true
			}
		}
	}
	// Form 2: date_diff(unit, MIN(fromUnixTimestamp64Micro(col)), MAX(fromUnixTimestamp64Micro(col)))
	if fn, isFn := e.(*FuncExpr); isFn && (fn.Name == "DATE_DIFF" || fn.Name == "DATEDIFF") && len(fn.Args) == 3 {
		unit, okU := qrdEvalConstString(fn.Args[0], nil)
		minFn, okMin := fn.Args[1].(*FuncExpr)
		maxFn, okMax := fn.Args[2].(*FuncExpr)
		if okU && okMin && okMax && minFn.Name == "MIN" && maxFn.Name == "MAX" &&
			!minFn.Distinct && !maxFn.Distinct && len(minFn.Args) == 1 && len(maxFn.Args) == 1 {
			pMin, ok1 := qrdUnwrapInt64Field(minFn.Args[0], normPath)
			pMax, ok2 := qrdUnwrapInt64Field(maxFn.Args[0], normPath)
			if ok1 && ok2 && pMin == pMax {
				div, okD := qrdDateDiffDivisor(unit)
				if okD {
					return pMax, div, true
				}
			}
		}
	}
	return "", 0, false
}

func qrdDateDiffDivisor(unit string) (int64, bool) {
	switch strings.ToLower(strings.TrimSpace(unit)) {
	case "microsecond", "microseconds", "us":
		return 1, true
	case "millisecond", "milliseconds", "ms":
		return 1_000, true
	case "second", "seconds", "s":
		return 1_000_000, true
	case "minute", "minutes":
		return 60_000_000, true
	case "hour", "hours":
		return 3_600_000_000, true
	case "day", "days":
		return 86_400_000_000, true
	default:
		return 0, false
	}
}

func qrdResolveOrderByCol(e Expr, items []SelectItem, outCols []string, normPath func(Expr) (string, bool)) int {
	if id, ok := e.(*IdentExpr); ok && len(id.Parts) == 1 {
		name := id.Parts[0]
		for i, col := range outCols {
			if col == name {
				return i
			}
		}
	}
	// Positional 1-based ORDER BY integer literal.
	if lit, ok := e.(*LiteralExpr); ok && lit.Val.Kind == query.KindInt64 {
		pos := int(lit.Val.I64)
		if pos >= 1 && pos <= len(outCols) {
			return pos - 1
		}
	}
	// Direct field path match.
	if p, ok := normPath(e); ok {
		for i, item := range items {
			if ip, _, ok2 := qrdUnwrapStringField(item.Expr, normPath); ok2 && ip == p {
				return i
			}
		}
	}
	// Match COUNT(*) / MIN / MAX / SUM / Span directly, requiring structurally equal arguments.
	for i, item := range items {
		if qrdExprsEqual(e, item.Expr, normPath) {
			return i
		}
	}
	return -1
}

func qrdExprsEqual(a, b Expr, normPath func(Expr) (string, bool)) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	switch xa := a.(type) {
	case *IdentExpr:
		xb, ok := b.(*IdentExpr)
		if !ok {
			return false
		}
		pa, ok1 := normPath(xa)
		pb, ok2 := normPath(xb)
		return ok1 && ok2 && pa == pb
	case *LiteralExpr:
		xb, ok := b.(*LiteralExpr)
		if !ok || xa.Val.Kind != xb.Val.Kind {
			return false
		}
		switch xa.Val.Kind {
		case query.KindNull, query.KindMissing:
			return true
		case query.KindBool:
			return xa.Val.Bool == xb.Val.Bool
		case query.KindInt64:
			return xa.Val.I64 == xb.Val.I64
		case query.KindUint64:
			return xa.Val.U64 == xb.Val.U64
		case query.KindFloat64:
			return xa.Val.F64 == xb.Val.F64
		case query.KindString:
			return xa.Val.AsString() == xb.Val.AsString()
		default:
			return false
		}
	case *ParamExpr:
		xb, ok := b.(*ParamExpr)
		return ok && xa.Index == xb.Index
	case *UnaryExpr:
		xb, ok := b.(*UnaryExpr)
		return ok && xa.Op == xb.Op && qrdExprsEqual(xa.Child, xb.Child, normPath)
	case *BinaryExpr:
		xb, ok := b.(*BinaryExpr)
		return ok && xa.Op == xb.Op && qrdExprsEqual(xa.Left, xb.Left, normPath) && qrdExprsEqual(xa.Right, xb.Right, normPath)
	case *CastExpr:
		xb, ok := b.(*CastExpr)
		return ok && strings.EqualFold(xa.TargetType, xb.TargetType) && qrdExprsEqual(xa.Expr, xb.Expr, normPath)
	case *FuncExpr:
		xb, ok := b.(*FuncExpr)
		if !ok || xa.Name != xb.Name || xa.Star != xb.Star || xa.Distinct != xb.Distinct || len(xa.Args) != len(xb.Args) {
			return false
		}
		for i := range xa.Args {
			if !qrdExprsEqual(xa.Args[i], xb.Args[i], normPath) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

// --- Execution & Result Materialization ---

type qrdExecResult struct {
	res       collections.ColumnPhysicalQueryResult
	path      ColumnarExecutionPath
	partsTot  int
	partsPrun int
	wallDur   time.Duration
}

func executeQueryReadySQLPlan(
	ctx context.Context,
	col *collections.Collection,
	colHandle *cachedCollectionHandle,
	plan *queryReadySQLPlan,
	schema qrdCollectionSchema,
	maxMemBytes int64,
) (qrdExecResult, bool, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return qrdExecResult{}, true, err
		}
	}
	start := time.Now()
	req := plan.req

	// 1. AutoAggregateMetadata shortcut when enabled and matching metadata exists.
	if plan.aggMetaMode == aggMetaAuto && plan.matchedAggMeta != "" && !schema.hasMutations {
		metaReq := req
		metaReq.AggregateMetadataName = plan.matchedAggMeta
		res, err := col.RunColumnPhysicalQuery(metaReq)
		if err == nil {
			partsTot := schema.totalParts
			if partsTot <= 0 && res.Diagnostics.AssetRefs > 0 {
				partsTot = res.Diagnostics.AssetRefs
			}
			return qrdExecResult{
				res:       res,
				path:      ColumnarPathAutoAggregateMeta,
				partsTot:  partsTot,
				partsPrun: partsTot,
				wallDur:   time.Since(start),
			}, true, nil
		}
		if ctx.Err() != nil {
			return qrdExecResult{}, true, ctx.Err()
		}
		// Fall through to pure QueryReady scan if metadata shortcut failed,
		// unless doing so would trigger an unwanted cold QRBG build.
	}
	if qrdShouldSkipColdQRBGWithoutAggMeta(schema, col, colHandle) {
		return qrdExecResult{}, false, nil
	}

	// 2. Parallel QueryReadyColumnPreparedGeneration cached on Connector handle.
	if colHandle != nil && !schema.hasMutations {
		prep, release, prepErr := colHandle.acquireQueryReadyPrepared(ctx, maxMemBytes)
		if prepErr == nil {
			res, runErr := col.RunQueryReadyColumnPhysicalQuery(prep.Files(), req)
			release()
			if runErr == nil {
				wall := time.Since(start)
				path, partsTot, partsPrun := classifyQueryReadyResult(plan, res, prep.Stats().PartsProduced)
				return qrdExecResult{
					res:       res,
					path:      path,
					partsTot:  partsTot,
					partsPrun: partsPrun,
					wallDur:   wall,
				}, true, nil
			}
			if ctx.Err() != nil {
				return qrdExecResult{}, true, ctx.Err()
			}
			if errors.Is(runErr, collections.ErrColumnInt64SumOverflow) {
				// Let generic path handle overflow (e.g. float64/exact-int fallback).
				return qrdExecResult{}, false, nil
			}
		} else if ctx.Err() != nil {
			return qrdExecResult{}, true, ctx.Err()
		}
	}

	// 3. Fallback: collection-managed RunColumnAnalyticalQuery (handles mutations / deltas / sidecars).
	req.AggregateMetadataName = ""
	res, err := col.RunColumnAnalyticalQuery(ctx, req)
	if err != nil {
		if ctx.Err() != nil {
			return qrdExecResult{}, true, ctx.Err()
		}
		if errors.Is(err, collections.ErrColumnQueryPlanUnsupported) || errors.Is(err, collections.ErrColumnInt64SumOverflow) {
			return qrdExecResult{}, false, nil
		}
		return qrdExecResult{}, true, err
	}
	wall := time.Since(start)
	path, partsTot, partsPrun := classifyQueryReadyResult(plan, res, schema.totalParts)
	return qrdExecResult{
		res:       res,
		path:      path,
		partsTot:  partsTot,
		partsPrun: partsPrun,
		wallDur:   wall,
	}, true, nil
}

func classifyQueryReadyResult(
	plan *queryReadySQLPlan,
	res collections.ColumnPhysicalQueryResult,
	fallbackParts int,
) (ColumnarExecutionPath, int, int) {
	diag := res.Diagnostics
	partsTot := diag.QueryReadyPreparedParts
	if partsTot <= 0 {
		partsTot = diag.QueryReadyBaseParts + diag.QueryReadyDeltaParts
	}
	if partsTot <= 0 {
		partsTot = fallbackParts
	}
	if partsTot <= 0 && diag.AssetRefs > 0 {
		partsTot = diag.AssetRefs
	}

	partsPrun := 0
	if diag.SkippedGranules > 0 && diag.ScheduledGranules > 0 && partsTot > 0 {
		partsPrun = (diag.SkippedGranules * partsTot) / (diag.ScheduledGranules + diag.SkippedGranules)
	} else if diag.QueryReadyRowsCandidate > 0 && diag.RowsScanned < diag.QueryReadyRowsCandidate && partsTot > 0 {
		if diag.RowsScanned == 0 {
			partsPrun = partsTot
		} else {
			unscanned := diag.QueryReadyRowsCandidate - diag.RowsScanned
			partsPrun = (unscanned*partsTot + diag.QueryReadyRowsCandidate - 1) / diag.QueryReadyRowsCandidate
			if partsPrun >= partsTot {
				partsPrun = partsTot - 1
			}
		}
	}

	if diag.QueryReadyEncodedExecutions > 0 || diag.StorageSource == collections.ColumnPhysicalQueryStorageSourceQueryReadyBaseDelta {
		if plan.req.TopK > 0 && (plan.req.Kind == collections.ColumnPhysicalQueryGroupMinInt64 || plan.req.Kind == collections.ColumnPhysicalQueryGroupMaxInt64) {
			return ColumnarPathTopKZoneMapPrune, partsTot, partsPrun
		}
		return ColumnarPathQueryReadyGeneration, partsTot, partsPrun
	}
	return ColumnarPathColumnSidecar, partsTot, partsPrun
}

func emitQueryReadyResult(
	ctx context.Context,
	plan *queryReadySQLPlan,
	res collections.ColumnPhysicalQueryResult,
	maxMemBytes int64,
	emit func([]query.Value) error,
) (int, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
	}
	if maxMemBytes <= 0 {
		maxMemBytes = query.DefaultMaxMemoryBytes
	}
	if plan.isScalarSumExpr {
		if streamCellBytes > maxMemBytes {
			return 0, query.ErrMemoryLimitExceeded
		}
		var row [1]query.Value
		if len(res.Groups) == 0 {
			row[0] = query.NullValue()
		} else {
			row[0] = query.Int64Value(res.Groups[0].Int64)
		}
		if err := emit(row[:]); err != nil {
			return 0, err
		}
		return 1, nil
	}

	groups := res.Groups
	if len(groups) == 0 {
		return 0, nil
	}

	// Copy slice before sorting if needed so we never mutate runner-owned backing arrays.
	ordered := groups
	if len(plan.orderBy) > 0 && !plan.alreadyOrdered {
		ordered = make([]collections.ColumnPhysicalQueryGroup, len(groups))
		copy(ordered, groups)
		sort.SliceStable(ordered, func(i, j int) bool {
			return compareQRDGroups(plan, &ordered[i], &ordered[j]) < 0
		})
	}
	if plan.limit > 0 && len(ordered) > plan.limit {
		ordered = ordered[:plan.limit]
	}

	// Enforce memory budget across materialized output rows (matching streamedRows).
	var usedBytes int64
	rowBaseBytes := int64(len(plan.outKinds)) * streamCellBytes
	keyColCount := 0
	for _, kind := range plan.outKinds {
		if kind == qrdColGroupKey {
			keyColCount++
		}
	}
	for i := range ordered {
		usedBytes += rowBaseBytes
		if keyColCount > 0 {
			usedBytes += int64(keyColCount) * int64(len(ordered[i].Key))
		}
		if usedBytes > maxMemBytes {
			return 0, query.ErrMemoryLimitExceeded
		}
	}

	rowBuf := make([]query.Value, len(plan.outKinds))
	for i := range ordered {
		if i&255 == 0 && ctx != nil {
			if err := ctx.Err(); err != nil {
				return i, err
			}
		}
		g := &ordered[i]
		for ci, kind := range plan.outKinds {
			switch kind {
			case qrdColGroupKey:
				rowBuf[ci] = query.StringValue(g.Key)
			case qrdColHour:
				rowBuf[ci] = query.Int64Value(int64(g.Hour))
			case qrdColCount:
				rowBuf[ci] = query.Int64Value(int64(g.Count))
			case qrdColDistinctCount:
				if plan.req.Kind == collections.ColumnPhysicalQueryGroupCountDistinct {
					rowBuf[ci] = query.Int64Value(int64(g.Count))
				} else {
					rowBuf[ci] = query.Int64Value(int64(g.DistinctCount))
				}
			case qrdColInt64:
				v := g.Int64
				if ci < len(plan.outSpanDivs) && plan.outSpanDivs[ci] > 1 {
					v /= plan.outSpanDivs[ci]
				}
				rowBuf[ci] = query.Int64Value(v)
			}
		}
		if err := emit(rowBuf); err != nil {
			return i, err
		}
	}
	return len(ordered), nil
}

func compareQRDGroups(plan *queryReadySQLPlan, a, b *collections.ColumnPhysicalQueryGroup) int {
	for _, ob := range plan.orderBy {
		var cmp int
		switch plan.outKinds[ob.colIdx] {
		case qrdColGroupKey:
			cmp = strings.Compare(a.Key, b.Key)
		case qrdColHour:
			cmp = cmpInt64(int64(a.Hour), int64(b.Hour))
		case qrdColCount:
			cmp = cmpInt64(int64(a.Count), int64(b.Count))
		case qrdColDistinctCount:
			if plan.req.Kind == collections.ColumnPhysicalQueryGroupCountDistinct {
				cmp = cmpInt64(int64(a.Count), int64(b.Count))
			} else {
				cmp = cmpInt64(int64(a.DistinctCount), int64(b.DistinctCount))
			}
		case qrdColInt64:
			va, vb := a.Int64, b.Int64
			if ob.colIdx < len(plan.outSpanDivs) && plan.outSpanDivs[ob.colIdx] > 1 {
				div := plan.outSpanDivs[ob.colIdx]
				va /= div
				vb /= div
			}
			cmp = cmpInt64(va, vb)
		}
		if cmp != 0 {
			if ob.desc {
				return -cmp
			}
			return cmp
		}
	}
	return 0
}

func cmpInt64(a, b int64) int {
	if a < b {
		return -1
	}
	if a > b {
		return 1
	}
	return 0
}

// qrdAllowsMaxScanDocs reports whether a matched QueryReadyColumnGeneration
// plan can safely run without violating qopts.MaxScanDocs, using only O(1)
// cached stats or O(parts) manifest metadata (never an unbounded primary-key
// scan). Callers like JSONBench raise MaxScanDocs (e.g. WithMaxScanDocs(1<<40))
// for large tables; when the manifest row upper bound fits within MaxScanDocs,
// QueryReady execution cannot exceed the cap. When rows > maxScanDocs (or row
// count is unavailable without scanning), we fall back to the generic executor
// so ErrScanLimitExceeded semantics are preserved.
func qrdAllowsMaxScanDocs(
	ctx context.Context,
	col *collections.Collection,
	colHandle *cachedCollectionHandle,
	schema qrdCollectionSchema,
	maxScanDocs int64,
) bool {
	if maxScanDocs <= 0 {
		return true
	}
	if col == nil {
		return false
	}
	if st, ok := colHandle.cachedQueryReadyStats(); ok && st.Rows > 0 {
		return st.Rows <= maxScanDocs
	}
	if !schema.hasColumnShredded {
		return false
	}
	n, err := col.ColumnManifestRowUpperBound(ctx)
	if err != nil {
		return false
	}
	return n <= maxScanDocs
}

// tryExecQueryReadySQL attempts to execute a non-EXPLAIN SELECT directly on the
// parallel QueryReadyColumnGeneration (or AutoAggregateMetadata) fast path.
func tryExecQueryReadySQL(
	ctx context.Context,
	conn *sqlConn,
	col *collections.Collection,
	colHandle *cachedCollectionHandle,
	sel *SelectStmt,
	params []ParamValue,
	qopts query.QueryOptions,
) (driver.Rows, bool, error) {
	if sel == nil || sel.Explain || sel.Join != nil || qopts.MaxResultBytes > 0 {
		return nil, false, nil
	}
	aggMode := conn.effectiveAggMetaMode(ctx)
	plan, schema, ok := matchQueryReadySQLPlan(col, sel, params, aggMode)
	if !ok {
		return nil, false, nil
	}
	if !qrdAllowsMaxScanDocs(ctx, col, colHandle, schema, qopts.MaxScanDocs) {
		return nil, false, nil
	}
	if qrdShouldSkipColdWideQRBG(plan, schema, col, colHandle) {
		return nil, false, nil
	}
	maxMem := effectiveMaxMemBytesFromCtx(ctx, qopts.MaxMemoryBytes)
	execRes, handled, err := executeQueryReadySQLPlan(ctx, col, colHandle, plan, schema, maxMem)
	if err != nil {
		return nil, true, err
	}
	if !handled {
		return nil, false, nil
	}
	if qopts.MaxScanDocs > 0 && int64(execRes.res.Diagnostics.RowsScanned) > qopts.MaxScanDocs {
		return nil, false, nil
	}
	sr := conn.acquireStreamedRows(plan.outCols, maxMem)
	if _, err := emitQueryReadyResult(ctx, plan, execRes.res, maxMem, sr.appendFn); err != nil {
		_ = sr.Close()
		return nil, true, err
	}
	sr.finalize()
	return sr, true, nil
}

// tryStreamQueryReadySQL executes a matched analytical SELECT directly into emit
// for Connector.StreamSelectParams (pgwire / direct streaming callers).
func tryStreamQueryReadySQL(
	ctx context.Context,
	col *collections.Collection,
	colHandle *cachedCollectionHandle,
	sel *SelectStmt,
	params []ParamValue,
	qopts query.QueryOptions,
	validateCols func(cols []string, schema *collections.RowSchema) bool,
	emit func(row []query.Value) error,
) ([]string, bool, error) {
	if sel == nil || sel.Explain || sel.Join != nil || qopts.MaxResultBytes > 0 {
		return nil, false, nil
	}
	aggMode := effectiveAggMetaModeFromCtx(ctx)
	plan, schema, ok := matchQueryReadySQLPlan(col, sel, params, aggMode)
	if !ok {
		return nil, false, nil
	}
	if !qrdAllowsMaxScanDocs(ctx, col, colHandle, schema, qopts.MaxScanDocs) {
		return nil, false, nil
	}
	if qrdShouldSkipColdWideQRBG(plan, schema, col, colHandle) {
		return nil, false, nil
	}
	if validateCols != nil {
		var rs *collections.RowSchema
		if mp := col.CachedMeta(); mp != nil {
			rs = cloneRowSchema(mp.Options.RowSchema)
		}
		if !validateCols(append([]string(nil), plan.outCols...), rs) {
			return nil, false, nil
		}
	}
	maxMem := effectiveMaxMemBytesFromCtx(ctx, qopts.MaxMemoryBytes)
	execRes, handled, err := executeQueryReadySQLPlan(ctx, col, colHandle, plan, schema, maxMem)
	if err != nil {
		return plan.outCols, true, err
	}
	if !handled {
		return nil, false, nil
	}
	if qopts.MaxScanDocs > 0 && int64(execRes.res.Diagnostics.RowsScanned) > qopts.MaxScanDocs {
		return nil, false, nil
	}
	if _, err := emitQueryReadyResult(ctx, plan, execRes.res, maxMem, emit); err != nil {
		return plan.outCols, true, err
	}
	return plan.outCols, true, nil
}

const (
	// qrdColdWideColumnThreshold skips synchronous on-the-fly QRBG builds on
	// wide tables (>=12 declared columns, e.g. ClickBench hits) regardless of
	// row count.
	qrdColdWideColumnThreshold = 12
	// qrdColdNarrowMaxRows caps synchronous on-the-fly QRBG builds on cold
	// narrow (<12-col) typed_column_part / column_shredded tables (e.g. 5-col
	// JSONBench bluesky). Tables above this row count stream directly through
	// parallel typed_column_part scans when no prepared QRBG exists, avoiding
	// full-DB QRBG construction inside timed cold queries while preserving
	// existing tiny-fixture unit tests (<=288 rows) and explicitly prepared
	// collections.
	qrdColdNarrowMaxRows = 1024
)

// qrdShouldSkipColdWideQRBG reports whether a cold analytical SQL query should
// skip synchronous on-the-fly QRBG construction and delegate to parallel
// typed_column_part scans. Despite its legacy name (referenced by
// sql/explain_columnar.go), it skips cold QRBG builds on both wide (>=12-col)
// tables and non-trivial narrow (<12-col) typed_column_part tables whenever no
// prepared QueryReady generation exists and no aggregate metadata shortcut
// applies.
func qrdShouldSkipColdWideQRBG(
	plan *queryReadySQLPlan,
	schema qrdCollectionSchema,
	col *collections.Collection,
	colHandle *cachedCollectionHandle,
) bool {
	if plan != nil && plan.aggMetaMode == aggMetaAuto && plan.matchedAggMeta != "" && !schema.hasMutations {
		return false
	}
	return qrdShouldSkipColdQRBGWithoutAggMeta(schema, col, colHandle)
}

func qrdShouldSkipColdQRBGWithoutAggMeta(
	schema qrdCollectionSchema,
	col *collections.Collection,
	colHandle *cachedCollectionHandle,
) bool {
	if col.HasPreparedQueryReadyColumnGeneration() {
		return false
	}
	if colHandle != nil && colHandle.hasPreparedQRBG() {
		return false
	}
	if schema.columnCount >= qrdColdWideColumnThreshold {
		return true
	}
	if !schema.hasColumnShredded || col == nil {
		return false
	}
	rows, err := col.ColumnManifestRowUpperBound(context.Background())
	if err != nil {
		return false
	}
	return rows > qrdColdNarrowMaxRows
}

func (h *cachedCollectionHandle) hasPreparedQRBG() bool {
	if h == nil {
		return false
	}
	h.qrMu.Lock()
	ok := h.qrEntry != nil && !h.qrRetiring && h.col != nil && h.qrEntry.key.cipherStamp == h.col.ColumnAssetCipherPolicyStamp()
	h.qrMu.Unlock()
	return ok
}
