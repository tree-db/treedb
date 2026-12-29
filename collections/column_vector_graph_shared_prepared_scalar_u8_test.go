package collections

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/crypto"
	"treedb.dev/internal/quantizedasset"
)

func TestColumnGraphLegacyScalarU8ZeroRowValidationCache(t *testing.T) {
	q := QuantizedVectorIndexDefinition{Name: "q", Codec: QuantizedVectorCodecScalarU8, Version: 1}
	newCache := func() *columnVectorGraphLegacyScalarU8ZeroRowValidationCache {
		cache := &columnVectorGraphLegacyScalarU8ZeroRowValidationCache{
			descriptors: []columnVectorGraphSharedPreparedLegacyScalarU8AssetDescriptor{{definition: q}},
			entries:     make([]columnVectorGraphLegacyScalarU8ZeroRowValidationEntry, 1),
		}
		cache.cond = sync.NewCond(&cache.mu)
		return cache
	}

	t.Run("first_success_is_single_flight_and_cached", func(t *testing.T) {
		cache := newCache()
		started := make(chan struct{})
		release := make(chan struct{})
		results := make(chan error, 2)
		var loads atomic.Int32
		validate := func(columnVectorGraphSharedPreparedLegacyScalarU8AssetDescriptor) error {
			if loads.Add(1) == 1 {
				close(started)
				<-release
			}
			return nil
		}
		go func() { results <- cache.validate(q.Name, q, validate) }()
		<-started
		go func() { results <- cache.validate(q.Name, q, validate) }()
		close(release)
		for range 2 {
			if err := <-results; err != nil {
				t.Fatal(err)
			}
		}
		if got := loads.Load(); got != 1 {
			t.Fatalf("zero-row successful validations=%d want one", got)
		}
	})

	t.Run("failure_retries_but_success_stays_cached", func(t *testing.T) {
		cache := newCache()
		want := errors.New("temporary asset read failure")
		var loads atomic.Int32
		if err := cache.validate(q.Name, q, func(columnVectorGraphSharedPreparedLegacyScalarU8AssetDescriptor) error {
			loads.Add(1)
			return want
		}); !errors.Is(err, want) {
			t.Fatalf("first validation err=%v want %v", err, want)
		}
		if err := cache.validate(q.Name, q, func(columnVectorGraphSharedPreparedLegacyScalarU8AssetDescriptor) error {
			loads.Add(1)
			return nil
		}); err != nil {
			t.Fatalf("retry validation: %v", err)
		}
		if err := cache.validate(q.Name, q, func(columnVectorGraphSharedPreparedLegacyScalarU8AssetDescriptor) error {
			t.Fatal("successful zero-row validation was not cached")
			return nil
		}); err != nil {
			t.Fatalf("cached validation: %v", err)
		}
		if got := loads.Load(); got != 2 {
			t.Fatalf("zero-row validation attempts=%d want two", got)
		}
	})
}

func TestColumnGraphSharedPreparedLegacyScalarU8AssetAttachment(t *testing.T) {
	requireTypedGraphPreparedHolderTest(t)
	rows := []columnGraphRebuildInputRowV2A{
		{id: "doc-0", vector: []float32{0, 1, 0}},
		{id: "doc-1", vector: []float32{-1, 0, 0}},
		{id: "doc-2", vector: []float32{1, 0, 0}},
	}
	_, db, collection, def := openColumnGraphLegacyQuantizedGuardrailTestCollection1926(t, rows)
	defer func() { _ = db.Close() }()
	if _, err := collection.RebuildVectorIndex(def.Name); err != nil {
		t.Fatalf("RebuildVectorIndex: %v", err)
	}
	qName := def.QuantizedIndexes[0].Name
	callerNameBacking := strings.Repeat("x", 8192) + qName
	selectedName := callerNameBacking[len(callerNameBacking)-len(qName):]
	open := func() *columnVectorGraphPhysicalRowReader {
		t.Helper()
		reader, err := collection.openColumnVectorGraphPhysicalRowReader(def.Name, columnVectorGraphPhysicalRowReaderOptions{SkipQuantizedAssets: true})
		if err != nil {
			t.Fatalf("open reader: %v", err)
		}
		return reader
	}
	first := open()
	second := open()
	if first.sharedPreparedSearch == nil || first.sharedPreparedSearch.holder == nil || second.sharedPreparedSearch == nil || second.sharedPreparedSearch.holder != first.sharedPreparedSearch.holder {
		_ = first.Close()
		_ = second.Close()
		t.Fatal("readers did not retain one shared prepared holder")
	}
	if len(first.quantizedAssetStatus) != 0 || len(second.quantizedAssetStatus) != 0 {
		_ = first.Close()
		_ = second.Close()
		t.Fatal("SkipQuantizedAssets unexpectedly loaded a code plane")
	}
	if err := collection.requestAndAttachColumnVectorGraphSharedPreparedLegacyScalarU8Asset(first, selectedName); err != nil {
		_ = first.Close()
		_ = second.Close()
		t.Fatalf("first shared scalar_u8 attach: %v", err)
	}
	firstStatus, ok := first.quantizedAssetStatus[qName]
	if !ok || firstStatus.resource == nil || firstStatus.ownsResource || firstStatus.Prepared == nil {
		_ = first.Close()
		_ = second.Close()
		t.Fatalf("first attached status=%+v", firstStatus)
	}
	resource := firstStatus.resource
	holder := first.sharedPreparedSearch.holder
	if len(holder.legacyScalarU8Assets) != 1 {
		_ = first.Close()
		_ = second.Close()
		t.Fatalf("holder legacy assets=%d want one", len(holder.legacyScalarU8Assets))
	}
	canonicalName := holder.legacyScalarU8Assets[0].definition.Name
	var storedName string
	for key := range first.quantizedAssetStatus {
		storedName = key
	}
	if storedName != canonicalName || unsafe.StringData(storedName) != unsafe.StringData(canonicalName) {
		_ = first.Close()
		_ = second.Close()
		t.Fatalf("retained map key=%q is not canonical holder name=%q", storedName, canonicalName)
	}
	if unsafe.StringData(storedName) == unsafe.StringData(selectedName) {
		_ = first.Close()
		_ = second.Close()
		t.Fatal("retained caller-provided name backing")
	}
	holder.legacyScalarU8Mu.Lock()
	var entry *columnVectorGraphSharedPreparedLegacyScalarU8AssetEntry
	for _, candidate := range holder.legacyScalarU8Entries {
		if candidate != nil && candidate.descriptor.definition.Name == qName {
			entry = candidate
			break
		}
	}
	stored := columnVectorGraphQuantizedAssetLoadStatus{}
	if entry != nil {
		stored = entry.status
	}
	holder.legacyScalarU8Mu.Unlock()
	if entry == nil || stored.resource != resource || !stored.ownsResource || stored.Prepared == nil || stored.Err != nil {
		_ = first.Close()
		_ = second.Close()
		t.Fatalf("holder did not retain the sole scalar_u8 resource: %+v", stored)
	}
	if err := collection.requestAndAttachColumnVectorGraphSharedPreparedLegacyScalarU8Asset(second, qName); err != nil {
		_ = first.Close()
		_ = second.Close()
		t.Fatalf("second shared scalar_u8 attach: %v", err)
	}
	secondStatus := second.quantizedAssetStatus[qName]
	if secondStatus.resource != resource || secondStatus.ownsResource || secondStatus.Prepared != firstStatus.Prepared {
		_ = first.Close()
		_ = second.Close()
		t.Fatalf("second attach did not reuse holder status: first=%+v second=%+v", firstStatus, secondStatus)
	}
	if err := first.Close(); err != nil {
		_ = second.Close()
		t.Fatalf("first Close: %v", err)
	}
	resource.mu.Lock()
	closedAfterFirst := resource.closed
	resource.mu.Unlock()
	if closedAfterFirst {
		_ = second.Close()
		t.Fatal("first attached reader closed the holder-owned resource")
	}
	if err := second.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	resource.mu.Lock()
	closedAfterLast := resource.closed
	resource.mu.Unlock()
	if !closedAfterLast {
		t.Fatal("last shared ref did not close the holder-owned resource")
	}
}

func TestColumnGraphSharedPreparedLegacyScalarU8AssetFailureRetries(t *testing.T) {
	holder := &columnVectorGraphSharedPreparedSearch{}
	descriptor := columnVectorGraphSharedPreparedLegacyScalarU8AssetDescriptor{
		definition: QuantizedVectorIndexDefinition{Name: "q", Codec: QuantizedVectorCodecScalarU8, Version: 1},
	}
	transient := errors.New("temporary scalar plane read failure")
	resource := &columnVectorGraphQuantizedAssetResource{}
	var loads atomic.Int32
	load := func() (columnVectorGraphQuantizedAssetLoadStatus, error) {
		switch loads.Add(1) {
		case 1:
			return columnVectorGraphQuantizedAssetLoadStatus{}, transient
		case 2:
			// A nil-error malformed result must be retryable too; otherwise a
			// broken loader seam would cache a permanently not-ready entry.
			return columnVectorGraphQuantizedAssetLoadStatus{}, nil
		default:
			return columnVectorGraphQuantizedAssetLoadStatus{
				Definition:   descriptor.definition,
				Asset:        descriptor.assets.Codes,
				Prepared:     &quantizedasset.Prepared{},
				resource:     resource,
				ownsResource: true,
			}, nil
		}
	}
	assertForgotten := func(label string) {
		t.Helper()
		holder.legacyScalarU8Mu.Lock()
		defer holder.legacyScalarU8Mu.Unlock()
		if got := len(holder.legacyScalarU8Entries); got != 0 {
			t.Fatalf("%s retained entries=%d want zero", label, got)
		}
		for _, entry := range holder.legacyScalarU8Entries[:cap(holder.legacyScalarU8Entries)] {
			if entry != nil {
				t.Fatalf("%s retained a failed entry in backing storage", label)
			}
		}
	}

	if _, err := holder.acquireLegacyScalarU8Asset(descriptor, load); !errors.Is(err, transient) {
		t.Fatalf("first load err=%v want %v", err, transient)
	}
	assertForgotten("transient failure")
	if _, err := holder.acquireLegacyScalarU8Asset(descriptor, load); !errors.Is(err, errColumnVectorGraphQuantizedAssetInvalid) {
		t.Fatalf("malformed status err=%v want invalid asset", err)
	}
	assertForgotten("malformed status")
	status, err := holder.acquireLegacyScalarU8Asset(descriptor, load)
	if err != nil {
		t.Fatalf("successful retry: %v", err)
	}
	if !columnVectorGraphSharedPreparedLegacyScalarU8AssetStatusReady(status, descriptor) || status.resource != resource {
		t.Fatalf("successful retry status=%+v", status)
	}
	if got := loads.Load(); got != 3 {
		t.Fatalf("loads=%d want three", got)
	}
	if err := holder.close(); err != nil {
		t.Fatalf("holder close: %v", err)
	}
	resource.mu.Lock()
	closed := resource.closed
	resource.mu.Unlock()
	if !closed {
		t.Fatal("successful retry resource was not closed")
	}
}

func TestColumnGraphSharedPreparedLegacyScalarU8AssetFirstLoaderCancellationClosesBeforeRetry(t *testing.T) {
	holder := &columnVectorGraphSharedPreparedSearch{}
	descriptor := columnVectorGraphSharedPreparedLegacyScalarU8AssetDescriptor{
		definition: QuantizedVectorIndexDefinition{Name: "q", Codec: QuantizedVectorCodecScalarU8, Version: 1},
	}
	ctx, cancel := context.WithCancel(context.Background())
	firstResource := &columnVectorGraphQuantizedAssetResource{}
	_, err := holder.acquireLegacyScalarU8AssetWithContext(ctx, descriptor, func() (columnVectorGraphQuantizedAssetLoadStatus, error) {
		// Model cancellation racing immediately after the physical resource and
		// prepared view were constructed. The single-flight seam owns the
		// completed status until it either publishes or closes it.
		cancel()
		return columnVectorGraphQuantizedAssetLoadStatus{
			Definition:   descriptor.definition,
			Asset:        descriptor.assets.Codes,
			Prepared:     &quantizedasset.Prepared{},
			resource:     firstResource,
			ownsResource: true,
		}, nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled first loader err=%v want context.Canceled", err)
	}
	firstResource.mu.Lock()
	firstClosed := firstResource.closed
	firstResource.mu.Unlock()
	if !firstClosed {
		t.Fatal("canceled first loader leaked its completed resource")
	}

	holder.legacyScalarU8Mu.Lock()
	entries := len(holder.legacyScalarU8Entries)
	var retained bool
	for _, entry := range holder.legacyScalarU8Entries[:cap(holder.legacyScalarU8Entries)] {
		retained = retained || entry != nil
	}
	holder.legacyScalarU8Mu.Unlock()
	if entries != 0 || retained {
		t.Fatalf("canceled first loader retained entry: len=%d backing_retained=%v", entries, retained)
	}

	secondResource := &columnVectorGraphQuantizedAssetResource{}
	status, err := holder.acquireLegacyScalarU8AssetWithContext(context.Background(), descriptor, func() (columnVectorGraphQuantizedAssetLoadStatus, error) {
		return columnVectorGraphQuantizedAssetLoadStatus{
			Definition:   descriptor.definition,
			Asset:        descriptor.assets.Codes,
			Prepared:     &quantizedasset.Prepared{},
			resource:     secondResource,
			ownsResource: true,
		}, nil
	})
	if err != nil {
		t.Fatalf("retry after canceled first loader: %v", err)
	}
	if status.resource != secondResource || !status.ownsResource {
		t.Fatalf("retry status=%+v", status)
	}
	if err := holder.close(); err != nil {
		t.Fatalf("holder close: %v", err)
	}
	secondResource.mu.Lock()
	secondClosed := secondResource.closed
	secondResource.mu.Unlock()
	if !secondClosed {
		t.Fatal("holder close did not release successful retry resource")
	}
}

func TestSharedPreparedLegacyScalarU8ReloadsOnCipherGenChange(t *testing.T) {
	holder := &columnVectorGraphSharedPreparedSearch{}
	descriptor := columnVectorGraphSharedPreparedLegacyScalarU8AssetDescriptor{
		definition: QuantizedVectorIndexDefinition{Name: "q", Codec: QuantizedVectorCodecScalarU8, Version: 1},
	}
	firstResource := &columnVectorGraphQuantizedAssetResource{}
	secondResource := &columnVectorGraphQuantizedAssetResource{}
	loads := 0
	makeLoader := func(res *columnVectorGraphQuantizedAssetResource) func() (columnVectorGraphQuantizedAssetLoadStatus, error) {
		return func() (columnVectorGraphQuantizedAssetLoadStatus, error) {
			loads++
			return columnVectorGraphQuantizedAssetLoadStatus{
				Definition:   descriptor.definition,
				Asset:        descriptor.assets.Codes,
				Prepared:     &quantizedasset.Prepared{},
				resource:     res,
				ownsResource: true,
			}, nil
		}
	}

	s1 := columnAssetCipherStamp{count: 1, hash: 11, mix: 101}
	s2 := columnAssetCipherStamp{count: 1, hash: 22, mix: 202}
	s3 := columnAssetCipherStamp{count: 1, hash: 33, mix: 303}

	st1, err := holder.acquireLegacyScalarU8AssetWithContextAndCipherStamp(context.Background(), descriptor, s1, makeLoader(firstResource))
	if err != nil || st1.resource != firstResource || loads != 1 {
		t.Fatalf("first acquire=(%v, %v) loads=%d, want firstResource and loads=1", st1.resource, err, loads)
	}
	// Same cipher stamp reuses cached entry.
	st2, err := holder.acquireLegacyScalarU8AssetWithContextAndCipherStamp(context.Background(), descriptor, s1, makeLoader(secondResource))
	if err != nil || st2.resource != firstResource || loads != 1 {
		t.Fatalf("same-stamp acquire=(%v, %v) loads=%d, want cached firstResource and loads=1", st2.resource, err, loads)
	}
	// Changed cipher stamp retires old entry (keeping it open for existing readers) and reloads.
	st3, err := holder.acquireLegacyScalarU8AssetWithContextAndCipherStamp(context.Background(), descriptor, s2, makeLoader(secondResource))
	if err != nil || st3.resource != secondResource || loads != 2 {
		t.Fatalf("new-stamp acquire=(%v, %v) loads=%d, want secondResource and loads=2", st3.resource, err, loads)
	}
	// Error on a new stamp MUST NOT fall back to the retired decrypted entry.
	sentinelErr := errors.New("explicit cipher unregistered")
	if _, err := holder.acquireLegacyScalarU8AssetWithContextAndCipherStamp(context.Background(), descriptor, s3, func() (columnVectorGraphQuantizedAssetLoadStatus, error) {
		loads++
		return columnVectorGraphQuantizedAssetLoadStatus{}, sentinelErr
	}); !errors.Is(err, sentinelErr) || loads != 3 {
		t.Fatalf("s3 failing acquire err=%v loads=%d, want sentinelErr and loads=3", err, loads)
	}
	// Closing the holder must release both retired and current resources.
	if err := holder.close(); err != nil {
		t.Fatalf("holder close: %v", err)
	}
	firstResource.mu.Lock()
	firstClosed := firstResource.closed
	firstResource.mu.Unlock()
	secondResource.mu.Lock()
	secondClosed := secondResource.closed
	secondResource.mu.Unlock()
	if !firstClosed || !secondClosed {
		t.Fatalf("expected holder close to release retired and current resources, got firstClosed=%t secondClosed=%t", firstClosed, secondClosed)
	}
}

func TestSharedPreparedLegacyScalarU8ReleasesRetiredEntryOnLastLeaseClose(t *testing.T) {
	holder := &columnVectorGraphSharedPreparedSearch{}
	descriptor := columnVectorGraphSharedPreparedLegacyScalarU8AssetDescriptor{
		definition: QuantizedVectorIndexDefinition{Name: "q", Codec: QuantizedVectorCodecScalarU8, Version: 1},
	}
	res1 := &columnVectorGraphQuantizedAssetResource{}
	res2 := &columnVectorGraphQuantizedAssetResource{}
	res3 := &columnVectorGraphQuantizedAssetResource{}
	isClosed := func(r *columnVectorGraphQuantizedAssetResource) bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		return r.closed
	}
	makeLoader := func(res *columnVectorGraphQuantizedAssetResource) func() (columnVectorGraphQuantizedAssetLoadStatus, error) {
		return func() (columnVectorGraphQuantizedAssetLoadStatus, error) {
			return columnVectorGraphQuantizedAssetLoadStatus{
				Definition:   descriptor.definition,
				Asset:        descriptor.assets.Codes,
				Prepared:     &quantizedasset.Prepared{},
				resource:     res,
				ownsResource: true,
			}, nil
		}
	}

	s1 := columnAssetCipherStamp{count: 1, hash: 11, mix: 101}
	s2 := columnAssetCipherStamp{count: 1, hash: 22, mix: 202}
	s3 := columnAssetCipherStamp{count: 1, hash: 33, mix: 303}

	// Acquire s1 with an active borrower lease, then retire it via s2.
	_, rel1, err := holder.acquireLegacyScalarU8AssetWithContextAndCipherStampLease(context.Background(), descriptor, s1, makeLoader(res1))
	if err != nil {
		t.Fatalf("acquire s1: %v", err)
	}
	_, rel2, err := holder.acquireLegacyScalarU8AssetWithContextAndCipherStampLease(context.Background(), descriptor, s2, makeLoader(res2))
	if err != nil {
		t.Fatalf("acquire s2: %v", err)
	}
	if isClosed(res1) {
		t.Fatal("retired res1 must remain open while its borrower lease is held")
	}
	// Closing the last borrower of retired res1 MUST close res1 immediately
	// while the holder and res2 remain live.
	if err := rel1(); err != nil {
		t.Fatalf("rel1: %v", err)
	}
	if !isClosed(res1) {
		t.Fatal("expected retired res1 to close immediately when its last borrower lease released")
	}
	if isClosed(res2) {
		t.Fatal("current res2 must stay open")
	}

	// Release s2's lease FIRST so it is idle, then supersede it via s3.
	// Idle res2 MUST close immediately upon retirement without waiting for holder close.
	if err := rel2(); err != nil {
		t.Fatalf("rel2: %v", err)
	}
	_, rel3, err := holder.acquireLegacyScalarU8AssetWithContextAndCipherStampLease(context.Background(), descriptor, s3, makeLoader(res3))
	if err != nil {
		t.Fatalf("acquire s3: %v", err)
	}
	if !isClosed(res2) {
		t.Fatal("expected idle res2 to close immediately upon retirement")
	}
	if isClosed(res3) {
		t.Fatal("current res3 must stay open")
	}
	if err := rel3(); err != nil {
		t.Fatalf("rel3: %v", err)
	}
	if err := holder.close(); err != nil {
		t.Fatalf("holder.close: %v", err)
	}
	if !isClosed(res3) {
		t.Fatal("expected holder.close to close current res3")
	}
}

func TestSharedPreparedLegacyScalarU8ZeroRowRevalidatesOnCipherGenChange(t *testing.T) {
	q := QuantizedVectorIndexDefinition{Name: "q", Codec: QuantizedVectorCodecScalarU8, Version: 1}
	cache := &columnVectorGraphLegacyScalarU8ZeroRowValidationCache{
		descriptors: []columnVectorGraphSharedPreparedLegacyScalarU8AssetDescriptor{{definition: q}},
		entries:     make([]columnVectorGraphLegacyScalarU8ZeroRowValidationEntry, 1),
	}
	cache.cond = sync.NewCond(&cache.mu)

	s1 := columnAssetCipherStamp{count: 1, hash: 11, mix: 101}
	s2 := columnAssetCipherStamp{count: 1, hash: 22, mix: 202}
	calls := 0
	if err := cache.validateWithContextAndCipherStamp(context.Background(), "q", q, s1, func(columnVectorGraphSharedPreparedLegacyScalarU8AssetDescriptor) error {
		calls++
		return nil
	}); err != nil || calls != 1 {
		t.Fatalf("s1 first validate=(%v) calls=%d, want nil and 1", err, calls)
	}
	// Same cipher stamp reuses cached success.
	if err := cache.validateWithContextAndCipherStamp(context.Background(), "q", q, s1, func(columnVectorGraphSharedPreparedLegacyScalarU8AssetDescriptor) error {
		calls++
		return nil
	}); err != nil || calls != 1 {
		t.Fatalf("s1 cached validate=(%v) calls=%d, want nil and 1", err, calls)
	}
	// Changed cipher stamp MUST re-validate (and fail when key is missing).
	if err := cache.validateWithContextAndCipherStamp(context.Background(), "q", q, s2, func(columnVectorGraphSharedPreparedLegacyScalarU8AssetDescriptor) error {
		calls++
		return crypto.ErrMissingKeyRing
	}); !errors.Is(err, crypto.ErrMissingKeyRing) || calls != 2 {
		t.Fatalf("s2 validate=(%v) calls=%d, want ErrMissingKeyRing and 2", err, calls)
	}
	// Failed validation is retried on the next call for s2.
	if err := cache.validateWithContextAndCipherStamp(context.Background(), "q", q, s2, func(columnVectorGraphSharedPreparedLegacyScalarU8AssetDescriptor) error {
		calls++
		return nil
	}); err != nil || calls != 3 {
		t.Fatalf("s2 retry validate=(%v) calls=%d, want nil and 3", err, calls)
	}
}

func TestTypedGraphServingHolderKeyIncludesCipherGen(t *testing.T) {
	dir := t.TempDir()
	rw, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = rw.Close() }()

	root, err := normalizeColumnServingRoot(rw.ColumnAssetRootDir())
	if err != nil {
		t.Fatal(err)
	}
	baseKey := columnVectorGraphSharedPreparedSearchKey{
		family:     columnVectorGraphSharedPreparedSearchKeyServing,
		db:         rw,
		assetRoot:  root,
		collection: "docs",
		namespace:  "ns",
		logical:    "idx",
		refsDigest: [32]byte{1, 2, 3},
		refsCount:  1,
	}
	k1 := baseKey
	k1.cipherStamp = columnAssetCipherStamp{count: 1, hash: 11, mix: 101}
	k2 := baseKey
	k2.cipherStamp = columnAssetCipherStamp{count: 1, hash: 22, mix: 202}
	if !k1.valid() || !k2.valid() {
		t.Fatal("expected serving keys with non-zero cipherStamp to be valid")
	}
	if k1 == k2 {
		t.Fatal("expected serving keys with different cipherStamp not to compare equal")
	}
	if k1.withoutCipherStamp() != baseKey || k2.withoutCipherStamp() != baseKey {
		t.Fatal("expected withoutCipherStamp to normalize back to physical closure key")
	}
	genericKey := genericColumnVectorGraphSharedPreparedSearchKey("idx")
	genericKey.cipherStamp = columnAssetCipherStamp{count: 1, hash: 11, mix: 101}
	if !genericKey.valid() {
		t.Fatal("expected generic key with non-zero cipherStamp to be valid")
	}

	col := &Collection{db: rw, name: "docs"}
	limits := typedGraphPhysicalResourceLimits{Segments: 1, Descriptors: 1, MappedBytes: 1, FallbackBytes: 1, InventoryBytes: 1}
	fc, err := crypto.NewFrameCipher(testTCAKeyRing(t, 141, 0x21))
	if err != nil {
		t.Fatal(err)
	}
	RegisterColumnAssetCipher(rw.ColumnAssetRootDir(), fc)
	sentinel := errors.New("build-invoked")
	buildCalls := 0
	buildFn := func(*backenddb.Snapshot, *typedGraphServingBaseMetadata, *columnServingSegmentLeaseSet) (*columnVectorGraphSharedPreparedSearch, error) {
		buildCalls++
		return nil, sentinel
	}
	_, _, s1 := resolveHandleColumnAssetCipherWithStamp(rw)
	entryKey1 := baseKey
	entryKey1.cipherStamp = s1
	oldEntry := &columnVectorGraphSharedPreparedSearchCacheEntry{
		ready:         make(chan struct{}),
		serving:       true,
		servingLimits: limits,
		refs:          1, // simulate an existing reader pinning oldEntry
		holder: &columnVectorGraphSharedPreparedSearch{
			key: entryKey1,
		},
	}
	close(oldEntry.ready)
	col.vectorPreparedSearch = map[columnVectorGraphSharedPreparedSearchKey]*columnVectorGraphSharedPreparedSearchCacheEntry{
		entryKey1: oldEntry,
	}
	// Unrelated DB registration change MUST NOT change s1 or miss cache.
	unrelatedDir := t.TempDir()
	RegisterColumnAssetCipher(unrelatedDir, fc)
	UnregisterColumnAssetCipher(unrelatedDir)
	_, _, sAfterUnrelated := resolveHandleColumnAssetCipherWithStamp(rw)
	if sAfterUnrelated != s1 {
		t.Fatalf("expected unrelated cipher change not to alter stamp: s1=%+v after=%+v", s1, sAfterUnrelated)
	}
	hitRef, _ := col.acquireColumnVectorGraphServingPreparedSearch(context.Background(), baseKey, limits, false, buildFn)
	if col.vectorPreparedSearchHits != 1 || col.vectorPreparedSearchMisses != 0 {
		t.Fatalf("expected hits=1 misses=0 after unrelated cipher change, got hits=%d misses=%d", col.vectorPreparedSearchHits, col.vectorPreparedSearchMisses)
	}
	if hitRef != nil {
		_ = hitRef.release()
	}
	// Unregistering this DB's explicit cipher alters stamp so acquire misses oldEntry
	// and enters the build path instead of reusing oldEntry.
	UnregisterColumnAssetCipher(rw.ColumnAssetRootDir())
	_, _ = col.acquireColumnVectorGraphServingPreparedSearch(context.Background(), baseKey, limits, false, buildFn)
	if col.vectorPreparedSearchMisses != 1 {
		t.Fatalf("expected cache miss (misses=1) after matching cipher unregister, got misses=%d hits=%d", col.vectorPreparedSearchMisses, col.vectorPreparedSearchHits)
	}
	// Verify the old entry remains untouched in the map for existing readers.
	if col.vectorPreparedSearch[entryKey1] != oldEntry {
		t.Fatal("expected oldEntry to stay intact for existing readers")
	}
}

func TestColumnGraphSharedPreparedLegacyScalarU8AssetCloseDuringLoad(t *testing.T) {
	holder := &columnVectorGraphSharedPreparedSearch{}
	descriptor := columnVectorGraphSharedPreparedLegacyScalarU8AssetDescriptor{
		definition: QuantizedVectorIndexDefinition{Name: "q", Codec: QuantizedVectorCodecScalarU8, Version: 1},
	}
	started := make(chan struct{})
	release := make(chan struct{})
	resource := &columnVectorGraphQuantizedAssetResource{}
	acquireDone := make(chan error, 1)
	go func() {
		_, err := holder.acquireLegacyScalarU8Asset(descriptor, func() (columnVectorGraphQuantizedAssetLoadStatus, error) {
			close(started)
			<-release
			return columnVectorGraphQuantizedAssetLoadStatus{Definition: descriptor.definition, Asset: descriptor.assets.Codes, resource: resource, ownsResource: true}, nil
		})
		acquireDone <- err
	}()
	<-started
	closeDone := make(chan error, 1)
	go func() { closeDone <- holder.close() }()
	deadline := time.NewTimer(time.Second)
	defer deadline.Stop()
	for {
		holder.legacyScalarU8Mu.Lock()
		closed := holder.legacyScalarU8Closed
		holder.legacyScalarU8Mu.Unlock()
		if closed {
			break
		}
		select {
		case <-deadline.C:
			close(release)
			<-acquireDone
			<-closeDone
			t.Fatal("holder close did not mark scalar-u8 entries closed")
		default:
			time.Sleep(time.Millisecond)
		}
	}
	close(release)
	if err := <-acquireDone; !errors.Is(err, errColumnVectorGraphQuantizedAssetClosed) {
		<-closeDone
		t.Fatalf("acquire error=%v want closed holder", err)
	}
	if err := <-closeDone; err != nil {
		t.Fatalf("holder close: %v", err)
	}
	resource.mu.Lock()
	closed := resource.closed
	resource.mu.Unlock()
	if !closed {
		t.Fatal("closed-during-load resource leaked")
	}
}

func TestColumnGraphSharedPreparedLegacyScalarU8AssetWaiterCancellation(t *testing.T) {
	holder := &columnVectorGraphSharedPreparedSearch{}
	descriptor := columnVectorGraphSharedPreparedLegacyScalarU8AssetDescriptor{
		definition: QuantizedVectorIndexDefinition{Name: "q", Codec: QuantizedVectorCodecScalarU8, Version: 1},
	}
	started := make(chan struct{})
	release := make(chan struct{})
	resource := &columnVectorGraphQuantizedAssetResource{}
	load := func() (columnVectorGraphQuantizedAssetLoadStatus, error) {
		select {
		case <-started:
		default:
			close(started)
		}
		<-release
		return columnVectorGraphQuantizedAssetLoadStatus{
			Definition:   descriptor.definition,
			Asset:        descriptor.assets.Codes,
			Prepared:     &quantizedasset.Prepared{},
			resource:     resource,
			ownsResource: true,
		}, nil
	}
	firstDone := make(chan error, 1)
	go func() {
		_, err := holder.acquireLegacyScalarU8AssetWithContext(context.Background(), descriptor, load)
		firstDone <- err
	}()
	<-started

	ctx, cancel := context.WithCancel(context.Background())
	secondDone := make(chan error, 1)
	go func() {
		_, err := holder.acquireLegacyScalarU8AssetWithContext(ctx, descriptor, load)
		secondDone <- err
	}()
	cancel()
	select {
	case err := <-secondDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled waiter err=%v want context.Canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("canceled waiter remained blocked behind first asset load")
	}
	close(release)
	if err := <-firstDone; err != nil {
		t.Fatalf("first asset load: %v", err)
	}
	if err := holder.close(); err != nil {
		t.Fatalf("holder close: %v", err)
	}
}

func TestColumnGraphLegacyScalarU8ZeroRowValidationWaiterCancellation(t *testing.T) {
	q := QuantizedVectorIndexDefinition{Name: "q", Codec: QuantizedVectorCodecScalarU8, Version: 1}
	cache := &columnVectorGraphLegacyScalarU8ZeroRowValidationCache{
		descriptors: []columnVectorGraphSharedPreparedLegacyScalarU8AssetDescriptor{{definition: q}},
		entries:     make([]columnVectorGraphLegacyScalarU8ZeroRowValidationEntry, 1),
	}
	cache.cond = sync.NewCond(&cache.mu)
	started := make(chan struct{})
	release := make(chan struct{})
	validate := func(columnVectorGraphSharedPreparedLegacyScalarU8AssetDescriptor) error {
		close(started)
		<-release
		return nil
	}
	firstDone := make(chan error, 1)
	go func() { firstDone <- cache.validateWithContext(context.Background(), q.Name, q, validate) }()
	<-started

	ctx, cancel := context.WithCancel(context.Background())
	secondDone := make(chan error, 1)
	go func() { secondDone <- cache.validateWithContext(ctx, q.Name, q, validate) }()
	cancel()
	select {
	case err := <-secondDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled zero-row waiter err=%v want context.Canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("canceled zero-row waiter remained blocked behind validation")
	}
	close(release)
	if err := <-firstDone; err != nil {
		t.Fatalf("first zero-row validation: %v", err)
	}
}
