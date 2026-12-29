package collections

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"path/filepath"
	"reflect"
	"runtime"
	"runtime/debug"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/internal/typedcolumn"
)

type i5BlockCacheRow struct {
	day    int64
	amount int64
	score  float64
	flag   bool
	region string
	url    string
	tag    *string
}

func i5BlockCacheStrPtr(s string) *string { return &s }

func i5BlockCacheDeltaDictDecodes(fn func()) int64 {
	before := typedColumnAdapterDictSectionDecodeCalls.Load()
	fn()
	return typedColumnAdapterDictSectionDecodeCalls.Load() - before
}

func i5BlockCacheOpenCollection(tb testing.TB, name string, parts, rowsPerPart int) (*Collection, []i5BlockCacheRow) {
	tb.Helper()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: tb.TempDir()})
	if err != nil {
		tb.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	tb.Cleanup(func() {
		_ = d.Close()
		cleanup()
	})
	mgr := NewCollectionManager(d)

	var colOpts CollectionOptions
	if err := json.Unmarshal([]byte(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"sort_key": [{"column": "day"}],
			"columns": [
				{"name": "day", "path": "day", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "amount", "path": "amount", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "score", "path": "score", "value_type": "double", "owner": "typed_column_part"},
				{"name": "flag", "path": "flag", "value_type": "bool", "owner": "typed_column_part"},
				{"name": "region", "path": "region", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "url", "path": "url", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "tag", "path": "tag", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		tb.Fatalf("unmarshal colOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: name, Options: colOpts}); err != nil {
		tb.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(name)
	if err != nil {
		tb.Fatalf("OpenCollection: %v", err)
	}

	regions := []string{"us-east", "eu-west", "ap-south", "us-west", "sa-east", ""}
	tagChoices := []*string{nil, i5BlockCacheStrPtr(""), i5BlockCacheStrPtr("alpha"), i5BlockCacheStrPtr("beta")}

	allRows := make([]i5BlockCacheRow, 0, parts*rowsPerPart)
	for p := 0; p < parts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			day := int64((p+1)*100000 + i)
			amount := int64((p+1)*1000 + (i%97)*13)
			score := float64(p+1) + float64(i%50)*0.25
			flag := (i+p)%2 == 0
			region := regions[(p+i)%len(regions)]
			url := fmt.Sprintf("https://cdn.example.test/part-%02d/segment-%03d/item-%04d", p, i%31, i%257)
			if i%29 == 0 {
				url = ""
			}
			tag := tagChoices[(i+p)%len(tagChoices)]
			allRows = append(allRows, i5BlockCacheRow{
				day:    day,
				amount: amount,
				score:  score,
				flag:   flag,
				region: region,
				url:    url,
				tag:    tag,
			})
			ids[i] = []byte(fmt.Sprintf("p%d-r%06d", p, i))
			if tag == nil {
				docs[i] = []byte(fmt.Sprintf(
					`{"day":%d,"amount":%d,"score":%.2f,"flag":%t,"region":%q,"url":%q,"tag":null}`,
					day, amount, score, flag, region, url,
				))
			} else {
				docs[i] = []byte(fmt.Sprintf(
					`{"day":%d,"amount":%d,"score":%.2f,"flag":%t,"region":%q,"url":%q,"tag":%q}`,
					day, amount, score, flag, region, url, *tag,
				))
			}
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			tb.Fatalf("InsertBatch part %d: %v", p, err)
		}
	}
	return col, allRows
}

func i5BlockCachePartKey(root, ns string, fileID uint32, offset int64) columnBlockPartKey {
	return columnBlockPartKey{
		rootDir:          filepath.Clean(root),
		namespace:        ns,
		fileID:           fileID,
		offset:           offset,
		length:           4096,
		verifiedChecksum: 0x12345678 ^ fileID,
	}
}

func TestColumnBlockCache_EnvParsingAndDisabled(t *testing.T) {
	t.Setenv(columnBlockCacheEnvMB, "")
	wantDefault := defaultColumnBlockCacheMaxBytes()
	if got := columnBlockCacheMaxBytesFromEnv(); got != wantDefault {
		t.Fatalf("default maxBytes=%d want %d", got, wantDefault)
	}

	t.Setenv(columnBlockCacheEnvMB, "0")
	if got := columnBlockCacheMaxBytesFromEnv(); got != 0 {
		t.Fatalf("env=0 maxBytes=%d want 0", got)
	}

	t.Setenv(columnBlockCacheEnvMB, "128")
	if got := columnBlockCacheMaxBytesFromEnv(); got != 128<<20 {
		t.Fatalf("env=128 maxBytes=%d want %d", got, int64(128<<20))
	}

	t.Setenv(columnBlockCacheEnvMB, "-5")
	if got := columnBlockCacheMaxBytesFromEnv(); got != wantDefault {
		t.Fatalf("env=-5 maxBytes=%d want default %d", got, wantDefault)
	}

	t.Setenv(columnBlockCacheEnvMB, "not-a-number")
	if got := columnBlockCacheMaxBytesFromEnv(); got != wantDefault {
		t.Fatalf("env=invalid maxBytes=%d want default %d", got, wantDefault)
	}

	// Disabled cache (maxBytes == 0) must cleanly reject puts and report misses.
	disabled := newColumnBlockCache(0)
	if disabled.enabled() {
		t.Fatalf("disabled cache reported enabled=true")
	}
	pk := i5BlockCachePartKey("/tmp/r", "ns", 1, 0)
	d := newColumnBlockCachedDict([]string{"a", "b"}, nil, nil)
	if disabled.putDict(pk, "url", columnBlockDictModeValuesByCode, d) {
		t.Fatalf("disabled cache accepted putDict")
	}
	if _, ok := disabled.getDict(pk, "url", columnBlockDictModeValuesByCode); ok {
		t.Fatalf("disabled cache returned hit")
	}
	g := newColumnBlockCachedInt64Granule([]int64{1, 2, 3}, nil, nil)
	if disabled.putGranule(pk, "day", 0, g) {
		t.Fatalf("disabled cache accepted putGranule")
	}
	if _, ok := disabled.getGranule(pk, "day", 0); ok {
		t.Fatalf("disabled cache returned granule hit")
	}
	st := disabled.Stats()
	if st.ActiveEntries != 0 || st.UsedBytes != 0 {
		t.Fatalf("disabled cache stats=%+v want 0 entries and 0 bytes", st)
	}
}

func TestColumnBlockCache_StrictByteBudgetAndLRUEviction(t *testing.T) {
	// Each 100-int64 granule is ~1088 bytes (288 struct overhead + 800 payload).
	// Budget of 2300 bytes can hold at most 2 such granules.
	const maxBytes int64 = 2300
	cache := newColumnBlockCache(maxBytes)
	pk := i5BlockCachePartKey("/tmp/budget", "ns", 1, 0)

	makeGranule := func(seed int64) *columnBlockCachedGranule {
		vals := make([]int64, 100)
		for i := range vals {
			vals[i] = (int64(1) << 40) + seed + int64(i)
		}
		return newColumnBlockCachedInt64Granule(vals, nil, nil)
	}

	if !cache.putGranule(pk, "c", 0, makeGranule(0)) {
		t.Fatalf("put granule 0 failed")
	}
	if !cache.putGranule(pk, "c", 1, makeGranule(100)) {
		t.Fatalf("put granule 1 failed")
	}
	if st := cache.Stats(); st.UsedBytes > maxBytes || st.ActiveEntries != 2 {
		t.Fatalf("after 2 puts: stats=%+v want UsedBytes<=%d ActiveEntries=2", st, maxBytes)
	}

	// Touch granule 0 so granule 1 becomes LRU.
	if got, ok := cache.getGranule(pk, "c", 0); !ok || got.int64At(0) != (int64(1)<<40) {
		t.Fatalf("expected hit on granule 0, got ok=%v", ok)
	}

	// Inserting granule 2 must evict granule 1 (LRU), retaining 0 and 2.
	if !cache.putGranule(pk, "c", 2, makeGranule(200)) {
		t.Fatalf("put granule 2 failed")
	}
	st := cache.Stats()
	if st.UsedBytes > maxBytes {
		t.Fatalf("UsedBytes=%d exceeded MaxBytes=%d", st.UsedBytes, maxBytes)
	}
	if st.Evictions == 0 {
		t.Fatalf("expected at least 1 eviction, got 0")
	}
	if _, ok := cache.getGranule(pk, "c", 1); ok {
		t.Fatalf("expected LRU granule 1 to be evicted")
	}
	if _, ok := cache.getGranule(pk, "c", 0); !ok {
		t.Fatalf("expected recently touched granule 0 to remain cached")
	}
	if _, ok := cache.getGranule(pk, "c", 2); !ok {
		t.Fatalf("expected newly inserted granule 2 to remain cached")
	}

	// Oversize entry (> maxBytes) must be rejected without exceeding budget.
	hugeVals := make([]int64, 1024)
	hugeVals[0] = int64(1) << 40
	huge := newColumnBlockCachedInt64Granule(hugeVals, nil, nil)
	if cache.putGranule(pk, "c", 99, huge) {
		t.Fatalf("oversize granule should have been rejected")
	}
	st = cache.Stats()
	if st.RejectedOversize != 1 {
		t.Fatalf("RejectedOversize=%d want 1", st.RejectedOversize)
	}
	if st.UsedBytes > maxBytes {
		t.Fatalf("UsedBytes=%d exceeded MaxBytes=%d after oversize reject", st.UsedBytes, maxBytes)
	}
}

func TestColumnBlockCache_InvalidationAndClose(t *testing.T) {
	cache := newColumnBlockCache(4 << 20)
	pkA1 := i5BlockCachePartKey("/tmp/rootA", "ns1", 1, 0)
	pkA2 := i5BlockCachePartKey("/tmp/rootA", "ns1", 2, 0)
	pkA3 := i5BlockCachePartKey("/tmp/rootA", "ns2", 1, 0)
	pkB1 := i5BlockCachePartKey("/tmp/rootB", "ns1", 1, 0)

	dict := newColumnBlockCachedDict([]string{"x", "y"}, map[string]int64{"x": 0, "y": 1}, nil)
	gran := newColumnBlockCachedInt64Granule([]int64{10, 20}, nil, nil)

	for _, pk := range []columnBlockPartKey{pkA1, pkA2, pkA3, pkB1} {
		if !cache.putDict(pk, "url", columnBlockDictModeValuesByCode|columnBlockDictModeForward, dict) {
			t.Fatalf("putDict failed for %+v", pk)
		}
		if !cache.putGranule(pk, "day", 0, gran) {
			t.Fatalf("putGranule failed for %+v", pk)
		}
	}
	if st := cache.Stats(); st.ActiveEntries != 8 {
		t.Fatalf("ActiveEntries=%d want 8", st.ActiveEntries)
	}

	// InvalidateSegment(rootA, ns1, fileID=1) removes only pkA1 (2 entries).
	if removed := cache.InvalidateSegment("/tmp/rootA", "ns1", 1); removed != 2 {
		t.Fatalf("InvalidateSegment removed=%d want 2", removed)
	}
	if _, ok := cache.getDict(pkA1, "url", columnBlockDictModeValuesByCode); ok {
		t.Fatalf("pkA1 dict should be invalidated")
	}
	if _, ok := cache.getGranule(pkA2, "day", 0); !ok {
		t.Fatalf("pkA2 granule should still be cached")
	}

	// InvalidateNamespace(rootA, ns1) removes pkA2 (2 entries).
	if removed := cache.InvalidateNamespace("/tmp/rootA", "ns1"); removed != 2 {
		t.Fatalf("InvalidateNamespace removed=%d want 2", removed)
	}
	if _, ok := cache.getGranule(pkA2, "day", 0); ok {
		t.Fatalf("pkA2 granule should be invalidated")
	}
	if _, ok := cache.getDict(pkA3, "url", columnBlockDictModeValuesByCode); !ok {
		t.Fatalf("pkA3 dict should still be cached")
	}

	// InvalidateRoot(rootA) removes pkA3 (2 entries), leaves rootB intact.
	if removed := cache.InvalidateRoot("/tmp/rootA"); removed != 2 {
		t.Fatalf("InvalidateRoot removed=%d want 2", removed)
	}
	if _, ok := cache.getGranule(pkA3, "day", 0); ok {
		t.Fatalf("pkA3 granule should be invalidated")
	}
	if _, ok := cache.getGranule(pkB1, "day", 0); !ok {
		t.Fatalf("pkB1 granule should still be cached")
	}

	// Close clears everything and prevents future inserts/hits.
	cache.Close()
	st := cache.Stats()
	if st.ActiveEntries != 0 || st.UsedBytes != 0 {
		t.Fatalf("after Close stats=%+v want 0 entries and 0 bytes", st)
	}
	if cache.putGranule(pkB1, "day", 1, gran) {
		t.Fatalf("closed cache accepted putGranule")
	}
	if _, ok := cache.getGranule(pkB1, "day", 0); ok {
		t.Fatalf("closed cache returned hit")
	}
}

func TestColumnBlockCache_DictModeSupersetReuse(t *testing.T) {
	cache := newColumnBlockCache(4 << 20)
	pk := i5BlockCachePartKey("/tmp/superset", "ns", 1, 0)
	d := newColumnBlockCachedDict([]string{"", "alpha", "beta"}, map[string]int64{"": 0, "alpha": 1, "beta": 2}, nil)

	if !cache.putDict(pk, "region", columnBlockDictModeValuesByCode|columnBlockDictModeForward, d) {
		t.Fatalf("putDict failed")
	}
	// ValuesByCode-only lookup should hit the superset entry.
	gotV, ok := cache.getDict(pk, "region", columnBlockDictModeValuesByCode)
	if !ok || gotV.count() != 3 {
		t.Fatalf("ValuesByCode superset lookup failed: ok=%v got=%+v", ok, gotV)
	}
	if v2, ok := gotV.valueAt(2); !ok || v2 != "beta" {
		t.Fatalf("ValuesByCode superset valueAt(2)=%q,%v want beta,true", v2, ok)
	}
	// Forward-only lookup should also hit the superset entry.
	gotF, ok := cache.getDict(pk, "region", columnBlockDictModeForward)
	if !ok || gotF.forward["alpha"] != 1 {
		t.Fatalf("Forward superset lookup failed: ok=%v got=%+v", ok, gotF)
	}
	if st := cache.Stats(); st.DictHits != 2 || st.DictMisses != 0 {
		t.Fatalf("stats=%+v want DictHits=2 DictMisses=0", st)
	}
}

func TestColumnBlockCache_ConcurrentRaceAndBudgetCeiling(t *testing.T) {
	const maxBytes int64 = 16 << 10 // 16 KiB
	cache := newColumnBlockCache(maxBytes)

	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for iter := 0; iter < 200; iter++ {
				pk := i5BlockCachePartKey("/tmp/race", "ns", uint32(1+(iter%4)), int64((iter%8)*4096))
				col := fmt.Sprintf("col_%d", (worker+iter)%6)
				gi := int32(iter % 5)

				vals := make([]int64, 64)
				for j := range vals {
					vals[j] = int64(worker*1000 + iter + j)
				}
				cache.putGranule(pk, col, gi, newColumnBlockCachedInt64Granule(vals, nil, nil))
				if got, ok := cache.getGranule(pk, col, gi); ok {
					_ = got.int64At(0)
				}

				if iter%7 == 0 {
					d := newColumnBlockCachedDict([]string{"a", "bb", "ccc"}, map[string]int64{"a": 0, "bb": 1, "ccc": 2}, nil)
					cache.putDict(pk, col, columnBlockDictModeValuesByCode|columnBlockDictModeForward, d)
					if got, ok := cache.getDict(pk, col, columnBlockDictModeValuesByCode); ok {
						_, _ = got.valueAt(0)
						_ = len(got.dictArena)
					}
				}
				if iter%29 == 0 {
					cache.InvalidateSegment("/tmp/race", "ns", uint32(1+(iter%4)))
				}
				if st := cache.Stats(); st.UsedBytes > maxBytes {
					t.Errorf("budget exceeded under concurrency: UsedBytes=%d > MaxBytes=%d", st.UsedBytes, maxBytes)
					return
				}
			}
		}(g)
	}
	wg.Wait()

	st := cache.Stats()
	if st.UsedBytes < 0 || st.UsedBytes > maxBytes {
		t.Fatalf("final UsedBytes=%d outside [0, %d]", st.UsedBytes, maxBytes)
	}
	cache.Close()
	if st := cache.Stats(); st.ActiveEntries != 0 || st.UsedBytes != 0 {
		t.Fatalf("after Close stats=%+v want 0 entries and 0 bytes", st)
	}
}

func TestColumnBlockCache_EndToEndHotScanZeroDictDecodesAndParity(t *testing.T) {
	col, allRows := i5BlockCacheOpenCollection(t, "i5_e2e_hot_scan", 4, 256)

	// Install an isolated block cache for deterministic stats assertions.
	cache := newColumnBlockCache(32 << 20)
	restore := setGlobalColumnBlockCacheForTest(cache)
	t.Cleanup(restore)

	type rowCheck struct {
		amount int64
		score  float64
		flag   bool
		region string
		url    string
		hasTag bool
		tag    string
	}
	wantByDay := make(map[int64]rowCheck, len(allRows))
	for _, r := range allRows {
		rc := rowCheck{
			amount: r.amount,
			score:  r.score,
			flag:   r.flag,
			region: r.region,
			url:    r.url,
		}
		if r.tag != nil {
			rc.hasTag = true
			rc.tag = *r.tag
		}
		wantByDay[r.day] = rc
	}

	cols := []string{"day", "amount", "score", "flag", "region", "url", "tag"}
	runFullScan := func(label string, workers int, skipStringDict bool) {
		t.Helper()
		var mu sync.Mutex
		gotByDay := make(map[int64]rowCheck, len(allRows))
		_, err := col.ScanProjectedColumnsParallel(
			context.Background(),
			cols,
			ColumnarBatchScanOptions{Workers: workers, SkipStringDictMaterialization: skipStringDict},
			func(_ int, batch *ProjectedColumnBatch) error {
				dayCol := batch.Columns[0]
				amtCol := batch.Columns[1]
				scoreCol := batch.Columns[2]
				flagCol := batch.Columns[3]
				regCol := batch.Columns[4]
				urlCol := batch.Columns[5]
				tagCol := batch.Columns[6]

				if len(regCol.DictBytes) == 0 || len(regCol.DictOffsets) != len(regCol.DictBytes)+1 {
					return fmt.Errorf("%s: incomplete region dict slices", label)
				}
				if len(urlCol.DictBytes) == 0 || len(urlCol.DictOffsets) != len(urlCol.DictBytes)+1 {
					return fmt.Errorf("%s: incomplete url dict slices", label)
				}
				if skipStringDict {
					if regCol.Dict != nil || urlCol.Dict != nil {
						return fmt.Errorf("%s: expected SkipStringDictMaterialization to leave Dict nil", label)
					}
				} else if len(regCol.Dict) != len(regCol.DictBytes) || len(urlCol.Dict) != len(urlCol.DictBytes) {
					return fmt.Errorf("%s: expected Dict len to match DictBytes when SkipStringDictMaterialization=false", label)
				}
				for ci, b := range urlCol.DictBytes {
					lo, hi := urlCol.DictOffsets[ci], urlCol.DictOffsets[ci+1]
					if !bytes.Equal(urlCol.DictArena[lo:hi], b) {
						return fmt.Errorf("%s: url DictArena[%d:%d]=%q want %q", label, lo, hi, urlCol.DictArena[lo:hi], b)
					}
				}

				mu.Lock()
				for r := 0; r < batch.Rows; r++ {
					rc := rowCheck{
						amount: amtCol.Int64s[r],
						score:  scoreCol.Float64s[r],
						flag:   flagCol.Bools[r],
						region: string(regCol.DictBytes[regCol.DictCodes[r]]),
						url:    string(urlCol.DictBytes[urlCol.DictCodes[r]]),
					}
					if tagCol.Valid == nil || tagCol.Valid[r] {
						rc.hasTag = true
						rc.tag = string(tagCol.DictBytes[tagCol.DictCodes[r]])
					}
					gotByDay[dayCol.Int64s[r]] = rc
				}
				mu.Unlock()
				return nil
			},
		)
		if err != nil {
			t.Fatalf("%s: ScanProjectedColumnsParallel: %v", label, err)
		}
		if len(gotByDay) != len(wantByDay) {
			t.Fatalf("%s: rows=%d want %d", label, len(gotByDay), len(wantByDay))
		}
		for day, want := range wantByDay {
			got, ok := gotByDay[day]
			if !ok {
				t.Fatalf("%s: missing day=%d", label, day)
			}
			if got.amount != want.amount || math.Abs(got.score-want.score) > 1e-9 || got.flag != want.flag ||
				got.region != want.region || got.url != want.url || got.hasTag != want.hasTag || got.tag != want.tag {
				t.Fatalf("%s: day=%d got=%+v want=%+v", label, day, got, want)
			}
		}
	}

	// 1. Cold scan populates dictionary & granule caches.
	coldDictDecodes := i5BlockCacheDeltaDictDecodes(func() {
		runFullScan("cold", 4, false)
	})
	if coldDictDecodes == 0 {
		t.Fatalf("expected cold scan to decode dictionaries, got 0")
	}
	afterCold := cache.Stats()
	if afterCold.DictMisses == 0 || afterCold.GranuleMisses == 0 || afterCold.ActiveEntries == 0 || afterCold.UsedBytes == 0 {
		t.Fatalf("cold scan did not populate block cache: %+v", afterCold)
	}

	// 2. Hot scan must perform ZERO dictionary section decodes and hit both dict + granule caches!
	hotDictDecodes := i5BlockCacheDeltaDictDecodes(func() {
		runFullScan("hot", 4, false)
		runFullScan("hot_flat_only", 4, true)
	})
	if hotDictDecodes != 0 {
		t.Fatalf("hot scan performed %d dictionary decodes, want 0", hotDictDecodes)
	}
	afterHot := cache.Stats()
	if afterHot.DictMisses != afterCold.DictMisses {
		t.Fatalf("hot scan had %d dict misses, want 0", afterHot.DictMisses-afterCold.DictMisses)
	}
	if afterHot.GranuleMisses != afterCold.GranuleMisses {
		t.Fatalf("hot scan had %d granule misses, want 0", afterHot.GranuleMisses-afterCold.GranuleMisses)
	}
	if afterHot.DictHits <= afterCold.DictHits || afterHot.GranuleHits <= afterCold.GranuleHits {
		t.Fatalf("hot scan did not record dict+granule hits: before=%+v after=%+v", afterCold, afterHot)
	}

	// 3. Filtered scan with ZonePredicates (numeric + string) must match expected rows.
	wantFiltered := 0
	for _, r := range allRows {
		if r.day >= 200000 && r.day < 300000 && r.region == "eu-west" {
			wantFiltered++
		}
	}
	var gotFiltered int
	var filtMu sync.Mutex
	_, err := col.ScanProjectedColumnsParallel(
		context.Background(),
		[]string{"day", "region", "amount"},
		ColumnarBatchScanOptions{
			Workers: 4,
			ZonePredicates: []ColumnZonePredicate{
				{Column: "day", Op: ColumnZoneOpGte, IntVal: 200000},
				{Column: "day", Op: ColumnZoneOpLt, IntVal: 300000},
				{Column: "region", Op: ColumnZoneOpEq, IsString: true, StrVal: "eu-west"},
			},
		},
		func(_ int, batch *ProjectedColumnBatch) error {
			dayCol := batch.Columns[0]
			regCol := batch.Columns[1]
			local := 0
			for r := 0; r < batch.Rows; r++ {
				if dayCol.Int64s[r] >= 200000 && dayCol.Int64s[r] < 300000 && string(regCol.DictBytes[regCol.DictCodes[r]]) == "eu-west" {
					local++
				}
			}
			filtMu.Lock()
			gotFiltered += local
			filtMu.Unlock()
			return nil
		},
	)
	if err != nil {
		t.Fatalf("filtered scan: %v", err)
	}
	if gotFiltered != wantFiltered {
		t.Fatalf("filtered count=%d want %d", gotFiltered, wantFiltered)
	}

	// 4. InvalidateRoot clears cache; subsequent scan re-decodes cleanly with full parity.
	if removed := cache.InvalidateRoot(col.db.ColumnAssetRootDir()); removed == 0 {
		t.Fatalf("InvalidateRoot removed 0 entries, want >0")
	}
	if st := cache.Stats(); st.ActiveEntries != 0 || st.UsedBytes != 0 {
		t.Fatalf("after InvalidateRoot stats=%+v want 0 entries and 0 bytes", st)
	}
	rewarmDictDecodes := i5BlockCacheDeltaDictDecodes(func() {
		runFullScan("rewarm", 4, false)
	})
	if rewarmDictDecodes == 0 {
		t.Fatalf("expected rewarm scan after InvalidateRoot to decode dictionaries")
	}

	// 5. Cache-disabled parity check.
	restoreDisabled := setGlobalColumnBlockCacheForTest(newColumnBlockCache(0))
	runFullScan("disabled", 4, false)
	restoreDisabled()
}

func TestColumnBlockCache_V1MonolithicAndV2PerColumnDictCompatibility(t *testing.T) {
	fields := []TypedStorageField{
		{Name: "k", Path: "k", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "region", Path: "region", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "url", Path: "url", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
	}
	adapterOpts := typedColumnAdapterOptions{
		Fields:        fields,
		SchemaVersion: 1,
		DictionaryModes: map[string]typedColumnAdapterDictionaryMode{
			"region": {ValuesByCode: true, Forward: true},
			"url":    {ValuesByCode: true},
		},
	}
	rows := make([]typedColumnAdapterRow, 128)
	for i := range rows {
		rows[i] = typedColumnAdapterRow{
			PrimaryID: int64(i),
			Values: map[string]columnDeclaredValue{
				"k":      {Type: ColumnStoreValueInt64, Present: true, Int64: int64(i * 10)},
				"region": {Type: ColumnStoreValueString, Present: true, String: fmt.Sprintf("r-%d", i%5)},
				"url":    {Type: ColumnStoreValueString, Present: true, String: fmt.Sprintf("https://example.test/v/%d", i%19)},
			},
		}
	}
	builtPart, err := buildTypedColumnAdapterPart(adapterOpts, rows)
	if err != nil {
		t.Fatalf("buildTypedColumnAdapterPart: %v", err)
	}

	for _, tc := range []struct {
		name   string
		perCol bool
	}{
		{name: "v1_monolithic_dict", perCol: false},
		{name: "v2_per_column_dict", perCol: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			imgOpts := builtPart.imageOptions()
			imgOpts.SectionCompression = typedcolumn.CompressionZSTD
			imgOpts.PerColumnDictionaryBlocks = tc.perCol
			img, err := typedcolumn.BuildColumnPartImage(builtPart.Part, imgOpts)
			if err != nil {
				t.Fatalf("BuildColumnPartImage(%s): %v", tc.name, err)
			}

			cache := newColumnBlockCache(16 << 20)
			pk := i5BlockCachePartKey("/tmp/v1v2", tc.name, 7, 0)

			// Cold decode populates per-column cached dictionaries.
			parsed1, err := typedColumnAdapterParseProjectedPartMetadata(adapterOpts, img.Bytes, false)
			if err != nil {
				t.Fatalf("parse1: %v", err)
			}
			coldDecodes := i5BlockCacheDeltaDictDecodes(func() {
				if err := typedColumnAdapterDecodeProjectedPartDictionariesCached(&parsed1, adapterOpts, cache, pk, true); err != nil {
					t.Fatalf("decode1: %v", err)
				}
			})
			if coldDecodes != 1 {
				t.Fatalf("coldDecodes=%d want 1", coldDecodes)
			}

			// Hot decode must perform ZERO dictionary section decodes and return identical dicts.
			parsed2, err := typedColumnAdapterParseProjectedPartMetadata(adapterOpts, img.Bytes, false)
			if err != nil {
				t.Fatalf("parse2: %v", err)
			}
			hotDecodes := i5BlockCacheDeltaDictDecodes(func() {
				if err := typedColumnAdapterDecodeProjectedPartDictionariesCached(&parsed2, adapterOpts, cache, pk, true); err != nil {
					t.Fatalf("decode2: %v", err)
				}
			})
			if hotDecodes != 0 {
				t.Fatalf("hotDecodes=%d want 0", hotDecodes)
			}

			reg1, _ := parsed1.part.columnByName("region")
			reg2, _ := parsed2.part.columnByName("region")
			if reg1.cachedProjectedDict.count() != reg2.cachedProjectedDict.count() || reg2.cachedProjectedDict.count() != 5 {
				t.Fatalf("region dict len mismatch: cold=%d hot=%d", reg1.cachedProjectedDict.count(), reg2.cachedProjectedDict.count())
			}
			for i := 0; i < reg1.cachedProjectedDict.count(); i++ {
				v1, _ := reg1.cachedProjectedDict.valueAt(i)
				v2, _ := reg2.cachedProjectedDict.valueAt(i)
				if v1 != v2 {
					t.Fatalf("region dict[%d] cold=%q hot=%q", i, v1, v2)
				}
			}
			if reg2.Dictionary["r-3"] != reg1.Dictionary["r-3"] {
				t.Fatalf("region forward dict mismatch")
			}

			url1, _ := parsed1.part.columnByName("url")
			url2, _ := parsed2.part.columnByName("url")
			if url1.cachedProjectedDict.count() != url2.cachedProjectedDict.count() || url2.cachedProjectedDict.count() != 19 {
				t.Fatalf("url dict len mismatch: cold=%d hot=%d", url1.cachedProjectedDict.count(), url2.cachedProjectedDict.count())
			}
			if url2.cachedProjectedDict == nil || len(url2.cachedProjectedDict.dictOffsets) != 20 {
				t.Fatalf("expected pointer-free flat cachedProjectedDict with 20 offsets")
			}
		})
	}
}

func TestColumnBlockCache_ConcurrentProjectedScansRace(t *testing.T) {
	col, allRows := i5BlockCacheOpenCollection(t, "i5_concurrent_scans_race", 4, 200)
	cache := newColumnBlockCache(32 << 20)
	restore := setGlobalColumnBlockCacheForTest(cache)
	t.Cleanup(restore)

	var wantSumAmount int64
	for _, r := range allRows {
		wantSumAmount += r.amount
	}

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for iter := 0; iter < 5; iter++ {
				var sum int64
				var mu sync.Mutex
				_, err := col.ScanProjectedColumnsParallel(
					context.Background(),
					[]string{"day", "amount", "score", "flag", "region", "url"},
					ColumnarBatchScanOptions{Workers: 4},
					func(_ int, batch *ProjectedColumnBatch) error {
						amt := batch.Columns[1].Int64s
						reg := batch.Columns[4]
						url := batch.Columns[5]
						var local int64
						for r := 0; r < batch.Rows; r++ {
							local += amt[r]
							_ = reg.DictBytes[reg.DictCodes[r]]
							_ = url.DictBytes[url.DictCodes[r]]
						}
						mu.Lock()
						sum += local
						mu.Unlock()
						return nil
					},
				)
				if err != nil {
					t.Errorf("goroutine %d iter %d: %v", id, iter, err)
					return
				}
				if sum != wantSumAmount {
					t.Errorf("goroutine %d iter %d: sum=%d want %d", id, iter, sum, wantSumAmount)
					return
				}
			}
		}(g)
	}
	wg.Wait()
}

func BenchmarkColumnBlockCache_ProjectedScan_ColdVsHot(b *testing.B) {
	col, _ := i5BlockCacheOpenCollection(b, "i5_bench_cold_vs_hot", 4, 4096)
	cols := []string{"day", "amount", "score", "flag", "region", "url"}

	runScan := func(b *testing.B) {
		b.Helper()
		_, err := col.ScanProjectedColumnsParallel(
			context.Background(),
			cols,
			ColumnarBatchScanOptions{Workers: 4},
			func(_ int, batch *ProjectedColumnBatch) error {
				var acc int64
				amt := batch.Columns[1].Int64s
				reg := batch.Columns[4]
				url := batch.Columns[5]
				for r := 0; r < batch.Rows; r++ {
					acc += amt[r] + int64(len(reg.DictBytes[reg.DictCodes[r]])) + int64(len(url.DictBytes[url.DictCodes[r]]))
				}
				_ = acc
				return nil
			},
		)
		if err != nil {
			b.Fatalf("ScanProjectedColumnsParallel: %v", err)
		}
	}

	b.Run("Cold_CacheDisabled", func(b *testing.B) {
		restore := setGlobalColumnBlockCacheForTest(newColumnBlockCache(0))
		defer restore()
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			runScan(b)
		}
	})

	b.Run("Hot_CacheEnabled", func(b *testing.B) {
		cache := newColumnBlockCache(128 << 20)
		restore := setGlobalColumnBlockCacheForTest(cache)
		defer restore()
		// Warm the cache once before timing.
		runScan(b)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			runScan(b)
		}
	})
}

func TestColumnBlockCache_ZeroCopyFlatDictAndInMemoryForwardUpgrade(t *testing.T) {
	fields := []TypedStorageField{
		{Name: "k", Path: "k", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "url", Path: "url", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
	}
	baseOpts := typedColumnAdapterOptions{
		Fields:        fields,
		SchemaVersion: 1,
		DictionaryModes: map[string]typedColumnAdapterDictionaryMode{
			"url": {ValuesByCode: true},
		},
	}
	rows := make([]typedColumnAdapterRow, 256)
	for i := range rows {
		rows[i] = typedColumnAdapterRow{
			PrimaryID: int64(i),
			Values: map[string]columnDeclaredValue{
				"k":   {Type: ColumnStoreValueInt64, Present: true, Int64: int64(i)},
				"url": {Type: ColumnStoreValueString, Present: true, String: fmt.Sprintf("https://host.example/path/%04d", i%64)},
			},
		}
	}
	builtPart, err := buildTypedColumnAdapterPart(baseOpts, rows)
	if err != nil {
		t.Fatalf("buildTypedColumnAdapterPart: %v", err)
	}
	imgOpts := builtPart.imageOptions()
	imgOpts.SectionCompression = typedcolumn.CompressionZSTD
	imgOpts.PerColumnDictionaryBlocks = true
	img, err := typedcolumn.BuildColumnPartImage(builtPart.Part, imgOpts)
	if err != nil {
		t.Fatalf("BuildColumnPartImage: %v", err)
	}

	cache := newColumnBlockCache(16 << 20)
	pk := i5BlockCachePartKey("/tmp/flat_upgrade", "ns", 3, 0)

	// Step 1: cold ValuesByCode decode populates pointer-free flat cache entry.
	parsed1, err := typedColumnAdapterParseProjectedPartMetadata(baseOpts, img.Bytes, false)
	if err != nil {
		t.Fatalf("parse1: %v", err)
	}
	if decodes := i5BlockCacheDeltaDictDecodes(func() {
		if err := typedColumnAdapterDecodeProjectedPartDictionariesCached(&parsed1, baseOpts, cache, pk, true); err != nil {
			t.Fatalf("decode1: %v", err)
		}
	}); decodes != 1 {
		t.Fatalf("cold decodes=%d want 1", decodes)
	}
	url1, _ := parsed1.part.columnByName("url")
	if url1.cachedProjectedDict == nil || url1.cachedProjectedDict.forward != nil {
		t.Fatalf("expected pointer-free flat dict entry without forward map")
	}
	if got := url1.cachedProjectedDict.count(); got != 64 {
		t.Fatalf("flat dict count=%d want 64", got)
	}
	// Verify compact byte accounting: arena + offsets + 128 overhead (much smaller than legacy []string + [][]byte + 2x arena).
	wantApprox := columnBlockCacheEntryOverheadBytes + int64(len(url1.cachedProjectedDict.dictArena)) + int64(len(url1.cachedProjectedDict.dictOffsets))*4
	if url1.cachedProjectedDict.approxBytes != wantApprox {
		t.Fatalf("approxBytes=%d want %d", url1.cachedProjectedDict.approxBytes, wantApprox)
	}

	// Step 2: subsequent query requesting ValuesByCode|Forward upgrades in memory with ZERO section decodes.
	fwdOpts := baseOpts
	fwdOpts.DictionaryModes = map[string]typedColumnAdapterDictionaryMode{
		"url": {ValuesByCode: true, Forward: true},
	}
	parsed2, err := typedColumnAdapterParseProjectedPartMetadata(fwdOpts, img.Bytes, false)
	if err != nil {
		t.Fatalf("parse2: %v", err)
	}
	if decodes := i5BlockCacheDeltaDictDecodes(func() {
		if err := typedColumnAdapterDecodeProjectedPartDictionariesCached(&parsed2, fwdOpts, cache, pk, true); err != nil {
			t.Fatalf("decode2: %v", err)
		}
	}); decodes != 0 {
		t.Fatalf("in-memory upgrade decodes=%d want 0", decodes)
	}
	url2, _ := parsed2.part.columnByName("url")
	if len(url2.Dictionary) != 64 {
		t.Fatalf("upgraded forward dict len=%d want 64", len(url2.Dictionary))
	}
	if code, ok := url2.Dictionary["https://host.example/path/0017"]; !ok {
		t.Fatalf("missing expected forward entry")
	} else if got, ok := url2.cachedProjectedDict.valueAt(int(code)); !ok || got != "https://host.example/path/0017" {
		t.Fatalf("round-trip valueAt(%d)=%q,%v", code, got, ok)
	}
	// Zero-copy check: upgraded entry shares the exact same backing dictArena slice.
	if &url2.cachedProjectedDict.dictArena[0] != &url1.cachedProjectedDict.dictArena[0] {
		t.Fatalf("expected upgraded cached dict to share backing dictArena zero-copy")
	}
}

func TestPartZoneMapFromTypedColumnAdapterPart_CachedHitAndInvalidation(t *testing.T) {
	fields := []TypedStorageField{
		{Name: "day", Path: "day", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "amount", Path: "amount", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "region", Path: "region", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
	}
	adapterOpts := typedColumnAdapterOptions{
		Fields:        fields,
		SchemaVersion: 1,
		DictionaryModes: map[string]typedColumnAdapterDictionaryMode{
			"region": {ValuesByCode: true},
		},
	}
	rows := make([]typedColumnAdapterRow, 256)
	regions := []string{"ap-south", "eu-west", "us-east", "us-west"}
	for i := range rows {
		rows[i] = typedColumnAdapterRow{
			PrimaryID: int64(i),
			Values: map[string]columnDeclaredValue{
				"day":    {Type: ColumnStoreValueInt64, Present: true, Int64: int64(1000 + i)},
				"amount": {Type: ColumnStoreValueInt64, Present: true, Int64: int64(10 + (i % 50))},
				"region": {Type: ColumnStoreValueString, Present: true, String: regions[i%len(regions)]},
			},
		}
	}
	builtPart, err := buildTypedColumnAdapterPart(adapterOpts, rows)
	if err != nil {
		t.Fatalf("buildTypedColumnAdapterPart: %v", err)
	}
	imgOpts := builtPart.imageOptions()
	imgOpts.PerColumnDictionaryBlocks = true
	img, err := typedcolumn.BuildColumnPartImage(builtPart.Part, imgOpts)
	if err != nil {
		t.Fatalf("BuildColumnPartImage: %v", err)
	}

	rootDir := t.TempDir()
	ref := ColumnAssetRef{
		Namespace: "zone_cache_test",
		FileID:    11,
		Offset:    0,
		Length:    int64(len(img.Bytes)),
		Checksum:  0xabcdef11,
	}
	t.Cleanup(func() {
		globalColumnPartHeaderCache.invalidateRoot(rootDir)
	})

	parsed1, err := typedColumnAdapterParseProjectedPartMetadataCached(adapterOpts, rootDir, ref, img.Bytes, false, true)
	if err != nil {
		t.Fatalf("parse1: %v", err)
	}
	zm1 := PartZoneMapFromTypedColumnAdapterPart(parsed1.part)
	if zm1.RowCount != 256 {
		t.Fatalf("zm1.RowCount=%d want 256", zm1.RowCount)
	}

	// Second fresh parsed part for the same immutable ref must hit cached baseZoneMap.
	parsed2, err := typedColumnAdapterParseProjectedPartMetadataCached(adapterOpts, rootDir, ref, img.Bytes, false, true)
	if err != nil {
		t.Fatalf("parse2: %v", err)
	}
	beforeHits := globalColumnPartHeaderCache.stats().Hits
	zm2 := PartZoneMapFromTypedColumnAdapterPart(parsed2.part)
	afterHits := globalColumnPartHeaderCache.stats().Hits
	if afterHits <= beforeHits {
		t.Fatalf("expected globalColumnPartHeaderCache hit on PartZoneMapFromTypedColumnAdapterPart: before=%d after=%d", beforeHits, afterHits)
	}
	if zm2.RowCount != 256 || zm2.Columns["day"].Min.Int64 != 1000 || zm2.Columns["day"].Max.Int64 != 1255 {
		t.Fatalf("unexpected zm2: %+v", zm2.Columns["day"])
	}

	// Repeat call on same part must allocate 0 bytes.
	allocs := testing.AllocsPerRun(50, func() {
		_ = PartZoneMapFromTypedColumnAdapterPart(parsed2.part)
	})
	if allocs != 0 {
		t.Fatalf("cached PartZoneMapFromTypedColumnAdapterPart allocs=%v want 0", allocs)
	}

	// Evaluate string and integer zone predicates on flat-cached dict without Forward map.
	cache := newColumnBlockCache(8 << 20)
	pk, _ := columnBlockPartKeyForRef(rootDir, ref)
	if err := typedColumnAdapterDecodeProjectedPartDictionariesCached(&parsed2, adapterOpts, cache, pk, true); err != nil {
		t.Fatalf("decode dicts: %v", err)
	}
	if !EvalTypedColumnAdapterPartZoneMap(parsed2.part, []ColumnZonePredicate{
		{Column: "day", Op: ColumnZoneOpGte, IntVal: 1200},
		{Column: "region", Op: ColumnZoneOpEq, IsString: true, StrVal: "us-east"},
	}) {
		t.Fatalf("expected matching int+string predicates to return true")
	}
	if EvalTypedColumnAdapterPartZoneMap(parsed2.part, []ColumnZonePredicate{
		{Column: "region", Op: ColumnZoneOpEq, IsString: true, StrVal: "nonexistent"},
	}) {
		t.Fatalf("expected non-matching string Eq predicate to prune part")
	}
	if EvalTypedColumnAdapterPartZoneMap(parsed2.part, []ColumnZonePredicate{
		{Column: "region", Op: ColumnZoneOpGt, IsString: true, StrVal: "zz-top"},
	}) {
		t.Fatalf("expected non-matching string Gt predicate to prune part")
	}
	if EvalTypedColumnAdapterPartZoneMap(parsed2.part, []ColumnZonePredicate{
		{Column: "region", Op: ColumnZoneOpLike, IsString: true, StrVal: "no-match%"},
	}) {
		t.Fatalf("expected non-matching string Like predicate to prune part")
	}
	if !EvalTypedColumnAdapterPartZoneMap(parsed2.part, []ColumnZonePredicate{
		{Column: "region", Op: ColumnZoneOpLike, IsString: true, StrVal: "us-%"},
	}) {
		t.Fatalf("expected matching string Like predicate to keep part")
	}

	// Segment invalidation must evict the cached baseZoneMap.
	globalColumnPartHeaderCache.invalidateSegment(rootDir, ref.Namespace, ref.FileID)
	hk, _ := columnPartHeaderCacheKeyForRef(rootDir, ref)
	if _, ok := globalColumnPartHeaderCache.getBaseZoneMap(hk); ok {
		t.Fatalf("expected baseZoneMap to be invalidated after invalidateSegment")
	}
}

func BenchmarkPartZoneMapFromTypedColumnAdapterPart_CachedHit(b *testing.B) {
	fields := []TypedStorageField{
		{Name: "day", Path: "day", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "amount", Path: "amount", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "score", Path: "score", ValueType: ColumnStoreValueDouble, Owner: TypedStorageOwnerColumnPart},
		{Name: "region", Path: "region", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
	}
	adapterOpts := typedColumnAdapterOptions{
		Fields:         fields,
		SchemaVersion:  1,
		RowsPerGranule: 64,
	}
	rows := make([]typedColumnAdapterRow, 4096)
	for i := range rows {
		rows[i] = typedColumnAdapterRow{
			PrimaryID: int64(i),
			Values: map[string]columnDeclaredValue{
				"day":    {Type: ColumnStoreValueInt64, Present: true, Int64: int64(i)},
				"amount": {Type: ColumnStoreValueInt64, Present: true, Int64: int64(i * 3)},
				"score":  {Type: ColumnStoreValueDouble, Present: true, Double: float64(i) * 0.5},
				"region": {Type: ColumnStoreValueString, Present: true, String: fmt.Sprintf("r-%02d", i%32)},
			},
		}
	}
	builtPart, err := buildTypedColumnAdapterPart(adapterOpts, rows)
	if err != nil {
		b.Fatalf("buildTypedColumnAdapterPart: %v", err)
	}
	img, err := typedcolumn.BuildColumnPartImage(builtPart.Part, builtPart.imageOptions())
	if err != nil {
		b.Fatalf("BuildColumnPartImage: %v", err)
	}
	rootDir := b.TempDir()
	ref := ColumnAssetRef{
		Namespace: "bench_zm",
		FileID:    1,
		Offset:    0,
		Length:    int64(len(img.Bytes)),
		Checksum:  0x55aa55aa,
	}
	b.Cleanup(func() {
		globalColumnPartHeaderCache.invalidateRoot(rootDir)
	})
	parsed, err := typedColumnAdapterParseProjectedPartMetadataCached(adapterOpts, rootDir, ref, img.Bytes, false, true)
	if err != nil {
		b.Fatalf("parse: %v", err)
	}
	// Warm the header cache.
	_ = PartZoneMapFromTypedColumnAdapterPart(parsed.part)

	b.Run("PartLocalHit", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_ = PartZoneMapFromTypedColumnAdapterPart(parsed.part)
		}
	})
	b.Run("CrossQueryHeaderCacheHit", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			parsed.part.cachedBaseZoneMap = nil
			_ = PartZoneMapFromTypedColumnAdapterPart(parsed.part)
		}
	})
}

func BenchmarkNewColumnBlockCachedDictFromFlat(b *testing.B) {
	const entries = 16384
	vals := make([]string, entries)
	total := 0
	for i := range vals {
		vals[i] = fmt.Sprintf("https://cdn.example.org/assets/v2/region-%02d/item-%06d.html", i%16, i)
		total += len(vals[i])
	}
	arena := make([]byte, 0, total)
	offsets := make([]uint32, entries+1)
	for i, s := range vals {
		offsets[i] = uint32(len(arena))
		arena = append(arena, s...)
	}
	offsets[entries] = uint32(len(arena))

	b.Run("ZeroCopyFlat", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_ = newColumnBlockCachedDictFromFlat(arena, offsets, nil, nil, nil)
		}
	})
	b.Run("FromStringSlice", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_ = newColumnBlockCachedDict(vals, nil, nil)
		}
	})
}

func columnBlockTypeHasPointers(rt reflect.Type) bool {
	switch rt.Kind() {
	case reflect.Pointer, reflect.UnsafePointer, reflect.String, reflect.Slice,
		reflect.Map, reflect.Chan, reflect.Func, reflect.Interface:
		return true
	case reflect.Array:
		return columnBlockTypeHasPointers(rt.Elem())
	case reflect.Struct:
		for i := 0; i < rt.NumField(); i++ {
			if columnBlockTypeHasPointers(rt.Field(i).Type) {
				return true
			}
		}
		return false
	default:
		return false
	}
}

func TestColumnBlockCache_PointerFreeTypesAndIntrusiveArena(t *testing.T) {
	if columnBlockTypeHasPointers(reflect.TypeOf(columnBlockCompactKey{})) {
		t.Fatalf("columnBlockCompactKey must be 100%% pointer-free (noscan)")
	}
	if columnBlockTypeHasPointers(reflect.TypeOf(columnBlockCacheSlot{})) {
		t.Fatalf("columnBlockCacheSlot must be 100%% pointer-free (noscan)")
	}
	dictType := reflect.TypeOf(columnBlockCachedDict{})
	stringSliceType := reflect.TypeOf([]string(nil))
	for i := 0; i < dictType.NumField(); i++ {
		if dictType.Field(i).Type == stringSliceType {
			t.Fatalf("columnBlockCachedDict must not retain []string field %q", dictType.Field(i).Name)
		}
	}

	// Verify intrusive arena slot reuse under heavy eviction and invalidation.
	const maxBytes int64 = 16 << 10 // 16 KiB (single shard)
	cache := newColumnBlockCache(maxBytes)
	pk := i5BlockCachePartKey("/tmp/arena_reuse", "ns", 1, 0)
	for i := 0; i < 400; i++ {
		vals := make([]int64, 128)
		vals[0] = int64(i)
		if !cache.putGranule(pk, "c", int32(i), newColumnBlockCachedInt64Granule(vals, nil, nil)) {
			t.Fatalf("putGranule(%d) failed", i)
		}
		if i%25 == 0 {
			if removed := cache.InvalidateSegment("/tmp/arena_reuse", "ns", 1); removed == 0 {
				t.Fatalf("InvalidateSegment removed no entries after insertion %d", i)
			}
		}
	}
	shard := &cache.shards[0]
	shard.mu.Lock()
	active := len(shard.entries)
	slotCap := len(shard.slots)
	payloadCap := len(shard.payloads)
	// Walk intrusive LRU list forward and backward to verify structural integrity.
	fwdCount := 0
	for idx := shard.head; idx != columnBlockCacheNoIdx; idx = shard.slots[idx].next {
		if !shard.slots[idx].inUse {
			shard.mu.Unlock()
			t.Fatalf("LRU list contains unused slot %d", idx)
		}
		fwdCount++
		if fwdCount > slotCap {
			shard.mu.Unlock()
			t.Fatalf("LRU list cycle detected")
		}
	}
	bwdCount := 0
	for idx := shard.tail; idx != columnBlockCacheNoIdx; idx = shard.slots[idx].prev {
		bwdCount++
		if bwdCount > slotCap {
			shard.mu.Unlock()
			t.Fatalf("LRU reverse list cycle detected")
		}
	}
	shard.mu.Unlock()

	if fwdCount != active || bwdCount != active {
		t.Fatalf("LRU list counts fwd=%d bwd=%d want active=%d", fwdCount, bwdCount, active)
	}
	if slotCap != payloadCap {
		t.Fatalf("slotCap=%d != payloadCap=%d", slotCap, payloadCap)
	}
	// With 16 KiB budget and ~1152-byte granules, active <= ~14; free-list reuse
	// must prevent len(slots) from growing to 400.
	if slotCap > 32 {
		t.Fatalf("arena slots=%d grew unboundedly (expected reuse <= 32 for active=%d)", slotCap, active)
	}
}

func TestColumnBlockCache_LookupDictCode64BitOffsets(t *testing.T) {
	// Construct a sorted flat dictionary using dictOffsets64 (as used for >4 GiB
	// dictionaries) and verify binary-search lookup and zone predicate evaluation.
	arena := []byte("alpha" + "beta" + "gamma")
	offsets64 := []uint64{0, 5, 9, 14}
	cd := &columnBlockCachedDict{
		dictArena:     arena,
		dictOffsets64: offsets64,
		approxBytes:   columnBlockCacheEntryOverheadBytes + int64(len(arena)) + int64(len(offsets64))*8,
	}
	col := typedColumnAdapterColumn{
		cachedProjectedDict: cd,
	}
	for wantCode, wantVal := range []string{"alpha", "beta", "gamma"} {
		code, ok := typedColumnAdapterLookupDictCode(col, wantVal)
		if !ok || code != int64(wantCode) {
			t.Fatalf("lookup(%q)=(%d,%v) want (%d,true)", wantVal, code, ok, wantCode)
		}
	}
	if _, ok := typedColumnAdapterLookupDictCode(col, "missing"); ok {
		t.Fatalf("lookup(missing) unexpectedly succeeded")
	}
	if !evalStringColumnZonePredicate(col, ColumnZonePredicate{Op: ColumnZoneOpEq, IsString: true, StrVal: "beta"}) {
		t.Fatalf("expected Eq(beta) to match")
	}
	if evalStringColumnZonePredicate(col, ColumnZonePredicate{Op: ColumnZoneOpEq, IsString: true, StrVal: "delta"}) {
		t.Fatalf("expected Eq(delta) to prune")
	}
	if !evalStringColumnZonePredicate(col, ColumnZonePredicate{Op: ColumnZoneOpIn, IsString: true, StrSet: []string{"delta", "gamma"}}) {
		t.Fatalf("expected In(delta,gamma) to match")
	}
}

func TestColumnBlockCache_InternerReclamation(t *testing.T) {
	cache := newColumnBlockCache(4 << 20)
	pkA := i5BlockCachePartKey("/tmp/reclaimA", "nsA", 1, 0)
	pkB := i5BlockCachePartKey("/tmp/reclaimB", "nsB", 1, 0)
	g := newColumnBlockCachedInt64Granule([]int64{1, 2, 3}, nil, nil)

	if !cache.putGranule(pkA, "colA", 0, g) || !cache.putGranule(pkB, "colB", 0, g) {
		t.Fatalf("putGranule failed")
	}
	if cache.roots.len() != 2 || cache.namespaces.len() != 2 || cache.cols.len() != 2 {
		t.Fatalf("unexpected interner counts: roots=%d ns=%d cols=%d", cache.roots.len(), cache.namespaces.len(), cache.cols.len())
	}

	// InvalidateNamespace reclaims nsA when no other root uses it.
	if removed := cache.InvalidateNamespace("/tmp/reclaimA", "nsA"); removed != 1 {
		t.Fatalf("InvalidateNamespace removed=%d want 1", removed)
	}
	if cache.namespaces.len() != 1 {
		t.Fatalf("expected nsA to be reclaimed, namespaces.len()=%d", cache.namespaces.len())
	}

	// InvalidateRoot reclaims /tmp/reclaimA.
	cache.InvalidateRoot("/tmp/reclaimA")
	if cache.roots.len() != 1 {
		t.Fatalf("expected /tmp/reclaimA to be reclaimed, roots.len()=%d", cache.roots.len())
	}

	// pruneUnusedInterners reclaims colA (no longer referenced by any active entry).
	cache.pruneUnusedInterners()
	if cache.cols.len() != 1 {
		t.Fatalf("expected colA to be pruned, cols.len()=%d", cache.cols.len())
	}

	// Clear reclaims all remaining interned metadata.
	cache.Clear()
	if cache.roots.len() != 0 || cache.namespaces.len() != 0 || cache.cols.len() != 0 {
		t.Fatalf("expected Clear to reclaim all interners, got roots=%d ns=%d cols=%d", cache.roots.len(), cache.namespaces.len(), cache.cols.len())
	}

	// Regression test: inserting a new column when > columnBlockCacheInternPruneThresh
	// distinct column names have been interned and eviction occurs must preserve the
	// newly admitted entry's interned ID so an immediate getGranule hits.
	const tightBudget int64 = 64 << 10
	tight := newColumnBlockCache(tightBudget)
	pkTight := i5BlockCachePartKey("/tmp/reclaim_evict", "ns", 1, 0)
	for i := 0; i < int(columnBlockCacheInternPruneThresh)+64; i++ {
		colName := fmt.Sprintf("col_%05d", i)
		vals := make([]int64, 64)
		vals[0] = int64(i)
		if !tight.putGranule(pkTight, colName, 0, newColumnBlockCachedInt64Granule(vals, nil, nil)) {
			t.Fatalf("putGranule(%s) failed", colName)
		}
		got, ok := tight.getGranule(pkTight, colName, 0)
		if !ok || got.int64At(0) != int64(i) {
			t.Fatalf("immediate getGranule(%s) missed after eviction/prune: ok=%v", colName, ok)
		}
	}
	if tight.cols.len() >= int(columnBlockCacheInternPruneThresh) {
		t.Fatalf("expected evicted column names to be pruned, cols.len()=%d", tight.cols.len())
	}
}

func BenchmarkColumnBlockCache_GCScanLargeCache(b *testing.B) {
	const numEntries = 50000
	cache := newColumnBlockCache(256 << 20)
	pk := i5BlockCachePartKey("/tmp/gc_bench", "ns", 1, 0)
	for i := 0; i < numEntries; i++ {
		vals := make([]int64, 64)
		vals[0] = int64(i)
		if !cache.putGranule(pk, "c", int32(i), newColumnBlockCachedInt64Granule(vals, nil, nil)) {
			b.Fatalf("putGranule(%d) failed", i)
		}
	}
	runtime.GC()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		runtime.GC()
	}
	b.StopTimer()
	if st := cache.Stats(); st.ActiveEntries != numEntries {
		b.Fatalf("ActiveEntries=%d want %d", st.ActiveEntries, numEntries)
	}
	cache.Close()
}

func BenchmarkColumnBlockCache_DecodeProjectedBatchHot(b *testing.B) {
	fields := []TypedStorageField{
		{Name: "day", Path: "day", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "amount", Path: "amount", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "url", Path: "url", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
	}
	adapterOpts := typedColumnAdapterOptions{
		Fields:         fields,
		SchemaVersion:  1,
		RowsPerGranule: 1024,
		DictionaryModes: map[string]typedColumnAdapterDictionaryMode{
			"url": {ValuesByCode: true},
		},
	}
	rows := make([]typedColumnAdapterRow, 8192)
	for i := range rows {
		rows[i] = typedColumnAdapterRow{
			PrimaryID: int64(i),
			Values: map[string]columnDeclaredValue{
				"day":    {Type: ColumnStoreValueInt64, Present: true, Int64: int64(100000 + i)},
				"amount": {Type: ColumnStoreValueInt64, Present: true, Int64: int64(i * 7)},
				"url":    {Type: ColumnStoreValueString, Present: true, String: fmt.Sprintf("https://cdn.example.org/p/%05d", i%2048)},
			},
		}
	}
	builtPart, err := buildTypedColumnAdapterPart(adapterOpts, rows)
	if err != nil {
		b.Fatalf("buildTypedColumnAdapterPart: %v", err)
	}
	imgOpts := builtPart.imageOptions()
	imgOpts.PerColumnDictionaryBlocks = true
	img, err := typedcolumn.BuildColumnPartImage(builtPart.Part, imgOpts)
	if err != nil {
		b.Fatalf("BuildColumnPartImage: %v", err)
	}

	cache := newColumnBlockCache(64 << 20)
	pk := i5BlockCachePartKey("/tmp/decode_hot_bench", "ns", 1, 0)
	parsed, err := typedColumnAdapterParseProjectedPartMetadata(adapterOpts, img.Bytes, false)
	if err != nil {
		b.Fatalf("parse: %v", err)
	}
	if err := typedColumnAdapterDecodeProjectedPartDictionariesCached(&parsed, adapterOpts, cache, pk, true); err != nil {
		b.Fatalf("decode dicts: %v", err)
	}

	names := []string{"day", "amount", "url"}
	scanDst := make(map[string][]int64, len(names))
	var scanColNames []string
	var scratch typedColumnProjectedBatchScratch
	batch := ProjectedColumnBatch{
		Rows:     parsed.rowCount,
		Granules: parsed.granuleCount,
		Columns:  make([]ProjectedColumnSlice, len(names)),
	}
	// Warm granules.
	if _, _, err := typedColumnAdapterDecodeProjectedBatchWithCache(parsed.part, names, fields, scanDst, &scanColNames, nil, &batch, cache, pk, true, &scratch); err != nil {
		b.Fatalf("warm decode: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		batch.Rows = parsed.rowCount
		if _, _, err := typedColumnAdapterDecodeProjectedBatchWithCache(parsed.part, names, fields, scanDst, &scanColNames, nil, &batch, cache, pk, true, &scratch); err != nil {
			b.Fatalf("decode: %v", err)
		}
	}
}

func BenchmarkColumnBlockCache_DecodeProjectedBatchHotFlatDictModes(b *testing.B) {
	fields := []TypedStorageField{
		{Name: "day", Path: "day", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "amount", Path: "amount", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "url", Path: "url", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
	}
	adapterOpts := typedColumnAdapterOptions{
		Fields:         fields,
		SchemaVersion:  1,
		RowsPerGranule: 1024,
		DictionaryModes: map[string]typedColumnAdapterDictionaryMode{
			"url": {ValuesByCode: true},
		},
	}
	rows := make([]typedColumnAdapterRow, 8192)
	for i := range rows {
		rows[i] = typedColumnAdapterRow{
			PrimaryID: int64(i),
			Values: map[string]columnDeclaredValue{
				"day":    {Type: ColumnStoreValueInt64, Present: true, Int64: int64(100000 + i)},
				"amount": {Type: ColumnStoreValueInt64, Present: true, Int64: int64(i * 7)},
				"url":    {Type: ColumnStoreValueString, Present: true, String: fmt.Sprintf("https://cdn.example.org/p/%05d", i%2048)},
			},
		}
	}
	builtPart, err := buildTypedColumnAdapterPart(adapterOpts, rows)
	if err != nil {
		b.Fatalf("buildTypedColumnAdapterPart: %v", err)
	}
	imgOpts := builtPart.imageOptions()
	imgOpts.PerColumnDictionaryBlocks = true
	img, err := typedcolumn.BuildColumnPartImage(builtPart.Part, imgOpts)
	if err != nil {
		b.Fatalf("BuildColumnPartImage: %v", err)
	}

	cache := newColumnBlockCache(64 << 20)
	defer cache.Close()
	pk := i5BlockCachePartKey("/tmp/decode_hot_flat_bench", "ns", 1, 0)
	parsed, err := typedColumnAdapterParseProjectedPartMetadata(adapterOpts, img.Bytes, false)
	if err != nil {
		b.Fatalf("parse: %v", err)
	}
	if err := typedColumnAdapterDecodeProjectedPartDictionariesCached(&parsed, adapterOpts, cache, pk, true); err != nil {
		b.Fatalf("decode dicts: %v", err)
	}

	names := []string{"day", "amount", "url"}
	scanDst := make(map[string][]int64, len(names))
	var scanColNames []string
	var scratch typedColumnProjectedBatchScratch
	batch := ProjectedColumnBatch{
		Rows:     parsed.rowCount,
		Granules: parsed.granuleCount,
		Columns:  make([]ProjectedColumnSlice, len(names)),
	}
	if _, _, err := typedColumnAdapterDecodeProjectedBatchWithCache(parsed.part, names, fields, scanDst, &scanColNames, nil, &batch, cache, pk, true, &scratch); err != nil {
		b.Fatalf("warm decode: %v", err)
	}

	b.Run("SkipStringDict", func(b *testing.B) {
		scratch.skipStringDict = true
		scratch.skipDictBytes = false
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			batch.Rows = parsed.rowCount
			if _, _, err := typedColumnAdapterDecodeProjectedBatchWithCache(parsed.part, names, fields, scanDst, &scanColNames, nil, &batch, cache, pk, true, &scratch); err != nil {
				b.Fatalf("decode: %v", err)
			}
		}
	})

	b.Run("FlatDictOnly", func(b *testing.B) {
		scratch.skipStringDict = true
		scratch.skipDictBytes = true
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			batch.Rows = parsed.rowCount
			if _, _, err := typedColumnAdapterDecodeProjectedBatchWithCache(parsed.part, names, fields, scanDst, &scanColNames, nil, &batch, cache, pk, true, &scratch); err != nil {
				b.Fatalf("decode: %v", err)
			}
			if !batch.Columns[2].DictAllASCII || batch.Columns[2].Dict != nil || batch.Columns[2].DictBytes != nil {
				b.Fatalf("unexpected flat dict state: allASCII=%v dict=%v dictBytes=%v", batch.Columns[2].DictAllASCII, len(batch.Columns[2].Dict), len(batch.Columns[2].DictBytes))
			}
		}
	})
}

func TestColumnBlockCache_HashPartPrefixParity(t *testing.T) {
	for i := uint32(1); i <= 16; i++ {
		k := columnBlockCompactKey{
			part: columnBlockCompactPartKey{
				rootID:           i,
				namespaceID:      i * 3,
				fileID:           i * 7,
				verifiedChecksum: 0xdead0000 | i,
				offset:           int64(i) * 4096,
				length:           int64(i) * 8192,
			},
			colID:      i * 11,
			granuleIdx: int32(i - 1),
			kind:       columnBlockCacheKindGranule,
			dictMode:   0,
		}
		got := hashColumnBlockCompactKeyWithPartPrefix(hashColumnBlockPartPrefix(k.part), k)
		want := hashColumnBlockCompactKey(k)
		if got != want {
			t.Fatalf("i=%d hash mismatch: got=%x want=%x", i, got, want)
		}
	}
}

func TestColumnBlockCache_DictAllASCIIAndFlatOnlyDecode(t *testing.T) {
	fields := []TypedStorageField{
		{Name: "id", Path: "id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "ascii_col", Path: "ascii_col", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "utf8_2", Path: "utf8_2", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "utf8_3", Path: "utf8_3", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "utf8_4", Path: "utf8_4", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
	}
	adapterOpts := typedColumnAdapterOptions{
		Fields:         fields,
		SchemaVersion:  1,
		RowsPerGranule: 32,
		DictionaryModes: map[string]typedColumnAdapterDictionaryMode{
			"ascii_col": {ValuesByCode: true},
			"utf8_2":    {ValuesByCode: true},
			"utf8_3":    {ValuesByCode: true},
			"utf8_4":    {ValuesByCode: true},
		},
	}
	rows := make([]typedColumnAdapterRow, 96)
	for i := range rows {
		rows[i] = typedColumnAdapterRow{
			PrimaryID: int64(i),
			Values: map[string]columnDeclaredValue{
				"id":        {Type: ColumnStoreValueInt64, Present: true, Int64: int64(i)},
				"ascii_col": {Type: ColumnStoreValueString, Present: true, String: fmt.Sprintf("https://example.org/item/%03d", i%16)},
				"utf8_2":    {Type: ColumnStoreValueString, Present: true, String: fmt.Sprintf("café-%02d", i%8)},
				"utf8_3":    {Type: ColumnStoreValueString, Present: true, String: fmt.Sprintf("日本語-%02d", i%8)},
				"utf8_4":    {Type: ColumnStoreValueString, Present: true, String: fmt.Sprintf("rocket-🚀-%02d", i%8)},
			},
		}
	}
	builtPart, err := buildTypedColumnAdapterPart(adapterOpts, rows)
	if err != nil {
		t.Fatalf("buildTypedColumnAdapterPart: %v", err)
	}
	names := []string{"id", "ascii_col", "utf8_2", "utf8_3", "utf8_4"}
	wantASCII := []bool{false, true, false, false, false}

	for _, perCol := range []bool{false, true} {
		imgOpts := builtPart.imageOptions()
		imgOpts.PerColumnDictionaryBlocks = perCol
		img, err := typedcolumn.BuildColumnPartImage(builtPart.Part, imgOpts)
		if err != nil {
			t.Fatalf("BuildColumnPartImage(perCol=%v): %v", perCol, err)
		}

		for _, useCache := range []bool{false, true} {
			cache := newColumnBlockCache(16 << 20)
			defer cache.Close()
			pk := i5BlockCachePartKey("/tmp/all_ascii_test", "ns", 1, 0)

			// Pass 0: cache miss (or uncached), Pass 1: cache hit (when useCache=true).
			for pass := 0; pass < 2; pass++ {
				for _, mode := range []struct {
					name          string
					skipStr       bool
					skipDictBytes bool
				}{
					{name: "full", skipStr: false, skipDictBytes: false},
					{name: "skip_str", skipStr: true, skipDictBytes: false},
					{name: "skip_bytes", skipStr: false, skipDictBytes: true},
					{name: "flat_only", skipStr: true, skipDictBytes: true},
				} {
					parsed, err := typedColumnAdapterParseProjectedPartMetadata(adapterOpts, img.Bytes, false)
					if err != nil {
						t.Fatalf("parse: %v", err)
					}
					if err := typedColumnAdapterDecodeProjectedPartDictionariesCached(&parsed, adapterOpts, cache, pk, useCache); err != nil {
						t.Fatalf("decode dicts: %v", err)
					}
					var scratch typedColumnProjectedBatchScratch
					scratch.skipStringDict = mode.skipStr
					scratch.skipDictBytes = mode.skipDictBytes
					scanDst := make(map[string][]int64, len(names))
					var scanColNames []string
					batch := ProjectedColumnBatch{
						Rows:     parsed.rowCount,
						Granules: parsed.granuleCount,
						Columns:  make([]ProjectedColumnSlice, len(names)),
					}
					if _, _, err := typedColumnAdapterDecodeProjectedBatchWithCache(parsed.part, names, fields, scanDst, &scanColNames, nil, &batch, cache, pk, useCache, &scratch); err != nil {
						t.Fatalf("decode batch (perCol=%v cache=%v pass=%d mode=%s): %v", perCol, useCache, pass, mode.name, err)
					}
					for ci := 1; ci < len(names); ci++ {
						col := batch.Columns[ci]
						if col.DictAllASCII != wantASCII[ci] {
							t.Fatalf("perCol=%v cache=%v pass=%d mode=%s col=%s: DictAllASCII=%v want %v",
								perCol, useCache, pass, mode.name, names[ci], col.DictAllASCII, wantASCII[ci])
						}
						if len(col.DictOffsets) < 2 || len(col.DictArena) == 0 {
							t.Fatalf("perCol=%v cache=%v pass=%d mode=%s col=%s: expected flat DictArena+DictOffsets",
								perCol, useCache, pass, mode.name, names[ci])
						}
						if mode.skipStr && col.Dict != nil {
							t.Fatalf("mode=%s col=%s: expected Dict nil", mode.name, names[ci])
						}
						if !mode.skipStr && len(col.Dict) != len(col.DictOffsets)-1 {
							t.Fatalf("mode=%s col=%s: Dict len=%d want %d", mode.name, names[ci], len(col.Dict), len(col.DictOffsets)-1)
						}
						if mode.skipDictBytes && col.DictBytes != nil {
							t.Fatalf("mode=%s col=%s: expected DictBytes nil", mode.name, names[ci])
						}
						if !mode.skipDictBytes && len(col.DictBytes) != len(col.DictOffsets)-1 {
							t.Fatalf("mode=%s col=%s: DictBytes len=%d want %d", mode.name, names[ci], len(col.DictBytes), len(col.DictOffsets)-1)
						}
					}
				}
			}
		}
	}
}

func TestColumnBlockCache_RespectsMaxBytesAfterWideScan(t *testing.T) {
	const (
		maxBytes     int64 = 64 << 20  // 64 MiB cap
		totalScanned int64 = 208 << 20 // >200 MiB of wide columns
	)
	cache := newColumnBlockCache(maxBytes)
	defer cache.Close()

	// Warm baseline heap after GC.
	runtime.GC()
	runtime.GC()
	var msBefore runtime.MemStats
	runtime.ReadMemStats(&msBefore)

	// Admit >200 MiB of wide flat dictionaries whose backing arrays have
	// 4x capacity slack (simulating reused/oversized decode buffers) plus
	// wide int64 granules across multiple parts and columns.
	const (
		entriesPerDict = 16384
		valLen         = 128 // 2 MiB len per dict, 8 MiB cap when 4x slack
		parts          = 104 // 104 * 2 MiB = 208 MiB logical (> 3x maxBytes)
	)
	basePayload := bytes.Repeat([]byte("https://example.com/wide/segment/"), 4)[:valLen]
	for p := 0; p < parts; p++ {
		pk := i5BlockCachePartKey("/tmp/wide_scan_cap", "ns", uint32(p+1), 0)
		// Allocate backing slice with 4x slack to expose any len()-vs-cap() undercount.
		arena := make([]byte, 0, entriesPerDict*valLen*4)
		offsets := make([]uint32, entriesPerDict+1)
		for i := 0; i < entriesPerDict; i++ {
			offsets[i] = uint32(len(arena))
			arena = append(arena, basePayload...)
		}
		offsets[entriesPerDict] = uint32(len(arena))
		colName := fmt.Sprintf("wide_col_%d", p%4)
		dict := newColumnBlockCachedDictFromFlatWithASCII(arena, offsets, true, nil, nil, nil)
		cache.putDict(pk, colName, columnBlockDictModeValuesByCode, dict)

		// Verify strict accounting invariant after every admission.
		if st := cache.Stats(); st.UsedBytes < 0 || st.UsedBytes > maxBytes {
			t.Fatalf("part %d: UsedBytes=%d exceeded maxBytes=%d", p, st.UsedBytes, maxBytes)
		}

		// Also admit a wide int64 granule (512 KiB) for the same part.
		vals := make([]int64, 65536)
		vals[0] = int64(1)<<40 | int64(p)
		g := newColumnBlockCachedInt64Granule(vals, nil, nil)
		cache.putGranule(pk, "wide_i64", 0, g)
		if st := cache.Stats(); st.UsedBytes < 0 || st.UsedBytes > maxBytes {
			t.Fatalf("part %d (granule): UsedBytes=%d exceeded maxBytes=%d", p, st.UsedBytes, maxBytes)
		}
	}

	// Also exercise lazy XXH3 hash attachment on a resident dict.
	st := cache.Stats()
	if st.UsedBytes < 0 || st.UsedBytes > maxBytes {
		t.Fatalf("final UsedBytes=%d outside [0, %d]", st.UsedBytes, maxBytes)
	}
	if int64(parts*entriesPerDict*valLen) <= totalScanned-1 {
		t.Fatalf("test bug: scanned bytes did not exceed 200 MiB")
	}

	// Force two GCs so both current objects and sync.Pool victims settle.
	runtime.GC()
	runtime.GC()
	var msAfter runtime.MemStats
	runtime.ReadMemStats(&msAfter)

	var retained int64
	if msAfter.HeapAlloc > msBefore.HeapAlloc {
		retained = int64(msAfter.HeapAlloc - msBefore.HeapAlloc)
	}
	// Allow headroom for shard maps/Go heap overhead, but reject >1.5x cap retention
	// (e.g. 4x slack backing arrays would retain ~256 MiB instead of <= 64 MiB).
	const maxAllowedRetained = maxBytes + (maxBytes >> 1) // 96 MiB for 64 MiB cap
	t.Logf("maxBytes=%d MiB usedBytes=%d MiB active=%d evictions=%d thrashSkipped=%d retainedHeap=%d MiB",
		maxBytes>>20, st.UsedBytes>>20, st.ActiveEntries, st.Evictions, st.ThrashSkipped, retained>>20)
	if retained > maxAllowedRetained {
		t.Fatalf("live heap retained %d MiB > allowed %d MiB (maxBytes=%d MiB, usedBytes=%d MiB)",
			retained>>20, maxAllowedRetained>>20, maxBytes>>20, st.UsedBytes>>20)
	}
}

func TestColumnBlockCache_SkipsXXH3HashesForNonResidentOrRejectedDict(t *testing.T) {
	vals := make([]string, 4096)
	for i := range vals {
		vals[i] = fmt.Sprintf("https://example.org/nonresident/item-%06d/path", i)
	}

	cache := newColumnBlockCache(4 << 20)
	defer cache.Close()

	// Seed a hot resident dict that must NOT be evicted by a non-resident hash call.
	hotPK := i5BlockCachePartKey("/tmp/skip_xxh3", "ns", 1, 0)
	hotDict := newColumnBlockCachedDictFromFlat(nil, nil, vals[:512], nil, nil)
	if !cache.putDict(hotPK, "hot_col", columnBlockDictModeValuesByCode, hotDict) {
		t.Fatalf("expected hot dict to be admitted")
	}
	evictsBefore := cache.Stats().Evictions

	// Case 1: Dict never admitted (non-resident in enabled cache).
	missPK := i5BlockCachePartKey("/tmp/skip_xxh3", "ns", 2, 0)
	missDict := newColumnBlockCachedDictFromFlat(nil, nil, vals, nil, nil)
	cpMiss := cache.internPartKey(missPK)
	cidMiss := cache.internCol("title")
	if got := cache.getOrBuildDictXXH3HashesCompact(cpMiss, cidMiss, missDict); got != nil {
		t.Fatalf("expected nil DictHashes for non-resident dict, got len=%d", len(got))
	}
	if missDict.xxh3Hashes.Load() != nil {
		t.Fatalf("non-resident dict unexpectedly attached xxh3Hashes")
	}

	// Case 2: Dict explicitly marked cacheRejected (e.g. thrashSkipped/oversize).
	rejectedDict := newColumnBlockCachedDictFromFlat(nil, nil, vals, nil, nil)
	rejectedDict.cacheRejected.Store(true)
	if got := cache.getOrBuildDictXXH3HashesCompact(cpMiss, cidMiss, rejectedDict); got != nil {
		t.Fatalf("expected nil DictHashes for cacheRejected dict, got len=%d", len(got))
	}
	if rejectedDict.xxh3Hashes.Load() != nil {
		t.Fatalf("cacheRejected dict unexpectedly attached xxh3Hashes")
	}

	// Case 3: populateProjectedDictSlicesWithOptions skips uncached hash build
	// when cachedProjectedDict.cacheRejected is true.
	_, _, _, _, _, _, _, _, _, gotHashes, ok := populateProjectedDictSlicesWithOptions(
		typedColumnAdapterColumn{cachedProjectedDict: rejectedDict},
		ProjectedColumnSlice{},
		true, true, false, true,
	)
	if !ok || gotHashes != nil {
		t.Fatalf("populateProjectedDictSlicesWithOptions: ok=%v gotHashesLen=%d want ok=true,nil", ok, len(gotHashes))
	}

	// Case 4: Dict hash table exceeds cache.maxBytes -> nil without allocation.
	tinyCache := newColumnBlockCache(4096)
	defer tinyCache.Close()
	if got := tinyCache.getOrBuildDictXXH3HashesCompact(cpMiss, cidMiss, missDict); got != nil {
		t.Fatalf("expected nil DictHashes when hash table exceeds maxBytes, got len=%d", len(got))
	}

	if got := cache.Stats().Evictions; got != evictsBefore {
		t.Fatalf("non-resident dict hash lookup triggered spurious evictions: before=%d after=%d", evictsBefore, got)
	}
	if _, ok := cache.getDict(hotPK, "hot_col", columnBlockDictModeValuesByCode); !ok {
		t.Fatalf("hot resident dict disappeared after non-resident hash lookups")
	}

	// Verify resident dict still computes, caches, and reuses XXH3 hashes.
	cpHot := cache.internPartKey(hotPK)
	cidHot := cache.internCol("hot_col")
	hotHashes := cache.getOrBuildDictXXH3HashesCompact(cpHot, cidHot, hotDict)
	if len(hotHashes) != 512 {
		t.Fatalf("hot resident dict hashes len=%d want 512", len(hotHashes))
	}
	if hotDict.xxh3Hashes.Load() == nil {
		t.Fatalf("hot resident dict failed to attach xxh3Hashes")
	}
}

func BenchmarkColumnBlockCache_NonResidentDictXXH3Hashes(b *testing.B) {
	vals := make([]string, 32768)
	for i := range vals {
		vals[i] = fmt.Sprintf("https://news.example.org/article/%06d/title-google-search-phrase", i)
	}
	cache := newColumnBlockCache(64 << 20)
	defer cache.Close()
	pk := i5BlockCachePartKey("/tmp/bench_nonresident_xxh3", "ns", 1, 0)
	cp := cache.internPartKey(pk)
	cid := cache.internCol("url")
	dict := newColumnBlockCachedDictFromFlat(nil, nil, vals, nil, nil)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if got := cache.getOrBuildDictXXH3HashesCompact(cp, cid, dict); got != nil {
			b.Fatalf("expected nil for non-resident dict, got len=%d", len(got))
		}
	}
}

func TestColumnBlockCache_Default64BitCapSupportsMultiColDictWorkingSet(t *testing.T) {
	if strconv.IntSize < 64 {
		t.Skip("64-bit default budget check")
	}
	// ClickBench 10M Q22 (SearchPhrase + URL + Title across 79 parts) requires
	// ~989 MiB total and ~430 MiB for Title alone. The default 64-bit budget
	// must accommodate both the combined working set and the per-column soft cap
	// without cyclic LRU thrashing, while staying reasonably bounded.
	const (
		minCombinedWorkingSet int64 = 1024 << 20 // 1 GiB
		maxSingleColDict      int64 = 512 << 20  // 512 MiB
		maxReasonableDefault  int64 = 4096 << 20 // 4 GiB
	)
	if defaultColumnBlockCacheMaxBytes64 < minCombinedWorkingSet {
		t.Fatalf("defaultColumnBlockCacheMaxBytes64=%d MiB < %d MiB", defaultColumnBlockCacheMaxBytes64>>20, minCombinedWorkingSet>>20)
	}
	if defaultColumnBlockCacheMaxBytes64 > maxReasonableDefault {
		t.Fatalf("defaultColumnBlockCacheMaxBytes64=%d MiB > %d MiB", defaultColumnBlockCacheMaxBytes64>>20, maxReasonableDefault>>20)
	}
	c := newColumnBlockCache(defaultColumnBlockCacheMaxBytes64)
	defer c.Close()
	if got := c.dictColSoftCap(); got < maxSingleColDict {
		t.Fatalf("dictColSoftCap=%d MiB < %d MiB", got>>20, maxSingleColDict>>20)
	}
}

func TestColumnBlockCache_ResolveDefaultMaxBytesScalingAndGoMemLimit(t *testing.T) {
	if strconv.IntSize < 64 {
		if got := resolveDefaultColumnBlockCacheMaxBytesWithInputs(384<<30, math.MaxInt64); got != defaultColumnBlockCacheMaxBytes32 {
			t.Fatalf("32-bit default=%d want %d", got, defaultColumnBlockCacheMaxBytes32)
		}
		return
	}

	const (
		unset          = math.MaxInt64
		c8g4xlMemTotal = int64(32239168) << 10 // AWS c8g.4xlarge Linux MemTotal (~30.74 GiB)
		c8g4xlLimit    = (184 * (1 << 30)) / 10
		mem16GiBLimit  = (96 * (1 << 30)) / 10
		mem4GiBLimit   = (24 * (1 << 30)) / 10
		mem2GiBLimit   = (12 * (1 << 30)) / 10
	)
	cases := []struct {
		name       string
		hostMem    int64
		goMemLimit int64
		want       int64
	}{
		{name: "unknown_host", hostMem: 0, goMemLimit: unset, want: 1536 << 20},
		{name: "negative_host", hostMem: -1, goMemLimit: unset, want: 1536 << 20},
		{name: "tiny_128MiB_container_floor", hostMem: 128 << 20, goMemLimit: unset, want: 64 << 20},
		{name: "2GiB_container", hostMem: 2 << 30, goMemLimit: unset, want: 512 << 20},
		{name: "2GiB_container_with_1.2GiB_memlimit", hostMem: 2 << 30, goMemLimit: mem2GiBLimit, want: 512 << 20},
		{name: "4GiB_container", hostMem: 4 << 30, goMemLimit: unset, want: 1 << 30},
		{name: "4GiB_container_with_2.4GiB_memlimit", hostMem: 4 << 30, goMemLimit: mem4GiBLimit, want: 1 << 30},
		{name: "6GiB_container_ramp_start", hostMem: 6 << 30, goMemLimit: unset, want: 1536 << 20},
		{name: "7GiB_container_linear_ramp", hostMem: 7 << 30, goMemLimit: unset, want: (1536 << 20) + ((1 << 30) * 5 / 12)},
		{name: "8GiB_host_linear_ramp", hostMem: 8 << 30, goMemLimit: unset, want: (1536 << 20) + ((2 << 30) * 5 / 12)},
		{name: "12GiB_host_ramp_end", hostMem: 12 << 30, goMemLimit: unset, want: 4 << 30},
		{name: "16GiB_host", hostMem: 16 << 30, goMemLimit: unset, want: (16 << 30) / 3},
		{name: "16GiB_host_with_9.6GiB_memlimit", hostMem: 16 << 30, goMemLimit: mem16GiBLimit, want: mem16GiBLimit / 2},
		{name: "c8g_4xlarge_30.74GiB_host", hostMem: c8g4xlMemTotal, goMemLimit: unset, want: c8g4xlMemTotal / 3},
		{name: "c8g_4xlarge_30.74GiB_with_18.4GiB_memlimit", hostMem: c8g4xlMemTotal, goMemLimit: c8g4xlLimit, want: c8g4xlLimit / 2},
		{name: "c8g_4xlarge_30.74GiB_with_60pct_memlimit", hostMem: c8g4xlMemTotal, goMemLimit: (c8g4xlMemTotal * 60) / 100, want: ((c8g4xlMemTotal * 60) / 100) / 2},
		{name: "32GiB_host", hostMem: 32 << 30, goMemLimit: unset, want: (32 << 30) / 3},
		{name: "64GiB_host", hostMem: 64 << 30, goMemLimit: unset, want: (64 << 30) / 3},
		{name: "128GiB_host", hostMem: 128 << 30, goMemLimit: unset, want: (128 << 30) / 3},
		{name: "192GiB_host_reaches_64GiB_cap", hostMem: 192 << 30, goMemLimit: unset, want: 64 << 30},
		{name: "384GiB_host_capped_64GiB", hostMem: 384 << 30, goMemLimit: unset, want: 64 << 30},
		{name: "c8g_metal_48xl_384GiB_with_230GiB_memlimit", hostMem: 384 << 30, goMemLimit: 230 << 30, want: 64 << 30},
		{name: "384GiB_with_32GiB_memlimit", hostMem: 384 << 30, goMemLimit: 32 << 30, want: 16 << 30},
		{name: "384GiB_with_4GiB_memlimit", hostMem: 384 << 30, goMemLimit: 4 << 30, want: 2 << 30},
		{name: "384GiB_with_zero_memlimit_floor", hostMem: 384 << 30, goMemLimit: 0, want: defaultColumnBlockCacheMinBytes},
		{name: "32GiB_with_zero_memlimit_floor", hostMem: 32 << 30, goMemLimit: 0, want: defaultColumnBlockCacheMinBytes},
		{name: "384GiB_with_negative_memlimit_unset", hostMem: 384 << 30, goMemLimit: -1, want: 64 << 30},
		{name: "16GiB_with_1GiB_memlimit", hostMem: 16 << 30, goMemLimit: 1 << 30, want: 512 << 20},
		{name: "16GiB_with_tiny_memlimit_floor", hostMem: 16 << 30, goMemLimit: 96 << 20, want: 64 << 20},
		{name: "16GiB_with_generous_memlimit", hostMem: 16 << 30, goMemLimit: 64 << 30, want: (16 << 30) / 3},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := resolveDefaultColumnBlockCacheMaxBytesWithInputs(tc.hostMem, tc.goMemLimit); got != tc.want {
				t.Fatalf("resolveDefaultColumnBlockCacheMaxBytesWithInputs(%d, %d) = %d (%d MiB), want %d (%d MiB)",
					tc.hostMem, tc.goMemLimit, got, got>>20, tc.want, tc.want>>20)
			}
		})
	}

	// Verify c8g.4xlarge (30.74 GiB MemTotal, 18.4 GiB GOMEMLIMIT) yields ~9.2 GiB
	// cache budget and ~6.9 GiB dictColSoftCap (eliminating the 1.5 GiB / 1.125 GiB cliff).
	c8gBudget := resolveDefaultColumnBlockCacheMaxBytesWithInputs(c8g4xlMemTotal, c8g4xlLimit)
	c8gCache := newColumnBlockCache(c8gBudget)
	defer c8gCache.Close()
	wantSoftCap := (c8gBudget * 3) / 4
	if got := c8gCache.dictColSoftCap(); got != wantSoftCap || got < (69*(1<<30))/10 {
		t.Fatalf("c8g.4xlarge dictColSoftCap=%d (%d MiB), want %d (~6.9 GiB)", got, got>>20, wantSoftCap)
	}

	// Verify continuity and monotonicity across the 6 GiB, 8 GiB, and 12 GiB
	// transition points for both unset GOMEMLIMIT and pgwire's 60% GOMEMLIMIT.
	pgwireLimit := func(hostMem int64) int64 {
		return (hostMem/100)*60 + ((hostMem%100)*60)/100
	}
	const step = int64(1 << 20) // 1 MiB
	for _, boundary := range []int64{6 << 30, 8 << 30, 12 << 30} {
		for _, mode := range []struct {
			name    string
			limitFn func(int64) int64
		}{
			{name: "unset_memlimit", limitFn: func(int64) int64 { return unset }},
			{name: "pgwire_60pct_memlimit", limitFn: pgwireLimit},
		} {
			lo := resolveDefaultColumnBlockCacheMaxBytesWithInputs(boundary-step, mode.limitFn(boundary-step))
			mid := resolveDefaultColumnBlockCacheMaxBytesWithInputs(boundary, mode.limitFn(boundary))
			hi := resolveDefaultColumnBlockCacheMaxBytesWithInputs(boundary+step, mode.limitFn(boundary+step))
			if lo > mid || mid > hi {
				t.Fatalf("%s at %d GiB not monotonic: lo=%d mid=%d hi=%d", mode.name, boundary>>30, lo, mid, hi)
			}
			// Max slope anywhere in the curve is 5/12 (< 0.5 byte/byte), so a 1 MiB
			// RAM step must never jump by more than 1 MiB (zero cliff).
			if mid-lo > step || hi-mid > step {
				t.Fatalf("%s cliff at %d GiB: lo=%d mid=%d hi=%d (deltas=%d,%d > %d)",
					mode.name, boundary>>30, lo, mid, hi, mid-lo, hi-mid, step)
			}
			// Exact byte-level continuity right across the boundary.
			bPrev := resolveDefaultColumnBlockCacheMaxBytesWithInputs(boundary-1, mode.limitFn(boundary-1))
			bNext := resolveDefaultColumnBlockCacheMaxBytesWithInputs(boundary+1, mode.limitFn(boundary+1))
			if bPrev > mid || mid > bNext || mid-bPrev > 1 || bNext-mid > 1 {
				t.Fatalf("%s byte discontinuity at %d GiB: prev=%d mid=%d next=%d",
					mode.name, boundary>>30, bPrev, mid, bNext)
			}
		}
	}

	// TREEDB_COLUMN_BLOCK_CACHE_MB override must take precedence over host scaling.
	t.Setenv(columnBlockCacheEnvMB, "256")
	if got := columnBlockCacheMaxBytesFromEnv(); got != 256<<20 {
		t.Fatalf("env override=%d want %d", got, int64(256<<20))
	}
	t.Setenv(columnBlockCacheEnvMB, "0")
	if got := columnBlockCacheMaxBytesFromEnv(); got != 0 {
		t.Fatalf("env disable=%d want 0", got)
	}
}

func TestRefreshMemoryLimitDefaults_BlockCacheScaling(t *testing.T) {
	if strconv.IntSize < 64 {
		t.Skip("64-bit RefreshMemoryLimitDefaults scaling test")
	}
	prevLimit := debug.SetMemoryLimit(-1)
	prevCache := globalColumnBlockCache.Load()
	t.Cleanup(func() {
		// Restore GOMEMLIMIT and refresh defaults (including the global mmap pool)
		// while the temporary test cache is still installed, then reinstall the
		// saved global block cache pointer last so RefreshMemoryLimitDefaults
		// cannot replace a saved cache (e.g. TREEDB_COLUMN_BLOCK_CACHE_MB=0).
		debug.SetMemoryLimit(prevLimit)
		RefreshMemoryLimitDefaults()
		if cur := globalColumnBlockCache.Swap(prevCache); cur != nil && cur != prevCache {
			cur.Close()
		}
	})
	// Register t.Setenv after t.Cleanup so LIFO teardown restores the original
	// environment variable before RefreshMemoryLimitDefaults runs.
	t.Setenv(columnBlockCacheEnvMB, "")

	// Swap in an empty cache so refreshGlobalColumnBlockCacheForMemoryLimit can resize it.
	globalColumnBlockCache.Store(newColumnBlockCache(defaultColumnBlockCacheMaxBytes64))

	const tightLimit int64 = 512 << 20
	debug.SetMemoryLimit(tightLimit)
	RefreshMemoryLimitDefaults()

	want := resolveDefaultColumnBlockCacheMaxBytesWithInputs(detectEffectiveHostMemoryBytes(), tightLimit)
	if got := globalColumnBlockCache.Load().maxBytes; got != want {
		t.Fatalf("after RefreshMemoryLimitDefaults(512 MiB): maxBytes=%d (%d MiB), want %d (%d MiB)",
			got, got>>20, want, want>>20)
	}

	// Also verify GOMEMLIMIT-aware cold shedding with a GOMEMLIMIT/2 budget.
	const simLimit int64 = 32 << 20
	shedCache := newColumnBlockCache(simLimit / 2)
	defer shedCache.Close()
	var (
		usedBytes atomic.Int64
		gcCycle   atomic.Uint64
	)
	shedCache.memLimitFn = func() int64 { return simLimit }
	shedCache.memUsageFn = func() (int64, uint64, bool) { return usedBytes.Load(), gcCycle.Load(), true }

	for i := 0; i < 80; i++ {
		vals := make([]int64, 16384) // ~128 KiB
		vals[0] = (int64(1) << 40) + int64(i)
		pk := i5BlockCachePartKey("/tmp/memlimit_half_shed", "ns", uint32(i+1), 0)
		if !shedCache.putGranule(pk, "c", 0, newColumnBlockCachedInt64Granule(vals, nil, nil)) {
			t.Fatalf("putGranule %d failed", i)
		}
	}
	before := shedCache.Stats().UsedBytes
	if before < 9<<20 {
		t.Fatalf("expected >= 9 MiB cached, got %d", before)
	}
	// Above 78% of 32 MiB (24.96 MiB): trigger cold shedding toward 65% (20.8 MiB).
	usedBytes.Store(28 << 20)
	gcCycle.Store(1)
	shedCache.maybeTrimForMemoryLimit()
	after := shedCache.Stats().UsedBytes
	if after >= before-(5<<20) {
		t.Fatalf("expected >= 5 MiB shed under GOMEMLIMIT/2 cache budget: before=%d after=%d", before, after)
	}
	if after < 0 || after > simLimit/2 {
		t.Fatalf("invalid UsedBytes=%d after trim (max=%d)", after, simLimit/2)
	}
}

func TestColumnBlockCache_EmergencyTrimFloorIndependentOfLargerBudget(t *testing.T) {
	if strconv.IntSize < 64 {
		t.Skip("64-bit emergency trim floor scaling test")
	}

	// Pre-change default budget and emergency trim floor for regression comparison.
	legacyFloor := func(hostMemBytes, goMemLimitBytes int64) int64 {
		budget := defaultColumnBlockCacheMaxBytes64
		if hostMemBytes > 32<<30 {
			scaled := hostMemBytes / 8
			if scaled > 16<<30 {
				scaled = 16 << 30
			}
			if scaled > budget {
				budget = scaled
			}
		} else if hostMemBytes > 0 {
			hostCap := hostMemBytes / 4
			if hostCap < defaultColumnBlockCacheMinBytes {
				hostCap = defaultColumnBlockCacheMinBytes
			}
			if budget > hostCap {
				budget = hostCap
			}
		}
		if goMemLimitBytes > 0 && goMemLimitBytes < math.MaxInt64 {
			memCap := goMemLimitBytes / 4
			if memCap < defaultColumnBlockCacheMinBytes {
				memCap = defaultColumnBlockCacheMinBytes
			}
			if budget > memCap {
				budget = memCap
			}
		}
		floor := budget / 4
		if q := goMemLimitBytes / 4; q < floor {
			floor = q
		}
		return floor
	}

	const (
		c8g4xlMemTotal int64 = int64(32239168) << 10 // AWS c8g.4xlarge Linux MemTotal (~30.74 GiB)
		c8g4xlLimit    int64 = (184 * (1 << 30)) / 10
		floorCap384MiB int64 = 384 << 20
	)
	floorCases := []struct {
		name       string
		hostMem    int64
		goMemLimit int64
		wantFloor  int64 // > 0 asserts exact floor in addition to <= legacyFloor
	}{
		{name: "unknown_host_4GiB_limit", hostMem: 0, goMemLimit: 4 << 30, wantFloor: 256 << 20},
		{name: "2GiB_container", hostMem: 2 << 30, goMemLimit: (12 * (1 << 30)) / 10},
		{name: "4GiB_container", hostMem: 4 << 30, goMemLimit: (24 * (1 << 30)) / 10},
		{name: "6GiB_container", hostMem: 6 << 30, goMemLimit: (36 * (1 << 30)) / 10},
		{name: "8GiB_host", hostMem: 8 << 30, goMemLimit: (48 * (1 << 30)) / 10},
		{name: "16GiB_host", hostMem: 16 << 30, goMemLimit: (96 * (1 << 30)) / 10, wantFloor: floorCap384MiB},
		{name: "c8g_4xlarge_30.74GiB_18.4GiB_limit", hostMem: c8g4xlMemTotal, goMemLimit: c8g4xlLimit, wantFloor: floorCap384MiB},
		{name: "32GiB_host_19.2GiB_limit", hostMem: 32 << 30, goMemLimit: (192 * (1 << 30)) / 10, wantFloor: floorCap384MiB},
		{name: "64GiB_host_16GiB_limit", hostMem: 64 << 30, goMemLimit: 16 << 30, wantFloor: floorCap384MiB},
		{name: "384GiB_host_230GiB_limit", hostMem: 384 << 30, goMemLimit: 230 << 30, wantFloor: floorCap384MiB},
		{name: "tiny_128MiB_limit", hostMem: 16 << 30, goMemLimit: 128 << 20, wantFloor: 8 << 20},
	}
	for _, tc := range floorCases {
		t.Run(tc.name, func(t *testing.T) {
			budget := resolveDefaultColumnBlockCacheMaxBytesWithInputs(tc.hostMem, tc.goMemLimit)
			c := newColumnBlockCache(budget)
			defer c.Close()
			gotFloor := c.memTrimFloorBytes(tc.goMemLimit)
			oldFloor := legacyFloor(tc.hostMem, tc.goMemLimit)
			if gotFloor > oldFloor {
				t.Fatalf("new emergency trim floor %d (%d MiB) exceeds legacy floor %d (%d MiB) for host=%d limit=%d budget=%d",
					gotFloor, gotFloor>>20, oldFloor, oldFloor>>20, tc.hostMem, tc.goMemLimit, budget)
			}
			if tc.wantFloor > 0 && gotFloor != tc.wantFloor {
				t.Fatalf("memTrimFloorBytes(%d)=%d (%d MiB), want %d (%d MiB)",
					tc.goMemLimit, gotFloor, gotFloor>>20, tc.wantFloor, tc.wantFloor>>20)
			}
		})
	}

	// Regression 1: occupancy strictly between limit/16 (2 MiB) and naive maxBytes/4
	// (4 MiB) must actively shed down toward 2 MiB without dropping below 2 MiB.
	t.Run("sheds_between_limit_div_16_and_quarter_budget", func(t *testing.T) {
		const (
			simLimit int64 = 32 << 20
			maxBytes int64 = simLimit / 2  // 16 MiB (GOMEMLIMIT/2)
			wantMin  int64 = simLimit / 16 // 2 MiB (GOMEMLIMIT/16)
			naiveMin int64 = maxBytes / 4  // 4 MiB
		)
		cache := newColumnBlockCache(maxBytes)
		defer cache.Close()

		var (
			usedBytes atomic.Int64
			gcCycle   atomic.Uint64
		)
		cache.memLimitFn = func() int64 { return simLimit }
		cache.memUsageFn = func() (int64, uint64, bool) { return usedBytes.Load(), gcCycle.Load(), true }

		for i := 0; i < 28; i++ {
			vals := make([]int64, 16384) // ~128 KiB each -> ~3.5 MiB total
			vals[0] = (int64(1) << 40) + int64(i)
			pk := i5BlockCachePartKey("/tmp/emerg_trim_floor", "ns", uint32(i+1), 0)
			if !cache.putGranule(pk, "c", 0, newColumnBlockCachedInt64Granule(vals, nil, nil)) {
				t.Fatalf("putGranule %d failed", i)
			}
		}
		before := cache.Stats().UsedBytes
		if before <= 3<<20 || before >= naiveMin {
			t.Fatalf("expected occupancy strictly in (3 MiB, 4 MiB), got %d", before)
		}

		usedBytes.Store(28 << 20) // 87.5% > 78% high-water
		gcCycle.Store(1)
		cache.maybeTrimForMemoryLimit()

		after := cache.Stats().UsedBytes
		if after >= before {
			t.Fatalf("expected emergency trim to evict entries between limit/16 and maxBytes/4: before=%d after=%d", before, after)
		}
		if after < wantMin {
			t.Fatalf("emergency trim violated GOMEMLIMIT/16 floor: after=%d < floor=%d", after, wantMin)
		}
		if after > wantMin+(256<<10) {
			t.Fatalf("expected trim down toward %d MiB floor, got after=%d (before=%d)", wantMin>>20, after, before)
		}
	})

	// Regression 2: scaled simulation of a 30.74 GiB host with 18.4 GiB GOMEMLIMIT
	// where maxBytes/4 (6 MiB) > limit/16 (3 MiB) > floorCap (2 MiB, representing
	// the 384 MiB cap): occupancy strictly between floorCap and limit/16 (~2.75 MiB)
	// must actively shed down toward floorCap rather than stopping at limit/16.
	t.Run("sheds_between_floor_cap_and_limit_div_16", func(t *testing.T) {
		const (
			simLimit int64 = 48 << 20
			maxBytes int64 = simLimit / 2  // 24 MiB (GOMEMLIMIT/2)
			limitDiv int64 = simLimit / 16 // 3 MiB (GOMEMLIMIT/16)
			floorCap int64 = 2 << 20       // scaled 384 MiB cap (< limit/16)
		)
		cache := newColumnBlockCache(maxBytes)
		defer cache.Close()
		cache.memTrimFloorCap = floorCap

		var (
			usedBytes atomic.Int64
			gcCycle   atomic.Uint64
		)
		cache.memLimitFn = func() int64 { return simLimit }
		cache.memUsageFn = func() (int64, uint64, bool) { return usedBytes.Load(), gcCycle.Load(), true }

		for i := 0; i < 22; i++ {
			vals := make([]int64, 16384) // ~128 KiB each -> ~2.75 MiB total
			vals[0] = (int64(1) << 40) + int64(i)
			pk := i5BlockCachePartKey("/tmp/emerg_trim_floor_cap", "ns", uint32(i+1), 0)
			if !cache.putGranule(pk, "c", 0, newColumnBlockCachedInt64Granule(vals, nil, nil)) {
				t.Fatalf("putGranule %d failed", i)
			}
		}
		before := cache.Stats().UsedBytes
		if before <= floorCap+(512<<10) || before >= limitDiv {
			t.Fatalf("expected occupancy strictly in (2.5 MiB, 3 MiB), got %d", before)
		}

		usedBytes.Store(42 << 20) // 87.5% > 78% high-water
		gcCycle.Store(1)
		cache.maybeTrimForMemoryLimit()

		after := cache.Stats().UsedBytes
		if after >= before {
			t.Fatalf("expected emergency trim to evict entries between floorCap and limit/16: before=%d after=%d", before, after)
		}
		if after < floorCap {
			t.Fatalf("emergency trim violated floorCap: after=%d < floor=%d", after, floorCap)
		}
		if after > floorCap+(256<<10) {
			t.Fatalf("expected trim down toward %d MiB floorCap, got after=%d (before=%d)", floorCap>>20, after, before)
		}
	})

	// Regression 3: GOMEMLIMIT=0 is a valid finite soft limit in Go, so a
	// populated cache must actively shed entries down to 0 when runtime usage
	// is positive, whereas negative limits remain a no-op.
	t.Run("zero_and_negative_memlimit_shedding", func(t *testing.T) {
		const maxBytes int64 = 16 << 20
		cache := newColumnBlockCache(maxBytes)
		defer cache.Close()

		if got := cache.memTrimFloorBytes(0); got != 0 {
			t.Fatalf("memTrimFloorBytes(0)=%d, want 0", got)
		}
		if got := cache.memTrimFloorBytes(-1); got != 0 {
			t.Fatalf("memTrimFloorBytes(-1)=%d, want 0", got)
		}

		var (
			simLimit  atomic.Int64
			usedBytes atomic.Int64
			gcCycle   atomic.Uint64
		)
		cache.memLimitFn = func() int64 { return simLimit.Load() }
		cache.memUsageFn = func() (int64, uint64, bool) { return usedBytes.Load(), gcCycle.Load(), true }

		for i := 0; i < 24; i++ {
			vals := make([]int64, 16384) // ~128 KiB each -> ~3 MiB total
			vals[0] = (int64(1) << 40) + int64(i)
			pk := i5BlockCachePartKey("/tmp/emerg_trim_zero_limit", "ns", uint32(i+1), 0)
			if !cache.putGranule(pk, "c", 0, newColumnBlockCachedInt64Granule(vals, nil, nil)) {
				t.Fatalf("putGranule %d failed", i)
			}
		}
		before := cache.Stats().UsedBytes
		if before < 2<<20 {
			t.Fatalf("expected >= 2 MiB cached, got %d", before)
		}

		// Negative limit is treated as unset (no-op).
		simLimit.Store(-1)
		usedBytes.Store(28 << 20)
		gcCycle.Store(1)
		cache.maybeTrimForMemoryLimit()
		if got := cache.Stats().UsedBytes; got != before {
			t.Fatalf("negative GOMEMLIMIT unexpectedly trimmed cache: before=%d after=%d", before, got)
		}

		// Zero limit is finite: runtime usage > 0 must shed cached entries cleanly down to 0.
		simLimit.Store(0)
		cache.maybeTrimForMemoryLimit()
		st := cache.Stats()
		if st.UsedBytes != 0 || st.ActiveEntries != 0 {
			t.Fatalf("expected GOMEMLIMIT=0 trim to shed all entries cleanly: before=%d after=%d active=%d",
				before, st.UsedBytes, st.ActiveEntries)
		}
	})
}

func TestColumnBlockCache_SkewedTwoShardColdTrimReachesTargetInSingleCall(t *testing.T) {
	// Construct a 2-shard cache with 160 older 64 KiB granules in shard 0 and 1
	// strictly newer granule in shard 1. Setting the watermark to tails[mid+1]-1
	// drains shard 0's run of older entries in a single pass without touching
	// hot shard 1, so a single maybeTrimForMemoryLimit() call reaches the full
	// 7 MiB target (instead of stopping at 64 entries / ~4 MiB), while a second
	// call in the same GC cycle remains a no-op (zero over-eviction).
	const (
		maxBytes int64 = 64 << 20
		simLimit int64 = 40 << 20 // highWater = 31.2 MiB, targetUsed = 26 MiB, floor = 2.5 MiB
	)
	cache := newColumnBlockCacheWithShardCount(maxBytes, 2)
	defer cache.Close()

	var (
		usedBytes atomic.Int64
		gcCycle   atomic.Uint64
		passCount atomic.Int32
	)
	cache.memLimitFn = func() int64 { return simLimit }
	cache.memUsageFn = func() (int64, uint64, bool) { return usedBytes.Load(), gcCycle.Load(), true }
	cache.testEvictColdPassHook = func(int) { passCount.Add(1) }

	makeGran := func(seed int64) *columnBlockCachedGranule {
		vals := make([]int64, 8192) // 64 KiB payload
		vals[0] = (int64(1) << 40) + seed
		return newColumnBlockCachedInt64Granule(vals, nil, nil)
	}

	cidCold := cache.internCol("cold_shard0")
	const coldCount = 160
	var placedCold int
	for id := uint32(1); placedCold < coldCount && id < 10000; id++ {
		pk := i5BlockCachePartKey("/tmp/pass_limit_trim", "ns", id, 0)
		cp := cache.internPartKey(pk)
		ck := columnBlockCompactKey{part: cp, colID: cidCold, granuleIdx: 0, kind: columnBlockCacheKindGranule}
		if cache.shardIndexCompact(ck) != 0 {
			continue
		}
		if !cache.putGranuleCompact(ck, makeGran(int64(id))) {
			t.Fatalf("put cold granule %d failed", id)
		}
		placedCold++
	}
	if placedCold != coldCount {
		t.Fatalf("placed only %d/%d cold entries in shard 0", placedCold, coldCount)
	}

	cidHot := cache.internCol("hot_shard1")
	var hotKey columnBlockCompactKey
	foundHot := false
	for id := uint32(1); id < 10000; id++ {
		pk := i5BlockCachePartKey("/tmp/pass_limit_trim", "hot", id, 0)
		cp := cache.internPartKey(pk)
		ck := columnBlockCompactKey{part: cp, colID: cidHot, granuleIdx: 0, kind: columnBlockCacheKindGranule}
		if cache.shardIndexCompact(ck) != 1 {
			continue
		}
		if !cache.putGranuleCompact(ck, makeGran(999999)) {
			t.Fatalf("put hot granule failed")
		}
		hotKey = ck
		foundHot = true
		break
	}
	if !foundHot {
		t.Fatal("failed to place hot entry in shard 1")
	}

	before := cache.Stats().UsedBytes
	if before < 10<<20 {
		t.Fatalf("expected >= 10 MiB populated, got %d", before)
	}

	// runtimeUsed = 33 MiB (> 31.2 MiB high-water) -> target excess = 33 - 26 = 7 MiB.
	const wantExcess int64 = 7 << 20
	usedBytes.Store(33 << 20)
	gcCycle.Store(10)

	// Single call reaches the full 7 MiB target synchronously (2 bounded shard-lock
	// passes at 64 evictions/lock) while keeping shard 1 resident.
	cache.maybeTrimForMemoryLimit()
	cache.trimWG.Wait()
	after1 := cache.Stats().UsedBytes
	freed1 := before - after1
	if freed1 < wantExcess || freed1 > wantExcess+(256<<10) {
		t.Fatalf("single call freed=%d (%d MiB), want ~7 MiB", freed1, freed1>>20)
	}
	if passes := passCount.Load(); passes < 1 || passes > 2 {
		t.Fatalf("expected 1..2 bounded shard-lock passes, got %d passes", passes)
	}
	if _, ok := cache.getGranuleCompact(hotKey); !ok {
		t.Fatal("hot shard 1 entry was unexpectedly evicted")
	}

	// Second call in the same GC cycle must be a no-op (zero over-eviction).
	cache.maybeTrimForMemoryLimit()
	after2 := cache.Stats().UsedBytes
	if after2 != after1 {
		t.Fatalf("same-GC-cycle call over-evicted: after1=%d after2=%d", after1, after2)
	}
}

func TestColumnBlockCache_FourShardInterleavedAgesRespectsColdOrder(t *testing.T) {
	// With 4 non-empty shards holding equal-sized blocks in interleaved global
	// insertion order:
	//   shard 0: [t1, t3]
	//   shard 1: [t2]
	//   shard 2: [t4]
	//   shard 3: [t5]
	// a 2-block trim must evict the two coldest entries (t1 and t2) rather than
	// draining t3 from shard 0 before t2 in shard 1.
	cache := newColumnBlockCacheWithShardCount(16<<20, 4)
	defer cache.Close()

	makeGran := func(seed int64) *columnBlockCachedGranule {
		vals := make([]int64, 2048) // ~16 KiB
		vals[0] = (int64(1) << 40) + seed
		return newColumnBlockCachedInt64Granule(vals, nil, nil)
	}
	cid := cache.internCol("interleaved")
	findKeyForShard := func(targetShard int, startID uint32) (columnBlockCompactKey, uint32) {
		for id := startID; id < startID+10000; id++ {
			pk := i5BlockCachePartKey("/tmp/four_shard_interleaved", "ns", id, 0)
			cp := cache.internPartKey(pk)
			ck := columnBlockCompactKey{part: cp, colID: cid, granuleIdx: 0, kind: columnBlockCacheKindGranule}
			if cache.shardIndexCompact(ck) == targetShard {
				return ck, id + 1
			}
		}
		t.Fatalf("failed to find key for shard %d", targetShard)
		return columnBlockCompactKey{}, 0
	}

	var nextID uint32 = 1
	k1, nextID := findKeyForShard(0, nextID) // oldest (t1) in shard 0
	k2, nextID := findKeyForShard(1, nextID) // t2 in shard 1
	k3, nextID := findKeyForShard(0, nextID) // t3 in shard 0
	k4, nextID := findKeyForShard(2, nextID) // t4 in shard 2
	k5, _ := findKeyForShard(3, nextID)      // newest (t5) in shard 3

	g := makeGran(1)
	for i, k := range []columnBlockCompactKey{k1, k2, k3, k4, k5} {
		if !cache.putGranuleCompact(k, makeGran(int64(i+1))) {
			t.Fatalf("put key %d failed", i+1)
		}
	}

	wantFreed := 2 * g.approxBytes
	freed := cache.evictColdBytes(wantFreed, wantFreed)
	if freed != wantFreed {
		t.Fatalf("evictColdBytes freed=%d, want %d", freed, wantFreed)
	}
	if _, ok := cache.getGranuleCompact(k1); ok {
		t.Fatal("expected oldest entry k1 (t1, shard 0) to be evicted")
	}
	if _, ok := cache.getGranuleCompact(k2); ok {
		t.Fatal("expected second-oldest entry k2 (t2, shard 1) to be evicted")
	}
	if _, ok := cache.getGranuleCompact(k3); !ok {
		t.Fatal("newer entry k3 (t3, shard 0) was evicted before colder k2 (t2, shard 1)")
	}
	if _, ok := cache.getGranuleCompact(k4); !ok {
		t.Fatal("expected k4 (t4, shard 2) to remain resident")
	}
	if _, ok := cache.getGranuleCompact(k5); !ok {
		t.Fatal("expected k5 (t5, shard 3) to remain resident")
	}
	assertColumnBlockCacheInvariants(t, cache)
}

func TestColumnBlockCache_ThreeShardRoundRobinReachesTargetAndZeroLimitDrainsAll(t *testing.T) {
	// Insert equal-sized granules round-robin across 3 distinct shards (strictly
	// interleaved ages). Foreground calls must remain strictly bounded (<= 64
	// passes, <= 512 evictions, <= 64 evictions per shard-lock acquisition),
	// while single-flight background continuation finishes shedding to target.
	const granInt64s = 2048 // ~16 KiB payload per granule
	makeGran := func(seed int64) *columnBlockCachedGranule {
		vals := make([]int64, granInt64s)
		vals[0] = (int64(1) << 40) + seed
		return newColumnBlockCachedInt64Granule(vals, nil, nil)
	}
	populateThreeShardRoundRobin := func(t *testing.T, cache *columnBlockCache, perShardCount int) ([]columnBlockCompactKey, int64) {
		t.Helper()
		cid := cache.internCol("rr3")
		perShard := make([][]columnBlockCompactKey, 3)
		for id := uint32(1); len(perShard[0]) < perShardCount || len(perShard[1]) < perShardCount || len(perShard[2]) < perShardCount; id++ {
			pk := i5BlockCachePartKey("/tmp/three_shard_rr", "ns", id, 0)
			cp := cache.internPartKey(pk)
			ck := columnBlockCompactKey{part: cp, colID: cid, granuleIdx: 0, kind: columnBlockCacheKindGranule}
			si := cache.shardIndexCompact(ck)
			if si < 3 && len(perShard[si]) < perShardCount {
				perShard[si] = append(perShard[si], ck)
			}
			if id > 500000 {
				t.Fatalf("failed to gather %d keys for each of 3 shards: counts=%d,%d,%d",
					perShardCount, len(perShard[0]), len(perShard[1]), len(perShard[2]))
			}
		}
		ordered := make([]columnBlockCompactKey, 0, perShardCount*3)
		var entryBytes int64
		for i := 0; i < perShardCount; i++ {
			for s := 0; s < 3; s++ {
				g := makeGran(int64(len(ordered) + 1))
				entryBytes = g.approxBytes
				if !cache.putGranuleCompact(perShard[s][i], g) {
					t.Fatalf("put round-robin entry %d failed", len(ordered))
				}
				ordered = append(ordered, perShard[s][i])
			}
		}
		return ordered, entryBytes
	}

	t.Run("positive_limit_reaches_target_via_bounded_foreground_and_bg_continuation", func(t *testing.T) {
		const (
			perShardCount = 100
			totalEntries  = perShardCount * 3
			maxBytes      = int64(16 << 20)
			simLimit      = int64(20 << 20) // highWater = 15.6 MiB, targetUsed = 13 MiB, floor = 1.25 MiB
		)
		cache := newColumnBlockCacheWithShardCount(maxBytes, 4)
		defer cache.Close()

		ordered, entryBytes := populateThreeShardRoundRobin(t, cache, perShardCount)
		before := cache.Stats().UsedBytes
		// Target 200 entries (~3.18 MiB), exceeding the 64-pass foreground cap (128 entries).
		wantExcess := 200 * entryBytes
		targetUsed := (simLimit / 100) * columnBlockCacheMemTargetPct

		cache.memLimitFn = func() int64 { return simLimit }
		cache.memUsageFn = func() (int64, uint64, bool) { return targetUsed + wantExcess, 1, true }

		cache.maybeTrimForMemoryLimit()
		cache.trimWG.Wait()

		st := cache.Stats()
		freed := before - st.UsedBytes
		if freed < wantExcess {
			t.Fatalf("trim fell short of target past 64 passes: freed=%d want>=%d active=%d",
				freed, wantExcess, st.ActiveEntries)
		}
		if st.ActiveEntries > 100 {
			t.Fatalf("expected <= 100 newest entries remaining, got %d", st.ActiveEntries)
		}
		// Verify cold-first ordering: oldest 190 entries evicted, newest 90 retained.
		for i := 0; i < 190; i++ {
			if _, ok := cache.getGranuleCompact(ordered[i]); ok {
				t.Fatalf("expected cold entry %d to be evicted", i)
			}
		}
		for i := totalEntries - 90; i < totalEntries; i++ {
			if _, ok := cache.getGranuleCompact(ordered[i]); !ok {
				t.Fatalf("expected hot entry %d to remain resident", i)
			}
		}
		// Subsequent call in the same GC cycle must not over-evict.
		afterFirst := st.UsedBytes
		cache.maybeTrimForMemoryLimit()
		cache.trimWG.Wait()
		if got := cache.Stats().UsedBytes; got != afterFirst {
			t.Fatalf("same-GC-cycle call over-evicted: before=%d after=%d", afterFirst, got)
		}
		assertColumnBlockCacheInvariants(t, cache)
	})

	t.Run("zero_limit_drains_all_entries_in_bounded_chunks", func(t *testing.T) {
		// 720 entries (240/shard) exceeds both the 64-evict per-shard lock cap
		// and the 512-evict foreground chunk cap, exercising both bounds plus
		// single-flight background completion under GOMEMLIMIT=0.
		const (
			perShardCount = 240
			maxBytes      = int64(32 << 20)
		)
		cache := newColumnBlockCacheWithShardCount(maxBytes, 4)
		defer cache.Close()

		populateThreeShardRoundRobin(t, cache, perShardCount)
		before := cache.Stats().UsedBytes
		if before <= 0 {
			t.Fatalf("expected populated cache, got UsedBytes=%d", before)
		}

		var passCount atomic.Int32
		cache.memLimitFn = func() int64 { return 0 }
		cache.memUsageFn = func() (int64, uint64, bool) { return before + (4 << 20), 1, true }
		cache.testEvictColdPassHook = func(int) { passCount.Add(1) }

		cache.maybeTrimForMemoryLimit()
		cache.trimWG.Wait()

		st := cache.Stats()
		if st.UsedBytes != 0 || st.ActiveEntries != 0 {
			t.Fatalf("GOMEMLIMIT=0 failed to drain all %d entries: used=%d active=%d",
				perShardCount*3, st.UsedBytes, st.ActiveEntries)
		}
		// 240 entries/shard with 64 evicts/shard-lock cap takes >= 4 passes total.
		if passes := passCount.Load(); passes < 4 {
			t.Fatalf("expected >= 4 bounded shard-lock passes for 240 entries/shard, got %d", passes)
		}
		assertColumnBlockCacheInvariants(t, cache)
	})

	t.Run("concurrent_close_during_background_trim_race", func(t *testing.T) {
		const (
			perShardCount = 300
			maxBytes      = int64(32 << 20)
		)
		cache := newColumnBlockCacheWithShardCount(maxBytes, 4)
		populateThreeShardRoundRobin(t, cache, perShardCount)
		before := cache.Stats().UsedBytes

		cache.memLimitFn = func() int64 { return 0 }
		cache.memUsageFn = func() (int64, uint64, bool) { return before + (4 << 20), 1, true }

		var wg sync.WaitGroup
		wg.Add(3)
		go func() {
			defer wg.Done()
			cache.maybeTrimForMemoryLimit()
		}()
		go func() {
			defer wg.Done()
			cache.Close()
		}()
		go func() {
			defer wg.Done()
			cache.Close()
		}()
		wg.Wait()

		st := cache.Stats()
		if st.UsedBytes != 0 || st.ActiveEntries != 0 {
			t.Fatalf("expected closed cache to be empty: used=%d active=%d", st.UsedBytes, st.ActiveEntries)
		}
	})
}

func TestColumnBlockCache_SkewedThreeShardShardLockCapPreservesColdOrder(t *testing.T) {
	// With 3 non-empty shards holding equal-sized blocks in insertion order:
	//   shard 0: [1..99]
	//   shard 1: [100]
	//   shard 2: [200]
	// a 65-block trim hits the 64-evict per-shard lock cap on shard 0. It must
	// re-sort live tails on the next pass and evict entry 65 from shard 0 before
	// touching warmer entry 100 in shard 1.
	cache := newColumnBlockCacheWithShardCount(16<<20, 4)
	defer cache.Close()

	makeGran := func(seed int64) *columnBlockCachedGranule {
		vals := make([]int64, 2048) // ~16 KiB
		vals[0] = (int64(1) << 40) + seed
		return newColumnBlockCachedInt64Granule(vals, nil, nil)
	}
	cid := cache.internCol("skew3_cap")
	gatherKeys := func(targetShard, count int, startID uint32) ([]columnBlockCompactKey, uint32) {
		out := make([]columnBlockCompactKey, 0, count)
		id := startID
		for len(out) < count {
			pk := i5BlockCachePartKey("/tmp/skew3_lock_cap", "ns", id, 0)
			cp := cache.internPartKey(pk)
			ck := columnBlockCompactKey{part: cp, colID: cid, granuleIdx: 0, kind: columnBlockCacheKindGranule}
			if cache.shardIndexCompact(ck) == targetShard {
				out = append(out, ck)
			}
			id++
			if id > startID+500000 {
				t.Fatalf("failed to find %d keys for shard %d", count, targetShard)
			}
		}
		return out, id
	}

	var nextID uint32 = 1
	s0Keys, nextID := gatherKeys(0, 99, nextID)
	s1Keys, nextID := gatherKeys(1, 1, nextID)
	s2Keys, _ := gatherKeys(2, 1, nextID)

	var entryBytes int64
	seq := int64(1)
	for _, k := range s0Keys {
		g := makeGran(seq)
		entryBytes = g.approxBytes
		if !cache.putGranuleCompact(k, g) {
			t.Fatalf("put shard 0 key %d failed", seq)
		}
		seq++
	}
	if !cache.putGranuleCompact(s1Keys[0], makeGran(100)) {
		t.Fatal("put shard 1 key failed")
	}
	if !cache.putGranuleCompact(s2Keys[0], makeGran(200)) {
		t.Fatal("put shard 2 key failed")
	}

	wantFreed := 65 * entryBytes
	freed := cache.evictColdBytes(wantFreed, wantFreed)
	if freed != wantFreed {
		t.Fatalf("evictColdBytes freed=%d, want %d", freed, wantFreed)
	}
	for i := 0; i < 65; i++ {
		if _, ok := cache.getGranuleCompact(s0Keys[i]); ok {
			t.Fatalf("expected cold shard 0 entry %d to be evicted", i+1)
		}
	}
	for i := 65; i < len(s0Keys); i++ {
		if _, ok := cache.getGranuleCompact(s0Keys[i]); !ok {
			t.Fatalf("expected shard 0 entry %d to remain resident", i+1)
		}
	}
	if _, ok := cache.getGranuleCompact(s1Keys[0]); !ok {
		t.Fatal("warmer shard 1 entry (100) was evicted before colder shard 0 entry (65)")
	}
	if _, ok := cache.getGranuleCompact(s2Keys[0]); !ok {
		t.Fatal("warmer shard 2 entry (200) was unexpectedly evicted")
	}
	assertColumnBlockCacheInvariants(t, cache)
}

func TestColumnBlockCache_TrimFloorHoldsUnderConcurrentInvalidationAndReservation(t *testing.T) {
	const granInt64s = 2048 // ~16 KiB payload per granule
	makeGran := func(seed int64) *columnBlockCachedGranule {
		vals := make([]int64, granInt64s)
		vals[0] = (int64(1) << 40) + seed
		return newColumnBlockCachedInt64Granule(vals, nil, nil)
	}

	t.Run("concurrent_invalidation_never_drops_below_floor", func(t *testing.T) {
		const (
			maxBytes = int64(16 << 20)
			simLimit = int64(20 << 20) // minFloor = 1.25 MiB
		)
		cache := newColumnBlockCacheWithShardCount(maxBytes, 4)
		defer cache.Close()

		minFloor := cache.memTrimFloorBytes(simLimit)
		if minFloor != simLimit/columnBlockCacheMemTrimFloorLimitDiv {
			t.Fatalf("unexpected minFloor=%d want %d", minFloor, simLimit/columnBlockCacheMemTrimFloorLimitDiv)
		}

		// Populate shard 0 with 620 cold granules (fileID=1, exceeding the 512-evict
		// foreground chunk cap) plus 60 newer granules in fileID=2 invalidated
		// between chunk 0 (foreground) and chunk 1 (background).
		// After chunk 0 evicts 512 cold granules and InvalidateSegment removes 60
		// granules, 108 granules (~1.80 MiB) remain (> minFloor = 1.25 MiB), so
		// chunk 1 may evict only the ~29 granules above minFloor and must stop at >= minFloor.
		cid := cache.internCol("floor_inv")
		pkCold := i5BlockCachePartKey("/tmp/floor_race", "ns", 1, 0)
		cpCold := cache.internPartKey(pkCold)
		var entryBytes int64
		placedCold := 0
		for gidx := int32(0); placedCold < 620 && gidx < 20000; gidx++ {
			ck := columnBlockCompactKey{part: cpCold, colID: cid, granuleIdx: gidx, kind: columnBlockCacheKindGranule}
			if cache.shardIndexCompact(ck) != 0 {
				continue
			}
			g := makeGran(int64(placedCold + 1))
			entryBytes = g.approxBytes
			if !cache.putGranuleCompact(ck, g) {
				t.Fatalf("put cold granule %d failed", placedCold)
			}
			placedCold++
		}
		if placedCold != 620 {
			t.Fatalf("placed only %d/620 cold granules", placedCold)
		}
		pkInv := i5BlockCachePartKey("/tmp/floor_race", "ns", 2, 0)
		cpInv := cache.internPartKey(pkInv)
		for gidx := int32(0); gidx < 60; gidx++ {
			ck := columnBlockCompactKey{part: cpInv, colID: cid, granuleIdx: gidx, kind: columnBlockCacheKindGranule}
			if !cache.putGranuleCompact(ck, makeGran(int64(1000+gidx))) {
				t.Fatalf("put invalidatable granule %d failed", gidx)
			}
		}

		// After foreground chunk 0 evicts 512 cold granules, invalidating fileID=2
		// removes 60 granules (~1.0 MiB) before background chunk 1 runs. Atomic
		// residentBytes CAS enforcement must prevent chunk 1 from dropping below minFloor.
		var invOnce sync.Once
		cache.testEvictColdChunkFn = func(int64, int, int, bool) {
			invOnce.Do(func() {
				cache.InvalidateSegment("/tmp/floor_race", "ns", 2)
			})
		}

		cache.memLimitFn = func() int64 { return simLimit }
		// Large runtimeUsed (> 620*entryBytes + targetUsed) forces foreground
		// chunk 0 to hit maxEvicts=512 and hand off to background chunk 1.
		cache.memUsageFn = func() (int64, uint64, bool) { return simLimit + (16 << 20), 1, true }

		cache.maybeTrimForMemoryLimit()
		cache.trimWG.Wait()

		resident := cache.residentBytes.Load()
		if resident < minFloor {
			t.Fatalf("trim violated floor after mid-trim invalidation: resident=%d < minFloor=%d (entryBytes=%d)",
				resident, minFloor, entryBytes)
		}
		if resident >= minFloor+entryBytes {
			t.Fatalf("expected trim to shed down to within one entry of floor: resident=%d minFloor=%d entryBytes=%d",
				resident, minFloor, entryBytes)
		}
		assertColumnBlockCacheInvariants(t, cache)
	})

	t.Run("inflight_reservation_refund_never_drops_below_floor", func(t *testing.T) {
		const (
			maxBytes = int64(16 << 20)
			simLimit = int64(20 << 20) // minFloor = 1.25 MiB
		)
		cache := newColumnBlockCacheWithShardCount(maxBytes, 4)
		defer cache.Close()

		minFloor := cache.memTrimFloorBytes(simLimit)
		cid := cache.internCol("floor_res")
		pk := i5BlockCachePartKey("/tmp/floor_res", "ns", 1, 0)
		cp := cache.internPartKey(pk)

		// Populate strictly minFloor + 10 entries of resident data.
		sample := makeGran(0)
		entryBytes := sample.approxBytes
		minEntries := int((minFloor + entryBytes - 1) / entryBytes)
		totalEntries := minEntries + 10
		for gidx := int32(0); gidx < int32(totalEntries); gidx++ {
			ck := columnBlockCompactKey{part: cp, colID: cid, granuleIdx: gidx, kind: columnBlockCacheKindGranule}
			if !cache.putGranuleCompact(ck, makeGran(int64(gidx+1))) {
				t.Fatalf("put granule %d failed", gidx)
			}
		}

		// Simulate an in-flight admission reservation that inflates usedBytes by
		// 50 entries without publishing to any shard, then refunds mid-trim.
		reserveAmt := 50 * entryBytes
		cache.usedBytes.Add(reserveAmt)
		var refundOnce sync.Once
		refund := func() {
			refundOnce.Do(func() {
				cache.usedBytes.Add(-reserveAmt)
			})
		}
		defer refund()

		cache.testEvictColdPassHook = func(pass int) {
			if pass == 0 {
				refund()
			}
		}
		cache.memLimitFn = func() int64 { return simLimit }
		cache.memUsageFn = func() (int64, uint64, bool) { return simLimit - (1 << 20), 1, true }

		cache.maybeTrimForMemoryLimit()
		cache.trimWG.Wait()
		refund()

		resident := cache.residentBytes.Load()
		if resident < minFloor {
			t.Fatalf("trim spent reservation bytes and dropped below floor: resident=%d < minFloor=%d",
				resident, minFloor)
		}
		if resident >= int64(totalEntries)*entryBytes {
			t.Fatalf("expected trim to shed resident bytes above floor: resident=%d initial=%d",
				resident, int64(totalEntries)*entryBytes)
		}
		assertColumnBlockCacheInvariants(t, cache)
	})
}

func TestColumnBlockCache_ForegroundInspectionCapHandsOffCursorToBackground(t *testing.T) {
	// Place 2,000 oversized granules ahead of 1 fitting smaller granule in shard 0.
	// The foreground maybeTrimForMemoryLimit() call must cap inspections at
	// columnBlockCacheForegroundMaxInspections (512) and hand off its scan cursor
	// to the background worker, which advances to and evicts the fitting granule.
	const (
		oversizedCount = 2000
		maxBytes       = int64(64 << 20)  // maxBytes/4 = 16 MiB > ~8.4 MiB resident
		simLimit       = int64(256 << 20) // limit/16 = 16 MiB > ~8.4 MiB resident
	)
	cache := newColumnBlockCacheWithShardCount(maxBytes, 4)
	defer cache.Close()

	makeBig := func(seed int64) *columnBlockCachedGranule {
		vals := make([]int64, 512) // ~4 KiB
		vals[0] = (int64(1) << 40) + seed
		return newColumnBlockCachedInt64Granule(vals, nil, nil)
	}
	makeSmall := func(seed int64) *columnBlockCachedGranule {
		vals := make([]int64, 4) // small fitting victim
		vals[0] = (int64(1) << 40) + seed
		return newColumnBlockCachedInt64Granule(vals, nil, nil)
	}

	cid := cache.internCol("fg_inspect_cap")
	pk := i5BlockCachePartKey("/tmp/fg_inspect_cap", "ns", 1, 0)
	cp := cache.internPartKey(pk)

	placed := 0
	var gidx int32
	for placed < oversizedCount && gidx < 200000 {
		ck := columnBlockCompactKey{part: cp, colID: cid, granuleIdx: gidx, kind: columnBlockCacheKindGranule}
		gidx++
		if cache.shardIndexCompact(ck) != 0 {
			continue
		}
		if !cache.putGranuleCompact(ck, makeBig(int64(placed+1))) {
			t.Fatalf("put big granule %d failed", placed)
		}
		placed++
	}
	if placed != oversizedCount {
		t.Fatalf("placed only %d/%d oversized granules", placed, oversizedCount)
	}

	var smallKey columnBlockCompactKey
	smallGran := makeSmall(999999)
	smallBytes := smallGran.approxBytes
	foundSmall := false
	for gidx < 250000 {
		ck := columnBlockCompactKey{part: cp, colID: cid, granuleIdx: gidx, kind: columnBlockCacheKindGranule}
		gidx++
		if cache.shardIndexCompact(ck) != 0 {
			continue
		}
		if !cache.putGranuleCompact(ck, smallGran) {
			t.Fatal("put small fitting granule failed")
		}
		smallKey = ck
		foundSmall = true
		break
	}
	if !foundSmall {
		t.Fatal("failed to place small granule in shard 0")
	}

	before := cache.residentBytes.Load()
	bigBytes := makeBig(0).approxBytes
	if smallBytes+64 >= bigBytes {
		t.Fatalf("expected smallBytes (%d) + 64 < bigBytes (%d)", smallBytes, bigBytes)
	}
	// Set floor so avail = smallBytes + 64: big granules do not fit, small granule fits.
	cache.memTrimFloorCap = before - (smallBytes + 64)
	if gotFloor := cache.memTrimFloorBytes(simLimit); gotFloor != cache.memTrimFloorCap {
		t.Fatalf("memTrimFloorBytes=%d want %d", gotFloor, cache.memTrimFloorCap)
	}

	type chunkStat struct {
		freed     int64
		inspected int
		locks     int
		incomp    bool
	}
	var mu sync.Mutex
	var chunks []chunkStat
	cache.testEvictColdChunkFn = func(freed int64, inspected, locks int, incomp bool) {
		mu.Lock()
		chunks = append(chunks, chunkStat{freed: freed, inspected: inspected, locks: locks, incomp: incomp})
		mu.Unlock()
	}
	cache.memLimitFn = func() int64 { return simLimit }
	cache.memUsageFn = func() (int64, uint64, bool) { return simLimit - (1 << 20), 1, true }

	cache.maybeTrimForMemoryLimit()
	cache.trimWG.Wait()

	mu.Lock()
	gotChunks := append([]chunkStat(nil), chunks...)
	mu.Unlock()
	if len(gotChunks) < 2 {
		t.Fatalf("expected foreground handoff + background chunk (>=2 chunks), got %d: %+v", len(gotChunks), gotChunks)
	}
	fg := gotChunks[0]
	if fg.inspected > columnBlockCacheForegroundMaxInspections {
		t.Fatalf("foreground inspected=%d exceeded cap %d", fg.inspected, columnBlockCacheForegroundMaxInspections)
	}
	if fg.locks > columnBlockCacheForegroundMaxShardLocks {
		t.Fatalf("foreground shard locks=%d exceeded cap %d", fg.locks, columnBlockCacheForegroundMaxShardLocks)
	}
	if !fg.incomp {
		t.Fatalf("expected foreground chunk to yield incomplete=true, got %+v", fg)
	}
	if _, ok := cache.getGranuleCompact(smallKey); ok {
		t.Fatal("expected background continuation to evict fitting small granule")
	}
	if st := cache.Stats(); st.ActiveEntries != oversizedCount {
		t.Fatalf("expected %d oversized entries retained, got %d", oversizedCount, st.ActiveEntries)
	}
	assertColumnBlockCacheInvariants(t, cache)
}

func TestColumnBlockCache_BackgroundCursorAdvancesPast65536OversizedEntries(t *testing.T) {
	// Place 66,000 oversized entries (> 1,024 * 64 = 65,536) ahead of 1 fitting
	// entry in a single shard. Background chunks must treat the per-chunk
	// inspection cap as a yield while the cursor is advancing rather than
	// falsely reporting exhaustion, and must evict the fitting entry.
	const (
		oversizedCount = 66000
		maxBytes       = int64(256 << 20) // maxBytes/4 = 64 MiB > ~35 MiB resident
		simLimit       = int64(1 << 30)   // limit/16 = 64 MiB > ~35 MiB resident
	)
	cache := newColumnBlockCacheWithShardCount(maxBytes, 4)
	defer cache.Close()

	// Share one backing slice across oversized granules (read-only) to keep test
	// memory tiny while preserving distinct approxBytes per entry.
	bigVals := make([]int64, 32)
	bigVals[0] = int64(1) << 40
	smallVals := []int64{int64(1) << 40}

	cid := cache.internCol("past_65536")
	pk := i5BlockCachePartKey("/tmp/past_65536", "ns", 1, 0)
	cp := cache.internPartKey(pk)

	var bigBytes int64
	placed := 0
	var gidx int32
	for placed < oversizedCount && gidx < 1000000 {
		ck := columnBlockCompactKey{part: cp, colID: cid, granuleIdx: gidx, kind: columnBlockCacheKindGranule}
		gidx++
		if cache.shardIndexCompact(ck) != 0 {
			continue
		}
		g := newColumnBlockCachedInt64Granule(bigVals, nil, nil)
		bigBytes = g.approxBytes
		if !cache.putGranuleCompact(ck, g) {
			t.Fatalf("put oversized entry %d failed", placed)
		}
		placed++
	}
	if placed != oversizedCount {
		t.Fatalf("placed only %d/%d oversized entries", placed, oversizedCount)
	}

	smallGran := newColumnBlockCachedInt64Granule(smallVals, nil, nil)
	smallBytes := smallGran.approxBytes
	if smallBytes+16 >= bigBytes {
		t.Fatalf("expected smallBytes (%d) + 16 < bigBytes (%d)", smallBytes, bigBytes)
	}
	var smallKey columnBlockCompactKey
	foundSmall := false
	for gidx < 1050000 {
		ck := columnBlockCompactKey{part: cp, colID: cid, granuleIdx: gidx, kind: columnBlockCacheKindGranule}
		gidx++
		if cache.shardIndexCompact(ck) != 0 {
			continue
		}
		if !cache.putGranuleCompact(ck, smallGran) {
			t.Fatal("put small fitting entry failed")
		}
		smallKey = ck
		foundSmall = true
		break
	}
	if !foundSmall {
		t.Fatal("failed to place small entry in shard 0")
	}

	before := cache.residentBytes.Load()
	cache.memTrimFloorCap = before - (smallBytes + 16)
	if gotFloor := cache.memTrimFloorBytes(simLimit); gotFloor != cache.memTrimFloorCap {
		t.Fatalf("memTrimFloorBytes=%d want %d (maxBytes/4=%d limit/16=%d)",
			gotFloor, cache.memTrimFloorCap, maxBytes/4, simLimit/16)
	}

	var chunkCount atomic.Int32
	cache.testEvictColdChunkFn = func(int64, int, int, bool) {
		chunkCount.Add(1)
	}
	cache.memLimitFn = func() int64 { return simLimit }
	cache.memUsageFn = func() (int64, uint64, bool) { return simLimit - (1 << 20), 1, true }

	cache.maybeTrimForMemoryLimit()
	cache.trimWG.Wait()

	if got := chunkCount.Load(); got < 16 {
		t.Fatalf("expected >=16 bounded chunks to traverse %d oversized entries, got %d", oversizedCount, got)
	}
	if _, ok := cache.getGranuleCompact(smallKey); ok {
		t.Fatal("background scan falsely exhausted before reaching fitting entry past 65,536 oversized entries")
	}
	if st := cache.Stats(); st.ActiveEntries != oversizedCount {
		t.Fatalf("expected %d oversized entries retained, got %d", oversizedCount, st.ActiveEntries)
	}
	assertColumnBlockCacheInvariants(t, cache)
}

func TestColumnBlockCache_FloorReachedShortCircuitsRemainingShardsAndEntries(t *testing.T) {
	// Populate 64 shards with 1,001 equal-sized entries and configure minFloor
	// to exactly 1,000 entries. Once the 1 oldest entry is evicted and
	// residentBytes == minFloor, the chunk must stop immediately without
	// scanning the remaining 1,000 entries or locking the remaining shards.
	const (
		totalEntries = 1001
		maxBytes     = int64(32 << 20)
		simLimit     = int64(128 << 20)
	)
	cache := newColumnBlockCacheWithShardCount(maxBytes, 64)
	defer cache.Close()

	vals := make([]int64, 128) // ~1 KiB
	vals[0] = int64(1) << 40
	cid := cache.internCol("floor_shortcircuit")
	pk := i5BlockCachePartKey("/tmp/floor_shortcircuit", "ns", 1, 0)
	cp := cache.internPartKey(pk)

	var entryBytes int64
	for gidx := int32(0); gidx < totalEntries; gidx++ {
		ck := columnBlockCompactKey{part: cp, colID: cid, granuleIdx: gidx, kind: columnBlockCacheKindGranule}
		g := newColumnBlockCachedInt64Granule(vals, nil, nil)
		entryBytes = g.approxBytes
		if !cache.putGranuleCompact(ck, g) {
			t.Fatalf("put granule %d failed", gidx)
		}
	}

	minFloor := int64(totalEntries-1) * entryBytes
	cache.memTrimFloorCap = minFloor
	if got := cache.memTrimFloorBytes(simLimit); got != minFloor {
		t.Fatalf("memTrimFloorBytes=%d want %d", got, minFloor)
	}

	var chunks int
	var lastInspected, lastLocks int
	var lastIncomp bool
	cache.testEvictColdChunkFn = func(_ int64, inspected, locks int, incomp bool) {
		chunks++
		lastInspected = inspected
		lastLocks = locks
		lastIncomp = incomp
	}
	cache.memLimitFn = func() int64 { return simLimit }
	cache.memUsageFn = func() (int64, uint64, bool) { return simLimit - (1 << 20), 1, true }

	cache.maybeTrimForMemoryLimit()
	cache.trimWG.Wait()

	if chunks != 1 {
		t.Fatalf("expected 1 synchronous chunk, got %d", chunks)
	}
	if lastIncomp {
		t.Fatal("expected incomplete=false when residentBytes hits minFloor")
	}
	if lastInspected > 2 || lastLocks > 2 {
		t.Fatalf("trim did not short-circuit at floor: inspected=%d locks=%d (want <=2)", lastInspected, lastLocks)
	}
	if got := cache.residentBytes.Load(); got != minFloor {
		t.Fatalf("residentBytes=%d want exact minFloor=%d", got, minFloor)
	}
	assertColumnBlockCacheInvariants(t, cache)
}

func TestColumnBlockCache_BackgroundTrimRechecksPressureLimitAndPostEvictionGCCycle(t *testing.T) {
	const granInt64s = 2048 // ~16 KiB
	makeGran := func(seed int64) *columnBlockCachedGranule {
		vals := make([]int64, granInt64s)
		vals[0] = (int64(1) << 40) + seed
		return newColumnBlockCachedInt64Granule(vals, nil, nil)
	}
	populate720 := func(t *testing.T, cache *columnBlockCache) int64 {
		t.Helper()
		cid := cache.internCol("bg_recheck")
		pk := i5BlockCachePartKey("/tmp/bg_recheck", "ns", 1, 0)
		cp := cache.internPartKey(pk)
		var entryBytes int64
		for gidx := int32(0); gidx < 720; gidx++ {
			ck := columnBlockCompactKey{part: cp, colID: cid, granuleIdx: gidx, kind: columnBlockCacheKindGranule}
			g := makeGran(int64(gidx + 1))
			entryBytes = g.approxBytes
			if !cache.putGranuleCompact(ck, g) {
				t.Fatalf("put granule %d failed", gidx)
			}
		}
		return entryBytes
	}

	t.Run("stops_when_gc_relieves_pressure_between_chunks", func(t *testing.T) {
		const (
			maxBytes = int64(32 << 20)
			simLimit = int64(20 << 20) // highWater = 15.6 MiB, targetUsed = 13 MiB, floor = 1.25 MiB
		)
		cache := newColumnBlockCacheWithShardCount(maxBytes, 4)
		defer cache.Close()
		populate720(t, cache)

		var memLimit atomic.Int64
		var memUsed atomic.Int64
		var gcCycle atomic.Uint64
		memLimit.Store(simLimit)
		memUsed.Store(19 << 20)
		gcCycle.Store(1)

		var chunkCalls atomic.Int32
		cache.testEvictColdChunkFn = func(int64, int, int, bool) {
			if chunkCalls.Add(1) == 1 {
				// Simulate a GC cycle completing right after the foreground chunk,
				// relieving memory pressure below high-water (15.6 MiB).
				gcCycle.Store(2)
				memUsed.Store(14 << 20)
			}
		}
		cache.memLimitFn = func() int64 { return memLimit.Load() }
		cache.memUsageFn = func() (int64, uint64, bool) { return memUsed.Load(), gcCycle.Load(), true }

		cache.maybeTrimForMemoryLimit()
		cache.trimWG.Wait()

		if got := chunkCalls.Load(); got != 1 {
			t.Fatalf("expected background worker to stop without running chunk 2 after GC relief, got %d chunks", got)
		}
		if active := cache.Stats().ActiveEntries; active < 150 {
			t.Fatalf("expected remaining entries to survive after GC relief, got active=%d", active)
		}
		assertColumnBlockCacheInvariants(t, cache)
	})

	t.Run("stops_when_memlimit_raised_or_disabled_between_chunks", func(t *testing.T) {
		for _, tc := range []struct {
			name     string
			newLimit int64
		}{
			{name: "raised_above_usage", newLimit: 40 << 20},
			{name: "disabled_maxint64", newLimit: math.MaxInt64},
		} {
			t.Run(tc.name, func(t *testing.T) {
				const (
					maxBytes = int64(32 << 20)
					simLimit = int64(20 << 20)
				)
				cache := newColumnBlockCacheWithShardCount(maxBytes, 4)
				defer cache.Close()
				populate720(t, cache)

				var memLimit atomic.Int64
				memLimit.Store(simLimit)
				var chunkCalls atomic.Int32
				cache.testEvictColdChunkFn = func(int64, int, int, bool) {
					if chunkCalls.Add(1) == 1 {
						memLimit.Store(tc.newLimit)
					}
				}
				cache.memLimitFn = func() int64 { return memLimit.Load() }
				cache.memUsageFn = func() (int64, uint64, bool) { return 19 << 20, 1, true }

				cache.maybeTrimForMemoryLimit()
				cache.trimWG.Wait()

				if got := chunkCalls.Load(); got != 1 {
					t.Fatalf("expected background worker to stop after limit change (%s), got %d chunks", tc.name, got)
				}
				if active := cache.Stats().ActiveEntries; active < 150 {
					t.Fatalf("expected remaining entries to survive after limit change, got active=%d", active)
				}
				assertColumnBlockCacheInvariants(t, cache)
			})
		}
	})

	t.Run("records_post_eviction_gc_cycle_for_gc_guard", func(t *testing.T) {
		const (
			maxBytes = int64(32 << 20)
			simLimit = int64(20 << 20)
		)
		cache := newColumnBlockCacheWithShardCount(maxBytes, 4)
		defer cache.Close()
		populate720(t, cache)

		var gcCycle atomic.Uint64
		gcCycle.Store(1)
		var bumped sync.Once
		// Simulate GC advancing from cycle 1 -> 5 while eviction is in progress.
		cache.testEvictColdPassHook = func(pass int) {
			if pass == 0 {
				bumped.Do(func() {
					gcCycle.Store(5)
				})
			}
		}
		cache.memLimitFn = func() int64 { return simLimit }
		cache.memUsageFn = func() (int64, uint64, bool) { return 17 << 20, gcCycle.Load(), true }

		cache.maybeTrimForMemoryLimit()
		cache.trimWG.Wait()

		if got := cache.lastTrimGCCycle.Load(); got != 5 {
			t.Fatalf("lastTrimGCCycle=%d want post-eviction cycle 5", got)
		}
		// Another call in cycle 5 must be blocked by the GC guard (zero over-eviction).
		after := cache.residentBytes.Load()
		cache.maybeTrimForMemoryLimit()
		cache.trimWG.Wait()
		if got := cache.residentBytes.Load(); got != after {
			t.Fatalf("post-eviction GC guard failed to block re-trim in cycle 5: before=%d after=%d", after, got)
		}
		assertColumnBlockCacheInvariants(t, cache)
	})

	t.Run("overlapping_gc_inside_chunk_preserves_credit_and_guards_plus2", func(t *testing.T) {
		const (
			maxBytes = int64(32 << 20)
			simLimit = int64(20 << 20) // highWater = 15.6 MiB, targetUsed = 13 MiB, floor = 1.25 MiB
		)
		cache := newColumnBlockCacheWithShardCount(maxBytes, 4)
		defer cache.Close()

		// Populate 1,000 entries (~16.6 MiB) so an excess of 10 MiB (~610 entries)
		// leaves ~390 entries if credit is preserved, vs draining to floor if double-trimmed.
		cid := cache.internCol("overlap_gc")
		pk := i5BlockCachePartKey("/tmp/overlap_gc", "ns", 1, 0)
		cp := cache.internPartKey(pk)
		var entryBytes int64
		for gidx := int32(0); gidx < 1000; gidx++ {
			ck := columnBlockCompactKey{part: cp, colID: cid, granuleIdx: gidx, kind: columnBlockCacheKindGranule}
			g := makeGran(int64(gidx + 1))
			entryBytes = g.approxBytes
			if !cache.putGranuleCompact(ck, g) {
				t.Fatalf("put granule %d failed", gidx)
			}
		}

		var gcCycle atomic.Uint64
		gcCycle.Store(1)
		var bumped sync.Once
		// Advance gcCycle 1 -> 2 *inside* chunk 0 while runtimeUsed stays 23 MiB (excess = 10 MiB).
		cache.testEvictColdPassHook = func(pass int) {
			if pass == 0 {
				bumped.Do(func() {
					gcCycle.Store(2)
				})
			}
		}
		before := cache.residentBytes.Load()
		cache.memLimitFn = func() int64 { return simLimit }
		cache.memUsageFn = func() (int64, uint64, bool) { return 23 << 20, gcCycle.Load(), true }

		cache.maybeTrimForMemoryLimit()
		cache.trimWG.Wait()

		// Background chunk 1 must preserve foreground's estimatedReclaimed credit
		// (since gcCycle=2 < postCycle+2=4) and shed only the remaining ~1.6 MiB,
		// NOT double-trim 10 MiB again.
		after := cache.residentBytes.Load()
		freed := before - after
		if freed < (10<<20) || freed > (11<<20) {
			t.Fatalf("overlapping GC caused double-trim or shortfall: freed=%d (want ~10 MiB, entryBytes=%d)", freed, entryBytes)
		}
		if got := cache.lastTrimGCCycle.Load(); got != 2 {
			t.Fatalf("lastTrimGCCycle=%d want 2", got)
		}
		if got := cache.minNextTrimGCCycle.Load(); got != 4 {
			t.Fatalf("minNextTrimGCCycle=%d want 4 (postCycle+2)", got)
		}
		// Calls at cycle 2 and potentially overlapping cycle 3 (postCycle+1) must be blocked.
		for _, blockedCycle := range []uint64{2, 3} {
			gcCycle.Store(blockedCycle)
			cache.maybeTrimForMemoryLimit()
			cache.trimWG.Wait()
			if got := cache.residentBytes.Load(); got != after {
				t.Fatalf("call at guarded cycle %d evicted more bytes: before=%d after=%d", blockedCycle, after, got)
			}
		}
		// Full post-eviction cycle 4 (postCycle+2) is allowed to trim again.
		gcCycle.Store(4)
		cache.maybeTrimForMemoryLimit()
		cache.trimWG.Wait()
		if got := cache.residentBytes.Load(); got >= after {
			t.Fatalf("expected trim to proceed at cycle 4 (postCycle+2): before=%d after=%d", after, got)
		}
		assertColumnBlockCacheInvariants(t, cache)
	})

	t.Run("between_chunks_plus1_preserves_credit_and_plus2_rechecks_borrowed_payloads", func(t *testing.T) {
		for _, tc := range []struct {
			name        string
			nextCycle   uint64
			wantMaxFree int64
			wantMinFree int64
		}{
			{
				name:        "postCycle_plus1_preserves_credit",
				nextCycle:   2, // 1 + 1 < 3: credit preserved, sheds ~10 MiB total (no double-trim)
				wantMinFree: 10 << 20,
				wantMaxFree: 11 << 20,
			},
			{
				name:        "postCycle_plus2_discards_unreclaimed_borrowed_credit",
				nextCycle:   3, // 1 + 2 >= 3: full GC completed with memUsed unchanged -> sheds remaining entries down toward floor
				wantMinFree: 14 << 20,
				wantMaxFree: 16 << 20,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				const (
					maxBytes = int64(32 << 20)
					simLimit = int64(20 << 20) // targetUsed = 13 MiB, floor = 1.25 MiB
				)
				cache := newColumnBlockCacheWithShardCount(maxBytes, 4)
				defer cache.Close()

				cid := cache.internCol("borrowed_gc")
				pk := i5BlockCachePartKey("/tmp/borrowed_gc", "ns", 1, 0)
				cp := cache.internPartKey(pk)
				placed := 0
				for gidx := int32(0); placed < 1000; gidx++ {
					ck := columnBlockCompactKey{part: cp, colID: cid, granuleIdx: gidx, kind: columnBlockCacheKindGranule}
					if cache.shardIndexCompact(ck) != 0 {
						continue
					}
					if !cache.putGranuleCompact(ck, makeGran(int64(placed+1))) {
						t.Fatalf("put granule %d failed", placed)
					}
					placed++
				}
				before := cache.residentBytes.Load()

				// Call 1 (fg pre-chunk) and Call 2 (fg postCycle) return cycle 1 so
				// reclaimReadyCycle = 1 + 2 = 3. Call 3+ (bg chunk 1+) returns tc.nextCycle.
				var sampleCalls atomic.Int32
				cache.memLimitFn = func() int64 { return simLimit }
				cache.memUsageFn = func() (int64, uint64, bool) {
					if sampleCalls.Add(1) <= 2 {
						return 23 << 20, 1, true
					}
					return 23 << 20, tc.nextCycle, true
				}

				cache.maybeTrimForMemoryLimit()
				cache.trimWG.Wait()

				freed := before - cache.residentBytes.Load()
				if freed < tc.wantMinFree || freed > tc.wantMaxFree {
					t.Fatalf("%s: freed=%d want in [%d, %d]", tc.name, freed, tc.wantMinFree, tc.wantMaxFree)
				}
				assertColumnBlockCacheInvariants(t, cache)
			})
		}
	})

	t.Run("reclaimable_payload_excludes_retained_entry_overhead", func(t *testing.T) {
		const (
			maxBytes = int64(16 << 20)
			simLimit = int64(2 << 20) // highWater = 1.56 MiB, targetUsed = 1.30 MiB, floor = 128 KiB
		)
		cache := newColumnBlockCacheWithShardCount(maxBytes, 4)
		defer cache.Close()

		// Tiny granules: ~296 B approxBytes where 128 B is retained shard overhead
		// and only ~168 B is reclaimable payload (~43% overhead).
		cid := cache.internCol("small_overhead")
		pk := i5BlockCachePartKey("/tmp/small_overhead", "ns", 1, 0)
		cp := cache.internPartKey(pk)
		var entryBytes int64
		for gidx := int32(0); gidx < 3000; gidx++ {
			ck := columnBlockCompactKey{part: cp, colID: cid, granuleIdx: gidx, kind: columnBlockCacheKindGranule}
			g := newColumnBlockCachedInt64Granule([]int64{(int64(1) << 40) + int64(gidx)}, nil, nil)
			entryBytes = g.approxBytes
			if !cache.putGranuleCompact(ck, g) {
				t.Fatalf("put tiny granule %d failed", gidx)
			}
		}
		reclaimablePerEntry := entryBytes - columnBlockCacheEntryOverheadBytes
		if reclaimablePerEntry <= 0 || reclaimablePerEntry >= entryBytes {
			t.Fatalf("unexpected entryBytes=%d overhead=%d", entryBytes, columnBlockCacheEntryOverheadBytes)
		}

		// Request excess = 300 KiB (runtimeUsed = targetUsed + 300 KiB > highWater).
		targetUsed := (simLimit / 100) * columnBlockCacheMemTargetPct
		wantExcess := int64(300 << 10)
		cache.memLimitFn = func() int64 { return simLimit }
		cache.memUsageFn = func() (int64, uint64, bool) { return targetUsed + wantExcess, 1, true }

		cache.maybeTrimForMemoryLimit()
		cache.trimWG.Wait()

		evicted := int64(3000 - cache.Stats().ActiveEntries)
		evictedReclaimable := evicted * reclaimablePerEntry
		if evictedReclaimable < wantExcess {
			t.Fatalf("trim credited retained entry overhead: evicted=%d reclaimable=%d want>=%d (entryBytes=%d)",
				evicted, evictedReclaimable, wantExcess, entryBytes)
		}
		assertColumnBlockCacheInvariants(t, cache)
	})

	t.Run("zero_limit_partial_target_preserves_cursor_across_chunks", func(t *testing.T) {
		const (
			maxBytes = int64(64 << 20)
		)
		cache := newColumnBlockCacheWithShardCount(maxBytes, 4)
		defer cache.Close()

		cid := cache.internCol("zero_partial_bg")
		pk := i5BlockCachePartKey("/tmp/zero_partial_bg", "ns", 1, 0)
		cp := cache.internPartKey(pk)

		// Place 1,000 cold entries in shard 0 and 200 newer entries in shard 1.
		// Request 800 entries under GOMEMLIMIT=0 (remTarget < curCache -> drainAll=false)
		// so foreground evicts 512 entries and background finishes the remaining 288
		// without resetting the cursor on every chunk.
		gatherShard := func(targetShard, count int, startGIdx int32) ([]columnBlockCompactKey, int32) {
			out := make([]columnBlockCompactKey, 0, count)
			g := startGIdx
			for len(out) < count {
				ck := columnBlockCompactKey{part: cp, colID: cid, granuleIdx: g, kind: columnBlockCacheKindGranule}
				g++
				if cache.shardIndexCompact(ck) == targetShard {
					out = append(out, ck)
				}
			}
			return out, g
		}
		s0, nextG := gatherShard(0, 1000, 0)
		s1, _ := gatherShard(1, 200, nextG)

		var entryBytes int64
		for i, ck := range s0 {
			g := makeGran(int64(i + 1))
			entryBytes = g.approxBytes
			if !cache.putGranuleCompact(ck, g) {
				t.Fatalf("put shard 0 entry %d failed", i)
			}
		}
		for i, ck := range s1 {
			if !cache.putGranuleCompact(ck, makeGran(int64(10000+i))) {
				t.Fatalf("put shard 1 entry %d failed", i)
			}
		}

		wantEvict := int64(800)
		reclaimableBytes := entryBytes - columnBlockCacheEntryOverheadBytes
		var chunks atomic.Int32
		var totalInspected atomic.Int64
		cache.testEvictColdChunkFn = func(_ int64, inspected, _ int, _ bool) {
			chunks.Add(1)
			totalInspected.Add(int64(inspected))
		}
		cache.memLimitFn = func() int64 { return 0 }
		cache.memUsageFn = func() (int64, uint64, bool) { return wantEvict * reclaimableBytes, 1, true }

		cache.maybeTrimForMemoryLimit()
		cache.trimWG.Wait()

		if got := chunks.Load(); got < 2 {
			t.Fatalf("expected foreground + background chunks (>=2), got %d", got)
		}
		if insp := totalInspected.Load(); insp > 850 {
			t.Fatalf("excessive inspections=%d under GOMEMLIMIT=0 partial trim (possible cursor reset)", insp)
		}
		for i := 0; i < 800; i++ {
			if _, ok := cache.getGranuleCompact(s0[i]); ok {
				t.Fatalf("expected cold shard 0 entry %d to be evicted", i)
			}
		}
		for i := 800; i < len(s0); i++ {
			if _, ok := cache.getGranuleCompact(s0[i]); !ok {
				t.Fatalf("expected warmer shard 0 entry %d to remain resident", i)
			}
		}
		for i := 0; i < len(s1); i++ {
			if _, ok := cache.getGranuleCompact(s1[i]); !ok {
				t.Fatalf("expected hot shard 1 entry %d to remain resident", i)
			}
		}
		assertColumnBlockCacheInvariants(t, cache)
	})
}

func TestColumnBlockCache_ResumedEvictionsPreserveCursorPastOversizedPrefix(t *testing.T) {
	// Shard 0 holds 4,096 oversized entries at shard.tail followed by 200 fitting
	// small entries (> 64 per-lock eviction cap). When a resumed lock evicts up to
	// 64 small entries with oversizedSkips == 0 and releases the lock, it must save
	// victimIdx (!= shard.tail) back into cursor.resumeIdx[0] so the next pass/chunk
	// does NOT re-scan the 4,096 oversized prefix in O(K*M).
	const (
		oversizedCount = 4096
		fittingCount   = 200
		maxBytes       = int64(2 << 30) // maxBytes/4 = 512 MiB > ~336 MiB resident
		simLimit       = int64(8 << 30) // limit/16 = 512 MiB > ~336 MiB resident
	)
	cache := newColumnBlockCacheWithShardCount(maxBytes, 4)
	defer cache.Close()

	// Share read-only backing slices so 4,096 entries with ~82 KiB approxBytes
	// consume < 1 MiB of real heap while preserving distinct approxBytes.
	bigVals := make([]int64, 10240) // 80 KiB payload -> ~82 KiB approxBytes
	bigVals[0] = int64(1) << 40
	smallVals := []int64{int64(1) << 40} // ~300 B approxBytes

	cid := cache.internCol("resumed_cursor_linear")
	pk := i5BlockCachePartKey("/tmp/resumed_cursor_linear", "ns", 1, 0)
	cp := cache.internPartKey(pk)

	var bigBytes int64
	var smallBytes int64
	var gidx int32
	placedBig := 0
	for placedBig < oversizedCount && gidx < 200000 {
		ck := columnBlockCompactKey{part: cp, colID: cid, granuleIdx: gidx, kind: columnBlockCacheKindGranule}
		gidx++
		if cache.shardIndexCompact(ck) != 0 {
			continue
		}
		g := newColumnBlockCachedInt64Granule(bigVals, nil, nil)
		bigBytes = g.approxBytes
		if !cache.putGranuleCompact(ck, g) {
			t.Fatalf("put big granule %d failed", placedBig)
		}
		placedBig++
	}
	if placedBig != oversizedCount {
		t.Fatalf("placed only %d/%d big granules", placedBig, oversizedCount)
	}

	smallKeys := make([]columnBlockCompactKey, 0, fittingCount)
	for len(smallKeys) < fittingCount && gidx < 250000 {
		ck := columnBlockCompactKey{part: cp, colID: cid, granuleIdx: gidx, kind: columnBlockCacheKindGranule}
		gidx++
		if cache.shardIndexCompact(ck) != 0 {
			continue
		}
		g := newColumnBlockCachedInt64Granule(smallVals, nil, nil)
		smallBytes = g.approxBytes
		if !cache.putGranuleCompact(ck, g) {
			t.Fatalf("put small granule %d failed", len(smallKeys))
		}
		smallKeys = append(smallKeys, ck)
	}
	if len(smallKeys) != fittingCount {
		t.Fatalf("placed only %d/%d small granules", len(smallKeys), fittingCount)
	}

	availNeed := int64(fittingCount)*smallBytes + 64
	if availNeed >= bigBytes {
		t.Fatalf("expected availNeed (%d) < bigBytes (%d)", availNeed, bigBytes)
	}
	before := cache.residentBytes.Load()
	cache.memTrimFloorCap = before - availNeed
	if got := cache.memTrimFloorBytes(simLimit); got != cache.memTrimFloorCap {
		t.Fatalf("memTrimFloorBytes=%d want %d", got, cache.memTrimFloorCap)
	}

	var totalInspected atomic.Int64
	cache.testEvictColdChunkFn = func(_ int64, inspected, _ int, _ bool) {
		totalInspected.Add(int64(inspected))
	}
	cache.memLimitFn = func() int64 { return simLimit }
	cache.memUsageFn = func() (int64, uint64, bool) { return simLimit - (1 << 20), 1, true }

	cache.maybeTrimForMemoryLimit()
	cache.trimWG.Wait()

	// Without cursor preservation on resumed evictions, re-scanning the 4,096
	// oversized prefix on each 64-entry lock cap would inspect >16,000 candidates.
	if insp := totalInspected.Load(); insp > oversizedCount+fittingCount+256 {
		t.Fatalf("resumed evictions re-scanned oversized prefix: inspected=%d want <=%d",
			insp, oversizedCount+fittingCount+256)
	}
	for i, ck := range smallKeys {
		if _, ok := cache.getGranuleCompact(ck); ok {
			t.Fatalf("expected fitting small granule %d to be evicted", i)
		}
	}
	if st := cache.Stats(); st.ActiveEntries != oversizedCount {
		t.Fatalf("expected %d oversized entries retained, got %d", oversizedCount, st.ActiveEntries)
	}
	assertColumnBlockCacheInvariants(t, cache)
}

func TestColumnBlockCache_SweepPreservesWatermarkAcrossShardLockCapAndChunkBoundary(t *testing.T) {
	// 5 populated shards with equal-sized entries inserted in exact age order:
	//   shard 0: [1, 300]
	//   shard 1: [2..199] (198 entries)
	//   shard 2: [200]
	//   shard 3: [500]
	//   shard 4: [600]
	// Initial median watermark is 200. A 66-entry trim evicts 1 from shard 0 and
	// 2..65 from shard 1 (hitting the 64-evict per-shard lock cap). Re-entering
	// shard 1 (or resuming across a chunk boundary) must preserve watermark=200
	// and sweep position so entry 66 is evicted from shard 1 and warmer entry 300
	// in shard 0 survives.
	setupFiveShards := func(t *testing.T) (
		cache *columnBlockCache,
		k1, k300, k200, k500, k600 columnBlockCompactKey,
		s1Keys []columnBlockCompactKey,
		entryBytes int64,
	) {
		t.Helper()
		cache = newColumnBlockCacheWithShardCount(32<<20, 8)
		vals := make([]int64, 512) // ~4 KiB shared read-only payload
		vals[0] = int64(1) << 40
		cid := cache.internCol("sweep_wm_5")
		pk := i5BlockCachePartKey("/tmp/sweep_wm_5", "ns", 1, 0)
		cp := cache.internPartKey(pk)

		gather := func(targetShard, count int, startGIdx int32) ([]columnBlockCompactKey, int32) {
			out := make([]columnBlockCompactKey, 0, count)
			g := startGIdx
			for len(out) < count {
				ck := columnBlockCompactKey{part: cp, colID: cid, granuleIdx: g, kind: columnBlockCacheKindGranule}
				g++
				if cache.shardIndexCompact(ck) == targetShard {
					out = append(out, ck)
				}
			}
			return out, g
		}
		var nextG int32
		s0, nextG := gather(0, 2, nextG)
		s1Keys, nextG = gather(1, 198, nextG)
		s2, nextG := gather(2, 1, nextG)
		s3, nextG := gather(3, 1, nextG)
		s4, _ := gather(4, 1, nextG)

		put := func(ck columnBlockCompactKey) {
			g := newColumnBlockCachedInt64Granule(vals, nil, nil)
			entryBytes = g.approxBytes
			if !cache.putGranuleCompact(ck, g) {
				t.Fatalf("put key %+v failed", ck)
			}
		}
		k1, k300 = s0[0], s0[1]
		k200, k500, k600 = s2[0], s3[0], s4[0]

		// Insert in strict chronological order: 1, 2..199, 200, 300, 500, 600.
		put(k1)
		for _, ck := range s1Keys {
			put(ck)
		}
		put(k200)
		put(k300)
		put(k500)
		put(k600)
		return cache, k1, k300, k200, k500, k600, s1Keys, entryBytes
	}

	assertEvicted1And2Through66 := func(
		t *testing.T,
		cache *columnBlockCache,
		k1, k300, k200, k500, k600 columnBlockCompactKey,
		s1Keys []columnBlockCompactKey,
	) {
		t.Helper()
		if _, ok := cache.getGranuleCompact(k1); ok {
			t.Fatal("expected oldest entry 1 (shard 0) to be evicted")
		}
		for i := 0; i < 65; i++ {
			if _, ok := cache.getGranuleCompact(s1Keys[i]); ok {
				t.Fatalf("expected shard 1 entry %d (ts=%d) to be evicted", i, i+2)
			}
		}
		if _, ok := cache.getGranuleCompact(s1Keys[65]); !ok {
			t.Fatal("expected shard 1 entry ts=67 to survive")
		}
		if _, ok := cache.getGranuleCompact(k300); !ok {
			t.Fatal("warmer shard 0 entry ts=300 was evicted while colder shard 1 entries remained")
		}
		if _, ok := cache.getGranuleCompact(k200); !ok {
			t.Fatal("expected shard 2 entry ts=200 to survive")
		}
		if _, ok := cache.getGranuleCompact(k500); !ok {
			t.Fatal("expected shard 3 entry ts=500 to survive")
		}
		if _, ok := cache.getGranuleCompact(k600); !ok {
			t.Fatal("expected shard 4 entry ts=600 to survive")
		}
		assertColumnBlockCacheInvariants(t, cache)
	}

	t.Run("single_chunk_5_shards_lock_cap", func(t *testing.T) {
		cache, k1, k300, k200, k500, k600, s1Keys, entryBytes := setupFiveShards(t)
		defer cache.Close()

		want := 66 * entryBytes
		freed := cache.evictColdBytes(want, want)
		if freed != want {
			t.Fatalf("evictColdBytes freed=%d want %d", freed, want)
		}
		assertEvicted1And2Through66(t, cache, k1, k300, k200, k500, k600, s1Keys)
	})

	t.Run("across_chunk_boundary_max_evicts", func(t *testing.T) {
		cache, k1, k300, k200, k500, k600, s1Keys, entryBytes := setupFiveShards(t)
		defer cache.Close()

		want := 66 * entryBytes
		var cur evictColdScanCursor
		cur.init(len(cache.shards), false)

		freed1, _, incomp1 := cache.evictColdBytesChunk(want, want, 0, false, &cur, 64, 65, 512, 64)
		if freed1 != 65*entryBytes || !incomp1 {
			t.Fatalf("chunk 1 freed=%d (want %d) incomp=%v (want true)", freed1, 65*entryBytes, incomp1)
		}
		if !cur.hasSweep || cur.sweepNextShard != 1 {
			t.Fatalf("expected saved sweep at shard 1, got hasSweep=%v nextShard=%d", cur.hasSweep, cur.sweepNextShard)
		}
		bgCur := cur.clone()
		freed2, _, incomp2 := cache.evictColdBytesChunk(want-freed1, want-freed1, 0, false, bgCur, 0, 512, 4096, 256)
		if freed2 != entryBytes || incomp2 {
			t.Fatalf("chunk 2 freed=%d (want %d) incomp=%v (want false)", freed2, entryBytes, incomp2)
		}
		assertEvicted1And2Through66(t, cache, k1, k300, k200, k500, k600, s1Keys)
	})

	t.Run("across_chunk_boundary_max_shard_locks", func(t *testing.T) {
		cache, k1, k300, k200, k500, k600, s1Keys, entryBytes := setupFiveShards(t)
		defer cache.Close()

		want := 66 * entryBytes
		var cur evictColdScanCursor
		cur.init(len(cache.shards), false)

		// Lock 1: shard 0 (evicts 1). Lock 2: shard 1 (evicts 2..65, hits 64 cap -> i-- -> maxShardLocks=2 fires at shard 1).
		freed1, _, incomp1 := cache.evictColdBytesChunk(want, want, 0, false, &cur, 64, 512, 512, 2)
		if freed1 != 65*entryBytes || !incomp1 {
			t.Fatalf("chunk 1 freed=%d (want %d) incomp=%v (want true)", freed1, 65*entryBytes, incomp1)
		}
		if !cur.hasSweep || cur.sweepNextShard != 1 {
			t.Fatalf("expected saved sweep at shard 1, got hasSweep=%v nextShard=%d", cur.hasSweep, cur.sweepNextShard)
		}
		bgCur := cur.clone()
		freed2, _, incomp2 := cache.evictColdBytesChunk(want-freed1, want-freed1, 0, false, bgCur, 0, 512, 4096, 256)
		if freed2 != entryBytes || incomp2 {
			t.Fatalf("chunk 2 freed=%d (want %d) incomp=%v (want false)", freed2, entryBytes, incomp2)
		}
		assertEvicted1And2Through66(t, cache, k1, k300, k200, k500, k600, s1Keys)
	})
}

func TestColumnBlockCache_TrimCASContentionYieldsShardLockAndBoundsForeground(t *testing.T) {
	setupCache := func(t *testing.T) (*columnBlockCache, columnBlockCompactKey, int64, int64) {
		t.Helper()
		const (
			maxBytes = int64(16 << 20)
			simLimit = int64(32 << 20) // minFloor = 2 MiB
		)
		cache := newColumnBlockCacheWithShardCount(maxBytes, 4)
		vals := make([]int64, 2048) // ~16 KiB
		vals[0] = int64(1) << 40
		cid := cache.internCol("cas_contend")
		pk := i5BlockCachePartKey("/tmp/cas_contend", "ns", 1, 0)
		cp := cache.internPartKey(pk)

		var entryBytes int64
		var oldestKey columnBlockCompactKey
		placed := 0
		for gidx := int32(0); placed < 150; gidx++ {
			ck := columnBlockCompactKey{part: cp, colID: cid, granuleIdx: gidx, kind: columnBlockCacheKindGranule}
			if cache.shardIndexCompact(ck) != 0 {
				continue
			}
			g := newColumnBlockCachedInt64Granule(vals, nil, nil)
			entryBytes = g.approxBytes
			if !cache.putGranuleCompact(ck, g) {
				t.Fatalf("put granule %d failed", placed)
			}
			if placed == 0 {
				oldestKey = ck
			}
			placed++
		}
		return cache, oldestKey, simLimit, entryBytes
	}

	t.Run("recovers_and_evicts_cold_entry_after_contention", func(t *testing.T) {
		cache, oldestKey, simLimit, entryBytes := setupCache(t)
		defer cache.Close()

		// Force 2 full 8-retry CAS contentions (16 attempts) before allowing CAS to succeed.
		var attempts atomic.Int32
		cache.testTrimCASContendHook = func(int) bool {
			return attempts.Add(1) <= int32(2*columnBlockCacheMaxTrimCASRetries)
		}
		var totalLocks atomic.Int32
		cache.testEvictColdChunkFn = func(_ int64, _, locks int, _ bool) {
			totalLocks.Add(int32(locks))
		}
		targetUsed := (simLimit / 100) * columnBlockCacheMemTargetPct
		cache.memLimitFn = func() int64 { return simLimit }
		cache.memUsageFn = func() (int64, uint64, bool) { return targetUsed + (5 << 20), 1, true }

		cache.maybeTrimForMemoryLimit()
		cache.trimWG.Wait()

		if locks := totalLocks.Load(); locks < 3 {
			t.Fatalf("expected >=3 shard lock acquisitions across contention yields, got %d", locks)
		}
		if _, ok := cache.getGranuleCompact(oldestKey); ok {
			t.Fatal("coldest entry was skipped instead of retried and evicted after CAS contention")
		}
		if got := cache.residentBytes.Load(); got < cache.memTrimFloorBytes(simLimit) {
			t.Fatalf("residentBytes=%d dropped below floor=%d (entryBytes=%d)", got, cache.memTrimFloorBytes(simLimit), entryBytes)
		}
		assertColumnBlockCacheInvariants(t, cache)
	})

	t.Run("foreground_bounded_and_hands_off_to_background_under_heavy_contention", func(t *testing.T) {
		cache, oldestKey, simLimit, _ := setupCache(t)
		defer cache.Close()

		var allowSucceed atomic.Bool
		cache.testTrimCASContendHook = func(int) bool {
			return !allowSucceed.Load()
		}
		var mu sync.Mutex
		type chunkRec struct {
			freed  int64
			locks  int
			incomp bool
		}
		var chunks []chunkRec
		cache.testEvictColdChunkFn = func(freed int64, _, locks int, incomp bool) {
			mu.Lock()
			chunks = append(chunks, chunkRec{freed: freed, locks: locks, incomp: incomp})
			n := len(chunks)
			mu.Unlock()
			if n == 1 {
				// Let the background worker succeed once foreground yields.
				allowSucceed.Store(true)
			}
		}
		targetUsed := (simLimit / 100) * columnBlockCacheMemTargetPct
		cache.memLimitFn = func() int64 { return simLimit }
		cache.memUsageFn = func() (int64, uint64, bool) { return targetUsed + (5 << 20), 1, true }

		cache.maybeTrimForMemoryLimit()
		cache.trimWG.Wait()

		mu.Lock()
		got := append([]chunkRec(nil), chunks...)
		mu.Unlock()
		if len(got) < 2 {
			t.Fatalf("expected foreground handoff + background completion (>=2 chunks), got %+v", got)
		}
		if got[0].locks > columnBlockCacheForegroundMaxShardLocks || got[0].freed != 0 || !got[0].incomp {
			t.Fatalf("unexpected foreground contended chunk: %+v", got[0])
		}
		if _, ok := cache.getGranuleCompact(oldestKey); ok {
			t.Fatal("expected background worker to evict coldest entry once contention cleared")
		}
		assertColumnBlockCacheInvariants(t, cache)
	})

	t.Run("continuous_contention_terminates_cleanly", func(t *testing.T) {
		cache, _, simLimit, _ := setupCache(t)
		defer cache.Close()

		cache.testTrimCASContendHook = func(int) bool { return true }
		var chunks atomic.Int32
		cache.testEvictColdChunkFn = func(int64, int, int, bool) { chunks.Add(1) }
		targetUsed := (simLimit / 100) * columnBlockCacheMemTargetPct
		cache.memLimitFn = func() int64 { return simLimit }
		cache.memUsageFn = func() (int64, uint64, bool) { return targetUsed + (5 << 20), 1, true }

		cache.maybeTrimForMemoryLimit()
		cache.trimWG.Wait()

		if got := chunks.Load(); got == 0 || got > columnBlockCacheMaxContendedNoFreeChunks {
			t.Fatalf("expected bounded termination in 1..%d chunks, got %d", columnBlockCacheMaxContendedNoFreeChunks, got)
		}
		assertColumnBlockCacheInvariants(t, cache)
	})
}

func TestColumnBlockCache_BackgroundReopensSkippedShardWhenHeadroomGrows(t *testing.T) {
	// Shard 0 holds 1 cold ~6 MiB entry (ts=1); shard 1 holds 600 warmer ~4 KiB
	// entries (ts=2..601). Foreground starts with ~4 MiB headroom above minFloor,
	// skips the 6 MiB entry in shard 0, and hits maxEvicts=512 in shard 1.
	setup := func(t *testing.T) (
		cache *columnBlockCache,
		bigKey columnBlockCompactKey,
		smallKeys []columnBlockCompactKey,
		simLimit int64,
	) {
		t.Helper()
		const (
			maxBytes = int64(64 << 20)
		)
		simLimit = int64(256 << 20) // maxBytes/4 = 16 MiB, limit/16 = 16 MiB
		cache = newColumnBlockCacheWithShardCount(maxBytes, 4)

		bigVals := make([]int64, 768<<10) // 6 MiB payload (shared read-only)
		bigVals[0] = int64(1) << 40
		smallVals := make([]int64, 512) // 4 KiB payload (shared read-only)
		smallVals[0] = int64(1) << 40

		cid := cache.internCol("reopen_headroom")
		pk := i5BlockCachePartKey("/tmp/reopen_headroom", "ns", 1, 0)
		cp := cache.internPartKey(pk)

		var gidx int32
		foundBig := false
		for !foundBig {
			ck := columnBlockCompactKey{part: cp, colID: cid, granuleIdx: gidx, kind: columnBlockCacheKindGranule}
			gidx++
			if cache.shardIndexCompact(ck) == 0 {
				if !cache.putGranuleCompact(ck, newColumnBlockCachedInt64Granule(bigVals, nil, nil)) {
					t.Fatal("put big cold granule failed")
				}
				bigKey = ck
				foundBig = true
			}
		}
		smallKeys = make([]columnBlockCompactKey, 0, 600)
		for len(smallKeys) < 600 {
			ck := columnBlockCompactKey{part: cp, colID: cid, granuleIdx: gidx, kind: columnBlockCacheKindGranule}
			gidx++
			if cache.shardIndexCompact(ck) == 1 {
				if !cache.putGranuleCompact(ck, newColumnBlockCachedInt64Granule(smallVals, nil, nil)) {
					t.Fatalf("put small granule %d failed", len(smallKeys))
				}
				smallKeys = append(smallKeys, ck)
			}
		}
		// Initial resident ~8.4 MiB. Set floor to resident - 4 MiB so initial
		// avail = 4 MiB (< 6 MiB big entry, > 512 * 4 KiB = ~2.1 MiB).
		before := cache.residentBytes.Load()
		cache.memTrimFloorCap = before - (4 << 20)
		if got := cache.memTrimFloorBytes(simLimit); got != cache.memTrimFloorCap {
			t.Fatalf("memTrimFloorBytes=%d want %d", got, cache.memTrimFloorCap)
		}
		return cache, bigKey, smallKeys, simLimit
	}

	t.Run("reopens_skipped_cold_entry_when_admissions_raise_headroom", func(t *testing.T) {
		cache, bigKey, smallKeys, simLimit := setup(t)
		defer cache.Close()

		// Admit +4.3 MiB into shard 2 right after foreground chunk completes,
		// raising avail from ~1.86 MiB to ~6.16 MiB (> 6.00 MiB) without changing
		// minFloor. After background reopens shard 0 and evicts the 6 MiB cold
		// entry first, only ~160 KiB of headroom remains so the newest warmer
		// entries in shard 1 and the newly admitted shard 2 entry survive.
		admitVals := make([]int64, 563200) // ~4.30 MiB payload
		admitVals[0] = int64(1) << 40
		cidAdmit := cache.internCol("reopen_admit")
		pkAdmit := i5BlockCachePartKey("/tmp/reopen_headroom", "ns", 2, 0)
		cpAdmit := cache.internPartKey(pkAdmit)
		var admitKey columnBlockCompactKey
		for gidx := int32(0); ; gidx++ {
			ck := columnBlockCompactKey{part: cpAdmit, colID: cidAdmit, granuleIdx: gidx, kind: columnBlockCacheKindGranule}
			if cache.shardIndexCompact(ck) == 2 {
				admitKey = ck
				break
			}
		}

		var chunks atomic.Int32
		cache.testEvictColdChunkFn = func(int64, int, int, bool) {
			if chunks.Add(1) == 1 {
				if !cache.putGranuleCompact(admitKey, newColumnBlockCachedInt64Granule(admitVals, nil, nil)) {
					t.Errorf("concurrent admission failed")
				}
			}
		}
		cache.memLimitFn = func() int64 { return simLimit }
		cache.memUsageFn = func() (int64, uint64, bool) { return simLimit - (1 << 20), 1, true }

		cache.maybeTrimForMemoryLimit()
		cache.trimWG.Wait()

		if _, ok := cache.getGranuleCompact(bigKey); ok {
			t.Fatal("expected background chunk to reopen shard 0 and evict 6 MiB cold entry after headroom grew")
		}
		// Remaining newest small entries in shard 1 and the newly admitted shard 2
		// entry should survive since the 6 MiB cold entry satisfied the target first.
		if _, ok := cache.getGranuleCompact(smallKeys[len(smallKeys)-1]); !ok {
			t.Fatal("expected newest warmer entry in shard 1 to survive")
		}
		if _, ok := cache.getGranuleCompact(admitKey); !ok {
			t.Fatal("expected newly admitted entry in shard 2 to survive")
		}
		assertColumnBlockCacheInvariants(t, cache)
	})

	t.Run("preserves_cursor_when_headroom_does_not_reach_min_skipped", func(t *testing.T) {
		cache, bigKey, smallKeys, simLimit := setup(t)
		defer cache.Close()

		var totalInspected atomic.Int64
		cache.testEvictColdChunkFn = func(_ int64, inspected, _ int, _ bool) {
			totalInspected.Add(int64(inspected))
		}
		cache.memLimitFn = func() int64 { return simLimit }
		cache.memUsageFn = func() (int64, uint64, bool) { return simLimit - (1 << 20), 1, true }

		cache.maybeTrimForMemoryLimit()
		cache.trimWG.Wait()

		if _, ok := cache.getGranuleCompact(bigKey); !ok {
			t.Fatal("6 MiB entry should remain resident when headroom never reaches 6 MiB")
		}
		if _, ok := cache.getGranuleCompact(smallKeys[len(smallKeys)-1]); ok {
			t.Fatal("expected smaller warmer entries in shard 1 to be evicted")
		}
		if insp := totalInspected.Load(); insp > 610 {
			t.Fatalf("unexpected re-scan when headroom did not increase: inspected=%d want <=610", insp)
		}
		assertColumnBlockCacheInvariants(t, cache)
	})
}

func TestColumnBlockCache_512ShardsMultiChunkSweepReachesLateShards(t *testing.T) {
	// On >128-core hosts (512 shards), foreground (64 shard locks) and background
	// (256 shard locks) sweeps can span multiple chunks. If shards 0..399 warm
	// concurrently after lock-free tailAccess sampling (yielding 0 frees across
	// the first 64 fg + 256 bg locks), the sweep must still continue to shards
	// 400..511 and evict the genuinely cold entries there.
	const (
		shardCount = 512
		maxBytes   = int64(64 << 20)
		simLimit   = int64(128 << 20)
	)
	cache := newColumnBlockCacheWithShardCount(maxBytes, shardCount)
	defer cache.Close()

	vals := make([]int64, 512) // ~4 KiB shared read-only payload
	vals[0] = int64(1) << 40
	cid := cache.internCol("sweep_512")
	pk := i5BlockCachePartKey("/tmp/sweep_512", "ns", 1, 0)
	cp := cache.internPartKey(pk)

	// Place 1 entry in each of the 512 shards.
	keys := make([]columnBlockCompactKey, shardCount)
	placed := make([]bool, shardCount)
	remaining := shardCount
	var entryBytes int64
	for gidx := int32(0); remaining > 0 && gidx < 200000; gidx++ {
		ck := columnBlockCompactKey{part: cp, colID: cid, granuleIdx: gidx, kind: columnBlockCacheKindGranule}
		si := cache.shardIndexCompact(ck)
		if placed[si] {
			continue
		}
		g := newColumnBlockCachedInt64Granule(vals, nil, nil)
		entryBytes = g.approxBytes
		if !cache.putGranuleCompact(ck, g) {
			t.Fatalf("put shard %d entry failed", si)
		}
		keys[si] = ck
		placed[si] = true
		remaining--
	}
	if remaining != 0 {
		t.Fatalf("failed to populate all 512 shards (%d missing)", remaining)
	}

	// Simulate concurrent hits warming shards 0..399 after lock-free tailAccess
	// was populated (stale tailAccess == 10 <= median watermark 10, live slot
	// lastAccess > 10), while shards 400..449 hold genuinely cold entries (ts=10)
	// and shards 450..511 hold warm entries (ts=1000). All 400 warmed shards lock
	// and yield 0 frees across 64 fg + 256 bg + 80 bg2 locks before reaching 400..449.
	for i := 0; i < 400; i++ {
		s := &cache.shards[i]
		s.mu.Lock()
		s.slots[s.tail].lastAccess = 1000000 + uint64(i)
		s.tailAccess.Store(10)
		s.mu.Unlock()
	}
	for i := 400; i < 450; i++ {
		s := &cache.shards[i]
		s.mu.Lock()
		s.slots[s.tail].lastAccess = 10
		s.tailAccess.Store(10)
		s.mu.Unlock()
	}
	for i := 450; i < 512; i++ {
		s := &cache.shards[i]
		s.mu.Lock()
		ts := uint64(1000 + i)
		s.slots[s.tail].lastAccess = ts
		s.tailAccess.Store(ts)
		s.mu.Unlock()
	}

	// Set floor to allow evicting up to 50 entries from shards 400..511.
	before := cache.residentBytes.Load()
	cache.memTrimFloorCap = before - 50*entryBytes
	if got := cache.memTrimFloorBytes(simLimit); got != cache.memTrimFloorCap {
		t.Fatalf("memTrimFloorBytes=%d want %d", got, cache.memTrimFloorCap)
	}

	var chunks atomic.Int32
	cache.testEvictColdChunkFn = func(int64, int, int, bool) {
		chunks.Add(1)
	}
	cache.memLimitFn = func() int64 { return simLimit }
	cache.memUsageFn = func() (int64, uint64, bool) { return simLimit - (1 << 20), 1, true }

	cache.maybeTrimForMemoryLimit()
	cache.trimWG.Wait()

	// Restore tailAccess on surviving warmed shards before checking invariants.
	for i := 0; i < 400; i++ {
		s := &cache.shards[i]
		s.mu.Lock()
		s.updateTailAccessLocked()
		s.mu.Unlock()
	}

	if got := chunks.Load(); got < 3 {
		t.Fatalf("expected >=3 bounded chunks to traverse 400 warmed shards (64 fg + 256 bg + remaining), got %d", got)
	}
	evictedLate := 0
	for i := 400; i < 512; i++ {
		if _, ok := cache.getGranuleCompact(keys[i]); !ok {
			evictedLate++
		}
	}
	if evictedLate == 0 {
		t.Fatal("512-shard multi-chunk sweep stopped before reaching cold victims in shards 400..511")
	}
	assertColumnBlockCacheInvariants(t, cache)
}

func TestColumnBlockCache_BackgroundRevisitsShardGainingEntriesDuringTrim(t *testing.T) {
	smallVals := make([]int64, 512) // ~4 KiB shared read-only payload
	smallVals[0] = int64(1) << 40

	t.Run("empty_shard_gains_entry_during_trim", func(t *testing.T) {
		const (
			maxBytes = int64(64 << 20)
			simLimit = int64(128 << 20)
		)
		cache := newColumnBlockCacheWithShardCount(maxBytes, 4)
		defer cache.Close()

		cid := cache.internCol("revisit_empty")
		pk := i5BlockCachePartKey("/tmp/revisit_empty", "ns", 1, 0)
		cp := cache.internPartKey(pk)

		// Reserve two keys mapping to shard 0 (starts empty) and populate shard 1
		// with 520 entries (> 512 foreground eviction cap).
		var shard0Keys []columnBlockCompactKey
		var entryBytes int64
		placedS1 := 0
		for gidx := int32(0); len(shard0Keys) < 2 || placedS1 < 520; gidx++ {
			ck := columnBlockCompactKey{part: cp, colID: cid, granuleIdx: gidx, kind: columnBlockCacheKindGranule}
			si := cache.shardIndexCompact(ck)
			if si == 0 && len(shard0Keys) < 2 {
				shard0Keys = append(shard0Keys, ck)
			} else if si == 1 && placedS1 < 520 {
				g := newColumnBlockCachedInt64Granule(smallVals, nil, nil)
				entryBytes = g.approxBytes
				if !cache.putGranuleCompact(ck, g) {
					t.Fatalf("put shard 1 entry %d failed", placedS1)
				}
				placedS1++
			}
		}

		// Floor = 1 entry. Foreground evicts 512 from shard 1 (8 left), then
		// 2 entries are admitted into empty shard 0 (10 total -> 9 above floor),
		// so background trim must revisit shard 0 and evict shard0Keys[0].
		cache.memTrimFloorCap = entryBytes
		var inserted sync.Once
		cache.testEvictColdChunkFn = func(int64, int, int, bool) {
			inserted.Do(func() {
				for i, ck := range shard0Keys {
					if !cache.putGranuleCompact(ck, newColumnBlockCachedInt64Granule(smallVals, nil, nil)) {
						t.Errorf("concurrent insert %d into shard 0 failed", i)
					}
				}
			})
		}
		cache.memLimitFn = func() int64 { return simLimit }
		cache.memUsageFn = func() (int64, uint64, bool) { return simLimit - (1 << 20), 1, true }

		cache.maybeTrimForMemoryLimit()
		cache.trimWG.Wait()

		if _, ok := cache.getGranuleCompact(shard0Keys[0]); ok {
			t.Fatal("background trim skipped shard 0 that started empty and gained entries during trim")
		}
		if _, ok := cache.getGranuleCompact(shard0Keys[1]); !ok {
			t.Fatal("expected newest entry in shard 0 to survive at 1-entry floor")
		}
		assertColumnBlockCacheInvariants(t, cache)
	})

	t.Run("done_shard_gains_entry_during_trim", func(t *testing.T) {
		const (
			maxBytes = int64(64 << 20)
			simLimit = int64(256 << 20) // maxBytes/4 = 16 MiB, limit/16 = 16 MiB
		)
		cache := newColumnBlockCacheWithShardCount(maxBytes, 4)
		defer cache.Close()

		bigVals := make([]int64, 768<<10) // ~6 MiB oversized entry
		bigVals[0] = int64(1) << 40

		cid := cache.internCol("revisit_done")
		pk := i5BlockCachePartKey("/tmp/revisit_done", "ns", 1, 0)
		cp := cache.internPartKey(pk)

		// Put 1 oversized 6 MiB entry in shard 0 (so chunk 0 marks shard 0 done
		// with doneAdmitSeq[0]), reserve a second shard 0 key for concurrent
		// admission, and put 550 small 4 KiB entries in shard 1.
		var bigKey, newShard0Key columnBlockCompactKey
		foundBig, foundNewS0 := false, false
		placedS1 := 0
		for gidx := int32(0); !foundBig || !foundNewS0 || placedS1 < 550; gidx++ {
			ck := columnBlockCompactKey{part: cp, colID: cid, granuleIdx: gidx, kind: columnBlockCacheKindGranule}
			si := cache.shardIndexCompact(ck)
			if si == 0 && !foundBig {
				if !cache.putGranuleCompact(ck, newColumnBlockCachedInt64Granule(bigVals, nil, nil)) {
					t.Fatal("put big shard 0 entry failed")
				}
				bigKey = ck
				foundBig = true
			} else if si == 0 && !foundNewS0 {
				newShard0Key = ck
				foundNewS0 = true
			} else if si == 1 && placedS1 < 550 {
				if !cache.putGranuleCompact(ck, newColumnBlockCachedInt64Granule(smallVals, nil, nil)) {
					t.Fatalf("put shard 1 entry %d failed", placedS1)
				}
				placedS1++
			}
		}

		// Initial resident ~8.4 MiB. Set floor = resident - 4 MiB so 6 MiB entry
		// is oversized (shard 0 marked done), while the concurrently admitted 4 KiB
		// entry in shard 0 fits comfortably and bumps shard 0's admitSeq.
		before := cache.residentBytes.Load()
		cache.memTrimFloorCap = before - (4 << 20)
		if got := cache.memTrimFloorBytes(simLimit); got != cache.memTrimFloorCap {
			t.Fatalf("memTrimFloorBytes=%d want %d", got, cache.memTrimFloorCap)
		}

		var inserted sync.Once
		cache.testEvictColdChunkFn = func(int64, int, int, bool) {
			inserted.Do(func() {
				if !cache.putGranuleCompact(newShard0Key, newColumnBlockCachedInt64Granule(smallVals, nil, nil)) {
					t.Errorf("concurrent insert into done shard 0 failed")
				}
			})
		}
		cache.memLimitFn = func() int64 { return simLimit }
		cache.memUsageFn = func() (int64, uint64, bool) { return simLimit - (1 << 20), 1, true }

		cache.maybeTrimForMemoryLimit()
		cache.trimWG.Wait()

		if _, ok := cache.getGranuleCompact(bigKey); !ok {
			t.Fatal("oversized 6 MiB entry in shard 0 should remain resident")
		}
		if _, ok := cache.getGranuleCompact(newShard0Key); ok {
			t.Fatal("background trim failed to reopen shard 0 via admitSeq and evict newly admitted fitting entry")
		}
		assertColumnBlockCacheInvariants(t, cache)
	})
}

func TestColumnBlockCache_BackgroundCursorAdvancesPast64ZeroEvictChunks(t *testing.T) {
	// Place 270,000 oversized entries (> 64 * 4,096 = 262,144) ahead of 1 fitting
	// small entry in shard 0. Validated forward cursor progress must NOT be
	// abandoned at 64 zero-eviction chunks; background trimming must advance
	// across >= 66 chunks and evict the fitting entry.
	const (
		oversizedCount = 270000
		maxBytes       = int64(2 << 30) // maxBytes/4 = 512 MiB > ~140 MiB resident
		simLimit       = int64(8 << 30) // limit/16 = 512 MiB > ~140 MiB resident
	)
	cache := newColumnBlockCacheWithShardCount(maxBytes, 4)
	defer cache.Close()

	// Share one small read-only slice across all oversized granules so real heap
	// stays modest (~25 MiB) while each entry's approxBytes exceeds avail.
	bigVals := make([]int64, 32)
	bigVals[0] = int64(1) << 40
	smallVals := []int64{int64(1) << 40}

	cid := cache.internCol("past_64_bg_chunks")
	pk := i5BlockCachePartKey("/tmp/past_64_bg_chunks", "ns", 1, 0)
	cp := cache.internPartKey(pk)

	var bigBytes int64
	placed := 0
	var gidx int32
	for placed < oversizedCount && gidx < 2000000 {
		ck := columnBlockCompactKey{part: cp, colID: cid, granuleIdx: gidx, kind: columnBlockCacheKindGranule}
		gidx++
		if cache.shardIndexCompact(ck) != 0 {
			continue
		}
		g := newColumnBlockCachedInt64Granule(bigVals, nil, nil)
		bigBytes = g.approxBytes
		if !cache.putGranuleCompact(ck, g) {
			t.Fatalf("put oversized entry %d failed", placed)
		}
		placed++
	}
	if placed != oversizedCount {
		t.Fatalf("placed only %d/%d oversized entries", placed, oversizedCount)
	}

	smallGran := newColumnBlockCachedInt64Granule(smallVals, nil, nil)
	smallBytes := smallGran.approxBytes
	if smallBytes+16 >= bigBytes {
		t.Fatalf("expected smallBytes (%d) + 16 < bigBytes (%d)", smallBytes, bigBytes)
	}
	var smallKey columnBlockCompactKey
	foundSmall := false
	for gidx < 2100000 {
		ck := columnBlockCompactKey{part: cp, colID: cid, granuleIdx: gidx, kind: columnBlockCacheKindGranule}
		gidx++
		if cache.shardIndexCompact(ck) != 0 {
			continue
		}
		if !cache.putGranuleCompact(ck, smallGran) {
			t.Fatal("put small fitting entry failed")
		}
		smallKey = ck
		foundSmall = true
		break
	}
	if !foundSmall {
		t.Fatal("failed to place small fitting entry in shard 0")
	}

	before := cache.residentBytes.Load()
	cache.memTrimFloorCap = before - (smallBytes + 16)
	if gotFloor := cache.memTrimFloorBytes(simLimit); gotFloor != cache.memTrimFloorCap {
		t.Fatalf("memTrimFloorBytes=%d want %d", gotFloor, cache.memTrimFloorCap)
	}

	var chunkCount atomic.Int32
	cache.testEvictColdChunkFn = func(int64, int, int, bool) {
		chunkCount.Add(1)
	}
	cache.memLimitFn = func() int64 { return simLimit }
	cache.memUsageFn = func() (int64, uint64, bool) { return simLimit - (1 << 20), 1, true }

	cache.maybeTrimForMemoryLimit()
	cache.trimWG.Wait()

	if got := chunkCount.Load(); got < 66 {
		t.Fatalf("expected >=66 chunks to traverse %d oversized entries past 64-chunk mark, got %d", oversizedCount, got)
	}
	if _, ok := cache.getGranuleCompact(smallKey); ok {
		t.Fatal("background trim abandoned advancing cursor before reaching fitting entry past 64 zero-eviction chunks")
	}
	if st := cache.Stats(); st.ActiveEntries != oversizedCount {
		t.Fatalf("expected %d oversized entries retained, got %d", oversizedCount, st.ActiveEntries)
	}
	assertColumnBlockCacheInvariants(t, cache)
}

func TestColumnBlockCache_BackgroundZeroEvictChunksBoundedUnderReplacementChurn(t *testing.T) {
	setupOversizedShard0 := func(t *testing.T, oversizedCount int, tag string) (
		cache *columnBlockCache,
		keys []columnBlockCompactKey,
		bigVals []int64,
		before int64,
		simLimit int64,
	) {
		t.Helper()
		const maxBytes = int64(128 << 20)
		simLimit = int64(512 << 20)
		cache = newColumnBlockCacheWithShardCount(maxBytes, 4)

		bigVals = make([]int64, 512) // ~4 KiB shared read-only payload
		bigVals[0] = int64(1) << 40
		cid := cache.internCol(tag)
		pk := i5BlockCachePartKey("/tmp/"+tag, "ns", 1, 0)
		cp := cache.internPartKey(pk)

		keys = make([]columnBlockCompactKey, 0, oversizedCount)
		for gidx := int32(0); len(keys) < oversizedCount && gidx < 200000; gidx++ {
			ck := columnBlockCompactKey{part: cp, colID: cid, granuleIdx: gidx, kind: columnBlockCacheKindGranule}
			if cache.shardIndexCompact(ck) != 0 {
				continue
			}
			if !cache.putGranuleCompact(ck, newColumnBlockCachedInt64Granule(bigVals, nil, nil)) {
				t.Fatalf("put oversized entry %d failed", len(keys))
			}
			keys = append(keys, ck)
		}
		if len(keys) != oversizedCount {
			t.Fatalf("placed only %d/%d oversized entries", len(keys), oversizedCount)
		}
		// Headroom = 256 B (< ~4 KiB entries), so every entry is oversized.
		before = cache.residentBytes.Load()
		cache.memTrimFloorCap = before - 256
		if got := cache.memTrimFloorBytes(simLimit); got != cache.memTrimFloorCap {
			t.Fatalf("memTrimFloorBytes=%d want %d", got, cache.memTrimFloorCap)
		}
		return cache, keys, bigVals, before, simLimit
	}

	t.Run("equal_size_replacement_churn_bounded_by_scan_restarts", func(t *testing.T) {
		// Shard 0 holds 5,000 oversized entries (> avail headroom). On every chunk
		// completion, an equal-size replacement in shard 0 bumps shard.admitSeq
		// without changing residentBytes. Background trimming must terminate
		// once scanRestarts reaches columnBlockCacheMaxScanRestartsNoFree.
		cache, keys, bigVals, before, simLimit := setupOversizedShard0(t, 5000, "replace_churn")
		defer cache.Close()

		var chunks atomic.Int32
		cache.testEvictColdChunkFn = func(int64, int, int, bool) {
			chunks.Add(1)
			if !cache.putGranuleCompact(keys[0], newColumnBlockCachedInt64Granule(bigVals, nil, nil)) {
				t.Errorf("equal-size replacement failed")
			}
		}
		cache.memLimitFn = func() int64 { return simLimit }
		cache.memUsageFn = func() (int64, uint64, bool) { return simLimit - (1 << 20), 1, true }

		cache.maybeTrimForMemoryLimit()
		cache.trimWG.Wait()

		// Each full scan of 5,000 entries takes <=2 background chunks; with at most
		// columnBlockCacheMaxScanRestartsNoFree (16) restarts, total chunks stay bounded.
		maxExpectedChunks := int32((columnBlockCacheMaxScanRestartsNoFree + 2) * 3)
		if got := chunks.Load(); got == 0 || got > maxExpectedChunks {
			t.Fatalf("expected bounded termination in 1..%d chunks under equal-size replacement churn, got %d",
				maxExpectedChunks, got)
		}
		if got := cache.residentBytes.Load(); got != before {
			t.Fatalf("expected 0 bytes evicted when all entries are oversized: before=%d after=%d", before, got)
		}
		assertColumnBlockCacheInvariants(t, cache)
	})

	t.Run("hit_promotion_churn_bounded_by_move_seq_ceiling", func(t *testing.T) {
		// Pure read-hit promotions (getGranuleCompact -> moveToFrontLocked, 0
		// admissions) continuously promote cold oversized entries behind the cursor
		// to shard.head. The per-shard moveSeq snapshot ceiling must stop the walk
		// in a single finite pass without looping or restarting.
		cache, keys, _, before, simLimit := setupOversizedShard0(t, 5000, "hit_promo_churn")
		defer cache.Close()

		var chunks atomic.Int32
		var nextPromote atomic.Int32
		cache.testEvictColdChunkFn = func(int64, int, int, bool) {
			chunks.Add(1)
			// Promote a batch of cold entries behind the cursor to shard.head on every chunk.
			start := int(nextPromote.Add(256) - 256)
			for j := 0; j < 256; j++ {
				idx := (start + j) % len(keys)
				// Force sampled access hit -> moveToFrontLocked (bumping moveSeq, not admitSeq).
				cache.accessClock.Store(columnBlockCacheAccessClockSampleMask)
				cache.getGranuleCompact(keys[idx])
			}
		}
		cache.memLimitFn = func() int64 { return simLimit }
		cache.memUsageFn = func() (int64, uint64, bool) { return simLimit - (1 << 20), 1, true }

		cache.maybeTrimForMemoryLimit()
		cache.trimWG.Wait()

		// 5,000 entries at 512 fg + 4,096 bg inspections -> 1 fg + <=2 bg chunks (<= 4 total).
		if got := chunks.Load(); got == 0 || got > 6 {
			t.Fatalf("hit-promotion churn bypassed moveSeq ceiling: chunks=%d want <=6", got)
		}
		if got := cache.residentBytes.Load(); got != before {
			t.Fatalf("expected 0 bytes evicted when all entries are oversized: before=%d after=%d", before, got)
		}
		assertColumnBlockCacheInvariants(t, cache)
	})
}

func TestColumnBlockCache_CgroupContainerMemoryLimitScaling(t *testing.T) {
	if strconv.IntSize < 64 {
		t.Skip("64-bit container memory limit test")
	}

	// Verify parser handles cgroup v2 "max", valid integers, and cgroup v1 unlimited sentinels.
	if got := parseCgroupMemoryLimitBytes("max\n"); got != 0 {
		t.Fatalf("parseCgroupMemoryLimitBytes(max)=%d want 0", got)
	}
	if got := parseCgroupMemoryLimitBytes("9223372036854771712\n"); got != 0 {
		t.Fatalf("parseCgroupMemoryLimitBytes(v1 sentinel)=%d want 0", got)
	}
	if got := parseCgroupMemoryLimitBytes("4294967296\n"); got != 4<<30 {
		t.Fatalf("parseCgroupMemoryLimitBytes(4GiB)=%d want %d", got, int64(4<<30))
	}

	// Simulate a 384 GiB host running a small 4 GiB cgroup v2 container without GOMEMLIMIT.
	v2Files := map[string]string{
		"/sys/fs/cgroup/memory.max": "4294967296\n",
	}
	cgLimit := detectCgroupMemoryLimitBytesWithReader(func(p string) ([]byte, error) {
		if v, ok := v2Files[p]; ok {
			return []byte(v), nil
		}
		return nil, fmt.Errorf("not found: %s", p)
	})
	if cgLimit != 4<<30 {
		t.Fatalf("v2 cgLimit=%d want 4 GiB", cgLimit)
	}
	effHost := resolveEffectiveHostMemoryBytes(384<<30, cgLimit)
	if effHost != 4<<30 {
		t.Fatalf("effectiveHostMem=%d want 4 GiB", effHost)
	}
	if got := resolveDefaultColumnBlockCacheMaxBytesWithInputs(effHost, math.MaxInt64); got != 1<<30 {
		t.Fatalf("4GiB container block cache default=%d (%d MiB) want 1 GiB", got, got>>20)
	}
	if got := resolveDefaultColumnAssetMmapPoolMaxBytesWithInputs(effHost, math.MaxInt64); got != 1<<30 {
		t.Fatalf("4GiB container mmap pool default=%d (%d MiB) want 1 GiB", got, got>>20)
	}

	// Simulate a 384 GiB host running a 16 GiB nested cgroup v2 slice (with root "max").
	nestedV2 := map[string]string{
		"/sys/fs/cgroup/memory.max":                       "max\n",
		"/proc/self/cgroup":                               "0::/kubepods.slice/pod123\n",
		"/sys/fs/cgroup/kubepods.slice/pod123/memory.max": "17179869184\n",
	}
	cgNested := detectCgroupMemoryLimitBytesWithReader(func(p string) ([]byte, error) {
		if v, ok := nestedV2[p]; ok {
			return []byte(v), nil
		}
		return nil, fmt.Errorf("not found: %s", p)
	})
	if cgNested != 16<<30 {
		t.Fatalf("nested v2 cgLimit=%d want 16 GiB", cgNested)
	}
	effNested := resolveEffectiveHostMemoryBytes(384<<30, cgNested)
	if got := resolveDefaultColumnBlockCacheMaxBytesWithInputs(effNested, math.MaxInt64); got != (16<<30)/3 {
		t.Fatalf("16GiB container block cache default=%d want %d (~5.33 GiB)", got, int64((16<<30)/3))
	}
	if got := resolveDefaultColumnAssetMmapPoolMaxBytesWithInputs(effNested, math.MaxInt64); got != 2<<30 {
		t.Fatalf("16GiB container mmap pool default=%d want 2 GiB", got)
	}

	// Simulate cgroup v1 64 GiB container on a 384 GiB host.
	v1Files := map[string]string{
		"/sys/fs/cgroup/memory/memory.limit_in_bytes": "68719476736\n",
	}
	cgV1 := detectCgroupMemoryLimitBytesWithReader(func(p string) ([]byte, error) {
		if v, ok := v1Files[p]; ok {
			return []byte(v), nil
		}
		return nil, fmt.Errorf("not found: %s", p)
	})
	if cgV1 != 64<<30 {
		t.Fatalf("v1 cgLimit=%d want 64 GiB", cgV1)
	}
	effV1 := resolveEffectiveHostMemoryBytes(384<<30, cgV1)
	if got := resolveDefaultColumnBlockCacheMaxBytesWithInputs(effV1, math.MaxInt64); got != (64<<30)/3 {
		t.Fatalf("64GiB container block cache default=%d want %d (~21.33 GiB)", got, int64((64<<30)/3))
	}
	if got := resolveDefaultColumnAssetMmapPoolMaxBytesWithInputs(effV1, math.MaxInt64); got != 16<<30 {
		t.Fatalf("64GiB container mmap pool default=%d want 16 GiB", got)
	}
}

func TestColumnBlockCache_UnsampledHitStrictlyNewerAcrossShards(t *testing.T) {
	cache := newColumnBlockCacheWithShardCount(16<<20, 64)
	defer cache.Close()

	makeGran := func() *columnBlockCachedGranule {
		vals := make([]int64, 2048) // ~16 KiB
		vals[0] = int64(1) << 40
		return newColumnBlockCachedInt64Granule(vals, nil, nil)
	}
	g := makeGran()
	cid := cache.internCol("c")

	// Pick two keys in DISTINCT shards where shard(keyA) < shard(keyB) to also
	// exercise scan-order bias (keyA is visited before keyB in shard index order).
	var keyA, keyB columnBlockCompactKey
	var hashA uint64
	found := false
	for idA := uint32(1); idA < 500 && !found; idA++ {
		cpA := cache.internPartKey(i5BlockCachePartKey("/tmp/p04_2shard_order", "ns", idA, 0))
		kA := columnBlockCompactKey{part: cpA, colID: cid, granuleIdx: 0, kind: columnBlockCacheKindGranule}
		sA := cache.shardIndexCompact(kA)
		for idB := idA + 1; idB < 500; idB++ {
			cpB := cache.internPartKey(i5BlockCachePartKey("/tmp/p04_2shard_order", "ns", idB, 0))
			kB := columnBlockCompactKey{part: cpB, colID: cid, granuleIdx: 0, kind: columnBlockCacheKindGranule}
			sB := cache.shardIndexCompact(kB)
			if sA < sB {
				keyA, keyB = kA, kB
				hashA = hashColumnBlockPartPrefix(cpA)
				found = true
				break
			}
		}
	}
	if !found {
		t.Fatal("failed to find distinct shards with sA < sB")
	}

	// Insert A first (even seq 2k), then insert B (even seq 2k+2).
	if !cache.putGranuleCompact(keyA, g) {
		t.Fatal("put keyA failed")
	}
	if !cache.putGranuleCompact(keyB, g) {
		t.Fatal("put keyB failed")
	}

	// One unsampled hit on A (hit #1 -> accessClock.Load() | 1 = 2k+3 > 2k+2)
	// with zero global atomic RMW must make A strictly newer than untouched B.
	clockBefore := cache.accessClock.Load()
	if _, ok := cache.getGranuleCompactWithPartHash(hashA, keyA); !ok {
		t.Fatal("expected hit on keyA")
	}
	if cache.accessClock.Load() != clockBefore {
		t.Fatalf("expected unsampled hit not to advance accessClock: before=%d after=%d", clockBefore, cache.accessClock.Load())
	}

	// Trim exactly one entry: untouched B must be evicted and touched A must survive!
	freed := cache.evictColdBytes(g.approxBytes, 0)
	if freed != g.approxBytes {
		t.Fatalf("evictColdBytes freed=%d want %d", freed, g.approxBytes)
	}
	if _, ok := cache.getGranuleCompact(keyA); !ok {
		t.Fatal("touched keyA was evicted instead of untouched keyB")
	}
	if _, ok := cache.getGranuleCompact(keyB); ok {
		t.Fatal("untouched keyB survived instead of being evicted")
	}
	assertColumnBlockCacheInvariants(t, cache)
}

func TestColumnBlockCache_EvictColdBytesInvalidatesResumeCursorOnHitMove(t *testing.T) {
	// 960 KiB -> 1 shard. Insert 65 oversized granules (big[0..64]) and 1 small
	// fitting granule (small), then touch big[64] and small via unsampled hits so
	// both share the exact same odd lastAccess (2k|1) with order tail -> big[0..63]
	// -> big[64] -> small (head). Between Pass 0 (which pauses with resumeIdx=big[64])
	// and Pass 1, an unsampled hit moves big[64] to head with the SAME lastAccess.
	// moveSeq validation must detect the move, restart from tail, and evict small!
	cache := newColumnBlockCache(960 << 10)
	defer cache.Close()
	if len(cache.shards) != 1 {
		t.Fatalf("expected 1 shard, got %d", len(cache.shards))
	}

	makeGran := func(numInt64s int) *columnBlockCachedGranule {
		vals := make([]int64, numInt64s)
		vals[0] = int64(1) << 40
		return newColumnBlockCachedInt64Granule(vals, nil, nil)
	}
	gBig := makeGran((10 << 10) / 8)
	gSmall := makeGran((4 << 10) / 8)
	cid := cache.internCol("resume_move")

	const numBig = 65
	bigKeys := make([]columnBlockCompactKey, numBig)
	for i := 0; i < numBig; i++ {
		cp := cache.internPartKey(i5BlockCachePartKey("/tmp/p04_resume_move", "ns", uint32(1+i), 0))
		bigKeys[i] = columnBlockCompactKey{part: cp, colID: cid, granuleIdx: 0, kind: columnBlockCacheKindGranule}
		if !cache.putGranuleCompact(bigKeys[i], gBig) {
			t.Fatalf("put big[%d] failed", i)
		}
	}
	smallCP := cache.internPartKey(i5BlockCachePartKey("/tmp/p04_resume_move", "ns", 1000, 0))
	smallKey := columnBlockCompactKey{part: smallCP, colID: cid, granuleIdx: 0, kind: columnBlockCacheKindGranule}
	if !cache.putGranuleCompact(smallKey, gSmall) {
		t.Fatal("put small failed")
	}

	// Give big[64] and small identical odd lastAccess while keeping big[64] older than small.
	if _, ok := cache.getGranuleCompact(bigKeys[64]); !ok {
		t.Fatal("initial touch big[64] missed")
	}
	if _, ok := cache.getGranuleCompact(smallKey); !ok {
		t.Fatal("initial touch small missed")
	}

	var movedOnce atomic.Bool
	cache.testEvictColdPassHook = func(pass int) {
		if pass == 0 && movedOnce.CompareAndSwap(false, true) {
			// Unsampled hit keeps big[64].lastAccess identical (same accessClock | 1)
			// while moving big[64] to shard.head and bumping moveSeq.
			if _, ok := cache.getGranuleCompact(bigKeys[64]); !ok {
				t.Errorf("pass-0 hook hit on big[64] missed")
			}
		}
	}

	freed := cache.evictColdBytes(gSmall.approxBytes, gSmall.approxBytes+1024)
	if !movedOnce.Load() {
		t.Fatal("expected pass-0 hook to fire")
	}
	if freed != gSmall.approxBytes {
		t.Fatalf("evictColdBytes freed=%d want %d (stale resume cursor skipped eligible small entry)", freed, gSmall.approxBytes)
	}
	if _, ok := cache.getGranuleCompact(smallKey); ok {
		t.Fatal("expected eligible small entry to be evicted after resume cursor invalidation")
	}
	assertColumnBlockCacheInvariants(t, cache)
}

func TestColumnBlockCache_ShardCountScaling(t *testing.T) {
	cases := []struct {
		maxBytes int64
		procs    int
		want     int
	}{
		{maxBytes: 512 << 10, procs: 192, want: 1},
		{maxBytes: 4 << 20, procs: 192, want: 4},
		{maxBytes: 16 << 20, procs: 192, want: 16},
		{maxBytes: 64 << 20, procs: 192, want: 64},
		{maxBytes: 128 << 20, procs: 192, want: 128},
		{maxBytes: 256 << 20, procs: 192, want: 256},
		{maxBytes: 512 << 20, procs: 1, want: 64},
		{maxBytes: 512 << 20, procs: 16, want: 64},
		{maxBytes: 512 << 20, procs: 32, want: 64},
		{maxBytes: 512 << 20, procs: 33, want: 128},
		{maxBytes: 512 << 20, procs: 64, want: 128},
		{maxBytes: 512 << 20, procs: 65, want: 256},
		{maxBytes: 512 << 20, procs: 128, want: 256},
		{maxBytes: 512 << 20, procs: 129, want: 512},
		{maxBytes: 16 << 30, procs: 192, want: 512},
		{maxBytes: 16 << 30, procs: 512, want: 512},
	}
	for _, tc := range cases {
		if got := columnBlockCacheShardCountForProcs(tc.maxBytes, tc.procs); got != tc.want {
			t.Fatalf("columnBlockCacheShardCountForProcs(%d MiB, procs=%d) = %d, want %d",
				tc.maxBytes>>20, tc.procs, got, tc.want)
		}
	}
}

func TestColumnBlockCache_EvictColdBytesOver64Shards(t *testing.T) {
	// Construct a 512-shard cache to verify evictColdBytes processes shards 64..511
	// (no hardcoded [64] truncation) and supports oversized-skip resume on high shards.
	const numShards = 512
	cache := newColumnBlockCacheWithShardCount(64<<20, numShards)
	defer cache.Close()
	if len(cache.shards) != numShards {
		t.Fatalf("expected %d shards, got %d", numShards, len(cache.shards))
	}

	makeGran := func(numInt64s int) *columnBlockCachedGranule {
		vals := make([]int64, numInt64s)
		vals[0] = int64(1) << 40 // keep 64-bit width
		return newColumnBlockCachedInt64Granule(vals, nil, nil)
	}
	gCold := makeGran(2048) // ~16 KiB
	gHot := makeGran(2048)  // ~16 KiB

	colCold := cache.internCol("cold_high_shards")
	colHot := cache.internCol("hot_low_shards")

	// Insert cold entries strictly into shards >= 64 (specifically targeting 64..511).
	const targetColdEntries = 128
	var coldKeys []columnBlockCompactKey
	for id := uint32(1); len(coldKeys) < targetColdEntries && id < 200000; id++ {
		pk := i5BlockCachePartKey("/tmp/p04_high_shards", "cold", id, 0)
		ck := columnBlockCompactKey{
			part:       cache.internPartKey(pk),
			colID:      colCold,
			granuleIdx: 0,
			kind:       columnBlockCacheKindGranule,
		}
		if cache.shardIndexCompact(ck) < 64 {
			continue
		}
		if !cache.putGranuleCompact(ck, gCold) {
			t.Fatalf("put cold granule %d failed", id)
		}
		coldKeys = append(coldKeys, ck)
	}
	if len(coldKeys) != targetColdEntries {
		t.Fatalf("found only %d cold keys in shards >= 64", len(coldKeys))
	}

	// Insert strictly newer hot entries into shards < 64.
	const targetHotEntries = 32
	var hotKeys []columnBlockCompactKey
	for id := uint32(1); len(hotKeys) < targetHotEntries && id < 200000; id++ {
		pk := i5BlockCachePartKey("/tmp/p04_high_shards", "hot", id, 0)
		ck := columnBlockCompactKey{
			part:       cache.internPartKey(pk),
			colID:      colHot,
			granuleIdx: 0,
			kind:       columnBlockCacheKindGranule,
		}
		if cache.shardIndexCompact(ck) >= 64 {
			continue
		}
		if !cache.putGranuleCompact(ck, gHot) {
			t.Fatalf("put hot granule %d failed", id)
		}
		hotKeys = append(hotKeys, ck)
	}
	if len(hotKeys) != targetHotEntries {
		t.Fatalf("found only %d hot keys in shards < 64", len(hotKeys))
	}

	// Evict ~half of the cold bytes. Every evicted entry must come from cold shards >= 64,
	// and ALL hot entries in shards < 64 must survive!
	targetFree := int64(targetColdEntries/2) * gCold.approxBytes
	freed := cache.evictColdBytes(targetFree, 0)
	if freed < targetFree {
		t.Fatalf("evictColdBytes freed=%d < target=%d", freed, targetFree)
	}

	coldEvicted := 0
	for _, ck := range coldKeys {
		if _, ok := cache.getGranuleCompact(ck); !ok {
			coldEvicted++
		}
	}
	if coldEvicted < targetColdEntries/2 {
		t.Fatalf("expected >= %d cold entries evicted from shards >= 64, got %d", targetColdEntries/2, coldEvicted)
	}
	hotSurviving := 0
	for _, ck := range hotKeys {
		if _, ok := cache.getGranuleCompact(ck); ok {
			hotSurviving++
		}
	}
	if hotSurviving != targetHotEntries {
		t.Fatalf("hot entries in shards < 64 evicted while cold entries in shards >= 64 existed: surviving=%d/%d",
			hotSurviving, targetHotEntries)
	}
	assertColumnBlockCacheInvariants(t, cache)

	// Sub-test: oversized-skip resume (>64 oversized entries followed by a fitting entry)
	// placed strictly in a high shard index (>= 64).
	cache2 := newColumnBlockCacheWithShardCount(64<<20, numShards)
	defer cache2.Close()
	gBig := makeGran((12 << 10) / 8)
	gSmall := makeGran((4 << 10) / 8)
	cid := cache2.internCol("resume_high")
	const targetShard = 300
	var highKeys []columnBlockCompactKey
	for id := uint32(1); len(highKeys) < 72 && id < 500000; id++ {
		pk := i5BlockCachePartKey("/tmp/p04_resume_high", "ns", id, 0)
		ck := columnBlockCompactKey{
			part:       cache2.internPartKey(pk),
			colID:      cid,
			granuleIdx: 0,
			kind:       columnBlockCacheKindGranule,
		}
		if cache2.shardIndexCompact(ck) != targetShard {
			continue
		}
		highKeys = append(highKeys, ck)
	}
	if len(highKeys) != 72 {
		t.Fatalf("could not find 72 keys for shard %d (got %d)", targetShard, len(highKeys))
	}
	for i := 0; i < 71; i++ {
		if !cache2.putGranuleCompact(highKeys[i], gBig) {
			t.Fatalf("put big %d failed", i)
		}
	}
	if !cache2.putGranuleCompact(highKeys[71], gSmall) {
		t.Fatalf("put small failed")
	}
	freed2 := cache2.evictColdBytes(gSmall.approxBytes, gSmall.approxBytes+1024)
	if freed2 != gSmall.approxBytes {
		t.Fatalf("high-shard resume evictColdBytes freed=%d want %d", freed2, gSmall.approxBytes)
	}
	if _, ok := cache2.getGranuleCompact(highKeys[71]); ok {
		t.Fatalf("expected small entry in shard %d to be evicted after resuming past 64 oversized entries", targetShard)
	}
	assertColumnBlockCacheInvariants(t, cache2)
}

func TestColumnBlockCache_SampledAccessClockAndHighConcurrencyStress(t *testing.T) {
	cache := newColumnBlockCacheWithShardCount(64<<20, 256)
	defer cache.Close()

	// Populate dict, granule, and partCol entries and verify 1/64th accessClock sampling.
	pk := i5BlockCachePartKey("/tmp/p04_sampled_clock", "ns", 1, 0)
	cp := cache.internPartKey(pk)
	partHash := hashColumnBlockPartPrefix(cp)
	colDict := cache.internCol("url")
	colGran := cache.internCol("amount")
	colPart := cache.internCol("day")

	dict := newColumnBlockCachedDictFromFlat(nil, nil, []string{"a", "b", "c"}, nil, nil)
	if !cache.putDictCompact(cp, colDict, columnBlockDictModeValuesByCode, dict) {
		t.Fatalf("putDictCompact failed")
	}
	vals := make([]int64, 512)
	vals[0] = int64(1) << 40
	gran := newColumnBlockCachedInt64Granule(vals, nil, nil)
	granKey := columnBlockCompactKey{part: cp, colID: colGran, granuleIdx: 0, kind: columnBlockCacheKindGranule}
	if !cache.putGranuleCompact(granKey, gran) {
		t.Fatalf("putGranuleCompact failed")
	}
	partKey := columnBlockCompactKey{part: cp, colID: colPart, granuleIdx: 0, kind: columnBlockCacheKindPartCol}
	if !cache.putPartColCompact(partKey, gran) {
		t.Fatalf("putPartColCompact failed")
	}
	dictKey := columnBlockCompactKey{part: cp, colID: colDict, kind: columnBlockCacheKindDict, dictMode: columnBlockDictModeValuesByCode}

	const hitsPerKind = 256
	clockBefore := cache.accessClock.Load()
	for i := 0; i < hitsPerKind; i++ {
		if _, ok := cache.lookupDictCompact(dictKey, true); !ok {
			t.Fatalf("dict miss on iter %d", i)
		}
		if _, ok := cache.getGranuleCompactWithPartHash(partHash, granKey); !ok {
			t.Fatalf("granule miss on iter %d", i)
		}
		if _, ok := cache.getPartColCompactWithPartHash(partHash, partKey); !ok {
			t.Fatalf("partCol miss on iter %d", i)
		}
	}
	clockDelta := cache.accessClock.Load() - clockBefore
	// 3 kinds × 256 hits / 64 = ~12 increments (strictly far below 768 un-sampled increments).
	if clockDelta == 0 || clockDelta > 32 {
		t.Fatalf("accessClock delta=%d for %d total hits (want sampled in [1, 32])", clockDelta, 3*hitsPerKind)
	}

	// 64-goroutine concurrent read/write/evictColdBytes stress under -race.
	const workers = 64
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for iter := 0; iter < 150; iter++ {
				switch (id + iter) % 5 {
				case 0:
					cache.lookupDictCompact(dictKey, true)
				case 1:
					cache.getGranuleCompactWithPartHash(partHash, granKey)
				case 2:
					cache.getPartColCompactWithPartHash(partHash, partKey)
				case 3:
					p := i5BlockCachePartKey("/tmp/p04_stress", "ns", uint32(100+id*4+(iter%4)), 0)
					cache.putGranule(p, "stress_col", int32(iter%8), gran)
				case 4:
					if iter%30 == 0 {
						cache.evictColdBytes(16<<10, 0)
					} else {
						cache.peekPartColCompactWithPartHash(partHash, partKey)
					}
				}
			}
		}(w)
	}
	wg.Wait()
	assertColumnBlockCacheInvariants(t, cache)
}

func BenchmarkColumnBlockCache_ParallelHits(b *testing.B) {
	const numKeys = 512
	cache := newColumnBlockCacheWithShardCount(256<<20, 512)
	defer cache.Close()

	vals := make([]int64, 128)
	vals[0] = int64(1) << 40
	gran := newColumnBlockCachedInt64Granule(vals, nil, nil)
	dict := newColumnBlockCachedDictFromFlat(nil, nil, []string{"alpha", "beta", "gamma"}, nil, nil)

	dictKeys := make([]columnBlockCompactKey, numKeys)
	granKeys := make([]columnBlockCompactKey, numKeys)
	partKeys := make([]columnBlockCompactKey, numKeys)
	partHashes := make([]uint64, numKeys)
	colDict := cache.internCol("url")
	colGran := cache.internCol("amount")
	colPart := cache.internCol("day")

	for i := 0; i < numKeys; i++ {
		pk := i5BlockCachePartKey("/tmp/bench_p04_hits", "ns", uint32(i+1), 0)
		cp := cache.internPartKey(pk)
		partHashes[i] = hashColumnBlockPartPrefix(cp)
		dictKeys[i] = columnBlockCompactKey{part: cp, colID: colDict, kind: columnBlockCacheKindDict, dictMode: columnBlockDictModeValuesByCode}
		granKeys[i] = columnBlockCompactKey{part: cp, colID: colGran, granuleIdx: int32(i % 16), kind: columnBlockCacheKindGranule}
		partKeys[i] = columnBlockCompactKey{part: cp, colID: colPart, granuleIdx: 0, kind: columnBlockCacheKindPartCol}
		if !cache.putDictCompact(cp, colDict, columnBlockDictModeValuesByCode, dict) {
			b.Fatalf("putDict %d failed", i)
		}
		if !cache.putGranuleCompact(granKeys[i], gran) {
			b.Fatalf("putGranule %d failed", i)
		}
		if !cache.putPartColCompact(partKeys[i], gran) {
			b.Fatalf("putPartCol %d failed", i)
		}
	}

	b.Run("Dict", func(b *testing.B) {
		var seed atomic.Uint64
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			idx := int(seed.Add(1) * 7)
			for pb.Next() {
				k := dictKeys[idx&(numKeys-1)]
				idx++
				if _, ok := cache.lookupDictCompact(k, true); !ok {
					b.Error("unexpected dict miss")
					return
				}
			}
		})
	})

	b.Run("Granule", func(b *testing.B) {
		var seed atomic.Uint64
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			idx := int(seed.Add(1) * 7)
			for pb.Next() {
				slot := idx & (numKeys - 1)
				idx++
				if _, ok := cache.getGranuleCompactWithPartHash(partHashes[slot], granKeys[slot]); !ok {
					b.Error("unexpected granule miss")
					return
				}
			}
		})
	})

	b.Run("PartCol", func(b *testing.B) {
		var seed atomic.Uint64
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			idx := int(seed.Add(1) * 7)
			for pb.Next() {
				slot := idx & (numKeys - 1)
				idx++
				if _, ok := cache.getPartColCompactWithPartHash(partHashes[slot], partKeys[slot]); !ok {
					b.Error("unexpected partCol miss")
					return
				}
			}
		})
	})
}

func TestColumnBlockCache_TrimAuditLivenessInvariants(t *testing.T) {
	smallVals := make([]int64, 512) // ~4 KiB shared read-only payload
	smallVals[0] = int64(1) << 40
	bigVals := make([]int64, 8192) // ~64 KiB shared read-only payload
	bigVals[0] = int64(1) << 40

	t.Run("hit_after_lock_evict_cap_at_tail_still_drains_remaining_entries", func(t *testing.T) {
		cache := newColumnBlockCacheWithShardCount(64<<20, 4)
		defer cache.Close()

		cid := cache.internCol("audit_tail_move_seq")
		cp := cache.internPartKey(i5BlockCachePartKey("/tmp/audit_tail_move_seq", "ns", 1, 0))
		const totalEntries = 100 // > 64 columnBlockCacheMaxEvictsPerShardLock
		keys := make([]columnBlockCompactKey, 0, totalEntries)
		for gidx := int32(0); len(keys) < totalEntries && gidx < 100000; gidx++ {
			ck := columnBlockCompactKey{part: cp, colID: cid, granuleIdx: gidx, kind: columnBlockCacheKindGranule}
			if cache.shardIndexCompact(ck) != 0 {
				continue
			}
			if !cache.putGranuleCompact(ck, newColumnBlockCachedInt64Granule(smallVals, nil, nil)) {
				t.Fatalf("put entry %d failed", len(keys))
			}
			keys = append(keys, ck)
		}
		if len(keys) != totalEntries {
			t.Fatalf("placed %d/%d entries", len(keys), totalEntries)
		}

		// After the first 64 evictions yield shard 0 with entry 64 as the new
		// unresumed shard.tail, touch all remaining entries so their moveSeq
		// exceeds the initial lock's lruMoveGen.
		var touched sync.Once
		cache.testEvictColdChunkFn = func(int64, int, int, bool) {
			touched.Do(func() {
				for _, ck := range keys {
					cache.accessClock.Store(columnBlockCacheAccessClockSampleMask)
					cache.getGranuleCompact(ck)
				}
			})
		}
		// Force chunk handoff right after the first 64 evictions by capping GOMEMLIMIT=0
		// with >512 entries? Even simpler: test evictColdBytesChunk directly across 2 chunks
		// AND maybeTrimForMemoryLimit with 600 entries (>512 foreground eviction cap).
		for gidx := int32(100000); len(keys) < 600 && gidx < 500000; gidx++ {
			ck := columnBlockCompactKey{part: cp, colID: cid, granuleIdx: gidx, kind: columnBlockCacheKindGranule}
			if cache.shardIndexCompact(ck) != 0 {
				continue
			}
			if !cache.putGranuleCompact(ck, newColumnBlockCachedInt64Granule(smallVals, nil, nil)) {
				t.Fatalf("put extra entry %d failed", len(keys))
			}
			keys = append(keys, ck)
		}

		cache.memLimitFn = func() int64 { return 0 } // GOMEMLIMIT=0 -> drainAll
		cache.memUsageFn = func() (int64, uint64, bool) { return 64 << 20, 1, true }

		cache.maybeTrimForMemoryLimit()
		cache.trimWG.Wait()

		if st := cache.Stats(); st.ActiveEntries != 0 || cache.residentBytes.Load() != 0 {
			t.Fatalf("stale shardMaxMoveSeq stranded entries under GOMEMLIMIT=0: active=%d resident=%d",
				st.ActiveEntries, cache.residentBytes.Load())
		}
		assertColumnBlockCacheInvariants(t, cache)
	})

	t.Run("per_shard_cursor_reset_cap_does_not_abort_512_shard_cold_tail", func(t *testing.T) {
		const (
			maxBytes = int64(256 << 20)
			simLimit = int64(1 << 30)
		)
		cache := newColumnBlockCacheWithShardCount(maxBytes, 512)
		defer cache.Close()

		cid := cache.internCol("audit_512_resets")
		cp := cache.internPartKey(i5BlockCachePartKey("/tmp/audit_512_resets", "ns", 1, 0))

		// Place 2 oversized entries in each of shards 0..79 (80 shards > old global 64 cap)
		// so Pass 0 skips tail and saves resumeIdx on the second entry in 80 shards.
		warmKeys := make([]columnBlockCompactKey, 80)
		filledOversized := 0
		for gidx := int32(0); filledOversized < 80*2 && gidx < 2000000; gidx++ {
			ck := columnBlockCompactKey{part: cp, colID: cid, granuleIdx: gidx, kind: columnBlockCacheKindGranule}
			si := cache.shardIndexCompact(ck)
			if si >= 80 {
				continue
			}
			cache.shards[si].mu.Lock()
			cnt := len(cache.shards[si].entries)
			cache.shards[si].mu.Unlock()
			if cnt >= 2 {
				continue
			}
			if !cache.putGranuleCompact(ck, newColumnBlockCachedInt64Granule(bigVals, nil, nil)) {
				t.Fatalf("put oversized shard %d failed", si)
			}
			if cnt == 1 {
				warmKeys[si] = ck
			}
			filledOversized++
		}
		if filledOversized != 160 {
			t.Fatalf("filledOversized=%d want 160", filledOversized)
		}

		// Place 1 fitting small entry in each of cold late shards 400..431 (32 shards).
		var coldSmallKeys []columnBlockCompactKey
		var smallBytes int64
		for gidx := int32(2000000); len(coldSmallKeys) < 32 && gidx < 5000000; gidx++ {
			ck := columnBlockCompactKey{part: cp, colID: cid, granuleIdx: gidx, kind: columnBlockCacheKindGranule}
			si := cache.shardIndexCompact(ck)
			if si < 400 || si >= 432 {
				continue
			}
			cache.shards[si].mu.Lock()
			cnt := len(cache.shards[si].entries)
			cache.shards[si].mu.Unlock()
			if cnt >= 1 {
				continue
			}
			g := newColumnBlockCachedInt64Granule(smallVals, nil, nil)
			smallBytes = g.approxBytes
			if !cache.putGranuleCompact(ck, g) {
				t.Fatalf("put cold small shard %d failed", si)
			}
			coldSmallKeys = append(coldSmallKeys, ck)
		}
		if len(coldSmallKeys) != 32 {
			t.Fatalf("placed %d/32 cold small keys", len(coldSmallKeys))
		}

		// Floor leaves headroom for all 32 small entries (~132 KiB), blocking ~64 KiB big entries after 2 smalls?
		// Keep headroom = 32*smallBytes + 512 (< bigBytes ~64 KiB... wait: 32*4KiB = 128 KiB > 64 KiB, so use larger bigVals!).
		big1MB := make([]int64, 128<<10) // 1 MiB > 32 * 4 KiB
		big1MB[0] = int64(1) << 40
		// Replace big entries with 1 MiB so bigBytes > 32 * smallBytes.
		cache.Clear()
		filledOversized = 0
		for gidx := int32(0); filledOversized < 80*2 && gidx < 2000000; gidx++ {
			ck := columnBlockCompactKey{part: cp, colID: cid, granuleIdx: gidx, kind: columnBlockCacheKindGranule}
			si := cache.shardIndexCompact(ck)
			if si >= 80 {
				continue
			}
			cache.shards[si].mu.Lock()
			cnt := len(cache.shards[si].entries)
			cache.shards[si].mu.Unlock()
			if cnt >= 2 {
				continue
			}
			if !cache.putGranuleCompact(ck, newColumnBlockCachedInt64Granule(big1MB, nil, nil)) {
				t.Fatalf("put 1MB oversized shard %d failed", si)
			}
			if cnt == 1 {
				warmKeys[si] = ck
			}
			filledOversized++
		}
		for _, ck := range coldSmallKeys {
			if !cache.putGranuleCompact(ck, newColumnBlockCachedInt64Granule(smallVals, nil, nil)) {
				t.Fatal("re-put cold small failed")
			}
		}

		before := cache.residentBytes.Load()
		cache.memTrimFloorCap = before - (32*smallBytes + 1024)

		// Invalidate saved resume cursors across all 80 shards (80 > 64) after chunk 0.
		var invalidated sync.Once
		cache.testEvictColdChunkFn = func(int64, int, int, bool) {
			invalidated.Do(func() {
				for _, wk := range warmKeys {
					cache.accessClock.Store(columnBlockCacheAccessClockSampleMask)
					cache.getGranuleCompact(wk)
				}
			})
		}
		cache.memLimitFn = func() int64 { return simLimit }
		cache.memUsageFn = func() (int64, uint64, bool) { return simLimit - (1 << 20), 1, true }

		cache.maybeTrimForMemoryLimit()
		cache.trimWG.Wait()

		for idx, ck := range coldSmallKeys {
			if _, ok := cache.getGranuleCompact(ck); ok {
				t.Fatalf("cold small entry %d in late shard %d survived because cursor resets aborted sweep early",
					idx, cache.shardIndexCompact(ck))
			}
		}
		assertColumnBlockCacheInvariants(t, cache)
	})

	t.Run("mid_chunk_admissions_above_floor_not_capped_by_pre_chunk_avail", func(t *testing.T) {
		const (
			maxBytes = int64(64 << 20)
			simLimit = int64(128 << 20)
		)
		cache := newColumnBlockCacheWithShardCount(maxBytes, 4)
		defer cache.Close()

		cid := cache.internCol("audit_mid_chunk_avail")
		cp := cache.internPartKey(i5BlockCachePartKey("/tmp/audit_mid_chunk_avail", "ns", 1, 0))

		var s0Keys, s1Keys, s2AdmitKeys []columnBlockCompactKey
		var entryBytes int64
		for gidx := int32(0); len(s0Keys) < 2 || len(s1Keys) < 2 || len(s2AdmitKeys) < 20; gidx++ {
			ck := columnBlockCompactKey{part: cp, colID: cid, granuleIdx: gidx, kind: columnBlockCacheKindGranule}
			si := cache.shardIndexCompact(ck)
			if si == 0 && len(s0Keys) < 2 {
				s0Keys = append(s0Keys, ck)
			} else if si == 1 && len(s1Keys) < 2 {
				s1Keys = append(s1Keys, ck)
			} else if si == 2 && len(s2AdmitKeys) < 20 {
				s2AdmitKeys = append(s2AdmitKeys, ck)
			}
		}
		// Insert shard 0 entries first (colder), then shard 1 entries (newer).
		for _, ck := range s0Keys {
			g := newColumnBlockCachedInt64Granule(smallVals, nil, nil)
			entryBytes = g.approxBytes
			if !cache.putGranuleCompact(ck, g) {
				t.Fatal("put initial s0 failed")
			}
		}
		for _, ck := range s1Keys {
			if !cache.putGranuleCompact(ck, newColumnBlockCachedInt64Granule(smallVals, nil, nil)) {
				t.Fatal("put initial s1 failed")
			}
		}

		// Pre-chunk resident = 4*entryBytes, floor = entryBytes -> pre-chunk avail = 3*entryBytes.
		// Pass 0 (watermark = s1Keys[0]-1) evicts s0Keys[0..1] (2*entryBytes, still above floor)
		// without hitting floorReached, then fires testEvictColdPassHook(0), which admits 20
		// more entries into shard 2. Without maxFreed=0, stale pre-chunk avail (3*entryBytes)
		// would cap total eviction at 3 entries and exit with incomplete=false, stranding
		// 20*entryBytes above minFloor.
		cache.memTrimFloorCap = entryBytes
		var admitted sync.Once
		cache.testEvictColdPassHook = func(int) {
			admitted.Do(func() {
				for _, ck := range s2AdmitKeys {
					if !cache.putGranuleCompact(ck, newColumnBlockCachedInt64Granule(smallVals, nil, nil)) {
						t.Errorf("mid-chunk admit failed")
					}
				}
			})
		}
		cache.memLimitFn = func() int64 { return simLimit }
		cache.memUsageFn = func() (int64, uint64, bool) { return simLimit - (1 << 20), 1, true }

		cache.maybeTrimForMemoryLimit()
		cache.trimWG.Wait()

		if got := cache.residentBytes.Load(); got > entryBytes {
			t.Fatalf("stale pre-chunk avail stranded mid-chunk admissions above minFloor: resident=%d floor=%d",
				got, entryBytes)
		}
		assertColumnBlockCacheInvariants(t, cache)
	})
}
