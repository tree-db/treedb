package collections

import (
	"fmt"
	"math"
	"math/rand"
	"runtime"
	"runtime/debug"
	"sort"
	"strings"
	"sync"
	"testing"
)

func w19VecAlphaFixture(dims int, metric VectorMetric) (VectorIndexDefinition, QuantizedVectorIndexDefinition) {
	q := QuantizedVectorIndexDefinition{
		Name:  "embedding.scalar_u8.w19",
		Codec: QuantizedVectorCodecScalarU8,
		ScalarU8Calibration: &ScalarU8CalibrationConfig{
			Mode:     ScalarU8CalibrationModePerGranuleAlpha,
			Grouping: ScalarU8CalibrationGroupingStorageLayoutGranule,
			AlphaPolicy: ScalarU8AlphaPolicy{
				Name:        ScalarU8AlphaPolicyAbsQuantile,
				QuantilePPM: ScalarU8AlphaPolicyAbsQuantilePPM999,
			},
		},
	}
	def := VectorIndexDefinition{
		Name:             "embedding_graph_w19",
		Field:            "embedding",
		Metric:           metric,
		Dimensions:       dims,
		M:                3,
		Strategy:         VectorIndexStrategyColumnGraph,
		QuantizedIndexes: []QuantizedVectorIndexDefinition{q},
	}
	return def, q
}

func w19VecAlphaMakeRows(rowCount, dims int, seed int64, metric VectorMetric) []columnVectorGraphAssetRow {
	rng := rand.New(rand.NewSource(seed))
	rows := make([]columnVectorGraphAssetRow, rowCount)
	for i := range rows {
		vec := make([]float32, dims)
		var normSq float64
		for d := range vec {
			// Mix regular values with occasional heavy-tail outliers so the
			// 99.9% quantile differs meaningfully from max_abs.
			v := float32(rng.NormFloat64())
			if (i*dims+d)%257 == 0 {
				v *= 7.5
			}
			vec[d] = v
			normSq += float64(v) * float64(v)
		}
		invNorm := float32(1)
		if metric == VectorMetricCosine && normSq > 0 {
			invNorm = float32(1.0 / math.Sqrt(normSq))
		}
		rows[i] = columnVectorGraphAssetRow{
			ID:      []byte(fmt.Sprintf("w19-doc-%d", i)),
			Vector:  vec,
			InvNorm: invNorm,
		}
	}
	return rows
}

func w19VecAlphaReference(def VectorIndexDefinition, q QuantizedVectorIndexDefinition, rows []columnVectorGraphAssetRow) (float32, error) {
	if len(rows) == 0 {
		return 0, fmt.Errorf("abs_quantile has no coordinates")
	}
	absValues := make([]float64, 0, len(rows)*def.Dimensions)
	var maxAbs float64
	for _, row := range rows {
		invNorm := row.InvNorm
		if def.Metric != VectorMetricCosine && invNorm == 0 && vectorNormSquared(row.Vector) > 0 {
			computed, err := columnVectorGraphInvNormForMetric(def.Metric, row.Vector)
			if err != nil {
				return 0, err
			}
			invNorm = computed
		}
		for _, v := range row.Vector {
			abs := math.Abs(float64(v) * float64(invNorm))
			if abs > maxAbs {
				maxAbs = abs
			}
			absValues = append(absValues, abs)
		}
	}
	sort.Float64s(absValues)
	idx := int((uint64(len(absValues))*uint64(q.ScalarU8Calibration.AlphaPolicy.QuantilePPM) + 999999) / 1000000)
	if idx <= 0 {
		idx = 1
	}
	if idx > len(absValues) {
		idx = len(absValues)
	}
	alpha64 := absValues[idx-1]
	if !validColumnVectorGraphScalarU8Alpha(float32(alpha64)) && maxAbs > 0 {
		for _, c := range absValues {
			if validColumnVectorGraphScalarU8Alpha(float32(c)) {
				alpha64 = c
				break
			}
		}
	}
	alpha := float32(alpha64)
	if !validColumnVectorGraphScalarU8Alpha(alpha) {
		if def.Metric != VectorMetricCosine && maxAbs == 0 {
			return 1, nil
		}
		return 0, fmt.Errorf("computed alpha=%v is not positive finite", alpha)
	}
	return alpha, nil
}

func TestW19VecAlphaQuantileParity(t *testing.T) {
	cases := []struct {
		name   string
		rows   int
		dims   int
		metric VectorMetric
		seed   int64
	}{
		{name: "small_cosine", rows: 16, dims: 8, metric: VectorMetricCosine, seed: 11},
		{name: "medium_cosine", rows: 128, dims: 64, metric: VectorMetricCosine, seed: 23},
		{name: "l2_metric", rows: 64, dims: 32, metric: VectorMetricL2, seed: 37},
		{name: "ip_metric", rows: 96, dims: 48, metric: VectorMetricInnerProduct, seed: 41},
		{name: "grow_sequence", rows: 512, dims: 128, metric: VectorMetricCosine, seed: 53},
		{name: "shrink_after_grow", rows: 32, dims: 16, metric: VectorMetricCosine, seed: 71},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			def, q := w19VecAlphaFixture(tc.dims, tc.metric)
			rows := w19VecAlphaMakeRows(tc.rows, tc.dims, tc.seed, tc.metric)
			want, err := w19VecAlphaReference(def, q, rows)
			if err != nil {
				t.Fatalf("reference: %v", err)
			}
			// Call twice to exercise both fresh borrow and pooled reuse.
			for iter := 0; iter < 2; iter++ {
				got, err := computeColumnVectorGraphScalarU8GranuleAlpha(def, q, rows)
				if err != nil {
					t.Fatalf("iter=%d computeColumnVectorGraphScalarU8GranuleAlpha: %v", iter, err)
				}
				if math.Float32bits(got) != math.Float32bits(want) {
					t.Fatalf("iter=%d got alpha=%v (%#08x) want %v (%#08x)", iter, got, math.Float32bits(got), want, math.Float32bits(want))
				}
			}
		})
	}

	// Verify duplicate-heavy input and all-zero non-cosine fallback.
	t.Run("duplicates_and_zero_fallback", func(t *testing.T) {
		def, q := w19VecAlphaFixture(16, VectorMetricCosine)
		rows := make([]columnVectorGraphAssetRow, 100)
		for i := range rows {
			vec := make([]float32, 16)
			for d := range vec {
				vec[d] = 0.25
			}
			rows[i] = columnVectorGraphAssetRow{Vector: vec, InvNorm: 1}
		}
		got, err := computeColumnVectorGraphScalarU8GranuleAlpha(def, q, rows)
		if err != nil {
			t.Fatalf("duplicates: %v", err)
		}
		if math.Float32bits(got) != math.Float32bits(float32(0.25)) {
			t.Fatalf("duplicates got=%v want 0.25", got)
		}

		defL2, qL2 := w19VecAlphaFixture(16, VectorMetricL2)
		zeroRows := []columnVectorGraphAssetRow{{Vector: make([]float32, 16), InvNorm: 0}}
		gotZero, err := computeColumnVectorGraphScalarU8GranuleAlpha(defL2, qL2, zeroRows)
		if err != nil {
			t.Fatalf("zero L2 fallback: %v", err)
		}
		if gotZero != 1 {
			t.Fatalf("zero L2 fallback got=%v want 1", gotZero)
		}
	})
}

func TestW19VecAlphaEmptyAndOverflowAndErrors(t *testing.T) {
	def, q := w19VecAlphaFixture(16, VectorMetricCosine)
	if _, err := computeColumnVectorGraphScalarU8GranuleAlpha(def, q, nil); err == nil || !strings.Contains(err.Error(), "abs_quantile has no coordinates") {
		t.Fatalf("empty rows err=%v want abs_quantile has no coordinates", err)
	}

	// Overflow check must remain intact.
	overflowDef, overflowQ := w19VecAlphaFixture(math.MaxInt/2+1, VectorMetricCosine)
	twoRows := make([]columnVectorGraphAssetRow, 2)
	if _, err := computeColumnVectorGraphScalarU8GranuleAlpha(overflowDef, overflowQ, twoRows); err == nil || !strings.Contains(err.Error(), "overflow") {
		t.Fatalf("overflow rows err=%v want overflow", err)
	}

	// Early dimension mismatch error must return cleanly without poisoning reuse.
	badRows := []columnVectorGraphAssetRow{{Vector: make([]float32, 8), InvNorm: 1}}
	if _, err := computeColumnVectorGraphScalarU8GranuleAlpha(def, q, badRows); err == nil {
		t.Fatalf("expected dimension mismatch error")
	}
	goodRows := w19VecAlphaMakeRows(16, 16, 99, VectorMetricCosine)
	want, err := w19VecAlphaReference(def, q, goodRows)
	if err != nil {
		t.Fatalf("reference: %v", err)
	}
	got, err := computeColumnVectorGraphScalarU8GranuleAlpha(def, q, goodRows)
	if err != nil {
		t.Fatalf("post-error call: %v", err)
	}
	if math.Float32bits(got) != math.Float32bits(want) {
		t.Fatalf("post-error alpha=%v want %v", got, want)
	}
}

func TestW19VecAlphaConcurrentRace(t *testing.T) {
	type work struct {
		def  VectorIndexDefinition
		q    QuantizedVectorIndexDefinition
		rows []columnVectorGraphAssetRow
		want float32
	}
	sizes := []struct {
		rows int
		dims int
		seed int64
	}{
		{rows: 8, dims: 16, seed: 1},
		{rows: 64, dims: 64, seed: 2},
		{rows: 128, dims: 128, seed: 3},
		{rows: 32, dims: 256, seed: 4},
	}
	works := make([]work, len(sizes))
	for i, s := range sizes {
		def, q := w19VecAlphaFixture(s.dims, VectorMetricCosine)
		rows := w19VecAlphaMakeRows(s.rows, s.dims, s.seed, VectorMetricCosine)
		want, err := w19VecAlphaReference(def, q, rows)
		if err != nil {
			t.Fatalf("reference[%d]: %v", i, err)
		}
		works[i] = work{def: def, q: q, rows: rows, want: want}
	}

	const goroutines = 8
	const iters = 32
	var wg sync.WaitGroup
	errCh := make(chan error, goroutines)
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				w := works[(id+i)%len(works)]
				got, err := computeColumnVectorGraphScalarU8GranuleAlpha(w.def, w.q, w.rows)
				if err != nil {
					errCh <- fmt.Errorf("g=%d i=%d: %w", id, i, err)
					return
				}
				if math.Float32bits(got) != math.Float32bits(w.want) {
					errCh <- fmt.Errorf("g=%d i=%d: got=%v want=%v", id, i, got, w.want)
					return
				}
			}
			// Also mix empty calls into concurrent pool traffic.
			if _, err := computeColumnVectorGraphScalarU8GranuleAlpha(works[0].def, works[0].q, nil); err == nil {
				errCh <- fmt.Errorf("g=%d expected empty error", id)
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

func w19VecAlphaDrainPool() {
	// Two explicit GCs clear current and victim sync.Pool slots across all Ps,
	// including private slots left behind by prior concurrent tests.
	runtime.GC()
	runtime.GC()
	for columnVectorGraphScalarU8AlphaAbsValuesPool.Get() != nil {
	}
}

func TestW19VecAlphaPoolBypassAndBounds(t *testing.T) {
	// Pin GC and OS thread so sync.Pool state is observable across Get/Put.
	prevGC := debug.SetGCPercent(-1)
	defer debug.SetGCPercent(prevGC)
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()

	w19VecAlphaDrainPool()
	defer w19VecAlphaDrainPool()

	// 1. Empty input bypasses pool Get/Put.
	def, q := w19VecAlphaFixture(16, VectorMetricCosine)
	if _, err := computeColumnVectorGraphScalarU8GranuleAlpha(def, q, nil); err == nil || !strings.Contains(err.Error(), "abs_quantile has no coordinates") {
		t.Fatalf("empty rows err=%v want abs_quantile has no coordinates", err)
	}
	if got := columnVectorGraphScalarU8AlphaAbsValuesPool.Get(); got != nil {
		t.Fatalf("empty call unexpectedly populated pool with %T", got)
	}

	// 2. Oversized high-quantile input (need > 1<<20, QuantilePPM=999000) uses the
	// streaming bounded top-K min-heap (topK <= 1<<20), matches reference, and
	// returns a bounded pooled slice (cap == topK, not need).
	const maxCap = columnVectorGraphScalarU8AlphaAbsValuesPoolMaxCap
	overDef, overQ := w19VecAlphaFixture(maxCap+1, VectorMetricCosine)
	overRows := w19VecAlphaMakeRows(1, maxCap+1, 201, VectorMetricCosine)
	wantOver, err := w19VecAlphaReference(overDef, overQ, overRows)
	if err != nil {
		t.Fatalf("over reference: %v", err)
	}
	gotOver, err := computeColumnVectorGraphScalarU8GranuleAlpha(overDef, overQ, overRows)
	if err != nil {
		t.Fatalf("over compute: %v", err)
	}
	if math.Float32bits(gotOver) != math.Float32bits(wantOver) {
		t.Fatalf("over alpha=%v want %v", gotOver, wantOver)
	}
	overNeed := maxCap + 1
	overIdx := int((uint64(overNeed)*uint64(ScalarU8AlphaPolicyAbsQuantilePPM999) + 999999) / 1000000)
	overTopK := overNeed - (overIdx - 1)
	if got := columnVectorGraphScalarU8AlphaAbsValuesPool.Get(); got != nil {
		p, ok := got.(*[]float64)
		if !ok {
			t.Fatalf("oversized high-quantile call populated pool with unexpected type %T", got)
		}
		if len(*p) != 0 || cap(*p) != overTopK {
			t.Fatalf("pooled oversized top-K slice len=%d cap=%d want len=0 cap=%d", len(*p), cap(*p), overTopK)
		}
	}
	w19VecAlphaDrainPool()

	// 2b. Oversized mid-quantile fallback (need > 2*(1<<20), QuantilePPM=500000)
	// where both idx and topK exceed PoolMaxCap bypasses pool Get/Put.
	midPolicy := ScalarU8AlphaPolicy{
		Name:        ScalarU8AlphaPolicyAbsQuantile,
		QuantilePPM: 500000,
	}
	midRows := []columnVectorGraphAssetRow{overRows[0], overRows[0]} // need = 2*(maxCap+1)
	gotMid, err := computeColumnVectorGraphScalarU8GranuleAlphaWithPolicy(overDef, midPolicy, midRows)
	if err != nil {
		t.Fatalf("mid-quantile oversized compute: %v", err)
	}
	if !validColumnVectorGraphScalarU8Alpha(gotMid) {
		t.Fatalf("mid-quantile oversized alpha=%v is invalid", gotMid)
	}
	if got := columnVectorGraphScalarU8AlphaAbsValuesPool.Get(); got != nil {
		if p, ok := got.(*[]float64); ok {
			t.Fatalf("oversized mid-quantile call unexpectedly populated pool with *[]float64 (len=%d cap=%d)", len(*p), cap(*p))
		}
		t.Fatalf("oversized mid-quantile call unexpectedly populated pool with %T", got)
	}

	// 3. Direct put helper rejects cap > 1<<20 and accepts/resets cap <= 1<<20.
	oversized := make([]float64, 1, maxCap+1)
	putColumnVectorGraphScalarU8AlphaAbsValues(&oversized)
	if got := columnVectorGraphScalarU8AlphaAbsValuesPool.Get(); got != nil {
		t.Fatalf("put helper accepted oversized cap=%d", cap(oversized))
	}
	exactCap := make([]float64, 5, maxCap)
	putColumnVectorGraphScalarU8AlphaAbsValues(&exactCap)
	if len(exactCap) != 0 {
		t.Fatalf("put helper did not reset len to 0: got %d", len(exactCap))
	}
	// Drain exactCap so subsequent checks start cleanly.
	w19VecAlphaDrainPool()

	// 4. Exact boundary (need == 1<<20) matches reference and pools a bounded top-K heap slice.
	exactDef, exactQ := w19VecAlphaFixture(maxCap, VectorMetricCosine)
	exactRows := w19VecAlphaMakeRows(1, maxCap, 202, VectorMetricCosine)
	wantExact, err := w19VecAlphaReference(exactDef, exactQ, exactRows)
	if err != nil {
		t.Fatalf("exact reference: %v", err)
	}
	gotExact, err := computeColumnVectorGraphScalarU8GranuleAlpha(exactDef, exactQ, exactRows)
	if err != nil {
		t.Fatalf("exact compute: %v", err)
	}
	if math.Float32bits(gotExact) != math.Float32bits(wantExact) {
		t.Fatalf("exact alpha=%v want %v", gotExact, wantExact)
	}
	exactIdx := int((uint64(maxCap)*uint64(ScalarU8AlphaPolicyAbsQuantilePPM999) + 999999) / 1000000)
	exactTopK := maxCap - (exactIdx - 1)
	if got := columnVectorGraphScalarU8AlphaAbsValuesPool.Get(); got != nil {
		p, ok := got.(*[]float64)
		if !ok {
			t.Fatalf("pool returned unexpected type %T (want *[]float64)", got)
		}
		if len(*p) != 0 || cap(*p) != exactTopK {
			t.Fatalf("pooled exact slice len=%d cap=%d want len=0 cap=%d", len(*p), cap(*p), exactTopK)
		}
	}

	// 5. Pool reuse & grow path: verify small pooled *[]float64 is reused and grown safely.
	// Use need=2048 (topK=3) and need=32768 (topK=33) so QuantilePPM=999000 exercises
	// the pooled streaming min-heap path (topK > 1).
	w19VecAlphaDrainPool()
	smallRows := w19VecAlphaMakeRows(128, 16, 203, VectorMetricCosine) // need=2048, topK=3
	wantSmall, err := w19VecAlphaReference(def, q, smallRows)
	if err != nil {
		t.Fatalf("small reference: %v", err)
	}
	reused := false
	for attempt := 0; attempt < 64; attempt++ {
		seedSlice := make([]float64, 0, 16)
		seedPtr := &seedSlice
		columnVectorGraphScalarU8AlphaAbsValuesPool.Put(seedPtr)
		got, err := computeColumnVectorGraphScalarU8GranuleAlpha(def, q, smallRows)
		if err != nil {
			t.Fatalf("reuse call: %v", err)
		}
		if math.Float32bits(got) != math.Float32bits(wantSmall) {
			t.Fatalf("reuse alpha=%v want %v", got, wantSmall)
		}
		if pooled, _ := columnVectorGraphScalarU8AlphaAbsValuesPool.Get().(*[]float64); pooled == seedPtr && len(*pooled) == 0 && cap(*pooled) >= 16 {
			reused = true
			break
		}
	}
	if !reused {
		t.Fatalf("failed to observe pooled *[]float64 reuse after 64 attempts")
	}
	// Grow a smaller pooled slice to a larger topK <= maxCap.
	growRows := w19VecAlphaMakeRows(2048, 16, 204, VectorMetricCosine) // need=32768, topK=33
	wantGrow, err := w19VecAlphaReference(def, q, growRows)
	if err != nil {
		t.Fatalf("grow reference: %v", err)
	}
	grew := false
	for attempt := 0; attempt < 64; attempt++ {
		tiny := make([]float64, 0, 16)
		tinyPtr := &tiny
		columnVectorGraphScalarU8AlphaAbsValuesPool.Put(tinyPtr)
		got, err := computeColumnVectorGraphScalarU8GranuleAlpha(def, q, growRows)
		if err != nil {
			t.Fatalf("grow call: %v", err)
		}
		if math.Float32bits(got) != math.Float32bits(wantGrow) {
			t.Fatalf("grow alpha=%v want %v", got, wantGrow)
		}
		if pooled, _ := columnVectorGraphScalarU8AlphaAbsValuesPool.Get().(*[]float64); pooled == tinyPtr && len(*pooled) == 0 && cap(*pooled) >= 33 {
			grew = true
			break
		}
	}
	if !grew {
		t.Fatalf("failed to observe pooled *[]float64 grow-and-return after 64 attempts")
	}

	// 6. Early error return still returns pooled slice reset to len=0.
	badRows := make([]columnVectorGraphAssetRow, 128) // need=2048, topK=3 -> borrows from pool
	badRows[0] = columnVectorGraphAssetRow{Vector: make([]float32, 8), InvNorm: 1}
	errReturned := false
	for attempt := 0; attempt < 64; attempt++ {
		errSlice := make([]float64, 0, 64)
		errPtr := &errSlice
		columnVectorGraphScalarU8AlphaAbsValuesPool.Put(errPtr)
		if _, err := computeColumnVectorGraphScalarU8GranuleAlpha(def, q, badRows); err == nil {
			t.Fatalf("expected dimension mismatch error")
		}
		if pooled, _ := columnVectorGraphScalarU8AlphaAbsValuesPool.Get().(*[]float64); pooled == errPtr && len(*pooled) == 0 && cap(*pooled) >= 64 {
			errReturned = true
			break
		}
	}
	if !errReturned {
		t.Fatalf("failed to observe pooled *[]float64 return on early error after 64 attempts")
	}

	// 7. Oversized slice injected into pool is discarded instead of returned.
	w19VecAlphaDrainPool()
	huge := make([]float64, 0, maxCap+1)
	hugePtr := &huge
	for attempt := 0; attempt < 64; attempt++ {
		columnVectorGraphScalarU8AlphaAbsValuesPool.Put(hugePtr)
		got, err := computeColumnVectorGraphScalarU8GranuleAlpha(def, q, smallRows)
		if err != nil {
			t.Fatalf("discard call: %v", err)
		}
		if math.Float32bits(got) != math.Float32bits(wantSmall) {
			t.Fatalf("discard alpha=%v want %v", got, wantSmall)
		}
		if pooled, _ := columnVectorGraphScalarU8AlphaAbsValuesPool.Get().(*[]float64); pooled == hugePtr {
			t.Fatalf("oversized pooled slice (cap=%d) was returned to pool", cap(*pooled))
		}
	}
}

func BenchmarkW19ScalarU8GranuleAlpha(b *testing.B) {
	configs := []struct {
		name string
		rows int
		dims int
	}{
		{name: "rows256_dims384", rows: 256, dims: 384},
		{name: "rows1024_dims128", rows: 1024, dims: 128},
		{name: "rows2048_dims256", rows: 2048, dims: 256},
	}
	for _, cfg := range configs {
		b.Run(cfg.name, func(b *testing.B) {
			def, q := w19VecAlphaFixture(cfg.dims, VectorMetricCosine)
			rows := w19VecAlphaMakeRows(cfg.rows, cfg.dims, 1579, VectorMetricCosine)
			// Warm once before steady-state timing.
			if _, err := computeColumnVectorGraphScalarU8GranuleAlpha(def, q, rows); err != nil {
				b.Fatalf("warmup: %v", err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			var sink float32
			for i := 0; i < b.N; i++ {
				alpha, err := computeColumnVectorGraphScalarU8GranuleAlpha(def, q, rows)
				if err != nil {
					b.Fatalf("computeColumnVectorGraphScalarU8GranuleAlpha: %v", err)
				}
				sink = alpha
			}
			if sink <= 0 {
				b.Fatalf("unexpected alpha=%v", sink)
			}
		})
	}
}
