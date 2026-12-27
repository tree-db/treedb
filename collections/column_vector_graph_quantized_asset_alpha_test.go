package collections

import (
	"errors"
	"fmt"
	"math"
	"math/rand"
	"testing"
)

func scalarU8QuantileDef(dims int, metric VectorMetric, quantilePPM uint32) (VectorIndexDefinition, QuantizedVectorIndexDefinition) {
	def := VectorIndexDefinition{
		Name:       "vec",
		Dimensions: dims,
		Metric:     metric,
	}
	q := QuantizedVectorIndexDefinition{
		Name:    "q_u8",
		Codec:   QuantizedVectorCodecScalarU8,
		Version: 1,
		ScalarU8Calibration: &ScalarU8CalibrationConfig{
			Mode:     ScalarU8CalibrationModePerGranuleAlpha,
			Grouping: ScalarU8CalibrationGroupingStorageLayoutGranule,
			AlphaPolicy: ScalarU8AlphaPolicy{
				Name:        ScalarU8AlphaPolicyAbsQuantile,
				QuantilePPM: quantilePPM,
			},
		},
	}
	return def, q
}

func makeSyntheticAlphaRows(rowCount, dims int, seed int64) []columnVectorGraphAssetRow {
	rng := rand.New(rand.NewSource(seed))
	backing := make([]float32, rowCount*dims)
	rows := make([]columnVectorGraphAssetRow, rowCount)
	for r := 0; r < rowCount; r++ {
		vec := backing[r*dims : (r+1)*dims]
		var normSq float64
		for d := 0; d < dims; d++ {
			v := float32(rng.NormFloat64())
			vec[d] = v
			normSq += float64(v) * float64(v)
		}
		invNorm := float32(1.0)
		if normSq > 0 {
			invNorm = float32(1.0 / math.Sqrt(normSq))
		}
		rows[r] = columnVectorGraphAssetRow{
			Vector:  vec,
			InvNorm: invNorm,
		}
	}
	return rows
}

// referenceComputeScalarU8GranuleAlpha implements the original full-slice
// quickselectFloat64 + post-scan valid-alpha fallback for bit-exact parity tests.
func referenceComputeScalarU8GranuleAlpha(def VectorIndexDefinition, policy ScalarU8AlphaPolicy, rows []columnVectorGraphAssetRow) (float32, error) {
	var absValues []float64
	if policy.Name == ScalarU8AlphaPolicyAbsQuantile {
		if def.Dimensions <= 0 {
			return 0, fmt.Errorf("dimensions=%d must be positive", def.Dimensions)
		}
		if len(rows) != 0 && def.Dimensions > math.MaxInt/len(rows) {
			return 0, errors.New("abs_quantile coordinate count overflow")
		}
		absValues = make([]float64, 0, len(rows)*def.Dimensions)
	}
	maxAbs := float64(0)
	for rowIdx, row := range rows {
		if len(row.Vector) != def.Dimensions {
			return 0, fmt.Errorf("row %d vector dimensions=%d want %d", rowIdx, len(row.Vector), def.Dimensions)
		}
		invNorm := row.InvNorm
		if def.Metric == VectorMetricCosine {
			if invNorm <= 0 || math.IsNaN(float64(invNorm)) || math.IsInf(float64(invNorm), 0) {
				return 0, fmt.Errorf("row %d inverse norm is invalid", rowIdx)
			}
		} else {
			if math.IsNaN(float64(invNorm)) || math.IsInf(float64(invNorm), 0) || invNorm < 0 {
				return 0, fmt.Errorf("row %d inverse norm is invalid", rowIdx)
			}
			if invNorm == 0 && vectorNormSquared(row.Vector) > 0 {
				computed, normErr := columnVectorGraphInvNormForMetric(def.Metric, row.Vector)
				if normErr != nil {
					return 0, fmt.Errorf("row %d inverse norm: %w", rowIdx, normErr)
				}
				invNorm = computed
			}
		}
		for _, value := range row.Vector {
			normalized := float64(value) * float64(invNorm)
			if math.IsNaN(normalized) || math.IsInf(normalized, 0) {
				return 0, fmt.Errorf("row %d normalized coordinate is not finite", rowIdx)
			}
			abs := math.Abs(normalized)
			if abs > maxAbs {
				maxAbs = abs
			}
			if policy.Name == ScalarU8AlphaPolicyAbsQuantile {
				absValues = append(absValues, abs)
			}
		}
	}
	alpha64 := maxAbs
	if policy.Name == ScalarU8AlphaPolicyAbsQuantile {
		if len(absValues) == 0 {
			return 0, errors.New("abs_quantile has no coordinates")
		}
		idx := int((uint64(len(absValues))*uint64(policy.QuantilePPM) + 999999) / 1000000)
		if idx <= 0 {
			idx = 1
		}
		if idx > len(absValues) {
			idx = len(absValues)
		}
		alpha64 = quickselectFloat64(absValues, idx-1)
		if !validColumnVectorGraphScalarU8Alpha(float32(alpha64)) && maxAbs > 0 {
			best := math.Inf(1)
			for _, candidate := range absValues {
				if candidate < best && validColumnVectorGraphScalarU8Alpha(float32(candidate)) {
					best = candidate
				}
			}
			if !math.IsInf(best, 1) {
				alpha64 = best
			} else if validColumnVectorGraphScalarU8Alpha(float32(maxAbs)) {
				alpha64 = maxAbs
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

func assertScalarU8AlphaBitExact(t *testing.T, label string, got float32, gotErr error, want float32, wantErr error) {
	t.Helper()
	if (gotErr != nil) != (wantErr != nil) {
		t.Fatalf("%s: err=%v wantErr=%v (got=%v want=%v)", label, gotErr, wantErr, got, want)
	}
	if gotErr != nil {
		return
	}
	if math.Float32bits(got) != math.Float32bits(want) {
		t.Fatalf("%s: got=%g (0x%08x) want=%g (0x%08x)", label, got, math.Float32bits(got), want, math.Float32bits(want))
	}
}

var scalarU8AlphaTestQuantilePPMs = []uint32{
	1,
	500000,
	990000,
	999000,
	999900,
	1000000,
}

func TestComputeColumnVectorGraphScalarU8GranuleAlpha_PublicParity(t *testing.T) {
	def, q := scalarU8QuantileDef(384, VectorMetricCosine, ScalarU8AlphaPolicyAbsQuantilePPM999)
	rows := makeSyntheticAlphaRows(4096, 384, 42) // need = 1,572,864 > 1<<20

	got, gotErr := computeColumnVectorGraphScalarU8GranuleAlpha(def, q, rows)
	want, wantErr := referenceComputeScalarU8GranuleAlpha(def, q.ScalarU8Calibration.AlphaPolicy, rows)
	assertScalarU8AlphaBitExact(t, "large_granule_ppm999000", got, gotErr, want, wantErr)
}

func TestComputeColumnVectorGraphScalarU8GranuleAlpha_QuantileSweep(t *testing.T) {
	cases := []struct {
		name     string
		rowCount int
		dims     int
		seed     int64
	}{
		{name: "small_64", rowCount: 8, dims: 8, seed: 1},
		{name: "medium_100k", rowCount: 256, dims: 384, seed: 2},
		{name: "large_over_pool_cap", rowCount: 4096, dims: 384, seed: 3}, // need = 1,572,864 > 1<<20
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rows := makeSyntheticAlphaRows(tc.rowCount, tc.dims, tc.seed)
			def := VectorIndexDefinition{
				Name:       "vec",
				Dimensions: tc.dims,
				Metric:     VectorMetricCosine,
			}
			for _, ppm := range scalarU8AlphaTestQuantilePPMs {
				policy := ScalarU8AlphaPolicy{
					Name:        ScalarU8AlphaPolicyAbsQuantile,
					QuantilePPM: ppm,
				}
				got, gotErr := computeColumnVectorGraphScalarU8GranuleAlphaWithPolicy(def, policy, rows)
				want, wantErr := referenceComputeScalarU8GranuleAlpha(def, policy, rows)
				assertScalarU8AlphaBitExact(t, fmt.Sprintf("%s/ppm=%d", tc.name, ppm), got, gotErr, want, wantErr)
			}
			// Also verify MaxAbs policy parity.
			maxPolicy := ScalarU8AlphaPolicy{Name: ScalarU8AlphaPolicyMaxAbs}
			got, gotErr := computeColumnVectorGraphScalarU8GranuleAlphaWithPolicy(def, maxPolicy, rows)
			want, wantErr := referenceComputeScalarU8GranuleAlpha(def, maxPolicy, rows)
			assertScalarU8AlphaBitExact(t, tc.name+"/max_abs", got, gotErr, want, wantErr)
		})
	}
}

func TestComputeColumnVectorGraphScalarU8GranuleAlpha_TiesAndDuplicates(t *testing.T) {
	const (
		rowCount = 512
		dims     = 64 // need = 32,768 (triggers MinHeap, MaxHeap, MaxOnly, Quickselect)
	)
	def := VectorIndexDefinition{Name: "vec", Dimensions: dims, Metric: VectorMetricL2}

	t.Run("all_equal", func(t *testing.T) {
		rows := make([]columnVectorGraphAssetRow, rowCount)
		for r := range rows {
			vec := make([]float32, dims)
			for d := range vec {
				if d%2 == 0 {
					vec[d] = 0.25
				} else {
					vec[d] = -0.25
				}
			}
			rows[r] = columnVectorGraphAssetRow{Vector: vec, InvNorm: 1}
		}
		for _, ppm := range scalarU8AlphaTestQuantilePPMs {
			policy := ScalarU8AlphaPolicy{Name: ScalarU8AlphaPolicyAbsQuantile, QuantilePPM: ppm}
			got, gotErr := computeColumnVectorGraphScalarU8GranuleAlphaWithPolicy(def, policy, rows)
			want, wantErr := referenceComputeScalarU8GranuleAlpha(def, policy, rows)
			assertScalarU8AlphaBitExact(t, fmt.Sprintf("all_equal/ppm=%d", ppm), got, gotErr, want, wantErr)
		}
	})

	t.Run("heavy_ties_at_quantile_boundary", func(t *testing.T) {
		rng := rand.New(rand.NewSource(99))
		palette := []float32{0, 0.1, 0.5, 1.0, 2.0, 2.0, 2.0, 5.0}
		rows := make([]columnVectorGraphAssetRow, rowCount)
		for r := range rows {
			vec := make([]float32, dims)
			for d := range vec {
				v := palette[rng.Intn(len(palette))]
				if rng.Intn(2) == 0 {
					v = -v
				}
				vec[d] = v
			}
			rows[r] = columnVectorGraphAssetRow{Vector: vec, InvNorm: 1}
		}
		for _, ppm := range scalarU8AlphaTestQuantilePPMs {
			policy := ScalarU8AlphaPolicy{Name: ScalarU8AlphaPolicyAbsQuantile, QuantilePPM: ppm}
			got, gotErr := computeColumnVectorGraphScalarU8GranuleAlphaWithPolicy(def, policy, rows)
			want, wantErr := referenceComputeScalarU8GranuleAlpha(def, policy, rows)
			assertScalarU8AlphaBitExact(t, fmt.Sprintf("heavy_ties/ppm=%d", ppm), got, gotErr, want, wantErr)
		}
	})
}

func TestComputeColumnVectorGraphScalarU8GranuleAlpha_AllZeros(t *testing.T) {
	const (
		rowCount = 64
		dims     = 32
	)
	rows := make([]columnVectorGraphAssetRow, rowCount)
	for r := range rows {
		rows[r] = columnVectorGraphAssetRow{Vector: make([]float32, dims), InvNorm: 1}
	}

	for _, metric := range []VectorMetric{VectorMetricL2, VectorMetricInnerProduct, VectorMetricCosine} {
		def := VectorIndexDefinition{Name: "vec", Dimensions: dims, Metric: metric}
		for _, ppm := range scalarU8AlphaTestQuantilePPMs {
			policy := ScalarU8AlphaPolicy{Name: ScalarU8AlphaPolicyAbsQuantile, QuantilePPM: ppm}
			got, gotErr := computeColumnVectorGraphScalarU8GranuleAlphaWithPolicy(def, policy, rows)
			want, wantErr := referenceComputeScalarU8GranuleAlpha(def, policy, rows)
			assertScalarU8AlphaBitExact(t, fmt.Sprintf("zeros/%s/ppm=%d", metric, ppm), got, gotErr, want, wantErr)
			if metric != VectorMetricCosine && (gotErr != nil || got != 1) {
				t.Fatalf("zeros/%s/ppm=%d: expected (1, nil), got (%v, %v)", metric, ppm, got, gotErr)
			}
			if metric == VectorMetricCosine && gotErr == nil {
				t.Fatalf("zeros/cosine/ppm=%d: expected error, got alpha=%v", ppm, got)
			}
		}
	}
}

func TestComputeColumnVectorGraphScalarU8GranuleAlpha_SubnormalsAndMaxFloat32Overflow(t *testing.T) {
	const (
		rowCount = 64
		dims     = 32 // need = 2048 (exercises MinHeap, MaxHeap, MaxOnly, Quickselect)
	)
	def := VectorIndexDefinition{Name: "vec", Dimensions: dims, Metric: VectorMetricL2}

	t.Run("subnormals_rounding_to_float32_zero_with_valid_fallback", func(t *testing.T) {
		rows := make([]columnVectorGraphAssetRow, rowCount)
		for r := range rows {
			vec := make([]float32, dims)
			for d := range vec {
				// float64(SmallestNonzeroFloat32) * 0.1 > 0, but float32(abs) == 0.
				vec[d] = math.SmallestNonzeroFloat32
			}
			rows[r] = columnVectorGraphAssetRow{Vector: vec, InvNorm: 0.1}
		}
		// Place two valid coordinates at the end (below topK for low quantiles,
		// so low quantiles select the subnormal and must fall back to minValidAbs).
		rows[rowCount-1].Vector[dims-2] = 1e-10
		rows[rowCount-1].Vector[dims-1] = 1e-5

		for _, ppm := range scalarU8AlphaTestQuantilePPMs {
			policy := ScalarU8AlphaPolicy{Name: ScalarU8AlphaPolicyAbsQuantile, QuantilePPM: ppm}
			got, gotErr := computeColumnVectorGraphScalarU8GranuleAlphaWithPolicy(def, policy, rows)
			want, wantErr := referenceComputeScalarU8GranuleAlpha(def, policy, rows)
			assertScalarU8AlphaBitExact(t, fmt.Sprintf("subnormal_fallback/ppm=%d", ppm), got, gotErr, want, wantErr)
		}
	})

	t.Run("all_subnormals_no_valid_float32", func(t *testing.T) {
		rows := make([]columnVectorGraphAssetRow, rowCount)
		for r := range rows {
			vec := make([]float32, dims)
			for d := range vec {
				vec[d] = math.SmallestNonzeroFloat32
			}
			rows[r] = columnVectorGraphAssetRow{Vector: vec, InvNorm: 0.1}
		}
		for _, ppm := range scalarU8AlphaTestQuantilePPMs {
			policy := ScalarU8AlphaPolicy{Name: ScalarU8AlphaPolicyAbsQuantile, QuantilePPM: ppm}
			got, gotErr := computeColumnVectorGraphScalarU8GranuleAlphaWithPolicy(def, policy, rows)
			want, wantErr := referenceComputeScalarU8GranuleAlpha(def, policy, rows)
			assertScalarU8AlphaBitExact(t, fmt.Sprintf("all_subnormal/ppm=%d", ppm), got, gotErr, want, wantErr)
			if gotErr == nil {
				t.Fatalf("all_subnormal/ppm=%d: expected error, got %v", ppm, got)
			}
		}
	})

	t.Run("values_above_MaxFloat32_with_valid_fallback", func(t *testing.T) {
		rows := make([]columnVectorGraphAssetRow, rowCount)
		for r := range rows {
			vec := make([]float32, dims)
			for d := range vec {
				// float64(MaxFloat32) * 2.0 is finite in float64, but float32(abs) == +Inf.
				vec[d] = math.MaxFloat32
			}
			rows[r] = columnVectorGraphAssetRow{Vector: vec, InvNorm: 2.0}
		}
		// Inject two finite-in-float32 coordinates (0.5*2=1.0 and 0.25*2=0.5).
		rows[0].Vector[0] = 0.5
		rows[rowCount-1].Vector[dims-1] = 0.25

		for _, ppm := range scalarU8AlphaTestQuantilePPMs {
			policy := ScalarU8AlphaPolicy{Name: ScalarU8AlphaPolicyAbsQuantile, QuantilePPM: ppm}
			got, gotErr := computeColumnVectorGraphScalarU8GranuleAlphaWithPolicy(def, policy, rows)
			want, wantErr := referenceComputeScalarU8GranuleAlpha(def, policy, rows)
			assertScalarU8AlphaBitExact(t, fmt.Sprintf("gt_maxfloat32_fallback/ppm=%d", ppm), got, gotErr, want, wantErr)
		}
	})

	t.Run("all_values_above_MaxFloat32", func(t *testing.T) {
		rows := make([]columnVectorGraphAssetRow, rowCount)
		for r := range rows {
			vec := make([]float32, dims)
			for d := range vec {
				vec[d] = math.MaxFloat32
			}
			rows[r] = columnVectorGraphAssetRow{Vector: vec, InvNorm: 2.0}
		}
		for _, ppm := range scalarU8AlphaTestQuantilePPMs {
			policy := ScalarU8AlphaPolicy{Name: ScalarU8AlphaPolicyAbsQuantile, QuantilePPM: ppm}
			got, gotErr := computeColumnVectorGraphScalarU8GranuleAlphaWithPolicy(def, policy, rows)
			want, wantErr := referenceComputeScalarU8GranuleAlpha(def, policy, rows)
			assertScalarU8AlphaBitExact(t, fmt.Sprintf("all_gt_maxfloat32/ppm=%d", ppm), got, gotErr, want, wantErr)
			if gotErr == nil {
				t.Fatalf("all_gt_maxfloat32/ppm=%d: expected error, got %v", ppm, got)
			}
		}
	})
}

func TestComputeColumnVectorGraphScalarU8GranuleAlpha_NonFiniteAndErrors(t *testing.T) {
	const (
		rowCount = 64
		dims     = 32
	)
	def := VectorIndexDefinition{Name: "vec", Dimensions: dims, Metric: VectorMetricCosine}

	nonFiniteVals := []struct {
		name string
		val  float32
	}{
		{name: "NaN", val: float32(math.NaN())},
		{name: "PosInf", val: float32(math.Inf(1))},
		{name: "NegInf", val: float32(math.Inf(-1))},
	}

	for _, nf := range nonFiniteVals {
		for _, pos := range []struct {
			name string
			row  int
			dim  int
		}{
			{name: "first", row: 0, dim: 0},
			{name: "last_after_heap_ready", row: rowCount - 1, dim: dims - 1},
		} {
			rows := makeSyntheticAlphaRows(rowCount, dims, 7)
			rows[pos.row].Vector[pos.dim] = nf.val
			for _, ppm := range scalarU8AlphaTestQuantilePPMs {
				policy := ScalarU8AlphaPolicy{Name: ScalarU8AlphaPolicyAbsQuantile, QuantilePPM: ppm}
				got, gotErr := computeColumnVectorGraphScalarU8GranuleAlphaWithPolicy(def, policy, rows)
				want, wantErr := referenceComputeScalarU8GranuleAlpha(def, policy, rows)
				assertScalarU8AlphaBitExact(t, fmt.Sprintf("%s/%s/ppm=%d", nf.name, pos.name, ppm), got, gotErr, want, wantErr)
				if gotErr == nil {
					t.Fatalf("%s/%s/ppm=%d: expected non-finite error, got alpha=%v", nf.name, pos.name, ppm, got)
				}
			}
		}
	}

	// Empty rows & invalid dimensions parity.
	policy999 := ScalarU8AlphaPolicy{Name: ScalarU8AlphaPolicyAbsQuantile, QuantilePPM: ScalarU8AlphaPolicyAbsQuantilePPM999}
	got, gotErr := computeColumnVectorGraphScalarU8GranuleAlphaWithPolicy(def, policy999, nil)
	want, wantErr := referenceComputeScalarU8GranuleAlpha(def, policy999, nil)
	assertScalarU8AlphaBitExact(t, "empty_rows", got, gotErr, want, wantErr)
	if gotErr == nil {
		t.Fatalf("empty_rows: expected error")
	}

	badDimDef := VectorIndexDefinition{Name: "vec", Dimensions: 0, Metric: VectorMetricCosine}
	got, gotErr = computeColumnVectorGraphScalarU8GranuleAlphaWithPolicy(badDimDef, policy999, nil)
	want, wantErr = referenceComputeScalarU8GranuleAlpha(badDimDef, policy999, nil)
	assertScalarU8AlphaBitExact(t, "zero_dims", got, gotErr, want, wantErr)
	if gotErr == nil {
		t.Fatalf("zero_dims: expected error")
	}
}

func BenchmarkComputeColumnVectorGraphScalarU8GranuleAlpha_LargeGranule(b *testing.B) {
	const (
		rowCount = 8192
		dims     = 768 // need = 6,291,456 floats (~48 MiB unpooled slice vs ~50 KiB top-K min-heap)
	)
	def, q := scalarU8QuantileDef(dims, VectorMetricCosine, ScalarU8AlphaPolicyAbsQuantilePPM999)
	rows := makeSyntheticAlphaRows(rowCount, dims, 1690)

	// Warm the pool once before timing.
	alpha, err := computeColumnVectorGraphScalarU8GranuleAlpha(def, q, rows)
	if err != nil {
		b.Fatalf("warmup failed: %v", err)
	}
	if !validColumnVectorGraphScalarU8Alpha(alpha) {
		b.Fatalf("warmup produced invalid alpha: %v", alpha)
	}

	b.ReportAllocs()
	b.ResetTimer()
	var sink float32
	for i := 0; i < b.N; i++ {
		a, err := computeColumnVectorGraphScalarU8GranuleAlpha(def, q, rows)
		if err != nil {
			b.Fatalf("compute failed: %v", err)
		}
		sink = a
	}
	if sink == 0 {
		b.Fatalf("unexpected zero alpha")
	}
}
