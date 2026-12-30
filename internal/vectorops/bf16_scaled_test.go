package vectorops

import (
	"math"
	"math/rand"
	"testing"
)

func TestTryEncodeScaledBFloat16(t *testing.T) {
	dimsList := []int{1, 3, 4, 7, 8, 15, 16, 31, 32, 128, 768, 1536}
	rng := rand.New(rand.NewSource(42))

	for _, dims := range dimsList {
		// 1. All zeros -> (1.0, true)
		zeros := make([]float32, dims)
		dst := make([]uint16, dims)
		scale, exact := TryEncodeScaledBFloat16(dst, zeros)
		if scale != 1.0 || !exact {
			t.Fatalf("dims=%d zeros: scale=%v exact=%v want (1.0, true)", dims, scale, exact)
		}

		// 2. Bit-exact BF16 inputs including -0.0 -> (1.0, true)
		bf16Exact := make([]float32, dims)
		for i := range bf16Exact {
			if i == 0 {
				bf16Exact[i] = float32(math.Copysign(0, -1))
				continue
			}
			v := float32((i%17)-8) * 0.25
			bf16Exact[i] = bfloat16ToFloat32One(float32ToBFloat16One(v))
		}
		scale, exact = TryEncodeScaledBFloat16(dst, bf16Exact)
		if scale != 1.0 || !exact {
			t.Fatalf("dims=%d bf16Exact: scale=%v exact=%v want (1.0, true)", dims, scale, exact)
		}
		for i, want := range bf16Exact {
			got := bfloat16ToFloat32One(dst[i]) * scale
			if math.Float32bits(got) != math.Float32bits(want) {
				t.Fatalf("dims=%d i=%d got bits=%08x want %08x", dims, i, math.Float32bits(got), math.Float32bits(want))
			}
		}

		// 3. Scaled inputs with non-zero low-16 bits factored out by maxAbs
		scaledSrc := make([]float32, dims)
		rowScale := float32(1.0 + float64(dims)*0.000123456)
		var maxAbs float32
		for i := range scaledSrc {
			base := bfloat16ToFloat32One(float32ToBFloat16One(float32(((i % 9) - 4)) / 4.0))
			if i == dims-1 {
				base = 1.0
			}
			scaledSrc[i] = base * rowScale
			if av := float32(math.Abs(float64(scaledSrc[i]))); av > maxAbs {
				maxAbs = av
			}
		}
		scale, _ = TryEncodeScaledBFloat16(dst, scaledSrc)
		if scale != maxAbs {
			t.Fatalf("dims=%d scaled: scale=%v want maxAbs=%v", dims, scale, maxAbs)
		}
		for i, want := range scaledSrc {
			got := bfloat16ToFloat32One(dst[i]) * scale
			diff := math.Abs(float64(got - want))
			tol := math.Max(1e-6, 1e-2*math.Abs(float64(want)))
			if diff > tol {
				t.Fatalf("dims=%d i=%d got=%v want=%v diff=%v tol=%v", dims, i, got, want, diff, tol)
			}
		}

		// 4. Random float32 vectors preserve bounded relative error
		randSrc := make([]float32, dims)
		maxAbs = 0
		for i := range randSrc {
			v := float32(rng.NormFloat64() * 1e-3)
			randSrc[i] = v
			if av := float32(math.Abs(float64(v))); av > maxAbs {
				maxAbs = av
			}
		}
		scale, _ = TryEncodeScaledBFloat16(dst, randSrc)
		if scale <= 0 || math.IsNaN(float64(scale)) || math.IsInf(float64(scale), 0) {
			t.Fatalf("dims=%d random: invalid scale=%v", dims, scale)
		}
		for i, want := range randSrc {
			got := bfloat16ToFloat32One(dst[i]) * scale
			diff := math.Abs(float64(got - want))
			tol := math.Max(1e-6*float64(maxAbs), 1e-2*math.Abs(float64(want)))
			if diff > tol {
				t.Fatalf("dims=%d i=%d got=%v want=%v diff=%v tol=%v", dims, i, got, want, diff, tol)
			}
		}
	}

	// Subnormals
	sub := []float32{1e-40, -5e-41, 2e-41, 0}
	dstSub := make([]uint16, len(sub))
	scale, _ := TryEncodeScaledBFloat16(dstSub, sub)
	if scale != 1e-40 {
		t.Fatalf("subnormal scale=%v want 1e-40", scale)
	}
	for i, want := range sub {
		got := bfloat16ToFloat32One(dstSub[i]) * scale
		diff := math.Abs(float64(got - want))
		if diff > 1e-42 {
			t.Fatalf("subnormal i=%d got=%g want=%g", i, got, want)
		}
	}

	// Mixed-magnitude finite vectors fall back to unscaled BF16 instead of
	// underflowing the small component to zero under maxAbs scaling.
	mixed := []float32{1e30, 1e-20}
	dstMixed := make([]uint16, len(mixed))
	scaleMixed, _ := TryEncodeScaledBFloat16(dstMixed, mixed)
	if scaleMixed != 1.0 {
		t.Fatalf("mixed scale=%v want 1.0", scaleMixed)
	}
	for i, want := range mixed {
		got := bfloat16ToFloat32One(dstMixed[i]) * scaleMixed
		if got == 0 || math.IsInf(float64(got), 0) || math.IsNaN(float64(got)) {
			t.Fatalf("mixed i=%d got=%g want finite nonzero near %g", i, got, want)
		}
		if math.Abs(float64(got-want))/math.Abs(float64(want)) > 1e-2 {
			t.Fatalf("mixed i=%d got=%g want=%g", i, got, want)
		}
	}

	// Non-finite inputs return (1.0, false) without dividing by NaN/Inf.
	for _, bad := range []float32{float32(math.NaN()), float32(math.Inf(1)), float32(math.Inf(-1))} {
		vec := []float32{1.0001, bad, -0.5}
		dstBad := make([]uint16, len(vec))
		scale, exact := TryEncodeScaledBFloat16(dstBad, vec)
		if scale != 1.0 || exact {
			t.Fatalf("non-finite %v: scale=%v exact=%v want (1.0, false)", bad, scale, exact)
		}
	}

	// Empty slice returns (1.0, true).
	scale, exact := TryEncodeScaledBFloat16(nil, nil)
	if scale != 1.0 || !exact {
		t.Fatalf("empty: scale=%v exact=%v want (1.0, true)", scale, exact)
	}

	// Short dst panics.
	defer func() {
		if r := recover(); r == nil {
			t.Fatal("expected panic for short dst")
		}
	}()
	TryEncodeScaledBFloat16(make([]uint16, 2), make([]float32, 3))
}

func TestTryEncodeScaledBFloat16ZeroAllocs(t *testing.T) {
	src := make([]float32, 128)
	for i := range src {
		src[i] = float32(i+1) * 0.00137
	}
	dst := make([]uint16, len(src))
	allocs := testing.AllocsPerRun(100, func() {
		_, _ = TryEncodeScaledBFloat16(dst, src)
	})
	if allocs != 0 {
		t.Fatalf("allocs=%v want 0", allocs)
	}
}
