package cowbtree

import (
	"fmt"
	"math/rand"
	"testing"
)

func TestBytesLeafCursorNilAndEmpty(t *testing.T) {
	var cur BytesLeafCursor[string]
	cur.Init(nil)
	if k, v, ok := cur.Get([]byte("a")); ok || k != "" || v != "" {
		t.Fatalf("nil map hit: (%q, %q, %v)", k, v, ok)
	}

	empty := NewMap[string, string](32).SealOwned()
	cur.Init(empty)
	for _, k := range []string{"", "a", "zzz"} {
		if gk, gv, ok := cur.Get([]byte(k)); ok || gk != "" || gv != "" {
			t.Fatalf("empty map hit for %q: (%q, %q, %v)", k, gk, gv, ok)
		}
	}
	cur.Reset()
	if gk, gv, ok := cur.Get([]byte("a")); ok || gk != "" || gv != "" {
		t.Fatalf("empty map hit after Reset: (%q, %q, %v)", gk, gv, ok)
	}
}

func TestBytesLeafCursorSingleLeaf(t *testing.T) {
	for _, count := range []int{1, 2, 10, 63} {
		t.Run(fmt.Sprintf("n=%d", count), func(t *testing.T) {
			m := NewMap[string, string](32)
			keys := make([]string, count)
			for i := 0; i < count; i++ {
				keys[i] = fmt.Sprintf("k%04d", i*2+2)
				m.Set(keys[i], fmt.Sprintf("v%04d", i*2+2))
			}
			sealed := m.SealOwned()

			var cur BytesLeafCursor[string]
			cur.Init(sealed)

			// Probe before-min, every hit, every gap miss, duplicate, and after-max.
			probes := make([]string, 0, count*3+4)
			probes = append(probes, "", "k0000", "k0001")
			for i := 0; i < count; i++ {
				probes = append(probes, keys[i], keys[i], fmt.Sprintf("k%04d", i*2+3))
			}
			probes = append(probes, "z", "zzzz")

			for _, p := range probes {
				wk, wv, wok := GetEntryBytes(sealed, []byte(p))
				gk, gv, gok := cur.Get([]byte(p))
				if gok != wok || gk != wk || gv != wv {
					t.Fatalf("probe %q: got (%q, %q, %v), want (%q, %q, %v)", p, gk, gv, gok, wk, wv, wok)
				}
			}

			// Out-of-order backtrack within the same leaf and past before-min.
			for _, p := range []string{keys[count/2], keys[0], "k0000", keys[count-1], keys[0], "zzzz"} {
				wk, wv, wok := GetEntryBytes(sealed, []byte(p))
				gk, gv, gok := cur.Get([]byte(p))
				if gok != wok || gk != wk || gv != wv {
					t.Fatalf("backtrack %q: got (%q, %q, %v), want (%q, %q, %v)", p, gk, gv, gok, wk, wv, wok)
				}
			}
		})
	}
}

func TestBytesLeafCursorMultiLevelParityAndZeroAlloc(t *testing.T) {
	// Test both standard degree-32 tree (>4000 keys, 3 levels) and degree-2
	// deep tree (> bytesLeafCursorMaxDepth internal levels to exercise
	// stack-cap fallback).
	cases := []struct {
		name   string
		degree int
		n      int
		prefix string
	}{
		{"deg32_4500", 32, 4500, "shared-prefix-0123456789/"},
		{"deg32_short", 32, 2000, ""},
		{"deg2_deep", 2, 1600, "p/"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m := NewMap[string, string](tc.degree)
			for i := 0; i < tc.n; i++ {
				k := fmt.Sprintf("%s%06d", tc.prefix, i*2+2)
				v := fmt.Sprintf("val-%06d", i*2+2)
				m.Set(k, v)
			}
			sealed := m.SealOwned()
			if tc.name == "deg2_deep" {
				internalDepth := 0
				for n := sealed.root; n != nil && !n.leaf(); n = (*n.children)[0] {
					internalDepth++
				}
				if internalDepth <= bytesLeafCursorMaxDepth {
					t.Fatalf("deg2_deep internalDepth=%d, want > %d to exercise stack-cap fallback",
						internalDepth, bytesLeafCursorMaxDepth)
				}
			}

			var cur BytesLeafCursor[string]
			cur.Init(sealed)

			// 1. Full sorted sweep with reused caller byte buffer (before-min, hits,
			//    duplicates, gap misses, internal separator hits, after-max).
			var keyBuf []byte
			check := func(label, s string) {
				keyBuf = append(keyBuf[:0], s...)
				wk, wv, wok := GetEntryBytes(sealed, keyBuf)
				gk, gv, gok := cur.Get(keyBuf)
				if gok != wok || gk != wk || gv != wv {
					t.Fatalf("%s probe %q: got (%q, %q, %v), want (%q, %q, %v)", label, s, gk, gv, gok, wk, wv, wok)
				}
			}

			check("before", "")
			check("before", fmt.Sprintf("%s%06d", tc.prefix, 0))
			for i := 0; i < tc.n; i++ {
				hit := fmt.Sprintf("%s%06d", tc.prefix, i*2+2)
				miss := fmt.Sprintf("%s%06d", tc.prefix, i*2+3)
				check("hit", hit)
				if i%17 == 0 {
					check("dup", hit)
				}
				if i%3 == 0 {
					check("miss", miss)
				}
			}
			check("after", fmt.Sprintf("%s%06d", tc.prefix, tc.n*2+100))
			check("after", "zzzzzzzzzzzz")

			// 2. Sparse sorted sweep (jumping across multiple leaves/subtrees).
			cur.Init(sealed)
			for i := 0; i < tc.n; i += 41 {
				check("sparse", fmt.Sprintf("%s%06d", tc.prefix, i*2+2))
				check("sparse-miss", fmt.Sprintf("%s%06d", tc.prefix, i*2+3))
			}

			// 3. Reverse and random out-of-order sweeps against the same cursor.
			for i := tc.n - 1; i >= 0; i -= 13 {
				check("rev", fmt.Sprintf("%s%06d", tc.prefix, i*2+2))
				check("rev-miss", fmt.Sprintf("%s%06d", tc.prefix, i*2+1))
			}
			rng := rand.New(rand.NewSource(2042))
			for step := 0; step < 500; step++ {
				idx := rng.Intn(tc.n*2 + 6)
				check("rand", fmt.Sprintf("%s%06d", tc.prefix, idx))
			}

			// 4. Zero-allocation check on Init + sorted batch Lookup.
			if tc.name == "deg32_4500" {
				queries := make([][]byte, 128)
				for i := range queries {
					queries[i] = []byte(fmt.Sprintf("%s%06d", tc.prefix, i*31*2+2))
				}
				missQueries := make([][]byte, 128)
				for i := range missQueries {
					missQueries[i] = []byte(fmt.Sprintf("%s%06d", tc.prefix, i*31*2+3))
				}
				allocs := testing.AllocsPerRun(50, func() {
					var c BytesLeafCursor[string]
					c.Init(sealed)
					for _, q := range queries {
						if _, _, ok := c.Get(q); !ok {
							t.Fatalf("expected hit for %q", q)
						}
					}
					c.Reset()
					for _, q := range missQueries {
						if _, _, ok := c.Get(q); ok {
							t.Fatalf("expected miss for %q", q)
						}
					}
				})
				if allocs != 0 {
					t.Fatalf("BytesLeafCursor allocated %.2f times/op, want 0", allocs)
				}
			}
		})
	}
}

func TestBytesLeafCursorClearsStackOnInitAndReset(t *testing.T) {
	multi := NewMap[string, string](32)
	for i := 0; i < 400; i++ {
		multi.Set(fmt.Sprintf("k%04d", i), fmt.Sprintf("v%04d", i))
	}
	multi = multi.SealOwned()

	single := NewMap[string, string](32)
	single.Set("s0", "sv0")
	single = single.SealOwned()

	assertStackZero := func(label string, cur *BytesLeafCursor[string]) {
		t.Helper()
		for i, f := range cur.stack {
			if f != (bytesLeafFrame[string]{}) {
				t.Fatalf("%s: stack[%d] retained stale frame %+v", label, i, f)
			}
		}
		if cur.depth != 0 || cur.leaf != nil || cur.maxKey != "" || cur.hasMax || cur.pos != 0 {
			t.Fatalf("%s: cursor retained stale state depth=%d leaf=%v maxKey=%q hasMax=%v pos=%d",
				label, cur.depth, cur.leaf, cur.maxKey, cur.hasMax, cur.pos)
		}
	}

	var cur BytesLeafCursor[string]
	cur.Init(multi)
	if _, _, ok := cur.Get([]byte("k0200")); !ok {
		t.Fatal("expected hit on multi-level map")
	}
	if cur.depth == 0 || cur.stack[0].node == nil {
		t.Fatalf("expected populated ancestor stack after multi-level lookup, depth=%d", cur.depth)
	}

	// Rebinding to a single-leaf map must clear all prior ancestor frames.
	cur.Init(single)
	assertStackZero("Init(single)", &cur)
	if k, v, ok := cur.Get([]byte("s0")); !ok || k != "s0" || v != "sv0" {
		t.Fatalf("single-leaf lookup failed: (%q, %q, %v)", k, v, ok)
	}

	// Reset after multi-level traversal must clear all ancestor frames.
	cur.Init(multi)
	if _, _, ok := cur.Get([]byte("k0250")); !ok {
		t.Fatal("expected hit on multi-level map")
	}
	if cur.depth == 0 || cur.stack[0].node == nil {
		t.Fatalf("expected populated ancestor stack before Reset, depth=%d", cur.depth)
	}
	cur.Reset()
	assertStackZero("Reset()", &cur)

	// Rebinding to nil must clear all ancestor frames.
	cur.Init(multi)
	if _, _, ok := cur.Get([]byte("k0300")); !ok {
		t.Fatal("expected hit on multi-level map")
	}
	cur.Init(nil)
	assertStackZero("Init(nil)", &cur)
}

func TestBytesLeafCursorMultiFrameAncestorPop(t *testing.T) {
	m := NewMap[string, string](2)
	const n = 200
	for i := 0; i < n; i++ {
		m.Set(fmt.Sprintf("k%04d", i*2), fmt.Sprintf("v%04d", i*2))
	}
	sealed := m.SealOwned()

	// Find a cached leaf whose stack depth is in [3, bytesLeafCursorMaxDepth]
	// and whose two deepest ancestor frames both have hasUpper == true.
	var cur BytesLeafCursor[string]
	cur.Init(sealed)
	foundStart := false
	for i := 0; i < n; i++ {
		k := []byte(fmt.Sprintf("k%04d", i*2))
		if _, _, ok := cur.Get(k); !ok {
			t.Fatalf("expected hit for %q", k)
		}
		if cur.leaf != nil && cur.depth >= 3 && cur.depth <= bytesLeafCursorMaxDepth &&
			cur.stack[cur.depth-1].hasUpper && cur.stack[cur.depth-2].hasUpper &&
			cur.stack[cur.depth-2].upper > cur.maxKey {
			foundStart = true
			break
		}
	}
	if !foundStart {
		t.Fatalf("failed to find leaf with depth in [3,%d] and two deepest frames bounded", bytesLeafCursorMaxDepth)
	}

	startDepth := cur.depth
	target := cur.stack[cur.depth-2].upper
	wantK, wantV, wantOK := GetEntryBytes(sealed, []byte(target))
	if !wantOK {
		t.Fatalf("expected ancestor separator %q to exist in map", target)
	}

	// Jumping directly to an ancestor separator at or above both deepest frames'
	// upper bounds must pop at least 2 frames and return the exact entry.
	gotK, gotV, gotOK := cur.Get([]byte(target))
	if gotOK != wantOK || gotK != wantK || gotV != wantV {
		t.Fatalf("jump to %q: got (%q, %q, %v), want (%q, %q, %v)", target, gotK, gotV, gotOK, wantK, wantV, wantOK)
	}
	if cur.depth > startDepth-2 {
		t.Fatalf("expected cur.depth <= %d after popping two bounded frames, got %d", startDepth-2, cur.depth)
	}

	// Verify subsequent forward lookups (miss immediately after target + remaining keys).
	for _, probe := range []string{target + "!", fmt.Sprintf("k%04d", (n-1)*2), "zzzz"} {
		wk, wv, wok := GetEntryBytes(sealed, []byte(probe))
		gk, gv, gok := cur.Get([]byte(probe))
		if gok != wok || gk != wk || gv != wv {
			t.Fatalf("post-pop probe %q: got (%q, %q, %v), want (%q, %q, %v)", probe, gk, gv, gok, wk, wv, wok)
		}
	}
}
