package tree

import (
	"bytes"
	"encoding/json"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"treedb.dev/internal/pager"
	"treedb.dev/internal/proofs"
)

const (
	treeSwizzleOracleDomain  = "cache_snapshot"
	treeSwizzleOracleOp      = "run_swizzle_trace"
	treeSwizzleOverlayBaseID = uint64(100000)
	treeSwizzleLeafBase      = uint64(50000)
)

type treeSwizzleTraceInput struct {
	Ops []treeSwizzleTraceOp `json:"ops"`
}

type treeSwizzleTraceOp struct {
	Op             string `json:"op"`
	Domain         uint64 `json:"domain,omitempty"`
	PageID         uint64 `json:"page_id,omitempty"`
	Version        uint64 `json:"version,omitempty"`
	ParentEntryID  uint64 `json:"parent_entry_id,omitempty"`
	ChildEntryID   uint64 `json:"child_entry_id,omitempty"`
	ExpectedDomain uint64 `json:"expected_domain,omitempty"`
	ExpectedPageID uint64 `json:"expected_page_id,omitempty"`
}

type treeSwizzleTraceOutput struct {
	Steps []treeSwizzleStepResult `json:"steps"`
}

type treeSwizzleStepResult struct {
	Op             string  `json:"op"`
	EntryID        *uint64 `json:"entry_id,omitempty"`
	EvictedEntryID *uint64 `json:"evicted_entry_id,omitempty"`
	Epoch          *uint64 `json:"epoch,omitempty"`
	Installed      *bool   `json:"installed,omitempty"`
	Hit            *bool   `json:"hit,omitempty"`
	ChildEntryID   *uint64 `json:"child_entry_id,omitempty"`
	Version        *uint64 `json:"version,omitempty"`
}

func openTreeSwizzlePagers(t testing.TB) (primary, overlay *pager.Pager, tr *Tree) {
	t.Helper()
	dir := t.TempDir()
	var err error
	primary, err = pager.Open(filepath.Join(dir, "primary.db"), 64*1024)
	if err != nil {
		t.Fatalf("pager.Open primary: %v", err)
	}
	t.Cleanup(func() { _ = primary.Close() })

	overlay, err = pager.NewOverlay(64*1024, treeSwizzleOverlayBaseID, primary)
	if err != nil {
		t.Fatalf("pager.NewOverlay: %v", err)
	}
	t.Cleanup(func() { _ = overlay.Close() })

	tr = &Tree{pager: overlay}
	return primary, overlay, tr
}

func newSingleChildRouteEntry(pageID, childPageID uint64) *pager.InternalRouteEntry {
	return &pager.InternalRouteEntry{
		PageID:      pageID,
		Children:    []uint64{childPageID},
		ChildRoutes: make([]atomic.Pointer[pager.InternalRouteEntry], 1),
	}
}

// descendCachedInternalRoutesMutatedDropEpochCheck reproduces a bug where
// Tree.descendCachedInternalRoutes drops the `child.Epoch == owner.RouteEpoch()`
// check on swizzled hops (internal/tree/internal_route_cache.go:453).
func descendCachedInternalRoutesMutatedDropEpochCheck(t *Tree, pageID uint64, key []byte) (nextPageID uint64, nextDepth int, advanced bool) {
	route, owner := t.pager.GetInternalRouteWithOwner(pageID)
	if route == nil {
		return pageID, 0, false
	}
	depth := 0
	for depth < maxTraversalDepth {
		idx := searchInternalRouteIndex(route, key)
		childPageID := route.Children[idx]
		depth++

		var child *pager.InternalRouteEntry
		if idx < len(route.ChildRoutes) {
			child = route.ChildRoutes[idx].Load()
		}
		if child != nil {
			expectedLocalID, sameOwner := t.pager.ResolveLocalRouteID(childPageID, owner)
			// MUTATION: intentionally omit `child.Epoch == owner.RouteEpoch()`!
			if sameOwner && !child.IsInvalidated() && child.PageID == expectedLocalID {
				route = child
				continue
			}
			route.ClearSwizzledChild(idx, child)
		}

		nextRoute, nextOwner := t.pager.GetInternalRouteWithOwner(childPageID)
		if nextRoute == nil {
			return childPageID, depth, true
		}
		route = nextRoute
		owner = nextOwner
	}
	return pageID, depth, true
}

func callLeanSwizzleTrace(t testing.TB, client *proofs.OracleClient, ops []treeSwizzleTraceOp) treeSwizzleTraceOutput {
	t.Helper()
	raw, err := client.Call(treeSwizzleOracleDomain, treeSwizzleOracleOp, treeSwizzleTraceInput{Ops: ops})
	if err != nil {
		t.Fatalf("lean oracle run_swizzle_trace error: %v", err)
	}
	var out treeSwizzleTraceOutput
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("decode lean run_swizzle_trace output: %v (raw=%s)", err, string(raw))
	}
	if len(out.Steps) != len(ops) {
		t.Fatalf("lean run_swizzle_trace returned %d steps for %d ops (raw=%s)", len(out.Steps), len(ops), string(raw))
	}
	return out
}

func assertFollowMatchesLeanStep(t testing.TB, label string, gotHit bool, gotVersion uint64, step treeSwizzleStepResult) {
	t.Helper()
	if step.Op != "follow" || step.Hit == nil {
		t.Fatalf("%s: expected Lean follow step, got %+v", label, step)
	}
	if gotHit != *step.Hit {
		t.Fatalf("%s: production Tree.descendCachedInternalRoutes hit=%v, Lean oracle hit=%v (step=%+v)", label, gotHit, *step.Hit, step)
	}
	if gotHit {
		if step.Version == nil || *step.Version != gotVersion {
			t.Fatalf("%s: production Tree.descendCachedInternalRoutes version=%d, Lean oracle step=%+v", label, gotVersion, step)
		}
	}
}

// TestSwizzleLeanTreeDiff differentially verifies the production
// Tree.descendCachedInternalRoutes traversal and stale-link unlinking
// (ClearSwizzledChild) against Lean's cache_snapshot/run_swizzle_trace oracle
// and committed golden vectors.
func TestSwizzleLeanTreeDiff(t *testing.T) {
	client := proofs.OpenOracle(t)
	probeKey := []byte("probe-key")

	// Load committed golden vectors in read-only mode so zero-Lean fallback
	// verifies production Tree.descendCachedInternalRoutes against Lean-generated
	// expectations as well.
	vectors := proofs.LoadVectorFile(t, client, treeSwizzleOracleDomain)
	vecByName := make(map[string]treeSwizzleTraceOutput, len(vectors))
	for _, v := range vectors {
		if v.Op != treeSwizzleOracleOp {
			continue
		}
		var exp treeSwizzleTraceOutput
		if err := json.Unmarshal(v.Expected, &exp); err != nil {
			t.Fatalf("decode golden vector %q expected: %v", v.Name, err)
		}
		vecByName[v.Name] = exp
	}

	// 1. Valid lazy swizzle installation, warm swizzled descent, and explicit invalidation.
	t.Run("valid_swizzle_and_invalidate", func(t *testing.T) {
		primary, overlay, tr := openTreeSwizzlePagers(t)
		wantTrace := vecByName["swizzle_basic_hit_and_invalidate"]
		if len(wantTrace.Steps) != 6 {
			t.Fatalf("missing swizzle_basic_hit_and_invalidate golden vector")
		}

		parent := newSingleChildRouteEntry(20, 21)
		child := newSingleChildRouteEntry(21, treeSwizzleLeafBase+2)
		overlay.PutInternalRoute(20, parent)
		overlay.PutInternalRoute(21, child)

		// First descent lazily installs swizzled pointer parent -> child.
		nextID, nextDepth, adv, oob := tr.descendCachedInternalRoutes(20, probeKey, 0, false)
		if !adv || oob || nextDepth != 2 || nextID != treeSwizzleLeafBase+2 {
			t.Fatalf("initial descend = (%d, %d, %v, %v), want (%d, 2, true, false)",
				nextID, nextDepth, adv, oob, treeSwizzleLeafBase+2)
		}
		if got := parent.SwizzledChild(0); got != child {
			t.Fatalf("expected production descendCachedInternalRoutes to swizzle child %p, got %p", child, got)
		}

		// Second descent follows the warm swizzled link directly.
		nextID, nextDepth, adv, oob = tr.descendCachedInternalRoutes(20, probeKey, 0, false)
		hit := adv && !oob && nextDepth == 2 && nextID >= treeSwizzleLeafBase
		assertFollowMatchesLeanStep(t, "warm_swizzle_follow", hit, nextID-treeSwizzleLeafBase, wantTrace.Steps[3])

		// Invalidate child; also place the invalidated pointer into parent.ChildRoutes[0]
		// to directly exercise production ClearSwizzledChild on an invalidated pointer.
		primary.InvalidateInternalRoute(21)
		if !child.IsInvalidated() {
			t.Fatalf("expected child invalidated")
		}
		parent.ChildRoutes[0].Store(child)

		nextID, nextDepth, adv, oob = tr.descendCachedInternalRoutes(20, probeKey, 0, false)
		if !adv || oob || nextDepth != 1 || nextID != 21 {
			t.Fatalf("post-invalidate descend = (%d, %d, %v, %v), want (21, 1, true, false)",
				nextID, nextDepth, adv, oob)
		}
		if sw := parent.SwizzledChild(0); sw != nil {
			t.Fatalf("expected production ClearSwizzledChild to clear invalidated pointer, still got %p", sw)
		}
		assertFollowMatchesLeanStep(t, "post_invalidate_follow", false, 0, wantTrace.Steps[5])
	})

	// 2. ClearInternalRouteCache epoch bump: verifies production epoch check
	// rejects non-invalidated stale-epoch swizzled pointers AND clears them via
	// ClearSwizzledChild, while keeping overlay domain swizzles intact.
	t.Run("clear_cache_epoch_invalidation_and_overlay_isolation", func(t *testing.T) {
		primary, overlay, tr := openTreeSwizzlePagers(t)
		wantTrace := vecByName["swizzle_epoch_bump_clear_cache"]
		if len(wantTrace.Steps) != 9 {
			t.Fatalf("missing swizzle_epoch_bump_clear_cache golden vector")
		}

		// Domain 0 (primary): parent 20 -> child 21 (v2).
		p0 := newSingleChildRouteEntry(20, 21)
		c0 := newSingleChildRouteEntry(21, treeSwizzleLeafBase+2)
		overlay.PutInternalRoute(20, p0)
		overlay.PutInternalRoute(21, c0)
		if nextID, nextDepth, adv, oob := tr.descendCachedInternalRoutes(20, probeKey, 0, false); !adv || oob || nextDepth != 2 || nextID != treeSwizzleLeafBase+2 {
			t.Fatalf("primary warm descend = (%d, %d, %v, %v)", nextID, nextDepth, adv, oob)
		}
		if p0.SwizzledChild(0) != c0 {
			t.Fatalf("expected primary swizzle installed")
		}

		// Domain 1 (overlay): parent 100020 -> child 100021 (v4).
		p1 := newSingleChildRouteEntry(100020, 100021)
		c1 := newSingleChildRouteEntry(100021, treeSwizzleLeafBase+4)
		overlay.PutInternalRoute(100020, p1)
		overlay.PutInternalRoute(100021, c1)
		if nextID, nextDepth, adv, oob := tr.descendCachedInternalRoutes(100020, probeKey, 0, false); !adv || oob || nextDepth != 2 || nextID != treeSwizzleLeafBase+4 {
			t.Fatalf("overlay warm descend = (%d, %d, %v, %v)", nextID, nextDepth, adv, oob)
		}
		if p1.SwizzledChild(0) != c1 {
			t.Fatalf("expected overlay swizzle installed")
		}

		// Clear primary cache: bumps primary.RouteEpoch() without marking c0 invalidated!
		primary.ClearInternalRouteCache()
		if c0.IsInvalidated() {
			t.Fatalf("ClearInternalRouteCache must rely on epoch bump; c0 unexpectedly marked invalidated")
		}
		if c0.Epoch == primary.RouteEpoch() {
			t.Fatalf("expected primary.RouteEpoch() to advance past c0.Epoch=%d", c0.Epoch)
		}

		// Re-publish parent at the new epoch and retain the stale-epoch (non-invalidated!)
		// c0 pointer in ChildRoutes[0] so ONLY the production epoch guard at
		// internal_route_cache.go:453 prevents following c0.
		p0New := newSingleChildRouteEntry(20, 21)
		overlay.PutInternalRoute(20, p0New)
		p0New.ChildRoutes[0].Store(c0)

		nextID, nextDepth, adv, oob := tr.descendCachedInternalRoutes(20, probeKey, 0, false)
		if !adv || oob || nextDepth != 1 || nextID != 21 {
			t.Fatalf("post-clear primary descend = (%d, %d, %v, %v), want (21, 1, true, false)",
				nextID, nextDepth, adv, oob)
		}
		if sw := p0New.SwizzledChild(0); sw != nil {
			t.Fatalf("expected production ClearSwizzledChild to unlink stale-epoch pointer, still got %p", sw)
		}
		assertFollowMatchesLeanStep(t, "post_clear_primary_follow", false, 0, wantTrace.Steps[7])

		// Overlay domain must remain unaffected and return v4 via its swizzled child.
		nextID, nextDepth, adv, oob = tr.descendCachedInternalRoutes(100020, probeKey, 0, false)
		hitOverlay := adv && !oob && nextDepth == 2 && nextID >= treeSwizzleLeafBase
		assertFollowMatchesLeanStep(t, "post_clear_overlay_follow", hitOverlay, nextID-treeSwizzleLeafBase, wantTrace.Steps[8])
		if p1.SwizzledChild(0) != c1 {
			t.Fatalf("expected overlay swizzle to remain intact after primary clear")
		}
	})

	// 3. 3-way hash-collision eviction + reused page ID with new version.
	t.Run("hash_eviction_and_reused_page_id", func(t *testing.T) {
		_, overlay, tr := openTreeSwizzlePagers(t)
		wantTrace := vecByName["swizzle_3way_hash_collision_eviction"]
		if len(wantTrace.Steps) != 7 {
			t.Fatalf("missing swizzle_3way_hash_collision_eviction golden vector")
		}

		coll := cbSwizzleFindCollidingPageIDs(10, 2, 2)
		p0ID, p1ID, p2ID := uint64(10), coll[0], coll[1]
		parentID := uint64(20)
		for cbSwizzleRouteSlot(parentID) == cbSwizzleRouteSlot(p0ID) {
			parentID++
		}

		parent := newSingleChildRouteEntry(parentID, p1ID)
		e0 := newSingleChildRouteEntry(p0ID, treeSwizzleLeafBase+10)
		e1 := newSingleChildRouteEntry(p1ID, treeSwizzleLeafBase+20)
		overlay.PutInternalRoute(parentID, parent)
		overlay.PutInternalRoute(p0ID, e0)
		overlay.PutInternalRoute(p1ID, e1)

		// Warm swizzle parent -> e1 (v20).
		nextID, nextDepth, adv, oob := tr.descendCachedInternalRoutes(parentID, probeKey, 0, false)
		hit := adv && !oob && nextDepth == 2 && nextID >= treeSwizzleLeafBase
		assertFollowMatchesLeanStep(t, "pre_eviction_follow", hit, nextID-treeSwizzleLeafBase, wantTrace.Steps[4])
		if parent.SwizzledChild(0) != e1 {
			t.Fatalf("expected parent swizzled to e1")
		}

		// 3rd colliding page evicts e1 from the 2-way set.
		e2 := newSingleChildRouteEntry(p2ID, treeSwizzleLeafBase+30)
		overlay.PutInternalRoute(p2ID, e2)
		if !e1.IsInvalidated() {
			t.Fatalf("expected colliding put to invalidate evicted victim e1")
		}

		// Re-seat invalidated e1 to also assert ClearSwizzledChild cleans it up on descend.
		parent.ChildRoutes[0].Store(e1)
		nextID, nextDepth, adv, oob = tr.descendCachedInternalRoutes(parentID, probeKey, 0, false)
		if !adv || oob || nextDepth != 1 || nextID != p1ID {
			t.Fatalf("post-eviction descend = (%d, %d, %v, %v), want (%d, 1, true, false)",
				nextID, nextDepth, adv, oob, p1ID)
		}
		if sw := parent.SwizzledChild(0); sw != nil {
			t.Fatalf("expected production ClearSwizzledChild to clear evicted child, got %p", sw)
		}
		assertFollowMatchesLeanStep(t, "post_eviction_follow", false, 0, wantTrace.Steps[6])

		// Reuse p1ID with new version v21: descent must observe v21 and re-swizzle to e1New.
		e1New := newSingleChildRouteEntry(p1ID, treeSwizzleLeafBase+21)
		overlay.PutInternalRoute(p1ID, e1New)
		nextID, nextDepth, adv, oob = tr.descendCachedInternalRoutes(parentID, probeKey, 0, false)
		if !adv || oob || nextDepth != 2 || nextID != treeSwizzleLeafBase+21 {
			t.Fatalf("reused-page descend = (%d, %d, %v, %v), want (%d, 2, true, false)",
				nextID, nextDepth, adv, oob, treeSwizzleLeafBase+21)
		}
		if parent.SwizzledChild(0) != e1New {
			t.Fatalf("expected production descendCachedInternalRoutes to re-swizzle to e1New %p, got %p", e1New, parent.SwizzledChild(0))
		}
	})

	// 4. Cross-domain (overlay parent -> primary child) must NOT install cross-pager swizzle,
	// and mismatched child.PageID must be rejected and cleared via ClearSwizzledChild.
	t.Run("cross_domain_and_page_id_mismatch", func(t *testing.T) {
		_, overlay, tr := openTreeSwizzlePagers(t)

		ovParent := newSingleChildRouteEntry(100020, 21)
		prChild := newSingleChildRouteEntry(21, treeSwizzleLeafBase+9)
		overlay.PutInternalRoute(100020, ovParent)
		overlay.PutInternalRoute(21, prChild)

		nextID, nextDepth, adv, oob := tr.descendCachedInternalRoutes(100020, probeKey, 0, false)
		if !adv || oob || nextDepth != 2 || nextID != treeSwizzleLeafBase+9 {
			t.Fatalf("cross-domain descend = (%d, %d, %v, %v), want (%d, 2, true, false)",
				nextID, nextDepth, adv, oob, treeSwizzleLeafBase+9)
		}
		if sw := ovParent.SwizzledChild(0); sw != nil {
			t.Fatalf("cross-domain descend must not swizzle across different Pager owners, got %p", sw)
		}

		// PageID mismatch: store a valid same-epoch entry for page 22 in parent's slot expecting page 21.
		p0 := newSingleChildRouteEntry(20, 21)
		wrongChild := newSingleChildRouteEntry(22, treeSwizzleLeafBase+99)
		overlay.PutInternalRoute(20, p0)
		overlay.PutInternalRoute(22, wrongChild)
		p0.ChildRoutes[0].Store(wrongChild)

		nextID, nextDepth, adv, oob = tr.descendCachedInternalRoutes(20, probeKey, 0, false)
		if !adv || oob || nextDepth != 2 || nextID != treeSwizzleLeafBase+9 {
			t.Fatalf("pageID-mismatch descend = (%d, %d, %v, %v), want (%d, 2, true, false)",
				nextID, nextDepth, adv, oob, treeSwizzleLeafBase+9)
		}
		if sw := p0.SwizzledChild(0); sw == wrongChild {
			t.Fatalf("expected production ClearSwizzledChild to replace mismatched wrongChild")
		}
		if sw := p0.SwizzledChild(0); sw != prChild {
			t.Fatalf("expected production descendCachedInternalRoutes to re-swizzle to prChild %p, got %p", prChild, sw)
		}
	})

	// 5. Randomized multi-op traces comparing production Tree.descendCachedInternalRoutes
	// directly against live Lean run_swizzle_trace.
	if client == nil {
		return
	}
	t.Run("randomized_tree_descend_vs_lean", func(t *testing.T) {
		primary, overlay, tr := openTreeSwizzlePagers(t)
		rng := rand.New(rand.NewSource(0x74726565244))

		coll := cbSwizzleFindCollidingPageIDs(10, 2, 2)
		p0ID, p1ID, p2ID := uint64(10), coll[0], coll[1]
		parentID := uint64(20)
		for cbSwizzleRouteSlot(parentID) == cbSwizzleRouteSlot(p0ID) {
			parentID++
		}

		numIters := 150
		if v := strings.TrimSpace(os.Getenv("TREEDB_LEAN_DEEP")); v == "1" || strings.EqualFold(v, "true") {
			numIters = 1000
		}
		for iter := 0; iter < numIters; iter++ {
			primary.ClearInternalRouteCache()
			overlay.ClearInternalRouteCache()

			// Construct a trace where parentID points to childID = p1ID, then apply
			// a randomized sequence of colliding eviction / explicit invalidate /
			// cache clear / page-reuse overwrite, and check the final follow via
			// ACTUAL Tree.descendCachedInternalRoutes against Lean!
			v1 := uint64(1 + iter*3)
			v2 := v1 + 1
			v3 := v1 + 2

			parent := newSingleChildRouteEntry(parentID, p1ID)
			c0 := newSingleChildRouteEntry(p0ID, treeSwizzleLeafBase+v1)
			c1 := newSingleChildRouteEntry(p1ID, treeSwizzleLeafBase+v2)
			overlay.PutInternalRoute(parentID, parent)
			overlay.PutInternalRoute(p0ID, c0)
			overlay.PutInternalRoute(p1ID, c1)

			// Warm swizzle via production Tree.descendCachedInternalRoutes.
			nextID, nextDepth, adv, oob := tr.descendCachedInternalRoutes(parentID, probeKey, 0, false)
			if !adv || oob || nextDepth != 2 || nextID != treeSwizzleLeafBase+v2 {
				t.Fatalf("iter %d warm descend = (%d, %d, %v, %v)", iter, nextID, nextDepth, adv, oob)
			}
			if parent.SwizzledChild(0) != c1 {
				t.Fatalf("iter %d expected swizzle installed", iter)
			}

			ops := []treeSwizzleTraceOp{
				{Op: "put", Domain: 0, PageID: parentID, Version: 1},
				{Op: "put", Domain: 0, PageID: p0ID, Version: v1},
				{Op: "put", Domain: 0, PageID: p1ID, Version: v2},
				{Op: "install", ParentEntryID: 0, ChildEntryID: 2},
			}

			action := rng.Intn(5)
			var expectReusedNew bool
			switch action {
			case 0: // no invalidation -> warm swizzle hit
			case 1: // explicit invalidate of child
				primary.InvalidateInternalRoute(p1ID)
				parent.ChildRoutes[0].Store(c1) // force production ClearSwizzledChild check
				ops = append(ops, treeSwizzleTraceOp{Op: "invalidate", Domain: 0, PageID: p1ID})
			case 2: // 3-way hash-collision eviction
				c2 := newSingleChildRouteEntry(p2ID, treeSwizzleLeafBase+v3)
				overlay.PutInternalRoute(p2ID, c2)
				parent.ChildRoutes[0].Store(c1)
				ops = append(ops, treeSwizzleTraceOp{Op: "put", Domain: 0, PageID: p2ID, Version: v3})
			case 3: // ClearInternalRouteCache epoch bump
				primary.ClearInternalRouteCache()
				parent = newSingleChildRouteEntry(parentID, p1ID)
				overlay.PutInternalRoute(parentID, parent)
				parent.ChildRoutes[0].Store(c1) // stale-epoch non-invalidated pointer
				ops = append(ops, treeSwizzleTraceOp{Op: "clear", Domain: 0})
			case 4: // overwrite same page ID with new version
				c1New := newSingleChildRouteEntry(p1ID, treeSwizzleLeafBase+v3)
				overlay.PutInternalRoute(p1ID, c1New)
				parent.ChildRoutes[0].Store(c1)
				ops = append(ops, treeSwizzleTraceOp{Op: "put", Domain: 0, PageID: p1ID, Version: v3})
				expectReusedNew = true
			}

			ops = append(ops, treeSwizzleTraceOp{
				Op:             "follow",
				ParentEntryID:  0,
				ExpectedDomain: 0,
				ExpectedPageID: p1ID,
			})
			leanOut := callLeanSwizzleTrace(t, client, ops)
			lastStep := leanOut.Steps[len(leanOut.Steps)-1]

			nextID, nextDepth, adv, oob = tr.descendCachedInternalRoutes(parentID, probeKey, 0, false)
			if !adv || oob {
				t.Fatalf("iter %d action=%d unexpected descend (%d, %d, %v, %v)", iter, action, nextID, nextDepth, adv, oob)
			}
			if expectReusedNew {
				// Lean's `follow` tests only whether the OLD swizzled link hit (must be false),
				// while Tree.descendCachedInternalRoutes clears the stale swizzle AND falls back
				// to the table to load the new v3 entry (never stale v2).
				if lastStep.Hit == nil || *lastStep.Hit {
					t.Fatalf("iter %d expected Lean follow on overwritten entry to miss, got %+v", iter, lastStep)
				}
				if nextDepth != 2 || nextID != treeSwizzleLeafBase+v3 {
					t.Fatalf("iter %d overwritten-page descend = (%d, %d), want (%d, 2)",
						iter, nextID, nextDepth, treeSwizzleLeafBase+v3)
				}
				if parent.SwizzledChild(0) == c1 {
					t.Fatalf("iter %d stale c1 remained swizzled after overwrite", iter)
				}
				continue
			}

			gotHit := nextDepth == 2 && nextID >= treeSwizzleLeafBase
			var gotVer uint64
			if gotHit {
				gotVer = nextID - treeSwizzleLeafBase
			}
			assertFollowMatchesLeanStep(t, "randomized_tree_descend", gotHit, gotVer, lastStep)
			if !gotHit && parent.SwizzledChild(0) != nil {
				t.Fatalf("iter %d action=%d: production did not clear stale swizzled child", iter, action)
			}
		}
	})
}

// TestSwizzleLeanTreeEpochMutationNegativeControl verifies that dropping the
// `child.Epoch == owner.RouteEpoch()` check in Tree.descendCachedInternalRoutes
// is caught by the differential check against Lean's run_swizzle_trace oracle
// (and committed golden vectors in zero-Lean fallback mode).
func TestSwizzleLeanTreeEpochMutationNegativeControl(t *testing.T) {
	client := proofs.OpenOracle(t)
	primary, overlay, tr := openTreeSwizzlePagers(t)
	probeKey := []byte("epoch-mutant-key")

	ops := []treeSwizzleTraceOp{
		{Op: "put", Domain: 0, PageID: 20, Version: 1},
		{Op: "put", Domain: 0, PageID: 21, Version: 2},
		{Op: "install", ParentEntryID: 0, ChildEntryID: 1},
		{Op: "clear", Domain: 0},
		{Op: "follow", ParentEntryID: 0, ExpectedDomain: 0, ExpectedPageID: 21},
	}

	var refFollow treeSwizzleStepResult
	if client != nil {
		leanOut := callLeanSwizzleTrace(t, client, ops)
		refFollow = leanOut.Steps[len(leanOut.Steps)-1]
	} else {
		// In zero-Lean fallback mode, load the reference expectation from the
		// committed Lean golden vector `swizzle_epoch_bump_clear_cache`.
		vectors := proofs.LoadVectorFile(t, nil, treeSwizzleOracleDomain)
		found := false
		for _, v := range vectors {
			if v.Name == "swizzle_epoch_bump_clear_cache" {
				var exp treeSwizzleTraceOutput
				if err := json.Unmarshal(v.Expected, &exp); err != nil {
					t.Fatalf("decode golden vector: %v", err)
				}
				if len(exp.Steps) <= 7 {
					t.Fatalf("golden vector %q has %d steps, expected at least 8", "swizzle_epoch_bump_clear_cache", len(exp.Steps))
				}
				refFollow = exp.Steps[7]
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("missing swizzle_epoch_bump_clear_cache golden vector")
		}
	}
	if refFollow.Hit == nil || *refFollow.Hit {
		t.Fatalf("expected reference follow after epoch bump to miss, got %+v", refFollow)
	}

	setupStaleEpoch := func() (*pager.InternalRouteEntry, *pager.InternalRouteEntry) {
		primary.ClearInternalRouteCache()
		overlay.ClearInternalRouteCache()

		p0 := newSingleChildRouteEntry(20, 21)
		c0 := newSingleChildRouteEntry(21, treeSwizzleLeafBase+2)
		overlay.PutInternalRoute(20, p0)
		overlay.PutInternalRoute(21, c0)
		if _, _, adv, oob := tr.descendCachedInternalRoutes(20, probeKey, 0, false); !adv || oob {
			t.Fatalf("failed warm swizzle setup")
		}

		// Bump routeEpoch without calling Invalidate() on c0.
		primary.ClearInternalRouteCache()
		if c0.IsInvalidated() {
			t.Fatalf("c0 unexpectedly marked invalidated on ClearInternalRouteCache")
		}

		p0New := newSingleChildRouteEntry(20, 21)
		overlay.PutInternalRoute(20, p0New)
		p0New.ChildRoutes[0].Store(c0)
		return p0New, c0
	}

	// 1. Clean production Tree.descendCachedInternalRoutes MUST reject c0 (hit=false)
	// and unlink it via ClearSwizzledChild.
	cleanParent, _ := setupStaleEpoch()
	cleanNext, cleanDepth, cleanAdv, cleanOOB := tr.descendCachedInternalRoutes(20, probeKey, 0, false)
	if !cleanAdv || cleanOOB || cleanDepth != 1 || cleanNext != 21 {
		t.Fatalf("clean production descend = (%d, %d, %v, %v), want (21, 1, true, false)",
			cleanNext, cleanDepth, cleanAdv, cleanOOB)
	}
	if cleanParent.SwizzledChild(0) != nil {
		t.Fatalf("clean production descend failed to clear stale-epoch swizzle via ClearSwizzledChild")
	}
	assertFollowMatchesLeanStep(t, "clean_epoch_bump", false, 0, refFollow)

	// 2. Mutated descent omitting `child.Epoch == owner.RouteEpoch()` MUST wrongly
	// follow stale-epoch c0 (hit=true, leafVersionBase+2) and diverge from Lean!
	mutParent, staleChild := setupStaleEpoch()
	mutNext, mutDepth, mutAdv := descendCachedInternalRoutesMutatedDropEpochCheck(tr, 20, probeKey)
	mutHit := mutAdv && mutDepth == 2 && mutNext == treeSwizzleLeafBase+2
	if !mutHit {
		t.Fatalf("negative control broken: mutated descent did not wrongly follow stale-epoch child (got next=%d depth=%d adv=%v)",
			mutNext, mutDepth, mutAdv)
	}
	if mutParent.SwizzledChild(0) != staleChild {
		t.Fatalf("negative control expected mutated descent to leave stale child swizzled")
	}
	gotMutJSON, _ := json.Marshal(treeSwizzleStepResult{Op: "follow", Hit: &mutHit})
	refJSON, _ := json.Marshal(refFollow)
	if bytes.Equal(gotMutJSON, refJSON) {
		t.Fatalf("negative control failed: dropping epoch check was NOT caught by differential comparator")
	}
}
