package pager

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"treedb.dev/internal/proofs"
)

const (
	swizzleOracleDomain  = "cache_snapshot"
	swizzleOracleOp      = "run_swizzle_trace"
	swizzleOverlayBaseID = uint64(100000)
)

type swizzleTraceInput struct {
	Ops []swizzleTraceOp `json:"ops"`
}

type swizzleTraceOp struct {
	Op             string `json:"op"`
	Domain         uint64 `json:"domain,omitempty"`
	PageID         uint64 `json:"page_id,omitempty"`
	Version        uint64 `json:"version,omitempty"`
	ParentEntryID  uint64 `json:"parent_entry_id,omitempty"`
	ChildEntryID   uint64 `json:"child_entry_id,omitempty"`
	ExpectedDomain uint64 `json:"expected_domain,omitempty"`
	ExpectedPageID uint64 `json:"expected_page_id,omitempty"`
}

type swizzleTraceOutput struct {
	Steps []swizzleStepResult `json:"steps"`
}

type swizzleStepResult struct {
	Op             string  `json:"op"`
	EntryID        *uint64 `json:"entry_id,omitempty"`
	EvictedEntryID *uint64 `json:"evicted_entry_id,omitempty"`
	Epoch          *uint64 `json:"epoch,omitempty"`
	Installed      *bool   `json:"installed,omitempty"`
	Hit            *bool   `json:"hit,omitempty"`
	ChildEntryID   *uint64 `json:"child_entry_id,omitempty"`
	Version        *uint64 `json:"version,omitempty"`
}

type trackedRouteEntry struct {
	id      uint64
	domain  uint64
	pageID  uint64
	version uint64
	entry   *InternalRouteEntry
}

func u64Ptr(v uint64) *uint64 { return &v }
func boolPtr(v bool) *bool    { return &v }

// findCollidingRouteIDs finds count distinct page IDs >= minID that hash to
// the same internalRouteSlot as seedID.
func findCollidingRouteIDs(seedID, minID uint64, count int) []uint64 {
	target := internalRouteSlot(seedID)
	out := make([]uint64, 0, count)
	for cand := minID; len(out) < count; cand++ {
		if cand == seedID {
			continue
		}
		if internalRouteSlot(cand) == target {
			out = append(out, cand)
		}
	}
	return out
}

// runSwizzleTraceGo drives real primary + overlay Pagers through the given
// trace. When omitVictimInvalidate is true, it simulates the #128 hash-eviction
// mutation where an evicted victim is replaced in set.ways without calling
// victim.Invalidate().
func runSwizzleTraceGo(t testing.TB, primary, overlay *Pager, ops []swizzleTraceOp, omitVictimInvalidate bool) swizzleTraceOutput {
	t.Helper()

	primary.ClearInternalRouteCache()
	overlay.ClearInternalRouteCache()
	// Reset routeEpoch to 0 for deterministic comparison with Lean's RouteCacheModel.empty.
	primary.routeEpoch.Store(0)
	overlay.routeEpoch.Store(0)

	domainPager := func(domain uint64) *Pager {
		if domain == 0 {
			return primary
		}
		return overlay
	}

	entries := make([]trackedRouteEntry, 0, len(ops))
	ptrToTracked := make(map[*InternalRouteEntry]*trackedRouteEntry, len(ops))
	steps := make([]swizzleStepResult, 0, len(ops))

	for _, op := range ops {
		switch op.Op {
		case "put":
			owner := domainPager(op.Domain)
			// Snapshot the two ways before insertion to observe which entry (if any)
			// is replaced/evicted, and check that the real Pager marks it invalidated.
			var before [2]*InternalRouteEntry
			var beforeVictim uint32
			if c := owner.internalRoutes.Load(); c != nil {
				set := &c[internalRouteSlot(op.PageID)]
				before[0] = set.ways[0].Load()
				before[1] = set.ways[1].Load()
				beforeVictim = set.victim
			}

			entry := &InternalRouteEntry{
				PageID:      op.PageID,
				Children:    []uint64{op.Version},
				ChildRoutes: make([]atomic.Pointer[InternalRouteEntry], 1),
			}

			if omitVictimInvalidate {
				putInternalRouteMutatedOmitVictimInvalidate(owner, op.PageID, entry)
			} else {
				// Route through overlay so domain 0 exercises the real fallback forwarding path.
				overlay.PutInternalRoute(op.PageID, entry)
			}

			// Determine which entry was evicted/replaced by comparing pre-state ways.
			var evicted *InternalRouteEntry
			switch {
			case before[0] != nil && before[0].PageID == op.PageID:
				evicted = before[0]
			case before[1] != nil && before[1].PageID == op.PageID:
				evicted = before[1]
			case before[0] != nil && before[1] != nil:
				slot := beforeVictim ^ 1
				evicted = before[slot]
			}

			var evictedID *uint64
			if evicted != nil {
				if tr, ok := ptrToTracked[evicted]; ok {
					evictedID = u64Ptr(tr.id)
				}
				if !omitVictimInvalidate && !evicted.IsInvalidated() {
					t.Fatalf("pager evicted/replaced entry for page %d without calling Invalidate()", evicted.PageID)
				}
			}

			published := owner.GetInternalRoute(op.PageID)
			if published != entry {
				t.Fatalf("after put(domain=%d page=%d): owner.GetInternalRoute returned %p, want newly published %p", op.Domain, op.PageID, published, entry)
			}
			if !omitVictimInvalidate {
				viaOverlay, gotOwner := overlay.GetInternalRouteWithOwner(op.PageID)
				if viaOverlay != entry || gotOwner != owner {
					t.Fatalf("after put(domain=%d page=%d): overlay.GetInternalRouteWithOwner returned (%p, %p), want (%p, %p)", op.Domain, op.PageID, viaOverlay, gotOwner, entry, owner)
				}
			}

			id := uint64(len(entries))
			entries = append(entries, trackedRouteEntry{
				id:      id,
				domain:  op.Domain,
				pageID:  op.PageID,
				version: op.Version,
				entry:   published,
			})
			ptrToTracked[published] = &entries[len(entries)-1]

			steps = append(steps, swizzleStepResult{
				Op:             "put",
				EntryID:        u64Ptr(id),
				EvictedEntryID: evictedID,
				Epoch:          u64Ptr(published.Epoch),
			})

		case "invalidate":
			owner := domainPager(op.Domain)
			var evicted *InternalRouteEntry
			if c := owner.internalRoutes.Load(); c != nil {
				set := &c[internalRouteSlot(op.PageID)]
				if e0 := set.ways[0].Load(); e0 != nil && e0.PageID == op.PageID {
					evicted = e0
				} else if e1 := set.ways[1].Load(); e1 != nil && e1.PageID == op.PageID {
					evicted = e1
				}
			}
			owner.InvalidateInternalRoute(op.PageID)
			var evictedID *uint64
			if evicted != nil {
				if tr, ok := ptrToTracked[evicted]; ok {
					evictedID = u64Ptr(tr.id)
				}
				if !evicted.IsInvalidated() {
					t.Fatalf("InvalidateInternalRoute(%d) did not mark entry invalidated", op.PageID)
				}
			}
			steps = append(steps, swizzleStepResult{
				Op:             "invalidate",
				EvictedEntryID: evictedID,
			})

		case "clear":
			owner := domainPager(op.Domain)
			owner.ClearInternalRouteCache()
			steps = append(steps, swizzleStepResult{
				Op:    "clear",
				Epoch: u64Ptr(owner.RouteEpoch()),
			})

		case "install":
			installed := false
			if op.ParentEntryID < uint64(len(entries)) && op.ChildEntryID < uint64(len(entries)) {
				parent := &entries[op.ParentEntryID]
				child := &entries[op.ChildEntryID]
				// Match descendCachedInternalRoutes: swizzle only when parent and child
				// belong to the same owning local Pager instance.
				if parent.domain == child.domain {
					owner := domainPager(parent.domain)
					installed = parent.entry.SwizzleChild(0, child.entry, owner.RouteEpoch())
				}
			}
			steps = append(steps, swizzleStepResult{
				Op:        "install",
				Installed: boolPtr(installed),
			})

		case "follow":
			hit := false
			var childIDPtr *uint64
			var verPtr *uint64
			if op.ParentEntryID < uint64(len(entries)) {
				parent := &entries[op.ParentEntryID]
				parentOwner := domainPager(parent.domain)
				if child := parent.entry.SwizzledChild(0); child != nil {
					expectedLocalID, sameOwner := overlay.ResolveLocalRouteID(op.ExpectedPageID, parentOwner)
					if sameOwner &&
						parent.domain == op.ExpectedDomain &&
						!child.IsInvalidated() &&
						child.Epoch == parentOwner.RouteEpoch() &&
						child.PageID == expectedLocalID {
						hit = true
						if tr, ok := ptrToTracked[child]; ok {
							childIDPtr = u64Ptr(tr.id)
							verPtr = u64Ptr(tr.version)
						}
					} else {
						parent.entry.ClearSwizzledChild(0, child)
					}
				}
			}
			steps = append(steps, swizzleStepResult{
				Op:           "follow",
				Hit:          boolPtr(hit),
				ChildEntryID: childIDPtr,
				Version:      verPtr,
			})

		default:
			t.Fatalf("unknown swizzle trace op %q", op.Op)
		}
	}

	return swizzleTraceOutput{Steps: steps}
}

// putInternalRouteMutatedOmitVictimInvalidate reproduces the #128 mutation
// where a 3-way hash collision evicts a victim way without calling
// victim.Invalidate().
func putInternalRouteMutatedOmitVictimInvalidate(p *Pager, pageID uint64, entry *InternalRouteEntry) {
	c := p.internalRoutes.Load()
	if c == nil {
		p.routeTableMu.Lock()
		c = p.internalRoutes.Load()
		if c == nil {
			c = &internalRouteCache{}
			p.internalRoutes.Store(c)
		}
		p.routeTableMu.Unlock()
	}
	set := &c[internalRouteSlot(pageID)]
	set.mu.Lock()
	entry.Epoch = p.routeEpoch.Load()
	e0 := set.ways[0].Load()
	e1 := set.ways[1].Load()
	switch {
	case e0 != nil && e0.PageID == pageID:
		e0.Invalidate()
		set.ways[0].Store(entry)
	case e1 != nil && e1.PageID == pageID:
		e1.Invalidate()
		set.ways[1].Store(entry)
	case e0 == nil:
		set.ways[0].Store(entry)
	case e1 == nil:
		set.ways[1].Store(entry)
	default:
		set.victim ^= 1
		slot := set.victim
		// MUTATION: intentionally omit victim.Invalidate()!
		set.ways[slot].Store(entry)
	}
	set.mu.Unlock()
}

func openSwizzleTestPagers(t testing.TB) (primary, overlay *Pager) {
	t.Helper()
	dir := t.TempDir()
	primary, err := Open(filepath.Join(dir, "primary.db"), 64*1024)
	if err != nil {
		t.Fatalf("Open primary: %v", err)
	}
	t.Cleanup(func() { _ = primary.Close() })

	overlay, err = NewOverlay(64*1024, swizzleOverlayBaseID, primary)
	if err != nil {
		t.Fatalf("NewOverlay: %v", err)
	}
	t.Cleanup(func() { _ = overlay.Close() })
	return primary, overlay
}

func generateRandomSwizzleTrace(rng *rand.Rand, d0Pool, d1Pool []uint64, numOps int) swizzleTraceInput {
	ops := make([]swizzleTraceOp, 0, numOps)
	var nextEntryID uint64
	var nextVersion uint64 = 1
	entryDomains := make([]uint64, 0, numOps)
	entryPages := make([]uint64, 0, numOps)

	pickPage := func(domain uint64) uint64 {
		if domain == 0 {
			return d0Pool[rng.Intn(len(d0Pool))]
		}
		return d1Pool[rng.Intn(len(d1Pool))]
	}

	for i := 0; i < numOps; i++ {
		r := rng.Intn(100)
		switch {
		case nextEntryID == 0 || r < 40:
			// put
			dom := uint64(rng.Intn(2))
			pid := pickPage(dom)
			ver := nextVersion
			nextVersion++
			ops = append(ops, swizzleTraceOp{
				Op:      "put",
				Domain:  dom,
				PageID:  pid,
				Version: ver,
			})
			entryDomains = append(entryDomains, dom)
			entryPages = append(entryPages, pid)
			nextEntryID++

		case r < 55:
			// invalidate
			dom := uint64(rng.Intn(2))
			pid := pickPage(dom)
			ops = append(ops, swizzleTraceOp{
				Op:     "invalidate",
				Domain: dom,
				PageID: pid,
			})

		case r < 63:
			// clear
			dom := uint64(rng.Intn(2))
			ops = append(ops, swizzleTraceOp{
				Op:     "clear",
				Domain: dom,
			})

		case r < 82:
			// install (includes cross-domain and multi-parent attempts)
			pID := uint64(rng.Intn(int(nextEntryID)))
			cID := uint64(rng.Intn(int(nextEntryID)))
			ops = append(ops, swizzleTraceOp{
				Op:            "install",
				ParentEntryID: pID,
				ChildEntryID:  cID,
			})

		default:
			// follow (mostly expected child page, sometimes wrong domain or wrong page)
			pID := uint64(rng.Intn(int(nextEntryID)))
			cID := uint64(rng.Intn(int(nextEntryID)))
			expDom := entryDomains[cID]
			expPage := entryPages[cID]
			if rng.Intn(5) == 0 {
				expDom = 1 - expDom
			}
			ops = append(ops, swizzleTraceOp{
				Op:             "follow",
				ParentEntryID:  pID,
				ExpectedDomain: expDom,
				ExpectedPageID: expPage,
			})
		}
	}
	return swizzleTraceInput{Ops: ops}
}

func compareSwizzleOutputs(a, b swizzleTraceOutput) (bool, []byte, []byte) {
	ab, _ := json.Marshal(a)
	bb, _ := json.Marshal(b)
	return bytes.Equal(ab, bb), ab, bb
}

func TestSwizzleLeanDiff(t *testing.T) {
	client := proofs.OpenOracle(t)
	primary, overlay := openSwizzleTestPagers(t)

	// 1. Verify committed golden vectors (read-only; also runs in zero-Lean fallback mode).
	vectors := proofs.LoadVectorFile(t, client, swizzleOracleDomain)
	swizzleVecCount := 0
	for _, v := range vectors {
		if v.Op != swizzleOracleOp {
			continue
		}
		swizzleVecCount++
		var in swizzleTraceInput
		if err := json.Unmarshal(v.Input, &in); err != nil {
			t.Fatalf("decode golden vector %q input: %v", v.Name, err)
		}
		var want swizzleTraceOutput
		if err := json.Unmarshal(v.Expected, &want); err != nil {
			t.Fatalf("decode golden vector %q expected: %v", v.Name, err)
		}
		got := runSwizzleTraceGo(t, primary, overlay, in.Ops, false)
		if ok, gotJSON, wantJSON := compareSwizzleOutputs(got, want); !ok {
			t.Fatalf("golden vector %q mismatch:\n  go:   %s\n  want: %s", v.Name, gotJSON, wantJSON)
		}
	}
	if swizzleVecCount == 0 {
		t.Fatalf("no %q vectors found in %s golden vector file", swizzleOracleOp, swizzleOracleDomain)
	}

	if client == nil {
		return
	}

	// 2. Randomized multi-domain differential traces against live Lean oracle.
	numTraces := 1000
	if v := strings.TrimSpace(os.Getenv("TREEDB_LEAN_DEEP")); v == "1" || strings.EqualFold(v, "true") {
		numTraces = 10000
	}

	// Build pools explicitly containing 3-way colliding page IDs in both domains.
	d0Coll := findCollidingRouteIDs(10, 2, 3)
	d0Pool := []uint64{10, d0Coll[0], d0Coll[1], d0Coll[2], 20, 21}
	d1Coll := findCollidingRouteIDs(swizzleOverlayBaseID+10, swizzleOverlayBaseID+2, 3)
	d1Pool := []uint64{swizzleOverlayBaseID + 10, d1Coll[0], d1Coll[1], d1Coll[2], swizzleOverlayBaseID + 20}

	rng := rand.New(rand.NewSource(0x571221e244))
	for i := 0; i < numTraces; i++ {
		numOps := 10 + rng.Intn(18)
		trace := generateRandomSwizzleTrace(rng, d0Pool, d1Pool, numOps)

		leanRaw, err := client.Call(swizzleOracleDomain, swizzleOracleOp, trace)
		if err != nil {
			t.Fatalf("trace %d: lean oracle error: %v", i, err)
		}
		var leanOut swizzleTraceOutput
		if err := json.Unmarshal(leanRaw, &leanOut); err != nil {
			t.Fatalf("trace %d: decode lean output: %v (raw=%s)", i, err, string(leanRaw))
		}
		goOut := runSwizzleTraceGo(t, primary, overlay, trace.Ops, false)
		if ok, goJSON, leanJSON := compareSwizzleOutputs(goOut, leanOut); !ok {
			// Shrink counterexample deterministically before failing.
			minTrace, steps := proofs.Shrink(trace, func(cur swizzleTraceInput) []swizzleTraceInput {
				if len(cur.Ops) <= 1 {
					return nil
				}
				cands := make([]swizzleTraceInput, 0, len(cur.Ops))
				// Try prefix truncation first, then single-op removal.
				cands = append(cands, swizzleTraceInput{Ops: cur.Ops[:len(cur.Ops)-1]})
				for idx := len(cur.Ops) - 2; idx >= 0; idx-- {
					sub := make([]swizzleTraceOp, 0, len(cur.Ops)-1)
					sub = append(sub, cur.Ops[:idx]...)
					sub = append(sub, cur.Ops[idx+1:]...)
					cands = append(cands, swizzleTraceInput{Ops: sub})
				}
				return cands
			}, func(cand swizzleTraceInput) bool {
				lr, err := client.Call(swizzleOracleDomain, swizzleOracleOp, cand)
				if err != nil {
					return false
				}
				var lo swizzleTraceOutput
				if err := json.Unmarshal(lr, &lo); err != nil {
					return false
				}
				goRes := runSwizzleTraceGo(t, primary, overlay, cand.Ops, false)
				same, _, _ := compareSwizzleOutputs(goRes, lo)
				return !same
			}, 64)

			minInJSON, _ := json.Marshal(minTrace)
			minLeanRaw, _ := client.Call(swizzleOracleDomain, swizzleOracleOp, minTrace)
			minGoJSON, _ := json.Marshal(runSwizzleTraceGo(t, primary, overlay, minTrace.Ops, false))
			scaffold := proofs.FormatCounterexampleScaffold(swizzleOracleDomain, swizzleOracleOp, minInJSON, minLeanRaw, minGoJSON)
			t.Fatalf("trace %d diverged from Lean oracle (shrunk in %d steps, orig len=%d -> %d):\norig go:   %s\norig lean: %s\n%s",
				i, steps, len(trace.Ops), len(minTrace.Ops), goJSON, leanJSON, scaffold)
		}
	}
}

func TestSwizzleLeanMutationNegativeControl(t *testing.T) {
	client := proofs.OpenOracle(t)
	primary, overlay := openSwizzleTestPagers(t)

	// 3-way collision into the same 2-way set:
	//   entry 0: parent (page 20, different set)
	//   entry 1: p0 (way0)
	//   entry 2: p1 (way1) -- victim on first 3-way eviction because victim ^= 1 -> 1!
	//   install parent -> p1 (entry 0 -> entry 2)
	//   entry 3: p2 (collides with p0, p1 -> evicts p1 from way1)
	//   follow parent -> p1: MUST miss because p1 was invalidated on eviction!
	coll := findCollidingRouteIDs(10, 2, 2)
	p0, p1, p2 := uint64(10), coll[0], coll[1]
	parentPage := uint64(20)
	for internalRouteSlot(parentPage) == internalRouteSlot(p0) {
		parentPage++
	}

	trace := swizzleTraceInput{
		Ops: []swizzleTraceOp{
			{Op: "put", Domain: 0, PageID: parentPage, Version: 1},
			{Op: "put", Domain: 0, PageID: p0, Version: 10},
			{Op: "put", Domain: 0, PageID: p1, Version: 20},
			{Op: "install", ParentEntryID: 0, ChildEntryID: 2},
			{Op: "put", Domain: 0, PageID: p2, Version: 30},
			{Op: "follow", ParentEntryID: 0, ExpectedDomain: 0, ExpectedPageID: p1},
		},
	}

	// Reference output comes from live Lean oracle when available, or clean Go
	// implementation (already verified against golden vectors) in zero-Lean mode.
	var refOut swizzleTraceOutput
	if client != nil {
		raw, err := client.Call(swizzleOracleDomain, swizzleOracleOp, trace)
		if err != nil {
			t.Fatalf("lean oracle failed on negative-control trace: %v", err)
		}
		if err := json.Unmarshal(raw, &refOut); err != nil {
			t.Fatalf("decode lean output: %v", err)
		}
	} else {
		refOut = runSwizzleTraceGo(t, primary, overlay, trace.Ops, false)
	}

	// Clean Go must match reference (follow hits == false).
	cleanOut := runSwizzleTraceGo(t, primary, overlay, trace.Ops, false)
	if ok, cleanJSON, refJSON := compareSwizzleOutputs(cleanOut, refOut); !ok {
		t.Fatalf("clean Go diverged from reference:\n  clean: %s\n  ref:   %s", cleanJSON, refJSON)
	}
	lastStep := cleanOut.Steps[len(cleanOut.Steps)-1]
	if lastStep.Hit == nil || *lastStep.Hit {
		t.Fatalf("expected clean follow after hash-collision eviction to miss, got %+v", lastStep)
	}

	// Mutated Go (omitting victim.Invalidate()) MUST diverge and be caught!
	mutatedOut := runSwizzleTraceGo(t, primary, overlay, trace.Ops, true)
	if ok, _, _ := compareSwizzleOutputs(mutatedOut, refOut); ok {
		t.Fatalf("negative control failed: omitting victim.Invalidate() on hash-collision eviction was NOT caught")
	}
	mutLast := mutatedOut.Steps[len(mutatedOut.Steps)-1]
	if mutLast.Hit == nil || !*mutLast.Hit {
		t.Fatalf("expected mutated follow to return stale hit=true, got %+v", mutLast)
	}
	_ = fmt.Sprintf("mutation negative control caught stale hit on evicted entry %d", *mutLast.ChildEntryID)
}
