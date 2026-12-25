package db

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"testing"
	"time"
	"unsafe"

	"treedb.dev/engine/page"
	"treedb.dev/internal/compresspolicy"
	"treedb.dev/internal/iterator"
	"treedb.dev/internal/node"
	"treedb.dev/internal/rootpublication"
	"treedb.dev/internal/tree"
	"treedb.dev/internal/valuelog"
)

func mustRewriteLaneFileID(t *testing.T, lane, seq uint32) uint32 {
	t.Helper()
	id, err := valuelog.EncodeFileID(lane, seq)
	if err != nil {
		t.Fatalf("EncodeFileID(%d, %d): %v", lane, seq, err)
	}
	return id
}

func TestSelectRewriteSourceSegments_CoalescesSmallRewriteLaneSegments(t *testing.T) {
	id := func(lane, seq uint32) uint32 { return mustRewriteLaneFileID(t, lane, seq) }
	mk := func(name string, size int64) *valuelog.File { return rewriteSelectorTestFile(t, name, size) }
	sparseOpts := ValueLogRewriteOnlineOptions{
		MinSegmentStaleRatio:          0.30,
		MinSegmentStaleBytes:          1,
		AllowSmallRewriteLaneCoalesce: true,
	}

	t.Run("SingleSmallLane253DoesNotChurn", func(t *testing.T) {
		f1 := id(defaultRewriteLaneID, 1)
		files := map[uint32]*valuelog.File{f1: mk("l253-1.log", 100<<10)}
		live := map[uint32]int64{f1: 100 << 10}
		sel := selectRewriteSourceSegments(sparseOpts, files, map[uint32]struct{}{}, live)
		if len(sel) != 0 {
			t.Fatalf("expected single small lane-253 segment not to be selected, got=%v", sel)
		}
	})

	t.Run("TwoSmallLane253Coalesce", func(t *testing.T) {
		f1, f2 := id(defaultRewriteLaneID, 1), id(defaultRewriteLaneID, 2)
		files := map[uint32]*valuelog.File{
			f1: mk("l253-1.log", 100<<10),
			f2: mk("l253-2.log", 100<<10),
		}
		live := map[uint32]int64{f1: 100 << 10, f2: 100 << 10}
		sel, stats := selectRewriteSourceSegmentsWithStats(sparseOpts, files, map[uint32]struct{}{}, live)
		if len(sel) != 2 {
			t.Fatalf("expected both small lane-253 segments selected, got=%v", sel)
		}
		if _, ok := sel[f1]; !ok {
			t.Fatalf("missing f1=%d in selected=%v", f1, sel)
		}
		if _, ok := sel[f2]; !ok {
			t.Fatalf("missing f2=%d in selected=%v", f2, sel)
		}
		if len(stats.codecUpgradeIDs) != 0 {
			t.Fatalf("coalesce candidates must not be marked codec-upgrade: %v", stats.codecUpgradeIDs)
		}
	})

	t.Run("TenSmallLane253CoalesceInOnePass", func(t *testing.T) {
		files := make(map[uint32]*valuelog.File, 10)
		live := make(map[uint32]int64, 10)
		for seq := uint32(1); seq <= 10; seq++ {
			fid := id(defaultRewriteLaneID, seq)
			files[fid] = mk(fmt.Sprintf("l253-%d.log", seq), 100<<10)
			live[fid] = 100 << 10
		}
		sel := selectRewriteSourceSegments(sparseOpts, files, map[uint32]struct{}{}, live)
		if len(sel) != 10 {
			t.Fatalf("expected all 10 small lane-253 segments selected, got=%d (%v)", len(sel), sel)
		}
	})

	t.Run("ActiveAndProtectedExcluded", func(t *testing.T) {
		f1, f2, f3 := id(defaultRewriteLaneID, 1), id(defaultRewriteLaneID, 2), id(defaultRewriteLaneID, 3)
		p1 := mk("l253-1.log", 100<<10)
		p2 := mk("l253-2.log", 100<<10)
		p3 := mk("l253-3.log", 100<<10)
		files := map[uint32]*valuelog.File{f1: p1, f2: p2, f3: p3}
		live := map[uint32]int64{f1: 100 << 10, f2: 100 << 10, f3: 100 << 10}
		opts := sparseOpts
		opts.ProtectedPaths = []string{p2.Path}
		sel := selectRewriteSourceSegments(opts, files, map[uint32]struct{}{f3: {}}, live)
		if len(sel) != 0 {
			t.Fatalf("expected active/protected segments excluded leaving only 1 eligible (no churn), got=%v", sel)
		}
	})

	t.Run("NonRewriteAndReservedLanesExcluded", func(t *testing.T) {
		files := map[uint32]*valuelog.File{
			id(0, 1):                    mk("l0-1.log", 100<<10),
			id(0, 2):                    mk("l0-2.log", 100<<10),
			id(SystemValueLogLaneID, 1): mk("l254-1.log", 100<<10),
			id(SystemValueLogLaneID, 2): mk("l254-2.log", 100<<10),
			id(rewriteLeafLogLaneID, 1): mk("l255-1.log", 100<<10),
			id(rewriteLeafLogLaneID, 2): mk("l255-2.log", 100<<10),
		}
		live := make(map[uint32]int64, len(files))
		for fid := range files {
			live[fid] = 100 << 10
		}
		if sel := selectRewriteSourceSegments(sparseOpts, files, map[uint32]struct{}{}, live); len(sel) != 0 {
			t.Fatalf("expected producer/system/leaf lanes excluded from coalescing, got=%v", sel)
		}

		f1, f2 := id(defaultRewriteLaneID, 1), id(defaultRewriteLaneID, 2)
		resFiles := map[uint32]*valuelog.File{
			f1: mk("r253-1.log", 100<<10),
			f2: mk("r253-2.log", 100<<10),
		}
		resLive := map[uint32]int64{f1: 100 << 10, f2: 100 << 10}
		resOpts := sparseOpts
		resOpts.reservedRewriteLanes = []uint32{defaultRewriteLaneID}
		if sel := selectRewriteSourceSegments(resOpts, resFiles, map[uint32]struct{}{}, resLive); len(sel) != 0 {
			t.Fatalf("expected reserved lane 253 excluded from coalescing, got=%v", sel)
		}
	})

	t.Run("ExplicitSourcesAndAgeAndMaxBounds", func(t *testing.T) {
		f1, f2, f3 := id(defaultRewriteLaneID, 1), id(defaultRewriteLaneID, 2), id(defaultRewriteLaneID, 3)
		files := map[uint32]*valuelog.File{
			f1: mk("e253-1.log", 100<<10),
			f2: mk("e253-2.log", 100<<10),
			f3: mk("e253-3.log", 100<<10),
		}
		live := map[uint32]int64{f1: 100 << 10, f2: 100 << 10, f3: 100 << 10}

		// Explicit SourceFileIDs must never drag in unrelated peers.
		expOpts := sparseOpts
		expOpts.SourceFileIDs = []uint32{f1}
		if sel := selectRewriteSourceSegments(expOpts, files, map[uint32]struct{}{}, live); len(sel) != 0 {
			t.Fatalf("expected explicit SourceFileIDs not to pull in coalescing peers, got=%v", sel)
		}

		// MaxSourceSegments=1 must not rewrite a single segment alone.
		oneSegOpts := sparseOpts
		oneSegOpts.MaxSourceSegments = 1
		if sel := selectRewriteSourceSegments(oneSegOpts, files, map[uint32]struct{}{}, live); len(sel) != 0 {
			t.Fatalf("expected MaxSourceSegments=1 not to self-rewrite single small segment, got=%v", sel)
		}

		// MaxSourceBytes too small for 2 segments must not rewrite a single segment alone.
		smallBudgetOpts := sparseOpts
		smallBudgetOpts.MaxSourceBytes = 150 << 10
		if sel := selectRewriteSourceSegments(smallBudgetOpts, files, map[uint32]struct{}{}, live); len(sel) != 0 {
			t.Fatalf("expected MaxSourceBytes<2*seg not to self-rewrite single small segment, got=%v", sel)
		}

		// Young segments blocked by MinSegmentAge must not be coalesced.
		ageOpts := sparseOpts
		ageOpts.MinSegmentAge = time.Hour
		if sel := selectRewriteSourceSegments(ageOpts, files, map[uint32]struct{}{}, live); len(sel) != 0 {
			t.Fatalf("expected young segments blocked by MinSegmentAge, got=%v", sel)
		}
	})

	t.Run("SkewedSizesAvoidChurnUntilPeersOrStandaloneCap", func(t *testing.T) {
		f1, f2, f3, f4 := id(defaultRewriteLaneID, 1), id(defaultRewriteLaneID, 2), id(defaultRewriteLaneID, 3), id(defaultRewriteLaneID, 4)
		pairFiles := map[uint32]*valuelog.File{
			f1: mk("s253-1.log", 100<<10),
			f2: mk("s253-2.log", 7500<<10),
		}
		pairLive := map[uint32]int64{f1: 100 << 10, f2: 7500 << 10}
		if sel := selectRewriteSourceSegments(sparseOpts, pairFiles, map[uint32]struct{}{}, pairLive); len(sel) != 0 {
			t.Fatalf("expected skewed 2-segment pair (100K vs 7.5M) deferred, got=%v", sel)
		}

		// Adding a second 100K peer lets the two 100K segments coalesce without touching 7.5M.
		tripleFiles := map[uint32]*valuelog.File{
			f1: pairFiles[f1],
			f2: pairFiles[f2],
			f3: mk("s253-3.log", 100<<10),
		}
		tripleLive := map[uint32]int64{f1: 100 << 10, f2: 7500 << 10, f3: 100 << 10}
		sel := selectRewriteSourceSegments(sparseOpts, tripleFiles, map[uint32]struct{}{}, tripleLive)
		if len(sel) != 2 {
			t.Fatalf("expected only the two 100K peers selected, got=%v", sel)
		}
		if _, ok := sel[f2]; ok {
			t.Fatalf("expected 7.5M segment left untouched, got=%v", sel)
		}

		// When 3 small segments already form a viable group, a 4th large outlier
		// ([100 KiB, 100 KiB, 100 KiB, 7.5 MiB]) must remain untouched.
		threePlusLargeFiles := map[uint32]*valuelog.File{
			f1: mk("tl253-1.log", 100<<10),
			f2: mk("tl253-2.log", 100<<10),
			f3: mk("tl253-3.log", 100<<10),
			f4: mk("tl253-4.log", 7500<<10),
		}
		threePlusLargeLive := map[uint32]int64{f1: 100 << 10, f2: 100 << 10, f3: 100 << 10, f4: 7500 << 10}
		tlSel := selectRewriteSourceSegments(sparseOpts, threePlusLargeFiles, map[uint32]struct{}{}, threePlusLargeLive)
		if len(tlSel) != 3 {
			t.Fatalf("expected only the three 100 KiB peers selected, got=%v", tlSel)
		}
		if _, ok := tlSel[f4]; ok {
			t.Fatalf("expected 7.5 MiB outlier untouched when 3 small peers already coalesce, got=%v", tlSel)
		}

		// When ratio-aware selection cannot form any group across 4 skewed
		// segments (all <= 8 MiB), the standalone fallback forces progress.
		quadFiles := map[uint32]*valuelog.File{
			f1: mk("q253-1.log", 100<<10),
			f2: mk("q253-2.log", 450<<10),
			f3: mk("q253-3.log", 1900<<10),
			f4: mk("q253-4.log", 7700<<10),
		}
		quadLive := map[uint32]int64{f1: 100 << 10, f2: 450 << 10, f3: 1900 << 10, f4: 7700 << 10}
		quadSel := selectRewriteSourceSegments(sparseOpts, quadFiles, map[uint32]struct{}{}, quadLive)
		if len(quadSel) < 2 {
			t.Fatalf("expected standalone fallback to coalesce >=2 skewed segments, got=%v", quadSel)
		}

		// Outlier singleton [100 KiB, 1 MiB, 1 MiB] must skip 100 KiB and coalesce the two 1 MiB peers.
		outlierFiles := map[uint32]*valuelog.File{
			f1: mk("o253-1.log", 100<<10),
			f2: mk("o253-2.log", 1<<20),
			f3: mk("o253-3.log", 1<<20),
		}
		outlierLive := map[uint32]int64{f1: 100 << 10, f2: 1 << 20, f3: 1 << 20}
		outlierSel := selectRewriteSourceSegments(sparseOpts, outlierFiles, map[uint32]struct{}{}, outlierLive)
		if len(outlierSel) != 2 {
			t.Fatalf("expected two 1 MiB peers coalesced past 100 KiB outlier, got=%v", outlierSel)
		}
		if _, ok := outlierSel[f1]; ok {
			t.Fatalf("expected 100 KiB outlier untouched, got=%v", outlierSel)
		}
		if _, ok := outlierSel[f2]; !ok {
			t.Fatalf("missing f2 (1 MiB) in selected=%v", outlierSel)
		}
		if _, ok := outlierSel[f3]; !ok {
			t.Fatalf("missing f3 (1 MiB) in selected=%v", outlierSel)
		}
	})

	t.Run("LargeAndHalfTargetSegmentsExcluded", func(t *testing.T) {
		f1, f2 := id(defaultRewriteLaneID, 1), id(defaultRewriteLaneID, 2)
		largeFiles := map[uint32]*valuelog.File{
			f1: mk("big253-1.log", (defaultRewriteCoalesceMaxSegmentBytes + 1)),
			f2: mk("big253-2.log", (defaultRewriteCoalesceMaxSegmentBytes + 1)),
		}
		largeLive := map[uint32]int64{
			f1: defaultRewriteCoalesceMaxSegmentBytes + 1,
			f2: defaultRewriteCoalesceMaxSegmentBytes + 1,
		}
		if sel := selectRewriteSourceSegments(sparseOpts, largeFiles, map[uint32]struct{}{}, largeLive); len(sel) != 0 {
			t.Fatalf("expected segments larger than coalesce max excluded, got=%v", sel)
		}

		halfOpts := sparseOpts
		halfOpts.MaxSegmentBytes = 1 << 20
		tooBigFiles := map[uint32]*valuelog.File{
			f1: mk("h253-1.log", 600<<10),
			f2: mk("h253-2.log", 600<<10),
		}
		tooBigLive := map[uint32]int64{f1: 600 << 10, f2: 600 << 10}
		if sel := selectRewriteSourceSegments(halfOpts, tooBigFiles, map[uint32]struct{}{}, tooBigLive); len(sel) != 0 {
			t.Fatalf("expected segments > MaxSegmentBytes/2 excluded, got=%v", sel)
		}

		fitFiles := map[uint32]*valuelog.File{
			f1: mk("fit253-1.log", 200<<10),
			f2: mk("fit253-2.log", 200<<10),
		}
		fitLive := map[uint32]int64{f1: 200 << 10, f2: 200 << 10}
		if sel := selectRewriteSourceSegments(halfOpts, fitFiles, map[uint32]struct{}{}, fitLive); len(sel) != 2 {
			t.Fatalf("expected segments <= MaxSegmentBytes/2 coalesced, got=%v", sel)
		}
	})

	t.Run("AlreadySelectedStaleSmallLane253JoinsPeer", func(t *testing.T) {
		f1, f2 := id(defaultRewriteLaneID, 1), id(defaultRewriteLaneID, 2)
		files := map[uint32]*valuelog.File{
			f1: mk("join253-1.log", 100<<10),
			f2: mk("join253-2.log", 100<<10),
		}
		live := map[uint32]int64{
			f1: 50 << 10,  // 50% stale -> staleEligible
			f2: 100 << 10, // 0% stale -> coalesce peer
		}
		sel, selStats := selectRewriteSourceSegmentsWithStats(sparseOpts, files, map[uint32]struct{}{}, live)
		if len(sel) != 2 {
			t.Fatalf("expected stale small lane-253 segment to coalesce with 0%%-stale peer, got=%v", sel)
		}
		if _, ok := selStats.coalesceOnlyIDs[f1]; ok {
			t.Fatalf("stale peer f1 must not be marked CoalesceOnly: %v", selStats.coalesceOnlyIDs)
		}
		if _, ok := selStats.coalesceOnlyIDs[f2]; !ok {
			t.Fatalf("fully-live peer f2 must be marked CoalesceOnly: %v", selStats.coalesceOnlyIDs)
		}
		if _, ok := selStats.coalescePeerIDs[f1]; !ok {
			t.Fatalf("stale peer f1 must be marked CoalescePeer: %v", selStats.coalescePeerIDs)
		}
		if _, ok := selStats.coalescePeerIDs[f2]; !ok {
			t.Fatalf("fully-live peer f2 must be marked CoalescePeer: %v", selStats.coalescePeerIDs)
		}
	})

	t.Run("SkipsCachedNonReducibleGroupAndSelectsPeerPair", func(t *testing.T) {
		fA := id(defaultRewriteLaneID, 1)
		fB := id(defaultRewriteLaneID, 2)
		fC := id(defaultRewriteLaneID, 3)
		fD := id(defaultRewriteLaneID, 4)
		fActive := id(defaultRewriteLaneID, 5)
		files := map[uint32]*valuelog.File{
			fA:      mk("skip-a.log", 100<<10),
			fB:      mk("skip-b.log", 100<<10),
			fC:      mk("skip-c.log", 120<<10),
			fD:      mk("skip-d.log", 120<<10),
			fActive: mk("skip-active.log", 100<<10),
		}
		live := map[uint32]int64{
			fA:      100 << 10,
			fB:      100 << 10,
			fC:      120 << 10,
			fD:      120 << 10,
			fActive: 100 << 10,
		}
		sizes := map[uint32]int64{
			fA: 100 << 10,
			fB: 100 << 10,
			fC: 120 << 10,
			fD: 120 << 10,
		}
		targetBytes := effectiveRewriteCoalesceTargetBytes(sparseOpts)
		skipKey := rewriteCoalesceGroupKey(targetBytes, map[uint32]struct{}{fA: {}, fB: {}}, sizes, live)
		opts := sparseOpts
		opts.MaxSourceSegments = 2
		opts.coalesceTargetSegmentBytes = targetBytes
		opts.coalesceSkipGroups = map[string]struct{}{skipKey: {}}
		got := selectRewriteSourceSegments(opts, files, map[uint32]struct{}{fActive: {}}, live)
		if len(got) != 2 {
			t.Fatalf("expected uncached peer pair [C D] selected, got=%v", got)
		}
		if _, ok := got[fC]; !ok {
			t.Fatalf("expected C selected, got=%v", got)
		}
		if _, ok := got[fD]; !ok {
			t.Fatalf("expected D selected, got=%v", got)
		}
	})

	t.Run("ShrinksCachedThreeSegmentGroupToPair", func(t *testing.T) {
		fA := id(defaultRewriteLaneID, 1)
		fB := id(defaultRewriteLaneID, 2)
		fC := id(defaultRewriteLaneID, 3)
		fActive := id(defaultRewriteLaneID, 4)
		files := map[uint32]*valuelog.File{
			fA:      mk("shrink-a.log", 100<<10),
			fB:      mk("shrink-b.log", 100<<10),
			fC:      mk("shrink-c.log", 120<<10),
			fActive: mk("shrink-active.log", 100<<10),
		}
		live := map[uint32]int64{
			fA:      100 << 10,
			fB:      100 << 10,
			fC:      120 << 10,
			fActive: 100 << 10,
		}
		sizes := map[uint32]int64{
			fA: 100 << 10,
			fB: 100 << 10,
			fC: 120 << 10,
		}
		targetBytes := effectiveRewriteCoalesceTargetBytes(sparseOpts)
		skipKey := rewriteCoalesceGroupKey(targetBytes, map[uint32]struct{}{fA: {}, fB: {}, fC: {}}, sizes, live)
		opts := sparseOpts
		opts.coalesceTargetSegmentBytes = targetBytes
		opts.coalesceSkipGroups = map[string]struct{}{skipKey: {}}
		got := selectRewriteSourceSegments(opts, files, map[uint32]struct{}{fActive: {}}, live)
		if len(got) != 2 {
			t.Fatalf("expected shrunk pair [A B] selected when [A B C] is cached, got=%v", got)
		}
		if _, ok := got[fA]; !ok {
			t.Fatalf("expected A selected, got=%v", got)
		}
		if _, ok := got[fB]; !ok {
			t.Fatalf("expected B selected, got=%v", got)
		}
	})

	t.Run("ThreeCandidatesWithCachedFirstPairSelectsAlternativePair", func(t *testing.T) {
		fA := id(defaultRewriteLaneID, 1)
		fB := id(defaultRewriteLaneID, 2)
		fC := id(defaultRewriteLaneID, 3)
		fActive := id(defaultRewriteLaneID, 4)
		files := map[uint32]*valuelog.File{
			fA:      mk("alt-a.log", 100<<10),
			fB:      mk("alt-b.log", 100<<10),
			fC:      mk("alt-c.log", 100<<10),
			fActive: mk("alt-active.log", 100<<10),
		}
		live := map[uint32]int64{
			fA:      100 << 10,
			fB:      100 << 10,
			fC:      100 << 10,
			fActive: 100 << 10,
		}
		sizes := map[uint32]int64{
			fA: 100 << 10,
			fB: 100 << 10,
			fC: 100 << 10,
		}
		targetBytes := effectiveRewriteCoalesceTargetBytes(sparseOpts)
		skipAB := rewriteCoalesceGroupKey(targetBytes, map[uint32]struct{}{fA: {}, fB: {}}, sizes, live)
		opts := sparseOpts
		opts.MaxSourceSegments = 2
		opts.coalesceTargetSegmentBytes = targetBytes
		opts.coalesceSkipGroups = map[string]struct{}{skipAB: {}}
		got := selectRewriteSourceSegments(opts, files, map[uint32]struct{}{fActive: {}}, live)
		if len(got) != 2 {
			t.Fatalf("expected viable alternative pair from [A B C] when [A B] is cached, got=%v", got)
		}
		_, hasA := got[fA]
		_, hasB := got[fB]
		_, hasC := got[fC]
		if hasA && hasB {
			t.Fatalf("expected cached pair [A B] skipped, got=%v", got)
		}
		if !hasC || (!hasA && !hasB) {
			t.Fatalf("expected alternative pair including C, got=%v", got)
		}
	})

	t.Run("HalvingConvergesAcrossMoreThan64Segments", func(t *testing.T) {
		const totalSegs = 140
		const maxRunnable = 54
		files := make(map[uint32]*valuelog.File, totalSegs+1)
		live := make(map[uint32]int64, totalSegs+1)
		sizes := make(map[uint32]int64, totalSegs)
		for seq := uint32(1); seq <= totalSegs; seq++ {
			fid := id(defaultRewriteLaneID, seq)
			files[fid] = mk(fmt.Sprintf("h-%d.log", seq), 100<<10)
			live[fid] = 100 << 10
			sizes[fid] = 100 << 10
		}
		fActive := id(defaultRewriteLaneID, totalSegs+1)
		files[fActive] = mk("h-active.log", 100<<10)
		live[fActive] = 100 << 10

		d, err := Open(Options{Dir: t.TempDir()})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = d.Close() }()

		// Use a large target so all 140 small segments fit in byte terms and
		// only the halving shrink brings count below maxRunnable.
		const targetBytes = int64(32 << 20)
		converged := false
		var passes int
		for passes = 1; passes <= 10; passes++ {
			opts := sparseOpts
			opts.coalesceTargetSegmentBytes = targetBytes
			opts.coalesceSkipGroups = d.snapshotRewriteCoalesceSkipGroups()
			got := selectRewriteSourceSegments(opts, files, map[uint32]struct{}{fActive: {}}, live)
			if len(got) == 0 {
				t.Fatalf("pass %d unexpectedly selected 0 segments", passes)
			}
			if len(got) <= maxRunnable {
				if len(got) < 2 {
					t.Fatalf("pass %d converged to singleton %v", passes, got)
				}
				converged = true
				break
			}
			d.recordNonReducibleCoalesceGroup(targetBytes, got, sizes, live)
		}
		if !converged {
			t.Fatalf("expected halving to converge <=%d within 10 passes (passes=%d)", maxRunnable, passes)
		}
		if passes > 4 {
			t.Fatalf("expected O(log N) convergence in <=4 passes for 140 segments, got=%d", passes)
		}

		// Verify cache eviction removes only the oldest entry instead of
		// clearing the entire map wholesale.
		d2, err := Open(Options{Dir: t.TempDir()})
		if err != nil {
			t.Fatalf("Open(d2): %v", err)
		}
		defer func() { _ = d2.Close() }()
		for i := uint32(1); i <= maxRewriteCoalesceSkipGroups+5; i++ {
			pair := map[uint32]struct{}{id(defaultRewriteLaneID, i): {}, id(defaultRewriteLaneID, i+1000): {}}
			sz := map[uint32]int64{id(defaultRewriteLaneID, i): 100 << 10, id(defaultRewriteLaneID, i+1000): 100 << 10}
			d2.recordNonReducibleCoalesceGroup(targetBytes, pair, sz, sz)
		}
		snap := d2.snapshotRewriteCoalesceSkipGroups()
		if len(snap) != maxRewriteCoalesceSkipGroups {
			t.Fatalf("expected oldest-only eviction to keep %d entries, got=%d", maxRewriteCoalesceSkipGroups, len(snap))
		}
	})

	t.Run("SaturatedRejectCacheStopsCyclingPairOne", func(t *testing.T) {
		const totalSegs = 130
		files := make(map[uint32]*valuelog.File, totalSegs+1)
		live := make(map[uint32]int64, totalSegs+1)
		sizes := make(map[uint32]int64, totalSegs)
		for seq := uint32(1); seq <= totalSegs; seq++ {
			fid := id(defaultRewriteLaneID, seq)
			files[fid] = mk(fmt.Sprintf("sat-%d.log", seq), 100<<10)
			live[fid] = 100 << 10
			sizes[fid] = 100 << 10
		}
		fActive := id(defaultRewriteLaneID, totalSegs+1)
		files[fActive] = mk("sat-active.log", 100<<10)
		live[fActive] = 100 << 10

		d, err := Open(Options{Dir: t.TempDir()})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = d.Close() }()

		targetBytes := effectiveRewriteCoalesceTargetBytes(sparseOpts)
		for p := uint32(0); p < maxRewriteCoalesceSkipGroups+1; p++ {
			f1 := id(defaultRewriteLaneID, 2*p+1)
			f2 := id(defaultRewriteLaneID, 2*p+2)
			d.recordNonReducibleCoalesceGroup(targetBytes, map[uint32]struct{}{f1: {}, f2: {}}, sizes, live)
		}
		skipGroups, saturated := d.snapshotRewriteCoalesceSkipState()
		if !saturated {
			t.Fatalf("expected saturation cooldown set after evicting oldest entry past %d groups", maxRewriteCoalesceSkipGroups)
		}
		opts := sparseOpts
		opts.MaxSourceSegments = 2
		opts.coalesceTargetSegmentBytes = targetBytes
		opts.coalesceSkipGroups = skipGroups
		opts.coalesceSaturated = saturated
		got := selectRewriteSourceSegments(opts, files, map[uint32]struct{}{fActive: {}}, live)
		if len(got) != 0 {
			t.Fatalf("expected saturated reject cache to stop cycling pair 1, got=%v", got)
		}
	})
}

func TestValueLogRewriteOnline_CoalescesSmallLane253SegmentsAcrossIncrementalCycles(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()

	const cycles = 12
	expectedVals := make(map[string][]byte, cycles)
	maxRewriteSegs := 0

	for round := 1; round <= cycles; round++ {
		d, err := Open(Options{Dir: dir})
		if err != nil {
			t.Fatalf("round %d Open: %v", round, err)
		}
		liveKey := fmt.Sprintf("live-%d", round)
		deadKey := fmt.Sprintf("dead-%d", round)
		liveVal := bytes.Repeat([]byte{byte(0x20 + round)}, 1024)
		deadVal := bytes.Repeat([]byte{byte(0x80 + round)}, 2048)
		expectedVals[liveKey] = liveVal

		// Write both live and dead pointers into a sealed lane-0 segment, then
		// delete deadKey so the lane-0 segment is >50% stale and triggers an
		// incremental online rewrite onto lane 253.
		ptrs := appendPointersInNewSegment(t, dir, 0, uint32(round), uint64(600_000+round*10), 2, func(i int) []byte {
			if i == 0 {
				return liveVal
			}
			return deadVal
		})
		b := d.NewBatch().(*Batch)
		if err := b.SetPointer([]byte(liveKey), ptrs[0]); err != nil {
			t.Fatalf("round %d SetPointer(live): %v", round, err)
		}
		if err := b.SetPointer([]byte(deadKey), ptrs[1]); err != nil {
			t.Fatalf("round %d SetPointer(dead): %v", round, err)
		}
		if err := b.Write(); err != nil {
			t.Fatalf("round %d Write: %v", round, err)
		}
		closeNoErr(t, b)
		if err := d.Delete([]byte(deadKey)); err != nil {
			t.Fatalf("round %d Delete(dead): %v", round, err)
		}

		rwStats, err := d.ValueLogRewriteOnline(ctx, ValueLogRewriteOnlineOptions{
			MinSegmentStaleRatio:          0.30,
			MinSegmentStaleBytes:          1,
			BatchSize:                     4,
			AllowSmallRewriteLaneCoalesce: true,
		})
		if err != nil {
			t.Fatalf("round %d ValueLogRewriteOnline: %v", round, err)
		}
		if len(rwStats.SourceFileIDsUnreferenced) > 0 {
			advancePastRetainedDurableSlotForTest(t, d)
			if _, err := d.ValueLogGC(ctx, ValueLogGCOptions{
				ObservedSourceFileIDs:            rwStats.SourceFileIDsUnreferenced,
				ObservedSourceAssumeUnreferenced: true,
				ObservedSourceReclaimActive:      true,
			}); err != nil {
				t.Fatalf("round %d ValueLogGC: %v", round, err)
			}
		}
		if err := d.Close(); err != nil {
			t.Fatalf("round %d Close: %v", round, err)
		}

		segs, err := listValueLogSegments(dir)
		if err != nil {
			t.Fatalf("round %d listValueLogSegments: %v", round, err)
		}
		lane253Count := 0
		for _, seg := range segs {
			if !seg.valueLog {
				continue
			}
			lane, seq := valuelog.DecodeFileID(seg.fileID)
			if lane == 0 {
				continue
			}
			if lane != defaultRewriteLaneID {
				t.Fatalf("round %d unexpected non-lane-0 segment lane=%d seq=%d path=%s (want %d)", round, lane, seq, seg.path, defaultRewriteLaneID)
			}
			lane253Count++
		}
		if lane253Count > maxRewriteSegs {
			maxRewriteSegs = lane253Count
		}
		if lane253Count > rewriteCoalesceStandaloneCount {
			t.Fatalf("round %d lane-253 segment count=%d exceeded bound %d", round, lane253Count, rewriteCoalesceStandaloneCount)
		}
	}

	d, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("final Open: %v", err)
	}
	defer func() { _ = d.Close() }()
	for k, want := range expectedVals {
		got, err := d.Get([]byte(k))
		if err != nil {
			t.Fatalf("Get(%q): %v", k, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("Get(%q) mismatch: len=%d want=%d", k, len(got), len(want))
		}
	}
	t.Logf("cycles=%d max_lane253_segments=%d", cycles, maxRewriteSegs)
}

func TestValueLogRewriteOnline_LegacySmallLane253SegmentsCoalesceAndStopWithoutChurn(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()

	d, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	const count = 7 // 6 sealed non-active + 1 active on lane 253
	expected := make(map[string][]byte, count)
	for seq := uint32(1); seq <= count; seq++ {
		key := fmt.Sprintf("legacy-%d", seq)
		val := bytes.Repeat([]byte{byte(0x30 + seq)}, 1024)
		expected[key] = val
		ptrs := appendPointersInNewSegment(t, dir, defaultRewriteLaneID, seq, uint64(700_000+seq*10), 1, func(int) []byte {
			return val
		})
		b := d.NewBatch().(*Batch)
		if err := b.SetPointer([]byte(key), ptrs[0]); err != nil {
			t.Fatalf("seq %d SetPointer: %v", seq, err)
		}
		if err := b.Write(); err != nil {
			t.Fatalf("seq %d Write: %v", seq, err)
		}
		closeNoErr(t, b)
	}
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	opts := ValueLogRewriteOnlineOptions{
		MinSegmentStaleRatio:          0.30,
		MinSegmentStaleBytes:          1,
		BatchSize:                     8,
		AllowSmallRewriteLaneCoalesce: true,
	}

	// Plan must expose coalescing candidates without marking them codec-upgrade.
	plan, err := d.ValueLogRewritePlan(ctx, opts)
	if err != nil {
		t.Fatalf("ValueLogRewritePlan: %v", err)
	}
	if plan.SegmentsSelected != count-1 {
		t.Fatalf("plan.SegmentsSelected=%d want %d (6 non-active small lane-253 segments)", plan.SegmentsSelected, count-1)
	}
	if plan.CodecUpgradeSegments != 0 {
		t.Fatalf("plan.CodecUpgradeSegments=%d want 0", plan.CodecUpgradeSegments)
	}
	for _, seg := range plan.SelectedSegments {
		if !seg.CoalesceOnly {
			t.Fatalf("expected plan segment %d marked CoalesceOnly=true: %+v", seg.FileID, seg)
		}
	}

	// First rewrite pass coalesces all 6 non-active segments into 1 new segment (7 -> 2 after GC).
	stats1, err := d.ValueLogRewriteOnline(ctx, opts)
	if err != nil {
		t.Fatalf("ValueLogRewriteOnline(1): %v", err)
	}
	if stats1.RecordsCopied != count-1 {
		t.Fatalf("stats1.RecordsCopied=%d want %d", stats1.RecordsCopied, count-1)
	}
	if stats1.SourceSegmentsUnreferenced != count-1 || stats1.SourceSegmentsStillReferenced != 0 {
		t.Fatalf("stats1 unreferenced=%d stillReferenced=%d want %d/0",
			stats1.SourceSegmentsUnreferenced, stats1.SourceSegmentsStillReferenced, count-1)
	}
	advancePastRetainedDurableSlotForTest(t, d)
	if _, err := d.ValueLogGC(ctx, ValueLogGCOptions{
		ObservedSourceFileIDs:            stats1.SourceFileIDsUnreferenced,
		ObservedSourceAssumeUnreferenced: true,
		ObservedSourceReclaimActive:      true,
	}); err != nil {
		t.Fatalf("ValueLogGC(1): %v", err)
	}
	// ValueLogRewriteOnline may already have marked unreferenced sources as
	// zombies while retained by the prior durable slot, so physical deletion
	// finishes asynchronously on retryZombieDelete's 200ms backoff after
	// advancePastRetainedDurableSlotForTest releases the slot pin.
	waitDeadline := time.Now().Add(5 * time.Second)
	for {
		pending := false
		for _, id := range stats1.SourceFileIDsUnreferenced {
			if d.IsValueLogSegmentTrackedZombie(id) {
				pending = true
				break
			}
		}
		if !pending || !time.Now().Before(waitDeadline) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	segsAfter1, err := listValueLogSegments(dir)
	if err != nil {
		t.Fatalf("listValueLogSegments(1): %v", err)
	}
	if len(segsAfter1) != 2 {
		t.Fatalf("segments after coalesce+GC=%d want 2 (1 untouched active + 1 coalesced)", len(segsAfter1))
	}

	// Second rewrite pass must be a strict no-op (only 1 non-active segment left -> zero churn).
	stats2, err := d.ValueLogRewriteOnline(ctx, opts)
	if err != nil {
		t.Fatalf("ValueLogRewriteOnline(2): %v", err)
	}
	if stats2.RecordsCopied != 0 {
		t.Fatalf("stats2.RecordsCopied=%d want 0 (must not churn once consolidated)", stats2.RecordsCopied)
	}
	if stats2.SegmentsAfter != 2 {
		t.Fatalf("stats2.SegmentsAfter=%d want 2", stats2.SegmentsAfter)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	d, err = Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = d.Close() }()
	for k, want := range expected {
		got, err := d.Get([]byte(k))
		if err != nil {
			t.Fatalf("Get(%q): %v", k, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("Get(%q) mismatch: len=%d want=%d", k, len(got), len(want))
		}
	}
}

func TestValueLogRewriteOnline_SingleSmallLane253SegmentDoesNotChurn(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()

	d, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	val := bytes.Repeat([]byte("z"), 1024)
	ptrs := appendPointersInNewSegment(t, dir, defaultRewriteLaneID, 1, 800_000, 1, func(int) []byte { return val })
	b := d.NewBatch().(*Batch)
	if err := b.SetPointer([]byte("only"), ptrs[0]); err != nil {
		t.Fatalf("SetPointer: %v", err)
	}
	if err := b.Write(); err != nil {
		t.Fatalf("Write: %v", err)
	}
	closeNoErr(t, b)
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	opts := ValueLogRewriteOnlineOptions{
		MinSegmentStaleRatio:          0.30,
		MinSegmentStaleBytes:          1,
		AllowSmallRewriteLaneCoalesce: true,
	}
	for pass := 1; pass <= 2; pass++ {
		stats, err := d.ValueLogRewriteOnline(ctx, opts)
		if err != nil {
			t.Fatalf("pass %d ValueLogRewriteOnline: %v", pass, err)
		}
		if stats.RecordsCopied != 0 {
			t.Fatalf("pass %d RecordsCopied=%d want 0", pass, stats.RecordsCopied)
		}
		if stats.SegmentsAfter != 1 {
			t.Fatalf("pass %d SegmentsAfter=%d want 1", pass, stats.SegmentsAfter)
		}
	}
	if _, err := os.Stat(filepath.Join(ValueLogDirPath(dir), fmt.Sprintf("value-l%d-000002.log", defaultRewriteLaneID))); !os.IsNotExist(err) {
		t.Fatalf("unexpected second lane-253 segment created: stat err=%v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestCompactStorageAudit_CoalesceRespectsMaxSegmentBytesAndReservedLane253(t *testing.T) {
	ctx := context.Background()

	t.Run("CustomMaxSegmentBytesPreventsAuditAndExecutionChurn", func(t *testing.T) {
		dir := t.TempDir()
		d, err := Open(Options{Dir: dir})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = d.Close() }()

		// Two 600 KiB sealed non-active segments + one small active segment on lane 253.
		const bigSize = 600 << 10
		f1 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 1)
		f2 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 2)
		f3 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 3)
		files := map[uint32]*valuelog.File{
			f1: rewriteSelectorTestFile(t, "audit-l253-1.log", bigSize),
			f2: rewriteSelectorTestFile(t, "audit-l253-2.log", bigSize),
			f3: rewriteSelectorTestFile(t, "audit-l253-3.log", 100<<10),
		}
		liveByID := map[uint32]int64{
			f1: bigSize,
			f2: bigSize,
			f3: 100 << 10,
		}
		set := &valuelog.Set{Files: files}

		csOpts := normalizeCompactStorageOptions(CompactStorageOptions{
			Mode:                           CompactStorageFull,
			ValueLogRewriteMaxSegmentBytes: 1 << 20, // 1 MiB -> half-target is 512 KiB
		})
		planOpts := compactStorageRewritePlanOptions(csOpts, nil)
		if planOpts.MaxSegmentBytes != 1<<20 {
			t.Fatalf("compactStorageRewritePlanOptions.MaxSegmentBytes=%d want %d", planOpts.MaxSegmentBytes, 1<<20)
		}
		planOpts.compressionTier = compresspolicy.TierColdCompact

		plan, _, _, _, err := d.compactStorageRewritePlanFromAuditWithActive(ctx, planOpts, set, liveByID)
		if err != nil {
			t.Fatalf("compactStorageRewritePlanFromAuditWithActive(custom target): %v", err)
		}
		if plan.SegmentsSelected != 0 {
			t.Fatalf("expected 600 KiB segments > 1 MiB/2 not selected, got=%v", plan.SourceFileIDs)
		}

		// Cold-tier target cap (with MaxSegmentBytes == 0) must also bound audit coalescing.
		d.valueLogGenerationPolicy = ValueLogGenerationHotWarmCold
		d.valueLogColdSegmentTarget = 1 << 20
		coldCSOpts := normalizeCompactStorageOptions(CompactStorageOptions{Mode: CompactStorageFull})
		coldPlanOpts := compactStorageRewritePlanOptions(coldCSOpts, nil)
		coldPlanOpts.compressionTier = compresspolicy.TierColdCompact
		coldPlan, _, _, _, err := d.compactStorageRewritePlanFromAuditWithActive(ctx, coldPlanOpts, set, liveByID)
		if err != nil {
			t.Fatalf("compactStorageRewritePlanFromAuditWithActive(cold target): %v", err)
		}
		if coldPlan.SegmentsSelected != 0 {
			t.Fatalf("expected 600 KiB segments > coldTarget/2 not selected, got=%v", coldPlan.SourceFileIDs)
		}
	})

	t.Run("CompactStorageSkipsCoalescingAboveHalfCustomTarget", func(t *testing.T) {
		dir := t.TempDir()
		d, err := Open(Options{Dir: dir})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = d.Close() }()

		const recSize = 600 << 10
		rng := rand.New(rand.NewSource(740))
		for seq := uint32(1); seq <= 3; seq++ {
			size := recSize
			if seq == 3 {
				size = 64 << 10
			}
			val := make([]byte, size)
			rng.Read(val)
			ptrs := appendPointersInNewSegment(t, dir, defaultRewriteLaneID, seq, uint64(900_000+seq*10), 1, func(int) []byte { return val })
			if seq <= 2 {
				segPath := filepath.Join(ValueLogDirPath(dir), fmt.Sprintf("value-l%d-%06d.log", defaultRewriteLaneID, seq))
				info, err := os.Stat(segPath)
				if err != nil {
					t.Fatalf("stat %s: %v", segPath, err)
				}
				if info.Size() <= 512<<10 {
					t.Fatalf("fixture segment %s size=%d want > 512 KiB", segPath, info.Size())
				}
			}
			b := d.NewBatch().(*Batch)
			if err := b.SetPointer([]byte(fmt.Sprintf("k-%d", seq)), ptrs[0]); err != nil {
				t.Fatalf("seq %d SetPointer: %v", seq, err)
			}
			if err := b.Write(); err != nil {
				t.Fatalf("seq %d Write: %v", seq, err)
			}
			closeNoErr(t, b)
		}
		if err := d.RefreshValueLogSet(); err != nil {
			t.Fatalf("RefreshValueLogSet: %v", err)
		}

		stats, err := d.CompactStorage(ctx, CompactStorageOptions{
			Mode:                           CompactStorageFull,
			ValueLogRewriteMaxSegmentBytes: 1 << 20, // 1 MiB -> two ~600 KiB segments exceed half-target
		})
		if err != nil {
			t.Fatalf("CompactStorage: %v", err)
		}
		if stats.ValueLogRewritePlan.SegmentsSelected != 0 {
			t.Fatalf("CompactStorage selected=%v want 0 for segments exceeding half custom target", stats.ValueLogRewritePlan.SourceFileIDs)
		}
		if stats.ValueLogRewrite.RecordsCopied != 0 {
			t.Fatalf("CompactStorage copied=%d records want 0", stats.ValueLogRewrite.RecordsCopied)
		}
	})

	t.Run("MaxCopiedBytesDefersCoalescingWhenOnlyOneRecordFits", func(t *testing.T) {
		dir := t.TempDir()
		d, err := Open(Options{Dir: dir})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = d.Close() }()

		const recSize = 1024
		var oneSegSize int64
		for seq := uint32(1); seq <= 3; seq++ {
			val := make([]byte, recSize)
			rand.New(rand.NewSource(int64(7400 + seq))).Read(val)
			ptrs := appendPointersInNewSegment(t, dir, defaultRewriteLaneID, seq, uint64(950_000+seq*10), 1, func(int) []byte { return val })
			if seq == 1 {
				segPath := filepath.Join(ValueLogDirPath(dir), fmt.Sprintf("value-l%d-%06d.log", defaultRewriteLaneID, seq))
				info, err := os.Stat(segPath)
				if err != nil {
					t.Fatalf("stat %s: %v", segPath, err)
				}
				oneSegSize = info.Size()
			}
			b := d.NewBatch().(*Batch)
			if err := b.SetPointer([]byte(fmt.Sprintf("mc-%d", seq)), ptrs[0]); err != nil {
				t.Fatalf("seq %d SetPointer: %v", seq, err)
			}
			if err := b.Write(); err != nil {
				t.Fatalf("seq %d Write: %v", seq, err)
			}
			closeNoErr(t, b)
		}
		if err := d.RefreshValueLogSet(); err != nil {
			t.Fatalf("RefreshValueLogSet: %v", err)
		}

		// Budget fits 1 segment/record, not 2 coalescing peers.
		copyBudget := oneSegSize + oneSegSize/2
		csOpts := normalizeCompactStorageOptions(CompactStorageOptions{
			Mode:                          CompactStorageFull,
			ValueLogRewriteMaxCopiedBytes: copyBudget,
		})
		planOpts := compactStorageRewritePlanOptions(csOpts, nil)
		if planOpts.MaxCopiedBytes != copyBudget {
			t.Fatalf("compactStorageRewritePlanOptions.MaxCopiedBytes=%d want %d", planOpts.MaxCopiedBytes, copyBudget)
		}
		for pass := 1; pass <= 2; pass++ {
			plan, err := d.ValueLogRewritePlan(ctx, planOpts)
			if err != nil {
				t.Fatalf("pass %d ValueLogRewritePlan: %v", pass, err)
			}
			if plan.SegmentsSelected != 0 {
				t.Fatalf("pass %d expected 0 coalescing segments selected under 1-record MaxCopiedBytes=%d, got=%v", pass, copyBudget, plan.SourceFileIDs)
			}
			stats, err := d.ValueLogRewriteOnline(ctx, planOpts)
			if err != nil {
				t.Fatalf("pass %d ValueLogRewriteOnline: %v", pass, err)
			}
			if stats.RecordsCopied != 0 {
				t.Fatalf("pass %d expected 0 records copied under 1-record MaxCopiedBytes=%d, got=%d", pass, copyBudget, stats.RecordsCopied)
			}
		}
	})

	t.Run("ReservedLane253ExcludedFromAuditCoalescing", func(t *testing.T) {
		dir := t.TempDir()
		d, err := Open(Options{Dir: dir})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = d.Close() }()
		d.SetReservedValueLogRewriteLane(defaultRewriteLaneID, true)

		f1 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 1)
		f2 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 2)
		f3 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 3)
		set := &valuelog.Set{
			Files: map[uint32]*valuelog.File{
				f1: rewriteSelectorTestFile(t, "res-l253-1.log", 100<<10),
				f2: rewriteSelectorTestFile(t, "res-l253-2.log", 100<<10),
				f3: rewriteSelectorTestFile(t, "res-l253-3.log", 100<<10),
			},
		}
		liveByID := map[uint32]int64{
			f1: 100 << 10,
			f2: 100 << 10,
			f3: 100 << 10,
		}
		planOpts := compactStorageRewritePlanOptions(normalizeCompactStorageOptions(CompactStorageOptions{Mode: CompactStorageFull}), nil)
		planOpts.compressionTier = compresspolicy.TierColdCompact

		plan, _, _, _, err := d.compactStorageRewritePlanFromAuditWithActive(ctx, planOpts, set, liveByID)
		if err != nil {
			t.Fatalf("compactStorageRewritePlanFromAuditWithActive(reserved 253): %v", err)
		}
		if plan.SegmentsSelected != 0 {
			t.Fatalf("expected reserved lane-253 segments excluded from audit coalescing, got=%v", plan.SourceFileIDs)
		}
	})

	t.Run("ExplicitStalePolicyOverridesSkipCoalescing", func(t *testing.T) {
		dir := t.TempDir()
		d, err := Open(Options{Dir: dir})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = d.Close() }()

		f1 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 1)
		f2 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 2)
		f3 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 3)
		set := &valuelog.Set{
			Files: map[uint32]*valuelog.File{
				f1: rewriteSelectorTestFile(t, "floor-l253-1.log", 100<<10),
				f2: rewriteSelectorTestFile(t, "floor-l253-2.log", 100<<10),
				f3: rewriteSelectorTestFile(t, "floor-l253-3.log", 100<<10),
			},
		}
		liveByID := map[uint32]int64{
			f1: 100 << 10,
			f2: 100 << 10,
			f3: 100 << 10,
		}
		cases := []struct {
			name string
			opts CompactStorageOptions
		}{
			{
				name: "Explicit1MiBStaleBytes",
				opts: CompactStorageOptions{
					Mode:                                CompactStorageQuick,
					ValueLogRewriteMinSegmentStaleBytes: 1 << 20,
				},
			},
			{
				name: "Explicit1ByteStaleBytes",
				opts: CompactStorageOptions{
					Mode:                                CompactStorageQuick,
					ValueLogRewriteMinSegmentStaleBytes: 1,
				},
			},
			{
				name: "ExplicitStaleRatioOnly",
				opts: CompactStorageOptions{
					Mode:                                CompactStorageQuick,
					ValueLogRewriteMinSegmentStaleRatio: 0.50,
				},
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				planOpts := compactStorageRewritePlanOptions(normalizeCompactStorageOptions(tc.opts), nil)
				planOpts.compressionTier = compresspolicy.TierColdCompact
				if planOpts.AllowSmallRewriteLaneCoalesce {
					t.Fatalf("expected AllowSmallRewriteLaneCoalesce=false for explicit override %+v", tc.opts)
				}
				plan, _, _, _, err := d.compactStorageRewritePlanFromAuditWithActive(ctx, planOpts, set, liveByID)
				if err != nil {
					t.Fatalf("compactStorageRewritePlanFromAuditWithActive(%s): %v", tc.name, err)
				}
				if plan.SegmentsSelected != 0 {
					t.Fatalf("expected explicit stale override (%s) to skip fully-live lane-253 coalescing, got=%v", tc.name, plan.SourceFileIDs)
				}
			})
		}
	})
}

func TestValueLogRewriteChunkPlan_SegmentFallbackPossible(t *testing.T) {
	ctx := context.Background()
	opts := ValueLogRewriteOnlineOptions{
		MinSegmentStaleRatio:          0.30,
		MinSegmentStaleBytes:          1,
		AllowSmallRewriteLaneCoalesce: true,
	}

	t.Run("NoLane253PeersAndNoStaleBytes_False", func(t *testing.T) {
		dir := t.TempDir()
		d, err := Open(Options{Dir: dir})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = d.Close() }()

		val := bytes.Repeat([]byte("a"), 1024)
		ptrs := appendPointersInNewSegment(t, dir, 0, 1, 1_100_000, 1, func(int) []byte { return val })
		b := d.NewBatch().(*Batch)
		if err := b.SetPointer([]byte("k1"), ptrs[0]); err != nil {
			t.Fatalf("SetPointer: %v", err)
		}
		if err := b.Write(); err != nil {
			t.Fatalf("Write: %v", err)
		}
		closeNoErr(t, b)
		if err := d.RefreshValueLogSet(); err != nil {
			t.Fatalf("RefreshValueLogSet: %v", err)
		}
		chunkPlan, err := d.ValueLogRewriteChunkPlan(ctx, opts, 64<<10)
		if err != nil {
			t.Fatalf("ValueLogRewriteChunkPlan: %v", err)
		}
		if chunkPlan.ChunksSelected != 0 {
			t.Fatalf("expected 0 chunks selected, got=%d", chunkPlan.ChunksSelected)
		}
		if chunkPlan.SegmentFallbackPossible {
			t.Fatalf("expected SegmentFallbackPossible=false on fully-live insert-only store with no lane-253 peers")
		}
	})

	t.Run("TwoSmallSealedLane253Peers_True", func(t *testing.T) {
		dir := t.TempDir()
		d, err := Open(Options{Dir: dir})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = d.Close() }()

		for seq := uint32(1); seq <= 3; seq++ {
			val := bytes.Repeat([]byte{byte(0x10 + seq)}, 1024)
			ptrs := appendPointersInNewSegment(t, dir, defaultRewriteLaneID, seq, uint64(1_200_000+seq*10), 1, func(int) []byte { return val })
			b := d.NewBatch().(*Batch)
			if err := b.SetPointer([]byte(fmt.Sprintf("p-%d", seq)), ptrs[0]); err != nil {
				t.Fatalf("SetPointer(%d): %v", seq, err)
			}
			if err := b.Write(); err != nil {
				t.Fatalf("Write(%d): %v", seq, err)
			}
			closeNoErr(t, b)
		}
		if err := d.RefreshValueLogSet(); err != nil {
			t.Fatalf("RefreshValueLogSet: %v", err)
		}
		chunkPlan, err := d.ValueLogRewriteChunkPlan(ctx, opts, 64<<10)
		if err != nil {
			t.Fatalf("ValueLogRewriteChunkPlan: %v", err)
		}
		if chunkPlan.ChunksSelected != 0 {
			t.Fatalf("expected 0 chunks selected, got=%d", chunkPlan.ChunksSelected)
		}
		if !chunkPlan.SegmentFallbackPossible {
			t.Fatalf("expected SegmentFallbackPossible=true with two small sealed lane-253 peers")
		}
		if chunkPlan.SegmentFallbackPlan == nil || chunkPlan.SegmentFallbackPlan.SegmentsSelected != 2 {
			t.Fatalf("expected SegmentFallbackPlan with 2 coalescing peers, got=%+v", chunkPlan.SegmentFallbackPlan)
		}
		for _, seg := range chunkPlan.SegmentFallbackPlan.SelectedSegments {
			if !seg.CoalesceOnly || !seg.CoalescePeer {
				t.Fatalf("expected SegmentFallbackPlan segment %d marked CoalesceOnly+CoalescePeer: %+v", seg.FileID, seg)
			}
		}
	})

	t.Run("OneFullyDeadChunkAndOneFullyLiveChunk_True", func(t *testing.T) {
		dir := t.TempDir()
		d, err := Open(Options{Dir: dir})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = d.Close() }()

		const recSize = 70 << 10
		rng := rand.New(rand.NewSource(741))
		// Segment 1 has two chunks (chunkBytes=64 KiB): record 0 (dead) in chunk 0,
		// record 1 (live) in chunk 1; segment 2 keeps lane 0 active so segment 1 is sealed.
		ptrs := appendPointersInNewSegment(t, dir, 0, 1, 1_300_000, 2, func(i int) []byte {
			buf := make([]byte, recSize)
			rng.Read(buf)
			return buf
		})
		ptrsActive := appendPointersInNewSegment(t, dir, 0, 2, 1_300_100, 1, func(int) []byte {
			return bytes.Repeat([]byte("z"), 1024)
		})
		b := d.NewBatch().(*Batch)
		if err := b.SetPointer([]byte("live-chunk"), ptrs[1]); err != nil {
			t.Fatalf("SetPointer(live): %v", err)
		}
		if err := b.SetPointer([]byte("active"), ptrsActive[0]); err != nil {
			t.Fatalf("SetPointer(active): %v", err)
		}
		if err := b.Write(); err != nil {
			t.Fatalf("Write: %v", err)
		}
		closeNoErr(t, b)
		if err := d.RefreshValueLogSet(); err != nil {
			t.Fatalf("RefreshValueLogSet: %v", err)
		}
		chunkPlan, err := d.ValueLogRewriteChunkPlan(ctx, opts, 64<<10)
		if err != nil {
			t.Fatalf("ValueLogRewriteChunkPlan: %v", err)
		}
		if !chunkPlan.SegmentFallbackPossible {
			t.Fatalf("expected SegmentFallbackPossible=true when chunk plan skips dead+live chunks of a stale segment")
		}
	})

	t.Run("CrossChunkFullyLiveRecord_False", func(t *testing.T) {
		dir := t.TempDir()
		d, err := Open(Options{Dir: dir})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = d.Close() }()

		// One fully-live incompressible 100 KiB record starting at chunk 0
		// crosses the 64 KiB chunk boundary; chunk-level clamping would
		// underestimate it as 64/100 (36% stale), whereas raw summing keeps it
		// 100% live and avoids a spurious segment fallback scan.
		const recSize = 100 << 10
		rng := rand.New(rand.NewSource(742))
		ptrs := appendPointersInNewSegment(t, dir, 0, 1, 1_400_000, 1, func(int) []byte {
			buf := make([]byte, recSize)
			rng.Read(buf)
			return buf
		})
		ptrsActive := appendPointersInNewSegment(t, dir, 0, 2, 1_400_100, 1, func(int) []byte {
			return bytes.Repeat([]byte("y"), 1024)
		})
		b := d.NewBatch().(*Batch)
		if err := b.SetPointer([]byte("cross-chunk"), ptrs[0]); err != nil {
			t.Fatalf("SetPointer(cross-chunk): %v", err)
		}
		if err := b.SetPointer([]byte("active"), ptrsActive[0]); err != nil {
			t.Fatalf("SetPointer(active): %v", err)
		}
		if err := b.Write(); err != nil {
			t.Fatalf("Write: %v", err)
		}
		closeNoErr(t, b)
		if err := d.RefreshValueLogSet(); err != nil {
			t.Fatalf("RefreshValueLogSet: %v", err)
		}
		chunkPlan, err := d.ValueLogRewriteChunkPlan(ctx, opts, 64<<10)
		if err != nil {
			t.Fatalf("ValueLogRewriteChunkPlan: %v", err)
		}
		if chunkPlan.ChunksSelected != 0 {
			t.Fatalf("expected 0 chunks selected, got=%d", chunkPlan.ChunksSelected)
		}
		if chunkPlan.SegmentFallbackPossible {
			t.Fatalf("expected SegmentFallbackPossible=false for fully-live record spanning chunk boundary")
		}
	})

	t.Run("CodecUpgradeToZSTD_True", func(t *testing.T) {
		dir := t.TempDir()
		d, err := Open(Options{
			Dir:      dir,
			ValueLog: ValueLogOptions{Compression: ValueLogCompressionBlock, BlockCodec: ValueLogBlockZSTD},
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = d.Close() }()

		val := bytes.Repeat([]byte("m"), 2048)
		ptrs := appendPointersInNewSegment(t, dir, 0, 1, 1_500_000, 1, func(int) []byte { return val })
		b := d.NewBatch().(*Batch)
		if err := b.SetPointer([]byte("codec"), ptrs[0]); err != nil {
			t.Fatalf("SetPointer: %v", err)
		}
		if err := b.Write(); err != nil {
			t.Fatalf("Write: %v", err)
		}
		closeNoErr(t, b)
		if err := d.RefreshValueLogSet(); err != nil {
			t.Fatalf("RefreshValueLogSet: %v", err)
		}
		codecOpts := opts
		codecOpts.CodecUpgradeToZSTD = true
		chunkPlan, err := d.ValueLogRewriteChunkPlan(ctx, codecOpts, 64<<10)
		if err != nil {
			t.Fatalf("ValueLogRewriteChunkPlan(CodecUpgradeToZSTD): %v", err)
		}
		if !chunkPlan.SegmentFallbackPossible {
			t.Fatalf("expected SegmentFallbackPossible=true when CodecUpgradeToZSTD is enabled on a ZSTD-target DB")
		}
	})

	t.Run("RemoteImmutableLane253PeersSkippedWithoutRehydration", func(t *testing.T) {
		dir := t.TempDir()
		d, err := Open(Options{Dir: dir})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = d.Close() }()

		for seq := uint32(1); seq <= 3; seq++ {
			if seq <= 2 {
				// Two equal records per remote segment, keeping only record 0
				// live so each remote segment is genuinely 50% stale (stale
				// selection applies under AllowRemoteRehydration; remote peers
				// are never admitted to the coalescing pool).
				ptrs := appendPointersInNewSegment(t, dir, defaultRewriteLaneID, seq, uint64(1_600_000+seq*10), 2, func(i int) []byte {
					return bytes.Repeat([]byte{byte(0x40 + seq + uint32(i)*8)}, 2048)
				})
				b := d.NewBatch().(*Batch)
				if err := b.SetPointer([]byte(fmt.Sprintf("rem-%d", seq)), ptrs[0]); err != nil {
					t.Fatalf("SetPointer(%d): %v", seq, err)
				}
				if err := b.Write(); err != nil {
					t.Fatalf("Write(%d): %v", seq, err)
				}
				closeNoErr(t, b)
				continue
			}
			val := bytes.Repeat([]byte{byte(0x40 + seq)}, 1024)
			ptrs := appendPointersInNewSegment(t, dir, defaultRewriteLaneID, seq, uint64(1_600_000+seq*10), 1, func(int) []byte { return val })
			b := d.NewBatch().(*Batch)
			if err := b.SetPointer([]byte(fmt.Sprintf("rem-%d", seq)), ptrs[0]); err != nil {
				t.Fatalf("SetPointer(%d): %v", seq, err)
			}
			if err := b.Write(); err != nil {
				t.Fatalf("Write(%d): %v", seq, err)
			}
			closeNoErr(t, b)
		}
		if err := d.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		// Move sealed lane-253 seq 1 and seq 2 to immutable remote backing while
		// leaving seq 3 local (active).
		remoteRaw := make(map[uint32][]byte, 2)
		remotePath := make(map[uint32]string, 2)
		for _, seq := range []uint32{1, 2} {
			segPath := filepath.Join(dir, "value_vlog", fmt.Sprintf("value-l%d-%06d.log", defaultRewriteLaneID, seq))
			raw, err := os.ReadFile(segPath)
			if err != nil {
				t.Fatalf("ReadFile(%s): %v", segPath, err)
			}
			if err := os.Remove(segPath); err != nil {
				t.Fatalf("Remove(%s): %v", segPath, err)
			}
			remoteRaw[seq] = raw
			remotePath[seq] = "remote://" + filepath.Base(segPath)
		}
		remoteSegs := make([]RemoteValueLogSegment, 0, 2)
		for _, seq := range []uint32{1, 2} {
			fileID := mustRewriteLaneFileID(t, defaultRewriteLaneID, seq)
			raw := remoteRaw[seq]
			remoteSegs = append(remoteSegs, RemoteValueLogSegment{
				FileID: fileID,
				Path:   "value_vlog/" + filepath.Base(remotePath[seq]),
				Size:   int64(len(raw)),
				Reader: bytes.NewReader(raw),
			})
		}
		d, err = Open(Options{
			Dir: dir,
			ValueLog: ValueLogOptions{
				RemoteSegments:             remoteSegs,
				AllowHybridRemoteReadWrite: true,
			},
		})
		if err != nil {
			t.Fatalf("reopen Open: %v", err)
		}
		if err := d.RefreshValueLogSet(); err != nil {
			t.Fatalf("RefreshValueLogSet: %v", err)
		}

		noRehydrateOpts := opts
		noRehydrateOpts.AllowRemoteRehydration = false
		chunkPlan, err := d.ValueLogRewriteChunkPlan(ctx, noRehydrateOpts, 64<<10)
		if err != nil {
			t.Fatalf("ValueLogRewriteChunkPlan(no rehydrate): %v", err)
		}
		if chunkPlan.ChunksSelected != 0 || chunkPlan.SegmentFallbackPossible || chunkPlan.SegmentFallbackPlan != nil {
			t.Fatalf("expected remote immutable lane-253 peers skipped without AllowRemoteRehydration, got chunks=%d possible=%v plan=%+v", chunkPlan.ChunksSelected, chunkPlan.SegmentFallbackPossible, chunkPlan.SegmentFallbackPlan)
		}

		rehydrateOpts := opts
		rehydrateOpts.AllowRemoteRehydration = true
		chunkPlan, err = d.ValueLogRewriteChunkPlan(ctx, rehydrateOpts, 64<<10)
		if err != nil {
			t.Fatalf("ValueLogRewriteChunkPlan(rehydrate): %v", err)
		}
		if chunkPlan.ChunksSelected != 2 && (!chunkPlan.SegmentFallbackPossible || chunkPlan.SegmentFallbackPlan == nil || chunkPlan.SegmentFallbackPlan.SegmentsSelected != 2) {
			t.Fatalf("expected stale remote lane-253 segments eligible with AllowRemoteRehydration=true, got chunks=%d possible=%v plan=%+v", chunkPlan.ChunksSelected, chunkPlan.SegmentFallbackPossible, chunkPlan.SegmentFallbackPlan)
		}
		if chunkPlan.SegmentFallbackPlan != nil {
			for _, seg := range chunkPlan.SegmentFallbackPlan.SelectedSegments {
				if seg.CoalesceOnly {
					t.Fatalf("expected remote segment %d selected via stale policy, not CoalesceOnly: %+v", seg.FileID, seg)
				}
			}
		}
	})
}

func TestValueLogRewritePlan_DirectCallerExplicitStaleRatioSkipsCoalescing(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	for seq := uint32(1); seq <= 3; seq++ {
		val := bytes.Repeat([]byte{byte(0x20 + seq)}, 1024)
		ptrs := appendPointersInNewSegment(t, dir, defaultRewriteLaneID, seq, uint64(2_100_000+seq*10), 1, func(int) []byte { return val })
		b := d.NewBatch().(*Batch)
		if err := b.SetPointer([]byte(fmt.Sprintf("k-%d", seq)), ptrs[0]); err != nil {
			t.Fatalf("SetPointer(%d): %v", seq, err)
		}
		if err := b.Write(); err != nil {
			t.Fatalf("Write(%d): %v", seq, err)
		}
		closeNoErr(t, b)
	}
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	// Direct caller with explicit MinSegmentStaleRatio and no opt-in must NOT
	// select zero-stale lane-253 segments.
	plan, err := d.ValueLogRewritePlan(ctx, ValueLogRewriteOnlineOptions{
		MinSegmentStaleRatio: 0.50,
	})
	if err != nil {
		t.Fatalf("ValueLogRewritePlan(direct explicit ratio): %v", err)
	}
	if plan.SegmentsSelected != 0 {
		t.Fatalf("expected direct caller with explicit MinSegmentStaleRatio=0.50 to skip zero-stale lane-253 coalescing, got=%v", plan.SourceFileIDs)
	}

	// With explicit opt-in, the two sealed peers are selected.
	optInPlan, err := d.ValueLogRewritePlan(ctx, ValueLogRewriteOnlineOptions{
		MinSegmentStaleRatio:          0.50,
		AllowSmallRewriteLaneCoalesce: true,
	})
	if err != nil {
		t.Fatalf("ValueLogRewritePlan(opt-in coalesce): %v", err)
	}
	if optInPlan.SegmentsSelected != 2 {
		t.Fatalf("expected opt-in coalesce to select 2 sealed lane-253 peers, got=%v", optInPlan.SourceFileIDs)
	}
}

func TestValueLogRewriteOnline_CompressedCoalesceNoSegmentReductionNoChurn(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d, err := Open(Options{
		Dir:      dir,
		ValueLog: ValueLogOptions{Compression: ValueLogCompressionBlock, BlockCodec: ValueLogBlockZSTD},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	// Each sealed lane-253 segment holds one highly compressible 1 MiB value.
	// On disk, each compressed segment is tiny (<< 512 KiB target/2), so the
	// planner selects them for coalescing. During rewrite, appendBlockValue
	// checks decoded/raw payload size (1 MiB) against maxSize (1 MiB) and
	// rotates into 2 output segments — no segment-count reduction. The rewrite
	// must abort without publishing, leaving originals intact and zero temp
	// files leaked.
	rawVal1 := bytes.Repeat([]byte("A"), 1<<20)
	rawVal2 := bytes.Repeat([]byte("B"), 1<<20)
	rawVal3 := bytes.Repeat([]byte("C"), 1024)
	writeCompressedLane253 := func(seq uint32, rid uint64, val []byte) (page.ValuePtr, string) {
		walDir := filepath.Join(dir, "value_vlog")
		if err := os.MkdirAll(walDir, 0o755); err != nil {
			t.Fatalf("mkdir value_vlog: %v", err)
		}
		fileID := mustRewriteLaneFileID(t, defaultRewriteLaneID, seq)
		segPath := filepath.Join(walDir, fmt.Sprintf("value-l%d-%06d.log", defaultRewriteLaneID, seq))
		w, err := valuelog.NewWriter(segPath, fileID)
		if err != nil {
			t.Fatalf("NewWriter(%d): %v", seq, err)
		}
		w.SetBlockCompression(valuelog.BlockCodecZSTD, true)
		ptrs, err := w.AppendFrame(0, nil, []valuelog.Record{{RID: rid, Value: val}})
		if err != nil {
			_ = w.Close()
			t.Fatalf("AppendFrame(%d): %v", seq, err)
		}
		if err := w.Sync(); err != nil {
			_ = w.Close()
			t.Fatalf("Sync(%d): %v", seq, err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("Close(%d): %v", seq, err)
		}
		registerTestValueLogProducer(t, dir, segPath, fileID)
		return ptrs[0], segPath
	}
	p1, seg1 := writeCompressedLane253(1, 3_100_001, rawVal1)
	p2, seg2 := writeCompressedLane253(2, 3_200_001, rawVal2)
	p3 := appendPointersInNewSegment(t, dir, defaultRewriteLaneID, 3, 3_300_001, 1, func(int) []byte { return rawVal3 })

	for _, kv := range []struct {
		k string
		p page.ValuePtr
	}{
		{"c1", p1},
		{"c2", p2},
		{"c3", p3[0]},
	} {
		b := d.NewBatch().(*Batch)
		if err := b.SetPointer([]byte(kv.k), kv.p); err != nil {
			t.Fatalf("SetPointer(%s): %v", kv.k, err)
		}
		if err := b.Write(); err != nil {
			t.Fatalf("Write(%s): %v", kv.k, err)
		}
		closeNoErr(t, b)
	}
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	const maxSegBytes = 1 << 20
	for pass := 1; pass <= 2; pass++ {
		rwStats, err := d.ValueLogRewriteOnline(ctx, ValueLogRewriteOnlineOptions{
			MaxSegmentBytes:               maxSegBytes,
			MinSegmentStaleRatio:          0.30,
			MinSegmentStaleBytes:          1,
			AllowSmallRewriteLaneCoalesce: true,
		})
		if err != nil {
			t.Fatalf("pass %d ValueLogRewriteOnline: %v", pass, err)
		}
		if rwStats.RecordsCopied != 0 {
			t.Fatalf("pass %d expected 0 RecordsCopied when coalescing compressed segments cannot reduce segment count, got=%d", pass, rwStats.RecordsCopied)
		}
		for _, p := range []string{seg1, seg2} {
			if _, err := os.Stat(p); err != nil {
				t.Fatalf("pass %d expected original segment %s untouched: %v", pass, p, err)
			}
		}
		entries, err := os.ReadDir(filepath.Join(dir, "value_vlog"))
		if err != nil {
			t.Fatalf("pass %d ReadDir value_vlog: %v", pass, err)
		}
		if len(entries) != 3 {
			t.Fatalf("pass %d expected no leaked temp segments (3 files), got=%d", pass, len(entries))
		}
	}
	for k, want := range map[string][]byte{"c1": rawVal1, "c2": rawVal2, "c3": rawVal3} {
		got, err := d.Get([]byte(k))
		if err != nil {
			t.Fatalf("Get(%s): %v", k, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("Get(%s) mismatch: got len=%d want len=%d", k, len(got), len(want))
		}
	}
}

func TestCompactStoragePrecomputedRewrite_CompressedCoalesceNoSegmentReductionNoChurn(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d, err := Open(Options{
		Dir:      dir,
		ValueLog: ValueLogOptions{Compression: ValueLogCompressionBlock, BlockCodec: ValueLogBlockZSTD},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	rawVal1 := bytes.Repeat([]byte("D"), 1<<20)
	rawVal2 := bytes.Repeat([]byte("E"), 1<<20)
	rawVal3 := bytes.Repeat([]byte("F"), 1024)
	writeCompressedLane253 := func(seq uint32, rid uint64, val []byte) (page.ValuePtr, string) {
		walDir := filepath.Join(dir, "value_vlog")
		if err := os.MkdirAll(walDir, 0o755); err != nil {
			t.Fatalf("mkdir value_vlog: %v", err)
		}
		fileID := mustRewriteLaneFileID(t, defaultRewriteLaneID, seq)
		segPath := filepath.Join(walDir, fmt.Sprintf("value-l%d-%06d.log", defaultRewriteLaneID, seq))
		w, err := valuelog.NewWriter(segPath, fileID)
		if err != nil {
			t.Fatalf("NewWriter(%d): %v", seq, err)
		}
		w.SetBlockCompression(valuelog.BlockCodecZSTD, true)
		ptrs, err := w.AppendFrame(0, nil, []valuelog.Record{{RID: rid, Value: val}})
		if err != nil {
			_ = w.Close()
			t.Fatalf("AppendFrame(%d): %v", seq, err)
		}
		if err := w.Sync(); err != nil {
			_ = w.Close()
			t.Fatalf("Sync(%d): %v", seq, err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("Close(%d): %v", seq, err)
		}
		registerTestValueLogProducer(t, dir, segPath, fileID)
		return ptrs[0], segPath
	}
	p1, seg1 := writeCompressedLane253(1, 4_100_001, rawVal1)
	p2, seg2 := writeCompressedLane253(2, 4_200_001, rawVal2)
	p3 := appendPointersInNewSegment(t, dir, defaultRewriteLaneID, 3, 4_300_001, 1, func(int) []byte { return rawVal3 })
	for _, kv := range []struct {
		k string
		p page.ValuePtr
	}{
		{"pc1", p1},
		{"pc2", p2},
		{"pc3", p3[0]},
	} {
		b := d.NewBatch().(*Batch)
		if err := b.SetPointer([]byte(kv.k), kv.p); err != nil {
			t.Fatalf("SetPointer(%s): %v", kv.k, err)
		}
		if err := b.Write(); err != nil {
			t.Fatalf("Write(%s): %v", kv.k, err)
		}
		closeNoErr(t, b)
	}
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	planBefore, err := d.CompactStoragePlan(ctx, CompactStorageOptions{
		Mode:                           CompactStorageFull,
		ValueLogRewriteMaxSegmentBytes: 1 << 20,
	})
	if err != nil {
		t.Fatalf("CompactStoragePlan(before): %v", err)
	}
	if planBefore.ValueLogRewritePlan.SegmentsSelected != 2 {
		t.Fatalf("expected initial CompactStoragePlan to select 2 compressed lane-253 peers, got=%v", planBefore.ValueLogRewritePlan.SourceFileIDs)
	}

	csStats, err := d.CompactStorage(ctx, CompactStorageOptions{
		Mode:                           CompactStorageFull,
		ValueLogRewriteMaxSegmentBytes: 1 << 20,
	})
	if err != nil {
		t.Fatalf("CompactStorage: %v", err)
	}
	if csStats.ValueLogRewrite.SourceSegmentsRequested != 2 {
		t.Fatalf("expected first CompactStorage rewrite to attempt the 2 compressed peers, got requested=%d", csStats.ValueLogRewrite.SourceSegmentsRequested)
	}
	if csStats.ValueLogRewrite.RecordsCopied != 0 {
		t.Fatalf("expected precomputed CompactStorage coalesce rewrite to abort with 0 copied records, got=%d", csStats.ValueLogRewrite.RecordsCopied)
	}
	if csStats.ValueLogRewritePlan.SegmentsSelected != 0 {
		t.Fatalf("expected final CompactStorage audit after non-reducible abort to report 0 phantom debt, got=%v", csStats.ValueLogRewritePlan.SourceFileIDs)
	}
	for _, p := range []string{seg1, seg2} {
		if _, err := os.Stat(p); err != nil {
			t.Fatalf("expected original segment %s untouched: %v", p, err)
		}
	}
	entries, err := os.ReadDir(filepath.Join(dir, "value_vlog"))
	if err != nil {
		t.Fatalf("ReadDir value_vlog: %v", err)
	}
	if len(entries) != 3 {
		t.Fatalf("expected no leaked temp segments (3 files), got=%d", len(entries))
	}

	// Second pass must skip the exact non-reducible group completely without
	// even attempting to copy or reporting phantom debt.
	csStats2, err := d.CompactStorage(ctx, CompactStorageOptions{
		Mode:                           CompactStorageFull,
		ValueLogRewriteMaxSegmentBytes: 1 << 20,
	})
	if err != nil {
		t.Fatalf("second CompactStorage: %v", err)
	}
	if csStats2.ValueLogRewrite.SourceSegmentsRequested != 0 {
		t.Fatalf("expected second CompactStorage pass not to retry cached non-reducible group, got requested=%d", csStats2.ValueLogRewrite.SourceSegmentsRequested)
	}
	if csStats2.ValueLogRewritePlan.SegmentsSelected != 0 {
		t.Fatalf("expected second CompactStorage pass to skip cached non-reducible group, got=%v", csStats2.ValueLogRewritePlan.SourceFileIDs)
	}
	if csStats2.ValueLogRewrite.RecordsCopied != 0 {
		t.Fatalf("expected second CompactStorage pass RecordsCopied=0, got=%d", csStats2.ValueLogRewrite.RecordsCopied)
	}
}

func TestValueLogRewriteOnline_CoalesceCancelReturnsCanceledErrAndPreservesOriginals(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	vals := make(map[string][]byte, 3)
	for seq := uint32(1); seq <= 3; seq++ {
		val := bytes.Repeat([]byte{byte(0x50 + seq)}, 1024)
		key := fmt.Sprintf("cancel-%d", seq)
		vals[key] = val
		ptrs := appendPointersInNewSegment(t, dir, defaultRewriteLaneID, seq, uint64(5_100_000+seq*10), 1, func(int) []byte { return val })
		b := d.NewBatch().(*Batch)
		if err := b.SetPointer([]byte(key), ptrs[0]); err != nil {
			t.Fatalf("SetPointer(%d): %v", seq, err)
		}
		if err := b.Write(); err != nil {
			t.Fatalf("Write(%d): %v", seq, err)
		}
		closeNoErr(t, b)
	}
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	cancelCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	unreg := registerValueLogRewriteScanRootHook(func(uint64) {
		cancel()
	})
	defer unreg()

	stats, err := d.ValueLogRewriteOnline(cancelCtx, ValueLogRewriteOnlineOptions{
		MinSegmentStaleRatio:          0.30,
		MinSegmentStaleBytes:          1,
		AllowSmallRewriteLaneCoalesce: true,
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled on aborted coalescing rewrite, got err=%v stats=%+v", err, stats)
	}
	if stats.RecordsCopied != 0 {
		t.Fatalf("expected 0 RecordsCopied on canceled coalescing rewrite, got=%d", stats.RecordsCopied)
	}
	entries, err := os.ReadDir(filepath.Join(dir, "value_vlog"))
	if err != nil {
		t.Fatalf("ReadDir value_vlog: %v", err)
	}
	if len(entries) != 3 {
		t.Fatalf("expected no leaked temp segments (3 files), got=%d", len(entries))
	}
	for k, want := range vals {
		got, err := d.Get([]byte(k))
		if err != nil {
			t.Fatalf("Get(%s): %v", k, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("Get(%s) mismatch", k)
		}
	}
}

func TestValueLogRewriteOnline_RequireSegmentCountReductionSkipsMissingPeer(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	val := bytes.Repeat([]byte("s"), 1024)
	ptrs := appendPointersInNewSegment(t, dir, defaultRewriteLaneID, 1, 6_100_000, 1, func(int) []byte { return val })
	b := d.NewBatch().(*Batch)
	if err := b.SetPointer([]byte("solo"), ptrs[0]); err != nil {
		t.Fatalf("SetPointer: %v", err)
	}
	if err := b.Write(); err != nil {
		t.Fatalf("Write: %v", err)
	}
	closeNoErr(t, b)
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	id1 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 1)
	missingID := mustRewriteLaneFileID(t, defaultRewriteLaneID, 99)
	stats, err := d.ValueLogRewriteOnline(ctx, ValueLogRewriteOnlineOptions{
		SourceFileIDs:                []uint32{id1, missingID},
		RequireSegmentCountReduction: true,
	})
	if err != nil {
		t.Fatalf("ValueLogRewriteOnline: %v", err)
	}
	if stats.RecordsCopied != 0 {
		t.Fatalf("expected lone surviving segment skipped with RequireSegmentCountReduction=true, got RecordsCopied=%d", stats.RecordsCopied)
	}
	entries, err := os.ReadDir(filepath.Join(dir, "value_vlog"))
	if err != nil {
		t.Fatalf("ReadDir value_vlog: %v", err)
	}
	if len(entries) != 1 {
		t.Fatalf("expected original segment untouched (1 file), got=%d", len(entries))
	}
}

func TestValueLogRewriteOnline_CoalesceMaxCopiedBytesEarlyStopAbortsPartialRewrite(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	var segSize int64
	for seq := uint32(1); seq <= 3; seq++ {
		n := 4
		if seq == 3 {
			n = 1
		}
		ptrs := appendPointersInNewSegment(t, dir, defaultRewriteLaneID, seq, uint64(7_100_000+seq*100), n, func(i int) []byte {
			return bytes.Repeat([]byte{byte(0x60 + seq*4 + uint32(i))}, 4096)
		})
		b := d.NewBatch().(*Batch)
		for i, p := range ptrs {
			if err := b.SetPointer([]byte(fmt.Sprintf("p-%d-%d", seq, i)), p); err != nil {
				t.Fatalf("SetPointer(%d,%d): %v", seq, i, err)
			}
		}
		if err := b.Write(); err != nil {
			t.Fatalf("Write(%d): %v", seq, err)
		}
		closeNoErr(t, b)
		if seq == 1 {
			fi, err := os.Stat(filepath.Join(dir, "value_vlog", fmt.Sprintf("value-l%d-%06d.log", defaultRewriteLaneID, seq)))
			if err != nil {
				t.Fatalf("Stat seg1: %v", err)
			}
			segSize = fi.Size()
		}
	}
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	id1 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 1)
	id2 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 2)
	// MaxCopiedBytes allows planning/copying at most ~1 segment's worth of
	// records so scanRoot stops early before draining both sources.
	stats, err := d.ValueLogRewriteOnline(ctx, ValueLogRewriteOnlineOptions{
		SourceFileIDs:                []uint32{id1, id2},
		RequireSegmentCountReduction: true,
		MaxCopiedBytes:               segSize / 2,
	})
	if err != nil {
		t.Fatalf("ValueLogRewriteOnline: %v", err)
	}
	if stats.RecordsCopied != 0 {
		t.Fatalf("expected partial MaxCopiedBytes-stopped coalescing pass aborted with 0 copied records, got=%d", stats.RecordsCopied)
	}
	entries, err := os.ReadDir(filepath.Join(dir, "value_vlog"))
	if err != nil {
		t.Fatalf("ReadDir value_vlog: %v", err)
	}
	if len(entries) != 3 {
		t.Fatalf("expected no partial output segment created (3 files), got=%d", len(entries))
	}
}

func TestValueLogRewriteOnline_CoalesceMaxCopiedBytesExactFitPublishes(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	var exactBytes int64
	vals := make(map[string][]byte, 3)
	for seq := uint32(1); seq <= 3; seq++ {
		val := bytes.Repeat([]byte{byte(0x70 + seq)}, 4096)
		key := fmt.Sprintf("exact-%d", seq)
		vals[key] = val
		ptrs := appendPointersInNewSegment(t, dir, defaultRewriteLaneID, seq, uint64(8_100_000+seq*100), 1, func(int) []byte { return val })
		b := d.NewBatch().(*Batch)
		if err := b.SetPointer([]byte(key), ptrs[0]); err != nil {
			t.Fatalf("SetPointer(%d): %v", seq, err)
		}
		if err := b.Write(); err != nil {
			t.Fatalf("Write(%d): %v", seq, err)
		}
		closeNoErr(t, b)
		if seq <= 2 {
			if err := d.RefreshValueLogSet(); err != nil {
				t.Fatalf("RefreshValueLogSet(%d): %v", seq, err)
			}
			recLen, err := d.valueLogRecordLengthForRewrite(ptrs[0])
			if err != nil {
				t.Fatalf("valueLogRecordLengthForRewrite(%d): %v", seq, err)
			}
			exactBytes += int64(recLen)
		}
	}
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	id1 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 1)
	id2 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 2)
	stats, err := d.ValueLogRewriteOnline(ctx, ValueLogRewriteOnlineOptions{
		SourceFileIDs:                []uint32{id1, id2},
		RequireSegmentCountReduction: true,
		MaxCopiedBytes:               exactBytes,
	})
	if err != nil {
		t.Fatalf("ValueLogRewriteOnline(exact fit): %v", err)
	}
	if stats.RecordsCopied != 2 {
		t.Fatalf("expected exact-fit MaxCopiedBytes=%d to publish both records, got RecordsCopied=%d", exactBytes, stats.RecordsCopied)
	}
	for k, want := range vals {
		got, err := d.Get([]byte(k))
		if err != nil {
			t.Fatalf("Get(%s): %v", k, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("Get(%s) mismatch", k)
		}
	}
}

func TestCleanupUnpublishedRewriteWriter_DiscardsPendingWithoutFlushing(t *testing.T) {
	dir := t.TempDir()
	w := newRewriteWriter(dir, defaultRewriteLaneID, 0, 1<<20, nil)
	w.blockCompression = true
	w.blockCodec = valuelog.BlockCodecSnappy
	if _, err := w.appendValue(1, bytes.Repeat([]byte("u"), 4096)); err != nil {
		t.Fatalf("appendValue: %v", err)
	}
	if len(w.pendingBlockRecords) == 0 {
		t.Fatalf("expected pending block record buffered before cleanup")
	}
	if len(w.createdSegments) != 1 {
		t.Fatalf("expected 1 recorded created segment, got=%d", len(w.createdSegments))
	}
	segPath := w.createdSegments[0].path
	if _, err := os.Stat(segPath); err != nil {
		t.Fatalf("expected recorded segment %s to exist before cleanup: %v", segPath, err)
	}
	if err := cleanupUnpublishedRewriteWriter(w); err != nil {
		t.Fatalf("cleanupUnpublishedRewriteWriter: %v", err)
	}
	if w.w != nil {
		t.Fatalf("expected underlying writer closed and cleared")
	}
	if len(w.pendingBlockRecords) != 0 {
		t.Fatalf("expected pending block records discarded without flushing")
	}
	if _, err := os.Stat(segPath); !os.IsNotExist(err) {
		t.Fatalf("expected unpublished segment %s removed, stat err=%v", segPath, err)
	}

	// Verify remove errors are preserved instead of swallowed.
	nonEmptyDir := filepath.Join(dir, "stuck-dir")
	if err := os.MkdirAll(nonEmptyDir, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(nonEmptyDir, "child"), []byte("x"), 0o644); err != nil {
		t.Fatalf("write child: %v", err)
	}
	wErr := &rewriteWriter{
		createdSegments: []rewriteCreatedSegment{{path: nonEmptyDir}},
	}
	if err := cleanupUnpublishedRewriteWriter(wErr); err == nil {
		t.Fatalf("expected cleanupUnpublishedRewriteWriter to preserve remove error for non-empty dir")
	}
}

func TestCleanupUnpublishedRewriteWriter_SkipsReboundPathAndDeduplicates(t *testing.T) {
	dir := t.TempDir()
	prevRemove := removeUnpublishedRewriteSegment
	var removed []string
	removeUnpublishedRewriteSegment = func(p string) error {
		removed = append(removed, p)
		return os.Remove(p)
	}
	defer func() { removeUnpublishedRewriteSegment = prevRemove }()

	// Case 1: createdSegments containing currentPath removes the matching file exactly once.
	wDedup := newRewriteWriter(dir, defaultRewriteLaneID, 0, 1<<20)
	if err := wDedup.rotate(); err != nil {
		t.Fatalf("rotate: %v", err)
	}
	dedupPath := wDedup.currentPath
	removed = nil
	if err := cleanupUnpublishedRewriteWriter(wDedup); err != nil {
		t.Fatalf("cleanupUnpublishedRewriteWriter(dedup): %v", err)
	}
	if len(removed) != 1 || filepath.Clean(removed[0]) != filepath.Clean(dedupPath) {
		t.Fatalf("expected exactly one remove of %s, got=%v", dedupPath, removed)
	}
	if _, err := os.Stat(dedupPath); !os.IsNotExist(err) {
		t.Fatalf("expected %s removed, stat err=%v", dedupPath, err)
	}

	// Case 2: rebound createdSegment pathname survives cleanup and returns conflict + recovery required.
	wRebound := newRewriteWriter(dir, defaultRewriteLaneID, 1, 1<<20)
	if err := wRebound.rotate(); err != nil {
		t.Fatalf("rotate rebound: %v", err)
	}
	reboundPath := wRebound.currentPath
	// Close the writer handle before replacing the path so the test also works on Windows;
	// rename (rather than remove) so the original inode cannot be reused by the replacement.
	if err := wRebound.w.Close(); err != nil {
		t.Fatalf("close rebound writer: %v", err)
	}
	wRebound.w = nil
	replacementData := []byte("replacement-must-survive")
	if err := os.Rename(reboundPath, reboundPath+".orig"); err != nil {
		t.Fatalf("rename original: %v", err)
	}
	if err := os.WriteFile(reboundPath, replacementData, 0o644); err != nil {
		t.Fatalf("write replacement: %v", err)
	}
	removed = nil
	err := cleanupUnpublishedRewriteWriter(wRebound)
	if !errors.Is(err, rootpublication.ErrResourceConflict) || !errors.Is(err, ErrRecoveryRequired) {
		t.Fatalf("expected ErrResourceConflict + ErrRecoveryRequired on rebound created segment, got=%v", err)
	}
	if len(removed) != 0 {
		t.Fatalf("expected rebound path not passed to remove, got=%v", removed)
	}
	got, readErr := os.ReadFile(reboundPath)
	if readErr != nil || !bytes.Equal(got, replacementData) {
		t.Fatalf("expected replacement file to survive intact, got=%q err=%v", got, readErr)
	}

	// Case 3: rotation fails before noteCreatedSegment AND currentPath is rebound while writer fd is open ->
	// cleanup captures identity from open writer handle before closing and preserves the replacement.
	if runtime.GOOS == "windows" {
		t.Skip("POSIX unlink-while-open cannot be simulated on Windows while writer handle is open")
	}
	injectedErr := errors.New("injected StableIdentity failure")
	prevStable := rewriteWriterStableIdentity
	calls := 0
	rewriteWriterStableIdentity = func(w *valuelog.Writer) (rootpublication.StableIdentity, error) {
		calls++
		if calls == 2 {
			return rootpublication.StableIdentity{}, injectedErr
		}
		return w.StableIdentity()
	}
	defer func() { rewriteWriterStableIdentity = prevStable }()

	wRotRebound := newRewriteWriter(dir, defaultRewriteLaneID, 2, 1<<20)
	if err := wRotRebound.rotate(); err != nil {
		t.Fatalf("first rotate: %v", err)
	}
	firstPath := wRotRebound.currentPath
	if err := wRotRebound.rotate(); !errors.Is(err, injectedErr) {
		t.Fatalf("second rotate expected injected error, got=%v", err)
	}
	secondPath := wRotRebound.currentPath
	replacement2 := []byte("rotated-replacement-must-survive")
	if err := os.Remove(secondPath); err != nil {
		t.Fatalf("remove rotated original: %v", err)
	}
	if err := os.WriteFile(secondPath, replacement2, 0o644); err != nil {
		t.Fatalf("write rotated replacement: %v", err)
	}
	removed = nil
	err = cleanupUnpublishedRewriteWriter(wRotRebound)
	if !errors.Is(err, rootpublication.ErrResourceConflict) || !errors.Is(err, ErrRecoveryRequired) {
		t.Fatalf("expected ErrResourceConflict + ErrRecoveryRequired on rebound unrecorded currentPath, got=%v", err)
	}
	if len(removed) != 1 || filepath.Clean(removed[0]) != filepath.Clean(firstPath) {
		t.Fatalf("expected only %s removed (not rebound %s), got=%v", firstPath, secondPath, removed)
	}
	got2, readErr := os.ReadFile(secondPath)
	if readErr != nil || !bytes.Equal(got2, replacement2) {
		t.Fatalf("expected rotated replacement file to survive intact, got=%q err=%v", got2, readErr)
	}
}

func TestValueLogRewriteOnline_UnrestrictedLocalRequireSegmentCountReduction(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	vals := make(map[string][]byte, 2)
	var expectedRequestedBytes int64
	var wantIDs []uint32
	for seq := uint32(1); seq <= 2; seq++ {
		val := bytes.Repeat([]byte{byte(0x80 + seq)}, 2048)
		key := fmt.Sprintf("unres-%d", seq)
		vals[key] = val
		ptrs := appendPointersInNewSegment(t, dir, defaultRewriteLaneID, seq, uint64(9_100_000+seq*10), 1, func(int) []byte { return val })
		segPath := filepath.Join(dir, "value_vlog", fmt.Sprintf("value-l%d-%06d.log", defaultRewriteLaneID, seq))
		fi, err := os.Stat(segPath)
		if err != nil {
			t.Fatalf("Stat(%s): %v", segPath, err)
		}
		expectedRequestedBytes += fi.Size()
		wantIDs = append(wantIDs, mustRewriteLaneFileID(t, defaultRewriteLaneID, seq))
		b := d.NewBatch().(*Batch)
		if err := b.SetPointer([]byte(key), ptrs[0]); err != nil {
			t.Fatalf("SetPointer(%d): %v", seq, err)
		}
		if err := b.Write(); err != nil {
			t.Fatalf("Write(%d): %v", seq, err)
		}
		closeNoErr(t, b)
	}
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	stats, err := d.ValueLogRewriteOnline(ctx, ValueLogRewriteOnlineOptions{
		RequireSegmentCountReduction: true,
	})
	if err != nil {
		t.Fatalf("ValueLogRewriteOnline(unrestricted local): %v", err)
	}
	if stats.RecordsCopied != 2 {
		t.Fatalf("expected unrestricted local rewrite with 2 small segments to consolidate both records, got RecordsCopied=%d", stats.RecordsCopied)
	}
	if stats.SourceSegmentsRequested != 2 {
		t.Fatalf("expected SourceSegmentsRequested=2, got=%d", stats.SourceSegmentsRequested)
	}
	if stats.SourceBytesRequested != expectedRequestedBytes {
		t.Fatalf("expected SourceBytesRequested=%d, got=%d", expectedRequestedBytes, stats.SourceBytesRequested)
	}
	if stats.SourceSegmentsStillReferenced != 0 || stats.SourceBytesStillReferenced != 0 || len(stats.SourceFileIDsStillReferenced) != 0 {
		t.Fatalf("expected 0 still-referenced source accounting, got segs=%d bytes=%d ids=%v", stats.SourceSegmentsStillReferenced, stats.SourceBytesStillReferenced, stats.SourceFileIDsStillReferenced)
	}
	if stats.SourceSegmentsUnreferenced != 2 || stats.SourceBytesUnreferenced != expectedRequestedBytes {
		t.Fatalf("expected SourceSegmentsUnreferenced=2 and SourceBytesUnreferenced=%d, got segs=%d bytes=%d", expectedRequestedBytes, stats.SourceSegmentsUnreferenced, stats.SourceBytesUnreferenced)
	}
	if !slices.Equal(stats.SourceFileIDsUnreferenced, wantIDs) {
		t.Fatalf("expected SourceFileIDsUnreferenced=%v, got=%v", wantIDs, stats.SourceFileIDsUnreferenced)
	}
	for k, want := range vals {
		got, err := d.Get([]byte(k))
		if err != nil {
			t.Fatalf("Get(%s): %v", k, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("Get(%s) mismatch", k)
		}
	}
}

func TestValueLogRewriteOnline_ExplicitRequireSegmentCountReductionCachesNonReduciblePair(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d, err := Open(Options{
		Dir:      dir,
		ValueLog: ValueLogOptions{Compression: ValueLogCompressionBlock, BlockCodec: ValueLogBlockZSTD},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	rawVal1 := bytes.Repeat([]byte("M"), 1<<20)
	rawVal2 := bytes.Repeat([]byte("N"), 1<<20)
	rawVal3 := bytes.Repeat([]byte("O"), 1024)
	writeCompressedLane253 := func(seq uint32, rid uint64, val []byte) page.ValuePtr {
		walDir := filepath.Join(dir, "value_vlog")
		if err := os.MkdirAll(walDir, 0o755); err != nil {
			t.Fatalf("mkdir value_vlog: %v", err)
		}
		fileID := mustRewriteLaneFileID(t, defaultRewriteLaneID, seq)
		segPath := filepath.Join(walDir, fmt.Sprintf("value-l%d-%06d.log", defaultRewriteLaneID, seq))
		w, err := valuelog.NewWriter(segPath, fileID)
		if err != nil {
			t.Fatalf("NewWriter(%d): %v", seq, err)
		}
		w.SetBlockCompression(valuelog.BlockCodecZSTD, true)
		ptrs, err := w.AppendFrame(0, nil, []valuelog.Record{{RID: rid, Value: val}})
		if err != nil {
			_ = w.Close()
			t.Fatalf("AppendFrame(%d): %v", seq, err)
		}
		if err := w.Sync(); err != nil {
			_ = w.Close()
			t.Fatalf("Sync(%d): %v", seq, err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("Close(%d): %v", seq, err)
		}
		registerTestValueLogProducer(t, dir, segPath, fileID)
		return ptrs[0]
	}
	p1 := writeCompressedLane253(1, 10_100_001, rawVal1)
	p2 := writeCompressedLane253(2, 10_200_001, rawVal2)
	p3 := appendPointersInNewSegment(t, dir, defaultRewriteLaneID, 3, 10_300_001, 1, func(int) []byte { return rawVal3 })
	for _, kv := range []struct {
		k string
		p page.ValuePtr
	}{
		{"ec1", p1},
		{"ec2", p2},
		{"ec3", p3[0]},
	} {
		b := d.NewBatch().(*Batch)
		if err := b.SetPointer([]byte(kv.k), kv.p); err != nil {
			t.Fatalf("SetPointer(%s): %v", kv.k, err)
		}
		if err := b.Write(); err != nil {
			t.Fatalf("Write(%s): %v", kv.k, err)
		}
		closeNoErr(t, b)
	}
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	id1 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 1)
	id2 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 2)
	stats, err := d.ValueLogRewriteOnline(ctx, ValueLogRewriteOnlineOptions{
		SourceFileIDs:                []uint32{id1, id2},
		MaxSegmentBytes:              1 << 20,
		RequireSegmentCountReduction: true,
	})
	if err != nil {
		t.Fatalf("ValueLogRewriteOnline(explicit non-reducible): %v", err)
	}
	if stats.RecordsCopied != 0 {
		t.Fatalf("expected 0 RecordsCopied, got=%d", stats.RecordsCopied)
	}
	if !stats.SegmentCountReductionAborted {
		t.Fatalf("expected SegmentCountReductionAborted=true on non-reducing abort")
	}
	if stats.DiscardedValueBytesCopied <= 0 || stats.DiscardedValueBytesCopied >= 64<<10 {
		t.Fatalf("expected DiscardedValueBytesCopied to reflect encoded source bytes (0 < x < 64KiB, not 2MiB decoded), got=%d", stats.DiscardedValueBytesCopied)
	}

	// Second call hits the skip cache and must still report
	// SegmentCountReductionAborted=true with zero discarded copy work so
	// caching callers treat it as a rejected coalescing group rather than
	// penalizing individual segments as no_progress.
	statsCached, err := d.ValueLogRewriteOnline(ctx, ValueLogRewriteOnlineOptions{
		SourceFileIDs:                []uint32{id1, id2},
		MaxSegmentBytes:              1 << 20,
		RequireSegmentCountReduction: true,
	})
	if err != nil {
		t.Fatalf("ValueLogRewriteOnline(skip-cache hit): %v", err)
	}
	if statsCached.RecordsCopied != 0 || !statsCached.SegmentCountReductionAborted || statsCached.DiscardedValueBytesCopied != 0 {
		t.Fatalf("expected skip-cache hit to report RecordsCopied=0, SegmentCountReductionAborted=true, DiscardedValueBytesCopied=0; got=%+v", statsCached)
	}

	plan, err := d.ValueLogRewritePlan(ctx, ValueLogRewriteOnlineOptions{
		MaxSegmentBytes:               1 << 20,
		MinSegmentStaleRatio:          0.30,
		MinSegmentStaleBytes:          1,
		AllowSmallRewriteLaneCoalesce: true,
	})
	if err != nil {
		t.Fatalf("ValueLogRewritePlan(after explicit abort): %v", err)
	}
	if plan.SegmentsSelected != 0 {
		t.Fatalf("expected subsequent plan to skip cached explicit non-reducible pair, got=%v", plan.SourceFileIDs)
	}
}

func TestValueLogRewriteOnline_RequireSegmentCountReductionRejectsSourceChunks(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	_, err = d.ValueLogRewriteOnline(ctx, ValueLogRewriteOnlineOptions{
		SourceChunks:                 []ValueLogRewritePlanChunk{{FileID: mustRewriteLaneFileID(t, defaultRewriteLaneID, 1), ChunkOffset: 0}},
		RequireSegmentCountReduction: true,
	})
	if err == nil {
		t.Fatalf("expected error when RequireSegmentCountReduction is combined with SourceChunks")
	}
}

func TestValueLogRewriteOnline_DeferredCoalesceCancelBetweenBatchCommits(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	vals := make(map[string][]byte, 4)
	for seq := uint32(1); seq <= 2; seq++ {
		ptrs := appendPointersInNewSegment(t, dir, defaultRewriteLaneID, seq, uint64(11_100_000+seq*10), 2, func(i int) []byte {
			return bytes.Repeat([]byte{byte(0x90 + seq*2 + uint32(i))}, 1024)
		})
		b := d.NewBatch().(*Batch)
		for i, p := range ptrs {
			key := fmt.Sprintf("cb-%d-%d", seq, i)
			vals[key] = bytes.Repeat([]byte{byte(0x90 + seq*2 + uint32(i))}, 1024)
			if err := b.SetPointer([]byte(key), p); err != nil {
				t.Fatalf("SetPointer(%s): %v", key, err)
			}
		}
		if err := b.Write(); err != nil {
			t.Fatalf("Write(%d): %v", seq, err)
		}
		closeNoErr(t, b)
	}
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	cancelCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	batchesCommitted := 0
	unreg := registerValueLogRewriteDeferredBatchHook(func(batchIndex int) {
		batchesCommitted++
		if batchIndex == 0 {
			cancel()
		}
	})
	defer unreg()

	id1 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 1)
	id2 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 2)
	_, err = d.ValueLogRewriteOnline(cancelCtx, ValueLogRewriteOnlineOptions{
		SourceFileIDs:                []uint32{id1, id2},
		RequireSegmentCountReduction: true,
		BatchSize:                    1,
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled after first deferred batch commit, got=%v", err)
	}
	if batchesCommitted != 1 {
		t.Fatalf("expected commit loop to stop after first batch, got=%d commits", batchesCommitted)
	}
	for k, want := range vals {
		got, err := d.Get([]byte(k))
		if err != nil {
			t.Fatalf("Get(%s): %v", k, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("Get(%s) mismatch", k)
		}
	}
}

func TestValueLogRewriteOnline_DeferredCoalesceSwapCapAbortsCleanly(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	vals := make(map[string][]byte, 4)
	for seq := uint32(1); seq <= 3; seq++ {
		n := 2
		if seq == 3 {
			n = 1
		}
		ptrs := appendPointersInNewSegment(t, dir, defaultRewriteLaneID, seq, uint64(12_100_000+seq*10), n, func(i int) []byte {
			return bytes.Repeat([]byte{byte(0xA0 + seq*4 + uint32(i))}, 1024)
		})
		b := d.NewBatch().(*Batch)
		for i, p := range ptrs {
			key := fmt.Sprintf("cap-%d-%d", seq, i)
			vals[key] = bytes.Repeat([]byte{byte(0xA0 + seq*4 + uint32(i))}, 1024)
			if err := b.SetPointer([]byte(key), p); err != nil {
				t.Fatalf("SetPointer(%s): %v", key, err)
			}
		}
		if err := b.Write(); err != nil {
			t.Fatalf("Write(%d): %v", seq, err)
		}
		closeNoErr(t, b)
	}
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	prevMaxCount := deferredRewriteSwapMaxCount
	deferredRewriteSwapMaxCount = 2
	defer func() { deferredRewriteSwapMaxCount = prevMaxCount }()

	// Explicit RequireSegmentCountReduction returns errDeferredRewriteSwapCapExceeded
	// without publishing or leaking temp segments.
	id1 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 1)
	id2 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 2)
	stats, err := d.ValueLogRewriteOnline(ctx, ValueLogRewriteOnlineOptions{
		SourceFileIDs:                []uint32{id1, id2},
		RequireSegmentCountReduction: true,
		BatchSize:                    1,
	})
	if err != ErrDeferredRewriteSwapCapExceeded {
		t.Fatalf("expected bare ErrDeferredRewriteSwapCapExceeded sentinel (unwrapped when cleanup succeeds), got err=%T:%v stats=%+v", err, err, stats)
	}
	if stats.RecordsCopied != 0 {
		t.Fatalf("expected 0 RecordsCopied on cap abort, got=%d", stats.RecordsCopied)
	}
	entries, err := os.ReadDir(filepath.Join(dir, "value_vlog"))
	if err != nil {
		t.Fatalf("ReadDir value_vlog: %v", err)
	}
	if len(entries) != 3 {
		t.Fatalf("expected no leaked temp segments (3 files), got=%d", len(entries))
	}

	// Explicit cap abort must also cache [id1, id2] so executing that exact
	// batch again returns an immediate no-op without copying.
	repeatStats, err := d.ValueLogRewriteOnline(ctx, ValueLogRewriteOnlineOptions{
		SourceFileIDs:                []uint32{id1, id2},
		RequireSegmentCountReduction: true,
		BatchSize:                    1,
	})
	if err != nil {
		t.Fatalf("expected cached explicit cap-abort pair to short-circuit cleanly, got=%v", err)
	}
	if repeatStats.RecordsCopied != 0 {
		t.Fatalf("expected 0 RecordsCopied on cached explicit pair, got=%d", repeatStats.RecordsCopied)
	}

	// Automatic CoalesceOnly selection must preserve cleanup errors even when
	// suppressing ErrDeferredRewriteSwapCapExceeded.
	var removeErr = errors.New("injected unpublished remove failure")
	prevRemove := removeUnpublishedRewriteSegment
	removeUnpublishedRewriteSegment = func(string) error { return removeErr }
	d.rewriteCoalesceSkipMu.Lock()
	d.rewriteCoalesceSkipGroups = nil
	d.rewriteCoalesceSkipMu.Unlock()
	autoErrStats, autoErr := d.ValueLogRewriteOnline(ctx, ValueLogRewriteOnlineOptions{
		MinSegmentStaleRatio:          0.30,
		MinSegmentStaleBytes:          1,
		AllowSmallRewriteLaneCoalesce: true,
		BatchSize:                     1,
	})
	removeUnpublishedRewriteSegment = prevRemove
	// Remove any temp file left behind by the injected remove failure.
	if afterEntries, readErr := os.ReadDir(filepath.Join(dir, "value_vlog")); readErr == nil {
		for _, e := range afterEntries {
			name := e.Name()
			if name != "value-l253-000001.log" && name != "value-l253-000002.log" && name != "value-l253-000003.log" {
				_ = os.Remove(filepath.Join(dir, "value_vlog", name))
			}
		}
	}
	if !errors.Is(autoErr, removeErr) {
		t.Fatalf("expected automatic swap-cap abort to return cleanup remove error, got=%v", autoErr)
	}
	if errors.Is(autoErr, ErrDeferredRewriteSwapCapExceeded) {
		t.Fatalf("expected ErrDeferredRewriteSwapCapExceeded suppressed on automatic abort, got=%v", autoErr)
	}
	if autoErrStats.RecordsCopied != 0 {
		t.Fatalf("expected 0 RecordsCopied on automatic cap abort, got=%d", autoErrStats.RecordsCopied)
	}
	if !autoErrStats.SegmentCountReductionAborted {
		t.Fatalf("expected SegmentCountReductionAborted=true on automatic cap abort")
	}

	// Clean (no injected remove error) uncached automatic swap-cap abort
	// suppresses the sentinel while reporting SegmentCountReductionAborted=true.
	d.rewriteCoalesceSkipMu.Lock()
	d.rewriteCoalesceSkipGroups = nil
	d.rewriteCoalesceSkipMu.Unlock()
	cleanAbortStats, err := d.ValueLogRewriteOnline(ctx, ValueLogRewriteOnlineOptions{
		MinSegmentStaleRatio:          0.30,
		MinSegmentStaleBytes:          1,
		AllowSmallRewriteLaneCoalesce: true,
		BatchSize:                     1,
	})
	if err != nil {
		t.Fatalf("expected clean automatic coalesce cap abort nil err, got=%v", err)
	}
	if !cleanAbortStats.SegmentCountReductionAborted {
		t.Fatalf("expected SegmentCountReductionAborted=true on clean automatic swap-cap abort")
	}
	if cleanAbortStats.RecordsCopied != 0 {
		t.Fatalf("expected 0 RecordsCopied on clean automatic swap-cap abort, got=%d", cleanAbortStats.RecordsCopied)
	}

	// Automatic CoalesceOnly selection returns clean no-op and caches the
	// skipped group so subsequent passes do not retry indefinitely.
	autoStats, err := d.ValueLogRewriteOnline(ctx, ValueLogRewriteOnlineOptions{
		MinSegmentStaleRatio:          0.30,
		MinSegmentStaleBytes:          1,
		AllowSmallRewriteLaneCoalesce: true,
		BatchSize:                     1,
	})
	if err != nil {
		t.Fatalf("automatic coalesce cap abort expected nil err, got=%v", err)
	}
	if autoStats.RecordsCopied != 0 {
		t.Fatalf("expected 0 RecordsCopied on automatic cap abort, got=%d", autoStats.RecordsCopied)
	}
	for k, want := range vals {
		got, err := d.Get([]byte(k))
		if err != nil {
			t.Fatalf("Get(%s): %v", k, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("Get(%s) mismatch", k)
		}
	}
}

func TestValueLogRewriteOnline_UnrestrictedLocalNonReducibleCachesAndSkipsPass2(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d, err := Open(Options{
		Dir:      dir,
		ValueLog: ValueLogOptions{Compression: ValueLogCompressionBlock, BlockCodec: ValueLogBlockZSTD},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	rawVal1 := bytes.Repeat([]byte("P"), 1<<20)
	rawVal2 := bytes.Repeat([]byte("Q"), 1<<20)
	writeCompressedLane253 := func(seq uint32, rid uint64, val []byte) page.ValuePtr {
		walDir := filepath.Join(dir, "value_vlog")
		if err := os.MkdirAll(walDir, 0o755); err != nil {
			t.Fatalf("mkdir value_vlog: %v", err)
		}
		fileID := mustRewriteLaneFileID(t, defaultRewriteLaneID, seq)
		segPath := filepath.Join(walDir, fmt.Sprintf("value-l%d-%06d.log", defaultRewriteLaneID, seq))
		w, err := valuelog.NewWriter(segPath, fileID)
		if err != nil {
			t.Fatalf("NewWriter(%d): %v", seq, err)
		}
		w.SetBlockCompression(valuelog.BlockCodecZSTD, true)
		ptrs, err := w.AppendFrame(0, nil, []valuelog.Record{{RID: rid, Value: val}})
		if err != nil {
			_ = w.Close()
			t.Fatalf("AppendFrame(%d): %v", seq, err)
		}
		if err := w.Sync(); err != nil {
			_ = w.Close()
			t.Fatalf("Sync(%d): %v", seq, err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("Close(%d): %v", seq, err)
		}
		registerTestValueLogProducer(t, dir, segPath, fileID)
		return ptrs[0]
	}
	p1 := writeCompressedLane253(1, 13_100_001, rawVal1)
	p2 := writeCompressedLane253(2, 13_200_001, rawVal2)
	for _, kv := range []struct {
		k string
		p page.ValuePtr
	}{
		{"u1", p1},
		{"u2", p2},
	} {
		b := d.NewBatch().(*Batch)
		if err := b.SetPointer([]byte(kv.k), kv.p); err != nil {
			t.Fatalf("SetPointer(%s): %v", kv.k, err)
		}
		if err := b.Write(); err != nil {
			t.Fatalf("Write(%s): %v", kv.k, err)
		}
		closeNoErr(t, b)
	}
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	opts := ValueLogRewriteOnlineOptions{
		MaxSegmentBytes:              1 << 20,
		RequireSegmentCountReduction: true,
	}
	stats1, err := d.ValueLogRewriteOnline(ctx, opts)
	if err != nil {
		t.Fatalf("pass 1 ValueLogRewriteOnline: %v", err)
	}
	if stats1.RecordsCopied != 0 {
		t.Fatalf("pass 1 expected 0 RecordsCopied, got=%d", stats1.RecordsCopied)
	}
	if len(d.snapshotRewriteCoalesceSkipGroups()) != 1 {
		t.Fatalf("expected non-reducible unrestricted local group cached after pass 1")
	}

	// Pass 2 must short-circuit via the skip cache before entering scanRoot.
	scanCalled := false
	unreg := registerValueLogRewriteScanRootHook(func(uint64) {
		scanCalled = true
	})
	defer unreg()
	stats2, err := d.ValueLogRewriteOnline(ctx, opts)
	if err != nil {
		t.Fatalf("pass 2 ValueLogRewriteOnline: %v", err)
	}
	if stats2.RecordsCopied != 0 {
		t.Fatalf("pass 2 expected 0 RecordsCopied, got=%d", stats2.RecordsCopied)
	}
	if scanCalled {
		t.Fatalf("pass 2 expected skip-cache short-circuit before scanning/copying")
	}
}

func TestValueLogRewriteOnline_DeferredCoalesceSkipsWhenOneExistingSourceUnreferenced(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	liveVal := bytes.Repeat([]byte("L"), 2048)
	ptrs1 := appendPointersInNewSegment(t, dir, defaultRewriteLaneID, 1, 14_100_000, 1, func(int) []byte { return liveVal })
	// Segment 2 exists on disk and is registered in the manager, but no live
	// key references it (fully dead — GC can reclaim it without copying).
	_ = appendPointersInNewSegment(t, dir, defaultRewriteLaneID, 2, 14_200_000, 1, func(int) []byte {
		return bytes.Repeat([]byte("D"), 2048)
	})
	b := d.NewBatch().(*Batch)
	if err := b.SetPointer([]byte("only-live"), ptrs1[0]); err != nil {
		t.Fatalf("SetPointer: %v", err)
	}
	if err := b.Write(); err != nil {
		t.Fatalf("Write: %v", err)
	}
	closeNoErr(t, b)
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	id1 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 1)
	id2 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 2)
	stats, err := d.ValueLogRewriteOnline(ctx, ValueLogRewriteOnlineOptions{
		SourceFileIDs:                []uint32{id1, id2},
		RequireSegmentCountReduction: true,
	})
	if err != nil {
		t.Fatalf("ValueLogRewriteOnline: %v", err)
	}
	if stats.RecordsCopied != 0 {
		t.Fatalf("expected rewrite aborted when only 1 of 2 existing sources contributes live swaps, got RecordsCopied=%d", stats.RecordsCopied)
	}
	entries, err := os.ReadDir(filepath.Join(dir, "value_vlog"))
	if err != nil {
		t.Fatalf("ReadDir value_vlog: %v", err)
	}
	if len(entries) != 2 {
		t.Fatalf("expected no temp output segment created (2 files), got=%d", len(entries))
	}
	if got := len(d.snapshotRewriteCoalesceSkipGroups()); got != 0 {
		t.Fatalf("expected dead-peer abort not cached as non-reducible group, got=%d entries", got)
	}
	got, err := d.Get([]byte("only-live"))
	if err != nil {
		t.Fatalf("Get(only-live): %v", err)
	}
	if !bytes.Equal(got, liveVal) {
		t.Fatalf("Get(only-live) mismatch")
	}
}

func TestValueLogRewriteOnline_MixedCoalesceSkipsWhenStalePeerHasNoLiveSwaps(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	// Segment 1 (CoalesceOnly peer) has 1 live record; segment 2 (formerly
	// stale peer) exists on disk with 0 live references.
	liveVal := bytes.Repeat([]byte("C"), 2048)
	ptrs1 := appendPointersInNewSegment(t, dir, defaultRewriteLaneID, 1, 15_100_000, 1, func(int) []byte { return liveVal })
	_ = appendPointersInNewSegment(t, dir, defaultRewriteLaneID, 2, 15_200_000, 1, func(int) []byte {
		return bytes.Repeat([]byte("S"), 2048)
	})
	b := d.NewBatch().(*Batch)
	if err := b.SetPointer([]byte("mixed-live"), ptrs1[0]); err != nil {
		t.Fatalf("SetPointer: %v", err)
	}
	if err := b.Write(); err != nil {
		t.Fatalf("Write: %v", err)
	}
	closeNoErr(t, b)
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	id1 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 1)
	id2 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 2)
	stats, err := d.ValueLogRewriteOnline(ctx, ValueLogRewriteOnlineOptions{
		SourceFileIDs:                      []uint32{id1, id2},
		RequireMultipleContributingSources: true,
	})
	if err != nil {
		t.Fatalf("ValueLogRewriteOnline: %v", err)
	}
	if !stats.SegmentCountReductionAborted {
		t.Fatalf("expected SegmentCountReductionAborted=true when stale peer contributes 0 live swaps")
	}
	if stats.RecordsCopied != 0 {
		t.Fatalf("expected 0 RecordsCopied when stale peer contributes 0 live swaps, got=%d", stats.RecordsCopied)
	}
	entries, err := os.ReadDir(filepath.Join(dir, "value_vlog"))
	if err != nil {
		t.Fatalf("ReadDir value_vlog: %v", err)
	}
	if len(entries) != 2 {
		t.Fatalf("expected no temp segment created (2 files), got=%d", len(entries))
	}
	got, err := d.Get([]byte("mixed-live"))
	if err != nil {
		t.Fatalf("Get(mixed-live): %v", err)
	}
	if !bytes.Equal(got, liveVal) {
		t.Fatalf("Get(mixed-live) mismatch")
	}
}

func TestValueLogRewriteOnline_MixedCoalesceSkipsMissingStalePeer(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	liveVal := bytes.Repeat([]byte("M"), 2048)
	ptrs1 := appendPointersInNewSegment(t, dir, defaultRewriteLaneID, 1, 16_100_000, 1, func(int) []byte { return liveVal })
	b := d.NewBatch().(*Batch)
	if err := b.SetPointer([]byte("mixed-missing"), ptrs1[0]); err != nil {
		t.Fatalf("SetPointer: %v", err)
	}
	if err := b.Write(); err != nil {
		t.Fatalf("Write: %v", err)
	}
	closeNoErr(t, b)
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	// Only CoalesceOnly segment 1 survives; stale peer 99 is physically absent.
	id1 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 1)
	missingStaleID := mustRewriteLaneFileID(t, defaultRewriteLaneID, 99)
	stats, err := d.ValueLogRewriteOnline(ctx, ValueLogRewriteOnlineOptions{
		SourceFileIDs:                      []uint32{id1, missingStaleID},
		RequireMultipleContributingSources: true,
	})
	if err != nil {
		t.Fatalf("ValueLogRewriteOnline: %v", err)
	}
	if !stats.SegmentCountReductionAborted {
		t.Fatalf("expected SegmentCountReductionAborted=true when stale peer file is missing")
	}
	if stats.RecordsCopied != 0 {
		t.Fatalf("expected 0 RecordsCopied when only CoalesceOnly segment survives, got=%d", stats.RecordsCopied)
	}
	entries, err := os.ReadDir(filepath.Join(dir, "value_vlog"))
	if err != nil {
		t.Fatalf("ReadDir value_vlog: %v", err)
	}
	if len(entries) != 1 {
		t.Fatalf("expected lone CoalesceOnly segment untouched (1 file), got=%d", len(entries))
	}
}

func TestValueLogRewriteOnline_UnrelatedStaleExcludesCoalesceAdditions(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	// Lane 0 segment 1: 2 records, only 1 referenced (50% stale unrelated producer work).
	staleLiveVal := bytes.Repeat([]byte("U"), 8192)
	ptrs0 := appendPointersInNewSegment(t, dir, 0, 1, 17_000_000, 2, func(i int) []byte {
		if i == 0 {
			return staleLiveVal
		}
		return bytes.Repeat([]byte("D"), 8192)
	})
	// Lane 253 segments 1 & 2: two small fully-live rewrite-lane peers.
	peerVal1 := bytes.Repeat([]byte("P"), 4096)
	peerVal2 := bytes.Repeat([]byte("Q"), 4096)
	ptrs1 := appendPointersInNewSegment(t, dir, defaultRewriteLaneID, 1, 17_100_000, 1, func(int) []byte { return peerVal1 })
	ptrs2 := appendPointersInNewSegment(t, dir, defaultRewriteLaneID, 2, 17_200_000, 1, func(int) []byte { return peerVal2 })

	b := d.NewBatch().(*Batch)
	if err := b.SetPointer([]byte("unrelated-stale-live"), ptrs0[0]); err != nil {
		t.Fatalf("SetPointer(0): %v", err)
	}
	if err := b.SetPointer([]byte("peer-1"), ptrs1[0]); err != nil {
		t.Fatalf("SetPointer(1): %v", err)
	}
	if err := b.SetPointer([]byte("peer-2"), ptrs2[0]); err != nil {
		t.Fatalf("SetPointer(2): %v", err)
	}
	if err := b.Write(); err != nil {
		t.Fatalf("Write: %v", err)
	}
	closeNoErr(t, b)
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	id0 := mustRewriteLaneFileID(t, 0, 1)
	id1 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 1)
	id2 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 2)
	set := d.valueLogManager.CurrentSetNoRefresh()
	defer func() { _ = d.valueLogManager.Release(set) }()
	files := set.Files
	active := map[uint32]struct{}{}
	live := map[uint32]int64{
		id0: fileSize(files[id0]) / 2,
		id1: fileSize(files[id1]),
		id2: fileSize(files[id2]),
	}
	sel, selStats, err := selectRewriteSourceSegmentsWithStatsForCodecWithSizes(
		ctx,
		ValueLogRewriteOnlineOptions{
			AllowSmallRewriteLaneCoalesce: true,
			MinSegmentStaleRatio:          0.25,
			MinSegmentStaleBytes:          1,
			MaxSegmentBytes:               1 << 20,
			coalesceTargetSegmentBytes:    1 << 20,
			reservedRewriteLanes:          d.valueLogManager.ReservedRewriteLanes(),
		},
		files,
		active,
		live,
		false,
		map[uint32]int64{
			id0: fileSize(files[id0]),
			id1: fileSize(files[id1]),
			id2: fileSize(files[id2]),
		},
	)
	if err != nil {
		t.Fatalf("selectRewriteSourceSegments: %v", err)
	}
	if _, ok := sel[id0]; !ok {
		t.Fatalf("expected unrelated stale segment %d selected, got=%v", id0, sel)
	}
	if _, ok := sel[id1]; ok {
		t.Fatalf("expected coalesce peer %d excluded when unrelated stale work is selected, got=%v", id1, sel)
	}
	if _, ok := sel[id2]; ok {
		t.Fatalf("expected coalesce peer %d excluded when unrelated stale work is selected, got=%v", id2, sel)
	}
	if len(selStats.coalesceOnlyIDs) != 0 {
		t.Fatalf("expected no CoalesceOnly additions mixed with unrelated stale work, got=%v", selStats.coalesceOnlyIDs)
	}
}

func TestValueLogRewriteOnline_MixedCoalesceIgnoresUnrelatedStaleContributor(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	// A (lane 253, seq 1): stale peer on disk with 0 live references.
	// B (lane 253, seq 2): CoalesceOnly peer with 1 live reference.
	// C (lane 0, seq 1): unrelated stale segment with 1 live reference.
	_ = appendPointersInNewSegment(t, dir, defaultRewriteLaneID, 1, 18_100_000, 1, func(int) []byte {
		return bytes.Repeat([]byte("A"), 2048)
	})
	valB := bytes.Repeat([]byte("B"), 2048)
	valC := bytes.Repeat([]byte("C"), 2048)
	ptrsB := appendPointersInNewSegment(t, dir, defaultRewriteLaneID, 2, 18_200_000, 1, func(int) []byte { return valB })
	ptrsC := appendPointersInNewSegment(t, dir, 0, 1, 18_300_000, 1, func(int) []byte { return valC })

	b := d.NewBatch().(*Batch)
	if err := b.SetPointer([]byte("peer-b"), ptrsB[0]); err != nil {
		t.Fatalf("SetPointer(B): %v", err)
	}
	if err := b.SetPointer([]byte("unrelated-c"), ptrsC[0]); err != nil {
		t.Fatalf("SetPointer(C): %v", err)
	}
	if err := b.Write(); err != nil {
		t.Fatalf("Write: %v", err)
	}
	closeNoErr(t, b)
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	idA := mustRewriteLaneFileID(t, defaultRewriteLaneID, 1)
	idB := mustRewriteLaneFileID(t, defaultRewriteLaneID, 2)
	idC := mustRewriteLaneFileID(t, 0, 1)
	stats, err := d.ValueLogRewriteOnline(ctx, ValueLogRewriteOnlineOptions{
		SourceFileIDs:                      []uint32{idA, idB, idC},
		RequireMultipleContributingSources: true,
		RequiredContributingPeerIDs:        []uint32{idA, idB},
	})
	if err != nil {
		t.Fatalf("ValueLogRewriteOnline: %v", err)
	}
	if !stats.SegmentCountReductionAborted {
		t.Fatalf("expected SegmentCountReductionAborted=true when only B and unrelated C contribute")
	}
	if stats.RecordsCopied != 0 {
		t.Fatalf("expected 0 RecordsCopied when qualifying peer A has no live swaps, got=%d", stats.RecordsCopied)
	}
	entries, err := os.ReadDir(filepath.Join(dir, "value_vlog"))
	if err != nil {
		t.Fatalf("ReadDir value_vlog: %v", err)
	}
	if len(entries) != 3 {
		t.Fatalf("expected no temp segment created (3 files), got=%d", len(entries))
	}
}

func TestValueLogRewriteOnline_DeferredCoalesceByteCapStopsMidBatch(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	// 4 large keys (800B each) across 2 lane-253 segments inside a single batch.
	// With deferredRewriteSwapMaxBytes = 2048:
	//   key 1: 64 + 800 = 864 <= 2048
	//   key 2: 128 + 1600 = 1728 <= 2048
	//   key 3: 192 + 2400 = 2592 > 2048 -> aborts mid-batch before appending/writing
	val := bytes.Repeat([]byte("K"), 256)
	ptrs1 := appendPointersInNewSegment(t, dir, defaultRewriteLaneID, 1, 19_100_000, 2, func(int) []byte { return val })
	ptrs2 := appendPointersInNewSegment(t, dir, defaultRewriteLaneID, 2, 19_200_000, 2, func(int) []byte { return val })

	b := d.NewBatch().(*Batch)
	for i := 0; i < 2; i++ {
		k1 := append([]byte(fmt.Sprintf("k1-%d-", i)), bytes.Repeat([]byte("x"), 795)...)
		k2 := append([]byte(fmt.Sprintf("k2-%d-", i)), bytes.Repeat([]byte("y"), 795)...)
		if err := b.SetPointer(k1, ptrs1[i]); err != nil {
			t.Fatalf("SetPointer(k1): %v", err)
		}
		if err := b.SetPointer(k2, ptrs2[i]); err != nil {
			t.Fatalf("SetPointer(k2): %v", err)
		}
	}
	if err := b.Write(); err != nil {
		t.Fatalf("Write: %v", err)
	}
	closeNoErr(t, b)
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	prevMaxBytes := deferredRewriteSwapMaxBytes
	deferredRewriteSwapMaxBytes = 2048
	defer func() { deferredRewriteSwapMaxBytes = prevMaxBytes }()

	id1 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 1)
	id2 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 2)
	stats, err := d.ValueLogRewriteOnline(ctx, ValueLogRewriteOnlineOptions{
		BatchSize:                    100,
		SourceFileIDs:                []uint32{id1, id2},
		RequireSegmentCountReduction: true,
	})
	if !errors.Is(err, ErrDeferredRewriteSwapCapExceeded) {
		t.Fatalf("expected ErrDeferredRewriteSwapCapExceeded mid-batch, got=%v", err)
	}
	if stats.RecordsCopied != 0 {
		t.Fatalf("expected 0 RecordsCopied when mid-batch byte cap trips, got=%d", stats.RecordsCopied)
	}
	entries, err := os.ReadDir(filepath.Join(dir, "value_vlog"))
	if err != nil {
		t.Fatalf("ReadDir value_vlog: %v", err)
	}
	if len(entries) != 2 {
		t.Fatalf("expected no temp segment created (2 files), got=%d", len(entries))
	}
}

func TestValueLogRewriteOnline_BothReductionAndRequiredPeersEnforcedIndependently(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	// A (lane 253, seq 1): required peer with 1 live reference.
	// B (lane 253, seq 2): required peer on disk with 0 live references.
	// C (lane 0, seq 1): unrelated stale source with 1 live reference.
	// Even though A and C can produce 1 output from 2 contributing sources
	// (satisfying RequireSegmentCountReduction), B did not contribute so
	// RequiredContributingPeerIDs must still abort publication.
	valA := bytes.Repeat([]byte("A"), 2048)
	valC := bytes.Repeat([]byte("C"), 2048)
	ptrsA := appendPointersInNewSegment(t, dir, defaultRewriteLaneID, 1, 20_100_000, 1, func(int) []byte { return valA })
	_ = appendPointersInNewSegment(t, dir, defaultRewriteLaneID, 2, 20_200_000, 1, func(int) []byte {
		return bytes.Repeat([]byte("B"), 2048)
	})
	ptrsC := appendPointersInNewSegment(t, dir, 0, 1, 20_300_000, 1, func(int) []byte { return valC })

	b := d.NewBatch().(*Batch)
	if err := b.SetPointer([]byte("peer-a"), ptrsA[0]); err != nil {
		t.Fatalf("SetPointer(A): %v", err)
	}
	if err := b.SetPointer([]byte("unrelated-c"), ptrsC[0]); err != nil {
		t.Fatalf("SetPointer(C): %v", err)
	}
	if err := b.Write(); err != nil {
		t.Fatalf("Write: %v", err)
	}
	closeNoErr(t, b)
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	idA := mustRewriteLaneFileID(t, defaultRewriteLaneID, 1)
	idB := mustRewriteLaneFileID(t, defaultRewriteLaneID, 2)
	idC := mustRewriteLaneFileID(t, 0, 1)
	stats, err := d.ValueLogRewriteOnline(ctx, ValueLogRewriteOnlineOptions{
		SourceFileIDs:                      []uint32{idA, idB, idC},
		RequireSegmentCountReduction:       true,
		RequireMultipleContributingSources: true,
		RequiredContributingPeerIDs:        []uint32{idA, idB},
	})
	if err != nil {
		t.Fatalf("ValueLogRewriteOnline: %v", err)
	}
	if !stats.SegmentCountReductionAborted {
		t.Fatalf("expected SegmentCountReductionAborted=true when both flags set and required peer B has no live swaps")
	}
	if stats.RecordsCopied != 0 {
		t.Fatalf("expected 0 RecordsCopied when required peer B has no live swaps, got=%d", stats.RecordsCopied)
	}
	entries, err := os.ReadDir(filepath.Join(dir, "value_vlog"))
	if err != nil {
		t.Fatalf("ReadDir value_vlog: %v", err)
	}
	if len(entries) != 3 {
		t.Fatalf("expected no temp segment created (3 files), got=%d", len(entries))
	}
}

func TestValueLogRewriteOnline_FollowUpCoalesceChargesEstimatedLiveBytes(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	// Lane 0 segment 1: physical size far exceeds MaxSourceBytes (24 KiB),
	// while estimated live bytes (~2 KiB) leave ample room for the two 2 KiB
	// sealed lane-253 peers to coalesce on the follow-up pass.
	liveVal := bytes.Repeat([]byte("L"), 2048)
	ptrs0 := appendPointersInNewSegment(t, dir, 0, 1, 21_000_000, 16, func(i int) []byte {
		if i == 0 {
			return liveVal
		}
		return bytes.Repeat([]byte("D"), 2048)
	})
	// Active lane-0 segment so segment 1 is sealed/non-active.
	_ = appendPointersInNewSegment(t, dir, 0, 2, 21_050_000, 1, func(int) []byte { return bytes.Repeat([]byte("Z"), 2048) })
	peerVal1 := bytes.Repeat([]byte("P"), 2048)
	peerVal2 := bytes.Repeat([]byte("Q"), 2048)
	ptrs1 := appendPointersInNewSegment(t, dir, defaultRewriteLaneID, 1, 21_100_000, 1, func(int) []byte { return peerVal1 })
	ptrs2 := appendPointersInNewSegment(t, dir, defaultRewriteLaneID, 2, 21_200_000, 1, func(int) []byte { return peerVal2 })
	// Active lane-253 segment so peers 1 and 2 are sealed/non-active.
	_ = appendPointersInNewSegment(t, dir, defaultRewriteLaneID, 3, 21_300_000, 1, func(int) []byte { return bytes.Repeat([]byte("A"), 2048) })

	b := d.NewBatch().(*Batch)
	if err := b.SetPointer([]byte("live-0"), ptrs0[0]); err != nil {
		t.Fatalf("SetPointer(0): %v", err)
	}
	if err := b.SetPointer([]byte("peer-1"), ptrs1[0]); err != nil {
		t.Fatalf("SetPointer(1): %v", err)
	}
	if err := b.SetPointer([]byte("peer-2"), ptrs2[0]); err != nil {
		t.Fatalf("SetPointer(2): %v", err)
	}
	if err := b.Write(); err != nil {
		t.Fatalf("Write: %v", err)
	}
	closeNoErr(t, b)
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	id0 := mustRewriteLaneFileID(t, 0, 1)
	id1 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 1)
	id2 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 2)
	set := d.valueLogManager.CurrentSetNoRefresh()
	phys0 := fileSize(set.Files[id0])
	_ = d.valueLogManager.Release(set)
	maxSourceBytes := phys0 - 4096 // strictly smaller than physical size of id0!
	if maxSourceBytes <= 8192 {
		t.Fatalf("unexpected fixture sizes: phys0=%d maxSourceBytes=%d", phys0, maxSourceBytes)
	}

	stats, err := d.ValueLogRewriteOnline(ctx, ValueLogRewriteOnlineOptions{
		MinSegmentStaleRatio:          0.30,
		MinSegmentStaleBytes:          1,
		MaxSourceBytes:                maxSourceBytes,
		AllowSmallRewriteLaneCoalesce: true,
	})
	if err != nil {
		t.Fatalf("ValueLogRewriteOnline: %v", err)
	}
	unref := make(map[uint32]struct{}, len(stats.SourceFileIDsUnreferenced))
	for _, id := range stats.SourceFileIDsUnreferenced {
		unref[id] = struct{}{}
	}
	for _, want := range []uint32{id0, id1, id2} {
		if _, ok := unref[want]; !ok {
			t.Fatalf("expected segment %d rewritten & unreferenced (phys0=%d maxSourceBytes=%d), got unref=%v", want, phys0, maxSourceBytes, stats.SourceFileIDsUnreferenced)
		}
	}
}

func TestValueLogRewriteOnline_AbortedGuardedRewriteSkipsFollowUpCoalesce(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	// One unrelated stale lane-0 segment + two eligible sealed lane-253 peers
	// + an active lane-253 segment. With RequireMultipleContributingSources
	// and a missing RequiredContributingPeerIDs pair, pass 1 aborts and the
	// wrapper must NOT run an unguarded follow-up coalesce pass.
	ptrs0 := appendPointersInNewSegment(t, dir, 0, 1, 22_000_000, 2, func(i int) []byte {
		if i == 0 {
			return bytes.Repeat([]byte("S"), 2048)
		}
		return bytes.Repeat([]byte("D"), 2048)
	})
	// Active lane-0 segment so segment 1 is sealed/non-active.
	_ = appendPointersInNewSegment(t, dir, 0, 2, 22_050_000, 1, func(int) []byte { return bytes.Repeat([]byte("Z"), 2048) })
	ptrs1 := appendPointersInNewSegment(t, dir, defaultRewriteLaneID, 1, 22_100_000, 1, func(int) []byte { return bytes.Repeat([]byte("P"), 2048) })
	ptrs2 := appendPointersInNewSegment(t, dir, defaultRewriteLaneID, 2, 22_200_000, 1, func(int) []byte { return bytes.Repeat([]byte("Q"), 2048) })
	_ = appendPointersInNewSegment(t, dir, defaultRewriteLaneID, 3, 22_300_000, 1, func(int) []byte { return bytes.Repeat([]byte("A"), 2048) })

	b := d.NewBatch().(*Batch)
	if err := b.SetPointer([]byte("s0"), ptrs0[0]); err != nil {
		t.Fatalf("SetPointer(0): %v", err)
	}
	if err := b.SetPointer([]byte("p1"), ptrs1[0]); err != nil {
		t.Fatalf("SetPointer(1): %v", err)
	}
	if err := b.SetPointer([]byte("p2"), ptrs2[0]); err != nil {
		t.Fatalf("SetPointer(2): %v", err)
	}
	if err := b.Write(); err != nil {
		t.Fatalf("Write: %v", err)
	}
	closeNoErr(t, b)
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	missingPeerA := mustRewriteLaneFileID(t, defaultRewriteLaneID, 98)
	missingPeerB := mustRewriteLaneFileID(t, defaultRewriteLaneID, 99)
	stats, err := d.ValueLogRewriteOnline(ctx, ValueLogRewriteOnlineOptions{
		MinSegmentStaleRatio:               0.30,
		MinSegmentStaleBytes:               1,
		AllowSmallRewriteLaneCoalesce:      true,
		RequireMultipleContributingSources: true,
		RequiredContributingPeerIDs:        []uint32{missingPeerA, missingPeerB},
	})
	if err != nil {
		t.Fatalf("ValueLogRewriteOnline: %v", err)
	}
	if !stats.SegmentCountReductionAborted {
		t.Fatalf("expected SegmentCountReductionAborted=true")
	}
	if stats.RecordsCopied != 0 {
		t.Fatalf("expected 0 RecordsCopied when guarded rewrite aborts (no follow-up coalesce), got=%d", stats.RecordsCopied)
	}
	entries, err := os.ReadDir(filepath.Join(dir, "value_vlog"))
	if err != nil {
		t.Fatalf("ReadDir value_vlog: %v", err)
	}
	if len(entries) != 5 {
		t.Fatalf("expected no follow-up output created (5 files), got=%d", len(entries))
	}
}

func TestCompactStorage_SimultaneousProducerDebtAndCoalescePeersFollowsUp(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	// Simultaneous producer stale debt (lane 0) and two sealed small lane-253
	// peers (plus an active lane-253 segment so peers 1 & 2 are eligible).
	ptrs0 := appendPointersInNewSegment(t, dir, 0, 1, 23_000_000, 2, func(i int) []byte {
		if i == 0 {
			return bytes.Repeat([]byte("S"), 4096)
		}
		return bytes.Repeat([]byte("D"), 4096)
	})
	// Active lane-0 segment so segment 1 is sealed/non-active.
	_ = appendPointersInNewSegment(t, dir, 0, 2, 23_050_000, 1, func(int) []byte { return bytes.Repeat([]byte("Z"), 4096) })
	ptrs1 := appendPointersInNewSegment(t, dir, defaultRewriteLaneID, 1, 23_100_000, 1, func(int) []byte { return bytes.Repeat([]byte("P"), 4096) })
	ptrs2 := appendPointersInNewSegment(t, dir, defaultRewriteLaneID, 2, 23_200_000, 1, func(int) []byte { return bytes.Repeat([]byte("Q"), 4096) })
	_ = appendPointersInNewSegment(t, dir, defaultRewriteLaneID, 3, 23_300_000, 1, func(int) []byte { return bytes.Repeat([]byte("A"), 4096) })

	b := d.NewBatch().(*Batch)
	if err := b.SetPointer([]byte("cs-s0"), ptrs0[0]); err != nil {
		t.Fatalf("SetPointer(0): %v", err)
	}
	if err := b.SetPointer([]byte("cs-p1"), ptrs1[0]); err != nil {
		t.Fatalf("SetPointer(1): %v", err)
	}
	if err := b.SetPointer([]byte("cs-p2"), ptrs2[0]); err != nil {
		t.Fatalf("SetPointer(2): %v", err)
	}
	if err := b.Write(); err != nil {
		t.Fatalf("Write: %v", err)
	}
	closeNoErr(t, b)
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	id0 := mustRewriteLaneFileID(t, 0, 1)
	id1 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 1)
	id2 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 2)
	csStats, err := d.CompactStorage(ctx, CompactStorageOptions{
		Mode: CompactStorageQuick,
	})
	if err != nil {
		t.Fatalf("CompactStorage: %v", err)
	}
	unref := make(map[uint32]struct{}, len(csStats.ValueLogRewrite.SourceFileIDsUnreferenced))
	for _, id := range csStats.ValueLogRewrite.SourceFileIDsUnreferenced {
		unref[id] = struct{}{}
	}
	for _, want := range []uint32{id0, id1, id2} {
		if _, ok := unref[want]; !ok {
			t.Fatalf("expected CompactStorage to rewrite producer %d and follow-up coalesce peers %d/%d, got unref=%v", id0, id1, id2, csStats.ValueLogRewrite.SourceFileIDsUnreferenced)
		}
	}
}

func TestMergeValueLogRewriteFollowUpStats_PreservesAbortAndRetainedStatus(t *testing.T) {
	dst := ValueLogRewriteStats{
		SegmentsBefore:               4,
		SegmentsAfter:                3,
		BytesBefore:                  4096,
		BytesAfter:                   3072,
		RecordsCopied:                2,
		ValueRecordsCopied:           2,
		ValueBytesCopied:             512,
		SourceSegmentsRequested:      1,
		SourceSegmentsUnreferenced:   1,
		SourceBytesRequested:         1024,
		SourceBytesUnreferenced:      1024,
		SourceBytesProcessed:         512,
		SourceFileIDsUnreferenced:    []uint32{10},
		SourceFileIDsStillReferenced: []uint32{11},
	}
	src := ValueLogRewriteStats{
		SegmentCountReductionAborted:                      true,
		SourceSegmentsRetainedRecoverableRootStale:        2,
		SourceBytesRetainedRecoverableRootStale:           2048,
		LeafGenerationCleanupRetainedRecoverableRootStale: true,
	}
	mergeValueLogRewriteFollowUpStats(&dst, src)
	if !dst.SegmentCountReductionAborted {
		t.Fatalf("expected SegmentCountReductionAborted=true")
	}
	if dst.SourceSegmentsRetainedRecoverableRootStale != 2 {
		t.Fatalf("expected SourceSegmentsRetainedRecoverableRootStale=2, got=%d", dst.SourceSegmentsRetainedRecoverableRootStale)
	}
	if dst.SourceBytesRetainedRecoverableRootStale != 2048 {
		t.Fatalf("expected SourceBytesRetainedRecoverableRootStale=2048, got=%d", dst.SourceBytesRetainedRecoverableRootStale)
	}
	if !dst.LeafGenerationCleanupRetainedRecoverableRootStale {
		t.Fatalf("expected LeafGenerationCleanupRetainedRecoverableRootStale=true")
	}
	if dst.RecordsCopied != 2 || dst.SegmentsAfter != 3 || len(dst.SourceFileIDsUnreferenced) != 1 || dst.SourceFileIDsUnreferenced[0] != 10 {
		t.Fatalf("expected pass-1 stats preserved when follow-up aborted with 0 copies, got=%+v", dst)
	}
}

func TestValueLogRewriteOnline_FollowUpCoalesceAbortPreservesPass1Stats(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d, err := Open(Options{
		Dir:      dir,
		ValueLog: ValueLogOptions{Compression: ValueLogCompressionBlock, BlockCodec: ValueLogBlockZSTD},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	// Producer stale segment (lane 0, seq 1) + active marker (lane 0, seq 2).
	ptrs0 := appendPointersInNewSegment(t, dir, 0, 1, 24_000_000, 2, func(i int) []byte {
		if i == 0 {
			return bytes.Repeat([]byte("S"), 4096)
		}
		return bytes.Repeat([]byte("D"), 4096)
	})
	_ = appendPointersInNewSegment(t, dir, 0, 2, 24_050_000, 1, func(int) []byte { return bytes.Repeat([]byte("Z"), 4096) })

	// Two sealed compressed lane-253 peers whose decoded payloads (1 MiB each)
	// exceed target/2 (512 KiB) so the follow-up coalescing pass cannot reduce
	// segment count and aborts without publishing.
	writeCompressedLane253 := func(seq uint32, rid uint64, val []byte) page.ValuePtr {
		walDir := filepath.Join(dir, "value_vlog")
		if err := os.MkdirAll(walDir, 0o755); err != nil {
			t.Fatalf("mkdir value_vlog: %v", err)
		}
		fileID := mustRewriteLaneFileID(t, defaultRewriteLaneID, seq)
		segPath := filepath.Join(walDir, fmt.Sprintf("value-l%d-%06d.log", defaultRewriteLaneID, seq))
		w, err := valuelog.NewWriter(segPath, fileID)
		if err != nil {
			t.Fatalf("NewWriter(%d): %v", seq, err)
		}
		w.SetBlockCompression(valuelog.BlockCodecZSTD, true)
		ptrs, err := w.AppendFrame(0, nil, []valuelog.Record{{RID: rid, Value: val}})
		if err != nil {
			_ = w.Close()
			t.Fatalf("AppendFrame(%d): %v", seq, err)
		}
		if err := w.Sync(); err != nil {
			_ = w.Close()
			t.Fatalf("Sync(%d): %v", seq, err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("Close(%d): %v", seq, err)
		}
		registerTestValueLogProducer(t, dir, segPath, fileID)
		return ptrs[0]
	}
	p1 := writeCompressedLane253(1, 24_100_001, bytes.Repeat([]byte("A"), 1<<20))
	p2 := writeCompressedLane253(2, 24_200_001, bytes.Repeat([]byte("B"), 1<<20))
	_ = appendPointersInNewSegment(t, dir, defaultRewriteLaneID, 3, 24_300_000, 1, func(int) []byte { return bytes.Repeat([]byte("M"), 2048) })

	b := d.NewBatch().(*Batch)
	if err := b.SetPointer([]byte("s0"), ptrs0[0]); err != nil {
		t.Fatalf("SetPointer(0): %v", err)
	}
	if err := b.SetPointer([]byte("c1"), p1); err != nil {
		t.Fatalf("SetPointer(1): %v", err)
	}
	if err := b.SetPointer([]byte("c2"), p2); err != nil {
		t.Fatalf("SetPointer(2): %v", err)
	}
	if err := b.Write(); err != nil {
		t.Fatalf("Write: %v", err)
	}
	closeNoErr(t, b)
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	id0 := mustRewriteLaneFileID(t, 0, 1)
	stats, err := d.ValueLogRewriteOnline(ctx, ValueLogRewriteOnlineOptions{
		MinSegmentStaleRatio:          0.30,
		MinSegmentStaleBytes:          1,
		MaxSegmentBytes:               1 << 20,
		AllowSmallRewriteLaneCoalesce: true,
	})
	if err != nil {
		t.Fatalf("ValueLogRewriteOnline: %v", err)
	}
	if !stats.SegmentCountReductionAborted {
		t.Fatalf("expected SegmentCountReductionAborted=true from aborted follow-up coalescing pass")
	}
	if stats.RecordsCopied == 0 {
		t.Fatalf("expected pass-1 producer rewrite records preserved")
	}
	foundProducer := false
	for _, id := range stats.SourceFileIDsUnreferenced {
		if id == id0 {
			foundProducer = true
			break
		}
	}
	if !foundProducer {
		t.Fatalf("expected producer segment %d in SourceFileIDsUnreferenced, got=%v", id0, stats.SourceFileIDsUnreferenced)
	}
}

func TestSelectRewriteSourceSegments_CoalesceOnlyPassSkipsCodecUpgradeDiscovery(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	// Lane 0 MinLZ segment (would normally be probed by CodecUpgradeToZSTD),
	// plus two small sealed lane-253 peers.
	walDir := filepath.Join(dir, "value_vlog")
	if err := os.MkdirAll(walDir, 0o755); err != nil {
		t.Fatalf("mkdir value_vlog: %v", err)
	}
	id0 := mustRewriteLaneFileID(t, 0, 1)
	seg0 := filepath.Join(walDir, fmt.Sprintf("value-l0-%06d.log", 1))
	w0, err := valuelog.NewWriter(seg0, id0)
	if err != nil {
		t.Fatalf("NewWriter(0): %v", err)
	}
	w0.SetBlockCompression(valuelog.BlockCodecMinLZ, true)
	if _, err := w0.AppendFrame(0, nil, []valuelog.Record{{RID: 25_000_001, Value: bytes.Repeat([]byte("Z"), 8192)}}); err != nil {
		_ = w0.Close()
		t.Fatalf("AppendFrame(0): %v", err)
	}
	if err := w0.Sync(); err != nil {
		_ = w0.Close()
		t.Fatalf("Sync(0): %v", err)
	}
	if err := w0.Close(); err != nil {
		t.Fatalf("Close(0): %v", err)
	}
	registerTestValueLogProducer(t, dir, seg0, id0)
	_ = appendPointersInNewSegment(t, dir, defaultRewriteLaneID, 1, 25_100_000, 1, func(int) []byte { return bytes.Repeat([]byte("P"), 4096) })
	_ = appendPointersInNewSegment(t, dir, defaultRewriteLaneID, 2, 25_200_000, 1, func(int) []byte { return bytes.Repeat([]byte("Q"), 4096) })
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	set := d.valueLogManager.CurrentSetNoRefresh()
	defer func() { _ = d.valueLogManager.Release(set) }()
	files := set.Files
	id1 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 1)
	id2 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 2)
	sizes := map[uint32]int64{
		id0: fileSize(files[id0]),
		id1: fileSize(files[id1]),
		id2: fileSize(files[id2]),
	}
	live := map[uint32]int64{
		id0: sizes[id0],
		id1: sizes[id1],
		id2: sizes[id2],
	}
	sel, selStats, err := selectRewriteSourceSegmentsWithStatsForCodecWithSizes(
		ctx,
		ValueLogRewriteOnlineOptions{
			CodecUpgradeToZSTD:            true,
			AllowSmallRewriteLaneCoalesce: true,
			MaxSegmentBytes:               1 << 20,
			coalesceTargetSegmentBytes:    1 << 20,
			coalesceOnlyPass:              true,
			reservedRewriteLanes:          d.valueLogManager.ReservedRewriteLanes(),
		},
		files,
		map[uint32]struct{}{},
		live,
		true,
		sizes,
	)
	if err != nil {
		t.Fatalf("selectRewriteSourceSegments: %v", err)
	}
	if len(selStats.codecUpgradeIDs) != 0 || selStats.codecUpgradeSkippedPareto != 0 || selStats.codecUpgradeSkippedIncompressible != 0 {
		t.Fatalf("expected codec-upgrade discovery skipped on coalesceOnlyPass, got ids=%v pareto=%d incomp=%d", selStats.codecUpgradeIDs, selStats.codecUpgradeSkippedPareto, selStats.codecUpgradeSkippedIncompressible)
	}
	if _, ok := sel[id0]; ok {
		t.Fatalf("expected lane-0 segment %d excluded on coalesceOnlyPass, got=%v", id0, sel)
	}
	if len(sel) != 2 {
		t.Fatalf("expected both lane-253 peers selected, got=%v", sel)
	}
}

func TestValueLogRewriteOnline_PrecomputedMixedPlanAbortsIfStalePeerUnreferencedBeforeScan(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	// A (lane 253, seq 1): exists on disk with 0 live references (simulating
	// a stale peer that lost its last reference before scanning).
	// B (lane 253, seq 2): fully live CoalesceOnly peer with 1 live reference.
	_ = appendPointersInNewSegment(t, dir, defaultRewriteLaneID, 1, 26_100_000, 1, func(int) []byte {
		return bytes.Repeat([]byte("A"), 2048)
	})
	liveVal := bytes.Repeat([]byte("B"), 2048)
	ptrsB := appendPointersInNewSegment(t, dir, defaultRewriteLaneID, 2, 26_200_000, 1, func(int) []byte { return liveVal })

	b := d.NewBatch().(*Batch)
	if err := b.SetPointer([]byte("live-b"), ptrsB[0]); err != nil {
		t.Fatalf("SetPointer(B): %v", err)
	}
	if err := b.Write(); err != nil {
		t.Fatalf("Write: %v", err)
	}
	closeNoErr(t, b)
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	idA := mustRewriteLaneFileID(t, defaultRewriteLaneID, 1)
	idB := mustRewriteLaneFileID(t, defaultRewriteLaneID, 2)
	set := d.valueLogManager.CurrentSetNoRefresh()
	files := make(map[uint32]*valuelog.File, len(set.Files))
	sizes := make(map[uint32]int64, len(set.Files))
	for id, f := range set.Files {
		files[id] = f
		sizes[id] = fileSize(f)
	}
	activeIDs := currentValueLogIDs(&valuelog.Set{Files: files})
	_ = d.valueLogManager.Release(set)
	tok, ok := d.StateToken()
	if !ok {
		t.Fatalf("expected StateToken")
	}

	precomputed := &precomputedValueLogRewriteAudit{
		stateToken:           tok,
		valueLogFiles:        files,
		valueLogFileSizes:    sizes,
		protectedPathSetHash: hashCompactStorageProtectedPaths(canonicalCompactStorageProtectedPaths(nil)),
		activeIDs:            activeIDs,
		sourceFileIDs:        []uint32{idA, idB},
		coalesceOnly:         false,
		coalescePeerIDs:      []uint32{idA, idB},
		liveBytesBySegment: map[uint32]int64{
			idA: sizes[idA] / 2,
			idB: sizes[idB],
		},
	}
	stats, err := d.ValueLogRewriteOnline(ctx, ValueLogRewriteOnlineOptions{
		AllowSmallRewriteLaneCoalesce: true,
		precomputedAudit:              precomputed,
	})
	if err != nil {
		t.Fatalf("ValueLogRewriteOnline: %v", err)
	}
	if !stats.SegmentCountReductionAborted {
		t.Fatalf("expected SegmentCountReductionAborted=true when precomputed mixed plan's stale peer lost live refs")
	}
	if stats.RecordsCopied != 0 {
		t.Fatalf("expected 0 RecordsCopied (no solo rewrite of live peer B), got=%d", stats.RecordsCopied)
	}
	entries, err := os.ReadDir(filepath.Join(dir, "value_vlog"))
	if err != nil {
		t.Fatalf("ReadDir value_vlog: %v", err)
	}
	if len(entries) != 2 {
		t.Fatalf("expected no temp segment created (2 files), got=%d", len(entries))
	}
}

func TestValueLogRewriteOnline_DeferredCoalesceBatchSize1With1600ShortKeysSucceeds(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	const perSeg = 800 // 1,600 short keys total -> would exceed 16 MiB at 16 KiB/batch!
	ptrs1 := appendPointersInNewSegment(t, dir, defaultRewriteLaneID, 1, 27_100_000, perSeg, func(i int) []byte {
		return []byte(fmt.Sprintf("v1-%04d", i))
	})
	ptrs2 := appendPointersInNewSegment(t, dir, defaultRewriteLaneID, 2, 27_200_000, perSeg, func(i int) []byte {
		return []byte(fmt.Sprintf("v2-%04d", i))
	})
	b := d.NewBatch().(*Batch)
	for i := 0; i < perSeg; i++ {
		if err := b.SetPointer([]byte(fmt.Sprintf("k1-%04d", i)), ptrs1[i]); err != nil {
			t.Fatalf("SetPointer(k1-%04d): %v", i, err)
		}
		if err := b.SetPointer([]byte(fmt.Sprintf("k2-%04d", i)), ptrs2[i]); err != nil {
			t.Fatalf("SetPointer(k2-%04d): %v", i, err)
		}
	}
	if err := b.Write(); err != nil {
		t.Fatalf("Write: %v", err)
	}
	closeNoErr(t, b)
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	id1 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 1)
	id2 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 2)
	stats, err := d.ValueLogRewriteOnline(ctx, ValueLogRewriteOnlineOptions{
		BatchSize:                    1,
		SourceFileIDs:                []uint32{id1, id2},
		RequireSegmentCountReduction: true,
	})
	if err != nil {
		t.Fatalf("ValueLogRewriteOnline(BatchSize=1, 1600 short keys): %v", err)
	}
	if stats.SegmentCountReductionAborted {
		t.Fatalf("expected consolidation to succeed without abort")
	}
	if stats.RecordsCopied != 2*perSeg {
		t.Fatalf("expected %d records copied, got=%d", 2*perSeg, stats.RecordsCopied)
	}
	if stats.SourceSegmentsUnreferenced != 2 {
		t.Fatalf("expected both source segments unreferenced, got=%d", stats.SourceSegmentsUnreferenced)
	}
	for _, k := range []string{"k1-0000", "k1-0799", "k2-0000", "k2-0799"} {
		got, err := d.Get([]byte(k))
		if err != nil {
			t.Fatalf("Get(%q): %v", k, err)
		}
		if len(got) == 0 {
			t.Fatalf("Get(%q) returned empty value", k)
		}
	}
}

func TestValueLogRewriteOnline_SparseMixedPlanPreservesCallerRequiredPeers(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	// Sparse mixed plan: stale lane-253 seq 1 + live lane-253 seq 2 (+ active seq 3).
	// Caller explicitly requires absent peer IDs {98, 99}. Automatic mixed-plan
	// peer discovery must NOT overwrite the caller's RequiredContributingPeerIDs.
	ptrs1 := appendPointersInNewSegment(t, dir, defaultRewriteLaneID, 1, 28_100_000, 2, func(i int) []byte {
		if i == 0 {
			return bytes.Repeat([]byte("S"), 4096)
		}
		return bytes.Repeat([]byte("D"), 4096)
	})
	ptrs2 := appendPointersInNewSegment(t, dir, defaultRewriteLaneID, 2, 28_200_000, 1, func(int) []byte {
		return bytes.Repeat([]byte("L"), 4096)
	})
	_ = appendPointersInNewSegment(t, dir, defaultRewriteLaneID, 3, 28_300_000, 1, func(int) []byte {
		return bytes.Repeat([]byte("A"), 4096)
	})

	b := d.NewBatch().(*Batch)
	if err := b.SetPointer([]byte("s1"), ptrs1[0]); err != nil {
		t.Fatalf("SetPointer(1): %v", err)
	}
	if err := b.SetPointer([]byte("l2"), ptrs2[0]); err != nil {
		t.Fatalf("SetPointer(2): %v", err)
	}
	if err := b.Write(); err != nil {
		t.Fatalf("Write: %v", err)
	}
	closeNoErr(t, b)
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	missingA := mustRewriteLaneFileID(t, defaultRewriteLaneID, 98)
	missingB := mustRewriteLaneFileID(t, defaultRewriteLaneID, 99)
	stats, err := d.ValueLogRewriteOnline(ctx, ValueLogRewriteOnlineOptions{
		MinSegmentStaleRatio:               0.30,
		MinSegmentStaleBytes:               1,
		AllowSmallRewriteLaneCoalesce:      true,
		RequireMultipleContributingSources: true,
		RequiredContributingPeerIDs:        []uint32{missingA, missingB},
	})
	if err != nil {
		t.Fatalf("ValueLogRewriteOnline: %v", err)
	}
	if !stats.SegmentCountReductionAborted {
		t.Fatalf("expected SegmentCountReductionAborted=true when caller's required peers are absent")
	}
	if stats.RecordsCopied != 0 {
		t.Fatalf("expected 0 RecordsCopied when caller's required peers are absent, got=%d", stats.RecordsCopied)
	}
	entries, err := os.ReadDir(filepath.Join(dir, "value_vlog"))
	if err != nil {
		t.Fatalf("ReadDir value_vlog: %v", err)
	}
	if len(entries) != 3 {
		t.Fatalf("expected no temp segment created (3 files), got=%d", len(entries))
	}
}

func TestCompactStorage_MixedSwapCapExceededRetriesStaleOnlyReclamation(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	// Stale lane-253 seq 1 (1 live + 1 dead) + fully live lane-253 seq 2 (2 live)
	// + active lane-253 seq 3. With deferredRewriteSwapMaxCount = 2, the
	// automatic mixed plan (3 live swaps) exceeds the swap cap, so
	// CompactStorage must retry ordinary stale reclamation (1 live swap)
	// without coalescing and reclaim seq 1 without returning an error.
	ptrs1 := appendPointersInNewSegment(t, dir, defaultRewriteLaneID, 1, 29_100_000, 2, func(i int) []byte {
		if i == 0 {
			return bytes.Repeat([]byte("S"), 4096)
		}
		return bytes.Repeat([]byte("D"), 4096)
	})
	ptrs2 := appendPointersInNewSegment(t, dir, defaultRewriteLaneID, 2, 29_200_000, 2, func(i int) []byte {
		return bytes.Repeat([]byte("L"), 4096)
	})
	_ = appendPointersInNewSegment(t, dir, defaultRewriteLaneID, 3, 29_300_000, 1, func(int) []byte {
		return bytes.Repeat([]byte("A"), 4096)
	})

	b := d.NewBatch().(*Batch)
	if err := b.SetPointer([]byte("mix-s1"), ptrs1[0]); err != nil {
		t.Fatalf("SetPointer(s1): %v", err)
	}
	if err := b.SetPointer([]byte("mix-l2-0"), ptrs2[0]); err != nil {
		t.Fatalf("SetPointer(l2-0): %v", err)
	}
	if err := b.SetPointer([]byte("mix-l2-1"), ptrs2[1]); err != nil {
		t.Fatalf("SetPointer(l2-1): %v", err)
	}
	if err := b.Write(); err != nil {
		t.Fatalf("Write: %v", err)
	}
	closeNoErr(t, b)
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	prevMaxCount := deferredRewriteSwapMaxCount
	deferredRewriteSwapMaxCount = 2
	defer func() { deferredRewriteSwapMaxCount = prevMaxCount }()

	id1 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 1)
	id2 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 2)
	csStats, err := d.CompactStorage(ctx, CompactStorageOptions{
		Mode: CompactStorageQuick,
	})
	if err != nil {
		t.Fatalf("CompactStorage should retry stale-only reclamation on mixed swap-cap abort, got=%v", err)
	}
	var reclaimedStale, touchedLive bool
	for _, id := range csStats.ValueLogRewrite.SourceFileIDsUnreferenced {
		if id == id1 {
			reclaimedStale = true
		}
		if id == id2 {
			touchedLive = true
		}
	}
	if !reclaimedStale {
		t.Fatalf("expected stale segment %d reclaimed on retry, got unref=%v", id1, csStats.ValueLogRewrite.SourceFileIDsUnreferenced)
	}
	if touchedLive {
		t.Fatalf("expected fully-live coalesce peer %d left untouched on stale-only retry, got unref=%v", id2, csStats.ValueLogRewrite.SourceFileIDsUnreferenced)
	}
}

func TestValueLogRewriteOnline_ZeroThresholdsMixedSwapCapRetriesWithoutCoalescing(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	// Direct ValueLogRewriteOnline with zero stale thresholds auto-enables
	// coalescing. Mixed group (seq 1 stale + seq 2 live = 3 live swaps)
	// exceeds deferredRewriteSwapMaxCount = 2, so the retry must set
	// disableSmallRewriteLaneCoalesce=true instead of re-entering coalescing.
	// Unrelated fully-live lane-0 producer segment (+ active lane-0 marker):
	// stale-only retry must NOT fall through to an unrestricted full-DB rewrite.
	liveProdVal := bytes.Repeat([]byte("U"), 4096)
	ptrs0 := appendPointersInNewSegment(t, dir, 0, 1, 30_000_000, 1, func(int) []byte {
		return liveProdVal
	})
	_ = appendPointersInNewSegment(t, dir, 0, 2, 30_050_000, 1, func(int) []byte {
		return bytes.Repeat([]byte("Z"), 4096)
	})
	ptrs1 := appendPointersInNewSegment(t, dir, defaultRewriteLaneID, 1, 30_100_000, 2, func(i int) []byte {
		if i == 0 {
			return bytes.Repeat([]byte("S"), 4096)
		}
		return bytes.Repeat([]byte("D"), 4096)
	})
	ptrs2 := appendPointersInNewSegment(t, dir, defaultRewriteLaneID, 2, 30_200_000, 2, func(int) []byte {
		return bytes.Repeat([]byte("L"), 4096)
	})
	_ = appendPointersInNewSegment(t, dir, defaultRewriteLaneID, 3, 30_300_000, 1, func(int) []byte {
		return bytes.Repeat([]byte("A"), 4096)
	})

	b := d.NewBatch().(*Batch)
	if err := b.SetPointer([]byte("z-prod"), ptrs0[0]); err != nil {
		t.Fatalf("SetPointer(prod): %v", err)
	}
	if err := b.SetPointer([]byte("z-s1"), ptrs1[0]); err != nil {
		t.Fatalf("SetPointer(s1): %v", err)
	}
	if err := b.SetPointer([]byte("z-l2-0"), ptrs2[0]); err != nil {
		t.Fatalf("SetPointer(l2-0): %v", err)
	}
	if err := b.SetPointer([]byte("z-l2-1"), ptrs2[1]); err != nil {
		t.Fatalf("SetPointer(l2-1): %v", err)
	}
	if err := b.Write(); err != nil {
		t.Fatalf("Write: %v", err)
	}
	closeNoErr(t, b)
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	prevMaxCount := deferredRewriteSwapMaxCount
	deferredRewriteSwapMaxCount = 2
	defer func() { deferredRewriteSwapMaxCount = prevMaxCount }()

	id0 := mustRewriteLaneFileID(t, 0, 1)
	id1 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 1)
	id2 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 2)
	stats, err := d.ValueLogRewriteOnline(ctx, ValueLogRewriteOnlineOptions{
		AllowSmallRewriteLaneCoalesce: true,
		MaxSegmentBytes:               1 << 20,
	})
	if err != nil {
		t.Fatalf("expected stale-only retry without coalescing under zero thresholds, got err=%v", err)
	}
	if stats.SegmentCountReductionAborted {
		t.Fatalf("expected retry to complete cleanly without abort flag")
	}
	unref := make(map[uint32]struct{}, len(stats.SourceFileIDsUnreferenced))
	for _, id := range stats.SourceFileIDsUnreferenced {
		unref[id] = struct{}{}
	}
	if _, ok := unref[id0]; ok {
		t.Fatalf("expected unrelated fully-live producer %d untouched on stale-only retry, got unref=%v", id0, stats.SourceFileIDsUnreferenced)
	}
	if _, ok := unref[id2]; ok {
		t.Fatalf("expected fully-live coalesce peer %d untouched on stale-only retry, got unref=%v", id2, stats.SourceFileIDsUnreferenced)
	}
	if _, ok := unref[id1]; !ok {
		t.Fatalf("expected stale segment %d reclaimed on stale-only retry, got unref=%v", id1, stats.SourceFileIDsUnreferenced)
	}
	// Verify unrelated fully-live producer key still points directly to id0.
	snap := d.AcquireSnapshot()
	if snap == nil || snap.State() == nil {
		t.Fatalf("AcquireSnapshot returned nil")
	}
	entry, err := snap.GetEntryAtRoot(snap.State().RootPageID, []byte("z-prod"))
	_ = snap.Close()
	if err != nil || entry.Flags&node.FlagPointer == 0 || entry.ValuePtr.FileID != id0 {
		t.Fatalf("expected z-prod pointer preserved on %d, got flags=%#x fileID=%d err=%v", id0, entry.Flags, entry.ValuePtr.FileID, err)
	}
}

func TestValueLogRewriteOnline_FollowUpCancelAfterPublishMergesStats(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	// Pass 1: stale lane-0 producer (seq 1) + active marker (seq 2).
	ptrs0 := appendPointersInNewSegment(t, dir, 0, 1, 31_000_000, 2, func(i int) []byte {
		if i == 0 {
			return bytes.Repeat([]byte("S"), 4096)
		}
		return bytes.Repeat([]byte("D"), 4096)
	})
	_ = appendPointersInNewSegment(t, dir, 0, 2, 31_050_000, 1, func(int) []byte {
		return bytes.Repeat([]byte("Z"), 4096)
	})
	// Pass 2: two sealed small lane-253 peers (2 records each) + active marker.
	ptrs1 := appendPointersInNewSegment(t, dir, defaultRewriteLaneID, 1, 31_100_000, 2, func(i int) []byte {
		return bytes.Repeat([]byte{byte(0x41 + i)}, 1024)
	})
	ptrs2 := appendPointersInNewSegment(t, dir, defaultRewriteLaneID, 2, 31_200_000, 2, func(i int) []byte {
		return bytes.Repeat([]byte{byte(0x51 + i)}, 1024)
	})
	_ = appendPointersInNewSegment(t, dir, defaultRewriteLaneID, 3, 31_300_000, 1, func(int) []byte {
		return bytes.Repeat([]byte("M"), 1024)
	})

	b := d.NewBatch().(*Batch)
	if err := b.SetPointer([]byte("p0"), ptrs0[0]); err != nil {
		t.Fatalf("SetPointer(p0): %v", err)
	}
	for i := 0; i < 2; i++ {
		if err := b.SetPointer([]byte(fmt.Sprintf("p1-%d", i)), ptrs1[i]); err != nil {
			t.Fatalf("SetPointer(p1-%d): %v", i, err)
		}
		if err := b.SetPointer([]byte(fmt.Sprintf("p2-%d", i)), ptrs2[i]); err != nil {
			t.Fatalf("SetPointer(p2-%d): %v", i, err)
		}
	}
	if err := b.Write(); err != nil {
		t.Fatalf("Write: %v", err)
	}
	closeNoErr(t, b)
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	cancelCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	unreg := registerValueLogRewriteDeferredBatchHook(func(batchIndex int) {
		if batchIndex == 0 {
			cancel()
		}
	})
	defer unreg()

	stats, err := d.ValueLogRewriteOnline(cancelCtx, ValueLogRewriteOnlineOptions{
		BatchSize:                     1,
		MinSegmentStaleRatio:          0.30,
		MinSegmentStaleBytes:          1,
		AllowSmallRewriteLaneCoalesce: true,
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled from pass-2 publication cancel, got=%v", err)
	}
	if stats.SourceSegmentsUnreferenced != len(stats.SourceFileIDsUnreferenced) {
		t.Fatalf("expected SourceSegmentsUnreferenced (%d) == len(SourceFileIDsUnreferenced) (%d): %v",
			stats.SourceSegmentsUnreferenced, len(stats.SourceFileIDsUnreferenced), stats.SourceFileIDsUnreferenced)
	}
	if stats.SourceSegmentsStillReferenced != len(stats.SourceFileIDsStillReferenced) {
		t.Fatalf("expected SourceSegmentsStillReferenced (%d) == len(SourceFileIDsStillReferenced) (%d): %v",
			stats.SourceSegmentsStillReferenced, len(stats.SourceFileIDsStillReferenced), stats.SourceFileIDsStillReferenced)
	}
	// Pass 1 copied 1 record; pass 2 published at least 1 deferred batch before canceling.
	if stats.RecordsCopied < 2 {
		t.Fatalf("expected merged RecordsCopied >= 2 (pass 1 + pass 2 committed batch), got=%d", stats.RecordsCopied)
	}
	if stats.SegmentsAfter == 0 || stats.BytesAfter == 0 {
		t.Fatalf("expected non-zero final SegmentsAfter/BytesAfter, got segs=%d bytes=%d", stats.SegmentsAfter, stats.BytesAfter)
	}
}

func TestValueLogRewriteOnline_DeferredAbortHidesOutputFromConcurrentRefresh(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	// Two sealed small lane-253 peers with 1 live record each.
	ptrs1 := appendPointersInNewSegment(t, dir, defaultRewriteLaneID, 1, 32_100_000, 1, func(int) []byte {
		return bytes.Repeat([]byte("A"), 2048)
	})
	ptrs2 := appendPointersInNewSegment(t, dir, defaultRewriteLaneID, 2, 32_200_000, 1, func(int) []byte {
		return bytes.Repeat([]byte("B"), 2048)
	})
	b := d.NewBatch().(*Batch)
	if err := b.SetPointer([]byte("h1"), ptrs1[0]); err != nil {
		t.Fatalf("SetPointer(1): %v", err)
	}
	if err := b.SetPointer([]byte("h2"), ptrs2[0]); err != nil {
		t.Fatalf("SetPointer(2): %v", err)
	}
	if err := b.Write(); err != nil {
		t.Fatalf("Write: %v", err)
	}
	closeNoErr(t, b)
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	id1 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 1)
	id2 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 2)
	id3 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 3)

	// Simulate a concurrent RefreshValueLogSet after the deferred output file
	// (id3) is written and before cancellation aborts the deferred rewrite.
	cancelCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sawOutputHidden := false
	refreshTriggered := false
	prevHook := registerValueLogRewriteScanRootHook(func(uint64) {
		if refreshTriggered {
			return
		}
		// Only trigger once the deferred output file exists on disk.
		outPath := filepath.Join(dir, "value_vlog", fmt.Sprintf("value-l%d-%06d.log", defaultRewriteLaneID, 3))
		if _, statErr := os.Stat(outPath); statErr != nil {
			return
		}
		refreshTriggered = true
		if err := d.RefreshValueLogSet(); err != nil {
			t.Errorf("concurrent RefreshValueLogSet: %v", err)
			return
		}
		set := d.valueLogManager.CurrentSetNoRefresh()
		_, leaked := set.Files[id3]
		_ = d.valueLogManager.Release(set)
		sawOutputHidden = !leaked
		cancel()
	})
	defer prevHook()

	// Use BatchSize=1 so batch 1 writes to id3 before scanRoot/next hook?
	// Even cleaner: cancel after calling RefreshValueLogSet directly during
	// the test by forcing two roots OR checking with a second batch in the
	// same root via BatchSize=1 and hook only on root; if root hook fired once
	// before writing id3, run a direct refresh check via hidden ID helper too.
	_, err = d.ValueLogRewriteOnline(cancelCtx, ValueLogRewriteOnlineOptions{
		BatchSize:                    1,
		SourceFileIDs:                []uint32{id1, id2},
		RequireSegmentCountReduction: true,
	})
	if refreshTriggered && !sawOutputHidden {
		t.Fatalf("concurrent RefreshValueLogSet discovered unpublished deferred output %d", id3)
	}
	if refreshTriggered && !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled after abort, got=%v", err)
	}

	// Directly verify HideUnpublishedSegment/UnhideUnpublishedSegment lifecycle
	// on rewriteWriter: create deferred output, RefreshValueLogSet must NOT
	// register it, cleanup removes file and releases hidden mark.
	w := newRewriteWriter(filepath.Join(dir, "value_vlog"), defaultRewriteLaneID, 2, 1<<20)
	w.hideUnpublishedManager = d.valueLogManager
	if _, err := w.appendRawUnencodedValue(32_900_001, bytes.Repeat([]byte("H"), 1024)); err != nil {
		t.Fatalf("appendRawUnencodedValue: %v", err)
	}
	if err := w.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet with hidden deferred output: %v", err)
	}
	set := d.valueLogManager.CurrentSetNoRefresh()
	_, leaked := set.Files[id3]
	_ = d.valueLogManager.Release(set)
	if leaked {
		_ = cleanupUnpublishedRewriteWriter(w)
		t.Fatalf("expected unpublished deferred output %d hidden from RefreshValueLogSet", id3)
	}
	if err := cleanupUnpublishedRewriteWriter(w); err != nil {
		t.Fatalf("cleanupUnpublishedRewriteWriter: %v", err)
	}
	if d.valueLogManager.IsUnpublishedSegment(id3) {
		t.Fatalf("expected hidden mark released for %d after cleanupUnpublishedRewriteWriter", id3)
	}

	// Subsequent retry succeeds cleanly and consolidates id1 + id2.
	stats, err := d.ValueLogRewriteOnline(context.Background(), ValueLogRewriteOnlineOptions{
		SourceFileIDs:                []uint32{id1, id2},
		RequireSegmentCountReduction: true,
	})
	if err != nil {
		t.Fatalf("retry ValueLogRewriteOnline: %v", err)
	}
	if stats.SourceSegmentsUnreferenced != 2 {
		t.Fatalf("expected both peers consolidated on retry, got unref=%d", stats.SourceSegmentsUnreferenced)
	}
}

func TestValueLogRewrite_OptInOnlyCoalescesWithoutTouchingProducer(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	// Unrelated fully-live lane-0 producer (seq 1 + active seq 2).
	ptrs0 := appendPointersInNewSegment(t, dir, 0, 1, 33_000_000, 1, func(int) []byte {
		return bytes.Repeat([]byte("U"), 4096)
	})
	_ = appendPointersInNewSegment(t, dir, 0, 2, 33_050_000, 1, func(int) []byte {
		return bytes.Repeat([]byte("Z"), 4096)
	})
	// Two sealed small lane-253 peers (+ active seq 3).
	ptrs1 := appendPointersInNewSegment(t, dir, defaultRewriteLaneID, 1, 33_100_000, 1, func(int) []byte {
		return bytes.Repeat([]byte("P"), 4096)
	})
	ptrs2 := appendPointersInNewSegment(t, dir, defaultRewriteLaneID, 2, 33_200_000, 1, func(int) []byte {
		return bytes.Repeat([]byte("Q"), 4096)
	})
	_ = appendPointersInNewSegment(t, dir, defaultRewriteLaneID, 3, 33_300_000, 1, func(int) []byte {
		return bytes.Repeat([]byte("M"), 4096)
	})

	b := d.NewBatch().(*Batch)
	if err := b.SetPointer([]byte("u0"), ptrs0[0]); err != nil {
		t.Fatalf("SetPointer(0): %v", err)
	}
	if err := b.SetPointer([]byte("p1"), ptrs1[0]); err != nil {
		t.Fatalf("SetPointer(1): %v", err)
	}
	if err := b.SetPointer([]byte("p2"), ptrs2[0]); err != nil {
		t.Fatalf("SetPointer(2): %v", err)
	}
	if err := b.Write(); err != nil {
		t.Fatalf("Write: %v", err)
	}
	closeNoErr(t, b)
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	id0 := mustRewriteLaneFileID(t, 0, 1)
	id1 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 1)
	id2 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 2)

	// Opt-in only (with and without MinSegmentAge) must activate sparse
	// selection and live-byte estimation, selecting only [id1, id2].
	for _, minAge := range []time.Duration{0, time.Nanosecond} {
		plan, err := d.ValueLogRewritePlan(ctx, ValueLogRewriteOnlineOptions{
			AllowSmallRewriteLaneCoalesce: true,
			MinSegmentAge:                 minAge,
		})
		if err != nil {
			t.Fatalf("ValueLogRewritePlan(minAge=%v): %v", minAge, err)
		}
		if len(plan.SourceFileIDs) != 2 || plan.SourceFileIDs[0] != id1 || plan.SourceFileIDs[1] != id2 {
			t.Fatalf("plan(minAge=%v) expected [%d %d], got=%v", minAge, id1, id2, plan.SourceFileIDs)
		}
	}

	stats, err := d.ValueLogRewriteOnline(ctx, ValueLogRewriteOnlineOptions{
		AllowSmallRewriteLaneCoalesce: true,
	})
	if err != nil {
		t.Fatalf("ValueLogRewriteOnline(opt-in only): %v", err)
	}
	unref := make(map[uint32]struct{}, len(stats.SourceFileIDsUnreferenced))
	for _, id := range stats.SourceFileIDsUnreferenced {
		unref[id] = struct{}{}
	}
	if _, ok := unref[id0]; ok {
		t.Fatalf("expected unrelated fully-live producer %d untouched, got unref=%v", id0, stats.SourceFileIDsUnreferenced)
	}
	if _, ok := unref[id1]; !ok {
		t.Fatalf("expected peer %d coalesced, got unref=%v", id1, stats.SourceFileIDsUnreferenced)
	}
	if _, ok := unref[id2]; !ok {
		t.Fatalf("expected peer %d coalesced, got unref=%v", id2, stats.SourceFileIDsUnreferenced)
	}
}

func TestRewriteWriter_StableIdentityFailureCleansUpInitialAndRotatedOutputs(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	walDir := filepath.Join(dir, "value_vlog")
	if err := os.MkdirAll(walDir, 0o755); err != nil {
		t.Fatalf("mkdir value_vlog: %v", err)
	}
	injectedErr := errors.New("injected StableIdentity failure")
	prevFn := rewriteWriterStableIdentity
	defer func() { rewriteWriterStableIdentity = prevFn }()

	// Case 1: initial creation fails StableIdentity -> file removed and hidden mark released.
	id1 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 1)
	path1 := filepath.Join(walDir, fmt.Sprintf("value-l%d-%06d.log", defaultRewriteLaneID, 1))
	rewriteWriterStableIdentity = func(*valuelog.Writer) (rootpublication.StableIdentity, error) {
		return rootpublication.StableIdentity{}, injectedErr
	}
	w1 := newRewriteWriter(walDir, defaultRewriteLaneID, 0, 1<<20)
	w1.hideUnpublishedManager = d.valueLogManager
	err = w1.rotate()
	if !errors.Is(err, injectedErr) {
		t.Fatalf("initial rotate expected injected error, got=%v", err)
	}
	if _, statErr := os.Stat(path1); !os.IsNotExist(statErr) {
		t.Fatalf("expected initial output %s removed after StableIdentity failure, statErr=%v", path1, statErr)
	}
	if d.valueLogManager.IsUnpublishedSegment(id1) {
		t.Fatalf("expected hidden mark released for %d after initial StableIdentity failure", id1)
	}

	// Case 2: rotation fails StableIdentity -> cleanupUnpublishedRewriteWriter removes both files and releases hidden marks.
	calls := 0
	rewriteWriterStableIdentity = func(w *valuelog.Writer) (rootpublication.StableIdentity, error) {
		calls++
		if calls == 2 {
			return rootpublication.StableIdentity{}, injectedErr
		}
		return w.StableIdentity()
	}
	id2 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 2)
	path2 := filepath.Join(walDir, fmt.Sprintf("value-l%d-%06d.log", defaultRewriteLaneID, 2))
	w2 := newRewriteWriter(walDir, defaultRewriteLaneID, 0, 1<<20)
	w2.hideUnpublishedManager = d.valueLogManager
	if err := w2.rotate(); err != nil {
		t.Fatalf("first rotate on w2: %v", err)
	}
	err = w2.rotate()
	if !errors.Is(err, injectedErr) {
		t.Fatalf("second rotate expected injected error, got=%v", err)
	}
	if err := cleanupUnpublishedRewriteWriter(w2); err != nil {
		t.Fatalf("cleanupUnpublishedRewriteWriter(w2): %v", err)
	}
	for _, p := range []string{path1, path2} {
		if _, statErr := os.Stat(p); !os.IsNotExist(statErr) {
			t.Fatalf("expected rotated output %s removed after cleanup, statErr=%v", p, statErr)
		}
	}
	for _, id := range []uint32{id1, id2} {
		if d.valueLogManager.IsUnpublishedSegment(id) {
			t.Fatalf("expected hidden mark released for %d after rotation cleanup", id)
		}
	}
}

func TestValueLogRewriteOnline_AutomaticCoalesceExactFitMaxCopiedBytes(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	// Two fully-live sealed lane-253 peers (+ active seq 3). MaxCopiedBytes
	// equals the exact sum of record lengths (excluding 4 CRC bytes per record)
	// charged by execution; automatic selection must still select both peers.
	var exactCopyBytes int64
	for seq := uint32(1); seq <= 3; seq++ {
		val := bytes.Repeat([]byte{byte(0x60 + seq)}, 4096)
		ptrs := appendPointersInNewSegment(t, dir, defaultRewriteLaneID, seq, uint64(34_100_000+seq*100), 1, func(int) []byte { return val })
		b := d.NewBatch().(*Batch)
		if err := b.SetPointer([]byte(fmt.Sprintf("af-%d", seq)), ptrs[0]); err != nil {
			t.Fatalf("SetPointer(%d): %v", seq, err)
		}
		if err := b.Write(); err != nil {
			t.Fatalf("Write(%d): %v", seq, err)
		}
		closeNoErr(t, b)
		if seq <= 2 {
			if err := d.RefreshValueLogSet(); err != nil {
				t.Fatalf("RefreshValueLogSet(%d): %v", seq, err)
			}
			recLen, err := d.valueLogRecordLengthForRewrite(ptrs[0])
			if err != nil {
				t.Fatalf("valueLogRecordLengthForRewrite(%d): %v", seq, err)
			}
			exactCopyBytes += int64(recLen)
		}
	}
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	id1 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 1)
	id2 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 2)
	plan, err := d.ValueLogRewritePlan(ctx, ValueLogRewriteOnlineOptions{
		AllowSmallRewriteLaneCoalesce: true,
		MaxCopiedBytes:                exactCopyBytes,
	})
	if err != nil {
		t.Fatalf("ValueLogRewritePlan: %v", err)
	}
	if len(plan.SourceFileIDs) != 2 || plan.SourceFileIDs[0] != id1 || plan.SourceFileIDs[1] != id2 {
		t.Fatalf("expected automatic plan to select both exact-fit peers [%d %d] under MaxCopiedBytes=%d, got=%v", id1, id2, exactCopyBytes, plan.SourceFileIDs)
	}
	chunkPlan, err := d.ValueLogRewriteChunkPlan(ctx, ValueLogRewriteOnlineOptions{
		AllowSmallRewriteLaneCoalesce: true,
		MaxCopiedBytes:                exactCopyBytes,
	}, 1<<20)
	if err != nil {
		t.Fatalf("ValueLogRewriteChunkPlan: %v", err)
	}
	if chunkPlan.SegmentFallbackPlan == nil || len(chunkPlan.SegmentFallbackPlan.SourceFileIDs) != 2 ||
		chunkPlan.SegmentFallbackPlan.SourceFileIDs[0] != id1 || chunkPlan.SegmentFallbackPlan.SourceFileIDs[1] != id2 {
		t.Fatalf("expected chunk fallback plan to select both exact-fit peers [%d %d] under MaxCopiedBytes=%d, got=%+v", id1, id2, exactCopyBytes, chunkPlan.SegmentFallbackPlan)
	}
	csAudit, err := d.CompactStoragePlan(ctx, CompactStorageOptions{
		Mode:                          CompactStorageQuick,
		ValueLogRewriteMaxCopiedBytes: exactCopyBytes,
	})
	if err != nil {
		t.Fatalf("CompactStoragePlan: %v", err)
	}
	if len(csAudit.ValueLogRewritePlan.SourceFileIDs) != 2 ||
		csAudit.ValueLogRewritePlan.SourceFileIDs[0] != id1 || csAudit.ValueLogRewritePlan.SourceFileIDs[1] != id2 {
		t.Fatalf("expected CompactStorage audit plan to select both exact-fit peers [%d %d] under MaxCopiedBytes=%d, got=%v", id1, id2, exactCopyBytes, csAudit.ValueLogRewritePlan.SourceFileIDs)
	}
	stats, err := d.ValueLogRewriteOnline(ctx, ValueLogRewriteOnlineOptions{
		AllowSmallRewriteLaneCoalesce: true,
		MaxCopiedBytes:                exactCopyBytes,
	})
	if err != nil {
		t.Fatalf("ValueLogRewriteOnline: %v", err)
	}
	if stats.SegmentCountReductionAborted {
		t.Fatalf("expected exact-fit automatic coalescing to publish without abort")
	}
	if stats.SourceSegmentsUnreferenced != 2 {
		t.Fatalf("expected both exact-fit peers unreferenced, got=%d (ids=%v)", stats.SourceSegmentsUnreferenced, stats.SourceFileIDsUnreferenced)
	}
}

func TestPickRewriteCoalesceGroup_ContinuesPastOverCopyBudgetCandidate(t *testing.T) {
	id1 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 1)
	id2 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 2)
	id3 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 3)
	pool := []rewriteCoalesceCandidate{
		{fileID: id1, liveBytes: 1000, copyBytes: 996},
		{fileID: id2, liveBytes: 1100, copyBytes: 1096},
		{fileID: id3, liveBytes: 1200, copyBytes: 1000},
	}
	picked := selectRewriteCoalesceAdditions(pool, map[uint32]struct{}{}, 0, 0, 0, 2000, 1<<20)
	if len(picked) != 2 || picked[0] != id1 || picked[1] != id3 {
		t.Fatalf("expected [%d %d] selected by skipping over-copy-budget middle candidate %d, got=%v", id1, id3, id2, picked)
	}

	// Equal liveBytes with differing CRC-exclusive copyBytes: if the first
	// candidate strands a singleton under MaxCopiedBytes, retry starting at
	// subsequent candidates so the final two exact-fit peers are selected.
	pool2 := []rewriteCoalesceCandidate{
		{fileID: id1, liveBytes: 4096, copyBytes: 4092},
		{fileID: id2, liveBytes: 4096, copyBytes: 4088},
		{fileID: id3, liveBytes: 4096, copyBytes: 4088},
	}
	picked2 := selectRewriteCoalesceAdditions(pool2, map[uint32]struct{}{}, 0, 0, 0, 8176, 1<<20)
	if len(picked2) != 2 || picked2[0] != id2 || picked2[1] != id3 {
		t.Fatalf("expected [%d %d] selected by retrying past copy-budget singleton %d, got=%v", id2, id3, id1, picked2)
	}

	// Large decreasing copy-cost slice where no pair fits maxCopiedBytes must
	// return nil promptly via the suffix-minimum precheck (O(N), no quadratic
	// suffix rescanning).
	const bigN = 2000
	bigPool := make([]rewriteCoalesceCandidate, bigN)
	for i := 0; i < bigN; i++ {
		bigPool[i] = rewriteCoalesceCandidate{
			fileID:    mustRewriteLaneFileID(t, defaultRewriteLaneID, uint32(i+1)),
			liveBytes: 10_000,
			copyBytes: int64(9000 - i),
		}
	}
	minPairCopy := bigPool[bigN-1].copyBytes + bigPool[bigN-2].copyBytes
	if got := selectRewriteCoalesceAdditions(bigPool, map[uint32]struct{}{}, 0, 0, 0, minPairCopy-1, 1<<20); len(got) != 0 {
		t.Fatalf("expected nil when no pair fits tight budget %d across %d decreasing candidates, got=%v", minPairCopy-1, bigN, got)
	}
	// Exact-fit smallest final pair must still be found when the budget allows it.
	if got := selectRewriteCoalesceAdditions(bigPool, map[uint32]struct{}{}, 0, 0, 0, minPairCopy, 1<<20); len(got) != 2 || got[0] != bigPool[bigN-2].fileID || got[1] != bigPool[bigN-1].fileID {
		t.Fatalf("expected final exact-fit pair [%d %d] under budget %d, got=%v", bigPool[bigN-2].fileID, bigPool[bigN-1].fileID, minPairCopy, got)
	}

	// Conflicting maxSourceBytes + maxCopiedBytes: 2,000 segments with
	// liveBytes=1_000_000 and decreasing copyBytes, plus a final outlier with
	// liveBytes=1_000_001 and copyBytes=940_001 that satisfies maxCopiedBytes
	// with earlier candidates but violates maxSourceBytes=2_000_000.
	// Prefix min + binary search must return nil without quadratic rescans.
	conflictPool := make([]rewriteCoalesceCandidate, bigN+1)
	for i := 0; i < bigN; i++ {
		conflictPool[i] = rewriteCoalesceCandidate{
			fileID:    mustRewriteLaneFileID(t, defaultRewriteLaneID, uint32(i+1)),
			liveBytes: 1_000_000,
			copyBytes: int64(999_000 - i),
		}
	}
	conflictPool[bigN] = rewriteCoalesceCandidate{
		fileID:    mustRewriteLaneFileID(t, defaultRewriteLaneID, uint32(bigN+1)),
		liveBytes: 1_000_001,
		copyBytes: 940_001,
	}
	if got := selectRewriteCoalesceAdditions(conflictPool, map[uint32]struct{}{}, 0, 0, 2_000_000, 1_940_000, 4<<20); len(got) != 0 {
		t.Fatalf("expected nil under conflicting source/copy budgets, got=%v", got)
	}

	// Peer-ratio reset inside pickRewriteCoalesceGroupOnce must update
	// minTriedCopyBytes from the actual retained seed (4092), NOT the
	// discarded tiny outlier (96), so the balanced final pair (4088, 4088)
	// is still selected under MaxCopiedBytes=8176.
	id0 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 10)
	resetPool := []rewriteCoalesceCandidate{
		{fileID: id0, liveBytes: 100, copyBytes: 96},
		{fileID: id1, liveBytes: 4096, copyBytes: 4092},
		{fileID: id2, liveBytes: 4096, copyBytes: 4088},
		{fileID: id3, liveBytes: 4096, copyBytes: 4088},
	}
	if got := selectRewriteCoalesceAdditions(resetPool, map[uint32]struct{}{}, 0, 0, 0, 8176, 1<<20); len(got) != 2 || got[0] != id2 || got[1] != id3 {
		t.Fatalf("expected balanced pair [%d %d] after peer-ratio reset, got=%v", id2, id3, got)
	}

	// Tiny outlier at index 0 must NOT poison RMQ feasibility checks for
	// later suffixes [start+1, r] (preventing quadratic rescans in the
	// peer-ratio-guarded pass where outlier cannot pair with large peers).
	outlierPool := make([]rewriteCoalesceCandidate, bigN+1)
	outlierPool[0] = rewriteCoalesceCandidate{
		fileID:    mustRewriteLaneFileID(t, defaultRewriteLaneID, 1),
		liveBytes: 1_000,
		copyBytes: 996,
	}
	for i := 0; i < bigN; i++ {
		outlierPool[i+1] = rewriteCoalesceCandidate{
			fileID:    mustRewriteLaneFileID(t, defaultRewriteLaneID, uint32(i+2)),
			liveBytes: 1_000_000,
			copyBytes: int64(999_000 - i),
		}
	}
	if got := pickRewriteCoalesceGroup(outlierPool, 0, 0, 0, 0, 0, 1_100_000, -1, 4<<20, false); len(got) != 0 {
		t.Fatalf("expected nil with tiny outlier + 2000 large decreasing peers under 1.1MB copy budget (guarded pass), got=%v", got)
	}
}

func TestValueLogRewriteOnline_MixedSwapCapChargesDiscardedCopyBytesOnRetry(t *testing.T) {
	ctx := context.Background()
	setup := func(t *testing.T) (*DB, uint32, uint32, int64, int64) {
		t.Helper()
		dir := t.TempDir()
		d, err := Open(Options{Dir: dir})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		t.Cleanup(func() { _ = d.Close() })

		// seq 1: stale lane-253 peer (1 live 1024B record + 1 dead 2048B record -> >50% stale).
		ptrs1 := appendPointersInNewSegment(t, dir, defaultRewriteLaneID, 1, 51_100_000, 2, func(i int) []byte {
			if i == 0 {
				return bytes.Repeat([]byte{0x71}, 1024)
			}
			return bytes.Repeat([]byte{0x72}, 2048)
		})
		// seq 2: fully-live lane-253 peer (2 live 1024B records).
		ptrs2 := appendPointersInNewSegment(t, dir, defaultRewriteLaneID, 2, 51_200_000, 2, func(i int) []byte {
			return bytes.Repeat([]byte{byte(0x81 + i)}, 1024)
		})
		// seq 3: active lane-253 segment so seq 1 and seq 2 are sealed.
		ptrs3 := appendPointersInNewSegment(t, dir, defaultRewriteLaneID, 3, 51_300_000, 1, func(int) []byte {
			return bytes.Repeat([]byte{0x91}, 512)
		})
		b := d.NewBatch().(*Batch)
		if err := b.SetPointer([]byte("s1-live"), ptrs1[0]); err != nil {
			t.Fatalf("SetPointer s1-live: %v", err)
		}
		if err := b.SetPointer([]byte("s2-0"), ptrs2[0]); err != nil {
			t.Fatalf("SetPointer s2-0: %v", err)
		}
		if err := b.SetPointer([]byte("s2-1"), ptrs2[1]); err != nil {
			t.Fatalf("SetPointer s2-1: %v", err)
		}
		if err := b.SetPointer([]byte("s3-act"), ptrs3[0]); err != nil {
			t.Fatalf("SetPointer s3-act: %v", err)
		}
		if err := b.Write(); err != nil {
			t.Fatalf("Write: %v", err)
		}
		closeNoErr(t, b)
		if err := d.RefreshValueLogSet(); err != nil {
			t.Fatalf("RefreshValueLogSet: %v", err)
		}
		id1 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 1)
		id2 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 2)
		staleCopy := int64(ptrs1[0].Length)
		totalLiveCopy := int64(ptrs1[0].Length) + int64(ptrs2[0].Length) + int64(ptrs2[1].Length)
		return d, id1, id2, staleCopy, totalLiveCopy
	}

	prevMaxCount := deferredRewriteSwapMaxCount
	deferredRewriteSwapMaxCount = 2
	defer func() { deferredRewriteSwapMaxCount = prevMaxCount }()

	// Case 1: measure discarded bytes on a mixed swap-cap abort when MaxCopiedBytes
	// fits the mixed group but swap cap triggers after 2 completed batches.
	d1, id1, _, _, _ := setup(t)
	statsUnbounded, err := d1.ValueLogRewriteOnline(ctx, ValueLogRewriteOnlineOptions{
		MinSegmentStaleRatio:          0.30,
		MinSegmentStaleBytes:          1,
		AllowSmallRewriteLaneCoalesce: true,
		BatchSize:                     1,
	})
	if err != nil {
		t.Fatalf("unbounded mixed cap retry: %v", err)
	}
	if statsUnbounded.DiscardedValueBytesCopied <= 0 {
		t.Fatalf("expected DiscardedValueBytesCopied > 0 after swap-cap abort, got=%+v", statsUnbounded)
	}
	if statsUnbounded.RecordsCopied != 1 || statsUnbounded.SourceSegmentsUnreferenced != 1 || statsUnbounded.SourceFileIDsUnreferenced[0] != id1 {
		t.Fatalf("expected stale peer [%d] reclaimed on retry, got=%+v", id1, statsUnbounded)
	}

	// Case 2: stale peer has 2 live records (1024B each + 4096B dead) and
	// livePeer has 1 live record (1024B). Under MaxCopiedBytes equal to the
	// combined live copy bytes, pass 1 selects both, copies 2 records before
	// hitting deferredRewriteSwapMaxCount=2, discards them, and the stale-only
	// retry MUST run with the reduced budget (enough for only 1 of stalePeer's
	// 2 live records, NOT both!).
	dir2 := t.TempDir()
	d2, err := Open(Options{Dir: dir2})
	if err != nil {
		t.Fatalf("Open d2: %v", err)
	}
	t.Cleanup(func() { _ = d2.Close() })
	p1 := appendPointersInNewSegment(t, dir2, defaultRewriteLaneID, 1, 52_100_000, 3, func(i int) []byte {
		if i < 2 {
			return bytes.Repeat([]byte{byte(0x71 + i)}, 1024)
		}
		return bytes.Repeat([]byte{0x73}, 4096)
	})
	p2 := appendPointersInNewSegment(t, dir2, defaultRewriteLaneID, 2, 52_200_000, 1, func(int) []byte {
		return bytes.Repeat([]byte{0x81}, 1024)
	})
	p3 := appendPointersInNewSegment(t, dir2, defaultRewriteLaneID, 3, 52_300_000, 1, func(int) []byte {
		return bytes.Repeat([]byte{0x91}, 512)
	})
	b2 := d2.NewBatch().(*Batch)
	for k, p := range map[string]page.ValuePtr{"r1-0": p1[0], "r1-1": p1[1], "r2-0": p2[0], "r3-act": p3[0]} {
		if err := b2.SetPointer([]byte(k), p); err != nil {
			t.Fatalf("SetPointer %s: %v", k, err)
		}
	}
	if err := b2.Write(); err != nil {
		t.Fatalf("Write d2: %v", err)
	}
	closeNoErr(t, b2)
	if err := d2.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet d2: %v", err)
	}
	// Exact copy bytes per record (header + payload, excluding 4-byte CRC).
	id2_1 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 1)
	id2_2 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 2)
	d2Set := d2.valueLogManager.CurrentSetNoRefresh()
	if d2Set == nil {
		t.Fatalf("CurrentSetNoRefresh d2 returned nil")
	}
	_, copyByFile2, err := d2.estimateValueLogLiveAndCopyBytesBySegment(ctx)
	_ = d2.valueLogManager.Release(d2Set)
	if err != nil {
		t.Fatalf("estimateValueLogLiveAndCopyBytesBySegment d2: %v", err)
	}
	exactMixedBudget := copyByFile2[id2_1] + copyByFile2[id2_2]
	if exactMixedBudget <= 0 {
		t.Fatalf("expected positive exactMixedBudget, got=%d (copyByFile=%v)", exactMixedBudget, copyByFile2)
	}
	statsTight, err := d2.ValueLogRewriteOnline(ctx, ValueLogRewriteOnlineOptions{
		MinSegmentStaleRatio:          0.30,
		MinSegmentStaleBytes:          1,
		AllowSmallRewriteLaneCoalesce: true,
		BatchSize:                     1,
		MaxCopiedBytes:                exactMixedBudget,
	})
	if err != nil {
		t.Fatalf("tight mixed cap retry: %v", err)
	}
	if statsTight.DiscardedValueBytesCopied <= 0 {
		t.Fatalf("expected DiscardedValueBytesCopied > 0 after mixed swap-cap abort, got=%+v", statsTight)
	}
	if statsTight.RecordsCopied != 1 {
		t.Fatalf("expected retry budget reduced by discarded=%d (totalBudget=%d) to copy only 1 of 2 stale records, got RecordsCopied=%d stats=%+v",
			statsTight.DiscardedValueBytesCopied, exactMixedBudget, statsTight.RecordsCopied, statsTight)
	}
	if statsTight.DiscardedValueBytesCopied+statsTight.SourceBytesProcessed > exactMixedBudget {
		t.Fatalf("expected discarded (%d) + retry processed (%d) <= MaxCopiedBytes (%d)",
			statsTight.DiscardedValueBytesCopied, statsTight.SourceBytesProcessed, exactMixedBudget)
	}

	// Case 3: smaller live peer (512B) + stale peer with two larger live
	// records (1024B each + 4096B dead). After discarding the two 1024B
	// records, remaining budget equals only the 512B live peer (< 1024B
	// first stale record). Strict first-record enforcement MUST reject the
	// first stale record so discarded + processed <= MaxCopiedBytes.
	dir3 := t.TempDir()
	d3, err := Open(Options{Dir: dir3})
	if err != nil {
		t.Fatalf("Open d3: %v", err)
	}
	t.Cleanup(func() { _ = d3.Close() })
	q1 := appendPointersInNewSegment(t, dir3, defaultRewriteLaneID, 1, 53_100_000, 3, func(i int) []byte {
		if i < 2 {
			return bytes.Repeat([]byte{byte(0x41 + i)}, 1024)
		}
		return bytes.Repeat([]byte{0x43}, 4096)
	})
	q2 := appendPointersInNewSegment(t, dir3, defaultRewriteLaneID, 2, 53_200_000, 1, func(int) []byte {
		return bytes.Repeat([]byte{0x51}, 512)
	})
	q3 := appendPointersInNewSegment(t, dir3, defaultRewriteLaneID, 3, 53_300_000, 1, func(int) []byte {
		return bytes.Repeat([]byte{0x61}, 512)
	})
	b3 := d3.NewBatch().(*Batch)
	for k, p := range map[string]page.ValuePtr{"q1-0": q1[0], "q1-1": q1[1], "q2-0": q2[0], "q3-act": q3[0]} {
		if err := b3.SetPointer([]byte(k), p); err != nil {
			t.Fatalf("SetPointer %s: %v", k, err)
		}
	}
	if err := b3.Write(); err != nil {
		t.Fatalf("Write d3: %v", err)
	}
	closeNoErr(t, b3)
	if err := d3.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet d3: %v", err)
	}
	id3_1 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 1)
	id3_2 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 2)
	d3Set := d3.valueLogManager.CurrentSetNoRefresh()
	if d3Set == nil {
		t.Fatalf("CurrentSetNoRefresh d3 returned nil")
	}
	_, copyByFile3, err := d3.estimateValueLogLiveAndCopyBytesBySegment(ctx)
	_ = d3.valueLogManager.Release(d3Set)
	if err != nil {
		t.Fatalf("estimateValueLogLiveAndCopyBytesBySegment d3: %v", err)
	}
	smallerPeerBudget := copyByFile3[id3_1] + copyByFile3[id3_2]
	if copyByFile3[id3_2] >= copyByFile3[id3_1]/2 {
		t.Fatalf("expected smaller live peer (%d) < single stale record (~%d)", copyByFile3[id3_2], copyByFile3[id3_1]/2)
	}
	statsStrict, err := d3.ValueLogRewriteOnline(ctx, ValueLogRewriteOnlineOptions{
		MinSegmentStaleRatio:          0.30,
		MinSegmentStaleBytes:          1,
		AllowSmallRewriteLaneCoalesce: true,
		BatchSize:                     1,
		MaxCopiedBytes:                smallerPeerBudget,
	})
	if err != nil {
		t.Fatalf("strict first-record mixed cap retry: %v", err)
	}
	if statsStrict.DiscardedValueBytesCopied <= 0 {
		t.Fatalf("expected DiscardedValueBytesCopied > 0 on strict retry case, got=%+v", statsStrict)
	}
	if statsStrict.RecordsCopied != 0 || statsStrict.SourceBytesProcessed != 0 {
		t.Fatalf("expected retry to reject first 1024B stale record under remaining ~512B budget, got RecordsCopied=%d SourceBytesProcessed=%d stats=%+v",
			statsStrict.RecordsCopied, statsStrict.SourceBytesProcessed, statsStrict)
	}
	if statsStrict.DiscardedValueBytesCopied+statsStrict.SourceBytesProcessed > smallerPeerBudget {
		t.Fatalf("expected discarded (%d) + processed (%d) <= MaxCopiedBytes (%d)",
			statsStrict.DiscardedValueBytesCopied, statsStrict.SourceBytesProcessed, smallerPeerBudget)
	}

	// Second identical invocation MUST suppress the cached mixed group while
	// keeping the stale peer eligible so reclamation makes progress instead of
	// repeating the same zero-progress swap-cap discard loop.
	statsSecond, err := d3.ValueLogRewriteOnline(ctx, ValueLogRewriteOnlineOptions{
		MinSegmentStaleRatio:          0.30,
		MinSegmentStaleBytes:          1,
		AllowSmallRewriteLaneCoalesce: true,
		BatchSize:                     1,
		MaxCopiedBytes:                smallerPeerBudget,
	})
	if err != nil {
		t.Fatalf("second mixed cap invocation: %v", err)
	}
	if statsSecond.DiscardedValueBytesCopied != 0 {
		t.Fatalf("expected cached mixed group suppressed with 0 discarded bytes on pass 2, got=%+v", statsSecond)
	}
	if statsSecond.RecordsCopied != 2 || statsSecond.SourceSegmentsUnreferenced != 1 || statsSecond.SourceFileIDsUnreferenced[0] != id3_1 {
		t.Fatalf("expected stale peer [%d] reclaimed on pass 2, got=%+v", id3_1, statsSecond)
	}
}

func TestValueLogRewriteOnline_DeferredAbortOnReadErrorTransfersDiscardedCopyBytes(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	// Two small lane-253 segments plus active seq 3.
	p1 := appendPointersInNewSegment(t, dir, defaultRewriteLaneID, 1, 54_100_000, 1, func(int) []byte {
		return bytes.Repeat([]byte{0xA1}, 1024)
	})
	p2 := appendPointersInNewSegment(t, dir, defaultRewriteLaneID, 2, 54_200_000, 1, func(int) []byte {
		return bytes.Repeat([]byte{0xA2}, 1024)
	})
	p3 := appendPointersInNewSegment(t, dir, defaultRewriteLaneID, 3, 54_300_000, 1, func(int) []byte {
		return bytes.Repeat([]byte{0xA3}, 512)
	})
	b := d.NewBatch().(*Batch)
	if err := b.SetPointer([]byte("a-first"), p1[0]); err != nil {
		t.Fatalf("SetPointer a-first: %v", err)
	}
	if err := b.SetPointer([]byte("z-second"), p2[0]); err != nil {
		t.Fatalf("SetPointer z-second: %v", err)
	}
	if err := b.SetPointer([]byte("z-active"), p3[0]); err != nil {
		t.Fatalf("SetPointer z-active: %v", err)
	}
	if err := b.Write(); err != nil {
		t.Fatalf("Write: %v", err)
	}
	closeNoErr(t, b)
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	id1 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 1)
	id2 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 2)
	// Truncate the second segment after RefreshValueLogSet so batch 1 copies
	// record 1 into unpublished deferred output and reading record 2 fails.
	seg2Path := filepath.Join(dir, "value_vlog", "value-l253-000002.log")
	if err := os.Truncate(seg2Path, 10); err != nil {
		t.Fatalf("Truncate seg2: %v", err)
	}

	stats, err := d.ValueLogRewriteOnline(ctx, ValueLogRewriteOnlineOptions{
		SourceFileIDs:                []uint32{id1, id2},
		RequireSegmentCountReduction: true,
		BatchSize:                    1,
	})
	if err == nil {
		t.Fatalf("expected read error from truncated second segment, got nil (stats=%+v)", stats)
	}
	if stats.RecordsCopied != 0 || stats.ValueRecordsCopied != 0 || stats.ValueBytesCopied != 0 || stats.SourceBytesProcessed != 0 {
		t.Fatalf("expected published copy counters reset after pre-publication failure, got=%+v", stats)
	}
	if stats.DiscardedValueBytesCopied <= 0 {
		t.Fatalf("expected DiscardedValueBytesCopied > 0 for batch 1 work discarded on read error, got=%+v", stats)
	}
	entries, readErr := os.ReadDir(filepath.Join(dir, "value_vlog"))
	if readErr != nil {
		t.Fatalf("ReadDir value_vlog: %v", readErr)
	}
	if len(entries) != 3 {
		t.Fatalf("expected no leaked temp segments after read-error abort (3 files), got=%d", len(entries))
	}
}

func TestValueLogRewriteOnline_FollowUpCoalesceSkipsLiveEstimateWithoutTwoEligiblePeers(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	// Lane 0 stale segment whose incompressible live record (600 KiB) exceeds
	// half of MaxSegmentBytes (1 MiB -> 512 KiB), so rewriting it creates an
	// oversized active lane-253 output.
	incomp := make([]byte, 600<<10)
	for i := range incomp {
		incomp[i] = byte((i*31 + 17) ^ (i >> 8) ^ (i >> 16))
	}
	dead := make([]byte, 700<<10)
	for i := range dead {
		dead[i] = byte((i*29 + 7) ^ (i >> 9) ^ (i >> 15))
	}
	pLane0 := appendPointersInNewSegment(t, dir, 0, 1, 61_100_000, 2, func(i int) []byte {
		if i == 0 {
			return incomp
		}
		return dead
	})
	// Keep lane 0 seq 1 sealed behind active seq 2.
	pLane0Act := appendPointersInNewSegment(t, dir, 0, 2, 61_150_000, 1, func(int) []byte {
		return bytes.Repeat([]byte{0xC1}, 512)
	})
	// One small sealed lane-253 peer (4 KiB) + one oversized previous active
	// lane-253 segment (600 KiB) -> only 1 eligible small sealed peer exists.
	pSmall := appendPointersInNewSegment(t, dir, defaultRewriteLaneID, 1, 61_200_000, 1, func(int) []byte {
		return bytes.Repeat([]byte{0xB1}, 4096)
	})
	pOversize := appendPointersInNewSegment(t, dir, defaultRewriteLaneID, 2, 61_300_000, 1, func(int) []byte {
		return incomp
	})
	b := d.NewBatch().(*Batch)
	if err := b.SetPointer([]byte("l0-live"), pLane0[0]); err != nil {
		t.Fatalf("SetPointer l0-live: %v", err)
	}
	if err := b.SetPointer([]byte("l0-act"), pLane0Act[0]); err != nil {
		t.Fatalf("SetPointer l0-act: %v", err)
	}
	if err := b.SetPointer([]byte("s-small"), pSmall[0]); err != nil {
		t.Fatalf("SetPointer s-small: %v", err)
	}
	if err := b.SetPointer([]byte("s-big"), pOversize[0]); err != nil {
		t.Fatalf("SetPointer s-big: %v", err)
	}
	if err := b.Write(); err != nil {
		t.Fatalf("Write: %v", err)
	}
	closeNoErr(t, b)
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	var liveEstimateCalls int
	unregister := registerRewritePlanLiveEstimateHook(func() {
		liveEstimateCalls++
	})
	defer unregister()

	stats, err := d.ValueLogRewriteOnline(ctx, ValueLogRewriteOnlineOptions{
		MaxSegmentBytes:               1 << 20,
		MinSegmentStaleRatio:          0.30,
		MinSegmentStaleBytes:          1,
		AllowSmallRewriteLaneCoalesce: true,
	})
	if err != nil {
		t.Fatalf("ValueLogRewriteOnline: %v", err)
	}
	if stats.RecordsCopied != 1 {
		t.Fatalf("expected 1 stale lane-0 record rewritten, got RecordsCopied=%d (stats=%+v)", stats.RecordsCopied, stats)
	}
	if liveEstimateCalls != 1 {
		t.Fatalf("expected only 1 live-byte estimation (follow-up skipped with <2 eligible small lane-253 peers), got=%d", liveEstimateCalls)
	}
}

func TestHasSmallRewriteLaneCoalesceCandidates_SkipsDuringSaturationCooldown(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	// One stale lane-0 segment (behind active marker) + two small sealed
	// lane-253 peers (behind active lane-253 marker).
	incomp := make([]byte, 600<<10)
	for i := range incomp {
		incomp[i] = byte((i*37 + 13) ^ (i >> 8))
	}
	dead := make([]byte, 700<<10)
	for i := range dead {
		dead[i] = byte((i*23 + 19) ^ (i >> 9))
	}
	pLane0 := appendPointersInNewSegment(t, dir, 0, 1, 93_100_000, 2, func(i int) []byte {
		if i == 0 {
			return incomp
		}
		return dead
	})
	pLane0Act := appendPointersInNewSegment(t, dir, 0, 2, 93_150_000, 1, func(int) []byte {
		return bytes.Repeat([]byte{0xD1}, 512)
	})
	p1 := appendPointersInNewSegment(t, dir, defaultRewriteLaneID, 1, 93_200_000, 1, func(int) []byte {
		return bytes.Repeat([]byte{0xE1}, 4096)
	})
	p2 := appendPointersInNewSegment(t, dir, defaultRewriteLaneID, 2, 93_300_000, 1, func(int) []byte {
		return bytes.Repeat([]byte{0xE2}, 4096)
	})
	pAct := appendPointersInNewSegment(t, dir, defaultRewriteLaneID, 3, 93_400_000, 1, func(int) []byte {
		return bytes.Repeat([]byte{0xE3}, 4096)
	})
	b := d.NewBatch().(*Batch)
	for k, p := range map[string]page.ValuePtr{
		"sat-l0":   pLane0[0],
		"sat-l0-a": pLane0Act[0],
		"sat-p1":   p1[0],
		"sat-p2":   p2[0],
		"sat-act":  pAct[0],
	} {
		if err := b.SetPointer([]byte(k), p); err != nil {
			t.Fatalf("SetPointer(%s): %v", k, err)
		}
	}
	if err := b.Write(); err != nil {
		t.Fatalf("Write: %v", err)
	}
	closeNoErr(t, b)
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	opts := ValueLogRewriteOnlineOptions{
		MaxSegmentBytes:               1 << 20,
		MinSegmentStaleRatio:          0.30,
		MinSegmentStaleBytes:          1,
		AllowSmallRewriteLaneCoalesce: true,
	}
	if !d.HasSmallRewriteLaneCoalesceCandidates(opts) {
		t.Fatalf("expected candidates available before saturation cooldown")
	}

	// Activate saturation cooldown: HasSmallRewriteLaneCoalesceCandidates must
	// return false and follow-up coalescing must skip its live-byte scan.
	d.rewriteCoalesceSkipMu.Lock()
	d.rewriteCoalesceSaturatedUntil = time.Now().Add(time.Minute)
	d.rewriteCoalesceSkipMu.Unlock()
	if d.HasSmallRewriteLaneCoalesceCandidates(opts) {
		t.Fatalf("expected HasSmallRewriteLaneCoalesceCandidates=false during saturation cooldown")
	}

	var liveEstimateCalls int
	unregister := registerRewritePlanLiveEstimateHook(func() {
		liveEstimateCalls++
	})
	defer unregister()

	stats, err := d.ValueLogRewriteOnline(ctx, opts)
	if err != nil {
		t.Fatalf("ValueLogRewriteOnline(during cooldown): %v", err)
	}
	if stats.RecordsCopied != 1 {
		t.Fatalf("expected only stale lane-0 record rewritten during cooldown, got=%+v", stats)
	}
	if liveEstimateCalls != 1 {
		t.Fatalf("expected only 1 live-byte estimation (follow-up skipped during cooldown), got=%d", liveEstimateCalls)
	}

	// Once cooldown expires, candidates are visible again.
	d.rewriteCoalesceSkipMu.Lock()
	d.rewriteCoalesceSaturatedUntil = time.Now().Add(-time.Second)
	d.rewriteCoalesceSkipMu.Unlock()
	if !d.HasSmallRewriteLaneCoalesceCandidates(opts) {
		t.Fatalf("expected candidates visible again after saturation cooldown expires")
	}
}

func TestValueLogRewriteOnline_MixedPlanEnforcesReductionWhenOnlyCoalescePeersContribute(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name   string
		minAge time.Duration
	}{
		{name: "without_min_age", minAge: 0},
		{name: "with_min_age", minAge: 30 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			d, err := Open(Options{
				Dir:      dir,
				ValueLog: ValueLogOptions{Compression: ValueLogCompressionBlock, BlockCodec: ValueLogBlockZSTD},
			})
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			defer func() { _ = d.Close() }()

			vlogDir := filepath.Join(dir, "value_vlog")
			if err := os.MkdirAll(vlogDir, 0o755); err != nil {
				t.Fatalf("mkdir value_vlog: %v", err)
			}
			writeSeg := func(seq uint32, rid uint64, val []byte, compressed bool) (uint32, page.ValuePtr) {
				fileID := mustRewriteLaneFileID(t, defaultRewriteLaneID, seq)
				segPath := filepath.Join(vlogDir, fmt.Sprintf("value-l%d-%06d.log", defaultRewriteLaneID, seq))
				w, err := valuelog.NewWriter(segPath, fileID)
				if err != nil {
					t.Fatalf("NewWriter(%d): %v", seq, err)
				}
				if compressed {
					w.SetBlockCompression(valuelog.BlockCodecZSTD, true)
				}
				ptrs, err := w.AppendFrame(0, nil, []valuelog.Record{{RID: rid, Value: val}})
				if err != nil {
					_ = w.Close()
					t.Fatalf("AppendFrame(%d): %v", seq, err)
				}
				if err := w.Sync(); err != nil {
					_ = w.Close()
					t.Fatalf("Sync(%d): %v", seq, err)
				}
				if err := w.Close(); err != nil {
					t.Fatalf("Close(%d): %v", seq, err)
				}
				if tc.minAge > 0 {
					oldTime := time.Now().Add(-2 * time.Minute)
					if err := os.Chtimes(segPath, oldTime, oldTime); err != nil {
						t.Fatalf("Chtimes(%d): %v", seq, err)
					}
				}
				registerTestValueLogProducer(t, dir, segPath, fileID)
				return fileID, ptrs[0]
			}

			// seg 1 (stale A): unreferenced on disk.
			idA, _ := writeSeg(1, 91_100_001, bytes.Repeat([]byte("A"), 4096), false)
			// seg 2 & 3 (CoalesceOnly B & C): compressed 1 MiB decoded each -> rewriting
			// them together under a 1 MiB output target emits 2 segments (no reduction).
			idB, pB := writeSeg(2, 91_200_001, bytes.Repeat([]byte("B"), 1<<20), true)
			idC, pC := writeSeg(3, 91_300_001, bytes.Repeat([]byte("C"), 1<<20), true)
			b := d.NewBatch().(*Batch)
			if err := b.SetPointer([]byte("mp-b"), pB); err != nil {
				t.Fatalf("SetPointer mp-b: %v", err)
			}
			if err := b.SetPointer([]byte("mp-c"), pC); err != nil {
				t.Fatalf("SetPointer mp-c: %v", err)
			}
			if err := b.Write(); err != nil {
				t.Fatalf("Write: %v", err)
			}
			closeNoErr(t, b)
			if err := d.RefreshValueLogSet(); err != nil {
				t.Fatalf("RefreshValueLogSet: %v", err)
			}

			stats, err := d.ValueLogRewriteOnline(ctx, ValueLogRewriteOnlineOptions{
				SourceFileIDs:                      []uint32{idA, idB, idC},
				MaxSegmentBytes:                    1 << 20,
				MinSegmentAge:                      tc.minAge,
				RequireMultipleContributingSources: true,
				RequiredContributingPeerIDs:        []uint32{idA, idB, idC},
				CoalesceOnlySourceFileIDs:          []uint32{idB, idC},
			})
			if err != nil {
				t.Fatalf("ValueLogRewriteOnline(mixed only-peers-contribute): %v", err)
			}
			if !stats.SegmentCountReductionAborted || stats.RecordsCopied != 0 {
				t.Fatalf("expected non-reducing abort when only CoalesceOnly peers [B, C] contributed, got=%+v", stats)
			}
			if stats.DiscardedValueBytesCopied <= 0 || stats.DiscardedValueBytesCopied >= 64<<10 {
				t.Fatalf("expected encoded discarded bytes (0 < x < 64KiB), got=%d", stats.DiscardedValueBytesCopied)
			}
			if got := len(d.snapshotRewriteCoalesceSkipGroups()); got != 1 {
				t.Fatalf("expected non-reducible [B, C] subset cached in skip groups, got=%d", got)
			}
			// Original pointers must remain on [idB, idC].
			snap := d.AcquireSnapshot()
			defer func() { _ = snap.Close() }()
			for _, key := range []string{"mp-b", "mp-c"} {
				val, err := snap.Get([]byte(key))
				if err != nil {
					t.Fatalf("Get(%s): %v", key, err)
				}
				if len(val) != 1<<20 {
					t.Fatalf("Get(%s): len=%d want=%d", key, len(val), 1<<20)
				}
			}
			// Second pass on [idB, idC] directly hits the skip cache recorded from the
			// mixed-plan abort without recopying.
			stats2, err := d.ValueLogRewriteOnline(ctx, ValueLogRewriteOnlineOptions{
				SourceFileIDs:                []uint32{idB, idC},
				MaxSegmentBytes:              1 << 20,
				MinSegmentAge:                tc.minAge,
				RequireSegmentCountReduction: true,
			})
			if err != nil {
				t.Fatalf("ValueLogRewriteOnline(pass2 [B, C]): %v", err)
			}
			if !stats2.SegmentCountReductionAborted || stats2.RecordsCopied != 0 || stats2.DiscardedValueBytesCopied != 0 {
				t.Fatalf("expected immediate skip-cache hit on [B, C], got=%+v", stats2)
			}
		})
	}
}

func TestMergeValueLogRewriteFollowUpStats_ClearsPartialSourceBytes(t *testing.T) {
	// Pass 1 copied records without tracking SourceBytesProcessed (e.g.
	// MaxCopiedBytes == 0); follow-up tracked SourceBytesProcessed. Merge must
	// clear SourceBytesProcessed to 0 rather than returning a partial sum.
	dst := ValueLogRewriteStats{
		RecordsCopied:           4,
		ValueRecordsCopied:      4,
		ValueBytesCopied:        4096,
		SourceSegmentsRequested: 1,
		SourceBytesProcessed:    0,
	}
	src := ValueLogRewriteStats{
		RecordsCopied:           2,
		ValueRecordsCopied:      2,
		ValueBytesCopied:        2048,
		SourceSegmentsRequested: 2,
		SourceBytesProcessed:    2100,
	}
	mergeValueLogRewriteFollowUpStats(&dst, src)
	if dst.RecordsCopied != 6 || dst.ValueBytesCopied != 6144 {
		t.Fatalf("unexpected merged totals: %+v", dst)
	}
	if dst.SourceBytesProcessed != 0 {
		t.Fatalf("expected partial SourceBytesProcessed cleared to 0, got=%d", dst.SourceBytesProcessed)
	}

	// Symmetric case: pass 1 tracked, pass 2 untracked.
	dst2 := ValueLogRewriteStats{
		RecordsCopied:        3,
		SourceBytesProcessed: 3000,
	}
	src2 := ValueLogRewriteStats{
		RecordsCopied:        1,
		SourceBytesProcessed: 0,
	}
	mergeValueLogRewriteFollowUpStats(&dst2, src2)
	if dst2.SourceBytesProcessed != 0 {
		t.Fatalf("expected symmetric partial SourceBytesProcessed cleared to 0, got=%d", dst2.SourceBytesProcessed)
	}

	// When both passes track source bytes, sums are preserved.
	dst3 := ValueLogRewriteStats{
		RecordsCopied:        3,
		SourceBytesProcessed: 3000,
	}
	src3 := ValueLogRewriteStats{
		RecordsCopied:        2,
		SourceBytesProcessed: 2100,
	}
	mergeValueLogRewriteFollowUpStats(&dst3, src3)
	if dst3.SourceBytesProcessed != 5100 {
		t.Fatalf("expected tracked SourceBytesProcessed sum=5100, got=%d", dst3.SourceBytesProcessed)
	}

	// Overlapping source ID reconciliation: pass 1 left idB still referenced,
	// and follow-up reclaimed [idB, idC]. Final lists must be disjoint with
	// follow-up winning for idB, and counts/bytes deduplicated per distinct ID.
	const (
		idA = uint32(101)
		idB = uint32(102)
		idC = uint32(103)
	)
	dstOv := ValueLogRewriteStats{
		RecordsCopied:                 2,
		SourceSegmentsRequested:       2,
		SourceSegmentsStillReferenced: 1,
		SourceSegmentsUnreferenced:    1,
		SourceBytesRequested:          3000,
		SourceBytesStillReferenced:    2000,
		SourceBytesUnreferenced:       1000,
		SourceFileIDsStillReferenced:  []uint32{idB},
		SourceFileIDsUnreferenced:     []uint32{idA},
	}
	srcOv := ValueLogRewriteStats{
		RecordsCopied:                 3,
		SourceSegmentsRequested:       2,
		SourceSegmentsStillReferenced: 0,
		SourceSegmentsUnreferenced:    2,
		SourceBytesRequested:          5000,
		SourceBytesStillReferenced:    0,
		SourceBytesUnreferenced:       5000,
		SourceFileIDsUnreferenced:     []uint32{idB, idC},
	}
	mergeValueLogRewriteFollowUpStatsWithSizes(
		&dstOv,
		srcOv,
		map[uint32]int64{idA: 1000, idB: 2000},
		map[uint32]int64{idB: 2000, idC: 3000},
	)
	if len(dstOv.SourceFileIDsStillReferenced) != 0 {
		t.Fatalf("expected idB moved out of StillReferenced, got=%v", dstOv.SourceFileIDsStillReferenced)
	}
	if len(dstOv.SourceFileIDsUnreferenced) != 3 ||
		dstOv.SourceFileIDsUnreferenced[0] != idA ||
		dstOv.SourceFileIDsUnreferenced[1] != idB ||
		dstOv.SourceFileIDsUnreferenced[2] != idC {
		t.Fatalf("expected Unreferenced=[%d %d %d], got=%v", idA, idB, idC, dstOv.SourceFileIDsUnreferenced)
	}
	if dstOv.SourceSegmentsRequested != 3 || dstOv.SourceBytesRequested != 6000 {
		t.Fatalf("expected deduplicated requested 3 segments / 6000 bytes, got=%d / %d", dstOv.SourceSegmentsRequested, dstOv.SourceBytesRequested)
	}
	if dstOv.SourceSegmentsStillReferenced != 0 || dstOv.SourceBytesStillReferenced != 0 {
		t.Fatalf("expected 0 still-referenced segments/bytes, got=%d / %d", dstOv.SourceSegmentsStillReferenced, dstOv.SourceBytesStillReferenced)
	}
	if dstOv.SourceSegmentsUnreferenced != 3 || dstOv.SourceBytesUnreferenced != 6000 {
		t.Fatalf("expected 3 unreferenced segments / 6000 bytes, got=%d / %d", dstOv.SourceSegmentsUnreferenced, dstOv.SourceBytesUnreferenced)
	}

	// Aborted follow-up pass: producer idA was reclaimed, while follow-up
	// [idB, idC] aborted before populating reference-status lists. Merging
	// must report 3 requested = 1 unreferenced [idA] + 2 still-referenced [idB, idC].
	dstAbort := ValueLogRewriteStats{
		RecordsCopied:              1,
		SourceSegmentsRequested:    1,
		SourceSegmentsUnreferenced: 1,
		SourceBytesRequested:       1000,
		SourceBytesUnreferenced:    1000,
		SourceFileIDsUnreferenced:  []uint32{idA},
	}
	srcAbort := ValueLogRewriteStats{
		SegmentCountReductionAborted: true,
		SourceSegmentsRequested:      2,
		SourceBytesRequested:         5000,
	}
	mergeValueLogRewriteFollowUpStatsWithSizes(
		&dstAbort,
		srcAbort,
		map[uint32]int64{idA: 1000},
		map[uint32]int64{idB: 2000, idC: 3000},
	)
	if !dstAbort.SegmentCountReductionAborted {
		t.Fatalf("expected SegmentCountReductionAborted=true")
	}
	if dstAbort.SourceSegmentsRequested != 3 || dstAbort.SourceBytesRequested != 6000 {
		t.Fatalf("expected 3 requested / 6000 bytes, got=%d / %d", dstAbort.SourceSegmentsRequested, dstAbort.SourceBytesRequested)
	}
	if dstAbort.SourceSegmentsUnreferenced != 1 || dstAbort.SourceBytesUnreferenced != 1000 ||
		len(dstAbort.SourceFileIDsUnreferenced) != 1 || dstAbort.SourceFileIDsUnreferenced[0] != idA {
		t.Fatalf("expected 1 unreferenced [%d] / 1000 bytes, got=%d %v / %d", idA, dstAbort.SourceSegmentsUnreferenced, dstAbort.SourceFileIDsUnreferenced, dstAbort.SourceBytesUnreferenced)
	}
	if dstAbort.SourceSegmentsStillReferenced != 2 || dstAbort.SourceBytesStillReferenced != 5000 ||
		len(dstAbort.SourceFileIDsStillReferenced) != 2 || dstAbort.SourceFileIDsStillReferenced[0] != idB || dstAbort.SourceFileIDsStillReferenced[1] != idC {
		t.Fatalf("expected 2 still-referenced [%d %d] / 5000 bytes, got=%d %v / %d", idB, idC, dstAbort.SourceSegmentsStillReferenced, dstAbort.SourceFileIDsStillReferenced, dstAbort.SourceBytesStillReferenced)
	}
}

func TestValueLogRewriteOnline_DeferredCoalesceBatchMetadataCountsTowardByteCap(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	const recsPerSeg = 8
	for seq := uint32(1); seq <= 2; seq++ {
		ptrs := appendPointersInNewSegment(t, dir, defaultRewriteLaneID, seq, uint64(81_100_000+seq*100), recsPerSeg, func(i int) []byte {
			return bytes.Repeat([]byte{byte(0x50 + seq*10 + uint32(i))}, 256)
		})
		b := d.NewBatch().(*Batch)
		for i, p := range ptrs {
			if err := b.SetPointer([]byte(fmt.Sprintf("bm-%d-%02d", seq, i)), p); err != nil {
				t.Fatalf("SetPointer: %v", err)
			}
		}
		if err := b.Write(); err != nil {
			t.Fatalf("Write: %v", err)
		}
		closeNoErr(t, b)
	}
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	id1 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 1)
	id2 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 2)
	const totalSwaps = recsPerSeg * 2
	// Size cap fits all swap structs + one 16 KiB key arena plus 64 bytes slack,
	// so it only triggers ErrDeferredRewriteSwapCapExceeded because retained
	// pendingCoalesceBatches descriptor metadata is charged at BatchSize=1.
	prevMaxBytes := deferredRewriteSwapMaxBytes
	deferredRewriteSwapMaxBytes = int64(16<<10) + totalSwaps*deferredRewriteSwapStructSize + 64
	defer func() { deferredRewriteSwapMaxBytes = prevMaxBytes }()

	_, err = d.ValueLogRewriteOnline(ctx, ValueLogRewriteOnlineOptions{
		BatchSize:                    1,
		SourceFileIDs:                []uint32{id1, id2},
		MaxSegmentBytes:              1 << 20,
		RequireSegmentCountReduction: true,
	})
	if !errors.Is(err, ErrDeferredRewriteSwapCapExceeded) {
		t.Fatalf("expected ErrDeferredRewriteSwapCapExceeded with BatchSize=1 near swap+arena cap, got=%v", err)
	}

	// Capacity-boundary test: 9 batches cross cap=8->9. With byte cap sized
	// for exactly 9 batch descriptors (not 16 from doubling), a 9-record
	// rewrite must succeed via clamped growth while a 10-record rewrite fails.
	var batchMeta struct {
		root            maintenanceRoot
		collectionState *collectionRewriteRootState
		swaps           []rewriteSwap
	}
	batchMetaSize := int64(unsafe.Sizeof(batchMeta))
	runBoundary := func(t *testing.T, recs int, wantCapErr bool) {
		t.Helper()
		bdir := t.TempDir()
		bd, err := Open(Options{Dir: bdir})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = bd.Close() }()
		first := recs / 2
		second := recs - first
		for seq, n := range []int{first, second} {
			ptrs := appendPointersInNewSegment(t, bdir, defaultRewriteLaneID, uint32(seq+1), uint64(82_100_000+seq*100), n, func(i int) []byte {
				return bytes.Repeat([]byte{byte(0x30 + seq*10 + i)}, 128)
			})
			wb := bd.NewBatch().(*Batch)
			for i, p := range ptrs {
				if err := wb.SetPointer([]byte(fmt.Sprintf("bc-%d-%02d", seq+1, i)), p); err != nil {
					t.Fatalf("SetPointer: %v", err)
				}
			}
			if err := wb.Write(); err != nil {
				t.Fatalf("Write: %v", err)
			}
			closeNoErr(t, wb)
		}
		if err := bd.RefreshValueLogSet(); err != nil {
			t.Fatalf("RefreshValueLogSet: %v", err)
		}
		bid1 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 1)
		bid2 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 2)
		prevCap := deferredRewriteSwapMaxBytes
		deferredRewriteSwapMaxBytes = int64(16<<10) + 9*deferredRewriteSwapStructSize + 9*batchMetaSize
		defer func() { deferredRewriteSwapMaxBytes = prevCap }()

		_, rerr := bd.ValueLogRewriteOnline(ctx, ValueLogRewriteOnlineOptions{
			BatchSize:                    1,
			SourceFileIDs:                []uint32{bid1, bid2},
			MaxSegmentBytes:              1 << 20,
			RequireSegmentCountReduction: true,
		})
		if wantCapErr {
			if !errors.Is(rerr, ErrDeferredRewriteSwapCapExceeded) {
				t.Fatalf("recs=%d expected ErrDeferredRewriteSwapCapExceeded, got=%v", recs, rerr)
			}
		} else if rerr != nil {
			t.Fatalf("recs=%d expected clamped cap=8->9 growth to succeed, got=%v", recs, rerr)
		}
	}
	t.Run("BoundaryFits9WithoutDoublingTo16", func(t *testing.T) {
		runBoundary(t, 9, false)
	})
	t.Run("BoundaryRejects10", func(t *testing.T) {
		runBoundary(t, 10, true)
	})
}

func TestValueLogRewriteOnline_MixedSwapCapRetryPropagatesCancellation(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	ptrs1 := appendPointersInNewSegment(t, dir, defaultRewriteLaneID, 1, 83_100_000, 2, func(i int) []byte {
		if i == 0 {
			return bytes.Repeat([]byte("S"), 4096)
		}
		return bytes.Repeat([]byte("D"), 4096)
	})
	ptrs2 := appendPointersInNewSegment(t, dir, defaultRewriteLaneID, 2, 83_200_000, 2, func(int) []byte {
		return bytes.Repeat([]byte("L"), 4096)
	})
	_ = appendPointersInNewSegment(t, dir, defaultRewriteLaneID, 3, 83_300_000, 1, func(int) []byte {
		return bytes.Repeat([]byte("A"), 4096)
	})
	b := d.NewBatch().(*Batch)
	if err := b.SetPointer([]byte("mc-s1"), ptrs1[0]); err != nil {
		t.Fatalf("SetPointer s1: %v", err)
	}
	if err := b.SetPointer([]byte("mc-l2-0"), ptrs2[0]); err != nil {
		t.Fatalf("SetPointer l2-0: %v", err)
	}
	if err := b.SetPointer([]byte("mc-l2-1"), ptrs2[1]); err != nil {
		t.Fatalf("SetPointer l2-1: %v", err)
	}
	if err := b.Write(); err != nil {
		t.Fatalf("Write: %v", err)
	}
	closeNoErr(t, b)
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	prevMaxCount := deferredRewriteSwapMaxCount
	deferredRewriteSwapMaxCount = 2
	defer func() { deferredRewriteSwapMaxCount = prevMaxCount }()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	unreg := registerValueLogRewriteBeforeStaleOnlyRetryHook(cancel)
	defer unreg()

	stats, err := d.ValueLogRewriteOnline(ctx, ValueLogRewriteOnlineOptions{
		BatchSize:                     1,
		AllowSmallRewriteLaneCoalesce: true,
		MaxSegmentBytes:               1 << 20,
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled when canceled before stale-only retry, got err=%v stats=%+v", err, stats)
	}
	if stats.DiscardedValueBytesCopied <= 0 {
		t.Fatalf("expected DiscardedValueBytesCopied preserved on canceled retry, got=%+v", stats)
	}
}

func TestValueLogRewriteOnline_SwapCapCacheIsScopedByBatchSize(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	const recsPerSeg = 6
	for seq := uint32(1); seq <= 2; seq++ {
		ptrs := appendPointersInNewSegment(t, dir, defaultRewriteLaneID, seq, uint64(84_100_000+seq*100), recsPerSeg, func(i int) []byte {
			return bytes.Repeat([]byte{byte(0x60 + seq*10 + uint32(i))}, 128)
		})
		b := d.NewBatch().(*Batch)
		for i, p := range ptrs {
			if err := b.SetPointer([]byte(fmt.Sprintf("sc-%d-%02d", seq, i)), p); err != nil {
				t.Fatalf("SetPointer: %v", err)
			}
		}
		if err := b.Write(); err != nil {
			t.Fatalf("Write: %v", err)
		}
		closeNoErr(t, b)
	}
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	var batchMeta struct {
		root            maintenanceRoot
		collectionState *collectionRewriteRootState
		swaps           []rewriteSwap
	}
	batchMetaSize := int64(unsafe.Sizeof(batchMeta))
	id1 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 1)
	id2 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 2)
	const totalSwaps = recsPerSeg * 2
	// Enough for 1 batch descriptor (BatchSize=16), too small for 12 (BatchSize=1).
	prevCap := deferredRewriteSwapMaxBytes
	deferredRewriteSwapMaxBytes = int64(16<<10) + totalSwaps*deferredRewriteSwapStructSize + 2*batchMetaSize
	defer func() { deferredRewriteSwapMaxBytes = prevCap }()

	_, err = d.ValueLogRewriteOnline(ctx, ValueLogRewriteOnlineOptions{
		BatchSize:                    1,
		SourceFileIDs:                []uint32{id1, id2},
		MaxSegmentBytes:              1 << 20,
		RequireSegmentCountReduction: true,
	})
	if !errors.Is(err, ErrDeferredRewriteSwapCapExceeded) {
		t.Fatalf("expected BatchSize=1 metadata cap failure, got=%v", err)
	}

	// Identical BatchSize=1 retry hits the batch-scoped skip cache.
	statsSame, err := d.ValueLogRewriteOnline(ctx, ValueLogRewriteOnlineOptions{
		BatchSize:                    1,
		SourceFileIDs:                []uint32{id1, id2},
		MaxSegmentBytes:              1 << 20,
		RequireSegmentCountReduction: true,
	})
	if err != nil {
		t.Fatalf("expected cached abort on identical BatchSize=1 retry, got=%v", err)
	}
	if !statsSame.SegmentCountReductionAborted || statsSame.RecordsCopied != 0 {
		t.Fatalf("expected skip-cache abort on identical BatchSize=1 retry, got=%+v", statsSame)
	}

	// Larger BatchSize=16 must NOT be blocked by BatchSize=1's metadata cap failure.
	statsLarger, err := d.ValueLogRewriteOnline(ctx, ValueLogRewriteOnlineOptions{
		BatchSize:                    16,
		SourceFileIDs:                []uint32{id1, id2},
		MaxSegmentBytes:              1 << 20,
		RequireSegmentCountReduction: true,
	})
	if err != nil {
		t.Fatalf("expected BatchSize=16 retry to succeed after BatchSize=1 cap failure, got=%v", err)
	}
	if statsLarger.SegmentCountReductionAborted || statsLarger.RecordsCopied != totalSwaps {
		t.Fatalf("expected BatchSize=16 to copy all %d records, got=%+v", totalSwaps, statsLarger)
	}
}

func TestCompactStorageRewritePlanOptions_PropagatesBatchSizeAndConsistentSkipCache(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	planOpts := compactStorageRewritePlanOptions(CompactStorageOptions{
		ValueLogRewriteBatchSize:       1,
		ValueLogRewriteMaxSegmentBytes: 1 << 20,
		ValueLogRewriteMaxCopiedBytes:  4 << 20,
	}, nil)
	if planOpts.BatchSize != 1 {
		t.Fatalf("expected compactStorageRewritePlanOptions BatchSize=1, got=%d", planOpts.BatchSize)
	}

	const recsPerSeg = 6
	for seq := uint32(1); seq <= 2; seq++ {
		ptrs := appendPointersInNewSegment(t, dir, defaultRewriteLaneID, seq, uint64(85_100_000+seq*100), recsPerSeg, func(i int) []byte {
			return bytes.Repeat([]byte{byte(0x20 + seq*10 + uint32(i))}, 128)
		})
		b := d.NewBatch().(*Batch)
		for i, p := range ptrs {
			if err := b.SetPointer([]byte(fmt.Sprintf("csb-%d-%02d", seq, i)), p); err != nil {
				t.Fatalf("SetPointer: %v", err)
			}
		}
		if err := b.Write(); err != nil {
			t.Fatalf("Write: %v", err)
		}
		closeNoErr(t, b)
	}
	// Keep seq 2 sealed behind seq 3.
	_ = appendPointersInNewSegment(t, dir, defaultRewriteLaneID, 3, 85_300_000, 1, func(int) []byte {
		return bytes.Repeat([]byte{0x77}, 128)
	})
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	var batchMeta struct {
		root            maintenanceRoot
		collectionState *collectionRewriteRootState
		swaps           []rewriteSwap
	}
	batchMetaSize := int64(unsafe.Sizeof(batchMeta))
	id1 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 1)
	id2 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 2)
	const totalSwaps = recsPerSeg * 2
	prevCap := deferredRewriteSwapMaxBytes
	deferredRewriteSwapMaxBytes = int64(16<<10) + totalSwaps*deferredRewriteSwapStructSize + 2*batchMetaSize
	defer func() { deferredRewriteSwapMaxBytes = prevCap }()

	// Record a BatchSize=1 swap-cap rejection.
	if _, err := d.ValueLogRewriteOnline(ctx, ValueLogRewriteOnlineOptions{
		BatchSize:                    1,
		SourceFileIDs:                []uint32{id1, id2},
		MaxSegmentBytes:              1 << 20,
		RequireSegmentCountReduction: true,
	}); !errors.Is(err, ErrDeferredRewriteSwapCapExceeded) {
		t.Fatalf("expected BatchSize=1 swap-cap rejection, got=%v", err)
	}

	// Planning with ValueLogRewriteBatchSize=1 skips the rejected pair;
	// planning with ValueLogRewriteBatchSize=16 still selects it.
	opts1 := compactStorageRewritePlanOptions(CompactStorageOptions{
		ValueLogRewriteBatchSize:       1,
		ValueLogRewriteMaxSegmentBytes: 1 << 20,
	}, nil)
	plan1, err := d.ValueLogRewritePlan(ctx, opts1)
	if err != nil {
		t.Fatalf("ValueLogRewritePlan(batchSize=1): %v", err)
	}
	if plan1.SegmentsSelected != 0 {
		t.Fatalf("expected batchSize=1 plan to skip rejected pair, got=%v", plan1.SourceFileIDs)
	}
	opts16 := compactStorageRewritePlanOptions(CompactStorageOptions{
		ValueLogRewriteBatchSize:       16,
		ValueLogRewriteMaxSegmentBytes: 1 << 20,
	}, nil)
	plan16, err := d.ValueLogRewritePlan(ctx, opts16)
	if err != nil {
		t.Fatalf("ValueLogRewritePlan(batchSize=16): %v", err)
	}
	if plan16.SegmentsSelected != 2 {
		t.Fatalf("expected batchSize=16 plan to still select [id1 id2], got=%v", plan16.SourceFileIDs)
	}
}

func TestValueLogRewriteOnline_DeferredCoalesceRevalidatesCollectionRootEpoch(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	// Seed two small sealed lane-253 segments referenced from the user root
	// and verify the deferred rewrite holds the scan snapshot open across
	// pendingCoalesceBatches apply, then exercises systemEpoch revalidation.
	for seq := uint32(1); seq <= 2; seq++ {
		ptrs := appendPointersInNewSegment(t, dir, defaultRewriteLaneID, seq, uint64(86_100_000+seq*100), 2, func(i int) []byte {
			return bytes.Repeat([]byte{byte(0x40 + seq*5 + uint32(i))}, 256)
		})
		b := d.NewBatch().(*Batch)
		for i, p := range ptrs {
			if err := b.SetPointer([]byte(fmt.Sprintf("cr-%d-%d", seq, i)), p); err != nil {
				t.Fatalf("SetPointer: %v", err)
			}
		}
		if err := b.Write(); err != nil {
			t.Fatalf("Write: %v", err)
		}
		closeNoErr(t, b)
	}
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}
	id1 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 1)
	id2 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 2)

	// Verify deferred publish keeps the scan snapshot pinned when batch 0
	// applies (preventing concurrent page-ID reuse during deferred publish),
	// and unregisters it cleanly before returning.
	pinnedAtBatch0 := uint64(math.MaxUint64)
	unreg := registerValueLogRewriteDeferredBatchHook(func(batchIndex int) {
		if batchIndex == 0 {
			pinnedAtBatch0 = d.idx.Load().registry.MinPinnedSeq()
		}
	})
	defer unreg()

	stats, err := d.ValueLogRewriteOnline(ctx, ValueLogRewriteOnlineOptions{
		BatchSize:                    1,
		SourceFileIDs:                []uint32{id1, id2},
		MaxSegmentBytes:              1 << 20,
		RequireSegmentCountReduction: true,
	})
	if err != nil {
		t.Fatalf("ValueLogRewriteOnline: %v", err)
	}
	if stats.RecordsCopied != 4 || stats.SegmentCountReductionAborted {
		t.Fatalf("expected 4 records copied, got=%+v", stats)
	}
	if pinnedAtBatch0 == math.MaxUint64 {
		t.Fatalf("expected scan snapshot pinned during deferred batch apply (MinPinnedSeq < MaxUint64)")
	}
	if afterPin := d.idx.Load().registry.MinPinnedSeq(); afterPin != math.MaxUint64 {
		t.Fatalf("expected scan snapshot released after ValueLogRewriteOnline returned, got MinPinnedSeq=%d", afterPin)
	}

	// Verify applyRewriteSwapBatchToCollectionRootWithOwner revalidates
	// descriptor aliases on nonempty swaps whenever systemEpochSet is false or
	// systemEpoch drifts (even when systemRoot matches), and advances the
	// cached systemEpoch across consecutive verified publications.
	colDir := t.TempDir()
	cd, err := Open(Options{Dir: colDir})
	if err != nil {
		t.Fatalf("Open collection dir: %v", err)
	}
	defer func() { _ = cd.Close() }()

	oldVal := []byte("collection epoch old value")
	midVal := []byte("collection epoch mid value")
	newVal := []byte("collection epoch new value")
	oldPtr := appendPointersInNewSegment(t, colDir, 0, 1, 740_001, 1, func(int) []byte { return oldVal })[0]
	midPtr := appendPointersInNewSegment(t, colDir, 0, 2, 740_002, 1, func(int) []byte { return midVal })[0]
	newPtr := appendPointersInNewSegment(t, colDir, 0, 3, 740_003, 1, func(int) []byte { return newVal })[0]
	if err := cd.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}
	const descKey = "collections/root/epoch-check/primary"
	_, rootIDs, err := cd.PublishOrderedRootGroupWithSystemBuilder([]OrderedRootPublishInput{{
		BaseRoot:      0,
		Iter:          mustFrozenSystemPointerMemtable(t, "doc/p", oldPtr).NewIterator(nil, nil),
		StoragePolicy: OrderedRootStoragePagerLeaves,
	}}, func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
		return mustFrozenRawMemtable(t, descKey, encodeMaintenanceRootID(rootIDs[0])).NewIterator(nil, nil), nil
	})
	if err != nil {
		t.Fatalf("PublishOrderedRootGroupWithSystemBuilder: %v", err)
	}
	oldRoot := rootIDs[0]
	cd.mu.RLock()
	sysRoot := cd.meta.SystemRootPageID
	sysEpoch := cd.systemRootPublishEpoch.Load()
	cd.mu.RUnlock()
	if sysRoot == 0 {
		t.Fatalf("expected non-zero systemRoot after collection publish")
	}

	// Publish an unreferenced collection root (simulating a root whose
	// descriptor was removed before a deferred swap batch executes). If
	// revalidation were skipped when systemEpochSet is false or systemEpoch
	// drifts (matching systemRoot page ID), the nonempty swap would mutate
	// orphanRoot and resurrect the missing descriptor.
	orphanRoot, err := cd.PublishOrderedRootIterator(0, mustFrozenSystemPointerMemtable(t, "doc/p", oldPtr).NewIterator(nil, nil))
	if err != nil {
		t.Fatalf("PublishOrderedRootIterator(orphanRoot): %v", err)
	}
	assertOrphanUnchanged := func(label string) {
		t.Helper()
		snap := cd.AcquireSnapshot()
		if snap == nil {
			t.Fatalf("%s: expected snapshot", label)
		}
		defer func() { _ = snap.Close() }()
		got, err := snap.GetAtRoot(orphanRoot, []byte("doc/p"))
		if err != nil {
			t.Fatalf("%s: GetAtRoot(orphanRoot): %v", label, err)
		}
		if !bytes.Equal(got, oldVal) {
			t.Fatalf("%s mutated orphanRoot value: got=%q want=%q", label, got, oldVal)
		}
		cd.mu.RLock()
		curSysRoot := cd.meta.SystemRootPageID
		cd.mu.RUnlock()
		if gotDesc, err := snap.GetAtRoot(curSysRoot, []byte("collections/root/epoch-check/missing")); err != nil && !errors.Is(err, tree.ErrKeyNotFound) {
			t.Fatalf("%s: GetAtRoot(systemRoot): %v", label, err)
		} else if err == nil && len(gotDesc) != 0 {
			t.Fatalf("%s resurrected missing descriptor: got=%x", label, gotDesc)
		}
	}

	// Unset epoch with matching systemRoot and missing descriptor key must
	// revalidate (not skip lookup and publish obsolete swap to orphanRoot).
	unsetEpochState := &collectionRewriteRootState{
		descriptorKey:     []byte("collections/root/epoch-check/missing"),
		descriptorAliases: [][]byte{[]byte("collections/root/epoch-check/missing")},
		rootID:            orphanRoot,
		systemRoot:        sysRoot,
		systemEpoch:       sysEpoch,
		systemEpochSet:    false,
	}
	if err := cd.applyRewriteSwapBatchToCollectionRootWithOwner(unsetEpochState, []rewriteSwap{{key: []byte("doc/p"), oldPtr: oldPtr, newPtr: midPtr}}, false, nil); err != nil {
		t.Fatalf("expected clean no-op when unset epoch triggers revalidation on missing descriptor, got=%v", err)
	}
	assertOrphanUnchanged("unset-epoch missing descriptor")

	// Mismatched epoch with matching systemRoot (ABA guard) must also
	// revalidate and leave orphanRoot untouched.
	staleEpochState := &collectionRewriteRootState{
		descriptorKey:     []byte("collections/root/epoch-check/missing"),
		descriptorAliases: [][]byte{[]byte("collections/root/epoch-check/missing")},
		rootID:            orphanRoot,
		systemRoot:        sysRoot,
		systemEpoch:       sysEpoch + 99,
		systemEpochSet:    true,
	}
	if err := cd.applyRewriteSwapBatchToCollectionRootWithOwner(staleEpochState, []rewriteSwap{{key: []byte("doc/p"), oldPtr: oldPtr, newPtr: midPtr}}, false, nil); err != nil {
		t.Fatalf("expected clean no-op on systemEpoch mismatch, got=%v", err)
	}
	assertOrphanUnchanged("stale-epoch missing descriptor")

	// Consecutive verified batches must advance target.systemEpoch and keep
	// systemEpochSet=true so the next batch does not re-scan descriptors.
	liveTarget := &collectionRewriteRootState{
		descriptorKey:     []byte(descKey),
		descriptorAliases: [][]byte{[]byte(descKey)},
		rootID:            oldRoot,
		systemRoot:        sysRoot,
		systemEpoch:       sysEpoch,
		systemEpochSet:    true,
	}
	if err := cd.applyRewriteSwapBatchToCollectionRootWithOwner(liveTarget, []rewriteSwap{{key: []byte("doc/p"), oldPtr: oldPtr, newPtr: midPtr}}, false, nil); err != nil {
		t.Fatalf("batch 1 applyRewriteSwapBatchToCollectionRootWithOwner: %v", err)
	}
	cd.mu.RLock()
	afterSysRoot1 := cd.meta.SystemRootPageID
	afterSysEpoch1 := cd.systemRootPublishEpoch.Load()
	cd.mu.RUnlock()
	if !liveTarget.systemEpochSet || liveTarget.systemEpoch != afterSysEpoch1 || liveTarget.systemRoot != afterSysRoot1 {
		t.Fatalf("after batch 1 expected cached epoch=%d set=true root=%d, got epoch=%d set=%t root=%d",
			afterSysEpoch1, afterSysRoot1, liveTarget.systemEpoch, liveTarget.systemEpochSet, liveTarget.systemRoot)
	}
	if afterSysEpoch1 != sysEpoch+1 {
		t.Fatalf("after batch 1 expected systemEpoch=%d got=%d", sysEpoch+1, afterSysEpoch1)
	}
	if got := readCollectionRootValue(t, cd, descKey, []byte("doc/p")); !bytes.Equal(got, midVal) {
		t.Fatalf("after batch 1 value=%q want=%q", got, midVal)
	}
	if err := cd.applyRewriteSwapBatchToCollectionRootWithOwner(liveTarget, []rewriteSwap{{key: []byte("doc/p"), oldPtr: midPtr, newPtr: newPtr}}, false, nil); err != nil {
		t.Fatalf("batch 2 applyRewriteSwapBatchToCollectionRootWithOwner: %v", err)
	}
	cd.mu.RLock()
	afterSysRoot2 := cd.meta.SystemRootPageID
	afterSysEpoch2 := cd.systemRootPublishEpoch.Load()
	cd.mu.RUnlock()
	if !liveTarget.systemEpochSet || liveTarget.systemEpoch != afterSysEpoch2 || liveTarget.systemRoot != afterSysRoot2 {
		t.Fatalf("after batch 2 expected cached epoch=%d set=true root=%d, got epoch=%d set=%t root=%d",
			afterSysEpoch2, afterSysRoot2, liveTarget.systemEpoch, liveTarget.systemEpochSet, liveTarget.systemRoot)
	}
	if afterSysEpoch2 != sysEpoch+2 {
		t.Fatalf("after batch 2 expected systemEpoch=%d got=%d", sysEpoch+2, afterSysEpoch2)
	}
	if got := readCollectionRootValue(t, cd, descKey, []byte("doc/p")); !bytes.Equal(got, newVal) {
		t.Fatalf("after batch 2 value=%q want=%q", got, newVal)
	}
}

func TestValueLogRewriteOnline_DeferredCoalesceStrictFirstRecordCopyBudget(t *testing.T) {
	ctx := context.Background()
	for _, grouped := range []bool{false, true} {
		name := "ungrouped"
		if grouped {
			name = "grouped"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			d, err := Open(Options{Dir: dir})
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			defer func() { _ = d.Close() }()

			vlogDir := filepath.Join(dir, "value_vlog")
			if err := os.MkdirAll(vlogDir, 0o755); err != nil {
				t.Fatalf("mkdir value_vlog: %v", err)
			}
			writeSeg := func(seq uint32, rid uint64, val []byte) (uint32, page.ValuePtr) {
				fileID := mustRewriteLaneFileID(t, defaultRewriteLaneID, seq)
				segPath := filepath.Join(vlogDir, fmt.Sprintf("value-l%d-%06d.log", defaultRewriteLaneID, seq))
				w, err := valuelog.NewWriter(segPath, fileID)
				if err != nil {
					t.Fatalf("NewWriter(%d): %v", seq, err)
				}
				var ptr page.ValuePtr
				if grouped {
					ptrs, err := w.AppendFrame(0, nil, []valuelog.Record{{RID: rid, Value: val}})
					if err != nil {
						_ = w.Close()
						t.Fatalf("AppendFrame(%d): %v", seq, err)
					}
					ptr = ptrs[0]
				} else {
					ptr, err = w.Append(0, nil, rid, val)
					if err != nil {
						_ = w.Close()
						t.Fatalf("Append(%d): %v", seq, err)
					}
				}
				if err := w.Sync(); err != nil {
					_ = w.Close()
					t.Fatalf("Sync(%d): %v", seq, err)
				}
				if err := w.Close(); err != nil {
					t.Fatalf("Close(%d): %v", seq, err)
				}
				registerTestValueLogProducer(t, dir, segPath, fileID)
				return fileID, ptr
			}
			id1, p1 := writeSeg(1, 95_100_001, bytes.Repeat([]byte("G"), 4096))
			id2, p2 := writeSeg(2, 95_200_001, bytes.Repeat([]byte("H"), 4096))
			b := d.NewBatch().(*Batch)
			if err := b.SetPointer([]byte("sf-1"), p1); err != nil {
				t.Fatalf("SetPointer 1: %v", err)
			}
			if err := b.SetPointer([]byte("sf-2"), p2); err != nil {
				t.Fatalf("SetPointer 2: %v", err)
			}
			if err := b.Write(); err != nil {
				t.Fatalf("Write: %v", err)
			}
			closeNoErr(t, b)
			if err := d.RefreshValueLogSet(); err != nil {
				t.Fatalf("RefreshValueLogSet: %v", err)
			}

			const maxCopied = int64(1024)
			stats, err := d.ValueLogRewriteOnline(ctx, ValueLogRewriteOnlineOptions{
				SourceFileIDs:                []uint32{id1, id2},
				MaxSegmentBytes:              1 << 20,
				MaxCopiedBytes:               maxCopied,
				RequireSegmentCountReduction: true,
			})
			if err != nil {
				t.Fatalf("ValueLogRewriteOnline: %v", err)
			}
			if !stats.SegmentCountReductionAborted {
				t.Fatalf("expected SegmentCountReductionAborted=true when first record exceeds MaxCopiedBytes, got=%+v", stats)
			}
			if stats.RecordsCopied != 0 {
				t.Fatalf("expected 0 RecordsCopied, got=%+v", stats)
			}
			if stats.DiscardedValueBytesCopied+stats.SourceBytesProcessed > maxCopied {
				t.Fatalf("expected Discarded+Processed <= %d, got discarded=%d processed=%d",
					maxCopied, stats.DiscardedValueBytesCopied, stats.SourceBytesProcessed)
			}
		})
	}
}

func TestValueLogRewrite_SharedReaderSkipsUnpublishedDeferredAndReusesSeq(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	valueDir := filepath.Join(dir, "value_vlog")
	reader, err := valuelog.NewManagerForBoundedRecoveryWithStableResourcePinRegistry(valueDir, d.ValueLogIdentityPinRegistry())
	if err != nil {
		t.Fatalf("NewManagerForBoundedRecoveryWithStableResourcePinRegistry: %v", err)
	}
	defer func() { _ = reader.Close() }()
	d.ShareValueLogReadHandles(reader)

	id12 := mustRewriteLaneFileID(t, defaultRewriteLaneID, 12)
	w := newRewriteWriter(valueDir, defaultRewriteLaneID, 11, 1<<20, d.valueLogIdentityPins)
	w.hideUnpublishedManager = d.valueLogManager
	if _, err := w.appendRawUnencodedValue(40_000_001, bytes.Repeat([]byte("D"), 1024)); err != nil {
		t.Fatalf("appendRawUnencodedValue: %v", err)
	}
	if err := w.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	// Layered reader Refresh must skip the hidden unpublished deferred segment.
	if err := reader.Refresh(); err != nil {
		_ = cleanupUnpublishedRewriteWriter(w)
		t.Fatalf("reader.Refresh while deferred output hidden: %v", err)
	}
	set := reader.CurrentSetNoRefresh()
	_, leaked := set.Files[id12]
	_ = reader.Release(set)
	if leaked {
		_ = cleanupUnpublishedRewriteWriter(w)
		t.Fatalf("layered reader discovered unpublished deferred output %d", id12)
	}

	if err := cleanupUnpublishedRewriteWriter(w); err != nil {
		t.Fatalf("cleanupUnpublishedRewriteWriter: %v", err)
	}
	if d.valueLogManager.IsUnpublishedSegment(id12) || reader.IsUnpublishedSegment(id12) {
		t.Fatalf("expected hidden mark released on both managers for %d", id12)
	}

	// Reuse the exact same lane/seq (new inode) and verify reader.Refresh succeeds.
	ptrs := appendPointersInNewSegment(t, dir, defaultRewriteLaneID, 12, 40_000_002, 1, func(int) []byte {
		return bytes.Repeat([]byte("R"), 1024)
	})
	if err := reader.Refresh(); err != nil {
		t.Fatalf("reader.Refresh after lane-253 seq-12 reuse: %v", err)
	}
	got, err := reader.Read(ptrs[0])
	if err != nil {
		t.Fatalf("reader.Read after seq reuse: %v", err)
	}
	if !bytes.Equal(got, bytes.Repeat([]byte("R"), 1024)) {
		t.Fatalf("reader.Read payload mismatch after seq reuse")
	}
}

func TestCleanupUnpublishedRewriteWriterWithRegistered_RemovesBeforeUnlink(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	valueDir := filepath.Join(dir, "value_vlog")
	reader, err := valuelog.NewManagerForBoundedRecoveryWithStableResourcePinRegistry(valueDir, d.ValueLogIdentityPinRegistry())
	if err != nil {
		t.Fatalf("NewManagerForBoundedRecoveryWithStableResourcePinRegistry: %v", err)
	}
	defer func() { _ = reader.Close() }()
	d.ShareValueLogReadHandles(reader)

	w := newRewriteWriter(valueDir, defaultRewriteLaneID, 0, 2048, d.valueLogIdentityPins)
	w.hideUnpublishedManager = d.valueLogManager
	if _, err := w.appendRawUnencodedValue(40_010_001, bytes.Repeat([]byte("A"), 2048)); err != nil {
		t.Fatalf("append 1: %v", err)
	}
	if _, err := w.appendRawUnencodedValue(40_010_002, bytes.Repeat([]byte("B"), 2048)); err != nil {
		t.Fatalf("append 2: %v", err)
	}
	if err := w.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	created, err := w.createdSegmentsSnapshot()
	if err != nil {
		t.Fatalf("createdSegmentsSnapshot: %v", err)
	}
	if len(created) < 2 {
		_ = cleanupUnpublishedRewriteWriter(w)
		t.Fatalf("expected at least 2 segments, got %d", len(created))
	}

	// Simulate partial registration: created[0] registered, created[1] failed.
	reg := created[:1]
	if err := d.valueLogManager.RegisterSegment(reg[0].path, reg[0].fileID); err != nil {
		_ = cleanupUnpublishedRewriteWriter(w)
		t.Fatalf("RegisterSegment(created[0]): %v", err)
	}
	if err := cleanupUnpublishedRewriteWriterWithRegistered(w, d.valueLogManager, reg); err != nil {
		t.Fatalf("cleanupUnpublishedRewriteWriterWithRegistered: %v", err)
	}
	for _, seg := range created {
		if _, statErr := os.Stat(seg.path); !os.IsNotExist(statErr) {
			t.Fatalf("expected %s removed, statErr=%v", seg.path, statErr)
		}
		if d.valueLogManager.IsUnpublishedSegment(seg.fileID) || reader.IsUnpublishedSegment(seg.fileID) {
			t.Fatalf("expected hidden mark released for %d", seg.fileID)
		}
	}
	set := d.valueLogManager.CurrentSetNoRefresh()
	_, stillRegistered := set.Files[reg[0].fileID]
	_ = d.valueLogManager.Release(set)
	if stillRegistered {
		t.Fatalf("expected registered segment %d cleanly removed from manager", reg[0].fileID)
	}

	// Recreate seq 1 at the same path and ensure both managers refresh cleanly.
	_ = appendPointersInNewSegment(t, dir, defaultRewriteLaneID, 1, 40_010_010, 1, func(int) []byte {
		return bytes.Repeat([]byte("C"), 1024)
	})
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("d.RefreshValueLogSet after rollback cleanup: %v", err)
	}
	if err := reader.Refresh(); err != nil {
		t.Fatalf("reader.Refresh after rollback cleanup: %v", err)
	}
}

func TestRecordSizeRotatedCoalescePairs_IncludesNonAdjacentPairs(t *testing.T) {
	mkCreated := func(dir string, sizes []int64, minEst []int64, rotated []bool) []rewriteCreatedSegment {
		created := make([]rewriteCreatedSegment, len(sizes))
		for i, sz := range sizes {
			id := mustRewriteLaneFileID(t, defaultRewriteLaneID, uint32(i+1))
			p := filepath.Join(dir, fmt.Sprintf("value-l%d-%06d.log", defaultRewriteLaneID, i+1))
			if err := os.WriteFile(p, make([]byte, sz), 0o600); err != nil {
				t.Fatalf("WriteFile(%s): %v", p, err)
			}
			created[i] = rewriteCreatedSegment{
				path:              p,
				fileID:            id,
				rotatedForMaxSize: rotated[i],
				minRecordEstimate: minEst[i],
			}
		}
		return created
	}
	opts := ValueLogRewriteOnlineOptions{BatchSize: 1, MaxSegmentBytes: 1024}

	t.Run("ProvenIrreducibleOnlyAndFittingPairSelectable", func(t *testing.T) {
		dir := t.TempDir()
		d, err := Open(Options{Dir: dir})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer closeNoErr(t, d)

		created := mkCreated(
			dir,
			[]int64{504, 504, 504, 216},
			[]int64{560, 560, 560, 560},
			[]bool{true, true, true, false},
		)
		d.recordSizeRotatedCoalescePairs(opts, created)
		skipGroups, saturated := d.snapshotRewriteCoalesceSkipState()
		if saturated {
			t.Fatalf("did not expect saturation for 4 created segments")
		}
		// Non-adjacent (0, 2) has 504+560=1064 > 1024 in both directions -> skipped.
		id0, id2, id3 := created[0].fileID, created[2].fileID, created[3].fileID
		if !rewriteCoalesceGroupSkipped(skipGroups, 1024, 1, 0, map[uint32]struct{}{id0: {}, id2: {}}, map[uint32]int64{id0: 504, id2: 504}, map[uint32]int64{id0: 504, id2: 504}) {
			t.Fatalf("expected proven-irreducible non-adjacent pair (%d, %d) skipped, got=%v", id0, id2, skipGroups)
		}
		// Fitting non-adjacent (0, 3) has 216+560=776 <= 1024 -> must stay selectable.
		if rewriteCoalesceGroupSkipped(skipGroups, 1024, 1, 0, map[uint32]struct{}{id0: {}, id3: {}}, map[uint32]int64{id0: 504, id3: 216}, map[uint32]int64{id0: 504, id3: 216}) {
			t.Fatalf("expected fitting non-adjacent pair (%d, %d) to stay selectable, got=%v", id0, id3, skipGroups)
		}
		// 3 adjacent pairs + 1 proven-irreducible non-adjacent pair (0, 2).
		if got := len(skipGroups); got != 4 {
			t.Fatalf("len(skipGroups)=%d want 4 (skipGroups=%v)", got, skipGroups)
		}
	})

	t.Run("IneligibleMiddleSegmentPreservesOriginalAdjacency", func(t *testing.T) {
		dir := t.TempDir()
		d, err := Open(Options{Dir: dir})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer closeNoErr(t, d)

		// Segment 1 (900B > smallMax=512B) is ineligible; segments 0 and 2 must
		// NOT be treated as adjacent, and unknown minRecordEstimate (0) must
		// prevent speculative non-adjacent recording.
		created := mkCreated(
			dir,
			[]int64{504, 900, 504},
			[]int64{0, 0, 0},
			[]bool{true, false, false},
		)
		d.recordSizeRotatedCoalescePairs(opts, created)
		skipGroups, _ := d.snapshotRewriteCoalesceSkipState()
		if len(skipGroups) != 0 {
			t.Fatalf("expected 0 skip groups with ineligible middle segment and unknown estimates, got=%v", skipGroups)
		}
	})
}

func TestSelectRewriteSourceSegments_MaxCopiedBytesCapsMultiSegmentSelection(t *testing.T) {
	dir := t.TempDir()
	mk := func(name string, size int64) *valuelog.File {
		t.Helper()
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, make([]byte, size), 0o600); err != nil {
			t.Fatalf("WriteFile(%s): %v", name, err)
		}
		return &valuelog.File{Path: p}
	}
	id := func(lane, seq uint32) uint32 {
		fid, err := valuelog.EncodeFileID(lane, seq)
		if err != nil {
			t.Fatalf("EncodeFileID(%d,%d): %v", lane, seq, err)
		}
		return fid
	}

	t.Run("caps_multi_segment_stale_selection_and_packs_fitting_smaller_peer", func(t *testing.T) {
		f1 := id(0, 1) // 200 KiB total, 100 KiB live (50% stale)
		f2 := id(0, 2) // 200 KiB total, 100 KiB live (50% stale) -> exceeds 150 KiB with f1
		f3 := id(0, 3) // 100 KiB total, 40 KiB live (60% stale -> sorted first: 40 KiB, then f1: 100 KiB -> total 140 KiB <= 150 KiB, f2 skipped)
		files := map[uint32]*valuelog.File{
			f1: mk("cap-1.log", 200<<10),
			f2: mk("cap-2.log", 200<<10),
			f3: mk("cap-3.log", 100<<10),
		}
		live := map[uint32]int64{
			f1: 100 << 10,
			f2: 100 << 10,
			f3: 40 << 10,
		}
		opts := ValueLogRewriteOnlineOptions{
			MinSegmentStaleRatio:            0.30,
			MinSegmentStaleBytes:            1,
			MaxCopiedBytes:                  150 << 10,
			disableSmallRewriteLaneCoalesce: true,
		}
		got := selectRewriteSourceSegments(opts, files, map[uint32]struct{}{}, live)
		if len(got) != 2 {
			t.Fatalf("selected %d segments (%v), want 2 fitting within MaxCopiedBytes=150KiB", len(got), got)
		}
		if _, ok := got[f3]; !ok {
			t.Fatalf("expected highest-stale segment f3=%d selected, got=%v", f3, got)
		}
		if _, ok := got[f1]; !ok {
			t.Fatalf("expected fitting peer f1=%d selected, got=%v", f1, got)
		}
		if _, ok := got[f2]; ok {
			t.Fatalf("expected over-budget peer f2=%d excluded, got=%v", f2, got)
		}
	})

	t.Run("permits_single_oversized_stale_segment_for_incremental_slice", func(t *testing.T) {
		f1 := id(0, 1) // 400 KiB total, 200 KiB live (> 150 KiB MaxCopiedBytes)
		f2 := id(0, 2) // 400 KiB total, 200 KiB live (> 150 KiB MaxCopiedBytes)
		files := map[uint32]*valuelog.File{
			f1: mk("slice-1.log", 400<<10),
			f2: mk("slice-2.log", 400<<10),
		}
		live := map[uint32]int64{
			f1: 200 << 10,
			f2: 200 << 10,
		}
		opts := ValueLogRewriteOnlineOptions{
			MinSegmentStaleRatio:            0.30,
			MinSegmentStaleBytes:            1,
			MaxCopiedBytes:                  150 << 10,
			disableSmallRewriteLaneCoalesce: true,
		}
		got := selectRewriteSourceSegments(opts, files, map[uint32]struct{}{}, live)
		if len(got) != 1 {
			t.Fatalf("selected %d segments (%v), want exactly 1 oversized segment for single-segment slice migration", len(got), got)
		}
	})
}

func TestValueLogRewriteOnline_BudgetCapAbortCachesAndShrinksCoalesceGroup(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()

	d, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer closeNoErr(t, d)

	// Create 4 small lane-253 rewrite segments with 1 live 4 KiB record each.
	// All 4 together require >16 KiB to copy, while any 2 require ~8.2 KiB.
	const payloadSize = 4096
	const targetSegBytes = int64(1 << 20)
	segIDs := make([]uint32, 4)
	segSizes := make(map[uint32]int64, 4)
	segLive := make(map[uint32]int64, 4)
	b := d.NewBatch().(*Batch)
	for i := 0; i < 4; i++ {
		seq := uint32(i + 1)
		ptrs := appendPointersInNewSegment(t, dir, defaultRewriteLaneID, seq, uint64(98_000_000+i), 1, func(int) []byte {
			return bytes.Repeat([]byte{byte('A' + i)}, payloadSize)
		})
		segIDs[i] = ptrs[0].FileID
		if err := b.SetPointer([]byte(fmt.Sprintf("k-%d", i)), ptrs[0]); err != nil {
			t.Fatalf("SetPointer(%d): %v", i, err)
		}
	}
	if err := b.Write(); err != nil {
		t.Fatalf("Write: %v", err)
	}
	closeNoErr(t, b)
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	set := d.valueLogManager.CurrentSetNoRefresh()
	files := make(map[uint32]*valuelog.File, len(segIDs))
	for _, fid := range segIDs {
		f := set.Files[fid]
		if f == nil {
			_ = d.valueLogManager.Release(set)
			t.Fatalf("missing segment %d", fid)
		}
		info, statErr := os.Stat(f.Path)
		if statErr != nil {
			_ = d.valueLogManager.Release(set)
			t.Fatalf("Stat(%s): %v", f.Path, statErr)
		}
		files[fid] = f
		segSizes[fid] = info.Size()
		segLive[fid] = info.Size()
	}
	_ = d.valueLogManager.Release(set)

	// Budget allows copying 2 segments (~8.2 KiB) but rejects copying all 4 (>16 KiB).
	const maxCopied = int64(10 << 10)
	stats1, err := d.ValueLogRewriteOnline(ctx, ValueLogRewriteOnlineOptions{
		SourceFileIDs:                segIDs,
		MaxSegmentBytes:              targetSegBytes,
		MaxCopiedBytes:               maxCopied,
		RequireSegmentCountReduction: true,
	})
	if err != nil {
		t.Fatalf("pass 1 ValueLogRewriteOnline: %v", err)
	}
	if !stats1.SegmentCountReductionAborted || stats1.RecordsCopied != 0 {
		t.Fatalf("pass 1: expected budget-cap abort with 0 copied records, got=%+v", stats1)
	}

	skipGroups, _ := d.snapshotRewriteCoalesceSkipState()
	groupSet := make(map[uint32]struct{}, len(segIDs))
	for _, fid := range segIDs {
		groupSet[fid] = struct{}{}
	}
	liveEst, err := d.estimateValueLogLiveBytesBySegment(ctx)
	if err != nil {
		t.Fatalf("estimateValueLogLiveBytesBySegment: %v", err)
	}
	if !rewriteCoalesceGroupSkipped(skipGroups, targetSegBytes, normalizeValueLogRewriteBatchSize(0), maxCopied, groupSet, segSizes, liveEst) {
		t.Fatalf("expected 4-segment group cached under budget-cap key for maxCopied=%d, skipGroups=%v", maxCopied, skipGroups)
	}
	// Monotonic <= budget check: any smaller budget must also be treated as
	// skipped since the exact same group already overflowed maxCopied.
	if !rewriteCoalesceGroupSkipped(skipGroups, targetSegBytes, normalizeValueLogRewriteBatchSize(0), maxCopied/2, groupSet, segSizes, liveEst) {
		t.Fatalf("expected smaller budget (%d <= %d) to be skipped monotonically", maxCopied/2, maxCopied)
	}
	if !rewriteCoalesceGroupSkipped(skipGroups, targetSegBytes, normalizeValueLogRewriteBatchSize(0), maxCopied-1, groupSet, segSizes, liveEst) {
		t.Fatalf("expected maxCopied-1 (%d <= %d) to be skipped monotonically", maxCopied-1, maxCopied)
	}
	// Budget-cap skip key must NOT suppress unlimited (maxCopiedBytes=0) or higher-budget passes.
	if rewriteCoalesceGroupSkipped(skipGroups, targetSegBytes, normalizeValueLogRewriteBatchSize(0), 0, groupSet, segSizes, liveEst) {
		t.Fatalf("budget-cap skip key must not skip unlimited (maxCopiedBytes=0) coalesce")
	}
	if rewriteCoalesceGroupSkipped(skipGroups, targetSegBytes, normalizeValueLogRewriteBatchSize(0), maxCopied*4, groupSet, segSizes, liveEst) {
		t.Fatalf("budget-cap skip key must not skip higher-budget coalesce")
	}

	// Recording a smaller budget does not add a duplicate key, and recording a
	// larger budget supersedes the smaller entry in-place without churning the
	// 64-entry skip map.
	d.recordBudgetCapCoalesceGroup(targetSegBytes, maxCopied/2, groupSet, segSizes, liveEst)
	if sg, _ := d.snapshotRewriteCoalesceSkipState(); len(sg) != 1 {
		t.Fatalf("smaller budget record duplicated entry: len=%d skipGroups=%v", len(sg), sg)
	}
	d.recordBudgetCapCoalesceGroup(targetSegBytes, maxCopied+1024, groupSet, segSizes, liveEst)
	supersededSkip, saturated := d.snapshotRewriteCoalesceSkipState()
	if saturated || len(supersededSkip) != 1 {
		t.Fatalf("larger budget record should supersede smaller entry in-place: len=%d saturated=%v skipGroups=%v", len(supersededSkip), saturated, supersededSkip)
	}
	if !rewriteCoalesceGroupSkipped(supersededSkip, targetSegBytes, normalizeValueLogRewriteBatchSize(0), maxCopied, groupSet, segSizes, liveEst) {
		t.Fatalf("superseded larger budget (%d) must still skip original budget (%d)", maxCopied+1024, maxCopied)
	}
	if !rewriteCoalesceGroupSkipped(supersededSkip, targetSegBytes, normalizeValueLogRewriteBatchSize(0), maxCopied+1024, groupSet, segSizes, liveEst) {
		t.Fatalf("superseded larger budget (%d) must skip itself", maxCopied+1024)
	}
	if rewriteCoalesceGroupSkipped(supersededSkip, targetSegBytes, normalizeValueLogRewriteBatchSize(0), maxCopied+2048, groupSet, segSizes, liveEst) {
		t.Fatalf("superseded larger budget (%d) must not skip even larger budget (%d)", maxCopied+1024, maxCopied+2048)
	}
	skipGroups = supersededSkip

	// Re-running the exact same 4-segment budget-capped request must short-circuit
	// via the skip cache with zero discarded copied bytes.
	statsRepeat, err := d.ValueLogRewriteOnline(ctx, ValueLogRewriteOnlineOptions{
		SourceFileIDs:                segIDs,
		MaxSegmentBytes:              targetSegBytes,
		MaxCopiedBytes:               maxCopied,
		RequireSegmentCountReduction: true,
	})
	if err != nil {
		t.Fatalf("repeat ValueLogRewriteOnline: %v", err)
	}
	if !statsRepeat.SegmentCountReductionAborted || statsRepeat.DiscardedValueBytesCopied != 0 || statsRepeat.SourceBytesProcessed != 0 {
		t.Fatalf("repeat pass should short-circuit via budget-cap skip cache with zero work, got=%+v", statsRepeat)
	}

	// Selection with the cached skip group must immediately halve [S1,S2,S3,S4]
	// to a 2-segment candidate via checkCandWithShrink when copy-byte estimates
	// underestimate actual decoded bytes (e.g. compressed frames).
	underestimatedCopy := make(map[uint32]int64, len(segIDs))
	for _, fid := range segIDs {
		underestimatedCopy[fid] = 1024
	}
	selOpts := ValueLogRewriteOnlineOptions{
		MinSegmentStaleRatio:          0.30,
		MinSegmentStaleBytes:          1,
		AllowSmallRewriteLaneCoalesce: true,
		MaxSegmentBytes:               targetSegBytes,
		MaxCopiedBytes:                maxCopied,
		coalesceTargetSegmentBytes:    targetSegBytes,
		coalesceSkipGroups:            skipGroups,
		coalesceCopyBytesByID:         underestimatedCopy,
	}
	shrunk := selectRewriteSourceSegments(selOpts, files, map[uint32]struct{}{}, liveEst)
	if len(shrunk) != 2 {
		t.Fatalf("expected checkCandWithShrink to halve 4-segment budget-capped group to 2 segments, got=%v", shrunk)
	}

	// Executing the shrunk 2-segment group under the same MaxCopiedBytes succeeds
	// and reduces segment count (2 -> 1).
	shrunkIDs := make([]uint32, 0, len(shrunk))
	for fid := range shrunk {
		shrunkIDs = append(shrunkIDs, fid)
	}
	stats2, err := d.ValueLogRewriteOnline(ctx, ValueLogRewriteOnlineOptions{
		SourceFileIDs:                shrunkIDs,
		MaxSegmentBytes:              targetSegBytes,
		MaxCopiedBytes:               maxCopied,
		RequireSegmentCountReduction: true,
	})
	if err != nil {
		t.Fatalf("pass 2 ValueLogRewriteOnline: %v", err)
	}
	if stats2.SegmentCountReductionAborted || stats2.RecordsCopied != 2 {
		t.Fatalf("pass 2: expected shrunk 2-segment coalesce to succeed copying 2 records, got=%+v", stats2)
	}
}

func TestCompactStorage_ValueLogRewriteMaxCopiedBytesPreservesUncappedRemainingDebt(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()

	d, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer closeNoErr(t, d)

	// Create 3 sealed lane-0 segments, each with 1 live 4 KiB record and 1 dead
	// 8 KiB record (~67% stale), plus a 4th active segment so all 3 are sealed
	// and eligible for stale value-log rewrite.
	const livePayload = 4096
	const deadPayload = 8192
	for seg := 1; seg <= 3; seg++ {
		ptrs := appendPointersInNewSegment(t, dir, 0, uint32(seg), uint64(99_100_000+seg*10), 2, func(i int) []byte {
			if i == 0 {
				return bytes.Repeat([]byte{byte('L' + seg)}, livePayload)
			}
			return bytes.Repeat([]byte{byte('D' + seg)}, deadPayload)
		})
		b := d.NewBatch().(*Batch)
		liveKey := []byte(fmt.Sprintf("live-%d", seg))
		deadKey := []byte(fmt.Sprintf("dead-%d", seg))
		if err := b.SetPointer(liveKey, ptrs[0]); err != nil {
			t.Fatalf("SetPointer(live-%d): %v", seg, err)
		}
		if err := b.SetPointer(deadKey, ptrs[1]); err != nil {
			t.Fatalf("SetPointer(dead-%d): %v", seg, err)
		}
		if err := b.Write(); err != nil {
			t.Fatalf("Write(%d): %v", seg, err)
		}
		closeNoErr(t, b)
		if err := d.Delete(deadKey); err != nil {
			t.Fatalf("Delete(dead-%d): %v", seg, err)
		}
	}
	// Create a 4th lane-0 segment (newest = active) so segments 1..3 are all
	// sealed and eligible for stale value-log rewrite.
	activePtrs := appendPointersInNewSegment(t, dir, 0, 4, 99_100_900, 1, func(int) []byte {
		return bytes.Repeat([]byte("A"), 512)
	})
	ab := d.NewBatch().(*Batch)
	if err := ab.SetPointer([]byte("active-4"), activePtrs[0]); err != nil {
		t.Fatalf("SetPointer(active-4): %v", err)
	}
	if err := ab.Write(); err != nil {
		t.Fatalf("Write(active-4): %v", err)
	}
	closeNoErr(t, ab)
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	// Cap per-pass copied bytes to 5 KiB so pass 1 rewrites only 1 of the 3
	// stale segments (~4 KiB live each), leaving 2 stale segments remaining.
	stats, err := d.CompactStorage(ctx, CompactStorageOptions{
		Mode:                          CompactStorageFull,
		ValueLogRewriteMaxCopiedBytes: 5 << 10,
	})
	if err != nil {
		t.Fatalf("CompactStorage: %v", err)
	}
	if stats.ValueLogRewrite.RecordsCopied != 1 {
		t.Fatalf("expected bounded pass to rewrite 1 live record (1 segment slice), got RecordsCopied=%d", stats.ValueLogRewrite.RecordsCopied)
	}
	if stats.PolicyFullyCompacted {
		t.Fatalf("expected PolicyFullyCompacted=false while 2 stale segments remain, got stats=%+v", stats)
	}
	if stats.RemainingDebt.ValueLogRewriteSegments < 2 {
		t.Fatalf("expected final audit to report full uncapped remaining rewrite segments (>=2), got %d (plan=%+v)",
			stats.RemainingDebt.ValueLogRewriteSegments, stats.ValueLogRewritePlan)
	}

	// Verify final audit RemainingDebt matches an independent uncapped plan.
	uncappedPlan, err := d.CompactStoragePlan(ctx, CompactStorageOptions{
		Mode: CompactStorageFull,
	})
	if err != nil {
		t.Fatalf("CompactStoragePlan: %v", err)
	}
	if stats.RemainingDebt.ValueLogRewriteSegments != uncappedPlan.RemainingDebt.ValueLogRewriteSegments {
		t.Fatalf("final audit remaining rewrite segments=%d != uncapped plan=%d",
			stats.RemainingDebt.ValueLogRewriteSegments, uncappedPlan.RemainingDebt.ValueLogRewriteSegments)
	}
	if stats.RemainingDebt.ValueLogRewriteBytes != uncappedPlan.RemainingDebt.ValueLogRewriteBytes {
		t.Fatalf("final audit remaining rewrite bytes=%d != uncapped plan=%d",
			stats.RemainingDebt.ValueLogRewriteBytes, uncappedPlan.RemainingDebt.ValueLogRewriteBytes)
	}

	// Calling RefreshCompactStorageReport with the same per-pass MaxCopiedBytes
	// budget (as cached kv.DB.CompactStorage does after post-compaction cleanup)
	// must also preserve full uncapped RemainingDebt and ValueLogRewritePlan.
	refreshed := stats
	if err := d.RefreshCompactStorageReport(ctx, CompactStorageOptions{
		Mode:                          CompactStorageFull,
		ValueLogRewriteMaxCopiedBytes: 5 << 10,
	}, &refreshed); err != nil {
		t.Fatalf("RefreshCompactStorageReport: %v", err)
	}
	if refreshed.PolicyFullyCompacted {
		t.Fatalf("RefreshCompactStorageReport reported PolicyFullyCompacted=true with 2 stale segments remaining: %+v", refreshed)
	}
	if refreshed.RemainingDebt.ValueLogRewriteSegments != uncappedPlan.RemainingDebt.ValueLogRewriteSegments {
		t.Fatalf("RefreshCompactStorageReport remaining rewrite segments=%d != uncapped plan=%d (plan=%+v)",
			refreshed.RemainingDebt.ValueLogRewriteSegments, uncappedPlan.RemainingDebt.ValueLogRewriteSegments, refreshed.ValueLogRewritePlan)
	}
	if refreshed.RemainingDebt.ValueLogRewriteBytes != uncappedPlan.RemainingDebt.ValueLogRewriteBytes {
		t.Fatalf("RefreshCompactStorageReport remaining rewrite bytes=%d != uncapped plan=%d",
			refreshed.RemainingDebt.ValueLogRewriteBytes, uncappedPlan.RemainingDebt.ValueLogRewriteBytes)
	}
}
