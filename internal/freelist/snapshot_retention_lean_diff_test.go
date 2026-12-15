package freelist

import (
	"bytes"
	"encoding/json"
	"math"
	"math/rand"
	"sort"
	"testing"

	"treedb.dev/internal/proofs"
)

const (
	snapshotOracleDomain = "cache_snapshot"
	snapshotOracleOp     = "check_snapshot_unused"
)

type snapshotRetiredJSON struct {
	PageID                 uint64 `json:"page_id"`
	LastReachableCommitSeq uint64 `json:"last_reachable_commit_seq"`
}

type snapshotExtentJSON struct {
	StartID                uint64 `json:"start_id"`
	Count                  uint32 `json:"count"`
	Kind                   string `json:"kind"`
	LastReachableCommitSeq uint64 `json:"last_reachable_commit_seq"`
}

type snapshotPinJSON struct {
	PinID     uint64 `json:"pin_id"`
	CommitSeq uint64 `json:"commit_seq"`
}

type snapshotUnusedInput struct {
	HighWater        uint64                `json:"high_water"`
	FreePages        []uint64              `json:"free_pages"`
	RetiredPages     []snapshotRetiredJSON `json:"retired_pages"`
	Extents          []snapshotExtentJSON  `json:"extents"`
	ActivePins       []snapshotPinJSON     `json:"active_pins,omitempty"`
	InFlightAcquires uint64                `json:"in_flight_acquires,omitempty"`
	PageID           uint64                `json:"page_id"`
	OldestCommit     *uint64               `json:"oldest_commit,omitempty"`
	Live             bool                  `json:"live"`
}

type snapshotUnusedOutput struct {
	Unused    bool    `json:"unused"`
	Err       string  `json:"err"`
	MinPinned *uint64 `json:"min_pinned,omitempty"`
}

func reservationKindToString(k ReservationKindV1) string {
	switch k {
	case ReservationReusedData:
		return "reused_data"
	case ReservationAppendedData:
		return "appended_data"
	case ReservationTargetMetadata:
		return "target_metadata"
	case ReservationPendingMetadataRetirement:
		return "pending_metadata_retirement"
	case ReservationAbandonedAppend:
		return "abandoned_append"
	default:
		return "unknown"
	}
}

func parseReservationKind(t testing.TB, s string) ReservationKindV1 {
	t.Helper()
	switch s {
	case "reused_data":
		return ReservationReusedData
	case "appended_data":
		return ReservationAppendedData
	case "target_metadata":
		return ReservationTargetMetadata
	case "pending_metadata_retirement":
		return ReservationPendingMetadataRetirement
	case "abandoned_append":
		return ReservationAbandonedAppend
	default:
		t.Fatalf("unknown reservation kind %q", s)
		return 0
	}
}

func computeMinPinnedGo(pins []snapshotPinJSON, inFlight uint64) *uint64 {
	if inFlight > 0 {
		z := uint64(0)
		return &z
	}
	if len(pins) == 0 {
		return nil
	}
	min := uint64(math.MaxUint64)
	for _, p := range pins {
		if p.CommitSeq < min {
			min = p.CommitSeq
		}
	}
	return &min
}

func evalSnapshotUnusedGo(t testing.TB, in snapshotUnusedInput, mutateOffByOneLE bool) snapshotUnusedOutput {
	t.Helper()

	retired := make(map[uint64]uint64, len(in.RetiredPages))
	for _, r := range in.RetiredPages {
		retired[r.PageID] = r.LastReachableCommitSeq
	}
	g := MustNewFreelistGenerationV1(1, in.HighWater, in.FreePages, retired)
	extents := make([]ReservationExtentV1, 0, len(in.Extents))
	for _, e := range in.Extents {
		extents = append(extents, ReservationExtentV1{
			StartPageID:            e.StartID,
			Count:                  e.Count,
			Kind:                   parseReservationKind(t, e.Kind),
			LastReachableCommitSeq: e.LastReachableCommitSeq,
		})
	}
	sort.Slice(extents, func(i, j int) bool {
		return extents[i].StartPageID < extents[j].StartPageID
	})
	g.record.Extents = extents

	minPinned := computeMinPinnedGo(in.ActivePins, in.InFlightAcquires)
	var oldest uint64
	if in.OldestCommit != nil {
		oldest = *in.OldestCommit
	} else if minPinned != nil {
		oldest = *minPinned
	} else {
		oldest = math.MaxUint64
	}

	var (
		unused bool
		err    error
	)
	if mutateOffByOneLE {
		unused, err = evalSnapshotUnusedMutatedLE(g, in.PageID, oldest, in.Live)
	} else if !in.Live {
		unused, err = g.SnapshotPageUnusedV1(in.PageID, oldest)
	} else {
		unused, _, err = g.pageUnavailableWithWorkV1(in.PageID, oldest, true, nil)
	}

	errStr := ""
	if err != nil {
		errStr = "ErrGenerationFormat"
		unused = false
	}
	return snapshotUnusedOutput{
		Unused:    unused,
		Err:       errStr,
		MinPinned: minPinned,
	}
}

// evalSnapshotUnusedMutatedLE reproduces the off-by-one `retired <= oldestCommit`
// mutation for negative control testing.
func evalSnapshotUnusedMutatedLE(g *FreelistGenerationV1, id, oldestCommit uint64, live bool) (bool, error) {
	if g == nil || oldestCommit == 0 || id < 2 || id >= g.highWater {
		return false, ErrGenerationFormat
	}
	key := id >> freelistChunkShift
	for n := g.root; n != nil; {
		if n.chunk != nil {
			if n.minChunk != key {
				break
			}
			offset := id & (freelistChunkSize - 1)
			// MUTATION: <= instead of < !
			if n.chunk.isFree(offset) || (n.chunk.retired[offset] != 0 && (live || n.chunk.retired[offset] <= oldestCommit)) {
				return true, nil
			}
			break
		}
		if n.freeCount+n.retiredCount == 0 || chunkPrefixV1(key, int(n.depth)) != n.prefix {
			break
		}
		n = n.child[chunkNibble(key, int(n.depth))]
	}
	for _, extent := range g.record.Extents {
		if id >= extent.StartPageID && id-extent.StartPageID < uint64(extent.Count) {
			if live && (extent.Kind == ReservationTargetMetadata || extent.Kind == ReservationAbandonedAppend) {
				return true, nil
			}
			if extent.Kind == ReservationPendingMetadataRetirement {
				// MUTATION: <= instead of < !
				return live || (extent.LastReachableCommitSeq != 0 && extent.LastReachableCommitSeq <= oldestCommit), nil
			}
		}
	}
	return false, nil
}

func compareSnapshotOutputs(a, b snapshotUnusedOutput) (bool, []byte, []byte) {
	ab, _ := json.Marshal(a)
	bb, _ := json.Marshal(b)
	return bytes.Equal(ab, bb), ab, bb
}

func u64ValPtr(v uint64) *uint64 { return &v }

func TestSnapshotRetentionLeanDiff(t *testing.T) {
	client := proofs.OpenOracle(t)

	// 1. Verify committed golden vectors (read-only; also runs in zero-Lean fallback mode).
	vectors := proofs.LoadVectorFile(t, client, snapshotOracleDomain)
	snapVecCount := 0
	for _, v := range vectors {
		if v.Op != snapshotOracleOp {
			continue
		}
		snapVecCount++
		var in snapshotUnusedInput
		if err := json.Unmarshal(v.Input, &in); err != nil {
			t.Fatalf("decode golden vector %q input: %v", v.Name, err)
		}
		var want snapshotUnusedOutput
		if err := json.Unmarshal(v.Expected, &want); err != nil {
			t.Fatalf("decode golden vector %q expected: %v", v.Name, err)
		}
		got := evalSnapshotUnusedGo(t, in, false)
		if ok, gotJSON, wantJSON := compareSnapshotOutputs(got, want); !ok {
			t.Fatalf("golden vector %q mismatch:\n  go:   %s\n  want: %s", v.Name, gotJSON, wantJSON)
		}
	}
	if snapVecCount == 0 {
		t.Fatalf("no %q vectors found in %s golden vector file", snapshotOracleOp, snapshotOracleDomain)
	}

	if client == nil {
		return
	}

	checkCase := func(label string, in snapshotUnusedInput) {
		t.Helper()
		leanRaw, err := client.Call(snapshotOracleDomain, snapshotOracleOp, in)
		if err != nil {
			t.Fatalf("%s: lean oracle error: %v", label, err)
		}
		var leanOut snapshotUnusedOutput
		if err := json.Unmarshal(leanRaw, &leanOut); err != nil {
			t.Fatalf("%s: decode lean output: %v (raw=%s)", label, err, string(leanRaw))
		}
		goOut := evalSnapshotUnusedGo(t, in, false)
		if ok, goJSON, leanJSON := compareSnapshotOutputs(goOut, leanOut); !ok {
			inJSON, _ := json.Marshal(in)
			scaffold := proofs.FormatCounterexampleScaffold(snapshotOracleDomain, snapshotOracleOp, inJSON, leanRaw, goJSON)
			t.Fatalf("%s diverged from Lean oracle:\n  go:   %s\n  lean: %s\n%s", label, goJSON, leanJSON, scaffold)
		}
	}

	// 2. Exhaustive boundary sweep over a rich FreelistGenerationV1 instance.
	base := snapshotUnusedInput{
		HighWater: 24,
		FreePages: []uint64{2, 19},
		RetiredPages: []snapshotRetiredJSON{
			{PageID: 3, LastReachableCommitSeq: 6},
			{PageID: 4, LastReachableCommitSeq: 7},
			{PageID: 5, LastReachableCommitSeq: 8},
			{PageID: 6, LastReachableCommitSeq: 1},
		},
		Extents: []snapshotExtentJSON{
			{StartID: 8, Count: 2, Kind: "pending_metadata_retirement", LastReachableCommitSeq: 6},
			{StartID: 10, Count: 2, Kind: "pending_metadata_retirement", LastReachableCommitSeq: 7},
			{StartID: 12, Count: 2, Kind: "pending_metadata_retirement", LastReachableCommitSeq: 8},
			{StartID: 15, Count: 2, Kind: "target_metadata", LastReachableCommitSeq: 0},
			{StartID: 17, Count: 1, Kind: "abandoned_append", LastReachableCommitSeq: 0},
			{StartID: 20, Count: 1, Kind: "reused_data", LastReachableCommitSeq: 0},
			{StartID: 21, Count: 1, Kind: "appended_data", LastReachableCommitSeq: 0},
		},
	}

	pageIDs := make([]uint64, 0, 28)
	for id := uint64(0); id <= 25; id++ {
		pageIDs = append(pageIDs, id)
	}
	oldestCommits := []uint64{0, 1, 6, 7, 8, 9}
	for _, live := range []bool{false, true} {
		for _, oldest := range oldestCommits {
			for _, id := range pageIDs {
				c := base
				c.PageID = id
				c.OldestCommit = u64ValPtr(oldest)
				c.Live = live
				checkCase("exhaustive_boundary", c)
			}
		}
	}

	// 3. Active pins with in_flight_acquires == 0 (nonzero finite min_pinned)
	// and empty pins (unbounded MaxUint64) as well as in-flight acquires forcing min_pinned = 0.
	activePinSets := []struct {
		label    string
		pins     []snapshotPinJSON
		inFlight uint64
	}{
		{
			label:    "active_pins_nonzero_min",
			pins:     []snapshotPinJSON{{PinID: 1, CommitSeq: 12}, {PinID: 2, CommitSeq: 7}, {PinID: 3, CommitSeq: 9}},
			inFlight: 0,
		},
		{
			label:    "active_pins_empty_unbounded",
			pins:     nil,
			inFlight: 0,
		},
		{
			label:    "inflight_acquire_blocks",
			pins:     []snapshotPinJSON{{PinID: 1, CommitSeq: 10}, {PinID: 2, CommitSeq: 7}},
			inFlight: 1,
		},
	}
	for _, ps := range activePinSets {
		for _, live := range []bool{false, true} {
			for _, id := range []uint64{2, 3, 4, 5, 8, 10, 12, 15} {
				c := base
				c.ActivePins = ps.pins
				c.InFlightAcquires = ps.inFlight
				c.PageID = id
				c.OldestCommit = nil // derived from active_pins + in_flight_acquires
				c.Live = live
				checkCase(ps.label, c)
			}
		}
	}

	// 4. Randomized FreelistGenerationV1 fuzzing.
	rng := rand.New(rand.NewSource(0x5a905407244))
	kinds := []ReservationKindV1{
		ReservationReusedData,
		ReservationAppendedData,
		ReservationTargetMetadata,
		ReservationPendingMetadataRetirement,
		ReservationAbandonedAppend,
	}
	for iter := 0; iter < 100; iter++ {
		highWater := uint64(16 + rng.Intn(32))
		used := make(map[uint64]bool)
		var freePages []uint64
		var retiredPages []snapshotRetiredJSON
		var extents []snapshotExtentJSON

		// Assign some pages as free or retired.
		for id := uint64(2); id < highWater; id++ {
			r := rng.Intn(10)
			if r == 0 {
				freePages = append(freePages, id)
				used[id] = true
			} else if r == 1 || r == 2 {
				retiredPages = append(retiredPages, snapshotRetiredJSON{
					PageID:                 id,
					LastReachableCommitSeq: uint64(1 + rng.Intn(10)),
				})
				used[id] = true
			}
		}
		// Add non-overlapping reservation extents on unused pages.
		for id := uint64(2); id < highWater; {
			if !used[id] && rng.Intn(5) == 0 {
				cnt := uint32(1)
				if id+1 < highWater && !used[id+1] && rng.Intn(2) == 0 {
					cnt = 2
				}
				k := kinds[rng.Intn(len(kinds))]
				var retSeq uint64
				if k == ReservationPendingMetadataRetirement {
					retSeq = uint64(1 + rng.Intn(10))
				}
				extents = append(extents, snapshotExtentJSON{
					StartID:                id,
					Count:                  cnt,
					Kind:                   reservationKindToString(k),
					LastReachableCommitSeq: retSeq,
				})
				id += uint64(cnt)
			} else {
				id++
			}
		}

		oldest := uint64(rng.Intn(12))
		live := rng.Intn(2) == 1
		pid := uint64(rng.Intn(int(highWater) + 3))
		checkCase("randomized_generation", snapshotUnusedInput{
			HighWater:    highWater,
			FreePages:    freePages,
			RetiredPages: retiredPages,
			Extents:      extents,
			PageID:       pid,
			OldestCommit: u64ValPtr(oldest),
			Live:         live,
		})
	}
}

func TestSnapshotRetentionLeanMutationNegativeControl(t *testing.T) {
	client := proofs.OpenOracle(t)

	// Exact boundary cases: lastReachableCommitSeq == oldestCommit (7 == 7).
	cases := []struct {
		name string
		in   snapshotUnusedInput
	}{
		{
			name: "retired_page_at_pinned_boundary",
			in: snapshotUnusedInput{
				HighWater:    20,
				FreePages:    []uint64{2},
				RetiredPages: []snapshotRetiredJSON{{PageID: 4, LastReachableCommitSeq: 7}},
				Extents:      []snapshotExtentJSON{},
				PageID:       4,
				OldestCommit: u64ValPtr(7),
				Live:         false,
			},
		},
		{
			name: "pending_metadata_retirement_at_pinned_boundary",
			in: snapshotUnusedInput{
				HighWater:    20,
				FreePages:    []uint64{2},
				RetiredPages: []snapshotRetiredJSON{},
				Extents: []snapshotExtentJSON{
					{StartID: 12, Count: 2, Kind: "pending_metadata_retirement", LastReachableCommitSeq: 7},
				},
				PageID:       12,
				OldestCommit: u64ValPtr(7),
				Live:         false,
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var refOut snapshotUnusedOutput
			if client != nil {
				raw, err := client.Call(snapshotOracleDomain, snapshotOracleOp, tc.in)
				if err != nil {
					t.Fatalf("lean oracle error: %v", err)
				}
				if err := json.Unmarshal(raw, &refOut); err != nil {
					t.Fatalf("decode lean output: %v", err)
				}
			} else {
				refOut = evalSnapshotUnusedGo(t, tc.in, false)
			}

			cleanOut := evalSnapshotUnusedGo(t, tc.in, false)
			if ok, cleanJSON, refJSON := compareSnapshotOutputs(cleanOut, refOut); !ok {
				t.Fatalf("clean Go diverged from reference:\n  clean: %s\n  ref:   %s", cleanJSON, refJSON)
			}
			if cleanOut.Unused || cleanOut.Err != "" {
				t.Fatalf("expected boundary page to remain protected (unused=false, err=''), got %+v", cleanOut)
			}

			mutatedOut := evalSnapshotUnusedGo(t, tc.in, true)
			if ok, _, _ := compareSnapshotOutputs(mutatedOut, refOut); ok {
				t.Fatalf("negative control failed: off-by-one retired <= oldestCommit mutation was NOT caught")
			}
			if !mutatedOut.Unused {
				t.Fatalf("expected mutated evaluator to wrongly report unused=true, got %+v", mutatedOut)
			}
		})
	}
}
