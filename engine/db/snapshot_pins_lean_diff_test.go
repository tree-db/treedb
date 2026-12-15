package db

import (
	"bytes"
	"encoding/json"
	"math"
	"math/rand"
	"testing"

	"treedb.dev/internal/freelist"
	"treedb.dev/internal/lifecycle"
	"treedb.dev/internal/proofs"
)

const (
	dbSnapshotOracleDomain = "cache_snapshot"
	dbSnapshotOracleOp     = "check_snapshot_unused"
)

type dbSnapshotRetiredJSON struct {
	PageID                 uint64 `json:"page_id"`
	LastReachableCommitSeq uint64 `json:"last_reachable_commit_seq"`
}

type dbSnapshotExtentJSON struct {
	StartID                uint64 `json:"start_id"`
	Count                  uint32 `json:"count"`
	Kind                   string `json:"kind"`
	LastReachableCommitSeq uint64 `json:"last_reachable_commit_seq"`
}

type dbSnapshotPinJSON struct {
	PinID     uint64 `json:"pin_id"`
	CommitSeq uint64 `json:"commit_seq"`
}

type dbSnapshotUnusedInput struct {
	HighWater        uint64                  `json:"high_water"`
	FreePages        []uint64                `json:"free_pages"`
	RetiredPages     []dbSnapshotRetiredJSON `json:"retired_pages"`
	Extents          []dbSnapshotExtentJSON  `json:"extents"`
	ActivePins       []dbSnapshotPinJSON     `json:"active_pins,omitempty"`
	InFlightAcquires uint64                  `json:"in_flight_acquires,omitempty"`
	PageID           uint64                  `json:"page_id"`
	OldestCommit     *uint64                 `json:"oldest_commit,omitempty"`
	Live             bool                    `json:"live"`
}

type dbSnapshotUnusedOutput struct {
	Unused    bool    `json:"unused"`
	Err       string  `json:"err"`
	MinPinned *uint64 `json:"min_pinned,omitempty"`
}

func compareDBSnapshotOutputs(a, b dbSnapshotUnusedOutput) (bool, []byte, []byte) {
	ab, _ := json.Marshal(a)
	bb, _ := json.Marshal(b)
	return bytes.Equal(ab, bb), ab, bb
}

func evalDBSnapshotPinsGo(t testing.TB, database *DB, in dbSnapshotUnusedInput) dbSnapshotUnusedOutput {
	t.Helper()

	minSeq := database.MinPinnedSnapshotCommitSeq()
	var minPinned *uint64
	if minSeq != math.MaxUint64 {
		v := minSeq
		minPinned = &v
	}

	retired := make(map[uint64]uint64, len(in.RetiredPages))
	for _, r := range in.RetiredPages {
		retired[r.PageID] = r.LastReachableCommitSeq
	}
	g := freelist.MustNewFreelistGenerationV1(1, in.HighWater, in.FreePages, retired)

	unused, err := g.SnapshotPageUnusedV1(in.PageID, minSeq)
	errStr := ""
	if err != nil {
		errStr = "ErrGenerationFormat"
		unused = false
	}
	return dbSnapshotUnusedOutput{
		Unused:    unused,
		Err:       errStr,
		MinPinned: minPinned,
	}
}

// buildDBWithMultiGenPins constructs a real DB with multiple tracked index
// generations (retired + current), acquires real Snapshots for each pin across
// those generations, and sets the in-flight acquire counter.
func buildDBWithMultiGenPins(t testing.TB, pins []dbSnapshotPinJSON, inFlight uint64) (*DB, func()) {
	t.Helper()

	genCount := 3
	gens := make([]*indexGen, genCount)
	for i := 0; i < genCount; i++ {
		g := &indexGen{registry: lifecycle.NewReaderRegistry()}
		g.id = uint64(i + 1)
		g.refs.Store(1)
		gens[i] = g
	}

	database := &DB{snapPool: NewSnapshotPool()}
	for _, g := range gens {
		database.trackIndex(g)
	}
	database.idx.Store(gens[0])
	database.state.Store(&DBState{CommitSeq: 1, RootPageID: 10})

	snaps := make([]*Snapshot, 0, len(pins))
	for i, p := range pins {
		gen := gens[i%genCount]
		st := &DBState{CommitSeq: p.CommitSeq, RootPageID: 10 + uint64(i+1)}
		database.idx.Store(gen)
		database.state.Store(st)
		database.publishSnapshotView(gen, st, nil, nil)
		snap := database.AcquireSnapshot()
		if snap == nil {
			t.Fatalf("AcquireSnapshot returned nil for pin %+v", p)
		}
		snaps = append(snaps, snap)
	}

	// Leave the last generation as current so earlier generations are retired
	// while still tracked in database.idxAll.
	lastGen := gens[genCount-1]
	database.idx.Store(lastGen)
	if inFlight > 0 {
		database.snapshotAcquireRO[0].Store(int32(inFlight))
	}

	cleanup := func() {
		database.snapshotAcquireRO[0].Store(0)
		for _, s := range snaps {
			_ = s.Close()
		}
	}
	return database, cleanup
}

// TestSnapshotPinsLeanDiff differentially verifies the production
// DB.MinPinnedSnapshotCommitSeq implementation (across current and retired
// index generations and in-flight snapshot acquisitions) paired with
// FreelistGenerationV1.SnapshotPageUnusedV1 against Lean's check_snapshot_unused
// oracle and committed golden vectors.
func TestSnapshotPinsLeanDiff(t *testing.T) {
	client := proofs.OpenOracle(t)

	// 1. Verify committed golden vectors whose oldest_commit is derived from
	// active_pins + in_flight_acquires (read-only; runs in zero-Lean fallback too).
	vectors := proofs.LoadVectorFile(t, client, dbSnapshotOracleDomain)
	pinVecCount := 0
	for _, v := range vectors {
		if v.Op != dbSnapshotOracleOp {
			continue
		}
		var in dbSnapshotUnusedInput
		if err := json.Unmarshal(v.Input, &in); err != nil {
			t.Fatalf("decode golden vector %q input: %v", v.Name, err)
		}
		if in.OldestCommit != nil || in.Live || len(in.Extents) > 0 {
			continue
		}
		pinVecCount++
		var want dbSnapshotUnusedOutput
		if err := json.Unmarshal(v.Expected, &want); err != nil {
			t.Fatalf("decode golden vector %q expected: %v", v.Name, err)
		}
		database, cleanup := buildDBWithMultiGenPins(t, in.ActivePins, in.InFlightAcquires)
		got := evalDBSnapshotPinsGo(t, database, in)
		cleanup()
		if ok, gotJSON, wantJSON := compareDBSnapshotOutputs(got, want); !ok {
			t.Fatalf("golden vector %q mismatch against production DB.MinPinnedSnapshotCommitSeq:\n  go:   %s\n  want: %s", v.Name, gotJSON, wantJSON)
		}
	}
	if pinVecCount < 3 {
		t.Fatalf("expected at least 3 active_pins/in_flight golden vectors, found %d", pinVecCount)
	}

	checkAgainstOracle := func(label string, database *DB, in dbSnapshotUnusedInput, wantUnused bool, wantErr string, wantMin *uint64) {
		t.Helper()
		goOut := evalDBSnapshotPinsGo(t, database, in)

		wantLocal := dbSnapshotUnusedOutput{
			Unused:    wantUnused,
			Err:       wantErr,
			MinPinned: wantMin,
		}
		if ok, gotJSON, wantJSON := compareDBSnapshotOutputs(goOut, wantLocal); !ok {
			t.Fatalf("%s: production DB.MinPinnedSnapshotCommitSeq mismatch:\n  go:   %s\n  want: %s", label, gotJSON, wantJSON)
		}

		if client == nil {
			return
		}
		leanRaw, err := client.Call(dbSnapshotOracleDomain, dbSnapshotOracleOp, in)
		if err != nil {
			t.Fatalf("%s: lean oracle error: %v", label, err)
		}
		var leanOut dbSnapshotUnusedOutput
		if err := json.Unmarshal(leanRaw, &leanOut); err != nil {
			t.Fatalf("%s: decode lean output: %v (raw=%s)", label, err, string(leanRaw))
		}
		if ok, goJSON, leanJSON := compareDBSnapshotOutputs(goOut, leanOut); !ok {
			inJSON, _ := json.Marshal(in)
			scaffold := proofs.FormatCounterexampleScaffold(dbSnapshotOracleDomain, dbSnapshotOracleOp, inJSON, leanRaw, goJSON)
			t.Fatalf("%s diverged from Lean oracle:\n  go:   %s\n  lean: %s\n%s", label, goJSON, leanJSON, scaffold)
		}
	}

	u64p := func(v uint64) *uint64 { return &v }

	// 2. Lifecycle trace on a single real DB covering:
	//   (a) no active pins & no in-flight acquisitions (unbounded MaxUint64)
	//   (b) nonzero finite active pins across current AND retired generations
	//       with in_flight_acquires == 0
	//   (c) finite active pins WITH an in-flight acquisition, comparing BEFORE
	//       and AFTER the acquisition drains
	//   (d) closing retired then current snapshots until fully drained.
	idx1 := &indexGen{registry: lifecycle.NewReaderRegistry()}
	idx1.id = 1
	idx1.refs.Store(1)
	idx2 := &indexGen{registry: lifecycle.NewReaderRegistry()}
	idx2.id = 2
	idx2.refs.Store(1)
	idx3 := &indexGen{registry: lifecycle.NewReaderRegistry()}
	idx3.id = 3
	idx3.refs.Store(1)

	database := &DB{snapPool: NewSnapshotPool()}
	database.trackIndex(idx1)
	database.trackIndex(idx2)
	database.trackIndex(idx3)
	database.idx.Store(idx1)
	database.state.Store(&DBState{CommitSeq: 101, RootPageID: 11})

	retired := []dbSnapshotRetiredJSON{
		{PageID: 3, LastReachableCommitSeq: 54},
		{PageID: 4, LastReachableCommitSeq: 55},
		{PageID: 5, LastReachableCommitSeq: 101},
		{PageID: 6, LastReachableCommitSeq: 202},
	}
	mkInput := func(pins []dbSnapshotPinJSON, inFlight uint64, pageID uint64) dbSnapshotUnusedInput {
		return dbSnapshotUnusedInput{
			HighWater:        20,
			FreePages:        []uint64{2},
			RetiredPages:     retired,
			Extents:          []dbSnapshotExtentJSON{},
			ActivePins:       pins,
			InFlightAcquires: inFlight,
			PageID:           pageID,
			Live:             false,
		}
	}

	// (a) No active pins and no in-flight acquisitions -> minPinned == nil (MaxUint64).
	checkAgainstOracle("no_pins_retired_55", database, mkInput(nil, 0, 4), true, "", nil)
	checkAgainstOracle("no_pins_retired_202", database, mkInput(nil, 0, 6), true, "", nil)

	// (b) Acquire snapshots across two retired generations (101, 55) and one
	// current generation (202) with NO in-flight acquisition.
	st1 := &DBState{CommitSeq: 101, RootPageID: 11}
	database.publishSnapshotView(idx1, st1, nil, nil)
	snap1 := database.AcquireSnapshot()
	if snap1 == nil {
		t.Fatal("AcquireSnapshot snap1 returned nil")
	}
	defer func() {
		if snap1 != nil {
			_ = snap1.Close()
		}
	}()

	st2 := &DBState{CommitSeq: 55, RootPageID: 12}
	database.idx.Store(idx2)
	database.state.Store(st2)
	database.publishSnapshotView(idx2, st2, nil, nil)
	snap2 := database.AcquireSnapshot()
	if snap2 == nil {
		t.Fatal("AcquireSnapshot snap2 returned nil")
	}
	defer func() {
		if snap2 != nil {
			_ = snap2.Close()
		}
	}()

	st3 := &DBState{CommitSeq: 202, RootPageID: 13}
	database.idx.Store(idx3)
	database.state.Store(st3)
	database.publishSnapshotView(idx3, st3, nil, nil)
	snap3 := database.AcquireSnapshot()
	if snap3 == nil {
		t.Fatal("AcquireSnapshot snap3 returned nil")
	}
	defer func() {
		if snap3 != nil {
			_ = snap3.Close()
		}
	}()

	threePins := []dbSnapshotPinJSON{
		{PinID: 1, CommitSeq: 101},
		{PinID: 2, CommitSeq: 55},
		{PinID: 3, CommitSeq: 202},
	}
	// Nonzero minPinned == 55 from retired idx2: page@54 unused, page@55 protected.
	checkAgainstOracle("multi_gen_before_inflight_older", database, mkInput(threePins, 0, 3), true, "", u64p(55))
	checkAgainstOracle("multi_gen_before_inflight_boundary", database, mkInput(threePins, 0, 4), false, "", u64p(55))
	checkAgainstOracle("multi_gen_before_inflight_newer", database, mkInput(threePins, 0, 5), false, "", u64p(55))

	// (c) Start an in-flight snapshot acquisition while finite pins are held:
	// MinPinnedSnapshotCommitSeq must drop to 0 and block all reclamation.
	database.snapshotAcquireRO[0].Store(1)
	checkAgainstOracle("multi_gen_during_inflight_older", database, mkInput(threePins, 1, 3), false, "ErrGenerationFormat", u64p(0))
	checkAgainstOracle("multi_gen_during_inflight_free", database, mkInput(threePins, 1, 2), false, "ErrGenerationFormat", u64p(0))

	// Drain the in-flight acquisition: minPinned must immediately return to 55.
	database.snapshotAcquireRO[0].Store(0)
	checkAgainstOracle("multi_gen_after_inflight_drain_older", database, mkInput(threePins, 0, 3), true, "", u64p(55))
	checkAgainstOracle("multi_gen_after_inflight_drain_boundary", database, mkInput(threePins, 0, 4), false, "", u64p(55))

	// (d) Close oldest retired snapshot (55) -> minPinned advances to 101 (retired idx1).
	if err := snap2.Close(); err != nil {
		t.Fatalf("close snap2: %v", err)
	}
	snap2 = nil
	twoPins := []dbSnapshotPinJSON{
		{PinID: 1, CommitSeq: 101},
		{PinID: 3, CommitSeq: 202},
	}
	checkAgainstOracle("after_close_55_page55_reclaimable", database, mkInput(twoPins, 0, 4), true, "", u64p(101))
	checkAgainstOracle("after_close_55_page101_protected", database, mkInput(twoPins, 0, 5), false, "", u64p(101))

	// Close second retired snapshot (101) -> minPinned advances to 202 (current idx3).
	if err := snap1.Close(); err != nil {
		t.Fatalf("close snap1: %v", err)
	}
	snap1 = nil
	onePin := []dbSnapshotPinJSON{{PinID: 3, CommitSeq: 202}}
	checkAgainstOracle("after_close_101_page101_reclaimable", database, mkInput(onePin, 0, 5), true, "", u64p(202))
	checkAgainstOracle("after_close_101_page202_protected", database, mkInput(onePin, 0, 6), false, "", u64p(202))

	// Close final snapshot (202) -> unbounded again (nil / MaxUint64).
	if err := snap3.Close(); err != nil {
		t.Fatalf("close snap3: %v", err)
	}
	snap3 = nil
	checkAgainstOracle("after_full_drain_page202_reclaimable", database, mkInput(nil, 0, 6), true, "", nil)

	// 3. Randomized multi-generation pin + in-flight differential sweep against live Lean oracle.
	if client == nil {
		return
	}
	rng := rand.New(rand.NewSource(0xdb5a9244))
	for iter := 0; iter < 50; iter++ {
		numPins := rng.Intn(5)
		pins := make([]dbSnapshotPinJSON, 0, numPins)
		for j := 0; j < numPins; j++ {
			pins = append(pins, dbSnapshotPinJSON{
				PinID:     uint64(j + 1),
				CommitSeq: uint64(1 + rng.Intn(25)),
			})
		}
		var inFlight uint64
		if rng.Intn(4) == 0 {
			inFlight = uint64(1 + rng.Intn(2))
		}
		retSeq := uint64(1 + rng.Intn(25))
		in := dbSnapshotUnusedInput{
			HighWater:        16,
			FreePages:        []uint64{2},
			RetiredPages:     []dbSnapshotRetiredJSON{{PageID: 4, LastReachableCommitSeq: retSeq}},
			Extents:          []dbSnapshotExtentJSON{},
			ActivePins:       pins,
			InFlightAcquires: inFlight,
			PageID:           4,
			Live:             false,
		}
		dbInst, cleanup := buildDBWithMultiGenPins(t, pins, inFlight)
		goOut := evalDBSnapshotPinsGo(t, dbInst, in)
		cleanup()

		leanRaw, err := client.Call(dbSnapshotOracleDomain, dbSnapshotOracleOp, in)
		if err != nil {
			t.Fatalf("iter %d: lean oracle error: %v", iter, err)
		}
		var leanOut dbSnapshotUnusedOutput
		if err := json.Unmarshal(leanRaw, &leanOut); err != nil {
			t.Fatalf("iter %d: decode lean output: %v", iter, err)
		}
		if ok, goJSON, leanJSON := compareDBSnapshotOutputs(goOut, leanOut); !ok {
			inJSON, _ := json.Marshal(in)
			scaffold := proofs.FormatCounterexampleScaffold(dbSnapshotOracleDomain, dbSnapshotOracleOp, inJSON, leanRaw, goJSON)
			t.Fatalf("iter %d diverged from Lean oracle:\n  go:   %s\n  lean: %s\n%s", iter, goJSON, leanJSON, scaffold)
		}
	}
}
