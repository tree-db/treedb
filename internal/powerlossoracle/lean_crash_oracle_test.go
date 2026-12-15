package powerlossoracle

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"

	"treedb.dev/internal/durabilitycut"
	"treedb.dev/internal/proofs"
)

const (
	crashProtocolDomain      = "crash_protocol"
	envPowerLossEvidenceRoot = "TREEDB_POWERLOSS_EVIDENCE_ROOT"
)

// Lean JSON wire types for CrashProtocol.handleOracle.

type leanResource struct {
	Kind   string `json:"kind"`
	ID     string `json:"id"`
	Stable bool   `json:"stable"`
	Live   bool   `json:"live"`
}

type leanGeneration struct {
	Sequence    uint64         `json:"sequence"`
	Recoverable bool           `json:"recoverable"`
	Resources   []leanResource `json:"resources"`
	AppliedLSN  uint64         `json:"applied_lsn"`
	LivePages   []uint64       `json:"live_pages"`
}

type leanAck struct {
	Sequence uint64 `json:"sequence"`
	Durable  bool   `json:"durable"`
}

type leanCommandFrame struct {
	LSN           uint64         `json:"lsn"`
	ChecksumValid bool           `json:"checksum_valid"`
	Dependencies  []leanResource `json:"dependencies"`
	Applied       bool           `json:"applied"`
}

type leanScenarioInput struct {
	Name                      string                       `json:"name"`
	Cut                       string                       `json:"cut"`
	Generations               []leanGeneration             `json:"generations"`
	Acknowledged              []leanAck                    `json:"acknowledged"`
	RecoveredAcknowledgements []uint64                     `json:"recovered_acknowledgements"`
	LatestSealedSequence      uint64                       `json:"latest_sealed_sequence"`
	SelectedSequence          uint64                       `json:"selected_sequence"`
	OpenedSequence            uint64                       `json:"opened_sequence"`
	OpenedAppliedLSN          uint64                       `json:"opened_applied_lsn"`
	ExpectedKeyValuesByPrefix map[string]map[string]string `json:"expected_kv_by_prefix"`
	ObservedKeyValuesByPrefix map[string]map[string]string `json:"observed_kv_by_prefix"`
	CommandFrames             []leanCommandFrame           `json:"command_frames"`
	ReusedPages               []uint64                     `json:"reused_pages"`
	RemovedResources          []leanResource               `json:"removed_resources"`
	ReopenAttempted           bool                         `json:"reopen_attempted"`
	ReopenRejected            bool                         `json:"reopen_rejected"`
}

type leanScenarioResult struct {
	Valid     bool   `json:"valid"`
	Invariant string `json:"invariant"`
	Detail    string `json:"detail"`
}

type leanObservedRecovery struct {
	Rejected              bool   `json:"rejected"`
	CommitSeq             uint64 `json:"commit_seq"`
	AppliedLSN            uint64 `json:"applied_lsn"`
	SelectedSlot          uint64 `json:"selected_slot"`
	DurableRootCommitSeq  uint64 `json:"durable_root_commit_seq"`
	DurableRootDurableSeq uint64 `json:"durable_root_durable_seq"`
	Slot0CommitSeq        uint64 `json:"slot0_commit_seq"`
	Slot1CommitSeq        uint64 `json:"slot1_commit_seq"`
	DurableWALLSN         uint64 `json:"durable_wal_lsn"`
}

type leanObservedEvidenceInput struct {
	CaseID           string               `json:"case_id"`
	Profile          string               `json:"profile"`
	WritebackVariant string               `json:"writeback_variant"`
	CutPoint         string               `json:"cut_point"`
	ExpectedOutcome  string               `json:"expected_outcome"`
	NegativeControl  bool                 `json:"negative_control"`
	Events           []string             `json:"events"`
	Recovery         leanObservedRecovery `json:"recovery"`
}

type leanObservedEvidenceResult struct {
	Valid               bool   `json:"valid"`
	NormalizedWriteback string `json:"normalized_writeback"`
	SelectedSlotOK      bool   `json:"selected_slot_ok"`
	FenceOrderOK        bool   `json:"fence_order_ok"`
	RoundsChecked       int    `json:"rounds_checked"`
	Violation           string `json:"violation"`
	Detail              string `json:"detail"`
}

func toLeanResources(rs []Resource) []leanResource {
	out := make([]leanResource, 0, len(rs))
	for _, r := range rs {
		out = append(out, leanResource{
			Kind:   string(r.Kind),
			ID:     r.ID,
			Stable: r.Stable,
			Live:   r.Live,
		})
	}
	return out
}

func scenarioToLeanInput(s Scenario) leanScenarioInput {
	gens := make([]leanGeneration, 0, len(s.Generations))
	for _, g := range s.Generations {
		livePages := g.LivePages
		if livePages == nil {
			livePages = []uint64{}
		}
		gens = append(gens, leanGeneration{
			Sequence:    g.Sequence,
			Recoverable: g.Recoverable,
			Resources:   toLeanResources(g.Resources),
			AppliedLSN:  g.AppliedLSN,
			LivePages:   livePages,
		})
	}
	acks := make([]leanAck, 0, len(s.Acknowledged))
	for _, a := range s.Acknowledged {
		acks = append(acks, leanAck{Sequence: a.Sequence, Durable: a.Durable})
	}
	recAcks := s.RecoveredAcknowledgements
	if recAcks == nil {
		recAcks = []uint64{}
	}
	frames := make([]leanCommandFrame, 0, len(s.CommandFrames))
	for _, f := range s.CommandFrames {
		frames = append(frames, leanCommandFrame{
			LSN:           f.LSN,
			ChecksumValid: f.ChecksumValid,
			Dependencies:  toLeanResources(f.Dependencies),
			Applied:       f.Applied,
		})
	}
	reused := s.ReusedPages
	if reused == nil {
		reused = []uint64{}
	}
	expKV := s.ExpectedKeyValuesByPrefix
	if expKV == nil {
		expKV = map[string]map[string]string{}
	}
	obsKV := s.ObservedKeyValuesByPrefix
	if obsKV == nil {
		obsKV = map[string]map[string]string{}
	}
	return leanScenarioInput{
		Name:                      s.Name,
		Cut:                       string(s.Cut),
		Generations:               gens,
		Acknowledged:              acks,
		RecoveredAcknowledgements: recAcks,
		LatestSealedSequence:      s.LatestSealedSequence,
		SelectedSequence:          s.SelectedSequence,
		OpenedSequence:            s.OpenedSequence,
		OpenedAppliedLSN:          s.OpenedAppliedLSN,
		ExpectedKeyValuesByPrefix: expKV,
		ObservedKeyValuesByPrefix: obsKV,
		CommandFrames:             frames,
		ReusedPages:               reused,
		RemovedResources:          toLeanResources(s.RemovedResources),
		ReopenAttempted:           s.ReopenAttempted,
		ReopenRejected:            s.ReopenRejected,
	}
}

func fromLeanResources(rs []leanResource) []Resource {
	out := make([]Resource, 0, len(rs))
	for _, r := range rs {
		out = append(out, Resource{
			Kind:   ResourceKind(r.Kind),
			ID:     r.ID,
			Stable: r.Stable,
			Live:   r.Live,
		})
	}
	return out
}

func leanInputToScenario(in leanScenarioInput) Scenario {
	gens := make([]Generation, 0, len(in.Generations))
	for _, g := range in.Generations {
		gens = append(gens, Generation{
			Sequence:    g.Sequence,
			Recoverable: g.Recoverable,
			Resources:   fromLeanResources(g.Resources),
			AppliedLSN:  g.AppliedLSN,
			LivePages:   g.LivePages,
		})
	}
	acks := make([]Acknowledgement, 0, len(in.Acknowledged))
	for _, a := range in.Acknowledged {
		acks = append(acks, Acknowledgement{Sequence: a.Sequence, Durable: a.Durable})
	}
	frames := make([]CommandFrame, 0, len(in.CommandFrames))
	for _, f := range in.CommandFrames {
		frames = append(frames, CommandFrame{
			LSN:           f.LSN,
			ChecksumValid: f.ChecksumValid,
			Dependencies:  fromLeanResources(f.Dependencies),
			Applied:       f.Applied,
		})
	}
	return Scenario{
		Name:                      in.Name,
		Cut:                       CutPoint(in.Cut),
		Generations:               gens,
		Acknowledged:              acks,
		RecoveredAcknowledgements: in.RecoveredAcknowledgements,
		LatestSealedSequence:      in.LatestSealedSequence,
		SelectedSequence:          in.SelectedSequence,
		OpenedSequence:            in.OpenedSequence,
		OpenedAppliedLSN:          in.OpenedAppliedLSN,
		ExpectedKeyValuesByPrefix: in.ExpectedKeyValuesByPrefix,
		ObservedKeyValuesByPrefix: in.ObservedKeyValuesByPrefix,
		CommandFrames:             frames,
		ReusedPages:               in.ReusedPages,
		RemovedResources:          fromLeanResources(in.RemovedResources),
		ReopenAttempted:           in.ReopenAttempted,
		ReopenRejected:            in.ReopenRejected,
	}
}

func goScenarioInvariant(err error) string {
	if err == nil {
		return ""
	}
	var v Violation
	if errors.As(err, &v) {
		return v.Invariant
	}
	return err.Error()
}

func makeCompleteGen(seq, applied uint64, livePages ...uint64) Generation {
	resources := make([]Resource, 0, len(requiredRootResourceKinds))
	for _, kind := range requiredRootResourceKinds {
		resources = append(resources, Resource{
			Kind:   kind,
			ID:     fmt.Sprintf("%s-%d", kind, seq),
			Stable: true,
			Live:   true,
		})
	}
	return Generation{
		Sequence:    seq,
		Recoverable: true,
		Resources:   resources,
		AppliedLSN:  applied,
		LivePages:   livePages,
	}
}

type scenarioCase struct {
	name          string
	scenario      Scenario
	wantInvariant string
}

func exhaustiveScenarioCases() []scenarioCase {
	// 1. Valid baseline
	validBase := Scenario{
		Name:                 "valid-base",
		Cut:                  durabilitycut.AfterMetaSync,
		Generations:          []Generation{makeCompleteGen(1, 2, 10, 11), makeCompleteGen(2, 5, 12, 13)},
		Acknowledged:         []Acknowledgement{{Sequence: 1, Durable: true}, {Sequence: 5, Durable: true}},
		LatestSealedSequence: 2,
		SelectedSequence:     2,
		OpenedSequence:       2,
		OpenedAppliedLSN:     5,
		ReopenAttempted:      true,
		ExpectedKeyValuesByPrefix: map[string]map[string]string{
			"k/": {"a": "1", "b": "2"},
		},
		ObservedKeyValuesByPrefix: map[string]map[string]string{
			"k/": {"a": "1", "b": "2"},
		},
	}

	// 2. Valid with WAL replay advance + discarded unstable suffix
	validWALReplay := Scenario{
		Name:                      "valid-wal-replay",
		Cut:                       durabilitycut.AfterDependencyFileSync,
		Generations:               []Generation{makeCompleteGen(1, 1, 10)},
		Acknowledged:              []Acknowledgement{{Sequence: 1, Durable: true}, {Sequence: 2, Durable: true}, {Sequence: 3, Durable: false}},
		RecoveredAcknowledgements: []uint64{1, 2},
		LatestSealedSequence:      1,
		SelectedSequence:          1,
		OpenedSequence:            2,
		OpenedAppliedLSN:          2,
		ReopenAttempted:           true,
		CommandFrames: []CommandFrame{
			{LSN: 2, ChecksumValid: true, Applied: true},
			{LSN: 3, ChecksumValid: false, Applied: false},
		},
	}

	// 3. Valid rejected when no complete generation exists
	validRejected := Scenario{
		Name:                 "valid-rejected-empty",
		Cut:                  durabilitycut.AfterDeletionDirectorySync,
		Generations:          []Generation{},
		LatestSealedSequence: 0,
		SelectedSequence:     0,
		OpenedSequence:       0,
		OpenedAppliedLSN:     0,
		ReopenAttempted:      true,
		ReopenRejected:       true,
	}

	// 4. InvariantPublicReopenMissing
	missingReopen := validBase
	missingReopen.Name = "viol-public-reopen-missing"
	missingReopen.ReopenAttempted = false

	// 5. InvariantIncompleteRecoverableRoot
	incompleteGen := makeCompleteGen(2, 5, 12)
	incompleteGen.Resources[0].Stable = false
	incompleteRoot := Scenario{
		Name:                 "viol-incomplete-recoverable-root",
		Cut:                  durabilitycut.AfterMetaWrite,
		Generations:          []Generation{makeCompleteGen(1, 2, 10), incompleteGen},
		LatestSealedSequence: 2,
		SelectedSequence:     1,
		OpenedSequence:       1,
		OpenedAppliedLSN:     2,
		ReopenAttempted:      true,
	}

	// 6. InvariantDurableAckLost
	durableAckLost := Scenario{
		Name:                 "viol-durable-ack-lost",
		Cut:                  durabilitycut.AfterMetaSync,
		Generations:          []Generation{makeCompleteGen(1, 2)},
		Acknowledged:         []Acknowledgement{{Sequence: 5, Durable: true}},
		LatestSealedSequence: 1,
		SelectedSequence:     1,
		OpenedSequence:       1,
		OpenedAppliedLSN:     2,
		ReopenAttempted:      true,
	}

	// 7. InvariantSelectedRootInvalid (older root selected when newer sealed complete exists)
	selectedOld := Scenario{
		Name:                 "viol-selected-root-invalid",
		Cut:                  durabilitycut.AfterMetaSync,
		Generations:          []Generation{makeCompleteGen(1, 1), makeCompleteGen(2, 2)},
		LatestSealedSequence: 2,
		SelectedSequence:     1,
		OpenedSequence:       1,
		OpenedAppliedLSN:     1,
		ReopenAttempted:      true,
	}

	// 8. InvariantKeyStateMismatch
	kvMismatch := validBase
	kvMismatch.Name = "viol-key-state-mismatch"
	kvMismatch.ObservedKeyValuesByPrefix = map[string]map[string]string{
		"k/": {"a": "1", "b": "WRONG"},
	}

	// 9. InvariantRecoverablePageReused
	pageReused := validBase
	pageReused.Name = "viol-recoverable-page-reused"
	pageReused.ReusedPages = []uint64{10}

	// 10. InvariantCommandReplayHole
	replayHole := Scenario{
		Name:                 "viol-command-replay-hole",
		Cut:                  durabilitycut.AfterAppliedLSNAdvance,
		Generations:          []Generation{makeCompleteGen(2, 10)},
		LatestSealedSequence: 2,
		SelectedSequence:     2,
		OpenedSequence:       2,
		OpenedAppliedLSN:     10,
		ReopenAttempted:      true,
		CommandFrames: []CommandFrame{
			{LSN: 12, ChecksumValid: true, Applied: true},
		},
	}

	// 11. InvariantRelaxedNonSuffixLoss
	nonSuffixLoss := Scenario{
		Name:                      "viol-relaxed-non-suffix-loss",
		Cut:                       durabilitycut.AfterUserspaceFlush,
		Generations:               []Generation{makeCompleteGen(1, 0)},
		Acknowledged:              []Acknowledgement{{Sequence: 1, Durable: false}, {Sequence: 2, Durable: false}, {Sequence: 3, Durable: false}},
		RecoveredAcknowledgements: []uint64{1, 3},
		LatestSealedSequence:      1,
		SelectedSequence:          1,
		OpenedSequence:            1,
		OpenedAppliedLSN:          0,
		ReopenAttempted:           true,
	}

	// 12. InvariantEarlySourceDeletion
	earlyDel := validBase
	earlyDel.Name = "viol-early-source-deletion"
	earlyDel.RemovedResources = []Resource{{Kind: ResourceValueLog, ID: "value-log-1"}}

	// 13. Valid MaxUint64 boundary (no uint64 overflow/wraparound drift between Go and Lean)
	validMaxUint64 := Scenario{
		Name:                 "valid-max-uint64-boundary",
		Cut:                  durabilitycut.AfterMetaSync,
		Generations:          []Generation{makeCompleteGen(math.MaxUint64, math.MaxUint64, math.MaxUint64-1)},
		Acknowledged:         []Acknowledgement{{Sequence: math.MaxUint64, Durable: true}},
		LatestSealedSequence: math.MaxUint64,
		SelectedSequence:     math.MaxUint64,
		OpenedSequence:       math.MaxUint64,
		OpenedAppliedLSN:     math.MaxUint64,
		ReopenAttempted:      true,
		CommandFrames: []CommandFrame{
			{LSN: math.MaxUint64, ChecksumValid: true, Applied: true},
		},
	}

	return []scenarioCase{
		{name: validBase.Name, scenario: validBase, wantInvariant: ""},
		{name: validWALReplay.Name, scenario: validWALReplay, wantInvariant: ""},
		{name: validRejected.Name, scenario: validRejected, wantInvariant: ""},
		{name: validMaxUint64.Name, scenario: validMaxUint64, wantInvariant: ""},
		{name: missingReopen.Name, scenario: missingReopen, wantInvariant: InvariantPublicReopenMissing},
		{name: incompleteRoot.Name, scenario: incompleteRoot, wantInvariant: InvariantIncompleteRecoverableRoot},
		{name: durableAckLost.Name, scenario: durableAckLost, wantInvariant: InvariantDurableAckLost},
		{name: selectedOld.Name, scenario: selectedOld, wantInvariant: InvariantSelectedRootInvalid},
		{name: kvMismatch.Name, scenario: kvMismatch, wantInvariant: InvariantKeyStateMismatch},
		{name: pageReused.Name, scenario: pageReused, wantInvariant: InvariantRecoverablePageReused},
		{name: replayHole.Name, scenario: replayHole, wantInvariant: InvariantCommandReplayHole},
		{name: nonSuffixLoss.Name, scenario: nonSuffixLoss, wantInvariant: InvariantRelaxedNonSuffixLoss},
		{name: earlyDel.Name, scenario: earlyDel, wantInvariant: InvariantEarlySourceDeletion},
	}
}

func buildSeedVectors(t *testing.T) []proofs.GoldenVector {
	t.Helper()
	var vecs []proofs.GoldenVector
	for _, tc := range exhaustiveScenarioCases() {
		raw, err := json.Marshal(scenarioToLeanInput(tc.scenario))
		if err != nil {
			t.Fatalf("marshal scenario %q: %v", tc.name, err)
		}
		vecs = append(vecs, proofs.GoldenVector{
			Name:  "scenario_" + tc.name,
			Op:    "eval_scenario",
			Input: raw,
		})
	}
	for _, fix := range builtInWitnessFixtures() {
		raw, err := json.Marshal(fix.input)
		if err != nil {
			t.Fatalf("marshal witness fixture %q: %v", fix.name, err)
		}
		vecs = append(vecs, proofs.GoldenVector{
			Name:  "evidence_" + fix.name,
			Op:    "check_observed_evidence",
			Input: raw,
		})
	}
	return vecs
}

func TestLeanCrashOracleScenarioParity(t *testing.T) {
	client := proofs.OpenOracle(t)

	// Always verify golden vectors (live Lean recomputes and checks drift;
	// zero-Lean mode checks committed golden vectors against Go Scenario.Validate).
	seedVecs := buildSeedVectors(t)
	golden := proofs.CheckOrUpdateVectors(t, client, crashProtocolDomain, seedVecs)
	if len(golden) == 0 {
		t.Fatal("expected non-empty golden vectors for crash_protocol")
	}

	fixtureWant := make(map[string]bool)
	for _, fix := range builtInWitnessFixtures() {
		fixtureWant["evidence_"+fix.name] = fix.wantValid
	}
	checkedScenarioGolden := 0
	checkedEvidenceGolden := 0
	for _, v := range golden {
		switch v.Op {
		case "eval_scenario":
			var in leanScenarioInput
			if err := json.Unmarshal(v.Input, &in); err != nil {
				t.Fatalf("golden vector %q: decode input: %v", v.Name, err)
			}
			var want leanScenarioResult
			if err := json.Unmarshal(v.Expected, &want); err != nil {
				t.Fatalf("golden vector %q: decode expected: %v", v.Name, err)
			}
			goErr := leanInputToScenario(in).Validate()
			goInv := goScenarioInvariant(goErr)
			if want.Valid != (goErr == nil) || want.Invariant != goInv {
				t.Fatalf("golden vector %q parity mismatch: Go=(valid=%t inv=%q err=%v) Golden=(valid=%t inv=%q detail=%q)",
					v.Name, goErr == nil, goInv, goErr, want.Valid, want.Invariant, want.Detail)
			}
			checkedScenarioGolden++
		case "check_observed_evidence":
			var want leanObservedEvidenceResult
			if err := json.Unmarshal(v.Expected, &want); err != nil {
				t.Fatalf("golden vector %q: decode expected: %v", v.Name, err)
			}
			if expValid, ok := fixtureWant[v.Name]; ok && want.Valid != expValid {
				t.Fatalf("golden vector %q: valid=%t want=%t (violation=%q detail=%q)",
					v.Name, want.Valid, expValid, want.Violation, want.Detail)
			}
			checkedEvidenceGolden++
		default:
			t.Fatalf("unexpected golden vector op %q in %q", v.Op, v.Name)
		}
	}
	if checkedScenarioGolden == 0 || checkedEvidenceGolden == 0 {
		t.Fatalf("expected both eval_scenario (%d) and check_observed_evidence (%d) golden vectors",
			checkedScenarioGolden, checkedEvidenceGolden)
	}

	// Verify all 9 invariant classes + valid cases in Go and against Lean.
	seenInvariants := make(map[string]bool)
	for _, tc := range exhaustiveScenarioCases() {
		t.Run(tc.name, func(t *testing.T) {
			goErr := tc.scenario.Validate()
			goInv := goScenarioInvariant(goErr)
			if goInv != tc.wantInvariant {
				t.Fatalf("Go Scenario.Validate() invariant=%q, want=%q (err=%v)", goInv, tc.wantInvariant, goErr)
			}
			if goInv != "" {
				seenInvariants[goInv] = true
			}
			if client == nil {
				return
			}
			raw, err := client.Call(crashProtocolDomain, "eval_scenario", scenarioToLeanInput(tc.scenario))
			if err != nil {
				t.Fatalf("Lean eval_scenario failed: %v", err)
			}
			var res leanScenarioResult
			if err := json.Unmarshal(raw, &res); err != nil {
				t.Fatalf("decode Lean eval_scenario result: %v", err)
			}
			if res.Valid != (goErr == nil) || res.Invariant != goInv {
				t.Fatalf("parity mismatch for %s: Go=(valid=%t inv=%q) Lean=(valid=%t inv=%q detail=%q)",
					tc.name, goErr == nil, goInv, res.Valid, res.Invariant, res.Detail)
			}
		})
	}

	allNine := []string{
		InvariantIncompleteRecoverableRoot,
		InvariantRecoverablePageReused,
		InvariantCommandReplayHole,
		InvariantDurableAckLost,
		InvariantRelaxedNonSuffixLoss,
		InvariantEarlySourceDeletion,
		InvariantPublicReopenMissing,
		InvariantSelectedRootInvalid,
		InvariantKeyStateMismatch,
	}
	for _, inv := range allNine {
		if !seenInvariants[inv] {
			t.Fatalf("missing test coverage for invariant %q", inv)
		}
	}

	// Randomized parity fuzzing (deterministic seed) when live Lean oracle is active.
	if client != nil {
		rng := rand.New(rand.NewSource(2452026))
		for i := 0; i < 80; i++ {
			s := randomScenario(rng, i)
			goErr := s.Validate()
			goInv := goScenarioInvariant(goErr)
			raw, err := client.Call(crashProtocolDomain, "eval_scenario", scenarioToLeanInput(s))
			if err != nil {
				t.Fatalf("randomized case %d: Lean eval_scenario error: %v", i, err)
			}
			var res leanScenarioResult
			if err := json.Unmarshal(raw, &res); err != nil {
				t.Fatalf("randomized case %d: decode result: %v", i, err)
			}
			if res.Valid != (goErr == nil) || res.Invariant != goInv {
				t.Fatalf("randomized parity mismatch #%d: Go=(valid=%t inv=%q err=%v) Lean=(valid=%t inv=%q detail=%q)",
					i, goErr == nil, goInv, goErr, res.Valid, res.Invariant, res.Detail)
			}
		}
	}
}

func randomScenario(rng *rand.Rand, idx int) Scenario {
	gen1 := makeCompleteGen(1, uint64(rng.Intn(3)+1), 10, 11)
	gen2 := makeCompleteGen(2, gen1.AppliedLSN+uint64(rng.Intn(3)+1), 20, 21)
	if rng.Intn(5) == 0 {
		gen2.Resources[rng.Intn(len(gen2.Resources))].Stable = false
	}
	sealed := uint64(1 + rng.Intn(2))
	s := Scenario{
		Name:                 fmt.Sprintf("rand-%d", idx),
		Cut:                  durabilitycut.AfterMetaSync,
		Generations:          []Generation{gen1, gen2},
		LatestSealedSequence: sealed,
		SelectedSequence:     sealed,
		OpenedSequence:       sealed,
		OpenedAppliedLSN:     gen1.AppliedLSN,
		ReopenAttempted:      rng.Intn(10) != 0,
		ReopenRejected:       rng.Intn(12) == 0,
	}
	if sealed == 2 && generationComplete(gen2) {
		s.OpenedAppliedLSN = gen2.AppliedLSN
	}
	if rng.Intn(4) == 0 {
		s.SelectedSequence = 1
	}
	if rng.Intn(4) == 0 {
		s.Acknowledged = []Acknowledgement{
			{Sequence: 1, Durable: rng.Intn(2) == 0},
			{Sequence: 2, Durable: rng.Intn(2) == 0},
			{Sequence: 3, Durable: rng.Intn(2) == 0},
		}
		if rng.Intn(2) == 0 {
			s.RecoveredAcknowledgements = []uint64{1, 3}
		} else {
			s.RecoveredAcknowledgements = []uint64{1, 2}
		}
	}
	if rng.Intn(5) == 0 {
		s.ReusedPages = []uint64{10}
	}
	if rng.Intn(5) == 0 {
		s.RemovedResources = []Resource{{Kind: ResourceValueLog, ID: "value-log-1"}}
	}
	if rng.Intn(4) == 0 {
		base := s.OpenedAppliedLSN
		s.CommandFrames = []CommandFrame{
			{LSN: base + 1, ChecksumValid: rng.Intn(3) != 0, Applied: rng.Intn(2) == 0},
			{LSN: base + 2, ChecksumValid: true, Applied: rng.Intn(2) == 0},
		}
		if rng.Intn(2) == 0 {
			s.OpenedAppliedLSN = base + 1
		}
	}
	if rng.Intn(5) == 0 {
		s.ExpectedKeyValuesByPrefix = map[string]map[string]string{"p/": {"k": "v1"}}
		if rng.Intn(2) == 0 {
			s.ObservedKeyValuesByPrefix = map[string]map[string]string{"p/": {"k": "v1"}}
		} else {
			s.ObservedKeyValuesByPrefix = map[string]map[string]string{"p/": {"k": "v2"}}
		}
	}
	return s
}

// Witness contract & evidence trace schemas (matching engine/kv/testdata/power_loss_witness_contracts.json
// and internal/powerlosscert/bundle.go).

type witnessContractFile struct {
	SchemaVersion string                `json:"schema_version"`
	Cases         []witnessContractCase `json:"cases"`
}

type witnessContractCase struct {
	ID                string `json:"id"`
	Profile           string `json:"profile"`
	WritebackVariant  string `json:"writeback_variant"`
	CutPoint          string `json:"cut_point"`
	ExpectedOutcome   string `json:"expected_outcome"`
	NegativeControlID string `json:"negative_control_id,omitempty"`
}

type observedOperationTrace struct {
	SchemaVersion      string   `json:"schema_version"`
	CutID              string   `json:"cut_id"`
	VariantID          string   `json:"variant_id"`
	DeclaredCutPoint   string   `json:"declared_cut_point"`
	ReplayWindow       string   `json:"replay_window,omitempty"`
	ObservedEventCount int      `json:"observed_event_count"`
	Events             []string `json:"events"`
}

type observedRecoveryTrace struct {
	SchemaVersion string            `json:"schema_version"`
	Rejected      bool              `json:"rejected"`
	ErrorType     string            `json:"error_type"`
	Error         string            `json:"error"`
	CommitSeq     uint64            `json:"commit_seq"`
	AppliedLSN    uint64            `json:"applied_lsn"`
	Stats         map[string]string `json:"stats"`
}

func repoRootFromTest(t *testing.T) string {
	t.Helper()
	if _, file, _, ok := runtime.Caller(0); ok && filepath.IsAbs(file) {
		candidate := filepath.Clean(filepath.Join(filepath.Dir(file), "..", ".."))
		if _, err := os.Stat(filepath.Join(candidate, "go.mod")); err == nil {
			return candidate
		}
	}
	dir, err := os.Getwd()
	if err != nil {
		t.Fatalf("getwd: %v", err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatal("could not locate repository root (go.mod not found)")
		}
		dir = parent
	}
}

func parseStatUint64(t *testing.T, stats map[string]string, key string) uint64 {
	t.Helper()
	v, ok := stats[key]
	if !ok || v == "" {
		return 0
	}
	n, err := strconv.ParseUint(v, 10, 64)
	if err != nil {
		t.Fatalf("parse stat %s=%q: %v", key, v, err)
	}
	return n
}

func buildObservedEvidenceInput(t *testing.T, wc witnessContractCase, opTrace observedOperationTrace, recTrace observedRecoveryTrace) leanObservedEvidenceInput {
	t.Helper()
	rec := leanObservedRecovery{
		Rejected:   recTrace.Rejected,
		CommitSeq:  recTrace.CommitSeq,
		AppliedLSN: recTrace.AppliedLSN,
	}
	if !recTrace.Rejected {
		rec.SelectedSlot = parseStatUint64(t, recTrace.Stats, "treedb.durable_root.selected_slot")
		rec.DurableRootCommitSeq = parseStatUint64(t, recTrace.Stats, "treedb.durable_root.commit_seq")
		rec.DurableRootDurableSeq = parseStatUint64(t, recTrace.Stats, "treedb.durable_root.durable_seq")
		rec.Slot0CommitSeq = parseStatUint64(t, recTrace.Stats, "treedb.durable_root.slot0.commit_seq")
		rec.Slot1CommitSeq = parseStatUint64(t, recTrace.Stats, "treedb.durable_root.slot1.commit_seq")
		rec.DurableWALLSN = parseStatUint64(t, recTrace.Stats, "treedb.command_wal.durable_wal_lsn")
	}
	return leanObservedEvidenceInput{
		CaseID:           wc.ID,
		Profile:          wc.Profile,
		WritebackVariant: wc.WritebackVariant,
		CutPoint:         wc.CutPoint,
		ExpectedOutcome:  wc.ExpectedOutcome,
		NegativeControl:  wc.NegativeControlID != "",
		Events:           opTrace.Events,
		Recovery:         rec,
	}
}

type builtInWitnessFixture struct {
	name      string
	input     leanObservedEvidenceInput
	wantValid bool
}

func builtInWitnessFixtures() []builtInWitnessFixture {
	return []builtInWitnessFixture{
		{
			name: "durable_ordinary_ack",
			input: leanObservedEvidenceInput{
				CaseID:           "durable-ordinary-ack",
				Profile:          "command_wal_durable",
				WritebackVariant: "stable_bytes_only",
				CutPoint:         "after-meta-sync",
				ExpectedOutcome:  "accepted:stable-root",
				NegativeControl:  false,
				Events: []string{
					"cut:before-dependency-file-sync:command-wal",
					"cut:after-dependency-file-sync:command-wal",
					"cut:before-index-data-sync:index",
					"cut:after-index-data-sync:index",
					"cut:before-meta-write:meta",
					"cut:after-meta-write:meta",
					"cut:before-meta-sync:meta",
					"cut:after-meta-sync:meta",
				},
				Recovery: leanObservedRecovery{
					Rejected:              false,
					CommitSeq:             5,
					AppliedLSN:            3,
					SelectedSlot:          0,
					DurableRootCommitSeq:  5,
					DurableRootDurableSeq: 5,
					Slot0CommitSeq:        5,
					Slot1CommitSeq:        4,
					DurableWALLSN:         0,
				},
			},
			wantValid: true,
		},
		{
			name: "empty_sync_rotated_wal",
			input: leanObservedEvidenceInput{
				CaseID:           "empty-sync-rotated-wal",
				Profile:          "command_wal_relaxed",
				WritebackVariant: "synced-only",
				CutPoint:         "after-dependency-file-sync",
				ExpectedOutcome:  "accepted:stable-root",
				NegativeControl:  false,
				Events: []string{
					"cut:before-dependency-file-sync:command-wal",
					"cut:after-dependency-file-sync:command-wal",
					"cut:before-new-file-directory-sync:command-wal",
					"cut:after-new-file-directory-sync:command-wal",
				},
				Recovery: leanObservedRecovery{
					Rejected:              false,
					CommitSeq:             3,
					AppliedLSN:            2,
					SelectedSlot:          0,
					DurableRootCommitSeq:  3,
					DurableRootDurableSeq: 3,
					Slot0CommitSeq:        3,
					Slot1CommitSeq:        2,
					DurableWALLSN:         2,
				},
			},
			wantValid: true,
		},
		{
			name: "retained_torn_meta_fallback",
			input: leanObservedEvidenceInput{
				CaseID:           "retained-torn-meta",
				Profile:          "no_wal_fast",
				WritebackVariant: "bounded_format_tear",
				CutPoint:         "after-meta-write",
				ExpectedOutcome:  "accepted:old-root",
				NegativeControl:  true,
				Events: []string{
					"cut:before-index-data-sync:index",
					"cut:after-index-data-sync:index",
					"cut:before-meta-write:meta",
					"cut:after-meta-write:meta",
				},
				Recovery: leanObservedRecovery{
					Rejected:              false,
					CommitSeq:             2,
					AppliedLSN:            0,
					SelectedSlot:          1,
					DurableRootCommitSeq:  2,
					DurableRootDurableSeq: 2,
					Slot0CommitSeq:        0,
					Slot1CommitSeq:        2,
					DurableWALLSN:         0,
				},
			},
			wantValid: true,
		},
		{
			name: "durable_prefix_rid_hole_rejected",
			input: leanObservedEvidenceInput{
				CaseID:           "durable-prefix-rid-hole",
				Profile:          "command_wal_durable",
				WritebackVariant: "stable_bytes_only",
				CutPoint:         "after-deletion-directory-sync",
				ExpectedOutcome:  "rejected:missing-value-log-rid",
				NegativeControl:  true,
				Events: []string{
					"cut:before-wal-or-asset-unlink:value-log",
					"cut:after-wal-or-asset-unlink:value-log",
					"cut:before-deletion-directory-sync:value-log",
					"cut:after-deletion-directory-sync:value-log",
				},
				Recovery: leanObservedRecovery{
					Rejected:   true,
					CommitSeq:  0,
					AppliedLSN: 0,
				},
			},
			wantValid: true,
		},
		{
			name: "neg_early_meta_before_index_sync",
			input: leanObservedEvidenceInput{
				CaseID:           "neg-early-meta-index",
				Profile:          "no_wal_fast",
				WritebackVariant: "stable_bytes_only",
				CutPoint:         "after-meta-sync",
				ExpectedOutcome:  "accepted:stable-root",
				NegativeControl:  false,
				Events: []string{
					"cut:before-index-data-sync:index",
					"cut:before-meta-write:meta",
					"cut:after-index-data-sync:index",
					"cut:after-meta-write:meta",
					"cut:after-meta-sync:meta",
				},
				Recovery: leanObservedRecovery{
					Rejected:              false,
					CommitSeq:             3,
					AppliedLSN:            0,
					SelectedSlot:          0,
					DurableRootCommitSeq:  3,
					DurableRootDurableSeq: 3,
					Slot0CommitSeq:        3,
					Slot1CommitSeq:        2,
				},
			},
			wantValid: false,
		},
		{
			name: "neg_early_meta_before_dep_sync",
			input: leanObservedEvidenceInput{
				CaseID:           "neg-early-meta-dep",
				Profile:          "command_wal_durable",
				WritebackVariant: "stable_bytes_only",
				CutPoint:         "after-meta-sync",
				ExpectedOutcome:  "accepted:stable-root",
				NegativeControl:  false,
				Events: []string{
					"cut:before-dependency-file-sync:value-log",
					"cut:before-meta-write:meta",
					"cut:after-dependency-file-sync:value-log",
					"cut:after-meta-write:meta",
					"cut:after-meta-sync:meta",
				},
				Recovery: leanObservedRecovery{
					Rejected:              false,
					CommitSeq:             4,
					AppliedLSN:            2,
					SelectedSlot:          1,
					DurableRootCommitSeq:  4,
					DurableRootDurableSeq: 4,
					Slot0CommitSeq:        3,
					Slot1CommitSeq:        4,
				},
			},
			wantValid: false,
		},
		{
			name: "neg_selected_older_valid_slot",
			input: leanObservedEvidenceInput{
				CaseID:           "neg-selected-older-slot",
				Profile:          "no_wal_fast",
				WritebackVariant: "all_dirty_bytes",
				CutPoint:         "after-meta-sync",
				ExpectedOutcome:  "accepted:new-root",
				NegativeControl:  false,
				Events: []string{
					"cut:before-index-data-sync:index",
					"cut:after-index-data-sync:index",
					"cut:before-meta-write:meta",
					"cut:after-meta-write:meta",
					"cut:after-meta-sync:meta",
				},
				Recovery: leanObservedRecovery{
					Rejected:              false,
					CommitSeq:             4,
					AppliedLSN:            0,
					SelectedSlot:          1, // older slot (slot1=4 < slot0=5)
					DurableRootCommitSeq:  4,
					DurableRootDurableSeq: 4,
					Slot0CommitSeq:        5,
					Slot1CommitSeq:        4,
				},
			},
			wantValid: false,
		},
	}
}

func TestPowerLossContinuousWitnessesMatchLeanCrashOracle(t *testing.T) {
	client := proofs.OpenOracle(t)
	root := repoRootFromTest(t)

	contractsPath := filepath.Join(root, "engine", "kv", "testdata", "power_loss_witness_contracts.json")
	contractsRaw, err := os.ReadFile(contractsPath)
	if err != nil {
		t.Fatalf("read witness contracts %q: %v", contractsPath, err)
	}
	var contracts witnessContractFile
	if err := json.Unmarshal(contractsRaw, &contracts); err != nil {
		t.Fatalf("decode witness contracts: %v", err)
	}
	if len(contracts.Cases) != 29 {
		t.Fatalf("expected 29 witness contract cases, got %d", len(contracts.Cases))
	}

	evidRoot := strings.TrimSpace(os.Getenv(envPowerLossEvidenceRoot))
	if evidRoot != "" {
		if client == nil {
			t.Fatalf("%s is set (%q) but Lean oracle binary is unavailable", envPowerLossEvidenceRoot, evidRoot)
		}
		verified := 0
		var sampleAccepted *leanObservedEvidenceInput
		for _, wc := range contracts.Cases {
			caseDir := filepath.Join(evidRoot, "evidence", wc.ID)
			opRaw, err := os.ReadFile(filepath.Join(caseDir, "operation_trace.json"))
			if err != nil {
				t.Fatalf("case %q: read operation_trace.json: %v", wc.ID, err)
			}
			var opTrace observedOperationTrace
			if err := json.Unmarshal(opRaw, &opTrace); err != nil {
				t.Fatalf("case %q: decode operation_trace.json: %v", wc.ID, err)
			}
			if opTrace.SchemaVersion != "treedb-power-loss-operation-trace/v2" {
				t.Fatalf("case %q: unexpected operation_trace schema %q", wc.ID, opTrace.SchemaVersion)
			}
			recRaw, err := os.ReadFile(filepath.Join(caseDir, "recovery_trace.json"))
			if err != nil {
				t.Fatalf("case %q: read recovery_trace.json: %v", wc.ID, err)
			}
			var recTrace observedRecoveryTrace
			if err := json.Unmarshal(recRaw, &recTrace); err != nil {
				t.Fatalf("case %q: decode recovery_trace.json: %v", wc.ID, err)
			}
			if recTrace.SchemaVersion != "treedb-power-loss-recovery-trace/v2" {
				t.Fatalf("case %q: unexpected recovery_trace schema %q", wc.ID, recTrace.SchemaVersion)
			}

			inp := buildObservedEvidenceInput(t, wc, opTrace, recTrace)
			raw, err := client.Call(crashProtocolDomain, "check_observed_evidence", inp)
			if err != nil {
				t.Fatalf("case %q: Lean check_observed_evidence RPC error: %v", wc.ID, err)
			}
			var res leanObservedEvidenceResult
			if err := json.Unmarshal(raw, &res); err != nil {
				t.Fatalf("case %q: decode Lean result: %v", wc.ID, err)
			}
			if !res.Valid {
				t.Fatalf("case %q failed Lean CrashProtocol verification: violation=%q detail=%q (normalized_wb=%q rounds=%d)",
					wc.ID, res.Violation, res.Detail, res.NormalizedWriteback, res.RoundsChecked)
			}
			verified++
			if sampleAccepted == nil && !recTrace.Rejected && !inp.NegativeControl && inp.Recovery.Slot0CommitSeq != 0 && inp.Recovery.Slot1CommitSeq != 0 {
				cp := inp
				sampleAccepted = &cp
			}
		}
		if verified != 29 {
			t.Fatalf("verified %d/29 continuous witnesses, want 29/29", verified)
		}
		t.Logf("verified %d/29 live continuous power-loss witnesses against Lean CrashProtocol oracle", verified)

		if sampleAccepted == nil {
			t.Fatal("failed to locate an accepted non-negative-control witness with two valid slots for mutation negative controls")
		}
		runObservedNegativeControls(t, client, *sampleAccepted)
		return
	}

	// Deterministic built-in representative trace fixtures when TREEDB_POWERLOSS_EVIDENCE_ROOT is unset
	// (never silently skipping!).
	if client == nil {
		// Zero-Lean fallback: validate witness contract variants/cuts locally and
		// verify committed evidence golden vectors in read-only mode.
		knownVariants := map[string]bool{
			string(VariantSyncedOnly): true, "stable_bytes_only": true,
			string(VariantTargetMetaOnly): true, "target_metadata_alone": true,
			string(VariantOneMissingDependency): true, "all_but_one_dependency": true,
			string(VariantDataWithoutNamespace): true, "data_without_required_name": true,
			string(VariantNamespaceWithoutData): true, "name_without_required_data": true,
			string(VariantFullWriteback): true, "all_dirty_bytes": true,
			string(VariantTornFormat): true, "bounded_format_tear": true,
			string(VariantOldPageReuse): true, "old_live_page_reuse": true,
		}
		for _, wc := range contracts.Cases {
			if !knownVariants[wc.WritebackVariant] {
				t.Fatalf("witness contract %q has unrecognized writeback_variant %q", wc.ID, wc.WritebackVariant)
			}
			if strings.TrimSpace(wc.CutPoint) == "" {
				t.Fatalf("witness contract %q has empty cut_point", wc.ID)
			}
		}
		vecs := proofs.LoadVectorFile(t, nil, crashProtocolDomain)
		if len(vecs) == 0 {
			t.Fatal("expected non-empty committed golden vectors for crash_protocol")
		}
		t.Log("Lean oracle binary absent and TREEDB_REQUIRE_LEAN_ORACLE unset; verified 29 witness contracts and committed golden vectors")
		return
	}

	for _, fix := range builtInWitnessFixtures() {
		t.Run(fix.name, func(t *testing.T) {
			raw, err := client.Call(crashProtocolDomain, "check_observed_evidence", fix.input)
			if err != nil {
				t.Fatalf("Lean check_observed_evidence RPC error: %v", err)
			}
			var res leanObservedEvidenceResult
			if err := json.Unmarshal(raw, &res); err != nil {
				t.Fatalf("decode Lean result: %v", err)
			}
			if res.Valid != fix.wantValid {
				t.Fatalf("fixture %q: Lean valid=%t want=%t (violation=%q detail=%q)",
					fix.name, res.Valid, fix.wantValid, res.Violation, res.Detail)
			}
		})
	}

	// Verify all 8 VariantFamily (kebab-case) and all 8 RunCase.WritebackVariant (snake-case)
	// normalize deterministically in Lean.
	variantPairs := [][2]string{
		{string(VariantSyncedOnly), "stable_bytes_only"},
		{string(VariantTargetMetaOnly), "target_metadata_alone"},
		{string(VariantOneMissingDependency), "all_but_one_dependency"},
		{string(VariantDataWithoutNamespace), "data_without_required_name"},
		{string(VariantNamespaceWithoutData), "name_without_required_data"},
		{string(VariantFullWriteback), "all_dirty_bytes"},
		{string(VariantTornFormat), "bounded_format_tear"},
		{string(VariantOldPageReuse), "old_live_page_reuse"},
	}
	base := builtInWitnessFixtures()[0].input
	for _, pair := range variantPairs {
		kebabIn := base
		kebabIn.WritebackVariant = pair[0]
		snakeIn := base
		snakeIn.WritebackVariant = pair[1]

		rawK, err := client.Call(crashProtocolDomain, "check_observed_evidence", kebabIn)
		if err != nil {
			t.Fatalf("kebab variant %q failed: %v", pair[0], err)
		}
		rawS, err := client.Call(crashProtocolDomain, "check_observed_evidence", snakeIn)
		if err != nil {
			t.Fatalf("snake variant %q failed: %v", pair[1], err)
		}
		var resK, resS leanObservedEvidenceResult
		if err := json.Unmarshal(rawK, &resK); err != nil {
			t.Fatalf("decode kebab result: %v", err)
		}
		if err := json.Unmarshal(rawS, &resS); err != nil {
			t.Fatalf("decode snake result: %v", err)
		}
		if resK.NormalizedWriteback != pair[0] || resS.NormalizedWriteback != pair[0] {
			t.Fatalf("variant normalization mismatch for (%q, %q): got (%q, %q), want %q",
				pair[0], pair[1], resK.NormalizedWriteback, resS.NormalizedWriteback, pair[0])
		}
	}

	runObservedNegativeControls(t, client, base)
}

func runObservedNegativeControls(t *testing.T, client *proofs.OracleClient, validSample leanObservedEvidenceInput) {
	t.Helper()

	// Negative control 1: mutate operation_trace.json so cut:before-meta-write: precedes cut:after-index-data-sync:
	t.Run("negative_control_early_meta_before_index_sync", func(t *testing.T) {
		mut := validSample
		mut.NegativeControl = false
		mut.Events = []string{
			"cut:before-index-data-sync:index",
			"cut:before-meta-write:meta",
			"cut:after-index-data-sync:index",
			"cut:after-meta-write:meta",
			"cut:after-meta-sync:meta",
		}
		raw, err := client.Call(crashProtocolDomain, "check_observed_evidence", mut)
		if err != nil {
			t.Fatalf("RPC error: %v", err)
		}
		var res leanObservedEvidenceResult
		if err := json.Unmarshal(raw, &res); err != nil {
			t.Fatalf("decode result: %v", err)
		}
		if res.Valid || res.FenceOrderOK {
			t.Fatalf("expected fail-closed rejection for early meta before index sync, got %+v", res)
		}
	})

	// Negative control 2: mutate operation_trace.json so cut:before-meta-write: precedes cut:after-dependency-file-sync:
	t.Run("negative_control_early_meta_before_dependency_sync", func(t *testing.T) {
		mut := validSample
		mut.NegativeControl = false
		mut.Events = []string{
			"cut:before-dependency-file-sync:value-log",
			"cut:before-meta-write:meta",
			"cut:after-dependency-file-sync:value-log",
			"cut:after-meta-write:meta",
			"cut:after-meta-sync:meta",
		}
		raw, err := client.Call(crashProtocolDomain, "check_observed_evidence", mut)
		if err != nil {
			t.Fatalf("RPC error: %v", err)
		}
		var res leanObservedEvidenceResult
		if err := json.Unmarshal(raw, &res); err != nil {
			t.Fatalf("decode result: %v", err)
		}
		if res.Valid || res.FenceOrderOK {
			t.Fatalf("expected fail-closed rejection for early meta before dependency sync, got %+v", res)
		}
	})

	// Negative control 3: mutate recovery_trace.json so selected_slot picks the older valid slot
	t.Run("negative_control_selected_older_valid_slot", func(t *testing.T) {
		mut := validSample
		if mut.Recovery.SelectedSlot == 0 {
			mut.Recovery.SelectedSlot = 1
			mut.Recovery.DurableRootCommitSeq = mut.Recovery.Slot1CommitSeq
		} else {
			mut.Recovery.SelectedSlot = 0
			mut.Recovery.DurableRootCommitSeq = mut.Recovery.Slot0CommitSeq
		}
		raw, err := client.Call(crashProtocolDomain, "check_observed_evidence", mut)
		if err != nil {
			t.Fatalf("RPC error: %v", err)
		}
		var res leanObservedEvidenceResult
		if err := json.Unmarshal(raw, &res); err != nil {
			t.Fatalf("decode result: %v", err)
		}
		if res.Valid || res.SelectedSlotOK {
			t.Fatalf("expected fail-closed rejection for older valid slot selection, got %+v", res)
		}
	})

	// Negative control 4: command WAL enabled with applied_lsn < durable_wal_lsn
	t.Run("negative_control_applied_lsn_behind_durable_wal", func(t *testing.T) {
		mut := validSample
		mut.Profile = "command_wal_durable"
		mut.Recovery.AppliedLSN = 2
		mut.Recovery.DurableWALLSN = 5
		raw, err := client.Call(crashProtocolDomain, "check_observed_evidence", mut)
		if err != nil {
			t.Fatalf("RPC error: %v", err)
		}
		var res leanObservedEvidenceResult
		if err := json.Unmarshal(raw, &res); err != nil {
			t.Fatalf("decode result: %v", err)
		}
		if res.Valid || res.SelectedSlotOK || res.Violation != "applied-lsn-behind-durable-wal" {
			t.Fatalf("expected fail-closed rejection for applied_lsn < durable_wal_lsn, got %+v", res)
		}
	})

	// Negative control 5: unexpected rejection on a negative_control witness expecting accepted outcome
	t.Run("negative_control_unexpected_rejection_on_accepted_expectation", func(t *testing.T) {
		mut := validSample
		mut.NegativeControl = true
		mut.ExpectedOutcome = "accepted:old-root"
		mut.Recovery = leanObservedRecovery{Rejected: true}
		raw, err := client.Call(crashProtocolDomain, "check_observed_evidence", mut)
		if err != nil {
			t.Fatalf("RPC error: %v", err)
		}
		var res leanObservedEvidenceResult
		if err := json.Unmarshal(raw, &res); err != nil {
			t.Fatalf("decode result: %v", err)
		}
		if res.Valid || res.Violation != "unexpected-rejection" {
			t.Fatalf("expected unexpected-rejection violation, got %+v", res)
		}
	})
}

// validateScenarioWithBug mirrors Scenario.Validate() using the package's real
// helper methods while injecting one targeted, realistic logic defect per bug
// mode so mutation controls exercise real validation divergence against Lean.
func validateScenarioWithBug(s Scenario, bug string) error {
	if !s.ReopenAttempted {
		return Violation{Invariant: InvariantPublicReopenMissing, Detail: "reopen missing"}
	}
	newest := s.newestRecoverable()
	if bug != "skip_incomplete_sealed_root" {
		for _, generation := range s.Generations {
			if generation.Recoverable && generation.Sequence <= s.LatestSealedSequence && !generationComplete(generation) {
				return Violation{Invariant: InvariantIncompleteRecoverableRoot, Detail: "incomplete root"}
			}
		}
	}
	if bug != "skip_durable_ack_check" {
		recovered := make(map[uint64]struct{}, len(s.RecoveredAcknowledgements))
		for _, sequence := range s.RecoveredAcknowledgements {
			recovered[sequence] = struct{}{}
		}
		for _, ack := range s.Acknowledged {
			_, recoveredByWAL := recovered[ack.Sequence]
			recoveredByRoot := newest != nil && ack.Sequence <= newest.AppliedLSN
			if ack.Durable && !recoveredByRoot && !recoveredByWAL {
				return Violation{Invariant: InvariantDurableAckLost, Detail: "durable ack lost"}
			}
		}
	}
	if err := s.validateSelectedState(); err != nil {
		return err
	}
	protected := make(map[uint64]uint64)
	if bug == "only_protect_selected_gen_pages" {
		// Realistic bug: protect only the selected generation's pages instead of
		// every recoverable generation (allowing reuse of the fallback slot's live pages).
		if sel := s.selectedGeneration(); sel != nil && sel.Recoverable {
			for _, page := range sel.LivePages {
				protected[page] = sel.Sequence
			}
		}
	} else {
		for _, generation := range s.Generations {
			if !generation.Recoverable {
				continue
			}
			for _, page := range generation.LivePages {
				protected[page] = generation.Sequence
			}
		}
	}
	for _, page := range s.ReusedPages {
		if _, ok := protected[page]; ok {
			return Violation{Invariant: InvariantRecoverablePageReused, Detail: "page reused"}
		}
	}
	if bug != "count_only_relaxed_acks" {
		if err := s.validateRelaxedSuffix(); err != nil {
			return err
		}
	} else if len(s.RecoveredAcknowledgements) > len(s.Acknowledged) {
		return Violation{Invariant: InvariantRelaxedNonSuffixLoss, Detail: "count exceeded"}
	}
	return nil
}

// TestLeanCrashOracleMutationControls proves that both the Go<->Lean Scenario.Validate
// differential harness and the Lean CrashProtocol oracle catch real implementation
// bugs, protocol fence/slot violations, and invalid JSON wire inputs.
func TestLeanCrashOracleMutationControls(t *testing.T) {
	client := proofs.OpenOracle(t)

	// Load committed golden vectors read-only so zero-Lean fallback compares mutants
	// against Lean-generated golden verdicts without rewriting vectors under
	// TREEDB_UPDATE_LEAN_VECTORS=1.
	goldenByName := make(map[string]leanScenarioResult)
	for _, v := range proofs.LoadVectorFile(t, client, crashProtocolDomain) {
		if v.Op != "eval_scenario" {
			continue
		}
		var res leanScenarioResult
		if err := json.Unmarshal(v.Expected, &res); err != nil {
			t.Fatalf("decode golden %q: %v", v.Name, err)
		}
		goldenByName[v.Name] = res
	}

	evalReference := func(t *testing.T, vecName string, s Scenario) leanScenarioResult {
		t.Helper()
		if client != nil {
			raw, err := client.Call(crashProtocolDomain, "eval_scenario", scenarioToLeanInput(s))
			if err != nil {
				t.Fatalf("Lean eval_scenario error: %v", err)
			}
			var res leanScenarioResult
			if err := json.Unmarshal(raw, &res); err != nil {
				t.Fatalf("decode Lean eval_scenario result: %v", err)
			}
			return res
		}
		res, ok := goldenByName[vecName]
		if !ok {
			t.Fatalf("missing committed golden vector %q for zero-Lean mutation control", vecName)
		}
		return res
	}

	scenarioByName := make(map[string]Scenario)
	for _, tc := range exhaustiveScenarioCases() {
		scenarioByName[tc.name] = tc.scenario
	}

	// Production Scenario.Validate() mutants: each mutant injects one realistic
	// validation defect (e.g., protecting only the selected slot's pages instead
	// of all recoverable generations) and must diverge from Lean/golden.
	mutants := []struct {
		name     string
		caseName string
		wantInv  string
		bugMode  string
	}{
		{
			name:     "skip_incomplete_sealed_root",
			caseName: "viol-incomplete-recoverable-root",
			wantInv:  InvariantIncompleteRecoverableRoot,
			bugMode:  "skip_incomplete_sealed_root",
		},
		{
			name:     "skip_durable_ack_check",
			caseName: "viol-durable-ack-lost",
			wantInv:  InvariantDurableAckLost,
			bugMode:  "skip_durable_ack_check",
		},
		{
			name:     "count_only_relaxed_acks",
			caseName: "viol-relaxed-non-suffix-loss",
			wantInv:  InvariantRelaxedNonSuffixLoss,
			bugMode:  "count_only_relaxed_acks",
		},
		{
			name:     "only_protect_selected_gen_pages",
			caseName: "viol-recoverable-page-reused",
			wantInv:  InvariantRecoverablePageReused,
			bugMode:  "only_protect_selected_gen_pages",
		},
	}

	for _, mc := range mutants {
		t.Run("scenario_mutant_"+mc.name, func(t *testing.T) {
			s, ok := scenarioByName[mc.caseName]
			if !ok {
				t.Fatalf("missing scenario fixture %q", mc.caseName)
			}
			ref := evalReference(t, "scenario_"+mc.caseName, s)
			realErr := s.Validate()
			realInv := goScenarioInvariant(realErr)
			if ref.Valid || ref.Invariant != mc.wantInv {
				t.Fatalf("reference did not reject %q with %q: got %+v", mc.caseName, mc.wantInv, ref)
			}
			if (realErr == nil) != ref.Valid || realInv != ref.Invariant {
				t.Fatalf("real Scenario.Validate() disagreed with reference: Go=(valid=%t inv=%q) Ref=%+v",
					realErr == nil, realInv, ref)
			}
			mutErr := validateScenarioWithBug(s, mc.bugMode)
			mutInv := goScenarioInvariant(mutErr)
			if (mutErr == nil) == ref.Valid && mutInv == ref.Invariant {
				t.Fatalf("mutation control %q was NOT caught (mutant matched reference %+v)", mc.name, ref)
			}
		})
	}

	if client == nil {
		return
	}

	// Observed-evidence negative controls against live Lean.
	runObservedNegativeControls(t, client, builtInWitnessFixtures()[0].input)

	// Strict JSON wire-bounds and type-validation negative controls against live Lean.
	malformedCases := []struct {
		name    string
		op      string
		rawJSON string
	}{
		{
			name:    "scenario_uint64_overflow",
			op:      "eval_scenario",
			rawJSON: `{"reopen_attempted":true,"latest_sealed_sequence":18446744073709551616}`,
		},
		{
			name:    "scenario_negative_uint64",
			op:      "eval_scenario",
			rawJSON: `{"reopen_attempted":true,"selected_sequence":-1}`,
		},
		{
			name:    "scenario_wrong_bool_type",
			op:      "eval_scenario",
			rawJSON: `{"reopen_attempted":"true"}`,
		},
		{
			name:    "scenario_live_pages_uint64_overflow",
			op:      "eval_scenario",
			rawJSON: `{"reopen_attempted":true,"generations":[{"sequence":1,"recoverable":true,"live_pages":[18446744073709551616]}]}`,
		},
		{
			name:    "scenario_non_object_payload",
			op:      "eval_scenario",
			rawJSON: `123`,
		},
		{
			name:    "evidence_recovery_uint64_overflow",
			op:      "check_observed_evidence",
			rawJSON: `{"profile":"no_wal_fast","writeback_variant":"stable_bytes_only","cut_point":"after-meta-sync","expected_outcome":"accepted:stable-root","events":[],"recovery":{"rejected":false,"commit_seq":18446744073709551616}}`,
		},
		{
			name:    "evidence_wrong_bool_type",
			op:      "check_observed_evidence",
			rawJSON: `{"profile":"no_wal_fast","writeback_variant":"stable_bytes_only","cut_point":"after-meta-sync","expected_outcome":"accepted:stable-root","negative_control":"yes","events":[],"recovery":{"rejected":false}}`,
		},
		{
			name:    "evidence_non_object_recovery",
			op:      "check_observed_evidence",
			rawJSON: `{"profile":"no_wal_fast","writeback_variant":"stable_bytes_only","cut_point":"after-meta-sync","expected_outcome":"accepted:stable-root","events":[],"recovery":123}`,
		},
	}
	for _, tc := range malformedCases {
		t.Run("wire_reject_"+tc.name, func(t *testing.T) {
			if _, err := client.CallRaw(crashProtocolDomain, tc.op, json.RawMessage(tc.rawJSON)); err == nil {
				t.Fatalf("expected Lean %s to reject malformed wire input %s, but call succeeded", tc.op, tc.rawJSON)
			}
		})
	}
}
