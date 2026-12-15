package powerlossoracle

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"reflect"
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
	Resources   []leanResource `json:"resources,omitempty"`
	AppliedLSN  uint64         `json:"applied_lsn,omitempty"`
	LivePages   []uint64       `json:"live_pages,omitempty"`
}

type leanAck struct {
	Sequence uint64 `json:"sequence"`
	Durable  bool   `json:"durable,omitempty"`
}

type leanCommandFrame struct {
	LSN           uint64         `json:"lsn"`
	ChecksumValid bool           `json:"checksum_valid,omitempty"`
	Dependencies  []leanResource `json:"dependencies,omitempty"`
	Applied       bool           `json:"applied,omitempty"`
}

type leanScenarioInput struct {
	Name                      string                       `json:"name"`
	Cut                       string                       `json:"cut"`
	Generations               []leanGeneration             `json:"generations,omitempty"`
	Acknowledged              []leanAck                    `json:"acknowledged,omitempty"`
	RecoveredAcknowledgements []uint64                     `json:"recovered_acknowledgements,omitempty"`
	LatestSealedSequence      uint64                       `json:"latest_sealed_sequence,omitempty"`
	SelectedSequence          uint64                       `json:"selected_sequence,omitempty"`
	OpenedSequence            uint64                       `json:"opened_sequence,omitempty"`
	OpenedAppliedLSN          uint64                       `json:"opened_applied_lsn,omitempty"`
	ExpectedKeyValuesByPrefix map[string]map[string]string `json:"expected_kv_by_prefix,omitempty"`
	ObservedKeyValuesByPrefix map[string]map[string]string `json:"observed_kv_by_prefix,omitempty"`
	CommandFrames             []leanCommandFrame           `json:"command_frames,omitempty"`
	ReusedPages               []uint64                     `json:"reused_pages,omitempty"`
	RemovedResources          []leanResource               `json:"removed_resources,omitempty"`
	ReopenAttempted           bool                         `json:"reopen_attempted,omitempty"`
	ReopenRejected            bool                         `json:"reopen_rejected,omitempty"`
}

type leanScenarioResult struct {
	Valid     *bool  `json:"valid"`
	Invariant string `json:"invariant"`
	Detail    string `json:"detail"`
}

func parseLeanScenarioResult(raw []byte) (leanScenarioResult, error) {
	var res leanScenarioResult
	if err := json.Unmarshal(raw, &res); err != nil {
		return leanScenarioResult{}, err
	}
	if res.Valid == nil {
		return leanScenarioResult{}, fmt.Errorf("missing required field 'valid' in eval_scenario result")
	}
	return res, nil
}

func decodeLeanScenarioResult(t *testing.T, label string, raw []byte) leanScenarioResult {
	t.Helper()
	res, err := parseLeanScenarioResult(raw)
	if err != nil {
		t.Fatalf("%s: decode eval_scenario result: %v", label, err)
	}
	return res
}

type leanProtocolCapsule struct {
	SlotID            uint64 `json:"slot_id"`
	Valid             bool   `json:"valid"`
	CommitSeq         uint64 `json:"commit_seq"`
	DurableSeq        uint64 `json:"durable_seq"`
	AppliedCommandLSN uint64 `json:"applied_command_lsn"`
}

type leanWALFrame struct {
	LSN         uint64 `json:"lsn"`
	Lane        uint64 `json:"lane"`
	Durable     bool   `json:"durable"`
	Incomplete  bool   `json:"incomplete"`
	MissingDeps bool   `json:"missing_deps"`
	PayloadHash uint64 `json:"payload_hash"`
}

type leanLivePagesByGen struct {
	Gen   uint64   `json:"gen"`
	Pages []uint64 `json:"pages,omitempty"`
}

type leanCrashCutInput struct {
	WritebackVariant  string               `json:"writeback_variant"`
	StableResources   []uint64             `json:"stable_resources,omitempty"`
	VolatileResources []uint64             `json:"volatile_resources,omitempty"`
	StableSlotA       leanProtocolCapsule  `json:"stable_slot_a"`
	StableSlotB       leanProtocolCapsule  `json:"stable_slot_b"`
	DirtySlotA        leanProtocolCapsule  `json:"dirty_slot_a"`
	DirtySlotB        leanProtocolCapsule  `json:"dirty_slot_b"`
	TargetSlot        *uint64              `json:"target_slot,omitempty"`
	TornResource      *uint64              `json:"torn_resource,omitempty"`
	DurableAcks       []uint64             `json:"durable_acks,omitempty"`
	RelaxedAcks       []uint64             `json:"relaxed_acks,omitempty"`
	LivePagesByGen    []leanLivePagesByGen `json:"live_pages_by_gen,omitempty"`
	ReusedPages       []uint64             `json:"reused_pages,omitempty"`
	WALFrames         []leanWALFrame       `json:"wal_frames,omitempty"`
}

type leanCrashOutcome struct {
	Kind                 string   `json:"kind"`
	Reason               string   `json:"reason,omitempty"`
	SlotID               *uint64  `json:"slot_id,omitempty"`
	CommitSeq            uint64   `json:"commit_seq,omitempty"`
	DurableSeq           uint64   `json:"durable_seq,omitempty"`
	AppliedCommandLSN    uint64   `json:"applied_command_lsn,omitempty"`
	ReplayedLSNs         []uint64 `json:"replayed_lsns"`
	DurableAcksPreserved *bool    `json:"durable_acks_preserved,omitempty"`
	LostDurableAcks      []uint64 `json:"lost_durable_acks"`
}

type leanCrashCutResult struct {
	NormalizedWriteback string             `json:"normalized_writeback"`
	Outcomes            []leanCrashOutcome `json:"outcomes"`
}

type leanExpectedRecovery struct {
	Rejected   bool   `json:"rejected"`
	ErrorType  string `json:"error_type"`
	CommitSeq  uint64 `json:"commit_seq"`
	AppliedLSN uint64 `json:"applied_lsn"`
}

type leanObservedRecovery struct {
	Rejected              bool   `json:"rejected"`
	ErrorType             string `json:"error_type"`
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
	CaseID               string               `json:"case_id"`
	Profile              string               `json:"profile"`
	WritebackVariant     string               `json:"writeback_variant"`
	CutPoint             string               `json:"cut_point"`
	ExpectedOutcome      string               `json:"expected_outcome"`
	ExpectedTypedError   string               `json:"expected_typed_error"`
	ExpectedCutID        string               `json:"expected_cut_id"`
	ExpectedVariantID    string               `json:"expected_variant_id"`
	ExpectedReplayWindow string               `json:"expected_replay_window"`
	ObservedCutID        string               `json:"observed_cut_id"`
	ObservedVariantID    string               `json:"observed_variant_id"`
	DeclaredCutPoint     string               `json:"declared_cut_point"`
	ObservedReplayWindow string               `json:"observed_replay_window"`
	ObservedEventCount   uint64               `json:"observed_event_count"`
	NegativeControl      bool                 `json:"negative_control"`
	Events               []string             `json:"events"`
	ExpectedRecovery     leanExpectedRecovery `json:"expected_recovery"`
	Recovery             leanObservedRecovery `json:"recovery"`
}

type leanObservedEvidenceResult struct {
	Valid               *bool  `json:"valid"`
	NormalizedWriteback string `json:"normalized_writeback"`
	SelectedSlotOK      *bool  `json:"selected_slot_ok"`
	FenceOrderOK        *bool  `json:"fence_order_ok"`
	RoundsChecked       *int   `json:"rounds_checked"`
	Violation           string `json:"violation"`
	Detail              string `json:"detail"`
}

func parseLeanObservedEvidenceResult(raw []byte) (leanObservedEvidenceResult, error) {
	var res leanObservedEvidenceResult
	if err := json.Unmarshal(raw, &res); err != nil {
		return leanObservedEvidenceResult{}, err
	}
	if res.Valid == nil {
		return leanObservedEvidenceResult{}, fmt.Errorf("missing required field 'valid' in check_observed_evidence result")
	}
	if res.SelectedSlotOK == nil {
		return leanObservedEvidenceResult{}, fmt.Errorf("missing required field 'selected_slot_ok' in check_observed_evidence result")
	}
	if res.FenceOrderOK == nil {
		return leanObservedEvidenceResult{}, fmt.Errorf("missing required field 'fence_order_ok' in check_observed_evidence result")
	}
	if res.RoundsChecked == nil {
		return leanObservedEvidenceResult{}, fmt.Errorf("missing required field 'rounds_checked' in check_observed_evidence result")
	}
	return res, nil
}

func decodeLeanObservedEvidenceResult(t *testing.T, label string, raw []byte) leanObservedEvidenceResult {
	t.Helper()
	res, err := parseLeanObservedEvidenceResult(raw)
	if err != nil {
		t.Fatalf("%s: decode check_observed_evidence result: %v", label, err)
	}
	return res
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

func normalizeKVPrefixMap(in map[string]map[string]string) map[string]map[string]string {
	out := make(map[string]map[string]string, len(in))
	for pfx, inner := range in {
		if inner == nil {
			out[pfx] = map[string]string{}
			continue
		}
		cp := make(map[string]string, len(inner))
		for k, v := range inner {
			cp[k] = v
		}
		out[pfx] = cp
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
		ExpectedKeyValuesByPrefix: normalizeKVPrefixMap(s.ExpectedKeyValuesByPrefix),
		ObservedKeyValuesByPrefix: normalizeKVPrefixMap(s.ObservedKeyValuesByPrefix),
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

	// 4. Valid present-but-empty/nil inner KV prefix map parity
	validEmptyPrefix := Scenario{
		Name:                      "valid-empty-kv-prefix",
		Cut:                       durabilitycut.AfterMetaSync,
		Generations:               []Generation{makeCompleteGen(1, 2, 10)},
		LatestSealedSequence:      1,
		SelectedSequence:          1,
		OpenedSequence:            1,
		OpenedAppliedLSN:          2,
		ReopenAttempted:           true,
		ExpectedKeyValuesByPrefix: map[string]map[string]string{"empty/": nil},
		ObservedKeyValuesByPrefix: map[string]map[string]string{"empty/": {}},
	}

	// 5. Missing observed prefix when expected prefix has nil/empty inner map
	missingEmptyPrefix := validEmptyPrefix
	missingEmptyPrefix.Name = "viol-missing-empty-kv-prefix"
	missingEmptyPrefix.ObservedKeyValuesByPrefix = map[string]map[string]string{}

	// 6. InvariantPublicReopenMissing
	missingReopen := validEmptyPrefix
	missingReopen.Name = "viol-public-reopen-missing"
	missingReopen.ExpectedKeyValuesByPrefix = nil
	missingReopen.ObservedKeyValuesByPrefix = nil
	missingReopen.ReopenAttempted = false

	// 7. InvariantIncompleteRecoverableRoot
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

	// 8. InvariantDurableAckLost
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

	// 9. InvariantSelectedRootInvalid (older root selected when newer sealed complete exists)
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

	// 10. InvariantKeyStateMismatch
	kvMismatch := Scenario{
		Name:                      "viol-key-state-mismatch",
		Cut:                       durabilitycut.AfterMetaSync,
		Generations:               []Generation{makeCompleteGen(1, 2)},
		LatestSealedSequence:      1,
		SelectedSequence:          1,
		OpenedSequence:            1,
		OpenedAppliedLSN:          2,
		ReopenAttempted:           true,
		ExpectedKeyValuesByPrefix: map[string]map[string]string{"k/": {"a": "1", "b": "2"}},
		ObservedKeyValuesByPrefix: map[string]map[string]string{"k/": {"a": "1", "b": "WRONG"}},
	}

	// 11. InvariantRecoverablePageReused
	pageReused := validBase
	pageReused.Name = "viol-recoverable-page-reused"
	pageReused.ReusedPages = []uint64{10}

	// 12. InvariantCommandReplayHole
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

	// 13. InvariantRelaxedNonSuffixLoss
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

	// 14. InvariantEarlySourceDeletion
	earlyDel := Scenario{
		Name:                 "viol-early-source-deletion",
		Cut:                  durabilitycut.AfterMetaSync,
		Generations:          []Generation{makeCompleteGen(1, 2)},
		LatestSealedSequence: 1,
		SelectedSequence:     1,
		OpenedSequence:       1,
		OpenedAppliedLSN:     2,
		ReopenAttempted:      true,
		RemovedResources:     []Resource{{Kind: ResourceValueLog, ID: "value-log-1"}},
	}

	// 15. Valid MaxUint64 boundary (no uint64 overflow/wraparound drift between Go and Lean)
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
		{name: validEmptyPrefix.Name, scenario: validEmptyPrefix, wantInvariant: ""},
		{name: validMaxUint64.Name, scenario: validMaxUint64, wantInvariant: ""},
		{name: missingEmptyPrefix.Name, scenario: missingEmptyPrefix, wantInvariant: InvariantKeyStateMismatch},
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

type crashCutModelCase struct {
	name                     string
	input                    leanCrashCutInput
	wantNormWB               string
	wantOutcomes             int
	wantFirstKind            string
	wantRejectReason         string
	wantSlotID               uint64
	wantCommitSeq            uint64
	wantDurableSeq           uint64
	wantAppliedLSN           uint64
	wantReplayedLSNs         []uint64
	wantDurableAcksPreserved bool
	wantLostDurableAcks      []uint64
}

func assertCrashCutResult(t *testing.T, label string, got leanCrashCutResult, want crashCutModelCase) {
	t.Helper()
	if got.NormalizedWriteback != want.wantNormWB {
		t.Fatalf("%s: normalized_writeback=%q, want %q", label, got.NormalizedWriteback, want.wantNormWB)
	}
	if len(got.Outcomes) != want.wantOutcomes {
		t.Fatalf("%s: got %d outcomes (%+v), want %d", label, len(got.Outcomes), got.Outcomes, want.wantOutcomes)
	}
	if got.Outcomes[0].Kind != want.wantFirstKind {
		t.Fatalf("%s: first outcome kind=%q, want %q (all=%+v)", label, got.Outcomes[0].Kind, want.wantFirstKind, got.Outcomes)
	}
	if want.wantRejectReason != "" {
		foundReject := false
		for _, o := range got.Outcomes {
			if o.Kind == "rejected" && o.Reason == want.wantRejectReason {
				foundReject = true
				break
			}
		}
		if !foundReject {
			t.Fatalf("%s: expected rejected outcome with reason %q, got %+v", label, want.wantRejectReason, got.Outcomes)
		}
	}
	var accepted *leanCrashOutcome
	for i := range got.Outcomes {
		if got.Outcomes[i].Kind == "accepted" {
			accepted = &got.Outcomes[i]
			break
		}
	}
	if accepted == nil {
		t.Fatalf("%s: expected an accepted outcome in %+v", label, got.Outcomes)
	}
	if accepted.SlotID == nil {
		t.Fatalf("%s: accepted outcome missing required field slot_id (%+v)", label, *accepted)
	}
	if accepted.ReplayedLSNs == nil {
		t.Fatalf("%s: accepted outcome missing required field replayed_lsns (%+v)", label, *accepted)
	}
	if accepted.DurableAcksPreserved == nil {
		t.Fatalf("%s: accepted outcome missing required field durable_acks_preserved (%+v)", label, *accepted)
	}
	if accepted.LostDurableAcks == nil {
		t.Fatalf("%s: accepted outcome missing required field lost_durable_acks (%+v)", label, *accepted)
	}
	wantLost := want.wantLostDurableAcks
	if wantLost == nil {
		wantLost = []uint64{}
	}
	if *accepted.SlotID != want.wantSlotID ||
		accepted.CommitSeq != want.wantCommitSeq ||
		accepted.DurableSeq != want.wantDurableSeq ||
		accepted.AppliedCommandLSN != want.wantAppliedLSN ||
		!reflect.DeepEqual(accepted.ReplayedLSNs, want.wantReplayedLSNs) ||
		*accepted.DurableAcksPreserved != want.wantDurableAcksPreserved ||
		!reflect.DeepEqual(accepted.LostDurableAcks, wantLost) {
		t.Fatalf("%s mismatch: got=(slot=%d commit=%d durable=%d applied=%d replayed=%v durableAcksOK=%t lost=%v) want=(slot=%d commit=%d durable=%d applied=%d replayed=%v durableAcksOK=%t lost=%v)",
			label, *accepted.SlotID, accepted.CommitSeq, accepted.DurableSeq, accepted.AppliedCommandLSN, accepted.ReplayedLSNs, *accepted.DurableAcksPreserved, accepted.LostDurableAcks,
			want.wantSlotID, want.wantCommitSeq, want.wantDurableSeq, want.wantAppliedLSN, want.wantReplayedLSNs, want.wantDurableAcksPreserved, wantLost)
	}
}

func crashCutModelCases() []crashCutModelCase {
	// Cut after alternate meta write (slot B written dirty with commit 2) and before meta sync.
	// Stable image only has commit 1 on slot A; dirty image promotes slot B to commit 2.
	stableDirtyMetaSplitBase := leanCrashCutInput{
		StableResources:   []uint64{1},
		VolatileResources: []uint64{2},
		StableSlotA:       leanProtocolCapsule{SlotID: 0, Valid: true, CommitSeq: 1, DurableSeq: 1, AppliedCommandLSN: 1},
		StableSlotB:       leanProtocolCapsule{SlotID: 1, Valid: false},
		DirtySlotA:        leanProtocolCapsule{SlotID: 0, Valid: true, CommitSeq: 1, DurableSeq: 1, AppliedCommandLSN: 1},
		DirtySlotB:        leanProtocolCapsule{SlotID: 1, Valid: true, CommitSeq: 2, DurableSeq: 2, AppliedCommandLSN: 2},
		DurableAcks:       []uint64{1},
	}
	syncedOnlySplit := stableDirtyMetaSplitBase
	syncedOnlySplit.WritebackVariant = "synced-only"
	fullWritebackSplit := stableDirtyMetaSplitBase
	fullWritebackSplit.WritebackVariant = "full-writeback"

	// Regression (Fix 1): data-without-namespace and namespace-without-data never promote
	// TargetMeta, so even when dirtySlotB's generation is in stableResources, they MUST
	// evaluate the stable slot pair and recover commit 1 (not dirty commit 2).
	stableMetaOnlyBase := stableDirtyMetaSplitBase
	stableMetaOnlyBase.StableResources = []uint64{1, 2}
	dataWithoutNSSplit := stableMetaOnlyBase
	dataWithoutNSSplit.WritebackVariant = "data-without-namespace"
	nsWithoutDataSplit := stableMetaOnlyBase
	nsWithoutDataSplit.WritebackVariant = "namespace-without-data"

	// Regression (Fix 2): same reused page (9) under old-page-reuse:
	//   - when live_pages_by_gen marks page 9 live in valid stable generation 1 -> recoverable-page-reused
	//   - when live_pages_by_gen only protects page 10 -> accepted cleanly
	reuseProtected := leanCrashCutInput{
		WritebackVariant: "old-page-reuse",
		StableResources:  []uint64{1},
		StableSlotA:      leanProtocolCapsule{SlotID: 0, Valid: true, CommitSeq: 1, DurableSeq: 1, AppliedCommandLSN: 1},
		StableSlotB:      leanProtocolCapsule{SlotID: 1, Valid: false},
		DirtySlotA:       leanProtocolCapsule{SlotID: 0, Valid: true, CommitSeq: 1, DurableSeq: 1, AppliedCommandLSN: 1},
		DirtySlotB:       leanProtocolCapsule{SlotID: 1, Valid: false},
		LivePagesByGen:   []leanLivePagesByGen{{Gen: 1, Pages: []uint64{9}}},
		ReusedPages:      []uint64{9},
	}
	reuseUnprotected := reuseProtected
	reuseUnprotected.LivePagesByGen = []leanLivePagesByGen{{Gen: 1, Pages: []uint64{10}}}

	// Regression: durableSeq (5) > appliedCommandLSN (3) with a durable WAL frame at LSN 4.
	// Replay MUST start from appliedCommandLSN (3) and replay LSN 4 (not skip it via durableSeq=5).
	durableSeqAboveApplied := leanCrashCutInput{
		WritebackVariant: "synced-only",
		StableResources:  []uint64{5},
		StableSlotA:      leanProtocolCapsule{SlotID: 0, Valid: true, CommitSeq: 5, DurableSeq: 5, AppliedCommandLSN: 3},
		StableSlotB:      leanProtocolCapsule{SlotID: 1, Valid: true, CommitSeq: 4, DurableSeq: 4, AppliedCommandLSN: 3},
		DirtySlotA:       leanProtocolCapsule{SlotID: 0, Valid: true, CommitSeq: 5, DurableSeq: 5, AppliedCommandLSN: 3},
		DirtySlotB:       leanProtocolCapsule{SlotID: 1, Valid: true, CommitSeq: 4, DurableSeq: 4, AppliedCommandLSN: 3},
		DurableAcks:      []uint64{3, 4},
		WALFrames: []leanWALFrame{
			{LSN: 4, Lane: 0, Durable: true, Incomplete: false, MissingDeps: false, PayloadHash: 404},
		},
	}

	return []crashCutModelCase{
		{
			name:                     "durable_seq_above_applied_lsn_replays_lsn4",
			input:                    durableSeqAboveApplied,
			wantNormWB:               "synced-only",
			wantOutcomes:             1,
			wantFirstKind:            "accepted",
			wantSlotID:               0,
			wantCommitSeq:            5,
			wantDurableSeq:           5,
			wantAppliedLSN:           3,
			wantReplayedLSNs:         []uint64{4},
			wantDurableAcksPreserved: true,
			wantLostDurableAcks:      []uint64{},
		},
		{
			name:                     "meta_split_synced_only_recovers_stable_commit1",
			input:                    syncedOnlySplit,
			wantNormWB:               "synced-only",
			wantOutcomes:             1,
			wantFirstKind:            "accepted",
			wantSlotID:               0,
			wantCommitSeq:            1,
			wantDurableSeq:           1,
			wantAppliedLSN:           1,
			wantReplayedLSNs:         []uint64{},
			wantDurableAcksPreserved: true,
			wantLostDurableAcks:      []uint64{},
		},
		{
			name:                     "meta_split_full_writeback_recovers_dirty_commit2",
			input:                    fullWritebackSplit,
			wantNormWB:               "full-writeback",
			wantOutcomes:             1,
			wantFirstKind:            "accepted",
			wantSlotID:               1,
			wantCommitSeq:            2,
			wantDurableSeq:           2,
			wantAppliedLSN:           2,
			wantReplayedLSNs:         []uint64{},
			wantDurableAcksPreserved: true,
			wantLostDurableAcks:      []uint64{},
		},
		{
			name:                     "data_without_namespace_keeps_stable_commit1",
			input:                    dataWithoutNSSplit,
			wantNormWB:               "data-without-namespace",
			wantOutcomes:             2,
			wantFirstKind:            "accepted",
			wantRejectReason:         "incomplete-dependency-closure",
			wantSlotID:               0,
			wantCommitSeq:            1,
			wantDurableSeq:           1,
			wantAppliedLSN:           1,
			wantReplayedLSNs:         []uint64{},
			wantDurableAcksPreserved: true,
			wantLostDurableAcks:      []uint64{},
		},
		{
			name:                     "namespace_without_data_keeps_stable_commit1",
			input:                    nsWithoutDataSplit,
			wantNormWB:               "namespace-without-data",
			wantOutcomes:             2,
			wantFirstKind:            "accepted",
			wantRejectReason:         "incomplete-dependency-closure",
			wantSlotID:               0,
			wantCommitSeq:            1,
			wantDurableSeq:           1,
			wantAppliedLSN:           1,
			wantReplayedLSNs:         []uint64{},
			wantDurableAcksPreserved: true,
			wantLostDurableAcks:      []uint64{},
		},
		{
			name:                     "old_page_reuse_protected_gen1_page9_rejected",
			input:                    reuseProtected,
			wantNormWB:               "old-page-reuse",
			wantOutcomes:             2,
			wantFirstKind:            "rejected",
			wantRejectReason:         "recoverable-page-reused",
			wantSlotID:               0,
			wantCommitSeq:            1,
			wantDurableSeq:           1,
			wantAppliedLSN:           1,
			wantReplayedLSNs:         []uint64{},
			wantDurableAcksPreserved: true,
			wantLostDurableAcks:      []uint64{},
		},
		{
			name:                     "old_page_reuse_unprotected_page9_accepted",
			input:                    reuseUnprotected,
			wantNormWB:               "old-page-reuse",
			wantOutcomes:             1,
			wantFirstKind:            "accepted",
			wantSlotID:               0,
			wantCommitSeq:            1,
			wantDurableSeq:           1,
			wantAppliedLSN:           1,
			wantReplayedLSNs:         []uint64{},
			wantDurableAcksPreserved: true,
			wantLostDurableAcks:      []uint64{},
		},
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
	for _, cc := range crashCutModelCases() {
		raw, err := json.Marshal(cc.input)
		if err != nil {
			t.Fatalf("marshal crash cut case %q: %v", cc.name, err)
		}
		vecs = append(vecs, proofs.GoldenVector{
			Name:  "crashcut_" + cc.name,
			Op:    "eval_crash_cut",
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

func canonicalJSONBytes(t *testing.T, raw []byte) []byte {
	t.Helper()
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		t.Fatalf("canonicalize json: decode: %v", err)
	}
	out, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("canonicalize json: marshal: %v", err)
	}
	return out
}

func assertObservedFixtureResult(t *testing.T, label string, got leanObservedEvidenceResult, want builtInWitnessFixture) {
	t.Helper()
	if got.Valid == nil || got.FenceOrderOK == nil || got.SelectedSlotOK == nil || got.RoundsChecked == nil {
		t.Fatalf("%s: missing required verdict fields in %+v", label, got)
	}
	if *got.Valid != want.wantValid ||
		*got.FenceOrderOK != want.wantFenceOK ||
		*got.SelectedSlotOK != want.wantSlotOK ||
		*got.RoundsChecked != want.wantRounds ||
		got.Violation != want.wantViolation {
		t.Fatalf("%s mismatch: got=(valid=%t fence=%t slot=%t rounds=%d violation=%q detail=%q) want=(valid=%t fence=%t slot=%t rounds=%d violation=%q)",
			label, *got.Valid, *got.FenceOrderOK, *got.SelectedSlotOK, *got.RoundsChecked, got.Violation, got.Detail,
			want.wantValid, want.wantFenceOK, want.wantSlotOK, want.wantRounds, want.wantViolation)
	}
}

func publishFileAtomic(targetPath string, data []byte) error {
	dir := filepath.Dir(targetPath)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".crash-protocol-vectors-*.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if err := tmp.Chmod(0o644); err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, targetPath); err != nil {
		return err
	}
	cleanup = false
	return nil
}

func verifyCrashProtocolGoldenVectors(t *testing.T, golden []proofs.GoldenVector) {
	t.Helper()
	if len(golden) == 0 {
		t.Fatal("expected non-empty golden vectors for crash_protocol")
	}

	fixtureWant := make(map[string]builtInWitnessFixture)
	for _, fix := range builtInWitnessFixtures() {
		fixtureWant["evidence_"+fix.name] = fix
	}
	crashCutWant := make(map[string]crashCutModelCase)
	for _, cc := range crashCutModelCases() {
		crashCutWant["crashcut_"+cc.name] = cc
	}

	checkedScenario := 0
	checkedCrashCut := 0
	checkedEvidence := 0
	for _, v := range golden {
		switch v.Op {
		case "eval_scenario":
			var in leanScenarioInput
			if err := json.Unmarshal(v.Input, &in); err != nil {
				t.Fatalf("golden vector %q: decode input: %v", v.Name, err)
			}
			want := decodeLeanScenarioResult(t, "golden vector "+v.Name, v.Expected)
			goErr := leanInputToScenario(in).Validate()
			goInv := goScenarioInvariant(goErr)
			if *want.Valid != (goErr == nil) || want.Invariant != goInv {
				t.Fatalf("golden vector %q parity mismatch: Go=(valid=%t inv=%q err=%v) Golden=(valid=%t inv=%q detail=%q)",
					v.Name, goErr == nil, goInv, goErr, *want.Valid, want.Invariant, want.Detail)
			}
			checkedScenario++
		case "eval_crash_cut":
			var got leanCrashCutResult
			if err := json.Unmarshal(v.Expected, &got); err != nil {
				t.Fatalf("golden vector %q: decode expected: %v", v.Name, err)
			}
			if want, ok := crashCutWant[v.Name]; ok {
				assertCrashCutResult(t, "golden vector "+v.Name, got, want)
			}
			checkedCrashCut++
		case "check_observed_evidence":
			got := decodeLeanObservedEvidenceResult(t, "golden vector "+v.Name, v.Expected)
			if want, ok := fixtureWant[v.Name]; ok {
				assertObservedFixtureResult(t, "golden vector "+v.Name, got, want)
			}
			checkedEvidence++
		default:
			t.Fatalf("unexpected golden vector op %q in %q", v.Op, v.Name)
		}
	}
	if checkedScenario == 0 || checkedCrashCut == 0 || checkedEvidence == 0 {
		t.Fatalf("expected eval_scenario (%d), eval_crash_cut (%d), and check_observed_evidence (%d) golden vectors",
			checkedScenario, checkedCrashCut, checkedEvidence)
	}
}

func TestLeanCrashOracleScenarioParity(t *testing.T) {
	client := proofs.OpenOracle(t)

	// When TREEDB_UPDATE_LEAN_VECTORS=1, stage regenerated vectors into a temp file,
	// verify Go<->Lean parity and the 64 KiB cap FIRST, and only then atomically
	// publish to internal/proofs/testdata/crash_protocol_vectors.json.
	seedVecs := buildSeedVectors(t)
	if proofs.ShouldUpdateVectors() {
		stagedPath := filepath.Join(t.TempDir(), crashProtocolDomain+"_vectors.json")
		golden := proofs.CheckOrUpdateVectorsAt(t, client, stagedPath, crashProtocolDomain, seedVecs)
		stagedRaw, err := os.ReadFile(stagedPath)
		if err != nil {
			t.Fatalf("read staged golden vectors: %v", err)
		}
		if len(stagedRaw) > proofs.MaxGoldenVectorFileSize {
			t.Fatalf("staged golden vector file size %d exceeds %d byte cap", len(stagedRaw), proofs.MaxGoldenVectorFileSize)
		}
		verifyCrashProtocolGoldenVectors(t, golden)
		targetPath, err := proofs.DefaultVectorsPath(crashProtocolDomain)
		if err != nil {
			t.Fatalf("resolve target golden vector path: %v", err)
		}
		if err := publishFileAtomic(targetPath, stagedRaw); err != nil {
			t.Fatalf("publish verified golden vectors to %q: %v", targetPath, err)
		}
	} else {
		// Non-update read-only verification retains seedVecs count/name/op/input checks
		// even in zero-Lean mode (CheckOrUpdateVectors never writes when update env is unset).
		golden := proofs.CheckOrUpdateVectors(t, client, crashProtocolDomain, seedVecs)
		verifyCrashProtocolGoldenVectors(t, golden)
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
			res := decodeLeanScenarioResult(t, tc.name, raw)
			if *res.Valid != (goErr == nil) || res.Invariant != goInv {
				t.Fatalf("parity mismatch for %s: Go=(valid=%t inv=%q) Lean=(valid=%t inv=%q detail=%q)",
					tc.name, goErr == nil, goInv, *res.Valid, res.Invariant, res.Detail)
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

	if client != nil {
		// Verify Lean accepts raw JSON `null` for a present empty KV prefix map while
		// still rejecting absent observed prefixes.
		t.Run("raw_null_inner_kv_prefix_map", func(t *testing.T) {
			base := scenarioToLeanInput(exhaustiveScenarioCases()[0].scenario)
			base.ExpectedKeyValuesByPrefix = map[string]map[string]string{"empty/": {}}
			base.ObservedKeyValuesByPrefix = map[string]map[string]string{"empty/": {}}
			rawBytes, err := json.Marshal(base)
			if err != nil {
				t.Fatalf("marshal base: %v", err)
			}
			withNull := strings.Replace(string(rawBytes), `"observed_kv_by_prefix":{"empty/":{}}`, `"observed_kv_by_prefix":{"empty/":null}`, 1)
			resp, err := client.CallRaw(crashProtocolDomain, "eval_scenario", json.RawMessage(withNull))
			if err != nil {
				t.Fatalf("Lean eval_scenario with null inner KV map failed: %v", err)
			}
			res := decodeLeanScenarioResult(t, "raw_null_inner_kv_prefix_map", resp)
			if !*res.Valid {
				t.Fatalf("expected present null inner KV prefix map to validate cleanly, got %+v", res)
			}
		})

		// Regression (sort.SliceStable parity): equal-LSN duplicate command frames must
		// preserve input order in Go matching Lean's stable insertion sort.
		t.Run("equal_lsn_duplicate_command_frames_stable_sort_parity", func(t *testing.T) {
			lsns := []uint64{1, 0, 11, 0, 0, 7, 5, 0, 0, 9, 0, 1, 3}
			frames := make([]CommandFrame, len(lsns))
			for i, lsn := range lsns {
				frames[i] = CommandFrame{
					LSN:           lsn,
					ChecksumValid: i == 0,
					Applied:       i == 0,
				}
			}
			s := Scenario{
				Name:                 "equal-lsn-duplicate-stable-sort",
				Cut:                  durabilitycut.AfterMetaSync,
				Generations:          []Generation{makeCompleteGen(1, 0, 10)},
				LatestSealedSequence: 1,
				SelectedSequence:     1,
				OpenedSequence:       1,
				OpenedAppliedLSN:     1,
				CommandFrames:        frames,
				ReopenAttempted:      true,
			}
			goErr := s.Validate()
			goInv := goScenarioInvariant(goErr)
			if goErr != nil {
				t.Fatalf("expected equal-LSN stable-sort scenario to validate cleanly in Go, got err=%v", goErr)
			}
			raw, err := client.Call(crashProtocolDomain, "eval_scenario", scenarioToLeanInput(s))
			if err != nil {
				t.Fatalf("Lean eval_scenario equal-LSN stable sort failed: %v", err)
			}
			res := decodeLeanScenarioResult(t, "equal_lsn_duplicate_command_frames_stable_sort_parity", raw)
			if *res.Valid != (goErr == nil) || res.Invariant != goInv {
				t.Fatalf("equal-LSN stable-sort parity mismatch: Go=(valid=%t inv=%q) Lean=(valid=%t inv=%q detail=%q)",
					goErr == nil, goInv, *res.Valid, res.Invariant, res.Detail)
			}
		})

		// Verify formal crash-cut model regressions:
		//  - durableSeq > appliedCommandLSN replays LSN 4
		//  - stable vs dirty slot split (synced-only/data-without-ns/ns-without-data -> commit 1 vs full-writeback -> commit 2)
		//  - live_pages_by_gen page-reuse protection (protected gen1 page 9 rejected vs unprotected page 9 accepted)
		for _, cc := range crashCutModelCases() {
			t.Run("crashcut_"+cc.name, func(t *testing.T) {
				raw, err := client.Call(crashProtocolDomain, "eval_crash_cut", cc.input)
				if err != nil {
					t.Fatalf("Lean eval_crash_cut failed: %v", err)
				}
				var got leanCrashCutResult
				if err := json.Unmarshal(raw, &got); err != nil {
					t.Fatalf("decode eval_crash_cut result: %v", err)
				}
				assertCrashCutResult(t, "eval_crash_cut "+cc.name, got, cc)
			})
		}

		// Non-target dirty slot isolation: target_slot=1 promotes ONLY dirty slot B
		// (commit 2), keeping slot A at its stable commit 1 (NOT unpromoted dirty A commit 3).
		t.Run("crashcut_target_slot_1_isolates_dirty_slot_a", func(t *testing.T) {
			target1 := uint64(1)
			tc := crashCutModelCase{
				name: "target_slot_1_isolates_dirty_slot_a",
				input: leanCrashCutInput{
					WritebackVariant: "target-meta-only",
					StableResources:  []uint64{1, 2, 3},
					StableSlotA:      leanProtocolCapsule{SlotID: 0, Valid: true, CommitSeq: 1, DurableSeq: 1, AppliedCommandLSN: 1},
					StableSlotB:      leanProtocolCapsule{SlotID: 1, Valid: false},
					DirtySlotA:       leanProtocolCapsule{SlotID: 0, Valid: true, CommitSeq: 3, DurableSeq: 3, AppliedCommandLSN: 3},
					DirtySlotB:       leanProtocolCapsule{SlotID: 1, Valid: true, CommitSeq: 2, DurableSeq: 2, AppliedCommandLSN: 2},
					TargetSlot:       &target1,
				},
				wantNormWB:               "target-meta-only",
				wantOutcomes:             2,
				wantFirstKind:            "accepted",
				wantRejectReason:         "incomplete-dependency-closure",
				wantSlotID:               1,
				wantCommitSeq:            2,
				wantDurableSeq:           2,
				wantAppliedLSN:           2,
				wantReplayedLSNs:         []uint64{},
				wantDurableAcksPreserved: true,
				wantLostDurableAcks:      []uint64{},
			}
			raw, err := client.Call(crashProtocolDomain, "eval_crash_cut", tc.input)
			if err != nil {
				t.Fatalf("Lean eval_crash_cut target_slot=1 failed: %v", err)
			}
			var got leanCrashCutResult
			if err := json.Unmarshal(raw, &got); err != nil {
				t.Fatalf("decode result: %v", err)
			}
			assertCrashCutResult(t, tc.name, got, tc)
		})

		// Regression (Fix 13): removing durable WAL frame LSN 4 while keeping
		// durable_acks=[3, 4] reports durable_acks_preserved=false and lost_durable_acks=[4].
		t.Run("crashcut_missing_wal_frame_reports_lost_durable_ack", func(t *testing.T) {
			tc := crashCutModelCases()[0]
			tc.name = "missing_wal_frame_reports_lost_durable_ack"
			tc.input.WALFrames = nil
			tc.wantReplayedLSNs = []uint64{}
			tc.wantDurableAcksPreserved = false
			tc.wantLostDurableAcks = []uint64{4}
			raw, err := client.Call(crashProtocolDomain, "eval_crash_cut", tc.input)
			if err != nil {
				t.Fatalf("Lean eval_crash_cut missing WAL frame failed: %v", err)
			}
			var got leanCrashCutResult
			if err := json.Unmarshal(raw, &got); err != nil {
				t.Fatalf("decode result: %v", err)
			}
			assertCrashCutResult(t, tc.name, got, tc)
		})

		// Explicit {"gen":0,"pages":[]} in live_pages_by_gen remains valid while missing "gen" is rejected.
		t.Run("crashcut_live_pages_explicit_gen_zero_valid", func(t *testing.T) {
			inp := crashCutModelCases()[1].input
			inp.LivePagesByGen = []leanLivePagesByGen{{Gen: 0, Pages: []uint64{}}}
			raw, err := client.Call(crashProtocolDomain, "eval_crash_cut", inp)
			if err != nil {
				t.Fatalf("Lean eval_crash_cut with explicit gen=0 failed: %v", err)
			}
			var got leanCrashCutResult
			if err := json.Unmarshal(raw, &got); err != nil {
				t.Fatalf("decode result: %v", err)
			}
			assertCrashCutResult(t, "explicit_gen_zero", got, crashCutModelCases()[1])
		})

		// Omitting "slot_id" on capsules defaults to physical slot position (0 for A, 1 for B).
		t.Run("crashcut_omitted_slot_id_defaults_to_physical_position", func(t *testing.T) {
			rawJSON := `{"writeback_variant":"full-writeback","stable_resources":[1],"volatile_resources":[2],"stable_slot_a":{"valid":true,"commit_seq":1,"durable_seq":1,"applied_command_lsn":1},"stable_slot_b":{"valid":false},"dirty_slot_a":{"valid":true,"commit_seq":1,"durable_seq":1,"applied_command_lsn":1},"dirty_slot_b":{"valid":true,"commit_seq":2,"durable_seq":2,"applied_command_lsn":2},"durable_acks":[1]}`
			raw, err := client.CallRaw(crashProtocolDomain, "eval_crash_cut", json.RawMessage(rawJSON))
			if err != nil {
				t.Fatalf("Lean eval_crash_cut with omitted slot_id failed: %v", err)
			}
			var got leanCrashCutResult
			if err := json.Unmarshal(raw, &got); err != nil {
				t.Fatalf("decode result: %v", err)
			}
			assertCrashCutResult(t, "omitted_slot_id", got, crashCutModelCases()[2])
		})

		// Regression (torn_resource): under torn-format, a tear on an unrelated resource
		// outside generation 2's closure promotes gen 2 cleanly (commit 2 eligible), whereas
		// a tear on generation 2 itself excludes gen 2 and falls back to stable commit 1.
		t.Run("crashcut_torn_format_unrelated_vs_closure_tear", func(t *testing.T) {
			base := leanCrashCutInput{
				WritebackVariant:  "torn-format",
				StableResources:   []uint64{1},
				VolatileResources: []uint64{2},
				StableSlotA:       leanProtocolCapsule{SlotID: 0, Valid: true, CommitSeq: 1, DurableSeq: 1, AppliedCommandLSN: 1},
				StableSlotB:       leanProtocolCapsule{SlotID: 1, Valid: false},
				DirtySlotA:        leanProtocolCapsule{SlotID: 0, Valid: true, CommitSeq: 1, DurableSeq: 1, AppliedCommandLSN: 1},
				DirtySlotB:        leanProtocolCapsule{SlotID: 1, Valid: true, CommitSeq: 2, DurableSeq: 2, AppliedCommandLSN: 2},
				DurableAcks:       []uint64{1},
			}
			unrelated := base
			unrelated.TornResource = uint64Ptr(99)
			rawUnrel, err := client.Call(crashProtocolDomain, "eval_crash_cut", unrelated)
			if err != nil {
				t.Fatalf("Lean eval_crash_cut torn unrelated resource failed: %v", err)
			}
			var gotUnrel leanCrashCutResult
			if err := json.Unmarshal(rawUnrel, &gotUnrel); err != nil {
				t.Fatalf("decode unrelated torn result: %v", err)
			}
			assertCrashCutResult(t, "torn_unrelated_resource_99", gotUnrel, crashCutModelCase{
				wantNormWB:               "torn-format",
				wantOutcomes:             1,
				wantFirstKind:            "accepted",
				wantSlotID:               1,
				wantCommitSeq:            2,
				wantDurableSeq:           2,
				wantAppliedLSN:           2,
				wantReplayedLSNs:         []uint64{},
				wantDurableAcksPreserved: true,
				wantLostDurableAcks:      []uint64{},
			})

			inClosure := base
			inClosure.TornResource = uint64Ptr(2)
			rawIn, err := client.Call(crashProtocolDomain, "eval_crash_cut", inClosure)
			if err != nil {
				t.Fatalf("Lean eval_crash_cut torn in-closure resource failed: %v", err)
			}
			var gotIn leanCrashCutResult
			if err := json.Unmarshal(rawIn, &gotIn); err != nil {
				t.Fatalf("decode in-closure torn result: %v", err)
			}
			assertCrashCutResult(t, "torn_in_closure_resource_2", gotIn, crashCutModelCase{
				wantNormWB:               "torn-format",
				wantOutcomes:             1,
				wantFirstKind:            "accepted",
				wantSlotID:               0,
				wantCommitSeq:            1,
				wantDurableSeq:           1,
				wantAppliedLSN:           1,
				wantReplayedLSNs:         []uint64{},
				wantDurableAcksPreserved: true,
				wantLostDurableAcks:      []uint64{},
			})
		})

		// Randomized parity fuzzing (deterministic seed) when live Lean oracle is active.
		rng := rand.New(rand.NewSource(2452026))
		for i := 0; i < 80; i++ {
			s := randomScenario(rng, i)
			goErr := s.Validate()
			goInv := goScenarioInvariant(goErr)
			raw, err := client.Call(crashProtocolDomain, "eval_scenario", scenarioToLeanInput(s))
			if err != nil {
				t.Fatalf("randomized case %d: Lean eval_scenario error: %v", i, err)
			}
			res := decodeLeanScenarioResult(t, fmt.Sprintf("randomized case %d", i), raw)
			if *res.Valid != (goErr == nil) || res.Invariant != goInv {
				t.Fatalf("randomized parity mismatch #%d: Go=(valid=%t inv=%q err=%v) Lean=(valid=%t inv=%q detail=%q)",
					i, goErr == nil, goInv, goErr, *res.Valid, res.Invariant, res.Detail)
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
	SchemaVersion       string                `json:"schema_version"`
	Cases               []witnessContractCase `json:"cases"`
	StreamFallbackCases []witnessContractCase `json:"stream_fallback_cases,omitempty"`
}

type witnessContractExpectedRecovery struct {
	Rejected   bool   `json:"rejected"`
	ErrorType  string `json:"error_type"`
	CommitSeq  uint64 `json:"commit_seq"`
	AppliedLSN uint64 `json:"applied_lsn"`
}

type witnessContractCase struct {
	ID                 string                          `json:"id"`
	Profile            string                          `json:"profile"`
	WritebackVariant   string                          `json:"writeback_variant"`
	CutID              string                          `json:"cut_id"`
	VariantID          string                          `json:"variant_id"`
	Seed               *uint64                         `json:"seed"`
	CutPoint           string                          `json:"cut_point"`
	ReplayWindow       string                          `json:"replay_window,omitempty"`
	ExpectedOutcome    string                          `json:"expected_outcome"`
	ExpectedTypedError string                          `json:"expected_typed_error"`
	ExpectedRecovery   witnessContractExpectedRecovery `json:"expected_recovery"`
	NegativeControlID  string                          `json:"negative_control_id,omitempty"`
}

type continuousSummaryFile struct {
	WALContainer        string `json:"wal_container"`
	RelaxedWALContainer string `json:"relaxed_wal_container"`
	CasesTotal          int    `json:"cases_total"`
	CasesPassed         int    `json:"cases_passed"`
	CasesSkipped        int    `json:"cases_skipped"`
	CasesFailed         int    `json:"cases_failed"`
}

type observedOperationTrace struct {
	SchemaVersion      string   `json:"schema_version"`
	CutID              string   `json:"cut_id"`
	VariantID          string   `json:"variant_id"`
	Seed               *string  `json:"seed"`
	DeclaredCutPoint   string   `json:"declared_cut_point"`
	ReplayWindow       string   `json:"replay_window,omitempty"`
	ObservedEventCount uint64   `json:"observed_event_count"`
	Events             []string `json:"events"`
}

func strPtr(v string) *string { return &v }

type observedRecoveryTrace struct {
	SchemaVersion string            `json:"schema_version"`
	Rejected      *bool             `json:"rejected"`
	ErrorType     string            `json:"error_type"`
	Error         string            `json:"error"`
	CommitSeq     *uint64           `json:"commit_seq"`
	AppliedLSN    *uint64           `json:"applied_lsn"`
	Stats         map[string]string `json:"stats"`
}

func boolPtr(v bool) *bool       { return &v }
func uint64Ptr(v uint64) *uint64 { return &v }

var requiredAcceptedRecoveryStats = []string{
	"treedb.profile.resolved",
	"treedb.commit_seq",
	"treedb.applied_command_lsn",
	"treedb.durable_root.selected_slot",
	"treedb.durable_root.commit_seq",
	"treedb.durable_root.durable_seq",
	"treedb.durable_root.freelist.generation",
	"treedb.durable_root.manifest.entries",
	"treedb.durable_root.slot0.commit_seq",
	"treedb.durable_root.slot1.commit_seq",
	"treedb.command_wal.durable_wal_lsn",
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

func parseRequiredStatUint64(stats map[string]string, key string) (uint64, error) {
	v, ok := stats[key]
	if !ok || strings.TrimSpace(v) == "" {
		return 0, fmt.Errorf("missing or empty required recovery stat %q", key)
	}
	n, err := strconv.ParseUint(v, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("parse required stat %s=%q: %w", key, v, err)
	}
	return n, nil
}

var validProductionProfiles = map[string]bool{
	"command_wal_durable": true,
	"command_wal_relaxed": true,
	"no_wal_fast":         true,
}

func extractObservedRecovery(expectedProfile string, recTrace observedRecoveryTrace) (leanObservedRecovery, error) {
	if recTrace.Rejected == nil {
		return leanObservedRecovery{}, fmt.Errorf("recovery trace missing required field 'rejected'")
	}
	if recTrace.CommitSeq == nil {
		return leanObservedRecovery{}, fmt.Errorf("recovery trace missing required field 'commit_seq'")
	}
	if recTrace.AppliedLSN == nil {
		return leanObservedRecovery{}, fmt.Errorf("recovery trace missing required field 'applied_lsn'")
	}
	rejected := *recTrace.Rejected
	commitSeq := *recTrace.CommitSeq
	appliedLSN := *recTrace.AppliedLSN
	rec := leanObservedRecovery{
		Rejected:   rejected,
		ErrorType:  recTrace.ErrorType,
		CommitSeq:  commitSeq,
		AppliedLSN: appliedLSN,
	}
	if rejected {
		if strings.TrimSpace(recTrace.Error) == "" {
			return leanObservedRecovery{}, fmt.Errorf("rejected recovery trace must have non-empty error text")
		}
		if len(recTrace.Stats) != 0 {
			return leanObservedRecovery{}, fmt.Errorf("rejected recovery trace must have empty stats, got %d entries", len(recTrace.Stats))
		}
		return rec, nil
	}
	if strings.TrimSpace(recTrace.Error) != "" {
		return leanObservedRecovery{}, fmt.Errorf("accepted recovery trace must have empty error text, got %q", recTrace.Error)
	}
	for _, key := range requiredAcceptedRecoveryStats {
		v, ok := recTrace.Stats[key]
		if !ok || strings.TrimSpace(v) == "" {
			return leanObservedRecovery{}, fmt.Errorf("accepted recovery missing required stat %q", key)
		}
		if key != "treedb.profile.resolved" {
			if _, err := strconv.ParseUint(v, 10, 64); err != nil {
				return leanObservedRecovery{}, fmt.Errorf("accepted recovery stat %s=%q is not uint64", key, v)
			}
		}
	}
	resolvedProfile := recTrace.Stats["treedb.profile.resolved"]
	if !validProductionProfiles[resolvedProfile] {
		return leanObservedRecovery{}, fmt.Errorf("accepted recovery has non-production profile %q", resolvedProfile)
	}
	if resolvedProfile != expectedProfile {
		return leanObservedRecovery{}, fmt.Errorf("accepted recovery resolved profile %q does not match expected profile %q", resolvedProfile, expectedProfile)
	}
	if recTrace.Stats["treedb.commit_seq"] != strconv.FormatUint(commitSeq, 10) {
		return leanObservedRecovery{}, fmt.Errorf("accepted recovery stat treedb.commit_seq=%q does not match commit_seq=%d", recTrace.Stats["treedb.commit_seq"], commitSeq)
	}
	if recTrace.Stats["treedb.applied_command_lsn"] != strconv.FormatUint(appliedLSN, 10) {
		return leanObservedRecovery{}, fmt.Errorf("accepted recovery stat treedb.applied_command_lsn=%q does not match applied_lsn=%d", recTrace.Stats["treedb.applied_command_lsn"], appliedLSN)
	}
	var err error
	if rec.SelectedSlot, err = parseRequiredStatUint64(recTrace.Stats, "treedb.durable_root.selected_slot"); err != nil {
		return leanObservedRecovery{}, err
	}
	if rec.DurableRootCommitSeq, err = parseRequiredStatUint64(recTrace.Stats, "treedb.durable_root.commit_seq"); err != nil {
		return leanObservedRecovery{}, err
	}
	if rec.DurableRootDurableSeq, err = parseRequiredStatUint64(recTrace.Stats, "treedb.durable_root.durable_seq"); err != nil {
		return leanObservedRecovery{}, err
	}
	if rec.Slot0CommitSeq, err = parseRequiredStatUint64(recTrace.Stats, "treedb.durable_root.slot0.commit_seq"); err != nil {
		return leanObservedRecovery{}, err
	}
	if rec.Slot1CommitSeq, err = parseRequiredStatUint64(recTrace.Stats, "treedb.durable_root.slot1.commit_seq"); err != nil {
		return leanObservedRecovery{}, err
	}
	if rec.DurableWALLSN, err = parseRequiredStatUint64(recTrace.Stats, "treedb.command_wal.durable_wal_lsn"); err != nil {
		return leanObservedRecovery{}, err
	}
	return rec, nil
}

func verifyObservedSeed(wc witnessContractCase, opTrace observedOperationTrace) error {
	if wc.Seed == nil {
		return fmt.Errorf("witness contract missing required field 'seed'")
	}
	if opTrace.Seed == nil || strings.TrimSpace(*opTrace.Seed) == "" {
		return fmt.Errorf("operation_trace.json missing or empty required field 'seed'")
	}
	obsSeed, err := strconv.ParseUint(strings.TrimSpace(*opTrace.Seed), 10, 64)
	if err != nil {
		return fmt.Errorf("operation_trace.json invalid uint64 seed %q: %w", *opTrace.Seed, err)
	}
	if obsSeed != *wc.Seed {
		return fmt.Errorf("operation_trace.json seed=%d does not match witness contract seed=%d", obsSeed, *wc.Seed)
	}
	return nil
}

func buildObservedEvidenceInput(t *testing.T, wc witnessContractCase, opTrace observedOperationTrace, recTrace observedRecoveryTrace) leanObservedEvidenceInput {
	t.Helper()
	if err := verifyObservedSeed(wc, opTrace); err != nil {
		t.Fatalf("case %q: %v", wc.ID, err)
	}
	rec, err := extractObservedRecovery(wc.Profile, recTrace)
	if err != nil {
		t.Fatalf("case %q: %v", wc.ID, err)
	}
	return leanObservedEvidenceInput{
		CaseID:               wc.ID,
		Profile:              wc.Profile,
		WritebackVariant:     wc.WritebackVariant,
		CutPoint:             wc.CutPoint,
		ExpectedOutcome:      wc.ExpectedOutcome,
		ExpectedTypedError:   wc.ExpectedTypedError,
		ExpectedCutID:        wc.CutID,
		ExpectedVariantID:    wc.VariantID,
		ExpectedReplayWindow: wc.ReplayWindow,
		ObservedCutID:        opTrace.CutID,
		ObservedVariantID:    opTrace.VariantID,
		DeclaredCutPoint:     opTrace.DeclaredCutPoint,
		ObservedReplayWindow: opTrace.ReplayWindow,
		ObservedEventCount:   opTrace.ObservedEventCount,
		NegativeControl:      wc.NegativeControlID != "",
		Events:               opTrace.Events,
		ExpectedRecovery: leanExpectedRecovery{
			Rejected:   wc.ExpectedRecovery.Rejected,
			ErrorType:  wc.ExpectedRecovery.ErrorType,
			CommitSeq:  wc.ExpectedRecovery.CommitSeq,
			AppliedLSN: wc.ExpectedRecovery.AppliedLSN,
		},
		Recovery: rec,
	}
}

type builtInWitnessFixture struct {
	name          string
	input         leanObservedEvidenceInput
	wantValid     bool
	wantFenceOK   bool
	wantSlotOK    bool
	wantRounds    int
	wantViolation string
}

func builtInWitnessFixtures() []builtInWitnessFixture {
	return []builtInWitnessFixture{
		{
			name: "durable_ordinary_ack",
			input: leanObservedEvidenceInput{
				CaseID:               "durable-ordinary-ack",
				Profile:              "command_wal_durable",
				WritebackVariant:     "stable_bytes_only",
				CutPoint:             "after-meta-sync",
				ExpectedOutcome:      "accepted:stable-root",
				ExpectedTypedError:   "none",
				ExpectedCutID:        "cut/public-ack-ordinary-write-batch-stable-image/after-meta-sync/000",
				ExpectedVariantID:    "public-ack-ordinary-write-batch-stable-image",
				ExpectedReplayWindow: "",
				ObservedCutID:        "cut/public-ack-ordinary-write-batch-stable-image/after-meta-sync/000",
				ObservedVariantID:    "public-ack-ordinary-write-batch-stable-image",
				DeclaredCutPoint:     "after-meta-sync",
				ObservedReplayWindow: "",
				ObservedEventCount:   1,
				NegativeControl:      false,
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
				ExpectedRecovery: leanExpectedRecovery{
					Rejected:   false,
					ErrorType:  "",
					CommitSeq:  5,
					AppliedLSN: 3,
				},
				Recovery: leanObservedRecovery{
					Rejected:              false,
					ErrorType:             "",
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
			wantValid:     true,
			wantFenceOK:   true,
			wantSlotOK:    true,
			wantRounds:    1,
			wantViolation: "",
		},
		{
			name: "empty_sync_rotated_wal",
			input: leanObservedEvidenceInput{
				CaseID:               "empty-sync-rotated-wal",
				Profile:              "command_wal_relaxed",
				WritebackVariant:     "synced-only",
				CutPoint:             "after-dependency-file-sync",
				ExpectedOutcome:      "accepted:stable-root",
				ExpectedTypedError:   "none",
				ExpectedCutID:        "cut/public-ack-empty-explicit-sync-stable-image/after-dependency-file-sync/000",
				ExpectedVariantID:    "public-ack-empty-explicit-sync-stable-image",
				ExpectedReplayWindow: "",
				ObservedCutID:        "cut/public-ack-empty-explicit-sync-stable-image/after-dependency-file-sync/000",
				ObservedVariantID:    "public-ack-empty-explicit-sync-stable-image",
				DeclaredCutPoint:     "after-dependency-file-sync",
				ObservedReplayWindow: "",
				ObservedEventCount:   1,
				NegativeControl:      false,
				Events: []string{
					"cut:before-dependency-file-sync:command-wal",
					"cut:after-dependency-file-sync:command-wal",
					"cut:before-new-file-directory-sync:command-wal",
					"cut:after-new-file-directory-sync:command-wal",
				},
				ExpectedRecovery: leanExpectedRecovery{
					Rejected:   false,
					ErrorType:  "",
					CommitSeq:  3,
					AppliedLSN: 2,
				},
				Recovery: leanObservedRecovery{
					Rejected:              false,
					ErrorType:             "",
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
			wantValid:     true,
			wantFenceOK:   true,
			wantSlotOK:    true,
			wantRounds:    1,
			wantViolation: "",
		},
		{
			name: "retained_torn_meta_fallback",
			input: leanObservedEvidenceInput{
				CaseID:               "retained-torn-meta",
				Profile:              "no_wal_fast",
				WritebackVariant:     "bounded_format_tear",
				CutPoint:             "after-meta-write",
				ExpectedOutcome:      "accepted:old-root",
				ExpectedTypedError:   "none",
				ExpectedCutID:        "cut/checkpoint-generation-2/after-meta-write/000",
				ExpectedVariantID:    "cut/checkpoint-generation-2/after-meta-write/000/variant/torn-format/index%2Ftarget-meta",
				ExpectedReplayWindow: "",
				ObservedCutID:        "cut/checkpoint-generation-2/after-meta-write/000",
				ObservedVariantID:    "cut/checkpoint-generation-2/after-meta-write/000/variant/torn-format/index%2Ftarget-meta",
				DeclaredCutPoint:     "after-meta-write",
				ObservedReplayWindow: "",
				ObservedEventCount:   1,
				NegativeControl:      true,
				Events: []string{
					"cut:before-index-data-sync:index",
					"cut:after-index-data-sync:index",
					"cut:before-meta-write:meta",
					"cut:after-meta-write:meta",
				},
				ExpectedRecovery: leanExpectedRecovery{
					Rejected:   false,
					ErrorType:  "",
					CommitSeq:  2,
					AppliedLSN: 0,
				},
				Recovery: leanObservedRecovery{
					Rejected:              false,
					ErrorType:             "",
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
			wantValid:     true,
			wantFenceOK:   true,
			wantSlotOK:    true,
			wantRounds:    1,
			wantViolation: "",
		},
		{
			name: "durable_prefix_rid_hole_rejected",
			input: leanObservedEvidenceInput{
				CaseID:               "durable-prefix-rid-hole",
				Profile:              "command_wal_durable",
				WritebackVariant:     "stable_bytes_only",
				CutPoint:             "after-deletion-directory-sync",
				ExpectedOutcome:      "rejected:missing-value-log-rid",
				ExpectedTypedError:   "*errors.joinError",
				ExpectedCutID:        "cut/public-durable-prefix-hole-stable-image/after-deletion-directory-sync/000",
				ExpectedVariantID:    "public-durable-prefix-hole-stable-image",
				ExpectedReplayWindow: "",
				ObservedCutID:        "cut/public-durable-prefix-hole-stable-image/after-deletion-directory-sync/000",
				ObservedVariantID:    "public-durable-prefix-hole-stable-image",
				DeclaredCutPoint:     "after-deletion-directory-sync",
				ObservedReplayWindow: "",
				ObservedEventCount:   1,
				NegativeControl:      true,
				Events: []string{
					"cut:before-wal-or-asset-unlink:value-log",
					"cut:after-wal-or-asset-unlink:value-log",
					"cut:before-deletion-directory-sync:value-log",
					"cut:after-deletion-directory-sync:value-log",
				},
				ExpectedRecovery: leanExpectedRecovery{
					Rejected:   true,
					ErrorType:  "*errors.joinError",
					CommitSeq:  0,
					AppliedLSN: 0,
				},
				Recovery: leanObservedRecovery{
					Rejected:   true,
					ErrorType:  "*errors.joinError",
					CommitSeq:  0,
					AppliedLSN: 0,
				},
			},
			wantValid:     true,
			wantFenceOK:   true,
			wantSlotOK:    true,
			wantRounds:    1,
			wantViolation: "",
		},
		{
			name: "neg_early_meta_before_index_sync",
			input: leanObservedEvidenceInput{
				CaseID:               "neg-early-meta-index",
				Profile:              "no_wal_fast",
				WritebackVariant:     "stable_bytes_only",
				CutPoint:             "after-meta-sync",
				ExpectedOutcome:      "accepted:stable-root",
				ExpectedTypedError:   "none",
				ExpectedCutID:        "cut/neg-early-meta-index/after-meta-sync/000",
				ExpectedVariantID:    "neg-early-meta-index",
				ExpectedReplayWindow: "",
				ObservedCutID:        "cut/neg-early-meta-index/after-meta-sync/000",
				ObservedVariantID:    "neg-early-meta-index",
				DeclaredCutPoint:     "after-meta-sync",
				ObservedReplayWindow: "",
				ObservedEventCount:   1,
				NegativeControl:      false,
				Events: []string{
					"cut:before-index-data-sync:index",
					"cut:before-meta-write:meta",
					"cut:after-index-data-sync:index",
					"cut:after-meta-write:meta",
					"cut:after-meta-sync:meta",
				},
				ExpectedRecovery: leanExpectedRecovery{
					Rejected:   false,
					ErrorType:  "",
					CommitSeq:  3,
					AppliedLSN: 0,
				},
				Recovery: leanObservedRecovery{
					Rejected:              false,
					ErrorType:             "",
					CommitSeq:             3,
					AppliedLSN:            0,
					SelectedSlot:          0,
					DurableRootCommitSeq:  3,
					DurableRootDurableSeq: 3,
					Slot0CommitSeq:        3,
					Slot1CommitSeq:        2,
				},
			},
			wantValid:     false,
			wantFenceOK:   false,
			wantSlotOK:    true,
			wantRounds:    1,
			wantViolation: "protocol-fence-order-violation",
		},
		{
			name: "neg_early_meta_before_dep_sync",
			input: leanObservedEvidenceInput{
				CaseID:               "neg-early-meta-dep",
				Profile:              "command_wal_durable",
				WritebackVariant:     "stable_bytes_only",
				CutPoint:             "after-meta-sync",
				ExpectedOutcome:      "accepted:stable-root",
				ExpectedTypedError:   "none",
				ExpectedCutID:        "cut/neg-early-meta-dep/after-meta-sync/000",
				ExpectedVariantID:    "neg-early-meta-dep",
				ExpectedReplayWindow: "",
				ObservedCutID:        "cut/neg-early-meta-dep/after-meta-sync/000",
				ObservedVariantID:    "neg-early-meta-dep",
				DeclaredCutPoint:     "after-meta-sync",
				ObservedReplayWindow: "",
				ObservedEventCount:   1,
				NegativeControl:      false,
				Events: []string{
					"cut:before-dependency-file-sync:value-log",
					"cut:before-meta-write:meta",
					"cut:after-dependency-file-sync:value-log",
					"cut:after-meta-write:meta",
					"cut:after-meta-sync:meta",
				},
				ExpectedRecovery: leanExpectedRecovery{
					Rejected:   false,
					ErrorType:  "",
					CommitSeq:  4,
					AppliedLSN: 2,
				},
				Recovery: leanObservedRecovery{
					Rejected:              false,
					ErrorType:             "",
					CommitSeq:             4,
					AppliedLSN:            2,
					SelectedSlot:          1,
					DurableRootCommitSeq:  4,
					DurableRootDurableSeq: 4,
					Slot0CommitSeq:        3,
					Slot1CommitSeq:        4,
				},
			},
			wantValid:     false,
			wantFenceOK:   false,
			wantSlotOK:    true,
			wantRounds:    1,
			wantViolation: "protocol-fence-order-violation",
		},
		{
			name: "neg_selected_older_valid_slot",
			input: leanObservedEvidenceInput{
				CaseID:               "neg-selected-older-slot",
				Profile:              "no_wal_fast",
				WritebackVariant:     "stable_bytes_only",
				CutPoint:             "after-meta-sync",
				ExpectedOutcome:      "accepted:new-root",
				ExpectedTypedError:   "none",
				ExpectedCutID:        "cut/neg-selected-older-slot/after-meta-sync/000",
				ExpectedVariantID:    "neg-selected-older-slot",
				ExpectedReplayWindow: "",
				ObservedCutID:        "cut/neg-selected-older-slot/after-meta-sync/000",
				ObservedVariantID:    "neg-selected-older-slot",
				DeclaredCutPoint:     "after-meta-sync",
				ObservedReplayWindow: "",
				ObservedEventCount:   1,
				NegativeControl:      false,
				Events: []string{
					"cut:before-index-data-sync:index",
					"cut:after-index-data-sync:index",
					"cut:before-meta-write:meta",
					"cut:after-meta-write:meta",
					"cut:before-meta-sync:meta",
					"cut:after-meta-sync:meta",
				},
				ExpectedRecovery: leanExpectedRecovery{
					Rejected:   false,
					ErrorType:  "",
					CommitSeq:  4,
					AppliedLSN: 0,
				},
				Recovery: leanObservedRecovery{
					Rejected:              false,
					ErrorType:             "",
					CommitSeq:             4,
					AppliedLSN:            0,
					SelectedSlot:          1, // older slot (slot1=4 < slot0=5)
					DurableRootCommitSeq:  4,
					DurableRootDurableSeq: 4,
					Slot0CommitSeq:        5,
					Slot1CommitSeq:        4,
				},
			},
			wantValid:     false,
			wantFenceOK:   true,
			wantSlotOK:    false,
			wantRounds:    1,
			wantViolation: "selected-slot-mismatch",
		},
	}
}

func parseWALContainerMode(field, val string) (bool, error) {
	switch val {
	case "fixed":
		return true, nil
	case "stream":
		return false, nil
	default:
		return false, fmt.Errorf("continuous_summary.json invalid %s %q (want \"fixed\" or \"stream\")", field, val)
	}
}

func validateDistinctWitnessIDs(label string, cases []witnessContractCase) error {
	seen := make(map[string]struct{}, len(cases))
	for _, wc := range cases {
		if strings.TrimSpace(wc.ID) == "" {
			return fmt.Errorf("%s contains empty witness case ID", label)
		}
		if _, dup := seen[wc.ID]; dup {
			return fmt.Errorf("%s contains duplicate witness case ID %q", label, wc.ID)
		}
		seen[wc.ID] = struct{}{}
	}
	return nil
}

func resolveWitnessContractsForEvidence(t *testing.T, contracts witnessContractFile, evidRoot string) []witnessContractCase {
	t.Helper()
	if err := validateDistinctWitnessIDs("witness contracts", contracts.Cases); err != nil {
		t.Fatal(err)
	}
	if err := validateDistinctWitnessIDs("stream fallback witness contracts", contracts.StreamFallbackCases); err != nil {
		t.Fatal(err)
	}
	resolved := append([]witnessContractCase(nil), contracts.Cases...)
	fallbackByID := make(map[string]witnessContractCase, len(contracts.StreamFallbackCases))
	for _, fb := range contracts.StreamFallbackCases {
		fallbackByID[fb.ID] = fb
	}

	fixedDurable := true
	fixedRelaxed := true
	summaryPath := filepath.Join(evidRoot, "continuous_summary.json")
	if raw, err := os.ReadFile(summaryPath); err == nil {
		var summary continuousSummaryFile
		if err := json.Unmarshal(raw, &summary); err != nil {
			t.Fatalf("decode %q: %v", summaryPath, err)
		}
		if summary.CasesTotal != 29 || summary.CasesPassed != 29 || summary.CasesSkipped != 0 || summary.CasesFailed != 0 {
			t.Fatalf("continuous_summary.json unexpected counts: %+v", summary)
		}
		fixedDurable, err = parseWALContainerMode("wal_container", summary.WALContainer)
		if err != nil {
			t.Fatal(err)
		}
		if summary.RelaxedWALContainer != "" {
			fixedRelaxed, err = parseWALContainerMode("relaxed_wal_container", summary.RelaxedWALContainer)
			if err != nil {
				t.Fatal(err)
			}
		} else {
			fixedRelaxed = fixedDurable
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("read %q: %v", summaryPath, err)
	}

	for i, wc := range resolved {
		useFixed := fixedDurable
		if wc.Profile == "command_wal_relaxed" {
			useFixed = fixedRelaxed
		}
		if !useFixed {
			if fb, ok := fallbackByID[wc.ID]; ok {
				resolved[i] = fb
			}
		}
	}
	return resolved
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
	if err := validateDistinctWitnessIDs("witness contracts", contracts.Cases); err != nil {
		t.Fatal(err)
	}
	if err := validateDistinctWitnessIDs("stream fallback witness contracts", contracts.StreamFallbackCases); err != nil {
		t.Fatal(err)
	}

	evidRoot := strings.TrimSpace(os.Getenv(envPowerLossEvidenceRoot))
	if evidRoot != "" {
		if client == nil {
			t.Fatalf("%s is set (%q) but Lean oracle binary is unavailable", envPowerLossEvidenceRoot, evidRoot)
		}
		resolvedCases := resolveWitnessContractsForEvidence(t, contracts, evidRoot)
		verified := 0
		var sampleAccepted *leanObservedEvidenceInput
		var sampleRejected *leanObservedEvidenceInput
		for _, wc := range resolvedCases {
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
			res := decodeLeanObservedEvidenceResult(t, "case "+wc.ID, raw)
			if !*res.Valid {
				t.Fatalf("case %q failed Lean CrashProtocol verification: violation=%q detail=%q (normalized_wb=%q rounds=%d)",
					wc.ID, res.Violation, res.Detail, res.NormalizedWriteback, *res.RoundsChecked)
			}
			verified++
			if sampleAccepted == nil && !inp.Recovery.Rejected && !inp.NegativeControl && inp.Recovery.Slot0CommitSeq != 0 && inp.Recovery.Slot1CommitSeq != 0 && inp.Recovery.AppliedLSN > 0 {
				cp := inp
				sampleAccepted = &cp
			}
			if sampleRejected == nil && inp.Recovery.Rejected {
				cp := inp
				sampleRejected = &cp
			}
		}
		if verified != 29 {
			t.Fatalf("verified %d/29 continuous witnesses, want 29/29", verified)
		}
		t.Logf("verified %d/29 live continuous power-loss witnesses against Lean CrashProtocol oracle", verified)

		if sampleAccepted == nil || sampleRejected == nil {
			t.Fatalf("failed to locate live accepted (%v) and rejected (%v) witnesses for negative controls", sampleAccepted != nil, sampleRejected != nil)
		}
		runObservedNegativeControls(t, client, *sampleAccepted, *sampleRejected)
		return
	}

	// Deterministic built-in representative trace fixtures when TREEDB_POWERLOSS_EVIDENCE_ROOT is unset
	// (never silently skipping!).
	if client == nil {
		// Zero-Lean fallback: validate witness contract variants/cuts/profiles locally and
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
		knownProfiles := map[string]bool{
			"command_wal_durable": true,
			"command_wal_relaxed": true,
			"no_wal_fast":         true,
		}
		for _, wc := range contracts.Cases {
			if !knownProfiles[wc.Profile] {
				t.Fatalf("witness contract %q has unrecognized profile %q", wc.ID, wc.Profile)
			}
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
		evidenceByName := make(map[string]proofs.GoldenVector)
		for _, v := range vecs {
			if v.Op == "check_observed_evidence" {
				evidenceByName[v.Name] = v
			}
		}
		for _, fix := range builtInWitnessFixtures() {
			vecName := "evidence_" + fix.name
			v, ok := evidenceByName[vecName]
			if !ok {
				t.Fatalf("zero-Lean golden file missing built-in evidence vector %q", vecName)
			}
			wantRaw, err := json.Marshal(fix.input)
			if err != nil {
				t.Fatalf("marshal fixture %q: %v", fix.name, err)
			}
			if !bytes.Equal(canonicalJSONBytes(t, v.Input), canonicalJSONBytes(t, wantRaw)) {
				t.Fatalf("zero-Lean golden vector %q input drifted from built-in fixture", vecName)
			}
			got := decodeLeanObservedEvidenceResult(t, "zero-Lean golden vector "+vecName, v.Expected)
			assertObservedFixtureResult(t, "zero-Lean golden vector "+vecName, got, fix)
		}
		t.Log("Lean oracle binary absent and TREEDB_REQUIRE_LEAN_ORACLE unset; verified 29 witness contracts and committed golden evidence vectors")
		return
	}

	for _, fix := range builtInWitnessFixtures() {
		t.Run(fix.name, func(t *testing.T) {
			raw, err := client.Call(crashProtocolDomain, "check_observed_evidence", fix.input)
			if err != nil {
				t.Fatalf("Lean check_observed_evidence RPC error: %v", err)
			}
			res := decodeLeanObservedEvidenceResult(t, "live fixture "+fix.name, raw)
			assertObservedFixtureResult(t, "live fixture "+fix.name, res, fix)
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
	fixtures := builtInWitnessFixtures()
	base := fixtures[0].input
	rejectedBase := fixtures[3].input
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
		resK := decodeLeanObservedEvidenceResult(t, "kebab variant "+pair[0], rawK)
		resS := decodeLeanObservedEvidenceResult(t, "snake variant "+pair[1], rawS)
		if resK.NormalizedWriteback != pair[0] || resS.NormalizedWriteback != pair[0] {
			t.Fatalf("variant normalization mismatch for (%q, %q): got (%q, %q), want %q",
				pair[0], pair[1], resK.NormalizedWriteback, resS.NormalizedWriteback, pair[0])
		}
	}

	runObservedNegativeControls(t, client, base, rejectedBase)

	// Verify V6 primary-capsule index sync (`sync-file:index.db.primary`) inside `.metaSync`
	// validates cleanly while DATA `index.db` sync inside `.metaSync` is rejected below.
	t.Run("primary_capsule_index_sync_in_meta_sync_valid", func(t *testing.T) {
		in := base
		in.Events = []string{
			"cut:before-dependency-file-sync:command-wal",
			"cut:after-dependency-file-sync:command-wal",
			"cut:before-index-data-sync:index",
			"sync-file:index.db",
			"cut:after-index-data-sync:index",
			"cut:before-meta-write:meta",
			"cut:after-meta-write:meta",
			"cut:before-meta-sync:meta",
			"cut:before-index-data-sync:index",
			"sync-file:index.db.primary",
			"cut:after-index-data-sync:index",
			"cut:after-meta-sync:meta",
		}
		raw, err := client.Call(crashProtocolDomain, "check_observed_evidence", in)
		if err != nil {
			t.Fatalf("Lean check_observed_evidence RPC error: %v", err)
		}
		res := decodeLeanObservedEvidenceResult(t, "primary_capsule_index_sync_in_meta_sync_valid", raw)
		if !*res.Valid || !*res.FenceOrderOK || !*res.SelectedSlotOK || *res.RoundsChecked != 1 {
			t.Fatalf("expected primary-capsule index.db.primary sync in .metaSync to validate cleanly, got %+v", res)
		}
	})

	// Verify crash-truncated `before-index-data-sync` inside `.metaSyncing` (no `sync-file:` yet)
	// is accepted as a legal primary-capsule crash point while closed unlabeled or DATA index syncs
	// inside `.metaSyncing` remain rejected.
	t.Run("crash_truncated_primary_capsule_before_index_sync_in_meta_sync_valid", func(t *testing.T) {
		in := base
		in.CutPoint = "before-index-data-sync"
		in.DeclaredCutPoint = "before-index-data-sync"
		in.ExpectedCutID = "cut/crash-at-primary-capsule-sync/before-index-data-sync/001"
		in.ObservedCutID = in.ExpectedCutID
		in.ObservedEventCount = 2
		in.Events = []string{
			"cut:before-dependency-file-sync:command-wal",
			"cut:after-dependency-file-sync:command-wal",
			"cut:before-index-data-sync:index",
			"sync-file:index.db",
			"cut:after-index-data-sync:index",
			"cut:before-meta-write:meta",
			"cut:after-meta-write:meta",
			"cut:before-meta-sync:meta",
			"cut:before-index-data-sync:index",
		}
		raw, err := client.Call(crashProtocolDomain, "check_observed_evidence", in)
		if err != nil {
			t.Fatalf("Lean check_observed_evidence RPC error: %v", err)
		}
		res := decodeLeanObservedEvidenceResult(t, "crash_truncated_primary_capsule_before_index_sync_in_meta_sync_valid", raw)
		if !*res.Valid || !*res.FenceOrderOK || !*res.SelectedSlotOK || *res.RoundsChecked != 1 {
			t.Fatalf("expected crash-truncated primary-capsule before-index-data-sync in .metaSyncing to validate cleanly, got %+v", res)
		}
	})

	// Verify URL-unescaping (`%61fter-meta-sync`) and leading `+` (`+0`) in cut_id
	// match Go's internal/powerlosscert/bundle.go:parseCutAddress.
	t.Run("cut_id_url_escaped_and_plus_zero_occurrence", func(t *testing.T) {
		in := base
		in.ExpectedCutID = "cut/url-escaped/%61fter-meta-sync/+0"
		in.ObservedCutID = in.ExpectedCutID
		raw, err := client.Call(crashProtocolDomain, "check_observed_evidence", in)
		if err != nil {
			t.Fatalf("Lean check_observed_evidence RPC error: %v", err)
		}
		res := decodeLeanObservedEvidenceResult(t, "cut_id_url_escaped_and_plus_zero_occurrence", raw)
		if !*res.Valid {
			t.Fatalf("expected URL-escaped +0 cut_id to validate cleanly, got %+v", res)
		}
	})
}

func runObservedNegativeControls(t *testing.T, client *proofs.OracleClient, validAccepted, validRejected leanObservedEvidenceInput) {
	t.Helper()

	checkViolation := func(t *testing.T, inp leanObservedEvidenceInput, wantViolation string, checkFenceFalse, checkSlotFalse bool) {
		t.Helper()
		raw, err := client.Call(crashProtocolDomain, "check_observed_evidence", inp)
		if err != nil {
			t.Fatalf("RPC error: %v", err)
		}
		res := decodeLeanObservedEvidenceResult(t, wantViolation, raw)
		if *res.Valid || res.Violation != wantViolation {
			t.Fatalf("expected valid=false violation=%q, got %+v", wantViolation, res)
		}
		if checkFenceFalse && *res.FenceOrderOK {
			t.Fatalf("expected fence_order_ok=false, got %+v", res)
		}
		if checkSlotFalse && *res.SelectedSlotOK {
			t.Fatalf("expected selected_slot_ok=false, got %+v", res)
		}
	}

	// Negative control 1: early meta before index sync
	t.Run("negative_control_early_meta_before_index_sync", func(t *testing.T) {
		mut := validAccepted
		mut.NegativeControl = false
		mut.CutPoint = "after-meta-sync"
		mut.DeclaredCutPoint = "after-meta-sync"
		mut.ExpectedCutID = "cut/neg-early-meta-index/after-meta-sync/000"
		mut.ObservedCutID = mut.ExpectedCutID
		mut.ExpectedReplayWindow = ""
		mut.ObservedReplayWindow = ""
		mut.ObservedEventCount = 1
		mut.Events = []string{
			"cut:before-index-data-sync:index",
			"cut:before-meta-write:meta",
			"cut:after-index-data-sync:index",
			"cut:after-meta-write:meta",
			"cut:before-meta-sync:meta",
			"cut:after-meta-sync:meta",
		}
		checkViolation(t, mut, "protocol-fence-order-violation", true, false)
	})

	// Negative control 2: early meta before dependency sync
	t.Run("negative_control_early_meta_before_dependency_sync", func(t *testing.T) {
		mut := validAccepted
		mut.NegativeControl = false
		mut.CutPoint = "after-meta-sync"
		mut.DeclaredCutPoint = "after-meta-sync"
		mut.ExpectedCutID = "cut/neg-early-meta-dep/after-meta-sync/000"
		mut.ObservedCutID = mut.ExpectedCutID
		mut.ExpectedReplayWindow = ""
		mut.ObservedReplayWindow = ""
		mut.ObservedEventCount = 1
		mut.Events = []string{
			"cut:before-dependency-file-sync:value-log",
			"cut:before-meta-write:meta",
			"cut:after-dependency-file-sync:value-log",
			"cut:after-meta-write:meta",
			"cut:before-meta-sync:meta",
			"cut:after-meta-sync:meta",
		}
		checkViolation(t, mut, "protocol-fence-order-violation", true, false)
	})

	// Negative control 3: resource-scoped dependency sync mismatch
	// (`after-dependency-file-sync:auxiliary` must NOT clear pending `command-wal`!)
	t.Run("negative_control_cross_resource_dep_sync_does_not_clear", func(t *testing.T) {
		mut := validAccepted
		mut.NegativeControl = false
		mut.CutPoint = "after-meta-sync"
		mut.DeclaredCutPoint = "after-meta-sync"
		mut.ExpectedCutID = "cut/neg-cross-res-dep/after-meta-sync/000"
		mut.ObservedCutID = mut.ExpectedCutID
		mut.ExpectedReplayWindow = ""
		mut.ObservedReplayWindow = ""
		mut.ObservedEventCount = 1
		mut.Events = []string{
			"cut:before-dependency-file-sync:command-wal",
			"cut:after-dependency-file-sync:auxiliary",
			"cut:before-index-data-sync:index",
			"cut:after-index-data-sync:index",
			"cut:before-meta-write:meta",
			"cut:after-meta-write:meta",
			"cut:before-meta-sync:meta",
			"cut:after-meta-sync:meta",
		}
		checkViolation(t, mut, "protocol-fence-order-violation", true, false)
	})

	// Negative control 4: selected older valid slot
	t.Run("negative_control_selected_older_valid_slot", func(t *testing.T) {
		mut := validAccepted
		if mut.Recovery.SelectedSlot == 0 {
			mut.Recovery.SelectedSlot = 1
			mut.Recovery.DurableRootCommitSeq = mut.Recovery.Slot1CommitSeq
		} else {
			mut.Recovery.SelectedSlot = 0
			mut.Recovery.DurableRootCommitSeq = mut.Recovery.Slot0CommitSeq
		}
		mut.Recovery.DurableRootDurableSeq = mut.Recovery.DurableRootCommitSeq
		checkViolation(t, mut, "selected-slot-mismatch", false, true)
	})

	// Negative control 5: applied_lsn < durable_wal_lsn with command WAL enabled
	t.Run("negative_control_applied_lsn_behind_durable_wal", func(t *testing.T) {
		mut := validAccepted
		mut.Profile = "command_wal_durable"
		mut.Recovery.AppliedLSN = 2
		mut.Recovery.DurableWALLSN = 5
		checkViolation(t, mut, "applied-lsn-behind-durable-wal", false, true)
	})

	// Negative control 6: lost applied_lsn against witness contract expected_recovery
	t.Run("negative_control_lost_applied_lsn_vs_contract", func(t *testing.T) {
		mut := validAccepted
		if mut.ExpectedRecovery.AppliedLSN == 0 {
			mut.ExpectedRecovery.AppliedLSN = 3
		}
		mut.Recovery.AppliedLSN = 0
		mut.Recovery.DurableWALLSN = 0
		checkViolation(t, mut, "applied-lsn-contract-mismatch", false, true)
	})

	// Negative control 7: unexpected rejection on accepted expectation
	t.Run("negative_control_unexpected_rejection_on_accepted_expectation", func(t *testing.T) {
		mut := validAccepted
		mut.NegativeControl = true
		mut.ExpectedOutcome = "accepted:old-root"
		mut.ExpectedRecovery.Rejected = false
		mut.Recovery = leanObservedRecovery{Rejected: true, ErrorType: "*errors.errorString"}
		checkViolation(t, mut, "unexpected-rejection", false, true)
	})

	// Negative control 8: wrong rejection error_type on durable-prefix-rid-hole
	t.Run("negative_control_wrong_rejection_error_type", func(t *testing.T) {
		mut := validRejected
		mut.Recovery.ErrorType = "*os.PathError"
		checkViolation(t, mut, "rejection-error-type-mismatch", false, true)
	})

	// Negative control 9: empty event trace
	t.Run("negative_control_empty_trace", func(t *testing.T) {
		mut := validAccepted
		mut.Events = []string{}
		checkViolation(t, mut, "empty-event-trace", false, false)
	})

	// Negative control 10: unrecognized event kind in trace
	t.Run("negative_control_unrecognized_event", func(t *testing.T) {
		mut := validAccepted
		mut.Events = append([]string{"bogus-event:unexpected"}, mut.Events...)
		checkViolation(t, mut, "unrecognized-trace-event", false, false)
	})

	// Negative control 11: mismatched cut_id
	t.Run("negative_control_mismatched_cut_id", func(t *testing.T) {
		mut := validAccepted
		mut.ObservedCutID = "cut/wrong-witness/after-meta-sync/000"
		checkViolation(t, mut, "cut-id-mismatch", false, false)
	})

	// Negative control 12: mismatched variant_id
	t.Run("negative_control_mismatched_variant_id", func(t *testing.T) {
		mut := validAccepted
		mut.ObservedVariantID = "wrong-variant-id"
		checkViolation(t, mut, "variant-id-mismatch", false, false)
	})

	// Negative control 13: mismatched observed_event_count
	t.Run("negative_control_mismatched_event_count", func(t *testing.T) {
		mut := validAccepted
		mut.ObservedEventCount = mut.ObservedEventCount + 1
		checkViolation(t, mut, "observed-event-count-mismatch", false, false)
	})

	// Negative control 14: duplicate dependency sync starts cannot be cleared by a single finish
	t.Run("negative_control_duplicate_dep_sync_single_finish", func(t *testing.T) {
		mut := validAccepted
		mut.NegativeControl = false
		mut.CutPoint = "after-meta-sync"
		mut.DeclaredCutPoint = "after-meta-sync"
		mut.ExpectedCutID = "cut/neg-dup-dep-sync/after-meta-sync/000"
		mut.ObservedCutID = mut.ExpectedCutID
		mut.ExpectedReplayWindow = ""
		mut.ObservedReplayWindow = ""
		mut.ObservedEventCount = 1
		mut.Events = []string{
			"cut:before-dependency-file-sync:command-wal",
			"cut:before-dependency-file-sync:command-wal",
			"cut:after-dependency-file-sync:command-wal",
			"cut:before-index-data-sync:index",
			"cut:after-index-data-sync:index",
			"cut:before-meta-write:meta",
			"cut:after-meta-write:meta",
			"cut:before-meta-sync:meta",
			"cut:after-meta-sync:meta",
		}
		checkViolation(t, mut, "protocol-fence-order-violation", true, false)
	})

	// Negative control 15: duplicate index sync starts cannot be cleared by a single finish
	t.Run("negative_control_duplicate_index_sync_single_finish", func(t *testing.T) {
		mut := validAccepted
		mut.NegativeControl = false
		mut.CutPoint = "after-meta-sync"
		mut.DeclaredCutPoint = "after-meta-sync"
		mut.ExpectedCutID = "cut/neg-dup-idx-sync/after-meta-sync/000"
		mut.ObservedCutID = mut.ExpectedCutID
		mut.ExpectedReplayWindow = ""
		mut.ObservedReplayWindow = ""
		mut.ObservedEventCount = 1
		mut.Events = []string{
			"cut:before-index-data-sync:index",
			"cut:before-index-data-sync:index",
			"cut:after-index-data-sync:index",
			"cut:before-meta-write:meta",
			"cut:after-meta-write:meta",
			"cut:before-meta-sync:meta",
			"cut:after-meta-sync:meta",
		}
		checkViolation(t, mut, "protocol-fence-order-violation", true, false)
	})

	// Negative control 16: round-closing after-meta-sync without completing pending dependency sync
	t.Run("negative_control_after_meta_sync_closes_round_with_pending_dep", func(t *testing.T) {
		mut := validAccepted
		mut.NegativeControl = false
		mut.CutPoint = "after-meta-sync"
		mut.DeclaredCutPoint = "after-meta-sync"
		mut.ExpectedCutID = "cut/neg-early-after-meta-sync/after-meta-sync/000"
		mut.ObservedCutID = mut.ExpectedCutID
		mut.ExpectedReplayWindow = ""
		mut.ObservedReplayWindow = ""
		mut.ObservedEventCount = 1
		mut.Events = []string{
			"cut:before-dependency-file-sync:command-wal",
			"cut:after-meta-sync:meta",
		}
		checkViolation(t, mut, "protocol-fence-order-violation", true, false)
	})

	// Negative control 17: durable_root_durable_seq == 0 violates V6 [1, commit_seq] bound
	t.Run("negative_control_durable_root_durable_seq_zero", func(t *testing.T) {
		mut := validAccepted
		mut.Recovery.DurableRootDurableSeq = 0
		checkViolation(t, mut, "durable-root-durable-seq-invalid", false, true)
	})

	// Negative control 18: durable_root_durable_seq > durable_root_commit_seq violates V6 bound
	t.Run("negative_control_durable_root_durable_seq_above_commit_seq", func(t *testing.T) {
		mut := validAccepted
		mut.Recovery.DurableRootDurableSeq = mut.Recovery.DurableRootCommitSeq + 1
		checkViolation(t, mut, "durable-root-durable-seq-invalid", false, true)
	})

	// Negative control 19: cut_id with extra trailing segment (5 components) rejected
	t.Run("negative_control_cut_id_extra_segment", func(t *testing.T) {
		mut := validAccepted
		mut.ExpectedCutID = "cut/extra-seg/" + mut.CutPoint + "/000/extra"
		mut.ObservedCutID = mut.ExpectedCutID
		checkViolation(t, mut, "cut-id-format-invalid", false, false)
	})

	// Negative control 20: cut_id with empty name component rejected
	t.Run("negative_control_cut_id_empty_name", func(t *testing.T) {
		mut := validAccepted
		mut.ExpectedCutID = "cut//" + mut.CutPoint + "/000"
		mut.ObservedCutID = mut.ExpectedCutID
		checkViolation(t, mut, "cut-id-format-invalid", false, false)
	})

	// Negative control 21: bogus expected_outcome grammar rejected
	t.Run("negative_control_bogus_expected_outcome", func(t *testing.T) {
		mut := validAccepted
		mut.ExpectedOutcome = "bogus"
		checkViolation(t, mut, "expected-outcome-invalid", false, true)
	})

	// Negative control 22: accepted witness with empty expected_typed_error (must be "none")
	t.Run("negative_control_accepted_empty_expected_typed_error", func(t *testing.T) {
		mut := validAccepted
		mut.ExpectedTypedError = ""
		checkViolation(t, mut, "expected-typed-error-on-accepted", false, true)
	})

	// Negative control 23: rejected witness with expected_typed_error == "none"
	t.Run("negative_control_rejected_none_expected_typed_error", func(t *testing.T) {
		mut := validRejected
		mut.ExpectedTypedError = "none"
		checkViolation(t, mut, "expected-typed-error-contract-mismatch", false, true)
	})

	// Negative control 24: moving before/after-index-data-sync between after-meta-write and before-meta-sync
	t.Run("negative_control_index_sync_between_meta_write_and_meta_sync", func(t *testing.T) {
		mut := validAccepted
		mut.NegativeControl = false
		mut.CutPoint = "after-meta-sync"
		mut.DeclaredCutPoint = "after-meta-sync"
		mut.ExpectedCutID = "cut/neg-idx-after-meta-write/after-meta-sync/000"
		mut.ObservedCutID = mut.ExpectedCutID
		mut.ExpectedReplayWindow = ""
		mut.ObservedReplayWindow = ""
		mut.ObservedEventCount = 1
		mut.Events = []string{
			"cut:before-meta-write:meta",
			"cut:after-meta-write:meta",
			"cut:before-index-data-sync:index",
			"cut:after-index-data-sync:index",
			"cut:before-meta-sync:meta",
			"cut:after-meta-sync:meta",
		}
		checkViolation(t, mut, "protocol-fence-order-violation", true, false)
	})

	// Negative control 25: pending dependency sync followed directly by before-meta-sync (no meta-write markers)
	t.Run("negative_control_dep_sync_directly_to_before_meta_sync", func(t *testing.T) {
		mut := validAccepted
		mut.NegativeControl = false
		mut.CutPoint = "before-meta-sync"
		mut.DeclaredCutPoint = "before-meta-sync"
		mut.ExpectedCutID = "cut/neg-dep-to-meta-sync/before-meta-sync/000"
		mut.ObservedCutID = mut.ExpectedCutID
		mut.ExpectedReplayWindow = ""
		mut.ObservedReplayWindow = ""
		mut.ObservedEventCount = 1
		mut.Events = []string{
			"cut:before-dependency-file-sync:command-wal",
			"cut:before-meta-sync:meta",
		}
		checkViolation(t, mut, "protocol-fence-order-violation", true, false)
	})

	// Negative control 26: non-"index" resource on index-data-sync cut event rejected upfront
	t.Run("negative_control_cross_resource_index_sync_does_not_clear", func(t *testing.T) {
		mut := validAccepted
		mut.NegativeControl = false
		mut.CutPoint = "after-meta-sync"
		mut.DeclaredCutPoint = "after-meta-sync"
		mut.ExpectedCutID = "cut/neg-cross-res-idx/after-meta-sync/000"
		mut.ObservedCutID = mut.ExpectedCutID
		mut.ExpectedReplayWindow = ""
		mut.ObservedReplayWindow = ""
		mut.ObservedEventCount = 1
		mut.Events = []string{
			"cut:before-index-data-sync:index",
			"cut:after-index-data-sync:value-log",
			"cut:before-meta-write:meta",
			"cut:after-meta-write:meta",
			"cut:before-meta-sync:meta",
			"cut:after-meta-sync:meta",
		}
		checkViolation(t, mut, "unrecognized-trace-event", true, false)
	})

	// Negative control 27: variant_id `/variant/<family>` disagrees with writeback_variant
	t.Run("negative_control_variant_id_writeback_mismatch", func(t *testing.T) {
		mut := validAccepted
		mut.ExpectedVariantID = "cut/neg-var-wb/after-meta-sync/000/variant/full-writeback"
		mut.ObservedVariantID = mut.ExpectedVariantID
		mut.ExpectedReplayWindow = ""
		mut.ObservedReplayWindow = ""
		mut.WritebackVariant = "stable_bytes_only"
		checkViolation(t, mut, "variant-id-writeback-mismatch", false, false)
	})

	// Negative control 28: DATA index.db sync inside .metaSync must be rejected (only index.db.primary allowed)
	t.Run("negative_control_data_index_sync_inside_meta_sync", func(t *testing.T) {
		mut := validAccepted
		mut.NegativeControl = false
		mut.CutPoint = "after-meta-sync"
		mut.DeclaredCutPoint = "after-meta-sync"
		mut.ExpectedCutID = "cut/neg-data-idx-in-meta-sync/after-meta-sync/000"
		mut.ObservedCutID = mut.ExpectedCutID
		mut.ExpectedReplayWindow = ""
		mut.ObservedReplayWindow = ""
		mut.ObservedEventCount = 1
		mut.Events = []string{
			"cut:before-meta-write:meta",
			"cut:after-meta-write:meta",
			"cut:before-meta-sync:meta",
			"cut:before-index-data-sync:index",
			"sync-file:index.db",
			"cut:after-index-data-sync:index",
			"cut:after-meta-sync:meta",
		}
		checkViolation(t, mut, "protocol-fence-order-violation", true, false)
	})

	// Negative control 29: unlabeled index sync (no sync-file:index.db.primary) inside .metaSync fails closed
	t.Run("negative_control_unlabeled_index_sync_inside_meta_sync", func(t *testing.T) {
		mut := validAccepted
		mut.NegativeControl = false
		mut.CutPoint = "after-meta-sync"
		mut.DeclaredCutPoint = "after-meta-sync"
		mut.ExpectedCutID = "cut/neg-unlabeled-idx-in-meta-sync/after-meta-sync/000"
		mut.ObservedCutID = mut.ExpectedCutID
		mut.ExpectedReplayWindow = ""
		mut.ObservedReplayWindow = ""
		mut.ObservedEventCount = 1
		mut.Events = []string{
			"cut:before-meta-write:meta",
			"cut:after-meta-write:meta",
			"cut:before-meta-sync:meta",
			"cut:before-index-data-sync:index",
			"cut:after-index-data-sync:index",
			"cut:after-meta-sync:meta",
		}
		checkViolation(t, mut, "protocol-fence-order-violation", true, false)
	})

	// Negative control 30: returning from .metaSync back to .metaWrite (swapping before-meta-write and before-meta-sync)
	t.Run("negative_control_meta_write_after_before_meta_sync", func(t *testing.T) {
		mut := validAccepted
		mut.NegativeControl = false
		mut.CutPoint = "after-meta-sync"
		mut.DeclaredCutPoint = "after-meta-sync"
		mut.ExpectedCutID = "cut/neg-meta-sync-to-write/after-meta-sync/000"
		mut.ObservedCutID = mut.ExpectedCutID
		mut.ExpectedReplayWindow = ""
		mut.ObservedReplayWindow = ""
		mut.ObservedEventCount = 1
		mut.Events = []string{
			"cut:before-index-data-sync:index",
			"sync-file:index.db",
			"cut:after-index-data-sync:index",
			"cut:before-meta-sync:meta",
			"cut:before-meta-write:meta",
			"cut:after-meta-write:meta",
			"cut:after-meta-sync:meta",
		}
		checkViolation(t, mut, "protocol-fence-order-violation", true, false)
	})

	// Negative control 31: unmatched before-new-file-directory-sync before meta write
	t.Run("negative_control_unmatched_namespace_dir_sync_before_meta_write", func(t *testing.T) {
		mut := validAccepted
		mut.NegativeControl = false
		mut.CutPoint = "after-meta-sync"
		mut.DeclaredCutPoint = "after-meta-sync"
		mut.ExpectedCutID = "cut/neg-unmatched-ns-sync/after-meta-sync/000"
		mut.ObservedCutID = mut.ExpectedCutID
		mut.ExpectedReplayWindow = ""
		mut.ObservedReplayWindow = ""
		mut.ObservedEventCount = 1
		mut.Events = []string{
			"cut:before-new-file-directory-sync:outer-leaf",
			"cut:before-meta-write:meta",
			"cut:after-meta-write:meta",
			"cut:before-meta-sync:meta",
			"cut:after-meta-sync:meta",
		}
		checkViolation(t, mut, "protocol-fence-order-violation", true, false)
	})

	// Negative control 32: crash-truncated DATA index.db sync inside .metaSyncing still rejected
	t.Run("negative_control_unclosed_data_index_sync_inside_meta_sync", func(t *testing.T) {
		mut := validAccepted
		mut.NegativeControl = false
		mut.CutPoint = "before-index-data-sync"
		mut.DeclaredCutPoint = "before-index-data-sync"
		mut.ExpectedCutID = "cut/neg-unclosed-data-idx/before-index-data-sync/001"
		mut.ObservedCutID = mut.ExpectedCutID
		mut.ExpectedReplayWindow = ""
		mut.ObservedReplayWindow = ""
		mut.ObservedEventCount = 2
		mut.Events = []string{
			"cut:before-index-data-sync:index",
			"sync-file:index.db",
			"cut:after-index-data-sync:index",
			"cut:before-meta-write:meta",
			"cut:after-meta-write:meta",
			"cut:before-meta-sync:meta",
			"cut:before-index-data-sync:index",
			"sync-file:index.db",
		}
		checkViolation(t, mut, "protocol-fence-order-violation", true, false)
	})

	// Negative control 33: sealed publication round omitting BOTH before-index-data-sync and after-index-data-sync
	t.Run("negative_control_sealed_round_missing_index_sync", func(t *testing.T) {
		mut := validAccepted
		mut.NegativeControl = false
		mut.CutPoint = "after-meta-sync"
		mut.DeclaredCutPoint = "after-meta-sync"
		mut.ExpectedCutID = "cut/neg-seal-no-idx-sync/after-meta-sync/000"
		mut.ObservedCutID = mut.ExpectedCutID
		mut.ExpectedReplayWindow = ""
		mut.ObservedReplayWindow = ""
		mut.ObservedEventCount = 1
		mut.Events = []string{
			"cut:before-dependency-file-sync:command-wal",
			"cut:after-dependency-file-sync:command-wal",
			"cut:before-publication-seal-write:publication-seal",
			"cut:after-publication-seal-write:publication-seal",
			"cut:before-meta-write:meta",
			"cut:after-meta-write:meta",
			"cut:before-meta-sync:meta",
			"cut:after-meta-sync:meta",
		}
		checkViolation(t, mut, "protocol-fence-order-violation", true, false)
	})

	// Negative control 34: V6 in-metaWriting seal write without any prior pre-meta index sync
	t.Run("negative_control_v6_seal_in_meta_write_missing_index_sync", func(t *testing.T) {
		mut := validAccepted
		mut.NegativeControl = false
		mut.CutPoint = "after-meta-write"
		mut.DeclaredCutPoint = "after-meta-write"
		mut.ExpectedCutID = "cut/neg-v6-seal-no-idx-sync/after-meta-write/000"
		mut.ObservedCutID = mut.ExpectedCutID
		mut.ExpectedReplayWindow = ""
		mut.ObservedReplayWindow = ""
		mut.ObservedEventCount = 1
		mut.Events = []string{
			"cut:before-dependency-file-sync:auxiliary",
			"cut:after-dependency-file-sync:auxiliary",
			"cut:before-meta-write:meta",
			"cut:before-publication-seal-write:publication-seal",
			"cut:after-publication-seal-write:publication-seal",
			"cut:after-meta-write:meta",
		}
		checkViolation(t, mut, "protocol-fence-order-violation", true, false)
	})

	// Negative control 35: reversed after-meta-write before before-meta-write
	t.Run("negative_control_reversed_after_meta_write_before_before_meta_write", func(t *testing.T) {
		mut := validAccepted
		mut.NegativeControl = false
		mut.CutPoint = "after-meta-sync"
		mut.DeclaredCutPoint = "after-meta-sync"
		mut.ExpectedCutID = "cut/neg-rev-meta-write/after-meta-sync/000"
		mut.ObservedCutID = mut.ExpectedCutID
		mut.ExpectedReplayWindow = ""
		mut.ObservedReplayWindow = ""
		mut.ObservedEventCount = 1
		mut.Events = []string{
			"cut:before-index-data-sync:index",
			"sync-file:index.db",
			"cut:after-index-data-sync:index",
			"cut:after-meta-write:meta",
			"cut:before-meta-write:meta",
			"cut:before-meta-sync:meta",
			"cut:after-meta-sync:meta",
		}
		checkViolation(t, mut, "protocol-fence-order-violation", true, false)
	})

	// Negative control 36: isolated cut:after-meta-sync:meta with no preceding publication
	t.Run("negative_control_isolated_after_meta_sync", func(t *testing.T) {
		mut := validAccepted
		mut.NegativeControl = false
		mut.CutPoint = "after-meta-sync"
		mut.DeclaredCutPoint = "after-meta-sync"
		mut.ExpectedCutID = "cut/neg-isolated-after-meta-sync/after-meta-sync/000"
		mut.ObservedCutID = mut.ExpectedCutID
		mut.ExpectedReplayWindow = ""
		mut.ObservedReplayWindow = ""
		mut.ObservedEventCount = 1
		mut.Events = []string{
			"cut:after-meta-sync:meta",
		}
		checkViolation(t, mut, "protocol-fence-order-violation", true, false)
	})

	// Negative control 37: substituting sync-file:index.db.primary for sync-file:index.db
	// after a pre-meta publication-seal write must NOT clear the publication-seal fence.
	t.Run("negative_control_primary_capsule_sync_does_not_clear_seal_fence", func(t *testing.T) {
		mut := validAccepted
		mut.NegativeControl = false
		mut.CutPoint = "after-meta-sync"
		mut.DeclaredCutPoint = "after-meta-sync"
		mut.ExpectedCutID = "cut/neg-primary-sync-seal/after-meta-sync/000"
		mut.ObservedCutID = mut.ExpectedCutID
		mut.ExpectedReplayWindow = ""
		mut.ObservedReplayWindow = ""
		mut.ObservedEventCount = 1
		mut.Events = []string{
			"cut:before-dependency-file-sync:command-wal",
			"cut:after-dependency-file-sync:command-wal",
			"cut:before-publication-seal-write:publication-seal",
			"cut:after-publication-seal-write:publication-seal",
			"cut:before-index-data-sync:index",
			"sync-file:index.db.primary",
			"cut:after-index-data-sync:index",
			"cut:before-meta-write:meta",
			"cut:after-meta-write:meta",
			"cut:before-meta-sync:meta",
			"cut:after-meta-sync:meta",
		}
		checkViolation(t, mut, "protocol-fence-order-violation", true, false)
	})

	// Negative control 38: spoofed cut:before-index-data-sync:index:primary with sync-file:index.db rejected
	t.Run("negative_control_spoofed_index_primary_resource_rejected", func(t *testing.T) {
		mut := validAccepted
		mut.NegativeControl = false
		mut.CutPoint = "after-meta-sync"
		mut.DeclaredCutPoint = "after-meta-sync"
		mut.ExpectedCutID = "cut/neg-spoof-index-primary/after-meta-sync/000"
		mut.ObservedCutID = mut.ExpectedCutID
		mut.ExpectedReplayWindow = ""
		mut.ObservedReplayWindow = ""
		mut.ObservedEventCount = 1
		mut.Events = []string{
			"cut:before-index-data-sync:index",
			"sync-file:index.db",
			"cut:after-index-data-sync:index",
			"cut:before-meta-write:meta",
			"cut:after-meta-write:meta",
			"cut:before-meta-sync:meta",
			"cut:before-index-data-sync:index:primary",
			"sync-file:index.db",
			"cut:after-index-data-sync:index:primary",
			"cut:after-meta-sync:meta",
		}
		checkViolation(t, mut, "unrecognized-trace-event", false, false)
	})

	// Negative control 39: bare variant_id (without /variant/<family>) must fail closed
	// if writeback_variant is anything other than syncedOnly.
	t.Run("negative_control_bare_variant_id_non_synced_writeback", func(t *testing.T) {
		mut := validAccepted
		mut.ExpectedVariantID = "public-ack-ordinary-write-batch-stable-image"
		mut.ObservedVariantID = mut.ExpectedVariantID
		mut.ExpectedReplayWindow = ""
		mut.ObservedReplayWindow = ""
		mut.WritebackVariant = "all_dirty_bytes"
		checkViolation(t, mut, "variant-id-writeback-mismatch", false, false)
	})

	// Negative control 40: substituting sync-file:command.wal for sync-file:index.db
	// inside before/after-index-data-sync after a pre-meta publication-seal write
	// classifies as index:invalid and must NOT clear the publication-seal fence.
	t.Run("negative_control_non_index_sync_target_does_not_clear_seal_fence", func(t *testing.T) {
		mut := validAccepted
		mut.NegativeControl = false
		mut.CutPoint = "after-meta-sync"
		mut.DeclaredCutPoint = "after-meta-sync"
		mut.ExpectedCutID = "cut/neg-wal-target-in-idx-sync/after-meta-sync/000"
		mut.ObservedCutID = mut.ExpectedCutID
		mut.ExpectedReplayWindow = ""
		mut.ObservedReplayWindow = ""
		mut.ObservedEventCount = 1
		mut.Events = []string{
			"cut:before-dependency-file-sync:command-wal",
			"cut:after-dependency-file-sync:command-wal",
			"cut:before-publication-seal-write:publication-seal",
			"cut:after-publication-seal-write:publication-seal",
			"cut:before-index-data-sync:index",
			"sync-file:command.wal",
			"cut:after-index-data-sync:index",
			"cut:before-meta-write:meta",
			"cut:after-meta-write:meta",
			"cut:before-meta-sync:meta",
			"cut:after-meta-sync:meta",
		}
		checkViolation(t, mut, "protocol-fence-order-violation", true, false)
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
// bugs, protocol fence/slot/trace/contract violations, missing recovery statistics,
// unknown profiles, and invalid JSON wire inputs.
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
		goldenByName[v.Name] = decodeLeanScenarioResult(t, "golden "+v.Name, v.Expected)
	}

	evalReference := func(t *testing.T, vecName string, s Scenario) leanScenarioResult {
		t.Helper()
		if client != nil {
			raw, err := client.Call(crashProtocolDomain, "eval_scenario", scenarioToLeanInput(s))
			if err != nil {
				t.Fatalf("Lean eval_scenario error: %v", err)
			}
			return decodeLeanScenarioResult(t, "Lean eval_scenario "+vecName, raw)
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

	// 1. Production Scenario.Validate() mutants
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
			if *ref.Valid || ref.Invariant != mc.wantInv {
				t.Fatalf("reference did not reject %q with %q: got %+v", mc.caseName, mc.wantInv, ref)
			}
			if (realErr == nil) != *ref.Valid || realInv != ref.Invariant {
				t.Fatalf("real Scenario.Validate() disagreed with reference: Go=(valid=%t inv=%q) Ref=%+v",
					realErr == nil, realInv, ref)
			}
			mutErr := validateScenarioWithBug(s, mc.bugMode)
			mutInv := goScenarioInvariant(mutErr)
			if (mutErr == nil) == *ref.Valid && mutInv == ref.Invariant {
				t.Fatalf("mutation control %q was NOT caught (mutant matched reference %+v)", mc.name, ref)
			}
		})
	}

	// 2. Required recovery stat extraction fail-closed controls (runs in both live & zero-Lean modes)
	t.Run("required_recovery_stats_fail_closed", func(t *testing.T) {
		completeStats := map[string]string{
			"treedb.profile.resolved":                 "command_wal_durable",
			"treedb.commit_seq":                       "5",
			"treedb.applied_command_lsn":              "3",
			"treedb.durable_root.selected_slot":       "0",
			"treedb.durable_root.commit_seq":          "5",
			"treedb.durable_root.durable_seq":         "5",
			"treedb.durable_root.freelist.generation": "10",
			"treedb.durable_root.manifest.entries":    "1",
			"treedb.durable_root.slot0.commit_seq":    "5",
			"treedb.durable_root.slot1.commit_seq":    "0",
			"treedb.command_wal.durable_wal_lsn":      "0",
		}
		if _, err := extractObservedRecovery("command_wal_durable", observedRecoveryTrace{Rejected: boolPtr(false), CommitSeq: uint64Ptr(5), AppliedLSN: uint64Ptr(3), Stats: completeStats}); err != nil {
			t.Fatalf("explicit zero stats should succeed, got: %v", err)
		}
		// Missing required top-level fields must fail closed (distinguished from explicit 0/false).
		if _, err := extractObservedRecovery("command_wal_durable", observedRecoveryTrace{CommitSeq: uint64Ptr(5), AppliedLSN: uint64Ptr(3), Stats: completeStats}); err == nil {
			t.Fatal("expected error when recovery trace omits rejected")
		}
		if _, err := extractObservedRecovery("command_wal_durable", observedRecoveryTrace{Rejected: boolPtr(false), AppliedLSN: uint64Ptr(3), Stats: completeStats}); err == nil {
			t.Fatal("expected error when recovery trace omits commit_seq")
		}
		if _, err := extractObservedRecovery("command_wal_durable", observedRecoveryTrace{Rejected: boolPtr(false), CommitSeq: uint64Ptr(5), Stats: completeStats}); err == nil {
			t.Fatal("expected error when recovery trace omits applied_lsn")
		}
		// Missing required stat must fail closed.
		missingStat := make(map[string]string, len(completeStats))
		for k, v := range completeStats {
			if k != "treedb.command_wal.durable_wal_lsn" {
				missingStat[k] = v
			}
		}
		if _, err := extractObservedRecovery("command_wal_durable", observedRecoveryTrace{Rejected: boolPtr(false), CommitSeq: uint64Ptr(5), AppliedLSN: uint64Ptr(3), Stats: missingStat}); err == nil {
			t.Fatal("expected error when treedb.command_wal.durable_wal_lsn is missing")
		}
		// Empty required stat must fail closed.
		emptyStat := make(map[string]string, len(completeStats))
		for k, v := range completeStats {
			emptyStat[k] = v
		}
		emptyStat["treedb.durable_root.selected_slot"] = ""
		if _, err := extractObservedRecovery("command_wal_durable", observedRecoveryTrace{Rejected: boolPtr(false), CommitSeq: uint64Ptr(5), AppliedLSN: uint64Ptr(3), Stats: emptyStat}); err == nil {
			t.Fatal("expected error when treedb.durable_root.selected_slot is empty")
		}
		// Inconsistent treedb.profile.resolved must fail closed.
		badProfileStats := make(map[string]string, len(completeStats))
		for k, v := range completeStats {
			badProfileStats[k] = v
		}
		badProfileStats["treedb.profile.resolved"] = "no_wal_fast"
		if _, err := extractObservedRecovery("command_wal_durable", observedRecoveryTrace{Rejected: boolPtr(false), CommitSeq: uint64Ptr(5), AppliedLSN: uint64Ptr(3), Stats: badProfileStats}); err == nil {
			t.Fatal("expected error when treedb.profile.resolved disagrees with witness profile")
		}
		// Inconsistent treedb.commit_seq must fail closed.
		if _, err := extractObservedRecovery("command_wal_durable", observedRecoveryTrace{Rejected: boolPtr(false), CommitSeq: uint64Ptr(6), AppliedLSN: uint64Ptr(3), Stats: completeStats}); err == nil {
			t.Fatal("expected error when treedb.commit_seq disagrees with top-level commit_seq")
		}
		// Inconsistent treedb.applied_command_lsn must fail closed.
		if _, err := extractObservedRecovery("command_wal_durable", observedRecoveryTrace{Rejected: boolPtr(false), CommitSeq: uint64Ptr(5), AppliedLSN: uint64Ptr(2), Stats: completeStats}); err == nil {
			t.Fatal("expected error when treedb.applied_command_lsn disagrees with top-level applied_lsn")
		}
		// Contradictory accepted recovery with non-empty error text must fail closed.
		if _, err := extractObservedRecovery("command_wal_durable", observedRecoveryTrace{Rejected: boolPtr(false), Error: "unexpected error", CommitSeq: uint64Ptr(5), AppliedLSN: uint64Ptr(3), Stats: completeStats}); err == nil {
			t.Fatal("expected error when accepted recovery has non-empty error text")
		}
		// Contradictory rejected recovery with empty error text must fail closed.
		if _, err := extractObservedRecovery("command_wal_durable", observedRecoveryTrace{Rejected: boolPtr(true), CommitSeq: uint64Ptr(0), AppliedLSN: uint64Ptr(0), ErrorType: "*errors.joinError", Error: ""}); err == nil {
			t.Fatal("expected error when rejected recovery has empty error text")
		}
		// Contradictory rejected recovery with non-empty stats must fail closed.
		if _, err := extractObservedRecovery("command_wal_durable", observedRecoveryTrace{Rejected: boolPtr(true), CommitSeq: uint64Ptr(0), AppliedLSN: uint64Ptr(0), ErrorType: "*errors.joinError", Error: "missing rid", Stats: completeStats}); err == nil {
			t.Fatal("expected error when rejected recovery has non-empty stats")
		}
		// Valid rejected recovery with explicit 0/true, error text, and empty stats succeeds.
		if _, err := extractObservedRecovery("command_wal_durable", observedRecoveryTrace{Rejected: boolPtr(true), CommitSeq: uint64Ptr(0), AppliedLSN: uint64Ptr(0), ErrorType: "*errors.joinError", Error: "missing required value-log rid"}); err != nil {
			t.Fatalf("valid rejected recovery should succeed, got: %v", err)
		}
	})

	// 2b. WAL container name validation & distinct witness ID enforcement (runs in both live & zero-Lean modes)
	t.Run("wal_container_and_distinct_witness_id_validation", func(t *testing.T) {
		if fixed, err := parseWALContainerMode("wal_container", "fixed"); err != nil || !fixed {
			t.Fatalf("expected fixed -> (true, nil), got (%t, %v)", fixed, err)
		}
		if fixed, err := parseWALContainerMode("wal_container", "stream"); err != nil || fixed {
			t.Fatalf("expected stream -> (false, nil), got (%t, %v)", fixed, err)
		}
		if _, err := parseWALContainerMode("wal_container", "fixd"); err == nil {
			t.Fatal("expected typo 'fixd' to fail parseWALContainerMode")
		}
		if _, err := parseWALContainerMode("wal_container", ""); err == nil {
			t.Fatal("expected empty wal_container to fail parseWALContainerMode")
		}
		if err := validateDistinctWitnessIDs("test", []witnessContractCase{{ID: "w1"}, {ID: "w1"}}); err == nil {
			t.Fatal("expected duplicate witness ID to fail validateDistinctWitnessIDs")
		}
		if err := validateDistinctWitnessIDs("test", []witnessContractCase{{ID: ""}}); err == nil {
			t.Fatal("expected empty witness ID to fail validateDistinctWitnessIDs")
		}
	})

	// 2c. Replay seed & presence-aware verdict decoder controls (runs in both live & zero-Lean modes)
	t.Run("seed_and_verdict_decoder_fail_closed", func(t *testing.T) {
		highSeed := uint64(15947516725309267809) // > math.MaxInt64
		if err := verifyObservedSeed(witnessContractCase{Seed: &highSeed}, observedOperationTrace{Seed: strPtr("15947516725309267809")}); err != nil {
			t.Fatalf("matching uint64 seed should succeed, got: %v", err)
		}
		if err := verifyObservedSeed(witnessContractCase{}, observedOperationTrace{Seed: strPtr("3674")}); err == nil {
			t.Fatal("expected missing contract seed to fail closed")
		}
		if err := verifyObservedSeed(witnessContractCase{Seed: uint64Ptr(3674)}, observedOperationTrace{}); err == nil {
			t.Fatal("expected missing trace seed to fail closed")
		}
		if err := verifyObservedSeed(witnessContractCase{Seed: uint64Ptr(3674)}, observedOperationTrace{Seed: strPtr("not-a-uint64")}); err == nil {
			t.Fatal("expected non-uint64 trace seed to fail closed")
		}
		if err := verifyObservedSeed(witnessContractCase{Seed: uint64Ptr(3674)}, observedOperationTrace{Seed: strPtr("3675")}); err == nil {
			t.Fatal("expected mismatched trace seed to fail closed")
		}

		// Explicit false / 0 verdicts succeed; missing fields fail closed.
		if _, err := parseLeanScenarioResult([]byte(`{"valid":false,"invariant":"x","detail":""}`)); err != nil {
			t.Fatalf("explicit valid=false scenario result should succeed, got: %v", err)
		}
		if _, err := parseLeanScenarioResult([]byte(`{"invariant":"x","detail":""}`)); err == nil {
			t.Fatal("expected missing 'valid' in scenario result to fail closed")
		}
		if _, err := parseLeanObservedEvidenceResult([]byte(`{"valid":false,"selected_slot_ok":false,"fence_order_ok":false,"rounds_checked":0}`)); err != nil {
			t.Fatalf("explicit false/0 observed evidence result should succeed, got: %v", err)
		}
		for _, missing := range []struct {
			name string
			raw  string
		}{
			{"missing_valid", `{"selected_slot_ok":true,"fence_order_ok":true,"rounds_checked":1}`},
			{"missing_selected_slot_ok", `{"valid":true,"fence_order_ok":true,"rounds_checked":1}`},
			{"missing_fence_order_ok", `{"valid":true,"selected_slot_ok":true,"rounds_checked":1}`},
			{"missing_rounds_checked", `{"valid":true,"selected_slot_ok":true,"fence_order_ok":true}`},
		} {
			if _, err := parseLeanObservedEvidenceResult([]byte(missing.raw)); err == nil {
				t.Fatalf("expected %s in observed evidence result to fail closed", missing.name)
			}
		}
	})

	if client == nil {
		return
	}

	// 3. Observed-evidence negative controls against live Lean
	fixtures := builtInWitnessFixtures()
	runObservedNegativeControls(t, client, fixtures[0].input, fixtures[3].input)

	// 4. Strict Lean JSON wire-bounds, unknown-profile, and type-validation negative controls.
	//    Each case asserts a genuine field-specific Lean oracle validation error (not a
	//    transport/closed-client error), followed by a valid call on the SAME client.
	malformedCases := []struct {
		name          string
		op            string
		rawJSON       string
		wantErrSubstr string
	}{
		{
			name:          "scenario_uint64_overflow",
			op:            "eval_scenario",
			rawJSON:       `{"reopen_attempted":true,"latest_sealed_sequence":18446744073709551616}`,
			wantErrSubstr: "field 'latest_sealed_sequence' out of range",
		},
		{
			name:          "scenario_negative_uint64",
			op:            "eval_scenario",
			rawJSON:       `{"reopen_attempted":true,"selected_sequence":-1}`,
			wantErrSubstr: "field 'selected_sequence' must be a uint64 integer",
		},
		{
			name:          "scenario_wrong_bool_type",
			op:            "eval_scenario",
			rawJSON:       `{"reopen_attempted":"true"}`,
			wantErrSubstr: "field 'reopen_attempted' must be a boolean",
		},
		{
			name:          "scenario_live_pages_uint64_overflow",
			op:            "eval_scenario",
			rawJSON:       `{"reopen_attempted":true,"generations":[{"sequence":1,"recoverable":true,"live_pages":[18446744073709551616]}]}`,
			wantErrSubstr: "field 'live_pages' out of range",
		},
		{
			name:          "scenario_non_object_payload",
			op:            "eval_scenario",
			rawJSON:       `123`,
			wantErrSubstr: "eval_scenario payload must be a JSON object",
		},
		{
			name:          "evidence_unknown_misspelled_profile",
			op:            "check_observed_evidence",
			rawJSON:       `{"profile":"command_wal_durabl","writeback_variant":"stable_bytes_only","cut_point":"after-meta-sync","expected_outcome":"accepted:stable-root","events":[],"expected_recovery":{"rejected":false},"recovery":{"rejected":false}}`,
			wantErrSubstr: "unknown profile: command_wal_durabl",
		},
		{
			name:          "evidence_recovery_uint64_overflow",
			op:            "check_observed_evidence",
			rawJSON:       `{"profile":"no_wal_fast","writeback_variant":"stable_bytes_only","cut_point":"after-meta-sync","expected_outcome":"accepted:stable-root","events":[],"expected_recovery":{"rejected":false},"recovery":{"rejected":false,"commit_seq":18446744073709551616}}`,
			wantErrSubstr: "field 'commit_seq' out of range",
		},
		{
			name:          "evidence_wrong_bool_type",
			op:            "check_observed_evidence",
			rawJSON:       `{"profile":"no_wal_fast","writeback_variant":"stable_bytes_only","cut_point":"after-meta-sync","expected_outcome":"accepted:stable-root","negative_control":"yes","events":[],"expected_recovery":{"rejected":false},"recovery":{"rejected":false}}`,
			wantErrSubstr: "field 'negative_control' must be a boolean",
		},
		{
			name:          "evidence_non_object_recovery",
			op:            "check_observed_evidence",
			rawJSON:       `{"profile":"no_wal_fast","writeback_variant":"stable_bytes_only","cut_point":"after-meta-sync","expected_outcome":"accepted:stable-root","events":[],"expected_recovery":{"rejected":false},"recovery":123}`,
			wantErrSubstr: "recovery must be a JSON object",
		},
		{
			name:          "crash_cut_missing_gen_in_live_pages",
			op:            "eval_crash_cut",
			rawJSON:       `{"writeback_variant":"old-page-reuse","stable_resources":[1],"stable_slot_a":{"slot_id":0,"valid":true,"commit_seq":1,"durable_seq":1,"applied_command_lsn":1},"stable_slot_b":{"slot_id":1,"valid":false,"commit_seq":0,"durable_seq":0,"applied_command_lsn":0},"dirty_slot_a":{"slot_id":0,"valid":true,"commit_seq":1,"durable_seq":1,"applied_command_lsn":1},"dirty_slot_b":{"slot_id":1,"valid":false,"commit_seq":0,"durable_seq":0,"applied_command_lsn":0},"live_pages_by_gen":[{"pages":[9]}],"reused_pages":[9]}`,
			wantErrSubstr: "missing required field 'gen' in live_pages_by_gen entry",
		},
		{
			name:          "crash_cut_ambiguous_target_slot",
			op:            "eval_crash_cut",
			rawJSON:       `{"writeback_variant":"target-meta-only","stable_resources":[1,2,3],"stable_slot_a":{"slot_id":0,"valid":true,"commit_seq":1,"durable_seq":1,"applied_command_lsn":1},"stable_slot_b":{"slot_id":1,"valid":false,"commit_seq":0,"durable_seq":0,"applied_command_lsn":0},"dirty_slot_a":{"slot_id":0,"valid":true,"commit_seq":3,"durable_seq":3,"applied_command_lsn":3},"dirty_slot_b":{"slot_id":1,"valid":true,"commit_seq":2,"durable_seq":2,"applied_command_lsn":2}}`,
			wantErrSubstr: "ambiguous target_slot",
		},
		{
			name:          "crash_cut_valid_capsule_durable_seq_zero",
			op:            "eval_crash_cut",
			rawJSON:       `{"writeback_variant":"synced-only","stable_resources":[5],"stable_slot_a":{"slot_id":0,"valid":true,"commit_seq":5,"durable_seq":0,"applied_command_lsn":3},"stable_slot_b":{"slot_id":1,"valid":false,"commit_seq":0,"durable_seq":0,"applied_command_lsn":0},"dirty_slot_a":{"slot_id":0,"valid":true,"commit_seq":5,"durable_seq":0,"applied_command_lsn":3},"dirty_slot_b":{"slot_id":1,"valid":false,"commit_seq":0,"durable_seq":0,"applied_command_lsn":0}}`,
			wantErrSubstr: "must satisfy 1 <= durable_seq <= commit_seq",
		},
		{
			name:          "crash_cut_valid_capsule_durable_seq_above_commit_seq",
			op:            "eval_crash_cut",
			rawJSON:       `{"writeback_variant":"synced-only","stable_resources":[5],"stable_slot_a":{"slot_id":0,"valid":true,"commit_seq":5,"durable_seq":6,"applied_command_lsn":3},"stable_slot_b":{"slot_id":1,"valid":false,"commit_seq":0,"durable_seq":0,"applied_command_lsn":0},"dirty_slot_a":{"slot_id":0,"valid":true,"commit_seq":5,"durable_seq":6,"applied_command_lsn":3},"dirty_slot_b":{"slot_id":1,"valid":false,"commit_seq":0,"durable_seq":0,"applied_command_lsn":0}}`,
			wantErrSubstr: "must satisfy 1 <= durable_seq <= commit_seq",
		},
		{
			name:          "crash_cut_slot_id_out_of_range",
			op:            "eval_crash_cut",
			rawJSON:       `{"writeback_variant":"synced-only","stable_resources":[1],"stable_slot_a":{"slot_id":99,"valid":true,"commit_seq":1,"durable_seq":1,"applied_command_lsn":1},"stable_slot_b":{"slot_id":1,"valid":false,"commit_seq":0,"durable_seq":0,"applied_command_lsn":0},"dirty_slot_a":{"slot_id":0,"valid":true,"commit_seq":1,"durable_seq":1,"applied_command_lsn":1},"dirty_slot_b":{"slot_id":1,"valid":false,"commit_seq":0,"durable_seq":0,"applied_command_lsn":0}}`,
			wantErrSubstr: "stable_slot_a: field 'slot_id' must be 0 for physical slot position, got 99",
		},
		{
			name:          "crash_cut_slot_a_mismatched_slot_id_1",
			op:            "eval_crash_cut",
			rawJSON:       `{"writeback_variant":"synced-only","stable_resources":[1],"stable_slot_a":{"slot_id":1,"valid":true,"commit_seq":1,"durable_seq":1,"applied_command_lsn":1},"stable_slot_b":{"slot_id":1,"valid":false,"commit_seq":0,"durable_seq":0,"applied_command_lsn":0},"dirty_slot_a":{"slot_id":0,"valid":true,"commit_seq":1,"durable_seq":1,"applied_command_lsn":1},"dirty_slot_b":{"slot_id":1,"valid":false,"commit_seq":0,"durable_seq":0,"applied_command_lsn":0}}`,
			wantErrSubstr: "stable_slot_a: field 'slot_id' must be 0 for physical slot position, got 1",
		},
		{
			name:          "crash_cut_slot_b_mismatched_slot_id_0",
			op:            "eval_crash_cut",
			rawJSON:       `{"writeback_variant":"synced-only","stable_resources":[1],"stable_slot_a":{"slot_id":0,"valid":true,"commit_seq":1,"durable_seq":1,"applied_command_lsn":1},"stable_slot_b":{"slot_id":0,"valid":false,"commit_seq":0,"durable_seq":0,"applied_command_lsn":0},"dirty_slot_a":{"slot_id":0,"valid":true,"commit_seq":1,"durable_seq":1,"applied_command_lsn":1},"dirty_slot_b":{"slot_id":1,"valid":false,"commit_seq":0,"durable_seq":0,"applied_command_lsn":0}}`,
			wantErrSubstr: "stable_slot_b: field 'slot_id' must be 1 for physical slot position, got 0",
		},
	}
	for _, tc := range malformedCases {
		t.Run("wire_reject_"+tc.name, func(t *testing.T) {
			_, err := client.CallRaw(crashProtocolDomain, tc.op, json.RawMessage(tc.rawJSON))
			if err == nil {
				t.Fatalf("expected Lean %s to reject malformed wire input %s, but call succeeded", tc.op, tc.rawJSON)
			}
			wantPrefix := fmt.Sprintf("lean oracle error (domain=%s op=%s): ", crashProtocolDomain, tc.op)
			if !strings.Contains(err.Error(), wantPrefix) {
				t.Fatalf("expected genuine Lean oracle validation error with prefix %q, got: %v", wantPrefix, err)
			}
			if !strings.Contains(err.Error(), tc.wantErrSubstr) {
				t.Fatalf("expected Lean oracle error containing %q, got: %v", tc.wantErrSubstr, err)
			}
		})
	}

	// Prove the persistent oracle client stayed alive and healthy after all malformed calls.
	t.Run("persistent_oracle_healthy_after_wire_rejections", func(t *testing.T) {
		raw, err := client.Call(crashProtocolDomain, "eval_scenario", scenarioToLeanInput(exhaustiveScenarioCases()[0].scenario))
		if err != nil {
			t.Fatalf("follow-up valid request on same oracle client failed: %v", err)
		}
		res := decodeLeanScenarioResult(t, "persistent_oracle_healthy_after_wire_rejections", raw)
		if !*res.Valid {
			t.Fatalf("expected follow-up valid scenario to pass, got %+v", res)
		}
	})
}
