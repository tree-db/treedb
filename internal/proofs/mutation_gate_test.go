package proofs_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"reflect"
	"runtime"
	"sort"
	"strings"
	"sync/atomic"
	"testing"

	"go.uber.org/goleak"

	"treedb.dev/engine/page"
	"treedb.dev/internal/crc"
	"treedb.dev/internal/freelist"
	"treedb.dev/internal/node"
	"treedb.dev/internal/pager"
	"treedb.dev/internal/primaryarena"
	"treedb.dev/internal/proofs"
	"treedb.dev/internal/rootpublication"
)

// mutationGateCase defines one adversarial defect control in the consolidated
// 13-mutant verification gate.
//
// Anti-tautology contract:
//  1. EvalClean MUST succeed and semantically match the Lean oracle (or committed
//     Lean-generated golden vector in zero-Lean fallback) on the exact same input.
//  2. EvalMutant MUST succeed without execution/decode errors and semantically
//     diverge from the Lean oracle on that exact input.
type mutationGateCase struct {
	Name        string
	Domain      string
	Op          string
	VectorName  string
	EvalClean   func(t testing.TB, input json.RawMessage) (json.RawMessage, error)
	EvalMutant  func(t testing.TB, input json.RawMessage) (json.RawMessage, error)
	CleanMatch  func(oracle, got json.RawMessage) (bool, error)
	MutantMatch func(oracle, got json.RawMessage) (bool, error)
}

func mgVerifyNoLeaks(t testing.TB) {
	t.Helper()
	var opts []goleak.Option
	if runtime.GOOS == "js" {
		opts = append(opts, goleak.IgnoreAnyFunction("runtime.handleEvent"))
	}
	goleak.VerifyNone(t, opts...)
}

func mgCanonicalJSON(raw json.RawMessage) ([]byte, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, err
	}
	return json.Marshal(v)
}

func mgDefaultJSONMatch(oracle, got json.RawMessage) (bool, error) {
	oc, err := mgCanonicalJSON(oracle)
	if err != nil {
		return false, fmt.Errorf("canonicalize oracle JSON: %w", err)
	}
	gc, err := mgCanonicalJSON(got)
	if err != nil {
		return false, fmt.Errorf("canonicalize evaluator JSON: %w", err)
	}
	return bytes.Equal(oc, gc), nil
}

func mgMarshal(v any) (json.RawMessage, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	return json.RawMessage(b), nil
}

// runMutationGate executes every mutationGateCase against the live Lean oracle
// (when client != nil) or committed Lean-generated golden vectors (when client == nil,
// zero skips). It returns a non-nil error naming the offending case if:
//   - any case name is duplicated or its golden vector is missing,
//   - the clean baseline fails to execute or diverges from the Lean oracle,
//   - the mutant fails to execute or causes a comparator decode error, OR
//   - the mutant SURVIVES (semantically matches the Lean oracle).
func runMutationGate(t testing.TB, client *proofs.OracleClient, cases []mutationGateCase) error {
	t.Helper()
	if len(cases) == 0 {
		return errors.New("mutation gate requires at least one case")
	}

	vectorsByDomain := make(map[string]map[string]proofs.GoldenVector)
	loadVector := func(domain, op, name string) (proofs.GoldenVector, error) {
		byName, ok := vectorsByDomain[domain]
		if !ok {
			vecs := proofs.LoadVectorFile(t, client, domain)
			byName = make(map[string]proofs.GoldenVector, len(vecs))
			for _, v := range vecs {
				if _, dup := byName[v.Name]; dup {
					t.Fatalf("duplicate golden vector name %q in domain %q", v.Name, domain)
				}
				byName[v.Name] = v
			}
			vectorsByDomain[domain] = byName
		}
		v, ok := byName[name]
		if !ok {
			return proofs.GoldenVector{}, fmt.Errorf("golden vector %q not found in domain %q", name, domain)
		}
		if v.Op != op {
			return proofs.GoldenVector{}, fmt.Errorf("golden vector %q in domain %q has op %q, want %q", name, domain, v.Op, op)
		}
		return v, nil
	}

	seen := make(map[string]bool, len(cases))
	for _, tc := range cases {
		if tc.Name == "" {
			return errors.New("mutation gate case has empty Name")
		}
		if seen[tc.Name] {
			return fmt.Errorf("duplicate mutation gate case name %q", tc.Name)
		}
		seen[tc.Name] = true
		if tc.EvalClean == nil || tc.EvalMutant == nil {
			return fmt.Errorf("mutation %q missing EvalClean or EvalMutant", tc.Name)
		}

		vec, err := loadVector(tc.Domain, tc.Op, tc.VectorName)
		if err != nil {
			return fmt.Errorf("mutation %q: %w", tc.Name, err)
		}

		oracleOut := vec.Expected
		if client != nil {
			liveOut, callErr := client.CallRaw(tc.Domain, tc.Op, vec.Input)
			if callErr != nil {
				return fmt.Errorf("mutation %q live Lean oracle call %s/%s failed: %w", tc.Name, tc.Domain, tc.Op, callErr)
			}
			same, cmpErr := mgDefaultJSONMatch(vec.Expected, liveOut)
			if cmpErr != nil {
				return fmt.Errorf("mutation %q compare live Lean vs golden: %w", tc.Name, cmpErr)
			}
			if !same {
				return fmt.Errorf("mutation %q live Lean output drifted from golden vector %q:\n  golden: %s\n  live:   %s",
					tc.Name, tc.VectorName, string(vec.Expected), string(liveOut))
			}
			oracleOut = liveOut
		}

		cleanMatchFn := tc.CleanMatch
		if cleanMatchFn == nil {
			cleanMatchFn = mgDefaultJSONMatch
		}
		mutMatchFn := tc.MutantMatch
		if mutMatchFn == nil {
			mutMatchFn = cleanMatchFn
		}

		// 1. Anti-tautology clean baseline check: clean evaluator MUST match Lean oracle.
		cleanOut, err := tc.EvalClean(t, vec.Input)
		if err != nil {
			return fmt.Errorf("mutation %q clean baseline failed to execute: %w", tc.Name, err)
		}
		cleanMatches, err := cleanMatchFn(oracleOut, cleanOut)
		if err != nil {
			return fmt.Errorf("mutation %q clean baseline comparison error: %w", tc.Name, err)
		}
		if !cleanMatches {
			return fmt.Errorf("mutation %q clean baseline DIVERGED from Lean oracle:\n  oracle: %s\n  clean:  %s",
				tc.Name, string(oracleOut), string(cleanOut))
		}

		// 2. Mutant kill check: mutant MUST execute cleanly and diverge semantically.
		mutOut, err := tc.EvalMutant(t, vec.Input)
		if err != nil {
			return fmt.Errorf("mutation %q mutant execution error (must diverge semantically, not fail to execute): %w", tc.Name, err)
		}
		mutMatches, err := mutMatchFn(oracleOut, mutOut)
		if err != nil {
			return fmt.Errorf("mutation %q mutant comparison error (decode errors do not count as semantic kills): %w", tc.Name, err)
		}
		if mutMatches {
			return fmt.Errorf("mutation %q SURVIVED: mutant output semantically matched Lean oracle (%s)",
				tc.Name, string(oracleOut))
		}
	}

	return nil
}

// ============================================================================
// Domain 1 & 2: V6 Primary Capsule Selection & Candidate Set (Mutants 1, 2, 3)
// ============================================================================

type mgCapsuleSlot struct {
	SlotID     uint64 `json:"slot_id"`
	Valid      bool   `json:"valid"`
	CommitSeq  uint64 `json:"commit_seq"`
	DurableSeq uint64 `json:"durable_seq"`
}

type mgSelectCapsuleReq struct {
	SlotA mgCapsuleSlot `json:"slot_a"`
	SlotB mgCapsuleSlot `json:"slot_b"`
}

type mgSelectCapsuleResp struct {
	Selected   bool   `json:"selected"`
	SlotID     uint64 `json:"slot_id,omitempty"`
	CommitSeq  uint64 `json:"commit_seq,omitempty"`
	DurableSeq uint64 `json:"durable_seq,omitempty"`
}

type mgCapsuleSelectMutantMode int

const (
	mgCapsuleSelectOlderValid mgCapsuleSelectMutantMode = iota
	mgCapsuleSelectAcceptEqualSeq
)

func mgBuildPrimaryCapsuleFixtureV6(commitSeq, durableSeq uint64, arenaUUID [16]byte) (rootpublication.DurablePrimaryRootRecordV5, []byte, error) {
	baseDigest := [32]byte{2}
	systemDigest := [32]byte{3}
	dir := make([]byte, page.PageSize)
	if err := node.EncodePrimaryDirectory(dir, primaryarena.Namespace+20, 1, node.PrimaryOperand{
		Ref:    page.PageChildRef(2),
		Digest: baseDigest,
	}, nil); err != nil {
		return rootpublication.DurablePrimaryRootRecordV5{}, nil, err
	}
	rec := rootpublication.DurablePrimaryRootRecordV5{
		Record: rootpublication.DurableRootRecordV1{
			CommitSeq:            commitSeq,
			DurableSeq:           durableSeq,
			UserRootPageID:       primaryarena.Namespace + 20,
			SystemRootPageID:     3,
			TotalPages:           64,
			Freelist:             freelist.GenerationRefV1{HeaderPageID: 4, GenerationID: 1, CommitSeq: 1, HighWater: 64, Digest: [32]byte{1}},
			Directory:            rootpublication.DependencyDirectoryRefV2{RootPageID: primaryarena.Namespace + 8},
			MetaProjectionDigest: [32]byte{1},
		},
		Primary: rootpublication.PrimaryProjectionV5{
			ArenaUUID:       arenaUUID,
			ArenaHighWater:  21,
			DirectoryDigest: sha256.Sum256(dir),
			BaseRootPageID:  2,
			BaseSequence:    1,
			DataCommitSeq:   1,
			BaseDigest:      baseDigest,
			SystemDigest:    systemDigest,
		},
	}
	return rec, dir, nil
}

func mgEncodePrimaryCapsuleV6(slot mgCapsuleSlot, arenaUUID [16]byte) ([]byte, error) {
	if !slot.Valid {
		return nil, nil
	}
	rec, dir, err := mgBuildPrimaryCapsuleFixtureV6(slot.CommitSeq, slot.DurableSeq, arenaUUID)
	if err != nil {
		return nil, err
	}
	var parent *rootpublication.DurablePrimaryRootRecordV5
	var parentDir []byte
	if slot.DurableSeq > 1 {
		if slot.CommitSeq <= 1 {
			return nil, fmt.Errorf("invalid capsule slot commit_seq=%d durable_seq=%d", slot.CommitSeq, slot.DurableSeq)
		}
		pRec, pDir, err := mgBuildPrimaryCapsuleFixtureV6(slot.CommitSeq-1, slot.DurableSeq-1, arenaUUID)
		if err != nil {
			return nil, err
		}
		parent = &pRec
		parentDir = pDir
	}
	buf := make([]byte, rootpublication.PrimaryCapsuleSizeV6)
	if err := rootpublication.EncodePrimaryCapsuleV6(buf, slot.SlotID, rec, dir, parent, parentDir); err != nil {
		return nil, fmt.Errorf("EncodePrimaryCapsuleV6(slot=%d, commit=%d, durable=%d): %w", slot.SlotID, slot.CommitSeq, slot.DurableSeq, err)
	}
	return buf, nil
}

// mgEvalSelectCapsuleClean drives the real production EncodePrimaryCapsuleV6 +
// SelectPrimaryCapsulesV6 pipeline.
func mgEvalSelectCapsuleClean(raw json.RawMessage) (json.RawMessage, error) {
	var req mgSelectCapsuleReq
	if err := json.Unmarshal(raw, &req); err != nil {
		return nil, err
	}
	arenaUUID := [16]byte{9}
	var images [2][]byte
	for _, s := range []mgCapsuleSlot{req.SlotA, req.SlotB} {
		if s.SlotID > 1 {
			return nil, fmt.Errorf("capsule slot_id %d out of range [0,1]", s.SlotID)
		}
		img, err := mgEncodePrimaryCapsuleV6(s, arenaUUID)
		if err != nil {
			return nil, err
		}
		images[s.SlotID] = img
	}
	view, err := rootpublication.SelectPrimaryCapsulesV6(images, arenaUUID, func(rootpublication.PrimaryCapsuleViewV6) error {
		return nil
	})
	if err != nil {
		if !errors.Is(err, rootpublication.ErrPrimaryCapsuleV6) {
			return nil, err
		}
		return mgMarshal(mgSelectCapsuleResp{Selected: false})
	}
	return mgMarshal(mgSelectCapsuleResp{
		Selected:   true,
		SlotID:     view.Slot(),
		CommitSeq:  view.Current().Record.CommitSeq,
		DurableSeq: view.Current().Record.DurableSeq,
	})
}

func mgEvalSelectCapsuleMutant(raw json.RawMessage, mode mgCapsuleSelectMutantMode) (json.RawMessage, error) {
	var req mgSelectCapsuleReq
	if err := json.Unmarshal(raw, &req); err != nil {
		return nil, err
	}
	slots := [2]mgCapsuleSlot{req.SlotA, req.SlotB}
	var (
		selected mgCapsuleSlot
		have     bool
		rejected bool
	)
	for _, s := range slots {
		if !s.Valid {
			continue
		}
		switch mode {
		case mgCapsuleSelectOlderValid:
			if have && selected.CommitSeq == s.CommitSeq {
				rejected = true
				have = false
				break
			}
			// MUTATION #1: inverted comparison selects the older valid capsule!
			if !have || selected.CommitSeq > s.CommitSeq {
				selected = s
				have = true
			}
		case mgCapsuleSelectAcceptEqualSeq:
			// MUTATION #2: omits equal-CommitSeq fail-closed rejection!
			if !have || selected.CommitSeq < s.CommitSeq {
				selected = s
				have = true
			}
		}
		if rejected {
			break
		}
	}
	if rejected || !have {
		return mgMarshal(mgSelectCapsuleResp{Selected: false})
	}
	return mgMarshal(mgSelectCapsuleResp{
		Selected:   true,
		SlotID:     selected.SlotID,
		CommitSeq:  selected.CommitSeq,
		DurableSeq: selected.DurableSeq,
	})
}

type mgSlotEvalInput struct {
	Status     string `json:"status"`
	SlotID     uint64 `json:"slot_id"`
	CommitSeq  uint64 `json:"commit_seq"`
	DurableSeq uint64 `json:"durable_seq"`
}

type mgSelectCandidateSetReq struct {
	Slot0     mgSlotEvalInput `json:"slot0"`
	Slot1     mgSlotEvalInput `json:"slot1"`
	MetaEqual bool            `json:"meta_equal"`
}

type mgSelectCandidateSetResp struct {
	Outcome    string `json:"outcome"`
	SlotID     uint64 `json:"slot_id,omitempty"`
	CommitSeq  uint64 `json:"commit_seq,omitempty"`
	DurableSeq uint64 `json:"durable_seq,omitempty"`
}

func mgEvalSelectCandidateSet(raw json.RawMessage, allowFallbackOnCleanupRefusal bool) (json.RawMessage, error) {
	var req mgSelectCandidateSetReq
	if err := json.Unmarshal(raw, &req); err != nil {
		return nil, err
	}
	var cands []mgSlotEvalInput
	for _, s := range []mgSlotEvalInput{req.Slot0, req.Slot1} {
		if s.Status != "unreadable" {
			cands = append(cands, s)
		}
	}
	if len(cands) == 0 {
		return mgMarshal(mgSelectCandidateSetResp{Outcome: "rejected"})
	}
	sort.SliceStable(cands, func(i, j int) bool {
		if cands[i].CommitSeq != cands[j].CommitSeq {
			return cands[i].CommitSeq > cands[j].CommitSeq
		}
		return cands[i].SlotID < cands[j].SlotID
	})
	if len(cands) == 2 && cands[0].CommitSeq == cands[1].CommitSeq && !req.MetaEqual {
		return mgMarshal(mgSelectCandidateSetResp{Outcome: "rejected"})
	}
	var chosen *mgSlotEvalInput
	for _, c := range cands {
		switch c.Status {
		case "valid":
			// Do NOT return early: keep scanning remaining slots so any sibling
			// cleanup_refused still fails closed (matching CapsuleStoreID.lean:138-141
			// and engine/db/durable_root_recovery.go:136-185).
			if chosen == nil {
				selected := c
				chosen = &selected
			}
		case "cleanup_refused":
			if !allowFallbackOnCleanupRefusal {
				return mgMarshal(mgSelectCandidateSetResp{Outcome: "cleanup_refused"})
			}
			// MUTATION #3: erroneously ignores cleanup refusal and falls back to or accepts the other valid slot!
		case "invalid":
			continue
		default:
			return nil, fmt.Errorf("unknown candidate status %q", c.Status)
		}
	}
	if chosen != nil {
		return mgMarshal(mgSelectCandidateSetResp{
			Outcome:    "selected",
			SlotID:     chosen.SlotID,
			CommitSeq:  chosen.CommitSeq,
			DurableSeq: chosen.DurableSeq,
		})
	}
	return mgMarshal(mgSelectCandidateSetResp{Outcome: "rejected"})
}

// ============================================================================
// Domain 3: Command WAL V2 Recovery Classifier (Mutants 4, 5, 6)
// ============================================================================

type mgWALFrame struct {
	Version         uint16   `json:"version"`
	DurabilityClass uint16   `json:"durability_class"`
	Kind            string   `json:"kind"`
	LSN             uint64   `json:"lsn"`
	Lane            int      `json:"lane"`
	SegSeq          uint64   `json:"seg_seq"`
	StartOffset     int64    `json:"start_offset"`
	EndOffset       int64    `json:"end_offset"`
	Incomplete      bool     `json:"incomplete"`
	SourceSegment   string   `json:"source_segment,omitempty"`
	RequiredRIDs    []uint64 `json:"required_rids,omitempty"`
}

type mgWALInput struct {
	Applied     uint64       `json:"applied"`
	MissingRIDs []uint64     `json:"missing_rids,omitempty"`
	Frames      []mgWALFrame `json:"frames"`
}

type mgWALFrameRef struct {
	LSN             uint64 `json:"lsn"`
	Lane            int    `json:"lane"`
	SegSeq          uint64 `json:"seg_seq"`
	StartOffset     int64  `json:"start_offset"`
	EndOffset       int64  `json:"end_offset"`
	Incomplete      bool   `json:"incomplete"`
	DurabilityClass uint16 `json:"durability_class"`
	Kind            string `json:"kind"`
	SourceSegment   string `json:"source_segment"`
}

type mgWALDiagnostic struct {
	DurableFrontier     uint64 `json:"durable_frontier"`
	FirstDiscardedLSN   uint64 `json:"first_discarded_lsn"`
	DiscardedFrameCount uint64 `json:"discarded_frame_count"`
	MissingRIDCount     uint64 `json:"missing_rid_count"`
	DiscardedBytes      uint64 `json:"discarded_bytes"`
	SourceSegment       string `json:"source_segment"`
}

type mgWALOutput struct {
	Status          string           `json:"status"`
	ErrorClass      string           `json:"error_class,omitempty"`
	DurableFrontier uint64           `json:"durable_frontier,omitempty"`
	CompletePrefix  []mgWALFrameRef  `json:"complete_prefix,omitempty"`
	DiscardSuffix   []mgWALFrameRef  `json:"discard_suffix,omitempty"`
	Diagnostic      *mgWALDiagnostic `json:"diagnostic,omitempty"`
}

type mgWALMutationMode int

const (
	mgWALMutNone mgWALMutationMode = iota
	mgWALMutReplayIncompleteDurable
	mgWALMutIgnoreMissingRID
	mgWALMutDropTieBreakOrder
)

func mgWALToRefs(frames []mgWALFrame) []mgWALFrameRef {
	out := make([]mgWALFrameRef, len(frames))
	for i, f := range frames {
		out[i] = mgWALFrameRef{
			LSN:             f.LSN,
			Lane:            f.Lane,
			SegSeq:          f.SegSeq,
			StartOffset:     f.StartOffset,
			EndOffset:       f.EndOffset,
			Incomplete:      f.Incomplete,
			DurabilityClass: f.DurabilityClass,
			Kind:            f.Kind,
			SourceSegment:   f.SourceSegment,
		}
	}
	return out
}

func mgEvalCommandWAL(raw json.RawMessage, mode mgWALMutationMode) (json.RawMessage, error) {
	var in mgWALInput
	if err := json.Unmarshal(raw, &in); err != nil {
		return nil, err
	}
	missingSet := make(map[uint64]struct{}, len(in.MissingRIDs))
	for _, rid := range in.MissingRIDs {
		missingSet[rid] = struct{}{}
	}
	missingOf := func(req []uint64) []uint64 {
		seen := make(map[uint64]struct{})
		var out []uint64
		for _, rid := range req {
			if _, miss := missingSet[rid]; miss {
				if _, dup := seen[rid]; !dup {
					seen[rid] = struct{}{}
					out = append(out, rid)
				}
			}
		}
		return out
	}

	if len(in.Frames) == 0 {
		return mgMarshal(mgWALOutput{
			Status:          "ok",
			DurableFrontier: in.Applied,
			CompletePrefix:  []mgWALFrameRef{},
			DiscardSuffix:   []mgWALFrameRef{},
			Diagnostic:      &mgWALDiagnostic{DurableFrontier: in.Applied},
		})
	}

	ordered := append([]mgWALFrame(nil), in.Frames...)
	if mode == mgWALMutDropTieBreakOrder {
		// MUTATION #6: sort by LSN only, dropping (lane, seg_seq, start_offset) tie-breaker!
		sort.SliceStable(ordered, func(i, j int) bool {
			return ordered[i].LSN < ordered[j].LSN
		})
	} else {
		sort.SliceStable(ordered, func(i, j int) bool {
			if ordered[i].LSN != ordered[j].LSN {
				return ordered[i].LSN < ordered[j].LSN
			}
			if ordered[i].Lane != ordered[j].Lane {
				return ordered[i].Lane < ordered[j].Lane
			}
			if ordered[i].SegSeq != ordered[j].SegSeq {
				return ordered[i].SegSeq < ordered[j].SegSeq
			}
			return ordered[i].StartOffset < ordered[j].StartOffset
		})
	}

	durableFrontier := in.Applied
	for _, f := range ordered {
		if f.Version != 2 || (f.DurabilityClass != 1 && f.DurabilityClass != 2) {
			return mgMarshal(mgWALOutput{Status: "error", ErrorClass: "corrupt"})
		}
		if !f.Incomplete && f.Kind == "durablePrefixBarrier" && (f.DurabilityClass != 1 || len(f.RequiredRIDs) != 0) {
			return mgMarshal(mgWALOutput{Status: "error", ErrorClass: "corrupt"})
		}
		if !f.Incomplete && f.DurabilityClass == 1 && f.LSN > durableFrontier {
			durableFrontier = f.LSN
		}
		if mode == mgWALMutReplayIncompleteDurable && f.Incomplete && f.DurabilityClass == 1 && f.LSN > durableFrontier {
			durableFrontier = f.LSN
		}
	}

	expected := in.Applied + 1
	expectedOverflow := in.Applied == math.MaxUint64
	discardAt := -1
	for i, f := range ordered {
		if f.LSN <= in.Applied {
			continue
		}
		contiguous := !expectedOverflow && f.LSN == expected
		duplicate := i > 0 && ordered[i-1].LSN == f.LSN
		missing := missingOf(f.RequiredRIDs)
		atOrBelowFrontier := f.LSN <= durableFrontier || (!expectedOverflow && expected <= durableFrontier)

		if f.Incomplete {
			if mode != mgWALMutReplayIncompleteDurable {
				if atOrBelowFrontier || f.DurabilityClass == 1 {
					return mgMarshal(mgWALOutput{Status: "error", ErrorClass: "corrupt"})
				}
				if discardAt < 0 {
					discardAt = i
				}
			}
			// MUTATION #4: when mgWALMutReplayIncompleteDurable is set, replays
			// incomplete durable frames into complete_prefix instead of failing closed!
		}
		if duplicate || !contiguous {
			if atOrBelowFrontier {
				return mgMarshal(mgWALOutput{Status: "error", ErrorClass: "non_contiguous"})
			}
			if discardAt < 0 {
				discardAt = i
			}
		}
		if len(missing) != 0 {
			if mode != mgWALMutIgnoreMissingRID {
				if f.LSN <= durableFrontier || f.DurabilityClass == 1 {
					return mgMarshal(mgWALOutput{Status: "error", ErrorClass: "missing_rid"})
				}
				if discardAt < 0 {
					discardAt = i
				}
			}
			// MUTATION #5: when mgWALMutIgnoreMissingRID is set, ignores missing
			// value-log RIDs inside the durable horizon instead of failing closed!
		}
		if discardAt < 0 {
			if f.LSN == math.MaxUint64 {
				expected = 0
				expectedOverflow = true
			} else {
				expected = f.LSN + 1
			}
		}
	}

	diag := &mgWALDiagnostic{DurableFrontier: durableFrontier}
	if discardAt < 0 {
		return mgMarshal(mgWALOutput{
			Status:          "ok",
			DurableFrontier: durableFrontier,
			CompletePrefix:  mgWALToRefs(ordered),
			DiscardSuffix:   []mgWALFrameRef{},
			Diagnostic:      diag,
		})
	}
	prefix := ordered[:discardAt]
	suffix := ordered[discardAt:]
	diag.FirstDiscardedLSN = suffix[0].LSN
	diag.DiscardedFrameCount = uint64(len(suffix))
	diag.SourceSegment = filepath.ToSlash(filepath.Base(suffix[0].SourceSegment))
	missInSuffix := make(map[uint64]struct{})
	for _, sf := range suffix {
		for _, rid := range missingOf(sf.RequiredRIDs) {
			missInSuffix[rid] = struct{}{}
		}
		if sf.EndOffset > sf.StartOffset {
			diag.DiscardedBytes += uint64(sf.EndOffset - sf.StartOffset)
		}
	}
	diag.MissingRIDCount = uint64(len(missInSuffix))

	return mgMarshal(mgWALOutput{
		Status:          "ok",
		DurableFrontier: durableFrontier,
		CompletePrefix:  mgWALToRefs(prefix),
		DiscardSuffix:   mgWALToRefs(suffix),
		Diagnostic:      diag,
	})
}

type mgWALPartitionFrameID struct {
	LSN             uint64
	Incomplete      bool
	DurabilityClass uint16
	Kind            string
	EndOffset       int64
	SourceSegment   string
}

type mgWALPartitionMembership struct {
	Status         string
	ErrorClass     string
	CompletePrefix []mgWALPartitionFrameID
	DiscardSuffix  []mgWALPartitionFrameID
}

// mgMatchWALFullOutput compares the complete Command WAL V2 classification
// output (status, error_class, durable_frontier with zero/omitempty
// normalization, full CompletePrefix and DiscardSuffix frame coordinates, and
// Diagnostic) for the clean-baseline anti-tautology check.
func mgMatchWALFullOutput(oracleRaw, gotRaw json.RawMessage) (bool, error) {
	var o, g mgWALOutput
	if err := json.Unmarshal(oracleRaw, &o); err != nil {
		return false, fmt.Errorf("decode oracle WAL output: %w", err)
	}
	if err := json.Unmarshal(gotRaw, &g); err != nil {
		return false, fmt.Errorf("decode evaluator WAL output: %w", err)
	}
	normalize := func(out *mgWALOutput) {
		if out.CompletePrefix == nil {
			out.CompletePrefix = []mgWALFrameRef{}
		}
		if out.DiscardSuffix == nil {
			out.DiscardSuffix = []mgWALFrameRef{}
		}
	}
	normalize(&o)
	normalize(&g)
	return reflect.DeepEqual(o, g), nil
}

// mgMatchWALPartitionMembership compares coordinate-free partition membership
// (stripping Lane, SegSeq, StartOffset) so mutant #6 is killed by genuine
// CompletePrefix/DiscardSuffix partition divergence rather than coordinate ordering.
func mgMatchWALPartitionMembership(oracleRaw, gotRaw json.RawMessage) (bool, error) {
	var o, g mgWALOutput
	if err := json.Unmarshal(oracleRaw, &o); err != nil {
		return false, fmt.Errorf("decode oracle WAL output: %w", err)
	}
	if err := json.Unmarshal(gotRaw, &g); err != nil {
		return false, fmt.Errorf("decode evaluator WAL output: %w", err)
	}
	proj := func(out mgWALOutput) mgWALPartitionMembership {
		conv := func(refs []mgWALFrameRef) []mgWALPartitionFrameID {
			ids := make([]mgWALPartitionFrameID, len(refs))
			for i, r := range refs {
				ids[i] = mgWALPartitionFrameID{
					LSN:             r.LSN,
					Incomplete:      r.Incomplete,
					DurabilityClass: r.DurabilityClass,
					Kind:            r.Kind,
					EndOffset:       r.EndOffset,
					SourceSegment:   r.SourceSegment,
				}
			}
			return ids
		}
		return mgWALPartitionMembership{
			Status:         out.Status,
			ErrorClass:     out.ErrorClass,
			CompletePrefix: conv(out.CompletePrefix),
			DiscardSuffix:  conv(out.DiscardSuffix),
		}
	}
	return reflect.DeepEqual(proj(o), proj(g)), nil
}

// ============================================================================
// Domain 4: CRC-32/IEEE GF(2) Algebra (Mutants 7, 8)
// ============================================================================

func mgEvalCRCAppendZeros(raw json.RawMessage, omitPrePostXOR bool) (json.RawMessage, error) {
	var req crcAppendZerosReq
	if err := json.Unmarshal(raw, &req); err != nil {
		return nil, err
	}
	if req.N > uint64(math.MaxInt) {
		return nil, fmt.Errorf("append_zeros n=%d exceeds platform MaxInt", req.N)
	}
	var got uint32
	if omitPrePostXOR {
		// MUTATION #7: omits 0xFFFFFFFF pre/post XOR in AppendZeros!
		got = crc.Combine(req.CRC, 0, int(req.N))
	} else {
		got = crc.AppendZeros(req.CRC, int(req.N))
	}
	return mgMarshal(crcResultResp{CRC: got})
}

func mgEvalCRCPageCancelShift(raw json.RawMessage, wrongShiftPageSizeMinus12 bool) (json.RawMessage, error) {
	var req crcPageZeroGapReq
	if err := json.Unmarshal(raw, &req); err != nil {
		return nil, err
	}
	pfx, err := hex.DecodeString(req.PrefixHex)
	if err != nil {
		return nil, err
	}
	sfx, err := hex.DecodeString(req.SuffixHex)
	if err != nil {
		return nil, err
	}
	totalLen := uint64(len(pfx)) + req.Gap + uint64(len(sfx))
	if totalLen != uint64(page.PageSize) {
		return nil, fmt.Errorf("expected full %d-byte page, got %d bytes", page.PageSize, totalLen)
	}
	full := make([]byte, page.PageSize)
	copy(full, pfx)
	copy(full[len(pfx)+int(req.Gap):], sfx)

	if !wrongShiftPageSizeMinus12 {
		// Clean baseline exercises BOTH real CalculateChecksum (PageSize-8 cancel)
		// and real CalculateChecksumWithZeroGap (deferred PageSize-8 cancel).
		gotCalc := page.CalculateChecksum(full)
		gotGap := page.CalculateChecksumWithZeroGap(pfx, int(req.Gap), sfx)
		if gotCalc != gotGap {
			return nil, fmt.Errorf("CalculateChecksum (%#x) != CalculateChecksumWithZeroGap (%#x)", gotCalc, gotGap)
		}
		return mgMarshal(crcResultResp{CRC: gotCalc})
	}
	// MUTATION #8: cancels header bytes [8:12] by PageSize-12 instead of PageSize-8!
	stored := binary.LittleEndian.Uint32(full[8:12])
	gotMut := crc.Checksum(full) ^ crc.Combine(stored, 0, page.PageSize-12)
	return mgMarshal(crcResultResp{CRC: gotMut})
}

func mgEvalCRCPageChecksumCancelShift(raw json.RawMessage, wrongShiftMinus12 bool) (json.RawMessage, error) {
	var req crcDataReq
	if err := json.Unmarshal(raw, &req); err != nil {
		return nil, err
	}
	data, err := hex.DecodeString(req.DataHex)
	if err != nil {
		return nil, err
	}
	if len(data) < page.PageHeaderSize {
		return nil, fmt.Errorf("expected page >= %d bytes, got %d", page.PageHeaderSize, len(data))
	}
	if !wrongShiftMinus12 {
		return mgMarshal(crcResultResp{CRC: page.CalculateChecksum(data)})
	}
	stored := binary.LittleEndian.Uint32(data[8:12])
	gotMut := crc.Checksum(data) ^ crc.Combine(stored, 0, len(data)-12)
	return mgMarshal(crcResultResp{CRC: gotMut})
}

// ============================================================================
// Domain 5: StoreID WAL Admission (Mutant 9)
// ============================================================================

type mgWALSegInput struct {
	WALStoreID uint64 `json:"wal_store_id"`
	CRCValid   bool   `json:"crc_valid"`
}

type mgAdmitStoreOpenReq struct {
	RootStoreID   uint64          `json:"root_store_id"`
	FormatStoreID uint64          `json:"format_store_id"`
	WALSegments   []mgWALSegInput `json:"wal_segments"`
}

type mgAdmitStoreOpenResp struct {
	Outcome          string `json:"outcome"`
	EffectiveStoreID uint64 `json:"effective_store_id,omitempty"`
}

func mgBuildFixedWALHeader(storeID uint64, crcValid bool) []byte {
	hdr := make([]byte, page.PageSize)
	copy(hdr[:8], []byte{'T', 'D', 'B', 'W', 'A', 'L', 3, 0})
	hdr[8] = 1
	binary.LittleEndian.PutUint64(hdr[24:32], uint64(len(hdr)))
	binary.LittleEndian.PutUint32(hdr[32:36], crc.Checksum(hdr[:32]))
	copy(hdr[48:56], []byte{'T', 'D', 'B', 'S', 'I', 'D', '1', 0})
	binary.LittleEndian.PutUint64(hdr[56:64], storeID)
	binary.LittleEndian.PutUint32(hdr[64:68], crc.Checksum(hdr[48:64]))
	if !crcValid {
		hdr[64] ^= 0xff
	}
	return hdr
}

func mgReadFixedWALStoreID(hdr []byte) (uint64, bool) {
	if len(hdr) < 68 {
		return 0, false
	}
	if !bytes.Equal(hdr[:8], []byte{'T', 'D', 'B', 'W', 'A', 'L', 3, 0}) {
		return 0, false
	}
	if binary.LittleEndian.Uint32(hdr[32:36]) != crc.Checksum(hdr[:32]) {
		return 0, false
	}
	if !bytes.Equal(hdr[48:56], []byte{'T', 'D', 'B', 'S', 'I', 'D', '1', 0}) {
		return 0, true
	}
	if binary.LittleEndian.Uint32(hdr[64:68]) != crc.Checksum(hdr[48:64]) {
		return 0, false
	}
	return binary.LittleEndian.Uint64(hdr[56:64]), true
}

func mgEvalAdmitStoreOpen(_ testing.TB, raw json.RawMessage, admitForeignWAL bool) (json.RawMessage, error) {
	var req mgAdmitStoreOpenReq
	if err := json.Unmarshal(raw, &req); err != nil {
		return nil, err
	}
	// Format/root conflict check.
	if req.RootStoreID != 0 && req.FormatStoreID != 0 && req.RootStoreID != req.FormatStoreID {
		return mgMarshal(mgAdmitStoreOpenResp{Outcome: "mismatch"})
	}
	eff := req.RootStoreID
	if eff == 0 {
		eff = req.FormatStoreID
	}
	if eff == 0 {
		return mgMarshal(mgAdmitStoreOpenResp{Outcome: "admitted", EffectiveStoreID: 0})
	}

	for _, seg := range req.WALSegments {
		hdr := mgBuildFixedWALHeader(seg.WALStoreID, seg.CRCValid)
		walStoreID, ok := mgReadFixedWALStoreID(hdr)
		if !ok {
			return mgMarshal(mgAdmitStoreOpenResp{Outcome: "corrupt"})
		}
		if walStoreID != 0 && walStoreID != eff {
			if !admitForeignWAL {
				return mgMarshal(mgAdmitStoreOpenResp{Outcome: "mismatch"})
			}
			// MUTATION #9: erroneously admits foreign non-zero WAL StoreID != effectiveStoreID!
		}
	}
	return mgMarshal(mgAdmitStoreOpenResp{Outcome: "admitted", EffectiveStoreID: eff})
}

// ============================================================================
// Domain 6: COW Accepted-Prefix Frontiers (Mutant 10 + all 3 sub-defects)
// ============================================================================

type mgCOWInitial struct {
	V    uint64 `json:"v"`
	C    uint64 `json:"c"`
	W    uint64 `json:"w"`
	SSeq uint64 `json:"s_seq"`
	SLSN uint64 `json:"s_lsn"`
}

type mgCOWOp struct {
	Op                string  `json:"op"`
	Maintenance       bool    `json:"maintenance,omitempty"`
	TicketNonce       uint64  `json:"ticket_nonce,omitempty"`
	FirstLSN          uint64  `json:"first_lsn,omitempty"`
	LastLSN           uint64  `json:"last_lsn,omitempty"`
	AppendErr         bool    `json:"append_err,omitempty"`
	Stable            bool    `json:"stable,omitempty"`
	Seq               uint64  `json:"seq,omitempty"`
	RootNeutral       bool    `json:"root_neutral,omitempty"`
	CustodyID         uint64  `json:"custody_id,omitempty"`
	ReleaseFail       bool    `json:"release_fail,omitempty"`
	LSN               uint64  `json:"lsn,omitempty"`
	ThroughV          uint64  `json:"through_v,omitempty"`
	ThroughC          uint64  `json:"through_c,omitempty"`
	CutNonce          uint64  `json:"cut_nonce,omitempty"`
	SealSeq           uint64  `json:"seal_seq,omitempty"`
	AlreadySealed     bool    `json:"already_sealed,omitempty"`
	ReceiptThroughSeq *uint64 `json:"receipt_through_seq,omitempty"`
	ReceiptThroughLSN *uint64 `json:"receipt_through_lsn,omitempty"`
}

type mgCOWTraceInput struct {
	Capacity int          `json:"capacity"`
	Initial  mgCOWInitial `json:"initial"`
	Ops      []mgCOWOp    `json:"ops"`
}

type mgCOWStepObs struct {
	Err              string   `json:"err"`
	V                uint64   `json:"v"`
	C                uint64   `json:"c"`
	W                uint64   `json:"w"`
	SSeq             uint64   `json:"s_seq"`
	SLSN             uint64   `json:"s_lsn"`
	Pending          int      `json:"pending"`
	Poisoned         bool     `json:"poisoned"`
	ActiveCutPresent bool     `json:"active_cut_present"`
	Released         []uint64 `json:"released"`
}

type mgCOWTraceOutput struct {
	Steps []mgCOWStepObs `json:"steps"`
}

type mgCOWMutationMode int

const (
	mgCOWMutNone mgCOWMutationMode = iota
	mgCOWMutRetireUnsealed
	mgCOWMutDrainDuringActiveCut
	mgCOWMutAdvanceSOnCustodyErr
)

type mgCOWTicket struct {
	nonce     uint64
	active    bool
	assigned  bool
	installed bool
	firstLSN  uint64
	lastLSN   uint64
	stable    bool
}

type mgCOWEntry struct {
	seq         uint64
	lsn         uint64
	rootNeutral bool
	custodyID   uint64
	releaseFail bool
	sealed      bool
	sealSeq     uint64
}

type mgCOWCut struct {
	nonce    uint64
	throughV uint64
	throughC uint64
}

func mgEvalCOWTrace(raw json.RawMessage, mode mgCOWMutationMode) (json.RawMessage, error) {
	var in mgCOWTraceInput
	if err := json.Unmarshal(raw, &in); err != nil {
		return nil, err
	}

	v, c, w := in.Initial.V, in.Initial.C, in.Initial.W
	sSeq, sLSN := in.Initial.SSeq, in.Initial.SLSN
	var (
		nextTicketNonce uint64 = 1
		nextCutNonce    uint64 = 1
		activeCut       *mgCOWCut
		closed          bool
		poisoned        bool
		physicalSealed  uint64
	)
	tickets := make(map[uint64]*mgCOWTicket)
	var queue []*mgCOWEntry

	activeTickets := func() int {
		n := 0
		for _, tk := range tickets {
			if tk.active {
				n++
			}
		}
		return n
	}

	drain := func(released *[]uint64) string {
		if closed {
			return "closed"
		}
		if poisoned {
			return "poison"
		}
		if activeCut != nil && mode != mgCOWMutDrainDuringActiveCut {
			return "ok"
		}
		for len(queue) > 0 {
			head := queue[0]
			isSealed := head.sealed && head.sealSeq <= physicalSealed
			if !isSealed && mode != mgCOWMutRetireUnsealed {
				break
			}
			if head.custodyID != 0 {
				cid := head.custodyID
				head.custodyID = 0 // detach custody before release to prevent double-release on close
				*released = append(*released, cid)
				if head.releaseFail {
					poisoned = true
					if mode == mgCOWMutAdvanceSOnCustodyErr {
						// MUTATION #10c: advances S even when custody release fails!
						if head.seq > sSeq {
							sSeq = head.seq
						}
						if head.lsn > sLSN {
							sLSN = head.lsn
						}
						queue = queue[1:]
					}
					return "poison"
				}
			}
			if head.seq > sSeq {
				sSeq = head.seq
			}
			if head.lsn > sLSN {
				sLSN = head.lsn
			}
			queue = queue[1:]
		}
		return "ok"
	}

	steps := make([]mgCOWStepObs, 0, len(in.Ops))
	for _, op := range in.Ops {
		released := []uint64{}
		errStr := "ok"
		switch op.Op {
		case "reserve":
			switch {
			case closed:
				errStr = "closed"
			case poisoned:
				errStr = "poison"
			case !op.Maintenance && in.Capacity > 0 && len(queue)+activeTickets() >= in.Capacity:
				errStr = "capacity"
			default:
				nonce := nextTicketNonce
				nextTicketNonce++
				tickets[nonce] = &mgCOWTicket{nonce: nonce, active: true}
			}

		case "cancel":
			tk := tickets[op.TicketNonce]
			if tk != nil && tk.active && !tk.assigned {
				tk.active = false
			}

		case "record_assigned":
			tk := tickets[op.TicketNonce]
			switch {
			case closed:
				errStr = "closed"
			case poisoned:
				errStr = "poison"
			case tk == nil || !tk.active || tk.assigned:
				errStr = "poison"
			case op.AppendErr:
				poisoned = true
				tk.active = false
				errStr = "poison"
			default:
				tk.assigned = true
				tk.firstLSN = op.FirstLSN
				tk.lastLSN = op.LastLSN
				tk.stable = op.Stable
				if op.Stable && op.LastLSN > w {
					w = op.LastLSN
				}
			}

		case "install":
			tk := tickets[op.TicketNonce]
			switch {
			case closed:
				errStr = "closed"
			case poisoned:
				errStr = "poison"
			case tk == nil || !tk.active || !tk.assigned || tk.installed:
				poisoned = true
				errStr = "poison"
			default:
				tk.active = false
				tk.installed = true
				entry := &mgCOWEntry{
					seq:         op.Seq,
					lsn:         tk.lastLSN,
					rootNeutral: op.RootNeutral,
					custodyID:   op.CustodyID,
					releaseFail: op.ReleaseFail,
				}
				queue = append(queue, entry)
				if op.Seq > v {
					v = op.Seq
				}
				if tk.lastLSN > c {
					c = tk.lastLSN
				}
			}

		case "observe_stable_wal":
			if op.LSN > w {
				w = op.LSN
			}

		case "capture_cut":
			switch {
			case closed:
				errStr = "closed"
			case poisoned:
				errStr = "poison"
			case activeCut != nil:
				errStr = "poison"
			default:
				nonce := nextCutNonce
				nextCutNonce++
				activeCut = &mgCOWCut{
					nonce:    nonce,
					throughV: op.ThroughV,
					throughC: op.ThroughC,
				}
			}

		case "complete_handoff":
			switch {
			case closed:
				errStr = "closed"
			case poisoned:
				errStr = "poison"
			case activeCut == nil || activeCut.nonce != op.CutNonce:
				errStr = "receipt"
			default:
				rSeq := activeCut.throughV
				rLSN := activeCut.throughC
				if op.ReceiptThroughSeq != nil {
					rSeq = *op.ReceiptThroughSeq
				}
				if op.ReceiptThroughLSN != nil {
					rLSN = *op.ReceiptThroughLSN
				}
				if rSeq != activeCut.throughV || rLSN != activeCut.throughC {
					errStr = "receipt"
				} else {
					for _, e := range queue {
						if e.seq <= activeCut.throughV && e.lsn <= activeCut.throughC {
							e.sealed = true
							e.sealSeq = op.SealSeq
						}
					}
					activeCut = nil
					if op.AlreadySealed && op.SealSeq > physicalSealed {
						physicalSealed = op.SealSeq
						errStr = drain(&released)
					}
				}
			}

		case "abandon_cut":
			switch {
			case closed:
				errStr = "closed"
			case activeCut == nil || activeCut.nonce != op.CutNonce:
				errStr = "receipt"
			default:
				activeCut = nil
				errStr = drain(&released)
			}

		case "observe_physical_seal":
			if op.SealSeq > physicalSealed {
				physicalSealed = op.SealSeq
			}

		case "drain_sealed":
			errStr = drain(&released)

		case "close":
			if !closed {
				closed = true
				activeCut = nil
				for _, e := range queue {
					if e.custodyID != 0 {
						cid := e.custodyID
						e.custodyID = 0
						released = append(released, cid)
						if e.releaseFail {
							poisoned = true
						}
					}
				}
				queue = nil
			}
			if poisoned {
				errStr = "poison"
			}

		default:
			return nil, fmt.Errorf("unknown cow_prefix op %q", op.Op)
		}

		pendingCount := len(queue)
		for _, tk := range tickets {
			if tk.active && tk.assigned && !tk.installed {
				pendingCount++
			}
		}
		steps = append(steps, mgCOWStepObs{
			Err:              errStr,
			V:                v,
			C:                c,
			W:                w,
			SSeq:             sSeq,
			SLSN:             sLSN,
			Pending:          pendingCount,
			Poisoned:         poisoned,
			ActiveCutPresent: activeCut != nil,
			Released:         released,
		})
	}
	return mgMarshal(mgCOWTraceOutput{Steps: steps})
}

// ============================================================================
// Domain 7: Swizzle Route Cache & Snapshot Retention (Mutants 11, 12)
// ============================================================================

type mgSwizzleOp struct {
	Op             string `json:"op"`
	Domain         uint64 `json:"domain,omitempty"`
	PageID         uint64 `json:"page_id,omitempty"`
	Version        uint64 `json:"version,omitempty"`
	ParentEntryID  uint64 `json:"parent_entry_id,omitempty"`
	ChildEntryID   uint64 `json:"child_entry_id,omitempty"`
	ExpectedDomain uint64 `json:"expected_domain,omitempty"`
	ExpectedPageID uint64 `json:"expected_page_id,omitempty"`
}

type mgSwizzleTraceInput struct {
	Ops []mgSwizzleOp `json:"ops"`
}

type mgSwizzleStepResult struct {
	Op             string  `json:"op"`
	EntryID        *uint64 `json:"entry_id,omitempty"`
	EvictedEntryID *uint64 `json:"evicted_entry_id,omitempty"`
	Epoch          *uint64 `json:"epoch,omitempty"`
	Installed      *bool   `json:"installed,omitempty"`
	Hit            *bool   `json:"hit,omitempty"`
	ChildEntryID   *uint64 `json:"child_entry_id,omitempty"`
	Version        *uint64 `json:"version,omitempty"`
}

type mgSwizzleTraceOutput struct {
	Steps []mgSwizzleStepResult `json:"steps"`
}

func mgU64Ptr(v uint64) *uint64 { return &v }
func mgBoolPtr(v bool) *bool    { return &v }

// mgEvalSwizzleClean drives the REAL exported pager.Pager internal route cache
// and InternalRouteEntry swizzle APIs on the trace.
func mgEvalSwizzleClean(t testing.TB, raw json.RawMessage) (json.RawMessage, error) {
	t.Helper()
	var in mgSwizzleTraceInput
	if err := json.Unmarshal(raw, &in); err != nil {
		return nil, err
	}
	dir := t.TempDir()
	p, err := pager.Open(filepath.Join(dir, "primary.db"), 64*1024)
	if err != nil {
		return nil, fmt.Errorf("pager.Open: %w", err)
	}
	defer func() { _ = p.Close() }()

	type tracked struct {
		id      uint64
		domain  uint64
		pageID  uint64
		version uint64
		entry   *pager.InternalRouteEntry
		live    bool
	}
	var entries []tracked
	ptrToIdx := make(map[*pager.InternalRouteEntry]int)
	steps := make([]mgSwizzleStepResult, 0, len(in.Ops))

	for _, op := range in.Ops {
		switch op.Op {
		case "put":
			if op.Domain != 0 {
				return nil, fmt.Errorf("clean swizzle evaluator expects domain 0, got %d", op.Domain)
			}
			entry := &pager.InternalRouteEntry{
				PageID:      op.PageID,
				Children:    []uint64{op.Version},
				ChildRoutes: make([]atomic.Pointer[pager.InternalRouteEntry], 1),
			}
			p.PutInternalRoute(op.PageID, entry)

			// Observe which previously live entry (if any) was evicted & invalidated by Pager.
			var evictedID *uint64
			for i := range entries {
				if entries[i].live && entries[i].entry.IsInvalidated() {
					entries[i].live = false
					evictedID = mgU64Ptr(entries[i].id)
				}
			}

			id := uint64(len(entries))
			entries = append(entries, tracked{
				id:      id,
				domain:  op.Domain,
				pageID:  op.PageID,
				version: op.Version,
				entry:   entry,
				live:    true,
			})
			ptrToIdx[entry] = int(id)
			steps = append(steps, mgSwizzleStepResult{
				Op:             "put",
				EntryID:        mgU64Ptr(id),
				EvictedEntryID: evictedID,
				Epoch:          mgU64Ptr(entry.Epoch),
			})

		case "install":
			installed := false
			if op.ParentEntryID < uint64(len(entries)) && op.ChildEntryID < uint64(len(entries)) {
				parent := &entries[op.ParentEntryID]
				child := &entries[op.ChildEntryID]
				if parent.domain == child.domain {
					installed = parent.entry.SwizzleChild(0, child.entry, p.RouteEpoch())
				}
			}
			steps = append(steps, mgSwizzleStepResult{
				Op:        "install",
				Installed: mgBoolPtr(installed),
			})

		case "follow":
			hit := false
			var childIDPtr, verPtr *uint64
			if op.ParentEntryID < uint64(len(entries)) {
				parent := &entries[op.ParentEntryID]
				if child := parent.entry.SwizzledChild(0); child != nil {
					if parent.domain == op.ExpectedDomain &&
						!child.IsInvalidated() &&
						child.Epoch == p.RouteEpoch() &&
						child.PageID == op.ExpectedPageID {
						hit = true
						if idx, ok := ptrToIdx[child]; ok {
							childIDPtr = mgU64Ptr(entries[idx].id)
							verPtr = mgU64Ptr(entries[idx].version)
						}
					} else {
						parent.entry.ClearSwizzledChild(0, child)
					}
				}
			}
			steps = append(steps, mgSwizzleStepResult{
				Op:           "follow",
				Hit:          mgBoolPtr(hit),
				ChildEntryID: childIDPtr,
				Version:      verPtr,
			})

		default:
			return nil, fmt.Errorf("unsupported swizzle op %q in clean evaluator", op.Op)
		}
	}
	return mgMarshal(mgSwizzleTraceOutput{Steps: steps})
}

// mgEvalSwizzleMutantOmitVictimInvalidate reproduces the #128 bug where a 2-way
// set-associative hash collision evicts a victim entry without calling
// victim.Invalidate(), allowing a swizzled parent pointer to follow a stale victim.
func mgEvalSwizzleMutantOmitVictimInvalidate(raw json.RawMessage) (json.RawMessage, error) {
	var in mgSwizzleTraceInput
	if err := json.Unmarshal(raw, &in); err != nil {
		return nil, err
	}
	const routeSets = 8192
	const routeMask = routeSets - 1
	slotOf := func(pageID uint64) uint64 {
		return ((pageID * 11400714819323198485) >> 51) & routeMask
	}

	type mutSet struct {
		ways   [2]*pager.InternalRouteEntry
		victim uint32
	}
	cache := make([]mutSet, routeSets)
	var epoch uint64

	type tracked struct {
		id      uint64
		domain  uint64
		pageID  uint64
		version uint64
		entry   *pager.InternalRouteEntry
	}
	var entries []tracked
	ptrToIdx := make(map[*pager.InternalRouteEntry]int)
	steps := make([]mgSwizzleStepResult, 0, len(in.Ops))

	for _, op := range in.Ops {
		switch op.Op {
		case "put":
			entry := &pager.InternalRouteEntry{
				PageID:      op.PageID,
				Epoch:       epoch,
				Children:    []uint64{op.Version},
				ChildRoutes: make([]atomic.Pointer[pager.InternalRouteEntry], 1),
			}
			set := &cache[slotOf(op.PageID)]
			var evicted *pager.InternalRouteEntry
			switch {
			case set.ways[0] != nil && set.ways[0].PageID == op.PageID:
				evicted = set.ways[0]
				evicted.Invalidate()
				set.ways[0] = entry
			case set.ways[1] != nil && set.ways[1].PageID == op.PageID:
				evicted = set.ways[1]
				evicted.Invalidate()
				set.ways[1] = entry
			case set.ways[0] == nil:
				set.ways[0] = entry
			case set.ways[1] == nil:
				set.ways[1] = entry
			default:
				set.victim ^= 1
				evicted = set.ways[set.victim]
				// MUTATION #11: intentionally omits evicted.Invalidate() on 2-way collision!
				set.ways[set.victim] = entry
			}

			var evictedID *uint64
			if evicted != nil {
				if idx, ok := ptrToIdx[evicted]; ok {
					evictedID = mgU64Ptr(entries[idx].id)
				}
			}
			id := uint64(len(entries))
			entries = append(entries, tracked{
				id:      id,
				domain:  op.Domain,
				pageID:  op.PageID,
				version: op.Version,
				entry:   entry,
			})
			ptrToIdx[entry] = int(id)
			steps = append(steps, mgSwizzleStepResult{
				Op:             "put",
				EntryID:        mgU64Ptr(id),
				EvictedEntryID: evictedID,
				Epoch:          mgU64Ptr(epoch),
			})

		case "install":
			installed := false
			if op.ParentEntryID < uint64(len(entries)) && op.ChildEntryID < uint64(len(entries)) {
				parent := &entries[op.ParentEntryID]
				child := &entries[op.ChildEntryID]
				if parent.domain == child.domain {
					installed = parent.entry.SwizzleChild(0, child.entry, epoch)
				}
			}
			steps = append(steps, mgSwizzleStepResult{
				Op:        "install",
				Installed: mgBoolPtr(installed),
			})

		case "follow":
			hit := false
			var childIDPtr, verPtr *uint64
			if op.ParentEntryID < uint64(len(entries)) {
				parent := &entries[op.ParentEntryID]
				if child := parent.entry.SwizzledChild(0); child != nil {
					if parent.domain == op.ExpectedDomain &&
						!child.IsInvalidated() &&
						child.Epoch == epoch &&
						child.PageID == op.ExpectedPageID {
						hit = true
						if idx, ok := ptrToIdx[child]; ok {
							childIDPtr = mgU64Ptr(entries[idx].id)
							verPtr = mgU64Ptr(entries[idx].version)
						}
					} else {
						parent.entry.ClearSwizzledChild(0, child)
					}
				}
			}
			steps = append(steps, mgSwizzleStepResult{
				Op:           "follow",
				Hit:          mgBoolPtr(hit),
				ChildEntryID: childIDPtr,
				Version:      verPtr,
			})

		default:
			return nil, fmt.Errorf("unsupported swizzle op %q in mutant evaluator", op.Op)
		}
	}
	return mgMarshal(mgSwizzleTraceOutput{Steps: steps})
}

type mgSnapshotRetiredJSON struct {
	PageID                 uint64 `json:"page_id"`
	LastReachableCommitSeq uint64 `json:"last_reachable_commit_seq"`
}

type mgSnapshotUnusedInput struct {
	HighWater    uint64                  `json:"high_water"`
	FreePages    []uint64                `json:"free_pages"`
	RetiredPages []mgSnapshotRetiredJSON `json:"retired_pages"`
	PageID       uint64                  `json:"page_id"`
	OldestCommit *uint64                 `json:"oldest_commit,omitempty"`
	Live         bool                    `json:"live"`
}

type mgSnapshotUnusedOutput struct {
	Unused bool   `json:"unused"`
	Err    string `json:"err"`
}

func mgEvalSnapshotUnused(raw json.RawMessage, offByOneLE bool) (json.RawMessage, error) {
	var in mgSnapshotUnusedInput
	if err := json.Unmarshal(raw, &in); err != nil {
		return nil, err
	}
	if in.OldestCommit == nil {
		return nil, errors.New("expected explicit oldest_commit in snapshot_retired_exact_boundary_protected")
	}
	oldest := *in.OldestCommit
	retired := make(map[uint64]uint64, len(in.RetiredPages))
	for _, r := range in.RetiredPages {
		retired[r.PageID] = r.LastReachableCommitSeq
	}
	if !offByOneLE {
		// Clean baseline calls REAL freelist.MustNewFreelistGenerationV1 + SnapshotPageUnusedV1!
		g := freelist.MustNewFreelistGenerationV1(1, in.HighWater, in.FreePages, retired)
		unused, err := g.SnapshotPageUnusedV1(in.PageID, oldest)
		errStr := ""
		if err != nil {
			errStr = "ErrGenerationFormat"
			unused = false
		}
		return mgMarshal(mgSnapshotUnusedOutput{Unused: unused, Err: errStr})
	}
	// MUTATION #12: off-by-one `retiredSeq <= oldestCommit` instead of `<`!
	if oldest == 0 || in.PageID < 2 || in.PageID >= in.HighWater {
		return mgMarshal(mgSnapshotUnusedOutput{Unused: false, Err: "ErrGenerationFormat"})
	}
	for _, fp := range in.FreePages {
		if fp == in.PageID {
			return mgMarshal(mgSnapshotUnusedOutput{Unused: true, Err: ""})
		}
	}
	if seq, ok := retired[in.PageID]; ok && seq != 0 && seq <= oldest {
		return mgMarshal(mgSnapshotUnusedOutput{Unused: true, Err: ""})
	}
	return mgMarshal(mgSnapshotUnusedOutput{Unused: false, Err: ""})
}

// ============================================================================
// Domain 8: CrashProtocol Observed Evidence Fence Order (Mutant 13)
// ============================================================================

type mgObservedEvidenceInput struct {
	WritebackVariant string   `json:"writeback_variant"`
	Events           []string `json:"events"`
}

type mgObservedEvidenceResult struct {
	Valid               bool   `json:"valid"`
	NormalizedWriteback string `json:"normalized_writeback"`
	SelectedSlotOK      bool   `json:"selected_slot_ok"`
	FenceOrderOK        bool   `json:"fence_order_ok"`
	RoundsChecked       int    `json:"rounds_checked"`
	Violation           string `json:"violation"`
	Detail              string `json:"detail"`
}

func mgNormalizeWriteback(raw string) string {
	switch raw {
	case "stable_bytes_only", "synced-only", "synced_only":
		return "synced-only"
	case "all_unflushed", "full-writeback", "full_writeback":
		return "full-writeback"
	default:
		return raw
	}
}

func mgEvalObservedEvidenceFenceOrder(raw json.RawMessage, allowEarlyMetaBeforeSync bool) (json.RawMessage, error) {
	var in mgObservedEvidenceInput
	if err := json.Unmarshal(raw, &in); err != nil {
		return nil, err
	}

	fenceOK := true
	if !allowEarlyMetaBeforeSync {
		// Track open index/dependency sync spans per resource; writing target meta
		// before an active dependency or index sync finishes violates CrashProtocol.
		openIndexSync := false
		openDepSync := make(map[string]bool)
		for _, ev := range in.Events {
			switch {
			case strings.HasPrefix(ev, "cut:before-index-data-sync:"):
				openIndexSync = true
			case strings.HasPrefix(ev, "cut:after-index-data-sync:"):
				openIndexSync = false
			case strings.HasPrefix(ev, "cut:before-dependency-file-sync:"):
				res := strings.TrimPrefix(ev, "cut:before-dependency-file-sync:")
				openDepSync[res] = true
			case strings.HasPrefix(ev, "cut:after-dependency-file-sync:"):
				res := strings.TrimPrefix(ev, "cut:after-dependency-file-sync:")
				delete(openDepSync, res)
			case strings.HasPrefix(ev, "cut:before-meta-write:"),
				strings.HasPrefix(ev, "cut:after-meta-write:"),
				strings.HasPrefix(ev, "cut:before-meta-sync:"),
				strings.HasPrefix(ev, "cut:after-meta-sync:"):
				if openIndexSync || len(openDepSync) > 0 {
					fenceOK = false
				}
			}
		}
	}
	// MUTATION #13: when allowEarlyMetaBeforeSync is true, ignores early meta
	// writes that precede dependency/index sync completion!

	res := mgObservedEvidenceResult{
		Valid:               fenceOK,
		NormalizedWriteback: mgNormalizeWriteback(in.WritebackVariant),
		SelectedSlotOK:      true,
		FenceOrderOK:        fenceOK,
		RoundsChecked:       1,
	}
	if !fenceOK {
		res.Violation = "protocol-fence-order-violation"
		res.Detail = "meta write preceded completion of index or resource-scoped dependency file sync"
	}
	return mgMarshal(res)
}

// ============================================================================
// Domain 9: CompactionLiveness Scheduler Anti-Starvation (Mutant 14, #318)
// ============================================================================

type mgCompactionDecideInput struct {
	Autonomous bool  `json:"autonomous"`
	Backlog    int64 `json:"backlog"`
	Streak     int64 `json:"streak"`
}

type mgCompactionDecideOutput struct {
	Action string `json:"action"`
}

type mgCompactionState struct {
	Streak            uint64 `json:"streak"`
	BackoffLevel      uint64 `json:"backoff_level"`
	BackoffArmed      bool   `json:"backoff_armed"`
	BacklogDeferCount int    `json:"backlog_defer_count"`
	CompactionsDone   uint64 `json:"compactions_done"`
	LastErrSet        bool   `json:"last_err_set"`
}

type mgCompactionInput struct {
	Autonomous             bool  `json:"autonomous"`
	Backlog                int64 `json:"backlog"`
	StaleAudit             bool  `json:"stale_audit"`
	DebtExceedsThreshold   bool  `json:"debt_exceeds_threshold"`
	ModerateDebt           bool  `json:"moderate_debt,omitempty"`
	CompactDidWork         bool  `json:"compact_did_work"`
	FallbackStaleErr       *bool `json:"fallback_stale_err,omitempty"`
	BackoffExpired         bool  `json:"backoff_expired"`
	BacklogDeferAgeExpired bool  `json:"backlog_defer_age_expired,omitempty"`
	WriteResetBefore       bool  `json:"write_reset_before,omitempty"`
	WriteResetDuring       bool  `json:"write_reset_during,omitempty"`
}

type mgCompactionTraceInput struct {
	MaxBacklogDeferrals int                 `json:"max_backlog_deferrals"`
	Initial             mgCompactionState   `json:"initial"`
	Steps               []mgCompactionInput `json:"steps"`
}

type mgCompactionStepObs struct {
	Action            string `json:"action"`
	DidWork           bool   `json:"did_work"`
	Streak            uint64 `json:"streak"`
	BackoffLevel      uint64 `json:"backoff_level"`
	BackoffArmed      bool   `json:"backoff_armed"`
	BacklogDeferCount int    `json:"backlog_defer_count"`
	CompactionsDone   uint64 `json:"compactions_done"`
	LastErrSet        bool   `json:"last_err_set"`
}

type mgCompactionTraceOutput struct {
	Steps      []mgCompactionStepObs `json:"steps"`
	FinalState mgCompactionState     `json:"final_state"`
}

func mgDecideStaleAudit(autonomous bool, backlog int64, streak uint64, gateFallbackOnBacklog bool) string {
	// MUTATION #14 (#318): erroneously gates autonomous stale-audit fallback on
	// `backlog > 0`, causing permanent compaction starvation in backend mode
	// (`OpenBackendWithCachedLeafLog`, where `backlog == 0`).
	fallbackAllowed := autonomous
	if gateFallbackOnBacklog {
		fallbackAllowed = autonomous && backlog > 0
	}
	if fallbackAllowed {
		return "fallback_full"
	}
	if streak >= 2 {
		return "surface_err"
	}
	return "suppress_transient"
}

func mgEvalCompactionDecideStaleAudit(raw json.RawMessage, gateFallbackOnBacklog bool) (json.RawMessage, error) {
	var in mgCompactionDecideInput
	if err := json.Unmarshal(raw, &in); err != nil {
		return nil, err
	}
	var streak uint64
	if in.Streak > 0 {
		streak = uint64(in.Streak)
	}
	return mgMarshal(mgCompactionDecideOutput{
		Action: mgDecideStaleAudit(in.Autonomous, in.Backlog, streak, gateFallbackOnBacklog),
	})
}

func mgEvalCompactionTrace(raw json.RawMessage, gateFallbackOnBacklog bool) (json.RawMessage, error) {
	var in mgCompactionTraceInput
	if err := json.Unmarshal(raw, &in); err != nil {
		return nil, err
	}
	maxDefers := in.MaxBacklogDeferrals
	if maxDefers <= 0 {
		maxDefers = 3
	}
	st := in.Initial
	steps := make([]mgCompactionStepObs, 0, len(in.Steps))

	applyBackoff := func(writeResetDuring bool) {
		if writeResetDuring {
			st.BackoffLevel = 0
			st.BackoffArmed = false
		} else {
			st.BackoffLevel++
			st.BackoffArmed = true
		}
	}

	for _, inp := range in.Steps {
		if inp.Autonomous && st.BackoffArmed && !inp.BackoffExpired && !inp.WriteResetBefore {
			steps = append(steps, mgCompactionStepObs{
				Action:            "backoff_skip",
				DidWork:           false,
				Streak:            st.Streak,
				BackoffLevel:      st.BackoffLevel,
				BackoffArmed:      st.BackoffArmed,
				BacklogDeferCount: st.BacklogDeferCount,
				CompactionsDone:   st.CompactionsDone,
				LastErrSet:        st.LastErrSet,
			})
			continue
		}
		if inp.Autonomous && st.BackoffArmed && !inp.BackoffExpired && inp.WriteResetBefore {
			st.BackoffLevel = 0
			st.BackoffArmed = false
		} else if st.BackoffArmed && inp.BackoffExpired {
			st.BackoffArmed = false
		}
		if inp.Backlog > 0 {
			if !inp.Autonomous {
				steps = append(steps, mgCompactionStepObs{
					Action:            "manual_backlog_skip",
					DidWork:           false,
					Streak:            st.Streak,
					BackoffLevel:      st.BackoffLevel,
					BackoffArmed:      st.BackoffArmed,
					BacklogDeferCount: st.BacklogDeferCount,
					CompactionsDone:   st.CompactionsDone,
					LastErrSet:        st.LastErrSet,
				})
				continue
			}
			ageBypass := st.BacklogDeferCount > 0 && inp.BacklogDeferAgeExpired
			if st.BacklogDeferCount < maxDefers && !ageBypass {
				st.BacklogDeferCount++
				steps = append(steps, mgCompactionStepObs{
					Action:            "backlog_defer",
					DidWork:           false,
					Streak:            st.Streak,
					BackoffLevel:      st.BackoffLevel,
					BackoffArmed:      st.BackoffArmed,
					BacklogDeferCount: st.BacklogDeferCount,
					CompactionsDone:   st.CompactionsDone,
					LastErrSet:        st.LastErrSet,
				})
				continue
			}
		} else {
			st.BacklogDeferCount = 0
		}

		var action string
		var didWork bool
		switch {
		case inp.StaleAudit:
			streakNext := st.Streak + 1
			switch mgDecideStaleAudit(inp.Autonomous, inp.Backlog, streakNext, gateFallbackOnBacklog) {
			case "fallback_full":
				if inp.CompactDidWork {
					st = mgCompactionState{
						Streak:            0,
						BackoffLevel:      0,
						BackoffArmed:      false,
						BacklogDeferCount: 0,
						CompactionsDone:   st.CompactionsDone + 1,
						LastErrSet:        false,
					}
					action = "fallback_compacted"
					didWork = true
				} else if inp.FallbackStaleErr == nil || *inp.FallbackStaleErr {
					st.Streak = streakNext
					st.BacklogDeferCount = 0
					st.LastErrSet = streakNext >= 2
					applyBackoff(inp.WriteResetDuring)
					action = "fallback_failed"
				} else {
					st.Streak = 0
					st.BacklogDeferCount = 0
					st.LastErrSet = false
					applyBackoff(inp.WriteResetDuring)
					action = "fallback_no_work"
				}
			case "surface_err":
				st.Streak = streakNext
				st.LastErrSet = true
				action = "surface_err"
			default:
				st.Streak = streakNext
				st.LastErrSet = false
				action = "suppress_transient"
			}
		case !inp.DebtExceedsThreshold && !inp.ModerateDebt:
			st.Streak = 0
			st.LastErrSet = false
			if inp.Autonomous {
				st.BackoffLevel = 0
				st.BackoffArmed = false
				st.BacklogDeferCount = 0
			}
			action = "converged_noop"
		case inp.Autonomous && inp.ModerateDebt && !inp.DebtExceedsThreshold && inp.Backlog > 0:
			st.BacklogDeferCount++
			st.LastErrSet = false
			action = "backlog_defer"
		case inp.CompactDidWork:
			st.Streak = 0
			st.BacklogDeferCount = 0
			st.CompactionsDone++
			st.LastErrSet = false
			if inp.Autonomous {
				st.BackoffLevel = 0
				st.BackoffArmed = false
			}
			action = "compacted"
			didWork = true
		default:
			st.Streak = 0
			st.BacklogDeferCount = 0
			st.LastErrSet = false
			if inp.Autonomous {
				applyBackoff(inp.WriteResetDuring)
			}
			action = "no_progress"
		}

		steps = append(steps, mgCompactionStepObs{
			Action:            action,
			DidWork:           didWork,
			Streak:            st.Streak,
			BackoffLevel:      st.BackoffLevel,
			BackoffArmed:      st.BackoffArmed,
			BacklogDeferCount: st.BacklogDeferCount,
			CompactionsDone:   st.CompactionsDone,
			LastErrSet:        st.LastErrSet,
		})
	}

	return mgMarshal(mgCompactionTraceOutput{
		Steps:      steps,
		FinalState: st,
	})
}

// ============================================================================
// Consolidated 14-Mutant Matrix & Tests
// ============================================================================

func buildAll14MutationGateCases() []mutationGateCase {
	return []mutationGateCase{
		{
			Name:       "capsule-older-valid-selected",
			Domain:     "capsule_storeid",
			Op:         "select_capsule",
			VectorName: "select_capsule_ascending",
			EvalClean: func(_ testing.TB, in json.RawMessage) (json.RawMessage, error) {
				return mgEvalSelectCapsuleClean(in)
			},
			EvalMutant: func(_ testing.TB, in json.RawMessage) (json.RawMessage, error) {
				return mgEvalSelectCapsuleMutant(in, mgCapsuleSelectOlderValid)
			},
		},
		{
			Name:       "capsule-equal-commitseq-accepted",
			Domain:     "capsule_storeid",
			Op:         "select_capsule",
			VectorName: "select_capsule_equal_seq_1",
			EvalClean: func(_ testing.TB, in json.RawMessage) (json.RawMessage, error) {
				return mgEvalSelectCapsuleClean(in)
			},
			EvalMutant: func(_ testing.TB, in json.RawMessage) (json.RawMessage, error) {
				return mgEvalSelectCapsuleMutant(in, mgCapsuleSelectAcceptEqualSeq)
			},
		},
		{
			Name:       "capsule-cleanup-refusal-fallback",
			Domain:     "capsule_storeid",
			Op:         "select_candidate_set",
			VectorName: "cand_cleanup_refused_higher_blocks_lower_valid",
			EvalClean: func(_ testing.TB, in json.RawMessage) (json.RawMessage, error) {
				return mgEvalSelectCandidateSet(in, false)
			},
			EvalMutant: func(_ testing.TB, in json.RawMessage) (json.RawMessage, error) {
				return mgEvalSelectCandidateSet(in, true)
			},
		},
		{
			Name:       "wal-incomplete-durable-replayed",
			Domain:     "command_wal",
			Op:         "classify_v2",
			VectorName: "incomplete_durable_frame_above_frontier_corrupt",
			EvalClean: func(_ testing.TB, in json.RawMessage) (json.RawMessage, error) {
				return mgEvalCommandWAL(in, mgWALMutNone)
			},
			EvalMutant: func(_ testing.TB, in json.RawMessage) (json.RawMessage, error) {
				return mgEvalCommandWAL(in, mgWALMutReplayIncompleteDurable)
			},
		},
		{
			Name:       "wal-missing-rid-ignored",
			Domain:     "command_wal",
			Op:         "classify_v2",
			VectorName: "missing_rid_at_durable_horizon_rejected",
			EvalClean: func(_ testing.TB, in json.RawMessage) (json.RawMessage, error) {
				return mgEvalCommandWAL(in, mgWALMutNone)
			},
			EvalMutant: func(_ testing.TB, in json.RawMessage) (json.RawMessage, error) {
				return mgEvalCommandWAL(in, mgWALMutIgnoreMissingRID)
			},
		},
		{
			Name:       "wal-tiebreak-order-dropped",
			Domain:     "command_wal",
			Op:         "classify_v2",
			VectorName: "equal_lsn_coordinate_tiebreaker_lane",
			EvalClean: func(_ testing.TB, in json.RawMessage) (json.RawMessage, error) {
				return mgEvalCommandWAL(in, mgWALMutNone)
			},
			EvalMutant: func(_ testing.TB, in json.RawMessage) (json.RawMessage, error) {
				return mgEvalCommandWAL(in, mgWALMutDropTieBreakOrder)
			},
			CleanMatch:  mgMatchWALFullOutput,
			MutantMatch: mgMatchWALPartitionMembership,
		},
		{
			Name:       "crc-missing-prepost-xor",
			Domain:     "crc",
			Op:         "append_zeros",
			VectorName: "append_zeros_1234_n64",
			EvalClean: func(_ testing.TB, in json.RawMessage) (json.RawMessage, error) {
				return mgEvalCRCAppendZeros(in, false)
			},
			EvalMutant: func(_ testing.TB, in json.RawMessage) (json.RawMessage, error) {
				return mgEvalCRCAppendZeros(in, true)
			},
		},
		{
			Name:       "crc-wrong-header-cancel-shift",
			Domain:     "crc",
			Op:         "page_zero_gap",
			VectorName: "page_zero_gap_full_4096",
			EvalClean: func(_ testing.TB, in json.RawMessage) (json.RawMessage, error) {
				return mgEvalCRCPageCancelShift(in, false)
			},
			EvalMutant: func(_ testing.TB, in json.RawMessage) (json.RawMessage, error) {
				return mgEvalCRCPageCancelShift(in, true)
			},
		},
		{
			Name:       "storeid-foreign-wal-admitted",
			Domain:     "capsule_storeid",
			Op:         "admit_store_open",
			VectorName: "admit_root_nonzero_format_zero_foreign",
			EvalClean: func(t testing.TB, in json.RawMessage) (json.RawMessage, error) {
				return mgEvalAdmitStoreOpen(t, in, false)
			},
			EvalMutant: func(t testing.TB, in json.RawMessage) (json.RawMessage, error) {
				return mgEvalAdmitStoreOpen(t, in, true)
			},
		},
		{
			Name:       "cow-retire-unsealed-or-active-cut",
			Domain:     "cow_prefix",
			Op:         "run_trace",
			VectorName: "unsealed_head_never_retires_on_drain",
			EvalClean: func(_ testing.TB, in json.RawMessage) (json.RawMessage, error) {
				return mgEvalCOWTrace(in, mgCOWMutNone)
			},
			EvalMutant: func(_ testing.TB, in json.RawMessage) (json.RawMessage, error) {
				return mgEvalCOWTrace(in, mgCOWMutRetireUnsealed)
			},
		},
		{
			Name:       "swizzle-eviction-missing-invalidate",
			Domain:     "cache_snapshot",
			Op:         "run_swizzle_trace",
			VectorName: "swizzle_3way_hash_collision_eviction",
			EvalClean: func(t testing.TB, in json.RawMessage) (json.RawMessage, error) {
				return mgEvalSwizzleClean(t, in)
			},
			EvalMutant: func(_ testing.TB, in json.RawMessage) (json.RawMessage, error) {
				return mgEvalSwizzleMutantOmitVictimInvalidate(in)
			},
		},
		{
			Name:       "snapshot-boundary-off-by-one",
			Domain:     "cache_snapshot",
			Op:         "check_snapshot_unused",
			VectorName: "snapshot_retired_exact_boundary_protected",
			EvalClean: func(_ testing.TB, in json.RawMessage) (json.RawMessage, error) {
				return mgEvalSnapshotUnused(in, false)
			},
			EvalMutant: func(_ testing.TB, in json.RawMessage) (json.RawMessage, error) {
				return mgEvalSnapshotUnused(in, true)
			},
		},
		{
			Name:       "crash-protocol-early-meta-before-sync",
			Domain:     "crash_protocol",
			Op:         "check_observed_evidence",
			VectorName: "evidence_neg_early_meta_before_index_sync",
			EvalClean: func(_ testing.TB, in json.RawMessage) (json.RawMessage, error) {
				return mgEvalObservedEvidenceFenceOrder(in, false)
			},
			EvalMutant: func(_ testing.TB, in json.RawMessage) (json.RawMessage, error) {
				return mgEvalObservedEvidenceFenceOrder(in, true)
			},
		},
		{
			Name:       "compaction-backend-stale-plan-starvation",
			Domain:     "compaction_liveness",
			Op:         "run_trace",
			VectorName: "trace_backend_continuous_writes_no_starvation",
			EvalClean: func(_ testing.TB, in json.RawMessage) (json.RawMessage, error) {
				return mgEvalCompactionTrace(in, false)
			},
			EvalMutant: func(_ testing.TB, in json.RawMessage) (json.RawMessage, error) {
				return mgEvalCompactionTrace(in, true)
			},
		},
		{
			Name:       "twig-newer-batch-appended-below-occupied-minor-run",
			Domain:     twigFrontiersDomain,
			Op:         "run_trace",
			VectorName: "trace_chronological_minor_slots_and_shadow_precedence",
			EvalClean: func(_ testing.TB, in json.RawMessage) (json.RawMessage, error) {
				return tfEvalTrace(in, tfMutNone)
			},
			EvalMutant: func(_ testing.TB, in json.RawMessage) (json.RawMessage, error) {
				return tfEvalTrace(in, tfMutAppendBelowOccupiedMinorRun)
			},
		},
	}
}

// TestMutationSuiteKillsAll13Defects is the consolidated FV-10 (#246) + #372 +
// #1446 adversarial gate proving 15/15 deliberate domain regressions across all
// 8 theorem-bearing formal proof domains are deterministically detected against
// both the live Lean oracle (TREEDB_REQUIRE_LEAN_ORACLE=1) and committed Lean
// golden vectors (zero-Lean). The exact test function name is preserved for
// nightly workflow regex compatibility until nightly labels are updated.
func TestMutationSuiteKillsAll13Defects(t *testing.T) {
	t.Cleanup(func() { mgVerifyNoLeaks(t) })
	client := proofs.OpenOracle(t)

	cases := buildAll14MutationGateCases()
	if len(cases) != 15 {
		t.Fatalf("expected exactly 15 mandatory domain mutants, got %d", len(cases))
	}

	if err := runMutationGate(t, client, cases); err != nil {
		t.Fatalf("15-mutant adversarial gate failed: %v", err)
	}

	// Companion sub-defect checks:
	// (a) Verify the remaining two COW frontier defects (draining during activeCut != 0
	//     and advancing S on custody release error) are also killed.
	// (b) Verify early meta write before dependency-file sync (not only index sync) is killed,
	//     and verify the clean fence-order evaluator accepts a valid ordinary ack trace
	//     (proving it is not a trivially always-rejecting stub).
	companionCases := []mutationGateCase{
		{
			Name:       "capsule-cleanup-refusal-lower-blocks-higher-valid",
			Domain:     "capsule_storeid",
			Op:         "select_candidate_set",
			VectorName: "cand_cleanup_refused_lower_blocks_higher_valid",
			EvalClean: func(_ testing.TB, in json.RawMessage) (json.RawMessage, error) {
				return mgEvalSelectCandidateSet(in, false)
			},
			EvalMutant: func(_ testing.TB, in json.RawMessage) (json.RawMessage, error) {
				return mgEvalSelectCandidateSet(in, true)
			},
		},
		{
			Name:       "cow-drain-during-active-cut",
			Domain:     "cow_prefix",
			Op:         "run_trace",
			VectorName: "active_cut_blocks_drain_and_abandon_resumes",
			EvalClean: func(_ testing.TB, in json.RawMessage) (json.RawMessage, error) {
				return mgEvalCOWTrace(in, mgCOWMutNone)
			},
			EvalMutant: func(_ testing.TB, in json.RawMessage) (json.RawMessage, error) {
				return mgEvalCOWTrace(in, mgCOWMutDrainDuringActiveCut)
			},
		},
		{
			Name:       "cow-advance-s-on-custody-error",
			Domain:     "cow_prefix",
			Op:         "run_trace",
			VectorName: "release_failure_poisons_freezes_S_and_no_double_release",
			EvalClean: func(_ testing.TB, in json.RawMessage) (json.RawMessage, error) {
				return mgEvalCOWTrace(in, mgCOWMutNone)
			},
			EvalMutant: func(_ testing.TB, in json.RawMessage) (json.RawMessage, error) {
				return mgEvalCOWTrace(in, mgCOWMutAdvanceSOnCustodyErr)
			},
		},
		{
			Name:       "crc-wrong-header-cancel-shift-page-checksum",
			Domain:     "crc",
			Op:         "page_checksum",
			VectorName: "page_checksum_64b_nonzero_hdr",
			EvalClean: func(_ testing.TB, in json.RawMessage) (json.RawMessage, error) {
				return mgEvalCRCPageChecksumCancelShift(in, false)
			},
			EvalMutant: func(_ testing.TB, in json.RawMessage) (json.RawMessage, error) {
				return mgEvalCRCPageChecksumCancelShift(in, true)
			},
		},
		{
			Name:       "crash-protocol-early-meta-before-dep-sync",
			Domain:     "crash_protocol",
			Op:         "check_observed_evidence",
			VectorName: "evidence_neg_early_meta_before_dep_sync",
			EvalClean: func(_ testing.TB, in json.RawMessage) (json.RawMessage, error) {
				return mgEvalObservedEvidenceFenceOrder(in, false)
			},
			EvalMutant: func(_ testing.TB, in json.RawMessage) (json.RawMessage, error) {
				return mgEvalObservedEvidenceFenceOrder(in, true)
			},
		},
		{
			Name:       "compaction-backend-stale-decide-starvation",
			Domain:     "compaction_liveness",
			Op:         "decide_stale_audit",
			VectorName: "decide_autonomous_backend_backlog_zero_stale_audit",
			EvalClean: func(_ testing.TB, in json.RawMessage) (json.RawMessage, error) {
				return mgEvalCompactionDecideStaleAudit(in, false)
			},
			EvalMutant: func(_ testing.TB, in json.RawMessage) (json.RawMessage, error) {
				return mgEvalCompactionDecideStaleAudit(in, true)
			},
		},
		{
			Name:       "twig-find-child-range-off-by-one",
			Domain:     twigFrontiersDomain,
			Op:         "find_child_range",
			VectorName: "find_child_range_overlapping_multi_page_single_child",
			EvalClean: func(_ testing.TB, in json.RawMessage) (json.RawMessage, error) {
				return tfEvalFindChildRange(in, tfMutNone)
			},
			EvalMutant: func(_ testing.TB, in json.RawMessage) (json.RawMessage, error) {
				return tfEvalFindChildRange(in, tfMutFindChildRangeOffByOne)
			},
		},
	}
	if err := runMutationGate(t, client, companionCases); err != nil {
		t.Fatalf("companion sub-defect mutation gate failed: %v", err)
	}

	// Positive control for CrashProtocol clean evaluator: must accept a valid trace.
	crashVecs := proofs.LoadVectorFile(t, client, "crash_protocol")
	foundValidTrace := false
	for _, v := range crashVecs {
		if v.Name != "evidence_durable_ordinary_ack" {
			continue
		}
		foundValidTrace = true
		cleanValid, err := mgEvalObservedEvidenceFenceOrder(v.Input, false)
		if err != nil {
			t.Fatalf("clean CrashProtocol evaluator failed on valid trace: %v", err)
		}
		ok, err := mgDefaultJSONMatch(v.Expected, cleanValid)
		if err != nil || !ok {
			t.Fatalf("clean CrashProtocol evaluator disagreed on valid trace:\n  want: %s\n  got:  %s (err=%v)",
				string(v.Expected), string(cleanValid), err)
		}
	}
	if !foundValidTrace {
		t.Fatal("missing golden vector evidence_durable_ordinary_ack for CrashProtocol positive control")
	}

	t.Logf("killed 15/15 mandatory domain mutants (+ %d companion sub-defects; live_lean=%t)", len(companionCases), client != nil)
}

// TestMutationGateDetectsUncaughtMutant is the RED-to-GREEN meta-control proving
// runMutationGate itself fails loudly when:
//  1. an uncaught mutant (clean evaluator passed as a mutant) survives,
//  2. a clean baseline diverges from the Lean oracle (anti-tautology guard), or
//  3. a mutant errors out instead of diverging semantically.
func TestMutationGateDetectsUncaughtMutant(t *testing.T) {
	t.Cleanup(func() { mgVerifyNoLeaks(t) })
	client := proofs.OpenOracle(t)

	base := buildAll14MutationGateCases()[0] // capsule-older-valid-selected

	t.Run("uncaught_clean_mutant_fails_gate", func(t *testing.T) {
		uncaught := base
		uncaught.Name = "meta-uncaught-clean-mutant"
		uncaught.EvalMutant = base.EvalClean

		err := runMutationGate(t, client, []mutationGateCase{uncaught})
		if err == nil {
			t.Fatal("expected runMutationGate to fail when a clean evaluator is passed as a mutant, got nil")
		}
		if !strings.Contains(err.Error(), uncaught.Name) || !strings.Contains(err.Error(), "SURVIVED") {
			t.Fatalf("expected error naming %q and SURVIVED, got: %v", uncaught.Name, err)
		}
	})

	t.Run("broken_clean_baseline_fails_gate", func(t *testing.T) {
		brokenClean := base
		brokenClean.Name = "meta-broken-clean-baseline"
		brokenClean.EvalClean = base.EvalMutant

		err := runMutationGate(t, client, []mutationGateCase{brokenClean})
		if err == nil {
			t.Fatal("expected runMutationGate to fail when clean baseline diverges from Lean oracle, got nil")
		}
		if !strings.Contains(err.Error(), brokenClean.Name) || !strings.Contains(err.Error(), "clean baseline DIVERGED") {
			t.Fatalf("expected error naming %q and clean baseline DIVERGED, got: %v", brokenClean.Name, err)
		}
	})

	t.Run("mutant_execution_error_not_counted_as_kill", func(t *testing.T) {
		errMutant := base
		errMutant.Name = "meta-mutant-exec-error"
		errMutant.EvalMutant = func(testing.TB, json.RawMessage) (json.RawMessage, error) {
			return nil, errors.New("simulated rpc/json decode error")
		}

		err := runMutationGate(t, client, []mutationGateCase{errMutant})
		if err == nil {
			t.Fatal("expected runMutationGate to reject mutant execution error instead of counting it as a kill, got nil")
		}
		if !strings.Contains(err.Error(), errMutant.Name) || !strings.Contains(err.Error(), "execution error") {
			t.Fatalf("expected error naming %q and execution error, got: %v", errMutant.Name, err)
		}
	})
}
