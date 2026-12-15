package db

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"

	"treedb.dev/internal/commitlog"
	"treedb.dev/internal/proofs"
)

const (
	commandWALOracleDomain = "command_wal"
	commandWALOracleOp     = "classify_v2"
)

type commandWALV2OracleFrame struct {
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

type commandWALV2OracleInput struct {
	Applied     uint64                    `json:"applied"`
	MissingRIDs []uint64                  `json:"missing_rids,omitempty"`
	Frames      []commandWALV2OracleFrame `json:"frames"`
}

type commandWALV2OracleFrameRef struct {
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

type commandWALV2OracleDiagnostic struct {
	DurableFrontier     uint64 `json:"durable_frontier"`
	FirstDiscardedLSN   uint64 `json:"first_discarded_lsn"`
	DiscardedFrameCount uint64 `json:"discarded_frame_count"`
	MissingRIDCount     uint64 `json:"missing_rid_count"`
	DiscardedBytes      uint64 `json:"discarded_bytes"`
	SourceSegment       string `json:"source_segment"`
}

type commandWALV2OracleOutput struct {
	Status          string                        `json:"status"`
	ErrorClass      string                        `json:"error_class,omitempty"`
	DurableFrontier uint64                        `json:"durable_frontier,omitempty"`
	CompletePrefix  []commandWALV2OracleFrameRef  `json:"complete_prefix,omitempty"`
	DiscardSuffix   []commandWALV2OracleFrameRef  `json:"discard_suffix,omitempty"`
	Diagnostic      *commandWALV2OracleDiagnostic `json:"diagnostic,omitempty"`
}

type commandWALV2ClassifierFn func(frames []commandWALV2PhysicalFrame, applied uint64, hasRID func(uint64) bool) (commandWALV2Classification, error)

func segmentBasename(lane int, segSeq uint64) string {
	return fmt.Sprintf("commit-l%d-%06d.log", lane, segSeq)
}

func buildPhysicalFramesFromOracleInput(in commandWALV2OracleInput) ([]commandWALV2PhysicalFrame, func(uint64) bool) {
	missingSet := make(map[uint64]struct{}, len(in.MissingRIDs))
	for _, rid := range in.MissingRIDs {
		missingSet[rid] = struct{}{}
	}
	frames := make([]commandWALV2PhysicalFrame, len(in.Frames))
	for i, f := range in.Frames {
		kind := commitlog.CommandKindRawKVBatch
		if f.Kind == "durablePrefixBarrier" {
			kind = commitlog.CommandKindDurablePrefixBarrier
		}
		frames[i] = commandWALV2PhysicalFrame{
			Envelope: commitlog.CommandEnvelope{
				Version:         f.Version,
				DurabilityClass: commitlog.CommandDurabilityClass(f.DurabilityClass),
				LSN:             f.LSN,
				Kind:            kind,
				Scope:           commitlog.CommandScopeRawKV,
				PayloadFormat:   commitlog.PayloadFormatRawKVBatchV1,
			},
			Coordinate: commandWALV2Coordinate{
				Lane:            f.Lane,
				SegmentSequence: f.SegSeq,
				StartOffset:     f.StartOffset,
				EndOffset:       f.EndOffset,
				SourceSegment:   f.SourceSegment,
			},
			RequiredRIDs: append([]uint64(nil), f.RequiredRIDs...),
			Incomplete:   f.Incomplete,
		}
	}
	hasRID := func(rid uint64) bool {
		_, missing := missingSet[rid]
		return !missing
	}
	return frames, hasRID
}

func clonePhysicalFrames(frames []commandWALV2PhysicalFrame) []commandWALV2PhysicalFrame {
	if frames == nil {
		return nil
	}
	out := make([]commandWALV2PhysicalFrame, len(frames))
	for i := range frames {
		out[i] = frames[i]
		if frames[i].RequiredRIDs != nil {
			out[i].RequiredRIDs = append([]uint64(nil), frames[i].RequiredRIDs...)
		}
	}
	return out
}

func frameRefsFromPhysical(frames []commandWALV2PhysicalFrame) []commandWALV2OracleFrameRef {
	out := make([]commandWALV2OracleFrameRef, len(frames))
	for i, f := range frames {
		kind := "normal"
		if f.Envelope.Kind == commitlog.CommandKindDurablePrefixBarrier {
			kind = "durablePrefixBarrier"
		}
		out[i] = commandWALV2OracleFrameRef{
			LSN:             f.Envelope.LSN,
			Lane:            f.Coordinate.Lane,
			SegSeq:          f.Coordinate.SegmentSequence,
			StartOffset:     f.Coordinate.StartOffset,
			EndOffset:       f.Coordinate.EndOffset,
			Incomplete:      f.Incomplete,
			DurabilityClass: uint16(f.Envelope.DurabilityClass),
			Kind:            kind,
			SourceSegment:   f.Coordinate.SourceSegment,
		}
	}
	return out
}

func classifyGoErrorClass(err error) (string, error) {
	switch {
	case errors.Is(err, commitlog.ErrCorrupt):
		return "corrupt", nil
	case errors.Is(err, ErrCommandWALAppliedLSNNonContig):
		return "non_contiguous", nil
	case errors.Is(err, ErrCommandWALMissingValueLogRID):
		return "missing_rid", nil
	default:
		return "", fmt.Errorf("unexpected error sentinel: %v", err)
	}
}

func evalGoClassifier(fn commandWALV2ClassifierFn, in commandWALV2OracleInput) (commandWALV2OracleOutput, bool, error) {
	frames, hasRID := buildPhysicalFramesFromOracleInput(in)
	orig := clonePhysicalFrames(frames)
	res, err := fn(frames, in.Applied, hasRID)
	mutated := !reflect.DeepEqual(frames, orig)
	if err != nil {
		errClass, mapErr := classifyGoErrorClass(err)
		if mapErr != nil {
			return commandWALV2OracleOutput{}, mutated, mapErr
		}
		return commandWALV2OracleOutput{
			Status:     "error",
			ErrorClass: errClass,
		}, mutated, nil
	}
	return commandWALV2OracleOutput{
		Status:          "ok",
		DurableFrontier: res.DurableFrontier,
		CompletePrefix:  frameRefsFromPhysical(res.CompletePrefix),
		DiscardSuffix:   frameRefsFromPhysical(res.DiscardSuffix),
		Diagnostic: &commandWALV2OracleDiagnostic{
			DurableFrontier:     res.Diagnostic.DurableFrontier,
			FirstDiscardedLSN:   res.Diagnostic.FirstDiscardedLSN,
			DiscardedFrameCount: res.Diagnostic.DiscardedFrameCount,
			MissingRIDCount:     res.Diagnostic.MissingRIDCount,
			DiscardedBytes:      res.Diagnostic.DiscardedBytes,
			SourceSegment:       filepath.ToSlash(res.Diagnostic.SourceSegment),
		},
	}, mutated, nil
}

func evalLeanOracle(client *proofs.OracleClient, in commandWALV2OracleInput) (commandWALV2OracleOutput, json.RawMessage, error) {
	raw, err := client.Call(commandWALOracleDomain, commandWALOracleOp, in)
	if err != nil {
		return commandWALV2OracleOutput{}, nil, err
	}
	var out commandWALV2OracleOutput
	if err := json.Unmarshal(raw, &out); err != nil {
		return commandWALV2OracleOutput{}, raw, fmt.Errorf("decode lean output %s: %w", string(raw), err)
	}
	if out.Status == "ok" {
		if out.CompletePrefix == nil {
			out.CompletePrefix = []commandWALV2OracleFrameRef{}
		}
		if out.DiscardSuffix == nil {
			out.DiscardSuffix = []commandWALV2OracleFrameRef{}
		}
	}
	return out, raw, nil
}

func oracleOutputsEqual(a, b commandWALV2OracleOutput) bool {
	return reflect.DeepEqual(a, b)
}

func shrinkCommandWALInput(in commandWALV2OracleInput) []commandWALV2OracleInput {
	var cands []commandWALV2OracleInput
	// 1. Drop individual frames.
	for i := range in.Frames {
		nextFrames := make([]commandWALV2OracleFrame, 0, len(in.Frames)-1)
		nextFrames = append(nextFrames, in.Frames[:i]...)
		nextFrames = append(nextFrames, in.Frames[i+1:]...)
		cands = append(cands, commandWALV2OracleInput{
			Applied:     in.Applied,
			MissingRIDs: in.MissingRIDs,
			Frames:      nextFrames,
		})
	}
	// 2. Drop individual request-wide missing RIDs.
	for i := range in.MissingRIDs {
		nextMissing := make([]uint64, 0, len(in.MissingRIDs)-1)
		nextMissing = append(nextMissing, in.MissingRIDs[:i]...)
		nextMissing = append(nextMissing, in.MissingRIDs[i+1:]...)
		cands = append(cands, commandWALV2OracleInput{
			Applied:     in.Applied,
			MissingRIDs: nextMissing,
			Frames:      in.Frames,
		})
	}
	// 3. Shrink Applied towards 0 (unless near MaxUint64 boundary).
	if in.Applied > 0 && in.Applied < math.MaxUint64-4 {
		cands = append(cands, commandWALV2OracleInput{
			Applied:     0,
			MissingRIDs: in.MissingRIDs,
			Frames:      in.Frames,
		})
	}
	// 4. Simplify per-frame fields (RIDs, offsets, lane, seg_seq).
	for i := range in.Frames {
		f := in.Frames[i]
		if len(f.RequiredRIDs) > 1 {
			cp := append([]commandWALV2OracleFrame(nil), in.Frames...)
			cp[i].RequiredRIDs = f.RequiredRIDs[:1]
			cands = append(cands, commandWALV2OracleInput{
				Applied:     in.Applied,
				MissingRIDs: in.MissingRIDs,
				Frames:      cp,
			})
		}
		if f.Lane > 0 {
			cp := append([]commandWALV2OracleFrame(nil), in.Frames...)
			cp[i].Lane = 0
			cands = append(cands, commandWALV2OracleInput{
				Applied:     in.Applied,
				MissingRIDs: in.MissingRIDs,
				Frames:      cp,
			})
		}
		if f.SegSeq > 1 {
			cp := append([]commandWALV2OracleFrame(nil), in.Frames...)
			cp[i].SegSeq = 1
			cands = append(cands, commandWALV2OracleInput{
				Applied:     in.Applied,
				MissingRIDs: in.MissingRIDs,
				Frames:      cp,
			})
		}
		if f.StartOffset > 0 {
			cp := append([]commandWALV2OracleFrame(nil), in.Frames...)
			cp[i].StartOffset = 0
			cands = append(cands, commandWALV2OracleInput{
				Applied:     in.Applied,
				MissingRIDs: in.MissingRIDs,
				Frames:      cp,
			})
		}
	}
	return cands
}

func checkCaseAgainstLean(t *testing.T, client *proofs.OracleClient, in commandWALV2OracleInput) {
	t.Helper()
	goOut, mutated, err := evalGoClassifier(classifyCommandWALV2Frames, in)
	if err != nil {
		t.Fatalf("go classifier error: %v (input=%+v)", err, in)
	}
	if mutated {
		t.Fatalf("classifyCommandWALV2Frames mutated input slice (input=%+v)", in)
	}
	leanOut, leanRaw, err := evalLeanOracle(client, in)
	if err != nil {
		t.Fatalf("lean oracle error: %v", err)
	}
	if oracleOutputsEqual(goOut, leanOut) {
		return
	}

	// Divergence found: shrink deterministically and emit counterexample scaffold.
	minIn, steps := proofs.Shrink(in, shrinkCommandWALInput, func(cand commandWALV2OracleInput) bool {
		g, m, gErr := evalGoClassifier(classifyCommandWALV2Frames, cand)
		if gErr != nil || m {
			return true
		}
		l, _, lErr := evalLeanOracle(client, cand)
		if lErr != nil {
			return false
		}
		return !oracleOutputsEqual(g, l)
	}, 200)

	minGo, _, _ := evalGoClassifier(classifyCommandWALV2Frames, minIn)
	_, minLeanRaw, _ := evalLeanOracle(client, minIn)
	if len(minLeanRaw) == 0 {
		minLeanRaw = leanRaw
	}
	minInJSON, _ := json.Marshal(minIn)
	minGoJSON, _ := json.Marshal(minGo)
	scaffold := proofs.FormatCounterexampleScaffold(commandWALOracleDomain, commandWALOracleOp, minInJSON, minLeanRaw, minGoJSON)
	t.Fatalf("Go vs Lean divergence (shrunk in %d steps):\n%s", steps, scaffold)
}

func makeSeedVector(name string, in commandWALV2OracleInput) proofs.GoldenVector {
	b, err := json.Marshal(in)
	if err != nil {
		panic(err)
	}
	return proofs.GoldenVector{
		Name:  name,
		Op:    commandWALOracleOp,
		Input: b,
	}
}

func commandWALSeedVectors() []proofs.GoldenVector {
	return []proofs.GoldenVector{
		makeSeedVector("empty_frames_preserves_applied_frontier", commandWALV2OracleInput{
			Applied: 7,
			Frames:  []commandWALV2OracleFrame{},
		}),
		makeSeedVector("preflight_bad_version_corrupt", commandWALV2OracleInput{
			Applied: 0,
			Frames: []commandWALV2OracleFrame{
				{Version: 1, DurabilityClass: 1, Kind: "normal", LSN: 1, Lane: 0, SegSeq: 1, StartOffset: 0, EndOffset: 64, SourceSegment: "commit-l0-000001.log"},
			},
		}),
		makeSeedVector("preflight_bad_durability_class_corrupt", commandWALV2OracleInput{
			Applied: 0,
			Frames: []commandWALV2OracleFrame{
				{Version: 2, DurabilityClass: 3, Kind: "normal", LSN: 1, Lane: 0, SegSeq: 1, StartOffset: 0, EndOffset: 64, SourceSegment: "commit-l0-000001.log"},
			},
		}),
		makeSeedVector("preflight_relaxed_barrier_corrupt", commandWALV2OracleInput{
			Applied: 0,
			Frames: []commandWALV2OracleFrame{
				{Version: 2, DurabilityClass: 2, Kind: "durablePrefixBarrier", LSN: 1, Lane: 0, SegSeq: 1, StartOffset: 0, EndOffset: 64, SourceSegment: "commit-l0-000001.log"},
			},
		}),
		makeSeedVector("preflight_barrier_with_required_rid_corrupt", commandWALV2OracleInput{
			Applied: 0,
			Frames: []commandWALV2OracleFrame{
				{Version: 2, DurabilityClass: 1, Kind: "durablePrefixBarrier", LSN: 1, Lane: 0, SegSeq: 1, StartOffset: 0, EndOffset: 64, SourceSegment: "commit-l0-000001.log", RequiredRIDs: []uint64{42}},
			},
		}),
		makeSeedVector("multilane_out_of_order_durable_recovered", commandWALV2OracleInput{
			Applied: 0,
			Frames: []commandWALV2OracleFrame{
				{Version: 2, DurabilityClass: 1, Kind: "normal", LSN: 2, Lane: 1, SegSeq: 1, StartOffset: 0, EndOffset: 100, SourceSegment: "commit-l1-000001.log"},
				{Version: 2, DurabilityClass: 1, Kind: "normal", LSN: 1, Lane: 0, SegSeq: 1, StartOffset: 0, EndOffset: 100, SourceSegment: "commit-l0-000001.log"},
			},
		}),
		makeSeedVector("equal_lsn_coordinate_tiebreaker_lane", commandWALV2OracleInput{
			Applied: 0,
			Frames: []commandWALV2OracleFrame{
				{Version: 2, DurabilityClass: 2, Kind: "normal", LSN: 1, Lane: 1, SegSeq: 1, StartOffset: 0, EndOffset: 120, Incomplete: true, SourceSegment: "commit-l1-000001.log"},
				{Version: 2, DurabilityClass: 2, Kind: "normal", LSN: 1, Lane: 0, SegSeq: 1, StartOffset: 0, EndOffset: 100, Incomplete: false, SourceSegment: "commit-l0-000001.log"},
			},
		}),
		makeSeedVector("same_coordinate_complete_and_incomplete_identity", commandWALV2OracleInput{
			Applied: 0,
			Frames: []commandWALV2OracleFrame{
				{Version: 2, DurabilityClass: 2, Kind: "normal", LSN: 1, Lane: 0, SegSeq: 1, StartOffset: 0, EndOffset: 100, Incomplete: false, SourceSegment: "commit-l0-000001.log"},
				{Version: 2, DurabilityClass: 2, Kind: "normal", LSN: 1, Lane: 0, SegSeq: 1, StartOffset: 0, EndOffset: 100, Incomplete: true, SourceSegment: "commit-l0-000001.log"},
			},
		}),
		makeSeedVector("relaxed_suffix_above_durable_frontier_unique_missing_rids", commandWALV2OracleInput{
			Applied:     0,
			MissingRIDs: []uint64{41, 42},
			Frames: []commandWALV2OracleFrame{
				{Version: 2, DurabilityClass: 1, Kind: "normal", LSN: 1, Lane: 0, SegSeq: 1, StartOffset: 0, EndOffset: 100, SourceSegment: "commit-l0-000001.log"},
				{Version: 2, DurabilityClass: 2, Kind: "normal", LSN: 3, Lane: 1, SegSeq: 1, StartOffset: 0, EndOffset: 120, SourceSegment: "commit-l1-000001.log", RequiredRIDs: []uint64{41, 41}},
				{Version: 2, DurabilityClass: 2, Kind: "normal", LSN: 4, Lane: 0, SegSeq: 1, StartOffset: 100, EndOffset: 220, SourceSegment: "commit-l0-000001.log", RequiredRIDs: []uint64{41, 42}},
			},
		}),
		makeSeedVector("incomplete_durable_frame_above_frontier_corrupt", commandWALV2OracleInput{
			Applied: 0,
			Frames: []commandWALV2OracleFrame{
				{Version: 2, DurabilityClass: 1, Kind: "normal", LSN: 1, Lane: 0, SegSeq: 1, StartOffset: 0, EndOffset: 100, Incomplete: true, SourceSegment: "commit-l0-000001.log"},
			},
		}),
		makeSeedVector("missing_rid_at_durable_horizon_rejected", commandWALV2OracleInput{
			Applied:     0,
			MissingRIDs: []uint64{41},
			Frames: []commandWALV2OracleFrame{
				{Version: 2, DurabilityClass: 1, Kind: "normal", LSN: 1, Lane: 0, SegSeq: 1, StartOffset: 0, EndOffset: 100, SourceSegment: "commit-l0-000001.log"},
				{Version: 2, DurabilityClass: 2, Kind: "normal", LSN: 2, Lane: 1, SegSeq: 1, StartOffset: 0, EndOffset: 120, SourceSegment: "commit-l1-000001.log", RequiredRIDs: []uint64{41}},
				{Version: 2, DurabilityClass: 1, Kind: "durablePrefixBarrier", LSN: 3, Lane: 0, SegSeq: 1, StartOffset: 100, EndOffset: 180, SourceSegment: "commit-l0-000001.log"},
			},
		}),
		makeSeedVector("gap_within_durable_horizon_non_contiguous", commandWALV2OracleInput{
			Applied: 0,
			Frames: []commandWALV2OracleFrame{
				{Version: 2, DurabilityClass: 1, Kind: "normal", LSN: 1, Lane: 0, SegSeq: 1, StartOffset: 0, EndOffset: 100, SourceSegment: "commit-l0-000001.log"},
				{Version: 2, DurabilityClass: 1, Kind: "normal", LSN: 3, Lane: 1, SegSeq: 1, StartOffset: 0, EndOffset: 100, SourceSegment: "commit-l1-000001.log"},
			},
		}),
		makeSeedVector("duplicate_within_durable_horizon_non_contiguous", commandWALV2OracleInput{
			Applied: 0,
			Frames: []commandWALV2OracleFrame{
				{Version: 2, DurabilityClass: 1, Kind: "normal", LSN: 1, Lane: 0, SegSeq: 1, StartOffset: 0, EndOffset: 100, SourceSegment: "commit-l0-000001.log"},
				{Version: 2, DurabilityClass: 2, Kind: "normal", LSN: 2, Lane: 0, SegSeq: 1, StartOffset: 100, EndOffset: 200, SourceSegment: "commit-l0-000001.log"},
				{Version: 2, DurabilityClass: 1, Kind: "normal", LSN: 2, Lane: 1, SegSeq: 1, StartOffset: 0, EndOffset: 100, SourceSegment: "commit-l1-000001.log"},
			},
		}),
		makeSeedVector("applied_prefix_skipped_and_preserved_in_complete_prefix", commandWALV2OracleInput{
			Applied:     5,
			MissingRIDs: []uint64{9},
			Frames: []commandWALV2OracleFrame{
				{Version: 2, DurabilityClass: 2, Kind: "normal", LSN: 4, Lane: 0, SegSeq: 1, StartOffset: 0, EndOffset: 80, Incomplete: true, SourceSegment: "commit-l0-000001.log", RequiredRIDs: []uint64{9}},
				{Version: 2, DurabilityClass: 2, Kind: "normal", LSN: 5, Lane: 0, SegSeq: 1, StartOffset: 80, EndOffset: 160, SourceSegment: "commit-l0-000001.log"},
				{Version: 2, DurabilityClass: 2, Kind: "normal", LSN: 6, Lane: 0, SegSeq: 1, StartOffset: 160, EndOffset: 240, SourceSegment: "commit-l0-000001.log"},
			},
		}),
		makeSeedVector("uint64_max_applied_all_frames_already_applied", commandWALV2OracleInput{
			Applied: math.MaxUint64,
			Frames: []commandWALV2OracleFrame{
				{Version: 2, DurabilityClass: 1, Kind: "normal", LSN: math.MaxUint64, Lane: 0, SegSeq: 1, StartOffset: 0, EndOffset: 100, SourceSegment: "commit-l0-000001.log"},
			},
		}),
		makeSeedVector("uint64_max_lsn_relaxed_duplicate_above_frontier", commandWALV2OracleInput{
			Applied: math.MaxUint64 - 1,
			Frames: []commandWALV2OracleFrame{
				{Version: 2, DurabilityClass: 2, Kind: "normal", LSN: math.MaxUint64, Lane: 0, SegSeq: 1, StartOffset: 0, EndOffset: 100, SourceSegment: "commit-l0-000001.log"},
				{Version: 2, DurabilityClass: 2, Kind: "normal", LSN: math.MaxUint64, Lane: 1, SegSeq: 1, StartOffset: 0, EndOffset: 120, SourceSegment: "commit-l1-000001.log"},
			},
		}),
		makeSeedVector("discarded_bytes_uint64_wrap_exact_zero", commandWALV2OracleInput{
			Applied: 0,
			Frames: []commandWALV2OracleFrame{
				{Version: 2, DurabilityClass: 2, Kind: "normal", LSN: 2, Lane: 0, SegSeq: 1, StartOffset: 0, EndOffset: math.MaxInt64, SourceSegment: "commit-l0-000001.log"},
				{Version: 2, DurabilityClass: 2, Kind: "normal", LSN: 3, Lane: 1, SegSeq: 1, StartOffset: 0, EndOffset: math.MaxInt64, SourceSegment: "commit-l1-000001.log"},
				{Version: 2, DurabilityClass: 2, Kind: "normal", LSN: 4, Lane: 2, SegSeq: 1, StartOffset: 0, EndOffset: 2, SourceSegment: "commit-l2-000001.log"},
			},
		}),
		makeSeedVector("source_segment_abs_path_normalized_in_diagnostic", commandWALV2OracleInput{
			Applied: 0,
			Frames: []commandWALV2OracleFrame{
				{Version: 2, DurabilityClass: 2, Kind: "normal", LSN: 2, Lane: 0, SegSeq: 1, StartOffset: 0, EndOffset: 100, SourceSegment: "/data/wal/commit-l0-000001.log"},
			},
		}),
		makeSeedVector("source_segment_rel_path_normalized_in_diagnostic", commandWALV2OracleInput{
			Applied: 0,
			Frames: []commandWALV2OracleFrame{
				{Version: 2, DurabilityClass: 2, Kind: "normal", LSN: 2, Lane: 0, SegSeq: 2, StartOffset: 0, EndOffset: 100, SourceSegment: "wal/commit-l0-000002.log"},
			},
		}),
		makeSeedVector("source_segment_trailing_slash_normalized_in_diagnostic", commandWALV2OracleInput{
			Applied: 0,
			Frames: []commandWALV2OracleFrame{
				{Version: 2, DurabilityClass: 2, Kind: "normal", LSN: 2, Lane: 0, SegSeq: 3, StartOffset: 0, EndOffset: 100, SourceSegment: "wal/commit-l0-000003.log/"},
			},
		}),
		makeSeedVector("source_segment_empty_normalizes_to_dot", commandWALV2OracleInput{
			Applied: 0,
			Frames: []commandWALV2OracleFrame{
				{Version: 2, DurabilityClass: 2, Kind: "normal", LSN: 2, Lane: 0, SegSeq: 1, StartOffset: 0, EndOffset: 100, SourceSegment: ""},
			},
		}),
		makeSeedVector("source_segment_all_slashes_normalizes_to_root", commandWALV2OracleInput{
			Applied: 0,
			Frames: []commandWALV2OracleFrame{
				{Version: 2, DurabilityClass: 2, Kind: "normal", LSN: 2, Lane: 0, SegSeq: 1, StartOffset: 0, EndOffset: 100, SourceSegment: "///"},
			},
		}),
	}
}

func TestClassifyCommandWALV2LeanDifferential(t *testing.T) {
	client := proofs.OpenOracle(t)

	t.Run("GoldenVectors", func(t *testing.T) {
		vectors := proofs.CheckOrUpdateVectors(t, client, commandWALOracleDomain, commandWALSeedVectors())
		if len(vectors) == 0 {
			t.Fatalf("expected non-empty golden vectors")
		}
		for _, v := range vectors {
			var in commandWALV2OracleInput
			if err := json.Unmarshal(v.Input, &in); err != nil {
				t.Fatalf("vector %q: decode input: %v", v.Name, err)
			}
			var want commandWALV2OracleOutput
			if err := json.Unmarshal(v.Expected, &want); err != nil {
				t.Fatalf("vector %q: decode expected: %v", v.Name, err)
			}
			if want.Status == "ok" {
				if want.CompletePrefix == nil {
					want.CompletePrefix = []commandWALV2OracleFrameRef{}
				}
				if want.DiscardSuffix == nil {
					want.DiscardSuffix = []commandWALV2OracleFrameRef{}
				}
			}
			got, mutated, err := evalGoClassifier(classifyCommandWALV2Frames, in)
			if err != nil {
				t.Fatalf("vector %q: go classifier error: %v", v.Name, err)
			}
			if mutated {
				t.Fatalf("vector %q: classifyCommandWALV2Frames mutated input slice", v.Name)
			}
			if !oracleOutputsEqual(got, want) {
				gotJSON, _ := json.Marshal(got)
				t.Fatalf("vector %q mismatch:\n  go:   %s\n  want: %s", v.Name, string(gotJSON), string(v.Expected))
			}
		}
	})

	t.Run("Uint64Boundary", func(t *testing.T) {
		cases := []commandWALV2OracleInput{
			{
				Applied: math.MaxUint64,
				Frames:  []commandWALV2OracleFrame{},
			},
			{
				Applied: math.MaxUint64,
				Frames: []commandWALV2OracleFrame{
					{Version: 2, DurabilityClass: 1, Kind: "normal", LSN: math.MaxUint64, Lane: 0, SegSeq: 1, StartOffset: 0, EndOffset: 100, SourceSegment: "commit-l0-000001.log"},
					{Version: 2, DurabilityClass: 2, Kind: "normal", LSN: math.MaxUint64, Lane: 1, SegSeq: 1, StartOffset: 0, EndOffset: 120, Incomplete: true, SourceSegment: "commit-l1-000001.log"},
				},
			},
			{
				Applied: math.MaxUint64 - 1,
				Frames: []commandWALV2OracleFrame{
					{Version: 2, DurabilityClass: 2, Kind: "normal", LSN: math.MaxUint64, Lane: 0, SegSeq: 1, StartOffset: 0, EndOffset: 100, SourceSegment: "commit-l0-000001.log"},
					{Version: 2, DurabilityClass: 2, Kind: "normal", LSN: math.MaxUint64, Lane: 1, SegSeq: 1, StartOffset: 0, EndOffset: 120, SourceSegment: "commit-l1-000001.log"},
				},
			},
			{
				Applied: math.MaxUint64 - 1,
				Frames: []commandWALV2OracleFrame{
					{Version: 2, DurabilityClass: 2, Kind: "normal", LSN: math.MaxUint64, Lane: 0, SegSeq: 1, StartOffset: 0, EndOffset: 100, SourceSegment: "commit-l0-000001.log"},
					{Version: 2, DurabilityClass: 2, Kind: "normal", LSN: math.MaxUint64, Lane: 1, SegSeq: 1, StartOffset: 0, EndOffset: 120, Incomplete: true, SourceSegment: "commit-l1-000001.log"},
				},
			},
			{
				Applied: math.MaxUint64 - 1,
				Frames: []commandWALV2OracleFrame{
					{Version: 2, DurabilityClass: 1, Kind: "normal", LSN: math.MaxUint64, Lane: 0, SegSeq: 1, StartOffset: 0, EndOffset: 100, SourceSegment: "commit-l0-000001.log"},
					{Version: 2, DurabilityClass: 2, Kind: "normal", LSN: math.MaxUint64, Lane: 1, SegSeq: 1, StartOffset: 0, EndOffset: 120, SourceSegment: "commit-l1-000001.log"},
				},
			},
			// Three discarded relaxed frames with spans MaxInt64 + MaxInt64 + 2 == 2^64 (wraps to 0 in uint64).
			{
				Applied: 0,
				Frames: []commandWALV2OracleFrame{
					{Version: 2, DurabilityClass: 2, Kind: "normal", LSN: 2, Lane: 0, SegSeq: 1, StartOffset: 0, EndOffset: math.MaxInt64, SourceSegment: "commit-l0-000001.log"},
					{Version: 2, DurabilityClass: 2, Kind: "normal", LSN: 3, Lane: 1, SegSeq: 1, StartOffset: 0, EndOffset: math.MaxInt64, SourceSegment: "commit-l1-000001.log"},
					{Version: 2, DurabilityClass: 2, Kind: "normal", LSN: 4, Lane: 2, SegSeq: 1, StartOffset: 0, EndOffset: 2, SourceSegment: "commit-l2-000001.log"},
				},
			},
			// Three discarded relaxed frames with spans MaxInt64 + MaxInt64 + 5 == 2^64 + 3 (wraps to 3 in uint64).
			{
				Applied: 0,
				Frames: []commandWALV2OracleFrame{
					{Version: 2, DurabilityClass: 2, Kind: "normal", LSN: 2, Lane: 0, SegSeq: 1, StartOffset: 0, EndOffset: math.MaxInt64, SourceSegment: "commit-l0-000001.log"},
					{Version: 2, DurabilityClass: 2, Kind: "normal", LSN: 3, Lane: 1, SegSeq: 1, StartOffset: 0, EndOffset: math.MaxInt64, SourceSegment: "commit-l1-000001.log"},
					{Version: 2, DurabilityClass: 2, Kind: "normal", LSN: 4, Lane: 2, SegSeq: 1, StartOffset: 10, EndOffset: 15, SourceSegment: "commit-l2-000001.log"},
				},
			},
		}
		if client == nil {
			// Zero-Lean fallback: verify MaxUint64-1 relaxed duplicate and uint64 DiscardedBytes wraparound.
			out, mutated, err := evalGoClassifier(classifyCommandWALV2Frames, cases[2])
			if err != nil || mutated {
				t.Fatalf("uint64 boundary error=%v mutated=%v", err, mutated)
			}
			if out.Status != "ok" || len(out.CompletePrefix) != 1 || len(out.DiscardSuffix) != 1 || out.Diagnostic.FirstDiscardedLSN != math.MaxUint64 || out.Diagnostic.SourceSegment != "commit-l1-000001.log" {
				t.Fatalf("uint64 boundary unexpected output: %+v", out)
			}
			wrapOut, mutated, err := evalGoClassifier(classifyCommandWALV2Frames, cases[5])
			if err != nil || mutated {
				t.Fatalf("discarded_bytes wrap error=%v mutated=%v", err, mutated)
			}
			if wrapOut.Status != "ok" || wrapOut.Diagnostic.DiscardedFrameCount != 3 || wrapOut.Diagnostic.DiscardedBytes != 0 || wrapOut.Diagnostic.SourceSegment != "commit-l0-000001.log" {
				t.Fatalf("discarded_bytes wrap unexpected output: %+v", wrapOut)
			}
			return
		}
		for _, tc := range cases {
			checkCaseAgainstLean(t, client, tc)
		}
	})

	t.Run("SameCoordinateIdentity", func(t *testing.T) {
		completeFirst := commandWALV2OracleInput{
			Applied: 0,
			Frames: []commandWALV2OracleFrame{
				{Version: 2, DurabilityClass: 2, Kind: "normal", LSN: 1, Lane: 0, SegSeq: 1, StartOffset: 0, EndOffset: 100, Incomplete: false, SourceSegment: "commit-l0-000001.log"},
				{Version: 2, DurabilityClass: 2, Kind: "normal", LSN: 1, Lane: 0, SegSeq: 1, StartOffset: 0, EndOffset: 100, Incomplete: true, SourceSegment: "commit-l0-000001.log"},
			},
		}
		incompleteFirst := commandWALV2OracleInput{
			Applied: 0,
			Frames: []commandWALV2OracleFrame{
				{Version: 2, DurabilityClass: 2, Kind: "normal", LSN: 1, Lane: 0, SegSeq: 1, StartOffset: 0, EndOffset: 100, Incomplete: true, SourceSegment: "commit-l0-000001.log"},
				{Version: 2, DurabilityClass: 2, Kind: "normal", LSN: 1, Lane: 0, SegSeq: 1, StartOffset: 0, EndOffset: 100, Incomplete: false, SourceSegment: "commit-l0-000001.log"},
			},
		}
		if client == nil {
			outA, _, err := evalGoClassifier(classifyCommandWALV2Frames, completeFirst)
			if err != nil || len(outA.CompletePrefix) != 1 || outA.CompletePrefix[0].Incomplete || len(outA.DiscardSuffix) != 1 || !outA.DiscardSuffix[0].Incomplete {
				t.Fatalf("same-coordinate complete-first unexpected: out=%+v err=%v", outA, err)
			}
			outB, _, err := evalGoClassifier(classifyCommandWALV2Frames, incompleteFirst)
			if err != nil || len(outB.CompletePrefix) != 0 || len(outB.DiscardSuffix) != 2 || !outB.DiscardSuffix[0].Incomplete || outB.DiscardSuffix[1].Incomplete {
				t.Fatalf("same-coordinate incomplete-first unexpected: out=%+v err=%v", outB, err)
			}
			return
		}
		checkCaseAgainstLean(t, client, completeFirst)
		checkCaseAgainstLean(t, client, incompleteFirst)
	})

	t.Run("SourceSegmentBasenameNormalization", func(t *testing.T) {
		pathCases := []struct {
			name            string
			sourceSeg       string
			wantDiagBase    string
			wantRawDiagBase string
		}{
			{
				name:            "abs_path",
				sourceSeg:       "/data/wal/commit-l0-000001.log",
				wantDiagBase:    "commit-l0-000001.log",
				wantRawDiagBase: "commit-l0-000001.log",
			},
			{
				name:            "rel_path",
				sourceSeg:       "wal/commit-l0-000002.log",
				wantDiagBase:    "commit-l0-000002.log",
				wantRawDiagBase: "commit-l0-000002.log",
			},
			{
				name:            "trailing_slash",
				sourceSeg:       "wal/commit-l0-000003.log/",
				wantDiagBase:    "commit-l0-000003.log",
				wantRawDiagBase: "commit-l0-000003.log",
			},
			{
				name:            "empty_path",
				sourceSeg:       "",
				wantDiagBase:    ".",
				wantRawDiagBase: ".",
			},
			{
				name:            "all_slashes",
				sourceSeg:       "///",
				wantDiagBase:    "/",
				wantRawDiagBase: string(filepath.Separator),
			},
		}
		for _, tc := range pathCases {
			t.Run(tc.name, func(t *testing.T) {
				in := commandWALV2OracleInput{
					Applied: 0,
					Frames: []commandWALV2OracleFrame{
						{
							Version:         2,
							DurabilityClass: 2,
							Kind:            "normal",
							LSN:             1,
							Lane:            0,
							SegSeq:          1,
							StartOffset:     0,
							EndOffset:       80,
							SourceSegment:   tc.sourceSeg,
						},
						{
							Version:         2,
							DurabilityClass: 2,
							Kind:            "normal",
							LSN:             3,
							Lane:            0,
							SegSeq:          1,
							StartOffset:     80,
							EndOffset:       180,
							SourceSegment:   tc.sourceSeg,
						},
					},
				}
				frames, hasRID := buildPhysicalFramesFromOracleInput(in)
				rawRes, err := classifyCommandWALV2Frames(frames, in.Applied, hasRID)
				if err != nil {
					t.Fatalf("raw go classifier error=%v", err)
				}
				if rawRes.Diagnostic.SourceSegment != tc.wantRawDiagBase {
					t.Fatalf("raw diagnostic source_segment=%q, want %q", rawRes.Diagnostic.SourceSegment, tc.wantRawDiagBase)
				}
				goOut, mutated, err := evalGoClassifier(classifyCommandWALV2Frames, in)
				if err != nil || mutated {
					t.Fatalf("go classifier error=%v mutated=%v", err, mutated)
				}
				if goOut.Status != "ok" || len(goOut.CompletePrefix) != 1 || len(goOut.DiscardSuffix) != 1 {
					t.Fatalf("unexpected partition: %+v", goOut)
				}
				if goOut.Diagnostic.SourceSegment != tc.wantDiagBase {
					t.Fatalf("diagnostic source_segment=%q, want %q", goOut.Diagnostic.SourceSegment, tc.wantDiagBase)
				}
				if goOut.CompletePrefix[0].SourceSegment != tc.sourceSeg || goOut.DiscardSuffix[0].SourceSegment != tc.sourceSeg {
					t.Fatalf("frame ref source_segment not preserved verbatim: prefix=%q suffix=%q want=%q",
						goOut.CompletePrefix[0].SourceSegment, goOut.DiscardSuffix[0].SourceSegment, tc.sourceSeg)
				}
				if client != nil {
					checkCaseAgainstLean(t, client, in)
				}
			})
		}
	})

	if client == nil {
		return
	}

	t.Run("OracleDecoderValidation", func(t *testing.T) {
		invalidPayloads := []struct {
			name        string
			payload     string
			wantContain string
		}{
			{
				name:        "applied_overflow_uint64",
				payload:     `{"applied":18446744073709551616,"frames":[]}`,
				wantContain: "applied",
			},
			{
				name:        "lsn_overflow_uint64",
				payload:     `{"applied":0,"frames":[{"version":2,"durability_class":1,"kind":"normal","lsn":18446744073709551616}]}`,
				wantContain: "lsn",
			},
			{
				name:        "seg_seq_overflow_uint64",
				payload:     `{"applied":0,"frames":[{"version":2,"durability_class":1,"kind":"normal","lsn":1,"seg_seq":18446744073709551616}]}`,
				wantContain: "seg_seq",
			},
			{
				name:        "required_rids_overflow_uint64",
				payload:     `{"applied":0,"frames":[{"version":2,"durability_class":1,"kind":"normal","lsn":1,"required_rids":[18446744073709551616]}]}`,
				wantContain: "required_rids",
			},
			{
				name:        "missing_rids_overflow_uint64",
				payload:     `{"applied":0,"missing_rids":[18446744073709551616],"frames":[]}`,
				wantContain: "missing_rids",
			},
			{
				name:        "start_offset_overflow_int64",
				payload:     `{"applied":0,"frames":[{"version":2,"durability_class":1,"kind":"normal","lsn":1,"start_offset":9223372036854775808}]}`,
				wantContain: "start_offset",
			},
			{
				name:        "end_offset_overflow_int64",
				payload:     `{"applied":0,"frames":[{"version":2,"durability_class":1,"kind":"normal","lsn":1,"end_offset":9223372036854775808}]}`,
				wantContain: "end_offset",
			},
			{
				name:        "lane_overflow_int32",
				payload:     `{"applied":0,"frames":[{"version":2,"durability_class":1,"kind":"normal","lsn":1,"lane":2147483648}]}`,
				wantContain: "lane",
			},
			{
				name:        "lane_negative",
				payload:     `{"applied":0,"frames":[{"version":2,"durability_class":1,"kind":"normal","lsn":1,"lane":-1}]}`,
				wantContain: "lane",
			},
			{
				name:        "incomplete_string_not_defaulted",
				payload:     `{"applied":0,"frames":[{"version":2,"durability_class":1,"kind":"normal","lsn":1,"incomplete":"true"}]}`,
				wantContain: "incomplete",
			},
			{
				name:        "source_segment_wrong_type",
				payload:     `{"applied":0,"frames":[{"version":2,"durability_class":1,"kind":"normal","lsn":1,"source_segment":123}]}`,
				wantContain: "source_segment",
			},
			{
				name:        "missing_rids_wrong_type",
				payload:     `{"applied":0,"missing_rids":"not-an-array","frames":[]}`,
				wantContain: "missing_rids",
			},
			{
				name:        "per_frame_missing_rids_rejected",
				payload:     `{"applied":0,"frames":[{"version":2,"durability_class":1,"kind":"normal","lsn":1,"missing_rids":[7]}]}`,
				wantContain: "missing_rids",
			},
		}
		for _, tc := range invalidPayloads {
			t.Run(tc.name, func(t *testing.T) {
				raw, err := client.CallRaw(commandWALOracleDomain, commandWALOracleOp, json.RawMessage(tc.payload))
				if err == nil {
					t.Fatalf("expected parse error for %s, got ok result: %s", tc.name, string(raw))
				}
				if !strings.Contains(err.Error(), tc.wantContain) {
					t.Fatalf("error %q did not mention %q", err.Error(), tc.wantContain)
				}
			})
		}
	})

	t.Run("ExhaustiveSmallState", func(t *testing.T) {
		// 0 frames
		checkCaseAgainstLean(t, client, commandWALV2OracleInput{Applied: 0, Frames: []commandWALV2OracleFrame{}})
		checkCaseAgainstLean(t, client, commandWALV2OracleInput{Applied: 2, Frames: []commandWALV2OracleFrame{}})

		// Representative frame templates covering all branch transitions.
		type tmpl struct {
			dur        uint16
			incomplete bool
			missing    bool
			barrier    bool
		}
		templates := []tmpl{
			{dur: 1, incomplete: false, missing: false},
			{dur: 1, incomplete: true, missing: false},
			{dur: 1, incomplete: false, missing: true},
			{dur: 1, incomplete: false, missing: false, barrier: true},
			{dur: 2, incomplete: false, missing: false},
			{dur: 2, incomplete: true, missing: false},
			{dur: 2, incomplete: false, missing: true},
			{dur: 2, incomplete: false, missing: false, barrier: true},
		}
		makeFrame := func(lsn uint64, lane int, tp tmpl) commandWALV2OracleFrame {
			kind := "normal"
			if tp.barrier {
				kind = "durablePrefixBarrier"
			}
			var req []uint64
			if tp.missing {
				req = []uint64{7}
			}
			return commandWALV2OracleFrame{
				Version:         2,
				DurabilityClass: tp.dur,
				Kind:            kind,
				LSN:             lsn,
				Lane:            lane,
				SegSeq:          1,
				StartOffset:     int64(lane * 100),
				EndOffset:       int64(lane*100 + 80),
				Incomplete:      tp.incomplete,
				SourceSegment:   segmentBasename(lane, 1),
				RequiredRIDs:    req,
			}
		}

		// 1-frame exhaustive over LSN in {1, 2, 3} with applied=1.
		for _, lsn := range []uint64{1, 2, 3} {
			for _, tp := range templates {
				checkCaseAgainstLean(t, client, commandWALV2OracleInput{
					Applied:     1,
					MissingRIDs: []uint64{7},
					Frames:      []commandWALV2OracleFrame{makeFrame(lsn, 0, tp)},
				})
			}
		}

		// 2-frame exhaustive over compact state templates and LSN pairs.
		core := templates[:7] // exclude invalid relaxed barrier from Cartesian explosion (already covered above)
		lsnPairs := [][2]uint64{{1, 2}, {2, 2}, {2, 3}, {3, 2}, {2, 4}}
		for _, pair := range lsnPairs {
			for _, t0 := range core {
				for _, t1 := range core {
					checkCaseAgainstLean(t, client, commandWALV2OracleInput{
						Applied:     1,
						MissingRIDs: []uint64{7},
						Frames: []commandWALV2OracleFrame{
							makeFrame(pair[0], 1, t0),
							makeFrame(pair[1], 0, t1),
						},
					})
				}
			}
		}

		// 3-frame exhaustive over key multi-branch transitions (durable/relaxed x complete/incomplete/missing).
		triCore := []tmpl{
			{dur: 1, incomplete: false, missing: false},
			{dur: 2, incomplete: false, missing: false},
			{dur: 2, incomplete: true, missing: false},
			{dur: 2, incomplete: false, missing: true},
		}
		lsnTriples := [][3]uint64{{1, 2, 3}, {2, 2, 3}, {1, 3, 2}, {1, 3, 4}}
		for _, tri := range lsnTriples {
			for _, t0 := range triCore {
				for _, t1 := range triCore {
					for _, t2 := range triCore {
						checkCaseAgainstLean(t, client, commandWALV2OracleInput{
							Applied:     0,
							MissingRIDs: []uint64{7},
							Frames: []commandWALV2OracleFrame{
								makeFrame(tri[0], 0, t0),
								makeFrame(tri[1], 1, t1),
								makeFrame(tri[2], 0, t2),
							},
						})
					}
				}
			}
		}
	})

	t.Run("RandomizedMultiLane", func(t *testing.T) {
		count := 2500
		if v := strings.TrimSpace(os.Getenv("TREEDB_LEAN_DEEP")); v == "1" || strings.EqualFold(v, "true") {
			count = 50000
		}
		rng := rand.New(rand.NewSource(0x5eed0241))
		for i := 0; i < count; i++ {
			in := randomCommandWALInput(rng)
			checkCaseAgainstLean(t, client, in)
		}
	})
}

func randomCommandWALInput(rng *rand.Rand) commandWALV2OracleInput {
	applied := uint64(rng.Intn(4))
	n := rng.Intn(7)
	// Choose a single request-wide missing-RID set matching Go's hasRID predicate.
	missingMask := rng.Intn(16)
	var missingRIDs []uint64
	for bit := 0; bit < 4; bit++ {
		if (missingMask & (1 << bit)) != 0 {
			missingRIDs = append(missingRIDs, uint64(10+bit))
		}
	}
	frames := make([]commandWALV2OracleFrame, n)
	for i := 0; i < n; i++ {
		version := uint16(2)
		if rng.Intn(40) == 0 {
			version = uint16(rng.Intn(4))
		}
		dur := uint16(1 + rng.Intn(2))
		if rng.Intn(40) == 0 {
			dur = uint16(rng.Intn(4))
		}
		kind := "normal"
		if rng.Intn(8) == 0 {
			kind = "durablePrefixBarrier"
		}
		incomplete := rng.Intn(6) == 0
		lsn := uint64(rng.Intn(8))
		lane := rng.Intn(3)
		segSeq := uint64(1 + rng.Intn(3))
		startOff := int64(rng.Intn(5) * 64)
		endOff := startOff + int64(rng.Intn(4)*32)
		if rng.Intn(15) == 0 {
			endOff = startOff // zero-length edge case
		}
		var req []uint64
		if rng.Intn(4) == 0 {
			numRIDs := 1 + rng.Intn(3)
			for r := 0; r < numRIDs; r++ {
				req = append(req, uint64(10+rng.Intn(4)))
			}
		}
		frames[i] = commandWALV2OracleFrame{
			Version:         version,
			DurabilityClass: dur,
			Kind:            kind,
			LSN:             lsn,
			Lane:            lane,
			SegSeq:          segSeq,
			StartOffset:     startOff,
			EndOffset:       endOff,
			Incomplete:      incomplete,
			SourceSegment:   segmentBasename(lane, segSeq),
			RequiredRIDs:    req,
		}
	}
	return commandWALV2OracleInput{
		Applied:     applied,
		MissingRIDs: missingRIDs,
		Frames:      frames,
	}
}

// TestClassifyCommandWALV2MaxUint64NoWraparound is a RED-to-GREEN regression
// test for the uint64 wraparound bug discovered by the Lean differential
// oracle: after accepting a relaxed frame at LSN=math.MaxUint64, `expected`
// previously wrapped to 0 (`0 <= DurableFrontier`), causing a subsequent
// relaxed duplicate or incomplete frame at LSN=math.MaxUint64 strictly above
// the durable frontier to be falsely rejected as non-contiguous / corrupt
// instead of discarded.
func TestClassifyCommandWALV2MaxUint64NoWraparound(t *testing.T) {
	applied := uint64(math.MaxUint64 - 1)
	t.Run("relaxed_duplicate_above_frontier_discarded", func(t *testing.T) {
		frames := []commandWALV2PhysicalFrame{
			v2ClassificationFrame(math.MaxUint64, commitlog.CommandDurabilityRelaxed, "commit-l0-000001.log", 0, 100, nil),
			v2ClassificationFrame(math.MaxUint64, commitlog.CommandDurabilityRelaxed, "commit-l1-000001.log", 0, 120, nil),
		}
		res, err := classifyCommandWALV2Frames(frames, applied, func(uint64) bool { return true })
		if err != nil {
			t.Fatalf("unexpected error on relaxed duplicate at MaxUint64 above frontier: %v", err)
		}
		if res.DurableFrontier != applied || len(res.CompletePrefix) != 1 || len(res.DiscardSuffix) != 1 {
			t.Fatalf("unexpected classification: %+v", res)
		}
		if res.Diagnostic.FirstDiscardedLSN != math.MaxUint64 || res.Diagnostic.DiscardedFrameCount != 1 || res.Diagnostic.DiscardedBytes != 120 || res.Diagnostic.SourceSegment != "commit-l1-000001.log" {
			t.Fatalf("unexpected diagnostic: %+v", res.Diagnostic)
		}
	})
	t.Run("relaxed_incomplete_after_max_lsn_discarded", func(t *testing.T) {
		f1 := v2ClassificationFrame(math.MaxUint64, commitlog.CommandDurabilityRelaxed, "commit-l0-000001.log", 0, 100, nil)
		f2 := v2ClassificationFrame(math.MaxUint64, commitlog.CommandDurabilityRelaxed, "commit-l1-000001.log", 0, 120, nil)
		f2.Incomplete = true
		res, err := classifyCommandWALV2Frames([]commandWALV2PhysicalFrame{f1, f2}, applied, func(uint64) bool { return true })
		if err != nil {
			t.Fatalf("unexpected error on relaxed incomplete at MaxUint64 above frontier: %v", err)
		}
		if res.DurableFrontier != applied || len(res.CompletePrefix) != 1 || len(res.DiscardSuffix) != 1 {
			t.Fatalf("unexpected classification: %+v", res)
		}
	})
	t.Run("durable_duplicate_at_max_lsn_still_rejected", func(t *testing.T) {
		frames := []commandWALV2PhysicalFrame{
			v2ClassificationFrame(math.MaxUint64, commitlog.CommandDurabilityDurable, "commit-l0-000001.log", 0, 100, nil),
			v2ClassificationFrame(math.MaxUint64, commitlog.CommandDurabilityRelaxed, "commit-l1-000001.log", 0, 120, nil),
		}
		_, err := classifyCommandWALV2Frames(frames, applied, func(uint64) bool { return true })
		if !errors.Is(err, ErrCommandWALAppliedLSNNonContig) {
			t.Fatalf("got err=%v, want ErrCommandWALAppliedLSNNonContig", err)
		}
	})
}

type partitionFrameIdentity struct {
	LSN             uint64
	Incomplete      bool
	DurabilityClass uint16
	Kind            string
	EndOffset       int64
	SourceSegment   string
}

type partitionMembership struct {
	Status         string
	ErrorClass     string
	CompletePrefix []partitionFrameIdentity
	DiscardSuffix  []partitionFrameIdentity
}

// projectPartitionMembership strips the coordinates (Lane, SegSeq, StartOffset)
// that mutSortWithoutCoordinateTieBreaker zeroes so the sorting mutation control
// checks true partition divergence rather than trivially comparing zeroed coordinates.
func projectPartitionMembership(out commandWALV2OracleOutput) partitionMembership {
	proj := func(refs []commandWALV2OracleFrameRef) []partitionFrameIdentity {
		ids := make([]partitionFrameIdentity, len(refs))
		for i, r := range refs {
			ids[i] = partitionFrameIdentity{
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
	return partitionMembership{
		Status:         out.Status,
		ErrorClass:     out.ErrorClass,
		CompletePrefix: proj(out.CompletePrefix),
		DiscardSuffix:  proj(out.DiscardSuffix),
	}
}

// TestClassifyCommandWALV2LeanMutationControls verifies that our differential
// harness catches three realistic classifier regressions:
//
//	(a) dropping the `f.durable` check on an incomplete frame
//	(b) treating missingDeps at the durable horizon as a discardable suffix
//	(c) sorting by LSN without the (lane, segSeq, startOffset) tie-breaker
func TestClassifyCommandWALV2LeanMutationControls(t *testing.T) {
	client := proofs.OpenOracle(t)

	type mutCase struct {
		name              string
		input             commandWALV2OracleInput
		mutFn             commandWALV2ClassifierFn
		partitionOnlyDiff bool
	}

	// Mutation (a): drops `|| frame.Envelope.DurabilityClass == commitlog.CommandDurabilityDurable` on incomplete frame.
	mutDropDurableOnIncomplete := func(frames []commandWALV2PhysicalFrame, applied uint64, hasRID func(uint64) bool) (commandWALV2Classification, error) {
		res, err := classifyCommandWALV2Frames(frames, applied, hasRID)
		if errors.Is(err, commitlog.ErrCorrupt) && len(frames) == 1 && frames[0].Incomplete && frames[0].Envelope.DurabilityClass == commitlog.CommandDurabilityDurable && frames[0].Envelope.LSN > applied {
			// Simulate buggy classifier that omits the durable check on incomplete frames above applied.
			return commandWALV2Classification{
				DurableFrontier: applied,
				CompletePrefix:  nil,
				DiscardSuffix:   frames,
				Diagnostic: CommandWALV2RecoveryDiagnostic{
					DurableFrontier:     applied,
					FirstDiscardedLSN:   frames[0].Envelope.LSN,
					DiscardedFrameCount: 1,
					DiscardedBytes:      uint64(frames[0].Coordinate.EndOffset - frames[0].Coordinate.StartOffset),
					SourceSegment:       frames[0].Coordinate.SourceSegment,
				},
			}, nil
		}
		return res, err
	}

	// Mutation (b): treats missingDeps at durable horizon as discardable suffix instead of erroring.
	mutMissingDepsAtHorizonDiscard := func(frames []commandWALV2PhysicalFrame, applied uint64, hasRID func(uint64) bool) (commandWALV2Classification, error) {
		res, err := classifyCommandWALV2Frames(frames, applied, hasRID)
		if errors.Is(err, ErrCommandWALMissingValueLogRID) {
			// Simulate buggy classifier that downgrades horizon missing-RID into a discard suffix.
			ordered := append([]commandWALV2PhysicalFrame(nil), frames...)
			sort.SliceStable(ordered, func(i, j int) bool { return ordered[i].Envelope.LSN < ordered[j].Envelope.LSN })
			return commandWALV2Classification{
				DurableFrontier: res.DurableFrontier,
				CompletePrefix:  ordered[:1],
				DiscardSuffix:   ordered[1:],
				Diagnostic: CommandWALV2RecoveryDiagnostic{
					DurableFrontier:     res.DurableFrontier,
					FirstDiscardedLSN:   ordered[1].Envelope.LSN,
					DiscardedFrameCount: uint64(len(ordered) - 1),
					SourceSegment:       ordered[1].Coordinate.SourceSegment,
				},
			}, nil
		}
		return res, err
	}

	// Mutation (c): sorts by LSN only without (lane, segSeq, startOffset) tie-breaker.
	mutSortWithoutCoordinateTieBreaker := func(frames []commandWALV2PhysicalFrame, applied uint64, hasRID func(uint64) bool) (commandWALV2Classification, error) {
		ordered := append([]commandWALV2PhysicalFrame(nil), frames...)
		sort.SliceStable(ordered, func(i, j int) bool {
			return ordered[i].Envelope.LSN < ordered[j].Envelope.LSN
		})
		// Neutralize lane/seg/offset so real classifier preserves LSN-only order.
		for i := range ordered {
			ordered[i].Coordinate.Lane = 0
			ordered[i].Coordinate.SegmentSequence = 0
			ordered[i].Coordinate.StartOffset = 0
		}
		return classifyCommandWALV2Frames(ordered, applied, hasRID)
	}

	cases := []mutCase{
		{
			name: "drop_durable_check_on_incomplete_frame",
			input: commandWALV2OracleInput{
				Applied: 0,
				Frames: []commandWALV2OracleFrame{
					{Version: 2, DurabilityClass: 1, Kind: "normal", LSN: 1, Lane: 0, SegSeq: 1, StartOffset: 0, EndOffset: 100, Incomplete: true, SourceSegment: "commit-l0-000001.log"},
				},
			},
			mutFn: mutDropDurableOnIncomplete,
		},
		{
			name: "missing_deps_at_durable_horizon_discarded",
			input: commandWALV2OracleInput{
				Applied:     0,
				MissingRIDs: []uint64{41},
				Frames: []commandWALV2OracleFrame{
					{Version: 2, DurabilityClass: 1, Kind: "normal", LSN: 1, Lane: 0, SegSeq: 1, StartOffset: 0, EndOffset: 100, SourceSegment: "commit-l0-000001.log"},
					{Version: 2, DurabilityClass: 2, Kind: "normal", LSN: 2, Lane: 1, SegSeq: 1, StartOffset: 0, EndOffset: 120, SourceSegment: "commit-l1-000001.log", RequiredRIDs: []uint64{41}},
					{Version: 2, DurabilityClass: 1, Kind: "durablePrefixBarrier", LSN: 3, Lane: 0, SegSeq: 1, StartOffset: 100, EndOffset: 180, SourceSegment: "commit-l0-000001.log"},
				},
			},
			mutFn: mutMissingDepsAtHorizonDiscard,
		},
		{
			name: "sort_without_coordinate_tiebreaker",
			input: commandWALV2OracleInput{
				Applied: 0,
				Frames: []commandWALV2OracleFrame{
					{Version: 2, DurabilityClass: 2, Kind: "normal", LSN: 1, Lane: 1, SegSeq: 1, StartOffset: 0, EndOffset: 120, Incomplete: true, SourceSegment: "commit-l1-000001.log"},
					{Version: 2, DurabilityClass: 2, Kind: "normal", LSN: 1, Lane: 0, SegSeq: 1, StartOffset: 0, EndOffset: 100, Incomplete: false, SourceSegment: "commit-l0-000001.log"},
				},
			},
			mutFn:             mutSortWithoutCoordinateTieBreaker,
			partitionOnlyDiff: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var want commandWALV2OracleOutput
			if client != nil {
				var err error
				want, _, err = evalLeanOracle(client, tc.input)
				if err != nil {
					t.Fatalf("lean oracle error: %v", err)
				}
			} else {
				var err error
				want, _, err = evalGoClassifier(classifyCommandWALV2Frames, tc.input)
				if err != nil {
					t.Fatalf("reference go classifier error: %v", err)
				}
			}
			gotMut, _, err := evalGoClassifier(tc.mutFn, tc.input)
			if err != nil {
				t.Fatalf("mutated classifier unexpected error: %v", err)
			}
			if tc.partitionOnlyDiff {
				wantPart := projectPartitionMembership(want)
				mutPart := projectPartitionMembership(gotMut)
				if len(wantPart.CompletePrefix) != 1 || wantPart.CompletePrefix[0].SourceSegment != "commit-l0-000001.log" || wantPart.CompletePrefix[0].Incomplete ||
					len(wantPart.DiscardSuffix) != 1 || wantPart.DiscardSuffix[0].SourceSegment != "commit-l1-000001.log" || !wantPart.DiscardSuffix[0].Incomplete {
					t.Fatalf("reference did not keep lane-0 complete and discard lane-1 incomplete: %+v", wantPart)
				}
				if len(mutPart.CompletePrefix) != 0 || len(mutPart.DiscardSuffix) != 2 {
					t.Fatalf("sorting mutant did not discard both frames: %+v", mutPart)
				}
				if reflect.DeepEqual(mutPart, wantPart) {
					t.Fatalf("mutation control %q partition membership matched reference: %+v", tc.name, mutPart)
				}
				return
			}
			if oracleOutputsEqual(gotMut, want) {
				t.Fatalf("mutation control %q was NOT caught (mutated output matched reference: %+v)", tc.name, gotMut)
			}
		})
	}
}
