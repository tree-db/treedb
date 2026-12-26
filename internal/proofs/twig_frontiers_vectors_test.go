package proofs_test

import (
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"slices"
	"strings"
	"testing"

	"treedb.dev/engine/page"
	"treedb.dev/internal/node"
	"treedb.dev/internal/proofs"
)

const twigFrontiersDomain = "twig_frontiers"

type tfEntry struct {
	Key uint64 `json:"key"`
	Val uint64 `json:"val,omitempty"`
	Del bool   `json:"del,omitempty"`
}

type tfBasePair struct {
	Key uint64 `json:"key"`
	Val uint64 `json:"val"`
}

type tfTraceStep struct {
	Op              string    `json:"op"`
	Entries         []tfEntry `json:"entries,omitempty"`
	TouchedChildren uint64    `json:"touched_children,omitempty"`
	Eligible        *bool     `json:"eligible,omitempty"`
	HasPrefixSlack  *bool     `json:"has_prefix_slack,omitempty"`
	Key             *uint64   `json:"key,omitempty"`
}

func tfUint64Ptr(v uint64) *uint64 { return &v }

type tfTraceInput struct {
	ChildCount     uint64        `json:"child_count,omitempty"`
	MaxKeysPerPage uint64        `json:"max_keys_per_page,omitempty"`
	InitialBase    []tfBasePair  `json:"initial_base,omitempty"`
	Steps          []tfTraceStep `json:"steps"`
}

type tfTraceStepObs struct {
	Op        string `json:"op"`
	Action    string `json:"action,omitempty"`
	Dirty     *bool  `json:"dirty,omitempty"`
	Run0Keys  *int   `json:"run0_keys,omitempty"`
	Run1Keys  *int   `json:"run1_keys,omitempty"`
	Run2Keys  *int   `json:"run2_keys,omitempty"`
	Run3Keys  *int   `json:"run3_keys,omitempty"`
	TotalKeys *int   `json:"total_keys,omitempty"`
	Key       *int   `json:"key,omitempty"`
	Found     *bool  `json:"found,omitempty"`
	Val       *int   `json:"val,omitempty"`
}

type tfTraceOutput struct {
	Steps         []tfTraceStepObs `json:"steps"`
	FinalDirty    bool             `json:"final_dirty"`
	FinalRun0Keys int              `json:"final_run0_keys"`
	FinalRun1Keys int              `json:"final_run1_keys"`
	FinalRun2Keys int              `json:"final_run2_keys"`
	FinalRun3Keys int              `json:"final_run3_keys"`
}

type tfChildSpan struct {
	FirstChild uint16 `json:"first_child"`
	LastChild  uint16 `json:"last_child"`
}

type tfFindChildRangeInput struct {
	Descs    []tfChildSpan `json:"descs"`
	ChildIdx uint16        `json:"child_idx"`
}

type tfFindChildRangeOutput struct {
	Lo        int  `json:"lo"`
	Hi        int  `json:"hi"`
	Monotonic bool `json:"monotonic"`
}

type tfWalkDesc struct {
	FileID     uint32 `json:"file_id"`
	FirstChild uint16 `json:"first_child,omitempty"`
	LastChild  uint16 `json:"last_child,omitempty"`
}

type tfReachabilityInput struct {
	MetaPageID  uint64       `json:"meta_page_id"`
	BloomPageID uint64       `json:"bloom_page_id"`
	BaseFileIDs []uint32     `json:"base_file_ids"`
	Run0Descs   []tfWalkDesc `json:"run0_descs,omitempty"`
	Run1Descs   []tfWalkDesc `json:"run1_descs,omitempty"`
	Run2Descs   []tfWalkDesc `json:"run2_descs,omitempty"`
	Run3Descs   []tfWalkDesc `json:"run3_descs,omitempty"`
}

type tfReachabilityOutput struct {
	IndexPages []uint64 `json:"index_pages"`
	FileIDs    []uint32 `json:"file_ids"`
}

type tfMutationMode int

const (
	tfMutNone tfMutationMode = iota
	tfMutAppendBelowOccupiedMinorRun
	tfMutFindChildRangeOffByOne
	tfMutDropBloomPageFromWalk
)

func tfDedupEntries(entries []tfEntry) []tfEntry {
	seen := make(map[uint64]struct{}, len(entries))
	out := make([]tfEntry, 0, len(entries))
	for _, e := range entries {
		if _, ok := seen[e.Key]; ok {
			continue
		}
		seen[e.Key] = struct{}{}
		out = append(out, e)
	}
	return out
}

func tfMergeEntries(newer, older []tfEntry) []tfEntry {
	comb := make([]tfEntry, 0, len(newer)+len(older))
	comb = append(comb, newer...)
	comb = append(comb, older...)
	return tfDedupEntries(comb)
}

func tfPagesForKeys(maxKeysPerPage, nKeys uint64) uint64 {
	if maxKeysPerPage == 0 {
		maxKeysPerPage = 1
	}
	if nKeys == 0 {
		return 0
	}
	return (nKeys + maxKeysPerPage - 1) / maxKeysPerPage
}

func tfDrainThreshold(childCount uint64) uint64 {
	t := 8 * childCount
	if t < 1600 {
		return 1600
	}
	return t
}

func tfEvalTrace(raw json.RawMessage, mut tfMutationMode) (json.RawMessage, error) {
	var in tfTraceInput
	if err := json.Unmarshal(raw, &in); err != nil {
		return nil, err
	}
	childCount := in.ChildCount
	if childCount == 0 {
		childCount = 328
	}
	maxKeysPerPage := in.MaxKeysPerPage
	if maxKeysPerPage == 0 {
		maxKeysPerPage = 24
	}
	drainThresh := tfDrainThreshold(childCount)

	base := make(map[uint64]uint64, len(in.InitialBase))
	// Initial base preserves first-occurrence semantics matching Lean lookupBase.
	for i := len(in.InitialBase) - 1; i >= 0; i-- {
		base[in.InitialBase[i].Key] = in.InitialBase[i].Val
	}
	var runs [4][]tfEntry
	dirty := false

	totalKeys := func() uint64 {
		return uint64(len(runs[0]) + len(runs[1]) + len(runs[2]) + len(runs[3]))
	}
	mergedAll := func() []tfEntry {
		return tfMergeEntries(runs[3], tfMergeEntries(runs[2], tfMergeEntries(runs[1], runs[0])))
	}
	applyToBase := func(d []tfEntry) {
		for i := len(d) - 1; i >= 0; i-- {
			if d[i].Del {
				delete(base, d[i].Key)
			} else {
				base[d[i].Key] = d[i].Val
			}
		}
	}
	lookupOverlay := func(k uint64) (uint64, bool) {
		for r := 3; r >= 0; r-- {
			for _, e := range runs[r] {
				if e.Key == k {
					if e.Del {
						return 0, false
					}
					return e.Val, true
				}
			}
		}
		v, ok := base[k]
		return v, ok
	}
	nextEmptySlot := func() int {
		if len(runs[3]) > 0 {
			return 0
		}
		if len(runs[2]) > 0 {
			return 3
		}
		if len(runs[1]) > 0 {
			return 2
		}
		return 1
	}

	intPtr := func(v int) *int { return &v }
	boolPtr := func(v bool) *bool { return &v }

	obs := make([]tfTraceStepObs, 0, len(in.Steps))
	for _, st := range in.Steps {
		switch st.Op {
		case "apply_batch":
			touched := st.TouchedChildren
			if touched == 0 {
				touched = 1
			}
			eligible := true
			if st.Eligible != nil {
				eligible = *st.Eligible
			}
			hasSlack := true
			if st.HasPrefixSlack != nil {
				hasSlack = *st.HasPrefixSlack
			}
			var action string
			if len(st.Entries) == 0 {
				action = "noop"
			} else {
				cleanOps := tfDedupEntries(st.Entries)
				if !dirty {
					bypass := !eligible ||
						!hasSlack ||
						childCount < 16 ||
						(touched > 0 && uint64(len(st.Entries)) >= 3*touched) ||
						uint64(len(cleanOps)) >= drainThresh ||
						tfPagesForKeys(maxKeysPerPage, uint64(len(cleanOps))) > node.TwigMaxMinorPages
					if bypass {
						applyToBase(cleanOps)
						dirty = false
						runs = [4][]tfEntry{}
						action = "clean_bypass"
					} else {
						runs = [4][]tfEntry{}
						runs[1] = cleanOps
						dirty = true
						action = "minor_append_1"
					}
				} else if !eligible {
					merged := tfMergeEntries(cleanOps, mergedAll())
					applyToBase(merged)
					dirty = false
					runs = [4][]tfEntry{}
					action = "drained"
				} else {
					totalProj := totalKeys() + uint64(len(cleanOps))
					handled := false
					// MUTATION #15: unlawfully appends newer batch into run[0] below occupied run[1]!
					if mut == tfMutAppendBelowOccupiedMinorRun && len(runs[0]) == 0 && len(runs[1]) > 0 && totalProj < drainThresh {
						runs[0] = cleanOps
						dirty = true
						action = "minor_append_0"
						handled = true
					}
					if !handled && totalProj < drainThresh {
						if slot := nextEmptySlot(); slot > 0 && tfPagesForKeys(maxKeysPerPage, uint64(len(cleanOps))) <= node.TwigMaxMinorPages {
							runs[slot] = cleanOps
							dirty = true
							action = fmt.Sprintf("minor_append_%d", slot)
							handled = true
						}
					}
					if !handled && totalProj < drainThresh {
						for _, fromRun := range [2]int{2, 1} {
							var suffixPages uint64
							for r := fromRun; r < 4; r++ {
								suffixPages += tfPagesForKeys(maxKeysPerPage, uint64(len(runs[r])))
							}
							if suffixPages == 0 || suffixPages >= node.TwigMaxMinorPages {
								continue
							}
							var mergedSub []tfEntry
							if fromRun == 2 {
								mergedSub = tfMergeEntries(cleanOps, tfMergeEntries(runs[3], runs[2]))
							} else {
								mergedSub = tfMergeEntries(cleanOps, tfMergeEntries(runs[3], tfMergeEntries(runs[2], runs[1])))
							}
							if tfPagesForKeys(maxKeysPerPage, uint64(len(mergedSub))) <= node.TwigMaxMinorPages {
								runs[fromRun] = mergedSub
								for r := fromRun + 1; r < 4; r++ {
									runs[r] = nil
								}
								dirty = true
								action = fmt.Sprintf("minor_fold_%d", fromRun)
								handled = true
								break
							}
						}
					}
					if !handled {
						merged := tfMergeEntries(cleanOps, mergedAll())
						if uint64(len(merged)) < drainThresh && tfPagesForKeys(maxKeysPerPage, uint64(len(merged))) <= node.TwigMaxRun0Pages {
							runs = [4][]tfEntry{}
							runs[0] = merged
							dirty = true
							action = "major_fold"
						} else {
							applyToBase(merged)
							dirty = false
							runs = [4][]tfEntry{}
							action = "drained"
						}
					}
				}
			}
			obs = append(obs, tfTraceStepObs{
				Op:        "apply_batch",
				Action:    action,
				Dirty:     boolPtr(dirty),
				Run0Keys:  intPtr(len(runs[0])),
				Run1Keys:  intPtr(len(runs[1])),
				Run2Keys:  intPtr(len(runs[2])),
				Run3Keys:  intPtr(len(runs[3])),
				TotalKeys: intPtr(int(totalKeys())),
			})
		case "drain":
			action := "noop"
			if dirty {
				applyToBase(mergedAll())
				dirty = false
				runs = [4][]tfEntry{}
				action = "drained"
			}
			obs = append(obs, tfTraceStepObs{
				Op:        "drain",
				Action:    action,
				Dirty:     boolPtr(dirty),
				Run0Keys:  intPtr(0),
				Run1Keys:  intPtr(0),
				Run2Keys:  intPtr(0),
				Run3Keys:  intPtr(0),
				TotalKeys: intPtr(0),
			})
		case "lookup":
			var key uint64
			if st.Key != nil {
				key = *st.Key
			}
			val, found := lookupOverlay(key)
			obs = append(obs, tfTraceStepObs{
				Op:    "lookup",
				Key:   intPtr(int(key)),
				Found: boolPtr(found),
				Val:   intPtr(int(val)),
			})
		default:
			return nil, fmt.Errorf("unknown step op %q", st.Op)
		}
	}
	out := tfTraceOutput{
		Steps:         obs,
		FinalDirty:    dirty,
		FinalRun0Keys: len(runs[0]),
		FinalRun1Keys: len(runs[1]),
		FinalRun2Keys: len(runs[2]),
		FinalRun3Keys: len(runs[3]),
	}
	return json.Marshal(out)
}

// tfEvalFindChildRange exercises PRODUCTION node.TwigMetaData -> EncodeInto ->
// ParseTwigMetaWithBloomView -> TwigMetaView.FindChildRange directly!
func tfEvalFindChildRange(raw json.RawMessage, mut tfMutationMode) (json.RawMessage, error) {
	var in tfFindChildRangeInput
	if err := json.Unmarshal(raw, &in); err != nil {
		return nil, err
	}
	mono := true
	for i, d := range in.Descs {
		if d.FirstChild > d.LastChild {
			mono = false
			break
		}
		if i > 0 {
			prev := in.Descs[i-1]
			if prev.FirstChild > d.FirstChild || prev.LastChild > d.LastChild {
				mono = false
				break
			}
		}
	}
	var meta node.TwigMetaData
	for i, d := range in.Descs {
		ptr := page.LeafLogPtr{
			FileID:           10,
			Offset:           uint64((i + 1) * 4096),
			RecordLengthHint: 1024,
		}.WithKnownNoValuePtrs(true)
		if err := meta.AddRunDesc(0, node.TwigDeltaPageDesc{
			Ptr:        ptr,
			FirstChild: d.FirstChild,
			LastChild:  d.LastChild,
		}); err != nil {
			return nil, err
		}
	}
	metaBuf := make([]byte, page.PageSize)
	bloomBuf := make([]byte, page.PageSize)
	if err := meta.EncodeInto(metaBuf, 100, bloomBuf, 101); err != nil {
		return nil, err
	}
	view, err := node.ParseTwigMetaWithBloomView(metaBuf, bloomBuf)
	if err != nil {
		return nil, err
	}
	lo, hi := view.FindChildRange(0, in.ChildIdx)
	if mut == tfMutFindChildRangeOffByOne && hi > lo {
		// Companion mutant: off-by-one upper bound drops the last matching delta page!
		hi--
	}
	return json.Marshal(tfFindChildRangeOutput{
		Lo:        lo,
		Hi:        hi,
		Monotonic: mono,
	})
}

// tfEvalReachability exercises PRODUCTION CopyInternalWithTwigMeta +
// WalkInternalChildrenBatch across dirty twig -> TwigMetaKindDesc -> TwigMetaKindBloom!
func tfEvalReachability(raw json.RawMessage, mut tfMutationMode) (json.RawMessage, error) {
	var in tfReachabilityInput
	if err := json.Unmarshal(raw, &in); err != nil {
		return nil, err
	}
	// Build a clean prefix-compressed leaf-log twig with base children carrying BaseFileIDs.
	cleanBuf := make([]byte, page.PageSize)
	b := node.NewBuilderWithOptions(cleanBuf, page.PageTypeInternal, node.BuilderOptions{
		InternalPrefixCompression: true,
		InternalCompactChildRefs:  true,
	})
	b.SetPageID(10)
	for i, fid := range in.BaseFileIDs {
		key := []byte(fmt.Sprintf("k/%06d", i))
		ref := page.LeafLogChildRef(page.LeafLogPtr{
			FileID:           fid,
			Offset:           uint64((i + 1) * 4096),
			RecordLengthHint: 512,
		}.WithKnownNoValuePtrs(true))
		if err := b.AddInternalChildRef(key, ref); err != nil {
			return nil, err
		}
	}
	cleanNode := b.Finish()

	// Encode paired [TwigMeta, TwigBloom].
	var meta node.TwigMetaData
	runs := [4][]tfWalkDesc{in.Run0Descs, in.Run1Descs, in.Run2Descs, in.Run3Descs}
	for r, descs := range runs {
		for i, d := range descs {
			ptr := page.LeafLogPtr{
				FileID:           d.FileID,
				Offset:           uint64((r*256 + i + 1) * 4096),
				RecordLengthHint: 512,
			}.WithKnownNoValuePtrs(true)
			if err := meta.AddRunDesc(r, node.TwigDeltaPageDesc{
				Ptr:        ptr,
				FirstChild: d.FirstChild,
				LastChild:  d.LastChild,
			}); err != nil {
				return nil, err
			}
		}
	}
	metaBuf := make([]byte, page.PageSize)
	bloomBuf := make([]byte, page.PageSize)
	if err := meta.EncodeInto(metaBuf, in.MetaPageID, bloomBuf, in.BloomPageID); err != nil {
		return nil, err
	}

	dirtyBuf := make([]byte, page.PageSize)
	ok, err := node.CopyInternalWithTwigMeta(dirtyBuf, cleanNode, 11, in.MetaPageID)
	if err != nil || !ok {
		return nil, fmt.Errorf("CopyInternalWithTwigMeta ok=%v err=%v", ok, err)
	}
	dirtyNode := node.NewNodeView(dirtyBuf)
	metaNode := node.NewNodeView(metaBuf)
	bloomNode := node.NewNodeView(bloomBuf)

	pagesByID := map[uint64]*node.Node{
		in.MetaPageID:  &metaNode,
		in.BloomPageID: &bloomNode,
	}

	var (
		stack      []uint64
		indexPages []uint64
		fileIDs    []uint32
		seenFiles  = make(map[uint32]struct{})
	)
	recordPtrs := func(ptrs []page.LeafLogPtr) error {
		for _, p := range ptrs {
			if _, exists := seenFiles[p.FileID]; !exists {
				seenFiles[p.FileID] = struct{}{}
				fileIDs = append(fileIDs, p.FileID)
			}
		}
		return nil
	}
	if err := dirtyNode.WalkInternalChildrenBatch(&stack, recordPtrs); err != nil {
		return nil, err
	}
	for len(stack) > 0 {
		pid := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if mut == tfMutDropBloomPageFromWalk && pid == in.BloomPageID {
			continue
		}
		indexPages = append(indexPages, pid)
		aux := pagesByID[pid]
		if aux == nil {
			return nil, fmt.Errorf("unexpected auxiliary page id %d", pid)
		}
		if err := aux.WalkInternalChildrenBatch(&stack, recordPtrs); err != nil {
			return nil, err
		}
	}
	if fileIDs == nil {
		fileIDs = []uint32{}
	}
	if indexPages == nil {
		indexPages = []uint64{}
	}
	return json.Marshal(tfReachabilityOutput{
		IndexPages: indexPages,
		FileIDs:    fileIDs,
	})
}

func twigFrontiersGoldenSeeds() []proofs.GoldenVector {
	return []proofs.GoldenVector{
		{
			Name: "trace_chronological_minor_slots_and_shadow_precedence",
			Op:   "run_trace",
			Input: json.RawMessage(`{
				"child_count": 328,
				"max_keys_per_page": 24,
				"initial_base": [{"key": 1, "val": 100}, {"key": 2, "val": 200}, {"key": 3, "val": 300}],
				"steps": [
					{"op": "apply_batch", "entries": [{"key": 1, "val": 101}, {"key": 4, "val": 401}], "touched_children": 2},
					{"op": "apply_batch", "entries": [{"key": 1, "val": 102}, {"key": 2, "del": true}], "touched_children": 2},
					{"op": "apply_batch", "entries": [{"key": 5, "val": 503}], "touched_children": 1},
					{"op": "lookup", "key": 1},
					{"op": "lookup", "key": 2},
					{"op": "lookup", "key": 3},
					{"op": "lookup", "key": 4},
					{"op": "lookup", "key": 5},
					{"op": "drain"},
					{"op": "lookup", "key": 1},
					{"op": "lookup", "key": 2},
					{"op": "lookup", "key": 3}
				]
			}`),
		},
		{
			Name: "trace_minor_suffix_fold_2_and_1_then_major_fold_run0",
			Op:   "run_trace",
			Input: json.RawMessage(`{
				"child_count": 328,
				"max_keys_per_page": 2,
				"initial_base": [{"key": 10, "val": 1000}],
				"steps": [
					{"op": "apply_batch", "entries": [{"key": 1, "val": 10}, {"key": 2, "val": 20}], "touched_children": 2},
					{"op": "apply_batch", "entries": [{"key": 3, "val": 30}, {"key": 4, "val": 40}], "touched_children": 2},
					{"op": "apply_batch", "entries": [{"key": 5, "val": 50}, {"key": 6, "val": 60}], "touched_children": 2},
					{"op": "apply_batch", "entries": [{"key": 3, "val": 31}, {"key": 7, "val": 70}], "touched_children": 2},
					{"op": "lookup", "key": 3},
					{"op": "lookup", "key": 5},
					{"op": "lookup", "key": 7},
					{"op": "apply_batch", "entries": [{"key": 1, "del": true}, {"key": 8, "val": 80}], "touched_children": 2},
					{"op": "lookup", "key": 1},
					{"op": "lookup", "key": 8},
					{"op": "drain"},
					{"op": "lookup", "key": 1},
					{"op": "lookup", "key": 3},
					{"op": "lookup", "key": 10}
				]
			}`),
		},
		{
			Name: "trace_clean_direct_bypass_high_density",
			Op:   "run_trace",
			Input: json.RawMessage(`{
				"child_count": 328,
				"max_keys_per_page": 24,
				"initial_base": [{"key": 1, "val": 1}],
				"steps": [
					{"op": "apply_batch", "entries": [{"key": 1, "val": 11}, {"key": 2, "val": 22}, {"key": 3, "val": 33}], "touched_children": 1},
					{"op": "lookup", "key": 1},
					{"op": "lookup", "key": 3}
				]
			}`),
		},
		{
			Name: "trace_ineligible_batch_forces_synchronous_drain",
			Op:   "run_trace",
			Input: json.RawMessage(`{
				"child_count": 328,
				"max_keys_per_page": 24,
				"initial_base": [{"key": 1, "val": 10}, {"key": 2, "val": 20}],
				"steps": [
					{"op": "apply_batch", "entries": [{"key": 1, "val": 11}], "touched_children": 1},
					{"op": "apply_batch", "entries": [{"key": 2, "del": true}, {"key": 3, "val": 33}], "touched_children": 2, "eligible": false},
					{"op": "lookup", "key": 1},
					{"op": "lookup", "key": 2},
					{"op": "lookup", "key": 3}
				]
			}`),
		},
		{
			Name: "trace_tombstone_resurrection_across_runs",
			Op:   "run_trace",
			Input: json.RawMessage(`{
				"child_count": 328,
				"max_keys_per_page": 24,
				"initial_base": [{"key": 7, "val": 700}],
				"steps": [
					{"op": "apply_batch", "entries": [{"key": 7, "del": true}], "touched_children": 1},
					{"op": "lookup", "key": 7},
					{"op": "apply_batch", "entries": [{"key": 7, "val": 777}], "touched_children": 1},
					{"op": "lookup", "key": 7},
					{"op": "drain"},
					{"op": "lookup", "key": 7}
				]
			}`),
		},
		{
			Name: "find_child_range_overlapping_multi_page_single_child",
			Op:   "find_child_range",
			Input: json.RawMessage(`{
				"descs": [
					{"first_child": 0, "last_child": 3},
					{"first_child": 3, "last_child": 3},
					{"first_child": 3, "last_child": 7},
					{"first_child": 8, "last_child": 12}
				],
				"child_idx": 3
			}`),
		},
		{
			Name: "find_child_range_gap_returns_empty",
			Op:   "find_child_range",
			Input: json.RawMessage(`{
				"descs": [
					{"first_child": 0, "last_child": 2},
					{"first_child": 5, "last_child": 9}
				],
				"child_idx": 4
			}`),
		},
		{
			Name: "find_child_range_empty_run",
			Op:   "find_child_range",
			Input: json.RawMessage(`{
				"descs": [],
				"child_idx": 0
			}`),
		},
		{
			Name: "reachability_meta_bloom_and_all_four_runs",
			Op:   "check_reachability",
			Input: json.RawMessage(`{
				"meta_page_id": 500,
				"bloom_page_id": 501,
				"base_file_ids": [1, 1, 2],
				"run0_descs": [{"file_id": 10, "first_child": 0, "last_child": 1}],
				"run1_descs": [{"file_id": 11, "first_child": 0, "last_child": 0}],
				"run2_descs": [{"file_id": 12, "first_child": 1, "last_child": 2}],
				"run3_descs": [{"file_id": 13, "first_child": 2, "last_child": 2}]
			}`),
		},
	}
}

func tfCanonicalEqual(a, b json.RawMessage) (bool, error) {
	var va, vb any
	if err := json.Unmarshal(a, &va); err != nil {
		return false, err
	}
	if err := json.Unmarshal(b, &vb); err != nil {
		return false, err
	}
	ba, err := json.Marshal(va)
	if err != nil {
		return false, err
	}
	bb, err := json.Marshal(vb)
	if err != nil {
		return false, err
	}
	return string(ba) == string(bb), nil
}

func tfEvalOp(op string, in json.RawMessage, mut tfMutationMode) (json.RawMessage, error) {
	switch op {
	case "run_trace":
		return tfEvalTrace(in, mut)
	case "find_child_range":
		return tfEvalFindChildRange(in, mut)
	case "check_reachability":
		return tfEvalReachability(in, mut)
	default:
		return nil, fmt.Errorf("unknown twig_frontiers op %q", op)
	}
}

func TestTwigFrontiersGoldenVectors(t *testing.T) {
	client := proofs.OpenOracle(t)
	vecs := proofs.CheckOrUpdateVectors(t, client, twigFrontiersDomain, twigFrontiersGoldenSeeds())
	for _, v := range vecs {
		got, err := tfEvalOp(v.Op, v.Input, tfMutNone)
		if err != nil {
			t.Fatalf("vector %q (%s) Go evaluation failed: %v", v.Name, v.Op, err)
		}
		ok, err := tfCanonicalEqual(v.Expected, got)
		if err != nil || !ok {
			t.Fatalf("vector %q (%s) diverged from Lean golden expected:\n  want: %s\n  got:  %s (err=%v)",
				v.Name, v.Op, string(v.Expected), string(got), err)
		}
	}
}

func TestTwigFrontiersLeanDifferential(t *testing.T) {
	client := proofs.OpenOracle(t)
	if client == nil {
		// Zero-Lean fallback: golden vectors already exercised production Go
		// against committed Lean outputs without skipping.
		vecs := proofs.LoadVectorFile(t, nil, twigFrontiersDomain)
		for _, v := range vecs {
			got, err := tfEvalOp(v.Op, v.Input, tfMutNone)
			if err != nil {
				t.Fatalf("fallback vector %q failed: %v", v.Name, err)
			}
			ok, err := tfCanonicalEqual(v.Expected, got)
			if err != nil || !ok {
				t.Fatalf("fallback vector %q diverged: want=%s got=%s err=%v", v.Name, string(v.Expected), string(got), err)
			}
		}
		return
	}

	deep := strings.EqualFold(strings.TrimSpace(os.Getenv("TREEDB_LEAN_DEEP")), "1") ||
		strings.EqualFold(strings.TrimSpace(os.Getenv("TREEDB_LEAN_DEEP")), "true")
	findTrials := 500
	traceTrials := 400
	walkTrials := 150
	if deep {
		findTrials = 2500
		traceTrials = 1500
		walkTrials = 500
	}

	rng := rand.New(rand.NewSource(1446001))

	// 1. Differential FindChildRange directly against production node.TwigMetaView.FindChildRange.
	for tc := 0; tc < findTrials; tc++ {
		nPages := rng.Intn(node.TwigMaxRun0Pages + 1)
		descs := make([]tfChildSpan, nPages)
		cursor := 0
		for p := 0; p < nPages; p++ {
			if p > 0 && rng.Intn(3) != 0 {
				cursor += rng.Intn(3)
			}
			firstC := cursor
			lastC := firstC + rng.Intn(4)
			descs[p] = tfChildSpan{FirstChild: uint16(firstC), LastChild: uint16(lastC)}
			if rng.Intn(2) == 0 {
				cursor = lastC
			} else {
				cursor = lastC + 1
			}
		}
		maxChild := cursor + 2
		childIdx := uint16(rng.Intn(maxChild + 1))
		inBytes, err := json.Marshal(tfFindChildRangeInput{Descs: descs, ChildIdx: childIdx})
		if err != nil {
			t.Fatalf("marshal find_child_range input: %v", err)
		}
		want, err := client.CallRaw(twigFrontiersDomain, "find_child_range", inBytes)
		if err != nil {
			t.Fatalf("lean find_child_range trial=%d: %v", tc, err)
		}
		got, err := tfEvalFindChildRange(inBytes, tfMutNone)
		if err != nil {
			t.Fatalf("go find_child_range trial=%d: %v", tc, err)
		}
		ok, err := tfCanonicalEqual(want, got)
		if err != nil || !ok {
			t.Fatalf("find_child_range mismatch trial=%d:\n  in:   %s\n  want: %s\n  got:  %s", tc, string(inBytes), string(want), string(got))
		}
	}

	// 2. Differential multi-step Twig-Log state-machine traces against Lean run_trace.
	for tc := 0; tc < traceTrials; tc++ {
		nBase := rng.Intn(12)
		base := make([]tfBasePair, 0, nBase)
		usedBase := make(map[uint64]struct{}, nBase)
		for i := 0; i < nBase; i++ {
			k := uint64(rng.Intn(20))
			if _, ok := usedBase[k]; ok {
				continue
			}
			usedBase[k] = struct{}{}
			base = append(base, tfBasePair{Key: k, Val: uint64(100 + rng.Intn(900))})
		}
		maxPerPage := uint64(1 + rng.Intn(4))
		nSteps := 6 + rng.Intn(14)
		steps := make([]tfTraceStep, 0, nSteps+4)
		for s := 0; s < nSteps; s++ {
			pick := rng.Intn(10)
			switch {
			case pick < 6:
				nOps := 1 + rng.Intn(6)
				entries := make([]tfEntry, nOps)
				for i := 0; i < nOps; i++ {
					del := rng.Intn(4) == 0
					e := tfEntry{Key: uint64(rng.Intn(20)), Del: del}
					if !del {
						e.Val = uint64(1 + rng.Intn(10000))
					}
					entries[i] = e
				}
				touched := uint64(1 + rng.Intn(4))
				elig := rng.Intn(10) != 0
				steps = append(steps, tfTraceStep{
					Op:              "apply_batch",
					Entries:         entries,
					TouchedChildren: touched,
					Eligible:        &elig,
				})
			case pick < 9:
				steps = append(steps, tfTraceStep{
					Op:  "lookup",
					Key: tfUint64Ptr(uint64(rng.Intn(20))),
				})
			default:
				steps = append(steps, tfTraceStep{Op: "drain"})
			}
		}
		// Final lookup probes across keys 0..3.
		for k := uint64(0); k < 4; k++ {
			steps = append(steps, tfTraceStep{Op: "lookup", Key: tfUint64Ptr(k)})
		}
		inBytes, err := json.Marshal(tfTraceInput{
			ChildCount:     328,
			MaxKeysPerPage: maxPerPage,
			InitialBase:    base,
			Steps:          steps,
		})
		if err != nil {
			t.Fatalf("marshal run_trace input: %v", err)
		}
		want, err := client.CallRaw(twigFrontiersDomain, "run_trace", inBytes)
		if err != nil {
			t.Fatalf("lean run_trace trial=%d: %v", tc, err)
		}
		got, err := tfEvalTrace(inBytes, tfMutNone)
		if err != nil {
			t.Fatalf("go run_trace trial=%d: %v", tc, err)
		}
		ok, err := tfCanonicalEqual(want, got)
		if err != nil || !ok {
			t.Fatalf("run_trace mismatch trial=%d:\n  want: %s\n  got:  %s", tc, string(want), string(got))
		}
	}

	// 3. Differential WalkInternalChildrenBatch reachability directly against production node.Node.
	for tc := 0; tc < walkTrials; tc++ {
		nBase := 2 + rng.Intn(16)
		baseFiles := make([]uint32, nBase)
		for i := range baseFiles {
			baseFiles[i] = uint32(1 + rng.Intn(5))
		}
		genRun := func(maxN int) []tfWalkDesc {
			n := rng.Intn(maxN + 1)
			out := make([]tfWalkDesc, n)
			for i := range out {
				out[i] = tfWalkDesc{
					FileID:     uint32(10 + rng.Intn(20)),
					FirstChild: uint16(i % nBase),
					LastChild:  uint16(i % nBase),
				}
			}
			return out
		}
		in := tfReachabilityInput{
			MetaPageID:  uint64(1000 + tc*2),
			BloomPageID: uint64(1001 + tc*2),
			BaseFileIDs: baseFiles,
			Run0Descs:   genRun(6),
			Run1Descs:   genRun(4),
			Run2Descs:   genRun(4),
			Run3Descs:   genRun(4),
		}
		inBytes, err := json.Marshal(in)
		if err != nil {
			t.Fatalf("marshal check_reachability: %v", err)
		}
		want, err := client.CallRaw(twigFrontiersDomain, "check_reachability", inBytes)
		if err != nil {
			t.Fatalf("lean check_reachability trial=%d: %v", tc, err)
		}
		got, err := tfEvalReachability(inBytes, tfMutNone)
		if err != nil {
			t.Fatalf("go check_reachability trial=%d: %v", tc, err)
		}
		ok, err := tfCanonicalEqual(want, got)
		if err != nil || !ok {
			// Compare as sets if order differed (production WalkInternalChildrenBatch emits in exact same order,
			// so exact equality should hold; assert exact match first).
			var wOut, gOut tfReachabilityOutput
			_ = json.Unmarshal(want, &wOut)
			_ = json.Unmarshal(got, &gOut)
			slices.Sort(wOut.IndexPages)
			slices.Sort(gOut.IndexPages)
			slices.Sort(wOut.FileIDs)
			slices.Sort(gOut.FileIDs)
			t.Fatalf("check_reachability mismatch trial=%d:\n  want: %s\n  got:  %s", tc, string(want), string(got))
		}
	}
}

func TestTwigFrontiersLeanMutationControls(t *testing.T) {
	client := proofs.OpenOracle(t)
	vecs := proofs.LoadVectorFile(t, client, twigFrontiersDomain)
	byName := make(map[string]proofs.GoldenVector, len(vecs))
	for _, v := range vecs {
		byName[v.Name] = v
	}

	controls := []struct {
		name   string
		vector string
		mut    tfMutationMode
	}{
		{
			name:   "twig-newer-batch-appended-below-occupied-minor-run",
			vector: "trace_chronological_minor_slots_and_shadow_precedence",
			mut:    tfMutAppendBelowOccupiedMinorRun,
		},
		{
			name:   "twig-find-child-range-off-by-one",
			vector: "find_child_range_overlapping_multi_page_single_child",
			mut:    tfMutFindChildRangeOffByOne,
		},
		{
			name:   "twig-walk-drops-bloom-page",
			vector: "reachability_meta_bloom_and_all_four_runs",
			mut:    tfMutDropBloomPageFromWalk,
		},
	}

	for _, c := range controls {
		t.Run(c.name, func(t *testing.T) {
			v, ok := byName[c.vector]
			if !ok {
				t.Fatalf("missing golden vector %q", c.vector)
			}
			clean, err := tfEvalOp(v.Op, v.Input, tfMutNone)
			if err != nil {
				t.Fatalf("clean evaluator failed: %v", err)
			}
			if eq, err := tfCanonicalEqual(v.Expected, clean); err != nil || !eq {
				t.Fatalf("clean baseline diverged from Lean expected:\n  want: %s\n  got:  %s (err=%v)",
					string(v.Expected), string(clean), err)
			}
			mutated, err := tfEvalOp(v.Op, v.Input, c.mut)
			if err != nil {
				t.Fatalf("mutated evaluator errored instead of diverging: %v", err)
			}
			if eq, err := tfCanonicalEqual(v.Expected, mutated); err != nil || eq {
				t.Fatalf("mutant %q SURVIVED (matched Lean expected=%s)", c.name, string(v.Expected))
			}
		})
	}
}
