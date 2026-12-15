package rootpublication

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"

	"treedb.dev/engine/page"
	"treedb.dev/internal/proofs"
)

type leanCapsuleSlot struct {
	SlotID     uint64 `json:"slot_id"`
	Valid      bool   `json:"valid"`
	CommitSeq  uint64 `json:"commit_seq"`
	DurableSeq uint64 `json:"durable_seq"`
}

type leanSelectCapsuleReq struct {
	SlotA leanCapsuleSlot `json:"slot_a"`
	SlotB leanCapsuleSlot `json:"slot_b"`
}

type leanSelectCapsuleResp struct {
	Selected   bool   `json:"selected"`
	SlotID     uint64 `json:"slot_id,omitempty"`
	CommitSeq  uint64 `json:"commit_seq,omitempty"`
	DurableSeq uint64 `json:"durable_seq,omitempty"`
}

type capsuleImageKind string

const (
	capsuleKindValid          capsuleImageKind = "valid"
	capsuleKindNil            capsuleImageKind = "nil"
	capsuleKindTruncated      capsuleImageKind = "truncated"
	capsuleKindCorruptHeader  capsuleImageKind = "corrupt_header"
	capsuleKindCorruptDir     capsuleImageKind = "corrupt_dir"
	capsuleKindSwappedSlot    capsuleImageKind = "swapped_slot"
	capsuleKindWrongArenaUUID capsuleImageKind = "wrong_arena_uuid"
	capsuleKindValidatorErr   capsuleImageKind = "validator_err"
)

type capsuleCase struct {
	kindA       capsuleImageKind
	seqA        uint64
	kindB       capsuleImageKind
	seqB        uint64
	nilValidate bool
}

func encodeTestCapsuleV6(t *testing.T, slot uint64, seq uint64, arenaUUID [16]byte) []byte {
	t.Helper()
	rec, dir := capsuleFixtureV6(t, seq)
	rec.Primary.ArenaUUID = arenaUUID
	rec.Record.DurableSeq = 1
	rec.Record.AppliedCommandLSN = 0

	var parent *DurablePrimaryRootRecordV5
	var parentDir []byte
	if seq > 1 {
		pRec, pDir := capsuleFixtureV6(t, seq-1)
		pRec.Primary.ArenaUUID = arenaUUID
		pRec.Record.DurableSeq = 1
		pRec.Record.AppliedCommandLSN = 0
		rec.Record.DurableSeq = 2
		parent = &pRec
		parentDir = pDir
	}

	buf := make([]byte, PrimaryCapsuleSizeV6)
	if err := EncodePrimaryCapsuleV6(buf, slot, rec, dir, parent, parentDir); err != nil {
		t.Fatalf("EncodePrimaryCapsuleV6(slot=%d, seq=%d): %v", slot, seq, err)
	}
	return buf
}

func buildCapsuleSlotImage(t *testing.T, slot uint64, kind capsuleImageKind, seq uint64, expectedUUID [16]byte) ([]byte, leanCapsuleSlot, bool) {
	t.Helper()
	durableSeq := uint64(1)
	if seq > 1 {
		durableSeq = 2
	}
	switch kind {
	case capsuleKindValid:
		img := encodeTestCapsuleV6(t, slot, seq, expectedUUID)
		return img, leanCapsuleSlot{SlotID: slot, Valid: true, CommitSeq: seq, DurableSeq: durableSeq}, false
	case capsuleKindNil:
		return nil, leanCapsuleSlot{SlotID: slot, Valid: false, CommitSeq: 0, DurableSeq: 0}, false
	case capsuleKindTruncated:
		img := encodeTestCapsuleV6(t, slot, seq, expectedUUID)
		return img[:PrimaryCapsuleSizeV6-1], leanCapsuleSlot{SlotID: slot, Valid: false, CommitSeq: seq, DurableSeq: durableSeq}, false
	case capsuleKindCorruptHeader:
		img := encodeTestCapsuleV6(t, slot, seq, expectedUUID)
		img[0] ^= 0x01
		return img, leanCapsuleSlot{SlotID: slot, Valid: false, CommitSeq: seq, DurableSeq: durableSeq}, false
	case capsuleKindCorruptDir:
		img := encodeTestCapsuleV6(t, slot, seq, expectedUUID)
		img[page.PageSize+200] ^= 0x01
		return img, leanCapsuleSlot{SlotID: slot, Valid: false, CommitSeq: seq, DurableSeq: durableSeq}, false
	case capsuleKindSwappedSlot:
		otherSlot := uint64(1 - slot)
		img := encodeTestCapsuleV6(t, otherSlot, seq, expectedUUID)
		return img, leanCapsuleSlot{SlotID: slot, Valid: false, CommitSeq: seq, DurableSeq: durableSeq}, false
	case capsuleKindWrongArenaUUID:
		wrongUUID := expectedUUID
		wrongUUID[0] ^= 0xff
		img := encodeTestCapsuleV6(t, slot, seq, wrongUUID)
		return img, leanCapsuleSlot{SlotID: slot, Valid: false, CommitSeq: seq, DurableSeq: durableSeq}, false
	case capsuleKindValidatorErr:
		img := encodeTestCapsuleV6(t, slot, seq, expectedUUID)
		return img, leanCapsuleSlot{SlotID: slot, Valid: false, CommitSeq: seq, DurableSeq: durableSeq}, true
	default:
		t.Fatalf("unknown capsuleImageKind %q", kind)
		return nil, leanCapsuleSlot{}, false
	}
}

func evalGoSelectCapsule(t *testing.T, tc capsuleCase, selector func([2][]byte, [16]byte, func(PrimaryCapsuleViewV6) error) (PrimaryCapsuleViewV6, error)) (leanSelectCapsuleReq, leanSelectCapsuleResp) {
	t.Helper()
	expectedUUID := [16]byte{9}
	imgA, slotA, failValA := buildCapsuleSlotImage(t, 0, tc.kindA, tc.seqA, expectedUUID)
	imgB, slotB, failValB := buildCapsuleSlotImage(t, 1, tc.kindB, tc.seqB, expectedUUID)

	var validate func(PrimaryCapsuleViewV6) error
	if !tc.nilValidate {
		validate = func(v PrimaryCapsuleViewV6) error {
			if v.Slot() == 0 && failValA {
				return errors.New("injected slot 0 validator error")
			}
			if v.Slot() == 1 && failValB {
				return errors.New("injected slot 1 validator error")
			}
			return nil
		}
	} else {
		slotA.Valid = false
		slotB.Valid = false
	}

	req := leanSelectCapsuleReq{SlotA: slotA, SlotB: slotB}
	view, err := selector([2][]byte{imgA, imgB}, expectedUUID, validate)
	if err != nil {
		if !errors.Is(err, ErrPrimaryCapsuleV6) {
			t.Fatalf("SelectPrimaryCapsulesV6 returned unexpected error %v, want ErrPrimaryCapsuleV6", err)
		}
		return req, leanSelectCapsuleResp{Selected: false}
	}
	return req, leanSelectCapsuleResp{
		Selected:   true,
		SlotID:     view.Slot(),
		CommitSeq:  view.Current().Record.CommitSeq,
		DurableSeq: view.Current().Record.DurableSeq,
	}
}

func callLeanSelectCapsule(t *testing.T, client *proofs.OracleClient, req leanSelectCapsuleReq) leanSelectCapsuleResp {
	t.Helper()
	raw, err := client.Call("capsule_storeid", "select_capsule", req)
	if err != nil {
		t.Fatalf("lean oracle capsule_storeid/select_capsule failed: %v", err)
	}
	var resp leanSelectCapsuleResp
	if err := json.Unmarshal(raw, &resp); err != nil {
		t.Fatalf("decode lean select_capsule response %s: %v", string(raw), err)
	}
	return resp
}

func shrinkCapsuleReq(initial leanSelectCapsuleReq, stillFails func(leanSelectCapsuleReq) bool) leanSelectCapsuleReq {
	next := func(r leanSelectCapsuleReq) []leanSelectCapsuleReq {
		var out []leanSelectCapsuleReq
		if r.SlotA.CommitSeq > 1 && r.SlotB.CommitSeq > 1 {
			c := r
			c.SlotA.CommitSeq--
			c.SlotB.CommitSeq--
			if c.SlotA.CommitSeq == 1 {
				c.SlotA.DurableSeq = 1
			}
			if c.SlotB.CommitSeq == 1 {
				c.SlotB.DurableSeq = 1
			}
			out = append(out, c)
		}
		if r.SlotA.CommitSeq > 1 {
			c := r
			c.SlotA.CommitSeq--
			if c.SlotA.DurableSeq > 1 && c.SlotA.CommitSeq == 1 {
				c.SlotA.DurableSeq = 1
			}
			out = append(out, c)
		}
		if r.SlotB.CommitSeq > 1 {
			c := r
			c.SlotB.CommitSeq--
			if c.SlotB.DurableSeq > 1 && c.SlotB.CommitSeq == 1 {
				c.SlotB.DurableSeq = 1
			}
			out = append(out, c)
		}
		if r.SlotA.Valid {
			c := r
			c.SlotA.Valid = false
			out = append(out, c)
		}
		if r.SlotB.Valid {
			c := r
			c.SlotB.Valid = false
			out = append(out, c)
		}
		return out
	}
	minReq, _ := proofs.Shrink(initial, next, stillFails, 32)
	return minReq
}

func TestSelectPrimaryCapsulesV6LeanDiff(t *testing.T) {
	client := proofs.OpenOracle(t)
	if client == nil {
		t.Logf("live Lean oracle absent; running zero-Lean golden vector verification via TestSelectPrimaryCapsulesV6LeanGoldenVectors")
		TestSelectPrimaryCapsulesV6LeanGoldenVectors(t)
		return
	}

	kinds := []capsuleImageKind{
		capsuleKindValid,
		capsuleKindNil,
		capsuleKindTruncated,
		capsuleKindCorruptHeader,
		capsuleKindCorruptDir,
		capsuleKindSwappedSlot,
		capsuleKindWrongArenaUUID,
		capsuleKindValidatorErr,
	}
	seqs := []uint64{1, 2, 3}

	checked := 0
	for _, kindA := range kinds {
		seqAs := []uint64{1}
		if kindA == capsuleKindValid || kindA == capsuleKindCorruptHeader || kindA == capsuleKindValidatorErr {
			seqAs = seqs
		}
		for _, seqA := range seqAs {
			for _, kindB := range kinds {
				seqBs := []uint64{1}
				if kindB == capsuleKindValid || kindB == capsuleKindCorruptHeader || kindB == capsuleKindValidatorErr {
					seqBs = seqs
				}
				for _, seqB := range seqBs {
					tc := capsuleCase{kindA: kindA, seqA: seqA, kindB: kindB, seqB: seqB}
					req, goResp := evalGoSelectCapsule(t, tc, SelectPrimaryCapsulesV6)
					leanResp := callLeanSelectCapsule(t, client, req)
					checked++
					if goResp != leanResp {
						inJSON, _ := json.Marshal(req)
						leanJSON, _ := json.Marshal(leanResp)
						goJSON, _ := json.Marshal(goResp)
						scaffold := proofs.FormatCounterexampleScaffold("capsule_storeid", "select_capsule", inJSON, leanJSON, goJSON)
						t.Fatalf("SelectPrimaryCapsulesV6 diverged from Lean (case=%+v):\n%s", tc, scaffold)
					}
				}
			}
		}
	}

	// Explicitly verify validate == nil fails closed even with two valid capsules.
	nilValCase := capsuleCase{kindA: capsuleKindValid, seqA: 1, kindB: capsuleKindValid, seqB: 2, nilValidate: true}
	req, goResp := evalGoSelectCapsule(t, nilValCase, SelectPrimaryCapsulesV6)
	leanResp := callLeanSelectCapsule(t, client, req)
	checked++
	if goResp != leanResp || goResp.Selected {
		inJSON, _ := json.Marshal(req)
		leanJSON, _ := json.Marshal(leanResp)
		goJSON, _ := json.Marshal(goResp)
		scaffold := proofs.FormatCounterexampleScaffold("capsule_storeid", "select_capsule", inJSON, leanJSON, goJSON)
		t.Fatalf("SelectPrimaryCapsulesV6(validate=nil) diverged from Lean:\n%s", scaffold)
	}
	t.Logf("verified %d exhaustive SelectPrimaryCapsulesV6 cases against Lean oracle", checked)
}

func loadCapsuleStoreIDVectorsReadOnly(t *testing.T) []proofs.GoldenVector {
	t.Helper()
	path, err := proofs.DefaultVectorsPath("capsule_storeid")
	if err != nil {
		t.Fatalf("resolve capsule_storeid golden vector path: %v", err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read golden vector file %q: %v", path, err)
	}
	var fileData proofs.GoldenVectorFile
	if err := json.Unmarshal(raw, &fileData); err != nil {
		t.Fatalf("decode golden vector file %q: %v", path, err)
	}
	if fileData.Domain != "capsule_storeid" {
		t.Fatalf("golden vector file %q domain mismatch: got %q, want %q", path, fileData.Domain, "capsule_storeid")
	}
	if len(fileData.Vectors) == 0 {
		t.Fatalf("golden vector file %q contains no vectors", path)
	}
	for _, v := range fileData.Vectors {
		if len(bytes.TrimSpace(v.Expected)) == 0 {
			t.Fatalf("golden vector %q in %q is missing required 'expected' field", v.Name, path)
		}
	}
	return fileData.Vectors
}

func TestSelectPrimaryCapsulesV6LeanMutationNegativeControls(t *testing.T) {
	client := proofs.OpenOracle(t)
	var cachedVectors []proofs.GoldenVector
	if client == nil {
		cachedVectors = loadCapsuleStoreIDVectorsReadOnly(t)
	}

	// Reference evaluator: live Lean oracle when available, else committed golden vectors.
	evalRef := func(req leanSelectCapsuleReq) (leanSelectCapsuleResp, bool) {
		if client != nil {
			return callLeanSelectCapsule(t, client, req), true
		}
		for _, v := range cachedVectors {
			if v.Op != "select_capsule" {
				continue
			}
			var vr leanSelectCapsuleReq
			if err := json.Unmarshal(v.Input, &vr); err == nil && vr == req {
				var exp leanSelectCapsuleResp
				if err := json.Unmarshal(v.Expected, &exp); err == nil {
					return exp, true
				}
			}
		}
		return leanSelectCapsuleResp{}, false
	}

	caseFromReq := func(r leanSelectCapsuleReq) capsuleCase {
		kindA := capsuleKindCorruptHeader
		if r.SlotA.Valid {
			kindA = capsuleKindValid
		}
		kindB := capsuleKindCorruptHeader
		if r.SlotB.Valid {
			kindB = capsuleKindValid
		}
		seqA := r.SlotA.CommitSeq
		if seqA == 0 {
			seqA = 1
		}
		seqB := r.SlotB.CommitSeq
		if seqB == 0 {
			seqB = 1
		}
		return capsuleCase{kindA: kindA, seqA: seqA, kindB: kindB, seqB: seqB}
	}

	// Mutation (a): buggy selector that accepts equal CommitSeq instead of failing closed.
	mutAcceptEqual := func(images [2][]byte, uuid [16]byte, validate func(PrimaryCapsuleViewV6) error) (PrimaryCapsuleViewV6, error) {
		var selected PrimaryCapsuleViewV6
		if validate == nil {
			return selected, ErrPrimaryCapsuleV6
		}
		for slot, image := range images {
			v, e := DecodePrimaryCapsuleV6(image, uint64(slot), uuid)
			if e != nil || validate(v) != nil {
				continue
			}
			// BUG: omits equal CommitSeq rejection!
			if selected.image == nil || selected.current.Record.CommitSeq < v.current.Record.CommitSeq {
				selected = v
			}
		}
		if selected.image == nil {
			return selected, ErrPrimaryCapsuleV6
		}
		return selected, nil
	}

	tcEqual := capsuleCase{kindA: capsuleKindValid, seqA: 2, kindB: capsuleKindValid, seqB: 2}
	reqEq, mutRespEq := evalGoSelectCapsule(t, tcEqual, mutAcceptEqual)
	refEq, ok := evalRef(reqEq)
	if !ok {
		t.Fatalf("reference oracle missing equal CommitSeq vector")
	}
	if mutRespEq == refEq {
		t.Fatalf("mutation negative control (a) failed: harness did not detect accepting equal CommitSeq (got %+v)", mutRespEq)
	}
	// Verify shrinker + scaffold generation on the detected mutation by re-evaluating
	// both mutant and reference oracle on candidate shrunk inputs.
	minEq := shrinkCapsuleReq(reqEq, func(r leanSelectCapsuleReq) bool {
		if r.SlotA.CommitSeq == 0 || r.SlotB.CommitSeq == 0 {
			return false
		}
		ref, ok := evalRef(r)
		if !ok {
			return false
		}
		actualReq, mutResp := evalGoSelectCapsule(t, caseFromReq(r), mutAcceptEqual)
		if actualReq != r {
			return false
		}
		return mutResp != ref
	})
	if minEq.SlotA.CommitSeq != 1 || minEq.SlotB.CommitSeq != 1 {
		t.Fatalf("expected shrunk equal-CommitSeq counterexample to reach seq=1, got %+v", minEq)
	}
	minRefEq, ok := evalRef(minEq)
	if !ok {
		t.Fatalf("reference oracle missing shrunk equal-CommitSeq vector %+v", minEq)
	}
	minActualReq, minMutRespEq := evalGoSelectCapsule(t, caseFromReq(minEq), mutAcceptEqual)
	if minActualReq != minEq {
		t.Fatalf("shrunk request mismatch: got %+v, want %+v", minActualReq, minEq)
	}
	if minMutRespEq == minRefEq {
		t.Fatalf("shrunk equal-CommitSeq counterexample %+v no longer diverges from reference (got %+v)", minEq, minMutRespEq)
	}
	inJSON, _ := json.Marshal(minEq)
	leanJSON, _ := json.Marshal(minRefEq)
	goJSON, _ := json.Marshal(minMutRespEq)
	scaffold := proofs.FormatCounterexampleScaffold("capsule_storeid", "select_capsule", inJSON, leanJSON, goJSON)
	if !strings.Contains(scaffold, "-- input: "+string(inJSON)) ||
		!strings.Contains(scaffold, "-- lean:  "+string(leanJSON)) ||
		!strings.Contains(scaffold, "-- go:    "+string(goJSON)) {
		t.Fatalf("counterexample scaffold did not reflect shrunk input and results:\n%s", scaffold)
	}

	// Mutation (b): buggy selector that selects older valid slot over newer valid slot.
	mutPickOlder := func(images [2][]byte, uuid [16]byte, validate func(PrimaryCapsuleViewV6) error) (PrimaryCapsuleViewV6, error) {
		var selected PrimaryCapsuleViewV6
		if validate == nil {
			return selected, ErrPrimaryCapsuleV6
		}
		for slot, image := range images {
			v, e := DecodePrimaryCapsuleV6(image, uint64(slot), uuid)
			if e != nil || validate(v) != nil {
				continue
			}
			if selected.image != nil && selected.current.Record.CommitSeq == v.current.Record.CommitSeq {
				return PrimaryCapsuleViewV6{}, ErrPrimaryCapsuleV6
			}
			// BUG: inverted comparison selects older valid slot!
			if selected.image == nil || selected.current.Record.CommitSeq > v.current.Record.CommitSeq {
				selected = v
			}
		}
		if selected.image == nil {
			return selected, ErrPrimaryCapsuleV6
		}
		return selected, nil
	}

	tcAsc := capsuleCase{kindA: capsuleKindValid, seqA: 1, kindB: capsuleKindValid, seqB: 2}
	reqAsc, mutRespAsc := evalGoSelectCapsule(t, tcAsc, mutPickOlder)
	refAsc, ok := evalRef(reqAsc)
	if !ok {
		t.Fatalf("reference oracle missing ascending CommitSeq vector")
	}
	if mutRespAsc == refAsc {
		t.Fatalf("mutation negative control (b) failed: harness did not detect selecting older slot over newer slot (got %+v)", mutRespAsc)
	}
}

func TestSelectPrimaryCapsulesV6LeanGoldenVectors(t *testing.T) {
	client := proofs.OpenOracle(t)
	vectors := loadCapsuleStoreIDVectorsReadOnly(t)

	matched := 0
	for _, v := range vectors {
		if v.Op != "select_capsule" {
			continue
		}
		var req leanSelectCapsuleReq
		if err := json.Unmarshal(v.Input, &req); err != nil {
			t.Fatalf("vector %q: decode input: %v", v.Name, err)
		}
		var want leanSelectCapsuleResp
		if err := json.Unmarshal(v.Expected, &want); err != nil {
			t.Fatalf("vector %q: decode expected: %v", v.Name, err)
		}
		if client != nil {
			if leanGot := callLeanSelectCapsule(t, client, req); leanGot != want {
				t.Fatalf("vector %q: live Lean oracle got %+v, want %+v (input=%s)", v.Name, leanGot, want, string(v.Input))
			}
		}

		kindA := capsuleKindCorruptHeader
		if req.SlotA.Valid {
			kindA = capsuleKindValid
		}
		kindB := capsuleKindCorruptHeader
		if req.SlotB.Valid {
			kindB = capsuleKindValid
		}
		seqA := req.SlotA.CommitSeq
		if seqA == 0 {
			seqA = 1
		}
		seqB := req.SlotB.CommitSeq
		if seqB == 0 {
			seqB = 1
		}
		_, got := evalGoSelectCapsule(t, capsuleCase{kindA: kindA, seqA: seqA, kindB: kindB, seqB: seqB}, SelectPrimaryCapsulesV6)
		if got != want {
			t.Fatalf("vector %q: SelectPrimaryCapsulesV6 got %+v, want %+v (input=%s)", v.Name, got, want, string(v.Input))
		}
		matched++
	}
	if matched == 0 {
		t.Fatalf("no select_capsule golden vectors found in capsule_storeid_vectors.json")
	}
	t.Logf("verified %d select_capsule golden vectors against real SelectPrimaryCapsulesV6 (live_lean=%v)", matched, client != nil)
}
