package rootpublication

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"treedb.dev/internal/proofs"
)

const (
	cowPrefixDomain = "cow_prefix"
	cowPrefixOp     = "run_trace"
)

var (
	errDiffMockAppend  = errors.New("mock canonical append failure")
	errDiffMockRelease = errors.New("mock custody release failure")
)

type cowInitialFrontiers struct {
	V    uint64 `json:"v"`
	C    uint64 `json:"c"`
	W    uint64 `json:"w"`
	SSeq uint64 `json:"s_seq"`
	SLSN uint64 `json:"s_lsn"`
}

type cowTraceOp struct {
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

func uint64Ptr(v uint64) *uint64 { return &v }

type cowTraceInput struct {
	Capacity int                 `json:"capacity"`
	Initial  cowInitialFrontiers `json:"initial"`
	Ops      []cowTraceOp        `json:"ops"`
}

type cowStepObs struct {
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

type cowTraceOutput struct {
	Steps []cowStepObs `json:"steps"`
}

type diffMockCustody struct {
	id          uint64
	releaseFail bool
	onRelease   func(uint64)
}

func (m *diffMockCustody) ReleaseAccepted() error {
	if m.onRelease != nil {
		m.onRelease(m.id)
	}
	if m.releaseFail {
		return errDiffMockRelease
	}
	return nil
}

func classifyAcceptedErr(err error) string {
	if err == nil {
		return "ok"
	}
	if errors.Is(err, errDiffMockAppend) || errors.Is(err, errDiffMockRelease) {
		return "poison"
	}
	if errors.Is(err, ErrAcceptedCapacity) {
		return "capacity"
	}
	if errors.Is(err, ErrAcceptedReceipt) {
		return "receipt"
	}
	if errors.Is(err, ErrClosed) {
		return "closed"
	}
	return "poison"
}

type cowMutationMode int

const (
	cowMutationNone cowMutationMode = iota
	cowMutationDrainDuringActiveCut
	cowMutationAdvanceSOnReleaseError
	cowMutationRetireUnsealedHead
)

func runGoAcceptedTrace(input cowTraceInput, mutation cowMutationMode) (cowTraceOutput, error) {
	c := &Coordinator{}
	initFrontiers := LogicalFrontiers{
		V: input.Initial.V,
		C: input.Initial.C,
		W: input.Initial.W,
		S: SealedPrefix{
			LogicalSequence: input.Initial.SSeq,
			CanonicalLSN:    input.Initial.SLSN,
		},
	}
	if err := c.ConfigureAcceptedPrefix(input.Capacity, initFrontiers); err != nil {
		return cowTraceOutput{}, fmt.Errorf("ConfigureAcceptedPrefix: %w", err)
	}

	tickets := make(map[uint64]AcceptedTicket)
	cuts := make(map[uint64]AcceptedCut)
	roots := LogicalRootSet{Raw: 1, Semantic: 1}

	stepReleased := make([]uint64, 0)
	recordRelease := func(id uint64) {
		stepReleased = append(stepReleased, id)
	}

	out := cowTraceOutput{
		Steps: make([]cowStepObs, 0, len(input.Ops)),
	}

	for _, op := range input.Ops {
		stepReleased = stepReleased[:0]
		var stepErr error

		switch op.Op {
		case "reserve":
			ticket, err := c.ReserveAccepted(op.Maintenance)
			stepErr = err
			if err == nil {
				tickets[ticket.nonce] = ticket
			}

		case "cancel":
			ticket, ok := tickets[op.TicketNonce]
			if !ok {
				ticket = AcceptedTicket{owner: c, slot: -1, nonce: op.TicketNonce}
			}
			stepErr = ticket.CancelAccepted()

		case "record_assigned":
			ticket, ok := tickets[op.TicketNonce]
			if !ok {
				ticket = AcceptedTicket{owner: c, slot: -1, nonce: op.TicketNonce}
			}
			var appendErr error
			if op.AppendErr {
				appendErr = errDiffMockAppend
			}
			stepErr = ticket.RecordAssignedRange(op.FirstLSN, op.LastLSN, appendErr, op.Stable)

		case "install":
			ticket, ok := tickets[op.TicketNonce]
			if !ok {
				ticket = AcceptedTicket{owner: c, slot: -1, nonce: op.TicketNonce}
			}
			var custody AcceptedCustody
			if op.CustodyID != 0 {
				custody = &diffMockCustody{
					id:          op.CustodyID,
					releaseFail: op.ReleaseFail,
					onRelease:   recordRelease,
				}
			}
			stepErr = ticket.InstallAccepted(AcceptedDescriptor{
				Sequence:    op.Seq,
				RootNeutral: op.RootNeutral,
				Custody:     custody,
			})

		case "observe_stable_wal":
			c.ObserveStableWAL(op.LSN)

		case "capture_cut":
			cut, err := c.CaptureAcceptedCut(SealedPrefix{
				LogicalSequence: op.ThroughV,
				CanonicalLSN:    op.ThroughC,
			}, roots)
			stepErr = err
			if err == nil {
				cuts[cut.nonce] = cut
			}

		case "complete_handoff":
			cut, ok := cuts[op.CutNonce]
			if !ok {
				cut = AcceptedCut{owner: c, nonce: op.CutNonce}
			}
			receiptThrough := cut.through
			if op.ReceiptThroughSeq != nil {
				receiptThrough.LogicalSequence = *op.ReceiptThroughSeq
			}
			if op.ReceiptThroughLSN != nil {
				receiptThrough.CanonicalLSN = *op.ReceiptThroughLSN
			}
			seal := PhysicalSealReceipt{
				coordinator:  c,
				sequence:     op.SealSeq,
				logicalOwner: c,
				cutNonce:     cut.nonce,
				through:      receiptThrough,
			}
			c.mu.Lock()
			if op.AlreadySealed {
				c.durable.commitSeq = op.SealSeq
			} else {
				c.durable.commitSeq = 0
			}
			c.mu.Unlock()
			stepErr = cut.CompleteHandoff(seal)

		case "abandon_cut":
			cut, ok := cuts[op.CutNonce]
			if !ok {
				cut = AcceptedCut{owner: c, nonce: op.CutNonce}
			}
			stepErr = cut.Abandon()

		case "observe_physical_seal":
			c.observeAcceptedPhysicalSeal(c, op.SealSeq)

		case "drain_sealed":
			stepErr = runGoDrain(c, mutation)

		case "close":
			stepErr = c.CloseAccepted()

		default:
			return cowTraceOutput{}, fmt.Errorf("unknown op %q", op.Op)
		}

		f := c.LogicalFrontiers()
		c.accepted.mu.Lock()
		activeCutPresent := c.accepted.activeCut != 0
		c.accepted.mu.Unlock()
		relCopy := make([]uint64, len(stepReleased))
		copy(relCopy, stepReleased)
		out.Steps = append(out.Steps, cowStepObs{
			Err:              classifyAcceptedErr(stepErr),
			V:                f.V,
			C:                f.C,
			W:                f.W,
			SSeq:             f.S.LogicalSequence,
			SLSN:             f.S.CanonicalLSN,
			Pending:          c.AcceptedPendingCount(),
			Poisoned:         c.AcceptedError() != nil,
			ActiveCutPresent: activeCutPresent,
			Released:         relCopy,
		})
	}

	return out, nil
}

// runGoDrain invokes Coordinator.drainSealedAccepted normally, or applies one
// of the embedded mutation negative controls for harness self-testing.
func runGoDrain(c *Coordinator, mutation cowMutationMode) error {
	switch mutation {
	case cowMutationNone:
		return c.drainSealedAccepted()

	case cowMutationDrainDuringActiveCut:
		// Mutation (a): erroneously ignore activeCut != 0 during drain.
		p := &c.accepted
		p.mu.Lock()
		savedCut := p.activeCut
		p.activeCut = 0
		p.mu.Unlock()
		err := c.drainSealedAccepted()
		p.mu.Lock()
		p.activeCut = savedCut
		p.mu.Unlock()
		return err

	case cowMutationAdvanceSOnReleaseError:
		// Mutation (b): erroneously advance S to the endpoint of the release
		// that actually failed during this drain call.
		p := &c.accepted
		p.mu.Lock()
		wasPoisoned := p.poison != nil
		p.mu.Unlock()
		err := c.drainSealedAccepted()
		if err != nil && !wasPoisoned {
			p.mu.Lock()
			if p.count > 0 {
				e := &p.entries[p.order[p.head]]
				if e.released && e.releaseErr != nil && errors.Is(e.releaseErr, err) {
					p.frontiers.S.LogicalSequence = e.receipt.LogicalSequence
					if e.receipt.CanonicalLSN != 0 {
						p.frontiers.S.CanonicalLSN = e.receipt.CanonicalLSN
					}
				}
			}
			p.mu.Unlock()
		}
		return err

	case cowMutationRetireUnsealedHead:
		// Mutation (c): keep the e.handedOff prerequisite and the normal
		// custody-release path, bypassing ONLY the !e.receipt.Sealed check.
		p := &c.accepted
		p.mu.Lock()
		var toggledSlot int
		toggled := false
		if p.poison == nil && !p.closed && p.count > 0 && p.activeCut == 0 {
			slot := p.order[p.head]
			e := &p.entries[slot]
			if e.handedOff && !e.receipt.Sealed && !e.retiring {
				e.receipt.Sealed = true
				toggledSlot = slot
				toggled = true
			}
		}
		p.mu.Unlock()
		err := c.drainSealedAccepted()
		if toggled {
			p.mu.Lock()
			if p.count > 0 && p.order[p.head] == toggledSlot {
				p.entries[toggledSlot].receipt.Sealed = false
			}
			p.mu.Unlock()
		}
		return err

	default:
		return c.drainSealedAccepted()
	}
}

func runLeanAcceptedTrace(client *proofs.OracleClient, input cowTraceInput) (cowTraceOutput, json.RawMessage, error) {
	raw, err := client.Call(cowPrefixDomain, cowPrefixOp, input)
	if err != nil {
		return cowTraceOutput{}, nil, err
	}
	var out cowTraceOutput
	if err := json.Unmarshal(raw, &out); err != nil {
		return cowTraceOutput{}, raw, fmt.Errorf("decode lean trace output: %w", err)
	}
	for i := range out.Steps {
		if out.Steps[i].Released == nil {
			out.Steps[i].Released = []uint64{}
		}
	}
	return out, raw, nil
}

func compareTraces(goOut, leanOut cowTraceOutput) (int, bool) {
	if len(goOut.Steps) != len(leanOut.Steps) {
		return -1, false
	}
	for i := range goOut.Steps {
		if !reflect.DeepEqual(goOut.Steps[i], leanOut.Steps[i]) {
			return i, false
		}
	}
	return -1, true
}

func shrinkTraceCandidates(in cowTraceInput) []cowTraceInput {
	n := len(in.Ops)
	if n <= 1 {
		return nil
	}
	cands := make([]cowTraceInput, 0, n+1)
	// Try dropping the last op first (shortest failing prefix).
	prefix := cowTraceInput{
		Capacity: in.Capacity,
		Initial:  in.Initial,
		Ops:      append([]cowTraceOp(nil), in.Ops[:n-1]...),
	}
	cands = append(cands, prefix)
	// Try halving the trace.
	if n > 2 {
		half := cowTraceInput{
			Capacity: in.Capacity,
			Initial:  in.Initial,
			Ops:      append([]cowTraceOp(nil), in.Ops[:n/2]...),
		}
		cands = append(cands, half)
	}
	// Try removing each single op.
	for i := n - 2; i >= 0; i-- {
		ops := make([]cowTraceOp, 0, n-1)
		ops = append(ops, in.Ops[:i]...)
		ops = append(ops, in.Ops[i+1:]...)
		cands = append(cands, cowTraceInput{
			Capacity: in.Capacity,
			Initial:  in.Initial,
			Ops:      ops,
		})
	}
	return cands
}

type cowDivergenceResult struct {
	input       cowTraceInput
	stepIdx     int
	goOut       cowTraceOutput
	leanRaw     json.RawMessage
	shrinkSteps int
	oracleErr   error
}

func shrinkCowDivergence(
	input cowTraceInput,
	initialStepIdx int,
	initialGoOut cowTraceOutput,
	initialLeanRaw json.RawMessage,
	evalGo func(cowTraceInput) (cowTraceOutput, error),
	evalLean func(cowTraceInput) (cowTraceOutput, json.RawMessage, error),
) cowDivergenceResult {
	res := cowDivergenceResult{
		input:   input,
		stepIdx: initialStepIdx,
		goOut:   initialGoOut,
		leanRaw: initialLeanRaw,
	}
	_, shrinkSteps := proofs.Shrink(input, shrinkTraceCandidates, func(cand cowTraceInput) bool {
		if res.oracleErr != nil {
			return false
		}
		g, gErr := evalGo(cand)
		if gErr != nil {
			return false
		}
		l, lRaw, lErr := evalLean(cand)
		if lErr != nil {
			res.oracleErr = lErr
			return false
		}
		idx, eq := compareTraces(g, l)
		if !eq {
			res.input = cand
			res.stepIdx = idx
			res.goOut = g
			res.leanRaw = lRaw
			return true
		}
		return false
	}, 128)
	res.shrinkSteps = shrinkSteps
	return res
}

func assertTraceMatchesLean(t *testing.T, client *proofs.OracleClient, name string, input cowTraceInput) {
	t.Helper()
	goOut, err := runGoAcceptedTrace(input, cowMutationNone)
	if err != nil {
		t.Fatalf("%s: Go trace error: %v", name, err)
	}
	leanOut, leanRaw, err := runLeanAcceptedTrace(client, input)
	if err != nil {
		t.Fatalf("%s: Lean oracle error: %v", name, err)
	}
	if stepIdx, ok := compareTraces(goOut, leanOut); !ok {
		shrunk := shrinkCowDivergence(
			input, stepIdx, goOut, leanRaw,
			func(cand cowTraceInput) (cowTraceOutput, error) {
				return runGoAcceptedTrace(cand, cowMutationNone)
			},
			func(cand cowTraceInput) (cowTraceOutput, json.RawMessage, error) {
				return runLeanAcceptedTrace(client, cand)
			},
		)
		minInRaw, _ := json.Marshal(shrunk.input)
		minGoRaw, _ := json.Marshal(shrunk.goOut)
		scaffold := proofs.FormatCounterexampleScaffold(cowPrefixDomain, cowPrefixOp, minInRaw, shrunk.leanRaw, minGoRaw)
		if shrunk.oracleErr != nil {
			t.Fatalf("%s: Go vs Lean divergence at step %d (shrunk in %d steps to %d ops; shrink stopped on oracle error: %v):\n%s",
				name, shrunk.stepIdx, shrunk.shrinkSteps, len(shrunk.input.Ops), shrunk.oracleErr, scaffold)
		}
		t.Fatalf("%s: Go vs Lean divergence at step %d (shrunk in %d steps to %d ops):\n%s",
			name, shrunk.stepIdx, shrunk.shrinkSteps, len(shrunk.input.Ops), scaffold)
	}
}

func cowBoundaryTraces() []struct {
	Name  string
	Input cowTraceInput
} {
	return []struct {
		Name  string
		Input cowTraceInput
	}{
		{
			Name: "basic_reserve_install_cut_handoff_seal_drain_close",
			Input: cowTraceInput{
				Capacity: 2,
				Ops: []cowTraceOp{
					{Op: "reserve", Maintenance: false},
					{Op: "record_assigned", TicketNonce: 1, FirstLSN: 1, LastLSN: 1},
					{Op: "install", TicketNonce: 1, Seq: 1, CustodyID: 10},
					{Op: "capture_cut", ThroughV: 1, ThroughC: 1},
					{Op: "complete_handoff", CutNonce: 1, SealSeq: 1, AlreadySealed: false},
					{Op: "drain_sealed"},
					{Op: "observe_physical_seal", SealSeq: 1},
					{Op: "drain_sealed"},
					{Op: "close"},
				},
			},
		},
		{
			Name: "capacity_exhaustion_and_maintenance_reserve",
			Input: cowTraceInput{
				Capacity: 1,
				Ops: []cowTraceOp{
					{Op: "reserve", Maintenance: false},
					{Op: "reserve", Maintenance: false},
					{Op: "reserve", Maintenance: true},
					{Op: "reserve", Maintenance: true},
					{Op: "cancel", TicketNonce: 2},
					{Op: "cancel", TicketNonce: 2},
					{Op: "reserve", Maintenance: true},
					{Op: "record_assigned", TicketNonce: 1, FirstLSN: 1, LastLSN: 1},
					{Op: "cancel", TicketNonce: 1},
					{Op: "install", TicketNonce: 1, Seq: 1, CustodyID: 1},
					{Op: "record_assigned", TicketNonce: 3, FirstLSN: 2, LastLSN: 2},
					{Op: "install", TicketNonce: 3, Seq: 1, RootNeutral: true, CustodyID: 2},
					{Op: "close"},
				},
			},
		},
		{
			Name: "active_cut_blocks_drain_and_abandon_resumes",
			Input: cowTraceInput{
				Capacity: 2,
				Ops: []cowTraceOp{
					{Op: "reserve", Maintenance: false},
					{Op: "record_assigned", TicketNonce: 1, FirstLSN: 1, LastLSN: 1},
					{Op: "install", TicketNonce: 1, Seq: 1, CustodyID: 11},
					{Op: "capture_cut", ThroughV: 1, ThroughC: 1},
					{Op: "complete_handoff", CutNonce: 1, SealSeq: 1, AlreadySealed: false},
					{Op: "reserve", Maintenance: false},
					{Op: "record_assigned", TicketNonce: 2, FirstLSN: 2, LastLSN: 2},
					{Op: "install", TicketNonce: 2, Seq: 2, CustodyID: 12},
					{Op: "capture_cut", ThroughV: 2, ThroughC: 2},
					{Op: "observe_physical_seal", SealSeq: 1},
					{Op: "drain_sealed"},
					{Op: "abandon_cut", CutNonce: 1},
					{Op: "abandon_cut", CutNonce: 2},
					{Op: "abandon_cut", CutNonce: 2},
					{Op: "close"},
				},
			},
		},
		{
			Name: "release_failure_poisons_freezes_S_and_no_double_release",
			Input: cowTraceInput{
				Capacity: 2,
				Ops: []cowTraceOp{
					{Op: "reserve", Maintenance: false},
					{Op: "record_assigned", TicketNonce: 1, FirstLSN: 1, LastLSN: 1},
					{Op: "install", TicketNonce: 1, Seq: 1, CustodyID: 21, ReleaseFail: true},
					{Op: "reserve", Maintenance: false},
					{Op: "record_assigned", TicketNonce: 2, FirstLSN: 2, LastLSN: 2},
					{Op: "install", TicketNonce: 2, Seq: 2, CustodyID: 22},
					{Op: "capture_cut", ThroughV: 1, ThroughC: 1},
					{Op: "complete_handoff", CutNonce: 1, SealSeq: 1, AlreadySealed: false},
					{Op: "observe_physical_seal", SealSeq: 1},
					{Op: "drain_sealed"},
					{Op: "drain_sealed"},
					{Op: "reserve", Maintenance: false},
					{Op: "close"},
					{Op: "close"},
				},
			},
		},
		{
			Name: "uncertain_append_poisons_and_blocks_install",
			Input: cowTraceInput{
				Capacity: 2,
				Ops: []cowTraceOp{
					{Op: "reserve", Maintenance: false},
					{Op: "reserve", Maintenance: false},
					{Op: "record_assigned", TicketNonce: 1, FirstLSN: 1, LastLSN: 1, AppendErr: true},
					{Op: "install", TicketNonce: 1, Seq: 1, CustodyID: 31},
					{Op: "record_assigned", TicketNonce: 2, FirstLSN: 2, LastLSN: 2, AppendErr: false},
					{Op: "cancel", TicketNonce: 1},
					{Op: "close"},
				},
			},
		},
		{
			Name: "coalescing_and_root_neutral_and_wal_frontier",
			Input: cowTraceInput{
				Capacity: 2,
				Ops: []cowTraceOp{
					{Op: "reserve", Maintenance: false},
					{Op: "record_assigned", TicketNonce: 1, FirstLSN: 1, LastLSN: 1},
					{Op: "install", TicketNonce: 1, Seq: 1},
					{Op: "reserve", Maintenance: false},
					{Op: "record_assigned", TicketNonce: 2, FirstLSN: 2, LastLSN: 3},
					{Op: "install", TicketNonce: 2, Seq: 2},
					{Op: "reserve", Maintenance: false},
					{Op: "record_assigned", TicketNonce: 3, FirstLSN: 4, LastLSN: 4, Stable: true},
					{Op: "install", TicketNonce: 3, Seq: 2, RootNeutral: true},
					{Op: "observe_stable_wal", LSN: 4},
					{Op: "capture_cut", ThroughV: 2, ThroughC: 4},
					{Op: "complete_handoff", CutNonce: 1, SealSeq: 2, AlreadySealed: true},
					{Op: "close"},
				},
			},
		},
		{
			Name: "unsealed_head_never_retires_on_drain",
			Input: cowTraceInput{
				Capacity: 2,
				Ops: []cowTraceOp{
					{Op: "reserve", Maintenance: false},
					{Op: "record_assigned", TicketNonce: 1, FirstLSN: 1, LastLSN: 1},
					{Op: "install", TicketNonce: 1, Seq: 1, CustodyID: 41},
					{Op: "drain_sealed"},
					{Op: "capture_cut", ThroughV: 1, ThroughC: 1},
					{Op: "complete_handoff", CutNonce: 1, SealSeq: 5, AlreadySealed: false},
					{Op: "observe_physical_seal", SealSeq: 4},
					{Op: "drain_sealed"},
					{Op: "observe_physical_seal", SealSeq: 5},
					{Op: "drain_sealed"},
					{Op: "close"},
				},
			},
		},
		{
			Name: "assigned_invalid_install_poisons_and_post_close_ops",
			Input: cowTraceInput{
				Capacity: 2,
				Ops: []cowTraceOp{
					{Op: "reserve", Maintenance: false},
					{Op: "record_assigned", TicketNonce: 1, FirstLSN: 2, LastLSN: 2},
					{Op: "install", TicketNonce: 1, Seq: 1, CustodyID: 51},
					{Op: "reserve", Maintenance: false},
					{Op: "close"},
					{Op: "reserve", Maintenance: false},
					{Op: "install", TicketNonce: 1, Seq: 1},
					{Op: "capture_cut", ThroughV: 0, ThroughC: 0},
				},
			},
		},
		{
			Name: "zero_nonce_cut_rejected_without_drain",
			Input: cowTraceInput{
				Capacity: 2,
				Ops: []cowTraceOp{
					{Op: "reserve", Maintenance: false},
					{Op: "record_assigned", TicketNonce: 1, FirstLSN: 1, LastLSN: 1},
					{Op: "install", TicketNonce: 1, Seq: 1, CustodyID: 61},
					{Op: "capture_cut", ThroughV: 1, ThroughC: 1},
					{Op: "complete_handoff", CutNonce: 1, SealSeq: 1, AlreadySealed: false},
					{Op: "observe_physical_seal", SealSeq: 1},
					{Op: "complete_handoff", CutNonce: 0, SealSeq: 1, AlreadySealed: false},
					{Op: "abandon_cut", CutNonce: 0},
					{Op: "drain_sealed"},
					{Op: "close"},
				},
			},
		},
		{
			Name: "sequence_exhaustion_at_max_uint64",
			Input: cowTraceInput{
				Capacity: 2,
				Initial: cowInitialFrontiers{
					V:    math.MaxUint64,
					C:    10,
					W:    10,
					SSeq: math.MaxUint64,
					SLSN: 10,
				},
				Ops: []cowTraceOp{
					{Op: "reserve", Maintenance: false},
					{Op: "install", TicketNonce: 1, Seq: 0, RootNeutral: false, CustodyID: 71},
					{Op: "install", TicketNonce: 1, Seq: math.MaxUint64, RootNeutral: false, CustodyID: 71},
					{Op: "install", TicketNonce: 1, Seq: math.MaxUint64, RootNeutral: true, CustodyID: 71},
					{Op: "close"},
				},
			},
		},
		{
			Name: "drain_succeeds_first_then_fails_second_release",
			Input: cowTraceInput{
				Capacity: 2,
				Ops: []cowTraceOp{
					{Op: "reserve", Maintenance: false},
					{Op: "record_assigned", TicketNonce: 1, FirstLSN: 1, LastLSN: 1},
					{Op: "install", TicketNonce: 1, Seq: 1, CustodyID: 81, ReleaseFail: false},
					{Op: "reserve", Maintenance: false},
					{Op: "record_assigned", TicketNonce: 2, FirstLSN: 2, LastLSN: 2},
					{Op: "install", TicketNonce: 2, Seq: 2, CustodyID: 82, ReleaseFail: true},
					{Op: "capture_cut", ThroughV: 2, ThroughC: 2},
					{Op: "complete_handoff", CutNonce: 1, SealSeq: 1, AlreadySealed: false},
					{Op: "observe_physical_seal", SealSeq: 1},
					{Op: "drain_sealed"},
					{Op: "drain_sealed"},
					{Op: "close"},
				},
			},
		},
		{
			Name: "mismatched_receipt_through_rejected_then_matching_completes",
			Input: cowTraceInput{
				Capacity: 2,
				Ops: []cowTraceOp{
					{Op: "reserve", Maintenance: false},
					{Op: "record_assigned", TicketNonce: 1, FirstLSN: 1, LastLSN: 1},
					{Op: "install", TicketNonce: 1, Seq: 1, CustodyID: 91},
					{Op: "capture_cut", ThroughV: 1, ThroughC: 1},
					{Op: "complete_handoff", CutNonce: 1, SealSeq: 1, AlreadySealed: true, ReceiptThroughSeq: uint64Ptr(0), ReceiptThroughLSN: uint64Ptr(1)},
					{Op: "complete_handoff", CutNonce: 1, SealSeq: 1, AlreadySealed: true, ReceiptThroughSeq: uint64Ptr(1), ReceiptThroughLSN: uint64Ptr(2)},
					{Op: "complete_handoff", CutNonce: 1, SealSeq: 1, AlreadySealed: true},
					{Op: "close"},
				},
			},
		},
	}
}

func seedCowGoldenVectors(t *testing.T) []proofs.GoldenVector {
	t.Helper()
	traces := cowBoundaryTraces()
	out := make([]proofs.GoldenVector, 0, len(traces))
	for _, tr := range traces {
		raw, err := json.Marshal(tr.Input)
		if err != nil {
			t.Fatalf("marshal seed vector %q: %v", tr.Name, err)
		}
		out = append(out, proofs.GoldenVector{
			Name:  tr.Name,
			Op:    cowPrefixOp,
			Input: raw,
		})
	}
	return out
}

func generateRandomCowTrace(rng *rand.Rand, maxOps int) cowTraceInput {
	capVal := 1 + rng.Intn(4)
	initV := uint64(rng.Intn(3))
	initC := uint64(rng.Intn(3))
	initW := uint64(0)
	if initC > 0 {
		initW = uint64(rng.Intn(int(initC) + 1))
	}
	initSSeq := uint64(0)
	if initV > 0 {
		initSSeq = uint64(rng.Intn(int(initV) + 1))
	}
	initSLSN := uint64(0)
	if initC > 0 {
		initSLSN = uint64(rng.Intn(int(initC) + 1))
	}

	in := cowTraceInput{
		Capacity: capVal,
		Initial: cowInitialFrontiers{
			V:    initV,
			C:    initC,
			W:    initW,
			SSeq: initSSeq,
			SLSN: initSLSN,
		},
	}

	numOps := 1 + rng.Intn(maxOps)
	in.Ops = make([]cowTraceOp, 0, numOps)

	// Lightweight shadow tracking to bias random ops toward valid, deep states
	// while still injecting invalid/boundary arguments ~20% of the time.
	nextTicket := uint64(1)
	nextCut := uint64(1)
	nextCustody := uint64(1)
	curV := initV
	curC := initC
	sealSeq := uint64(1)
	closed := false

	for step := 0; step < numOps; step++ {
		pick := rng.Intn(100)
		switch {
		case pick < 16: // reserve
			in.Ops = append(in.Ops, cowTraceOp{
				Op:          "reserve",
				Maintenance: rng.Intn(4) == 0,
			})
			nextTicket++

		case pick < 24: // cancel
			tn := uint64(rng.Intn(int(nextTicket) + 1))
			in.Ops = append(in.Ops, cowTraceOp{
				Op:          "cancel",
				TicketNonce: tn,
			})

		case pick < 40: // record_assigned
			tn := uint64(1)
			if nextTicket > 1 {
				tn = uint64(1 + rng.Intn(int(nextTicket-1)))
			}
			if rng.Intn(6) == 0 {
				tn = nextTicket + 2
			}
			first := curC + 1
			last := first + uint64(rng.Intn(2))
			if rng.Intn(8) == 0 {
				first = 0
				last = 0
			} else if rng.Intn(8) == 0 {
				first = curC + 2
				last = curC + 1
			}
			appendErr := rng.Intn(14) == 0
			stable := rng.Intn(3) == 0
			in.Ops = append(in.Ops, cowTraceOp{
				Op:          "record_assigned",
				TicketNonce: tn,
				FirstLSN:    first,
				LastLSN:     last,
				AppendErr:   appendErr,
				Stable:      stable,
			})

		case pick < 58: // install
			tn := uint64(1)
			if nextTicket > 1 {
				tn = uint64(1 + rng.Intn(int(nextTicket-1)))
			}
			rootNeutral := rng.Intn(4) == 0
			seq := curV + 1
			if rootNeutral {
				seq = curV
			}
			if rng.Intn(10) == 0 {
				seq = curV + 2
			}
			var custodyID uint64
			releaseFail := false
			if rng.Intn(2) == 0 {
				custodyID = nextCustody
				nextCustody++
				releaseFail = rng.Intn(12) == 0
			}
			in.Ops = append(in.Ops, cowTraceOp{
				Op:          "install",
				TicketNonce: tn,
				Seq:         seq,
				RootNeutral: rootNeutral,
				CustodyID:   custodyID,
				ReleaseFail: releaseFail,
			})
			if !rootNeutral && seq == curV+1 {
				curV = seq
			}
			curC += uint64(rng.Intn(2))

		case pick < 64: // observe_stable_wal
			lsn := uint64(0)
			if curC > 0 {
				lsn = uint64(rng.Intn(int(curC) + 1))
			}
			in.Ops = append(in.Ops, cowTraceOp{
				Op:  "observe_stable_wal",
				LSN: lsn,
			})

		case pick < 74: // capture_cut
			tv := curV
			tc := curC
			if rng.Intn(5) == 0 && tv > 0 {
				tv--
			}
			if rng.Intn(5) == 0 && tc > 0 {
				tc--
			}
			in.Ops = append(in.Ops, cowTraceOp{
				Op:       "capture_cut",
				ThroughV: tv,
				ThroughC: tc,
			})
			nextCut++

		case pick < 82: // complete_handoff
			cn := uint64(1)
			if rng.Intn(10) == 0 {
				cn = 0 // invalid zero-nonce cut
			} else if nextCut > 1 {
				cn = uint64(1 + rng.Intn(int(nextCut-1)))
			}
			sSeq := sealSeq
			if rng.Intn(10) == 0 {
				sSeq = 0 // invalid receipt
			} else {
				sealSeq++
			}
			op := cowTraceOp{
				Op:            "complete_handoff",
				CutNonce:      cn,
				SealSeq:       sSeq,
				AlreadySealed: rng.Intn(3) == 0,
			}
			if rng.Intn(8) == 0 {
				op.ReceiptThroughSeq = uint64Ptr(uint64(rng.Intn(int(curV) + 2)))
				op.ReceiptThroughLSN = uint64Ptr(uint64(rng.Intn(int(curC) + 2)))
			}
			in.Ops = append(in.Ops, op)

		case pick < 88: // abandon_cut
			cn := uint64(1)
			if rng.Intn(10) == 0 {
				cn = 0 // invalid zero-nonce cut
			} else if nextCut > 1 {
				cn = uint64(1 + rng.Intn(int(nextCut-1)))
			}
			in.Ops = append(in.Ops, cowTraceOp{
				Op:       "abandon_cut",
				CutNonce: cn,
			})

		case pick < 93: // observe_physical_seal
			sSeq := uint64(rng.Intn(int(sealSeq) + 2))
			in.Ops = append(in.Ops, cowTraceOp{
				Op:      "observe_physical_seal",
				SealSeq: sSeq,
			})

		case pick < 97: // drain_sealed
			in.Ops = append(in.Ops, cowTraceOp{
				Op: "drain_sealed",
			})

		default: // close
			if !closed || rng.Intn(3) == 0 {
				in.Ops = append(in.Ops, cowTraceOp{Op: "close"})
				closed = true
			} else {
				in.Ops = append(in.Ops, cowTraceOp{Op: "drain_sealed"})
			}
		}
	}

	return in
}

func TestAcceptedPrefixLeanDifferential(t *testing.T) {
	client := proofs.OpenOracle(t)
	vectors := proofs.CheckOrUpdateVectors(t, client, cowPrefixDomain, seedCowGoldenVectors(t))

	// 1. Verify every committed golden vector against the real Go Coordinator.
	for _, vec := range vectors {
		t.Run("golden/"+vec.Name, func(t *testing.T) {
			var in cowTraceInput
			if err := json.Unmarshal(vec.Input, &in); err != nil {
				t.Fatalf("decode golden input %q: %v", vec.Name, err)
			}
			var expected cowTraceOutput
			if err := json.Unmarshal(vec.Expected, &expected); err != nil {
				t.Fatalf("decode golden expected %q: %v", vec.Name, err)
			}
			for i := range expected.Steps {
				if expected.Steps[i].Released == nil {
					expected.Steps[i].Released = []uint64{}
				}
			}
			got, err := runGoAcceptedTrace(in, cowMutationNone)
			if err != nil {
				t.Fatalf("Go trace failed for %q: %v", vec.Name, err)
			}
			if stepIdx, ok := compareTraces(got, expected); !ok {
				gotRaw, _ := json.Marshal(got)
				scaffold := proofs.FormatCounterexampleScaffold(cowPrefixDomain, cowPrefixOp, vec.Input, vec.Expected, gotRaw)
				t.Fatalf("golden vector %q diverged at step %d:\n%s", vec.Name, stepIdx, scaffold)
			}
		})
	}

	if client == nil {
		return
	}

	// 2. Run handcrafted boundary traces directly against live Lean oracle.
	for _, tr := range cowBoundaryTraces() {
		t.Run("boundary/"+tr.Name, func(t *testing.T) {
			assertTraceMatchesLean(t, client, tr.Name, tr.Input)
		})
	}

	// 3. Deterministic randomized differential trace fuzzing.
	numTraces := 1000
	if v := strings.TrimSpace(os.Getenv("TREEDB_LEAN_DEEP")); v == "1" || strings.EqualFold(v, "true") {
		numTraces = 10000
	}
	rng := rand.New(rand.NewSource(20260417))
	for i := 0; i < numTraces; i++ {
		tr := generateRandomCowTrace(rng, 40)
		assertTraceMatchesLean(t, client, fmt.Sprintf("random_%05d", i), tr)
	}

	// 4. Verify Lean oracle rejects out-of-range coordinates, invalid capacity,
	// and invalid initial frontiers with specific error messages.
	t.Run("oracle_validation", func(t *testing.T) {
		assertLeanOracleInputValidation(t, client)
	})
}

func TestAcceptedPrefixLeanMutationNegativeControls(t *testing.T) {
	client := proofs.OpenOracle(t)
	vectors := proofs.CheckOrUpdateVectors(t, client, cowPrefixDomain, seedCowGoldenVectors(t))
	byName := make(map[string]proofs.GoldenVector, len(vectors))
	for _, v := range vectors {
		byName[v.Name] = v
	}

	cases := []struct {
		name              string
		vectorName        string
		mutation          cowMutationMode
		wantFirstDiffStep int
	}{
		{
			name:              "drain_during_active_cut",
			vectorName:        "active_cut_blocks_drain_and_abandon_resumes",
			mutation:          cowMutationDrainDuringActiveCut,
			wantFirstDiffStep: -1,
		},
		{
			name:              "advance_S_on_release_error",
			vectorName:        "release_failure_poisons_freezes_S_and_no_double_release",
			mutation:          cowMutationAdvanceSOnReleaseError,
			wantFirstDiffStep: -1,
		},
		{
			name:              "advance_S_on_second_entry_release_error",
			vectorName:        "drain_succeeds_first_then_fails_second_release",
			mutation:          cowMutationAdvanceSOnReleaseError,
			wantFirstDiffStep: -1,
		},
		{
			name:              "retire_unsealed_head",
			vectorName:        "unsealed_head_never_retires_on_drain",
			mutation:          cowMutationRetireUnsealedHead,
			wantFirstDiffStep: 7, // post-handoff drain after SealSeq=4 and before matching SealSeq=5
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			vec, ok := byName[tc.vectorName]
			if !ok {
				t.Fatalf("missing required golden vector %q", tc.vectorName)
			}
			var in cowTraceInput
			if err := json.Unmarshal(vec.Input, &in); err != nil {
				t.Fatalf("decode vector %q: %v", tc.vectorName, err)
			}
			var oracleOut cowTraceOutput
			if client != nil {
				var err error
				oracleOut, _, err = runLeanAcceptedTrace(client, in)
				if err != nil {
					t.Fatalf("live Lean oracle failed: %v", err)
				}
			} else {
				if err := json.Unmarshal(vec.Expected, &oracleOut); err != nil {
					t.Fatalf("decode expected %q: %v", tc.vectorName, err)
				}
				for i := range oracleOut.Steps {
					if oracleOut.Steps[i].Released == nil {
						oracleOut.Steps[i].Released = []uint64{}
					}
				}
			}

			// First verify unmutated Go matches oracle.
			cleanGo, err := runGoAcceptedTrace(in, cowMutationNone)
			if err != nil {
				t.Fatalf("unmutated Go trace failed: %v", err)
			}
			if stepIdx, eq := compareTraces(cleanGo, oracleOut); !eq {
				t.Fatalf("unmutated Go unexpectedly diverged from oracle at step %d", stepIdx)
			}

			// Now verify mutated Go MUST diverge from oracle.
			mutatedGo, err := runGoAcceptedTrace(in, tc.mutation)
			if err != nil {
				t.Fatalf("mutated Go trace failed: %v", err)
			}
			diffStep, eq := compareTraces(mutatedGo, oracleOut)
			if eq {
				b, _ := json.Marshal(mutatedGo)
				t.Fatalf("mutation negative control %q was NOT caught by differential harness (output=%s)", tc.name, bytes.TrimSpace(b))
			}
			if tc.wantFirstDiffStep >= 0 && diffStep != tc.wantFirstDiffStep {
				t.Fatalf("mutation negative control %q first diverged at step %d (%q), want step %d (%q)",
					tc.name, diffStep, in.Ops[diffStep].Op, tc.wantFirstDiffStep, in.Ops[tc.wantFirstDiffStep].Op)
			}
		})
	}
}

func TestAcceptedCutZeroNonceRejected(t *testing.T) {
	c := &Coordinator{}
	if err := c.ConfigureAcceptedPrefix(2, LogicalFrontiers{}); err != nil {
		t.Fatalf("ConfigureAcceptedPrefix: %v", err)
	}
	defer func() { _ = c.CloseAccepted() }()

	// Zero-value AcceptedCut{}.Abandon() remains a harmless no-op.
	if err := (AcceptedCut{}).Abandon(); err != nil {
		t.Fatalf("AcceptedCut{}.Abandon() = %v, want nil", err)
	}

	// Install, hand off, and seal one entry so a spurious drain would be observable.
	released := 0
	ticket, err := c.ReserveAccepted(false)
	if err != nil {
		t.Fatalf("ReserveAccepted: %v", err)
	}
	if err := ticket.RecordAssigned(1, nil, false); err != nil {
		t.Fatalf("RecordAssigned: %v", err)
	}
	if err := ticket.InstallAccepted(AcceptedDescriptor{
		Sequence: 1,
		Custody: &diffMockCustody{
			id: 1,
			onRelease: func(uint64) {
				released++
			},
		},
	}); err != nil {
		t.Fatalf("InstallAccepted: %v", err)
	}
	cut, err := c.CaptureAcceptedCut(SealedPrefix{LogicalSequence: 1, CanonicalLSN: 1}, LogicalRootSet{Raw: 1, Semantic: 1})
	if err != nil {
		t.Fatalf("CaptureAcceptedCut: %v", err)
	}
	seal := PhysicalSealReceipt{
		coordinator:  c,
		sequence:     1,
		logicalOwner: c,
		cutNonce:     cut.nonce,
		through:      cut.through,
	}
	if err := cut.CompleteHandoff(seal); err != nil {
		t.Fatalf("CompleteHandoff: %v", err)
	}
	c.observeAcceptedPhysicalSeal(c, 1)

	// No active cut now; forged owner-bound zero-nonce cut must be rejected on every method
	// and must not trigger drainSealedAccepted.
	zeroCut := AcceptedCut{owner: c, nonce: 0}
	if err := zeroCut.ValidatePhysicalCoverage(c, 0); !errors.Is(err, ErrAcceptedReceipt) {
		t.Fatalf("zeroCut.ValidatePhysicalCoverage = %v, want ErrAcceptedReceipt", err)
	}
	if err := zeroCut.Range(func(AcceptedDescriptor, AcceptedReceipt) error { return nil }); !errors.Is(err, ErrAcceptedReceipt) {
		t.Fatalf("zeroCut.Range = %v, want ErrAcceptedReceipt", err)
	}
	zeroSeal := PhysicalSealReceipt{
		coordinator:  c,
		sequence:     1,
		logicalOwner: c,
		cutNonce:     0,
	}
	if err := zeroCut.CompleteHandoff(zeroSeal); !errors.Is(err, ErrAcceptedReceipt) {
		t.Fatalf("zeroCut.CompleteHandoff = %v, want ErrAcceptedReceipt", err)
	}
	if err := zeroCut.Abandon(); !errors.Is(err, ErrAcceptedReceipt) {
		t.Fatalf("zeroCut.Abandon = %v, want ErrAcceptedReceipt", err)
	}
	if released != 0 || c.AcceptedPendingCount() != 1 {
		t.Fatalf("zero-nonce cut triggered unexpected drain: released=%d pending=%d", released, c.AcceptedPendingCount())
	}
}

func TestAcceptedCutEmptyRangeRejectsAbandonedCut(t *testing.T) {
	c := &Coordinator{}
	if err := c.ConfigureAcceptedPrefix(2, LogicalFrontiers{}); err != nil {
		t.Fatalf("ConfigureAcceptedPrefix: %v", err)
	}
	defer func() { _ = c.CloseAccepted() }()

	roots := LogicalRootSet{Raw: 1, Semantic: 1}
	cut1, err := c.CaptureAcceptedCut(SealedPrefix{}, roots)
	if err != nil {
		t.Fatalf("CaptureAcceptedCut(1): %v", err)
	}

	visits := 0
	if err := cut1.Range(func(AcceptedDescriptor, AcceptedReceipt) error {
		visits++
		return nil
	}); err != nil {
		t.Fatalf("active empty cut1.Range = %v, want nil", err)
	}
	if visits != 0 {
		t.Fatalf("active empty cut1.Range invoked visitor %d times, want 0", visits)
	}

	if err := cut1.Abandon(); err != nil {
		t.Fatalf("cut1.Abandon: %v", err)
	}
	if err := cut1.Range(func(AcceptedDescriptor, AcceptedReceipt) error {
		visits++
		return nil
	}); !errors.Is(err, ErrAcceptedReceipt) {
		t.Fatalf("abandoned empty cut1.Range = %v, want ErrAcceptedReceipt", err)
	}
	if visits != 0 {
		t.Fatalf("abandoned empty cut1.Range invoked visitor %d times, want 0", visits)
	}

	// Capture a second empty cut; old abandoned cut1 must still be rejected while cut2 succeeds.
	cut2, err := c.CaptureAcceptedCut(SealedPrefix{}, roots)
	if err != nil {
		t.Fatalf("CaptureAcceptedCut(2): %v", err)
	}
	if err := cut1.Range(func(AcceptedDescriptor, AcceptedReceipt) error {
		visits++
		return nil
	}); !errors.Is(err, ErrAcceptedReceipt) {
		t.Fatalf("stale empty cut1.Range while cut2 active = %v, want ErrAcceptedReceipt", err)
	}
	if err := cut2.Range(func(AcceptedDescriptor, AcceptedReceipt) error {
		visits++
		return nil
	}); err != nil {
		t.Fatalf("active empty cut2.Range = %v, want nil", err)
	}
	if visits != 0 {
		t.Fatalf("empty cut Range invoked visitor %d times, want 0", visits)
	}
}

func assertLeanOracleInputValidation(t *testing.T, client *proofs.OracleClient) {
	t.Helper()

	rawCases := []struct {
		name    string
		payload string
		wantErr string
	}{
		{
			name:    "initial_v_exceeds_uint64",
			payload: `{"capacity":1,"initial":{"v":18446744073709551616,"c":0,"w":0,"s_seq":0,"s_lsn":0},"ops":[]}`,
			wantErr: "exceeds uint64 max",
		},
		{
			name:    "op_seq_exceeds_uint64",
			payload: `{"capacity":1,"ops":[{"op":"install","ticket_nonce":1,"seq":18446744073709551616}]}`,
			wantErr: "exceeds uint64 max",
		},
		{
			name:    "op_receipt_through_seq_exceeds_uint64",
			payload: `{"capacity":1,"ops":[{"op":"complete_handoff","cut_nonce":1,"seal_seq":1,"receipt_through_seq":18446744073709551616}]}`,
			wantErr: "exceeds uint64 max",
		},
		{
			name:    "initial_negative_coord",
			payload: `{"capacity":1,"initial":{"v":-1},"ops":[]}`,
			wantErr: "must be a non-negative integer",
		},
		{
			name:    "initial_wrong_type",
			payload: `{"capacity":1,"initial":{"v":"1"},"ops":[]}`,
			wantErr: "must be a non-negative integer",
		},
		{
			name:    "op_wrong_bool_type",
			payload: `{"capacity":1,"ops":[{"op":"reserve","maintenance":"yes"}]}`,
			wantErr: "must be a boolean",
		},
		{
			name:    "capacity_zero",
			payload: `{"capacity":0,"ops":[]}`,
			wantErr: "capacity must be > 0",
		},
		{
			name:    "capacity_exceeds_max",
			payload: `{"capacity":1000000,"ops":[]}`,
			wantErr: "capacity exceeds maximum (4096)",
		},
	}

	for _, tc := range rawCases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := client.CallRaw(cowPrefixDomain, cowPrefixOp, json.RawMessage(tc.payload))
			if err == nil {
				t.Fatalf("Lean oracle unexpectedly accepted %s payload: %s", tc.name, tc.payload)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("Lean oracle error = %q, want substring %q", err.Error(), tc.wantErr)
			}
		})
	}

	// Long trace (2000 ops at capacity=64) exercises tail-recursive observation
	// encoding and verifies the persistent oracle remains responsive afterwards.
	t.Run("long_trace_2000_ops_cap_64_and_follow_up", func(t *testing.T) {
		ops := make([]cowTraceOp, 0, 2000)
		// 400 cycles x 5 ops = 2000 ops (reserve, record_assigned, install, capture_cut, complete_handoff).
		for i := uint64(1); i <= 400; i++ {
			ops = append(ops,
				cowTraceOp{Op: "reserve"},
				cowTraceOp{Op: "record_assigned", TicketNonce: i, FirstLSN: i, LastLSN: i},
				cowTraceOp{Op: "install", TicketNonce: i, Seq: i, CustodyID: i},
				cowTraceOp{Op: "capture_cut", ThroughV: i, ThroughC: i},
				cowTraceOp{Op: "complete_handoff", CutNonce: i, SealSeq: i, AlreadySealed: true},
			)
		}
		longIn := cowTraceInput{Capacity: 64, Ops: ops}
		goOut, err := runGoAcceptedTrace(longIn, cowMutationNone)
		if err != nil {
			t.Fatalf("Go long trace failed: %v", err)
		}
		leanOut, _, err := runLeanAcceptedTrace(client, longIn)
		if err != nil {
			t.Fatalf("Lean long trace (2000 ops, cap=64) failed: %v", err)
		}
		if len(leanOut.Steps) != 2000 {
			t.Fatalf("Lean long trace returned %d steps, want 2000", len(leanOut.Steps))
		}
		if stepIdx, eq := compareTraces(goOut, leanOut); !eq {
			t.Fatalf("Go vs Lean diverged on 2000-op trace at step %d", stepIdx)
		}
		// Immediately serve a subsequent request on the same persistent oracle.
		followUp := cowTraceInput{Capacity: 1, Ops: []cowTraceOp{{Op: "drain_sealed"}}}
		followOut, _, err := runLeanAcceptedTrace(client, followUp)
		if err != nil {
			t.Fatalf("follow-up request after 2000-op trace failed: %v", err)
		}
		if len(followOut.Steps) != 1 || followOut.Steps[0].Err != "ok" {
			t.Fatalf("unexpected follow-up response after 2000-op trace: %+v", followOut)
		}
	})

	// Over-limit trace (10001 ops > maxOracleOps=10000) returns a clean
	// validation error and leaves the persistent oracle responsive.
	t.Run("ops_exceeds_max_10001_and_oracle_stays_responsive", func(t *testing.T) {
		var sb strings.Builder
		sb.Grow(10001*22 + 64)
		sb.WriteString(`{"capacity":1,"ops":[`)
		for i := 0; i < 10001; i++ {
			if i > 0 {
				sb.WriteByte(',')
			}
			sb.WriteString(`{"op":"drain_sealed"}`)
		}
		sb.WriteString(`]}`)
		_, err := client.CallRaw(cowPrefixDomain, cowPrefixOp, json.RawMessage(sb.String()))
		if err == nil {
			t.Fatalf("Lean oracle unexpectedly accepted 10001-op trace")
		}
		if !strings.Contains(err.Error(), "ops length exceeds maximum (10000)") {
			t.Fatalf("Lean oracle error = %q, want substring %q", err.Error(), "ops length exceeds maximum (10000)")
		}
		// Persistent oracle must immediately serve a subsequent request cleanly.
		followUp := cowTraceInput{Capacity: 1, Ops: []cowTraceOp{{Op: "drain_sealed"}}}
		followOut, _, err := runLeanAcceptedTrace(client, followUp)
		if err != nil {
			t.Fatalf("follow-up request after over-limit trace failed: %v", err)
		}
		if len(followOut.Steps) != 1 || followOut.Steps[0].Err != "ok" {
			t.Fatalf("unexpected follow-up response after over-limit trace: %+v", followOut)
		}
	})

	// Wide queue (capacity=512, 250 installed entries + 250 seal observations)
	// verifies O(capacity) linear observePhysicalSealEntries completes well under 1s.
	t.Run("wide_queue_cap_512_250_entries_250_seals", func(t *testing.T) {
		const n = 250
		ops := make([]cowTraceOp, 0, n*4+4)
		for i := uint64(1); i <= n; i++ {
			ops = append(ops,
				cowTraceOp{Op: "reserve"},
				cowTraceOp{Op: "record_assigned", TicketNonce: i, FirstLSN: i, LastLSN: i},
				cowTraceOp{Op: "install", TicketNonce: i, Seq: i, CustodyID: i},
			)
		}
		ops = append(ops,
			cowTraceOp{Op: "capture_cut", ThroughV: n, ThroughC: n},
			cowTraceOp{Op: "complete_handoff", CutNonce: 1, SealSeq: n, AlreadySealed: false},
		)
		for i := uint64(1); i <= n; i++ {
			ops = append(ops, cowTraceOp{Op: "observe_physical_seal", SealSeq: i})
		}
		ops = append(ops,
			cowTraceOp{Op: "drain_sealed"},
			cowTraceOp{Op: "close"},
		)
		wideIn := cowTraceInput{Capacity: 512, Ops: ops}
		goOut, err := runGoAcceptedTrace(wideIn, cowMutationNone)
		if err != nil {
			t.Fatalf("Go wide-queue trace failed: %v", err)
		}
		start := time.Now()
		leanOut, _, err := runLeanAcceptedTrace(client, wideIn)
		elapsed := time.Since(start)
		if err != nil {
			t.Fatalf("Lean wide-queue trace failed: %v", err)
		}
		t.Logf("wide-queue trace (cap=512, %d ops, %d entries + %d seals) completed in %s", len(ops), n, n, elapsed)
		if stepIdx, eq := compareTraces(goOut, leanOut); !eq {
			t.Fatalf("Go vs Lean diverged on wide-queue trace at step %d", stepIdx)
		}
	})

	// Combined work bound (capacity * ops > maxOracleWork=600000) returns a
	// clean validation error and leaves the persistent oracle responsive.
	t.Run("work_exceeds_max_cap_4096_ops_200_and_oracle_stays_responsive", func(t *testing.T) {
		var sb strings.Builder
		sb.Grow(200*22 + 64)
		sb.WriteString(`{"capacity":4096,"ops":[`)
		for i := 0; i < 200; i++ {
			if i > 0 {
				sb.WriteByte(',')
			}
			sb.WriteString(`{"op":"drain_sealed"}`)
		}
		sb.WriteString(`]}`)
		_, err := client.CallRaw(cowPrefixDomain, cowPrefixOp, json.RawMessage(sb.String()))
		if err == nil {
			t.Fatalf("Lean oracle unexpectedly accepted cap=4096 x 200 ops trace")
		}
		if !strings.Contains(err.Error(), "trace work (capacity * ops) exceeds maximum (600000)") {
			t.Fatalf("Lean oracle error = %q, want substring %q", err.Error(), "trace work (capacity * ops) exceeds maximum (600000)")
		}
		followUp := cowTraceInput{Capacity: 1, Ops: []cowTraceOp{{Op: "drain_sealed"}}}
		followOut, _, err := runLeanAcceptedTrace(client, followUp)
		if err != nil {
			t.Fatalf("follow-up request after over-work trace failed: %v", err)
		}
		if len(followOut.Steps) != 1 || followOut.Steps[0].Err != "ok" {
			t.Fatalf("unexpected follow-up response after over-work trace: %+v", followOut)
		}
	})
}

func TestAcceptedPrefixInitialFrontiersValidation(t *testing.T) {
	client := proofs.OpenOracle(t)

	invalidCases := []struct {
		name       string
		initial    cowInitialFrontiers
		rawPayload string
		wantErr    string
	}{
		{
			name:    "s_seq_gt_v",
			initial: cowInitialFrontiers{V: 2, C: 2, W: 0, SSeq: 3, SLSN: 0},
			wantErr: "s_seq > v",
		},
		{
			name:    "s_lsn_gt_c",
			initial: cowInitialFrontiers{V: 2, C: 2, W: 0, SSeq: 0, SLSN: 3},
			wantErr: "s_lsn > c",
		},
		{
			name:       "s_seq_gt_omitted_v",
			initial:    cowInitialFrontiers{SSeq: 1},
			rawPayload: `{"capacity":1,"initial":{"s_seq":1},"ops":[]}`,
			wantErr:    "s_seq > v",
		},
		{
			name:       "s_lsn_gt_omitted_c",
			initial:    cowInitialFrontiers{SLSN: 1},
			rawPayload: `{"capacity":1,"initial":{"s_lsn":1},"ops":[]}`,
			wantErr:    "s_lsn > c",
		},
	}

	for _, tc := range invalidCases {
		t.Run("reject/"+tc.name, func(t *testing.T) {
			c := &Coordinator{}
			err := c.ConfigureAcceptedPrefix(2, LogicalFrontiers{
				V: tc.initial.V,
				C: tc.initial.C,
				W: tc.initial.W,
				S: SealedPrefix{
					LogicalSequence: tc.initial.SSeq,
					CanonicalLSN:    tc.initial.SLSN,
				},
			})
			if !errors.Is(err, ErrAcceptedReceipt) {
				t.Fatalf("ConfigureAcceptedPrefix(%+v) = %v, want ErrAcceptedReceipt", tc.initial, err)
			}
			if client != nil {
				var leanErr error
				if tc.rawPayload != "" {
					_, leanErr = client.CallRaw(cowPrefixDomain, cowPrefixOp, json.RawMessage(tc.rawPayload))
				} else {
					_, _, leanErr = runLeanAcceptedTrace(client, cowTraceInput{
						Capacity: 2,
						Initial:  tc.initial,
						Ops:      []cowTraceOp{{Op: "drain_sealed"}},
					})
				}
				if leanErr == nil {
					t.Fatalf("Lean oracle unexpectedly accepted invalid initial frontiers %+v", tc.initial)
				}
				if !strings.Contains(leanErr.Error(), tc.wantErr) {
					t.Fatalf("Lean oracle error = %q, want substring %q", leanErr.Error(), tc.wantErr)
				}
			}
		})
	}

	// w > c is permitted at the configure boundary (Go does not reject w > c)
	// and omitted fields default to 0.
	t.Run("allow_w_gt_c_and_defaults", func(t *testing.T) {
		in := cowTraceInput{
			Capacity: 2,
			Initial:  cowInitialFrontiers{V: 2, C: 2, W: 5, SSeq: 2, SLSN: 2},
			Ops:      []cowTraceOp{{Op: "drain_sealed"}, {Op: "close"}},
		}
		goOut, err := runGoAcceptedTrace(in, cowMutationNone)
		if err != nil {
			t.Fatalf("Go rejected valid initial frontiers with w > c: %v", err)
		}
		if client != nil {
			leanOut, _, leanErr := runLeanAcceptedTrace(client, in)
			if leanErr != nil {
				t.Fatalf("Lean rejected valid initial frontiers with w > c: %v", leanErr)
			}
			if stepIdx, eq := compareTraces(goOut, leanOut); !eq {
				t.Fatalf("Go vs Lean diverged on w > c trace at step %d", stepIdx)
			}
			// Omitted `initial` object defaults all fields to 0 and matches Go step-for-step.
			defaultIn := cowTraceInput{
				Capacity: 1,
				Ops:      []cowTraceOp{{Op: "drain_sealed"}},
			}
			goDefaultOut, err := runGoAcceptedTrace(defaultIn, cowMutationNone)
			if err != nil {
				t.Fatalf("Go rejected default initial frontiers: %v", err)
			}
			rawPayload := json.RawMessage(`{"capacity":1,"ops":[{"op":"drain_sealed"}]}`)
			rawResp, err := client.CallRaw(cowPrefixDomain, cowPrefixOp, rawPayload)
			if err != nil {
				t.Fatalf("Lean rejected omitted initial object: %v", err)
			}
			var leanDefaultOut cowTraceOutput
			if err := json.Unmarshal(rawResp, &leanDefaultOut); err != nil {
				t.Fatalf("decode omitted-initial Lean output: %v", err)
			}
			for i := range leanDefaultOut.Steps {
				if leanDefaultOut.Steps[i].Released == nil {
					leanDefaultOut.Steps[i].Released = []uint64{}
				}
			}
			if stepIdx, eq := compareTraces(goDefaultOut, leanDefaultOut); !eq {
				t.Fatalf("omitted-initial Go vs Lean diverged at step %d (go=%+v lean=%+v)", stepIdx, goDefaultOut, leanDefaultOut)
			}
			if len(leanDefaultOut.Steps) != 1 {
				t.Fatalf("omitted-initial steps = %d, want 1", len(leanDefaultOut.Steps))
			}
			s := leanDefaultOut.Steps[0]
			if s.V != 0 || s.C != 0 || s.W != 0 || s.SSeq != 0 || s.SLSN != 0 || s.ActiveCutPresent {
				t.Fatalf("omitted-initial returned non-zero frontiers/cut: %+v", s)
			}
		}
	})

	if client != nil {
		t.Run("oracle_input_bounds", func(t *testing.T) {
			assertLeanOracleInputValidation(t, client)
		})
	}
}

func TestAcceptedPrefixSequenceExhaustionAtMaxUint64(t *testing.T) {
	// Verify normal 0 -> 1 progression still succeeds.
	c0 := &Coordinator{}
	if err := c0.ConfigureAcceptedPrefix(2, LogicalFrontiers{}); err != nil {
		t.Fatalf("ConfigureAcceptedPrefix(0): %v", err)
	}
	t0, err := c0.ReserveAccepted(false)
	if err != nil {
		t.Fatalf("ReserveAccepted(0): %v", err)
	}
	if err := t0.InstallAccepted(AcceptedDescriptor{Sequence: 1}); err != nil {
		t.Fatalf("InstallAccepted(0->1): %v", err)
	}
	if got := c0.LogicalFrontiers().V; got != 1 {
		t.Fatalf("frontiers.V = %d, want 1", got)
	}
	_ = c0.CloseAccepted()

	// Verify V = MaxUint64 rejects wraparound to 0 and rejects non-root-neutral MaxUint64,
	// while still permitting RootNeutral at MaxUint64.
	c := &Coordinator{}
	if err := c.ConfigureAcceptedPrefix(2, LogicalFrontiers{
		V: math.MaxUint64,
		C: math.MaxUint64,
		W: math.MaxUint64,
		S: SealedPrefix{LogicalSequence: math.MaxUint64, CanonicalLSN: math.MaxUint64},
	}); err != nil {
		t.Fatalf("ConfigureAcceptedPrefix(MaxUint64): %v", err)
	}
	defer func() { _ = c.CloseAccepted() }()

	ticket, err := c.ReserveAccepted(false)
	if err != nil {
		t.Fatalf("ReserveAccepted: %v", err)
	}
	if err := ticket.InstallAccepted(AcceptedDescriptor{Sequence: 0}); !errors.Is(err, ErrAcceptedReceipt) {
		t.Fatalf("InstallAccepted(seq=0 at V=MaxUint64) = %v, want ErrAcceptedReceipt", err)
	}
	if got := c.LogicalFrontiers().V; got != math.MaxUint64 {
		t.Fatalf("frontiers.V wrapped to %d, want MaxUint64", got)
	}
	if err := ticket.InstallAccepted(AcceptedDescriptor{Sequence: math.MaxUint64}); !errors.Is(err, ErrAcceptedReceipt) {
		t.Fatalf("InstallAccepted(non-root-neutral MaxUint64) = %v, want ErrAcceptedReceipt", err)
	}
	if err := ticket.InstallAccepted(AcceptedDescriptor{Sequence: math.MaxUint64, RootNeutral: true}); err != nil {
		t.Fatalf("InstallAccepted(root-neutral MaxUint64) = %v, want nil", err)
	}
	if got := c.LogicalFrontiers().V; got != math.MaxUint64 {
		t.Fatalf("frontiers.V = %d, want MaxUint64", got)
	}
}

func TestAcceptedPrefixShrinkPreservesMatchedTripleOnOracleError(t *testing.T) {
	initial := cowTraceInput{
		Capacity: 1,
		Ops: []cowTraceOp{
			{Op: "drain_sealed"},
			{Op: "observe_stable_wal", LSN: 1},
			{Op: "close"},
		},
	}
	mkGo := func(in cowTraceInput) (cowTraceOutput, error) {
		steps := make([]cowStepObs, len(in.Ops))
		for i := range steps {
			steps[i] = cowStepObs{Err: "ok", V: uint64(len(in.Ops)), Released: []uint64{}}
		}
		return cowTraceOutput{Steps: steps}, nil
	}
	errOracleTimeout := errors.New("simulated lean oracle timeout")
	evalCalls := 0
	mkLean := func(in cowTraceInput) (cowTraceOutput, json.RawMessage, error) {
		evalCalls++
		if evalCalls >= 2 {
			// Second shrink evaluation fails with an oracle error.
			return cowTraceOutput{}, nil, errOracleTimeout
		}
		steps := make([]cowStepObs, len(in.Ops))
		for i := range steps {
			steps[i] = cowStepObs{Err: "receipt", V: uint64(len(in.Ops) + 100), Released: []uint64{}}
		}
		out := cowTraceOutput{Steps: steps}
		raw, _ := json.Marshal(out)
		return out, raw, nil
	}

	initGo, _ := mkGo(initial)
	initLean := cowTraceOutput{Steps: []cowStepObs{
		{Err: "receipt", V: 999, Released: []uint64{}},
		{Err: "receipt", V: 999, Released: []uint64{}},
		{Err: "receipt", V: 999, Released: []uint64{}},
	}}
	initLeanRaw, _ := json.Marshal(initLean)

	shrunk := shrinkCowDivergence(initial, 0, initGo, initLeanRaw, mkGo, mkLean)
	if !errors.Is(shrunk.oracleErr, errOracleTimeout) {
		t.Fatalf("oracleErr = %v, want %v", shrunk.oracleErr, errOracleTimeout)
	}
	if len(shrunk.input.Ops) != 2 {
		t.Fatalf("shrunk input ops = %d, want 2 (first confirmed shrink)", len(shrunk.input.Ops))
	}
	if len(shrunk.goOut.Steps) != 2 {
		t.Fatalf("shrunk goOut steps = %d, want 2", len(shrunk.goOut.Steps))
	}
	var decodedLean cowTraceOutput
	if err := json.Unmarshal(shrunk.leanRaw, &decodedLean); err != nil {
		t.Fatalf("decode shrunk leanRaw: %v", err)
	}
	if len(decodedLean.Steps) != 2 || decodedLean.Steps[0].V != 102 {
		t.Fatalf("shrunk leanRaw did not match confirmed 2-op replay: %s", string(shrunk.leanRaw))
	}
}
