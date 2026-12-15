package rootpublication

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"reflect"
	"strings"
	"testing"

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
	Op            string `json:"op"`
	Maintenance   bool   `json:"maintenance,omitempty"`
	TicketNonce   uint64 `json:"ticket_nonce,omitempty"`
	FirstLSN      uint64 `json:"first_lsn,omitempty"`
	LastLSN       uint64 `json:"last_lsn,omitempty"`
	AppendErr     bool   `json:"append_err,omitempty"`
	Stable        bool   `json:"stable,omitempty"`
	Seq           uint64 `json:"seq,omitempty"`
	RootNeutral   bool   `json:"root_neutral,omitempty"`
	CustodyID     uint64 `json:"custody_id,omitempty"`
	ReleaseFail   bool   `json:"release_fail,omitempty"`
	LSN           uint64 `json:"lsn,omitempty"`
	ThroughV      uint64 `json:"through_v,omitempty"`
	ThroughC      uint64 `json:"through_c,omitempty"`
	CutNonce      uint64 `json:"cut_nonce,omitempty"`
	SealSeq       uint64 `json:"seal_seq,omitempty"`
	AlreadySealed bool   `json:"already_sealed,omitempty"`
}

type cowTraceInput struct {
	Capacity int                 `json:"capacity"`
	Initial  cowInitialFrontiers `json:"initial"`
	Ops      []cowTraceOp        `json:"ops"`
}

type cowStepObs struct {
	Err      string   `json:"err"`
	V        uint64   `json:"v"`
	C        uint64   `json:"c"`
	W        uint64   `json:"w"`
	SSeq     uint64   `json:"s_seq"`
	SLSN     uint64   `json:"s_lsn"`
	Pending  int      `json:"pending"`
	Poisoned bool     `json:"poisoned"`
	Released []uint64 `json:"released"`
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
			seal := PhysicalSealReceipt{
				coordinator:  c,
				sequence:     op.SealSeq,
				logicalOwner: c,
				cutNonce:     cut.nonce,
				through:      cut.through,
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
		relCopy := make([]uint64, len(stepReleased))
		copy(relCopy, stepReleased)
		out.Steps = append(out.Steps, cowStepObs{
			Err:      classifyAcceptedErr(stepErr),
			V:        f.V,
			C:        f.C,
			W:        f.W,
			SSeq:     f.S.LogicalSequence,
			SLSN:     f.S.CanonicalLSN,
			Pending:  c.AcceptedPendingCount(),
			Poisoned: c.AcceptedError() != nil,
			Released: relCopy,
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
		// Mutation (b): erroneously advance S even when ReleaseAccepted returns an error.
		p := &c.accepted
		p.mu.Lock()
		var headSeq, headLSN uint64
		hasHead := p.poison == nil && !p.closed && p.count > 0 && p.activeCut == 0
		if hasHead {
			e := &p.entries[p.order[p.head]]
			if e.handedOff && e.receipt.Sealed {
				headSeq = e.receipt.LogicalSequence
				headLSN = e.receipt.CanonicalLSN
			} else {
				hasHead = false
			}
		}
		p.mu.Unlock()
		err := c.drainSealedAccepted()
		if err != nil && hasHead {
			p.mu.Lock()
			p.frontiers.S.LogicalSequence = headSeq
			if headLSN != 0 {
				p.frontiers.S.CanonicalLSN = headLSN
			}
			p.mu.Unlock()
		}
		return err

	case cowMutationRetireUnsealedHead:
		// Mutation (c): erroneously retire an unsealed head entry.
		p := &c.accepted
		p.mu.Lock()
		if p.poison == nil && !p.closed && p.count > 0 && p.activeCut == 0 {
			slot := p.order[p.head]
			e := &p.entries[slot]
			if !e.receipt.Sealed {
				p.frontiers.S.LogicalSequence = e.receipt.LogicalSequence
				if e.receipt.CanonicalLSN != 0 {
					p.frontiers.S.CanonicalLSN = e.receipt.CanonicalLSN
				}
				p.head = (p.head + 1) % len(p.order)
				p.count--
				p.recycleLocked(slot, e)
				p.mu.Unlock()
				return nil
			}
		}
		p.mu.Unlock()
		return c.drainSealedAccepted()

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
		minimal, shrinkSteps := proofs.Shrink(input, shrinkTraceCandidates, func(cand cowTraceInput) bool {
			g, gErr := runGoAcceptedTrace(cand, cowMutationNone)
			if gErr != nil {
				return false
			}
			l, _, lErr := runLeanAcceptedTrace(client, cand)
			if lErr != nil {
				return false
			}
			_, eq := compareTraces(g, l)
			return !eq
		}, 128)

		minGo, _ := runGoAcceptedTrace(minimal, cowMutationNone)
		_, minLeanRaw, _ := runLeanAcceptedTrace(client, minimal)
		minInRaw, _ := json.Marshal(minimal)
		minGoRaw, _ := json.Marshal(minGo)
		if len(minLeanRaw) == 0 {
			minLeanRaw = leanRaw
		}
		scaffold := proofs.FormatCounterexampleScaffold(cowPrefixDomain, cowPrefixOp, minInRaw, minLeanRaw, minGoRaw)
		t.Fatalf("%s: Go vs Lean divergence at step %d (shrunk in %d steps to %d ops):\n%s",
			name, stepIdx, shrinkSteps, len(minimal.Ops), scaffold)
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
			if nextCut > 1 {
				cn = uint64(1 + rng.Intn(int(nextCut-1)))
			}
			sSeq := sealSeq
			if rng.Intn(10) == 0 {
				sSeq = 0 // invalid receipt
			} else {
				sealSeq++
			}
			in.Ops = append(in.Ops, cowTraceOp{
				Op:            "complete_handoff",
				CutNonce:      cn,
				SealSeq:       sSeq,
				AlreadySealed: rng.Intn(3) == 0,
			})

		case pick < 88: // abandon_cut
			cn := uint64(1)
			if nextCut > 1 {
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
}

func TestAcceptedPrefixLeanMutationNegativeControls(t *testing.T) {
	client := proofs.OpenOracle(t)
	vectors := proofs.CheckOrUpdateVectors(t, client, cowPrefixDomain, seedCowGoldenVectors(t))
	byName := make(map[string]proofs.GoldenVector, len(vectors))
	for _, v := range vectors {
		byName[v.Name] = v
	}

	cases := []struct {
		name       string
		vectorName string
		mutation   cowMutationMode
	}{
		{
			name:       "drain_during_active_cut",
			vectorName: "active_cut_blocks_drain_and_abandon_resumes",
			mutation:   cowMutationDrainDuringActiveCut,
		},
		{
			name:       "advance_S_on_release_error",
			vectorName: "release_failure_poisons_freezes_S_and_no_double_release",
			mutation:   cowMutationAdvanceSOnReleaseError,
		},
		{
			name:       "retire_unsealed_head",
			vectorName: "unsealed_head_never_retires_on_drain",
			mutation:   cowMutationRetireUnsealedHead,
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
			if _, eq := compareTraces(mutatedGo, oracleOut); eq {
				b, _ := json.Marshal(mutatedGo)
				t.Fatalf("mutation negative control %q was NOT caught by differential harness (output=%s)", tc.name, bytes.TrimSpace(b))
			}
		})
	}
}
