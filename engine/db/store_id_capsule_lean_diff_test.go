package db

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"treedb.dev/engine/page"
	"treedb.dev/internal/commitlog"
	"treedb.dev/internal/crc"
	"treedb.dev/internal/node"
	"treedb.dev/internal/pager"
	"treedb.dev/internal/proofs"
	"treedb.dev/readonly"
)

type leanSlotEvalInput struct {
	Status     string `json:"status"`
	SlotID     uint64 `json:"slot_id"`
	CommitSeq  uint64 `json:"commit_seq"`
	DurableSeq uint64 `json:"durable_seq"`
}

type leanSelectCandidateSetReq struct {
	Slot0     leanSlotEvalInput `json:"slot0"`
	Slot1     leanSlotEvalInput `json:"slot1"`
	MetaEqual bool              `json:"meta_equal"`
}

type leanSelectCandidateSetResp struct {
	Outcome    string `json:"outcome"`
	SlotID     uint64 `json:"slot_id,omitempty"`
	CommitSeq  uint64 `json:"commit_seq,omitempty"`
	DurableSeq uint64 `json:"durable_seq,omitempty"`
}

type leanReadSegmentStoreIDReq struct {
	CRCValid   bool   `json:"crc_valid"`
	WALStoreID uint64 `json:"wal_store_id"`
}

type leanReadSegmentStoreIDResp struct {
	Outcome string `json:"outcome"`
	StoreID uint64 `json:"store_id,omitempty"`
}

type leanWALSegInput struct {
	WALStoreID uint64 `json:"wal_store_id"`
	CRCValid   bool   `json:"crc_valid"`
}

type leanAdmitStoreOpenReq struct {
	RootStoreID   uint64            `json:"root_store_id"`
	FormatStoreID uint64            `json:"format_store_id"`
	WALSegments   []leanWALSegInput `json:"wal_segments"`
}

type leanAdmitStoreOpenResp struct {
	Outcome          string `json:"outcome"`
	EffectiveStoreID uint64 `json:"effective_store_id,omitempty"`
}

// testCleanupRefusalError implements interface{ LinkPriorCleanupError(error) }
// so originalRecoveryCleanupRefused(err) returns true.
type testCleanupRefusalError struct {
	slot uint64
}

func (e *testCleanupRefusalError) Error() string {
	return fmt.Sprintf("injected cleanup refusal on slot %d", e.slot)
}

func (e *testCleanupRefusalError) LinkPriorCleanupError(error) {}

func evalGoSelectCandidateSet(t *testing.T, req leanSelectCandidateSetReq) leanSelectCandidateSetResp {
	t.Helper()
	var candidates []durableMetaCandidateV1
	var reasons [2]error

	slots := [2]leanSlotEvalInput{req.Slot0, req.Slot1}
	for i, s := range slots {
		slot := uint64(i)
		if s.Status == "unreadable" {
			reasons[i] = errors.New("unreadable meta slot")
			continue
		}
		meta := page.DurableMetaV1{
			CommitSeq:        s.CommitSeq,
			DurableSeq:       s.DurableSeq,
			RootRecordPageID: 10,
		}
		if i == 1 && !req.MetaEqual {
			meta.RootRecordPageID = 11
		}
		candidates = append(candidates, durableMetaCandidateV1{
			slot: slot,
			meta: meta,
		})
	}

	selected, err := selectDurableRootCandidateSetV1(candidates, reasons, func(c durableMetaCandidateV1) (durableRootSelectionV1, error) {
		s := slots[c.slot]
		switch s.Status {
		case "valid":
			return durableRootSelectionV1{
				Slot: c.slot,
				Meta: c.meta,
			}, nil
		case "cleanup_refused":
			return durableRootSelectionV1{Slot: c.slot}, &testCleanupRefusalError{slot: c.slot}
		case "invalid":
			return durableRootSelectionV1{}, errors.New("invalid recovery candidate")
		default:
			return durableRootSelectionV1{}, fmt.Errorf("unexpected status %q", s.Status)
		}
	})
	if err != nil {
		if originalRecoveryCleanupRefused(err) {
			return leanSelectCandidateSetResp{Outcome: "cleanup_refused"}
		}
		if errors.Is(err, ErrNoRecoverableMeta) {
			return leanSelectCandidateSetResp{Outcome: "rejected"}
		}
		t.Fatalf("selectDurableRootCandidateSetV1 returned unexpected error %v (want cleanup refusal or ErrNoRecoverableMeta)", err)
	}
	return leanSelectCandidateSetResp{
		Outcome:    "selected",
		SlotID:     selected.Slot,
		CommitSeq:  selected.Meta.CommitSeq,
		DurableSeq: selected.Meta.DurableSeq,
	}
}

func callLeanSelectCandidateSet(t *testing.T, client *proofs.OracleClient, req leanSelectCandidateSetReq) leanSelectCandidateSetResp {
	t.Helper()
	raw, err := client.Call("capsule_storeid", "select_candidate_set", req)
	if err != nil {
		t.Fatalf("lean oracle capsule_storeid/select_candidate_set failed: %v", err)
	}
	var resp leanSelectCandidateSetResp
	if err := json.Unmarshal(raw, &resp); err != nil {
		t.Fatalf("decode lean select_candidate_set response %s: %v", string(raw), err)
	}
	return resp
}

func callLeanReadSegmentStoreID(t *testing.T, client *proofs.OracleClient, req leanReadSegmentStoreIDReq) leanReadSegmentStoreIDResp {
	t.Helper()
	raw, err := client.Call("capsule_storeid", "read_segment_store_id", req)
	if err != nil {
		t.Fatalf("lean oracle capsule_storeid/read_segment_store_id failed: %v", err)
	}
	var resp leanReadSegmentStoreIDResp
	if err := json.Unmarshal(raw, &resp); err != nil {
		t.Fatalf("decode lean read_segment_store_id response %s: %v", string(raw), err)
	}
	return resp
}

func callLeanAdmitStoreOpen(t *testing.T, client *proofs.OracleClient, req leanAdmitStoreOpenReq) leanAdmitStoreOpenResp {
	t.Helper()
	raw, err := client.Call("capsule_storeid", "admit_store_open", req)
	if err != nil {
		t.Fatalf("lean oracle capsule_storeid/admit_store_open failed: %v", err)
	}
	var resp leanAdmitStoreOpenResp
	if err := json.Unmarshal(raw, &resp); err != nil {
		t.Fatalf("decode lean admit_store_open response %s: %v", string(raw), err)
	}
	return resp
}

func shrinkCandidateSetReq(initial leanSelectCandidateSetReq, stillFails func(leanSelectCandidateSetReq) bool) leanSelectCandidateSetReq {
	next := func(r leanSelectCandidateSetReq) []leanSelectCandidateSetReq {
		var out []leanSelectCandidateSetReq
		if r.MetaEqual {
			c := r
			c.MetaEqual = false
			out = append(out, c)
		}
		if r.Slot0.CommitSeq > 1 {
			c := r
			c.Slot0.CommitSeq--
			if c.Slot0.DurableSeq > c.Slot0.CommitSeq {
				c.Slot0.DurableSeq = c.Slot0.CommitSeq
			}
			out = append(out, c)
		}
		if r.Slot0.DurableSeq > 1 {
			c := r
			c.Slot0.DurableSeq--
			out = append(out, c)
		}
		if r.Slot1.CommitSeq > 1 {
			c := r
			c.Slot1.CommitSeq--
			if c.Slot1.DurableSeq > c.Slot1.CommitSeq {
				c.Slot1.DurableSeq = c.Slot1.CommitSeq
			}
			out = append(out, c)
		}
		if r.Slot1.DurableSeq > 1 {
			c := r
			c.Slot1.DurableSeq--
			out = append(out, c)
		}
		return out
	}
	minReq, _ := proofs.Shrink(initial, next, stillFails, 32)
	return minReq
}

func shrinkAdmitStoreOpenReq(initial leanAdmitStoreOpenReq, stillFails func(leanAdmitStoreOpenReq) bool) leanAdmitStoreOpenReq {
	next := func(r leanAdmitStoreOpenReq) []leanAdmitStoreOpenReq {
		var out []leanAdmitStoreOpenReq
		for i := range r.WALSegments {
			c := r
			segs := make([]leanWALSegInput, 0, len(r.WALSegments)-1)
			segs = append(segs, r.WALSegments[:i]...)
			segs = append(segs, r.WALSegments[i+1:]...)
			c.WALSegments = segs
			out = append(out, c)
		}
		return out
	}
	minReq, _ := proofs.Shrink(initial, next, stillFails, 32)
	return minReq
}

func TestStoreIDShrinkAdmitStoreOpenPreservesEmptyWALArray(t *testing.T) {
	initial := leanAdmitStoreOpenReq{
		RootStoreID:   1001,
		FormatStoreID: 2002,
		WALSegments: []leanWALSegInput{
			{WALStoreID: 1001, CRCValid: true},
		},
	}
	minReq := shrinkAdmitStoreOpenReq(initial, func(cand leanAdmitStoreOpenReq) bool {
		return cand.RootStoreID != cand.FormatStoreID
	})
	if minReq.WALSegments == nil {
		t.Fatalf("shrunk WALSegments must be non-nil empty slice so JSON encodes [], got nil")
	}
	if len(minReq.WALSegments) != 0 {
		t.Fatalf("expected shrunk WALSegments length 0, got %d (%+v)", len(minReq.WALSegments), minReq.WALSegments)
	}
	encoded, err := json.Marshal(minReq)
	if err != nil {
		t.Fatalf("marshal shrunk admitStoreOpen request: %v", err)
	}
	if !strings.Contains(string(encoded), `"wal_segments":[]`) || strings.Contains(string(encoded), `"wal_segments":null`) {
		t.Fatalf("shrunk request JSON must encode empty array []: got %s", string(encoded))
	}
	if client := proofs.OpenOracle(t); client != nil {
		resp := callLeanAdmitStoreOpen(t, client, minReq)
		if resp.Outcome != "mismatch" {
			t.Fatalf("Lean oracle returned unexpected outcome %+v for shrunk request %s", resp, string(encoded))
		}
	}
}

func TestStoreIDAndCapsuleLeanCandidateSetDiff(t *testing.T) {
	client := proofs.OpenOracle(t)
	if client == nil {
		t.Logf("live Lean oracle absent; running zero-Lean golden vector verification")
		TestStoreIDAndCapsuleLeanGoldenVectors(t)
		return
	}

	statuses := []string{"unreadable", "invalid", "valid", "cleanup_refused"}
	seqs := []uint64{1, 2, 3}
	metaEquals := []bool{false, true}
	durableSeqFor := func(seq uint64) uint64 {
		// Use DurableSeq != CommitSeq for seq > 1 while remaining deterministic
		// per CommitSeq so MetaEqual=true keeps both slots' DurableMetaV1 equal.
		if seq > 1 {
			return seq - 1
		}
		return seq
	}

	checkCase := func(req leanSelectCandidateSetReq) {
		goResp := evalGoSelectCandidateSet(t, req)
		leanResp := callLeanSelectCandidateSet(t, client, req)
		if goResp != leanResp {
			minReq := shrinkCandidateSetReq(req, func(cand leanSelectCandidateSetReq) bool {
				return evalGoSelectCandidateSet(t, cand) != callLeanSelectCandidateSet(t, client, cand)
			})
			minGo := evalGoSelectCandidateSet(t, minReq)
			minLean := callLeanSelectCandidateSet(t, client, minReq)
			inJSON, _ := json.Marshal(minReq)
			leanJSON, _ := json.Marshal(minLean)
			goJSON, _ := json.Marshal(minGo)
			scaffold := proofs.FormatCounterexampleScaffold("capsule_storeid", "select_candidate_set", inJSON, leanJSON, goJSON)
			t.Fatalf("selectDurableRootCandidateSetV1 diverged from Lean:\n%s", scaffold)
		}
	}

	checked := 0
	for _, st0 := range statuses {
		seq0s := seqs
		if st0 == "unreadable" {
			seq0s = []uint64{0}
		}
		for _, seq0 := range seq0s {
			for _, st1 := range statuses {
				seq1s := seqs
				if st1 == "unreadable" {
					seq1s = []uint64{0}
				}
				for _, seq1 := range seq1s {
					for _, metaEq := range metaEquals {
						req := leanSelectCandidateSetReq{
							Slot0:     leanSlotEvalInput{Status: st0, SlotID: 0, CommitSeq: seq0, DurableSeq: durableSeqFor(seq0)},
							Slot1:     leanSlotEvalInput{Status: st1, SlotID: 1, CommitSeq: seq1, DurableSeq: durableSeqFor(seq1)},
							MetaEqual: metaEq,
						}
						checkCase(req)
						checked++
					}
				}
			}
		}
	}

	// Explicitly exercise cross-slot cases where DurableSeq != CommitSeq and
	// the higher-CommitSeq winner carries a smaller DurableSeq than the loser.
	distinctDurableCases := []leanSelectCandidateSetReq{
		{
			Slot0:     leanSlotEvalInput{Status: "valid", SlotID: 0, CommitSeq: 3, DurableSeq: 1},
			Slot1:     leanSlotEvalInput{Status: "valid", SlotID: 1, CommitSeq: 2, DurableSeq: 2},
			MetaEqual: false,
		},
		{
			Slot0:     leanSlotEvalInput{Status: "valid", SlotID: 0, CommitSeq: 2, DurableSeq: 2},
			Slot1:     leanSlotEvalInput{Status: "valid", SlotID: 1, CommitSeq: 3, DurableSeq: 1},
			MetaEqual: false,
		},
		{
			Slot0:     leanSlotEvalInput{Status: "invalid", SlotID: 0, CommitSeq: 3, DurableSeq: 1},
			Slot1:     leanSlotEvalInput{Status: "valid", SlotID: 1, CommitSeq: 2, DurableSeq: 0},
			MetaEqual: false,
		},
		{
			Slot0:     leanSlotEvalInput{Status: "valid", SlotID: 0, CommitSeq: 2, DurableSeq: 0},
			Slot1:     leanSlotEvalInput{Status: "invalid", SlotID: 1, CommitSeq: 3, DurableSeq: 1},
			MetaEqual: false,
		},
	}
	for _, req := range distinctDurableCases {
		checkCase(req)
		checked++
	}
	t.Logf("verified %d exhaustive selectDurableRootCandidateSetV1 cases against Lean oracle", checked)
}

func buildStoreFixtureDir(t *testing.T, rootStoreID, formatStoreID uint64) string {
	t.Helper()
	dir := t.TempDir()
	indexPath := filepath.Join(dir, indexFileName)
	p, err := pager.Open(indexPath, 64<<20)
	if err != nil {
		t.Fatalf("pager.Open: %v", err)
	}
	if _, err := p.Alloc(4); err != nil {
		_ = p.Close()
		t.Fatalf("pager.Alloc: %v", err)
	}
	for _, rootID := range []uint64{2, 3} {
		data, err := p.GetForWrite(rootID)
		if err != nil {
			_ = p.Close()
			t.Fatalf("pager.GetForWrite(%d): %v", rootID, err)
		}
		n := node.NewNode(data)
		n.SetPageID(rootID)
		n.SetType(page.PageTypeLeaf)
		n.UpdateChecksum()
	}
	meta := page.MetaPageBody{
		CommitSeq:        1,
		UserRootPageID:   2,
		SystemRootPageID: 3,
		TotalPages:       4,
	}
	if err := writeRebuiltDurableRootV1WithFreeAndStoreID(dir, indexPath, p, meta, nil, nil, rootStoreID); err != nil {
		_ = p.Close()
		t.Fatalf("writeRebuiltDurableRootV1WithFreeAndStoreID: %v", err)
	}
	if err := p.Close(); err != nil {
		t.Fatalf("pager.Close: %v", err)
	}
	if formatStoreID != 0 {
		if err := writeFormatConfig(dir, FormatConfig{
			RequiredFeatures:  []string{RequiredFeatureFreelistPatriciaV2, RequiredFeatureCommandWALV2},
			DurabilityProfile: ProfileCommandWALDurable,
			StoreID:           formatStoreID,
		}); err != nil {
			t.Fatalf("writeFormatConfig: %v", err)
		}
	}
	return dir
}

func buildValidFixedWALHeader(storeID uint64) []byte {
	hdr := make([]byte, 4096)
	copy(hdr[:8], []byte{'T', 'D', 'B', 'W', 'A', 'L', 3, 0})
	hdr[8] = 1 // non-zero 16-byte segment identity in [8:24]
	binary.LittleEndian.PutUint64(hdr[24:32], uint64(len(hdr)))
	binary.LittleEndian.PutUint32(hdr[32:36], crc.Checksum(hdr[:32]))
	// [36:48] remain zero (padding + relaxed frontier).
	copy(hdr[48:56], []byte{'T', 'D', 'B', 'S', 'I', 'D', '1', 0})
	binary.LittleEndian.PutUint64(hdr[56:64], storeID)
	binary.LittleEndian.PutUint32(hdr[64:68], crc.Checksum(hdr[48:64]))
	return hdr
}

func writeIsolatedCorruptFixedWALStoreID(t *testing.T, path string, probeStoreID uint64, crcByteOffset int) {
	t.Helper()
	if probeStoreID == 0 {
		t.Fatalf("probeStoreID must be non-zero")
	}
	if crcByteOffset < 0 || crcByteOffset >= 4 {
		t.Fatalf("crcByteOffset %d out of range [0, 4)", crcByteOffset)
	}
	validFixed := buildValidFixedWALHeader(probeStoreID)
	if err := os.WriteFile(path, validFixed, 0o600); err != nil {
		t.Fatalf("WriteFile valid fixed WAL: %v", err)
	}
	gotID, err := commitlog.ReadSegmentStoreID(path, commitlog.Options{})
	if err != nil {
		t.Fatalf("ReadSegmentStoreID on valid fixed WAL header failed: %v", err)
	}
	if gotID != probeStoreID {
		t.Fatalf("ReadSegmentStoreID on valid fixed WAL header got %d, want %d", gotID, probeStoreID)
	}

	corruptFixed := append([]byte(nil), validFixed...)
	corruptFixed[64+crcByteOffset] ^= 0xff
	if err := os.WriteFile(path, corruptFixed, 0o600); err != nil {
		t.Fatalf("WriteFile corrupt fixed WAL: %v", err)
	}
	if _, err := commitlog.ReadSegmentStoreID(path, commitlog.Options{}); !errors.Is(err, commitlog.ErrCorrupt) {
		t.Fatalf("ReadSegmentStoreID after flipping only StoreID CRC byte %d got %v, want commitlog.ErrCorrupt", crcByteOffset, err)
	}
}

func TestStoreIDFixedWALIsolatedStoreIDCRCCorruption(t *testing.T) {
	dir := t.TempDir()
	const probeStoreID uint64 = 0x1020304050607080
	for off := 0; off < 4; off++ {
		path := filepath.Join(dir, fmt.Sprintf("fixed_wal_crc_%d.wal", off))
		writeIsolatedCorruptFixedWALStoreID(t, path, probeStoreID, off)
	}
}

func buildWALSegmentFixture(t *testing.T, dir string, seq uint32, walStoreID uint64, crcValid bool) logSegment {
	t.Helper()
	path := filepath.Join(dir, commitlog.CommandSegmentName(0, uint64(seq)))
	sw, err := commitlog.NewWriterWithOptions(path, commitlog.Options{StoreID: walStoreID})
	if err != nil {
		t.Fatalf("NewWriterWithOptions(storeID=%d): %v", walStoreID, err)
	}
	payload, err := commitlog.EncodeRawKVBatchPayload([]commitlog.RawKVOperation{
		{Op: commitlog.RawKVOpSet, Key: []byte("k"), Value: []byte("v")},
	})
	if err != nil {
		_ = sw.Close()
		t.Fatalf("EncodeRawKVBatchPayload: %v", err)
	}
	if err := sw.AppendCommandV2(commitlog.CommandEnvelope{
		Version:         commitlog.CommandFrameVersionV2,
		DurabilityClass: commitlog.CommandDurabilityDurable,
		LSN:             uint64(seq),
		Kind:            commitlog.CommandKindRawKVBatch,
		Scope:           commitlog.CommandScopeRawKV,
		PayloadFormat:   commitlog.PayloadFormatRawKVBatchV1,
		Payload:         payload,
	}); err != nil {
		_ = sw.Close()
		t.Fatalf("AppendCommandV2: %v", err)
	}
	if err := sw.Close(); err != nil {
		t.Fatalf("sw.Close: %v", err)
	}
	if !crcValid {
		if walStoreID == 0 {
			// Build a fully valid fixed-WAL header (valid capacity, valid outer
			// header CRC, valid non-zero StoreID + CRC), verify ReadSegmentStoreID
			// returns the exact StoreID, then flip ONLY the StoreID CRC bytes.
			writeIsolatedCorruptFixedWALStoreID(t, path, 1001, 0)
		} else {
			// Verify the uncorrupted TDBSID1 stream segment parses cleanly first,
			// then flip ONLY the CRC32 field [4:8] of the first (TDBSID1) frame.
			gotID, err := commitlog.ReadSegmentStoreID(path, commitlog.Options{})
			if err != nil || gotID != walStoreID {
				t.Fatalf("ReadSegmentStoreID before corruption got (%d, %v), want (%d, nil)", gotID, err, walStoreID)
			}
			raw, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("ReadFile(%s): %v", path, err)
			}
			if len(raw) < 16 {
				t.Fatalf("unexpected short WAL segment (%d bytes)", len(raw))
			}
			raw[4] ^= 0xff
			if err := os.WriteFile(path, raw, 0o600); err != nil {
				t.Fatalf("WriteFile corrupt WAL: %v", err)
			}
		}
	}
	return logSegment{path: path, lane: 0, seq: uint64(seq)}
}

func evalGoReadSegmentStoreID(t *testing.T, segPath string) leanReadSegmentStoreIDResp {
	t.Helper()
	sid, err := commitlog.ReadSegmentStoreID(segPath, commitlog.Options{})
	if err != nil {
		if !errors.Is(err, commitlog.ErrCorrupt) {
			t.Fatalf("ReadSegmentStoreID(%s) returned unexpected error %v, want commitlog.ErrCorrupt", segPath, err)
		}
		return leanReadSegmentStoreIDResp{Outcome: "corrupt"}
	}
	return leanReadSegmentStoreIDResp{Outcome: "ok", StoreID: sid}
}

func evalGoAdmitStoreOpen(t *testing.T, dir string, rootStoreID uint64, segs []logSegment) leanAdmitStoreOpenResp {
	t.Helper()

	// 1. Check ValidateStoreIDGate and readonly.Open agreement on (rootStoreID, formatStoreID).
	gateErr := ValidateStoreIDGate(dir, rootStoreID)
	roDB, roErr := readonly.Open(readonly.Options{Dir: dir})
	if roDB != nil {
		_ = roDB.Close()
	}

	if gateErr != nil {
		if !errors.Is(gateErr, ErrStoreIdentityMismatch) {
			t.Fatalf("ValidateStoreIDGate returned unexpected error %v, want ErrStoreIdentityMismatch", gateErr)
		}
		if !errors.Is(roErr, readonly.ErrStoreIdentityMismatch) {
			t.Fatalf("readonly.Open disagreed with ValidateStoreIDGate: got %v, want readonly.ErrStoreIdentityMismatch", roErr)
		}
		return leanAdmitStoreOpenResp{Outcome: "mismatch"}
	}
	if roErr != nil {
		t.Fatalf("readonly.Open returned unexpected error %v when ValidateStoreIDGate returned nil", roErr)
	}

	// 2. Resolve effectiveStoreIDForWALValidation.
	effStoreID, err := effectiveStoreIDForWALValidation(dir, rootStoreID)
	if err != nil {
		t.Fatalf("effectiveStoreIDForWALValidation returned unexpected error: %v", err)
	}

	// 3. Validate WAL segments via validateCommandWALSegmentsStoreID.
	if err := validateCommandWALSegmentsStoreID(segs, effStoreID, 0, nil); err != nil {
		switch {
		case errors.Is(err, ErrStoreIdentityMismatch):
			return leanAdmitStoreOpenResp{Outcome: "mismatch"}
		case errors.Is(err, commitlog.ErrCorrupt):
			return leanAdmitStoreOpenResp{Outcome: "corrupt"}
		default:
			t.Fatalf("validateCommandWALSegmentsStoreID returned unexpected error %v", err)
		}
	}
	return leanAdmitStoreOpenResp{Outcome: "admitted", EffectiveStoreID: effStoreID}
}

func TestStoreIDAndCapsuleLeanStoreAdmissionDiff(t *testing.T) {
	client := proofs.OpenOracle(t)
	if client == nil {
		t.Logf("live Lean oracle absent; running zero-Lean golden vector verification")
		TestStoreIDAndCapsuleLeanGoldenVectors(t)
		return
	}

	const (
		storeA uint64 = 1001
		storeB uint64 = 2002
	)
	storeIDs := []uint64{0, storeA, storeB}

	// Prebuild 3x3 store fixture dirs for (rootStoreID, formatStoreID).
	type storePair struct{ root, fmt uint64 }
	dirs := make(map[storePair]string, 9)
	for _, r := range storeIDs {
		for _, f := range storeIDs {
			dirs[storePair{r, f}] = buildStoreFixtureDir(t, r, f)
		}
	}

	// Prebuild WAL segment fixtures for (walStoreID, crcValid).
	walDir := t.TempDir()
	type walKey struct {
		sid uint64
		crc bool
	}
	walSpecs := []walKey{
		{0, true},
		{storeA, true},
		{storeB, true},
		{storeA, false},
		{storeB, false},
		{0, false},
	}
	walSegs := make(map[walKey]logSegment, len(walSpecs))
	for i, wk := range walSpecs {
		walSegs[wk] = buildWALSegmentFixture(t, walDir, uint32(i+1), wk.sid, wk.crc)
	}

	// Part A: Exhaustive ReadSegmentStoreID differential test.
	readChecked := 0
	for _, wk := range walSpecs {
		req := leanReadSegmentStoreIDReq{CRCValid: wk.crc, WALStoreID: wk.sid}
		goResp := evalGoReadSegmentStoreID(t, walSegs[wk].path)
		leanResp := callLeanReadSegmentStoreID(t, client, req)
		readChecked++
		if goResp != leanResp {
			inJSON, _ := json.Marshal(req)
			leanJSON, _ := json.Marshal(leanResp)
			goJSON, _ := json.Marshal(goResp)
			scaffold := proofs.FormatCounterexampleScaffold("capsule_storeid", "read_segment_store_id", inJSON, leanJSON, goJSON)
			t.Fatalf("ReadSegmentStoreID diverged from Lean:\n%s", scaffold)
		}
	}

	// Part B: Exhaustive single-segment admitStoreOpen matrix across
	// (rootStoreID ∈ {0,A,B} × formatStoreID ∈ {0,A,B} × wal ∈ {none, 0, A, B, corruptA, corruptB}).
	walCases := [][]walKey{
		{},
		{{0, true}},
		{{storeA, true}},
		{{storeB, true}},
		{{storeA, false}},
		{{storeB, false}},
		// Multi-segment cases: corrupt-before-foreign must stay corrupt, never mismatch.
		{{storeA, false}, {storeB, true}},
		{{storeA, true}, {storeB, true}},
		{{0, true}, {storeB, true}},
		{{storeB, true}, {storeA, false}},
	}

	admitChecked := 0
	for _, r := range storeIDs {
		for _, f := range storeIDs {
			dir := dirs[storePair{r, f}]
			for _, wList := range walCases {
				var goSegs []logSegment
				leanSegs := make([]leanWALSegInput, 0, len(wList))
				for _, wk := range wList {
					goSegs = append(goSegs, walSegs[wk])
					leanSegs = append(leanSegs, leanWALSegInput{WALStoreID: wk.sid, CRCValid: wk.crc})
				}
				req := leanAdmitStoreOpenReq{
					RootStoreID:   r,
					FormatStoreID: f,
					WALSegments:   leanSegs,
				}
				goResp := evalGoAdmitStoreOpen(t, dir, r, goSegs)
				leanResp := callLeanAdmitStoreOpen(t, client, req)
				admitChecked++
				if goResp != leanResp {
					minReq := shrinkAdmitStoreOpenReq(req, func(cand leanAdmitStoreOpenReq) bool {
						var candSegs []logSegment
						for _, s := range cand.WALSegments {
							candSegs = append(candSegs, walSegs[walKey{s.WALStoreID, s.CRCValid}])
						}
						return evalGoAdmitStoreOpen(t, dirs[storePair{cand.RootStoreID, cand.FormatStoreID}], cand.RootStoreID, candSegs) != callLeanAdmitStoreOpen(t, client, cand)
					})
					var minGoSegs []logSegment
					for _, s := range minReq.WALSegments {
						minGoSegs = append(minGoSegs, walSegs[walKey{s.WALStoreID, s.CRCValid}])
					}
					minGo := evalGoAdmitStoreOpen(t, dirs[storePair{minReq.RootStoreID, minReq.FormatStoreID}], minReq.RootStoreID, minGoSegs)
					minLean := callLeanAdmitStoreOpen(t, client, minReq)
					inJSON, _ := json.Marshal(minReq)
					leanJSON, _ := json.Marshal(minLean)
					goJSON, _ := json.Marshal(minGo)
					scaffold := proofs.FormatCounterexampleScaffold("capsule_storeid", "admit_store_open", inJSON, leanJSON, goJSON)
					t.Fatalf("StoreID admission diverged from Lean:\n%s", scaffold)
				}
			}
		}
	}

	t.Logf("verified %d ReadSegmentStoreID cases and %d admitStoreOpen cases against Lean oracle", readChecked, admitChecked)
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

func TestStoreIDAndCapsuleLeanGoldenVectors(t *testing.T) {
	client := proofs.OpenOracle(t)
	vectors := loadCapsuleStoreIDVectorsReadOnly(t)

	walDir := t.TempDir()
	segSeq := uint32(1)
	makeSeg := func(sid uint64, crc bool) logSegment {
		seg := buildWALSegmentFixture(t, walDir, segSeq, sid, crc)
		segSeq++
		return seg
	}

	candCount, readCount, admitCount := 0, 0, 0
	for _, v := range vectors {
		switch v.Op {
		case "select_candidate_set":
			var req leanSelectCandidateSetReq
			if err := json.Unmarshal(v.Input, &req); err != nil {
				t.Fatalf("vector %q: decode input: %v", v.Name, err)
			}
			var want leanSelectCandidateSetResp
			if err := json.Unmarshal(v.Expected, &want); err != nil {
				t.Fatalf("vector %q: decode expected: %v", v.Name, err)
			}
			if client != nil {
				if leanGot := callLeanSelectCandidateSet(t, client, req); leanGot != want {
					t.Fatalf("vector %q: live Lean oracle got %+v, want %+v", v.Name, leanGot, want)
				}
			}
			got := evalGoSelectCandidateSet(t, req)
			if got != want {
				t.Fatalf("vector %q: selectDurableRootCandidateSetV1 got %+v, want %+v", v.Name, got, want)
			}
			candCount++
		case "read_segment_store_id":
			var req leanReadSegmentStoreIDReq
			if err := json.Unmarshal(v.Input, &req); err != nil {
				t.Fatalf("vector %q: decode input: %v", v.Name, err)
			}
			var want leanReadSegmentStoreIDResp
			if err := json.Unmarshal(v.Expected, &want); err != nil {
				t.Fatalf("vector %q: decode expected: %v", v.Name, err)
			}
			if client != nil {
				if leanGot := callLeanReadSegmentStoreID(t, client, req); leanGot != want {
					t.Fatalf("vector %q: live Lean oracle got %+v, want %+v", v.Name, leanGot, want)
				}
			}
			seg := makeSeg(req.WALStoreID, req.CRCValid)
			got := evalGoReadSegmentStoreID(t, seg.path)
			if got != want {
				t.Fatalf("vector %q: ReadSegmentStoreID got %+v, want %+v", v.Name, got, want)
			}
			readCount++
		case "admit_store_open":
			var req leanAdmitStoreOpenReq
			if err := json.Unmarshal(v.Input, &req); err != nil {
				t.Fatalf("vector %q: decode input: %v", v.Name, err)
			}
			var want leanAdmitStoreOpenResp
			if err := json.Unmarshal(v.Expected, &want); err != nil {
				t.Fatalf("vector %q: decode expected: %v", v.Name, err)
			}
			if client != nil {
				if leanGot := callLeanAdmitStoreOpen(t, client, req); leanGot != want {
					t.Fatalf("vector %q: live Lean oracle got %+v, want %+v", v.Name, leanGot, want)
				}
			}
			dir := buildStoreFixtureDir(t, req.RootStoreID, req.FormatStoreID)
			var segs []logSegment
			for _, ws := range req.WALSegments {
				segs = append(segs, makeSeg(ws.WALStoreID, ws.CRCValid))
			}
			got := evalGoAdmitStoreOpen(t, dir, req.RootStoreID, segs)
			if got != want {
				t.Fatalf("vector %q: admitStoreOpen got %+v, want %+v", v.Name, got, want)
			}
			admitCount++
		}
	}
	if candCount == 0 || readCount == 0 || admitCount == 0 {
		t.Fatalf("missing expected vector ops in capsule_storeid_vectors.json: select_candidate_set=%d read_segment_store_id=%d admit_store_open=%d", candCount, readCount, admitCount)
	}
	t.Logf("verified golden vectors (select_candidate_set=%d, read_segment_store_id=%d, admit_store_open=%d, live_lean=%v)", candCount, readCount, admitCount, client != nil)
}
