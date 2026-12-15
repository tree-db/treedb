package proofs

import (
	"encoding/json"
	"testing"
)

func capsuleStoreIDSeedVectors() []GoldenVector {
	return []GoldenVector{
		// select_capsule (7 vectors)
		{
			Name: "select_capsule_both_invalid",
			Op:   "select_capsule",
			Input: json.RawMessage(`{
				"slot_a": {"slot_id": 0, "valid": false, "commit_seq": 1, "durable_seq": 1},
				"slot_b": {"slot_id": 1, "valid": false, "commit_seq": 2, "durable_seq": 2}
			}`),
		},
		{
			Name: "select_capsule_torn_right",
			Op:   "select_capsule",
			Input: json.RawMessage(`{
				"slot_a": {"slot_id": 0, "valid": true, "commit_seq": 1, "durable_seq": 1},
				"slot_b": {"slot_id": 1, "valid": false, "commit_seq": 2, "durable_seq": 2}
			}`),
		},
		{
			Name: "select_capsule_torn_left",
			Op:   "select_capsule",
			Input: json.RawMessage(`{
				"slot_a": {"slot_id": 0, "valid": false, "commit_seq": 1, "durable_seq": 1},
				"slot_b": {"slot_id": 1, "valid": true, "commit_seq": 2, "durable_seq": 2}
			}`),
		},
		{
			Name: "select_capsule_equal_seq_1",
			Op:   "select_capsule",
			Input: json.RawMessage(`{
				"slot_a": {"slot_id": 0, "valid": true, "commit_seq": 1, "durable_seq": 1},
				"slot_b": {"slot_id": 1, "valid": true, "commit_seq": 1, "durable_seq": 1}
			}`),
		},
		{
			Name: "select_capsule_equal_seq_2",
			Op:   "select_capsule",
			Input: json.RawMessage(`{
				"slot_a": {"slot_id": 0, "valid": true, "commit_seq": 2, "durable_seq": 2},
				"slot_b": {"slot_id": 1, "valid": true, "commit_seq": 2, "durable_seq": 2}
			}`),
		},
		{
			Name: "select_capsule_ascending",
			Op:   "select_capsule",
			Input: json.RawMessage(`{
				"slot_a": {"slot_id": 0, "valid": true, "commit_seq": 1, "durable_seq": 1},
				"slot_b": {"slot_id": 1, "valid": true, "commit_seq": 2, "durable_seq": 2}
			}`),
		},
		{
			Name: "select_capsule_descending",
			Op:   "select_capsule",
			Input: json.RawMessage(`{
				"slot_a": {"slot_id": 0, "valid": true, "commit_seq": 3, "durable_seq": 2},
				"slot_b": {"slot_id": 1, "valid": true, "commit_seq": 1, "durable_seq": 1}
			}`),
		},

		// select_candidate_set (11 vectors, including DurableSeq != CommitSeq cases)
		{
			Name: "cand_both_unreadable",
			Op:   "select_candidate_set",
			Input: json.RawMessage(`{
				"slot0": {"status": "unreadable", "slot_id": 0, "commit_seq": 0, "durable_seq": 0},
				"slot1": {"status": "unreadable", "slot_id": 1, "commit_seq": 0, "durable_seq": 0},
				"meta_equal": false
			}`),
		},
		{
			Name: "cand_unreadable_and_valid",
			Op:   "select_candidate_set",
			Input: json.RawMessage(`{
				"slot0": {"status": "unreadable", "slot_id": 0, "commit_seq": 0, "durable_seq": 0},
				"slot1": {"status": "valid", "slot_id": 1, "commit_seq": 2, "durable_seq": 1},
				"meta_equal": false
			}`),
		},
		{
			Name: "cand_valid_ascending",
			Op:   "select_candidate_set",
			Input: json.RawMessage(`{
				"slot0": {"status": "valid", "slot_id": 0, "commit_seq": 1, "durable_seq": 1},
				"slot1": {"status": "valid", "slot_id": 1, "commit_seq": 3, "durable_seq": 2},
				"meta_equal": false
			}`),
		},
		{
			Name: "cand_valid_descending",
			Op:   "select_candidate_set",
			Input: json.RawMessage(`{
				"slot0": {"status": "valid", "slot_id": 0, "commit_seq": 3, "durable_seq": 1},
				"slot1": {"status": "valid", "slot_id": 1, "commit_seq": 2, "durable_seq": 2},
				"meta_equal": false
			}`),
		},
		{
			Name: "cand_equal_seq_divergent_meta_both_valid",
			Op:   "select_candidate_set",
			Input: json.RawMessage(`{
				"slot0": {"status": "valid", "slot_id": 0, "commit_seq": 2, "durable_seq": 1},
				"slot1": {"status": "valid", "slot_id": 1, "commit_seq": 2, "durable_seq": 1},
				"meta_equal": false
			}`),
		},
		{
			Name: "cand_equal_seq_divergent_meta_valid_invalid",
			Op:   "select_candidate_set",
			Input: json.RawMessage(`{
				"slot0": {"status": "valid", "slot_id": 0, "commit_seq": 2, "durable_seq": 1},
				"slot1": {"status": "invalid", "slot_id": 1, "commit_seq": 2, "durable_seq": 1},
				"meta_equal": false
			}`),
		},
		{
			Name: "cand_equal_seq_identical_meta_both_valid",
			Op:   "select_candidate_set",
			Input: json.RawMessage(`{
				"slot0": {"status": "valid", "slot_id": 0, "commit_seq": 2, "durable_seq": 1},
				"slot1": {"status": "valid", "slot_id": 1, "commit_seq": 2, "durable_seq": 1},
				"meta_equal": true
			}`),
		},
		{
			Name: "cand_equal_seq_identical_meta_slot0_invalid",
			Op:   "select_candidate_set",
			Input: json.RawMessage(`{
				"slot0": {"status": "invalid", "slot_id": 0, "commit_seq": 2, "durable_seq": 1},
				"slot1": {"status": "valid", "slot_id": 1, "commit_seq": 2, "durable_seq": 1},
				"meta_equal": true
			}`),
		},
		{
			Name: "cand_cleanup_refused_higher_blocks_lower_valid",
			Op:   "select_candidate_set",
			Input: json.RawMessage(`{
				"slot0": {"status": "cleanup_refused", "slot_id": 0, "commit_seq": 3, "durable_seq": 2},
				"slot1": {"status": "valid", "slot_id": 1, "commit_seq": 1, "durable_seq": 1},
				"meta_equal": false
			}`),
		},
		{
			Name: "cand_cleanup_refused_lower_blocks_higher_valid",
			Op:   "select_candidate_set",
			Input: json.RawMessage(`{
				"slot0": {"status": "valid", "slot_id": 0, "commit_seq": 3, "durable_seq": 2},
				"slot1": {"status": "cleanup_refused", "slot_id": 1, "commit_seq": 1, "durable_seq": 1},
				"meta_equal": false
			}`),
		},
		{
			Name: "cand_unreadable_and_cleanup_refused",
			Op:   "select_candidate_set",
			Input: json.RawMessage(`{
				"slot0": {"status": "unreadable", "slot_id": 0, "commit_seq": 0, "durable_seq": 0},
				"slot1": {"status": "cleanup_refused", "slot_id": 1, "commit_seq": 2, "durable_seq": 1},
				"meta_equal": false
			}`),
		},

		// read_segment_store_id (5 vectors)
		{
			Name:  "read_seg_unbound_valid",
			Op:    "read_segment_store_id",
			Input: json.RawMessage(`{"crc_valid": true, "wal_store_id": 0}`),
		},
		{
			Name:  "read_seg_store_a_valid",
			Op:    "read_segment_store_id",
			Input: json.RawMessage(`{"crc_valid": true, "wal_store_id": 1001}`),
		},
		{
			Name:  "read_seg_store_b_valid",
			Op:    "read_segment_store_id",
			Input: json.RawMessage(`{"crc_valid": true, "wal_store_id": 2002}`),
		},
		{
			Name:  "read_seg_store_a_corrupt",
			Op:    "read_segment_store_id",
			Input: json.RawMessage(`{"crc_valid": false, "wal_store_id": 1001}`),
		},
		{
			Name:  "read_seg_unbound_corrupt",
			Op:    "read_segment_store_id",
			Input: json.RawMessage(`{"crc_valid": false, "wal_store_id": 0}`),
		},

		// admit_store_open (12 vectors)
		{
			Name: "admit_legacy_skip_foreign_wal",
			Op:   "admit_store_open",
			Input: json.RawMessage(`{
				"root_store_id": 0,
				"format_store_id": 0,
				"wal_segments": [{"wal_store_id": 1001, "crc_valid": true}]
			}`),
		},
		{
			Name: "admit_legacy_skip_corrupt_wal",
			Op:   "admit_store_open",
			Input: json.RawMessage(`{
				"root_store_id": 0,
				"format_store_id": 0,
				"wal_segments": [{"wal_store_id": 1001, "crc_valid": false}]
			}`),
		},
		{
			Name: "admit_root_zero_adopts_format_matching_wal",
			Op:   "admit_store_open",
			Input: json.RawMessage(`{
				"root_store_id": 0,
				"format_store_id": 1001,
				"wal_segments": [{"wal_store_id": 1001, "crc_valid": true}]
			}`),
		},
		{
			Name: "admit_root_zero_adopts_format_unbound_wal",
			Op:   "admit_store_open",
			Input: json.RawMessage(`{
				"root_store_id": 0,
				"format_store_id": 1001,
				"wal_segments": [{"wal_store_id": 0, "crc_valid": true}]
			}`),
		},
		{
			Name: "admit_root_zero_adopts_format_rejects_foreign_wal",
			Op:   "admit_store_open",
			Input: json.RawMessage(`{
				"root_store_id": 0,
				"format_store_id": 1001,
				"wal_segments": [{"wal_store_id": 2002, "crc_valid": true}]
			}`),
		},
		{
			Name: "admit_root_zero_adopts_format_corrupt_wal",
			Op:   "admit_store_open",
			Input: json.RawMessage(`{
				"root_store_id": 0,
				"format_store_id": 1001,
				"wal_segments": [{"wal_store_id": 2002, "crc_valid": false}]
			}`),
		},
		{
			Name: "admit_root_nonzero_format_zero_matching",
			Op:   "admit_store_open",
			Input: json.RawMessage(`{
				"root_store_id": 1001,
				"format_store_id": 0,
				"wal_segments": [{"wal_store_id": 1001, "crc_valid": true}]
			}`),
		},
		{
			Name: "admit_root_nonzero_format_zero_foreign",
			Op:   "admit_store_open",
			Input: json.RawMessage(`{
				"root_store_id": 1001,
				"format_store_id": 0,
				"wal_segments": [{"wal_store_id": 2002, "crc_valid": true}]
			}`),
		},
		{
			Name: "admit_root_format_mismatch_empty_wal",
			Op:   "admit_store_open",
			Input: json.RawMessage(`{
				"root_store_id": 1001,
				"format_store_id": 2002,
				"wal_segments": []
			}`),
		},
		{
			Name: "admit_corrupt_wal_never_mismatch",
			Op:   "admit_store_open",
			Input: json.RawMessage(`{
				"root_store_id": 1001,
				"format_store_id": 1001,
				"wal_segments": [
					{"wal_store_id": 2002, "crc_valid": false},
					{"wal_store_id": 2002, "crc_valid": true}
				]
			}`),
		},
		{
			Name: "admit_rebind_rejects_source_wal",
			Op:   "admit_store_open",
			Input: json.RawMessage(`{
				"root_store_id": 2002,
				"format_store_id": 2002,
				"wal_segments": [{"wal_store_id": 1001, "crc_valid": true}]
			}`),
		},
		{
			Name: "admit_rebind_accepts_unbound_and_new_wal",
			Op:   "admit_store_open",
			Input: json.RawMessage(`{
				"root_store_id": 2002,
				"format_store_id": 2002,
				"wal_segments": [
					{"wal_store_id": 0, "crc_valid": true},
					{"wal_store_id": 2002, "crc_valid": true}
				]
			}`),
		},
	}
}

// TestCapsuleStoreIDGoldenVectors is the single seed-backed regeneration and
// drift-verification entry point for testdata/capsule_storeid_vectors.json.
func TestCapsuleStoreIDGoldenVectors(t *testing.T) {
	client := OpenOracle(t)
	path, err := DefaultVectorsPath("capsule_storeid")
	if err != nil {
		t.Fatalf("resolve capsule_storeid golden vector path: %v", err)
	}
	seeds := capsuleStoreIDSeedVectors()
	vecs := CheckOrUpdateVectorsAt(t, client, path, "capsule_storeid", seeds)
	if len(vecs) != len(seeds) {
		t.Fatalf("vector count mismatch: got %d, want %d", len(vecs), len(seeds))
	}
	counts := make(map[string]int, 4)
	for _, v := range vecs {
		counts[v.Op]++
	}
	for _, op := range []string{"select_capsule", "select_candidate_set", "read_segment_store_id", "admit_store_open"} {
		if counts[op] == 0 {
			t.Fatalf("capsule_storeid_vectors.json missing vectors for op %q", op)
		}
	}
	t.Logf("verified %d capsule_storeid golden vectors (select_capsule=%d, select_candidate_set=%d, read_segment_store_id=%d, admit_store_open=%d, live_lean=%v)",
		len(vecs), counts["select_capsule"], counts["select_candidate_set"], counts["read_segment_store_id"], counts["admit_store_open"], client != nil)
}
