package main

import (
	"testing"

	treedb "treedb.dev"
)

func TestCLIFlags_CompressionProfileValidation(t *testing.T) {
	if p, set, err := parseCompressionProfileFlags("", ""); err != nil || set || p != treedb.CompressionBalanceAuto {
		t.Fatalf("empty flags = (%v, %v, %v), want (auto, false, nil)", p, set, err)
	}
	if p, set, err := parseCompressionProfileFlags("best_compression_bounded_slow", ""); err != nil || !set || p != treedb.CompressionBalanceBestCompressionBoundedSlow {
		t.Fatalf("profile flag = (%v, %v, %v)", p, set, err)
	}
	if p, set, err := parseCompressionProfileFlags("", "read-latency"); err != nil || !set || p != treedb.CompressionBalanceReadLatency {
		t.Fatalf("goal alias flag = (%v, %v, %v)", p, set, err)
	}
	if _, _, err := parseCompressionProfileFlags("bogus", ""); err == nil {
		t.Fatalf("expected error for invalid -compression-profile")
	}
	if _, _, err := parseCompressionProfileFlags("balanced", "read_latency"); err == nil {
		t.Fatalf("expected error for conflicting flags")
	}
}
