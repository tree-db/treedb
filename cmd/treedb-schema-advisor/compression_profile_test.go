package main

import (
	"testing"

	treedb "treedb.dev"
)

func TestCLIFlags_CompressionProfileValidation(t *testing.T) {
	if p, set, err := parseCompressionProfileFlags("", ""); err != nil || set || p != treedb.CompressionBalanceAuto {
		t.Fatalf("empty flags = (%v, %v, %v), want (auto, false, nil)", p, set, err)
	}
	if p, set, err := parseCompressionProfileFlags("balanced_prefer_fast", ""); err != nil || !set || p != treedb.CompressionBalanceBalancedPreferFast {
		t.Fatalf("profile flag = (%v, %v, %v)", p, set, err)
	}
	if _, _, err := parseCompressionProfileFlags("bogus", ""); err == nil {
		t.Fatalf("expected error for invalid -compression-profile")
	}
	if _, _, err := parseCompressionProfileFlags("balanced", "read_latency"); err == nil {
		t.Fatalf("expected error for conflicting flags")
	}
}
