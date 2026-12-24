package main

import (
	"testing"

	treedb "treedb.dev"
)

func TestCLIFlags_CompressionProfileValidation(t *testing.T) {
	dir := t.TempDir()
	// Default preserves -bench-tuning explicit off.
	cfg, err := parsePGWireArgs([]string{"-dir", dir, "-bench-tuning"})
	if err != nil {
		t.Fatalf("parsePGWireArgs bench-tuning: %v", err)
	}
	if cfg.storeOpts.ValueLog.CompressionGoal != treedb.CompressionGoalOff || cfg.storeOpts.ValueLog.Compression != treedb.ValueLogCompressionOff {
		t.Fatalf("bench-tuning should preserve off when -compression-profile unset: %+v", cfg.storeOpts.ValueLog)
	}
	// Explicit -compression-profile overrides bench-tuning and wires DefaultCompressionProfile.
	cfg, err = parsePGWireArgs([]string{"-dir", dir, "-bench-tuning", "-compression-profile", "read_latency"})
	if err != nil {
		t.Fatalf("parsePGWireArgs override: %v", err)
	}
	if cfg.defaultCompressionProfile != treedb.CompressionBalanceReadLatency || cfg.storeOpts.ValueLog.BalanceProfile != treedb.CompressionBalanceReadLatency {
		t.Fatalf("override profile mismatch: default=%v opts=%v", cfg.defaultCompressionProfile, cfg.storeOpts.ValueLog.BalanceProfile)
	}
	if cfg.storeOpts.ValueLog.CompressionGoal != treedb.CompressionGoalAuto {
		t.Fatalf("override should clear bench-tuning CompressionGoalOff, got %v", cfg.storeOpts.ValueLog.CompressionGoal)
	}
	// Goal alias works.
	cfg, err = parsePGWireArgs([]string{"-dir", dir, "-compression-goal", "balanced"})
	if err != nil || cfg.defaultCompressionProfile != treedb.CompressionBalanceBalanced {
		t.Fatalf("goal alias = (%v, %v)", cfg.defaultCompressionProfile, err)
	}
	// Invalid and conflicting fail closed.
	if _, err := parsePGWireArgs([]string{"-dir", dir, "-compression-profile", "bogus"}); err == nil {
		t.Fatalf("expected error for invalid -compression-profile")
	}
	if _, err := parsePGWireArgs([]string{"-dir", dir, "-compression-profile", "balanced", "-compression-goal", "off"}); err == nil {
		t.Fatalf("expected error for conflicting flags")
	}
}
