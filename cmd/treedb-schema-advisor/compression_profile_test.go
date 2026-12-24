package main

import (
	"os"
	"path/filepath"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/internal/schemaadvisor"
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

func TestSchemaAdvisor_ForwardsBalanceProfile(t *testing.T) {
	dir := t.TempDir()
	schemaPath := filepath.Join(dir, "schema.json")
	workloadPath := filepath.Join(dir, "workload.json")
	if err := os.WriteFile(schemaPath, []byte(`{"name":"s","collections":[{"name":"docs","fields":[{"name":"id","type":"int"},{"name":"tag","type":"string"}]}]}`), 0o644); err != nil {
		t.Fatalf("write schema: %v", err)
	}
	if err := os.WriteFile(workloadPath, []byte(`{"name":"w","queries":[]}`), 0o644); err != nil {
		t.Fatalf("write workload: %v", err)
	}

	origCompare := compareSchemasFn
	origLoad := runLoadTestFn
	t.Cleanup(func() {
		compareSchemasFn = origCompare
		runLoadTestFn = origLoad
	})

	var gotAdviseProfile treedb.CompressionBalanceProfile
	compareSchemasFn = func(_, _ schemaadvisor.SchemaSpec, _ schemaadvisor.WorkloadSpec, opts schemaadvisor.LoadTestOptions) (*schemaadvisor.ComparisonReport, error) {
		gotAdviseProfile = opts.BalanceProfile
		return &schemaadvisor.ComparisonReport{}, nil
	}
	if err := runAdvise([]string{
		"--schema", schemaPath,
		"--workload", workloadPath,
		"--verify",
		"--format", "json",
		"--compression-profile", "best_compression_bounded_slow",
	}); err != nil {
		t.Fatalf("runAdvise: %v", err)
	}
	if gotAdviseProfile != treedb.CompressionBalanceBestCompressionBoundedSlow {
		t.Fatalf("runAdvise BalanceProfile = %v, want best_compression_bounded_slow", gotAdviseProfile)
	}

	var gotLoadProfile treedb.CompressionBalanceProfile
	runLoadTestFn = func(_ schemaadvisor.SchemaSpec, _ schemaadvisor.WorkloadSpec, opts schemaadvisor.LoadTestOptions) (*schemaadvisor.LoadTestReport, error) {
		gotLoadProfile = opts.BalanceProfile
		return &schemaadvisor.LoadTestReport{}, nil
	}
	if err := runLoadTest([]string{
		"--schema", schemaPath,
		"--workload", workloadPath,
		"--format", "json",
		"--compression-goal", "read_latency",
	}); err != nil {
		t.Fatalf("runLoadTest: %v", err)
	}
	if gotLoadProfile != treedb.CompressionBalanceReadLatency {
		t.Fatalf("runLoadTest BalanceProfile = %v, want read_latency", gotLoadProfile)
	}
}
