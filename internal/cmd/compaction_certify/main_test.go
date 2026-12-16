package main

import (
	"bytes"
	"errors"
	"strings"
	"testing"
	"time"

	"treedb.dev/internal/compactioncert"
)

func TestRunCLI_SubsetsAndTimeoutPropagation(t *testing.T) {
	orig := runCertifyFn
	defer func() { runCertifyFn = orig }()

	var gotCfg compactioncert.Config
	runCertifyFn = func(cfg compactioncert.Config) (compactioncert.Result, error) {
		gotCfg = cfg
		return compactioncert.Result{
			SchemaVersion: compactioncert.SchemaVersion,
			HeadSHA:       "deadbeef",
			Subset:        cfg.Subset,
			CasesTotal:    2,
			CasesPassed:   2,
			Cases: []compactioncert.CaseResult{
				{
					ID:                            compactioncert.CaseSoakAgedPlain200Gen,
					Status:                        compactioncert.StatusPassed,
					SealedLeafGenerationsProduced: 145,
					ProcMetricsAvailable:          true,
					PeakVMACount:                  210,
					PeakFDCount:                   35,
					PeakRSSBytes:                  128 << 20,
					IOMetricsAvailable:            true,
					ReadAmpRatio:                  2.1,
				},
			},
		}, nil
	}

	var stdout, stderr bytes.Buffer
	rc := runCLI([]string{"-subset", "soak", "-summary-json", "/tmp/a.json", "-summary-md", "/tmp/a.md"}, &stdout, &stderr)
	if rc != 0 {
		t.Fatalf("runCLI(-subset soak) rc=%d stderr=%q", rc, stderr.String())
	}
	if gotCfg.Subset != compactioncert.SubsetSoak {
		t.Fatalf("subset=%q want %q", gotCfg.Subset, compactioncert.SubsetSoak)
	}
	if gotCfg.CaseTimeout != 0 {
		t.Fatalf("default case-timeout=%s want 0 (subset default)", gotCfg.CaseTimeout)
	}
	for _, needle := range []string{"subset=soak", "sealed_gens=145", "peak_vma=210", "read_amp=2.10x"} {
		if !strings.Contains(stdout.String(), needle) {
			t.Fatalf("stdout missing %q:\n%s", needle, stdout.String())
		}
	}

	stdout.Reset()
	stderr.Reset()
	rc = runCLI([]string{"-subset", "smoke", "-case-timeout", "45s"}, &stdout, &stderr)
	if rc != 0 {
		t.Fatalf("runCLI(-subset smoke) rc=%d stderr=%q", rc, stderr.String())
	}
	if gotCfg.CaseTimeout != 45*time.Second {
		t.Fatalf("explicit case-timeout=%s want 45s", gotCfg.CaseTimeout)
	}
}

func TestRunCLI_FailsNonZeroOnErrorOrInvalidSubset(t *testing.T) {
	orig := runCertifyFn
	defer func() { runCertifyFn = orig }()

	// Real invalid subset fails closed with non-zero exit code.
	runCertifyFn = compactioncert.Run
	var stdout, stderr bytes.Buffer
	if rc := runCLI([]string{"-subset", "bogus"}, &stdout, &stderr); rc == 0 {
		t.Fatalf("expected non-zero exit on invalid subset")
	}
	if !strings.Contains(stderr.String(), "invalid subset") {
		t.Fatalf("expected invalid subset error in stderr, got: %q", stderr.String())
	}

	// Runner error fails closed with non-zero exit code.
	runCertifyFn = func(cfg compactioncert.Config) (compactioncert.Result, error) {
		return compactioncert.Result{Subset: cfg.Subset, CasesTotal: 1, CasesFailed: 1}, errors.New("boom")
	}
	stdout.Reset()
	stderr.Reset()
	if rc := runCLI([]string{"-subset", "soak"}, &stdout, &stderr); rc == 0 {
		t.Fatalf("expected non-zero exit on runner error")
	}
}

func TestIsSoakSubsetArgs(t *testing.T) {
	tests := []struct {
		name string
		args []string
		want bool
	}{
		{name: "default_empty", args: nil, want: false},
		{name: "short_space_soak", args: []string{"-subset", "soak"}, want: true},
		{name: "short_eq_soak", args: []string{"-subset=soak"}, want: true},
		{name: "long_space_soak", args: []string{"--subset", "soak"}, want: true},
		{name: "long_eq_soak", args: []string{"--subset=SOAK"}, want: true},
		{name: "smoke", args: []string{"-subset", "smoke"}, want: false},
		{name: "all", args: []string{"-subset=all"}, want: false},
		{name: "last_flag_wins_smoke", args: []string{"-subset", "soak", "-subset", "smoke"}, want: false},
		{name: "last_flag_wins_soak", args: []string{"-subset=smoke", "--subset=soak"}, want: true},
		{name: "after_double_dash_ignored", args: []string{"--", "-subset", "soak"}, want: false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := isSoakSubsetArgs(tc.args); got != tc.want {
				t.Fatalf("isSoakSubsetArgs(%v) = %v, want %v", tc.args, got, tc.want)
			}
		})
	}
}
