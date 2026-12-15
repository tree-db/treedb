package powerlosscert

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"treedb.dev/internal/powerlossoracle"
)

func TestCommittedContractsDeclareStreamFallbackRotation(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "..", "engine", "kv", "testdata", "power_loss_witness_contracts.json"))
	if err != nil {
		t.Fatal(err)
	}
	var contracts struct {
		Cases               []RunCase `json:"cases"`
		StreamFallbackCases []RunCase `json:"stream_fallback_cases"`
	}
	if err = json.Unmarshal(data, &contracts); err != nil {
		t.Fatal(err)
	}
	found := make(map[string]string)
	for _, fallback := range contracts.StreamFallbackCases {
		found[fallback.ID] = fallback.CutID
	}
	if got := found["grouped-rotation-external-closure"]; got != "cut/public-grouped-rotation-external-stable-image/after-dependency-file-sync/002" {
		t.Fatalf("stream rotation cut=%q", got)
	}
	if got := found["empty-sync-rotated-wal"]; got != "cut/public-ack-empty-explicit-sync-stable-image/after-dependency-file-sync/001" {
		t.Fatalf("stream empty-sync cut=%q", got)
	}
}

func TestValidateWitnessContractsRejectsCoverageRelabeling(t *testing.T) {
	plan := testRunPlan()
	contracts := testWitnessContracts(plan)
	if err := ValidateWitnessContracts(plan, contracts); err != nil {
		t.Fatal(err)
	}
	plan.Cases[0].ResourceShapes = []string{"unrelated-risk-label"}
	if err := ValidateWitnessContracts(plan, contracts); err == nil || !strings.Contains(err.Error(), "not identical") {
		t.Fatalf("coverage relabel error=%v", err)
	}
}

func TestValidateWitnessContractsRejectsPriorSchema(t *testing.T) {
	plan := testRunPlan()
	contracts := testWitnessContracts(plan)
	contracts.SchemaVersion = "treedb-power-loss-witness-contracts/v4"
	if err := ValidateWitnessContracts(plan, contracts); err == nil || !strings.Contains(err.Error(), "schema_version") {
		t.Fatalf("ValidateWitnessContracts prior schema error=%v", err)
	}
}

func TestValidateWitnessContractsRejectsRecoveryDirectorySubstitution(t *testing.T) {
	plan := testRunPlan()
	plan.Cases[0].ExpectedRecovery.Dir = "recovery-input/db"
	contracts := testWitnessContracts(plan)
	plan.Cases[0].ExpectedRecovery.Dir = defaultRecoveryDir
	if err := ValidateWitnessContracts(plan, contracts); err == nil || !strings.Contains(err.Error(), "not identical") {
		t.Fatalf("recovery directory substitution error=%v", err)
	}
}

func TestValidateWitnessContractsRejectsIssueOrPullRequestSubstitution(t *testing.T) {
	base := testRunPlan()
	contracts := testWitnessContracts(base)
	tests := []struct {
		name   string
		mutate func(*RunPlan)
		want   string
	}{
		{
			name: "issue",
			mutate: func(plan *RunPlan) {
				plan.Issue++
			},
			want: "want committed certification issue",
		},
		{
			name: "missing pull request",
			mutate: func(plan *RunPlan) {
				plan.PullRequests = plan.PullRequests[:len(plan.PullRequests)-1]
			},
			want: "want committed graph entries",
		},
		{
			name: "extra pull request",
			mutate: func(plan *RunPlan) {
				plan.PullRequests = append(plan.PullRequests, PullRequest{Number: 9999, HeadSHA: testRepositorySHA, MergeSHA: testRepositorySHA})
			},
			want: "want committed graph entries",
		},
		{
			name: "substituted pull request",
			mutate: func(plan *RunPlan) {
				plan.PullRequests[0].Number++
			},
			want: "want committed graph PR",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			plan := base
			plan.PullRequests = append([]PullRequest(nil), base.PullRequests...)
			tt.mutate(&plan)
			if err := ValidateWitnessContracts(plan, contracts); err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("ValidateWitnessContracts error=%v want substring %q", err, tt.want)
			}
		})
	}
}

func TestValidateWitnessContractsRejectsInvalidCommittedPullRequestSequence(t *testing.T) {
	plan := testRunPlan()
	contracts := testWitnessContracts(plan)
	contracts.RequiredPullRequests = append(contracts.RequiredPullRequests, contracts.RequiredPullRequests[0])
	if err := ValidateWitnessContracts(plan, contracts); err == nil || !strings.Contains(err.Error(), "invalid or duplicate") {
		t.Fatalf("ValidateWitnessContracts duplicate contract PR error=%v", err)
	}
}

func TestCommittedWitnessContractsOwnCompleteFrozenInventory(t *testing.T) {
	inventoryData, err := os.ReadFile(filepath.Join("..", "..", "engine", "kv", "testdata", "power_loss_risk_inventory.json"))
	if err != nil {
		t.Fatal(err)
	}
	inventory, err := ParseRiskInventory(inventoryData)
	if err != nil {
		t.Fatal(err)
	}
	contractData, err := os.ReadFile(filepath.Join("..", "..", "engine", "kv", "testdata", "power_loss_witness_contracts.json"))
	if err != nil {
		t.Fatal(err)
	}
	contracts, err := ParseWitnessContracts(contractData)
	if err != nil {
		t.Fatal(err)
	}
	if err := ValidateContinuousContracts(inventory, contracts); err != nil {
		t.Fatal(err)
	}
	if err := ValidateContinuousWitnessRoster(contracts); err != nil {
		t.Fatal(err)
	}
	ledgerData, err := os.ReadFile(filepath.Join("..", "..", "engine", "kv", "testdata", "power_loss_counterexamples.json"))
	if err != nil {
		t.Fatal(err)
	}
	ledger, err := powerlossoracle.ParseCounterexampleLedger(ledgerData)
	if err != nil {
		t.Fatal(err)
	}
	if err := ValidateContinuousCounterexampleBindings(contracts, ledger); err != nil {
		t.Fatal(err)
	}
	plan := testRunPlan()
	plan.Cases = contracts.Cases
	if err := ValidateRunPlan(inventory, plan); err != nil {
		t.Fatal(err)
	}
	if err := ValidateWitnessContracts(plan, contracts); err != nil {
		t.Fatal(err)
	}
}

func TestValidateContinuousContractsRejectsIncompleteCoverageAndPriorSchema(t *testing.T) {
	inv := testRiskInventory()
	contracts := testWitnessContracts(testRunPlan())
	contracts.Issue = 0
	contracts.RequiredPullRequests = nil
	if err := ValidateContinuousContracts(inv, contracts); err != nil {
		t.Fatalf("ValidateContinuousContracts valid v5: %v", err)
	}

	prior := contracts
	prior.SchemaVersion = "treedb-power-loss-witness-contracts/v4"
	if err := ValidateContinuousContracts(inv, prior); err == nil || !strings.Contains(err.Error(), "schema_version") {
		t.Fatalf("ValidateContinuousContracts prior schema err=%v", err)
	}

	incomplete := contracts
	incomplete.Cases = cloneContractCases(contracts.Cases)
	incomplete.Cases[0].NegativeControlID = ""
	if err := ValidateContinuousContracts(inv, incomplete); err == nil || !strings.Contains(err.Error(), "incomplete frozen risk coverage") {
		t.Fatalf("ValidateContinuousContracts incomplete coverage err=%v", err)
	}
}

func TestValidateContinuousCounterexampleBindingsRejectsSubstitutedSelector(t *testing.T) {
	contractData, err := os.ReadFile(filepath.Join("..", "..", "engine", "kv", "testdata", "power_loss_witness_contracts.json"))
	if err != nil {
		t.Fatal(err)
	}
	contracts, err := ParseWitnessContracts(contractData)
	if err != nil {
		t.Fatal(err)
	}
	ledgerData, err := os.ReadFile(filepath.Join("..", "..", "engine", "kv", "testdata", "power_loss_counterexamples.json"))
	if err != nil {
		t.Fatal(err)
	}
	ledger, err := powerlossoracle.ParseCounterexampleLedger(ledgerData)
	if err != nil {
		t.Fatal(err)
	}
	if err := ValidateContinuousCounterexampleBindings(contracts, ledger); err != nil {
		t.Fatalf("committed contracts failed counterexample binding check: %v", err)
	}

	// Copy retained-new-meta-outer's VariantID and Seed into retained-new-meta-vlog
	// while preserving retained-new-meta-vlog's CounterexampleID and coverage labels.
	mutated := contracts
	mutated.Cases = cloneContractCases(contracts.Cases)
	var outerCase *RunCase
	var vlogIdx = -1
	for i := range mutated.Cases {
		if mutated.Cases[i].ID == "retained-new-meta-outer" {
			outerCase = &mutated.Cases[i]
		}
		if mutated.Cases[i].ID == "retained-new-meta-vlog" {
			vlogIdx = i
		}
	}
	if outerCase == nil || vlogIdx < 0 {
		t.Fatal("missing retained-new-meta-outer or retained-new-meta-vlog in committed contracts")
	}
	mutated.Cases[vlogIdx].VariantID = outerCase.VariantID
	mutated.Cases[vlogIdx].Seed = outerCase.Seed
	if err := ValidateContinuousCounterexampleBindings(mutated, ledger); err == nil || !strings.Contains(err.Error(), "does not match ledger") {
		t.Fatalf("expected substituted counterexample replay selector to be rejected, got err=%v", err)
	}

	// Substituting a stream fallback CutID on a retained counterexample case must fail closed.
	fallbackMut := contracts
	fallbackMut.Cases = cloneContractCases(contracts.Cases)
	fallbackMut.StreamFallbackCases = cloneContractCases(contracts.StreamFallbackCases)
	var relaxedCase RunCase
	foundRelaxed := false
	for _, c := range fallbackMut.Cases {
		if c.ID == "retained-relaxed-rid-suffix" {
			relaxedCase = c
			foundRelaxed = true
			break
		}
	}
	if !foundRelaxed {
		t.Fatal("missing retained-relaxed-rid-suffix in committed contracts")
	}
	relaxedCase.CutID = strings.TrimSuffix(relaxedCase.CutID, "/000") + "/001"
	fallbackMut.StreamFallbackCases = append(fallbackMut.StreamFallbackCases, relaxedCase)
	if err := ValidateContinuousCounterexampleBindings(fallbackMut, ledger); err == nil || !strings.Contains(err.Error(), "does not match ledger") {
		t.Fatalf("expected stream fallback counterexample cut substitution to be rejected, got err=%v", err)
	}

	// Duplicate ledger entries must also fail closed.
	dupLedger := ledger
	dupLedger.Entries = append(append([]powerlossoracle.CounterexampleLedgerEntry(nil), ledger.Entries...), ledger.Entries[0])
	if err := ValidateContinuousCounterexampleBindings(contracts, dupLedger); err == nil || !strings.Contains(err.Error(), "duplicates entry") {
		t.Fatalf("expected duplicate ledger entry to be rejected, got err=%v", err)
	}

	// Dropping a witness case (even when risk dimensions remain covered) must fail closed.
	dropped := contracts
	dropped.Cases = make([]RunCase, 0, len(contracts.Cases)-1)
	for _, c := range contracts.Cases {
		if c.ID == "grouped-dependency-failure-no-ack" {
			continue
		}
		dropped.Cases = append(dropped.Cases, c)
	}
	if err := ValidateContinuousWitnessRoster(dropped); err == nil || !strings.Contains(err.Error(), "grouped-dependency-failure-no-ack") {
		t.Fatalf("expected dropped witness case to be rejected by roster check, got err=%v", err)
	}

	// Swapping IDs between retained-stale-build-base-retry-primary-capsule-v6
	// and clean-close-publication must fail closed on roster binding validation.
	swapped := contracts
	swapped.Cases = cloneContractCases(contracts.Cases)
	var capIdx, cleanIdx = -1, -1
	for i := range swapped.Cases {
		switch swapped.Cases[i].ID {
		case "retained-stale-build-base-retry-primary-capsule-v6":
			capIdx = i
		case "clean-close-publication":
			cleanIdx = i
		}
	}
	if capIdx < 0 || cleanIdx < 0 {
		t.Fatal("missing capsule or clean-close case in committed contracts")
	}
	swapped.Cases[capIdx].ID, swapped.Cases[cleanIdx].ID = swapped.Cases[cleanIdx].ID, swapped.Cases[capIdx].ID
	if err := ValidateContinuousWitnessRoster(swapped); err == nil || !strings.Contains(err.Error(), "binding=") {
		t.Fatalf("expected swapped witness IDs to be rejected by roster binding check, got err=%v", err)
	}
}

func testWitnessContracts(plan RunPlan) WitnessContracts {
	required := make([]int, len(plan.PullRequests))
	for index, pr := range plan.PullRequests {
		required[index] = pr.Number
	}
	return WitnessContracts{
		SchemaVersion:        WitnessContractsSchemaVersion,
		Issue:                plan.Issue,
		RequiredPullRequests: required,
		Cases:                append([]RunCase(nil), plan.Cases...),
	}
}

func TestResolveWitnessContractsPhysicalPlatforms(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "..", "engine", "kv", "testdata", "power_loss_witness_contracts.json"))
	if err != nil {
		t.Fatal(err)
	}
	contracts, err := ParseWitnessContracts(data)
	if err != nil {
		t.Fatal(err)
	}
	before := mustJSON(t, contracts)
	fixed, err := ResolveWitnessContracts(contracts, true)
	if err != nil {
		t.Fatal(err)
	}
	stream, err := ResolveWitnessContracts(contracts, false)
	if err != nil {
		t.Fatal(err)
	}
	if mustJSON(t, contracts) != before || !reflect.DeepEqual(fixed.Cases, contracts.Cases) {
		t.Fatal("platform projection mutated the committed input or fixed cases")
	}
	if len(fixed.Cases) != len(stream.Cases) {
		t.Fatal("platform projection changed case count")
	}
	plan := testRunPlan()
	plan.Issue = contracts.Issue
	plan.PullRequests = nil
	for _, number := range contracts.RequiredPullRequests {
		plan.PullRequests = append(plan.PullRequests, PullRequest{Number: number})
	}
	plan.Cases = fixed.Cases
	if err = ValidateWitnessContracts(plan, fixed); err != nil {
		t.Fatal(err)
	}
	if err = ValidateWitnessContracts(plan, stream); err == nil || !strings.Contains(err.Error(), "not identical") {
		t.Fatalf("fixed plan accepted as stream: %v", err)
	}
	plan.Cases = stream.Cases
	if err = ValidateWitnessContracts(plan, stream); err != nil {
		t.Fatal(err)
	}
	if err = ValidateWitnessContracts(plan, fixed); err == nil || !strings.Contains(err.Error(), "not identical") {
		t.Fatalf("stream plan accepted as fixed: %v", err)
	}
	differences := 0
	for index, base := range fixed.Cases {
		if base.ID != stream.Cases[index].ID {
			t.Fatal("projection changed case order")
		}
		if !reflect.DeepEqual(base, stream.Cases[index]) {
			differences++
			switch base.ID {
			case "grouped-rotation-external-closure":
				if !strings.HasSuffix(base.CutID, "/003") || !strings.HasSuffix(stream.Cases[index].CutID, "/002") {
					t.Fatalf("unexpected physical projection: %s -> %s", base.CutID, stream.Cases[index].CutID)
				}
			case "empty-sync-rotated-wal":
				if !strings.HasSuffix(base.CutID, "/005") || !strings.HasSuffix(stream.Cases[index].CutID, "/001") {
					t.Fatalf("unexpected physical projection: %s -> %s", base.CutID, stream.Cases[index].CutID)
				}
			case "authoritative-resource-closure":
				if base.ExpectedRecovery.CommitSeq != 17 || stream.Cases[index].ExpectedRecovery.CommitSeq != 16 {
					t.Fatalf("unexpected authoritative-resource-closure projection: commit_seq %d -> %d", base.ExpectedRecovery.CommitSeq, stream.Cases[index].ExpectedRecovery.CommitSeq)
				}
			default:
				t.Fatalf("unexpected physical projection for %s: %s -> %s", base.ID, base.CutID, stream.Cases[index].CutID)
			}
		}
	}
	if differences != 3 {
		t.Fatalf("projected cases=%d want=3", differences)
	}
	// Verify APFS split projection (durable=stream, relaxed=fixed):
	// grouped-rotation-external-closure projects to /002, authoritative-resource-closure
	// projects to commit_seq=16, while empty-sync-rotated-wal stays /005.
	apfs, err := ResolveWitnessContractsForContainers(contracts, false, true)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range apfs.Cases {
		switch c.ID {
		case "grouped-rotation-external-closure":
			if !strings.HasSuffix(c.CutID, "/002") {
				t.Fatalf("APFS durable stream case cut=%q want suffix /002", c.CutID)
			}
		case "empty-sync-rotated-wal":
			if !strings.HasSuffix(c.CutID, "/005") {
				t.Fatalf("APFS relaxed fixed case cut=%q want suffix /005", c.CutID)
			}
		case "authoritative-resource-closure":
			if c.ExpectedRecovery.CommitSeq != 16 {
				t.Fatalf("APFS durable stream authoritative-resource-closure commit_seq=%d want 16", c.ExpectedRecovery.CommitSeq)
			}
		}
	}
	// Caller mutation of a projected plan cannot relabel the parsed contract.
	stream.Cases[0].ResourceShapes[0] = "wrong-risk"
	if mustJSON(t, contracts) != before {
		t.Fatal("projected plan aliases the original contract")
	}

	// Non-empty RequiredPullRequests slice is also cloned independently.
	withPRs := testWitnessContracts(testRunPlan())
	withPRsBefore := mustJSON(t, withPRs)
	projectedWithPRs, err := ResolveWitnessContracts(withPRs, false)
	if err != nil {
		t.Fatal(err)
	}
	projectedWithPRs.RequiredPullRequests[0] = 99999
	if mustJSON(t, withPRs) != withPRsBefore {
		t.Fatal("projected plan aliases RequiredPullRequests slice")
	}
}

func TestResolveWitnessContractsRejectsFallbackAuthorityChanges(t *testing.T) {
	base := testWitnessContracts(testRunPlan())
	fallback := base.Cases[0]
	fallback.CutID = fallback.CutID + "-stream"
	base.StreamFallbackCases = []RunCase{fallback}
	for name, mutate := range map[string]func(*WitnessContracts){
		"unknown": func(c *WitnessContracts) { c.StreamFallbackCases[0].ID = "unknown" },
		"duplicate": func(c *WitnessContracts) {
			c.StreamFallbackCases = append(c.StreamFallbackCases, c.StreamFallbackCases[0])
		},
		"duplicate-base": func(c *WitnessContracts) { c.Cases = append(c.Cases, c.Cases[0]) },
		"risk":           func(c *WitnessContracts) { c.StreamFallbackCases[0].ResourceShapes = []string{"wrong-risk"} },
		"test":           func(c *WitnessContracts) { c.StreamFallbackCases[0].TestName = "TestOther" },
		"profile":        func(c *WitnessContracts) { c.StreamFallbackCases[0].Profile = "other-profile" },
		"seed":           func(c *WitnessContracts) { c.StreamFallbackCases[0].Seed++ },
		"recovery":       func(c *WitnessContracts) { c.StreamFallbackCases[0].ExpectedRecovery.AppliedLSN++ },
		"state":          func(c *WitnessContracts) { c.StreamFallbackCases[0].State.DurableLSN = "other" },
		"boundary":       func(c *WitnessContracts) { c.StreamFallbackCases[0].StorageBoundaries = []string{"other"} },
		"empty":          func(c *WitnessContracts) { c.StreamFallbackCases[0].ExpectedDurableHorizon = "" },
	} {
		t.Run(name, func(t *testing.T) {
			c := base
			c.Cases = cloneContractCases(base.Cases)
			c.StreamFallbackCases = cloneContractCases(base.StreamFallbackCases)
			mutate(&c)
			for _, fixed := range []bool{true, false} {
				if _, err := ResolveWitnessContracts(c, fixed); err == nil {
					t.Fatalf("accepted invalid override with fixed=%t", fixed)
				}
			}
		})
	}
}

func TestValidateFrozenWALContainerRejectsMismatch(t *testing.T) {
	for _, tc := range []struct {
		expected, actual string
		reject           bool
	}{
		{"fixed", "fixed", false}, {"stream", "stream", false}, {"", "fixed", false},
		{"fixed", "stream", true}, {"stream", "fixed", true}, {"unknown", "fixed", true},
	} {
		if err := ValidateFrozenWALContainer(tc.expected, tc.actual); (err != nil) != tc.reject {
			t.Fatalf("frozen=%q actual=%q error=%v", tc.expected, tc.actual, err)
		}
	}
}
