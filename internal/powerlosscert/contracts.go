package powerlosscert

import (
	"fmt"
	"reflect"
	"slices"
	"strings"

	"treedb.dev/internal/powerlossoracle"
)

const WitnessContractsSchemaVersion = "treedb-power-loss-witness-contracts/v5"

// WitnessContracts is the committed binding between replay selectors and the
// risk dimensions they are allowed to own. Continuous v5 contracts omit legacy
// issue and PR provenance lists; exact-SHA plans that retain them continue to
// enforce issue/PR matching when present.
type WitnessContracts struct {
	SchemaVersion        string    `json:"schema_version"`
	Issue                int       `json:"issue,omitempty"`
	RequiredPullRequests []int     `json:"required_pull_requests,omitempty"`
	Cases                []RunCase `json:"cases"`
	StreamFallbackCases  []RunCase `json:"stream_fallback_cases,omitempty"`
}

// ResolveWitnessContracts projects the committed physical replay selectors for
// plan construction and exact-SHA execution. It never rewrites a supplied plan.
// Fallbacks may change only the cut address and its physical explanatory text;
// provenance, risk ownership, recovery state, order, and case count stay fixed.
// All overrides are validated even when fixed-WAL creation is supported.
func ResolveWitnessContracts(contracts WitnessContracts, fixedWAL bool) (WitnessContracts, error) {
	return ResolveWitnessContractsForContainers(contracts, fixedWAL, fixedWAL)
}

// ResolveWitnessContractsForContainers projects physical replay selectors when
// durable and relaxed command-WAL profiles select different container types
// (for example on macOS APFS, where command_wal_durable uses stream WAL while
// command_wal_relaxed uses fixed WAL via AllowFixedOnAPFS).
func ResolveWitnessContractsForContainers(contracts WitnessContracts, fixedDurableWAL, fixedRelaxedWAL bool) (WitnessContracts, error) {
	resolved := contracts
	resolved.RequiredPullRequests = slices.Clone(contracts.RequiredPullRequests)
	resolved.Cases = cloneContractCases(contracts.Cases)
	resolved.StreamFallbackCases = cloneContractCases(contracts.StreamFallbackCases)
	byID := make(map[string]int, len(contracts.Cases))
	for index, contract := range contracts.Cases {
		if _, exists := byID[contract.ID]; contract.ID == "" || exists {
			return WitnessContracts{}, fmt.Errorf("powerlosscert: committed witness contract has empty or duplicate id %q", contract.ID)
		}
		byID[contract.ID] = index
	}
	seen := make(map[string]bool, len(contracts.StreamFallbackCases))
	for _, fallback := range contracts.StreamFallbackCases {
		index, exists := byID[fallback.ID]
		if !exists || seen[fallback.ID] {
			return WitnessContracts{}, fmt.Errorf("powerlosscert: stream fallback has unknown or duplicate id %q", fallback.ID)
		}
		seen[fallback.ID] = true
		base := contracts.Cases[index]
		if fallback.CutID == "" || fallback.DependencyGraph == "" || fallback.ExpectedDurableHorizon == "" || fallback.ClaimBoundary == "" {
			return WitnessContracts{}, fmt.Errorf("powerlosscert: stream fallback %q has empty physical replay description", fallback.ID)
		}
		invariant := fallback
		invariant.CutID = base.CutID
		invariant.DependencyGraph = base.DependencyGraph
		invariant.ExpectedDurableHorizon = base.ExpectedDurableHorizon
		invariant.ClaimBoundary = base.ClaimBoundary
		if base.StateComparison == stateComparisonLogicalHorizon && fallback.StateComparison == stateComparisonLogicalHorizon {
			invariant.ExpectedRecovery.CommitSeq = base.ExpectedRecovery.CommitSeq
			invariant.State.RootMetaGeneration = base.State.RootMetaGeneration
			invariant.State.DurableLSN = base.State.DurableLSN
			invariant.State.CleanupPins = base.State.CleanupPins
		}
		if !reflect.DeepEqual(invariant, base) {
			return WitnessContracts{}, fmt.Errorf("powerlosscert: stream fallback %q changes coverage, provenance, or recovery authority", fallback.ID)
		}
		useFixed := fixedDurableWAL
		if base.Profile == "command_wal_relaxed" {
			useFixed = fixedRelaxedWAL
		}
		if !useFixed {
			resolved.Cases[index] = cloneContractCases([]RunCase{fallback})[0]
		}
	}
	return resolved, nil
}

func cloneContractCases(cases []RunCase) []RunCase {
	if cases == nil {
		return nil
	}
	cloned := slices.Clone(cases)
	for index := range cloned {
		cloned[index].ResourceShapes = slices.Clone(cases[index].ResourceShapes)
		cloned[index].StorageBoundaries = slices.Clone(cases[index].StorageBoundaries)
		cloned[index].FailureClasses = slices.Clone(cases[index].FailureClasses)
	}
	return cloned
}

func ParseWitnessContracts(data []byte) (WitnessContracts, error) {
	var contracts WitnessContracts
	if err := decodeStrict(data, &contracts); err != nil {
		return WitnessContracts{}, fmt.Errorf("powerlosscert: decode committed witness contracts: %w", err)
	}
	return contracts, nil
}

func ValidateWitnessContracts(plan RunPlan, contracts WitnessContracts) error {
	if contracts.SchemaVersion != WitnessContractsSchemaVersion {
		return fmt.Errorf("powerlosscert: witness contracts schema_version=%q want=%q", contracts.SchemaVersion, WitnessContractsSchemaVersion)
	}
	if contracts.Issue < 0 {
		return fmt.Errorf("powerlosscert: committed witness contracts have invalid issue %d", contracts.Issue)
	}
	if contracts.Issue > 0 && plan.Issue != contracts.Issue {
		return fmt.Errorf("powerlosscert: run plan issue=%d want committed certification issue=%d", plan.Issue, contracts.Issue)
	}
	if len(contracts.RequiredPullRequests) > 0 {
		seenPRs := make(map[int]bool, len(contracts.RequiredPullRequests))
		for index, number := range contracts.RequiredPullRequests {
			if number <= 0 || seenPRs[number] {
				return fmt.Errorf("powerlosscert: committed required pull request %d has invalid or duplicate number %d", index, number)
			}
			seenPRs[number] = true
		}
		if len(plan.PullRequests) != len(contracts.RequiredPullRequests) {
			return fmt.Errorf("powerlosscert: run plan pull-request provenance entries=%d want committed graph entries=%d", len(plan.PullRequests), len(contracts.RequiredPullRequests))
		}
		for index, number := range contracts.RequiredPullRequests {
			if plan.PullRequests[index].Number != number {
				return fmt.Errorf("powerlosscert: run plan pull-request provenance index %d has number=%d want committed graph PR=%d", index, plan.PullRequests[index].Number, number)
			}
		}
	}
	if len(contracts.Cases) != len(plan.Cases) {
		return fmt.Errorf("powerlosscert: run plan cases=%d want committed witness contracts=%d", len(plan.Cases), len(contracts.Cases))
	}
	seen := make(map[string]bool, len(contracts.Cases))
	for index, contract := range contracts.Cases {
		if contract.ID == "" || seen[contract.ID] {
			return fmt.Errorf("powerlosscert: committed witness contract %d has empty or duplicate id %q", index, contract.ID)
		}
		seen[contract.ID] = true
		if !reflect.DeepEqual(plan.Cases[index], contract) {
			return fmt.Errorf("powerlosscert: run plan case %d (%q) is not identical to the committed replay and risk-ownership contract", index, plan.Cases[index].ID)
		}
	}
	return nil
}

// ValidateContinuousContracts validates v5 continuous witness contracts against
// the frozen risk inventory without requiring legacy exact-SHA issue/PR lists.
// It checks schema version, ResolveWitnessContracts for both fixed and stream
// WAL platforms, every RunCase via validateRunCase, and 100% frozen risk
// inventory coverage (0 gaps across dimensions, retained counterexamples,
// negative controls, and required interactions).
func ValidateContinuousContracts(inventory RiskInventory, contracts WitnessContracts) error {
	if err := validateRiskInventory(inventory); err != nil {
		return err
	}
	if contracts.SchemaVersion != WitnessContractsSchemaVersion {
		return fmt.Errorf("powerlosscert: witness contracts schema_version=%q want=%q", contracts.SchemaVersion, WitnessContractsSchemaVersion)
	}
	if contracts.Issue < 0 {
		return fmt.Errorf("powerlosscert: committed witness contracts have invalid issue %d", contracts.Issue)
	}
	seenPRs := make(map[int]bool, len(contracts.RequiredPullRequests))
	for index, number := range contracts.RequiredPullRequests {
		if number <= 0 || seenPRs[number] {
			return fmt.Errorf("powerlosscert: committed required pull request %d has invalid or duplicate number %d", index, number)
		}
		seenPRs[number] = true
	}
	if len(contracts.Cases) == 0 {
		return fmt.Errorf("powerlosscert: continuous witness contracts have no cases")
	}
	for _, pair := range [][2]bool{{true, true}, {false, false}, {false, true}} {
		resolved, err := ResolveWitnessContractsForContainers(contracts, pair[0], pair[1])
		if err != nil {
			return err
		}
		seenCases := make(map[string]bool, len(resolved.Cases))
		coverageManifest := ChildManifest{Witnesses: make([]Witness, 0, len(resolved.Cases))}
		for _, runCase := range resolved.Cases {
			if seenCases[runCase.ID] {
				return fmt.Errorf("powerlosscert: continuous witness contracts duplicate case id %q", runCase.ID)
			}
			seenCases[runCase.ID] = true
			if err := validateRunCase(inventory, runCase); err != nil {
				return err
			}
			coverageManifest.Witnesses = append(coverageManifest.Witnesses, Witness{
				ID:                runCase.ID,
				EvidenceTier:      EvidenceTierModeledCrash,
				Profile:           runCase.Profile,
				Acknowledgement:   runCase.Acknowledgement,
				ResourceShapes:    runCase.ResourceShapes,
				StorageBoundaries: runCase.StorageBoundaries,
				WritebackVariant:  runCase.WritebackVariant,
				FailureClasses:    runCase.FailureClasses,
				CounterexampleID:  runCase.CounterexampleID,
				NegativeControlID: runCase.NegativeControlID,
			})
		}
		coverage, err := BuildCoverageReport(inventory, []ChildManifest{coverageManifest})
		if err != nil {
			return err
		}
		if !coverage.Complete {
			return fmt.Errorf("powerlosscert: continuous witness contracts have incomplete frozen risk coverage: %s", strings.Join(coverage.Gaps, ", "))
		}
	}
	return nil
}

// ContinuousRequiredCaseIDs is the code-owned canonical roster of all 29
// modeled power-loss witnesses required in committed v5 continuous contracts.
// Silently removing any witness (even one whose risk dimensions are also
// covered by another witness) fails closed.
var ContinuousRequiredCaseIDs = []string{
	"durable-ordinary-ack",
	"explicit-sync-forced-pointers",
	"empty-sync-rotated-wal",
	"clean-close-publication",
	"retryable-pre-meta",
	"poisoned-post-meta",
	"durable-prefix-rid-hole",
	"maintenance-unlink",
	"wal-cleanup-unlink",
	"older-live-page-reuse",
	"authoritative-resource-closure",
	"retained-new-meta-index",
	"retained-new-meta-vlog",
	"retained-new-meta-outer",
	"retained-new-file-data-only",
	"new-file-name-only-control",
	"retained-torn-meta",
	"retained-relaxed-rid-suffix",
	"retained-chunked-root",
	"full-dirty-open-recovery",
	"grouped-multi-waiter-ack",
	"grouped-dependency-failure-no-ack",
	"grouped-ambiguous-failure-no-ack",
	"grouped-dependency-failure-dirty-atomic",
	"grouped-ambiguous-failure-dirty-atomic",
	"grouped-rotation-external-closure",
	"grouped-low-traffic-lifecycle",
	"retained-stale-build-base-retry-saved-primary-v5",
	"retained-stale-build-base-retry-primary-capsule-v6",
}

// ValidateContinuousWitnessRoster verifies that every code-owned witness in
// ContinuousRequiredCaseIDs is present in contracts.Cases.
func ValidateContinuousWitnessRoster(contracts WitnessContracts) error {
	present := make(map[string]bool, len(contracts.Cases))
	for _, c := range contracts.Cases {
		present[c.ID] = true
	}
	var missing []string
	for _, id := range ContinuousRequiredCaseIDs {
		if !present[id] {
			missing = append(missing, id)
		}
	}
	if len(missing) > 0 {
		return fmt.Errorf("powerlosscert: continuous witness contracts omit required roster cases: %s", strings.Join(missing, ", "))
	}
	return nil
}

// approvedAlternativeCounterexampleWitnesses lists retained counterexamples
// whose continuous certification contract runs a public-reopen wrapper in
// ./engine/kv while still executing the exact ledger CutID, VariantID, and Seed.
var approvedAlternativeCounterexampleWitnesses = map[string]struct {
	Package  string
	TestName string
}{
	"older-meta-live-page-reused": {
		Package:  "./engine/kv",
		TestName: "TestPowerLossCertificationRecoverablePageReusePublicReopen",
	},
}

// ValidateContinuousCounterexampleBindings verifies that every retained
// counterexample claimed by contracts executes the exact replay selector
// (CutID, VariantID, Seed) and owning (Package, TestName) recorded in the
// committed counterexample ledger (or an explicitly approved public-reopen
// certification wrapper).
func ValidateContinuousCounterexampleBindings(contracts WitnessContracts, ledger powerlossoracle.CounterexampleLedger) error {
	if err := powerlossoracle.ValidateCounterexampleWitnessRegistry(ledger); err != nil {
		return fmt.Errorf("powerlosscert: counterexample ledger registry: %w", err)
	}
	ledgerByID := make(map[string]powerlossoracle.CounterexampleLedgerEntry, len(ledger.Entries))
	for _, entry := range ledger.Entries {
		if _, dup := ledgerByID[entry.ID]; dup {
			return fmt.Errorf("powerlosscert: counterexample ledger duplicates entry %q", entry.ID)
		}
		ledgerByID[entry.ID] = entry
	}
	for _, pair := range [][2]bool{{true, true}, {false, false}, {false, true}} {
		resolved, err := ResolveWitnessContractsForContainers(contracts, pair[0], pair[1])
		if err != nil {
			return err
		}
		if err := validateCaseCounterexampleBindings(resolved.Cases, ledgerByID); err != nil {
			return err
		}
	}
	return nil
}

func validateCaseCounterexampleBindings(cases []RunCase, ledgerByID map[string]powerlossoracle.CounterexampleLedgerEntry) error {
	claimed := make(map[string]string)
	for _, runCase := range cases {
		if runCase.CounterexampleID == "" {
			continue
		}
		if prev, dup := claimed[runCase.CounterexampleID]; dup {
			return fmt.Errorf("powerlosscert: counterexample %q is claimed by both %q and %q", runCase.CounterexampleID, prev, runCase.ID)
		}
		claimed[runCase.CounterexampleID] = runCase.ID
		entry, ok := ledgerByID[runCase.CounterexampleID]
		if !ok {
			return fmt.Errorf("powerlosscert: case %q claims unknown counterexample %q absent from ledger", runCase.ID, runCase.CounterexampleID)
		}
		if runCase.CutID != entry.Replay.CutID || runCase.VariantID != entry.Replay.VariantID || runCase.Seed != entry.Replay.Seed {
			return fmt.Errorf("powerlosscert: case %q counterexample %q replay=(%q,%q,%d) does not match ledger=(%q,%q,%d)",
				runCase.ID, runCase.CounterexampleID,
				runCase.CutID, runCase.VariantID, runCase.Seed,
				entry.Replay.CutID, entry.Replay.VariantID, entry.Replay.Seed)
		}
		pkgMatches := runCase.Package == entry.Replay.Package && runCase.TestName == entry.Replay.TestName
		if !pkgMatches {
			alt, approved := approvedAlternativeCounterexampleWitnesses[runCase.CounterexampleID]
			if !approved || runCase.Package != alt.Package || runCase.TestName != alt.TestName {
				return fmt.Errorf("powerlosscert: case %q counterexample %q witness=(%s,%s) does not match ledger=(%s,%s)",
					runCase.ID, runCase.CounterexampleID,
					runCase.Package, runCase.TestName,
					entry.Replay.Package, entry.Replay.TestName)
			}
		}
	}
	return nil
}

// ValidateFrozenWALContainer rejects a child medium mismatch before comparing
// physical selectors. Empty expectations are ordinary non-certification tests;
// a frozen runner expectation can never be rebound after observing the child.
func ValidateFrozenWALContainer(expected, actual string) error {
	if expected == "" {
		return nil
	}
	if (expected != "fixed" && expected != "stream") || actual != expected {
		return fmt.Errorf("powerlosscert: actual WAL container %q differs from frozen runner-preflight container %q", actual, expected)
	}
	return nil
}
