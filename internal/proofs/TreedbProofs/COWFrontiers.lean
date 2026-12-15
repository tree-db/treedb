/-
  TreeDB COW Cached Cut Frontier Partial Order & Prefix Retirement Proofs
  =======================================================================
  Models `LogicalFrontiers`, `SealedPrefix`, `AcceptedCut.CompleteHandoff`,
  and `retire` loop (`internal/rootpublication/accepted_prefix.go`,
  `engine/caching/cow_accepted_prefix.go`, `docs/architecture.md` §2.6).
-/

import TreedbProofs.OracleJSON

namespace TreeDBProofs

/-! ## COW Cached Cut Frontier Partial Order & Prefix Retirement -/

/-- Two-coordinate sealed prefix matching `rootpublication.SealedPrefix`
    (`internal/rootpublication/accepted_prefix.go:94`). Logical sequence and
    canonical command LSN are distinct coordinates (e.g. root-neutral commands
    advance `canonicalLSN` without advancing `logicalSequence`, and a physical
    root seal may advance `S.canonicalLSN` without advancing `W`). -/
structure SealedPrefix where
  logicalSequence : Nat
  canonicalLSN    : Nat
  deriving DecidableEq, Repr

structure COWFrontiers where
  visibleLogicalSeq  : Nat          -- V
  visibleCommandLSN  : Nat          -- C
  stableWALCSN       : Nat          -- W (canonical WAL stable frontier)
  sealed             : SealedPrefix -- S = (S.logicalSequence, S.canonicalLSN)
  deriving DecidableEq, Repr

/-- Partial-order invariant matching `rootpublication.LogicalFrontiers`:
    - Sealed logical sequence never exceeds visible logical sequence (`S.logicalSequence ≤ V`).
    - Sealed canonical LSN never exceeds visible command coverage (`S.canonicalLSN ≤ C`).
    - Stable WAL frontier never exceeds visible command coverage (`W ≤ C`).
    Both `V = 1, C = 3` (root-neutral suffix) and `S.canonicalLSN = 1, W = 0`
    (physical seal without advancing W) satisfy `WellFormed`. -/
def COWFrontiers.WellFormed (f : COWFrontiers) : Prop :=
  f.sealed.logicalSequence ≤ f.visibleLogicalSeq ∧
  f.sealed.canonicalLSN ≤ f.visibleCommandLSN ∧
  f.stableWALCSN ≤ f.visibleCommandLSN

inductive COWTransition where
  | installAccepted (newV newC : Nat) -- advances V and/or C independently (incl. root-neutral)
  | advanceStableWAL (newW : Nat)     -- unclamped ObserveStableWAL update (requires caller precondition newW ≤ C)
  | sealPhysicalPrefix (s : SealedPrefix) (cutMatches custodyReleased : Bool)
      -- exact-endpoint receipt retirement: requires BOTH active-cut receipt match &
      -- custody release (modeling `accepted_prefix.go:1018-1047, 1106-1143`) AND
      -- coordinate monotonicity/bounds `f.sealed ≤ s ≤ (V, C)`.
  deriving DecidableEq, Repr

/-- Explicit caller ordering precondition for unclamped `ObserveStableWAL`:
    the runtime stores `newW` directly without clamping against `C`, relying on
    the caller ordering rule that WAL sync barriers only cover accepted commands
    already installed into `C` (`newW ≤ f.visibleCommandLSN`). -/
def COWTransition.ValidFor (f : COWFrontiers) : COWTransition → Prop
  | .installAccepted _ _ => True
  | .advanceStableWAL newW => newW ≤ f.visibleCommandLSN
  | .sealPhysicalPrefix _ _ _ => True

/-- Coordinate-bounds check for a candidate sealed endpoint `s`: monotonic on
    both coordinates (`f.sealed ≤ s`) and within visible frontiers (`s ≤ (V, C)`). -/
def sealEndpointInBounds (f : COWFrontiers) (s : SealedPrefix) : Bool :=
  decide (f.sealed.logicalSequence ≤ s.logicalSequence) &&
  decide (f.sealed.canonicalLSN ≤ s.canonicalLSN) &&
  decide (s.logicalSequence ≤ f.visibleLogicalSeq) &&
  decide (s.canonicalLSN ≤ f.visibleCommandLSN)

/-- Full receipt-retirement applicability predicate separating active-cut handoff
    and custody-release prerequisites (`cutMatches && custodyReleased`) from
    coordinate bounds (`sealEndpointInBounds f s`). Inapplicable receipts (e.g.
    wrong cut endpoint or uncompleted custody release) are rejected without
    advancing `S` and never synthesize a hybrid pair. -/
def sealReceiptApplicable (f : COWFrontiers) (s : SealedPrefix)
    (cutMatches custodyReleased : Bool) : Bool :=
  cutMatches && custodyReleased && sealEndpointInBounds f s

def stepCOWFrontiers (f : COWFrontiers) : COWTransition → COWFrontiers
  | .installAccepted newV newC =>
    { f with
      visibleLogicalSeq := max f.visibleLogicalSeq newV
      visibleCommandLSN := max f.visibleCommandLSN newC }
  | .advanceStableWAL newW =>
    { f with stableWALCSN := max f.stableWALCSN newW }
  | .sealPhysicalPrefix s cutMatches custodyReleased =>
    if sealReceiptApplicable f s cutMatches custodyReleased then
      { f with sealed := s }
    else
      f

/-- Every valid COW frontier transition (under the caller precondition
    `newW ≤ C` for unclamped `ObserveStableWAL`) preserves the two-coordinate
    partial order (`S.logicalSequence ≤ V`, `S.canonicalLSN ≤ C`, `W ≤ C`)
    without artificially coupling `V` to `C` or `S.canonicalLSN` to `W`. -/
theorem cow_frontier_hierarchy_preserved
    (f : COWFrontiers) (tr : COWTransition)
    (hWF : f.WellFormed)
    (hValid : tr.ValidFor f) :
    (stepCOWFrontiers f tr).WellFormed := by
  rcases hWF with ⟨hSV, hSC, hWC⟩
  cases tr with
  | installAccepted newV newC =>
    simp only [stepCOWFrontiers, COWFrontiers.WellFormed]
    exact ⟨Nat.le_trans hSV (Nat.le_max_left _ _),
           Nat.le_trans hSC (Nat.le_max_left _ _),
           Nat.le_trans hWC (Nat.le_max_left _ _)⟩
  | advanceStableWAL newW =>
    simp only [stepCOWFrontiers, COWFrontiers.WellFormed]
    simp only [COWTransition.ValidFor] at hValid
    exact ⟨hSV, hSC, Nat.max_le.mpr ⟨hWC, hValid⟩⟩
  | sealPhysicalPrefix s cutMatches custodyReleased =>
    simp only [stepCOWFrontiers]
    split
    · rename_i hApp
      simp only [sealReceiptApplicable, sealEndpointInBounds, Bool.and_eq_true, decide_eq_true_eq] at hApp
      rcases hApp with ⟨⟨_, _⟩, ⟨⟨⟨_, _⟩, hSV'⟩, hSC'⟩⟩
      exact ⟨hSV', hSC', hWC⟩
    · exact ⟨hSV, hSC, hWC⟩

/-- Exact-endpoint preservation: `sealPhysicalPrefix s cutMatches custodyReleased`
    either installs the exact accepted receipt `s` (only when active-cut match,
    custody release, and coordinate bounds all hold) or rejects it leaving
    `f.sealed` unchanged — never installing an unmatched cut or fabricating a
    hybrid coordinate pair. -/
theorem cow_seal_preserves_exact_endpoint
    (f : COWFrontiers) (s : SealedPrefix) (cutMatches custodyReleased : Bool) :
    (sealReceiptApplicable f s cutMatches custodyReleased = true →
      (stepCOWFrontiers f (.sealPhysicalPrefix s cutMatches custodyReleased)).sealed = s) ∧
    (sealReceiptApplicable f s cutMatches custodyReleased = false →
      (stepCOWFrontiers f (.sealPhysicalPrefix s cutMatches custodyReleased)).sealed = f.sealed) := by
  constructor
  · intro hApp; simp [stepCOWFrontiers, hApp]
  · intro hNotApp; simp [stepCOWFrontiers, hNotApp]

/-- Witness that root-neutral (`V = 1, C = 3`) and physical-seal-only
    (`S.canonicalLSN = 1, W = 0`) states are valid under `COWFrontiers.WellFormed`. -/
theorem cow_frontier_allows_root_neutral_and_physical_seal :
    ({ visibleLogicalSeq := 1, visibleCommandLSN := 3, stableWALCSN := 0,
       sealed := { logicalSequence := 1, canonicalLSN := 1 } } : COWFrontiers).WellFormed := by
  simp [COWFrontiers.WellFormed]

/-- Modeled prefix-retirement decision: an entry is eligible for retirement
    iff it is covered on BOTH coordinates (`e.logicalSequence ≤ S.logicalSequence`
    and `e.canonicalLSN ≤ S.canonicalLSN`). -/
def entryRetirable (f : COWFrontiers) (e : SealedPrefix) : Bool :=
  decide (e.logicalSequence ≤ f.sealed.logicalSequence) &&
  decide (e.canonicalLSN ≤ f.sealed.canonicalLSN)

/-- Modeled retirement transition retaining every non-retirable entry in the
    accepted-prefix queue. -/
def retireSealedEntries (f : COWFrontiers) (entries : List SealedPrefix) : List SealedPrefix :=
  entries.filter (fun e => !entryRetirable f e)

/-- Prefix-retirement no-data-loss theorem: `retireSealedEntries` retains every
    entry in `entries` that lies strictly beyond `f.sealed` on either coordinate
    (including every unsealed visible entry). -/
theorem cow_prefix_retire_no_data_loss
    (f : COWFrontiers) (entries : List SealedPrefix) (e : SealedPrefix)
    (hMem : e ∈ entries)
    (hUnsealed : f.sealed.logicalSequence < e.logicalSequence ∨ f.sealed.canonicalLSN < e.canonicalLSN) :
    e ∈ retireSealedEntries f entries := by
  unfold retireSealedEntries
  rw [List.mem_filter]
  refine ⟨hMem, ?_⟩
  unfold entryRetirable
  rcases hUnsealed with hGtSeq | hGtLSN
  · have hF : decide (e.logicalSequence ≤ f.sealed.logicalSequence) = false :=
      decide_eq_false (Nat.not_le.mpr hGtSeq)
    simp [hF]
  · have hF : decide (e.canonicalLSN ≤ f.sealed.canonicalLSN) = false :=
      decide_eq_false (Nat.not_le.mpr hGtLSN)
    simp [hF]

def COWFrontiers.handleOracle (op : String) (_payload : OracleJSON.Json) : Except String OracleJSON.Json :=
  .error s!"unsupported cow_prefix op: {op}"

end TreeDBProofs

#print axioms TreeDBProofs.cow_frontier_hierarchy_preserved
#print axioms TreeDBProofs.cow_seal_preserves_exact_endpoint
#print axioms TreeDBProofs.cow_frontier_allows_root_neutral_and_physical_seal
#print axioms TreeDBProofs.cow_prefix_retire_no_data_loss
