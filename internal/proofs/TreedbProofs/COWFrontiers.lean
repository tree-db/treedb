/-
  TreeDB COW Cached Cut Frontier Partial Order & Prefix Retirement Proofs
  =======================================================================
  Models `LogicalFrontiers`, `SealedPrefix`, `AcceptedCut.CompleteHandoff`,
  and `retire` loop (`internal/rootpublication/accepted_prefix.go`,
  `engine/caching/cow_accepted_prefix.go`, `docs/architecture.md` §2.6).

  Also provides the multi-step executable `AcceptedPrefixModel` state machine
  for `rootpublication.Coordinator` with 5 multi-step trace safety theorems
  and the `"cow_prefix"` / `"run_trace"` Lean NDJSON oracle handler.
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

/-! ## Multi-Step Executable Accepted-Prefix State Machine (`rootpublication.Coordinator`) -/

inductive AcceptedErr where
  | ok
  | capacity
  | receipt
  | closed
  | poison
  deriving DecidableEq, Repr

def AcceptedErr.toStr : AcceptedErr → String
  | .ok => "ok"
  | .capacity => "capacity"
  | .receipt => "receipt"
  | .closed => "closed"
  | .poison => "poison"

structure AcceptedEntry where
  nonce             : Nat := 0
  reserved          : Bool := false
  ordered           : Bool := false
  maintenance       : Bool := false
  rootNeutral       : Bool := false
  custodyId         : Nat := 0
  releaseFail       : Bool := false
  logicalSeq        : Nat := 0
  firstCanonicalLSN : Nat := 0
  canonicalLSN      : Nat := 0
  assigned          : Bool := false
  uncertain         : Bool := false
  installed         : Bool := false
  walCompleted      : Bool := false
  walStable         : Bool := false
  sealed            : Bool := false
  sealSeq           : Nat := 0
  handedOff         : Bool := false
  boundary          : Bool := false
  released          : Bool := false
  releaseFailed     : Bool := false
  deriving DecidableEq, Repr

structure ActiveCutInfo where
  nonce   : Nat
  start   : Nat
  count   : Nat
  through : SealedPrefix
  deriving DecidableEq, Repr

structure AcceptedPrefixModel where
  capacity          : Nat
  entries           : List AcceptedEntry
  order             : List Nat
  free              : List Nat
  nonce             : Nat := 0
  maintenanceUsed   : Bool := false
  frontiers         : COWFrontiers
  poison            : Option AcceptedErr := none
  closed            : Bool := false
  closeDone         : Bool := false
  closeErr          : Option AcceptedErr := none
  cutNonce          : Nat := 0
  activeCut         : Option ActiveCutInfo := none
  releasedCustodies : List Nat := []
  retiredLog        : List AcceptedEntry := []
  deriving DecidableEq, Repr

inductive AcceptedOp where
  | reserve (maintenance : Bool)
  | cancel (ticketNonce : Nat)
  | recordAssigned (ticketNonce firstLSN lastLSN : Nat) (appendErr stable : Bool)
  | install (ticketNonce seq : Nat) (rootNeutral : Bool) (custodyId : Nat) (releaseFail : Bool)
  | observeStableWAL (lsn : Nat)
  | captureCut (throughV throughC : Nat)
  | completeHandoff (cutNonce sealSeq : Nat) (alreadySealed : Bool)
      (receiptThroughSeq receiptThroughLSN : Option Nat := none)
  | abandonCut (cutNonce : Nat)
  | observePhysicalSeal (sealSeq : Nat)
  | drainSealed
  | close
  deriving DecidableEq, Repr

structure AcceptedStepResult where
  state    : AcceptedPrefixModel
  err      : AcceptedErr
  released : List Nat
  deriving DecidableEq, Repr

def initAcceptedPrefixModel (capacity : Nat) (initial : COWFrontiers) : AcceptedPrefixModel :=
  { capacity := capacity
    entries := List.replicate (capacity + 1) ({} : AcceptedEntry)
    order := []
    free := (List.range capacity).reverse
    frontiers := initial }

private def getEntry (entries : List AcceptedEntry) (slot : Nat) : AcceptedEntry :=
  entries.getD slot ({} : AcceptedEntry)

private def setEntry (entries : List AcceptedEntry) (slot : Nat) (e : AcceptedEntry) : List AcceptedEntry :=
  entries.set slot e

private def findTicketSlotAux (nonce idx : Nat) : List AcceptedEntry → Option (Nat × AcceptedEntry)
  | [] => none
  | e :: rest =>
    if e.reserved && e.nonce == nonce then some (idx, e)
    else findTicketSlotAux nonce (idx + 1) rest

private def findTicketSlot (entries : List AcceptedEntry) (nonce : Nat) : Option (Nat × AcceptedEntry) :=
  findTicketSlotAux nonce 0 entries

private def recycleSlot (s : AcceptedPrefixModel) (slot : Nat) (e : AcceptedEntry) : AcceptedPrefixModel :=
  let entries' := setEntry s.entries slot ({} : AcceptedEntry)
  if e.maintenance then
    { s with entries := entries', maintenanceUsed := false }
  else
    { s with entries := entries', free := slot :: s.free }

private def orderEntry (s : AcceptedPrefixModel) (slot : Nat) (e : AcceptedEntry) :
    (AcceptedPrefixModel × AcceptedEntry) :=
  if e.ordered then
    (s, e)
  else
    let e' := { e with ordered := true }
    ({ s with entries := setEntry s.entries slot e', order := s.order ++ [slot] }, e')

private def isRootCoverageEntry (e : AcceptedEntry) : Bool :=
  e.installed && !e.uncertain && !e.sealed &&
  !e.maintenance && !e.boundary && !e.handedOff && !e.released && !e.releaseFailed &&
  !e.rootNeutral && e.custodyId == 0

private def activeCutBlocksCoalesce (cut : Option ActiveCutInfo) (idx : Nat) : Bool :=
  match cut with
  | some c => idx < c.count
  | none => false

private def coalesceCoveredTail (s : AcceptedPrefixModel) (slot : Nat) (e : AcceptedEntry) :
    AcceptedPrefixModel :=
  let n := s.order.length
  if n < 2 || s.order.getD (n - 1) 0 != slot || !isRootCoverageEntry e then
    s
  else
    let prevSlot := s.order.getD (n - 2) 0
    let prev := getEntry s.entries prevSlot
    let cutBlocks := activeCutBlocksCoalesce s.activeCut (n - 2)
    if !isRootCoverageEntry prev || ((prev.canonicalLSN == 0) != (e.canonicalLSN == 0)) || cutBlocks then
      s
    else
      let prev' : AcceptedEntry := {
        prev with
        rootNeutral := e.rootNeutral
        custodyId := e.custodyId
        releaseFail := e.releaseFail
        logicalSeq := e.logicalSeq
        canonicalLSN := e.canonicalLSN
        assigned := e.assigned
        uncertain := e.uncertain
        installed := e.installed
        walCompleted := e.walCompleted
        walStable := e.walStable
        sealed := e.sealed
      }
      let s' := { s with
        entries := setEntry s.entries prevSlot prev'
        order := s.order.dropLast }
      recycleSlot s' slot e

private def scanCutPrefix (entries : List AcceptedEntry) (through : SealedPrefix) :
    List Nat → Nat → Nat → SealedPrefix → Option (Nat × Nat × SealedPrefix)
  | [], count, start, reached => some (count, start, reached)
  | slot :: rest, count, start, reached =>
    let e := getEntry entries slot
    if e.logicalSeq > through.logicalSequence || e.canonicalLSN > through.canonicalLSN then
      some (count, start, reached)
    else if !e.installed || e.uncertain then
      none
    else
      let reached' : SealedPrefix := {
        logicalSequence := e.logicalSeq
        canonicalLSN := if e.canonicalLSN != 0 then e.canonicalLSN else reached.canonicalLSN
      }
      let start' := if e.handedOff && start == count then count + 1 else start
      scanCutPrefix entries through rest (count + 1) start' reached'

private def handoffSlice (order : List Nat) (sealSeq : Nat) (idx : Nat) :
    Nat → List AcceptedEntry → Option (List AcceptedEntry)
  | 0, entries => some entries
  | rem + 1, entries =>
    match order[idx]? with
    | none => none
    | some slot =>
      let e := getEntry entries slot
      if e.handedOff || !e.installed then
        none
      else
        let e' := { e with sealSeq := sealSeq, handedOff := true }
        handoffSlice order sealSeq (idx + 1) rem (setEntry entries slot e')

private def markEntrySealed (sealSeq : Nat) (e : AcceptedEntry) : AcceptedEntry :=
  if e.handedOff && e.sealSeq ≤ sealSeq then
    { e with sealed := true }
  else
    e

/-- Single O(capacity) linear sweep marking handed-off entries with
    `e.sealSeq ≤ sealSeq` as sealed (avoiding O(capacity²) per-slot `List.getD`
    + `List.set` walks). Skips sweeping when `order` is empty (matching Go's
    `for i := 0; i < p.count; i++` so post-close retained entries stay intact). -/
private def observePhysicalSealEntries (order : List Nat) (sealSeq : Nat)
    (entries : List AcceptedEntry) : List AcceptedEntry :=
  if order.isEmpty then
    entries
  else
    entries.map (markEntrySealed sealSeq)

private def drainLoopAux : Nat → AcceptedPrefixModel → List Nat →
    (AcceptedPrefixModel × AcceptedErr × List Nat)
  | 0, s, relAcc => (s, .ok, relAcc)
  | fuel + 1, s, relAcc =>
    match s.poison with
    | some perr => (s, perr, relAcc)
    | none =>
      if s.closed || s.activeCut.isSome then
        (s, .ok, relAcc)
      else
        match s.order with
        | [] => (s, .ok, relAcc)
        | slot :: rest =>
          let e := getEntry s.entries slot
          if !e.reserved || e.released || !e.handedOff || !e.sealed then
            (s, .ok, relAcc)
          else
            let relAcc' := if e.custodyId != 0 then relAcc ++ [e.custodyId] else relAcc
            let sRel := { s with
              releasedCustodies :=
                if e.custodyId != 0 then s.releasedCustodies ++ [e.custodyId]
                else s.releasedCustodies }
            if e.custodyId != 0 && e.releaseFail then
              let e' := { e with released := true, releaseFailed := true }
              let s' := { sRel with
                entries := setEntry sRel.entries slot e'
                poison := some .poison }
              (s', .poison, relAcc')
            else
              let newS : SealedPrefix := {
                logicalSequence := e.logicalSeq
                canonicalLSN :=
                  if e.canonicalLSN != 0 then e.canonicalLSN
                  else sRel.frontiers.sealed.canonicalLSN
              }
              let sRec := recycleSlot { sRel with
                frontiers := { sRel.frontiers with sealed := newS }
                order := rest
                retiredLog := sRel.retiredLog ++ [e] } slot e
              drainLoopAux fuel sRec relAcc'

private def drainSealedState (s : AcceptedPrefixModel) : AcceptedStepResult :=
  let res := drainLoopAux (s.order.length + 1) s []
  { state := res.1, err := res.2.1, released := res.2.2 }

private def closeEntriesAux (idx : Nat) :
    Nat → AcceptedPrefixModel → Option AcceptedErr → List Nat →
    (AcceptedPrefixModel × Option AcceptedErr × List Nat)
  | 0, s, origErr, relAcc => (s, origErr, relAcc)
  | rem + 1, s, origErr, relAcc =>
    let e := getEntry s.entries idx
    if !e.reserved || e.released then
      closeEntriesAux (idx + 1) rem s origErr relAcc
    else if e.custodyId == 0 then
      let s' := if !e.assigned && !e.installed then recycleSlot s idx e else s
      closeEntriesAux (idx + 1) rem s' origErr relAcc
    else
      let relAcc' := relAcc ++ [e.custodyId]
      let sRel := { s with releasedCustodies := s.releasedCustodies ++ [e.custodyId] }
      if e.releaseFail then
        let e' := { e with released := true, releaseFailed := true }
        let s' := { sRel with
          entries := setEntry sRel.entries idx e'
          poison := match sRel.poison with | some p => some p | none => some .poison }
        closeEntriesAux (idx + 1) rem s' (some .poison) relAcc'
      else
        let e' := { e with released := true, custodyId := 0, releaseFail := false, rootNeutral := false }
        let s' := { sRel with entries := setEntry sRel.entries idx e' }
        closeEntriesAux (idx + 1) rem s' origErr relAcc'

def stepAcceptedPrefix (s : AcceptedPrefixModel) : AcceptedOp → AcceptedStepResult
  | .reserve maintenance =>
    match s.poison with
    | some perr => { state := s, err := perr, released := [] }
    | none =>
      if s.closed || s.entries.isEmpty then
        { state := s, err := .receipt, released := [] }
      else if maintenance then
        if s.maintenanceUsed then
          { state := s, err := .capacity, released := [] }
        else
          let slot := s.entries.length - 1
          let nonce' := s.nonce + 1
          let e : AcceptedEntry := { nonce := nonce', reserved := true, maintenance := true }
          let s' := { s with
            nonce := nonce'
            maintenanceUsed := true
            entries := setEntry s.entries slot e }
          { state := s', err := .ok, released := [] }
      else
        match s.free with
        | [] => { state := s, err := .capacity, released := [] }
        | slot :: rest =>
          let nonce' := s.nonce + 1
          let e : AcceptedEntry := { nonce := nonce', reserved := true, maintenance := false }
          let s' := { s with
            nonce := nonce'
            free := rest
            entries := setEntry s.entries slot e }
          { state := s', err := .ok, released := [] }

  | .cancel ticketNonce =>
    match findTicketSlot s.entries ticketNonce with
    | none => { state := s, err := .receipt, released := [] }
    | some (slot, e) =>
      if e.assigned || e.installed then
        { state := s, err := .receipt, released := [] }
      else
        { state := recycleSlot s slot e, err := .ok, released := [] }

  | .recordAssigned ticketNonce firstLSN lastLSN appendErr stable =>
    match findTicketSlot s.entries ticketNonce with
    | none => { state := s, err := .receipt, released := [] }
    | some (slot, e) =>
      if e.assigned || e.installed || ((firstLSN == 0) != (lastLSN == 0)) || firstLSN > lastLSN then
        { state := s, err := .receipt, released := [] }
      else
        let assigned := lastLSN != 0
        let uncertain := assigned && appendErr
        let walCompleted := assigned && !appendErr
        let walStable := walCompleted && stable
        let e1 := { e with
          firstCanonicalLSN := firstLSN
          canonicalLSN := lastLSN
          assigned := assigned
          uncertain := uncertain
          walCompleted := walCompleted
          walStable := walStable }
        let s1 := { s with entries := setEntry s.entries slot e1 }
        let s2 := if assigned then (orderEntry s1 slot e1).1 else s1
        let s3 :=
          if uncertain then
            match s2.poison with
            | some _ => s2
            | none => { s2 with poison := some .poison }
          else
            s2
        let retErr := match s3.poison with | some pe => pe | none => .ok
        { state := s3, err := retErr, released := [] }

  | .install ticketNonce seq rootNeutral custodyId releaseFail =>
    match s.poison with
    | some perr => { state := s, err := perr, released := [] }
    | none =>
      let found := findTicketSlot s.entries ticketNonce
      let invalid :=
        match found with
        | none => true
        | some (_, e) =>
          s.closed || e.installed ||
          (seq != s.frontiers.visibleLogicalSeq + 1 &&
            !((rootNeutral || e.maintenance) && seq == s.frontiers.visibleLogicalSeq)) ||
          e.uncertain ||
          (e.canonicalLSN != 0 &&
            (e.firstCanonicalLSN != s.frontiers.visibleCommandLSN + 1 ||
             e.firstCanonicalLSN > e.canonicalLSN))
      if invalid then
        let err := if s.closed then AcceptedErr.closed else AcceptedErr.receipt
        let s' :=
          match found with
          | some (_, e) =>
            if e.assigned then { s with poison := some err } else s
          | none => s
        { state := s', err := err, released := [] }
      else
        match found with
        | none => { state := s, err := .receipt, released := [] }
        | some (slot, e) =>
          let e1 := { e with
            rootNeutral := rootNeutral
            custodyId := custodyId
            releaseFail := custodyId != 0 && releaseFail
            logicalSeq := seq
            installed := true }
          let s1 := { s with entries := setEntry s.entries slot e1 }
          let ordRes := orderEntry s1 slot e1
          let s2 := ordRes.1
          let e2 := ordRes.2
          let newC :=
            if e2.canonicalLSN != 0 then e2.canonicalLSN
            else s2.frontiers.visibleCommandLSN
          let s3 := { s2 with
            frontiers := { s2.frontiers with
              visibleLogicalSeq := seq
              visibleCommandLSN := newC } }
          let s4 := coalesceCoveredTail s3 slot e2
          { state := s4, err := .ok, released := [] }

  | .observeStableWAL lsn =>
    let s' :=
      if lsn > s.frontiers.stableWALCSN then
        { s with frontiers := { s.frontiers with stableWALCSN := lsn } }
      else
        s
    { state := s', err := .ok, released := [] }

  | .captureCut throughV throughC =>
    match s.poison with
    | some perr => { state := s, err := perr, released := [] }
    | none =>
      if s.closed || s.activeCut.isSome ||
         throughV < s.frontiers.sealed.logicalSequence ||
         throughC < s.frontiers.sealed.canonicalLSN ||
         throughV > s.frontiers.visibleLogicalSeq ||
         throughC > s.frontiers.visibleCommandLSN then
        { state := s, err := .receipt, released := [] }
      else
        let through : SealedPrefix := { logicalSequence := throughV, canonicalLSN := throughC }
        match scanCutPrefix s.entries through s.order 0 0 s.frontiers.sealed with
        | none => { state := s, err := .receipt, released := [] }
        | some (count, start, reached) =>
          if reached != through then
            { state := s, err := .receipt, released := [] }
          else
            let cutNonce' := s.cutNonce + 1
            let entries' :=
              if count != 0 then
                let bSlot := s.order.getD (count - 1) 0
                let be := getEntry s.entries bSlot
                setEntry s.entries bSlot { be with boundary := true }
              else
                s.entries
            let cutInfo : ActiveCutInfo := {
              nonce := cutNonce'
              start := start
              count := count
              through := through
            }
            let s' := { s with
              entries := entries'
              cutNonce := cutNonce'
              activeCut := some cutInfo }
            { state := s', err := .ok, released := [] }

  | .completeHandoff cutNonce sealSeq alreadySealed receiptThroughSeq receiptThroughLSN =>
    if sealSeq == 0 then
      { state := s, err := .receipt, released := [] }
    else
      match s.activeCut with
      | none => { state := s, err := .receipt, released := [] }
      | some cut =>
        let expectedThrough : SealedPrefix := {
          logicalSequence := receiptThroughSeq.getD cut.through.logicalSequence
          canonicalLSN := receiptThroughLSN.getD cut.through.canonicalLSN
        }
        if cut.nonce != cutNonce || expectedThrough != cut.through then
          { state := s, err := .receipt, released := [] }
        else
          match handoffSlice s.order sealSeq cut.start (cut.count - cut.start) s.entries with
          | none => { state := s, err := .receipt, released := [] }
          | some entries1 =>
            let entries2 :=
              if alreadySealed then observePhysicalSealEntries s.order sealSeq entries1
              else entries1
            let s1 := { s with entries := entries2, activeCut := none }
            drainSealedState s1

  | .abandonCut cutNonce =>
    match s.activeCut with
    | none => { state := s, err := .receipt, released := [] }
    | some cut =>
      if cut.nonce != cutNonce then
        { state := s, err := .receipt, released := [] }
      else
        let s1 := { s with activeCut := none }
        drainSealedState s1

  | .observePhysicalSeal sealSeq =>
    let s' := { s with entries := observePhysicalSealEntries s.order sealSeq s.entries }
    { state := s', err := .ok, released := [] }

  | .drainSealed =>
    drainSealedState s

  | .close =>
    if s.closeDone then
      let retErr := match s.closeErr with | some e => e | none => .ok
      { state := s, err := retErr, released := [] }
    else
      let s0 := { s with closed := true, activeCut := none }
      let closeRes := closeEntriesAux 0 s0.entries.length s0 s0.poison []
      let s1 := closeRes.1
      let origErr := closeRes.2.1
      let rel := closeRes.2.2
      let anyFailed := s1.entries.any (fun e => e.releaseFailed)
      let s2 := { s1 with
        entries := if anyFailed then s1.entries else []
        order := []
        free := []
        closeErr := origErr
        closeDone := true }
      let retErr := match origErr with | some e => e | none => .ok
      { state := s2, err := retErr, released := rel }

def runAcceptedTrace (s0 : AcceptedPrefixModel) :
    List AcceptedOp → (AcceptedPrefixModel × List AcceptedStepResult)
  | [] => (s0, [])
  | op :: rest =>
    let res := stepAcceptedPrefix s0 op
    let (sFinal, tail) := runAcceptedTrace res.state rest
    (sFinal, res :: tail)

/-! ## Multi-Step Trace Safety Theorems -/

/-! ### Helper Lemmas -/

private theorem getEntry_mem_or_default (entries : List AcceptedEntry) (slot : Nat) :
    getEntry entries slot ∈ entries ∨ getEntry entries slot = ({} : AcceptedEntry) := by
  unfold getEntry List.getD
  cases h : entries[slot]? with
  | none => exact Or.inr rfl
  | some e => exact Or.inl (List.mem_of_getElem? h)

private theorem mem_setEntry {entries : List AcceptedEntry} {slot : Nat} {e x : AcceptedEntry}
    (hMem : x ∈ setEntry entries slot e) : x ∈ entries ∨ x = e := by
  unfold setEntry at hMem
  exact List.mem_or_eq_of_mem_set hMem

/-! ### Theorem 1: Never Retires Unsealed -/

private def RetiredOnlySealed (s : AcceptedPrefixModel) : Prop :=
  ∀ e ∈ s.retiredLog, e.handedOff = true ∧ e.sealed = true

private theorem recycleSlot_retiredLog (s : AcceptedPrefixModel) (slot : Nat) (e : AcceptedEntry) :
    (recycleSlot s slot e).retiredLog = s.retiredLog := by
  unfold recycleSlot; split <;> rfl

private theorem drainLoopAux_preserves_retiredOnlySealed :
    ∀ (fuel : Nat) (s : AcceptedPrefixModel) (relAcc : List Nat),
      RetiredOnlySealed s →
      RetiredOnlySealed (drainLoopAux fuel s relAcc).1
  | 0, _, _, h => h
  | fuel + 1, s, relAcc, h => by
    unfold drainLoopAux
    cases hP : s.poison with
    | some perr => exact h
    | none =>
      by_cases hStop : (s.closed || s.activeCut.isSome) = true
      · simp [hStop]; exact h
      · simp only [hStop, Bool.false_eq_true, ↓reduceIte]
        cases hOrd : s.order with
        | nil => exact h
        | cons slot rest =>
          simp only []
          by_cases hUnsealed : (!((getEntry s.entries slot).reserved) || (getEntry s.entries slot).released || !((getEntry s.entries slot).handedOff) || !((getEntry s.entries slot).sealed)) = true
          · simp [hUnsealed]; exact h
          · simp only [hUnsealed, Bool.false_eq_true, ↓reduceIte]
            have hHS : (getEntry s.entries slot).handedOff = true ∧ (getEntry s.entries slot).sealed = true := by
              cases h0 : (getEntry s.entries slot).reserved <;>
              cases h0b : (getEntry s.entries slot).released <;>
              cases h1 : (getEntry s.entries slot).handedOff <;>
              cases h2 : (getEntry s.entries slot).sealed <;>
                simp_all
            by_cases hFail : ((getEntry s.entries slot).custodyId != 0 && (getEntry s.entries slot).releaseFail) = true
            · simp [hFail]; exact h
            · simp only [hFail, Bool.false_eq_true, ↓reduceIte]
              apply drainLoopAux_preserves_retiredOnlySealed fuel
              intro e he
              rw [recycleSlot_retiredLog] at he
              simp only [List.mem_append, List.mem_singleton] at he
              rcases he with he | rfl
              · exact h e he
              · exact hHS

private theorem closeEntriesAux_retiredLog :
    ∀ (rem idx : Nat) (s : AcceptedPrefixModel) (origErr : Option AcceptedErr) (relAcc : List Nat),
      (closeEntriesAux idx rem s origErr relAcc).1.retiredLog = s.retiredLog
  | 0, _, _, _, _ => rfl
  | rem + 1, idx, s, origErr, relAcc => by
    simp only [closeEntriesAux]
    split
    · exact closeEntriesAux_retiredLog rem (idx + 1) s origErr relAcc
    · split
      · have h := closeEntriesAux_retiredLog rem (idx + 1)
          (if !(getEntry s.entries idx).assigned && !(getEntry s.entries idx).installed
           then recycleSlot s idx (getEntry s.entries idx) else s) origErr relAcc
        rw [h]; split <;> (try unfold recycleSlot; split <;> rfl) <;> rfl
      · split
        · exact closeEntriesAux_retiredLog rem (idx + 1) _ _ _
        · exact closeEntriesAux_retiredLog rem (idx + 1) _ _ _

private theorem orderEntry_retiredLog (s : AcceptedPrefixModel) (slot : Nat) (e : AcceptedEntry) :
    (orderEntry s slot e).1.retiredLog = s.retiredLog := by
  unfold orderEntry; split <;> rfl

private theorem coalesceCoveredTail_retiredLog (s : AcceptedPrefixModel) (slot : Nat) (e : AcceptedEntry) :
    (coalesceCoveredTail s slot e).retiredLog = s.retiredLog := by
  simp only [coalesceCoveredTail]
  split
  · rfl
  · split
    · rfl
    · exact recycleSlot_retiredLog _ _ _

private theorem stepAcceptedPrefix_preserves_retiredOnlySealed
    (s : AcceptedPrefixModel) (op : AcceptedOp) (h : RetiredOnlySealed s) :
    RetiredOnlySealed (stepAcceptedPrefix s op).state := by
  cases op with
  | reserve m =>
    simp only [stepAcceptedPrefix]
    cases s.poison with
    | some _ => exact h
    | none =>
      dsimp only
      split
      · exact h
      · split
        · split <;> exact h
        · cases s.free <;> exact h
  | cancel tn =>
    simp only [stepAcceptedPrefix]
    cases findTicketSlot s.entries tn with
    | none => exact h
    | some p =>
      dsimp only
      split
      · exact h
      · intro e he; rw [recycleSlot_retiredLog] at he; exact h e he
  | recordAssigned tn f l ae st =>
    simp only [stepAcceptedPrefix]
    cases findTicketSlot s.entries tn with
    | none => exact h
    | some p =>
      dsimp only
      split
      · exact h
      · intro e he
        apply h e
        dsimp only at he
        by_cases hL : (l != 0) = true
        · simp only [hL, ↓reduceIte] at he
          by_cases hUnc : ae = true
          · simp only [hUnc, Bool.true_and, ↓reduceIte] at he
            split at he
            · rw [orderEntry_retiredLog] at he; exact he
            · rw [orderEntry_retiredLog] at he; exact he
          · simp only [hUnc, Bool.true_and, Bool.false_eq_true, ↓reduceIte] at he
            rw [orderEntry_retiredLog] at he; exact he
        · simp only [hL, Bool.false_eq_true, Bool.false_and, ↓reduceIte] at he
          exact he
  | install tn seq rn cid rf =>
    simp only [stepAcceptedPrefix]
    cases s.poison with
    | some _ => exact h
    | none =>
      dsimp only
      cases findTicketSlot s.entries tn with
      | none => exact h
      | some p =>
        dsimp only
        split
        · split <;> exact h
        · intro e he
          dsimp only at he
          rw [coalesceCoveredTail_retiredLog] at he
          dsimp only at he
          rw [orderEntry_retiredLog] at he
          exact h e he
  | observeStableWAL lsn =>
    simp only [stepAcceptedPrefix]; split <;> exact h
  | captureCut tv tc =>
    simp only [stepAcceptedPrefix]
    cases s.poison with
    | some _ => exact h
    | none =>
      dsimp only
      split
      · exact h
      · cases scanCutPrefix s.entries _ s.order 0 0 s.frontiers.sealed with
        | none => exact h
        | some _ => dsimp only; split <;> exact h
  | completeHandoff cn ss asld _ _ =>
    simp only [stepAcceptedPrefix]
    split
    · exact h
    · cases s.activeCut with
      | none => exact h
      | some cut =>
        dsimp only
        split
        · exact h
        · cases handoffSlice s.order ss cut.start (cut.count - cut.start) s.entries with
          | none => exact h
          | some _ =>
            dsimp only [drainSealedState]
            exact drainLoopAux_preserves_retiredOnlySealed _ _ _ h
  | abandonCut cn =>
    simp only [stepAcceptedPrefix]
    cases s.activeCut with
    | none => exact h
    | some cut =>
      dsimp only
      split
      · exact h
      · dsimp only [drainSealedState]
        exact drainLoopAux_preserves_retiredOnlySealed _ _ _ h
  | observePhysicalSeal ss => exact h
  | drainSealed =>
    simp only [stepAcceptedPrefix, drainSealedState]
    exact drainLoopAux_preserves_retiredOnlySealed _ _ _ h
  | close =>
    simp only [stepAcceptedPrefix]
    split
    · exact h
    · intro e he
      dsimp only at he
      rw [closeEntriesAux_retiredLog] at he
      exact h e he

/-- Multi-step safety theorem 1: across any trace starting from an initialized
    `AcceptedPrefixModel`, every entry retired by `drainSealed` was both handed
    off and physically sealed (`e.handedOff = true ∧ e.sealed = true`). -/
theorem accepted_trace_never_retires_unsealed
    (cap : Nat) (initial : COWFrontiers) (ops : List AcceptedOp) :
    ∀ e ∈ (runAcceptedTrace (initAcceptedPrefixModel cap initial) ops).1.retiredLog,
      e.handedOff = true ∧ e.sealed = true := by
  suffices ∀ (s : AcceptedPrefixModel) (ops : List AcceptedOp),
      RetiredOnlySealed s → RetiredOnlySealed (runAcceptedTrace s ops).1 by
    exact this (initAcceptedPrefixModel cap initial) ops (fun _ h => by simp [initAcceptedPrefixModel] at h)
  intro s ops
  induction ops generalizing s with
  | nil => intro h; exact h
  | cons op rest ih =>
    intro h
    unfold runAcceptedTrace
    exact ih (stepAcceptedPrefix s op).state (stepAcceptedPrefix_preserves_retiredOnlySealed s op h)

/-! ### Theorem 2: Never Drains During Active Cut -/

/-- Multi-step safety theorem 2: at any reachable state where an active cut is
    held (`activeCut.isSome = true`), `drainSealed` is a strict no-op — it never
    advances `S`, never shrinks `order`, never mutates state, and never releases
    any custody. -/
theorem accepted_trace_never_drains_during_active_cut
    (s0 : AcceptedPrefixModel) (ops : List AcceptedOp)
    (hCut : (runAcceptedTrace s0 ops).1.activeCut.isSome = true) :
    let s := (runAcceptedTrace s0 ops).1
    let res := stepAcceptedPrefix s .drainSealed
    res.state = s ∧ res.released = [] ∧
    res.state.frontiers.sealed = s.frontiers.sealed ∧
    res.state.order = s.order := by
  dsimp only
  generalize (runAcceptedTrace s0 ops).1 = s at hCut ⊢
  simp only [stepAcceptedPrefix, drainSealedState, drainLoopAux]
  cases hP : s.poison with
  | some perr => simp
  | none => simp [hCut]

/-! ### Theorem 3: Poison Freezes Seal and Prevents Double Release -/

private theorem drainLoopAux_when_poisoned (fuel : Nat) (s : AcceptedPrefixModel) (relAcc : List Nat)
    (perr : AcceptedErr) (hP : s.poison = some perr) :
    drainLoopAux (fuel + 1) s relAcc = (s, perr, relAcc) := by
  unfold drainLoopAux
  simp [hP]

private theorem closeEntriesAux_preserves_poison_and_sealed :
    ∀ (rem idx : Nat) (s : AcceptedPrefixModel) (origErr : Option AcceptedErr) (relAcc : List Nat),
      s.poison.isSome = true →
      (closeEntriesAux idx rem s origErr relAcc).1.poison.isSome = true ∧
      (closeEntriesAux idx rem s origErr relAcc).1.frontiers.sealed = s.frontiers.sealed
  | 0, _, _, _, _, hP => ⟨hP, rfl⟩
  | rem + 1, idx, s, origErr, relAcc, hP => by
    simp only [closeEntriesAux]
    split
    · exact closeEntriesAux_preserves_poison_and_sealed rem (idx + 1) s origErr relAcc hP
    · split
      · have hRec : (if !(getEntry s.entries idx).assigned && !(getEntry s.entries idx).installed
            then recycleSlot s idx (getEntry s.entries idx) else s).poison.isSome = true ∧
            (if !(getEntry s.entries idx).assigned && !(getEntry s.entries idx).installed
            then recycleSlot s idx (getEntry s.entries idx) else s).frontiers.sealed = s.frontiers.sealed := by
          split
          · unfold recycleSlot; split <;> exact ⟨hP, rfl⟩
          · exact ⟨hP, rfl⟩
        have ih := closeEntriesAux_preserves_poison_and_sealed rem (idx + 1) _ origErr relAcc hRec.1
        exact ⟨ih.1, ih.2.trans hRec.2⟩
      · split
        · have hP' : (match s.poison with | some p => some p | none => some .poison).isSome = true := by
            cases h : s.poison <;> simp_all
          exact closeEntriesAux_preserves_poison_and_sealed rem (idx + 1) _ _ _ hP'
        · exact closeEntriesAux_preserves_poison_and_sealed rem (idx + 1) _ _ _ hP

private theorem recycleSlot_poison_sealed (s : AcceptedPrefixModel) (slot : Nat) (e : AcceptedEntry) :
    (recycleSlot s slot e).poison = s.poison ∧ (recycleSlot s slot e).frontiers = s.frontiers := by
  unfold recycleSlot; split <;> exact ⟨rfl, rfl⟩

private theorem orderEntry_poison_sealed (s : AcceptedPrefixModel) (slot : Nat) (e : AcceptedEntry) :
    (orderEntry s slot e).1.poison = s.poison ∧ (orderEntry s slot e).1.frontiers = s.frontiers := by
  unfold orderEntry; split <;> exact ⟨rfl, rfl⟩

private theorem stepAcceptedPrefix_when_poisoned (s : AcceptedPrefixModel) (op : AcceptedOp)
    (hP : s.poison.isSome = true) :
    (stepAcceptedPrefix s op).state.poison.isSome = true ∧
    (stepAcceptedPrefix s op).state.frontiers.sealed = s.frontiers.sealed := by
  obtain ⟨perr, hPeq⟩ := Option.isSome_iff_exists.mp hP
  cases op with
  | reserve _ => simp [stepAcceptedPrefix, hPeq]
  | cancel tn =>
    simp only [stepAcceptedPrefix]
    cases findTicketSlot s.entries tn with
    | none => exact ⟨hP, rfl⟩
    | some p =>
      dsimp only
      split
      · exact ⟨hP, rfl⟩
      · have hR := recycleSlot_poison_sealed s p.1 p.2
        exact ⟨by rw [hR.1]; exact hP, by rw [hR.2]⟩
  | recordAssigned tn f l ae st =>
    simp only [stepAcceptedPrefix]
    cases findTicketSlot s.entries tn with
    | none => exact ⟨hP, rfl⟩
    | some p =>
      dsimp only
      split
      · exact ⟨hP, rfl⟩
      · by_cases hL : (l != 0) = true
        · simp only [hL, ↓reduceIte]
          by_cases hUnc : ae = true
          · simp only [hUnc, Bool.true_and, ↓reduceIte]
            split
            · exact ⟨by rw [(orderEntry_poison_sealed _ _ _).1]; exact hP, by rw [(orderEntry_poison_sealed _ _ _).2]⟩
            · exact ⟨rfl, by rw [(orderEntry_poison_sealed _ _ _).2]⟩
          · simp only [hUnc, Bool.true_and, Bool.false_eq_true, ↓reduceIte]
            exact ⟨by rw [(orderEntry_poison_sealed _ _ _).1]; exact hP, by rw [(orderEntry_poison_sealed _ _ _).2]⟩
        · simp [hL, hP]
  | install _ _ _ _ _ => simp [stepAcceptedPrefix, hPeq]
  | observeStableWAL lsn =>
    simp only [stepAcceptedPrefix]; split <;> exact ⟨hP, rfl⟩
  | captureCut _ _ => simp [stepAcceptedPrefix, hPeq]
  | completeHandoff cn ss asld _ _ =>
    simp only [stepAcceptedPrefix]
    split
    · exact ⟨hP, rfl⟩
    · cases s.activeCut with
      | none => exact ⟨hP, rfl⟩
      | some cut =>
        dsimp only
        split
        · exact ⟨hP, rfl⟩
        · cases handoffSlice s.order ss cut.start (cut.count - cut.start) s.entries with
          | none => exact ⟨hP, rfl⟩
          | some ents1 =>
            dsimp only [drainSealedState]
            rw [drainLoopAux_when_poisoned _ _ _ perr (show ({ s with
              entries := if asld = true then observePhysicalSealEntries s.order ss ents1 else ents1
              activeCut := none }).poison = some perr from hPeq)]
            exact ⟨hP, rfl⟩
  | abandonCut cn =>
    simp only [stepAcceptedPrefix]
    cases s.activeCut with
    | none => exact ⟨hP, rfl⟩
    | some cut =>
      dsimp only
      split
      · exact ⟨hP, rfl⟩
      · dsimp only [drainSealedState]
        rw [drainLoopAux_when_poisoned _ _ _ perr (show ({ s with activeCut := none }).poison = some perr from hPeq)]
        exact ⟨hP, rfl⟩
  | observePhysicalSeal _ => exact ⟨hP, rfl⟩
  | drainSealed =>
    simp only [stepAcceptedPrefix, drainSealedState]
    rw [drainLoopAux_when_poisoned _ _ _ perr hPeq]
    exact ⟨hP, rfl⟩
  | close =>
    simp only [stepAcceptedPrefix]
    split
    · exact ⟨hP, rfl⟩
    · exact closeEntriesAux_preserves_poison_and_sealed _ _ _ _ _ hP

/-- Multi-step safety theorem 3: once poisoned (`s.poison.isSome = true`),
    poison is sticky across every subsequent trace `ops`, the sealed frontier `S`
    remains permanently frozen, and `drainSealed` never releases custody (preventing
    replay/double-release of a failed custody release). -/
theorem accepted_trace_poison_freezes_seal_and_prevents_double_release
    (s : AcceptedPrefixModel) (ops : List AcceptedOp)
    (hP : s.poison.isSome = true) :
    (runAcceptedTrace s ops).1.poison.isSome = true ∧
    (runAcceptedTrace s ops).1.frontiers.sealed = s.frontiers.sealed ∧
    (stepAcceptedPrefix (runAcceptedTrace s ops).1 .drainSealed).released = [] := by
  have hMain : ∀ (s : AcceptedPrefixModel) (ops : List AcceptedOp),
      s.poison.isSome = true →
      (runAcceptedTrace s ops).1.poison.isSome = true ∧
      (runAcceptedTrace s ops).1.frontiers.sealed = s.frontiers.sealed := by
    intro s ops
    induction ops generalizing s with
    | nil => intro hp; exact ⟨hp, rfl⟩
    | cons op rest ih =>
      intro hp
      unfold runAcceptedTrace
      have hStep := stepAcceptedPrefix_when_poisoned s op hp
      have hTail := ih (stepAcceptedPrefix s op).state hStep.1
      exact ⟨hTail.1, hTail.2.trans hStep.2⟩
  have hRes := hMain s ops hP
  refine ⟨hRes.1, hRes.2, ?_⟩
  obtain ⟨perr, hPeq⟩ := Option.isSome_iff_exists.mp hRes.1
  simp only [stepAcceptedPrefix, drainSealedState]
  rw [drainLoopAux_when_poisoned _ _ _ perr hPeq]

/-! ### Theorem 4: No Duplicate Custody Release -/

/-- Active unreleased custody predicate for a slot entry. -/
def ActiveCustody (e : AcceptedEntry) (cid : Nat) : Prop :=
  e.reserved = true ∧ e.released = false ∧ e.custodyId = cid ∧ cid ≠ 0

/-- Custody ownership uniqueness invariant:
    1. `releasedCustodies` has no duplicates.
    2. No active unreleased entry holds a custody ID already in `releasedCustodies`.
    3. Distinct slots never hold the same active unreleased custody ID.
    4. No reserved uninstalled entry holds a non-zero custody ID. -/
def CustodyInvariant (s : AcceptedPrefixModel) : Prop :=
  s.releasedCustodies.Nodup ∧
  (∀ i cid, ActiveCustody (getEntry s.entries i) cid → cid ∉ s.releasedCustodies) ∧
  (∀ i j cid, ActiveCustody (getEntry s.entries i) cid →
    ActiveCustody (getEntry s.entries j) cid → i = j) ∧
  (∀ e ∈ s.entries, e.installed = false → e.custodyId = 0)

/-- Freshness predicate for custody IDs supplied by `install` operations along a trace:
    each `install` with `custodyId ≠ 0` supplies a fresh ID not already released
    and not currently owned by any active entry. -/
def TraceFreshCustodies (s : AcceptedPrefixModel) : List AcceptedOp → Prop
  | [] => True
  | op :: rest =>
    (match op with
     | .install _ _ _ cid _ =>
       cid = 0 ∨ (cid ∉ s.releasedCustodies ∧ ∀ i, ¬ ActiveCustody (getEntry s.entries i) cid)
     | _ => True) ∧
    TraceFreshCustodies (stepAcceptedPrefix s op).state rest

private theorem getEntry_setEntry_eq (entries : List AcceptedEntry) (slot : Nat) (e : AcceptedEntry)
    (hLt : slot < entries.length) :
    getEntry (setEntry entries slot e) slot = e := by
  unfold getEntry setEntry List.getD
  simp [hLt]

private theorem getEntry_setEntry_ne (entries : List AcceptedEntry) (slot i : Nat) (e : AcceptedEntry)
    (hNe : i ≠ slot) :
    getEntry (setEntry entries slot e) i = getEntry entries i := by
  simp [getEntry, setEntry, List.getD, List.getElem?_set_ne (Ne.symm hNe)]

private theorem getEntry_setEntry_cases (entries : List AcceptedEntry) (slot i : Nat) (e : AcceptedEntry) :
    getEntry (setEntry entries slot e) i = getEntry entries i ∨
    (i = slot ∧ getEntry (setEntry entries slot e) i = e) := by
  by_cases hEq : i = slot
  · subst hEq
    by_cases hLt : i < entries.length
    · exact Or.inr ⟨rfl, getEntry_setEntry_eq entries i e hLt⟩
    · left
      unfold getEntry setEntry List.getD
      have h1 : entries[i]? = none := List.getElem?_eq_none (Nat.le_of_not_lt hLt)
      have h2 : (entries.set i e)[i]? = none := by
        apply List.getElem?_eq_none
        rw [List.length_set]
        exact Nat.le_of_not_lt hLt
      rw [h1, h2]
  · exact Or.inl (getEntry_setEntry_ne entries slot i e hEq)

private theorem not_activeCustody_default (cid : Nat) : ¬ ActiveCustody ({} : AcceptedEntry) cid := by
  intro ⟨hRes, _, _, _⟩
  exact Bool.false_ne_true hRes

private theorem activeCustody_slot_lt {entries : List AcceptedEntry} {i cid : Nat}
    (h : ActiveCustody (getEntry entries i) cid) : i < entries.length := by
  by_cases hLt : i < entries.length
  · exact hLt
  · exfalso
    have hDef : getEntry entries i = {} := by
      unfold getEntry List.getD
      rw [List.getElem?_eq_none (Nat.le_of_not_lt hLt)]
      rfl
    rw [hDef] at h
    exact not_activeCustody_default cid h

private theorem recycleSlot_preserves_custodyInv (s : AcceptedPrefixModel) (slot : Nat) (e : AcceptedEntry)
    (h : CustodyInvariant s) :
    CustodyInvariant (recycleSlot s slot e) := by
  rcases h with ⟨hNodup, hDisj, hUniq, hUninst⟩
  have hAux : ∀ (entries' : List AcceptedEntry),
      entries' = setEntry s.entries slot ({} : AcceptedEntry) →
      (∀ i cid, ActiveCustody (getEntry entries' i) cid → cid ∉ s.releasedCustodies) ∧
      (∀ i j cid, ActiveCustody (getEntry entries' i) cid →
        ActiveCustody (getEntry entries' j) cid → i = j) ∧
      (∀ x ∈ entries', x.installed = false → x.custodyId = 0) := by
    intro entries' hEq; subst hEq
    refine ⟨?_, ?_, ?_⟩
    · intro i cid hAct
      rcases getEntry_setEntry_cases s.entries slot i {} with hSame | ⟨_, hDef⟩
      · rw [hSame] at hAct; exact hDisj i cid hAct
      · rw [hDef] at hAct; exact absurd hAct (not_activeCustody_default cid)
    · intro i j cid hActI hActJ
      have hi : ActiveCustody (getEntry s.entries i) cid := by
        rcases getEntry_setEntry_cases s.entries slot i {} with hSame | ⟨_, hDef⟩
        · rw [hSame] at hActI; exact hActI
        · rw [hDef] at hActI; exact absurd hActI (not_activeCustody_default cid)
      have hj : ActiveCustody (getEntry s.entries j) cid := by
        rcases getEntry_setEntry_cases s.entries slot j {} with hSame | ⟨_, hDef⟩
        · rw [hSame] at hActJ; exact hActJ
        · rw [hDef] at hActJ; exact absurd hActJ (not_activeCustody_default cid)
      exact hUniq i j cid hi hj
    · intro x hx hUn
      rcases mem_setEntry hx with hOld | rfl
      · exact hUninst x hOld hUn
      · rfl
  unfold recycleSlot
  split
  · exact ⟨hNodup, hAux _ rfl⟩
  · exact ⟨hNodup, hAux _ rfl⟩

private theorem setEntry_same_custody_preserves_custodyInv
    (s : AcceptedPrefixModel) (slot : Nat) (e' : AcceptedEntry)
    (h : CustodyInvariant s)
    (hSameAct : ∀ cid, ActiveCustody e' cid → ActiveCustody (getEntry s.entries slot) cid)
    (hUninstNew : e'.installed = false → e'.custodyId = 0) :
    CustodyInvariant { s with entries := setEntry s.entries slot e' } := by
  rcases h with ⟨hNodup, hDisj, hUniq, hUninst⟩
  refine ⟨hNodup, ?_, ?_, ?_⟩
  · intro i cid hAct
    rcases getEntry_setEntry_cases s.entries slot i e' with hSame | ⟨rfl, hNew⟩
    · rw [hSame] at hAct; exact hDisj i cid hAct
    · rw [hNew] at hAct; exact hDisj i cid (hSameAct cid hAct)
  · intro i j cid hActI hActJ
    have hi : ActiveCustody (getEntry s.entries i) cid := by
      rcases getEntry_setEntry_cases s.entries slot i e' with hSame | ⟨rfl, hNew⟩
      · rw [hSame] at hActI; exact hActI
      · rw [hNew] at hActI; exact hSameAct cid hActI
    have hj : ActiveCustody (getEntry s.entries j) cid := by
      rcases getEntry_setEntry_cases s.entries slot j e' with hSame | ⟨rfl, hNew⟩
      · rw [hSame] at hActJ; exact hActJ
      · rw [hNew] at hActJ; exact hSameAct cid hActJ
    exact hUniq i j cid hi hj
  · intro x hx hUn
    rcases mem_setEntry hx with hOld | rfl
    · exact hUninst x hOld hUn
    · exact hUninstNew hUn

private theorem orderEntry_preserves_custodyInv (s : AcceptedPrefixModel) (slot : Nat) (e : AcceptedEntry)
    (he : e = getEntry s.entries slot) (h : CustodyInvariant s) :
    CustodyInvariant (orderEntry s slot e).1 := by
  unfold orderEntry
  split
  · exact h
  · subst he
    have hSame := setEntry_same_custody_preserves_custodyInv s slot { getEntry s.entries slot with ordered := true } h
      (fun _ hAct => hAct)
      (fun hUn => by
        dsimp only at hUn
        rcases getEntry_mem_or_default s.entries slot with hMem | hDef
        · exact h.2.2.2 (getEntry s.entries slot) hMem hUn
        · simp [hDef])
    exact hSame

private theorem handoffSlice_preserves_custodyInv :
    ∀ (rem idx : Nat) (order : List Nat) (sealSeq : Nat) (s : AcceptedPrefixModel)
      (entries' : List AcceptedEntry),
      CustodyInvariant s →
      handoffSlice order sealSeq idx rem s.entries = some entries' →
      CustodyInvariant { s with entries := entries' }
  | 0, _, _, _, s, entries', h, hEq => by
    unfold handoffSlice at hEq
    cases hEq
    exact h
  | rem + 1, idx, order, sealSeq, s, entries', h, hEq => by
    unfold handoffSlice at hEq
    cases hIdx : order[idx]? with
    | none => simp [hIdx] at hEq
    | some slot =>
      simp only [hIdx] at hEq
      split at hEq
      · simp at hEq
      · have hStep := setEntry_same_custody_preserves_custodyInv s slot
          { getEntry s.entries slot with sealSeq := sealSeq, handedOff := true } h
          (fun _ hAct => hAct)
          (fun hUn => by
            dsimp only at hUn
            rcases getEntry_mem_or_default s.entries slot with hMem | hDef
            · exact h.2.2.2 (getEntry s.entries slot) hMem hUn
            · simp [hDef])
        exact handoffSlice_preserves_custodyInv rem (idx + 1) order sealSeq
          { s with entries := setEntry s.entries slot _ } entries' hStep hEq

private theorem getEntry_map_markEntrySealed (sealSeq : Nat)
    (entries : List AcceptedEntry) (i : Nat) :
    getEntry (entries.map (markEntrySealed sealSeq)) i =
      markEntrySealed sealSeq (getEntry entries i) := by
  unfold getEntry List.getD
  simp only [List.getElem?_map]
  cases entries[i]? with
  | none => rfl
  | some e => rfl

private theorem activeCustody_markEntrySealed_iff (sealSeq : Nat)
    (e : AcceptedEntry) (cid : Nat) :
    ActiveCustody (markEntrySealed sealSeq e) cid ↔ ActiveCustody e cid := by
  unfold markEntrySealed ActiveCustody
  split <;> simp

private theorem markEntrySealed_fields (sealSeq : Nat) (e : AcceptedEntry) :
    (markEntrySealed sealSeq e).installed = e.installed ∧
    (markEntrySealed sealSeq e).custodyId = e.custodyId ∧
    (markEntrySealed sealSeq e).logicalSeq = e.logicalSeq ∧
    (markEntrySealed sealSeq e).canonicalLSN = e.canonicalLSN ∧
    (markEntrySealed sealSeq e).handedOff = e.handedOff := by
  unfold markEntrySealed
  split <;> exact ⟨rfl, rfl, rfl, rfl, rfl⟩

private theorem observePhysicalSealEntries_preserves_custodyInv
    (order : List Nat) (sealSeq : Nat) (s : AcceptedPrefixModel) (h : CustodyInvariant s) :
    CustodyInvariant { s with entries := observePhysicalSealEntries order sealSeq s.entries } := by
  unfold observePhysicalSealEntries
  split
  · exact h
  · refine ⟨h.1, ?_, ?_, ?_⟩
    · intro i cid hAct
      rw [getEntry_map_markEntrySealed, activeCustody_markEntrySealed_iff] at hAct
      exact h.2.1 i cid hAct
    · intro i j cid hActI hActJ
      rw [getEntry_map_markEntrySealed, activeCustody_markEntrySealed_iff] at hActI hActJ
      exact h.2.2.1 i j cid hActI hActJ
    · intro e hMem hUn
      rcases List.mem_map.mp hMem with ⟨e0, hMem0, rfl⟩
      have hf := markEntrySealed_fields sealSeq e0
      rw [hf.2.1]
      rw [hf.1] at hUn
      exact h.2.2.2 e0 hMem0 hUn

private theorem nodup_append_singleton {l : List Nat} {x : Nat}
    (hNd : l.Nodup) (hNotMem : x ∉ l) : (l ++ [x]).Nodup := by
  rw [List.nodup_append]
  refine ⟨hNd, by simp, ?_⟩
  intro a ha b hb
  rw [List.mem_singleton] at hb
  subst hb
  intro hEq; subst hEq
  exact hNotMem ha

private theorem drainLoopAux_preserves_custodyInv :
    ∀ (fuel : Nat) (s : AcceptedPrefixModel) (relAcc : List Nat),
      CustodyInvariant s →
      CustodyInvariant (drainLoopAux fuel s relAcc).1
  | 0, _, _, h => h
  | fuel + 1, s, relAcc, h => by
    unfold drainLoopAux
    cases s.poison with
    | some _ => exact h
    | none =>
      by_cases hStop : (s.closed || s.activeCut.isSome) = true
      · simp [hStop]; exact h
      · simp only [hStop, Bool.false_eq_true, ↓reduceIte]
        cases hOrd : s.order with
        | nil => exact h
        | cons slot rest =>
          simp only []
          by_cases hUnsealed : (!(getEntry s.entries slot).reserved || (getEntry s.entries slot).released || !(getEntry s.entries slot).handedOff || !(getEntry s.entries slot).sealed) = true
          · simp [hUnsealed]; exact h
          · simp only [hUnsealed, Bool.false_eq_true, ↓reduceIte]
            have hResRel : (getEntry s.entries slot).reserved = true ∧ (getEntry s.entries slot).released = false := by
              cases h0 : (getEntry s.entries slot).reserved <;> cases h0b : (getEntry s.entries slot).released <;>
              cases h1 : (getEntry s.entries slot).handedOff <;> cases h2 : (getEntry s.entries slot).sealed <;> simp_all
            rcases h with ⟨hNodup, hDisj, hUniq, hUninst⟩
            by_cases hCid : (getEntry s.entries slot).custodyId = 0
            · have hCidB : ((getEntry s.entries slot).custodyId != 0) = false := by simp [hCid]
              simp only [hCidB, Bool.false_eq_true, Bool.false_and, ↓reduceIte]
              apply drainLoopAux_preserves_custodyInv fuel
              exact recycleSlot_preserves_custodyInv _ slot (getEntry s.entries slot) ⟨hNodup, hDisj, hUniq, hUninst⟩
            · have hCidB : ((getEntry s.entries slot).custodyId != 0) = true := by simp [hCid]
              simp only [hCidB, ↓reduceIte]
              have hActE : ActiveCustody (getEntry s.entries slot) (getEntry s.entries slot).custodyId := ⟨hResRel.1, hResRel.2, rfl, hCid⟩
              have hNotIn : (getEntry s.entries slot).custodyId ∉ s.releasedCustodies := hDisj slot _ hActE
              have hNodup' : (s.releasedCustodies ++ [(getEntry s.entries slot).custodyId]).Nodup :=
                nodup_append_singleton hNodup hNotIn
              have hOtherNe : ∀ i, i ≠ slot → ¬ ActiveCustody (getEntry s.entries i) (getEntry s.entries slot).custodyId := by
                intro i hNe hActI
                exact hNe (hUniq i slot _ hActI hActE)
              by_cases hFail : (getEntry s.entries slot).releaseFail = true
              · simp only [hFail, Bool.true_and, ↓reduceIte]
                let eF : AcceptedEntry := { getEntry s.entries slot with releaseFail := true, released := true, releaseFailed := true }
                refine ⟨hNodup', ?_, ?_, ?_⟩
                · intro i cid hAct
                  change ActiveCustody (getEntry (setEntry s.entries slot eF) i) cid at hAct
                  rcases getEntry_setEntry_cases s.entries slot i eF with hSame | ⟨rfl, hNew⟩
                  · rw [hSame] at hAct
                    rw [List.mem_append, List.mem_singleton]
                    rintro (hIn | rfl)
                    · exact hDisj i cid hAct hIn
                    · by_cases hEq : i = slot
                      · subst hEq
                        have hLt : i < s.entries.length := activeCustody_slot_lt hAct
                        have hNewEq := getEntry_setEntry_eq s.entries i eF hLt
                        rw [← hSame, hNewEq] at hAct
                        exact Bool.noConfusion hAct.2.1
                      · exact hOtherNe i hEq hAct
                  · rw [hNew] at hAct
                    exact Bool.noConfusion hAct.2.1
                · intro i j cid hActI hActJ
                  change ActiveCustody (getEntry (setEntry s.entries slot eF) i) cid at hActI
                  change ActiveCustody (getEntry (setEntry s.entries slot eF) j) cid at hActJ
                  have hi : ActiveCustody (getEntry s.entries i) cid := by
                    rcases getEntry_setEntry_cases s.entries slot i eF with hSame | ⟨_, hNew⟩
                    · rw [hSame] at hActI; exact hActI
                    · rw [hNew] at hActI; exact absurd hActI.2.1 Bool.noConfusion
                  have hj : ActiveCustody (getEntry s.entries j) cid := by
                    rcases getEntry_setEntry_cases s.entries slot j eF with hSame | ⟨_, hNew⟩
                    · rw [hSame] at hActJ; exact hActJ
                    · rw [hNew] at hActJ; exact absurd hActJ.2.1 Bool.noConfusion
                  exact hUniq i j cid hi hj
                · intro x hx hUn
                  dsimp only at hx
                  rcases mem_setEntry hx with hOld | rfl
                  · exact hUninst x hOld hUn
                  · dsimp only at hUn
                    rcases getEntry_mem_or_default s.entries slot with hMem | hDef
                    · exact hUninst (getEntry s.entries slot) hMem hUn
                    · exact absurd hActE (by rw [hDef]; exact not_activeCustody_default _)
              · simp only [hFail, Bool.true_and, Bool.false_eq_true, ↓reduceIte]
                apply drainLoopAux_preserves_custodyInv fuel
                have hEntries : ∀ i cid, ActiveCustody (getEntry (setEntry s.entries slot {}) i) cid →
                    cid ∉ s.releasedCustodies ++ [(getEntry s.entries slot).custodyId] := by
                  intro i cid hAct
                  rcases getEntry_setEntry_cases s.entries slot i {} with hSame | ⟨_, hDef⟩
                  · rw [hSame] at hAct
                    rw [List.mem_append, List.mem_singleton]
                    rintro (hIn | rfl)
                    · exact hDisj i cid hAct hIn
                    · by_cases hEq : i = slot
                      · subst hEq
                        have hLt : i < s.entries.length := activeCustody_slot_lt hAct
                        have hNewEq := getEntry_setEntry_eq s.entries i {} hLt
                        rw [← hSame, hNewEq] at hAct
                        exact not_activeCustody_default _ hAct
                      · exact hOtherNe i hEq hAct
                  · rw [hDef] at hAct; exact absurd hAct (not_activeCustody_default _)
                have hUniq' : ∀ i j cid,
                    ActiveCustody (getEntry (setEntry s.entries slot {}) i) cid →
                    ActiveCustody (getEntry (setEntry s.entries slot {}) j) cid → i = j := by
                  intro i j cid hActI hActJ
                  have hi : ActiveCustody (getEntry s.entries i) cid := by
                    rcases getEntry_setEntry_cases s.entries slot i {} with hSame | ⟨_, hDef⟩
                    · rw [hSame] at hActI; exact hActI
                    · rw [hDef] at hActI; exact absurd hActI (not_activeCustody_default _)
                  have hj : ActiveCustody (getEntry s.entries j) cid := by
                    rcases getEntry_setEntry_cases s.entries slot j {} with hSame | ⟨_, hDef⟩
                    · rw [hSame] at hActJ; exact hActJ
                    · rw [hDef] at hActJ; exact absurd hActJ (not_activeCustody_default _)
                  exact hUniq i j cid hi hj
                have hUninst' : ∀ x ∈ setEntry s.entries slot {}, x.installed = false → x.custodyId = 0 := by
                  intro x hx hUn
                  rcases mem_setEntry hx with hOld | rfl
                  · exact hUninst x hOld hUn
                  · rfl
                simp only [recycleSlot]
                split <;> exact ⟨hNodup', hEntries, hUniq', hUninst'⟩

private theorem closeEntriesAux_preserves_custodyInv :
    ∀ (rem idx : Nat) (s : AcceptedPrefixModel) (origErr : Option AcceptedErr) (relAcc : List Nat),
      CustodyInvariant s →
      CustodyInvariant (closeEntriesAux idx rem s origErr relAcc).1
  | 0, _, _, _, _, h => h
  | rem + 1, idx, s, origErr, relAcc, h => by
    simp only [closeEntriesAux]
    by_cases hSkip : (!(getEntry s.entries idx).reserved || (getEntry s.entries idx).released) = true
    · simp only [hSkip, ↓reduceIte]
      exact closeEntriesAux_preserves_custodyInv rem (idx + 1) s origErr relAcc h
    · simp only [hSkip, Bool.false_eq_true, ↓reduceIte]
      have hResRel : (getEntry s.entries idx).reserved = true ∧ (getEntry s.entries idx).released = false := by
        cases h1 : (getEntry s.entries idx).reserved <;> cases h2 : (getEntry s.entries idx).released <;> simp_all
      by_cases hCid : (getEntry s.entries idx).custodyId = 0
      · simp only [hCid, beq_self_eq_true, ↓reduceIte]
        apply closeEntriesAux_preserves_custodyInv rem (idx + 1)
        split
        · exact recycleSlot_preserves_custodyInv s idx (getEntry s.entries idx) h
        · exact h
      · have hCidF : ((getEntry s.entries idx).custodyId == 0) = false := by simp [hCid]
        simp only [hCidF, Bool.false_eq_true, ↓reduceIte]
        rcases h with ⟨hNodup, hDisj, hUniq, hUninst⟩
        have hActE : ActiveCustody (getEntry s.entries idx) (getEntry s.entries idx).custodyId := ⟨hResRel.1, hResRel.2, rfl, hCid⟩
        have hNotIn : (getEntry s.entries idx).custodyId ∉ s.releasedCustodies := hDisj idx _ hActE
        have hNodup' : (s.releasedCustodies ++ [(getEntry s.entries idx).custodyId]).Nodup :=
          nodup_append_singleton hNodup hNotIn
        have hOtherNe : ∀ i, i ≠ idx → ¬ ActiveCustody (getEntry s.entries i) (getEntry s.entries idx).custodyId := by
          intro i hNe hActI
          exact hNe (hUniq i idx _ hActI hActE)
        split
        · apply closeEntriesAux_preserves_custodyInv rem (idx + 1)
          refine ⟨hNodup', ?_, ?_, ?_⟩
          · intro i cid hAct
            dsimp only at hAct
            rcases getEntry_setEntry_cases s.entries idx i { getEntry s.entries idx with released := true, releaseFailed := true } with hSame | ⟨_, hNew⟩
            · rw [hSame] at hAct
              rw [List.mem_append, List.mem_singleton]
              rintro (hIn | rfl)
              · exact hDisj i cid hAct hIn
              · by_cases hEq : i = idx
                · subst hEq
                  have hLt : i < s.entries.length := activeCustody_slot_lt hAct
                  have hNewEq := getEntry_setEntry_eq s.entries i { getEntry s.entries i with released := true, releaseFailed := true } hLt
                  rw [← hSame, hNewEq] at hAct
                  exact Bool.noConfusion hAct.2.1
                · exact hOtherNe i hEq hAct
            · rw [hNew] at hAct; exact Bool.noConfusion hAct.2.1
          · intro i j cid hActI hActJ
            dsimp only at hActI hActJ
            have hi : ActiveCustody (getEntry s.entries i) cid := by
              rcases getEntry_setEntry_cases s.entries idx i { getEntry s.entries idx with released := true, releaseFailed := true } with hSame | ⟨_, hNew⟩
              · rw [hSame] at hActI; exact hActI
              · rw [hNew] at hActI; exact absurd hActI.2.1 Bool.noConfusion
            have hj : ActiveCustody (getEntry s.entries j) cid := by
              rcases getEntry_setEntry_cases s.entries idx j { getEntry s.entries idx with released := true, releaseFailed := true } with hSame | ⟨_, hNew⟩
              · rw [hSame] at hActJ; exact hActJ
              · rw [hNew] at hActJ; exact absurd hActJ.2.1 Bool.noConfusion
            exact hUniq i j cid hi hj
          · intro x hx hUn
            dsimp only at hx
            rcases mem_setEntry hx with hOld | rfl
            · exact hUninst x hOld hUn
            · dsimp only at hUn
              rcases getEntry_mem_or_default s.entries idx with hMem | hDef
              · exact hUninst (getEntry s.entries idx) hMem hUn
              · exact absurd hActE (by rw [hDef]; exact not_activeCustody_default _)
        · apply closeEntriesAux_preserves_custodyInv rem (idx + 1)
          refine ⟨hNodup', ?_, ?_, ?_⟩
          · intro i cid hAct
            dsimp only at hAct
            rcases getEntry_setEntry_cases s.entries idx i { getEntry s.entries idx with released := true, custodyId := 0, releaseFail := false, rootNeutral := false } with hSame | ⟨_, hNew⟩
            · rw [hSame] at hAct
              rw [List.mem_append, List.mem_singleton]
              rintro (hIn | rfl)
              · exact hDisj i cid hAct hIn
              · by_cases hEq : i = idx
                · subst hEq
                  have hLt : i < s.entries.length := activeCustody_slot_lt hAct
                  have hNewEq := getEntry_setEntry_eq s.entries i { getEntry s.entries i with released := true, custodyId := 0, releaseFail := false, rootNeutral := false } hLt
                  rw [← hSame, hNewEq] at hAct
                  exact Bool.noConfusion hAct.2.1
                · exact hOtherNe i hEq hAct
            · rw [hNew] at hAct; exact Bool.noConfusion hAct.2.1
          · intro i j cid hActI hActJ
            dsimp only at hActI hActJ
            have hi : ActiveCustody (getEntry s.entries i) cid := by
              rcases getEntry_setEntry_cases s.entries idx i { getEntry s.entries idx with released := true, custodyId := 0, releaseFail := false, rootNeutral := false } with hSame | ⟨_, hNew⟩
              · rw [hSame] at hActI; exact hActI
              · rw [hNew] at hActI; exact absurd hActI.2.1 Bool.noConfusion
            have hj : ActiveCustody (getEntry s.entries j) cid := by
              rcases getEntry_setEntry_cases s.entries idx j { getEntry s.entries idx with released := true, custodyId := 0, releaseFail := false, rootNeutral := false } with hSame | ⟨_, hNew⟩
              · rw [hSame] at hActJ; exact hActJ
              · rw [hNew] at hActJ; exact absurd hActJ.2.1 Bool.noConfusion
            exact hUniq i j cid hi hj
          · intro x hx hUn
            dsimp only at hx
            rcases mem_setEntry hx with hOld | rfl
            · exact hUninst x hOld hUn
            · rfl

private theorem findTicketSlotAux_spec :
    ∀ (nonce idx : Nat) (entries : List AcceptedEntry) (slot : Nat) (e : AcceptedEntry),
      findTicketSlotAux nonce idx entries = some (slot, e) →
      idx ≤ slot ∧ entries[slot - idx]? = some e ∧ e.reserved = true ∧ e.nonce = nonce
  | _, _, [], _, _, h => by simp [findTicketSlotAux] at h
  | nonce, idx, x :: rest, slot, e, h => by
    unfold findTicketSlotAux at h
    split at h
    · rename_i hCond
      cases h
      simp only [Bool.and_eq_true, beq_iff_eq] at hCond
      exact ⟨Nat.le_refl _, by simp, hCond.1, hCond.2⟩
    · have ih := findTicketSlotAux_spec nonce (idx + 1) rest slot e h
      have hGt : idx < slot := ih.1
      have hSub : slot - idx = (slot - (idx + 1)) + 1 := by omega
      refine ⟨Nat.le_of_lt hGt, ?_, ih.2.2.1, ih.2.2.2⟩
      rw [hSub]
      exact ih.2.1

private theorem findTicketSlot_getEntry {entries : List AcceptedEntry} {nonce slot : Nat} {e : AcceptedEntry}
    (h : findTicketSlot entries nonce = some (slot, e)) :
    getEntry entries slot = e ∧ e ∈ entries ∧ e.reserved = true := by
  have hs := findTicketSlotAux_spec nonce 0 entries slot e h
  have hGet : entries[slot]? = some e := by simpa using hs.2.1
  refine ⟨?_, List.mem_of_getElem? hGet, hs.2.2.1⟩
  unfold getEntry List.getD
  rw [hGet]
  rfl

private theorem coalesceCoveredTail_preserves_custodyInv (s : AcceptedPrefixModel) (slot : Nat) (e : AcceptedEntry)
    (h : CustodyInvariant s) :
    CustodyInvariant (coalesceCoveredTail s slot e) := by
  simp only [coalesceCoveredTail]
  split
  · exact h
  · split
    · exact h
    · rename_i h1 h2
      have hRootE : isRootCoverageEntry e = true := by
        cases hrc : isRootCoverageEntry e <;> simp_all
      have hCidE : e.custodyId = 0 := by
        unfold isRootCoverageEntry at hRootE
        simp only [Bool.and_eq_true, beq_iff_eq] at hRootE
        exact hRootE.2
      have hStep := setEntry_same_custody_preserves_custodyInv s (s.order.getD (s.order.length - 2) 0)
        { getEntry s.entries (s.order.getD (s.order.length - 2) 0) with
          rootNeutral := e.rootNeutral
          custodyId := e.custodyId
          releaseFail := e.releaseFail
          logicalSeq := e.logicalSeq
          canonicalLSN := e.canonicalLSN
          assigned := e.assigned
          uncertain := e.uncertain
          installed := e.installed
          walCompleted := e.walCompleted
          walStable := e.walStable
          sealed := e.sealed } h
        (fun cid hAct => by
          rw [hCidE] at hAct
          exact absurd hAct.2.2.1.symm hAct.2.2.2)
        (fun _ => hCidE)
      exact recycleSlot_preserves_custodyInv { s with
        entries := setEntry s.entries (s.order.getD (s.order.length - 2) 0) _
        order := s.order.dropLast } slot e hStep

private theorem stepAcceptedPrefix_preserves_custodyInv
    (s : AcceptedPrefixModel) (op : AcceptedOp)
    (h : CustodyInvariant s)
    (hFresh : match op with
      | .install _ _ _ cid _ =>
        cid = 0 ∨ (cid ∉ s.releasedCustodies ∧ ∀ i, ¬ ActiveCustody (getEntry s.entries i) cid)
      | _ => True) :
    CustodyInvariant (stepAcceptedPrefix s op).state := by
  cases op with
  | reserve m =>
    simp only [stepAcceptedPrefix]
    cases s.poison with
    | some _ => exact h
    | none =>
      dsimp only
      split
      · exact h
      · split
        · split
          · exact h
          · exact setEntry_same_custody_preserves_custodyInv s (s.entries.length - 1)
              { nonce := s.nonce + 1, reserved := true, maintenance := true } h
              (fun _ hAct => absurd hAct.2.2.1.symm hAct.2.2.2)
              (fun _ => rfl)
        · cases s.free with
          | nil => exact h
          | cons slot rest =>
            exact setEntry_same_custody_preserves_custodyInv s slot
              { nonce := s.nonce + 1, reserved := true, maintenance := false } h
              (fun _ hAct => absurd hAct.2.2.1.symm hAct.2.2.2)
              (fun _ => rfl)
  | cancel tn =>
    simp only [stepAcceptedPrefix]
    cases findTicketSlot s.entries tn with
    | none => exact h
    | some p =>
      dsimp only
      split
      · exact h
      · exact recycleSlot_preserves_custodyInv s p.1 p.2 h
  | recordAssigned tn f l ae st =>
    simp only [stepAcceptedPrefix]
    cases hFind : findTicketSlot s.entries tn with
    | none => exact h
    | some p =>
      dsimp only
      obtain ⟨hGet, hMem, _⟩ := findTicketSlot_getEntry hFind
      split
      · exact h
      · rename_i hNotBad
        have hUninstP : p.2.installed = false := by
          cases hi : p.2.installed <;> simp_all
        have hCidZero : p.2.custodyId = 0 := h.2.2.2 p.2 hMem hUninstP
        let e1 : AcceptedEntry := { p.2 with
          firstCanonicalLSN := f
          canonicalLSN := l
          assigned := l != 0
          uncertain := (l != 0) && ae
          walCompleted := (l != 0) && !ae
          walStable := ((l != 0) && !ae) && st }
        have hS1 : CustodyInvariant { s with entries := setEntry s.entries p.1 e1 } :=
          setEntry_same_custody_preserves_custodyInv s p.1 e1 h
            (fun _ hAct => by
              simp only [ActiveCustody, e1, hCidZero] at hAct
              exact absurd hAct.2.2.1.symm hAct.2.2.2)
            (fun _ => hCidZero)
        have hS2 : CustodyInvariant (if (l != 0) = true then
            (orderEntry { s with entries := setEntry s.entries p.1 e1 } p.1 e1).1
            else { s with entries := setEntry s.entries p.1 e1 }) := by
          split
          · apply orderEntry_preserves_custodyInv _ _ _ _ hS1
            have hLt : p.1 < s.entries.length := by
              have hs := findTicketSlotAux_spec tn 0 s.entries p.1 p.2 hFind
              have hSome : s.entries[p.1]? = some p.2 := by simpa using hs.2.1
              exact (List.getElem?_eq_some_iff.mp hSome).1
            exact (getEntry_setEntry_eq s.entries p.1 e1 hLt).symm
          · exact hS1
        dsimp only [e1] at hS2
        split
        · split <;> exact hS2
        · exact hS2
  | install tn seq rn cid rf =>
    simp only [stepAcceptedPrefix]
    cases hP : s.poison with
    | some _ => exact h
    | none =>
      dsimp only
      cases hFind : findTicketSlot s.entries tn with
      | none => exact h
      | some p =>
        dsimp only
        split
        · split <;> exact h
        · rename_i hNotInv
          obtain ⟨hGet, hMem, _⟩ := findTicketSlot_getEntry hFind
          have hUninstP : p.2.installed = false := by
            cases hi : p.2.installed <;> simp_all
          have hCidZero : p.2.custodyId = 0 := h.2.2.2 p.2 hMem hUninstP
          have hLt : p.1 < s.entries.length := by
            have hs := findTicketSlotAux_spec tn 0 s.entries p.1 p.2 hFind
            have hSome : s.entries[p.1]? = some p.2 := by simpa using hs.2.1
            exact (List.getElem?_eq_some_iff.mp hSome).1
          let e1 : AcceptedEntry := { p.2 with
            rootNeutral := rn
            custodyId := cid
            releaseFail := (cid != 0) && rf
            logicalSeq := seq
            installed := true }
          have hS1 : CustodyInvariant { s with entries := setEntry s.entries p.1 e1, poison := none } := by
            rcases h with ⟨hNodup, hDisj, hUniq, hUninst⟩
            refine ⟨hNodup, ?_, ?_, ?_⟩
            · intro i c hAct
              rcases getEntry_setEntry_cases s.entries p.1 i e1 with hSame | ⟨_, hNew⟩
              · rw [hSame] at hAct; exact hDisj i c hAct
              · rw [hNew] at hAct
                rcases hFresh with hZ | ⟨hNotIn, _⟩
                · exact absurd (hAct.2.2.1.symm.trans hZ) hAct.2.2.2
                · have hEq : c = cid := hAct.2.2.1.symm
                  subst hEq; exact hNotIn
            · intro i j c hActI hActJ
              rcases getEntry_setEntry_cases s.entries p.1 i e1 with hSameI | ⟨rfl, hNewI⟩
              · rcases getEntry_setEntry_cases s.entries p.1 j e1 with hSameJ | ⟨rfl, hNewJ⟩
                · rw [hSameI] at hActI; rw [hSameJ] at hActJ
                  exact hUniq i j c hActI hActJ
                · rw [hSameI] at hActI; rw [hNewJ] at hActJ
                  rcases hFresh with hZ | ⟨_, hNone⟩
                  · exact absurd (hActJ.2.2.1.symm.trans hZ) hActJ.2.2.2
                  · have hEq : c = cid := hActJ.2.2.1.symm
                    subst hEq; exact absurd hActI (hNone i)
              · rcases getEntry_setEntry_cases s.entries p.1 j e1 with hSameJ | ⟨rfl, _⟩
                · rw [hNewI] at hActI; rw [hSameJ] at hActJ
                  rcases hFresh with hZ | ⟨_, hNone⟩
                  · exact absurd (hActI.2.2.1.symm.trans hZ) hActI.2.2.2
                  · have hEq : c = cid := hActI.2.2.1.symm
                    subst hEq; exact absurd hActJ (hNone j)
                · rfl
            · intro x hx hUn
              rcases mem_setEntry hx with hOld | rfl
              · exact hUninst x hOld hUn
              · exact absurd hUn Bool.noConfusion
          have hS2 : CustodyInvariant (orderEntry { s with entries := setEntry s.entries p.1 e1, poison := none } p.1 e1).1 := by
            apply orderEntry_preserves_custodyInv _ _ _ _ hS1
            exact (getEntry_setEntry_eq s.entries p.1 e1 hLt).symm
          have hWithF : ∀ (m : AcceptedPrefixModel) (f : COWFrontiers), CustodyInvariant m → CustodyInvariant { m with frontiers := f } :=
            fun _ _ hm => hm
          exact coalesceCoveredTail_preserves_custodyInv _ p.1 _ (hWithF _ _ hS2)
  | observeStableWAL _ =>
    simp only [stepAcceptedPrefix]; split <;> exact h
  | captureCut tv tc =>
    simp only [stepAcceptedPrefix]
    cases s.poison with
    | some _ => exact h
    | none =>
      dsimp only
      split
      · exact h
      · cases scanCutPrefix s.entries _ s.order 0 0 s.frontiers.sealed with
        | none => exact h
        | some res =>
          dsimp only
          split
          · exact h
          · split
            · exact setEntry_same_custody_preserves_custodyInv s (s.order.getD (res.1 - 1) 0)
                { getEntry s.entries (s.order.getD (res.1 - 1) 0) with boundary := true } h
                (fun _ hAct => hAct)
                (fun hUn => by
                  dsimp only at hUn
                  rcases getEntry_mem_or_default s.entries (s.order.getD (res.1 - 1) 0) with hMem | hDef
                  · exact h.2.2.2 (getEntry s.entries (s.order.getD (res.1 - 1) 0)) hMem hUn
                  · rw [hDef])
            · exact h
  | completeHandoff cn ss asld _ _ =>
    simp only [stepAcceptedPrefix]
    split
    · exact h
    · cases s.activeCut with
      | none => exact h
      | some cut =>
        dsimp only
        split
        · exact h
        · cases hH : handoffSlice s.order ss cut.start (cut.count - cut.start) s.entries with
          | none => exact h
          | some ents1 =>
            have h1 := handoffSlice_preserves_custodyInv _ _ _ _ s ents1 h hH
            have h2 : CustodyInvariant { s with
                entries := if asld = true then observePhysicalSealEntries s.order ss ents1 else ents1
                activeCut := none } := by
              split
              · exact observePhysicalSealEntries_preserves_custodyInv s.order ss { s with entries := ents1 } h1
              · exact h1
            dsimp only [drainSealedState]
            exact drainLoopAux_preserves_custodyInv _ _ _ h2
  | abandonCut cn =>
    simp only [stepAcceptedPrefix]
    cases s.activeCut with
    | none => exact h
    | some cut =>
      dsimp only
      split
      · exact h
      · dsimp only [drainSealedState]
        exact drainLoopAux_preserves_custodyInv _ _ _ h
  | observePhysicalSeal ss =>
    simp only [stepAcceptedPrefix]
    exact observePhysicalSealEntries_preserves_custodyInv s.order ss s h
  | drainSealed =>
    simp only [stepAcceptedPrefix, drainSealedState]
    exact drainLoopAux_preserves_custodyInv _ _ _ h
  | close =>
    simp only [stepAcceptedPrefix]
    split
    · exact h
    · dsimp only
      have hLoop := closeEntriesAux_preserves_custodyInv s.entries.length 0
        { s with closed := true, activeCut := none } s.poison [] h
      rcases hLoop with ⟨hNodup, hDisj, hUniq, hUninst⟩
      split
      · exact ⟨hNodup, hDisj, hUniq, hUninst⟩
      · refine ⟨hNodup, ?_, ?_, ?_⟩
        · intro i cid hAct
          have hDef : getEntry [] i = {} := rfl
          rw [hDef] at hAct
          exact absurd hAct (not_activeCustody_default cid)
        · intro i j cid hActI _
          have hDef : getEntry [] i = {} := rfl
          rw [hDef] at hActI
          exact absurd hActI (not_activeCustody_default cid)
        · intro x hx; cases hx

/-- Multi-step safety theorem 4: across any trace with fresh install custody IDs
    starting from an initialized `AcceptedPrefixModel`, no custody ID is ever
    released more than once (`releasedCustodies.Nodup`), even across drains,
    poisoning, and repeated `close` calls. -/
theorem accepted_trace_no_duplicate_custody_release
    (cap : Nat) (initial : COWFrontiers) (ops : List AcceptedOp)
    (hFresh : TraceFreshCustodies (initAcceptedPrefixModel cap initial) ops) :
    (runAcceptedTrace (initAcceptedPrefixModel cap initial) ops).1.releasedCustodies.Nodup := by
  suffices ∀ (s : AcceptedPrefixModel) (ops : List AcceptedOp),
      CustodyInvariant s → TraceFreshCustodies s ops →
      CustodyInvariant (runAcceptedTrace s ops).1 by
    have hInit : CustodyInvariant (initAcceptedPrefixModel cap initial) := by
      unfold initAcceptedPrefixModel
      refine ⟨List.nodup_nil, ?_, ?_, ?_⟩
      · intro i cid hAct
        have hDef : getEntry (List.replicate (cap + 1) {}) i = {} := by
          unfold getEntry List.getD
          cases hGet : (List.replicate (cap + 1) ({} : AcceptedEntry))[i]? with
          | none => rfl
          | some x => exact List.eq_of_mem_replicate (List.mem_of_getElem? hGet)
        dsimp only at hAct
        rw [hDef] at hAct
        exact absurd hAct (not_activeCustody_default cid)
      · intro i j cid hActI _
        have hDef : getEntry (List.replicate (cap + 1) {}) i = {} := by
          unfold getEntry List.getD
          cases hGet : (List.replicate (cap + 1) ({} : AcceptedEntry))[i]? with
          | none => rfl
          | some x => exact List.eq_of_mem_replicate (List.mem_of_getElem? hGet)
        dsimp only at hActI
        rw [hDef] at hActI
        exact absurd hActI (not_activeCustody_default cid)
      · intro x hx _
        dsimp only at hx
        have hEq := List.eq_of_mem_replicate hx
        simp [hEq]
    exact (this (initAcceptedPrefixModel cap initial) ops hInit hFresh).1
  intro s ops
  induction ops generalizing s with
  | nil => intro h _; exact h
  | cons op rest ih =>
    intro h hFr
    unfold runAcceptedTrace
    exact ih (stepAcceptedPrefix s op).state
      (stepAcceptedPrefix_preserves_custodyInv s op h hFr.1) hFr.2

/-! ### Theorem 5: Frontiers Remain Well-Formed Across Multi-Step Traces -/

/-- Structural frontier invariant:
    1. `s.frontiers.WellFormed` (`S.logicalSequence ≤ V ∧ S.canonicalLSN ≤ C ∧ W ≤ C`).
    2. Every installed entry lies within `(V, C)`.
    3. Every handed-off entry is installed. -/
def FrontiersInv (s : AcceptedPrefixModel) : Prop :=
  s.frontiers.WellFormed ∧
  (∀ e ∈ s.entries, e.installed = true →
    e.logicalSeq ≤ s.frontiers.visibleLogicalSeq ∧
    e.canonicalLSN ≤ s.frontiers.visibleCommandLSN) ∧
  (∀ e ∈ s.entries, e.handedOff = true → e.installed = true)

/-- Caller WAL ordering precondition along a trace (matching `COWTransition.ValidFor`):
    every `observeStableWAL lsn` covers only commands already installed (`lsn ≤ C`). -/
def TraceWALOrdered (s : AcceptedPrefixModel) : List AcceptedOp → Prop
  | [] => True
  | op :: rest =>
    (match op with
     | .observeStableWAL lsn => lsn ≤ s.frontiers.visibleCommandLSN
     | _ => True) ∧
    TraceWALOrdered (stepAcceptedPrefix s op).state rest

private theorem recycleSlot_preserves_frontiersInv (s : AcceptedPrefixModel) (slot : Nat) (e : AcceptedEntry)
    (h : FrontiersInv s) :
    FrontiersInv (recycleSlot s slot e) := by
  rcases h with ⟨hWF, hBnd, hHO⟩
  have hAux : (∀ x ∈ setEntry s.entries slot {}, x.installed = true →
      x.logicalSeq ≤ s.frontiers.visibleLogicalSeq ∧ x.canonicalLSN ≤ s.frontiers.visibleCommandLSN) ∧
      (∀ x ∈ setEntry s.entries slot {}, x.handedOff = true → x.installed = true) := by
    refine ⟨?_, ?_⟩
    · intro x hx hInst
      rcases mem_setEntry hx with hOld | rfl
      · exact hBnd x hOld hInst
      · exact absurd hInst Bool.false_ne_true
    · intro x hx hH
      rcases mem_setEntry hx with hOld | rfl
      · exact hHO x hOld hH
      · exact absurd hH Bool.false_ne_true
  unfold recycleSlot
  split <;> exact ⟨hWF, hAux⟩

private theorem setEntry_preserves_frontiersInv (s : AcceptedPrefixModel) (slot : Nat) (e' : AcceptedEntry)
    (h : FrontiersInv s)
    (hBndNew : e'.installed = true →
      e'.logicalSeq ≤ s.frontiers.visibleLogicalSeq ∧ e'.canonicalLSN ≤ s.frontiers.visibleCommandLSN)
    (hHONew : e'.handedOff = true → e'.installed = true) :
    FrontiersInv { s with entries := setEntry s.entries slot e' } := by
  rcases h with ⟨hWF, hBnd, hHO⟩
  refine ⟨hWF, ?_, ?_⟩
  · intro x hx hInst
    rcases mem_setEntry hx with hOld | rfl
    · exact hBnd x hOld hInst
    · exact hBndNew hInst
  · intro x hx hH
    rcases mem_setEntry hx with hOld | rfl
    · exact hHO x hOld hH
    · exact hHONew hH

private theorem handoffSlice_preserves_frontiersInv :
    ∀ (rem idx : Nat) (order : List Nat) (sealSeq : Nat) (s : AcceptedPrefixModel)
      (entries' : List AcceptedEntry),
      FrontiersInv s →
      handoffSlice order sealSeq idx rem s.entries = some entries' →
      FrontiersInv { s with entries := entries' }
  | 0, _, _, _, s, entries', h, hEq => by
    unfold handoffSlice at hEq; cases hEq; exact h
  | rem + 1, idx, order, sealSeq, s, entries', h, hEq => by
    unfold handoffSlice at hEq
    cases hIdx : order[idx]? with
    | none => simp [hIdx] at hEq
    | some slot =>
      simp only [hIdx] at hEq
      split at hEq
      · simp at hEq
      · rename_i hNotBad
        have hInst : (getEntry s.entries slot).installed = true := by
          cases hi : (getEntry s.entries slot).installed <;> simp_all
        have hStep := setEntry_preserves_frontiersInv s slot
          { getEntry s.entries slot with sealSeq := sealSeq, handedOff := true } h
          (fun _ => by
            rcases getEntry_mem_or_default s.entries slot with hMem | hDef
            · exact h.2.1 (getEntry s.entries slot) hMem hInst
            · rw [hDef] at hInst; exact absurd hInst Bool.false_ne_true)
          (fun _ => hInst)
        exact handoffSlice_preserves_frontiersInv rem (idx + 1) order sealSeq
          { s with entries := setEntry s.entries slot _ } entries' hStep hEq

private theorem observePhysicalSealEntries_preserves_frontiersInv
    (order : List Nat) (sealSeq : Nat) (s : AcceptedPrefixModel) (h : FrontiersInv s) :
    FrontiersInv { s with entries := observePhysicalSealEntries order sealSeq s.entries } := by
  unfold observePhysicalSealEntries
  split
  · exact h
  · refine ⟨h.1, ?_, ?_⟩
    · intro e hMem hInst
      rcases List.mem_map.mp hMem with ⟨e0, hMem0, rfl⟩
      have hf := markEntrySealed_fields sealSeq e0
      rw [hf.2.2.1, hf.2.2.2.1]
      rw [hf.1] at hInst
      exact h.2.1 e0 hMem0 hInst
    · intro e hMem hHO
      rcases List.mem_map.mp hMem with ⟨e0, hMem0, rfl⟩
      have hf := markEntrySealed_fields sealSeq e0
      rw [hf.1]
      rw [hf.2.2.2.2] at hHO
      exact h.2.2 e0 hMem0 hHO

private theorem drainLoopAux_preserves_frontiersInv :
    ∀ (fuel : Nat) (s : AcceptedPrefixModel) (relAcc : List Nat),
      FrontiersInv s →
      FrontiersInv (drainLoopAux fuel s relAcc).1
  | 0, _, _, h => h
  | fuel + 1, s, relAcc, h => by
    unfold drainLoopAux
    cases s.poison with
    | some _ => exact h
    | none =>
      by_cases hStop : (s.closed || s.activeCut.isSome) = true
      · simp [hStop]; exact h
      · simp only [hStop, Bool.false_eq_true, ↓reduceIte]
        cases hOrd : s.order with
        | nil => exact h
        | cons slot rest =>
          simp only []
          by_cases hUnsealed : (!(getEntry s.entries slot).reserved || (getEntry s.entries slot).released || !(getEntry s.entries slot).handedOff || !(getEntry s.entries slot).sealed) = true
          · simp [hUnsealed]; exact h
          · simp only [hUnsealed, Bool.false_eq_true, ↓reduceIte]
            have hHOe : (getEntry s.entries slot).handedOff = true := by
              cases h0 : (getEntry s.entries slot).reserved <;> cases h0b : (getEntry s.entries slot).released <;>
              cases h1 : (getEntry s.entries slot).handedOff <;> cases h2 : (getEntry s.entries slot).sealed <;> simp_all
            have hInstE : (getEntry s.entries slot).installed = true := by
              rcases getEntry_mem_or_default s.entries slot with hMem | hDef
              · exact h.2.2 (getEntry s.entries slot) hMem hHOe
              · rw [hDef] at hHOe; exact absurd hHOe Bool.false_ne_true
            have hBndE : (getEntry s.entries slot).logicalSeq ≤ s.frontiers.visibleLogicalSeq ∧
                (getEntry s.entries slot).canonicalLSN ≤ s.frontiers.visibleCommandLSN := by
              rcases getEntry_mem_or_default s.entries slot with hMem | hDef
              · exact h.2.1 (getEntry s.entries slot) hMem hInstE
              · rw [hDef] at hInstE; exact absurd hInstE Bool.false_ne_true
            by_cases hFail : ((getEntry s.entries slot).custodyId != 0 && (getEntry s.entries slot).releaseFail) = true
            · simp only [hFail, ↓reduceIte]
              exact setEntry_preserves_frontiersInv _ slot { getEntry s.entries slot with released := true, releaseFailed := true }
                h (fun _ => hBndE) (fun _ => hInstE)
            · simp only [hFail, Bool.false_eq_true, ↓reduceIte]
              apply drainLoopAux_preserves_frontiersInv fuel
              have hWF' : COWFrontiers.WellFormed { s.frontiers with sealed := {
                  logicalSequence := (getEntry s.entries slot).logicalSeq
                  canonicalLSN := if (getEntry s.entries slot).canonicalLSN != 0 then (getEntry s.entries slot).canonicalLSN else s.frontiers.sealed.canonicalLSN } } := by
                refine ⟨hBndE.1, ?_, h.1.2.2⟩
                split
                · exact hBndE.2
                · exact h.1.2.1
              exact recycleSlot_preserves_frontiersInv _ slot (getEntry s.entries slot) ⟨hWF', h.2.1, h.2.2⟩

private theorem closeEntriesAux_preserves_frontiersInv :
    ∀ (rem idx : Nat) (s : AcceptedPrefixModel) (origErr : Option AcceptedErr) (relAcc : List Nat),
      FrontiersInv s →
      FrontiersInv (closeEntriesAux idx rem s origErr relAcc).1
  | 0, _, _, _, _, h => h
  | rem + 1, idx, s, origErr, relAcc, h => by
    simp only [closeEntriesAux]
    split
    · exact closeEntriesAux_preserves_frontiersInv rem (idx + 1) s origErr relAcc h
    · split
      · apply closeEntriesAux_preserves_frontiersInv rem (idx + 1)
        split
        · exact recycleSlot_preserves_frontiersInv s idx _ h
        · exact h
      · split
        · apply closeEntriesAux_preserves_frontiersInv rem (idx + 1)
          exact setEntry_preserves_frontiersInv _ idx _ h
            (fun hInst => by
              dsimp only at hInst
              rcases getEntry_mem_or_default s.entries idx with hMem | hDef
              · exact h.2.1 (getEntry s.entries idx) hMem hInst
              · rw [hDef] at hInst; exact absurd hInst Bool.false_ne_true)
            (fun hHO => by
              dsimp only at hHO
              rcases getEntry_mem_or_default s.entries idx with hMem | hDef
              · exact h.2.2 (getEntry s.entries idx) hMem hHO
              · rw [hDef] at hHO; exact absurd hHO Bool.false_ne_true)
        · apply closeEntriesAux_preserves_frontiersInv rem (idx + 1)
          exact setEntry_preserves_frontiersInv _ idx _ h
            (fun hInst => by
              dsimp only at hInst
              rcases getEntry_mem_or_default s.entries idx with hMem | hDef
              · exact h.2.1 (getEntry s.entries idx) hMem hInst
              · rw [hDef] at hInst; exact absurd hInst Bool.false_ne_true)
            (fun hHO => by
              dsimp only at hHO
              rcases getEntry_mem_or_default s.entries idx with hMem | hDef
              · exact h.2.2 (getEntry s.entries idx) hMem hHO
              · rw [hDef] at hHO; exact absurd hHO Bool.false_ne_true)

private theorem stepAcceptedPrefix_preserves_frontiersInv
    (s : AcceptedPrefixModel) (op : AcceptedOp)
    (h : FrontiersInv s)
    (hWAL : match op with
      | .observeStableWAL lsn => lsn ≤ s.frontiers.visibleCommandLSN
      | _ => True) :
    FrontiersInv (stepAcceptedPrefix s op).state := by
  cases op with
  | reserve m =>
    simp only [stepAcceptedPrefix]
    cases s.poison with
    | some _ => exact h
    | none =>
      dsimp only
      split
      · exact h
      · split
        · split
          · exact h
          · exact setEntry_preserves_frontiersInv s (s.entries.length - 1)
              { nonce := s.nonce + 1, reserved := true, maintenance := true } h
              (fun hI => absurd hI Bool.false_ne_true) (fun hH => absurd hH Bool.false_ne_true)
        · cases s.free with
          | nil => exact h
          | cons slot rest =>
            exact setEntry_preserves_frontiersInv s slot
              { nonce := s.nonce + 1, reserved := true, maintenance := false } h
              (fun hI => absurd hI Bool.false_ne_true) (fun hH => absurd hH Bool.false_ne_true)
  | cancel tn =>
    simp only [stepAcceptedPrefix]
    cases findTicketSlot s.entries tn with
    | none => exact h
    | some p =>
      dsimp only
      split
      · exact h
      · exact recycleSlot_preserves_frontiersInv s p.1 p.2 h
  | recordAssigned tn f l ae st =>
    simp only [stepAcceptedPrefix]
    cases hFind : findTicketSlot s.entries tn with
    | none => exact h
    | some p =>
      dsimp only
      obtain ⟨_, hMem, _⟩ := findTicketSlot_getEntry hFind
      split
      · exact h
      · rename_i hNotBad
        have hUninst : p.2.installed = false := by
          cases hi : p.2.installed <;> simp_all
        have hNotHO : p.2.handedOff = false := by
          cases hho : p.2.handedOff
          · rfl
          · exact absurd (h.2.2 p.2 hMem hho) (by rw [hUninst]; exact Bool.false_ne_true)
        let e1 : AcceptedEntry := { p.2 with
          firstCanonicalLSN := f
          canonicalLSN := l
          assigned := l != 0
          uncertain := (l != 0) && ae
          walCompleted := (l != 0) && !ae
          walStable := ((l != 0) && !ae) && st }
        have hS1 : FrontiersInv { s with entries := setEntry s.entries p.1 e1 } :=
          setEntry_preserves_frontiersInv s p.1 e1 h
            (fun hI => absurd hI (by simp [e1, hUninst]))
            (fun hH => absurd hH (by simp [e1, hNotHO]))
        have hS2 : FrontiersInv (if (l != 0) = true then
            (orderEntry { s with entries := setEntry s.entries p.1 e1 } p.1 e1).1
            else { s with entries := setEntry s.entries p.1 e1 }) := by
          split
          · unfold orderEntry
            split
            · exact hS1
            · exact setEntry_preserves_frontiersInv _ p.1 _ hS1
                (fun hI => absurd hI (by simp [e1, hUninst]))
                (fun hH => absurd hH (by simp [e1, hNotHO]))
          · exact hS1
        dsimp only [e1] at hS2
        split
        · split <;> exact hS2
        · exact hS2
  | install tn seq rn cid rf =>
    simp only [stepAcceptedPrefix]
    cases s.poison with
    | some _ => exact h
    | none =>
      dsimp only
      cases hFind : findTicketSlot s.entries tn with
      | none => exact h
      | some p =>
        dsimp only
        split
        · split <;> exact h
        · rename_i hNotInv
          have hVLe : s.frontiers.visibleLogicalSeq ≤ seq := by
            by_cases hSeq1 : seq = s.frontiers.visibleLogicalSeq + 1
            · omega
            · by_cases hSeq0 : seq = s.frontiers.visibleLogicalSeq
              · omega
              · have h1 : (seq != s.frontiers.visibleLogicalSeq + 1) = true := by simp [hSeq1]
                have h2 : (seq == s.frontiers.visibleLogicalSeq) = false := by simp [hSeq0]
                simp [h1, h2] at hNotInv
          have hCLe : s.frontiers.visibleCommandLSN ≤
              (if p.2.canonicalLSN != 0 then p.2.canonicalLSN else s.frontiers.visibleCommandLSN) := by
            by_cases hZero : p.2.canonicalLSN = 0
            · simp [hZero]
            · have hNz : (p.2.canonicalLSN != 0) = true := by simp [hZero]
              simp only [hNz, ↓reduceIte]
              have hFirst : p.2.firstCanonicalLSN = s.frontiers.visibleCommandLSN + 1 ∧
                  p.2.firstCanonicalLSN ≤ p.2.canonicalLSN := by
                by_cases hEq : p.2.firstCanonicalLSN = s.frontiers.visibleCommandLSN + 1
                · by_cases hLe : p.2.firstCanonicalLSN ≤ p.2.canonicalLSN
                  · exact ⟨hEq, hLe⟩
                  · exfalso
                    have hGt : p.2.firstCanonicalLSN > p.2.canonicalLSN := by omega
                    have hBad : (p.2.firstCanonicalLSN != s.frontiers.visibleCommandLSN + 1 ||
                        decide (p.2.firstCanonicalLSN > p.2.canonicalLSN)) = true := by simp [hGt]
                    simp [hNz, hBad] at hNotInv
                · exfalso
                  have hBad : (p.2.firstCanonicalLSN != s.frontiers.visibleCommandLSN + 1 ||
                      decide (p.2.firstCanonicalLSN > p.2.canonicalLSN)) = true := by simp [hEq]
                  simp [hNz, hBad] at hNotInv
              omega
          have hEC : p.2.canonicalLSN ≤
              (if p.2.canonicalLSN != 0 then p.2.canonicalLSN else s.frontiers.visibleCommandLSN) := by
            by_cases hZero : p.2.canonicalLSN = 0
            · simp [hZero]
            · simp [hZero]
          rcases h with ⟨⟨hSV, hSC, hWC⟩, hBnd, hHO⟩
          have hWF' : COWFrontiers.WellFormed { s.frontiers with
              visibleLogicalSeq := seq
              visibleCommandLSN := if p.2.canonicalLSN != 0 then p.2.canonicalLSN else s.frontiers.visibleCommandLSN } :=
            ⟨Nat.le_trans hSV hVLe, Nat.le_trans hSC hCLe, Nat.le_trans hWC hCLe⟩
          let e1 : AcceptedEntry := { p.2 with
            rootNeutral := rn
            custodyId := cid
            releaseFail := (cid != 0) && rf
            logicalSeq := seq
            installed := true }
          let s1p := { s with entries := setEntry s.entries p.1 e1, poison := none }
          have hS3 : FrontiersInv { (orderEntry s1p p.1 e1).1 with
              frontiers := { (orderEntry s1p p.1 e1).1.frontiers with
                visibleLogicalSeq := seq
                visibleCommandLSN := if (orderEntry s1p p.1 e1).2.canonicalLSN != 0
                  then (orderEntry s1p p.1 e1).2.canonicalLSN
                  else (orderEntry s1p p.1 e1).1.frontiers.visibleCommandLSN } } := by
            have hOrdF : (orderEntry s1p p.1 e1).1.frontiers = s.frontiers :=
              (orderEntry_poison_sealed _ _ _).2
            have hOrdE2 : (orderEntry s1p p.1 e1).2.canonicalLSN = p.2.canonicalLSN := by
              unfold orderEntry; split <;> rfl
            rw [hOrdF, hOrdE2]
            refine ⟨hWF', ?_, ?_⟩
            · intro x hx hInst
              have hMem1 : x ∈ setEntry s.entries p.1 e1 ∨ x = { e1 with ordered := true } := by
                unfold orderEntry at hx
                split at hx
                · exact Or.inl hx
                · exact mem_setEntry hx
              rcases hMem1 with hM1 | rfl
              · rcases mem_setEntry hM1 with hOld | rfl
                · have hB := hBnd x hOld hInst
                  exact ⟨Nat.le_trans hB.1 hVLe, Nat.le_trans hB.2 hCLe⟩
                · exact ⟨Nat.le_refl _, hEC⟩
              · exact ⟨Nat.le_refl _, hEC⟩
            · intro x hx hH
              have hMem1 : x ∈ setEntry s.entries p.1 e1 ∨ x = { e1 with ordered := true } := by
                unfold orderEntry at hx
                split at hx
                · exact Or.inl hx
                · exact mem_setEntry hx
              rcases hMem1 with hM1 | rfl
              · rcases mem_setEntry hM1 with hOld | rfl
                · exact hHO x hOld hH
                · rfl
              · rfl
          have hCoalF : ∀ (m : AcceptedPrefixModel) (sl : Nat) (x : AcceptedEntry),
              FrontiersInv m →
              x.installed = true →
              x.logicalSeq ≤ m.frontiers.visibleLogicalSeq →
              x.canonicalLSN ≤ m.frontiers.visibleCommandLSN →
              FrontiersInv (coalesceCoveredTail m sl x) := by
            intro m sl x hm hxI hxV hxC
            simp only [coalesceCoveredTail]
            split
            · exact hm
            · split
              · exact hm
              · let prev := getEntry m.entries (m.order.getD (m.order.length - 2) 0)
                let prev' : AcceptedEntry := { prev with
                  rootNeutral := x.rootNeutral, custodyId := x.custodyId, releaseFail := x.releaseFail,
                  logicalSeq := x.logicalSeq, canonicalLSN := x.canonicalLSN, assigned := x.assigned,
                  uncertain := x.uncertain, installed := x.installed, walCompleted := x.walCompleted,
                  walStable := x.walStable, sealed := x.sealed }
                have hSt := setEntry_preserves_frontiersInv m (m.order.getD (m.order.length - 2) 0) prev' hm
                  (fun _ => ⟨hxV, hxC⟩) (fun _ => hxI)
                exact recycleSlot_preserves_frontiersInv { m with
                  entries := setEntry m.entries (m.order.getD (m.order.length - 2) 0) prev'
                  order := m.order.dropLast } sl x hSt
          have hOrdE2 : (orderEntry s1p p.1 e1).2.logicalSeq = seq ∧
              (orderEntry s1p p.1 e1).2.canonicalLSN = p.2.canonicalLSN ∧
              (orderEntry s1p p.1 e1).2.installed = true := by
            unfold orderEntry; split <;> exact ⟨rfl, rfl, rfl⟩
          have hOrdF2 : (orderEntry s1p p.1 e1).1.frontiers = s.frontiers :=
            (orderEntry_poison_sealed _ _ _).2
          exact hCoalF _ p.1 _ hS3 hOrdE2.2.2 (by rw [hOrdE2.1]; exact Nat.le_refl _)
            (by dsimp only; rw [hOrdE2.2.1, hOrdF2]; exact hEC)
  | observeStableWAL lsn =>
    simp only [stepAcceptedPrefix]
    rcases h with ⟨⟨hSV, hSC, hWC⟩, hBnd, hHO⟩
    split
    · exact ⟨⟨hSV, hSC, hWAL⟩, hBnd, hHO⟩
    · exact ⟨⟨hSV, hSC, hWC⟩, hBnd, hHO⟩
  | captureCut tv tc =>
    simp only [stepAcceptedPrefix]
    cases s.poison with
    | some _ => exact h
    | none =>
      dsimp only
      split
      · exact h
      · cases scanCutPrefix s.entries _ s.order 0 0 s.frontiers.sealed with
        | none => exact h
        | some res =>
          dsimp only
          split
          · exact h
          · split
            · exact setEntry_preserves_frontiersInv s (s.order.getD (res.1 - 1) 0)
                { getEntry s.entries (s.order.getD (res.1 - 1) 0) with boundary := true } h
                (fun hInst => by
                  dsimp only at hInst
                  rcases getEntry_mem_or_default s.entries (s.order.getD (res.1 - 1) 0) with hMem | hDef
                  · exact h.2.1 (getEntry s.entries (s.order.getD (res.1 - 1) 0)) hMem hInst
                  · rw [hDef] at hInst; exact absurd hInst Bool.false_ne_true)
                (fun hHO => by
                  dsimp only at hHO
                  rcases getEntry_mem_or_default s.entries (s.order.getD (res.1 - 1) 0) with hMem | hDef
                  · exact h.2.2 (getEntry s.entries (s.order.getD (res.1 - 1) 0)) hMem hHO
                  · rw [hDef] at hHO; exact absurd hHO Bool.false_ne_true)
            · exact h
  | completeHandoff cn ss asld _ _ =>
    simp only [stepAcceptedPrefix]
    split
    · exact h
    · cases s.activeCut with
      | none => exact h
      | some cut =>
        dsimp only
        split
        · exact h
        · cases hH : handoffSlice s.order ss cut.start (cut.count - cut.start) s.entries with
          | none => exact h
          | some ents1 =>
            have h1 := handoffSlice_preserves_frontiersInv _ _ _ _ s ents1 h hH
            have h2 : FrontiersInv { s with
                entries := if asld = true then observePhysicalSealEntries s.order ss ents1 else ents1
                activeCut := none } := by
              split
              · exact observePhysicalSealEntries_preserves_frontiersInv s.order ss { s with entries := ents1 } h1
              · exact h1
            dsimp only [drainSealedState]
            exact drainLoopAux_preserves_frontiersInv _ _ _ h2
  | abandonCut cn =>
    simp only [stepAcceptedPrefix]
    cases s.activeCut with
    | none => exact h
    | some cut =>
      dsimp only
      split
      · exact h
      · dsimp only [drainSealedState]
        exact drainLoopAux_preserves_frontiersInv _ _ _ h
  | observePhysicalSeal ss =>
    simp only [stepAcceptedPrefix]
    exact observePhysicalSealEntries_preserves_frontiersInv s.order ss s h
  | drainSealed =>
    simp only [stepAcceptedPrefix, drainSealedState]
    exact drainLoopAux_preserves_frontiersInv _ _ _ h
  | close =>
    simp only [stepAcceptedPrefix]
    split
    · exact h
    · dsimp only
      have hLoop := closeEntriesAux_preserves_frontiersInv s.entries.length 0
        { s with closed := true, activeCut := none } s.poison [] h
      split
      · exact hLoop
      · exact ⟨hLoop.1, (fun _ hx _ => by cases hx), (fun _ hx _ => by cases hx)⟩

/-- Multi-step safety theorem 5: across any WAL-ordered trace starting from a
    well-formed initial frontier (`initial.WellFormed`), the frontiers remain
    well-formed (`S.logicalSequence ≤ V ∧ S.canonicalLSN ≤ C ∧ W ≤ C`). -/
theorem accepted_trace_frontiers_well_formed
    (cap : Nat) (initial : COWFrontiers) (ops : List AcceptedOp)
    (hInitWF : initial.WellFormed)
    (hWAL : TraceWALOrdered (initAcceptedPrefixModel cap initial) ops) :
    (runAcceptedTrace (initAcceptedPrefixModel cap initial) ops).1.frontiers.WellFormed := by
  suffices ∀ (s : AcceptedPrefixModel) (ops : List AcceptedOp),
      FrontiersInv s → TraceWALOrdered s ops →
      FrontiersInv (runAcceptedTrace s ops).1 by
    have hInit : FrontiersInv (initAcceptedPrefixModel cap initial) := by
      refine ⟨hInitWF, ?_, ?_⟩
      · intro x hx hInst
        have hEq := List.eq_of_mem_replicate hx
        rw [hEq] at hInst; exact absurd hInst Bool.false_ne_true
      · intro x hx hH
        have hEq := List.eq_of_mem_replicate hx
        rw [hEq] at hH; exact absurd hH Bool.false_ne_true
    exact (this (initAcceptedPrefixModel cap initial) ops hInit hWAL).1
  intro s ops
  induction ops generalizing s with
  | nil => intro h _; exact h
  | cons op rest ih =>
    intro h hW
    unfold runAcceptedTrace
    exact ih (stepAcceptedPrefix s op).state
      (stepAcceptedPrefix_preserves_frontiersInv s op h hW.1) hW.2

/-! ### Oracle JSON Codec & Handler (`domain = "cow_prefix"`, `op = "run_trace"`) -/

private def maxUInt64Nat : Nat := (1 <<< 64) - 1

/-- Upper bound on oracle trace `capacity` to prevent unbounded slot-list
    allocation (`List.replicate (capacity + 1)`) from untrusted JSON inputs. -/
private def maxOracleCapacity : Nat := 4096

/-- Upper bound on oracle trace operation count so oversized inputs fail fast
    before allocating or stepping the state machine. -/
private def maxOracleOps : Nat := 10000

/-- Upper bound on total oracle trace work (`capacity * ops.length`) so wide
    queues paired with long traces fail fast before risking the bridge timeout. -/
private def maxOracleWork : Nat := 600000

private def parseOptUInt64 (j : OracleJSON.Json) (k : String) : Except String (Option Nat) :=
  match j.getObjVal? k with
  | none => .ok none
  | some .null => .ok none
  | some v =>
    match v.getNat? with
    | none => .error s!"field '{k}' must be a non-negative integer"
    | some n =>
      if n > maxUInt64Nat then
        .error s!"field '{k}' exceeds uint64 max ({maxUInt64Nat})"
      else
        .ok (some n)

private def parseUInt64Def (j : OracleJSON.Json) (k : String) (d : Nat := 0) : Except String Nat :=
  match parseOptUInt64 j k with
  | .error e => .error e
  | .ok (some n) => .ok n
  | .ok none => .ok d

private def parseBoolDef (j : OracleJSON.Json) (k : String) (d : Bool := false) : Except String Bool :=
  match j.getObjVal? k with
  | none => .ok d
  | some .null => .ok d
  | some v =>
    match v.getBool? with
    | some b => .ok b
    | none => .error s!"field '{k}' must be a boolean"

private def parseOp (j : OracleJSON.Json) : Except String AcceptedOp := do
  let opName ← match j.getObjVal? "op" >>= OracleJSON.Json.getStr? with
    | some s => .ok s
    | none => .error "missing 'op' string"
  match opName with
  | "reserve" =>
    let maint ← parseBoolDef j "maintenance"
    .ok (.reserve maint)
  | "cancel" =>
    let tn ← parseUInt64Def j "ticket_nonce"
    .ok (.cancel tn)
  | "record_assigned" =>
    let tn ← parseUInt64Def j "ticket_nonce"
    let firstLSN ← parseUInt64Def j "first_lsn"
    let lastLSN ← parseUInt64Def j "last_lsn"
    let appendErr ← parseBoolDef j "append_err"
    let stable ← parseBoolDef j "stable"
    .ok (.recordAssigned tn firstLSN lastLSN appendErr stable)
  | "install" =>
    let tn ← parseUInt64Def j "ticket_nonce"
    let seq ← parseUInt64Def j "seq"
    let rootNeutral ← parseBoolDef j "root_neutral"
    let custodyId ← parseUInt64Def j "custody_id"
    let releaseFail ← parseBoolDef j "release_fail"
    .ok (.install tn seq rootNeutral custodyId releaseFail)
  | "observe_stable_wal" =>
    let lsn ← parseUInt64Def j "lsn"
    .ok (.observeStableWAL lsn)
  | "capture_cut" =>
    let tv ← parseUInt64Def j "through_v"
    let tc ← parseUInt64Def j "through_c"
    .ok (.captureCut tv tc)
  | "complete_handoff" =>
    let cn ← parseUInt64Def j "cut_nonce"
    let ss ← parseUInt64Def j "seal_seq"
    let asld ← parseBoolDef j "already_sealed"
    let rtSeq ← parseOptUInt64 j "receipt_through_seq"
    let rtLSN ← parseOptUInt64 j "receipt_through_lsn"
    .ok (.completeHandoff cn ss asld rtSeq rtLSN)
  | "abandon_cut" =>
    let cn ← parseUInt64Def j "cut_nonce"
    .ok (.abandonCut cn)
  | "observe_physical_seal" =>
    let ss ← parseUInt64Def j "seal_seq"
    .ok (.observePhysicalSeal ss)
  | "drain_sealed" => .ok .drainSealed
  | "close" => .ok .close
  | other => .error s!"unknown cow_prefix trace op: {other}"

def encodeStepObs (res : AcceptedStepResult) : OracleJSON.Json :=
  let f := res.state.frontiers
  .obj [
    ("err", .str res.err.toStr),
    ("v", .num (Int.ofNat f.visibleLogicalSeq)),
    ("c", .num (Int.ofNat f.visibleCommandLSN)),
    ("w", .num (Int.ofNat f.stableWALCSN)),
    ("s_seq", .num (Int.ofNat f.sealed.logicalSequence)),
    ("s_lsn", .num (Int.ofNat f.sealed.canonicalLSN)),
    ("pending", .num (Int.ofNat res.state.order.length)),
    ("poisoned", .bool res.state.poison.isSome),
    ("active_cut_present", .bool res.state.activeCut.isSome),
    ("released", .arr (res.released.map (fun cid => .num (Int.ofNat cid))))
  ]

/-- Tail-recursive oracle runner that encodes each step's scalar JSON
    observation immediately and drops the intermediate `AcceptedPrefixModel`
    state before advancing, reversing the accumulator once at the end. -/
def runAcceptedTraceObsAux (st : AcceptedPrefixModel) :
    List AcceptedOp → List OracleJSON.Json → List OracleJSON.Json
  | [], acc => acc.reverse
  | op :: rest, acc =>
    let res := stepAcceptedPrefix st op
    let obs := encodeStepObs res
    runAcceptedTraceObsAux res.state rest (obs :: acc)

def runAcceptedTraceObs (st : AcceptedPrefixModel) (ops : List AcceptedOp) :
    List OracleJSON.Json :=
  runAcceptedTraceObsAux st ops []

private theorem runAcceptedTraceObsAux_eq (st : AcceptedPrefixModel) :
    ∀ (ops : List AcceptedOp) (acc : List OracleJSON.Json),
      runAcceptedTraceObsAux st ops acc =
        acc.reverse ++ (runAcceptedTrace st ops).2.map encodeStepObs
  | [], acc => by
    simp [runAcceptedTraceObsAux, runAcceptedTrace]
  | op :: rest, acc => by
    simp only [runAcceptedTraceObsAux, runAcceptedTrace, List.map_cons]
    rw [runAcceptedTraceObsAux_eq (stepAcceptedPrefix st op).state rest
      (encodeStepObs (stepAcceptedPrefix st op) :: acc)]
    simp [List.reverse_cons, List.append_assoc]

/-- The tail-recursive observation-encoding oracle runner produces the exact
    same JSON step observations as mapping `encodeStepObs` over the
    theorem-bearing `runAcceptedTrace` specification. -/
theorem runAcceptedTraceObs_eq_map_encodeStepObs
    (st : AcceptedPrefixModel) (ops : List AcceptedOp) :
    runAcceptedTraceObs st ops = (runAcceptedTrace st ops).2.map encodeStepObs := by
  simp [runAcceptedTraceObs, runAcceptedTraceObsAux_eq]

private def validateOracleOpsLength (opsJson : List OracleJSON.Json) : Except String Unit :=
  if opsJson.length > maxOracleOps then
    .error s!"ops length exceeds maximum ({maxOracleOps})"
  else
    .ok ()

private def validateOracleWork (cap opsLen : Nat) : Except String Unit :=
  if cap * opsLen > maxOracleWork then
    .error s!"trace work (capacity * ops) exceeds maximum ({maxOracleWork})"
  else
    .ok ()

private def validateOracleCapacity (payload : OracleJSON.Json) : Except String Nat :=
  match payload.getObjVal? "capacity" >>= OracleJSON.Json.getNat? with
  | none => .error "missing or invalid 'capacity'"
  | some n =>
    if n == 0 then
      .error "capacity must be > 0"
    else if n > maxOracleCapacity then
      .error s!"capacity exceeds maximum ({maxOracleCapacity})"
    else
      .ok n

private def parseInitialObj (payload : OracleJSON.Json) : Except String OracleJSON.Json :=
  match payload.getObjVal? "initial" with
  | none => .ok (.obj [])
  | some .null => .ok (.obj [])
  | some j@(.obj _) => .ok j
  | some _ => .error "'initial' must be an object"

private def validateInitialFrontiers (initial : COWFrontiers) : Except String Unit :=
  if initial.sealed.logicalSequence > initial.visibleLogicalSeq then
    .error "invalid initial frontiers: s_seq > v"
  else if initial.sealed.canonicalLSN > initial.visibleCommandLSN then
    .error "invalid initial frontiers: s_lsn > c"
  else
    .ok ()

def COWFrontiers.handleOracle (op : String) (payload : OracleJSON.Json) :
    Except String OracleJSON.Json := do
  match op with
  | "run_trace" =>
    let cap ← validateOracleCapacity payload
    let initObj ← parseInitialObj payload
    let initV ← parseUInt64Def initObj "v"
    let initC ← parseUInt64Def initObj "c"
    let initW ← parseUInt64Def initObj "w"
    let initSSeq ← parseUInt64Def initObj "s_seq"
    let initSLSN ← parseUInt64Def initObj "s_lsn"
    let initial : COWFrontiers := {
      visibleLogicalSeq := initV
      visibleCommandLSN := initC
      stableWALCSN := initW
      sealed := {
        logicalSequence := initSSeq
        canonicalLSN := initSLSN
      }
    }
    validateInitialFrontiers initial
    let opsJson ← match payload.getObjVal? "ops" >>= OracleJSON.Json.getArr? with
      | some xs => .ok xs
      | none => .error "missing or invalid 'ops' array"
    validateOracleOpsLength opsJson
    validateOracleWork cap opsJson.length
    let ops ← opsJson.mapM parseOp
    let s0 := initAcceptedPrefixModel cap initial
    let stepObs := runAcceptedTraceObs s0 ops
    .ok (.obj [("steps", .arr stepObs)])
  | _ => .error s!"unsupported cow_prefix op: {op}"

end TreeDBProofs

#print axioms TreeDBProofs.cow_frontier_hierarchy_preserved
#print axioms TreeDBProofs.cow_seal_preserves_exact_endpoint
#print axioms TreeDBProofs.cow_frontier_allows_root_neutral_and_physical_seal
#print axioms TreeDBProofs.cow_prefix_retire_no_data_loss
#print axioms TreeDBProofs.accepted_trace_never_retires_unsealed
#print axioms TreeDBProofs.accepted_trace_never_drains_during_active_cut
#print axioms TreeDBProofs.accepted_trace_poison_freezes_seal_and_prevents_double_release
#print axioms TreeDBProofs.accepted_trace_no_duplicate_custody_release
#print axioms TreeDBProofs.accepted_trace_frontiers_well_formed
#print axioms TreeDBProofs.runAcceptedTraceObs_eq_map_encodeStepObs
