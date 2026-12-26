/-
  TreeDB Adaptive Height-1 Twig-Log Delta Slice Protocol Proofs (`#1446`)
  =======================================================================
  Models the 1-level adaptive lambda-gated Twig-Log delta overlay in split
  `leaf_vlog` mode (`internal/node/twig_meta.go`, `internal/zipper/twig_log.go`,
  `internal/tree/twig_read.go`, `engine/db/twig_drain.go`):

    - 4-run delta overlay (`run[3] > run[2] > run[1] > run[0] > base`),
      chronological minor-slot selection (`nextEmptyMinorRunSlot` over `{1,2,3}`
      strictly above occupied minor runs; never direct-appending to `run[0]`),
    - `{2, 1}` minor-suffix folding and deduplicated `run[0]` major folding
      (`TwigMaxRun0Pages = 132`, `TwigMaxMinorPages = 16`,
       `drainThreshold = max(1600, 8 * childCount)`),
    - exact binary search `findChildRange` over monotonic `[firstChild, lastChild]`
      descriptors,
    - synchronous bounded drain equivalence (`drainToBase`) and tombstone
      annihilation, and
    - 2-page `[TwigMeta, TwigBloom]` + `run[0..3]` `LeafLogPtr` walker
      reachability retention.

  Pure Lean 4 core (zero Mathlib, zero `sorry`, zero `admit`, zero custom
  axioms; compiles cleanly under `warningAsError = true`).
-/

import TreedbProofs.OracleJSON

namespace TreeDBProofs

/-! ## 1. Constants & Core Overlay Data Model -/

/-- Minimum children in a clean height-1 twig eligible for Twig-Log absorption. -/
def twigMinChildren : Nat := 16

/-- Clean direct bypass factor (`len(ops) >= 3 * touchedChildren`). -/
def twigDirectBypassLambda : Nat := 3

/-- Drain threshold multiplier (`max(1600, 8 * childCount)`). -/
def twigDrainLambda : Nat := 8

/-- Minimum key drain threshold for small height-1 twigs. -/
def twigMinDrainKeys : Nat := 1600

/-- Maximum 4 KiB delta pages in `run[0]` (`TwigMaxRun0Pages`). -/
def twigMaxRun0Pages : Nat := 132

/-- Maximum 4 KiB delta pages in each minor run `run[1..3]` (`TwigMaxMinorPages`). -/
def twigMaxMinorPages : Nat := 16

/-- Matches `twigDrainThreshold(childCount)` in `internal/zipper/twig_log.go`. -/
def twigDrainThreshold (childCount : Nat) : Nat :=
  let t := twigDrainLambda * childCount
  if t < twigMinDrainKeys then twigMinDrainKeys else t

/-- Delta operation stored inside a Twig-Log delta leaf page. -/
inductive TwigOpVal where
  | put (v : Nat)
  | del
  deriving DecidableEq, Repr

/-- Keyed delta entry inside a delta run. -/
structure TwigEntry where
  key : Nat
  val : TwigOpVal
  deriving DecidableEq, Repr

abbrev TwigRun := List TwigEntry
abbrev BaseLeafMap := List (Nat × Nat)

/-- Left-biased Option coalescing (`some x` shadows `y`). -/
def optOr {α : Type} : Option α → Option α → Option α
  | some x, _ => some x
  | none,   y => y

private theorem optOr_assoc {α : Type} (a b c : Option α) :
    optOr (optOr a b) c = optOr a (optOr b c) := by
  cases a <;> rfl

private theorem optOr_none_left {α : Type} (a : Option α) : optOr none a = a := rfl

private theorem optOr_none_right {α : Type} (a : Option α) : optOr a none = a := by
  cases a <;> rfl

/-- Point lookup in a single delta run (first matching key wins). -/
def lookupRun : TwigRun → Nat → Option TwigOpVal
  | [], _ => none
  | e :: rest, k => if e.key == k then some e.val else lookupRun rest k

/-- Point lookup in base leaves (first matching key wins). -/
def lookupBase : BaseLeafMap → Nat → Option Nat
  | [], _ => none
  | (bk, bv) :: rest, k => if bk == k then some bv else lookupBase rest k

private theorem lookupRun_append (xs ys : TwigRun) (k : Nat) :
    lookupRun (xs ++ ys) k = optOr (lookupRun xs k) (lookupRun ys k) := by
  induction xs with
  | nil => rfl
  | cons e rest ih =>
    simp only [List.cons_append, lookupRun]
    by_cases h : (e.key == k) = true
    · simp [h, optOr]
    · simp [h, ih]

private def dedupRunAux (seen : List Nat) : TwigRun → TwigRun
  | [] => []
  | e :: rest =>
    if e.key ∈ seen then
      dedupRunAux seen rest
    else
      e :: dedupRunAux (e.key :: seen) rest

/-- Deduplicates a delta run preserving first-occurrence (newest-wins) semantics. -/
def dedupRun (r : TwigRun) : TwigRun :=
  dedupRunAux [] r

private theorem lookupRun_dedupRunAux (seen : List Nat) (r : TwigRun) (k : Nat)
    (hNotSeen : k ∉ seen) :
    lookupRun (dedupRunAux seen r) k = lookupRun r k := by
  induction r generalizing seen with
  | nil => rfl
  | cons e rest ih =>
    simp only [dedupRunAux, lookupRun]
    by_cases hek : (e.key == k) = true
    · have hEq : e.key = k := beq_iff_eq.mp hek
      subst hEq
      simp only [hNotSeen, ↓reduceIte, lookupRun, beq_self_eq_true]
    · have hNe : e.key ≠ k := fun h => hek (beq_iff_eq.mpr h)
      by_cases hSeen : e.key ∈ seen
      · simp only [hSeen, ↓reduceIte, hek, Bool.false_eq_true, ih seen hNotSeen]
      · have hNotSeen' : k ∉ e.key :: seen := by
          intro hMem
          cases List.mem_cons.mp hMem with
          | inl hEq => exact hNe hEq.symm
          | inr hIn => exact hNotSeen hIn
        simp only [hSeen, ↓reduceIte, lookupRun, hek, Bool.false_eq_true, ih (e.key :: seen) hNotSeen']

private theorem lookupRun_dedupRun (r : TwigRun) (k : Nat) :
    lookupRun (dedupRun r) k = lookupRun r k :=
  lookupRun_dedupRunAux [] r k (by simp)

/-- Merges `newer` over `older` with strict newest-wins deduplication. -/
def mergeDeltaRuns (newer older : TwigRun) : TwigRun :=
  dedupRun (newer ++ older)

private theorem lookupRun_mergeDeltaRuns (newer older : TwigRun) (k : Nat) :
    lookupRun (mergeDeltaRuns newer older) k = optOr (lookupRun newer k) (lookupRun older k) := by
  unfold mergeDeltaRuns
  rw [lookupRun_dedupRun, lookupRun_append]

/-- 4-run delta overlay attached to a dirty height-1 twig (`run3` newest .. `run0` major). -/
structure TwigRuns where
  run0 : TwigRun := []
  run1 : TwigRun := []
  run2 : TwigRun := []
  run3 : TwigRun := []
  deriving DecidableEq, Repr

def TwigRuns.totalKeys (runs : TwigRuns) : Nat :=
  runs.run0.length + runs.run1.length + runs.run2.length + runs.run3.length

/-- Overlay delta lookup probing strictly newest-to-oldest (`run3 > run2 > run1 > run0`). -/
def lookupOverlayDelta (runs : TwigRuns) (k : Nat) : Option TwigOpVal :=
  optOr (lookupRun runs.run3 k)
    (optOr (lookupRun runs.run2 k)
      (optOr (lookupRun runs.run1 k) (lookupRun runs.run0 k)))

/-- Resolves an overlay delta lookup over the base leaf map (`del` annihilates base). -/
def evalOpOverBase (op : Option TwigOpVal) (base : BaseLeafMap) (k : Nat) : Option Nat :=
  match op with
  | some (.put v) => some v
  | some .del     => none
  | none          => lookupBase base k

/-- Complete point lookup on a height-1 twig (`run[3..0]` over `base`). -/
def lookupOverlay (runs : TwigRuns) (base : BaseLeafMap) (k : Nat) : Option Nat :=
  evalOpOverBase (lookupOverlayDelta runs k) base k

/-! ## 2. Base-Leaf Drain Semantics -/

def removeBaseKey (k : Nat) : BaseLeafMap → BaseLeafMap
  | [] => []
  | (bk, bv) :: rest =>
    if bk == k then removeBaseKey k rest else (bk, bv) :: removeBaseKey k rest

private theorem lookupBase_removeBaseKey_eq (k : Nat) (b : BaseLeafMap) :
    lookupBase (removeBaseKey k b) k = none := by
  induction b with
  | nil => rfl
  | cons p rest ih =>
    rcases p with ⟨bk, bv⟩
    simp only [removeBaseKey]
    by_cases h : (bk == k) = true
    · simp [h, ih]
    · simp [h, lookupBase, ih]

private theorem lookupBase_removeBaseKey_ne (k1 k2 : Nat) (b : BaseLeafMap)
    (hne : (k1 == k2) = false) :
    lookupBase (removeBaseKey k1 b) k2 = lookupBase b k2 := by
  induction b with
  | nil => rfl
  | cons p rest ih =>
    rcases p with ⟨bk, bv⟩
    simp only [removeBaseKey, lookupBase]
    by_cases h1 : (bk == k1) = true
    · have hEq1 : bk = k1 := beq_iff_eq.mp h1
      subst hEq1
      simp [hne, ih]
    · simp [h1, lookupBase, ih]

def applyEntryToBase (e : TwigEntry) (base : BaseLeafMap) : BaseLeafMap :=
  match e.val with
  | .put v => (e.key, v) :: removeBaseKey e.key base
  | .del   => removeBaseKey e.key base

/-- Applies a deduplicated delta run (newest-first) onto `base`. -/
def applyDeltaToBase : TwigRun → BaseLeafMap → BaseLeafMap
  | [], base => base
  | e :: rest, base => applyEntryToBase e (applyDeltaToBase rest base)

private theorem lookupBase_applyDeltaToBase (d : TwigRun) (base : BaseLeafMap) (k : Nat) :
    lookupBase (applyDeltaToBase d base) k = evalOpOverBase (lookupRun d k) base k := by
  induction d with
  | nil => rfl
  | cons e rest ih =>
    rcases e with ⟨ek, ev⟩
    simp only [applyDeltaToBase, lookupRun]
    by_cases h : (ek == k) = true
    · have hEq : ek = k := beq_iff_eq.mp h
      subst hEq
      cases ev with
      | put v =>
        simp [applyEntryToBase, lookupBase, evalOpOverBase]
      | del =>
        simp [applyEntryToBase, evalOpOverBase, lookupBase_removeBaseKey_eq]
    · have hFalse : (ek == k) = false := Bool.eq_false_iff.mpr h
      cases ev with
      | put v =>
        simp [applyEntryToBase, lookupBase, hFalse, lookupBase_removeBaseKey_ne, ih]
      | del =>
        simp [applyEntryToBase, hFalse, lookupBase_removeBaseKey_ne, ih]

/-- Merges all 4 runs with precedence `run3 > run2 > run1 > run0`. -/
def mergedAllRuns (runs : TwigRuns) : TwigRun :=
  mergeDeltaRuns runs.run3 (mergeDeltaRuns runs.run2 (mergeDeltaRuns runs.run1 runs.run0))

private theorem lookupRun_mergedAllRuns (runs : TwigRuns) (k : Nat) :
    lookupRun (mergedAllRuns runs) k = lookupOverlayDelta runs k := by
  unfold mergedAllRuns lookupOverlayDelta
  rw [lookupRun_mergeDeltaRuns, lookupRun_mergeDeltaRuns, lookupRun_mergeDeltaRuns]

/-- Synchronous base-leaf drain merging `run[3..0]` into `base`. -/
def drainToBase (runs : TwigRuns) (base : BaseLeafMap) : BaseLeafMap :=
  applyDeltaToBase (mergedAllRuns runs) base

/-! ## 3. Chronological Minor-Slot Placement, Tiered Folding & State Machine -/

/-- Exact model of `nextEmptyMinorRunSlot` in `internal/zipper/twig_log.go`:
    selects the lowest minor run slot `r ∈ {1, 2, 3}` strictly above all
    currently occupied minor runs, or `none` if `run[3]` is occupied.
    Never returns `0` (direct append to `run[0]` is forbidden). -/
def nextEmptyMinorRunSlot (runs : TwigRuns) : Option Nat :=
  if !runs.run3.isEmpty then none
  else if !runs.run2.isEmpty then some 3
  else if !runs.run1.isEmpty then some 2
  else some 1

/-- Places pre-deduplicated `ops` into minor slot `slot ∈ {1, 2, 3}`. -/
def placeInMinorSlot (runs : TwigRuns) (slot : Nat) (ops : TwigRun) : TwigRuns :=
  match slot with
  | 1 => { runs with run1 := ops }
  | 2 => { runs with run2 := ops }
  | 3 => { runs with run3 := ops }
  | _ => runs

/-- Minor-suffix fold for `fromRun = 2`: merges `ops > run3 > run2` into `run2`
    and clears `run3`, leaving `run0` and `run1` untouched. -/
def foldMinorSuffix2 (runs : TwigRuns) (ops : TwigRun) : TwigRuns :=
  let merged := mergeDeltaRuns ops (mergeDeltaRuns runs.run3 runs.run2)
  { runs with run2 := merged, run3 := [] }

/-- Minor-suffix fold for `fromRun = 1`: merges `ops > run3 > run2 > run1` into
    `run1` and clears `run2..3`, leaving `run0` untouched. -/
def foldMinorSuffix1 (runs : TwigRuns) (ops : TwigRun) : TwigRuns :=
  let merged := mergeDeltaRuns ops (mergeDeltaRuns runs.run3 (mergeDeltaRuns runs.run2 runs.run1))
  { runs with run1 := merged, run2 := [], run3 := [] }

/-- Major fold into `run0`: merges `ops > run3 > run2 > run1 > run0` into `run0`
    and clears `run1..3`. -/
def foldMajorRun0 (runs : TwigRuns) (ops : TwigRun) : TwigRuns :=
  let merged := mergeDeltaRuns ops (mergedAllRuns runs)
  { run0 := merged, run1 := [], run2 := [], run3 := [] }

/-- Page-count estimator (`ceil(len / maxKeysPerPage)`, `0` for empty run). -/
def pagesForKeys (maxKeysPerPage : Nat) (nKeys : Nat) : Nat :=
  let cap := if maxKeysPerPage == 0 then 1 else maxKeysPerPage
  if nKeys == 0 then 0 else (nKeys + cap - 1) / cap

/-- Observable transition action emitted by `stepTwigApply`. -/
inductive TwigApplyAction where
  | noop
  | cleanBypass
  | minorAppend (slot : Nat)
  | minorFold (fromRun : Nat)
  | majorFold
  | drained
  deriving DecidableEq, Repr

def TwigApplyAction.toStr : TwigApplyAction → String
  | .noop            => "noop"
  | .cleanBypass     => "clean_bypass"
  | .minorAppend s   => s!"minor_append_{s}"
  | .minorFold r     => s!"minor_fold_{r}"
  | .majorFold       => "major_fold"
  | .drained         => "drained"

/-- Complete state of a single height-1 twig. -/
structure TwigState where
  childCount : Nat := 328
  dirty      : Bool := false
  runs       : TwigRuns := {}
  base       : BaseLeafMap := []
  deriving DecidableEq, Repr

/-- Input batch applied to a height-1 twig. -/
structure TwigBatchInput where
  ops             : TwigRun := []
  touchedChildren : Nat := 0
  eligible        : Bool := true
  hasPrefixSlack  : Bool := true
  deriving DecidableEq, Repr

/-- Reachability & page-capacity invariant for a height-1 twig state. -/
def TwigStateWF (maxKeysPerPage : Nat) (st : TwigState) : Prop :=
  if st.dirty then
    pagesForKeys maxKeysPerPage st.runs.run0.length ≤ twigMaxRun0Pages ∧
    pagesForKeys maxKeysPerPage st.runs.run1.length ≤ twigMaxMinorPages ∧
    pagesForKeys maxKeysPerPage st.runs.run2.length ≤ twigMaxMinorPages ∧
    pagesForKeys maxKeysPerPage st.runs.run3.length ≤ twigMaxMinorPages ∧
    st.runs.totalKeys < twigDrainThreshold st.childCount
  else
    st.runs = {}

/-- Exact transition model of `Zipper.tryHandleHeight1Twig` (`internal/zipper/twig_log.go`):
    clean bypass (`lambda >= 3`), chronological minor append into `{1,2,3}`,
    `{2, 1}` minor-suffix fold, deduplicated `run[0]` major fold (`<= 132` pages),
    and bounded drain (`>= max(1600, 8*childCount)` keys or `> 132` pages). -/
def stepTwigApply (maxKeysPerPage : Nat) (st : TwigState) (inp : TwigBatchInput) :
    (TwigState × TwigApplyAction) :=
  if inp.ops.isEmpty then
    (st, .noop)
  else
    let cleanOps := dedupRun inp.ops
    let drainThresh := twigDrainThreshold st.childCount
    if !st.dirty then
      let directBypass :=
        !inp.eligible ||
        !inp.hasPrefixSlack ||
        st.childCount < twigMinChildren ||
        (inp.touchedChildren > 0 && inp.ops.length ≥ twigDirectBypassLambda * inp.touchedChildren) ||
        cleanOps.length ≥ drainThresh ||
        pagesForKeys maxKeysPerPage cleanOps.length > twigMaxMinorPages
      if directBypass then
        ({ st with dirty := false, runs := {}, base := applyDeltaToBase cleanOps st.base }, .cleanBypass)
      else
        let runs' : TwigRuns := { run1 := cleanOps }
        ({ st with dirty := true, runs := runs' }, .minorAppend 1)
    else if !inp.eligible then
      let merged := mergeDeltaRuns cleanOps (mergedAllRuns st.runs)
      ({ st with dirty := false, runs := {}, base := applyDeltaToBase merged st.base }, .drained)
    else
      let totalProjected := st.runs.totalKeys + cleanOps.length
      -- Path A: Minor blind append into lowest empty minor slot strictly above occupied minor runs.
      let pathA : Option (TwigState × TwigApplyAction) :=
        if totalProjected < drainThresh then
          match nextEmptyMinorRunSlot st.runs with
          | some slot =>
            if pagesForKeys maxKeysPerPage cleanOps.length ≤ twigMaxMinorPages then
              let runs' := placeInMinorSlot st.runs slot cleanOps
              if runs'.totalKeys < drainThresh then
                some ({ st with dirty := true, runs := runs' }, .minorAppend slot)
              else
                none
            else
              none
          | none => none
        else
          none
      match pathA with
      | some res => res
      | none =>
        -- Path A2: Tiered minor-only suffix fold across `fromRun ∈ {2, 1}`.
        let p2 := pagesForKeys maxKeysPerPage st.runs.run2.length
        let p3 := pagesForKeys maxKeysPerPage st.runs.run3.length
        let p1 := pagesForKeys maxKeysPerPage st.runs.run1.length
        let pathA2_2 : Option (TwigState × TwigApplyAction) :=
          if totalProjected < drainThresh && (p2 + p3 > 0) && (p2 + p3 < twigMaxMinorPages) then
            let runs' := foldMinorSuffix2 st.runs cleanOps
            if pagesForKeys maxKeysPerPage runs'.run2.length ≤ twigMaxMinorPages &&
               runs'.totalKeys < drainThresh then
              some ({ st with dirty := true, runs := runs' }, .minorFold 2)
            else
              none
          else
            none
        match pathA2_2 with
        | some res => res
        | none =>
          let pathA2_1 : Option (TwigState × TwigApplyAction) :=
            if totalProjected < drainThresh && (p1 + p2 + p3 > 0) && (p1 + p2 + p3 < twigMaxMinorPages) then
              let runs' := foldMinorSuffix1 st.runs cleanOps
              if pagesForKeys maxKeysPerPage runs'.run1.length ≤ twigMaxMinorPages &&
                 runs'.totalKeys < drainThresh then
                some ({ st with dirty := true, runs := runs' }, .minorFold 1)
              else
                none
            else
              none
          match pathA2_1 with
          | some res => res
          | none =>
            -- Path B: Deduplicated minor-to-major fold into `run[0]` (<= 132 pages, < drainThresh).
            let merged := mergeDeltaRuns cleanOps (mergedAllRuns st.runs)
            if merged.length < drainThresh &&
               pagesForKeys maxKeysPerPage merged.length ≤ twigMaxRun0Pages then
              let runs' : TwigRuns := { run0 := merged }
              ({ st with dirty := true, runs := runs' }, .majorFold)
            else
              -- Path C: Bounded Twig Drain into clean base leaves.
              ({ st with dirty := false, runs := {}, base := applyDeltaToBase merged st.base }, .drained)

/-! ## 4. Monotonic Child-Span Binary Search (`TwigMetaView.FindChildRange`) -/

/-- Child-index span `[firstChild, lastChild]` for one delta page descriptor. -/
structure ChildSpan where
  firstChild : Nat
  lastChild  : Nat
  deriving DecidableEq, Repr

private def defaultSpan : ChildSpan := { firstChild := 0, lastChild := 0 }

/-- Monotonicity invariant maintained by `appendTwigDeltaRun` across all delta
    pages within a single run: each page has `firstChild ≤ lastChild`, and both
    `firstChild` and `lastChild` are non-decreasing across page indices. -/
def MonotonicSpans (descs : List ChildSpan) : Prop :=
  (∀ i, i < descs.length →
    (descs.getD i defaultSpan).firstChild ≤ (descs.getD i defaultSpan).lastChild) ∧
  (∀ i j, i ≤ j → j < descs.length →
    (descs.getD i defaultSpan).firstChild ≤ (descs.getD j defaultSpan).firstChild ∧
    (descs.getD i defaultSpan).lastChild ≤ (descs.getD j defaultSpan).lastChild)

/-- Exact binary search for lower bound: first `p ∈ [l, h]` with `lastChild ≥ childIdx`. -/
def lowerBoundLastChild (descs : List ChildSpan) (childIdx : Nat) (l h : Nat) : Nat :=
  if _hlt : l < h then
    let mid := (l + h) / 2
    if (descs.getD mid defaultSpan).lastChild < childIdx then
      lowerBoundLastChild descs childIdx (mid + 1) h
    else
      lowerBoundLastChild descs childIdx l mid
  else
    l
termination_by h - l

/-- Exact binary search for upper bound: first `p ∈ [l, h]` with `firstChild > childIdx`. -/
def upperBoundFirstChild (descs : List ChildSpan) (childIdx : Nat) (l h : Nat) : Nat :=
  if _hlt : l < h then
    let mid := (l + h) / 2
    if (descs.getD mid defaultSpan).firstChild ≤ childIdx then
      upperBoundFirstChild descs childIdx (mid + 1) h
    else
      upperBoundFirstChild descs childIdx l mid
  else
    l
termination_by h - l

/-- Exact model of `TwigMetaView.FindChildRange` (`internal/node/twig_meta.go`). -/
def findChildRange (descs : List ChildSpan) (childIdx : Nat) : (Nat × Nat) :=
  let n := descs.length
  if n == 0 then
    (0, 0)
  else
    let lo := lowerBoundLastChild descs childIdx 0 n
    let hi := upperBoundFirstChild descs childIdx lo n
    (lo, hi)

-- Clean well-founded induction proofs for `lowerBoundLastChild` and `upperBoundFirstChild`:

private theorem lowerBoundLastChild_wf (descs : List ChildSpan) (childIdx : Nat)
    (hMono : MonotonicSpans descs) (l h : Nat)
    (hLH : l ≤ h) (hLen : h ≤ descs.length)
    (hLeft : ∀ i, i < l → (descs.getD i defaultSpan).lastChild < childIdx)
    (hRight : ∀ i, h ≤ i → i < descs.length → childIdx ≤ (descs.getD i defaultSpan).lastChild) :
    lowerBoundLastChild descs childIdx l h ≤ descs.length ∧
    (∀ i, i < lowerBoundLastChild descs childIdx l h → (descs.getD i defaultSpan).lastChild < childIdx) ∧
    (∀ i, lowerBoundLastChild descs childIdx l h ≤ i → i < descs.length →
      childIdx ≤ (descs.getD i defaultSpan).lastChild) := by
  unfold lowerBoundLastChild
  by_cases hLt : l < h
  · simp only [hLt, ↓reduceDIte]
    have hMidGe : l ≤ (l + h) / 2 := by omega
    have hMidLt : (l + h) / 2 < h := by omega
    have hMidLen : (l + h) / 2 < descs.length := by omega
    by_cases hCmp : (descs.getD ((l + h) / 2) defaultSpan).lastChild < childIdx
    · simp only [hCmp, ↓reduceIte]
      have hLeft' : ∀ i, i < (l + h) / 2 + 1 → (descs.getD i defaultSpan).lastChild < childIdx := by
        intro i hi
        have hMon := (hMono.2 i ((l + h) / 2) (by omega) hMidLen).2
        omega
      exact lowerBoundLastChild_wf descs childIdx hMono ((l + h) / 2 + 1) h (by omega) hLen hLeft' hRight
    · simp only [hCmp, ↓reduceIte]
      have hRight' : ∀ i, (l + h) / 2 ≤ i → i < descs.length → childIdx ≤ (descs.getD i defaultSpan).lastChild := by
        intro i hi hILen
        have hMon := (hMono.2 ((l + h) / 2) i hi hILen).2
        omega
      exact lowerBoundLastChild_wf descs childIdx hMono l ((l + h) / 2) hMidGe (by omega) hLeft hRight'
  · simp only [hLt, ↓reduceDIte]
    have hEq : l = h := by omega
    subst hEq
    exact ⟨hLen, hLeft, hRight⟩
termination_by h - l

private theorem upperBoundFirstChild_wf (descs : List ChildSpan) (childIdx : Nat)
    (hMono : MonotonicSpans descs) (l h : Nat)
    (hLH : l ≤ h) (hLen : h ≤ descs.length)
    (hLeft : ∀ i, i < l → (descs.getD i defaultSpan).firstChild ≤ childIdx)
    (hRight : ∀ i, h ≤ i → i < descs.length → childIdx < (descs.getD i defaultSpan).firstChild) :
    l ≤ upperBoundFirstChild descs childIdx l h ∧
    upperBoundFirstChild descs childIdx l h ≤ descs.length ∧
    (∀ i, i < upperBoundFirstChild descs childIdx l h → (descs.getD i defaultSpan).firstChild ≤ childIdx) ∧
    (∀ i, upperBoundFirstChild descs childIdx l h ≤ i → i < descs.length →
      childIdx < (descs.getD i defaultSpan).firstChild) := by
  unfold upperBoundFirstChild
  by_cases hLt : l < h
  · simp only [hLt, ↓reduceDIte]
    have hMidGe : l ≤ (l + h) / 2 := by omega
    have hMidLt : (l + h) / 2 < h := by omega
    have hMidLen : (l + h) / 2 < descs.length := by omega
    by_cases hCmp : (descs.getD ((l + h) / 2) defaultSpan).firstChild ≤ childIdx
    · simp only [hCmp, ↓reduceIte]
      have hLeft' : ∀ i, i < (l + h) / 2 + 1 → (descs.getD i defaultSpan).firstChild ≤ childIdx := by
        intro i hi
        have hMon := (hMono.2 i ((l + h) / 2) (by omega) hMidLen).1
        omega
      have ih := upperBoundFirstChild_wf descs childIdx hMono ((l + h) / 2 + 1) h (by omega) hLen hLeft' hRight
      exact ⟨by omega, ih.2.1, ih.2.2.1, ih.2.2.2⟩
    · simp only [hCmp, ↓reduceIte]
      have hRight' : ∀ i, (l + h) / 2 ≤ i → i < descs.length → childIdx < (descs.getD i defaultSpan).firstChild := by
        intro i hi hILen
        have hMon := (hMono.2 ((l + h) / 2) i hi hILen).1
        omega
      exact upperBoundFirstChild_wf descs childIdx hMono l ((l + h) / 2) hMidGe (by omega) hLeft hRight'
  · simp only [hLt, ↓reduceDIte]
    have hEq : l = h := by omega
    subst hEq
    exact ⟨Nat.le_refl _, hLen, hLeft, hRight⟩
termination_by h - l

/-! ## 5. 2-Page `[TwigMeta, TwigBloom]` & `LeafLogPtr` Walker Reachability -/

/-- Minimal descriptor record for walker reachability modeling. -/
structure TwigWalkDesc where
  fileID     : Nat
  firstChild : Nat
  lastChild  : Nat
  deriving DecidableEq, Repr

/-- Dirty height-1 twig page-graph and leaf-log file reachability model. -/
structure DirtyTwigWalkState where
  metaPageID  : Nat
  bloomPageID : Nat
  baseFileIDs : List Nat
  run0Descs   : List TwigWalkDesc
  run1Descs   : List TwigWalkDesc
  run2Descs   : List TwigWalkDesc
  run3Descs   : List TwigWalkDesc
  deriving DecidableEq, Repr

/-- `index.db` auxiliary pages emitted by `WalkInternalChildrenBatch` starting
    from a dirty height-1 twig (`twig -> metaPageID -> bloomPageID`). -/
def walkDirtyTwigIndexPages (w : DirtyTwigWalkState) : List Nat :=
  [w.metaPageID, w.bloomPageID]

/-- `leaf_vlog` file IDs emitted by `WalkInternalChildrenBatch` across base
    children and all `run[0..3]` descriptors of `TwigMetaKindDesc`. -/
def walkDirtyTwigFileIDs (w : DirtyTwigWalkState) : List Nat :=
  w.baseFileIDs ++
    w.run0Descs.map (·.fileID) ++
    w.run1Descs.map (·.fileID) ++
    w.run2Descs.map (·.fileID) ++
    w.run3Descs.map (·.fileID)

/-! ## 6. Seven Machine-Checked Exported Theorems -/

/-- Theorem 1: Newer delta runs (`r_hi > r_lo`) strictly shadow older runs and
    the base leaf on both `OpPut` and `OpDelete`, and `nextEmptyMinorRunSlot`
    never selects `run[0]` or any slot at or below an occupied minor run. -/
theorem twig_shadow_precedence_newer_run_wins
    (runs : TwigRuns) (base : BaseLeafMap) (k : Nat) :
    (∀ v, lookupRun runs.run3 k = some (.put v) → lookupOverlay runs base k = some v) ∧
    (∀ v, lookupRun runs.run3 k = none → lookupRun runs.run2 k = some (.put v) →
      lookupOverlay runs base k = some v) ∧
    (∀ v, lookupRun runs.run3 k = none → lookupRun runs.run2 k = none →
      lookupRun runs.run1 k = some (.put v) → lookupOverlay runs base k = some v) ∧
    (∀ v, lookupRun runs.run3 k = none → lookupRun runs.run2 k = none →
      lookupRun runs.run1 k = none → lookupRun runs.run0 k = some (.put v) →
      lookupOverlay runs base k = some v) ∧
    (∀ slot, nextEmptyMinorRunSlot runs = some slot →
      (slot = 1 ∨ slot = 2 ∨ slot = 3) ∧
      (slot = 1 → runs.run1 = [] ∧ runs.run2 = [] ∧ runs.run3 = []) ∧
      (slot = 2 → runs.run2 = [] ∧ runs.run3 = []) ∧
      (slot = 3 → runs.run3 = [])) := by
  refine ⟨?_, ?_, ?_, ?_, ?_⟩
  · intro v h3
    simp [lookupOverlay, lookupOverlayDelta, evalOpOverBase, optOr, h3]
  · intro v h3 h2
    simp [lookupOverlay, lookupOverlayDelta, evalOpOverBase, optOr, h3, h2]
  · intro v h3 h2 h1
    simp [lookupOverlay, lookupOverlayDelta, evalOpOverBase, optOr, h3, h2, h1]
  · intro v h3 h2 h1 h0
    simp [lookupOverlay, lookupOverlayDelta, evalOpOverBase, optOr, h3, h2, h1, h0]
  · intro slot hSlot
    unfold nextEmptyMinorRunSlot at hSlot
    cases hr3 : runs.run3 with
    | cons _ _ =>
      simp [hr3] at hSlot
    | nil =>
      cases hr2 : runs.run2 with
      | cons _ _ =>
        simp [hr3, hr2] at hSlot
        subst hSlot
        exact ⟨Or.inr (Or.inr rfl), by omega, by omega, fun _ => rfl⟩
      | nil =>
        cases hr1 : runs.run1 with
        | cons _ _ =>
          simp [hr3, hr2, hr1] at hSlot
          subst hSlot
          exact ⟨Or.inr (Or.inl rfl), by omega, fun _ => ⟨rfl, rfl⟩, by omega⟩
        | nil =>
          simp [hr3, hr2, hr1] at hSlot
          subst hSlot
          exact ⟨Or.inl rfl, fun _ => ⟨rfl, rfl, rfl⟩, by omega, by omega⟩

/-- Theorem 2: A newest tombstone (`FlagTombstone` / `.del`) in the overlay
    resolves to `none` in both live overlay lookup and drained base leaf,
    annihilating all older runs and base-leaf values. -/
theorem twig_tombstone_annihilates_older_runs_and_base
    (runs : TwigRuns) (base : BaseLeafMap) (k : Nat)
    (hTomb : lookupOverlayDelta runs k = some .del) :
    lookupOverlay runs base k = none ∧
    lookupBase (drainToBase runs base) k = none := by
  constructor
  · simp [lookupOverlay, evalOpOverBase, hTomb]
  · unfold drainToBase
    rw [lookupBase_applyDeltaToBase, lookupRun_mergedAllRuns, hTomb]
    rfl

/-- Theorem 3: For every key `k`, point lookup over the 4-run Twig-Log overlay
    returns the exact same result as querying the drained base leaf map. -/
theorem twig_drain_equivalence_point_lookup
    (runs : TwigRuns) (base : BaseLeafMap) (k : Nat) :
    lookupBase (drainToBase runs base) k = lookupOverlay runs base k := by
  unfold drainToBase lookupOverlay
  rw [lookupBase_applyDeltaToBase, lookupRun_mergedAllRuns]

/-- Theorem 4: Both `{2, 1}` minor-suffix folds (leaving `run[0..fromRun-1]`
    untouched) and `run[0]` major folding preserve exact point-lookup semantics
    equal to applying incoming `ops` over the prior 4-run overlay. -/
theorem twig_minor_and_major_fold_preserve_overlay_semantics
    (runs : TwigRuns) (base : BaseLeafMap) (ops : TwigRun) (k : Nat) :
    let expected := evalOpOverBase (optOr (lookupRun ops k) (lookupOverlayDelta runs k)) base k
    lookupOverlay (foldMinorSuffix2 runs ops) base k = expected ∧
    lookupOverlay (foldMinorSuffix1 runs ops) base k = expected ∧
    lookupOverlay (foldMajorRun0 runs ops) base k = expected := by
  refine ⟨?_, ?_, ?_⟩
  · unfold lookupOverlay lookupOverlayDelta foldMinorSuffix2
    simp only [lookupRun, optOr_none_left, lookupRun_mergeDeltaRuns]
    rw [optOr_assoc, optOr_assoc]
  · unfold lookupOverlay lookupOverlayDelta foldMinorSuffix1
    simp only [lookupRun, optOr_none_left, lookupRun_mergeDeltaRuns]
    rw [optOr_assoc, optOr_assoc, optOr_assoc]
  · unfold lookupOverlay lookupOverlayDelta foldMajorRun0
    simp only [lookupRun, optOr_none_left, lookupRun_mergeDeltaRuns, lookupRun_mergedAllRuns, lookupOverlayDelta]

/-- Theorem 5: Under monotonic child-span descriptors, `[lo, hi)` returned by
    the binary search `findChildRange descs childIdx` contains index `p` iff
    `p < descs.length` and `childIdx ∈ [descs[p].firstChild, descs[p].lastChild]`. -/
theorem twig_find_child_range_iff_contains
    (descs : List ChildSpan) (childIdx p : Nat) (hMono : MonotonicSpans descs) :
    let (lo, hi) := findChildRange descs childIdx
    (lo ≤ p ∧ p < hi) ↔
      (p < descs.length ∧
       (descs.getD p defaultSpan).firstChild ≤ childIdx ∧
       childIdx ≤ (descs.getD p defaultSpan).lastChild) := by
  unfold findChildRange
  by_cases hEmpty : descs.length = 0
  · simp only [hEmpty, beq_self_eq_true, ↓reduceIte]
    constructor <;> intro h <;> omega
  · have hNe : (descs.length == 0) = false := beq_false_of_ne hEmpty
    simp only [hNe, Bool.false_eq_true, ↓reduceIte]
    have hLo := lowerBoundLastChild_wf descs childIdx hMono 0 descs.length
      (Nat.zero_le _) (Nat.le_refl _) (fun _ h => by omega) (fun _ h1 h2 => by omega)
    have hLoLe : lowerBoundLastChild descs childIdx 0 descs.length ≤ descs.length := hLo.1
    have hLoLeft : ∀ i, i < lowerBoundLastChild descs childIdx 0 descs.length →
        (descs.getD i defaultSpan).lastChild < childIdx := hLo.2.1
    have hLoRight : ∀ i, lowerBoundLastChild descs childIdx 0 descs.length ≤ i →
        i < descs.length → childIdx ≤ (descs.getD i defaultSpan).lastChild := hLo.2.2
    have hPreHiLeft : ∀ i, i < lowerBoundLastChild descs childIdx 0 descs.length →
        (descs.getD i defaultSpan).firstChild ≤ childIdx := by
      intro i hi
      have hLast := hLoLeft i hi
      have hSpan := hMono.1 i (by omega)
      omega
    have hHi := upperBoundFirstChild_wf descs childIdx hMono
      (lowerBoundLastChild descs childIdx 0 descs.length) descs.length
      hLoLe (Nat.le_refl _) hPreHiLeft (fun _ h1 h2 => by omega)
    constructor
    · intro ⟨hGeLo, hLtHi⟩
      have hPLen : p < descs.length := by omega
      exact ⟨hPLen, hHi.2.2.1 p hLtHi, hLoRight p hGeLo hPLen⟩
    · intro ⟨hPLen, hFirst, hLast⟩
      have hGeLo : lowerBoundLastChild descs childIdx 0 descs.length ≤ p :=
        Nat.le_of_not_lt fun hLt => by
          have := hLoLeft p hLt
          omega
      have hLtHi : p < upperBoundFirstChild descs childIdx (lowerBoundLastChild descs childIdx 0 descs.length) descs.length :=
        Nat.lt_of_not_le fun hGe => by
          have := hHi.2.2.2 p hGe hPLen
          omega
      exact ⟨hGeLo, hLtHi⟩

/-- Theorem 6: `stepTwigApply` preserves `TwigStateWF` (bounded `132 / 16 / 16 / 16`
    descriptor capacities and `< drainThreshold` keys) on every step, and whenever
    a dirty twig's deduplicated merged stream exceeds the drain threshold or
    `run[0]` capacity (`132` pages), it deterministically drains to a clean base
    leaf state with exact point-lookup equivalence. -/
theorem twig_bounded_capacity_forces_drain
    (maxKeysPerPage : Nat) (st : TwigState) (inp : TwigBatchInput)
    (hWF : TwigStateWF maxKeysPerPage st) :
    TwigStateWF maxKeysPerPage (stepTwigApply maxKeysPerPage st inp).1 ∧
    (st.dirty = true → !inp.ops.isEmpty = true →
      (inp.eligible = false ∨
        (st.runs.totalKeys + (dedupRun inp.ops).length ≥ twigDrainThreshold st.childCount ∧
          ((mergeDeltaRuns (dedupRun inp.ops) (mergedAllRuns st.runs)).length ≥ twigDrainThreshold st.childCount ∨
           pagesForKeys maxKeysPerPage (mergeDeltaRuns (dedupRun inp.ops) (mergedAllRuns st.runs)).length > twigMaxRun0Pages))) →
      let (st', act) := stepTwigApply maxKeysPerPage st inp
      act = .drained ∧ st'.dirty = false ∧ st'.runs = {} ∧
      (∀ k, lookupBase st'.base k =
        evalOpOverBase (optOr (lookupRun inp.ops k) (lookupOverlayDelta st.runs k)) st.base k)) := by
  constructor
  · -- Part 1: `TwigStateWF` preservation across all branches of `stepTwigApply`.
    unfold stepTwigApply
    cases hEmp : inp.ops.isEmpty with
    | true =>
      simp only [↓reduceIte]
      exact hWF
    | false =>
      simp only [Bool.false_eq_true, ↓reduceIte]
      cases hDirty : st.dirty with
      | false =>
        simp only [Bool.not_false, ↓reduceIte]
        by_cases hBypass :
            (!inp.eligible || !inp.hasPrefixSlack || decide (st.childCount < twigMinChildren) ||
                (decide (inp.touchedChildren > 0) && decide (inp.ops.length ≥ twigDirectBypassLambda * inp.touchedChildren)) ||
                decide ((dedupRun inp.ops).length ≥ twigDrainThreshold st.childCount) ||
                decide (pagesForKeys maxKeysPerPage (dedupRun inp.ops).length > twigMaxMinorPages)) = true
        · simp only [hBypass, ↓reduceIte, TwigStateWF, Bool.false_eq_true]
        · have hBypassF :
              (!inp.eligible || !inp.hasPrefixSlack || decide (st.childCount < twigMinChildren) ||
                  (decide (inp.touchedChildren > 0) && decide (inp.ops.length ≥ twigDirectBypassLambda * inp.touchedChildren)) ||
                  decide ((dedupRun inp.ops).length ≥ twigDrainThreshold st.childCount) ||
                  decide (pagesForKeys maxKeysPerPage (dedupRun inp.ops).length > twigMaxMinorPages)) = false :=
            Bool.eq_false_iff.mpr hBypass
          simp only [hBypassF, Bool.false_eq_true, ↓reduceIte, TwigStateWF, TwigRuns.totalKeys, List.length_nil, Nat.zero_add, Nat.add_zero]
          simp only [Bool.or_eq_true, decide_eq_true_eq, not_or] at hBypass
          have hKeysLt : (dedupRun inp.ops).length < twigDrainThreshold st.childCount := by omega
          have hPagesLe : pagesForKeys maxKeysPerPage (dedupRun inp.ops).length ≤ twigMaxMinorPages := by omega
          have hP0 : pagesForKeys maxKeysPerPage 0 = 0 := by simp [pagesForKeys]
          exact ⟨by omega, hPagesLe, by omega, by omega, hKeysLt⟩
      | true =>
        simp only [Bool.not_true, Bool.false_eq_true, ↓reduceIte]
        have hWF' :
            pagesForKeys maxKeysPerPage st.runs.run0.length ≤ twigMaxRun0Pages ∧
            pagesForKeys maxKeysPerPage st.runs.run1.length ≤ twigMaxMinorPages ∧
            pagesForKeys maxKeysPerPage st.runs.run2.length ≤ twigMaxMinorPages ∧
            pagesForKeys maxKeysPerPage st.runs.run3.length ≤ twigMaxMinorPages ∧
            st.runs.totalKeys < twigDrainThreshold st.childCount := by
          simpa [TwigStateWF, hDirty] using hWF
        cases hElig : inp.eligible with
        | false =>
          simp only [Bool.not_false, ↓reduceIte, TwigStateWF, Bool.false_eq_true]
        | true =>
          simp only [Bool.not_true, Bool.false_eq_true, ↓reduceIte]
          have hP0 : pagesForKeys maxKeysPerPage 0 = 0 := by simp [pagesForKeys]
          -- Split on pathA, pathA2_2, pathA2_1, pathB, pathC.
          split
          · -- pathA = some res
            rename_i res hPA
            split at hPA
            · cases hSlot : nextEmptyMinorRunSlot st.runs with
              | none => simp [hSlot] at hPA
              | some slot =>
                simp only [hSlot] at hPA
                split at hPA
                · rename_i hPages
                  split at hPA
                  · rename_i hRunsTot
                    injection hPA with hEq
                    subst hEq
                    simp only [TwigStateWF, ↓reduceIte]
                    have hSlotVal := (twig_shadow_precedence_newer_run_wins st.runs st.base 0).2.2.2.2 slot hSlot
                    rcases hSlotVal.1 with rfl | rfl | rfl
                    · exact ⟨hWF'.1, hPages, hWF'.2.2.1, hWF'.2.2.2.1, hRunsTot⟩
                    · exact ⟨hWF'.1, hWF'.2.1, hPages, hWF'.2.2.2.1, hRunsTot⟩
                    · exact ⟨hWF'.1, hWF'.2.1, hWF'.2.2.1, hPages, hRunsTot⟩
                  · contradiction
                · contradiction
            · contradiction
          · split
            · -- pathA2_2 = some res
              rename_i res hA22
              split at hA22
              · split at hA22
                · rename_i hCond2
                  injection hA22 with hEq
                  subst hEq
                  simp only [Bool.and_eq_true, decide_eq_true_eq] at hCond2
                  simp only [TwigStateWF, ↓reduceIte, foldMinorSuffix2, List.length_nil]
                  exact ⟨hWF'.1, hWF'.2.1, hCond2.1, by omega, hCond2.2⟩
                · contradiction
              · contradiction
            · split
              · -- pathA2_1 = some res
                rename_i res hA21
                split at hA21
                · split at hA21
                  · rename_i hCond1
                    injection hA21 with hEq
                    subst hEq
                    simp only [Bool.and_eq_true, decide_eq_true_eq] at hCond1
                    simp only [TwigStateWF, ↓reduceIte, foldMinorSuffix1, List.length_nil]
                    exact ⟨hWF'.1, hCond1.1, by omega, by omega, hCond1.2⟩
                  · contradiction
                · contradiction
              · split
                · -- pathB: major fold into run0
                  rename_i hB
                  simp only [Bool.and_eq_true, decide_eq_true_eq] at hB
                  simp only [TwigStateWF, ↓reduceIte, TwigRuns.totalKeys, List.length_nil, Nat.add_zero]
                  exact ⟨hB.2, by omega, by omega, by omega, hB.1⟩
                · -- pathC: drained
                  simp [TwigStateWF]
  · -- Part 2: Deterministic forced drain & point-lookup equivalence.
    intro hDirty hNotEmp hForce
    dsimp only at hForce ⊢
    have hEmpF : inp.ops.isEmpty = false := by
      cases h : inp.ops.isEmpty <;> simp [h] at hNotEmp ⊢
    unfold stepTwigApply
    simp only [hEmpF, Bool.false_eq_true, ↓reduceIte, hDirty, Bool.not_true]
    rcases hForce with hInelig | ⟨hProjGe, hMergedExceeds⟩
    · simp only [hInelig, Bool.not_false, ↓reduceIte]
      refine ⟨trivial, trivial, trivial, ?_⟩
      intro k
      rw [lookupBase_applyDeltaToBase, lookupRun_mergeDeltaRuns, lookupRun_dedupRun, lookupRun_mergedAllRuns]
    · cases hElig : inp.eligible with
      | false =>
        simp only [Bool.not_false, ↓reduceIte]
        refine ⟨trivial, trivial, trivial, ?_⟩
        intro k
        rw [lookupBase_applyDeltaToBase, lookupRun_mergeDeltaRuns, lookupRun_dedupRun, lookupRun_mergedAllRuns]
      | true =>
        simp only [Bool.not_true, Bool.false_eq_true, ↓reduceIte]
        have hNotLt : ¬ (st.runs.totalKeys + (dedupRun inp.ops).length < twigDrainThreshold st.childCount) := by omega
        have hCondB :
            (decide ((mergeDeltaRuns (dedupRun inp.ops) (mergedAllRuns st.runs)).length < twigDrainThreshold st.childCount) &&
             decide (pagesForKeys maxKeysPerPage (mergeDeltaRuns (dedupRun inp.ops) (mergedAllRuns st.runs)).length ≤ twigMaxRun0Pages)) = false := by
          rcases hMergedExceeds with hGe | hPg
          · simp [decide_eq_false (by omega : ¬ (mergeDeltaRuns (dedupRun inp.ops) (mergedAllRuns st.runs)).length < twigDrainThreshold st.childCount)]
          · simp [decide_eq_false (by omega : ¬ pagesForKeys maxKeysPerPage (mergeDeltaRuns (dedupRun inp.ops) (mergedAllRuns st.runs)).length ≤ twigMaxRun0Pages)]
        simp only [hNotLt, decide_false, Bool.false_and, Bool.false_eq_true, ↓reduceIte, hCondB]
        refine ⟨trivial, trivial, trivial, ?_⟩
        intro k
        rw [lookupBase_applyDeltaToBase, lookupRun_mergeDeltaRuns, lookupRun_dedupRun, lookupRun_mergedAllRuns]

/-- Theorem 7: Walking a dirty height-1 twig retains both auxiliary `index.db`
    pages (`metaPageID` and `bloomPageID`), every base child `FileID`, and every
    active `run[0..3]` delta descriptor `FileID`. -/
theorem twig_walk_retains_meta_bloom_and_all_delta_files (w : DirtyTwigWalkState) :
    w.metaPageID ∈ walkDirtyTwigIndexPages w ∧
    w.bloomPageID ∈ walkDirtyTwigIndexPages w ∧
    (∀ fid, fid ∈ w.baseFileIDs → fid ∈ walkDirtyTwigFileIDs w) ∧
    (∀ d, d ∈ w.run0Descs → d.fileID ∈ walkDirtyTwigFileIDs w) ∧
    (∀ d, d ∈ w.run1Descs → d.fileID ∈ walkDirtyTwigFileIDs w) ∧
    (∀ d, d ∈ w.run2Descs → d.fileID ∈ walkDirtyTwigFileIDs w) ∧
    (∀ d, d ∈ w.run3Descs → d.fileID ∈ walkDirtyTwigFileIDs w) := by
  refine ⟨?_, ?_, ?_, ?_, ?_, ?_, ?_⟩
  · simp [walkDirtyTwigIndexPages]
  · simp [walkDirtyTwigIndexPages]
  · intro fid h
    simp [walkDirtyTwigFileIDs, h]
  · intro d h
    have hm : d.fileID ∈ w.run0Descs.map (·.fileID) := List.mem_map_of_mem h
    simp [walkDirtyTwigFileIDs, hm]
  · intro d h
    have hm : d.fileID ∈ w.run1Descs.map (·.fileID) := List.mem_map_of_mem h
    simp [walkDirtyTwigFileIDs, hm]
  · intro d h
    have hm : d.fileID ∈ w.run2Descs.map (·.fileID) := List.mem_map_of_mem h
    simp [walkDirtyTwigFileIDs, hm]
  · intro d h
    have hm : d.fileID ∈ w.run3Descs.map (·.fileID) := List.mem_map_of_mem h
    simp [walkDirtyTwigFileIDs, hm]

/-! ## 7. NDJSON Oracle Handler (`twig_frontiers/*`) -/

open OracleJSON in
private def reqObj (j : Json) (label : String) : Except String Json :=
  match j with
  | .obj _ => .ok j
  | _      => .error s!"expected JSON object for {label}"

open OracleJSON in
private def reqNat (j : Json) (key : String) : Except String Nat :=
  match j.getObjVal? key >>= Json.getNat? with
  | some n => .ok n
  | none   => .error s!"missing or non-nat '{key}'"

open OracleJSON in
private def optNat (j : Json) (key : String) (default : Nat) : Except String Nat :=
  match j.getObjVal? key with
  | none => .ok default
  | some v =>
    match v.getNat? with
    | some n => .ok n
    | none   => .error s!"non-nat '{key}'"

open OracleJSON in
private def optBool (j : Json) (key : String) (default : Bool) : Except String Bool :=
  match j.getObjVal? key with
  | none           => .ok default
  | some (.bool b) => .ok b
  | some _         => .error s!"non-bool '{key}'"

open OracleJSON in
private def reqStr (j : Json) (key : String) : Except String String :=
  match j.getObjVal? key >>= Json.getStr? with
  | some s => .ok s
  | none   => .error s!"missing or non-string '{key}'"

open OracleJSON in
private def parseNatList : List Json → Except String (List Nat)
  | [] => .ok []
  | j :: rest => do
    let n ← match j.getNat? with
      | some v => .ok v
      | none   => .error "non-nat element in nat array"
    let tail ← parseNatList rest
    return n :: tail

open OracleJSON in
private def parseEntry (j : Json) : Except String TwigEntry := do
  let j ← reqObj j "twig entry"
  let k ← reqNat j "key"
  let del ← optBool j "del" false
  if del then
    return { key := k, val := .del }
  else
    let v ← reqNat j "val"
    return { key := k, val := .put v }

open OracleJSON in
private def parseEntryList : List Json → Except String TwigRun
  | [] => .ok []
  | j :: rest => do
    let e ← parseEntry j
    let tail ← parseEntryList rest
    return e :: tail

open OracleJSON in
private def parseBasePair (j : Json) : Except String (Nat × Nat) := do
  let j ← reqObj j "base kv"
  let k ← reqNat j "key"
  let v ← reqNat j "val"
  return (k, v)

open OracleJSON in
private def parseBaseList : List Json → Except String BaseLeafMap
  | [] => .ok []
  | j :: rest => do
    let p ← parseBasePair j
    let tail ← parseBaseList rest
    return p :: tail

open OracleJSON in
private def parseChildSpan (j : Json) : Except String ChildSpan := do
  let j ← reqObj j "child span"
  let fc ← reqNat j "first_child"
  let lc ← reqNat j "last_child"
  return { firstChild := fc, lastChild := lc }

open OracleJSON in
private def parseChildSpanList : List Json → Except String (List ChildSpan)
  | [] => .ok []
  | j :: rest => do
    let s ← parseChildSpan j
    let tail ← parseChildSpanList rest
    return s :: tail

open OracleJSON in
private def parseWalkDesc (j : Json) : Except String TwigWalkDesc := do
  let j ← reqObj j "walk desc"
  let fid ← reqNat j "file_id"
  let fc ← optNat j "first_child" 0
  let lc ← optNat j "last_child" 0
  return { fileID := fid, firstChild := fc, lastChild := lc }

open OracleJSON in
private def parseWalkDescList : List Json → Except String (List TwigWalkDesc)
  | [] => .ok []
  | j :: rest => do
    let d ← parseWalkDesc j
    let tail ← parseWalkDescList rest
    return d :: tail

private def dedupNatsAux (seen : List Nat) : List Nat → List Nat
  | [] => []
  | x :: rest =>
    if seen.contains x then dedupNatsAux seen rest
    else x :: dedupNatsAux (x :: seen) rest

private def dedupNats (xs : List Nat) : List Nat :=
  dedupNatsAux [] xs

private def checkMonotonicSpansBool : List ChildSpan → Bool
  | [] => true
  | [s] => s.firstChild ≤ s.lastChild
  | a :: b :: rest =>
    (a.firstChild ≤ a.lastChild) &&
    (a.firstChild ≤ b.firstChild) &&
    (a.lastChild ≤ b.lastChild) &&
    checkMonotonicSpansBool (b :: rest)

private def evalTraceStep (maxKeysPerPage : Nat) (st : TwigState) (stepJson : OracleJSON.Json) :
    Except String (TwigState × OracleJSON.Json) := do
  let stepObj ← reqObj stepJson "trace step"
  let kind ← reqStr stepObj "op"
  match kind with
  | "apply_batch" =>
    let opsJson ← match stepObj.getObjVal? "entries" >>= OracleJSON.Json.getArr? with
      | some xs => .ok xs
      | none    => .error "missing or non-array 'entries'"
    let ops ← parseEntryList opsJson
    let touched ← optNat stepObj "touched_children" 1
    let eligible ← optBool stepObj "eligible" true
    let hasSlack ← optBool stepObj "has_prefix_slack" true
    let (st', act) := stepTwigApply maxKeysPerPage st {
      ops := ops
      touchedChildren := touched
      eligible := eligible
      hasPrefixSlack := hasSlack
    }
    let obs : OracleJSON.Json := .obj [
      ("op", .str "apply_batch"),
      ("action", .str act.toStr),
      ("dirty", .bool st'.dirty),
      ("run0_keys", .num (Int.ofNat st'.runs.run0.length)),
      ("run1_keys", .num (Int.ofNat st'.runs.run1.length)),
      ("run2_keys", .num (Int.ofNat st'.runs.run2.length)),
      ("run3_keys", .num (Int.ofNat st'.runs.run3.length)),
      ("total_keys", .num (Int.ofNat st'.runs.totalKeys))
    ]
    return (st', obs)
  | "drain" =>
    let st' : TwigState :=
      if st.dirty then
        { st with dirty := false, runs := {}, base := drainToBase st.runs st.base }
      else
        st
    let obs : OracleJSON.Json := .obj [
      ("op", .str "drain"),
      ("action", .str (if st.dirty then "drained" else "noop")),
      ("dirty", .bool st'.dirty),
      ("run0_keys", .num 0),
      ("run1_keys", .num 0),
      ("run2_keys", .num 0),
      ("run3_keys", .num 0),
      ("total_keys", .num 0)
    ]
    return (st', obs)
  | "lookup" =>
    let k ← reqNat stepObj "key"
    let got := lookupOverlay st.runs st.base k
    let (found, valNum) := match got with
      | some v => (true, Int.ofNat v)
      | none   => (false, 0)
    let obs : OracleJSON.Json := .obj [
      ("op", .str "lookup"),
      ("key", .num (Int.ofNat k)),
      ("found", .bool found),
      ("val", .num valNum)
    ]
    return (st, obs)
  | other => .error s!"unsupported twig_frontiers trace step op: {other}"

private def runTraceAux (maxKeysPerPage : Nat) :
    TwigState → List OracleJSON.Json → List OracleJSON.Json →
    Except String (TwigState × List OracleJSON.Json)
  | st, [], acc => .ok (st, acc.reverse)
  | st, j :: rest, acc => do
    let (st', obs) ← evalTraceStep maxKeysPerPage st j
    runTraceAux maxKeysPerPage st' rest (obs :: acc)

open OracleJSON in
def TwigFrontiers.handleOracle (op : String) (payload : Json) : Except String Json :=
  match op with
  | "run_trace" => do
    let payload ← reqObj payload "run_trace payload"
    let childCount ← optNat payload "child_count" 328
    let maxKeysPerPage ← optNat payload "max_keys_per_page" 24
    let base ← match payload.getObjVal? "initial_base" with
      | none => .ok []
      | some bj =>
        match bj.getArr? with
        | some xs => parseBaseList xs
        | none    => .error "non-array 'initial_base'"
    let stepsJson ← match payload.getObjVal? "steps" >>= Json.getArr? with
      | some xs => .ok xs
      | none    => .error "missing or non-array 'steps'"
    let initSt : TwigState := { childCount := childCount, dirty := false, runs := {}, base := base }
    let (finalSt, obsList) ← runTraceAux maxKeysPerPage initSt stepsJson []
    return .obj [
      ("steps", .arr obsList),
      ("final_dirty", .bool finalSt.dirty),
      ("final_run0_keys", .num (Int.ofNat finalSt.runs.run0.length)),
      ("final_run1_keys", .num (Int.ofNat finalSt.runs.run1.length)),
      ("final_run2_keys", .num (Int.ofNat finalSt.runs.run2.length)),
      ("final_run3_keys", .num (Int.ofNat finalSt.runs.run3.length))
    ]
  | "find_child_range" => do
    let payload ← reqObj payload "find_child_range payload"
    let descsJson ← match payload.getObjVal? "descs" >>= Json.getArr? with
      | some xs => .ok xs
      | none    => .error "missing or non-array 'descs'"
    let descs ← parseChildSpanList descsJson
    let childIdx ← reqNat payload "child_idx"
    let mono := checkMonotonicSpansBool descs
    let (lo, hi) := findChildRange descs childIdx
    return .obj [
      ("lo", .num (Int.ofNat lo)),
      ("hi", .num (Int.ofNat hi)),
      ("monotonic", .bool mono)
    ]
  | "check_reachability" => do
    let payload ← reqObj payload "check_reachability payload"
    let metaID ← reqNat payload "meta_page_id"
    let bloomID ← reqNat payload "bloom_page_id"
    let baseFilesJson ← match payload.getObjVal? "base_file_ids" >>= Json.getArr? with
      | some xs => .ok xs
      | none    => .error "missing or non-array 'base_file_ids'"
    let baseFiles ← parseNatList baseFilesJson
    let parseRunField (name : String) : Except String (List TwigWalkDesc) :=
      match payload.getObjVal? name with
      | none => .ok []
      | some rj =>
        match rj.getArr? with
        | some xs => parseWalkDescList xs
        | none    => .error s!"non-array '{name}'"
    let r0 ← parseRunField "run0_descs"
    let r1 ← parseRunField "run1_descs"
    let r2 ← parseRunField "run2_descs"
    let r3 ← parseRunField "run3_descs"
    let w : DirtyTwigWalkState := {
      metaPageID := metaID
      bloomPageID := bloomID
      baseFileIDs := baseFiles
      run0Descs := r0
      run1Descs := r1
      run2Descs := r2
      run3Descs := r3
    }
    let idxPages := walkDirtyTwigIndexPages w
    let fileIDs := dedupNats (walkDirtyTwigFileIDs w)
    return .obj [
      ("index_pages", .arr (idxPages.map (fun n => .num (Int.ofNat n)))),
      ("file_ids", .arr (fileIDs.map (fun n => .num (Int.ofNat n))))
    ]
  | _ => .error s!"unsupported twig_frontiers op: {op}"

end TreeDBProofs

#print axioms TreeDBProofs.twig_shadow_precedence_newer_run_wins
#print axioms TreeDBProofs.twig_tombstone_annihilates_older_runs_and_base
#print axioms TreeDBProofs.twig_drain_equivalence_point_lookup
#print axioms TreeDBProofs.twig_minor_and_major_fold_preserve_overlay_semantics
#print axioms TreeDBProofs.twig_find_child_range_iff_contains
#print axioms TreeDBProofs.twig_bounded_capacity_forces_drain
#print axioms TreeDBProofs.twig_walk_retains_meta_bloom_and_all_delta_files
