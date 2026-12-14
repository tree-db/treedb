/-
  TreeDB Machine-Checked Protocol Model Proofs (Zero External Dependencies)
  =========================================================================
  Pure Lean 4 core (no Mathlib, zero unproven obligations, zero custom axioms).

  These theorems formally verify five core TreeDB storage/recovery/cache
  protocol models corresponding to:
    1. Dual-Meta / V6 Primary Capsule A/B Selection
       (`internal/rootpublication/primary_capsule_v6.go`,
        `engine/db/durable_primary_recovery_v5.go`,
        `engine/page/durable_meta_v1.go`)
    2. Command WAL V2 Recovery, Torn-Tail Invariance & LSN-Gap Rejection
       (`internal/commitlog/`)
    3. COW Cached Cut Frontier Ordering & Prefix Retirement
       (`engine/caching/cow_accepted_prefix.go`, `docs/architecture.md` §2.6)
    4. GF(2) IEEE 802.3 CRC-32 Zero-Gap Advancement & Combine Algebra
       (`internal/crc/`, `engine/page/page.go`, `internal/commitlog/fixed_wal.go`)
    5. StoreID Foreign-WAL Rejection, Dependency-Fenced Durability,
       Snapshot Retention & Atomic Route Swizzle Invalidation Safety
       (`internal/rootpublication/durable_format_v1.go`,
        `internal/pager/pager.go`, `internal/tree/internal_route_cache.go`)
-/

namespace TreeDBProofs

/-! ## 1. Dual-Meta / V6 Primary Capsule Selection -/

structure CapsuleSlot where
  slotId     : Nat
  valid      : Bool   -- CRC32 + SHA-256 digest + operand validation passed
  commitSeq  : Nat
  durableSeq : Nat
  deriving DecidableEq, Repr

/-- Deterministic A/B slot selector matching `SelectPrimaryCapsulesV6`
    (`internal/rootpublication/primary_capsule_v6.go:228-238`): picks the valid
    slot with strictly higher `commitSeq`, and fails closed (`none`,
    `ErrPrimaryCapsuleV6`) when both valid slots carry equal `commitSeq`. -/
def selectCapsule (slotA slotB : CapsuleSlot) : Option CapsuleSlot :=
  match slotA.valid, slotB.valid with
  | false, false => none
  | true,  false => some slotA
  | false, true  => some slotB
  | true,  true  =>
    if slotA.commitSeq == slotB.commitSeq then none
    else if slotA.commitSeq > slotB.commitSeq then some slotA
    else some slotB

/-- Ambiguous equal `commitSeq` across both valid slots fails closed (`none`),
    matching `SelectPrimaryCapsulesV6` (`primary_capsule_v6.go:228-229`). -/
theorem v6_capsule_equal_commit_seq_rejected
    (slotA slotB : CapsuleSlot)
    (hA : slotA.valid = true)
    (hB : slotB.valid = true)
    (hEq : slotA.commitSeq = slotB.commitSeq) :
    selectCapsule slotA slotB = none := by
  simp [selectCapsule, hA, hB, hEq]

/-- Corrupting / tearing one A/B slot leaves the intact slot selected. -/
theorem v6_capsule_torn_slot_invariance_right
    (intact torn : CapsuleSlot)
    (hIntact : intact.valid = true)
    (hTorn : torn.valid = false) :
    selectCapsule intact torn = some intact := by
  simp [selectCapsule, hIntact, hTorn]

theorem v6_capsule_torn_slot_invariance_left
    (torn intact : CapsuleSlot)
    (hTorn : torn.valid = false)
    (hIntact : intact.valid = true) :
    selectCapsule torn intact = some intact := by
  simp [selectCapsule, hTorn, hIntact]

/-- Symmetric torn-slot invariance: regardless of which slot holds the intact
    capsule, tearing the other slot deterministically selects the intact one. -/
theorem v6_capsule_torn_slot_invariance
    (a b : CapsuleSlot)
    (h : (a.valid = true ∧ b.valid = false) ∨ (a.valid = false ∧ b.valid = true)) :
    (a.valid = true → selectCapsule a b = some a) ∧
    (b.valid = true → selectCapsule a b = some b) := by
  rcases h with ⟨ha, hb⟩ | ⟨ha, hb⟩
  · constructor
    · intro _; simp [selectCapsule, ha, hb]
    · intro hbf; rw [hb] at hbf; cases hbf
  · constructor
    · intro haf; rw [ha] at haf; cases haf
    · intro _; simp [selectCapsule, ha, hb]

/-- V6 A/B flip monotonicity: overwriting the inactive slot with a strictly
    newer `commitSeq` (and `durableSeq + 1`), whether the write tears before
    completing or commits cleanly after the PRIMARY fence, always yields a
    valid closure with `commitSeq >= old.commitSeq`. -/
theorem v6_capsule_commit_monotonicity
    (oldSlot newSlot : CapsuleSlot)
    (hOldValid : oldSlot.valid = true)
    (hSeqInc : oldSlot.commitSeq < newSlot.commitSeq) :
    ∃ chosen, selectCapsule oldSlot newSlot = some chosen ∧
      chosen.valid = true ∧ oldSlot.commitSeq ≤ chosen.commitSeq := by
  cases hNew : newSlot.valid with
  | false =>
    refine ⟨oldSlot, ?_, hOldValid, Nat.le_refl _⟩
    simp [selectCapsule, hOldValid, hNew]
  | true =>
    have hNeq : (oldSlot.commitSeq == newSlot.commitSeq) = false :=
      beq_false_of_ne (Nat.ne_of_lt hSeqInc)
    have hNotGt : ¬ (oldSlot.commitSeq > newSlot.commitSeq) := Nat.not_lt.mpr (Nat.le_of_lt hSeqInc)
    refine ⟨newSlot, ?_, hNew, Nat.le_of_lt hSeqInc⟩
    simp [selectCapsule, hOldValid, hNew, hNeq, hNotGt]

/-! ## 2. Command WAL V2 Recovery, Durable Horizon, Torn-Tail & Duplicate/Gap Rejection -/

/-- Command WAL V2 frame matching `engine/db/command_wal_v2_recovery.go:385-424`. -/
structure WALFrame where
  lsn         : Nat
  payloadHash : Nat
  durable     : Bool -- CommandDurabilityDurable
  incomplete  : Bool -- Frame.Incomplete (torn / truncated)
  missingDeps : Bool -- len(commandWALV2MissingRIDs(frame.RequiredRIDs, hasRID)) != 0
  deriving DecidableEq, Repr

/-- Durable frontier: highest LSN among complete durable frames in the scan
    (matches `engine/db/command_wal_v2_recovery.go:379-381`:
    `!ordered[i].Incomplete && env.DurabilityClass == CommandDurabilityDurable`). -/
def durableFrontier : List WALFrame → Nat
  | [] => 0
  | f :: rest =>
    let restF := durableFrontier rest
    if !f.incomplete && f.durable then max f.lsn restF else restF

/-- V2 recovery classifier matching `classifyCommandWALV2Frames`
    (`engine/db/command_wal_v2_recovery.go:385-424`):
    - Tracks `applied` (already-applied horizon) separately from `expected` so
      replay-time duplicates (`applied < lsn < expected` or `prevLSN == some lsn`)
      are NEVER misclassified as already-applied!
    - Rejects incomplete frames, gaps, or replay-time duplicates at or below
      `frontier` (or any incomplete durable frame) fail-closed.
    - Truncates only non-durable discardable suffixes strictly above `frontier`. -/
def classifyV2Loop (applied frontier expected : Nat) (prevLSN : Option Nat)
    (discarding : Bool) : List WALFrame → Except String (List (Nat × Nat))
  | [] => Except.ok []
  | f :: rest =>
    if f.lsn ≤ applied then
      classifyV2Loop applied frontier expected prevLSN discarding rest
    else
      let contiguous := f.lsn == expected
      let duplicate := (prevLSN == some f.lsn) || (f.lsn < expected)
      let atOrBelowFrontier := f.lsn ≤ frontier || expected ≤ frontier
      if f.incomplete && (atOrBelowFrontier || f.durable) then
        Except.error "command_wal: incomplete frame within durable horizon"
      else if (duplicate || !contiguous) && atOrBelowFrontier then
        Except.error "command_wal: non-contiguous or duplicate LSN within durable horizon"
      else if f.missingDeps && (f.lsn ≤ frontier || f.durable) then
        Except.error "command_wal: missing value-log dependency within durable horizon"
      else if discarding || f.incomplete || duplicate || !contiguous || f.missingDeps then
        -- Discardable suffix strictly above durable horizon: keep scanning for
        -- any subsequent violation within the durable horizon.
        classifyV2Loop applied frontier expected (some f.lsn) true rest
      else
        match classifyV2Loop applied frontier (f.lsn + 1) (some f.lsn) false rest with
        | Except.error e => Except.error e
        | Except.ok tail => Except.ok ((f.lsn, f.payloadHash) :: tail)

/-- Stable ascending insertion sort by frame LSN, matching
    `sort.SliceStable(ordered, ...)` in `engine/db/command_wal_v2_recovery.go:359-370`.
    Using `f.lsn ≤ g.lsn` preserves original relative order for equal-LSN frames. -/
def insertWALFrameByLSN (f : WALFrame) : List WALFrame → List WALFrame
  | [] => [f]
  | g :: gs =>
    if f.lsn ≤ g.lsn then f :: g :: gs
    else g :: insertWALFrameByLSN f gs

def sortWALFramesByLSN : List WALFrame → List WALFrame
  | [] => []
  | f :: fs => insertWALFrameByLSN f (sortWALFramesByLSN fs)

/-- V2 recovery entry point matching `classifyCommandWALV2Frames`
    (`engine/db/command_wal_v2_recovery.go:359-424`): sorts physical frames stably
    by ascending LSN first (supporting out-of-order multi-lane WAL scans while
    preserving equal-LSN physical order) before running `classifyV2Loop`. -/
def classifyV2Frames (applied : Nat) (frames : List WALFrame) : Except String (List (Nat × Nat)) :=
  let ordered := sortWALFramesByLSN frames
  classifyV2Loop applied (durableFrontier ordered) (applied + 1) none false ordered

/-- Witness that out-of-order multi-lane complete durable frames `[LSN 2, LSN 1]`
    are sorted by LSN and recovered cleanly as `[(1, 10), (2, 20)]`. -/
theorem command_wal_multilane_out_of_order_recovered :
    classifyV2Frames 0
      [{ lsn := 2, payloadHash := 20, durable := true, incomplete := false, missingDeps := false },
       { lsn := 1, payloadHash := 10, durable := true, incomplete := false, missingDeps := false }]
    = Except.ok [(1, 10), (2, 20)] := rfl

/-- Witness that equal-LSN frame order is preserved by `sortWALFramesByLSN`:
    an incomplete relaxed frame at LSN 1 followed by a complete relaxed frame at
    LSN 1 discards both rather than reversing them and recovering the payload. -/
theorem command_wal_equal_lsn_order_preserved :
    classifyV2Frames 0
      [{ lsn := 1, payloadHash := 10, durable := false, incomplete := true, missingDeps := false },
       { lsn := 1, payloadHash := 20, durable := false, incomplete := false, missingDeps := false }]
    = Except.ok [] := rfl

/-- Helper: a tail consisting solely of non-durable frames strictly above both
    `applied` and `frontier` does not alter `durableFrontier`. -/
def DiscardableTail (applied frontier : Nat) (tail : List WALFrame) : Prop :=
  ∀ f ∈ tail, f.durable = false ∧ applied < f.lsn ∧ frontier < f.lsn

private theorem durableFrontier_append_nondurable (pfx tail : List WALFrame)
    (hND : ∀ f ∈ tail, f.durable = false) :
    durableFrontier (pfx ++ tail) = durableFrontier pfx := by
  induction pfx with
  | nil =>
    induction tail with
    | nil => rfl
    | cons t ts ih =>
      have ht : t.durable = false := hND t (List.mem_cons_self ..)
      have hts : ∀ f ∈ ts, f.durable = false := fun f hf => hND f (List.mem_cons_of_mem _ hf)
      simpa [durableFrontier, ht] using ih hts
  | cons p ps ih =>
    simp [durableFrontier, ih]

private theorem classifyV2Loop_discarding_tail
    (applied frontier expected : Nat) (prevLSN : Option Nat) (tail : List WALFrame)
    (hExpGt : frontier < expected)
    (hTail : DiscardableTail applied frontier tail) :
    classifyV2Loop applied frontier expected prevLSN true tail = Except.ok [] := by
  induction tail generalizing prevLSN with
  | nil => rfl
  | cons f fs ih =>
    obtain ⟨hDur, hApp, hFr⟩ := hTail f (List.mem_cons_self ..)
    have hFs : DiscardableTail applied frontier fs :=
      fun g hg => hTail g (List.mem_cons_of_mem _ hg)
    have hNotApp : ¬ (f.lsn ≤ applied) := Nat.not_le.mpr hApp
    have hNotFr1 : decide (f.lsn ≤ frontier) = false := decide_eq_false (Nat.not_le.mpr hFr)
    have hNotFr2 : decide (expected ≤ frontier) = false := decide_eq_false (Nat.not_le.mpr hExpGt)
    unfold classifyV2Loop
    simp only [hNotApp, ↓reduceIte, hNotFr1, hNotFr2, hDur, Bool.or_self, Bool.and_false,
               Bool.true_or]
    exact ih (some f.lsn) hFs

/-- Conditioned torn-tail invariance: when a torn non-durable frame and any
    trailing non-durable frames lie strictly above the durable horizon (and
    the replay cursor has already passed `durableFrontier`), arbitrary trailing
    frames after the torn frame do not change the recovered prefix. -/
theorem command_wal_torn_tail_invariance
    (applied expected : Nat) (prevLSN : Option Nat)
    (pfx tailA tailB : List WALFrame) (tornFrame : WALFrame)
    (hTornInc : tornFrame.incomplete = true)
    (hTornND : tornFrame.durable = false)
    (hTornApp : applied < tornFrame.lsn)
    (hTornFr : durableFrontier pfx < tornFrame.lsn)
    (hExpGt : durableFrontier pfx < expected)
    (hTailA : DiscardableTail applied (durableFrontier pfx) tailA)
    (hTailB : DiscardableTail applied (durableFrontier pfx) tailB) :
    classifyV2Loop applied (durableFrontier (pfx ++ tornFrame :: tailA)) expected prevLSN false (tornFrame :: tailA) =
    classifyV2Loop applied (durableFrontier (pfx ++ tornFrame :: tailB)) expected prevLSN false (tornFrame :: tailB) := by
  have hND_A : ∀ f ∈ tornFrame :: tailA, f.durable = false := by
    intro f hf
    rcases List.mem_cons.mp hf with rfl | hmem
    · exact hTornND
    · exact (hTailA f hmem).1
  have hND_B : ∀ f ∈ tornFrame :: tailB, f.durable = false := by
    intro f hf
    rcases List.mem_cons.mp hf with rfl | hmem
    · exact hTornND
    · exact (hTailB f hmem).1
  rw [durableFrontier_append_nondurable pfx (tornFrame :: tailA) hND_A,
      durableFrontier_append_nondurable pfx (tornFrame :: tailB) hND_B]
  have hNotApp : ¬ (tornFrame.lsn ≤ applied) := Nat.not_le.mpr hTornApp
  have hNotFr1 : decide (tornFrame.lsn ≤ durableFrontier pfx) = false :=
    decide_eq_false (Nat.not_le.mpr hTornFr)
  have hNotFr2 : decide (expected ≤ durableFrontier pfx) = false :=
    decide_eq_false (Nat.not_le.mpr hExpGt)
  unfold classifyV2Loop
  simp only [hNotApp, ↓reduceIte, hTornInc, hTornND, hNotFr1, hNotFr2,
             Bool.or_self, Bool.and_false, Bool.or_true, Bool.true_or]
  rw [classifyV2Loop_discarding_tail applied (durableFrontier pfx) expected (some tornFrame.lsn) tailA hExpGt hTailA,
      classifyV2Loop_discarding_tail applied (durableFrontier pfx) expected (some tornFrame.lsn) tailB hExpGt hTailB]

/-- Missing required value-log dependencies at or below the durable horizon
    (or on any durable frame) fail closed (`ErrCommandWALMissingValueLogRID`),
    matching `engine/db/command_wal_v2_recovery.go:413-416`. -/
theorem command_wal_missing_deps_within_durable_horizon_rejected
    (applied frontier expected : Nat) (prevLSN : Option Nat) (discarding : Bool)
    (f : WALFrame) (rest : List WALFrame)
    (hAboveApp : applied < f.lsn)
    (hComplete : f.incomplete = false)
    (hContig : f.lsn = expected)
    (hNoDup : prevLSN ≠ some f.lsn)
    (hMissing : f.missingDeps = true)
    (hHoriz : f.lsn ≤ frontier ∨ f.durable = true) :
    classifyV2Loop applied frontier expected prevLSN discarding (f :: rest) =
    Except.error "command_wal: missing value-log dependency within durable horizon" := by
  have hNotApp : ¬ (f.lsn ≤ applied) := Nat.not_le.mpr hAboveApp
  have hPrev : (prevLSN == some f.lsn) = false := beq_false_of_ne hNoDup
  have hNotLt : decide (f.lsn < expected) = false := decide_eq_false (by omega)
  have hEq : (f.lsn == expected) = true := beq_iff_eq.mpr hContig
  have hCond : (decide (f.lsn ≤ frontier) || f.durable) = true := by
    rcases hHoriz with h1 | h2
    · simp [h1]
    · simp [h2]
  unfold classifyV2Loop
  simp [hNotApp, hComplete, hPrev, hNotLt, hEq, hMissing, hCond]

/-- A non-durable frame strictly above the durable horizon with missing
    dependencies truncates itself and all following discardable suffix frames
    (matching `TestClassifyCommandWALV2RelaxedSuffixAboveDurableFrontier`). -/
theorem command_wal_missing_deps_above_horizon_truncates_suffix
    (applied frontier expected : Nat) (prevLSN : Option Nat)
    (f : WALFrame) (tail : List WALFrame)
    (hAboveApp : applied < f.lsn)
    (hND : f.durable = false)
    (hMissing : f.missingDeps = true)
    (hAboveFr : frontier < f.lsn)
    (hExpGt : frontier < expected)
    (hTail : DiscardableTail applied frontier tail) :
    classifyV2Loop applied frontier expected prevLSN false (f :: tail) = Except.ok [] := by
  have hNotApp : ¬ (f.lsn ≤ applied) := Nat.not_le.mpr hAboveApp
  have hNotFr1 : decide (f.lsn ≤ frontier) = false := decide_eq_false (Nat.not_le.mpr hAboveFr)
  have hNotFr2 : decide (expected ≤ frontier) = false := decide_eq_false (Nat.not_le.mpr hExpGt)
  unfold classifyV2Loop
  simp only [hNotApp, ↓reduceIte, hND, hMissing, hNotFr1, hNotFr2,
             Bool.or_self, Bool.and_false, Bool.or_true]
  exact classifyV2Loop_discarding_tail applied frontier expected (some f.lsn) tail hExpGt hTail

/-- Any incomplete frame at or below the durable horizon (or marked durable)
    fails closed rather than silently truncating. -/
theorem command_wal_torn_within_durable_horizon_rejected
    (applied frontier expected : Nat) (prevLSN : Option Nat) (discarding : Bool)
    (f : WALFrame) (rest : List WALFrame)
    (hAboveApp : applied < f.lsn)
    (hInc : f.incomplete = true)
    (hHoriz : f.lsn ≤ frontier ∨ expected ≤ frontier ∨ f.durable = true) :
    classifyV2Loop applied frontier expected prevLSN discarding (f :: rest) =
    Except.error "command_wal: incomplete frame within durable horizon" := by
  have hNotApp : ¬ (f.lsn ≤ applied) := Nat.not_le.mpr hAboveApp
  unfold classifyV2Loop
  simp only [hNotApp, ↓reduceIte, hInc, Bool.true_and]
  have hCond : ((f.lsn ≤ frontier || expected ≤ frontier) || f.durable) = true := by
    rcases hHoriz with h1 | h2 | h3
    · simp [h1]
    · simp [h2]
    · simp [h3]
  simp [hCond]

/-- Replay-time duplicate LSN strictly above `applied` and within the durable
    horizon is deterministically rejected fail-closed (never silently skipped as
    already-applied). -/
theorem command_wal_duplicate_above_applied_rejected
    (applied frontier expected : Nat) (prevLSN : Option Nat) (discarding : Bool)
    (f : WALFrame) (rest : List WALFrame)
    (hAboveApp : applied < f.lsn)
    (hComplete : f.incomplete = false)
    (hDup : prevLSN = some f.lsn ∨ f.lsn < expected)
    (hAtOrBelow : f.lsn ≤ frontier ∨ expected ≤ frontier) :
    classifyV2Loop applied frontier expected prevLSN discarding (f :: rest) =
    Except.error "command_wal: non-contiguous or duplicate LSN within durable horizon" := by
  have hNotApp : ¬ (f.lsn ≤ applied) := Nat.not_le.mpr hAboveApp
  unfold classifyV2Loop
  simp only [hNotApp, ↓reduceIte, hComplete, Bool.false_and, Bool.false_eq_true]
  have hDupBool : ((prevLSN == some f.lsn) || (f.lsn < expected)) = true := by
    rcases hDup with hPrev | hLt
    · simp [hPrev]
    · simp [hLt]
  have hFrBool : (f.lsn ≤ frontier || expected ≤ frontier) = true := by
    rcases hAtOrBelow with h1 | h2
    · simp [h1]
    · simp [h2]
  simp [hDupBool, hFrBool]

/-- Any bridging LSN gap (`applied + 1 < f.lsn`) within the durable horizon is
    deterministically rejected fail-closed. -/
theorem command_wal_lsn_gap_rejected
    (applied frontier : Nat) (f : WALFrame) (rest : List WALFrame)
    (hComplete : f.incomplete = false)
    (hGap : applied + 1 < f.lsn)
    (hAtOrBelow : f.lsn ≤ frontier ∨ applied + 1 ≤ frontier) :
    classifyV2Loop applied frontier (applied + 1) none false (f :: rest) =
    Except.error "command_wal: non-contiguous or duplicate LSN within durable horizon" := by
  have hNotApp : ¬ (f.lsn ≤ applied) := by omega
  have hNotEq : (f.lsn == applied + 1) = false := beq_false_of_ne (by omega)
  have hFrBool : (f.lsn ≤ frontier || applied + 1 ≤ frontier) = true := by
    rcases hAtOrBelow with h1 | h2
    · simp [h1]
    · simp [h2]
  unfold classifyV2Loop
  simp [hNotApp, hComplete, hNotEq, hFrBool]

/-! ## 3. COW Cached Cut Frontier Partial Order & Prefix Retirement -/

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
  | advanceStableWAL (newW : Nat)     -- advances W up to C
  | sealPhysicalPrefix (s : SealedPrefix) -- seals S up to (V, C) without inventing W
  deriving DecidableEq, Repr

def stepCOWFrontiers (f : COWFrontiers) : COWTransition → COWFrontiers
  | .installAccepted newV newC =>
    { f with
      visibleLogicalSeq := max f.visibleLogicalSeq newV
      visibleCommandLSN := max f.visibleCommandLSN newC }
  | .advanceStableWAL newW =>
    { f with stableWALCSN := min (max f.stableWALCSN newW) f.visibleCommandLSN }
  | .sealPhysicalPrefix s =>
    { f with
      sealed := {
        logicalSequence := min (max f.sealed.logicalSequence s.logicalSequence) f.visibleLogicalSeq
        canonicalLSN    := min (max f.sealed.canonicalLSN s.canonicalLSN) f.visibleCommandLSN
      } }

/-- Every valid COW frontier transition preserves the two-coordinate partial order
    (`S.logicalSequence ≤ V`, `S.canonicalLSN ≤ C`, `W ≤ C`) without artificially
    coupling `V` to `C` or `S.canonicalLSN` to `W`. -/
theorem cow_frontier_hierarchy_preserved
    (f : COWFrontiers) (tr : COWTransition)
    (hWF : f.WellFormed) :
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
    exact ⟨hSV, hSC, Nat.min_le_right _ _⟩
  | sealPhysicalPrefix s =>
    simp only [stepCOWFrontiers, COWFrontiers.WellFormed]
    exact ⟨Nat.min_le_right _ _, Nat.min_le_right _ _, hWC⟩

/-- Witness that root-neutral (`V = 1, C = 3`) and physical-seal-only
    (`S.canonicalLSN = 1, W = 0`) states are valid under `COWFrontiers.WellFormed`. -/
theorem cow_frontier_allows_root_neutral_and_physical_seal :
    ({ visibleLogicalSeq := 1, visibleCommandLSN := 3, stableWALCSN := 0,
       sealed := { logicalSequence := 1, canonicalLSN := 1 } } : COWFrontiers).WellFormed := by
  simp [COWFrontiers.WellFormed]

/-- Retiring only entries covered on BOTH coordinates (`entrySeq ≤ S.logicalSequence`
    and `entryLSN ≤ S.canonicalLSN`) never drops any visible entry strictly beyond
    the sealed prefix on either coordinate. -/
theorem cow_prefix_retire_no_data_loss
    (f : COWFrontiers) (entrySeq entryLSN : Nat)
    (hWF : f.WellFormed)
    (hUnsealed : f.sealed.logicalSequence < entrySeq ∨ f.sealed.canonicalLSN < entryLSN)
    (hVisibleSeq : entrySeq ≤ f.visibleLogicalSeq)
    (hVisibleLSN : entryLSN ≤ f.visibleCommandLSN) :
    ¬ (entrySeq ≤ f.sealed.logicalSequence ∧ entryLSN ≤ f.sealed.canonicalLSN) ∧
    entrySeq ≤ f.visibleLogicalSeq ∧ entryLSN ≤ f.visibleCommandLSN := by
  have _ := hWF
  refine ⟨?_, hVisibleSeq, hVisibleLSN⟩
  intro ⟨hLeSeq, hLeLSN⟩
  rcases hUnsealed with hGtSeq | hGtLSN
  · exact Nat.not_le.mpr hGtSeq hLeSeq
  · exact Nat.not_le.mpr hGtLSN hLeLSN

/-! ## 4. GF(2) IEEE 802.3 CRC-32 Zero-Gap & Combine Algebra -/

/-- IEEE 802.3 reversed generator polynomial `0xEDB88320`. -/
def ieeePoly : BitVec 32 := 0xEDB88320#32

/-- All-ones pre/post-XOR mask `0xFFFFFFFF`. -/
def crcMask : BitVec 32 := 0xFFFFFFFF#32

/-- Single LFSR bit step in GF(2)[x] / P(x): strictly linear over XOR! -/
def crc32StepBit (r : BitVec 32) : BitVec 32 :=
  if r.getLsbD 0 then (r >>> 1) ^^^ ieeePoly else r >>> 1

/-- 8-bit linear shift operator (processing one zero byte in raw LFSR state). -/
def crc32ZeroByte (r : BitVec 32) : BitVec 32 :=
  crc32StepBit (crc32StepBit (crc32StepBit (crc32StepBit
    (crc32StepBit (crc32StepBit (crc32StepBit (crc32StepBit r)))))))

/-- Process one byte `b` in raw (pre-inverted) LFSR state. -/
def crc32RawByte (r : BitVec 32) (b : UInt8) : BitVec 32 :=
  crc32ZeroByte (r ^^^ BitVec.ofNat 32 b.toNat)

/-- Process a byte list in raw LFSR state. -/
def crc32RawFold : BitVec 32 → List UInt8 → BitVec 32
  | r, [] => r
  | r, b :: bs => crc32RawFold (crc32RawByte r b) bs

/-- Advance raw LFSR state across `n` zero bytes (models GF(2) matrix exponentiation). -/
def crc32RawShiftZeros : BitVec 32 → Nat → BitVec 32
  | r, 0 => r
  | r, n + 1 => crc32RawShiftZeros (crc32ZeroByte r) n

/-- Standard IEEE 802.3 incremental update (`hash/crc32.Update`). -/
def crc32Update (crc : BitVec 32) (bs : List UInt8) : BitVec 32 :=
  (crc32RawFold (crc ^^^ crcMask) bs) ^^^ crcMask

/-- Standard IEEE 802.3 checksum (`hash/crc32.ChecksumIEEE`). -/
def crc32IEEE (bs : List UInt8) : BitVec 32 :=
  crc32Update 0#32 bs

/-- Algebraic zero-gap advancement (`crc.AppendZeros`), applying IEEE pre/post-XOR! -/
def crc32AppendZeros (crc : BitVec 32) (n : Nat) : BitVec 32 :=
  (crc32RawShiftZeros (crc ^^^ crcMask) n) ^^^ crcMask

/-- Algebraic CRC combination (`crc.Combine(crc1, crc2, len2)`):
    shifts `crc1` (with `0` pre/post-XOR because the two `crcMask` shifts cancel!)
    and XORs with `crc2`. -/
def crc32Combine (crc1 crc2 : BitVec 32) (len2 : Nat) : BitVec 32 :=
  (crc32RawShiftZeros crc1 len2) ^^^ crc2

-- Helper lemmas: exact GF(2) linearity of `crc32StepBit`, `crc32ZeroByte`, and `crc32RawShiftZeros`.

private theorem crc32StepBit_xor (x y : BitVec 32) :
    crc32StepBit (x ^^^ y) = crc32StepBit x ^^^ crc32StepBit y := by
  unfold crc32StepBit
  have hLsb : (x ^^^ y).getLsbD 0 = xor (x.getLsbD 0) (y.getLsbD 0) := by
    simp
  rw [hLsb]
  cases hx : x.getLsbD 0 <;> cases hy : y.getLsbD 0 <;>
  · apply BitVec.eq_of_getLsbD_eq
    intro i
    simp [Bool.xor_comm, Bool.xor_left_comm]

private theorem crc32ZeroByte_xor (x y : BitVec 32) :
    crc32ZeroByte (x ^^^ y) = crc32ZeroByte x ^^^ crc32ZeroByte y := by
  simp only [crc32ZeroByte, crc32StepBit_xor]

private theorem crc32RawShiftZeros_xor (x y : BitVec 32) (n : Nat) :
    crc32RawShiftZeros (x ^^^ y) n = crc32RawShiftZeros x n ^^^ crc32RawShiftZeros y n := by
  induction n generalizing x y with
  | zero => rfl
  | succ k ih =>
    simp only [crc32RawShiftZeros, crc32ZeroByte_xor, ih]

private theorem crc32RawShiftZeros_add (r : BitVec 32) (m n : Nat) :
    crc32RawShiftZeros (crc32RawShiftZeros r m) n = crc32RawShiftZeros r (m + n) := by
  induction m generalizing r with
  | zero => simp [crc32RawShiftZeros]
  | succ k ih =>
    simp only [crc32RawShiftZeros, Nat.succ_add]
    exact ih (crc32ZeroByte r)

private theorem crc32RawFold_append (r : BitVec 32) (a b : List UInt8) :
    crc32RawFold r (a ++ b) = crc32RawFold (crc32RawFold r a) b := by
  induction a generalizing r with
  | nil => rfl
  | cons x xs ih => simp [crc32RawFold, ih]

private theorem crc32RawFold_replicate_zero (r : BitVec 32) (n : Nat) :
    crc32RawFold r (List.replicate n 0) = crc32RawShiftZeros r n := by
  induction n generalizing r with
  | zero => rfl
  | succ k ih =>
    simp only [List.replicate_succ, crc32RawFold, crc32RawByte, crc32RawShiftZeros]
    have hZero : (0 : UInt8).toNat = 0 := rfl
    rw [hZero]
    have hXor0 : r ^^^ BitVec.ofNat 32 0 = r := by
      apply BitVec.eq_of_getLsbD_eq; intro i; simp
    rw [hXor0]
    exact ih (crc32ZeroByte r)

private theorem crc32RawFold_xor_shift (x y : BitVec 32) (bs : List UInt8) :
    crc32RawFold (x ^^^ y) bs = crc32RawShiftZeros x bs.length ^^^ crc32RawFold y bs := by
  induction bs generalizing x y with
  | nil => simp [crc32RawFold, crc32RawShiftZeros]
  | cons b rest ih =>
    simp only [List.length_cons, crc32RawFold, crc32RawByte]
    have hAssoc : (x ^^^ y) ^^^ BitVec.ofNat 32 b.toNat = x ^^^ (y ^^^ BitVec.ofNat 32 b.toNat) := by
      apply BitVec.eq_of_getLsbD_eq; intro i; simp
    rw [hAssoc, crc32ZeroByte_xor, ih]
    simp only [crc32RawShiftZeros]

private theorem xor_mask_cancel (x : BitVec 32) : (x ^^^ crcMask) ^^^ crcMask = x := by
  apply BitVec.eq_of_getLsbD_eq; intro i; simp

/-- `crc.AppendZeros` is additive: advancing by `m` then `n` equals advancing by `m + n`. -/
theorem crc_append_zeros_additive (c : BitVec 32) (m n : Nat) :
    crc32AppendZeros (crc32AppendZeros c m) n = crc32AppendZeros c (m + n) := by
  simp only [crc32AppendZeros, xor_mask_cancel, crc32RawShiftZeros_add]

/-- `crc.AppendZeros` is bit-exact with `crc32Update c (List.replicate n 0)`. -/
theorem crc_append_zeros_exact (c : BitVec 32) (n : Nat) :
    crc32AppendZeros c n = crc32Update c (List.replicate n 0) := by
  simp only [crc32AppendZeros, crc32Update, crc32RawFold_replicate_zero]

/-- Zero-gap page checksum splitting (`page.CalculateChecksumWithZeroGap`):
    folding `prefix`, algebraically advancing `gap` zero bytes, and folding
    `suffix` is bit-exact with hashing `prefix ++ 0^gap ++ suffix`. -/
theorem crc_zero_gap_split_exact (pfx sfx : List UInt8) (gap : Nat) :
    crc32IEEE (pfx ++ List.replicate gap 0 ++ sfx) =
    crc32Update (crc32AppendZeros (crc32IEEE pfx) gap) sfx := by
  simp only [crc32IEEE, crc32Update, crc32AppendZeros, xor_mask_cancel,
             crc32RawFold_append, crc32RawFold_replicate_zero]

/-- Algebraic `crc.Combine(CRC(a), CRC(b), len(b))` is bit-exact with `CRC(a ++ b)`. -/
theorem crc_combine_exact (a b : List UInt8) :
    crc32Combine (crc32IEEE a) (crc32IEEE b) b.length = crc32IEEE (a ++ b) := by
  simp only [crc32Combine, crc32IEEE, crc32Update, crc32RawFold_append]
  have hStart : (0#32 ^^^ crcMask) = crcMask := by
    apply BitVec.eq_of_getLsbD_eq; intro i; simp
  rw [hStart]
  -- Decompose `crc32RawFold (crc32RawFold crcMask a) b` using linearity around `crcMask`
  have hDecomp :
      crc32RawFold (crc32RawFold crcMask a) b =
      crc32RawShiftZeros (crc32RawFold crcMask a ^^^ crcMask) b.length ^^^
      crc32RawFold crcMask b := by
    have hId : crc32RawFold crcMask a = (crc32RawFold crcMask a ^^^ crcMask) ^^^ crcMask := by
      rw [xor_mask_cancel]
    conv => lhs; rw [hId]
    exact crc32RawFold_xor_shift (crc32RawFold crcMask a ^^^ crcMask) crcMask b
  rw [hDecomp]
  apply BitVec.eq_of_getLsbD_eq
  intro i
  simp

/-! ## 5. StoreID Rejection, Dependency-Fenced Durability, Snapshot Retention & Swizzle Safety -/

/-- Validate a discovered Command WAL segment's `StoreID` against the durable
    root's `StoreID`. `0` represents an unbound legacy fixture; any disagreement
    between two non-zero `StoreID`s fails closed (`false`). -/
def storeIDCompatible (rootStoreID walStoreID : Nat) : Bool :=
  if rootStoreID == 0 || walStoreID == 0 then true
  else rootStoreID == walStoreID

/-- Any non-zero WAL `StoreID` different from a non-zero durable root `StoreID`
    is deterministically rejected regardless of LSN or epoch. -/
theorem foreign_store_id_never_replayed
    (rootStoreID walStoreID : Nat)
    (hRootNZ : rootStoreID ≠ 0)
    (hWalNZ : walStoreID ≠ 0)
    (hNeq : rootStoreID ≠ walStoreID) :
    storeIDCompatible rootStoreID walStoreID = false := by
  unfold storeIDCompatible
  have h1 : (rootStoreID == 0) = false := beq_false_of_ne hRootNZ
  have h2 : (walStoreID == 0) = false := beq_false_of_ne hWalNZ
  have h3 : (rootStoreID == walStoreID) = false := beq_false_of_ne hNeq
  simp [h1, h2, h3]

structure Dependency where
  depId   : Nat
  durable : Bool
  deriving DecidableEq, Repr

structure DurableCommitCert where
  durableBarrier : Nat
  deps           : List Dependency
  allCovered     : ∀ d ∈ deps, d.durable = true ∧ d.depId ≤ durableBarrier

/-- Acknowledging a commit only after obtaining a `DurableCommitCert` guarantees
    every captured value-log / leaf-log dependency is durable and within the
    durable barrier. -/
theorem acknowledged_durability_covers_dependencies
    (cert : DurableCommitCert) (d : Dependency) (hMem : d ∈ cert.deps) :
    d.durable = true ∧ d.depId ≤ cert.durableBarrier :=
  cert.allCovered d hMem

/-- A page/segment `p` is eligible for reclamation/reuse only if no active
    retained snapshot references `p`. -/
def reclaimEligible (activeSnapshots : List (List Nat)) (p : Nat) : Bool :=
  activeSnapshots.all (fun snapPages => !snapPages.contains p)

/-- If any active retained snapshot holds page/segment `p`, `p` is never
    eligible for reclamation or reuse. -/
theorem retained_snapshot_prevents_page_reuse
    (activeSnapshots : List (List Nat)) (snap : List Nat) (p : Nat)
    (hSnap : snap ∈ activeSnapshots)
    (hPage : p ∈ snap) :
    reclaimEligible activeSnapshots p = false := by
  unfold reclaimEligible
  induction activeSnapshots with
  | nil => cases hSnap
  | cons s ss ih =>
    simp only [List.all_cons]
    rcases List.mem_cons.mp hSnap with rfl | hTail
    · simp [hPage]
    · rw [ih hTail]
      simp

structure RouteEntry where
  pageId      : Nat
  epoch       : Nat
  invalidated : Bool
  deriving DecidableEq, Repr

/-- Swizzle dereference guard (matches `#128` `C8` in `internal/tree/internal_route_cache.go`). -/
def canFollowSwizzle (entry : RouteEntry) (curEpoch expectedPageId : Nat) : Bool :=
  !entry.invalidated && (entry.epoch == curEpoch) && (entry.pageId == expectedPageId)

/-- Checking `!invalidated && entry.epoch == curEpoch && entry.pageId == expectedPageId`
    guarantees a swizzled route pointer is never followed after eviction/invalidation,
    cache-clear epoch bump, or page-ID mismatch. -/
theorem swizzle_invalidated_or_epoch_mismatch_never_followed
    (entry : RouteEntry) (curEpoch expectedPageId : Nat)
    (hStale : entry.invalidated = true ∨ entry.epoch ≠ curEpoch ∨ entry.pageId ≠ expectedPageId) :
    canFollowSwizzle entry curEpoch expectedPageId = false := by
  unfold canFollowSwizzle
  rcases hStale with hInv | hEpoch | hPage
  · simp [hInv]
  · have hE : (entry.epoch == curEpoch) = false := beq_false_of_ne hEpoch
    simp [hE]
  · have hP : (entry.pageId == expectedPageId) = false := beq_false_of_ne hPage
    simp [hP]

end TreeDBProofs

-- Audit axiom footprint: every exported theorem must depend ONLY on standard
-- Lean 4 core axioms (zero placeholder or custom axioms).
#print axioms TreeDBProofs.v6_capsule_equal_commit_seq_rejected
#print axioms TreeDBProofs.v6_capsule_torn_slot_invariance
#print axioms TreeDBProofs.v6_capsule_commit_monotonicity
#print axioms TreeDBProofs.command_wal_multilane_out_of_order_recovered
#print axioms TreeDBProofs.command_wal_equal_lsn_order_preserved
#print axioms TreeDBProofs.command_wal_torn_tail_invariance
#print axioms TreeDBProofs.command_wal_torn_within_durable_horizon_rejected
#print axioms TreeDBProofs.command_wal_missing_deps_within_durable_horizon_rejected
#print axioms TreeDBProofs.command_wal_missing_deps_above_horizon_truncates_suffix
#print axioms TreeDBProofs.command_wal_duplicate_above_applied_rejected
#print axioms TreeDBProofs.command_wal_lsn_gap_rejected
#print axioms TreeDBProofs.cow_frontier_hierarchy_preserved
#print axioms TreeDBProofs.cow_frontier_allows_root_neutral_and_physical_seal
#print axioms TreeDBProofs.cow_prefix_retire_no_data_loss
#print axioms TreeDBProofs.crc_append_zeros_additive
#print axioms TreeDBProofs.crc_append_zeros_exact
#print axioms TreeDBProofs.crc_zero_gap_split_exact
#print axioms TreeDBProofs.crc_combine_exact
#print axioms TreeDBProofs.foreign_store_id_never_replayed
#print axioms TreeDBProofs.acknowledged_durability_covers_dependencies
#print axioms TreeDBProofs.retained_snapshot_prevents_page_reuse
#print axioms TreeDBProofs.swizzle_invalidated_or_epoch_mismatch_never_followed
