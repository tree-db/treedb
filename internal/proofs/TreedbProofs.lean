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

/-- V6 A/B selection monotonicity over `commitSeq`: given a valid `oldSlot` and
    a candidate `newSlot` with strictly higher `commitSeq`, `selectCapsule`
    always returns a valid slot whose `commitSeq` is at least `oldSlot.commitSeq`
    (choosing `oldSlot` if `newSlot` is invalid/torn, and `newSlot` if valid).
    This theorem models slot selection only and does not relate `durableSeq` or
    model physical `PRIMARY` write fences. -/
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

/-- Command WAL V2 frame matching `engine/db/command_wal_v2_recovery.go:359-424`,
    including physical coordinate tie-breakers `(lane, segSeq, offset)`. -/
structure WALFrame where
  lsn         : Nat
  lane        : Nat := 0
  segSeq      : Nat := 0
  offset      : Nat := 0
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

/-- V2 recovery classifier matching the post-preflight loop of
    `classifyCommandWALV2Frames` (`engine/db/command_wal_v2_recovery.go:385-424`):
    - Assumes Go's preflight V2 metadata validation (`command_wal_v2_recovery.go:371-378`,
      checking version, durability class, and barrier-frame invariants) has
      already succeeded on every input frame.
    - Models LSNs in unbounded `Nat` (`expected := f.lsn + 1`), so correspondence
      with Go's `uint64` arithmetic assumes `expected` does not wrap at `MaxUint64`.
    - Tracks `applied` (already-applied horizon) separately from `expected` so
      replay-time duplicates (`applied < lsn < expected` or `prevLSN == some lsn`)
      are NEVER misclassified as already-applied.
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

/-- Lexicographic coordinate comparison matching `sort.SliceStable(ordered, ...)`
    in `engine/db/command_wal_v2_recovery.go:359-370`:
    `(lsn, lane, segSeq, offset)`. Returns `true` when `f ≤ g` so equal keys
    preserve their original relative order stably. -/
def walFrameLessEq (f g : WALFrame) : Bool :=
  if f.lsn != g.lsn then f.lsn < g.lsn
  else if f.lane != g.lane then f.lane < g.lane
  else if f.segSeq != g.segSeq then f.segSeq < g.segSeq
  else f.offset ≤ g.offset

/-- Stable ascending insertion sort by `(lsn, lane, segSeq, offset)`, matching
    `sort.SliceStable(ordered, ...)` in `engine/db/command_wal_v2_recovery.go:359-370`. -/
def insertWALFrameByLSN (f : WALFrame) : List WALFrame → List WALFrame
  | [] => [f]
  | g :: gs =>
    if walFrameLessEq f g then f :: g :: gs
    else g :: insertWALFrameByLSN f gs

def sortWALFramesByLSN : List WALFrame → List WALFrame
  | [] => []
  | f :: fs => insertWALFrameByLSN f (sortWALFramesByLSN fs)

/-- Modeled replay-candidate entrypoint matching the sorting + classification
    stages of `classifyCommandWALV2Frames` (`engine/db/command_wal_v2_recovery.go:359-424`,
    assuming valid post-preflight V2 frame metadata and non-wrapping `uint64`
    LSNs): sorts physical frames stably by `(lsn, lane, segSeq, offset)` before
    running `classifyV2Loop`. -/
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

/-- Witness that equal-LSN frames are ordered by `(lane, segSeq, offset)` just
    like `engine/db/command_wal_v2_recovery.go:359-370`: an incomplete relaxed
    LSN 1 frame from lane 1 arriving before a complete relaxed LSN 1 frame from
    lane 0 is sorted after lane 0, so lane 0's complete frame is recovered and
    lane 1's incomplete duplicate is discarded. -/
theorem command_wal_equal_lsn_coordinate_order :
    classifyV2Frames 0
      [{ lsn := 1, lane := 1, payloadHash := 10, durable := false, incomplete := true, missingDeps := false },
       { lsn := 1, lane := 0, payloadHash := 20, durable := false, incomplete := false, missingDeps := false }]
    = Except.ok [(1, 20)] := rfl

/-- Witness that equal-LSN, equal-coordinate frame order is preserved stably by
    `sortWALFramesByLSN`: an incomplete relaxed frame at LSN 1 followed by a
    complete relaxed frame at LSN 1 with identical coordinates discards both. -/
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

private theorem mem_insertWALFrameByLSN (x f : WALFrame) (ys : List WALFrame) :
    x ∈ insertWALFrameByLSN f ys ↔ x = f ∨ x ∈ ys := by
  induction ys with
  | nil => simp [insertWALFrameByLSN]
  | cons y ys ih =>
    unfold insertWALFrameByLSN
    split
    · simp
    · simp only [List.mem_cons, ih]
      constructor
      · intro h
        rcases h with rfl | rfl | hm
        · exact Or.inr (Or.inl rfl)
        · exact Or.inl rfl
        · exact Or.inr (Or.inr hm)
      · intro h
        rcases h with rfl | rfl | hm
        · exact Or.inr (Or.inl rfl)
        · exact Or.inl rfl
        · exact Or.inr (Or.inr hm)

private theorem mem_sortWALFramesByLSN (x : WALFrame) (xs : List WALFrame) :
    x ∈ sortWALFramesByLSN xs ↔ x ∈ xs := by
  induction xs with
  | nil => simp [sortWALFramesByLSN]
  | cons y ys ih =>
    simp only [sortWALFramesByLSN, mem_insertWALFrameByLSN, List.mem_cons, ih]

private theorem walFrameLessEq_of_lsn_lt {f g : WALFrame} (h : f.lsn < g.lsn) :
    walFrameLessEq f g = true := by
  have hNe : (f.lsn != g.lsn) = true := bne_iff_ne.mpr (Nat.ne_of_lt h)
  simp [walFrameLessEq, hNe, h]

private theorem insertWALFrameByLSN_append_of_lt
    (f : WALFrame) (xs ys : List WALFrame)
    (hAll : ∀ y ∈ ys, f.lsn < y.lsn) :
    insertWALFrameByLSN f (xs ++ ys) = insertWALFrameByLSN f xs ++ ys := by
  induction xs with
  | nil =>
    cases ys with
    | nil => rfl
    | cons y ys' =>
      have hLt : f.lsn < y.lsn := hAll y (List.mem_cons_self ..)
      simp [insertWALFrameByLSN, walFrameLessEq_of_lsn_lt hLt]
  | cons x xs' ih =>
    simp only [List.cons_append, insertWALFrameByLSN]
    split
    · rfl
    · simp [ih]

private theorem sortWALFramesByLSN_append_of_lt
    (xs ys : List WALFrame)
    (hAll : ∀ x ∈ xs, ∀ y ∈ ys, x.lsn < y.lsn) :
    sortWALFramesByLSN (xs ++ ys) = sortWALFramesByLSN xs ++ sortWALFramesByLSN ys := by
  induction xs with
  | nil => rfl
  | cons x xs' ih =>
    simp only [List.cons_append, sortWALFramesByLSN]
    have hRest : ∀ x' ∈ xs', ∀ y ∈ ys, x'.lsn < y.lsn :=
      fun x' hx' y hy => hAll x' (List.mem_cons_of_mem _ hx') y hy
    rw [ih hRest]
    apply insertWALFrameByLSN_append_of_lt
    intro y hy
    have hy' : y ∈ ys := (mem_sortWALFramesByLSN y ys).mp hy
    exact hAll x (List.mem_cons_self ..) y hy'

private theorem sortWALFramesByLSN_cons_of_lt
    (f : WALFrame) (ys : List WALFrame)
    (hAll : ∀ y ∈ ys, f.lsn < y.lsn) :
    sortWALFramesByLSN (f :: ys) = f :: sortWALFramesByLSN ys := by
  have h : sortWALFramesByLSN ([f] ++ ys) = sortWALFramesByLSN [f] ++ sortWALFramesByLSN ys :=
    sortWALFramesByLSN_append_of_lt [f] ys (fun x hx y hy => by
      simp only [List.mem_singleton] at hx
      subst hx
      exact hAll y hy)
  simpa [sortWALFramesByLSN, insertWALFrameByLSN] using h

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

private theorem classifyV2Loop_torn_suffix_ok
    (applied frontier expected : Nat) (prevLSN : Option Nat) (discarding : Bool)
    (tornFrame : WALFrame) (tail : List WALFrame)
    (hTornInc : tornFrame.incomplete = true)
    (hTornND : tornFrame.durable = false)
    (hTornApp : applied < tornFrame.lsn)
    (hTornFr : frontier < tornFrame.lsn)
    (hExpGt : frontier < expected)
    (hTail : DiscardableTail applied frontier tail) :
    classifyV2Loop applied frontier expected prevLSN discarding (tornFrame :: tail) = Except.ok [] := by
  have hNotApp : ¬ (tornFrame.lsn ≤ applied) := Nat.not_le.mpr hTornApp
  have hNotFr1 : decide (tornFrame.lsn ≤ frontier) = false := decide_eq_false (Nat.not_le.mpr hTornFr)
  have hNotFr2 : decide (expected ≤ frontier) = false := decide_eq_false (Nat.not_le.mpr hExpGt)
  unfold classifyV2Loop
  simp only [hNotApp, ↓reduceIte, hTornInc, hTornND, hNotFr1, hNotFr2,
             Bool.or_self, Bool.and_false, Bool.or_true, Bool.true_or]
  exact classifyV2Loop_discarding_tail applied frontier expected (some tornFrame.lsn) tail hExpGt hTail

/-- Prefix traversal lemma: running `classifyV2Loop` across a prefix `pfx`
    followed by a discardable torn suffix produces identical results for any
    two discardable suffixes `tailA` and `tailB` once the loop reaches the
    suffix strictly past `frontier`. Every complete durable frame in `pfx`
    forces `expected` past its LSN (unless `pfx` itself errors earlier, in which
    case both sides return the identical error). -/
private theorem classifyV2Loop_prefix_torn_tail_invariance
    (applied frontier : Nat)
    (pfx tailA tailB : List WALFrame) (tornFrame : WALFrame)
    (hTornInc : tornFrame.incomplete = true)
    (hTornND : tornFrame.durable = false)
    (hTornApp : applied < tornFrame.lsn)
    (hTornFr : frontier < tornFrame.lsn)
    (hTailA : DiscardableTail applied frontier tailA)
    (hTailB : DiscardableTail applied frontier tailB) :
    ∀ (expected : Nat) (prevLSN : Option Nat) (discarding : Bool),
      applied < expected →
      (∀ f ∈ pfx, ((!f.incomplete && f.durable) = true) → f.lsn ≤ frontier) →
      (frontier = 0 ∨ frontier < expected ∨
        ∃ f, f ∈ pfx ∧ ((!f.incomplete && f.durable) = true) ∧ f.lsn = frontier) →
      (discarding = true → frontier < expected) →
      classifyV2Loop applied frontier expected prevLSN discarding (pfx ++ tornFrame :: tailA) =
      classifyV2Loop applied frontier expected prevLSN discarding (pfx ++ tornFrame :: tailB) := by
  induction pfx with
  | nil =>
    intro expected prevLSN discarding hAppExp _ hReach _
    have hExpGt : frontier < expected := by
      rcases hReach with rfl | hGt | ⟨_, hMem, _⟩
      · omega
      · exact hGt
      · cases hMem
    simp only [List.nil_append]
    rw [classifyV2Loop_torn_suffix_ok applied frontier expected prevLSN discarding tornFrame tailA
          hTornInc hTornND hTornApp hTornFr hExpGt hTailA,
        classifyV2Loop_torn_suffix_ok applied frontier expected prevLSN discarding tornFrame tailB
          hTornInc hTornND hTornApp hTornFr hExpGt hTailB]
  | cons p ps ih =>
    intro expected prevLSN discarding hAppExp hBound hReach hDiscExp
    have hBoundPs : ∀ f ∈ ps, ((!f.incomplete && f.durable) = true) → f.lsn ≤ frontier :=
      fun f hf => hBound f (List.mem_cons_of_mem _ hf)
    simp only [List.cons_append]
    unfold classifyV2Loop
    by_cases hPApp : p.lsn ≤ applied
    · simp only [hPApp, ↓reduceIte]
      have hReachPs : frontier = 0 ∨ frontier < expected ∨
          ∃ f, f ∈ ps ∧ ((!f.incomplete && f.durable) = true) ∧ f.lsn = frontier := by
        rcases hReach with rfl | hGt | ⟨f, hf, hFD, hFEq⟩
        · exact Or.inl rfl
        · exact Or.inr (Or.inl hGt)
        · rcases List.mem_cons.mp hf with rfl | hPs
          · exact Or.inr (Or.inl (by omega))
          · exact Or.inr (Or.inr ⟨f, hPs, hFD, hFEq⟩)
      exact ih expected prevLSN discarding hAppExp hBoundPs hReachPs hDiscExp
    · simp only [hPApp, ↓reduceIte]
      split
      · rfl -- incomplete within durable horizon => identical error
      · split
        · rfl -- duplicate/non-contiguous within durable horizon => identical error
        · split
          · rfl -- missing deps within durable horizon => identical error
          · split
            · -- enters or stays in discarding mode strictly above durable horizon
              rename_i hNotErr1 hNotErr2 hNotErr3 hEnterDisc
              have hExpGt : frontier < expected := by
                by_cases hD : discarding = true
                · exact hDiscExp hD
                · have hDFalse : discarding = false := Bool.eq_false_iff.mpr hD
                  by_cases hGt : frontier < expected
                  · exact hGt
                  · exfalso
                    have hExpLe : expected ≤ frontier := Nat.not_lt.mp hGt
                    have hAtOrBelow : (decide (p.lsn ≤ frontier) || decide (expected ≤ frontier)) = true := by
                      simp [hExpLe]
                    simp only [hDFalse, Bool.false_or] at hEnterDisc
                    by_cases hInc : p.incomplete = true
                    · apply hNotErr1; simp [hInc, hAtOrBelow]
                    · have hIncF : p.incomplete = false := Bool.eq_false_iff.mpr hInc
                      by_cases hDupOrGap : (((prevLSN == some p.lsn) || decide (p.lsn < expected)) || !(p.lsn == expected)) = true
                      · apply hNotErr2; simp [hDupOrGap, hAtOrBelow]
                      · have hDupF : ((prevLSN == some p.lsn) || decide (p.lsn < expected)) = false := by
                          cases h1 : ((prevLSN == some p.lsn) || decide (p.lsn < expected))
                          · rfl
                          · exfalso; apply hDupOrGap; simp [h1]
                        have hContigT : (p.lsn == expected) = true := by
                          cases h2 : (p.lsn == expected)
                          · exfalso; apply hDupOrGap; simp [h2]
                          · rfl
                        have hMiss : p.missingDeps = true := by
                          simp [hIncF, hDupF, hContigT] at hEnterDisc
                          exact hEnterDisc
                        have hEqExp : p.lsn = expected := beq_iff_eq.mp hContigT
                        have hPLe : p.lsn ≤ frontier := hEqExp ▸ hExpLe
                        apply hNotErr3; simp [hMiss, hPLe]
              exact ih expected (some p.lsn) true hAppExp hBoundPs (Or.inr (Or.inl hExpGt)) (fun _ => hExpGt)
            · -- accepted frame: `expected` advances to `p.lsn + 1`
              rename_i _ _ _ hNotDisc
              have hPAppLt : applied < p.lsn := Nat.not_le.mp hPApp
              have hNewAppExp : applied < p.lsn + 1 := by omega
              have hNotDiscF : ((((discarding || p.incomplete) || ((prevLSN == some p.lsn) || decide (p.lsn < expected))) || !(p.lsn == expected)) || p.missingDeps) = false :=
                Bool.eq_false_iff.mpr hNotDisc
              have hContig : p.lsn = expected := by
                have hEq : (!(p.lsn == expected)) = false := by
                  cases hC : (p.lsn == expected)
                  · simp [hC] at hNotDiscF
                  · rfl
                exact beq_iff_eq.mp (by simpa using hEq)
              have hReachPs : frontier = 0 ∨ frontier < p.lsn + 1 ∨
                  ∃ f, f ∈ ps ∧ ((!f.incomplete && f.durable) = true) ∧ f.lsn = frontier := by
                rcases hReach with rfl | hGt | ⟨f, hf, hFD, hFEq⟩
                · exact Or.inl rfl
                · exact Or.inr (Or.inl (by omega))
                · rcases List.mem_cons.mp hf with rfl | hPs
                  · exact Or.inr (Or.inl (by omega))
                  · exact Or.inr (Or.inr ⟨f, hPs, hFD, hFEq⟩)
              have hRec := ih (p.lsn + 1) (some p.lsn) false hNewAppExp hBoundPs hReachPs (by intro h; cases h)
              rw [hRec]

private theorem durableFrontier_spec (xs : List WALFrame) :
    (∀ f ∈ xs, ((!f.incomplete && f.durable) = true) → f.lsn ≤ durableFrontier xs) ∧
    (durableFrontier xs = 0 ∨ ∃ f, f ∈ xs ∧ ((!f.incomplete && f.durable) = true) ∧ f.lsn = durableFrontier xs) := by
  induction xs with
  | nil =>
    exact ⟨(fun _ h => by cases h), Or.inl rfl⟩
  | cons x xs ih =>
    rcases ih with ⟨hLe, hWit⟩
    unfold durableFrontier
    cases hXD : (!x.incomplete && x.durable) with
    | false =>
      simp only [Bool.false_eq_true, ↓reduceIte]
      constructor
      · intro f hf hFD
        rcases List.mem_cons.mp hf with rfl | hMem
        · rw [hXD] at hFD; cases hFD
        · exact hLe f hMem hFD
      · rcases hWit with h0 | ⟨f, hf, hFD, hEq⟩
        · exact Or.inl h0
        · exact Or.inr ⟨f, List.mem_cons_of_mem _ hf, hFD, hEq⟩
    | true =>
      simp only [↓reduceIte]
      constructor
      · intro f hf hFD
        rcases List.mem_cons.mp hf with rfl | hMem
        · exact Nat.le_max_left _ _
        · exact Nat.le_trans (hLe f hMem hFD) (Nat.le_max_right _ _)
      · by_cases hCmp : x.lsn ≥ durableFrontier xs
        · have hMax : max x.lsn (durableFrontier xs) = x.lsn := Nat.max_eq_left hCmp
          rw [hMax]
          exact Or.inr ⟨x, List.mem_cons_self .., hXD, rfl⟩
        · have hMax : max x.lsn (durableFrontier xs) = durableFrontier xs :=
            Nat.max_eq_right (Nat.le_of_lt (Nat.not_le.mp hCmp))
          rw [hMax]
          rcases hWit with h0 | ⟨f, hf, hFD, hEq⟩
          · exact Or.inl h0
          · exact Or.inr ⟨f, List.mem_cons_of_mem _ hf, hFD, hEq⟩

/-- Classifier replay-candidate torn-tail invariance (`classifyV2Frames`): for
    any prefix `pfx` whose frames lie strictly below `tornFrame.lsn`, and any
    two non-durable suffixes `tailA`, `tailB` strictly above `tornFrame.lsn`
    (with `tornFrame` incomplete, non-durable, and strictly above `applied`
    and `durableFrontier (sortWALFramesByLSN pfx)`), changing the trailing
    suffix after `tornFrame` leaves the modeled replay-candidate result (either
    the accepted prefix or error returned by `classifyV2Frames`) identical.
    (Note: Go's full recovery diagnostics such as `DiscardSuffix`,
    `DiscardedFrameCount`, and multi-segment repair truncation are outside this
    replay-candidate model.) -/
theorem command_wal_torn_tail_invariance
    (applied : Nat)
    (pfx tailA tailB : List WALFrame) (tornFrame : WALFrame)
    (hTornInc : tornFrame.incomplete = true)
    (hTornND : tornFrame.durable = false)
    (hTornApp : applied < tornFrame.lsn)
    (hPfxLt : ∀ p ∈ pfx, p.lsn < tornFrame.lsn)
    (hTailALt : ∀ t ∈ tailA, tornFrame.lsn < t.lsn)
    (hTailBLt : ∀ t ∈ tailB, tornFrame.lsn < t.lsn)
    (hTailAND : ∀ t ∈ tailA, t.durable = false)
    (hTailBND : ∀ t ∈ tailB, t.durable = false) :
    classifyV2Frames applied (pfx ++ tornFrame :: tailA) =
    classifyV2Frames applied (pfx ++ tornFrame :: tailB) := by
  unfold classifyV2Frames
  dsimp only
  have hPfxTailA : ∀ p ∈ pfx, ∀ y ∈ tornFrame :: tailA, p.lsn < y.lsn := by
    intro p hp y hy
    rcases List.mem_cons.mp hy with rfl | hMem
    · exact hPfxLt p hp
    · exact Nat.lt_trans (hPfxLt p hp) (hTailALt y hMem)
  have hPfxTailB : ∀ p ∈ pfx, ∀ y ∈ tornFrame :: tailB, p.lsn < y.lsn := by
    intro p hp y hy
    rcases List.mem_cons.mp hy with rfl | hMem
    · exact hPfxLt p hp
    · exact Nat.lt_trans (hPfxLt p hp) (hTailBLt y hMem)
  rw [sortWALFramesByLSN_append_of_lt pfx (tornFrame :: tailA) hPfxTailA,
      sortWALFramesByLSN_append_of_lt pfx (tornFrame :: tailB) hPfxTailB,
      sortWALFramesByLSN_cons_of_lt tornFrame tailA hTailALt,
      sortWALFramesByLSN_cons_of_lt tornFrame tailB hTailBLt]
  let spfx := sortWALFramesByLSN pfx
  let stailA := sortWALFramesByLSN tailA
  let stailB := sortWALFramesByLSN tailB
  have hND_A : ∀ f ∈ tornFrame :: stailA, f.durable = false := by
    intro f hf
    rcases List.mem_cons.mp hf with rfl | hMem
    · exact hTornND
    · exact hTailAND f ((mem_sortWALFramesByLSN f tailA).mp hMem)
  have hND_B : ∀ f ∈ tornFrame :: stailB, f.durable = false := by
    intro f hf
    rcases List.mem_cons.mp hf with rfl | hMem
    · exact hTornND
    · exact hTailBND f ((mem_sortWALFramesByLSN f tailB).mp hMem)
  rw [durableFrontier_append_nondurable spfx (tornFrame :: stailA) hND_A,
      durableFrontier_append_nondurable spfx (tornFrame :: stailB) hND_B]
  obtain ⟨hBound, hWit⟩ := durableFrontier_spec spfx
  have hTornFr : durableFrontier spfx < tornFrame.lsn := by
    rcases hWit with h0 | ⟨f, hf, _, hEq⟩
    · omega
    · have hfOrig : f ∈ pfx := (mem_sortWALFramesByLSN f pfx).mp hf
      rw [← hEq]
      exact hPfxLt f hfOrig
  have hDiscA : DiscardableTail applied (durableFrontier spfx) stailA := by
    intro f hf
    have hfOrig : f ∈ tailA := (mem_sortWALFramesByLSN f tailA).mp hf
    have hGt : tornFrame.lsn < f.lsn := hTailALt f hfOrig
    exact ⟨hTailAND f hfOrig, Nat.lt_trans hTornApp hGt, Nat.lt_trans hTornFr hGt⟩
  have hDiscB : DiscardableTail applied (durableFrontier spfx) stailB := by
    intro f hf
    have hfOrig : f ∈ tailB := (mem_sortWALFramesByLSN f tailB).mp hf
    have hGt : tornFrame.lsn < f.lsn := hTailBLt f hfOrig
    exact ⟨hTailBND f hfOrig, Nat.lt_trans hTornApp hGt, Nat.lt_trans hTornFr hGt⟩
  have hReach : durableFrontier spfx = 0 ∨ durableFrontier spfx < applied + 1 ∨
      ∃ f, f ∈ spfx ∧ ((!f.incomplete && f.durable) = true) ∧ f.lsn = durableFrontier spfx := by
    rcases hWit with h0 | hEx
    · exact Or.inl h0
    · exact Or.inr (Or.inr hEx)
  exact classifyV2Loop_prefix_torn_tail_invariance applied (durableFrontier spfx)
    spfx stailA stailB tornFrame hTornInc hTornND hTornApp hTornFr hDiscA hDiscB
    (applied + 1) none false (Nat.lt_succ_self applied) hBound hReach (by intro h; cases h)

/-- Concrete classifier witness of `command_wal_torn_tail_invariance`: a
    complete durable LSN 1 followed by a torn relaxed LSN 2 yields the same
    modeled replay-candidate prefix (`Except.ok [(1, 10)]`) with or without a
    trailing relaxed LSN 3. -/
theorem command_wal_torn_tail_prefix_preserved_witness :
    classifyV2Frames 0
      [{ lsn := 1, payloadHash := 10, durable := true, incomplete := false, missingDeps := false },
       { lsn := 2, payloadHash := 20, durable := false, incomplete := true, missingDeps := false }]
    = Except.ok [(1, 10)] ∧
    classifyV2Frames 0
      [{ lsn := 1, payloadHash := 10, durable := true, incomplete := false, missingDeps := false },
       { lsn := 2, payloadHash := 20, durable := false, incomplete := true, missingDeps := false },
       { lsn := 3, payloadHash := 30, durable := false, incomplete := false, missingDeps := false }]
    = Except.ok [(1, 10)] := ⟨rfl, rfl⟩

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

/-- Model helper for algebraic zero-gap advancement (corresponding to
    `updateChecksumZeroes` in `engine/page/page.go` and the planned `#119`
    GF(2) zero-advancement helper), applying IEEE pre/post-XOR. -/
def crc32AppendZeros (crc : BitVec 32) (n : Nat) : BitVec 32 :=
  (crc32RawShiftZeros (crc ^^^ crcMask) n) ^^^ crcMask

/-- Model helper for algebraic CRC combination (corresponding to
    `crc32IEEECombine` in `internal/commitlog/fixed_wal.go:94-104` and the
    planned `#119` shared helper): shifts `crc1` (with `0` pre/post-XOR because
    the two `crcMask` shifts cancel) and XORs with `crc2`. -/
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

/-- `crc32AppendZeros` is additive: advancing by `m` then `n` equals advancing by `m + n`. -/
theorem crc_append_zeros_additive (c : BitVec 32) (m n : Nat) :
    crc32AppendZeros (crc32AppendZeros c m) n = crc32AppendZeros c (m + n) := by
  simp only [crc32AppendZeros, xor_mask_cancel, crc32RawShiftZeros_add]

/-- `crc32AppendZeros` is bit-exact with `crc32Update c (List.replicate n 0)`. -/
theorem crc_append_zeros_exact (c : BitVec 32) (n : Nat) :
    crc32AppendZeros c n = crc32Update c (List.replicate n 0) := by
  simp only [crc32AppendZeros, crc32Update, crc32RawFold_replicate_zero]

/-- Generic zero-gap byte-stream splitting: folding `pfx`, algebraically
    advancing `gap` zero bytes via `crc32AppendZeros`, and folding `sfx` is
    bit-exact with hashing `pfx ++ 0^gap ++ sfx`. -/
theorem crc_zero_gap_split_exact (pfx sfx : List UInt8) (gap : Nat) :
    crc32IEEE (pfx ++ List.replicate gap 0 ++ sfx) =
    crc32Update (crc32AppendZeros (crc32IEEE pfx) gap) sfx := by
  simp only [crc32IEEE, crc32Update, crc32AppendZeros, xor_mask_cancel,
             crc32RawFold_append, crc32RawFold_replicate_zero]

/-- Zero the 4-byte page checksum header field at byte offsets `[8, 12)`
    (matching `engine/page/page.go:129-147` `CalculateChecksumWithZeroGap`). -/
def zeroPageChecksumField (bs : List UInt8) : List UInt8 :=
  (bs.take 8) ++ List.replicate (min 4 (bs.length - 8)) 0 ++ bs.drop 12

/-- Page-specific zero-gap checksum theorem matching
    `page.CalculateChecksumWithZeroGap` (`engine/page/page.go:118-159`): for
    any page prefix `pfx` (even with a non-zero checksum field at bytes 8..11),
    zeroing header bytes `[8, 12)` then folding `pfx`, advancing `gap` zero
    bytes, and folding `sfx` is bit-exact with hashing the reconstructed page
    with header bytes `[8, 12)` zeroed. -/
theorem crc_page_zero_gap_checksum_exact (pfx sfx : List UInt8) (gap : Nat)
    (hHdr : 12 ≤ pfx.length) :
    crc32IEEE (zeroPageChecksumField (pfx ++ List.replicate gap 0 ++ sfx)) =
    crc32Update (crc32AppendZeros (crc32IEEE (zeroPageChecksumField pfx)) gap) sfx := by
  have hTake8 : (pfx ++ List.replicate gap 0 ++ sfx).take 8 = pfx.take 8 := by
    rw [List.append_assoc, List.take_append_of_le_length (by omega)]
  have hDrop12 : (pfx ++ List.replicate gap 0 ++ sfx).drop 12 =
      pfx.drop 12 ++ List.replicate gap 0 ++ sfx := by
    rw [List.append_assoc, List.drop_append_of_le_length hHdr, List.append_assoc]
  have hMin1 : min 4 ((pfx ++ List.replicate gap 0 ++ sfx).length - 8) = 4 := by
    simp only [List.length_append, List.length_replicate]
    omega
  have hMin2 : min 4 (pfx.length - 8) = 4 := by omega
  unfold zeroPageChecksumField
  rw [hTake8, hDrop12, hMin1, hMin2]
  have hAssoc : pfx.take 8 ++ List.replicate 4 0 ++ (pfx.drop 12 ++ List.replicate gap 0 ++ sfx) =
      (pfx.take 8 ++ List.replicate 4 0 ++ pfx.drop 12) ++ List.replicate gap 0 ++ sfx := by
    simp only [List.append_assoc]
  rw [hAssoc]
  exact crc_zero_gap_split_exact (pfx.take 8 ++ List.replicate 4 0 ++ pfx.drop 12) sfx gap

/-- Algebraic `crc32Combine (crc32IEEE a) (crc32IEEE b) b.length` (modeling
    `crc32IEEECombine` in `internal/commitlog/fixed_wal.go:94-104`) is
    bit-exact with `crc32IEEE (a ++ b)`. -/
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

/-! ## 5. Abstract Replay Admission, Dependency Fencing, Snapshot Retention & Observed Swizzle Guard -/

/-- Abstract StoreID compatibility check targeting `#130` (`C11` StoreID WAL
    admission): `0` represents an unbound legacy fixture; any disagreement
    between two non-zero `StoreID`s fails closed (`false`). -/
def storeIDCompatible (rootStoreID walStoreID : Nat) : Bool :=
  if rootStoreID == 0 || walStoreID == 0 then true
  else rootStoreID == walStoreID

/-- Abstract WAL replay admission gate combining `storeIDCompatible` with
    `classifyV2Frames`. Unlike current pre-`#130` Go recovery (`wal_recovery.go`),
    this models the `#130` admission rule that rejects foreign WAL segments
    before any frame is classified or replayed. -/
def admitWALReplay (rootStoreID walStoreID applied : Nat) (frames : List WALFrame) :
    Except String (List (Nat × Nat)) :=
  if !storeIDCompatible rootStoreID walStoreID then
    Except.error "command_wal: foreign store_id mismatch"
  else
    classifyV2Frames applied frames

/-- Any non-zero WAL `StoreID` different from a non-zero durable root `StoreID`
    is deterministically rejected by `admitWALReplay` before any frame is
    replayed, regardless of `applied` or `frames`. -/
theorem foreign_store_id_never_replayed
    (rootStoreID walStoreID applied : Nat) (frames : List WALFrame)
    (hRootNZ : rootStoreID ≠ 0)
    (hWalNZ : walStoreID ≠ 0)
    (hNeq : rootStoreID ≠ walStoreID) :
    admitWALReplay rootStoreID walStoreID applied frames =
    Except.error "command_wal: foreign store_id mismatch" := by
  have hCompat : storeIDCompatible rootStoreID walStoreID = false := by
    unfold storeIDCompatible
    have h1 : (rootStoreID == 0) = false := beq_false_of_ne hRootNZ
    have h2 : (walStoreID == 0) = false := beq_false_of_ne hWalNZ
    have h3 : (rootStoreID == walStoreID) = false := beq_false_of_ne hNeq
    simp [h1, h2, h3]
  simp [admitWALReplay, hCompat]

/-- Abstract commit specification listing the value-log / leaf-log dependency
    IDs required for durability of that commit. -/
structure CommitSpec where
  requiredDeps : List Nat
  deriving DecidableEq, Repr

/-- Abstract physical durability state observed at acknowledgment time: the
    durable barrier coordinate and the predicate reporting which dependency IDs
    have been durably synced. -/
structure DurableState where
  durableBarrier : Nat
  isDurable      : Nat → Bool

/-- Commit acknowledgment decision bound directly to the commit's required
    dependencies: returns `true` iff every dependency in `spec.requiredDeps` is
    durable and at or below `st.durableBarrier`. Empty `requiredDeps` is valid
    for commits that require no external dependencies. -/
def canAcknowledgeCommit (spec : CommitSpec) (st : DurableState) : Bool :=
  spec.requiredDeps.all (fun depId => st.isDurable depId && decide (depId ≤ st.durableBarrier))

/-- Acknowledging a commit (`canAcknowledgeCommit spec st = true`) guarantees
    every required dependency of that commit is durable and covered by
    `st.durableBarrier`. -/
theorem acknowledged_durability_covers_dependencies
    (spec : CommitSpec) (st : DurableState)
    (hAck : canAcknowledgeCommit spec st = true)
    (depId : Nat) (hReq : depId ∈ spec.requiredDeps) :
    st.isDurable depId = true ∧ depId ≤ st.durableBarrier := by
  unfold canAcknowledgeCommit at hAck
  have hAll := List.all_eq_true.mp hAck depId hReq
  simp only [Bool.and_eq_true, decide_eq_true_eq] at hAll
  exact hAll

/-- Witness that commits requiring no dependencies (`requiredDeps = []`) are
    acknowledged cleanly. -/
theorem empty_required_deps_acknowledged (st : DurableState) :
    canAcknowledgeCommit { requiredDeps := [] } st = true := rfl

/-- Witness that a commit with an omitted/non-durable required dependency is
    rejected rather than acknowledged. -/
theorem missing_required_dep_rejected :
    canAcknowledgeCommit
      { requiredDeps := [1, 2] }
      { durableBarrier := 10, isDurable := fun id => id == 1 }
    = false := rfl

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

/-- Abstract point-in-time dereference guard over an observed `RouteEntry`
    snapshot (design contract for `#128` `C8`). This models only the check
    evaluated on the observed `(entry, curEpoch, expectedPageId)` tuple; it does
    not model concurrent interleaving between check and dereference or claim to
    describe pre-`#128` Go cache lookup. -/
def canFollowSwizzle (entry : RouteEntry) (curEpoch expectedPageId : Nat) : Bool :=
  !entry.invalidated && (entry.epoch == curEpoch) && (entry.pageId == expectedPageId)

/-- Under the abstract observed-entry guard `canFollowSwizzle`, any entry
    observed as invalidated, at a mismatched epoch, or for a different page ID
    is rejected (`false`). -/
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
#print axioms TreeDBProofs.v6_capsule_torn_slot_invariance_right
#print axioms TreeDBProofs.v6_capsule_torn_slot_invariance_left
#print axioms TreeDBProofs.v6_capsule_torn_slot_invariance
#print axioms TreeDBProofs.v6_capsule_commit_monotonicity
#print axioms TreeDBProofs.command_wal_multilane_out_of_order_recovered
#print axioms TreeDBProofs.command_wal_equal_lsn_coordinate_order
#print axioms TreeDBProofs.command_wal_equal_lsn_order_preserved
#print axioms TreeDBProofs.command_wal_torn_tail_invariance
#print axioms TreeDBProofs.command_wal_torn_tail_prefix_preserved_witness
#print axioms TreeDBProofs.command_wal_torn_within_durable_horizon_rejected
#print axioms TreeDBProofs.command_wal_missing_deps_within_durable_horizon_rejected
#print axioms TreeDBProofs.command_wal_missing_deps_above_horizon_truncates_suffix
#print axioms TreeDBProofs.command_wal_duplicate_above_applied_rejected
#print axioms TreeDBProofs.command_wal_lsn_gap_rejected
#print axioms TreeDBProofs.cow_frontier_hierarchy_preserved
#print axioms TreeDBProofs.cow_seal_preserves_exact_endpoint
#print axioms TreeDBProofs.cow_frontier_allows_root_neutral_and_physical_seal
#print axioms TreeDBProofs.cow_prefix_retire_no_data_loss
#print axioms TreeDBProofs.crc_append_zeros_additive
#print axioms TreeDBProofs.crc_append_zeros_exact
#print axioms TreeDBProofs.crc_zero_gap_split_exact
#print axioms TreeDBProofs.crc_page_zero_gap_checksum_exact
#print axioms TreeDBProofs.crc_combine_exact
#print axioms TreeDBProofs.foreign_store_id_never_replayed
#print axioms TreeDBProofs.acknowledged_durability_covers_dependencies
#print axioms TreeDBProofs.empty_required_deps_acknowledged
#print axioms TreeDBProofs.missing_required_dep_rejected
#print axioms TreeDBProofs.retained_snapshot_prevents_page_reuse
#print axioms TreeDBProofs.swizzle_invalidated_or_epoch_mismatch_never_followed
