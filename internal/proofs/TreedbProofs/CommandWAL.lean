/-
  TreeDB Command WAL V2 Recovery Proofs
  =====================================
  Models `engine/db/command_wal_v2_recovery.go` (`classifyCommandWALV2Frames`)
  and `internal/commitlog/` (`fixed_wal.go`, `command_frame_v2.go`, `reader.go`).
-/

import TreedbProofs.OracleJSON

namespace TreeDBProofs

/-! ## Command WAL V2 Recovery, Durable Horizon, Torn-Tail & Duplicate/Gap Rejection -/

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

/-! ## Full Physical Command WAL V2 Classifier (`classifyCommandWALV2Frames`) -/

/-- Command frame kind distinguishing normal payload frames from durable-prefix
    barriers (`commitlog.CommandKindDurablePrefixBarrier`). -/
inductive V2FrameKind where
  | normal
  | durablePrefixBarrier
  deriving DecidableEq, Repr

/-- Typed error classes matching the Go error sentinels returned by
    `classifyCommandWALV2Frames`:
    - `.corrupt` -> `commitlog.ErrCorrupt`
    - `.nonContiguous` -> `ErrCommandWALAppliedLSNNonContig`
    - `.missingRID` -> `ErrCommandWALMissingValueLogRID` -/
inductive V2ErrorClass where
  | corrupt
  | nonContiguous
  | missingRID
  deriving DecidableEq, Repr

def V2ErrorClass.toString : V2ErrorClass → String
  | .corrupt => "corrupt"
  | .nonContiguous => "non_contiguous"
  | .missingRID => "missing_rid"

/-- Full physical V2 command-WAL frame matching `commandWALV2PhysicalFrame`
    in `engine/db/command_wal_v2_recovery.go`. -/
structure V2PhysicalFrame where
  version         : Nat := 2
  durabilityClass : Nat := 1 -- 1 = CommandDurabilityDurable, 2 = CommandDurabilityRelaxed
  kind            : V2FrameKind := .normal
  lsn             : Nat
  lane            : Nat := 0
  segSeq          : Nat := 0
  startOffset     : Nat := 0
  endOffset       : Nat := 0
  incomplete      : Bool := false
  sourceSegment   : String := ""
  requiredRIDs    : List Nat := []
  missingRIDs     : List Nat := []
  deriving DecidableEq, Repr

/-- Recovery diagnostic fields computed by `classifyCommandWALV2Frames`. -/
structure V2Diagnostic where
  durableFrontier     : Nat
  firstDiscardedLSN   : Nat
  discardedFrameCount : Nat
  missingRIDCount     : Nat
  discardedBytes      : Nat
  sourceSegment       : String := ""
  deriving DecidableEq, Repr

/-- Full output of `classifyV2PhysicalFrames`, matching
    `commandWALV2Classification` in `engine/db/command_wal_v2_recovery.go`. -/
structure V2Classification where
  durableFrontier : Nat
  completePrefix  : List V2PhysicalFrame
  discardSuffix   : List V2PhysicalFrame
  diagnostic      : V2Diagnostic
  deriving DecidableEq, Repr

/-- Lexicographic coordinate comparison matching `sort.SliceStable(ordered, ...)`
    in `engine/db/command_wal_v2_recovery.go:359-370`:
    `(lsn, lane, segSeq, startOffset)`. -/
def v2PhysicalFrameLessEq (f g : V2PhysicalFrame) : Bool :=
  if f.lsn != g.lsn then f.lsn < g.lsn
  else if f.lane != g.lane then f.lane < g.lane
  else if f.segSeq != g.segSeq then f.segSeq < g.segSeq
  else f.startOffset ≤ g.startOffset

/-- Stable ascending insertion sort by `(lsn, lane, segSeq, startOffset)`. -/
def insertV2PhysicalFrame (f : V2PhysicalFrame) : List V2PhysicalFrame → List V2PhysicalFrame
  | [] => [f]
  | g :: gs =>
    if v2PhysicalFrameLessEq f g then f :: g :: gs
    else g :: insertV2PhysicalFrame f gs

def sortV2PhysicalFrames : List V2PhysicalFrame → List V2PhysicalFrame
  | [] => []
  | f :: fs => insertV2PhysicalFrame f (sortV2PhysicalFrames fs)

/-- Preflight metadata validation matching
    `engine/db/command_wal_v2_recovery.go:371-378`. -/
def preflightFrameValid (f : V2PhysicalFrame) : Bool :=
  if f.version != 2 || (f.durabilityClass != 1 && f.durabilityClass != 2) then
    false
  else if !f.incomplete && f.kind == .durablePrefixBarrier &&
      (f.durabilityClass != 1 || !f.requiredRIDs.isEmpty || !f.missingRIDs.isEmpty) then
    false
  else
    true

def preflightCheck : List V2PhysicalFrame → Except V2ErrorClass Unit
  | [] => Except.ok ()
  | f :: rest =>
    if preflightFrameValid f then preflightCheck rest
    else Except.error .corrupt

/-- Durable frontier initialized at `applied` and raised by every complete
    durable frame (`engine/db/command_wal_v2_recovery.go:353, 379-381`). -/
def durableFrontierFrom (applied : Nat) : List V2PhysicalFrame → Nat
  | [] => applied
  | f :: rest =>
    let next := if !f.incomplete && f.durabilityClass == 1 && f.lsn > applied then f.lsn else applied
    durableFrontierFrom next rest

/-- Full physical V2 classification loop returning `(completePrefix, discardSuffix)`
    or a typed error class, matching `engine/db/command_wal_v2_recovery.go:385-431`. -/
def classifyV2PhysicalLoop
    (applied frontier expected : Nat) (prevLSN : Option Nat) (discarding : Bool) :
    List V2PhysicalFrame → Except V2ErrorClass (List V2PhysicalFrame × List V2PhysicalFrame)
  | [] => Except.ok ([], [])
  | f :: rest =>
    if f.lsn ≤ applied then
      match classifyV2PhysicalLoop applied frontier expected (some f.lsn) discarding rest with
      | Except.error e => Except.error e
      | Except.ok (pfx, sfx) =>
        if discarding then Except.ok (pfx, f :: sfx)
        else Except.ok (f :: pfx, sfx)
    else
      let contiguous := f.lsn == expected
      let duplicate := prevLSN == some f.lsn
      let hasMissing := !f.missingRIDs.isEmpty
      let atOrBelowFrontier := f.lsn ≤ frontier || expected ≤ frontier
      let isDurable := f.durabilityClass == 1
      if f.incomplete && (atOrBelowFrontier || isDurable) then
        Except.error .corrupt
      else
        let disc1 := discarding || f.incomplete
        if (duplicate || !contiguous) && atOrBelowFrontier then
          Except.error .nonContiguous
        else
          let disc2 := disc1 || duplicate || !contiguous
          if hasMissing && (f.lsn ≤ frontier || isDurable) then
            Except.error .missingRID
          else
            let disc3 := disc2 || hasMissing
            let nextExpected := if disc3 then expected else f.lsn + 1
            match classifyV2PhysicalLoop applied frontier nextExpected (some f.lsn) disc3 rest with
            | Except.error e => Except.error e
            | Except.ok (pfx, sfx) =>
              if disc3 then Except.ok (pfx, f :: sfx)
              else Except.ok (f :: pfx, sfx)

def insertUniqueNat (x : Nat) : List Nat → List Nat
  | [] => [x]
  | y :: ys => if x == y then y :: ys else y :: insertUniqueNat x ys

def uniqueNats (xs : List Nat) : List Nat :=
  xs.foldl (fun acc x => insertUniqueNat x acc) []

def suffixMissingRIDCount (suffix : List V2PhysicalFrame) : Nat :=
  (uniqueNats (suffix.foldl (fun acc f => acc ++ f.missingRIDs) [])).length

def suffixDiscardedBytes (suffix : List V2PhysicalFrame) : Nat :=
  suffix.foldl (fun acc f => if f.endOffset > f.startOffset then acc + (f.endOffset - f.startOffset) else acc) 0

/-- POSIX `filepath.Base` semantics matching `engine/db/command_wal_v2_recovery.go:446`:
    - `""` -> `"."`
    - Strip trailing `'/'`; if nothing remains -> `"/"`
    - Otherwise return the component after the final `'/'`. -/
def posixBaseName (s : String) : String :=
  if s.isEmpty then
    "."
  else
    let strippedRev := s.data.reverse.dropWhile (· == '/')
    if strippedRev.isEmpty then
      "/"
    else
      String.mk (strippedRev.takeWhile (· != '/')).reverse

/-- Full physical V2 recovery classifier matching `classifyCommandWALV2Frames`
    (`engine/db/command_wal_v2_recovery.go:352-453`). -/
def classifyV2PhysicalFrames (applied : Nat) (frames : List V2PhysicalFrame) :
    Except V2ErrorClass V2Classification :=
  let ordered := sortV2PhysicalFrames frames
  match preflightCheck ordered with
  | Except.error e => Except.error e
  | Except.ok () =>
    let frontier := durableFrontierFrom applied ordered
    match classifyV2PhysicalLoop applied frontier (applied + 1) none false ordered with
    | Except.error e => Except.error e
    | Except.ok (pfx, sfx) =>
      let diag : V2Diagnostic :=
        match sfx with
        | [] =>
          { durableFrontier := frontier
            firstDiscardedLSN := 0
            discardedFrameCount := 0
            missingRIDCount := 0
            discardedBytes := 0
            sourceSegment := "" }
        | first :: _ =>
          { durableFrontier := frontier
            firstDiscardedLSN := first.lsn
            discardedFrameCount := sfx.length
            missingRIDCount := suffixMissingRIDCount sfx
            discardedBytes := suffixDiscardedBytes sfx
            sourceSegment := posixBaseName first.sourceSegment }
      Except.ok
        { durableFrontier := frontier
          completePrefix := pfx
          discardSuffix := sfx
          diagnostic := diag }

private theorem mem_insertV2PhysicalFrame (x f : V2PhysicalFrame) (ys : List V2PhysicalFrame) :
    x ∈ insertV2PhysicalFrame f ys ↔ x = f ∨ x ∈ ys := by
  induction ys with
  | nil => simp [insertV2PhysicalFrame]
  | cons y ys ih =>
    unfold insertV2PhysicalFrame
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

private theorem mem_sortV2PhysicalFrames (x : V2PhysicalFrame) (xs : List V2PhysicalFrame) :
    x ∈ sortV2PhysicalFrames xs ↔ x ∈ xs := by
  induction xs with
  | nil => simp [sortV2PhysicalFrames]
  | cons y ys ih =>
    simp only [sortV2PhysicalFrames, mem_insertV2PhysicalFrame, List.mem_cons, ih]

private theorem preflightCheck_error_of_invalid (xs : List V2PhysicalFrame)
    (hInv : ∃ f ∈ xs, preflightFrameValid f = false) :
    preflightCheck xs = Except.error .corrupt := by
  induction xs with
  | nil =>
    obtain ⟨_, hMem, _⟩ := hInv
    cases hMem
  | cons x rest ih =>
    unfold preflightCheck
    cases hValid : preflightFrameValid x with
    | false => simp
    | true =>
      simp only [↓reduceIte]
      apply ih
      obtain ⟨f, hMem, hFInv⟩ := hInv
      rcases List.mem_cons.mp hMem with rfl | hRest
      · rw [hValid] at hFInv; cases hFInv
      · exact ⟨f, hRest, hFInv⟩

/-- Any complete durable-prefix barrier frame that is not marked durable or that
    carries required/missing value-log RIDs is rejected during preflight as
    `.corrupt` (`commitlog.ErrCorrupt`). -/
theorem command_wal_preflight_invalid_barrier_rejected
    (applied : Nat) (frames : List V2PhysicalFrame) (f : V2PhysicalFrame)
    (hMem : f ∈ frames)
    (hComplete : f.incomplete = false)
    (hBarrier : f.kind = .durablePrefixBarrier)
    (hInvalid : f.durabilityClass ≠ 1 ∨ f.requiredRIDs ≠ [] ∨ f.missingRIDs ≠ []) :
    classifyV2PhysicalFrames applied frames = Except.error .corrupt := by
  have hInv : preflightFrameValid f = false := by
    unfold preflightFrameValid
    split
    · rfl
    · split
      · rfl
      · rename_i hNot1 hNot2
        exfalso
        apply hNot2
        have hBad : ((f.durabilityClass != 1) || !f.requiredRIDs.isEmpty || !f.missingRIDs.isEmpty) = true := by
          rcases hInvalid with hDur | hReq | hMiss
          · have hNe : (f.durabilityClass != 1) = true := bne_iff_ne.mpr hDur
            simp [hNe]
          · cases hR : f.requiredRIDs with
            | nil => exact absurd hR hReq
            | cons _ _ => simp
          · cases hM : f.missingRIDs with
            | nil => exact absurd hM hMiss
            | cons _ _ => simp
        simp [hComplete, hBarrier, hBad]
  have hMemSorted : f ∈ sortV2PhysicalFrames frames := (mem_sortV2PhysicalFrames f frames).mpr hMem
  have hPre : preflightCheck (sortV2PhysicalFrames frames) = Except.error .corrupt :=
    preflightCheck_error_of_invalid (sortV2PhysicalFrames frames) ⟨f, hMemSorted, hInv⟩
  unfold classifyV2PhysicalFrames
  simp [hPre]

/-- `durableFrontierFrom` is initialized at `applied` and never decreases below
    `applied`. -/
theorem command_wal_durable_frontier_ge_applied
    (applied : Nat) (frames : List V2PhysicalFrame) :
    applied ≤ durableFrontierFrom applied frames := by
  induction frames generalizing applied with
  | nil => exact Nat.le_refl applied
  | cons f rest ih =>
    unfold durableFrontierFrom
    by_cases hCond : (!f.incomplete && (f.durabilityClass == 1) && decide (f.lsn > applied)) = true
    · simp only [hCond, ↓reduceIte]
      have hGt : applied < f.lsn := by
        simp only [Bool.and_eq_true, decide_eq_true_eq] at hCond
        exact hCond.2
      exact Nat.le_trans (Nat.le_of_lt hGt) (ih f.lsn)
    · simp only [hCond]
      exact ih applied

private theorem durableFrontierFrom_ge_durable
    (applied : Nat) (xs : List V2PhysicalFrame) :
    ∀ f ∈ xs, f.incomplete = false → f.durabilityClass = 1 → f.lsn ≤ durableFrontierFrom applied xs := by
  induction xs generalizing applied with
  | nil => intro _ h; cases h
  | cons x rest ih =>
    intro f hMem hInc hDur
    unfold durableFrontierFrom
    rcases List.mem_cons.mp hMem with rfl | hRest
    · by_cases hGt : f.lsn > applied
      · have hCond : (!f.incomplete && (f.durabilityClass == 1) && decide (f.lsn > applied)) = true := by
          simp [hInc, hDur, hGt]
        simp only [hCond, ↓reduceIte]
        exact command_wal_durable_frontier_ge_applied f.lsn rest
      · have hLe : f.lsn ≤ applied := Nat.le_of_not_lt hGt
        have hCond : (!f.incomplete && (f.durabilityClass == 1) && decide (f.lsn > applied)) = false := by
          simp [hInc, hDur, hGt]
        simp only [hCond]
        exact Nat.le_trans hLe (command_wal_durable_frontier_ge_applied applied rest)
    · split
      · exact ih x.lsn f hRest hInc hDur
      · exact ih applied f hRest hInc hDur

private theorem classifyV2PhysicalLoop_partition
    (applied frontier expected : Nat) (prevLSN : Option Nat) (discarding : Bool)
    (xs pfx sfx : List V2PhysicalFrame)
    (hOk : classifyV2PhysicalLoop applied frontier expected prevLSN discarding xs = Except.ok (pfx, sfx)) :
    (discarding = true → pfx = []) ∧ pfx ++ sfx = xs := by
  induction xs generalizing expected prevLSN discarding pfx sfx with
  | nil =>
    simp only [classifyV2PhysicalLoop, Except.ok.injEq, Prod.mk.injEq] at hOk
    obtain ⟨rfl, rfl⟩ := hOk
    exact ⟨fun _ => rfl, rfl⟩
  | cons f rest ih =>
    unfold classifyV2PhysicalLoop at hOk
    by_cases hApp : f.lsn ≤ applied
    · simp only [hApp, ↓reduceIte] at hOk
      cases hRec : classifyV2PhysicalLoop applied frontier expected (some f.lsn) discarding rest with
      | error e => rw [hRec] at hOk; cases hOk
      | ok pair =>
        rcases pair with ⟨rpfx, rsfx⟩
        rw [hRec] at hOk
        obtain ⟨hDiscEmpty, hPart⟩ := ih expected (some f.lsn) discarding rpfx rsfx hRec
        cases discarding with
        | true =>
          simp only [↓reduceIte, Except.ok.injEq, Prod.mk.injEq] at hOk
          obtain ⟨rfl, rfl⟩ := hOk
          have hPfxNil : rpfx = [] := hDiscEmpty rfl
          subst hPfxNil
          exact ⟨fun _ => rfl, by simpa using hPart⟩
        | false =>
          simp only [Bool.false_eq_true, ↓reduceIte, Except.ok.injEq, Prod.mk.injEq] at hOk
          obtain ⟨rfl, rfl⟩ := hOk
          exact ⟨(fun h => by cases h), by simp [hPart]⟩
    · simp only [hApp, ↓reduceIte] at hOk
      split at hOk
      · cases hOk
      · split at hOk
        · cases hOk
        · split at hOk
          · cases hOk
          · cases hD3 : (discarding || f.incomplete || (prevLSN == some f.lsn) || !(f.lsn == expected) || !f.missingRIDs.isEmpty) with
            | true =>
              simp only [hD3, ↓reduceIte] at hOk
              cases hRec : classifyV2PhysicalLoop applied frontier expected (some f.lsn) true rest with
              | error e => rw [hRec] at hOk; cases hOk
              | ok pair =>
                rcases pair with ⟨rpfx, rsfx⟩
                rw [hRec] at hOk
                simp only [Except.ok.injEq, Prod.mk.injEq] at hOk
                obtain ⟨rfl, rfl⟩ := hOk
                obtain ⟨hDiscEmpty, hPart⟩ := ih expected (some f.lsn) true rpfx rsfx hRec
                have hPfxNil : rpfx = [] := hDiscEmpty rfl
                subst hPfxNil
                exact ⟨fun _ => rfl, by simpa using hPart⟩
            | false =>
              simp only [hD3, Bool.false_eq_true, ↓reduceIte] at hOk
              cases hRec : classifyV2PhysicalLoop applied frontier (f.lsn + 1) (some f.lsn) false rest with
              | error e => rw [hRec] at hOk; cases hOk
              | ok pair =>
                rcases pair with ⟨rpfx, rsfx⟩
                rw [hRec] at hOk
                simp only [Except.ok.injEq, Prod.mk.injEq] at hOk
                obtain ⟨rfl, rfl⟩ := hOk
                obtain ⟨_, hPart⟩ := ih (f.lsn + 1) (some f.lsn) false rpfx rsfx hRec
                have hDiscFalse : discarding = false := by
                  cases discarding
                  · rfl
                  · simp at hD3
                exact ⟨(fun h => by rw [hDiscFalse] at h; cases h), by simp [hPart]⟩

/-- Whenever `classifyV2PhysicalFrames` succeeds, `completePrefix ++ discardSuffix`
    is an exact partition of the stably-sorted physical frame sequence. -/
theorem command_wal_prefix_suffix_partition
    (applied : Nat) (frames : List V2PhysicalFrame) (res : V2Classification)
    (hOk : classifyV2PhysicalFrames applied frames = Except.ok res) :
    res.completePrefix ++ res.discardSuffix = sortV2PhysicalFrames frames := by
  unfold classifyV2PhysicalFrames at hOk
  dsimp only at hOk
  cases hPre : preflightCheck (sortV2PhysicalFrames frames) with
  | error e => rw [hPre] at hOk; cases hOk
  | ok u =>
    rw [hPre] at hOk
    dsimp only at hOk
    cases hLoop : classifyV2PhysicalLoop applied (durableFrontierFrom applied (sortV2PhysicalFrames frames)) (applied + 1) none false (sortV2PhysicalFrames frames) with
    | error e => rw [hLoop] at hOk; cases hOk
    | ok pair =>
      rcases pair with ⟨pfx, sfx⟩
      rw [hLoop] at hOk
      simp only [Except.ok.injEq] at hOk
      subst hOk
      exact (classifyV2PhysicalLoop_partition _ _ _ _ _ _ _ _ hLoop).2

private theorem v2PhysicalFrameLessEq_lsn_le {f g : V2PhysicalFrame}
    (h : v2PhysicalFrameLessEq f g = true) : f.lsn ≤ g.lsn := by
  unfold v2PhysicalFrameLessEq at h
  by_cases hNe : f.lsn ≠ g.lsn
  · have hB : (f.lsn != g.lsn) = true := bne_iff_ne.mpr hNe
    simp only [hB, ↓reduceIte, decide_eq_true_eq] at h
    exact Nat.le_of_lt h
  · have hEq : f.lsn = g.lsn := Classical.byContradiction hNe
    omega

private theorem v2PhysicalFrameLessEq_false_lsn_le {f g : V2PhysicalFrame}
    (h : v2PhysicalFrameLessEq f g = false) : g.lsn ≤ f.lsn := by
  unfold v2PhysicalFrameLessEq at h
  by_cases hNe : f.lsn ≠ g.lsn
  · have hB : (f.lsn != g.lsn) = true := bne_iff_ne.mpr hNe
    simp only [hB, ↓reduceIte, decide_eq_false_iff_not] at h
    omega
  · have hEq : f.lsn = g.lsn := Classical.byContradiction hNe
    omega

private theorem pairwise_insertV2PhysicalFrame (f : V2PhysicalFrame) (ys : List V2PhysicalFrame)
    (hSorted : List.Pairwise (fun a b => a.lsn ≤ b.lsn) ys) :
    List.Pairwise (fun a b => a.lsn ≤ b.lsn) (insertV2PhysicalFrame f ys) := by
  induction ys with
  | nil => simp [insertV2PhysicalFrame]
  | cons y ys ih =>
    unfold insertV2PhysicalFrame
    cases hCmp : v2PhysicalFrameLessEq f y with
    | true =>
      simp only [↓reduceIte]
      have hFY : f.lsn ≤ y.lsn := v2PhysicalFrameLessEq_lsn_le hCmp
      refine List.pairwise_cons.mpr ⟨?_, hSorted⟩
      intro z hz
      rcases List.mem_cons.mp hz with rfl | hMem
      · exact hFY
      · exact Nat.le_trans hFY ((List.pairwise_cons.mp hSorted).1 z hMem)
    | false =>
      simp only [Bool.false_eq_true, ↓reduceIte]
      have hYF : y.lsn ≤ f.lsn := v2PhysicalFrameLessEq_false_lsn_le hCmp
      obtain ⟨hYAll, hYsSorted⟩ := List.pairwise_cons.mp hSorted
      refine List.pairwise_cons.mpr ⟨?_, ih hYsSorted⟩
      intro z hz
      rcases (mem_insertV2PhysicalFrame z f ys).mp hz with rfl | hMem
      · exact hYF
      · exact hYAll z hMem

private theorem pairwise_sortV2PhysicalFrames (xs : List V2PhysicalFrame) :
    List.Pairwise (fun a b => a.lsn ≤ b.lsn) (sortV2PhysicalFrames xs) := by
  induction xs with
  | nil => simp [sortV2PhysicalFrames]
  | cons x rest ih =>
    exact pairwise_insertV2PhysicalFrame x (sortV2PhysicalFrames rest) ih

private theorem classifyV2PhysicalLoop_no_durable_in_suffix
    (applied frontier expected : Nat) (prevLSN : Option Nat) (discarding : Bool)
    (xs pfx sfx : List V2PhysicalFrame)
    (hSorted : List.Pairwise (fun a b => a.lsn ≤ b.lsn) xs)
    (hBound : ∀ f ∈ xs, f.incomplete = false → f.durabilityClass = 1 → f.lsn ≤ frontier)
    (hDisc : discarding = true → ∀ f ∈ xs, applied < f.lsn ∧ frontier < f.lsn)
    (hOk : classifyV2PhysicalLoop applied frontier expected prevLSN discarding xs = Except.ok (pfx, sfx)) :
    ∀ f ∈ sfx, f.durabilityClass ≠ 1 := by
  induction xs generalizing expected prevLSN discarding pfx sfx with
  | nil =>
    simp only [classifyV2PhysicalLoop, Except.ok.injEq, Prod.mk.injEq] at hOk
    obtain ⟨rfl, rfl⟩ := hOk
    intro _ h; cases h
  | cons f rest ih =>
    obtain ⟨hFLeRest, hRestSorted⟩ := List.pairwise_cons.mp hSorted
    have hRestBound : ∀ g ∈ rest, g.incomplete = false → g.durabilityClass = 1 → g.lsn ≤ frontier :=
      fun g hg => hBound g (List.mem_cons_of_mem _ hg)
    unfold classifyV2PhysicalLoop at hOk
    by_cases hApp : f.lsn ≤ applied
    · simp only [hApp, ↓reduceIte] at hOk
      cases hRec : classifyV2PhysicalLoop applied frontier expected (some f.lsn) discarding rest with
      | error e => rw [hRec] at hOk; cases hOk
      | ok pair =>
        rcases pair with ⟨rpfx, rsfx⟩
        rw [hRec] at hOk
        cases hD : discarding with
        | true =>
          exfalso
          have hAppLt := (hDisc hD f (List.mem_cons_self ..)).1
          omega
        | false =>
          rw [hD] at hRec
          simp only [hD, Bool.false_eq_true, ↓reduceIte, Except.ok.injEq, Prod.mk.injEq] at hOk
          obtain ⟨rfl, rfl⟩ := hOk
          exact ih expected (some f.lsn) false rpfx rsfx hRestSorted hRestBound (fun h => by cases h) hRec
    · simp only [hApp, ↓reduceIte] at hOk
      have hAppLt : applied < f.lsn := Nat.not_le.mp hApp
      split at hOk
      · cases hOk
      · split at hOk
        · cases hOk
        · split at hOk
          · cases hOk
          · rename_i hNotErr1 hNotErr2 hNotErr3
            cases hD3 : (discarding || f.incomplete || (prevLSN == some f.lsn) || !(f.lsn == expected) || !f.missingRIDs.isEmpty) with
            | false =>
              simp only [hD3, Bool.false_eq_true, ↓reduceIte] at hOk
              cases hRec : classifyV2PhysicalLoop applied frontier (f.lsn + 1) (some f.lsn) false rest with
              | error e => rw [hRec] at hOk; cases hOk
              | ok pair =>
                rcases pair with ⟨rpfx, rsfx⟩
                rw [hRec] at hOk
                simp only [Except.ok.injEq, Prod.mk.injEq] at hOk
                obtain ⟨rfl, rfl⟩ := hOk
                exact ih (f.lsn + 1) (some f.lsn) false rpfx rsfx hRestSorted hRestBound (fun h => by cases h) hRec
            | true =>
              simp only [hD3, ↓reduceIte] at hOk
              cases hRec : classifyV2PhysicalLoop applied frontier expected (some f.lsn) true rest with
              | error e => rw [hRec] at hOk; cases hOk
              | ok pair =>
                rcases pair with ⟨rpfx, rsfx⟩
                rw [hRec] at hOk
                simp only [Except.ok.injEq, Prod.mk.injEq] at hOk
                obtain ⟨rfl, rfl⟩ := hOk
                have hFrontierLtF : frontier < f.lsn := by
                  by_cases hD : discarding = true
                  · exact (hDisc hD f (List.mem_cons_self ..)).2
                  · have hDFalse : discarding = false := Bool.eq_false_iff.mpr hD
                    by_cases hFLt : frontier < f.lsn
                    · exact hFLt
                    · exfalso
                      have hFLe : f.lsn ≤ frontier := Nat.not_lt.mp hFLt
                      have hAtOrBelow : (decide (f.lsn ≤ frontier) || decide (expected ≤ frontier)) = true := by
                        simp [hFLe]
                      by_cases hInc : f.incomplete = true
                      · apply hNotErr1; simp [hInc, hAtOrBelow]
                      · have hIncF : f.incomplete = false := Bool.eq_false_iff.mpr hInc
                        by_cases hDupGap : ((prevLSN == some f.lsn) || !(f.lsn == expected)) = true
                        · apply hNotErr2; simp [hDupGap, hAtOrBelow]
                        · have hDupGapF : ((prevLSN == some f.lsn) || !(f.lsn == expected)) = false :=
                            Bool.eq_false_iff.mpr hDupGap
                          have hDupF : (prevLSN == some f.lsn) = false := by
                            cases h1 : (prevLSN == some f.lsn)
                            · rfl
                            · simp [h1] at hDupGapF
                          have hGapF : (!(f.lsn == expected)) = false := by
                            cases h2 : (!(f.lsn == expected))
                            · rfl
                            · simp [h2] at hDupGapF
                          have hMiss : (!f.missingRIDs.isEmpty) = true := by
                            simp only [hDFalse, hIncF, hDupF, hGapF, Bool.false_or] at hD3
                            exact hD3
                          apply hNotErr3; simp [hMiss, hFLe]
                have hFNotDur : f.durabilityClass ≠ 1 := by
                  intro hDur
                  cases hInc : f.incomplete with
                  | true =>
                    apply hNotErr1; simp [hInc, hDur]
                  | false =>
                    have hFLe : f.lsn ≤ frontier := hBound f (List.mem_cons_self ..) hInc hDur
                    omega
                have hRestDisc : ∀ g ∈ rest, applied < g.lsn ∧ frontier < g.lsn := by
                  intro g hg
                  have hLe := hFLeRest g hg
                  exact ⟨Nat.lt_of_lt_of_le hAppLt hLe, Nat.lt_of_lt_of_le hFrontierLtF hLe⟩
                have hRestNoDur := ih expected (some f.lsn) true rpfx rsfx hRestSorted hRestBound (fun _ => hRestDisc) hRec
                intro g hg
                rcases List.mem_cons.mp hg with rfl | hInRest
                · exact hFNotDur
                · exact hRestNoDur g hInRest

/-- No durable frame (`durabilityClass = 1`) ever appears in `discardSuffix` of
    a successful `classifyV2PhysicalFrames` classification. -/
theorem command_wal_no_durable_frame_discarded
    (applied : Nat) (frames : List V2PhysicalFrame) (res : V2Classification)
    (hOk : classifyV2PhysicalFrames applied frames = Except.ok res) :
    ∀ f ∈ res.discardSuffix, f.durabilityClass ≠ 1 := by
  unfold classifyV2PhysicalFrames at hOk
  dsimp only at hOk
  cases hPre : preflightCheck (sortV2PhysicalFrames frames) with
  | error e => rw [hPre] at hOk; cases hOk
  | ok u =>
    rw [hPre] at hOk
    dsimp only at hOk
    cases hLoop : classifyV2PhysicalLoop applied (durableFrontierFrom applied (sortV2PhysicalFrames frames)) (applied + 1) none false (sortV2PhysicalFrames frames) with
    | error e => rw [hLoop] at hOk; cases hOk
    | ok pair =>
      rcases pair with ⟨pfx, sfx⟩
      rw [hLoop] at hOk
      simp only [Except.ok.injEq] at hOk
      subst hOk
      exact classifyV2PhysicalLoop_no_durable_in_suffix
        applied (durableFrontierFrom applied (sortV2PhysicalFrames frames)) (applied + 1) none false
        (sortV2PhysicalFrames frames) pfx sfx
        (pairwise_sortV2PhysicalFrames frames)
        (durableFrontierFrom_ge_durable applied (sortV2PhysicalFrames frames))
        (fun h => by cases h)
        hLoop

/-! ## NDJSON Oracle Handler (`domain = "command_wal"`, `op = "classify_v2"`) -/

private def maxUint16 : Nat := (1 <<< 16) - 1
private def maxInt32  : Nat := (1 <<< 31) - 1
private def maxInt64  : Nat := (1 <<< 63) - 1
private def maxUint64 : Nat := (1 <<< 64) - 1
private def uint64Mod : Nat := 1 <<< 64

private def findObjField (fields : List (String × OracleJSON.Json)) (key : String) : Option OracleJSON.Json :=
  (fields.find? (fun p => p.1 == key)).map Prod.snd

private def parseBoundedNat (fieldName : String) (bound : Nat) (v : OracleJSON.Json) : Except String Nat :=
  match v.getNat? with
  | some n =>
    if n ≤ bound then pure n
    else throw s!"field '{fieldName}' out of range: {n} > {bound}"
  | none => throw s!"field '{fieldName}' must be a non-negative integer"

private def parseRequiredBoundedNat (fields : List (String × OracleJSON.Json)) (fieldName : String) (bound : Nat) : Except String Nat :=
  match findObjField fields fieldName with
  | none => throw s!"missing required field '{fieldName}'"
  | some v => parseBoundedNat fieldName bound v

private def parseOptionalBoundedNat (fields : List (String × OracleJSON.Json)) (fieldName : String) (bound default : Nat) : Except String Nat :=
  match findObjField fields fieldName with
  | none => pure default
  | some v => parseBoundedNat fieldName bound v

private def parseOptionalBool (fields : List (String × OracleJSON.Json)) (fieldName : String) (default : Bool) : Except String Bool :=
  match findObjField fields fieldName with
  | none => pure default
  | some v =>
    match v.getBool? with
    | some b => pure b
    | none => throw s!"field '{fieldName}' must be a boolean"

private def parseOptionalString (fields : List (String × OracleJSON.Json)) (fieldName : String) (default : String) : Except String String :=
  match findObjField fields fieldName with
  | none => pure default
  | some v =>
    match v.getStr? with
    | some s => pure s
    | none => throw s!"field '{fieldName}' must be a string"

private def parseUint64List (fieldName : String) (v : OracleJSON.Json) : Except String (List Nat) :=
  match v.getArr? with
  | none => throw s!"field '{fieldName}' must be an array of uint64"
  | some xs => xs.mapM (parseBoundedNat fieldName maxUint64)

private def parseOptionalUint64List (fields : List (String × OracleJSON.Json)) (fieldName : String) : Except String (List Nat) :=
  match findObjField fields fieldName with
  | none => pure []
  | some v => parseUint64List fieldName v

private def parseV2FrameKind (s : String) : Except String V2FrameKind :=
  match s with
  | "normal" => pure .normal
  | "durablePrefixBarrier" => pure .durablePrefixBarrier
  | other => throw s!"unknown command_wal frame kind: {other}"

private def renderV2FrameKind : V2FrameKind → String
  | .normal => "normal"
  | .durablePrefixBarrier => "durablePrefixBarrier"

private def parseV2PhysicalFrame (requestMissingRIDs : List Nat) (j : OracleJSON.Json) : Except String V2PhysicalFrame := do
  let fields ← match j.getObj? with
    | some fs => pure fs
    | none => throw "frame must be a JSON object"
  if (findObjField fields "missing_rids").isSome then
    throw "per-frame 'missing_rids' is not supported; pass request-wide 'missing_rids'"
  let version ← parseRequiredBoundedNat fields "version" maxUint16
  let durabilityClass ← parseRequiredBoundedNat fields "durability_class" maxUint16
  let kindStr ← match findObjField fields "kind" with
    | none => throw "missing required field 'kind'"
    | some v =>
      match v.getStr? with
      | some s => pure s
      | none => throw "field 'kind' must be a string"
  let kind ← parseV2FrameKind kindStr
  let lsn ← parseRequiredBoundedNat fields "lsn" maxUint64
  let lane ← parseOptionalBoundedNat fields "lane" maxInt32 0
  let segSeq ← parseOptionalBoundedNat fields "seg_seq" maxUint64 0
  let startOffset ← parseOptionalBoundedNat fields "start_offset" maxInt64 0
  let endOffset ← parseOptionalBoundedNat fields "end_offset" maxInt64 0
  let incomplete ← parseOptionalBool fields "incomplete" false
  let sourceSegment ← parseOptionalString fields "source_segment" ""
  let requiredRIDs ← parseOptionalUint64List fields "required_rids"
  let missingRIDs := requiredRIDs.filter (fun rid => requestMissingRIDs.contains rid)
  pure {
    version := version
    durabilityClass := durabilityClass
    kind := kind
    lsn := lsn
    lane := lane
    segSeq := segSeq
    startOffset := startOffset
    endOffset := endOffset
    incomplete := incomplete
    sourceSegment := sourceSegment
    requiredRIDs := requiredRIDs
    missingRIDs := missingRIDs
  }

private def renderFrameRef (f : V2PhysicalFrame) : OracleJSON.Json :=
  .obj [
    ("lsn", .num (Int.ofNat f.lsn)),
    ("lane", .num (Int.ofNat f.lane)),
    ("seg_seq", .num (Int.ofNat f.segSeq)),
    ("start_offset", .num (Int.ofNat f.startOffset)),
    ("end_offset", .num (Int.ofNat f.endOffset)),
    ("incomplete", .bool f.incomplete),
    ("durability_class", .num (Int.ofNat f.durabilityClass)),
    ("kind", .str (renderV2FrameKind f.kind)),
    ("source_segment", .str f.sourceSegment)
  ]

private def renderV2Diagnostic (d : V2Diagnostic) : OracleJSON.Json :=
  .obj [
    ("durable_frontier", .num (Int.ofNat d.durableFrontier)),
    ("first_discarded_lsn", .num (Int.ofNat d.firstDiscardedLSN)),
    ("discarded_frame_count", .num (Int.ofNat d.discardedFrameCount)),
    ("missing_rid_count", .num (Int.ofNat d.missingRIDCount)),
    ("discarded_bytes", .num (Int.ofNat (d.discardedBytes % uint64Mod))),
    ("source_segment", .str d.sourceSegment)
  ]

def CommandWAL.handleOracle (op : String) (payload : OracleJSON.Json) : Except String OracleJSON.Json := do
  match op with
  | "classify_v2" =>
    let fields ← match payload.getObj? with
      | some fs => pure fs
      | none => throw "classify_v2 payload must be a JSON object"
    let applied ← parseRequiredBoundedNat fields "applied" maxUint64
    let requestMissingRIDs ← parseOptionalUint64List fields "missing_rids"
    let frameItems ← match findObjField fields "frames" with
      | none => pure []
      | some v =>
        match v.getArr? with
        | some xs => pure xs
        | none => throw "field 'frames' must be an array"
    let frames ← frameItems.mapM (parseV2PhysicalFrame requestMissingRIDs)
    match classifyV2PhysicalFrames applied frames with
    | Except.error errClass =>
      pure (.obj [
        ("status", .str "error"),
        ("error_class", .str errClass.toString)
      ])
    | Except.ok res =>
      pure (.obj [
        ("status", .str "ok"),
        ("durable_frontier", .num (Int.ofNat res.durableFrontier)),
        ("complete_prefix", .arr (res.completePrefix.map renderFrameRef)),
        ("discard_suffix", .arr (res.discardSuffix.map renderFrameRef)),
        ("diagnostic", renderV2Diagnostic res.diagnostic)
      ])
  | _ => .error s!"unsupported command_wal op: {op}"

end TreeDBProofs

#print axioms TreeDBProofs.command_wal_multilane_out_of_order_recovered
#print axioms TreeDBProofs.command_wal_equal_lsn_coordinate_order
#print axioms TreeDBProofs.command_wal_equal_lsn_order_preserved
#print axioms TreeDBProofs.command_wal_torn_tail_invariance
#print axioms TreeDBProofs.command_wal_torn_tail_prefix_preserved_witness
#print axioms TreeDBProofs.command_wal_missing_deps_within_durable_horizon_rejected
#print axioms TreeDBProofs.command_wal_missing_deps_above_horizon_truncates_suffix
#print axioms TreeDBProofs.command_wal_torn_within_durable_horizon_rejected
#print axioms TreeDBProofs.command_wal_duplicate_above_applied_rejected
#print axioms TreeDBProofs.command_wal_lsn_gap_rejected
#print axioms TreeDBProofs.command_wal_preflight_invalid_barrier_rejected
#print axioms TreeDBProofs.command_wal_durable_frontier_ge_applied
#print axioms TreeDBProofs.command_wal_prefix_suffix_partition
#print axioms TreeDBProofs.command_wal_no_durable_frame_discarded
