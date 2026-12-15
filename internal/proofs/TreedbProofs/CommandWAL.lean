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

def CommandWAL.handleOracle (op : String) (_payload : OracleJSON.Json) : Except String OracleJSON.Json :=
  .error s!"unsupported command_wal op: {op}"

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
