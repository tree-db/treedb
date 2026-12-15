/-
  TreeDB V6 Primary Capsule Selection & StoreID Replay Admission Proofs
  =====================================================================
  Models `SelectPrimaryCapsulesV6` (`internal/rootpublication/primary_capsule_v6.go`),
  `selectDurableRootCandidateSetV1` (`engine/db/durable_root_recovery.go`),
  `ValidateStoreIDGate` (`engine/db/format_config.go`),
  `effectiveStoreIDForWALValidation` & `validateCommandWALSegmentsStoreID`
  (`engine/db/db.go`), `readonly.validateFormatStoreID` (`readonly/readonly.go`),
  and `commitlog.ReadSegmentStoreID` (`internal/commitlog/reader.go`, `#130`).
-/

import TreedbProofs.CommandWAL
import TreedbProofs.OracleJSON

namespace TreeDBProofs

/-! ## Dual-Meta / V6 Primary Capsule Selection -/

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

/-! ## Durable Root Candidate-Set Selection (`selectDurableRootCandidateSetV1`) -/

/-- Outcome of reading and validating a single meta slot in
    `selectDurableRootCandidateSetV1` (`engine/db/durable_root_recovery.go:113-196`):
    - `unreadable`: `readDurableMetaSlotV1` failed; slot is excluded from `candidates`.
    - `invalid seq`: meta page read with `CommitSeq = seq`, but `validate` returned
      a non-cleanup-refusal error.
    - `valid slot`: meta page read and `validate` succeeded.
    - `cleanupRefused seq`: meta page read with `CommitSeq = seq`, and `validate`
      returned an error satisfying `originalRecoveryCleanupRefused(err)`. -/
inductive SlotEvalResult where
  | unreadable
  | invalid (commitSeq : Nat)
  | valid (slot : CapsuleSlot)
  | cleanupRefused (commitSeq : Nat)
  deriving DecidableEq, Repr

def SlotEvalResult.commitSeq? : SlotEvalResult → Option Nat
  | .unreadable => none
  | .invalid seq => some seq
  | .valid s => some s.commitSeq
  | .cleanupRefused seq => some seq

inductive CandidateSelectionOutcome where
  | selected (slot : CapsuleSlot)
  | rejected
  | cleanupRefused
  deriving DecidableEq, Repr

/-- Evaluates an ordered pair `(first, second)` of candidate slot outcomes after
    sorting by descending `CommitSeq` (tie-breaking slot 0 before slot 1) and
    after ruling out conflicting equal-`CommitSeq` generations. -/
private def evalOrderedCandidatePair (first second : SlotEvalResult) : CandidateSelectionOutcome :=
  match first with
  | .cleanupRefused _ => .cleanupRefused
  | .valid s =>
    match second with
    | .cleanupRefused _ => .cleanupRefused
    | _ => .selected s
  | .unreadable | .invalid _ =>
    match second with
    | .cleanupRefused _ => .cleanupRefused
    | .valid s => .selected s
    | .unreadable | .invalid _ => .rejected

/-- Exact model of `selectDurableRootCandidateSetV1` (`durable_root_recovery.go:113-196`).
    - If both readable slots carry equal `CommitSeq` and `metaEqual = false`,
      `conflictingGenerations` rejects both before calling `validate` (`.rejected`).
    - Otherwise candidates are evaluated in descending `CommitSeq` order
      (slot 0 before slot 1 on ties).
    - If either evaluated slot returns `cleanupRefused`, selection fails closed
      with `.cleanupRefused` and NEVER falls back to or accepts the other slot. -/
def selectDurableRootCandidateSet (r0 r1 : SlotEvalResult) (metaEqual : Bool) :
    CandidateSelectionOutcome :=
  match r0.commitSeq?, r1.commitSeq? with
  | some s0, some s1 =>
    if s0 == s1 && !metaEqual then
      .rejected
    else if s0 ≥ s1 then
      evalOrderedCandidatePair r0 r1
    else
      evalOrderedCandidatePair r1 r0
  | _, _ =>
    evalOrderedCandidatePair r0 r1

private theorem evalOrderedCandidatePair_left_cleanupRefused
    (seq : Nat) (second : SlotEvalResult) :
    evalOrderedCandidatePair (.cleanupRefused seq) second = .cleanupRefused := rfl

private theorem evalOrderedCandidatePair_right_cleanupRefused
    (first : SlotEvalResult) (seq : Nat) :
    evalOrderedCandidatePair first (.cleanupRefused seq) = .cleanupRefused := by
  cases first <;> rfl

/-- If either slot returns `cleanupRefused`, `selectDurableRootCandidateSet`
    fails closed (`.cleanupRefused` or `.rejected` on conflicting generation)
    and NEVER falls back to or accepts the other slot. -/
theorem v6_cleanup_refusal_blocks_selection
    (r0 r1 : SlotEvalResult) (metaEqual : Bool) (seq : Nat)
    (hRefused : r0 = .cleanupRefused seq ∨ r1 = .cleanupRefused seq) :
    ∀ chosen, selectDurableRootCandidateSet r0 r1 metaEqual ≠ .selected chosen := by
  intro chosen
  rcases hRefused with rfl | rfl
  · unfold selectDurableRootCandidateSet
    cases h1 : r1.commitSeq? with
    | none =>
      simp [SlotEvalResult.commitSeq?, evalOrderedCandidatePair_left_cleanupRefused]
    | some s1 =>
      simp only [SlotEvalResult.commitSeq?]
      split
      · simp
      · split
        · simp [evalOrderedCandidatePair_left_cleanupRefused]
        · simp [evalOrderedCandidatePair_right_cleanupRefused]
  · unfold selectDurableRootCandidateSet
    cases h0 : r0.commitSeq? with
    | none =>
      simp [evalOrderedCandidatePair_right_cleanupRefused]
    | some s0 =>
      simp only [SlotEvalResult.commitSeq?]
      split
      · simp
      · split
        · simp [evalOrderedCandidatePair_right_cleanupRefused]
        · simp [evalOrderedCandidatePair_left_cleanupRefused]

/-- If both readable slots carry equal `CommitSeq` with divergent metadata
    (`metaEqual = false`), `selectDurableRootCandidateSet` fails closed
    (`.rejected`), matching `conflictingGenerations` in `durable_root_recovery.go:120-140`. -/
theorem v6_equal_commit_seq_divergent_meta_rejected
    (r0 r1 : SlotEvalResult) (seq : Nat)
    (h0 : r0.commitSeq? = some seq)
    (h1 : r1.commitSeq? = some seq) :
    selectDurableRootCandidateSet r0 r1 false = .rejected := by
  simp [selectDurableRootCandidateSet, h0, h1]

/-! ## StoreID Replay Admission -/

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

/-! ### Separated StoreID Entrypoints (`#130`) -/

inductive SegmentStoreIDRead where
  | ok (storeID : Nat)
  | corrupt
  deriving DecidableEq, Repr

/-- Models `commitlog.ReadSegmentStoreID` (`internal/commitlog/reader.go:109-161`)
    and `decodeFixedWALStoreIDHeader` (`internal/commitlog/fixed_wal.go:250-269`):
    corrupted `TDBSID1` CRC headers fail closed with `.corrupt` (`commitlog.ErrCorrupt`);
    valid headers return `.ok walStoreID` (`0` for unbound legacy segments). -/
def readSegmentStoreID (crcValid : Bool) (walStoreID : Nat) : SegmentStoreIDRead :=
  if !crcValid then .corrupt else .ok walStoreID

inductive EffectiveStoreIDResult where
  | ok (storeID : Nat)
  | mismatch
  deriving DecidableEq, Repr

/-- Models `ValidateStoreIDGate` (`engine/db/format_config.go:434-443`),
    `readonly.validateFormatStoreID` (`readonly/readonly.go:744-773`), and
    `effectiveStoreIDForWALValidation` (`engine/db/db.go:4748-4760`):
    fails closed with `.mismatch` when both `rootStoreID` and `formatStoreID`
    are non-zero and unequal; otherwise adopts `rootStoreID` if non-zero, else
    `formatStoreID`. -/
def effectiveStoreID (rootStoreID formatStoreID : Nat) : EffectiveStoreIDResult :=
  if !storeIDCompatible rootStoreID formatStoreID then .mismatch
  else if rootStoreID != 0 then .ok rootStoreID
  else .ok formatStoreID

inductive StoreOpenAdmission where
  | admitted (effectiveStoreID : Nat)
  | mismatch
  | corrupt
  deriving DecidableEq, Repr

private def checkWALSegments (effStoreID : Nat) : List (Nat × Bool) → StoreOpenAdmission
  | [] => .admitted effStoreID
  | (walStoreID, crcValid) :: rest =>
    match readSegmentStoreID crcValid walStoreID with
    | .corrupt => .corrupt
    | .ok sid =>
      if sid != 0 && sid != effStoreID then .mismatch
      else checkWALSegments effStoreID rest

/-- Full `#130` store-open StoreID admission gate matching:
    1. `ValidateStoreIDGate` / `readonly.validateFormatStoreID` +
       `effectiveStoreIDForWALValidation` (`effectiveStoreID`).
    2. `validateCommandWALSegmentsStoreID` (`engine/db/db.go:4762-4784`):
       - **Legacy-skip contract (`db.go:4763-4765`):** when `effectiveStoreID == 0`
         (both durable root and `format.json` are unbound legacy `0`), WAL
         segment StoreID scanning is intentionally skipped (`admitted 0`);
         corrupt `TDBSID1` headers are still caught by `readSegmentStoreID` and
         during actual WAL replay (`openFixedWAL` / `commitlog.Reader`).
       - When `effectiveStoreID != 0`: each segment is inspected via
         `readSegmentStoreID`; `!crcValid` fails closed with `.corrupt` (NEVER
         `.mismatch`), and any non-zero `walStoreID != effectiveStoreID` fails
         closed with `.mismatch`. -/
def admitStoreOpen (rootStoreID formatStoreID : Nat) (walSegs : List (Nat × Bool)) :
    StoreOpenAdmission :=
  match effectiveStoreID rootStoreID formatStoreID with
  | .mismatch => .mismatch
  | .ok 0 => .admitted 0
  | .ok eff => checkWALSegments eff walSegs

private theorem effectiveStoreID_nonzero_of_compat
    (rootStoreID formatStoreID : Nat)
    (hCompat : storeIDCompatible rootStoreID formatStoreID = true)
    (hEffNZ : rootStoreID ≠ 0 ∨ formatStoreID ≠ 0) :
    ∃ eff, eff ≠ 0 ∧ effectiveStoreID rootStoreID formatStoreID = .ok eff := by
  unfold effectiveStoreID
  simp only [hCompat, Bool.not_true, Bool.false_eq_true, ↓reduceIte]
  by_cases hRoot : rootStoreID = 0
  · subst hRoot
    rcases hEffNZ with hAbs | hFmt
    · exact False.elim (hAbs rfl)
    · exact ⟨formatStoreID, hFmt, by simp⟩
  · have hBne : (rootStoreID != 0) = true := bne_iff_ne.mpr hRoot
    exact ⟨rootStoreID, hRoot, by simp [hBne]⟩

/-- When an effective non-zero StoreID is established, a WAL segment with a
    corrupt `TDBSID1` CRC header deterministically fails closed with `.corrupt`
    and is NEVER misclassified as `.mismatch` (even if its payload carries a
    foreign StoreID). -/
theorem store_id_corrupt_header_never_misclassified_as_mismatch
    (rootStoreID formatStoreID walStoreID : Nat) (rest : List (Nat × Bool))
    (hCompat : storeIDCompatible rootStoreID formatStoreID = true)
    (hEffNZ : rootStoreID ≠ 0 ∨ formatStoreID ≠ 0) :
    admitStoreOpen rootStoreID formatStoreID ((walStoreID, false) :: rest) = .corrupt := by
  obtain ⟨eff, hEffNe, hEffEq⟩ := effectiveStoreID_nonzero_of_compat rootStoreID formatStoreID hCompat hEffNZ
  unfold admitStoreOpen
  rw [hEffEq]
  cases eff with
  | zero => exact False.elim (hEffNe rfl)
  | succ n =>
    simp [checkWALSegments, readSegmentStoreID]

/-- When a legacy durable root carries `rootStoreID = 0` and `format.json`
    persists a non-zero `formatStoreID`, open adopts `formatStoreID` as the
    effective StoreID and rejects any foreign non-zero WAL segment with
    `.mismatch`. -/
theorem store_id_root_zero_adopts_format_id
    (formatStoreID walStoreID : Nat) (rest : List (Nat × Bool))
    (hFmtNZ : formatStoreID ≠ 0)
    (hWalNZ : walStoreID ≠ 0)
    (hNeq : walStoreID ≠ formatStoreID) :
    effectiveStoreID 0 formatStoreID = .ok formatStoreID ∧
    admitStoreOpen 0 formatStoreID ((walStoreID, true) :: rest) = .mismatch := by
  have hEff : effectiveStoreID 0 formatStoreID = .ok formatStoreID := by
    simp [effectiveStoreID, storeIDCompatible]
  refine ⟨hEff, ?_⟩
  unfold admitStoreOpen
  rw [hEff]
  cases hFmt : formatStoreID with
  | zero => exact False.elim (hFmtNZ hFmt)
  | succ n =>
    have hWalBne : (walStoreID != 0) = true := bne_iff_ne.mpr hWalNZ
    have hNeqBne : (walStoreID != n + 1) = true := by
      apply bne_iff_ne.mpr
      rw [← hFmt]
      exact hNeq
    simp [checkWALSegments, readSegmentStoreID, hWalBne, hNeqBne]

/-- After snapshot rebinding assigns a fresh `newStoreID ≠ sourceStoreID` to
    both durable root and `format.json`, replaying any source WAL segment
    carrying `sourceStoreID` fails closed with `.mismatch`. -/
theorem store_id_rebind_rejects_source_wal
    (sourceStoreID newStoreID : Nat) (rest : List (Nat × Bool))
    (hSrcNZ : sourceStoreID ≠ 0)
    (hNewNZ : newStoreID ≠ 0)
    (hNeq : sourceStoreID ≠ newStoreID) :
    admitStoreOpen newStoreID newStoreID ((sourceStoreID, true) :: rest) = .mismatch := by
  have hEff : effectiveStoreID newStoreID newStoreID = .ok newStoreID := by
    have hCompat : storeIDCompatible newStoreID newStoreID = true := by
      unfold storeIDCompatible
      simp
    have hBne : (newStoreID != 0) = true := bne_iff_ne.mpr hNewNZ
    simp [effectiveStoreID, hCompat, hBne]
  unfold admitStoreOpen
  rw [hEff]
  cases hNew : newStoreID with
  | zero => exact False.elim (hNewNZ hNew)
  | succ n =>
    have hSrcBne : (sourceStoreID != 0) = true := bne_iff_ne.mpr hSrcNZ
    have hNeqBne : (sourceStoreID != n + 1) = true := by
      apply bne_iff_ne.mpr
      rw [← hNew]
      exact hNeq
    simp [checkWALSegments, readSegmentStoreID, hSrcBne, hNeqBne]

/-! ## NDJSON Oracle Handler (`capsule_storeid`) -/

open OracleJSON in
private def reqNat (obj : Json) (key : String) : Except String Nat :=
  match obj.getObjVal? key >>= Json.getNat? with
  | some n => .ok n
  | none => .error s!"missing or non-nat field '{key}'"

open OracleJSON in
private def reqBool (obj : Json) (key : String) : Except String Bool :=
  match obj.getObjVal? key >>= Json.getBool? with
  | some b => .ok b
  | none => .error s!"missing or non-bool field '{key}'"

open OracleJSON in
private def reqStr (obj : Json) (key : String) : Except String String :=
  match obj.getObjVal? key >>= Json.getStr? with
  | some s => .ok s
  | none => .error s!"missing or non-string field '{key}'"

open OracleJSON in
private def parseCapsuleSlot (j : Json) : Except String CapsuleSlot := do
  let slotId ← reqNat j "slot_id"
  let valid ← reqBool j "valid"
  let commitSeq ← reqNat j "commit_seq"
  let durableSeq ← reqNat j "durable_seq"
  return { slotId, valid, commitSeq, durableSeq }

open OracleJSON in
private def parseSlotEvalResult (j : Json) : Except String SlotEvalResult := do
  let status ← reqStr j "status"
  match status with
  | "unreadable" => return .unreadable
  | "invalid" =>
    let commitSeq ← reqNat j "commit_seq"
    return .invalid commitSeq
  | "cleanup_refused" =>
    let commitSeq ← reqNat j "commit_seq"
    return .cleanupRefused commitSeq
  | "valid" =>
    let slotId ← reqNat j "slot_id"
    let commitSeq ← reqNat j "commit_seq"
    let durableSeq ← reqNat j "durable_seq"
    return .valid { slotId, valid := true, commitSeq, durableSeq }
  | other => .error s!"unknown slot status: {other}"

open OracleJSON in
private def parseWALSeg (j : Json) : Except String (Nat × Bool) := do
  let walStoreID ← reqNat j "wal_store_id"
  let crcValid ← reqBool j "crc_valid"
  return (walStoreID, crcValid)

open OracleJSON in
private def parseWALSegList : List Json → Except String (List (Nat × Bool))
  | [] => .ok []
  | j :: rest => do
    let item ← parseWALSeg j
    let tail ← parseWALSegList rest
    return item :: tail

open OracleJSON in
def CapsuleStoreID.handleOracle (op : String) (payload : Json) : Except String Json :=
  match op with
  | "select_capsule" => do
    let slotAJson ← match payload.getObjVal? "slot_a" with
      | some j => .ok j
      | none => .error "missing 'slot_a'"
    let slotBJson ← match payload.getObjVal? "slot_b" with
      | some j => .ok j
      | none => .error "missing 'slot_b'"
    let slotA ← parseCapsuleSlot slotAJson
    let slotB ← parseCapsuleSlot slotBJson
    match selectCapsule slotA slotB with
    | none => return .obj [("selected", .bool false)]
    | some chosen =>
      return .obj [
        ("selected", .bool true),
        ("slot_id", .num (Int.ofNat chosen.slotId)),
        ("commit_seq", .num (Int.ofNat chosen.commitSeq)),
        ("durable_seq", .num (Int.ofNat chosen.durableSeq))
      ]
  | "select_candidate_set" => do
    let slot0Json ← match payload.getObjVal? "slot0" with
      | some j => .ok j
      | none => .error "missing 'slot0'"
    let slot1Json ← match payload.getObjVal? "slot1" with
      | some j => .ok j
      | none => .error "missing 'slot1'"
    let r0 ← parseSlotEvalResult slot0Json
    let r1 ← parseSlotEvalResult slot1Json
    let metaEqual ← reqBool payload "meta_equal"
    match selectDurableRootCandidateSet r0 r1 metaEqual with
    | .selected chosen =>
      return .obj [
        ("outcome", .str "selected"),
        ("slot_id", .num (Int.ofNat chosen.slotId)),
        ("commit_seq", .num (Int.ofNat chosen.commitSeq)),
        ("durable_seq", .num (Int.ofNat chosen.durableSeq))
      ]
    | .rejected => return .obj [("outcome", .str "rejected")]
    | .cleanupRefused => return .obj [("outcome", .str "cleanup_refused")]
  | "read_segment_store_id" => do
    let crcValid ← reqBool payload "crc_valid"
    let walStoreID ← reqNat payload "wal_store_id"
    match readSegmentStoreID crcValid walStoreID with
    | .corrupt => return .obj [("outcome", .str "corrupt")]
    | .ok sid =>
      return .obj [
        ("outcome", .str "ok"),
        ("store_id", .num (Int.ofNat sid))
      ]
  | "admit_store_open" => do
    let rootStoreID ← reqNat payload "root_store_id"
    let formatStoreID ← reqNat payload "format_store_id"
    let segsJson ← match payload.getObjVal? "wal_segments" >>= Json.getArr? with
      | some xs => .ok xs
      | none => .error "missing or non-array 'wal_segments'"
    let segs ← parseWALSegList segsJson
    match admitStoreOpen rootStoreID formatStoreID segs with
    | .admitted eff =>
      return .obj [
        ("outcome", .str "admitted"),
        ("effective_store_id", .num (Int.ofNat eff))
      ]
    | .mismatch => return .obj [("outcome", .str "mismatch")]
    | .corrupt => return .obj [("outcome", .str "corrupt")]
  | _ => .error s!"unsupported capsule_storeid op: {op}"

end TreeDBProofs

#print axioms TreeDBProofs.v6_capsule_equal_commit_seq_rejected
#print axioms TreeDBProofs.v6_capsule_torn_slot_invariance_right
#print axioms TreeDBProofs.v6_capsule_torn_slot_invariance_left
#print axioms TreeDBProofs.v6_capsule_torn_slot_invariance
#print axioms TreeDBProofs.v6_capsule_commit_monotonicity
#print axioms TreeDBProofs.v6_cleanup_refusal_blocks_selection
#print axioms TreeDBProofs.v6_equal_commit_seq_divergent_meta_rejected
#print axioms TreeDBProofs.foreign_store_id_never_replayed
#print axioms TreeDBProofs.store_id_corrupt_header_never_misclassified_as_mismatch
#print axioms TreeDBProofs.store_id_root_zero_adopts_format_id
#print axioms TreeDBProofs.store_id_rebind_rejects_source_wal
