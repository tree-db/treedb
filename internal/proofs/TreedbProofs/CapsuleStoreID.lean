/-
  TreeDB V6 Primary Capsule Selection & StoreID Replay Admission Proofs
  =====================================================================
  Models `SelectPrimaryCapsulesV6` (`internal/rootpublication/primary_capsule_v6.go`),
  `engine/db/durable_primary_recovery_v5.go`, `engine/page/durable_meta_v1.go`,
  and StoreID WAL replay admission (`#130`).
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

def CapsuleStoreID.handleOracle (op : String) (_payload : OracleJSON.Json) : Except String OracleJSON.Json :=
  .error s!"unsupported capsule_storeid op: {op}"

end TreeDBProofs

#print axioms TreeDBProofs.v6_capsule_equal_commit_seq_rejected
#print axioms TreeDBProofs.v6_capsule_torn_slot_invariance_right
#print axioms TreeDBProofs.v6_capsule_torn_slot_invariance_left
#print axioms TreeDBProofs.v6_capsule_torn_slot_invariance
#print axioms TreeDBProofs.v6_capsule_commit_monotonicity
#print axioms TreeDBProofs.foreign_store_id_never_replayed
