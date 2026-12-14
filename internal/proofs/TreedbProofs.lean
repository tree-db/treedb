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

/-! ## 2. Command WAL V2 Recovery & Torn-Tail Invariance -/

inductive WALFrame where
  | valid (lsn : Nat) (payloadHash : Nat)
  | torn
  deriving DecidableEq, Repr

/-- Scan prefix of valid frames stopping at the first torn/corrupt frame. -/
def scanValidPrefix : List WALFrame → List (Nat × Nat)
  | [] => []
  | WALFrame.torn :: _ => []
  | WALFrame.valid lsn h :: rest => (lsn, h) :: scanValidPrefix rest

/-- Contiguous replay verifier: every recovered frame strictly above
    `appliedLSN` must advance monotonically without gaps (`lsn = expected`). -/
def replayStrictContiguous (expectedLSN : Nat) : List (Nat × Nat) → Except String Nat
  | [] => Except.ok (expectedLSN - 1)
  | (lsn, _) :: rest =>
    if lsn < expectedLSN then
      -- Already applied (idempotent prefix)
      replayStrictContiguous expectedLSN rest
    else if lsn == expectedLSN then
      replayStrictContiguous (expectedLSN + 1) rest
    else
      Except.error "command_wal: LSN gap detected"

/-- Arbitrary trailing frames after a torn frame do not alter the recovered prefix. -/
theorem command_wal_torn_tail_invariance
    (prefixFrames tailA tailB : List WALFrame) :
    scanValidPrefix (prefixFrames ++ WALFrame.torn :: tailA) =
    scanValidPrefix (prefixFrames ++ WALFrame.torn :: tailB) := by
  induction prefixFrames with
  | nil => simp [scanValidPrefix]
  | cons f fs ih =>
    cases f with
    | torn => simp [scanValidPrefix]
    | valid lsn h => simp [scanValidPrefix, ih]

/-- Any bridging LSN strictly greater than `appliedCommandLSN + 1` is
    deterministically rejected fail-closed. -/
theorem command_wal_lsn_gap_rejected
    (appliedCommandLSN lsn payloadHash : Nat)
    (rest : List (Nat × Nat))
    (hGap : appliedCommandLSN + 1 < lsn) :
    replayStrictContiguous (appliedCommandLSN + 1) ((lsn, payloadHash) :: rest) =
    Except.error "command_wal: LSN gap detected" := by
  have hNotLt : ¬ (lsn < appliedCommandLSN + 1) := Nat.not_lt.mpr (Nat.le_of_lt hGap)
  have hNeq : (lsn == appliedCommandLSN + 1) = false := by
    cases hEq : (lsn == appliedCommandLSN + 1)
    · rfl
    · have : lsn = appliedCommandLSN + 1 := eq_of_beq hEq
      omega
  simp [replayStrictContiguous, hNotLt, hNeq]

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
#print axioms TreeDBProofs.command_wal_torn_tail_invariance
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
