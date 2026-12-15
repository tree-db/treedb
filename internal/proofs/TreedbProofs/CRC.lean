/-
  TreeDB GF(2) IEEE 802.3 CRC-32 Zero-Gap & Combine Algebra Proofs
  ================================================================
  Models `CalculateChecksumWithZeroGap` & `updateChecksumZeroes`
  (`engine/page/page.go`), `crc32IEEECombine` (`internal/commitlog/fixed_wal.go`),
  and shared GF(2) helpers in `internal/crc/`.
-/

import TreedbProofs.OracleJSON

namespace TreeDBProofs

/-! ## GF(2) IEEE 802.3 CRC-32 Zero-Gap & Combine Algebra -/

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

def CRC.handleOracle (op : String) (_payload : OracleJSON.Json) : Except String OracleJSON.Json :=
  .error s!"unsupported crc op: {op}"

end TreeDBProofs

#print axioms TreeDBProofs.crc_append_zeros_additive
#print axioms TreeDBProofs.crc_append_zeros_exact
#print axioms TreeDBProofs.crc_zero_gap_split_exact
#print axioms TreeDBProofs.crc_page_zero_gap_checksum_exact
#print axioms TreeDBProofs.crc_combine_exact
