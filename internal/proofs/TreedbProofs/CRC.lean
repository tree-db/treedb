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

/-- Decode 4 bytes in little-endian order to a 32-bit word
    (matching `binary.LittleEndian.Uint32`). -/
def le32 (b0 b1 b2 b3 : UInt8) : BitVec 32 :=
  BitVec.ofNat 32 b0.toNat |||
  (BitVec.ofNat 32 b1.toNat <<< 8) |||
  (BitVec.ofNat 32 b2.toNat <<< 16) |||
  (BitVec.ofNat 32 b3.toNat <<< 24)

/-- Extract the 4-byte little-endian checksum header field at bytes `[8, 12)`. -/
def pageStoredChecksum (bs : List UInt8) : BitVec 32 :=
  le32 (bs.getD 8 0) (bs.getD 9 0) (bs.getD 10 0) (bs.getD 11 0)

private theorem crc32StepBit_zero : crc32StepBit 0#32 = 0#32 := by
  decide

private theorem crc32ZeroByte_zero : crc32ZeroByte 0#32 = 0#32 := by
  decide

private theorem crc32RawShiftZeros_zero (n : Nat) : crc32RawShiftZeros 0#32 n = 0#32 := by
  induction n with
  | zero => rfl
  | succ k ih => simp [crc32RawShiftZeros, crc32ZeroByte_zero, ih]

private theorem nat_testBit_eq_false_of_lt {n k : Nat} (h : n < 2 ^ k) :
    Nat.testBit n k = false := by
  simp [Nat.testBit, Nat.shiftRight_eq_div_pow, Nat.div_eq_of_lt h]

private theorem crc32ZeroByte_shift8 (x : BitVec 32) :
    crc32ZeroByte (x <<< 8) = (x <<< 8) >>> 8 := by
  have hStep : ∀ (y : BitVec 32), y.getLsbD 0 = false → crc32StepBit y = y >>> 1 := by
    intro y hy
    unfold crc32StepBit
    rw [hy]
    rfl
  unfold crc32ZeroByte
  rw [hStep (x <<< 8) (by simp)]
  rw [hStep ((x <<< 8) >>> 1) (by simp)]
  rw [hStep (((x <<< 8) >>> 1) >>> 1) (by simp)]
  rw [hStep ((((x <<< 8) >>> 1) >>> 1) >>> 1) (by simp)]
  rw [hStep (((((x <<< 8) >>> 1) >>> 1) >>> 1) >>> 1) (by simp)]
  rw [hStep ((((((x <<< 8) >>> 1) >>> 1) >>> 1) >>> 1) >>> 1) (by simp)]
  rw [hStep (((((((x <<< 8) >>> 1) >>> 1) >>> 1) >>> 1) >>> 1) >>> 1) (by simp)]
  rw [hStep ((((((((x <<< 8) >>> 1) >>> 1) >>> 1) >>> 1) >>> 1) >>> 1) >>> 1) (by simp)]
  apply BitVec.eq_of_getLsbD_eq
  intro i
  simp

private theorem u8_shift8_shr8 (b : UInt8) :
    ((BitVec.ofNat 32 b.toNat <<< 8) >>> 8) = BitVec.ofNat 32 b.toNat := by
  have hb : b.toNat < 256 := b.toBitVec.isLt
  apply BitVec.eq_of_getLsbD_eq
  intro i
  simp only [BitVec.getLsbD_ushiftRight, BitVec.getLsbD_shiftLeft, BitVec.getLsbD_ofNat]
  by_cases hi : i < 8
  · have h1 : 8 + i < 32 := by omega
    have h2 : ¬ (8 + i < 8) := by omega
    have h3 : i < 32 := by omega
    have h4 : 8 + i - 8 = i := by omega
    simp [h1, h2, h3, h4]
  · have hZero : Nat.testBit b.toNat i = false := nat_testBit_eq_false_of_lt (by
      calc b.toNat < 256 := hb
        _ = 2 ^ 8 := by decide
        _ ≤ 2 ^ i := Nat.pow_le_pow_right (by omega) (by omega))
    have h4 : 8 + i - 8 = i := by omega
    simp [h4, hZero]

private theorem u8_shift16_shr8 (b : UInt8) :
    ((BitVec.ofNat 32 b.toNat <<< 16) >>> 8) = BitVec.ofNat 32 b.toNat <<< 8 := by
  have hb : b.toNat < 256 := b.toBitVec.isLt
  apply BitVec.eq_of_getLsbD_eq
  intro i
  simp only [BitVec.getLsbD_ushiftRight, BitVec.getLsbD_shiftLeft, BitVec.getLsbD_ofNat]
  by_cases hi : i < 8
  · have h2 : 8 + i < 16 := by omega
    simp [h2, hi]
  · by_cases hi16 : i < 16
    · have h1 : 8 + i < 32 := by omega
      have h2 : ¬ (8 + i < 16) := by omega
      have h3 : 8 + i - 16 = i - 8 := by omega
      have h4 : i < 32 := by omega
      have h5 : i - 8 < 32 := by omega
      simp [h1, h2, h3, h4, h5, hi]
    · have hZero : Nat.testBit b.toNat (i - 8) = false := nat_testBit_eq_false_of_lt (by
        calc b.toNat < 256 := hb
          _ = 2 ^ 8 := by decide
          _ ≤ 2 ^ (i - 8) := Nat.pow_le_pow_right (by omega) (by omega))
      have h3 : 8 + i - 16 = i - 8 := by omega
      simp [h3, hZero]

private theorem u8_shift24_shr8 (b : UInt8) :
    ((BitVec.ofNat 32 b.toNat <<< 24) >>> 8) = BitVec.ofNat 32 b.toNat <<< 16 := by
  have hb : b.toNat < 256 := b.toBitVec.isLt
  apply BitVec.eq_of_getLsbD_eq
  intro i
  simp only [BitVec.getLsbD_ushiftRight, BitVec.getLsbD_shiftLeft, BitVec.getLsbD_ofNat]
  by_cases hi : i < 16
  · have h2 : 8 + i < 24 := by omega
    simp [h2, hi]
  · by_cases hi24 : i < 24
    · have h1 : 8 + i < 32 := by omega
      have h2 : ¬ (8 + i < 24) := by omega
      have h3 : 8 + i - 24 = i - 16 := by omega
      have h4 : i < 32 := by omega
      have h5 : i - 16 < 32 := by omega
      simp [h1, h2, h3, h4, h5, hi]
    · have h1 : ¬ (8 + i < 32) := by omega
      have hZero : Nat.testBit b.toNat (i - 16) = false := nat_testBit_eq_false_of_lt (by
        calc b.toNat < 256 := hb
          _ = 2 ^ 8 := by decide
          _ ≤ 2 ^ (i - 16) := Nat.pow_le_pow_right (by omega) (by omega))
      simp [h1, hZero]

private theorem le32_eq_xor (b0 b1 b2 b3 : UInt8) :
    le32 b0 b1 b2 b3 =
      BitVec.ofNat 32 b0.toNat ^^^
      (BitVec.ofNat 32 b1.toNat <<< 8) ^^^
      (BitVec.ofNat 32 b2.toNat <<< 16) ^^^
      (BitVec.ofNat 32 b3.toNat <<< 24) := by
  have h0 : b0.toNat < 256 := b0.toBitVec.isLt
  have h1 : b1.toNat < 256 := b1.toBitVec.isLt
  have h2 : b2.toNat < 256 := b2.toBitVec.isLt
  have h3 : b3.toNat < 256 := b3.toBitVec.isLt
  have hTest : ∀ (n k : Nat), n < 256 → 8 ≤ k → Nat.testBit n k = false := by
    intro n k hn hk
    exact nat_testBit_eq_false_of_lt (by
      calc n < 256 := hn
        _ = 2 ^ 8 := by decide
        _ ≤ 2 ^ k := Nat.pow_le_pow_right (by omega) hk)
  apply BitVec.eq_of_getLsbD_eq
  intro i
  unfold le32
  simp only [BitVec.getLsbD_or, BitVec.getLsbD_xor, BitVec.getLsbD_shiftLeft, BitVec.getLsbD_ofNat]
  by_cases hi8 : i < 8
  · have h16 : i < 16 := by omega
    have h24 : i < 24 := by omega
    simp [hi8, h16, h24]
  · by_cases hi16 : i < 16
    · have h24 : i < 24 := by omega
      simp [hi8, hi16, h24, hTest b0.toNat i h0 (by omega)]
    · by_cases hi24 : i < 24
      · simp [hi8, hi16, hi24, hTest b0.toNat i h0 (by omega), hTest b1.toNat (i - 8) h1 (by omega)]
      · by_cases hi32 : i < 32
        · simp [hi8, hi16, hi24, hi32,
                hTest b0.toNat i h0 (by omega),
                hTest b1.toNat (i - 8) h1 (by omega),
                hTest b2.toNat (i - 16) h2 (by omega)]
        · simp [hi32]

private theorem crc32RawFold_four_bytes (b0 b1 b2 b3 : UInt8) :
    crc32RawFold 0#32 [b0, b1, b2, b3] = crc32RawShiftZeros (le32 b0 b1 b2 b3) 4 := by
  rw [le32_eq_xor]
  simp only [crc32RawShiftZeros, crc32ZeroByte_xor]
  have hz1 : crc32ZeroByte (BitVec.ofNat 32 b1.toNat <<< 8) = BitVec.ofNat 32 b1.toNat := by
    rw [crc32ZeroByte_shift8, u8_shift8_shr8]
  have h16eq : BitVec.ofNat 32 b2.toNat <<< 16 = (BitVec.ofNat 32 b2.toNat <<< 8) <<< 8 := by
    apply BitVec.eq_of_getLsbD_eq; intro i
    simp only [BitVec.getLsbD_shiftLeft]
    by_cases h : i < 16
    · by_cases h8 : i < 8
      · simp [h, h8]
      · have hlt : i - 8 < 8 := by omega
        simp [h, h8, hlt]
    · have h8 : ¬ (i < 8) := by omega
      have hlt : ¬ (i - 8 < 8) := by omega
      have hsub : i - 8 - 8 = i - 16 := by omega
      by_cases h32 : i < 32
      · have h32' : i - 8 < 32 := by omega
        simp [h, h8, hlt, hsub, h32, h32']
      · simp [h, h8, hlt, hsub, h32]
  have h24eq : BitVec.ofNat 32 b3.toNat <<< 24 = (BitVec.ofNat 32 b3.toNat <<< 16) <<< 8 := by
    apply BitVec.eq_of_getLsbD_eq; intro i
    simp only [BitVec.getLsbD_shiftLeft]
    by_cases h : i < 24
    · by_cases h8 : i < 8
      · simp [h, h8]
      · have hlt : i - 8 < 16 := by omega
        simp [h, h8, hlt]
    · have h8 : ¬ (i < 8) := by omega
      have hlt : ¬ (i - 8 < 16) := by omega
      have hsub : i - 8 - 16 = i - 24 := by omega
      by_cases h32 : i < 32
      · have h32' : i - 8 < 32 := by omega
        simp [h, h8, hlt, hsub, h32, h32']
      · simp [h, h8, hlt, hsub, h32]
  have hz2a : crc32ZeroByte (BitVec.ofNat 32 b2.toNat <<< 16) = BitVec.ofNat 32 b2.toNat <<< 8 := by
    rw [h16eq, crc32ZeroByte_shift8, ← h16eq, u8_shift16_shr8]
  have hz3a : crc32ZeroByte (BitVec.ofNat 32 b3.toNat <<< 24) = BitVec.ofNat 32 b3.toNat <<< 16 := by
    rw [h24eq, crc32ZeroByte_shift8, ← h24eq, u8_shift24_shr8]
  rw [hz1, hz2a, hz3a]
  have hz2b : crc32ZeroByte (BitVec.ofNat 32 b2.toNat <<< 8) = BitVec.ofNat 32 b2.toNat := by
    rw [crc32ZeroByte_shift8, u8_shift8_shr8]
  have h16eq3 : BitVec.ofNat 32 b3.toNat <<< 16 = (BitVec.ofNat 32 b3.toNat <<< 8) <<< 8 := by
    apply BitVec.eq_of_getLsbD_eq; intro i
    simp only [BitVec.getLsbD_shiftLeft]
    by_cases h : i < 16
    · by_cases h8 : i < 8
      · simp [h, h8]
      · have hlt : i - 8 < 8 := by omega
        simp [h, h8, hlt]
    · have h8 : ¬ (i < 8) := by omega
      have hlt : ¬ (i - 8 < 8) := by omega
      have hsub : i - 8 - 8 = i - 16 := by omega
      by_cases h32 : i < 32
      · have h32' : i - 8 < 32 := by omega
        simp [h, h8, hlt, hsub, h32, h32']
      · simp [h, h8, hlt, hsub, h32]
  have hz3b : crc32ZeroByte (BitVec.ofNat 32 b3.toNat <<< 16) = BitVec.ofNat 32 b3.toNat <<< 8 := by
    rw [h16eq3, crc32ZeroByte_shift8, ← h16eq3, u8_shift16_shr8]
  rw [hz2b, hz3b]
  have hz3c : crc32ZeroByte (BitVec.ofNat 32 b3.toNat <<< 8) = BitVec.ofNat 32 b3.toNat := by
    rw [crc32ZeroByte_shift8, u8_shift8_shr8]
  rw [hz3c]
  simp only [crc32RawFold, crc32RawByte]
  have hXor0 : 0#32 ^^^ BitVec.ofNat 32 b0.toNat = BitVec.ofNat 32 b0.toNat := by
    apply BitVec.eq_of_getLsbD_eq; intro i; simp
  rw [hXor0]
  simp only [crc32ZeroByte_xor]

private theorem list_split_header_12 (bs : List UInt8) (hHdr : 12 ≤ bs.length) :
    bs = bs.take 8 ++ [bs.getD 8 0, bs.getD 9 0, bs.getD 10 0, bs.getD 11 0] ++ bs.drop 12 := by
  apply List.ext_getElem?
  intro i
  have hTakeLen : (bs.take 8).length = 8 := by simp; omega
  have hPrefLen : (bs.take 8 ++ [bs.getD 8 0, bs.getD 9 0, bs.getD 10 0, bs.getD 11 0]).length = 12 := by
    simp [hTakeLen]
  by_cases h8 : i < 8
  · rw [List.getElem?_append_left (by omega)]
    rw [List.getElem?_append_left (by omega)]
    simp [h8]
  · by_cases h12 : i < 12
    · rw [List.getElem?_append_left (by omega)]
      rw [List.getElem?_append_right (by omega)]
      rw [hTakeLen]
      have hi_cases : i = 8 ∨ i = 9 ∨ i = 10 ∨ i = 11 := by omega
      rcases hi_cases with rfl | rfl | rfl | rfl
      · simp [List.getD_eq_getElem?_getD, List.getElem?_eq_getElem (by omega : 8 < bs.length)]
      · simp [List.getD_eq_getElem?_getD, List.getElem?_eq_getElem (by omega : 9 < bs.length)]
      · simp [List.getD_eq_getElem?_getD, List.getElem?_eq_getElem (by omega : 10 < bs.length)]
      · simp [List.getD_eq_getElem?_getD, List.getElem?_eq_getElem (by omega : 11 < bs.length)]
    · rw [List.getElem?_append_right (by omega)]
      rw [hPrefLen, List.getElem?_drop]
      have hSub : 12 + (i - 12) = i := by omega
      rw [hSub]

/-- Non-mutating algebraic cancellation of the 4-byte checksum header field at
    bytes `[8, 12)` (`engine/page/page.go:131-148` `CalculateChecksum`):
    for any byte slice `bs` with `12 ≤ bs.length` and `stored := LE32(bs[8..12))`,
    zeroing bytes `[8, 12)` before CRC-32/IEEE is bit-exact with hashing `bs`
    unmodified and XOR-cancelling `Z^(bs.length - 8)(stored)`. -/
theorem crc_cancel_header_field_exact (bs : List UInt8) (hHdr : 12 ≤ bs.length) :
    crc32IEEE (zeroPageChecksumField bs) =
    crc32IEEE bs ^^^ crc32RawShiftZeros (pageStoredChecksum bs) (bs.length - 8) := by
  have hSplit : bs = bs.take 8 ++ [bs.getD 8 0, bs.getD 9 0, bs.getD 10 0, bs.getD 11 0] ++ bs.drop 12 :=
    list_split_header_12 bs hHdr
  have hMin : min 4 (bs.length - 8) = 4 := by omega
  have hZero : zeroPageChecksumField bs = bs.take 8 ++ List.replicate 4 0 ++ bs.drop 12 := by
    unfold zeroPageChecksumField
    rw [hMin]
  unfold crc32IEEE crc32Update
  have hFoldSplit :
      crc32RawFold (0#32 ^^^ crcMask) bs =
      crc32RawFold (crc32RawFold (crc32RawFold (0#32 ^^^ crcMask) (bs.take 8))
        [bs.getD 8 0, bs.getD 9 0, bs.getD 10 0, bs.getD 11 0]) (bs.drop 12) := by
    conv => lhs; rw [hSplit]
    simp only [crc32RawFold_append]
  rw [hFoldSplit, hZero]
  simp only [crc32RawFold_append]
  generalize crc32RawFold (0#32 ^^^ crcMask) (bs.take 8) = r
  have hFour :
      crc32RawFold r [bs.getD 8 0, bs.getD 9 0, bs.getD 10 0, bs.getD 11 0] =
      crc32RawShiftZeros (pageStoredChecksum bs) 4 ^^^ crc32RawFold r (List.replicate 4 0) := by
    have hId : r = r ^^^ 0#32 := by apply BitVec.eq_of_getLsbD_eq; intro i; simp
    conv => lhs; rw [hId]
    rw [crc32RawFold_xor_shift, crc32RawFold_four_bytes, crc32RawFold_replicate_zero]
    have hLen4 : ([bs.getD 8 0, bs.getD 9 0, bs.getD 10 0, bs.getD 11 0] : List UInt8).length = 4 := rfl
    rw [hLen4]
    change crc32RawShiftZeros r 4 ^^^ crc32RawShiftZeros (pageStoredChecksum bs) 4 =
           crc32RawShiftZeros (pageStoredChecksum bs) 4 ^^^ crc32RawShiftZeros r 4
    apply BitVec.eq_of_getLsbD_eq; intro i; simp [Bool.xor_comm]
  rw [hFour, crc32RawFold_xor_shift, crc32RawShiftZeros_add]
  have hDropLen : 4 + (bs.drop 12).length = bs.length - 8 := by
    simp; omega
  rw [hDropLen]
  apply BitVec.eq_of_getLsbD_eq
  intro i
  simp [Bool.xor_comm, Bool.xor_left_comm]

/-- Corollary matching `engine/page/page.go:142-145`: cancelling the stored header
    field via `crc32Combine (pageStoredChecksum bs) 0#32 (bs.length - 8)` is
    bit-exact with `crc32IEEE (zeroPageChecksumField bs)`. -/
theorem crc_cancel_header_field_combine_exact (bs : List UInt8) (hHdr : 12 ≤ bs.length) :
    crc32IEEE (zeroPageChecksumField bs) =
    crc32IEEE bs ^^^ crc32Combine (pageStoredChecksum bs) 0#32 (bs.length - 8) := by
  rw [crc_cancel_header_field_exact bs hHdr]
  simp only [crc32Combine]
  have hXor0 : crc32RawShiftZeros (pageStoredChecksum bs) (bs.length - 8) ^^^ 0#32 =
      crc32RawShiftZeros (pageStoredChecksum bs) (bs.length - 8) := by
    apply BitVec.eq_of_getLsbD_eq; intro i; simp
  rw [hXor0]

private theorem pageStoredChecksum_append_left (pfx rest : List UInt8) (hHdr : 12 ≤ pfx.length) :
    pageStoredChecksum (pfx ++ rest) = pageStoredChecksum pfx := by
  unfold pageStoredChecksum
  have hGet : ∀ k, k < 12 → (pfx ++ rest).getD k 0 = pfx.getD k 0 := by
    intro k hk
    simp only [List.getD_eq_getElem?_getD,
               List.getElem?_eq_getElem (by omega : k < pfx.length),
               List.getElem?_eq_getElem (by simp; omega : k < (pfx ++ rest).length),
               List.getElem_append_left (by omega : k < pfx.length)]
  rw [hGet 8 (by omega), hGet 9 (by omega), hGet 10 (by omega), hGet 11 (by omega)]

/-- Deferred header-cancellation theorem matching `isFullPage == true` in
    `engine/page/page.go:162-175` (`CalculateChecksumWithZeroGap`):
    hashing unmodified `pfx`, advancing `gap` zero bytes via `crc32AppendZeros`,
    updating with `sfx`, and XOR-cancelling `crc32Combine stored 0 (pfx.length + gap + sfx.length - 8)`
    at the end is bit-exact with `crc32IEEE (zeroPageChecksumField (pfx ++ 0^gap ++ sfx))`. -/
theorem crc_page_zero_gap_cancel_deferred_exact (pfx sfx : List UInt8) (gap : Nat)
    (hHdr : 12 ≤ pfx.length) :
    crc32Update (crc32AppendZeros (crc32IEEE pfx) gap) sfx ^^^
      crc32Combine (pageStoredChecksum pfx) 0#32 (pfx.length + gap + sfx.length - 8) =
    crc32IEEE (zeroPageChecksumField (pfx ++ List.replicate gap 0 ++ sfx)) := by
  rw [← crc_zero_gap_split_exact pfx sfx gap]
  have hLen : (pfx ++ List.replicate gap 0 ++ sfx).length = pfx.length + gap + sfx.length := by
    simp; omega
  have hHdrFull : 12 ≤ (pfx ++ List.replicate gap 0 ++ sfx).length := by omega
  have hStored : pageStoredChecksum (pfx ++ List.replicate gap 0 ++ sfx) = pageStoredChecksum pfx := by
    rw [List.append_assoc]
    exact pageStoredChecksum_append_left pfx (List.replicate gap 0 ++ sfx) hHdr
  rw [← hStored, ← hLen]
  exact (crc_cancel_header_field_combine_exact (pfx ++ List.replicate gap 0 ++ sfx) hHdrFull).symm

/-- Eager header-cancellation theorem matching `isFullPage == false` in
    `engine/page/page.go:163-171` (`CalculateChecksumWithZeroGap`):
    hashing unmodified `pfx`, eagerly XOR-cancelling `crc32Combine stored 0 (pfx.length - 8)`,
    then advancing `gap` zero bytes and updating with `sfx` is bit-exact with
    `crc32IEEE (zeroPageChecksumField (pfx ++ 0^gap ++ sfx))`. -/
theorem crc_page_zero_gap_cancel_eager_exact (pfx sfx : List UInt8) (gap : Nat)
    (hHdr : 12 ≤ pfx.length) :
    crc32Update
      (crc32AppendZeros
        (crc32IEEE pfx ^^^ crc32Combine (pageStoredChecksum pfx) 0#32 (pfx.length - 8))
        gap)
      sfx =
    crc32IEEE (zeroPageChecksumField (pfx ++ List.replicate gap 0 ++ sfx)) := by
  rw [← crc_cancel_header_field_combine_exact pfx hHdr]
  exact (crc_page_zero_gap_checksum_exact pfx sfx gap hHdr).symm

/-! ## Proven O(log n) Binary GF(2) Matrix Exponentiation for 63-Bit Lengths -/

/-- Multiply a 32x32 GF(2) matrix `m` (stored as 32 basis image columns `m[i] = M(1 << i)`)
    by a 32-bit vector `v` over bits `0..k-1`. -/
def gf2MatTimesAux (m : Vector (BitVec 32) 32) (v : BitVec 32) : (k : Nat) → k ≤ 32 → BitVec 32
  | 0, _ => 0#32
  | k + 1, hk =>
    let prev := gf2MatTimesAux m v k (by omega)
    if v.getLsbD k then prev ^^^ m[k] else prev

/-- Multiply a 32x32 GF(2) matrix `m` by a 32-bit vector `v`. -/
def gf2MatTimes (m : Vector (BitVec 32) 32) (v : BitVec 32) : BitVec 32 :=
  gf2MatTimesAux m v 32 (Nat.le_refl 32)

/-- 32x32 GF(2) identity matrix. -/
def gf2IdMat : Vector (BitVec 32) 32 :=
  Vector.ofFn (fun i => 1#32 <<< i.val)

/-- Square a 32x32 GF(2) matrix (`M * M`). -/
def gf2MatSquare (m : Vector (BitVec 32) 32) : Vector (BitVec 32) 32 :=
  Vector.ofFn (fun i => gf2MatTimes m m[i])

/-- Multiply two 32x32 GF(2) matrices (`A * B`). -/
def gf2MatMul (a b : Vector (BitVec 32) 32) : Vector (BitVec 32) 32 :=
  Vector.ofFn (fun i => gf2MatTimes a b[i])

/-- Base 32x32 GF(2) matrix for advancing 1 zero byte (`Z^1`). -/
def crc32ZeroByteMat : Vector (BitVec 32) 32 :=
  Vector.ofFn (fun i => crc32ZeroByte (1#32 <<< i.val))

/-- Matrix for `Z^(2^k)` via repeated GF(2) matrix squaring. -/
def crc32ShiftPow2Mat : Nat → Vector (BitVec 32) 32
  | 0 => crc32ZeroByteMat
  | k + 1 => gf2MatSquare (crc32ShiftPow2Mat k)

/-- Fast O(log n) binary exponentiation of `Z^n(r)` using GF(2) matrix squaring. -/
def crc32RawShiftZerosFastLoop (acc : BitVec 32) (mat : Vector (BitVec 32) 32) (n : Nat) : BitVec 32 :=
  if h : n = 0 then
    acc
  else
    let acc' := if n % 2 == 1 then gf2MatTimes mat acc else acc
    crc32RawShiftZerosFastLoop acc' (gf2MatSquare mat) (n / 2)
termination_by n
decreasing_by omega

/-- Fast O(log n) evaluation of `crc32RawShiftZeros r n` for arbitrary `n : Nat`
    (including 63-bit lengths `n < 2^63`). -/
def crc32RawShiftZerosFast (r : BitVec 32) (n : Nat) : BitVec 32 :=
  crc32RawShiftZerosFastLoop r crc32ZeroByteMat n

/-- Fast O(log n) binary exponentiation returning all 32 basis images `[Z^n(1<<0), ..., Z^n(1<<31)]`. -/
def crc32ShiftBasisFastLoop (acc mat : Vector (BitVec 32) 32) (n : Nat) : Vector (BitVec 32) 32 :=
  if h : n = 0 then
    acc
  else
    let acc' := if n % 2 == 1 then gf2MatMul mat acc else acc
    crc32ShiftBasisFastLoop acc' (gf2MatSquare mat) (n / 2)
termination_by n
decreasing_by omega

/-- Compute the 32-element GF(2) shift basis `[Z^n(1<<0), ..., Z^n(1<<31)]` in O(log n). -/
def crc32ShiftBasisFast (n : Nat) : Vector (BitVec 32) 32 :=
  crc32ShiftBasisFastLoop gf2IdMat crc32ZeroByteMat n

private def lowBits (v : BitVec 32) : Nat → BitVec 32
  | 0 => 0#32
  | k + 1 => if v.getLsbD k then lowBits v k ^^^ (1#32 <<< k) else lowBits v k

private theorem lowBits_getLsbD (v : BitVec 32) (k i : Nat) :
    (lowBits v k).getLsbD i = (decide (i < k) && v.getLsbD i) := by
  induction k with
  | zero => simp [lowBits]
  | succ k ih =>
    unfold lowBits
    by_cases hvk : v.getLsbD k
    · simp only [hvk, ↓reduceIte, BitVec.getLsbD_xor, ih]
      by_cases hik : i = k
      · subst hik
        have hSelf : (1#32 <<< i).getLsbD i = decide (i < 32) := by
          simp only [BitVec.getLsbD_shiftLeft, Nat.lt_irrefl, decide_false, Bool.not_false,
                     Nat.sub_self]
          by_cases hi32 : i < 32 <;> simp [hi32]
        by_cases hi32 : i < 32
        · simp [hi32, hvk]
        · have hFalse : v.getLsbD i = false := BitVec.getLsbD_of_ge v i (by omega)
          simp [hSelf, hi32, hFalse]
      · have hOther : (1#32 <<< k).getLsbD i = false := by
          simp only [BitVec.getLsbD_shiftLeft]
          by_cases hlt : i < k
          · simp [hlt]
          · have hPos : i - k ≠ 0 := by omega
            have hBit : (1#32).getLsbD (i - k) = false := by
              simp only [BitVec.getLsbD_ofNat]
              have hPow : 1 < 2 ^ (i - k) := by
                calc 1 < 2 ^ 1 := by decide
                  _ ≤ 2 ^ (i - k) := Nat.pow_le_pow_right (by omega) (by omega)
              simp [nat_testBit_eq_false_of_lt hPow]
            simp [hBit]
        have hIff : (i < k + 1) ↔ (i < k) := by omega
        simp [hOther, hIff]
    · simp only [hvk, Bool.false_eq_true, ↓reduceIte, ih]
      by_cases hik : i = k
      · subst hik
        simp [hvk]
      · have hIff : (i < k + 1) ↔ (i < k) := by omega
        simp [hIff]

private theorem lowBits_32 (v : BitVec 32) : lowBits v 32 = v := by
  apply BitVec.eq_of_getLsbD_eq
  intro i
  rw [lowBits_getLsbD]
  by_cases hi : i < 32
  · simp [hi]
  · simp [hi, BitVec.getLsbD_of_ge v i (by omega)]

private theorem gf2MatTimesAux_eq_of_linear
    (f : BitVec 32 → BitVec 32)
    (hf0 : f 0#32 = 0#32)
    (hfXor : ∀ x y, f (x ^^^ y) = f x ^^^ f y)
    (m : Vector (BitVec 32) 32)
    (hm : ∀ i : Fin 32, m[i] = f (1#32 <<< i.val))
    (v : BitVec 32) (k : Nat) (hk : k ≤ 32) :
    gf2MatTimesAux m v k hk = f (lowBits v k) := by
  induction k with
  | zero => simp [gf2MatTimesAux, lowBits, hf0]
  | succ k ih =>
    simp only [gf2MatTimesAux, lowBits]
    specialize ih (by omega)
    by_cases hvk : v.getLsbD k
    · simp only [hvk, ↓reduceIte, ih, hfXor]
      have hCol : m[k] = f (1#32 <<< k) := hm ⟨k, hk⟩
      rw [hCol]
    · simp [hvk, ih]

private theorem gf2MatTimes_eq_of_linear
    (f : BitVec 32 → BitVec 32)
    (hf0 : f 0#32 = 0#32)
    (hfXor : ∀ x y, f (x ^^^ y) = f x ^^^ f y)
    (m : Vector (BitVec 32) 32)
    (hm : ∀ i : Fin 32, m[i] = f (1#32 <<< i.val))
    (v : BitVec 32) :
    gf2MatTimes m v = f v := by
  unfold gf2MatTimes
  rw [gf2MatTimesAux_eq_of_linear f hf0 hfXor m hm v 32 (Nat.le_refl 32), lowBits_32]

private theorem gf2MatSquare_represents_shift
    (m : Vector (BitVec 32) 32) (step : Nat)
    (hm : ∀ i : Fin 32, m[i] = crc32RawShiftZeros (1#32 <<< i.val) step) :
    ∀ i : Fin 32, (gf2MatSquare m)[i] = crc32RawShiftZeros (1#32 <<< i.val) (2 * step) := by
  intro i
  have hElem : (gf2MatSquare m)[i] = gf2MatTimes m m[i] := by
    simp [gf2MatSquare]
  rw [hElem]
  rw [gf2MatTimes_eq_of_linear (fun r => crc32RawShiftZeros r step)
        (crc32RawShiftZeros_zero step) (fun x y => crc32RawShiftZeros_xor x y step) m hm]
  rw [hm i, crc32RawShiftZeros_add]
  have h2 : step + step = 2 * step := by omega
  rw [h2]

private theorem gf2MatMul_represents_shift
    (a b : Vector (BitVec 32) 32) (sa sb : Nat)
    (ha : ∀ i : Fin 32, a[i] = crc32RawShiftZeros (1#32 <<< i.val) sa)
    (hb : ∀ i : Fin 32, b[i] = crc32RawShiftZeros (1#32 <<< i.val) sb) :
    ∀ i : Fin 32, (gf2MatMul a b)[i] = crc32RawShiftZeros (1#32 <<< i.val) (sb + sa) := by
  intro i
  have hElem : (gf2MatMul a b)[i] = gf2MatTimes a b[i] := by
    simp [gf2MatMul]
  rw [hElem]
  rw [gf2MatTimes_eq_of_linear (fun r => crc32RawShiftZeros r sa)
        (crc32RawShiftZeros_zero sa) (fun x y => crc32RawShiftZeros_xor x y sa) a ha]
  rw [hb i, crc32RawShiftZeros_add]

private theorem crc32ZeroByteMat_represents_1 :
    ∀ i : Fin 32, crc32ZeroByteMat[i] = crc32RawShiftZeros (1#32 <<< i.val) 1 := by
  intro i
  simp [crc32ZeroByteMat, crc32RawShiftZeros]

private theorem crc32ShiftPow2Mat_represents (k : Nat) :
    ∀ i : Fin 32, (crc32ShiftPow2Mat k)[i] = crc32RawShiftZeros (1#32 <<< i.val) (2 ^ k) := by
  induction k with
  | zero =>
    simpa [crc32ShiftPow2Mat] using crc32ZeroByteMat_represents_1
  | succ k ih =>
    have hEq : 2 * 2 ^ k = 2 ^ (k + 1) := by
      rw [Nat.pow_succ, Nat.mul_comm]
    simpa [crc32ShiftPow2Mat, hEq] using gf2MatSquare_represents_shift (crc32ShiftPow2Mat k) (2 ^ k) ih

/-- Repeated GF(2) matrix squaring `crc32ShiftPow2Mat k` computes `Z^(2^k)` bit-exactly
    for every exponent `k : Nat` (covering 63-bit lengths `n < 2^63` in O(log n)). -/
theorem crc_shift_pow2_step (k : Nat) (r : BitVec 32) :
    gf2MatTimes (crc32ShiftPow2Mat k) r = crc32RawShiftZeros r (2 ^ k) :=
  gf2MatTimes_eq_of_linear
    (fun x => crc32RawShiftZeros x (2 ^ k))
    (crc32RawShiftZeros_zero (2 ^ k))
    (fun x y => crc32RawShiftZeros_xor x y (2 ^ k))
    (crc32ShiftPow2Mat k)
    (crc32ShiftPow2Mat_represents k)
    r

private theorem crc32RawShiftZerosFastLoop_exact (n : Nat) :
    ∀ (acc : BitVec 32) (mat : Vector (BitVec 32) 32) (step : Nat),
      (∀ i : Fin 32, mat[i] = crc32RawShiftZeros (1#32 <<< i.val) step) →
      crc32RawShiftZerosFastLoop acc mat n = crc32RawShiftZeros acc (step * n) := by
  refine Nat.strongRecOn n ?_
  intro n ih acc mat step hMat
  unfold crc32RawShiftZerosFastLoop
  by_cases hn : n = 0
  · subst hn
    simp [crc32RawShiftZeros]
  · simp only [hn, ↓reduceDIte]
    have hLt : n / 2 < n := by omega
    have hSq := gf2MatSquare_represents_shift mat step hMat
    by_cases hOdd : n % 2 = 1
    · simp only [hOdd, beq_self_eq_true, ↓reduceIte]
      rw [ih (n / 2) hLt _ (gf2MatSquare mat) (2 * step) hSq]
      rw [gf2MatTimes_eq_of_linear (fun x => crc32RawShiftZeros x step)
            (crc32RawShiftZeros_zero step) (fun x y => crc32RawShiftZeros_xor x y step) mat hMat]
      rw [crc32RawShiftZeros_add]
      have hArith : step + 2 * step * (n / 2) = step * n := by
        have hDiv : 2 * (n / 2) + 1 = n := by omega
        calc step + 2 * step * (n / 2)
            = step * (2 * (n / 2) + 1) := by
              rw [Nat.mul_add, Nat.mul_one, Nat.add_comm, Nat.mul_left_comm, Nat.mul_assoc]
          _ = step * n := by rw [hDiv]
      rw [hArith]
    · have hBeq : (n % 2 == 1) = false := by
        cases hMod : n % 2 with
        | zero => rfl
        | succ m =>
          exfalso
          omega
      simp only [hBeq, Bool.false_eq_true, ↓reduceIte]
      rw [ih (n / 2) hLt acc (gf2MatSquare mat) (2 * step) hSq]
      have hArith : 2 * step * (n / 2) = step * n := by
        have hDiv : 2 * (n / 2) = n := by omega
        calc 2 * step * (n / 2)
            = step * (2 * (n / 2)) := by rw [Nat.mul_left_comm, Nat.mul_assoc]
          _ = step * n := by rw [hDiv]
      rw [hArith]

/-- Fast O(log n) binary matrix exponentiation `crc32RawShiftZerosFast` is bit-exact
    with `crc32RawShiftZeros` for all `r : BitVec 32` and `n : Nat`. -/
theorem crc_raw_shift_zeros_fast_exact (r : BitVec 32) (n : Nat) :
    crc32RawShiftZerosFast r n = crc32RawShiftZeros r n := by
  unfold crc32RawShiftZerosFast
  rw [crc32RawShiftZerosFastLoop_exact n r crc32ZeroByteMat 1 crc32ZeroByteMat_represents_1]
  simp

private theorem crc32ShiftBasisFastLoop_exact (n : Nat) :
    ∀ (acc mat : Vector (BitVec 32) 32) (a step : Nat),
      (∀ i : Fin 32, acc[i] = crc32RawShiftZeros (1#32 <<< i.val) a) →
      (∀ i : Fin 32, mat[i] = crc32RawShiftZeros (1#32 <<< i.val) step) →
      ∀ i : Fin 32, (crc32ShiftBasisFastLoop acc mat n)[i] = crc32RawShiftZeros (1#32 <<< i.val) (a + step * n) := by
  refine Nat.strongRecOn n ?_
  intro n ih acc mat a step hAcc hMat
  unfold crc32ShiftBasisFastLoop
  by_cases hn : n = 0
  · subst hn
    intro i
    simp [hAcc i]
  · simp only [hn, ↓reduceDIte]
    have hLt : n / 2 < n := by omega
    have hSq := gf2MatSquare_represents_shift mat step hMat
    by_cases hOdd : n % 2 = 1
    · simp only [hOdd, beq_self_eq_true, ↓reduceIte]
      have hMul := gf2MatMul_represents_shift mat acc step a hMat hAcc
      intro i
      rw [ih (n / 2) hLt (gf2MatMul mat acc) (gf2MatSquare mat) (a + step) (2 * step) hMul hSq i]
      have hArith : a + step + 2 * step * (n / 2) = a + step * n := by
        have hDiv : 2 * (n / 2) + 1 = n := by omega
        calc a + step + 2 * step * (n / 2)
            = a + (step + 2 * step * (n / 2)) := by omega
          _ = a + step * (2 * (n / 2) + 1) := by
              rw [Nat.mul_add, Nat.mul_one, Nat.add_comm step, Nat.mul_left_comm, Nat.mul_assoc]
          _ = a + step * n := by rw [hDiv]
      rw [hArith]
    · have hBeq : (n % 2 == 1) = false := by
        cases hMod : n % 2 with
        | zero => rfl
        | succ m =>
          exfalso
          omega
      simp only [hBeq, Bool.false_eq_true, ↓reduceIte]
      intro i
      rw [ih (n / 2) hLt acc (gf2MatSquare mat) a (2 * step) hAcc hSq i]
      have hArith : a + 2 * step * (n / 2) = a + step * n := by
        have hDiv : 2 * (n / 2) = n := by omega
        calc a + 2 * step * (n / 2)
            = a + step * (2 * (n / 2)) := by rw [Nat.mul_left_comm, Nat.mul_assoc]
          _ = a + step * n := by rw [hDiv]
      rw [hArith]

/-- `crc32ShiftBasisFast n` returns the exact 32 basis images `[Z^n(1<<0), ..., Z^n(1<<31)]`. -/
theorem crc_shift_basis_fast_exact (n : Nat) (i : Fin 32) :
    (crc32ShiftBasisFast n)[i] = crc32RawShiftZeros (1#32 <<< i.val) n := by
  unfold crc32ShiftBasisFast
  have hId : ∀ j : Fin 32, gf2IdMat[j] = crc32RawShiftZeros (1#32 <<< j.val) 0 := by
    intro j
    simp [gf2IdMat, crc32RawShiftZeros]
  rw [crc32ShiftBasisFastLoop_exact n gf2IdMat crc32ZeroByteMat 0 1 hId crc32ZeroByteMat_represents_1 i]
  simp

/-! ## Executable Lean Oracle Handler (`TreeDBProofs.CRC.handleOracle`) -/

private def hexNibble? (c : Char) : Option Nat :=
  if '0' ≤ c && c ≤ '9' then some (c.toNat - '0'.toNat)
  else if 'a' ≤ c && c ≤ 'f' then some (10 + c.toNat - 'a'.toNat)
  else if 'A' ≤ c && c ≤ 'F' then some (10 + c.toNat - 'A'.toNat)
  else none

private def decodeHexBytesAux : List Char → List UInt8 → Except String (List UInt8)
  | [], acc => .ok acc.reverse
  | [_], _ => .error "odd-length hex string"
  | c1 :: c2 :: rest, acc =>
    match hexNibble? c1, hexNibble? c2 with
    | some hi, some lo => decodeHexBytesAux rest (UInt8.ofNat (hi * 16 + lo) :: acc)
    | _, _ => .error "invalid hex character"

private def decodeHexBytes (s : String) : Except String (List UInt8) :=
  decodeHexBytesAux s.data []

private def getHexField (payload : OracleJSON.Json) (key : String) : Except String (List UInt8) := do
  match payload.getObjVal? key >>= OracleJSON.Json.getStr? with
  | none => throw s!"missing or non-string '{key}'"
  | some s => decodeHexBytes s

private def getBitVec32Field (payload : OracleJSON.Json) (key : String) : Except String (BitVec 32) := do
  match payload.getObjVal? key >>= OracleJSON.Json.getNat? with
  | none => throw s!"missing or non-nat '{key}'"
  | some n =>
    if n < 4294967296 then
      return BitVec.ofNat 32 n
    else
      throw s!"field '{key}' out of uint32 range"

private def getNatField (payload : OracleJSON.Json) (key : String) : Except String Nat := do
  match payload.getObjVal? key >>= OracleJSON.Json.getNat? with
  | none => throw s!"missing or non-nat '{key}'"
  | some n => return n

private def crcJson (c : BitVec 32) : OracleJSON.Json :=
  .obj [("crc", .num (Int.ofNat c.toNat))]

def CRC.handleOracle (op : String) (payload : OracleJSON.Json) : Except String OracleJSON.Json :=
  match op with
  | "ieee" => do
    let bs ← getHexField payload "data_hex"
    return crcJson (crc32IEEE bs)
  | "update" => do
    let c ← getBitVec32Field payload "crc"
    let bs ← getHexField payload "data_hex"
    return crcJson (crc32Update c bs)
  | "append_zeros" => do
    let c ← getBitVec32Field payload "crc"
    let n ← getNatField payload "n"
    let res := (crc32RawShiftZerosFast (c ^^^ crcMask) n) ^^^ crcMask
    return crcJson res
  | "combine" => do
    let crc1 ← getBitVec32Field payload "crc1"
    let crc2 ← getBitVec32Field payload "crc2"
    let len2 ← getNatField payload "len2"
    let res := (crc32RawShiftZerosFast crc1 len2) ^^^ crc2
    return crcJson res
  | "page_checksum" => do
    let bs ← getHexField payload "data_hex"
    if bs.length < 12 then
      throw s!"page_checksum requires at least 12 bytes, got {bs.length}"
    let stored := pageStoredChecksum bs
    let res := crc32IEEE bs ^^^ crc32RawShiftZerosFast stored (bs.length - 8)
    return crcJson res
  | "page_zero_gap" => do
    let pfx ← getHexField payload "prefix_hex"
    if pfx.length < 12 then
      throw s!"page_zero_gap requires prefix length >= 12, got {pfx.length}"
    let gap ← getNatField payload "gap"
    let sfx ← getHexField payload "suffix_hex"
    let stored := pageStoredChecksum pfx
    let c1 := crc32IEEE pfx ^^^ crc32RawShiftZerosFast stored (pfx.length - 8)
    let c2 := (crc32RawShiftZerosFast (c1 ^^^ crcMask) gap) ^^^ crcMask
    let c3 := crc32Update c2 sfx
    return crcJson c3
  | "shift_basis" => do
    let n ← getNatField payload "n"
    let mat := crc32ShiftBasisFast n
    let items : List OracleJSON.Json := mat.toList.map (fun v => .num (Int.ofNat v.toNat))
    return .obj [("basis", .arr items)]
  | _ => .error s!"unsupported crc op: {op}"

end TreeDBProofs

#print axioms TreeDBProofs.crc_append_zeros_additive
#print axioms TreeDBProofs.crc_append_zeros_exact
#print axioms TreeDBProofs.crc_zero_gap_split_exact
#print axioms TreeDBProofs.crc_page_zero_gap_checksum_exact
#print axioms TreeDBProofs.crc_combine_exact
#print axioms TreeDBProofs.crc_cancel_header_field_exact
#print axioms TreeDBProofs.crc_cancel_header_field_combine_exact
#print axioms TreeDBProofs.crc_page_zero_gap_cancel_deferred_exact
#print axioms TreeDBProofs.crc_page_zero_gap_cancel_eager_exact
#print axioms TreeDBProofs.crc_shift_pow2_step
#print axioms TreeDBProofs.crc_raw_shift_zeros_fast_exact
#print axioms TreeDBProofs.crc_shift_basis_fast_exact
