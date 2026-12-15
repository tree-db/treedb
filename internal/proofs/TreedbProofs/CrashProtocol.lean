/-
  TreeDB Integrated Crash-Recovery Protocol Proofs
  ================================================
  Formalizes the physical publication and crash-cut state machine composing
  V6 primary capsule selection (`TreedbProofs.CapsuleStoreID`) and Command WAL
  V2 replay (`TreedbProofs.CommandWAL`), aligned 1:1 with:
    - `internal/durabilitycut/durabilitycut.go` (`Point`)
    - `internal/powerlossoracle/scenario.go` (`Scenario.Validate`)
    - `internal/powerlossoracle/variant.go` (`VariantFamily`)
    - `internal/powerlossreopen/reopen.go` (`Stable`, `StableChild`)
-/

import TreedbProofs.CapsuleStoreID
import TreedbProofs.CommandWAL
import TreedbProofs.OracleJSON

namespace TreeDBProofs

/-! ## 1. Physical Publication Cut Points (`durabilitycut.Point`) -/

/-- 1:1 model of every `durabilitycut.Point` in `internal/durabilitycut/durabilitycut.go`. -/
inductive ProtocolStep where
  | afterLogicalMVCCStaging
  | beforeCOWAdmission
  | beforeCOWPreparation
  | afterCOWPreparation
  | afterCOWCanonicalPreparation
  | beforeCOWCutSwap
  | beforeDependencyAppend
  | afterDependencyAppend
  | beforeUserspaceFlush
  | afterUserspaceFlush
  | beforeDependencyFileSync
  | afterDependencyFileSync
  | afterCapturedWALRetirement
  | beforeNewFileDirectorySync
  | afterNewFileDirectorySync
  | beforeIndexDataSync
  | afterIndexDataSync
  | beforePublicationSealWrite
  | afterPublicationSealWrite
  | beforeMetaWrite
  | afterMetaWrite
  | beforeMetaSync
  | afterMetaSync
  | beforeAppliedLSNAdvance
  | afterAppliedLSNAdvance
  | beforeWALOrAssetUnlink
  | afterWALOrAssetUnlink
  | beforeDeletionDirectorySync
  | afterDeletionDirectorySync
  | beforeCOWAcceptedPairPressureWait
  deriving DecidableEq, Repr

def ProtocolStep.parse : String → Option ProtocolStep
  | "after-logical-mvcc-staging"              => some .afterLogicalMVCCStaging
  | "before-cow-admission"                    => some .beforeCOWAdmission
  | "before-cow-preparation"                  => some .beforeCOWPreparation
  | "after-cow-preparation"                   => some .afterCOWPreparation
  | "after-cow-canonical-preparation"         => some .afterCOWCanonicalPreparation
  | "before-cow-cut-swap"                     => some .beforeCOWCutSwap
  | "before-dependency-append"                => some .beforeDependencyAppend
  | "after-dependency-append"                 => some .afterDependencyAppend
  | "before-userspace-flush"                  => some .beforeUserspaceFlush
  | "after-userspace-flush"                   => some .afterUserspaceFlush
  | "before-dependency-file-sync"             => some .beforeDependencyFileSync
  | "after-dependency-file-sync"              => some .afterDependencyFileSync
  | "after-captured-wal-retirement"           => some .afterCapturedWALRetirement
  | "before-new-file-directory-sync"          => some .beforeNewFileDirectorySync
  | "after-new-file-directory-sync"           => some .afterNewFileDirectorySync
  | "before-index-data-sync"                  => some .beforeIndexDataSync
  | "after-index-data-sync"                   => some .afterIndexDataSync
  | "before-publication-seal-write"           => some .beforePublicationSealWrite
  | "after-publication-seal-write"            => some .afterPublicationSealWrite
  | "before-meta-write"                       => some .beforeMetaWrite
  | "after-meta-write"                        => some .afterMetaWrite
  | "before-meta-sync"                        => some .beforeMetaSync
  | "after-meta-sync"                         => some .afterMetaSync
  | "before-applied-lsn-advance"              => some .beforeAppliedLSNAdvance
  | "after-applied-lsn-advance"               => some .afterAppliedLSNAdvance
  | "before-wal-or-asset-unlink"              => some .beforeWALOrAssetUnlink
  | "after-wal-or-asset-unlink"               => some .afterWALOrAssetUnlink
  | "before-deletion-directory-sync"          => some .beforeDeletionDirectorySync
  | "after-deletion-directory-sync"           => some .afterDeletionDirectorySync
  | "before-cow-accepted-pair-pressure-wait"  => some .beforeCOWAcceptedPairPressureWait
  | _                                         => none

def ProtocolStep.toString : ProtocolStep → String
  | .afterLogicalMVCCStaging            => "after-logical-mvcc-staging"
  | .beforeCOWAdmission                 => "before-cow-admission"
  | .beforeCOWPreparation               => "before-cow-preparation"
  | .afterCOWPreparation                => "after-cow-preparation"
  | .afterCOWCanonicalPreparation       => "after-cow-canonical-preparation"
  | .beforeCOWCutSwap                   => "before-cow-cut-swap"
  | .beforeDependencyAppend             => "before-dependency-append"
  | .afterDependencyAppend              => "after-dependency-append"
  | .beforeUserspaceFlush               => "before-userspace-flush"
  | .afterUserspaceFlush                => "after-userspace-flush"
  | .beforeDependencyFileSync           => "before-dependency-file-sync"
  | .afterDependencyFileSync            => "after-dependency-file-sync"
  | .afterCapturedWALRetirement         => "after-captured-wal-retirement"
  | .beforeNewFileDirectorySync         => "before-new-file-directory-sync"
  | .afterNewFileDirectorySync          => "after-new-file-directory-sync"
  | .beforeIndexDataSync                => "before-index-data-sync"
  | .afterIndexDataSync                 => "after-index-data-sync"
  | .beforePublicationSealWrite         => "before-publication-seal-write"
  | .afterPublicationSealWrite          => "after-publication-seal-write"
  | .beforeMetaWrite                    => "before-meta-write"
  | .afterMetaWrite                     => "after-meta-write"
  | .beforeMetaSync                     => "before-meta-sync"
  | .afterMetaSync                      => "after-meta-sync"
  | .beforeAppliedLSNAdvance            => "before-applied-lsn-advance"
  | .afterAppliedLSNAdvance             => "after-applied-lsn-advance"
  | .beforeWALOrAssetUnlink             => "before-wal-or-asset-unlink"
  | .afterWALOrAssetUnlink              => "after-wal-or-asset-unlink"
  | .beforeDeletionDirectorySync        => "before-deletion-directory-sync"
  | .afterDeletionDirectorySync         => "after-deletion-directory-sync"
  | .beforeCOWAcceptedPairPressureWait  => "before-cow-accepted-pair-pressure-wait"

/-! ## 2. Crash Writeback Families (Dual Kebab/Snake Normalization) -/

/-- Legal partial-writeback families matching both kebab-case
    `powerlossoracle.VariantFamily` and snake-case `RunCase.WritebackVariant`. -/
inductive CrashWriteback where
  | syncedOnly
  | targetMetaOnly
  | oneMissingDependency
  | dataWithoutNamespace
  | namespaceWithoutData
  | fullWriteback
  | tornFormat
  | oldPageReuse
  deriving DecidableEq, Repr

/-- Explicit deterministic normalization table mapping BOTH kebab-case
    `powerlossoracle.VariantFamily` AND snake-case `RunCase.WritebackVariant`. -/
def CrashWriteback.normalize : String → Option CrashWriteback
  | "synced-only"                => some .syncedOnly
  | "stable_bytes_only"          => some .syncedOnly
  | "target-meta-only"           => some .targetMetaOnly
  | "target_metadata_alone"      => some .targetMetaOnly
  | "one-missing-dependency"     => some .oneMissingDependency
  | "all_but_one_dependency"     => some .oneMissingDependency
  | "data-without-namespace"     => some .dataWithoutNamespace
  | "data_without_required_name" => some .dataWithoutNamespace
  | "namespace-without-data"     => some .namespaceWithoutData
  | "name_without_required_data" => some .namespaceWithoutData
  | "full-writeback"             => some .fullWriteback
  | "all_dirty_bytes"            => some .fullWriteback
  | "torn-format"                => some .tornFormat
  | "bounded_format_tear"        => some .tornFormat
  | "old-page-reuse"             => some .oldPageReuse
  | "old_live_page_reuse"        => some .oldPageReuse
  | _                            => none

def CrashWriteback.canonicalName : CrashWriteback → String
  | .syncedOnly           => "synced-only"
  | .targetMetaOnly       => "target-meta-only"
  | .oneMissingDependency => "one-missing-dependency"
  | .dataWithoutNamespace => "data-without-namespace"
  | .namespaceWithoutData => "namespace-without-data"
  | .fullWriteback        => "full-writeback"
  | .tornFormat           => "torn-format"
  | .oldPageReuse         => "old-page-reuse"

/-! ## 3. Physical Disk State, Fence Ordering & Allowed Crash Outcomes -/

structure DiskState where
  stableResources   : List Nat
  volatileResources : List Nat
  slotA             : CapsuleSlot
  slotB             : CapsuleSlot
  durableAcks       : List Nat
  relaxedAcks       : List Nat
  livePagesByGen    : List (Nat × List Nat)
  reusedPages       : List Nat
  walFrames         : List WALFrame := []
  deriving DecidableEq, Repr

inductive CrashOutcome where
  | accepted (selectedSlot : CapsuleSlot) (replayed : List (Nat × Nat))
  | rejected (reason : String)
  deriving DecidableEq, Repr

/-- Per-round fence ordering predicate: whenever a publication round emits
    `beforeIndexDataSync` or `beforeDependencyFileSync`, the corresponding
    `afterIndexDataSync` / `afterDependencyFileSync` must precede
    `beforeMetaWrite` / `afterMetaWrite`. -/
def protocolWellOrderedLoop (indexSyncPending depSyncPending : Bool) : List ProtocolStep → Bool
  | [] => true
  | step :: rest =>
    match step with
    | .beforeIndexDataSync      => protocolWellOrderedLoop true depSyncPending rest
    | .afterIndexDataSync       => protocolWellOrderedLoop false depSyncPending rest
    | .beforeDependencyFileSync => protocolWellOrderedLoop indexSyncPending true rest
    | .afterDependencyFileSync  => protocolWellOrderedLoop indexSyncPending false rest
    | .beforeMetaWrite          =>
      if indexSyncPending || depSyncPending then false
      else protocolWellOrderedLoop false false rest
    | .afterMetaWrite           =>
      if indexSyncPending || depSyncPending then false
      else protocolWellOrderedLoop false false rest
    | _                         => protocolWellOrderedLoop indexSyncPending depSyncPending rest

def ProtocolWellOrdered (steps : List ProtocolStep) : Bool :=
  protocolWellOrderedLoop false false steps

/-- Returns `true` if `page` is live in any recoverable generation (`slotA` or
    `slotB` when valid). -/
def isProtectedLivePage (st : DiskState) (page : Nat) : Bool :=
  st.livePagesByGen.any fun entry =>
    let gen := entry.1
    let pages := entry.2
    let recoverable :=
      (st.slotA.valid && st.slotA.commitSeq == gen) ||
      (st.slotB.valid && st.slotB.commitSeq == gen)
    recoverable && pages.contains page

def hasPageReuseViolation (st : DiskState) : Bool :=
  st.reusedPages.any (isProtectedLivePage st)

def verifyProtocolSafety (steps : List ProtocolStep) (st : DiskState) : Bool :=
  ProtocolWellOrdered steps && !hasPageReuseViolation st

/-- A candidate primary capsule slot is dependency-complete under `wb` iff it is
    valid and its generation's resource closure is present in `stableResources`
    (or in `volatileResources` when `wb == .fullWriteback`), or `commitSeq == 0`. -/
def slotResourcesAvailable (st : DiskState) (wb : CrashWriteback) (slot : CapsuleSlot) : Bool :=
  slot.valid &&
    (slot.commitSeq == 0 ||
     st.stableResources.contains slot.commitSeq ||
     (wb == .fullWriteback && st.volatileResources.contains slot.commitSeq))

def filterSlotForWriteback (st : DiskState) (wb : CrashWriteback) (slot : CapsuleSlot) : CapsuleSlot :=
  { slot with valid := slotResourcesAvailable st wb slot }

/-- Compose `selectCapsule` (`CapsuleStoreID`) and `classifyV2Frames`
    (`CommandWAL`) into a single crash-recovery outcome. -/
def evalCapsuleAndWAL (slotA slotB : CapsuleSlot) (frames : List WALFrame) : CrashOutcome :=
  match selectCapsule slotA slotB with
  | none => .rejected "no valid primary capsule"
  | some chosen =>
    match classifyV2Frames chosen.durableSeq frames with
    | .error err => .rejected err
    | .ok replayed => .accepted chosen replayed

/-- Legal crash-recovery outcomes for `(st, wb)` composing V6 capsule selection
    and Command WAL V2 replay. -/
def allowedCrashOutcomes (st : DiskState) (wb : CrashWriteback) : List CrashOutcome :=
  let a := filterSlotForWriteback st wb st.slotA
  let b := filterSlotForWriteback st wb st.slotB
  match wb with
  | .syncedOnly | .fullWriteback =>
    [evalCapsuleAndWAL a b st.walFrames]
  | .tornFormat =>
    [evalCapsuleAndWAL { a with valid := false } b st.walFrames,
     evalCapsuleAndWAL a { b with valid := false } st.walFrames,
     evalCapsuleAndWAL a b st.walFrames]
  | .targetMetaOnly | .oneMissingDependency | .dataWithoutNamespace | .namespaceWithoutData =>
    [evalCapsuleAndWAL a b st.walFrames,
     .rejected "incomplete-dependency-closure"]
  | .oldPageReuse =>
    if hasPageReuseViolation st then
      [.rejected "recoverable-page-reused", evalCapsuleAndWAL a b st.walFrames]
    else
      [evalCapsuleAndWAL a b st.walFrames]

/-! ## 4. End-to-End Crash-Protocol Safety Theorems -/

private theorem durableFrontier_has_witness (xs : List WALFrame) :
    durableFrontier xs = 0 ∨
    ∃ f, f ∈ xs ∧ ((!f.incomplete && f.durable) = true) ∧ f.lsn = durableFrontier xs := by
  induction xs with
  | nil => exact Or.inl rfl
  | cons x xs ih =>
    unfold durableFrontier
    cases hXD : (!x.incomplete && x.durable) with
    | false =>
      simp only [Bool.false_eq_true, ↓reduceIte]
      rcases ih with h0 | ⟨f, hf, hFD, hEq⟩
      · exact Or.inl h0
      · exact Or.inr ⟨f, List.mem_cons_of_mem _ hf, hFD, hEq⟩
    | true =>
      simp only [↓reduceIte]
      by_cases hCmp : x.lsn ≥ durableFrontier xs
      · rw [Nat.max_eq_left hCmp]
        exact Or.inr ⟨x, List.mem_cons_self .., hXD, rfl⟩
      · rw [Nat.max_eq_right (Nat.le_of_lt (Nat.not_le.mp hCmp))]
        rcases ih with h0 | ⟨f, hf, hFD, hEq⟩
        · exact Or.inl h0
        · exact Or.inr ⟨f, List.mem_cons_of_mem _ hf, hFD, hEq⟩

private theorem classifyV2Loop_covers_durable_horizon
    (applied frontier : Nat) (xs : List WALFrame) :
    ∀ (expected : Nat) (prevLSN : Option Nat) (replayed : List (Nat × Nat)),
      applied < expected →
      classifyV2Loop applied frontier expected prevLSN false xs = .ok replayed →
      (∃ f, f ∈ xs ∧ ((!f.incomplete && f.durable) = true) ∧ f.lsn = frontier) →
      ∀ seq, expected ≤ seq → seq ≤ frontier → ∃ h, (seq, h) ∈ replayed := by
  induction xs with
  | nil =>
    intro _ _ _ _ _ ⟨_, hMem, _⟩
    cases hMem
  | cons p ps ih =>
    intro expected prevLSN replayed hAppExp hOk hWit seq hExpSeq hSeqFr
    unfold classifyV2Loop at hOk
    by_cases hPApp : p.lsn ≤ applied
    · simp only [hPApp, ↓reduceIte] at hOk
      have hWitPs : ∃ f, f ∈ ps ∧ ((!f.incomplete && f.durable) = true) ∧ f.lsn = frontier := by
        rcases hWit with ⟨f, hf, hFD, hEq⟩
        rcases List.mem_cons.mp hf with rfl | hInPs
        · omega
        · exact ⟨f, hInPs, hFD, hEq⟩
      exact ih expected prevLSN replayed hAppExp hOk hWitPs seq hExpSeq hSeqFr
    · simp only [hPApp, ↓reduceIte] at hOk
      have hExpLeFr : expected ≤ frontier := Nat.le_trans hExpSeq hSeqFr
      have hAtOrBelow : (decide (p.lsn ≤ frontier) || decide (expected ≤ frontier)) = true := by
        simp [hExpLeFr]
      cases hInc : p.incomplete with
      | true =>
        simp [hInc, hAtOrBelow] at hOk
      | false =>
        simp only [hInc, Bool.false_and, Bool.false_eq_true, ↓reduceIte] at hOk
        cases hDup : ((prevLSN == some p.lsn) || decide (p.lsn < expected)) with
        | true =>
          simp [hDup, hAtOrBelow] at hOk
        | false =>
          cases hContig : (p.lsn == expected) with
          | false =>
            simp [hDup, hContig, hAtOrBelow] at hOk
          | true =>
            have hPEq : p.lsn = expected := beq_iff_eq.mp hContig
            have hPLeFr : p.lsn ≤ frontier := hPEq ▸ hExpLeFr
            cases hMiss : p.missingDeps with
            | true =>
              simp [hDup, hContig, hMiss, hPLeFr] at hOk
            | false =>
              simp only [hDup, hContig, hMiss, Bool.not_true, Bool.or_false,
                         Bool.false_and, Bool.false_eq_true, ↓reduceIte] at hOk
              cases hRec : classifyV2Loop applied frontier (p.lsn + 1) (some p.lsn) false ps with
              | error e =>
                simp [hRec] at hOk
              | ok tail =>
                simp only [hRec, Except.ok.injEq] at hOk
                subst hOk
                by_cases hSeqEq : seq = expected
                · subst hSeqEq
                  refine ⟨p.payloadHash, ?_⟩
                  rw [hPEq]
                  exact List.mem_cons_self ..
                · have hNextLe : p.lsn + 1 ≤ seq := by omega
                  have hWitPs : ∃ f, f ∈ ps ∧ ((!f.incomplete && f.durable) = true) ∧ f.lsn = frontier := by
                    rcases hWit with ⟨f, hf, hFD, hEq⟩
                    rcases List.mem_cons.mp hf with rfl | hInPs
                    · omega
                    · exact ⟨f, hInPs, hFD, hEq⟩
                  obtain ⟨h, hMem⟩ := ih (p.lsn + 1) (some p.lsn) tail (by omega) hRec hWitPs seq hNextLe hSeqFr
                  exact ⟨h, List.mem_cons_of_mem _ hMem⟩

private theorem classifyV2Frames_covers_durable_frontier
    (applied : Nat) (frames : List WALFrame) (replayed : List (Nat × Nat))
    (hOk : classifyV2Frames applied frames = .ok replayed)
    (seq : Nat) (hAbove : applied < seq)
    (hBelow : seq ≤ durableFrontier (sortWALFramesByLSN frames)) :
    ∃ h, (seq, h) ∈ replayed := by
  unfold classifyV2Frames at hOk
  dsimp only at hOk
  rcases durableFrontier_has_witness (sortWALFramesByLSN frames) with hZero | hWit
  · omega
  · exact classifyV2Loop_covers_durable_horizon applied
      (durableFrontier (sortWALFramesByLSN frames))
      (sortWALFramesByLSN frames) (applied + 1) none replayed
      (Nat.lt_succ_self applied) hOk hWit seq hAbove hBelow

private theorem evalCapsuleAndWAL_accepted_spec
    (slotA slotB : CapsuleSlot) (frames : List WALFrame)
    (chosen : CapsuleSlot) (replayed : List (Nat × Nat))
    (hAcc : evalCapsuleAndWAL slotA slotB frames = .accepted chosen replayed) :
    selectCapsule slotA slotB = some chosen ∧
    classifyV2Frames chosen.durableSeq frames = .ok replayed := by
  unfold evalCapsuleAndWAL at hAcc
  cases hSel : selectCapsule slotA slotB with
  | none => simp [hSel] at hAcc
  | some c =>
    simp only [hSel] at hAcc
    cases hCls : classifyV2Frames c.durableSeq frames with
    | error e => simp [hCls] at hAcc
    | ok r =>
      simp only [hCls, CrashOutcome.accepted.injEq] at hAcc
      rcases hAcc with ⟨rfl, rfl⟩
      exact ⟨rfl, hCls⟩

private theorem allowedCrashOutcomes_accepted_origin
    (st : DiskState) (wb : CrashWriteback)
    (chosen : CapsuleSlot) (replayed : List (Nat × Nat))
    (hMem : CrashOutcome.accepted chosen replayed ∈ allowedCrashOutcomes st wb) :
    ∃ (a b : CapsuleSlot),
      (a = filterSlotForWriteback st wb st.slotA ∨ a = { filterSlotForWriteback st wb st.slotA with valid := false }) ∧
      (b = filterSlotForWriteback st wb st.slotB ∨ b = { filterSlotForWriteback st wb st.slotB with valid := false }) ∧
      evalCapsuleAndWAL a b st.walFrames = .accepted chosen replayed := by
  unfold allowedCrashOutcomes at hMem
  cases wb <;> dsimp only at hMem
  · simp only [List.mem_singleton] at hMem
    exact ⟨_, _, Or.inl rfl, Or.inl rfl, hMem.symm⟩
  · simp only [List.mem_cons, List.not_mem_nil, or_false] at hMem
    rcases hMem with h1 | h2
    · exact ⟨_, _, Or.inl rfl, Or.inl rfl, h1.symm⟩
    · cases h2
  · simp only [List.mem_cons, List.not_mem_nil, or_false] at hMem
    rcases hMem with h1 | h2
    · exact ⟨_, _, Or.inl rfl, Or.inl rfl, h1.symm⟩
    · cases h2
  · simp only [List.mem_cons, List.not_mem_nil, or_false] at hMem
    rcases hMem with h1 | h2
    · exact ⟨_, _, Or.inl rfl, Or.inl rfl, h1.symm⟩
    · cases h2
  · simp only [List.mem_cons, List.not_mem_nil, or_false] at hMem
    rcases hMem with h1 | h2
    · exact ⟨_, _, Or.inl rfl, Or.inl rfl, h1.symm⟩
    · cases h2
  · simp only [List.mem_singleton] at hMem
    exact ⟨_, _, Or.inl rfl, Or.inl rfl, hMem.symm⟩
  · simp only [List.mem_cons, List.not_mem_nil, or_false] at hMem
    rcases hMem with h1 | h2 | h3
    · exact ⟨_, _, Or.inr rfl, Or.inl rfl, h1.symm⟩
    · exact ⟨_, _, Or.inl rfl, Or.inr rfl, h2.symm⟩
    · exact ⟨_, _, Or.inl rfl, Or.inl rfl, h3.symm⟩
  · cases hReuse : hasPageReuseViolation st
    · simp only [hReuse, Bool.false_eq_true, ↓reduceIte, List.mem_singleton] at hMem
      exact ⟨_, _, Or.inl rfl, Or.inl rfl, hMem.symm⟩
    · simp only [hReuse, ↓reduceIte, List.mem_cons, List.not_mem_nil, or_false] at hMem
      rcases hMem with h1 | h2
      · cases h1
      · exact ⟨_, _, Or.inl rfl, Or.inl rfl, h2.symm⟩

/-- Theorem 1 (End-to-End Durable Ack Preservation):
    For any accepted crash-recovery outcome in `allowedCrashOutcomes st wb`,
    every durable acknowledgement covered either by the selected capsule's
    `durableSeq` or by the durable WAL frontier is guaranteed to be preserved
    (either at/below `chosen.durableSeq` or replayed in `replayed`). -/
theorem crash_cut_preserves_durable_acks
    (st : DiskState) (wb : CrashWriteback)
    (chosen : CapsuleSlot) (replayed : List (Nat × Nat))
    (hAcc : CrashOutcome.accepted chosen replayed ∈ allowedCrashOutcomes st wb)
    (hCovered : ∀ seq ∈ st.durableAcks,
      seq ≤ chosen.durableSeq ∨ seq ≤ durableFrontier (sortWALFramesByLSN st.walFrames)) :
    ∀ seq ∈ st.durableAcks,
      seq ≤ chosen.durableSeq ∨ ∃ h, (seq, h) ∈ replayed := by
  obtain ⟨a, b, _, _, hEval⟩ := allowedCrashOutcomes_accepted_origin st wb chosen replayed hAcc
  obtain ⟨_, hWAL⟩ := evalCapsuleAndWAL_accepted_spec a b st.walFrames chosen replayed hEval
  intro seq hSeq
  by_cases hLe : seq ≤ chosen.durableSeq
  · exact Or.inl hLe
  · have hGt : chosen.durableSeq < seq := Nat.not_le.mp hLe
    rcases hCovered seq hSeq with hLe2 | hFr
    · exact Or.inl hLe2
    · exact Or.inr (classifyV2Frames_covers_durable_frontier chosen.durableSeq st.walFrames replayed hWAL seq hGt hFr)

private theorem selectCapsule_mem_valid
    (a b chosen : CapsuleSlot)
    (hSel : selectCapsule a b = some chosen) :
    (chosen = a ∧ a.valid = true) ∨ (chosen = b ∧ b.valid = true) := by
  unfold selectCapsule at hSel
  cases hA : a.valid <;> cases hB : b.valid
  · simp [hA, hB] at hSel
  · simp only [hA, hB, Option.some.injEq] at hSel
    exact Or.inr ⟨hSel.symm, rfl⟩
  · simp only [hA, hB, Option.some.injEq] at hSel
    exact Or.inl ⟨hSel.symm, rfl⟩
  · simp only [hA, hB] at hSel
    split at hSel
    · cases hSel
    · split at hSel
      · exact Or.inl ⟨(Option.some.inj hSel).symm, rfl⟩
      · exact Or.inr ⟨(Option.some.inj hSel).symm, rfl⟩

/-- Theorem 2 (No Incomplete Generation Selection):
    Every accepted crash outcome in `allowedCrashOutcomes st wb` selects a capsule
    slot whose dependency closure is complete under `wb` (`slotResourcesAvailable
    st wb chosen = true`). Incomplete generations are never selected. -/
theorem crash_cut_never_selects_incomplete_generation
    (st : DiskState) (wb : CrashWriteback)
    (chosen : CapsuleSlot) (replayed : List (Nat × Nat))
    (hAcc : CrashOutcome.accepted chosen replayed ∈ allowedCrashOutcomes st wb) :
    slotResourcesAvailable st wb chosen = true := by
  obtain ⟨a, b, hAOpt, hBOpt, hEval⟩ := allowedCrashOutcomes_accepted_origin st wb chosen replayed hAcc
  obtain ⟨hSel, _⟩ := evalCapsuleAndWAL_accepted_spec a b st.walFrames chosen replayed hEval
  rcases selectCapsule_mem_valid a b chosen hSel with ⟨rfl, hValid⟩ | ⟨rfl, hValid⟩
  · rcases hAOpt with rfl | rfl
    · unfold filterSlotForWriteback at hValid
      dsimp only at hValid
      have hRes := (Bool.and_eq_true _ _).mp hValid
      unfold slotResourcesAvailable filterSlotForWriteback
      simp only [hValid, Bool.true_and]
      exact hRes.2
    · simp at hValid
  · rcases hBOpt with rfl | rfl
    · unfold filterSlotForWriteback at hValid
      dsimp only at hValid
      have hRes := (Bool.and_eq_true _ _).mp hValid
      unfold slotResourcesAvailable filterSlotForWriteback
      simp only [hValid, Bool.true_and]
      exact hRes.2
    · simp at hValid

private theorem classifyV2Loop_discarding_nil
    (applied frontier : Nat) (xs : List WALFrame) :
    ∀ (expected : Nat) (prevLSN : Option Nat) (replayed : List (Nat × Nat)),
      classifyV2Loop applied frontier expected prevLSN true xs = .ok replayed →
      replayed = [] := by
  induction xs with
  | nil =>
    intro _ _ replayed hOk
    unfold classifyV2Loop at hOk
    exact (Except.ok.inj hOk).symm
  | cons p ps ih =>
    intro expected prevLSN replayed hOk
    unfold classifyV2Loop at hOk
    by_cases hPApp : p.lsn ≤ applied
    · simp only [hPApp, ↓reduceIte] at hOk
      exact ih expected prevLSN replayed hOk
    · simp only [hPApp, ↓reduceIte] at hOk
      split at hOk
      · cases hOk
      · split at hOk
        · cases hOk
        · split at hOk
          · cases hOk
          · simp only [Bool.true_or, ↓reduceIte] at hOk
            exact ih expected (some p.lsn) replayed hOk

private theorem classifyV2Loop_replayed_contiguous
    (applied frontier : Nat) (xs : List WALFrame) :
    ∀ (expected : Nat) (prevLSN : Option Nat) (discarding : Bool) (replayed : List (Nat × Nat)),
      classifyV2Loop applied frontier expected prevLSN discarding xs = .ok replayed →
      (∀ pair ∈ replayed, expected ≤ pair.1 ∧ pair.1 < expected + replayed.length) ∧
      (∀ seq, expected ≤ seq → seq < expected + replayed.length → ∃ h, (seq, h) ∈ replayed) := by
  induction xs with
  | nil =>
    intro expected _ _ replayed hOk
    unfold classifyV2Loop at hOk
    have hNil : replayed = [] := (Except.ok.inj hOk).symm
    subst hNil
    exact ⟨(fun _ h => by cases h), (fun _ h1 h2 => by simp at h2; omega)⟩
  | cons p ps ih =>
    intro expected prevLSN discarding replayed hOk
    cases discarding with
    | true =>
      have hNil := classifyV2Loop_discarding_nil applied frontier (p :: ps) expected prevLSN replayed hOk
      subst hNil
      exact ⟨(fun _ h => by cases h), (fun _ h1 h2 => by simp at h2; omega)⟩
    | false =>
      unfold classifyV2Loop at hOk
      by_cases hPApp : p.lsn ≤ applied
      · simp only [hPApp, ↓reduceIte] at hOk
        exact ih expected prevLSN false replayed hOk
      · simp only [hPApp, ↓reduceIte] at hOk
        split at hOk
        · cases hOk
        · split at hOk
          · cases hOk
          · split at hOk
            · cases hOk
            · split at hOk
              · have hNil := classifyV2Loop_discarding_nil applied frontier ps expected (some p.lsn) replayed hOk
                subst hNil
                exact ⟨(fun _ h => by cases h), (fun _ h1 h2 => by simp at h2; omega)⟩
              · rename_i _ _ _ hNotDisc
                have hNotDiscF : ((((false || p.incomplete) || ((prevLSN == some p.lsn) || decide (p.lsn < expected))) || !(p.lsn == expected)) || p.missingDeps) = false :=
                  Bool.eq_false_iff.mpr hNotDisc
                have hPEq : p.lsn = expected := by
                  have hC : (p.lsn == expected) = true := by
                    cases hB : (p.lsn == expected)
                    · simp [hB] at hNotDiscF
                    · rfl
                  exact beq_iff_eq.mp hC
                cases hRec : classifyV2Loop applied frontier (p.lsn + 1) (some p.lsn) false ps with
                | error e => simp [hRec] at hOk
                | ok tail =>
                  simp only [hRec, Except.ok.injEq] at hOk
                  subst hOk
                  obtain ⟨hBounds, hCov⟩ := ih (p.lsn + 1) (some p.lsn) false tail hRec
                  constructor
                  · intro pair hMem
                    rcases List.mem_cons.mp hMem with rfl | hInTail
                    · simp [hPEq]
                    · have hb := hBounds pair hInTail
                      simp only [List.length_cons]
                      omega
                  · intro seq hGe hLt
                    by_cases hEq : seq = expected
                    · subst hEq
                      exact ⟨p.payloadHash, hPEq ▸ List.mem_cons_self ..⟩
                    · simp only [List.length_cons] at hLt
                      obtain ⟨h, hMem⟩ := hCov seq (by omega) (by omega)
                      exact ⟨h, List.mem_cons_of_mem _ hMem⟩

/-- Theorem 3 (Relaxed Loss Is Strictly Suffix-Only):
    For any accepted crash outcome in `allowedCrashOutcomes st wb` and any two
    sequences `a < b` strictly above `chosen.durableSeq`, if `b` is recovered in
    `replayed`, then `a` MUST also be recovered in `replayed`. Relaxed crash
    loss can only drop a trailing suffix and can never create a non-suffix hole. -/
theorem crash_cut_relaxed_loss_is_suffix_only
    (st : DiskState) (wb : CrashWriteback)
    (chosen : CapsuleSlot) (replayed : List (Nat × Nat))
    (hAcc : CrashOutcome.accepted chosen replayed ∈ allowedCrashOutcomes st wb)
    (a b : Nat) (hAbove : chosen.durableSeq < a) (hLt : a < b)
    (hRecB : ∃ hb, (b, hb) ∈ replayed) :
    ∃ ha, (a, ha) ∈ replayed := by
  obtain ⟨slotA, slotB, _, _, hEval⟩ := allowedCrashOutcomes_accepted_origin st wb chosen replayed hAcc
  obtain ⟨_, hWAL⟩ := evalCapsuleAndWAL_accepted_spec slotA slotB st.walFrames chosen replayed hEval
  unfold classifyV2Frames at hWAL
  dsimp only at hWAL
  obtain ⟨hBounds, hCov⟩ := classifyV2Loop_replayed_contiguous chosen.durableSeq
    (durableFrontier (sortWALFramesByLSN st.walFrames))
    (sortWALFramesByLSN st.walFrames)
    (chosen.durableSeq + 1) none false replayed hWAL
  obtain ⟨hb, hMemB⟩ := hRecB
  have hBnd := hBounds (b, hb) hMemB
  exact hCov a (by omega) (by omega)

/-- Theorem 4 (Fail-Closed Rejection of Early Meta Write or Page Reuse Violation):
    If a publication round violates `ProtocolWellOrdered` (e.g., meta write
    before index/dependency sync completes) OR `DiskState` exhibits a
    recoverable live-page reuse violation (`hasPageReuseViolation st = true`),
    then `verifyProtocolSafety steps st` fails closed (`false`). -/
theorem crash_protocol_rejects_early_meta_or_reuse_violation
    (steps : List ProtocolStep) (st : DiskState)
    (hViol : ProtocolWellOrdered steps = false ∨ hasPageReuseViolation st = true) :
    verifyProtocolSafety steps st = false := by
  unfold verifyProtocolSafety
  rcases hViol with hOrder | hReuse
  · simp [hOrder]
  · simp [hReuse]

/-! ## 5. Executable Scenario Validator (Parity with `powerlossoracle.Scenario.Validate`) -/

private structure ScenarioResource where
  kind   : String
  id     : String
  stable : Bool
  live   : Bool
  deriving DecidableEq, Repr

private structure ScenarioGeneration where
  sequence    : Nat
  recoverable : Bool
  resources   : List ScenarioResource
  appliedLSN  : Nat
  livePages   : List Nat
  deriving DecidableEq, Repr

private structure ScenarioAck where
  sequence : Nat
  durable  : Bool
  deriving DecidableEq, Repr

private structure ScenarioCommandFrame where
  lsn           : Nat
  checksumValid : Bool
  dependencies  : List ScenarioResource
  applied       : Bool
  deriving DecidableEq, Repr

private structure ScenarioModel where
  name                      : String
  cut                       : String
  generations               : List ScenarioGeneration
  acknowledged              : List ScenarioAck
  recoveredAcknowledgements : List Nat
  latestSealedSequence      : Nat
  selectedSequence          : Nat
  openedSequence            : Nat
  openedAppliedLSN          : Nat
  expectedKVByPrefix        : List (String × List (String × String))
  observedKVByPrefix        : List (String × List (String × String))
  commandFrames             : List ScenarioCommandFrame
  reusedPages               : List Nat
  removedResources          : List ScenarioResource
  reopenAttempted           : Bool
  reopenRejected            : Bool
  deriving Repr

private def requiredRootResourceKinds : List String :=
  ["index", "freelist", "value-log", "outer-leaf", "auxiliary",
   "directory-entry", "publication-seal", "command-wal"]

private def allResourcesPresent (rs : List ScenarioResource) : Bool :=
  rs.all fun r => r.stable && r.live

private def scenarioGenerationComplete (g : ScenarioGeneration) : Bool :=
  allResourcesPresent g.resources &&
  requiredRootResourceKinds.all fun kind =>
    g.resources.any fun r => r.kind == kind && r.stable && r.live

private def newestRecoverableGen (s : ScenarioModel) : Option ScenarioGeneration :=
  s.generations.foldl (fun acc g =>
    if g.recoverable && g.sequence ≤ s.latestSealedSequence && scenarioGenerationComplete g then
      match acc with
      | none => some g
      | some cur => if g.sequence > cur.sequence then some g else some cur
    else acc) none

private def selectedGen (s : ScenarioModel) : Option ScenarioGeneration :=
  s.generations.find? fun g => g.sequence == s.selectedSequence

private def insertByKey {α : Type} (key : α → Nat) (x : α) : List α → List α
  | [] => [x]
  | y :: ys => if key x ≤ key y then x :: y :: ys else y :: insertByKey key x ys

private def sortByNatKey {α : Type} (key : α → Nat) : List α → List α
  | [] => []
  | x :: xs => insertByKey key x (sortByNatKey key xs)

private def lookupKV (entries : List (String × String)) (k : String) : Option String :=
  (entries.find? (fun p => p.1 == k)).map Prod.snd

private def kvPrefixMatches (expected observed : List (String × String)) : Bool :=
  expected.all (fun p => lookupKV observed p.1 == some p.2) &&
  observed.all (fun p => (lookupKV expected p.1).isSome)

private def checkKVPrefixes (expected observed : List (String × List (String × String))) : Bool :=
  expected.all fun p =>
    match observed.find? (fun o => o.1 == p.1) with
    | none => false
    | some o => kvPrefixMatches p.2 o.2

private def checkCommandFramesLoop (baseAppliedLSN expectedLSN contiguousAppliedLSN : Nat)
    (holeSeen : Bool) : List ScenarioCommandFrame → Option Nat
  | [] => some contiguousAppliedLSN
  | f :: rest =>
    if f.lsn ≤ baseAppliedLSN then
      checkCommandFramesLoop baseAppliedLSN expectedLSN contiguousAppliedLSN holeSeen rest
    else
      let holeSeen' := holeSeen || (f.lsn != expectedLSN)
      let complete := f.checksumValid && allResourcesPresent f.dependencies
      if f.applied then
        if !complete || holeSeen' then
          none
        else
          checkCommandFramesLoop baseAppliedLSN (f.lsn + 1) f.lsn holeSeen' rest
      else
        if complete && !holeSeen' then
          none
        else
          checkCommandFramesLoop baseAppliedLSN (f.lsn + 1) contiguousAppliedLSN true rest

private def checkRelaxedSuffixLoop (recovered : List Nat) (lost : Bool) : List ScenarioAck → Bool
  | [] => true
  | ack :: rest =>
    if recovered.contains ack.sequence then
      if lost then false
      else checkRelaxedSuffixLoop recovered false rest
    else
      checkRelaxedSuffixLoop recovered true rest

/-- Evaluates `ScenarioModel` with 100% pass/violation-class parity against
    `powerlossoracle.Scenario.Validate()`. Returns `none` if valid or
    `some (invariant, detail)` on the first violation. -/
private def evaluateScenarioModel (s : ScenarioModel) : Option (String × String) :=
  if !s.reopenAttempted then
    some ("public-reopen-missing", "stable-only image was not passed through public Open")
  else
    let newest := newestRecoverableGen s
    match s.generations.find? (fun g => g.recoverable && g.sequence ≤ s.latestSealedSequence && !scenarioGenerationComplete g) with
    | some badGen =>
      some ("incomplete-recoverable-root", s!"generation={badGen.sequence} cut={s.cut}")
    | none =>
      let lostDurable := s.acknowledged.find? fun ack =>
        let recoveredByWAL := s.recoveredAcknowledgements.contains ack.sequence
        let recoveredByRoot :=
          match newest with
          | some n => ack.sequence ≤ n.appliedLSN
          | none => false
        ack.durable && !recoveredByRoot && !recoveredByWAL
      match lostDurable with
      | some badAck =>
        some ("durable-ack-lost", s!"ack={badAck.sequence} cut={s.cut}")
      | none =>
        let selectedErr : Option (String × String) :=
          if s.reopenRejected then
            if s.selectedSequence != 0 || s.openedSequence != 0 then
              some ("selected-root-invalid", "public Open rejected with non-zero selected/opened sequence")
            else if newest.isSome then
              some ("selected-root-invalid", "public Open rejected despite complete recoverable generation")
            else
              none
          else
            match newest with
            | none =>
              if s.selectedSequence != 0 || s.openedSequence != 0 then
                some ("selected-root-invalid", "selected generation without complete candidate")
              else
                none
            | some n =>
              match selectedGen s with
              | none => some ("selected-root-invalid", "selected generation not found")
              | some sel =>
                if !sel.recoverable || !scenarioGenerationComplete sel then
                  some ("selected-root-invalid", "selected generation is not a complete recovery candidate")
                else if sel.sequence > s.latestSealedSequence then
                  some ("selected-root-invalid", "selected generation exceeds latest sealed generation")
                else if sel.sequence != n.sequence then
                  some ("selected-root-invalid", "selected generation is not newest complete generation")
                else if s.openedSequence < s.selectedSequence || s.openedAppliedLSN < sel.appliedLSN then
                  some ("selected-root-invalid", "public open behind selected root")
                else if !checkKVPrefixes s.expectedKVByPrefix s.observedKVByPrefix then
                  some ("key-state-mismatch", s!"generation={s.selectedSequence} cut={s.cut}")
                else
                  none
        match selectedErr with
        | some err => some err
        | none =>
          let reusedHit := s.reusedPages.find? fun page =>
            s.generations.any fun g => g.recoverable && g.livePages.contains page
          match reusedHit with
          | some pg =>
            some ("recoverable-page-reused", s!"page={pg} cut={s.cut}")
          | none =>
            let sortedFrames := sortByNatKey (fun f => f.lsn) s.commandFrames
            let sel := selectedGen s
            let baseAppliedLSN :=
              match sel with
              | some g => g.appliedLSN
              | none =>
                match newest with
                | some g => g.appliedLSN
                | none => 0
            match checkCommandFramesLoop baseAppliedLSN (baseAppliedLSN + 1) baseAppliedLSN false sortedFrames with
            | none =>
              some ("command-replay-hole", s!"base={baseAppliedLSN} cut={s.cut}")
            | some contiguousApplied =>
              if s.openedAppliedLSN != contiguousApplied then
                some ("command-replay-hole", s!"base={baseAppliedLSN} contiguous={contiguousApplied} opened={s.openedAppliedLSN}")
              else if (match sel with | some g => s.openedSequence > g.sequence && contiguousApplied == baseAppliedLSN | none => false) then
                some ("command-replay-hole", s!"opened-sequence advanced without replay cut={s.cut}")
              else
                let relaxedOK :=
                  if s.recoveredAcknowledgements.isEmpty then true
                  else checkRelaxedSuffixLoop s.recoveredAcknowledgements false (sortByNatKey (fun a => a.sequence) s.acknowledged)
                if !relaxedOK then
                  some ("relaxed-non-suffix-loss", s!"cut={s.cut}")
                else
                  let earlyDel := s.removedResources.find? fun rem =>
                    s.generations.any fun g =>
                      g.recoverable && g.resources.any fun req => req.kind == rem.kind && req.id == rem.id
                  match earlyDel with
                  | some rem =>
                    some ("early-source-deletion", s!"{rem.kind}/{rem.id} cut={s.cut}")
                  | none => none

/-! ## 6. Observed Evidence Verification (Bridging All 29 Continuous Witnesses) -/

private def extractCutPointFromEvent (ev : String) : Option ProtocolStep :=
  if ev.startsWith "cut:" then
    let rest := (ev.drop 4)
    let pointStr := (rest.splitOn ":").headD ""
    ProtocolStep.parse pointStr
  else
    none

/-- Partition `operation_trace.json` `events` into individual publication rounds
    bounded by `replay-window:` and `cut:after-meta-sync:` markers. -/
private def partitionEventRounds (events : List String) : List (List ProtocolStep) :=
  let (rounds, cur) :=
    events.foldl (fun (acc : List (List ProtocolStep) × List ProtocolStep) ev =>
      let (done, current) := acc
      if ev.startsWith "replay-window:" then
        if current.isEmpty then (done, [])
        else (done ++ [current.reverse], [])
      else
        match extractCutPointFromEvent ev with
        | none => (done, current)
        | some step =>
          let current' := step :: current
          if step == .afterMetaSync then
            (done ++ [current'.reverse], [])
          else
            (done, current')) ([], [])
  if cur.isEmpty then rounds else rounds ++ [cur.reverse]

private def checkRoundsWellOrdered (rounds : List (List ProtocolStep)) : Bool :=
  rounds.all ProtocolWellOrdered

/-! ## 7. JSON Decoding & `CrashProtocol.handleOracle` -/

open OracleJSON

private def maxUint64 : Nat := 18446744073709551615

private def findField (fields : List (String × Json)) (key : String) : Option Json :=
  (fields.find? (fun p => p.1 == key)).map Prod.snd

private def requireObj (ctx : String) (j : Json) : Except String (List (String × Json)) :=
  match j.getObj? with
  | some fs => .ok fs
  | none => .error s!"{ctx} must be a JSON object"

private def parseBoundedUint64 (fieldName : String) (v : Json) : Except String Nat :=
  match v.getNat? with
  | some n =>
    if n ≤ maxUint64 then .ok n
    else .error s!"field '{fieldName}' out of range: {n} > {maxUint64}"
  | none => .error s!"field '{fieldName}' must be a uint64 integer"

private def parseOptUint64 (fields : List (String × Json)) (key : String) (default : Nat := 0) : Except String Nat :=
  match findField fields key with
  | none => .ok default
  | some v => parseBoundedUint64 key v

private def parseOptBool (fields : List (String × Json)) (key : String) (default : Bool := false) : Except String Bool :=
  match findField fields key with
  | none => .ok default
  | some v =>
    match v.getBool? with
    | some b => .ok b
    | none => .error s!"field '{key}' must be a boolean"

private def parseOptStr (fields : List (String × Json)) (key : String) (default : String := "") : Except String String :=
  match findField fields key with
  | none => .ok default
  | some v =>
    match v.getStr? with
    | some s => .ok s
    | none => .error s!"field '{key}' must be a string"

private def parseNatList (fields : List (String × Json)) (key : String) : Except String (List Nat) :=
  match findField fields key with
  | none | some .null => .ok []
  | some (.arr xs) => xs.mapM (parseBoundedUint64 key)
  | some _ => .error s!"expected array for '{key}'"

private def parseStrList (fields : List (String × Json)) (key : String) : Except String (List String) :=
  match findField fields key with
  | none | some .null => .ok []
  | some (.arr xs) =>
    xs.mapM fun item =>
      match item.getStr? with
      | some s => .ok s
      | none => .error s!"expected string in '{key}'"
  | some _ => .error s!"expected array for '{key}'"

private def parseResource (j : Json) : Except String ScenarioResource := do
  let fields ← requireObj "resource" j
  let kind ← parseOptStr fields "kind"
  let id ← parseOptStr fields "id"
  let stable ← parseOptBool fields "stable"
  let live ← parseOptBool fields "live"
  return { kind := kind, id := id, stable := stable, live := live }

private def parseResourceList (fields : List (String × Json)) (key : String) : Except String (List ScenarioResource) :=
  match findField fields key with
  | none | some .null => .ok []
  | some (.arr xs) => xs.mapM parseResource
  | some _ => .error s!"expected array for '{key}'"

private def parseGeneration (j : Json) : Except String ScenarioGeneration := do
  let fields ← requireObj "generation" j
  let seq ← parseOptUint64 fields "sequence"
  let recov ← parseOptBool fields "recoverable"
  let rs ← parseResourceList fields "resources"
  let appLSN ← parseOptUint64 fields "applied_lsn"
  let pages ← parseNatList fields "live_pages"
  return {
    sequence    := seq
    recoverable := recov
    resources   := rs
    appliedLSN  := appLSN
    livePages   := pages
  }

private def parseAck (j : Json) : Except String ScenarioAck := do
  let fields ← requireObj "acknowledgement" j
  let seq ← parseOptUint64 fields "sequence"
  let dur ← parseOptBool fields "durable"
  return { sequence := seq, durable := dur }

private def parseCommandFrame (j : Json) : Except String ScenarioCommandFrame := do
  let fields ← requireObj "command_frame" j
  let lsn ← parseOptUint64 fields "lsn"
  let csum ← parseOptBool fields "checksum_valid"
  let deps ← parseResourceList fields "dependencies"
  let app ← parseOptBool fields "applied"
  return {
    lsn           := lsn
    checksumValid := csum
    dependencies  := deps
    applied       := app
  }

private def parseKVMap (fields : List (String × Json)) (key : String) : Except String (List (String × List (String × String))) :=
  match findField fields key with
  | none | some .null => .ok []
  | some (.obj prefixes) =>
    prefixes.mapM fun (pfx, val) =>
      match val with
      | .obj kvs => do
        let entries ← kvs.mapM fun (k, v) =>
          match v.getStr? with
          | some s => .ok (k, s)
          | none => .error s!"expected string value for key '{k}' in '{key}'"
        .ok (pfx, entries)
      | _ => .error s!"expected object for prefix '{pfx}' in '{key}'"
  | some _ => .error s!"expected object for '{key}'"

private def parseScenarioModel (payload : Json) : Except String ScenarioModel := do
  let fields ← requireObj "eval_scenario payload" payload
  let gens ←
    match findField fields "generations" with
    | none | some .null => .ok []
    | some (.arr xs) => xs.mapM parseGeneration
    | some _ => .error "expected array for 'generations'"
  let acks ←
    match findField fields "acknowledged" with
    | none | some .null => .ok []
    | some (.arr xs) => xs.mapM parseAck
    | some _ => .error "expected array for 'acknowledged'"
  let recAcks ← parseNatList fields "recovered_acknowledgements"
  let frames ←
    match findField fields "command_frames" with
    | none | some .null => .ok []
    | some (.arr xs) => xs.mapM parseCommandFrame
    | some _ => .error "expected array for 'command_frames'"
  let reused ← parseNatList fields "reused_pages"
  let removed ← parseResourceList fields "removed_resources"
  let expKV ← parseKVMap fields "expected_kv_by_prefix"
  let obsKV ← parseKVMap fields "observed_kv_by_prefix"
  let name ← parseOptStr fields "name"
  let cut ← parseOptStr fields "cut"
  let latestSealed ← parseOptUint64 fields "latest_sealed_sequence"
  let selectedSeq ← parseOptUint64 fields "selected_sequence"
  let openedSeq ← parseOptUint64 fields "opened_sequence"
  let openedApplied ← parseOptUint64 fields "opened_applied_lsn"
  let reopenAttempted ← parseOptBool fields "reopen_attempted"
  let reopenRejected ← parseOptBool fields "reopen_rejected"
  return {
    name                      := name
    cut                       := cut
    generations               := gens
    acknowledged              := acks
    recoveredAcknowledgements := recAcks
    latestSealedSequence      := latestSealed
    selectedSequence          := selectedSeq
    openedSequence            := openedSeq
    openedAppliedLSN          := openedApplied
    expectedKVByPrefix        := expKV
    observedKVByPrefix        := obsKV
    commandFrames             := frames
    reusedPages               := reused
    removedResources          := removed
    reopenAttempted           := reopenAttempted
    reopenRejected            := reopenRejected
  }

private def handleEvalScenario (payload : Json) : Except String Json := do
  let s ← parseScenarioModel payload
  match evaluateScenarioModel s with
  | none =>
    .ok (.obj [
      ("valid", .bool true),
      ("invariant", .str ""),
      ("detail", .str "")
    ])
  | some (inv, detail) =>
    .ok (.obj [
      ("valid", .bool false),
      ("invariant", .str inv),
      ("detail", .str detail)
    ])

private def handleCheckObservedEvidence (payload : Json) : Except String Json := do
  let fields ← requireObj "check_observed_evidence payload" payload
  let _caseID ← parseOptStr fields "case_id"
  let profile ← parseOptStr fields "profile"
  let wbRaw ← parseOptStr fields "writeback_variant"
  let cutRaw ← parseOptStr fields "cut_point"
  let expectedOutcome ← parseOptStr fields "expected_outcome"
  let _negativeControl ← parseOptBool fields "negative_control"
  let events ← parseStrList fields "events"
  let recFields ←
    match findField fields "recovery" with
    | some r => requireObj "recovery" r
    | none => .error "missing required field 'recovery'"

  let wb ←
    match CrashWriteback.normalize wbRaw with
    | some w => .ok w
    | none => .error s!"unknown writeback_variant: {wbRaw}"
  let _cut ←
    match ProtocolStep.parse cutRaw with
    | some c => .ok c
    | none => .error s!"unknown cut_point: {cutRaw}"

  let rejected ← parseOptBool recFields "rejected"
  let commitSeq ← parseOptUint64 recFields "commit_seq"
  let appliedLSN ← parseOptUint64 recFields "applied_lsn"
  let selectedSlot ← parseOptUint64 recFields "selected_slot"
  let durableRootCommitSeq ← parseOptUint64 recFields "durable_root_commit_seq"
  let _durableRootDurableSeq ← parseOptUint64 recFields "durable_root_durable_seq"
  let slot0Seq ← parseOptUint64 recFields "slot0_commit_seq"
  let slot1Seq ← parseOptUint64 recFields "slot1_commit_seq"
  let durableWALLSN ← parseOptUint64 recFields "durable_wal_lsn"

  let rounds := partitionEventRounds events
  let fenceOK := checkRoundsWellOrdered rounds

  let walEnabled := profile == "command_wal_durable" || profile == "command_wal_relaxed"
  let expectRejected := expectedOutcome.startsWith "rejected:"

  let (slotOK, violation, detail) : (Bool × String × String) :=
    if rejected then
      if !expectRejected then
        (false, "unexpected-rejection", "accepted expectation was rejected")
      else if commitSeq != 0 || appliedLSN != 0 then
        (false, "rejected-nonzero-state", "rejected recovery reported non-zero commit_seq or applied_lsn")
      else
        (true, "", "")
    else
      if expectRejected then
        (false, "expected-rejection-not-observed", "expected rejected outcome but recovery succeeded")
      else
        let slot0 : CapsuleSlot := { slotId := 0, valid := slot0Seq != 0, commitSeq := slot0Seq, durableSeq := slot0Seq }
        let slot1 : CapsuleSlot := { slotId := 1, valid := slot1Seq != 0, commitSeq := slot1Seq, durableSeq := slot1Seq }
        match selectCapsule slot0 slot1 with
        | none =>
          (false, "capsule-selection-failed", s!"selectCapsule returned none for slot0={slot0Seq} slot1={slot1Seq}")
        | some chosen =>
          if chosen.slotId != selectedSlot then
            (false, "selected-slot-mismatch", s!"selected_slot={selectedSlot} want={chosen.slotId} (slot0={slot0Seq} slot1={slot1Seq})")
          else if chosen.commitSeq != durableRootCommitSeq then
            (false, "durable-root-commit-seq-mismatch", s!"durable_root.commit_seq={durableRootCommitSeq} want={chosen.commitSeq}")
          else if commitSeq < durableRootCommitSeq then
            (false, "commit-seq-behind-durable-root", s!"commit_seq={commitSeq} < durable_root.commit_seq={durableRootCommitSeq}")
          else if walEnabled && appliedLSN < durableWALLSN then
            (false, "applied-lsn-behind-durable-wal", s!"applied_lsn={appliedLSN} < durable_wal_lsn={durableWALLSN}")
          else
            (true, "", "")

  let (finalValid, finalViolation, finalDetail) :=
    if !slotOK then
      (false, violation, detail)
    else if !fenceOK then
      (false, "protocol-fence-order-violation", "meta write preceded completion of index or dependency file sync")
    else
      (true, "", "")

  .ok (.obj [
    ("valid", .bool finalValid),
    ("normalized_writeback", .str wb.canonicalName),
    ("selected_slot_ok", .bool slotOK),
    ("fence_order_ok", .bool fenceOK),
    ("rounds_checked", .num (Int.ofNat rounds.length)),
    ("violation", .str finalViolation),
    ("detail", .str finalDetail)
  ])

def CrashProtocol.handleOracle (op : String) (payload : OracleJSON.Json) : Except String OracleJSON.Json :=
  match op with
  | "eval_scenario" => handleEvalScenario payload
  | "check_observed_evidence" => handleCheckObservedEvidence payload
  | _ => .error s!"unsupported crash_protocol op: {op}"

end TreeDBProofs

#print axioms TreeDBProofs.crash_cut_preserves_durable_acks
#print axioms TreeDBProofs.crash_cut_never_selects_incomplete_generation
#print axioms TreeDBProofs.crash_cut_relaxed_loss_is_suffix_only
#print axioms TreeDBProofs.crash_protocol_rejects_early_meta_or_reuse_violation
