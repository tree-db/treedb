/-
  TreeDB Integrated Crash-Recovery Protocol Proofs
  ================================================
  Formalizes the physical publication and crash-cut state machine composing
  V6 primary capsule selection (`TreedbProofs.CapsuleStoreID`) and Command WAL
  V2 replay (`TreedbProofs.CommandWAL`), aligned 1:1 with:
    - `internal/durabilitycut/durabilitycut.go` (`Point`)
    - `internal/powerlossoracle/scenario.go` (`Scenario.Validate`)
    - `internal/powerlossoracle/variant.go` (`VariantFamily`, stable vs dirty slots)
    - `internal/powerlossreopen/reopen.go` (`Stable`, `StableChild`)
    - `engine/db/wal_recovery.go` (`appliedCommandLSN` distinct from `durableSeq`)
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

/-! ## 3. Physical Disk State, Resource-Scoped Fence Ordering & Allowed Crash Outcomes -/

/-- Modeled V6 primary capsule carrying `appliedCommandLSN` separately from
    `slot.durableSeq`, matching `engine/db/wal_recovery.go:380-400`. -/
structure ProtocolCapsule where
  slot              : CapsuleSlot
  appliedCommandLSN : Nat
  deriving DecidableEq, Repr

/-- Deterministic A/B capsule selection over `ProtocolCapsule`, preserving the
    selected capsule's `appliedCommandLSN` and agreeing 1:1 with `selectCapsule`. -/
def selectProtocolCapsule (slotA slotB : ProtocolCapsule) : Option ProtocolCapsule :=
  match slotA.slot.valid, slotB.slot.valid with
  | false, false => none
  | true,  false => some slotA
  | false, true  => some slotB
  | true,  true  =>
    if slotA.slot.commitSeq == slotB.slot.commitSeq then none
    else if slotA.slot.commitSeq > slotB.slot.commitSeq then some slotA
    else some slotB

/-- Physical disk state tracking stable vs dirty A/B slot metadata separately
    (matching `internal/powerlossoracle/variant.go:201-210, 251-259`), so
    `syncedOnly` evaluates the stable slot pair while `fullWriteback` evaluates
    the dirty promoted target slot. -/
structure DiskState where
  stableResources   : List Nat
  volatileResources : List Nat
  stableSlotA       : ProtocolCapsule
  stableSlotB       : ProtocolCapsule
  dirtySlotA        : ProtocolCapsule
  dirtySlotB        : ProtocolCapsule
  durableAcks       : List Nat
  relaxedAcks       : List Nat
  livePagesByGen    : List (Nat × List Nat)
  reusedPages       : List Nat
  walFrames         : List WALFrame := []
  targetSlot        : Option Nat := none
  tornResource      : Option Nat := none
  deriving DecidableEq, Repr

inductive CrashOutcome where
  | accepted (selectedSlot : ProtocolCapsule) (replayed : List (Nat × Nat))
  | rejected (reason : String)
  deriving DecidableEq, Repr

/-- Cut event annotated with its target dependency resource suffix (e.g.
    `"command-wal"`, `"value-log"`, `"auxiliary"`). -/
structure ProtocolEvent where
  step     : ProtocolStep
  resource : String := ""
  deriving DecidableEq, Repr

private def removeOneStr (target : String) : List String → Option (List String)
  | [] => none
  | x :: xs =>
    if x == target then some xs
    else
      match removeOneStr target xs with
      | none => none
      | some rest => some (x :: rest)

/-- Canonical resource labels for classifying `before/after-index-data-sync`
    events according to the `sync-file:` target(s) observed inside the bracket. -/
def primaryCapsuleIndexResource : String := "index:primary"
def dataIndexResource : String := "index:data"
def invalidIndexResource : String := "index:invalid"

/-- Publication round phase for strict metadata write/sync and fence-ordering enforcement:
    - `preMeta`: dependency, namespace directory, pre-meta publication-seal, and
      DATA index syncs run before metadata publication.
    - `metaWriting`: entered strictly from `preMeta` on `beforeMetaWrite` (requires
      empty pending fences and no unsynced pre-meta publication seal); dependency,
      namespace directory, and index syncs are forbidden, while V6 in-capsule
      publication-seal writes are allowed only if a pre-meta index sync completed.
    - `metaWritten`: entered strictly from `metaWriting` on `afterMetaWrite`; only
      `beforeMetaSync` may advance the round.
    - `metaSyncing`: entered strictly from `metaWritten` on `beforeMetaSync`;
      returning to `beforeMetaWrite`/`afterMetaWrite`, dependency syncs, namespace
      directory syncs, publication-seal writes, and non-primary index syncs are
      forbidden; only V6 primary-capsule `index.db.primary` pager syncs
      (`ev.resource == "index:primary"`) may occur and must finish before
      round-closing `afterMetaSync` returns to `preMeta`. -/
inductive RoundPhase where
  | preMeta
  | metaWriting
  | metaWritten
  | metaSyncing
  deriving DecidableEq, Repr

/-- Per-round phase-aware, resource-scoped, multiplicity-preserving fence and
    metadata-publication state machine:
    - Each `beforeIndexDataSync:<res>`, `beforeDependencyFileSync:<res>`, and
      `beforeNewFileDirectorySync:<res>` pushes `<res>` onto its pending list
      (preserving duplicates) and each matching `after*:<res>` removes exactly
      one `<res>` (failing closed if none pending).
    - Pre-meta `before/after-publication-seal-write` sets `sealNeedsIndexSync := true`,
      requiring a subsequent pre-meta `after-index-data-sync` before `beforeMetaWrite`.
      V6 in-`metaWriting` `before/after-publication-seal-write` requires a completed
      pre-meta index sync (`preMetaIndexSynced == true`).
    - Metadata publication follows the strict phase order:
      `preMeta --(beforeMetaWrite)--> metaWriting --(afterMetaWrite)--> metaWritten
      --(beforeMetaSync)--> metaSyncing --(afterMetaSync)--> preMeta`.
    - Crash-truncated final rounds ending in any phase remain valid. -/
def protocolEventsWellOrderedLoop (phase : RoundPhase)
    (sealNeedsIndexSync preMetaIndexSynced : Bool)
    (pendingIndexSyncs pendingDeps pendingNamespaceSyncs : List String) :
    List ProtocolEvent → Bool
  | [] => true
  | ev :: rest =>
    match ev.step with
    | .beforeIndexDataSync =>
      if phase == .metaWriting || phase == .metaWritten then false
      else if phase == .metaSyncing && ev.resource != primaryCapsuleIndexResource then false
      else protocolEventsWellOrderedLoop phase sealNeedsIndexSync preMetaIndexSynced
        (ev.resource :: pendingIndexSyncs) pendingDeps pendingNamespaceSyncs rest
    | .afterIndexDataSync =>
      if phase == .metaWriting || phase == .metaWritten then false
      else if phase == .metaSyncing && ev.resource != primaryCapsuleIndexResource then false
      else
        match removeOneStr ev.resource pendingIndexSyncs with
        | none => false
        | some remaining =>
          if phase == .preMeta && ev.resource == dataIndexResource then
            protocolEventsWellOrderedLoop phase false true remaining pendingDeps pendingNamespaceSyncs rest
          else
            protocolEventsWellOrderedLoop phase sealNeedsIndexSync preMetaIndexSynced
              remaining pendingDeps pendingNamespaceSyncs rest
    | .beforeDependencyFileSync =>
      if phase != .preMeta then false
      else protocolEventsWellOrderedLoop phase sealNeedsIndexSync preMetaIndexSynced
        pendingIndexSyncs (ev.resource :: pendingDeps) pendingNamespaceSyncs rest
    | .afterDependencyFileSync =>
      if phase != .preMeta then false
      else
        match removeOneStr ev.resource pendingDeps with
        | none => false
        | some remaining =>
          protocolEventsWellOrderedLoop phase sealNeedsIndexSync preMetaIndexSynced
            pendingIndexSyncs remaining pendingNamespaceSyncs rest
    | .beforeNewFileDirectorySync =>
      if phase != .preMeta then false
      else protocolEventsWellOrderedLoop phase sealNeedsIndexSync preMetaIndexSynced
        pendingIndexSyncs pendingDeps (ev.resource :: pendingNamespaceSyncs) rest
    | .afterNewFileDirectorySync =>
      if phase != .preMeta then false
      else
        match removeOneStr ev.resource pendingNamespaceSyncs with
        | none => false
        | some remaining =>
          protocolEventsWellOrderedLoop phase sealNeedsIndexSync preMetaIndexSynced
            pendingIndexSyncs pendingDeps remaining rest
    | .beforePublicationSealWrite | .afterPublicationSealWrite =>
      if phase == .preMeta then
        protocolEventsWellOrderedLoop .preMeta true preMetaIndexSynced
          pendingIndexSyncs pendingDeps pendingNamespaceSyncs rest
      else if phase == .metaWriting && preMetaIndexSynced then
        protocolEventsWellOrderedLoop .metaWriting sealNeedsIndexSync preMetaIndexSynced
          pendingIndexSyncs pendingDeps pendingNamespaceSyncs rest
      else false
    | .beforeMetaWrite =>
      if phase != .preMeta || sealNeedsIndexSync || !pendingIndexSyncs.isEmpty || !pendingDeps.isEmpty || !pendingNamespaceSyncs.isEmpty then false
      else protocolEventsWellOrderedLoop .metaWriting false preMetaIndexSynced [] [] [] rest
    | .afterMetaWrite =>
      if phase != .metaWriting || !pendingIndexSyncs.isEmpty || !pendingDeps.isEmpty || !pendingNamespaceSyncs.isEmpty then false
      else protocolEventsWellOrderedLoop .metaWritten false preMetaIndexSynced [] [] [] rest
    | .beforeMetaSync =>
      if phase != .metaWritten || sealNeedsIndexSync || !pendingIndexSyncs.isEmpty || !pendingDeps.isEmpty || !pendingNamespaceSyncs.isEmpty then false
      else protocolEventsWellOrderedLoop .metaSyncing false preMetaIndexSynced [] [] [] rest
    | .afterMetaSync =>
      if phase != .metaSyncing || !pendingIndexSyncs.isEmpty || !pendingDeps.isEmpty || !pendingNamespaceSyncs.isEmpty then false
      else protocolEventsWellOrderedLoop .preMeta false false [] [] [] rest
    | _ => protocolEventsWellOrderedLoop phase sealNeedsIndexSync preMetaIndexSynced
      pendingIndexSyncs pendingDeps pendingNamespaceSyncs rest

def ProtocolEventsWellOrdered (events : List ProtocolEvent) : Bool :=
  protocolEventsWellOrderedLoop .preMeta false false [] [] [] events

/-- Returns `true` if `page` is live in any recoverable generation present in
    either the stable or dirty capsule slot pair. -/
def isProtectedLivePage (st : DiskState) (page : Nat) : Bool :=
  st.livePagesByGen.any fun entry =>
    let gen := entry.1
    let pages := entry.2
    let recoverable :=
      (st.stableSlotA.slot.valid && st.stableSlotA.slot.commitSeq == gen) ||
      (st.stableSlotB.slot.valid && st.stableSlotB.slot.commitSeq == gen) ||
      (st.dirtySlotA.slot.valid && st.dirtySlotA.slot.commitSeq == gen) ||
      (st.dirtySlotB.slot.valid && st.dirtySlotB.slot.commitSeq == gen)
    recoverable && pages.contains page

def hasPageReuseViolation (st : DiskState) : Bool :=
  st.reusedPages.any (isProtectedLivePage st)

def verifyProtocolSafety (events : List ProtocolEvent) (st : DiskState) : Bool :=
  ProtocolEventsWellOrdered events && !hasPageReuseViolation st

/-- A candidate primary capsule slot is dependency-complete under `wb` iff it is
    valid and its generation's resource closure is present in `stableResources`,
    or in `volatileResources` when `wb == .fullWriteback`, or (under `tornFormat`
    when `st.tornResource = some tornRes`) when `commitSeq != tornRes` and its
    generation is in `volatileResources` (matching `variant.go:265-280`, which
    promotes all resources other than the torn resource), or `commitSeq == 0`. -/
def slotResourcesAvailable (st : DiskState) (wb : CrashWriteback) (c : ProtocolCapsule) : Bool :=
  c.slot.valid &&
    (c.slot.commitSeq == 0 ||
     st.stableResources.contains c.slot.commitSeq ||
     (wb == .fullWriteback && st.volatileResources.contains c.slot.commitSeq) ||
     (wb == .tornFormat &&
      match st.tornResource with
      | some tornRes => c.slot.commitSeq != tornRes && st.volatileResources.contains c.slot.commitSeq
      | none => false))

def filterSlotForWriteback (st : DiskState) (wb : CrashWriteback) (c : ProtocolCapsule) : ProtocolCapsule :=
  { c with slot := { c.slot with valid := slotResourcesAvailable st wb c } }

/-- Select the stable vs dirty slot image exposed by `wb`, matching
    `internal/powerlossoracle/variant.go:201-258`:
    - `syncedOnly`, `dataWithoutNamespace`, `namespaceWithoutData`, and
      `oldPageReuse` never promote `TargetMeta` and expose `(stableSlotA, stableSlotB)`.
    - `fullWriteback` and `tornFormat` expose `(dirtySlotA, dirtySlotB)`.
    - `targetMetaOnly` and `oneMissingDependency` promote ONLY the targeted
      dirty slot (`targetSlot == some 0` -> `(dirtySlotA, stableSlotB)`,
      `targetSlot == some 1` -> `(stableSlotA, dirtySlotB)`), preserving the
      non-target slot's stable metadata. -/
def effectiveSlotPair (st : DiskState) (wb : CrashWriteback) : ProtocolCapsule × ProtocolCapsule :=
  match wb with
  | .syncedOnly | .dataWithoutNamespace | .namespaceWithoutData | .oldPageReuse =>
    (st.stableSlotA, st.stableSlotB)
  | .fullWriteback | .tornFormat =>
    (st.dirtySlotA, st.dirtySlotB)
  | .targetMetaOnly | .oneMissingDependency =>
    match st.targetSlot with
    | some 0 => (st.dirtySlotA, st.stableSlotB)
    | some 1 => (st.stableSlotA, st.dirtySlotB)
    | _ =>
      if st.dirtySlotA != st.stableSlotA && st.dirtySlotB == st.stableSlotB then
        (st.dirtySlotA, st.stableSlotB)
      else if st.dirtySlotB != st.stableSlotB && st.dirtySlotA == st.stableSlotA then
        (st.stableSlotA, st.dirtySlotB)
      else
        (st.stableSlotA, st.stableSlotB)

/-- Compose `selectProtocolCapsule` (V6 capsule selection) and `classifyV2Frames`
    (`CommandWAL`) using `chosen.appliedCommandLSN` (NOT `chosen.slot.durableSeq`),
    matching `engine/db/wal_recovery.go:380-400`. -/
def evalCapsuleAndWAL (slotA slotB : ProtocolCapsule) (frames : List WALFrame) : CrashOutcome :=
  match selectProtocolCapsule slotA slotB with
  | none => .rejected "no valid primary capsule"
  | some chosen =>
    match classifyV2Frames chosen.appliedCommandLSN frames with
    | .error err => .rejected err
    | .ok replayed => .accepted chosen replayed

/-- Legal crash-recovery outcomes for `(st, wb)` composing V6 capsule selection
    over the stable/dirty slot image for `wb` and Command WAL V2 replay. -/
def allowedCrashOutcomes (st : DiskState) (wb : CrashWriteback) : List CrashOutcome :=
  let (rawA, rawB) := effectiveSlotPair st wb
  let a := filterSlotForWriteback st wb rawA
  let b := filterSlotForWriteback st wb rawB
  match wb with
  | .syncedOnly | .fullWriteback =>
    [evalCapsuleAndWAL a b st.walFrames]
  | .tornFormat =>
    match st.tornResource with
    | none =>
      [evalCapsuleAndWAL { a with slot := { a.slot with valid := false } } b st.walFrames,
       evalCapsuleAndWAL a { b with slot := { b.slot with valid := false } } st.walFrames,
       evalCapsuleAndWAL a b st.walFrames]
    | some tornRes =>
      let tornA :=
        if a.slot.valid && a.slot.commitSeq == tornRes then
          [evalCapsuleAndWAL { a with slot := { a.slot with valid := false } } b st.walFrames]
        else []
      let tornB :=
        if b.slot.valid && b.slot.commitSeq == tornRes then
          [evalCapsuleAndWAL a { b with slot := { b.slot with valid := false } } st.walFrames]
        else []
      tornA ++ tornB ++ [evalCapsuleAndWAL a b st.walFrames]
  | .targetMetaOnly | .oneMissingDependency | .dataWithoutNamespace | .namespaceWithoutData =>
    [evalCapsuleAndWAL a b st.walFrames,
     .rejected "incomplete-dependency-closure"]
  | .oldPageReuse =>
    if hasPageReuseViolation st then
      [.rejected "recoverable-page-reused", evalCapsuleAndWAL a b st.walFrames]
    else
      [evalCapsuleAndWAL a b st.walFrames]

/-- State-level well-formedness invariant for `DiskState`: every durable
    acknowledgement in `st.durableAcks` is covered either by the
    `appliedCommandLSN` of every valid capsule slot in `st` (both stable and
    dirty pairs) OR by the durable WAL frontier
    `durableFrontier (sortWALFramesByLSN st.walFrames)`. -/
def DiskStateWellFormed (st : DiskState) : Prop :=
  ∀ seq ∈ st.durableAcks,
    (∀ c ∈ [st.stableSlotA, st.stableSlotB, st.dirtySlotA, st.dirtySlotB],
      c.slot.valid = true → seq ≤ c.appliedCommandLSN) ∨
    seq ≤ durableFrontier (sortWALFramesByLSN st.walFrames)

/-! ## 4. End-to-End Crash-Protocol Safety Theorems -/

private theorem mem_insertWALFrameByLSN (x : WALFrame) (xs : List WALFrame) (y : WALFrame) :
    y ∈ insertWALFrameByLSN x xs ↔ y = x ∨ y ∈ xs := by
  induction xs with
  | nil =>
    simp [insertWALFrameByLSN]
  | cons z zs ih =>
    unfold insertWALFrameByLSN
    split
    · simp only [List.mem_cons]
    · simp only [List.mem_cons, ih]
      constructor
      · intro h
        rcases h with rfl | rfl | hZs
        · exact Or.inr (Or.inl rfl)
        · exact Or.inl rfl
        · exact Or.inr (Or.inr hZs)
      · intro h
        rcases h with rfl | hZ
        · exact Or.inr (Or.inl rfl)
        · rcases hZ with rfl | hZs
          · exact Or.inl rfl
          · exact Or.inr (Or.inr hZs)

private theorem mem_sortWALFramesByLSN (xs : List WALFrame) (y : WALFrame) :
    y ∈ sortWALFramesByLSN xs ↔ y ∈ xs := by
  induction xs with
  | nil =>
    simp [sortWALFramesByLSN]
  | cons x xs ih =>
    unfold sortWALFramesByLSN
    rw [mem_insertWALFrameByLSN, ih, List.mem_cons]

private theorem durableFrontier_ge_of_mem (xs : List WALFrame) (f : WALFrame)
    (hMem : f ∈ xs) (hDur : (!f.incomplete && f.durable) = true) :
    f.lsn ≤ durableFrontier xs := by
  induction xs with
  | nil => cases hMem
  | cons x xs ih =>
    unfold durableFrontier
    rcases List.mem_cons.mp hMem with rfl | hTail
    · simp only [hDur, ↓reduceIte]
      exact Nat.le_max_left _ _
    · have hTailLe := ih hTail
      cases hXD : (!x.incomplete && x.durable)
      · simp only [Bool.false_eq_true, ↓reduceIte]
        exact hTailLe
      · simp only [↓reduceIte]
        exact Nat.le_trans hTailLe (Nat.le_max_right _ _)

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

private theorem durableFrontier_le_of_subset (xs ys : List WALFrame)
    (hSub : ∀ f ∈ xs, f ∈ ys) :
    durableFrontier xs ≤ durableFrontier ys := by
  rcases durableFrontier_has_witness xs with hZero | ⟨f, hf, hFD, hEq⟩
  · omega
  · rw [← hEq]
    exact durableFrontier_ge_of_mem ys f (hSub f hf) hFD

/-- Transition-preservation theorem for `DiskStateWellFormed`: appending a
    complete durable WAL frame `f` (`f.incomplete = false`, `f.durable = true`)
    and recording `f.lsn` in `durableAcks` preserves `DiskStateWellFormed`. -/
theorem diskState_durableAck_append_preserves_wf
    (st : DiskState) (f : WALFrame)
    (hWF : DiskStateWellFormed st)
    (hComplete : f.incomplete = false)
    (hDurable : f.durable = true) :
    DiskStateWellFormed { st with
      durableAcks := f.lsn :: st.durableAcks,
      walFrames   := f :: st.walFrames } := by
  intro seq hMem
  have hSub : ∀ g ∈ sortWALFramesByLSN st.walFrames,
      g ∈ sortWALFramesByLSN (f :: st.walFrames) := by
    intro g hg
    rw [mem_sortWALFramesByLSN] at hg ⊢
    exact List.mem_cons_of_mem _ hg
  rcases List.mem_cons.mp hMem with rfl | hOld
  · right
    have hfMem : f ∈ sortWALFramesByLSN (f :: st.walFrames) := by
      rw [mem_sortWALFramesByLSN]
      exact List.mem_cons_self ..
    exact durableFrontier_ge_of_mem _ f hfMem (by simp [hComplete, hDurable])
  · rcases hWF seq hOld with hSlots | hFr
    · exact Or.inl hSlots
    · exact Or.inr (Nat.le_trans hFr (durableFrontier_le_of_subset _ _ hSub))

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

private theorem selectProtocolCapsule_mem_valid
    (a b chosen : ProtocolCapsule)
    (hSel : selectProtocolCapsule a b = some chosen) :
    (chosen = a ∧ a.slot.valid = true) ∨ (chosen = b ∧ b.slot.valid = true) := by
  unfold selectProtocolCapsule at hSel
  cases hA : a.slot.valid <;> cases hB : b.slot.valid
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

private theorem evalCapsuleAndWAL_accepted_spec
    (slotA slotB : ProtocolCapsule) (frames : List WALFrame)
    (chosen : ProtocolCapsule) (replayed : List (Nat × Nat))
    (hAcc : evalCapsuleAndWAL slotA slotB frames = .accepted chosen replayed) :
    selectProtocolCapsule slotA slotB = some chosen ∧
    classifyV2Frames chosen.appliedCommandLSN frames = .ok replayed := by
  unfold evalCapsuleAndWAL at hAcc
  cases hSel : selectProtocolCapsule slotA slotB with
  | none => simp [hSel] at hAcc
  | some c =>
    simp only [hSel] at hAcc
    cases hCls : classifyV2Frames c.appliedCommandLSN frames with
    | error e => simp [hCls] at hAcc
    | ok r =>
      simp only [hCls, CrashOutcome.accepted.injEq] at hAcc
      rcases hAcc with ⟨rfl, rfl⟩
      exact ⟨rfl, hCls⟩

private theorem effectiveSlotPair_mem (st : DiskState) (wb : CrashWriteback) :
    (effectiveSlotPair st wb).1 ∈ [st.stableSlotA, st.stableSlotB, st.dirtySlotA, st.dirtySlotB] ∧
    (effectiveSlotPair st wb).2 ∈ [st.stableSlotA, st.stableSlotB, st.dirtySlotA, st.dirtySlotB] := by
  have hFallback :
      let p :=
        if st.dirtySlotA != st.stableSlotA && st.dirtySlotB == st.stableSlotB then
          (st.dirtySlotA, st.stableSlotB)
        else if st.dirtySlotB != st.stableSlotB && st.dirtySlotA == st.stableSlotA then
          (st.stableSlotA, st.dirtySlotB)
        else
          (st.stableSlotA, st.stableSlotB)
      p.1 ∈ [st.stableSlotA, st.stableSlotB, st.dirtySlotA, st.dirtySlotB] ∧
      p.2 ∈ [st.stableSlotA, st.stableSlotB, st.dirtySlotA, st.dirtySlotB] := by
    dsimp only
    by_cases h1 : (st.dirtySlotA != st.stableSlotA && st.dirtySlotB == st.stableSlotB) = true
    · simp [h1]
    · by_cases h2 : (st.dirtySlotB != st.stableSlotB && st.dirtySlotA == st.stableSlotA) = true
      · simp [h1, h2]
      · simp [h1, h2]
  cases wb with
  | syncedOnly | dataWithoutNamespace | namespaceWithoutData | oldPageReuse | fullWriteback | tornFormat =>
    simp [effectiveSlotPair]
  | targetMetaOnly | oneMissingDependency =>
    unfold effectiveSlotPair
    cases st.targetSlot with
    | none => simpa using hFallback
    | some n =>
      cases n with
      | zero => simp
      | succ m =>
        cases m with
        | zero => simp
        | succ _ => simpa using hFallback

private theorem allowedCrashOutcomes_accepted_origin
    (st : DiskState) (wb : CrashWriteback)
    (chosen : ProtocolCapsule) (replayed : List (Nat × Nat))
    (hMem : CrashOutcome.accepted chosen replayed ∈ allowedCrashOutcomes st wb) :
    ∃ (rawA rawB a b : ProtocolCapsule),
      (rawA, rawB) = effectiveSlotPair st wb ∧
      (a = filterSlotForWriteback st wb rawA ∨ a = { filterSlotForWriteback st wb rawA with slot := { (filterSlotForWriteback st wb rawA).slot with valid := false } }) ∧
      (b = filterSlotForWriteback st wb rawB ∨ b = { filterSlotForWriteback st wb rawB with slot := { (filterSlotForWriteback st wb rawB).slot with valid := false } }) ∧
      evalCapsuleAndWAL a b st.walFrames = .accepted chosen replayed := by
  unfold allowedCrashOutcomes at hMem
  cases wb <;> dsimp only at hMem
  · simp only [List.mem_singleton] at hMem
    exact ⟨_, _, _, _, rfl, Or.inl rfl, Or.inl rfl, hMem.symm⟩
  · simp only [List.mem_cons, List.not_mem_nil, or_false] at hMem
    rcases hMem with h1 | h2
    · exact ⟨_, _, _, _, rfl, Or.inl rfl, Or.inl rfl, h1.symm⟩
    · cases h2
  · simp only [List.mem_cons, List.not_mem_nil, or_false] at hMem
    rcases hMem with h1 | h2
    · exact ⟨_, _, _, _, rfl, Or.inl rfl, Or.inl rfl, h1.symm⟩
    · cases h2
  · simp only [List.mem_cons, List.not_mem_nil, or_false] at hMem
    rcases hMem with h1 | h2
    · exact ⟨_, _, _, _, rfl, Or.inl rfl, Or.inl rfl, h1.symm⟩
    · cases h2
  · simp only [List.mem_cons, List.not_mem_nil, or_false] at hMem
    rcases hMem with h1 | h2
    · exact ⟨_, _, _, _, rfl, Or.inl rfl, Or.inl rfl, h1.symm⟩
    · cases h2
  · simp only [List.mem_singleton] at hMem
    exact ⟨_, _, _, _, rfl, Or.inl rfl, Or.inl rfl, hMem.symm⟩
  · cases hTorn : st.tornResource with
    | none =>
      simp only [hTorn, List.mem_cons, List.not_mem_nil, or_false] at hMem
      rcases hMem with h1 | h2 | h3
      · exact ⟨_, _, _, _, rfl, Or.inr rfl, Or.inl rfl, h1.symm⟩
      · exact ⟨_, _, _, _, rfl, Or.inl rfl, Or.inr rfl, h2.symm⟩
      · exact ⟨_, _, _, _, rfl, Or.inl rfl, Or.inl rfl, h3.symm⟩
    | some tornRes =>
      simp only [hTorn, List.mem_append, List.mem_singleton] at hMem
      rcases hMem with (hA | hB) | hBoth
      · split at hA
        · simp only [List.mem_singleton] at hA
          exact ⟨_, _, _, _, rfl, Or.inr rfl, Or.inl rfl, hA.symm⟩
        · cases hA
      · split at hB
        · simp only [List.mem_singleton] at hB
          exact ⟨_, _, _, _, rfl, Or.inl rfl, Or.inr rfl, hB.symm⟩
        · cases hB
      · exact ⟨_, _, _, _, rfl, Or.inl rfl, Or.inl rfl, hBoth.symm⟩
  · cases hReuse : hasPageReuseViolation st
    · simp only [hReuse, Bool.false_eq_true, ↓reduceIte, List.mem_singleton] at hMem
      exact ⟨_, _, _, _, rfl, Or.inl rfl, Or.inl rfl, hMem.symm⟩
    · simp only [hReuse, ↓reduceIte, List.mem_cons, List.not_mem_nil, or_false] at hMem
      rcases hMem with h1 | h2
      · cases h1
      · exact ⟨_, _, _, _, rfl, Or.inl rfl, Or.inl rfl, h2.symm⟩

private theorem chosen_origin_in_diskState
    (st : DiskState) (wb : CrashWriteback)
    (chosen : ProtocolCapsule) (replayed : List (Nat × Nat))
    (hAcc : CrashOutcome.accepted chosen replayed ∈ allowedCrashOutcomes st wb) :
    ∃ raw ∈ [st.stableSlotA, st.stableSlotB, st.dirtySlotA, st.dirtySlotB],
      raw.slot.valid = true ∧
      chosen.appliedCommandLSN = raw.appliedCommandLSN ∧
      slotResourcesAvailable st wb chosen = true := by
  obtain ⟨rawA, rawB, a, b, hPair, hAOpt, hBOpt, hEval⟩ :=
    allowedCrashOutcomes_accepted_origin st wb chosen replayed hAcc
  obtain ⟨hSel, _⟩ := evalCapsuleAndWAL_accepted_spec a b st.walFrames chosen replayed hEval
  have hPairMem := effectiveSlotPair_mem st wb
  rw [← hPair] at hPairMem
  rcases selectProtocolCapsule_mem_valid a b chosen hSel with ⟨rfl, hValid⟩ | ⟨rfl, hValid⟩
  · rcases hAOpt with rfl | rfl
    · unfold filterSlotForWriteback at hValid
      dsimp only at hValid
      have hRes := (Bool.and_eq_true _ _).mp hValid
      refine ⟨rawA, hPairMem.1, hRes.1, rfl, ?_⟩
      unfold slotResourcesAvailable filterSlotForWriteback
      simp only [hValid, Bool.true_and]
      exact hRes.2
    · simp at hValid
  · rcases hBOpt with rfl | rfl
    · unfold filterSlotForWriteback at hValid
      dsimp only at hValid
      have hRes := (Bool.and_eq_true _ _).mp hValid
      refine ⟨rawB, hPairMem.2, hRes.1, rfl, ?_⟩
      unfold slotResourcesAvailable filterSlotForWriteback
      simp only [hValid, Bool.true_and]
      exact hRes.2
    · simp at hValid

/-- Theorem 1 (End-to-End Durable Ack Preservation):
    Assuming `DiskStateWellFormed st` (every durable acknowledgement in
    `st.durableAcks` is either at/below the `appliedCommandLSN` of every valid
    slot in `st` or bounded by `durableFrontier (sortWALFramesByLSN st.walFrames)`),
    for any accepted crash-recovery outcome in `allowedCrashOutcomes st wb`,
    every durable acknowledgement in `st.durableAcks` is preserved — either
    already applied in `chosen.appliedCommandLSN` or replayed in `replayed`. -/
theorem crash_cut_preserves_durable_acks
    (st : DiskState) (wb : CrashWriteback)
    (chosen : ProtocolCapsule) (replayed : List (Nat × Nat))
    (hWF : DiskStateWellFormed st)
    (hAcc : CrashOutcome.accepted chosen replayed ∈ allowedCrashOutcomes st wb) :
    ∀ seq ∈ st.durableAcks,
      seq ≤ chosen.appliedCommandLSN ∨ ∃ h, (seq, h) ∈ replayed := by
  obtain ⟨_, _, a, b, _, _, _, hEval⟩ := allowedCrashOutcomes_accepted_origin st wb chosen replayed hAcc
  obtain ⟨_, hWAL⟩ := evalCapsuleAndWAL_accepted_spec a b st.walFrames chosen replayed hEval
  obtain ⟨raw, hRawMem, hRawValid, hAppEq, _⟩ := chosen_origin_in_diskState st wb chosen replayed hAcc
  intro seq hSeq
  by_cases hLe : seq ≤ chosen.appliedCommandLSN
  · exact Or.inl hLe
  · have hGt : chosen.appliedCommandLSN < seq := Nat.not_le.mp hLe
    rcases hWF seq hSeq with hSlots | hFr
    · have hLeRaw : seq ≤ raw.appliedCommandLSN := hSlots raw hRawMem hRawValid
      rw [← hAppEq] at hLeRaw
      exact Or.inl hLeRaw
    · exact Or.inr (classifyV2Frames_covers_durable_frontier chosen.appliedCommandLSN st.walFrames replayed hWAL seq hGt hFr)

/-- Theorem 2 (No Incomplete Generation Selection):
    Every accepted crash outcome in `allowedCrashOutcomes st wb` selects a capsule
    slot whose dependency closure is complete under `wb` (`slotResourcesAvailable
    st wb chosen = true`). Incomplete generations are never selected. -/
theorem crash_cut_never_selects_incomplete_generation
    (st : DiskState) (wb : CrashWriteback)
    (chosen : ProtocolCapsule) (replayed : List (Nat × Nat))
    (hAcc : CrashOutcome.accepted chosen replayed ∈ allowedCrashOutcomes st wb) :
    slotResourcesAvailable st wb chosen = true := by
  obtain ⟨_, _, _, _, hAvail⟩ := chosen_origin_in_diskState st wb chosen replayed hAcc
  exact hAvail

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
    sequences `a < b` strictly above `chosen.appliedCommandLSN`, if `b` is
    recovered in `replayed`, then `a` MUST also be recovered in `replayed`.
    Relaxed crash loss can only drop a trailing suffix and can never create a
    non-suffix hole. -/
theorem crash_cut_relaxed_loss_is_suffix_only
    (st : DiskState) (wb : CrashWriteback)
    (chosen : ProtocolCapsule) (replayed : List (Nat × Nat))
    (hAcc : CrashOutcome.accepted chosen replayed ∈ allowedCrashOutcomes st wb)
    (a b : Nat) (hAbove : chosen.appliedCommandLSN < a) (hLt : a < b)
    (hRecB : ∃ hb, (b, hb) ∈ replayed) :
    ∃ ha, (a, ha) ∈ replayed := by
  obtain ⟨_, _, slotA, slotB, _, _, _, hEval⟩ := allowedCrashOutcomes_accepted_origin st wb chosen replayed hAcc
  obtain ⟨_, hWAL⟩ := evalCapsuleAndWAL_accepted_spec slotA slotB st.walFrames chosen replayed hEval
  unfold classifyV2Frames at hWAL
  dsimp only at hWAL
  obtain ⟨hBounds, hCov⟩ := classifyV2Loop_replayed_contiguous chosen.appliedCommandLSN
    (durableFrontier (sortWALFramesByLSN st.walFrames))
    (sortWALFramesByLSN st.walFrames)
    (chosen.appliedCommandLSN + 1) none false replayed hWAL
  obtain ⟨hb, hMemB⟩ := hRecB
  have hBnd := hBounds (b, hb) hMemB
  exact hCov a (by omega) (by omega)

/-- Theorem 4 (Fail-Closed Rejection of Early Meta Write or Page Reuse Violation):
    If a resource-labeled publication round violates `ProtocolEventsWellOrdered`
    (e.g., meta write or meta sync before index/dependency sync completes, or
    cross-resource/duplicate sync mismatch) OR `DiskState` exhibits a
    recoverable live-page reuse violation (`hasPageReuseViolation st = true`),
    then `verifyProtocolSafety events st` fails closed (`false`). -/
theorem crash_protocol_rejects_early_meta_or_reuse_violation
    (events : List ProtocolEvent) (st : DiskState)
    (hViol : ProtocolEventsWellOrdered events = false ∨ hasPageReuseViolation st = true) :
    verifyProtocolSafety events st = false := by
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

private def recognizedNonCutEventPrefixes : List String :=
  ["create", "create-captured", "create-dir", "create-observed",
   "overlay", "promote-range", "rename", "replay-window",
   "sync-dir", "sync-file", "unlink"]

private def splitFirstColon (s : String) : Option (String × String) :=
  match s.splitOn ":" with
  | [] | [_] => none
  | head :: tail => some (head, String.intercalate ":" tail)

private def isRecognizedTraceEvent (ev : String) : Bool :=
  match splitFirstColon ev with
  | none => false
  | some (kind, rest) =>
    if kind == "cut" then
      match splitFirstColon rest with
      | none => false
      | some (pointStr, resStr) =>
        if pointStr.isEmpty then true
        else
          match ProtocolStep.parse pointStr with
          | none => false
          | some .beforeIndexDataSync | some .afterIndexDataSync => resStr == "index"
          | some _ => true
    else
      recognizedNonCutEventPrefixes.contains kind

private def extractCutEventFromTrace (ev : String) : Option ProtocolEvent :=
  if ev.startsWith "cut:" then
    match splitFirstColon (ev.drop 4) with
    | none => none
    | some (pointStr, resStr) =>
      if pointStr.isEmpty then none
      else
        match ProtocolStep.parse pointStr with
        | none => none
        | some step => some { step := step, resource := resStr }
  else
    none

/-- Return the events inside the active replay window: all events when
    `replayWindow` is empty, or strictly the suffix following the unique
    `"replay-window:" ++ replayWindow` marker (matching `replayWindowCutCount`
    in `internal/powerlosscert/bundle.go:440-470`, so concurrent pre-window
    multi-DB setup history does not trigger false fence-order positives). -/
private def activeWindowEvents (events : List String) (replayWindow : String) : List String :=
  if replayWindow.isEmpty then events
  else
    let marker := s!"replay-window:{replayWindow}"
    let rec dropUntilMarker : List String → List String
      | [] => []
      | ev :: rest =>
        if ev == marker then rest
        else dropUntilMarker rest
    dropUntilMarker events

private def isMidRoundMetaContinuation (ev : String) : Bool :=
  match extractCutEventFromTrace ev with
  | some pe => pe.step == .afterMetaWrite || pe.step == .beforeMetaSync || pe.step == .afterMetaSync
  | none => false

private def trailingRoundPrefix (prefixEvents : List String) : List String :=
  let rec go (acc : List String) : List String → List String
    | [] => acc.reverse
    | ev :: rest =>
      match extractCutEventFromTrace ev with
      | some pe =>
        if pe.step == .afterMetaSync then go [] rest
        else go (ev :: acc) rest
      | none => go (ev :: acc) rest
  go [] prefixEvents

/-- Return the events for fence-order round verification. When `replayWindow` is
    non-empty and the first cut event after `replay-window:<replayWindow>` is a
    mid-round metadata continuation (e.g. `after-meta-write` in V6 primary-capsule
    retry), include the current in-progress round's prefix strictly after the
    preceding `after-meta-sync` so full `preMeta -> metaWriting -> metaWritten ->
    metaSyncing` transitions are verified strictly. -/
private def activeWindowRoundEvents (events : List String) (replayWindow : String) : List String :=
  if replayWindow.isEmpty then events
  else
    let marker := s!"replay-window:{replayWindow}"
    let rec splitAtMarker (prefRev : List String) : List String → Option (List String × List String)
      | [] => none
      | ev :: rest =>
        if ev == marker then some (prefRev.reverse, rest)
        else splitAtMarker (ev :: prefRev) rest
    match splitAtMarker [] events with
    | none => []
    | some (pref, suff) =>
      match suff.find? (fun ev => (extractCutEventFromTrace ev).isSome) with
      | some firstCut =>
        if isMidRoundMetaContinuation firstCut then
          trailingRoundPrefix pref ++ suff
        else
          suff
      | none => suff

private def isPrimaryCapsuleSyncTarget (target : String) : Bool :=
  target == "index.db.primary" || target.endsWith "/index.db.primary"

private def isDataIndexSyncTarget (target : String) : Bool :=
  !isPrimaryCapsuleSyncTarget target &&
    (target == "index.db" || target.endsWith "/index.db" ||
     target == "index.db.next" || target.endsWith "/index.db.next")

private def extractSyncFileTarget (ev : String) : Option String :=
  if ev.startsWith "sync-file:" then some (ev.drop 10) else none

/-- Linear-time classification of plain `"index"` on `before/after-index-data-sync`
    cut events using the `sync-file:` target(s) observed inside each bracket:
    - Any CLOSED bracket (`before-index-data-sync:index .. after-index-data-sync:index`):
      - `"index:primary"` iff `>=1` `sync-file:` target appears inside the bracket
        and every target is `index.db.primary` (or ends with `/index.db.primary`);
      - `"index:data"` iff `>=1` `sync-file:` target appears inside the bracket
        and every target is a valid data-index file (`index.db` / `index.db.next`);
      - `"index:invalid"` otherwise (empty bracket or non-index file such as WAL/vlog),
        which never clears `sealNeedsIndexSync`, never sets `preMetaIndexSynced`,
        and fails `.metaSyncing`.
    - An UNCLOSED crash-truncated bracket at EOF that opened inside `.metaSyncing`
      (after `before-meta-sync` and before `after-meta-sync`) with no trailing cut
      events and no `sync-file:` target yet (or only `index.db.primary` targets)
      is classified `"index:primary"`. -/
private def classifyIndexSyncEvents (windowEvents : List String) : List ProtocolEvent :=
  let classifyClosed (sawSync allPrimary allData : Bool) : String :=
    if sawSync && allPrimary then primaryCapsuleIndexResource
    else if sawSync && allData then dataIndexResource
    else invalidIndexResource
  let flushMidStream (outRev : List ProtocolEvent) (bufRev : List ProtocolEvent)
      (sawSync allPrimary allData : Bool) : List ProtocolEvent :=
    let res := classifyClosed sawSync allPrimary allData
    let openEv : ProtocolEvent := { step := .beforeIndexDataSync, resource := res }
    bufRev ++ (openEv :: outRev)
  let (outRev, openBracket, _) :=
    windowEvents.foldl
      (fun (acc : List ProtocolEvent × Option (List ProtocolEvent × Bool × Bool × Bool × Bool) × Bool) ev =>
        let (outRev, openOpt, inMetaSync) := acc
        match extractCutEventFromTrace ev with
        | none =>
          match openOpt, extractSyncFileTarget ev with
          | some (bufRev, _, allPrimary, allData, openedInMetaSync), some target =>
            (outRev,
             some (bufRev, true,
                   allPrimary && isPrimaryCapsuleSyncTarget target,
                   allData && isDataIndexSyncTarget target,
                   openedInMetaSync),
             inMetaSync)
          | _, _ => (outRev, openOpt, inMetaSync)
        | some pe =>
          if pe.step == .beforeIndexDataSync && pe.resource == "index" then
            let outRev' :=
              match openOpt with
              | none => outRev
              | some (bufRev, sawSync, allPrimary, allData, _) =>
                flushMidStream outRev bufRev sawSync allPrimary allData
            (outRev', some ([], false, true, true, inMetaSync), inMetaSync)
          else if pe.step == .afterIndexDataSync && pe.resource == "index" then
            match openOpt with
            | none =>
              ({ step := .afterIndexDataSync, resource := invalidIndexResource } :: outRev, none, inMetaSync)
            | some (bufRev, sawSync, allPrimary, allData, _) =>
              let res := classifyClosed sawSync allPrimary allData
              let openEv : ProtocolEvent := { step := .beforeIndexDataSync, resource := res }
              let closeEv : ProtocolEvent := { step := .afterIndexDataSync, resource := res }
              (closeEv :: (bufRev ++ (openEv :: outRev)), none, inMetaSync)
          else if pe.step == .afterMetaSync then
            let outRev' :=
              match openOpt with
              | none => outRev
              | some (bufRev, sawSync, allPrimary, allData, _) =>
                flushMidStream outRev bufRev sawSync allPrimary allData
            (pe :: outRev', none, false)
          else
            let inMetaSync' := if pe.step == .beforeMetaSync then true else inMetaSync
            match openOpt with
            | none => (pe :: outRev, none, inMetaSync')
            | some (bufRev, sawSync, allPrimary, allData, openedInMetaSync) =>
              (outRev, some (pe :: bufRev, sawSync, allPrimary, allData, openedInMetaSync), inMetaSync'))
      ([], none, false)
  let finalRev :=
    match openBracket with
    | none => outRev
    | some (bufRev, sawSync, allPrimary, allData, openedInMetaSync) =>
      let res :=
        if (sawSync && allPrimary) || (openedInMetaSync && !sawSync && bufRev.isEmpty) then
          primaryCapsuleIndexResource
        else if sawSync && allData then
          dataIndexResource
        else
          invalidIndexResource
      let openEv : ProtocolEvent := { step := .beforeIndexDataSync, resource := res }
      bufRev ++ (openEv :: outRev)
  finalRev.reverse

/-- Linear-time partitioning of the active replay-window `operation_trace.json`
    `events` into individual publication rounds bounded by `cut:after-meta-sync:`
    markers while preserving resource labels and primary-vs-data index sync targets. -/
private def partitionEventRounds (events : List String) (replayWindow : String) : List (List ProtocolEvent) :=
  let cutEvents := classifyIndexSyncEvents (activeWindowRoundEvents events replayWindow)
  let (roundsRev, curRev) :=
    cutEvents.foldl (fun (acc : List (List ProtocolEvent) × List ProtocolEvent) pe =>
      let (doneRev, currentRev) := acc
      let currentRev' := pe :: currentRev
      if pe.step == .afterMetaSync then
        (currentRev'.reverse :: doneRev, [])
      else
        (doneRev, currentRev')) ([], [])
  let allRev := if curRev.isEmpty then roundsRev else curRev.reverse :: roundsRev
  allRev.reverse

private def checkRoundsWellOrdered (rounds : List (List ProtocolEvent)) : Bool :=
  rounds.all ProtocolEventsWellOrdered

private def hexCharVal? (c : Char) : Option Nat :=
  if '0' ≤ c && c ≤ '9' then some (c.toNat - '0'.toNat)
  else if 'a' ≤ c && c ≤ 'f' then some (10 + c.toNat - 'a'.toNat)
  else if 'A' ≤ c && c ≤ 'F' then some (10 + c.toNat - 'A'.toNat)
  else none

private def urlPathUnescapeChars : List Char → Option (List Char)
  | [] => some []
  | '%' :: h1 :: h2 :: rest =>
    match hexCharVal? h1, hexCharVal? h2, urlPathUnescapeChars rest with
    | some v1, some v2, some tail => some (Char.ofNat (v1 * 16 + v2) :: tail)
    | _, _, _ => none
  | '%' :: _ => none
  | c :: rest =>
    match urlPathUnescapeChars rest with
    | some tail => some (c :: tail)
    | none => none

private def urlPathUnescape (s : String) : Option String :=
  (urlPathUnescapeChars s.data).map String.mk

private def parseCutOccurrence (occStr : String) : Option Nat :=
  let digits :=
    if occStr.startsWith "+" then occStr.drop 1 else occStr
  if digits.isEmpty || !digits.data.all Char.isDigit then none
  else digits.toNat?

/-- Parse exact 4-component `cut/<name>/<cut-point>/<occ>` (matching
    `internal/powerlosscert/bundle.go:730-743`): URL-unescapes `<cut-point>`,
    allows optional leading `+` and zero-padding on decimal `<occ>`, and
    rejects extra `/` segments or empty `<name>` / `<cut-point>`. -/
private def parseCutIDAddress (cutID : String) : Option (String × Nat) :=
  match cutID.splitOn "/" with
  | ["cut", name, rawCutPoint, occStr] =>
    if name.isEmpty then none
    else
      match urlPathUnescape rawCutPoint, parseCutOccurrence occStr with
      | some cutPoint, some occ =>
        if cutPoint.isEmpty then none
        else some (cutPoint, occ)
      | _, _ => none
  | _ => none

/-- Extract the variant family token immediately following `"/variant/"` in
    `variant_id` (if present), matching `internal/powerlossoracle/variant.go`. -/
private def extractVariantFamilyFromID (variantID : String) : Option String :=
  match variantID.splitOn "/variant/" with
  | _ :: after :: _ => some ((after.splitOn "/").headD "")
  | _ => none

/-- Strict `expected_outcome` grammar matching `internal/powerlosscert/manifest.go:525-532`:
    returns `some false` for `"accepted:<non-empty>"`, `some true` for
    `"rejected:<non-empty>"`, and `none` otherwise. -/
private def parseExpectedOutcomeClass (outcome : String) : Option Bool :=
  if outcome.startsWith "accepted:" && outcome.length > "accepted:".length then
    some false
  else if outcome.startsWith "rejected:" && outcome.length > "rejected:".length then
    some true
  else
    none

/-- Exact port of `internal/powerlosscert/bundle.go:replayWindowCutCount`.
    Returns `.ok count` or `.error (violation, detail)`. -/
private def replayWindowCutCount (events : List String) (cutPoint replayWindow : String) :
    Except (String × String) Nat := do
  let cutPrefix := s!"cut:{cutPoint}:"
  let windowMarker := s!"replay-window:{replayWindow}"
  let mut matching : Nat := 0
  let mut markerCount : Nat := 0
  let mut inWindow : Bool := replayWindow.isEmpty
  for ev in events do
    if ev.startsWith "replay-window:" then
      if replayWindow.isEmpty then
        throw ("replay-window-marker-mismatch", "operation trace contains replay-window marker without declared replay_window")
      if ev != windowMarker then
        throw ("replay-window-marker-mismatch", s!"replay-window marker '{ev}' does not match '{windowMarker}'")
      markerCount := markerCount + 1
      if markerCount > 1 then
        throw ("replay-window-marker-mismatch", s!"duplicate replay-window marker '{windowMarker}'")
      inWindow := true
    else if inWindow && ev.startsWith cutPrefix then
      matching := matching + 1
  if !replayWindow.isEmpty && markerCount != 1 then
    throw ("replay-window-marker-mismatch", s!"expected exactly one replay-window marker '{windowMarker}', found {markerCount}")
  if matching == 0 then
    throw ("declared-cut-not-observed", s!"declared cut_point '{cutPoint}' was never observed in active trace window")
  return matching

private def parseProfileWALEnabled : String → Except String Bool
  | "command_wal_durable" => .ok true
  | "command_wal_relaxed" => .ok true
  | "no_wal_fast"         => .ok false
  | other                 => .error s!"unknown profile: {other}"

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

/-- Parses `expected_kv_by_prefix` / `observed_kv_by_prefix`. A present prefix
    mapped to JSON `null` is normalized to an empty map `{}` (matching Go
    `map[string]map[string]string` where a present nil inner map is distinct
    from an absent prefix). -/
private def parseKVMap (fields : List (String × Json)) (key : String) : Except String (List (String × List (String × String))) :=
  match findField fields key with
  | none | some .null => .ok []
  | some (.obj prefixes) =>
    prefixes.mapM fun (pfx, val) =>
      match val with
      | .null => .ok (pfx, [])
      | .obj kvs => do
        let entries ← kvs.mapM fun (k, v) =>
          match v.getStr? with
          | some s => .ok (k, s)
          | none => .error s!"expected string value for key '{k}' in '{key}'"
        .ok (pfx, entries)
      | _ => .error s!"expected object or null for prefix '{pfx}' in '{key}'"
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

private def parseProtocolCapsule (ctx : String) (expectedSlotID : Nat) (j : Json) : Except String ProtocolCapsule := do
  let fields ← requireObj ctx j
  let slotId ←
    match findField fields "slot_id" with
    | none | some .null => .ok expectedSlotID
    | some v => parseBoundedUint64 "slot_id" v
  if slotId != expectedSlotID then
    throw s!"{ctx}: field 'slot_id' must be {expectedSlotID} for physical slot position, got {slotId}"
  let valid ← parseOptBool fields "valid"
  let commitSeq ← parseOptUint64 fields "commit_seq"
  let durableSeq ← parseOptUint64 fields "durable_seq"
  let appliedLSN ← parseOptUint64 fields "applied_command_lsn"
  if valid && (durableSeq == 0 || durableSeq > commitSeq) then
    throw s!"{ctx}: valid capsule durable_seq={durableSeq} must satisfy 1 <= durable_seq <= commit_seq ({commitSeq})"
  return {
    slot := {
      slotId := slotId
      valid := valid
      commitSeq := commitSeq
      durableSeq := durableSeq
    }
    appliedCommandLSN := appliedLSN
  }

private def parseWALFrameModel (j : Json) : Except String WALFrame := do
  let fields ← requireObj "wal_frame" j
  let lsn ← parseOptUint64 fields "lsn"
  let lane ← parseOptUint64 fields "lane"
  let durable ← parseOptBool fields "durable"
  let incomplete ← parseOptBool fields "incomplete"
  let missingDeps ← parseOptBool fields "missing_deps"
  let payloadHash ← parseOptUint64 fields "payload_hash"
  return {
    lsn := lsn
    lane := lane
    durable := durable
    incomplete := incomplete
    missingDeps := missingDeps
    payloadHash := payloadHash
  }

private def renderCrashOutcome (durableAcks : List Nat) (o : CrashOutcome) : Json :=
  match o with
  | .rejected reason =>
    .obj [
      ("kind", .str "rejected"),
      ("reason", .str reason)
    ]
  | .accepted chosen replayed =>
    let lostAcks := durableAcks.filter fun ack =>
      !(ack ≤ chosen.appliedCommandLSN || replayed.any (fun p => p.1 == ack))
    .obj [
      ("kind", .str "accepted"),
      ("slot_id", .num (Int.ofNat chosen.slot.slotId)),
      ("commit_seq", .num (Int.ofNat chosen.slot.commitSeq)),
      ("durable_seq", .num (Int.ofNat chosen.slot.durableSeq)),
      ("applied_command_lsn", .num (Int.ofNat chosen.appliedCommandLSN)),
      ("replayed_lsns", .arr (replayed.map fun p => .num (Int.ofNat p.1))),
      ("durable_acks_preserved", .bool lostAcks.isEmpty),
      ("lost_durable_acks", .arr (lostAcks.map fun n => .num (Int.ofNat n)))
    ]

private def parseLivePagesByGenEntry (j : Json) : Except String (Nat × List Nat) := do
  let fields ← requireObj "live_pages_by_gen entry" j
  let gen ←
    match findField fields "gen" with
    | none => .error "missing required field 'gen' in live_pages_by_gen entry"
    | some v => parseBoundedUint64 "gen" v
  let pages ← parseNatList fields "pages"
  return (gen, pages)

private def parseLivePagesByGen (fields : List (String × Json)) (key : String) :
    Except String (List (Nat × List Nat)) :=
  match findField fields key with
  | none | some .null => .ok []
  | some (.arr xs) => xs.mapM parseLivePagesByGenEntry
  | some _ => .error s!"expected array for '{key}'"

private def parseOptTargetSlot (fields : List (String × Json)) : Except String (Option Nat) :=
  match findField fields "target_slot" with
  | none | some .null => .ok none
  | some v => do
    let n ← parseBoundedUint64 "target_slot" v
    if n == 0 || n == 1 then .ok (some n)
    else .error s!"field 'target_slot' must be 0 or 1, got {n}"

private def parseOptTornResource (fields : List (String × Json)) : Except String (Option Nat) :=
  match findField fields "torn_resource" with
  | none | some .null => .ok none
  | some v => do
    let n ← parseBoundedUint64 "torn_resource" v
    .ok (some n)

/-- Evaluates the formal `allowedCrashOutcomes` state machine directly over
    separate stable/dirty slots, `appliedCommandLSN` vs `durableSeq`,
    optional `target_slot`, optional `torn_resource`, and per-generation
    `live_pages_by_gen`. -/
private def handleEvalCrashCut (payload : Json) : Except String Json := do
  let fields ← requireObj "eval_crash_cut payload" payload
  let wbRaw ← parseOptStr fields "writeback_variant"
  let wb ←
    match CrashWriteback.normalize wbRaw with
    | some w => .ok w
    | none => .error s!"unknown writeback_variant: {wbRaw}"
  let stableRes ← parseNatList fields "stable_resources"
  let volatileRes ← parseNatList fields "volatile_resources"
  let stableA ←
    match findField fields "stable_slot_a" with
    | some v => parseProtocolCapsule "stable_slot_a" 0 v
    | none => .error "missing required field 'stable_slot_a'"
  let stableB ←
    match findField fields "stable_slot_b" with
    | some v => parseProtocolCapsule "stable_slot_b" 1 v
    | none => .error "missing required field 'stable_slot_b'"
  let dirtyA ←
    match findField fields "dirty_slot_a" with
    | some v => parseProtocolCapsule "dirty_slot_a" 0 v
    | none => .error "missing required field 'dirty_slot_a'"
  let dirtyB ←
    match findField fields "dirty_slot_b" with
    | some v => parseProtocolCapsule "dirty_slot_b" 1 v
    | none => .error "missing required field 'dirty_slot_b'"
  let targetSlot ← parseOptTargetSlot fields
  let tornResource ← parseOptTornResource fields
  if (wb == .targetMetaOnly || wb == .oneMissingDependency) &&
     targetSlot.isNone &&
     (dirtyA != stableA && dirtyB != stableB) then
    throw "ambiguous target_slot: both dirty_slot_a and dirty_slot_b differ from stable slots; pass explicit 'target_slot' (0 or 1)"
  let durableAcks ← parseNatList fields "durable_acks"
  let relaxedAcks ← parseNatList fields "relaxed_acks"
  let livePagesByGen ← parseLivePagesByGen fields "live_pages_by_gen"
  let reusedPages ← parseNatList fields "reused_pages"
  let walFrames ←
    match findField fields "wal_frames" with
    | none | some .null => .ok []
    | some (.arr xs) => xs.mapM parseWALFrameModel
    | some _ => .error "expected array for 'wal_frames'"
  let st : DiskState := {
    stableResources := stableRes
    volatileResources := volatileRes
    stableSlotA := stableA
    stableSlotB := stableB
    dirtySlotA := dirtyA
    dirtySlotB := dirtyB
    durableAcks := durableAcks
    relaxedAcks := relaxedAcks
    livePagesByGen := livePagesByGen
    reusedPages := reusedPages
    walFrames := walFrames
    targetSlot := targetSlot
    tornResource := tornResource
  }
  let outcomes := allowedCrashOutcomes st wb
  .ok (.obj [
    ("normalized_writeback", .str wb.canonicalName),
    ("outcomes", .arr (outcomes.map (renderCrashOutcome durableAcks)))
  ])

private def handleCheckObservedEvidence (payload : Json) : Except String Json := do
  let fields ← requireObj "check_observed_evidence payload" payload
  let _caseID ← parseOptStr fields "case_id"
  let profile ← parseOptStr fields "profile"
  let wbRaw ← parseOptStr fields "writeback_variant"
  let cutRaw ← parseOptStr fields "cut_point"
  let expectedOutcome ← parseOptStr fields "expected_outcome"
  let expectedTypedError ← parseOptStr fields "expected_typed_error"
  let expectedCutID ← parseOptStr fields "expected_cut_id"
  let expectedVariantID ← parseOptStr fields "expected_variant_id"
  let expectedReplayWindow ← parseOptStr fields "expected_replay_window"
  let observedCutID ← parseOptStr fields "observed_cut_id"
  let observedVariantID ← parseOptStr fields "observed_variant_id"
  let declaredCutPoint ← parseOptStr fields "declared_cut_point"
  let observedReplayWindow ← parseOptStr fields "observed_replay_window"
  let observedEventCount ← parseOptUint64 fields "observed_event_count"
  let _negativeControl ← parseOptBool fields "negative_control"
  let events ← parseStrList fields "events"
  let expRecFields ←
    match findField fields "expected_recovery" with
    | some r => requireObj "expected_recovery" r
    | none => .error "missing required field 'expected_recovery'"
  let recFields ←
    match findField fields "recovery" with
    | some r => requireObj "recovery" r
    | none => .error "missing required field 'recovery'"

  let walEnabled ← parseProfileWALEnabled profile
  let wb ←
    match CrashWriteback.normalize wbRaw with
    | some w => .ok w
    | none => .error s!"unknown writeback_variant: {wbRaw}"
  let _cut ←
    match ProtocolStep.parse cutRaw with
    | some c => .ok c
    | none => .error s!"unknown cut_point: {cutRaw}"

  let expRejected ← parseOptBool expRecFields "rejected"
  let expErrType ← parseOptStr expRecFields "error_type"
  let expCommitSeq ← parseOptUint64 expRecFields "commit_seq"
  let expAppliedLSN ← parseOptUint64 expRecFields "applied_lsn"

  let rejected ← parseOptBool recFields "rejected"
  let obsErrType ← parseOptStr recFields "error_type"
  let commitSeq ← parseOptUint64 recFields "commit_seq"
  let appliedLSN ← parseOptUint64 recFields "applied_lsn"
  let selectedSlot ← parseOptUint64 recFields "selected_slot"
  let durableRootCommitSeq ← parseOptUint64 recFields "durable_root_commit_seq"
  let durableRootDurableSeq ← parseOptUint64 recFields "durable_root_durable_seq"
  let slot0Seq ← parseOptUint64 recFields "slot0_commit_seq"
  let slot1Seq ← parseOptUint64 recFields "slot1_commit_seq"
  let durableWALLSN ← parseOptUint64 recFields "durable_wal_lsn"

  -- 1. Trace identity, recognized event kinds, replay-window occurrence count
  let traceErr : Option (String × String) :=
    if observedCutID.isEmpty || observedCutID != expectedCutID then
      some ("cut-id-mismatch", s!"observed_cut_id='{observedCutID}' want='{expectedCutID}'")
    else if observedVariantID.isEmpty || observedVariantID != expectedVariantID then
      some ("variant-id-mismatch", s!"observed_variant_id='{observedVariantID}' want='{expectedVariantID}'")
    else if (match extractVariantFamilyFromID observedVariantID with
      | none => wb != .syncedOnly
      | some rawFam =>
        match CrashWriteback.normalize rawFam with
        | some idWb => idWb != wb
        | none => true) then
      some ("variant-id-writeback-mismatch", s!"variant_id '{observedVariantID}' disagrees with writeback_variant '{wbRaw}' ({wb.canonicalName})")
    else if declaredCutPoint != cutRaw then
      some ("declared-cut-point-mismatch", s!"declared_cut_point='{declaredCutPoint}' want='{cutRaw}'")
    else if observedReplayWindow != expectedReplayWindow then
      some ("replay-window-mismatch", s!"observed_replay_window='{observedReplayWindow}' want='{expectedReplayWindow}'")
    else if !observedReplayWindow.isEmpty && observedReplayWindow != observedVariantID then
      some ("replay-window-variant-mismatch", s!"replay_window='{observedReplayWindow}' != variant_id='{observedVariantID}'")
    else if events.isEmpty then
      some ("empty-event-trace", "operation_trace events must not be empty")
    else
      match events.find? (fun ev => !isRecognizedTraceEvent ev) with
      | some badEv =>
        some ("unrecognized-trace-event", s!"unrecognized trace event '{badEv}'")
      | none =>
        match replayWindowCutCount events cutRaw observedReplayWindow with
        | .error (v, d) => some (v, d)
        | .ok matchingCount =>
          if matchingCount != observedEventCount then
            some ("observed-event-count-mismatch", s!"matching={matchingCount} observed_event_count={observedEventCount}")
          else
            match parseCutIDAddress observedCutID with
            | none =>
              some ("cut-id-format-invalid", s!"cut_id '{observedCutID}' is not a valid cut/<name>/<point>/<occ> address")
            | some (addrCut, occ) =>
              if addrCut != cutRaw then
                some ("cut-id-point-mismatch", s!"cut_id point '{addrCut}' != cut_point '{cutRaw}'")
              else if matchingCount != occ + 1 then
                some ("cut-id-occurrence-mismatch", s!"matching={matchingCount} want occurrence+1={occ + 1}")
              else
                none

  -- 2. Resource-scoped per-round fence ordering (scoped to active replay window)
  let rounds := partitionEventRounds events observedReplayWindow
  let fenceOK := checkRoundsWellOrdered rounds

  -- 3. Recovery contract & independent capsule/WAL verification
  let (slotOK, slotViolation, slotDetail) : (Bool × String × String) :=
    match parseExpectedOutcomeClass expectedOutcome with
    | none =>
      (false, "expected-outcome-invalid", s!"expected_outcome='{expectedOutcome}' must be 'accepted:<detail>' or 'rejected:<detail>'")
    | some expectRejected =>
      if expectRejected != expRejected then
        (false, "expected-outcome-contract-mismatch", s!"expected_outcome='{expectedOutcome}' disagrees with expected_recovery.rejected={expRejected}")
      else if expectRejected && (expectedTypedError.isEmpty || expectedTypedError == "none" || expErrType != expectedTypedError) then
        (false, "expected-typed-error-contract-mismatch", s!"rejected contract requires non-empty non-none expected_typed_error=='{expectedTypedError}' matching expected_recovery.error_type=='{expErrType}'")
      else if !expectRejected && (expectedTypedError != "none" || !expErrType.isEmpty) then
        (false, "expected-typed-error-on-accepted", s!"accepted contract requires expected_typed_error='none' (got '{expectedTypedError}') and empty expected_recovery.error_type (got '{expErrType}')")
      else if rejected then
        if !expectRejected then
          (false, "unexpected-rejection", "accepted expectation was rejected")
        else if commitSeq != 0 || appliedLSN != 0 then
          (false, "rejected-nonzero-state", "rejected recovery reported non-zero commit_seq or applied_lsn")
        else if expCommitSeq != 0 || expAppliedLSN != 0 then
          (false, "expected-rejected-nonzero-state", "expected_recovery for rejected outcome has non-zero commit_seq or applied_lsn")
        else if obsErrType.isEmpty then
          (false, "rejection-error-type-missing", "rejected recovery missing observed error_type")
        else if obsErrType != expectedTypedError then
          (false, "rejection-error-type-mismatch", s!"observed error_type='{obsErrType}' want='{expectedTypedError}'")
        else
          (true, "", "")
      else
        if expectRejected then
          (false, "expected-rejection-not-observed", "expected rejected outcome but recovery succeeded")
        else if !obsErrType.isEmpty then
          (false, "unexpected-error-type-on-accepted", s!"accepted recovery reported non-empty error_type='{obsErrType}'")
        else if durableRootDurableSeq == 0 || durableRootDurableSeq > durableRootCommitSeq then
          (false, "durable-root-durable-seq-invalid", s!"durable_root.durable_seq={durableRootDurableSeq} must satisfy 1 <= durable_seq <= durable_root.commit_seq ({durableRootCommitSeq})")
        else
          let slot0Dur := if selectedSlot == 0 then durableRootDurableSeq else slot0Seq
          let slot1Dur := if selectedSlot == 1 then durableRootDurableSeq else slot1Seq
          let slot0 : CapsuleSlot := { slotId := 0, valid := slot0Seq != 0, commitSeq := slot0Seq, durableSeq := slot0Dur }
          let slot1 : CapsuleSlot := { slotId := 1, valid := slot1Seq != 0, commitSeq := slot1Seq, durableSeq := slot1Dur }
          match selectCapsule slot0 slot1 with
          | none =>
            (false, "capsule-selection-failed", s!"selectCapsule returned none for slot0={slot0Seq} slot1={slot1Seq}")
          | some chosen =>
            if chosen.slotId != selectedSlot then
              (false, "selected-slot-mismatch", s!"selected_slot={selectedSlot} want={chosen.slotId} (slot0={slot0Seq} slot1={slot1Seq})")
            else if chosen.commitSeq != durableRootCommitSeq then
              (false, "durable-root-commit-seq-mismatch", s!"durable_root.commit_seq={durableRootCommitSeq} want={chosen.commitSeq}")
            else if chosen.durableSeq != durableRootDurableSeq then
              (false, "durable-root-durable-seq-invalid", s!"chosen.durable_seq={chosen.durableSeq} want={durableRootDurableSeq}")
            else if commitSeq < durableRootCommitSeq then
              (false, "commit-seq-behind-durable-root", s!"commit_seq={commitSeq} < durable_root.commit_seq={durableRootCommitSeq}")
            else if walEnabled && appliedLSN < durableWALLSN then
              (false, "applied-lsn-behind-durable-wal", s!"applied_lsn={appliedLSN} < durable_wal_lsn={durableWALLSN}")
            else if commitSeq != expCommitSeq then
              (false, "commit-seq-contract-mismatch", s!"commit_seq={commitSeq} want expected_recovery.commit_seq={expCommitSeq}")
            else if appliedLSN != expAppliedLSN then
              (false, "applied-lsn-contract-mismatch", s!"applied_lsn={appliedLSN} want expected_recovery.applied_lsn={expAppliedLSN}")
            else
              (true, "", "")

  let (finalValid, finalViolation, finalDetail) :=
    match traceErr with
    | some (v, d) => (false, v, d)
    | none =>
      if !slotOK then
        (false, slotViolation, slotDetail)
      else if !fenceOK then
        (false, "protocol-fence-order-violation", "meta write preceded completion of index or resource-scoped dependency file sync")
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
  | "eval_crash_cut" => handleEvalCrashCut payload
  | "check_observed_evidence" => handleCheckObservedEvidence payload
  | _ => .error s!"unsupported crash_protocol op: {op}"

end TreeDBProofs

#print axioms TreeDBProofs.diskState_durableAck_append_preserves_wf
#print axioms TreeDBProofs.crash_cut_preserves_durable_acks
#print axioms TreeDBProofs.crash_cut_never_selects_incomplete_generation
#print axioms TreeDBProofs.crash_cut_relaxed_loss_is_suffix_only
#print axioms TreeDBProofs.crash_protocol_rejects_early_meta_or_reuse_violation
