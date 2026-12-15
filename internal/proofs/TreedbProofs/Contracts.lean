/-
  TreeDB Dependency Fencing, Snapshot Retention & Observed Swizzle Guard Proofs
  =============================================================================
  Models abstract protocol contracts for durable dependency fencing
  (`internal/rootpublication/durable_format_v1.go`, `engine/db/durable_root_recovery.go`),
  stateful multi-domain 2-way set-associative route cache + swizzle guard
  (`internal/pager/pager.go`, `internal/tree/internal_route_cache.go`), and
  snapshot pin / freelist generation page retention
  (`engine/db/snapshot_pins.go`, `internal/freelist/generation_snapshot_v1.go`).
-/

import TreedbProofs.OracleJSON

namespace TreeDBProofs

/-! ## Dependency Fencing, Snapshot Retention & Observed Swizzle Guard -/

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

/-! ## Model A: Multi-Domain 2-Way Set-Associative Route Cache & Swizzle Guard -/

/-- Exact Fibonacci hash slot function matching `internal/pager/pager.go`
    (`((pageID * 11400714819323198485) >> 51) & 8191`). -/
def routeSlot (pageId : Nat) : Nat :=
  ((UInt64.ofNat pageId * 11400714819323198485) >>> 51).toNat % 8192

/-- Immutable-header cached internal route entry with bounded 2-parent back-link
    cap matching `pager.InternalRouteEntry`. -/
structure CachedRouteEntry where
  entryId        : Nat
  domainId       : Nat
  pageId         : Nat
  epoch          : Nat
  contentVersion : Nat
  invalidated    : Bool
  swizzledChild  : Option Nat
  parentLink0    : Option Nat
  parentLink1    : Option Nat
  deriving DecidableEq, Repr

/-- One 2-way set in a pager's `internalRouteCache` (`pager.go:201-206`). -/
structure RouteSet where
  way0      : Option Nat
  way1      : Option Nat
  victimBit : Bool
  deriving DecidableEq, Repr

def RouteSet.empty : RouteSet :=
  { way0 := none, way1 := none, victimBit := false }

/-- Per-domain (per-local-`Pager`) route cache state. -/
structure DomainRouteCache where
  routeEpoch : Nat
  sets       : Nat → RouteSet

def DomainRouteCache.empty : DomainRouteCache :=
  { routeEpoch := 0, sets := fun _ => RouteSet.empty }

/-- Multi-domain 2-way set-associative route cache transition system. -/
structure RouteCacheModel where
  domains      : Nat → DomainRouteCache
  entries      : Nat → Option CachedRouteEntry
  nextEntryId  : Nat
  liveVersions : Nat → Nat → Option Nat

def RouteCacheModel.empty : RouteCacheModel :=
  { domains      := fun _ => DomainRouteCache.empty
    entries      := fun _ => none
    nextEntryId  := 0
    liveVersions := fun _ _ => none }

inductive RouteOp where
  | put (domainId pageId contentVersion : Nat)
  | invalidate (domainId pageId : Nat)
  | clear (domainId : Nat)
  | install (parentEntryId childEntryId : Nat)
  | follow (parentEntryId expectedDomainId expectedPageId : Nat)
  deriving DecidableEq, Repr

inductive RouteStepResult where
  | put (entryId : Nat) (evictedEntryId : Option Nat) (epoch : Nat)
  | invalidate (evictedEntryId : Option Nat)
  | clear (epoch : Nat)
  | install (installed : Bool)
  | follow (hit : Bool) (childEntryId : Option Nat) (contentVersion : Option Nat)
  deriving DecidableEq, Repr

private def updateEntry (st : RouteCacheModel) (eid : Nat) (e : CachedRouteEntry) : RouteCacheModel :=
  { st with entries := fun id => if id == eid then some e else st.entries id }

private def unlinkParentFromChild (st : RouteCacheModel) (parentId childId : Nat) : RouteCacheModel :=
  match st.entries childId with
  | none => st
  | some child =>
    let p0 := if child.parentLink0 == some parentId then none else child.parentLink0
    let p1 := if child.parentLink1 == some parentId then none else child.parentLink1
    updateEntry st childId { child with parentLink0 := p0, parentLink1 := p1 }

private def clearParentSwizzle (st : RouteCacheModel) (parentId childId : Nat) : RouteCacheModel :=
  match st.entries parentId with
  | none => st
  | some parent =>
    if parent.swizzledChild == some childId then
      updateEntry st parentId { parent with swizzledChild := none }
    else
      st

/-- Symmetrically invalidates `eid` and detaches both incoming parent links and
    outgoing child back-links, matching `InternalRouteEntry.Invalidate()`. -/
def RouteCacheModel.invalidateEntry (st : RouteCacheModel) (eid : Nat) : RouteCacheModel :=
  match st.entries eid with
  | none => st
  | some e =>
    let st1 := match e.parentLink0 with
      | some p0 => clearParentSwizzle st p0 eid
      | none => st
    let st2 := match e.parentLink1 with
      | some p1 => clearParentSwizzle st1 p1 eid
      | none => st1
    let st3 := match e.swizzledChild with
      | some c => unlinkParentFromChild st2 eid c
      | none => st2
    match st3.entries eid with
    | none => st3
    | some eCur =>
      updateEntry st3 eid { eCur with
        invalidated := true
        swizzledChild := none
        parentLink0 := none
        parentLink1 := none }

private def wayMatchesPage (entries : Nat → Option CachedRouteEntry) (way : Option Nat) (pageId : Nat) : Bool :=
  match way with
  | some id =>
    match entries id with
    | some e => e.pageId == pageId
    | none => false
  | none => false

private def putRouteEvict (entries : Nat → Option CachedRouteEntry) (set : RouteSet)
    (pageId newId : Nat) : Option Nat × RouteSet :=
  if wayMatchesPage entries set.way0 pageId then
    (set.way0, { set with way0 := some newId })
  else if wayMatchesPage entries set.way1 pageId then
    (set.way1, { set with way1 := some newId })
  else if set.way0.isNone then
    (none, { set with way0 := some newId })
  else if set.way1.isNone then
    (none, { set with way1 := some newId })
  else
    let nextVictim := !set.victimBit
    if nextVictim then
      (set.way1, { set with way1 := some newId, victimBit := true })
    else
      (set.way0, { set with way0 := some newId, victimBit := false })

/-- Stores a fresh route entry in domain `domainId`'s 2-way set for `pageId`,
    toggling `victimBit := !victimBit` BEFORE indexing on 3-way eviction
    (matching `pager.go:2147-2152`) and invalidating the replaced/evicted entry. -/
def RouteCacheModel.putRoute (st : RouteCacheModel) (domainId pageId contentVersion : Nat) :
    RouteCacheModel × RouteStepResult :=
  let dom := st.domains domainId
  let epoch := dom.routeEpoch
  let slot := routeSlot pageId
  let set := dom.sets slot
  let newId := st.nextEntryId
  let newEntry : CachedRouteEntry :=
    { entryId := newId
      domainId := domainId
      pageId := pageId
      epoch := epoch
      contentVersion := contentVersion
      invalidated := false
      swizzledChild := none
      parentLink0 := none
      parentLink1 := none }
  let evPair := putRouteEvict st.entries set pageId newId
  let st1 := match evPair.1 with
    | some evId => st.invalidateEntry evId
    | none => st
  let newDom : DomainRouteCache :=
    { dom with sets := fun s => if s == slot then evPair.2 else dom.sets s }
  let st2 : RouteCacheModel :=
    { domains := fun d => if d == domainId then newDom else st1.domains d
      entries := fun id => if id == newId then some newEntry else st1.entries id
      nextEntryId := newId + 1
      liveVersions := fun d p =>
        if d == domainId && p == pageId then some contentVersion else st1.liveVersions d p }
  (st2, .put newId evPair.1 epoch)

/-- Evicts and invalidates any cached entry for `pageId` in `domainId`,
    matching `Pager.InvalidateInternalRoute`. -/
def RouteCacheModel.invalidateRoute (st : RouteCacheModel) (domainId pageId : Nat) :
    RouteCacheModel × RouteStepResult :=
  let dom := st.domains domainId
  let slot := routeSlot pageId
  let set := dom.sets slot
  let m0 := wayMatchesPage st.entries set.way0 pageId
  let m1 := wayMatchesPage st.entries set.way1 pageId
  let (st1, way0', ev0) :=
    if m0 then
      match set.way0 with
      | some id0 => (st.invalidateEntry id0, none, some id0)
      | none => (st, none, none)
    else
      (st, set.way0, none)
  let (st2, way1', ev1) :=
    if m1 then
      match set.way1 with
      | some id1 => (st1.invalidateEntry id1, none, some id1)
      | none => (st1, none, none)
    else
      (st1, set.way1, none)
  let evicted := match ev0 with | some _ => ev0 | none => ev1
  let newSet := { set with way0 := way0', way1 := way1' }
  let newDom := { dom with sets := fun s => if s == slot then newSet else dom.sets s }
  let st3 := { st2 with domains := fun d => if d == domainId then newDom else st2.domains d }
  (st3, .invalidate evicted)

/-- Drops all cached sets in `domainId` and increments its `routeEpoch`,
    matching `Pager.ClearInternalRouteCache`. -/
def RouteCacheModel.clearCache (st : RouteCacheModel) (domainId : Nat) :
    RouteCacheModel × RouteStepResult :=
  let newEpoch := (st.domains domainId).routeEpoch + 1
  let newDom : DomainRouteCache := { routeEpoch := newEpoch, sets := fun _ => RouteSet.empty }
  let st1 := { st with domains := fun d => if d == domainId then newDom else st.domains d }
  (st1, .clear newEpoch)

/-- Installs a swizzled child pointer from `parentId` to `childId`, enforcing
    same-domain isolation, current-epoch validity, empty parent slot, and the
    bounded 2-parent back-link cap (`InternalRouteEntry.SwizzleChild`). -/
def RouteCacheModel.installSwizzle (st : RouteCacheModel) (parentId childId : Nat) :
    RouteCacheModel × RouteStepResult :=
  match st.entries parentId, st.entries childId with
  | some parent, some child =>
    let curEpoch := (st.domains parent.domainId).routeEpoch
    if parent.domainId != child.domainId ||
       parent.invalidated || parent.epoch != curEpoch ||
       child.invalidated || child.epoch != curEpoch ||
       parent.swizzledChild.isSome then
      (st, .install false)
    else
      let already := child.parentLink0 == some parentId || child.parentLink1 == some parentId
      let childUpdated? : Option CachedRouteEntry :=
        if already then
          some child
        else if child.parentLink0.isNone then
          some { child with parentLink0 := some parentId }
        else if child.parentLink1.isNone then
          some { child with parentLink1 := some parentId }
        else
          none
      match childUpdated? with
      | none => (st, .install false)
      | some child' =>
        let st1 := updateEntry st childId child'
        match st1.entries parentId with
        | none => (st, .install false)
        | some parent' =>
          let st2 := updateEntry st1 parentId { parent' with swizzledChild := some childId }
          (st2, .install true)
  | _, _ => (st, .install false)

/-- Follows a swizzled pointer from `parentId` expecting `(expectedDomainId,
    expectedPageId)`, validating domain, non-invalidation, current epoch, and
    page ID, and clearing stale links on failure (`Tree.descendCachedInternalRoutes`). -/
def RouteCacheModel.followSwizzle (st : RouteCacheModel)
    (parentId expectedDomainId expectedPageId : Nat) : RouteCacheModel × RouteStepResult :=
  match st.entries parentId with
  | none => (st, .follow false none none)
  | some parent =>
    match parent.swizzledChild with
    | none => (st, .follow false none none)
    | some childId =>
      match st.entries childId with
      | none => (st, .follow false none none)
      | some child =>
        let curEpoch := (st.domains parent.domainId).routeEpoch
        if parent.domainId == expectedDomainId &&
           child.domainId == parent.domainId &&
           !child.invalidated &&
           child.epoch == curEpoch &&
           child.pageId == expectedPageId then
          (st, .follow true (some child.entryId) (some child.contentVersion))
        else
          let st1 := clearParentSwizzle st parentId childId
          let st2 := unlinkParentFromChild st1 parentId childId
          (st2, .follow false none none)

def RouteCacheModel.step (st : RouteCacheModel) (op : RouteOp) :
    RouteCacheModel × RouteStepResult :=
  match op with
  | .put d p v => st.putRoute d p v
  | .invalidate d p => st.invalidateRoute d p
  | .clear d => st.clearCache d
  | .install p c => st.installSwizzle p c
  | .follow p d pg => st.followSwizzle p d pg

def RouteCacheModel.runTrace (st : RouteCacheModel) : List RouteOp → RouteCacheModel × List RouteStepResult
  | [] => (st, [])
  | op :: rest =>
    let (st1, res) := st.step op
    let (st2, results) := st1.runTrace rest
    (st2, res :: results)

/-! ### Invariant Proofs for Model A (`RouteCacheModel`) -/

private structure RouteCacheWF (st : RouteCacheModel) : Prop where
  idBound : ∀ id e, st.entries id = some e → id < st.nextEntryId
  wayBound : ∀ d s id,
    (((st.domains d).sets s).way0 = some id ∨ ((st.domains d).sets s).way1 = some id) →
    id < st.nextEntryId
  epochBound : ∀ id e, st.entries id = some e → e.epoch ≤ (st.domains e.domainId).routeEpoch
  inSet : ∀ id e, st.entries id = some e →
    e.invalidated = false →
    e.epoch = (st.domains e.domainId).routeEpoch →
    let set := (st.domains e.domainId).sets (routeSlot e.pageId)
    set.way0 = some id ∨ set.way1 = some id
  liveMatch : ∀ id e, st.entries id = some e →
    e.invalidated = false →
    e.epoch = (st.domains e.domainId).routeEpoch →
    st.liveVersions e.domainId e.pageId = some e.contentVersion
  distinctWays : ∀ d s id0 id1 e0 e1,
    ((st.domains d).sets s).way0 = some id0 →
    ((st.domains d).sets s).way1 = some id1 →
    st.entries id0 = some e0 →
    st.entries id1 = some e1 →
    e0.pageId ≠ e1.pageId

private theorem routeCacheWF_empty : RouteCacheWF RouteCacheModel.empty := by
  refine ⟨?_, ?_, ?_, ?_, ?_, ?_⟩
  · intro id e h; simp [RouteCacheModel.empty] at h
  · intro d s id h; simp [RouteCacheModel.empty, DomainRouteCache.empty, RouteSet.empty] at h
  · intro id e h; simp [RouteCacheModel.empty] at h
  · intro id e h; simp [RouteCacheModel.empty] at h
  · intro id e h; simp [RouteCacheModel.empty] at h
  · intro d s id0 id1 e0 e1 h0; simp [RouteCacheModel.empty, DomainRouteCache.empty, RouteSet.empty] at h0

private theorem routeCacheWF_update_links (st : RouteCacheModel) (hWF : RouteCacheWF st)
    (eid : Nat) (eOld eNew : CachedRouteEntry)
    (hLookup : st.entries eid = some eOld)
    (hDom : eNew.domainId = eOld.domainId)
    (hPage : eNew.pageId = eOld.pageId)
    (hEpoch : eNew.epoch = eOld.epoch)
    (hVer : eNew.contentVersion = eOld.contentVersion)
    (hInv : eNew.invalidated = eOld.invalidated) :
    RouteCacheWF (updateEntry st eid eNew) := by
  refine ⟨?_, hWF.wayBound, ?_, ?_, ?_, ?_⟩
  · intro id e h
    simp only [updateEntry] at h
    split at h
    · rename_i heq; simp only [beq_iff_eq] at heq; subst id
      exact hWF.idBound eid eOld hLookup
    · exact hWF.idBound id e h
  · intro id e h
    simp only [updateEntry] at h ⊢
    split at h
    · cases h; rw [hEpoch, hDom]; exact hWF.epochBound eid eOld hLookup
    · exact hWF.epochBound id e h
  · intro id e h hI hE
    simp only [updateEntry] at h ⊢
    split at h
    · rename_i heq; simp only [beq_iff_eq] at heq; subst id; cases h
      rw [hDom, hPage]
      exact hWF.inSet eid eOld hLookup (hInv ▸ hI) (by rw [← hEpoch, ← hDom]; exact hE)
    · exact hWF.inSet id e h hI hE
  · intro id e h hI hE
    simp only [updateEntry] at h ⊢
    split at h
    · rename_i heq; simp only [beq_iff_eq] at heq; subst id; cases h
      rw [hDom, hPage, hVer]
      exact hWF.liveMatch eid eOld hLookup (hInv ▸ hI) (by rw [← hEpoch, ← hDom]; exact hE)
    · exact hWF.liveMatch id e h hI hE
  · intro d s id0 id1 e0 e1 hw0 hw1 he0 he1
    simp only [updateEntry] at hw0 hw1 he0 he1
    have hp0 : ∃ e0', st.entries id0 = some e0' ∧ e0.pageId = e0'.pageId := by
      split at he0
      · rename_i heq; simp only [beq_iff_eq] at heq; subst heq; cases he0
        exact ⟨eOld, hLookup, hPage⟩
      · exact ⟨e0, he0, rfl⟩
    have hp1 : ∃ e1', st.entries id1 = some e1' ∧ e1.pageId = e1'.pageId := by
      split at he1
      · rename_i heq; simp only [beq_iff_eq] at heq; subst heq; cases he1
        exact ⟨eOld, hLookup, hPage⟩
      · exact ⟨e1, he1, rfl⟩
    rcases hp0 with ⟨e0', h0', hp0eq⟩
    rcases hp1 with ⟨e1', h1', hp1eq⟩
    rw [hp0eq, hp1eq]
    exact hWF.distinctWays d s id0 id1 e0' e1' hw0 hw1 h0' h1'

private theorem unlinkParentFromChild_preserves_meta (st : RouteCacheModel) (p c id : Nat) :
    (unlinkParentFromChild st p c).domains = st.domains ∧
    (unlinkParentFromChild st p c).nextEntryId = st.nextEntryId ∧
    (unlinkParentFromChild st p c).liveVersions = st.liveVersions ∧
    (∀ e, (unlinkParentFromChild st p c).entries id = some e →
      ∃ eOld, st.entries id = some eOld ∧
        e.domainId = eOld.domainId ∧ e.pageId = eOld.pageId ∧
        e.epoch = eOld.epoch ∧ e.contentVersion = eOld.contentVersion ∧
        e.invalidated = eOld.invalidated) ∧
    (∀ eOld, st.entries id = some eOld →
      ∃ e, (unlinkParentFromChild st p c).entries id = some e ∧
        e.domainId = eOld.domainId ∧ e.pageId = eOld.pageId ∧
        e.epoch = eOld.epoch ∧ e.contentVersion = eOld.contentVersion ∧
        e.invalidated = eOld.invalidated) := by
  unfold unlinkParentFromChild
  cases hc : st.entries c with
  | none =>
    exact ⟨rfl, rfl, rfl, fun e h => ⟨e, h, rfl, rfl, rfl, rfl, rfl⟩,
           fun e h => ⟨e, h, rfl, rfl, rfl, rfl, rfl⟩⟩
  | some ch =>
    refine ⟨rfl, rfl, rfl, ?_, ?_⟩
    · intro e h
      simp only [updateEntry] at h
      split at h
      · rename_i heq; simp only [beq_iff_eq] at heq; subst heq; cases h
        exact ⟨ch, hc, rfl, rfl, rfl, rfl, rfl⟩
      · exact ⟨e, h, rfl, rfl, rfl, rfl, rfl⟩
    · intro eOld h
      simp only [updateEntry]
      split
      · rename_i heq; simp only [beq_iff_eq] at heq; subst heq
        rw [hc] at h; cases h
        exact ⟨_, rfl, rfl, rfl, rfl, rfl, rfl⟩
      · exact ⟨eOld, h, rfl, rfl, rfl, rfl, rfl⟩

private theorem clearParentSwizzle_preserves_meta (st : RouteCacheModel) (p c id : Nat) :
    (clearParentSwizzle st p c).domains = st.domains ∧
    (clearParentSwizzle st p c).nextEntryId = st.nextEntryId ∧
    (clearParentSwizzle st p c).liveVersions = st.liveVersions ∧
    (∀ e, (clearParentSwizzle st p c).entries id = some e →
      ∃ eOld, st.entries id = some eOld ∧
        e.domainId = eOld.domainId ∧ e.pageId = eOld.pageId ∧
        e.epoch = eOld.epoch ∧ e.contentVersion = eOld.contentVersion ∧
        e.invalidated = eOld.invalidated) ∧
    (∀ eOld, st.entries id = some eOld →
      ∃ e, (clearParentSwizzle st p c).entries id = some e ∧
        e.domainId = eOld.domainId ∧ e.pageId = eOld.pageId ∧
        e.epoch = eOld.epoch ∧ e.contentVersion = eOld.contentVersion ∧
        e.invalidated = eOld.invalidated) := by
  unfold clearParentSwizzle
  cases hp : st.entries p with
  | none =>
    exact ⟨rfl, rfl, rfl, fun e h => ⟨e, h, rfl, rfl, rfl, rfl, rfl⟩,
           fun e h => ⟨e, h, rfl, rfl, rfl, rfl, rfl⟩⟩
  | some par =>
    by_cases hsw : (par.swizzledChild == some c) = true
    · simp only [hsw, ↓reduceIte]
      refine ⟨rfl, rfl, rfl, ?_, ?_⟩
      · intro e h
        simp only [updateEntry] at h
        split at h
        · rename_i heq; simp only [beq_iff_eq] at heq; subst id; cases h
          exact ⟨par, hp, rfl, rfl, rfl, rfl, rfl⟩
        · exact ⟨e, h, rfl, rfl, rfl, rfl, rfl⟩
      · intro eOld h
        simp only [updateEntry]
        split
        · rename_i heq; simp only [beq_iff_eq] at heq; subst id
          rw [hp] at h; cases h
          exact ⟨_, rfl, rfl, rfl, rfl, rfl, rfl⟩
        · exact ⟨eOld, h, rfl, rfl, rfl, rfl, rfl⟩
    · simp only [Bool.not_eq_true] at hsw
      dsimp only
      rw [if_neg (by simp [hsw])]
      exact ⟨rfl, rfl, rfl, fun e h => ⟨e, h, rfl, rfl, rfl, rfl, rfl⟩,
             fun e h => ⟨e, h, rfl, rfl, rfl, rfl, rfl⟩⟩

private theorem invalidateEntry_props (st : RouteCacheModel) (eid : Nat) :
    (st.invalidateEntry eid).domains = st.domains ∧
    (st.invalidateEntry eid).nextEntryId = st.nextEntryId ∧
    (st.invalidateEntry eid).liveVersions = st.liveVersions ∧
    (∀ id e, (st.invalidateEntry eid).entries id = some e →
      ∃ eOld, st.entries id = some eOld ∧
        e.domainId = eOld.domainId ∧ e.pageId = eOld.pageId ∧
        e.epoch = eOld.epoch ∧ e.contentVersion = eOld.contentVersion ∧
        (id = eid → e.invalidated = true) ∧
        (id ≠ eid → e.invalidated = eOld.invalidated)) := by
  unfold RouteCacheModel.invalidateEntry
  cases he : st.entries eid with
  | none =>
    refine ⟨rfl, rfl, rfl, fun id e h => ⟨e, h, rfl, rfl, rfl, rfl, ?_, fun _ => rfl⟩⟩
    intro hid; subst hid; rw [he] at h; cases h
  | some target =>
    dsimp only
    let st1 := match target.parentLink0 with
      | some p0 => clearParentSwizzle st p0 eid
      | none => st
    let st2 := match target.parentLink1 with
      | some p1 => clearParentSwizzle st1 p1 eid
      | none => st1
    let st3 := match target.swizzledChild with
      | some c => unlinkParentFromChild st2 eid c
      | none => st2
    have h1 : st1.domains = st.domains ∧ st1.nextEntryId = st.nextEntryId ∧ st1.liveVersions = st.liveVersions ∧
        (∀ id e, st1.entries id = some e → ∃ eOld, st.entries id = some eOld ∧
          e.domainId = eOld.domainId ∧ e.pageId = eOld.pageId ∧
          e.epoch = eOld.epoch ∧ e.contentVersion = eOld.contentVersion ∧ e.invalidated = eOld.invalidated) := by
      cases hp0 : target.parentLink0 with
      | none =>
        exact ⟨by simp [st1, hp0], by simp [st1, hp0], by simp [st1, hp0],
               fun id e h => by simp only [st1, hp0] at h; exact ⟨e, h, rfl, rfl, rfl, rfl, rfl⟩⟩
      | some p0 =>
        have hm := clearParentSwizzle_preserves_meta st p0 eid
        exact ⟨by simp only [st1, hp0]; exact (hm 0).1,
               by simp only [st1, hp0]; exact (hm 0).2.1,
               by simp only [st1, hp0]; exact (hm 0).2.2.1,
               fun id e h => by simp only [st1, hp0] at h; exact (hm id).2.2.2.1 e h⟩
    have h2 : st2.domains = st1.domains ∧ st2.nextEntryId = st1.nextEntryId ∧ st2.liveVersions = st1.liveVersions ∧
        (∀ id e, st2.entries id = some e → ∃ eOld, st1.entries id = some eOld ∧
          e.domainId = eOld.domainId ∧ e.pageId = eOld.pageId ∧
          e.epoch = eOld.epoch ∧ e.contentVersion = eOld.contentVersion ∧ e.invalidated = eOld.invalidated) := by
      cases hp1 : target.parentLink1 with
      | none =>
        exact ⟨by simp [st2, hp1], by simp [st2, hp1], by simp [st2, hp1],
               fun id e h => by simp only [st2, hp1] at h; exact ⟨e, h, rfl, rfl, rfl, rfl, rfl⟩⟩
      | some p1 =>
        have hm := clearParentSwizzle_preserves_meta st1 p1 eid
        exact ⟨by simp only [st2, hp1]; exact (hm 0).1,
               by simp only [st2, hp1]; exact (hm 0).2.1,
               by simp only [st2, hp1]; exact (hm 0).2.2.1,
               fun id e h => by simp only [st2, hp1] at h; exact (hm id).2.2.2.1 e h⟩
    have h3 : st3.domains = st2.domains ∧ st3.nextEntryId = st2.nextEntryId ∧ st3.liveVersions = st2.liveVersions ∧
        (∀ id e, st3.entries id = some e → ∃ eOld, st2.entries id = some eOld ∧
          e.domainId = eOld.domainId ∧ e.pageId = eOld.pageId ∧
          e.epoch = eOld.epoch ∧ e.contentVersion = eOld.contentVersion ∧ e.invalidated = eOld.invalidated) := by
      cases hc : target.swizzledChild with
      | none =>
        exact ⟨by simp [st3, hc], by simp [st3, hc], by simp [st3, hc],
               fun id e h => by simp only [st3, hc] at h; exact ⟨e, h, rfl, rfl, rfl, rfl, rfl⟩⟩
      | some c =>
        have hm := unlinkParentFromChild_preserves_meta st2 eid c
        exact ⟨by simp only [st3, hc]; exact (hm 0).1,
               by simp only [st3, hc]; exact (hm 0).2.1,
               by simp only [st3, hc]; exact (hm 0).2.2.1,
               fun id e h => by simp only [st3, hc] at h; exact (hm id).2.2.2.1 e h⟩
    have hChain : ∀ id e, st3.entries id = some e → ∃ eOld, st.entries id = some eOld ∧
        e.domainId = eOld.domainId ∧ e.pageId = eOld.pageId ∧
        e.epoch = eOld.epoch ∧ e.contentVersion = eOld.contentVersion ∧ e.invalidated = eOld.invalidated := by
      intro id e h
      rcases h3.2.2.2 id e h with ⟨e2, he2, hd2, hp2, hep2, hv2, hi2⟩
      rcases h2.2.2.2 id e2 he2 with ⟨e1, he1, hd1, hp1, hep1, hv1, hi1⟩
      rcases h1.2.2.2 id e1 he1 with ⟨e0, he0, hd0, hp0, hep0, hv0, hi0⟩
      exact ⟨e0, he0, by omega, by omega, by omega, by omega, by rw [hi2, hi1, hi0]⟩
    cases hcur : st3.entries eid with
    | none =>
      refine ⟨by rw [h3.1, h2.1, h1.1], by rw [h3.2.1, h2.2.1, h1.2.1], by rw [h3.2.2.1, h2.2.2.1, h1.2.2.1], ?_⟩
      intro id e h
      rcases hChain id e h with ⟨eOld, hOld, hd, hp, hep, hv, hi⟩
      refine ⟨eOld, hOld, hd, hp, hep, hv, ?_, fun _ => hi⟩
      intro hid; subst hid; rw [hcur] at h; cases h
    | some eCur =>
      refine ⟨by simp only [updateEntry]; rw [h3.1, h2.1, h1.1],
              by simp only [updateEntry]; rw [h3.2.1, h2.2.1, h1.2.1],
              by simp only [updateEntry]; rw [h3.2.2.1, h2.2.2.1, h1.2.2.1], ?_⟩
      intro id e h
      simp only [updateEntry] at h
      split at h
      · rename_i heq; simp only [beq_iff_eq] at heq; subst id; cases h
        rcases hChain eid eCur hcur with ⟨eOld, hOld, hd, hp, hep, hv, _⟩
        exact ⟨eOld, hOld, hd, hp, hep, hv, fun _ => rfl, fun hne => absurd rfl hne⟩
      · rename_i hne; simp only [beq_iff_eq] at hne
        rcases hChain id e h with ⟨eOld, hOld, hd, hp, hep, hv, hi⟩
        exact ⟨eOld, hOld, hd, hp, hep, hv, fun hid => absurd hid hne, fun _ => hi⟩

private theorem routeCacheWF_putRoute (st : RouteCacheModel) (hWF : RouteCacheWF st)
    (domainId pageId contentVersion : Nat) :
    RouteCacheWF (st.putRoute domainId pageId contentVersion).1 := by
  unfold RouteCacheModel.putRoute
  dsimp only
  let dom := st.domains domainId
  let slot := routeSlot pageId
  let set := dom.sets slot
  let newId := st.nextEntryId
  let evPair := putRouteEvict st.entries set pageId newId
  have hEvProps :
      (evPair.2.way0 = some newId ∨ evPair.2.way1 = some newId) ∧
      (∀ id, set.way0 = some id → evPair.2.way0 = some id ∨ evPair.1 = some id) ∧
      (∀ id, set.way1 = some id → evPair.2.way1 = some id ∨ evPair.1 = some id) ∧
      (∀ id, evPair.2.way0 = some id → id = newId ∨ set.way0 = some id) ∧
      (∀ id, evPair.2.way1 = some id → id = newId ∨ set.way1 = some id) ∧
      ¬(evPair.2.way0 = some newId ∧ evPair.2.way1 = some newId) ∧
      (∀ id e, st.entries id = some e →
        (evPair.2.way0 = some id → set.way0 = some id ∧ e.pageId ≠ pageId) ∧
        (evPair.2.way1 = some id → set.way1 = some id ∧ e.pageId ≠ pageId)) := by
    have hNewNotIn : ∀ id e, st.entries id = some e → id ≠ newId := by
      intro id e h heq; subst heq; exact Nat.lt_irrefl _ (hWF.idBound _ _ h)
    have hSetNotNew0 : set.way0 ≠ some newId := by
      intro h; exact Nat.lt_irrefl _ (hWF.wayBound domainId slot newId (Or.inl h))
    have hSetNotNew1 : set.way1 ≠ some newId := by
      intro h; exact Nat.lt_irrefl _ (hWF.wayBound domainId slot newId (Or.inr h))
    have hWayNe : ∀ way id e, wayMatchesPage st.entries way pageId = false →
        way = some id → st.entries id = some e → e.pageId ≠ pageId := by
      intro way id e hm hw he; subst hw
      simp only [wayMatchesPage, he, beq_eq_false_iff_ne] at hm; exact hm
    have hWayEq : ∀ way id e, wayMatchesPage st.entries way pageId = true →
        way = some id → st.entries id = some e → e.pageId = pageId := by
      intro way id e hm hw he; subst hw
      simp only [wayMatchesPage, he, beq_iff_eq] at hm; exact hm
    have hEvDef : evPair = putRouteEvict st.entries set pageId newId := rfl
    by_cases hm0 : wayMatchesPage st.entries set.way0 pageId = true
    · have hEv : evPair = (set.way0, { set with way0 := some newId }) := by
        rw [hEvDef, putRouteEvict, if_pos hm0]
      rw [hEv]
      refine ⟨Or.inl rfl, fun id h => Or.inr h, fun id h => Or.inl h,
              fun id h => Or.inl (Option.some.inj h).symm, fun id h => Or.inr h,
              fun ⟨_, h1⟩ => hSetNotNew1 h1, fun id e h => ⟨?_, ?_⟩⟩
      · intro h0; cases h0; exact absurd rfl (hNewNotIn newId e h)
      · intro h1
        refine ⟨h1, ?_⟩
        cases hw0 : set.way0 with
        | none => simp [wayMatchesPage, hw0] at hm0
        | some id0 =>
          cases he0 : st.entries id0 with
          | none => simp [wayMatchesPage, hw0, he0] at hm0
          | some e0 =>
            have hp0 := hWayEq set.way0 id0 e0 hm0 hw0 he0
            have hne := hWF.distinctWays domainId slot id0 id e0 e hw0 h1 he0 h
            omega
    · simp only [Bool.not_eq_true] at hm0
      by_cases hm1 : wayMatchesPage st.entries set.way1 pageId = true
      · have hEv : evPair = (set.way1, { set with way1 := some newId }) := by
          rw [hEvDef, putRouteEvict, if_neg (by simp [hm0]), if_pos hm1]
        rw [hEv]
        refine ⟨Or.inr rfl, fun id h => Or.inl h, fun id h => Or.inr h,
                fun id h => Or.inr h, fun id h => Or.inl (Option.some.inj h).symm,
                fun ⟨h0, _⟩ => hSetNotNew0 h0, fun id e h => ⟨?_, ?_⟩⟩
        · intro h0; exact ⟨h0, hWayNe set.way0 id e hm0 h0 h⟩
        · intro h1; cases h1; exact absurd rfl (hNewNotIn newId e h)
      · simp only [Bool.not_eq_true] at hm1
        by_cases hn0 : set.way0.isNone = true
        · have hEv : evPair = (none, { set with way0 := some newId }) := by
            rw [hEvDef, putRouteEvict, if_neg (by simp [hm0]), if_neg (by simp [hm1]), if_pos hn0]
          rw [hEv]
          refine ⟨Or.inl rfl, ?_, fun id h => Or.inl h,
                  fun id h => Or.inl (Option.some.inj h).symm, fun id h => Or.inr h,
                  fun ⟨_, h1⟩ => hSetNotNew1 h1, fun id e h => ⟨?_, ?_⟩⟩
          · intro id h; rw [h] at hn0; simp at hn0
          · intro h0; cases h0; exact absurd rfl (hNewNotIn newId e h)
          · intro h1; exact ⟨h1, hWayNe set.way1 id e hm1 h1 h⟩
        · simp only [Bool.not_eq_true] at hn0
          by_cases hn1 : set.way1.isNone = true
          · have hEv : evPair = (none, { set with way1 := some newId }) := by
              rw [hEvDef, putRouteEvict, if_neg (by simp [hm0]), if_neg (by simp [hm1]),
                  if_neg (by simp [hn0]), if_pos hn1]
            rw [hEv]
            refine ⟨Or.inr rfl, fun id h => Or.inl h, ?_,
                    fun id h => Or.inr h, fun id h => Or.inl (Option.some.inj h).symm,
                    fun ⟨h0, _⟩ => hSetNotNew0 h0, fun id e h => ⟨?_, ?_⟩⟩
            · intro id h; rw [h] at hn1; simp at hn1
            · intro h0; exact ⟨h0, hWayNe set.way0 id e hm0 h0 h⟩
            · intro h1; cases h1; exact absurd rfl (hNewNotIn newId e h)
          · simp only [Bool.not_eq_true] at hn1
            cases hv : set.victimBit
            · have hEv : evPair = (set.way1, { set with way1 := some newId, victimBit := true }) := by
                rw [hEvDef, putRouteEvict, if_neg (by simp [hm0]), if_neg (by simp [hm1]),
                    if_neg (by simp [hn0]), if_neg (by simp [hn1]), hv]
                rfl
              rw [hEv]
              refine ⟨Or.inr rfl, fun id h => Or.inl h, fun id h => Or.inr h,
                      fun id h => Or.inr h, fun id h => Or.inl (Option.some.inj h).symm,
                      fun ⟨h0, _⟩ => hSetNotNew0 h0, fun id e h => ⟨?_, ?_⟩⟩
              · intro h0; exact ⟨h0, hWayNe set.way0 id e hm0 h0 h⟩
              · intro h1; cases h1; exact absurd rfl (hNewNotIn newId e h)
            · have hEv : evPair = (set.way0, { set with way0 := some newId, victimBit := false }) := by
                rw [hEvDef, putRouteEvict, if_neg (by simp [hm0]), if_neg (by simp [hm1]),
                    if_neg (by simp [hn0]), if_neg (by simp [hn1]), hv]
                rfl
              rw [hEv]
              refine ⟨Or.inl rfl, fun id h => Or.inr h, fun id h => Or.inl h,
                      fun id h => Or.inl (Option.some.inj h).symm, fun id h => Or.inr h,
                      fun ⟨_, h1⟩ => hSetNotNew1 h1, fun id e h => ⟨?_, ?_⟩⟩
              · intro h0; cases h0; exact absurd rfl (hNewNotIn newId e h)
              · intro h1; exact ⟨h1, hWayNe set.way1 id e hm1 h1 h⟩
  let st1 := match evPair.1 with | some evId => st.invalidateEntry evId | none => st
  have hSt1 : st1.domains = st.domains ∧ st1.nextEntryId = st.nextEntryId ∧ st1.liveVersions = st.liveVersions ∧
      (∀ id e, st1.entries id = some e → ∃ eOld, st.entries id = some eOld ∧
        e.domainId = eOld.domainId ∧ e.pageId = eOld.pageId ∧
        e.epoch = eOld.epoch ∧ e.contentVersion = eOld.contentVersion ∧
        (evPair.1 = some id → e.invalidated = true) ∧
        (evPair.1 ≠ some id → e.invalidated = eOld.invalidated)) := by
    cases hev : evPair.1 with
    | none =>
      refine ⟨by simp [st1, hev], by simp [st1, hev], by simp [st1, hev], fun id e h => ?_⟩
      simp only [st1, hev] at h
      exact ⟨e, h, rfl, rfl, rfl, rfl, (fun h0 => by cases h0), (fun _ => rfl)⟩
    | some evId =>
      have hip := invalidateEntry_props st evId
      refine ⟨by simp only [st1, hev]; exact hip.1,
              by simp only [st1, hev]; exact hip.2.1,
              by simp only [st1, hev]; exact hip.2.2.1, fun id e h => ?_⟩
      simp only [st1, hev] at h
      rcases hip.2.2.2 id e h with ⟨eOld, hOld, hd, hp, hep, hv, hiEq, hiNe⟩
      exact ⟨eOld, hOld, hd, hp, hep, hv, fun hEq => hiEq (Option.some.inj hEq).symm,
             fun hNe => hiNe (fun hEq => hNe (congrArg some hEq.symm))⟩
  change RouteCacheWF
    { domains := fun d => if d == domainId then { dom with sets := fun s => if s == slot then evPair.2 else dom.sets s } else st1.domains d
      entries := fun id => if id == newId then some { entryId := newId, domainId := domainId, pageId := pageId, epoch := dom.routeEpoch, contentVersion := contentVersion, invalidated := false, swizzledChild := none, parentLink0 := none, parentLink1 := none } else st1.entries id
      nextEntryId := newId + 1
      liveVersions := fun d p => if d == domainId && p == pageId then some contentVersion else st1.liveVersions d p }
  refine ⟨?_, ?_, ?_, ?_, ?_, ?_⟩
  · -- idBound
    intro id e h
    dsimp only at h ⊢
    split at h
    · rename_i heq; simp only [beq_iff_eq] at heq; subst id; dsimp only [newId]; omega
    · rcases hSt1.2.2.2 id e h with ⟨eOld, hOld, _⟩
      have hlt := hWF.idBound id eOld hOld; dsimp only [newId]; omega
  · -- wayBound
    intro d s id hw
    dsimp only at hw ⊢
    by_cases hdom : d = domainId
    · subst hdom
      simp only [beq_self_eq_true, ↓reduceIte] at hw
      by_cases hsl : s = slot
      · subst hsl
        simp only [beq_self_eq_true, ↓reduceIte] at hw
        rcases hw with hw0 | hw1
        · rcases hEvProps.2.2.2.1 id hw0 with rfl | hOld
          · omega
          · have hlt := hWF.wayBound d slot id (Or.inl hOld); omega
        · rcases hEvProps.2.2.2.2.1 id hw1 with rfl | hOld
          · omega
          · have hlt := hWF.wayBound d slot id (Or.inr hOld); omega
      · have hns : (s == slot) = false := beq_false_of_ne hsl
        simp only [hns, Bool.false_eq_true, ↓reduceIte] at hw
        have hlt := hWF.wayBound d s id hw; omega
    · have hnd : (d == domainId) = false := beq_false_of_ne hdom
      simp only [hnd, Bool.false_eq_true, ↓reduceIte, hSt1.1] at hw
      have hlt := hWF.wayBound d s id hw; omega
  · -- epochBound
    intro id e h
    dsimp only at h ⊢
    split at h
    · cases h; simp [dom]
    · rcases hSt1.2.2.2 id e h with ⟨eOld, hOld, hd, _, hep, _⟩
      have hle := hWF.epochBound id eOld hOld
      rw [hep, hd]
      by_cases hdom : eOld.domainId = domainId
      · subst hdom; simp [dom]; exact hle
      · have hne : (eOld.domainId == domainId) = false := beq_false_of_ne hdom
        simp [hne, hSt1.1]; exact hle
  · -- inSet
    intro id e h hI hE
    dsimp only at h hE ⊢
    split at h
    · rename_i heq; simp only [beq_iff_eq] at heq; subst id; cases h
      simp only [slot, beq_self_eq_true, ↓reduceIte]; exact hEvProps.1
    · rcases hSt1.2.2.2 id e h with ⟨eOld, hOld, hd, hp, hep, _, hiEv, hiNonEv⟩
      have hNotEv : evPair.1 ≠ some id := by
        intro hEq; have := hiEv hEq; rw [hI] at this; cases this
      have hOldI : eOld.invalidated = false := by rw [← hiNonEv hNotEv]; exact hI
      by_cases hdom : eOld.domainId = domainId
      · have hOldE : eOld.epoch = (st.domains eOld.domainId).routeEpoch := by
          rw [← hep]; rw [hd, hdom] at hE; simp only [beq_self_eq_true, ↓reduceIte] at hE
          rw [hdom]; exact hE
        have hInOld := hWF.inSet id eOld hOld hOldI hOldE
        rw [hd, hp, hdom]
        simp only [beq_self_eq_true, ↓reduceIte]
        by_cases hsl : routeSlot eOld.pageId = slot
        · simp only [hsl, beq_self_eq_true, ↓reduceIte]
          rw [hdom, hsl] at hInOld
          rcases hInOld with hw0 | hw1
          · rcases hEvProps.2.1 id hw0 with hKeep | hEv
            · exact Or.inl hKeep
            · exact absurd hEv hNotEv
          · rcases hEvProps.2.2.1 id hw1 with hKeep | hEv
            · exact Or.inr hKeep
            · exact absurd hEv hNotEv
        · have hne : (routeSlot eOld.pageId == slot) = false := beq_false_of_ne hsl
          simp only [hne, Bool.false_eq_true, ↓reduceIte]
          rw [hdom] at hInOld; exact hInOld
      · have hne : (eOld.domainId == domainId) = false := beq_false_of_ne hdom
        have hOldE : eOld.epoch = (st.domains eOld.domainId).routeEpoch := by
          rw [← hep]; rw [hd] at hE; simp only [hne, Bool.false_eq_true, ↓reduceIte, hSt1.1] at hE
          exact hE
        have hInOld := hWF.inSet id eOld hOld hOldI hOldE
        rw [hd, hp]; simp only [hne, Bool.false_eq_true, ↓reduceIte, hSt1.1]
        exact hInOld
  · -- liveMatch
    intro id e h hI hE
    dsimp only at h hE ⊢
    split at h
    · cases h; simp
    · rcases hSt1.2.2.2 id e h with ⟨eOld, hOld, hd, hp, hep, hv, hiEv, hiNonEv⟩
      have hNotEv : evPair.1 ≠ some id := by
        intro hEq; have := hiEv hEq; rw [hI] at this; cases this
      have hOldI : eOld.invalidated = false := by rw [← hiNonEv hNotEv]; exact hI
      by_cases hdom : eOld.domainId = domainId
      · have hOldE : eOld.epoch = (st.domains eOld.domainId).routeEpoch := by
          rw [← hep]; rw [hd, hdom] at hE; simp only [beq_self_eq_true, ↓reduceIte] at hE
          rw [hdom]; exact hE
        have hInOld := hWF.inSet id eOld hOld hOldI hOldE
        by_cases hpg : eOld.pageId = pageId
        · exfalso
          rw [hdom, hpg] at hInOld
          rcases hInOld with hw0 | hw1
          · rcases hEvProps.2.1 id hw0 with hKeep | hEv
            · exact ((hEvProps.2.2.2.2.2.2 id eOld hOld).1 hKeep).2 hpg
            · exact hNotEv hEv
          · rcases hEvProps.2.2.1 id hw1 with hKeep | hEv
            · exact ((hEvProps.2.2.2.2.2.2 id eOld hOld).2 hKeep).2 hpg
            · exact hNotEv hEv
        · have hne : (eOld.pageId == pageId) = false := beq_false_of_ne hpg
          rw [hd, hp, hv]; simp only [hdom, beq_self_eq_true, hne, Bool.and_false, Bool.false_eq_true, ↓reduceIte, hSt1.2.2.1]
          rw [← hdom]; exact hWF.liveMatch id eOld hOld hOldI hOldE
      · have hne : (eOld.domainId == domainId) = false := beq_false_of_ne hdom
        have hOldE : eOld.epoch = (st.domains eOld.domainId).routeEpoch := by
          rw [← hep]; rw [hd] at hE; simp only [hne, Bool.false_eq_true, ↓reduceIte, hSt1.1] at hE
          exact hE
        rw [hd, hp, hv]; simp only [hne, Bool.false_and, Bool.false_eq_true, ↓reduceIte, hSt1.2.2.1]
        exact hWF.liveMatch id eOld hOld hOldI hOldE
  · -- distinctWays
    intro d s id0 id1 e0 e1 hw0 hw1 he0 he1
    dsimp only at hw0 hw1 he0 he1
    by_cases hds : d = domainId ∧ s = slot
    · rcases hds with ⟨rfl, rfl⟩
      simp only [beq_self_eq_true, ↓reduceIte] at hw0 hw1
      by_cases h0New : id0 = newId
      · subst h0New
        simp only [beq_self_eq_true, ↓reduceIte] at he0; cases he0
        have h1NotNew : id1 ≠ newId := fun h1 => hEvProps.2.2.2.2.2.1 ⟨hw0, h1 ▸ hw1⟩
        have hne1 : (id1 == newId) = false := beq_false_of_ne h1NotNew
        simp only [hne1, Bool.false_eq_true, ↓reduceIte] at he1
        rcases hSt1.2.2.2 id1 e1 he1 with ⟨e1Old, h1Old, _, hp1, _⟩
        rw [hp1]
        exact Ne.symm ((hEvProps.2.2.2.2.2.2 id1 e1Old h1Old).2 hw1).2
      · have hne0 : (id0 == newId) = false := beq_false_of_ne h0New
        simp only [hne0, Bool.false_eq_true, ↓reduceIte] at he0
        rcases hSt1.2.2.2 id0 e0 he0 with ⟨e0Old, h0Old, _, hp0, _⟩
        by_cases h1New : id1 = newId
        · subst h1New
          simp only [beq_self_eq_true, ↓reduceIte] at he1; cases he1
          rw [hp0]
          exact ((hEvProps.2.2.2.2.2.2 id0 e0Old h0Old).1 hw0).2
        · have hne1 : (id1 == newId) = false := beq_false_of_ne h1New
          simp only [hne1, Bool.false_eq_true, ↓reduceIte] at he1
          rcases hSt1.2.2.2 id1 e1 he1 with ⟨e1Old, h1Old, _, hp1, _⟩
          have hw0Old := ((hEvProps.2.2.2.2.2.2 id0 e0Old h0Old).1 hw0).1
          have hw1Old := ((hEvProps.2.2.2.2.2.2 id1 e1Old h1Old).2 hw1).1
          rw [hp0, hp1]
          exact hWF.distinctWays d slot id0 id1 e0Old e1Old hw0Old hw1Old h0Old h1Old
    · have hwOld : ((st.domains d).sets s).way0 = some id0 ∧ ((st.domains d).sets s).way1 = some id1 := by
        by_cases hd : d = domainId
        · subst hd
          have hs : s ≠ slot := fun h => hds ⟨rfl, h⟩
          have hns : (s == slot) = false := beq_false_of_ne hs
          simp only [beq_self_eq_true, ↓reduceIte, hns, Bool.false_eq_true] at hw0 hw1
          exact ⟨hw0, hw1⟩
        · have hnd : (d == domainId) = false := beq_false_of_ne hd
          simp only [hnd, Bool.false_eq_true, ↓reduceIte, hSt1.1] at hw0 hw1
          exact ⟨hw0, hw1⟩
      have h0Lt := hWF.wayBound d s id0 (Or.inl hwOld.1)
      have h1Lt := hWF.wayBound d s id1 (Or.inr hwOld.2)
      have hne0 : (id0 == newId) = false := beq_false_of_ne (Nat.ne_of_lt h0Lt)
      have hne1 : (id1 == newId) = false := beq_false_of_ne (Nat.ne_of_lt h1Lt)
      simp only [hne0, Bool.false_eq_true, ↓reduceIte] at he0
      simp only [hne1, Bool.false_eq_true, ↓reduceIte] at he1
      rcases hSt1.2.2.2 id0 e0 he0 with ⟨e0Old, h0Old, _, hp0, _⟩
      rcases hSt1.2.2.2 id1 e1 he1 with ⟨e1Old, h1Old, _, hp1, _⟩
      rw [hp0, hp1]
      exact hWF.distinctWays d s id0 id1 e0Old e1Old hwOld.1 hwOld.2 h0Old h1Old

private theorem routeCacheWF_invalidateRoute (st : RouteCacheModel) (hWF : RouteCacheWF st)
    (domainId pageId : Nat) :
    RouteCacheWF (st.invalidateRoute domainId pageId).1 := by
  unfold RouteCacheModel.invalidateRoute
  dsimp only
  let dom := st.domains domainId
  let slot := routeSlot pageId
  let set := dom.sets slot
  let m0 := wayMatchesPage st.entries set.way0 pageId
  let m1 := wayMatchesPage st.entries set.way1 pageId
  let p1 :=
    if m0 then
      match set.way0 with
      | some id0 => (st.invalidateEntry id0, none, some id0)
      | none => (st, none, none)
    else (st, set.way0, none)
  let p2 :=
    if m1 then
      match set.way1 with
      | some id1 => (p1.1.invalidateEntry id1, none, some id1)
      | none => (p1.1, none, none)
    else (p1.1, set.way1, none)
  have hP1 : p1.1.domains = st.domains ∧ p1.1.nextEntryId = st.nextEntryId ∧ p1.1.liveVersions = st.liveVersions ∧
      (∀ id, p1.2.1 = some id → set.way0 = some id) ∧
      (∀ id, set.way0 = some id → p1.2.1 = some id ∨
        (∀ e, p1.1.entries id = some e → e.invalidated = true)) ∧
      (∀ id e, p1.1.entries id = some e → ∃ eOld, st.entries id = some eOld ∧
        e.domainId = eOld.domainId ∧ e.pageId = eOld.pageId ∧
        e.epoch = eOld.epoch ∧ e.contentVersion = eOld.contentVersion ∧
        (e.invalidated = false → eOld.invalidated = false)) := by
    by_cases hm0 : m0 = true
    · cases hw0 : set.way0 with
      | none =>
        have hp1eq : p1 = (st, none, none) := by simp [p1, hm0, hw0]
        rw [hp1eq]
        exact ⟨rfl, rfl, rfl, (fun id h => by cases h), (fun id h => by cases h),
               (fun id e h => ⟨e, h, rfl, rfl, rfl, rfl, fun hF => hF⟩)⟩
      | some id0 =>
        have hp1eq : p1 = (st.invalidateEntry id0, none, some id0) := by simp [p1, hm0, hw0]
        rw [hp1eq]
        have hip := invalidateEntry_props st id0
        refine ⟨hip.1, hip.2.1, hip.2.2.1, (fun id h => by cases h), ?_, ?_⟩
        · intro id h; cases h; right
          intro e he; rcases hip.2.2.2 id0 e he with ⟨_, _, _, _, _, _, hiEq, _⟩
          exact hiEq rfl
        · intro id e he
          rcases hip.2.2.2 id e he with ⟨eOld, hOld, hd, hp, hep, hv, hiEq, hiNe⟩
          refine ⟨eOld, hOld, hd, hp, hep, hv, ?_⟩
          intro hF
          by_cases heq : id = id0
          · have := hiEq heq; rw [hF] at this; cases this
          · rw [← hiNe heq]; exact hF
    · simp only [Bool.not_eq_true] at hm0
      have hp1eq : p1 = (st, set.way0, none) := by simp [p1, hm0]
      rw [hp1eq]
      exact ⟨rfl, rfl, rfl, (fun _ h => h), (fun _ h => Or.inl h),
             (fun id e h => ⟨e, h, rfl, rfl, rfl, rfl, fun hF => hF⟩)⟩
  have hP2 : p2.1.domains = p1.1.domains ∧ p2.1.nextEntryId = p1.1.nextEntryId ∧ p2.1.liveVersions = p1.1.liveVersions ∧
      (∀ id, p2.2.1 = some id → set.way1 = some id) ∧
      (∀ id, set.way1 = some id → p2.2.1 = some id ∨
        (∀ e, p2.1.entries id = some e → e.invalidated = true)) ∧
      (∀ id e, p2.1.entries id = some e → ∃ e1, p1.1.entries id = some e1 ∧
        e.domainId = e1.domainId ∧ e.pageId = e1.pageId ∧
        e.epoch = e1.epoch ∧ e.contentVersion = e1.contentVersion ∧
        (e.invalidated = false → e1.invalidated = false)) := by
    by_cases hm1 : m1 = true
    · cases hw1 : set.way1 with
      | none =>
        have hp2eq : p2 = (p1.1, none, none) := by simp [p2, hm1, hw1]
        rw [hp2eq]
        exact ⟨rfl, rfl, rfl, (fun id h => by cases h), (fun id h => by cases h),
               (fun id e h => ⟨e, h, rfl, rfl, rfl, rfl, fun hF => hF⟩)⟩
      | some id1 =>
        have hp2eq : p2 = (p1.1.invalidateEntry id1, none, some id1) := by simp [p2, hm1, hw1]
        rw [hp2eq]
        have hip := invalidateEntry_props p1.1 id1
        refine ⟨hip.1, hip.2.1, hip.2.2.1, (fun id h => by cases h), ?_, ?_⟩
        · intro id h; cases h; right
          intro e he; rcases hip.2.2.2 id1 e he with ⟨_, _, _, _, _, _, hiEq, _⟩
          exact hiEq rfl
        · intro id e he
          rcases hip.2.2.2 id e he with ⟨e1, h1, hd, hp, hep, hv, hiEq, hiNe⟩
          refine ⟨e1, h1, hd, hp, hep, hv, ?_⟩
          intro hF
          by_cases heq : id = id1
          · have := hiEq heq; rw [hF] at this; cases this
          · rw [← hiNe heq]; exact hF
    · simp only [Bool.not_eq_true] at hm1
      have hp2eq : p2 = (p1.1, set.way1, none) := by simp [p2, hm1]
      rw [hp2eq]
      exact ⟨rfl, rfl, rfl, (fun _ h => h), (fun _ h => Or.inl h),
             (fun id e h => ⟨e, h, rfl, rfl, rfl, rfl, fun hF => hF⟩)⟩
  change RouteCacheWF
    { p2.1 with
      domains := fun d => if d == domainId then { dom with sets := fun s => if s == slot then { set with way0 := p1.2.1, way1 := p2.2.1 } else dom.sets s } else p2.1.domains d }
  have hChain : ∀ id e, p2.1.entries id = some e → ∃ eOld, st.entries id = some eOld ∧
      e.domainId = eOld.domainId ∧ e.pageId = eOld.pageId ∧
      e.epoch = eOld.epoch ∧ e.contentVersion = eOld.contentVersion ∧
      (e.invalidated = false → eOld.invalidated = false) := by
    intro id e h
    rcases hP2.2.2.2.2.2 id e h with ⟨e1, h1, hd1, hp1, hep1, hv1, hi1⟩
    rcases hP1.2.2.2.2.2 id e1 h1 with ⟨eOld, hOld, hd0, hp0, hep0, hv0, hi0⟩
    exact ⟨eOld, hOld, by omega, by omega, by omega, by omega, fun hf => hi0 (hi1 hf)⟩
  refine ⟨?_, ?_, ?_, ?_, ?_, ?_⟩
  · intro id e h
    rcases hChain id e h with ⟨eOld, hOld, _⟩
    rw [hP2.2.1, hP1.2.1]; exact hWF.idBound id eOld hOld
  · intro d s id hw
    rw [hP2.2.1, hP1.2.1]
    by_cases hdom : d = domainId
    · subst hdom; simp only [beq_self_eq_true, ↓reduceIte] at hw
      by_cases hsl : s = slot
      · subst hsl; simp only [beq_self_eq_true, ↓reduceIte] at hw
        rcases hw with hw0 | hw1
        · exact hWF.wayBound d slot id (Or.inl (hP1.2.2.2.1 id hw0))
        · exact hWF.wayBound d slot id (Or.inr (hP2.2.2.2.1 id hw1))
      · have hns : (s == slot) = false := beq_false_of_ne hsl
        simp only [hns, Bool.false_eq_true, ↓reduceIte] at hw
        exact hWF.wayBound d s id hw
    · have hnd : (d == domainId) = false := beq_false_of_ne hdom
      simp only [hnd, Bool.false_eq_true, ↓reduceIte, hP2.1, hP1.1] at hw
      exact hWF.wayBound d s id hw
  · intro id e h
    rcases hChain id e h with ⟨eOld, hOld, hd, _, hep, _⟩
    rw [hep, hd]
    by_cases hdom : eOld.domainId = domainId
    · subst hdom; simp [dom]; exact hWF.epochBound id eOld hOld
    · have hne : (eOld.domainId == domainId) = false := beq_false_of_ne hdom
      simp [hne, hP2.1, hP1.1]; exact hWF.epochBound id eOld hOld
  · intro id e h hI hE
    rcases hP2.2.2.2.2.2 id e h with ⟨e1, h1, hd1, hp1, hep1, _, hi1⟩
    rcases hP1.2.2.2.2.2 id e1 h1 with ⟨eOld, hOld, hd0, hp0, hep0, _, hi0⟩
    have hOldI : eOld.invalidated = false := hi0 (hi1 hI)
    have hDomEq : e.domainId = eOld.domainId := by omega
    have hPageEq : e.pageId = eOld.pageId := by omega
    have hEpochEq : e.epoch = eOld.epoch := by omega
    by_cases hdom : eOld.domainId = domainId
    · have hOldE : eOld.epoch = (st.domains eOld.domainId).routeEpoch := by
        rw [← hEpochEq]; rw [hDomEq, hdom] at hE; simp only [beq_self_eq_true, ↓reduceIte] at hE
        rw [hdom]; exact hE
      have hInOld := hWF.inSet id eOld hOld hOldI hOldE
      rw [hDomEq, hPageEq, hdom]; simp only [beq_self_eq_true, ↓reduceIte]
      by_cases hsl : routeSlot eOld.pageId = slot
      · simp only [hsl, beq_self_eq_true, ↓reduceIte]
        rw [hdom, hsl] at hInOld
        rcases hInOld with hw0 | hw1
        · rcases hP1.2.2.2.2.1 id hw0 with hKeep | hInv1
          · exact Or.inl hKeep
          · have := hInv1 e1 h1; rw [hi1 hI] at this; cases this
        · rcases hP2.2.2.2.2.1 id hw1 with hKeep | hInv2
          · exact Or.inr hKeep
          · have := hInv2 e h; rw [hI] at this; cases this
      · have hne : (routeSlot eOld.pageId == slot) = false := beq_false_of_ne hsl
        simp only [hne, Bool.false_eq_true, ↓reduceIte]
        rw [hdom] at hInOld; exact hInOld
    · have hne : (eOld.domainId == domainId) = false := beq_false_of_ne hdom
      have hOldE : eOld.epoch = (st.domains eOld.domainId).routeEpoch := by
        rw [← hEpochEq]; rw [hDomEq] at hE; simp only [hne, Bool.false_eq_true, ↓reduceIte, hP2.1, hP1.1] at hE
        exact hE
      have hInOld := hWF.inSet id eOld hOld hOldI hOldE
      rw [hDomEq, hPageEq]; simp only [hne, Bool.false_eq_true, ↓reduceIte, hP2.1, hP1.1]
      exact hInOld
  · intro id e h hI hE
    rcases hChain id e h with ⟨eOld, hOld, hd, hp, hep, hv, hi⟩
    have hOldE : eOld.epoch = (st.domains eOld.domainId).routeEpoch := by
      rw [← hep]; rw [hd] at hE
      by_cases hdom : eOld.domainId = domainId
      · subst hdom; simp only [beq_self_eq_true, ↓reduceIte] at hE; exact hE
      · have hne : (eOld.domainId == domainId) = false := beq_false_of_ne hdom
        simp only [hne, Bool.false_eq_true, ↓reduceIte, hP2.1, hP1.1] at hE; exact hE
    rw [hP2.2.2.1, hP1.2.2.1, hd, hp, hv]
    exact hWF.liveMatch id eOld hOld (hi hI) hOldE
  · intro d s id0 id1 e0 e1 hw0 hw1 he0 he1
    rcases hChain id0 e0 he0 with ⟨e0Old, h0Old, _, hp0, _⟩
    rcases hChain id1 e1 he1 with ⟨e1Old, h1Old, _, hp1, _⟩
    rw [hp0, hp1]
    by_cases hdom : d = domainId
    · subst hdom; simp only [beq_self_eq_true, ↓reduceIte] at hw0 hw1
      by_cases hsl : s = slot
      · subst hsl; simp only [beq_self_eq_true, ↓reduceIte] at hw0 hw1
        exact hWF.distinctWays d slot id0 id1 e0Old e1Old (hP1.2.2.2.1 id0 hw0) (hP2.2.2.2.1 id1 hw1) h0Old h1Old
      · have hns : (s == slot) = false := beq_false_of_ne hsl
        simp only [hns, Bool.false_eq_true, ↓reduceIte] at hw0 hw1
        exact hWF.distinctWays d s id0 id1 e0Old e1Old hw0 hw1 h0Old h1Old
    · have hnd : (d == domainId) = false := beq_false_of_ne hdom
      simp only [hnd, Bool.false_eq_true, ↓reduceIte, hP2.1, hP1.1] at hw0 hw1
      exact hWF.distinctWays d s id0 id1 e0Old e1Old hw0 hw1 h0Old h1Old

private theorem routeCacheWF_clearCache (st : RouteCacheModel) (hWF : RouteCacheWF st)
    (domainId : Nat) :
    RouteCacheWF (st.clearCache domainId).1 := by
  unfold RouteCacheModel.clearCache
  dsimp only
  refine ⟨hWF.idBound, ?_, ?_, ?_, ?_, ?_⟩
  · intro d s id hw
    by_cases hdom : d = domainId
    · subst hdom; simp [RouteSet.empty] at hw
    · have hnd : (d == domainId) = false := beq_false_of_ne hdom
      simp only [hnd, Bool.false_eq_true, ↓reduceIte] at hw
      exact hWF.wayBound d s id hw
  · intro id e h
    have hle := hWF.epochBound id e h
    by_cases hdom : e.domainId = domainId
    · subst hdom; simp; omega
    · have hnd : (e.domainId == domainId) = false := beq_false_of_ne hdom
      simp only [hnd, Bool.false_eq_true, ↓reduceIte]; exact hle
  · intro id e h hI hE
    by_cases hdom : e.domainId = domainId
    · have hle := hWF.epochBound id e h
      rw [hdom] at hE hle; simp at hE; omega
    · have hnd : (e.domainId == domainId) = false := beq_false_of_ne hdom
      simp only [hnd, Bool.false_eq_true, ↓reduceIte] at hE ⊢
      exact hWF.inSet id e h hI hE
  · intro id e h hI hE
    by_cases hdom : e.domainId = domainId
    · have hle := hWF.epochBound id e h
      rw [hdom] at hE hle; simp at hE; omega
    · have hnd : (e.domainId == domainId) = false := beq_false_of_ne hdom
      simp only [hnd, Bool.false_eq_true, ↓reduceIte] at hE
      exact hWF.liveMatch id e h hI hE
  · intro d s id0 id1 e0 e1 hw0 hw1 he0 he1
    by_cases hdom : d = domainId
    · subst hdom; simp [RouteSet.empty] at hw0
    · have hnd : (d == domainId) = false := beq_false_of_ne hdom
      simp only [hnd, Bool.false_eq_true, ↓reduceIte] at hw0 hw1
      exact hWF.distinctWays d s id0 id1 e0 e1 hw0 hw1 he0 he1

private theorem routeCacheWF_installSwizzle (st : RouteCacheModel) (hWF : RouteCacheWF st)
    (parentId childId : Nat) :
    RouteCacheWF (st.installSwizzle parentId childId).1 := by
  unfold RouteCacheModel.installSwizzle
  cases hp : st.entries parentId with
  | none => exact hWF
  | some parent =>
    cases hc : st.entries childId with
    | none => exact hWF
    | some child =>
      dsimp only
      split
      · exact hWF
      · have hUpd : ∀ child',
            child'.domainId = child.domainId → child'.pageId = child.pageId →
            child'.epoch = child.epoch → child'.contentVersion = child.contentVersion →
            child'.invalidated = child.invalidated →
            RouteCacheWF (let st1 := updateEntry st childId child'
              match st1.entries parentId with
              | none => (st, RouteStepResult.install false)
              | some parent' => (updateEntry st1 parentId { parent' with swizzledChild := some childId }, .install true)).1 := by
          intro child' hd hp' hep hv hi
          have hWF1 := routeCacheWF_update_links st hWF childId child child' hc hd hp' hep hv hi
          dsimp only
          cases hp1 : (updateEntry st childId child').entries parentId with
          | none => exact hWF
          | some parent' =>
            exact routeCacheWF_update_links _ hWF1 parentId parent' { parent' with swizzledChild := some childId }
              hp1 rfl rfl rfl rfl rfl
        by_cases ha : (child.parentLink0 == some parentId || child.parentLink1 == some parentId) = true
        · simp only [ha, ↓reduceIte]; exact hUpd child rfl rfl rfl rfl rfl
        · simp only [Bool.not_eq_true] at ha
          by_cases h0 : child.parentLink0.isNone = true
          · simp only [ha, Bool.false_eq_true, ↓reduceIte, h0]; exact hUpd _ rfl rfl rfl rfl rfl
          · simp only [Bool.not_eq_true] at h0
            by_cases h1 : child.parentLink1.isNone = true
            · simp only [ha, h0, Bool.false_eq_true, ↓reduceIte, h1]; exact hUpd _ rfl rfl rfl rfl rfl
            · simp only [Bool.not_eq_true] at h1
              simp only [ha, h0, h1, Bool.false_eq_true, ↓reduceIte]; exact hWF

private theorem routeCacheWF_followSwizzle (st : RouteCacheModel) (hWF : RouteCacheWF st)
    (parentId expectedDomainId expectedPageId : Nat) :
    RouteCacheWF (st.followSwizzle parentId expectedDomainId expectedPageId).1 := by
  unfold RouteCacheModel.followSwizzle
  cases hp : st.entries parentId with
  | none => exact hWF
  | some parent =>
    dsimp only
    cases hsw : parent.swizzledChild with
    | none => exact hWF
    | some childId =>
      dsimp only
      cases hc : st.entries childId with
      | none => exact hWF
      | some child =>
        dsimp only
        split
        · exact hWF
        · have hWF1 : RouteCacheWF (clearParentSwizzle st parentId childId) := by
            unfold clearParentSwizzle
            rw [hp]; dsimp only
            split
            · exact routeCacheWF_update_links st hWF parentId parent { parent with swizzledChild := none }
                hp rfl rfl rfl rfl rfl
            · exact hWF
          unfold unlinkParentFromChild
          cases hc1 : (clearParentSwizzle st parentId childId).entries childId with
          | none => exact hWF1
          | some ch1 =>
            exact routeCacheWF_update_links _ hWF1 childId ch1 _ hc1 rfl rfl rfl rfl rfl

private theorem routeCacheWF_step (st : RouteCacheModel) (hWF : RouteCacheWF st) (op : RouteOp) :
    RouteCacheWF (st.step op).1 := by
  cases op with
  | put d p v => exact routeCacheWF_putRoute st hWF d p v
  | invalidate d p => exact routeCacheWF_invalidateRoute st hWF d p
  | clear d => exact routeCacheWF_clearCache st hWF d
  | install p c => exact routeCacheWF_installSwizzle st hWF p c
  | follow p d pg => exact routeCacheWF_followSwizzle st hWF p d pg

private theorem routeCacheWF_runTrace (st : RouteCacheModel) (hWF : RouteCacheWF st) (ops : List RouteOp) :
    RouteCacheWF (st.runTrace ops).1 := by
  induction ops generalizing st with
  | nil => exact hWF
  | cons op rest ih =>
    simp only [RouteCacheModel.runTrace]
    exact ih (st.step op).1 (routeCacheWF_step st hWF op)

/-- Theorem 1 (Model A): After any arbitrary sequence of multi-domain route
    cache operations (`put`, `invalidate`, `clear`, `install`, `follow`) from
    an empty cache, any successful `followSwizzle` hit is guaranteed to return
    the current live `contentVersion` for `(expectedDomain, expectedPage)` —
    a swizzled pointer never returns a stale version. -/
theorem swizzle_trace_never_returns_stale_version
    (ops : List RouteOp) (parentId expectedDomain expectedPage childId ver : Nat)
    (hFollow :
      ((RouteCacheModel.empty.runTrace ops).1.followSwizzle parentId expectedDomain expectedPage).2 =
        .follow true (some childId) (some ver)) :
    (RouteCacheModel.empty.runTrace ops).1.liveVersions expectedDomain expectedPage = some ver := by
  have hWF := routeCacheWF_runTrace RouteCacheModel.empty routeCacheWF_empty ops
  generalize hStEq : (RouteCacheModel.empty.runTrace ops).1 = st at hWF hFollow ⊢
  clear hStEq
  unfold RouteCacheModel.followSwizzle at hFollow
  cases hp : st.entries parentId with
  | none => simp [hp] at hFollow
  | some parent =>
    rw [hp] at hFollow; dsimp only at hFollow
    cases hsw : parent.swizzledChild with
    | none => simp [hsw] at hFollow
    | some cid =>
      rw [hsw] at hFollow; dsimp only at hFollow
      cases hc : st.entries cid with
      | none => simp [hc] at hFollow
      | some child =>
        rw [hc] at hFollow; dsimp only at hFollow
        split at hFollow
        · rename_i hCond
          cases hFollow
          simp only [Bool.and_eq_true, Bool.not_eq_true', beq_iff_eq] at hCond
          rcases hCond with ⟨⟨⟨⟨hPDom, hCDom⟩, hNotInv⟩, hEpoch⟩, hPage⟩
          have hLive := hWF.liveMatch cid child hc hNotInv (by rw [hCDom]; exact hEpoch)
          rw [hCDom, hPDom, hPage] at hLive
          exact hLive
        · cases hFollow

/-- Theorem 2 (Model A): When 3 distinct pages `p0, p1, p2` collide into the
    same 2-way set (`routeSlot p0 = routeSlot p1 = routeSlot p2`), inserting
    `p0`, `p1`, and `p2` toggles `victimBit` (`false -> true`, matching
    `victim ^= 1` before indexing in `pager.go:2147`), evicts `p1`'s entry from
    `way1`, and marks the evicted victim `invalidated = true`. -/
theorem swizzle_hash_eviction_invalidates_victim
    (d p0 p1 p2 v0 v1 v2 : Nat)
    (hSlot01 : routeSlot p0 = routeSlot p1)
    (hSlot02 : routeSlot p0 = routeSlot p2)
    (hNe01 : p0 ≠ p1) (hNe02 : p0 ≠ p2) (hNe12 : p1 ≠ p2) :
    let (st1, _) := RouteCacheModel.empty.putRoute d p0 v0
    let (st2, r1) := st1.putRoute d p1 v1
    let (st3, r2) := st2.putRoute d p2 v2
    ∃ eid1, r1 = .put eid1 none 0 ∧
      r2 = .put (eid1 + 1) (some eid1) 0 ∧
      (st3.entries eid1).map CachedRouteEntry.invalidated = some true := by
  have hNe01b : (p0 == p1) = false := beq_false_of_ne hNe01
  have hNe02b : (p0 == p2) = false := beq_false_of_ne hNe02
  have hNe12b : (p1 == p2) = false := beq_false_of_ne hNe12
  let st1 := (RouteCacheModel.empty.putRoute d p0 v0).1
  let e0 : CachedRouteEntry :=
    { entryId := 0, domainId := d, pageId := p0, epoch := 0, contentVersion := v0,
      invalidated := false, swizzledChild := none, parentLink0 := none, parentLink1 := none }
  have hSt1Set : (st1.domains d).sets (routeSlot p1) = { way0 := some 0, way1 := none, victimBit := false } := by
    simp [st1, RouteCacheModel.putRoute, RouteCacheModel.empty, DomainRouteCache.empty,
      RouteSet.empty, putRouteEvict, wayMatchesPage, hSlot01]
  have hSt1E0 : st1.entries 0 = some e0 := by
    simp [st1, e0, RouteCacheModel.putRoute, RouteCacheModel.empty, DomainRouteCache.empty,
      RouteSet.empty, putRouteEvict, wayMatchesPage]
  have hSt1Epoch : (st1.domains d).routeEpoch = 0 := by
    simp [st1, RouteCacheModel.putRoute, RouteCacheModel.empty, DomainRouteCache.empty]
  have hSt1Next : st1.nextEntryId = 1 := by
    simp [st1, RouteCacheModel.putRoute, RouteCacheModel.empty]
  have hEv1 : putRouteEvict st1.entries ((st1.domains d).sets (routeSlot p1)) p1 st1.nextEntryId =
      (none, { way0 := some 0, way1 := some 1, victimBit := false }) := by
    rw [hSt1Set, hSt1Next]
    simp [putRouteEvict, wayMatchesPage, hSt1E0, e0, hNe01b]
  let st2 := (st1.putRoute d p1 v1).1
  have hR1 : (st1.putRoute d p1 v1).2 = .put 1 none 0 := by
    dsimp only [RouteCacheModel.putRoute]
    rw [hEv1, hSt1Next, hSt1Epoch]
  let e1 : CachedRouteEntry :=
    { entryId := 1, domainId := d, pageId := p1, epoch := 0, contentVersion := v1,
      invalidated := false, swizzledChild := none, parentLink0 := none, parentLink1 := none }
  have hSt2Set : (st2.domains d).sets (routeSlot p2) = { way0 := some 0, way1 := some 1, victimBit := false } := by
    dsimp only [st2, RouteCacheModel.putRoute]
    rw [hEv1, ← hSlot02, hSlot01]
    simp
  have hSt2E0 : st2.entries 0 = some e0 := by
    dsimp only [st2, RouteCacheModel.putRoute]
    rw [hEv1, hSt1Next]
    simpa using hSt1E0
  have hSt2E1 : st2.entries 1 = some e1 := by
    dsimp only [st2, RouteCacheModel.putRoute]
    rw [hEv1, hSt1Next, hSt1Epoch]
    simp [e1]
  have hSt2Epoch : (st2.domains d).routeEpoch = 0 := by
    simp [st2, RouteCacheModel.putRoute, hSt1Epoch]
  have hSt2Next : st2.nextEntryId = 2 := by
    simp [st2, RouteCacheModel.putRoute, hSt1Next]
  have hEv2 : putRouteEvict st2.entries ((st2.domains d).sets (routeSlot p2)) p2 st2.nextEntryId =
      (some 1, { way0 := some 0, way1 := some 2, victimBit := true }) := by
    rw [hSt2Set, hSt2Next]
    simp [putRouteEvict, wayMatchesPage, hSt2E0, hSt2E1, e0, e1, hNe02b, hNe12b]
  have hR2 : (st2.putRoute d p2 v2).2 = .put 2 (some 1) 0 := by
    dsimp only [RouteCacheModel.putRoute]
    rw [hEv2, hSt2Next, hSt2Epoch]
  have hInv1 : ((st2.putRoute d p2 v2).1.entries 1).map CachedRouteEntry.invalidated = some true := by
    dsimp only [RouteCacheModel.putRoute]
    rw [hEv2, hSt2Next]
    dsimp only [RouteCacheModel.invalidateEntry]
    rw [hSt2E1]
    simp [e1, updateEntry, hSt2E1]
  exact ⟨1, hR1, hR2, hInv1⟩

/-! ## Model B: Snapshot Pins & Freelist Generation Page Retention -/

inductive ReservationKind where
  | reusedData
  | appendedData
  | targetMetadata
  | pendingMetadataRetirement
  | abandonedAppend
  deriving DecidableEq, Repr

structure ReservationExtent where
  startId                : Nat
  count                  : Nat
  kind                   : ReservationKind
  lastReachableCommitSeq : Nat
  deriving DecidableEq, Repr

structure SnapshotPin where
  pinId     : Nat
  commitSeq : Nat
  deriving DecidableEq, Repr

structure RetiredPage where
  pageId                 : Nat
  lastReachableCommitSeq : Nat
  deriving DecidableEq, Repr

/-- Stateful snapshot retention & freelist generation model matching
    `engine/db/snapshot_pins.go` and `internal/freelist/generation_snapshot_v1.go`. -/
structure SnapshotRetentionModel where
  highWater        : Nat
  activePins       : List SnapshotPin
  inFlightAcquires : Nat
  freePages        : List Nat
  retiredPages     : List RetiredPage
  extents          : List ReservationExtent
  deriving DecidableEq, Repr

/-- Minimum pinned commit sequence matching `DB.MinPinnedSnapshotCommitSeq`:
    any in-flight snapshot acquisition (`inFlightAcquires > 0`) conservatively
    forces `some 0`; no active pins returns `none` (analogous to `math.MaxUint64`). -/
def SnapshotRetentionModel.minPinnedCommitSeq (m : SnapshotRetentionModel) : Option Nat :=
  if m.inFlightAcquires > 0 then
    some 0
  else
    match m.activePins with
    | [] => none
    | p :: ps => some (ps.foldl (fun acc q => Nat.min acc q.commitSeq) p.commitSeq)

/-- Page unused / unavailable classifier matching
    `FreelistGenerationV1.pageUnavailableWithWorkV1` (`generation_snapshot_v1.go:28-88`). -/
def SnapshotRetentionModel.pageUnusedForSnapshot (m : SnapshotRetentionModel)
    (id oldestCommit : Nat) (live : Bool) : Except String Bool :=
  if oldestCommit == 0 || id < 2 || id >= m.highWater then
    .error "ErrGenerationFormat"
  else if m.freePages.contains id then
    .ok true
  else if m.retiredPages.any (fun r =>
      r.pageId == id && r.lastReachableCommitSeq != 0 && (live || r.lastReachableCommitSeq < oldestCommit)) then
    .ok true
  else
    match m.extents.find? (fun e => decide (e.startId ≤ id && id < e.startId + e.count)) with
    | some ext =>
      if live && (ext.kind == .targetMetadata || ext.kind == .abandonedAppend) then
        .ok true
      else if ext.kind == .pendingMetadataRetirement then
        .ok (live || (ext.lastReachableCommitSeq != 0 && ext.lastReachableCommitSeq < oldestCommit))
      else
        .ok false
    | none => .ok false

/-- Theorem 3 (Model B): A non-free page retired at or after `oldestCommit`
    (explicitly including exact equality `lastReachableCommitSeq = oldestCommit`),
    whether in `retiredPages` or a `pendingMetadataRetirement` extent, remains
    protected (`pageUnusedForSnapshot id oldestCommit false = .ok false`). -/
theorem snapshot_boundary_retired_page_remains_protected
    (m : SnapshotRetentionModel) (id oldestCommit : Nat)
    (hOldest : 0 < oldestCommit)
    (hGe2 : 2 ≤ id)
    (hLtHw : id < m.highWater)
    (hNotFree : m.freePages.contains id = false)
    (hRetiredBound : ∀ r ∈ m.retiredPages, r.pageId = id → oldestCommit ≤ r.lastReachableCommitSeq)
    (hExtentBound : ∀ e ∈ m.extents,
      e.startId ≤ id → id < e.startId + e.count →
      e.kind = .pendingMetadataRetirement → oldestCommit ≤ e.lastReachableCommitSeq) :
    m.pageUnusedForSnapshot id oldestCommit false = .ok false := by
  unfold SnapshotRetentionModel.pageUnusedForSnapshot
  have hGuard : (oldestCommit == 0 || decide (id < 2) || decide (id ≥ m.highWater)) = false := by
    have h1 : (oldestCommit == 0) = false := beq_false_of_ne (Nat.ne_of_gt hOldest)
    have h2 : decide (id < 2) = false := decide_eq_false (Nat.not_lt.mpr hGe2)
    have h3 : decide (id ≥ m.highWater) = false := decide_eq_false (Nat.not_le.mpr hLtHw)
    simp [h1, h2, h3]
  have hRetFalse :
      m.retiredPages.any (fun r =>
        r.pageId == id && r.lastReachableCommitSeq != 0 &&
          (false || decide (r.lastReachableCommitSeq < oldestCommit))) = false := by
    rw [List.any_eq_false]
    intro r hr
    by_cases hpid : r.pageId = id
    · have hle := hRetiredBound r hr hpid
      have hnotlt : decide (r.lastReachableCommitSeq < oldestCommit) = false :=
        decide_eq_false (Nat.not_lt.mpr hle)
      simp [hnotlt]
    · have hne : (r.pageId == id) = false := beq_false_of_ne hpid
      simp [hne]
  simp only [hGuard, Bool.false_eq_true, ↓reduceIte, hNotFree, hRetFalse]
  cases hFind : m.extents.find? (fun e => decide (e.startId ≤ id && id < e.startId + e.count)) with
  | none => rfl
  | some ext =>
    have hMem := List.mem_of_find?_eq_some hFind
    have hPred := List.find?_some hFind
    simp only [decide_eq_true_eq, Bool.and_eq_true] at hPred
    have hBounds : ext.startId ≤ id ∧ id < ext.startId + ext.count := hPred
    by_cases hKind : ext.kind = .pendingMetadataRetirement
    · have hle := hExtentBound ext hMem hBounds.1 hBounds.2 hKind
      have hnotlt : decide (ext.lastReachableCommitSeq < oldestCommit) = false :=
        decide_eq_false (Nat.not_lt.mpr hle)
      simp [hKind, hnotlt]
    · have hne : (ext.kind == .pendingMetadataRetirement) = false := beq_false_of_ne hKind
      simp [hne]

/-- Theorem 4 (Model B): Whenever any snapshot acquisition is in flight
    (`inFlightAcquires > 0`), `minPinnedCommitSeq` conservatively returns
    `some 0`, and `pageUnusedForSnapshot id 0 live` rejects every page
    (`.error "ErrGenerationFormat"`), blocking all reclamation. -/
theorem inflight_acquire_blocks_all_reclamation
    (m : SnapshotRetentionModel) (id : Nat) (live : Bool)
    (hInFlight : 0 < m.inFlightAcquires) :
    m.minPinnedCommitSeq = some 0 ∧
    m.pageUnusedForSnapshot id 0 live = .error "ErrGenerationFormat" := by
  constructor
  · unfold SnapshotRetentionModel.minPinnedCommitSeq
    simp [hInFlight]
  · unfold SnapshotRetentionModel.pageUnusedForSnapshot
    simp

/-! ## NDJSON Oracle Handlers (`cache_snapshot` domain) -/

open OracleJSON in
private def getNatField (obj : Json) (key : String) : Except String Nat :=
  match obj.getObjVal? key >>= Json.getNat? with
  | some n => .ok n
  | none => .error s!"missing or invalid nat field '{key}'"

open OracleJSON in
private def getOptNatField (obj : Json) (key : String) (defaultVal : Nat) : Except String Nat :=
  match obj.getObjVal? key with
  | none => .ok defaultVal
  | some .null => .ok defaultVal
  | some v =>
    match v.getNat? with
    | some n => .ok n
    | none => .error s!"invalid nat field '{key}'"

open OracleJSON in
private def getBoolField (obj : Json) (key : String) : Except String Bool :=
  match obj.getObjVal? key >>= Json.getBool? with
  | some b => .ok b
  | none => .error s!"missing or invalid bool field '{key}'"

open OracleJSON in
private def getStrField (obj : Json) (key : String) : Except String String :=
  match obj.getObjVal? key >>= Json.getStr? with
  | some s => .ok s
  | none => .error s!"missing or invalid string field '{key}'"

open OracleJSON in
private def parseRouteOp (j : Json) : Except String RouteOp := do
  let op ← getStrField j "op"
  match op with
  | "put" =>
    let d ← getOptNatField j "domain" 0
    let p ← getNatField j "page_id"
    let v ← getOptNatField j "version" 0
    return .put d p v
  | "invalidate" =>
    let d ← getOptNatField j "domain" 0
    let p ← getNatField j "page_id"
    return .invalidate d p
  | "clear" =>
    let d ← getOptNatField j "domain" 0
    return .clear d
  | "install" =>
    let p ← getOptNatField j "parent_entry_id" 0
    let c ← getOptNatField j "child_entry_id" 0
    return .install p c
  | "follow" =>
    let p ← getOptNatField j "parent_entry_id" 0
    let d ← getOptNatField j "expected_domain" 0
    let pg ← getNatField j "expected_page_id"
    return .follow p d pg
  | _ => .error s!"unknown route op '{op}'"

open OracleJSON in
private def optNatJson (v : Option Nat) : Json :=
  match v with
  | some n => .num (Int.ofNat n)
  | none => .null

open OracleJSON in
private def renderRouteStepResult : RouteStepResult → Json
  | .put entryId evicted epoch =>
    let fields : List (String × Json) :=
      [("op", .str "put"), ("entry_id", .num (Int.ofNat entryId))] ++
      (match evicted with | some ev => [("evicted_entry_id", .num (Int.ofNat ev))] | none => []) ++
      [("epoch", .num (Int.ofNat epoch))]
    .obj fields
  | .invalidate evicted =>
    let fields : List (String × Json) :=
      [("op", .str "invalidate")] ++
      (match evicted with | some ev => [("evicted_entry_id", .num (Int.ofNat ev))] | none => [])
    .obj fields
  | .clear epoch =>
    .obj [("op", .str "clear"), ("epoch", .num (Int.ofNat epoch))]
  | .install ok =>
    .obj [("op", .str "install"), ("installed", .bool ok)]
  | .follow hit childId ver =>
    let fields : List (String × Json) :=
      [("op", .str "follow"), ("hit", .bool hit)] ++
      (match childId with | some cid => [("child_entry_id", .num (Int.ofNat cid))] | none => []) ++
      (match ver with | some v => [("version", .num (Int.ofNat v))] | none => [])
    .obj fields

open OracleJSON in
private def parseReservationKindStr (s : String) : Except String ReservationKind :=
  match s with
  | "reused_data" => .ok .reusedData
  | "appended_data" => .ok .appendedData
  | "target_metadata" => .ok .targetMetadata
  | "pending_metadata_retirement" => .ok .pendingMetadataRetirement
  | "abandoned_append" => .ok .abandonedAppend
  | _ => .error s!"unknown reservation kind '{s}'"

open OracleJSON in
private def handleRunSwizzleTrace (payload : Json) : Except String Json := do
  let opsJson ← match payload.getObjVal? "ops" >>= Json.getArr? with
    | some xs => .ok xs
    | none => .error "missing or invalid 'ops' array"
  let ops ← opsJson.mapM parseRouteOp
  let (_, results) := RouteCacheModel.empty.runTrace ops
  return .obj [("steps", .arr (results.map renderRouteStepResult))]

open OracleJSON in
private def handleCheckSnapshotUnused (payload : Json) : Except String Json := do
  let highWater ← getNatField payload "high_water"
  let freeJson ← match payload.getObjVal? "free_pages" with
    | none => .ok []
    | some .null => .ok []
    | some v => match v.getArr? with
      | some xs => .ok xs
      | none => .error "invalid 'free_pages' array"
  let freePages ← freeJson.mapM (fun item =>
    match item.getNat? with
    | some n => .ok n
    | none => .error "invalid nat in 'free_pages'")
  let retJson ← match payload.getObjVal? "retired_pages" with
    | none => .ok []
    | some .null => .ok []
    | some v => match v.getArr? with
      | some xs => .ok xs
      | none => .error "invalid 'retired_pages' array"
  let retiredPages ← retJson.mapM (fun item => do
    let pid ← getNatField item "page_id"
    let seq ← getOptNatField item "last_reachable_commit_seq" 0
    return { pageId := pid, lastReachableCommitSeq := seq : RetiredPage })
  let extJson ← match payload.getObjVal? "extents" with
    | none => .ok []
    | some .null => .ok []
    | some v => match v.getArr? with
      | some xs => .ok xs
      | none => .error "invalid 'extents' array"
  let extents ← extJson.mapM (fun item => do
    let sid ← getNatField item "start_id"
    let cnt ← getNatField item "count"
    let kStr ← getStrField item "kind"
    let k ← parseReservationKindStr kStr
    let seq ← getOptNatField item "last_reachable_commit_seq" 0
    return { startId := sid, count := cnt, kind := k, lastReachableCommitSeq := seq : ReservationExtent })
  let pinsJson ← match payload.getObjVal? "active_pins" with
    | none => .ok []
    | some .null => .ok []
    | some v => match v.getArr? with
      | some xs => .ok xs
      | none => .error "invalid 'active_pins' array"
  let activePins ← pinsJson.mapM (fun item => do
    let pid ← getOptNatField item "pin_id" 0
    let seq ← getOptNatField item "commit_seq" 0
    return { pinId := pid, commitSeq := seq : SnapshotPin })
  let inFlight ← getOptNatField payload "in_flight_acquires" 0
  let pageId ← getOptNatField payload "page_id" 0
  let live ← match payload.getObjVal? "live" with
    | none => .ok false
    | some v => match v.getBool? with
      | some b => .ok b
      | none => .error "invalid 'live' bool"
  let model : SnapshotRetentionModel :=
    { highWater := highWater
      activePins := activePins
      inFlightAcquires := inFlight
      freePages := freePages
      retiredPages := retiredPages
      extents := extents }
  let minPinned := model.minPinnedCommitSeq
  let oldestCommit ← match payload.getObjVal? "oldest_commit" with
    | some (.num n) => if n ≥ 0 then .ok n.toNat else .error "negative 'oldest_commit'"
    | some .null | none =>
      match minPinned with
      | some mp => .ok mp
      | none => .ok (UInt64.size - 1)
    | _ => .error "invalid 'oldest_commit'"
  let (unused, errStr) :=
    match model.pageUnusedForSnapshot pageId oldestCommit live with
    | .ok b => (b, "")
    | .error e => (false, e)
  let baseFields : List (String × Json) :=
    [("unused", .bool unused), ("err", .str errStr)] ++
    (match minPinned with | some mp => [("min_pinned", .num (Int.ofNat mp))] | none => [])
  return .obj baseFields

def Contracts.handleOracle (op : String) (payload : OracleJSON.Json) : Except String OracleJSON.Json :=
  match op with
  | "run_swizzle_trace" => handleRunSwizzleTrace payload
  | "check_snapshot_unused" => handleCheckSnapshotUnused payload
  | _ => .error s!"unsupported cache_snapshot op: {op}"

end TreeDBProofs

#print axioms TreeDBProofs.acknowledged_durability_covers_dependencies
#print axioms TreeDBProofs.empty_required_deps_acknowledged
#print axioms TreeDBProofs.missing_required_dep_rejected
#print axioms TreeDBProofs.retained_snapshot_prevents_page_reuse
#print axioms TreeDBProofs.swizzle_invalidated_or_epoch_mismatch_never_followed
#print axioms TreeDBProofs.swizzle_trace_never_returns_stale_version
#print axioms TreeDBProofs.swizzle_hash_eviction_invalidates_victim
#print axioms TreeDBProofs.snapshot_boundary_retired_page_remains_protected
#print axioms TreeDBProofs.inflight_acquire_blocks_all_reclamation
