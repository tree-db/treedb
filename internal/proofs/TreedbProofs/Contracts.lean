/-
  TreeDB Dependency Fencing, Snapshot Retention & Observed Swizzle Guard Proofs
  =============================================================================
  Models abstract protocol contracts for durable dependency fencing
  (`internal/rootpublication/durable_format_v1.go`, `engine/db/durable_root_recovery.go`),
  snapshot retention (`internal/pager/pager.go`), and `#128` observed-entry
  swizzle guard (`internal/tree/internal_route_cache.go`).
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

def Contracts.handleOracle (op : String) (_payload : OracleJSON.Json) : Except String OracleJSON.Json :=
  .error s!"unsupported cache_snapshot op: {op}"

end TreeDBProofs

#print axioms TreeDBProofs.acknowledged_durability_covers_dependencies
#print axioms TreeDBProofs.empty_required_deps_acknowledged
#print axioms TreeDBProofs.missing_required_dep_rejected
#print axioms TreeDBProofs.retained_snapshot_prevents_page_reuse
#print axioms TreeDBProofs.swizzle_invalidated_or_epoch_mismatch_never_followed
