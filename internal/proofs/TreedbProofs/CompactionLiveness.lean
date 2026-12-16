/-
  TreeDB Background Storage Compaction Scheduler Liveness Proofs
  ==============================================================
  Models `bgStorageMaintainWorker`'s stale-audit decision, backlog deferral
  ceiling (count- and age-based bypass, plus Band-1 moderate post-plan deferral),
  exponential backoff & 64 MiB foreground-write reset, and fallback
  `CompactStorageFull` anti-starvation progress state machine
  (`engine/kv/bg_storage_maintain.go`).

  Prevents regression of `#318`, where gating stale-audit fallback on
  `backlog > 0` caused permanent compaction starvation in backend mode
  (`OpenBackendWithCachedLeafLog`, where `backlog == 0`) under continuous
  writes.

  Pure Lean 4 core (zero Mathlib, zero `sorry`, zero `admit`, zero custom
  axioms; compiles cleanly under `warningAsError = true`).
-/

import TreedbProofs.OracleJSON

namespace TreeDBProofs

/-! ## 1. Stale-Audit Decision Rule (`decideBgStaleAuditAction`) -/

/-- Action returned by `decideBgStaleAuditAction(autonomous, backlog, streak)`
    in `engine/kv/bg_storage_maintain.go` when planning fails with
    `ErrCompactStorageAuditStale`. -/
inductive StaleAuditAction where
  | fallbackFull
  | surfaceErr
  | suppressTransient
  deriving DecidableEq, Repr

def StaleAuditAction.toStr : StaleAuditAction → String
  | .fallbackFull      => "fallback_full"
  | .surfaceErr        => "surface_err"
  | .suppressTransient => "suppress_transient"

/-- Pure decision rule modeling `decideBgStaleAuditAction`:
    - Autonomous passes ALWAYS fall back to `CompactStorageFull` regardless of
      `backlog` (covering both backend mode `backlog = 0` and cached mode
      `backlog > 0`).
    - Manual passes suppress the first transient stale audit (`streak < 2`)
      and surface persistent stale audits (`streak ≥ 2`). -/
def decideStaleAuditAction (autonomous : Bool) (_backlog streak : Nat) : StaleAuditAction :=
  if autonomous then
    .fallbackFull
  else if streak ≥ 2 then
    .surfaceErr
  else
    .suppressTransient

/-! ## 2. Scheduler Liveness State Machine (`bgStorageMaintainWorker.runOnceMode`) -/

/-- Default autonomous backlog deferral ceiling matching
    `defaultBgCompactMaxBacklogDeferrals` in `engine/kv/bg_storage_maintain.go`. -/
def defaultMaxBacklogDeferrals : Nat := 3

/-- Observable outcome of a single scheduler pass. -/
inductive SchedulerStepAction where
  | backoffSkip
  | manualBacklogSkip
  | backlogDefer
  | fallbackCompacted
  | fallbackNoWork
  | fallbackFailed
  | surfaceErr
  | suppressTransient
  | convergedNoop
  | compacted
  | noProgress
  deriving DecidableEq, Repr

def SchedulerStepAction.toStr : SchedulerStepAction → String
  | .backoffSkip       => "backoff_skip"
  | .manualBacklogSkip => "manual_backlog_skip"
  | .backlogDefer      => "backlog_defer"
  | .fallbackCompacted => "fallback_compacted"
  | .fallbackNoWork    => "fallback_no_work"
  | .fallbackFailed    => "fallback_failed"
  | .surfaceErr        => "surface_err"
  | .suppressTransient => "suppress_transient"
  | .convergedNoop     => "converged_noop"
  | .compacted         => "compacted"
  | .noProgress        => "no_progress"

/-- Abstract scheduler state mirroring the liveness-relevant fields of
    `bgStorageMaintainWorker`:
    - `streak`: `staleAuditStreak`
    - `backoffLevel`: `noProgressStreak`
    - `backoffArmed`: `!backoffUntil.IsZero() && now.Before(backoffUntil)`
    - `backlogDeferCount`: consecutive autonomous deferrals due to `backlog > 0`
    - `compactionsDone`: cumulative `compactions` counter
    - `lastErrSet`: whether `lastErr` is non-empty -/
structure SchedulerState where
  streak            : Nat  := 0
  backoffLevel      : Nat  := 0
  backoffArmed      : Bool := false
  backlogDeferCount : Nat  := 0
  compactionsDone   : Nat  := 0
  lastErrSet        : Bool := false
  deriving DecidableEq, Repr

/-- Per-pass environment input to the compaction scheduler:
    - `autonomous`: autonomous background pass vs manual `RunBackgroundStorageCompactionOnce`
    - `backlog`: current write-queue backlog bytes (`0` in backend mode)
    - `staleAudit`: whether `planCore` fails with `ErrCompactStorageAuditStale`
    - `debtExceedsThreshold`: Band-2 bloated actionable storage debt
    - `moderateDebt`: Band-1 moderate debt (stays deferred post-plan in autonomous mode when `backlog > 0`)
    - `compactDidWork`: whether compaction/fallback made progress (`didWork = true`)
    - `fallbackStaleErr`: when `staleAudit = true` and `compactDidWork = false`, distinguishes
      a repeated `ErrCompactStorageAuditStale` error (`true`) from `(emptyStats, nil)` (`false`)
    - `backoffExpired`: whether `now >= backoffUntil` (observed in both autonomous and manual modes)
    - `backlogDeferAgeExpired`: whether `now - backlogDeferSince >= maxBacklogDeferAge`
    - `writeResetBefore`: whether foreground writes since backoff armed reached `>= 64 MiB` before the pass
    - `writeResetDuring`: whether concurrent foreground writes during the pass reached `>= 64 MiB` -/
structure SchedulerInput where
  autonomous             : Bool := true
  backlog                : Nat  := 0
  staleAudit             : Bool := false
  debtExceedsThreshold   : Bool := false
  moderateDebt           : Bool := false
  compactDidWork         : Bool := false
  fallbackStaleErr       : Bool := true
  backoffExpired         : Bool := true
  backlogDeferAgeExpired : Bool := false
  writeResetBefore       : Bool := false
  writeResetDuring       : Bool := false
  deriving DecidableEq, Repr

/-- Observable result emitted after one scheduler pass. -/
structure SchedulerStepObs where
  action  : SchedulerStepAction
  didWork : Bool
  state   : SchedulerState
  deriving DecidableEq, Repr

/-- Models `recordAutonomousBackoffLocked` (`engine/kv/bg_storage_maintain.go:424-451`):
    if concurrent foreground writes during the pass reached `>= 64 MiB`
    (`writeResetDuring = true`), backoff is cleared (`level = 0, armed = false`);
    otherwise `backoffLevel` increments by 1 and backoff is armed. -/
private def applyAutonomousBackoff (st : SchedulerState) (writeResetDuring : Bool) : (Nat × Bool) :=
  if writeResetDuring then
    (0, false)
  else
    (st.backoffLevel + 1, true)

private def stepAfterBacklogGate (st : SchedulerState) (inp : SchedulerInput) :
    (SchedulerState × SchedulerStepObs) :=
  if inp.staleAudit then
    let streak' := st.streak + 1
    match decideStaleAuditAction inp.autonomous inp.backlog streak' with
    | .fallbackFull =>
      if inp.compactDidWork then
        let st' : SchedulerState := {
          streak            := 0
          backoffLevel      := 0
          backoffArmed      := false
          backlogDeferCount := 0
          compactionsDone   := st.compactionsDone + 1
          lastErrSet        := false
        }
        (st', { action := .fallbackCompacted, didWork := true, state := st' })
      else if inp.fallbackStaleErr then
        let (bl, ba) := applyAutonomousBackoff st inp.writeResetDuring
        let st' : SchedulerState := {
          streak            := streak'
          backoffLevel      := bl
          backoffArmed      := ba
          backlogDeferCount := 0
          compactionsDone   := st.compactionsDone
          lastErrSet        := decide (streak' ≥ 2)
        }
        (st', { action := .fallbackFailed, didWork := false, state := st' })
      else
        -- Fallback CompactStorageFull returned (emptyStats, nil): clears streak & lastErr,
        -- then applies autonomous backoff unless concurrent writes reached 64 MiB.
        let (bl, ba) := applyAutonomousBackoff st inp.writeResetDuring
        let st' : SchedulerState := {
          streak            := 0
          backoffLevel      := bl
          backoffArmed      := ba
          backlogDeferCount := 0
          compactionsDone   := st.compactionsDone
          lastErrSet        := false
        }
        (st', { action := .fallbackNoWork, didWork := false, state := st' })
    | .surfaceErr =>
      let st' : SchedulerState := {
        st with
        streak     := streak'
        lastErrSet := true
      }
      (st', { action := .surfaceErr, didWork := false, state := st' })
    | .suppressTransient =>
      let st' : SchedulerState := {
        st with
        streak     := streak'
        lastErrSet := false
      }
      (st', { action := .suppressTransient, didWork := false, state := st' })
  else if !inp.debtExceedsThreshold && !inp.moderateDebt then
    let st' : SchedulerState :=
      if inp.autonomous then
        { st with
          streak            := 0
          backoffLevel      := 0
          backoffArmed      := false
          backlogDeferCount := 0
          lastErrSet        := false }
      else
        { st with
          streak     := 0
          lastErrSet := false }
    (st', { action := .convergedNoop, didWork := false, state := st' })
  else if inp.autonomous && inp.moderateDebt && !inp.debtExceedsThreshold && inp.backlog > 0 then
    -- Post-plan Band-1 deferral (`bg_storage_maintain.go:838-855`): Band 1 stays
    -- polite while backlog > 0 even after bypassing the pre-plan deferral ceiling.
    let st' : SchedulerState := {
      st with
      backlogDeferCount := st.backlogDeferCount + 1
      lastErrSet        := false
    }
    (st', { action := .backlogDefer, didWork := false, state := st' })
  else if inp.compactDidWork then
    let st' : SchedulerState :=
      if inp.autonomous then
        { streak            := 0
          backoffLevel      := 0
          backoffArmed      := false
          backlogDeferCount := 0
          compactionsDone   := st.compactionsDone + 1
          lastErrSet        := false }
      else
        { st with
          streak            := 0
          backlogDeferCount := 0
          compactionsDone   := st.compactionsDone + 1
          lastErrSet        := false }
    (st', { action := .compacted, didWork := true, state := st' })
  else
    let st' : SchedulerState :=
      if inp.autonomous then
        let (bl, ba) := applyAutonomousBackoff st inp.writeResetDuring
        { st with
          streak            := 0
          backoffLevel      := bl
          backoffArmed      := ba
          backlogDeferCount := 0
          lastErrSet        := false }
      else
        { st with
          streak            := 0
          backlogDeferCount := 0
          lastErrSet        := false }
    (st', { action := .noProgress, didWork := false, state := st' })

/-- Single-step transition of `bgStorageMaintainWorker.runOnceMode`:
    1. Autonomous backoff gate (`backoffArmed && !backoffExpired && !writeResetBefore`);
       an expired backoff deadline clears `backoffArmed` in BOTH autonomous and
       manual modes (reflecting wall-clock time), while active backoff only blocks
       autonomous passes; `>= 64 MiB` pre-pass foreground writes clear both
       `backoffLevel` and `backoffArmed` on autonomous passes.
    2. Queue backlog deferral gate (`backlog > 0`: manual skips; autonomous
       defers unless `backlogDeferCount ≥ maxBacklogDeferrals` OR
       `backlogDeferCount > 0 && backlogDeferAgeExpired`; `backlog == 0` resets
       `backlogDeferCount := 0`).
    3. Stale-audit decision (`decideStaleAuditAction`), Band-1 post-plan deferral,
       and fallback/normal compaction execution (`stepAfterBacklogGate`). -/
def stepScheduler (maxBacklogDeferrals : Nat) (st : SchedulerState) (inp : SchedulerInput) :
    (SchedulerState × SchedulerStepObs) :=
  if inp.autonomous && st.backoffArmed && !inp.backoffExpired && !inp.writeResetBefore then
    (st, { action := .backoffSkip, didWork := false, state := st })
  else
    let st1 : SchedulerState :=
      if inp.autonomous && st.backoffArmed && !inp.backoffExpired && inp.writeResetBefore then
        { st with backoffLevel := 0, backoffArmed := false }
      else if st.backoffArmed && inp.backoffExpired then
        { st with backoffArmed := false }
      else
        st
    if inp.backlog > 0 then
      if !inp.autonomous then
        (st1, { action := .manualBacklogSkip, didWork := false, state := st1 })
      else if st1.backlogDeferCount < maxBacklogDeferrals &&
          !(st1.backlogDeferCount > 0 && inp.backlogDeferAgeExpired) then
        let st' := { st1 with backlogDeferCount := st1.backlogDeferCount + 1 }
        (st', { action := .backlogDefer, didWork := false, state := st' })
      else
        stepAfterBacklogGate st1 inp
    else
      let st2 := { st1 with backlogDeferCount := 0 }
      stepAfterBacklogGate st2 inp

private def runSchedulerTraceAux (maxBacklogDeferrals : Nat) :
    SchedulerState → List SchedulerInput → List SchedulerStepObs →
    (SchedulerState × List SchedulerStepObs)
  | st, [], acc => (st, acc.reverse)
  | st, inp :: rest, acc =>
    let (st', obs) := stepScheduler maxBacklogDeferrals st inp
    runSchedulerTraceAux maxBacklogDeferrals st' rest (obs :: acc)

/-- Multi-step scheduler trace execution returning `(finalState, stepObservations)`. -/
def runSchedulerTrace (maxBacklogDeferrals : Nat) (st : SchedulerState)
    (steps : List SchedulerInput) : (SchedulerState × List SchedulerStepObs) :=
  runSchedulerTraceAux maxBacklogDeferrals st steps []

/-! ## 3. Machine-Checked Liveness & Anti-Starvation Theorems -/

/-- `#318` core anti-starvation invariant: autonomous stale audits ALWAYS trigger
    `CompactStorageFull` fallback regardless of queue backlog (explicitly
    covering backend mode `backlog = 0` as well as cached mode `backlog > 0`). -/
theorem autonomous_stale_audit_always_triggers_fallback_regardless_of_backlog
    (backlog streak : Nat) :
    decideStaleAuditAction true backlog streak = .fallbackFull ∧
    decideStaleAuditAction true 0 streak = .fallbackFull ∧
    (backlog > 0 → decideStaleAuditAction true backlog streak = .fallbackFull) := by
  refine ⟨rfl, rfl, fun _ => rfl⟩

/-- Progress potential measuring combined completed compactions and bounded
    backlog-deferral credit: every autonomous continuous-write tick strictly
    increases this potential by at least `1`. -/
private def livenessPotential (maxDefers : Nat) (st : SchedulerState) : Nat :=
  (maxDefers + 1) * st.compactionsDone + min st.backlogDeferCount maxDefers

private theorem stepScheduler_continuous_write_potential
    (maxDefers : Nat) (st : SchedulerState) (inp : SchedulerInput)
    (hAuto : inp.autonomous = true)
    (hStale : inp.staleAudit = true)
    (hWork : inp.compactDidWork = true)
    (hExp : inp.backoffExpired = true) :
    livenessPotential maxDefers (stepScheduler maxDefers st inp).1 ≥
      livenessPotential maxDefers st + 1 := by
  cases st with
  | mk streak backoffLevel backoffArmed backlogDeferCount compactionsDone lastErrSet =>
    cases backoffArmed <;> (
      unfold stepScheduler livenessPotential
      simp only [hAuto, hExp, Bool.and_true, Bool.and_false, Bool.false_and,
        Bool.not_true, Bool.false_eq_true, ↓reduceIte]
      by_cases hBacklog : inp.backlog > 0
      · simp only [hBacklog, ↓reduceIte]
        by_cases hCond :
            (decide (backlogDeferCount < maxDefers) &&
              !(decide (backlogDeferCount > 0) && inp.backlogDeferAgeExpired)) = true
        · have hLt : backlogDeferCount < maxDefers := by
            simp only [Bool.and_eq_true, decide_eq_true_eq] at hCond
            exact hCond.1
          simp only [hCond, ↓reduceIte]
          omega
        · simp only [hCond, Bool.false_eq_true, ↓reduceIte, stepAfterBacklogGate,
            hStale, hAuto, decideStaleAuditAction, hWork]
          have hMul : (maxDefers + 1) * (compactionsDone + 1) = (maxDefers + 1) * compactionsDone + maxDefers + 1 := by
            rw [Nat.mul_succ]; omega
          omega
      · simp only [hBacklog, ↓reduceIte, stepAfterBacklogGate, hStale, hAuto, decideStaleAuditAction, hWork]
        have hMul : (maxDefers + 1) * (compactionsDone + 1) = (maxDefers + 1) * compactionsDone + maxDefers + 1 := by
          rw [Nat.mul_succ]; omega
        omega
    )

private theorem runSchedulerTraceAux_fst
    (maxDefers : Nat) (st : SchedulerState) (steps : List SchedulerInput)
    (acc : List SchedulerStepObs) :
    (runSchedulerTraceAux maxDefers st steps acc).1 =
      (runSchedulerTraceAux maxDefers st steps []).1 := by
  induction steps generalizing st acc with
  | nil => rfl
  | cons inp rest ih =>
    unfold runSchedulerTraceAux
    rw [ih (stepScheduler maxDefers st inp).1 ((stepScheduler maxDefers st inp).2 :: acc)]
    rw [ih (stepScheduler maxDefers st inp).1 [(stepScheduler maxDefers st inp).2]]

private theorem runSchedulerTrace_continuous_write_potential
    (maxDefers : Nat) (st : SchedulerState) (steps : List SchedulerInput)
    (hContinuous : ∀ inp ∈ steps,
      inp.autonomous = true ∧
      inp.staleAudit = true ∧
      inp.compactDidWork = true ∧
      inp.backoffExpired = true) :
    livenessPotential maxDefers (runSchedulerTrace maxDefers st steps).1 ≥
      livenessPotential maxDefers st + steps.length := by
  induction steps generalizing st with
  | nil =>
    simp [runSchedulerTrace, runSchedulerTraceAux]
  | cons inp rest ih =>
    have hHead := hContinuous inp (List.mem_cons_self ..)
    rcases hHead with ⟨hAuto, hStale, hWork, hExp⟩
    have hTail : ∀ x ∈ rest,
        x.autonomous = true ∧ x.staleAudit = true ∧
        x.compactDidWork = true ∧ x.backoffExpired = true :=
      fun x hx => hContinuous x (List.mem_cons_of_mem _ hx)
    have hStep := stepScheduler_continuous_write_potential maxDefers st inp hAuto hStale hWork hExp
    have hRest := ih (stepScheduler maxDefers st inp).1 hTail
    unfold runSchedulerTrace at hRest ⊢
    unfold runSchedulerTraceAux
    rw [runSchedulerTraceAux_fst]
    simp only [List.length_cons]
    omega

/-- Bounded-progress liveness under unbounded continuous writes:
    For ANY sequence `steps` of autonomous passes where concurrent writes force
    `staleAudit = true` and `backlog` is completely arbitrary (backend mode `0`,
    cached mode `> 0`, or any interleaving), whenever backoff has expired and
    fallback compaction can make progress:
    1. Completed compactions grow linearly with rate at least `1 / (maxDefers + 1)`
       (`(maxDefers + 1) * final.compactionsDone + maxDefers ≥ (maxDefers + 1) * st.compactionsDone + steps.length`).
    2. Within at most `maxDefers + 1` passes, `compactionsDone` strictly advances
       by at least `1` (no permanent compaction starvation). -/
theorem autonomous_continuous_writes_no_permanent_starvation
    (maxDefers : Nat) (st : SchedulerState) (steps : List SchedulerInput)
    (hContinuous : ∀ inp ∈ steps,
      inp.autonomous = true ∧
      inp.staleAudit = true ∧
      inp.compactDidWork = true ∧
      inp.backoffExpired = true) :
    let final := (runSchedulerTrace maxDefers st steps).1
    (maxDefers + 1) * final.compactionsDone + maxDefers ≥
      (maxDefers + 1) * st.compactionsDone + steps.length ∧
    (steps.length ≥ maxDefers + 1 → final.compactionsDone ≥ st.compactionsDone + 1) := by
  have hPot := runSchedulerTrace_continuous_write_potential maxDefers st steps hContinuous
  unfold livenessPotential at hPot
  have hMinFinal : min (runSchedulerTrace maxDefers st steps).1.backlogDeferCount maxDefers ≤ maxDefers :=
    Nat.min_le_right _ _
  have hMinInit : 0 ≤ min st.backlogDeferCount maxDefers := Nat.zero_le _
  have hLinear :
      (maxDefers + 1) * (runSchedulerTrace maxDefers st steps).1.compactionsDone + maxDefers ≥
        (maxDefers + 1) * st.compactionsDone + steps.length := by
    omega
  refine ⟨hLinear, ?_⟩
  intro hLen
  have hStrict :
      (maxDefers + 1) * (runSchedulerTrace maxDefers st steps).1.compactionsDone ≥
        (maxDefers + 1) * st.compactionsDone + 1 := by
    omega
  by_cases hLe : (runSchedulerTrace maxDefers st steps).1.compactionsDone ≤ st.compactionsDone
  · have hMulLe :
        (maxDefers + 1) * (runSchedulerTrace maxDefers st steps).1.compactionsDone ≤
          (maxDefers + 1) * st.compactionsDone :=
      Nat.mul_le_mul_left (maxDefers + 1) hLe
    omega
  · omega

/-- Manual repeated stale audits (`streak ≥ 2`) surface the error (`lastErrSet = true`)
    instead of silently hiding persistent starvation. -/
theorem manual_repeated_stale_audit_surfaces_error
    (maxDefers : Nat) (st : SchedulerState) (inp : SchedulerInput)
    (hManual : inp.autonomous = false)
    (hNoBacklog : inp.backlog = 0)
    (hStale : inp.staleAudit = true)
    (hStreak : st.streak + 1 ≥ 2) :
    decideStaleAuditAction false inp.backlog (st.streak + 1) = .surfaceErr ∧
    (stepScheduler maxDefers st inp).1.lastErrSet = true ∧
    (stepScheduler maxDefers st inp).1.streak = st.streak + 1 ∧
    (stepScheduler maxDefers st inp).2.action = .surfaceErr := by
  have hDec : decideStaleAuditAction false inp.backlog (st.streak + 1) = .surfaceErr := by
    simp [decideStaleAuditAction, hStreak]
  refine ⟨hDec, ?_⟩
  cases st with
  | mk streak backoffLevel backoffArmed backlogDeferCount compactionsDone lastErrSet =>
    cases inp with
    | mk autonomous backlog staleAudit debtExceedsThreshold moderateDebt compactDidWork
         fallbackStaleErr backoffExpired backlogDeferAgeExpired writeResetBefore writeResetDuring =>
      simp only at hManual hNoBacklog hStale hStreak
      subst hManual hNoBacklog hStale
      cases backoffArmed <;> cases backoffExpired <;>
        simp [stepScheduler, stepAfterBacklogGate, decideStaleAuditAction, hStreak]

/-- Manual first stale audit (`streak == 1`, starting from `st.streak = 0`)
    suppresses transient noise (`lastErrSet = false`) while advancing `streak` to `1`. -/
theorem manual_first_stale_audit_transient_suppressed
    (maxDefers : Nat) (st : SchedulerState) (inp : SchedulerInput)
    (hManual : inp.autonomous = false)
    (hNoBacklog : inp.backlog = 0)
    (hStale : inp.staleAudit = true)
    (hFirst : st.streak = 0) :
    decideStaleAuditAction false inp.backlog 1 = .suppressTransient ∧
    (stepScheduler maxDefers st inp).1.lastErrSet = false ∧
    (stepScheduler maxDefers st inp).1.streak = 1 ∧
    (stepScheduler maxDefers st inp).2.action = .suppressTransient := by
  have hDec : decideStaleAuditAction false inp.backlog 1 = .suppressTransient := by
    simp [decideStaleAuditAction]
  refine ⟨hDec, ?_⟩
  cases st with
  | mk streak backoffLevel backoffArmed backlogDeferCount compactionsDone lastErrSet =>
    cases inp with
    | mk autonomous backlog staleAudit debtExceedsThreshold moderateDebt compactDidWork
         fallbackStaleErr backoffExpired backlogDeferAgeExpired writeResetBefore writeResetDuring =>
      simp only at hManual hNoBacklog hStale hFirst
      subst hManual hNoBacklog hStale hFirst
      cases backoffArmed <;> cases backoffExpired <;>
        simp [stepScheduler, stepAfterBacklogGate, decideStaleAuditAction]

/-- Successful fallback `CompactStorageFull` resets exponential backoff, clears
    `streak` / `backlogDeferCount` / `lastErrSet`, and advances `compactionsDone`
    by `1`. -/
theorem fallback_compaction_resets_backoff_and_advances_progress
    (maxDefers : Nat) (st : SchedulerState) (inp : SchedulerInput)
    (hAuto : inp.autonomous = true)
    (hStale : inp.staleAudit = true)
    (hDidWork : inp.compactDidWork = true)
    (hBackoffClear : st.backoffArmed = false ∨ inp.backoffExpired = true ∨ inp.writeResetBefore = true)
    (hNotDeferred : inp.backlog = 0 ∨ st.backlogDeferCount ≥ maxDefers ∨
      (st.backlogDeferCount > 0 ∧ inp.backlogDeferAgeExpired = true)) :
    let res := stepScheduler maxDefers st inp
    res.2.action = .fallbackCompacted ∧
    res.2.didWork = true ∧
    res.1.backoffLevel = 0 ∧
    res.1.backoffArmed = false ∧
    res.1.streak = 0 ∧
    res.1.backlogDeferCount = 0 ∧
    res.1.lastErrSet = false ∧
    res.1.compactionsDone = st.compactionsDone + 1 := by
  cases st with
  | mk streak backoffLevel backoffArmed backlogDeferCount compactionsDone lastErrSet =>
    cases inp with
    | mk autonomous backlog staleAudit debtExceedsThreshold moderateDebt compactDidWork
         fallbackStaleErr backoffExpired backlogDeferAgeExpired writeResetBefore writeResetDuring =>
      simp only at hAuto hStale hDidWork hBackoffClear hNotDeferred
      subst hAuto hStale hDidWork
      cases backoffArmed <;> cases backoffExpired <;> cases writeResetBefore
      all_goals
        first
        | (simp at hBackoffClear; done)
        | (
          unfold stepScheduler
          rcases hNotDeferred with hZero | hBypass | ⟨hPosDefer, hAgeExp⟩
          · simp [hZero, stepAfterBacklogGate, decideStaleAuditAction]
          · by_cases hPos : backlog > 0
            · have hNotLt : ¬ (backlogDeferCount < maxDefers) := by omega
              simp [hPos, hNotLt, stepAfterBacklogGate, decideStaleAuditAction]
            · simp [hPos, stepAfterBacklogGate, decideStaleAuditAction]
          · by_cases hPos : backlog > 0
            · simp [hPos, hPosDefer, hAgeExp, stepAfterBacklogGate, decideStaleAuditAction]
            · simp [hPos, stepAfterBacklogGate, decideStaleAuditAction]
        )

/-- Failed autonomous fallback compaction returning `ErrCompactStorageAuditStale`
    (`fallbackStaleErr = true`) without a `>= 64 MiB` concurrent foreground-write
    backoff reset (`writeResetDuring = false`) arms exponential backoff
    (`backoffLevel + 1`, `backoffArmed = true`), resets `backlogDeferCount`,
    leaves `compactionsDone` unchanged, and surfaces `lastErrSet` iff the updated
    `streak` reaches `≥ 2`. -/
theorem autonomous_fallback_failure_arms_backoff
    (maxDefers : Nat) (st : SchedulerState) (inp : SchedulerInput)
    (hAuto : inp.autonomous = true)
    (hStale : inp.staleAudit = true)
    (hNoWork : inp.compactDidWork = false)
    (hStaleErr : inp.fallbackStaleErr = true)
    (hNoPreWriteReset : inp.writeResetBefore = false)
    (hNoDuringWriteReset : inp.writeResetDuring = false)
    (hBackoffClear : st.backoffArmed = false ∨ inp.backoffExpired = true)
    (hNotDeferred : inp.backlog = 0 ∨ st.backlogDeferCount ≥ maxDefers ∨
      (st.backlogDeferCount > 0 ∧ inp.backlogDeferAgeExpired = true)) :
    let res := stepScheduler maxDefers st inp
    res.2.action = .fallbackFailed ∧
    res.2.didWork = false ∧
    res.1.backoffLevel = st.backoffLevel + 1 ∧
    res.1.backoffArmed = true ∧
    res.1.streak = st.streak + 1 ∧
    res.1.backlogDeferCount = 0 ∧
    res.1.compactionsDone = st.compactionsDone ∧
    res.1.lastErrSet = decide (st.streak + 1 ≥ 2) := by
  cases st with
  | mk streak backoffLevel backoffArmed backlogDeferCount compactionsDone lastErrSet =>
    cases inp with
    | mk autonomous backlog staleAudit debtExceedsThreshold moderateDebt compactDidWork
         fallbackStaleErr backoffExpired backlogDeferAgeExpired writeResetBefore writeResetDuring =>
      simp only at hAuto hStale hNoWork hStaleErr hNoPreWriteReset hNoDuringWriteReset hBackoffClear hNotDeferred
      subst hAuto hStale hNoWork hStaleErr hNoPreWriteReset hNoDuringWriteReset
      cases backoffArmed <;> cases backoffExpired
      · unfold stepScheduler
        rcases hNotDeferred with hZero | hBypass | ⟨hPosDefer, hAgeExp⟩
        · simp [hZero, stepAfterBacklogGate, decideStaleAuditAction, applyAutonomousBackoff]
        · by_cases hPos : backlog > 0
          · have hNotLt : ¬ (backlogDeferCount < maxDefers) := by omega
            simp [hPos, hNotLt, stepAfterBacklogGate, decideStaleAuditAction, applyAutonomousBackoff]
          · simp [hPos, stepAfterBacklogGate, decideStaleAuditAction, applyAutonomousBackoff]
        · by_cases hPos : backlog > 0
          · simp [hPos, hPosDefer, hAgeExp, stepAfterBacklogGate, decideStaleAuditAction, applyAutonomousBackoff]
          · simp [hPos, stepAfterBacklogGate, decideStaleAuditAction, applyAutonomousBackoff]
      · unfold stepScheduler
        rcases hNotDeferred with hZero | hBypass | ⟨hPosDefer, hAgeExp⟩
        · simp [hZero, stepAfterBacklogGate, decideStaleAuditAction, applyAutonomousBackoff]
        · by_cases hPos : backlog > 0
          · have hNotLt : ¬ (backlogDeferCount < maxDefers) := by omega
            simp [hPos, hNotLt, stepAfterBacklogGate, decideStaleAuditAction, applyAutonomousBackoff]
          · simp [hPos, stepAfterBacklogGate, decideStaleAuditAction, applyAutonomousBackoff]
        · by_cases hPos : backlog > 0
          · simp [hPos, hPosDefer, hAgeExp, stepAfterBacklogGate, decideStaleAuditAction, applyAutonomousBackoff]
          · simp [hPos, stepAfterBacklogGate, decideStaleAuditAction, applyAutonomousBackoff]
      · simp at hBackoffClear
      · unfold stepScheduler
        rcases hNotDeferred with hZero | hBypass | ⟨hPosDefer, hAgeExp⟩
        · simp [hZero, stepAfterBacklogGate, decideStaleAuditAction, applyAutonomousBackoff]
        · by_cases hPos : backlog > 0
          · have hNotLt : ¬ (backlogDeferCount < maxDefers) := by omega
            simp [hPos, hNotLt, stepAfterBacklogGate, decideStaleAuditAction, applyAutonomousBackoff]
          · simp [hPos, stepAfterBacklogGate, decideStaleAuditAction, applyAutonomousBackoff]
        · by_cases hPos : backlog > 0
          · simp [hPos, hPosDefer, hAgeExp, stepAfterBacklogGate, decideStaleAuditAction, applyAutonomousBackoff]
          · simp [hPos, stepAfterBacklogGate, decideStaleAuditAction, applyAutonomousBackoff]

/-! ## 4. NDJSON Oracle Handler (`compaction_liveness/*`) -/

private def normalizeMaxDefers (n : Nat) : Nat :=
  if n == 0 then defaultMaxBacklogDeferrals else n

open OracleJSON in
private def reqObj (j : Json) (label : String) : Except String Json :=
  match j with
  | .obj _ => .ok j
  | _      => .error s!"expected JSON object for {label}"

open OracleJSON in
private def reqBool (j : Json) (key : String) : Except String Bool :=
  match j.getObjVal? key >>= Json.getBool? with
  | some b => .ok b
  | none   => .error s!"missing or non-bool '{key}'"

open OracleJSON in
private def optBool (j : Json) (key : String) (default : Bool) : Except String Bool :=
  match j.getObjVal? key with
  | none           => .ok default
  | some (.bool b) => .ok b
  | some _         => .error s!"non-bool '{key}'"

open OracleJSON in
private def reqNat (j : Json) (key : String) : Except String Nat :=
  match j.getObjVal? key >>= Json.getNat? with
  | some n => .ok n
  | none   => .error s!"missing or non-nat '{key}'"

open OracleJSON in
private def optNat (j : Json) (key : String) (default : Nat) : Except String Nat :=
  match j.getObjVal? key with
  | none => .ok default
  | some v =>
    match v.getNat? with
    | some n => .ok n
    | none   => .error s!"non-nat '{key}'"

open OracleJSON in
private def parseSchedulerState (j : Json) : Except String SchedulerState := do
  let j ← reqObj j "scheduler state"
  let streak            ← optNat  j "streak" 0
  let backoffLevel      ← optNat  j "backoff_level" 0
  let backoffArmed      ← optBool j "backoff_armed" false
  let backlogDeferCount ← optNat  j "backlog_defer_count" 0
  let compactionsDone   ← optNat  j "compactions_done" 0
  let lastErrSet        ← optBool j "last_err_set" false
  return {
    streak            := streak
    backoffLevel      := backoffLevel
    backoffArmed      := backoffArmed
    backlogDeferCount := backlogDeferCount
    compactionsDone   := compactionsDone
    lastErrSet        := lastErrSet
  }

open OracleJSON in
private def parseSchedulerInput (j : Json) : Except String SchedulerInput := do
  let j ← reqObj j "scheduler input"
  let autonomous             ← reqBool j "autonomous"
  let backlog                ← optNat  j "backlog" 0
  let staleAudit             ← optBool j "stale_audit" false
  let debtExceedsThreshold   ← optBool j "debt_exceeds_threshold" false
  let moderateDebt           ← optBool j "moderate_debt" false
  let compactDidWork         ← optBool j "compact_did_work" false
  let fallbackStaleErr       ← optBool j "fallback_stale_err" true
  let backoffExpired         ← optBool j "backoff_expired" true
  let backlogDeferAgeExpired ← optBool j "backlog_defer_age_expired" false
  let writeResetBefore       ← optBool j "write_reset_before" false
  let writeResetDuring       ← optBool j "write_reset_during" false
  return {
    autonomous             := autonomous
    backlog                := backlog
    staleAudit             := staleAudit
    debtExceedsThreshold   := debtExceedsThreshold
    moderateDebt           := moderateDebt
    compactDidWork         := compactDidWork
    fallbackStaleErr       := fallbackStaleErr
    backoffExpired         := backoffExpired
    backlogDeferAgeExpired := backlogDeferAgeExpired
    writeResetBefore       := writeResetBefore
    writeResetDuring       := writeResetDuring
  }

open OracleJSON in
private def parseSchedulerInputList : List Json → Except String (List SchedulerInput)
  | [] => .ok []
  | j :: rest => do
    let item ← parseSchedulerInput j
    let tail ← parseSchedulerInputList rest
    return item :: tail

open OracleJSON in
private def encodeSchedulerState (st : SchedulerState) : Json :=
  .obj [
    ("streak", .num (Int.ofNat st.streak)),
    ("backoff_level", .num (Int.ofNat st.backoffLevel)),
    ("backoff_armed", .bool st.backoffArmed),
    ("backlog_defer_count", .num (Int.ofNat st.backlogDeferCount)),
    ("compactions_done", .num (Int.ofNat st.compactionsDone)),
    ("last_err_set", .bool st.lastErrSet)
  ]

open OracleJSON in
private def encodeStepObs (obs : SchedulerStepObs) : Json :=
  .obj [
    ("action", .str obs.action.toStr),
    ("did_work", .bool obs.didWork),
    ("streak", .num (Int.ofNat obs.state.streak)),
    ("backoff_level", .num (Int.ofNat obs.state.backoffLevel)),
    ("backoff_armed", .bool obs.state.backoffArmed),
    ("backlog_defer_count", .num (Int.ofNat obs.state.backlogDeferCount)),
    ("compactions_done", .num (Int.ofNat obs.state.compactionsDone)),
    ("last_err_set", .bool obs.state.lastErrSet)
  ]

open OracleJSON in
def CompactionLiveness.handleOracle (op : String) (payload : Json) : Except String Json :=
  match op with
  | "decide_stale_audit" => do
    let payload ← reqObj payload "decide_stale_audit payload"
    let autonomous ← reqBool payload "autonomous"
    let backlog    ← reqNat  payload "backlog"
    let streak     ← reqNat  payload "streak"
    let action := decideStaleAuditAction autonomous backlog streak
    return .obj [
      ("action", .str action.toStr)
    ]
  | "step" => do
    let payload ← reqObj payload "step payload"
    let rawMaxDefers ← optNat payload "max_backlog_deferrals" defaultMaxBacklogDeferrals
    let maxDefers := normalizeMaxDefers rawMaxDefers
    let st ← match payload.getObjVal? "state" with
      | some sj => parseSchedulerState sj
      | none    => .ok ({} : SchedulerState)
    let inpJson ← match payload.getObjVal? "input" with
      | some ij => .ok ij
      | none    => .error "missing 'input'"
    let inp ← parseSchedulerInput inpJson
    let (st', obs) := stepScheduler maxDefers st inp
    return .obj [
      ("action", .str obs.action.toStr),
      ("did_work", .bool obs.didWork),
      ("state", encodeSchedulerState st')
    ]
  | "run_trace" => do
    let payload ← reqObj payload "run_trace payload"
    let rawMaxDefers ← optNat payload "max_backlog_deferrals" defaultMaxBacklogDeferrals
    let maxDefers := normalizeMaxDefers rawMaxDefers
    let initial ← match payload.getObjVal? "initial" with
      | some ij => parseSchedulerState ij
      | none    => .ok ({} : SchedulerState)
    let stepsJson ← match payload.getObjVal? "steps" >>= Json.getArr? with
      | some xs => .ok xs
      | none    => .error "missing or non-array 'steps'"
    let steps ← parseSchedulerInputList stepsJson
    let (finalSt, obsList) := runSchedulerTrace maxDefers initial steps
    return .obj [
      ("steps", .arr (obsList.map encodeStepObs)),
      ("final_state", encodeSchedulerState finalSt)
    ]
  | _ => .error s!"unsupported compaction_liveness op: {op}"

end TreeDBProofs

#print axioms TreeDBProofs.autonomous_stale_audit_always_triggers_fallback_regardless_of_backlog
#print axioms TreeDBProofs.autonomous_continuous_writes_no_permanent_starvation
#print axioms TreeDBProofs.manual_repeated_stale_audit_surfaces_error
#print axioms TreeDBProofs.manual_first_stale_audit_transient_suppressed
#print axioms TreeDBProofs.fallback_compaction_resets_backoff_and_advances_progress
#print axioms TreeDBProofs.autonomous_fallback_failure_arms_backoff
