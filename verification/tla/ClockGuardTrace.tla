--------------------------- MODULE ClockGuardTrace ---------------------------
(*
  Live post-commit TLC trace replay for real ClockGuard + ManualClock executions
  (server/tests/v060_tla_trace_parity_test.rs) against ClockGuard.tla.
*)
EXTENDS Naturals, Sequences, TLC, ClockGuardTraceData

CONSTANTS
  Threshold, MaxWall, MaxMono, MaxRestarts, RetainUntil,
  PreserveWarmAnchor, PersistFreezeAcrossReboot, BlockReleaseWhileFrozen,
  UseIllegalTrace

VARIABLES
  wall, mono, bootId, trueWall, anchorWall, anchorMono, lastTrustedWall,
  guardState, rebootFrozen, cpFrozen, cpAnchorWall, cpAnchorMono, cpBootId,
  cpTrustedWall, restarts, complianceReleased,
  tpc

traceVars == <<wall, mono, bootId, trueWall, anchorWall, anchorMono, lastTrustedWall,
               guardState, rebootFrozen, cpFrozen, cpAnchorWall, cpAnchorMono, cpBootId,
               cpTrustedWall, restarts, complianceReleased, tpc>>

CG == INSTANCE ClockGuard

ActiveTrace == IF UseIllegalTrace THEN IllegalTrace ELSE ValidTrace

ObservedMatches(ev) ==
  /\ guardState' = ev.guardState
  /\ rebootFrozen' = ev.rebootFrozen
  /\ cpFrozen' = ev.cpFrozen
  /\ complianceReleased' = ev.complianceReleased

ActionMatches(ev) ==
  \/ (ev.op = "AdvanceBoth" /\ CG!AdvanceBoth)
  \/ (ev.op = "WallJump" /\ CG!WallJump(ev.delta))
  \/ (ev.op = "WallCorrect" /\ CG!WallCorrect)
  \/ (ev.op = "Sample" /\ CG!Sample)
  \/ (ev.op = "PersistCheckpoint" /\ CG!PersistCheckpoint)
  \/ (ev.op = "WarmRestart" /\ CG!WarmRestart)
  \/ (ev.op = "ColdReboot" /\ CG!ColdReboot)
  \/ (ev.op = "AttemptComplianceDelete" /\ CG!AttemptComplianceDelete)

TraceInit ==
  /\ CG!Init
  /\ tpc = 1

TraceStep ==
  /\ tpc <= Len(ActiveTrace)
  /\ LET ev == ActiveTrace[tpc]
     IN /\ ActionMatches(ev)
        /\ ObservedMatches(ev)
  /\ tpc' = tpc + 1

TraceDone ==
  /\ tpc = Len(ActiveTrace) + 1
  /\ UNCHANGED traceVars

TraceNext == TraceStep \/ TraceDone

TraceSpec == TraceInit /\ [][TraceNext]_traceVars /\ WF_traceVars(TraceStep)

TraceTypeOK ==
  /\ CG!TypeOK
  /\ tpc \in 1..(Len(ActiveTrace) + 1)

TraceComplianceProtected == CG!ComplianceProtectedBeyondThreshold

TraceCompleted == <>(tpc = Len(ActiveTrace) + 1)
================================================================================
