-------------------------- MODULE GroupCommitTrace --------------------------
(*
  #891: TLC trace validation over deterministic DST executions of
  fsm::group_commit_step + fsm::waiter_step + fsm::durability_route
  (server/tests/sim_joint_storage_test.rs) against GroupCommit.tla.
*)
EXTENDS Naturals, FiniteSets, Sequences, TLC, GroupCommitTraceData

CONSTANTS
  Writers,
  FastWriters,
  StrictWriters,
  FastAdvancesSynced,
  TargetAfterSync,
  SyncCanFail,
  Poison,
  ElectNextSyncer,
  DropHandoff,
  EnforceSingleSyncer,
  StrictElection,
  AllowAckAboveSynced,
  UseIllegalTrace

VARIABLES
  written, disk, lost, synced, syncing, poisoned, pc, woken, elected, seq, target,
  tpc

traceVars == <<written, disk, lost, synced, syncing, poisoned, pc, woken, elected, seq, target, tpc>>

GC == INSTANCE GroupCommit

ActiveTrace == IF UseIllegalTrace THEN IllegalTrace ELSE ValidTrace

ObservedMatches(ev) ==
  /\ written' = ev.written
  /\ synced' = ev.synced
  /\ syncing' = ev.syncing
  /\ poisoned' = ev.poisoned
  /\ elected' = ev.elected

ActionMatches(ev) ==
  \/ (ev.op = "Write" /\ GC!Write(ev.w))
  \/ (ev.op = "Ask" /\ GC!Ask(ev.w))
  \/ (ev.op = "FastAsk" /\ GC!FastAsk(ev.w))
  \/ (ev.op = "StrictReadTarget" /\ GC!StrictReadTarget(ev.w))
  \/ (ev.op = "StrictFileSync" /\ GC!StrictFileSync(ev.w))
  \/ (ev.op = "StrictSyncFails" /\ GC!StrictSyncFails(ev.w))
  \/ (ev.op = "StrictMark" /\ GC!StrictMark(ev.w))
  \/ (ev.op = "ReadTarget" /\ GC!ReadTarget(ev.w))
  \/ (ev.op = "FileSync" /\ GC!FileSync(ev.w))
  \/ (ev.op = "SyncFails" /\ GC!SyncFails(ev.w))
  \/ (ev.op = "Mark" /\ GC!Mark(ev.w))
  \/ (ev.op = "Cancel" /\ GC!Cancel(ev.w))

TraceInit ==
  /\ GC!Init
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
  /\ GC!TypeOK
  /\ tpc \in 1..(Len(ActiveTrace) + 1)

TraceAckedIsOnDisk == GC!AckedIsOnDisk
TraceDurableAckedSynced == GC!DurableAckedSynced
TraceOneSyncer == GC!OneSyncer
TraceAtMostOneElected == GC!AtMostOneElected

TraceCompleted == <>(tpc = Len(ActiveTrace) + 1)
================================================================================
