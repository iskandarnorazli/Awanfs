--------------------------- MODULE PoolErasureTrace ---------------------------
(*
  Live post-commit TLC trace replay for real 4-drive (3+1) DrivePool executions
  (server/tests/v060_tla_trace_parity_test.rs) against PoolErasure.tla.
*)
EXTENDS Naturals, FiniteSets, Sequences, TLC, PoolErasureTraceData

CONSTANTS
  Drives, DataShards, MaxVer, RequireQuorumWrite, ReadRequiresLatestGen,
  UseIllegalTrace

VARIABLES
  driveHealth, driveVer, ackedVer, nextVer, lastRead, readStale, tpc

traceVars == <<driveHealth, driveVer, ackedVer, nextVer, lastRead, readStale, tpc>>

PE == INSTANCE PoolErasure

ActiveTrace == IF UseIllegalTrace THEN IllegalTrace ELSE ValidTrace

ObservedMatches(ev) ==
  /\ ackedVer' = ev.ackedVer
  /\ lastRead' = ev.lastRead
  /\ Cardinality({d \in Drives : driveHealth'[d] = "online"}) = ev.onlineCount

ActionMatches(ev) ==
  \/ (ev.op = "DriveOffline" /\ PE!DriveOffline(ev.drive))
  \/ (ev.op = "DriveOnline" /\ PE!DriveOnline(ev.drive))
  \/ (ev.op = "WriteStripe" /\ PE!WriteStripe)
  \/ (ev.op = "ReadStripe" /\ PE!ReadStripe)
  \/ (ev.op = "RepairDrive" /\ PE!RepairDrive(ev.drive))

TraceInit ==
  /\ PE!Init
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
  /\ PE!TypeOK
  /\ tpc \in 1..(Len(ActiveTrace) + 1)

TraceAckedRecoverable == PE!AckedStripeRecoverable
TraceReadFresh == PE!ReadNeverReturnsStale

TraceCompleted == <>(tpc = Len(ActiveTrace) + 1)
================================================================================
