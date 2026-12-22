-------------------------- MODULE RebalanceMoveTrace --------------------------
(*
  Live post-commit TLC trace replay for real rebalance_move_step + ClusterState
  executions (server/tests/v060_tla_trace_parity_test.rs) against RebalanceMove.tla.
*)
EXTENDS Naturals, FiniteSets, Sequences, TLC, RebalanceMoveTraceData

CONSTANTS
  Nodes, InitReplicas, Incoming, Outgoing,
  RequireCatchUpBeforeUnion, UnionBeforeRemove, CommitAfterRpcs,
  UseIllegalTrace

VARIABLES
  phase, replicas, caughtUp, epoch, phase2aDone, phase2bDone, tpc

traceVars == <<phase, replicas, caughtUp, epoch, phase2aDone, phase2bDone, tpc>>

RM == INSTANCE RebalanceMove

ActiveTrace == IF UseIllegalTrace THEN IllegalTrace ELSE ValidTrace

ObservedMatches(ev) ==
  /\ phase' = ev.phase
  /\ Cardinality(replicas') = ev.replicaCount
  /\ epoch' = ev.epoch
  /\ phase2aDone' = ev.phase2aDone
  /\ phase2bDone' = ev.phase2bDone

ActionMatches(ev) ==
  \/ (ev.op = "StartCatchUp" /\ RM!StartCatchUp)
  \/ (ev.op = "CompleteCatchUp" /\ RM!CompleteCatchUp)
  \/ (ev.op = "Phase2aUnion" /\ RM!Phase2aUnion)
  \/ (ev.op = "Phase2bRemove" /\ RM!Phase2bRemove)
  \/ (ev.op = "Commit" /\ RM!Commit)
  \/ (ev.op = "Abort" /\ RM!Abort)

TraceInit ==
  /\ RM!Init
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
  /\ RM!TypeOK
  /\ tpc \in 1..(Len(ActiveTrace) + 1)

TraceQuorum == RM!ReplicaQuorumMaintained
TraceCommittedTopology == RM!CommittedMatchesFinalTopology

TraceCompleted == <>(tpc = Len(ActiveTrace) + 1)
================================================================================
