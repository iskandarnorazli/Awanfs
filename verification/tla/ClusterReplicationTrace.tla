----------------------- MODULE ClusterReplicationTrace -----------------------
(*
  #891: TLC trace validation over deterministic multi-node DST executions of
  ClusterState + ReplicaStore (server/tests/cluster_dst_test.rs) against
  ClusterReplication.tla.

  Each step in ActiveTrace (from ClusterReplicationTraceData.tla, emitted by
  `cluster_dst_trace_matches_committed_tlc_trace_data`) names the concrete
  operation plus the post-step epoch, leader, acked count, and per-node log
  lengths observed in real Rust code.
*)
EXTENDS Naturals, FiniteSets, Sequences, TLC, ClusterReplicationTraceData

CONSTANTS
  Nodes,
  InitLeader,
  Clients,
  InmClients,
  IfMatchClients,
  MaxEpoch,
  MaxCrashes,
  RequireQuorum,
  CheckLeaseOnCommit,
  WaitLeaseExpiryOnFailover,
  FenceOldEpoch,
  UseIllegalTrace

VARIABLES
  epoch, leader, leaseValid, crashed, partitioned, knownEpoch, nodeRole,
  log, clientState, clientLeader, clientEpoch, clientExpected, ackedHistory,
  tpc

traceVars == <<epoch, leader, leaseValid, crashed, partitioned, knownEpoch, nodeRole,
               log, clientState, clientLeader, clientEpoch, clientExpected, ackedHistory,
               tpc>>

CR == INSTANCE ClusterReplication

ActiveTrace == IF UseIllegalTrace THEN IllegalTrace ELSE ValidTrace

ObservedMatches(ev) ==
  /\ epoch' = ev.epoch
  /\ leader' = ev.leader
  /\ Len(ackedHistory') = ev.ackedCount
  /\ \A n \in Nodes : Len(log'[n]) = ev.logLens[n]

ActionMatches(ev) ==
  \/ (ev.op = "AcceptWrite" /\ CR!AcceptWrite(ev.client, ev.node, ev.expected))
  \/ (ev.op = "Replicate" /\ CR!Replicate(ev.src, ev.dst))
  \/ (ev.op = "AckWrite" /\ CR!AckWrite(ev.client))
  \/ (ev.op = "ExpireLease" /\ CR!ExpireLease(ev.node))
  \/ (ev.op = "Failover" /\ CR!Failover(ev.node))
  \/ (ev.op = "CrashNode" /\ CR!CrashNode(ev.node))
  \/ (ev.op = "PartitionNode" /\ CR!PartitionNode(ev.node))
  \/ (ev.op = "HealPartition" /\ CR!HealPartition)

TraceInit ==
  /\ CR!Init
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
  /\ CR!TypeOK
  /\ tpc \in 1..(Len(ActiveTrace) + 1)

TraceAtMostOneActiveLeader == CR!AtMostOneActiveLeader
TraceAckedWriteDurableAcrossFailover == CR!AckedWriteDurableAcrossFailover
TraceCasLinearizable == CR!CasLinearizable
TraceIfNoneMatchAtMostOnce == CR!IfNoneMatchAtMostOnce

TraceCompleted == <>(tpc = Len(ActiveTrace) + 1)
================================================================================
