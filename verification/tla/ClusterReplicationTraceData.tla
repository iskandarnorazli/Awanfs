-------------------- MODULE ClusterReplicationTraceData --------------------
\* Auto-verified by server/tests/cluster_dst_test.rs::cluster_dst_trace_matches_committed_tlc_trace_data (#891).
\* Do not hand-edit; run with UPDATE_TLC_TRACE=1 if the deterministic Cluster DST trace changes.
ValidTrace == <<
  [op |-> "AcceptWrite", client |-> "c1", node |-> "n1", expected |-> "none", src |-> "n1", dst |-> "n1", epoch |-> 1, leader |-> "n1", ackedCount |-> 0, logLens |-> [n1 |-> 1, n2 |-> 0, n3 |-> 0]],
  [op |-> "Replicate", client |-> "c1", node |-> "n1", expected |-> "none", src |-> "n1", dst |-> "n2", epoch |-> 1, leader |-> "n1", ackedCount |-> 0, logLens |-> [n1 |-> 1, n2 |-> 1, n3 |-> 0]],
  [op |-> "AckWrite", client |-> "c1", node |-> "n1", expected |-> "none", src |-> "n1", dst |-> "n1", epoch |-> 1, leader |-> "n1", ackedCount |-> 1, logLens |-> [n1 |-> 1, n2 |-> 1, n3 |-> 0]],
  [op |-> "ExpireLease", client |-> "c1", node |-> "n1", expected |-> "none", src |-> "n1", dst |-> "n1", epoch |-> 1, leader |-> "n1", ackedCount |-> 1, logLens |-> [n1 |-> 1, n2 |-> 1, n3 |-> 0]],
  [op |-> "Failover", client |-> "c1", node |-> "n2", expected |-> "none", src |-> "n1", dst |-> "n1", epoch |-> 2, leader |-> "n2", ackedCount |-> 1, logLens |-> [n1 |-> 1, n2 |-> 1, n3 |-> 0]],
  [op |-> "AcceptWrite", client |-> "c2", node |-> "n2", expected |-> "c1", src |-> "n1", dst |-> "n1", epoch |-> 2, leader |-> "n2", ackedCount |-> 1, logLens |-> [n1 |-> 1, n2 |-> 2, n3 |-> 0]],
  [op |-> "Replicate", client |-> "c2", node |-> "n2", expected |-> "c1", src |-> "n2", dst |-> "n1", epoch |-> 2, leader |-> "n2", ackedCount |-> 1, logLens |-> [n1 |-> 2, n2 |-> 2, n3 |-> 0]],
  [op |-> "AckWrite", client |-> "c2", node |-> "n2", expected |-> "c1", src |-> "n1", dst |-> "n1", epoch |-> 2, leader |-> "n2", ackedCount |-> 2, logLens |-> [n1 |-> 2, n2 |-> 2, n3 |-> 0]],
  [op |-> "CrashNode", client |-> "c2", node |-> "n3", expected |-> "none", src |-> "n1", dst |-> "n1", epoch |-> 2, leader |-> "n2", ackedCount |-> 2, logLens |-> [n1 |-> 2, n2 |-> 2, n3 |-> 0]],
  [op |-> "AcceptWrite", client |-> "c3", node |-> "n2", expected |-> "none", src |-> "n1", dst |-> "n1", epoch |-> 2, leader |-> "n2", ackedCount |-> 2, logLens |-> [n1 |-> 2, n2 |-> 3, n3 |-> 0]],
  [op |-> "Replicate", client |-> "c3", node |-> "n2", expected |-> "none", src |-> "n2", dst |-> "n1", epoch |-> 2, leader |-> "n2", ackedCount |-> 2, logLens |-> [n1 |-> 3, n2 |-> 3, n3 |-> 0]],
  [op |-> "AckWrite", client |-> "c3", node |-> "n2", expected |-> "none", src |-> "n1", dst |-> "n1", epoch |-> 2, leader |-> "n2", ackedCount |-> 3, logLens |-> [n1 |-> 3, n2 |-> 3, n3 |-> 0]]
>>

IllegalTrace == <<
  [op |-> "AcceptWrite", client |-> "c1", node |-> "n1", expected |-> "none", src |-> "n1", dst |-> "n1", epoch |-> 1, leader |-> "n1", ackedCount |-> 0, logLens |-> [n1 |-> 1, n2 |-> 0, n3 |-> 0]],
  [op |-> "AckWrite", client |-> "c1", node |-> "n1", expected |-> "none", src |-> "n1", dst |-> "n1", epoch |-> 1, leader |-> "n1", ackedCount |-> 1, logLens |-> [n1 |-> 1, n2 |-> 0, n3 |-> 0]],
  [op |-> "AckWrite", client |-> "c1", node |-> "n1", expected |-> "none", src |-> "n1", dst |-> "n1", epoch |-> 1, leader |-> "n1", ackedCount |-> 1, logLens |-> [n1 |-> 1, n2 |-> 1, n3 |-> 0]],
  [op |-> "ExpireLease", client |-> "c1", node |-> "n1", expected |-> "none", src |-> "n1", dst |-> "n1", epoch |-> 1, leader |-> "n1", ackedCount |-> 1, logLens |-> [n1 |-> 1, n2 |-> 1, n3 |-> 0]],
  [op |-> "Failover", client |-> "c1", node |-> "n2", expected |-> "none", src |-> "n1", dst |-> "n1", epoch |-> 2, leader |-> "n2", ackedCount |-> 1, logLens |-> [n1 |-> 1, n2 |-> 1, n3 |-> 0]],
  [op |-> "AcceptWrite", client |-> "c2", node |-> "n2", expected |-> "c1", src |-> "n1", dst |-> "n1", epoch |-> 2, leader |-> "n2", ackedCount |-> 1, logLens |-> [n1 |-> 1, n2 |-> 2, n3 |-> 0]],
  [op |-> "Replicate", client |-> "c2", node |-> "n2", expected |-> "c1", src |-> "n2", dst |-> "n1", epoch |-> 2, leader |-> "n2", ackedCount |-> 1, logLens |-> [n1 |-> 2, n2 |-> 2, n3 |-> 0]],
  [op |-> "AckWrite", client |-> "c2", node |-> "n2", expected |-> "c1", src |-> "n1", dst |-> "n1", epoch |-> 2, leader |-> "n2", ackedCount |-> 2, logLens |-> [n1 |-> 2, n2 |-> 2, n3 |-> 0]],
  [op |-> "CrashNode", client |-> "c2", node |-> "n3", expected |-> "none", src |-> "n1", dst |-> "n1", epoch |-> 2, leader |-> "n2", ackedCount |-> 2, logLens |-> [n1 |-> 2, n2 |-> 2, n3 |-> 0]],
  [op |-> "AcceptWrite", client |-> "c3", node |-> "n2", expected |-> "none", src |-> "n1", dst |-> "n1", epoch |-> 2, leader |-> "n2", ackedCount |-> 2, logLens |-> [n1 |-> 2, n2 |-> 3, n3 |-> 0]],
  [op |-> "Replicate", client |-> "c3", node |-> "n2", expected |-> "none", src |-> "n2", dst |-> "n1", epoch |-> 2, leader |-> "n2", ackedCount |-> 2, logLens |-> [n1 |-> 3, n2 |-> 3, n3 |-> 0]],
  [op |-> "AckWrite", client |-> "c3", node |-> "n2", expected |-> "none", src |-> "n1", dst |-> "n1", epoch |-> 2, leader |-> "n2", ackedCount |-> 3, logLens |-> [n1 |-> 3, n2 |-> 3, n3 |-> 0]]
>>
================================================================================
