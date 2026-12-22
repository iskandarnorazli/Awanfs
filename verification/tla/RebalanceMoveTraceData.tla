---------------------- MODULE RebalanceMoveTraceData ----------------------
\* Auto-verified by server/tests/v060_tla_trace_parity_test.rs::rebalance_move_live_trace_matches_committed_tlc_trace_data.
ValidTrace == <<
  [op |-> "StartCatchUp", phase |-> "catching_up", replicaCount |-> 3, epoch |-> 1, phase2aDone |-> FALSE, phase2bDone |-> FALSE],
  [op |-> "CompleteCatchUp", phase |-> "caught_up", replicaCount |-> 3, epoch |-> 1, phase2aDone |-> FALSE, phase2bDone |-> FALSE],
  [op |-> "Phase2aUnion", phase |-> "caught_up", replicaCount |-> 4, epoch |-> 2, phase2aDone |-> TRUE, phase2bDone |-> FALSE],
  [op |-> "Phase2bRemove", phase |-> "caught_up", replicaCount |-> 3, epoch |-> 2, phase2aDone |-> TRUE, phase2bDone |-> TRUE],
  [op |-> "Commit", phase |-> "committed", replicaCount |-> 3, epoch |-> 2, phase2aDone |-> TRUE, phase2bDone |-> TRUE]
>>

IllegalTrace == <<
  [op |-> "StartCatchUp", phase |-> "catching_up", replicaCount |-> 3, epoch |-> 1, phase2aDone |-> FALSE, phase2bDone |-> FALSE],
  [op |-> "CompleteCatchUp", phase |-> "caught_up", replicaCount |-> 3, epoch |-> 1, phase2aDone |-> FALSE, phase2bDone |-> FALSE],
  [op |-> "Commit", phase |-> "committed", replicaCount |-> 3, epoch |-> 1, phase2aDone |-> FALSE, phase2bDone |-> FALSE]
>>
================================================================================
