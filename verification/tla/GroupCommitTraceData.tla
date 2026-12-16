----------------------- MODULE GroupCommitTraceData -----------------------
\* Auto-verified by server/tests/sim_joint_storage_test.rs::sim_fs_group_commit_trace_matches_committed_tlc_trace_data (#891).
\* Do not hand-edit; run with UPDATE_TLC_TRACE=1 if the deterministic GroupCommit DST trace changes.
ValidTrace == <<
  [op |-> "Write", w |-> "w1", written |-> 1, synced |-> 0, syncing |-> FALSE, poisoned |-> FALSE, elected |-> "none"],
  [op |-> "Ask", w |-> "w1", written |-> 1, synced |-> 0, syncing |-> TRUE, poisoned |-> FALSE, elected |-> "none"],
  [op |-> "Write", w |-> "w2", written |-> 2, synced |-> 0, syncing |-> TRUE, poisoned |-> FALSE, elected |-> "none"],
  [op |-> "Ask", w |-> "w2", written |-> 2, synced |-> 0, syncing |-> TRUE, poisoned |-> FALSE, elected |-> "none"],
  [op |-> "Write", w |-> "w3", written |-> 3, synced |-> 0, syncing |-> TRUE, poisoned |-> FALSE, elected |-> "none"],
  [op |-> "FastAsk", w |-> "w3", written |-> 3, synced |-> 0, syncing |-> TRUE, poisoned |-> FALSE, elected |-> "none"],
  [op |-> "ReadTarget", w |-> "w1", written |-> 3, synced |-> 0, syncing |-> TRUE, poisoned |-> FALSE, elected |-> "none"],
  [op |-> "FileSync", w |-> "w1", written |-> 3, synced |-> 0, syncing |-> TRUE, poisoned |-> FALSE, elected |-> "none"],
  [op |-> "Mark", w |-> "w1", written |-> 3, synced |-> 3, syncing |-> FALSE, poisoned |-> FALSE, elected |-> "none"],
  [op |-> "Ask", w |-> "w1", written |-> 3, synced |-> 3, syncing |-> FALSE, poisoned |-> FALSE, elected |-> "none"],
  [op |-> "Ask", w |-> "w2", written |-> 3, synced |-> 3, syncing |-> FALSE, poisoned |-> FALSE, elected |-> "none"]
>>

IllegalTrace == <<
  [op |-> "Write", w |-> "w1", written |-> 1, synced |-> 0, syncing |-> FALSE, poisoned |-> FALSE, elected |-> "none"],
  [op |-> "Ask", w |-> "w1", written |-> 1, synced |-> 0, syncing |-> TRUE, poisoned |-> FALSE, elected |-> "none"],
  [op |-> "Write", w |-> "w2", written |-> 2, synced |-> 0, syncing |-> TRUE, poisoned |-> FALSE, elected |-> "none"],
  [op |-> "Ask", w |-> "w2", written |-> 2, synced |-> 0, syncing |-> TRUE, poisoned |-> FALSE, elected |-> "none"],
  [op |-> "Write", w |-> "w3", written |-> 3, synced |-> 0, syncing |-> TRUE, poisoned |-> FALSE, elected |-> "none"],
  [op |-> "FastAsk", w |-> "w3", written |-> 3, synced |-> 3, syncing |-> TRUE, poisoned |-> FALSE, elected |-> "none"],
  [op |-> "ReadTarget", w |-> "w1", written |-> 3, synced |-> 0, syncing |-> TRUE, poisoned |-> FALSE, elected |-> "none"],
  [op |-> "FileSync", w |-> "w1", written |-> 3, synced |-> 0, syncing |-> TRUE, poisoned |-> FALSE, elected |-> "none"],
  [op |-> "Mark", w |-> "w1", written |-> 3, synced |-> 3, syncing |-> FALSE, poisoned |-> FALSE, elected |-> "none"],
  [op |-> "Ask", w |-> "w1", written |-> 3, synced |-> 3, syncing |-> FALSE, poisoned |-> FALSE, elected |-> "none"],
  [op |-> "Ask", w |-> "w2", written |-> 3, synced |-> 3, syncing |-> FALSE, poisoned |-> FALSE, elected |-> "none"]
>>
================================================================================
