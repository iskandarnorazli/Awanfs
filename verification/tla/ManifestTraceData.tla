------------------------- MODULE ManifestTraceData -------------------------
\* Auto-verified by server/tests/sim_joint_storage_test.rs::sim_fs_manifest_trace_matches_committed_tlc_trace_data (#891).
\* Do not hand-edit; run with UPDATE_TLC_TRACE=1 if the deterministic Manifest DST trace changes.
ValidTrace == <<
  [op |-> "Write", arg |-> 1, viewPos |-> 0, liveSegs |-> 0, cur |-> 1, hadManifest |-> FALSE, visibleRows |-> 1],
  [op |-> "Flush", arg |-> 0, viewPos |-> 0, liveSegs |-> 0, cur |-> 1, hadManifest |-> FALSE, visibleRows |-> 1],
  [op |-> "SyncSegment", arg |-> 1, viewPos |-> 0, liveSegs |-> 0, cur |-> 1, hadManifest |-> FALSE, visibleRows |-> 1],
  [op |-> "WriteManifest", arg |-> 0, viewPos |-> 0, liveSegs |-> 0, cur |-> 1, hadManifest |-> FALSE, visibleRows |-> 1],
  [op |-> "SyncManifest", arg |-> 0, viewPos |-> 1, liveSegs |-> 1, cur |-> 0, hadManifest |-> TRUE, visibleRows |-> 1],
  [op |-> "Write", arg |-> 2, viewPos |-> 1, liveSegs |-> 1, cur |-> 0, hadManifest |-> TRUE, visibleRows |-> 2],
  [op |-> "Flush", arg |-> 0, viewPos |-> 1, liveSegs |-> 1, cur |-> 0, hadManifest |-> TRUE, visibleRows |-> 2],
  [op |-> "SyncSegment", arg |-> 2, viewPos |-> 1, liveSegs |-> 1, cur |-> 0, hadManifest |-> TRUE, visibleRows |-> 2],
  [op |-> "WriteManifest", arg |-> 0, viewPos |-> 1, liveSegs |-> 1, cur |-> 0, hadManifest |-> TRUE, visibleRows |-> 2],
  [op |-> "SyncManifest", arg |-> 0, viewPos |-> 2, liveSegs |-> 2, cur |-> 1, hadManifest |-> TRUE, visibleRows |-> 2],
  [op |-> "Merge", arg |-> 0, viewPos |-> 2, liveSegs |-> 2, cur |-> 1, hadManifest |-> TRUE, visibleRows |-> 2],
  [op |-> "SyncSegment", arg |-> 3, viewPos |-> 2, liveSegs |-> 2, cur |-> 1, hadManifest |-> TRUE, visibleRows |-> 2],
  [op |-> "WriteManifest", arg |-> 0, viewPos |-> 2, liveSegs |-> 2, cur |-> 1, hadManifest |-> TRUE, visibleRows |-> 2],
  [op |-> "SyncManifest", arg |-> 0, viewPos |-> 2, liveSegs |-> 1, cur |-> 0, hadManifest |-> TRUE, visibleRows |-> 2],
  [op |-> "Gc", arg |-> 1, viewPos |-> 2, liveSegs |-> 1, cur |-> 0, hadManifest |-> TRUE, visibleRows |-> 2],
  [op |-> "Gc", arg |-> 2, viewPos |-> 2, liveSegs |-> 1, cur |-> 0, hadManifest |-> TRUE, visibleRows |-> 2],
  [op |-> "Write", arg |-> 3, viewPos |-> 2, liveSegs |-> 1, cur |-> 0, hadManifest |-> TRUE, visibleRows |-> 3],
  [op |-> "Crash", arg |-> 0, viewPos |-> 2, liveSegs |-> 1, cur |-> 0, hadManifest |-> TRUE, visibleRows |-> 3]
>>

IllegalTrace == <<
  [op |-> "Write", arg |-> 1, viewPos |-> 0, liveSegs |-> 0, cur |-> 1, hadManifest |-> FALSE, visibleRows |-> 1],
  [op |-> "Flush", arg |-> 0, viewPos |-> 0, liveSegs |-> 0, cur |-> 1, hadManifest |-> FALSE, visibleRows |-> 1],
  [op |-> "SyncSegment", arg |-> 1, viewPos |-> 0, liveSegs |-> 0, cur |-> 1, hadManifest |-> FALSE, visibleRows |-> 1],
  [op |-> "WriteManifest", arg |-> 0, viewPos |-> 0, liveSegs |-> 0, cur |-> 1, hadManifest |-> FALSE, visibleRows |-> 1],
  [op |-> "SyncManifest", arg |-> 0, viewPos |-> 1, liveSegs |-> 1, cur |-> 0, hadManifest |-> TRUE, visibleRows |-> 1],
  [op |-> "Write", arg |-> 2, viewPos |-> 1, liveSegs |-> 1, cur |-> 0, hadManifest |-> TRUE, visibleRows |-> 2],
  [op |-> "Flush", arg |-> 0, viewPos |-> 1, liveSegs |-> 1, cur |-> 0, hadManifest |-> TRUE, visibleRows |-> 2],
  [op |-> "SyncSegment", arg |-> 2, viewPos |-> 1, liveSegs |-> 1, cur |-> 0, hadManifest |-> TRUE, visibleRows |-> 2],
  [op |-> "WriteManifest", arg |-> 0, viewPos |-> 1, liveSegs |-> 1, cur |-> 0, hadManifest |-> TRUE, visibleRows |-> 2],
  [op |-> "SyncManifest", arg |-> 0, viewPos |-> 2, liveSegs |-> 2, cur |-> 0, hadManifest |-> TRUE, visibleRows |-> 2],
  [op |-> "Merge", arg |-> 0, viewPos |-> 2, liveSegs |-> 2, cur |-> 1, hadManifest |-> TRUE, visibleRows |-> 2],
  [op |-> "SyncSegment", arg |-> 3, viewPos |-> 2, liveSegs |-> 2, cur |-> 1, hadManifest |-> TRUE, visibleRows |-> 2],
  [op |-> "WriteManifest", arg |-> 0, viewPos |-> 2, liveSegs |-> 2, cur |-> 1, hadManifest |-> TRUE, visibleRows |-> 2],
  [op |-> "SyncManifest", arg |-> 0, viewPos |-> 2, liveSegs |-> 1, cur |-> 0, hadManifest |-> TRUE, visibleRows |-> 2],
  [op |-> "Gc", arg |-> 1, viewPos |-> 2, liveSegs |-> 1, cur |-> 0, hadManifest |-> TRUE, visibleRows |-> 2],
  [op |-> "Gc", arg |-> 2, viewPos |-> 2, liveSegs |-> 1, cur |-> 0, hadManifest |-> TRUE, visibleRows |-> 2],
  [op |-> "Write", arg |-> 3, viewPos |-> 2, liveSegs |-> 1, cur |-> 0, hadManifest |-> TRUE, visibleRows |-> 3],
  [op |-> "Crash", arg |-> 0, viewPos |-> 2, liveSegs |-> 1, cur |-> 0, hadManifest |-> TRUE, visibleRows |-> 3]
>>
================================================================================
