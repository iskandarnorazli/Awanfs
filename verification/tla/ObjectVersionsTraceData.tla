--------------------- MODULE ObjectVersionsTraceData ---------------------
\* Auto-verified by server/tests/sim_s3_stateful_test.rs::sim_fs_object_versions_trace_matches_committed_tlc_trace_data (#891).
\* Do not hand-edit; run with UPDATE_TLC_TRACE=1 if the deterministic ObjectVersions DST trace changes.
ValidTrace == <<
  [op |-> "Acquire", p |-> "w1", present |-> FALSE, val |-> "none", attr |-> "none", hist |-> FALSE, versioning |-> FALSE],
  [op |-> "Reserve", p |-> "w1", present |-> FALSE, val |-> "none", attr |-> "none", hist |-> FALSE, versioning |-> FALSE],
  [op |-> "Write", p |-> "w1", present |-> FALSE, val |-> "none", attr |-> "none", hist |-> FALSE, versioning |-> FALSE],
  [op |-> "Index", p |-> "w1", present |-> TRUE, val |-> "w1", attr |-> "none", hist |-> FALSE, versioning |-> FALSE],
  [op |-> "Release", p |-> "w1", present |-> TRUE, val |-> "w1", attr |-> "none", hist |-> FALSE, versioning |-> FALSE],
  [op |-> "VersionOn", p |-> "w1", present |-> TRUE, val |-> "w1", attr |-> "none", hist |-> FALSE, versioning |-> TRUE],
  [op |-> "Acquire", p |-> "w2", present |-> TRUE, val |-> "w1", attr |-> "none", hist |-> FALSE, versioning |-> TRUE],
  [op |-> "Reserve", p |-> "w2", present |-> TRUE, val |-> "w1", attr |-> "none", hist |-> FALSE, versioning |-> TRUE],
  [op |-> "Write", p |-> "w2", present |-> TRUE, val |-> "w1", attr |-> "none", hist |-> FALSE, versioning |-> TRUE],
  [op |-> "Index", p |-> "w2", present |-> TRUE, val |-> "w2", attr |-> "none", hist |-> TRUE, versioning |-> TRUE],
  [op |-> "Release", p |-> "w2", present |-> TRUE, val |-> "w2", attr |-> "none", hist |-> TRUE, versioning |-> TRUE],
  [op |-> "Acquire", p |-> "u1", present |-> TRUE, val |-> "w2", attr |-> "none", hist |-> TRUE, versioning |-> TRUE],
  [op |-> "Reserve", p |-> "u1", present |-> TRUE, val |-> "w2", attr |-> "none", hist |-> TRUE, versioning |-> TRUE],
  [op |-> "Write", p |-> "u1", present |-> TRUE, val |-> "w2", attr |-> "none", hist |-> TRUE, versioning |-> TRUE],
  [op |-> "Index", p |-> "u1", present |-> TRUE, val |-> "w2", attr |-> "u1", hist |-> TRUE, versioning |-> TRUE],
  [op |-> "Release", p |-> "u1", present |-> TRUE, val |-> "w2", attr |-> "u1", hist |-> TRUE, versioning |-> TRUE],
  [op |-> "Acquire", p |-> "d1", present |-> TRUE, val |-> "w2", attr |-> "u1", hist |-> TRUE, versioning |-> TRUE],
  [op |-> "Reserve", p |-> "d1", present |-> TRUE, val |-> "w2", attr |-> "u1", hist |-> TRUE, versioning |-> TRUE],
  [op |-> "Write", p |-> "d1", present |-> TRUE, val |-> "w2", attr |-> "u1", hist |-> TRUE, versioning |-> TRUE],
  [op |-> "Index", p |-> "d1", present |-> FALSE, val |-> "none", attr |-> "none", hist |-> TRUE, versioning |-> TRUE],
  [op |-> "Release", p |-> "d1", present |-> FALSE, val |-> "none", attr |-> "none", hist |-> TRUE, versioning |-> TRUE]
>>

IllegalTrace == <<
  [op |-> "Acquire", p |-> "w1", present |-> FALSE, val |-> "none", attr |-> "none", hist |-> FALSE, versioning |-> FALSE],
  [op |-> "Reserve", p |-> "w1", present |-> FALSE, val |-> "none", attr |-> "none", hist |-> FALSE, versioning |-> FALSE],
  [op |-> "Write", p |-> "w1", present |-> FALSE, val |-> "none", attr |-> "none", hist |-> FALSE, versioning |-> FALSE],
  [op |-> "Index", p |-> "w1", present |-> TRUE, val |-> "w1", attr |-> "none", hist |-> FALSE, versioning |-> FALSE],
  [op |-> "Release", p |-> "w1", present |-> TRUE, val |-> "w1", attr |-> "none", hist |-> FALSE, versioning |-> FALSE],
  [op |-> "VersionOn", p |-> "w1", present |-> TRUE, val |-> "w1", attr |-> "none", hist |-> FALSE, versioning |-> TRUE],
  [op |-> "Acquire", p |-> "w2", present |-> TRUE, val |-> "w1", attr |-> "none", hist |-> FALSE, versioning |-> TRUE],
  [op |-> "Reserve", p |-> "w2", present |-> TRUE, val |-> "w1", attr |-> "none", hist |-> FALSE, versioning |-> TRUE],
  [op |-> "Write", p |-> "w2", present |-> TRUE, val |-> "w1", attr |-> "none", hist |-> FALSE, versioning |-> TRUE],
  [op |-> "Index", p |-> "w2", present |-> TRUE, val |-> "w2", attr |-> "none", hist |-> TRUE, versioning |-> TRUE],
  [op |-> "Release", p |-> "w2", present |-> TRUE, val |-> "w2", attr |-> "none", hist |-> TRUE, versioning |-> TRUE],
  [op |-> "Acquire", p |-> "u1", present |-> TRUE, val |-> "w2", attr |-> "none", hist |-> TRUE, versioning |-> TRUE],
  [op |-> "Reserve", p |-> "u1", present |-> TRUE, val |-> "w2", attr |-> "none", hist |-> TRUE, versioning |-> TRUE],
  [op |-> "Write", p |-> "u1", present |-> TRUE, val |-> "w2", attr |-> "none", hist |-> TRUE, versioning |-> TRUE],
  [op |-> "Index", p |-> "u1", present |-> TRUE, val |-> "w2", attr |-> "u1", hist |-> TRUE, versioning |-> TRUE],
  [op |-> "Release", p |-> "u1", present |-> TRUE, val |-> "w2", attr |-> "u1", hist |-> TRUE, versioning |-> TRUE],
  [op |-> "Acquire", p |-> "d1", present |-> TRUE, val |-> "w2", attr |-> "u1", hist |-> TRUE, versioning |-> TRUE],
  [op |-> "Reserve", p |-> "d1", present |-> TRUE, val |-> "w2", attr |-> "u1", hist |-> TRUE, versioning |-> TRUE],
  [op |-> "Write", p |-> "d1", present |-> TRUE, val |-> "w2", attr |-> "u1", hist |-> TRUE, versioning |-> TRUE],
  [op |-> "Index", p |-> "d1", present |-> TRUE, val |-> "w2", attr |-> "none", hist |-> TRUE, versioning |-> TRUE],
  [op |-> "Release", p |-> "d1", present |-> FALSE, val |-> "none", attr |-> "none", hist |-> TRUE, versioning |-> TRUE]
>>
================================================================================
