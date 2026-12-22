----------------------- MODULE ClockGuardTraceData -----------------------
\* Auto-verified by server/tests/v060_tla_trace_parity_test.rs::clock_guard_live_trace_matches_committed_tlc_trace_data.
ValidTrace == <<
  [op |-> "WallJump", delta |-> 2, guardState |-> "normal", rebootFrozen |-> FALSE, cpFrozen |-> FALSE, complianceReleased |-> FALSE],
  [op |-> "Sample", delta |-> 0, guardState |-> "normal", rebootFrozen |-> FALSE, cpFrozen |-> FALSE, complianceReleased |-> FALSE],
  [op |-> "PersistCheckpoint", delta |-> 0, guardState |-> "normal", rebootFrozen |-> FALSE, cpFrozen |-> FALSE, complianceReleased |-> FALSE],
  [op |-> "WarmRestart", delta |-> 0, guardState |-> "normal", rebootFrozen |-> FALSE, cpFrozen |-> FALSE, complianceReleased |-> FALSE],
  [op |-> "WallJump", delta |-> 2, guardState |-> "normal", rebootFrozen |-> FALSE, cpFrozen |-> FALSE, complianceReleased |-> FALSE],
  [op |-> "Sample", delta |-> 0, guardState |-> "frozen", rebootFrozen |-> FALSE, cpFrozen |-> TRUE, complianceReleased |-> FALSE],
  [op |-> "ColdReboot", delta |-> 0, guardState |-> "frozen", rebootFrozen |-> TRUE, cpFrozen |-> TRUE, complianceReleased |-> FALSE],
  [op |-> "WallCorrect", delta |-> 0, guardState |-> "frozen", rebootFrozen |-> TRUE, cpFrozen |-> TRUE, complianceReleased |-> FALSE],
  [op |-> "Sample", delta |-> 0, guardState |-> "normal", rebootFrozen |-> FALSE, cpFrozen |-> FALSE, complianceReleased |-> FALSE]
>>

IllegalTrace == <<
  [op |-> "WallJump", delta |-> 2, guardState |-> "normal", rebootFrozen |-> FALSE, cpFrozen |-> FALSE, complianceReleased |-> FALSE],
  [op |-> "Sample", delta |-> 0, guardState |-> "normal", rebootFrozen |-> FALSE, cpFrozen |-> FALSE, complianceReleased |-> FALSE],
  [op |-> "PersistCheckpoint", delta |-> 0, guardState |-> "normal", rebootFrozen |-> FALSE, cpFrozen |-> FALSE, complianceReleased |-> FALSE],
  [op |-> "WarmRestart", delta |-> 0, guardState |-> "normal", rebootFrozen |-> FALSE, cpFrozen |-> FALSE, complianceReleased |-> FALSE],
  [op |-> "WallJump", delta |-> 2, guardState |-> "normal", rebootFrozen |-> FALSE, cpFrozen |-> FALSE, complianceReleased |-> FALSE],
  [op |-> "Sample", delta |-> 0, guardState |-> "normal", rebootFrozen |-> FALSE, cpFrozen |-> FALSE, complianceReleased |-> FALSE],
  [op |-> "ColdReboot", delta |-> 0, guardState |-> "frozen", rebootFrozen |-> TRUE, cpFrozen |-> TRUE, complianceReleased |-> FALSE],
  [op |-> "WallCorrect", delta |-> 0, guardState |-> "frozen", rebootFrozen |-> TRUE, cpFrozen |-> TRUE, complianceReleased |-> FALSE],
  [op |-> "Sample", delta |-> 0, guardState |-> "normal", rebootFrozen |-> FALSE, cpFrozen |-> FALSE, complianceReleased |-> FALSE]
>>
================================================================================
