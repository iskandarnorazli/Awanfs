----------------------- MODULE PoolErasureTraceData -----------------------
\* Auto-verified by server/tests/v060_tla_trace_parity_test.rs::pool_erasure_live_trace_matches_committed_tlc_trace_data.
ValidTrace == <<
  [op |-> "WriteStripe", drive |-> 1, ackedVer |-> 1, lastRead |-> 0, onlineCount |-> 4],
  [op |-> "DriveOffline", drive |-> 1, ackedVer |-> 1, lastRead |-> 0, onlineCount |-> 3],
  [op |-> "ReadStripe", drive |-> 1, ackedVer |-> 1, lastRead |-> 1, onlineCount |-> 3],
  [op |-> "WriteStripe", drive |-> 1, ackedVer |-> 2, lastRead |-> 1, onlineCount |-> 3],
  [op |-> "DriveOnline", drive |-> 1, ackedVer |-> 2, lastRead |-> 1, onlineCount |-> 4],
  [op |-> "ReadStripe", drive |-> 1, ackedVer |-> 2, lastRead |-> 2, onlineCount |-> 4]
>>

IllegalTrace == <<
  [op |-> "WriteStripe", drive |-> 1, ackedVer |-> 1, lastRead |-> 0, onlineCount |-> 4],
  [op |-> "DriveOffline", drive |-> 1, ackedVer |-> 1, lastRead |-> 0, onlineCount |-> 3],
  [op |-> "ReadStripe", drive |-> 1, ackedVer |-> 1, lastRead |-> 1, onlineCount |-> 3],
  [op |-> "WriteStripe", drive |-> 1, ackedVer |-> 2, lastRead |-> 1, onlineCount |-> 3],
  [op |-> "DriveOnline", drive |-> 1, ackedVer |-> 2, lastRead |-> 1, onlineCount |-> 4],
  [op |-> "ReadStripe", drive |-> 1, ackedVer |-> 2, lastRead |-> 2, onlineCount |-> 4],
  [op |-> "DriveOffline", drive |-> 1, ackedVer |-> 2, lastRead |-> 2, onlineCount |-> 3],
  [op |-> "DriveOffline", drive |-> 2, ackedVer |-> 2, lastRead |-> 2, onlineCount |-> 2],
  [op |-> "WriteStripe", drive |-> 1, ackedVer |-> 3, lastRead |-> 2, onlineCount |-> 2]
>>
================================================================================
