--------------------- MODULE ResumableStreamTraceData ---------------------
\* Auto-verified by server/tests/v060_tla_trace_parity_test.rs::resumable_stream_live_trace_matches_committed_tlc_trace_data.
ValidTrace == <<
  [op |-> "ProbeDormant", storageAwake |-> FALSE, authed |-> FALSE, holdingBudget |-> FALSE, flightActive |-> FALSE, clientOffset |-> 0, retries |-> 0, weakPartial |-> FALSE],
  [op |-> "Authenticate", storageAwake |-> FALSE, authed |-> TRUE, holdingBudget |-> FALSE, flightActive |-> FALSE, clientOffset |-> 0, retries |-> 0, weakPartial |-> FALSE],
  [op |-> "AcquireHold", storageAwake |-> FALSE, authed |-> TRUE, holdingBudget |-> TRUE, flightActive |-> TRUE, clientOffset |-> 0, retries |-> 0, weakPartial |-> FALSE],
  [op |-> "CancelAndRelease", storageAwake |-> FALSE, authed |-> TRUE, holdingBudget |-> FALSE, flightActive |-> FALSE, clientOffset |-> 0, retries |-> 0, weakPartial |-> FALSE],
  [op |-> "TransientDisconnect", storageAwake |-> FALSE, authed |-> TRUE, holdingBudget |-> FALSE, flightActive |-> FALSE, clientOffset |-> 0, retries |-> 1, weakPartial |-> FALSE],
  [op |-> "ReadStrongIfRange", storageAwake |-> FALSE, authed |-> TRUE, holdingBudget |-> FALSE, flightActive |-> FALSE, clientOffset |-> 1, retries |-> 0, weakPartial |-> FALSE],
  [op |-> "ReadWeakIfRange", storageAwake |-> FALSE, authed |-> TRUE, holdingBudget |-> FALSE, flightActive |-> FALSE, clientOffset |-> 3, retries |-> 0, weakPartial |-> FALSE]
>>

IllegalTrace == <<
  [op |-> "ProbeDormant", storageAwake |-> FALSE, authed |-> FALSE, holdingBudget |-> FALSE, flightActive |-> FALSE, clientOffset |-> 0, retries |-> 0, weakPartial |-> FALSE],
  [op |-> "Authenticate", storageAwake |-> FALSE, authed |-> TRUE, holdingBudget |-> FALSE, flightActive |-> FALSE, clientOffset |-> 0, retries |-> 0, weakPartial |-> FALSE],
  [op |-> "AcquireHold", storageAwake |-> FALSE, authed |-> TRUE, holdingBudget |-> TRUE, flightActive |-> TRUE, clientOffset |-> 0, retries |-> 0, weakPartial |-> FALSE],
  [op |-> "CancelAndRelease", storageAwake |-> FALSE, authed |-> TRUE, holdingBudget |-> FALSE, flightActive |-> FALSE, clientOffset |-> 0, retries |-> 0, weakPartial |-> FALSE],
  [op |-> "TransientDisconnect", storageAwake |-> FALSE, authed |-> TRUE, holdingBudget |-> FALSE, flightActive |-> FALSE, clientOffset |-> 0, retries |-> 1, weakPartial |-> FALSE],
  [op |-> "ReadStrongIfRange", storageAwake |-> FALSE, authed |-> TRUE, holdingBudget |-> FALSE, flightActive |-> FALSE, clientOffset |-> 1, retries |-> 0, weakPartial |-> FALSE],
  [op |-> "ReadWeakIfRange", storageAwake |-> FALSE, authed |-> TRUE, holdingBudget |-> FALSE, flightActive |-> FALSE, clientOffset |-> 2, retries |-> 0, weakPartial |-> TRUE]
>>
================================================================================
