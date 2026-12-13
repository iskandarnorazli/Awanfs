------------------------- MODULE LevelsTraceData -------------------------
\* Auto-verified by server/tests/sim_joint_storage_test.rs::sim_fs_levels_trace_matches_committed_tlc_trace_data (#807).
\* Do not hand-edit; run with UPDATE_TLC_TRACE=1 if the deterministic SimFs trace changes.
ValidTrace == <<
  [op |-> "Put", key |-> 1, level |-> 0, vals |-> <<1, 0, 0>>, counts |-> <<0, 0, 0>>],
  [op |-> "Put", key |-> 2, level |-> 0, vals |-> <<1, 2, 0>>, counts |-> <<0, 0, 0>>],
  [op |-> "Flush", key |-> 0, level |-> 0, vals |-> <<1, 2, 0>>, counts |-> <<1, 0, 0>>],
  [op |-> "Put", key |-> 2, level |-> 0, vals |-> <<1, 3, 0>>, counts |-> <<1, 0, 0>>],
  [op |-> "Del", key |-> 1, level |-> 0, vals |-> <<0, 3, 0>>, counts |-> <<1, 0, 0>>],
  [op |-> "Flush", key |-> 0, level |-> 0, vals |-> <<0, 3, 0>>, counts |-> <<2, 0, 0>>],
  [op |-> "CompactL0", key |-> 0, level |-> 0, vals |-> <<0, 3, 0>>, counts |-> <<0, 1, 0>>],
  [op |-> "CompactLevel", key |-> 0, level |-> 1, vals |-> <<0, 3, 0>>, counts |-> <<0, 0, 1>>],
  [op |-> "Put", key |-> 3, level |-> 0, vals |-> <<0, 3, 5>>, counts |-> <<0, 0, 1>>],
  [op |-> "Del", key |-> 2, level |-> 0, vals |-> <<0, 0, 5>>, counts |-> <<0, 0, 1>>],
  [op |-> "Flush", key |-> 0, level |-> 0, vals |-> <<0, 0, 5>>, counts |-> <<1, 0, 1>>],
  [op |-> "Put", key |-> 1, level |-> 0, vals |-> <<7, 0, 5>>, counts |-> <<1, 0, 1>>],
  [op |-> "Flush", key |-> 0, level |-> 0, vals |-> <<7, 0, 5>>, counts |-> <<2, 0, 1>>],
  [op |-> "CompactL0", key |-> 0, level |-> 0, vals |-> <<7, 0, 5>>, counts |-> <<0, 1, 1>>],
  [op |-> "CompactLevel", key |-> 0, level |-> 1, vals |-> <<7, 0, 5>>, counts |-> <<0, 0, 1>>]
>>

IllegalTrace == <<
  [op |-> "Put", key |-> 1, level |-> 0, vals |-> <<1, 0, 0>>, counts |-> <<0, 0, 0>>],
  [op |-> "Put", key |-> 2, level |-> 0, vals |-> <<1, 2, 0>>, counts |-> <<0, 0, 0>>],
  [op |-> "Flush", key |-> 0, level |-> 0, vals |-> <<1, 2, 0>>, counts |-> <<1, 0, 0>>],
  [op |-> "Put", key |-> 2, level |-> 0, vals |-> <<1, 3, 0>>, counts |-> <<1, 0, 0>>],
  [op |-> "Del", key |-> 1, level |-> 0, vals |-> <<0, 3, 0>>, counts |-> <<1, 0, 0>>],
  [op |-> "Flush", key |-> 0, level |-> 0, vals |-> <<0, 3, 0>>, counts |-> <<2, 0, 0>>],
  [op |-> "CompactL0", key |-> 0, level |-> 0, vals |-> <<0, 3, 0>>, counts |-> <<0, 1, 0>>],
  [op |-> "CompactLevel", key |-> 0, level |-> 1, vals |-> <<0, 3, 0>>, counts |-> <<0, 0, 1>>],
  [op |-> "Put", key |-> 3, level |-> 0, vals |-> <<0, 3, 5>>, counts |-> <<0, 0, 1>>],
  [op |-> "Del", key |-> 2, level |-> 0, vals |-> <<0, 0, 5>>, counts |-> <<0, 0, 1>>],
  [op |-> "Flush", key |-> 0, level |-> 0, vals |-> <<0, 0, 5>>, counts |-> <<1, 0, 1>>],
  [op |-> "Put", key |-> 1, level |-> 0, vals |-> <<7, 0, 5>>, counts |-> <<1, 0, 1>>],
  [op |-> "Flush", key |-> 0, level |-> 0, vals |-> <<7, 0, 5>>, counts |-> <<2, 0, 1>>],
  [op |-> "CompactL0", key |-> 0, level |-> 0, vals |-> <<7, 3, 5>>, counts |-> <<0, 1, 1>>],
  [op |-> "CompactLevel", key |-> 0, level |-> 1, vals |-> <<7, 0, 5>>, counts |-> <<0, 0, 1>>]
>>
=============================================================================
