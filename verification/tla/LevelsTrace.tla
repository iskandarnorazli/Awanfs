--------------------------- MODULE LevelsTrace ---------------------------
(*
  #807: TLC trace validation over deterministic SimFs DST executions of
  VolumeManager<SimFs> + MetaStore<SimFs> against Levels.tla.

  Each step in ActiveTrace (from LevelsTraceData.tla, emitted by
  `sim_fs_levels_trace_matches_committed_tlc_trace_data` in
  server/tests/sim_joint_storage_test.rs) names the concrete operation
  ("Put", "Del", "Flush", "CompactL0", "CompactLevel") plus the post-step
  key lookup values and per-level segment counts observed in real Rust code.

  TraceStep succeeds iff Levels.tla allows that exact action AND the primed
  abstract state matches the concrete Rust post-state. If any step is illegal
  or diverges from Levels.tla, TraceStep is disabled and TraceCompleted fails.
*)
EXTENDS Naturals, FiniteSets, Sequences, TLC, LevelsTraceData

CONSTANTS
  Keys,
  MaxWrites,
  MaxFlushes,
  MaxLevel,
  L0TakesAll,
  OverlapAll,
  TombstonesAtBottom,
  UseIllegalTrace

VARIABLES mem, segs, nextId, writes, flushes, truth, pc

traceVars == <<mem, segs, nextId, writes, flushes, truth, pc>>

L == INSTANCE Levels

ActiveTrace == IF UseIllegalTrace THEN IllegalTrace ELSE ValidTrace

ObservedMatches(ev) ==
  /\ \A k \in Keys : L!Value(k)' = ev.vals[k]
  /\ \A i \in 0..MaxLevel : Cardinality(L!L(i)') = ev.counts[i + 1]

ActionMatches(ev) ==
  \/ (ev.op = "Put" /\ L!Put(ev.key))
  \/ (ev.op = "Del" /\ L!Del(ev.key))
  \/ (ev.op = "Flush" /\ L!Flush)
  \/ (ev.op = "CompactL0" /\ L!CompactL0)
  \/ (ev.op = "CompactLevel" /\ L!CompactLevel(ev.level))

TraceInit ==
  /\ L!Init
  /\ pc = 1

TraceStep ==
  /\ pc <= Len(ActiveTrace)
  /\ LET ev == ActiveTrace[pc]
     IN /\ ActionMatches(ev)
        /\ ObservedMatches(ev)
  /\ pc' = pc + 1

TraceDone ==
  /\ pc = Len(ActiveTrace) + 1
  /\ UNCHANGED traceVars

TraceNext == TraceStep \/ TraceDone

TraceSpec == TraceInit /\ [][TraceNext]_traceVars /\ WF_traceVars(TraceStep)

TraceTypeOK ==
  /\ L!TypeOK
  /\ pc \in 1..(Len(ActiveTrace) + 1)

TraceLookupCorrect == L!LookupCorrect

TraceLevelsDisjoint == L!LevelsDisjoint

TraceCompleted == <>(pc = Len(ActiveTrace) + 1)
=============================================================================
