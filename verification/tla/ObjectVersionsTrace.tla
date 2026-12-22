------------------------ MODULE ObjectVersionsTrace -------------------------
(*
  #891: TLC trace validation over deterministic SimFs DST executions of
  VolumeManager<SimFs> + VersionStore (server/tests/sim_s3_stateful_test.rs)
  against ObjectVersions.tla.
*)
EXTENDS Naturals, FiniteSets, Sequences, TLC, ObjectVersionsTraceData

CONSTANTS
  Writers, Deleters, Updaters, Sweepers,
  UseKeyLock, SweepUsesKeyLock, WriteCanFail, RecoverSkipsGaps, DeleteLogsFirst,
  Streamers, Relocate, Compactor, CompactWaitsForWriters,
  FailLeavesRecord, IndexAfterLateFail, Versioning, ClockStepsBack, NullReplay,
  CondWriters, CheckCondUnderLock, ReplayAppliesAttrUpdates, AttrReplayByTime,
  EmitOnCommit, Locking, EnforceLock, UpdateRespectsPresence,
  UseIllegalTrace

VARIABLES
  pc, step, off, nextOff, log, engine, lock, cpc, cut, snap, clock, versioning,
  condWon, utarget, dtarget, lockedVersions, seq, events, commits,
  tpc

traceVars == <<pc, step, off, nextOff, log, engine, lock, cpc, cut, snap, clock, versioning,
               condWon, utarget, dtarget, lockedVersions, seq, events, commits, tpc>>

OV == INSTANCE ObjectVersions

ActiveTrace == IF UseIllegalTrace THEN IllegalTrace ELSE ValidTrace

ObservedMatches(ev) ==
  /\ OV!Visible(engine').present = ev.present
  /\ OV!Visible(engine').val = ev.val
  /\ OV!Visible(engine').attr = ev.attr
  /\ engine'.hist = ev.hist
  /\ versioning' = ev.versioning

ActionMatches(ev) ==
  \/ (ev.op = "Acquire" /\ OV!Acquire(ev.p) /\ (ev.p \in Updaters => utarget'[ev.p] = 1))
  \/ (ev.op = "Reserve" /\ OV!Reserve(ev.p))
  \/ (ev.op = "Write" /\ OV!Write(ev.p))
  \/ (ev.op = "Index" /\ OV!Index(ev.p))
  \/ (ev.op = "Release" /\ OV!Release(ev.p))
  \/ (ev.op = "VersionOn" /\ OV!VersionOn)
  \/ (ev.op = "Tick" /\ OV!Tick)

TraceInit ==
  /\ OV!Init
  /\ tpc = 1

TraceStep ==
  /\ tpc <= Len(ActiveTrace)
  /\ LET ev == ActiveTrace[tpc]
     IN /\ ActionMatches(ev)
        /\ ObservedMatches(ev)
  /\ tpc' = tpc + 1

TraceDone ==
  /\ tpc = Len(ActiveTrace) + 1
  /\ UNCHANGED traceVars

TraceNext == TraceStep \/ TraceDone

TraceSpec == TraceInit /\ [][TraceNext]_traceVars /\ WF_traceVars(TraceStep)

TraceTypeOK ==
  /\ OV!TypeOK
  /\ tpc \in 1..(Len(ActiveTrace) + 1)

TraceAckedStateSurvivesRestart == OV!AckedStateSurvivesRestart
TraceHistorySurvivesRestart == OV!HistorySurvivesRestart
TraceUpdateNeverResurrects == OV!UpdateNeverResurrects

TraceCompleted == <>(tpc = Len(ActiveTrace) + 1)
================================================================================
