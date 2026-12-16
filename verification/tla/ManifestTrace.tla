--------------------------- MODULE ManifestTrace ----------------------------
(*
  #891: TLC trace validation over deterministic SimFs DST executions of
  VolumeManager<SimFs> + MetaStore<SimFs> (server/tests/sim_joint_storage_test.rs)
  against Manifest.tla.
*)
EXTENDS Naturals, Sequences, FiniteSets, TLC, ManifestTraceData

CONSTANTS
  Rows,
  MaxSegs,
  MaxCrashes,
  SyncSegmentFirst,
  GcAfterManifestSync,
  AlternateSlots,
  UseIllegalTrace

VARIABLES
  log, segs, slots, cur, view, pf, nextSeq, crashes, crashed, hadManifest,
  tpc

traceVars == <<log, segs, slots, cur, view, pf, nextSeq, crashes, crashed, hadManifest, tpc>>

M == INSTANCE Manifest

ActiveTrace == IF UseIllegalTrace THEN IllegalTrace ELSE ValidTrace

ObservedMatches(ev) ==
  /\ view'.pos = ev.viewPos
  /\ Cardinality(view'.names) = ev.liveSegs
  /\ cur' = ev.cur
  /\ hadManifest' = ev.hadManifest
  /\ Cardinality(M!Visible(view)') = ev.visibleRows

ActionMatches(ev) ==
  \/ (ev.op = "Write" /\ M!Write(ev.arg))
  \/ (ev.op = "Flush" /\ M!Flush)
  \/ (ev.op = "Merge" /\ M!Merge)
  \/ (ev.op = "SyncSegment" /\ M!SyncSegment(ev.arg))
  \/ (ev.op = "WriteManifest" /\ M!WriteManifest)
  \/ (ev.op = "SyncManifest" /\ M!SyncManifest)
  \/ (ev.op = "Gc" /\ M!Gc(ev.arg))
  \/ (ev.op = "Crash" /\ M!Crash)

TraceInit ==
  /\ M!Init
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
  /\ M!TypeOK
  /\ tpc \in 1..(Len(ActiveTrace) + 1)

TraceAcknowledgedRowsSurvive == M!AcknowledgedRowsSurvive
TraceManifestSurvivesCrash == M!ManifestSurvivesCrash

TraceCompleted == <>(tpc = Len(ActiveTrace) + 1)
================================================================================
