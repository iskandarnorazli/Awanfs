------------------------- MODULE ResumableStreamTrace -------------------------
(*
  Live post-commit TLC trace replay for real S3ServiceState probes + SingleFlight +
  precondition::if_range_matches (server/tests/v060_tla_trace_parity_test.rs)
  against ResumableStream.tla.
*)
EXTENDS Naturals, Sequences, TLC, ResumableStreamTraceData

CONSTANTS
  MaxOffset, MaxRetries, AllowWakingProbe, AllowHoldBeforeAuth,
  AllowWeakIfRange, AllowCrossVersionResume, ResetRetryOnProgress, UseIllegalTrace

VARIABLES
  storageAwake, probeCount, authed, holdingBudget, flightActive, objVersion,
  clientOffset, clientEtag, retries, weakPartial, corruptMix, tpc

traceVars == <<storageAwake, probeCount, authed, holdingBudget, flightActive, objVersion,
               clientOffset, clientEtag, retries, weakPartial, corruptMix, tpc>>

RS == INSTANCE ResumableStream

ActiveTrace == IF UseIllegalTrace THEN IllegalTrace ELSE ValidTrace

ObservedMatches(ev) ==
  /\ storageAwake' = ev.storageAwake
  /\ authed' = ev.authed
  /\ holdingBudget' = ev.holdingBudget
  /\ flightActive' = ev.flightActive
  /\ clientOffset' = ev.clientOffset
  /\ retries' = ev.retries
  /\ weakPartial' = ev.weakPartial

ActionMatches(ev) ==
  \/ (ev.op = "ProbeDormant" /\ RS!ProbeDormant)
  \/ (ev.op = "Authenticate" /\ RS!Authenticate)
  \/ (ev.op = "AcquireHold" /\ RS!AcquireHold)
  \/ (ev.op = "CancelAndRelease" /\ RS!CancelAndRelease)
  \/ (ev.op = "ReadStrongIfRange" /\ RS!ReadStrongIfRange)
  \/ (ev.op = "ReadWeakIfRange" /\ RS!ReadWeakIfRange)
  \/ (ev.op = "TransientDisconnect" /\ RS!TransientDisconnect)
  \/ (ev.op = "OverwriteObject" /\ RS!OverwriteObject)

TraceInit ==
  /\ RS!Init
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
  /\ RS!TypeOK
  /\ tpc \in 1..(Len(ActiveTrace) + 1)

TraceDormantProbe == RS!DormantProbeNeverWakes
TraceHoldAuth == RS!HoldRequiresAuth
TraceWeakEtag == RS!WeakEtagNeverServesPartial

TraceCompleted == <>(tpc = Len(ActiveTrace) + 1)
================================================================================
