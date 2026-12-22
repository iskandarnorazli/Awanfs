-------------------------- MODULE ResumableStream --------------------------
(* AE-24 dormant probes, auth-before-hold, SingleFlight cancel cleanup, and
   RFC 9110 If-Range / byte-offset resumable streaming safety model
   (server/src/s3_api.rs, ops/object.rs, ops/post_object.rs, coalesce.rs,
   precondition.rs, contracts/client-parity/output_resume.json).

   Models:
   - Non-waking dormant probes (/_awanfs/health/*, /_awanfs/metrics, /_awanfs/scrub):
     probing never wakes dormant storage (AllowWakingProbe = FALSE).
   - Auth-before-hold: unauthenticated requests never hold server concurrency/body
     budgets (AllowHoldBeforeAuth = FALSE).
   - RFC 9110 section 13.1.5 If-Range strong-ETag resumable byte-range download:
     * Weak ETag (W/"...") NEVER matches If-Range -> falls back to 200 full body
       (AllowWeakIfRange = FALSE).
     * Strong ETag matching current objVersion serves 206 next byte chunk,
       advances clientOffset monotonically, and resets retry budget on progress
       (ResetRetryOnProgress = TRUE).
     * Strong ETag mismatch (object overwritten mid-stream) serves 200 full body
       of new objVersion instead of mixing bytes across versions.
   - SingleFlight leader cancellation cleanly removes the in-flight barrier.

   Safety invariants:
     DormantProbeNeverWakes
     HoldRequiresAuth
     WeakEtagNeverServesPartial
     NoCrossVersionMix *)
EXTENDS Naturals

CONSTANTS
  MaxOffset,               \* e.g. 3 chunks
  MaxRetries,              \* e.g. 2 transient retries per chunk
  AllowWakingProbe,        \* FALSE: dormant probe performs 0 disk reads
  AllowHoldBeforeAuth,     \* FALSE: budget/barrier hold requires authentication
  AllowWeakIfRange,        \* FALSE: RFC 9110 forbids weak ETag matching If-Range
  AllowCrossVersionResume, \* FALSE: If-Range mismatch serves 200 full body, never mixes versions
  ResetRetryOnProgress     \* TRUE: advancing byte offset resets retry counter

ASSUME MaxOffset \in Nat /\ MaxOffset >= 2
ASSUME MaxRetries \in Nat /\ MaxRetries >= 1
ASSUME AllowWakingProbe \in BOOLEAN
ASSUME AllowHoldBeforeAuth \in BOOLEAN
ASSUME AllowWeakIfRange \in BOOLEAN
ASSUME AllowCrossVersionResume \in BOOLEAN
ASSUME ResetRetryOnProgress \in BOOLEAN

VARIABLES
  storageAwake,  \* TRUE if a probe woke dormant storage
  probeCount,    \* number of admin/health/metrics/scrub probes served
  authed,        \* TRUE once caller passed SigV4/capability auth
  holdingBudget, \* TRUE while caller holds body/single-flight budget
  flightActive,  \* TRUE while SingleFlight leader is active
  objVersion,    \* 1..2 (current version on server)
  clientOffset,  \* 0..MaxOffset (bytes received by client)
  clientEtag,    \* 1..2 (ETag pinned by client)
  retries,       \* 0..MaxRetries (consecutive transient retries without progress)
  weakPartial,   \* TRUE if a weak If-Range ever served 206 Partial Content
  corruptMix     \* TRUE if client ever combined chunks from two distinct objVersions

vars == <<storageAwake, probeCount, authed, holdingBudget, flightActive, objVersion,
          clientOffset, clientEtag, retries, weakPartial, corruptMix>>

TypeOK ==
  /\ storageAwake \in BOOLEAN
  /\ probeCount \in 0..2
  /\ authed \in BOOLEAN
  /\ holdingBudget \in BOOLEAN
  /\ flightActive \in BOOLEAN
  /\ objVersion \in 1..2
  /\ clientOffset \in 0..MaxOffset
  /\ clientEtag \in 1..2
  /\ retries \in 0..MaxRetries
  /\ weakPartial \in BOOLEAN
  /\ corruptMix \in BOOLEAN

Init ==
  /\ storageAwake = FALSE
  /\ probeCount = 0
  /\ authed = FALSE
  /\ holdingBudget = FALSE
  /\ flightActive = FALSE
  /\ objVersion = 1
  /\ clientOffset = 0
  /\ clientEtag = 1
  /\ retries = 0
  /\ weakPartial = FALSE
  /\ corruptMix = FALSE

\* AE-24 non-waking probe (/health/live, /health/ready, /metrics, /scrub).
ProbeDormant ==
  /\ probeCount < 2
  /\ probeCount' = probeCount + 1
  /\ storageAwake' = IF AllowWakingProbe THEN TRUE ELSE storageAwake
  /\ UNCHANGED <<authed, holdingBudget, flightActive, objVersion, clientOffset,
                 clientEtag, retries, weakPartial, corruptMix>>

Authenticate ==
  /\ ~authed
  /\ authed' = TRUE
  /\ UNCHANGED <<storageAwake, probeCount, holdingBudget, flightActive, objVersion,
                 clientOffset, clientEtag, retries, weakPartial, corruptMix>>

AcquireHold ==
  /\ ~holdingBudget
  /\ (~AllowHoldBeforeAuth) => authed
  /\ holdingBudget' = TRUE
  /\ flightActive' = TRUE
  /\ UNCHANGED <<storageAwake, probeCount, authed, objVersion, clientOffset,
                 clientEtag, retries, weakPartial, corruptMix>>

\* Caller drop / SingleFlight LeaderGuard Drop cleans up barrier and releases hold.
CancelAndRelease ==
  /\ holdingBudget
  /\ holdingBudget' = FALSE
  /\ flightActive' = FALSE
  /\ UNCHANGED <<storageAwake, probeCount, authed, objVersion, clientOffset,
                 clientEtag, retries, weakPartial, corruptMix>>

\* Strong If-Range chunk read: 206 if ETag matches objVersion, 200 full body if overwritten.
ReadStrongIfRange ==
  /\ authed
  /\ clientOffset < MaxOffset
  /\ IF clientEtag = objVersion THEN
        /\ clientOffset' = clientOffset + 1
        /\ retries' = IF ResetRetryOnProgress THEN 0 ELSE retries
        /\ UNCHANGED <<clientEtag, corruptMix>>
     ELSE
        IF AllowCrossVersionResume THEN
          \* Broken implementation: ignores ETag mismatch and serves partial bytes from objVersion.
          /\ clientOffset' = clientOffset + 1
          /\ corruptMix' = TRUE
          /\ retries' = 0
          /\ UNCHANGED clientEtag
        ELSE
          \* Object mutated mid-stream: If-Range mismatch returns 200 full new version cleanly.
          /\ clientOffset' = MaxOffset
          /\ clientEtag' = objVersion
          /\ retries' = 0
          /\ UNCHANGED corruptMix
  /\ UNCHANGED <<storageAwake, probeCount, authed, holdingBudget, flightActive,
                 objVersion, weakPartial>>

\* Weak If-Range (W/"...") request: RFC 9110 requires 200 full body, never 206 partial.
ReadWeakIfRange ==
  /\ authed
  /\ clientOffset < MaxOffset
  /\ IF AllowWeakIfRange THEN
        /\ clientOffset' = clientOffset + 1
        /\ weakPartial' = TRUE
        /\ UNCHANGED clientEtag
     ELSE
        /\ clientOffset' = MaxOffset
        /\ clientEtag' = objVersion
        /\ UNCHANGED weakPartial
  /\ retries' = 0
  /\ UNCHANGED <<storageAwake, probeCount, authed, holdingBudget, flightActive,
                 objVersion, corruptMix>>

TransientDisconnect ==
  /\ authed
  /\ clientOffset < MaxOffset
  /\ retries < MaxRetries
  /\ retries' = retries + 1
  /\ UNCHANGED <<storageAwake, probeCount, authed, holdingBudget, flightActive,
                 objVersion, clientOffset, clientEtag, weakPartial, corruptMix>>

OverwriteObject ==
  /\ objVersion = 1
  /\ objVersion' = 2
  /\ UNCHANGED <<storageAwake, probeCount, authed, holdingBudget, flightActive,
                 clientOffset, clientEtag, retries, weakPartial, corruptMix>>

Next ==
  \/ ProbeDormant
  \/ Authenticate
  \/ AcquireHold
  \/ CancelAndRelease
  \/ ReadStrongIfRange
  \/ ReadWeakIfRange
  \/ TransientDisconnect
  \/ OverwriteObject

Spec == Init /\ [][Next]_vars

DormantProbeNeverWakes == probeCount > 0 => ~storageAwake
HoldRequiresAuth == holdingBudget => authed
WeakEtagNeverServesPartial == ~weakPartial
NoCrossVersionMix == ~corruptMix

================================================================================
