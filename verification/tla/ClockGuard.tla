----------------------------- MODULE ClockGuard -----------------------------
(* Monotonic wall-clock jump guard for Object Lock COMPLIANCE retention and
   lifecycle expiration (server/src/clock.rs, fsm::clock_guard_step,
   fsm::lock_step_with_clock, fsm::expiry_step).

   AwanFS tracks an anchor pair (anchorWall, anchorMono) within a boot session
   (identified by bootId) and persists clock.checkpoint across restarts:
   - Same-boot warm restarts preserve the original (anchorWall, anchorMono) pair
     (PreserveWarmAnchor = TRUE) so sub-threshold "slow-boil" forward jumps
     cannot accumulate past the threshold across restarts.
   - Cold reboots while frozen preserve the freeze with rebootFrozen = TRUE
     (PersistFreezeAcrossReboot = TRUE) until wall returns within Threshold of
     lastTrustedWall.
   - While guardState = "frozen", Object Lock COMPLIANCE expiration and
     lifecycle deletion are blocked (BlockReleaseWhileFrozen = TRUE).

   Safety invariant:
     ComplianceProtectedBeyondThreshold:
       If true elapsed time plus the allowed NTP threshold is still below
       RetainUntil, COMPLIANCE retention can never be released by wall-clock jumps. *)
EXTENDS Naturals

CONSTANTS
  Threshold,                 \* max tolerated forward skew (represents 900s)
  MaxWall,                   \* upper bound on wall clock ticks
  MaxMono,                   \* upper bound on monotonic ticks
  MaxRestarts,               \* upper bound on warm restarts + cold reboots
  RetainUntil,               \* COMPLIANCE retention deadline
  PreserveWarmAnchor,        \* TRUE: warm restart keeps original same-boot anchor
  PersistFreezeAcrossReboot, \* TRUE: cold reboot preserves active freeze
  BlockReleaseWhileFrozen    \* TRUE: COMPLIANCE release blocked when guardState = "frozen"

ASSUME Threshold \in Nat /\ Threshold >= 1
ASSUME MaxWall \in Nat /\ MaxWall >= RetainUntil
ASSUME MaxMono \in Nat /\ MaxMono >= 1
ASSUME MaxRestarts \in Nat /\ MaxRestarts >= 1
ASSUME RetainUntil \in Nat /\ RetainUntil > Threshold + 1
ASSUME PreserveWarmAnchor \in BOOLEAN
ASSUME PersistFreezeAcrossReboot \in BOOLEAN
ASSUME BlockReleaseWhileFrozen \in BOOLEAN

VARIABLES
  wall,               \* observed OS wall clock
  mono,               \* observed OS monotonic clock (resets to 0 on cold reboot)
  bootId,             \* OS boot identifier (increments on cold reboot)
  trueWall,           \* ghost true elapsed wall time (only advances with mono)
  anchorWall,         \* guard anchor wall timestamp
  anchorMono,         \* guard anchor monotonic timestamp
  lastTrustedWall,    \* last wall timestamp observed while Normal
  guardState,         \* "normal" | "frozen"
  rebootFrozen,       \* TRUE after cold reboot while persisted freeze is active
  cpFrozen,           \* persisted checkpoint frozen flag
  cpAnchorWall,       \* persisted checkpoint anchor wall
  cpAnchorMono,       \* persisted checkpoint anchor mono
  cpBootId,           \* persisted checkpoint bootId
  cpTrustedWall,      \* persisted checkpoint lastTrustedWall
  restarts,           \* number of restarts/reboots executed
  complianceReleased  \* TRUE if COMPLIANCE-locked version was allowed to delete

vars == <<wall, mono, bootId, trueWall, anchorWall, anchorMono, lastTrustedWall,
          guardState, rebootFrozen, cpFrozen, cpAnchorWall, cpAnchorMono, cpBootId,
          cpTrustedWall, restarts, complianceReleased>>

SatSub(a, b) == IF a >= b THEN a - b ELSE 0
Min2(a, b) == IF a <= b THEN a ELSE b

ClockGuardStep(wallDelta, monoDelta) ==
  IF SatSub(wallDelta, monoDelta) > Threshold THEN "frozen" ELSE "normal"

SampledState ==
  LET wDelta == SatSub(wall, anchorWall)
      mDelta == IF rebootFrozen THEN 0 ELSE SatSub(mono, anchorMono)
  IN ClockGuardStep(wDelta, mDelta)

TypeOK ==
  /\ wall \in 1..MaxWall
  /\ mono \in 0..MaxMono
  /\ bootId \in 1..(MaxRestarts + 1)
  /\ trueWall \in 1..MaxWall
  /\ anchorWall \in 1..MaxWall
  /\ anchorMono \in 0..MaxMono
  /\ lastTrustedWall \in 1..MaxWall
  /\ guardState \in {"normal", "frozen"}
  /\ rebootFrozen \in BOOLEAN
  /\ cpFrozen \in BOOLEAN
  /\ cpAnchorWall \in 1..MaxWall
  /\ cpAnchorMono \in 0..MaxMono
  /\ cpBootId \in 1..(MaxRestarts + 1)
  /\ cpTrustedWall \in 1..MaxWall
  /\ restarts \in 0..MaxRestarts
  /\ complianceReleased \in BOOLEAN

Init ==
  /\ wall = 1
  /\ mono = 0
  /\ bootId = 1
  /\ trueWall = 1
  /\ anchorWall = 1
  /\ anchorMono = 0
  /\ lastTrustedWall = 1
  /\ guardState = "normal"
  /\ rebootFrozen = FALSE
  /\ cpFrozen = FALSE
  /\ cpAnchorWall = 1
  /\ cpAnchorMono = 0
  /\ cpBootId = 1
  /\ cpTrustedWall = 1
  /\ restarts = 0
  /\ complianceReleased = FALSE

\* Real physical time advances by 1 tick: wall, mono, and trueWall move together.
AdvanceBoth ==
  /\ wall < MaxWall
  /\ mono < MaxMono
  /\ trueWall < MaxWall
  /\ wall' = wall + 1
  /\ mono' = mono + 1
  /\ trueWall' = trueWall + 1
  /\ UNCHANGED <<bootId, anchorWall, anchorMono, lastTrustedWall, guardState, rebootFrozen,
                 cpFrozen, cpAnchorWall, cpAnchorMono, cpBootId, cpTrustedWall, restarts,
                 complianceReleased>>

\* Forward wall-clock jump (NTP attack / operator misconfig): mono and trueWall do NOT move.
WallJump(delta) ==
  /\ delta \in 1..Threshold + 1
  /\ wall + delta <= MaxWall
  /\ wall' = wall + delta
  /\ UNCHANGED <<mono, bootId, trueWall, anchorWall, anchorMono, lastTrustedWall, guardState,
                 rebootFrozen, cpFrozen, cpAnchorWall, cpAnchorMono, cpBootId, cpTrustedWall,
                 restarts, complianceReleased>>

\* Wall clock is corrected back to trueWall.
WallCorrect ==
  /\ wall /= trueWall
  /\ wall' = trueWall
  /\ UNCHANGED <<mono, bootId, trueWall, anchorWall, anchorMono, lastTrustedWall, guardState,
                 rebootFrozen, cpFrozen, cpAnchorWall, cpAnchorMono, cpBootId, cpTrustedWall,
                 restarts, complianceReleased>>

\* ClockGuard::sample(clock) -> fsm::clock_guard_step; persists checkpoint on state change.
Sample ==
  LET next == SampledState
  IN /\ guardState' = next
     /\ IF guardState = "normal" /\ next = "frozen" THEN
           /\ cpFrozen' = TRUE
           /\ cpAnchorWall' = anchorWall
           /\ cpAnchorMono' = anchorMono
           /\ cpBootId' = bootId
           /\ cpTrustedWall' = lastTrustedWall
           /\ UNCHANGED <<anchorWall, anchorMono, lastTrustedWall, rebootFrozen>>
        ELSE IF guardState = "frozen" /\ next = "normal" THEN
           /\ rebootFrozen' = FALSE
           /\ IF rebootFrozen THEN
                 /\ anchorWall' = Min2(wall, lastTrustedWall)
                 /\ anchorMono' = mono
                 /\ lastTrustedWall' = Min2(wall, lastTrustedWall)
                 /\ cpFrozen' = FALSE
                 /\ cpAnchorWall' = Min2(wall, lastTrustedWall)
                 /\ cpAnchorMono' = mono
                 /\ cpBootId' = bootId
                 /\ cpTrustedWall' = Min2(wall, lastTrustedWall)
              ELSE
                 /\ anchorWall' = anchorWall
                 /\ anchorMono' = anchorMono
                 /\ lastTrustedWall' = Min2(wall, anchorWall + SatSub(mono, anchorMono))
                 /\ cpFrozen' = FALSE
                 /\ cpAnchorWall' = anchorWall
                 /\ cpAnchorMono' = anchorMono
                 /\ cpBootId' = bootId
                 /\ cpTrustedWall' = Min2(wall, anchorWall + SatSub(mono, anchorMono))
        ELSE IF guardState = "normal" /\ next = "normal" THEN
           /\ lastTrustedWall' = Min2(wall, anchorWall + SatSub(mono, anchorMono))
           /\ UNCHANGED <<anchorWall, anchorMono, rebootFrozen, cpFrozen, cpAnchorWall,
                          cpAnchorMono, cpBootId, cpTrustedWall>>
        ELSE
           /\ UNCHANGED <<anchorWall, anchorMono, lastTrustedWall, rebootFrozen, cpFrozen,
                          cpAnchorWall, cpAnchorMono, cpBootId, cpTrustedWall>>
     /\ UNCHANGED <<wall, mono, bootId, trueWall, restarts, complianceReleased>>

\* ClockGuard::persist_checkpoint(clock).
PersistCheckpoint ==
  /\ cpFrozen' = (guardState = "frozen")
  /\ cpAnchorWall' = anchorWall
  /\ cpAnchorMono' = anchorMono
  /\ cpBootId' = bootId
  /\ cpTrustedWall' = lastTrustedWall
  /\ UNCHANGED <<wall, mono, bootId, trueWall, anchorWall, anchorMono, lastTrustedWall,
                 guardState, rebootFrozen, restarts, complianceReleased>>

\* Same-boot warm restart: ClockGuard::open reads checkpoint with matching bootId.
WarmRestart ==
  /\ restarts < MaxRestarts
  /\ restarts' = restarts + 1
  /\ IF PreserveWarmAnchor /\ cpBootId = bootId /\ mono >= cpAnchorMono THEN
        LET wDelta == SatSub(wall, cpAnchorWall)
            mDelta == SatSub(mono, cpAnchorMono)
            next == ClockGuardStep(wDelta, mDelta)
        IN /\ guardState' = next
           /\ rebootFrozen' = FALSE
           /\ IF next = "frozen" THEN
                 /\ anchorWall' = cpAnchorWall
                 /\ anchorMono' = cpAnchorMono
                 /\ lastTrustedWall' = cpTrustedWall
                 /\ cpFrozen' = TRUE
                 /\ cpAnchorWall' = cpAnchorWall
                 /\ cpAnchorMono' = cpAnchorMono
                 /\ cpBootId' = bootId
                 /\ cpTrustedWall' = cpTrustedWall
              ELSE IF cpFrozen THEN
                 /\ anchorWall' = cpAnchorWall
                 /\ anchorMono' = cpAnchorMono
                 /\ lastTrustedWall' = Min2(wall, cpAnchorWall + mDelta)
                 /\ cpFrozen' = FALSE
                 /\ cpAnchorWall' = cpAnchorWall
                 /\ cpAnchorMono' = cpAnchorMono
                 /\ cpBootId' = bootId
                 /\ cpTrustedWall' = Min2(wall, cpAnchorWall + mDelta)
              ELSE
                 /\ anchorWall' = cpAnchorWall
                 /\ anchorMono' = cpAnchorMono
                 /\ lastTrustedWall' = Min2(wall, cpAnchorWall + mDelta)
                 /\ cpFrozen' = FALSE
                 /\ cpAnchorWall' = cpAnchorWall
                 /\ cpAnchorMono' = cpAnchorMono
                 /\ cpBootId' = bootId
                 /\ cpTrustedWall' = Min2(wall, cpAnchorWall + mDelta)
     ELSE
        \* Broken variant: re-anchoring on warm restart discards accumulated sub-threshold jump.
        /\ guardState' = "normal"
        /\ rebootFrozen' = FALSE
        /\ anchorWall' = wall
        /\ anchorMono' = mono
        /\ lastTrustedWall' = wall
        /\ cpFrozen' = FALSE
        /\ cpAnchorWall' = wall
        /\ cpAnchorMono' = mono
        /\ cpBootId' = bootId
        /\ cpTrustedWall' = wall
  /\ UNCHANGED <<wall, mono, bootId, trueWall, complianceReleased>>

\* Cold reboot (new bootId, mono resets to 0) while clock is frozen (or unskewed).
ColdReboot ==
  /\ restarts < MaxRestarts
  /\ (cpFrozen \/ wall = trueWall)
  /\ restarts' = restarts + 1
  /\ bootId' = bootId + 1
  /\ mono' = 0
  /\ IF cpFrozen /\ PersistFreezeAcrossReboot THEN
        LET next == ClockGuardStep(SatSub(wall, cpTrustedWall), 0)
        IN /\ guardState' = next
           /\ IF next = "frozen" THEN
                 /\ anchorWall' = cpTrustedWall
                 /\ anchorMono' = 0
                 /\ lastTrustedWall' = cpTrustedWall
                 /\ rebootFrozen' = TRUE
                 /\ cpFrozen' = TRUE
                 /\ cpAnchorWall' = cpTrustedWall
                 /\ cpAnchorMono' = 0
                 /\ cpBootId' = bootId + 1
                 /\ cpTrustedWall' = cpTrustedWall
              ELSE
                 /\ anchorWall' = Min2(wall, cpTrustedWall)
                 /\ anchorMono' = 0
                 /\ lastTrustedWall' = Min2(wall, cpTrustedWall)
                 /\ rebootFrozen' = FALSE
                 /\ cpFrozen' = FALSE
                 /\ cpAnchorWall' = Min2(wall, cpTrustedWall)
                 /\ cpAnchorMono' = 0
                 /\ cpBootId' = bootId + 1
                 /\ cpTrustedWall' = Min2(wall, cpTrustedWall)
     ELSE
        /\ guardState' = "normal"
        /\ anchorWall' = wall
        /\ anchorMono' = 0
        /\ lastTrustedWall' = wall
        /\ rebootFrozen' = FALSE
        /\ cpFrozen' = FALSE
        /\ cpAnchorWall' = wall
        /\ cpAnchorMono' = 0
        /\ cpBootId' = bootId + 1
        /\ cpTrustedWall' = wall
  /\ UNCHANGED <<wall, trueWall, complianceReleased>>

\* S3 delete/lifecycle check: samples ClockGuard first, then calls lock.may_delete_with_clock.
AttemptComplianceDelete ==
  /\ ~complianceReleased
  /\ LET frozenNow == (SampledState = "frozen")
     IN /\ wall >= RetainUntil
        /\ BlockReleaseWhileFrozen => ~frozenNow
        /\ guardState' = SampledState
        /\ complianceReleased' = TRUE
  /\ UNCHANGED <<wall, mono, bootId, trueWall, anchorWall, anchorMono, lastTrustedWall,
                 rebootFrozen, cpFrozen, cpAnchorWall, cpAnchorMono, cpBootId, cpTrustedWall,
                 restarts>>

Next ==
  \/ AdvanceBoth
  \/ \E d \in 1..(Threshold + 1) : WallJump(d)
  \/ WallCorrect
  \/ Sample
  \/ PersistCheckpoint
  \/ WarmRestart
  \/ ColdReboot
  \/ AttemptComplianceDelete

Spec == Init /\ [][Next]_vars

\* Core safety invariant: if true elapsed time + allowed NTP skew threshold is still below
\* RetainUntil, COMPLIANCE retention is never released.
ComplianceProtectedBeyondThreshold ==
  (trueWall + Threshold < RetainUntil) => ~complianceReleased

================================================================================
