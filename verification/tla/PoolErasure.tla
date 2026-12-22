---------------------------- MODULE PoolErasure ----------------------------
(* Multi-drive (K, M) erasure-coded DrivePool safety model (server/src/pool.rs,
   server/src/erasure.rs, fsm::drive_health_step).

   A 4-drive pool with K=3 data shards and M=1 parity shard tolerates any 1
   offline drive on writes and reads:
   - WriteStripe (RequireQuorumWrite = TRUE) fails closed unless at least K
     drives are online; it writes the new stripe version to every online drive.
   - ReadStripe (ReadRequiresLatestGen = TRUE) reconstructs only from a quorum
     of >= K online drives holding the same latest generation, never mixing a
     rejoined stale drive into a degraded read.
   - RepairDrive brings a stale online drive up to date from a K-drive quorum.

   Safety invariants:
     AckedStripeRecoverable: every acked stripe exists on >= K drives.
     ReadNeverReturnsStale:  every successful read returns the latest acked version. *)
EXTENDS Naturals, FiniteSets

CONSTANTS
  Drives,                \* e.g. {1, 2, 3, 4}
  DataShards,            \* K = 3
  MaxVer,                \* e.g. 3
  RequireQuorumWrite,    \* TRUE: fail closed if < K drives online
  ReadRequiresLatestGen  \* TRUE: read only when >= K online drives match latest gen

ASSUME DataShards \in Nat /\ DataShards >= 2
ASSUME Cardinality(Drives) > DataShards
ASSUME MaxVer \in Nat /\ MaxVer >= 2
ASSUME RequireQuorumWrite \in BOOLEAN
ASSUME ReadRequiresLatestGen \in BOOLEAN

VARIABLES
  driveHealth, \* [Drives -> {"online", "offline"}]
  driveVer,    \* [Drives -> 0..MaxVer]: latest stripe version written to each drive
  ackedVer,    \* 0..MaxVer: latest acknowledged stripe version
  nextVer,     \* 1..(MaxVer + 1)
  lastRead,    \* 0..MaxVer: last version returned by ReadStripe (0 = none)
  readStale    \* TRUE if ReadStripe ever returned a version older than ackedVer at read time

vars == <<driveHealth, driveVer, ackedVer, nextVer, lastRead, readStale>>

OnlineDrives == {d \in Drives : driveHealth[d] = "online"}
MinSet(S) == CHOOSE x \in S : \A y \in S : x <= y

TypeOK ==
  /\ driveHealth \in [Drives -> {"online", "offline"}]
  /\ driveVer \in [Drives -> 0..MaxVer]
  /\ ackedVer \in 0..MaxVer
  /\ nextVer \in 1..(MaxVer + 1)
  /\ lastRead \in 0..MaxVer
  /\ readStale \in BOOLEAN

Init ==
  /\ driveHealth = [d \in Drives |-> "online"]
  /\ driveVer = [d \in Drives |-> 0]
  /\ ackedVer = 0
  /\ nextVer = 1
  /\ lastRead = 0
  /\ readStale = FALSE

\* fsm::drive_health_step(Online, Offline) -> Offline
DriveOffline(d) ==
  /\ d \in Drives
  /\ driveHealth[d] = "online"
  /\ driveHealth' = [driveHealth EXCEPT ![d] = "offline"]
  /\ UNCHANGED <<driveVer, ackedVer, nextVer, lastRead, readStale>>

\* fsm::drive_health_step(Offline, Online) -> Online (rejoins with its prior driveVer)
DriveOnline(d) ==
  /\ d \in Drives
  /\ driveHealth[d] = "offline"
  /\ driveHealth' = [driveHealth EXCEPT ![d] = "online"]
  /\ UNCHANGED <<driveVer, ackedVer, nextVer, lastRead, readStale>>

\* DrivePool::write_erasure: writes nextVer to all online drives if quorum is met.
WriteStripe ==
  /\ nextVer <= MaxVer
  /\ Cardinality(OnlineDrives) >= 1
  /\ RequireQuorumWrite => Cardinality(OnlineDrives) >= DataShards
  /\ driveVer' = [d \in Drives |-> IF d \in OnlineDrives THEN nextVer ELSE driveVer[d]]
  /\ ackedVer' = nextVer
  /\ nextVer' = nextVer + 1
  /\ UNCHANGED <<driveHealth, lastRead, readStale>>

\* DrivePool::read_erasure: reconstructs stripe from >= K online drives.
ReadStripe ==
  /\ ackedVer > 0
  /\ Cardinality(OnlineDrives) >= DataShards
  /\ IF ReadRequiresLatestGen THEN
        \E v \in 1..ackedVer :
          /\ Cardinality({d \in OnlineDrives : driveVer[d] = v}) >= DataShards
          /\ ~\E v2 \in (v + 1)..ackedVer :
               Cardinality({d \in OnlineDrives : driveVer[d] = v2}) >= DataShards
          /\ lastRead' = v
          /\ readStale' = (readStale \/ v < ackedVer)
     ELSE
        \* Broken variant: reads an arbitrary K-subset and returns its oldest shard version.
        \E sub \in SUBSET OnlineDrives :
          /\ Cardinality(sub) = DataShards
          /\ \A d \in sub : driveVer[d] > 0
          /\ LET v == MinSet({driveVer[d] : d \in sub})
             IN /\ lastRead' = v
                /\ readStale' = (readStale \/ v < ackedVer)
  /\ UNCHANGED <<driveHealth, driveVer, ackedVer, nextVer>>

\* Background repair brings a stale online drive up to ackedVer using K current drives.
RepairDrive(d) ==
  /\ d \in OnlineDrives
  /\ ackedVer > 0
  /\ driveVer[d] < ackedVer
  /\ Cardinality({x \in OnlineDrives : driveVer[x] = ackedVer}) >= DataShards
  /\ driveVer' = [driveVer EXCEPT ![d] = ackedVer]
  /\ UNCHANGED <<driveHealth, ackedVer, nextVer, lastRead, readStale>>

Next ==
  \/ \E d \in Drives : DriveOffline(d)
  \/ \E d \in Drives : DriveOnline(d)
  \/ WriteStripe
  \/ ReadStripe
  \/ \E d \in Drives : RepairDrive(d)

Spec == Init /\ [][Next]_vars

\* Every acknowledged stripe is stored on at least K drives.
AckedStripeRecoverable ==
  ackedVer > 0 => Cardinality({d \in Drives : driveVer[d] = ackedVer}) >= DataShards

\* Every successful read returns the latest acknowledged stripe version.
ReadNeverReturnsStale == ~readStale

================================================================================
