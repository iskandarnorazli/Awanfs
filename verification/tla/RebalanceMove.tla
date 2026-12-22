--------------------------- MODULE RebalanceMove ---------------------------
(* Two-phase partition rebalance / node-drain move safety model
   (server/src/cluster/repair.rs execute_rebalance_move, fsm::rebalance_move_step).

   Moves a 3-replica partition from InitReplicas = {"n1","n2","n3"} to
   {"n2","n3","n4"} (replacing Outgoing = "n1" with Incoming = "n4"):
   1. StartCatchUp: Planned -> CatchingUp
   2. CompleteCatchUp: CatchingUp -> CaughtUp (Incoming verified at leader watermark)
   3. Phase2aUnion: Control plane adds Incoming (union of 4 replicas) and hands
      over lease if Outgoing was leader (epoch + 1).
   4. Phase2bRemove: Control plane removes Outgoing (back to 3 replicas).
   5. Commit: rebalance_move_step(CaughtUp, CommitCutover) -> Committed ONLY
      AFTER Phase 2a and Phase 2b succeed (CommitAfterRpcs = TRUE; P0-3 fix).
   6. Abort: Any failure before Commit transitions to Aborted and preserves a
      valid 3-node caught-up quorum.

   Safety invariants:
     ReplicaQuorumMaintained:     replicas always holds >= 3 caught-up nodes.
     CommittedMatchesFinalTopology: Committed implies Phase 2a & 2b completed,
                                  Incoming in replicas & caughtUp, Outgoing removed. *)
EXTENDS Naturals, FiniteSets

CONSTANTS
  Nodes,                    \* {"n1", "n2", "n3", "n4"}
  InitReplicas,             \* {"n1", "n2", "n3"}
  Incoming,                 \* "n4"
  Outgoing,                 \* "n1"
  RequireCatchUpBeforeUnion,\* TRUE: Phase 2a requires Incoming caught up
  UnionBeforeRemove,        \* TRUE: Phase 2b requires Phase 2a union done first
  CommitAfterRpcs           \* TRUE: CommitCutover runs only after Phase 2a & 2b (P0-3)

ASSUME InitReplicas \subseteq Nodes /\ Cardinality(InitReplicas) = 3
ASSUME Incoming \in Nodes \ InitReplicas
ASSUME Outgoing \in InitReplicas
ASSUME RequireCatchUpBeforeUnion \in BOOLEAN
ASSUME UnionBeforeRemove \in BOOLEAN
ASSUME CommitAfterRpcs \in BOOLEAN

VARIABLES
  phase,       \* "planned" | "catching_up" | "caught_up" | "committed" | "aborted"
  replicas,    \* active control-plane replica set
  caughtUp,    \* nodes holding complete partition state
  epoch,       \* control-plane partition epoch
  phase2aDone, \* Phase 2a union (+ optional handover) applied
  phase2bDone  \* Phase 2b removal of Outgoing applied

vars == <<phase, replicas, caughtUp, epoch, phase2aDone, phase2bDone>>

TypeOK ==
  /\ phase \in {"planned", "catching_up", "caught_up", "committed", "aborted"}
  /\ replicas \subseteq Nodes
  /\ caughtUp \subseteq Nodes
  /\ epoch \in 1..4
  /\ phase2aDone \in BOOLEAN
  /\ phase2bDone \in BOOLEAN

Init ==
  /\ phase = "planned"
  /\ replicas = InitReplicas
  /\ caughtUp = InitReplicas
  /\ epoch = 1
  /\ phase2aDone = FALSE
  /\ phase2bDone = FALSE

StartCatchUp ==
  /\ phase = "planned"
  /\ phase' = "catching_up"
  /\ UNCHANGED <<replicas, caughtUp, epoch, phase2aDone, phase2bDone>>

CompleteCatchUp ==
  /\ phase = "catching_up"
  /\ phase' = "caught_up"
  /\ caughtUp' = caughtUp \cup {Incoming}
  /\ UNCHANGED <<replicas, epoch, phase2aDone, phase2bDone>>

Phase2aUnion ==
  /\ phase \in {"planned", "catching_up", "caught_up", "committed"}
  /\ ~phase2aDone
  /\ RequireCatchUpBeforeUnion => (phase = "caught_up" /\ Incoming \in caughtUp)
  /\ replicas' = replicas \cup {Incoming}
  /\ epoch' = IF epoch < 4 THEN epoch + 1 ELSE epoch
  /\ phase2aDone' = TRUE
  /\ UNCHANGED <<phase, caughtUp, phase2bDone>>

Phase2bRemove ==
  /\ phase \in {"planned", "catching_up", "caught_up", "committed"}
  /\ ~phase2bDone
  /\ UnionBeforeRemove => (phase2aDone /\ Incoming \in replicas)
  /\ replicas' = replicas \ {Outgoing}
  /\ phase2bDone' = TRUE
  /\ UNCHANGED <<phase, caughtUp, epoch, phase2aDone>>

Commit ==
  /\ phase = "caught_up"
  /\ CommitAfterRpcs => (phase2aDone /\ phase2bDone)
  /\ phase' = "committed"
  /\ UNCHANGED <<replicas, caughtUp, epoch, phase2aDone, phase2bDone>>

Abort ==
  /\ phase \in {"planned", "catching_up", "caught_up"}
  /\ ~phase2bDone
  /\ phase' = "aborted"
  /\ replicas' = InitReplicas
  /\ UNCHANGED <<caughtUp, epoch, phase2aDone, phase2bDone>>

Next ==
  \/ StartCatchUp
  \/ CompleteCatchUp
  \/ Phase2aUnion
  \/ Phase2bRemove
  \/ Commit
  \/ Abort

Spec == Init /\ [][Next]_vars

\* At every instant, at least 3 replicas in the active set are caught up.
ReplicaQuorumMaintained ==
  /\ Cardinality(replicas) >= 3
  /\ Cardinality(replicas \cap caughtUp) >= 3

\* Committed implies Phase 2a and Phase 2b completed and final topology holds.
CommittedMatchesFinalTopology ==
  phase = "committed" =>
    /\ phase2aDone
    /\ phase2bDone
    /\ Incoming \in replicas
    /\ Incoming \in caughtUp
    /\ Outgoing \notin replicas

================================================================================
