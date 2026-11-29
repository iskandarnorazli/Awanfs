------------------------------ MODULE GroupCommit ------------------------------
(* Group commit of one volume (#538): `VolumeManager::make_durable` and `sync_files` in
   server/src/volume.rs, with the decisions taken by `fsm::group_commit_step`.

   Writers each write once, then ask for durability. One writer at a time runs the shared
   sync; the others wait. A sync reads the last write number (`target`), syncs the file, and
   then marks every write up to `target` durable. A write that lands while the sync runs may
   or may not reach the disk with it, but it is never marked durable by it.

   Must hold: AckedIsOnDisk, every acknowledged write's bytes are on stable storage. *)
EXTENDS Naturals, FiniteSets

CONSTANTS
  Writers,          \* the writers, each writes once
  TargetAfterSync   \* TRUE: read the last write number after the file sync (the bug)

VARIABLES
  written,  \* number of writes so far; write n's bytes are at position n
  ondisk,   \* writes 1..ondisk are on stable storage (a sync persists everything written)
  synced,   \* fsm SyncState.synced: writes 1..synced are marked durable
  syncing,  \* fsm SyncState.syncing
  pc,       \* per writer: "write", "ask", "wait", "read", "sync", "mark", "done"
  seq,      \* per writer: its write number (0 before it writes)
  target    \* per writer: the target its sync read

vars == <<written, ondisk, synced, syncing, pc, seq, target>>

TypeOK ==
  /\ written \in Nat /\ ondisk \in Nat /\ synced \in Nat /\ syncing \in BOOLEAN
  /\ pc \in [Writers -> {"write", "ask", "wait", "read", "sync", "mark", "done"}]
  /\ seq \in [Writers -> Nat] /\ target \in [Writers -> Nat]

Init ==
  /\ written = 0 /\ ondisk = 0 /\ synced = 0 /\ syncing = FALSE
  /\ pc = [w \in Writers |-> "write"]
  /\ seq = [w \in Writers |-> 0]
  /\ target = [w \in Writers |-> 0]

\* write_needle: takes the next write number.
Write(w) ==
  /\ pc[w] = "write"
  /\ written' = written + 1
  /\ seq' = [seq EXCEPT ![w] = written + 1]
  /\ pc' = [pc EXCEPT ![w] = "ask"]
  /\ UNCHANGED <<ondisk, synced, syncing, target>>

\* group_commit_step(Request): Durable, Wait or StartSync.
Ask(w) ==
  /\ pc[w] \in {"ask", "wait"}
  /\ pc[w] = "wait" => ~syncing   \* a waiter runs again once woken (SyncerFinished)
  /\ IF seq[w] <= synced THEN
        /\ pc' = [pc EXCEPT ![w] = "done"] /\ UNCHANGED syncing
     ELSE IF syncing THEN
        /\ pc' = [pc EXCEPT ![w] = "wait"] /\ UNCHANGED syncing
     ELSE
        /\ syncing' = TRUE /\ pc' = [pc EXCEPT ![w] = "read"]
  /\ UNCHANGED <<written, ondisk, synced, seq, target>>

\* sync_files_once: `let target = written_seq.load()` before `file.sync_data()`.
ReadTarget(w) ==
  /\ pc[w] = "read"
  /\ target' = [target EXCEPT ![w] = IF TargetAfterSync THEN 0 ELSE written]
  /\ pc' = [pc EXCEPT ![w] = "sync"]
  /\ UNCHANGED <<written, ondisk, synced, syncing, seq>>

\* file.sync_data(): everything written so far reaches the disk.
FileSync(w) ==
  /\ pc[w] = "sync"
  /\ ondisk' = written
  /\ pc' = [pc EXCEPT ![w] = "mark"]
  /\ UNCHANGED <<written, synced, syncing, seq, target>>

\* group_commit_step(Synced { target }), then SyncerFinished; the writer asks again.
Mark(w) ==
  /\ pc[w] = "mark"
  /\ LET t == IF TargetAfterSync THEN written ELSE target[w]
     IN synced' = IF t > synced THEN t ELSE synced
  /\ syncing' = FALSE
  /\ pc' = [pc EXCEPT ![w] = "ask"]
  /\ UNCHANGED <<written, ondisk, seq, target>>

\* Every writer answered: nothing left to do.
Finished == (\A w \in Writers : pc[w] = "done") /\ UNCHANGED vars

Next == (\E w \in Writers : Write(w) \/ Ask(w) \/ ReadTarget(w) \/ FileSync(w) \/ Mark(w)) \/ Finished

Spec == Init /\ [][Next]_vars /\ WF_vars(Next)

AckedIsOnDisk == \A w \in Writers : pc[w] = "done" => seq[w] <= ondisk

\* Only one writer runs the shared sync.
OneSyncer == Cardinality({w \in Writers : pc[w] \in {"read", "sync", "mark"}}) <= 1

\* Every writer is answered.
AllAnswered == <>(\A w \in Writers : pc[w] = "done")
================================================================================
