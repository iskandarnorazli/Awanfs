------------------------------ MODULE GroupCommit ------------------------------
(* Group commit of one volume (#538, #542): `VolumeManager::make_durable` and `sync_files`
   in server/src/volume.rs, with the decisions taken by `fsm::group_commit_step` and
   `fsm::volume_step`.

   Writers each write once, then ask for durability. One writer at a time runs the shared
   sync; the others wait. A sync reads the last write number (`target`), syncs the file, and
   then marks every write up to `target` durable. A write that lands while the sync runs may
   or may not reach the disk with it, but it is never marked durable by it.

   With SyncCanFail, a sync may fail and lose the writes it was syncing (a failed `fsync` on
   Linux can drop dirty pages and mark them clean): a later sync succeeds without them. The
   volume is then poisoned (#542): no writer is told its write is durable, and new writes go
   to another volume.

   Must hold: AckedIsOnDisk, every acknowledged write's bytes are on stable storage. *)
EXTENDS Naturals, FiniteSets

CONSTANTS
  Writers,          \* the writers, each writes once
  TargetAfterSync,  \* TRUE: read the last write number after the file sync (the #538 bug)
  SyncCanFail,      \* a sync may fail and lose what it was syncing
  Poison            \* TRUE: a failed sync poisons the volume (#542); FALSE: retry, as before

VARIABLES
  written,  \* number of writes so far
  disk,     \* the writes whose bytes are on stable storage
  lost,     \* writes a failed sync lost: no later sync writes them
  synced,   \* fsm SyncState.synced: writes 1..synced are marked durable
  syncing,  \* fsm SyncState.syncing
  poisoned, \* fsm SyncState.poisoned
  pc,       \* per writer
  seq,      \* per writer: its write number (0 before it writes)
  target    \* per writer: the target its sync read

vars == <<written, disk, lost, synced, syncing, poisoned, pc, seq, target>>

States == {"write", "ask", "wait", "read", "sync", "mark", "done", "failed", "elsewhere"}

TypeOK ==
  /\ written \in Nat /\ disk \subseteq 1..written /\ lost \subseteq 1..written
  /\ synced \in Nat /\ syncing \in BOOLEAN /\ poisoned \in BOOLEAN
  /\ pc \in [Writers -> States]
  /\ seq \in [Writers -> Nat] /\ target \in [Writers -> Nat]

Init ==
  /\ written = 0 /\ disk = {} /\ lost = {} /\ synced = 0 /\ syncing = FALSE /\ poisoned = FALSE
  /\ pc = [w \in Writers |-> "write"]
  /\ seq = [w \in Writers |-> 0]
  /\ target = [w \in Writers |-> 0]

\* write_needle: takes the next write number. A poisoned volume refuses the reservation
\* (volume_step Reserve) and the writer goes to the new active volume, outside this model.
Write(w) ==
  /\ pc[w] = "write"
  /\ IF poisoned THEN
        /\ pc' = [pc EXCEPT ![w] = "elsewhere"] /\ UNCHANGED <<written, seq>>
     ELSE
        /\ written' = written + 1
        /\ seq' = [seq EXCEPT ![w] = written + 1]
        /\ pc' = [pc EXCEPT ![w] = "ask"]
  /\ UNCHANGED <<disk, lost, synced, syncing, poisoned, target>>

\* group_commit_step(Request): Durable, Failed, Wait or StartSync.
Ask(w) ==
  /\ pc[w] \in {"ask", "wait"}
  /\ pc[w] = "wait" => ~syncing   \* a waiter runs again once woken (SyncerFinished)
  /\ IF seq[w] <= synced THEN
        /\ pc' = [pc EXCEPT ![w] = "done"] /\ UNCHANGED syncing
     ELSE IF poisoned THEN
        /\ pc' = [pc EXCEPT ![w] = "failed"] /\ UNCHANGED syncing
     ELSE IF syncing THEN
        /\ pc' = [pc EXCEPT ![w] = "wait"] /\ UNCHANGED syncing
     ELSE
        /\ syncing' = TRUE /\ pc' = [pc EXCEPT ![w] = "read"]
  /\ UNCHANGED <<written, disk, lost, synced, poisoned, seq, target>>

\* sync_files_once: `let target = written_seq.load()` before `file.sync_data()`.
ReadTarget(w) ==
  /\ pc[w] = "read"
  /\ target' = [target EXCEPT ![w] = IF TargetAfterSync THEN 0 ELSE written]
  /\ pc' = [pc EXCEPT ![w] = "sync"]
  /\ UNCHANGED <<written, disk, lost, synced, syncing, poisoned, seq>>

\* file.sync_data() succeeds: everything written so far and not lost reaches the disk.
FileSync(w) ==
  /\ pc[w] = "sync"
  /\ disk' = disk \cup ((1..written) \ lost)
  /\ pc' = [pc EXCEPT ![w] = "mark"]
  /\ UNCHANGED <<written, lost, synced, syncing, poisoned, seq, target>>

\* file.sync_data() fails and loses what was not yet on disk; group_commit_step(SyncFailed)
\* poisons the volume, then SyncerFinished. The writer is answered with the error.
SyncFails(w) ==
  /\ SyncCanFail
  /\ pc[w] = "sync"
  /\ lost' = lost \cup ((1..written) \ disk)
  /\ poisoned' = Poison
  /\ syncing' = FALSE
  /\ pc' = [pc EXCEPT ![w] = "failed"]
  /\ UNCHANGED <<written, disk, synced, seq, target>>

\* group_commit_step(Synced { target }) (ignored once poisoned), then SyncerFinished; the
\* writer asks again.
Mark(w) ==
  /\ pc[w] = "mark"
  /\ LET t == IF TargetAfterSync THEN written ELSE target[w]
     IN synced' = IF ~poisoned /\ t > synced THEN t ELSE synced
  /\ syncing' = FALSE
  /\ pc' = [pc EXCEPT ![w] = "ask"]
  /\ UNCHANGED <<written, disk, lost, poisoned, seq, target>>

\* Every writer answered: nothing left to do.
Finished == (\A w \in Writers : pc[w] \in {"done", "failed", "elsewhere"}) /\ UNCHANGED vars

Next == (\E w \in Writers : Write(w) \/ Ask(w) \/ ReadTarget(w) \/ FileSync(w) \/ SyncFails(w) \/ Mark(w)) \/ Finished

Spec == Init /\ [][Next]_vars /\ WF_vars(Next)

AckedIsOnDisk == \A w \in Writers : pc[w] = "done" => seq[w] \in disk

\* Only one writer runs the shared sync.
OneSyncer == Cardinality({w \in Writers : pc[w] \in {"read", "sync", "mark"}}) <= 1

\* Every writer is answered.
AllAnswered == <>(\A w \in Writers : pc[w] \in {"done", "failed", "elsewhere"})
================================================================================
