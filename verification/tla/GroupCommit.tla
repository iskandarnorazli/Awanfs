------------------------------ MODULE GroupCommit ------------------------------
(* Group commit of one volume (#538, #542, #557, #601, #607): `VolumeManager::make_durable_async`
   and `sync_files` in server/src/volume.rs, with the decisions taken by `fsm::group_commit_step`,
   `fsm::waiter_step`, and `fsm::volume_step`.

   Writers each write once, then ask for durability. One writer at a time runs the shared
   sync; the others wait. A sync reads the last write number (`target`), syncs the file, and
   then marks every write up to `target` durable. When the sync finishes, `waiter_step` wakes
   only the covered waiters (`seq <= synced`) and elects the oldest remaining waiter to run
   the next sync (or wakes all waiters when the volume is poisoned). A waiting writer whose
   future is dropped (`Cancel`) leaves the waiter set and, if elected, hands the turn to the
   next waiting writer when no sync is running and the volume is not poisoned.

   With SyncCanFail, a sync may fail and lose the writes it was syncing (a failed `fsync` on
   Linux can drop dirty pages and mark them clean): a later sync succeeds without them. The
   volume is then poisoned (#542): no writer is told its write is durable, and new writes go
   to another volume.

   Must hold: AckedIsOnDisk, OneSyncer, AtMostOneElected, and AllAnswered. *)
EXTENDS Naturals, FiniteSets

CONSTANTS
  Writers,          \* the writers, each writes once
  FastWriters,      \* subset of Writers using per-bucket Fast durability (#359)
  StrictWriters,    \* subset of Writers using per-bucket Strict durability (#359)
  FastAdvancesSynced, \* TRUE: broken Fast write advances synced without fsync (negative control, #359)
  TargetAfterSync,  \* TRUE: read the last write number after the file sync (the #538 bug)
  SyncCanFail,      \* a sync may fail and lose what it was syncing
  Poison,           \* TRUE: a failed sync poisons the volume (#542); FALSE: retry, as before
  ElectNextSyncer,  \* TRUE: SyncFinished/Polled::Durable elects oldest remaining waiter (#557, #601); FALSE: wakes covered only
  DropHandoff,      \* TRUE: Cancel of elected waiter hands off to next waiter (#601); FALSE: strands remaining waiters
  EnforceSingleSyncer, \* TRUE: only one writer runs sync at a time; FALSE: allows concurrent syncers (negative control for OneSyncer)
  StrictElection,   \* TRUE: elected waiter must remain waiting and woken; FALSE: leaves stale election (negative control for AtMostOneElected)
  AllowAckAboveSynced \* FALSE: Group/Strict writer completes only when seq <= synced; TRUE: negative control for DurableAckedSynced

VARIABLES
  written,  \* number of writes so far
  disk,     \* the writes whose bytes are on stable storage
  lost,     \* writes a failed sync lost: no later sync writes them
  synced,   \* fsm SyncState.synced: writes 1..synced are marked durable
  syncing,  \* fsm SyncState.syncing
  poisoned, \* fsm SyncState.poisoned
  pc,       \* per writer
  woken,    \* per writer: TRUE when waiting and woken (covered, poisoned, or elected)
  elected,  \* fsm WaiterSet.elected: writer in Writers or "none"
  seq,      \* per writer: its write number (0 before it writes)
  target    \* per writer: the target its sync read

vars == <<written, disk, lost, synced, syncing, poisoned, pc, woken, elected, seq, target>>

States == {"write", "ask", "wait", "read", "sync", "mark", "s_sync", "s_mark", "done", "failed", "elsewhere", "cancelled"}
TerminalStates == {"done", "failed", "elsewhere", "cancelled"}

TypeOK ==
  /\ written \in Nat /\ disk \subseteq 1..written /\ lost \subseteq 1..written
  /\ synced \in Nat /\ syncing \in BOOLEAN /\ poisoned \in BOOLEAN
  /\ pc \in [Writers -> States]
  /\ woken \in [Writers -> BOOLEAN]
  /\ elected \in Writers \cup {"none"}
  /\ seq \in [Writers -> Nat] /\ target \in [Writers -> Nat]

Init ==
  /\ written = 0 /\ disk = {} /\ lost = {} /\ synced = 0 /\ syncing = FALSE /\ poisoned = FALSE
  /\ pc = [w \in Writers |-> "write"]
  /\ woken = [w \in Writers |-> FALSE]
  /\ elected = "none"
  /\ seq = [w \in Writers |-> 0]
  /\ target = [w \in Writers |-> 0]

\* fsm::elect_next: takes the oldest waiting writer (smallest seq) out of waiting, elects it and wakes it.
Oldest(S) == CHOOSE u \in S : \A v \in S : seq[u] <= seq[v]

\* write_needle: takes the next write number. A poisoned volume refuses the reservation
\* (fsm::volume_step Reserve) and the writer goes to the new active volume, outside this model.
Write(w) ==
  /\ pc[w] = "write"
  /\ IF poisoned THEN
        /\ pc' = [pc EXCEPT ![w] = "elsewhere"] /\ UNCHANGED <<written, seq>>
     ELSE
        /\ written' = written + 1
        /\ seq' = [seq EXCEPT ![w] = written + 1]
        /\ pc' = [pc EXCEPT ![w] = "ask"]
  /\ UNCHANGED <<disk, lost, synced, syncing, poisoned, woken, elected, target>>

\* fsm::group_commit_step(SyncEvent::Request { seq }) followed by
\* fsm::waiter_step(WaiterEvent::Polled { id, seq, outcome, syncing, poisoned }).
Ask(w) ==
  /\ w \notin (FastWriters \cup StrictWriters)
  /\ (pc[w] = "ask" \/ (pc[w] = "wait" /\ woken[w]))
  /\ LET wasElected == (elected = w)
         remaining == {u \in Writers \ {w} : pc[u] = "wait" /\ ~woken[u]}
     IN IF seq[w] <= synced \/ AllowAckAboveSynced THEN
           \* group_commit_step: SyncEvent::Request { seq } if seq <= state.synced => SyncAction::Durable
           \* waiter_step: WaiterEvent::Polled { outcome: PollOutcome::Durable, .. }
           /\ pc' = [pc EXCEPT ![w] = "done"]
           /\ UNCHANGED syncing
           /\ IF wasElected /\ ~syncing /\ ~poisoned /\ ElectNextSyncer /\ remaining /= {} THEN
                 LET e == Oldest(remaining)
                 IN /\ elected' = e
                    /\ woken' = [woken EXCEPT ![w] = FALSE, ![e] = TRUE]
              ELSE
                 /\ elected' = IF wasElected /\ StrictElection THEN "none" ELSE elected
                 /\ woken' = [woken EXCEPT ![w] = FALSE]
        ELSE IF poisoned THEN
           \* group_commit_step: SyncEvent::Request { .. } if state.poisoned => SyncAction::Failed
           \* waiter_step: WaiterEvent::Polled { outcome: PollOutcome::Failed, .. }
           /\ pc' = [pc EXCEPT ![w] = "failed"]
           /\ woken' = [woken EXCEPT ![w] = FALSE]
           /\ elected' = IF wasElected /\ StrictElection THEN "none" ELSE elected
           /\ UNCHANGED syncing
        ELSE IF syncing /\ EnforceSingleSyncer THEN
           \* group_commit_step: SyncEvent::Request { seq } if state.syncing => SyncAction::Wait
           \* waiter_step: WaiterEvent::Polled { outcome: PollOutcome::Wait, .. }
           /\ pc' = [pc EXCEPT ![w] = "wait"]
           /\ woken' = [woken EXCEPT ![w] = FALSE]
           /\ elected' = IF wasElected /\ StrictElection THEN "none" ELSE elected
           /\ UNCHANGED syncing
        ELSE
           \* group_commit_step: SyncEvent::Request { .. } => SyncAction::StartSync
           \* waiter_step: WaiterEvent::Polled { outcome: PollOutcome::StartSync, .. }
           /\ syncing' = TRUE
           /\ pc' = [pc EXCEPT ![w] = "read"]
           /\ woken' = [woken EXCEPT ![w] = FALSE]
           /\ elected' = IF wasElected /\ StrictElection THEN "none" ELSE elected
  /\ UNCHANGED <<written, disk, lost, synced, poisoned, seq, target>>

\* DurableWait::drop -> fsm::waiter_step(WaiterEvent::Cancelled { id, syncing, poisoned }).
Cancel(w) ==
  /\ pc[w] = "wait"
  /\ pc' = [pc EXCEPT ![w] = "cancelled"]
  /\ LET wasElected == (elected = w)
         remaining == {u \in Writers \ {w} : pc[u] = "wait" /\ ~woken[u]}
     IN IF wasElected THEN
           IF DropHandoff /\ ~syncing /\ ~poisoned /\ ElectNextSyncer /\ remaining /= {} THEN
              LET e == Oldest(remaining)
              IN /\ elected' = e
                 /\ woken' = [woken EXCEPT ![w] = FALSE, ![e] = TRUE]
           ELSE
              /\ elected' = "none"
              /\ woken' = [woken EXCEPT ![w] = FALSE]
        ELSE
           /\ UNCHANGED elected
           /\ woken' = [woken EXCEPT ![w] = FALSE]
  /\ UNCHANGED <<written, disk, lost, synced, syncing, poisoned, seq, target>>

\* fsm::waiter_step(WaiterEvent::SyncFinished { synced, poisoned }) and fsm::elect_next.
SyncFinished(newSynced, newPoisoned) ==
  IF newPoisoned THEN
     \* waiter_step: WaiterEvent::SyncFinished { poisoned: true, .. }
     /\ elected' = "none"
     /\ woken' = [u \in Writers |-> IF pc[u] = "wait" THEN TRUE ELSE woken[u]]
  ELSE
     \* waiter_step: WaiterEvent::SyncFinished { synced, poisoned: false }
     LET covered == {u \in Writers : pc[u] = "wait" /\ ~woken[u] /\ seq[u] <= newSynced}
         uncovered == {u \in Writers : pc[u] = "wait" /\ ~woken[u] /\ seq[u] > newSynced}
     IN IF ElectNextSyncer /\ uncovered /= {} THEN
           LET e == Oldest(uncovered)
           IN /\ elected' = e
              /\ woken' = [u \in Writers |-> IF u \in covered \/ u = e THEN TRUE ELSE woken[u]]
        ELSE
           /\ elected' = "none"
           /\ woken' = [u \in Writers |-> IF u \in covered THEN TRUE ELSE woken[u]]

\* fsm::durability_route(Durability::Fast) -> DurabilityRoute::Done (#359):
\* skips the fsync wait without advancing synced or waking group-commit waiters.
FastAsk(w) ==
  /\ w \in FastWriters
  /\ pc[w] = "ask"
  /\ pc' = [pc EXCEPT ![w] = "done"]
  /\ IF FastAdvancesSynced /\ ~poisoned /\ seq[w] > synced THEN
        /\ synced' = seq[w]
        /\ IF ~syncing THEN SyncFinished(seq[w], poisoned) ELSE UNCHANGED <<woken, elected>>
     ELSE
        /\ UNCHANGED <<synced, woken, elected>>
  /\ UNCHANGED <<written, disk, lost, syncing, poisoned, seq, target>>

\* fsm::durability_route(Durability::Strict) -> DurabilityRoute::SyncNow (#359):
\* reads target before file sync, syncs, marks synced, then checks SyncEvent::Check { seq }.
StrictReadTarget(w) ==
  /\ w \in StrictWriters
  /\ pc[w] = "ask"
  /\ target' = [target EXCEPT ![w] = IF TargetAfterSync THEN 0 ELSE written]
  /\ pc' = [pc EXCEPT ![w] = "s_sync"]
  /\ UNCHANGED <<written, disk, lost, synced, syncing, poisoned, woken, elected, seq>>

StrictFileSync(w) ==
  /\ w \in StrictWriters
  /\ pc[w] = "s_sync"
  /\ disk' = disk \cup ((1..written) \ lost)
  /\ pc' = [pc EXCEPT ![w] = "s_mark"]
  /\ UNCHANGED <<written, lost, synced, syncing, poisoned, woken, elected, seq, target>>

StrictSyncFails(w) ==
  /\ SyncCanFail
  /\ w \in StrictWriters
  /\ pc[w] = "s_sync"
  /\ lost' = lost \cup ((1..written) \ disk)
  /\ poisoned' = Poison
  /\ pc' = [pc EXCEPT ![w] = IF seq[w] <= synced THEN "done" ELSE "failed"]
  /\ IF Poison THEN
        /\ elected' = "none"
        /\ woken' = [u \in Writers |-> IF pc[u] = "wait" THEN TRUE ELSE woken[u]]
     ELSE
        /\ UNCHANGED <<woken, elected>>
  /\ UNCHANGED <<written, disk, synced, syncing, seq, target>>

StrictMark(w) ==
  /\ w \in StrictWriters
  /\ pc[w] = "s_mark"
  /\ LET t == IF TargetAfterSync THEN written ELSE target[w]
         newSynced == IF ~poisoned /\ t > synced THEN t ELSE synced
     IN /\ synced' = newSynced
        /\ pc' = [pc EXCEPT ![w] = IF seq[w] <= newSynced THEN "done" ELSE "failed"]
  /\ UNCHANGED <<written, disk, lost, syncing, poisoned, woken, elected, seq, target>>

\* sync_files_once: `let target = written_seq.load()` before `file.sync_data()`.
ReadTarget(w) ==
  /\ pc[w] = "read"
  /\ target' = [target EXCEPT ![w] = IF TargetAfterSync THEN 0 ELSE written]
  /\ pc' = [pc EXCEPT ![w] = "sync"]
  /\ UNCHANGED <<written, disk, lost, synced, syncing, poisoned, woken, elected, seq>>

\* file.sync_data() succeeds: everything written so far and not lost reaches the disk.
FileSync(w) ==
  /\ pc[w] = "sync"
  /\ disk' = disk \cup ((1..written) \ lost)
  /\ pc' = [pc EXCEPT ![w] = "mark"]
  /\ UNCHANGED <<written, lost, synced, syncing, poisoned, woken, elected, seq, target>>

\* file.sync_data() fails and loses what was not yet on disk;
\* fsm::group_commit_step(SyncEvent::SyncFailed) -> SyncAction::Poison,
\* then SyncEvent::SyncerFinished -> SyncAction::WakeWaiters -> waiter_step(SyncFinished).
SyncFails(w) ==
  /\ SyncCanFail
  /\ pc[w] = "sync"
  /\ lost' = lost \cup ((1..written) \ disk)
  /\ poisoned' = Poison
  /\ syncing' = FALSE
  /\ pc' = [pc EXCEPT ![w] = "failed"]
  /\ SyncFinished(synced, Poison)
  /\ UNCHANGED <<written, disk, synced, seq, target>>

\* fsm::group_commit_step(SyncEvent::Synced { target }) (ignored once poisoned),
\* then SyncEvent::SyncerFinished -> SyncAction::WakeWaiters -> waiter_step(SyncFinished).
Mark(w) ==
  /\ pc[w] = "mark"
  /\ LET t == IF TargetAfterSync THEN written ELSE target[w]
         newSynced == IF ~poisoned /\ t > synced THEN t ELSE synced
     IN /\ synced' = newSynced
        /\ SyncFinished(newSynced, poisoned)
  /\ syncing' = FALSE
  /\ pc' = [pc EXCEPT ![w] = "ask"]
  /\ UNCHANGED <<written, disk, lost, poisoned, seq, target>>

\* Every writer answered (or cancelled): nothing left to do.
Finished == (\A w \in Writers : pc[w] \in TerminalStates) /\ UNCHANGED vars

Progress == \E w \in Writers :
  Write(w) \/ FastAsk(w) \/ StrictReadTarget(w) \/ StrictFileSync(w) \/ StrictSyncFails(w) \/ StrictMark(w)
  \/ Ask(w) \/ ReadTarget(w) \/ FileSync(w) \/ SyncFails(w) \/ Mark(w)

Next == Progress \/ (\E w \in Writers : Cancel(w)) \/ Finished

Spec == Init /\ [][Next]_vars /\ WF_vars(Progress)

\* Every acknowledged Group or Strict write is on stable storage (#538, #359).
\* Concurrent Fast writes on the same volume never weaken this guarantee.
AckedIsOnDisk == \A w \in Writers \ FastWriters : pc[w] = "done" => seq[w] \in disk

\* Every acknowledged Group or Strict write is covered by synced (#359).
DurableAckedSynced == \A w \in Writers \ FastWriters : pc[w] = "done" => seq[w] <= synced

\* Only one writer runs the shared sync.
OneSyncer == Cardinality({w \in Writers : pc[w] \in {"read", "sync", "mark"}}) <= 1

\* At most one writer is elected, and an elected writer is always waiting with a pending wakeup.
AtMostOneElected ==
  /\ Cardinality({w \in Writers : elected = w}) <= 1
  /\ elected /= "none" => (pc[elected] = "wait" /\ woken[elected])

\* Every writer not cancelled is answered.
AllAnswered == <>(\A w \in Writers : pc[w] \in TerminalStates)
================================================================================
