---------------------------- MODULE ClusterReplication ----------------------------
(* Multi-node 3-replica partition replication, leases, epochs, and linearizable
   conditional writes (CLUSTERING.md sections 4, 5, 6, 8.1; #799 Step 1).

   One partition is replicated across 3 nodes (1 leader + 2 followers).
   - Writes arrive at the leader, check preconditions (If-None-Match: *, If-Match)
     against the leader's log state, append a record tagged with the leader's epoch,
     and stream the log to followers.
   - Under Group durability (RequireQuorum = TRUE), the leader returns 200 OK only
     once the record is synced on at least 2 replicas (leader + at least 1 follower).
   - The control plane grants each leader a lease and monotonically increasing epoch.
     A new leader is elected only after the previous leader's lease has expired
     (WaitLeaseExpiryOnFailover = TRUE), from a surviving majority of >= 2 nodes,
     picking the node with the most up-to-date synced log.
   - A leader checks its lease before accepting or acknowledging writes
     (CheckLeaseOnCommit = TRUE).
   - Followers refuse log records from an older epoch (FenceOldEpoch = TRUE).

   Safety invariants (all must hold in cluster_replication_fixed.cfg):
     TypeOK
     AtMostOneActiveLeader
     AckedWriteDurableAcrossFailover
     CasLinearizable
     IfNoneMatchAtMostOnce *)
EXTENDS Naturals, FiniteSets, Sequences

CONSTANTS
  Nodes,                     \* 3 replica nodes, e.g. {"n1", "n2", "n3"}
  InitLeader,                \* initial epoch-1 leader in Nodes
  Clients,                   \* client write operations (each writes at most once)
  InmClients,                \* subset of Clients issuing If-None-Match: *
  IfMatchClients,            \* subset of Clients issuing If-Match: <etag>
  MaxEpoch,                  \* upper bound on epoch number
  MaxCrashes,                \* upper bound on simultaneous node crashes (1)
  RequireQuorum,             \* TRUE: Group durability (leader + >= 1 follower synced)
  CheckLeaseOnCommit,        \* TRUE: leader requires valid lease on accept and ack
  WaitLeaseExpiryOnFailover, \* TRUE: control plane waits for old lease to expire
  FenceOldEpoch              \* TRUE: followers reject records from older epochs

ASSUME InitLeader \in Nodes
ASSUME Cardinality(Nodes) = 3
ASSUME InmClients \subseteq Clients
ASSUME IfMatchClients \subseteq Clients
ASSUME InmClients \cap IfMatchClients = {}
ASSUME MaxEpoch \in Nat /\ MaxEpoch >= 2
ASSUME MaxCrashes \in Nat /\ MaxCrashes <= 1
ASSUME RequireQuorum \in BOOLEAN
ASSUME CheckLeaseOnCommit \in BOOLEAN
ASSUME WaitLeaseExpiryOnFailover \in BOOLEAN
ASSUME FenceOldEpoch \in BOOLEAN

VARIABLES
  epoch,          \* control plane's current partition epoch (1..MaxEpoch)
  leader,         \* control plane's current leader (Nodes)
  leaseValid,     \* [Nodes -> BOOLEAN]: whether node currently holds an unexpired lease
  crashed,        \* [Nodes -> BOOLEAN]: whether node has crashed
  partitioned,    \* SUBSET Nodes: at most 1 node isolated from the remaining majority
  knownEpoch,     \* [Nodes -> 1..MaxEpoch]: highest epoch observed by each node
  nodeRole,       \* [Nodes -> {"leader", "follower"}]: role each node believes it holds
  log,            \* [Nodes -> Seq(LogEntry)]: synced append-only log per replica
  clientState,    \* [Clients -> {"init", "in_flight", "acked"}]
  clientLeader,   \* [Clients -> Nodes \cup {"none"}]: leader that accepted the client
  clientEpoch,    \* [Clients -> 0..MaxEpoch]: epoch in which client was accepted
  clientExpected, \* [Clients -> Clients \cup {"none"}]: expected ETag for CAS
  ackedHistory    \* ghost sequence of [client, expected] in 200 OK order

vars == <<epoch, leader, leaseValid, crashed, partitioned, knownEpoch, nodeRole,
          log, clientState, clientLeader, clientEpoch, clientExpected, ackedHistory>>

LogEntry == [epoch : 1..MaxEpoch, client : Clients, expected : Clients \cup {"none"}]
AckEntry == [client : Clients, expected : Clients \cup {"none"}]

TypeOK ==
  /\ epoch \in 1..MaxEpoch
  /\ leader \in Nodes
  /\ leaseValid \in [Nodes -> BOOLEAN]
  /\ crashed \in [Nodes -> BOOLEAN]
  /\ partitioned \subseteq Nodes /\ Cardinality(partitioned) <= 1
  /\ knownEpoch \in [Nodes -> 1..MaxEpoch]
  /\ nodeRole \in [Nodes -> {"leader", "follower"}]
  /\ log \in [Nodes -> Seq(LogEntry)]
  /\ clientState \in [Clients -> {"init", "in_flight", "acked"}]
  /\ clientLeader \in [Clients -> Nodes \cup {"none"}]
  /\ clientEpoch \in [Clients -> 0..MaxEpoch]
  /\ clientExpected \in [Clients -> Clients \cup {"none"}]
  /\ ackedHistory \in Seq(AckEntry)

Init ==
  /\ epoch = 1
  /\ leader = InitLeader
  /\ leaseValid = [n \in Nodes |-> n = InitLeader]
  /\ crashed = [n \in Nodes |-> FALSE]
  /\ partitioned = {}
  /\ knownEpoch = [n \in Nodes |-> 1]
  /\ nodeRole = [n \in Nodes |-> IF n = InitLeader THEN "leader" ELSE "follower"]
  /\ log = [n \in Nodes |-> <<>>]
  /\ clientState = [c \in Clients |-> "init"]
  /\ clientLeader = [c \in Clients |-> "none"]
  /\ clientEpoch = [c \in Clients |-> 0]
  /\ clientExpected = [c \in Clients |-> "none"]
  /\ ackedHistory = <<>>

\* Helpers
CanCommunicate(a, b) ==
  /\ ~crashed[a]
  /\ ~crashed[b]
  /\ (a \in partitioned) <=> (b \in partitioned)

CurrentVer(n) ==
  IF Len(log[n]) = 0 THEN "none" ELSE log[n][Len(log[n])].client

LogHasClient(l, c) ==
  \E i \in 1..Len(l) : l[i].client = c

LogHasEntry(l, c, ep) ==
  \E i \in 1..Len(l) : l[i].client = c /\ l[i].epoch = ep

LastEpoch(l) ==
  IF Len(l) = 0 THEN 0 ELSE l[Len(l)].epoch

LogAtLeastAsUpToDate(l1, l2) ==
  \/ LastEpoch(l1) > LastEpoch(l2)
  \/ (LastEpoch(l1) = LastEpoch(l2) /\ Len(l1) >= Len(l2))

AckedClients == {c \in Clients : clientState[c] = "acked"}

\* Leader n accepts client c's write, evaluates its precondition against its log,
\* and appends the record tagged with its epoch.
AcceptWrite(c, n, exp) ==
  /\ ~crashed[n]
  /\ nodeRole[n] = "leader"
  /\ CheckLeaseOnCommit => leaseValid[n]
  /\ clientState[c] = "init"
  /\ IF c \in InmClients THEN
        exp = "none" /\ CurrentVer(n) = "none"
     ELSE IF c \in IfMatchClients THEN
        exp \in AckedClients /\ CurrentVer(n) = exp
     ELSE
        exp = "none"
  /\ log' = [log EXCEPT ![n] = Append(@, [epoch |-> knownEpoch[n], client |-> c, expected |-> exp])]
  /\ clientState' = [clientState EXCEPT ![c] = "in_flight"]
  /\ clientLeader' = [clientLeader EXCEPT ![c] = n]
  /\ clientEpoch' = [clientEpoch EXCEPT ![c] = knownEpoch[n]]
  /\ clientExpected' = [clientExpected EXCEPT ![c] = exp]
  /\ UNCHANGED <<epoch, leader, leaseValid, crashed, partitioned, knownEpoch, nodeRole, ackedHistory>>

\* Leader src streams its log to replica dst.
\* With FenceOldEpoch = TRUE, dst refuses records from an older epoch.
Replicate(src, dst) ==
  /\ src /= dst
  /\ CanCommunicate(src, dst)
  /\ nodeRole[src] = "leader"
  /\ Len(log[src]) > 0
  /\ FenceOldEpoch => (knownEpoch[src] >= knownEpoch[dst])
  /\ IF knownEpoch[src] = knownEpoch[dst] THEN
        nodeRole[dst] = "follower" /\ Len(log[src]) > Len(log[dst])
     ELSE
        log[dst] /= log[src] \/ knownEpoch[dst] < knownEpoch[src]
  /\ log' = [log EXCEPT ![dst] = log[src]]
  /\ knownEpoch' = [knownEpoch EXCEPT ![dst] = IF knownEpoch[src] > knownEpoch[dst] THEN knownEpoch[src] ELSE knownEpoch[dst]]
  /\ nodeRole' = [nodeRole EXCEPT ![dst] = IF knownEpoch[src] > knownEpoch[dst] THEN "follower" ELSE nodeRole[dst]]
  /\ UNCHANGED <<epoch, leader, leaseValid, crashed, partitioned, clientState, clientLeader, clientEpoch, clientExpected, ackedHistory>>

\* Leader acknowledges client c with 200 OK once durability quorum is met.
AckWrite(c) ==
  /\ clientState[c] = "in_flight"
  /\ LET n == clientLeader[c]
     IN /\ ~crashed[n]
        /\ nodeRole[n] = "leader"
        /\ knownEpoch[n] = clientEpoch[c]
        /\ CheckLeaseOnCommit => leaseValid[n]
        /\ LogHasEntry(log[n], c, clientEpoch[c])
        /\ RequireQuorum =>
             Cardinality({m \in Nodes : LogHasEntry(log[m], c, clientEpoch[c])}) >= 2
  /\ clientState' = [clientState EXCEPT ![c] = "acked"]
  /\ ackedHistory' = Append(ackedHistory, [client |-> c, expected |-> clientExpected[c]])
  /\ UNCHANGED <<epoch, leader, leaseValid, crashed, partitioned, knownEpoch, nodeRole,
                 log, clientLeader, clientEpoch, clientExpected>>

\* A leader's lease expires.
ExpireLease(n) ==
  /\ leaseValid[n]
  /\ leaseValid' = [leaseValid EXCEPT ![n] = FALSE]
  /\ UNCHANGED <<epoch, leader, crashed, partitioned, knownEpoch, nodeRole, log,
                 clientState, clientLeader, clientEpoch, clientExpected, ackedHistory>>

\* Control plane promotes a new leader from a surviving majority of >= 2 nodes
\* with the most up-to-date synced log, incrementing the epoch.
Failover(newLeader) ==
  /\ epoch < MaxEpoch
  /\ WaitLeaseExpiryOnFailover => (\A n \in Nodes : ~leaseValid[n])
  /\ LET quorum == {n \in Nodes : ~crashed[n] /\ n \notin partitioned}
     IN /\ Cardinality(quorum) >= 2
        /\ newLeader \in quorum
        /\ newLeader /= leader
        /\ \A m \in quorum : LogAtLeastAsUpToDate(log[newLeader], log[m])
  /\ epoch' = epoch + 1
  /\ leader' = newLeader
  /\ leaseValid' = [leaseValid EXCEPT ![newLeader] = TRUE]
  /\ knownEpoch' = [knownEpoch EXCEPT ![newLeader] = epoch + 1]
  /\ nodeRole' = [nodeRole EXCEPT ![newLeader] = "leader"]
  /\ UNCHANGED <<crashed, partitioned, log, clientState, clientLeader, clientEpoch, clientExpected, ackedHistory>>

\* Single-node crash (up to MaxCrashes).
CrashNode(n) ==
  /\ ~crashed[n]
  /\ Cardinality({x \in Nodes : crashed[x]}) < MaxCrashes
  /\ crashed' = [crashed EXCEPT ![n] = TRUE]
  /\ UNCHANGED <<epoch, leader, leaseValid, partitioned, knownEpoch, nodeRole, log,
                 clientState, clientLeader, clientEpoch, clientExpected, ackedHistory>>

\* Network partition isolates a single live node from the remaining majority.
PartitionNode(n) ==
  /\ partitioned = {}
  /\ ~crashed[n]
  /\ partitioned' = {n}
  /\ UNCHANGED <<epoch, leader, leaseValid, crashed, knownEpoch, nodeRole, log,
                 clientState, clientLeader, clientEpoch, clientExpected, ackedHistory>>

\* Network partition heals.
HealPartition ==
  /\ partitioned /= {}
  /\ partitioned' = {}
  /\ UNCHANGED <<epoch, leader, leaseValid, crashed, knownEpoch, nodeRole, log,
                 clientState, clientLeader, clientEpoch, clientExpected, ackedHistory>>

Next ==
  \/ \E c \in Clients, n \in Nodes, exp \in (Clients \cup {"none"}) : AcceptWrite(c, n, exp)
  \/ \E src, dst \in Nodes : Replicate(src, dst)
  \/ \E c \in Clients : AckWrite(c)
  \/ \E n \in Nodes : ExpireLease(n)
  \/ \E n \in Nodes : Failover(n)
  \/ \E n \in Nodes : CrashNode(n)
  \/ \E n \in Nodes : PartitionNode(n)
  \/ HealPartition

Spec == Init /\ [][Next]_vars

\* ---------------------------------------------------------------------------
\* Safety invariants
\* ---------------------------------------------------------------------------

\* Lease safety: at most one node holds an unexpired leader lease at any instant.
AtMostOneActiveLeader ==
  Cardinality({n \in Nodes : leaseValid[n]}) <= 1

\* 3-replica quorum durability: every acknowledged write survives any single-node
\* crash and is present on every active leader after failover.
AckedWriteDurableAcrossFailover ==
  \A c \in Clients :
    clientState[c] = "acked" =>
      /\ \E n \in Nodes : ~crashed[n] /\ LogHasClient(log[n], c)
      /\ (~crashed[leader] /\ leaseValid[leader]) => LogHasClient(log[leader], c)

\* Linearizable conditional writes (If-None-Match: * and If-Match) across failover
\* and network partitions.
PrevVersion(hist, k) ==
  IF k = 1 THEN "none" ELSE hist[k - 1].client

CasLinearizable ==
  /\ \A k \in 1..Len(ackedHistory) :
       LET entry == ackedHistory[k]
       IN /\ (entry.client \in InmClients) => (PrevVersion(ackedHistory, k) = "none")
          /\ (entry.client \in IfMatchClients) => (entry.expected = PrevVersion(ackedHistory, k))
  /\ (~crashed[leader] /\ leaseValid[leader]) =>
       \A i, j \in 1..Len(ackedHistory) :
         i < j =>
           \E p, q \in 1..Len(log[leader]) :
             p < q /\ log[leader][p].client = ackedHistory[i].client
                   /\ log[leader][q].client = ackedHistory[j].client

\* At most one If-None-Match: * write to the same key can ever succeed.
IfNoneMatchAtMostOnce ==
  Cardinality({c \in InmClients : clientState[c] = "acked"}) <= 1

================================================================================
