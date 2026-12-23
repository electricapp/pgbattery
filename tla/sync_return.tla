------------------------------- MODULE sync_return -------------------------------
(*
 * Who may say that async is in force when a vote is asked for.
 *
 * Under a committed async fallback a candidate may lack some acknowledged WAL.
 * The leader ends that by committing the return to sync, and from then on
 * acknowledges only what its sync standbys hold. A node applies the return when
 * it hears that it is committed, so for a while one can hold writes acknowledged
 * under sync and still read async in its own state.
 *
 * One failover: a leader writes, streams, switches mode and dies, and one of
 * the survivors takes over.
 *
 * === THE ARGUMENT ===
 *
 * A committed entry is on a majority. A winner has the votes of a majority,
 * each from a node whose log its own is no shorter than. Two majorities share a
 * node, whatever their size, so the winner holds every committed entry:
 * WinnerHoldsCommitted. It need not have applied them, and a dead leader may
 * have told nobody that they are committed, so the candidate reads the rest of
 * its log too. If a return to sync is in either part it may lack nothing.
 *
 * Every write acknowledged under sync is on the leader and SyncStandbys others,
 * which is again a majority, so one of the winner's voters holds it and grants
 * only a candidate that does: AckedSurvives.
 *
 * === MAPPING TO IMPLEMENTATION ===
 *
 *   wal[n]           -> governor/network.rs: LocalWal::read()
 *   log, has         -> the Raft log, and how much of it each node holds
 *   applied[n]       -> state_machine.rs: ClusterState::applied_index
 *   MayLack          -> state_machine.rs: candidate_may_lack_bytes()
 *   Grants           -> governor/network.rs: vote_lsn_gate(), beside Raft's own
 *                       up-to-date rule
 *   SyncStandbys     -> governor/reconciler/replication.rs: required_sync_standbys()
 *
 * SIMPLIFICATIONS:
 *
 * 1. One term's log. Every node holds a prefix of the leader's, so the longest
 *    is the most up to date.
 * 2. One timeline. Between two the gate allows no slack, and no promotion
 *    happens before the election this checks.
 * 3. A follower streams WAL and Raft entries independently, each in order:
 *    they travel on connections of their own.
 *
 * NOT CLAIMED: that a survivor can always win. One may hold the longer Raft log
 * and the other more WAL, and then neither may lead until another node returns.
 * That is so under sync whatever the gate does; the slack is what keeps async
 * out of it in most cases.
 *)

EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    Nodes,              \* 1..n; node 1 leads
    MaxWal,             \* Most writes the leader makes
    MaxLog,             \* Most log entries, the first included
    Slack,              \* Writes a candidate may lack while async is in force
    CandidateVouches    \* Modeled defect switch; see MayLack

Leader == 1
Followers == Nodes \ {Leader}
SyncStandbys == Cardinality(Followers) \div 2

IsMajority(S) == 2 * Cardinality(S) > Cardinality(Nodes)

ASSUME Leader \in Nodes /\ Cardinality(Nodes) >= 3

VARIABLES
    log,        \* The leader's log: "async", "sync", or "other" than the mode
    has,        \* has[n]: how many entries of it node n holds
    applied,    \* applied[n]: how many of those it has applied
    wal,        \* wal[n]: how many writes node n holds
    acked,      \* Writes no failover may lose; see Acknowledge
    up,         \* The leader is alive
    elected     \* The survivor that took over, 0 before

vars == <<log, has, applied, wal, acked, up, elected>>

TypeOK ==
    /\ log \in Seq({"async", "sync", "other"}) /\ Len(log) \in 1..MaxLog
    /\ has \in [Nodes -> 1..MaxLog]
    /\ applied \in [Nodes -> 1..MaxLog]
    /\ \A n \in Nodes : applied[n] <= has[n] /\ has[n] <= Len(log)
    /\ wal \in [Nodes -> 0..MaxWal]
    /\ acked \in 0..MaxWal
    /\ up \in BOOLEAN
    /\ elected \in {0} \cup Followers

\* Entry k is committed when `holds` says how much of the log each node has.
OnMajority(holds, k) == IsMajority({n \in Nodes : holds[n] >= k})

\* The last committed entry. The first is everywhere from the start.
CommittedEnd(holds) ==
    CHOOSE k \in 1..Len(log) :
        /\ OnMajority(holds, k)
        /\ \A j \in 1..Len(log) : OnMajority(holds, j) => j <= k

\* The mode the first k entries leave in force. The first entry sets one.
ModeAt(k) ==
    LET last == CHOOSE j \in 1..k :
                    /\ log[j] /= "other"
                    /\ \A i \in (j + 1)..k : log[i] = "other"
    IN log[last]

Mode(n) == ModeAt(applied[n])

(*
 * What candidate c may lack of voter v's WAL.
 *
 * The candidate vouches: it has applied async, and nothing in the rest of its
 * log returns to sync.
 *
 * `CandidateVouches = FALSE` asks the voter instead, which is the defect: its
 * log may lag the return whose first writes it holds.
 *)
MayLack(c, v) ==
    IF CandidateVouches
    THEN IF /\ Mode(c) = "async"
            /\ \A k \in (applied[c] + 1)..has[c] : log[k] /= "sync"
         THEN Slack ELSE 0
    ELSE IF Mode(v) = "async" THEN Slack ELSE 0

Init ==
    /\ log = <<"async">>
    /\ has = [n \in Nodes |-> 1]
    /\ applied = [n \in Nodes |-> 1]
    /\ wal = [n \in Nodes |-> 0]
    /\ acked = 0
    /\ up = TRUE
    /\ elected = 0

Write ==
    /\ up /\ wal[Leader] < MaxWal
    /\ wal' = [wal EXCEPT ![Leader] = @ + 1]
    /\ UNCHANGED <<log, has, applied, acked, up, elected>>

StreamWal(n) ==
    /\ up /\ wal[n] < wal[Leader]
    /\ wal' = [wal EXCEPT ![n] = @ + 1]
    /\ UNCHANGED <<log, has, applied, acked, up, elected>>

\* The reconciler proposes the mode it wants while its applied state has the
\* other, so it may propose one twice. Other entries come at any time.
Propose(entry) ==
    /\ up /\ Len(log) < MaxLog
    /\ entry /= Mode(Leader)
    /\ log' = Append(log, entry)
    /\ has' = [has EXCEPT ![Leader] = @ + 1]
    /\ UNCHANGED <<applied, wal, acked, up, elected>>

\* An entry that commits async excuses the loss of what came before it.
ReplicateEntry(n) ==
    /\ up /\ has[n] < has[Leader]
    /\ LET grown == [has EXCEPT ![n] = @ + 1]
           newly == (CommittedEnd(has) + 1)..CommittedEnd(grown)
       IN /\ has' = grown
          /\ acked' = IF \E k \in newly : log[k] = "async" THEN 0 ELSE acked
    /\ UNCHANGED <<log, applied, wal, up, elected>>

\* A follower learns what is committed from the leader.
Apply(n) ==
    /\ up /\ applied[n] < has[n]
    /\ applied[n] < CommittedEnd(has)
    /\ applied' = [applied EXCEPT ![n] = @ + 1]
    /\ UNCHANGED <<log, has, wal, acked, up, elected>>

(*
 * The leader answers its clients under sync: enough standbys hold the write.
 * Counted only while the committed mode is sync. What it acknowledges between
 * installing the sync list and committing the return is still covered by the
 * bound async publishes (docs/CONTRACTS.md, W1).
 *)
Acknowledge(w) ==
    /\ up /\ Mode(Leader) = "sync" /\ ModeAt(CommittedEnd(has)) = "sync"
    /\ acked < w /\ w <= wal[Leader]
    /\ Cardinality({n \in Followers : wal[n] >= w}) >= SyncStandbys
    /\ acked' = w
    /\ UNCHANGED <<log, has, applied, wal, up, elected>>

LeaderDies ==
    /\ up
    /\ up' = FALSE
    /\ UNCHANGED <<log, has, applied, wal, acked, elected>>

\* Raft's up-to-date rule and the WAL gate.
Grants(v, c) ==
    /\ has[c] >= has[v]
    /\ wal[c] + MayLack(c, v) >= wal[v]

Elect(c) ==
    /\ ~up /\ elected = 0
    /\ \E voters \in SUBSET Followers :
        /\ c \in voters /\ IsMajority(voters)
        /\ \A v \in voters \ {c} : Grants(v, c)
    /\ elected' = c
    /\ UNCHANGED <<log, has, applied, wal, acked, up>>

\* Decided, or nobody may lead: not a deadlock of the model.
Done ==
    /\ ~up
    /\ UNCHANGED vars

Next ==
    \/ Write
    \/ \E entry \in {"async", "sync", "other"} : Propose(entry)
    \/ \E w \in 1..MaxWal : Acknowledge(w)
    \/ LeaderDies
    \/ Done
    \/ \E n \in Followers : StreamWal(n) \/ ReplicateEntry(n) \/ Elect(n)
    \/ \E n \in Nodes : Apply(n)

Spec == Init /\ [][Next]_vars

\* Raft's leader completeness, for the entries the mode is read from.
WinnerHoldsCommitted == elected /= 0 => has[elected] >= CommittedEnd(has)

\* L3: whoever takes over holds every write acknowledged under sync.
AckedSurvives == elected /= 0 => wal[elected] >= acked

=============================================================================
