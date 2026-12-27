------------------------------- MODULE clearance -------------------------------
(*
 * What a new leader must know before its primary opens.
 *
 * Raft keeps an older leader from committing: a node that heard of a later term
 * refuses it. PostgreSQL knows no terms. Its walreceivers go on streaming, and
 * go on confirming commits, whoever Raft elected. So before a leader opens, a
 * majority has to settle under it: each confirms nothing to an older leader any
 * more, and says where its WAL ends. The leader opens only if it has all of it.
 *
 * === THE ARGUMENT ===
 *
 * An acknowledged write is on a majority. A majority that settled shares a node
 * with it, at any cluster size. That node held the write when it settled, for
 * afterwards it confirms nothing, so the write is in the WAL it named, and in
 * the WAL of a leader that has all of that. No clock is in the argument.
 *
 * An election weighs no WAL: Elect takes any node. A leader that lacks some
 * hands over to a voter with more, which is another Elect here. Each hand over
 * that is won goes to more WAL, and settled WAL does not grow, so it ends; that is a
 * property test beside the code, `a_hand_over_always_goes_up`.
 *
 * === MAPPING TO IMPLEMENTATION ===
 *
 *   Settle           -> governor/reconciler/follow.rs: leave_older_leaders(),
 *                       then governor/reconciler/clearance.rs: settle()
 *   settled          -> governor/settlement.rs: Settled
 *   Clear            -> governor/settlement.rs: judge(), covers()
 *   Attach           -> governor/reconciler/clearance.rs: may_attach()
 *   closed           -> crates/pgbattery-supervisor/src/process/settle.rs: NO_STANDBY
 *   Promoted         -> governor/reconciler/follow.rs: hold_to_claimed_timeline()
 *
 * SIMPLIFICATIONS:
 *
 * 1. Every write waits for a majority. The writes async acknowledges without
 *    one are promised to nobody, and neither the mode nor the log that records
 *    it is in the rule.
 * 2. A primary may write whether it is fenced or not. Fencing is
 *    lease_fencing.tla's, and a commit may still be waiting when it closes.
 * 3. The settled position is read as the node settles, after the act.
 * 4. A standby confirms only what it holds. PostgreSQL's confirms a position,
 *    on whatever timeline it got there, so no standby may be counted whose WAL
 *    runs past the fork of the primary it streams from.
 * 5. No node loses its WAL. One that is cloned keeps its directory until the
 *    clone beside it is whole (process/clone.rs), and that is of a cleared
 *    leader, which has every acknowledged write. One that a backup is restored
 *    over has it on record first how far its WAL went (process/given_up.rs),
 *    settles on that for as long as it confirms nothing, and so says what it
 *    would say here. That nobody may have the WAL it names costs V1, not W1.
 *    The binary also clears
 *    a leader that no voter's directory holds more than, short of a majority,
 *    and an operator may let go of a lost voter. The model has neither:
 *    settlement.rs gives the argument, and the simulation runs both.
 * 6. A write waits for a majority. In an even cluster the binary waits for one
 *    node less, which still meets every majority (required_sync_standbys).
 *)

EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    Nodes,              \* 1..n; node 1 leads first
    MaxTerm,            \* Elections after the first leader's
    MaxWrites,
    \* Modeled defect switches, each TRUE in the binary.
    Detaches,           \* A standby leaves an older leader before it settles
    Closes,             \* So does an older primary stop confirming commits
    AttachesToCleared,  \* A node attaches to no leader that is not cleared
    Asks,               \* A leader opens only once a majority settled
    OwnTimeline         \* A primary confirms commits of its own timeline only

VARIABLES
    term, leader,
    wal,        \* wal[n]: a sequence of <<timeline, write>>, 0 for a promotion
    upstream,   \* upstream[n]: whom a standby streams from, 0 for nobody
    primary,    \* primary[n]: it is out of recovery
    closed,     \* closed[n]: a primary that confirms no commit
    settled,    \* settled[n]: the newest term it settled in
    acked,      \* Writes a client was told are committed
    written,    \* How many there are
    opened,     \* This term's leader was cleared
    newest      \* The newest timeline any promotion began

vars == <<term, leader, wal, upstream, primary, closed, settled, acked, written, opened, newest>>

IsMajority(S) == 2 * Cardinality(S) > Cardinality(Nodes)

Last(s) == s[Len(s)]
Timeline(n) == Last(wal[n])[1]
IsPrefix(s, t) == Len(s) <= Len(t) /\ s = SubSeq(t, 1, Len(s))
Writes(s) == {s[k][2] : k \in 1..Len(s)} \ {0}

\* Node a has all the WAL of node b: timeline first, then position.
Covers(a, b) ==
    \/ Timeline(a) > Timeline(b)
    \/ Timeline(a) = Timeline(b) /\ Len(wal[a]) >= Len(wal[b])

TypeOK ==
    /\ term \in 0..MaxTerm /\ leader \in Nodes
    /\ \A n \in Nodes : wal[n] \in Seq((1..(MaxTerm + 1)) \X (0..MaxWrites)) /\ Len(wal[n]) >= 1
    /\ upstream \in [Nodes -> {0} \cup Nodes]
    /\ primary \in [Nodes -> BOOLEAN]
    /\ closed \in [Nodes -> BOOLEAN]
    /\ settled \in [Nodes -> 0..MaxTerm]
    /\ acked \subseteq 1..MaxWrites
    /\ written \in 0..MaxWrites
    /\ opened \in BOOLEAN
    /\ newest \in 1..(MaxTerm + 1)

Init ==
    /\ term = 0 /\ leader = 1
    /\ wal = [n \in Nodes |-> <<<<1, 0>>>>]
    /\ upstream = [n \in Nodes |-> IF n = 1 THEN 0 ELSE 1]
    /\ primary = [n \in Nodes |-> n = 1]
    /\ closed = [n \in Nodes |-> FALSE]
    /\ settled = [n \in Nodes |-> 0]
    /\ acked = {}
    /\ written = 0
    /\ opened = TRUE
    /\ newest = 1

\* Any primary, a deposed one that has yet to hear of it too.
Write(n) ==
    /\ primary[n] /\ written < MaxWrites
    /\ written' = written + 1
    /\ wal' = [wal EXCEPT ![n] = Append(@, <<Timeline(n), written + 1>>)]
    /\ UNCHANGED <<term, leader, upstream, primary, closed, settled, acked, opened, newest>>

\* One record at a time, from a primary whose history this node is on.
Stream(n) ==
    LET from == upstream[n] IN
    /\ ~primary[n] /\ from /= 0 /\ primary[from]
    /\ Len(wal[n]) < Len(wal[from]) /\ IsPrefix(wal[n], wal[from])
    /\ wal' = [wal EXCEPT ![n] = SubSeq(wal[from], 1, Len(@) + 1)]
    /\ UNCHANGED <<term, leader, upstream, primary, closed, settled, acked, written, opened, newest>>

(*
 * A primary tells its client that record k is committed. A standby's word
 * outlives its connection: it is counted for as long as the primary counts
 * standbys at all.
 *
 * Only for a commit of its own timeline. No session outlives a promotion, so
 * nobody waits for an older one. Without that a write is counted that a later
 * timeline elsewhere already replaced, as in Raft a leader must not count
 * replicas of an entry from an earlier term.
 *)
Acknowledge(n, k) ==
    /\ primary[n] /\ ~closed[n]
    /\ k \in 1..Len(wal[n]) /\ wal[n][k][2] /= 0
    /\ OwnTimeline => wal[n][k][1] = Timeline(n)
    /\ IsMajority({m \in Nodes : IsPrefix(SubSeq(wal[n], 1, k), wal[m])})
    /\ acked' = acked \cup {wal[n][k][2]}
    /\ UNCHANGED <<term, leader, wal, upstream, primary, closed, settled, written, opened, newest>>

\* Raft elects anybody, at any time, whatever WAL it has.
Elect(n) ==
    /\ term < MaxTerm /\ n /= leader
    /\ term' = term + 1 /\ leader' = n /\ opened' = FALSE
    /\ UNCHANGED <<wal, upstream, primary, closed, settled, acked, written, newest>>

Settle(n) ==
    /\ n /= leader /\ settled[n] < term
    /\ upstream' = IF Detaches /\ ~primary[n] /\ upstream[n] /= leader
                   THEN [upstream EXCEPT ![n] = 0] ELSE upstream
    /\ closed' = IF Closes /\ primary[n] THEN [closed EXCEPT ![n] = TRUE] ELSE closed
    /\ settled' = [settled EXCEPT ![n] = term]
    /\ UNCHANGED <<term, leader, wal, primary, acked, written, opened, newest>>

\* On the newest timeline already it goes on; from any other it promotes.
Clear ==
    LET promotes == ~primary[leader] \/ Timeline(leader) /= newest IN
    /\ ~opened
    /\ Asks => IsMajority({leader} \cup
                          {n \in Nodes \ {leader} : settled[n] = term /\ Covers(leader, n)})
    /\ opened' = TRUE
    /\ newest' = IF promotes THEN newest + 1 ELSE newest
    /\ wal' = IF promotes THEN [wal EXCEPT ![leader] = Append(@, <<newest + 1, 0>>)] ELSE wal
    /\ primary' = [primary EXCEPT ![leader] = TRUE]
    /\ closed' = [closed EXCEPT ![leader] = FALSE]
    /\ upstream' = [upstream EXCEPT ![leader] = 0]
    /\ UNCHANGED <<term, leader, settled, acked, written>>

\* The longest history two nodes share, which is where a rewind goes back to.
Shared(s, t) ==
    LET same == {k \in 0..Len(s) : k <= Len(t) /\ SubSeq(s, 1, k) = SubSeq(t, 1, k)}
    IN SubSeq(s, 1, CHOOSE k \in same : \A j \in same : j <= k)

\* A node follows the leader, and discards what the leader does not have.
Attach(n) ==
    /\ n /= leader /\ primary[leader] /\ upstream[n] /= leader
    /\ AttachesToCleared => opened
    /\ wal' = [wal EXCEPT ![n] = Shared(@, wal[leader])]
    /\ upstream' = [upstream EXCEPT ![n] = leader]
    /\ primary' = [primary EXCEPT ![n] = FALSE]
    /\ UNCHANGED <<term, leader, closed, settled, acked, written, opened, newest>>

Next ==
    \/ \E n \in Nodes :
        Write(n) \/ Stream(n) \/ Elect(n) \/ Settle(n) \/ Attach(n)
    \/ \E n \in Nodes : \E k \in 1..Len(wal[n]) : Acknowledge(n, k)
    \/ Clear
    \/ UNCHANGED vars

Spec == Init /\ [][Next]_vars

\* L3 and W1: the open leader holds every write a client was told is committed.
AckedSurvives == opened => acked \subseteq Writes(wal[leader])

=============================================================================
