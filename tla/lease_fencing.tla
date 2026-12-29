-------------------------------- MODULE lease_fencing --------------------------------
(*
 * TLA+ Specification for Lease-Based Split-Brain Prevention
 *
 * Machine-checked: `make -C tla check` (CI: .github/workflows/tla.yml).
 * The counterexample this spec exists to produce is checked too, by
 * `make -C tla check-lease_fencing-counterexample`.
 *
 * === WHY THIS MODELS LEADERSHIP TRANSFER ===
 *
 * Split-brain is only expressible if two nodes can believe they lead at once.
 * A model with a single, write-once leader makes `AtMostOneWriteAuthority` hold
 * VACUOUSLY — the dangerous state (a deposed leader still holding a stale lease
 * while a new leader is elected) is unreachable. So this spec models leadership
 * TRANSFER across terms: a stale (deposed) leader and a freshly-elected leader
 * coexist in the state space, and only the hold-down plus lease anchoring keep
 * their write windows apart.
 *
 * === QUORUM IS A SET OF NODES, NOT A COUNTER ===
 *
 * Elections and heartbeat acks both name the majority `Q` that participated,
 * and a node's term is what decides whether it can be in one. That makes the
 * regime of RW-1 — a deposed leader holding a quorum that excludes the election
 * winner — a reachable state rather than an assumption, and makes quorum
 * intersection a DERIVED property: after `WinElection(N, Q)` every node in `Q`
 * sits at N's term, so any majority the old leader could still ack contains one
 * of them and is refused. Election safety (one leader per term) falls out the
 * same way, from voters granting only strictly-higher terms.
 *
 * The old leader is left running and unaware. It is not in the winner's quorum,
 * nothing tells it the term moved, and it keeps acking whatever majority it can
 * still reach until the winner's votes land. That window is the whole subject
 * of this spec.
 *
 * === RELATIVE TIME (no global clock — this is what keeps TLC tractable) ===
 *
 * Modeling an absolute clock plus absolute timestamps makes the state space
 * explode: the clock grows without bound and every timestamp variable multiplies
 * it. Instead, time is RELATIVE — each node tracks bounded countdowns/ages that
 * a single global `Tick` advances, each capped by a small constant:
 *   quorumAckAge[n]      0..QuorumTimeout  ticks since n's last quorum ack (capped)
 *   leaseRemaining[n]    0..LeaseDuration  lease time left (0 = expired)
 *   holdDownRemaining[n] 0..HoldDown       hold-down left of n's lease (0 = over)
 *
 * How long a candidacy has run is counted nowhere: its votes may take any time.
 * Every variable is bounded, so the reachable state space is small and finite
 * regardless of how long a scenario runs.
 *
 * === THE THREE MECHANISMS THIS SPEC MODELS ===
 *
 *   1. Lease anchored at the last quorum ack.
 *      CODE: governor/lease.rs renew(): expires_at = quorum_acked_at + duration.
 *      Here: RenewLease sets leaseRemaining = LeaseDuration - quorumAckAge, so a
 *      leader whose last ack is already stale gets LESS than a full duration — its
 *      authority still ends LeaseDuration after the real ack, not after `now`.
 *
 *   2. Quorum-loss self-fence.
 *      CODE: governor/raft.rs has_quorum := quorum_ack_age < QUORUM_TIMEOUT_MS,
 *      feeding LeaseState::update_from_raft.
 *      Here: LeaseIsValid conjoins BelievesHasQuorum. Since QuorumTimeout <
 *      LeaseDuration this is the tighter of the two bounds, and it is the one
 *      that actually ends a deposed leader's authority.
 *
 *   3. Hold-down: a leader's lease is not valid before it has led its term for
 *      HoldDown.
 *      CODE: governor/lease.rs leads_since(), hold_down_left(); docs/STATE_MACHINE.md §2.
 *      Here: WinElection sets holdDownRemaining = HoldDown, and LeaseIsValid asks
 *      for holdDownRemaining = 0.
 *
 * === WHY IT RUNS FROM THE WIN (mechanism 3, in full) ===
 *
 * The bound a hold-down needs is "when could an earlier leader last have been
 * acked by a quorum", and that is before the win: a majority has voted by then,
 * every majority has one of those voters, and a voter acks no leader it has voted
 * past. So whatever an earlier leader's lease runs from is older than the win,
 * and the lease ends within LeaseDuration of it, HOWEVER LONG THE VOTES TOOK.
 *
 * The code stamps the first moment at which the winner sees itself lead, which
 * is the win or later. Later is safe, so the model takes the win.
 *
 * Counted from any moment before the win, such as the start of the candidacy, the
 * hold-down can be over as the last vote arrives, while the leader before was
 * acked by that very voter a moment ago. No bound on message delay rescues that,
 * since nothing enforces one. `lease_fencing.inv-hold-down-from-campaign.cfg`
 * makes TLC produce it.
 *
 * One hold-down per term is enough. A lease that lapses and comes back without an
 * election is acked by a majority again, none of which has voted past its term, so
 * no later leader has been elected by the time that ack was asked for; and the
 * earlier ones are still those that the first hold-down waited out.
 *
 * === MODELING NOTE 1: the hold-down is part of the lease ===
 *
 * A gate on promoting or on opening writes would miss a primary that is open
 * already: a leader deposed and elected again over one that its fence had yet to
 * close. So a lease in its hold-down is no valid lease, whatever PostgreSQL does,
 * and the Fence closes what it finds open. AtMostOneLease says so without a word
 * of PostgreSQL; AtMostOneWriteAuthority follows from it.
 *
 * === MODELING NOTE 2: what a voter learns, it learns at once ===
 *
 * A node that hears a higher term adopts it, stops believing it leads, drops its
 * lease and goes read-only in the same step. The implementation does all four
 * from one metrics handler in that documented order, but PostgreSQL's read-only
 * GUC lands a moment later, so the model is optimistic by that moment. It is not
 * optimistic where it matters, for two reasons. The dangerous expiries are the
 * ones nobody drives — a lease timing out, a quorum ack ageing past
 * QuorumTimeout — and those still leave PG writable until the separate `Fence`
 * action fires. And the deposed leader OUTSIDE the winner's quorum hears nothing
 * at all until it happens to (StepDown), which is the node the whole safety
 * argument turns on.
 *
 * Sessions already open outlast that step while a follower has been promised
 * reads: never past QuorumTimeout after the last quorum ack, where the Fence of
 * a leader that heard nothing would end them too. See read_lease.tla,
 * NoPromiseOutlivesTheHoldDown.
 *
 * === MODELING NOTE 3: what is still abstracted ===
 *
 * The Raft log is not modeled, so nothing here says the winner's data is
 * current — that is clearance.tla's subject. Message loss is modeled only as a
 * candidacy that is given up (AbandonCampaign), not per-message. All votes land
 * at the win. One that lands sooner takes its voter from the old leader sooner,
 * so that is the hardest case.
 *
 * A term here is what openraft calls a leader id, a term and a node: it lets two
 * nodes lead one term, the higher id after the lower. Voters order them all the
 * same way, which is all that is used of a term here.
 *
 * Authors: pgbattery team   Date: 2026
 *)

EXTENDS Naturals, FiniteSets, TLC

CONSTANTS
    Nodes,            \* e.g. {1, 2, 3}
    LeaseDuration,    \* DEFAULT_LEASE_DURATION, in ticks
    QuorumTimeout,    \* QUORUM_TIMEOUT_MS, in ticks; must be < LeaseDuration
    HoldDown,         \* hold-down of a new leader's lease, in ticks; == LeaseDuration in the code
    MaxTerm,          \* bound on elections (state-space bound)
    HoldDownFromWin   \* models leads_since; FALSE, from the campaign, is the defect

\* Key timing relationships the implementation depends on. The second is what the
\* argument needs: no lease of an earlier leader outlives the winner's hold-down.
ASSUME QuorumTimeout < LeaseDuration
ASSUME HoldDown >= LeaseDuration

VARIABLES
    nodeTerm,           \* nodeTerm[n]: the term n is in (0 = never in one)
    believesLeader,     \* believesLeader[n]: n's own RaftMetrics say n leads
    campaigning,        \* campaigning[n]: n has an outstanding candidacy
    bootstrapped,       \* the cluster has been initialized (Raft::initialize)
    quorumAckAge,       \* quorumAckAge[n]: ticks since n's last majority ack (capped)
    leaseRemaining,     \* leaseRemaining[n]: lease ticks left (0 = expired)
    holdDownRemaining,  \* holdDownRemaining[n]: hold-down ticks left (0 = over)
    leaseIsLeader,      \* leaseIsLeader[n]: lease state thinks n is leader
    pgWritable          \* pgWritable[n]: PostgreSQL on n accepts writes

vars == <<nodeTerm, believesLeader, campaigning, bootstrapped,
          quorumAckAge, leaseRemaining, holdDownRemaining,
          leaseIsLeader, pgWritable>>

Dec(x) == IF x > 0 THEN x - 1 ELSE 0

Majorities == {Q \in SUBSET Nodes : Cardinality(Q) * 2 > Cardinality(Nodes)}

\* CODE: governor/raft.rs — has_quorum := quorum_ack_age < QUORUM_TIMEOUT_MS
BelievesHasQuorum(n) == quorumAckAge[n] < QuorumTimeout

\* CODE: governor/lease.rs hold_down_left().
HoldDownSatisfied(n) == holdDownRemaining[n] = 0

\* Lease validity. CODE: governor/lease.rs is_valid() plus the quorum-loss
\* immediate-expiry branch (modeled as the BelievesHasQuorum conjunct).
LeaseIsValid(n) ==
    /\ leaseIsLeader[n]
    /\ leaseRemaining[n] > 0
    /\ BelievesHasQuorum(n)
    /\ HoldDownSatisfied(n)

\* A node may serve writes only with a valid lease AND a writable PG.
HasWriteAuthority(n) == LeaseIsValid(n) /\ pgWritable[n]

TypeOK ==
    /\ nodeTerm \in [Nodes -> 0..MaxTerm]
    /\ believesLeader \in [Nodes -> BOOLEAN]
    /\ campaigning \in [Nodes -> BOOLEAN]
    /\ bootstrapped \in BOOLEAN
    /\ quorumAckAge \in [Nodes -> 0..QuorumTimeout]
    /\ leaseRemaining \in [Nodes -> 0..LeaseDuration]
    /\ holdDownRemaining \in [Nodes -> 0..HoldDown]
    /\ leaseIsLeader \in [Nodes -> BOOLEAN]
    /\ pgWritable \in [Nodes -> BOOLEAN]

Init ==
    /\ nodeTerm = [n \in Nodes |-> 0]
    /\ believesLeader = [n \in Nodes |-> FALSE]
    /\ campaigning = [n \in Nodes |-> FALSE]
    /\ bootstrapped = FALSE
    /\ quorumAckAge = [n \in Nodes |-> QuorumTimeout]   \* no acks yet => no quorum
    /\ leaseRemaining = [n \in Nodes |-> 0]
    /\ holdDownRemaining = [n \in Nodes |-> 0]
    /\ leaseIsLeader = [n \in Nodes |-> FALSE]
    /\ pgWritable = [n \in Nodes |-> FALSE]

\* ============================================================================
\* ACTIONS
\* ============================================================================

(* One global tick of logical time: ages advance, countdowns count down. Always
 * enabled (so the model never deadlocks); a tick that changes nothing is an
 * inert self-loop TLC simply does not re-expand. *)
Tick ==
    /\ quorumAckAge'      = [n \in Nodes |-> IF quorumAckAge[n] < QuorumTimeout
                                             THEN quorumAckAge[n] + 1 ELSE QuorumTimeout]
    /\ leaseRemaining'    = [n \in Nodes |-> Dec(leaseRemaining[n])]
    /\ holdDownRemaining' = [n \in Nodes |-> Dec(holdDownRemaining[n])]
    /\ UNCHANGED <<nodeTerm, believesLeader, campaigning, bootstrapped,
                   leaseIsLeader, pgWritable>>

(* Cluster creation: `Raft::initialize`, not an election. The founder holds down
 * as any leader does, though there is nobody to wait out. CODE: app.rs bootstrap
 * path. *)
Bootstrap(n, Q) ==
    /\ ~bootstrapped
    /\ Q \in Majorities
    /\ n \in Q
    /\ \A m \in Q : nodeTerm[m] = 0
    /\ bootstrapped' = TRUE
    /\ nodeTerm' = [m \in Nodes |-> IF m \in Q THEN 1 ELSE nodeTerm[m]]
    /\ believesLeader' = [believesLeader EXCEPT ![n] = TRUE]
    /\ quorumAckAge' = [quorumAckAge EXCEPT ![n] = 0]
    /\ holdDownRemaining' = [holdDownRemaining EXCEPT ![n] = HoldDown]
    /\ UNCHANGED <<campaigning, leaseRemaining, leaseIsLeader, pgWritable>>

(* n campaigns: it bumps its term and solicits votes.
 * Pre-vote only withholds campaigns this action allows. *)
StartCampaign(n) ==
    /\ bootstrapped
    /\ ~believesLeader[n]
    /\ ~campaigning[n]
    /\ nodeTerm[n] < MaxTerm
    /\ nodeTerm' = [nodeTerm EXCEPT ![n] = nodeTerm[n] + 1]
    /\ campaigning' = [campaigning EXCEPT ![n] = TRUE]
    /\ holdDownRemaining' = [holdDownRemaining EXCEPT ![n] =
           IF HoldDownFromWin THEN 0 ELSE HoldDown]
    /\ UNCHANGED <<believesLeader, bootstrapped, quorumAckAge, leaseRemaining,
                   leaseIsLeader, pgWritable>>

(* The candidacy is given up: a split vote, a dropped RequestVote. n is free to
 * campaign again at a higher term. When is up to it: openraft takes a late vote
 * for as long as the candidacy runs. *)
AbandonCampaign(n) ==
    /\ campaigning[n]
    /\ campaigning' = [campaigning EXCEPT ![n] = FALSE]
    /\ UNCHANGED <<nodeTerm, believesLeader, bootstrapped, quorumAckAge,
                   leaseRemaining, holdDownRemaining, leaseIsLeader, pgWritable>>

(* A majority grants the candidacy. Voters grant only a STRICTLY higher term,
 * which is what makes at most one leader per term derivable rather than
 * assumed. Any leader among them steps down. A prior leader OUTSIDE Q is left
 * intact and unaware — it must self-fence as its own countdowns drain.
 *
 * The candidacy may be of any age, and the winner's hold-down begins now. What
 * another node's counter says decides nothing until it wins, so it is dropped.
 * CODE: governor/lease.rs leads_since. *)
WinElection(n, Q) ==
    /\ campaigning[n]
    /\ Q \in Majorities
    /\ n \in Q
    /\ \A m \in Q \ {n} : nodeTerm[m] < nodeTerm[n]
    /\ nodeTerm' = [m \in Nodes |-> IF m \in Q THEN nodeTerm[n] ELSE nodeTerm[m]]
    /\ believesLeader' = [m \in Nodes |-> IF m = n THEN TRUE
                                          ELSE IF m \in Q THEN FALSE
                                          ELSE believesLeader[m]]
    /\ campaigning' = [m \in Nodes |-> IF m \in Q THEN FALSE ELSE campaigning[m]]
    /\ quorumAckAge' = [quorumAckAge EXCEPT ![n] = 0]
    /\ leaseRemaining' = [leaseRemaining EXCEPT ![n] = 0]
    /\ leaseIsLeader' = [m \in Nodes |-> IF m \in Q THEN FALSE ELSE leaseIsLeader[m]]
    /\ pgWritable' = [m \in Nodes |-> IF m \in Q THEN FALSE ELSE pgWritable[m]]
    /\ holdDownRemaining' = [m \in Nodes |->
           IF m = n THEN (IF HoldDownFromWin THEN HoldDown ELSE holdDownRemaining[n])
           ELSE IF m \in Q THEN 0
           ELSE holdDownRemaining[m]]
    /\ UNCHANGED bootstrapped

(* A leader heartbeats a majority it can still reach. Only nodes that have not
 * moved past its term will answer — that single conjunct is the whole of quorum
 * intersection, and it is what a deposed leader eventually falls foul of. Until
 * then it keeps its quorum, which is the RW-1 regime.
 *
 * Followers in Q learn who leads, and stop campaigning. *)
ReceiveQuorumAck(n, Q) ==
    /\ believesLeader[n]
    /\ Q \in Majorities
    /\ n \in Q
    /\ \A m \in Q : nodeTerm[m] <= nodeTerm[n]
    /\ nodeTerm' = [m \in Nodes |-> IF m \in Q THEN nodeTerm[n] ELSE nodeTerm[m]]
    /\ quorumAckAge' = [quorumAckAge EXCEPT ![n] = 0]
    /\ believesLeader' = [m \in Nodes |-> IF m \in Q /\ m /= n THEN FALSE
                                          ELSE believesLeader[m]]
    /\ campaigning' = [m \in Nodes |-> IF m \in Q /\ m /= n THEN FALSE ELSE campaigning[m]]
    /\ holdDownRemaining' = [m \in Nodes |-> IF m \in Q /\ m /= n THEN 0
                                             ELSE holdDownRemaining[m]]
    /\ leaseIsLeader' = [m \in Nodes |-> IF m \in Q /\ m /= n THEN FALSE
                                         ELSE leaseIsLeader[m]]
    /\ pgWritable' = [m \in Nodes |-> IF m \in Q /\ m /= n THEN FALSE ELSE pgWritable[m]]
    /\ UNCHANGED <<bootstrapped, leaseRemaining>>

(* The deposed leader finally hears a higher term and steps down. Optional and
 * unscheduled on purpose: safety must not depend on when it happens. *)
StepDown(n) ==
    /\ believesLeader[n]
    /\ \E m \in Nodes : nodeTerm[m] > nodeTerm[n]
    /\ believesLeader' = [believesLeader EXCEPT ![n] = FALSE]
    /\ leaseIsLeader' = [leaseIsLeader EXCEPT ![n] = FALSE]
    /\ pgWritable' = [pgWritable EXCEPT ![n] = FALSE]
    /\ holdDownRemaining' = [holdDownRemaining EXCEPT ![n] = 0]
    /\ UNCHANGED <<nodeTerm, campaigning, bootstrapped, quorumAckAge, leaseRemaining>>

(* Renew the lease, anchored at the last quorum ack: remaining = duration minus
 * how stale that ack already is. CODE: governor/lease.rs renew(). *)
RenewLease(n) ==
    /\ believesLeader[n]
    /\ BelievesHasQuorum(n)
    /\ leaseIsLeader' = [leaseIsLeader EXCEPT ![n] = TRUE]
    /\ leaseRemaining' = [leaseRemaining EXCEPT ![n] = LeaseDuration - quorumAckAge[n]]
    /\ UNCHANGED <<nodeTerm, believesLeader, campaigning, bootstrapped,
                   quorumAckAge, holdDownRemaining, pgWritable>>

(* The reconciler opens PG writes under a valid lease, whose hold-down is over. A
 * promotion waits for that too; a leader re-elected over a primary it never
 * demoted reaches this gate with no promotion at all.
 * CODE: governor/reconciler/mod.rs open_writes(). *)
EnablePgWrites(n) ==
    /\ believesLeader[n]
    /\ LeaseIsValid(n)
    /\ ~pgWritable[n]
    /\ pgWritable' = [pgWritable EXCEPT ![n] = TRUE]
    /\ UNCHANGED <<nodeTerm, believesLeader, campaigning, bootstrapped,
                   quorumAckAge, leaseRemaining, holdDownRemaining, leaseIsLeader>>

(* Enforcement / gateway forces read-only once the lease is invalid. *)
Fence(n) ==
    /\ ~LeaseIsValid(n)
    /\ pgWritable[n]
    /\ pgWritable' = [pgWritable EXCEPT ![n] = FALSE]
    /\ UNCHANGED <<nodeTerm, believesLeader, campaigning, bootstrapped,
                   quorumAckAge, leaseRemaining, holdDownRemaining, leaseIsLeader>>

Next ==
    \/ \E n \in Nodes, Q \in Majorities : Bootstrap(n, Q)
    \/ \E n \in Nodes : StartCampaign(n)
    \/ \E n \in Nodes : AbandonCampaign(n)
    \/ \E n \in Nodes, Q \in Majorities : WinElection(n, Q)
    \/ \E n \in Nodes, Q \in Majorities : ReceiveQuorumAck(n, Q)
    \/ \E n \in Nodes : StepDown(n)
    \/ \E n \in Nodes : RenewLease(n)
    \/ \E n \in Nodes : EnablePgWrites(n)
    \/ \E n \in Nodes : Fence(n)
    \/ Tick

Spec == Init /\ [][Next]_vars

\* ============================================================================
\* SAFETY INVARIANTS
\* ============================================================================

(*
 * THE safety property (contract L1): at most one node holds a valid lease at any
 * instant, and so at most one holds write authority. NON-VACUOUS — leadership
 * transfers and a deposed leader keeps acking a quorum of its own until the
 * winner's votes land.
 *
 * Proof sketch: a leader N has no valid lease until HoldDown ticks after its win.
 * After the win, quorum intersection stops an earlier leader O from being acked:
 * every majority contains a node at N's term. So O's last ack is no later than the
 * win, and what it lets O do ends within LeaseDuration of it. HoldDown >=
 * LeaseDuration closes the gap, however long the votes took to land.
 *
 * Set HoldDownFromWin = FALSE to watch TLC break this — that config is checked,
 * see `make -C tla check-counterexamples`.
 *)
AtMostOneLease ==
    Cardinality({n \in Nodes : LeaseIsValid(n)}) <= 1

AtMostOneWriteAuthority ==
    Cardinality({n \in Nodes : HasWriteAuthority(n)}) <= 1

(*
 * A leader that stops receiving quorum acks loses write authority within
 * QuorumTimeout of its last ack — even before its lease counts out. The hold-down
 * does not need it, and read_lease.tla does. A regression guard on LeaseIsValid
 * keeping the BelievesHasQuorum conjunct.
 *)
SelfFenceOnQuorumLoss ==
    \A n \in Nodes : (quorumAckAge[n] >= QuorumTimeout) => ~LeaseIsValid(n)

(* Writability implies the node currently believes itself the lease leader. *)
WritableImpliesLeaseLeader ==
    \A n \in Nodes : pgWritable[n] => leaseIsLeader[n]

(*
 * Raft's own election safety, here a consequence of voters granting only
 * strictly higher terms rather than an assumption. If this ever fails the
 * quorum-intersection argument above has lost its premise, and every other
 * invariant in this file is resting on nothing.
 *)
OneLeaderPerTerm ==
    \A n, m \in Nodes :
        (n /= m /\ believesLeader[n] /\ believesLeader[m]) => nodeTerm[n] /= nodeTerm[m]

\* ============================================================================
\* THEOREMS (checked by TLC against the cfg)
\* ============================================================================

THEOREM TypeSafety      == Spec => []TypeOK
THEOREM OneLease        == Spec => []AtMostOneLease
THEOREM NoSplitBrain    == Spec => []AtMostOneWriteAuthority
THEOREM QuorumSelfFence == Spec => []SelfFenceOnQuorumLoss
THEOREM ElectionSafety  == Spec => []OneLeaderPerTerm

================================================================================
