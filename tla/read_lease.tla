---------------------------------- MODULE read_lease ----------------------------------
(*
 * TLA+ specification of the evidence a follower's gateway relays under
 * (contract L4).
 *
 * Machine-checked: `make -C tla check` (CI: .github/workflows/tla.yml), with the
 * counterexamples this spec exists to produce.
 *
 * === THE PROBLEM ===
 *
 * A leader and a follower can be cut off from the majority together. The leader
 * still heartbeats the follower, so the follower still knows it as the leader and
 * its gateway would send it reads. Two instants end their safety:
 *
 *   - the leader's FENCE, which ends every session. A commit still waiting for
 *     its standbys becomes visible as its session ends, so a read after the fence
 *     may return a commit that no other node holds;
 *   - a SUCCESSOR opening its primary, whose writes the leader's reads lack.
 *
 * === THE RULE ===
 *
 * The follower asks the leader how long it is sure not to fence itself, and
 * relays until that much time has passed since it ASKED.
 * CODE: governor/leader_lease.rs Asker; governor/lease.rs fence_free, relays;
 * gateway/handlers/lease_gate.rs.
 *
 * A lease can lapse and come back with no election, over a primary that shows the
 * commits its fence released. Such a leader answers "nothing" until it has seen
 * its writes open again, which takes standbys that have flushed all it shows.
 * CODE: governor/lease.rs expose, saw_writes_open; governor/reconciler/mod.rs
 * open_writes.
 *
 * Every part is load-bearing, and each has a constant that removes it:
 *
 *   EvidenceFromAsking = FALSE  measures from the answer's ARRIVAL. A question
 *     and its answer may take any time at all here, and an answer that sat in a
 *     buffer would then look fresh.
 *   AnswerRunsToFence = FALSE   answers with the end of the LEASE, which comes
 *     LeaseDuration - QuorumTimeout after the leader may fence itself.
 *   AnswerWaitsForReopening = FALSE   answers for the lease alone once a quorum
 *     acks again.
 *
 * === WHAT IS TAKEN FROM lease_fencing.tla ===
 *
 * That a successor opens no earlier than QuorumTimeout after the deposed
 * leader's last quorum ack. That is what AtMostOneWriteAuthority proves there,
 * and OpenSuccessor assumes nothing more.
 *
 * === WHAT IS ABSTRACTED ===
 *
 * One leader and one follower: evidence for a leader no longer followed is
 * dropped, so no two are ever weighed. Time is relative, as in lease_fencing: one
 * Tick ages every counter, and each is capped where it stops mattering. That
 * writes open again only over standbys that hold what the primary shows is the
 * write gate's to ensure (reconciler/opening.rs) and is taken as given by Reopen.
 *)

EXTENDS Naturals

CONSTANTS
    QuorumTimeout,       \* QUORUM_TIMEOUT_MS, in ticks; must be < LeaseDuration
    LeaseDuration,       \* DEFAULT_LEASE_DURATION, in ticks
    EvidenceFromAsking,  \* models Asker reading its clock before it asks
    AnswerRunsToFence,   \* models fence_free, against the whole lease
    AnswerWaitsForReopening  \* models fence_free asking shows_only_held_commits

ASSUME QuorumTimeout < LeaseDuration

VARIABLES
    ackAge,     \* ticks since the leader's last quorum ack (capped at QuorumTimeout)
    deposed,    \* a majority has moved past the leader's term: no more acks
    fenced,     \* the leader's fence has fired since its writes last opened
    successor,  \* another node has opened its primary
    phase,      \* the follower's question: "idle", "asked" or "answered"
    asked,      \* ticks since that question was asked (capped at LeaseDuration)
    told,       \* the answer on its way back
    shown       \* ticks for which the follower's evidence still holds

vars == <<ackAge, deposed, fenced, successor, phase, asked, told, shown>>

Dec(x) == IF x > 0 THEN x - 1 ELSE 0
Minus(x, y) == IF x > y THEN x - y ELSE 0

TypeOK ==
    /\ ackAge \in 0..QuorumTimeout
    /\ deposed \in BOOLEAN
    /\ fenced \in BOOLEAN
    /\ successor \in BOOLEAN
    /\ phase \in {"idle", "asked", "answered"}
    /\ asked \in 0..LeaseDuration
    /\ told \in 0..LeaseDuration
    /\ shown \in 0..LeaseDuration

Init ==
    /\ ackAge = 0
    /\ deposed = FALSE
    /\ fenced = FALSE
    /\ successor = FALSE
    /\ phase = "idle"
    /\ asked = 0
    /\ told = 0
    /\ shown = 0

(* One tick of time, everywhere at once. A frozen process is one that takes no
 * action while ticks go by. `asked` may stop at LeaseDuration: no answer is
 * longer, so evidence that old holds for nothing. *)
Tick ==
    /\ ackAge' = IF ackAge < QuorumTimeout THEN ackAge + 1 ELSE QuorumTimeout
    /\ asked' = IF phase /= "idle" /\ asked < LeaseDuration THEN asked + 1 ELSE asked
    /\ shown' = Dec(shown)
    /\ UNCHANGED <<deposed, fenced, successor, phase, told>>

(* A majority acks a heartbeat. *)
QuorumAck ==
    /\ ~deposed
    /\ ackAge' = 0
    /\ UNCHANGED <<deposed, fenced, successor, phase, asked, told, shown>>

(* The majority elects another leader. *)
Depose ==
    /\ ~deposed
    /\ deposed' = TRUE
    /\ UNCHANGED <<ackAge, fenced, successor, phase, asked, told, shown>>

(* CODE: governor/fence.rs, once has_quorum is gone. *)
Fence ==
    /\ ackAge = QuorumTimeout
    /\ ~fenced
    /\ fenced' = TRUE
    /\ UNCHANGED <<ackAge, deposed, successor, phase, asked, told, shown>>

(* CODE: governor/reconciler/mod.rs open_writes, under a valid lease. *)
Reopen ==
    /\ fenced
    /\ ackAge < QuorumTimeout
    /\ fenced' = FALSE
    /\ UNCHANGED <<ackAge, deposed, successor, phase, asked, told, shown>>

OpenSuccessor ==
    /\ deposed
    /\ ackAge = QuorumTimeout
    /\ ~successor
    /\ successor' = TRUE
    /\ UNCHANGED <<ackAge, deposed, fenced, phase, asked, told, shown>>

Ask ==
    /\ phase = "idle"
    /\ phase' = "asked"
    /\ asked' = 0
    /\ UNCHANGED <<ackAge, deposed, fenced, successor, told, shown>>

(* The leader answers from its own clock: nothing, without a valid lease or
 * before its writes are open under it. *)
Answer ==
    /\ phase = "asked"
    /\ phase' = "answered"
    /\ told' = IF ackAge = QuorumTimeout \/ (AnswerWaitsForReopening /\ fenced) THEN 0
               ELSE (IF AnswerRunsToFence THEN QuorumTimeout ELSE LeaseDuration) - ackAge
    /\ UNCHANGED <<ackAge, deposed, fenced, successor, asked, shown>>

Learn ==
    /\ phase = "answered"
    /\ phase' = "idle"
    /\ shown' = IF EvidenceFromAsking THEN Minus(told, asked) ELSE told
    /\ UNCHANGED <<ackAge, deposed, fenced, successor, asked, told>>

(* The question or its answer is lost, or comes too late to wait for. *)
GiveUp ==
    /\ phase /= "idle"
    /\ phase' = "idle"
    /\ UNCHANGED <<ackAge, deposed, fenced, successor, asked, told, shown>>

Next ==
    \/ Tick
    \/ QuorumAck
    \/ Depose
    \/ Fence
    \/ Reopen
    \/ OpenSuccessor
    \/ Ask
    \/ Answer
    \/ Learn
    \/ GiveUp

Spec == Init /\ [][Next]_vars

(* Contract L4. The gateway compares the evidence with its clock as the bytes
 * pass, so it relays at an instant exactly when `shown` is positive then. *)
RelaysOnlyUnderTheLease == shown > 0 => (~fenced /\ ~successor)

=======================================================================================
