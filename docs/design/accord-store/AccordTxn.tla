---------------------------- MODULE AccordTxn ----------------------------
(***************************************************************************)
(* TiDB's Accord store driver (docs/design/2026-12-25-accord-store.md).   *)
(*                                                                         *)
(* Each process labels its snapshots from its own HLC. A snapshot read at *)
(* label t waits until the store has closed through t, then sees every    *)
(* version with executeAt <= t, and its reply carries the position t as   *)
(* the token. A commit is one Accord decision: it guards every written    *)
(* key "unchanged since" the token, and Accord picks executeAt above the  *)
(* closed timestamp and above every version of the keys it writes         *)
(* (conflicting transactions execute in executeAt order). The process     *)
(* observes executeAt into its clock.                                     *)
(*                                                                         *)
(* Assumptions: one transaction at a time per process; time is bounded by *)
(* MaxT, and a decision with no free executeAt below MaxT is a bound      *)
(* refusal (BoundRefused), not behavior of the system.                    *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS Procs, Keys, MaxT, MaxTxns,
          Observe,   \* TRUE: the commit's executeAt is observed into the clock
          Guard      \* TRUE: written keys are guarded unchanged since the token

VARIABLES clock, closed, st, snap, token, wset, versions, commits, started,
          lastE

vars == <<clock, closed, st, snap, token, wset, versions, commits, started,
          lastE>>

Time == 0..MaxT
States == {"idle", "reading", "committing"}

TypeOK ==
    /\ clock \in [Procs -> Time]
    /\ closed \in Time
    /\ st \in [Procs -> States]
    /\ snap \in [Procs -> Time]
    /\ token \in [Procs -> Time]
    /\ wset \in [Procs -> SUBSET Keys]
    /\ versions \in [Keys -> SUBSET Time]
    /\ started \in [Procs -> 0..MaxTxns]
    /\ lastE \in [Procs -> Time]

Init ==
    /\ clock = [p \in Procs |-> 0]
    /\ closed = 0
    /\ st = [p \in Procs |-> "idle"]
    /\ snap = [p \in Procs |-> 0]
    /\ token = [p \in Procs |-> 0]
    /\ wset = [p \in Procs |-> {}]
    /\ versions = [k \in Keys |-> {}]
    /\ commits = {}
    /\ started = [p \in Procs |-> 0]
    /\ lastE = [p \in Procs |-> 0]

Max(S) == CHOOSE x \in S : \A y \in S : y <= x

\* The wall clock moves a process's HLC forward.
Tick(p) ==
    /\ clock[p] < MaxT
    /\ clock' = [clock EXCEPT ![p] = clock[p] + 1]
    /\ UNCHANGED <<closed, st, snap, token, wset, versions, commits, started,
                   lastE>>

\* Begin: the snapshot label is a fresh HLC reading, strictly above every
\* earlier reading and observation (hlcclock.NowMicros).
Begin(p) ==
    /\ st[p] = "idle"
    /\ started[p] < MaxTxns
    /\ clock[p] < MaxT
    /\ \E w \in SUBSET Keys \ {{}} :
        /\ wset' = [wset EXCEPT ![p] = w]
    /\ snap' = [snap EXCEPT ![p] = clock[p] + 1]
    /\ clock' = [clock EXCEPT ![p] = clock[p] + 1]
    /\ st' = [st EXCEPT ![p] = "reading"]
    /\ started' = [started EXCEPT ![p] = started[p] + 1]
    /\ UNCHANGED <<closed, token, versions, commits, lastE>>

\* The store closes timestamps: every replica's fence closes versions below
\* it, so no commit lands at or below closed.
Close ==
    /\ closed < MaxT
    /\ closed' = closed + 1
    /\ UNCHANGED <<clock, st, snap, token, wset, versions, commits, started,
                   lastE>>

\* A snapshot read at the label is answered once closed reaches it; its
\* reply's snapshot token is the position of the label.
Read(p) ==
    /\ st[p] = "reading"
    /\ closed >= snap[p]
    /\ token' = [token EXCEPT ![p] = snap[p]]
    /\ st' = [st EXCEPT ![p] = "committing"]
    /\ UNCHANGED <<clock, closed, snap, wset, versions, commits, started,
                   lastE>>

\* Versions newer than the token on the written keys.
Changed(p) == \E k \in wset[p] : \E e \in versions[k] : e > token[p]

\* The executeAt values Accord may choose for p's commit.
Floor(p) == Max({closed, clock[p]} \cup UNION {versions[k] : k \in wset[p]})
Choices(p) == {e \in Time : e > Floor(p)}

Finish(p) ==
    /\ st' = [st EXCEPT ![p] = "idle"]
    /\ UNCHANGED <<closed, snap, token, wset, started>>

\* One Accord decision: the guard holds, and the commit writes every key at
\* executeAt e; the process observes e.
Commit(p) ==
    /\ st[p] = "committing"
    /\ ~(Guard /\ Changed(p))
    /\ \E e \in Choices(p) :
        /\ versions' = [k \in Keys |-> IF k \in wset[p] THEN versions[k] \cup {e}
                                                       ELSE versions[k]]
        /\ commits' = commits \cup {[p |-> p, snap |-> snap[p], e |-> e,
                                     keys |-> wset[p]]}
        /\ clock' = IF Observe THEN [clock EXCEPT ![p] = Max({clock[p], e})]
                               ELSE clock
        /\ lastE' = [lastE EXCEPT ![p] = e]
    /\ Finish(p)

\* A failed guard is a write conflict: nothing is written.
Conflict(p) ==
    /\ st[p] = "committing"
    /\ Guard /\ Changed(p)
    /\ Finish(p)
    /\ UNCHANGED <<clock, versions, commits, lastE>>

\* Model bound only: no executeAt is left below MaxT.
BoundRefused(p) ==
    /\ st[p] = "committing"
    /\ ~(Guard /\ Changed(p))
    /\ Choices(p) = {}
    /\ Finish(p)
    /\ UNCHANGED <<clock, versions, commits, lastE>>

Decide(p) == Commit(p) \/ Conflict(p) \/ BoundRefused(p)

\* The bounded model's end: no transaction is open and none can start.
Done ==
    /\ \A p \in Procs : st[p] = "idle"
    /\ UNCHANGED vars

Next ==
    \/ Close
    \/ \E p \in Procs : Tick(p) \/ Begin(p) \/ Read(p) \/ Decide(p)
    \/ Done

\* Fairness: the store's fence closes timestamps on its own cadence (a
\* Runtime-owned barrier every 250 ms), a replica answers a closed read,
\* and the router answers every commit (the client retries identical
\* bytes until a decided answer). Begin and Tick are not assumed.
Spec == Init /\ [][Next]_vars /\ WF_vars(Close)
        /\ \A p \in Procs : WF_vars(Read(p)) /\ WF_vars(Decide(p))

(***************************************************************************)
(* Properties                                                              *)
(***************************************************************************)

\* Snapshot isolation: two committed transactions writing a common key do
\* not overlap; one's executeAt is visible to the other's snapshot.
SnapshotIsolation ==
    [](\A c, d \in commits :
         (c # d /\ c.keys \cap d.keys # {}) => (c.e <= d.snap \/ d.e <= c.snap))

\* Read-your-writes: a process's next snapshot is above its last commit.
ReadYourWrites ==
    [](\A p \in Procs : st[p] # "idle" => snap[p] > lastE[p])

\* No commit lands at or below the closed timestamp it was decided under.
NoBackdating ==
    [][\A p \in Procs : Commit(p) => \A c \in commits' \ commits : c.e > closed]_vars

\* Every transaction that starts is decided.
CommitDecides == \A p \in Procs : (st[p] = "reading") ~> (st[p] = "idle")

\* The closed timestamp only advances.
ClosedMonotone == [][closed' >= closed]_vars

=============================================================================
