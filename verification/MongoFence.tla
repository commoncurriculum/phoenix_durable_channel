------------------------------ MODULE MongoFence ------------------------------
EXTENDS Integers, FiniteSets

CONSTANTS Joins, MaxNumber, Broken

Procs == 1..Joins

VARIABLES
    doc,
    joined,
    fenceAt,
    jpc,
    jtail,
    pc,
    tail

vars == <<doc, joined, fenceAt, jpc, jtail, pc, tail>>

None == [msg |-> FALSE, fence |-> 0, by |-> 0]

Taken == {n \in 1..MaxNumber : doc[n] # None}

Tail ==
    IF Taken = {} THEN [n |-> 0, pure |-> FALSE, fence |-> 0]
    ELSE LET n == CHOOSE m \in Taken : \A o \in Taken : o <= m
         IN [n |-> n, pure |-> ~doc[n].msg, fence |-> doc[n].fence]

Init ==
    /\ doc = [n \in 1..MaxNumber |-> None]
    /\ joined = [j \in Procs |-> FALSE]
    /\ fenceAt = [j \in Procs |-> 0]
    /\ jpc = [j \in Procs |-> "waiting"]
    /\ jtail = [j \in Procs |-> [n |-> 0, pure |-> FALSE, fence |-> 0]]
    /\ pc = [j \in Procs |-> "idle"]
    /\ tail = [j \in Procs |-> [n |-> 0, pure |-> FALSE, fence |-> 0]]

JoinReadsTail(k) ==
    /\ jpc[k] = "waiting"
    /\ IF k = 1 THEN TRUE ELSE joined[k - 1]
    /\ jtail' = [jtail EXCEPT ![k] = Tail]
    /\ jpc' = [jpc EXCEPT ![k] = "writing"]
    /\ UNCHANGED <<doc, joined, fenceAt, pc, tail>>

JoinWrites(k) ==
    /\ jpc[k] = "writing"
    /\ LET n == jtail[k].n
       IN IF jtail[k].pure /\ Broken # "alwaysInsertFence"
          THEN IF doc[n] # None /\ ~doc[n].msg
               THEN /\ doc' = [doc EXCEPT ![n].fence = k]
                    /\ fenceAt' = [fenceAt EXCEPT ![k] = n]
                    /\ joined' = [joined EXCEPT ![k] = TRUE]
                    /\ jpc' = [jpc EXCEPT ![k] = "done"]
               ELSE /\ jpc' = [jpc EXCEPT ![k] = "waiting"]
                    /\ UNCHANGED <<doc, fenceAt, joined>>
          ELSE IF n + 1 <= MaxNumber /\ doc[n + 1] = None
               THEN /\ doc' = [doc EXCEPT ![n + 1] = [msg |-> FALSE, fence |-> k, by |-> 0]]
                    /\ fenceAt' = [fenceAt EXCEPT ![k] = n + 1]
                    /\ joined' = [joined EXCEPT ![k] = TRUE]
                    /\ jpc' = [jpc EXCEPT ![k] = "done"]
               ELSE /\ n + 1 <= MaxNumber
                    /\ jpc' = [jpc EXCEPT ![k] = "waiting"]
                    /\ UNCHANGED <<doc, fenceAt, joined>>
    /\ UNCHANGED <<jtail, pc, tail>>

ReadsTail(j) ==
    /\ joined[j]
    /\ pc[j] = "idle"
    /\ tail' = [tail EXCEPT ![j] = Tail]
    /\ pc' = [pc EXCEPT ![j] =
                IF Tail.fence # j /\ Broken # "noFenceCheck" THEN "refused" ELSE "writing"]
    /\ UNCHANGED <<doc, joined, fenceAt, jpc, jtail>>

Carried(j) ==
    CASE Broken = "noCarry" -> 0
      [] OTHER -> tail[j].fence

Writes(j) ==
    /\ pc[j] = "writing"
    /\ LET n == tail[j].n
       IN IF tail[j].pure
          THEN IF doc[n] # None /\ ~doc[n].msg /\ (doc[n].fence = tail[j].fence \/ Broken = "fillAnyFence")
               THEN doc' = [doc EXCEPT ![n] = [msg |-> TRUE, fence |-> doc[n].fence, by |-> j]]
               ELSE UNCHANGED doc
          ELSE IF n + 1 <= MaxNumber /\ doc[n + 1] = None
               THEN doc' = [doc EXCEPT ![n + 1] = [msg |-> TRUE, fence |-> Carried(j), by |-> j]]
               ELSE UNCHANGED doc
    /\ pc' = [pc EXCEPT ![j] = "idle"]
    /\ UNCHANGED <<joined, fenceAt, jpc, jtail, tail>>

Next ==
    \E j \in Procs :
        \/ JoinReadsTail(j) \/ JoinWrites(j)
        \/ ReadsTail(j) \/ Writes(j)

Spec == Init /\ [][Next]_vars

---------------------------------------------------------------------------

NothingAfterALaterFence ==
    \A n \in Taken : \A k \in Procs :
        doc[n].msg /\ joined[k] /\ doc[n].by < k => n < fenceAt[k]

ClientsSeeNoGap ==
    \A n \in Taken : ~doc[n].msg => n = Tail.n

RefusedOnlyByALaterJoin ==
    \A j \in Procs : pc[j] = "refused" => \E k \in Procs : k > j /\ joined[k]

==============================================================================
