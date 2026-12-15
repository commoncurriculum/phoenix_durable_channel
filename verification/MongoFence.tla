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
    IF Taken = {} THEN [n |-> 0, pure |-> FALSE]
    ELSE LET n == CHOOSE m \in Taken : \A o \in Taken : o <= m
         IN [n |-> n, pure |-> ~doc[n].msg]

LatestFence ==
    LET fenced == {n \in Taken : doc[n].fence # 0}
    IN IF fenced = {} THEN 0
       ELSE doc[CHOOSE m \in fenced : \A o \in fenced : o <= m].fence

Init ==
    /\ doc = [n \in 1..MaxNumber |-> None]
    /\ joined = [j \in Procs |-> FALSE]
    /\ fenceAt = [j \in Procs |-> 0]
    /\ jpc = [j \in Procs |-> "waiting"]
    /\ jtail = [j \in Procs |-> [n |-> 0, pure |-> FALSE]]
    /\ pc = [j \in Procs |-> "idle"]
    /\ tail = [j \in Procs |-> [n |-> 0, pure |-> FALSE]]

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

FenceFirst == Broken = "fenceBeforeTail"

ReadsTail(j) ==
    /\ joined[j]
    /\ pc[j] = IF FenceFirst THEN "checked" ELSE "idle"
    /\ tail' = [tail EXCEPT ![j] = Tail]
    /\ pc' = [pc EXCEPT ![j] = IF FenceFirst THEN "writing" ELSE "tailRead"]
    /\ UNCHANGED <<doc, joined, fenceAt, jpc, jtail>>

ChecksFence(j) ==
    /\ joined[j]
    /\ pc[j] = IF FenceFirst THEN "idle" ELSE "tailRead"
    /\ pc' = [pc EXCEPT ![j] =
                IF LatestFence # j /\ Broken # "noFenceCheck" THEN "refused"
                ELSE IF FenceFirst THEN "checked" ELSE "writing"]
    /\ UNCHANGED <<doc, joined, fenceAt, jpc, jtail, tail>>

Writes(j) ==
    /\ pc[j] = "writing"
    /\ LET n == tail[j].n
       IN IF tail[j].pure
          THEN IF doc[n] # None /\ ~doc[n].msg /\ (doc[n].fence = j \/ Broken = "fillAnyFence")
               THEN doc' = [doc EXCEPT ![n] = [msg |-> TRUE, fence |-> doc[n].fence, by |-> j]]
               ELSE UNCHANGED doc
          ELSE IF n + 1 <= MaxNumber /\ doc[n + 1] = None
               THEN doc' = [doc EXCEPT ![n + 1] = [msg |-> TRUE, fence |-> 0, by |-> j]]
               ELSE UNCHANGED doc
    /\ pc' = [pc EXCEPT ![j] = "idle"]
    /\ UNCHANGED <<joined, fenceAt, jpc, jtail, tail>>

Next ==
    \E j \in Procs :
        \/ JoinReadsTail(j) \/ JoinWrites(j)
        \/ ReadsTail(j) \/ ChecksFence(j) \/ Writes(j)

Spec == Init /\ [][Next]_vars

---------------------------------------------------------------------------

NothingAfterALaterFence ==
    \A n \in Taken : \A k \in Procs :
        doc[n].msg /\ joined[k] /\ doc[n].by < k => n < fenceAt[k]

ClientsSeeNoGap ==
    \A n \in Taken : ~doc[n].msg => n = Tail.n

==============================================================================
