---------------------------- MODULE DurableMessages ----------------------------
EXTENDS Integers, Sequences, FiniteSets

CONSTANTS MaxPush, MaxFaults, MaxStops, Broken

MaxJoins == 1 + 2 * MaxFaults + MaxStops

MaxConnections == MaxFaults + 1
Joins == 1..MaxJoins
Connections == 1..MaxConnections
Ids == 1..MaxPush

VARIABLES
    connection,
    open,
    gens,
    joinGen,
    channel,
    backingOff,
    wave,
    held,
    taken,
    answers,
    pushes,
    toServer,
    toClient,
    serverOpen,
    chan,
    proc,
    registered,
    lock,
    handled,
    faults,
    stops,
    cancelled

clientVars == <<connection, open, gens, joinGen, channel, backingOff, wave, held, taken, answers, pushes>>
serverVars == <<chan, proc, registered, lock>>
historyVars == <<handled, faults, stops, cancelled>>
vars == <<clientVars, toServer, toClient, serverOpen, serverVars, historyVars>>

NoProcess == [state |-> "none", conn |-> 0, next |-> 1, mailbox |-> <<>>]

Init ==
    /\ connection = 1
    /\ open = TRUE
    /\ gens = 0
    /\ joinGen = 0
    /\ channel = "none"
    /\ backingOff = FALSE
    /\ wave = 0
    /\ held = <<>>
    /\ taken = 0
    /\ answers = <<>>
    /\ pushes = 0
    /\ toServer = [c \in Connections |-> <<>>]
    /\ toClient = [c \in Connections |-> <<>>]
    /\ serverOpen = [c \in Connections |-> c = 1]
    /\ chan = [c \in Connections |-> 0]
    /\ proc = [g \in Joins |-> NoProcess]
    /\ registered = 0
    /\ lock = 0
    /\ handled = <<>>
    /\ faults = 0
    /\ stops = 0
    /\ cancelled = {}

Range(s) == {s[i] : i \in DOMAIN s}

---------------------------------------------------------------------------

Sendable(h) == {i \in DOMAIN h : h[i].state = "buffered" /\ (Broken # "noResend" \/ h[i].fresh)}

InFlight(h) == Cardinality({i \in DOMAIN h : h[i].state = "sent"})

PushFrame(h, i) == [k |-> "push", g |-> joinGen, id |-> h[i].id, num |-> taken + InFlight(h) + 1, w |-> wave]

Sends(h, i) ==
    /\ held' = [h EXCEPT ![i].state = "sent", ![i].fresh = FALSE]
    /\ toServer' = [toServer EXCEPT ![connection] = Append(@, PushFrame(h, i))]

Flushing == open /\ channel = "joined" /\ ~backingOff

Rebuffered == [i \in DOMAIN held |-> [held[i] EXCEPT !.state = "buffered"]]

TimedOut == [i \in DOMAIN held |-> [id |-> held[i].id, status |-> "timeout"]]

Closes ==
    /\ channel' = "closed"
    /\ backingOff' = FALSE
    /\ held' = <<>>
    /\ answers' = answers \o TimedOut

NotTaken(status) ==
    \/ status = "notTaken" /\ Broken # "retryIsAnswer"
    \/ status = "unmatched"

Without(s, i) == [j \in 1..(Len(s) - 1) |-> IF j < i THEN s[j] ELSE s[j + 1]]

---------------------------------------------------------------------------

ClientConnects ==
    /\ ~open
    /\ connection < MaxConnections
    /\ connection' = connection + 1
    /\ open' = TRUE
    /\ serverOpen' = [serverOpen EXCEPT ![connection + 1] = TRUE]
    /\ UNCHANGED <<gens, joinGen, channel, backingOff, wave, held, taken, answers, pushes, toServer,
                   toClient, serverVars, historyVars>>

ClientOpensChannel ==
    /\ channel = "none"
    /\ channel' = "new"
    /\ UNCHANGED <<connection, open, gens, joinGen, backingOff, wave, held, taken, answers, pushes,
                   toServer, toClient, serverOpen, serverVars, historyVars>>

ClientJoins ==
    /\ open
    /\ channel \in {"new", "errored"}
    /\ gens < MaxJoins
    /\ gens' = gens + 1
    /\ joinGen' = gens + 1
    /\ channel' = "joining"
    /\ toServer' = [toServer EXCEPT ![connection] = Append(@, [k |-> "join", g |-> gens + 1])]
    /\ UNCHANGED <<connection, open, backingOff, wave, held, taken, answers, pushes, toClient,
                   serverOpen, serverVars, historyVars>>

ClientReceives ==
    /\ open
    /\ toClient[connection] # <<>>
    /\ LET m == Head(toClient[connection])
       IN /\ toClient' = [toClient EXCEPT ![connection] = Tail(@)]
          /\ IF m.g # joinGen
             THEN UNCHANGED <<channel, backingOff, wave, held, taken, answers, toServer>>
             ELSE CASE m.k = "joinReply" ->
                        IF channel = "joining"
                        THEN LET t == IF Broken = "keepTaken" THEN taken ELSE 0
                             IN /\ channel' = "joined"
                                /\ backingOff' = FALSE
                                /\ wave' = 0
                                /\ taken' = t
                                /\ UNCHANGED <<held, answers, toServer>>
                        ELSE UNCHANGED <<channel, backingOff, wave, held, taken, answers, toServer>>
                    [] m.k = "joinRefused" ->
                        /\ IF channel = "joining"
                           THEN /\ channel' = "errored"
                                /\ backingOff' = FALSE
                                /\ held' = Rebuffered
                           ELSE UNCHANGED <<channel, backingOff, held>>
                        /\ UNCHANGED <<wave, taken, answers, toServer>>
                    [] m.k = "reply" ->
                        LET match == {i \in DOMAIN held : held[i].id = m.id /\ held[i].state = "sent" /\ m.w = wave}
                        IN /\ IF match = {}
                              THEN UNCHANGED <<backingOff, wave, held, taken, answers>>
                              ELSE LET i == CHOOSE j \in match : TRUE
                                   IN IF NotTaken(m.status)
                                      THEN /\ held' = Rebuffered
                                           /\ backingOff' = TRUE
                                           /\ wave' = 1 - wave
                                           /\ UNCHANGED <<taken, answers>>
                                      ELSE /\ held' = Without(held, i)
                                           /\ taken' = taken + 1
                                           /\ answers' = Append(answers, [id |-> m.id, status |-> m.status])
                                           /\ UNCHANGED <<backingOff, wave>>
                           /\ UNCHANGED <<channel, toServer>>
                    [] m.k = "error" ->
                        /\ IF channel \in {"joining", "joined"}
                           THEN /\ channel' = "errored"
                                /\ backingOff' = FALSE
                                /\ held' = Rebuffered
                                /\ UNCHANGED answers
                           ELSE UNCHANGED <<channel, backingOff, held, answers>>
                        /\ UNCHANGED <<wave, taken, toServer>>
                    [] m.k = "close" ->
                        /\ IF channel \in {"joining", "joined", "leaving"}
                           THEN Closes
                           ELSE UNCHANGED <<channel, backingOff, held, answers>>
                        /\ UNCHANGED <<wave, taken, toServer>>
    /\ UNCHANGED <<connection, open, gens, joinGen, pushes, serverOpen, serverVars, historyVars>>

AppPushes ==
    /\ channel \notin {"none", "new"}
    /\ pushes < MaxPush
    /\ pushes' = pushes + 1
    /\ LET h == Append(held, [id |-> pushes + 1, state |-> "buffered", fresh |-> TRUE])
       IN IF channel = "closed"
          THEN /\ answers' = Append(answers, [id |-> pushes + 1, status |-> "timeout"])
               /\ UNCHANGED <<held, toServer>>
          ELSE IF Flushing /\ Sendable(held) = {}
          THEN /\ Sends(h, Len(h))
               /\ UNCHANGED answers
          ELSE /\ held' = h
               /\ UNCHANGED <<answers, toServer>>
    /\ UNCHANGED <<connection, open, gens, joinGen, channel, backingOff, wave, taken, toClient,
                   serverOpen, serverVars, historyVars>>

AppCancelsUnsent ==
    /\ \E i \in DOMAIN held :
          /\ held[i].fresh \/ Broken = "cancelSent"
          /\ held' = Without(held, i)
          /\ cancelled' = cancelled \cup {held[i].id}
    /\ UNCHANGED <<connection, open, gens, joinGen, channel, backingOff, wave, taken, answers,
                   pushes, toServer, toClient, serverOpen, serverVars, handled, faults, stops>>

BackoffEnds ==
    /\ open
    /\ channel = "joined"
    /\ backingOff
    /\ backingOff' = FALSE
    /\ UNCHANGED <<connection, open, gens, joinGen, channel, wave, held, taken, answers, pushes,
                   toServer, toClient, serverOpen, serverVars, historyVars>>

ClientSendsNext ==
    /\ Flushing
    /\ Sendable(held) # {}
    /\ Sends(held, CHOOSE i \in Sendable(held) : \A j \in Sendable(held) : i <= j)
    /\ UNCHANGED <<connection, open, gens, joinGen, channel, backingOff, wave, taken, answers, pushes,
                   toClient, serverOpen, serverVars, historyVars>>

AppLeaves ==
    /\ channel \in {"new", "joining", "joined", "errored"}
    /\ stops < MaxStops
    /\ stops' = stops + 1
    /\ IF channel \in {"joining", "joined"}
       THEN /\ channel' = "leaving"
            /\ backingOff' = FALSE
            /\ held' = Rebuffered
            /\ toServer' = [toServer EXCEPT ![connection] = Append(@, [k |-> "leave", g |-> joinGen])]
            /\ UNCHANGED answers
       ELSE /\ Closes
            /\ UNCHANGED toServer
    /\ UNCHANGED <<connection, open, gens, joinGen, wave, taken, pushes, toClient, serverOpen,
                   serverVars, handled, faults, cancelled>>

LeaveTimesOut ==
    /\ channel = "leaving"
    /\ Closes
    /\ UNCHANGED <<connection, open, gens, joinGen, wave, taken, pushes, toServer, toClient,
                   serverOpen, serverVars, historyVars>>

---------------------------------------------------------------------------

Live(g) == g # 0 /\ proc[g].state \notin {"none", "stopped"}

Notices(g, c, kinds) ==
    IF serverOpen[c] /\ chan[c] = g THEN [i \in DOMAIN kinds |-> [k |-> kinds[i], g |-> g]] ELSE <<>>

Stopped(p, g) == [p EXCEPT ![g].state = "stopped", ![g].mailbox = <<>>]

Unchannelled(g, c) == IF chan[c] = g THEN [chan EXCEPT ![c] = 0] ELSE chan

ServerReceivesJoin(c) ==
    /\ serverOpen[c]
    /\ toServer[c] # <<>>
    /\ Head(toServer[c]).k = "join"
    /\ LET g == Head(toServer[c]).g
           d == chan[c]
           started == [NoProcess EXCEPT !.state = "replacing", !.conn = c]
       IN /\ chan' = [chan EXCEPT ![c] = g]
          /\ toServer' = [toServer EXCEPT ![c] = Tail(@)]
          /\ IF d = 0
             THEN /\ proc' = [proc EXCEPT ![g] = started]
                  /\ toClient' = [toClient EXCEPT ![c] = Append(@, [k |-> "joinReply", g |-> g])]
                  /\ UNCHANGED lock
             ELSE /\ proc' = [Stopped(proc, d) EXCEPT ![g] = started]
                  /\ toClient' = [toClient EXCEPT ![c] = @ \o <<[k |-> "close", g |-> d], [k |-> "joinReply", g |-> g]>>]
                  /\ lock' = IF lock = d THEN 0 ELSE lock
    /\ UNCHANGED <<clientVars, serverOpen, registered, historyVars>>

ServerRefusesJoin(c) ==
    /\ stops < MaxStops
    /\ serverOpen[c]
    /\ toServer[c] # <<>>
    /\ Head(toServer[c]).k = "join"
    /\ stops' = stops + 1
    /\ LET g == Head(toServer[c]).g
           d == chan[c]
       IN /\ chan' = [chan EXCEPT ![c] = 0]
          /\ toServer' = [toServer EXCEPT ![c] = Tail(@)]
          /\ IF d = 0
             THEN /\ toClient' = [toClient EXCEPT ![c] = Append(@, [k |-> "joinRefused", g |-> g])]
                  /\ UNCHANGED <<proc, lock>>
             ELSE /\ proc' = Stopped(proc, d)
                  /\ toClient' = [toClient EXCEPT ![c] = @ \o <<[k |-> "close", g |-> d], [k |-> "joinRefused", g |-> g]>>]
                  /\ lock' = IF lock = d THEN 0 ELSE lock
    /\ UNCHANGED <<clientVars, serverOpen, registered, handled, faults, cancelled>>

ServerRoutes(c) ==
    /\ serverOpen[c]
    /\ toServer[c] # <<>>
    /\ Head(toServer[c]).k # "join"
    /\ LET m == Head(toServer[c])
       IN /\ toServer' = [toServer EXCEPT ![c] = Tail(@)]
          /\ IF chan[c] = m.g
             THEN /\ proc' = [proc EXCEPT ![m.g].mailbox = Append(@, m)]
                  /\ UNCHANGED toClient
             ELSE IF chan[c] = 0 /\ m.k = "push"
             THEN /\ toClient' = [toClient EXCEPT ![c] = Append(@, [k |-> "reply", g |-> m.g, id |-> m.id,
                                                                   w |-> m.w, status |-> "unmatched"])]
                  /\ UNCHANGED proc
             ELSE IF chan[c] = 0 /\ m.k = "leave"
             THEN /\ toClient' = [toClient EXCEPT ![c] = Append(@, [k |-> "close", g |-> m.g])]
                  /\ UNCHANGED proc
             ELSE UNCHANGED <<proc, toClient>>
    /\ UNCHANGED <<clientVars, serverOpen, chan, registered, lock, historyVars>>

ServerTellsReplaced(g) ==
    /\ proc[g].state = "replacing"
    /\ lock = 0
    /\ registered # g
    /\ Live(registered)
    /\ Broken # "noReplace"
    /\ lock' = g
    /\ proc' = [proc EXCEPT ![registered].mailbox = Append(@, [k |-> "replaced"])]
    /\ UNCHANGED <<clientVars, toServer, toClient, serverOpen, chan, registered, historyVars>>

ServerRegisters(g) ==
    /\ proc[g].state = "replacing"
    /\ lock \in {0, g}
    /\ registered = g \/ ~Live(registered) \/ Broken = "noReplace"
    /\ lock' = 0
    /\ registered' = g
    /\ proc' = [proc EXCEPT ![g].state = "live",
                            ![g].next = IF Broken = "counterKept" /\ registered # 0
                                        THEN proc[registered].next ELSE 1]
    /\ UNCHANGED <<clientVars, toServer, toClient, serverOpen, chan, historyVars>>

ReplaceKills(g) ==
    /\ faults < MaxFaults
    /\ proc[g].state = "replacing"
    /\ lock = g
    /\ Live(registered)
    /\ faults' = faults + 1
    /\ LET r == registered
           c == proc[r].conn
       IN /\ proc' = Stopped(proc, r)
          /\ toClient' = [toClient EXCEPT ![c] = @ \o Notices(r, c, <<"error">>)]
          /\ chan' = Unchannelled(r, c)
    /\ UNCHANGED <<clientVars, toServer, serverOpen, registered, lock, handled, stops, cancelled>>

ServerTakes(g) ==
    /\ proc[g].state = "live"
    /\ proc[g].mailbox # <<>>
    /\ LET m == Head(proc[g].mailbox)
           c == proc[g].conn
           p == [proc EXCEPT ![g].mailbox = Tail(@)]
           next == proc[g].next
           reply(status) == IF serverOpen[c]
                            THEN <<[k |-> "reply", g |-> g, id |-> m.id, w |-> m.w, status |-> status]>>
                            ELSE <<>>
       IN CASE m.k = "replaced" ->
                 /\ proc' = Stopped(p, g)
                 /\ toClient' = [toClient EXCEPT ![c] = @ \o (IF serverOpen[c] THEN <<[k |-> "error", g |-> g]>>
                                                              ELSE <<>>)
                                                         \o Notices(g, c, <<"close">>)]
                 /\ chan' = Unchannelled(g, c)
                 /\ UNCHANGED <<handled, faults, stops, cancelled>>
            [] m.k = "closed" ->
                 /\ proc' = Stopped(p, g)
                 /\ UNCHANGED <<toClient, chan, handled, faults, stops, cancelled>>
            [] m.k = "leave" ->
                 /\ proc' = Stopped(p, g)
                 /\ toClient' = [toClient EXCEPT ![c] = @ \o Notices(g, c, <<"close">>)]
                 /\ chan' = Unchannelled(g, c)
                 /\ UNCHANGED <<handled, faults, stops, cancelled>>
            [] m.k = "push" /\ (m.num = next \/ Broken = "noOrderCheck") ->
                 \/ \E status \in {"ok", "error"}, stop \in {"no", "close", "error"} :
                       /\ stops' = stops + IF stop = "no" THEN 0 ELSE 1
                       /\ stops' <= MaxStops
                       /\ handled' = Append(handled, [id |-> m.id, status |-> status])
                       /\ IF stop = "no"
                          THEN /\ proc' = [p EXCEPT ![g].next = next + 1]
                               /\ toClient' = [toClient EXCEPT ![c] = @ \o reply(status)]
                               /\ UNCHANGED chan
                          ELSE /\ proc' = Stopped(p, g)
                               /\ toClient' = [toClient EXCEPT ![c] = @ \o reply(status) \o Notices(g, c, <<stop>>)]
                               /\ chan' = Unchannelled(g, c)
                       /\ UNCHANGED <<faults, cancelled>>
                 \/ /\ faults < MaxFaults
                    /\ faults' = faults + 1
                    /\ proc' = IF Broken = "retryAdvances" THEN [p EXCEPT ![g].next = next + 1] ELSE p
                    /\ toClient' = [toClient EXCEPT ![c] = @ \o reply("notTaken")]
                    /\ UNCHANGED <<chan, handled, stops, cancelled>>
            [] m.k = "push" ->
                 /\ proc' = p
                 /\ toClient' = [toClient EXCEPT ![c] = @ \o reply("notTaken")]
                 /\ UNCHANGED <<chan, handled, faults, stops, cancelled>>
    /\ UNCHANGED <<clientVars, toServer, serverOpen, registered, lock>>

ServerNoticesClose(c) ==
    /\ serverOpen[c]
    /\ c # connection \/ ~open
    /\ serverOpen' = [serverOpen EXCEPT ![c] = FALSE]
    /\ toServer' = [toServer EXCEPT ![c] = <<>>]
    /\ proc' = IF chan[c] # 0 THEN [proc EXCEPT ![chan[c]].mailbox = Append(@, [k |-> "closed"])] ELSE proc
    /\ chan' = [chan EXCEPT ![c] = 0]
    /\ UNCHANGED <<clientVars, toClient, registered, lock, historyVars>>

---------------------------------------------------------------------------

ClientDisconnects ==
    /\ faults < MaxFaults
    /\ open
    /\ faults' = faults + 1
    /\ open' = FALSE
    /\ toClient' = [toClient EXCEPT ![connection] = <<>>]
    /\ IF channel \in {"joining", "joined"}
       THEN /\ channel' = "errored"
            /\ backingOff' = FALSE
            /\ held' = Rebuffered
            /\ UNCHANGED answers
       ELSE IF channel = "leaving"
       THEN Closes
       ELSE UNCHANGED <<channel, backingOff, held, answers>>
    /\ UNCHANGED <<connection, gens, joinGen, wave, taken, pushes, toServer, serverOpen, serverVars,
                   handled, stops, cancelled>>

JoinTimesOut ==
    /\ faults < MaxFaults
    /\ channel = "joining"
    /\ faults' = faults + 1
    /\ channel' = "errored"
    /\ backingOff' = FALSE
    /\ held' = Rebuffered
    /\ toServer' = [toServer EXCEPT ![connection] = Append(@, [k |-> "leave", g |-> joinGen])]
    /\ UNCHANGED <<connection, open, gens, joinGen, wave, taken, answers, pushes, toClient,
                   serverOpen, serverVars, handled, stops, cancelled>>

ProcessCrashes(g) ==
    /\ faults < MaxFaults
    /\ Live(g)
    /\ faults' = faults + 1
    /\ LET c == proc[g].conn
       IN /\ proc' = Stopped(proc, g)
          /\ toClient' = [toClient EXCEPT ![c] = @ \o Notices(g, c, <<"error">>)]
          /\ chan' = Unchannelled(g, c)
          /\ lock' = IF lock = g THEN 0 ELSE lock
    /\ UNCHANGED <<clientVars, toServer, serverOpen, registered, handled, stops, cancelled>>

---------------------------------------------------------------------------

Progress ==
    \/ ClientOpensChannel \/ ClientConnects \/ ClientJoins \/ ClientReceives \/ LeaveTimesOut
    \/ BackoffEnds \/ ClientSendsNext
    \/ \E c \in Connections : ServerReceivesJoin(c) \/ ServerRoutes(c) \/ ServerNoticesClose(c)
    \/ \E g \in Joins : ServerTellsReplaced(g) \/ ServerRegisters(g) \/ ServerTakes(g)

Faults ==
    \/ ClientDisconnects \/ JoinTimesOut
    \/ \E g \in Joins : ProcessCrashes(g) \/ ReplaceKills(g)

Next == Progress \/ Faults \/ AppPushes \/ AppCancelsUnsent \/ AppLeaves \/ \E c \in Connections : ServerRefusesJoin(c)

Fairness ==
    /\ WF_vars(ClientOpensChannel) /\ WF_vars(ClientConnects) /\ WF_vars(ClientJoins)
    /\ WF_vars(ClientReceives) /\ WF_vars(LeaveTimesOut)
    /\ WF_vars(BackoffEnds) /\ WF_vars(ClientSendsNext)
    /\ \A c \in Connections : WF_vars(ServerReceivesJoin(c)) /\ WF_vars(ServerRoutes(c))
                              /\ WF_vars(ServerNoticesClose(c))
    /\ \A g \in Joins : WF_vars(ServerTellsReplaced(g)) /\ WF_vars(ServerRegisters(g))
                        /\ WF_vars(ServerTakes(g))

Spec == Init /\ [][Next]_vars /\ Fairness

---------------------------------------------------------------------------

RanBefore(i) == {handled[j].id : j \in 1..(i - 1)}

HandledInOrder ==
    \A i \in DOMAIN handled :
        \/ handled[i].id \in RanBefore(i)
        \/ /\ handled[i].id \notin cancelled
           /\ \A k \in Ids \ (RanBefore(i) \cup cancelled) : handled[i].id <= k

CancelledNeverRuns == \A i \in DOMAIN handled : handled[i].id \notin cancelled

OneRunsAtATime == Cardinality({g \in Joins : proc[g].state = "live"}) <= 1

AnsweredOnce == \A i, j \in DOMAIN answers : i < j => answers[i].id # answers[j].id

AnsweredAsHandled ==
    \A i \in DOMAIN answers :
        answers[i].status = "timeout"
        \/ \E j \in DOMAIN handled : handled[j].id = answers[i].id /\ handled[j].status = answers[i].status

OnlyTakenAreAnswered == \A i \in DOMAIN answers : answers[i].status \notin {"notTaken", "unmatched"}

CatchesUp == <>[](held = <<>> /\ channel \in {"joined", "closed"})

==============================================================================
