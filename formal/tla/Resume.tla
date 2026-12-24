------------------------------- MODULE Resume -------------------------------
(***************************************************************************)
(* A stream that outlives its connection: lib/tether/resume.ex, both       *)
(* sides of it, and the legs that carry it (docs/wire.md, "A stream that   *)
(* outlives its connection").                                              *)
(*                                                                         *)
(* "o" opened the stream and opens every leg; "a" accepted it.  A byte is  *)
(* its offset.  Bytes go one at a time, so where a batch may be cut by the *)
(* end of a connection it may here.  A leg is a queue each way, in order,  *)
(* and an end of the connection (Cut) loses both.                          *)
(*                                                                         *)
(* Left out: time (a stream that is not carried on is given up, which      *)
(* ends it), who may resume (a test, and the registry's laws), and the     *)
(* application, but for how much it writes, reads, closes and resets.      *)
(***************************************************************************)
EXTENDS Naturals, Sequences, TLC

CONSTANTS
  Bytes,    \* the most bytes a side writes
  WinO,     \* the window o would have
  WinA,     \* and a: they take the smaller
  MaxCuts,  \* connections that may end
  Resets,   \* whether a side may reset the stream
  Wrong     \* "no", or the rule broken, for the controls

Sides == {"o", "a"}
Other(s) == IF s = "o" THEN "a" ELSE "o"
Min(a, b) == IF a < b THEN a ELSE b
Max(a, b) == IF a > b THEN a ELSE b

VARIABLES
  total,   \* what each side writes before it closes
  r,       \* each side, as Tether.Resume holds it
  net,     \* on this leg, what is on its way to each side
  leg,     \* "down", "asked" (opened, not yet accepted), "up", "closing" (a
           \* has ended it, and o has yet to hear), "closed", or "never":
           \* o was not told of its first, and open/3 failed
  heard,   \* whether each side has the other's hello on this leg
  cuts,
  n,       \* how many legs were opened: the number of the newest
  newest,  \* the number of the newest a has had
  late,    \* hellos of legs that were cut and that a may still read
  broken   \* a side found the other's word impossible: never, when honest

vars == <<total, r, net, leg, heard, cuts, n, newest, late, broken>>

New(s) ==
  [window |-> IF s = "o" THEN WinO ELSE WinA, agreed |-> FALSE,
   takenIn |-> 0, written |-> 0, furthest |-> 0, heldFrom |-> 0, upto |-> 0,
   ended |-> FALSE, reset |-> FALSE,
   said |-> {}, ever |-> {}, acked |-> {},
   got |-> 0, read |-> 0, told |-> 0,
   theirEnd |-> FALSE, theirReset |-> FALSE,
   heard |-> {}, owes |-> <<>>, answered |-> {}]

Init ==
  /\ total \in [Sides -> 0..Bytes]
  /\ r = [s \in Sides |-> New(s)]
  /\ net = [s \in Sides |-> <<>>]
  /\ leg = "down"
  /\ heard = [s \in Sides |-> FALSE]
  /\ cuts = 0
  /\ n = 0
  /\ newest = 0
  /\ late = {}
  /\ broken = FALSE

\* ---- the rules, as in Tether.Resume ----

\* Everything has crossed, and this side knows.
Complete(x) ==
  \/ x.theirReset
  \/ "reset" \in x.acked
  \/ x.theirEnd /\ "end" \in x.acked

\* And the other side was told so, on this leg.
Over(x) == x.owes = <<>> /\ Complete(x)

\* What is read before the leg is up is not in what was said.
Hello(x) == [t |-> "hello", got |-> x.got, read |-> x.read, window |-> x.window]
Told(x) == [x EXCEPT !.told = x.read]

Possible(x, h) ==
  /\ IF x.agreed THEN h.window = x.window ELSE TRUE
  /\ h.got <= x.furthest
  /\ h.read <= h.got
  /\ (x.theirReset /\ Wrong /= "strict") \/ h.got >= x.heldFrom
  /\ x.agreed => h.read >= x.upto - x.window

Link(x, h) ==
  LET w == Min(x.window, h.window)
      from == Max(IF Wrong = "fromread" THEN h.read ELSE h.got, x.heldFrom)
  IN [x EXCEPT
        !.agreed = TRUE, !.window = w,
        !.heldFrom = from, !.written = from,
        !.upto = h.read + w,
        !.said = IF Wrong = "endonce" THEN @ ELSE {},
        !.told = IF Wrong = "toldlate" THEN x.read ELSE @,
        !.heard = {}, !.answered = {},
        !.owes = (IF x.theirEnd THEN <<"end">> ELSE <<>>)
                 \o (IF x.theirReset THEN <<"reset">> ELSE <<>>)]

LetGo(x, to) ==
  IF to <= x.heldFrom THEN x
  ELSE [x EXCEPT !.heldFrom = to, !.written = Max(@, to)]

Unsaid(x, what) == what \notin x.said /\ what \notin x.acked
Tells(x) == ~x.theirEnd /\ x.read - x.told >= Max(1, x.window \div 2)

\* What a side says next: next/2, in its order.
Next1(x) ==
  IF x.owes /= <<>> THEN [t |-> "done", what |-> Head(x.owes)]
  ELSE IF x.theirReset THEN [t |-> "none"]
  ELSE IF Tells(x) THEN [t |-> "taken", read |-> x.read]
  ELSE IF x.written < x.takenIn THEN [t |-> "byte", at |-> x.written]
  ELSE IF x.ended /\ Unsaid(x, "end") THEN [t |-> "end"]
  ELSE IF x.reset /\ Unsaid(x, "reset") THEN [t |-> "reset"]
  ELSE [t |-> "none"]

Say1(x, m) ==
  CASE m.t = "done"  -> [x EXCEPT !.owes = Tail(@), !.answered = @ \cup {m.what}]
    [] m.t = "taken" -> [x EXCEPT !.told = x.read]
    [] m.t = "byte"  ->
         [x EXCEPT !.written = @ + 1, !.furthest = Max(@, x.written + 1),
                   !.heldFrom = IF Wrong = "letgo" THEN x.written + 1 ELSE @]
    [] m.t \in {"end", "reset"} ->
         [x EXCEPT !.said = @ \cup {m.t}, !.ever = @ \cup {m.t}]

\* What a side says once on a leg, at most.
Once(m) ==
  CASE m.t = "done"             -> {<<"done", m.what>>}
    [] m.t \in {"end", "reset"} -> {<<m.t>>}
    [] OTHER                    -> {}

\* It is told that its end or reset came once on each leg.
Owe(x, what) ==
  IF (what \in x.answered \/ \E i \in DOMAIN x.owes : x.owes[i] = what)
     /\ Wrong /= "oweagain"
  THEN x.owes ELSE Append(x.owes, what)

\* What came is what an honest side could have said.
Sound(x, m) == Once(m) \cap x.heard = {} /\
  CASE m.t = "byte"  -> /\ ~x.theirEnd /\ ~x.theirReset
                        /\ x.got + 1 <= x.told + x.window
    [] m.t = "taken" -> m.read >= x.upto - x.window /\ m.read <= x.written
    [] m.t = "done"  -> m.what \in x.ever
    [] OTHER         -> TRUE

Came1(y, m) == LET x == [y EXCEPT !.heard = @ \cup Once(m)] IN
  CASE m.t = "byte"  -> [x EXCEPT !.got = @ + 1, !.read = IF x.reset THEN x.got + 1 ELSE @]
    [] m.t = "taken" -> LetGo([x EXCEPT !.upto = m.read + x.window], m.read)
    [] m.t = "end"   -> [x EXCEPT !.theirEnd = TRUE, !.owes = Owe(x, "end")]
    \* What was complete stays as it was: it is told that this came.
    [] m.t = "reset" /\ Complete(x) /\ Wrong /= "undone" ->
         [x EXCEPT !.owes = Owe(x, "reset")]
    [] m.t = "reset" -> LetGo([x EXCEPT !.theirReset = TRUE, !.owes = Owe(x, "reset")],
                              x.takenIn)
    [] m.t = "done"  -> LetGo([x EXCEPT !.acked = @ \cup {m.what}], x.takenIn)

\* ---- the application ----

Offer(s) ==
  /\ ~r[s].ended /\ ~r[s].reset /\ ~r[s].theirReset
  /\ r[s].takenIn < total[s]
  /\ r[s].takenIn < r[s].upto
  /\ r' = [r EXCEPT ![s].takenIn = @ + 1]
  /\ UNCHANGED <<total, net, leg, heard, cuts, n, newest, late, broken>>

Finish(s) ==
  /\ ~r[s].ended /\ ~r[s].reset /\ ~r[s].theirReset
  /\ r[s].takenIn = total[s]
  /\ r' = [r EXCEPT ![s].ended = TRUE]
  /\ UNCHANGED <<total, net, leg, heard, cuts, n, newest, late, broken>>

Abort(s) ==
  /\ Resets
  /\ r[s].agreed /\ ~r[s].reset /\ ~Complete(r[s])
  /\ r' = [r EXCEPT ![s].reset = TRUE, ![s].read = r[s].got]
  /\ UNCHANGED <<total, net, leg, heard, cuts, n, newest, late, broken>>

\* recv gives all there is.
Take(s) ==
  /\ r[s].read < r[s].got
  /\ r' = [r EXCEPT ![s].read = r[s].got]
  /\ UNCHANGED <<total, net, leg, heard, cuts, n, newest, late, broken>>

\* ---- the legs ----

\* o opens a leg, its hello in the frame. After the first, a leg more is
\* opened even when the stream is over for o, so that a hears so; and
\* when it is over for a, for o can't know.
Open ==
  /\ leg = "down"
  /\ leg' = "asked"
  /\ net' = [net EXCEPT !["a"] = <<Hello(r["o"])>>]
  /\ r' = [r EXCEPT !["o"] = Told(@)]
  /\ n' = n + 1
  /\ UNCHANGED <<total, heard, cuts, newest, late, broken>>

\* a takes it, and says its own hello.
Accept ==
  /\ leg = "asked" /\ ~Over(r["a"])
  /\ LET h == Head(net["a"]) IN
     IF Possible(r["a"], h)
     THEN LET x == Link(r["a"], h) IN
          /\ r' = [r EXCEPT !["a"] = Told(x)]
          /\ net' = [net EXCEPT !["a"] = <<>>, !["o"] = <<Hello(x)>>]
          /\ heard' = [heard EXCEPT !["a"] = TRUE]
          /\ leg' = "up"
          /\ newest' = n
          /\ UNCHANGED broken
     ELSE broken' = TRUE /\ UNCHANGED <<r, net, heard, leg, newest>>
  /\ UNCHANGED <<total, cuts, n, late>>

\* a reads the hello of a leg that is gone. Each connection has a process
\* of its own at a listener, so it may come after a newer leg's, and is
\* then left alone (stale?/2). Before it, a can't know: it takes the leg,
\* whose end it hears next.
Late(h) ==
  /\ h \in late
  /\ late' = late \ {h}
  /\ IF (h.n <= newest /\ Wrong /= "anyleg") \/ Over(r["a"])
     THEN UNCHANGED <<r, newest, broken>>
     ELSE IF Possible(r["a"], h.hello)
     THEN /\ r' = [r EXCEPT !["a"] = Told(Link(@, h.hello))]
          /\ newest' = h.n
          /\ UNCHANGED broken
     ELSE broken' = TRUE /\ UNCHANGED <<r, newest>>
  /\ UNCHANGED <<total, net, leg, heard, cuts, n>>

Greeted ==
  /\ leg \in {"up", "closing"} /\ ~heard["o"]
  /\ net["o"] /= <<>> /\ Head(net["o"]).t = "hello"
  /\ LET h == Head(net["o"]) IN
     IF Possible(r["o"], h)
     THEN /\ r' = [r EXCEPT !["o"] = Link(@, h)]
          /\ net' = [net EXCEPT !["o"] = Tail(@)]
          /\ heard' = [heard EXCEPT !["o"] = TRUE]
          /\ UNCHANGED broken
     ELSE broken' = TRUE /\ UNCHANGED <<r, net, heard>>
  /\ UNCHANGED <<total, leg, cuts, n, newest, late>>

\* What o says once a has ended the leg is read by no one.
Say(s) ==
  /\ leg = "up" \/ (leg = "closing" /\ s = "o")
  /\ heard[s]
  /\ LET m == Next1(r[s]) IN
     /\ m.t /= "none"
     /\ r' = [r EXCEPT ![s] = Say1(@, m)]
     /\ net' = [net EXCEPT ![Other(s)] = Append(@, m)]
  /\ UNCHANGED <<total, leg, heard, cuts, n, newest, late, broken>>

Came(s) ==
  /\ leg = "up" \/ (leg = "closing" /\ s = "o")
  /\ heard[s] /\ net[s] /= <<>> /\ Head(net[s]).t /= "close"
  /\ LET m == Head(net[s]) IN
     IF Sound(r[s], m)
     THEN /\ r' = [r EXCEPT ![s] = Came1(@, m)]
          /\ net' = [net EXCEPT ![s] = Tail(@)]
          /\ UNCHANGED broken
     ELSE broken' = TRUE /\ UNCHANGED <<r, net>>
  /\ UNCHANGED <<total, leg, heard, cuts, n, newest, late>>

\* a ends the leg once the stream is over for it and it has said so. o
\* reads all of the leg before its end.
Close ==
  /\ leg = "up"
  /\ Over(r["a"]) /\ Next1(r["a"]).t = "none"
  /\ net' = [net EXCEPT !["o"] = Append(@, [t |-> "close"])]
  /\ leg' = "closing"
  /\ UNCHANGED <<total, r, heard, cuts, n, newest, late, broken>>

\* The stream is over for a, which keeps it a while to say no more than
\* that: it refuses the leg :done.
Refused ==
  /\ leg = "asked" /\ Over(r["a"])
  /\ net' = [net EXCEPT !["a"] = <<>>, !["o"] = <<[t |-> "close"]>>]
  /\ leg' = "closing"
  /\ UNCHANGED <<total, r, heard, cuts, n, newest, late, broken>>

\* o hears either: a's word that the stream is over, which o must find it
\* can be (settled/1).
Settled ==
  /\ leg = "closing" /\ Head(net["o"]).t = "close"
  /\ LET x == r["o"] IN
     IF x.theirReset \/ x.reset \/ (x.ended /\ x.theirEnd)
     THEN /\ r' = [r EXCEPT !["o"] =
                     LetGo([x EXCEPT !.owes = <<>>, !.acked = {"end", "reset"}], x.takenIn)]
          /\ UNCHANGED broken
     ELSE broken' = TRUE /\ UNCHANGED r
  /\ net' = [s \in Sides |-> <<>>]
  /\ leg' = "closed"
  /\ UNCHANGED <<total, heard, cuts, n, newest, late>>

Cut ==
  /\ leg \in {"asked", "up", "closing"} /\ cuts < MaxCuts
  /\ leg' = IF r["o"].agreed THEN "down" ELSE "never"
  /\ net' = [s \in Sides |-> <<>>]
  /\ heard' = [s \in Sides |-> FALSE]
  /\ cuts' = cuts + 1
  \* What a had not read of the leg may be read yet.
  /\ late' = IF leg = "asked" /\ r["o"].agreed
             THEN late \cup {[n |-> n, hello |-> Head(net["a"])]} ELSE late
  /\ UNCHANGED <<total, r, n, newest, broken>>

Next ==
  \/ Open
  \/ Accept
  \/ Greeted
  \/ Close
  \/ Refused
  \/ Settled
  \/ Cut
  \/ \E h \in late : Late(h)
  \/ \E s \in Sides : Offer(s)
  \/ \E s \in Sides : Finish(s)
  \/ \E s \in Sides : Abort(s)
  \/ \E s \in Sides : Take(s)
  \/ \E s \in Sides : Say(s)
  \/ \E s \in Sides : Came(s)

Spec == Init /\ [][Next]_vars

\* ---- what holds ----

TypeOK ==
  /\ leg \in {"down", "asked", "up", "closing", "closed", "never"}
  /\ cuts \in 0..MaxCuts
  /\ broken \in BOOLEAN
  /\ \A s \in Sides :
       /\ r[s].read <= r[s].got
       /\ r[s].told <= r[s].read
       /\ r[s].heldFrom <= r[s].written
       /\ r[s].written <= r[s].takenIn
       /\ r[s].furthest <= r[s].takenIn

\* Neither side ever finds the other's word impossible.
NeverBroken == ~broken

\* Nothing lost and nothing repeated: the next byte to come is the first
\* a side doesn't have, and each after it the next.
IsByte(m) == m.t = "byte"
Exact ==
  \A s \in Sides : heard[s] =>
    LET q == SelectSeq(net[s], IsByte)
    IN \A i \in 1..Len(q) : q[i].at = r[s].got + i - 1

\* What the other side has not got is still held here, unless it reset.
Held ==
  \A s \in Sides : ~r[s].theirReset => r[s].heldFrom <= r[Other(s)].got

\* An end, or a reset, comes after everything before it.
Whole ==
  \A s \in Sides :
    (r[s].theirEnd \/ r[s].theirReset) => r[s].got = r[Other(s)].takenIn

\* How it ended does not change: once everything has crossed no reset is
\* taken, and none is given.
Stays ==
  [][\A s \in Sides : Complete(r[s]) =>
       /\ r'[s].theirReset = r[s].theirReset
       /\ r'[s].reset = r[s].reset]_vars

\* The memory: a window sent and not known to be read, and one unread.
Bounded ==
  \A s \in Sides :
    /\ r[s].takenIn - r[s].heldFrom <= r[s].window
    /\ r[s].got - r[s].read <= r[s].window
    /\ Len(r[s].owes) <= 2

\* When nothing more can happen but a cut, the stream is over for both:
\* no side waits for word that will not come. (Every step but Open uses up
\* something finite, and Open follows a Cut, so nothing more is needed for
\* it to end.)
Quiet ==
  /\ ~ENABLED Open /\ ~ENABLED Accept /\ ~ENABLED Greeted
  /\ ~ENABLED Close /\ ~ENABLED Refused /\ ~ENABLED Settled
  /\ \A s \in Sides : ~ENABLED Offer(s) /\ ~ENABLED Finish(s) /\ ~ENABLED Take(s)
                      /\ ~ENABLED Say(s) /\ ~ENABLED Came(s)
Ends == Quiet => leg = "never" \/ (leg = "closed" /\ Over(r["o"]) /\ Over(r["a"]))

=============================================================================
