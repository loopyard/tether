----------------------------- MODULE ResumeTrace -----------------------------
(***************************************************************************)
(* Resume.tla with each step labelled by the action that took it, for      *)
(* traces.sh. The label is a variable of this module only. TraceNext must  *)
(* name every disjunct of Resume!Next; traces.sh fails if one is missing.  *)
(***************************************************************************)
EXTENDS Resume

VARIABLE act

Do(A, l) == A /\ vars' # vars /\ act' = l

\* A connection ends, and a side resets, only now and then in a trace, so
\* it gets somewhere first. Simulation only: a coin tossed before.
Rarely(A, l) == RandomElement(1..12) = 1 /\ Do(A, l)

TraceInit == Init /\ act = [a |-> "Init"]

TraceNext ==
  \/ Do(Open,     [a |-> "Open"])
  \/ Do(Accept,   [a |-> "Accept"])
  \/ Do(Greeted,  [a |-> "Greeted"])
  \/ Do(Close,    [a |-> "Close"])
  \/ Do(Refused,  [a |-> "Refused"])
  \/ Do(Settled,  [a |-> "Settled"])
  \/ Rarely(Cut,  [a |-> "Cut"])
  \* More often as a leg opens, so that some hellos come late.
  \/ leg = "asked" /\ RandomElement(1..4) = 1 /\ Do(Cut, [a |-> "Cut"])
  \/ \E h \in late : Do(Late(h), [a |-> "Late", n |-> h.n])
  \/ \E s \in Sides :
       \/ Do(Offer(s),     [a |-> "Offer", side |-> s])
       \/ Do(Finish(s),    [a |-> "Finish", side |-> s])
       \/ Rarely(Abort(s), [a |-> "Abort", side |-> s])
       \* More often once the other side knows that everything has crossed
       \* and this one doesn't, so that some resets come too late.
       \/ /\ Complete(r[Other(s)]) /\ RandomElement(1..2) = 1
          /\ Do(Abort(s),  [a |-> "Abort", side |-> s])
       \* Mostly as a leg opens: what is read then is not in the hello.
       \/ /\ leg = "asked" \/ RandomElement(1..4) = 1
          /\ Do(Take(s),   [a |-> "Take", side |-> s])
       \/ Do(Say(s),       [a |-> "Say", side |-> s])
       \/ Do(Came(s),      [a |-> "Came", side |-> s])

TraceSpec == TraceInit /\ [][TraceNext]_<<vars, act>>

=============================================================================
