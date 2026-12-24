#!/usr/bin/env bash
# Model-checks Peer.tla, Casts.tla and Resume.tla with TLC: each config below must
# pass, or (a control) must break the property it names. Exits non-zero if
# any comes out otherwise.
#
# Every passing config is also run with coverage, and must fire exactly
# the actions it is expected to: an action that never fires where it
# should (a guard typo, say) fails the run, and so does one listed as
# unreachable that fires (the list has gone stale).
#
#   ./run.sh          everything
#   ./run.sh Casts    only the configs whose names start with Casts
set -uo pipefail
source "$(dirname "$0")/tools.sh"

status=0
only="${1:-}"

# tlc CONFIG EXPECT SPEC [UNREACHABLE]
#   EXPECT: pass, the invariant or action property that must break, or "temporal" for a
#   temporal property that must break. UNREACHABLE: the actions of SPEC
#   that this config cannot fire, and why is in the comment above it.
tlc() {
  local cfg="$1" expect="$2" spec="$3" unreachable="${4:-}" log="$tools/states/$1.log"
  [ -n "$only" ] && [[ "$cfg" != "$only"* ]] && return
  mkdir -p "$tools/states"
  echo "== $cfg (expect: $expect)"
  local coverage=()
  [ "$expect" = pass ] && coverage=(-coverage 600)
  (cd "$here" && "$java" -XX:+UseParallelGC -cp "$jar" tlc2.TLC -workers auto "${coverage[@]}" \
     -metadir "$tools/states/${cfg%.cfg}" -config "$cfg" "$spec") > "$log" 2>&1
  grep -E "states generated,|depth of the complete|violated|Finished in" "$log"
  case "$expect" in
    pass)
      grep -q "No error has been found" "$log" || { echo "!! $cfg: expected no error, see $log"; status=1; return; }
      dead "$cfg" "$log" "$unreachable" ;;
    temporal)
      grep -q "Temporal properties were violated" "$log" || { echo "!! $cfg: expected a temporal property to be violated, see $log"; status=1; } ;;
    *)
      grep -qE "(Invariant|Action property) $expect is violated" "$log" || { echo "!! $cfg: expected $expect to be violated, see $log"; status=1; } ;;
  esac
}

# The actions TLC's coverage says never fired, against those expected not to.
dead() {
  local cfg="$1" log="$2" unreachable="$3" never
  never=$(grep -E '^<[A-Za-z_][A-Za-z0-9_]* line [0-9]+, col [0-9]+ to line [0-9]+, col [0-9]+ of module [A-Za-z0-9_]+>: [0-9]+:[0-9]+$' "$log" \
    | sed -E 's/^<([A-Za-z0-9_]+) .*: [0-9]+:([0-9]+)$/\1 \2/' \
    | awk '{ if (!($1 in n) || $2 > n[$1]) n[$1] = $2 } END { for (a in n) if (n[a] == 0) print a }' | sort)
  if ! grep -qE '^<Init line' "$log"; then
    echo "!! $cfg: no coverage in $log"; status=1; return
  fi
  local expected
  expected=$(printf '%s\n' $unreachable | sed '/^$/d' | sort)
  if [ "$never" != "$expected" ]; then
    echo "!! $cfg: actions that never fired: [$(echo $never)], expected: [$(echo $expected)]"
    status=1
  fi
}

# --- Peer.tla ---
# Where calls are what is checked the handshake is one step with the dial
# (Handshakes = FALSE): none of its own actions fire ($hs), and the
# registry is left out. PeerArriving has them, and the traces.
hs="Abandon ServerReady ServerHere Overtaken HandshakeEnd Replaced ClientReplaced"
# Client asks, MaxWaiting = |Calls|: the table never fills; no caller
# exits; the client peer never goes (only servers stop). Without cancels
# and deadlines (Stops = FALSE) these three keep to three connections.
tlc Peer.cfg pass Peer.tla "$hs RequestBusy CallerDie CallerGone CallerExit DeliverCancel HandlerDeadline"
# Server asks: the same, but a server peer can go with a request in its mailbox.
tlc PeerServerAsks.cfg pass Peer.tla "$hs RequestBusy CallerDie CallerGone DeliverCancel HandlerDeadline"
# The call table at its limit, with callers that exit.
tlc PeerCalls.cfg pass Peer.tla "$hs CallerExit DeliverCancel HandlerDeadline"
# Cancels and handler deadlines, two connections. To stay small no caller
# exits, so the cancel is the timed-out caller's (a caller that exits
# sends the same frame; the traces take that path); the table never
# fills; client asks: the client peer never goes.
tlc PeerStops.cfg pass Peer.tla "$hs RequestBusy CallerDie CallerGone CallerExit"
# Server asks: refs restart on each connection.
tlc PeerStopsServer.cfg pass Peer.tla "$hs RequestBusy CallerDie CallerGone"
# The end of the handshake in steps, and who holds the id: a client that
# gives up on dials (connect_timeout) while their handshakes go on, three
# connections, one call. It is never told :replaced (NeverReplaced), so
# ClientReplaced never fires. A caller never exits or fills the table, and
# no handler is stopped from outside.
tlc PeerArriving.cfg pass Peer.tla "ClientReplaced RequestBusy CallerDie CallerGone CallerExit DeliverBusy DeliverCancel HandlerDeadline"
# The same with a call that never times out, which must still end (C1): so
# nothing of a deadline fires either.
tlc PeerArrivingWaits.cfg pass Peer.tla "ClientReplaced RequestBusy RequestLate CallerDie CallerGone CallerExit DeliverBusy DeliverCancel DeliverLate Expire GiveUp Timeout HandlerDeadline"
tlc PeerBroken.cfg C2 Peer.tla
# The bug: the id taken as the handshake ends, before :here.
tlc PeerEvictAtReady.cfg NeverReplaced Peer.tla
# Without overtaking: a :here read late takes the id back.
tlc PeerStaleHere.cfg NeverReplaced Peer.tla
tlc PeerC3Red.cfg C3Red Peer.tla
tlc PeerStopsBroken.cfg CancelOwn Peer.tla

# --- Casts.tla ---
# An honest sender and receiver on an in-order link: no gap, no overload,
# no bad ack (the receiver never says a number it could not have).
# Casts of 1 or 2 bytes against a byte window of 2: busy by bytes too,
# never too big.
tlc Casts.cfg pass Casts.tla "LoseFrame RGap ROverloaded RBeatGap SAckBad CastTooBig"
# The same over three connections, without heartbeats (to keep it small).
tlc Casts3.cfg pass Casts.tla "LoseFrame RGap ROverloaded RBeatGap SAckBad SBeat RBeat RBeatOk CastTooBig"
# The connection stays up: nothing ends.
tlc CastsUp.cfg pass Casts.tla "Drop LoseFrame SNotice SStop RNotice RStop RGap ROverloaded RBeatGap SAckBad CastTooBig"
# One cast frame may be lost: gaps, found by the next cast or the heartbeat.
tlc CastsGap.cfg pass Casts.tla "ROverloaded SAckBad CastTooBig"
# (CastsGapLive has 2 casts and a window of 2, so it is busy only by bytes: smaller.)
tlc CastsGapLive.cfg pass Casts.tla "ROverloaded SAckBad CastTooBig"
# A sender that ignores the window is never busy; the receiver overloads.
tlc CastsGreedy.cfg pass Casts.tla "CastBusy CastTooBig LoseFrame RGap RBeatGap SAckBad"
# The receiver announces more than the sender's own limits, and a cast can
# be bigger than the sender's whole byte window: it keeps to its own, and
# says toobig. One connection, to stay small.
tlc CastsOwn.cfg pass Casts.tla "LoseFrame RGap ROverloaded RBeatGap SAckBad"
tlc CastsGapSeen.cfg NoGap Casts.tla
tlc CastsGapNoBeat.cfg temporal Casts.tla
tlc CastsA3Red.cfg A3Red Casts.tla
tlc CastsAckOnReceipt.cfg A2 Casts.tla
# L5's control: a sender that keeps to the count and not the bytes is
# closed as overloaded.
tlc CastsIgnoreBytes.cfg NeverOverloaded Casts.tla

# --- Resume.tla ---
# A stream that outlives its connection: two bytes each way at most, two
# cuts, and either side may reset.
tlc Resume.cfg pass Resume.tla
# Three bytes and a wider window on one side; no resets, to stay small.
tlc ResumeWide.cfg pass Resume.tla "Abort"
tlc ResumeFromRead.cfg Exact Resume.tla
tlc ResumeLetsGo.cfg Held Resume.tla
tlc ResumeEndOnce.cfg Ends Resume.tla
# Two bugs the model found in Tether.Resume before it was released: what
# was read while a leg was opening was never said, and the sender waited
# for ever; and a side whose bytes a reset had let go took the next hello
# as a lie.
tlc ResumeToldLate.cfg Ends Resume.tla
tlc ResumeStrict.cfg NeverBroken Resume.tla
# And one a slow machine found: the hello of a leg that is gone, read
# after a newer leg's.
tlc ResumeAnyLeg.cfg Exact Resume.tla
# A leg's first word from each side answers what came before it, so an end
# said again on it was answered already: answered twice, it breaks the
# rule that nothing is said twice on a leg.
tlc ResumeOweAgain.cfg NeverBroken Resume.tla
# What a review found: a reset that crossed the other side's last word
# undid a clean end.
tlc ResumeUndone.cfg Stays Resume.tla
exit $status
