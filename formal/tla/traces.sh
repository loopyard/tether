#!/usr/bin/env bash
# Simulates Casts.tla, Peer.tla and Resume.tla with TLC and writes the traces as JSON,
# for the conformance tests to replay through lib/tether/casts.ex,
# lib/tether/calls.ex, lib/tether/peer/core.ex and lib/tether/resume.ex
# (test/conformance_casts_test.exs, test/conformance_calls_test.exs,
# test/conformance_core_test.exs, test/conformance_resume_test.exs).
#
#   ./traces.sh            the committed set, into formal/tla/traces/
#   ./traces.sh DIR SEED   a fresh set with another seed, into DIR
#                          (CONFORMANCE_TRACES=DIR mix test test/conformance_*)
#   TRACE_SCALE=10 ...     ten times as many traces of each kind
#
# Same seed, same TLC, one worker: the same traces, byte for byte. Each
# file records the SHA-256 of the model files it came from, and the tests
# fail if those have changed since, so traces can't go stale unnoticed.
set -euo pipefail
source "$(dirname "$0")/tools.sh"

out="${1:-$here/traces}"
base_seed="${2:-20261214}"
elixir="${ELIXIR_BIN:-elixir}"
scale="${TRACE_SCALE:-1}"
mkdir -p "$out"

# Every disjunct of a model's Next must have a label in its trace module,
# or traces would silently never take that action.
labelled() {  # labelled MODEL.tla TRACE.tla
  local missing
  missing=$(perl -0ne 'if (/^Next ==\n(.*?)\n\n/sm) { my $b = $1;
      print "$1\n" while $b =~ /\\\/\s+(?:\\E [^:]+:\s+)?([A-Z]\w*)/g }' "$1" \
    | sort -u | while read -r name; do
        grep -qE "(Do|Rarely)\($name[ (,]" "$2" || echo "$name"
      done)
  if [ -n "$missing" ]; then
    echo "!! $2 has no label for: $missing" >&2
    exit 1
  fi
}
labelled "$here/Casts.tla" "$here/CastsTrace.tla"
labelled "$here/Peer.tla" "$here/PeerTrace.tla"
labelled "$here/Resume.tla" "$here/ResumeTrace.tla"

n=0
set_of() {  # set_of MODEL TRACEMODULE CONFIG TRACES DEPTH DROP
  local model="$1" spec="$2" cfg="$3" num="$4" depth="$5" drop="$6"
  local seed=$((base_seed + n)) tmp
  num=$((num * scale))
  n=$((n + 1))
  tmp="$(mktemp -d)"
  if ! (cd "$here" && "$java" -XX:+UseParallelGC -cp "$jar" tlc2.TLC -simulate "file=$tmp/tr,num=$num" \
          -depth "$depth" -seed "$seed" -workers 1 -metadir "$tmp/meta" -config "$cfg.cfg" "$spec.tla") \
          > "$tmp/tlc.log" 2>&1; then
    echo "!! $cfg: TLC failed, see $tmp/tlc.log" >&2
    exit 1
  fi
  (cd "$here" && DROP="$drop" "$elixir" traces.exs "$spec.tla" "$cfg.cfg" "$seed" "$depth" "$tmp" \
     "$out/$cfg.json" "$model.tla" "$spec.tla" "$cfg.cfg")
  rm -rf "$tmp"
}

# Left out, to keep the files small: history kept only for the models' own
# invariants, and (for Peer) the ghosts the replays do not read. The
# handlers, which connections still carry bytes, and what each caller
# was answered stay in: the replay through Tether.Peer.Core reads them.
casts_drop="sent handled acked alive lostOne answer"
peer_drop="hphase started sentEp outcome evict over"
set_of Casts CastsTrace CastsTraceDesign 30 30 "$casts_drop"
set_of Casts CastsTrace CastsTraceUp 30 30 "$casts_drop"
set_of Casts CastsTrace CastsTraceGreedy 30 30 "$casts_drop"
set_of Casts CastsTrace CastsTraceLose 30 30 "$casts_drop"
set_of Casts CastsTrace CastsTraceOwn 30 30 "$casts_drop"
set_of Peer PeerTrace PeerTraceClient 40 30 "$peer_drop"
set_of Peer PeerTrace PeerTraceServer 40 30 "$peer_drop"
set_of Resume ResumeTrace ResumeTraceEnds 36 90 "total cuts"
set_of Resume ResumeTrace ResumeTraceResets 30 60 "total cuts"
