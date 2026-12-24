#!/usr/bin/env bash
# Run the examples against only the files a Hex user receives.
set -euo pipefail
cd "$(dirname "$0")/.."
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

mix hex.build --unpack --output "$work/tether"
mkdir "$work/tether/examples"
cp examples/coffee.exs examples/tether_ping.erl examples/move.ex examples/move.exs "$work/tether/examples/"
cd "$work/tether"

# The coffee example installs its parent as a dependency in a fresh Mix project.
export MIX_INSTALL_DIR="$work/install"
elixir -r examples/coffee.exs -e '
  {:ok, mod, beam} = :compile.file(~c"examples/tether_ping.erl", [:binary, :report, :warnings_as_errors])
  {:module, ^mod} = :code.load_binary(mod, ~c"tether_ping.erl", beam)
  {:ok, {:pong, 42}} = mod.run()
' | tee "$work/coffee.log"
grep -qF 'a latte, $5.25: {:ok, {:approved, 1025}}' "$work/coffee.log"

# A folder moved between two ends over TLS, and found in place by its hash.
elixir examples/move.exs | tee "$work/move.log"
grep -qF 'laptop: is it in place? {:ok, true}' "$work/move.log"
