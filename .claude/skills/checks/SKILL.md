---
name: checks
description: Run Tether's checks (tests, laws, models, types, docs) and read their failures. Use before committing, when CI is red, or when a test fails only sometimes.
---

# Running the checks

CI runs all of these. Run the ones your change can break before you push;
run all of them before merging to `main`.

| Check | Command | Needs |
|---|---|---|
| Format | `mix format --check-formatted` | |
| Compile | `mix compile --warnings-as-errors` | |
| Tests | `mix test --warnings-as-errors` | |
| Types | `mix dialyzer` | |
| Docs | `mix docs --warnings-as-errors` | |
| Laws | `MIX_ENV=laws mix deps.get && MIX_ENV=laws mix test` | Lean, through `elan` |
| Trace replay | `mix test test/conformance_casts_test.exs test/conformance_calls_test.exs test/conformance_core_test.exs test/conformance_resume_test.exs test/conformance_mutants_test.exs` | |
| Models | `formal/tla/run.sh` (about 35 minutes; `run.sh Casts` for one family; `JAVA=...` picks the Java) | Java |
| Handshake | `formal/handshake/run.sh` (about 50 minutes; name a mode to run one) | `tamarin-prover` 1.12.0 |
| Example | `elixir examples/coffee.exs` | |
| Fuzz, longer | `FUZZ_RUNS=1000 mix test test/fuzz_test.exs` | |

Elixir 1.20 on OTP 29. If the `erl` on your PATH is another one, put the
right one first (`export PATH=/opt/homebrew/bin:$PATH` on a Homebrew Mac,
plus `$HOME/.elan/bin` for Lean).

## A warning is a failure

CI compiles and tests with `--warnings-as-errors`, and that includes the
compiler's type warnings. A warning you saw locally and moved past is a red
build twenty minutes later. Fix it when you see it.

Two that have bitten:

- A function clause the type checker can prove never matches. Make the
  clause do the thing directly (raise) instead of calling into a clause that
  can't match.
- A default argument no caller uses.

## A test that fails sometimes is a broken test

Never add a sleep, and never widen a timeout to make a test pass. A test
that waits a fixed time for something to happen is wrong on a loaded
machine.

- Wait for the thing itself: `assert_receive`, a monitor's `:DOWN`, or a
  loop that polls a condition until a deadline.
- To tell a timing flake from a real failure, run that one test alone. If it
  passes alone and fails in the full run, it is waiting on time, or sharing
  something (a name, a port, a registered process) with another test.
- Each test owns what it starts: its own listener on port 0, its own names.
  Then the file can be `async: true`.

## Things tests need to know

- Listeners in tests are usually `transport: :tcp, anyone: true`, so the
  test is about the thing under test and not about TLS. Tests of TLS and
  identity say so in their names.
- Options belong to a side. `backoff_ms:`, `host:` and `connect_timeout:` are
  the client's; `max_peers:`, `max_handshakes:`, `handshake_timeout:` and
  `backlog:` are the listener's. Giving one to the wrong side raises, so a
  shared options list in a test has to be split.
- A helper that merges options must let the caller win:
  `opts ++ defaults`, not `defaults ++ opts`.
- `Node.list()` must stay `[]` in every test. Tether never starts
  distribution; `test/not_distribution_test.exs` holds it to that.
- `test/support/wire.ex` speaks the wire by hand, for tests that play a
  hostile peer. When the wire changes, it changes too.

## Scripts that CI runs

CI's environment sets variables with common names (`ELIXIR` is a version
number there). A script reads its own names (`ELIXIR_BIN`, `JAVA`,
`TAMARIN_EXPECT`), never a generic one.

Tools are pinned: TLC by release and SHA-256 in `formal/tla/tools.sh`,
Tamarin by version, actions by commit. Move a pin on purpose, in its own
commit.
