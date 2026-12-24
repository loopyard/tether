---
name: proofs
description: Keep Tether's Lean laws, TLA+ models and Tamarin model tied to the code. Use when changing Tether.Casts, Tether.Calls, Tether.Peer.Core, Codec, Canonical, Frame, the handshake, or anything under laws/ or formal/.
---

# Proofs that are tied to the code

A model that sits beside the code proves something about the model. The
rule here: **every model or law is checked against the code by a test, or it
is deleted.** Don't add one that isn't.

## How each is tied

| What | Where | Tied to the code by |
|---|---|---|
| Lean laws | `laws/*_laws_test.exs`, `laws/*_lean/` | Lynx translates the Elixir function itself; the law is about the real code |
| TLA+ models | `formal/tla/Casts.tla`, `Peer.tla`, `Resume.tla` | TLC writes traces; `test/conformance_*_test.exs` replays every step through `Tether.Casts`, `Tether.Calls`, `Tether.Resume` and `Tether.Peer.Core` |
| Mutants | `test/conformance_mutants_test.exs` | Deliberately wrong versions of the rules; the replay must catch each one |
| Tamarin | `formal/handshake/handshake.spthy` | `test/handshake_model_test.exs`: fixed vectors (`formal/handshake/vectors.json`) for the transcript and every proof, and a test that reads the model and compares its labels, what each proof covers and the revision with the code |

## Changing a rule (`Casts`, `Calls`, `Resume` or `Peer.Core`)

Do all of these in the same change. Skipping one leaves a proof about code
that no longer exists.

1. Change the pure function in `lib/tether/casts.ex`, `calls.ex` or
   `peer/core.ex`. For the core, `test/peer_core_test.exs` says what each
   event does and `test/peer_core_property_test.exs` what holds after any
   of them; there are no Lean laws for it yet.
2. Change the law in `laws/`, and the well-formedness predicate at the top
   of the law file if the state gained a field. Run `MIX_ENV=laws mix test`.
3. Change the model in `formal/tla/`. Every disjunct of `Next` needs a
   label in the trace module, or traces never take that action.
4. Regenerate the committed traces: `formal/tla/traces.sh`. Each trace file
   records the hash of the model it came from, and the tests fail when the
   model has moved on.
5. Run the replay and the mutants. If your change added a way to be wrong,
   add a mutant that is wrong that way and see it caught.
6. Run `formal/tla/run.sh`. It fails when an action that should fire never
   does (a guard typo makes a model pass by doing nothing), and when a
   control config that is meant to break doesn't.
7. Try a fresh seed once: `formal/tla/traces.sh /tmp/traces 7` then
   `CONFORMANCE_TRACES=/tmp/traces mix test test/conformance_*`.

## Write code the prover can see

Lean has found real bugs here, each time in code that looked fine:

- A sequence number of `1.0` passed a check written with `==`. Rules compare
  with `===` and `!==`.
- `Calls.asked` could go past its limit, because the limit was checked by
  the caller. The guard is in the function now.
- A sort over a map could not be proved ordered until it was
  `Enum.sort(:maps.to_list(map))`.

So: put the guard in the function, compare strictly, and prefer the plain
Erlang call over a clever pipeline in the rules layer.

## Say only what is proved

Lynx cannot model functions that read atoms from bytes, so the `Frame` laws
cover the fields that read no atom, and say so at the top of the file. When
a law is narrower than the guarantee, the docs name the narrower thing.
`docs/testing.md` and the README table must match the laws that exist. A
guarantee held only by tests is listed as tested, not proved.

## Controls

Every family of checks has a control that must fail: a TLA+ config with a
rule removed that must break an invariant, a mutant the replay must reject,
a Tamarin mode with the binding removed that must find the attack. A check
that has never been seen to fail has not been shown to check anything.
