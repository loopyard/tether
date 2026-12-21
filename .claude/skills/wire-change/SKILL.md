---
name: wire-change
description: Change what Tether puts on the wire or what it does by default - a frame, the handshake, a negotiated value, a limit, an option. Use before editing handshake.ex, frame shapes in peer.ex, options.ex or a default.
---

# Changing the wire, or a default

Both ends run this code, on machines that are upgraded at different times.
A wire change that is not carried through everywhere shows up as two
machines that silently cannot talk.

## The wire

Everything in this list moves together, in one change:

1. The code: `lib/tether/handshake.ex` for the handshake, the frame
   clauses in `lib/tether/peer.ex` for the rest.
2. `docs/spec.md`, which is the wire written down. The spec and the code
   are checked against each other by tests; a frame in one and not the
   other is a bug.
3. The revision number: every change to bytes on the wire is the next
   revision, and the build keeps speaking the one before it for at
   least one release (`@revisions` in `lib/tether/handshake.ex`). Write
   the new revision's frames down once, `WRITE_REVISION=N mix test
   test/revisions_test.exs`, read the file, and never edit one that
   exists: `test/revisions_test.exs` fails when a revision's frames move.
4. `test/support/wire.ex`, the hand-written peer the hostile tests use.
5. The handshake model in `formal/handshake/`, when the handshake changed,
   and its vectors: `WRITE_HANDSHAKE_VECTORS=1 mix test
   test/handshake_model_test.exs`, then read the diff.
6. The TLA+ model and its traces, when a rule changed (see the `proofs`
   skill).
7. `docs/operations.md` and `docs/security.md`, when a limit or a
   protection changed.

Three rules for the handshake itself:

- **Anything the two sides agree on goes into the transcript.** A value
  negotiated outside the proof (a window, a revision) can be changed by
  someone in the middle without either side noticing.
- **A new form is a new revision, and the old one stays its own.** A
  peer that has not been upgraded speaks the revision before, and must
  still connect (#95). Within one revision there is one form: no shape
  accepted "for now" beside another.
- **A check on a list checks every element.** `nil` inside a list of
  secrets once counted as "no secret" and switched authentication off.
- **The wire's own names are pinned.** The proofs' label prefix
  `"tether "`, the TLS exporter label `EXPERIMENTAL-tether` and the
  generated certificate's name `tether` (`test/wire_name_test.exs`).
  Changing one is a wire change.

## A limit agreed between two sides

When one side has a limit and the other has to stay under it, the sender
must be told the limit and must hold itself to it. A receiver that enforces
a limit the sender never learned cuts the sender off with no warning. Tell
it in the handshake, cap it by the receiver's own setting, and put it in
the transcript.

## An option or a default

- A new option is one entry in the schema in `lib/tether/options.ex`:
  what the value must be, its default, which side takes it, and its doc
  (the option docs are generated from it). Unknown keys raise with the
  nearest known name.
- A new limit has a default in the limits table in `docs/operations.md`;
  `test/options_test.exs` holds the table and the schema to each other.
- A default should be the safe choice, and the unsafe choice should have to
  be typed out (`transport: :tcp`, `anyone: true`).
- An option that would let a caller wait forever is refused.

## Before merging

Run everything in the `checks` skill, then say in the commit message that
the wire changed and what an older peer will see. Whoever upgrades the
other end reads that line.
