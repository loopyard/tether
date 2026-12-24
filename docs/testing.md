# Testing Tether, layer by layer

Run `scripts/check_package.sh` to try the package as a user would. It
unpacks a fresh Hex archive, installs it with `Mix.install/1`, and runs
both examples. The coffee shop must reconnect over TLS and report the
right balance. The Erlang supervisor must get `{ok, {pong, 42}}`.
CI repeats this check on Elixir 1.17 / OTP 27 and Elixir 1.20 / OTP 29.

Each layer is tested on its own, fast, before the layer above relies on
it. When something fails higher up, the fix comes with a test at the
lowest layer that can show it: a race found by an integration test that
turns out to be a wrong type gets a type check or a codec property, not
only a longer integration test.

| layer | what is checked | how | speed |
|---|---|---|---|
| 1. types | every public function's inputs and outputs | `@spec` on each, Elixir's type checker (`mix compile --warnings-as-errors`), Dialyzer (`mix dialyzer`) | at compile; Dialyzer a minute |
| 2. handler | a message no clause matches is not understood, and only that: an error deeper in the handler is the handler failing; the two sides speak the highest version both list (`handler_test.exs`) | two peers in one BEAM, and a raw client | under a second |
| 3. the seal (codec) | anything valid passes; anything else is refused; nothing crashes it | property tests over generated plain data, and hostile terms | milliseconds |
| 3a. the seal and the rules, proven | laws that hold for every input each names, not the ones a generator thought of: the check that a message is plain data never raises, for any term; the handshake's frame reader never raises, for the fields that read no atom; the canonical bytes tell types apart; and the rules a connection runs by, over every well-formed state: casts, waiting calls, handlers running, the send queue, how far bulk runs ahead, the window of a stream that outlives its connection, the listener's registry and its count of handshakes, the backoff (`laws/`). Not proved: the frame reader's atom fields, and what the plain check passes (tested) | Lean, through Lynx, which reads the compiled code itself, not a model of it | a minute and a half; needs Lean |
| 4. transport | frames whole or not at all, size caps, close after the last frame, owners; each link (`memory_test.exs`, `local_test.exs`, `listener_test.exs`); a listener keeps accepting whatever strangers do; plain TCP refused off loopback | in-BEAM sockets, Unix sockets in a private folder, sockets on loopback, a test certificate authority | seconds |
| 5. peer | call, cast, watch, versions, identity, reconnects, heartbeats; across reconnects, stops and crashes, every answer reaches its own call; one file per behaviour (`call_test.exs`, `cast_test.exs`, `watch_test.exs`, `replacement_test.exs`, `limits_test.exs`, `teardown_test.exs`, ...); streams both ways, ended, reset, refused and dropped with their connection, 256 MB each way in flat memory, and an old-revision peer (`stream_test.exs`, `stream_large_test.exs`); streams that outlive their connection, cut at random, paused, given up, closed and reset from either end, and asked for by the wrong peer (`stream_resume_test.exs`) | two peers on loopback, or in one BEAM over `:memory` when the socket is beside the point; a raw client saying what a real one never would | under two seconds |
| 5a. attacks | each attack our own reads of the code found, tried for real and failing: fake servers, relays, trimmed offers, expensive hellos, short proofs, weak secrets (`handshake_test.exs`, `versions_test.exs`, `secrets_test.exs`, `tls_test.exs`) | real sockets, TLS with a test authority | seconds |
| 5b. the hostile wire | generated frames, hostile envelopes and corrupted bytes at each step of the handshake and after it: the listener lives, no atom is made, nothing is left behind, an honest client is still served (`fuzz_test.exs`); stream frames that break the page, by hand and generated (`stream_wire_test.exs`) | real sockets to a real listener; `FUZZ_RUNS=1000` for a long soak | under a minute |
| 5c. two builds | two builds of an application, deployed at different times: a call, cast, reply and hello naming an atom only the newer one has loaded fails alone, both ways, and the connection stays up; the atom is never made on the older side (`two_builds_test.exs`) | a second BEAM started with OTP's `:peer` over its standard input and output (no distribution), running the same Tether and a module this BEAM never loads, over TLS | about a second |
| 6. faults | the network cutting, stalling and dropping at chosen moments | a proxy between peers that does so on command | seconds |
| 7. the handshake, model-checked | against someone who owns the network: no welcome, proof, ready or "replaced" accepted without the secret, none replayed, no version and no handshake revision taken out of a list and no pick changed, the largest frame each side reads not changed on the way, no relay over TLS; a peer on an older revision is never taken for a current one; over TLS a server registers a connection only once the client that finished that handshake has said `:here`; what a leaked old secret allows while a secret is being changed; and what holds with certificates and no secret (`formal/handshake`). Tied to the code: fixed vectors for the transcript and every proof, and a test that reads the model and fails when it and the code disagree on a label, what a proof covers, or the revision (`test/handshake_model_test.exs`) | a Tamarin model, with each attack it once found kept as a control that must still be found | fifty minutes |
| 8. the peer and its casts, modelled | every order two peers, their handlers and a connection that drops can run in: each call ends once, with its own answer, "never left" is never wrong, casts keep their order and are handed back, a sender that keeps to the window is never cut off, by count or by bytes, a cancel only ever stops the call it names, and a client is never told it was replaced by an older connection of its own, however late that one's handshake ends (`formal/tla`). And a stream that outlives its connection, both sides of it, wherever connections end: no byte lost or repeated, no more held than its bound, and no side left waiting. The cast rules, the table of waiting calls, the connection's life and the stream's rules are tied to the code: traces the models generate are replayed through `Tether.Casts`, `Tether.Calls`, `Tether.Resume` and `Tether.Peer.Core` (what a peer decides, as a pure function), step by step (`test/conformance_*`), and broken copies of the code are shown to be caught. The peer's process around that core (sockets, timers, the handshake) is tested, not modelled | TLA+ models checked by TLC, with old bugs kept as controls, and every action shown to fire | thirty-five minutes |

Layers 2 to 6 run on every `mix test`. CI runs every layer, each as a
job of its own (`.github/workflows/ci.yml`), and the long fuzz nightly.
On your machine, 3a is `MIX_ENV=laws mix test`, which needs Lean
(`lake` on the path; `mix test` does not); 7 and 8 are
`formal/handshake/run.sh` and `formal/tla/run.sh`.

The proofs are of models, except 3a: Tamarin and TLC check what the
model says, and a model can be wrong about the code. So each model
keeps a bug the code once had, and must find it; and what a model
finds becomes an ordinary test at the layer it belongs to. Three bugs
came this way: two refusals a stranger could forge (7, now
`replacement_test` "a bare :replaced written to a live connection…"), and two things Lean could not prove because they
were false (a size past 32 bits, a bound below zero). The model of a stream that outlives
its connection found three before it was released: what was read while a
leg was opening was never said, and the sender waited for ever; a side
that had been reset took the next hello for a lie; and a leg ended by one
side before the other had said its last word ended a finished stream
`:disconnected`. Four more Lean
found false, now fixed, are tests in `test/laws_found_test.exs` (spec
P5).

A flaky test is a failure: find which layer it belongs to before
loosening anything. (The first one was a test asking a busy machine to
answer in 300 ms. The fix was the test's timing, at layer 5, and the
silence test kept its tight timing on purpose.)
