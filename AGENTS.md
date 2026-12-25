# Working on Tether

Tether lets two Elixir applications that don't trust each other call, cast
and watch the connection over a bad network, each answering what it wrote
a clause for. It is two nodes talking. It is not clustering, not distributed
Erlang, and not RPC: a call ends as *never sent*, *answered*, or *unknown*,
and the caller is told which.

Read this file first, then the skill for the work in front of you.

| Doing this | Read |
|---|---|
| Running the checks, or a check failed | `.claude/skills/checks/SKILL.md` |
| Touching `Casts`, `Calls`, a model or a law | `.claude/skills/proofs/SKILL.md` |
| Changing a frame, the handshake or a default | `.claude/skills/wire-change/SKILL.md` |
| Writing the README or anything in `docs/` | `.claude/skills/writing/SKILL.md` |

## The layers

One package, five layers, each in its own modules. `test/layers_test.exs`
reads the compiled code and fails when one reaches where it must not, and
when a module has no layer: a new module is given one there.

| Layer | Modules | May call |
|---|---|---|
| Said: what may be said | `Codec`, `Canonical`, `Handler` | nothing of the others |
| Rules: what must happen | `Casts`, `Calls`, `Running`, `Outbox`, `Ahead`, `Streams`, `Resume`, `Backoff`, `Listener.Registry`, `Listener.Admission`, `Listener.Addresses`, `Frame` | nothing of ours at all |
| Core: what a connection decides | `Peer.Core` | the rules, and `Codec` to ask what may be said |
| Link: what carries frames | `Transport.*`, `Authority` | nothing of the others |
| Connection: what joins them | `Tether`, `Client`, `Peer`, `Listener` (and its `Acceptor`, `Registrar` and `Budget`), `Handshake`, `Callback`, `Options`, `Telemetry`, `Watch`, `Stream.Keeper`, `Stream.Keepers`, `Application` | all four |

The rules and the core are pure functions: data in, data out, no process,
no clock, no socket, no log, no dice. The same test holds them to it, by
the calls in their compiled code. That is what lets Lean prove them and
TLA+ traces replay through them. A new rule goes there as a pure function
first; the process that uses it stays a thin shell.

The state machine is the core. `Tether.Peer.Core.handle(core, event)`
gives back the connection and a list of effects; `Tether.Peer` turns each
message into an event and does what the effects say (send, reply, start a
timer, stop a handler, close, dial, log). Don't put a decision in `Peer`
that could be a clause in the core: a decision there is one no unit test,
property or trace can reach without a socket. What stays in `Peer` is what
needs the socket, the secret or a process: dialing, the handshake and its
proofs, finding frames in the bytes that come, and starting and stopping
the inbox, the writer and the handlers under the peer's supervisor
(`Tether.Peer.Supervisor`).

## Design rules

These came out of the audit. Each one fixed a real bug or a real surprise.

- **Refuse, don't guess.** Options are checked against one schema
  (`Tether.Options`) in the caller, before anything starts: an unknown
  option raises with a suggestion, and an option given to the wrong side
  (a client option on a listener) raises. An option that is a timeout
  refuses `:infinity`; only `call/3` and `sync/2` take it, as
  `GenServer.call/3` does, since there only the caller waits. A `nil` in a
  list of secrets raises: it once turned authentication off.
- **A default lives in one place.** The schema in `Tether.Options` (or,
  for a link used alone, `Tether.Transport.Options`). Everything else
  reads the resolved options; `test/options_test.exs` fails on a
  `Keyword.get(opts, :key, default)` anywhere else.
- **Everything that can grow has a named limit.** Peers, handshakes in
  progress, waiting calls, unacknowledged casts, cast bytes, frame size, the
  send queue. A new table or queue ships with its limit, its default in
  `docs/operations.md`, and a test that hits it.
- **Logs are limited too.** A peer that misbehaves a million times writes a
  handful of lines and a count. Never log once per frame, per refusal or per
  failed handshake.
- **Nothing outlives its owner.** Every helper process is linked or
  monitored and is killed on teardown. A caller that dies has its waiting
  call removed. A test that starts something asserts it is gone afterwards.
- **Helpers are OTP processes.** No raw `spawn` in a peer: its handlers,
  dial and handshake are tasks under its own `Task.Supervisor`, and its
  writer and inbox are GenServers, all under one supervisor the peer
  starts linked, which none outlives. Each sets `hibernate_after`, so an
  idle one gives back its heap; one that handled a big frame collects at
  once.
- **Secrets stay out of sight.** `format_status` scrubs secrets and keys.
  Never put one in a log line, an error reason or an exception message.
  `secret:` and `identity:` may be a function or `{m, f, a}`, called in
  `init/1` of the process that needs them, so child specs hold only that.
  No encrypting options, no `:global`: Tether is not distributed Erlang.
- **Nothing from the peer becomes an atom.** Decoding uses existing atoms
  only.
- **Encrypted unless told otherwise.** TLS 1.3 is the default link. Plain
  TCP is `transport: :tcp`, typed out. Either end refuses to start unless it
  has a way to know the other (a secret, an identity, or checked
  certificates); `anyone: true` is the explicit way out.
- **Rotation is never an outage.** Secrets are a list, so new and old
  overlap. Certificates renew over the connection they already have. A
  change that would strand a running machine is the wrong change.
- **Every change to the wire is a new revision.** Any change to the bytes
  on the wire, the handshake's or a frame's after it, gets the next
  handshake revision, however small, and a build keeps speaking the
  revision before it for at least one release, so a peer that has not
  been upgraded yet still connects and is told what it needs to know.
  Each revision's frames are pinned in `test/revisions/N.txt` by
  `test/revisions_test.exs`; a file that exists is never edited. Once
  (#95) the wire changed under the same number, and a peer in the field
  could no longer finish a handshake or be told why. Inside a revision
  there are no compatibility shims: an old form is removed, not kept
  alongside the new one.

## Reviews

Reviewers find what they are pointed at. When a change touches the
handshake, certificates or a limit, give a fresh reader the code and the
threat, not your conclusion, and ask what breaks. Three independent reads of
this library each found things the other two missed.

No human who reviews protocols for a living has read the handshake or
`Tether.Authority` yet. Don't write a sentence in the README or the docs
that implies one has.

## Finishing

Green work goes to `main`. Say in the commit or pull request when the wire
changed, because the other end has to change with it.
