# Changelog

## Unreleased

- **Streams.** `Tether.Stream` opens ordered bytes both ways over a connection you already have, for a file or a forwarded TCP port. The other side's handler accepts or refuses in an optional `handle_stream/2`. Each side holds at most `stream_window_bytes:` (1 MB) of a stream unread, and at most `max_streams:` (32) open; calls and casts keep moving beside a busy stream. [Streams](https://github.com/loopyard/tether/blob/main/docs/streams.md) has the design and its numbers.
- **Wire revision 6.** It adds the seven stream frames and nothing else. Revision 5 is still accepted, so either end can be deployed first: two builds that speak 6 have streams, and a build that speaks 6 talks to one that speaks only 5 as before, `Tether.Stream.open/3` returning `{:error, :unsupported}`.
- **A message is not held up behind bulk bytes** (#102). On a slow link, a call or a cast beside a busy stream waited for every byte the network's buffers had already taken: 5 to 12 seconds at 100 kB/s. The writer now lets out only what the link moves in its round trip and 100 ms (or in two round trips, on a long link), and at least 20 KB, measured as it goes, for streams and big messages alike, and a call at that speed takes about 0.15 seconds. Nothing on the wire changed, and only the side that sends the bulk needs the new build. A peer written by hand has to answer every ping, as [the wire](https://github.com/loopyard/tether/blob/main/docs/wire.md) already said, or its bulk waits up to `send_timeout`.
- **A stream can outlive its connection** (#101). `Tether.Stream.open(peer, open, resume: 60_000)` opens one that waits up to that long for its connection to be made again, and carries on from the last byte the other side took. Its owner is told `:paused` and `:resumed`. It is off unless asked for, only the same id can carry it on, and `stream_resume_ms:` (60 seconds) is the longest a side will keep one. [Streams](https://github.com/loopyard/tether/blob/main/docs/streams.md) has the design.
- **A stream has its place until its handler has ended.** `max_streams:` counts a stream that is over for as long as this side's handler of it still runs, so handlers never pass the limit. After a reset a handler has 5 seconds to return, and is then killed. `Tether.info/1` says how many such places are held, as `streams_ending`, beside `streams`. Nothing on the wire changes: an open with no place is refused `:busy`, as before.
- **Wire revision 7.** It adds two frames, `keep` and `resume`, and nothing else. Revisions 5 and 6 are still accepted, so either end can be deployed first: with a peer that speaks 6, a stream opened with `resume:` is an ordinary one.
- **Every change to the wire is a new revision** (#95). Each revision's frames are pinned in `test/revisions/`, and a file there is never edited.
- **More of a connection to see** (#99), read from what it holds already and nothing on the wire. `Tether.streams/1` lists the streams open on a connection: each one's id, what it was opened with and by which side, how long it has been open, its bytes each way, its window, credit and room, and how long a `send/3` has waited for credit. `Tether.info/1` adds the other side's `address` (`{ip, port}` over TCP and TLS), the TLS session's `tls` version and cipher, when a ping was last answered (`answered_ms`) and how many are waiting for an answer (`unanswered_pings`); the last two are in `[:tether, :connection, :stats]` too. A stream's `[:tether, :stream, :open | :close]` events carry its id as `:stream`, so the two can be paired.
- **What `socket:` holds is never printed** (#96): not in a crash report, a log line or a dial error. A refused proof tells a side with a secret to check it, and a side with none that the server may expect one.

## 0.1.0

The first release.

- **Calls, casts and watches** between two Elixir or Erlang applications over one connection, in both directions. A call ends as never sent, answered or unknown, and the caller is told which. Nothing is retried or replayed.
- **Supervised ends.** `Tether.Client` dials, and dials again with backoff. `Tether.Listener` accepts, and holds every peer to named limits.
- **Handlers are function clauses.** A message no clause matches is `:not_understood`. Only plain data crosses the connection, and nothing from the other side becomes an atom.
- **TLS 1.3 by default.** Each end proves a shared secret, or shows a certificate from your own root (`Tether.Authority`, experimental). Plain TCP, Unix sockets and an in-memory link are there for networks that encrypt already, one machine, and tests.
- **An Erlang API.** `tether:call/3`, `tether:cast/3`, `tether:sync/2`, `tether:watch/1` and `-behaviour(tether).`
- **Wire revision 5.** Peers pick the highest revision and protocol version both list, so either end can be deployed first. [The wire](https://github.com/loopyard/tether/blob/main/docs/wire.md) says every byte.

Nobody who reviews protocols for a living has read the handshake or `Tether.Authority`. [Security](https://github.com/loopyard/tether/blob/main/docs/security.md) says what the tests and models establish.
