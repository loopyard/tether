# Streams: ordered bytes over a connection you already have

A stream is an ordered, two-way flow of bytes between the two ends of a
Tether connection: what one might call a port or a channel. It rides the
same socket, the same TLS session and the same identity as the calls and
casts on that connection. Neither end dials anything new, and nothing is
proven twice. It is for what doesn't fit in a message: a file, a
database dump, a TCP connection forwarded from one machine to the other.

It is called a stream, not a port, because `Port` in Erlang and Elixir is
an operating system process, and a port is also a TCP port number.

## Copy a file

The side that has the file opens a stream and writes into it. The other
side's handler accepts it by returning what to do with it.

```elixir
# The sender
{:ok, stream} = Tether.Stream.open(hq, {:upload, "report.pdf"})
File.stream!("report.pdf", 65_536) |> Enum.into(stream)
:ok = Tether.Stream.close(stream)

# The receiver's handler
@impl true
def handle_stream({:upload, name}, _peer) when is_binary(name) and byte_size(name) <= 255 do
  path = Path.join("/srv/uploads", Path.basename(name))
  {:accept, fn stream -> Enum.into(stream, File.stream!(path)) end}
end
```

A `Tether.Stream` is `Enumerable` (the bytes as they come, until the
other side closes its end) and `Collectable` (each item written in
order). `close/1` ends this side's direction; the other side's reads end
in `:eof`. A stream that ends any other way (reset, the connection lost)
raises `Tether.Stream.Error` in an `Enum` function, so a copy cut short
is never taken for a whole one.

## Forward a TCP connection

```elixir
# For each connection accepted on a local port (listening with
# `exit_on_close: false`, so a socket half closed can still be written):
# socket to stream in a task, stream to socket here. Each direction ends
# by itself, and the stream's owner returns once both have.
def forward(socket, peer, port) do
  {:ok, stream} = Tether.Stream.open(peer, {:tcp, port})
  sending = Task.async(fn -> pump(socket, stream) end)
  Enum.each(stream, &:gen_tcp.send(socket, &1))
  :gen_tcp.shutdown(socket, :write)
  Task.await(sending, :infinity)
end

defp pump(socket, stream) do
  case :gen_tcp.recv(socket, 0) do
    {:ok, bytes} ->
      :ok = Tether.Stream.send(stream, bytes)
      pump(socket, stream)

    {:error, _closed} ->
      Tether.Stream.close(stream)
  end
end
```

The other end connects to the port in its handler and does the same the
other way round. Both examples are run by `test/stream_test.exs`.

## The API

| | |
|---|---|
| `open(peer, open, timeout \\ 5000)` | `{:ok, stream}` once the other side's handler accepted it |
| `open(peer, open, timeout: 5000, resume: 60_000)` | the same, and the stream waits up to 60 seconds for its connection to be made again (9, below) |
| `send(stream, iodata, timeout \\ 5000)` | `:ok` once every byte is within the window and handed to the connection |
| `recv(stream, timeout \\ 5000)` | `{:ok, bytes}`, whatever has come; `:eof` once the other side closed |
| `close(stream)` | this side sends no more; the other side reads to `:eof` |
| `reset(stream, reason \\ :reset)` | both directions end now; the other side is told `{:reset, reason}` |
| `controlling_process(stream, pid)` | hand it to another process |
| `Tether.streams(peer)` | the streams open on a connection: bytes each way, window, credit, and how long a send has waited for credit |
| `handle_stream(open, peer)` in `Tether.Handler` | `{:accept, fun}`, run with the stream in a process of its own, or `{:refuse, reason}` |

## Carry on over a poor link

A long transfer over a link that drops starts again from nothing each
time, unless the stream is opened to wait for the next connection:

```elixir
{:ok, stream} = Tether.Stream.open(hq, {:upload, "report.pdf"}, resume: 60_000)
File.stream!("report.pdf", 65_536) |> Enum.into(stream)
:ok = Tether.Stream.close(stream)
```

The connection ends and is made again, and the copy goes on from the
last byte the other side took: nothing lost, nothing twice. Neither the
code above nor the handler that takes it changes. If no connection comes
within the minute the stream ends as any other does, with
`:disconnected`. How it works is [below](#9-a-stream-that-outlives-its-connection).

## The decisions

### 1. The model: a socket inside the connection

Either end opens a stream with a small term saying what it is for, the
*open*. It is plain data, sent as bytes of its own, and matched by the
other side's `handle_stream/2` clauses exactly as a call's message is
matched by `handle_call/2`: a clause that matches decides, and no clause
is a refusal, `{:error, {:refused, :not_understood}}`. A refusal carries
a reason, plain data, which the opener is given.

Once accepted, bytes flow both ways, in order, each direction ending on
its own (`close/1`, a half-close, as `:gen_tcp.shutdown(socket, :write)`)
or both at once (`reset/2`, an abort with a reason).

A stream lives inside one connection and dies with it. Nothing is
resumed or replayed on the next connection: a higher layer resumes, as a
file copy would by asking for the bytes from an offset it kept. Who the
other end is, and what it may do, is the connection's: the stream has no
handshake of its own.

### 2. The Elixir shape: passive, like a socket in `active: false`

What `open/3` returns is a handle, `%Tether.Stream{}`, and the process
that opened it (or whose handler accepted it) owns it, as a socket's
controlling process does. Data is taken with `recv/2`, never pushed into
a mailbox.

The choice was between that and the `active: :once` messages of
`:gen_tcp` and `:ssl` (`{:tether_stream, stream, {:data, bytes}}`).
Passive won because:

- **Reading is what grants credit.** The window (3, below) opens again
  as bytes are taken. With `recv/2` "taken" means read by the
  application; with messages it would mean "in a mailbox", which is the
  unbounded buffer flow control exists to prevent, unless every message
  were re-armed by hand.
- **`Enumerable` and `Collectable` fall out of it.** A file copy is
  `Enum.into/2` each way.
- **A proxy is one process per direction**, which is how `:gen_tcp`
  proxies are written anyway, and which cannot deadlock: `send/3` may be
  called from any process, so one process writes while another reads.
- **Active mode can come later without a wire change.** It is a choice
  of how one side delivers bytes, not of what crosses.

One message does arrive unasked: when a stream ends abnormally (reset by
the other side, or its connection lost) and not by its owner's own
`reset/2`, the owner is sent `{:tether_stream, stream, {:closed,
reason}}`, once, so a process that holds a stream and is not reading it
hears that it is gone. A stream that ends cleanly, both directions
closed, sends nothing.

### 3. Flow control: a window of 1 MB a stream, opened on reading

Each side says how many bytes of each stream it will hold unread, its
*window*: `stream_window_bytes:`, 1 MB by default, in the open and the
accept. A sender never has more than the window outstanding. The
receiver opens it again as the application reads: once it has read half
a window since it last said so, it sends a credit for what was read.
Data past the window closes the connection as `:overloaded`, as casts
past their window do.

Why 1 MB and half of it: data goes in frames of 64 KB, the part size
messages use, so a window is 16 frames and a credit is sent every 8. A
sender with credit for half a window keeps the link busy while the credit
for the other half is on its way, so one stream moves at about a window
per round trip: 1 MB per 100 ms is 10 MB/s on a long link, and far more
on a short one. Larger windows go faster on long links and cost memory
on every stream; `stream_window_bytes:` is the knob.

`send/3` returns once all its bytes are within the window and handed to
the connection's writer: **accepted by this side, not delivered**, as
`cast/3`'s `:ok` is. It waits for credit for up to `timeout`. Past it,
some of the bytes may have gone and some not, so the stream can't be
trusted to be whole: it is reset (`:timeout`), and `send/3` returns
`{:error, :timeout}`. Only one `send/3` may wait on a stream at a time,
and one `recv/2`; another is `{:error, :busy}`.

### 4. Fairness: messages first, streams by turns

One TCP connection carries everything, so the writer decides what goes
next. A call, a cast, a reply, an acknowledgement or a ping is written as
soon as the writer takes it. Between two of them goes one piece, 64 KB
at most and 2 KB on a slow link, of whatever is bulk: a message in parts, or a frame of a
stream, the streams taking turns. So no stream waits for another to
finish.

A piece that has been written can't be overtaken: it waits in the
socket's buffer and the network's, and those hold megabytes. On a slow
link that is seconds, and a call written after them waits them out. So
the writer keeps bulk back, and lets out only so much at a time:

> **A message waits behind at most 16 KB of bulk, or what the link moves
> in its round trip and 100 ms more, whichever is greater.** (200 ms
> more, where the round trip is that long.)

At 100 kB/s that is 16 KB, a sixth of a second. At 1 MB/s with a round
trip of 200 ms it is 400 KB, twice what such a link holds, which is what
it takes to keep it full.

One rule does this. The writer has a ping sent after some of the bulk,
and since frames keep their order, its pong says that all of the bulk
before it has arrived. A pong is *in time* if it comes no later than one
with no bulk ahead of its ping would, and those 100 to 200 ms more. One in
time raises the limit to as much as would still have been; a late one cuts
it to as much as would have been. A connection starts at 16 KB, and never
goes under it. Any peer answers pings, so the other side needs no new
build.

How long a ping takes with no bulk ahead of it is asked before the first
bulk of a connection, which costs that one round trip, and again every ten
seconds or more: the writer lets all of the bulk land and sends a ping on
its own. While the pipe empties and fills again the stream moves less,
which costs it a few per cent.

Where the bound is not exact:

- With bulk going both ways, each side's pongs wait behind the other's
  bulk. A message can then wait up to half a second more, and the two
  directions share the link unevenly: one can be left with a small part of
  its speed for as long as both go on.
- Pongs that are late for a reason of their own make the link look slower
  or longer than it is. With a pause of 200 ms every two seconds the stream
  keeps over 80% of the link and up to 2.5 times the bound is ahead of a
  message. With four pongs in five late, by up to 300 ms, it is up to four
  times, and the stream moves at between 4% and 65% of the link.
- Where other traffic keeps the network's own queue full, a message waits
  that queue out whatever is done here, and a stream gives way to that
  traffic rather than add to it.
- A link that slows still holds what was right for it before.

A round trip of more than 200 ms is longer than the slack, so the limit
grows slowly there: at 1 MB/s and 600 ms a stream moves at an eighth of the
link in its first ten seconds, and at somewhat under half of it later.

This never ends a connection. With no pong for `send_timeout`, bulk
goes without waiting for one until the next comes: on a slow link that is
moving, a pong can take that long. If the other side has stopped, the
socket fills, and a write it does not take in `send_timeout` ends the
connection as any other does.

Streams take no more than half of `max_send_queue_bytes:` of the send
queue (4 MB by default): past that a `send/3` waits for the writer, as
it waits for credit, and a call or cast still has the other half before
it is `:busy`.

TCP's own head-of-line blocking stays: a lost packet holds up every
stream and every message on the connection until it is sent again. A
stream that must not wait on the others belongs on a connection of its
own.

Bounds, each a named option with a default in
[operations.md](operations.md): `max_streams:` (32) open on a
connection, opened by either side; a stream's data in frames of 64 KB or
the other side's `max_frame_bytes:`, if that is smaller; `stream_window_bytes:`
(1 MB) held unread for each, so at most 32 MB a connection. On a
listener, the window of every stream a client opens is taken from
`max_listener_bytes:` while the stream is open; past it the stream is
refused `:busy`.

### 5. The wire: revision 6

Streams are seven frames that revision 5 doesn't have. A peer that
speaks only revision 5 could not read them, so they are **revision 6**,
and this build speaks 5 and 6. Two builds that both speak 6 use it; with
a peer that speaks only 5 the connection is revision 5, exactly as
before, and `open/3` returns `{:error, :unsupported}` without sending
anything. The handshake itself is the same in both revisions: revision 6
adds frames after it, and nothing to the hello.

| Frame | From | |
|---|---|---|
| `{:open, id, open, window}` | the opener | `open` the ETF bytes of the open term; `window` its own window |
| `{:accept, id, window}` | the other side | its window |
| `{:refuse, id, reason}` | the other side | `reason` the ETF bytes of a term |
| `{:bytes, id, bytes}` | either | 1 to 65,536 bytes of the stream, within the window |
| `{:credit, id, n}` | either | `n` more bytes may be sent to it |
| `{:end, id}` | either | it sends no more on this stream |
| `{:reset, id, reason}` | either | the stream is over, both ways; `reason` the ETF bytes of a term |

Ids are the opener's: a client numbers its streams 1, 3, 5, ..., a
server 2, 4, 6, ..., each bigger than the last, up to 2^31 - 1, never
used twice on a connection. A new connection starts again.

What a receiver does with what it doesn't expect:

| What arrives | Then |
|---|---|
| any stream frame on a revision 5 connection | closes, `:not_an_envelope`, as revision 5 always did |
| an open with an id of the other side's parity, not above its last, or past 2^31 - 1; or a `window` that is not 1 to 2^31 - 1 | closes, `:not_an_envelope` |
| an open while `max_streams` are open | refused `:busy`, and stays up |
| any frame for an id that was never opened | closes, `:not_an_envelope` |
| any frame for a stream that is over (it was reset, or finished) | ignored: the two ends cross, and a frame on its way when a reset left is honest |
| `bytes` past the window | closes, `:overloaded` |
| `bytes` or `end` after that side's `end`, an empty `bytes`, a credit that is not 1 to 2^31 - 1 or that makes the window more than 2^31 - 1, an `accept` or `refuse` for a stream not waiting for one | closes, `:not_an_envelope` |

None of these crashes anything: each is a clause of the connection's
pure core (`Tether.Peer.Core`), and the listener and every other
connection go on. Stream data is opaque bytes, never decoded. The open
and the reasons are terms, decoded where they are used (the handler's
process, the caller), with `[:safe]`, checked to be plain data, and
bounded by `max_frame_bytes:`, as a message is.

`test/revisions/6.txt` pins every frame of revision 6, and
`test/revisions/5.txt` still holds for revision 5. Revision 7 adds two
frames, for streams that outlive their connection (9, below).

### 6. The handler: an optional `handle_stream/2`

```elixir
@callback handle_stream(open :: term(), Tether.Handler.peer()) ::
            {:accept, (Tether.Stream.t() -> term())} | {:refuse, reason :: term()}
```

It runs in a process of its own, as a call's handler does, so it can
take its time to decide, and given the open and the `peer` (its id, its
hello, the version). `{:accept, fun}` accepts, and `fun` is run with the
stream in the same process, which owns the stream: when it returns, the
stream is closed as its owner ending (7, below). `{:refuse, reason}`
refuses with a reason the opener is given. A handler without
`handle_stream/2`, or none at all, refuses every stream
`:not_understood`, so existing handlers are untouched. Either side may
open, so a client's handler takes streams from its server the same way.

A handler that raises is `{:refused, :raised}`; one that returns
anything else is `{:refused, :bad_reply}`.

### 7. Lifecycle: the owner, the connection, and telling

| What happens | The stream |
|---|---|
| the owner returns or exits normally | this side's direction is closed (the other side reads to `:eof`); if the other direction is still open it is reset, `:closed` |
| the owner crashes | reset, `:owner_down` |
| `open/3` times out | reset, `:timeout`; the other side's handler may have started, and is stopped |
| the connection ends, and it was opened without `resume:` | over: waiting calls return `{:error, :disconnected}`, the owner is told `{:closed, :disconnected}`, and a handler's process is stopped, as a call's is |
| the other side resets | waiting and later calls return `{:error, {:reset, reason}}`, after whatever had already come; the owner is told |

**A stream has its place until its handler has ended.** It counts in
`max_streams:` while it is open, and after that for as long as this
side's handler of it still runs, however it ended. So the other side
never has more handlers running here than it may have streams open. An
opener that finds every place taken is refused `:busy`, and can try again
once a handler has returned. (A handler that returns to end its stream
frees the place before the other side reads the end. One that calls
`close/1` and goes on has it until it returns.)

After a reset, by either side, a handler has 5 seconds to read what had
come and return. One that uses the stream finds out at its next call, or
from the message `{:tether_stream, stream, {:closed, reason}}`. One still
running then is killed, so a stuck handler can't keep its place from the
streams after it. A handler that gave its stream away with
`controlling_process/2` is not told of the reset, which goes to the new
owner, and is still killed after the 5 seconds.

The kill can't be trapped: `Process.flag(:trap_exit, true)` doesn't stop
it, and an `after` block doesn't run. Cleanup that may take longer than 5
seconds belongs in a process of your own that is not linked to the
handler and monitors it.

A handler whose stream ended well is not hurried: it runs to its own end,
and has its place until then (on a client, through the next connection
too).

So no byte is lost without its owner being told the stream did not end
well: a read ends in `:eof` only if the other side closed its direction
and every byte before it was read.

Telemetry: `[:tether, :stream, :open]` when a stream is accepted, and
`[:tether, :stream, :close]` when it is over, with its duration, its
bytes each way and why it ended. A refused open is `[:tether, :refused]`
with `what: :stream`, and a stream not opened at this side's own
`max_streams` is `[:tether, :busy]` with `what: :stream`.

### 8. Security

- **Limits are checked before anything is held.** An open past
  `max_streams`, or past the listener's budget, is refused with a frame
  and costs a few words. Opens are numbered and the numbers only grow, so
  an open can't be replayed to take a slot twice.
- **A peer can't make this side buffer more than it granted.** The
  window is this side's to say, and data past it closes the connection.
- **No term from the other side is decoded where it could hurt.** Data
  is bytes. The open and the reasons are decoded in the process that uses
  them, safely, as messages are, never in the connection's process.
- **Nothing of a stream is logged.** Not its data, not its open, not
  its reasons, and, since #96, no option value: a refused open is a
  telemetry event with its reason's name.

## What it costs, measured

`bench/streams.exs`, not run by CI: both ends in one BEAM on one laptop
(10 schedulers), on loopback, with a load average near 120 from other
work, so treat the numbers as rough. 256 MB from client to server; each
rate is the median of three runs.

| | TLS 1.3 | TCP |
|---|---|---|
| One stream | 790 MB/s | 1,925 MB/s |
| Eight streams at once | 831 MB/s | 1,925 MB/s |
| Calls of 512 KB, one at a time | 611 MB/s | 1,274 MB/s |
| Casts of 512 KB, then a sync | 729 MB/s | 1,984 MB/s |

A stream moves bytes as fast as casts do, and needs no piece to fit in a
frame or a message to hold it whole. Calls wait a round trip each.

The time a small call takes, while the 256 MB cross:

| | TLS 1.3 | TCP |
|---|---|---|
| Alone | 0.08 ms (p99 0.17) | 0.08 ms (p99 0.16) |
| Beside one stream | 1.22 ms (p99 1.73) | 0.52 ms (p99 0.72) |
| Beside the same bytes as casts | 1.39 ms (p99 2.41) | 0.81 ms (p99 1.74) |

On a link with a speed, what counts is what is already on its way. A
proxy that passes bytes on at a set rate, with a round trip and a 1 MB
queue of its own, one stream filling it, and a small call every 100 ms;
before is the same build without the bound above:

| The link | Stream, before | after | Call, before (median, worst) | after |
|---|---|---|---|---|
| 100 kB/s, 40 ms | 105 kB/s | 97 kB/s | 6,627 ms, 6,627 ms | 137 ms, 161 ms |
| 500 kB/s, 40 ms | 500 kB/s | 492 kB/s | 1,981 ms, 2,013 ms | 92 ms, 106 ms |
| 1 MB/s, 200 ms | 1,004 kB/s | 939 kB/s | 947 ms, 949 ms | 292 ms, 520 ms |
| 5 MB/s, 20 ms | 5,002 kB/s | 4,965 kB/s | 109 ms, 185 ms | 69 ms, 109 ms |
| 10 MB/s, 100 ms | 6,880 kB/s | 6,686 kB/s | 142 ms, 151 ms | 110 ms, 152 ms |
| 50 MB/s, 2 ms | 50,556 kB/s | 50,557 kB/s | 13 ms, 15 ms | 13 ms, 19 ms |

These are seconds 4 to 12 of a connection, over TCP; over TLS they are the
same within a few per cent. Between two network namespaces on Linux, with
the kernel's own rate, delay and 1 MB queue in place of the proxy, a call at
100 kB/s took 7,076 ms before and 160 ms after. With bulk going both ways
there it took 390 to 460 ms, and on that link and two faster ones the slower
direction moved between a tenth and nine tenths of what the other did.

`test/bulk_test.exs` measures it on every run, at 100 kB/s over TCP and
TLS.

Memory stays flat: `test/stream_large_test.exs` sends 256 MB each way,
made as it goes and read as it comes, and the node's binaries grow by
about 2 MB, a peer's heap by under 64 KB.

### 9. A stream that outlives its connection

`resume: ms` when opening asks for a stream that waits up to `ms` for its
connection to be made again. It is off unless asked for, and a stream
without it is exactly what it was.

**One stream, a leg on each connection.** Such a stream is kept by a
small process on each side, which is what its `Tether.Stream` names and
which is there when the connection is not. It runs over ordinary streams,
one on each connection, a *leg*. So everything above holds of a leg as
it is: its window, its turn among the others, its place in
`max_streams:`.

**Offsets decide where it carries on.** Every byte has a number, counted
from the stream's first. A leg begins with each side saying how many it
has received, and the other sends from there. What was on its way when
the connection ended is sent again, and what had arrived is not.

```text
writer                                  reader
  | -- bytes 0 to 700,000 --------------> |  received 400,000 when
  x        the connection ends            x  the connection ended
  |        another is made                |
  | <------------- "I have 400,000" ----- |
  | -- bytes 400,000 to 700,000 --------> |
```

**The sender keeps what it can't be sure of, and no more than a window.**
A byte is let go when the other side says its application has read it.
Until then it counts against the window, so a `send/3` past the window
waits, connected or not, as it does for any stream. While it is paused
each side holds at most a window unread and a window sent: with the
default of 1 MB, 2 MB a stream on each side, for however long the pause.
Connected, the leg has a window of its own besides, as any stream does:
3 MB. The window is the smaller of the two sides'.

**Who may carry it on.** Only the peer that opened it: the same id, given
by `authenticate:` after the same handshake, with a key of 16 random
bytes that only the two ends have seen. Another id that sends the right
key is told what one that made it up is, `:gone`, and the stream goes on
waiting for its own. A listener without `authenticate:` can't tell one
peer from another, so it keeps no stream, and one opened with `resume:`
there ends with its connection.

**What each end is told.** The calls stay as they are and wait: a
`send/3` or `recv/2` with time left returns when the stream carries on.
The owner hears of the pause, in messages like the one it already gets
when a stream ends badly:

| Message to the owner | When |
|---|---|
| `{:tether_stream, stream, :paused}` | the connection ended, and the stream waits for another |
| `{:tether_stream, stream, :resumed}` | it carries on |
| `{:tether_stream, stream, {:closed, :disconnected}}` | the time ran out: it is over, as any stream is whose connection ended |

An owner that ignores them loses nothing. Telemetry has the same two
moments, `[:tether, :stream, :pause]` and `[:tether, :stream, :resume]`,
with the bytes held and how long the pause was.

**How long, and what is left after.** The wait is the shortest of what
the opener asked for and each side's `stream_resume_ms:` (60 seconds;
0 keeps none). Each pause has the whole of it. Past it both sides end
the stream, `:disconnected`: waiting calls are told, a handler still
running is stopped, and everything held is let go. So is it when the
client or the listener stops. What is remembered of a stream that ended
cleanly is its key, to answer a peer that missed the last word: for each
id as many as `max_streams:`, for the last 1,024 ids.

**Its handler counts.** The stream has its place in `max_streams:` until
its handler has returned, so a peer that opens and resets in a loop is
refused `:busy` and never has more handlers running than streams. The
kept streams of an id are counted apart from the ordinary ones of its
connection, so an id that is back while its kept streams still wait can
have both: up to twice `max_streams:` handlers. A handler still running
after a reset is stopped once a pause's time has passed (at least the 5
seconds of any stream); one whose stream ended cleanly runs to its own
end.

| While it is paused | Then |
|---|---|
| a `send/3` waits for room | it goes on waiting, and finishes on the next leg; past its timeout the stream is reset, as always |
| bytes had arrived and were not read | they are read as if nothing had happened |
| a side calls `close/1` or `reset/2` | it returns `:ok`, and the other side hears on the next leg, after the bytes before it |
| the owner exits or crashes | as in 7: the other side hears on the next leg |
| everything had crossed, and only the other side's last word is missing | it is asked for on the next leg; if none comes, or the other side has forgotten the stream, nothing is lost: what came is read, then `:eof` |
| a side resets the stream when the other knows that everything has crossed | the reset is answered and changes nothing there: a clean end stays one |
| the connection ends again before both sides have spoken | nothing is lost by it: the next leg starts from the same offsets |
| the last frames of the connection that ended are read after the next is up | they are let go: a stream never goes back to an older connection, and has one leg on each |
| the other side comes back as a build that speaks only revision 6 | it can't be asked, so the stream waits out its time and ends |

**With an older peer.** The frames that open a leg are revision 7. On a
connection of revision 6 `resume:` is let go of: the stream opens as any
other, and ends with its connection. On revision 5 there are no streams,
and `open/3` says `:unsupported` as before. Either end can be deployed
first.

**What it is not.** It is not a stored file. A stream lives as long as
the two programs do: a client that restarts has no memory of it, and the
handler on the other side gives up when the time runs out. A copy that
must survive that asks the other side how much it has and opens a new
stream from there.

### Deploy streams that carry on

- **In any order.** Revision 7 speaks to 6, and to 5. `resume:` does
  something only once both ends run a build that speaks 7; until then the
  stream opens as an ordinary one and ends with its connection.
- **Restarting either program ends its streams.** They are held in
  memory. The end that restarted has none, so the other asks to carry on,
  is told `:gone`, and its owner `{:closed, :disconnected}`. Deploying a
  listener does this to every stream it keeps, so a sender that must
  finish opens another, from what the other side says it has.
- **Several instances behind one address need the same one each time.**
  A stream is kept by the listener that took it. A reconnect that a load
  balancer sends to another instance is told `:gone`. Route by client, or
  give each instance an address of its own.
- **Going back to revision 6 leaves paused streams waiting.** An older
  build can't be asked for them, so the end that still runs the newer one
  keeps each until its time runs out, then says `:disconnected`. Set
  `stream_resume_ms:` no longer than you would want that to be.
- **Count three windows a stream.** Connected, each side holds up to
  three times `stream_window_bytes:` for each kept stream, and two while
  it is paused. A listener takes all three from `max_listener_bytes:`,
  and refuses `:busy` past it: at the defaults (1 MB, 1 GB) that is about
  340 kept streams across all its clients. An id can have `max_streams:`
  of them (32), so 96 MB. Lower the window where many clients keep
  streams.

The rules are data (`Tether.Resume`). A TLA+ model of both sides and
their legs says that nothing is lost, repeated or left waiting, wherever
connections end, and its traces are replayed through the code
([testing.md](testing.md)).
