# Moving a folder: whole, or not at all

A photographer's laptop holds a working folder, `album`: notes, a script,
a link, and some gigabytes of raw pictures. It is to continue on the
studio's machine. The two already talk over Tether, the laptop dialing
the studio, on a hotel's Wi-Fi.

Half a folder is worse than none: a program started in it would run on
files that are not there. So the studio's disk ends in one of two states,
whatever the link does: `album` is there, every byte of it, or nothing
is.

This is a worked example, not part of the library. The code is
[`examples/move.ex`](https://github.com/loopyard/tether/blob/main/examples/move.ex),
about 640 lines with its comments. `elixir examples/move.exs` runs both
ends on loopback, and `test/move_example_test.exs` runs every claim on
this page over TLS, with the link cut on purpose.

It needs a build with streams that carry on (wire revision 7) on both
ends. With a peer that speaks revision 6 the example still moves
folders, and a cut ends the move, as
[the section on drops](#when-the-connection-drops-the-stream-waits-and-carries-on)
says.

## Three things cross, and each is what Tether already has

```
 laptop                                              studio
   │── call   {:plan, "album", files, bytes} ──────►│ a name that is free? room?
   │◄─────────────────────────────── :ready ────────│
   │                                                │
   │── stream {:move, "album"}, resume: 60 s ──────►│ accepted
   │── bytes, bytes, bytes ... ────────────────────►│ written into .album.moving-3f9c…
   │── the end: counts and a hash ─────────────────►│ checked, then one rename
   │                                                │
   │◄── cast  {:verdict, "album", {:placed, sha}} ──│
   │◄── the stream's end ───────────────────────────│
```

| What crosses | Tether's | Why that one |
|---|---|---|
| The plan | a call | It is a question, and the laptop needs the answer before it sends a byte. |
| The folder | one stream, opened with `resume:` | It doesn't fit in a message, a stream makes a fast sender wait for a slow reader, and this one carries on when the connection is made again. |
| The verdict | a cast | It is small, it is data a clause can check, and it says which part it is about. |

Nothing is dialed and nothing is proven a second time: all three ride
the connection the laptop already has, its TLS session and its identity.

## The plan is a call: count first, and change nothing

The laptop walks the folder once without reading a file (`lstat` only),
and asks.

```elixir
%{files: files, bytes: bytes} = Move.Folder.survey(folder)
{:ok, :ready} = Tether.call(studio, {:plan, "album", files, bytes})
```

The studio answers from its own disk and its own limit, and changes
nothing.

```elixir
def handle_call({:plan, part, files, bytes}, peer)
    when is_binary(part) and is_integer(files) and files >= 0 and is_integer(bytes) and
           bytes >= 0 do
  cond do
    not Pack.part?(part) -> {:no, :bad_name}
    File.exists?(Path.join(peer.assigns.root, part)) -> {:no, :taken}
    bytes > peer.assigns.max_bytes -> {:no, :too_big}
    true -> :ready
  end
end
```

A plan saves a wasted hour: a move that can't end well is refused before
the first gigabyte leaves. It is not what keeps the studio safe. A
laptop may skip it or lie in it, so the studio checks every one of these
again while it unpacks, and the test opens a stream without a plan to
show the unpack stops at `max_bytes` just the same.

A call's ends are the ones the README lists. `{:error, :disconnected}`
means the plan never left, and since a plan changes nothing, asking
again is safe after any of them.

## The folder is one stream of entries

`:erl_tar` wants a file, or the whole archive as one binary. A pack here
is made as it is sent and checked as it arrives, so it is a format of
its own, small enough to read in a table. Before compression:

| Entry | Bytes |
|---|---|
| the start | `"FOLDER1\n"` |
| a folder | `1`, name |
| a file | `2`, `mode::32`, `size::64`, name, then `size` bytes |
| a link | `3`, name, target |
| the end | `0`, `files::64`, `bytes::64`, `sha::32 bytes` |

A name is `length::16` and that many bytes, relative to the folder, and
a folder comes before what is in it. The end counts what was sent and
carries the SHA-256 of every byte before it.

The laptop walks, compresses with zlib's deflate, and keeps a running
hash of what went in:

```elixir
defp emit(s, data) do
  packed = :zlib.deflate(s.z, data)

  if IO.iodata_length(packed) > 0 do
    case s.out.(packed) do
      :ok -> :ok
      {:error, why} -> throw({:stop, why})
    end
  end

  %{s | sha: :crypto.hash_update(s.sha, data)}
end
```

`s.out` is `Tether.Stream.send/3` in a move, and a list in a test:
`Move.Folder` knows nothing of Tether. That is worth keeping. The format
and its checks are tested without a connection, in milliseconds.

`pack/2` hands over everything except the end, and returns the end to
its caller:

```elixir
{:ok, sent, tail} = Move.Folder.pack(folder, &Tether.Stream.send(stream, &1, timeout))
```

Until `tail` is sent, the studio holds nothing it can take for a whole
folder. That one line is where "certainly not placed" turns into "ask
the studio", and the rest of this page leans on it.

## A fast disk waits for a slow one, and memory stays at a few windows

Nothing in the example limits its own speed or its own memory, and it
needs neither. `send/3` returns once its bytes are within what the
studio said it will hold unread, 1 MB by default
([streams.md](streams.md), decision 3). When the studio's disk is the
slow one, its `recv/2` falls behind, the window fills, `send/3` waits,
and the laptop stops reading its own disk.

So a 40 GB folder is in memory as one 64 KB read on the laptop, zlib's
state on each side, and what Tether holds of the stream. For a stream
that carries on that is at most three windows a side while connected
and two while it waits, 3 MB and 2 MB at the default
([streams.md](streams.md), decision 9): what is unread, and what was
sent and is not yet known to be read, which is what lets it carry on.

`test/stream_large_test.exs` measures a stream's memory: 256 MB each
way, and the node's binaries grow by about 2 MB. This example adds a 64
KB buffer and a zlib context to each end, and was not measured on its
own.

Calls and casts share the connection with the pack and are not held up
by it. The writer lets bulk out a little at a time, so a message waits
behind at most 20 KB of the pack, or what the link moves in its round
trip and 100 ms more, whichever is greater
([streams.md](streams.md), decision 4). A `{:plan, ...}` for the next
folder is answered while this one crosses, on a slow link too.

## Nothing is in place until the end checks out

The studio never writes where the folder is to go. It writes into a
hidden folder beside it, on the same disk:

```
studio/
  .album.moving-3f9c21d07a4e/     written here, entry by entry
  album/                          appears in one rename, or never
```

```elixir
verdict =
  try do
    with :ok <- File.mkdir(hidden),
         {:ok, got} <- Folder.unpack(fn -> Stream.recv(stream, @quiet) end, hidden, max),
         :ok <- place(root, part, hidden, got.sha) do
      {:placed, got.sha}
    else
      {:error, why} when is_atom(why) -> {:not_placed, why}
    end
  after
    File.rm_rf(hidden)
  end
```

`unpack/3` is `{:ok, got}` only if the stream ended in `:eof`, the end
entry came, and its counts and hash are the ones counted and hashed
here. Then `place/4` is one `File.rename/2`, which a file system does
entirely or not at all. Every other way out of that `with` removes the
hidden folder: the link staying away, a reset, a full disk, a byte changed on the way,
a sender that goes quiet for 90 seconds.

The laptop is not trusted with the studio's disk. A name that is
absolute or has `..` in it is refused. So is an entry whose folder did
not come before it, which is how nothing is ever written through a link
the pack made a moment earlier. So is a name that comes twice, a file
past `max_bytes`, and anything after the end. Compressed bytes are
inflated a piece at a time (`:zlib.safeInflate/2`), so a few kilobytes
that inflate to gigabytes are stopped by `max_bytes` and never held.

### The unpack runs in a process of the application's own

A handler's process is stopped the moment its connection ends, with no
chance to run an `after`. Tether's handler docs say so: hand work that
must not stop halfway to a process of your own. So `handle_stream/2`
accepts, and gives the stream away:

```elixir
def handle_stream({:move, part}, peer) when is_binary(part) do
  if Pack.part?(part),
    do: {:accept, &hand_over(&1, part, peer)},
    else: {:refuse, :bad_name}
end

defp hand_over(stream, part, peer) do
  {:ok, pid} =
    Task.Supervisor.start_child(peer.assigns.unpacks, fn ->
      receive do
        :yours -> take(stream, part, peer)
      after
        5_000 -> :never_given
      end
    end)

  :ok = Stream.controlling_process(stream, pid)
  send(pid, :yours)
end
```

The task lives under the studio's own `Task.Supervisor`. While the
connection is away its `recv/2` waits. If the connection is not made
again in time, `recv/2` returns `{:error, :disconnected}`, and the task
cleans up and exits in its own time.

One thing can still leave a hidden folder behind: the whole program
stopping, or the power going. `Move.Studio.sweep/1` removes them, and
the studio calls it before its listener starts, when no unpack can be
running.

## The verdict is a message, and says which part

```elixir
with {:not_placed, why} <- verdict, do: Stream.reset(stream, why)
laptop = {:via, Tether.Listener, {peer.assigns.listener, peer.id}}
Tether.cast(laptop, {:verdict, part, verdict})
```

The verdict goes to the laptop by its id, on whatever connection it has
now. `peer.pid` would be the connection the stream was opened on, and
that one may be gone while the stream carried on. On the laptop it is
one clause, and what it is given is checked where it is used:

```elixir
def handle_cast({:verdict, part, verdict}, peer) when is_binary(part),
  do: send(peer.assigns.mover, {:verdict, part, verdict})
```

The verdict could have been bytes written back on the stream. It is a
message for three reasons. It is data, and a clause and its guards check
data better than a parser written for the occasion. It reaches the
process that keeps track of moves, which need not be the one feeding
bytes. And a laptop moving three folders has three streams open, so
each verdict names its part: `{:verdict, "album", ...}` is never taken
for `"contracts"`.

A mover that tries the same part twice on a connection that stayed up
should number its tries, and put the number in the open and the
verdict. The example doesn't: each test's connection sees one try, or
dies between two.

The laptop doesn't wait blind. The studio ends its side of the stream
cleanly only after it placed the folder and said so, and resets it
otherwise. So the laptop reads the stream to its end, and then looks
for the verdict:

```elixir
with :ok <- Stream.send(stream, tail, timeout),
     :ok <- Stream.close(stream) do
  case Stream.recv(stream, timeout) do
    :eof -> verdict(part, sent) || ask(peer, part, sent)
    {:error, {:reset, _why}} -> verdict(part, sent) || ask(peer, part, sent)
    _other -> unknown
  end
else
  _error -> unknown
end
```

A cast is not sent again after a disconnect, and a stream that carries
on is. So the stream can reach its end on a new connection when the
verdict was said on the one that died. Then no verdict comes, and
`ask/3` puts the question that has an answer: is the pack with this
hash in place under this name?

## Cancel is a reset

There is no cancel message. Whoever wants out resets the stream, and
Tether tells the other side, which lets go.

```elixir
Move.cancel(mover, "album")   # the mover resets its stream at the next piece
```

The studio's `recv/2` returns `{:error, {:reset, :cancelled}}`, the
hidden folder is removed, and the verdict says `{:not_placed,
:cancelled}`. It works the other way too: a studio that finds the pack
past `max_bytes` resets, and the laptop's next `send/3` returns
`{:error, {:reset, :too_big}}` instead of pushing the rest of 40 GB at
nobody. A mover that crashes needs no code at all: a stream whose owner
dies is reset `:owner_down`.

The connection is untouched by any of it. The test cancels a move and
makes the next on the same connection.

## When the connection drops, the stream waits, and carries on

The stream is opened to wait for the next connection:

```elixir
{:ok, stream} = Tether.Stream.open(studio, {:move, "album"}, resume: 60_000)
```

That option is the whole change. When the hotel's Wi-Fi drops, the
laptop's `send/3` and the studio's `recv/2` wait where they are. The
client dials again by itself. Each side says how many bytes it has, the
laptop sends from there, and both calls return as if nothing had
happened ([streams.md](streams.md), decision 9). The zlib state, the
running hash, the open file and the hidden folder were in two processes
that never stopped, so the pack goes on from the middle of a file.
Nothing in `Move.Folder` knows it happened.

The test cuts the link with half of a 6 MB pack across and part of a
file written. The move returns `{:ok, sent}`, the folder is whole, and
the bytes through the link show it carried on: a second start would
have put the first half through twice.

Should a move use it? For this one, yes, and that was a decision with
a cost on each side:

- **For:** a move cut at 39 of 40 GB goes on from there. Without it,
  over a link that drops every few minutes, a big folder never arrives.
- **For:** it takes nothing away. The pack, the hidden folder, the hash
  and the one rename are untouched, so whole-or-nothing holds exactly
  as before. A stream that can't carry on ends as one without
  `resume:` does.
- **Against:** each side holds up to three windows of the stream, not
  one, and a listener takes them from `max_listener_bytes:`.
- **Against:** the studio keeps a half-written hidden folder for as
  long as it waits. So the wait is bounded, by the shortest of what the
  laptop asked and each side's `stream_resume_ms:` (60 seconds).
- **Against:** a verdict cast can be lost where the stream is not. That
  is why the verdict goes by id, and why the laptop asks.

A stream is held in memory by two running programs. It is not a stored
file, and these still end a move ([Deploy streams that carry
on](streams.md#deploy-streams-that-carry-on)):

| What happens | `Move.push/4` returns | On the studio's disk | Then |
|---|---|---|---|
| the link is back within the wait | `{:ok, sent}` | `album`, whole | Nothing. It carried on. |
| the link stays away longer | `{:error, :disconnected}` | nothing: the hidden folder is removed | Move it again, from the first byte. |
| the studio's program restarts | the same | nothing, once `sweep/1` has run | The same. |
| the studio is several instances behind one address, and the next connection reaches another | the same | nothing | Route a laptop to the same instance, or give each an address. |
| either end speaks only revision 6, or the listener has no `authenticate:` | as a stream without `resume:` | nothing | The same, on every cut. |
| the whole pack left, and the studio can't be reached to ask | `{:error, {:unknown, sha}}` | `album`, whole, or nothing | Ask. |

Every row but the last is known. Until `tail` leaves, the end of the
pack has not crossed, so no rename can have happened. The tests check
the studio's folder is empty after a cut that outlasts the wait, and
after a cut on a stream opened with `resume: 0`: not `album`, not half
of it, not the hidden folder. The same `Move.push/4` then arrives
whole.

The last row is a call's "unknown", for the same reason: the laptop's
bytes all left, and no answer came back. It can't be closed from the
laptop's side. So the studio keeps a receipt, an empty file named by
the part and its hash, written just before the rename, and answers a
question about it:

```elixir
{:error, {:unknown, sha}} = Move.push(studio, folder, "album")
# ... the connection comes back
{:ok, true} = Move.placed?(studio, "album", sha)
```

`true` is the pack with that hash, in place under that name. `false`
means move it again. With a stream that waits, `Move.push/4` asks this
by itself and returns `{:ok, sent}`. The test makes both happen: the
link goes deaf one way, the studio places the folder, the verdict is
lost, and the link is cut.

A move that must survive a restart of either program needs more than
this page has: a pack kept on disk as it arrives, and a stream opened
from the offset the other side says it holds. streams.md says the same
of any stored copy.

## What the example leaves out

- **Times, owners, a folder's own mode, extended attributes, hard
  links.** A file's mode and bytes arrive, and a link arrives as a link.
  Sockets and devices are left out.
- **Links are made as they were packed.** Nothing is written through one
  while unpacking. One that points outside the folder still points
  there afterwards. An application that distrusts its sender refuses
  those, and a check of the target's text alone is not enough: two links
  can add up to a way out.
- **Windows.** The calls are Erlang's own and run on macOS and Linux.
  Windows links, modes and names differ, and nothing here handles them.
- **Free space.** The studio's limit is a number in its assigns, not a
  reading of its disk.
- **A source that keeps changing.** A file whose size or time changed
  while it was read stops the pack, `{:changed, name}`. A file changed
  after it was read is not noticed.
- **A try's number.** See the verdict, above.
- **Deleting the original.** A move that removes the source does so
  only after `{:ok, sent}`, or after `placed?/3` said `true`.
- **A third machine in the middle.** Two peers that both dial a server
  can move a folder through it: the server opens a stream to each and
  feeds one into the other, `recv/2` to `send/3`. Flow control then
  holds end to end, and the server keeps a window, not the folder.

## What is tested

`test/move_example_test.exs`, twelve tests, each with its own listener
over TLS on loopback and a small proxy that fails on command:

| | |
|---|---|
| A folder moves whole | files, modes, a link, an empty folder and 3 MB that don't compress arrive as they left; the same name again is `{:refused, :taken}` |
| No room | the plan refuses; a stream opened without a plan is stopped at `max_bytes` and leaves nothing |
| Cut mid-stream, back soon | with part of a file written, the link is cut: the stream carries on, `{:ok, sent}`, the folder whole, and the first half crossed once |
| Cut mid-stream, away longer than the wait | `{:error, :disconnected}`, the studio's folder empty, and the move made again arrives whole |
| Cut mid-stream, `resume: 0` | the same, told at once |
| Cut before the verdict | a stream that waits ends `{:ok, sent}` by asking; one that doesn't is `{:error, {:unknown, sha}}`, then `placed?/3` is `{:ok, true}` |
| Cancel | `{:error, :cancelled}`, nothing left, and the next move on the same connection works |
| A stopped program | `sweep/1` removes hidden folders and nothing else |
| A pack on its own | round trip; cut short, changed, too big, followed by more; names that leave the folder, come twice or go through a link |

Tested, not proved: no model or law covers this example.
