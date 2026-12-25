# Moving a folder: whole, or not at all

A photographer's laptop holds a working folder, `album`: notes, a script,
a link, and some gigabytes of raw pictures. It is to continue on the
studio's machine. The two already talk over Tether, the laptop dialing
the studio, on a hotel's Wi-Fi.

Half a folder is worse than none: a program started in it would run on
files that are not there. So the studio's disk ends in one of two states,
whatever the link does: `album` is there, every byte of it, or it is
not. And since the Wi-Fi will drop, a move that was cut carries on with
what had not arrived, and does not start again.

This is a worked example, not part of the library. The code is
[`examples/move.ex`](https://github.com/loopyard/tether/blob/main/examples/move.ex),
about 550 lines with its comments. `elixir examples/move.exs` runs both
ends on loopback, and `test/move_example_test.exs` runs every claim on
this page over TLS, with the link cut on purpose.

## Three things cross, and each is what Tether already has

```
 laptop                                              studio
   │── call   {:plan, "album", list} ──────────────►│ a free name? room?
   │◄──────────────────── {:ready, have} ───────────│ and what is here already
   │                                                │
   │── stream {:move, "album", list} ──────────────►│ accepted
   │── each file the studio lacks ─────────────────►│ kept in .album.moving, by hash
   │── the stream's end ───────────────────────────►│ all there? built, one rename
   │                                                │
   │◄── cast  {:verdict, "album", {:placed, id}} ───│
   │◄── the stream's end ───────────────────────────│
```

| What crosses | Tether's | Why that one |
|---|---|---|
| The plan | a call | It is a question, and the laptop needs the answer before it sends a byte. |
| The files | one stream | They don't fit in a message, and a stream makes a fast sender wait for a slow reader. |
| The verdict | a cast | It is small, it is data a clause can check, and it says which part it is about. |

Nothing is dialed and nothing is proven a second time: all three ride
the connection the laptop already has, its TLS session and its identity.

## The laptop lists the folder: every file, its size, mode and hash

```elixir
Move.Files.list(folder)
# [
#   {:file, "export.sh", 33261, 25, <<105, 188, 206, 194, ...>>},
#   {:link, "latest", "raw/2024/roll-1.bin"},
#   {:dir, "raw"},
#   {:dir, "raw/2024"},
#   {:file, "raw/2024/roll-1.bin", 33188, 1000000, <<231, 198, 210, 105, ...>>}
# ]
```

The list is plain data, in the order the folder is walked, a folder
before what is in it. A file has its mode (33261 is `0o100755`), its
size, and the SHA-256 of its bytes, 32 of them, cut short above; so making the list reads the whole folder once. That is the price of everything
after it. The list is what the studio holds the move to, and a file's
hash is how both sides know the same file without sending it.

`Move.Files.id/1` is one hash of the whole list. It names this folder as
it is now: the verdict carries it, and so does the question the laptop
asks when no verdict came.

## The plan is a call: what may come, and what is here already

```elixir
{:ok, {:ready, have}} = Tether.call(studio, {:plan, "album", list})
```

The studio answers from its own disk and its own limit, and changes
nothing.

```elixir
def handle_call({:plan, part, list}, peer),
  do: with(:ok <- may(part, list, peer), do: ready(part, list, peer))

defp may(part, list, %{assigns: %{root: root, max_bytes: max}}) do
  cond do
    not (Files.part?(part) and Files.ok?(list)) -> {:no, :not_understood}
    File.exists?(Path.join(root, part)) -> {:no, :taken}
    Files.bytes(list) > max -> {:no, :too_big}
    true -> :ok
  end
end
```

`have` is the hashes of the list's files that the studio already holds
whole. On a first try it is empty. After a cut it is where the move
carries on from.

A plan saves a wasted hour: a move that can't end well is refused before
the first gigabyte leaves. It is not what keeps the studio safe. A
laptop may skip it, so `handle_stream/2` runs the same `may/3` on the
list it is given, and the test opens streams without a plan to show
they are refused.

`Files.ok?/1` is where the laptop is not trusted with the studio's disk.
A name that is absolute or has `..` in it is refused, and a name that
comes twice. So is an entry whose folder did not come before it *as a
folder*, which is how nothing is ever written through a link.

A call's ends are the ones the README lists. `{:error, :disconnected}`
means the plan never left, and since a plan changes nothing, asking
again is safe after any of them.

## The stream is the files the studio lacks, one after another

```elixir
{:ok, stream} = Tether.Stream.open(studio, {:move, "album", list})
```

For each file not in `have`, the laptop sends its hash, 32 bytes, and
then its bytes. The list already says how many, and what mode and name
they get, so the stream has no other framing. Two files with the same
bytes cross once.

The studio writes each under a name of its own, hashing as it writes,
and gives the file its hash for a name only if the bytes hash to it:

```elixir
case written do
  {:ok, ^sha, rest} ->
    File.rename!(arriving, blob(store, sha))
    fill(stream, store, need, rest)

  {:ok, _another, _rest} ->
    File.rm(arriving)
    {:error, :not_what_was_listed}

  {:error, why} ->
    File.rm(arriving)
    {:error, why}
end
```

So the hidden folder holds two kinds of file, and it is plain which is
which:

```
studio/
  .album.moving/
    a3f1…e0                     arrived whole: its name is its hash
    5e02…9c
    77b4…12.3f9c21d07a4e.part   still arriving, or cut off
```

A file named by a hash is whole, whatever happened after: a cut, a
reset, the studio's program restarting. That one rename is what the
answer to the next plan rests on, and it needs no record of what was
going on.

## A fast disk waits for a slow one, and memory stays at a window

Nothing in the example limits its own speed or its own memory, and it
needs neither. `send/3` returns once its bytes are within what the
studio said it will hold unread, 1 MB by default
([streams.md](streams.md), decision 3). When the studio's disk is the
slow one, its `recv/2` falls behind, the window fills, `send/3` waits,
and the laptop stops reading its own disk. A 40 GB folder is in memory
as one 64 KB read on the laptop and at most a window in flight.

`test/stream_large_test.exs` measures that for a stream: 256 MB each
way, and the node's binaries grow by about 2 MB. This example adds a 64
KB buffer to the laptop and was not measured on its own. The list is
held whole on both sides: see what the example leaves out.

Calls and casts share the connection with the files and are not held up
by them. The writer lets bulk out a little at a time, so a message
waits behind at most 20 KB of it, or what the link moves in its round
trip and 100 ms more, whichever is greater ([streams.md](streams.md),
decision 4). A `{:plan, ...}` for the next folder is answered while
this one crosses, on a slow link too.

## Nothing is in place until every file of the list is there

The studio builds the folder only when it reads the end of the stream,
and only if every file of the list is in the hidden folder:

```elixir
with true <- Enum.all?(Files.files(list), &File.regular?(blob(store, elem(&1, 4)))),
     false <- File.exists?(Path.join(root, part)),
     :ok <- File.mkdir(placing),
     :ok <- build(list, store, placing),
     :ok <- File.mkdir_p(Path.dirname(receipt)),
     :ok <- File.write(receipt, ""),
     :ok <- File.rename(placing, Path.join(root, part)) do
  File.rm_rf(store)
  :ok
```

`build/3` goes down the list: it makes each folder, moves each file out
of `.album.moving` to its name and sets its mode, and makes each link.
It does that in a second hidden folder, `.album.placing-…`, on the same
disk. Then one `File.rename/2` puts the folder in place, which a file
system does entirely or not at all. Every other way out removes the
second hidden folder, and `album` was never there.

The end of the stream is the line. The studio reads `:eof` only after
the laptop's `close/1`, so until the laptop has sent its last file and
closed, no rename can have happened.

### The handler gives the stream away, and returns

A handler's process is stopped when its connection ends. After a reset,
by either side, it has 5 seconds, and is then killed where no `after`
runs and no exit can be trapped ([streams.md](streams.md), decision 7).
Tidying a hidden folder of 40 GB can take longer than that. So the
handler does no work at all:

```elixir
def handle_stream({:move, part, list}, peer) do
  case may(part, list, peer) do
    :ok -> {:accept, &hand_over(&1, part, list, peer)}
    {:no, why} -> {:refuse, why}
  end
end

defp hand_over(stream, part, list, peer) do
  {:ok, pid} =
    Task.Supervisor.start_child(peer.assigns.unpacks, fn ->
      receive do
        :yours -> take(stream, part, list, peer)
      after
        5_000 -> :never_given
      end
    end)

  :ok = Stream.controlling_process(stream, pid)
  send(pid, :yours)
end
```

The task is under the studio's own `Task.Supervisor`, not linked to the
handler, and owns the stream. The handler has returned long before any
reset, so there is nothing for Tether to kill and no place in
`max_streams:` held. The task hears of a reset or a lost connection
from `recv/2`, as `{:error, why}`, removes the file it was writing, and
takes as long as it needs. The test checks that the studio's connection
holds no stream's place after a cancel.

Since each step leaves the disk in a state the next plan can read, a
task that is killed outright (the program stopping, the power going)
loses nothing either: a `.part` file is not a whole file, and nobody
takes it for one.

## The verdict is a message, and says which part

```elixir
with {:not_placed, why} <- verdict, do: Stream.reset(stream, why)
Tether.cast(peer.pid, {:verdict, part, verdict})
```

`peer.pid` is the connection the stream came on, so the verdict goes
back to that laptop and no other. On the laptop it is one clause, and
what it is given is checked where it is used:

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
for `"contracts"`. A `:placed` carries the list's id, so one for an
older try of the same part is not taken for this one.

The laptop doesn't wait blind. The studio's cast is on the wire before
its end of the stream, so the laptop reads the stream, and `:eof` means
the verdict has arrived:

```elixir
with :ok <- Stream.close(stream) do
  case Stream.recv(stream, timeout) do
    :eof -> verdict(part, moved) || unknown
    {:error, {:reset, _why}} -> verdict(part, moved) || unknown
    _other -> unknown
  end
else
  _error -> unknown
end
```

## Cancel is a reset

There is no cancel message. Whoever wants out resets the stream, and
Tether tells the other side, which lets go.

```elixir
Move.cancel(mover, "album")   # the mover resets its stream at the next piece
```

The studio's `recv/2` returns `{:error, {:reset, :cancelled}}`. A cut
keeps what arrived, for the next try. A cancel says there will be none,
so the studio removes `.album.moving` and all in it, and the verdict
says `{:not_placed, :cancelled}`. It works the other way too: a studio
that is sent bytes that don't hash to what was listed resets, and the
laptop's next `send/3` returns `{:error, {:reset,
:not_what_was_listed}}` instead of pushing the rest of 40 GB at nobody.
A mover that crashes needs no code at all: a stream whose owner dies is
reset `:owner_down`.

The connection is untouched by any of it. The test cancels a move and
makes the next on the same connection.

## When the connection drops, the application carries on

A stream ends with its connection, and Tether doesn't carry it on over
the next one ([streams.md](streams.md), decision 9). It can't: it knows
what bytes it delivered, and not what the studio made of them. The
studio knows. So carrying on is the application's, and here it is no
new code. It is `Move.push/4`, called again:

```elixir
{:error, :disconnected} = Move.push(studio, folder, "album")
# ... the connection comes back, by itself
{:ok, %{sent: 2_000_000, bytes: 4_001_025}} = Move.push(studio, folder, "album")
```

The second call lists the folder again, the plan answers with the
hashes of the files that arrived whole, and the stream carries the
rest. The test cuts the link with two of four 1 MB files across and
part of the third written. Nothing is in place. The move made again
sends 2 MB, and the bytes through the link agree.

Listing again is what makes a changed file safe. If a picture was
edited on the laptop between the cut and the next try, its hash is
another, the studio doesn't have that one, and it is sent. The old
bytes stay in `.album.moving` unused and go with it. The folder that
is placed is the one listed now, every file of it, never a mix the
laptop did not have. The test changes a file that had arrived, and one
that had not.

It carries on by the file, not by the byte: a file cut at 900 of 1,000
MB is sent again from its first byte. For a folder of many files that
is nearly all of the saving. A folder that is one huge file gets none,
and wants what streams.md shows: an offset in the open, and a hash of
what is there so far.

What the laptop knows depends on when the link went.

| The link dies | `Move.push/4` returns | On the studio's disk | Then |
|---|---|---|---|
| before or during the plan | what `Tether.call/3` did | as it was | Call it again. |
| mid-stream | `{:error, :disconnected}` | no `album`; the files that arrived whole, hidden | Call it again. Only the rest is sent. |
| after the last file left, before the verdict came | `{:error, {:unknown, id}}` | `album`, whole, or as the row above | Ask. |

The middle row is the common one, and it is known. The laptop never
closed its stream, so the studio never read its end, so no rename can
have happened.

The last row is a call's "unknown", for the same reason: everything
left, and the answer did not come back. It is narrow, and it can't be
closed from the laptop's side. So the studio keeps a receipt, an empty
file named by the part and the list's id, written just before the
rename, and answers a question about it:

```elixir
{:error, {:unknown, id}} = Move.push(studio, folder, "album")
# ... the connection comes back
{:ok, true} = Move.placed?(studio, "album", id)
```

`true` is that folder, in place under that name. `false` means call
`push/4` again, and it sends whatever the studio still lacks. The test makes the first happen: the link goes deaf
one way, the studio places the folder, the verdict is lost, and the
link is cut.

Nothing a process held is needed between two tries. What arrived is
on the studio's disk under its hash, and what is to be sent is on the
laptop's, so a move carries on across a restart of either program as
it does across a cut. (The tests cut the link. They don't restart a
program.)

Hidden folders of moves nobody carried on would stay for ever.
`Move.Studio.sweep/2` removes those nothing has arrived in for a given
time, and the studio calls it when it starts.

## What the example leaves out

- **Compression.** Raw pictures don't compress, and it would be in the
  way of reading this. It belongs around each file's bytes, after the
  hash is taken on the laptop and before it is checked in the studio.
- **A list too big for a message.** The list goes in a call and again
  in the stream's open, and each must fit `max_frame_bytes:`, 1 MB by
  default: some thousands of files. A bigger folder sends its list on a
  stream of its own.
- **Carrying on inside a file.** See above.
- **Times, owners, a folder's own mode, extended attributes, hard
  links.** A file's mode and bytes arrive, and a link arrives as a link.
  Sockets and devices are left out.
- **Links are made as they were listed.** Nothing is written through
  one. One that points outside the folder still points there afterwards.
  An application that distrusts its sender refuses those, and a check of
  the target's text alone is not enough: two links can add up to a way
  out.
- **Windows.** The calls are Erlang's own and run on macOS and Linux.
  Windows links, modes and names differ, and nothing here handles them.
- **Free space.** The studio's limit is a number in its assigns, not a
  reading of its disk.
- **A file that changes while it is sent.** One that got shorter stops
  the move, `:changed`. Any other change is caught by the studio, since
  the bytes no longer hash to what was listed, and the move is not
  placed. Calling `push/4` again lists it as it is now.
- **Deleting the original.** A move that removes the source does so
  only after `{:ok, moved}`, or after `placed?/3` said `true`.
- **A third machine in the middle.** Two peers that both dial a server
  can move a folder through it: the server opens a stream to each and
  feeds one into the other, `recv/2` to `send/3`. Flow control then
  holds end to end, and the server keeps a window, not the folder.

## What is tested

`test/move_example_test.exs`, twelve tests. Those that move a folder
have their own listener over TLS on loopback and a small proxy that
fails on command:

| | |
|---|---|
| A folder moves whole | files, modes, a link, an empty folder and 3 MB that don't compress arrive as they left; the same name again is `{:refused, :taken}` |
| The same bytes twice | sent once, and arrive as two files |
| No room, or no sense | the plan refuses; a stream opened without a plan is refused the same |
| Cut mid-stream | `{:error, :disconnected}`, no `album`, the whole files kept and the half one gone; the move made again sends only the 2 MB that had not arrived |
| A file changed between the cut and the next try | it is sent again, and the folder placed is the one listed now |
| Cut before the verdict | `{:error, {:unknown, id}}`, then `placed?/3` is `{:ok, true}` |
| Cancel | `{:error, :cancelled}`, nothing left of what had arrived either, no stream's place held, and the next move on the same connection works |
| What the studio is sent | bytes that don't hash to what was listed, a hash not listed, a short file and a stream with files missing are each not placed, and none is kept as whole |
| Moves nobody carried on | `sweep/2` removes their hidden folders by age, and nothing else |
| A list on its own | names that leave the folder, come twice or go through a link; one id for the same folder |

Tested, not proved: no model or law covers this example.
