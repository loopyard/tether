# Running it

Things you meet after the first deploy: changing certificates and secrets, taking a machine's access away, seeing every connection, what gets logged, and how much memory each connection can hold.

## Give each machine a certificate

Make the root once, where its key will stay. Issue one identity for the server and one for each machine.

```elixir
authority = Tether.Authority.new("coffee")
File.write!("authority.pem", Tether.Authority.to_pem(authority))   # keep this safe

hq = Tether.Authority.issue(authority, "hq", :server)
shop = Tether.Authority.issue(authority, "main-street")
File.write!("main-street.pem", Tether.Authority.to_pem(shop))       # goes to that machine
```

On each machine, read it back and pass it as `identity:`. A function
(here `{m, f, a}`) is read in the connection's own process when it starts,
so the private key never sits in the supervisor's child spec:

```elixir
defmodule Shop.Keys do
  def identity do
    {:ok, identity} = Tether.Authority.from_pem(File.read!("main-street.pem"))
    identity
  end
end

{Tether.Client, name: Coffee.HQ, identity: {Shop.Keys, :identity, []}, server: "hq", ...}
```

`server:` is the name in the certificate of the server this machine means. A server certificate the same root issued to any other name is refused, and the dial fails as `:wrong_server` (`Tether.info/1`'s `dial_error`). A client with `identity:` has to say it; `server: :any` takes every server the root issued one to.

An identity file holds that machine's private key. Move it the way you would move a password. The root's key can sign an identity for any name, so it should exist in one place.

## Take a machine's access away

Refuse its name in `authenticate:`, and stop its connection if it has one.

```elixir
authenticate: fn _hello, %{name: name} ->
  if name in revoked(), do: {:error, :revoked}, else: {:ok, name}
end
```

```elixir
if peer = Tether.whereis(listener, "main-street"), do: Tether.stop(peer)
```

There is no revocation list to publish. The server decides on every connection.

A name covers every certificate that machine has ever been issued. To refuse one certificate and keep the machine (its key leaked, and you have since renewed it), refuse by fingerprint. `authenticate:` is given `fingerprint` beside `name`, and `Tether.Authority.fingerprint/1` gives the same value for a certificate you hold.

## The server's certificate lasts 30 days: renew it where the listener reads it

A client can't refuse one server certificate by its fingerprint the way the server refuses a machine's, so a short life is what takes a leaked server key back. `issue(authority, "hq", :server)` lasts 30 days. A machine's and the root's don't expire unless you ask (`days:`), because the server decides about each machine on every connection. `days:` takes a number of days, or `:never`.

Give the listener its identity as a function. It is called for each connection's TLS handshake, so a certificate renewed on disk is shown from the next connection on, and the connections already up carry on:

```elixir
defmodule HQ.Keys do
  def identity do
    {:ok, hq} = Tether.Authority.from_pem(File.read!("hq.pem"))
    hq
  end

  # Daily, from whatever runs your scheduled jobs.
  def renew do
    left = DateTime.diff(Tether.Authority.expires(identity().certificate), DateTime.utc_now(), :day)

    if left < 10 do
      {:ok, authority} = Tether.Authority.from_pem(File.read!("authority.pem"))
      File.write!("hq.pem.new", Tether.Authority.to_pem(Tether.Authority.issue(authority, "hq", :server)))
      File.rename!("hq.pem.new", "hq.pem")
    end
  end
end

{Tether.Listener, identity: {HQ.Keys, :identity, []}, ...}
```

The new certificate has the same name, so clients that name `server: "hq"` take it. If renewal stops, clients refuse the server once the last certificate's 30 days are up, so watch for that job failing.

## Renew a machine's certificate over its own connection

The private key never leaves the machine. Add a clause to the server's handler:

```elixir
def handle_call({:renew, public}, peer) when is_binary(public) and byte_size(public) <= 65 do
  {:issued, Tether.Authority.certify(authority(), peer.id, public)}
end
```

The machine makes a new key and sends the public half. The certificate that comes back is plain data like any reply, so the machine checks it is a binary before it keeps it.

```elixir
%{key: key, public: public} = Tether.Authority.key()
{:ok, {:issued, certificate}} = Tether.call(Coffee.HQ, {:renew, public})
identity = Tether.Authority.identity(certificate, key, Shop.Keys.identity().authority)
# store it where Shop.Keys.identity/0 reads it, then restart the client
```

The server signs it for the name the connection was authenticated as, `peer.id`. Never sign for a name the machine asks for.

The old certificate keeps working until you refuse its fingerprint, so there is no moment without one.

## Change the root with nothing stopping

Every end can trust more than one root. Use that to overlap the old and the new.

1. Make the new root. Give every machine and the server both roots with `Tether.Authority.trust(identity, new_root.certificate)`. Nothing else changes yet.
2. Issue new identities from the new root, each still trusting the old one, and move machines over one at a time (renewal above does this without a visit).
3. Move the server to an identity from the new root. Machines on either root still reach it.
4. When nothing is left on the old root, drop it from every identity.

A test in `test/identity_test.exs` walks these four steps over real connections.

## Change a shared secret with nothing stopping

`secret:` takes a list. A server proves itself with the first. A client accepts a server that proves itself with any secret in its list.

1. Give every client `secret: [new, old]`.
2. Change the server to `secret: new`.
3. Change every client to `secret: new`.

Do them in that order. A client that only knows the old secret can't reach a server that has moved on.

Don't leave step 3 for later. While any client still lists the old secret, whoever holds that secret can pose as the server to that client, read what it says when it connects, and turn it away as replaced each time it dials. If the old secret is being changed because it leaked, step 3 is the one that ends the leak.

Give it as `{module, function, arguments}`, or a function of no arguments, that returns the secret or the list: `secret: {System, :fetch_env!, ["RELAY_SECRET"]}`. Each process that proves with it calls it as it starts, so the child spec your supervisor holds, and prints in its reports, has no secret in it. A secret given as the value itself is in that child spec. `identity:` takes a function the same way.

A secret must be random bytes, such as `:crypto.strong_rand_bytes(32)`, not a passphrase. Anyone who can reach the port is shown a proof they can test guesses against, so a guessable secret can be guessed. A list with an empty entry, as from an environment variable that isn't set, is refused at start.

## See every connection, and what it holds

`Tether.connections/2` asks every peer of a listener at once and gives what each says of itself. `Tether.listener_info/1` says what the listener holds. Both read what the processes keep already, so a page can poll them every second or two:

```elixir
{:ok, listener} = Tether.listener_info(Coffee.Shops)
# %{address: 4100, link: :tls, protocol: "coffee", peers: 212, handshakes: 3,
#   max_peers: 1_000, max_handshakes: 100, max_peers_per_address: 1_000,
#   held_bytes: 18_432_120, max_listener_bytes: 1_073_741_824,
#   accepted: 1_845, turned_away: 0}

for {pid, {:ok, c}} <- Tether.connections(Coffee.Shops) do
  [c.id, c.phase, c.version, c.pending, c.running, c.unacknowledged,
   c.send_queue, c.quiet_ms, c.rtt_ms, c.up_ms, c.last_down]
end
```

A peer too busy to answer within the timeout (a second) is `{pid, {:error, :timeout}}` instead, and is the one to look at. A client is the same `Tether.info/1` on its own side. Every field is described under `t:Tether.info/0`; each heartbeat of each connection also sends the numbers among them as a `[:tether, :connection, :stats]` event, for charts.

`quiet_ms` counts from anything the other side sent, part of a frame included; `answered_ms` from the last ping it answered, and `unanswered_pings` is how many it has not answered yet. On a link busy with a big frame the first stays low while the second grows: the pings wait behind it. One or two unanswered is a busy link; more is a far end that has stopped answering. `address` is the other side's `{ip, port}`, and over TLS `tls` is the session's version and cipher.

`Tether.streams/1` lists a connection's open streams. A stream whose `credit_wait_ms` grows is one whose reader is behind: its sender has sent a window and waits for the other side to read. In `Tether.info/1`, `streams` is how many are open, and `streams_ending` how many are over with their handler on this side still running. The two together are held to `max_streams`.

## Close one connection

`Tether.kick/1` closes a connection as if the network had dropped it. A listener's peer is named by its id:

```elixir
Tether.kick({:via, Tether.Listener, {Coffee.Shops, "main-street"}})
```

Its client dials again after its backoff, so this is for a connection that is stuck or holding something it should not, not for keeping a machine out. To keep it out, refuse it in `authenticate:` first (above), then kick it. `Tether.stop/1` on a client stops it for good.

## When something is wrong, where to look

| What you see | Look at |
|---|---|
| `cast/3` returns `:busy` | `[:tether, :busy]` says which limit. At `:cast_window`, this side's `unacknowledged` is at `cast_window`, and the other side's `unhandled` says its cast handler is behind. At `:max_send_queue_bytes`, see `send_queue` below |
| `call/3` returns `{:remote, :busy}` | The other side's `running` and `running_bytes`, against its `max_calls` and `max_call_bytes`: its handlers are slow, or the calls are big. On a listener, also its `held_bytes` against `max_listener_bytes`: all its connections together hold that much |
| `call/3` returns `:busy` | `pending` against `max_waiting` (answers are slow to come), or `send_queue` |
| `send_queue` stays up | The other side reads slowly, or the link is slow: `rtt_ms` and `quiet_ms`. Past twice `max_send_queue_bytes` the connection is closed as `:overloaded` |
| `Tether.Stream.open/3` returns `{:refused, :busy}` | The other side's `streams` and `streams_ending`, against its `max_streams`. If `streams_ending` stays up, handlers there go on long after their streams are over. On a listener, also `held_bytes` against `max_listener_bytes` |
| Calls time out | `rtt_ms` (it counts the time queued behind other frames), the other side's `running`, and `[:tether, :handler, :stop]` durations there |
| Connections end as `:silent` | `quiet_ms` was past `dead_after_ms`: the other side, or the path to it, stopped. `rtt_ms` before it says whether it was slowing down |
| Connections end as `:stuck` | A cast handler ran past `cast_handler_timeout`: `[:tether, :handler, :timeout]` with `what: :cast` names the message |
| A client does not connect | Its `dial_error` and `failed_dials`. On the listener, `turned_away` rising, and `handshakes` near `max_handshakes` |
| A client keeps reconnecting | Its `connections` and `last_down`, and `[:tether, :connection, :down]` with its `:duration` |
| Memory grows | `peers` on the listener, and across `connections/2` the sum of `running_bytes`, `unacknowledged_bytes` and `send_queue`. The next section says how far each can go |

## What gets logged

Tether logs through Elixir's `Logger`, which writes to the console unless your application sends it elsewhere. It never opens a file of its own.

A peer can't make it log without limit. The first message a connection has refused is logged, and so is the first of your handlers on it to raise or give a reply that is not plain data; after that they are counted. Every refusal is also a `:telemetry` event, which is the place to watch for a peer that keeps trying.

## Limits, and what happens at each

Every table and queue has a limit, so nothing a peer does can make a connection grow without end.

| Option | Default | Past it |
|---|---|---|
| `max_peers` | 1,000 | A new connection is turned away |
| `max_peers_per_address` | `max_peers` | A new connection from an address that has this many already is turned away (TCP and TLS; clients behind one NAT share an address) |
| `max_handshakes` | 100 | A connection that hasn't proven itself yet, or whose client has not yet said `:here`, is turned away |
| `handshake_timeout` | 10 s | A connection still not proven, or proven and with no `:here` from its client, is closed |
| `max_calls` | 100 | A call from the other side is answered `:busy`; its caller is given `{:remote, :busy}`. Per connection: as one connection of an id ends and the next comes up, the old one's handlers can briefly run beside the new one's |
| `max_call_bytes` | 16 MB, or `max_frame_bytes` if that is more | A call from the other side is answered `:busy` while the calls running hold this many bytes (as they came on the wire); its caller is given `{:remote, :busy}`. At least `max_frame_bytes` |
| `max_casts` | 1,000 | Your `cast/3` returns `:busy`; a peer that ignores it is closed |
| `max_cast_bytes` | 16 MB, or `max_frame_bytes` if that is more | Your `cast/3` returns `:busy` (one bigger than it all is `{:invalid, :too_big}`); a peer that ignores it is closed |
| `max_waiting` | 10,000 | Your `call/3` (or `sync/2`) returns `:busy` |
| `max_listener_bytes` | 1 GB, or `max_call_bytes` + `max_cast_bytes` if that is more | The bytes of their clients' calls being handled and casts not yet handled, as they came, that all of a listener's connections hold together (`held_bytes` in `listener_info/1`). A call that would go past it is answered `:busy` and its caller given `{:remote, :busy}`; a connection whose cast would go past it is closed as `:overloaded`, and its client given its casts back. At least `max_frame_bytes` |
| `max_send_queue_bytes` | 8 MB, or `max_frame_bytes` if that is more | Your `call/3` or `cast/3` returns `:busy`, nothing queued; replies, acknowledgements and heartbeats are queued anyway, and past twice it the connection is closed as `:overloaded` |
| `max_streams` | 32 | Streams open on a connection, opened by either side, and those that are over whose handler on this side is still running. Past it your `Tether.Stream.open/3` returns `:busy`, and the other side's is refused `:busy` |
| `stream_window_bytes` | 1 MB | Bytes of a stream this side holds unread; the other side sends no more until they are read, and one that does is closed as `:overloaded`. On a listener, each stream a client opens takes its window from `max_listener_bytes` while it is open, and is refused `:busy` past it |
| `stream_resume_ms` | 60 s | How long this side keeps a stream opened with `resume:` while its connection is down, however long the other side asked for: past it the stream ends `:disconnected`, as any does with its connection. `0` keeps none. Each side of one holds at most two windows while it waits (one unread, one sent and not known to be read) and three while connected, when its connection has one too; a window is the smaller of the two sides' `stream_window_bytes`. `max_streams` counts them by identity, connected or not, and apart from the ordinary streams of the identity's connection, so one identity can have twice `max_streams` handlers. On a listener each takes its windows from `max_listener_bytes` until it is over. [Before you deploy it](streams.md#deploy-streams-that-carry-on) |
| `send_timeout` | `dead_after_ms` (45 s) | A write the other side doesn't take is given up, and the connection ends. Over TCP, TLS and `:local`, a frame is written 64 KB at a time, so this is a limit on each 64 KB and not on a whole frame. With no ping answered for this long, a stream's bytes and a big message's are no longer held back for one |
| `call_handler_timeout` | 60 s | A handler of the other side's call is stopped, and its caller told `:timeout`; sooner if the caller's own time runs out, then without a word |
| `cast_handler_timeout` | 60 s | A cast handler still running ends the connection as `:stuck`; the sender gets its unacknowledged casts back |
| `max_frame_bytes` | 1 MB | The connection is closed. Each side tells the other its limit in the handshake, so a peer running Tether doesn't get there: its `call/3` or `cast/3` of more than this side reads returns `{:invalid, :too_big}`, and its reply of more is `:bad_reply` to the caller here |
| `shutdown_grace_ms` | 5 s | Handlers still running at a stop are killed |

Both sides announce `max_casts` and `max_cast_bytes` in the handshake, under its proof, and each keeps to the smaller of the two sides' limits, so a cast window is never more than either side allows. Writes are a writer process's, one per connection: a peer is never blocked in a write, and a side that stops reading costs the other at most its send queue, then `send_timeout` (twice it, when what waits is a stream or a big message).

A big message does not hold up the small ones behind it. A call's message, a cast's message or a reply of more than 64 KB goes in parts of 64 KB, and the writer sends frames handed to it meanwhile between two parts, so a ping, an acknowledgement, a cancel or a small call goes ahead of the parts not yet written (docs/wire.md, "A big message comes in parts"). Nor do the parts already written pile up in the network's buffers, where nothing could go ahead of them: the writer lets out, of big messages and streams together, about what the link moves in a round trip and a tenth of a second ([Streams](streams.md) has the bound and the numbers). A call whose caller stops waiting before its turn to be written is dropped, never sent.

A big frame on a slow link is not a dead connection. Over TCP, TLS and `:local` the writer writes a frame 64 KB at a time, so `send_timeout` is spent on each 64 KB: no write, the frame's own or a heartbeat's after it, waits on more than one slice to drain. The reader counts bytes of a frame still on its way as heard, so `dead_after_ms` is how long nothing at all arrives, not how long a frame takes. A 96 MB frame on a 1 Mbit/s uplink takes over twelve minutes and stays up; a reader that stops reading is still cut off within twice `send_timeout`, and a link that goes silent within `dead_after_ms`. A handler stopped at its time is a `[:tether, :handler, :timeout]` event.

When a listener or a connection stops, every process it started stops with it. A test starts a busy listener, stops it, and checks that nothing is left running.

## How much memory a connection, and a listener, can hold

Each limit above bounds one thing a connection holds. Added up, with the defaults and 1 MB frames:

| What | Up to | Across a listener |
|---|---|---|
| The other side's casts not yet handled, as they came (`max_cast_bytes`) | 16 MB | these two together: `max_listener_bytes` (1 GB) |
| The other side's calls being handled, as they came (`max_call_bytes`) | 16 MB | |
| Streams' bytes not yet read (`max_streams` times `stream_window_bytes`) | 32 MB | streams clients open, within `max_listener_bytes` too |
| Streams opened with `resume:`, two windows each besides that one (none unless used) | 64 MB | as above |
| This side's casts not yet acknowledged, kept as the frames they went as (`max_cast_bytes`) | 16 MB | times `max_peers` |
| Frames waiting to be written: replies and acknowledgements go past `max_send_queue_bytes` up to twice it | 16 MB | times `max_peers` |
| The frame being read, a reply coming in parts, and the socket's buffer | 3 MB | times `max_peers` |
| In all, without `resume:` | about 99 MB | |

The first two rows are what clients make a listener hold, and a thousand connections each within its own limits could together hold a thousand times them. So a listener holds them all to one number, `max_listener_bytes`. A call that would go past it is answered `:busy`, as at a connection's own limits, and its caller is given `{:remote, :busy}`. A cast can't be turned away (the window it came in was already given), so the connection it came on is closed as `:overloaded`, and its client is given back the casts that were not acknowledged. `held_bytes` in `Tether.listener_info/1` says how much is held now. The other rows are per connection: the casts this side sent and the replies its handlers gave are this side's own doing, and the frame being read is bounded by `max_frame_bytes`.

### A frame decodes to at most 16 times its bytes

That counts frames as they are on the wire. A message decoded is usually about as big, often smaller (a big binary is shared, not copied). The most `binary_to_term` makes of a frame is about 16 times its bytes: a list of empty lists, measured on OTP 29. Compressed frames are refused before they are decoded, and the external term format shares nothing, so nothing decodes to more. Some plain data, a charlist, gets to the same 16 times. That is why the process that decodes a message (the handler's task, the inbox, the caller) has no heap limit: a limit low enough to catch a hostile frame would refuse a charlist of the same size. So the handlers of one connection can be made to hold up to 16 times `max_call_bytes` and `max_cast_bytes`, and a listener 16 times `max_listener_bytes`.

The connection's own process decodes only envelopes, and a big frame there must be a tuple of atoms, integers and binaries, which every big envelope is (its message travels as bytes of its own). Anything else over 64 KB is refused as `:not_an_envelope` before it is decoded, so a 96 MB list of empty lists can't take the connection's process to a few gigabytes before it would have been refused anyway.

### With 96 MB frames

With `max_frame_bytes: 96 MB`, as Loopyard's server has, the byte limits default to one frame each, so the table is about 700 MB a connection before any expansion, and `max_listener_bytes` is 1 GB. For a listener with 1,000 peers, that is at most 1 GB of what clients sent, 16 GB once decoded, plus up to about 480 MB a connection of what it sent and the frame it is reading. That part is per connection: a thousand clients each sending a 96 MB frame at once are each held to their own `max_frame_bytes`, not to the listener's. Set `max_peers` with that in mind; `max_peers_per_address` keeps one address from taking them all.

