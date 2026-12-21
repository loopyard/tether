# Using Tether between two applications

This is how we use it between Loopyard's relays and its main server. The
names are generic; the shape is the one in production.

## 1. Agree on a name, a version and the messages

Both sides give the same `protocol:` name and list the `versions:` they
speak. Here the protocol is `"relay"`, at version 1, and these are its
messages:

| who | says | and hears |
|---|---|---|
| a relay, when it connects | hello `%{node: node, region: region}` | |
| a relay, in a call | `{:grant, key}` | `{:granted, expires_at}` or `:refused` |
| a relay, in a call | `{:refresh, keys}` | `{:grants, [%{key: key, expires_at: at}]}` |
| the mothership, in a cast | `{:revoke, key}` | |

That table is for people. Tether reads none of it: it lets plain data
through (binaries, numbers, atoms, and lists, tuples and maps of them, 16
deep at most, within `max_frame_bytes:`) and hands each message to the
clause that matches it. What a field must be is said in that clause's
guards, on the side that receives it. Keep the names and limits both
sides use in one small package both depend on, if you like, so they are
written once:

```elixir
defmodule Relay.Protocol do
  def name, do: "relay"
  def versions, do: [1]

  defguard is_key(key) when is_binary(key) and byte_size(key) <= 64
end
```

To grow it, add a clause: a side built before answers the new message
`{:error, :not_understood}`. To change what a message means, add a
version. See [evolving.md](evolving.md).

A message is held whole on both sides. For bytes too big for one, a
file or a forwarded TCP port, open a stream on the same connection
(`Tether.Stream`, [streams.md](streams.md)) and accept it in a
`handle_stream/2` clause.

## 2. The side that listens

```elixir
defmodule Mothership.Handler do
  @behaviour Tether.Handler
  import Relay.Protocol, only: [is_key: 1]

  @impl true
  def handle_call({:grant, key}, _peer) when is_key(key), do: Mothership.Grants.grant(key)

  def handle_call({:refresh, keys}, _peer) when is_list(keys) and length(keys) <= 10_000 do
    # A list's items are checked here: a guard can't look inside one.
    Mothership.Grants.refresh(Enum.filter(keys, fn key -> is_key(key) end))
  end
end

defmodule Mothership.Grants do
  def grant(key) do
    case Places.until(key) do
      nil -> :refused
      until -> {:granted, until}
    end
  end

  def refresh(keys), do: {:grants, Places.still_granted(keys)}

  # Tell every connected relay at once. One that's down finds out at its
  # next refresh: a cast is never kept for later.
  def revoke(key), do: Tether.broadcast(Mothership.Relays, {:revoke, key})
end
```

The handler's clauses are the list of what a relay may ask. A message
none of them matches is answered `{:error, :not_understood}` and nothing
of the mothership's runs for it; that is told from a
`FunctionClauseError` raised deeper, in `Mothership.Grants`, which is the
handler failing and answers `{:error, :raised}`. Nothing checks at
compile time that a clause exists for each message: a clause left out
shows as `:not_understood` the first time a relay sends it, so test each
message through a real connection (section 4).

The functions that do the work stay ordinary ones, in the modules that
own it, called and tested without Tether. Each call runs in a process
of its own and the handler keeps nothing between messages. Its second
argument is the peer: who is asking (`peer.id`), what it said when it
connected (`peer.hello`), this side's `peer.assigns`, and the version the
two agreed on (`peer.version`).

```elixir
# In the application's children:
{Tether.Listener,
 name: Mothership.Relays,
 protocol: "relay",
 versions: [1],
 handler: Mothership.Handler,
 port: 4900,
 ip: "fly-local-6pn",
 secret: {System, :fetch_env!, ["RELAY_SECRET"]},
 authenticate: fn
   %{node: node} when is_binary(node) and byte_size(node) <= 64 -> {:ok, node}
   _ -> {:error, :unauthorized}
 end}
```

`secret:` is given as `{module, function, arguments}` so the secret never
sits in the child spec, where a supervisor's report can print it.

`ip:` binds to one address; on Fly, `fly-local-6pn` is the private network
only. That network encrypts between machines already, and Tether encrypts
anyway: with no `transport:` the link is TLS 1.3, proven by the secret, so a
mistake in the network's setup doesn't put anything on the wire in the clear.
(`transport: :tcp, network_encrypts: true` turns that off, for a
network you trust to encrypt.) `authenticate:` runs after the secret is
proven. The hello it is given is a map of plain data and nothing more,
so it checks what it reads. The id it gives names the connection, and it
may also give assigns (`{:ok, id, %{tier: :paid}}`) that the handler
receives as `peer.assigns`.

## 3. The side that dials

```elixir
{Tether.Client,
 name: Relay.Mothership,
 protocol: "relay",
 versions: [1],
 handler: Relay.Handler,
 host: "mothership.internal",
 port: 4900,
 secret: {System, :fetch_env!, ["RELAY_SECRET"]},
 hello: %{node: System.fetch_env!("FLY_MACHINE_ID"), region: System.get_env("FLY_REGION")}}
```

`Relay.Handler` has one clause, for the one message the mothership sends:

```elixir
defmodule Relay.Handler do
  @behaviour Tether.Handler
  import Relay.Protocol, only: [is_key: 1]

  @impl true
  def handle_cast({:revoke, key}, _peer) when is_key(key), do: Relay.Servers.close(key)
end
```

The client connects in the background and reconnects for as long as it runs.
Calls while it's down answer `{:error, :disconnected}` at once, and one cut off
on its way is `{:error, :interrupted}`: the first never left, the second may
have been granted, which here doesn't matter, since granting twice is harmless:

```elixir
case Tether.call(Relay.Mothership, {:grant, key}, 3_000) do
  {:ok, {:granted, until}} when is_integer(until) -> remember(key, until)
  {:ok, :refused} -> refuse(key)
  _ -> use_what_we_had(key)
end
```

A reply is plain data too, and nothing has checked it against what you
expect: match the answers you know, and let the last clause take the
rest.

Write that last line first. The useful question is never "did it work",
it's "what do we do while it doesn't".

To react to the connection coming and going, watch it. The first message
arrives at once with how it is now, and each one after carries the
reference `watch/1` gave:

```elixir
def init(_) do
  {:ok, %{mothership: Tether.watch(Relay.Mothership)}}
end

def handle_info({:tether, ref, :up}, %{mothership: ref} = state),
  do: {:noreply, refresh_everything(state)}

def handle_info({:tether, _ref, _down}, state), do: {:noreply, state}
```

A watch by name goes on when the client's supervisor starts it again.

## 4. Testing

Test the real path: start a `Tether.Listener` with a handler of your own
in the test, and point the real client at it. Hand the test process to your
handlers through assigns rather than a global:

```elixir
test "a revoke closes the server at once" do
  test = self()
  secret = :crypto.strong_rand_bytes(32)

  listener =
    start_supervised!(
      {Tether.Listener,
       protocol: "relay", handler: FakeMothership.Handler, port: 0, secret: secret,
       authenticate: fn hello -> {:ok, hello.node, %{test: test}} end}
    )

  # The client as the application starts it, pointed at the test's
  # listener on loopback.
  start_supervised!(
    {Tether.Client,
     name: Relay.Mothership, protocol: "relay", handler: Relay.Handler,
     host: "127.0.0.1", port: Tether.address(listener), secret: secret,
     hello: %{node: "test", region: "sjc"}}
  )
  # A peer is listed a moment after its client is up: wait for both.
  ref = Tether.watch(Relay.Mothership)
  assert_receive {:tether, ^ref, :up}
  # ... a first call, which is handled only once the listener lists the relay
  {:ok, 1} = Tether.broadcast(listener, {:revoke, key})
end
```

Then stop the listener mid-test, as a deploy would, and check the client
carries on with what it knew.

## 5. Deploying

Deploy in any order while both sides list a version in common: the
listener picks the highest both speak, and a message one side has no
clause for is `:not_understood` (see [evolving.md](evolving.md)). Keep the port off the public
internet: on Fly, no `[[services]]` entry for it.
