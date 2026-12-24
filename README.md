# Tether

Tether connects two Elixir or Erlang applications over one socket. Either side can ask a question, send an update, or watch for a disconnect.

A coffee shop asks headquarters to charge $4.50 to a gift card. The Wi-Fi drops. **Did the customer pay?**

If the request never left the shop, the cashier can try again. If headquarters charged the card and the reply got lost, trying again could charge the customer twice. Tether tells the shop when it knows the request never left. When the outcome is uncertain, it says so.

| What the shop sees | What to do |
|---|---|
| `{:ok, {:approved, 1550}}` | Hand over the coffee. The card has $15.50 left. |
| `{:error, :disconnected}` | The charge never left. Retry when the connection comes back. |
| `{:error, :interrupted}` | Check the sale before taking another payment. |

Tether reconnects automatically. It never retries a charge.

## One connection, two directions

The shop opens an outbound TLS connection. Headquarters can use that same connection to send price changes, even when the shop sits behind a firewall.

| | Elixir | Erlang |
|---|---|---|
| Ask for a reply | `Tether.call(hq, {:charge, card, 450})` | `tether:call(HQ, {charge, Card, 450})` |
| Send an update | `Tether.cast(shop, {:price, item, 525})` | `tether:cast(Shop, {price, Item, 525})` |
| Follow the connection | `Tether.watch(hq)` | `tether:watch(HQ)` |

Each side supervises its end of the connection. The two applications can run in separate clusters, deploy independently and accept only the messages their handlers match. No distribution port or shared Erlang cookie is required.

## Install

Tether requires Elixir 1.17+ and OTP 27+. CI checks the package on Elixir 1.17 with OTP 27 and Elixir 1.20 with OTP 29. Add it to both applications.

```elixir
defp deps do
  [{:tether, github: "loopyard/tether"}]
end
```

From a checkout, run `elixir examples/coffee.exs` to see a charge, a price update and a reconnect. The [full example](https://github.com/loopyard/tether/blob/main/examples/coffee.exs) runs both ends on loopback. [Jump to Erlang](#calling-from-erlang).

## Charging a gift card

### Headquarters answers in a handler

A handler matches incoming messages with ordinary function clauses. The guards below reject a card over 19 bytes or a charge over $500. The caller gets `{:error, :not_understood}`.

**Calls run concurrently.** Each has its own process. The example uses an Agent to check and debit the balance in one operation. A real till should include a unique sale ID and store it with the debit so it can look up the outcome after a disconnect.

```elixir
defmodule Coffee.Headquarters do
  @behaviour Tether.Handler

  @impl true
  def handle_call({:charge, card, cents}, peer)
      when is_binary(card) and byte_size(card) <= 19 and cents in 1..50_000 do
    Coffee.GiftCards.charge(card, cents, peer)
  end
end
```

### Headquarters listens, under its supervisor

```elixir
children = [
  {Tether.Listener,
   name: Coffee.Shops,
   protocol: "coffee",
   versions: [1],
   handler: Coffee.Headquarters,
   port: 4100,
   secret: {System, :fetch_env!, ["COFFEE_SECRET"]},
   authenticate: fn
     %{shop: shop} when is_binary(shop) and byte_size(shop) <= 32 -> {:ok, shop}
     _ -> {:error, :unauthorized}
   end}
]
```

The secret is read when the listener starts, so it never sits in the child spec. `authenticate:` runs once a shop has proved it holds the secret, and what it returns is `peer.id` in the handler.

### Each shop dials in, under its supervisor

The shop has a handler too, for the one message headquarters sends it. `Tether.Client.start_link/1` returns before the connection is up. The client dials in the background and reconnects with backoff. Here `till` is the local process that receives price changes.

```elixir
defmodule Coffee.Shop do
  @behaviour Tether.Handler

  @impl true
  def handle_cast({:price, item, cents}, peer) when is_binary(item) and cents in 0..10_000 do
    send(peer.assigns.till, {:price, item, cents})
  end
end

children = [
  {Tether.Client,
   name: Coffee.HQ,
   protocol: "coffee",
   versions: [1],
   handler: Coffee.Shop,
   host: "hq.example",
   port: 4100,
   secret: {System, :fetch_env!, ["COFFEE_SECRET"]},
   hello: %{shop: "Main Street"},
   assigns: %{till: till}}
]
```

### The shop calls, headquarters broadcasts

```elixir
# In the shop
case Tether.call(Coffee.HQ, {:charge, card, 450}) do
  {:ok, {:approved, balance}} when is_integer(balance) and balance >= 0 -> receipt(balance)
  {:ok, {:declined, reason}} when reason in [:not_enough, :no_such_card] -> decline(reason)
  {:ok, _} -> check_charge(card, :unexpected_reply)
  {:error, reason} when reason in [:disconnected, :busy] -> take_cash()
  {:error, reason} -> check_charge(card, reason)
end

# At headquarters, tell every shop. `queued` is how many it was queued for.
{:ok, queued} = Tether.broadcast(Coffee.Shops, {:price, "latte", 525})

# Or tell one shop, by the id `authenticate:` gave it.
Tether.cast({:via, Tether.Listener, {Coffee.Shops, "Main Street"}}, {:price, "latte", 525})
```

### The Wi-Fi drops

A watch reports the current state immediately and then each change. Register it once in the process that needs the updates.

```elixir
ref = Tether.watch(Coffee.HQ)

receive do
  {:tether, ^ref, :up} -> IO.puts("headquarters is online")
  {:tether, ^ref, :down} -> IO.puts("headquarters is offline")
  {:tether, ^ref, :replaced} -> IO.puts("another client claimed this shop ID")
  {:tether, ^ref, {:unacknowledged, casts}} -> IO.puts("#{length(casts)} casts may not have arrived")
end
```

If the client process crashes, the shop's supervisor restarts it like any other child, and a watch made by name carries on with the new one.

## When is it safe to retry a call?

Calls and casts are at-most-once. `Tether.call/3` waits five seconds by default, and nothing is retried or replayed: you are told what is uncertain. For a charge, the important distinction is whether the receiver could have changed the balance.

| Result | What the shop knows |
|---|---|
| `{:ok, reply}` | Headquarters replied. Check the reply for approval or decline. |
| `{:error, :disconnected}` or `{:error, :busy}` | The client never sent the charge. It is safe to retry. |
| `{:error, {:invalid, reason}}` | Local validation failed. Fix the message before retrying. |
| `{:error, :timeout}` or `{:error, :interrupted}` | The outcome is unknown. A timeout can happen before sending or after the debit. |
| `{:error, {:remote, :busy}}`, `{:error, :not_understood}` or `{:error, :refused}` | The receiver reports it declined to run the request. |
| `{:error, :raised}`, `{:error, :failed}`, `{:error, :bad_reply}` or `{:error, :reply_not_understood}` | Processing or decoding the reply failed. The debit may have happened. |

## What a cast acknowledgement means

```
 sender                     receiver
   │── cast 1 ─────────────►│ handled
   │── cast 2 ─────────────►│ handled
   │◄──────────── ack 2 ────│
   │── cast 3 ─────────────►│
   ✕  the connection drops
   │
   └─ handed back: [cast 3]
```

`Tether.cast/3` returns `:ok` once the message is queued to send. If too many earlier casts are still unacknowledged, it returns `{:error, :busy}`.

`Tether.sync/2` waits for the receiver to acknowledge all earlier casts on the connection. **An acknowledgement tells you how far the receiver got.** It also acknowledges a cast it dropped because no clause matched or whose handler raised. Use a call when you need to know whether a price change succeeded.

If the link drops, watchers get `{:tether, ref, {:unacknowledged, casts}}` before `:down` when casts are outstanding. A lost acknowledgement can put a price change in that list even if the shop applied it.

## Bytes that don't fit in a message

At closing time the shop sends headquarters the day's sales, a file too big for one message. It opens a stream on the connection it already has: ordered bytes both ways, over the same TLS session and identity as its calls.

```elixir
# At headquarters, in the handler
def handle_stream({:upload, name}, peer) when is_binary(name) do
  path = Path.join(["uploads", peer.id, Path.basename(name)])
  {:accept, fn stream -> Enum.into(stream, File.stream!(path)) end}
end
```

```elixir
# In the shop
{:ok, stream} = Tether.Stream.open(hq, {:upload, "sales.csv"})
File.stream!("sales.csv", 65_536) |> Enum.into(stream)
:ok = Tether.Stream.close(stream)
:eof = Tether.Stream.recv(stream)
```

The last line returns once headquarters has written the whole file and its handler has returned. Neither side holds more than 1 MB of a stream unread, and a fast sender waits for a slow reader. A stream ends with its connection and is not resumed. [Streams](docs/streams.md) covers forwarding a TCP port, resets and limits.

[Moving a folder](docs/moving-a-folder.md) is a worked example that puts a call, a stream and a cast together: a folder arrives on the other machine whole or not at all. A link cut halfway is carried on over, and one that stays away leaves nothing behind. Run it with `elixir examples/move.exs`.

## Calling from Erlang

Use `-behaviour(tether).` and return the reply directly from `handle_call/2`. The [Erlang example](https://github.com/loopyard/tether/blob/main/examples/tether_ping.erl) starts both ends under an OTP supervisor with `tether:listener_child_spec/1` and `tether:client_child_spec/1`.

```erlang
handle_call({ping, N}, #{version := 1}) when is_integer(N) ->
    {pong, N}.
```

The caller runs `tether:call(ping_client, {ping, 42}, 1000)` and receives `{ok, {pong, 42}}`. Both APIs share the same processes and options. `tether` covers calls, casts, watches and child specs; for the rest, call `'Elixir.Tether':broadcast/2` and friends. Include Elixir and the `tether` application in your release.

Try it in `iex -S mix` from this checkout. Both endpoints run in memory.

```iex
iex> c("examples/tether_ping.erl")
[:tether_ping]
iex> :tether_ping.run()
{:ok, {:pong, 42}}
```

## Where Tether fits

Use distributed Erlang inside a cluster you control. Connected nodes can run code on one another. A shop computer needs much less access. With Tether, headquarters decides which operations a shop can request. Only plain data crosses the connection. Pids, references, ports, functions and structs stay local.

- **Ordering.** Casts run one at a time per connection. A call can overtake an earlier cast. Wait for `Tether.sync/2` first if the order matters. Tether never replays casts after a disconnect.
- **Trust.** TLS 1.3 is the default. A shared secret proves membership in the group. Any shop with that secret can claim another shop's name. Use [individual certificates](docs/operations.md) when identity matters. Validate the hello (what a shop says about itself when it connects), messages and replies.
- **Size.** Each end holds a whole message in memory. A message is 1 MB at most by default. For files, open a [stream](#bytes-that-dont-fit-in-a-message). See [limits and backpressure](docs/limits.md).
- **Upgrades.** Peers choose their highest common protocol version. Add a clause for a new message. [Add a version](docs/evolving.md) when an existing message changes meaning.

## In production

[Loopyard](https://loopyard.ai) runs Tether between its relays and loopyard.ai. This is 0.1.0, the first release. `Tether.Authority` is experimental, and nobody outside the project has reviewed the security design.

[Build a protocol](docs/guide.md) · [Operate a listener](docs/operations.md) · [Security](docs/security.md) · [Delivery guarantees](docs/spec.md) · [Streams](docs/streams.md) · [Moving a folder](docs/moving-a-folder.md) · [Tests and proofs](docs/testing.md) · [Alternatives](docs/why.md) · [Changelog](CHANGELOG.md)
