# Changing a protocol

A protocol is a name and the versions each side speaks. This page is how
to change one without surprising the peers already running. Nothing here
is required; it is what has worked.

## What two sides agree on when they connect

```elixir
{Tether.Listener, protocol: "payments", versions: [1, 2], handler: Payments.Server, ...}
{Tether.Client, protocol: "payments", versions: [1], handler: Payments.Shop, ...}
```

The client's hello carries the name and its versions. The listener picks
the highest version both list, here 1, and says so with its own list.
Both handlers are told the pick as `peer.version`, and `Tether.info/1`
gives it as `:version`. With no `versions:` a side speaks `[1]`.

| the two sides | what happens |
|---|---|
| list a version in common | they connect, at the highest one in common |
| list none in common | the listener refuses the client, `:no_common_version`, and says its own list; the client's log says, once and as a warning, which end is the older |
| give different names | the listener refuses the client: `:wrong_protocol` |
| speak no handshake revision of Tether itself in common | refused: `:handshake`, and the client's log says, once and as a warning, which end is the older and has to be upgraded. Each side says the revisions it speaks and the two use the highest in common, so this happens only between builds too far apart to share one |

A refused client's watch stays `:down` and it keeps dialing at its
backoff. The reason is in the listener's `[:tether, :refused]`
telemetry event, and in `Tether.info/1`'s `dial_error:` on the
client. A refusal no redial will fix (every row of the table but the
first) is a warning in the client's log, once, until it has been up
again.

The handshake's proofs cover the name, both lists and the pick. Someone
on the path who edits a list, to talk two sides down to a version they
would not have chosen, makes the proofs fail and the connection is
refused. That holds wherever the proofs do: with a `secret:`, or over
TLS with certificates that are checked.

## What Tether doesn't check

Tether lets through plain data within the frame
size, 16 deep at most, and that is all it knows about a message. Not
checked: a field's type or size, the shape of a reply, the fields of a
hello, or which side may send what. The guards in each handler clause
are the checks, and so is the `case` around each reply.

## To add a message, add a clause

```elixir
# The server, deployed first:
def handle_call({:refund, card, cents}, _peer) when is_binary(card) and cents in 1..50_000,
  do: Payments.Cards.refund(card, cents)
```

A side built before it has no clause that matches, and answers the call
`{:error, :not_understood}`. Its handler did not run. That holds even
when the older side's code has never loaded the atom `:refund`, so it
can't decode the message at all: each message travels as bytes of its
own, and only that one fails. So new code can try the new message and
fall back:

```elixir
case Tether.call(Payments.HQ, {:refund, card, cents}) do
  {:ok, reply} -> reply
  {:error, :not_understood} -> refund_by_hand(card, cents)
  {:error, _} -> try_later(card, cents)
end
```

A cast is different: one the other side has no clause for is dropped
there, and the sender hears nothing. Use a call when you need to know,
or a version.

A new atom in a reply works the same way the other way round: a caller
whose code has never loaded it gets `{:error, :reply_not_understood}`.
The call ran; only its answer is lost. So a server should send a new
atom in a reply only to clients on a version that knows it.

A hello is the exception. It is read before the connection is up, so
one the server can't decode is refused, and that client can't connect
at all until one end changes (it warns, once, saying which). Put new
values in a hello as strings.

To remove a message, delete its clause once nothing sends it. A side
that still does gets `:not_understood`.

## To change a message, add a version

A message whose meaning or fields change needs both sides to know which
one is meant. Say `amount` goes from cents to a `{currency, cents}`
pair. Make that version 2, and have the side that deploys first speak
both:

```elixir
{Tether.Listener, protocol: "payments", versions: [1, 2], handler: Payments.Server, ...}

def handle_call({:charge, card, cents}, %{version: 1}) when is_integer(cents),
  do: Payments.Cards.charge(card, {:usd, cents})

def handle_call({:charge, card, {currency, cents}}, %{version: 2})
    when is_atom(currency) and is_integer(cents),
  do: Payments.Cards.charge(card, {currency, cents})
```

Then deploy clients that list `versions: [1, 2]` and send by the version
they got:

```elixir
case Tether.info(Payments.HQ) do
  {:ok, %{version: 2}} -> Tether.call(Payments.HQ, {:charge, card, {:usd, cents}})
  {:ok, %{version: 1}} -> Tether.call(Payments.HQ, {:charge, card, cents})
  # Not connected: there is no version, and nothing to send to.
  _ -> {:error, :disconnected}
end
```

A new client on an old server gets version 1, and an old client on a new
server gets version 1: each connection has one version, both sides know
it, and it does not change until they connect again.

## Drop an old version when nothing speaks it

Once every peer lists 2, take 1 out of `versions:` and delete its
clauses. A peer still on `[1]` is then refused with
`:no_common_version`, and nothing else gets through to it: no call, no
cast, no message of the application's saying it is out of date. Its
log says, once and as a warning, which versions each end speaks and
that it is the older. Decide how else such a machine finds out before
you drop the version. The listener's `[:tether,
:refused]` events say who is still trying.

A side may list at most 32 versions.

## When to change the name

A name says which application this is, not which release. Change it
only to make two things refuse each other outright: a staging and a
production fleet that must never mix, or a rewrite that shares nothing
with what came before.

## Holding yourself to it

Nothing fails the build when a clause stops matching what the other
side sends. Test it: for each version you still list, a test that
connects a client at that version (`versions: [1]`) to the real handler
and sends each message that version has.

```elixir
test "version 1 still charges in cents" do
  client = start_client(versions: [1])
  assert {:ok, %{version: 1}} = Tether.info(client)
  assert {:ok, {:approved, _}} = Tether.call(client, {:charge, "6012", 450})
end
```
