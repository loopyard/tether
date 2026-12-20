# The stack

Tether is a stack of layers. Each layer has one job, trusts the layer
under it for one thing, and is tested on its own (see
[testing.md](testing.md)). Top to bottom:

| layer | its job | module |
|---|---|---|
| peer | `call`, `cast`, `watch`: one GenServer per connection, with heartbeats, reconnects and limits | `Tether`, `Tether.Client`, `Tether.Peer` |
| handler | what a side understands: a module whose clauses answer calls and take casts; what no clause matches is not understood | `Tether.Handler` |
| codec | bytes to terms and back, refusing anything that is not plain data; never makes an atom | `Tether.Codec` |
| handshake | whether the two speak the same protocol and which version of it, who is who, and proof of the shared secret, tied to the connection under it | `Tether.Handshake` |
| link | frames, in order, capped in size, from one end to the other; once the handshake is done, TCP, TLS and `:local` carry their bytes as they come, and the peer finds the frames in them | `Tether.Transport` (the behaviour), one module per link: `Tether.Transport.InMemory` (`:memory`), `.Local` (`:local`), `.TCP` (`:tcp`), `.TLS` (`:tls`) |

The layers above the link are the same whatever the link is. A peer in
the same BEAM goes through the same handshake, codec and handler as one
across an ocean. What changes is the link, and what keeps it private.

## Links, by how much you trust what's between

Pick the link by asking what you trust. Each one up the list trusts more
and does less.

**Same BEAM: call the function.** No Tether. If the code is in your
release and you trust it, a function call is the fastest and simplest
thing there is.

**Same BEAM, through a connection: `transport: :memory`
(`Tether.Transport.InMemory`).** For when you
want the boundary without the distance: a part that might move to its
own machine later, or tests of the layers above the link with nothing in
between to fail or wait on. Each end of a connection is a process;
frames are binaries copied between them. This is a pinky promise: the
two sides share a BEAM, so either can reach around the connection if it
wants (`:sys`, `:erlang.process_info`, a named process). Nothing stops
it. Use it with code you trust. It reaches one node only: nodes in an
Erlang cluster already trust each other completely, so between them use
Erlang's own messaging.

**Same machine, separate programs: `transport: :local`
(`Tether.Transport.Local`).** You trust the
machine and the user account, but not the other program: it runs as its
own OS process, can crash on its own, and reaches you only through your
handler. The link is a Unix socket in a folder only its owner can open,
so the operating system decides who can reach it. Not encrypted;
nothing leaves the machine. Add a `secret:` to prove which program
answered.

**Same machine, over a port: `transport: :tcp` on loopback
(`Tether.Transport.TCP`).** Like
`:local`, but any user on the machine can open a port on loopback, so
the folder's protection is gone, so it needs a `secret:` (or `anyone: true`, said on purpose). Prefer `:local` where
both sides can share a folder.

**Across a network, LAN included: `transport: :tls`
(`Tether.Transport.TLS`).** You trust nothing
between the two machines. TLS 1.3 (only: Tether refuses older) encrypts,
and the handshake's proof is bound to the TLS session, so a relay in the
middle can't pass it on. It needs no certificates: a listener given none
makes its own, a client given nothing to check one against doesn't, and
the `secret:` proves each end. Give certificates and they are checked as
well, and say who the server (and, asked for, the client) is. With
neither a secret nor certificates that are checked it won't start, unless told `anyone: true`.

**Across a network that encrypts already: `transport: :tcp,
network_encrypts: true`.** WireGuard, Fly's private network. The
encryption is the network's, and you are saying so. Without that option,
plain TCP off loopback is refused.

## Where encryption goes

Encryption is part of the link, under everything else. TLS wraps the
socket; the handshake reads keying material from the TLS session to tie
its proof to it (`Tether.Transport.binding/1`); nothing above notices.
That's how another link can be added later (a WebSocket, for
networks that only carry HTTPS) without changing a
handler or a test above the link.

## A link of your own

A link is a module that implements the `Tether.Transport` behaviour,
and `transport:` takes one as readily as it takes `:tcp`. Pass the same
module to a listener and to a client, and the two peers run the whole
stack over it: the handshake, the codec and the handlers never learn
the difference. That is how a WebSocket link, for networks
that only carry HTTPS, can live outside this library.

The callbacks deal in the link's own sockets: dial, listen, accept,
send and read one frame, hand a socket to another process, cap the frame
size, and say which messages are its frames. The facade wraps what they
return. A link that needs nothing after accepting, has no channel
binding, and knows nothing of who is at the other end can leave
`handshake`, `binding` and `identity` out. The one callback it must think
hard about is `private!`: it is the only thing standing between an
option and a link that isn't private, and Tether asks nothing else of
it. Peers dial a link of your own with `host:` and `port:`, and the
built-in links' helpers in `Tether.Transport.Options` are there to
make its sockets behave like theirs.

`Tether.Transport.identity/1` says who the other end is, as the link
knows it: over TLS, the certificate it presented, if any. An
`authenticate:` of two arguments is given it, with `name:` and
`fingerprint:` when the certificate was checked against your root.

## Telling which is which

`Tether.info/1` gives each peer's `link:`, `:memory`, `:local`,
`:tcp`, `:tls`, or the module of a link of your own, so an application
can show which peers share its BEAM, which share its machine, and which
are elsewhere.
