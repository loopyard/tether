# Changelog

## 0.1.0

The first release.

- **Calls, casts and watches** between two Elixir or Erlang applications over one connection, in both directions. A call ends as never sent, answered or unknown, and the caller is told which. Nothing is retried or replayed.
- **Supervised ends.** `Tether.Client` dials, and dials again with backoff. `Tether.Listener` accepts, and holds every peer to named limits.
- **Handlers are function clauses.** A message no clause matches is `:not_understood`. Only plain data crosses the connection, and nothing from the other side becomes an atom.
- **TLS 1.3 by default.** Each end proves a shared secret, or shows a certificate from your own root (`Tether.Authority`, experimental). Plain TCP, Unix sockets and an in-memory link are there for networks that encrypt already, one machine, and tests.
- **An Erlang API.** `tether:call/3`, `tether:cast/3`, `tether:sync/2`, `tether:watch/1` and `-behaviour(tether).`
- **Wire revision 5.** Peers pick the highest revision and protocol version both list, so either end can be deployed first. [The wire](https://github.com/loopyard/tether/blob/main/docs/wire.md) says every byte.

The library was called Hermetic before this release, and three constants on the wire still say so: the prefix `"hermetic "` of each proof's label, the TLS exporter label `EXPERIMENTAL-hermetic`, and the name `hermetic` in the certificate a listener with no identity makes for itself. Changing one is a wire change.

Nobody who reviews protocols for a living has read the handshake or `Tether.Authority`. [Security](https://github.com/loopyard/tether/blob/main/docs/security.md) says what the tests and models establish.
