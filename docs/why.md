# Why Tether, and what came before

Tether is a library for two Elixir applications that need to talk when one doesn't trust the other. This page is the case for it: what else could do the job, and the older systems it borrows from.

## What else could do this

Each of these was tried or read closely first.

### Distributed Erlang (with libcluster or Horde)

Connects BEAM nodes so any process on one can message any process on another.

**Why not:** a connected node can run any function on the other, and nothing limits that. It also expects a steady network between machines in one place.

### Partisan

A replacement for the networking under distributed Erlang. It lets a cluster grow to many more nodes and stops one large message from holding up the rest.

**Why not:** it changes how big a cluster can get, not who is in it. Every member is still fully trusted.

### gen_rpc

Remote calls over their own TCP connections, not over the cluster's.

**Why not:** the caller still names any module and function to run on the other side.

### UBF

Joe Armstrong's design from 2002. Two sides agree on a contract of message types, and a checker on the connection rejects everything else. Tether started from this idea.

**Why not:** it isn't maintained, it has its own data format, and its contract tracks a conversation's state, which doesn't survive a connection that drops and comes back.

### HTTP and JSON

What Loopyard used first, and what most people would reach for. It works and it is as proven as anything gets.

**Why not:** it is a lot of plumbing between two applications that are both Elixir. Every message becomes a route, a JSON encoding and a decoder that turns strings back into the atoms and tuples you started with. It also only goes one way, so for the server to tell an agent something, the agent needs its own endpoint, an address the server can reach and a second credential check. Retries and heartbeats are yours to write.

### gRPC

Typed service definitions with good rules for changing them. Tether borrowed one: a message never changes its meaning within a version.

**Why not:** a code generator, an HTTP/2 stack and a second type system, between two applications that already share a language.

### MQTT and NATS

Message brokers built for devices on bad connections.

**Why not:** a broker is a third thing to run, and the broker accepting a message is not your application handling it. You still need acknowledgements between the two ends.

### ZeroMQ and NNG

Messaging sockets with no broker. They sit one level above TCP and do the framing, the reconnecting and patterns like request and reply, so you send messages and not bytes. This is the nearest family to Tether.

**Why not:** they hide the connection on purpose. A peer going away is not reported, and messages queued for it wait or are dropped without the sender being told, which is the one thing Tether exists to report. A message is bytes, with nothing checked. From Elixir it is also a C library behind a NIF, or a partial rewrite.

### Phoenix Channels

Messages both ways over a WebSocket, with heartbeats and reconnects. You could build this on them.

**Why not:** it is more than the job needs: a web server, a WebSocket and a serializer between two BEAMs. A payload is JSON by default, so atoms and tuples become strings and lists and back, and the reports of what left and what was acknowledged would still be yours to write.

## This has been tried before

Most of these ideas are older than Erlang. They didn't fail because they were wrong.

### MIT, 1972

Michael Schroeder's thesis, "Cooperation of Mutually Suspicious Subsystems in a Computer Utility", named the problem: two programs that must work together and neither may assume the other behaves. It was about protection rings on one Multics machine; the phrase outlived them.

### Mainframes, early 1980s

IBM's LU 6.2 (APPC) let programs on different machines hold conversations, and gave them a `CONFIRM` verb: ask the other program to acknowledge, and wait for `CONFIRMED`. That's an application-level acknowledgement, the thing TCP can't give you, forty years ago. It lived and died with SNA networks.

### Xerox, 1984

Birrell and Nelson's "Implementing Remote Procedure Calls" made a remote call look like a local one, building on Xerox's Courier. It shaped everything after it, including the mistake of pretending the network isn't there.

### The transputer, 1980s

In occam, every channel declared a protocol: the exact structure of every message it could carry, checked by the compiler, before the program ran. It went down with the transputer.

### MIT, 1984 and 1988

Saltzer, Reed and Clark's "End-to-End Arguments in System Design" showed that only the two ends can know a thing was done: no acknowledgement lower down can say so. Liskov and Shrira's "Promises" then gave Argus call-streams: calls and one-way sends over a stream, delivered in order exactly once, or the stream *breaks* and every call without a reply is told. Tether's link is that stream without the exactly-once: it breaks, tells every call without a reply, and hands back the casts not acknowledged.

### Sun, 1994

Waldo, Wyant, Wollrath and Kendall's "A Note on Distributed Computing" argued that systems hiding the difference between local and remote calls fail at robustness, because partial failure and latency don't go away when you hide them. CORBA and its cousins proved them right.

### SafeErlang, 1997 to 1999

Brown and Sahlin extended Erlang so remotely sourced code could run under a policy restricting what it may call. It needed changes to the runtime, was prototyped as a layer over OTP, and was never adopted.

### UBF, 2002

Joe Armstrong's contract checker, placed between client and server, checking every interaction is legal. Erlang's own co-creator, solving this exact problem. A UBF contract is also a state machine: which messages are legal depends on what was said before. Tether has no contract language at all, only function clauses, and keeps no state per connection for them: a state would have to survive a reconnect, and a connection that drops is the ordinary case here. It stayed a niche format while the world went to HTTP and JSON.

### Why they didn't last

They were tied to platforms that died (SNA, the transputer). They hid the network instead of admitting it (RPC, CORBA). They needed changes to the runtime (SafeErlang). Or they bet on their own format against the web's (UBF).

### Why now

- Both ends speak Elixir, so a message needs no translation between languages, which is where most of IDL's pain lived. A function clause with guards already says what a message must look like.
- The BEAM already has the right semantics. Processes, monitors and timeouts assume failure, so Tether doesn't hide the network: every call says ok, error, timeout, interrupted or disconnected. That's Waldo's lesson, taken.
- It's a library, not a runtime change.
- TLS is free, and dialing out over it goes through almost any network.
- Running pieces of one application on machines you don't control (edge nodes, agents, relays) is now ordinary.
