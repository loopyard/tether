# Limits

Tether sends messages, not files. Every message is built whole in memory on the side that sends it and decoded whole on the side that takes it. Nothing is streamed to disk, and nothing is unbounded. This page lists every bound, what happens at it, and what to do instead when a message would be bigger.

## How big a message can be

`max_frame_bytes:` bounds one message, encoded: 1 MB by default. Each side says its own in the handshake, and a message bigger than the other side's is refused in your own process before anything is sent:

```elixir
Tether.call(hq, {:upload, huge})
#=> {:error, {:invalid, :too_big}}
```

A peer that sends a bigger frame anyway is not trusted further: the connection is closed. The length on the wire is 32 bits, so a setting of 4 GB or more is refused, and nothing near that is sensible.

You can raise it. Loopyard runs with 96 MB. Since a message over 64 KB goes in 64 KB parts, a big one no longer holds up the small calls, pings and acknowledgements behind it. But it still costs memory: the sender holds the term and its encoding, the receiver holds the bytes and then the decoded term, so a 96 MB message is a few hundred MB across the two machines while it is in flight.

## What to do with something bigger

Send a reference, not the thing. A URL, a path on shared storage, or an object key, in a message; the other side fetches it with a client made for that, which streams, resumes and caches.

For bytes only the two sides have, open a socket for them. A call asks for it, the answer says where to connect and with what one-time token, and the data goes over its own TCP (or TLS) connection, at the speed of the network, without passing through either side's Tether connection or its limits:

```elixir
# The side with the file
def handle_call({:fetch, name}, _peer) do
  {:ok, port, token} = MyApp.Files.offer(name)   # listens, accepts once, checks the token, sends the file
  {:ready, port, token}
end

# The side that wants it
{:ok, {:ready, port, token}} = Tether.call(hq, {:fetch, "report.pdf"})
MyApp.Files.receive(host, port, token, "/tmp/report.pdf")
```

Streaming the data of an IO through Tether itself (never the handle, only its bytes, in bounded parts) is issue [#84](https://github.com/loopyard/tether/issues/84). Until it exists, and probably after, a socket of its own is the better tool for files.

## Practical sizes

Measured on a loaded laptop over loopback TCP, so treat them as rough:

| Message | What to expect |
|---|---|
| Small (a few hundred bytes) | about 0.1–0.5 ms a call, 15–30 thousand calls a second with many callers, 90–170 thousand casts a second |
| About 1 MB | tens a second; about 40 a second with 8 callers |
| 10–96 MB | works, if `max_frame_bytes` allows it; seconds each on a slow link, and memory for each in flight |
| Bigger | refused; send a reference or open a socket |

## Every bound

Every limit, its default and what happens at it is one table: [limits, and what happens at each](operations.md#limits-and-what-happens-at-each).

A decoded message can be bigger than its bytes: at most about 16 times, for a list of empty lists. Compressed frames are refused. [operations.md](operations.md) adds these up into what one connection and one listener can be made to hold, and how to size them for a machine.
