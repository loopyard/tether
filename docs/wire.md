# The wire, byte by byte

This page is for someone writing a second Tether peer, in Elixir or
in another language, without reading Tether's code. It describes
revision 7 of the wire: revision 5's handshake, the first whose peers
say which revisions they speak, so that a later one can be deployed one
end at a time, and after it calls, casts and streams, one of which may
outlive its connection. Every byte string
and every frame shape on it is checked against the code by
`test/wire_doc_test.exs`, so if the wire changes and this page doesn't,
CI fails.

Two things to know first:

- Every frame is one term in Erlang's external term format (ETF). A
  peer in another language needs an ETF encoder and a strict decoder.
  Nothing else is used, apart from the canonical encoding below, which
  is only hashed.
- The receiver is a BEAM node that decodes with `[:safe]`, so an atom
  it doesn't already know can't be decoded. A message and a reply each
  travel as bytes of their own inside their frame, so such an atom fails
  that one message and nothing else: a call is answered
  `:not_understood`, a cast is skipped, and the connection stays up. In
  the envelope itself, the atoms are the ones on this page, and any
  other closes the connection.

## A connection, start to end

```text
client                                              server
  |  TLS 1.3 handshake (transport: :tls)              |
  |-- {:hello, revisions, protocol, versions, max_frame, nonce} ->|
  |                                                   |  read as bytes; picks a revision and a version
  |<- {:welcome, revision, revisions, version, versions, max_frame, hello, nonce, proof}
  |                                                   |  or {:refused, reason}
  |                                                   |  or {:refused, :handshake, revisions}
  |                                                   |  or {:refused, :no_common_version, versions}
  |   check proof and both picks; only then decode the server's hello
  |-- {:proof, proof, payload} ---------------------->|  check proof; then decode
  |<- {:ready, payload, proof} -----------------------|  or {:refused, reason}
  |                                                   |  or {:refused, :replaced, proof}
  |-- :here ----------------------------------------->|  the server takes the id now
  |<========= calls, casts, acks, heartbeats ========>|
  |<- {:replaced, proof} -----------------------------|  only if a newer connection took the id
```

## Frames are length-prefixed and capped

Every frame is a 4-byte big-endian unsigned length, then that many
bytes of ETF.

```text
+----------------+---------------------------+
| length (u32 BE)| ETF term, starting 0x83   |
+----------------+---------------------------+
   4 bytes          length bytes
```

The length counts only the term, not the 4 bytes of the length itself.
The cap is applied to the length field. A frame over the cap is not
read: the receiver closes the connection without sending anything.

| When | Cap on the length | Set by |
|---|---|---|
| From connecting until the handshake is done | `max_hello_bytes`, 65,536 bytes | each side, for what it reads |
| From `:ready` on (the server: from sending it, the client: from reading it) | `max_frame_bytes`, 1,048,576 bytes | each side, for what it reads |

Each side says its `max_frame_bytes` in the handshake, the client in
`hello` and the server in `welcome`, and a sender holds itself to what
the other side said: it never sends a frame the receiver would close the
connection on (see "A sender keeps within the other side's frame"). The
two need not be configured alike. `max_hello_bytes` is not sent: during
the handshake the only things of any size are the two hellos, so each
must fit under 65,536 bytes unless both ends are known to take more.

A message of more than 65,536 bytes does not go in one frame: its frame
says how long it is, and the message follows in frames of its own, so
that the frames after it don't wait for all of it (see "A big message
comes in parts"). `max_frame_bytes` still bounds the whole message.

What else closes a connection: there is no goodbye frame. A peer just
closes the socket. It does so on a frame it refuses (see "What a
receiver refuses"), on nothing heard for `dead_after_ms`, on a write that
can't finish in `send_timeout`, and when a cast handler runs past
`cast_handler_timeout`. Bytes of a frame still arriving count as heard, and a
frame is written 64 KB at a time with `send_timeout` for each, so a big
frame on a slow link does neither. That is how each side reads and
writes the frames; the bytes on the wire are the same.

## TLS 1.3 carries it between machines

`transport: :tls` is the default. Plain TCP (`transport: :tcp`) is the
same framing with no TLS and an empty channel binding.

Only TLS 1.3 is offered, and a session that comes up as any other
version is closed. Which certificates are checked depends on how each
end was configured:

| Mode | The client checks | The server checks |
|---|---|---|
| `secret:` only | Nothing: `verify: :verify_none`. Sends SNI with the host name dialled (not for an IP address). | Shows a self-signed P-256 certificate it made when it started. Asks for no client certificate. |
| `identity:` | Shows its own certificate. The server's must chain to the root it was given and have extended key usage exactly `[serverAuth]`. No SNI and no host name check. | Shows its own certificate. Requires one from the client (`fail_if_no_peer_cert`), chaining to the root, with extended key usage exactly `[clientAuth]`. |
| Certificates in `socket:` | OTP's `verify_peer` against `cacertfile:`/`cacerts:`, host name checked against the name dialled. | Whatever `socket:` says; to count as knowing the client it must be `verify: :verify_peer, fail_if_no_peer_cert: true` with a CA. |
| `anyone: true` | Whatever `socket:` says; by default nothing. | Whatever `socket:` says; by default nothing. |

The proofs are tied to the TLS session by an exporter (RFC 8446,
section 7.5). Both ends compute it once the TLS handshake is done, and
it is the last element of the transcript T:

```vector tls.exporter.label
EXPERIMENTAL-tether
```

```vector tls.exporter.length
32
```

There is no context (the empty context). Over plain TCP and Unix
sockets the binding is the empty binary.

## Every frame is one Erlang term

These are the ETF encodings Tether's own encoder produces, which
another peer should produce too. A receiver decodes any valid ETF except
compressed terms (`0x83 0x50`), which are refused unread.

| Value | Tag | Layout after the tag |
|---|---|---|
| version | `83` | the first byte of every frame |
| integer 0..255 | `61` | 1 byte |
| integer that fits 32 bits signed | `62` | 4 bytes, big-endian, signed |
| larger integer | `6e` | 1 byte n, 1 byte sign, n bytes little-endian |
| float | `46` | 8 bytes, IEEE 754, big-endian |
| atom | `77` | 1 byte length, UTF-8 name (`76` with a 2-byte length) |
| binary (an Elixir string too) | `6d` | 4-byte length, bytes |
| tuple | `68` | 1 byte arity, elements |
| empty list | `6a` | nothing |
| list | `6c` | 4-byte count, elements, then the tail `6a` |
| map | `74` | 4-byte count, then key, value, key, value |

`nil`, `true` and `false` are atoms. A string is a binary, never a list.
Erlang encodes a list of small integers as `6b` (2-byte length, bytes);
a decoder must take that too.

By custom a message is its name, an atom, or a tuple that starts with
it: `{:echo, "hi"}`, `:refused`. Tether itself only asks that it is
plain data (see "What may be said").

## The canonical encoding is Tether's own

Proofs hash a term, the transcript, and both sides must get the same
bytes on any OTP release, so it is hashed in an encoding of
Tether's own (`Tether.Canonical`), never in ETF. It is never sent.

Every value is a one-byte tag, a 4-byte big-endian size where there is
one, then the contents:

| Value | Tag | Size | Contents |
|---|---|---|---|
| atom | `a` (`61`) | bytes of the name | the name, UTF-8 |
| integer | `i` (`69`) | bytes of the text | the integer in decimal ASCII, `-` for negative |
| float | `f` (`66`) | none | 8 bytes, IEEE 754 big-endian |
| binary | `b` (`62`) | bytes | the bytes |
| list | `l` (`6c`) | number of elements | each element, encoded |
| tuple | `t` (`74`) | number of elements | each element, encoded |
| map | `m` (`6d`) | number of pairs | each key then its value, pairs sorted by the key's encoded bytes |

The pairs of a map are sorted by the bytes of the encoded key, compared
byte by byte, a shorter prefix first. Since an encoded key starts with
its tag and its size, a shorter key of the same kind comes first:
`"name"` sorts before `"hello"`. A size that doesn't fit 32 bits is
refused, never wrapped.

A worked example, `{:ok, -1, "hi", [1.5], %{"b" => true, "a" => nil}}`:

```text
74 00000005                  tuple, 5 elements
  61 00000002 6f6b           atom "ok"
  69 00000002 2d31           integer "-1"
  62 00000002 6869           binary "hi"
  6c 00000001                list, 1 element
    66 3ff8000000000000      float 1.5
  6d 00000002                map, 2 pairs, sorted by encoded key
    62 00000001 61           key "a"
    61 00000003 6e696c       atom nil
    62 00000001 62           key "b"
    61 00000004 74727565     atom true
```

```vector canonical.example
740000000561000000026f6b69000000022d31620000000268696c0000000166
3ff80000000000006d0000000262000000016161000000036e696c6200000001
62610000000474727565
```

## Each side says the revisions of the wire it speaks

A **revision** is a number for this page: the handshake's frames and
what is said after it. This page is revision 7. A change that an older
peer could misread gets the next number, and a build may speak more than
one. On the wire a list of revisions is one binary: each revision as 4
bytes, big-endian, unsigned, the smallest first, each bigger than the
one before, 1 to 8 of them, each from 1 to 2,147,483,647. What a build
of today says:

```vector revisions.example
000000050000000600000007
```

The client says its revisions in `hello`. The server picks the highest
one in both lists and says it, with its own list, in `welcome`. The
client works the pick out again from the two lists and refuses a welcome
that says anything else (`:wrong_revision`). Both lists and the pick are
in the transcript T, so under a secret no one between the two can take
the newest revision out of a list to make them speak an older one.

A revision never changes once it has shipped. Any change to the bytes
on the wire, however small, is the next revision, and a build keeps
speaking the one before it for at least one release, so a peer that has
not been upgraded yet still connects. Each revision's frames, as the
code makes them, are written down in `test/revisions/` and checked by
`test/revisions_test.exs`.

Two things hold in every revision, so that two builds with no revision
in common can still tell each other so:

| Always | What it is |
|---|---|
| A hello starts `{:hello, revisions, ...` | a tuple of 2 to 16 elements: the atom `hello`, then the list of revisions as above |
| `{:refused, :handshake, revisions}` | what a server with none of the client's revisions answers: its own list |

```vector frame.refused.handshake
836803770772656675736564770968616e647368616b656d0000000c000000050000000600000007
```

Everything else on this page belongs to revision 7. Revision 6 is the
same, handshake and all, but for the two frames of a stream that
outlives its connection, `keep` and `resume`; revision 5 has none of the
frames of streams ("Streams", below). A build of today speaks all three.
With a peer that speaks up to 6 it speaks 6, and a stream ends with its
connection; with one that speaks only 5 it opens no stream. No proof
covers that refusal: with no revision in common there is no transcript to prove it
over. So a client takes it as a failed dial, like any other, and dials
again at its backoff. What it is for is whoever runs the client: Tether
logs once, as a warning, which revisions each end speaks and which end
is the older and has to be upgraded. That sentence is made on the client
from the numbers; nothing the other end wrote is shown as text.

A client writes its hello before it knows which revision will be picked.
So a later revision may add fields to a hello only at its end, and a
server reads the fields of the revision it picks and leaves the rest
unread. A server of this page takes this hello, from a client that
speaks 5 and a later 8 whose revision 8 added a seventh field, and
picks 5:

```vector frame.hello.later
836807770568656c6c6f6d0000000800000005000000086d0000000474696e79
6d0000000800000001000000026d00000004001000006d000000201111111111
1111111111111111111111111111111111111111111111111111116d00000004
6d6f7265
```

## A protocol is a name and the versions each side speaks

Two applications agree on what they say to each other outside Tether:
in their code. What Tether carries of that agreement is two things.

The **name** is a string of 1 to 255 bytes, such as `"tiny"`. Both
sides give the same one; a server refuses a client that names another.

The **versions** are the versions of the protocol a side speaks:
positive integers, each at most 2,147,483,647, at most 32 of them. What
a version means is the applications' business. On the wire a list of
versions is one binary: each version as 4 bytes, big-endian, unsigned,
the smallest first, each bigger than the one before. So `[1, 2]` is

```vector versions.example
0000000100000002
```

A list that is empty, longer than 32, not a multiple of 4 bytes, not
ascending, or that holds a `0` or a version over the maximum is not a
list of versions, and the frame that carries it is refused.

The client says its versions in `hello`. The server picks the highest
one that is in both lists and says it, with its own list, in `welcome`.
With none in common it refuses, `{:refused, :no_common_version,
versions}`, with its own list, so that whoever runs the client is told
which end is the older and has to be upgraded. Like `{:refused,
:handshake, revisions}`, nothing proves it, and the sentence is made on
the client from the numbers. The client works
the pick out again from the two lists and refuses a welcome that says
anything else. Both lists and the pick are in the transcript T, so
under a secret no one between the two can change them.

## What may be said: plain data

A message, a reply and a hello are plain data, and nothing else is
taken or sent:

| Plain | Not plain |
|---|---|
| binaries, integers, floats, atoms | bit strings that are not whole bytes |
| proper lists, tuples, maps of plain data | improper lists |
| at most 16 levels of lists, tuples and maps inside one another | process ids, ports, references, functions |
| | a map with the key `:__struct__` and an atom under it (an Elixir struct) |

A hello is, besides, a map. A message and a reply each travel as the
ETF bytes of their own term, inside the frame that carries them (see
"After the handshake"), and are decoded and checked on their own. Nothing else about a message is checked:
which messages exist, what their fields are and how big each may be is
for the application that receives them, clause by clause. How big a
message may be in all is the frame's cap, whether it comes in one frame
or in parts.

A receiver that has no clause for a message it was sent says so: see
`:not_understood` under "A call carries its number and its deadline".

## The handshake proves the server first

### The frames

<!-- frames: handshake -->
| Frame | From | Fields |
|---|---|---|
| `{:hello, revisions, protocol, versions, max_frame, nonce}` | client | `revisions` the client's revisions, 4 to 32 bytes; `protocol` the protocol's name, 1 to 255 bytes; `versions` the client's versions, 4 to 128 bytes; `max_frame` the largest frame the client reads after the handshake, 4 bytes, big-endian, unsigned, never 0; `nonce` 32 random bytes |
| `{:welcome, revision, revisions, version, versions, max_frame, hello, nonce, proof}` | server | `revision` the one picked, an integer; `revisions` the server's revisions, 4 to 32 bytes; `version` the one picked, an integer; `versions` the server's versions, 4 to 128 bytes; `max_frame` the largest frame the server reads, as in `hello`; `hello` the ETF bytes of the server's hello; `nonce` 32 random bytes; `proof` label `server` |
| `{:proof, proof, payload}` | client | `proof` label `client`; `payload` the ETF bytes of the client's payload below |
| `{:ready, payload, proof}` | server | `payload` the ETF bytes of the server's payload below; `proof` label `ready` |
| `{:refused, reason}` | server | `reason` an atom (see "Reasons on the wire") |
| `{:refused, :handshake, revisions}` | server | `revisions` the server's revisions, 4 to 32 bytes: it speaks none of the client's |
| `{:refused, :no_common_version, versions}` | server | `versions` the server's versions, 4 to 128 bytes: it speaks none of the client's |
| `{:refused, :replaced, proof}` | server | `proof` label `refused`: this run of the client was replaced |

Every `proof` is a 32-byte binary, or the atom `nil` when the side has
no secret. The payloads inside `proof` and `ready`:

<!-- payloads -->
| Payload | Inside | Fields |
|---|---|---|
| `{hello, instance, window}` | `:proof` | `hello` the client's hello map; `instance` 0 to 32 bytes, random for each run of the client (Tether sends 16); `window` |
| `{max_casts, max_cast_bytes}` | `:ready` | the server's `window`, and nothing else |

A `window` is `{max_casts, max_cast_bytes}`: how many casts, and how
many bytes of them, the side that sends it will hold unhandled. Both
are integers, the count 1 to 1,000,000, the bytes 1 to 2^60. Tether
sends `{1000, 16777216}` unless configured otherwise. A hello is a map
of plain data, `%{}` when a side has nothing to say.

### The first three frames are read as bytes

Until a side has proven itself, the other side never decodes what it
sends. `hello`, `welcome` and `proof` are matched against a fixed
layout instead, and anything else is refused unread. The layout:

```text
83 68 <arity>                     version, SMALL_TUPLE_EXT, exact arity
then each field, in order:
  atom    77 <len8> <name>        or 76 <len16>, 73 <len8>, 64 <len16>
  int     61 <u8>                 or 62 <i32 BE>
  binary  6d <len32 BE> <bytes>   the length within the field's bounds
  proof   6d <len32 BE> <bytes>   at most 64 bytes, or the atom nil
nothing after the last field
```

So a binary must be `6d`, never a bit string or a list, and a tuple must
be `68`. The hello of a client that speaks revision 5, and versions 1
and 2 of `"tiny"`, and reads frames of up to 1,048,576 bytes, with a
nonce of 32 bytes of `0x11`:

```text
83 68 06
  77 05 68656c6c6f                         hello
  6d 00000004 00000005                     revision 5
  6d 00000004 74696e79                     "tiny"
  6d 00000008 00000001 00000002            versions 1 and 2
  6d 00000004 00100000                     max_frame, 1,048,576
  6d 00000020 1111...11                    nonce, 32 bytes
```

```vector frame.hello
836806770568656c6c6f6d00000004000000056d0000000474696e796d000000
0800000001000000026d00000004001000006d00000020111111111111111111
1111111111111111111111111111111111111111111111
```

The welcome's `revision` and `version` are each read as an `int` of
that layout, which is why neither is more than 2,147,483,647. A hello of
exactly six elements has nothing after its last field; one of 7 to 16
is read as far as its sixth (see "Each side says the revisions of the
wire it speaks").

### The transcript T

Every proof covers the same transcript, the canonical bytes of a
12-tuple:

```text
T = canonical({revision, client_revisions, server_revisions,
               protocol, client_versions, server_versions, version,
               client_max_frame, server_max_frame,
               client_nonce, server_nonce, binding})
```

`revision` and `version` are the picks, integers. The lists of revisions
and of versions are lists of integers, as each side said them (not the
packed bytes), and each `max_frame` is an integer too. The rest are
binaries. `binding` is the TLS exporter, or empty over TCP. What the
client said comes before what the server said, whichever side computes
it.

Because the lists and the picks are in T, a proof made over one choice
of revision and version holds for no other: someone in the middle who
takes the newest out of the client's hello, or rewrites the server's
pick, makes the two sides compute different transcripts, and the next
proof fails. The same goes for a `max_frame` changed on the way. Without
a secret there are no proofs, and only the link (TLS) keeps all of these
as they were sent.

### Each proof is an HMAC with a label

```text
proof = HMAC-SHA256(secret, "tether " || label || 0x00 || u32_be(len(T)) || T || bytes)
```

The prefix `"tether "`, like the exporter label `EXPERIMENTAL-tether`,
is part of the wire: changing it would be a wire change.

<!-- macs -->
| Frame | Label | `bytes` | Key |
|---|---|---|---|
| `welcome` | `server` | the server's hello bytes, as in the frame | the server's first secret |
| `proof` | `client` | the payload bytes, as in the frame | the client's secret that checked the welcome |
| `ready` | `ready` | the payload bytes, as in the frame | the server's first secret |
| `{:refused, :replaced, proof}` | `refused` | `replaced` (8 ASCII bytes) | the server's first secret |
| `{:replaced, proof}` | `replaced` | empty | the server's first secret |

The MAC covers the bytes as sent; neither side re-encodes them. A
secret is at least 32 bytes. A side may hold a list of secrets, for
rotation: the server always proves with its first, and the client tries
each of its own against the welcome and uses the one that matched for
everything after.

Without a secret every proof is `nil`, and a side with no secret
accepts any proof. A side with a secret accepts only a 32-byte binary
equal to the one it computes.

### What each side checks, in order

The server:

1. Reads the start of the hello as bytes. Compressed: `:compressed`.
   Anything that does not start `{:hello, revisions`, or revisions
   that are not a list of revisions: `:not_a_hello`.
2. Picks the highest revision in both lists. None:
   `{:refused, :handshake, revisions}`, with its own.
3. Reads the rest of the hello as the revision picked lays it out. Any
   other layout, versions that are not a list of versions, or a
   `max_frame` of 0: `:not_a_hello`. A name not its own:
   `:wrong_protocol`.
4. Picks the highest version in both lists. None:
   `{:refused, :no_common_version, versions}`, with its own.
5. Computes T, sends `welcome`.
6. Reads `proof` as bytes. A wrong layout or a proof that doesn't hold:
   `:not_allowed`.
7. Decodes the payload. Compressed: `:compressed`. Not a term: `:not_a_term`. Not a 3-tuple with
   an `instance` of at most 32 bytes and a valid `window`: `:bad_hello`.
8. Checks the client's hello is a map of plain data: `:bad_hello`.
9. Runs its `authenticate:`. Refused, raised or too slow:
   `:not_allowed`.
10. Asks its listener whether this `instance` was already replaced under
    the id `authenticate:` gave: `{:refused, :replaced, proof}`. A
    listener that is stopping: `:closing`.
11. Sends `ready`, with its own window.

The client:

1. Sends `hello`.
2. Reads the answer as bytes: a `welcome`, `{:refused, :handshake,
   revisions}` or `{:refused, :no_common_version, versions}` (nothing
   in common: a failed dial, and a warning in the log that says which
   end to upgrade), or `{:refused, atom}` (taken as a failed dial; dial
   again later). Anything else, or revisions or versions that are not a
   list of them, a `max_frame` of 0, or a refusal whose list has one of
   the client's own in it, is `:not_a_welcome`.
3. Computes T and checks the welcome's proof with each of its secrets.
   None holds: `:server_not_proven`.
4. Checks `revision` is the highest revision in its own list and the
   server's: `:wrong_revision`. Then the same of `version`:
   `:wrong_version`.
5. Decodes the server's hello and checks it is a map of plain data. A
   hello that doesn't decode (an atom this side doesn't know) is
   `:hello_not_understood`, a failed dial with a warning that says this
   side is the older.
6. Runs its own `authenticate:` on the server's hello, if it has one.
7. Sends `proof`.
8. Reads and decodes the answer. `{:ready, payload, proof}`: checks the
   proof, decodes the payload, checks the window.
   `{:refused, :replaced, proof}` with a proof that holds: this
   run is `:replaced`, and waits and dials again as after any drop; with
   one that doesn't, or bare, it is a failed dial. `{:refused, atom}`: a failed dial.

On any failure the side closes the connection. Only the server sends a
refusal first. Each read waits at most 5 seconds, and the server allows
`handshake_timeout` (10 s) for everything from accepting the connection
to reading `:here`.

| Frame | Who reads it | Decoded |
|---|---|---|
| `hello` | server | never; its fields are used as bytes, and those after the sixth not at all |
| `welcome` | client | the frame never; the server's hello once the welcome's proof holds |
| `proof` | server | the frame never; the payload once the proof holds |
| `ready`, `refused` | client | the frame at once, the server having proven itself; the `ready` payload once its proof holds |

### `:here` comes first, and the id moves only then

The first frame a client sends after reading `ready` is the bare atom
`:here`, and it sends nothing else first. Until the server reads it,
the connection is arriving: it holds no id, replaces no one, runs
nothing and reads nothing else. On `:here` the server registers the
client's id, and an older connection under that id is told
`{:replaced, proof}` and closed. Any other first frame closes the
connection, as `:not_here`. A client may send calls and casts right
after `:here` without waiting.

## After the handshake: calls, casts and heartbeats

<!-- frames: connection -->
| Frame | From | Fields |
|---|---|---|
| `:here` | client | none; the first frame after `ready`, and only then |
| `{:call, ref, message, left}` | either | `ref` the call's number; `message` the ETF bytes of the message, plain data, or their length, an integer, when they come in parts; `left` milliseconds its caller still waits, or `nil` |
| `{:cancel, ref}` | either | the caller of `ref` stopped waiting |
| `{:reply, ref, reply}` | either | `reply` the ETF bytes of the reply, plain data, or their length when they come in parts |
| `{:fail, ref, reason}` | either | `reason` an atom (see "Reasons on the wire") |
| `{:cast, seq, message}` | either | `seq` the cast's number; `message` the ETF bytes of the message, plain data, or their length when they come in parts |
| `{:part, bytes}` | either | the next bytes, a binary of at least 1 byte, of the oldest message still coming in parts |
| `{:ack, seq}` | either | every cast up to `seq` has been handled |
| `{:ping, sent, handled}` | either | `sent` casts this side has sent on this connection; `handled` the highest of the other side's casts it has handled |
| `{:pong, sent, handled}` | either | the answer to a ping, the same fields from the answering side |
| `{:replaced, proof}` | server | another connection took this client's id; `proof` label `replaced` |
| `{:open, id, open, window}` | either | opens stream `id`; `open` the ETF bytes of what it is for, plain data; `window` the bytes of it the opener holds unread, 1 to 2,147,483,647 (see "Streams") |
| `{:keep, id, open, window, key, hello}` | either | as `open`, for a stream that is to outlive this connection; `key` 16 random bytes that name it from now on; `hello` 24 bytes (see "A stream that outlives its connection") |
| `{:resume, id, window, key, hello}` | either | opens stream `id` to carry on the stream `key`, from the side that opened that one |
| `{:accept, id, window}` | either | the other side's handler took stream `id`; `window` as in `open` |
| `{:refuse, id, reason}` | either | it did not; `reason` the ETF bytes of a term, plain data, at most 1,024 bytes |
| `{:bytes, id, bytes}` | either | the next 1 to 65,536 bytes of stream `id` |
| `{:credit, id, n}` | either | `n` more bytes of stream `id` may be sent to this side, 1 to 2,147,483,647 |
| `{:end, id}` | either | this side sends no more on stream `id` |
| `{:reset, id, reason}` | either | stream `id` is over, both ways; `reason` as in `refuse` |

Both sides send everything but `:here` and `:replaced`. Which messages
a side understands is its application's business: one it has no clause
for, or whose bytes it can't decode, is answered `:not_understood`.

A message or a reply is a binary inside its frame, the bytes of
`term_to_binary` of the term, so the frame always decodes and the
message is decoded alone. Two builds of an application deployed at
different times differ in which atoms each has loaded: a call naming an
atom only the newer one knows is not understood by the older, and
nothing else on the connection is touched. The frame's cap, the 16
levels and plain data hold of the message as they would of a term in
the frame, and a cast's size is still the length of its whole frame.

### A big message comes in parts

A message, a reply or a cast's message whose bytes are more than 65,536
is not put in its frame. Its length goes there instead, an integer
where the binary would be, and its bytes follow in `{:part, bytes}`
frames. Other frames go between the parts, so what waits behind a big
message is at most one part of it, never the whole:

```text
{:cast, 7, 6000000}         cast 7's message is 6,000,000 bytes, in parts
{:part, bytes}              its first bytes, 65,536 here
{:ack, 12}                  any other frame can come between two parts
{:call, 41, message, 5000}  a small call, whole: run as soon as it comes
{:part, bytes}              the next 65,536 bytes of cast 7's message
...                         and so on, to the last of the 6,000,000
```

A cast of 6 MB on a link of 500 KB/s takes twelve seconds. Sent in one
frame, a call of a few bytes behind it waited all twelve, and its
caller was told `:timeout` though the call had never left; heartbeats,
acknowledgements and cancels waited too. In parts, the call waits for a
part.

What holds:

- **Parts are of one message at a time, in order.** A part belongs to
  the oldest message whose frame said it comes in parts and that is not
  yet whole. A side may say a second message comes in parts before the
  first is whole; its parts follow the first's last.
- **Everything but the parts is read in the order it was written**, as
  if each message had come whole where its frame came. A call in parts
  takes its number, a handler's slot and its bytes against
  `max_call_bytes` when its frame comes, and its handler starts, with
  its deadline, when its last part comes. A cast in parts takes its
  number and its bytes against the window when its frame comes, and is
  handled once whole, in its turn: a cast after it waits for it. A
  ping's `sent` counts it from its frame. A reply in parts goes to its
  caller once whole; until then the call still waits, and can time out.
- **A message in parts counts as its frame and its length together**:
  the size the other side's `max_frame`, the byte window and
  `max_call_bytes` hold it to.
- **At most 64 messages are said to come in parts and not yet whole**,
  each way. A sender with 64 under way holds the next, and every frame
  after it, until one is whole.
- **A part is 1 byte or more, and no more than the message still
  needs.** Tether sends at most 65,536 bytes a part, and
  as few as 2,048 on a slow link, and a message of 65,536 bytes or
  less whole; a receiver takes a message whole at any size up
  to its `max_frame`, and parts of any size.

A call or a cast in parts that is refused (`:busy`, `:refused`, no
handler, a number said before) is answered as one that came whole, when
its frame comes; its parts are read and dropped. A reply in parts to a
call no one waits on any more is read and dropped once whole.

### A call carries its number and its deadline

`ref` is an integer, and the numbers a side sends on one connection
only grow. Tether numbers from 0 for each peer, and the numbering goes
on across reconnections, so a connection's first call need not be 0.
The receiver runs a number at most once: one not above every number it
has seen on this connection is answered `{:fail, ref, :refused}`.

`left` is what is left of the caller's time, in whole milliseconds,
when the call is sent. Tether never sends a call with nothing left,
nor one whose caller stopped waiting while it waited behind other
frames to be written: such a call never left.
The receiver stops the handler at `left` or at its own `call_handler_timeout`
(60 s), whichever comes first. It tells the caller `{:fail, ref,
:timeout}` only when its own limit came first; at `left`, the caller
has stopped waiting, and nothing is sent. A call that arrives with `left`
`0` takes its number, isn't run and isn't answered.

Every call gets one `reply` or one `fail`, unless it was cancelled or
ran out its `left`. Replies come in any order. A `reply` or `fail` for a
number the caller no longer waits on is dropped. A caller whose time is
up, or who has gone, sends `{:cancel, ref}`; the receiver stops that
handler and answers nothing. A cancel for a call not running is
ignored.

| The receiver of a call | Answers |
|---|---|
| Runs it, and the handler returns plain data | `{:reply, ref, reply}` |
| The handler returns something that is not plain data, or a reply whose frame is more than the caller's `max_frame` | `{:fail, ref, :bad_reply}` |
| The handler raises, or dies | `{:fail, ref, :raised}` |
| `max_calls` (100) handlers already running | `{:fail, ref, :busy}` |
| No clause of its handler matches the message, it has no handler, or the message's bytes don't decode there (an atom it doesn't know) | `{:fail, ref, :not_understood}` |
| The message is not plain data (a compressed term included), or its number was said before | `{:fail, ref, :refused}` |
| Its own `call_handler_timeout` passed before `left` | `{:fail, ref, :timeout}` |

`:not_understood` is how two sides at different versions of an
application find out what the other lacks: the call was not run, the
connection stays up, and the caller is told `{:error, :not_understood}`.

The caller takes a `reply` that is not plain data as
`{:error, :bad_reply}`, one whose bytes it can't decode (an atom it
doesn't know) as `{:error, :reply_not_understood}`, and a `fail` with a
reason not in "Reasons on the wire" as `{:error, :failed}`. Both of the
first two were answered: the call ran, and only its answer is lost.

### A sender keeps within the other side's frame

Each side said in the handshake the largest frame it reads, and a frame
over it would close the connection. So the sender checks the length of
each frame it is about to send, the ETF bytes without the 4-byte prefix,
against what the other side said; for a message in parts, the length of
its frame and of the message together:

| A frame over the other side's `max_frame` | The sender |
|---|---|
| a call | doesn't send it: `{:error, {:invalid, :too_big}}` |
| a cast | doesn't send it: `{:error, {:invalid, :too_big}}` |
| a reply | sends `{:fail, ref, :bad_reply}` in its place |

Every other frame is a few integers and atoms.

### Casts are numbered, windowed and acknowledged

On each connection, each way, casts are numbered from 1 and go up by 1.
The receiver takes them only in order: any other number closes the
connection as `:gap`.

Each side said in the handshake how many casts, and how many bytes of
them, it will hold unhandled. A cast's size is the length of its frame:
the length prefix's value, the ETF bytes, not counting the 4 bytes of
the prefix. A cast in parts counts its frame's length and its message's
together, from when its frame is sent or read. A sender keeps within
the smaller of the other side's window and its own limits:

| Sender, before a cast of `size` bytes | Then |
|---|---|
| `size` is more than the byte window, or than the other side's `max_frame` | never sendable: `{:error, {:invalid, :too_big}}` |
| `sent - acked >= count window`, or `unacked bytes + size > byte window` | not sent: `{:error, :busy}` |
| otherwise | sent as `seq = sent + 1`; its bytes count until acknowledged |

| Receiver, on `{:cast, seq, message}` | Then |
|---|---|
| `seq` is not one more than the last | closes, `:gap` |
| `received - handled >= its count window`, or `held bytes + size > its byte window` | closes, `:overloaded` |
| a cast it won't handle (bytes it can't decode, not plain data, no clause of its handler matches it, no handler) | takes its number and bytes, drops it, acknowledges it in turn |
| otherwise | handles casts one at a time, in order |

The receiver acknowledges the highest number it has handled, never one
it has only received: `{:ack, n}` covers every cast up to `n`. It sends
one when it has handled every cast received, or when it has handled
half its count window (at least 1) since it last said. Each heartbeat
says it too. The sender drops casts up to `n` and their bytes. An `n`
below one already said, or above the casts sent, closes the connection
as `:bad_ack`.

When the connection ends, the sender still holds every cast not
acknowledged; Tether hands them back to the application. A new
connection starts both ways from 1 again.

### A heartbeat says how many casts were sent

Once up, each side sends `{:ping, sent, handled}` every `heartbeat_ms`
(15 s), and answers each ping with `{:pong, sent, handled}`. `sent` is
the number of casts this side has sent on the connection, so it must
come after those casts in the stream. `handled` is the same as an
`{:ack, handled}`.

The receiver of either checks that `sent` equals the casts it has
received, which shows a lost cast even when it was the last one, else
closes as `:gap`; and takes `handled` as an acknowledgement. Any frame
counts as hearing from the other side; nothing heard for `dead_after_ms`
(45 s), checked at each heartbeat, closes the connection. A peer in
another language that answers every ping stays up.

A side may send pings between heartbeats too, and every one is
answered, in the order they came and without waiting for a heartbeat.
Tether sends one before the first bytes of a stream or of a message in
parts on a connection, and others among them, and holds back more of
those bytes until a pong says enough have been read. A peer that answers
none is sent none of them for `send_timeout`, and then all of them, as
fast as the connection takes them.

### `:replaced` sends a client away, under proof

When a newer connection says `:here` under the same id, the server
sends the old one `{:replaced, proof}`, then reads and drops whatever
comes for `linger` (1 s), and closes. A client whose proof holds is
`:replaced`: it waits, as after any drop, and dials again with the same
`instance`, which the server refuses with `{:refused, :replaced, proof}`
while the id is held. One whose proof doesn't hold closes the
connection and dials again. A server that is sent `{:replaced, _}`
closes the connection as `:not_an_envelope`.

### Streams

A stream is ordered bytes, both ways, inside the connection; a peer
that speaks only revision 5 has none, and a frame of a stream on a
revision 5 connection is no envelope there.

Ids are the opener's. A client numbers its streams 1, 3, 5 and so on, a
server 2, 4, 6, each bigger than the last it opened, up to
2,147,483,647, never used twice on one connection; a new connection
starts again. So an id says whether its stream is open, over (opened
before, gone now), or was never opened.

```text
opener                                         other side
  |-- {:open, id, open, window} ----------------->|  its handler decides
  |<- {:accept, id, window} | {:refuse, id, reason}
  |-- {:bytes, id, bytes} ... {:end, id} --------->|
  |<- {:bytes, id, bytes} ... {:end, id} ----------|
  |<- {:credit, id, n} ... -- {:credit, id, n} --->|
  |<-------------- {:reset, id, reason} ---------->|  either, at any time
```

Each side says, in `open` or `accept`, how many bytes of the stream it
holds unread, its window. A sender never has more than that of the
other side's window outstanding: it starts with the window it was told,
spends one byte of it per byte sent, and gets more back with `credit`.
A receiver says `credit` for the bytes it has read once they are half
its window or more. `end` and `reset` go after the stream's bytes sent
before them; bytes of a stream go in their order, and frames of other
streams and of calls and casts may go between them.

Each direction ends with its own `end`. A stream is over once both
directions have ended and the receiver has read everything, or at a
`reset` from either side, which ends both directions at once. A frame
for a stream that is over is on its way from before the other side heard
so: it is dropped. What came before a `reset` is still read, before the
reset is.

### A stream that outlives its connection

Revision 7. A stream opened with `keep` in place of `open` is carried by
one ordinary stream after another, a *leg* on each connection. A leg is
opened, accepted, refused, credited and ended as any stream is; its
bytes are not the application's own but the pieces below. Its first leg
is opened with `keep`. When a connection ends and the next is up, the
side that sent `keep` opens the next leg on it with `resume`, naming the
same `key`; the other side never does. A connection carries one leg of a
stream, at most.

```text
opener                                              other side
  |-- {:keep, id, open, window, key, hello} -------->|  its handler decides
  |<- {:accept, id, window} -------------------------|
  |<- {:bytes, id, hello, then pieces} --------------|
  |-- {:bytes, id, pieces} ------------------------->|
  x  the connection ends; another comes up           x
  |-- {:resume, id, window, key, hello} ------------>|  it has the stream `key`
  |<- {:accept, id, window} -------------------------|  of this same peer
  |<- {:bytes, id, hello, then pieces} --------------|
```

Each side says one hello a leg: the opener in its frame, the other as
the first 24 bytes it sends on the leg. The opener sends no piece until
it has read it. Integers are unsigned and big-endian:

| Bytes | Field | |
|---|---|---|
| 8 | `got` | the bytes of the stream it has received, on every leg together |
| 8 | `read` | how many of those its application has read |
| 4 | `window` | the bytes it holds, 1 to 2,147,483,647 |
| 4 | `ms` | how long it waits for the next connection; 0 for not at all |

On the first leg the stream's window and its wait become the smaller of
the two sides'; every later hello says those. Then, in any order, on
either side:

<!-- pieces -->
| Piece | Bytes | What it says |
|---|---|---|
| bytes | `00`, their number (4 bytes, at least 1), then they | the next bytes of the stream |
| taken | `01`, `read` (8 bytes) | its application has read this many in all; sent once half a window more has been |
| end | `02` | it sends no more, after every byte before this |
| reset | `03`, the reason's length (2 bytes, at most 1,024), then the reason, as in `reset` | the stream is over, both ways, after every byte before this |
| has the end | `04` | it has the other side's end, and so everything before it |
| has the reset | `05` | it has the other side's reset |

The rules:

- **A side sends from the other's `got`.** The first bytes on a leg are
  those at that offset. So none is lost and none comes twice.
- **It sends no byte past `read` + the window**, by the last `read` it
  was told, in a hello or in taken, and holds each byte until it is told
  it was read. So neither side holds more than a window unread and a
  window sent, besides the leg's own window.
- **An end and a reset are said again on every leg** until the other
  side says it has them. Each, and each word that it has them, is said
  once on a leg at most: one the other side has already answered on this
  leg is not answered again. What came before a reset is still sent first.
- **The leg is read whether or not the application reads**, so what is
  taken is heard while the stream's own window is full.
- **When it is over the other side ends the leg**, with `end`, and the
  opener does then. It is over for a side once it has said it has the
  other's end and been told the other has its own, or once it has said it
  has the other's reset, or been told the other has its own. An opener
  for which it is over but whose leg was cut opens one more, to hear.
- **Once everything has crossed, that is how it ended.** A side that has
  the other's end, and was told that the other has its own, answers a
  reset that comes after with `05` and otherwise lets it go. An opener
  that is refused `:gone` then has lost nothing.

A `resume` is refused with one of these reasons; the opener takes any it
doesn't know as `:gone`:

| Reason | Then |
|---|---|
| `:gone` | the other side has no such stream of this peer: its time ran out, it was never here, or its hello can't be true. It ends, as at the end of a connection |
| `:done` | the other side had it, and it is over: everything arrived, both ways |
| `:busy` | `max_streams` are open on the connection, or it has carried a leg of this stream already: try again |

A stream is found only under the identity that opened it, the id its
`authenticate:` gave. A peer with another id that sends the right `key`
is refused `:gone`, as one that made it up is.

A hello whose `got` is less than what was already said to be read or
more than was sent, whose `read` is over its `got` or less than was said
before, or whose `window` or `ms` is not the one agreed; bytes past the
window; an end, a reset or a word that it has either, said twice on a
leg; and any piece not in the table: the side that finds one resets
the leg and ends the stream. The connection stays up.

### What a receiver refuses

| What arrives | What the receiver does |
|---|---|
| A frame over its `max_frame_bytes`, which a sender that keeps to this page never sends | closes |
| A message in parts whose frame and length together are over its `max_frame_bytes` | closes (`:too_big`) |
| A 65th message said to come in parts while 64 are not yet whole | closes (`:overloaded`) |
| A part when no message is coming in parts, an empty one, or one longer than what the message still needs; a length that is not an integer of at least 1 | closes (`:not_an_envelope`) |
| Bytes that are not one ETF term, a compressed term, or an atom it doesn't know in the envelope itself | closes (`:not_a_term`, `:compressed`) |
| A frame over 64 KB that is not a tuple of atoms, integers and binaries (every envelope above that can be that big is one) | closes (`:not_an_envelope`) without decoding it, so it can't grow 16 times in memory first |
| Any term not in the table above, a field of the wrong kind (a `ref` that is not an integer, a message or a reply that is not a binary, a `left` that is negative or not an integer or `nil`), `:here` again, `{:replaced, _}` sent to a server | closes (`:not_an_envelope`) |
| A stream frame on a revision 5 connection, or `keep` or `resume` on a revision 6 one, or either with a `key` not of 16 bytes or a `hello` not of 24; an `open` whose `id` is the receiver's own kind (odd for a client's, even for a server's), not bigger than the other side's last, or past 2,147,483,647; a `window` or `credit` not 1 to 2,147,483,647, or credit that makes what may be sent more than that; any stream frame for an `id` never opened; `bytes` empty or over 65,536 bytes, or `bytes` or `end` after that side's `end`; an `accept` or `refuse` for a stream not waiting for one; a `reason` over 1,024 bytes | closes (`:not_an_envelope`) |
| `bytes` past the window the receiver gave | closes (`:overloaded`) |
| An `open` (or a `keep`, or a `resume`) while `max_streams` have a place (a stream has its own until it is over and the receiver's handler of it has ended), or past a listener's `max_listener_bytes` | `{:refuse, id, :busy}`, and stays up |
| Any stream frame for a stream that is over | dropped |
| A cast out of order, a heartbeat whose `sent` is wrong | closes (`:gap`) |
| Casts past the window | closes (`:overloaded`) |
| An acknowledgement out of range | closes (`:bad_ack`) |
| A call it won't run, its message's bytes undecodable here included | `{:fail, ref, reason}`, and stays up |
| A cast it won't handle, its message's bytes undecodable here included | skipped, numbered and acknowledged, and stays up |
| A `reply` whose bytes it can't decode | its caller is told `{:error, :reply_not_understood}`, and it stays up |
| A `reply` or `fail` for a call no one waits on | dropped |

Closing sends nothing.

## Reasons on the wire

`{:refused, reason}`, before `ready`:

<!-- refused-reasons -->
| Reason | Why |
|---|---|
| `:compressed` | the hello, or the proof's payload, was a compressed term |
| `:handshake` | sent as `{:refused, :handshake, revisions}`: no revision is in both the client's list and the server's |
| `:not_a_hello` | the first frame is not a hello of the layout above, or its revisions or versions are not a list of them, or its `max_frame` is 0 |
| `:wrong_protocol` | the hello names another protocol |
| `:no_common_version` | sent as `{:refused, :no_common_version, versions}`: no version is in both the client's list and the server's |
| `:not_allowed` | no proof frame, a proof that doesn't hold, or `authenticate:` refused |
| `:not_a_term` | the proof's payload is not a term; from an honest client, its hello names an atom the server doesn't know (the client warns that the server is the older) |
| `:bad_hello` | the payload is not `{hello, instance, window}`, or the client's hello is not a map of plain data |
| `:replaced` | sent as `{:refused, :replaced, proof}`: this run of the client was replaced under its id |
| `:closing` | the listener is stopping |

A server whose socket fails during the handshake may try to send the
socket's error as the reason (`:timeout`, `:closed`, `:emsgsize`). A
client takes any atom it doesn't know as a failed dial.

`{:fail, ref, reason}`, for a call:

<!-- fail-reasons -->
| Reason | Why |
|---|---|
| `:refused` | the message is not plain data, or its number was said before |
| `:busy` | `max_calls` handlers are running (the caller is given `{:error, {:remote, :busy}}`) |
| `:not_understood` | no clause of the receiver's handler matches the message, it has no handler, or the message's bytes don't decode there |
| `:raised` | the handler raised or died |
| `:bad_reply` | the handler's reply is not plain data, or its frame is more than the caller's `max_frame` |
| `:timeout` | the receiver's `call_handler_timeout` passed before the caller's deadline |

## Test vectors

All byte strings are hex. Each is checked by `test/wire_doc_test.exs`.

| Vector | Where it comes from |
|---|---|
| `canonical.example` | `Tether.Canonical.encode/1` of the worked example |
| `versions.example` | what the real client sends for `versions: [1, 2]` |
| `revisions.example` | what this build says it speaks |
| `frame.hello`, `frame.hello.later`, `frame.refused.handshake`, `frame.call`, `frame.cast`, `frame.cast.parts`, `frame.part` | `:erlang.term_to_binary/1`, and the same bytes made and taken by the real handshake, `Tether.Peer.Core` and its writer |
| `hs.*` | case "tcp, one version" of `formal/handshake/vectors.json`, recomputed from the formulas above |
| `tls.exporter.*` | a real TLS 1.3 connection through `Tether.Transport.TLS` |

A client calls `{:echo, "hi"}` as its first call, with 5 seconds
left:

```text
83 68 04
  77 04 63616c6c          call
  61 00                   ref 0
  6d 00000010             the message, 16 bytes:
    83 68 02                {:echo, "hi"}, a term of its own
      77 04 6563686f
      6d 00000002 6869
  62 00001388             left, 5000 ms
```

```vector frame.call
836804770463616c6c61006d0000001083680277046563686f6d000000026869
6200001388
```

On the wire it is preceded by its length, `00000025`. The first cast,
`{:note, 7}`:

```text
83 68 03
  77 04 63617374          cast
  61 01                   seq 1
  6d 0000000b             the message, 11 bytes:
    83 68 02                {:note, 7}, a term of its own
      77 04 6e6f7465
      61 07
```

```vector frame.cast
83680377046361737461016d0000000b83680277046e6f74656107
```

This cast counts 27 bytes against the byte window.

A cast whose message is 100,000 bytes goes in parts. Its frame, the
first cast on the connection:

```text
83 68 03
  77 04 63617374          cast
  61 01                   seq 1
  62 000186a0             the message's length, 100,000: it comes in parts
```

```vector frame.cast.parts
83680377046361737461016200
0186a0
```

It counts 100,016 bytes against the byte window, its frame's 16 and its
message's 100,000. Its parts follow, here two,
of 65,536 bytes and of 34,464; Tether sends smaller ones on a slow
link. A part of the three bytes `01 02 03`:

```text
83 68 02
  77 04 70617274          part
  6d 00000003 010203      the bytes
```

```vector frame.part
836802770470617274
6d00000003010203
```

The handshake, from `formal/handshake/vectors.json`, case "tcp, one
version": both sides speaking revision `5` alone, protocol `demo`, both
speaking version `1` alone, so the picks are `5` and `1`; each reading
frames of up to 1,048,576 bytes; client nonce 32 bytes of `0x11`, server
nonce 32 bytes of `0x22`, an empty binding, and the secret 32 bytes of
`k` (`0x6b`). The bytes each proof covers are given in the file; the
transcript:

```vector hs.transcript
740000000c6900000001356c000000016900000001356c000000016900000001
35620000000464656d6f6c000000016900000001316c00000001690000000131
6900000001316900000007313034383537366900000007313034383537366200
0000201111111111111111111111111111111111111111111111111111111111
1111116200000020222222222222222222222222222222222222222222222222
22222222222222226200000000
```

```vector hs.mac.welcome
95f9468d448021b1522a83bbfaa18ba4e73b36ffefe1e7b4a70a83ae76122b52
```

```vector hs.mac.proof
27077af37153354bdbee2e4f31c021ace0195774dfc03fc5b1860fc1264bed57
```

```vector hs.mac.ready
68c8da904aa46221c14f5321f42bb428a879846a7b01d6dd81afe0ee1e9ac94e
```

```vector hs.mac.refused
99d40d4ce981b6666de30478550052ab939c3b129e7a5ccb28558945cdffc3ac
```

```vector hs.mac.replaced
c47ae98caae576265fbaf0f5f58dff5ec79ccb53c2857f82b29a1b66d07a0b1f
```

The file's second case is the same over TLS, with a binding, a client
that says revisions 5 and 6 to a server that says 5, so the pick is 5; a
client that speaks versions 1, 2 and 3 and a server that speaks 2, 3 and
4, so the pick is 3; and a server that reads frames of up to 100,663,296
bytes.

## What a second implementation must get right

1. **The canonical encoding.** Integers are decimal text, not binary,
   and a list of revisions or versions is a canonical list of integers,
   not the packed bytes that travel; a `max_frame` is an integer too.
   Get this wrong and every proof differs.
2. **The transcript's order and the MAC's framing.** The revision
   picked, client revisions, server revisions, name, client versions,
   server versions, the version picked, client `max_frame`, server
   `max_frame`, client nonce, server nonce, binding last, on both sides.
   Then `"tether "`, the label, one zero byte, T's length as 4 bytes,
   T, and the bytes exactly as they were sent.
3. **The first three frames as exact bytes.** Binaries as `6d`, tuples
   as `68`, integers as `61` or `62`, nothing trailing, a 32-byte nonce,
   revisions and versions packed 4 bytes each and ascending, and no atom
   the other side doesn't know.
4. **Both picks, checked on both sides.** The server picks the highest
   revision and the highest version in both lists; the client works
   each out again and refuses any other.
5. **What never changes.** A hello starts `{:hello, revisions`, whatever
   revision wrote it, and a server with none of them answers
   `{:refused, :handshake, revisions}`. Read a longer hello as far as
   your own revision's fields.
6. **The other side's `max_frame`.** Never send a frame longer than the
   other side said it reads.
7. **The cast window in frame bytes.** A cast's size is its ETF length
   without the 4-byte prefix (in parts: its frame's and its message's);
   numbers start at 1 on every connection; acknowledge only what was
   handled; a ping's `sent` comes after the casts it counts.
8. **`:here`, then numbered calls with a deadline.** `:here` first and
   once; call numbers that only grow; `left` in milliseconds or `nil`,
   never negative; answer every ping.
9. **A message and a reply as bytes of their own.** Encode the term,
   then put the binary in the frame. A receiver decodes it alone, and
   one it can't decode fails that message, never the connection.
10. **Big messages in parts, one at a time.** Its length in its frame,
    then its parts, after any earlier message's; take everything else in
    order as it comes, and run or hand on the message once whole. Take
    whole messages of any size too.
