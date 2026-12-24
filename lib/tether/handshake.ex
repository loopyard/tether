defmodule Tether.Handshake do
  @moduledoc false
  # The handshake, both sides of it, and every proof Tether makes or
  # checks. It speaks only to the transport it is given: what the server
  # does with a client that has proven itself (`authenticate:`, registering
  # with its listener) is passed in as functions, and what a side does with
  # the result (telemetry, refusing, coming up) is `Tether.Peer`'s.
  #
  # ## On the wire
  #
  #     client -> server   {:hello, revisions, protocol, versions, max_frame, nonce}
  #     server -> client   {:welcome, revision, revisions, version, versions, max_frame,
  #                         hello_bytes, nonce, proof}
  #                        | {:refused, reason} | {:refused, :handshake, revisions}
  #                        | {:refused, :no_common_version, versions}
  #     client -> server   {:proof, proof, bytes of {hello, instance, window}}
  #     server -> client   {:ready, bytes of window, proof}
  #                        | {:refused, reason} | {:refused, :replaced, proof}
  #
  # where `revisions` is the revisions of the handshake itself a side
  # speaks, as 32-bit integers one after another, smallest first, at most
  # 8 of them, and `revision` the one the server picked: the highest both
  # speak. `max_frame` is the largest frame the side that says it reads
  # once the handshake is done (`max_frame_bytes:`), as one 32-bit
  # integer. `protocol` is the name of what the two applications speak
  # (`protocol:`), `versions` the versions of it a side speaks
  # (`versions:`), as 32-bit integers one after another, smallest first,
  # at most 32 of them, and `version` the one the server picked: the
  # highest both speak. `window` is `{max_casts, max_cast_bytes}`: how
  # many casts, and how many bytes of them as they come on the wire, the
  # side that says it holds unhandled (`Tether.Casts`).
  #
  # then the first frame on the connection, which the server waits for
  # before it takes the client's id from whoever held it:
  #
  #     client -> server   :here
  #
  # and once the connection is up, one frame more is proven:
  #
  #     server -> client   {:replaced, proof}
  #
  # Two things are the same in every revision, so that two builds that
  # share none can still say so: a hello is a tuple that starts `{:hello,
  # revisions, ...`, and a server with none of them answers `{:refused,
  # :handshake, revisions}` with its own. Everything else belongs to the
  # revision picked. A client writes its hello before it knows the pick,
  # so a later revision adds to a hello only at its end, and a server
  # reads the fields of the revision it picks and nothing after them.
  #
  # Each hello travels as the bytes
  # of its term, so its proof can be checked before it is decoded. Until the
  # handshake is done, frames are capped at `max_hello_bytes:` (64 KB), and nothing
  # from a side that hasn't proven itself is decoded: its frames are read as
  # bytes (`Tether.Frame`), which is why the versions travel as bytes.
  #
  # Every proof is an HMAC-SHA256 with the shared `secret:` over a label,
  # the transcript T, and the bytes the frame carries:
  # `hmac(secret, "tether " <> label <> <<0>> <> <<byte_size(T)::32>> <> T <> bytes)`.
  # T is the canonical bytes (`Tether.Canonical`) of the revision
  # picked, the revisions the client said, the revisions the server said,
  # the protocol's name, the versions the client said, the versions the
  # server said, the version picked, the client's and the server's
  # largest frame, the client's and the server's nonces, and over TLS the
  # TLS session's exporter (`Tether.Transport.binding/1`; empty
  # otherwise). So no proof can be replayed into another handshake;
  # someone in the middle can't take a revision or a version out of
  # either list to make the two speak an older one, nor change the one
  # picked, nor change the frame either side said it reads; over TLS a
  # proof made on one connection is no use on another; and no proof made
  # under one revision passes under another. Each label is used for one
  # frame only, so no proof passes as another's. Without a secret there
  # are no proofs: each is `nil`, and anything is accepted, so what keeps
  # the revisions, the versions and the frames from being changed on the
  # way is then the link alone (TLS).
  #
  # `secret:` may be a list, to change a secret without stopping anything.
  # A server proves with the first. A client takes a welcome proven with
  # any of its own, and uses that one for the rest of the connection. So
  # give every client the new secret beside the old, then change the
  # server's, then take the old one away.
  #
  # **hello** proves nothing. It says the revisions of the handshake the
  # client speaks, names the protocol, and carries the versions the client
  # speaks, the largest frame it reads and a fresh nonce. A client with no
  # revision the server speaks is refused `{:refused, :handshake,
  # revisions}`, the server's own, which the client turns into a sentence
  # that says which end is the older (`:no_common_revision`). Nothing
  # proves that refusal: nothing was agreed to prove it with, it is a
  # failed dial like any other, and the sentence is made on the client
  # from a few bounded integers, never from text the other end sent. A wrong
  # name is refused `:wrong_protocol`, and a client with no version the
  # server speaks `{:refused, :no_common_version, versions}`, the server's
  # own, which the client turns into a sentence the same way.
  #
  # **welcome** (label `server`) covers T and the server's hello as bytes.
  # It says the revision and the version the server picked, the revisions
  # and the versions it speaks, and the largest frame it reads. The
  # server proves itself first: the client decodes nothing of the
  # server's, and sends nothing of its own, until this proof holds. Then
  # the client checks each pick is the highest in both lists
  # (`:wrong_revision`, `:wrong_version` otherwise), and its own `authenticate:`, if it has
  # one, sees the server's hello, proven, and can turn the server down
  # before the client says anything more: the handshake doesn't name the
  # server, so this is how a client knows it reached the one it meant.
  #
  # **proof** (label `client`) covers T and the bytes of the client's hello,
  # its `instance` (random for each run of a client, so a listener knows a
  # run it has replaced) and its window. The server decodes those bytes
  # only once the proof holds.
  #
  # **ready** (label `ready`) covers T and the bytes of the server's
  # window.
  #
  # **here** proves nothing by itself: it is the first frame on a
  # connection whose handshake is done, sent by the peer
  # (`Tether.Peer.Core`), not here. A server's handshake can finish
  # after its client gave up on it (a slow `authenticate:`, a `:ready`
  # that came too late); a server that took the id then would evict the
  # connection the client is really on. So `server/4` only asks whether
  # the run may come in (`callbacks.admit`), and the id is taken when
  # `:here` is read. Over TLS only the client that did this handshake can
  # say it. Over plain TCP, whoever can write to the connection can, as
  # they can say anything else after the handshake: see docs/security.md.
  #
  # **refused** is bare, and taken as no more than a failed dial, except for
  # `{:refused, :replaced, proof}` (label `refused`, over T and
  # `"replaced"`): it tells a client it was replaced, so it is believed only under
  # the server's proof, and only after the client's proof. One said bare,
  # or before the welcome, is `{:refused_before_proof, :replaced}`.
  #
  # **replaced** on a live connection (label `replaced`, over T and `""`)
  # says so too, so it is believed only under the server's
  # proof over that connection's handshake; see `replaced_frame/2` and
  # `replaced?/3`.
  #
  # ## Who does what
  #
  # `client/4` and `server/4` (and `client/5` and `server/5`, which a test
  # gives the revisions to speak) close the transport on every failure, and
  # leave it open on success. What they give says which secret the
  # connection was proven with as its place in `secret:` (0 for the first),
  # never the secret: what they give goes to the peer in a message, and a
  # message can be printed in a crash report. The one function either runs that isn't
  # passed in is the client's `authenticate:` from its options, run as the
  # server's is, in a process of its own within `authenticate_timeout:`. `server/4` sends nothing when it fails: it
  # says what to refuse with, `{:refuse, frame, reason}`, and the peer sends
  # `frame`, says `reason` to `:telemetry`, and closes.

  alias Tether.{Callback, Canonical, Codec, Frame, Options, Transport}

  @hello_ms 5_000

  # On the wire: changing it is a wire change.
  @mac_prefix "tether "

  # The handshake's own revision. A change to the handshake, or to what
  # either side says once it is up, gets a new number. Each side says the
  # revisions it speaks, the server picks the highest both do, and the
  # pick is first in T, with both lists, so every proof covers them. A
  # peer that shares none is refused (`:handshake`) instead of misread.
  #   2: the window of casts is a count.
  #   3: the window is {count, bytes}; calls carry their deadline and can
  #      be cancelled ({:call, ref, message, left}, {:cancel, ref}); the
  #      revision is in T.
  #   4: the client's first frame after :ready is :here, and the server
  #      takes its id (replacing whoever held it) only on reading it.
  #   5: a protocol's name and versions in place of a contract's name and
  #      fingerprint: the hello says the versions the client speaks, the
  #      welcome the one picked and the server's, all of it in T. No
  #      shapes travel. The hello says the revisions the client speaks
  #      and the welcome the one picked and the server's, in T: from here
  #      on a revision can be added without both ends moving together.
  #      Each side says the largest frame it reads (`max_frame_bytes:`),
  #      in T. A call's message, a reply and a cast's message each travel
  #      as bytes of their own inside the frame, so one with an atom the
  #      other side has never loaded fails alone. A server with no
  #      version in common says its own: {:refused, :no_common_version,
  #      versions}.
  #   6: streams (`Tether.Stream`): seven frames after the handshake,
  #      `{:open, id, open, window}`, `{:accept, id, window}`,
  #      `{:refuse, id, reason}`, `{:bytes, id, bytes}`, `{:credit, id,
  #      n}`, `{:end, id}` and `{:reset, id, reason}`. The handshake is
  #      revision 5's: only what may be said once it is done is new.
  #   7: streams that outlive their connection (`Tether.Resume`): two
  #      frames more, `{:keep, id, open, window, key, hello}` and
  #      `{:resume, id, window, key, hello}`, each answered as an `:open`
  #      is. The handshake is revision 5's still.
  @revision 7
  # The revisions this build speaks, smallest first. A build that speaks
  # a newer one keeps the one before it here for as long as peers that
  # speak only that are running.
  @revisions [5, 6, @revision]
  @any 0xFFFFFFFF

  # How many versions a side may say it speaks, how big one may be (what
  # `Tether.Frame` reads as an integer), and how long a protocol's name.
  @max_versions 32
  @max_version 0x7FFFFFFF
  @max_name 255

  # How many revisions of the handshake a side may say it speaks, and how
  # long a hello may be: the six fields of this revision, and room for
  # what later ones add at its end.
  @max_revisions 8
  @hello_arity 6
  @max_hello_arity 16

  # The largest frame that can be said: the length before a frame is 32
  # bits.
  @max_frame 0xFFFFFFFF

  @typedoc "What both sides' proofs cover: canonical bytes, see the moduledoc."
  @type transcript :: binary()
  @typedoc "A version of a protocol, as `versions:` lists them."
  @type version :: pos_integer()
  @typedoc "A revision of the handshake, and of what is said once a connection is up."
  @type revision :: pos_integer()
  @typedoc "How many casts, and how many bytes of them, a side says it holds unhandled."
  @type window :: {pos_integer(), pos_integer()}
  @typedoc "The server's side effects, run once the client has proven itself."
  @type callbacks :: %{
          authenticate: (map() -> {:ok, term(), map()} | {:error, term()}),
          admit: (term(), binary() | nil -> :ok | {:error, term()})
        }

  # ---- the client ----

  @doc """
  How many versions `versions:` may list, the biggest one may be, and how
  many bytes a protocol's name may be: `{versions, version, name}`.
  """
  @spec limits() :: {pos_integer(), pos_integer(), pos_integer()}
  def limits, do: {@max_versions, @max_version, @max_name}

  @doc "The revisions of the handshake this build speaks, smallest first."
  @spec revisions() :: [revision(), ...]
  def revisions, do: @revisions

  # This build's revisions, or those the options say to speak in their
  # place (`revisions:`, internal: a test being an older build).
  defp spoken(opts) do
    case Options.get(opts, :revisions) do
      nil -> @revisions
      revisions -> revisions
    end
  end

  @doc """
  The client's side, on a transport just connected: says hello with the
  revisions and the versions it speaks, checks the server's proof and
  the revision and the version it picked, and only then decodes the
  server's hello and sends its own, with `instance`. Reads within
  `connect_timeout:` (5 s) a step. Closes the transport on every failure.

  What it gives says the `revision` and the `version` picked, and
  `max_frame_bytes`: the largest frame the server said it reads.

  `{:error, {:no_common_revision, theirs, hint}}` is a server that speaks
  none of this side's revisions: `theirs` is the revisions it said it
  speaks, and `hint` a sentence for whoever runs this side, saying which
  end to upgrade. Nothing proves it; it is a failed dial. `{:error,
  {:no_common_version, theirs, hint}}` is the same of the protocol's
  versions. `{:error, :hello_not_understood}` is a server's hello this
  side could not decode: most often, an atom it has never loaded.

  With `authenticate:` in `opts`, `fn server_hello -> :ok | {:error,
  reason} end`, the server's hello is checked with it after the server's
  proof and before the client's hello goes: anything but `:ok` is
  `{:error, {:server_refused, reason}}` (`:raised` for one that raised,
  `:timeout` past `authenticate_timeout:`), and nothing more is sent.

  `{:error, {:refused, :replaced}}` is a refusal under the server's proof,
  and the client's watchers are told `:replaced`; `{:error,
  {:refused_before_proof, :replaced}}` is one that proved nothing, and is
  a failed dial like any other. Either way the client waits and dials
  again.
  """
  @spec client(Transport.t(), keyword() | struct(), map(), binary()) ::
          {:ok,
           %{
             revision: revision(),
             version: version(),
             their_hello: map(),
             transcript: transcript(),
             window: window(),
             max_frame_bytes: pos_integer(),
             secret: non_neg_integer()
           }}
          | {:error, term()}
  def client(t, opts, hello, instance),
    do: client(t, opts, hello, instance, spoken(opts))

  @doc """
  As `client/4`, speaking `revisions` (smallest first) in place of this
  build's own. For tests: this build knows one revision's frames, and
  says them under whichever of `revisions` is picked, so that picking a
  revision is tried before there are two to pick from.
  """
  @spec client(Transport.t(), keyword() | struct(), map(), binary(), [revision(), ...]) ::
          {:ok, map()} | {:error, term()}
  def client(t, opts, hello, instance, revisions) do
    timeout = Options.get(opts, :connect_timeout)
    name = Options.get(opts, :protocol)
    versions = Options.get(opts, :versions)
    frame = max_frame(opts)
    nonce = :crypto.strong_rand_bytes(32)
    first = {:hello, pack(revisions), name, pack(versions), <<frame::32>>, nonce}

    with :ok <- Transport.handshaking(t, Options.get(opts, :max_hello_bytes)) |> close_on_error(t),
         :ok <- Transport.send(t, Codec.encode(first)),
         {:ok, welcome} <- recv_or_close(t, timeout),
         {:ok, their} <- welcomed(t, welcome, revisions, versions),
         %{revision: revision, version: version, hello: theirs, mac: mac} = their,
         transcript =
           transcript(
             t,
             {revision, revisions, their.revisions, name, versions, their.versions, version,
              frame, their.max_frame, nonce, their.nonce}
           ),
         {:ok, which} <- held(secrets(opts), transcript, theirs, mac) |> refuse_on_error(t),
         secret = Enum.at(secrets(opts), which),
         :ok <-
           picked(revision, revisions, their.revisions, :wrong_revision) |> refuse_on_error(t),
         :ok <- picked(version, versions, their.versions, :wrong_version) |> refuse_on_error(t),
         their_frame = their.max_frame,
         {:ok, their} <- open(theirs) |> refuse_on_error(t),
         :ok <- intended(opts, t, their) |> refuse_on_error(t),
         mine = Codec.encode({hello, instance, window(opts)}),
         proof = {:proof, mac(secret, :client, transcript, mine), mine},
         :ok <- Transport.send(t, Codec.encode(proof)),
         {:ok, frame} <- recv_or_close(t, timeout),
         {:ok, answer} <- decode_or_close(t, frame) do
      case answer do
        {:ready, bytes, mac} when is_binary(bytes) ->
          with :ok <- proven(secret, :ready, transcript, bytes, mac),
               {:ok, said} <- Codec.decode(bytes),
               {:ok, window} <- windowed(said) do
            {:ok,
             %{
               revision: revision,
               version: version,
               their_hello: their,
               transcript: transcript,
               window: window,
               max_frame_bytes: their_frame,
               secret: which
             }}
          else
            {:error, reason} -> refuse(t, reason)
          end

        # Being told it was replaced is what its watchers hear, so it is
        # believed only under the server's proof, made over this
        # handshake. Bare, anyone on the path could have said it (having
        # passed the real welcome along), and the client dials again.
        {:refused, :replaced, mac} ->
          case proven(secret, :refused, transcript, "replaced", mac) do
            :ok -> refuse(t, {:refused, :replaced})
            {:error, _} -> refuse(t, {:refused_before_proof, :replaced})
          end

        {:refused, :replaced} ->
          refuse(t, {:refused_before_proof, :replaced})

        {:refused, reason} when is_atom(reason) ->
          refuse(t, {:refused, reason})

        _ ->
          refuse(t, :not_ready)
      end
    end
  end

  # The revision, or the version, a server picked is the highest both
  # sides speak, as this side works it out from the two lists: a server
  # that picks another is not taken at its word.
  defp picked(pick, mine, theirs, otherwise) do
    if highest(mine, theirs) == {:ok, pick}, do: :ok, else: {:error, otherwise}
  end

  # The highest revision, or version, in both lists, each smallest first.
  defp highest(mine, theirs) do
    case Enum.filter(mine, &(&1 in theirs)) do
      [] -> :error
      common -> {:ok, List.last(common)}
    end
  end

  # The revisions, or the versions, a side speaks, as they travel: 32
  # bits each, smallest first. Bytes, so a side that has proven nothing
  # yet is read without being decoded (Tether.Frame).
  defp pack(versions), do: for(v <- versions, into: <<>>, do: <<v::32>>)

  # Read back: one to `max` of them, each a positive integer, each bigger
  # than the one before, so a list has one form on the wire.
  defp unpack(bytes, max) when rem(byte_size(bytes), 4) == 0 do
    versions = for <<v::32 <- bytes>>, do: v

    if versions != [] and length(versions) <= max and ascending?(versions, 0),
      do: {:ok, versions},
      else: :error
  end

  defp unpack(_bytes, _max), do: :error

  # The largest frame this side reads once the handshake is done, as it
  # says it: `max_frame_bytes:`, or the most 32 bits can say.
  defp max_frame(opts), do: min(Options.get(opts, :max_frame_bytes), @max_frame)

  # Read back: 32 bits, and never none.
  defp frame_said(<<bytes::32>>) when bytes > 0, do: {:ok, bytes}
  defp frame_said(_bytes), do: :error

  # What a side that shares no revision with the other is told, for
  # whoever runs it: which revisions each end speaks, and which end is
  # the older. Made here from the numbers: nothing the other end wrote is
  # shown as text.
  defp hint(what, mine, theirs) do
    older =
      if List.last(theirs) > List.last(mine),
        do: "This side is the older: upgrade it",
        else: "The server is the older: upgrade it"

    "no #{what} in common: this side speaks #{said(mine)}, " <>
      "the server speaks #{said(theirs)}. #{older}, or the two will never connect."
  end

  defp said(revisions), do: Enum.map_join(revisions, ", ", &Integer.to_string/1)

  defp ascending?([], _last), do: true

  defp ascending?([v | rest], last),
    do: v > last and v <= @max_version and ascending?(rest, v)

  # Whether this is the server the client meant, by its hello, proven and
  # checked to be plain data: before anything of the client's goes.
  defp intended(opts, t, their) do
    case Options.get(opts, :authenticate) do
      nil ->
        :ok

      fun ->
        fun = Callback.identified(fun, t, opts)

        case Callback.run(fun, their, Callback.timeout(opts), "connect's authenticate") do
          {:ok, :ok} -> :ok
          {:ok, {:error, reason}} -> {:error, {:server_refused, reason}}
          {:ok, _} -> {:error, {:server_refused, :not_allowed}}
          {:error, reason} -> {:error, {:server_refused, reason}}
        end
    end
  end

  # How many casts, and how many bytes of them, this side holds unhandled
  # (`max_casts:`, `max_cast_bytes:`): the window the other side's casts
  # keep within (`Tether.Casts`). Each side says its own, under its
  # proof; the other keeps within the smaller of it and its own limits.
  @max_window 1_000_000
  @max_window_bytes Options.max_window_bytes()
  defp window(opts),
    do: {Options.get(opts, :max_casts), Options.get(opts, :max_cast_bytes)}

  defguardp window?(window)
            when is_tuple(window) and tuple_size(window) == 2 and
                   is_integer(elem(window, 0)) and elem(window, 0) > 0 and
                   elem(window, 0) <= @max_window and is_integer(elem(window, 1)) and
                   elem(window, 1) > 0 and elem(window, 1) <= @max_window_bytes

  defp windowed(window) when window?(window), do: {:ok, window}
  defp windowed(_said), do: {:error, :not_ready}

  # Read as bytes: the server hasn't proven itself yet, so nothing of its
  # is decoded (see Tether.Frame).
  defp welcomed(t, frame, mine, my_versions) do
    welcome = [
      {:atom, :welcome},
      :int,
      {:binary, 4, 4 * @max_revisions},
      :int,
      {:binary, 4, 4 * @max_versions},
      {:binary, 4, 4},
      {:binary, 0, @any},
      {:binary, 32, 32},
      {:mac, 64}
    ]

    none = [{:atom, :refused}, {:atom, :handshake}, {:binary, 4, 4 * @max_revisions}]
    no_version = [{:atom, :refused}, {:atom, :no_common_version}, {:binary, 4, 4 * @max_versions}]

    with :error <- Frame.read(frame, welcome),
         :error <- Frame.read(frame, none),
         :error <- Frame.read(frame, no_version),
         :error <- Frame.read(frame, [{:atom, :refused}, :atom]) do
      refuse(t, :not_a_welcome)
    else
      {:ok, {:welcome, revision, revisions, version, versions, max_frame, hello, nonce, mac}} ->
        with {:ok, revisions} <- unpack(revisions, @max_revisions),
             {:ok, versions} <- unpack(versions, @max_versions),
             {:ok, max_frame} <- frame_said(max_frame) do
          {:ok,
           %{
             revision: revision,
             revisions: revisions,
             version: version,
             versions: versions,
             max_frame: max_frame,
             hello: hello,
             nonce: nonce,
             mac: mac
           }}
        else
          :error -> refuse(t, :not_a_welcome)
        end

      # The server speaks none of this side's revisions, and says which
      # it does. Nothing proves it, and nothing could: it is a failed
      # dial, with a sentence for whoever runs this side. A list with one
      # of this side's revisions in it is no such refusal (someone took a
      # revision out of the hello, or the server is no Tether), and no
      # one is told to upgrade on its word.
      {:ok, {:refused, :handshake, revisions}} ->
        with {:ok, theirs} <- unpack(revisions, @max_revisions),
             :error <- highest(mine, theirs) do
          refuse(t, {:no_common_revision, theirs, hint("handshake revision", mine, theirs)})
        else
          _ -> refuse(t, :not_a_welcome)
        end

      # The same of the protocol's versions: the server says the ones it
      # speaks, for a sentence that says which end to upgrade.
      {:ok, {:refused, :no_common_version, versions}} ->
        with {:ok, theirs} <- unpack(versions, @max_versions),
             :error <- highest(my_versions, theirs) do
          refuse(t, {:no_common_version, theirs, hint("version", my_versions, theirs)})
        else
          _ -> refuse(t, :not_a_welcome)
        end

      # A real server refuses :replaced only after the client's proof, so
      # one before the welcome is from whoever answered the dial, proven
      # nothing, and is not taken as final: the client dials again.
      {:ok, {:refused, :replaced}} ->
        refuse(t, {:refused_before_proof, :replaced})

      {:ok, {:refused, reason}} ->
        refuse(t, {:refused, reason})
    end
  end

  # The other side's hello: decoded, then checked to be a map of plain
  # data. One that doesn't decode names, most often, an atom this side
  # has never loaded: the server's code is newer.
  defp open(bytes) do
    case Codec.decode(bytes) do
      {:ok, hello} -> with :ok <- Codec.hello(hello), do: {:ok, hello}
      {:error, :not_a_term} -> {:error, :hello_not_understood}
      {:error, _} = error -> error
    end
  end

  defp recv_or_close(t, timeout), do: Transport.recv(t, timeout) |> close_on_error(t)
  defp decode_or_close(t, frame), do: Codec.decode(frame) |> close_on_error(t)

  defp close_on_error({:error, _} = error, t) do
    Transport.close(t)
    error
  end

  defp close_on_error(ok, _t), do: ok

  defp refuse_on_error({:error, reason}, t), do: refuse(t, reason)
  defp refuse_on_error(ok, _t), do: ok

  defp refuse(t, reason) do
    Transport.close(t)
    {:error, reason}
  end

  # ---- the server ----

  @doc """
  The server's side, on a transport accepted and ready for the handshake:
  reads the client's hello, picks the highest revision and the highest
  version both speak,
  welcomes it under this side's proof, and checks the client's proof
  before decoding anything else of its. Then `callbacks.authenticate` with
  the client's hello, and `callbacks.admit` with the id it gave and the
  client's instance (is this a run the listener has replaced?), and last
  `:ready`. Nothing is registered here: what it gives carries the
  client's `instance`, for the peer to register with once the client has
  said `:here`. Reads within 5 s a step.

  What it gives says the `revision` and the `version` picked, and
  `max_frame_bytes`: the largest frame the client said it reads.

  Sends no refusal itself: `{:refuse, frame, reason}` is the frame to
  send the client (`{:refused, reason}`, `{:refused, :replaced, proof}`
  for a run the listener has replaced, or `{:refused, :handshake,
  revisions}` for a client that speaks none of this side's revisions) and
  the reason to tell
  `:telemetry`. `{:error, _}` is a failure to send nothing for. The
  transport is left open either way, for the caller to refuse and close.
  """
  @spec server(Transport.t(), keyword() | struct(), map(), callbacks()) ::
          {:ok,
           %{
             revision: revision(),
             version: version(),
             their_hello: map(),
             id: term(),
             instance: binary(),
             assigns: map(),
             transcript: transcript(),
             window: window(),
             max_frame_bytes: pos_integer(),
             secret: non_neg_integer()
           }}
          | {:refuse, tuple(), atom()}
          | {:error, term()}
  def server(t, opts, hello, callbacks),
    do: server(t, opts, hello, callbacks, spoken(opts))

  @doc "As `server/4`, speaking `revisions` in place of this build's own: for tests, as `client/5`."
  @spec server(Transport.t(), keyword() | struct(), map(), callbacks(), [revision(), ...]) ::
          {:ok, map()} | {:refuse, tuple(), atom()} | {:error, term()}
  def server(t, opts, hello, callbacks, revisions) do
    secret = hd(secrets(opts))
    versions = Options.get(opts, :versions)
    max_frame = max_frame(opts)

    result =
      with {:ok, frame} <- Transport.recv(t, @hello_ms),
           {:ok, arity, their_revisions} <- greeted(frame),
           {:ok, revision} <-
             highest(revisions, their_revisions) |> or_else({:no_common_revision, revisions}),
           {:ok, name, their_versions, their_frame, nonce} <-
             first(frame, arity, Options.get(opts, :protocol)),
           {:ok, version} <-
             highest(versions, their_versions) |> or_else({:no_common_version, versions}),
           mine = Codec.encode(hello),
           server_nonce = :crypto.strong_rand_bytes(32),
           transcript =
             transcript(
               t,
               {revision, their_revisions, revisions, name, their_versions, versions, version,
                their_frame, max_frame, nonce, server_nonce}
             ),
           welcome =
             {:welcome, revision, pack(revisions), version, pack(versions), <<max_frame::32>>,
              mine, server_nonce, mac(secret, :server, transcript, mine)},
           :ok <- Transport.send(t, Codec.encode(welcome)),
           {:ok, frame} <- Transport.recv(t, @hello_ms),
           {:ok, {:proof, mac, theirs}} <- proof(frame),
           :ok <- proven(secret, :client, transcript, theirs, mac),
           {:ok, {their, instance, window}} <- opened(theirs),
           :ok <- Codec.hello(their),
           {:ok, id, assigns} <- callbacks.authenticate.(their),
           :ok <-
             callbacks.admit.(id, instance)
             |> replaced_with_proof(secret, transcript),
           mine = Codec.encode(window(opts)),
           ready = {:ready, mine, mac(secret, :ready, transcript, mine)},
           :ok <- Transport.send(t, Codec.encode(ready)) do
        {:ok,
         %{
           revision: revision,
           version: version,
           their_hello: their,
           id: id,
           instance: instance,
           assigns: assigns,
           transcript: transcript,
           window: window,
           max_frame_bytes: their_frame,
           secret: 0
         }}
      end

    case result do
      {:ok, _} = ok ->
        ok

      {:error, {:replaced_with_proof, mac}} ->
        {:refuse, {:refused, :replaced, mac}, :replaced}

      # The one refusal every revision has: this side's revisions, for a
      # client that speaks none of them to tell whoever runs it.
      {:error, {:no_common_revision, mine}} ->
        {:refuse, {:refused, :handshake, pack(mine)}, :handshake}

      # And no version in common: this side's versions, so the client can
      # tell whoever runs it which end to upgrade.
      {:error, {:no_common_version, mine}} ->
        {:refuse, {:refused, :no_common_version, pack(mine)}, :no_common_version}

      {:error, reason} when is_atom(reason) ->
        {:refuse, {:refused, reason}, reason}

      other ->
        {:error, other}
    end
  end

  defp or_else({:ok, pick}, _reason), do: {:ok, pick}
  defp or_else(:error, reason), do: {:error, reason}

  # A run turned away as replaced is told so under a proof over this
  # handshake: it tells its watchers so, and must know who said so.
  defp replaced_with_proof({:error, :replaced}, secret, transcript),
    do: {:error, {:replaced_with_proof, mac(secret, :refused, transcript, "replaced")}}

  defp replaced_with_proof(other, _secret, _transcript), do: other

  # The client's proof, read as bytes; anything else is as good as a
  # wrong proof.
  defp proof(frame) do
    case Frame.read(frame, [{:atom, :proof}, {:mac, 64}, {:binary, 0, @any}]) do
      {:ok, proof} -> {:ok, proof}
      :error -> {:error, :not_allowed}
    end
  end

  # The start of the client's first frame, read as bytes (see
  # Tether.Frame): the part every revision has, `{:hello, revisions,
  # ...`. Gives how many fields the hello has and the revisions it says.
  defp greeted(<<131, 80, _::binary>>), do: {:error, :compressed}

  defp greeted(frame) do
    start = [{:atom, :hello}, {:binary, 4, 4 * @max_revisions}]

    case head(frame, 2..@max_hello_arity, start) do
      {:ok, arity, [:hello, revisions]} ->
        case unpack(revisions, @max_revisions) do
          {:ok, revisions} -> {:ok, arity, revisions}
          :error -> {:error, :not_a_hello}
        end

      :error ->
        {:error, :not_a_hello}
    end
  end

  # The first fields of a tuple of any of `arities`, and which it was.
  defp head(frame, arities, fields) do
    Enum.find_value(arities, :error, fn arity ->
      case Frame.head(frame, arity, fields) do
        {:ok, values} -> {:ok, arity, values}
        :error -> nil
      end
    end)
  end

  # The rest of the hello, as this revision has it. One of exactly this
  # revision's fields is read whole, with nothing after it. A longer one
  # is from a client that also speaks a later revision, which added to
  # the end: this revision's fields are read, and the rest is not.
  defp first(frame, arity, name) do
    hello = [
      {:atom, :hello},
      {:binary, 4, 4 * @max_revisions},
      {:binary, 1, @max_name},
      {:binary, 4, 4 * @max_versions},
      {:binary, 4, 4},
      {:binary, 32, 32}
    ]

    read =
      cond do
        arity == @hello_arity ->
          with {:ok, said} <- Frame.read(frame, hello), do: {:ok, Tuple.to_list(said)}

        arity > @hello_arity ->
          Frame.head(frame, arity, hello)

        true ->
          :error
      end

    case read do
      {:ok, [:hello, _revisions, their_name, versions, max_frame, nonce]} ->
        with :ok <- if(their_name == name, do: :ok, else: {:error, :wrong_protocol}),
             {:ok, versions} <- unpack(versions, @max_versions),
             {:ok, max_frame} <- frame_said(max_frame) do
          {:ok, name, versions, max_frame, nonce}
        else
          :error -> {:error, :not_a_hello}
          {:error, _} = error -> error
        end

      :error ->
        {:error, :not_a_hello}
    end
  end

  # What a proven client sent with its proof: its hello, its instance and
  # its window.
  defp opened(bytes) do
    case Codec.decode(bytes) do
      {:ok, {hello, instance, window}}
      when is_binary(instance) and byte_size(instance) <= 32 and window?(window) ->
        {:ok, {hello, instance, window}}

      {:ok, _} ->
        {:error, :bad_hello}

      error ->
        error
    end
  end

  # ---- after the handshake ----

  @doc """
  The frame a server sends on a live connection whose identity another
  connection took: `{:replaced, proof}`, the proof over this connection's
  transcript.
  """
  @spec replaced_frame(binary() | nil, transcript()) :: {:replaced, binary() | nil}
  def replaced_frame(secret, transcript), do: {:replaced, mac(secret, :replaced, transcript, "")}

  @doc """
  Whether `mac`, from a live `{:replaced, mac}`, is the server's proof
  over this connection's transcript. Always true without a secret.
  """
  @spec replaced?(binary() | nil, transcript(), term()) :: boolean()
  def replaced?(secret, transcript, mac),
    do: proven(secret, :replaced, transcript, "", mac) == :ok

  # ---- proofs ----

  # What both proofs cover: the revision picked and the revisions each
  # side said it speaks, the protocol's name, the versions each side said
  # it speaks and the one picked, the largest frame each side reads, both
  # nonces, and, over TLS, the TLS session itself. The revision, so a
  # proof made under one is no use under another. The lists and the
  # picks, so no one between the two can make them speak an older
  # revision or version than the newest both know. The frames, so each
  # side holds itself to the limit the other really has. Each side's proof also covers what it sends
  # with it (its hello, and its window). So a proof can't be replayed into
  # another handshake, and over TLS a proof made on one connection is no
  # use on another.
  defp transcript(
         t,
         {revision, client_revisions, server_revisions, name, client_versions, server_versions,
          version, client_frame, server_frame, client_nonce, server_nonce}
       ) do
    Canonical.encode(
      {revision, client_revisions, server_revisions, name, client_versions, server_versions,
       version, client_frame, server_frame, client_nonce, server_nonce, Transport.binding(t)}
    )
  end

  defp mac(nil, _side, _transcript, _hello), do: nil

  defp mac(secret, side, transcript, hello) do
    :crypto.mac(:hmac, :sha256, secret, [
      @mac_prefix,
      Atom.to_string(side),
      0,
      <<byte_size(transcript)::32>>,
      transcript,
      hello
    ])
  end

  @doc """
  Whether `secret` is what `secret:` takes: none, 32 bytes or more, or a
  list of those with at least one. Never a list with a nil in it: a nil
  first would make a server prove nothing and take anyone.
  """
  @spec secrets?(term()) :: boolean()
  def secrets?(nil), do: true
  def secrets?([_ | _] = secrets), do: Enum.all?(secrets, &secret?/1)
  def secrets?(secret), do: secret?(secret)

  defp secret?(secret), do: is_binary(secret) and byte_size(secret) >= 32

  @doc "The secrets `secret:` gives, the current one first; `[nil]` for none."
  @spec secrets(keyword() | struct()) :: [binary() | nil, ...]
  def secrets(opts) do
    case Options.get(opts, :secret) do
      [_ | _] = secrets -> secrets
      secret -> [secret]
    end
  end

  # Which of this client's secrets the server's welcome was proven with,
  # by its place in the list: the secret itself never leaves the process
  # that holds the options (a message can be printed in a crash report).
  defp held(secrets, transcript, theirs, mac) do
    case Enum.find_index(secrets, &(proven(&1, :server, transcript, theirs, mac) == :ok)) do
      nil -> {:error, :server_not_proven}
      which -> {:ok, which}
    end
  end

  # Checked over the bytes as they came, before they are decoded: someone
  # without the secret can't make this side decode anything of theirs.
  defp proven(nil, _side, _transcript, _hello, _mac), do: :ok

  defp proven(secret, side, transcript, hello, mac) do
    if is_binary(mac) and byte_size(mac) == 32 and
         :crypto.hash_equals(mac, mac(secret, side, transcript, hello)),
       do: :ok,
       else: {:error, if(side == :client, do: :not_allowed, else: :server_not_proven)}
  end
end
