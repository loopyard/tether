defmodule Tether.Test.Wire do
  @moduledoc """
  Tether's handshake by hand, for tests that say what a real peer never
  would. One copy, so a change to the handshake is a change here.
  """

  @doc "A socket to `port`, framed as Tether frames it."
  def open(port) do
    {:ok, s} = :gen_tcp.connect(~c"127.0.0.1", port, [:binary, packet: 4, active: false])
    s
  end

  @doc "The versions a side speaks, as they go on the wire: 32 bits each, smallest first."
  def pack(versions), do: for(v <- versions, into: <<>>, do: <<v::32>>)

  @doc "The versions in `bytes`, as `pack/1` put them there."
  def unpack(bytes), do: for(<<v::32 <- bytes>>, do: v)

  @doc """
  The client's first frame: the revisions of the handshake it speaks (a
  real peer's, unless `revisions` says others), the protocol `name`, the
  `versions` of it it speaks, and the largest frame it reads.
  """
  def hello(
        name,
        versions \\ [1],
        nonce \\ :crypto.strong_rand_bytes(32),
        revisions \\ [5, 6, revision()]
      ),
      do: {:hello, pack(revisions), name, pack(versions), max_frame(), nonce}

  @doc "The handshake's revision, the newest a real peer of this build speaks."
  def revision, do: 7

  @doc "The revisions a real peer of this build says it speaks, as they go on the wire."
  def revisions, do: pack([5, 6, revision()])

  @doc "The largest frame a side reads, as it says it: 32 bits (a real peer's default, 1 MB)."
  def max_frame(bytes \\ 1_048_576), do: <<bytes::32>>

  @doc """
  The window a real peer says by default: `{max_casts, max_cast_bytes}`,
  1,000 casts and 16 MB.
  """
  def window, do: {1_000, 16 * 1_048_576}

  @doc "What a client says first once it has its `:ready`: it is there."
  def here, do: :here

  @doc """
  Sends `term` as a real peer frames it: a call's message, a reply and a
  cast's message as bytes of their own (`Tether.Codec.frame/1`).
  """
  def send_term(s, term), do: :gen_tcp.send(s, Tether.Codec.frame(term))

  @doc """
  Sends `term` in parts, as a real peer sends a call, a cast or a reply
  whose message is longer than 64 KB: its frame with the message's
  length in its place, then the message, `size` bytes a part. `between`
  is sent after the first part.
  """
  def send_parts(s, term, between \\ [], size \\ 65_536) do
    {head, bytes} =
      case term do
        {:call, ref, message, left} ->
          bytes = :erlang.term_to_binary(message)
          {{:call, ref, byte_size(bytes), left}, bytes}

        {kind, n, message} when kind in [:cast, :reply] ->
          bytes = :erlang.term_to_binary(message)
          {{kind, n, byte_size(bytes)}, bytes}
      end

    [first | rest] = for <<part::binary-size(^size) <- bytes>>, do: part
    tail = binary_part(bytes, (length(rest) + 1) * size, rem(byte_size(bytes), size))
    rest = if tail == <<>>, do: rest, else: rest ++ [tail]
    :ok = :gen_tcp.send(s, :erlang.term_to_binary(head))
    :ok = :gen_tcp.send(s, :erlang.term_to_binary({:part, first}))
    for frame <- between, do: :ok = send_term(s, frame)
    for part <- rest, do: :ok = :gen_tcp.send(s, :erlang.term_to_binary({:part, part}))
    :ok
  end

  @doc "The next frame, as `term/1` reads it."
  def recv_term(s, timeout \\ 1_000) do
    with {:ok, frame} <- :gen_tcp.recv(s, 0, timeout), do: {:ok, term(frame)}
  end

  @doc """
  A frame read back as the envelope it was made from: the payload of a
  call, a reply or a cast decoded in its place.
  """
  def term(frame) do
    case :erlang.binary_to_term(frame) do
      {:call, ref, bytes, left} when is_binary(bytes) ->
        {:call, ref, payload(bytes), left}

      {kind, n, bytes} when kind in [:reply, :cast] and is_binary(bytes) ->
        {kind, n, payload(bytes)}

      other ->
        other
    end
  end

  defp payload(bytes) do
    :erlang.binary_to_term(bytes)
  rescue
    ArgumentError -> bytes
  end

  @doc """
  A client by hand, holding no secret: says hello, and when welcomed
  sends `hello` (and a random instance and a window of `window/0`, as a
  real client does) with its proof (nil unless `proof:` says otherwise).
  Gives the socket and what the server said last: `{:ready, version}`
  (the version the server's welcome picked; its window and proof
  dropped), or `{:refused, reason}` at either step. A `:ready` that says
  no window is given as `{:ready, {:no_window, said}}`, so no test
  mistakes it for one.

  Told `:ready`, it says `:here` as a real client does, so the server
  takes it for arrived and what the test sends next is read; `here:
  false` leaves that to the test.

  Options: `protocol:` (the name to say, "demo" unless given),
  `versions:` (`[1]`), `revisions:` (a real peer's), `first:` (a whole
  first frame instead), `hello:`, `proof:`, `here:`, `socket:` (one that
  `open/1` gave before).
  """
  def handshake(port, opts \\ []) do
    name = Keyword.get(opts, :protocol, "demo")

    first =
      Keyword.get_lazy(opts, :first, fn ->
        hello(
          name,
          Keyword.get(opts, :versions, [1]),
          :crypto.strong_rand_bytes(32),
          Keyword.get(opts, :revisions, [revision()])
        )
      end)

    s = Keyword.get_lazy(opts, :socket, fn -> open(port) end)
    :ok = send_term(s, first)

    case recv_term(s) do
      {:ok, {:welcome, _revision, _revisions, version, _versions, _frame, _hello, _nonce, _mac}} ->
        bytes = :erlang.term_to_binary(said(Keyword.get(opts, :hello, %{})))
        :ok = send_term(s, {:proof, Keyword.get(opts, :proof), bytes})

        case recv_term(s) do
          {:ok, {:ready, bytes, _mac}} ->
            if Keyword.get(opts, :here, true), do: :ok = send_term(s, here())
            {s, {:ready, windowed(version, :erlang.binary_to_term(bytes))}}

          {:ok, answer} ->
            {s, answer}

          error ->
            {s, error}
        end

      {:ok, other} ->
        {s, other}
    end
  end

  @doc """
  What a client sends with its proof: its hello, its instance (random for
  each run) and its window.
  """
  def said(hello, instance \\ :crypto.strong_rand_bytes(16), window \\ window()),
    do: {hello, instance, window}

  @doc """
  As a server by hand: read the client's hello, welcome it at the highest
  version it said (speaking the same ones), read its proof. The test
  sends `ready/1` after. `max_frame` is the largest frame it says it
  reads: a real client sends it nothing bigger.
  """
  def welcome(s, hello \\ %{}, max_frame \\ max_frame()) do
    {:ok, {:hello, revisions, _name, versions, _frame, _nonce}} = recv_term(s, :infinity)

    welcome =
      {:welcome, revisions |> unpack() |> List.last(), revisions,
       versions |> unpack() |> List.last(), versions, max_frame, :erlang.term_to_binary(hello),
       :crypto.strong_rand_bytes(32), nil}

    :ok = send_term(s, welcome)
    {:ok, {:proof, _mac, _bytes}} = recv_term(s, :infinity)
    :ok
  end

  defp windowed(version, {count, bytes})
       when is_integer(count) and count > 0 and is_integer(bytes) and bytes > 0,
       do: version

  defp windowed(_version, said), do: {:no_window, said}

  @doc """
  A server's `:ready`, unproven: the `window` of casts it holds
  unhandled, `{count, bytes}` (a real server's default).
  """
  def ready(window \\ window()), do: {:ready, :erlang.term_to_binary(window), nil}

  @doc """
  What a real client says first on a connection, unasked: a hand-written
  server reads past it with `arrived/1`.
  """
  def arrived(s) do
    {:ok, :here} = recv_term(s)
    :ok
  end

  @doc """
  A heartbeat by hand: `kind` is `:ping` or `:pong`, `sent` how many casts
  this side has sent on the connection, `handled` how far it has handled
  the other side's. A hand-written peer that has done neither says 0, 0.
  """
  def beat(kind, sent \\ 0, handled \\ 0) when kind in [:ping, :pong],
    do: {kind, sent, handled}

  @doc """
  What a real peer says on its own, unasked: heartbeats, and
  acknowledgements of casts it has handled. A hand-written peer waiting
  for an answer reads past these.
  """
  def unasked?({kind, sent, handled})
      when kind in [:ping, :pong] and is_integer(sent) and is_integer(handled),
      do: true

  def unasked?({:ack, n}) when is_integer(n), do: true
  def unasked?(_), do: false
end
