defmodule Tether.SlowLinkTest do
  @moduledoc """
  A healthy link that is slow (issue #42): a frame that takes several
  times `dead_after_ms:`, or `send_timeout:`, to cross is still a
  connection that is there.

  Before, the side reading it heard nothing until the frame was whole and
  went down as `:silent`, and the side writing it had all of the frame
  held to one `send_timeout:` and went down as `{:send, :timeout}`. Each
  side is tried here on its own, the other's limit out of the way.
  """
  use ExUnit.Case, async: true

  alias Tether.Test.{ServerHandler, SlowLink, Wire}

  test "reading a big frame over a slow link that is moving is hearing: the connection stays up" do
    test = self()
    # 3 MB at 500 KB/s: about six seconds, three times dead_after, or
    # longer on a busy machine. Writes have all the time they need.
    timing = [heartbeat_ms: 200, dead_after_ms: 2_000, max_frame_bytes: 4_000_000]
    writes = [send_timeout: 60_000]

    {:ok, listener} =
      Tether.listen(
        [
          protocol: "demo",
          handler: ServerHandler,
          transport: :tcp,
          anyone: true,
          port: 0,
          authenticate: fn h -> {:ok, h[:id], %{test: test}} end
        ] ++ timing ++ writes
      )

    link = start_supervised!({SlowLink, to: Tether.address(listener), rate: 500_000})

    {:ok, client} =
      Tether.connect(
        [
          protocol: "demo",
          transport: :tcp,
          anyone: true,
          host: "127.0.0.1",
          port: SlowLink.port(link),
          hello: %{id: "slow"}
        ] ++ timing ++ writes
      )

    # Watched once up, so the first thing heard is :up.
    up(client)
    ref = Tether.watch(client)
    assert_receive {:tether, ^ref, :up}
    server = server(listener, "slow")
    server_ref = Tether.watch(server)
    assert_receive {:tether, ^server_ref, :up}

    note = :binary.copy("x", 3_000_000)
    started = System.monotonic_time(:millisecond)
    assert :ok = Tether.cast(client, {:note, note})
    assert_receive {:note, arrived}, 45_000
    took = System.monotonic_time(:millisecond) - started
    assert arrived == note

    # Long enough that a reader hearing only whole frames would have
    # taken it for silence, more than once over.
    assert took > 2 * timing[:dead_after_ms], "it crossed in #{took} ms: the link was not slow"
    refute_received {:tether, ^server_ref, _}
    refute_received {:tether, ^ref, _}
    assert :ok = Tether.sync(client)

    GenServer.stop(client)
    GenServer.stop(listener)
  end

  # Issue #47: one big frame held up everything behind it on the
  # connection. A call of a few bytes behind a cast of 6 MB on a link of
  # 500 KB/s waited the twelve seconds the cast took, and its caller was
  # told :timeout though it had never left. Now the cast goes in parts,
  # and the call goes between two of them.
  test "a small call behind a big cast on a slow link is answered in time" do
    test = self()
    timing = [max_frame_bytes: 8_000_000, send_timeout: 60_000]

    {:ok, listener} =
      Tether.listen(
        [
          protocol: "demo",
          handler: ServerHandler,
          transport: :tcp,
          anyone: true,
          port: 0,
          authenticate: fn h -> {:ok, h[:id], %{test: test}} end
        ] ++ timing
      )

    link = start_supervised!({SlowLink, to: Tether.address(listener), rate: 500_000})

    {:ok, client} =
      Tether.connect(
        [
          protocol: "demo",
          transport: :tcp,
          anyone: true,
          host: "127.0.0.1",
          port: SlowLink.port(link),
          hello: %{id: "behind"},
          # A send buffer of a set size, as a real uplink has: one the
          # kernel grows as it likes takes in megabytes at once.
          socket: [sndbuf: 65_536]
        ] ++ timing
      )

    up(client)
    note = :binary.copy("x", 6_000_000)
    assert :ok = Tether.cast(client, {:note, note})

    # Twelve seconds of cast ahead of it, and four for the call.
    assert {:ok, {:granted, 9}} = Tether.call(client, {:grant, "a.example"}, 4_000)

    # The cast was still on its way: the call went past it.
    refute_received {:note, _}
    assert_receive {:note, arrived}, 60_000
    assert arrived == note

    GenServer.stop(client)
    GenServer.stop(listener)
  end

  test "writing a big frame to a slow reader: send_timeout is a limit on each slice, not the frame" do
    {:ok, listen} =
      :gen_tcp.listen(0, [:binary, packet: 4, active: false, ip: {127, 0, 0, 1}, recbuf: 131_072])

    {:ok, port} = :inet.port(listen)
    test = self()

    # The other end, by hand: the handshake, then the bytes read 64 KB
    # at a time, 50 ms apart, as a slow network would let them through.
    reader =
      spawn_link(fn ->
        {:ok, s} = :gen_tcp.accept(listen)
        :ok = Wire.welcome(s, %{}, Wire.max_frame(10_000_000))
        :ok = Wire.send_term(s, Wire.ready())
        :ok = :inet.setopts(s, packet: :raw, buffer: 65_536)
        send(test, :handshaken)
        send(test, {:read, slowly(s, <<>>)})

        receive do
          :close -> :gen_tcp.close(s)
        end
      end)

    {:ok, client} =
      Tether.connect(
        protocol: "demo",
        transport: :tcp,
        anyone: true,
        host: "127.0.0.1",
        port: port,
        # Nothing is heard from the hand-written end: liveness is out of
        # the way, and only the writes are held to a limit. Heartbeats are
        # still written, as the frame is: each waits its turn behind it.
        heartbeat_ms: 200,
        dead_after_ms: 120_000,
        send_timeout: 3_000,
        max_frame_bytes: 10_000_000,
        # A send buffer of a set size: one the kernel grows as it likes
        # can take in much of the frame at once, and then the writer has
        # little left to wait on.
        socket: [sndbuf: 65_536]
      )

    assert_receive :handshaken, 5_000
    up(client)
    ref = Tether.watch(client)
    assert_receive {:tether, ^ref, :up}

    # 8 MB: six seconds or more to read at that pace, twice send_timeout;
    # each 64 KB slice of it, a read or two.
    note = :binary.copy("x", 8_000_000)
    started = System.monotonic_time(:millisecond)
    assert :ok = Tether.cast(client, {:note, note})
    assert_receive {:read, bytes}, 45_000
    took = System.monotonic_time(:millisecond) - started

    # Framed as packet: 4 would have framed them: :here, then the cast,
    # in parts, with whatever heartbeats came between.
    assert [:here | rest] = frames(bytes)
    assert [{:cast, _seq, n} | parts] = Enum.reject(rest, &match?({:ping, _, _}, &1))
    assert Enum.all?(parts, &match?({:part, _}, &1))
    message = IO.iodata_to_binary(for {:part, part} <- parts, do: part)
    assert byte_size(message) == n
    assert {:note, arrived} = :erlang.binary_to_term(message)
    assert arrived == note
    assert took > 3_000, "it was read in #{took} ms: the reader was not slow"
    refute_received {:tether, ^ref, _}
    assert Tether.Test.Peers.info(client).status == :up

    GenServer.stop(client)
    send(reader, :close)
    :gen_tcp.close(listen)
  end

  # The other end's pongs may be a long time coming on a link that is
  # moving: behind bulk of its own that it doesn't hold back, on a slow
  # link, they are megabytes behind. Here none comes at all until the
  # whole message has been read, several times send_timeout after the
  # first ping was asked for.
  test "an answer later than send_timeout does not end a connection whose bytes are being taken" do
    {:ok, listen} =
      :gen_tcp.listen(0, [:binary, packet: 4, active: false, ip: {127, 0, 0, 1}, recbuf: 131_072])

    {:ok, port} = :inet.port(listen)
    test = self()

    reader =
      spawn_link(fn ->
        {:ok, s} = :gen_tcp.accept(listen)
        :ok = Wire.welcome(s, %{}, Wire.max_frame(10_000_000))
        :ok = Wire.send_term(s, Wire.ready())
        :ok = :inet.setopts(s, packet: :raw, buffer: 65_536)
        send(test, {:read, slowly(s, <<>>, :none)})

        receive do
          :close -> :gen_tcp.close(s)
        end
      end)

    {:ok, client} =
      Tether.connect(
        protocol: "demo",
        transport: :tcp,
        anyone: true,
        host: "127.0.0.1",
        port: port,
        heartbeat_ms: 60_000,
        dead_after_ms: 120_000,
        send_timeout: 2_000,
        max_frame_bytes: 10_000_000,
        socket: [sndbuf: 65_536]
      )

    up(client)
    ref = Tether.watch(client)
    assert_receive {:tether, ^ref, :up}
    started = System.monotonic_time(:millisecond)
    assert :ok = Tether.cast(client, {:note, :binary.copy("x", 8_000_000)})
    assert_receive {:read, _bytes}, 60_000
    took = System.monotonic_time(:millisecond) - started
    assert took > 4_000, "it was read in #{took} ms: the reader was not slow"
    refute_received {:tether, ^ref, _}
    assert Tether.Test.Peers.info(client).status == :up

    GenServer.stop(client)
    send(reader, :close)
    :gen_tcp.close(listen)
  end

  # What a slow reader reads until the frame it waits for is whole: the
  # pace of a network, not a test waiting on something. It answers each
  # ping once it has read it, or no more of the message would come before
  # send_timeout; or none of them.
  defp slowly(s, acc, answered \\ 0)

  # Looked through only once it is all there: it is thousands of frames,
  # and looking at each again after every read would be what is slow.
  defp slowly(s, acc, :none) do
    if byte_size(acc) > 8_000_000 and whole?(acc) do
      acc
    else
      {:ok, data} = :gen_tcp.recv(s, 0, 30_000)
      Process.sleep(50)
      slowly(s, acc <> data, :none)
    end
  end

  defp slowly(s, acc, answered) do
    if whole?(acc) do
      acc
    else
      {:ok, data} = :gen_tcp.recv(s, 0, 30_000)
      Process.sleep(50)
      acc = acc <> data
      pings = pings(acc, 0)
      pong = :erlang.term_to_binary(Tether.Test.Wire.beat(:pong))

      for _ <- 1..(pings - answered)//1,
          do: :ok = :gen_tcp.send(s, [<<byte_size(pong)::32>>, pong])

      slowly(s, acc, pings)
    end
  end

  defp pings(<<n::32, frame::binary-size(n), rest::binary>>, k),
    do: pings(rest, if(match?({:ping, _, _}, Tether.Test.Wire.term(frame)), do: k + 1, else: k))

  defp pings(_, k), do: k

  # Every frame here whole, the cast among them, and every part of it.
  defp whole?(bytes), do: whole?(bytes, nil)
  defp whole?(<<>>, left), do: left == 0

  defp whole?(<<n::32, frame::binary-size(n), rest::binary>>, left) do
    case Tether.Test.Wire.term(frame) do
      {:cast, _seq, size} when is_integer(size) -> whole?(rest, size)
      {:part, part} -> whole?(rest, left - byte_size(part))
      _ -> whole?(rest, left)
    end
  end

  defp whole?(_, _), do: false

  defp frames(<<>>), do: []

  defp frames(<<n::32, frame::binary-size(n), rest::binary>>),
    do: [Tether.Test.Wire.term(frame) | frames(rest)]

  # Asked until it says so, each time a round trip to it.
  defp up(peer) do
    if Tether.Test.Peers.info(peer).status != :up, do: up(peer)
  end

  defp server(listener, id) do
    case Tether.whereis(listener, id) do
      nil -> server(listener, id)
      pid -> pid
    end
  end
end
