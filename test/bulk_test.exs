defmodule Tether.BulkTest.Handler do
  @moduledoc false
  @behaviour Tether.Handler

  @impl true
  def handle_call(:ping, _peer), do: :pong
  def handle_call({:bytes, _bytes}, _peer), do: :ok

  @impl true
  def handle_cast({:sent_at, at}, peer), do: send(peer.assigns.test, {:cast_took, now() - at})

  @impl true
  def handle_stream(:sink, peer) do
    {:accept,
     fn stream ->
       n = Enum.reduce(stream, 0, fn bytes, n -> count(peer, n + byte_size(bytes)) end)
       send(peer.assigns.test, {:sunk, n})
     end}
  end

  defp count(peer, n) do
    :counters.put(peer.assigns.sunk, 1, n)
    n
  end

  def now, do: System.monotonic_time(:millisecond)
end

defmodule Tether.BulkTest do
  @moduledoc """
  A message is not held up behind bulk bytes on a slow link (#102): how
  long a call and a cast take while a stream, or a big message, fills a
  link of 100 kB/s. Every buffer between the two ends (the sockets' and
  the proxy's) is there to be filled, as it is on a real one; the writer
  leaves it unfilled (`Tether.Ahead`).
  """
  use ExUnit.Case, async: true

  import Tether.Test.Helpers

  alias Tether.BulkTest.Handler
  alias Tether.Stream
  alias Tether.Test.SlowLink

  @rate 100_000
  # At this rate the bound (docs/streams.md) is about a sixth of a second, and
  # before it a call took 5 to 12 seconds. The middle of several, and well
  # over the bound, so that a busy machine is not a failure.
  @most_ms 3_000

  defp slow_pair(transport, rate \\ @rate, opts \\ []) do
    sunk = :counters.new(1, [])
    test = self()

    link =
      case transport do
        :tls -> [transport: :tls, secret: "one long shared secret, for a test", ip: "127.0.0.1"]
        :tcp -> [transport: :tcp, anyone: true]
      end

    {:ok, listener} =
      Tether.listen(
        link ++
          [
            port: 0,
            protocol: "bulk",
            handler: Handler,
            authenticate: fn _ -> {:ok, "c", %{test: test, sunk: sunk}} end
          ]
      )

    slow = start_supervised!({SlowLink, to: Tether.address(listener), rate: rate})

    {:ok, client} =
      Tether.connect(
        Keyword.delete(link, :ip) ++
          [host: "127.0.0.1", port: SlowLink.port(slow), protocol: "bulk", handler: Handler] ++
          opts
      )

    wait_up(client, 30_000)

    on_exit(fn ->
      for pid <- [client, listener], Process.alive?(pid), do: Tether.stop(pid)
    end)

    {client, sunk, slow}
  end

  # Milliseconds a call takes, and a cast, one after another.
  defp delays(client, n) do
    for _ <- 1..n do
      at = Handler.now()
      assert {:ok, :pong} = Tether.call(client, :ping, 60_000)
      call = Handler.now() - at
      assert :ok = Tether.cast(client, {:sent_at, Handler.now()})
      assert_receive {:cast_took, cast}, 60_000
      {call, cast}
    end
  end

  defp median(list), do: list |> Enum.sort() |> Enum.at(div(length(list), 2))

  # Once this much has been read at the far end, whatever fills has filled.
  defp under_way(sunk),
    do: assert(eventually(fn -> :counters.get(sunk, 1) > 2 * @rate end, 60_000))

  for transport <- [:tcp, :tls] do
    @tag timeout: 180_000
    test "a call and a cast get ahead of a stream on a slow link, over #{transport}" do
      {client, sunk, _link} = slow_pair(unquote(transport))
      {:ok, stream} = Stream.open(client, :sink, 30_000)

      sending =
        Task.async(fn -> Stream.send(stream, :binary.copy("x", 20_000_000), :infinity) end)

      under_way(sunk)
      {before, at} = {:counters.get(sunk, 1), Handler.now()}
      took = delays(client, 6)
      moved = (:counters.get(sunk, 1) - before) * 1_000 / max(Handler.now() - at, 1)
      if System.get_env("BULK_TIMES"), do: IO.inspect({took, round(moved)}, label: "ms, bytes/s")

      assert median(for {call, _} <- took, do: call) < @most_ms
      assert median(for {_, cast} <- took, do: cast) < @most_ms

      :ok = Stream.reset(stream)
      assert {:error, :closed} = Task.await(sending)
    end
  end

  # What was ahead when it slowed was right for the link it was: at the
  # new rate even an eighth of it, what is written between two pings,
  # takes longer than send_timeout to arrive. The sockets hold all of it.
  @tag timeout: 120_000
  test "a link that becomes a hundred times slower in the middle of a stream stays up, and goes on" do
    {client, sunk, link} =
      slow_pair(:tcp, 5_000_000,
        send_timeout: 700,
        socket: [sndbuf: 4_000_000, high_watermark: 8_000_000]
      )

    ref = Tether.watch(client)
    assert_receive {:tether, ^ref, :up}
    {:ok, stream} = Stream.open(client, :sink, 30_000)
    sending = Task.async(fn -> Stream.send(stream, :binary.copy("x", 200_000_000), :infinity) end)

    assert eventually(fn -> :counters.get(sunk, 1) > 10_000_000 end, 60_000)
    SlowLink.rate(link, 40_000)
    {before, at} = {:counters.get(sunk, 1), Handler.now()}
    assert eventually(fn -> :counters.get(sunk, 1) > before + 600_000 end, 60_000)
    assert Handler.now() - at > 4 * 700
    refute_received {:tether, ^ref, :down}

    :ok = Stream.reset(stream)
    assert {:error, :closed} = Task.await(sending)
  end
end
