# What a stream costs, against the same bytes as messages. Not run by CI.
#
#     MIX_ENV=test mix run bench/streams.exs
#     MIX_ENV=test mix run bench/streams.exs -- --mb 256 --runs 3
#
# Both ends in this one BEAM, on loopback, over TLS (the default link)
# and plain TCP. Prints the median of `--runs` runs of each:
#
#   - one stream, `--mb` megabytes from client to server;
#   - eight streams at once, the same bytes between them;
#   - the same bytes as calls of 512 KB, one at a time, and as casts of
#     512 KB, as many as the other side holds, then a sync;
#   - the time a small call takes alone, beside one stream, and beside
#     the same bytes as casts.

defmodule Bench.Handler do
  @behaviour Tether.Handler

  @impl true
  def handle_call(:ping, _peer), do: :pong
  def handle_call({:bytes, _bytes}, _peer), do: :ok

  @impl true
  def handle_cast({:bytes, _bytes}, _peer), do: :ok

  @impl true
  def handle_stream(:sink, _peer) do
    {:accept, fn stream -> Enum.each(stream, fn _ -> :ok end) end}
  end
end

defmodule Bench do
  alias Tether.Stream

  @piece 524_288
  @secret :crypto.strong_rand_bytes(32)

  def main(args) do
    {opts, _, _} = OptionParser.parse(args -- ["--"], strict: [mb: :integer, runs: :integer])
    mb = Keyword.get(opts, :mb, 256)
    runs = Keyword.get(opts, :runs, 3)
    bytes = mb * 1_048_576
    piece = :crypto.strong_rand_bytes(@piece)

    IO.puts("#{mb} MB each, median of #{runs}, #{System.schedulers_online()} schedulers")
    IO.puts("load average #{load()}\n")

    for transport <- [:tls, :tcp] do
      {listener, c} = pair(transport)

      rate = fn name, fun ->
        ms = median(runs, fun)
        IO.puts("  #{String.pad_trailing(name, 28)} #{round(mb / (ms / 1000))} MB/s")
      end

      IO.puts("#{transport}:")
      rate.("one stream", fn -> streams(c, 1, bytes, piece) end)
      rate.("eight streams", fn -> streams(c, 8, bytes, piece) end)
      rate.("calls of 512 KB", fn -> calls(c, bytes, piece) end)
      rate.("casts of 512 KB", fn -> casts(c, bytes, piece) end)

      idle = pings(c, 200)
      stream = beside(c, fn -> streams(c, 1, bytes, piece) end)
      casts = beside(c, fn -> casts(c, bytes, piece) end)

      IO.puts("  call, idle                   #{quantiles(idle)}")
      IO.puts("  call, beside one stream      #{quantiles(stream)}")
      IO.puts("  call, beside the casts       #{quantiles(casts)}\n")

      Tether.stop(c)
      Tether.stop(listener)
    end
  end

  defp pair(transport) do
    {listen, dial} =
      case transport do
        :tls -> {[secret: @secret, ip: "127.0.0.1"], [secret: @secret]}
        :tcp -> {[anyone: true], [anyone: true]}
      end

    {:ok, listener} =
      Tether.listen(
        [transport: transport, port: 0, protocol: "bench", handler: Bench.Handler] ++
          listen ++ [authenticate: fn _ -> {:ok, "c"} end]
      )

    {:ok, c} =
      Tether.connect(
        [transport: transport, host: "127.0.0.1", port: Tether.address(listener)] ++
          dial ++ [protocol: "bench", handler: Bench.Handler]
      )

    up(c)
    {listener, c}
  end

  defp up(c) do
    with {:error, _} <- Tether.sync(c, 30_000) do
      Process.sleep(50)
      up(c)
    end
  end

  # Milliseconds to send `bytes` over `n` streams at once, each to its end
  # and read there: the last of them to close after the other side's end.
  defp streams(c, n, bytes, piece) do
    each = div(bytes, n * byte_size(piece))

    timed(fn ->
      1..n
      |> Task.async_stream(
        fn _ ->
          {:ok, stream} = Stream.open(c, :sink)
          Elixir.Stream.repeatedly(fn -> piece end) |> Enum.take(each) |> Enum.into(stream)
          :ok = Stream.close(stream)
          :eof = Stream.recv(stream, :infinity)
        end,
        timeout: :infinity
      )
      |> Elixir.Stream.run()
    end)
  end

  defp calls(c, bytes, piece) do
    timed(fn ->
      for _ <- 1..div(bytes, byte_size(piece)),
          do: {:ok, :ok} = Tether.call(c, {:bytes, piece}, 60_000)
    end)
  end

  defp casts(c, bytes, piece) do
    timed(fn ->
      for _ <- 1..div(bytes, byte_size(piece)), do: cast(c, {:bytes, piece})
      :ok = Tether.sync(c, 60_000)
    end)
  end

  # A cast past what the other side holds is :busy; try again once it
  # has caught up.
  defp cast(c, message) do
    case Tether.cast(c, message, 60_000) do
      :ok ->
        :ok

      {:error, :busy} ->
        :ok = Tether.sync(c, 60_000)
        cast(c, message)
    end
  end

  defp pings(c, n) do
    for _ <- 1..n do
      {us, {:ok, :pong}} = :timer.tc(fn -> Tether.call(c, :ping, 60_000) end)
      us
    end
  end

  # Calls, one after another, for as long as `load` runs.
  defp beside(c, load) do
    task = Task.async(load)
    us = ping_until(c, task.ref, [])
    Process.demonitor(task.ref, [:flush])
    us
  end

  defp ping_until(c, ref, us) do
    receive do
      {^ref, _} -> us
    after
      0 ->
        [ping] = pings(c, 1)
        ping_until(c, ref, [ping | us])
    end
  end

  defp timed(fun) do
    {us, _} = :timer.tc(fun)
    div(us, 1000)
  end

  defp median(runs, fun) do
    Enum.map(1..runs, fn _ -> fun.() end) |> Enum.sort() |> Enum.at(div(runs, 2))
  end

  defp quantiles(us) do
    sorted = Enum.sort(us)
    at = fn q -> Enum.at(sorted, min(length(sorted) - 1, trunc(q * length(sorted)))) end
    "p50 #{ms(at.(0.5))} ms, p99 #{ms(at.(0.99))} ms (#{length(us)} calls)"
  end

  defp ms(us), do: :erlang.float_to_binary(us / 1000, decimals: 2)

  defp load do
    case System.cmd("uptime", []) do
      {out, 0} -> out |> String.split(":") |> List.last() |> String.trim()
      _ -> "unknown"
    end
  end
end

Bench.main(System.argv())
