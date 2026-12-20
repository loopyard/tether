defmodule Tether.StreamLargeTest.Handler do
  @moduledoc false
  @behaviour Tether.Handler

  alias Tether.Stream

  @impl true
  def handle_call(:ping, _peer), do: :pong

  # `n` chunks, made as they go, then this side's end.
  @impl true
  def handle_stream({:source, n}, _peer) do
    {:accept,
     fn stream ->
       Tether.StreamLargeTest.chunks(n) |> Enum.into(stream)
       :ok = Stream.close(stream)
     end}
  end

  # Reads to the end, and tells the test how many bytes and their hash.
  def handle_stream(:sink, peer) do
    {:accept,
     fn stream ->
       send(peer.assigns.test, {:sunk, Tether.StreamLargeTest.count(stream)})
     end}
  end
end

defmodule Tether.StreamLargeTest do
  @moduledoc """
  Hundreds of megabytes each way over one stream, made as they go and
  read as they come: what each side holds stays near its window, however
  many bytes cross. Alone (`async: false`), so the memory it measures is
  its own.
  """
  use ExUnit.Case, async: false

  import Tether.Test.Helpers

  alias Tether.Stream
  alias Tether.StreamLargeTest.Handler

  @chunk 65_536
  # 256 MB.
  @chunks 4_096
  # What the whole node may hold in binaries, and each peer process on
  # its heap, above where it started, while they cross: far below what
  # crosses, and above the windows, the send queues and the frames in
  # flight on each side.
  @binary_bound 32 * 1_048_576
  @peer_bound 8 * 1_048_576

  @moduletag timeout: 600_000

  def chunks(n), do: Elixir.Stream.map(0..(n - 1)//1, &chunk/1)

  defp chunk(i), do: <<i::64, :binary.copy(<<rem(i, 251)>>, @chunk - 8)::binary>>

  def count(enumerable) do
    {n, hash} =
      Enum.reduce(enumerable, {0, :crypto.hash_init(:sha256)}, fn bytes, {n, hash} ->
        {n + IO.iodata_length(bytes), :crypto.hash_update(hash, bytes)}
      end)

    {n, :crypto.hash_final(hash)}
  end

  setup do
    test = self()

    {:ok, listener} =
      Tether.listen(
        transport: :tcp,
        anyone: true,
        port: 0,
        protocol: "large",
        handler: Handler,
        authenticate: fn _ -> {:ok, "c", %{test: test}} end
      )

    on_exit(fn -> Tether.stop(listener) end)

    {:ok, c} =
      Tether.connect(
        transport: :tcp,
        anyone: true,
        host: "127.0.0.1",
        port: Tether.address(listener),
        protocol: "large",
        handler: Handler,
        assigns: %{test: test}
      )

    on_exit(fn -> Tether.stop(c) end)
    wait_up(c)
    %{c: c, server: Tether.Test.Listening.peers(listener) |> hd() |> elem(1)}
  end

  test "256 MB from the other side, read as it comes", %{c: c, server: server} do
    {:ok, stream} = Stream.open(c, {:source, @chunks})

    {got, most} = measured([c, server], fn -> count(stream) end)

    assert got == count(chunks(@chunks))
    assert_within(most)
  end

  test "256 MB to the other side, made as it goes", %{c: c, server: server} do
    {:ok, stream} = Stream.open(c, :sink)

    {:ok, most} =
      measured([c, server], fn ->
        chunks(@chunks) |> Enum.into(stream)
        :ok = Stream.close(stream)
        :ok
      end)

    expected = count(chunks(@chunks))
    assert_receive {:sunk, ^expected}, 120_000
    assert_within(most)
  end

  defp assert_within({binary, peer}) do
    assert binary < @binary_bound,
           "binaries grew #{div(binary, 1_048_576)} MB while 256 MB crossed"

    assert peer < @peer_bound,
           "a peer's heap grew #{div(peer, 1_048_576)} MB while 256 MB crossed"
  end

  # Runs `fun`, and gives its result and the most the node's binaries,
  # and any one peer process, held above where they started meanwhile.
  # A sample is a lower bound of the most, never more: no sample can make
  # this fail on a slow machine that would pass on a fast one.
  defp measured(peers, fun) do
    :erlang.garbage_collect()
    binary = :erlang.memory(:binary)
    heaps = Map.new(peers, &{&1, memory(&1)})
    test = self()

    sampler =
      spawn_link(fn ->
        sample(test, fn ->
          {:erlang.memory(:binary) - binary,
           peers |> Enum.map(&(memory(&1) - heaps[&1])) |> Enum.max()}
        end)
      end)

    result = fun.()
    send(sampler, :stop)
    assert_receive {:most, most}, 30_000
    {result, most}
  end

  defp sample(test, now, most \\ {0, 0}) do
    {b, p} = now.()
    most = {max(b, elem(most, 0)), max(p, elem(most, 1))}

    receive do
      :stop -> send(test, {:most, most})
    after
      5 -> sample(test, now, most)
    end
  end

  defp memory(pid) do
    case Process.info(pid, :memory) do
      {:memory, n} -> n
      nil -> 0
    end
  end
end
