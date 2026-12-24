defmodule Tether.Test.SlowLink do
  @moduledoc """
  A link that is healthy and slow: a TCP proxy that moves bytes, each way,
  at no more than `rate` bytes a second.

      link = start_supervised!({Tether.Test.SlowLink, to: server_port, rate: 250_000})
      client connects to SlowLink.port(link)

  Unlike `Tether.Test.Proxy`, it knows nothing of frames: it reads what
  has come, a little at a time, and passes it on at the rate, so a big
  frame crosses as it would a slow uplink. It reads no faster than it
  sends, so a sender's writes wait on it as they would on the network.
  `rate/2` makes it slower or faster from then on.
  """
  use GenServer

  def start_link(opts), do: GenServer.start_link(__MODULE__, opts)

  def child_spec(opts),
    do: %{id: Keyword.get(opts, :id, __MODULE__), start: {__MODULE__, :start_link, [opts]}}

  def port(link), do: GenServer.call(link, :port)

  def rate(link, rate), do: GenServer.call(link, {:rate, rate})

  # Read a little at a time, so what waits is in the sender's buffers and
  # the kernel's, not here.
  @piece 8_192
  # The window it reads through. A big one fills, and then opens only
  # when half of it has been read (TCP's guard against tiny windows): the
  # sender would see nothing move for half a buffer's time, which is this
  # proxy's doing and no network's. One too small is slowed by delayed
  # acknowledgements, below the rate asked for.
  @window 65_536

  @impl true
  def init(opts) do
    {:ok, listen} =
      :gen_tcp.listen(0, [:binary, active: false, reuseaddr: true, ip: {127, 0, 0, 1}] ++ small())

    me = self()
    to = Keyword.fetch!(opts, :to)
    rate = :atomics.new(1, [])
    :atomics.put(rate, 1, Keyword.fetch!(opts, :rate))
    spawn_link(fn -> accept(listen, to, rate, me) end)
    {:ok, %{listen: listen, rate: rate}}
  end

  @impl true
  def handle_call(:port, _from, state), do: {:reply, elem(:inet.port(state.listen), 1), state}

  def handle_call({:rate, rate}, _from, state),
    do: {:reply, :atomics.put(state.rate, 1, rate), state}

  # It passes a piece on as soon as it is due: held for an acknowledgement
  # of the piece before (Nagle), the link would be slower than its rate.
  defp small, do: [buffer: @piece, recbuf: @window, nodelay: true]

  defp accept(listen, to, rate, owner) do
    case :gen_tcp.accept(listen) do
      {:ok, client} ->
        {:ok, server} =
          :gen_tcp.connect(~c"127.0.0.1", to, [:binary, active: false] ++ small())

        spawn_link(fn -> pump(client, server, rate) end)
        spawn_link(fn -> pump(server, client, rate) end)
        accept(listen, to, rate, owner)

      {:error, _} ->
        :ok
    end
  end

  # What came, passed on in pieces at the rate. Either end closing closes
  # the other.
  defp pump(from, to, rate) do
    case :gen_tcp.recv(from, 0) do
      {:ok, data} ->
        case pieces(to, data, rate) do
          :ok -> pump(from, to, rate)
          {:error, _} -> close(from, to)
        end

      {:error, _} ->
        close(from, to)
    end
  end

  defp close(from, to) do
    :gen_tcp.close(to)
    :gen_tcp.close(from)
  end

  defp pieces(_to, <<>>, _rate), do: :ok

  defp pieces(to, data, at) do
    rate = :atomics.get(at, 1)
    n = min(byte_size(data), @piece)
    <<piece::binary-size(^n), rest::binary>> = data

    case :gen_tcp.send(to, piece) do
      :ok ->
        # The network's pace, not a test waiting on something.
        Process.sleep(div(n * 1_000, rate))
        pieces(to, rest, at)

      error ->
        error
    end
  end
end
