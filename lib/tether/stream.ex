defmodule Tether.Stream do
  @moduledoc """
  Ordered bytes, both ways, over a connection you already have: what
  one might call a port or a channel.

  A stream rides the same socket, the same TLS session and the same
  identity as the calls and casts on its connection. Either end opens
  one with a term saying what it is for, and the other end's handler
  accepts it or refuses it (`c:Tether.Handler.handle_stream/2`). Bytes
  then go both ways, in order, each direction ending on its own
  (`close/1`) or both at once (`reset/2`).

      # The side that has the file
      {:ok, stream} = Tether.Stream.open(peer, {:upload, "report.pdf"})
      File.stream!("report.pdf", 65_536) |> Enum.into(stream)
      :ok = Tether.Stream.close(stream)

      # The other side's handler
      def handle_stream({:upload, name}, _peer) when is_binary(name) do
        path = Path.join("/srv/uploads", Path.basename(name))
        {:accept, fn stream -> Enum.into(stream, File.stream!(path)) end}
      end

  A stream is read with `recv/2`, never pushed into a mailbox: reading is
  what lets the other side send more. Each side holds at most
  `stream_window_bytes:` (1 MB) of a stream unread, and a sender waits
  for the reader. A stream is `Enumerable` (the bytes as they come, until
  the other side closes its end) and `Collectable` (each item sent in
  order; it is not closed after).

  The process that opened a stream, or whose handler accepted it, owns
  it. When the owner exits normally its direction is closed (and, if the
  other direction is still open, the stream is reset `:closed`); when it
  crashes the stream is reset `:owner_down`. A stream that ends badly,
  and not by its owner's own `reset/2`, sends its owner
  `{:tether_stream, stream, {:closed, reason}}`, once.

  A stream lives inside one connection and ends with it: calls on it
  then return `{:error, :disconnected}`. One opened with `resume:` waits
  that long for the same peer to be connected again, and carries on from
  the last byte the other side took: nothing lost, nothing twice. Its
  calls wait meanwhile, and its owner is sent `{:tether_stream, stream,
  :paused}` and then `:resumed`, or `{:closed, :disconnected}` when the
  time runs out.

      {:ok, stream} = Tether.Stream.open(peer, {:upload, "report.pdf"}, resume: 60_000)

  A peer that speaks only revision 5 of the wire has no streams: `open/3`
  is `{:error, :unsupported}` there, and calls and casts work as before.
  See the guide, docs/streams.md, for the decisions and their reasons.
  """

  import Kernel, except: [send: 2]

  alias Tether.Codec

  @enforce_keys [:peer, :id, :conn]
  defstruct [:peer, :id, :conn]

  @typedoc "A stream: the process that has it (its connection's peer, unless opened with `resume:`), its id there, and which connection (0 for one opened with `resume:`, which is on no one connection)."
  @type t :: %__MODULE__{peer: pid(), id: pos_integer(), conn: non_neg_integer()}

  # The longest a stream may be asked to wait: what a timer can.
  @max_ms 4_294_967_295

  @typedoc """
  How `open/3` opens a stream: `timeout:`, how long it waits for the other
  side to decide (5 seconds), and `resume:`, how long the stream waits for
  its connection to be made again when it ends, in milliseconds (0: it
  ends with it).
  """
  @type option :: {:timeout, timeout()} | {:resume, non_neg_integer()}

  # The most a reason (a refusal's, a reset's) may be, as bytes.
  @max_reason 1_024

  @doc false
  @spec max_reason() :: pos_integer()
  def max_reason, do: @max_reason

  @doc """
  Opens a stream to the other side of `peer`, saying what it is for with
  `open`, plain data. Waits up to `timeout` for the other side's handler
  to decide.

  In place of the timeout, options: `timeout:` (5 seconds), and `resume:`,
  how many milliseconds the stream waits for its connection to be made
  again when it ends (0, the default: not at all). The wait is the
  shortest of that and each side's `stream_resume_ms:`. A peer that
  speaks no such streams, or a listener without `authenticate:`, which
  can't tell one peer from another, gives a stream that ends with its
  connection.

  `{:ok, stream}` once it accepted. Otherwise `{:error, reason}`:
  `{:refused, reason}` (the handler's reason, or `:not_understood`,
  `:raised`, `:bad_reply` or `:busy`), `:unsupported` (the other side
  speaks no streams), `:busy` (`max_streams:` open here), `:disconnected`,
  `{:invalid, :not_plain | :too_big}`, `:timeout` (the stream is reset,
  and the other side's handler stopped), or `:interrupted` (the
  connection ended first).
  """
  @spec open(GenServer.server(), term(), timeout() | [option()]) ::
          {:ok, t()} | {:error, term()}
  def open(peer, open, timeout \\ 5_000)

  def open(peer, open, opts) when is_list(opts) do
    opts = Keyword.validate!(opts, timeout: 5_000, resume: 0)
    {by, wait} = Tether.deadline(opts[:timeout])

    unless is_integer(opts[:resume]) and opts[:resume] in 0..@max_ms do
      raise ArgumentError,
            "resume must be how long to wait for a connection to be made again, " <>
              "a non-negative integer (milliseconds), got: #{inspect(opts[:resume])}"
    end

    case Codec.say(open) do
      {:ok, bytes} -> open(peer, bytes, opts[:resume], by, wait)
      {:error, reason} -> {:error, {:invalid, reason}}
    end
  end

  def open(peer, open, timeout), do: open(peer, open, timeout: timeout)

  defp open(peer, bytes, 0, by, wait),
    do: peer |> Tether.request({:stream_open, bytes, by}, wait) |> answer()

  # Kept by a process of its own, if both sides can: asked for here, and
  # not by the peer, which waits on no one. An other side that turns out
  # to speak no such streams is asked for one as any other.
  defp open(peer, bytes, ms, by, wait) do
    with {:keepers, keepers, asked} <- Tether.request(peer, {:stream_keepers, ms}, wait),
         asked = Map.merge(asked, %{open: bytes, by: by}),
         answer when answer != {:error, :unsupported} <-
           Tether.request(keepers, {:open, asked}, wait) do
      answer(answer)
    else
      plain when plain in [:plain, {:error, :unsupported}] -> open(peer, bytes, 0, by, wait)
      {:error, _reason} = error -> error
    end
  end

  @doc """
  Sends `data`, in order after what was sent before. `:ok` once every
  byte is within what the other side holds and handed to the
  connection: taken by this side, not yet read by the other.

  Waits up to `timeout` for the other side to read. Past it some of the
  bytes may have gone and some not, so the stream is reset (`:timeout`)
  and `{:error, :timeout}` returned. Any process may send; one `send/3`
  waits at a time, and another is `{:error, :busy}`. After `close/1`,
  `{:error, :closed}`.
  """
  @spec send(t(), iodata(), timeout()) :: :ok | {:error, term()}
  def send(%__MODULE__{} = stream, data, timeout \\ 5_000) do
    {by, wait} = Tether.deadline(timeout)

    bytes = IO.iodata_to_binary(data)
    ask(stream, {:stream_send, stream.id, stream.conn, bytes, by}, wait)
  end

  @doc """
  Whatever has come of the other side's bytes, waiting up to `timeout`
  for some: `{:ok, bytes}`, or `:eof` once the other side has closed its
  direction and all it sent has been read.

  `{:error, reason}` otherwise: `{:reset, reason}` (the other side reset
  it, after whatever it sent before was read), `:closed` (this side has
  read to `:eof`, or reset it), `:disconnected`, `:timeout` (the stream
  is as it was), or `:busy` (another `recv/2` waits on it).
  """
  @spec recv(t(), timeout()) :: {:ok, binary()} | :eof | {:error, term()}
  def recv(%__MODULE__{} = stream, timeout \\ 5_000) do
    {by, wait} = Tether.deadline(timeout)

    case ask(stream, {:stream_recv, stream.id, stream.conn, by}, wait) do
      {:ok, data} -> {:ok, IO.iodata_to_binary(data)}
      other -> other
    end
  end

  @doc """
  Ends this side's direction: the other side reads to `:eof`, after
  every byte sent before. This side may still read.
  """
  @spec close(t()) :: :ok | {:error, term()}
  def close(%__MODULE__{} = stream), do: ask(stream, {:stream_close, stream.id, stream.conn})

  @doc """
  Ends both directions now. The other side's calls on it return
  `{:error, {:reset, reason}}`, once it has read what came before; its
  owner is told. `reason` is plain data, of at most 1 KB.
  """
  @spec reset(t(), term()) :: :ok | {:error, term()}
  def reset(%__MODULE__{} = stream, reason \\ :reset) do
    case Codec.say(reason) do
      {:ok, bytes} when byte_size(bytes) <= @max_reason ->
        ask(stream, {:stream_reset, stream.id, stream.conn, bytes})

      {:ok, _bytes} ->
        {:error, {:invalid, :too_big}}

      {:error, reason} ->
        {:error, {:invalid, reason}}
    end
  end

  @doc """
  Makes `pid` the stream's owner. Only its owner may; another is
  `{:error, :not_owner}`.
  """
  @spec controlling_process(t(), pid()) :: :ok | {:error, term()}
  def controlling_process(%__MODULE__{} = stream, pid) when is_pid(pid),
    do: ask(stream, {:stream_owner, stream.id, stream.conn, pid})

  defp ask(stream, request, wait \\ 5_000) do
    case Tether.request(stream.peer, request, wait) do
      # Whoever keeps a stream opened with `resume:` goes only once the
      # stream is over: a call that meets it going is told what the next is.
      {:error, :interrupted} when stream.conn == 0 -> {:error, :disconnected}
      answer -> answer(answer)
    end
  end

  # Reasons the other side said come as their bytes, and are read here,
  # in the caller.
  defp answer({:error, {kind, {:said, bytes}}}), do: {:error, {kind, reason(bytes)}}
  defp answer(answer), do: answer

  @doc false
  # A reason from the other side, from its bytes: plain data, or
  # `:not_understood` for one this side can't read.
  @spec reason(term()) :: term()
  def reason({:said, bytes}), do: reason(bytes)

  def reason(bytes) when is_binary(bytes) do
    case Codec.payload(bytes) do
      {:ok, _name, reason} -> reason
      {:error, _} -> :not_understood
    end
  end

  def reason(reason), do: reason
end

defmodule Tether.Stream.Error do
  @moduledoc """
  Raised by an `Enum` or `Stream` function on a `Tether.Stream` that
  ended any way but cleanly (reset, its connection lost): a copy cut short
  is never taken for a whole one. `reason` is what `Tether.Stream.recv/2`
  or `Tether.Stream.send/3` said.
  """
  defexception [:reason]

  @impl true
  def message(%{reason: reason}), do: "the stream ended: #{inspect(reason)}"
end

defimpl Enumerable, for: Tether.Stream do
  def reduce(_stream, {:halt, acc}, _fun), do: {:halted, acc}
  def reduce(stream, {:suspend, acc}, fun), do: {:suspended, acc, &reduce(stream, &1, fun)}

  def reduce(stream, {:cont, acc}, fun) do
    case Tether.Stream.recv(stream, :infinity) do
      {:ok, bytes} -> reduce(stream, fun.(bytes, acc), fun)
      :eof -> {:done, acc}
      {:error, reason} -> raise Tether.Stream.Error, reason: reason
    end
  end

  def count(_stream), do: {:error, __MODULE__}
  def member?(_stream, _value), do: {:error, __MODULE__}
  def slice(_stream), do: {:error, __MODULE__}
end

defimpl Collectable, for: Tether.Stream do
  def into(stream) do
    fun = fn
      stream, {:cont, data} ->
        case Tether.Stream.send(stream, data, :infinity) do
          :ok -> stream
          {:error, reason} -> raise Tether.Stream.Error, reason: reason
        end

      stream, :done ->
        stream

      _stream, :halt ->
        :ok
    end

    {stream, fun}
  end
end
