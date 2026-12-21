defmodule Tether.Peer.Writer do
  @moduledoc false
  # A connection's writer: frames, in the order handed over, to the
  # socket, so the peer never waits on a write and keeps reading
  # (`Tether.Outbox` counts what it holds).
  #
  # A message in parts (`Tether.Peer.Core`: a call's, a cast's or a
  # reply longer than 65,536 bytes) is handed over as the frame that says
  # it is coming and the message. The frame goes in its turn, and the
  # message after it as `{:part, bytes}` frames of @slice bytes, one part
  # at a time, with whatever frames are handed over meanwhile written
  # between two parts. So a ping, an acknowledgement or a small call
  # waits behind one part of a big message, never the whole of it. Every
  # frame but the parts goes in the order handed over; messages in parts
  # go one after another, in the order their frames went, so the other
  # side knows which message a part is of. At most
  # `Tether.Peer.Core.most_in_parts/0` are under way at once; one more
  # waits, and everything handed over after it, until one is done.
  #
  # A stream's frames (`Tether.Stream`: its bytes, its end, its reset)
  # go in a lane of the stream's own, in order, and the lanes take turns:
  # between two things handed over, one frame of the next lane. The
  # messages in parts and the streams take turns too. So a call or a ping
  # waits behind at most one part and one stream's frame, however much
  # either has queued, and no stream waits for another to be done.
  #
  # A call whose caller stopped waiting before its turn came (`deadline`)
  # is dropped, not written: it never left. Once its first frame is
  # written, a message goes out to its last part.
  #
  # Over a link that streams (`Tether.Transport.stream/1`), a frame goes
  # out as its 4-byte length and then slices of @slice bytes, each its own
  # write: `send_timeout:` is a limit on a slice, so a big frame on a slow
  # link that is moving gets through, and one whose reader has stopped is
  # still cut off. The bytes are those `packet: 4` would have written.
  # Over a link that carries whole frames, a frame is one write.
  #
  # Small frames that wait behind one another (replies, acks and casts
  # under load) go in one write over a link that streams: at most
  # @batch_frames of them, of at most @small bytes each and @slice bytes
  # in all. Only those that come next, in order, are taken: anything else
  # behind them ends the batch and is done in its turn.
  #
  # It says how far it has got (`{:written, self(), bytes}`, in the bytes
  # the outbox counted: a frame's, and of a message in parts its frame's
  # and the message's, a dropped call's as if written) every
  # @report_bytes and whenever it runs out. A write that fails (the socket
  # closed, or `send_timeout:` passed, which closes it) is said
  # (`{:tether_send_failed, t, reason}`), and it ends.
  use GenServer

  alias Tether.Peer.Core
  alias Tether.Transport
  alias Tether.Transport.Frames

  # How much of a frame goes in one write, and of a message in one part.
  @slice 65_536
  # How often it says how far it has got while it has more to write.
  @report_bytes 65_536
  # Frames written together, and how big each may be to join.
  @small 16_384
  @batch_frames 64

  @doc false
  @spec child_spec({Transport.t(), pid(), boolean(), timeout()}) :: Supervisor.child_spec()
  def child_spec({_t, _owner, _stream?, _hibernate_after} = args) do
    %{
      id: {__MODULE__, make_ref()},
      start: {__MODULE__, :start_link, [args]},
      restart: :temporary,
      shutdown: :brutal_kill
    }
  end

  @doc false
  @spec start_link({Transport.t(), pid(), boolean(), timeout()}) :: GenServer.on_start()
  def start_link({t, owner, stream?, hibernate_after}),
    do: GenServer.start_link(__MODULE__, {t, owner, stream?}, hibernate_after: hibernate_after)

  @doc """
  Hand it a frame to write. `deadline` (monotonic milliseconds) is when
  a call's caller stops waiting: past it, the frame is dropped unwritten.
  """
  @spec write(pid(), binary(), integer() | nil) :: :ok
  def write(writer, bytes, deadline \\ nil),
    do: GenServer.cast(writer, {:write, bytes, deadline})

  @doc "Hand it a message in parts: `frame`, which says so, then `message` in parts."
  @spec parts(pid(), binary(), binary(), integer() | nil) :: :ok
  def parts(writer, frame, message, deadline \\ nil),
    do: GenServer.cast(writer, {:parts, frame, message, deadline})

  @doc """
  Hand it a frame of stream `id` (`data` as iodata, `size` bytes), to go
  in the stream's lane after the frames of it handed over before.
  """
  @spec stream(pid(), pos_integer(), iodata(), non_neg_integer()) :: :ok
  def stream(writer, id, data, size), do: GenServer.cast(writer, {:stream, id, data, size})

  @doc "Ask it to say `{:flushed, writer, ref}` once all handed to it so far is written."
  @spec flush(pid(), reference()) :: :ok
  def flush(writer, ref), do: GenServer.cast(writer, {:flush, ref})

  @doc "The frame a part of a message goes in: `{:part, bytes}`, as ETF, `bytes` after it."
  @spec part_head(non_neg_integer()) :: binary()
  def part_head(n), do: <<131, 104, 2, 119, 4, "part", 109, n::32>>

  @impl true
  def init({t, owner, stream?}) do
    {:ok,
     %{
       t: t,
       owner: owner,
       stream?: stream?,
       done: 0,
       # Messages under way, oldest first: {message, bytes of it written}.
       # Only the oldest is being written.
       going: :queue.new(),
       # What waits for one of those to be done, in order.
       held: :queue.new(),
       # Each stream's frames not yet written, by id, and the ids that
       # have some, in the order they take their turns; and whose turn is
       # next, of the messages in parts and the streams.
       lanes: %{},
       turns: :queue.new(),
       streams_next: false,
       flushes: []
     }}
  end

  @impl true
  def handle_cast(item, state) do
    if :queue.is_empty(state.held),
      do: item |> take(state, true) |> next(),
      else: next({:ok, %{state | held: :queue.in(item, state.held)}})
  end

  # Nothing else waits: a part, if a message is under way; else it says
  # how far it has got.
  @impl true
  def handle_info(:timeout, state) do
    if busy?(state),
      do: state |> slice() |> next(),
      else: {:noreply, idle(state)}
  end

  # After each thing handed over, a part of the message under way, so
  # frames that keep coming don't hold it up either; then whatever waits
  # in the mailbox (the timeout of 0).
  defp next({:ok, state}) do
    if busy?(state) do
      case slice(state) do
        {:ok, state} -> {:noreply, state, 0}
        error -> next(error)
      end
    else
      if state.flushes == [], do: {:noreply, state, 0}, else: {:noreply, idle(state), 0}
    end
  end

  defp next({:error, reason, state}) do
    send(state.owner, {:tether_send_failed, state.t, reason})
    {:stop, :normal, state}
  end

  # Everything written: said, and whoever asked for a flush is told.
  defp idle(state) do
    state = report(state)
    for ref <- Enum.reverse(state.flushes), do: send(state.owner, {:flushed, self(), ref})
    %{state | flushes: []}
  end

  # ---- what is handed over ----

  defp take({:write, bytes, deadline}, state, batch?) do
    cond do
      late?(deadline) ->
        {:ok, progress(state, byte_size(bytes))}

      batch? and state.stream? and byte_size(bytes) <= @small ->
        batch(state, [framed(bytes)], byte_size(bytes), 1)

      true ->
        write_frame(state, bytes)
    end
  end

  defp take({:parts, frame, message, deadline} = item, state, _batch?) do
    cond do
      late?(deadline) ->
        {:ok, progress(state, byte_size(frame) + byte_size(message))}

      :queue.len(state.going) >= Core.most_in_parts() ->
        {:ok, %{state | held: :queue.in(item, state.held)}}

      true ->
        with {:ok, state} <- write_frame(state, frame),
             do: {:ok, %{state | going: :queue.in({message, 0}, state.going)}}
    end
  end

  # In its stream's lane, after what is there.
  defp take({:stream, id, data, size}, state, _batch?) do
    case state.lanes do
      %{^id => lane} ->
        {:ok, %{state | lanes: %{state.lanes | id => :queue.in({data, size}, lane)}}}

      _ ->
        {:ok,
         %{
           state
           | lanes: Map.put(state.lanes, id, :queue.from_list([{data, size}])),
             turns: :queue.in(id, state.turns)
         }}
    end
  end

  # Answered once nothing handed over before it is left to write.
  defp take({:flush, ref}, state, _batch?) do
    if busy?(state),
      do: {:ok, %{state | flushes: [ref | state.flushes]}},
      else: {:ok, idle(%{state | flushes: [ref | state.flushes]})}
  end

  # Whether a message in parts or a stream has more to write.
  defp busy?(state), do: not (:queue.is_empty(state.going) and :queue.is_empty(state.turns))

  defp late?(nil), do: false
  defp late?(deadline), do: System.monotonic_time(:millisecond) >= deadline

  # More small frames, if they are next in the mailbox; then one write of
  # them all (`acc` is newest first). Whatever else is next is handled as
  # it would have been, after the write.
  defp batch(state, acc, n, k) when k < @batch_frames and n < @slice do
    receive do
      {:"$gen_cast", {:write, bytes, deadline}} when byte_size(bytes) <= @small ->
        if late?(deadline),
          do: batch(progress(state, byte_size(bytes)), acc, n, k),
          else: batch(state, [framed(bytes) | acc], n + byte_size(bytes), k + 1)

      {:"$gen_cast", item} ->
        with {:ok, state} <- write_batch(state, acc, n), do: take(item, state, true)
    after
      0 -> write_batch(state, acc, n)
    end
  end

  defp batch(state, acc, n, _k), do: write_batch(state, acc, n)

  defp framed(bytes), do: [Frames.header(byte_size(bytes)), bytes]

  defp write_batch(state, acc, n) do
    case Transport.send(state.t, :lists.reverse(acc)) do
      :ok -> {:ok, progress(state, n)}
      {:error, reason} -> {:error, reason, state}
    end
  end

  # ---- writing ----

  defp write_frame(%{stream?: false} = state, bytes) do
    case Transport.send(state.t, bytes) do
      :ok -> {:ok, progress(state, byte_size(bytes))}
      {:error, reason} -> {:error, reason, state}
    end
  end

  defp write_frame(state, bytes) do
    size = byte_size(bytes)
    first = min(size, @slice)

    case Transport.send(state.t, [Frames.header(size), binary_part(bytes, 0, first)]) do
      :ok -> slices(progress(state, first), bytes, first, size)
      {:error, reason} -> {:error, reason, state}
    end
  end

  defp slices(state, _bytes, at, size) when at >= size, do: {:ok, state}

  defp slices(state, bytes, at, size) do
    n = min(size - at, @slice)

    case Transport.send(state.t, binary_part(bytes, at, n)) do
      :ok -> slices(progress(state, n), bytes, at + n, size)
      {:error, reason} -> {:error, reason, state}
    end
  end

  # One frame of bulk: a part of the message under way, or the next
  # stream's next frame, each in turn when both have some.
  defp slice(state) do
    cond do
      :queue.is_empty(state.turns) -> part(state)
      :queue.is_empty(state.going) -> lane(state)
      state.streams_next -> lane(%{state | streams_next: false})
      true -> part(%{state | streams_next: true})
    end
  end

  # The next frame of the stream whose turn it is; it goes to the back of
  # the turns if it has more.
  defp lane(state) do
    {{:value, id}, turns} = :queue.out(state.turns)
    {{:value, {data, size}}, rest} = :queue.out(Map.fetch!(state.lanes, id))
    out = if state.stream?, do: [Frames.header(size), data], else: data

    case Transport.send(state.t, out) do
      :ok ->
        state = progress(state, size)

        if :queue.is_empty(rest),
          do: {:ok, %{state | lanes: Map.delete(state.lanes, id), turns: turns}},
          else: {:ok, %{state | lanes: %{state.lanes | id => rest}, turns: :queue.in(id, turns)}}

      {:error, reason} ->
        {:error, reason, state}
    end
  end

  # The next part of the oldest message under way. When it is the last,
  # what it held goes now, and what waited for it is taken, in order.
  defp part(state) do
    {{:value, {message, at}}, rest} = :queue.out(state.going)
    n = min(byte_size(message) - at, @slice)
    head = part_head(n)
    chunk = binary_part(message, at, n)

    data =
      if state.stream?,
        do: [Frames.header(byte_size(head) + n), head, chunk],
        else: [head, chunk]

    case Transport.send(state.t, data) do
      :ok when at + n < byte_size(message) ->
        {:ok, %{progress(state, n) | going: :queue.in_r({message, at + n}, rest)}}

      :ok ->
        :erlang.garbage_collect()
        release(%{progress(state, n) | going: rest})

      {:error, reason} ->
        {:error, reason, state}
    end
  end

  # What waited for a message to be done, in order, until one has to
  # wait again. Not batched: a batch would take from the mailbox what
  # came after what is still held.
  defp release(state) do
    case :queue.out(state.held) do
      {:empty, _} ->
        {:ok, state}

      {{:value, item}, rest} ->
        if waits?(item, state) do
          {:ok, state}
        else
          with {:ok, state} <- take(item, %{state | held: rest}, false), do: release(state)
        end
    end
  end

  defp waits?({:parts, _, _, _}, state), do: :queue.len(state.going) >= Core.most_in_parts()
  defp waits?(_item, _state), do: false

  # Said as it goes, so what the outbox counts drains while a big frame
  # is still being written.
  defp progress(state, n) do
    state = %{state | done: state.done + n}
    if state.done >= @report_bytes, do: report(state), else: state
  end

  defp report(%{done: 0} = state), do: state

  defp report(state) do
    send(state.owner, {:written, self(), state.done})
    %{state | done: 0}
  end
end
