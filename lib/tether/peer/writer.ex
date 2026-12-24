defmodule Tether.Peer.Writer do
  @moduledoc false
  # A connection's writer: frames, in the order handed over, to the
  # socket, so the peer never waits on a write and keeps reading
  # (`Tether.Outbox` counts what it holds).
  #
  # A message in parts (`Tether.Peer.Core`: a call's, a cast's or a
  # reply longer than 65,536 bytes) is handed over as the frame that says
  # it is coming and the message. The frame goes in its turn, and the
  # message after it as `{:part, bytes}` frames of at most 64 KB, one part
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
  # messages in parts and the streams take turns too. So no stream waits
  # for another to be done, nor for a big message.
  #
  # What is written can't be overtaken any more: it waits in the socket's
  # buffer and the network's, megabytes of it on a slow link, and a
  # message written after it waits behind it. So parts and streams' bytes
  # (bulk) are written only while `Tether.Pace` says there is room: until
  # then they stay here, where a message handed over goes ahead of them.
  # To learn what has arrived, it asks the peer for a ping (`{:mark,
  # self()}`) after bulk it wrote, is handed it next after `marked/1`, so
  # it knows what went before it, and is told of the pong (`landed/2`).
  # Pacing never ends a connection: with no pong for `send_timeout:` bulk
  # goes unpaced until one comes, and it is the socket that says whether
  # the other end still takes any.
  # Bulk is not paced once a flush is asked for (the connection is
  # ending, and the peer reads no pong), nor are parts while anything is
  # held for a message to be done: the ping would be held too.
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

  alias Tether.Pace
  alias Tether.Peer.Core
  alias Tether.Transport
  alias Tether.Transport.Frames

  # How much of a frame goes in one write.
  @slice 65_536
  # How often it says how far it has got while it has more to write.
  @report_bytes 65_536
  # Frames written together, and how big each may be to join.
  @small 16_384
  @batch_frames 64

  @type args :: {Transport.t(), pid(), boolean(), pos_integer(), timeout()}

  @doc false
  # `t`, whose peer it is, whether `t` streams, `send_timeout:` and
  # `hibernate_after:`.
  @spec child_spec(args()) :: Supervisor.child_spec()
  def child_spec({_t, _owner, _stream?, _send_timeout, _hibernate_after} = args) do
    %{
      id: {__MODULE__, make_ref()},
      start: {__MODULE__, :start_link, [args]},
      restart: :temporary,
      shutdown: :brutal_kill
    }
  end

  @doc false
  @spec start_link(args()) :: GenServer.on_start()
  def start_link({t, owner, stream?, send_timeout, hibernate_after}) do
    GenServer.start_link(__MODULE__, {t, owner, stream?, send_timeout},
      hibernate_after: hibernate_after
    )
  end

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
  Hand it a frame of stream `id` (`size` bytes), to go in the stream's
  lane after the frames of it handed over before. A frame of its bytes
  comes as `[head, bytes]` (`Tether.Peer.Core.bytes_head/2`), and goes in
  more than one if it is more than a piece (`Tether.Pace.piece/1`).
  """
  @spec stream(pid(), pos_integer(), iodata(), non_neg_integer()) :: :ok
  def stream(writer, id, data, size), do: GenServer.cast(writer, {:stream, id, data, size})

  @doc "The next frame handed over is the ping it asked for (`{:mark, writer}`)."
  @spec marked(pid()) :: :ok
  def marked(writer), do: GenServer.cast(writer, :marked)

  @doc "The oldest such ping has been answered, `heard` bytes having come since it went."
  @spec landed(pid(), non_neg_integer()) :: :ok
  def landed(writer, heard), do: GenServer.cast(writer, {:landed, heard})

  @doc "Ask it to say `{:flushed, writer, ref}` once all handed to it so far is written."
  @spec flush(pid(), reference()) :: :ok
  def flush(writer, ref), do: GenServer.cast(writer, {:flush, ref})

  @doc "The frame a part of a message goes in: `{:part, bytes}`, as ETF, `bytes` after it."
  @spec part_head(non_neg_integer()) :: binary()
  def part_head(n), do: <<131, 104, 2, 119, 4, "part", 109, n::32>>

  @impl true
  def init({t, owner, stream?, send_timeout}) do
    {:ok,
     %{
       t: t,
       owner: owner,
       stream?: stream?,
       send_timeout: send_timeout,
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
       # How far bulk may run ahead; the pings written and not yet
       # answered, oldest first; the bulk written up to the last; whether
       # one is asked for and not yet written, and is the next frame.
       pace: Pace.new(now()),
       marks: :queue.new(),
       marked: 0,
       asked?: false,
       ping_next?: false,
       # Since when an answer is waited for with none having come, and
       # whether that has been too long: bulk is then not paced.
       since: now(),
       loose?: false,
       flushes: [],
       # What it is doing, for a test to see: :writing, :waiting (for an
       # answer, with bulk it has no room for) or :idle.
       doing: :idle
     }}
  end

  @impl true
  # Taken at once, whatever is held: it is no frame, and has no turn.
  def handle_cast({:landed, _heard} = item, state), do: next(take(item, state, true))

  def handle_cast(item, state) do
    if :queue.is_empty(state.held),
      do: item |> take(state, true) |> next(),
      else: next({:ok, %{state | held: :queue.in(item, state.held)}})
  end

  # Nothing else waits: a part, if a message is under way; else it says
  # how far it has got.
  @impl true
  def handle_info(:timeout, state) do
    cond do
      may_slice?(state) -> state |> slice() |> next()
      busy?(state) -> waits(state)
      true -> {:noreply, %{idle(state) | doing: :idle}}
    end
  end

  # No room for more bulk, until a pong says some has arrived. Not for
  # ever: an answer can be a long time coming on a link that is moving (a
  # slow one, or behind bulk of the other side's), so after `send_timeout:`
  # with none the socket is given the rest, and closes if that isn't taken
  # in its time either.
  defp waits(state) do
    case state.since + state.send_timeout - now() do
      left when left > 0 -> {:noreply, %{report(state) | doing: :waiting}, left}
      _over -> next({:ok, %{state | loose?: true}})
    end
  end

  # After each thing handed over, a part of the message under way, so
  # frames that keep coming don't hold it up either; then whatever waits
  # in the mailbox (the timeout of 0). With no room for more bulk, it
  # waits to be handed something or told of a pong.
  defp next({:ok, state}) do
    state = ask(%{state | doing: :writing})

    cond do
      may_slice?(state) ->
        case slice(state) do
          {:ok, state} -> {:noreply, ask(state), 0}
          error -> next(error)
        end

      busy?(state) or state.flushes == [] ->
        {:noreply, state, 0}

      true ->
        {:noreply, idle(state), 0}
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

  # The ping asked for, on its own: all bulk written so far is before it.
  defp take({:write, bytes, _deadline}, %{ping_next?: true} = state, _batch?) do
    {mark, pace} = Pace.mark(state.pace, now())

    write_frame(
      %{
        state
        | pace: pace,
          marks: :queue.in(mark, state.marks),
          marked: pace.sent,
          asked?: false,
          ping_next?: false
      },
      bytes
    )
  end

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

  # An end or a reset with nothing of its stream left before it: no bulk,
  # so it waits for no answer. (Bytes come with their head apart.)
  defp take({:stream, id, data, _size}, state, _batch?)
       when is_binary(data) and not is_map_key(state.lanes, id),
       do: write_frame(state, data)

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

  defp take(:marked, state, _batch?), do: {:ok, %{state | ping_next?: true}}

  defp take({:landed, heard}, state, _batch?) do
    {{:value, mark}, marks} = :queue.out(state.marks)
    now = now()
    pace = Pace.landed(state.pace, mark, now, heard)
    {:ok, %{state | pace: pace, marks: marks, since: now, loose?: false}}
  end

  # Answered once nothing handed over before it is left to write.
  defp take({:flush, ref}, state, _batch?) do
    if busy?(state),
      do: {:ok, %{state | flushes: [ref | state.flushes]}},
      else: {:ok, idle(%{state | flushes: [ref | state.flushes]})}
  end

  # Whether a message in parts or a stream has more to write.
  defp busy?(state), do: not (:queue.is_empty(state.going) and :queue.is_empty(state.turns))

  defp may_slice?(state), do: busy?(state) and (Pace.room?(state.pace) or unpaced?(state))

  defp unpaced?(state),
    do: state.loose? or state.flushes != [] or not :queue.is_empty(state.held)

  # A ping is asked for when `Tether.Pace` wants one, and never two at
  # once. So whenever bulk waits, one is on its way or asked for.
  defp ask(%{asked?: true} = state), do: state

  defp ask(state) do
    waiting? = not :queue.is_empty(state.marks)

    if Pace.ask?(state.pace, state.marked, waiting?, busy?(state)) do
      send(state.owner, {:mark, self()})
      %{state | asked?: true, since: if(waiting?, do: state.since, else: now())}
    else
      state
    end
  end

  defp now, do: System.monotonic_time(:millisecond)

  defp late?(nil), do: false
  defp late?(deadline), do: now() >= deadline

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
  # stream's next frame, each in turn when both have some. While something
  # is held for a message to be done, only that message goes unpaced.
  defp slice(state) do
    cond do
      :queue.is_empty(state.turns) -> part(state)
      :queue.is_empty(state.going) -> lane(state)
      not Pace.room?(state.pace) and state.flushes == [] and not state.loose? -> part(state)
      state.streams_next -> lane(%{state | streams_next: false})
      true -> part(%{state | streams_next: true})
    end
  end

  # The next frame of the stream whose turn it is, or a piece of it; it
  # goes to the back of the turns if it has more.
  defp lane(state) do
    {{:value, id}, turns} = :queue.out(state.turns)
    {{:value, {data, size}}, rest} = :queue.out(Map.fetch!(state.lanes, id))
    {data, wrote, size, rest} = piece(id, data, size, rest, Pace.piece(state.pace))
    out = if state.stream?, do: [Frames.header(wrote), data], else: data
    at = now()

    case Transport.send(state.t, out) do
      :ok ->
        state = state |> progress(size) |> bulk(size, at)

        if :queue.is_empty(rest),
          do: {:ok, %{state | lanes: Map.delete(state.lanes, id), turns: turns}},
          else: {:ok, %{state | lanes: %{state.lanes | id => rest}, turns: :queue.in(id, turns)}}

      {:error, reason} ->
        {:error, reason, state}
    end
  end

  # What of a stream's frame goes now: `{frame, its bytes, how many of
  # those handed over it is, what is left in the lane}`. The head of each
  # piece but the last was not handed over, and is not counted.
  defp piece(id, [_head, bytes], size, rest, most) when byte_size(bytes) > most do
    <<now::binary-size(^most), more::binary>> = bytes
    head = Core.bytes_head(id, most)
    rest = :queue.in_r({[Core.bytes_head(id, byte_size(more)), more], size - most}, rest)
    {[head, now], byte_size(head) + most, most, rest}
  end

  defp piece(_id, data, size, rest, _most), do: {data, IO.iodata_length(data), size, rest}

  # The next part of the oldest message under way. When it is the last,
  # what it held goes now, and what waited for it is taken, in order.
  defp part(state) do
    {{:value, {message, at}}, rest} = :queue.out(state.going)
    n = min(byte_size(message) - at, Pace.piece(state.pace))
    head = part_head(n)
    chunk = binary_part(message, at, n)
    started = now()

    data =
      if state.stream?,
        do: [Frames.header(byte_size(head) + n), head, chunk],
        else: [head, chunk]

    case Transport.send(state.t, data) do
      :ok when at + n < byte_size(message) ->
        {:ok,
         bulk(
           %{progress(state, n) | going: :queue.in_r({message, at + n}, rest)},
           n,
           started
         )}

      :ok ->
        :erlang.garbage_collect()
        release(bulk(%{progress(state, n) | going: rest}, n, started))

      {:error, reason} ->
        {:error, reason, state}
    end
  end

  # `n` bytes of bulk were written, from `at`.
  defp bulk(state, n, at), do: %{state | pace: Pace.wrote(state.pace, n, at)}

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
