defmodule Tether.Streams do
  @moduledoc false
  # The streams of one connection (`Tether.Stream`), as data: which are
  # open, what each may send and must take, and what the bytes that come
  # for each are held to. Pure: `Tether.Peer.Core` asks, and does what is
  # to be done about the answer.
  #
  # Ids are the opener's. A client numbers its streams 1, 3, 5, ..., a
  # server 2, 4, 6, ..., each bigger than the last, up to @max_id, never
  # used twice on a connection. So an id says, with no table of the
  # streams that ended, whether a stream is open, over (opened once,
  # gone now), or was never opened: a frame for one that is over is on
  # its way from before the other side heard it ended, and is dropped;
  # one for an id never opened is a broken or hostile peer.
  #
  # Each side holds no more of a stream unread than the window it said
  # (`room`: what the other side may still send it), and says when it has
  # read half of it (`credit/1`); it sends no more than the other side
  # said it would hold (`credit`).
  #
  # A stream has its place, one of `limit`, for as long as it is open, and
  # after that for as long as this side's handler of it still runs
  # (`left`). So the other side never has more handlers running here than
  # it may have streams open, however it ends them.

  @max_id 0x7FFFFFFF
  @max_window 0x7FFFFFFF
  # Reasons that crossed for streams that ended, so a later call on one
  # is told why: at most as many as streams may be open.
  @kept_reasons 32
  # How long a handler has to return once its stream was reset.
  @handler_ms 5_000

  @typedoc "A stream's id on its connection."
  @type id :: pos_integer()

  @type stream :: map()
  @type t :: map()

  @typedoc "A handler of the other side's stream: its connection's number, and the id."
  @type handler :: {pos_integer(), id()}

  @doc "The largest id, and the largest window or credit, that may be said."
  @spec max_id() :: pos_integer()
  def max_id, do: @max_id

  @spec max_window() :: pos_integer()
  def max_window, do: @max_window

  @doc """
  How long, in milliseconds, a handler may go on once its stream was
  reset, by either side, before it is stopped: long enough to notice and
  tidy up, and not so long that a stuck one keeps its place from the
  other side's next stream.
  """
  @spec handler_ms() :: pos_integer()
  def handler_ms, do: @handler_ms

  @doc """
  No streams yet, on a connection where this side is `role`, holds at most
  `limit` streams, and takes `window` bytes of each unread.
  """
  @spec new(:client | :server, pos_integer(), pos_integer()) :: t()
  def new(role, limit, window) do
    %{
      role: role,
      limit: limit,
      window: window,
      # This side's next id, and the largest of the other side's so far.
      next: if(role == :client, do: 1, else: 2),
      theirs: 0,
      open: %{},
      # The handlers still running of streams that are over, and whether
      # each was reset (and so is stopped in time).
      left: %{},
      # How long such a one has.
      handler_ms: @handler_ms,
      # Why streams that ended badly did, for whoever asks after.
      why: %{},
      said: :queue.new()
    }
  end

  @doc """
  The same side on its next connection: no streams, but the handlers that
  are still running from the last.
  """
  @spec again(t()) :: t()
  def again(t),
    do: %{new(t.role, t.limit, t.window) | left: t.left, handler_ms: t.handler_ms}

  # Whether every place is taken.
  defp full?(t), do: map_size(t.open) + map_size(t.left) >= t.limit

  @doc "How many places are held by streams that are over, their handlers still running."
  @spec ending(t()) :: non_neg_integer()
  def ending(t), do: map_size(t.left)

  @doc "How many streams are open."
  @spec size(t()) :: non_neg_integer()
  def size(t), do: map_size(t.open)

  @doc "Bytes held for all of them that no one has read."
  @spec unread(t()) :: non_neg_integer()
  def unread(t), do: Enum.sum(for {_id, s} <- t.open, do: s.unread_bytes)

  @doc "How many of them have a reader waiting."
  @spec waiting(t()) :: non_neg_integer()
  def waiting(t), do: Enum.count(t.open, fn {_id, s} -> s.reader != nil end)

  @doc "The streams open, by id."
  @spec all(t()) :: [{id(), stream()}]
  def all(t), do: :lists.sort(:maps.to_list(t.open))

  @doc """
  An id for a stream this side opens: `{:ok, id, t}`, or `{:error,
  :busy}` with every place taken (or every id used).
  """
  @spec next(t()) :: {:ok, id(), t()} | {:error, :busy}
  def next(t) do
    if full?(t) or t.next > @max_id,
      do: {:error, :busy},
      else: {:ok, t.next, %{t | next: t.next + 2}}
  end

  @doc """
  The other side opens `id`, saying `window`: `{:ok, t}` to decide on it,
  `{:busy, t}` (its id is used up, and it is refused) with every place
  taken, or `{:error, :not_an_envelope}` for an id that is not the other side's
  next or a window that can't be.
  """
  @spec theirs(t(), term(), term()) :: {:ok | :busy, t()} | {:error, :not_an_envelope}
  def theirs(t, id, window) do
    cond do
      not (is_integer(id) and id > t.theirs and id <= @max_id and not ours?(t, id)) ->
        {:error, :not_an_envelope}

      not (is_integer(window) and window >= 1 and window <= @max_window) ->
        {:error, :not_an_envelope}

      full?(t) ->
        {:busy, %{t | theirs: id}}

      true ->
        {:ok, %{t | theirs: id}}
    end
  end

  @doc """
  What `id` is here: `{:open, stream}`, `:over` (it was open once), or
  `:never`.
  """
  @spec which(t(), term()) :: {:open, stream()} | :over | :never
  def which(t, id) when is_integer(id) and id > 0 do
    case t.open do
      %{^id => stream} ->
        {:open, stream}

      _ ->
        cond do
          ours?(t, id) and id < t.next -> :over
          not ours?(t, id) and id <= t.theirs -> :over
          true -> :never
        end
    end
  end

  def which(_t, _id), do: :never

  defp ours?(t, id), do: rem(id, 2) == if(t.role == :client, do: 1, else: 0)

  @doc "Why a stream that is not open ended, as this side's calls on it are told."
  @spec why(t(), id()) :: term()
  def why(t, id), do: Map.get(t.why, id, :closed)

  @doc "`id` is open, as `stream`."
  @spec put(t(), id(), stream()) :: t()
  def put(t, id, stream), do: %{t | open: Map.put(t.open, id, stream)}

  @doc """
  `id` has ended; calls on it from now on are told `why` (`:closed` is
  said of any whose reason is not kept). Its place is free, unless its
  handler still runs.
  """
  @spec delete(t(), id(), term()) :: t()
  def delete(t, id, why) do
    left =
      case t.open do
        %{^id => %{handler: handler, reset?: reset?}} when handler != nil ->
          Map.put(t.left, handler, reset?)

        _ ->
          t.left
      end

    deleted(%{t | left: left}, id, why)
  end

  defp deleted(t, id, :closed), do: %{t | open: Map.delete(t.open, id)}

  defp deleted(t, id, why) do
    said = :queue.in(id, t.said)

    {said, kept} =
      if :queue.len(said) > @kept_reasons do
        {{:value, old}, said} = :queue.out(said)
        {said, Map.delete(t.why, old)}
      else
        {said, t.why}
      end

    %{t | open: Map.delete(t.open, id), why: Map.put(kept, id, why), said: said}
  end

  @doc """
  `handler` has ended: a stream of it that is over gives back its place,
  and one that is open is no longer its.
  """
  @spec handler_ended(t(), handler()) :: t()
  def handler_ended(t, {_conn, id} = handler) do
    open =
      case t.open do
        %{^id => %{handler: ^handler} = stream} -> Map.put(t.open, id, %{stream | handler: nil})
        open -> open
      end

    %{t | open: open, left: Map.delete(t.left, handler)}
  end

  @doc "The handlers still running of streams that were reset, in order."
  @spec stopping(t()) :: [handler()]
  def stopping(t), do: :lists.sort(for {handler, true} <- t.left, do: handler)

  @doc """
  A stream: opened by this side (`:opening`, until the other side
  accepts) or by the other (`:deciding`, until this side's handler
  does). `window` is this side's; `credit` what the other side said it
  holds (0 until it has said).
  """
  @spec stream(:opening | :deciding, term(), pos_integer(), non_neg_integer(), integer()) ::
          stream()
  def stream(phase, open, window, credit, now) do
    %{
      phase: phase,
      side: if(phase == :opening, do: :opened, else: :accepted),
      open: open,
      # What it was opened with, as its bytes, if they are kept (set by
      # whoever made it; nil if not).
      opened_with: nil,
      at: now,
      owner: nil,
      # This side's handler of it and its process, while that runs, and
      # whether the stream was reset, by either side.
      handler: nil,
      runs: nil,
      reset?: false,
      # Who waits for the other side's answer (:opening).
      opener: nil,
      window: window,
      room: window,
      credit: credit,
      read: 0,
      # One binary, appended to: a frame may carry one byte, and a list
      # of a window of those would be many windows.
      unread: "",
      unread_bytes: 0,
      # The other side's direction: :open, :ended (its end came) or
      # :done (and was read). And its reset, if one came.
      in: :open,
      reset: nil,
      out: :open,
      reader: nil,
      sender: nil,
      # Since when the sender has waited for credit (nil: it has some,
      # or no sender waits).
      starved: nil,
      bytes_in: 0,
      bytes_out: 0
    }
  end

  @doc """
  `n` bytes came for `stream`: `{:ok, stream}` within what it said it
  holds, `{:error, :overloaded}` past it.
  """
  @spec came(stream(), binary()) :: {:ok, stream()} | {:error, :overloaded}
  def came(stream, bytes) do
    n = byte_size(bytes)

    if n > stream.room do
      {:error, :overloaded}
    else
      {:ok,
       %{
         stream
         | room: stream.room - n,
           unread: <<stream.unread::binary, bytes::binary>>,
           unread_bytes: stream.unread_bytes + n,
           bytes_in: stream.bytes_in + n
       }}
    end
  end

  @doc """
  All `stream` holds unread, taken: `{bytes, stream, credit}`, `credit`
  being what to tell the other side it may send again (nil while less
  than half the window has been read since it was last told).
  """
  @spec take(stream()) :: {iodata(), stream(), pos_integer() | nil}
  def take(stream) do
    taken = stream.unread
    read = stream.read + stream.unread_bytes
    stream = %{stream | unread: "", unread_bytes: 0}

    if read >= max(1, div(stream.window, 2)),
      do: {taken, %{stream | read: 0, room: stream.room + read}, read},
      else: {taken, %{stream | read: read}, nil}
  end

  @doc """
  The other side may take `n` more: `{:ok, stream}`, or `{:error,
  :not_an_envelope}` for a credit that is not 1 to @max_window or makes
  what it holds more than that.
  """
  @spec credited(stream(), term()) :: {:ok, stream()} | {:error, :not_an_envelope}
  def credited(stream, n) when is_integer(n) and n >= 1 and n <= @max_window do
    if stream.credit + n > @max_window,
      do: {:error, :not_an_envelope},
      else: {:ok, %{stream | credit: stream.credit + n, starved: nil}}
  end

  def credited(_stream, _n), do: {:error, :not_an_envelope}

  @doc """
  What of `bytes` may go now, at most `most`: `{now, rest, stream}`, the
  credit `now` uses taken. A sender with `rest` to send and no credit
  left waits for credit from `at` (`starved/2`).
  """
  @spec spend(stream(), binary(), non_neg_integer(), integer()) ::
          {binary(), binary(), stream()}
  def spend(stream, bytes, most, at) do
    n = min(min(byte_size(bytes), stream.credit), most)
    <<now::binary-size(^n), rest::binary>> = bytes
    stream = %{stream | credit: stream.credit - n, bytes_out: stream.bytes_out + n}
    {now, rest, if(rest == "", do: %{stream | starved: nil}, else: starved(stream, at))}
  end

  @doc """
  A sender waits on `stream` from `at`: for credit, if it has none (and
  from when it first had none, if it was waiting already).
  """
  @spec starved(stream(), integer()) :: stream()
  def starved(%{credit: 0, starved: nil} = stream, at), do: %{stream | starved: at}
  def starved(%{credit: 0} = stream, _at), do: stream
  def starved(stream, _at), do: %{stream | starved: nil}

  @doc """
  What `Tether.streams/1` says of the open stream `id` at `now`.
  """
  @spec describe(id(), stream(), integer()) :: map()
  def describe(id, stream, now) do
    %{
      id: id,
      name: stream.open,
      open: stream.opened_with,
      side: stream.side,
      open_ms: now - stream.at,
      bytes_in: stream.bytes_in,
      bytes_out: stream.bytes_out,
      window: stream.window,
      room: stream.room,
      unread: stream.unread_bytes,
      credit: stream.credit,
      credit_wait_ms: if(stream.sender != nil and stream.starved != nil, do: now - stream.starved)
    }
  end
end
