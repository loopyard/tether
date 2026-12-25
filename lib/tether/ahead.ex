defmodule Tether.Ahead do
  @moduledoc false
  # How far bulk bytes (a stream's, and those of a message in parts) may
  # run ahead of what has reached the other side, as data: no process, no
  # clock. `Tether.Peer.Writer` does what these functions say.
  #
  # What is written cannot be overtaken: it waits in the socket's buffer,
  # the network's and the other side's, and a message written after it
  # waits behind it. Those buffers hold megabytes, seconds of a slow link.
  # So a piece of bulk is written only while it leaves `sent - landed`,
  # the bulk that left and is not yet known to have arrived, within
  # `limit`; the rest waits in the writer, where a message goes ahead of
  # it.
  #
  # What has landed is known from a ping written after it: frames keep
  # their order, so its pong says all before it was read. One rule makes
  # the limit: a pong is in time if it comes no later than one with no
  # bulk ahead of its ping would (`alone`), and slack/1 more. From how
  # long the bulk before it took follows how much would have been just in
  # time: a pong in time raises the limit to that, a late one cuts it to
  # that. (Raised too far it isn't: part of the time was the link's length,
  # so what follows is less than the link would take.)
  #
  # `alone` is asked before the first bulk, and again every @again_ms:
  # nothing more is written until all has landed, and a ping goes on its
  # own. Asked while the other side sends bulk, it has that side's queue
  # in it, until it is asked again.

  @floor 16_384
  @again_ms 10_000
  # The most bulk in one frame.
  @most 65_536

  @typedoc """
  `sent`: bulk bytes written on this connection; `landed`: those known to
  have arrived; `limit`: how many may be between the two; `alone`: how
  many milliseconds a ping with no bulk ahead of it took to be answered
  (nil: to be asked); `due`: when to ask that again.
  """
  @type t :: %{
          sent: non_neg_integer(),
          landed: non_neg_integer(),
          limit: pos_integer(),
          alone: pos_integer() | nil,
          due: integer()
        }

  @typedoc "What a ping was written with: `sent` by then, how much of it was on its way, and when."
  @type mark :: {non_neg_integer(), non_neg_integer(), integer()}

  @doc "Nothing written yet."
  @spec new() :: t()
  def new, do: %{sent: 0, landed: 0, limit: @floor, alone: nil, due: 0}

  @doc "Bulk bytes written and not known to have arrived."
  @spec bytes(t()) :: non_neg_integer()
  def bytes(%{sent: sent, landed: landed}), do: sent - landed

  @doc "How much bulk goes in one frame: an eighth of the limit, up to 64 KB."
  @spec piece(t()) :: pos_integer()
  def piece(%{limit: limit}), do: min(@most, div(limit, 8))

  @doc "Whether a piece of bulk may be written now."
  @spec room?(t()) :: boolean()
  def room?(%{alone: nil}), do: false
  def room?(%{limit: limit} = ahead), do: bytes(ahead) + piece(ahead) <= limit

  @doc "`n` bytes more of bulk were written."
  @spec wrote(t(), non_neg_integer()) :: t()
  def wrote(%{sent: sent} = ahead, n) when is_integer(n) and n >= 0,
    do: %{ahead | sent: sent + n}

  @doc """
  Whether a ping is wanted now, the last having been written when `marked`
  bytes were sent, `waiting?` for an answer or not: after each eighth of
  the limit, and, with no answer to come, when bulk waits for one (`more?`
  says there is some) or there is no more of it, so that all of it is
  known to land.
  """
  @spec ask?(t(), non_neg_integer(), boolean(), boolean()) :: boolean()
  def ask?(%{sent: sent, limit: limit} = ahead, marked, waiting?, more?) do
    cond do
      sent > marked and 8 * (sent - marked) >= limit -> true
      waiting? -> false
      sent > marked -> not more? or not room?(ahead)
      true -> more? and ahead.alone == nil
    end
  end

  @doc "A ping was written `at` (monotonic milliseconds): what its answer is to be taken with."
  @spec mark(t(), integer()) :: mark()
  def mark(%{sent: sent} = ahead, at), do: {sent, bytes(ahead), at}

  @doc "The answer to the ping of `mark` came at `now`: all bulk sent by then has arrived."
  @spec landed(t(), mark(), integer()) :: t()
  def landed(ahead, {sent, 0, at}, now) do
    ms = max(now - at, 1)
    settle(%{ahead | alone: ms, due: now + max(@again_ms, 40 * ms)}, sent, ahead.limit)
  end

  def landed(%{alone: nil} = ahead, {sent, _bytes, _at}, _now),
    do: settle(ahead, sent, ahead.limit)

  def landed(%{alone: alone, limit: limit} = ahead, {sent, bytes, at}, now) do
    ms = max(now - at, 1)
    alone = min(alone, ms)
    in_time = alone + slack(alone)
    fits = div(bytes * in_time, ms)
    limit = if ms <= in_time, do: max(limit, fits), else: min(limit, fits)
    settle(%{ahead | alone: if(now < ahead.due, do: alone)}, sent, limit)
  end

  @doc """
  All sent up to `sent` has landed, and `limit` bytes may be on their way
  from now on, or the floor if that is more.
  """
  @spec settle(t(), non_neg_integer(), integer()) :: t()
  def settle(%{sent: written, landed: landed} = ahead, sent, limit)
      when is_integer(sent) and sent >= landed and sent <= written and is_integer(limit),
      do: %{ahead | landed: sent, limit: max(@floor, limit)}

  # How long bulk may hold a message up, in milliseconds. As long as the
  # link itself takes, so that a long one is kept full, and 100 to 200.
  defp slack(alone), do: alone |> max(100) |> min(200)
end
