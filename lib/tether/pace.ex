defmodule Tether.Pace do
  @moduledoc false
  # How far bulk bytes (a stream's, and those of a message in parts) may
  # run ahead of what has reached the other side, as data: no process, no
  # clock. `Tether.Peer.Writer` does what these functions say.
  #
  # What is written cannot be overtaken: it waits in the socket's buffer,
  # the network's and the other side's, and a message written after it
  # waits behind it. Those buffers hold megabytes, seconds of a slow link.
  # So a piece of bulk is written only while `sent - landed`, the bulk
  # that left and is not yet known to have arrived, is under `limit`; the
  # rest waits in the writer, where a message goes ahead of it. A piece is
  # at most a quarter of the limit, so never more than the limit and a
  # quarter is ahead of a message.
  #
  # What has landed is known from a ping written after it: frames keep
  # their order, so its pong says all before it was read. Each answer says
  # how fast the link moves: what has landed since the last one had when
  # this one was asked for, over the time since then. `limit` is what the
  # link moves in `least` milliseconds and @queue_ms more (or half of
  # `least`, if that is more): `least`, the quickest answer seen, stands
  # for the round trip of a link with no queue. So a long link is kept
  # full, and about @queue_ms of bulk waits in the buffers of any.
  #
  # An answer can be late for reasons that are not the link's (a machine
  # that is busy), so the speed is the best of the answers of the last
  # @epoch_ms to twice that: one late answer changes nothing, and a link
  # that has slowed is believed within seconds. `limit` at most doubles at
  # an answer, and is never less than @floor.
  #
  # An answer when no more than the floor lets out (@quiet) was on its way
  # is the link's own time, whatever it was before: `least` is set to it,
  # up or down, so a route that has become longer is learned (at the
  # floor, soon reached).

  @floor 16_384
  @quiet @floor + div(@floor, 4)
  @queue_ms 100
  @epoch_ms 2_000
  # The most bulk in one frame.
  @most 65_536

  @typedoc """
  `sent`: bulk bytes written on this connection; `landed`: those known to
  have arrived; `limit`: how many may be between the two; `least`: the
  quickest answer, in milliseconds (nil before the first); `best` and
  `before`: the best speed, in bytes a second, since `since`, and in the
  epoch before; `from`: when what is on its way began to be all there is
  to land (the last answer, or the first write after all had landed).
  """
  @type t :: %{
          sent: non_neg_integer(),
          landed: non_neg_integer(),
          limit: pos_integer(),
          least: pos_integer() | nil,
          best: non_neg_integer(),
          before: non_neg_integer(),
          since: integer(),
          from: integer()
        }

  @typedoc """
  What an answer is asked for with: `sent` by then, how much of it was
  on its way, since when (`from`), and when the last of it was written.
  """
  @type mark :: {non_neg_integer(), non_neg_integer(), integer(), integer()}

  @doc "Nothing written yet, at `now` (monotonic milliseconds)."
  @spec new(integer()) :: t()
  def new(now),
    do: %{
      sent: 0,
      landed: 0,
      limit: @floor,
      least: nil,
      best: 0,
      before: 0,
      since: now,
      from: now
    }

  @doc "Bulk bytes written and not known to have arrived."
  @spec ahead(t()) :: non_neg_integer()
  def ahead(%{sent: sent, landed: landed}), do: sent - landed

  @doc "How much bulk goes in one frame: a quarter of the limit, up to 64 KB."
  @spec piece(t()) :: pos_integer()
  def piece(%{limit: limit}), do: min(@most, div(limit, 4))

  @doc "Whether a piece of bulk may be written now."
  @spec room?(t()) :: boolean()
  def room?(%{limit: limit} = pace), do: ahead(pace) < limit

  @doc "`bytes` more of bulk were written, from `at`."
  @spec wrote(t(), non_neg_integer(), integer()) :: t()
  def wrote(%{sent: sent, landed: landed, from: from} = pace, bytes, at)
      when is_integer(bytes) and bytes >= 0 and is_integer(at),
      do: %{pace | sent: sent + bytes, from: if(sent == landed, do: at, else: from)}

  @doc "What to ask an answer with now, the last bulk written having been from `at`."
  @spec mark(t(), integer()) :: mark()
  def mark(%{sent: sent, from: from} = pace, at), do: {sent, ahead(pace), from, at}

  @doc "When the last of the bulk `mark` covers was written."
  @spec asked_at(mark()) :: integer()
  def asked_at({_sent, _ahead, _from, at}), do: at

  @doc "The answer asked for with `mark` came at `now`: all bulk sent by then has arrived."
  @spec landed(t(), mark(), integer()) :: t()
  def landed(
        %{sent: written, landed: landed, limit: limit, least: least} = pace,
        {sent, ahead, from, at},
        now
      )
      when is_integer(sent) and sent >= landed and sent <= written and
             is_integer(ahead) and ahead >= 0 and is_integer(from) and is_integer(at) and
             is_integer(now) do
    ms = max(now - at, 1)
    least = if least === nil or ahead <= @quiet, do: ms, else: min(least, ms)
    {best, before, since} = epoch(pace, now)
    best = max(best, div(ahead * 1_000, max(now - from, 1)))
    fits = div(max(best, before) * (least + max(@queue_ms, div(least, 2))), 1_000)
    limit = max(@floor, min(fits, 2 * limit))

    %{
      pace
      | landed: sent,
        limit: limit,
        least: least,
        best: best,
        before: before,
        since: since,
        from: now
    }
  end

  defp epoch(%{best: best, before: before, since: since}, now) do
    cond do
      now - since < @epoch_ms -> {best, before, since}
      now - since < 2 * @epoch_ms -> {0, best, now}
      true -> {0, 0, now}
    end
  end
end
