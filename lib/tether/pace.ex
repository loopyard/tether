defmodule Tether.Pace do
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
  # their order, so its pong says all before it was read. `limit` is what
  # the link moves in `least` milliseconds, its round trip, and @queue_ms
  # more (or `least` again, if that is more: bulk goes in bursts, each let
  # out by the answers to the last, and with less than two round trips'
  # worth a long link stands idle between them), and never less than
  # @floor.
  #
  # The round trip can't be told from an answer that had bulk ahead of it:
  # on a link kept full its time is the bulk's own, whatever the limit. So
  # now and then (@probe_ms) nothing more is written until all has landed,
  # and a ping goes on its own (`probe`). The first goes before any bulk
  # does, which waits for its answer: sent at once, on a connection whose
  # two sides both begin with bulk, it would be ahead of the other's
  # answer, and a long link could not be told from a slow one. The next
  # @first come soon, as any one answer may be late.
  #
  # One answer sooner than `least` is believed at once. One later is not:
  # it may be late for a reason of its own, so only @probes of them
  # running, about @again_ms apart, make `least` longer, and then by the
  # soonest of them. A route that has become longer is learned that way.
  # If the other side is sending bulk too, its answer waited behind that:
  # what a side that keeps to these rules can have ahead is taken off
  # first (`behind/3`), or each side would take the other's bulk for a
  # longer link, and send the more.
  #
  # How fast the link moves is what landed between two answers over the
  # time between them, or between the writes they answer if that was
  # longer: answers held up and let go together say nothing of the link.
  # For the same reason an answer counts from when it was due, if it came
  # later than that.
  # The best of the last @epoch_ms to twice that counts. Only answers for
  # which the limit was all but used up start another epoch, so a pause in
  # what there is to send forgets nothing; and the speed of the last epoch
  # is kept while any such answer came as soon as the limit means it to,
  # for then what is ahead holds no message up.

  @floor 16_384
  @queue_ms 100
  @epoch_ms 2_000
  @probe_ms 10_000
  @again_ms 500
  @probes 16
  @first 5
  # The most bulk in one frame.
  @most 65_536
  # Fewer bytes than this coming in while an answer is waited for are not
  # bulk; and the most a side at its floor has ahead.
  @quiet 4_096
  @theirs 20_480

  @typedoc """
  `sent`: bulk bytes written on this connection; `landed`: those known to
  have arrived; `limit`: how many may be between the two; `probe`: bulk
  waits for all of it to land and a ping to go alone; `from`: when what is
  on its way began to be all there is to land, and when what landed then
  was written; `link`: what is known of the link.
  """
  @type t :: %{
          sent: non_neg_integer(),
          landed: non_neg_integer(),
          limit: pos_integer(),
          probe: boolean(),
          from: {integer(), integer()},
          link: link()
        }

  @typedoc """
  `least`: its round trip, in milliseconds (nil before the first answer);
  `due`: when to measure it again; `first`: how many more of the first
  measurements are to come soon after one another; `later` and `lowest`: how many probes
  running came later than it, and the soonest of those; `best` and
  `before`: the best speed, in bytes a second, since `since`, and in the
  epoch before; `soonest`: the soonest answer to come in this epoch with
  the limit used up (nil: none).
  """
  @type link :: %{
          least: pos_integer() | nil,
          due: integer(),
          first: non_neg_integer(),
          later: non_neg_integer(),
          lowest: pos_integer() | nil,
          best: non_neg_integer(),
          before: non_neg_integer(),
          since: integer(),
          soonest: pos_integer() | nil
        }

  @typedoc """
  What a ping was written with: `sent` by then, how much of it was on its
  way, `from`, when it was written, and whether that was all but the limit.
  """
  @type mark ::
          {non_neg_integer(), non_neg_integer(), {integer(), integer()}, integer(), boolean()}

  @doc "Nothing written yet, at `now` (monotonic milliseconds)."
  @spec new(integer()) :: t()
  def new(now),
    do: %{
      sent: 0,
      landed: 0,
      limit: @floor,
      probe: true,
      from: {now, now},
      link: %{
        least: nil,
        due: now,
        first: @first,
        later: 0,
        lowest: nil,
        best: 0,
        before: 0,
        since: now,
        soonest: nil
      }
    }

  @doc "Bulk bytes written and not known to have arrived."
  @spec ahead(t()) :: non_neg_integer()
  def ahead(%{sent: sent, landed: landed}), do: sent - landed

  @doc "How much bulk goes in one frame: an eighth of the limit, up to 64 KB."
  @spec piece(t()) :: pos_integer()
  def piece(%{limit: limit}), do: min(@most, div(limit, 8))

  @doc "Whether a piece of bulk may be written now."
  @spec room?(t()) :: boolean()
  def room?(%{probe: true}), do: false
  def room?(%{limit: limit} = pace), do: ahead(pace) + piece(pace) <= limit

  @doc "`bytes` more of bulk were written, from `at`."
  @spec wrote(t(), non_neg_integer(), integer()) :: t()
  def wrote(%{sent: sent, landed: landed, from: from} = pace, bytes, at)
      when is_integer(bytes) and bytes >= 0 and is_integer(at),
      do: %{pace | sent: sent + bytes, from: if(sent == landed, do: {at, at}, else: from)}

  @doc """
  Whether a ping is wanted now, the last having been written when `marked`
  bytes were sent, `waiting?` for an answer or not: after each eighth of
  the limit, and, with no answer to come, when bulk waits for one (`more?`
  says there is some) or there is no more of it, so that all of it is
  known to land.
  """
  @spec ask?(t(), non_neg_integer(), boolean(), boolean()) :: boolean()
  def ask?(%{sent: sent, limit: limit} = pace, marked, waiting?, more?) do
    cond do
      sent > marked and 8 * (sent - marked) >= limit -> true
      waiting? -> false
      sent > marked -> not more? or not room?(pace)
      true -> more? and pace.probe
    end
  end

  @doc "A ping was written, from `at`: what its answer is to be taken with."
  @spec mark(t(), integer()) :: {mark(), t()}
  def mark(%{sent: sent, from: from, limit: limit} = pace, at) do
    ahead = ahead(pace)
    mark = {sent, ahead, from, at, 4 * ahead >= 3 * limit}
    {mark, if(ahead == 0 and pace.link.least != nil, do: %{pace | probe: false}, else: pace)}
  end

  @doc """
  The answer to the ping of `mark` came at `now`: all bulk sent by then
  has arrived. `heard` is how many bytes the other side sent meanwhile.
  """
  @spec landed(t(), mark(), integer(), non_neg_integer()) :: t()
  def landed(pace, {sent, ahead, {from, gone}, at, full?}, now, heard) do
    ms = max(now - at, 1)
    link = trip(pace.link, ahead == 0, ms, now, heard)
    link = if full?, do: epoch(link, ms, now), else: link
    speed = div(ahead * 1_000, max(max(now - from, at - gone), 1))
    link = %{link | best: max(link.best, speed)}
    best = max(link.best, link.before)
    fits = div(best * (link.least + queue(link.least)), 1_000)
    probe = (pace.probe and pace.link.least != nil) or now >= link.due
    expected = at + max(link.least, div(ahead * 1_000, best + 1))
    settle(%{pace | link: link, probe: probe}, sent, fits, {min(now, expected), at})
  end

  @doc """
  All sent up to `sent` has landed, and the link was found to move `fits`
  bytes in the time it is given: the limit becomes that, but at most
  doubles, and is never under the floor.
  """
  @spec settle(t(), non_neg_integer(), integer(), {integer(), integer()}) :: t()
  def settle(%{sent: written, landed: landed, limit: limit} = pace, sent, fits, from)
      when is_integer(sent) and sent >= landed and sent <= written and is_integer(fits),
      do: %{pace | landed: sent, limit: max(@floor, min(fits, 2 * limit)), from: from}

  # How long bulk may wait in the link's buffers.
  defp queue(least), do: max(@queue_ms, least)

  # An answer that took `ms`; `alone?` if nothing was ahead of its ping.
  defp trip(%{least: nil} = link, alone?, ms, now, heard) do
    ms = if alone?, do: max(ms - behind(heard, ms, 1), 1), else: ms
    known(link, ms, now)
  end

  defp trip(%{least: least} = link, false, ms, _now, _heard), do: %{link | least: min(least, ms)}

  defp trip(%{least: least, later: later, lowest: lowest} = link, true, ms, now, heard) do
    own = max(ms - behind(heard, ms, least), least)

    cond do
      ms <= least ->
        known(link, ms, now)

      own == least ->
        known(link, least, now)

      later + 1 < @probes ->
        %{link | later: later + 1, lowest: min(lowest, own), due: again(link, now)}

      true ->
        known(link, min(lowest, own), now)
    end
  end

  # The first few answers are checked soon: any of them may have been late.
  defp known(%{first: first} = link, least, now) when first > 0 do
    link = %{link | first: first - 1, least: least, later: 0, lowest: nil}
    %{link | due: again(link, now)}
  end

  # Long links are measured less often: each time costs one round trip.
  defp known(link, least, now),
    do: %{link | least: least, later: 0, lowest: nil, due: now + max(@probe_ms, 40 * least)}

  # Not at even times, or what makes answers late at even times too could
  # make each of these late.
  defp again(%{least: least, first: first, later: later}, now),
    do: now + max(@again_ms, 5 * least) + 30 * (first + later)

  # How much of `ms` the answer may have waited behind bulk of the other
  # side's, which sent `heard` bytes in that time: as much as a side that
  # keeps to these rules has ahead.
  defp behind(heard, _ms, _least) when heard < @quiet, do: 0
  defp behind(heard, ms, least), do: max(queue(least), div(@theirs * ms, heard))

  defp epoch(%{since: since, soonest: soonest} = link, ms, now) do
    soonest = min(soonest, ms)

    if now - since < @epoch_ms do
      %{link | soonest: soonest}
    else
      kept = if soonest <= link.least + queue(link.least), do: link.before, else: 0
      %{link | best: 0, before: max(link.best, kept), since: now, soonest: nil}
    end
  end
end
