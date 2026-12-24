defmodule Tether.PaceTest do
  @moduledoc """
  How far bulk may run ahead of what has arrived (`Tether.Pace`), driven
  against links made of numbers: a speed, a round trip and a queue as deep
  as it needs to be. No socket and no clock.
  """
  use ExUnit.Case, async: true
  use ExUnitProperties

  alias Tether.Pace

  @floor 16_384

  # One side of a link nothing has gone over yet, at time 0. `free`: when
  # all it wrote will have crossed; `pings`: when each will be read there;
  # `pongs`: when each answer will be read here.
  defp side, do: %{pace: Pace.new(0), free: 0, marked: 0, pings: [], pongs: []}

  # The most bulk that may be ahead of a message, as docs/streams.md has
  # it, on a link of `rate` bytes a millisecond and a round trip of `rtt`;
  # and 5% for a speed measured in whole milliseconds.
  defp bound({rate, rtt}), do: max(20_480, 1.05 * rate * (rtt + max(100, rtt)))

  # Two sides, for `ms` milliseconds from `from`, `a` with bulk always
  # waiting and `b` with bulk if `both?`. `late` is how much later than
  # the link's own the answer asked for at a time is. Gives back both, and
  # of `a`: the most that was ahead, the longest its link's queue was, in
  # milliseconds, and bytes landed a millisecond.
  defp run({a, b}, {from, ms}, link, opts \\ []) do
    both? = Keyword.get(opts, :both?, false)
    late = Keyword.get(opts, :late, fn _ -> 0 end)
    start = a.pace.landed

    {a, b, most, queue} =
      Enum.reduce((from + 1)..(from + ms), {a, b, 0, 0}, fn now, {a, b, most, queue} ->
        {a, b} = {answered(a, b, link, now), answered(b, a, link, now)}
        {from_a, from_b} = {crossed(a, link, now), crossed(b, link, now)}
        a = a |> landed(from_b, now) |> fill(link, late, from_b, now)
        b = landed(b, from_a, now)
        b = if both?, do: fill(b, link, late, from_a, now), else: b
        {a, b, max(most, Pace.ahead(a.pace)), max(queue, a.free - now)}
      end)

    {{a, b}, %{ahead: most, queue: queue, speed: (a.pace.landed - start) / ms}}
  end

  # Bytes of bulk that have come out of its link.
  defp crossed(side, {rate, _rtt}, now),
    do: side.pace.sent - round(max(side.free - now, 0) * rate)

  # Pings read at the far end, answered behind the bulk it has written.
  defp answered(side, far, {_rate, rtt}, now) do
    {due, pings} = Enum.split_while(side.pings, fn {at, _} -> at <= now end)
    pongs = for {at, mark} <- due, do: {max(far.free, at) + rtt / 2, mark}
    %{side | pings: pings, pongs: side.pongs ++ pongs}
  end

  # What the other side sent since a ping went, and a frame or so.
  defp landed(side, crossed, now) do
    {due, pongs} = Enum.split_while(side.pongs, fn {at, _} -> at <= now end)

    pace =
      Enum.reduce(due, side.pace, fn {_, {mark, then}}, pace ->
        Pace.landed(pace, mark, now, crossed - then + 20)
      end)

    %{side | pace: pace, pongs: pongs}
  end

  # What the writer does: a ping when one is wanted, and a piece at a time
  # while there is room.
  defp fill(side, {rate, rtt} = link, late, crossed, now) do
    waiting? = side.pings != [] or side.pongs != []

    cond do
      Pace.ask?(side.pace, side.marked, waiting?, true) ->
        read = max(side.free, now) + rtt / 2 + late.(now)
        # Pings keep their order.
        read = Enum.reduce(side.pings, read, fn {at, _}, read -> max(at, read) end)
        {mark, pace} = Pace.mark(side.pace, now)

        side = %{
          side
          | pace: pace,
            marked: pace.sent,
            pings: side.pings ++ [{read, {mark, crossed}}]
        }

        fill(side, link, late, crossed, now)

      Pace.room?(side.pace) ->
        n = Pace.piece(side.pace)
        free = max(side.free, now) + n / rate
        fill(%{side | pace: Pace.wrote(side.pace, n, now), free: free}, link, late, crossed, now)

      true ->
        side
    end
  end

  defp fresh, do: {side(), side()}

  # {bytes a millisecond, round trip}: 10 kB/s to 50 MB/s, 1 to 600 ms.
  @links [
    {10, 40},
    {20, 40},
    {100, 40},
    {100, 1},
    {200, 40},
    {500, 40},
    {1_000, 200},
    {5_000, 600},
    {10_000, 100},
    {50_000, 1}
  ]

  test "no more is ahead of a message than the documented bound, from the first byte on" do
    for {rate, rtt} = link <- @links do
      {_, %{ahead: ahead}} = run(fresh(), {0, 30_000}, link)
      assert ahead <= bound(link), "#{rate} kB/s, #{rtt} ms: #{ahead}, over #{bound(link)}"
    end
  end

  test "any link is kept full, once it has been learned" do
    for {rate, rtt} = link <- @links do
      {sides, _} = run(fresh(), {0, 24_000}, link)
      {_, %{speed: speed}} = run(sides, {24_000, 30_000}, link)
      assert speed > 0.9 * rate, "#{rate} kB/s, #{rtt} ms: only #{speed}"
    end
  end

  test "a link that slows is learned within seconds" do
    {sides, _} = run(fresh(), {0, 5_000}, {1_000, 40})
    {sides, _} = run(sides, {5_000, 8_000}, {100, 40})
    {_, %{ahead: ahead}} = run(sides, {13_000, 10_000}, {100, 40})
    assert ahead <= bound({100, 40})
  end

  test "a link whose round trip becomes longer is kept full again" do
    {sides, _} = run(fresh(), {0, 5_000}, {5_000, 1})
    {sides, _} = run(sides, {5_000, 35_000}, {5_000, 400})
    {_, %{speed: speed}} = run(sides, {40_000, 6_000}, {5_000, 400})
    assert speed > 0.8 * 5_000
  end

  # Four answers in five are up to 300 ms late, at even times or not. The
  # link looks longer until one comes on time, so there is more ahead by
  # as much as docs/streams.md says: 2.5 times the bound in the first
  # seconds, 1.6 times once the link is learned.
  test "answers that are late for a reason of their own hardly lift the bound, nor stop the bulk" do
    even = fn now -> if rem(div(now, 50), 5) == 0, do: 0, else: rem(now * 7, 300) end

    uneven = fn now ->
      n = :erlang.phash2(div(now, 20), 1_500)
      if n < 300, do: 0, else: rem(n, 300)
    end

    for {rate, rtt} = link <- [{100, 40}, {200, 40}, {500, 40}, {1_000, 200}, {5_000, 40}],
        late <- [even, uneven],
        phase <- [0, 37, 370, 1_111] do
      late = &late.(&1 + phase)
      {sides, early} = run(fresh(), {0, 12_000}, link, late: late)
      {_, %{ahead: ahead, speed: speed}} = run(sides, {12_000, 24_000}, link, late: late)
      said = "#{rate} kB/s, #{rtt} ms, #{phase}: "
      assert early.ahead <= 2.5 * bound(link), "#{said}#{early.ahead}, for #{bound(link)}"
      assert ahead <= 1.6 * bound(link), "#{said}#{ahead}, for #{bound(link)}"
      # Those are up to eight round trips late, and it goes on, slower.
      assert speed > 0.1 * rate, "#{said}only #{speed}"
    end
  end

  test "with bulk going both ways, neither side takes the other's for a longer link" do
    for {rate, rtt} = link <- [{20, 40}, {100, 40}, {500, 40}, {1_000, 200}, {5_000, 40}] do
      {sides, %{ahead: ahead}} = run(fresh(), {0, 20_000}, link, both?: true)
      {_, late} = run(sides, {20_000, 40_000}, link, both?: true)
      assert max(ahead, late.ahead) <= bound(link), "#{rate} kB/s, #{rtt} ms: #{inspect(late)}"
      # And what a message waits behind on the link itself.
      assert late.queue * rate <= bound(link)
      assert late.speed > 0.5 * rate, "#{rate} kB/s, #{rtt} ms: only #{late.speed}"
    end
  end

  test "a pause in what there is to send forgets nothing of the link" do
    {{%{pace: pace}, _}, _} = run(fresh(), {0, 8_000}, {1_000, 200})
    assert pace.limit > 250_000

    # Bulk runs out, all of it lands, and 10 seconds later there is a
    # little more, and then plenty.
    {mark, pace} = Pace.mark(pace, 8_000)
    pace = Pace.landed(pace, mark, 8_400, 20)
    assert Pace.ahead(pace) == 0
    limit = pace.limit

    pace =
      Enum.reduce(1..20, pace, fn n, pace ->
        at = 18_400 + 300 * n
        {mark, pace} = pace |> Pace.wrote(3_000, at) |> Pace.mark(at)
        Pace.landed(pace, mark, at + 203, 20)
      end)

    assert pace.limit >= 0.9 * limit
  end

  test "a ping is wanted once bulk runs out, so what was last sent is known to land" do
    pace = Pace.wrote(Pace.new(0), 100, 0)
    assert Pace.ask?(pace, 0, false, false)
    refute Pace.ask?(pace, 0, true, false)
    refute Pace.ask?(pace, 100, false, false)
  end

  property "the limit is never under the floor, never more than doubles, and nothing is lost count of" do
    check all(
            steps <-
              list_of({integer(0..200_000), integer(0..3_000), integer(0..1_000_000)},
                max_length: 60
              )
          ) do
      Enum.reduce(steps, {Pace.new(0), 0}, fn {n, ms, heard}, {pace, now} ->
        wrote = Pace.wrote(pace, n, now)
        assert Pace.ahead(wrote) == Pace.ahead(pace) + n
        {mark, marked} = Pace.mark(wrote, now)
        landed = Pace.landed(marked, mark, now + ms, heard)
        assert Pace.ahead(landed) == 0
        assert landed.limit >= @floor and landed.limit <= 2 * pace.limit
        assert Pace.piece(landed) in 1..65_536
        # There is room, or a ping is wanted, which makes some.
        assert Pace.room?(landed) or Pace.ask?(landed, landed.sent, false, true)
        {mark, asked} = Pace.mark(landed, now + ms)
        assert Pace.room?(asked) or Pace.room?(Pace.landed(asked, mark, now + ms, 0))
        {landed, now + ms}
      end)
    end
  end
end
