defmodule Tether.AheadTest do
  @moduledoc """
  How far bulk may run ahead of what has arrived (`Tether.Ahead`), driven
  against links made of numbers: a speed, a round trip and a queue as deep
  as it needs to be. No socket and no clock.
  """
  use ExUnit.Case, async: true
  use ExUnitProperties

  alias Tether.Ahead

  @floor 16_384

  # One side of a link nothing has gone over yet, at time 0. `free`: when
  # all it wrote will have crossed; `pings`: when each will be read there;
  # `pongs`: when each answer will be read here.
  defp side, do: %{ahead: Ahead.new(), free: 0, marked: 0, pings: [], pongs: []}

  # The most bulk that may be ahead of a message, as docs/streams.md has
  # it, on a link of `rate` bytes a millisecond and a round trip of `rtt`;
  # and 5% for times measured in whole milliseconds.
  defp bound({rate, rtt}), do: max(@floor, 1.05 * rate * (rtt + slack(rtt)))
  defp slack(rtt), do: rtt |> max(100) |> min(200)

  # Two sides, for `ms` milliseconds from `from`, `a` with bulk always
  # waiting and `b` with bulk if `both?`. `late` is how much later than
  # the link's own the answer asked for at a time is. Gives back both, and
  # of `a`: the most that was ahead, the longest its link's queue was, in
  # milliseconds, and bytes landed a millisecond.
  defp run({a, b}, {from, ms}, link, opts \\ []) do
    both? = Keyword.get(opts, :both?, false)
    late = Keyword.get(opts, :late, fn _ -> 0 end)
    start = a.ahead.landed

    {a, b, most, queue} =
      Enum.reduce((from + 1)..(from + ms)//1, {a, b, 0, 0}, fn now, {a, b, most, queue} ->
        {a, b} = {answered(a, b, link, now), answered(b, a, link, now)}
        a = a |> landed(now) |> fill(link, late, now)
        b = landed(b, now)
        b = if both?, do: fill(b, link, late, now), else: b
        {a, b, max(most, Ahead.bytes(a.ahead)), max(queue, a.free - now)}
      end)

    {{a, b}, %{ahead: most, queue: queue, speed: (a.ahead.landed - start) / max(ms, 1)}}
  end

  # Pings read at the far end, answered behind the bulk it has written.
  defp answered(side, far, {_rate, rtt}, now) do
    {due, pings} = Enum.split_while(side.pings, fn {at, _} -> at <= now end)
    pongs = for {at, mark} <- due, do: {max(far.free, at) + rtt / 2, mark}
    %{side | pings: pings, pongs: side.pongs ++ pongs}
  end

  defp landed(side, now) do
    {due, pongs} = Enum.split_while(side.pongs, fn {at, _} -> at <= now end)

    ahead =
      Enum.reduce(due, side.ahead, fn {_, mark}, ahead -> Ahead.landed(ahead, mark, now) end)

    %{side | ahead: ahead, pongs: pongs}
  end

  # What the writer does: a ping when one is wanted, and a piece at a time
  # while there is room.
  defp fill(side, {rate, rtt} = link, late, now) do
    waiting? = side.pings != [] or side.pongs != []

    cond do
      Ahead.ask?(side.ahead, side.marked, waiting?, true) ->
        read = max(side.free, now) + rtt / 2 + late.(now)
        # Pings keep their order.
        read = Enum.reduce(side.pings, read, fn {at, _}, read -> max(at, read) end)

        side = %{
          side
          | marked: side.ahead.sent,
            pings: side.pings ++ [{read, Ahead.mark(side.ahead, now)}]
        }

        fill(side, link, late, now)

      Ahead.room?(side.ahead) ->
        n = Ahead.piece(side.ahead)
        free = max(side.free, now) + n / rate
        fill(%{side | ahead: Ahead.wrote(side.ahead, n), free: free}, link, late, now)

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

  # A round trip much longer than what a message may wait: the bulk of
  # each has to be most of what the link holds, and takes longer to grow.
  test "any link is kept full, and one with a round trip of 600 ms by two thirds" do
    for {rate, rtt} = link <- @links do
      {sides, _} = run(fresh(), {0, 24_000}, link)
      {_, %{speed: speed}} = run(sides, {24_000, 30_000}, link)
      least = if rtt > 200, do: 0.65, else: 0.9
      assert speed > least * rate, "#{rate} kB/s, #{rtt} ms: only #{speed}"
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
    {sides, _} = run(sides, {5_000, 35_000}, {5_000, 200})
    {_, %{speed: speed}} = run(sides, {40_000, 10_000}, {5_000, 200})
    assert speed > 0.8 * 5_000
  end

  # A pause of 200 ms in every two seconds: a busy machine, or a radio.
  test "answers held up now and then cost little" do
    late = fn now -> if rem(div(now, 100), 20) == 0, do: 200, else: 0 end

    for {rate, rtt} = link <- [{100, 40}, {1_000, 200}, {5_000, 40}, {10_000, 100}] do
      {sides, _} = run(fresh(), {0, 12_000}, link, late: late)
      {_, %{ahead: ahead, speed: speed}} = run(sides, {12_000, 24_000}, link, late: late)
      assert ahead <= 2.5 * bound(link)
      assert speed > 0.8 * rate, "#{rate} kB/s, #{rtt} ms: only #{speed}"
    end
  end

  # Four answers in five are up to 300 ms late, at even times or not.
  test "with most answers late for a reason of their own, the bulk goes on" do
    even = fn now -> if rem(div(now, 50), 5) == 0, do: 0, else: rem(now * 7, 300) end

    uneven = fn now ->
      n = :erlang.phash2(div(now, 20), 1_500)
      if n < 300, do: 0, else: rem(n, 300)
    end

    for {rate, rtt} = link <- [{100, 40}, {200, 40}, {500, 40}, {1_000, 200}, {5_000, 40}],
        late <- [even, uneven],
        phase <- [0, 37, 370, 1_111] do
      {_, %{ahead: ahead, speed: speed}} =
        run(fresh(), {0, 36_000}, link, late: &late.(&1 + phase))

      said = "#{rate} kB/s, #{rtt} ms, #{phase}: "
      assert ahead <= 4 * bound(link), "#{said}#{ahead}, for #{bound(link)}"
      # Never less than the floor for each time an answer may take.
      assert speed > min(0.1 * rate, @floor / (rtt + 300)), "#{said}only #{speed}"
    end
  end

  # Each side's pongs wait behind the other's bulk, and look late. The two
  # share what there is, not evenly; and one that asks how long the link
  # is while the other sends takes it for longer than it is.
  test "with bulk going both ways, a message waits half a second more at most, and both go on" do
    for {rate, rtt} = link <- [{100, 40}, {500, 40}, {1_000, 200}, {5_000, 40}],
        first <- [0, 5_000] do
      {sides, _} = run(fresh(), {0, first}, link)
      {{_, b}, %{ahead: ahead, speed: speed}} = run(sides, {first, 60_000}, link, both?: true)
      back = b.ahead.landed / 60_000

      assert ahead <= bound(link) + 500 * rate, "#{rate} kB/s, #{rtt} ms: #{ahead}"
      assert min(speed, back) > 0.1 * rate, "#{rate} kB/s, #{rtt} ms: only #{speed} and #{back}"
    end
  end

  test "a pause in what there is to send forgets nothing of the link" do
    {{%{ahead: ahead}, _}, _} = run(fresh(), {0, 8_000}, {1_000, 200})
    assert ahead.limit > 250_000

    # Bulk runs out, all of it lands, and 10 seconds later there is a
    # little more at a time.
    ahead = Ahead.landed(ahead, Ahead.mark(ahead, 8_000), 8_400)
    assert Ahead.bytes(ahead) == 0
    limit = ahead.limit

    ahead =
      Enum.reduce(1..20, ahead, fn n, ahead ->
        at = 18_400 + 300 * n
        ahead = Ahead.landed(ahead, Ahead.mark(ahead, at), at + 200)
        ahead = Ahead.wrote(ahead, 3_000)
        Ahead.landed(ahead, Ahead.mark(ahead, at), at + 203)
      end)

    assert ahead.limit >= limit
  end

  test "nothing goes before the first ping alone is answered, and then there is room" do
    assert %{sent: 0, landed: 0, limit: @floor, alone: nil} = ahead = Ahead.new()
    refute Ahead.room?(ahead)
    assert Ahead.ask?(ahead, 0, false, true)
    assert Ahead.room?(Ahead.landed(ahead, Ahead.mark(ahead, 0), 40))
  end

  test "a ping is wanted once bulk runs out, so what was last sent is known to land" do
    ahead = Ahead.wrote(Ahead.new(), 100)
    assert Ahead.ask?(ahead, 0, false, false)
    refute Ahead.ask?(ahead, 0, true, false)
    refute Ahead.ask?(ahead, 100, false, false)
  end

  property "the limit is never under the floor, and nothing is lost count of" do
    check all(steps <- list_of({integer(0..200_000), integer(0..3_000)}, max_length: 60)) do
      Enum.reduce(steps, {Ahead.new(), 0}, fn {n, ms}, {ahead, now} ->
        wrote = Ahead.wrote(ahead, n)
        assert Ahead.bytes(wrote) == Ahead.bytes(ahead) + n
        landed = Ahead.landed(wrote, Ahead.mark(wrote, now), now + ms)
        assert Ahead.bytes(landed) == 0
        assert landed.limit >= @floor
        assert Ahead.piece(landed) in 1..65_536
        # There is room, or a ping is wanted, which makes some.
        assert Ahead.room?(landed) or Ahead.ask?(landed, landed.sent, false, true)
        asked = Ahead.landed(landed, Ahead.mark(landed, now + ms), now + ms)
        assert Ahead.room?(asked)
        {landed, now + ms}
      end)
    end
  end
end
