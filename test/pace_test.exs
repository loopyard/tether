defmodule Tether.PaceTest do
  @moduledoc """
  How far bulk may run ahead of what has arrived (`Tether.Pace`), driven
  against a link made of numbers: a speed, a round trip and a queue as
  deep as it needs to be. No socket and no clock.
  """
  use ExUnit.Case, async: true
  use ExUnitProperties

  alias Tether.Pace

  @floor 16_384

  # A link nothing has gone over yet, at time 0.
  defp new, do: %{pace: Pace.new(0), marks: [], free: 0, marked: 0, now: 0, most: 0}

  # Bulk is always waiting, for `ms` milliseconds more of a link that
  # moves `rate` bytes a millisecond with a round trip of `rtt`. `most` is
  # then the most that was ahead in the second half of that time. `late`
  # is how much later than the link's the answer asked for at a time is.
  defp run(state, {rate, rtt}, ms, late \\ fn _ -> 0 end) do
    half = state.now + div(ms, 2)

    Enum.reduce((state.now + 1)..(state.now + ms), %{state | most: 0}, fn now, state ->
      {due, marks} = Enum.split_while(state.marks, fn {at, _} -> at <= now end)
      pace = Enum.reduce(due, state.pace, fn {_, mark}, pace -> Pace.landed(pace, mark, now) end)

      {pace, marks, free, marked} =
        fill(pace, marks, state.free, state.marked, now, {rate, rtt, late})

      most = if now > half, do: max(state.most, Pace.ahead(pace)), else: 0
      %{pace: pace, marks: marks, free: free, marked: marked, now: now, most: most}
    end)
  end

  # How many bytes a millisecond land in `ms` milliseconds more.
  defp speed(state, link, ms, late \\ fn _ -> 0 end),
    do: (run(state, link, ms, late).pace.landed - state.pace.landed) / ms

  # What the writer does: a piece at a time while there is room, and a
  # mark after an eighth of the limit, or when there is no more room.
  defp fill(pace, marks, free, marked, now, {rate, rtt, late} = link) do
    if Pace.room?(pace) do
      n = Pace.piece(pace)
      pace = Pace.wrote(pace, n, now)
      free = max(free, now) + n / rate

      if 8 * (pace.sent - marked) >= pace.limit or not Pace.room?(pace) do
        arrives = free + rtt + late.(now)
        # Answers keep their order.
        arrives = Enum.reduce(marks, arrives, fn {at, _}, a -> max(at, a) end)
        fill(pace, marks ++ [{arrives, Pace.mark(pace, now)}], free, pace.sent, now, link)
      else
        fill(pace, marks, free, marked, now, link)
      end
    else
      {pace, marks, free, marked}
    end
  end

  # {bytes a millisecond, round trip}: 100 kB/s to 50 MB/s, 1 to 600 ms.
  @links [{100, 40}, {100, 1}, {500, 40}, {1_000, 200}, {5_000, 600}, {10_000, 100}, {50_000, 1}]

  test "any link is kept full, once it has been learned" do
    for {rate, rtt} = link <- @links do
      moved = new() |> run(link, 12_000) |> speed(link, 6_000)
      assert moved > 0.9 * rate, "#{rate} kB/s, #{rtt} ms: only #{moved}"
    end
  end

  test "what is ahead of a message is what the link moves in a round trip and a little more" do
    for {rate, rtt} = link <- @links do
      %{most: most} = run(new(), link, 10_000)
      # What the floor lets out takes its own time on a slow link, and that
      # is in the quickest answer.
      quickest = rtt + 1.25 * @floor / rate
      bound = 1.25 * max(@floor, 1.25 * rate * (quickest + max(100, quickest / 2)))
      assert most <= bound, "#{rate} kB/s, #{rtt} ms: #{most} ahead, more than #{bound}"
    end
  end

  test "at 100 kB/s a message waits behind less than half a second of bulk" do
    assert run(new(), {100, 40}, 10_000).most / 100 < 500
  end

  test "a link that slows is learned within seconds" do
    state = new() |> run({1_000, 40}, 5_000) |> run({100, 40}, 20_000)
    assert state.most / 100 < 600
  end

  test "a link whose round trip becomes longer is kept full again" do
    state = new() |> run({5_000, 1}, 5_000) |> run({5_000, 400}, 30_000)
    assert speed(state, {5_000, 400}, 6_000) > 0.8 * 5_000
  end

  test "answers that are late for a reason of their own do not slow it" do
    # Four in five are up to 300 ms late.
    late = fn now -> if rem(div(now, 50), 5) == 0, do: 0, else: rem(now * 7, 300) end
    state = run(new(), {5_000, 40}, 5_000, late)
    assert speed(state, {5_000, 40}, 10_000, late) > 0.5 * 5_000
  end

  property "the limit is never under the floor, never more than doubles, and nothing is lost count of" do
    check all(steps <- list_of({integer(1..200_000), integer(0..3_000)}, max_length: 60)) do
      Enum.reduce(steps, {Pace.new(0), 0}, fn {n, ms}, {pace, now} ->
        wrote = Pace.wrote(pace, n, now)
        assert Pace.ahead(wrote) == Pace.ahead(pace) + n
        landed = Pace.landed(wrote, Pace.mark(wrote, now), now + ms)
        assert Pace.ahead(landed) == 0
        assert landed.limit >= @floor and landed.limit <= 2 * pace.limit
        assert Pace.piece(landed) in 1..65_536
        assert Pace.room?(landed)
        {landed, now + ms}
      end)
    end
  end
end
