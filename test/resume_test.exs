defmodule Tether.ResumeTest do
  @moduledoc """
  `Tether.Resume` as plain data: two of them, a queue each way for what is
  on its way between them, and connections that end at any point, losing
  what was there. Whatever happens, each side reads the other's bytes
  once each and in order, and holds no more than the window twice over.
  formal/tla/Resume.tla says the same of every order of a few bytes; this
  runs the code with many, in pieces of any size.
  """
  use ExUnit.Case, async: true
  use ExUnitProperties

  alias Tether.Resume

  # `r`: the sides. `net`: the bytes on their way to each. `in`: what each
  # has read of the leg. `up`: whether there is one. `todo`: what each has
  # yet to write. `read`: what each has read.
  defp pair(wa, wb, a, b) do
    %{
      r: %{a: Resume.new(wa, 5_000), b: Resume.new(wb, 9_000)},
      net: %{a: "", b: ""},
      in: %{a: Resume.reading(), b: Resume.reading()},
      up: false,
      todo: %{a: a, b: b},
      read: %{a: "", b: ""}
    }
  end

  defp other(:a), do: :b
  defp other(:b), do: :a

  # A leg: `a` opens it.
  defp step(%{up: false} = p, :connect) do
    {hello, a} = Resume.hello(p.r.a)
    {:ok, b} = Resume.link(p.r.b, hello)
    {hello, b} = Resume.hello(b)
    # What a reads now, it has not said.
    {bytes, a} = Resume.take(a)
    {:ok, a} = Resume.link(a, hello)
    read = Map.update!(p.read, :a, &(&1 <> IO.iodata_to_binary(bytes)))
    %{p | up: true, r: %{a: a, b: b}, read: read}
  end

  defp step(%{up: true} = p, :cut) do
    empty = Resume.reading()
    %{p | up: false, net: %{a: "", b: ""}, in: %{a: empty, b: empty}}
  end

  defp step(p, {:write, s, n}) do
    if p.r[s].reset != nil or p.r[s].their_reset != nil do
      p
    else
      now = binary_part(p.todo[s], 0, min(n, byte_size(p.todo[s])))
      {rest, r} = Resume.offer(p.r[s], now)
      took = byte_size(now) - byte_size(rest)
      todo = binary_part(p.todo[s], took, byte_size(p.todo[s]) - took)
      p = %{p | r: Map.put(p.r, s, r), todo: Map.put(p.todo, s, todo)}
      if todo == "", do: update_in(p.r[s], &Resume.finish/1), else: p
    end
  end

  defp step(p, {:read, s}) do
    {bytes, r} = Resume.take(p.r[s])

    %{
      p
      | r: Map.put(p.r, s, r),
        read: Map.update!(p.read, s, &(&1 <> IO.iodata_to_binary(bytes)))
    }
  end

  defp step(%{up: true} = p, {:say, s, most}) do
    case Resume.next(p.r[s], most) do
      nil ->
        p

      {said, r} ->
        bytes = IO.iodata_to_binary(Resume.encode(said))
        %{p | r: Map.put(p.r, s, r), net: Map.update!(p.net, other(s), &(&1 <> bytes))}
    end
  end

  # `n` bytes of the leg arrive, wherever that cuts a piece.
  defp step(%{up: true} = p, {:come, s, n}) do
    n = min(n, byte_size(p.net[s]))
    <<now::binary-size(^n), rest::binary>> = p.net[s]
    p = %{p | net: Map.put(p.net, s, rest)}
    if n == 0, do: p, else: hear(p, s, Resume.more(p.in[s], now))
  end

  defp step(p, {:reset, s}) do
    if p.r[s].reset != nil or p.r[s].their_reset != nil or Resume.complete?(p.r[s]),
      do: p,
      else: update_in(p.r[s], &Resume.abort(&1, "why"))
  end

  defp step(p, _), do: p

  defp hear(p, s, reading) do
    case Resume.decode(reading) do
      {:more, reading} ->
        put_in(p.in[s], reading)

      {:ok, said, reading} ->
        assert {:ok, r} = Resume.came(p.r[s], said)
        hear(put_in(p.r[s], r), s, reading)
    end
  end

  defp holds(p) do
    window = min(p.r.a.window, p.r.b.window)

    for s <- [:a, :b], p.r[s].agreed do
      assert Resume.held(p.r[s]) <= window
      assert p.r[s].unread_bytes <= window
      assert IO.iodata_length(p.r[s].unread) == p.r[s].unread_bytes
    end

    p
  end

  # A connection that stays up, until nothing more happens.
  defp settle(p) do
    p = if p.up, do: p, else: step(p, :connect)

    next =
      for s <- [:a, :b],
          do_ <- [{:write, s, 50}, {:say, s, 50}, {:come, other(s), 10_000}, {:read, s}],
          reduce: p,
          do: (p -> holds(step(p, do_)))

    if next == p, do: p, else: settle(next)
  end

  defp steps(resets) do
    side = member_of([:a, :b])

    frequency([
      {6, tuple({constant(:write), side, integer(1..60)})},
      {8, tuple({constant(:say), side, integer(1..40)})},
      {8, tuple({constant(:come), side, integer(1..60)})},
      {4, tuple({constant(:read), side})},
      {3, constant(:connect)},
      {1, constant(:cut)}
      | if(resets, do: [{1, tuple({constant(:reset), side})}], else: [])
    ])
    |> list_of(max_length: 120)
  end

  property "each side reads all the other wrote, once and in order, wherever connections end" do
    check all(
            {wa, wb} <- {integer(1..50), integer(1..50)},
            {a, b} <- {binary(max_length: 400), binary(max_length: 400)},
            steps <- steps(false),
            max_runs: 400
          ) do
      p = Enum.reduce(steps, pair(wa, wb, a, b), &holds(step(&2, &1)))

      for {s, sent} <- [a: b, b: a],
          do: assert(String.starts_with?(sent, p.read[s]))

      p = settle(p)
      assert p.read == %{a: b, b: a}
      for s <- [:a, :b], do: assert(Resume.over?(p.r[s]) and Resume.held(p.r[s]) == 0)
      assert p.r.a.window == min(wa, wb) and p.r.a.ms == 5_000 and p.r.b.ms == 5_000
    end
  end

  property "a reset is heard after what came before it, and both sides are over" do
    check all(
            {wa, wb} <- {integer(1..50), integer(1..50)},
            {a, b} <- {binary(max_length: 200), binary(max_length: 200)},
            steps <- steps(true),
            max_runs: 400
          ) do
      p = Enum.reduce(steps, pair(wa, wb, a, b), &holds(step(&2, &1)))
      for {s, sent} <- [a: b, b: a], do: assert(String.starts_with?(sent, p.read[s]))
      p = settle(p)
      for s <- [:a, :b], do: assert(Resume.over?(p.r[s]) and Resume.held(p.r[s]) == 0)
      if p.r.a.reset == nil and p.r.b.reset == nil, do: assert(p.read == %{a: b, b: a})
    end
  end

  property "whatever a leg's bytes are, they are read or refused, and never raise" do
    check all(parts <- list_of(binary(max_length: 40), max_length: 8), max_runs: 500) do
      r = %{Resume.new(100, 5_000) | agreed: true, upto: 100}

      Enum.reduce_while(parts, {r, Resume.reading()}, fn part, {r, reading} ->
        case all(r, Resume.more(reading, part)) do
          {:ok, r, reading} -> {:cont, {r, reading}}
          {:error, _} = error -> {:halt, error}
        end
      end)
    end
  end

  defp all(r, reading) do
    case Resume.decode(reading) do
      {:more, reading} -> {:ok, r, reading}
      {:ok, said, reading} -> with({:ok, r} <- Resume.came(r, said), do: all(r, reading))
      {:error, :broken} = error -> error
    end
  end

  # A side on its first leg, with nothing said yet.
  defp linked do
    {hello, _} = Resume.hello(Resume.new(100, 1_000))
    {:ok, r} = Resume.link(Resume.new(100, 1_000), hello)
    r
  end

  test "bytes past the window are refused, and what was read meanwhile makes room" do
    {:ok, r} = Resume.link(Resume.new(4, 1_000), <<0::64, 0::64, 4::32, 1_000::32>>)
    {:ok, r} = Resume.came(r, {:bytes, "abc"})
    assert {:error, :overloaded} = Resume.came(r, {:bytes, "de"})
    {"abc", r} = then(Resume.take(r), fn {bytes, r} -> {IO.iodata_to_binary(bytes), r} end)
    # Read, and not yet said: the other side can't know of the room.
    assert {:error, :overloaded} = Resume.came(r, {:bytes, "de"})
    assert {{:taken, 3}, r} = Resume.next(r, 10)
    assert {:ok, _} = Resume.came(r, {:bytes, "defg"})
  end

  test "what was read while a leg was opening is said on it" do
    {:ok, r} = Resume.link(Resume.new(2, 1_000), <<0::64, 0::64, 2::32, 1_000::32>>)
    {:ok, r} = Resume.came(r, {:bytes, "ab"})
    {<<2::64, 0::64, _::64>>, r} = Resume.hello(r)
    {_, r} = Resume.take(r)
    {:ok, r} = Resume.link(r, <<0::64, 0::64, 2::32, 1_000::32>>)
    assert {{:taken, 2}, _} = Resume.next(r, 10)
  end

  test "the other side ending the leg is its word, whatever this one had yet to say" do
    {:ok, r} = Resume.link(Resume.new(4, 1_000), <<0::64, 0::64, 4::32, 1_000::32>>)
    assert {:error, :broken} = Resume.settled(r)
    r = Resume.finish(r)
    {:end, r} = Resume.next(r, 10)
    assert {:error, :broken} = Resume.settled(r)
    {:ok, r} = Resume.came(r, :end)
    {:ok, r} = Resume.came(r, {:done, :end})
    # It has not said that it has the other's end.
    refute Resume.over?(r)
    {:ok, r} = Resume.settled(r)
    assert Resume.over?(r)
  end

  test "a reset that comes once everything has crossed is answered, and changes nothing" do
    r = linked()
    {:ok, r} = Resume.came(r, {:bytes, "all"})
    {:ok, r} = Resume.came(r, :end)
    {{:done, :end}, r} = Resume.next(r, 100)
    {:end, r} = Resume.next(Resume.finish(r), 100)
    refute Resume.complete?(r)
    {:ok, r} = Resume.came(r, {:done, :end})
    assert Resume.complete?(r) and Resume.over?(r)

    {:ok, r} = Resume.came(r, {:reset, "late"})
    assert r.their_reset == nil
    assert Resume.complete?(r) and not Resume.over?(r)
    assert {{:done, :reset}, r} = Resume.next(r, 100)
    assert Resume.over?(r)
    assert {"all", _} = Resume.take(r)
    # And twice on a leg is still no honest side's.
    assert {:error, :broken} = Resume.came(r, {:reset, "late"})
  end

  test "a hello that can't be true is refused" do
    link = fn r, got, read, window, ms ->
      Resume.link(r, <<got::64, read::64, window::32, ms::32>>)
    end

    new = Resume.new(10, 1_000)
    assert {:error, :broken} = link.(new, 0, 0, 0, 1_000)
    assert {:error, :broken} = link.(new, 0, 0, 0x80000000, 1_000)
    assert {:error, :broken} = link.(new, 1, 0, 10, 1_000)
    assert {:error, :broken} = Resume.link(new, "short")
    {:ok, r} = link.(new, 0, 0, 10, 1_000)
    {"", r} = Resume.offer(r, "abcdef")
    {{:bytes, "abcdef"}, r} = Resume.next(r, 100)
    {:ok, r} = Resume.came(r, {:taken, 3})
    # Less than it said, more than was sent, read more than it got, and
    # another window or wait than was agreed.
    assert {:error, :broken} = link.(r, 2, 2, 10, 1_000)
    assert {:error, :broken} = link.(r, 3, 2, 10, 1_000)
    assert {:error, :broken} = link.(r, 7, 3, 10, 1_000)
    assert {:error, :broken} = link.(r, 4, 5, 10, 1_000)
    assert {:error, :broken} = link.(r, 4, 4, 11, 1_000)
    assert {:error, :broken} = link.(r, 4, 4, 10, 999)
    assert {:ok, r} = link.(r, 4, 4, 10, 1_000)
    assert {{:bytes, "ef"}, _} = Resume.next(r, 100)
  end
end
