defmodule Tether.StreamsTest do
  @moduledoc """
  The rules of a connection's streams (`Tether.Streams`), as data: whose
  ids are whose, what an id says of its stream, and the window each way.
  """
  use ExUnit.Case, async: true
  use ExUnitProperties

  alias Tether.Streams

  @max 0x7FFFFFFF

  describe "ids" do
    test "a client's are odd and a server's even, each bigger than the last" do
      client = Streams.new(:client, 32, 100)
      {:ok, 1, client} = Streams.next(client)
      {:ok, 3, _client} = Streams.next(client)

      server = Streams.new(:server, 32, 100)
      {:ok, 2, server} = Streams.next(server)
      {:ok, 4, _server} = Streams.next(server)
    end

    test "none past the limit open, nor past the largest id" do
      t = Streams.new(:client, 1, 100)
      {:ok, 1, t} = Streams.next(t)
      t = Streams.put(t, 1, Streams.stream(:opening, :x, 100, 0, 0))
      assert {:error, :busy} = Streams.next(t)
      t = Streams.delete(t, 1, :closed)
      assert {:ok, 3, _} = Streams.next(t)

      assert {:error, :busy} = Streams.next(%{Streams.new(:client, 1, 100) | next: @max + 2})
    end

    test "a stream that is over has its place until its handler has ended" do
      t = Streams.new(:server, 2, 100)
      handler = {7, 1}
      {:ok, t} = Streams.theirs(t, 1, 10)
      one = %{Streams.stream(:deciding, :x, 100, 10, 0) | handler: handler}

      # While it is open, and once it is over; not twice.
      t = Streams.put(t, 1, one)
      t = Streams.delete(t, 1, :closed)
      assert Streams.size(t) == 0
      assert {:ok, t} = Streams.theirs(t, 3, 10)
      t = Streams.put(t, 3, %{Streams.stream(:deciding, :x, 100, 10, 0) | handler: {7, 3}})
      assert {:busy, t} = Streams.theirs(t, 5, 10)
      assert {:error, :busy} = Streams.next(t)

      # On the next connection too, whose ids start again.
      next = Streams.again(t)
      assert {:ok, next} = Streams.theirs(next, 1, 10)
      next = Streams.put(next, 1, %{one | handler: {8, 1}})
      assert {:busy, _} = Streams.theirs(next, 3, 10)
      next = Streams.handler_ended(next, handler)
      assert {:open, %{handler: {8, 1}}} = Streams.which(next, 1)
      assert {:ok, _} = Streams.theirs(next, 3, 10)

      # One whose handler ended first frees its place when it is over.
      t = Streams.handler_ended(t, {7, 3})
      assert {:busy, t} = Streams.theirs(t, 7, 10)
      t = Streams.delete(t, 3, :closed)
      assert {:ok, _} = Streams.theirs(t, 9, 10)
    end

    test "the other side's: its own kind, each bigger than its last, within the largest" do
      t = Streams.new(:server, 2, 100)
      assert {:ok, t} = Streams.theirs(t, 1, 10)
      assert {:ok, t} = Streams.theirs(t, 7, 10)

      for {id, window} <- [
            {7, 10},
            {5, 10},
            {8, 10},
            {0, 10},
            {@max + 2, 10},
            {9, 0},
            {9, @max + 1},
            {:x, 1}
          ],
          do: assert({:error, :not_an_envelope} = Streams.theirs(t, id, window))

      # At its limit an id is used up, and the open refused.
      t = t |> Streams.put(1, :a) |> Streams.put(7, :b)
      assert {:busy, t} = Streams.theirs(t, 9, 10)
      assert {:error, :not_an_envelope} = Streams.theirs(t, 9, 10)
    end

    property "an id is open, over, or never opened, and only open ones are in the table" do
      check all(
              role <- member_of([:client, :server]),
              opened <- list_of(integer(1..20), max_length: 10),
              probe <- integer(-2..60)
            ) do
        t =
          Enum.reduce(opened, Streams.new(role, 100, 10), fn _, t ->
            {:ok, id, t} = Streams.next(t)
            if rem(id, 3) == 0, do: t, else: Streams.put(t, id, :s)
          end)

        case Streams.which(t, probe) do
          {:open, :s} -> assert Map.has_key?(t.open, probe)
          :over -> assert probe > 0 and probe < t.next and rem(probe, 2) == rem(t.next, 2)
          :never -> refute Map.has_key?(t.open, probe)
        end
      end
    end
  end

  describe "the window" do
    test "bytes past what this side said it holds are :overloaded" do
      s = Streams.stream(:deciding, :x, 10, 0, 0)
      {:ok, s} = Streams.came(s, "123456")
      assert s.unread_bytes == 6 and s.room == 4
      assert {:error, :overloaded} = Streams.came(s, "12345")
      assert {:ok, %{room: 0}} = Streams.came(s, "1234")
    end

    test "a window that came a byte at a time is held as the bytes it is" do
      window = 100_000

      stream =
        Enum.reduce(1..window, Streams.stream(:deciding, :x, window, 0, 0), fn _, stream ->
          {:ok, stream} = Streams.came(stream, "x")
          stream
        end)

      # Its words here, and the one binary they point at.
      assert :erts_debug.flat_size(stream) * 8 < 2_000
      assert :binary.referenced_byte_size(stream.unread) <= 4 * window
      assert {bytes, _, ^window} = Streams.take(stream)
      assert IO.iodata_length(bytes) == window
    end

    test "reading gives credit back once half the window is read" do
      s = Streams.stream(:deciding, :x, 10, 0, 0)
      {:ok, s} = Streams.came(s, "1234")
      assert {data, s, nil} = Streams.take(s)
      assert IO.iodata_to_binary(data) == "1234"
      {:ok, s} = Streams.came(s, "5")
      assert {_, s, 5} = Streams.take(s)
      assert s.read == 0 and s.room == 10
    end

    test "a sender spends no more than its credit, nor than a frame" do
      s = %{Streams.stream(:opening, :x, 10, 0, 0) | credit: 5}
      assert {"abc", "", %{credit: 2}} = Streams.spend(s, "abc", 100, 0)
      assert {"abcde", "fg", %{credit: 0}} = Streams.spend(s, "abcdefg", 100, 0)
      assert {"ab", "cdefg", %{credit: 3}} = Streams.spend(s, "abcdefg", 2, 0)
    end

    test "credit is 1 to the largest, and never makes more than it" do
      s = %{Streams.stream(:opening, :x, 10, 0, 0) | credit: 5}
      assert {:ok, %{credit: 6}} = Streams.credited(s, 1)

      for n <- [0, -1, @max, :x],
          do: assert({:error, :not_an_envelope} = Streams.credited(s, n))
    end

    property "what a sender has outstanding never passes the window it was given" do
      check all(
              steps <-
                list_of(one_of([tuple({constant(:send), integer(1..50)}), constant(:read)]))
            ) do
        window = 40
        receiver = Streams.stream(:deciding, :x, window, 0, 0)
        sender = %{Streams.stream(:opening, :x, 10, 0, 0) | credit: window}

        Enum.reduce(steps, {sender, receiver}, fn
          {:send, n}, {sender, receiver} ->
            {now, _rest, sender} = Streams.spend(sender, :binary.copy("x", n), 16, 0)

            if now == "",
              do: {sender, receiver},
              else:
                (
                  {:ok, r} = Streams.came(receiver, now)
                  {sender, r}
                )

          :read, {sender, receiver} ->
            case Streams.take(receiver) do
              {_, receiver, nil} ->
                {sender, receiver}

              {_, receiver, n} ->
                {:ok, sender} = Streams.credited(sender, n)
                {sender, receiver}
            end
        end)
        |> then(fn {sender, receiver} ->
          assert sender.credit + receiver.unread_bytes + receiver.read == window
        end)
      end
    end
  end

  describe "why a stream ended" do
    test "is kept for as many as may be open, and :closed is said of the rest" do
      t = Streams.new(:client, 32, 10)
      t = Enum.reduce(1..40, t, &Streams.delete(&2, &1, {:reset, &1}))
      assert Streams.why(t, 40) == {:reset, 40}
      assert Streams.why(t, 9) == {:reset, 9}
      assert Streams.why(t, 8) == :closed
      assert map_size(t.why) == 32
    end
  end
end
