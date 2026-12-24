defmodule Tether.WriterTest do
  @moduledoc """
  A connection's writer (`Tether.Peer.Writer`) over a link that streams:
  small frames waiting behind one another go out in one write (#69), in
  the order they were handed over, and a big frame or a flush behind them
  is done in its turn. A message in parts goes a part at a time, and
  frames handed over meanwhile go between two parts (#47). What it says it
  has written is every frame's bytes, as the outbox counted them.
  """
  use ExUnit.Case, async: true

  alias Tether.Peer.Writer
  alias Tether.Transport

  # A link that streams, and tells the test each write it is given.
  defmodule Recorder do
    @moduledoc false
    def send(test, data) do
      Kernel.send(test, {:wrote, IO.iodata_to_binary(data)})
      :ok
    end
  end

  setup do
    t = %Transport{mod: Recorder, kind: :recorder, socket: self()}
    %{writer: start_supervised!({Writer, {t, self(), true, 60_000, 60_000}})}
  end

  test "small frames that wait go out in one write, in order, with their lengths", %{writer: w} do
    frames = for n <- 1..10, do: :binary.copy(<<n>>, 100 * n)

    # Held, so they are all waiting when it next runs.
    :ok = :sys.suspend(w)
    for frame <- frames, do: Writer.write(w, frame)
    :ok = :sys.resume(w)

    assert_receive {:wrote, bytes}, 5_000
    assert bytes == IO.iodata_to_binary(for f <- frames, do: [<<byte_size(f)::32>>, f])
    assert_receive {:written, ^w, written}, 5_000
    assert written == Enum.sum(Enum.map(frames, &byte_size/1))
    refute_received {:wrote, _}
  end

  test "a big frame or a flush behind small ones ends the batch, and is done in its turn",
       %{writer: w} do
    small = fn n -> :binary.copy(<<n>>, 10) end
    big = :binary.copy(<<0xBB>>, 200_000)
    ref = make_ref()

    :ok = :sys.suspend(w)
    Writer.write(w, small.(1))
    Writer.write(w, small.(2))
    Writer.write(w, big)
    Writer.write(w, small.(3))
    Writer.flush(w, ref)
    Writer.write(w, small.(4))
    :ok = :sys.resume(w)

    # A second flush, to wait on: the first stays in the mailbox, in its place.
    last = make_ref()
    Writer.flush(w, last)
    assert_receive {:flushed, ^w, ^last}, 5_000

    {:messages, messages} = Process.info(self(), :messages)
    writes = for {:wrote, bytes} <- messages, do: bytes
    frame = fn f -> <<byte_size(f)::32, f::binary>> end

    # On the wire, as packet: 4 would have written them, in order.
    assert IO.iodata_to_binary(writes) ==
             Enum.map_join([small.(1), small.(2), big, small.(3), small.(4)], frame)

    # The two before the big frame went together; the big one in slices.
    assert hd(writes) == frame.(small.(1)) <> frame.(small.(2))
    assert length(writes) > 4

    # The flush came after all handed over before it was written, and
    # before what came after it.
    {before, _} = Enum.split_while(messages, &(not match?({:flushed, _, ^ref}, &1)))
    sent_before = IO.iodata_to_binary(for {:wrote, bytes} <- before, do: bytes)
    assert byte_size(sent_before) == 4 * 4 + 30 + 200_000

    written = for {:written, ^w, n} <- messages, do: n
    assert Enum.sum(written) == 40 + 200_000
  end

  test "a batch is bounded in frames and in bytes", %{writer: w} do
    :ok = :sys.suspend(w)
    for _ <- 1..200, do: Writer.write(w, :binary.copy(<<1>>, 100))
    for _ <- 1..20, do: Writer.write(w, :binary.copy(<<2>>, 16_000))
    :ok = :sys.resume(w)
    Writer.flush(w, make_ref())
    assert_receive {:flushed, ^w, _}, 5_000

    {:messages, messages} = Process.info(self(), :messages)
    sizes = for {:wrote, bytes} <- messages, do: byte_size(bytes)
    assert Enum.sum(sizes) == 200 * 104 + 20 * 16_004
    # At most 64 frames in a write, and no more than a slice and a frame.
    assert Enum.all?(sizes, &(&1 <= 64 * 104 or &1 <= 65_536 + 16_004))
    assert hd(sizes) == 64 * 104
    assert Enum.max(sizes) <= 65_536 + 16_004
  end

  # The frames in what was written, decoded.
  defp frames(<<>>), do: []

  defp frames(<<n::32, frame::binary-size(n), rest::binary>>),
    do: [:erlang.binary_to_term(frame) | frames(rest)]

  defp wrote(messages), do: IO.iodata_to_binary(for {:wrote, bytes} <- messages, do: bytes)

  defp written(messages, w), do: Enum.sum(for {:written, ^w, n} <- messages, do: n)

  defp settle(w) do
    ref = make_ref()
    Writer.flush(w, ref)
    assert_receive {:flushed, ^w, ^ref}, 5_000
    {:messages, messages} = Process.info(self(), :messages)
    messages
  end

  defp drain do
    receive do
      _ -> drain()
    after
      0 -> :ok
    end
  end

  test "a message in parts goes a part at a time, and a frame handed over after it goes between",
       %{writer: w} do
    head = :erlang.term_to_binary({:cast, 1, 200_000})
    body = :crypto.strong_rand_bytes(200_000)
    small = :erlang.term_to_binary({:ack, 3})

    # The first bulk of a connection waits for a ping to be answered.
    Writer.parts(w, :erlang.term_to_binary({:cast, 0, 1}), "x")
    learned(w)
    settle(w)
    drain()

    :ok = :sys.suspend(w)
    Writer.parts(w, head, body)
    Writer.write(w, small)
    :ok = :sys.resume(w)
    messages = settle(w)

    assert [{:cast, 1, 200_000} | rest] = frames(wrote(messages))
    {before, [{:ack, 3} | later]} = Enum.split_while(rest, &match?({:part, _}, &1))
    assert before != [] and later != [], "the ack did not go between two parts"
    parts = for {:part, part} <- before ++ later, do: part
    assert Enum.all?(parts, &(byte_size(&1) <= 65_536))
    assert IO.iodata_to_binary(parts) == body

    # Bytes as the outbox counted them: the frames, and the message.
    assert written(messages, w) == byte_size(head) + byte_size(body) + byte_size(small)
  end

  test "the part frame is the ETF of {:part, bytes}" do
    bytes = :crypto.strong_rand_bytes(300)
    assert Writer.part_head(300) <> bytes == :erlang.term_to_binary({:part, bytes})
  end

  test "a call whose caller stopped waiting before its turn is dropped, and counted written",
       %{writer: w} do
    past = System.monotonic_time(:millisecond) - 1
    later = System.monotonic_time(:millisecond) + 60_000
    late = :erlang.term_to_binary({:call, 0, "late", 10})
    big = :erlang.term_to_binary({:call, 1, 100_000, 10})
    fine = :erlang.term_to_binary({:call, 2, "fine", 60_000})

    :ok = :sys.suspend(w)
    Writer.write(w, late, past)
    Writer.parts(w, big, :binary.copy(<<1>>, 100_000), past)
    Writer.write(w, fine, later)
    :ok = :sys.resume(w)
    messages = settle(w)

    assert frames(wrote(messages)) == [{:call, 2, "fine", 60_000}]
    total = byte_size(late) + byte_size(big) + 100_000 + byte_size(fine)
    assert written(messages, w) == total
  end

  test "past the messages that may be in parts at once, the next waits, and what comes after it",
       %{writer: w} do
    most = Tether.Peer.Core.most_in_parts()
    body = :binary.copy(<<7>>, 70_000)

    :ok = :sys.suspend(w)

    for seq <- 1..(most + 1),
        do: Writer.parts(w, :erlang.term_to_binary({:cast, seq, 70_000}), body)

    Writer.write(w, :erlang.term_to_binary({:ack, 1}))
    :ok = :sys.resume(w)
    messages = settle(w)

    frames = frames(wrote(messages))
    heads = for {:cast, seq, _} <- frames, do: seq
    assert heads == Enum.to_list(1..(most + 1))

    # The last cast's frame went only once the first message was whole
    # (70,000 bytes: two parts), and the ack after it.
    at = fn frame -> Enum.find_index(frames, &(&1 == frame)) end
    last = at.({:cast, most + 1, 70_000})
    assert Enum.count(Enum.take(frames, last), &match?({:part, _}, &1)) >= 2
    assert at.({:ack, 1}) > last

    # Every part, in the order the messages were said.
    parts = for {:part, part} <- frames, do: part
    assert IO.iodata_to_binary(parts) == :binary.copy(body, most + 1)
  end

  describe "bulk runs only so far ahead of what has arrived (#102)" do
    # The most a link that nothing has been heard over yet lets out.
    @floor 16_384
    @ping :erlang.term_to_binary({:ping, 1, 0})

    # What was heard of it, once it writes no more until it is handed
    # something or told of an answer. It says so itself (`doing`): between
    # two pieces it is asked just as readily, with more to write.
    defp quiet(w) do
      if :sys.get_state(w).doing == :writing do
        quiet(w)
      else
        {:messages, messages} = Process.info(self(), :messages)
        messages
      end
    end

    defp marks(messages, w), do: Enum.count(messages, &(&1 == {:mark, w}))

    # What the peer does when it is asked for a ping.
    defp ping(w) do
      Writer.marked(w)
      Writer.write(w, @ping)
    end

    # The first ping asked for goes alone, and is answered: then bulk goes.
    defp learned(w) do
      messages = quiet(w)
      assert marks(messages, w) == 1
      refute Enum.any?(frames(wrote(messages)), &bulk?/1)
      ping(w)
      Writer.landed(w, 0)
      quiet(w)
    end

    defp bulk?(frame), do: elem(frame, 0) in [:part, :bytes]

    # Every ping asked for after `done` of them, written and answered,
    # until no more are.
    defp land(w, done) do
      messages = quiet(w)

      case marks(messages, w) do
        ^done ->
          messages

        asked ->
          for _ <- 1..(asked - done) do
            ping(w)
            Writer.landed(w, 0)
          end

          land(w, asked)
      end
    end

    test "a stream's bytes wait here until a ping after them is answered, and a message goes past them",
         %{writer: w} do
      bytes = :crypto.strong_rand_bytes(60_000)
      head = Tether.Peer.Core.bytes_head(1, 60_000)
      Writer.stream(w, 1, [head, bytes], byte_size(head) + 60_000)
      messages = learned(w)
      sent = for {:bytes, 1, piece} <- frames(wrote(messages)), do: piece
      ahead = IO.iodata_length(sent)
      assert ahead > div(@floor, 2) and ahead <= @floor
      assert marks(messages, w) == 2

      # A call is written now, ahead of the rest of the stream.
      Writer.write(w, :erlang.term_to_binary({:cancel, 1}))
      assert {:cancel, 1} = List.last(frames(wrote(quiet(w))))

      # Each answer lets more out, to the last byte, in order.
      messages = land(w, 1)
      frames = frames(wrote(messages))
      assert IO.iodata_to_binary(for {:bytes, 1, piece} <- frames, do: piece) == bytes
      others = for frame <- frames, not bulk?(frame), do: byte_size(:erlang.term_to_binary(frame))
      assert written(messages, w) == byte_size(head) + 60_000 + Enum.sum(others)
    end

    test "a stream's end or reset waits for its bytes, and for no answer of its own", %{writer: w} do
      done = :erlang.term_to_binary({:end, 1})
      Writer.stream(w, 1, done, byte_size(done))
      assert [{:end, 1}] = frames(wrote(quiet(w)))

      bytes = :crypto.strong_rand_bytes(10)
      head = Tether.Peer.Core.bytes_head(3, 10)
      Writer.stream(w, 3, [head, bytes], byte_size(head) + 10)
      last = :erlang.term_to_binary({:end, 3})
      Writer.stream(w, 3, last, byte_size(last))
      assert [{:end, 1}] = frames(wrote(quiet(w)))
      frames = frames(wrote(learned(w)))
      assert [{:bytes, 3, ^bytes}, {:end, 3}] = Enum.take(frames, -2)
    end

    test "so do the parts of a message", %{writer: w} do
      body = :crypto.strong_rand_bytes(300_000)
      Writer.parts(w, :erlang.term_to_binary({:cast, 1, 300_000}), body)
      frames = frames(wrote(learned(w)))
      assert Enum.sum(for {:part, p} <- frames, do: byte_size(p)) in 8_192..@floor

      frames = frames(wrote(land(w, 1)))
      assert IO.iodata_to_binary(for {:part, p} <- frames, do: p) == body
    end

    test "answers taken among small frames count as well", %{writer: w} do
      body = :crypto.strong_rand_bytes(60_000)
      Writer.parts(w, :erlang.term_to_binary({:cast, 1, 60_000}), body)
      assert marks(learned(w), w) == 2
      ping(w)
      quiet(w)

      :ok = :sys.suspend(w)
      Writer.write(w, :erlang.term_to_binary({:cancel, 1}))
      Writer.landed(w, 0)
      Writer.write(w, :erlang.term_to_binary({:cancel, 2}))
      :ok = :sys.resume(w)

      frames = frames(wrote(land(w, 2)))
      assert {:cancel, 1} in frames and {:cancel, 2} in frames
      assert IO.iodata_to_binary(for {:part, p} <- frames, do: p) == body
    end

    test "a ping is asked for when bulk runs out, so all of it is known to have arrived, and a pause forgets nothing",
         %{writer: w} do
      parts = fn seq, size ->
        Writer.parts(w, :erlang.term_to_binary({:cast, seq, size}), :binary.copy("x", size))
      end

      parts.(1, 3_000_000)
      asked = marks(land(w, 0), w)
      %{pace: pace} = :sys.get_state(w)
      assert Tether.Pace.ahead(pace) == 0
      assert pace.limit > @floor

      # Far less than an eighth of the limit: a ping is wanted all the same.
      parts.(2, 100)
      assert marks(quiet(w), w) == asked + 1
      land(w, asked)
      %{pace: later} = :sys.get_state(w)
      assert Tether.Pace.ahead(later) == 0
      assert later.limit >= div(pace.limit * 9, 10)
    end

    # The ping asked for would wait behind what is held, and what is held
    # waits for the parts: they go whatever has been answered.
    test "a message others are held for is not kept waiting", %{writer: w} do
      most = Tether.Peer.Core.most_in_parts()

      for n <- 1..(most + 1),
          do:
            Writer.parts(w, :erlang.term_to_binary({:cast, n, 66_000}), :binary.copy("x", 66_000))

      Writer.write(w, @ping)
      assert {:ping, 1, 0} in frames(wrote(quiet(w)))
    end

    # It is the socket that says whether the other end takes any: a slow
    # one that does may answer later than that.
    test "with no answer within send_timeout, bulk goes on until there is one" do
      t = %Transport{mod: Recorder, kind: :recorder, socket: self()}
      {:ok, w} = Writer.start_link({t, self(), true, 100, 60_000})
      body = :binary.copy("x", 1_000_000)
      Writer.parts(w, :erlang.term_to_binary({:cast, 1, 1_000_000}), body)
      assert_receive {:mark, ^w}, 5_000
      # Never answered, and all of it goes.
      whole(w, 1_000_000)
      refute_received {:tether_send_failed, ^t, _}
      GenServer.stop(w)
    end

    defp whole(_w, left) when left <= 0, do: :ok

    defp whole(w, left) do
      assert_receive {:written, ^w, n}, 5_000
      whole(w, left - n)
    end
  end
end
