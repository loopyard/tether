defmodule Tether.StreamWireTest.Handler do
  @moduledoc false
  @behaviour Tether.Handler

  @impl true
  def handle_call(:ping, _peer), do: :pong

  @impl true
  def handle_stream(:echo, _peer) do
    {:accept,
     fn stream ->
       Enum.each(stream, &(:ok = Tether.Stream.send(stream, &1)))
       :ok = Tether.Stream.close(stream)
     end}
  end

  # Takes the stream and never reads it.
  def handle_stream(:hold, _peer), do: {:accept, fn _stream -> Process.sleep(:infinity) end}
end

defmodule Tether.StreamWireTest do
  @moduledoc """
  Streams' frames from a peer that doesn't keep to docs/wire.md: each
  one the page says closes the connection closes it, and nothing else;
  one for a stream that is over is dropped; a window is held to; and
  whatever comes, the listener and its other connections go on.
  """
  use ExUnit.Case, async: true
  use ExUnitProperties

  alias Tether.Codec
  alias Tether.StreamWireTest.Handler
  alias Tether.Test.Wire

  @window 1_000
  @max 0x7FFFFFFF

  setup do
    {:ok, listener} =
      Tether.listen(
        protocol: "wire_streams",
        handler: Handler,
        transport: :tcp,
        anyone: true,
        port: 0,
        max_streams: 2,
        stream_window_bytes: @window,
        authenticate: fn hello -> {:ok, hello[:id]} end
      )

    on_exit(fn -> Tether.stop(listener) end)
    %{listener: listener, port: Tether.address(listener)}
  end

  defp client(port, opts \\ []) do
    {s, {:ready, 1}} =
      Wire.handshake(
        port,
        Keyword.merge([protocol: "wire_streams", hello: %{id: System.unique_integer()}], opts)
      )

    s
  end

  # The frames that come until `match` says one is what was waited for;
  # {:error, :closed} if the server closes first.
  defp until(s, match, timeout \\ 5_000) do
    case Wire.recv_term(s, timeout) do
      # Every ping is answered, or a stream's bytes would wait for it.
      {:ok, {:ping, _, _}} ->
        _ = Wire.send_term(s, Wire.beat(:pong))
        until(s, match, timeout)

      {:ok, frame} ->
        if match.(frame), do: {:ok, frame}, else: until(s, match, timeout)

      error ->
        error
    end
  end

  # The server closed the connection, having sent nothing that answers.
  defp closed?(s) do
    case until(s, fn _ -> false end) do
      {:error, :closed} -> true
      _ -> false
    end
  end

  # The connection is up: a call is answered.
  defp answers?(s, ref \\ 900) do
    :ok = Wire.send_term(s, {:call, ref, :ping, 5_000})
    match?({:ok, _}, until(s, &match?({:reply, ^ref, :pong}, &1)))
  end

  defp open(s, id, what, window \\ 65_536),
    do: Wire.send_term(s, {:open, id, Codec.encode(what), window})

  # A stream the client opens and the server's handler accepts.
  defp accepted(s, id, what) do
    :ok = open(s, id, what)
    {:ok, {:accept, ^id, window}} = until(s, &match?({:accept, ^id, _}, &1))
    window
  end

  describe "a frame the page says closes" do
    test "closes the connection as it comes, and the listener goes on", %{port: port} do
      reason = Codec.encode(:no)

      hostile = [
        # Never opened.
        [{:bytes, 1, "x"}],
        [{:credit, 1, 1}],
        [{:end, 1}],
        [{:reset, 3, reason}],
        [{:accept, 1, 10}],
        [{:refuse, 1, reason}],
        # An open with the server's own kind of id, or one not above the
        # last, or past the largest; a window that can't be.
        [{:open, 2, Codec.encode(:echo), 10}],
        [{:open, 0, Codec.encode(:echo), 10}],
        [{:open, -1, Codec.encode(:echo), 10}],
        [{:open, @max + 2, Codec.encode(:echo), 10}],
        [{:open, 1, Codec.encode(:echo), 0}],
        [{:open, 1, Codec.encode(:echo), @max + 1}],
        [{:open, 1, Codec.encode(:echo), :lots}],
        [{:open, 1, :echo, 10}],
        [{:open, 3, Codec.encode(:echo), 10}, {:open, 1, Codec.encode(:echo), 10}],
        # On a stream that is open: empty bytes, too many, after its end;
        # a credit of nothing or past the largest; an accept again; a
        # reason too long.
        [:echo, {:bytes, 1, ""}],
        [:echo, {:bytes, 1, :binary.copy("x", 65_537)}],
        [:hold, {:end, 1}, {:bytes, 1, "x"}],
        [:hold, {:end, 1}, {:end, 1}],
        [:echo, {:credit, 1, 0}],
        [:echo, {:credit, 1, @max}],
        [:echo, {:accept, 1, 10}],
        [:echo, {:reset, 1, :binary.copy("x", 1_025)}],
        [:echo, {:bytes, 1, :not_bytes}],
        # A key or a hello of another size, a window that can't be, what
        # it is for not as bytes.
        [{:keep, 1, Codec.encode(:echo), 10, <<0::120>>, <<0::192>>}],
        [{:keep, 1, Codec.encode(:echo), 10, <<0::128>>, <<0::184>>}],
        [{:keep, 1, Codec.encode(:echo), 0, <<0::128>>, <<0::192>>}],
        [{:keep, 1, :echo, 10, <<0::128>>, <<0::192>>}],
        [{:keep, 2, Codec.encode(:echo), 10, <<0::128>>, <<0::192>>}],
        [{:resume, 1, 10, <<0::136>>, <<0::192>>}],
        [{:resume, 1, 10, <<0::128>>, <<>>}],
        [{:resume, 1, 10, :key, <<0::192>>}]
      ]

      for frames <- hostile do
        s = client(port)

        for frame <- frames do
          case frame do
            what when what in [:echo, :hold] -> accepted(s, 1, what)
            frame -> Wire.send_term(s, frame)
          end
        end

        assert closed?(s), "#{inspect(frames)} did not close the connection"
      end

      assert answers?(client(port))
    end

    test "bytes past the window close it as :overloaded", %{port: port} do
      s = client(port)
      assert accepted(s, 1, :hold) == @window
      :ok = Wire.send_term(s, {:bytes, 1, :binary.copy("x", @window)})
      assert answers?(s)
      :ok = Wire.send_term(s, {:bytes, 1, "x"})
      assert closed?(s)
    end

    test "a peer on revision 5 has no streams: a stream frame there is no envelope", %{port: port} do
      s = client(port, revisions: [5])
      assert answers?(s)
      :ok = open(s, 1, :echo)
      assert closed?(s)
    end
  end

  describe "a stream that outlives its connection, written by hand from the page" do
    @key :binary.copy(<<7>>, 16)

    defp hello(got, read, window \\ 1_000, ms \\ 5_000),
      do: <<got::64, read::64, window::32, ms::32>>

    defp piece(bytes), do: <<0, byte_size(bytes)::32, bytes::binary>>

    # What comes on the leg until it is `n` bytes or more.
    defp leg(s, id, n, read \\ "") do
      if byte_size(read) >= n do
        read
      else
        {:ok, {:bytes, ^id, more}} = until(s, &match?({:bytes, ^id, _}, &1))
        leg(s, id, n, read <> more)
      end
    end

    defp keep(s, id, what, key \\ @key),
      do: Wire.send_term(s, {:keep, id, Codec.encode(what), 65_536, key, hello(0, 0)})

    defp ended(s, id),
      do: until(s, &(match?({:reset, ^id, _}, &1) or match?({:refuse, ^id, _}, &1)))

    test "carries on from the offsets the page gives, and says its end until it is heard", %{
      port: port
    } do
      id = System.unique_integer()
      s = client(port, hello: %{id: id})
      :ok = keep(s, 1, :echo)
      assert {:ok, {:accept, 1, _}} = until(s, &match?({:accept, 1, _}, &1))
      :ok = Wire.send_term(s, {:bytes, 1, piece("hello, ")})
      expected = hello(0, 0) <> piece("hello, ")
      assert leg(s, 1, byte_size(expected)) == expected
      :gen_tcp.close(s)

      # This side got four of the seven bytes echoed, and says so. The
      # rest come, and then what is sent now.
      s = client(port, hello: %{id: id})
      :ok = Wire.send_term(s, {:resume, 1, 65_536, @key, hello(4, 4)})
      assert {:ok, {:accept, 1, _}} = until(s, &match?({:accept, 1, _}, &1))
      expected = hello(7, 7) <> piece("o, ")
      assert leg(s, 1, byte_size(expected)) == expected
      :ok = Wire.send_term(s, {:bytes, 1, piece("again") <> <<2>>})
      # It has the end, and then its own bytes and its own end.
      said = leg(s, 1, byte_size(piece("again")) + 2)
      assert :binary.match(said, piece("again")) != :nomatch
      assert <<4>> == said |> String.replace(piece("again"), "") |> String.replace(<<2>>, "")
      :gen_tcp.close(s)

      # Not told that this side has its end, it says it again.
      s = client(port, hello: %{id: id})
      :ok = Wire.send_term(s, {:resume, 1, 65_536, @key, hello(12, 12)})
      assert {:ok, {:accept, 1, _}} = until(s, &match?({:accept, 1, _}, &1))
      assert leg(s, 1, 26) == hello(12, 12) <> <<4, 2>>
      :ok = Wire.send_term(s, {:bytes, 1, <<4>>})
      # Now it is over, and it ends the leg; asked again, it says so.
      assert {:ok, {:end, 1}} = until(s, &match?({:end, 1}, &1))
      :ok = Wire.send_term(s, {:end, 1})
      :ok = Wire.send_term(s, {:resume, 3, 65_536, @key, hello(12, 12)})
      done = Codec.encode(:done)
      assert {:ok, {:refuse, 3, ^done}} = ended(s, 3)
      assert answers?(s)
    end

    test "the key is good only for the id that opened the stream", %{port: port} do
      id = System.unique_integer()
      s = client(port, hello: %{id: id})
      :ok = keep(s, 1, :hold)
      assert {:ok, {:accept, 1, _}} = until(s, &match?({:accept, 1, _}, &1))
      :gen_tcp.close(s)
      other = client(port)
      gone = Codec.encode(:gone)
      :ok = Wire.send_term(other, {:resume, 1, 65_536, @key, hello(0, 0)})
      assert {:ok, {:refuse, 1, ^gone}} = ended(other, 1)
      s = client(port, hello: %{id: id})
      :ok = Wire.send_term(s, {:resume, 1, 65_536, @key, hello(0, 0)})
      assert {:ok, {:accept, 1, _}} = until(s, &match?({:accept, 1, _}, &1))
    end

    test "what can't be true of it ends the stream, and not the connection", %{port: port} do
      for bad <- [
            # A piece of no kind, of no bytes, past the window, read more
            # than was sent, a reason too long, an answer to nothing said.
            <<6>>,
            <<0, 0::32>>,
            piece(:binary.copy("x", 1_001)),
            <<1, 1::64>>,
            <<3, 1_025::16>>,
            <<4>>,
            <<5>>,
            <<2, 0, 1::32, "x">>,
            <<2, 2>>,
            <<3, 0::16, 3, 0::16>>
          ] do
        s = client(port)
        :ok = keep(s, 1, :hold)
        assert {:ok, {:accept, 1, _}} = until(s, &match?({:accept, 1, _}, &1))

        # The leg has the server's window too, 1,000 bytes: more goes once
        # there is credit for it.
        {first, rest} = split(bad, 600)
        :ok = Wire.send_term(s, {:bytes, 1, first})

        if rest != "" do
          assert {:ok, {:credit, 1, _}} = until(s, &match?({:credit, 1, _}, &1))
          :ok = Wire.send_term(s, {:bytes, 1, rest})
        end

        assert {:ok, {:reset, 1, _}} = ended(s, 1), "#{inspect(bad, limit: 12)} was taken"
        assert answers?(s)
      end
    end

    test "a hello that can't be true ends it, and one of an unknown key is refused :gone", %{
      port: port
    } do
      gone = Codec.encode(:gone)
      busy = Codec.encode(:busy)

      for bad <- [
            hello(1, 0),
            hello(0, 1),
            hello(0, 0, 999),
            hello(0, 0, 1_000, 5_001),
            hello(0xFFFFFFFFFFFFFFFF, 0)
          ] do
        id = System.unique_integer()
        s = client(port, hello: %{id: id})
        :ok = keep(s, 1, :hold)
        assert {:ok, {:accept, 1, _}} = until(s, &match?({:accept, 1, _}, &1))
        # A second leg on the connection it has one on: not now.
        :ok = Wire.send_term(s, {:resume, 3, 65_536, @key, hello(0, 0)})
        assert {:ok, {:refuse, 3, ^busy}} = ended(s, 3)
        :gen_tcp.close(s)
        s = client(port, hello: %{id: id})
        :ok = Wire.send_term(s, {:resume, 1, 65_536, @key, bad})
        assert {:ok, {:refuse, 1, ^gone}} = ended(s, 1)
        # It is gone for good.
        :ok = Wire.send_term(s, {:resume, 3, 65_536, @key, hello(0, 0)})
        assert {:ok, {:refuse, 3, ^gone}} = ended(s, 3)
        assert answers?(s)
      end

      s = client(port)
      :ok = Wire.send_term(s, {:resume, 1, 65_536, @key, hello(0, 0)})
      assert {:ok, {:refuse, 1, ^gone}} = ended(s, 1)
      assert answers?(s)
    end

    test "the first hello of no window is refused, and a key in use is not taken again", %{
      port: port
    } do
      s = client(port)
      open = Codec.encode(:hold)
      :ok = Wire.send_term(s, {:keep, 1, open, 65_536, @key, hello(0, 0, 0)})
      assert {:ok, {:refuse, 1, _}} = ended(s, 1)
      :ok = keep(s, 3, :hold)
      assert {:ok, {:accept, 3, _}} = until(s, &match?({:accept, 3, _}, &1))
      :ok = keep(s, 5, :hold)
      assert {:ok, {:refuse, 5, _}} = ended(s, 5)
      assert answers?(s)
    end

    test "a peer on revision 6 has none: either frame closes its connection", %{port: port} do
      for frame <- [
            {:keep, 1, Codec.encode(:echo), 10, @key, hello(0, 0)},
            {:resume, 1, 10, @key, hello(0, 0)}
          ] do
        s = client(port, revisions: [5, 6])
        accepted(s, 1, :hold)
        assert answers?(s)
        :ok = Wire.send_term(s, put_elem(frame, 1, 3))
        assert closed?(s)
      end
    end

    defp split(bytes, n) do
      n = min(n, byte_size(bytes))
      <<first::binary-size(^n), rest::binary>> = bytes
      {first, rest}
    end
  end

  describe "what is not closed" do
    test "a frame for a stream that is over is dropped", %{port: port} do
      s = client(port)
      accepted(s, 1, :echo)
      :ok = Wire.send_term(s, {:reset, 1, Codec.encode(:enough)})

      for frame <- [
            {:bytes, 1, "late"},
            {:credit, 1, 10},
            {:end, 1},
            {:reset, 1, Codec.encode(:again)}
          ],
          do: :ok = Wire.send_term(s, frame)

      assert answers?(s)
    end

    test "an open past max_streams is refused :busy, and the connection stays up", %{port: port} do
      s = client(port)
      accepted(s, 1, :hold)
      accepted(s, 3, :hold)
      :ok = open(s, 5, :hold)
      busy = Codec.encode(:busy)
      assert {:ok, {:refuse, 5, ^busy}} = until(s, &match?({:refuse, 5, _}, &1))
      assert answers?(s)
    end

    test "an open no clause matches is refused :not_understood", %{port: port} do
      s = client(port)
      :ok = open(s, 1, {:what, "is this"})
      no = Codec.encode(:not_understood)
      assert {:ok, {:refuse, 1, ^no}} = until(s, &match?({:refuse, 1, _}, &1))
      assert answers?(s)
    end

    test "bytes go back in order, and credit comes as they are read", %{port: port} do
      s = client(port)
      # The server holds 1,000 bytes; it says it read them once it has
      # read half.
      @window = accepted(s, 1, :echo)
      :ok = Wire.send_term(s, {:bytes, 1, :binary.copy("a", 600)})
      assert {:ok, {:credit, 1, 600}} = until(s, &match?({:credit, 1, _}, &1))
      assert {:ok, {:bytes, 1, echoed}} = until(s, &match?({:bytes, 1, _}, &1))
      assert echoed == :binary.copy("a", 600)
      :ok = Wire.send_term(s, {:end, 1})
      assert {:ok, {:end, 1}} = until(s, &match?({:end, 1}, &1))
    end
  end

  describe "whatever comes" do
    property "nothing a client sends about streams takes down the listener or another connection",
             %{listener: listener, port: port} do
      steady = client(port)

      check all(frames <- list_of(frame(), min_length: 1, max_length: 8), max_runs: 60) do
        s = client(port)
        # A send after the server closed fails, and that is fine.
        for frame <- frames, do: Wire.send_term(s, frame)
        :gen_tcp.close(s)
      end

      assert Process.alive?(listener)
      assert answers?(steady)
      assert answers?(client(port))
    end
  end

  defp frame do
    id = one_of([integer(-1..6), constant(@max), constant(@max + 1), atom(:alphanumeric)])
    n = one_of([integer(-1..2_000), constant(@max), constant(@max + 1)])
    bytes = one_of([binary(max_length: 1_200), constant(:binary.copy("x", 65_537))])
    reason = one_of([constant(Codec.encode(:no)), binary(max_length: 1_100)])

    open =
      one_of([
        constant(Codec.encode(:echo)),
        constant(Codec.encode(:hold)),
        constant(Codec.encode({:nope, 1})),
        binary(max_length: 50)
      ])

    key = one_of([constant(<<1::128>>), binary(max_length: 17)])
    offset = integer(0..3)

    hello =
      one_of([
        binary(max_length: 25),
        map({offset, offset, integer(0..1_001), integer(0..5_000)}, fn {got, read, window, ms} ->
          <<got::64, read::64, window::32, ms::32>>
        end)
      ])

    one_of([
      tuple({constant(:open), id, open, n}),
      tuple({constant(:accept), id, n}),
      tuple({constant(:refuse), id, reason}),
      tuple({constant(:bytes), id, bytes}),
      tuple({constant(:credit), id, n}),
      tuple({constant(:end), id}),
      tuple({constant(:reset), id, reason}),
      tuple({constant(:keep), id, open, n, key, hello}),
      tuple({constant(:resume), id, n, key, hello})
    ])
  end
end
