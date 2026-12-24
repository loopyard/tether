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
        [protocol: "wire_streams", hello: %{id: System.unique_integer()}] ++ opts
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
        [:echo, {:bytes, 1, :not_bytes}]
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

    one_of([
      tuple({constant(:open), id, open, n}),
      tuple({constant(:accept), id, n}),
      tuple({constant(:refuse), id, reason}),
      tuple({constant(:bytes), id, bytes}),
      tuple({constant(:credit), id, n}),
      tuple({constant(:end), id}),
      tuple({constant(:reset), id, reason})
    ])
  end
end
