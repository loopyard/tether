defmodule Tether.StreamTest.Handler do
  @moduledoc false
  # Both sides' handler for the protocol "streams". The test is found in
  # the assigns, as `peer.assigns.test`.
  @behaviour Tether.Handler

  alias Tether.Stream

  @impl true
  def handle_call(:ping, _peer), do: :pong

  @impl true
  # Every byte back, in order, then this side's end.
  def handle_stream(:echo, _peer), do: {:accept, &echo/1}

  # Reads to the end, and tells the test how many bytes and their hash.
  def handle_stream(:sink, peer) do
    {:accept,
     fn stream ->
       {n, hash} =
         Enum.reduce(stream, {0, :crypto.hash_init(:sha256)}, fn bytes, {n, hash} ->
           {n + byte_size(bytes), :crypto.hash_update(hash, bytes)}
         end)

       tell(peer, {:sunk, n, :crypto.hash_final(hash)})
     end}
  end

  # `n` chunks of 64 KB, made as they go, then this side's end.
  def handle_stream({:source, n}, _peer) when is_integer(n) and n >= 0 do
    {:accept,
     fn stream ->
       0..(n - 1)//1 |> Elixir.Stream.map(&chunk/1) |> Enum.into(stream)
       :ok = Stream.close(stream)
     end}
  end

  # Reads once, and returns whatever it was told.
  def handle_stream(:once, _peer), do: {:accept, &Stream.recv/1}

  # Reads to the end, answers, and returns: the stream is over with it.
  def handle_stream(:answer, _peer) do
    {:accept, fn stream -> :ok = Stream.send(stream, Enum.into(stream, "")) end}
  end

  # Never looks at its stream again: it goes on until it is told, and what
  # it traps is no reason to end.
  def handle_stream(:deaf, peer) do
    {:accept,
     fn _stream ->
       Process.flag(:trap_exit, true)
       tell(peer, {:deaf, self()})

       receive do
         :return -> :ok
       end
     end}
  end

  # Gives the stream to the test and goes on, saying what it is told.
  def handle_stream(:gives, peer) do
    {:accept,
     fn stream ->
       Process.flag(:trap_exit, true)
       :ok = Stream.controlling_process(stream, peer.assigns.test)
       tell(peer, {:gave, self(), stream})

       receive do
         {:tether_stream, _, _} = message -> tell(peer, {:told, message})
       end

       Process.sleep(:infinity)
     end}
  end

  # Gives the stream to the test, which does with it as it likes.
  def handle_stream(:give, peer) do
    {:accept,
     fn stream ->
       :ok = Stream.controlling_process(stream, peer.assigns.test)
       tell(peer, {:given, stream})
     end}
  end

  # Takes the stream, tells the test, and waits to be told what to do.
  def handle_stream(:hold, peer) do
    {:accept,
     fn stream ->
       tell(peer, {:holding, self(), stream})

       receive do
         :return -> :ok
         :crash -> exit(:on_purpose)
         {:run, fun} -> fun.(stream)
       end
     end}
  end

  # The same, opened with something of the test's own beside it.
  def handle_stream({:hold, _what}, peer), do: handle_stream(:hold, peer)

  # docs/streams.md's far end: connects to `port` on this machine, and
  # forwards the stream to it and back.
  def handle_stream({:tcp, port}, _peer) when port in 1..65_535 do
    {:accept,
     fn stream ->
       {:ok, socket} =
         :gen_tcp.connect(~c"127.0.0.1", port, [:binary, active: false, exit_on_close: false])

       Tether.StreamTest.Forward.both(socket, stream)
     end}
  end

  # Never decides.
  def handle_stream(:undecided, peer) do
    tell(peer, {:deciding, self()})
    Process.sleep(:infinity)
  end

  def handle_stream({:refuse, reason}, _peer), do: {:refuse, reason}
  def handle_stream(:raise, _peer), do: raise("no stream for you")
  def handle_stream(:nonsense, _peer), do: :nonsense

  # The same 64 KB for each `i`, so the reader can check what it got.
  def chunk(i), do: <<i::64, :binary.copy(<<rem(i, 251)>>, 65_528)::binary>>

  defp echo(stream) do
    Enum.each(stream, &(:ok = Stream.send(stream, &1)))
    :ok = Stream.close(stream)
  end

  defp tell(peer, message), do: send(peer.assigns.test, message)
end

defmodule Tether.StreamTest.Messages do
  @moduledoc false
  # A side that speaks messages and never wrote handle_stream/2.
  @behaviour Tether.Handler

  @impl true
  def handle_call(:ping, _peer), do: :pong
end

# Before the tests that use it: they may start as soon as they are compiled.
defmodule Tether.StreamTest.Forward do
  @moduledoc false
  # docs/streams.md, "Forward a TCP connection", as written there.

  def forward(socket, peer, port) do
    {:ok, stream} = Tether.Stream.open(peer, {:tcp, port})
    both(socket, stream)
  end

  # Socket to stream in a task, stream to socket here; the owner returns
  # once both directions are done.
  def both(socket, stream) do
    sending = Task.async(fn -> pump(socket, stream) end)
    Enum.each(stream, &:gen_tcp.send(socket, &1))
    :gen_tcp.shutdown(socket, :write)
    Task.await(sending, :infinity)
  end

  defp pump(socket, stream) do
    case :gen_tcp.recv(socket, 0) do
      {:ok, bytes} ->
        :ok = Tether.Stream.send(stream, bytes)
        pump(socket, stream)

      {:error, _closed} ->
        Tether.Stream.close(stream)
    end
  end
end

defmodule Tether.StreamTest do
  @moduledoc """
  Streams over a real connection (docs/streams.md): ordered bytes both
  ways, a window each, ending cleanly or told why not.
  """
  use ExUnit.Case, async: true

  import Tether.Test.Helpers

  alias Tether.Stream
  alias Tether.StreamTest.{Handler, Messages}
  alias Tether.Test.Listening

  @fast [heartbeat_ms: 200, dead_after_ms: 3_000]

  # A listener and a client over plain TCP on loopback, unless
  # `transport:` says otherwise; both find the test in their assigns.
  # `server:` and `client:` are each side's own options.
  defp pair(opts \\ []) do
    {server, opts} = Keyword.pop(opts, :server, [])
    {client, opts} = Keyword.pop(opts, :client, [])
    {transport, opts} = Keyword.pop(opts, :transport, :tcp)
    {listen_at, dial_at} = where(transport)
    test = self()

    {:ok, listener} =
      Tether.listen(
        server ++
          opts ++
          listen_at ++
          [
            protocol: "streams",
            handler: Handler,
            authenticate: fn hello -> {:ok, hello["id"], %{test: test}} end
          ] ++ @fast
      )

    on_exit(fn -> Tether.stop(listener) end)

    {:ok, c} =
      Tether.connect(
        client ++
          opts ++
          dial_at.(listener) ++
          [
            protocol: "streams",
            handler: Handler,
            hello: %{"id" => "c"},
            assigns: %{test: test},
            backoff_ms: {20, 200}
          ] ++ @fast
      )

    on_exit(fn -> Tether.stop(c) end)
    wait_up(c)
    {listener, c, Listening.peers(listener) |> hd() |> elem(1)}
  end

  @secret :crypto.strong_rand_bytes(32)

  defp where(:tcp) do
    {[transport: :tcp, anyone: true, port: 0],
     &[transport: :tcp, anyone: true, host: "127.0.0.1", port: Tether.address(&1)]}
  end

  defp where(:tls) do
    {[transport: :tls, secret: @secret, ip: "127.0.0.1", port: 0],
     &[transport: :tls, secret: @secret, host: "127.0.0.1", port: Tether.address(&1)]}
  end

  defp where(:local) do
    path = Path.join(private_dir(), "s.sock")

    {[transport: :local, anyone: true, path: path],
     fn _ -> [transport: :local, anyone: true, path: path] end}
  end

  defp where(:memory) do
    at = {:streams, make_ref()}

    {[transport: :memory, anyone: true, address: at],
     fn _ -> [transport: :memory, anyone: true, address: at] end}
  end

  defp read_all(stream, acc \\ []) do
    case Stream.recv(stream, 10_000) do
      {:ok, bytes} -> read_all(stream, [acc | bytes])
      :eof -> {:eof, IO.iodata_to_binary(acc)}
      {:error, reason} -> {:error, reason, IO.iodata_to_binary(acc)}
    end
  end

  describe "bytes go both ways, in order" do
    test "an echo, then :eof after this side's close" do
      {_l, c, _s} = pair()
      {:ok, stream} = Stream.open(c, :echo)

      for i <- 1..50, do: :ok = Stream.send(stream, "line #{i}\n")
      :ok = Stream.close(stream)

      assert {:eof, echoed} = read_all(stream)
      assert echoed == Enum.map_join(1..50, &"line #{&1}\n")
      assert {:error, :closed} = Stream.recv(stream)
    end

    test "over TLS, a Unix socket and in memory, as over TCP" do
      for transport <- [:tls, :local, :memory] do
        {_l, c, _s} = pair(transport: transport)
        {:ok, stream} = Stream.open(c, :echo)
        bytes = :crypto.strong_rand_bytes(300_000)
        :ok = Stream.send(stream, bytes)
        :ok = Stream.close(stream)
        assert {:eof, ^bytes} = read_all(stream), "#{transport}"
      end
    end

    test "either side may open: the server opens one to its client" do
      {_l, _c, server} = pair()
      {:ok, stream} = Stream.open(server, :echo)
      :ok = Stream.send(stream, "from the server")
      :ok = Stream.close(stream)
      assert {:eof, "from the server"} = read_all(stream)
    end
  end

  describe "the examples in docs/streams.md" do
    test "a file copy, checked by its hash" do
      {_l, c, _s} = pair()
      dir = private_dir()
      path = Path.join(dir, "report.bin")
      File.write!(path, :crypto.strong_rand_bytes(3_000_000))

      {:ok, stream} = Stream.open(c, :sink)
      File.stream!(path, 65_536) |> Enum.into(stream)
      :ok = Stream.close(stream)

      assert_receive {:sunk, 3_000_000, hash}, 10_000
      assert hash == :crypto.hash(:sha256, File.read!(path))
    end

    test "a TCP connection forwarded over a stream, both ways" do
      {_l, c, _s} = pair()

      # What the far end connects to: a TCP echo server on loopback.
      {:ok, far} = :gen_tcp.listen(0, [:binary, active: false, reuseaddr: true])
      {:ok, far_port} = :inet.port(far)

      Task.start_link(fn ->
        {:ok, s} = :gen_tcp.accept(far)
        echo_tcp(s)
      end)

      # What the near end listens on: each connection is forwarded. Its
      # sockets stay open for writing once the other end has closed its
      # side (`exit_on_close: false`): each direction ends by itself.
      {:ok, near} =
        :gen_tcp.listen(0, [:binary, active: false, reuseaddr: true, exit_on_close: false])

      {:ok, near_port} = :inet.port(near)
      test = self()

      Task.start_link(fn ->
        {:ok, socket} = :gen_tcp.accept(near)
        send(test, :accepted)
        Tether.StreamTest.Forward.forward(socket, c, far_port)
      end)

      {:ok, app} = :gen_tcp.connect(~c"127.0.0.1", near_port, [:binary, active: false])
      assert_receive :accepted, 5_000
      bytes = :crypto.strong_rand_bytes(500_000)
      :ok = :gen_tcp.send(app, bytes)
      :ok = :gen_tcp.shutdown(app, :write)
      assert {:ok, ^bytes} = recv_tcp(app, byte_size(bytes))
      assert {:error, :closed} = :gen_tcp.recv(app, 0, 5_000)
    end
  end

  defp echo_tcp(s) do
    case :gen_tcp.recv(s, 0) do
      {:ok, bytes} ->
        :ok = :gen_tcp.send(s, bytes)
        echo_tcp(s)

      {:error, :closed} ->
        :gen_tcp.close(s)
    end
  end

  defp recv_tcp(s, n, acc \\ []) do
    if IO.iodata_length(acc) >= n do
      {:ok, IO.iodata_to_binary(acc)}
    else
      case :gen_tcp.recv(s, 0, 10_000) do
        {:ok, bytes} -> recv_tcp(s, n, [acc | bytes])
        error -> error
      end
    end
  end

  describe "each direction ends on its own" do
    test "the opener closes first and still reads what the other side writes" do
      {_l, c, _s} = pair()
      {:ok, stream} = Stream.open(c, :hold)
      assert_receive {:holding, handler, _theirs}, 5_000

      :ok = Stream.send(stream, "question")
      :ok = Stream.close(stream)
      assert {:error, :closed} = Stream.send(stream, "more")

      send(
        handler,
        {:run,
         fn theirs ->
           {:eof, "question"} = read_all(theirs)
           :ok = Stream.send(theirs, "answer")
           :ok = Stream.close(theirs)
         end}
      )

      assert {:eof, "answer"} = read_all(stream)
    end

    test "the acceptor closes first and still reads what the opener writes" do
      {_l, c, _s} = pair()
      {:ok, stream} = Stream.open(c, :hold)
      assert_receive {:holding, handler, _}, 5_000
      test = self()

      send(
        handler,
        {:run,
         fn theirs ->
           :ok = Stream.send(theirs, "early")
           :ok = Stream.close(theirs)
           send(test, {:read, read_all(theirs)})
         end}
      )

      assert {:eof, "early"} = read_all(stream)
      :ok = Stream.send(stream, "late")
      :ok = Stream.close(stream)
      assert_receive {:read, {:eof, "late"}}, 5_000
    end
  end

  describe "a reset ends both directions, with a reason" do
    test "from the opener" do
      {_l, c, _s} = pair()
      {:ok, stream} = Stream.open(c, :hold)
      assert_receive {:holding, handler, _}, 5_000
      test = self()

      send(handler, {:run, fn theirs -> send(test, {:read, Stream.recv(theirs, 10_000)}) end})
      :ok = Stream.reset(stream, {:changed, "my mind"})

      assert_receive {:read, {:error, {:reset, {:changed, "my mind"}}}}, 5_000
      assert {:error, :closed} = Stream.send(stream, "x")
      # Its own reset is no news to its owner.
      refute_received {:tether_stream, ^stream, _}
    end

    test "from the acceptor, after the bytes it had sent" do
      {_l, c, _s} = pair()
      {:ok, stream} = Stream.open(c, :hold)
      assert_receive {:holding, handler, _}, 5_000

      send(
        handler,
        {:run,
         fn theirs ->
           :ok = Stream.send(theirs, "partial")
           :ok = Stream.reset(theirs, :disk_full)
         end}
      )

      # What came before the reset is read first.
      assert {:error, {:reset, :disk_full}, "partial"} = read_all(stream)
      assert_receive {:tether_stream, ^stream, {:closed, {:reset, :disk_full}}}, 5_000
      assert {:error, {:reset, :disk_full}} = Stream.send(stream, "more")
    end
  end

  describe "the owner" do
    test "that returns ends its side cleanly: the other side reads to :eof" do
      {_l, c, _s} = pair()
      {:ok, stream} = Stream.open(c, :hold)
      assert_receive {:holding, handler, _}, 5_000
      send(handler, {:run, fn theirs -> :ok = Stream.send(theirs, "bye") end})
      assert {:eof, "bye"} = read_all(stream)
      # Nothing more will be read on the other side: this side is reset.
      assert_receive {:tether_stream, ^stream, {:closed, {:reset, :closed}}}, 5_000
    end

    test "that crashes resets the stream, :owner_down" do
      {_l, c, _s} = pair()
      {:ok, stream} = Stream.open(c, :hold)
      assert_receive {:holding, handler, _}, 5_000
      send(handler, :crash)
      assert {:error, {:reset, :owner_down}, ""} = read_all(stream)
    end

    test "can hand it to another process; only the owner may" do
      {_l, c, _s} = pair()
      {:ok, stream} = Stream.open(c, :give)
      assert_receive {:given, theirs}, 5_000

      # The handler has returned; the stream is the test's now, and open.
      :ok = Stream.send(stream, "to the new owner")
      assert {:ok, "to the new owner"} = Stream.recv(theirs, 5_000)

      # Only its owner may hand it on.
      other = spawn(fn -> Process.sleep(:infinity) end)
      task = Task.async(fn -> Stream.controlling_process(theirs, other) end)
      assert {:error, :not_owner} = Task.await(task)
      assert :ok = Stream.controlling_process(stream, other)
      assert {:error, :not_owner} = Stream.controlling_process(stream, self())

      # Its new owner's crash resets it, as the first owner's would.
      Process.exit(other, :kill)
      assert {:error, {:reset, :owner_down}} = Stream.recv(theirs, 5_000)
    end
  end

  describe "a refusal says why" do
    test "with the handler's reason, :not_understood, :raised or :bad_reply" do
      {_l, c, _s} = pair()
      assert {:error, {:refused, {:full, 3}}} = Stream.open(c, {:refuse, {:full, 3}})
      assert {:error, {:refused, :not_understood}} = Stream.open(c, {:no, :clause})
      assert {:error, {:refused, :raised}} = Stream.open(c, :raise)
      assert {:error, {:refused, :bad_reply}} = Stream.open(c, :nonsense)
      # And the connection is up for the rest.
      assert {:ok, :pong} = Tether.call(c, :ping)
    end

    test "a side that never wrote handle_stream/2 refuses every stream :not_understood" do
      {_l, c, _s} = pair(server: [handler: Messages])
      assert {:error, {:refused, :not_understood}} = Stream.open(c, :echo)
      assert {:ok, :pong} = Tether.call(c, :ping)
    end

    test "an open that is not plain data is never sent" do
      {_l, c, _s} = pair()
      assert {:error, {:invalid, :not_plain}} = Stream.open(c, {:echo, self()})
    end
  end

  describe "limits" do
    test "past the other side's max_streams an open is refused :busy, and a slot frees on reset" do
      {_l, c, _s} = pair(server: [max_streams: 2])

      {:ok, a} = Stream.open(c, :echo)
      {:ok, _b} = Stream.open(c, :echo)
      assert {:error, {:refused, :busy}} = Stream.open(c, :echo)
      assert {:ok, :pong} = Tether.call(c, :ping)

      :ok = Stream.reset(a)
      # Free once the other side has read the reset, and its handler ended.
      assert eventually(fn -> match?({:ok, _}, Stream.open(c, :echo)) end)
    end

    test "past this side's own max_streams an open is :busy, and never sent" do
      {_l, c, _s} = pair(client: [max_streams: 1])
      {:ok, _a} = Stream.open(c, :echo)
      assert {:error, :busy} = Stream.open(c, :echo)
    end
  end

  describe "a stream has its place until its handler has ended" do
    # The handlers of the other side's streams that `peer` runs now.
    defp handlers(peer), do: Task.Supervisor.children(:sys.get_state(peer).tasks) |> length()

    defp deaf(peer) do
      {:ok, stream} = Stream.open(peer, :deaf)
      assert_receive {:deaf, handler}, 5_000
      {stream, handler}
    end

    # No handler's time runs out while the test does, however slow it is.
    defp patient(peer) do
      :sys.replace_state(peer, &put_in(&1.core.streams.handler_ms, 3_600_000))
      peer
    end

    defp places(peer) do
      {:ok, info} = Tether.info(peer)
      {info.streams, info.streams_ending}
    end

    test "opened and reset over and over, no more handlers run than max_streams" do
      {_l, c, s} = pair(server: [max_streams: 3])
      patient(s)

      # Each opened and reset at once; the handlers go on, so all but the
      # first three are refused.
      tried =
        for _ <- 1..200 do
          opened =
            case Stream.open(c, :deaf) do
              {:ok, stream} -> Stream.reset(stream)
              {:error, {:refused, :busy}} -> :busy
            end

          assert handlers(s) <= 3
          opened
        end

      assert Enum.count(tried, &(&1 == :ok)) == 3
      assert handlers(s) == 3
      # The places are the streams' alone: a message is answered.
      assert {:ok, :pong} = Tether.call(c, :ping)

      # One that ends gives its place to one more, and no more than one.
      assert_receive {:deaf, handler}, 5_000
      send(handler, :return)
      assert eventually(fn -> match?({:ok, _}, Stream.open(c, :deaf)) end)
      assert {:error, {:refused, :busy}} = Stream.open(c, :deaf)
      assert handlers(s) == 3
    end

    test "a handler that ends when its stream is reset gives the place back at once, every time" do
      {_l, c, s} = pair(server: [max_streams: 2])

      for _ <- 1..50 do
        assert eventually(fn ->
                 case Stream.open(c, :once) do
                   {:ok, stream} -> Stream.reset(stream) == :ok
                   {:error, {:refused, :busy}} -> false
                 end
               end)
      end

      assert eventually(fn -> handlers(s) == 0 end)
      # All of them are free, and none was lost on the way.
      assert {:ok, _} = Stream.open(c, :once)
      assert {:ok, _} = Stream.open(c, :once)
    end

    test "streams that end as their handlers return, one after another, are never refused at the limit" do
      {_l, c, _s} = pair(server: [max_streams: 1])

      for _ <- 1..200 do
        {:ok, stream} = Stream.open(c, :answer)
        :ok = Stream.send(stream, "x")
        :ok = Stream.close(stream)
        assert {:eof, "x"} = read_all(stream)
        assert {:error, {:refused, :no}} = Stream.open(c, {:refuse, :no})
      end
    end

    test "Tether.info/1 says which places are held by handlers of streams that are over" do
      {_l, c, s} = pair(server: [max_streams: 2])
      patient(s)
      {one, handler} = deaf(c)
      {_two, _} = deaf(c)
      assert places(s) == {2, 0}

      :ok = Stream.reset(one)
      assert eventually(fn -> places(s) == {1, 1} end)
      # The side that opened it holds nothing more of it.
      assert places(c) == {1, 0}
      assert {:error, {:refused, :busy}} = Stream.open(c, :once)

      send(handler, :return)
      assert eventually(fn -> places(s) == {1, 0} end)
      assert {:ok, _} = Stream.open(c, :once)
    end

    test "a handler whose time is up is killed, and its place is the next stream's" do
      {_l, c, s} = pair(server: [max_streams: 1])
      patient(s)
      {stream, handler} = deaf(c)
      ref = Process.monitor(handler)
      :ok = Stream.reset(stream)
      assert eventually(fn -> places(s) == {0, 1} end)
      assert {:error, {:refused, :busy}} = Stream.open(c, :once)

      # The timer, when the test says so and not when the clock does.
      [timer] = for {{_, _, :handler, _} = tag, _} <- :sys.get_state(s).timers, do: tag
      send(s, timer)
      assert_receive {:DOWN, ^ref, _, _, :killed}, 60_000
      assert eventually(fn -> places(s) == {0, 0} end)
      assert {:ok, _} = Stream.open(c, :once)
    end

    test "a handler has the whole of its time after a reset, also one that gave its stream away" do
      {_l, c, _s} = pair()
      {:ok, stream} = Stream.open(c, :gives)
      assert_receive {:gave, handler, theirs}, 60_000
      ref = Process.monitor(handler)

      # Read before the reset is sent, so before the other side's clock
      # starts: a slow machine only makes the wait longer.
      before = System.monotonic_time(:millisecond)
      :ok = Stream.reset(stream, :enough)
      # The owner is told, and the handler, which would say so, is not.
      assert_receive {:tether_stream, ^theirs, {:closed, {:reset, :enough}}}, 60_000
      assert_receive {:DOWN, ^ref, _, _, :killed}, 60_000
      assert System.monotonic_time(:millisecond) - before >= Tether.Streams.handler_ms()
      refute_received {:told, _}
    end
  end

  describe "a slow reader" do
    test "holds back its own stream, and nothing else" do
      window = 65_536
      {_l, c, server} = pair(stream_window_bytes: window)

      {:ok, slow} = Stream.open(c, :hold)
      assert_receive {:holding, handler, _theirs}, 5_000

      # A writer of 2 MB to a reader that doesn't read: it waits.
      test = self()
      bytes = :crypto.strong_rand_bytes(2_000_000)

      writer =
        Task.async(fn ->
          result = Stream.send(slow, bytes, :infinity)
          send(test, :written)
          result
        end)

      # The other side holds no more than its window of it, unread.
      assert eventually(fn -> unread(server) == window end)

      # Meanwhile another stream and a call go through, and the writer
      # is still waiting when they have.
      {:ok, quick} = Stream.open(c, :echo)
      :ok = Stream.send(quick, "still moving")
      :ok = Stream.close(quick)
      assert {:eof, "still moving"} = read_all(quick)
      assert {:ok, :pong} = Tether.call(c, :ping)
      refute_received :written
      assert unread(server) == window

      # The reader reads; the writer finishes, and every byte came.
      send(handler, {:run, fn theirs -> send(test, {:read, read_all(theirs)}) end})
      assert :ok = Task.await(writer, 30_000)
      :ok = Stream.close(slow)
      assert_receive {:read, {:eof, ^bytes}}, 30_000
    end
  end

  # Bytes the server's side holds that no one has read yet, across its
  # streams.
  defp unread(peer), do: :sys.get_state(peer).core.streams |> Tether.Streams.unread()

  describe "many streams at once" do
    test "each its own bytes, whole and in order" do
      {_l, c, _s} = pair()

      results =
        1..16
        |> Task.async_stream(
          fn i ->
            {:ok, stream} = Stream.open(c, :echo)
            bytes = :crypto.strong_rand_bytes(200_000 + i)
            :ok = Stream.send(stream, bytes)
            :ok = Stream.close(stream)
            {:eof, echoed} = read_all(stream)
            echoed == bytes
          end,
          max_concurrency: 16,
          timeout: 60_000
        )
        |> Enum.to_list()

      assert Enum.all?(results, &(&1 == {:ok, true}))
    end
  end

  describe "the connection ends" do
    test "a stream on it is over: callers are told :disconnected, the owner once, the handler stopped" do
      {_l, c, _s} = pair()
      {:ok, stream} = Stream.open(c, :hold)
      assert_receive {:holding, handler, _}, 5_000
      ref = Process.monitor(handler)

      reader = Task.async(fn -> Stream.recv(stream, :infinity) end)
      # The reader is waiting before the connection goes.
      assert eventually(fn -> waiting_readers(c) == 1 end)
      :ok = Tether.kick(c)

      assert {:error, :disconnected} = Task.await(reader)
      assert_receive {:tether_stream, ^stream, {:closed, :disconnected}}, 5_000
      assert_receive {:DOWN, ^ref, :process, ^handler, _}, 5_000
      assert {:error, :disconnected} = Stream.send(stream, "x")

      # Once, whatever else happens to it.
      wait_up(c)
      assert {:error, :disconnected} = Stream.recv(stream)
      refute_received {:tether_stream, ^stream, _}
    end

    test "an open still waiting for its answer is :interrupted" do
      {_l, c, _s} = pair()
      task = Task.async(fn -> Stream.open(c, :undecided, :infinity) end)
      assert_receive {:deciding, handler}, 5_000
      ref = Process.monitor(handler)
      :ok = Tether.kick(c)
      assert {:error, :interrupted} = Task.await(task)
      assert_receive {:DOWN, ^ref, :process, ^handler, _}, 5_000
    end

    test "an open that times out is reset, and the other side's handler stopped" do
      {_l, c, s} = pair()
      assert {:error, :timeout} = Stream.open(c, :undecided, 300)

      # It may have started deciding: if so, it is stopped.
      receive do
        {:deciding, handler} ->
          ref = Process.monitor(handler)
          assert_receive {:DOWN, ^ref, :process, ^handler, _}, 5_000
      after
        0 -> :ok
      end

      assert eventually(fn -> open_streams(s) == 0 and open_streams(c) == 0 end)
      assert {:ok, :pong} = Tether.call(c, :ping)
    end
  end

  defp open_streams(peer), do: :sys.get_state(peer).core.streams |> Tether.Streams.size()

  defp waiting_readers(peer),
    do: :sys.get_state(peer).core.streams |> Tether.Streams.waiting()

  describe "a peer on revision 5" do
    test "talks messages as before, and has no streams" do
      for old <- [:client, :server] do
        {listener, c, s} = pair_with_old(old)
        assert {:ok, %{revision: 5}} = Tether.info(c)
        assert {:ok, :pong} = Tether.call(c, :ping)
        assert {:ok, :pong} = Tether.call(s, :ping)
        assert {:error, :unsupported} = Stream.open(c, :echo)
        assert {:error, :unsupported} = Stream.open(s, :echo)
        Tether.stop(c)
        Tether.stop(listener)
      end
    end

    # 7 is not spoken any more (Tether.Handshake), and a build that lists
    # it lists 6 too.
    test "a build that lists 7 as well is spoken to in 6, streams and all" do
      for newer <- [:client, :server] do
        {listener, c, s} = pair_with_old(newer, [5, 6, 7])

        for peer <- [c, s] do
          assert {:ok, %{revision: 6}} = Tether.info(peer)
          assert {:ok, :pong} = Tether.call(peer, :ping)
          assert {:ok, stream} = Stream.open(peer, :echo)
          :ok = Stream.send(stream, "both ways")
          :ok = Stream.close(stream)
          assert {:eof, "both ways"} = read_all(stream)
        end

        Tether.stop(c)
        Tether.stop(listener)
      end
    end
  end

  # A listener and a client of which one speaks other revisions: 5 alone,
  # as a build from before streams does, if not said.
  defp pair_with_old(old, revisions \\ [5]) do
    test = self()

    {:ok, listener} =
      Tether.listen(
        [
          protocol: "streams",
          handler: Handler,
          transport: :tcp,
          anyone: true,
          port: 0,
          authenticate: fn hello -> {:ok, hello["id"], %{test: test}} end
        ] ++ @fast
      )

    if old == :server,
      do: :sys.replace_state(Listening.registrar(listener), &put_in(&1.peer.revisions, revisions))

    options =
      Tether.Options.validate!(
        [
          protocol: "streams",
          handler: Handler,
          transport: :tcp,
          anyone: true,
          host: "127.0.0.1",
          port: Tether.address(listener),
          hello: %{"id" => "old"},
          assigns: %{test: test},
          backoff_ms: {20, 200}
        ] ++ @fast,
        :client
      )

    options = if old == :client, do: %{options | revisions: revisions}, else: options
    {:ok, c} = GenServer.start_link(Tether.Peer, options)
    wait_up(c)
    {listener, c, Listening.peers(listener) |> hd() |> elem(1)}
  end

  describe "Tether.streams/1" do
    test "lists each open stream on both sides, by id, until it is over" do
      {_l, c, server} = pair()
      assert {:ok, []} = Tether.streams(c)

      {:ok, echo} = Stream.open(c, :echo)
      {:ok, held} = Stream.open(c, :hold)
      assert_receive {:holding, handler, _theirs}, 5_000

      assert {:ok, [first, second]} = Tether.streams(c)
      assert %{id: id, open: :echo, side: :opened, bytes_in: 0, bytes_out: 0} = first
      assert id == echo.id
      assert %{open: :hold, side: :opened, credit_wait_ms: nil} = second
      assert second.id == held.id
      assert is_integer(first.open_ms) and first.open_ms >= 0

      # The server sees the same streams, by the same ids, accepted.
      assert eventually(fn -> match?({:ok, [_, _]}, Tether.streams(server)) end)
      {:ok, theirs} = Tether.streams(server)

      assert Enum.map(theirs, &{&1.id, &1.open, &1.side}) == [
               {echo.id, :echo, :accepted},
               {held.id, :hold, :accepted}
             ]

      # Over on both sides once it has ended both ways.
      :ok = Stream.close(echo)
      assert {:eof, ""} = read_all(echo)
      assert eventually(fn -> ids(c) == [held.id] and ids(server) == [held.id] end)

      # Its handler returns: its direction ends, and with this one still
      # open, the stream is reset (which may come before this side's
      # close does).
      send(handler, :return)
      assert :eof = Stream.recv(held)
      assert Stream.close(held) in [:ok, {:error, {:reset, :closed}}]
      assert eventually(fn -> ids(c) == [] and ids(server) == [] end)
    end

    test "gives what a stream was opened with as it was given, up to 1 KB of it" do
      {_l, c, server} = pair()
      what = {:hold, %{"for" => "the test", "at" => [1, 2.5, {:ok, "x"}]}}
      {:ok, _} = Stream.open(c, what)
      assert_receive {:holding, _, _}, 5_000

      assert {:ok, [%{open: ^what, name: :hold}]} = Tether.streams(c)

      assert eventually(fn ->
               match?({:ok, [%{open: ^what, name: :hold}]}, Tether.streams(server))
             end)

      # More than that is not kept, on either side: only its name is.
      big = {:hold, :binary.copy("x", 2_000)}
      {:ok, _} = Stream.open(c, big)
      assert_receive {:holding, _, _}, 5_000
      assert {:ok, [_, %{open: nil, name: :hold}]} = Tether.streams(c)

      assert eventually(fn ->
               match?({:ok, [_, %{open: nil, name: :hold}]}, Tether.streams(server))
             end)
    end

    test "counts the bytes each way, the same on both sides" do
      {_l, c, server} = pair()
      {:ok, stream} = Stream.open(c, :echo)
      bytes = :crypto.strong_rand_bytes(300_000)
      :ok = Stream.send(stream, bytes)

      # Every byte sent is a byte the other side took, and echoed back.
      assert eventually(fn ->
               match?({:ok, [%{bytes_out: 300_000, bytes_in: 300_000}]}, Tether.streams(c))
             end)

      assert {:ok, [%{bytes_in: 300_000, bytes_out: 300_000}]} = Tether.streams(server)
      assert {:ok, ^bytes} = read_exactly(stream, 300_000)
      assert {:ok, [%{unread: 0}]} = Tether.streams(c)
    end

    test "a send held up on credit shows how long it has waited, until credit comes" do
      window = 65_536
      {_l, c, server} = pair(stream_window_bytes: window)
      {:ok, stream} = Stream.open(c, :hold)
      assert_receive {:holding, handler, _theirs}, 5_000

      assert {:ok, [%{credit: ^window, room: ^window, window: ^window, credit_wait_ms: nil}]} =
               Tether.streams(c)

      bytes = :crypto.strong_rand_bytes(4 * window)
      writer = Task.async(fn -> Stream.send(stream, bytes, :infinity) end)

      # A window has gone, unread, and the sender has no credit left.
      assert eventually(fn -> wait(c) != nil end)
      assert {:ok, [%{credit: 0, bytes_out: ^window}]} = Tether.streams(c)
      waited = wait(c)
      assert eventually(fn -> wait(c) > waited end)

      # The other side holds the window unread, and has no room left.
      assert eventually(fn ->
               match?(
                 {:ok, [%{unread: ^window, room: 0, bytes_in: ^window}]},
                 Tether.streams(server)
               )
             end)

      # It reads; credit comes, the send finishes, and the wait is over.
      test = self()
      send(handler, {:run, fn theirs -> send(test, {:read, read_all(theirs)}) end})
      assert :ok = Task.await(writer, 30_000)
      assert {:ok, [%{credit_wait_ms: nil, bytes_out: sent}]} = Tether.streams(c)
      assert sent == byte_size(bytes)

      assert eventually(fn ->
               match?({:ok, [%{bytes_in: ^sent}]}, Tether.streams(server))
             end)

      :ok = Stream.close(stream)
      assert_receive {:read, {:eof, ^bytes}}, 30_000
    end

    test "a peer that is not running is :disconnected" do
      assert {:error, :disconnected} = Tether.streams(:no_such_peer)
    end
  end

  defp ids(peer) do
    {:ok, streams} = Tether.streams(peer)
    Enum.map(streams, & &1.id)
  end

  defp wait(peer) do
    {:ok, [%{credit_wait_ms: wait}]} = Tether.streams(peer)
    wait
  end

  defp read_exactly(stream, n, acc \\ []) do
    case IO.iodata_length(acc) do
      ^n ->
        {:ok, IO.iodata_to_binary(acc)}

      _ ->
        case Stream.recv(stream, 10_000) do
          {:ok, bytes} -> read_exactly(stream, n, [acc | bytes])
          other -> other
        end
    end
  end

  describe "telemetry" do
    test "a stream's open and close, with its bytes each way" do
      {_l, c, _s} = pair()
      test = self()
      id = make_ref()

      :telemetry.attach_many(
        id,
        [[:tether, :stream, :open], [:tether, :stream, :close]],
        fn event, measurements, meta, _ ->
          if meta.name == "streams" and meta.role == :client,
            do: send(test, {:event, event, measurements, meta})
        end,
        nil
      )

      on_exit(fn -> :telemetry.detach(id) end)

      {:ok, stream} = Stream.open(c, :echo)
      :ok = Stream.send(stream, "12345")
      :ok = Stream.close(stream)
      assert {:eof, "12345"} = read_all(stream)

      opened = stream.id

      assert_receive {:event, [:tether, :stream, :open], _,
                      %{stream: ^opened, open: :echo, side: :opened}},
                     5_000

      assert_receive {:event, [:tether, :stream, :close],
                      %{bytes_in: 5, bytes_out: 5, duration: duration},
                      %{stream: ^opened, reason: :normal, side: :opened}},
                     5_000

      assert is_integer(duration)
    end
  end
end
