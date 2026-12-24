defmodule Tether.StreamResumeTest.Handler do
  @moduledoc false
  @behaviour Tether.Handler

  alias Tether.Stream

  @impl true
  def handle_call(:ping, _peer), do: :pong

  @impl true
  # Takes the stream, tells the test, and does what the test says.
  def handle_stream(:hold, peer) do
    {:accept,
     fn stream ->
       send(peer.assigns.test, {:holding, self(), stream})
       hold(stream, peer.assigns.test)
     end}
  end

  # Reads to the end, and says how much, and its hash.
  def handle_stream(:sink, peer) do
    {:accept,
     fn stream ->
       {n, hash} =
         Enum.reduce(stream, {0, :crypto.hash_init(:sha256)}, fn bytes, {n, hash} ->
           {n + byte_size(bytes), :crypto.hash_update(hash, bytes)}
         end)

       send(peer.assigns.test, {:sunk, n, :crypto.hash_final(hash)})
     end}
  end

  # Everything back.
  def handle_stream(:echo, _peer) do
    {:accept,
     fn stream ->
       Enum.each(stream, &(:ok = Stream.send(stream, &1, :infinity)))
       :ok = Stream.close(stream)
     end}
  end

  defp hold(stream, test) do
    receive do
      :return ->
        :ok

      :crash ->
        exit(:on_purpose)

      {:run, fun} ->
        send(test, {:ran, fun.(stream)})
        hold(stream, test)

      {:tether_stream, ^stream, what} ->
        send(test, {:theirs, what})
        hold(stream, test)
    end
  end
end

defmodule Tether.StreamResumeTest do
  @moduledoc """
  A stream opened with `resume:` carries on after its connection is made
  again (#101), over real connections cut in every place a test can reach.
  """
  use ExUnit.Case, async: true

  import Tether.Test.Helpers

  alias Tether.Stream
  alias Tether.StreamResumeTest.Handler
  alias Tether.Test.Proxy

  @window 65_536
  @wait 15_000

  # A listener and a client with a proxy between them, to be cut.
  # `server:` and `client:` are each side's own options.
  defp pair(opts \\ []) do
    test = self()

    {:ok, listener} =
      Tether.listen(
        Keyword.get(opts, :server, []) ++
          [
            transport: :tcp,
            anyone: true,
            port: 0,
            protocol: "resume",
            handler: Handler,
            stream_window_bytes: @window,
            authenticate: fn hello -> {:ok, hello["id"], %{test: test}} end
          ]
      )

    on_exit(fn -> Tether.stop(listener) end)
    if old = opts[:server_speaks], do: older(listener, old)
    proxy = start_supervised!({Proxy, to: Tether.address(listener)}, id: make_ref())
    c = client(Proxy.port(proxy), "c", Keyword.get(opts, :client, []))
    %{listener: listener, proxy: proxy, client: c}
  end

  # The revisions a listener's next peers speak, as an older build does:
  # an option only Tether itself sets.
  defp older(listener, revisions) do
    [registrar] =
      for {Tether.Listener.Registrar, pid, _, _} <- Supervisor.which_children(listener), do: pid

    :sys.replace_state(registrar, &put_in(&1.peer.revisions, revisions))
  end

  defp client(port, id, opts \\ []) do
    {revisions, opts} = Keyword.pop(opts, :speaks)

    options =
      opts ++
        [
          transport: :tcp,
          anyone: true,
          host: "127.0.0.1",
          port: port,
          protocol: "resume",
          handler: Handler,
          hello: %{"id" => id},
          assigns: %{test: self()},
          stream_window_bytes: @window,
          backoff_ms: {10, 50}
        ]

    {:ok, c} =
      if revisions do
        options = Tether.Options.validate!(options, :client)
        GenServer.start_link(Tether.Peer, %{options | revisions: revisions})
      else
        Tether.connect(options)
      end

    on_exit(fn -> Tether.stop(c) end)
    wait_up(c, @wait)
    c
  end

  # An accepted one, held by the other side's handler.
  defp held(peer, ms \\ 30_000) do
    {:ok, stream} = Stream.open(peer, :hold, resume: ms)
    assert_receive {:holding, handler, theirs}, @wait
    {stream, handler, theirs}
  end

  # `fun`, with the stream, in the handler.
  defp there(handler, fun) do
    send(handler, {:run, fun})
    assert_receive {:ran, answer}, @wait
    answer
  end

  # Cut, and kept from connecting again: a proxy that takes nothing.
  defp part(%{proxy: proxy}) do
    Proxy.mode(proxy, :blackhole)
    Proxy.cut(proxy)
  end

  # And let connect. What dialed meanwhile was swallowed: cut, to dial again.
  defp rejoin(%{proxy: proxy}) do
    Proxy.mode(proxy, :pass)
    Proxy.cut(proxy)
  end

  defp read(stream, n, acc \\ "") do
    if byte_size(acc) >= n do
      acc
    else
      {:ok, bytes} = Stream.recv(stream, @wait)
      read(stream, n, acc <> bytes)
    end
  end

  defp bytes(n), do: :crypto.strong_rand_bytes(n)

  defp keepers(%{listener: listener}) do
    [{_, pid, _, _}] =
      for {Tether.Stream.Keepers, _, _, _} = child <- Supervisor.which_children(listener),
          do: child

    pid
  end

  defp kept(pid), do: :sys.get_state(pid).keepers |> Map.values() |> Enum.filter(& &1.live)
  defp ours(c), do: :sys.get_state(c).opts.keepers

  # Nothing is kept on either side, and a listener's budget is whole.
  defp assert_nothing_kept(%{client: c, listener: l} = pair) do
    assert eventually(fn -> kept(ours(c)) == [] and kept(keepers(pair)) == [] end, @wait)
    assert eventually(fn -> {:ok, %{held_bytes: 0}} = Tether.listener_info(l) end, @wait)
  end

  describe "carried on from the last byte the other side took" do
    test "each side is told it paused and resumed, and no byte is lost or repeated" do
      %{client: c} = pair = pair()
      {stream, handler, _} = held(c)

      :ok = Stream.send(stream, "before ")
      assert there(handler, &read(&1, 7)) == "before "
      part(pair)
      assert_receive {:tether_stream, ^stream, :paused}, @wait
      assert_receive {:theirs, :paused}, @wait
      :ok = Stream.send(stream, "while ")
      :ok = there(handler, &Stream.send(&1, "theirs while"))
      rejoin(pair)
      assert_receive {:tether_stream, ^stream, :resumed}, @wait
      assert_receive {:theirs, :resumed}, @wait
      :ok = Stream.send(stream, "after")
      assert there(handler, &read(&1, 11)) == "while after"
      assert read(stream, 12) == "theirs while"

      :ok = Stream.close(stream)
      assert there(handler, &Stream.recv/1) == :eof
      :ok = there(handler, &Stream.close/1)
      assert Stream.recv(stream) == :eof
      assert Stream.recv(stream) == {:error, :closed}
      assert_nothing_kept(pair)
      refute_received {:tether_stream, ^stream, {:closed, _}}
      refute_received {:theirs, {:closed, _}}
    end

    test "a transfer cut again and again arrives whole, both ways at once" do
      %{client: c, proxy: proxy} = pair()
      # Slow enough that there is time to cut it.
      Proxy.delay(proxy, 2)
      sent = bytes(6_000_000)
      {:ok, stream} = Stream.open(c, :echo, resume: 30_000)

      writer =
        Task.async(fn ->
          for <<chunk::binary-size(50_000) <- sent>>,
            do: :ok = Stream.send(stream, chunk, :infinity)

          Stream.close(stream)
        end)

      cutter = Task.async(fn -> cut_often(proxy, 0) end)
      got = stream |> Enum.to_list() |> IO.iodata_to_binary()
      send(cutter.pid, :enough)
      cuts = Task.await(cutter)
      assert :ok = Task.await(writer)
      assert got == sent
      assert cuts > 3
    end

    # Enough to meet every moment of a leg; then the rest arrives in peace,
    # however slow the machine.
    defp cut_often(_proxy, 40), do: 40

    defp cut_often(proxy, n) do
      receive do
        :enough -> n
      after
        Enum.random(5..60) ->
          Proxy.cut(proxy)
          cut_often(proxy, n + 1)
      end
    end

    # Each connection of a client has a process of its own at the listener,
    # so the last frame of one that ended can be read after the next is up.
    test "a leg of a connection that is gone, heard of late, changes nothing" do
      %{listener: l} = pair = pair()
      {stream, handler, _} = held(c = pair.client)
      [{pid, %{key: key}}] = Map.to_list(:sys.get_state(keepers(pair)).keepers)
      %{leg: %{at: {born, conn}}} = :sys.get_state(pid)
      :ok = Stream.send(stream, "one ")
      assert there(handler, &read(&1, 4)) == "one "
      Proxy.cut(pair.proxy)

      for told <- [:paused, :resumed] do
        assert_receive {:tether_stream, ^stream, ^told}, @wait
        assert_receive {:theirs, ^told}, @wait
      end

      gone = spawn(fn -> :ok end)
      hello = <<0::64, 0::64, @window::32, 30_000::32>>
      asked = %{scope: {:id, "c"}, key: key, hello: hello, peer: gone, conn: conn, id: 1}
      at = {born, conn + 1}
      Tether.Stream.Keepers.asked(keepers(pair), :resume, Map.put(asked, :at, at))
      _ = :sys.get_state(keepers(pair))
      _ = :sys.get_state(pid)

      :ok = Stream.send(stream, "two")
      assert there(handler, &read(&1, 3)) == "two"
      refute_received {:theirs, :paused}
      refute_received {:tether_stream, ^stream, :paused}

      # And of one the server opened, that a connection is up which is gone.
      server = Tether.whereis(l, "c")
      {theirs, holder, _} = held(server)
      Tether.Stream.Keepers.up(keepers(pair), {:id, "c"}, gone, at)
      _ = :sys.get_state(keepers(pair))
      _ = :sys.get_state(theirs.peer)
      :ok = Stream.send(theirs, "three")
      assert there(holder, &read(&1, 5)) == "three"
      refute_received {:tether_stream, ^theirs, :paused}
      assert {:ok, %{status: :up}} = Tether.info(c)
    end

    test "one the server opened is carried on on its client's next connection" do
      %{listener: l} = pair = pair()
      assert eventually(fn -> Tether.whereis(l, "c") != nil end)
      server = Tether.whereis(l, "c")
      {stream, handler, _} = held(server)
      :ok = Stream.send(stream, "one ")
      part(pair)
      assert_receive {:tether_stream, ^stream, :paused}, @wait
      :ok = Stream.send(stream, "two")
      rejoin(pair)
      assert_receive {:tether_stream, ^stream, :resumed}, @wait
      refute Tether.whereis(l, "c") == server
      assert there(handler, &read(&1, 7)) == "one two"
      :ok = Stream.reset(stream)
      assert_receive {:theirs, {:closed, {:reset, :reset}}}, @wait
      assert_nothing_kept(pair)
    end

    test "over TLS too, the connection lost under it" do
      secret = String.duplicate("s", 32)
      test = self()

      {:ok, l} =
        Tether.listen(
          secret: secret,
          ip: "127.0.0.1",
          port: 0,
          protocol: "resume",
          handler: Handler,
          authenticate: fn _ -> {:ok, "c", %{test: test}} end
        )

      on_exit(fn -> Tether.stop(l) end)

      {:ok, c} =
        Tether.connect(
          secret: secret,
          host: "127.0.0.1",
          port: Tether.address(l),
          protocol: "resume",
          backoff_ms: {10, 50}
        )

      on_exit(fn -> Tether.stop(c) end)
      wait_up(c, @wait)
      sent = bytes(3_000_000)
      {:ok, stream} = Stream.open(c, :sink, resume: 30_000)
      <<first::binary-size(1_000_000), rest::binary>> = sent
      :ok = Stream.send(stream, first, @wait)
      Tether.Transport.close(:sys.get_state(c).transport)
      send(c, {:tether_send_failed, :sys.get_state(c).transport, :cut})
      :ok = Stream.send(stream, rest, @wait)
      :ok = Stream.close(stream)
      hash = :crypto.hash(:sha256, sent)
      assert_receive {:sunk, 3_000_000, ^hash}, @wait
      assert_received {:tether_stream, ^stream, :paused}
    end
  end

  describe "a reconnect" do
    test "during a send that waits for the reader: the send goes on, and ends when read" do
      %{client: c} = pair = pair()
      {stream, handler, _} = held(c)
      sent = bytes(4 * @window)
      sending = Task.async(fn -> Stream.send(stream, sent, :infinity) end)
      refute Task.yield(sending, 200)
      part(pair)
      assert_receive {:tether_stream, ^stream, :paused}, @wait
      refute Task.yield(sending, 100)
      rejoin(pair)
      assert_receive {:tether_stream, ^stream, :resumed}, @wait
      refute Task.yield(sending, 200)
      assert there(handler, &read(&1, byte_size(sent))) == sent
      assert :ok = Task.await(sending)
    end

    test "with a reader that waits: it is given what comes after" do
      %{client: c} = pair = pair()
      {stream, handler, _} = held(c)
      reading = Task.async(fn -> Stream.recv(stream, :infinity) end)
      part(pair)
      assert_receive {:theirs, :paused}, @wait
      rejoin(pair)
      assert_receive {:theirs, :resumed}, @wait
      :ok = there(handler, &Stream.send(&1, "here"))
      assert {:ok, "here"} = Task.await(reading)
    end

    test "with a slow reader: bytes it had and had not read stay in order" do
      %{client: c} = pair = pair()
      {stream, handler, _} = held(c)
      sent = bytes(@window)
      :ok = Stream.send(stream, sent)

      # All of it there, a part of it read.
      assert eventually(fn -> unread(pair) == @window end)
      assert {:ok, got} = there(handler, &Stream.recv/1)
      part(pair)
      assert_receive {:tether_stream, ^stream, :paused}, @wait
      more = bytes(@window)
      sending = Task.async(fn -> Stream.send(stream, more, @wait) end)
      rejoin(pair)
      rest = there(handler, &read(&1, 2 * @window - byte_size(got)))
      assert :ok = Task.await(sending)
      assert got <> rest == sent <> more
    end

    test "twice in a row, the second before the first has carried anything" do
      %{client: c, proxy: proxy} = pair = pair()
      {stream, handler, _} = held(c)
      :ok = Stream.send(stream, "one ")

      for _ <- 1..10 do
        Proxy.cut(proxy)
        assert eventually(fn -> up?(c) end, @wait)
        Proxy.cut(proxy)
        assert eventually(fn -> up?(c) end, @wait)
      end

      :ok = Stream.send(stream, "two")
      assert there(handler, &read(&1, 7)) == "one two"
      :ok = there(handler, &Stream.send(&1, "three"))
      assert read(stream, 5) == "three"
      :ok = Stream.reset(stream)
      assert_nothing_kept(pair)
    end
  end

  # What the listener's only stream holds unread.
  defp unread(pair) do
    [pid] = Map.keys(:sys.get_state(keepers(pair)).keepers)
    :sys.get_state(pid).r.unread_bytes
  end

  describe "ended while there is no connection" do
    test "closed: what was sent, and the end, arrive on the next" do
      %{client: c} = pair = pair()
      {stream, handler, _} = held(c)
      part(pair)
      assert_receive {:tether_stream, ^stream, :paused}, @wait
      :ok = Stream.send(stream, "last words")
      :ok = Stream.close(stream)
      assert {:error, :closed} = Stream.send(stream, "more")
      rejoin(pair)
      assert there(handler, &read(&1, 10)) == "last words"
      assert there(handler, &Stream.recv(&1, @wait)) == :eof
      :ok = there(handler, &Stream.close/1)
      assert :eof = Stream.recv(stream, @wait)
      assert_nothing_kept(pair)
    end

    test "reset by either side: the other hears, after what came before" do
      for by <- [:opener, :accepter] do
        %{client: c} = pair = pair()
        {stream, handler, _} = held(c)
        part(pair)
        assert_receive {:tether_stream, ^stream, :paused}, @wait
        assert_receive {:theirs, :paused}, @wait

        case by do
          :opener ->
            :ok = Stream.send(stream, "but")
            :ok = Stream.reset(stream, :changed_my_mind)
            assert {:error, :closed} = Stream.recv(stream)
            rejoin(pair)
            assert there(handler, &read(&1, 3)) == "but"
            assert there(handler, &Stream.recv(&1, @wait)) == {:error, {:reset, :changed_my_mind}}

          :accepter ->
            :ok = there(handler, &Stream.send(&1, "but"))
            :ok = there(handler, &Stream.reset(&1, :changed_my_mind))
            rejoin(pair)
            assert read(stream, 3) == "but"
            assert Stream.recv(stream, @wait) == {:error, {:reset, :changed_my_mind}}
            assert_receive {:tether_stream, ^stream, {:closed, {:reset, :changed_my_mind}}}
        end

        assert_nothing_kept(pair)
      end
    end

    test "a close or a reset that races the cut is heard once, and nothing is kept" do
      %{client: c, proxy: proxy} = pair = pair()

      for i <- 1..20 do
        {stream, handler, _} = held(c)
        :ok = Stream.send(stream, "x")
        cutter = Task.async(fn -> Proxy.cut(proxy) end)

        if rem(i, 2) == 0 do
          :ok = Stream.close(stream)
          assert there(handler, &read(&1, 1)) == "x"
          assert there(handler, &Stream.recv(&1, @wait)) == :eof
          Proxy.cut(proxy)
          :ok = there(handler, &Stream.close/1)
          assert :eof = Stream.recv(stream, @wait)
        else
          :ok = Stream.reset(stream, i)
          assert there(handler, &read(&1, 1)) == "x"
          assert there(handler, &Stream.recv(&1, @wait)) == {:error, {:reset, i}}
        end

        Task.await(cutter)
        send(handler, :return)
        assert eventually(fn -> up?(c) end, @wait)
      end

      assert_nothing_kept(pair)
      refute_received {:tether_stream, _, {:closed, :disconnected}}
      refute_received {:theirs, {:closed, :disconnected}}
    end

    test "the sending process dies: the other side has its bytes, then :owner_down" do
      %{client: c} = pair = pair()
      test = self()

      {owner, mref} =
        spawn_monitor(fn ->
          {:ok, stream} = Stream.open(c, :hold, resume: 30_000)
          send(test, {:opened, stream})
          receive do: ({:tether_stream, _, :paused} -> :ok)
          :ok = Stream.send(stream, "half")
          exit(:on_purpose)
        end)

      assert_receive {:opened, stream}, @wait
      assert_receive {:holding, handler, _}, @wait
      part(pair)
      assert_receive {:DOWN, ^mref, :process, ^owner, :on_purpose}, @wait
      assert {:error, :closed} = Stream.send(stream, "more")
      rejoin(pair)
      assert there(handler, &read(&1, 4)) == "half"
      assert there(handler, &Stream.recv(&1, @wait)) == {:error, {:reset, :owner_down}}
      assert_nothing_kept(pair)
    end

    test "the receiving process dies: the sender is told :owner_down" do
      %{client: c} = pair = pair()
      {stream, handler, _} = held(c)
      part(pair)
      assert_receive {:theirs, :paused}, @wait
      send(handler, :crash)
      sending = Task.async(fn -> Stream.send(stream, bytes(4 * @window), :infinity) end)
      rejoin(pair)
      assert {:error, {:reset, :owner_down}} = Task.await(sending, @wait)
      assert_receive {:tether_stream, ^stream, {:closed, {:reset, :owner_down}}}, @wait
      assert_nothing_kept(pair)
    end
  end

  describe "not carried on" do
    test "past its time, it ends on both sides as it would have when the connection did" do
      %{client: c} = pair = pair()
      {stream, handler, theirs} = held(c, 400)
      mref = Process.monitor(handler)
      sending = Task.async(fn -> Stream.send(stream, bytes(4 * @window), :infinity) end)
      part(pair)
      assert_receive {:tether_stream, ^stream, :paused}, @wait
      assert {:error, :disconnected} = Task.await(sending, @wait)
      assert_receive {:tether_stream, ^stream, {:closed, :disconnected}}, @wait
      # Its handler is stopped, as one is when its connection ends.
      assert_receive {:DOWN, ^mref, :process, ^handler, _}, @wait
      assert {:error, :disconnected} = Stream.recv(stream)
      assert {:error, :disconnected} = Stream.send(stream, "x")
      assert {:error, :disconnected} = Stream.close(stream)
      assert {:error, :disconnected} = Stream.recv(theirs)
      assert_nothing_kept(pair)
      # And stays ended.
      rejoin(pair)
      assert eventually(fn -> up?(c) end, @wait)
      refute_receive {:tether_stream, ^stream, _}, 200
      assert_nothing_kept(pair)
    end

    test "for another identity, even one that says the stream's key" do
      %{client: c, listener: l} = pair = pair()
      {stream, handler, _} = held(c)
      :ok = Stream.send(stream, "mine")
      part(pair)
      assert_receive {:theirs, :paused}, @wait

      # Its key, taken from the listener itself, said by a client whose
      # handshake proves another id.
      [{_scope, key}] = Map.keys(:sys.get_state(keepers(pair)).keys)
      other = client(Tether.address(l), "someone else")
      hello = <<0::64, 0::64, @window::32, 30_000::32>>
      open = Tether.Codec.encode(:hold)
      ask = {:stream_resume, open, key, hello, :infinity}
      assert {:error, {:refused, {:said, why}}} = Tether.request(other, ask)
      assert Stream.reason(why) == :gone
      refute_received {:theirs, :resumed}

      # Whose it is still has it.
      rejoin(pair)
      assert_receive {:theirs, :resumed}, @wait
      assert there(handler, &read(&1, 4)) == "mine"
    end

    test "under the same id by a client that was started again: it knows no key" do
      %{client: c, listener: l} = pair = pair()
      {_stream, _handler, _} = held(c, 1_000)
      Tether.stop(c)
      assert_receive {:theirs, :paused}, @wait
      _again = client(Tether.address(l), "c")
      refute_receive {:theirs, :resumed}, 300
      # The handler is stopped as the time runs out; nothing stays.
      assert eventually(fn -> kept(keepers(pair)) == [] end, @wait)
    end

    test "with no authenticate: no later connection can be known to be the same client" do
      {:ok, l} =
        Tether.listen(
          transport: :tcp,
          anyone: true,
          port: 0,
          protocol: "resume",
          handler: Handler,
          assigns: %{test: self()}
        )

      on_exit(fn -> Tether.stop(l) end)
      proxy = start_supervised!({Proxy, to: Tether.address(l)})
      c = client(Proxy.port(proxy), "c")
      {:ok, stream} = Stream.open(c, :sink, resume: 30_000)
      Proxy.cut(proxy)
      assert_receive {:tether_stream, ^stream, {:closed, :disconnected}}, @wait
      refute_received {:tether_stream, ^stream, :paused}
    end

    test "when the client is stopped, its side is over at once" do
      %{client: c} = pair()
      {stream, _handler, _} = held(c)
      reading = Task.async(fn -> Stream.recv(stream, :infinity) end)
      keeper = stream.peer
      mref = Process.monitor(keeper)
      refute Task.yield(reading, 50)
      Tether.stop(c)
      assert {:error, :disconnected} = Task.await(reading)
      assert_receive {:tether_stream, ^stream, {:closed, :disconnected}}, @wait
      assert_receive {:DOWN, ^mref, :process, ^keeper, _}, @wait
      assert {:error, :disconnected} = Stream.send(stream, "x")
    end

    test "when the listener is stopped, nothing it kept is left" do
      %{client: c, listener: l} = pair = pair()
      {_stream, handler, theirs} = held(c)
      part(pair)
      assert_receive {:theirs, :paused}, @wait
      refs = for pid <- [handler, theirs.peer, keepers(pair)], do: {pid, Process.monitor(pid)}
      Tether.stop(l)
      for {pid, ref} <- refs, do: assert_receive({:DOWN, ^ref, :process, ^pid, _}, @wait)
    end
  end

  describe "one side that can't" do
    test "an other side of an older revision: a stream as before, and never an error" do
      for old <- [[server_speaks: [5, 6]], [client: [speaks: [5, 6]]]] do
        %{client: c, proxy: proxy} = pair(old)
        assert {:ok, %{revision: 6}} = Tether.info(c)
        {:ok, stream} = Stream.open(c, :echo, resume: 30_000)
        assert stream.peer == c
        :ok = Stream.send(stream, "hello")
        assert read(stream, 5) == "hello"
        Proxy.cut(proxy)
        assert_receive {:tether_stream, ^stream, {:closed, :disconnected}}, @wait
        refute_received {:tether_stream, ^stream, :paused}
      end
    end

    test "an other side with no streams at all says so, as it does for any" do
      %{client: c} = pair(server_speaks: [5])
      assert {:error, :unsupported} = Stream.open(c, :echo, resume: 30_000)
    end

    test "an other side that comes back older: it waits its time, and ends" do
      %{client: c, listener: l, proxy: proxy} = pair()
      {stream, _handler, _} = held(c, 700)
      port = Tether.address(l)
      part(%{proxy: proxy})
      Tether.stop(l)

      {:ok, older} =
        Tether.listen(
          transport: :tcp,
          anyone: true,
          port: port,
          protocol: "resume",
          handler: Handler,
          authenticate: fn _ -> {:ok, "c", %{}} end
        )

      on_exit(fn -> Tether.stop(older) end)
      older(older, [5, 6])
      rejoin(%{proxy: proxy})
      assert eventually(fn -> up?(c) end, @wait)
      assert_receive {:tether_stream, ^stream, {:closed, :disconnected}}, @wait
      assert {:ok, :pong} = Tether.call(c, :ping)
    end

    test "stream_resume_ms: 0 on the other side keeps none: over when the connection is" do
      %{client: c, proxy: proxy} = pair(server: [stream_resume_ms: 0])
      {stream, _handler, _} = held(c)
      Proxy.cut(proxy)
      assert_receive {:tether_stream, ^stream, {:closed, :disconnected}}, @wait
      refute_received {:tether_stream, ^stream, :paused}
    end

    test "each side waits no longer than either would" do
      %{client: c} = pair = pair(server: [stream_resume_ms: 300])
      {stream, _handler, _} = held(c, 60_000)
      part(pair)
      assert_receive {:tether_stream, ^stream, :paused}, @wait
      assert_receive {:tether_stream, ^stream, {:closed, :disconnected}}, 5_000
    end
  end

  describe "what is held is bounded" do
    test "while paused a sender is held at the window, and told so" do
      %{client: c} = pair = pair()
      {stream, handler, _} = held(c)
      part(pair)
      assert_receive {:tether_stream, ^stream, :paused}, @wait

      # The window, and not a byte more.
      :ok = Stream.send(stream, bytes(@window), 1_000)
      state = :sys.get_state(stream.peer)
      assert Tether.Resume.held(state.r) == @window
      sending = Task.async(fn -> Stream.send(stream, "y", :infinity) end)
      refute Task.yield(sending, 300)
      assert Tether.Resume.held(:sys.get_state(stream.peer).r) == @window
      rejoin(pair)
      assert there(handler, &read(&1, @window + 1)) |> byte_size() == @window + 1
      assert :ok = Task.await(sending)
    end

    test "a send that runs out of time while paused resets the stream, as at any time" do
      %{client: c} = pair = pair()
      {stream, handler, _} = held(c)
      part(pair)
      assert_receive {:tether_stream, ^stream, :paused}, @wait
      assert {:error, :timeout} = Stream.send(stream, bytes(2 * @window), 100)
      assert_receive {:tether_stream, ^stream, {:closed, :timeout}}, @wait
      rejoin(pair)
      assert there(handler, &read(&1, @window)) |> byte_size() == @window
      assert there(handler, &Stream.recv(&1, @wait)) == {:error, {:reset, :timeout}}
      assert_nothing_kept(pair)
    end

    test "max_streams counts those that are paused, on both sides, by identity" do
      %{client: c} = pair = pair(server: [max_streams: 2])
      {_s1, _, _} = held(c)
      {s2, _, _} = held(c)
      part(pair)
      assert_receive {:theirs, :paused}, @wait
      rejoin(pair)
      assert eventually(fn -> up?(c) end, @wait)
      assert_receive {:theirs, :resumed}, @wait
      assert_receive {:theirs, :resumed}, @wait
      assert {:error, {:refused, :busy}} = Stream.open(c, :hold, resume: 1_000)
      :ok = Stream.reset(s2)

      assert eventually(
               fn -> match?({:ok, _}, Stream.open(c, :hold, resume: 1_000)) end,
               @wait
             )
    end

    test "a listener's budget is given back, however a stream ends" do
      %{client: c} = pair = pair()
      {stream, handler, _} = held(c)
      {:ok, %{held_bytes: held}} = Tether.listener_info(pair.listener)
      # Its leg's window, and the two that are kept for it.
      assert held == 3 * @window
      Process.exit(handler, :kill)
      assert_receive {:tether_stream, ^stream, {:closed, {:reset, :owner_down}}}, @wait
      assert_nothing_kept(pair)
    end
  end

  test "resume: must be a time, and an option it doesn't know is refused" do
    %{client: c} = pair()

    assert_raise ArgumentError, ~r/resume must be/, fn ->
      Stream.open(c, :echo, resume: :infinity)
    end

    assert_raise ArgumentError, ~r/unknown/, fn -> Stream.open(c, :echo, resumes: 1) end
  end
end
