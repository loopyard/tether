defmodule Tether.LimitsTest.Gate do
  @moduledoc false
  # Holds a call's or a cast's bytes until the test says :go.
  @behaviour Tether.Handler

  @impl true
  def handle_call({:hold, _bytes}, peer), do: hold(peer)

  @impl true
  def handle_cast({:hold, _bytes}, peer), do: hold(peer)

  defp hold(peer) do
    send(peer.assigns.test, {:holding, self()})

    receive do
      :go -> :held
    end
  end
end

defmodule Tether.LimitsTest.Holder do
  @moduledoc false
  # Holds a call's bytes for as long as it is asked to.
  @behaviour Tether.Handler

  @impl true
  def handle_call({:hold, _bytes, ms}, _peer) do
    # Slow work in a handler, so calls are running side by side.
    Process.sleep(ms)
    :held
  end
end

defmodule Tether.LimitsTest.Noter do
  @moduledoc false
  # Tells the test how big a note it took.
  @behaviour Tether.Handler

  @impl true
  def handle_cast({:note, text}, peer) when is_binary(text),
    do: send(peer.assigns.test, {:noted, byte_size(text)})
end

defmodule Tether.LimitsTest.Sink do
  @moduledoc false
  # Answers a ping, and takes any blob up to 2 MB.
  @behaviour Tether.Handler

  @impl true
  def handle_call(:ping, _peer), do: :pong

  @impl true
  def handle_cast({:blob, data}, _peer) when is_binary(data) and byte_size(data) <= 2_000_000,
    do: :ok
end

defmodule Tether.LimitsTest.FrameCap do
  @moduledoc false
  # A client's handler that tells the test the size of each blob it
  # takes, and the telemetry handlers of the frame cap's tests.
  @behaviour Tether.Handler

  @impl true
  def handle_cast({:blob, data}, peer) when is_binary(data) and byte_size(data) <= 500_000,
    do: if(pid = peer.assigns[:test], do: send(pid, {:blob, byte_size(data)}))

  # When a server peer of a test that asked comes up, it casts a frame
  # bigger than max_hello at once, from another process, as an
  # application reacting to :up would.
  def on_up(_event, _measurements, %{role: :server, id: {:big_after_ready, _, size}}, _config) do
    me = self()
    spawn(fn -> Tether.cast(me, {:blob, :binary.copy("x", size)}) end)
  end

  def on_up(_event, _measurements, _meta, _config), do: :ok

  # Forwards connection events of the protocol "limits-frame-cap" to a test.
  def forward(event, _measurements, %{name: "limits-frame-cap"} = meta, test),
    do: send(test, {:telemetry, event, meta.role, meta.reason})

  def forward(_event, _measurements, _meta, _test), do: :ok
end

defmodule Tether.LimitsTest.SlowCasts do
  @moduledoc false
  # Tells the test it has a cast, then takes as long as the assigns say.
  @behaviour Tether.Handler

  @impl true
  def handle_call(:quick, _peer), do: :done

  @impl true
  def handle_cast({:blob, data}, peer) when is_binary(data) and byte_size(data) <= 1_000_000 do
    if pid = peer.assigns[:test], do: send(pid, {:blob, self()})
    # Slow work in a handler, so casts wait behind it.
    Process.sleep(peer.assigns[:cast_ms] || 0)
  end
end

defmodule Tether.LimitsTest.Held do
  @moduledoc false
  # Tells the test it has a cast, then waits to be let go (`:go`); and a
  # reply of as many bytes as it is asked for.
  @behaviour Tether.Handler

  @impl true
  def handle_cast({:blob, data}, peer) when is_binary(data) do
    if pid = peer.assigns[:test], do: send(pid, {:blob, self(), byte_size(data)})

    receive do
      :go -> :ok
    end
  end

  @impl true
  def handle_call(:quick, _peer), do: :done

  def handle_call({:reply_of, bytes}, _peer) when bytes in 0..100_000,
    do: :binary.copy("x", bytes)
end

defmodule Tether.LimitsTest do
  @moduledoc """
  Everything that can grow has a named limit, and each is held: calls
  running and waiting, the bytes of calls running and of casts not yet
  handled, the largest frame each side reads, the hello before it, the
  send queue, peers in all and from one address, handshakes and how long
  each may take. Past a limit the caller is told `:busy` and nothing is
  sent, or the connection that broke it is closed; a limit that could
  never be met is refused at start; and an idle peer gives back the big
  frames it handled.
  """
  use ExUnit.Case, async: true

  import ExUnit.CaptureLog
  import Tether.Test.Helpers

  alias Tether.LimitsTest.{FrameCap, Gate, Held, Holder, Noter, SlowCasts, Sink}
  alias Tether.Test.{Greeter, Listening, Peers, ServerHandler, Wire}
  alias Tether.Transport

  @moduletag :capture_log

  @fast [heartbeat_ms: 200, dead_after_ms: 5_000, backoff_ms: {10, 50}]
  @fast_listener Keyword.delete(@fast, :backoff_ms)

  # A listener on a port of its own, over plain TCP, that anyone may
  # dial, under the test's supervisor; `opts` win.
  defp listen(opts) do
    defaults = [transport: :tcp, anyone: true, port: 0]

    listener =
      start_supervised!({Tether.Listener, opts ++ defaults ++ @fast_listener}, id: make_ref())

    {listener, Tether.address(listener)}
  end

  # A client of `port`, started and not waited for; `opts` win.
  defp dial(port, opts) do
    defaults = [transport: :tcp, anyone: true, host: "127.0.0.1", port: port]
    start_supervised!({Tether.Peer, opts ++ defaults ++ @fast}, id: make_ref())
  end

  # A client of `port`, up.
  defp connect(port, opts), do: wait_up(dial(port, opts))

  # An authenticate that names the client by its hello and gives the
  # test's pid, and whatever else, as its assigns.
  defp test_assigns(more \\ %{}) do
    assigns = Map.put(more, :test, self())
    fn h -> {:ok, h[:id] || make_ref(), assigns} end
  end

  describe "calls running" do
    test "past max_calls at once, the server says busy, and the caller is told it was the other side" do
      {_, port} =
        listen(
          protocol: "demo",
          handler: ServerHandler,
          max_calls: 1,
          authenticate: test_assigns()
        )

      peer = connect(port, protocol: "demo")

      task = Task.async(fn -> Tether.call(peer, {:slow, 300}) end)
      assert_receive {:slow_started, 300}, 1_000
      assert {:error, {:remote, :busy}} = Tether.call(peer, {:slow, 0})
      assert {:ok, :done} = Task.await(task)
    end

    test "max_calls: 2 holds calls to two" do
      {_, port} = listen(protocol: "limits", handler: Sink, max_calls: 2)
      c = connect(port, protocol: "limits")
      assert {:ok, :pong} = Tether.call(c, :ping)
    end

    test "calls running hold no more than max_call_bytes: past it the caller is told the other side is busy" do
      {listener, port} =
        listen(
          protocol: "limits",
          handler: Holder,
          max_frame_bytes: 200_000,
          max_call_bytes: 250_000,
          authenticate: fn _ -> {:ok, :one} end
        )

      client = connect(port, protocol: "limits", max_frame_bytes: 200_000)

      big = :binary.copy("x", 150_000)
      slow = Task.async(fn -> Tether.call(client, {:hold, big, 500}) end)
      assert eventually(fn -> match?({:ok, %{running: 1}}, server_info(listener)) end)

      # A second as big would take what is running past 250,000 bytes.
      assert Tether.call(client, {:hold, big, 0}) == {:error, {:remote, :busy}}
      # A small one fits beside it.
      assert Tether.call(client, {:hold, "small", 0}) == {:ok, :held}

      assert Task.await(slow) == {:ok, :held}
      assert {:ok, %{running: 0, running_bytes: 0}} = server_info(listener)
      assert Tether.call(client, {:hold, big, 0}) == {:ok, :held}
    end

    test "a max_call_bytes smaller than a frame is refused at start: such a call could never run" do
      assert_raise ArgumentError,
                   ~r/max_call_bytes: \(1000\) must be at least max_frame_bytes:/,
                   fn ->
                     Tether.Listener.start_link(
                       protocol: "limits",
                       transport: :tcp,
                       anyone: true,
                       heartbeat_ms: 50,
                       port: 0,
                       max_call_bytes: 1_000
                     )
                   end
    end
  end

  describe "a listener's budget (max_listener_bytes, #48)" do
    # A listener that holds at most 250,000 bytes of its clients' calls
    # and casts, across all its connections; each connection alone may
    # hold 16 MB of each.
    defp budgeted do
      listen(
        protocol: "budget",
        handler: Gate,
        max_frame_bytes: 200_000,
        max_listener_bytes: 250_000,
        authenticate: test_assigns()
      )
    end

    defp budget_client(port, id),
      do: connect(port, protocol: "budget", max_frame_bytes: 200_000, hello: %{id: id})

    defp held(listener) do
      {:ok, %{held_bytes: held}} = Tether.listener_info(listener)
      held
    end

    test "calls on two connections, each within its own limits, are held to it together: past it, :busy" do
      {listener, port} = budgeted()
      a = budget_client(port, "a")
      b = budget_client(port, "b")
      big = :binary.copy("x", 150_000)

      first = Task.async(fn -> Tether.call(a, {:hold, big}) end)
      assert_receive {:holding, holder}, 2_000
      assert held(listener) > 150_000

      # A second as big, on the other connection, would take the
      # listener past 250,000 bytes. A small one fits.
      assert Tether.call(b, {:hold, big}) == {:error, {:remote, :busy}}
      small = Task.async(fn -> Tether.call(b, {:hold, "small"}) end)
      assert_receive {:holding, small_holder}, 2_000
      send(small_holder, :go)
      assert Task.await(small) == {:ok, :held}

      send(holder, :go)
      assert Task.await(first) == {:ok, :held}
      assert eventually(fn -> held(listener) == 0 end)

      second = Task.async(fn -> Tether.call(b, {:hold, big}) end)
      assert_receive {:holding, holder}, 2_000
      send(holder, :go)
      assert Task.await(second) == {:ok, :held}
    end

    test "a cast that would take it past closes its connection as :overloaded; its client is given it back" do
      {listener, port} = budgeted()
      a = budget_client(port, "a")
      b = budget_client(port, "b")
      big = :binary.copy("x", 150_000)

      # The client is told only that the link closed; the server says why.
      test = self()
      handler = "budget-#{inspect(make_ref())}"

      :telemetry.attach(
        handler,
        [:tether, :connection, :down],
        &__MODULE__.server_down/4,
        test
      )

      on_exit(fn -> :telemetry.detach(handler) end)

      first = Task.async(fn -> Tether.call(a, {:hold, big}) end)
      assert_receive {:holding, holder}, 2_000

      ref = Tether.watch(b)
      assert_receive {:tether, ^ref, :up}, 2_000
      assert :ok = Tether.cast(b, {:hold, big})
      assert_receive {:tether, ^ref, {:unacknowledged, [{:hold, ^big}]}}, 5_000
      assert_receive {:tether, ^ref, :down}, 2_000
      assert_receive {:server_down, :overloaded}, 2_000

      # The other connection is untouched.
      send(holder, :go)
      assert Task.await(first) == {:ok, :held}
      assert eventually(fn -> held(listener) == 0 end)
    end

    # Each server connection of the protocol "budget" that ends, and why.
    def server_down(_event, _measurements, %{role: :server, name: "budget"} = meta, test),
      do: send(test, {:server_down, meta.reason})

    def server_down(_event, _measurements, _meta, _config), do: :ok

    test "a cast handled gives back what it held, and so does a peer killed outright" do
      {listener, port} = budgeted()
      a = budget_client(port, "a")
      big = :binary.copy("x", 150_000)

      assert :ok = Tether.cast(a, {:hold, big})
      assert_receive {:holding, holder}, 2_000
      assert held(listener) > 150_000
      send(holder, :go)
      assert eventually(fn -> held(listener) == 0 end)

      Task.start(fn -> Tether.call(a, {:hold, big}) end)
      assert_receive {:holding, _holder}, 2_000
      assert held(listener) > 150_000
      [{"a", server}] = Tether.peers(listener)
      Process.exit(server, :kill)
      assert eventually(fn -> held(listener) == 0 end)
    end

    test "a max_listener_bytes smaller than a frame is refused at start: such a call could never run" do
      assert_raise ArgumentError,
                   ~r/max_listener_bytes: \(1000\) must be at least max_frame_bytes:/,
                   fn ->
                     Tether.Listener.start_link(
                       protocol: "limits",
                       transport: :tcp,
                       anyone: true,
                       port: 0,
                       max_listener_bytes: 1_000
                     )
                   end
    end
  end

  defp server_info(listener) do
    case Tether.peers(listener) do
      [{_id, pid}] -> Tether.info(pid)
      _ -> nil
    end
  end

  describe "calls waiting" do
    test "no more than max_waiting calls wait at once: the next is told :busy, and nothing is sent" do
      {_, port} =
        listen(
          protocol: "greeting",
          handler: Greeter,
          hello: %{site: "here"},
          authenticate: fn hello -> {:ok, hello.id, %{tier: :paid}} end
        )

      peer = connect(port, protocol: "greeting", hello: %{id: "runner"}, max_waiting: 2)

      # Hold the peer still so three calls are in its mailbox together.
      :sys.suspend(peer)
      tasks = for _ <- 1..3, do: Task.async(fn -> Tether.call(peer, :me) end)

      # The three calls, whatever else (a heartbeat, a timer) is queued
      # with them.
      assert eventually(fn ->
               {:messages, queued} = Process.info(peer, :messages)
               Enum.count(queued, &match?({:"$gen_call", _, _}, &1)) == 3
             end)

      :sys.resume(peer)

      answers = Task.await_many(tasks)
      assert Enum.count(answers, &match?({:ok, _}, &1)) == 2
      assert Enum.count(answers, &(&1 == {:error, :busy})) == 1
      assert Peers.info(peer).pending == 0
    end
  end

  describe "casts not yet handled" do
    test "unhandled casts past max_cast_bytes close the connection as :overloaded" do
      {_, port} =
        listen(
          protocol: "limits-casts",
          handler: SlowCasts,
          max_cast_bytes: 100_000,
          authenticate: test_assigns(%{cast_ms: 60_000})
        )

      ref = make_ref()

      :telemetry.attach(
        ref,
        [:tether, :connection, :down],
        fn _, _, meta, pid ->
          # This test's connections only: others' can be ending too.
          if meta.name == "limits-casts", do: send(pid, {:down, meta.reason})
        end,
        self()
      )

      on_exit(fn -> :telemetry.detach(ref) end)

      {s, {:ready, 1}} = Wire.handshake(port, protocol: "limits-casts", hello: %{id: "w"})
      :ok = :inet.setopts(s, active: false)
      blob = :binary.copy("x", 40_000)

      for seq <- 1..3, do: :ok = Wire.send_term(s, {:cast, seq, {:blob, blob}})

      assert {:error, :closed} = read_until_closed(s)
      assert_receive {:down, :overloaded}, 1_000
    end

    test "under max_cast_bytes the same casts are taken" do
      {l, port} =
        listen(
          protocol: "limits-casts",
          handler: SlowCasts,
          max_cast_bytes: 200_000,
          authenticate: test_assigns(%{cast_ms: 0})
        )

      {s, {:ready, 1}} = Wire.handshake(port, protocol: "limits-casts", hello: %{id: "w"})
      blob = :binary.copy("x", 40_000)

      for round <- 0..3 do
        for seq <- (round * 3 + 1)..(round * 3 + 3),
            do: :ok = Wire.send_term(s, {:cast, seq, {:blob, blob}})

        for _ <- 1..3, do: assert_receive({:blob, _}, 1_000)
      end

      assert {:ok, [{"w", _}]} = {:ok, Tether.peers(l)}
      :gen_tcp.close(s)
    end
  end

  defp read_until_closed(s) do
    case Wire.recv_term(s, 2_000) do
      {:ok, term} ->
        if Wire.unasked?(term), do: read_until_closed(s), else: {:said, term}

      other ->
        other
    end
  end

  describe "the largest frame each side reads" do
    test "is said in the handshake, and a cast or call the other side would close on is never sent" do
      {l, port} =
        listen(
          protocol: "limits-frame",
          handler: Held,
          max_frame_bytes: 4_096,
          authenticate: test_assigns()
        )

      c =
        connect(port,
          protocol: "limits-frame",
          handler: Held,
          hello: %{id: "c"},
          assigns: %{test: self()},
          max_frame_bytes: 65_536
        )

      # The client reads more than the server: it is the server's limit
      # that its casts and calls keep to.
      assert {:error, {:invalid, :too_big}} = Tether.cast(c, blob(8_000))
      assert {:error, {:invalid, :too_big}} = Tether.call(c, {:slow, :binary.copy("x", 8_000)})

      # Nothing was sent, so nothing closed: the connection is the one it
      # was, and what fits goes.
      assert :ok = Tether.cast(c, blob(1_000))
      send(handling(), :go)
      assert :ok = Tether.sync(c, 2_000)
      assert {:ok, :done} = Tether.call(c, :quick)
      assert {:ok, %{status: :up}} = Tether.info(c)

      # The other way, the server may send what the client reads.
      [{"c", peer}] = Listening.peers(l)
      assert :ok = Tether.cast(peer, blob(8_000))
      assert {:error, {:invalid, :too_big}} = Tether.cast(peer, blob(70_000))
    end

    test "a reply bigger than its caller reads is :bad_reply to the caller, and the connection stays up" do
      {l, port} =
        listen(
          protocol: "limits-frame",
          handler: Held,
          max_frame_bytes: 65_536,
          authenticate: test_assigns()
        )

      c =
        connect(port,
          protocol: "limits-frame",
          handler: Held,
          hello: %{id: "c"},
          max_frame_bytes: 4_096
        )

      [{"c", peer}] = Listening.peers(l)

      # The server calls the client; the client's reply is fine for the
      # server. The client calls nothing big; the server's reply to it
      # would be 8,000 bytes, more than the client reads.
      assert {:ok, reply} = Tether.call(peer, {:reply_of, 8_000})
      assert byte_size(reply) == 8_000
      assert {:error, :bad_reply} = Tether.call(c, {:reply_of, 8_000})
      assert {:ok, reply} = Tether.call(c, {:reply_of, 1_000})
      assert byte_size(reply) == 1_000
      assert {:ok, %{status: :up}} = Tether.info(c)
    end
  end

  defp blob(bytes), do: {:blob, :binary.copy("x", bytes)}

  # The handler of each cast, as it starts.
  defp handling do
    receive do
      {:blob, pid, _size} -> pid
    after
      2_000 -> flunk("no cast was handled")
    end
  end

  describe "a bigger max_frame_bytes" do
    @big 32 * 1_048_576

    defp memory(extra),
      do: [transport: :memory, address: {:limits, make_ref()}, anyone: true] ++ extra

    test "a bigger max_frame alone starts, with a queue and a cast window of a frame" do
      opts = memory(max_frame_bytes: @big)
      {:ok, listener} = Tether.listen([protocol: "limits"] ++ opts)
      {:ok, peer} = Tether.connect([protocol: "limits"] ++ opts)
      peer_ref = Tether.watch(peer)
      assert_receive {:tether, ^peer_ref, :up}, 5_000

      # The send queue's limit: Tether.info/1 says how much is queued,
      # not how much may be.
      assert :sys.get_state(peer).core.limits.max_send_queue == @big
      assert up?(peer)

      Tether.stop(peer)
      Tether.stop(listener)
    end

    test "a cast bigger than the usual window goes, with max_frame alone" do
      opts = memory(max_frame_bytes: @big)

      {:ok, listener} =
        Tether.listen([protocol: "limits", handler: Noter, authenticate: test_assigns()] ++ opts)

      {:ok, peer} = Tether.connect([protocol: "limits", hello: %{id: "a"}] ++ opts)
      peer_ref = Tether.watch(peer)
      assert_receive {:tether, ^peer_ref, :up}, 5_000

      # 20 MB: past the 16 MB a window is when nothing is said, under the frame.
      text = String.duplicate("x", 20 * 1_048_576)
      assert :ok = Tether.cast(peer, {:note, text})
      assert_receive {:noted, 20_971_520}, 30_000

      Tether.stop(peer)
      Tether.stop(listener)
    end

    test "a send queue said smaller than a frame is refused at start" do
      Process.flag(:trap_exit, true)
      opts = memory(max_frame_bytes: @big, max_send_queue_bytes: 1_048_576)

      assert %ArgumentError{message: message} =
               assert_raise(ArgumentError, fn ->
                 Tether.connect([protocol: "limits"] ++ opts)
               end)

      assert message =~ "max_send_queue"
    end
  end

  describe "the send queue" do
    test "past max_send_queue a cast or call is :busy and nothing is queued; a peer that never reads still ends the connection within send_timeout" do
      port = deaf_server()
      blob = blob(1_500_000)

      frame = byte_size(Tether.Codec.frame({:cast, 1, blob}))

      c =
        connect(port,
          protocol: "limits-frame",
          handler: nil,
          hello: %{id: "c"},
          socket: [sndbuf: 8_192],
          max_frame_bytes: 2_100_000,
          send_timeout: 1_500,
          max_send_queue_bytes: 5 * frame,
          heartbeat_ms: 60_000,
          dead_after_ms: 120_000
        )

      ref = Tether.watch(c)
      assert_receive {:tether, ^ref, :up}
      assert_receive {:deaf, _socket}, 2_000

      # The first frame goes out a slice at a time, each said written as
      # the socket takes it. How much a socket nobody reads takes in
      # (the kernel's buffers on both ends) is the machine's to say, and
      # it takes it as it gets to it: the writer is held once it has got
      # some of the frame out, so what is counted stays put from here.
      assert :ok = Tether.cast(c, blob)
      # A peer's writer is its own process, which no public function
      # names: read from its state, to hold it still.
      writer = :sys.get_state(c).writer
      assert eventually(fn -> Peers.info(c).send_queue < frame end)
      :erlang.suspend_process(writer)
      held = Peers.info(c).send_queue
      assert held > 0 and held < frame
      results = for _ <- 1..7, do: Tether.cast(c, blob)

      # Four more went to the writer (the rest of the first is still
      # held); the rest were told :busy, not queued.
      assert results == List.duplicate(:ok, 4) ++ List.duplicate({:error, :busy}, 3)

      # Casts that fill what room is left go too; then a call is :busy as
      # well. Little is left if only the frame that says the first is
      # coming has gone, its parts waiting for a ping to be answered.
      overhead = frame - 1_500_000
      room = frame - held - overhead
      if room >= 0, do: assert(:ok = Tether.cast(c, blob(room)))
      assert {:error, :busy} = Tether.call(c, :quick, 1_000)

      # Still answering while its writer waits on the socket.
      {ms, info} = timed(fn -> Peers.info(c) end)
      assert ms < 500 and info.status == :up
      taken = if room >= 0, do: 6, else: 5
      assert info.send_queue == if(room >= 0, do: 5 * frame, else: held + 4 * frame)
      assert info.unacknowledged == taken
      :erlang.resume_process(writer)

      # The writer can't finish within send_timeout: the connection ends,
      # and every cast taken is handed back, as when a peer wrote itself.
      assert_receive {:tether, ^ref, {:unacknowledged, back}}, 5_000
      assert length(back) == taken
      assert_receive {:tether, ^ref, :down}, 1_000
    end
  end

  test "a peer that stops answering ends the connection within twice send_timeout" do
    # Bulk waits send_timeout for an answer, and then goes without one:
    # the socket, which nothing is read from, is what ends the connection.
    c =
      connect(deaf_server(),
        protocol: "limits-frame",
        handler: nil,
        hello: %{id: "c"},
        socket: [sndbuf: 8_192],
        send_timeout: 1_000,
        heartbeat_ms: 60_000,
        dead_after_ms: 120_000
      )

    ref = Tether.watch(c)
    assert_receive {:tether, ^ref, :up}
    assert_receive {:deaf, _socket}, 2_000

    for _ <- 1..60, do: assert(:ok = Tether.cast(c, blob(50_000)))
    assert :ok = Tether.cast(c, blob(500_000))

    {ms, _} = timed(fn -> assert_receive {:tether, ^ref, :down}, 20_000 end)
    assert ms < 6_000
  end

  # A server by hand that finishes the handshake and then reads nothing.
  defp deaf_server do
    {:ok, l} =
      :gen_tcp.listen(0, [:binary, packet: 4, active: false, ip: {127, 0, 0, 1}, recbuf: 8_192])

    {:ok, port} = :inet.port(l)
    test = self()

    pid =
      spawn_link(fn ->
        {:ok, s} = :gen_tcp.accept(l)
        :ok = :inet.setopts(s, recbuf: 8_192)
        # It says it reads frames as big as any these tests send.
        :ok = Wire.welcome(s, %{}, Wire.max_frame(64 * 1_048_576))
        :ok = Wire.send_term(s, Wire.ready())
        send(test, {:deaf, s})

        receive do
          :close -> :gen_tcp.close(s)
        end
      end)

    on_exit(fn -> send(pid, :close) end)
    port
  end

  # How long `fun` takes, in milliseconds, and what it gave.
  defp timed(fun) do
    started = System.monotonic_time(:millisecond)
    result = fun.()
    {System.monotonic_time(:millisecond) - started, result}
  end

  describe "the hello" do
    test "can't be bigger than max_hello, so it can't be held in memory" do
      {listener, port} =
        listen(
          protocol: "demo",
          handler: ServerHandler,
          secret: "correct horse battery staple 42!"
        )

      their = List.duplicate([], 130_000) |> List.duplicate(7)
      assert byte_size(:erlang.term_to_binary(their)) > 65_536

      # The server closes as soon as it reads the length, so the write may
      # be cut short, and the close may come as a reset.
      s = Wire.open(port)

      _ =
        Wire.send_term(
          s,
          {:hello, <<5::32>>, "demo", their, <<1_048_576::32>>, :crypto.strong_rand_bytes(32)}
        )

      assert {:error, reason} = :gen_tcp.recv(s, 0, 2_000)
      assert reason in [:closed, :econnreset]
      assert eventually(fn -> server_peers(listener) == [] end, 2_000)
    end
  end

  # The frame cap is applied when a frame arrives, not when it is read.
  # Over :memory it once was checked as the frame arrived, under the cap
  # the handshake had set: a frame bigger than max_hello sent the moment
  # a connection was up was lost, and the connection with it; and a first
  # frame bigger than max_hello was taken whole and decoded. gen_tcp
  # holds the bytes and frames them when read, under the cap set by then.
  describe "the frame cap, as a frame arrives" do
    test "a frame over max_hello sent right after :ready reaches the client (memory)" do
      {rounds, lost} = big_after_ready(5, 100, :memory)

      assert lost == 0,
             "#{lost} of 500 connections were lost to :emsgsize, in #{rounds}/5 rounds"
    end

    # The same over a Unix socket holds: gen_tcp frames when it reads.
    test "a frame over max_hello sent right after :ready reaches the client (local)" do
      {rounds, lost} = big_after_ready(3, 100, :local)

      assert lost == 0,
             "#{lost} of 300 connections were lost to :emsgsize, in #{rounds}/3 rounds"
    end

    test "a first frame over max_hello is refused as too big, not decoded" do
      at = {:limits, make_ref()}
      _listener = frame_cap_listen(address: at)

      {bad, examples} =
        trials(30, fn _ ->
          {:ok, t} = Transport.connect(:memory, nil, nil, [address: at], 1_000)

          big =
            {:hello, <<5::32>>, "limits-frame-cap", :binary.copy("x", 200_000), <<1_048_576::32>>,
             :crypto.strong_rand_bytes(32)}

          :ok = Transport.send(t, :erlang.term_to_binary(big))

          answer =
            case Transport.recv(t, 2_000) do
              {:ok, frame} -> :erlang.binary_to_term(frame)
              error -> error
            end

          Transport.close(t)

          case answer do
            {:refused, :emsgsize} -> :ok
            # Closed without a word is fine too.
            {:error, :closed} -> :ok
            other -> other
          end
        end)

      assert bad == 0,
             "a 200 KB first frame was taken and decoded in #{bad}/30 runs: #{inspect(examples)}"
    end
  end

  # A listener and a client of the protocol "limits-frame-cap", on the
  # in-BEAM link unless `opts` say another; `opts` win.
  defp frame_cap_listen(opts) do
    test = self()

    defaults =
      [
        transport: :memory,
        protocol: "limits-frame-cap",
        handler: Sink,
        authenticate: fn hello -> {:ok, hello.id, %{test: test}} end
      ] ++ @fast_listener

    start_supervised!({Tether.Listener, Keyword.merge(defaults, opts)}, id: make_ref())
  end

  defp frame_cap_dial(opts) do
    defaults =
      [
        transport: :memory,
        protocol: "limits-frame-cap",
        handler: FrameCap,
        hello: %{id: "c"},
        assigns: %{test: self()}
      ] ++ @fast

    start_supervised!({Tether.Peer, Keyword.merge(defaults, opts)}, id: make_ref())
  end

  # `rounds` rounds of `n` clients dialing at once; each server peer
  # casts a 100 KB blob the moment it is up. Gives the rounds in which a
  # connection was lost to :emsgsize, and how many such losses in all.
  defp big_after_ready(rounds, n, kind) do
    handler = {:big_after_ready, make_ref()}

    :telemetry.attach(handler, [:tether, :connection, :up], &FrameCap.on_up/4, nil)

    downs = {:big_after_ready_downs, make_ref()}

    :telemetry.attach(downs, [:tether, :connection, :down], &FrameCap.forward/4, self())

    on_exit(fn ->
      :telemetry.detach(handler)
      :telemetry.detach(downs)
    end)

    losses =
      for round <- 1..rounds do
        where =
          case kind do
            :memory -> [address: {:limits, make_ref()}]
            :local -> [path: Path.join(private_dir(), "big-#{round}.sock")]
          end

        test = self()

        listener =
          frame_cap_listen(
            [
              transport: kind,
              authenticate: fn h -> {:ok, {:big_after_ready, h.id, 100_000}, %{test: test}} end
            ] ++ where
          )

        clients =
          for i <- 1..n, do: frame_cap_dial([transport: kind, hello: %{id: "big#{i}"}] ++ where)

        # Every client gets its blob in the end (it reconnects if not).
        for _ <- 1..n, do: assert_receive({:blob, 100_000}, 10_000)
        # Time for the word of a lost connection to come, if one was lost:
        # what this test proves doesn't happen.
        Process.sleep(100)
        lost = count_messages({:telemetry, [:tether, :connection, :down], :client, :emsgsize})
        for c <- clients, do: stop_supervised(find_child_id(c))
        stop_supervised(find_child_id(listener))
        flush_all()
        lost
      end

    {Enum.count(losses, &(&1 > 0)), Enum.sum(losses)}
  end

  defp count_messages(pattern, count \\ 0) do
    receive do
      ^pattern -> count_messages(pattern, count + 1)
    after
      0 -> count
    end
  end

  defp flush_all do
    receive do
      _ -> flush_all()
    after
      0 -> :ok
    end
  end

  # The id start_supervised! gave the child with this pid.
  defp find_child_id(pid) do
    {:ok, sup} = ExUnit.fetch_test_supervisor()
    {id, _, _, _} = Enum.find(Supervisor.which_children(sup), &(elem(&1, 1) == pid))
    id
  end

  # Runs `fun` `n` times; gives how many runs returned something other
  # than :ok, and the first few of those.
  defp trials(n, fun) do
    bad = for i <- 1..n, (r = fun.(i)) != :ok, do: r
    {length(bad), Enum.take(bad, 3)}
  end

  describe "peers" do
    test "an address holds no more than max_peers_per_address of the listener's peers" do
      {listener, port} =
        listen(
          protocol: "greeting",
          handler: Greeter,
          max_peers_per_address: 1,
          authenticate: fn hello -> {:ok, hello.id, %{tier: :paid}} end
        )

      a = connect(port, protocol: "greeting", hello: %{id: "a"})
      b = dial(port, protocol: "greeting", hello: %{id: "b"})

      assert eventually(fn ->
               match?({:ok, %{turned_away: n}} when n >= 2, Tether.listener_info(listener))
             end)

      refute up?(b)
      assert {:ok, %{peers: 1, accepted: 1}} = Tether.listener_info(listener)

      # One gone, the other comes in.
      :ok = Tether.stop(a)
      assert eventually(fn -> up?(b) end)
    end

    # Idle connections count against max_peers until their handshake
    # times out, so a stranger holding max_peers of them keeps everyone
    # else out for that long: the docs say so.
    test "idle connections hold max_peers, as conceded, until they go" do
      {listener, port} = listen(protocol: "demo", handler: ServerHandler, max_peers: 3)

      idle =
        for _ <- 1..3 do
          {:ok, s} = :gen_tcp.connect(~c"127.0.0.1", port, [:binary, active: false])
          s
        end

      assert eventually(fn ->
               match?({:ok, %{handshakes: 3}}, Tether.listener_info(listener))
             end)

      {client, _log} = with_log(fn -> dial(port, protocol: "demo") end)
      assert never(fn -> up?(client) end, 200)

      Enum.each(idle, &:gen_tcp.close/1)
      {served, _log} = with_log(fn -> eventually(fn -> up?(client) end, 3_000) end)
      assert served, "the idle sockets went and the honest client still wasn't served"
    end

    test "idle peers do not hold the big frames they handled" do
      # Heartbeats as far apart as by default: one every 200 ms would wake
      # a peer before it had been idle long enough to hibernate.
      slow = [heartbeat_ms: 15_000, dead_after_ms: 45_000]
      {l, port} = listen([protocol: "limits", handler: Sink, max_frame_bytes: 2_100_000] ++ slow)

      clients =
        for _ <- 1..4,
            do:
              connect(
                port,
                [protocol: "limits", max_frame_bytes: 2_100_000, hibernate_after: 200] ++ slow
              )

      for c <- clients, do: :ok = Tether.cast(c, {:blob, :crypto.strong_rand_bytes(1_500_000)})
      for c <- clients, do: :ok = Tether.sync(c)

      servers = server_peers(l)
      # A peer's inbox is its own process, which no public function names:
      # read from its state.
      inboxes = for s <- servers, do: :sys.get_state(s).inbox
      held = fn -> Enum.sum(for p <- servers ++ clients ++ inboxes, do: binaries(p)) end

      assert eventually(fn -> held.() < 1_500_000 end),
             "#{held.()} bytes of binaries still referenced"
    end
  end

  defp binaries(pid) do
    case Process.info(pid, :binary) do
      {:binary, bins} -> bins |> Enum.map(&elem(&1, 1)) |> Enum.sum()
      nil -> 0
    end
  end

  describe "handshakes" do
    test "idle sockets past max_handshakes are turned away, and don't keep a real client out" do
      {l, port} =
        listen(
          protocol: "limits-casts",
          handler: SlowCasts,
          max_handshakes: 2,
          handshake_timeout: 1_000,
          authenticate: test_assigns()
        )

      a = connect(port, protocol: "limits-casts", hello: %{id: "a"})

      idle = for _ <- 1..4, do: Wire.open(port)

      assert eventually(fn ->
               match?({:ok, %{turned_away: 2}}, Tether.listener_info(l))
             end)

      closed =
        for s <- idle,
            :gen_tcp.recv(s, 0, 100) == {:error, :closed},
            do: s

      assert length(closed) == 2,
             "#{length(closed)} of 4 idle sockets were turned away, with 2 handshake slots"

      started = System.monotonic_time(:millisecond)
      b = dial(port, protocol: "limits-casts", hello: %{id: "b"})
      assert {:ok, :done} = Tether.call(a, :quick)

      assert eventually(fn -> up?(b) end, 3_000), "a real client was kept out"
      waited = System.monotonic_time(:millisecond) - started
      assert waited < 2_500, "a real client waited #{waited} ms"

      # The two that held slots were closed at the deadline.
      for s <- idle -- closed, do: assert({:error, :closed} = :gen_tcp.recv(s, 0, 1_000))

      assert {:ok, :done} = Tether.call(a, :quick)
      assert {:ok, :done} = Tether.call(b, :quick)
      for s <- idle, do: :gen_tcp.close(s)
    end

    test "a handshake that takes longer than handshake_timeout is closed, authenticate and all" do
      test = self()

      {l, port} =
        listen(
          protocol: "limits-casts",
          handler: SlowCasts,
          handshake_timeout: 300,
          authenticate_timeout: :timer.hours(1),
          authenticate: fn h ->
            send(test, {:authenticating, self()})
            # An authenticate that never returns.
            Process.sleep(:infinity)
            {:ok, h.id}
          end
        )

      c =
        dial(port,
          protocol: "limits-casts",
          hello: %{id: "c"},
          connect_timeout: 60_000,
          backoff_ms: {5_000, 5_000}
        )

      assert_receive {:authenticating, fun}, 2_000

      assert eventually(fn -> not Process.alive?(fun) end, 2_000),
             "authenticate outlived the deadline"

      assert eventually(fn -> Tether.peers(l) == [] and not up?(c) end, 2_000)
    end
  end
end
