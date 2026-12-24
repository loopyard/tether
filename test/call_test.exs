defmodule Tether.CallTest.ServerHandler do
  @moduledoc false
  # The listener's side of the protocol "call".
  @behaviour Tether.Handler

  @impl true
  def handle_call({:grant, "nope.example"}, _peer), do: :refused

  def handle_call({:grant, host}, _peer) when is_binary(host) and byte_size(host) <= 64,
    do: {:granted, byte_size(host)}

  # Tells the test where it runs, then takes `ms`.
  def handle_call({:slow, ms}, peer) when ms in 0..600_000 do
    if pid = peer.assigns[:test], do: send(pid, {:slow, self()})
    # A handler simulating slow work.
    Process.sleep(ms)
    :done
  end

  # Takes `ms` and answers with its caller's `n`, so an answer that reaches
  # the wrong caller shows.
  def handle_call({:slow, ms, n}, _peer) when is_integer(ms) and is_integer(n) do
    # A handler simulating slow work.
    Process.sleep(ms)
    {:slow, n}
  end

  # Never answers; tells the test (or a collector) where it runs.
  def handle_call(:hang, peer) do
    if pid = peer.assigns[:test], do: send(pid, {:hanging, self()})
    # A handler that hangs.
    Process.sleep(:infinity)
  end

  def handle_call(:quick, _peer), do: :done
  def handle_call({:size, bytes}, _peer) when is_binary(bytes), do: {:size, byte_size(bytes)}
  def handle_call({:give, n}, _peer) when n in 0..1_000_000, do: :binary.copy("z", n)
end

defmodule Tether.CallTest do
  @moduledoc """
  A call over a real connection: it is answered with what its handler
  returns, or its caller is told which of three it was. `:disconnected`
  and `:busy` mean it never left; `:interrupted` and `:timeout` mean it
  may have run. A call carries what is left of its caller's time, a
  handler is stopped when that runs out or its caller goes, and nothing
  a server says can make a call look as if it never left.
  """
  use ExUnit.Case, async: true

  import Tether.Test.Helpers

  alias Tether.CallTest.ServerHandler
  alias Tether.Test.{ClientHandler, Wire}
  alias Tether.Transport

  @moduletag :capture_log

  @fast [heartbeat_ms: 200, dead_after_ms: 5_000]

  defp server(opts) do
    test = self()

    [
      protocol: "call",
      handler: ServerHandler,
      transport: :tcp,
      anyone: true,
      port: 0,
      authenticate: fn h -> {:ok, h.id, %{test: test}} end
    ]
    |> Keyword.merge(@fast)
    |> Keyword.merge(opts)
  end

  defp client(port, opts) do
    [
      protocol: "call",
      handler: ClientHandler,
      transport: :tcp,
      anyone: true,
      host: "127.0.0.1",
      port: port,
      hello: %{id: "c"},
      backoff_ms: {10, 30},
      assigns: %{test: self()}
    ]
    |> Keyword.merge(@fast)
    |> Keyword.merge(opts)
  end

  defp listen(opts \\ []) do
    {:ok, l} = Tether.listen(server(opts))
    on_exit(fn -> Tether.stop(l) end)
    {l, Tether.address(l)}
  end

  # Connected and up.
  defp connect(port, opts \\ []) do
    {:ok, c} = Tether.connect(client(port, opts))
    on_exit(fn -> Tether.stop(c) end)
    wait_up(c)
  end

  # How long `fun` takes, in milliseconds, and what it gave.
  defp timed(fun) do
    started = System.monotonic_time(:millisecond)
    result = fun.()
    {System.monotonic_time(:millisecond) - started, result}
  end

  defp telemetry(events) do
    ref = make_ref()
    test = self()

    :telemetry.attach_many(
      ref,
      events,
      fn event, measurements, meta, _ ->
        # This protocol's connections only: others' can still be ending.
        if meta.name == "call",
          do: send(test, {:telemetry, event, measurements, meta})
      end,
      nil
    )

    on_exit(fn -> :telemetry.detach(ref) end)
  end

  defp running(l) do
    case Tether.peers(l) do
      [{_, s}] -> Tether.Test.Peers.info(s).running
      _ -> :none
    end
  end

  # The next frame a hand-written client reads that a real peer says
  # unasked (heartbeats, acknowledgements) doesn't hide.
  defp answer(s) do
    case Wire.recv_term(s, 2_000) do
      {:ok, term} -> if Wire.unasked?(term), do: answer(s), else: {:ok, term}
      other -> other
    end
  end

  # A server by hand that fills the client's socket: it finishes the
  # handshake and then reads nothing until told to.
  defp deaf_server do
    {:ok, listen} =
      :gen_tcp.listen(0, [:binary, packet: 4, active: false, reuseaddr: true, recbuf: 4_096])

    {:ok, port} = :inet.port(listen)
    test = self()

    pid =
      spawn_link(fn ->
        {:ok, s} = :gen_tcp.accept(listen)
        :ok = Wire.welcome(s)
        :ok = Wire.send_term(s, Wire.ready())
        send(test, :handshaken)

        receive do
          :read -> :ok
        end

        send(test, {:frames, drain(s, [])})
      end)

    {port, pid}
  end

  defp drain(s, acc) do
    case :gen_tcp.recv(s, 0, 500) do
      {:ok, frame} -> drain(s, [Tether.Test.Wire.term(frame) | acc])
      {:error, _} -> Enum.reverse(acc)
    end
  end

  # The next call a server by hand reads, past anything else.
  defp next_call(s) do
    case Wire.recv_term(s, 5_000) do
      {:ok, {:call, _, _, _} = call} -> call
      {:ok, _} -> next_call(s)
    end
  end

  # A fake server: answers each call with the next reason in `reasons`.
  defp fake(s, reasons) do
    receive do
      {:tcp, ^s, frame} ->
        case Tether.Test.Wire.term(frame) do
          {:call, ref, _, _left} ->
            [reason | rest] = reasons
            :ok = Wire.send_term(s, {:fail, ref, reason})
            fake(s, rest)

          # It sends no casts and so handles none: 0, 0.
          {:ping, _sent, _handled} ->
            :ok = Wire.send_term(s, Wire.beat(:pong))
            fake(s, reasons)

          _ ->
            fake(s, reasons)
        end

      {:tcp_closed, ^s} ->
        :ok
    end
  end

  # Counts hang handlers alive at once, per connection: the most ever, by
  # monitor. max_calls bounds one connection's handlers (docs/spec.md L2):
  # a server peer killed outright has its handlers killed just after it,
  # by its own supervisor, and a reconnect of the same id in that moment
  # may already run its own.
  defp collector do
    spawn_link(fn -> collect(%{}, 0, 0) end)
  end

  defp collect(alive, peak, started) do
    receive do
      {:hanging, pid} ->
        ref = Process.monitor(pid)

        # A handler is a task its server peer started: that peer is its
        # first caller. One already gone held no slot worth counting.
        case Process.info(pid, :dictionary) do
          {:dictionary, dict} ->
            [peer | _] = Keyword.fetch!(dict, :"$callers")
            alive = Map.put(alive, pid, peer)
            here = Enum.count(alive, fn {_, p} -> p == peer end)
            collect(alive, max(peak, here), started + 1)

          nil ->
            Process.demonitor(ref, [:flush])
            collect(alive, peak, started + 1)
        end

      {:DOWN, _, :process, pid, _} ->
        collect(Map.delete(alive, pid), peak, started)

      {:report, to} ->
        send(to, {:report, peak, started})
        collect(alive, peak, started)
    end
  end

  describe "answers" do
    test "a call is answered with what its handler returns" do
      {_l, port} = listen()
      peer = connect(port)

      assert {:ok, {:granted, 9}} = Tether.call(peer, {:grant, "a.example"})
      assert {:ok, :refused} = Tether.call(peer, {:grant, "nope.example"})
    end

    test "call with timeout :infinity answers rather than raising" do
      {_l, port} = listen()
      client = connect(port)
      assert {:ok, {:granted, 1}} = Tether.call(client, {:grant, "a"}, :infinity)
    end

    test "a call not answered in time is a timeout, and its late answer is ignored" do
      {_l, port} = listen()
      peer = connect(port)

      assert {:error, :timeout} = Tether.call(peer, {:slow, 300}, 50)
      # Its handler has ended, stopped or answered, before the next call.
      assert_receive {:slow, handler}
      gone(handler)
      assert {:ok, :done} = Tether.call(peer, {:slow, 0})
    end

    test "answers reach only their own caller, and never more than max_calls handlers run" do
      # On one connection: see collector/0.
      count = collector()
      at = {:call_test, make_ref()}

      {:ok, listener} =
        Tether.Listener.start_link(
          transport: :memory,
          address: at,
          max_calls: 5,
          protocol: "call",
          handler: ServerHandler,
          authenticate: fn h -> {:ok, h.id, %{test: count}} end,
          heartbeat_ms: 100,
          dead_after_ms: 2_000
        )

      {:ok, c} =
        Tether.Peer.start_link(
          transport: :memory,
          address: at,
          hello: %{id: "x"},
          protocol: "call",
          heartbeat_ms: 100,
          dead_after_ms: 2_000,
          backoff_ms: {10, 50}
        )

      wait_up(c)
      stop = :atomics.new(1, [])
      test = self()

      for k <- 1..20 do
        spawn_link(fn ->
          loop = fn loop, i, wrong ->
            if :atomics.get(stop, 1) == 1 do
              send(test, {:wrong, wrong})
            else
              n = k * 1_000_000 + i

              r =
                if rem(i, 5) == 0,
                  do: Tether.call(c, :hang, 50),
                  else: Tether.call(c, {:slow, Enum.random(0..20), n}, 100)

              wrong =
                case r do
                  {:ok, {:slow, ^n}} -> wrong
                  {:ok, other} -> [{n, other} | wrong]
                  {:error, _} -> wrong
                end

              loop.(loop, i + 1, wrong)
            end
          end

          loop.(loop, 0, [])
        end)
      end

      # Cut the connection every 15 ms: kill the server peer, or its end.
      for j <- 1..100 do
        # Paces the churn: a cut every 15 ms is the scenario.
        Process.sleep(15)

        case Tether.peers(listener) do
          [{_, s}] ->
            if rem(j, 2) == 0 do
              Process.exit(s, :kill)
            else
              # The server peer's end of the in-BEAM link, to kill it: no
              # public function gives a peer's socket.
              case :sys.get_state(s, 100) do
                %{transport: %Transport{socket: e}} when is_pid(e) -> Process.exit(e, :kill)
                _ -> :ok
              end
            end

          _ ->
            :ok
        end
      end

      :atomics.put(stop, 1, 1)

      wrong =
        for _ <- 1..20, reduce: [] do
          acc -> receive do: ({:wrong, w} -> w ++ acc)
        end

      # Every handler the last calls started has said so, and ended at its
      # caller's deadline.
      assert eventually(fn -> running(listener) in [0, :none] end)
      send(count, {:report, self()})
      assert_receive {:report, peak, started}
      # A client's backoff resets only after a connection has stayed up a
      # heartbeat, so under this churn (a kill every 15 ms) it spends more
      # time waiting, and fewer calls get through.
      assert started > 0, "no hang handler started; the churn exercised nothing"
      assert wrong == [], "answers to other calls: #{inspect(Enum.take(wrong, 3))}"
      assert peak <= 5, "#{peak} handlers ran at once on one connection for max_calls: 5"

      Tether.stop(c)
      Tether.stop(listener)
    end
  end

  describe "a caller can tell it never left from it may have run" do
    # A call to a server that has stopped reading finds the send queue
    # full and is told {:error, :busy} at once, and is never sent later.
    test "a call whose caller gave up before it was sent is never sent" do
      {port, server} = deaf_server()

      peer =
        connect(port,
          protocol: "demo",
          handler: nil,
          heartbeat_ms: 5_000,
          dead_after_ms: 20_000,
          max_send_queue_bytes: 1_048_576,
          socket: [sndbuf: 4_096]
        )

      assert_receive :handshaken, 2_000

      # Fill the send queue until a cast is turned away, then with ever
      # smaller ones, until there is no room for even a small call. How
      # much the kernel takes in of what nobody reads, and when, is the
      # machine's: once the queue is full the writer is held where it is,
      # so the room left stays put while it is filled.
      # The peer's writer process, to hold it: no public function names it.
      writer = :sys.get_state(peer).writer

      for size <- [60_000, 1_000, 0] do
        note = String.duplicate("x", size)

        assert Stream.repeatedly(fn -> Tether.cast(peer, {:note, note}) end)
               |> Stream.take(200)
               |> Enum.find(&(&1 != :ok)) == {:error, :busy}

        if size == 60_000, do: :erlang.suspend_process(writer)
      end

      assert Tether.Test.Peers.info(peer).status == :up
      assert {:error, :busy} = Tether.call(peer, {:grant, "late.example"}, 100)
      :erlang.resume_process(writer)

      send(server, :read)
      assert_receive {:frames, frames}, 30_000

      refute Enum.any?(frames, &match?({:call, _, {:grant, "late.example"}, _}, &1)),
             "the call was sent after its caller had been told :busy"

      GenServer.stop(peer)
    end

    test "a call cut off in flight is :interrupted; one never sent is :disconnected" do
      {:ok, listen} = :gen_tcp.listen(0, [:binary, packet: 4, active: false, reuseaddr: true])
      {:ok, port} = :inet.port(listen)
      test = self()

      spawn_link(fn ->
        {:ok, s} = :gen_tcp.accept(listen)
        :ok = Wire.welcome(s)
        :ok = Wire.send_term(s, Wire.ready())
        # The call arrives, and the connection goes with it unanswered.
        {:call, _ref, {:grant, "a.example"}, _left} = next_call(s)
        :gen_tcp.close(s)
        :gen_tcp.close(listen)
        send(test, :cut)
      end)

      peer =
        connect(port,
          protocol: "demo",
          handler: nil,
          backoff_ms: {2_000, 2_000},
          heartbeat_ms: 100,
          dead_after_ms: 2_000
        )

      # Sent, and then the connection ended: it may have run.
      assert {:error, :interrupted} = Tether.call(peer, {:grant, "a.example"}, 5_000)
      assert_receive :cut

      # Down when asked: it never left.
      assert {:error, :disconnected} = Tether.call(peer, {:grant, "a.example"}, 5_000)

      GenServer.stop(peer)
    end

    test "a peer that is not running is :disconnected, never an exit" do
      {_l, port} = listen()
      peer = connect(port)
      ref = Process.monitor(peer)
      GenServer.stop(peer)
      assert_receive {:DOWN, ^ref, _, _, _}

      assert {:error, :disconnected} = Tether.call(peer, :me)
      assert {:error, :disconnected} = Tether.cast(peer, {:shout, "hi"})
      assert {:error, :disconnected} = Tether.info(peer)
      peer_ref = Tether.watch(peer)
      assert_receive {:tether, ^peer_ref, :down}
    end

    # A server may say :timeout (its handler ran past its call_timeout and
    # was stopped): that says what a timeout here says, that the call may
    # have run, so it is let through; it still can't make a call look as
    # if it never left.
    test "a server can't make a call look disconnected or never sent; :timeout says it may have run" do
      {:ok, l} = :gen_tcp.listen(0, [:binary, packet: 4, active: false, reuseaddr: true])
      {:ok, port} = :inet.port(l)

      spawn_link(fn ->
        {:ok, s} = :gen_tcp.accept(l)
        :ok = Wire.welcome(s)
        :ok = Wire.send_term(s, Wire.ready())
        :ok = :inet.setopts(s, active: true)
        fake(s, [:timeout, :disconnected, :busy_here, {:invalid, :x}, :raised])
      end)

      client = connect(port, protocol: "demo", backoff_ms: {5_000, 5_000})

      results = for _ <- 1..5, do: Tether.call(client, {:grant, "a"}, 2_000)

      assert results == [
               {:error, :timeout},
               {:error, :failed},
               {:error, :failed},
               {:error, :failed},
               {:error, :raised}
             ]
    end

    test "stopped in order, a peer tells every call still waiting :interrupted, with its telemetry, and one not yet taken :disconnected" do
      telemetry([[:tether, :call, :stop]])
      {_l, port} = listen()
      c = connect(port)

      waiting = Task.async(fn -> Tether.call(c, {:slow, 60_000}, 30_000) end)
      assert_receive {:slow, _handler}, 2_000

      # Held, so the next call is still in its mailbox when it stops.
      :ok = :sys.suspend(c)
      unsent = Task.async(fn -> Tether.call(c, :quick, 30_000) end)

      # It comes as its bytes: the caller encodes it.
      quick = :erlang.term_to_binary(:quick)

      assert eventually(fn ->
               {:messages, waiting} = Process.info(c, :messages)
               Enum.any?(waiting, &match?({:"$gen_call", _, {:call, ^quick, _}}, &1))
             end)

      # Stopped as it is: a stop is taken ahead of what waits behind it.
      assert :ok = Tether.stop(c)

      assert Task.await(waiting) == {:error, :interrupted}
      assert Task.await(unsent) == {:error, :disconnected}

      assert_receive {:telemetry, [:tether, :call, :stop], _,
                      %{role: :client, message: :slow, result: :interrupted}}

      refute_received {:telemetry, [:tether, :call, :stop], _, %{message: :quick}}
    end
  end

  describe "a caller that stops waiting leaves nothing running" do
    test "a caller that dies while waiting forever is forgotten" do
      {l, port} = listen(shutdown_grace_ms: 0)
      c = connect(port)
      caller = spawn(fn -> Tether.call(c, {:slow, 60_000}, :infinity) end)
      assert_receive {:slow, _handler}, 2_000
      assert Tether.Test.Peers.info(c).pending == 1

      Process.exit(caller, :kill)

      assert eventually(fn -> Tether.Test.Peers.info(c).pending == 0 end),
             "still pending: #{inspect(Tether.Test.Peers.info(c).pending)}"

      # The connection carries on.
      assert {:ok, :done} = Tether.call(c, :quick)
      GenServer.stop(c)
      GenServer.stop(l)
    end

    test "many short-timeout calls to a slow handler leave nothing running once their callers time out, and later calls succeed" do
      {l, port} = listen()
      c = connect(port)

      results = for _ <- 1..120, do: Tether.call(c, {:slow, 60_000}, 10)
      assert Enum.uniq(results) -- [{:error, :timeout}, {:error, :busy}] == []

      # Before, all 100 slots stayed taken for the handlers' whole minute,
      # and every later call was :busy.
      assert eventually(fn -> running(l) == 0 end), "still running: #{running(l)}"
      assert {:ok, :done} = Tether.call(c, :quick)
      assert {:ok, %{pending: 0}} = Tether.info(c)
    end

    test "a caller that dies while its call waits cancels it: the handler is stopped and its slot freed" do
      {l, port} = listen()
      c = connect(port)

      caller = spawn(fn -> Tether.call(c, {:slow, 60_000}, :infinity) end)
      assert_receive {:slow, handler}, 2_000
      ref = Process.monitor(handler)
      Process.exit(caller, :kill)

      assert_receive {:DOWN, ^ref, :process, ^handler, :killed}, 2_000
      assert eventually(fn -> running(l) == 0 end)
      assert {:ok, :done} = Tether.call(c, :quick)
    end

    test "a handler past call_timeout is stopped, its caller told :timeout at once, and it is a telemetry event" do
      telemetry([[:tether, :handler, :timeout]])
      {l, port} = listen(call_handler_timeout: 200)
      c = connect(port)

      {ms, answer} = timed(fn -> Tether.call(c, {:slow, 60_000}, :infinity) end)
      assert answer == {:error, :timeout}
      assert ms < 2_000
      assert_receive {:slow, handler}
      refute Process.alive?(handler)
      assert running(l) == 0

      assert_receive {:telemetry, [:tether, :handler, :timeout], %{count: 1},
                      %{what: :call, message: :slow, role: :server}}
    end
  end

  describe "a big message comes in parts (#47)" do
    test "a call in parts is run once whole, and a call sent between its parts is answered first" do
      {_l, port} = listen()
      {s, {:ready, 1}} = Wire.handshake(port, protocol: "call", hello: %{id: "w"})
      big = :binary.copy("x", 300_000)
      :ok = Wire.send_parts(s, {:call, 0, {:size, big}, nil}, [{:call, 1, :quick, nil}])
      assert {:ok, {:reply, 1, :done}} = answer(s)
      assert {:ok, {:reply, 0, {:size, 300_000}}} = answer(s)
    end

    test "a reply of more than 64 KB comes as its length, then its parts" do
      {_l, port} = listen()
      {s, {:ready, 1}} = Wire.handshake(port, protocol: "call", hello: %{id: "w"})
      :ok = Wire.send_term(s, {:call, 0, {:give, 200_000}, nil})
      assert {:ok, {:reply, 0, n}} = answer(s)
      bytes = parts(s, n)
      assert :erlang.binary_to_term(bytes) == :binary.copy("z", 200_000)
    end

    defp parts(_s, 0), do: <<>>

    # Every ping is answered, or the rest of the parts would not come.
    defp parts(s, n) do
      case Wire.recv_term(s, 2_000) do
        {:ok, {:part, part}} when byte_size(part) <= n ->
          part <> parts(s, n - byte_size(part))

        {:ok, {:ping, 0, 0}} ->
          :ok = Wire.send_term(s, Wire.beat(:pong))
          parts(s, n)
      end
    end
  end

  describe "a call carries its deadline" do
    test "a call carries what is left of its caller's time, and its handler is stopped when that runs out" do
      {l, port} = listen()
      {s, {:ready, 1}} = Wire.handshake(port, protocol: "call", hello: %{id: "w"})

      # By hand, so no cancel follows: the deadline alone stops it.
      :ok = Wire.send_term(s, {:call, 0, {:slow, 60_000}, 300})
      assert_receive {:slow, handler}
      ref = Process.monitor(handler)
      assert_receive {:DOWN, ^ref, :process, ^handler, reason}, 2_000
      assert reason in [:killed, :noproc]
      assert eventually(fn -> running(l) == 0 end)

      # Its caller stopped waiting at that deadline, so it is told
      # nothing: the next frame is the answer to the next call.
      :ok = Wire.send_term(s, {:call, 1, :quick, nil})
      assert {:ok, {:reply, 1, _}} = answer(s)
    end

    test "what a call says of its deadline is checked: anything but an integer of at least 0, or nil, ends the connection" do
      {_l, port} = listen()

      for left <- [-1, 1.5, "10", :infinity, [], {1}] do
        {s, {:ready, 1}} = Wire.handshake(port, protocol: "call", hello: %{id: "w"})
        :ok = Wire.send_term(s, {:call, 0, :quick, left})
        assert {:error, :closed} = answer(s), inspect(left)
      end

      # The old form, with no deadline, is no envelope either.
      {s, {:ready, 1}} = Wire.handshake(port, protocol: "call", hello: %{id: "w"})
      :ok = Wire.send_term(s, {:call, 0, :quick})
      assert {:error, :closed} = answer(s)

      {s, {:ready, 1}} = Wire.handshake(port, protocol: "call", hello: %{id: "w"})

      for {ref, left} <- [{1, nil}, {2, 2 ** 70}] do
        :ok = Wire.send_term(s, {:call, ref, :quick, left})
        assert {:ok, {:reply, ^ref, :done}} = answer(s)
      end
    end

    test "a call that arrives with nothing left of its caller's time is not run, and nothing is said of it" do
      {_l, port} = listen()
      {s, {:ready, 1}} = Wire.handshake(port, protocol: "call", hello: %{id: "w"})

      # 0 is an envelope, and its caller has stopped waiting: as at any
      # deadline that is the caller's, it is told nothing.
      :ok = Wire.send_term(s, {:call, 0, {:slow, 0}, 0})
      :ok = Wire.send_term(s, {:call, 1, :quick, nil})
      assert {:ok, {:reply, 1, :done}} = answer(s)
      refute_received {:slow, _}
    end

    test "a call asked with nothing left of its time is never sent" do
      {_l, port} = listen()
      c = connect(port)
      assert {:error, :timeout} = Tether.call(c, {:slow, 0}, 0)
      # A call sent with any time left tells the test it ran.
      assert {:ok, :done} = Tether.call(c, :quick)
      refute_received {:slow, _}
    end
  end

  describe "what a real caller never says" do
    test "a call number said again is never run again" do
      {_l, port} = listen()
      {s, {:ready, 1}} = Wire.handshake(port, protocol: "call", hello: %{id: "w"})

      :ok = Wire.send_term(s, {:call, 5, {:slow, 0}, nil})
      assert {:ok, {:reply, 5, :done}} = answer(s)
      assert_receive {:slow, _}

      for ref <- [5, 4] do
        :ok = Wire.send_term(s, {:call, ref, {:slow, 0}, nil})
        assert {:ok, {:fail, ^ref, :refused}} = answer(s)
      end

      refute_received {:slow, _}
    end

    test "a cancel for a call not running, or ended, is ignored" do
      {_l, port} = listen()
      {s, {:ready, 1}} = Wire.handshake(port, protocol: "call", hello: %{id: "w"})

      :ok = Wire.send_term(s, {:cancel, 99})
      :ok = Wire.send_term(s, {:call, 0, :quick, nil})
      assert {:ok, {:reply, 0, :done}} = answer(s)
      :ok = Wire.send_term(s, {:cancel, 0})
      :ok = Wire.send_term(s, {:call, 1, :quick, nil})
      assert {:ok, {:reply, 1, :done}} = answer(s)

      # A cancel whose number is not a number is no envelope.
      :ok = Wire.send_term(s, {:cancel, "0"})
      assert {:error, :closed} = answer(s)
    end
  end
end
