defmodule Tether.ListenerTest.ServerHandler do
  @moduledoc false
  # The listener's side of the protocol "listener".
  @behaviour Tether.Handler

  # Tells the test where it runs, then takes `ms`.
  @impl true
  def handle_call({:hang, ms}, peer) when is_integer(ms) and ms in 0..600_000 do
    if pid = peer.assigns[:test], do: send(pid, {:hanging, self()})
    # A handler busy for as long as it is asked: what a stop has to wait for.
    Process.sleep(ms)
    :done
  end

  def handle_call(:quick, _peer), do: :done
end

defmodule Tether.ListenerTest.ClientHandler do
  @moduledoc false
  @behaviour Tether.Handler

  @impl true
  def handle_cast(:poke, peer), do: if(pid = peer.assigns[:test], do: send(pid, :poked))
end

defmodule Tether.ListenerTest do
  @moduledoc """
  What a listener is and does: a supervisor of its registrar, its peers
  and its acceptor, each started again when it crashes; where it listens,
  who is connected and what each connection holds, answered while it runs
  and after it has stopped; a burst of clients all served; a kick; and a
  stop or a kill that leaves its address free to listen on again at once.
  """
  use ExUnit.Case, async: true

  import ExUnit.CaptureLog
  import Tether.Test.Helpers

  alias Tether.ListenerTest.{ServerHandler, ClientHandler}
  alias Tether.Test.{Greeter, Listening, Peers, Wire}
  alias Tether.Transport

  @moduletag :capture_log

  @fast [heartbeat_ms: 100, dead_after_ms: 2_000, backoff_ms: {10, 50}]
  @fast_listener Keyword.delete(@fast, :backoff_ms)

  # A listener of the protocol "greeting" on a port of its own, under the
  # test's supervisor; `opts` win.
  defp listen(opts \\ []) do
    test = self()

    defaults = [
      protocol: "greeting",
      handler: Greeter,
      transport: :tcp,
      anyone: true,
      port: 0,
      hello: %{site: "here"},
      authenticate: fn hello -> {:ok, hello.id, %{tier: :paid, test: test}} end
    ]

    listener =
      start_supervised!({Tether.Listener, opts ++ defaults ++ @fast_listener}, id: make_ref())

    {listener, Tether.address(listener)}
  end

  defp dial(port, id, opts \\ []) do
    defaults = [
      protocol: "greeting",
      transport: :tcp,
      anyone: true,
      host: "127.0.0.1",
      port: port,
      hello: %{id: id}
    ]

    start_supervised!({Tether.Peer, opts ++ defaults ++ @fast}, id: make_ref())
  end

  # The options of a listener of the protocol "listener", started linked
  # to the test; `opts` win.
  defp server(opts) do
    test = self()

    [
      protocol: "listener",
      handler: ServerHandler,
      transport: :tcp,
      anyone: true,
      port: 0,
      authenticate: fn h -> {:ok, h[:id] || make_ref(), %{test: test}} end
    ]
    |> Keyword.merge(@fast_listener)
    |> Keyword.merge(opts)
  end

  defp client(port, opts) do
    [
      protocol: "listener",
      handler: ClientHandler,
      transport: :tcp,
      anyone: true,
      host: "127.0.0.1",
      port: port,
      hello: %{id: "c"},
      assigns: %{test: self()}
    ]
    |> Keyword.merge(@fast)
    |> Keyword.merge(opts)
  end

  defp start_listener(opts \\ []) do
    {:ok, l} = Tether.listen(server(opts))
    {l, Tether.address(l)}
  end

  defp connect(port, opts \\ []) do
    {:ok, c} = Tether.connect(client(port, opts))
    wait_up(c)
  end

  defp hanging do
    receive do
      {:hanging, pid} -> pid
    after
      2_000 -> flunk("a handler didn't start")
    end
  end

  # A listener on the in-BEAM link, at an address of its own.
  defp memory_listen do
    start_supervised!(
      {Tether.Listener,
       transport: :memory,
       address: {:listener_test, make_ref()},
       protocol: "greeting",
       handler: Greeter,
       hello: %{site: "here"},
       authenticate: fn hello -> {:ok, hello.id, %{tier: :paid}} end},
      id: make_ref()
    )
  end

  # A client of `l` under `id`, up, and the watch that saw it come up.
  defp memory_dial(l, id) do
    c =
      start_supervised!(
        {Tether.Peer,
         transport: :memory,
         address: Tether.address(l),
         protocol: "greeting",
         hello: %{id: id},
         backoff_ms: {5, 20}},
        id: make_ref()
      )

    ref = Tether.watch(c)
    assert_receive {:tether, ^ref, :up}, 5_000
    {c, ref}
  end

  # Runs `fun` `n` times; gives how many runs returned something other
  # than :ok, and the first few of those.
  defp trials(n, fun) do
    bad = for i <- 1..n, (r = fun.(i)) != :ok, do: r
    {length(bad), Enum.take(bad, 3)}
  end

  defp attach(events) do
    test = self()
    id = make_ref()

    :telemetry.attach_many(
      id,
      events,
      fn event, measurements, meta, _ -> send(test, {:event, event, measurements, meta}) end,
      nil
    )

    on_exit(fn -> :telemetry.detach(id) end)
  end

  describe "what it is" do
    test "a listener is a Supervisor of its registry, its kept streams, its peers and its acceptor, in that order" do
      {l, _port} = start_listener()

      assert [
               {_, registrar, :worker, _},
               {_, keepers, :worker, _},
               {_, peers, :supervisor, _},
               {_, acceptor, :worker, _}
             ] = Enum.reverse(Supervisor.which_children(l))

      assert Enum.all?([registrar, keepers, peers, acceptor], &is_pid/1)
      GenServer.stop(l)
    end

    test "its child spec still holds no secret, and it starts under a supervisor" do
      secret = :crypto.strong_rand_bytes(32)
      opts = server(secret: secret)

      {:ok, sup} = Supervisor.start_link([{Tether.Listener, opts}], strategy: :one_for_one)
      [{_, l, :supervisor, _}] = Supervisor.which_children(sup)

      printed =
        inspect([:sys.get_status(sup), :sys.get_status(l), Supervisor.which_children(l)],
          limit: :infinity,
          printable_limit: :infinity
        )

      refute printed =~ secret
      refute IO.chardata_to_string(:io_lib.format(~c"~p", [:sys.get_status(l)])) =~ secret

      # The acceptor is a plain process, as ranch's are: it answers no :sys.
      for {id, child, _, _} <- Supervisor.which_children(l),
          id != Tether.Listener.Acceptor do
        refute inspect(:sys.get_status(child), limit: :infinity, printable_limit: :infinity) =~
                 secret
      end

      Supervisor.stop(sup)
    end

    test "a peer can be named {:via, Tether.Listener, {listener, id}}" do
      l = memory_listen()
      memory_dial(l, "a")
      [{"a", server}] = Listening.peers(l)

      assert GenServer.whereis({:via, Tether.Listener, {l, "a"}}) == server
      assert GenServer.whereis({:via, Tether.Listener, {l, "b"}}) == nil
      assert {:ok, %{status: :up}} = Tether.info({:via, Tether.Listener, {l, "a"}})
    end
  end

  describe "what it says while it runs" do
    test "a listener says what it is, and every connection it has what it holds" do
      {listener, port} = listen()
      a = dial(port, "a")
      b = dial(port, "b")
      assert eventually(fn -> length(Tether.peers(listener)) == 2 end)

      assert {:ok,
              %{
                address: ^port,
                link: :tcp,
                protocol: "greeting",
                peers: 2,
                handshakes: 0,
                max_peers: 1_000,
                max_peers_per_address: 1_000,
                accepted: 2,
                turned_away: 0
              }} = Tether.listener_info(listener)

      assert {:ok, {:you, "a", :paid}} = Tether.call(a, :me)
      assert :ok = Tether.cast(b, {:shout, "hi"})
      assert :ok = Tether.sync(b)

      connections = Tether.connections(listener)
      assert length(connections) == 2

      by_id =
        Map.new(connections, fn {pid, {:ok, info}} -> {info.id, Map.put(info, :pid, pid)} end)

      assert Map.keys(by_id) == ["a", "b"]

      for {_id, info} <- by_id do
        assert %{status: :up, phase: :up, role: :server, link: :tcp, connections: 1} = info
        assert info.bytes_in > 0 and info.bytes_out > 0
        assert %{casts: 1_000, bytes: _} = info.cast_window
        assert is_integer(info.up_ms)
      end

      assert Tether.whereis(listener, "a") == by_id["a"].pid

      # A heartbeat on, the client has a round trip.
      rtt = eventually(fn -> Peers.info(a).rtt_ms end)
      assert is_integer(rtt) and rtt >= 0

      # A peer too busy to answer is there, and says so; the others are not
      # held up by it.
      stuck = by_id["a"].pid
      :sys.suspend(stuck)

      try do
        {micros, connections} = :timer.tc(fn -> Tether.connections(listener, 200) end)
        assert {stuck, {:error, :timeout}} in connections
        assert [{_, {:ok, %{id: "b"}}}] = Enum.reject(connections, &(elem(&1, 0) == stuck))
        assert micros < 2_000_000
      after
        :sys.resume(stuck)
      end
    end

    test "the pid and the name callers hold keep working for port, peers, whereis and broadcast" do
      name = :"listener_test_#{System.unique_integer([:positive])}"
      {:ok, l} = Tether.listen(server(name: name))
      port = Tether.address(name)
      assert port == Tether.address(l)
      c = connect(port)

      assert [{"c", s}] = Listening.peers(name)
      assert Tether.peers(l) == [{"c", s}]
      assert Tether.whereis(name, "c") == s
      assert Tether.whereis(l, "nobody") == nil
      assert {:ok, 1} = Tether.broadcast(name, :poke)
      assert_receive :poked, 1_000
      GenServer.stop(c)
      GenServer.stop(name)
      refute Process.alive?(l)
    end

    test "peers, whereis and address answer while the registrar is too busy to" do
      l = memory_listen()
      at = Tether.address(l)
      memory_dial(l, "a")
      [{"a", server}] = Listening.peers(l)

      registrar = Listening.registrar(l)
      :ok = :sys.suspend(registrar)

      assert Tether.address(l) == at
      assert Tether.peers(l) == [{"a", server}]
      assert Tether.whereis(l, "a") == server
      assert Tether.whereis(l, "b") == nil

      :ok = :sys.resume(registrar)
    end

    test "a name with only an IPv6 address, and a listener bound to one address" do
      {_, port} =
        listen(
          protocol: "demo",
          handler: Tether.Test.ServerHandler,
          ip: {0, 0, 0, 0, 0, 0, 0, 1}
        )

      peer = wait_up(dial(port, "v6", protocol: "demo", host: "::1"))
      assert {:ok, {:granted, 1}} = Tether.call(peer, {:grant, "a"})
      assert {:ok, {0, 0, 0, 0, 0, 0, 0, 1}} = Tether.Transport.Options.resolve("::1")
    end
  end

  describe "a burst" do
    test "a hundred clients at once are all served" do
      {listener, port} = listen()
      test = self()

      results =
        1..100
        |> Task.async_stream(
          fn i ->
            {s, ready} =
              Wire.handshake(port, protocol: "greeting", hello: %{id: "c#{i}"})

            # Keep it open once this task is done.
            :ok = :gen_tcp.controlling_process(s, test)
            {s, ready}
          end,
          max_concurrency: 100,
          timeout: 10_000
        )
        |> Enum.map(fn {:ok, result} -> result end)

      assert Enum.all?(results, fn {_s, answer} -> answer == {:ready, 1} end)
      # Each is the listener's once its :here is read.
      assert length(Listening.peers(listener, 100)) == 100
      Enum.each(results, fn {s, _} -> :gen_tcp.close(s) end)
    end
  end

  describe "a kick" do
    test "a kick closes one connection, and its client comes back" do
      attach([[:tether, :connection, :down]])
      {listener, port} = listen()
      client = dial(port, "a")
      assert eventually(fn -> Tether.whereis(listener, "a") end)
      ref = Tether.watch(client)
      assert_receive {:tether, ^ref, :up}
      server = Tether.whereis(listener, "a")

      assert :ok = Tether.kick({:via, Tether.Listener, {listener, "a"}})

      assert_receive {:event, [:tether, :connection, :down], %{duration: d},
                      %{role: :server, reason: :kicked}}

      assert d > 0
      assert_receive {:tether, ^ref, :down}
      assert_receive {:tether, ^ref, :up}, 5_000
      assert %{connections: 2, last_down: :closed} = Peers.info(client)
      assert eventually(fn -> Tether.whereis(listener, "a") not in [nil, server] end)

      # A client kicked dials again by itself.
      assert :ok = Tether.kick(client)
      assert_receive {:tether, ^ref, :down}
      assert_receive {:tether, ^ref, :up}, 5_000
      assert %{connections: 3, last_down: :kicked} = Peers.info(client)

      assert Tether.kick(:nobody) == {:error, :disconnected}
    end
  end

  describe "a part of it that crashes" do
    test "a crashed acceptor is started again, and the listener goes on" do
      l = memory_listen()
      memory_dial(l, "a")
      acceptor = Listening.acceptor(l)
      ref = Process.monitor(acceptor)
      Process.exit(acceptor, :kill)
      assert_receive {:DOWN, ^ref, :process, _, :killed}

      memory_dial(l, "b")
      assert Process.alive?(l)
      assert Listening.acceptor(l) not in [nil, acceptor]
      assert [{"a", _}, {"b", _}] = Enum.sort(Listening.peers(l, 2))
    end

    test "a crashed peers' supervisor is started again, and its peers forgotten" do
      l = memory_listen()
      {_c, ref} = memory_dial(l, "a")
      [{"a", server}] = Listening.peers(l)
      peers = Listening.peer_sup(l)

      Process.exit(peers, :kill)
      assert_receive {:tether, ^ref, :down}, 5_000

      # The client dials again, and is taken by the new one.
      assert_receive {:tether, ^ref, :up}, 5_000
      assert eventually(fn -> match?([{"a", p}] when p != server, Tether.peers(l)) end, 5_000)
      assert Listening.peer_sup(l) not in [nil, peers]
      assert Process.alive?(l)
    end
  end

  describe "stopping" do
    test "stopping it returns only once its peers and their handlers are gone" do
      {l, port} = start_listener(shutdown_grace_ms: 300)
      c = connect(port)
      caller = Task.async(fn -> Tether.call(c, {:hang, 60_000}, :infinity) end)
      handler = hanging()
      [{_, s}] = Listening.peers(l)

      :ok = Supervisor.stop(l)

      refute Process.alive?(s), "the server peer outlived its listener's stop"
      refute Process.alive?(handler), "a handler outlived its listener's stop"
      assert {:error, :interrupted} = Task.await(caller)
      GenServer.stop(c)
    end

    test "a listener whose listening socket is gone stops as :shutdown" do
      Process.flag(:trap_exit, true)

      memory =
        (fn ->
           {:ok, l} =
             Tether.Listener.start_link(
               server(transport: :memory, address: {:listener_test, make_ref()})
             )

           %Transport{socket: {listen_pid, _}} = Listening.socket(l)
           Process.exit(listen_pid, :kill)

           receive do
             {:EXIT, ^l, reason} -> reason
           after
             2_000 -> :no_exit
           end
         end).()

      path = Path.join(private_dir(), "gone.sock")

      local =
        (fn ->
           {:ok, l} = Tether.Listener.start_link(server(transport: :local, path: path))
           %Transport{socket: socket} = Listening.socket(l)
           :gen_tcp.close(socket)

           receive do
             {:EXIT, ^l, reason} -> reason
           after
             2_000 -> :no_exit
           end
         end).()

      bad =
        for {kind, reason} <- [memory: memory, local: local],
            reason != :shutdown,
            do: {kind, reason}

      file_left = File.exists?(path)

      assert bad == [] and not file_left,
             "stopped with #{inspect(bad, limit: 4)}; :local socket file left: #{file_left}"
    end

    test "a listener says where it listens until it stops, even once its socket has gone" do
      Process.flag(:trap_exit, true)
      {:ok, listener} = Tether.listen(protocol: "demo", transport: :tcp, anyone: true, port: 0)
      port = Tether.address(listener)
      assert is_integer(port)

      # Where it listens is read from Tether.Listeners, not asked of
      # the socket: closed under it, the listener still says where until
      # its acceptor notices and it stops.
      acceptor = Listening.acceptor(listener)
      :erlang.suspend_process(acceptor)
      Tether.Transport.close(Listening.socket(listener))
      assert Tether.address(listener) == port

      log =
        capture_log(fn ->
          :erlang.resume_process(acceptor)
          assert_receive {:EXIT, ^listener, :shutdown}, 5_000
        end)

      assert log =~ "listening socket closed"
      assert Tether.address(listener) == nil
    end

    test "a listener that stops mid-handshakes leaves no peer, and no peer crashes" do
      Process.flag(:trap_exit, true)

      {bad, examples} =
        trials(15, fn i ->
          at = {:listener_test, make_ref()}
          {:ok, l} = Listening.start(server(transport: :memory, address: at))
          sup = Listening.peer_sup(l)

          clients =
            for j <- 1..80 do
              {:ok, c} =
                GenServer.start(
                  Tether.Peer,
                  client(nil, transport: :memory, address: at, hello: %{id: "c#{j}"})
                  |> Keyword.drop([:host, :port])
                )

              c
            end

          # 0, 1 or 2 ms: the stop lands at a different point of the
          # clients' handshakes from one run to the next.
          Process.sleep(rem(i, 3))

          peers =
            for {_, p, _, _} <- DynamicSupervisor.which_children(sup),
                is_pid(p),
                do: {p, Process.monitor(p)}

          GenServer.stop(l, :shutdown)

          # How each peer ended, or :alive if it hadn't within a second.
          deadline = System.monotonic_time(:millisecond) + 1_000

          ends =
            for {_, m} <- peers do
              left = max(deadline - System.monotonic_time(:millisecond), 0)

              receive do
                {:DOWN, ^m, _, _, r} -> r
              after
                left -> :alive
              end
            end

          left = Enum.count(ends, &(&1 == :alive))
          sup_alive = Process.alive?(sup)
          crashed = for r <- ends, r not in [:normal, :shutdown, :alive], do: r

          for c <- clients, do: GenServer.stop(c)

          if left == 0 and not sup_alive and crashed == [],
            do: :ok,
            else: %{peers_left: left, supervisor_alive: sup_alive, crashed: length(crashed)}
        end)

      assert bad == 0, "#{bad}/15 runs: #{inspect(examples)}"
    end

    test "once a listener has stopped, it says it is not running" do
      l = memory_listen()
      memory_dial(l, "a")
      [{"a", _}] = Listening.peers(l)
      :ok = Tether.stop(l)

      assert Tether.address(l) == nil
      assert Tether.peers(l) == []
      assert Tether.whereis(l, "a") == nil
      assert Tether.broadcast(l, :anything) == {:error, :disconnected}
    end

    test "peers, whereis, port and broadcast answer, and stop/1 stops either" do
      {l, port} = start_listener()
      c = connect(port)
      assert :ok = Tether.stop(c)
      refute Process.alive?(c)
      assert :ok = Tether.stop(c)

      assert :ok = Tether.stop(l)
      refute Process.alive?(l)

      assert Tether.peers(l) == []
      assert Tether.whereis(l, :anyone) == nil
      assert Tether.address(l) == nil
      assert Tether.broadcast(l, :ping) == {:error, :disconnected}
      assert :ok = Tether.stop(l)
    end

    test "nothing to say of a listener that is not running" do
      assert Tether.connections(:no_listener) == []
      assert Tether.listener_info(:no_listener) == {:error, :disconnected}
    end
  end

  describe "started again at its address" do
    @tag timeout: 120_000
    test "killed or stopped and started again at once, a thousand times over" do
      Process.flag(:trap_exit, true)
      at = {:listener_restart, make_ref()}

      listen = fn ->
        Tether.listen(
          transport: :memory,
          address: at,
          anyone: true,
          protocol: "whole",
          authenticate: fn hello -> {:ok, hello.id, %{}} end
        )
      end

      {:ok, first} = listen.()

      # A client that keeps dialing, so the old listener has dials queued.
      {:ok, client} =
        Tether.connect(
          transport: :memory,
          address: at,
          anyone: true,
          protocol: "whole",
          hello: %{id: "a"},
          backoff_ms: {5, 20}
        )

      last =
        Enum.reduce(1..1_000, first, fn i, listener ->
          if rem(i, 3) == 0 do
            :ok = Tether.stop(listener)
          else
            ref = Process.monitor(listener)
            Process.exit(listener, :kill)
            assert_receive {:DOWN, ^ref, :process, _, _}, 30_000
          end

          assert {:ok, next} = listen.(), "at restart #{i}"
          next
        end)

      Tether.stop(client)
      Tether.stop(last)
    end

    test "an address a live listener holds is still refused at once" do
      Process.flag(:trap_exit, true)
      at = {:listener_restart, make_ref()}
      opts = [transport: :memory, address: at, anyone: true, protocol: "whole"]
      {:ok, listener} = Tether.listen(opts)

      {took, result} = :timer.tc(fn -> Tether.listen(opts) end)
      assert {:error, _} = result
      assert took < 1_000_000
      Tether.stop(listener)
    end
  end
end
