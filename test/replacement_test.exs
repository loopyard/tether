defmodule Tether.ReplacementTest.ServerHandler do
  @moduledoc false
  # The listener's side of the protocol "replacement".
  @behaviour Tether.Handler

  # Never answers; tells the test where it runs.
  @impl true
  def handle_call(:hang, peer) do
    if pid = peer.assigns[:test], do: send(pid, {:hanging, self()})
    Process.sleep(:infinity)
  end

  def handle_call(:quick, _peer), do: :done
  def handle_call({:echo, n}, _peer) when is_integer(n), do: {:echo, n}

  def handle_call({:grant, host}, _peer) when is_binary(host) and byte_size(host) <= 64,
    do: {:granted, byte_size(host)}

  # A cast that takes a while: tells the test which process handled it.
  @impl true
  def handle_cast({:tick, n}, peer) when is_integer(n) do
    send(peer.assigns.test, {:tick, n, self()})
    # The handler's slow work.
    Process.sleep(100)
  end
end

defmodule Tether.ReplacementTest.ClientHandler do
  @moduledoc false
  @behaviour Tether.Handler

  @impl true
  def handle_cast({:blob, data}, _peer) when is_binary(data), do: :ok
end

defmodule Tether.ReplacementTest do
  @moduledoc """
  The newest connection under an id wins. The one it replaces is told
  `:replaced`, its handlers and queued casts stop with it, and it stands
  by: it dials again as the same run, turned away while the id is held.
  The listener remembers the runs it replaced, so a client that was
  frozen through its replacement can't come back and evict the newer one;
  a client that only reconnected over its own stale connection, or was
  restarted as a new run, still gets back in. Only the real server, under
  its proof, can tell a client it was replaced.
  """
  use ExUnit.Case, async: true
  use ExUnitProperties

  import Tether.Test.Helpers

  alias Tether.ReplacementTest.{ServerHandler, ClientHandler}
  alias Tether.Test.{Listening, Peers, Wire}

  @moduletag :capture_log

  @protocol "replacement"
  @secret "replacement-secret-0123456789-abcdefghijklmnop"
  @fast [heartbeat_ms: 100, dead_after_ms: 2_000, backoff_ms: {10, 50}]
  @fast_listener Keyword.delete(@fast, :backoff_ms)

  defp address, do: {:replacement, make_ref()}

  # Listener options; `extra` first, so it wins over the defaults. Its
  # handlers find this test through assigns.
  defp server(extra) do
    test = self()

    extra ++
      [
        protocol: @protocol,
        handler: ServerHandler,
        secret: @secret,
        authenticate: fn hello -> {:ok, hello.id, %{test: test}} end
      ] ++ @fast_listener
  end

  defp client(extra),
    do:
      extra ++
        [protocol: @protocol, handler: ClientHandler, hello: %{id: "c"}, secret: @secret] ++
        @fast

  # Over TCP, from anyone: a listener, and a client of it.
  defp tcp_server(opts) do
    server([transport: :tcp, anyone: true, port: 0] ++ opts)
    |> Keyword.delete(:secret)
  end

  defp tcp_client(port, opts) do
    client([transport: :tcp, anyone: true, host: "127.0.0.1", port: port] ++ opts)
    |> Keyword.delete(:secret)
  end

  defp tcp_connect(port, opts) do
    {:ok, c} = Tether.connect(tcp_client(port, opts))
    assert eventually(fn -> up?(c) end), "never came up"
    c
  end

  defp hanging(n) do
    for _ <- 1..n do
      receive do
        {:hanging, pid} -> pid
      after
        1_000 -> flunk("a handler didn't start")
      end
    end
  end

  # A's server peer stuck in a send: A stops reading (suspended) and the
  # server casts more than its end will hold, so a :replaced frame never
  # reaches A. A is "frozen": a GC pause, a suspended VM, a laptop lid.
  defp stall(client, server_peer) do
    :erlang.suspend_process(client)
    big = :binary.copy("x", 500_000)

    spawn(fn ->
      for _ <- 1..6 do
        try do
          Tether.cast(server_peer, {:blob, big})
        catch
          _, _ -> :ok
        end
      end
    end)

    assert eventually(fn -> Peers.info(server_peer).send_queue > 0 end)
  end

  defp find_child_id(pid) do
    {:ok, sup} = ExUnit.fetch_test_supervisor()
    {id, _, _, _} = Enum.find(Supervisor.which_children(sup), &(elem(&1, 1) == pid))
    id
  end

  # Forwards telemetry `events` of the protocol `protocol` to this test.
  defp forward(event, protocol, keep) do
    test = self()
    handler = make_ref()

    :telemetry.attach(
      handler,
      event,
      fn _, _, meta, _ -> if meta.name == protocol and keep.(meta), do: send(test, meta) end,
      nil
    )

    on_exit(fn -> :telemetry.detach(handler) end)
  end

  defp unique_protocol, do: "replacement-#{System.unique_integer([:positive])}"

  # Between a client and the real server, passing the whole handshake
  # through, and then writing :replaced to the client.
  defp inject(listen, real, test, n) do
    {:ok, c} = :gen_tcp.accept(listen)
    {:ok, s} = :gen_tcp.connect(~c"127.0.0.1", real, [:binary, packet: 4, active: false])

    with {:ok, hello} <- :gen_tcp.recv(c, 0, 2_000),
         :ok <- :gen_tcp.send(s, hello),
         {:ok, welcome} <- :gen_tcp.recv(s, 0, 2_000),
         :ok <- :gen_tcp.send(c, welcome),
         {:ok, proof} <- :gen_tcp.recv(c, 0, 2_000),
         :ok <- :gen_tcp.send(s, proof),
         {:ok, ready} <- :gen_tcp.recv(s, 0, 2_000),
         :ok <- :gen_tcp.send(c, ready) do
      frame = if rem(n, 2) == 1, do: :replaced, else: {:replaced, :crypto.strong_rand_bytes(32)}
      :gen_tcp.send(c, Tether.Codec.frame(frame))
      send(test, {:injected, n})
    end

    # A moment for the client to read the injected frame before the close.
    Process.sleep(50)
    :gen_tcp.close(c)
    :gen_tcp.close(s)
    inject(listen, real, test, n + 1)
  end

  # Between a client and the real server: the hello and the welcome go
  # through untouched, and then the client is told it was replaced.
  defp meddle(listen, real, test, n) do
    {:ok, c} = :gen_tcp.accept(listen)
    {:ok, s} = :gen_tcp.connect(~c"127.0.0.1", real, [:binary, packet: 4, active: false])

    with {:ok, hello} <- :gen_tcp.recv(c, 0, 2_000),
         :ok <- :gen_tcp.send(s, hello),
         {:ok, welcome} <- :gen_tcp.recv(s, 0, 2_000),
         :ok <- :gen_tcp.send(c, welcome),
         {:ok, _proof} <- :gen_tcp.recv(c, 0, 2_000) do
      for frame <- [{:refused, :replaced}, {:refused, :replaced, :crypto.strong_rand_bytes(32)}],
          rem(n, 2) == rem(if(tuple_size(frame) == 2, do: 1, else: 0), 2),
          do: :gen_tcp.send(c, Tether.Codec.frame(frame))

      send(test, {:meddled, n})
    end

    :gen_tcp.close(c)
    :gen_tcp.close(s)
    meddle(listen, real, test, n + 1)
  end

  describe "the newest connection wins" do
    test "the newest connection under an id replaces the older" do
      {:ok, listener} = Tether.listen(tcp_server([]))
      port = Tether.address(listener)

      first = tcp_connect(port, hello: %{id: "node-1"})
      first_ref = Tether.watch(first)
      second = tcp_connect(port, hello: %{id: "node-1"})

      # The first is told, and stays out: no swapping back and forth.
      assert_receive {:tether, ^first_ref, :replaced}, 1_000
      # Time for a swap back, were there one.
      Process.sleep(300)
      assert Peers.info(first).status == :replaced
      assert Peers.info(second).status == :up
      assert {:error, :disconnected} = Tether.call(first, {:grant, "a"})
      assert {:ok, {:granted, 1}} = Tether.call(second, {:grant, "a"})
      assert Listening.whereis(listener, "node-1") |> is_pid()
    end

    property "clients under one id dialing at once: exactly one stays up, the rest :replaced" do
      check all(n <- integer(2..6), max_runs: 20) do
        at = address()

        listener =
          start_supervised!({Tether.Listener, server(transport: :memory, address: at)},
            id: make_ref()
          )

        clients =
          for _ <- 1..n do
            start_supervised!(
              {Tether.Peer, client(transport: :memory, address: at, hello: %{id: "same"})},
              id: make_ref()
            )
          end

        # Settled when one is up and the rest have been told: a client
        # overtaken while arriving dials again first, so it takes a moment.
        settled = fn ->
          statuses = Enum.map(clients, &Peers.info(&1).status)
          Enum.count(statuses, &(&1 == :replaced)) == n - 1 and :up in statuses
        end

        eventually(settled, 10_000)
        statuses = Enum.map(clients, &Peers.info(&1).status)
        up = Enum.count(statuses, &(&1 == :up))
        assert up == 1, "#{up} up of #{n}: #{inspect(statuses)}"
        assert Enum.count(statuses, &(&1 == :replaced)) == n - 1

        assert [{"same", server}] = Listening.peers(listener)
        assert Peers.info(server).status == :up

        # The survivor's calls reach the registered server.
        [survivor] = for {c, :up} <- Enum.zip(clients, statuses), do: c
        assert {:ok, {:echo, 7}} = Tether.call(survivor, {:echo, 7})
        # The registry's table of registered pids: no public function
        # counts it apart from the peers still lingering. A replaced peer
        # stays in it until it has gone, a moment after it was told.
        assert eventually(fn -> map_size(Listening.rules(listener).registry.pids) == 1 end)

        for c <- clients, do: stop_supervised(find_child_id(c))
        stop_supervised(find_child_id(listener))
      end
    end

    test "over and over, a client replaced under its id is told so, never just dropped" do
      {:ok, l} =
        Tether.listen(tcp_server(heartbeat_ms: 200, dead_after_ms: 5_000))

      port = Tether.address(l)

      for i <- 1..30 do
        id = "x#{i}"
        old = tcp_connect(port, hello: %{id: id}, backoff_ms: {10, 30})
        old_ref = Tether.watch(old)
        assert_receive {:tether, ^old_ref, :up}
        new = tcp_connect(port, hello: %{id: id}, backoff_ms: {10, 30})
        assert_receive {:tether, ^old_ref, status}, 2_000
        assert status == :replaced, "round #{i}: the old client heard #{inspect(status)}"
        GenServer.stop(old)
        GenServer.stop(new)
      end

      GenServer.stop(l)
    end

    test "a replaced server peer goes down as :replaced, never as its reaped inbox" do
      at = address()
      protocol = unique_protocol()
      forward([:tether, :connection, :down], protocol, &(&1.role == :server))

      # Heartbeats that a loaded machine can't miss: a client that thought
      # its server dead would dial again, and its own new connection would
      # replace one more server peer than the 39 counted here (#80).
      slow = [dead_after_ms: 60_000]

      {:ok, listener} =
        Tether.Listener.start_link(
          server([transport: :memory, address: at, protocol: protocol] ++ slow)
        )

      # One client at a time, each once the one before it holds the id: a
      # server peer that registered late would otherwise replace a newer
      # one, and the last client would not be the one up.
      peers =
        for n <- 1..40 do
          # A client replaced waits before it dials again (only to be
          # turned away while the newest holds the id): long enough here
          # that none does during the test.
          {:ok, c} =
            Tether.Peer.start_link(
              client(
                [
                  transport: :memory,
                  address: at,
                  protocol: protocol,
                  backoff_ms: {60_000, 60_000}
                ] ++ slow
              )
            )

          assert eventually(fn -> up?(c) end)

          if n == 1 do
            assert Listening.whereis(listener, "c")
          else
            # Its server peer took the id: the one before it went down.
            assert_receive %{reason: reason}, 5_000
            assert reason == :replaced, "down reason: #{inspect(reason)}"
          end

          c
        end

      refute_receive %{reason: _}, 100

      assert [{"c", _}] = Listening.peers(listener)
      assert up?(List.last(peers))
    end
  end

  describe "the replaced connection's work stops with it" do
    test ":replaced takes the replaced connection's handlers, never its replacement's" do
      at = address()

      {:ok, listener} =
        Tether.Listener.start_link(server(transport: :memory, address: at, max_calls: 5))

      {:ok, a} =
        Tether.Peer.start_link(client(transport: :memory, address: at, hello: %{id: "x"}))

      assert eventually(fn -> up?(a) end)
      for _ <- 1..5, do: spawn(fn -> Tether.call(a, :hang, 30_000) end)
      first = hanging(5)

      {:ok, b} =
        Tether.Peer.start_link(client(transport: :memory, address: at, hello: %{id: "x"}))

      assert eventually(fn -> up?(b) end)
      assert eventually(fn -> Enum.all?(first, &(not Process.alive?(&1))) end)

      for _ <- 1..5, do: spawn(fn -> Tether.call(b, :hang, 30_000) end)
      second = hanging(5)

      # A third connection under another id, and A's late DOWNs: nothing
      # touches B's handlers.
      {:ok, other} =
        Tether.Peer.start_link(client(transport: :memory, address: at, hello: %{id: "y"}))

      assert eventually(fn -> up?(other) end)
      # Time for A's late DOWNs to arrive and be (wrongly) acted on.
      Process.sleep(200)
      assert Enum.all?(second, &Process.alive?/1)
      assert up?(b)
      assert [_, _] = Listening.peers(listener, 2)
    end

    test "a replaced connection blocked in a send: its handlers don't run on beside its replacement's" do
      at = address()

      {:ok, listener} =
        Tether.Listener.start_link(
          server(transport: :memory, address: at, max_calls: 5, dead_after_ms: 3_000)
        )

      {:ok, a} =
        Tether.Peer.start_link(
          client(transport: :memory, address: at, hello: %{id: "x"}, dead_after_ms: 3_000)
        )

      assert eventually(fn -> up?(a) end)
      for _ <- 1..5, do: spawn(fn -> Tether.call(a, :hang, 60_000) end)
      first = hanging(5)
      [{_, server_a}] = Listening.peers(listener)

      # A stops reading; the server application keeps casting to it.
      stall(a, server_a)

      {:ok, b} =
        Tether.Peer.start_link(
          client(transport: :memory, address: at, hello: %{id: "x"}, dead_after_ms: 3_000)
        )

      assert eventually(fn -> up?(b) end)
      for _ <- 1..5, do: spawn(fn -> Tether.call(b, :hang, 60_000) end)
      second = hanging(5)
      # The most the replaced connection's handlers may run on beside B's.
      Process.sleep(300)

      alive = Enum.count(first ++ second, &Process.alive?/1)
      old_alive = Process.alive?(server_a)
      :erlang.resume_process(a)

      assert alive <= 5,
             "#{alive} handlers run at once for client \"x\", max_calls: 5 " <>
               "(the replaced connection's peer alive: #{old_alive})"
    end

    # The inbox runs a connection's casts one at a time. A connection
    # replaced while its server peer was stuck in a send used to keep its
    # inbox, which went on handling the queued casts beside the new
    # connection's.
    test "its queued casts stop being handled once it's replaced" do
      at = address()

      {:ok, listener} =
        Tether.Listener.start_link(server(transport: :memory, address: at, dead_after_ms: 10_000))

      {:ok, a} =
        Tether.Peer.start_link(
          client(transport: :memory, address: at, hello: %{id: "x"}, dead_after_ms: 10_000)
        )

      assert eventually(fn -> up?(a) end)
      [{_, server_a}] = Listening.peers(listener)
      # The server peer's inbox, the process that runs its casts: no
      # public function names it, and the test tells its casts by it.
      old_inbox = :sys.get_state(server_a).inbox

      # Six seconds of casts queued on A's connection.
      for n <- 1..60, do: :ok = Tether.cast(a, {:tick, n})
      assert_receive {:tick, 1, ^old_inbox}, 1_000

      stall(a, server_a)

      {:ok, b} =
        Tether.Peer.start_link(
          client(transport: :memory, address: at, hello: %{id: "x"}, dead_after_ms: 10_000)
        )

      assert eventually(fn -> up?(b) end)
      assert eventually(fn -> Tether.whereis(listener, "x") not in [nil, server_a] end)

      flush = fn flush, n ->
        receive(do: ({:tick, _, ^old_inbox} -> flush.(flush, n + 1)), after: (0 -> n))
      end

      flush.(flush, 0)

      # B is up, A replaced: nothing more of A's should run in this second.
      Process.sleep(1_000)
      late = flush.(flush, 0)
      inbox_alive = Process.alive?(old_inbox)
      :erlang.resume_process(a)

      assert late == 0,
             "#{late} of the replaced connection's casts were handled in the second after " <>
               "its replacement came up (its inbox alive: #{inbox_alive})"
    end
  end

  describe "a frozen client doesn't come back" do
    # A is replaced by B while A's server peer is stuck in a send to A, so
    # A never gets the :replaced frame. A thaws, redials, and is refused
    # :replaced: the listener remembers A's run as replaced.
    test "a frozen client, once replaced, doesn't come back and evict its replacement" do
      at = address()

      {:ok, listener} =
        Tether.Listener.start_link(server(transport: :memory, address: at, dead_after_ms: 1_500))

      {:ok, a} =
        Tether.Peer.start_link(
          client(transport: :memory, address: at, hello: %{id: "x"}, dead_after_ms: 1_500)
        )

      assert eventually(fn -> up?(a) end)
      [{_, server_a}] = Listening.peers(listener)
      stall(a, server_a)

      {:ok, b} =
        Tether.Peer.start_link(client(transport: :memory, address: at, hello: %{id: "x"}))

      assert eventually(fn -> up?(b) end)
      [{_, server_b}] = Listening.peers(listener)
      b_ref = Tether.watch(b)
      assert_receive {:tether, ^b_ref, :up}

      # A wakes after its server peer's send has timed out.
      gone(server_a)
      :erlang.resume_process(a)
      # Time for A to redial and (wrongly) evict B.
      Process.sleep(1_500)

      b_status = Peers.info(b).status
      a_status = Peers.info(a).status

      assert b_status == :up and Tether.whereis(listener, "x") == server_b,
             "the replacement is #{inspect(b_status)}; the replaced client is #{inspect(a_status)}"
    end

    # The listener used to forget a replaced run the moment the id's
    # connection went, so one blip of the replacement let the frozen run
    # back in.
    test "a frozen client doesn't evict its replacement after the replacement reconnects once" do
      at = address()
      x = [transport: :memory, address: at, hello: %{id: "x"}, dead_after_ms: 1_500]

      {:ok, listener} =
        Tether.Listener.start_link(server(transport: :memory, address: at, dead_after_ms: 1_500))

      {:ok, a} = Tether.Peer.start_link(client(x))
      assert eventually(fn -> up?(a) end)
      [{"x", server_a}] = Listening.peers(listener)
      stall(a, server_a)

      {:ok, b} = Tether.Peer.start_link(client(x))

      assert eventually(fn ->
               up?(b) and Tether.whereis(listener, "x") not in [nil, server_a]
             end)

      server_b = Listening.whereis(listener, "x")

      # B's blip: its server peer goes, and B is back at once.
      Process.exit(server_b, :kill)

      assert eventually(fn ->
               up?(b) and Tether.whereis(listener, "x") not in [nil, server_a, server_b]
             end)

      server_b2 = Listening.whereis(listener, "x")

      # A thaws after its server peer's send has timed out.
      gone(server_a)
      :erlang.resume_process(a)
      # Time for A to redial and (wrongly) evict B.
      Process.sleep(1_500)

      assert up?(b) and Tether.whereis(listener, "x") == server_b2,
             "the replacement is #{inspect(Peers.info(b).status)}; " <>
               "the frozen client is #{inspect(Peers.info(a).status)}"
    end

    # The listener used to remember only the last run replaced under an
    # id, so a run replaced twice over could come back.
    test "a frozen client doesn't come back after two replacements" do
      at = address()
      x = [transport: :memory, address: at, hello: %{id: "x"}, dead_after_ms: 1_500]

      {:ok, listener} =
        Tether.Listener.start_link(server(transport: :memory, address: at, dead_after_ms: 1_500))

      {:ok, a} = Tether.Peer.start_link(client(x))
      assert eventually(fn -> up?(a) end)
      [{"x", server_a}] = Listening.peers(listener)
      stall(a, server_a)

      {:ok, b} = Tether.Peer.start_link(client(x))
      assert eventually(fn -> up?(b) end)
      {:ok, c} = Tether.Peer.start_link(client(x))
      assert eventually(fn -> up?(c) and Peers.info(b).status == :replaced end)
      server_c = Listening.whereis(listener, "x")

      gone(server_a)
      :erlang.resume_process(a)
      # Time for A to redial and (wrongly) evict C.
      Process.sleep(1_500)

      assert up?(c) and Tether.whereis(listener, "x") == server_c,
             "the newest run is #{inspect(Peers.info(c).status)}; " <>
               "the frozen client is #{inspect(Peers.info(a).status)}"
    end
  end

  describe "a client that only reconnected gets back in" do
    # A client whose network changed under it dials again over its own
    # stale connection: the same run, the same instance. That is a
    # reconnect, not a replacement, and must not shut it out next time.
    test "a client that reconnected over its own stale connection still reconnects next time" do
      at = address()

      {:ok, listener} =
        Tether.Listener.start_link(server(transport: :memory, address: at, dead_after_ms: 1_000))

      {:ok, c} =
        Tether.Peer.start_link(client(transport: :memory, address: at, dead_after_ms: 1_000))

      assert eventually(fn -> up?(c) end)
      [{"c", stale}] = Listening.peers(listener)

      # First blip: the server end goes quiet (half-open); the client hears
      # nothing for dead_after and dials again, over its stale connection.
      :erlang.suspend_process(stale)

      assert eventually(fn ->
               match?([{"c", p}] when p != stale, Tether.peers(listener)) and up?(c)
             end)

      [{"c", second}] = Listening.peers(listener)
      :erlang.resume_process(stale)
      assert eventually(fn -> not Process.alive?(stale) end)

      # Second drop: the server peer goes (crash, restart, idle timeout).
      Process.exit(second, :kill)

      back =
        eventually(fn ->
          match?([{"c", p}] when p not in [stale, second], Tether.peers(listener)) and up?(c)
        end)

      assert back,
             "after its second drop the client is #{inspect(Peers.info(c).status)}, " <>
               "the listener holds #{inspect(Tether.peers(listener))}"
    end

    test "a client restarted by its supervisor (a new run) reconnects and wins its id back" do
      Process.flag(:trap_exit, true)
      at = address()

      {:ok, listener} =
        Tether.Listener.start_link(server(transport: :memory, address: at, dead_after_ms: 1_000))

      {:ok, sup} =
        Supervisor.start_link(
          [
            Tether.Peer.child_spec(
              client(transport: :memory, address: at, id: :a, dead_after_ms: 1_000)
            )
          ],
          strategy: :one_for_one
        )

      [{:a, a, _, _}] = Supervisor.which_children(sup)
      assert eventually(fn -> up?(a) end)

      {:ok, b} =
        Tether.Peer.start_link(client(transport: :memory, address: at, dead_after_ms: 1_000))

      assert eventually(fn -> up?(b) end)
      assert eventually(fn -> Peers.info(a).status == :replaced end)

      # A crashes and is restarted: a new run, a new instance.
      Process.exit(a, :kill)

      assert eventually(fn ->
               match?([{:a, p, _, _}] when is_pid(p) and p != a, Supervisor.which_children(sup))
             end)

      [{:a, a2, _, _}] = Supervisor.which_children(sup)
      assert eventually(fn -> up?(a2) end)
      assert eventually(fn -> Peers.info(b).status == :replaced end)
      assert eventually(fn -> [{"c", _}] = Tether.peers(listener) end)
      Supervisor.stop(sup)
    end

    test "a client that dropped cleanly (no stale connection) reconnects again and again" do
      at = address()

      {:ok, listener} =
        Tether.Listener.start_link(server(transport: :memory, address: at, dead_after_ms: 1_000))

      {:ok, c} =
        Tether.Peer.start_link(client(transport: :memory, address: at, dead_after_ms: 1_000))

      assert eventually(fn -> up?(c) end)

      for _ <- 1..5 do
        [{"c", s}] = Listening.peers(listener)
        Process.exit(s, :kill)

        assert eventually(fn ->
                 match?([{"c", p}] when p != s, Tether.peers(listener)) and up?(c)
               end)
      end

      assert {:ok, :done} = Tether.call(c, :quick)
    end
  end

  describe "what the listener remembers of replaced runs" do
    # Each time an id's connection went, a timer was set to forget its
    # replaced runs after the grace; the first to fire forgot them even if
    # the id had come back and gone again a moment before.
    test "for the whole grace after it last went, not after it first went" do
      {:ok, listener} =
        Tether.listen(protocol: @protocol, transport: :tcp, anyone: true, port: 0)

      # The listener's registrar takes peers' registrations: the test
      # registers by hand, so no public function stands in for it.
      registrar = Listening.registrar(listener)
      run = fn -> spawn(fn -> Process.sleep(:infinity) end) end

      old = run.()
      assert {:ok, _} = GenServer.call(registrar, {:register, "x", old, "run-a"})

      new = run.()
      assert {:ok, _} = GenServer.call(registrar, {:register, "x", new, "run-b"})

      assert {:error, :replaced} =
               GenServer.call(registrar, {:register, "x", run.(), "run-a"})

      # run-b drops, comes back, and drops again. The timer set when it
      # first went fires now, said here by hand so no clock is raced: it
      # is not the last going's, and forgets nothing.
      Process.exit(new, :kill)
      assert eventually(fn -> Tether.whereis(listener, "x") == nil end)
      again = run.()
      assert {:ok, _} = GenServer.call(registrar, {:register, "x", again, "run-b"})
      Process.exit(again, :kill)
      assert eventually(fn -> Tether.whereis(listener, "x") == nil end)

      # The registry's timer for the id: nothing public says it.
      %{away: %{"x" => last}} = Listening.rules(listener).registry
      send(registrar, {:forget, "x", make_ref()})

      assert {:error, :replaced} =
               GenServer.call(registrar, {:register, "x", run.(), "run-a"})

      # The last going's does.
      send(registrar, {:forget, "x", last})
      assert {:ok, _} = GenServer.call(registrar, {:register, "x", run.(), "run-a"})

      GenServer.stop(listener)
    end

    # An id's replaced runs are kept for a grace period (dead_after +
    # heartbeat) after it goes, then forgotten.
    test "retired doesn't keep an entry for ids nobody is connected under" do
      at = address()

      {:ok, listener} =
        Tether.Listener.start_link(
          server(transport: :memory, address: at, dead_after_ms: 300, heartbeat_ms: 100)
        )

      for i <- 1..50 do
        hello = %{id: "id#{i}"}

        {:ok, a} =
          Tether.Peer.start_link(
            client(transport: :memory, address: at, hello: hello, dead_after_ms: 1_000)
          )

        assert eventually(fn -> up?(a) end)

        {:ok, b} =
          Tether.Peer.start_link(
            client(transport: :memory, address: at, hello: hello, dead_after_ms: 1_000)
          )

        assert eventually(fn -> up?(b) end)
        GenServer.stop(a)
        GenServer.stop(b)
      end

      assert eventually(fn -> Tether.peers(listener) == [] end)
      # The registry's replaced runs: nothing public says them.
      assert eventually(fn -> Listening.rules(listener).registry.retired == %{} end)
      retired = Listening.rules(listener).registry.retired

      assert map_size(retired) == 0,
             "with nobody connected the listener still holds #{map_size(retired)} retired ids"
    end

    test "retired holds nothing once a replaced id's connections are all gone" do
      at = address()
      x = [transport: :memory, address: at, hello: %{id: "x"}, dead_after_ms: 1_500]

      {:ok, listener} =
        Tether.Listener.start_link(server(transport: :memory, address: at, dead_after_ms: 1_500))

      {:ok, a} = Tether.Peer.start_link(client(x))
      assert eventually(fn -> up?(a) end)
      {:ok, b} = Tether.Peer.start_link(client(x))
      assert eventually(fn -> up?(b) and Peers.info(a).status == :replaced end)
      GenServer.stop(b)
      assert eventually(fn -> Tether.peers(listener) == [] end)

      # The registry's replaced runs: nothing public says them.
      assert eventually(fn ->
               map_size(Listening.rules(listener).registry.retired) == 0
             end)
    end
  end

  describe "refused :replaced on a redial" do
    # A client that missed being told it was replaced dials again and is
    # refused :replaced. Its status turned :replaced for good, and nobody
    # heard: a watcher last heard :down.
    test "a client refused :replaced on a redial tells its watchers so" do
      at = address()

      {:ok, listener} =
        Tether.Listener.start_link(server(transport: :memory, address: at, dead_after_ms: 1_000))

      {:ok, c} =
        Tether.Peer.start_link(
          client(transport: :memory, address: at, backoff_ms: {300, 300}, dead_after_ms: 1_000)
        )

      assert eventually(fn -> up?(c) end)
      c_ref = Tether.watch(c)
      assert_receive {:tether, ^c_ref, :up}

      [{"c", s}] = Listening.peers(listener)
      Process.exit(s, :kill)
      assert_receive {:tether, ^c_ref, :down}, 2_000

      # As if this run had been replaced and missed the frame (a stuck
      # send, a lost frame): its instance is retired for its id, which a
      # newer connection holds. Planted after the kill, since an id's
      # connection going clears what was retired for it. The run's
      # instance token is the client's own secret: nothing public says it.
      instance = :sys.get_state(c).instance

      :ok = Listening.retire(listener, "c", instance)

      assert eventually(fn -> Peers.info(c).status == :replaced end)

      assert_receive {:tether, ^c_ref, :replaced},
                     500,
                     "the client was turned away as replaced and its watcher heard nothing"
    end

    test "watchers hear :replaced once, telemetry fires once, info says :replaced" do
      at = address()
      protocol = unique_protocol()
      forward([:tether, :connection, :replaced], protocol, &(&1.role == :client))
      x = [transport: :memory, address: at, hello: %{id: "x"}, protocol: protocol]

      {:ok, listener} =
        Tether.Listener.start_link(
          server(transport: :memory, address: at, protocol: protocol, dead_after_ms: 1_500)
        )

      {:ok, c} =
        Tether.Peer.start_link(client(x ++ [backoff_ms: {300, 300}, dead_after_ms: 1_500]))

      assert eventually(fn -> up?(c) end)
      c_ref = Tether.watch(c)
      assert_receive {:tether, ^c_ref, :up}
      [{"x", s}] = Listening.peers(listener)
      Process.exit(s, :kill)
      assert_receive {:tether, ^c_ref, :down}, 2_000

      # The run's instance token: nothing public says it.
      instance = :sys.get_state(c).instance

      :ok = Listening.retire(listener, "x", instance)

      assert_receive {:tether, ^c_ref, :replaced}, 2_000
      assert_receive %{reason: :replaced}, 500
      refute_receive {:tether, ^c_ref, _}, 800
      refute_receive %{reason: _}, 10
      assert Peers.info(c).status == :replaced
      # A watcher arriving later is told how it is now.
      spawn_watcher =
        Task.async(fn ->
          ref = Tether.watch(c)
          receive(do: ({:tether, ^ref, status} -> status))
        end)

      assert :replaced = Task.await(spawn_watcher)
      assert {:error, :disconnected} = Tether.call(c, :quick)
    end

    test "a client told :replaced while it dials gives that dial up, and later dials again" do
      # A server that takes the connection and says nothing.
      {:ok, listen} = :gen_tcp.listen(0, [:binary, packet: 4, active: false, reuseaddr: true])
      {:ok, port} = :inet.port(listen)

      {:ok, c} =
        Tether.connect(
          tcp_client(port, connect_timeout: 60_000, heartbeat_ms: 200, dead_after_ms: 5_000)
        )

      on_exit(fn -> Tether.stop(c) end)
      c_ref = Tether.watch(c)
      assert_receive {:tether, ^c_ref, :down}
      {:ok, s} = :gen_tcp.accept(listen, 2_000)
      {:ok, {:hello, _, _, _, _, _}} = Wire.recv_term(s, 2_000)
      # The process dialing for the client: no public function names it,
      # and the test watches it go.
      connector = :sys.get_state(c).connector
      assert is_pid(connector)
      ref = Process.monitor(connector)

      send(c, :replaced)
      assert_receive {:tether, ^c_ref, :replaced}
      assert_receive {:DOWN, ^ref, :process, ^connector, _}, 2_000
      assert {:error, :closed} = :gen_tcp.recv(s, 0, 2_000)
      assert {:ok, %{status: :replaced}} = Tether.info(c)
      # It waits, and dials again: a new connection, not the old one.
      assert {:ok, s2} = :gen_tcp.accept(listen, 5_000)
      assert {:ok, {:hello, _, _, _, _, _}} = Wire.recv_term(s2, 2_000)
    end
  end

  describe "only the real server can say replaced" do
    # Someone on the path passes the real server's welcome along, and
    # then, in place of :ready, says {:refused, :replaced}. It carried no
    # proof, and the client used to take it as final: down for good.
    test "a refusal as replaced, passed off after the real welcome, is not believed" do
      secret = :crypto.strong_rand_bytes(32)

      {:ok, listener} =
        Tether.listen(protocol: @protocol, transport: :tcp, port: 0, secret: secret)

      real = Tether.address(listener)

      {:ok, listen} = :gen_tcp.listen(0, [:binary, packet: 4, active: false, reuseaddr: true])
      {:ok, port} = :inet.port(listen)
      test = self()

      spawn_link(fn -> meddle(listen, real, test, 1) end)

      {:ok, peer} =
        Tether.connect(
          protocol: @protocol,
          transport: :tcp,
          anyone: true,
          host: "127.0.0.1",
          port: port,
          secret: secret,
          backoff_ms: {10, 20}
        )

      peer_ref = Tether.watch(peer)

      # It dials again, and again.
      assert_receive {:meddled, 1}, 5_000
      assert_receive {:meddled, 2}, 5_000
      assert_receive {:meddled, 3}, 5_000
      refute_received {:tether, ^peer_ref, :replaced}
      assert Peers.info(peer).status == :down

      GenServer.stop(peer)
      GenServer.stop(listener)
    end

    # The :replaced frame on a live connection carried no proof either.
    test "a bare :replaced written to a live connection ends it, and the client dials again" do
      secret = :crypto.strong_rand_bytes(32)

      {:ok, listener} =
        Tether.listen(protocol: @protocol, transport: :tcp, port: 0, secret: secret)

      real = Tether.address(listener)

      {:ok, listen} = :gen_tcp.listen(0, [:binary, packet: 4, active: false, reuseaddr: true])
      {:ok, port} = :inet.port(listen)
      test = self()
      spawn_link(fn -> inject(listen, real, test, 1) end)

      {:ok, peer} =
        Tether.connect(
          protocol: @protocol,
          transport: :tcp,
          anyone: true,
          host: "127.0.0.1",
          port: port,
          secret: secret,
          backoff_ms: {10, 20}
        )

      peer_ref = Tether.watch(peer)

      assert_receive {:injected, 1}, 5_000
      assert_receive {:injected, 2}, 5_000
      assert_receive {:injected, 3}, 5_000
      refute_received {:tether, ^peer_ref, :replaced}

      GenServer.stop(peer)
      GenServer.stop(listener)
    end

    test "the server's own :replaced, under its proof, still stops the one replaced" do
      secret = :crypto.strong_rand_bytes(32)

      {:ok, listener} =
        Tether.listen(
          protocol: @protocol,
          transport: :tcp,
          anyone: true,
          port: 0,
          secret: secret,
          authenticate: fn hello -> {:ok, hello.id} end
        )

      dial = fn ->
        {:ok, peer} =
          Tether.connect(
            protocol: @protocol,
            transport: :tcp,
            anyone: true,
            host: "127.0.0.1",
            port: Tether.address(listener),
            secret: secret,
            hello: %{id: "same"}
          )

        peer
      end

      first = dial.()
      assert eventually(fn -> Peers.info(first).status == :up end)
      first_ref = Tether.watch(first)
      assert_receive {:tether, ^first_ref, :up}

      second = dial.()
      assert_receive {:tether, ^first_ref, :replaced}, 5_000
      assert eventually(fn -> Peers.info(second).status == :up end)

      Enum.each([first, second], &GenServer.stop/1)
      GenServer.stop(listener)
    end

    # Anyone who can answer the client's dial (a process that grabs the
    # port while the real server restarts, say) used to stop the client
    # for good with one unauthenticated {:refused, :replaced}.
    test "a stranger answering the dial with {:refused, :replaced} doesn't stop the client for good" do
      {:ok, fake} =
        :gen_tcp.listen(0, [
          :binary,
          packet: 4,
          active: false,
          reuseaddr: true,
          ip: {127, 0, 0, 1}
        ])

      {:ok, port} = :inet.port(fake)
      test = self()

      stranger =
        spawn(fn ->
          {:ok, s} = :gen_tcp.accept(fake)
          {:ok, _hello} = :gen_tcp.recv(s, 0, 2_000)
          :ok = :gen_tcp.send(s, :erlang.term_to_binary({:refused, :replaced}))
          send(test, :refused_it)
          :gen_tcp.close(s)
        end)

      {:ok, c} =
        Tether.Peer.start_link(
          client(
            transport: :tcp,
            anyone: true,
            host: "127.0.0.1",
            port: port,
            hello: %{id: "x"},
            dead_after_ms: 1_500
          )
        )

      assert_receive :refused_it, 2_000
      assert eventually(fn -> Peers.info(c).failed_dials >= 1 end)
      Process.exit(stranger, :kill)
      :gen_tcp.close(fake)

      # The real server comes (back) on its port.
      {:ok, _listener} =
        Tether.Listener.start_link(
          server(transport: :tcp, anyone: true, port: port, dead_after_ms: 1_500)
        )

      assert eventually(fn -> up?(c) end),
             "one unauthenticated frame stopped the client for good: status " <>
               inspect(Peers.info(c).status)
    end
  end
end
