defmodule Tether.CastTest.ServerHandler do
  @moduledoc false
  # The listener's side of the protocol "cast". Each handler finds the
  # test through the assigns authenticate gave.
  @behaviour Tether.Handler

  # Takes the connection's `shout_ms`, then tells the test.
  @impl true
  def handle_cast({:shout, text}, peer) when is_binary(text) and byte_size(text) <= 16 do
    # A handler simulating slow work.
    Process.sleep(peer.assigns[:shout_ms] || 0)
    tell(peer, {:shouted, text})
  end

  def handle_cast({:note, text}, peer) when is_binary(text), do: tell(peer, {:note, text})

  # Tells the test it has a cast, then waits to be let go (`:go`).
  def handle_cast({:blob, data}, peer) when is_binary(data) do
    tell(peer, {:blob, self(), byte_size(data)})

    receive do
      :go -> :ok
    end
  end

  # Takes `ms`, so a sync has to wait for it.
  def handle_cast({:slow, ms}, _peer) when is_integer(ms) and ms in 0..5_000,
    do: Process.sleep(ms)

  # Never returns, as a handler stuck on a lock would.
  def handle_cast(:stuck, peer) do
    tell(peer, {:stuck, self()})
    Process.sleep(:infinity)
  end

  # Never returns, so the cast is never acknowledged: whatever was taken
  # is handed back when the connection ends.
  def handle_cast({:big, items}, peer) when is_list(items) do
    tell(peer, :handling)
    Process.sleep(:infinity)
  end

  defp tell(peer, message), do: if(pid = peer.assigns[:test], do: send(pid, message))
end

defmodule Tether.CastTest.Sink do
  @moduledoc false
  # Both sides' handler: tells the test which side handled which cast.
  @behaviour Tether.Handler

  @impl true
  def handle_cast({:tell, n}, peer) when is_integer(n),
    do: send(peer.assigns.test, {:told, peer.assigns.side, n})
end

defmodule Tether.CastTest do
  @moduledoc """
  A cast over a real connection: it arrives in order, and its sender knows
  which casts were handled. A sender is told `:busy` before the other side
  would have to hold more than its window, in casts or in bytes; one that
  ignores the window is closed. When a connection breaks, every cast not
  acknowledged is handed back to its sender, and none is sent again.
  """
  use ExUnit.Case, async: true

  import Tether.Test.Helpers

  alias Tether.CastTest.{ServerHandler, Sink}
  alias Tether.Test.{ClientHandler, Listening, Wire}

  @moduletag :capture_log

  # Room for one big frame, and no heartbeat to arrive while a client is
  # held still.
  @big [
    max_frame_bytes: 64_000_000,
    max_cast_bytes: 64_000_000,
    max_send_queue_bytes: 64_000_000,
    heartbeat_ms: 30_000,
    dead_after_ms: 60_000
  ]

  @items 300_000

  # A listener whose handlers tell this test, and take `shout_ms:` over
  # each :shout.
  defp listen(opts \\ []) do
    test = self()
    {ms, opts} = Keyword.pop(opts, :shout_ms, 0)

    {:ok, listener} =
      Tether.listen(
        opts ++
          [
            protocol: "cast",
            handler: ServerHandler,
            transport: :tcp,
            anyone: true,
            port: 0,
            authenticate: fn hello -> {:ok, hello.id, %{test: test, shout_ms: ms}} end
          ]
      )

    on_exit(fn -> Tether.stop(listener) end)
    listener
  end

  # Connected, watched, and up: the first word from watch/1 is :up once it
  # is, so a :down from before the first connection never passes for a
  # later one.
  defp connect(listener, opts \\ []) do
    {:ok, peer} =
      Tether.connect(
        opts ++
          [
            protocol: "cast",
            handler: ClientHandler,
            transport: :tcp,
            anyone: true,
            host: "127.0.0.1",
            port: Tether.address(listener),
            hello: %{id: "runner"},
            assigns: %{test: self()},
            backoff_ms: {5_000, 5_000}
          ]
      )

    on_exit(fn -> Tether.stop(peer) end)
    up(Tether.watch(peer))
    peer
  end

  defp up(ref) do
    receive do
      {:tether, ^ref, :up} -> :ok
      {:tether, ^ref, :down} -> up(ref)
    after
      5_000 -> flunk("never came up")
    end
  end

  # A socket that has shaken hands, to say what a real peer never would.
  defp raw(listener) do
    {s, {:ready, 1}} =
      Wire.handshake(Tether.address(listener), protocol: "cast", hello: %{id: "raw"})

    s
  end

  defp put(s, term), do: :ok = Wire.send_term(s, term)

  # The next frame that isn't a heartbeat.
  defp next(s) do
    case Wire.recv_term(s, 2_000) do
      {:ok, {beat, _, _}} when beat in [:ping, :pong] -> next(s)
      {:ok, other} -> other
      {:error, reason} -> {:error, reason}
    end
  end

  # Reads past heartbeats and acknowledgements until the socket closes.
  defp closed?(s) do
    case Wire.recv_term(s, 2_000) do
      {:ok, term} -> Wire.unasked?(term) and closed?(s)
      {:error, :closed} -> true
      _ -> false
    end
  end

  defp blob(bytes), do: {:blob, :binary.copy("x", bytes)}

  # The handler of each blob, as it starts.
  defp handling do
    receive do
      {:blob, pid, _size} -> pid
    after
      2_000 -> flunk("no cast was handled")
    end
  end

  defp telemetry(events) do
    ref = make_ref()
    test = self()

    :telemetry.attach_many(
      ref,
      events,
      fn event, measurements, meta, _ ->
        # This protocol's connections only: others' can still be ending.
        if meta.name == "cast",
          do: send(test, {:telemetry, event, measurements, meta})
      end,
      nil
    )

    on_exit(fn -> :telemetry.detach(ref) end)
  end

  defp flush(acc \\ []) do
    receive do
      m -> flush([m | acc])
    after
      0 -> Enum.reverse(acc)
    end
  end

  defp now, do: System.monotonic_time(:millisecond)

  # Asks `fun` again at once until it gives something: for the test that
  # holds a client between reading its clock and answering, where a
  # poll's pause would miss the moment.
  defp spin(fun) do
    case fun.() do
      v when v not in [nil, false] -> v
      _ -> spin(fun)
    end
  end

  describe "a cast arrives" do
    test "a cast reaches the other side, in either direction" do
      listener = listen()
      peer = connect(listener)

      assert :ok = Tether.cast(peer, {:note, "hello"})
      assert_receive {:note, "hello"}

      server_side = Listening.whereis(listener, "runner")
      assert :ok = Tether.cast(server_side, {:revoke, "a.example"})
      assert_receive {:revoked, "a.example"}
    end

    test "casts arrive in the order they were sent" do
      peer = connect(listen())
      for n <- 1..50, do: Tether.cast(peer, {:note, "#{n}"})
      got = for _ <- 1..50, do: receive(do: ({:note, text} -> text), after: (1_000 -> :missing))
      assert got == Enum.map(1..50, &to_string/1)
    end

    test "each direction is numbered and acknowledged on its own" do
      test = self()

      {:ok, listener} =
        Tether.listen(
          protocol: "both",
          handler: Sink,
          transport: :tcp,
          anyone: true,
          port: 0,
          authenticate: fn _ -> {:ok, "c", %{test: test, side: :server}} end
        )

      on_exit(fn -> Tether.stop(listener) end)

      {:ok, client} =
        Tether.connect(
          protocol: "both",
          handler: Sink,
          transport: :tcp,
          anyone: true,
          host: "127.0.0.1",
          port: Tether.address(listener),
          assigns: %{test: test, side: :client}
        )

      on_exit(fn -> Tether.stop(client) end)
      wait_up(client)
      server = Listening.whereis(listener, "c")

      tasks =
        for {peer, range} <- [{client, 1..200}, {server, 1_001..1_150}] do
          Task.async(fn ->
            for n <- range, do: :ok = Tether.cast(peer, {:tell, n})
            Tether.sync(peer)
          end)
        end

      assert [:ok, :ok] = Task.await_many(tasks, 10_000)

      # Each side handled the other's, all of them, in order.
      messages = flush()
      assert for({:told, :server, n} <- messages, do: n) == Enum.to_list(1..200)
      assert for({:told, :client, n} <- messages, do: n) == Enum.to_list(1_001..1_150)
    end
  end

  describe "broadcast" do
    test "broadcast reaches every connected peer" do
      listener = listen()
      for id <- ["a", "b"], do: connect(listener, hello: %{id: id})

      assert eventually(fn -> length(Tether.peers(listener)) == 2 end)
      assert {:ok, 2} = Tether.broadcast(listener, {:revoke, "x.example"})
      assert_receive {:revoked, "x.example"}
      assert_receive {:revoked, "x.example"}
    end

    test "a message that is not plain data goes to no one, and says so" do
      listener = listen()
      connect(listener, hello: %{id: "a"})

      assert eventually(fn -> length(Tether.peers(listener)) == 1 end)
      assert {:error, {:invalid, _}} = Tether.broadcast(listener, {:revoke, self()})
      refute_receive {:revoked, _}, 50
    end

    # Peers are told side by side: one too busy to take a cast holds up
    # no peer after it.
    test "peers too busy to take it hold up no one else" do
      listener = listen()
      clients = for id <- ~w(a b c d), do: connect(listener, hello: %{id: id})

      assert eventually(fn -> length(Tether.peers(listener)) == 4 end)

      for id <- ~w(a b c), do: :sys.suspend(Tether.whereis(listener, id))

      {micros, result} = :timer.tc(fn -> Tether.broadcast(listener, {:revoke, "x.example"}) end)

      assert {:ok, 1} = result
      assert_receive {:revoked, "x.example"}, 1_000

      assert micros < 9_000_000,
             "three busy peers took #{div(micros, 1_000)} ms, one after another"

      for id <- ~w(a b c), do: :sys.resume(Tether.whereis(listener, id))
      Enum.each(clients, &GenServer.stop/1)
      GenServer.stop(listener)
    end
  end

  describe "a sender knows what was handled" do
    test "sync waits until the other side's handlers have run" do
      listener = listen(shout_ms: 30)
      peer = connect(listener)

      for n <- 1..5, do: assert(:ok = Tether.cast(peer, {:shout, "#{n}"}))
      assert Tether.Test.Peers.info(peer).unacknowledged > 0
      assert :ok = Tether.sync(peer)

      # All five had been handled by the time sync said so.
      for text <- ~w(1 2 3 4 5), do: assert_received({:shouted, ^text})
      assert Tether.Test.Peers.info(peer).unacknowledged == 0
    end

    test "sync with nothing sent is :ok at once; to a peer that is down, :disconnected" do
      listener = listen()
      peer = connect(listener)
      assert :ok = Tether.sync(peer)

      GenServer.stop(listener)
      assert_receive {:tether, _, :down}, 2_000
      assert {:error, :disconnected} = Tether.sync(peer)
    end

    test "a cast is acknowledged without being asked: one alone, at once" do
      listener = listen()
      peer = connect(listener)
      assert :ok = Tether.cast(peer, {:shout, "one"})
      assert eventually(fn -> Tether.Test.Peers.info(peer).unacknowledged == 0 end)
      assert_received {:shouted, "one"}
    end

    test "callers who stopped waiting are not kept" do
      peer = connect(listen())
      # A cast the other side takes a while over, so a sync has to wait.
      :ok = Tether.cast(peer, {:slow, 1_000})

      for _ <- 1..2_000, do: {:error, :timeout} = Tether.sync(peer, 0)

      tasks = for _ <- 1..50, do: Task.async(fn -> Tether.sync(peer, 50) end)
      assert Enum.all?(Task.await_many(tasks), &(&1 == {:error, :timeout}))

      assert {:ok, %{syncs: 0}} = Tether.info(peer)
      assert :ok = Tether.sync(peer, 5_000)
    end
  end

  describe "when a connection breaks" do
    test "every cast not acknowledged is handed back, oldest first, before :down; the rest were handled" do
      listener = listen(shout_ms: 100)
      peer = connect(listener)

      sent = for n <- 1..8, do: {:shout, "#{n}"}
      for cast <- sent, do: assert(:ok = Tether.cast(peer, cast))

      # Two or three in, the server goes.
      assert_receive {:shouted, "2"}, 2_000
      [{"runner", server}] = Listening.peers(listener)
      Process.exit(server, :kill)

      assert_receive {:tether, _, {:unacknowledged, back}}, 2_000
      assert_receive {:tether, _, :down}, 2_000

      # Handed back: the end of what was sent, in order.
      assert back != []
      assert back == Enum.drop(sent, length(sent) - length(back))

      # Each one not handed back was acknowledged, so it was handled.
      for {:shout, text} <- sent -- back, do: assert_received({:shouted, ^text})

      # Nothing is resent: what was handed back and had not been handled
      # stays unhandled. Time passes, to show nothing more arrives.
      Process.sleep(300)
      shouted = for {:shout, text} <- sent, do: text

      handled =
        Enum.filter(shouted, fn text ->
          receive do
            {:shouted, ^text} -> true
          after
            0 -> false
          end
        end)

      # (Those already taken from the mailbox above are not counted here;
      # at most one more was mid-handler when the server was killed.)
      assert length(handled) <= 1
    end

    test "a sync waiting on them is :interrupted" do
      listener = listen(shout_ms: 200)
      peer = connect(listener)
      for n <- 1..3, do: :ok = Tether.cast(peer, {:shout, "#{n}"})

      waiting = Task.async(fn -> Tether.sync(peer, 5_000) end)
      assert eventually(fn -> Tether.Test.Peers.info(peer).syncs == 1 end)
      GenServer.stop(listener)
      assert {:error, :interrupted} = Task.await(waiting)
      assert_receive {:tether, _, {:unacknowledged, [_ | _]}}
    end

    test "a peer that stops says so too; with nothing unacknowledged, nothing is said" do
      listener = listen(shout_ms: 200)
      peer = connect(listener)
      :ok = Tether.cast(peer, {:shout, "kept"})
      GenServer.stop(peer)
      assert_receive {:tether, _, {:unacknowledged, [{:shout, "kept"}]}}
      assert_receive {:tether, _, :down}

      quiet = connect(listen())
      :ok = Tether.cast(quiet, {:shout, "done"})
      :ok = Tether.sync(quiet)
      GenServer.stop(quiet)
      assert_receive {:tether, _, :down}
      refute_received {:tether, _, {:unacknowledged, _}}
    end

    test "the next connection starts again from one" do
      listener = listen()
      peer = connect(listener, backoff_ms: {10, 20})
      :ok = Tether.cast(peer, {:shout, "before"})
      :ok = Tether.sync(peer)

      [{"runner", server}] = Listening.peers(listener)
      Process.exit(server, :kill)
      assert_receive {:tether, _, :down}, 2_000
      assert_receive {:tether, _, :up}, 2_000

      :ok = Tether.cast(peer, {:shout, "after"})
      assert :ok = Tether.sync(peer)
      assert_received {:shouted, "after"}
    end

    test "a cast handler past cast_timeout ends the connection as :stuck, and the sender gets its casts back" do
      telemetry([[:tether, :handler, :timeout], [:tether, :connection, :down]])
      listener = listen(cast_handler_timeout: 300)
      c = connect(listener)

      assert :ok = Tether.cast(c, :stuck)
      assert :ok = Tether.cast(c, blob(10))
      assert_receive {:stuck, handler}, 2_000

      assert_receive {:tether, _, {:unacknowledged, [:stuck, {:blob, _}]}}, 3_000
      assert_receive {:tether, _, :down}

      assert_receive {:telemetry, [:tether, :handler, :timeout], %{count: 1},
                      %{what: :cast, message: :stuck, role: :server}}

      assert_receive {:telemetry, [:tether, :connection, :down], _,
                      %{role: :server, reason: :stuck}}

      refute Process.alive?(handler)
    end

    # The other side's end is gone, but the client hasn't read the close
    # yet when a cast reaches it: the cast is :ok once queued, and one the
    # socket then refuses is held, unacknowledged, and handed back when
    # the connection ends. Told once: there, not here.
    test "is not answered :ok when the socket refused it, without being handed back" do
      at = {:cast_test, make_ref()}
      test = self()
      # No heartbeat in the time this takes: one landing while the client
      # is suspended is held by its end of the link, which then waits to
      # be read before it says the other end has gone.
      quiet = [heartbeat_ms: 60_000, dead_after_ms: 180_000]

      {:ok, listener} =
        Tether.listen(
          [
            transport: :memory,
            address: at,
            protocol: "cast",
            handler: ServerHandler,
            authenticate: fn hello -> {:ok, hello.id, %{test: test}} end
          ] ++ quiet
        )

      on_exit(fn -> Tether.stop(listener) end)

      {:ok, client} =
        Tether.connect(
          [transport: :memory, address: at, protocol: "cast", hello: %{id: "c"}] ++ quiet
        )

      on_exit(fn -> Tether.stop(client) end)
      wait_up(client)
      [{_, server}] = Listening.peers(listener)
      # The client's end of the in-BEAM link, to see it go: no public
      # function gives a peer's socket.
      end_pid = :sys.get_state(client).transport.socket
      client_ref = Tether.watch(client)

      :sys.suspend(client)
      caster = Task.async(fn -> Tether.cast(client, {:note, "lost"}) end)
      assert eventually(fn -> Process.info(client, :message_queue_len) |> elem(1) >= 1 end)

      Process.exit(server, :kill)
      gone(end_pid)
      :sys.resume(client)

      assert Task.await(caster) == :ok
      assert_receive {:tether, ^client_ref, {:unacknowledged, [{:note, "lost"}]}}, 2_000
    end

    # A cast is told about once: cast/2 says :ok and it is later
    # acknowledged or handed back, or cast/2 says an error and it is never
    # handed back, even when the peer took it just before the caller's
    # deadline and was slow to say so.
    test "a cast its caller gave up on is not handed back; one taken is :ok" do
      listener = listen(@big)
      client = connect(listener, [hello: %{id: "c"}] ++ @big)
      client_ref = Tether.watch(client)
      assert_receive {:tether, ^client_ref, :up}

      # The cast waits in the client's mailbox, the client held still.
      :ok = :sys.suspend(client)
      message = {:big, Enum.to_list(1..@items)}
      caller = Task.async(fn -> Tether.cast(client, message) end)
      # Other messages can be waiting too (its writer saying how far it got).
      waiting = fn ->
        {:messages, messages} = Process.info(client, :messages)
        Enum.find_value(messages, fn m -> match?({:"$gen_call", _, {:cast, _, _}}, m) && m end)
      end

      assert eventually(fn -> waiting.() != nil end)
      {:"$gen_call", _from, {:cast, _, by}} = waiting.()

      # Let go a little before `by`: the client reads its clock before the
      # deadline, and starts checking a big cast. Held still again there,
      # between reading its clock and answering, until past `by`.
      spin(fn -> now() >= by - 300 end)
      :ok = :sys.resume(client)
      spin(fn -> Process.info(client, :message_queue_len) == {:message_queue_len, 0} end)
      true = :erlang.suspend_process(client)

      # Since the caller checks and encodes its own cast, the client has
      # little to do with it, and can answer before it is held still. The
      # promise below holds either way; only the window is narrower then.

      # Held until its caller has given up, or half the second it waits
      # past `by` has gone (it hasn't given up: it waits on, and is answered).
      spin(fn -> not Process.alive?(caller.pid) or now() >= by + 500 end)
      true = :erlang.resume_process(client)
      said = Task.await(caller, 10_000)

      # Whether or not it was taken, the connection ends now, and what was
      # taken and not acknowledged is handed back.
      :ok = Tether.stop(client)
      assert_receive {:tether, ^client_ref, :down}, 5_000

      handed =
        receive do
          {:tether, ^client_ref, {:unacknowledged, casts}} -> casts
        after
          0 -> []
        end

      if said == :ok do
        assert handed == [message], "cast/2 said :ok, and it was not handed back"
      else
        assert handed == [],
               "cast/2 said #{inspect(said)}, and it was handed back all the same"
      end

      :ok = Tether.stop(listener)
    end
  end

  describe "a sender is told it is ahead before anything is lost" do
    test "a whole window unhandled is :busy, nothing is sent, and it clears as the other side catches up" do
      listener = listen(shout_ms: 150, max_casts: 3)
      peer = connect(listener)

      for n <- 1..3, do: assert(:ok = Tether.cast(peer, {:shout, "#{n}"}))
      assert {:error, :busy} = Tether.cast(peer, {:shout, "4"})
      assert {:error, :busy} = Tether.cast(peer, {:shout, "5"})

      # The connection is still up: nothing was closed, nothing lost.
      assert Tether.Test.Peers.info(peer).status == :up
      assert :ok = Tether.sync(peer)
      assert :ok = Tether.cast(peer, {:shout, "6"})
      assert :ok = Tether.sync(peer)

      for text <- ~w(1 2 3 6), do: assert_received({:shouted, ^text})
      refute_received {:shouted, "4"}
      refute_received {:shouted, "5"}
    end

    test "each side keeps to the other's window when it is smaller than its own" do
      # The server holds 2; the client, left at 1,000, is told at 2.
      listener = listen(shout_ms: 150, max_casts: 2)
      peer = connect(listener)
      assert :ok = Tether.cast(peer, {:shout, "1"})
      assert :ok = Tether.cast(peer, {:shout, "2"})
      assert {:error, :busy} = Tether.cast(peer, {:shout, "3"})
    end

    test "an honest sender of casts faster than they are handled is told :busy, not queued" do
      listener = listen(max_casts: 5, shout_ms: 200)
      peer = connect(listener)
      peer_ref = Tether.watch(peer)
      assert_receive {:tether, ^peer_ref, :up}

      results = for i <- 1..50, do: {i, Tether.cast(peer, {:shout, "#{i}"})}
      sent = for {i, :ok} <- results, do: "#{i}"

      assert {:error, :busy} in Enum.map(results, &elem(&1, 1))
      assert length(sent) >= 5 and length(sent) < 50
      assert Enum.all?(results, fn {_, r} -> r in [:ok, {:error, :busy}] end)

      # Every cast it was told :ok on is handled, in order, and the
      # connection stays up through it.
      for text <- sent, do: assert_receive({:shouted, ^text}, 3_000)
      refute_received {:tether, ^peer_ref, _}
      assert Tether.Test.Peers.info(peer).status == :up
    end
  end

  describe "the cast window in bytes" do
    test "an honest sender of large casts is told :busy before the other side's max_cast_bytes, and nothing is closed" do
      telemetry([[:tether, :connection, :down]])
      c = connect(listen(max_cast_bytes: 100_000))

      # Three of 30 KB fit in 100 KB; a fourth would not.
      for _ <- 1..3, do: assert(:ok = Tether.cast(c, blob(30_000)))
      assert {:error, :busy} = Tether.cast(c, blob(30_000))
      first = handling()

      # Still up: nothing was closed as :overloaded.
      assert {:ok, %{status: :up, unacknowledged: 3}} = Tether.info(c)
      refute_received {:telemetry, [:tether, :connection, :down], _, _}
      refute_received {:tether, _, :down}

      # Handled, acknowledged, and there is room again.
      send(first, :go)
      for _ <- 2..3, do: send(handling(), :go)
      assert :ok = Tether.sync(c)
      assert :ok = Tether.cast(c, blob(30_000))
      send(handling(), :go)
      assert :ok = Tether.sync(c)
      assert {:ok, %{status: :up}} = Tether.info(c)
    end

    test "a sender holds no more casts than its own max_casts, whatever the other side announces" do
      listener = listen(max_casts: 1_000_000, max_cast_bytes: 1_000_000_000_000)
      c = connect(listener, max_casts: 5)

      for _ <- 1..5, do: assert(:ok = Tether.cast(c, blob(10)))
      assert {:error, :busy} = Tether.cast(c, blob(10))
      assert {:ok, %{unacknowledged: 5}} = Tether.info(c)
    end

    test "a sender holds no more bytes than its own max_cast_bytes, whatever the other side announces" do
      listener = listen(max_casts: 1_000_000, max_cast_bytes: 1_000_000_000_000)
      c = connect(listener, max_cast_bytes: 100_000)

      for _ <- 1..3, do: assert(:ok = Tether.cast(c, blob(30_000)))
      assert {:error, :busy} = Tether.cast(c, blob(30_000))
      assert {:ok, %{unacknowledged: 3}} = Tether.info(c)
    end

    test "a cast bigger than the whole byte window is {:invalid, :too_big}, never sent" do
      c = connect(listen(max_cast_bytes: 50_000))

      assert {:error, {:invalid, :too_big}} = Tether.cast(c, blob(60_000))
      assert {:ok, %{status: :up, unacknowledged: 0}} = Tether.info(c)

      # Nothing reached the other side, and a cast that fits still goes.
      assert :ok = Tether.cast(c, blob(10))
      assert_receive {:blob, pid, 10}, 2_000
      send(pid, :go)
      assert :ok = Tether.sync(c)
      refute_received {:blob, _, 60_000}
    end

    test "each side announces both its limits under its proof, and the revision is in what the proofs cover" do
      secret = :crypto.strong_rand_bytes(32)
      listener = listen(secret: secret, max_casts: 7, max_cast_bytes: 12_345)
      s = Wire.open(Tether.address(listener))
      nonce = :crypto.strong_rand_bytes(32)
      :ok = Wire.send_term(s, Wire.hello("cast", [1], nonce))

      {:ok,
       {:welcome, 7, <<5::32, 6::32, 7::32>>, 1, versions, <<1_048_576::32>>, theirs,
        server_nonce, mac}} =
        Wire.recv_term(s)

      assert Wire.unpack(versions) == [1]

      # T, written out from the docs: the revision first, and both
      # sides' largest frames.
      transcript =
        Tether.Canonical.encode(
          {7, [5, 6, 7], [5, 6, 7], "cast", [1], [1], 1, 1_048_576, 1_048_576, nonce,
           server_nonce, <<>>}
        )

      framed = [<<byte_size(transcript)::32>>, transcript]
      assert mac == :crypto.mac(:hmac, :sha256, secret, ["tether server", 0, framed, theirs])

      # Without the revision, the proof is not over the same T.
      old =
        Tether.Canonical.encode(
          {[5, 6, 7], [5, 6, 7], "cast", [1], [1], 1, 1_048_576, 1_048_576, nonce, server_nonce,
           <<>>}
        )

      old = [<<byte_size(old)::32>>, old]
      refute mac == :crypto.mac(:hmac, :sha256, secret, ["tether server", 0, old, theirs])

      said = :erlang.term_to_binary(Wire.said(%{id: "w"}, "run", {3, 4_096}))
      proof = :crypto.mac(:hmac, :sha256, secret, ["tether client", 0, framed, said])
      :ok = Wire.send_term(s, {:proof, proof, said})
      {:ok, {:ready, bytes, ready_mac}} = Wire.recv_term(s)

      assert ready_mac ==
               :crypto.mac(:hmac, :sha256, secret, ["tether ready", 0, framed, bytes])

      assert {7, 12_345} = :erlang.binary_to_term(bytes)
      :gen_tcp.close(s)
    end

    test "a window that isn't {count, bytes}, both positive, is refused" do
      port = Tether.address(listen())

      for window <- [1_000, {0, 10}, {10, 0}, {10, -1}, {1_000_001, 10}, {10, 1.5}, {10}, nil] do
        bytes = :erlang.term_to_binary(Wire.said(%{id: "w"}, "run", window))
        s = Wire.open(port)
        :ok = Wire.send_term(s, Wire.hello("cast"))
        {:ok, {:welcome, _, _, _, _, _, _, _, _}} = Wire.recv_term(s)
        :ok = Wire.send_term(s, {:proof, nil, bytes})
        assert {:ok, {:refused, :bad_hello}} = Wire.recv_term(s), inspect(window)
        :gen_tcp.close(s)
      end
    end
  end

  describe "what a real peer never says" do
    test "a cast out of order is a gap: the connection ends, and it is not handled" do
      s = raw(listen())
      put(s, {:cast, 2, {:shout, "skipped one"}})
      assert {:error, :closed} = next(s)
      refute_received {:shouted, _}
    end

    test "a cast said twice is a gap too" do
      s = raw(listen())
      put(s, {:cast, 1, {:shout, "once"}})
      assert {:ack, 1} = next(s)
      put(s, {:cast, 1, {:shout, "twice"}})
      assert {:error, :closed} = next(s)
      assert_received {:shouted, "once"}
      refute_received {:shouted, "twice"}
    end

    test "a heartbeat that claims a cast which never came is a gap" do
      s = raw(listen())
      put(s, {:ping, 1, 0})
      assert {:error, :closed} = next(s)
    end

    test "an acknowledgement of a cast never sent ends the connection" do
      listener = listen()
      s = raw(listener)
      put(s, {:ack, 1})
      assert {:error, :closed} = next(s)

      s = raw(listener)
      put(s, {:pong, 0, 7})
      assert {:error, :closed} = next(s)
    end

    test "a sender that ignores the window is closed at one past it, and memory holds no more" do
      s = raw(listen(shout_ms: 1_000, max_casts: 5))
      for n <- 1..6, do: put(s, {:cast, n, {:shout, "#{n}"}})
      assert {:error, :closed} = next(s)
    end

    test "a sender that ignores the window is closed :overloaded, not queued" do
      telemetry([[:tether, :connection, :down]])
      listener = listen(max_casts: 5, shout_ms: 200)

      {s, {:ready, 1}} =
        Wire.handshake(Tether.address(listener), protocol: "cast", hello: %{id: "flood"})

      for i <- 1..50, do: Wire.send_term(s, {:cast, i, {:shout, "#{i}"}})

      assert_receive {:telemetry, [:tether, :connection, :down], _,
                      %{role: :server, reason: :overloaded}},
                     2_000

      assert closed?(s)
    end

    test "a sender that ignores the byte window is closed as :overloaded" do
      telemetry([[:tether, :connection, :down]])
      listener = listen(max_cast_bytes: 100_000)

      {s, {:ready, 1}} =
        Wire.handshake(Tether.address(listener), protocol: "cast", hello: %{id: "w"})

      {_, data} = blob(40_000)

      for seq <- 1..3, do: :ok = Wire.send_term(s, {:cast, seq, {:blob, data}})

      assert_receive {:telemetry, [:tether, :connection, :down], _, %{reason: :overloaded}},
                     2_000

      :gen_tcp.close(s)
    end

    test "a cast no clause matches takes its number, and is acknowledged in its turn" do
      s = raw(listen())
      put(s, {:cast, 1, {:shout, "fine"}})
      put(s, {:cast, 2, {:shout, String.duplicate("x", 17)}})
      put(s, {:cast, 3, {:shout, "after"}})

      acks =
        Stream.repeatedly(fn -> next(s) end)
        |> Enum.reduce_while([], fn
          {:ack, 3}, acc -> {:halt, [3 | acc]}
          {:ack, n}, acc -> {:cont, [n | acc]}
        end)

      assert hd(acks) == 3
      assert_received {:shouted, "fine"}
      assert_received {:shouted, "after"}
    end

    test "the old frames are no longer envelopes" do
      listener = listen()

      for frame <- [:ping, :pong, {:cast, {:shout, "unnumbered"}}] do
        s = raw(listener)
        put(s, frame)
        assert {:error, :closed} = next(s)
      end

      refute_received {:shouted, _}
    end
  end
end
