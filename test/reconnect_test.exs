defmodule Tether.ReconnectTest do
  @moduledoc """
  A client whose connection ends dials again by itself, and its watchers
  hear it go and come back. It waits longer after each dial that fails or
  drops at once, so a broken server is not hammered, and starts again
  from the shortest wait only once a connection has stayed up a whole
  heartbeat.
  """
  use ExUnit.Case, async: true

  import Tether.Test.Helpers

  alias Tether.Test.{ServerHandler, ClientHandler, Listening, Peers, Wire}

  @tls Path.expand("support/tls", __DIR__)
  @secret "reconnect-secret-0123456789-abcdefghijklmnop"
  @fast [heartbeat_ms: 100, dead_after_ms: 2_000, backoff_ms: {20, 100}]
  @fast_listener Keyword.delete(@fast, :backoff_ms)

  # A listener whose handlers find this test through assigns. Gives the
  # listener, its port, and its child id, for stop_supervised!/1.
  defp listen(opts \\ []) do
    test = self()

    opts =
      Keyword.merge(
        [
          protocol: "demo",
          handler: ServerHandler,
          transport: :tcp,
          anyone: true,
          port: 0,
          authenticate: fn h -> {:ok, h[:id] || make_ref(), %{test: test}} end
        ] ++ @fast_listener,
        opts
      )

    id = make_ref()
    listener = start_supervised!({Tether.Listener, opts}, id: id)
    {listener, Tether.address(listener), id}
  end

  defp connect(port, opts) do
    opts =
      Keyword.merge(
        [
          protocol: "demo",
          handler: ClientHandler,
          transport: :tcp,
          anyone: true,
          host: "127.0.0.1",
          port: port,
          assigns: %{test: self()}
        ] ++ @fast,
        opts
      )

    peer = start_supervised!({Tether.Peer, opts}, id: make_ref())
    assert eventually(fn -> up?(peer) end)
    peer
  end

  # Finish the handshake, then close at once, again and again.
  defp slam(listen, test, n \\ 1) do
    {:ok, s} = :ssl.transport_accept(listen)

    with {:ok, s} <- :ssl.handshake(s, 2_000),
         {:ok, frame} <- :ssl.recv(s, 0, 2_000),
         {:hello, <<5::32, 6::32, 7::32>>, _name, versions, <<1_048_576::32>>, _nonce} =
           :erlang.binary_to_term(frame),
         welcome =
           {:welcome, 5, <<5::32>>, versions |> Wire.unpack() |> List.last(), versions,
            <<1_048_576::32>>, :erlang.term_to_binary(%{}), :crypto.strong_rand_bytes(32), nil},
         :ok <- :ssl.send(s, :erlang.term_to_binary(welcome)),
         {:ok, _proof} <- :ssl.recv(s, 0, 2_000),
         :ok <- :ssl.send(s, :erlang.term_to_binary(Wire.ready())) do
      :ssl.close(s)
      send(test, {:slammed, n})
    end

    slam(listen, test, n + 1)
  end

  describe "a client comes back by itself" do
    test "a client reconnects by itself, and its watchers are told" do
      {_listener, port, id} = listen()
      peer = connect(port, [])
      peer_ref = Tether.watch(peer)
      assert_receive {:tether, ^peer_ref, :up}, 1_000

      stop_supervised!(id)
      assert_receive {:tether, ^peer_ref, :down}, 1_000
      assert {:error, :disconnected} = Tether.call(peer, {:grant, "a"})

      listen(port: port)
      assert_receive {:tether, ^peer_ref, :up}, 2_000
      assert {:ok, {:granted, 1}} = Tether.call(peer, {:grant, "a"})
    end

    # A server that finishes the handshake and closes at once, over and
    # over, is dialed again each time. (A connector that could not hand
    # its socket over used to end without a word, and the peer would have
    # waited for it forever; nothing here makes a handover fail, so this
    # holds the behaviour, and the connector now always says how it went.)
    test "after a server that closes the moment the handshake is done" do
      {:ok, listen} =
        :ssl.listen(0, [
          :binary,
          packet: 4,
          active: false,
          reuseaddr: true,
          versions: [:"tlsv1.3"],
          certfile: ~c"#{@tls}/cert.pem",
          keyfile: ~c"#{@tls}/key.pem"
        ])

      {:ok, {_, port}} = :ssl.sockname(listen)
      test = self()

      spawn_link(fn -> slam(listen, test) end)

      {:ok, peer} =
        Tether.connect(
          protocol: "demo",
          host: "localhost",
          port: port,
          transport: :tls,
          socket: [verify: :verify_peer, cacertfile: ~c"#{@tls}/ca.pem"],
          backoff_ms: {10, 20},
          heartbeat_ms: 50,
          dead_after_ms: 2_000
        )

      # It keeps dialing: a server that slams the door forty times is
      # dialed a forty-first.
      for n <- 1..40 do
        assert_receive {:slammed, ^n},
                       15_000,
                       "the client stopped dialing after #{n - 1}: #{inspect(Peers.info(peer) |> Map.take([:status, :phase, :failed_dials, :dial_error]))}"
      end

      GenServer.stop(peer)
    end
  end

  describe "waiting longer between dials" do
    # A server that completes the handshake and drops the connection at
    # once used to be dialed at the shortest wait forever, since the wait
    # started again from the bottom on every handshake: a reconnect storm
    # against a broken server. It starts again only once a connection has
    # stayed up a heartbeat.
    test "a server that drops each connection after its handshake is dialed less and less often" do
      {:ok, l} =
        :gen_tcp.listen(0, [:binary, packet: 4, active: false, ip: {127, 0, 0, 1}])

      {:ok, port} = :inet.port(l)
      test = self()

      server =
        spawn_link(fn ->
          loop = fn loop ->
            case :gen_tcp.accept(l) do
              {:ok, s} ->
                send(test, :accepted)

                try do
                  :ok = Wire.welcome(s)
                  Wire.send_term(s, Wire.ready())
                catch
                  _, _ -> :ok
                end

                :gen_tcp.close(s)
                loop.(loop)

              _ ->
                :ok
            end
          end

          loop.(loop)
        end)

      {:ok, c} =
        Tether.Peer.start_link(
          protocol: "demo",
          transport: :tcp,
          anyone: true,
          host: "127.0.0.1",
          port: port,
          heartbeat_ms: 100,
          dead_after_ms: 2_000,
          backoff_ms: {50, 5_000}
        )

      # A fixed stretch of time in which the dials are counted.
      Process.sleep(2_500)
      GenServer.stop(c)
      Process.unlink(server)
      :gen_tcp.close(l)

      count = fn count, n -> receive(do: (:accepted -> count.(count, n + 1)), after: (0 -> n)) end
      dials = count.(count, 0)

      # Doubling from 50 ms (each wait between half and all of it): about
      # 7 dials in 2.5 s. At the minimum each time: about 60 here.
      assert dials <= 12, "#{dials} dials in 2.5 s with backoff {50, 5_000}"
    end
  end

  describe "starting again from the shortest wait" do
    test "the attempt count resets only after a whole heartbeat up" do
      {_listener, port, _} = listen(secret: @secret, anyone: false)

      c =
        connect(port, secret: @secret, anyone: false, heartbeat_ms: 10_000, dead_after_ms: 30_000)

      # No public function sets how many dials have failed, nor when the
      # connection came up: both are faked in the peer's state.
      :sys.replace_state(c, &put_in(&1.core.attempt, 7))
      send(c, :heartbeat)
      assert Peers.info(c).failed_dials == 7

      :sys.replace_state(c, &put_in(&1.core.up_at, &1.core.up_at - 10_000))
      send(c, :heartbeat)
      assert Peers.info(c).failed_dials == 0
    end

    @tag :capture_log
    test "a long-lived client that drops once is back within the shortest wait or so" do
      at = {:reconnect, make_ref()}
      memory = [transport: :memory, secret: @secret, hello: %{id: "c"}]

      listener =
        start_supervised!(
          {Tether.Listener,
           [address: at, protocol: "demo", authenticate: fn h -> {:ok, h.id, %{}} end] ++
             Keyword.delete(memory, :hello) ++
             [heartbeat_ms: 100, dead_after_ms: 1_000]},
          id: make_ref()
        )

      client = fn address, backoff ->
        {:ok, c} =
          Tether.Peer.start_link(
            [address: address, protocol: "demo", backoff_ms: backoff] ++
              memory ++ [heartbeat_ms: 100, dead_after_ms: 1_000]
          )

        c
      end

      # A long outage first, so attempt climbs; then a long healthy stretch.
      c = client.({:reconnect, make_ref()}, {10, 200})
      assert eventually(fn -> Peers.info(c).failed_dials > 3 end)
      GenServer.stop(c)

      c = client.(at, {50, 5_000})
      assert eventually(fn -> up?(c) end)
      assert eventually(fn -> (Peers.info(c).up_ms || 0) >= 500 end)
      assert Peers.info(c).failed_dials == 0

      [{"c", s}] = Listening.peers(listener)
      started = System.monotonic_time(:millisecond)
      Process.exit(s, :kill)
      assert eventually(fn -> match?([{"c", p}] when p != s, Tether.peers(listener)) end)
      took = System.monotonic_time(:millisecond) - started
      assert took < 400, "back after #{took} ms with backoff {50, 5_000}"
    end
  end
end
