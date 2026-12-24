defmodule Tether.VersionsTest do
  @moduledoc """
  Versions of a protocol. Each side lists the versions it speaks, and two
  sides speak the highest version both list: the handler and `info/1`
  are told which, and a message of a version is understood only on a
  connection that speaks it. With no version in common, or another
  protocol, a client is refused and never comes up. A server that picks
  anything but the highest in common is not believed, and a handshake
  revision neither end shares is a failed dial whose log says which end
  to upgrade.
  """
  use ExUnit.Case, async: true

  import ExUnit.CaptureLog
  import Tether.Test.Helpers

  alias Tether.Test.{Listening, Peers, ServerHandler, Wire}

  @moduletag :capture_log

  @fast [heartbeat_ms: 100, dead_after_ms: 2_000, backoff_ms: {20, 100}]

  # Each test speaks a protocol of its own name, so the refusals it hears
  # are its own connections' and no other test's.
  setup do
    test = self()
    name = "versions_test_#{System.unique_integer([:positive])}"
    id = make_ref()
    :telemetry.attach(id, [:tether, :refused], &__MODULE__.heard/4, {test, name})
    on_exit(fn -> :telemetry.detach(id) end)
    %{name: name}
  end

  @doc false
  def heard(event, _measurements, meta, {test, name}) do
    if meta.name == name, do: send(test, {:event, event, meta})
  end

  defp listen(name, opts \\ []) do
    test = self()

    {:ok, listener} =
      Tether.listen(
        opts ++
          [
            protocol: name,
            handler: ServerHandler,
            transport: :tcp,
            anyone: true,
            port: 0,
            authenticate: fn hello -> {:ok, hello[:id] || make_ref(), %{test: test}} end
          ]
      )

    on_exit(fn -> Tether.stop(listener) end)
    listener
  end

  defp dial(port, name, opts) do
    {:ok, client} =
      Tether.connect(
        opts ++
          [
            protocol: name,
            transport: :tcp,
            anyone: true,
            host: "127.0.0.1",
            port: port,
            hello: %{id: "c"}
          ] ++ @fast
      )

    on_exit(fn -> Tether.stop(client) end)
    client
  end

  defp connect(listener, name, opts),
    do: wait_up(dial(Tether.address(listener), name, opts))

  # A client by hand (see Tether.Test.Wire), proving nothing: the socket
  # and what the server said last.
  defp raw(port, opts), do: Wire.handshake(port, opts)

  describe "two sides speak the highest version both list" do
    test "two sides speak the highest both list, and the handler and info/1 are told", %{
      name: name
    } do
      listener = listen(name, versions: [2, 1])

      for {versions, speaks} <- [{[1], 1}, {[2], 2}, {[1, 2, 3], 2}, {[3, 2], 2}] do
        id = "speaks-#{inspect(versions)}"
        client = connect(listener, name, versions: versions, hello: %{id: id})

        assert {:ok, %{protocol: ^name, version: ^speaks, status: :up}} = Tether.info(client)
        # The server's handler is told the same, as peer.version.
        assert {:ok, {:version, ^speaks}} = Tether.call(client, :version)

        server = Tether.whereis(listener, id)
        assert {:ok, %{protocol: ^name, version: ^speaks, role: :server}} = Tether.info(server)
      end
    end

    test "two sides speak the highest version both know" do
      listener = listen("demo", versions: [1, 2])

      old = connect(listener, "demo", versions: [1], hello: %{id: "old"})
      assert {:ok, %{version: 1, protocol: "demo"}} = Tether.info(old)
      assert {:ok, {:version, 1}} = Tether.call(old, :version)

      new = connect(listener, "demo", versions: [2, 1, 3], hello: %{id: "new"})
      assert {:ok, %{version: 2}} = Tether.info(new)
      assert {:ok, {:version, 2}} = Tether.call(new, :version)

      # Version 2's grant says where; version 1 does not understand it.
      assert {:ok, {:granted, 10}} = Tether.call(new, {:grant, "a", "sjc"})

      capture_log(fn ->
        assert {:error, :not_understood} = Tether.call(old, {:grant, "a", "sjc"})
      end)

      for {_, server} <- Listening.peers(listener),
          do: assert(Peers.info(server).version in [1, 2])
    end

    test "sides at different versions connect, and speak the highest both know", %{name: name} do
      listener = listen(name, versions: [1, 2])
      client = dial(Tether.address(listener), name, versions: [2, 3])

      assert eventually(fn -> up?(client) end, 1_000)
      assert Peers.info(client).version == 2
    end

    test "a message of a version is understood only by a connection that speaks it", %{
      name: name
    } do
      listener = listen(name, versions: [1, 2])
      old = connect(listener, name, versions: [1], hello: %{id: "old"})
      new = connect(listener, name, versions: [1, 2], hello: %{id: "new"})

      capture_log(fn ->
        assert {:error, :not_understood} = Tether.call(old, {:grant, "a.example", "eu"})
      end)

      assert {:ok, {:granted, 90}} = Tether.call(new, {:grant, "a.example", "eu"})
      # What version 1 had, both still understand.
      assert {:ok, {:granted, 9}} = Tether.call(old, {:grant, "a.example"})
      assert {:ok, {:granted, 9}} = Tether.call(new, {:grant, "a.example"})
    end

    test "by hand: the welcome says the pick", %{name: name} do
      port = Tether.address(listen(name, versions: [1, 2, 5]))
      assert {_, {:ready, 1}} = raw(port, protocol: name)
      assert {_, {:ready, 2}} = raw(port, protocol: name, versions: [2, 3, 4])
      assert {_, {:ready, 5}} = raw(port, protocol: name, versions: [1, 2, 5, 9])
    end

    test "by hand: the server says the version it picked and the ones it speaks", %{name: name} do
      listener = listen(name, versions: [1, 2])
      port = Tether.address(listener)

      assert {_s, {:ready, 1}} = Wire.handshake(port, protocol: name, versions: [1])
      assert {_s, {:ready, 2}} = Wire.handshake(port, protocol: name, versions: [1, 2, 7])

      assert {_s, {:refused, :no_common_version, <<1::32, 2::32>>}} =
               Wire.handshake(port, protocol: name, versions: [7])

      assert {_s, {:refused, :wrong_protocol}} = Wire.handshake(port, protocol: "another")

      s = Wire.open(port)
      :ok = Wire.send_term(s, Wire.hello(name, [2]))

      assert {:ok,
              {:welcome, 7, <<5::32, 6::32, 7::32>>, 2, versions, <<1_048_576::32>>, _hello,
               _nonce, nil}} =
               Wire.recv_term(s)

      assert Wire.unpack(versions) == [1, 2]
    end
  end

  describe "no version in common, or another protocol" do
    test "with no version in common the client is refused, and never comes up", %{name: name} do
      listener = listen(name, versions: [1, 2])
      client = dial(Tether.address(listener), name, versions: [3], backoff_ms: {10, 30})
      ref = Tether.watch(client)
      assert_receive {:tether, ^ref, :down}

      # Refused, and refused again at each redial.
      for _ <- 1..2 do
        assert_receive {:event, [:tether, :refused],
                        %{role: :server, what: :hello, reason: :no_common_version}},
                       5_000
      end

      refute_received {:tether, ^ref, :up}
      assert {:ok, %{status: :down, version: nil}} = Tether.info(client)
      assert Tether.peers(listener) == []
    end

    test "another protocol's client is refused :wrong_protocol", %{name: name} do
      listener = listen(name)
      client = dial(Tether.address(listener), name <> "_other", backoff_ms: {10, 30})
      ref = Tether.watch(client)
      assert_receive {:tether, ^ref, :down}

      assert_receive {:event, [:tether, :refused],
                      %{role: :server, what: :hello, reason: :wrong_protocol}},
                     5_000

      refute_received {:tether, ^ref, :up}
      assert Tether.peers(listener) == []
    end

    test "no version in common, or another protocol, is refused", %{name: name} do
      port = Tether.address(listen(name, versions: [2, 3]))

      assert {_, {:refused, :no_common_version, <<2::32, 3::32>>}} =
               raw(port, protocol: name, versions: [1, 4])

      assert_receive {:event, [:tether, :refused], %{what: :hello, reason: :no_common_version}}
      assert {_, {:refused, :wrong_protocol}} = raw(port, protocol: "other", versions: [2])
      assert_receive {:event, [:tether, :refused], %{what: :hello, reason: :wrong_protocol}}

      # A real client with nothing in common stays down.
      peer = dial(port, name, versions: [1])

      assert_receive {:event, [:tether, :refused], %{what: :hello, reason: :no_common_version}},
                     2_000

      assert Peers.info(peer).status == :down
      assert {:ok, %{version: nil}} = Tether.info(peer)
    end

    test "by hand: versions that are not one to 32 of them, positive and ascending, are no hello",
         %{name: name} do
      listener = listen(name, versions: [1, 2])
      port = Tether.address(listener)
      nonce = :crypto.strong_rand_bytes(32)

      for versions <- [
            <<>>,
            <<1::32, 1::32>>,
            <<2::32, 1::32>>,
            <<0::32>>,
            <<1::32, 0>>,
            <<0x80000000::32>>,
            Wire.pack(Enum.to_list(1..33)),
            [1],
            1
          ] do
        assert {_s, {:refused, :not_a_hello}} =
                 Wire.handshake(port,
                   first: {:hello, <<5::32>>, name, versions, <<1_048_576::32>>, nonce}
                 ),
               inspect(versions)
      end

      # 32 of them is the most, and is taken.
      assert {_s, {:ready, 2}} =
               Wire.handshake(port, protocol: name, versions: Enum.to_list(1..32))

      # The revision before this one, an integer where the list is, is no hello.
      assert {_s, {:refused, :not_a_hello}} =
               Wire.handshake(port, first: {:hello, 4, name, <<0::128>>, nonce})
    end

    test "versions: and protocol: are checked" do
      base = [transport: :tcp, anyone: true, host: "127.0.0.1", port: 1]

      assert_raise ArgumentError, ~r/missing option protocol:/, fn ->
        Tether.Options.validate!(base, :client)
      end

      for bad <- [[], [0], [1, 1], ["1"], 1, Enum.to_list(1..33)] do
        assert_raise ArgumentError, ~r/versions:/, fn ->
          Tether.Options.validate!([protocol: "demo", versions: bad] ++ base, :client)
        end
      end

      assert %{protocol: "Coffee.Protocol", versions: [1, 2, 3]} =
               Tether.Options.validate!(
                 [protocol: Coffee.Protocol, versions: [3, 1, 2]] ++ base,
                 :client
               )
    end
  end

  describe "a server that picks another version than the highest in common" do
    # A server by hand: reads the hello, and welcomes with `version` and
    # `versions` (as bytes), unproven.
    defp by_hand(version, versions) do
      {:ok, l} = :gen_tcp.listen(0, [:binary, packet: 4, active: false, ip: {127, 0, 0, 1}])
      {:ok, port} = :inet.port(l)
      test = self()

      pid =
        spawn_link(fn ->
          {:ok, s} = :gen_tcp.accept(l)

          {:ok, {:hello, <<5::32, 6::32, 7::32>>, _name, said, <<1_048_576::32>>, _nonce}} =
            Wire.recv_term(s, 5_000)

          welcome =
            {:welcome, 5, <<5::32>>, version, versions, <<1_048_576::32>>,
             :erlang.term_to_binary(%{}), :crypto.strong_rand_bytes(32), nil}

          :ok = Wire.send_term(s, welcome)
          # What the client does next: nothing but close.
          send(test, {:by_hand, Wire.unpack(said), :gen_tcp.recv(s, 0, 5_000)})

          receive do
            :close -> :ok
          end
        end)

      on_exit(fn -> send(pid, :close) end)
      port
    end

    defp client(port, name, versions) do
      opts = [
        protocol: name,
        versions: versions,
        transport: :tcp,
        anyone: true,
        host: "127.0.0.1",
        port: port
      ]

      {:ok, t} = Tether.Transport.connect(:tcp, "127.0.0.1", port, opts, 1_000)
      Tether.Handshake.client(t, opts, %{id: "c"}, "run")
    end

    test "is refused :wrong_version, and is sent nothing more", %{name: name} do
      for {version, theirs} <- [
            # An older one than the newest both speak: a downgrade.
            {1, [1, 2]},
            # One the client never said.
            {3, [1, 2, 3]},
            # One the server itself doesn't list.
            {2, [1]},
            {0, [1, 2]},
            {-1, [1, 2]}
          ] do
        port = by_hand(version, Wire.pack(theirs))
        assert {:error, :wrong_version} = client(port, name, [1, 2]), inspect({version, theirs})
        assert_receive {:by_hand, [1, 2], {:error, :closed}}, 5_000
      end
    end

    test "is taken when it is the highest in common", %{name: name} do
      port = by_hand(2, Wire.pack([1, 2, 3]))
      task = Task.async(fn -> client(port, name, [1, 2]) end)
      # The client goes on: its proof comes next.
      assert_receive {:by_hand, [1, 2], {:ok, proof}}, 5_000
      assert {:proof, nil, _bytes} = :erlang.binary_to_term(proof)
      Task.shutdown(task, :brutal_kill)
    end

    test "with a list that is not ascending, or is empty, is no welcome", %{name: name} do
      for theirs <- [<<2::32, 1::32>>, <<1::32, 1::32>>, <<0::32>>] do
        port = by_hand(1, theirs)
        assert {:error, :not_a_welcome} = client(port, name, [1, 2]), inspect(theirs)
        assert_receive {:by_hand, [1, 2], {:error, :closed}}, 5_000
      end
    end

    test "leaves a real client down", %{name: name} do
      port = by_hand(1, Wire.pack([1, 2]))
      client = dial(port, name, versions: [1, 2], backoff_ms: {5_000, 5_000})
      ref = Tether.watch(client)
      assert_receive {:tether, ^ref, :down}
      assert_receive {:by_hand, [1, 2], {:error, :closed}}, 5_000
      refute_received {:tether, ^ref, :up}
      assert {:ok, %{status: :down, version: nil}} = Tether.info(client)
    end

    test "a server that picks a version that is not the highest in common is not believed" do
      {:ok, fake} = :gen_tcp.listen(0, [:binary, packet: 4, active: false, reuseaddr: true])
      {:ok, port} = :inet.port(fake)
      client = dial(port, "demo", versions: [1, 2])

      for {pick, theirs} <- [{1, [1, 2]}, {3, [1, 2, 3]}, {2, [1]}] do
        {:ok, s} = :gen_tcp.accept(fake, 2_000)

        {:ok, {:hello, <<5::32, 6::32, 7::32>>, "demo", _, <<1_048_576::32>>, _}} =
          Wire.recv_term(s)

        welcome =
          {:welcome, 5, <<5::32>>, pick, Wire.pack(theirs), <<1_048_576::32>>,
           :erlang.term_to_binary(%{}), :crypto.strong_rand_bytes(32), nil}

        :ok = Wire.send_term(s, welcome)
        assert {:error, :closed} = :gen_tcp.recv(s, 0, 1_000)
        refute Peers.info(client).status == :up
      end
    end
  end

  describe "a handshake revision neither end shares" do
    test "a server with no revision in common is a failed dial, and the log says once which end to upgrade" do
      {:ok, l} = :gen_tcp.listen(0, [:binary, packet: 4, active: false, ip: {127, 0, 0, 1}])
      {:ok, port} = :inet.port(l)
      test = self()

      # A server of a later build, by hand: it speaks revision 8 alone,
      # and says so to every dial.
      server =
        spawn_link(fn ->
          for n <- 1..3 do
            {:ok, s} = :gen_tcp.accept(l)
            {:ok, {:hello, <<5::32, 6::32, 7::32>>, "wire", _, _, _}} = Wire.recv_term(s, 5_000)
            :ok = Wire.send_term(s, {:refused, :handshake, Wire.pack([8])})
            send(test, {:refused, n})
          end
        end)

      log =
        capture_log(fn ->
          {:ok, c} =
            Tether.connect(
              protocol: "wire",
              transport: :tcp,
              anyone: true,
              host: "127.0.0.1",
              port: port,
              hello: %{id: "c"},
              backoff_ms: {10, 30}
            )

          for n <- 1..3, do: assert_receive({:refused, ^n}, 5_000)
          assert {:ok, %{status: :down}} = Tether.info(c)
          Tether.stop(c)
        end)

      said =
        "no handshake revision in common: this side speaks 5, 6, 7, the server speaks 8. " <>
          "This side is the older: upgrade it"

      assert [_, _] = String.split(log, said), "said once, in: #{log}"
      Process.unlink(server)
      Process.exit(server, :kill)
    end
  end
end
