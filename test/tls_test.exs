defmodule Tether.TlsTest do
  @moduledoc """
  TLS, the link Tether uses unless told otherwise. A shared secret is
  all it takes: the listener makes its own certificate, and the secret,
  tied to the TLS session, proves each end. Certificates checked the
  usual way work too. Either end refuses to start with no way to know
  the other, only TLS 1.3 is spoken, and strangers who open a connection
  and never start TLS hold up nobody else.
  """
  # Every test starts its own listener on port 0 and its own clients; the
  # certificates in test/support/tls are only read.
  use ExUnit.Case, async: true
  @moduletag :capture_log

  import ExUnit.CaptureLog
  import Tether.Test.Helpers

  alias Tether.Test.{Greeter, Listening, ServerHandler}
  alias Tether.Transport

  @secret String.duplicate("s", 32)
  @tls Path.expand("support/tls", __DIR__)

  defp server_tls, do: [certfile: ~c"#{@tls}/cert.pem", keyfile: ~c"#{@tls}/key.pem"]
  defp client_tls, do: [verify: :verify_peer, cacertfile: ~c"#{@tls}/ca.pem"]

  defp listen(opts) do
    Tether.listen(
      Keyword.merge(
        [
          protocol: "greeting",
          handler: Greeter,
          transport: :tls,
          ip: "127.0.0.1",
          port: 0,
          hello: %{site: "here"},
          authenticate: fn hello -> {:ok, hello.id, %{tier: :paid}} end
        ],
        opts
      )
    )
  end

  defp connect(listener, opts) do
    Tether.connect(
      Keyword.merge(
        [
          protocol: "greeting",
          transport: :tls,
          host: "127.0.0.1",
          port: Tether.address(listener),
          hello: %{id: "runner"}
        ],
        opts
      )
    )
  end

  # :up, {:down, why}, or :nothing if neither is heard in 1.5 seconds.
  defp up(peer) do
    peer_ref = Tether.watch(peer)

    receive do
      {:tether, ^peer_ref, :up} -> :up
      {:tether, ^peer_ref, {:down, why}} -> {:down, why}
    after
      1_500 -> :nothing
    end
  end

  # Whether a client that checks the listener's certificate comes up and
  # is answered.
  defp served?(listener) do
    {:ok, peer} =
      connect(listener,
        host: "localhost",
        socket: client_tls(),
        hello: %{id: "honest"},
        backoff_ms: {20, 100}
      )

    eventually(fn -> up?(peer) end) &&
      Tether.call(peer, :me) == {:ok, {:you, "honest", :paid}}
  end

  # Refused options raise in the caller; a refusal that needs the started
  # process is its start's error.
  defp start_error(fun) do
    Process.flag(:trap_exit, true)

    case (try do
            fun.()
          rescue
            error in ArgumentError -> {:error, {error, __STACKTRACE__}}
          end) do
      {:error, {%ArgumentError{message: message}, _}} -> {:argument, message}
      {:error, {{%ArgumentError{message: message}, _}, _}} -> {:argument, message}
      {:ok, pid} -> {:started, pid}
      other -> other
    end
  end

  describe "a secret is all it takes" do
    test "a secret is all it takes: no certificate on either side" do
      {:ok, listener} = listen(secret: @secret)
      {:ok, peer} = connect(listener, secret: @secret)
      assert up(peer) == :up
      assert {:ok, {:you, "runner", :paid}} = Tether.call(peer, :me)
      assert {:ok, %{link: :tls}} = Tether.info(peer)
    end

    test "what goes over the wire is TLS 1.3, not the frames" do
      {:ok, listener} = listen(secret: @secret)

      {:ok, plain} =
        :gen_tcp.connect(~c"127.0.0.1", Tether.address(listener), [:binary, active: false])

      # A plain Tether hello is no TLS record: the listener answers with an alert, or closes.
      :ok = :gen_tcp.send(plain, <<0, 0, 0, 5, "hello">>)

      case :gen_tcp.recv(plain, 0, 2_000) do
        {:ok, <<21, _::binary>>} -> :ok
        {:error, :closed} -> :ok
        other -> flunk("expected a TLS alert or a close, got #{inspect(other)}")
      end
    end

    test "the wrong secret gets nowhere" do
      {:ok, listener} = listen(secret: @secret)
      {:ok, peer} = connect(listener, secret: String.duplicate("x", 32))
      refute up(peer) == :up
      refute Tether.Test.Peers.info(peer).status == :up
    end

    test "each listener makes its own certificate, and the client is shown it" do
      test = self()
      {:ok, one} = listen(secret: @secret)
      {:ok, two} = listen(secret: @secret)

      for listener <- [one, two] do
        {:ok, peer} =
          connect(listener,
            secret: @secret,
            authenticate: fn _hello, identity ->
              send(test, {:saw, identity.certificate})
              :ok
            end
          )

        assert up(peer) == :up
      end

      assert_received {:saw, first}
      assert_received {:saw, second}
      assert is_binary(first) and is_binary(second) and first != second
    end

    test "over TLS, one in the middle can't use a handshake it relays" do
      # The client doesn't check certificates, so the one in the middle
      # can end its TLS. What it can't do is carry the client's proofs
      # into its own TLS session with the real server.
      {:ok, listener} = listen(secret: @secret, socket: server_tls())
      real = Tether.address(listener)

      {:ok, fake} =
        :ssl.listen(0, [:binary, packet: 4, active: false, reuseaddr: true] ++ server_tls())

      {:ok, {_, port}} = :ssl.sockname(fake)
      test = self()

      spawn_link(fn ->
        {:ok, c} = :ssl.transport_accept(fake, 5_000)
        {:ok, c} = :ssl.handshake(c, 5_000)

        {:ok, up} =
          :ssl.connect(~c"127.0.0.1", real, [
            :binary,
            packet: 4,
            active: false,
            verify: :verify_none
          ])

        relay = fn from, to ->
          case :ssl.recv(from, 0, 2_000) do
            {:ok, f} -> :ssl.send(to, f) && {:ok, :erlang.binary_to_term(f)}
            error -> error
          end
        end

        hello = relay.(c, up)
        welcome = relay.(up, c)
        proof = relay.(c, up)
        send(test, {:relayed, hello, welcome, proof})
      end)

      {:ok, client} =
        Tether.connect(
          protocol: "greeting",
          transport: :tls,
          host: "127.0.0.1",
          port: port,
          socket: [verify: :verify_none],
          secret: @secret,
          hello: %{id: "node-1"}
        )

      assert_receive {:relayed, {:ok, {:hello, <<5::32, 6::32, 7::32>>, _, _, _, _}},
                      {:ok, {:welcome, _, _, _, _, _, _, _, _}}, proof},
                     3_000

      # The client found the server's proof didn't hold for its own TLS
      # session, and closed without sending its hello or a proof.
      assert {:error, _} = proof
      refute Tether.Test.Peers.info(client).status == :up
    end
  end

  describe "with no transport: said" do
    test "it is TLS, and a secret is all it takes" do
      {:ok, listener} =
        Tether.listen(
          protocol: "greeting",
          handler: Greeter,
          ip: "127.0.0.1",
          port: 0,
          secret: @secret,
          hello: %{site: "here"},
          authenticate: fn hello -> {:ok, hello.id, %{tier: :paid}} end
        )

      {:ok, peer} =
        Tether.connect(
          protocol: "greeting",
          host: "127.0.0.1",
          port: Tether.address(listener),
          secret: @secret,
          hello: %{id: "runner"}
        )

      assert up(peer) == :up
      assert Tether.Test.Peers.info(peer).link == :tls
      assert {:ok, {:you, "runner", :paid}} = Tether.call(peer, :me)
    end

    test "with no secret either, starting is refused, naming secret:" do
      Process.flag(:trap_exit, true)

      assert %ArgumentError{message: message} =
               assert_raise(ArgumentError, fn ->
                 Tether.listen(protocol: "greeting", handler: Greeter, port: 0)
               end)

      assert message =~ "secret:"

      assert %ArgumentError{message: message} =
               assert_raise(ArgumentError, fn ->
                 Tether.connect(
                   protocol: "greeting",
                   host: "127.0.0.1",
                   port: 1,
                   hello: %{id: "runner"}
                 )
               end)

      assert message =~ "secret:"
    end
  end

  describe "starting needs a way to know the other end" do
    test "with neither a secret nor a certificate to check, a client is refused at start" do
      Process.flag(:trap_exit, true)

      assert %ArgumentError{message: message} =
               assert_raise(ArgumentError, fn ->
                 Tether.connect(
                   protocol: "greeting",
                   transport: :tls,
                   host: "127.0.0.1",
                   port: 1,
                   hello: %{id: "runner"}
                 )
               end)

      assert message =~ "secret:"
    end

    test "with neither, a listener is refused at start" do
      Process.flag(:trap_exit, true)
      assert %ArgumentError{message: message} = assert_raise(ArgumentError, fn -> listen([]) end)
      assert message =~ "secret:"
    end

    test "a listener with only a certificate of its own, no secret, is refused" do
      assert {:argument, message} =
               start_error(fn ->
                 Tether.listen(
                   protocol: "greeting",
                   handler: Greeter,
                   port: 0,
                   socket: [certfile: "#{@tls}/cert.pem", keyfile: "#{@tls}/key.pem"]
                 )
               end)

      assert message =~ "anyone: true"
    end

    test "a client that checks nothing (verify_none, or its own verify_fun) is refused" do
      assert {:argument, _} =
               start_error(fn ->
                 Tether.connect(
                   protocol: "greeting",
                   host: "127.0.0.1",
                   port: 1,
                   socket: [verify: :verify_none]
                 )
               end)

      assert {:argument, _} =
               start_error(fn ->
                 Tether.connect(
                   protocol: "greeting",
                   host: "127.0.0.1",
                   port: 1,
                   socket: [
                     cacertfile: "#{@tls}/ca.pem",
                     verify_fun: {fn _, _, s -> {:valid, s} end, nil}
                   ]
                 )
               end)
    end

    # Checked against the authority and not against the name dialed, any
    # certificate that authority issued would pass as the server.
    test "a client that checks the authority but not the server's name is refused" do
      for unnamed <- [
            [server_name_indication: :disable],
            [customize_hostname_check: [match_fun: fn _, _ -> true end]]
          ] do
        assert {:argument, message} =
                 start_error(fn ->
                   Tether.connect(
                     protocol: "greeting",
                     host: "127.0.0.1",
                     port: 1,
                     socket: [cacertfile: "#{@tls}/ca.pem"] ++ unnamed
                   )
                 end)

        assert message =~ "anyone: true"
      end
    end

    test "a listener that asks for client certificates and takes any (its own verify_fun) is refused" do
      assert {:argument, message} =
               start_error(fn ->
                 Tether.listen(
                   protocol: "greeting",
                   port: 0,
                   socket: [
                     certfile: "#{@tls}/cert.pem",
                     keyfile: "#{@tls}/key.pem",
                     cacertfile: "#{@tls}/ca.pem",
                     verify: :verify_peer,
                     fail_if_no_peer_cert: true,
                     verify_fun: {fn _, _, s -> {:valid, s} end, nil}
                   ]
                 )
               end)

      assert message =~ "anyone: true"
    end

    test "what does authenticate starts: client certificates asked for, a CA to check, anyone: true" do
      assert {:started, l} =
               start_error(fn ->
                 Tether.listen(
                   protocol: "greeting",
                   handler: Greeter,
                   port: 0,
                   ip: "127.0.0.1",
                   socket: [
                     certfile: "#{@tls}/cert.pem",
                     keyfile: "#{@tls}/key.pem",
                     cacertfile: "#{@tls}/ca.pem",
                     verify: :verify_peer,
                     fail_if_no_peer_cert: true
                   ]
                 )
               end)

      Tether.stop(l)

      assert {:started, l} =
               start_error(fn ->
                 Tether.listen(
                   protocol: "greeting",
                   handler: Greeter,
                   port: 0,
                   ip: "127.0.0.1",
                   anyone: true,
                   socket: [certfile: "#{@tls}/cert.pem", keyfile: "#{@tls}/key.pem"]
                 )
               end)

      Tether.stop(l)

      assert {:started, c} =
               start_error(fn ->
                 Tether.connect(
                   protocol: "greeting",
                   host: "localhost",
                   port: 1,
                   socket: [cacertfile: "#{@tls}/ca.pem"]
                 )
               end)

      Tether.stop(c)

      assert {:started, c} =
               start_error(fn ->
                 Tether.connect(
                   protocol: "greeting",
                   host: "127.0.0.1",
                   port: 1,
                   anyone: true,
                   socket: [verify: :verify_none]
                 )
               end)

      Tether.stop(c)
    end
  end

  describe "checked certificates" do
    test "a client that checks the certificate is served" do
      {:ok, listener} = listen(anyone: true, socket: server_tls())
      assert served?(listener)
    end

    test "a client that does not trust the certificate is not" do
      {:ok, listener} = listen(anyone: true, socket: server_tls())

      {:ok, peer} =
        connect(listener,
          anyone: true,
          host: "localhost",
          socket: [verify: :verify_peer, cacerts: []]
        )

      assert never(fn -> up?(peer) end, 300)
      assert Tether.Test.Peers.info(peer).status == :down
    end
  end

  describe "connections that never start TLS" do
    test "a port scan (connect, then close) does not stop it accepting" do
      {:ok, listener} = listen(anyone: true, socket: server_tls())
      port = Tether.address(listener)

      for _ <- 1..5 do
        {:ok, s} = :gen_tcp.connect(~c"127.0.0.1", port, [:binary])
        :gen_tcp.close(s)
      end

      assert eventually(fn -> match?({:ok, %{accepted: 5}}, Tether.listener_info(listener)) end)
      assert Process.alive?(listener)
      assert served?(listener)
    end

    test "connections that never start TLS do not hold up anyone else" do
      {:ok, listener} = listen(anyone: true, socket: server_tls())
      port = Tether.address(listener)

      idle =
        for _ <- 1..20 do
          {:ok, s} = :gen_tcp.connect(~c"127.0.0.1", port, [:binary])
          s
        end

      assert served?(listener)
      Enum.each(idle, &:gen_tcp.close/1)
    end

    test "a connection that never starts TLS is closed after the hello timeout" do
      {:ok, listener} = listen(anyone: true, socket: server_tls())

      {:ok, s} =
        :gen_tcp.connect(~c"127.0.0.1", Tether.address(listener), [:binary, active: false])

      assert {:error, :closed} = :gen_tcp.recv(s, 0, 7_000)
    end

    test "one idle TCP connection to a TLS listener does not stop it accepting others" do
      {server_tls, client_tls} = generated_tls()

      {:ok, listener} =
        listen(protocol: "demo", handler: ServerHandler, anyone: true, socket: server_tls)

      # Opens TCP and never starts the TLS handshake.
      {:ok, _idle} =
        :gen_tcp.connect(~c"127.0.0.1", Tether.address(listener), [:binary, active: false])

      assert eventually(fn -> match?({:ok, %{accepted: 1}}, Tether.listener_info(listener)) end)

      {:ok, peer} =
        connect(listener,
          protocol: "demo",
          handler: Tether.Test.ClientHandler,
          # It checks no certificate (verify_none): what this is about is the
          # idle connection, not who answers.
          anyone: true,
          socket: client_tls,
          assigns: %{test: self()},
          heartbeat_ms: 100,
          dead_after_ms: 2_000,
          backoff_ms: {10, 30}
        )

      assert eventually(fn -> Tether.Test.Peers.info(peer).status == :up end, 2_000)
    end
  end

  describe "frames over TLS" do
    test "over TLS too, a frame over max_frame ends the connection" do
      {:ok, listener} = listen(anyone: true, max_frame_bytes: 1_000, socket: server_tls())

      {:ok, client} =
        connect(listener,
          host: "localhost",
          hello: %{id: "honest"},
          socket: client_tls(),
          backoff_ms: {5_000, 5_000}
        )

      assert eventually(fn -> up?(client) end)
      client_ref = Tether.watch(client)
      assert_receive {:tether, ^client_ref, :up}

      # Under the cap: fine. Over it, as one frame (written on the
      # client's socket by hand): the server closes the connection.
      assert {:ok, {:you, "honest", :paid}} = Tether.call(client, :me)

      capture_log(fn ->
        send_raw_over(client, {:cast, 1, {:shout, String.duplicate("x", 5_000)}})
      end)

      assert_receive {:tether, ^client_ref, :down}, 2_000
    end
  end

  describe "TLS 1.3 only" do
    test "a stranger offering only TLS 1.2 is turned away by TLS, and nothing raises" do
      {:ok, listener} = listen(secret: @secret, socket: server_tls())

      log =
        capture_log(fn ->
          result =
            :ssl.connect(~c"127.0.0.1", Tether.address(listener), [
              :binary,
              packet: 4,
              active: false,
              verify: :verify_none,
              versions: [:"tlsv1.2"]
            ])

          send(self(), {:result, result})

          # The server's peer for that connection has ended, and so has
          # said whatever it was going to.
          assert eventually(fn ->
                   match?(
                     {:ok, %{accepted: 1, handshakes: 0, peers: 0}},
                     Tether.listener_info(listener)
                   )
                 end)
        end)

      assert_received {:result, {:error, {:tls_alert, {:protocol_version, _}}}}
      refute log =~ "MatchError"
    end

    test "a client asking for TLS 1.2 is refused at start, with a reason" do
      assert_raise ArgumentError, ~r/TLS 1.3 only/, fn ->
        Transport.private!(
          :tls,
          "example.com",
          [socket: [verify: :verify_none, versions: [:"tlsv1.2"]]],
          :client
        )
      end

      assert :ok =
               Transport.private!(
                 :tls,
                 "example.com",
                 [secret: String.duplicate("s", 32), socket: [versions: [:"tlsv1.3"]]],
                 :client
               )
    end

    # OTP's :ssl takes the last versions: given, so a second one would
    # get a TLS 1.2 session past a check that read only the first.
    test "a second versions: in socket: is refused at start" do
      sneaky = [verify: :verify_none, versions: [:"tlsv1.3"], versions: [:"tlsv1.2"]]

      assert_raise ArgumentError, ~r/TLS 1.3 only/, fn ->
        Transport.private!(:tls, "example.com", [socket: sneaky], :client)
      end
    end

    test "a listener given a second versions: doesn't start" do
      sneaky = server_tls() ++ [versions: [:"tlsv1.3"], versions: [:"tlsv1.2", :"tlsv1.3"]]
      Process.flag(:trap_exit, true)

      {result, _log} =
        with_log(fn ->
          Listening.start(
            [protocol: "demo", handler: ServerHandler, port: 0, transport: :tls, socket: sneaky] ++
              [secret: @secret]
          )
        end)

      assert {:error, {%ArgumentError{message: "Tether speaks TLS 1.3 only" <> _}, _}} = result
    end

    test "a client given a second versions: doesn't start" do
      sneaky = [verify: :verify_none, versions: [:"tlsv1.3"], versions: [:"tlsv1.2"]]

      {result, _log} =
        with_log(fn ->
          GenServer.start(Tether.Peer,
            protocol: "demo",
            host: "127.0.0.1",
            port: 1,
            transport: :tls,
            socket: sneaky,
            secret: @secret
          )
        end)

      assert {:error, {%ArgumentError{message: "Tether speaks TLS 1.3 only" <> _}, _}} = result
    end
  end

  # A server and a client certificate made for the test, the client
  # checking none.
  defp generated_tls do
    %{server_config: server, client_config: client} =
      :public_key.pkix_test_data(%{
        server_chain: %{
          root: [key: {:rsa, 2048, 17}],
          intermediates: [],
          peer: [key: {:rsa, 2048, 17}]
        },
        client_chain: %{
          root: [key: {:rsa, 2048, 17}],
          intermediates: [],
          peer: [key: {:rsa, 2048, 17}]
        }
      })

    {server, Keyword.merge(client, verify: :verify_none)}
  end

  # Writes an envelope on the client's own socket, by hand. The client's
  # transport is in its state; no public function gives it.
  defp send_raw_over(client, envelope) do
    %{transport: t} = :sys.get_state(client)
    :ok = Transport.send(t, Tether.Codec.frame(envelope))
  end
end
