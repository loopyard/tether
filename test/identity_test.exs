defmodule Tether.IdentityTest do
  @moduledoc """
  Who the other end is. With `identity:` each machine has a certificate
  from one authority, and each end is who its certificate says, not who
  its hello says. `authenticate:` decides who may connect: it is given
  the hello and what the link knows of the other end (over TLS, the
  certificate it showed), and one that raises, throws or takes too long
  refuses the client and nothing else.
  """
  use ExUnit.Case, async: true

  @moduletag :capture_log

  import ExUnit.CaptureLog
  import Tether.Test.Helpers

  alias Tether.Authority
  alias Tether.Test.{Greeter, Listening, ServerHandler, Wire}
  alias Tether.Transport

  @tls Path.expand("support/tls", __DIR__)

  # A greeting listener over TLS, its authenticate naming the client by
  # its certificate. The caller's options first, so they win.
  defp listen(opts) do
    Tether.listen(
      opts ++
        [
          protocol: "greeting",
          handler: Greeter,
          transport: :tls,
          ip: "127.0.0.1",
          port: 0,
          hello: %{site: "here"},
          authenticate: fn _hello, identity -> {:ok, identity.name, %{tier: :paid}} end
        ]
    )
  end

  # `{:up, peer}`, or `{:not_up, peer}` if it isn't up within 1.5 seconds.
  # A client with an identity means the server "hq", unless a test says.
  defp connect(listener, opts) do
    {:ok, peer} =
      Tether.connect(
        opts ++
          pin(opts) ++
          [
            protocol: "greeting",
            transport: :tls,
            host: "127.0.0.1",
            port: Tether.address(listener),
            hello: %{id: "whatever I say"}
          ]
      )

    peer_ref = Tether.watch(peer)

    receive do
      {:tether, ^peer_ref, :up} -> {:up, peer}
    after
      1_500 -> {:not_up, peer}
    end
  end

  defp pin(opts), do: if(Keyword.has_key?(opts, :identity), do: [server: "hq"], else: [])

  # A plain TCP listener of the protocol "demo", for tests of the
  # handshake that speak it by hand; gives its port.
  defp demo_listener(opts) do
    defaults = [protocol: "demo", handler: ServerHandler, transport: :tcp, anyone: true, port: 0]
    listener = start_supervised!({Tether.Listener, opts ++ defaults}, id: make_ref())
    Tether.address(listener)
  end

  describe "a certificate for each machine, over a real connection" do
    setup do
      authority = Authority.new("coffee")

      %{
        authority: authority,
        hq: Authority.issue(authority, "hq", :server),
        shop: Authority.issue(authority, "main-street")
      }
    end

    test "no secret: each end is who its certificate says, not who it says", context do
      test = self()
      {:ok, listener} = listen(identity: context.hq)

      {:up, peer} =
        connect(listener,
          identity: context.shop,
          authenticate: fn _hello, identity ->
            send(test, {:server_is, identity.name})
            :ok
          end
        )

      assert_received {:server_is, "hq"}
      assert {:ok, {:you, "main-street", :paid}} = Tether.call(peer, :me)
      assert is_pid(Tether.Test.Listening.whereis(listener, "main-street"))
    end

    test "a machine with no certificate, or one from another root, gets nowhere", context do
      {:ok, listener} = listen(identity: context.hq)
      stranger = Authority.issue(Authority.new("coffee"), "main-street")

      assert {:not_up, _} = connect(listener, identity: stranger)
      assert {:not_up, _} = connect(listener, secret: String.duplicate("s", 32))
      assert Tether.peers(listener) == []
    end

    test "a client names the server it means; another server of the same root is refused",
         context do
      branch = Authority.issue(context.authority, "branch", :server)
      {:ok, listener} = listen(identity: branch)

      assert {:not_up, peer} = connect(listener, identity: context.shop)
      assert {:ok, %{dial_error: :wrong_server}} = Tether.info(peer)

      assert {:up, _} = connect(listener, identity: context.shop, server: "branch")
      assert {:up, _} = connect(listener, identity: context.shop, server: :any)
    end

    test "a client with an identity and no server:, or server: without an identity, is refused at start",
         context do
      Process.flag(:trap_exit, true)
      {:ok, listener} = listen(identity: context.hq)
      port = Tether.address(listener)
      base = [protocol: "greeting", host: "127.0.0.1", port: port]

      assert %ArgumentError{message: "identity: needs server:" <> _} =
               assert_raise(ArgumentError, fn ->
                 Tether.connect([identity: context.shop] ++ base)
               end)

      assert %ArgumentError{message: "server: names the server" <> _} =
               assert_raise(ArgumentError, fn ->
                 Tether.connect([secret: String.duplicate("s", 32), server: "hq"] ++ base)
               end)

      assert %ArgumentError{message: "server: must be" <> _} =
               assert_raise(ArgumentError, fn ->
                 Tether.connect([identity: context.shop, server: ""] ++ base)
               end)

      assert %ArgumentError{message: "server: is not an option of a listener"} =
               assert_raise(ArgumentError, fn -> listen(identity: context.hq, server: "hq") end)
    end

    test "a listener given identity: as a function shows a renewed certificate from the next connection",
         context do
      test = self()
      {:ok, keys} = Agent.start_link(fn -> context.hq end)
      {:ok, listener} = listen(identity: fn -> Agent.get(keys, & &1) end)

      seen = fn _hello, identity ->
        send(test, {:server_showed, identity.fingerprint})
        :ok
      end

      assert {:up, first} = connect(listener, identity: context.shop, authenticate: seen)
      old = Authority.fingerprint(context.hq.certificate)
      assert_received {:server_showed, ^old}

      renewed = Authority.issue(context.authority, "hq", :server)
      Agent.update(keys, fn _ -> renewed end)
      airport = Authority.issue(context.authority, "airport")
      assert {:up, _} = connect(listener, identity: airport, authenticate: seen)
      new = Authority.fingerprint(renewed.certificate)
      assert_received {:server_showed, ^new}

      assert {:ok, {:you, "main-street", :paid}} = Tether.call(first, :me)
    end

    test "a client's certificate is refused as a server's", context do
      # A shop answering as headquarters, with the certificate it was given:
      # said through socket:, since identity: would refuse it at start.
      impostor = Authority.issue(context.authority, "hq")

      {:ok, listener} =
        listen(
          secret: String.duplicate("s", 32),
          socket: [
            certs_keys: [%{cert: impostor.certificate, key: {:ECPrivateKey, impostor.key}}]
          ]
        )

      assert {:not_up, _} =
               connect(listener, identity: context.shop, secret: String.duplicate("s", 32))
    end

    test "a root is changed with nothing stopping: both trusted, then machines move one at a time",
         context do
      new = Authority.new("coffee")
      old_root = context.authority.certificate
      # 1. Everyone trusts both roots; certificates are still the old root's.
      {:ok, listener} = listen(identity: Authority.trust(context.hq, new.certificate))

      assert {:up, _} =
               connect(listener, identity: Authority.trust(context.shop, new.certificate))

      # 2. A machine moves to the new root, and still reaches a server on the old.
      moved = new |> Authority.issue("airport") |> Authority.trust(old_root)
      assert {:up, airport} = connect(listener, identity: moved)
      assert {:ok, {:you, "airport", :paid}} = Tether.call(airport, :me)

      # 3. The server moves; machines on either root reach it.
      new_hq = new |> Authority.issue("hq", :server) |> Authority.trust(old_root)
      {:ok, listener} = listen(identity: new_hq)
      assert {:up, _} = connect(listener, identity: moved)

      assert {:up, _} =
               connect(listener, identity: Authority.trust(context.shop, new.certificate))

      # 4. The old root is dropped: what it issued is no longer taken.
      {:ok, listener} = listen(identity: Authority.issue(new, "hq", :server))
      assert {:up, _} = connect(listener, identity: Authority.issue(new, "airport"))

      assert {:not_up, _} =
               connect(listener, identity: Authority.trust(context.shop, new.certificate))
    end

    test "an identity issued for the other role, or mixed with socket: certificates, is refused at start",
         context do
      Process.flag(:trap_exit, true)

      assert %ArgumentError{message: "identity: was not issued for a server" <> _} =
               assert_raise(ArgumentError, fn -> listen(identity: context.shop) end)

      assert %ArgumentError{message: "identity: sets the certificates" <> _} =
               assert_raise(ArgumentError, fn ->
                 listen(identity: context.hq, socket: [cacertfile: "ca.pem"])
               end)

      assert %ArgumentError{message: "identity: takes what" <> _} =
               assert_raise(ArgumentError, fn -> listen(identity: :hq) end)
    end

    test "one certificate of a machine's can be told from another, and refused alone", context do
      renewed = Authority.issue(context.authority, "main-street")
      leaked = Authority.fingerprint(context.shop.certificate)
      assert leaked != Authority.fingerprint(renewed.certificate)

      {:ok, listener} =
        listen(
          identity: context.hq,
          authenticate: fn _hello, %{name: "main-street", fingerprint: print} ->
            if print == leaked, do: {:error, :revoked}, else: {:ok, "main-street"}
          end
        )

      assert {:not_up, _} = connect(listener, identity: context.shop)
      assert {:up, _} = connect(listener, identity: renewed)
    end

    test "an identity over a link that shows no certificates is refused at start", context do
      Process.flag(:trap_exit, true)

      assert %ArgumentError{message: "identity: needs transport: :tls" <> _} =
               assert_raise(ArgumentError, fn ->
                 listen(identity: context.hq, transport: :tcp, anyone: true)
               end)

      assert %ArgumentError{message: "identity: sets the certificates" <> _} =
               assert_raise(ArgumentError, fn ->
                 listen(identity: context.hq, socket: [partial_chain: fn _ -> :unknown_ca end])
               end)
    end

    test "a machine's private key is not shown in its connection's state", context do
      {:ok, listener} = listen(identity: context.hq)
      {:up, peer} = connect(listener, identity: context.shop)
      refute :erlang.term_to_binary(:sys.get_status(peer)) =~ context.shop.key
      server = Tether.Test.Listening.whereis(listener, "main-street")
      refute :erlang.term_to_binary(:sys.get_status(server)) =~ context.hq.key
    end

    test "without an identity of our own, a certificate's name is not offered", context do
      test = self()

      {:ok, listener} =
        listen(secret: String.duplicate("s", 32), authenticate: fn hello -> {:ok, hello.id} end)

      {:up, _peer} =
        connect(listener,
          secret: String.duplicate("s", 32),
          authenticate: fn _hello, identity ->
            send(test, {:saw, identity})
            :ok
          end
        )

      assert_received {:saw, %{name: nil, fingerprint: nil, certificate: certificate}}
                      when is_binary(certificate)

      _ = context
    end
  end

  describe "authenticate decides who may connect" do
    test "authenticate decides who may connect" do
      port =
        demo_listener(
          authenticate: fn hello ->
            if hello[:token] == "secret", do: {:ok, :a}, else: {:error, :no}
          end
        )

      assert {_, {:refused, :not_allowed}} = Wire.handshake(port, hello: %{token: "wrong"})
      assert {_, {:ready, 1}} = Wire.handshake(port, hello: %{token: "secret"})

      # A hello is a map of plain data, whatever is in it.
      assert {_, {:refused, :bad_hello}} = Wire.handshake(port, hello: [token: "secret"])

      assert {_, {:refused, :bad_hello}} =
               Wire.handshake(port, hello: %{token: "secret", pid: self()})
    end

    test "an authenticate that raises refuses the client, and the listener goes on" do
      port =
        demo_listener(
          authenticate: fn
            %{id: "bad"} -> raise "boom"
            %{id: "throws"} -> throw(:no)
            hello -> {:ok, hello[:id]}
          end
        )

      capture_log(fn ->
        assert {_, {:refused, :not_allowed}} =
                 Wire.handshake(port, protocol: "demo", hello: %{id: "bad"})

        assert {_, {:refused, :not_allowed}} =
                 Wire.handshake(port, protocol: "demo", hello: %{id: "throws"})
      end)

      assert {_, {:ready, 1}} = Wire.handshake(port, protocol: "demo", hello: %{id: "good"})
    end

    # authenticate: once ran with no time limit, in the peer itself: one
    # that never answered held its connection, and one of max_peers, forever.
    test "past authenticate_timeout the client is refused :not_allowed, and the function stopped" do
      test = self()

      {:ok, listener} =
        Tether.listen(
          protocol: "demo",
          transport: :tcp,
          anyone: true,
          port: 0,
          authenticate_timeout: 200,
          authenticate: fn _hello ->
            send(test, {:authenticating, self()})
            # Hangs, so only authenticate_timeout ends it.
            Process.sleep(:infinity)
          end
        )

      log =
        capture_log(fn ->
          assert {s, {:refused, :not_allowed}} =
                   Wire.handshake(Tether.address(listener), protocol: "demo")

          :gen_tcp.close(s)
        end)

      assert_received {:authenticating, pid}
      gone(pid, 3_000)
      # Said sparingly across the node (logging_test), so maybe not here.
      refute log =~ "terminating"
      assert eventually(fn -> Tether.peers(listener) == [] end, 3_000)
      GenServer.stop(listener)
    end

    test "authenticate_timeout must be milliseconds" do
      Process.flag(:trap_exit, true)

      assert %ArgumentError{message: message} =
               assert_raise(ArgumentError, fn ->
                 Tether.listen(
                   protocol: "demo",
                   transport: :tcp,
                   anyone: true,
                   port: 0,
                   authenticate_timeout: -1
                 )
               end)

      assert message =~ "authenticate_timeout"
    end
  end

  describe "what the link says the other end is" do
    # An authenticate that takes two is given what the link knows of the
    # other end. Over TLS with certificates asked for, that is the
    # certificate it presented, which TLS has already checked against the
    # authority.
    test "an authenticate of two is given the certificate, on both sides" do
      der = der("cert.pem")
      test = self()

      {:ok, listener} =
        Tether.listen(
          protocol: "demo",
          port: 0,
          transport: :tls,
          socket: [
            certfile: ~c"#{@tls}/cert.pem",
            keyfile: ~c"#{@tls}/key.pem",
            verify: :verify_peer,
            fail_if_no_peer_cert: true,
            cacertfile: ~c"#{@tls}/ca.pem"
          ],
          authenticate: fn _hello, identity ->
            send(test, {:server_saw, identity})
            {:ok, :crypto.hash(:sha256, identity.certificate)}
          end
        )

      {:ok, peer} =
        Tether.connect(
          protocol: "demo",
          host: "localhost",
          port: Tether.address(listener),
          transport: :tls,
          socket: [
            verify: :verify_peer,
            cacertfile: ~c"#{@tls}/ca.pem",
            certfile: ~c"#{@tls}/cert.pem",
            keyfile: ~c"#{@tls}/key.pem"
          ],
          authenticate: fn _hello, identity ->
            send(test, {:client_saw, identity})
            :ok
          end
        )

      wait_up(peer, 3_000)
      assert_received {:server_saw, %{link: :tls, certificate: ^der}}
      assert_received {:client_saw, %{link: :tls, certificate: ^der}}

      # The id is the certificate's, not a name the client chose to say.
      assert [{id, _}] = Listening.peers(listener)
      assert id == :crypto.hash(:sha256, der)

      GenServer.stop(peer)
      GenServer.stop(listener)
    end

    test "over a link with no certificates it is given none" do
      test = self()

      {:ok, listener} =
        Tether.listen(
          protocol: "demo",
          transport: :tcp,
          anyone: true,
          port: 0,
          authenticate: fn _hello, identity ->
            send(test, {:saw, identity})
            {:ok, :anyone}
          end
        )

      {:ok, peer} =
        Tether.connect(
          protocol: "demo",
          transport: :tcp,
          anyone: true,
          host: "127.0.0.1",
          port: Tether.address(listener)
        )

      wait_up(peer, 3_000)
      assert_received {:saw, %{link: :tcp, certificate: nil}}
      GenServer.stop(peer)
      GenServer.stop(listener)
    end

    test "over TLS: the client sees the server's certificate; the server sees none" do
      {s, c} =
        tls_pair(
          [certfile: ~c"#{@tls}/cert.pem", keyfile: ~c"#{@tls}/key.pem"],
          verify: :verify_peer,
          cacertfile: ~c"#{@tls}/ca.pem"
        )

      assert Transport.identity(c) == %{link: :tls, certificate: der("cert.pem")}
      assert Transport.identity(s) == %{link: :tls, certificate: nil}
    end

    test "over TLS: a server that asks sees the client's certificate" do
      {s, _c} =
        tls_pair(
          [
            certfile: ~c"#{@tls}/cert.pem",
            keyfile: ~c"#{@tls}/key.pem",
            verify: :verify_peer,
            fail_if_no_peer_cert: true,
            cacertfile: ~c"#{@tls}/ca.pem"
          ],
          verify: :verify_peer,
          cacertfile: ~c"#{@tls}/ca.pem",
          certfile: ~c"#{@tls}/cert.pem",
          keyfile: ~c"#{@tls}/key.pem"
        )

      assert Transport.identity(s) == %{link: :tls, certificate: der("cert.pem")}
    end

    test "nil over every other link" do
      {:ok, l} = Transport.listen(:tcp, 0, [])
      {:ok, port} = Transport.port(l)
      task = Task.async(fn -> Transport.connect(:tcp, "localhost", port, [], 1_000) end)
      {:ok, s} = Transport.accept(l, 1_000)
      {:ok, _c} = Task.await(task)
      assert Transport.identity(s) == %{link: :tcp, certificate: nil}
      Transport.close(l)
    end
  end

  defp der(file) do
    [{:Certificate, der, _}] = :public_key.pem_decode(File.read!(Path.join(@tls, file)))
    der
  end

  # A server end and a client end of one TLS link, with no peer on
  # either: what the link alone says.
  defp tls_pair(server, client) do
    {:ok, l} = Transport.listen(:tls, 0, socket: server)
    {:ok, port} = Transport.port(l)
    on_exit(fn -> Transport.close(l) end)

    # The client end is handed to this process: a socket closes when its owner goes.
    me = self()

    task =
      Task.async(fn ->
        with {:ok, c} <- Transport.connect(:tls, "localhost", port, [socket: client], 5_000),
             :ok <- Transport.give(c, me),
             do: {:ok, c}
      end)

    {:ok, s} = Transport.accept(l, 5_000)
    {:ok, s} = Transport.handshake(s, [], 5_000)
    {:ok, c} = Task.await(task)
    {s, c}
  end

  describe "an identity given as a function" do
    test "both ends show their certificates, and no status shows a key" do
      authority = Authority.new("secrets test")
      hq = Authority.issue(authority, "hq", :server)
      shop = Authority.issue(authority, "shop", :client)
      Agent.start_link(fn -> %{hq: hq, shop: shop} end, name: __MODULE__.Keys)

      ends =
        both(
          [transport: :tls, identity: fn -> Agent.get(__MODULE__.Keys, & &1.hq) end],
          transport: :tls,
          host: "localhost",
          identity: {Agent, :get, [__MODULE__.Keys, &__MODULE__.shop/1]},
          server: "hq"
        )

      assert {:ok, {:you, "shop", :paid}} = Tether.call(ends.client, :me)

      for {what, term} <- printable(ends),
          key <- [hq.key, shop.key],
          do: refute(holds?(term, key), "#{what} holds a private key")
    end
  end

  def shop(keys), do: keys.shop

  # Both ends under one supervisor, as an application starts them; the
  # client's spec is added once the listener's port is known. The
  # caller's options first, so they win.
  defp both(listener_opts, client_opts) do
    listener_opts =
      listener_opts ++
        [
          protocol: "greeting",
          handler: Greeter,
          transport: :tcp,
          port: 0,
          hello: %{site: "here"},
          authenticate: fn hello -> {:ok, hello.id, %{tier: :paid}} end
        ]

    # Under the test's own supervisor, which stops it before the next
    # test, whether or not the test stopped it first.
    sup =
      start_supervised!(%{
        id: make_ref(),
        start:
          {Supervisor, :start_link,
           [[{Tether.Listener, listener_opts}], [strategy: :one_for_one]]},
        type: :supervisor,
        restart: :temporary
      })

    [{_, listener, _, _}] = Supervisor.which_children(sup)

    client_opts =
      client_opts ++
        [
          protocol: "greeting",
          transport: :tcp,
          host: "127.0.0.1",
          port: Tether.address(listener),
          hello: %{id: "shop"}
        ]

    {:ok, client} = Supervisor.start_child(sup, {Tether.Peer, client_opts})
    wait_up(client, 3_000)
    [{_, server}] = Listening.peers(listener)
    %{sup: sup, listener: listener, client: client, server: server}
  end

  # Everything that holds the options, and can be asked to show them.
  defp printable(%{sup: sup, listener: listener, client: client, server: server}) do
    [
      {"the supervisor's children", Supervisor.which_children(sup)},
      {"the listener's child spec", :supervisor.get_childspec(sup, Tether.Listener)},
      {"the client's child spec", :supervisor.get_childspec(sup, Tether.Peer)},
      {"the supervisor's status", :sys.get_status(sup)},
      {"the listener's children", Supervisor.which_children(listener)},
      {"the listener's status", :sys.get_status(listener)},
      {"the registrar's status", :sys.get_status(Listening.registrar(listener))},
      {"the peers' supervisor's status", :sys.get_status(Listening.peer_sup(listener))},
      {"the peers' supervisor's children",
       Supervisor.which_children(Listening.peer_sup(listener))},
      {"the server peer's status", :sys.get_status(server)},
      {"the client's status", :sys.get_status(client)}
    ]
  end

  # Whether `term` holds `bytes` anywhere a printer would reach: in a
  # tuple, a list, a map or a binary. A function is opaque to a printer,
  # and to this.
  defp holds?(term, bytes) when is_binary(term), do: :binary.match(term, bytes) != :nomatch
  defp holds?(term, bytes) when is_tuple(term), do: holds?(Tuple.to_list(term), bytes)
  defp holds?([head | tail], bytes), do: holds?(head, bytes) or holds?(tail, bytes)
  defp holds?(term, bytes) when is_map(term), do: holds?(Map.to_list(term), bytes)
  defp holds?(_term, _bytes), do: false
end
