defmodule Tether.SecretsTest do
  @moduledoc """
  The shared secret: what it must be, how it changes, and where it never
  shows.

  A `secret:` is at least 32 bytes. It may be a list, the one to prove
  with first, so clients can be given a new one before the server moves
  to it and nothing stops. It may be a value, a function of no arguments,
  or `{module, function, arguments}`, as `:ssl` takes a password: the
  function is called in `init/1` of the process that needs it, so what a
  supervisor holds (its child specs, its state) is the function.

  Wherever the secret is, it is in no status, no crash report, no log
  line, no error a start returns and no exception a refused option
  raises, however it is printed.
  """
  # One test adds a :logger handler, which sees every process's log events.
  use ExUnit.Case, async: false

  import ExUnit.CaptureLog
  import Tether.Test.Helpers

  alias Tether.Test.{Greeter, Listening, ServerHandler, Wire}

  # Printable, so it shows in a log or an inspect however it's printed.
  @secret "secrets-test-0123456789-abcdefghijklmnopqrstuvwxyz"
  # Any piece of this one that reaches a log is found by its first word.
  @marked "SUPERSECRET-" <> String.duplicate("x", 30)

  def secret, do: @secret
  def secret(prefix), do: prefix <> binary_part(@secret, 8, byte_size(@secret) - 8)

  # The caller's options first, so they win (Keyword.get takes the first).
  defp listener(opts) do
    opts ++
      [
        protocol: "greeting",
        handler: Greeter,
        transport: :tcp,
        port: 0,
        hello: %{site: "here"},
        authenticate: fn hello -> {:ok, hello.id, %{tier: :paid}} end
      ]
  end

  defp client(port, opts),
    do:
      opts ++
        [
          protocol: "greeting",
          transport: :tcp,
          host: "127.0.0.1",
          port: port,
          hello: %{id: "shop"}
        ]

  # A listener and a client over TLS that has no certificates to check:
  # the secret is what proves each end.
  defp listen_tls(opts),
    do: Tether.listen(listener(opts ++ [transport: :tls, ip: "127.0.0.1"]))

  defp connect_tls(listener, opts),
    do:
      Tether.connect(
        client(Tether.address(listener), opts ++ [transport: :tls, hello: %{id: "runner"}])
      )

  # What a new client comes to: `:up`, or `:nothing` after a second and a
  # half of not coming up.
  defp outcome(peer) do
    peer_ref = Tether.watch(peer)

    receive do
      {:tether, ^peer_ref, :up} -> :up
      {:tether, ^peer_ref, {:down, why}} -> {:down, why}
    after
      1_500 -> :nothing
    end
  end

  # Whether `term` holds `bytes` anywhere a printer would reach: in a
  # tuple, a list, a map or a binary. A function is opaque to a printer,
  # and to this.
  defp holds?(term, bytes) when is_binary(term), do: :binary.match(term, bytes) != :nomatch
  defp holds?(term, bytes) when is_tuple(term), do: holds?(Tuple.to_list(term), bytes)
  defp holds?([head | tail], bytes), do: holds?(head, bytes) or holds?(tail, bytes)
  defp holds?(term, bytes) when is_map(term), do: holds?(Map.to_list(term), bytes)
  defp holds?(_term, _bytes), do: false

  # As Erlang prints it (`~p`: an Erlang shell, observer, a SASL report)
  # and as Elixir does.
  defp shows?(term, bytes) do
    holds?(term, bytes) or
      IO.chardata_to_string(:io_lib.format(~c"~p", [term])) =~ bytes or
      inspect(term, limit: :infinity, printable_limit: :infinity) =~ bytes
  end

  # Both ends under one supervisor, as an application starts them; the
  # client's spec is added once the listener's port is known.
  defp both(listener_opts, client_opts) do
    # Under the test's own supervisor, which stops it before the next
    # test, whether or not the test stopped it first.
    sup =
      start_supervised!(%{
        id: make_ref(),
        start:
          {Supervisor, :start_link,
           [[{Tether.Listener, listener(listener_opts)}], [strategy: :one_for_one]]},
        type: :supervisor,
        restart: :temporary
      })

    [{_, listener, _, _}] = Supervisor.which_children(sup)

    {:ok, client} =
      Supervisor.start_child(
        sup,
        {Tether.Peer, client(Tether.address(listener), client_opts)}
      )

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

  # Refused options raise in the caller: the exception is what the caller
  # is given, so it is what must not show the secret.
  defp refused(start) do
    start.()
  rescue
    error in ArgumentError -> {:error, error}
  end

  defmodule Sink do
    @moduledoc false
    # Every log event, as a structured log shipper would see it.
    def log(event, %{config: %{test: pid}}), do: send(pid, {:log_event, event})
  end

  defp collect_events(acc) do
    receive do
      {:log_event, e} -> collect_events([e | acc])
    after
      0 -> acc
    end
  end

  describe "what a secret must be" do
    test "is refused: a secret is at least 32 random bytes" do
      assert_raise ArgumentError, ~r/at least 32/, fn ->
        Tether.Peer.init(
          protocol: "demo",
          transport: :tcp,
          anyone: true,
          host: "x",
          port: 1,
          secret: "passwordpassword"
        )
      end
    end

    test "the two ends given different secrets do not come up" do
      {:ok, listener} = Tether.listen(listener(secret: fn -> @secret end))

      {:ok, client} =
        Tether.connect(
          client(Tether.address(listener),
            secret: fn -> String.duplicate("x", 40) end,
            backoff_ms: {20, 20}
          )
        )

      client_ref = Tether.watch(client)
      assert_receive {:tether, ^client_ref, :down}
      refute_receive {:tether, ^client_ref, :up}, 200
      Tether.stop(client)
      Tether.stop(listener)
    end

    test "that gives no secret worth the name fails the start, and says so without it" do
      Process.flag(:trap_exit, true)
      short = "too-short-to-be-a-secret"

      log =
        capture_log(fn ->
          assert {:error, {%ArgumentError{message: message}, _}} =
                   Tether.listen(listener(secret: fn -> short end))

          assert message =~ "secret"
          refute message =~ short

          assert {:error, {%ArgumentError{message: message}, _}} =
                   Tether.connect(client(1, secret: {String, :duplicate, ["s", 8]}))

          assert message =~ "secret"
        end)

      refute log =~ short
    end
  end

  describe "a proof of the wrong size" do
    test "is refused, not raised on, and the secret reaches no log" do
      listener = start_supervised!({Tether.Listener, listener(secret: @secret)}, id: make_ref())
      port = Tether.address(listener)
      :ok = :logger.add_handler(:secrets_sink, Sink, %{level: :all, config: %{test: self()}})
      on_exit(fn -> :logger.remove_handler(:secrets_sink) end)

      capture_log(fn ->
        assert {_, {:refused, :not_allowed}} =
                 Wire.handshake(port, protocol: "greeting", proof: <<1, 2, 3>>)

        # Whatever the listener logs of the refusal may come after the
        # stranger is told, and nothing announces it: time for it to.
        Process.sleep(200)
      end)

      seen = Enum.map_join(collect_events([]), "\n", &inspect(&1, limit: :infinity))
      refute seen =~ @secret
    end

    test "from a fake server is refused by the client, which carries on" do
      {:ok, fake} = :gen_tcp.listen(0, [:binary, packet: 4, active: false, reuseaddr: true])
      {:ok, port} = :inet.port(fake)

      client =
        start_supervised!(
          {Tether.Peer, client(port, secret: @secret, backoff_ms: {20, 100})},
          id: make_ref()
        )

      {:ok, s} = :gen_tcp.accept(fake, 2_000)

      {:ok, {:hello, <<5::32, 6::32, 7::32>>, _, versions, <<1_048_576::32>>, _}} =
        Wire.recv_term(s)

      welcome =
        {:welcome, 5, <<5::32>>, 1, versions, <<1_048_576::32>>, :erlang.term_to_binary(%{}),
         :crypto.strong_rand_bytes(32), <<1>>}

      :ok = Wire.send_term(s, welcome)
      assert {:error, :closed} = :gen_tcp.recv(s, 0, 1_000)
      assert Process.alive?(client)
    end

    test "never shows the secret in a peer's status or crash report" do
      ends = both([secret: @secret], secret: @secret)
      refute inspect(:sys.get_status(ends.client), limit: :infinity) =~ @secret
    end
  end

  describe "changing a secret with nothing stopping" do
    @old String.duplicate("o", 32)
    @new String.duplicate("n", 32)

    test "clients are given both, the server changes, then the old one goes" do
      # 1. Clients hold both; the server still has the old one.
      {:ok, listener} = listen_tls(secret: @old)
      {:ok, peer} = connect_tls(listener, secret: [@new, @old])
      assert outcome(peer) == :up

      # 2. The server changes. Clients with both still reach it; one with
      #    only the old does not.
      {:ok, listener} = listen_tls(secret: @new)
      {:ok, both} = connect_tls(listener, secret: [@new, @old])
      assert outcome(both) == :up
      assert {:ok, {:you, "runner", :paid}} = Tether.call(both, :me)
      {:ok, behind} = connect_tls(listener, secret: @old)
      refute outcome(behind) == :up

      # 3. The old one is dropped.
      {:ok, only_new} = connect_tls(listener, secret: @new)
      assert outcome(only_new) == :up
    end

    test "a server with a list proves with the first, and a short secret in a list is refused" do
      Process.flag(:trap_exit, true)
      {:ok, listener} = listen_tls(secret: [@new, @old])
      {:ok, peer} = connect_tls(listener, secret: @new)
      assert outcome(peer) == :up
      {:ok, old} = connect_tls(listener, secret: @old)
      refute outcome(old) == :up

      assert %ArgumentError{} =
               assert_raise(ArgumentError, fn -> listen_tls(secret: [@new, "short"]) end)
    end

    # Found in review: a nil first in a list made a server prove nothing
    # and take anyone, and got past "needs a way to know the other end".
    test "a list with a nil in it, or with nothing in it, is refused at start" do
      Process.flag(:trap_exit, true)

      for bad <- [[nil], [nil, @new], [@new, nil], []] do
        assert %ArgumentError{} = assert_raise(ArgumentError, fn -> listen_tls(secret: bad) end)

        assert %ArgumentError{} =
                 assert_raise(ArgumentError, fn ->
                   Tether.connect(
                     protocol: "greeting",
                     host: "127.0.0.1",
                     port: 1,
                     hello: %{id: "runner"},
                     secret: bad
                   )
                 end)
      end
    end

    test "the secret a connection was proven with is not shown in its state" do
      {:ok, listener} = listen_tls(secret: @old)
      {:ok, peer} = connect_tls(listener, secret: [@new, @old])
      assert outcome(peer) == :up
      refute inspect(:sys.get_status(peer), limit: :infinity) =~ @old
      refute inspect(:sys.get_status(peer), limit: :infinity) =~ @new
    end

    test "a function may give a list, the current secret first" do
      # The listener proves with its current secret; a client that holds
      # the old one first finds it second in its list.
      old = String.duplicate("o", 40)
      ends = both([secret: fn -> [@secret, old] end], secret: fn -> [old, @secret] end)
      assert {:ok, {:you, "shop", :paid}} = Tether.call(ends.client, :me)
    end
  end

  describe "a secret given as a function or {module, function, arguments}" do
    for {form, name} <- [
          {quote(do: fn -> @secret end), "a function"},
          {quote(do: {__MODULE__, :secret, []}), "{m, f, a}"},
          {quote(do: {__MODULE__, :secret, ["secrets-"]}), "{m, f, a} with arguments"}
        ] do
      test "#{name}: both ends prove it, and nothing that holds the options shows it" do
        secret = unquote(form)
        ends = both([secret: secret], secret: secret)

        assert {:ok, {:you, "shop", :paid}} = Tether.call(ends.client, :me)

        for {what, term} <- printable(ends),
            do: refute(shows?(term, @secret), "#{what} shows the secret")
      end
    end

    test "Elixir's inspect, child specs and which_children show no secret" do
      at = {__MODULE__, make_ref()}

      {:ok, sup} =
        Supervisor.start_link(
          [
            {Tether.Listener,
             listener(transport: :memory, address: at, secret: fn -> @secret end)}
          ],
          strategy: :one_for_one
        )

      [{_, l, _, _}] = Supervisor.which_children(sup)
      {:ok, spec} = :supervisor.get_childspec(sup, Tether.Listener)
      refute inspect(spec, limit: :infinity, printable_limit: :infinity) =~ @secret
      refute inspect(Supervisor.which_children(sup)) =~ @secret
      refute inspect(:sys.get_status(l), limit: :infinity, printable_limit: :infinity) =~ @secret
      Supervisor.stop(sup)
    end

    # Anything that prints with Erlang's ~p (an Erlang shell, a remote
    # console, observer, recon, an Erlang logger formatter) prints a term
    # as it is, and the supervisor above a listener or a client holds its
    # options in its child spec. A secret given as a function is what the
    # spec holds, so ~p prints that.
    test "an Erlang-printed sys:get_status of the supervisor shows no secret" do
      at = {__MODULE__, make_ref()}

      {:ok, sup} =
        Supervisor.start_link(
          [
            {Tether.Listener,
             listener(transport: :memory, address: at, secret: fn -> @secret end)},
            Tether.Peer.child_spec(
              protocol: "greeting",
              hello: %{id: "shop"},
              transport: :memory,
              address: at,
              id: :client,
              secret: fn -> @secret end
            )
          ],
          strategy: :one_for_one
        )

      printed = IO.chardata_to_string(:io_lib.format(~c"~p", [:sys.get_status(sup)]))
      Supervisor.stop(sup)

      refute printed =~ @secret,
             "printed with ~p, the supervisor's status holds the secret:\n" <>
               String.slice(printed, 0, 600)
    end

    test "isn't in the child spec its own supervisor holds" do
      {:ok, sup} =
        Supervisor.start_link(
          [
            {Tether.Listener,
             [
               protocol: "demo",
               handler: ServerHandler,
               transport: :tcp,
               port: 0,
               secret: fn -> @secret end
             ]}
          ],
          strategy: :one_for_one
        )

      status = inspect(:sys.get_status(sup), limit: :infinity, printable_limit: :infinity)
      Supervisor.stop(sup)
      refute status =~ @secret
    end
  end

  describe "the secret in a status" do
    test "isn't in :sys.get_status of the listener, or of its peers' supervisor" do
      %{listener: listener, server: server} = both([secret: @secret], secret: @secret)

      refute inspect(:sys.get_status(listener), limit: :infinity, printable_limit: :infinity) =~
               @secret

      sup = Listening.peer_sup(listener)

      refute inspect(:sys.get_status(sup), limit: :infinity, printable_limit: :infinity) =~
               @secret

      refute inspect(:sys.get_status(server), limit: :infinity, printable_limit: :infinity) =~
               @secret
    end

    test "format_status scrubs the secret from the message and the reason as well" do
      state = %{secret: 0, opts: [secret: [@marked, "OTHER" <> @marked], identity: %{key: "K"}]}

      status =
        Tether.Peer.format_status(%{
          state: state,
          message: {:connected, self(), %{secret: @marked, nested: [{:a, [@marked]}]}},
          reason: {:function_clause, [opts: [secret: "OTHER" <> @marked]]},
          log: [{:x, @marked}]
        })

      refute inspect(status, limit: :infinity) =~ "SUPERSECRET"
      refute inspect(status, limit: :infinity) =~ ~s("K")
    end
  end

  describe "the secret in a crash report" do
    test "a peer that crashes as it comes up shows the secret nowhere, either side" do
      test = self()

      listener =
        start_supervised!(
          {Tether.Listener,
           listener(
             secret: @marked,
             authenticate: fn _hello ->
               send(test, {:authenticating, self()})
               receive do: (:go -> {:ok, :one})
             end
           )},
          id: make_ref()
        )

      log =
        capture_log(fn ->
          {:ok, c} =
            Tether.connect(
              client(Tether.address(listener), secret: @marked, backoff_ms: {5_000, 5_000})
            )

          Process.unlink(c)
          on_exit(fn -> Process.exit(c, :kill) end)
          assert_receive {:authenticating, callback}, 2_000
          [server] = server_peers(listener)
          # No public function can break a peer: this fakes a bug in each
          # side's handling of the message that says it is up.
          :sys.replace_state(server, &put_in(&1.core.watchers, :not_a_map))
          :sys.replace_state(c, &put_in(&1.core.watchers, :not_a_map))
          ref_s = Process.monitor(server)
          ref_c = Process.monitor(c)
          send(callback, :go)
          assert_receive {:DOWN, ^ref_s, :process, _, _}, 2_000
          assert_receive {:DOWN, ^ref_c, :process, _, _}, 2_000
          # The peers' supervisor reports the crash once it has taken the
          # server peer off its children.
          assert eventually(fn -> server_peers(listener) == [] end, 2_000)
        end)

      assert log =~ "terminating"
      assert log =~ "Last message"
      refute log =~ "SUPERSECRET"
    end

    test "is not in the crash report of a client, a server peer or a listener that crashes" do
      Process.flag(:trap_exit, true)

      log =
        capture_log(fn ->
          ends = both([secret: fn -> @secret end], secret: {__MODULE__, :secret, []})
          refs = for pid <- [ends.server, ends.client], do: {pid, Process.monitor(pid)}

          for {pid, ref} <- refs do
            :ok = GenServer.stop(pid, :boom)
            assert_receive {:DOWN, ^ref, _, _, _}, 2_000
          end

          # The registrar traps exits, so it is stopped as the others are.
          registrar = Listening.registrar(ends.listener)
          ref = Process.monitor(registrar)
          :ok = GenServer.stop(registrar, :boom_too)
          assert_receive {:DOWN, ^ref, _, _, _}, 2_000
          Supervisor.stop(ends.sup)
        end)

      assert log =~ "boom"
      refute log =~ @secret
    end

    test "isn't in the crash report of a listener that crashes" do
      log =
        capture_log(fn ->
          {:ok, listener} = Tether.listen(listener(secret: @secret))
          parts = [Listening.registrar(listener), Listening.peer_sup(listener)]
          Process.unlink(listener)
          ref = Process.monitor(listener)
          send(listener, {:EXIT, self(), :boom})
          assert_receive {:DOWN, ^ref, _, _, :boom}, 1_000
          # The parts it takes down with it report as they go.
          Enum.each(parts, &gone/1)
        end)

      assert log =~ "boom"
      refute log =~ @secret
    end
  end

  describe "the secret in a refused start" do
    test "isn't printed when the listener's options miss a required key" do
      for opts <- [
            [handler: ServerHandler, transport: :tcp, port: 0, secret: @secret],
            [protocol: "demo", handler: ServerHandler, transport: :local, secret: @secret],
            [protocol: "demo", handler: ServerHandler, transport: :memory, secret: @secret]
          ] do
        Process.flag(:trap_exit, true)

        log =
          capture_log(fn ->
            send(self(), {:result, refused(fn -> Tether.listen(opts) end)})
            # A process that failed its start reports it as it exits,
            # after the caller has its error, and nothing announces it.
            Process.sleep(50)
          end)

        assert_received {:result, {:error, reason}}
        refute log =~ @secret, "logged: #{log}"
        refute inspect(reason, limit: :infinity, printable_limit: :infinity) =~ @secret
      end
    end

    test "isn't printed when a client's options miss a required key (same scenario and fix)" do
      Process.flag(:trap_exit, true)

      log =
        capture_log(fn ->
          send(
            self(),
            {:result,
             refused(fn ->
               Tether.connect(protocol: "demo", transport: :tcp, port: 1, secret: @secret)
             end)}
          )

          # A process that failed its start reports it as it exits, after
          # the caller has its error, and nothing announces it.
          Process.sleep(50)
        end)

      assert_received {:result, {:error, reason}}
      refute log =~ @secret
      refute inspect(reason, limit: :infinity, printable_limit: :infinity) =~ @secret
    end

    # Options merged in from config or the environment can hold a
    # string-keyed pair. Once, the listener started and its acceptor
    # crashed on the first client with the whole list, secret included,
    # in the exception. They are refused at start now.
    test "isn't printed when the options hold a key that isn't an atom" do
      Process.flag(:trap_exit, true)

      log =
        capture_log(fn ->
          started =
            try do
              Tether.listen([
                {"region", "sjc"},
                protocol: "demo",
                transport: :tcp,
                anyone: true,
                handler: ServerHandler,
                port: 0,
                secret: @secret
              ])
            rescue
              error in ArgumentError -> {:error, error}
            end

          reason =
            case started do
              {:ok, l} ->
                port = Tether.address(l)

                {:ok, s} =
                  :gen_tcp.connect(~c"127.0.0.1", port, [:binary, packet: 4, active: false])

                # Time for the listener to take the connection and, as it
                # once did, crash on it.
                Process.sleep(200)
                :gen_tcp.close(s)

                receive do
                  {:EXIT, ^l, reason} -> reason
                after
                  200 -> :running
                end

              {:error, reason} ->
                reason
            end

          send(self(), {:reason, reason})
          # A process that failed its start reports it as it exits, after
          # the caller has its error, and nothing announces it.
          Process.sleep(50)
        end)

      assert_received {:reason, reason}
      refute log =~ @secret, "logged:\n#{log}"
      refute inspect(reason, limit: :infinity, printable_limit: :infinity) =~ @secret
    end

    test "isn't in the error a listener or client returns for bad values" do
      Process.flag(:trap_exit, true)

      bad = [
        [protocol: "demo", handler: ServerHandler, port: 0, heartbeat_ms: :often],
        [protocol: "demo", handler: ServerHandler, port: 0, ip: 12],
        [protocol: "demo", handler: ServerHandler, port: -1],
        [protocol: "demo", handler: ServerHandler, port: 0, max_peers: -5],
        [protocol: "demo", handler: ServerHandler, transport: :local, path: "/nonexistent/r4/s"],
        [protocol: "demo", handler: ServerHandler, port: 0, transport: :bogus],
        [protocol: "demo", handler: NoSuchHandlerModule, port: 0],
        [protocol: "demo", handler: ServerHandler, port: 0, versions: []],
        [protocol: "demo", handler: ServerHandler, port: 0, hello: %{pid: self()}]
      ]

      for opts <- bad do
        log =
          capture_log(fn ->
            result =
              try do
                Tether.listen(opts ++ [transport: :tcp, secret: @secret])
              catch
                kind, reason -> {kind, reason}
              end

            send(self(), {:result, result})
            # A process that failed its start reports it as it exits,
            # after the caller has its error, and nothing announces it.
            Process.sleep(30)
          end)

        assert_received {:result, result}
        refute match?({:ok, _}, result), "started with #{inspect(Keyword.delete(opts, :secret))}"
        refute log =~ @secret, "logged for #{inspect(opts)}:\n#{log}"
        refute inspect(result, limit: :infinity, printable_limit: :infinity) =~ @secret
      end

      for opts <- [
            [host: 12, port: 1],
            [host: "127.0.0.1", port: "4000"],
            [host: "10.0.0.1", port: 1],
            [transport: :memory],
            [host: "127.0.0.1", port: 1, backoff_ms: :never]
          ] do
        log =
          capture_log(fn ->
            result =
              try do
                Tether.connect([protocol: "demo", secret: @secret] ++ opts ++ [transport: :tcp])
              catch
                kind, reason -> {kind, reason}
              end

            with {:ok, pid} <- result do
              # A client that did start gets time to fail its dials and
              # log them, which is what is looked at for the secret.
              Process.sleep(150)
              Process.exit(pid, :kill)
            end

            send(self(), {:result, result})
            # A process that failed its start reports it as it exits,
            # after the caller has its error, and nothing announces it.
            Process.sleep(30)
          end)

        assert_received {:result, result}
        refute log =~ @secret, "logged for #{inspect(opts)}:\n#{log}"
        refute inspect(result, limit: :infinity, printable_limit: :infinity) =~ @secret
      end
    end
  end

  # #96: `socket:` can hold a key, given in memory (`key:`, `password:`).
  # A malformed list once raised a FunctionClauseError whose report
  # printed every option, and `:ssl` names an option it refuses with its
  # value, which went to the log and to `dial_error`.
  describe "a key given in socket:" do
    @key {:ECPrivateKey, "KEYMATERIAL-" <> String.duplicate("k", 40)}

    defp printed(term), do: inspect(term, limit: :infinity, printable_limit: :infinity)

    test "is in no error, exception or crash report when socket: is malformed" do
      Process.flag(:trap_exit, true)

      for socket <- [
            [:inet6, "not an option", {:key, @key}],
            [{:key, @key}, {1, 2}],
            [{:key, @key} | :improper],
            {:key, @key}
          ] do
        opts = listener(transport: :tls, secret: @secret, socket: socket)

        log =
          capture_log(fn ->
            raised = assert_raise ArgumentError, fn -> Tether.listen(opts) end
            refute Exception.message(raised) =~ "KEYMATERIAL"

            # A client refuses it as a listener does.
            client = client(1, transport: :tls, secret: @secret, socket: socket)
            raised = assert_raise ArgumentError, fn -> Tether.connect(client) end
            refute Exception.message(raised) =~ "KEYMATERIAL"
            send(self(), {:result, raised})
            Process.sleep(50)
          end)

        assert_received {:result, result}
        refute printed(result) =~ "KEYMATERIAL"
        refute log =~ "KEYMATERIAL", "logged:\n#{log}"
      end
    end

    test "is in no log line, dial_error or status when the link refuses it" do
      {:ok, listener} = Tether.listen(listener(transport: :tls, secret: @secret, ip: "127.0.0.1"))
      on_exit(fn -> Tether.stop(listener) end)

      log =
        capture_log([level: :debug], fn ->
          {:ok, c} =
            Tether.connect(
              client(Tether.address(listener),
                transport: :tls,
                secret: @secret,
                socket: [verify: {:bogus, @key}, key: @key],
                backoff_ms: {20, 50}
              )
            )

          on_exit(fn -> Tether.stop(c) end)
          assert eventually(fn -> Tether.Test.Peers.info(c).dial_error != nil end)
          info = Tether.Test.Peers.info(c)
          assert {:options, :verify} = info.dial_error
          send(self(), {:status, :sys.get_status(c), info})
        end)

      assert_received {:status, status, info}
      refute printed(status) =~ "KEYMATERIAL"
      refute printed(info) =~ "KEYMATERIAL"
      refute log =~ "KEYMATERIAL", "logged:\n#{log}"
    end
  end
end
