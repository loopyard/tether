defmodule Tether.HandshakeTest do
  @moduledoc """
  How two sides meet. The server proves the secret first, the client
  checks the server's hello before it sends its own, and the server takes
  a connection for arrived only once its client says `:here`, so a
  handshake that finishes late evicts no one. A stranger's frames are read
  as bytes, never decoded, until the other side has proven itself, and
  what a stranger or a fake server can learn or replay is held here too:
  a reflected proof, a recorded one, a relayed welcome, an old handshake
  form, garbage in every encoding.
  """
  # Traces every new process's calls to Tether.Codec.decode/1, counts
  # the whole node's atoms, and attaches telemetry handlers that hear every
  # listener's refusals: nothing else may run alongside.
  use ExUnit.Case, async: false
  use ExUnitProperties

  import ExUnit.CaptureLog
  import Tether.Test.Helpers

  alias Tether.Frame
  alias Tether.Test.{Greeter, Listening, ServerHandler, Wire}

  @moduletag :capture_log

  @secret :crypto.strong_rand_bytes(32)
  @fast [heartbeat_ms: 100, dead_after_ms: 2_000, backoff_ms: {20, 100}]
  @fast_listener Keyword.delete(@fast, :backoff_ms)
  @any 0xFFFFFFFF

  # The shapes the handshake reads with Frame.
  @hello [
    {:atom, :hello},
    {:binary, 4, 32},
    {:binary, 1, 255},
    {:binary, 4, 128},
    {:binary, 4, 4},
    {:binary, 32, 32}
  ]
  @welcome [
    {:atom, :welcome},
    :int,
    {:binary, 4, 32},
    :int,
    {:binary, 4, 128},
    {:binary, 4, 4},
    {:binary, 0, @any},
    {:binary, 32, 32},
    {:mac, 64}
  ]
  @proof [{:atom, :proof}, {:mac, 64}, {:binary, 0, @any}]
  @refused [{:atom, :refused}, :atom]

  # A listener of the protocol "demo" on plain TCP, port 0.
  defp listen(opts) do
    defaults = [protocol: "demo", handler: ServerHandler, transport: :tcp, anyone: true, port: 0]

    listener =
      start_supervised!({Tether.Listener, Keyword.merge(defaults ++ @fast_listener, opts)},
        id: make_ref()
      )

    {listener, Tether.address(listener)}
  end

  defp dial(port, opts) do
    defaults = [protocol: "demo", transport: :tcp, anyone: true, host: "127.0.0.1", port: port]
    start_supervised!({Tether.Peer, Keyword.merge(defaults ++ @fast, opts)}, id: make_ref())
  end

  # A listener of the protocol "greeting", whose authenticate names the
  # client and gives it a tier; and a client of it.
  defp listen_greeting(opts) do
    test = self()

    listen(
      Keyword.merge(
        [
          protocol: "greeting",
          handler: Greeter,
          hello: %{site: "here"},
          authenticate: fn hello -> {:ok, hello.id, %{tier: :paid, test: test}} end
        ],
        opts
      )
    )
  end

  defp dial_greeting(port, opts),
    do: dial(port, Keyword.merge([protocol: "greeting", hello: %{id: "node-1"}], opts))

  # A "greeting" listener whose first `authenticate:` takes `slow` ms, and
  # says when it starts; the rest take none.
  defp arrivals(opts) do
    test = self()
    calls = start_supervised!({Agent, fn -> 0 end}, id: make_ref())
    slow = Keyword.get(opts, :slow, 0)

    authenticate = fn hello ->
      if Agent.get_and_update(calls, &{&1 + 1, &1 + 1}) == 1 and slow > 0 do
        send(test, :slow_authenticate)
        # A slow authenticate: the work it stands for takes this long.
        Process.sleep(slow)
      end

      {:ok, hello.id, %{tier: :paid, test: test}}
    end

    defaults = [
      protocol: "greeting",
      handler: Greeter,
      hello: %{site: "here"},
      authenticate: authenticate
    ]

    {:ok, l} =
      start_supervised(
        {Tether.Listener, Keyword.delete(opts, :slow) ++ defaults ++ @fast_listener},
        id: make_ref()
      )

    l
  end

  defp memory, do: [transport: :memory, address: {:handshake, make_ref()}]
  defp tcp, do: [transport: :tcp, anyone: true, port: 0]

  # A client of `arrivals/1`, watched by this test.
  defp arriving_dial(opts) do
    defaults = [protocol: "greeting", hello: %{id: "runner"}, backoff_ms: {20, 50}]
    c = start_supervised!({Tether.Peer, opts ++ defaults ++ @fast_listener}, id: make_ref())
    Tether.watch(c)
    c
  end

  # Reads the watch `arriving_dial/1` set up up to its first :up, so the
  # :down it said before is not mistaken for one after.
  defp seen_up do
    receive do
      {:tether, _, :up} -> :ok
      {:tether, _, :down} -> seen_up()
    after
      5_000 -> flunk("never came up")
    end
  end

  defp handshakes(l) do
    {:ok, %{handshakes: n}} = Tether.listener_info(l)
    n
  end

  # The first frame on `s` that is not a heartbeat or an acknowledgement.
  defp first_answer(s) do
    case Wire.recv_term(s, 2_000) do
      {:ok, frame} -> if Wire.unasked?(frame), do: first_answer(s), else: {:ok, frame}
      other -> other
    end
  end

  defp fake_server do
    {:ok, fake} = :gen_tcp.listen(0, [:binary, packet: 4, active: false, reuseaddr: true])
    {:ok, port} = :inet.port(fake)
    {fake, port}
  end

  # A "greeting" listener holding @secret whose hello says `site`, and a
  # client that comes up only to a server whose hello says `site`.
  defp greeting_server(site) do
    test = self()

    {:ok, listener} =
      Tether.listen(
        protocol: "greeting",
        transport: :tcp,
        anyone: true,
        port: 0,
        secret: @secret,
        hello: %{site: site},
        authenticate: fn hello ->
          send(test, {:server_authenticated, hello})
          {:ok, hello.id}
        end
      )

    listener
  end

  defp expecting(site, opts) do
    test = self()

    Keyword.merge(
      [
        protocol: "greeting",
        transport: :tcp,
        anyone: true,
        host: "127.0.0.1",
        secret: @secret,
        hello: %{id: "c"},
        backoff_ms: {10, 20},
        authenticate: fn server_hello ->
          send(test, {:checked, server_hello})
          if server_hello.site == site, do: :ok, else: {:error, :wrong_site}
        end
      ],
      opts
    )
  end

  # Every `Tether.Codec.decode/1` that returns, in any process started
  # from here on (the listener's server peers, a client's connector), is
  # sent to this test as `{:decoded, pid, term}`.
  defp watch_decodes do
    test = self()

    tracer =
      spawn(fn ->
        relay = fn relay ->
          receive do
            {:trace, pid, :return_from, {Tether.Codec, :decode, 1}, {:ok, term}} ->
              send(test, {:decoded, pid, term})

            _ ->
              :ok
          end

          relay.(relay)
        end

        relay.(relay)
      end)

    Code.ensure_loaded!(Tether.Codec)

    1 =
      :erlang.trace_pattern({Tether.Codec, :decode, 1}, [{:_, [], [{:return_trace}]}], [:local])

    :erlang.trace(:new_processes, true, [:call, {:tracer, tracer}])

    on_exit(fn ->
      :erlang.trace(:new_processes, false, [:call])
      :erlang.trace_pattern({Tether.Codec, :decode, 1}, false, [:local])
      Process.exit(tracer, :kill)
    end)
  end

  # Every decode reported so far. A decode is something that must not
  # happen, so this waits a fixed 300 ms for any to arrive.
  defp decoded(acc \\ []) do
    receive do
      {:decoded, _pid, term} -> decoded([term | acc])
    after
      300 -> acc
    end
  end

  defp bytes_in_memory(term), do: :erts_debug.flat_size(term) * :erlang.system_info(:wordsize)

  # 64 KB of `[]`: one byte each on the wire, a two-word cons cell each
  # once decoded, so 16 times larger in memory than on the wire. The most
  # a frame of `max_hello` can grow by under binary_to_term.
  defp junk(n \\ 65_400), do: List.duplicate([], n)

  defp safe(frame) do
    {:ok, :erlang.binary_to_term(frame, [:safe])}
  rescue
    ArgumentError -> :error
  end

  # An encoder by hand, for each legal external-term-format tag.
  defp enc(tuple, how) when is_tuple(tuple) do
    items = Tuple.to_list(tuple)
    IO.iodata_to_binary([131, 104, length(items) | Enum.map(items, &item(&1, how))])
  end

  defp item(atom, how) when is_atom(atom), do: atom(Atom.to_string(atom), how.atom)
  defp item(n, how) when is_integer(n), do: int(n, how.int)
  defp item(b, _how) when is_binary(b), do: <<109, byte_size(b)::32, b::binary>>

  defp atom(name, 119), do: <<119, byte_size(name), name::binary>>
  defp atom(name, 118), do: <<118, byte_size(name)::16, name::binary>>
  defp atom(name, 115), do: <<115, byte_size(name), name::binary>>
  defp atom(name, 100), do: <<100, byte_size(name)::16, name::binary>>

  defp int(n, :small) when n in 0..255, do: <<97, n>>
  defp int(n, _), do: <<98, n::signed-32>>

  defp hello_term do
    gen all(
          name <- binary(min_length: 1, max_length: 40),
          versions <- binary(min_length: 4, max_length: 128),
          nonce <- binary(length: 32),
          revisions <- binary(min_length: 4, max_length: 32),
          frame <- binary(length: 4)
        ) do
      {:hello, revisions, name, versions, frame, nonce}
    end
  end

  defp welcome_term do
    gen all(
          revision <- one_of([constant(5), integer(-2_147_483_648..2_147_483_647)]),
          revisions <- binary(min_length: 4, max_length: 32),
          version <- integer(-2_147_483_648..2_147_483_647),
          versions <- binary(min_length: 4, max_length: 128),
          frame <- binary(length: 4),
          hello <- binary(max_length: 200),
          nonce <- binary(length: 32),
          mac <- one_of([constant(nil), binary(max_length: 64)])
        ) do
      {:welcome, revision, revisions, version, versions, frame, hello, nonce, mac}
    end
  end

  defp proof_term do
    gen all(
          mac <- one_of([constant(nil), binary(length: 32), binary(max_length: 64)]),
          bytes <- binary(max_length: 200)
        ) do
      {:proof, mac, bytes}
    end
  end

  defp shaped do
    one_of([
      map(hello_term(), &{&1, @hello}),
      map(welcome_term(), &{&1, @welcome}),
      map(proof_term(), &{&1, @proof})
    ])
  end

  # Every way a peer could encode the same term.
  defp encodings(term) do
    by_hand =
      for atom <- [119, 118, 115, 100],
          int <- [:small, :int],
          do: enc(term, %{atom: atom, int: int})

    by_otp =
      for opts <- [
            [],
            [:deterministic],
            [minor_version: 0],
            [minor_version: 1],
            [minor_version: 2]
          ],
          do: :erlang.term_to_binary(term, opts)

    by_hand ++ by_otp
  end

  # A frame changed the ways an attacker would: a byte flipped, cut short,
  # bytes inserted, bytes added at the end, a length field set huge.
  defp mutate(frame) do
    gen all(
          op <- member_of([:flip, :cut, :insert, :append, :huge, :tag]),
          at <- integer(0..max(byte_size(frame) - 1, 0)),
          byte <- integer(0..255),
          extra <- binary(min_length: 1, max_length: 8)
        ) do
      size = byte_size(frame)
      <<head::binary-size(^at), rest::binary>> = frame

      case {op, rest} do
        {:flip, <<_, tail::binary>>} ->
          head <> <<byte>> <> tail

        {:cut, _} ->
          head

        {:insert, _} ->
          head <> extra <> rest

        {:append, _} ->
          frame <> extra

        {:huge, <<_, _, _, _, tail::binary>>} ->
          head <> <<0xFF, 0xFF, 0xFF, byte>> <> tail

        {:tag, <<_, tail::binary>>} ->
          head <>
            <<Enum.random([97, 98, 100, 104, 105, 109, 110, 115, 118, 119, 77, 80])>> <> tail

        _ ->
          binary_part(frame, 0, size)
      end
    end
  end

  # What a listener at `port` answers a first frame, read as binary_to_term
  # would, or how the connection closed.
  defp answer(port, frame) do
    {:ok, s} = :gen_tcp.connect(~c"127.0.0.1", port, [:binary, packet: 4, active: false])
    :ok = :gen_tcp.send(s, frame)

    result =
      case :gen_tcp.recv(s, 0, 1_000) do
        {:ok, bytes} -> safe(bytes)
        {:error, reason} -> {:closed, reason}
      end

    :gen_tcp.close(s)
    result
  end

  # A client that holds @secret, answered `frame` by a fake server: it
  # hangs up, and stays running, down. Gives what was logged.
  defp fake_answer(frame) do
    {fake, port} = fake_server()

    log =
      capture_log(fn ->
        client = dial(port, secret: @secret, hello: %{id: "c1"})
        {:ok, s} = :gen_tcp.accept(fake, 2_000)
        {:ok, _first} = :gen_tcp.recv(s, 0, 2_000)
        :ok = :gen_tcp.send(s, frame)
        # The client hangs up; it sends nothing of its own.
        assert {:error, :closed} = :gen_tcp.recv(s, 0, 2_000)
        send(self(), {:status, Tether.Test.Peers.info(client).status, Process.alive?(client)})
      end)

    :gen_tcp.close(fake)
    assert_received {:status, :down, true}
    log
  end

  describe "an abandoned handshake that finishes late" do
    # A client gave up on a handshake whose `authenticate:` was slow and
    # dialed again; the first handshake must not then register and tell
    # the live connection it was replaced.
    test "evicts no one: the client that gave up on it and dialed again stays up" do
      where = memory()
      l = arrivals(where ++ [slow: 600])

      c = arriving_dial(where ++ [connect_timeout: 200])
      assert_receive :slow_authenticate, 2_000
      # The peer whose handshake is in the slow authenticate.
      [stale] = server_peers(l)

      # The client gives up on it, dials again, and that one comes up.
      seen_up()
      assert eventually(fn -> match?([{"runner", _}], Tether.peers(l)) end)
      [{"runner", live}] = Tether.peers(l)
      assert live != stale

      # The first handshake finishes: no one is on it, and it goes.
      gone(stale)

      assert Tether.peers(l) == [{"runner", live}]
      assert {:ok, {:you, "runner", :paid}} = Tether.call(c, :me)
      assert Tether.Test.Peers.info(c).status == :up
      refute_received {:tether, _, :replaced}
      refute_received {:tether, _, :down}
    end

    test "evicts no one when it was another run's: a client started after it stays up" do
      where = memory()
      l = arrivals(where ++ [slow: 600])

      old = arriving_dial(where ++ [connect_timeout: 60_000])
      assert_receive :slow_authenticate, 2_000
      [stale] = server_peers(l)
      # The old run ends with its handshake still in authenticate.
      :ok = Tether.stop(old)

      new = arriving_dial(where)
      seen_up()
      assert eventually(fn -> match?([{"runner", _}], Tether.peers(l)) end)
      [{"runner", live}] = Tether.peers(l)
      assert live != stale

      gone(stale)

      assert Tether.peers(l) == [{"runner", live}]
      assert {:ok, {:you, "runner", :paid}} = Tether.call(new, :me)
      assert Tether.Test.Peers.info(new).status == :up
      refute_received {:tether, ^new, :replaced}
    end
  end

  describe "a connection that has its :ready and has not said :here" do
    test "evicts nothing, and is closed at handshake_timeout" do
      l = arrivals(tcp() ++ [handshake_timeout: 400])
      port = Tether.address(l)

      c = arriving_dial(transport: :tcp, anyone: true, host: "127.0.0.1", port: port)
      seen_up()
      assert eventually(fn -> match?([{"runner", _}], Tether.peers(l)) end)
      [{"runner", live}] = Tether.peers(l)

      {s, {:ready, 1}} =
        Wire.handshake(port, protocol: "greeting", hello: %{id: "runner"}, here: false)

      # Closed by the listener, having said nothing more.
      assert {:error, :closed} = :gen_tcp.recv(s, 0, 3_000)

      assert Tether.peers(l) == [{"runner", live}]
      assert {:ok, {:you, "runner", :paid}} = Tether.call(c, :me)
      refute_received {:tether, _, :replaced}
      refute_received {:tether, _, :down}
      assert eventually(fn -> server_peers(l) == [live] end)
      assert handshakes(l) == 0
    end

    test "is held to max_handshakes until it says :here" do
      l = arrivals(tcp() ++ [max_handshakes: 1, handshake_timeout: 5_000])
      port = Tether.address(l)

      {s, {:ready, 1}} =
        Wire.handshake(port, protocol: "greeting", hello: %{id: "a"}, here: false)

      assert handshakes(l) == 1

      # No room for another while it has not arrived.
      other = Wire.open(port)
      assert {:error, :closed} = :gen_tcp.recv(other, 0, 2_000)

      :ok = Wire.send_term(s, Wire.here())
      assert eventually(fn -> handshakes(l) == 0 end)
      assert [{"a", _}] = Tether.peers(l)
    end

    test "that has said :here does not wait on a listener slow to answer, and a listener that answers late registers no one who has gone" do
      l = arrivals(tcp() ++ [handshake_timeout: 2_000])
      port = Tether.address(l)

      c = arriving_dial(transport: :tcp, anyone: true, host: "127.0.0.1", port: port)
      seen_up()
      assert eventually(fn -> match?([{"runner", _}], Tether.peers(l)) end)
      [{"runner", live}] = Tether.peers(l)

      {s, {:ready, 1}} =
        Wire.handshake(port, protocol: "greeting", hello: %{id: "runner"}, here: false)

      [arriving] = server_peers(l) -- [live]
      # The listener is busy (as it is while it starts a peer, or stops).
      registrar = Listening.registrar(l)
      :ok = :sys.suspend(registrar)
      :ok = Wire.send_term(s, Wire.here())

      # The peer has asked to be registered, and goes on: it answers, and
      # its handshake_timeout still closes it. Waiting on the listener it
      # would do neither, and a listener stopping its peers would wait on
      # each for as long.
      # Reads the peer's request to its listener in flight: info/1 says
      # only that it is arriving, not whether it has asked yet.
      assert eventually(fn -> :sys.get_state(arriving).registering != nil end)
      assert {:ok, %{status: :down}} = Tether.info(arriving)
      gone(arriving)
      assert {:error, :closed} = :gen_tcp.recv(s, 0, 1_000)

      # The listener gets to the request once its peer has gone: no one
      # is registered by it, and no one replaced.
      :ok = :sys.resume(registrar)
      assert Tether.peers(l) == [{"runner", live}]
      assert {:ok, {:you, "runner", :paid}} = Tether.call(c, :me)
      refute_received {:tether, _, :replaced}
      refute_received {:tether, _, :down}
      assert handshakes(l) == 0
    end

    test "is closed by any frame but :here, as not an envelope" do
      l = arrivals(tcp())
      port = Tether.address(l)

      for frame <- [{:call, 0, :me, nil}, {:ping, 0, 0}, {:cast, 1, {:shout, "hi"}}, {:here}, 7] do
        {s, {:ready, 1}} =
          Wire.handshake(port, protocol: "greeting", hello: %{id: "w"}, here: false)

        :ok = Wire.send_term(s, frame)
        assert {:error, :closed} = :gen_tcp.recv(s, 0, 2_000), inspect(frame)
      end

      refute_received {:shouted, _}
      assert Tether.peers(l) == []
    end

    test "is not among the listener's peers, and has no watcher told :up, until it says :here" do
      :telemetry.attach(
        {__MODULE__, self()},
        [:tether, :connection, :up],
        fn _, _, meta, test -> send(test, {:connection_up, meta.role, meta.id}) end,
        self()
      )

      on_exit(fn -> :telemetry.detach({__MODULE__, self()}) end)

      l = arrivals(tcp())
      port = Tether.address(l)

      {s, {:ready, 1}} =
        Wire.handshake(port, protocol: "greeting", hello: %{id: "seen"}, here: false)

      assert [arriving] = server_peers(l)
      assert Tether.peers(l) == []
      assert Tether.whereis(l, "seen") == nil
      assert Tether.Test.Peers.info(arriving).status == :down
      assert {:error, :disconnected} = Tether.call(arriving, :me)
      # (The handler hears every test's connections: this one's id only.)
      refute_received {:connection_up, :server, "seen"}

      :ok = Wire.send_term(s, Wire.here())
      assert_receive {:connection_up, :server, "seen"}, 2_000
      assert Tether.peers(l) == [{"seen", arriving}]
      assert Tether.whereis(l, "seen") == arriving
      assert Tether.Test.Peers.info(arriving).status == :up
    end

    test "is closed, having evicted no one, when another connection under its id says :here first" do
      l = arrivals(tcp())
      port = Tether.address(l)

      {first, {:ready, 1}} =
        Wire.handshake(port, protocol: "greeting", hello: %{id: "w"}, here: false)

      {second, {:ready, 1}} =
        Wire.handshake(port, protocol: "greeting", hello: %{id: "w"}, here: false)

      :ok = Wire.send_term(second, Wire.here())
      assert eventually(fn -> match?([{"w", _}], Tether.peers(l)) end)
      [{"w", live}] = Tether.peers(l)

      # The first is overtaken: whatever it says now, it does not arrive.
      _ = Wire.send_term(first, Wire.here())
      assert {:error, :closed} = :gen_tcp.recv(first, 0, 2_000)
      assert Tether.peers(l) == [{"w", live}]

      # The one that arrived is still served.
      :ok = Wire.send_term(second, {:call, 0, :me, nil})
      assert {:ok, {:reply, 0, {:you, "w", :paid}}} = first_answer(second)
    end
  end

  describe "a client" do
    test "says :here first, before anything else it sends" do
      {fake, port} = fake_server()

      _c = arriving_dial(transport: :tcp, anyone: true, host: "127.0.0.1", port: port)
      {:ok, s} = :gen_tcp.accept(fake, 2_000)
      :ok = Wire.welcome(s, %{site: "by hand"})
      :ok = Wire.send_term(s, Wire.ready())

      assert {:ok, :here} = Wire.recv_term(s, 2_000)
      seen_up()
    end
  end

  describe "a client makes sure it reached the server it meant" do
    # The handshake doesn't name the server (formal/handshake's
    # intended_server): any server with the secret and contract could
    # answer. The server's hello is under its proof, so the client checks
    # it before sending its own.
    test "one that reaches another server never sends its hello, and keeps dialing" do
      listener = greeting_server("b")
      {:ok, c} = Tether.connect(expecting("a", port: Tether.address(listener)))

      for _ <- 1..3, do: assert_receive({:checked, %{site: "b"}}, 2_000)
      refute_received {:server_authenticated, _}
      assert Tether.Test.Peers.info(c).status == :down
      assert Tether.peers(listener) == []

      GenServer.stop(c)
      GenServer.stop(listener)
    end

    test "one that reaches the server it meant comes up" do
      listener = greeting_server("a")
      {:ok, c} = Tether.connect(expecting("a", port: Tether.address(listener)))

      assert_receive {:checked, %{site: "a"}}, 2_000
      assert_receive {:server_authenticated, %{id: "c"}}, 2_000
      assert eventually(fn -> up?(c) end, 3_000)

      GenServer.stop(c)
      GenServer.stop(listener)
    end

    test "the handshake says why, and closes before the client's proof" do
      listener = greeting_server("b")
      opts = expecting("a", port: Tether.address(listener))
      instance = :crypto.strong_rand_bytes(16)

      dial = fn opts ->
        {:ok, t} = Tether.Transport.connect(:tcp, "127.0.0.1", opts[:port], opts, 1_000)
        Tether.Handshake.client(t, opts, %{id: "c"}, instance)
      end

      assert {:error, {:server_refused, :wrong_site}} = dial.(opts)

      capture_log(fn ->
        assert {:error, {:server_refused, :raised}} =
                 dial.(Keyword.put(opts, :authenticate, fn _ -> raise "no" end))
      end)

      test = self()

      slow = fn _ ->
        send(test, {:slow, self()})
        # An authenticate that never answers: the timeout is what is tested.
        Process.sleep(:infinity)
      end

      capture_log(fn ->
        assert {:error, {:server_refused, :timeout}} =
                 dial.(
                   opts
                   |> Keyword.put(:authenticate, slow)
                   |> Keyword.put(:authenticate_timeout, 100)
                 )
      end)

      assert_received {:slow, pid}
      assert eventually(fn -> not Process.alive?(pid) end, 3_000)
      refute_received {:server_authenticated, _}
      GenServer.stop(listener)
    end
  end

  describe "old handshake forms" do
    test "a proof carrying revision 4's {hello, shape, instance, window}, or less, is refused" do
      {_l, port} = listen(protocol: "gaps")

      for said <- [{%{}, nil}, {%{}, "run"}, {%{}, nil, "run", Wire.window()}] do
        s = Wire.open(port)
        :ok = Wire.send_term(s, Wire.hello("gaps"))

        assert {:ok, {:welcome, 7, <<5::32, 6::32, 7::32>>, 1, _, <<1_048_576::32>>, _, _, _}} =
                 Wire.recv_term(s)

        :ok = Wire.send_term(s, {:proof, nil, :erlang.term_to_binary(said)})
        assert {:ok, {:refused, :bad_hello}} = Wire.recv_term(s), inspect(said)
        :gen_tcp.close(s)
      end
    end

    test "revision 4's hello, one revision as an integer, is no hello" do
      {_l, port} = listen(protocol: "gaps")
      s = Wire.open(port)
      first = {:hello, 4, "gaps", :crypto.strong_rand_bytes(16), :crypto.strong_rand_bytes(32)}
      :ok = Wire.send_term(s, first)
      assert {:ok, {:refused, :not_a_hello}} = Wire.recv_term(s)
      :gen_tcp.close(s)
    end

    test "a :ready that says no window is not taken" do
      {:ok, ls} = :gen_tcp.listen(0, [:binary, packet: 4, active: false, ip: {127, 0, 0, 1}])
      {:ok, port} = :inet.port(ls)

      c = dial(port, protocol: "gaps", backoff_ms: {5_000, 5_000})

      {:ok, s} = :gen_tcp.accept(ls, 2_000)
      :ok = Wire.welcome(s)
      :ok = Wire.send_term(s, {:ready, :erlang.term_to_binary(nil), nil})
      # Coming up is what must not happen, so this waits the whole time.
      assert never(fn -> up?(c) end, 300)
      assert Tether.Test.Peers.info(c).status == :down
    end
  end

  describe "a shared secret" do
    test "both sides that hold it connect, and handlers get the assigns authenticate gave" do
      {_listener, port} = listen_greeting(secret: @secret)
      peer = dial_greeting(port, secret: @secret)
      assert eventually(fn -> up?(peer) end, 2_000)
      assert {:ok, {:you, "node-1", :paid}} = Tether.call(peer, :me)
    end

    test "a client with the wrong secret, or none, is refused" do
      {_listener, port} = listen_greeting(secret: @secret)
      wrong = dial_greeting(port, secret: :crypto.strong_rand_bytes(32))
      none = dial_greeting(port, [])
      assert never(fn -> up?(wrong) end, 300)
      refute Tether.Test.Peers.info(none).status == :up
    end

    test "a client never talks to a server that cannot prove it" do
      {_listener, port} =
        listen_greeting(authenticate: fn _ -> flunk("the client finished a handshake") end)

      peer = dial_greeting(port, secret: @secret)
      assert never(fn -> up?(peer) end, 300)
    end

    test "never crosses the wire, and a proof from one handshake is no use in another" do
      {_listener, port} = listen_greeting(secret: @secret)
      versions = Wire.pack([1])

      # The handshake written out from the docs, independently of the
      # code: if they ever disagree, this fails.
      handshake = fn proof_for ->
        s = Wire.open(port)
        nonce = :crypto.strong_rand_bytes(32)
        hello = :erlang.term_to_binary(Wire.said(%{id: "node-1"}))

        :ok =
          Wire.send_term(s, {:hello, <<5::32>>, "greeting", versions, <<1_048_576::32>>, nonce})

        {:ok, frame} = :gen_tcp.recv(s, 0, 1_000)
        refute :binary.match(frame, @secret) != :nomatch

        {:welcome, 5, <<5::32, 6::32, 7::32>>, 1, ^versions, <<1_048_576::32>>, theirs,
         server_nonce, server_mac} = :erlang.binary_to_term(frame)

        transcript =
          Tether.Canonical.encode(
            {5, [5], [5, 6, 7], "greeting", [1], [1], 1, 1_048_576, 1_048_576, nonce,
             server_nonce, <<>>}
          )

        framed = [<<byte_size(transcript)::32>>, transcript]

        assert server_mac ==
                 :crypto.mac(:hmac, :sha256, @secret, ["tether server", 0, framed, theirs])

        proof = proof_for.([framed, hello])
        :ok = Wire.send_term(s, {:proof, proof, hello})
        {:ok, frame} = :gen_tcp.recv(s, 0, 1_000)
        {:erlang.binary_to_term(frame), proof}
      end

      honest = &:crypto.mac(:hmac, :sha256, @secret, ["tether client", 0, &1])
      assert {{:ready, _window, _proof}, recorded} = handshake.(honest)
      assert {{:refused, :not_allowed}, _} = handshake.(fn _ -> recorded end)
    end
  end

  describe "the canonical encoding proofs hash" do
    test "is fixed bytes, so two OTP releases always agree" do
      # Written out by hand: if this changes, every proof changes.
      assert Tether.Canonical.encode({:a, 1, "x", [], %{b: 2.0}}) ==
               <<?t, 5::32, ?a, 1::32, "a", ?i, 1::32, "1", ?b, 1::32, "x", ?l, 0::32, ?m, 1::32,
                 ?a, 1::32, "b", ?f, 2.0::float-64>>

      assert Tether.Canonical.encode(%{b: 1, a: 2}) == Tether.Canonical.encode(%{a: 2, b: 1})
      assert_raise ArgumentError, fn -> Tether.Canonical.encode(self()) end
    end
  end

  describe "decoded before proof" do
    # The server reads a stranger's handshake frames as bytes: what it
    # refuses tells nothing of how much it would have decoded, since it
    # decoded nothing. Only the hello bytes inside are ever decoded, and
    # only once proven.
    test "a stranger can't make a server with a secret decode anything" do
      {_listener, port} = listen(secret: @secret)

      refusal = fn frame ->
        s = Wire.open(port)
        :ok = :gen_tcp.send(s, frame)
        {:ok, answer} = Wire.recv_term(s)
        :gen_tcp.close(s)
        answer
      end

      not_a_term = refusal.("\x00\x01 these are not a term")
      decoded = refusal.(:erlang.term_to_binary(List.duplicate(%{"k" => "v"}, 2_000)))

      assert decoded == not_a_term,
             "a stranger's 2,000-map term was decoded and told apart: #{inspect(decoded)} vs #{inspect(not_a_term)}"
    end

    # A frame of max_hello bytes that is 65,400 `[]` would be ~1 MB on the
    # server peer's heap once decoded, from someone who proved nothing.
    # Handshake frames have fixed shapes, so they are matched as bytes
    # (Tether.Frame) and anything else is refused unread.
    test "a server decodes a stranger's first frame, whole, before anything is proven" do
      {_listener, port} = listen(secret: @secret)
      watch_decodes()

      frame = :erlang.term_to_binary(junk())
      assert byte_size(frame) <= 65_536

      s = Wire.open(port)
      :ok = :gen_tcp.send(s, frame)
      assert {:ok, {:refused, _}} = Wire.recv_term(s)

      blown_up = for term <- decoded(), is_list(term), do: bytes_in_memory(term)

      assert blown_up == [],
             "the server decoded a stranger's #{byte_size(frame)}-byte frame into " <>
               "#{inspect(blown_up)} bytes before anything was proven"
    end

    # The client's side: a fake server, holding no secret, answers with a
    # welcome whose `mac` is 65,000 `[]`. The client checks the proof over
    # the welcome's bytes before it decodes anything.
    test "a client decodes a fake server's whole welcome before the server has proven itself" do
      {fake, port} = fake_server()
      watch_decodes()
      _client = dial(port, secret: @secret)

      {:ok, s} = :gen_tcp.accept(fake, 2_000)

      {:ok, {:hello, <<5::32, 6::32, 7::32>>, _name, versions, <<1_048_576::32>>, _nonce}} =
        Wire.recv_term(s)

      welcome =
        {:welcome, 5, <<5::32>>, 1, versions, <<1_048_576::32>>, :erlang.term_to_binary(%{}),
         :crypto.strong_rand_bytes(32), junk(65_000)}

      frame = :erlang.term_to_binary(welcome)
      assert byte_size(frame) <= 65_536
      :ok = :gen_tcp.send(s, frame)
      assert {:error, :closed} = :gen_tcp.recv(s, 0, 2_000)

      blown_up =
        for {:welcome, 5, <<5::32>>, _, _, <<1_048_576::32>>, _, _, mac} <- decoded(),
            is_list(mac),
            do: bytes_in_memory(mac)

      assert blown_up == [],
             "the client decoded an unproven server's #{byte_size(frame)}-byte welcome, " <>
               "#{inspect(blown_up)} bytes of it its junk proof"
    end
  end

  describe "what a stranger can learn, and cannot replay" do
    test "reflection: the server's own proof, sent back as the client's, is refused" do
      # The labels ("tether server\\0", "tether client\\0", "tether
      # ready\\0", then a 32-bit length of the transcript) keep the three
      # proofs apart, though all three cover the same transcript.
      {_listener, port} =
        listen(
          protocol: "greeting",
          handler: Greeter,
          secret: @secret,
          hello: %{site: "here"},
          authenticate: fn h -> {:ok, h.id, %{tier: :free}} end
        )

      s = Wire.open(port)
      :ok = Wire.send_term(s, Wire.hello("greeting"))

      {:ok,
       {:welcome, 7, <<5::32, 6::32, 7::32>>, 1, _versions, <<1_048_576::32>>, server_hello,
        _nonce, server_mac}} =
        Wire.recv_term(s)

      # The server's proof over its own hello, as is; and over the bytes a
      # client would send, which it never made a proof of.
      :ok = Wire.send_term(s, {:proof, server_mac, server_hello})
      assert {:ok, {:refused, :not_allowed}} = Wire.recv_term(s)
    end

    test "a stranger learns the server's hello, its versions, and whether a protocol name is right" do
      # The server proves itself first, so its welcome (its versions, its
      # hello, and a proof anyone can test secret guesses against) goes to
      # anyone who names the protocol, and a wrong name is told
      # `:wrong_protocol`.
      {_listener, port} =
        listen(
          protocol: "greeting",
          versions: [1, 3],
          handler: Greeter,
          secret: @secret,
          hello: %{site: "secret-site"},
          authenticate: fn h -> {:ok, h.id, %{tier: :free}} end
        )

      s = Wire.open(port)
      :ok = Wire.send_term(s, Wire.hello("guess"))
      assert {:ok, {:refused, :wrong_protocol}} = Wire.recv_term(s)

      s = Wire.open(port)
      :ok = Wire.send_term(s, Wire.hello("greeting"))

      assert {:ok,
              {:welcome, 7, <<5::32, 6::32, 7::32>>, 1, versions, <<1_048_576::32>>, hello,
               _nonce, _mac}} =
               Wire.recv_term(s)

      assert Wire.unpack(versions) == [1, 3]
      assert :erlang.binary_to_term(hello) == %{site: "secret-site"}
    end
  end

  describe "an expensive hello from a stranger" do
    test "with a secret, is never decoded: refused at once" do
      {_listener, port} = listen(secret: @secret)
      big = :binary.decode_unsigned(:crypto.strong_rand_bytes(50_000))
      started = System.monotonic_time(:millisecond)

      assert {_, {:refused, :not_allowed}} =
               Wire.handshake(port, protocol: "demo", hello: %{n: big})

      assert System.monotonic_time(:millisecond) - started < 500
    end

    test "without one, what is not a map of plain data is refused at once" do
      {_listener, port} = listen([])
      started = System.monotonic_time(:millisecond)

      for bad <- [%{id: "x", from: self()}, [id: "x"], %URI{}, %{id: fn -> :ok end}] do
        assert {_, {:refused, :bad_hello}} = Wire.handshake(port, protocol: "demo", hello: bad)
      end

      assert System.monotonic_time(:millisecond) - started < 2_000
    end
  end

  describe "a fake server" do
    test "learns nothing of the client's hello, and is never sent it" do
      {fake, port} = fake_server()

      _client =
        dial(port,
          protocol: "greeting",
          secret: @secret,
          hello: %{id: "relay-sjc-7", region: "sjc"}
        )

      {:ok, s} = :gen_tcp.accept(fake, 2_000)
      {:ok, frame} = :gen_tcp.recv(s, 0, 2_000)
      refute frame =~ "relay-sjc-7"

      assert {:hello, <<5::32, 6::32, 7::32>>, "greeting", versions, <<1_048_576::32>>, _nonce} =
               :erlang.binary_to_term(frame)

      welcome =
        {:welcome, 5, <<5::32>>, 1, versions, <<1_048_576::32>>,
         :erlang.term_to_binary(%{site: "x"}), :crypto.strong_rand_bytes(32),
         :crypto.strong_rand_bytes(32)}

      :ok = Wire.send_term(s, welcome)
      assert {:error, :closed} = :gen_tcp.recv(s, 0, 1_000)
    end

    test "that relays to the real server can't take a version out of the client's list" do
      # Both speak 1 and 2. Rewriting the hello to say only 1 would make
      # them speak the older version: the downgrade.
      {_listener, real} = listen(protocol: "demo", versions: [1, 2], secret: @secret)
      {fake, port} = fake_server()
      client = dial(port, protocol: "demo", versions: [1, 2], secret: @secret)

      {:ok, c} = :gen_tcp.accept(fake, 2_000)
      up = Wire.open(real)

      {:ok, {:hello, <<5::32, 6::32, 7::32>>, name, versions, <<1_048_576::32>>, nonce}} =
        Wire.recv_term(c)

      assert Wire.unpack(versions) == [1, 2]

      :ok =
        Wire.send_term(up, {:hello, <<5::32>>, name, Wire.pack([1]), <<1_048_576::32>>, nonce})

      # The real server's welcome, passed on: it picked 1, and its proof
      # covers the list it saw, which isn't the one the client sent.
      {:ok, welcome} = :gen_tcp.recv(up, 0, 2_000)

      assert {:welcome, 5, <<5::32, 6::32, 7::32>>, 1, _, <<1_048_576::32>>, _, _, _} =
               :erlang.binary_to_term(welcome)

      :ok = :gen_tcp.send(c, welcome)
      assert {:error, :closed} = :gen_tcp.recv(c, 0, 1_000)
      refute Tether.Test.Peers.info(client).status == :up
    end

    test "that relays to the real server can't change the pick, or the server's list" do
      {_listener, real} = listen(protocol: "demo", versions: [1, 2], secret: @secret)
      {fake, port} = fake_server()
      client = dial(port, protocol: "demo", versions: [1, 2], secret: @secret)

      {:ok, c} = :gen_tcp.accept(fake, 2_000)
      up = Wire.open(real)
      {:ok, hello} = :gen_tcp.recv(c, 0, 2_000)
      :ok = :gen_tcp.send(up, hello)

      # The welcome with the pick and the server's list rewritten to 1,
      # under the real server's proof of 2 and [1, 2].
      {:ok, {:welcome, 7, revisions, 2, _versions, <<1_048_576::32>>, their, server_nonce, mac}} =
        Wire.recv_term(up)

      :ok =
        Wire.send_term(
          c,
          {:welcome, 7, revisions, 1, Wire.pack([1]), <<1_048_576::32>>, their, server_nonce, mac}
        )

      assert {:error, :closed} = :gen_tcp.recv(c, 0, 1_000)
      refute Tether.Test.Peers.info(client).status == :up
    end
  end

  describe "Frame, read against binary_to_term" do
    property "every legitimate encoding of a hello, welcome or proof reads as binary_to_term does" do
      check all({term, fields} <- shaped(), max_runs: 300) do
        for frame <- encodings(term) do
          assert {:ok, ^term} = safe(frame)
          assert {:ok, ^term} = Frame.read(frame, fields), "refused #{inspect(frame)}"
        end
      end
    end

    property "a frame Frame accepts is a frame binary_to_term reads the same; nothing raises" do
      check all(
              {term, fields} <- shaped(),
              encoding <- member_of(encodings(term)),
              frame <- mutate(encoding),
              max_runs: 3_000
            ) do
        result =
          try do
            Frame.read(frame, fields)
          rescue
            error -> flunk("Frame.read raised #{inspect(error)} on #{inspect(frame)}")
          end

        Frame.head(frame, 5, [{:atom, :hello}, :int])
        for arity <- 2..16, do: Frame.head(frame, arity, [{:atom, :hello}, {:binary, 4, 32}])

        case result do
          {:ok, tuple} ->
            assert {:ok, ^tuple} = safe(frame),
                   "Frame read #{inspect(tuple)}; binary_to_term: #{inspect(safe(frame))}"

          :error ->
            :ok
        end
      end
    end

    test "reading atoms that don't exist makes none" do
      frames =
        for i <- 1..2_000, tag <- [119, 118, 115, 100] do
          <<131, 104, 2>> <> atom("refused", 119) <> atom("r3_never_#{i}_#{tag}", tag)
        end

      Frame.read(hd(frames), @refused)
      before = :erlang.system_info(:atom_count)
      for frame <- frames, do: assert(:error = Frame.read(frame, @refused))
      assert :erlang.system_info(:atom_count) == before
    end

    test "trailing bytes, huge lengths, wrong arities and unknown tags are refused, not raised" do
      nonce = :binary.copy(<<7>>, 32)

      good =
        :erlang.term_to_binary({:hello, <<5::32>>, "demo", <<1::32>>, <<1_048_576::32>>, nonce})

      for frame <- [
            good <> <<0>>,
            good <> :erlang.term_to_binary(:x),
            <<131, 104, 5, 119, 5, "hello", 97, 2, 109, 0xFFFFFFFF::32, "demo">>,
            <<131, 104, 2, 119, 7, "refused", 118, 0xFFFF::16, "x">>,
            <<131, 104, 2, 119, 7, "refused", 118, 300::16, :binary.copy("a", 300)::binary>>,
            <<131, 104, 2, 119, 7, "refused", 119, 3, 0xFF, 0xFE, 0x41>>,
            <<131, 105, 5::32>> <> binary_part(good, 3, byte_size(good) - 3),
            <<131, 104, 4>> <> binary_part(good, 3, byte_size(good) - 3),
            <<131, 104, 255>>,
            <<131>>,
            <<>>,
            <<131, 80, 0, 0, 0, 10, 120, 156>>
          ],
          fields <- [@hello, @welcome, @proof, @refused] do
        assert :error = Frame.read(frame, fields)
        Frame.head(frame, 5, [{:atom, :hello}, :int])
        for arity <- 2..16, do: Frame.head(frame, arity, [{:atom, :hello}, {:binary, 4, 32}])
      end
    end

    # An ATOM_EXT (tag 100) is latin-1: the bytes C3 A9 there are the atom
    # :"Ã©", as binary_to_term reads them, not :é. Read as UTF-8 they
    # would name another atom than the one sent, and a latin-1 byte over
    # 127 that binary_to_term reads would be refused.
    test "a latin-1 atom is read as the atom binary_to_term reads" do
      _ = :é
      _ = :"Ã©"
      frame = <<131, 104, 2>> <> atom("refused", 119) <> <<100, 2::16, 0xC3, 0xA9>>

      assert safe(frame) == {:ok, {:refused, :"Ã©"}}
      assert Frame.read(frame, @refused) == safe(frame)
    end
  end

  describe "the server's first read, from a stranger" do
    setup do
      {_listener, port} = listen(secret: @secret)
      %{port: port}
    end

    test "a hello in every legitimate encoding is welcomed", %{port: port} do
      nonce = :crypto.strong_rand_bytes(32)
      hello = {:hello, <<5::32>>, "demo", <<1::32, 2::32>>, <<1_048_576::32>>, nonce}

      for frame <- encodings(hello) do
        assert {:ok,
                {:welcome, 5, <<5::32, 6::32, 7::32>>, 1, <<1::32>>, <<1_048_576::32>>, _, _, mac}} =
                 answer(port, frame),
               inspect(frame)

        assert byte_size(mac) == 32
      end
    end

    test "garbage is told only :not_a_hello, :handshake, :wrong_protocol, :no_common_version or :compressed, and nothing raises",
         %{port: port} do
      nonce = :crypto.strong_rand_bytes(32)
      one = <<1::32>>
      good = :erlang.term_to_binary({:hello, <<5::32>>, "demo", one, <<1_048_576::32>>, nonce})

      frames = [
        good <> <<0>>,
        :erlang.term_to_binary({:hello, -1, "demo", one, nonce}),
        :erlang.term_to_binary({:hello, 2 ** 40, "demo", one, nonce}),
        :erlang.term_to_binary({:hello, <<5::32>>, :demo, one, <<1_048_576::32>>, nonce}),
        :erlang.term_to_binary({:hello, <<5::32>>, "other", one, <<1_048_576::32>>, nonce}),
        :erlang.term_to_binary({:hello, <<5::32>>, "", one, <<1_048_576::32>>, nonce}),
        :erlang.term_to_binary(
          {:hello, <<5::32>>, String.duplicate("d", 256), one, <<1_048_576::32>>, nonce}
        ),
        :erlang.term_to_binary({:hello, <<5::32>>, "demo", one, <<1_048_576::32>>, "short"}),
        # Versions that are no list of versions: none, not whole, a zero,
        # not ascending, said twice, too many, and one no integer holds.
        :erlang.term_to_binary({:hello, <<5::32>>, "demo", <<>>, <<1_048_576::32>>, nonce}),
        :erlang.term_to_binary(
          {:hello, <<5::32>>, "demo", <<1::32, 2>>, <<1_048_576::32>>, nonce}
        ),
        :erlang.term_to_binary({:hello, <<5::32>>, "demo", <<0::32>>, <<1_048_576::32>>, nonce}),
        :erlang.term_to_binary(
          {:hello, <<5::32>>, "demo", <<2::32, 1::32>>, <<1_048_576::32>>, nonce}
        ),
        :erlang.term_to_binary(
          {:hello, <<5::32>>, "demo", <<1::32, 1::32>>, <<1_048_576::32>>, nonce}
        ),
        :erlang.term_to_binary(
          {:hello, <<5::32>>, "demo", for(v <- 1..33, into: <<>>, do: <<v::32>>),
           <<1_048_576::32>>, nonce}
        ),
        :erlang.term_to_binary(
          {:hello, <<5::32>>, "demo", <<0xFFFFFFFF::32>>, <<1_048_576::32>>, nonce}
        ),
        :erlang.term_to_binary({:hello, <<5::32>>, "demo", [1], <<1_048_576::32>>, nonce}),
        # None this server speaks.
        :erlang.term_to_binary(
          {:hello, <<5::32>>, "demo", <<7::32, 9::32>>, <<1_048_576::32>>, nonce}
        ),
        # Revision 4's hello: a contract's name and fingerprint.
        :erlang.term_to_binary({:hello, 4, "demo", :crypto.strong_rand_bytes(16), nonce}),
        :erlang.term_to_binary(
          {:hello, <<5::32>>, [1, 2, 3], self(), <<1_048_576::32>>, make_ref()}
        ),
        :erlang.term_to_binary(
          {:hello, <<5::32>>, String.duplicate("demo", 500), one, <<1_048_576::32>>, nonce},
          compressed: 9
        ),
        <<131, 104, 5, 119, 5, "hello", 97, 2, 109, 0xFFFFFFFF::32>>,
        <<131, 104, 5, 100, 5::16, "hello", 98, -7::signed-32, 106, 106, 106>>,
        <<131, 104, 5, 119, 5, "hellp", 97, 2>>,
        <<131, 104, 1, 119, 20, "r3_no_such_atom_xyzz">>,
        <<131>>,
        <<1, 2, 3>>,
        <<>>
      ]

      log =
        capture_log(fn ->
          reasons =
            for frame <- frames do
              case answer(port, frame) do
                {:ok, {:refused, reason}} -> reason
                {:ok, {:refused, :no_common_version, _versions}} -> :no_common_version
                {:closed, _} -> :closed
                other -> flunk("#{inspect(frame)} got #{inspect(other)}")
              end
            end

          send(self(), {:reasons, reasons})
          # A crash is what must not happen: time for a report of one from
          # the last refusal to reach the log before it is read.
          Process.sleep(100)
        end)

      assert_received {:reasons, reasons}

      assert Enum.uniq(reasons) --
               [
                 :not_a_hello,
                 :handshake,
                 :wrong_protocol,
                 :no_common_version,
                 :compressed,
                 :closed
               ] ==
               [],
             inspect(reasons)

      # A frame that isn't a term is told :not_a_hello, which says no more
      # than any other refusal; never :not_a_term.
      refute :not_a_term in reasons
      # Each kind of refusal was reached.
      for reason <- [:not_a_hello, :wrong_protocol, :no_common_version, :compressed],
          do: assert(reason in reasons, "#{reason} not among #{inspect(reasons)}")

      refute log =~ "terminating"
      refute log =~ "** ("
    end

    # A stranger sends a good hello, gets a welcome, then a second frame
    # that isn't {:proof, mac, bytes}. It is refused as a wrong proof is,
    # telling the stranger nothing new, and counted in [:tether,
    # :refused], so an operator watching for probing sees it.
    test "a malformed proof is counted in telemetry like any refused hello", %{port: port} do
      test = self()
      id = make_ref()

      :telemetry.attach(
        id,
        [:tether, :refused],
        fn _, _, meta, _ -> send(test, {:refused, meta.what, meta.reason}) end,
        nil
      )

      try do
        {:ok, s} = :gen_tcp.connect(~c"127.0.0.1", port, [:binary, packet: 4, active: false])

        hello =
          {:hello, <<5::32>>, "demo", <<1::32>>, <<1_048_576::32>>, :crypto.strong_rand_bytes(32)}

        :ok = :gen_tcp.send(s, :erlang.term_to_binary(hello))
        {:ok, _welcome} = :gen_tcp.recv(s, 0, 1_000)
        :ok = :gen_tcp.send(s, :erlang.term_to_binary([:proof, "not", "a", "tuple"]))
        :gen_tcp.recv(s, 0, 1_000)
        assert_receive {:refused, :hello, _reason}, 1_000
      after
        :telemetry.detach(id)
      end
    end
  end

  describe "the client's read of a welcome, from a fake server" do
    test "refused reasons and welcomes no binary_to_term would read are refused without a crash" do
      long = :binary.copy("a", 300)

      for frame <- [
            <<131, 104, 2, 119, 7, "refused", 118, 300::16, long::binary>>,
            <<131, 104, 2, 119, 7, "refused", 119, 3, 0xFF, 0xFE, 0x41>>,
            <<131, 104, 2, 119, 7, "refused", 100, 1::16, 0xE9>>,
            <<131, 104, 2, 119, 7, "refused", 119, 20, "r3_no_such_atom_abcd">>,
            :erlang.term_to_binary({:refused, :not_allowed}) <> <<0>>,
            :erlang.term_to_binary(
              {:welcome, 5, <<5::32>>, 1, <<1::32>>, <<1_048_576::32>>, "h",
               :binary.copy(<<1>>, 32), nil},
              compressed: 9
            ),
            # Revision 4's welcome, and versions that are none.
            :erlang.term_to_binary({:welcome, "p", "h", :binary.copy(<<1>>, 32), nil}),
            :erlang.term_to_binary(
              {:welcome, 5, <<5::32>>, 1, <<0::32>>, <<1_048_576::32>>, "h",
               :binary.copy(<<1>>, 32), nil}
            ),
            :erlang.term_to_binary(
              {:welcome, 5, <<5::32>>, 1, <<1, 2, 3>>, <<1_048_576::32>>, "h",
               :binary.copy(<<1>>, 32), nil}
            ),
            <<131, 104, 6, 119, 7, "welcome", 109, 0xFFFFFFFF::32>>
          ] do
        log = fake_answer(frame)
        refute log =~ "** (", "#{inspect(frame)}: #{log}"
        refute log =~ "terminating"
      end
    end
  end
end
