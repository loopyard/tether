defmodule Tether.TransportTest do
  @moduledoc """
  A link is a module. One of your own, passed as `transport:`, carries two
  peers as the built-in ones do, and it alone says what keeps it private.
  Over TCP, frames go out as they are written, with no Nagle delay.
  """
  use ExUnit.Case, async: true

  import Tether.Test.Helpers

  alias Tether.Test.Greeter
  alias Tether.Transport

  @fast [heartbeat_ms: 100, dead_after_ms: 2_000, backoff_ms: {20, 100}]
  @fast_listener Keyword.delete(@fast, :backoff_ms)

  defmodule Marked do
    @moduledoc """
    TCP on loopback, with every frame marked: a frame that isn't is
    refused. Only the callbacks a link must have: no handshake, binding,
    identity or unlisten of its own. Private only when asked to be
    (`marked: true`), so its own rule is the one that holds.
    """
    @behaviour Tether.Transport

    alias Tether.Transport.TCP

    @impl true
    defdelegate connect(host, port, opts, timeout), to: TCP
    @impl true
    defdelegate listen(port, opts), to: TCP
    @impl true
    defdelegate accept(listen, timeout), to: TCP
    @impl true
    defdelegate close(socket), to: TCP
    @impl true
    defdelegate next(socket), to: TCP
    @impl true
    defdelegate give(socket, pid), to: TCP
    @impl true
    defdelegate cap(socket, size), to: TCP
    @impl true
    defdelegate port(listen), to: TCP

    @impl true
    def send(socket, data), do: TCP.send(socket, ["M", data])

    @impl true
    def recv(socket, timeout) do
      case TCP.recv(socket, timeout) do
        {:ok, "M" <> data} -> {:ok, data}
        {:ok, _} -> {:error, :unmarked}
        error -> error
      end
    end

    @impl true
    def classify(socket, message) do
      case TCP.classify(socket, message) do
        {:data, "M" <> data} -> {:data, data}
        {:data, _} -> {:error, :unmarked}
        other -> other
      end
    end

    # Its own option, which Tether would otherwise refuse as unknown.
    @impl true
    def options, do: [:marked]

    @impl true
    def private!(_where, opts, _role) do
      if Keyword.get(opts, :marked) != true, do: raise(ArgumentError, "not marked")
      :ok
    end
  end

  defmodule NotALink do
    @moduledoc false
    def connect(_, _, _, _), do: {:error, :nope}
  end

  # A "greeting" listener on its own port; the caller's options win.
  defp listen(opts) do
    defaults = [
      port: 0,
      protocol: "greeting",
      handler: Greeter,
      hello: %{site: "here"},
      authenticate: fn hello -> {:ok, hello.id, %{tier: :paid}} end
    ]

    listener =
      start_supervised!({Tether.Listener, opts ++ defaults ++ @fast_listener}, id: make_ref())

    {listener, Tether.address(listener)}
  end

  defp dial(port, opts) do
    defaults = [host: "localhost", port: port, protocol: "greeting"]
    start_supervised!({Tether.Peer, opts ++ defaults ++ @fast}, id: make_ref())
  end

  describe "a link of your own" do
    test "carries two peers, every frame through it" do
      {_listener, port} = listen(transport: Marked, marked: true)
      peer = dial(port, transport: Marked, marked: true, hello: %{id: "custom"})

      wait_up(peer)
      assert {:ok, {:you, "custom", :paid}} = Tether.call(peer, :me)
      assert Tether.Test.Peers.info(peer).link == Marked

      # A plain TCP client speaks unmarked frames: the listener's link
      # refuses its hello, and says so in a marked frame.
      {:ok, plain} = Transport.connect(:tcp, "localhost", port, [], 1_000)
      :ok = Transport.send(plain, "hello")
      assert {:ok, "M" <> refused} = Transport.recv(plain, 2_000)
      assert :erlang.binary_to_term(refused, [:safe]) == {:refused, :unmarked}
    end

    test "is wrapped, with the defaults for what it leaves out" do
      {:ok, l} = Transport.listen(Marked, 0, [])
      assert %Transport{mod: Marked, kind: Marked} = l
      {:ok, port} = Transport.port(l)

      me = self()

      task =
        Task.async(fn ->
          with {:ok, c} <- Transport.connect(Marked, "localhost", port, [], 1_000),
               :ok <- Transport.give(c, me),
               do: {:ok, c}
        end)

      {:ok, s} = Transport.accept(l, 1_000)
      {:ok, c} = Task.await(task)

      assert {:ok, ^s} = Transport.handshake(s, [], 1_000)
      assert Transport.binding(s) == <<>>
      assert Transport.identity(s) == %{link: Marked, certificate: nil}

      :ok = Transport.send(c, "one")
      assert {:ok, "one"} = Transport.recv(s, 1_000)

      Transport.close(c)
      assert :ok = Transport.unlisten(l)
      refute Transport.open?(l)
    end

    test "says itself what keeps it private" do
      assert :ok = Transport.private!(Marked, "example.com", [marked: true], :client)

      assert_raise ArgumentError, "not marked", fn ->
        Transport.private!(Marked, "127.0.0.1", [], :server)
      end
    end

    test "a module that isn't one, or an unknown name, is refused as before" do
      for kind <- [NotALink, :udp, Tether.NoSuchModule, "tcp"] do
        assert_raise ArgumentError,
                     "transport must be :memory, :local, :tls or :tcp, got #{inspect(kind)}",
                     fn -> Transport.private!(kind, nil, [], :client) end
      end
    end
  end

  describe "over TCP" do
    test "frames go as they are written: TCP_NODELAY on both ends" do
      {listener, port} = listen(transport: :tcp, anyone: true)
      client = dial(port, transport: :tcp, anyone: true, host: "127.0.0.1", hello: %{id: "a"})
      assert eventually(fn -> Tether.whereis(listener, "a") end)

      for peer <- [client, Tether.whereis(listener, "a")] do
        # The peer's socket: no public function gives it.
        %{transport: %{socket: socket}} = :sys.get_state(peer)
        assert {:ok, [nodelay: true]} = :inet.getopts(socket, [:nodelay])
      end
    end
  end

  test "closing doesn't wait for what a peer that stopped reading was sent, once let go" do
    secret = String.duplicate("k", 32)
    at = [ip: "127.0.0.1", secret: secret]
    dial = [secret: secret, socket: [sndbuf: 8_192, high_watermark: 50_000_000]]

    for {kind, accept} <- [
          tcp: &Transport.accept(&1, 5_000),
          tls: fn l ->
            with {:ok, t} <- Transport.accept(l, 5_000), do: Transport.handshake(t, [], 5_000)
          end
        ] do
      {:ok, l} = Transport.listen(kind, 0, at)
      {:ok, port} = Transport.port(l)
      test = self()

      far =
        spawn_link(fn ->
          {:ok, _t} = accept.(l)
          send(test, :accepted)
          Process.sleep(:infinity)
        end)

      {:ok, t} = Transport.connect(kind, "127.0.0.1", port, dial, 5_000)
      assert_receive :accepted, 5_000
      :ok = Transport.handshaking(t, 10_000_000)
      :ok = Transport.send(t, :binary.copy("x", 5_000_000))
      :ok = Transport.abandon(t)
      {us, _} = :timer.tc(fn -> Transport.close(t) end)
      assert us < 3_000_000, "#{kind}: closing took #{div(us, 1_000)} ms"
      Process.unlink(far)
      Process.exit(far, :kill)
      Transport.unlisten(l)
    end
  end
end
