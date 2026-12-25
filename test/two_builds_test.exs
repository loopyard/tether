defmodule Tether.TwoBuildsTest do
  @moduledoc """
  Two builds of an application, in two BEAMs (#71). Every other test
  runs both sides in one VM, so both have the same code and the same
  atoms loaded, and an atom only one side knows can't happen there (#67).

  Here a second BEAM is started with OTP's `:peer`, over its standard
  input and output: no distribution, no node name, no cookie. It runs
  the same Tether, and an application module this BEAM never loads,
  which names an atom made up for the run. That BEAM is the newer build;
  this one, the older. They talk over TLS with a shared secret, as two
  machines would. Neither the atom nor the module is ever made here, and
  the test checks so at the end.
  """
  use ExUnit.Case, async: false

  # A second BEAM takes a second or two to start: tagged, so it can be
  # left out with `--exclude two_beams`, and run by CI with the rest.
  @moduletag :two_beams

  # What this side, the older build, understands: :known, and nothing
  # the newer build added.
  defmodule Older do
    @moduledoc false
    @behaviour Tether.Handler

    @impl true
    def handle_call({:known, n}, _peer), do: {:known, n}

    @impl true
    def handle_cast({:known, n}, peer), do: send(peer.assigns.test, {:cast, n})
  end

  setup do
    fresh = "tether_newer_#{System.unique_integer([:positive])}"
    {:ok, peer, _node} = :peer.start_link(%{connection: :standard_io, args: paths()})
    {:ok, _} = remote(peer, "{:ok, _} = Application.ensure_all_started(:tether); :ok")
    :ok = compile(peer, fresh)

    on_exit(fn ->
      # Never made here, by anything either side said.
      assert_raise ArgumentError, fn -> String.to_existing_atom(fresh) end
      assert Node.list() == []
    end)

    %{peer: peer, fresh: fresh}
  end

  test "a newer client's call, cast and hello with an atom an older server doesn't know", %{
    peer: peer,
    fresh: fresh
  } do
    test = self()
    events = attach([[:tether, :refused]])

    {:ok, listener} =
      Tether.listen(
        protocol: "builds",
        handler: Older,
        secret: String.duplicate("k", 32),
        port: 0,
        authenticate: fn hello -> {:ok, hello["id"], %{test: test}} end
      )

    on_exit(fn -> Tether.stop(listener) end)
    port = Tether.address(listener)

    {:ok, :up} =
      remote(peer, """
      {:ok, c} =
        Tether.connect(protocol: "builds", secret: String.duplicate("k", 32),
          host: "127.0.0.1", port: #{port}, hello: %{"id" => "newer"})
      Process.unlink(c)
      Process.register(c, :newer)
      ref = Tether.watch(c)
      receive do {:tether, ^ref, :up} -> :up after 5_000 -> :never end
      """)

    # The new message is not understood, and only it: the connection
    # stays up, and what both builds know still works on it.
    assert {:ok, {:error, :not_understood}} =
             remote(peer, "Tether.call(:newer, {:#{fresh}, 1})")

    assert_receive {:event, [:tether, :refused], %{what: :call, reason: :undecodable}}, 2_000
    assert {:ok, {:ok, {:known, 2}}} = remote(peer, "Tether.call(:newer, {:known, 2})")

    # A new cast is dropped in its turn; the next is handled, and both
    # are acknowledged.
    assert {:ok, :ok} =
             remote(peer, """
             :ok = Tether.cast(:newer, {:#{fresh}, 3})
             :ok = Tether.cast(:newer, {:known, 4})
             Tether.sync(:newer)
             """)

    assert_receive {:cast, 4}
    refute_received {:cast, 3}
    assert_receive {:event, [:tether, :refused], %{what: :cast, reason: :undecodable}}

    assert {:ok, %{status: :up, connections: 1, revision: 6}} =
             remote(peer, "{:ok, info} = Tether.info(:newer); info")

    # A hello the older server can't decode is refused at the handshake:
    # nothing is up yet to keep. The newer client says which end to
    # upgrade, once, and keeps dialing.
    {:ok, :ok} =
      remote(peer, """
      {:ok, c} =
        Tether.connect(protocol: "builds", secret: String.duplicate("k", 32),
          host: "127.0.0.1", port: #{port}, hello: %{"id" => "other", "os" => :#{fresh}},
          backoff_ms: {50, 100})
      Process.unlink(c)
      Process.register(c, :newer_hello)
      :ok
      """)

    assert_receive {:event, [:tether, :refused], %{what: :hello, reason: :not_a_term}}, 5_000

    assert {:ok, {:refused, :not_a_term}} =
             remote(peer, """
             wait = fn wait ->
               case Tether.info(:newer_hello) do
                 {:ok, %{dial_error: nil}} -> Process.sleep(20) && wait.(wait)
                 {:ok, %{dial_error: error}} -> error
               end
             end
             wait.(wait)
             """)

    :telemetry.detach(events)
  end

  test "a newer server's reply with an atom an older client doesn't know", %{
    peer: peer,
    fresh: fresh
  } do
    {:ok, port} =
      remote(peer, """
      {:ok, l} =
        Tether.listen(protocol: "builds", handler: Tether.TwoBuilds.Newer,
          secret: String.duplicate("k", 32), port: 0,
          authenticate: fn _hello -> {:ok, "older", %{}} end)
      Process.unlink(l)
      Process.register(l, :newer_listener)
      Tether.address(l)
      """)

    test = self()

    {:ok, client} =
      Tether.connect(
        protocol: "builds",
        handler: Older,
        secret: String.duplicate("k", 32),
        host: "127.0.0.1",
        port: port,
        assigns: %{test: test}
      )

    on_exit(fn -> Tether.stop(client) end)
    ref = Tether.watch(client)
    assert_receive {:tether, ^ref, :up}, 5_000

    # It ran there; only its answer is lost here. The connection stays.
    # The caller decodes its reply, and says back to the connection that
    # it could not: a refusal, as one decoded there would have been.
    events = attach([[:tether, :refused]])
    on_exit(fn -> :telemetry.detach(events) end)
    assert {:error, :reply_not_understood} = Tether.call(client, :give)
    assert_receive {:event, [:tether, :refused], %{what: :reply, reason: :undecodable}}, 2_000
    assert {:ok, {:known, 1}} = Tether.call(client, {:known, 1})
    assert {:ok, %{status: :up, connections: 1, revision: 6}} = Tether.info(client)

    # A new cast from the newer server is dropped here, in its turn, and
    # the next is handled: the connection goes on.
    assert {:ok, :ok} =
             remote(peer, """
             peer = Tether.whereis(:newer_listener, "older")
             :ok = Tether.cast(peer, {:#{fresh}, 2})
             :ok = Tether.cast(peer, {:known, 3})
             Tether.sync(peer)
             """)

    assert_receive {:cast, 3}
    refute_received {:cast, 2}
    assert {:ok, %{status: :up, connections: 1}} = Tether.info(client)
  end

  test "a newer server's hello with an atom an older client doesn't know", %{
    peer: peer,
    fresh: fresh
  } do
    {:ok, port} =
      remote(peer, """
      {:ok, l} =
        Tether.listen(protocol: "builds", handler: Tether.TwoBuilds.Newer,
          secret: String.duplicate("k", 32), port: 0, hello: %{"os" => :#{fresh}},
          authenticate: fn _hello -> {:ok, "older", %{}} end)
      Process.unlink(l)
      Tether.address(l)
      """)

    {:ok, client} =
      Tether.connect(
        protocol: "builds",
        secret: String.duplicate("k", 32),
        host: "127.0.0.1",
        port: port,
        backoff_ms: {50, 100}
      )

    on_exit(fn -> Tether.stop(client) end)

    # Nothing is up to keep: the dial fails, and says this side is the
    # older (the warning itself is peer_core_test's).
    assert :hello_not_understood == dial_error(client)
  end

  defp dial_error(client) do
    case Tether.info(client) do
      {:ok, %{dial_error: nil}} -> dial_error(client)
      {:ok, %{dial_error: error}} -> error
    end
  end

  # The code paths of this BEAM, so the other runs the same Tether.
  defp paths, do: Enum.flat_map(:code.get_path(), &[~c"-pa", &1])

  # Code evaluated in the other BEAM. What comes back crosses as a term,
  # so it must name only atoms this side has.
  defp remote(peer, code) do
    {result, _binding} = :peer.call(peer, Code, :eval_string, [code], 30_000)
    {:ok, result}
  end

  # The newer build's handler, compiled there from text: the atom in it
  # is never an atom here.
  defp compile(peer, fresh) do
    {:ok, :ok} =
      remote(peer, """
      defmodule Tether.TwoBuilds.Newer do
        @behaviour Tether.Handler
        def handle_call(:give, _peer), do: {:given, :#{fresh}}
        def handle_call({:known, n}, _peer), do: {:known, n}
        def handle_cast(_message, _peer), do: :ok
      end
      :ok
      """)

    :ok
  end

  defp attach(events) do
    test = self()
    id = "two-builds-#{System.unique_integer([:positive])}"

    :telemetry.attach_many(
      id,
      events,
      fn event, _, meta, _ -> send(test, {:event, event, meta}) end,
      nil
    )

    on_exit(fn -> :telemetry.detach(id) end)
    id
  end
end
