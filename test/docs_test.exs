defmodule Tether.DocsTest do
  @moduledoc """
  The samples in the README, the `Tether` moduledoc and docs/guide.md
  start as they are written there: each test starts the same child spec,
  with a handler shaped like the one the sample names.
  """
  use ExUnit.Case, async: true
  import ExUnit.CaptureLog

  @secret :crypto.strong_rand_bytes(32)

  test "Erlang callers get ordinary error tuples when a client is down" do
    for result <- [
          :tether.call(:missing_client, :ping),
          :tether.cast(:missing_client, :ping),
          :tether.cast(:missing_client, :ping, 100),
          :tether.sync(:missing_client),
          :tether.sync(:missing_client, 100)
        ] do
      assert result == {:error, :disconnected}
    end
  end

  @tag :capture_log
  test "an Erlang supervisor starts both endpoints and calls an Erlang handler" do
    file = ~c"examples/tether_ping.erl"
    assert {:ok, mod, bin} = :compile.file(file, [:binary, :report, :warnings_as_errors])
    assert {:module, ^mod} = :code.load_binary(mod, file, bin)

    try do
      assert {:ok, {:pong, 42}} = mod.run()
      refute Process.whereis(:ping_client)
    after
      :code.delete(mod)
      :code.purge(mod)
    end
  end

  defmodule Coffee.Shop do
    @moduledoc false
    # The README's shop: headquarters tells it prices.
    @behaviour Tether.Handler

    @impl true
    def handle_cast({:price, item, cents}, _peer) when is_binary(item) and cents in 0..10_000,
      do: :ok
  end

  defmodule Mothership.Handler do
    @moduledoc false
    # docs/guide.md's mothership.
    @behaviour Tether.Handler

    @impl true
    def handle_call({:grant, key}, _peer) when is_binary(key), do: :refused
    def handle_call({:refresh, keys}, _peer) when is_list(keys), do: {:grants, []}
  end

  defmodule Relay.Handler do
    @moduledoc false
    # Not in the guide; the guide's client child spec names one.
    @behaviour Tether.Handler

    @impl true
    def handle_cast({:revoke, key}, _peer) when is_binary(key), do: :ok
  end

  # Starts `module` linked to nothing, with its log kept out of the
  # output; stops it again if it started.
  defp start_quietly(module, opts) do
    {result, _log} = with_log(fn -> start_unlinked(module, opts) end)

    case result do
      {:ok, pid} ->
        GenServer.stop(pid)
        :started

      other ->
        other
    end
  end

  # A listener is a supervisor (Tether.Listener), started linked to
  # nothing as GenServer.start/2 starts a peer.
  defp start_unlinked(Tether.Listener, opts), do: Tether.Test.Listening.start(opts)
  defp start_unlinked(module, opts), do: GenServer.start(module, opts)

  defp why({:error, {%{__exception__: true} = e, _}}), do: Exception.message(e)
  defp why(other), do: inspect(other)

  describe "a sample starts as written" do
    # README: the shop dials headquarters with a secret and no
    # transport:, so over TLS.
    test "README: the shop dials headquarters as written" do
      result =
        start_quietly(Tether.Peer,
          protocol: "coffee",
          handler: Coffee.Shop,
          host: "hq.example",
          port: 4100,
          secret: @secret,
          hello: %{shop: "Main Street"},
          assigns: %{till: self()}
        )

      assert result == :started, "README's connect is refused: #{why(result)}"
    end

    # The Tether moduledoc: the README's coffee shops, the same protocol
    # and the same client, with no transport: (so TLS) and a secret.
    test "Tether moduledoc: the client dials as written" do
      result =
        start_quietly(Tether.Peer,
          protocol: "coffee",
          handler: Coffee.Shop,
          host: "hq.example",
          port: 4100,
          secret: @secret,
          hello: %{shop: "Main Street"}
        )

      assert result == :started, "the moduledoc's connect raises: #{why(result)}"
    end

    # docs/guide.md: the relay dials the mothership by a name off
    # loopback, with a secret and no transport:, so over TLS.
    test "guide: the relay's child spec starts as written" do
      result =
        start_quietly(Tether.Peer,
          protocol: "relay",
          handler: Relay.Handler,
          host: "mothership.internal",
          port: 4900,
          secret: @secret,
          hello: %{node: "machine-1", region: "sjc"}
        )

      assert result == :started, "guide.md's dialing child spec is refused: #{why(result)}"
    end

    # docs/guide.md: the mothership listens on a name off loopback, with
    # a secret and no transport:, so over TLS.
    test "guide: the mothership's listener starts as written" do
      result =
        start_quietly(Tether.Listener,
          protocol: "relay",
          handler: Mothership.Handler,
          port: 0,
          ip: "fly-local-6pn",
          secret: @secret,
          authenticate: fn hello -> {:ok, hello.node} end
        )

      refute match?({:error, {%ArgumentError{}, _}}, result),
             "guide.md's listener child spec is refused: #{why(result)}"
    end
  end
end
