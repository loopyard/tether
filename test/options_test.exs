defmodule Tether.OptionsTest do
  @moduledoc """
  Options are checked against one schema (`Tether.Options`) in the
  caller, before anything is started: a misspelled option, one that belongs
  to the other side, a bad limit or a bad timeout raises there, naming what
  was wrong. Every default is resolved in that one place.
  """
  use ExUnit.Case, async: true

  import Tether.Test.Helpers

  alias Tether.Options
  alias Tether.Test.Greeter

  @secret "SUPERSECRET-" <> String.duplicate("x", 30)

  defp client(opts),
    do:
      opts ++
        [
          protocol: "greeting",
          transport: :tcp,
          host: "127.0.0.1",
          port: 1,
          hello: %{id: "x"},
          secret: @secret
        ]

  defp listener(opts),
    do:
      opts ++
        [
          protocol: "greeting",
          handler: Greeter,
          transport: :tcp,
          hello: %{site: "here"},
          secret: @secret
        ]

  # What starting gave: the message of an ArgumentError, raised in the
  # caller or returned as the start's error, or the pid if it started.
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

  describe "a mistake raises in the caller, before anything starts" do
    test "a misspelled option, naming it and what was meant" do
      {:links, before} = Process.info(self(), :links)

      error =
        assert_raise ArgumentError, fn -> Tether.connect(client(secert: @secret)) end

      assert error.message =~ "secert:"
      assert error.message =~ "did you mean secret:?"
      refute error.message =~ @secret
      # Nothing was started: nothing new is linked to the caller.
      assert Process.info(self(), :links) == {:links, before}

      assert_raise ArgumentError, ~r/max_peer:.*max_peers:/, fn ->
        Tether.listen(listener(max_peer: 10))
      end
    end

    test "an option of the other side's, and Tether's own" do
      assert_raise ArgumentError, "max_peers: is not an option of a client", fn ->
        Tether.connect(client(max_peers: 1))
      end

      assert_raise ArgumentError, "backoff_ms: is not an option of a listener", fn ->
        Tether.listen(listener(backoff_ms: {1, 2}))
      end

      for internal <- [role: :server, listener: self()] do
        assert_raise ArgumentError, ~r/unknown option/, fn ->
          Tether.connect(client([internal]))
        end
      end
    end

    # A frame's length is 32 bits on the wire.
    test "a frame size the wire's length can't say is refused" do
      assert_raise ArgumentError, ~r/max_frame_bytes:/, fn ->
        Tether.connect(client(max_frame_bytes: 5_000_000_000))
      end
    end

    test "no protocol, or one that is not a name" do
      assert_raise ArgumentError, "missing option protocol:", fn ->
        Tether.connect(Keyword.delete(client([]), :protocol))
      end

      assert_raise ArgumentError, "missing option protocol:", fn ->
        Tether.listen(Keyword.delete(listener([]), :protocol))
      end

      for bad <- ["", String.duplicate("x", 256), 7, true, {:a, :b}] do
        assert_raise ArgumentError, ~r/^protocol: must be a string of 1 to 255 bytes/, fn ->
          Tether.connect(client(protocol: bad))
        end
      end
    end

    test "versions that are not a short list of different positive integers" do
      too_many = Enum.to_list(1..33)

      for bad <- [[], 1, [0], [-1], [1, 1], ["1"], [1.0], [2_147_483_648], [1 | 2], too_many] do
        error =
          assert_raise ArgumentError, fn -> Tether.listen(listener(versions: bad)) end

        assert error.message =~ "versions: must be a list of 1 to 32 different positive integers"
      end
    end

    test "a handler that is no module, or has neither callback" do
      assert_raise ArgumentError, ~r/^handler: must be a module/, fn ->
        Tether.listen(listener(handler: Tether.No.Such.Module))
      end

      assert_raise ArgumentError, ~r/^handler: must be a module/, fn ->
        Tether.listen(listener(handler: "Greeter"))
      end

      error = assert_raise ArgumentError, fn -> Tether.listen(listener(handler: Enum)) end
      assert error.message =~ "Enum has none of handle_call/2, handle_cast/2 and handle_stream/2"
      assert error.message =~ "Tether.Handler"
    end

    test "a hello that is not a map of plain data" do
      for bad <- [%{pid: self()}, %URI{}, %{f: fn -> :ok end}] do
        assert_raise ArgumentError, ~r/^hello: must be a map of plain data/, fn ->
          Tether.connect(client(hello: bad))
        end
      end

      assert_raise ArgumentError, ~r/^hello: must be a map/, fn ->
        Tether.connect(client(hello: [id: "x"]))
      end
    end

    test "a timeout of :infinity, on any option" do
      for key <- Options.keys(:client) ++ Options.keys(:listener),
          match?({:ms, _}, Options.spec(key).check) do
        start =
          if key in Options.keys(:client),
            do: fn -> Tether.connect(client([{key, :infinity}])) end,
            else: fn -> Tether.listen(listener([{key, :infinity}])) end

        assert_raise ArgumentError, ~r/#{key}:.*:infinity/, start
      end
    end

    test "a misspelled option is named, with what was meant" do
      assert {:argument, message} =
               start_error(fn -> Tether.listen(listener(secert: @secret)) end)

      assert message =~ "secert" and message =~ "secret"

      assert {:argument, message} =
               start_error(fn -> Tether.connect(client(max_call: 5)) end)

      assert message =~ "max_call" and message =~ "max_calls"
      refute message =~ "SUPERSECRET"
    end

    test "a limit that is not a positive integer is refused, not taken as none" do
      for {key, bad} <- [
            max_calls: "100",
            max_calls: nil,
            max_casts: 0,
            max_casts: -1,
            max_frame_bytes: :lots,
            heartbeat_ms: 1.5,
            send_timeout: "1s",
            max_waiting: 0,
            backoff_ms: {0, 10},
            hibernate_after: -1
          ] do
        assert {:argument, message} =
                 start_error(fn -> Tether.listen(listener([{key, bad}])) end),
               "listen #{key}: #{inspect(bad)}"

        assert message =~ to_string(key)

        assert {:argument, _} =
                 start_error(fn -> Tether.connect(client([{key, bad}])) end),
               "connect #{key}: #{inspect(bad)}"
      end
    end

    test "an option only the other side reads is refused at start" do
      Process.flag(:trap_exit, true)
      secret = String.duplicate("s", 32)

      assert %ArgumentError{message: "max_peers: is not an option of a client"} =
               assert_raise(ArgumentError, fn ->
                 Tether.connect(
                   protocol: "greeting",
                   host: "127.0.0.1",
                   port: 1,
                   hello: %{id: "runner"},
                   secret: secret,
                   max_peers: 10
                 )
               end)

      assert %ArgumentError{message: "backoff_ms: is not an option of a listener"} =
               assert_raise(ArgumentError, fn ->
                 Tether.listen(
                   protocol: "greeting",
                   handler: Greeter,
                   port: 0,
                   hello: %{site: "here"},
                   secret: secret,
                   backoff_ms: {1, 2}
                 )
               end)
    end

    test "a role that is neither is refused by name, not a crash in init" do
      Process.flag(:trap_exit, true)

      assert %ArgumentError{message: message} =
               assert_raise(ArgumentError, fn ->
                 Tether.Peer.start_link(
                   protocol: "demo",
                   transport: :tcp,
                   anyone: true,
                   role: :both,
                   host: "127.0.0.1",
                   port: 1
                 )
               end)

      assert message =~ "role:"
    end

    test "a bad timeout raises in the caller, and never reaches the peer" do
      listener = start_supervised!({Tether.Listener, listener([])}, id: make_ref())

      client =
        start_supervised!({Tether.Peer, client(port: Tether.address(listener))},
          id: make_ref()
        )

      wait_up(client)
      ref = Process.monitor(client)

      for bad <- [-1, 1.5, :forever] do
        assert_raise ArgumentError, ~r/timeout must be/, fn -> Tether.call(client, :x, bad) end
        assert_raise ArgumentError, ~r/timeout must be/, fn -> Tether.cast(client, :x, bad) end
        assert_raise ArgumentError, ~r/timeout must be/, fn -> Tether.sync(client, bad) end
      end

      refute_receive {:DOWN, ^ref, _, _, _}, 300
    end
  end

  describe "every default, resolved" do
    test "as the schema says, and derived from the options they follow" do
      o = Options.validate!(client([]), :client)
      assert o.max_frame_bytes == 1_048_576
      assert o.max_cast_bytes == 16 * 1_048_576
      assert o.max_send_queue_bytes == 8 * 1_048_576
      assert o.send_timeout == o.dead_after_ms

      big =
        Options.validate!(
          client(max_frame_bytes: 96 * 1_048_576, heartbeat_ms: 3_000, dead_after_ms: 9_000),
          :client
        )

      assert big.max_cast_bytes == 96 * 1_048_576
      assert big.max_send_queue_bytes == 96 * 1_048_576
      assert big.send_timeout == 9_000

      l = Options.validate!(listener(max_peers: 10, max_handshakes: 50), :listener)
      assert l.max_handshakes == 10
      assert l.port == 0

      for key <- Map.keys(Map.from_struct(o)), do: refute(match?({:derived, _}, Map.get(o, key)))
    end

    test "what is said has one form: a name as text, versions smallest first" do
      o = Options.validate!(client([]), :client)
      assert o.protocol == "greeting"
      assert o.versions == [1]
      assert o.handler == nil

      o = Options.validate!(client(protocol: Coffee.Protocol, versions: [3, 1, 2]), :client)
      assert o.protocol == "Coffee.Protocol"
      assert o.versions == [1, 2, 3]
      assert Options.validate!(client(protocol: :coffee), :client).protocol == "coffee"
    end
  end

  describe "a default is said in one place" do
    # A default is said in one place: the schema (and, for a link used on
    # its own, Tether.Transport.Options, which the schema takes it from).
    test "no module but the schema reads an option with a default of its own" do
      lib = Path.expand("../lib", __DIR__)

      exempt =
        ~w(options.ex transport/options.ex)
        |> Enum.map(&Path.join([lib, "tether", &1]))

      keys =
        Enum.map_join(
          Options.keys(:client) ++ Options.keys(:listener) ++ [:role, :listener],
          "|",
          &Atom.to_string/1
        )

      defaulted =
        ~r/Keyword\.(get|get_lazy|pop)\(\s*[^,()]+,\s*:(#{keys})\b\s*,|\[:(#{keys})\]\s*\|\|/

      found =
        for file <- Path.wildcard(Path.join(lib, "**/*.ex")),
            file not in exempt,
            {line, n} <- Enum.with_index(File.read!(file) |> String.split("\n"), 1),
            Regex.match?(defaulted, line),
            do: "#{Path.relative_to(file, lib)}:#{n}: #{String.trim(line)}"

      assert found == []
    end

    test "the limits table in docs/operations.md and the schema agree on every key and default" do
      table =
        Path.expand("../docs/operations.md", __DIR__)
        |> File.read!()
        |> String.split("\n")
        |> Enum.flat_map(fn line ->
          case Regex.run(~r/^\| `([a-z_]+)` \| ([^|]+) \|/, line) do
            [_, key, default] -> [{String.to_atom(key), String.trim(default)}]
            nil -> []
          end
        end)

      assert Enum.sort(Keyword.keys(table)) == Enum.sort(Options.limits())

      for {key, default} <- table,
          do: assert(default == Options.default_text(key), "#{key}: the table says #{default}")
    end
  end
end
