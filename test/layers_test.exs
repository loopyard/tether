defmodule Tether.LayersTest do
  @moduledoc """
  The library is layers that could be packages. This holds the code to
  it, by what each compiled module calls:

    * what may be said (the codec, the canonical bytes, and the handler
      behaviour) calls nothing of the others;
    * the rules (casts, calls, the listener's registry, ...) call nothing
      of ours at all;
    * the core (what a connection decides) calls the rules, and asks the
      codec what may be said, and nothing else of ours;
    * the link (what carries frames) calls nothing of the others.

  Only the connection (Peer, Listener, Handshake, ...) knows them all.

  The rules and the core are also pure: data in, data out. They call no
  process, clock, socket, log or dice, which is what lets Lean prove
  them and TLA+ traces replay through them.

  Every module of the application is in exactly one layer: a new one
  fails here until it is given its place.
  """
  use ExUnit.Case, async: true

  @said [Tether.Codec, Tether.Canonical, Tether.Handler]

  @rules [
    Tether.Ahead,
    Tether.Backoff,
    Tether.Calls,
    Tether.Casts,
    Tether.Frame,
    Tether.Listener.Admission,
    Tether.Listener.Addresses,
    Tether.Listener.Registry,
    Tether.Outbox,
    Tether.Resume,
    Tether.Running,
    Tether.Streams
  ]

  @core [Tether.Peer.Core]
  # What the core may call of ours: the rules, and the codec's checks.
  @core_calls [
    Tether.Backoff,
    Tether.Calls,
    Tether.Casts,
    Tether.Outbox,
    Tether.Running,
    Tether.Streams,
    Tether.Codec
  ]

  @link [
    Tether.Authority,
    Tether.Transport,
    Tether.Transport.InMemory,
    Tether.Transport.Local,
    Tether.Transport.Lock,
    Tether.Transport.Memory,
    Tether.Transport.Memory.Listen,
    Tether.Transport.Frames,
    Tether.Transport.Options,
    Tether.Transport.TCP,
    Tether.Transport.TLS
  ]

  @connection [
    :tether,
    Tether,
    Tether.Application,
    Tether.Callback,
    Tether.Handshake,
    Tether.Listener,
    Tether.Listener.Acceptor,
    Tether.Listener.Budget,
    Tether.Listener.Registrar,
    Tether.Client,
    Tether.Options,
    Inspect.Tether.Options,
    Tether.Peer,
    Tether.Peer.Inbox,
    Tether.Peer.Supervisor,
    Tether.Peer.Writer,
    Tether.Stream,
    Tether.Stream.Error,
    Tether.Stream.Keeper,
    Tether.Stream.Keepers,
    Enumerable.Tether.Stream,
    Collectable.Tether.Stream,
    Tether.Telemetry,
    Tether.Watch
  ]

  @layers [
    said: @said,
    rules: @rules,
    core: @core,
    link: @link,
    connection: @connection
  ]

  # What pure code may call outside the application: modules that only
  # compute. Where a module has more in it than that, only the functions
  # named.
  @pure %{
    :lists => :any,
    :maps => :any,
    :queue => :any,
    :unicode => :any,
    # What the compiler leaves behind for `value.field`.
    :elixir_erl_pass => :any,
    Enum => :any,
    Integer => :any,
    Map => :any,
    MapSet => :any,
    String.Chars => :any,
    Exception => [:format],
    Kernel => [:inspect],
    # The dice as data: a seed in, a number and the next seed out.
    :rand => [:uniform_s]
  }

  # And of :erlang: operators, guards and conversions. Nothing that
  # sends, spawns, monitors, links, waits, reads a clock, or keeps
  # anything (the process dictionary, a table, a timer).
  @pure_erlang ~w(+ - * / div rem < > >= =< == /= =:= =/= ++ -- not and or xor andalso orelse
                  abs min max trunc round byte_size bit_size length map_size tuple_size hd tl
                  element setelement map_get is_map_key error get_module_info
                  atom_to_binary binary_to_existing_atom list_to_tuple tuple_to_list
                  iolist_to_binary integer_to_binary binary_part)a

  # The library's modules: those of lib/, not what the tests add
  # (test/support/ is compiled into the application under test).
  defp ours do
    {:ok, modules} = :application.get_key(:tether, :modules)
    lib = Path.expand("../lib", __DIR__) <> "/"

    for module <- modules,
        String.starts_with?(List.to_string(module.module_info(:compile)[:source]), lib),
        do: module
  end

  # What a module calls, read from its compiled code: the .beam on the
  # code path, not what is loaded, which under `mix test --cover` is
  # cover's instrumented copy (`:code.which/1` says `:cover_compiled`,
  # and there is no file).
  defp imports(module) do
    {^module, beam, _file} = :code.get_object_code(module)
    {:ok, {^module, [imports: imports]}} = :beam_lib.chunks(beam, [:imports])
    imports
  end

  # The modules of ours a module calls.
  defp calls(module),
    do: for({m, _f, _a} <- imports(module), m != module, m in ours(), uniq: true, do: m)

  defp calls(modules, into), do: for(m <- modules, c <- calls(m), c in into, do: {m, c})

  # Every call of a module's that is not ours and not known to be pure.
  defp impure(module) do
    for {m, f, a} <- imports(module), m not in ours(), not pure?(m, f), do: {m, f, a}
  end

  defp pure?(:erlang, f), do: f in @pure_erlang or String.starts_with?(Atom.to_string(f), "is_")

  defp pure?(m, f) do
    case @pure do
      %{^m => :any} -> true
      %{^m => functions} -> f in functions
      _ -> false
    end
  end

  test "every module is in exactly one layer" do
    placed = Enum.flat_map(@layers, fn {_layer, modules} -> modules end)

    assert ours() -- placed == [], "modules with no layer: give each one in test/layers_test.exs"
    assert placed -- ours() == [], "layers name modules that are not there"
    assert placed -- Enum.uniq(placed) == [], "modules in more than one layer"
  end

  test "what may be said calls nothing of the connection, the link, the rules or the core" do
    assert calls(@said, @connection ++ @link ++ @rules ++ @core) == []
  end

  test "the handler behaviour calls nothing of ours at all" do
    assert calls(Tether.Handler) == []
  end

  test "the link calls nothing of what may be said, the connection, the rules or the core" do
    assert calls(@link, @said ++ @connection ++ @rules ++ @core) == []
  end

  test "the rules call nothing of ours" do
    assert for(m <- @rules, c <- calls(m), do: {m, c}) == []
  end

  test "the core calls the rules and the codec's checks, and nothing else of ours" do
    assert for(m <- @core, c <- calls(m), c not in @core_calls, do: {m, c}) == []
    # It is made of them: each of the rules a connection lives by is used.
    assert @core_calls -- calls(Tether.Peer.Core) == []
  end

  test "the rules and the core are pure: no process, clock, socket, log or dice" do
    assert for(m <- @rules ++ @core, call <- impure(m), do: {m, call}) == []
  end

  test "the purity check has teeth: the peer's process is not pure" do
    found = for {m, _f, _a} <- impure(Tether.Peer), uniq: true, do: m

    for module <- [Process, GenServer, Logger, System, :crypto],
        do: assert(module in found, "#{inspect(module)} was not seen in Tether.Peer")

    erlang = for {:erlang, f, _a} <- impure(Tether.Peer), uniq: true, do: f
    for f <- [:send, :monitor, :demonitor], do: assert(f in erlang, "#{f} was not seen")
  end

  # Tether is two nodes talking, never distributed Erlang: no module
  # of ours calls what belongs to it (not even `:global.trans/3` as a
  # local lock: `Tether.Transport.Lock` is that).
  test "no module calls distributed Erlang's :global, :rpc, :erpc or :net_kernel" do
    calls =
      for module <- ours(),
          {m, f, a} <- imports(module),
          m in [:global, :global_group, :net_kernel, :erpc, :rpc],
          do: {module, {m, f, a}}

    assert calls == []
  end

  test "the connection is what joins them" do
    assert calls([Tether.Peer, Tether.Handshake], @said) != []
    assert Tether.Handler in calls(Tether.Peer)
    assert calls([Tether.Peer, Tether.Handshake], @link) != []
    assert calls([Tether.Peer], @core) != []
  end
end
