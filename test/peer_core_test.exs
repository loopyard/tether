defmodule Tether.PeerCoreTest do
  @moduledoc """
  `Tether.Peer.Core` as plain data: an event in, the connection and its
  effects out. No process, no socket, no clock: pids, callers and links
  here are atoms.
  """
  use ExUnit.Case, async: true

  alias Tether.Codec
  alias Tether.Peer.Core

  @done %{
    version: 1,
    their_hello: %{},
    window: {1_000, 1_000_000},
    revision: 5,
    max_frame_bytes: 1_048_576,
    id: :shop,
    assigns: %{}
  }

  defp config(role, over) do
    Map.merge(
      %{
        role: role,
        name: "demo",
        handler: :a_handler,
        assigns: %{},
        now: 0,
        rand: :rand.seed_s(:exsss, {1, 2, 3}),
        max_waiting: 10,
        max_calls: 2,
        max_call_bytes: 1_000_000,
        max_casts: 4,
        max_cast_bytes: 10_000,
        max_send_queue: 10_000,
        call_timeout: 5_000,
        cast_timeout: 7_000,
        heartbeat: 100,
        dead_after: 300,
        backoff: {100, 1_000},
        shutdown_grace: 5_000,
        handshake_timeout: 10_000,
        linger: 1_000,
        flush: 500,
        big_frame: 65_536,
        max_frame: 1_048_576
      },
      Map.new(over)
    )
  end

  # Every event in turn; the connection, and everything it said to do.
  defp go(core, events) do
    Enum.reduce(events, {core, []}, fn event, {core, done} ->
      {core, effects} = Core.handle(core, event)
      {core, done ++ effects}
    end)
  end

  defp new(role, over \\ []), do: Core.new(config(role, over))

  defp up(role, over \\ [])

  defp up(:client, over),
    do: new(:client, over) |> go([:start, {:connected, @done}, {:armed, 0}]) |> elem(0)

  # A server is up once its client has said :here and the listener has
  # taken it.
  defp up(:server, over) do
    new(:server, over)
    |> go([
      :start,
      {:accepted, :socket},
      {:handshaken, {:ok, @done}},
      {:armed, 0},
      {:data, Codec.frame(:here), 0},
      {:registered, :ok, 0}
    ])
    |> elem(0)
  end

  defp data(envelope, now \\ 0), do: {:data, Codec.frame(envelope), now}

  # A message is handed to the core as its bytes, as `Tether.call/3`
  # and `Tether.cast/3` hand it.
  defp call(who, message, by \\ 1_000, now \\ 0),
    do: {:request, {who, :tag}, {:call, Codec.encode(message), by}, now}

  defp cast(who, message, by \\ 1_000, now \\ 0),
    do: {:request, {who, :tag}, {:cast, Codec.encode(message), by}, now}

  defp sync(who, by, now \\ 0), do: {:request, {who, :tag}, {:sync, by}, now}

  # What was sent, with each message and reply read back from its bytes.
  defp sent(effects), do: for({:send, envelope, _bytes} <- effects, do: read(envelope))

  defp read({:call, ref, bytes, left}), do: {:call, ref, :erlang.binary_to_term(bytes), left}
  defp read({:cast, seq, bytes}), do: {:cast, seq, :erlang.binary_to_term(bytes)}
  defp read({:reply, ref, bytes}), do: {:reply, ref, :erlang.binary_to_term(bytes)}
  defp read(envelope), do: envelope

  # What callers were told; a reply as what it decodes to.
  defp replies(effects),
    do: for({:reply, {who, :tag}, answer} <- effects, do: {who, answered(answer)})

  defp answered({:reply, bytes}), do: {:ok, :erlang.binary_to_term(bytes)}
  defp answered(answer), do: answer
  # How the connection ended, if it did: what :telemetry is told.
  defp ended(effects),
    do: for({:telemetry, :connection, _meta, [status, reason]} <- effects, do: {status, reason})

  defp meta_free({:telemetry, event, _meta, args}), do: {:telemetry, event, :_, args}
  defp meta_free(effect), do: effect

  defp no_logs(effects), do: Enum.reject(effects, &(elem_or(&1) in [:log, :telemetry]))
  defp elem_or(effect) when is_tuple(effect), do: elem(effect, 0)
  defp elem_or(effect), do: effect

  describe "coming up" do
    test "a client starts its heartbeat and dials" do
      {core, effects} = Core.handle(new(:client), :start)
      assert effects == [{:start_timer, :heartbeat, 100}, :dial]
      assert Core.phase(core) == :connecting
      assert core.status == :down
    end

    test "a client that connected arms its link, and is up once it is armed" do
      {core, _} = Core.handle(new(:client), :start)
      {core, effects} = Core.handle(core, {:connected, @done})
      assert effects == [:arm]
      assert core.status == :down

      {core, effects} = Core.handle(core, {:armed, 7})

      assert [
               :open,
               {:send, :here, _},
               {:tell, [], :up},
               {:telemetry, :connection, meta, [:up, nil]}
             ] = effects

      assert meta == %{name: "demo", role: :client, id: nil, version: 1, revision: 5, up_at: 7}
      assert Core.phase(core) == :up
      assert core.up_at == 7
      assert core.conn == 1
    end

    test "a link that fails before it is armed was never up: closed, and dialed again" do
      {core, _} = go(new(:client), [:start, {:connected, @done}])
      {core, effects} = Core.handle(core, {:link_down, :einval})
      assert [:close, {:start_timer, :connect, wait}] = effects
      assert wait in 100..1_000
      assert Core.phase(core) == :backing_off
    end

    test "a dial that failed is tried again after a wait that grows" do
      {core, _} = Core.handle(new(:client), :start)
      {core, effects} = Core.handle(core, {:not_connected, :econnrefused})

      assert [{:log, :debug, "tether: demo: could not connect: :econnrefused"}, timer] = effects
      # Even the first wait is spread, from min to twice it.
      assert {:start_timer, :connect, first} = timer
      assert first in 100..200
      assert core.attempt == 1
      assert %{failed_dials: 1, dial_error: :econnrefused} = Core.info(core, 0)
      assert Core.phase(core) == :backing_off

      {core, effects} = Core.handle(core, :connect)
      assert effects == [:dial]
      assert Core.phase(core) == :connecting
      # Already dialing: the timer of an older wait does nothing.
      assert {^core, []} = Core.handle(core, :connect)

      {core, [_, {:start_timer, :connect, wait}]} = Core.handle(core, {:not_connected, :nxdomain})
      assert wait in 100..400
      assert core.attempt == 2
    end

    test "clients that lost a server at once do not all dial again after the same wait" do
      firsts =
        for seed <- 1..50 do
          core = Core.new(%{config(:client, []) | rand: :rand.seed_s(:exsss, seed)})
          {core, _} = Core.handle(core, :start)
          {_, [_, {:start_timer, :connect, wait}]} = Core.handle(core, {:not_connected, :closed})
          wait
        end

      assert Enum.all?(firsts, &(&1 in 100..200))
      assert length(Enum.uniq(firsts)) > 10
    end

    test "a client turned away as replaced waits, its watchers hear, and it dials again" do
      {core, _} = go(new(:client), [:start, {:watch, {:w, :tag}, :w}])
      {core, effects} = Core.handle(core, {:not_connected, {:refused, :replaced}})

      assert [
               {:start_timer, :connect, _},
               {:tell, [:w], :replaced},
               {:telemetry, :connection, _, [:replaced, :replaced]}
             ] = effects

      assert Core.phase(core) == :replaced
      assert {core, [:dial]} = Core.handle(core, :connect)

      # Turned away again: it waits again, and its watchers are not told twice.
      {core, effects} = Core.handle(core, {:not_connected, {:refused, :replaced}})
      assert [{:start_timer, :connect, _}] = effects
      assert Core.phase(core) == :replaced

      # Let in (the run that replaced it has gone): it is up, and says so.
      {core, _} = Core.handle(core, :connect)
      {core, _} = Core.handle(core, {:connected, @done})
      {core, effects} = Core.handle(core, {:armed, 0})
      assert Core.phase(core) == :up
      assert {:tell, [:w], :up} in effects
    end

    test "a server waits for its socket, shakes hands, and is up when its client has said :here" do
      {core, effects} = Core.handle(new(:server), :start)

      assert effects == [
               {:start_timer, :heartbeat, 100},
               {:start_timer, :handshake_timeout, 10_000}
             ]

      assert Core.phase(core) == :waiting

      {core, effects} = Core.handle(core, {:accepted, :socket})
      assert effects == [{:handshake, :socket}]
      assert Core.phase(core) == :handshaking
      # A second socket is not taken.
      assert {^core, []} = Core.handle(core, {:accepted, :another})

      {core, effects} = Core.handle(core, {:handshaken, {:ok, %{@done | assigns: %{a: 1}}}})
      assert effects == [:arm]
      assert {core.id, core.assigns} == {:shop, %{a: 1}}

      {core, []} = Core.handle(core, {:armed, 0})
      assert Core.phase(core) == :arriving
      {core, [:register]} = Core.handle(core, data(:here))
      {core, [_, :open | _]} = Core.handle(core, {:registered, :ok, 0})
      assert Core.phase(core) == :up
      # Up before the deadline: its timer does nothing.
      assert {^core, []} = Core.handle(core, :handshake_timeout)
    end

    test "a server whose handshake refuses, fails, dies or is too slow stops" do
      {core, _} = go(new(:server), [:start, {:accepted, :socket}])

      assert {_, [{:telemetry, :refused, _, [:hello, :bad_proof]}, {:stop, :normal}]} =
               Core.handle(core, {:handshaken, {:refused, :bad_proof}})

      assert {_, [{:stop, :normal}]} = Core.handle(core, {:handshaken, {:error, :closed}})
      assert {_, [{:stop, :normal}]} = Core.handle(core, :handshaker_down)
      assert {_, [{:log, :debug, _}, {:stop, :normal}]} = Core.handle(core, :handshake_timeout)
    end
  end

  describe "a call this side makes" do
    test "is not sent while there is no connection" do
      {core, _} = Core.handle(new(:client), :start)

      for request <- [call(:a, {:grant, "h"}), cast(:a, {:note, "x"}), sync(:a, 100)] do
        assert {^core, [{:reply, {:a, :tag}, {:error, :disconnected}}]} =
                 Core.handle(core, request)
      end
    end

    test "is sent with what is left of its caller's time, timed and its caller watched" do
      {core, effects} = Core.handle(up(:client), call(:a, {:grant, "h"}, 1_000, 400))

      assert [
               {:send, {:call, 0, message, 600}, bytes},
               {:start_timer, {:call_timeout, 0}, 600},
               {:monitor, {:call, 0}, :a},
               {:telemetry, :call_start, _, [:grant, 0, _]}
             ] = effects

      # The message as its caller encoded it, framed.
      assert message == Codec.encode({:grant, "h"})
      assert bytes == Codec.frame({:call, 0, {:grant, "h"}, 600})
      assert Core.info(core, 400).pending == 1

      # One that waits forever has no timer, and says so on the wire.
      {_, effects} = Core.handle(core, call(:b, {:grant, "h"}, :infinity))

      assert [
               {:send, {:call, 1, _, nil}, _},
               {:monitor, {:call, 1}, :b},
               {:telemetry, :call_start, _, [:grant, 1, _]}
             ] = effects
    end

    test "is never sent when it is late, not bytes, or there is no room" do
      core = up(:client)
      never = fn core, request -> Core.handle(core, request) |> elem(1) end

      assert never.(core, call(:a, {:grant, "h"}, 100, 101)) ==
               [{:reply, {:a, :tag}, {:error, :timeout}}]

      # Whether a message is plain data is its caller's to check, as it
      # encodes it (`Tether.call/3`); a message handed over as anything
      # but bytes is never sent.
      for request <- [{:call, {:grant, "h"}, 1_000}, {:cast, {:grant, "h"}, 1_000}] do
        assert never.(core, {:request, {:a, :tag}, request, 0}) ==
                 [{:reply, {:a, :tag}, {:error, {:invalid, :not_plain}}}]
      end

      # Turned away busy, and :telemetry is told at which limit.
      {full, _} = go(up(:client, max_waiting: 1), [call(:a, {:grant, "h"})])

      assert [
               {:reply, {:b, :tag}, {:error, :busy}},
               {:telemetry, :busy, _, [:call, :max_waiting]}
             ] =
               never.(full, call(:b, {:grant, "h"}))

      {queued, _} = go(up(:client, max_send_queue: 10), [call(:a, {:grant, "h"})])

      assert [
               {:reply, {:b, :tag}, {:error, :busy}},
               {:telemetry, :busy, _, [:call, :max_send_queue_bytes]}
             ] = never.(queued, call(:b, {:grant, "h"}))
    end

    test "is answered once: its timer and monitor go, and a second answer finds nothing" do
      {core, _} = go(up(:client), [call(:a, {:grant, "h"})])
      {core, effects} = Core.handle(core, data({:reply, 0, {:granted, 9}}))

      # The reply goes to its caller as its bytes, to decode there.
      assert [
               {:cancel_timer, {:call_timeout, 0}},
               {:demonitor, {:call, 0}},
               {:reply, {:a, :tag}, {:reply, reply}},
               {:telemetry, :call, _, [:grant, 0, _, {:ok, nil}]},
               {:read_next, false}
             ] = effects

      assert reply == Codec.encode({:granted, 9})

      assert {_, [{:read_next, false}]} = Core.handle(core, data({:reply, 0, {:granted, 9}}))
      assert {_, []} = Core.handle(core, {:call_timeout, 0})
    end

    test "is told only the reasons Tether gives" do
      answer = fn frame ->
        {core, _} = go(up(:client), [call(:a, {:grant, "h"})])
        {_, effects} = Core.handle(core, data(frame))
        replies(effects)
      end

      # The other side's busy is its word, told apart from this side's.
      assert answer.({:fail, 0, :busy}) == [a: {:error, {:remote, :busy}}]
      assert answer.({:fail, 0, :timeout}) == [a: {:error, :timeout}]
      assert answer.({:fail, 0, :disconnected}) == [a: {:error, :failed}]
      assert answer.({:fail, 0, :not_understood}) == [a: {:error, :not_understood}]
      # A reply is its caller's to check (`Tether.call/3`): handed over
      # as it came.
      assert [a: {:ok, {:nonsense, pid}}] = answer.({:reply, 0, {:nonsense, self()}})
      assert pid == self()
    end

    test "that times out is told so, and the other side is told to stop" do
      {core, _} = go(up(:client), [call(:a, {:grant, "h"})])
      {core, effects} = Core.handle(core, {:call_timeout, 0})

      assert [
               {:demonitor, {:call, 0}},
               {:reply, {:a, :tag}, {:error, :timeout}},
               {:telemetry, :call, _, [:grant, 0, _, {:error, :timeout}]},
               {:send, {:cancel, 0}, _}
             ] = effects

      assert Core.info(core, 0).pending == 0
    end

    test "whose caller goes is forgotten, with no answer, and the other side told to stop" do
      {core, _} = go(up(:client), [call(:a, {:grant, "h"})])
      {core, effects} = Core.handle(core, {:gone, {:call, 0}})

      assert [
               {:cancel_timer, {:call_timeout, 0}},
               {:telemetry, :call, _, [:grant, 0, _, {:error, :caller_gone}]},
               {:send, {:cancel, 0}, _}
             ] = effects

      assert Core.info(core, 0).pending == 0
    end
  end

  describe "a call the other side makes" do
    test "runs in a handler, no longer than its caller waits or call_timeout" do
      {core, effects} = Core.handle(up(:server), data({:call, 0, {:grant, "h"}, 300}))

      # Its message goes to the handler as the bytes it came as, named.
      assert [
               {:start_handler, 0, 0, :grant, bytes},
               {:start_timer, {:handler_timeout, 0}, 300},
               {:read_next, false}
             ] = effects

      assert bytes == Codec.encode({:grant, "h"})

      {core, effects} = Core.handle(core, data({:call, 1, {:grant, "h"}, nil}))

      assert [{:start_handler, 1, 1, _, _}, {:start_timer, {:handler_timeout, 1}, 5_000}, _] =
               effects

      assert Core.info(core, 0).running == 2

      # At max_calls: busy, and nothing is started.
      {_, effects} = Core.handle(core, data({:call, 2, {:grant, "h"}, nil}))

      assert [
               {:send, {:fail, 2, :busy}, _},
               {:telemetry, :busy, _, [:call_in, :max_calls]},
               {:read_next, false}
             ] = effects
    end

    test "is answered busy past max_call_bytes, and its bytes are let go as it ends" do
      frame = fn ref -> data({:call, ref, {:grant, String.duplicate("h", 40)}, nil}) end
      size = byte_size(elem(frame.(0), 1))
      core = up(:server, max_calls: 10, max_call_bytes: 2 * size)

      {core, _} = go(core, [frame.(0), frame.(1)])
      assert Core.info(core, 0).running_bytes == 2 * size

      {_, effects} = Core.handle(core, frame.(2))

      assert [
               {:send, {:fail, 2, :busy}, _},
               {:telemetry, :busy, _, [:call_in, :max_call_bytes]},
               {:read_next, false}
             ] = effects

      # One answers, one is cancelled: nothing is held.
      {core, _} = Core.handle(core, {:answer, 0, {:reply, 0, Codec.encode(:ok)}, nil})
      {core, _} = Core.handle(core, data({:cancel, 1}))
      assert %{running: 0, running_bytes: 0} = Core.info(core, 0)
    end

    test "is answered when its handler answers: once" do
      {core, _} = go(up(:server), [data({:call, 0, {:grant, "h"}, 300})])

      {core, effects} =
        Core.handle(core, {:answer, 0, {:reply, 0, Codec.encode({:granted, 1})}, nil})

      assert [{:cancel_timer, {:handler_timeout, 0}}, {:send, {:reply, 0, _}, _}] = effects
      assert [{:reply, 0, {:granted, 1}}] = sent(effects)

      assert {^core, []} =
               Core.handle(core, {:answer, 0, {:reply, 0, Codec.encode({:granted, 1})}, nil})

      assert {^core, []} = Core.handle(core, {:handler_down, 0})
      assert {^core, []} = Core.handle(core, {:handler_timeout, 0})
    end

    test "is told :raised when its handler dies without answering" do
      {core, _} = go(up(:server), [data({:call, 0, {:grant, "h"}, 300})])

      assert {_, [{:cancel_timer, {:handler_timeout, 0}}, {:send, {:fail, 0, :raised}, _}]} =
               Core.handle(core, {:handler_down, 0})
    end

    test "has its handler stopped at the deadline; its caller is told only at this side's" do
      {core, _} =
        go(up(:server), [
          data({:call, 0, {:grant, "h"}, 300}),
          data({:call, 1, {:grant, "h"}, nil})
        ])

      # The caller's own deadline: it has stopped waiting, and is told nothing.
      {core, effects} = Core.handle(core, {:handler_timeout, 0})
      assert [{:kill_handler, 0}] = no_logs(effects)
      # This side's: told :timeout.
      {core, effects} = Core.handle(core, {:handler_timeout, 1})
      assert [{:kill_handler, 1}, {:send, {:fail, 1, :timeout}, _}] = no_logs(effects)
      assert Core.info(core, 0).running == 0
    end

    test "has its handler stopped when its caller cancels, and then nothing more is said of it" do
      {core, _} = go(up(:server), [data({:call, 0, {:grant, "h"}, 300})])
      {core, effects} = Core.handle(core, data({:cancel, 0}))

      assert effects == [
               {:cancel_timer, {:handler_timeout, 0}},
               {:kill_handler, 0},
               {:read_next, false}
             ]

      assert {^core, []} =
               Core.handle(core, {:answer, 0, {:reply, 0, Codec.encode({:granted, 1})}, nil})

      assert {^core, []} = Core.handle(core, {:handler_down, 0})
      # One that is not running is nothing to do.
      assert {_, [{:read_next, false}]} = Core.handle(core, data({:cancel, 0}))
    end

    test "is refused when its number was said before, or it is not plain data where it is decoded" do
      {core, _} = go(up(:server), [data({:call, 3, {:grant, "h"}, nil})])
      {core, effects} = Core.handle(core, data({:call, 3, {:grant, "h"}, nil}))

      assert [
               {:send, {:fail, 3, :refused}, _},
               {:log, :warning, _},
               {:telemetry, :refused, _, _},
               _
             ] =
               effects

      # One that is not plain data is found so in its handler's process,
      # which says so with its answer. Only the first refusal on a
      # connection is logged.
      {core, effects} = Core.handle(core, data({:call, 4, {:grant, self()}, nil}))
      assert [{:start_handler, handler, 4, :grant, _}, _, _] = effects
      refused = {:call, :grant, :refused, :not_plain}
      {_, effects} = Core.handle(core, {:answer, handler, {:fail, 4, :refused}, refused})

      assert [_, {:send, {:fail, 4, :refused}, _}, {:telemetry, :refused, _, [:call, :not_plain]}] =
               effects
    end

    test "is told :not_understood when this side has no handler" do
      {_, effects} = Core.handle(up(:server, handler: nil), data({:call, 0, {:grant, "h"}, nil}))

      assert [
               {:send, {:fail, 0, :not_understood}, _},
               {:log, :warning, _},
               {:telemetry, :refused, _, [:call, :no_handler]},
               {:read_next, false}
             ] = effects
    end

    test "one no clause of the handler matched is refused, not a failure of this side's" do
      complaint = {:call, :grant, :not_understood, nil}
      {core, _} = go(up(:server), [data({:call, 0, {:grant, "h"}, nil})])

      {core, effects} =
        Core.handle(core, {:answer, 0, {:fail, 0, :not_understood}, complaint})

      assert [
               {:cancel_timer, {:handler_timeout, 0}},
               {:send, {:fail, 0, :not_understood}, _},
               {:log, :warning, text},
               {:telemetry, :refused, _, [:call, :not_understood]}
             ] = effects

      assert text =~ "refused a call: :not_understood"
      # A cast no clause matched is acknowledged as handled, and counted.
      {core, _} = go(core, [data({:cast, 1, {:note, "one"}})])
      {_, effects} = Core.handle(core, {:handled, 1, {:cast, :note, :not_understood, nil}})

      assert {:telemetry, :refused, core_meta, [:cast, :not_understood]} =
               List.keyfind(effects, :telemetry, 0)

      assert core_meta.version == 1
      refute Enum.any?(effects, &match?({:log, _, _}, &1))
    end

    test "a message that is not an atom or a tuple of one has no name, and is run all the same" do
      {_, effects} = Core.handle(up(:server), data({:call, 0, %{"ask" => 1}, nil}))
      assert [{:start_handler, 0, 0, nil, bytes}, _timer, _read] = effects
      assert bytes == Codec.encode(%{"ask" => 1})
    end

    test "a handler that failed is logged once, and counted every time" do
      complaint = {:call, :grant, :bad_reply, :not_plain}

      {core, _} =
        go(up(:server), [
          data({:call, 0, {:grant, "h"}, nil}),
          data({:call, 1, {:grant, "h"}, nil})
        ])

      {core, effects} = Core.handle(core, {:answer, 0, {:fail, 0, :bad_reply}, complaint})

      assert [_, _, {:log, :error, text}, {:telemetry, :failed, _, [:call, :grant, :bad_reply]}] =
               effects

      assert text =~ "grant gave a reply that is not plain data"
      {_, effects} = Core.handle(core, {:answer, 1, {:fail, 1, :bad_reply}, complaint})
      assert [_, _, {:telemetry, :failed, _, _}] = effects
    end
  end

  describe "casts" do
    test "are numbered and sent, and a sync waits until they are acknowledged" do
      {core, effects} = Core.handle(up(:client), cast(:a, {:note, "one"}))
      assert [{:send, {:cast, 1, _}, _}, {:reply, {:a, :tag}, :ok}] = effects
      assert [{:cast, 1, {:note, "one"}}] = sent(effects)

      {core, effects} = Core.handle(core, sync(:s, 500))
      assert effects == [{:monitor, {:sync, 0}, :s}, {:start_timer, {:sync_timeout, 0}, 500}]

      {core, effects} = Core.handle(core, data({:ack, 1}))

      assert effects == [
               {:cancel_timer, {:sync_timeout, 0}},
               {:demonitor, {:sync, 0}},
               {:reply, {:s, :tag}, :ok},
               {:read_next, false}
             ]

      assert Core.info(core, 0).unacknowledged == 0
      # Nothing to wait for now.
      assert {_, [{:reply, {:s, :tag}, :ok}]} = Core.handle(core, sync(:s, 500))
    end

    test "a sync is told :timeout at its time, forgotten if its caller goes, and bounded" do
      {core, _} = go(up(:client, max_waiting: 1), [cast(:a, {:note, "one"}), sync(:s, 500)])

      assert {_, [{:demonitor, {:sync, 0}}, {:reply, {:s, :tag}, {:error, :timeout}}]} =
               Core.handle(core, {:sync_timeout, 0})

      assert {gone, [{:cancel_timer, {:sync_timeout, 0}}]} =
               Core.handle(core, {:gone, {:sync, 0}})

      assert gone.syncs == %{}

      assert {_, [{:reply, _, {:error, :busy}}, {:telemetry, :busy, _, [:sync, :max_waiting]}]} =
               Core.handle(core, sync(:t, 500))

      assert {_, [{:reply, _, {:error, :timeout}}]} = Core.handle(gone, sync(:t, 0))
    end

    test "are refused past the window, and one too big for it could never be sent" do
      {core, _} = go(up(:client, max_casts: 1), [cast(:a, {:note, "one"})])

      assert {_, [{:reply, _, {:error, :busy}}, {:telemetry, :busy, _, [:cast, :cast_window]}]} =
               Core.handle(core, cast(:a, {:note, "two"}))

      assert {_, [{:reply, _, {:error, {:invalid, :too_big}}}]} =
               Core.handle(up(:client, max_cast_bytes: 10), cast(:a, {:note, "one"}))

      assert {_, [{:reply, _, {:error, :timeout}}]} =
               Core.handle(up(:client), cast(:a, {:note, "one"}, 5, 6))

      # Nothing left is late too, as for a call or a sync (test/handback_test.exs).
      assert {_, [{:reply, _, {:error, :timeout}}]} =
               Core.handle(up(:client), cast(:a, {:note, "one"}, 5, 5))
    end

    test "that arrive go to the inbox in order, timed, and are acknowledged when handled" do
      {core, effects} = Core.handle(up(:server), data({:cast, 1, {:note, "one"}}))

      assert effects == [
               {:start_timer, {:cast_timeout, 0}, 7_000},
               {:inbox, {:cast, 1, Codec.encode({:note, "one"})}},
               {:read_next, false}
             ]

      # The second waits its turn: its clock starts when the first is done.
      {core, effects} = Core.handle(core, data({:cast, 2, {:note, "two"}}))
      assert effects == [{:inbox, {:cast, 2, Codec.encode({:note, "two"})}}, {:read_next, false}]

      {core, effects} = Core.handle(core, {:handled, 1, nil})

      assert effects == [
               {:cancel_timer, {:cast_timeout, 0}},
               {:start_timer, {:cast_timeout, 1}, 7_000}
             ]

      {_, effects} = Core.handle(core, {:handled, 2, nil})
      assert [{:cancel_timer, {:cast_timeout, 1}}, {:send, {:ack, 2}, _}] = effects
    end

    test "one that is not plain data still takes its number and its turn" do
      # Found so in the inbox, which says so when it is handled.
      {core, effects} = Core.handle(up(:server), data({:cast, 1, {:revoke, self()}}))
      assert [{:start_timer, _, _}, {:inbox, {:cast, 1, _}}, _] = effects
      {_, effects} = Core.handle(core, {:handled, 1, {:cast, :revoke, :refused, :not_plain}})

      assert [{:log, :warning, _}, {:telemetry, :refused, _, [:cast, :not_plain]} | _] = effects
      assert [{:ack, 1}] = sent(effects)
    end

    test "a gap, or more than the window, ends the connection" do
      {core, effects} = Core.handle(up(:server), data({:cast, 2, {:note, "two"}}))
      assert [{:log, :warning, _}, :close, :kill_inbox, :kill_writer | _] = effects
      assert ended(effects) == [down: :gap]
      assert Core.phase(core) == :stopping

      {core, _} = go(up(:server, max_casts: 1), [data({:cast, 1, {:note, "one"}})])
      {_, effects} = Core.handle(core, data({:cast, 2, {:note, "two"}}))
      assert ended(effects) == [down: :overloaded]
    end

    test "a handler that runs past cast_timeout ends the connection as :stuck" do
      {core, _} = go(up(:server), [data({:cast, 1, {:note, "one"}})])
      # The clock of a cast already handled does nothing.
      assert {^core, []} = Core.handle(core, {:cast_timeout, 7, :note})

      {core, effects} = Core.handle(core, {:cast_timeout, 0, :note})
      assert [{:telemetry, :timeout, _, [:cast, :note]}, {:log, :warning, text} | _] = effects
      assert text =~ "closed as :stuck"
      assert ended(effects) == [down: :stuck]
      assert core.status == :down
    end
  end

  describe "the largest frame the other side reads (said in the handshake)" do
    # Up, with a peer that said it reads frames of at most `bytes`.
    defp up_to(role, bytes) do
      done = %{@done | max_frame_bytes: bytes}

      events =
        case role do
          :client ->
            [:start, {:connected, done}, {:armed, 0}]

          :server ->
            [
              :start,
              {:accepted, :socket},
              {:handshaken, {:ok, done}},
              {:armed, 0},
              data(:here),
              {:registered, :ok, 0}
            ]
        end

      new(role) |> go(events) |> elem(0)
    end

    test "a cast or a call whose frame is bigger is never sent, and one that fits is" do
      core = up_to(:client, 64)
      big = {:note, String.duplicate("x", 64)}

      assert {^core, [{:reply, {:a, :tag}, {:error, {:invalid, :too_big}}}]} =
               Core.handle(core, cast(:a, big))

      assert {^core, [{:reply, {:a, :tag}, {:error, {:invalid, :too_big}}}]} =
               Core.handle(core, call(:a, big))

      {_, effects} = Core.handle(core, cast(:a, {:note, "one"}))
      assert [{:cast, 1, {:note, "one"}}] = sent(effects)
      {_, effects} = Core.handle(core, call(:a, {:note, "one"}))
      assert [{:call, 0, {:note, "one"}, 1_000}] = sent(effects)

      # A frame of exactly the size it said is one it reads.
      exactly = fn bytes -> {:note, String.duplicate("x", bytes)} end
      size = fn message -> byte_size(Codec.frame({:cast, 1, message})) end
      fits = Enum.find(1..64, &(size.(exactly.(&1)) == 64))
      assert {_, [{:send, {:cast, 1, _}, _} | _]} = Core.handle(core, cast(:a, exactly.(fits)))

      assert {_, [{:reply, _, {:error, {:invalid, :too_big}}}]} =
               Core.handle(core, cast(:a, exactly.(fits + 1)))
    end

    test "a reply whose frame is bigger is told to its caller as :bad_reply, and logged once a connection" do
      big = {:granted, String.duplicate("x", 64)}

      {core, _} =
        go(up_to(:server, 64), [
          data({:call, 0, {:grant, "h"}, nil}),
          data({:call, 1, {:grant, "h"}, nil})
        ])

      {core, effects} = Core.handle(core, {:answer, 0, {:reply, 0, Codec.encode(big)}, nil})
      assert [{:fail, 0, :bad_reply}] = sent(effects)
      assert [{:log, :error, text}] = for({:log, _, _} = log <- effects, do: log)
      assert text =~ "more than the other side reads in a frame (its max_frame_bytes: 64)"

      {core, effects} = Core.handle(core, {:answer, 1, {:reply, 1, Codec.encode(big)}, nil})
      assert [{:fail, 1, :bad_reply}] = sent(effects)
      assert [] = for({:log, _, _} = log <- effects, do: log)

      # One that fits goes as it is; so does a failure, whatever its size.
      {core, _} = Core.handle(core, data({:call, 2, {:grant, "h"}, nil}))
      {_, effects} = Core.handle(core, {:answer, 2, {:reply, 2, Codec.encode(:ok)}, nil})
      assert [{:reply, 2, :ok}] = sent(effects)
    end
  end

  describe "a message in parts (#47)" do
    # `bytes` of a message, as the frame that says it comes in parts and
    # then its parts, 65,536 bytes each but the last, as the writer sends
    # them.
    defp in_parts(envelope, bytes) do
      parts = for <<part::binary-size(65_536) <- bytes>>, do: part
      rest = binary_part(bytes, length(parts) * 65_536, rem(byte_size(bytes), 65_536))
      parts = if rest == <<>>, do: parts, else: parts ++ [rest]
      [wire(envelope) | for(part <- parts, do: wire({:part, part}))]
    end

    defp big(n \\ 200_000), do: {:note, :binary.copy("x", n)}

    test "a call, a cast or a reply of more than 64 KB is said as its length, and handed over whole" do
      client = up(:client, max_send_queue: 10_000_000, max_cast_bytes: 10_000_000)
      bytes = Codec.encode(big())
      n = byte_size(bytes)

      {client, effects} = Core.handle(client, call(:a, big(), 1_000))

      assert [{:send_parts, {:call, 0, ^n, 1_000} = head, frame, ^bytes}] =
               for({:send_parts, _, _, _} = e <- effects, do: e)

      assert frame == :erlang.term_to_binary(head)
      size = byte_size(frame) + n
      assert client.outbox.queued - byte_size(Codec.encode(:here)) == size

      {client, effects} = Core.handle(client, cast(:b, big()))

      assert [{:send_parts, {:cast, 1, ^n}, frame, ^bytes}] =
               for({:send_parts, _, _, _} = e <- effects, do: e)

      # What the window counts is the frame and the message.
      assert client.sending.used == byte_size(frame) + n

      # A message of 64 KB goes whole.
      {_client, effects} = Core.handle(client, cast(:c, {:note, :binary.copy("x", 65_000)}))
      assert [{:cast, 2, {:note, _}}] = sent(effects)

      # A reply too.
      {server, _} = Core.handle(up(:server), data({:call, 0, :give, nil}))

      {_server, effects} =
        Core.handle(server, {:answer, 0, {:reply, 0, Codec.encode(big())}, nil})

      assert [{:send_parts, {:reply, 0, ^n}, _, ^bytes}] =
               for({:send_parts, _, _, _} = e <- effects, do: e)
    end

    test "a message in parts is held to the other side's max_frame as a whole" do
      client = %{up(:client) | their_frame: 150_000}
      {_client, effects} = Core.handle(client, call(:a, big()))
      assert replies(effects) == [{:a, {:error, {:invalid, :too_big}}}]
      assert for({:send_parts, _, _, _} = e <- effects, do: e) == []
    end

    test "a call in parts takes its slot when its frame comes, and runs when its last part does" do
      bytes = Codec.encode(big())
      [head | parts] = in_parts({:call, 0, byte_size(bytes), 2_000}, bytes)
      {server, effects} = Core.handle(up(:server, max_calls: 1), head)
      assert for({:start_handler, _, _, _, _} = e <- effects, do: e) == []

      # Its slot is taken: the next call is busy.
      {server, effects} = Core.handle(server, data({:call, 1, :ping, nil}))
      assert sent(effects) == [{:fail, 1, :busy}]

      {server, effects} = go(server, parts)

      assert [{:start_handler, 0, 0, :note, ^bytes}] =
               for({:start_handler, _, _, _, _} = e <- effects, do: e)

      assert {:start_timer, {:handler_timeout, 0}, 2_000} in effects
      assert server.running_bytes == byte_size(elem(head, 1)) + byte_size(bytes)
      assert :queue.is_empty(server.parts)
    end

    test "a call cancelled while its parts come is not run, and its slot is free" do
      bytes = Codec.encode(big())
      [head | parts] = in_parts({:call, 0, byte_size(bytes), nil}, bytes)
      {server, _} = Core.handle(up(:server), head)
      {server, effects} = Core.handle(server, data({:cancel, 0}))
      refute Enum.any?(effects, &match?({:cancel_timer, _}, &1))
      assert server.running_bytes == 0

      {server, effects} = go(server, parts)
      assert for({:start_handler, _, _, _, _} = e <- effects, do: e) == []
      assert server.bodiless == %{}
    end

    test "a call turned away has its parts read and dropped" do
      bytes = Codec.encode(big())
      [head | parts] = in_parts({:call, 0, byte_size(bytes), nil}, bytes)
      {server, effects} = Core.handle(up(:server, handler: nil), head)
      assert sent(effects) == [{:fail, 0, :not_understood}]
      {server, effects} = go(server, parts)
      assert ended(effects) == []
      assert :queue.is_empty(server.parts)
    end

    test "a cast in parts counts against the window from its frame, and the casts after it wait for it" do
      bytes = Codec.encode(big())
      [head | parts] = in_parts({:cast, 1, byte_size(bytes)}, bytes)
      server = up(:server, max_cast_bytes: 300_000)
      {server, effects} = Core.handle(server, head)
      assert for({:inbox, _} = e <- effects, do: e) == []
      assert server.receiving.used == byte_size(elem(head, 1)) + byte_size(bytes)

      # Whole, and after it: held until it is whole.
      {server, effects} = Core.handle(server, data({:cast, 2, {:note, "after"}}))
      assert for({:inbox, _} = e <- effects, do: e) == []

      # A heartbeat counts both: they have come.
      {server, effects} = Core.handle(server, data({:ping, 2, 0}))
      assert ended(effects) == []

      {server, effects} = go(server, parts)

      assert [{:inbox, {:cast, 1, ^bytes}}, {:inbox, {:cast, 2, _}}] =
               for({:inbox, _} = e <- effects, do: e)

      # Handled from when it was handed on: its clock, then the next's.
      assert {:start_timer, {:cast_timeout, _}, 7_000} =
               Enum.find(effects, &match?({:start_timer, {:cast_timeout, _}, _}, &1))

      {_server, effects} = Core.handle(server, {:handled, 1, nil})
      assert Enum.any?(effects, &match?({:start_timer, {:cast_timeout, _}, _}, &1))
    end

    test "a cast in parts past the byte window closes, as a whole one would" do
      bytes = Codec.encode(big())
      [head | _] = in_parts({:cast, 1, byte_size(bytes)}, bytes)
      {_server, effects} = Core.handle(up(:server, max_cast_bytes: 100_000), head)
      assert ended(effects) == [{:down, :overloaded}]
    end

    test "a reply in parts goes to its caller once whole; to one that timed out, nowhere" do
      bytes = Codec.encode(big())
      {client, _} = go(up(:client), [call(:a, :give, 1_000), call(:b, :give, 1_000)])
      [head | parts] = in_parts({:reply, 0, byte_size(bytes)}, bytes)
      {client, effects} = go(client, [head | Enum.drop(parts, -1)])
      assert replies(effects) == []
      {client, effects} = go(client, [List.last(parts)])
      assert replies(effects) == [{:a, {:ok, big()}}]

      [head | parts] = in_parts({:reply, 1, byte_size(bytes)}, bytes)
      {client, _} = Core.handle(client, head)
      {client, effects} = Core.handle(client, {:call_timeout, 1})
      assert replies(effects) == [{:b, {:error, :timeout}}]
      {_client, effects} = go(client, parts)
      assert replies(effects) == []
      assert ended(effects) == []
    end

    test "messages in parts come one after another, in the order said" do
      one = Codec.encode(big(100_000))
      two = Codec.encode({:other, :binary.copy("y", 100_000)})
      [h1 | p1] = in_parts({:cast, 1, byte_size(one)}, one)
      [h2 | p2] = in_parts({:cast, 2, byte_size(two)}, two)
      server = up(:server, max_cast_bytes: 1_000_000)
      {_server, effects} = go(server, [h1, h2 | p1 ++ p2])

      assert [{:inbox, {:cast, 1, ^one}}, {:inbox, {:cast, 2, ^two}}] =
               for({:inbox, _} = e <- effects, do: e)
    end

    test "what a receiver refuses of parts closes the connection" do
      server = up(:server, max_cast_bytes: 10_000_000)
      bytes = Codec.encode(big())
      [head | [part | _]] = in_parts({:cast, 1, byte_size(bytes)}, bytes)

      # A part of nothing, an empty one, one longer than what is left.
      assert ended(elem(Core.handle(server, wire({:part, "x"})), 1)) ==
               [{:down, :not_an_envelope}]

      {open, _} = Core.handle(server, head)
      assert ended(elem(Core.handle(open, wire({:part, ""})), 1)) == [{:down, :not_an_envelope}]
      over = wire({:part, :binary.copy("x", byte_size(bytes) + 1)})
      assert ended(elem(Core.handle(open, over), 1)) == [{:down, :not_an_envelope}]
      assert ended(elem(Core.handle(open, part), 1)) == []

      # A length that is no length; one past this side's max_frame.
      for n <- [0, -1, 1.0] do
        assert ended(elem(Core.handle(server, wire({:cast, 1, n})), 1)) ==
                 [{:down, :not_an_envelope}]
      end

      assert ended(elem(Core.handle(server, wire({:cast, 1, 1_048_577})), 1)) ==
               [{:down, :too_big}]

      # More messages said to come in parts than may be at once.
      calls = for ref <- 0..64, do: wire({:call, ref, 70_000, nil})
      {_server, effects} = go(up(:server, max_calls: 100), calls)
      assert ended(effects) == [{:down, :overloaded}]
    end
  end

  describe "a server that speaks none of this side's handshake revisions" do
    test "is said once as a warning, with which end to upgrade, and dialed again all the same" do
      hint = "no handshake revision in common: this side speaks 5, the server speaks 6. Upgrade."
      none = {:not_connected, {:no_common_revision, [6], hint}}

      {core, _} = Core.handle(new(:client), :start)
      {core, effects} = Core.handle(core, none)

      assert [
               {:log, :warning, "tether: demo: could not connect: " <> ^hint},
               {:start_timer, :connect, _jittered}
             ] = effects

      assert Core.phase(core) == :backing_off

      # The next dial fails the same way: not a warning a second time.
      {core, [:dial]} = Core.handle(core, :connect)
      {core, effects} = Core.handle(core, none)
      assert [{:log, :debug, _}, {:start_timer, :connect, _}] = effects

      # Once it has been up (the other end was upgraded, then moved on
      # again), it is news again.
      {core, _} = go(core, [:connect, {:connected, @done}, {:armed, 0}, {:link_down, :closed}])
      {core, _} = Core.handle(core, :connect)
      {_, effects} = Core.handle(core, none)
      assert [{:log, :warning, _}, {:start_timer, :connect, _}] = effects
    end
  end

  describe "refusals no redial will change" do
    test "each is said once as a warning, and dialed again all the same" do
      hint = "no version in common: this side speaks 1, the server speaks 2. Upgrade."

      for {reason, said} <- [
            {{:no_common_version, [2], hint}, hint},
            {{:refused, :wrong_protocol}, "does not speak the protocol \"demo\""},
            {{:refused, :not_allowed}, "did not accept this side's proof"},
            {{:refused, :not_a_term}, "could not decode this side's hello"},
            {:hello_not_understood, "could not decode the server's hello"}
          ] do
        {core, _} = Core.handle(new(:client), :start)
        {core, effects} = Core.handle(core, {:not_connected, reason})
        assert [{:log, :warning, text}, {:start_timer, :connect, _}] = effects
        assert text =~ said
        assert Core.info(core, 0).dial_error == reason

        {core, [:dial]} = Core.handle(core, :connect)
        {_, effects} = Core.handle(core, {:not_connected, reason})
        assert [{:log, :debug, _}, {:start_timer, :connect, _}] = effects
      end
    end

    # #96: a side with certificates and no secret was told to check the
    # secret.
    test "a refused proof names the secret only to a side that has one" do
      for {secret?, said, unsaid} <- [
            {true, "Check the secret", "has none"},
            {false, "expects a secret: and this side has none", "Check the secret"}
          ] do
        {core, _} = Core.handle(new(:client, secret: secret?), :start)
        {_, effects} = Core.handle(core, {:not_connected, {:refused, :not_allowed}})
        assert [{:log, :warning, text}, {:start_timer, :connect, _}] = effects
        assert text =~ said
        refute text =~ unsaid
      end
    end

    test "a failure that a redial may fix is said at debug" do
      {core, _} = Core.handle(new(:client), :start)
      {_, effects} = Core.handle(core, {:not_connected, :econnrefused})
      assert [{:log, :debug, _}, {:start_timer, :connect, _}] = effects
    end
  end

  describe "a message or reply this side can't decode (#67)" do
    # The bytes of an atom no one has made: what a newer build of the
    # other side says when its code names an atom this side never loaded.
    defp unknown do
      name = "tether_core_never_#{System.unique_integer([:positive])}"
      <<131, 119, byte_size(name), name::binary>>
    end

    defp wire(envelope, now \\ 0), do: {:data, :erlang.term_to_binary(envelope), now}

    # The connection never decodes them: the handler's process, the
    # inbox or the caller does, and says back what it could not
    # (test/two_builds_test.exs). Here: what the core does with that.
    test "a call goes to its handler, which answers :not_understood, and the connection stays up" do
      {core, effects} = Core.handle(up(:server), wire({:call, 0, unknown(), nil}))
      assert [{:start_handler, handler, 0, nil, _}, _, {:read_next, false}] = effects

      refused = {:call, nil, :refused, :undecodable}

      {core, effects} =
        Core.handle(core, {:answer, handler, {:fail, 0, :not_understood}, refused})

      assert [
               {:cancel_timer, _},
               {:send, {:fail, 0, :not_understood}, _},
               {:log, :warning, _},
               {:telemetry, :refused, _, [:call, :undecodable]}
             ] = effects

      assert core.status == :up

      # Its number is taken: the next call is run.
      {_, effects} = Core.handle(core, data({:call, 1, {:grant, "h"}, nil}))

      assert [{:start_handler, _, 1, :grant, _}] =
               for({:start_handler, _, _, _, _} = e <- effects, do: e)
    end

    test "a cast is handled in its turn, refused there, and acknowledged; the connection stays up" do
      {core, effects} = Core.handle(up(:server), wire({:cast, 1, unknown()}))
      assert {:inbox, {:cast, 1, unknown}} = Enum.find(effects, &match?({:inbox, _}, &1))
      assert Codec.named(unknown) == nil
      assert ended(effects) == []

      {core, effects} = Core.handle(core, {:handled, 1, {:cast, nil, :refused, :undecodable}})
      assert {:telemetry, :refused, :_, [:cast, :undecodable]} in Enum.map(effects, &meta_free/1)
      assert [{:ack, 1}] = sent(effects)
      {_, effects} = Core.handle(core, data({:cast, 2, {:note, "two"}}))
      assert {:inbox, {:cast, 2, Codec.encode({:note, "two"})}} in effects
    end

    test "a reply goes to its caller as it came, who says back that it can't decode it" do
      {core, _} = Core.handle(up(:client), call(:a, {:grant, "h"}))
      bytes = unknown()
      {core, effects} = Core.handle(core, wire({:reply, 0, bytes}))
      assert [{:reply, {:a, :tag}, {:reply, ^bytes}}] = for({:reply, _, _} = e <- effects, do: e)
      assert ended(effects) == []

      {core, effects} = Core.handle(core, {:refused, :reply, :undecodable})
      assert {:telemetry, :refused, :_, [:reply, :undecodable]} in Enum.map(effects, &meta_free/1)
      assert core.status == :up
    end

    test "a message or reply that is not bytes is no envelope" do
      for envelope <- [{:call, 0, {:grant, "h"}, nil}, {:cast, 1, {:note, 1}}] do
        {_, effects} = Core.handle(up(:server), wire(envelope))
        assert ended(effects) == [{:down, :not_an_envelope}]
      end

      {core, _} = Core.handle(up(:client), call(:a, {:grant, "h"}))
      {_, effects} = Core.handle(core, wire({:reply, 0, {:granted, 1}}))
      assert ended(effects) == [{:down, :not_an_envelope}]
    end

    test "a compressed message is not plain data, and is never inflated" do
      bytes = :erlang.term_to_binary({:grant, String.duplicate("h", 1_000)}, compressed: 9)
      assert <<131, 80, _::binary>> = bytes
      assert {:error, :not_plain} = Codec.payload(bytes)
      # Nor named: nothing of it is read.
      assert Codec.named(bytes) == nil
    end
  end

  describe "the revision of the wire (#70)" do
    test "is the handshake's while up, in info and telemetry, and forgotten when it ends" do
      {core, effects} = go(new(:client), [:start, {:connected, @done}, {:armed, 0}])
      assert Core.info(core, 0).revision == 5

      assert [%{revision: 5}] =
               for({:telemetry, :connection, meta, [:up, _]} <- effects, do: meta)

      {core, _} = Core.handle(core, {:link_down, :closed})
      assert Core.info(core, 0).revision == nil
    end
  end

  describe "the handler of the other side's stream" do
    # A server with room for one, whose handler has accepted stream 1.
    defp accepted do
      core = %{up(:server, max_streams: 1) | revision: 7}
      {core, effects} = go(core, [data({:open, 1, Codec.encode(:file), 10})])
      assert {:start_stream_handler, conn, 1, _, _} = effect(effects, :start_stream_handler)
      {core, _} = go(core, [{:stream_decided, conn, 1, {:accept, self()}}])
      {core, conn}
    end

    defp opened(core, id), do: go(core, [data({:open, id, Codec.encode(:file), 10})]) |> elem(1)
    defp reset(id), do: data({:reset, id, Codec.encode(:no)})

    test "has the stream's place after a reset, for a time, and is then stopped" do
      {core, conn} = accepted()
      {core, effects} = go(core, [reset(1)])
      timer = {:stream_timeout, conn, :handler, 1}
      ms = Tether.Streams.handler_ms()
      assert {:start_timer, ^timer, ^ms} = effect(effects, :start_timer)
      assert [{:refuse, 3, _}] = sent(opened(core, 3))

      # Its time is up: stopped, and the place is free once it has ended.
      {core, effects} = go(core, [timer])
      assert {:kill_stream_handler, ^conn, 1} = effect(effects, :kill_stream_handler)
      assert [{:refuse, 3, _}] = sent(opened(core, 3))
      {core, effects} = go(core, [{:stream_handler_down, conn, 1}])
      assert {:cancel_timer, ^timer} = effect(effects, :cancel_timer)
      assert {:start_stream_handler, _, 3, _, _} = effect(opened(core, 3), :start_stream_handler)
    end

    test "is given as long after a reset whose bytes are not yet read" do
      {core, conn} = accepted()
      {core, effects} = go(core, [data({:bytes, 1, "abc"}), reset(1)])

      assert {:start_timer, {:stream_timeout, ^conn, :handler, 1}, _} =
               effect(effects, :start_timer)

      {_, effects} = go(core, [{:stream_timeout, conn, :handler, 1}])
      assert {:kill_stream_handler, ^conn, 1} = effect(effects, :kill_stream_handler)
    end

    test "of a stream that ended well goes on to its own end, with its place" do
      {core, conn} = accepted()

      {core, effects} =
        go(core, [
          data({:end, 1}),
          {:request, {:h, :tag}, {:stream_close, 1, conn}, 0},
          {:request, {:h, :tag}, {:stream_recv, 1, conn, :infinity}, 0}
        ])

      # Closed, read to its end, and over.
      assert core.streams.open == %{}

      assert [{:end, 1} | _] =
               for({:send_stream, 1, bytes, _} <- effects, do: :erlang.binary_to_term(bytes))

      refute effect(effects, :start_timer)
      assert [{:refuse, 3, _}] = sent(opened(core, 3))

      # The connection ends, and it is left to it.
      {core, effects} = go(core, [{:link_down, :closed}])
      refute effect(effects, :kill_stream_handler)
      {core, _} = go(core, [{:stream_handler_down, conn, 1}])
      assert core.streams.left == %{}
    end

    test "that ends to end its stream frees the place before the end is said" do
      {core, conn} = accepted()
      {core, _} = go(core, [data({:end, 1}), {:stream_owner_down, conn, 1, :normal}])
      assert {:start_stream_handler, _, 3, _, _} = effect(opened(core, 3), :start_stream_handler)
      # The same for one that crashes: nothing is left to stop.
      {core, conn} = accepted()
      {core, effects} = go(core, [{:stream_owner_down, conn, 1, :boom}])
      refute effect(effects, :start_timer)
      assert {:start_stream_handler, _, 3, _, _} = effect(opened(core, 3), :start_stream_handler)
    end

    test "of a stream that was reset is stopped when the connection ends" do
      {core, conn} = accepted()
      {core, _} = go(core, [reset(1)])
      {_, effects} = go(core, [{:link_down, :closed}])
      assert {:kill_stream_handler, ^conn, 1} = effect(effects, :kill_stream_handler)
    end

    test "that refused, or was stopped before it decided, has no place" do
      core = %{up(:server, max_streams: 1) | revision: 7}
      {core, _} = go(core, [data({:open, 1, Codec.encode(:file), 10})])
      {refused, _} = go(core, [{:stream_decided, core.conn, 1, {:refuse, Codec.encode(:no)}}])

      assert {:start_stream_handler, _, 3, _, _} =
               effect(opened(refused, 3), :start_stream_handler)

      {stopped, _} = go(core, [reset(1)])

      assert {:start_stream_handler, _, 3, _, _} =
               effect(opened(stopped, 3), :start_stream_handler)
    end
  end

  describe "a stream that outlives its connection (revision 7)" do
    @key :binary.copy(<<1>>, 16)
    @resume_hello :binary.copy(<<0>>, 24)

    defp keep(who, bytes \\ Codec.encode(:file), key \\ @key),
      do: {:request, {who, :tag}, {:stream_keep, bytes, key, @resume_hello, 1_000}, 0}

    defp on7(role, over \\ []), do: %{up(role, over) | revision: 7}

    test "is opened by a frame of its own, and the rest is any stream's" do
      open = Codec.encode(:file)
      {core, effects} = go(on7(:client), [keep(:a)])
      assert [{:keep, 1, ^open, window, @key, @resume_hello}] = sent(effects)
      {_, effects} = go(core, [data({:accept, 1, 10})])
      assert [a: {:stream, 1, _conn}] = replies(effects)

      again = {:request, {:b, :tag}, {:stream_resume, open, @key, @resume_hello, 1_000}, 0}
      {_, effects} = go(core, [again])
      assert [{:resume, 3, ^window, @key, @resume_hello}] = sent(effects)
    end

    test "is :unsupported before revision 7, and nothing is sent" do
      for revision <- [5, 6] do
        {_, effects} = go(%{up(:client) | revision: revision}, [keep(:a)])
        assert replies(effects) == [a: {:error, :unsupported}]
        assert sent(effects) == []
      end
    end

    test "one from the other side is for its keepers to decide" do
      open = Codec.encode(:file)
      core = on7(:server)
      conn = core.conn

      {_, effects} = go(core, [data({:keep, 1, open, 10, @key, @resume_hello})])

      assert {:keep_stream, ^conn, 1, ^open, _, @key, @resume_hello} =
               effect(effects, :keep_stream)

      {core, effects} = go(core, [data({:resume, 1, 10, @key, @resume_hello})])
      assert {:resume_stream, ^conn, 1, _, @key, @resume_hello} = effect(effects, :resume_stream)

      {_, effects} = go(core, [{:stream_decided, conn, 1, {:refuse, Codec.encode(:gone)}}])
      assert [{:refuse, 1, _}] = sent(effects)
    end

    test "either frame closes a connection of revision 6, and so does a key or hello of another size" do
      open = Codec.encode(:file)

      for {revision, frame} <- [
            {6, {:keep, 1, open, 10, @key, @resume_hello}},
            {6, {:resume, 1, 10, @key, @resume_hello}},
            {7, {:keep, 1, open, 10, "short", @resume_hello}},
            {7, {:keep, 1, open, 10, @key, "short"}},
            {7, {:keep, 1, :file, 10, @key, @resume_hello}},
            {7, {:resume, 1, 10, @key <> "x", @resume_hello}},
            {7, {:resume, 1, 10, @key, nil}}
          ] do
        {_, effects} = go(%{up(:server) | revision: revision}, [data(frame)])
        assert [_ | _] = ended(effects), "#{inspect(frame)} on #{revision} was taken"
      end
    end

    test "those waiting are told when a connection of revision 7 is up, and of no other" do
      for {revision, told} <- [{5, []}, {6, []}, {7, [:streams_up]}] do
        done = %{@done | revision: revision}
        {_, effects} = go(new(:client), [:start, {:connected, done}, {:armed, 0}])
        assert for({:streams_up, _} <- effects, do: :streams_up) == told
      end
    end

    defp effect(effects, name),
      do: Enum.find(effects, &(is_tuple(&1) and elem(&1, 0) == name))
  end

  describe "liveness" do
    test "each heartbeat is timed again and pings with what was sent and handled" do
      {core, _} = go(up(:client), [cast(:a, {:note, "one"})])
      {core, effects} = Core.handle(core, {:heartbeat, 100})

      assert [
               {:start_timer, :heartbeat, 100},
               {:send, {:ping, 1, 0}, _},
               {:telemetry, :stats, _, [%{unacknowledged: 1, send_queue: queued}]}
             ] = effects

      assert queued > 0

      # Its pong, 30 ms on, is the round trip.
      {core, _} = Core.handle(core, data({:pong, 0, 0}, 130))
      assert %{rtt_ms: 30, quiet_ms: 0} = Core.info(core, 130)

      # Before it is up there is only the timer.
      {core, _} = Core.handle(new(:client), :start)
      assert {_, [{:start_timer, :heartbeat, 100}]} = Core.handle(core, {:heartbeat, 100})
    end

    test "pings not answered are counted, and the last answer is when the last round trip ended" do
      core = up(:client)
      assert %{unanswered_pings: 0, answered_ms: nil} = Core.info(core, 0)

      # Three pings go, and nothing comes back.
      {core, _} = Core.handle(core, {:heartbeat, 100})
      {core, _} = Core.handle(core, {:heartbeat, 200})
      {core, effects} = Core.handle(core, {:heartbeat, 300})

      assert [{:telemetry, :stats, _, [%{unanswered_pings: 3}]}] =
               for({:telemetry, :stats, _, _} = e <- effects, do: e)

      assert %{unanswered_pings: 3, answered_ms: nil} = Core.info(core, 300)

      # Other frames are heard, but they answer no ping.
      {core, _} = Core.handle(core, data({:ping, 0, 0}, 320))
      assert %{unanswered_pings: 3, answered_ms: nil, quiet_ms: 0} = Core.info(core, 320)

      # Each pong answers one, the oldest.
      {core, _} = Core.handle(core, data({:pong, 0, 0}, 350))
      assert %{unanswered_pings: 2, answered_ms: 50} = Core.info(core, 400)
      {core, _} = Core.handle(core, data({:pong, 0, 0}, 360))
      {core, _} = Core.handle(core, data({:pong, 0, 0}, 370))
      assert %{unanswered_pings: 0, answered_ms: 10} = Core.info(core, 380)

      # A pong for no ping is nothing.
      {core, _} = Core.handle(core, data({:pong, 0, 0}, 390))
      assert %{unanswered_pings: 0, answered_ms: 20} = Core.info(core, 390)

      # A connection that ends takes its pings with it; the next starts
      # with none answered.
      {core, _} = Core.handle(core, {:heartbeat, 400})
      {core, _} = Core.handle(core, {:link_down, :closed})
      assert %{unanswered_pings: 0} = Core.info(core, 400)
      {core, _} = go(core, [:connect, {:connected, @done}, {:armed, 500}])
      assert %{unanswered_pings: 0, answered_ms: nil} = Core.info(core, 500)
    end

    test "the writer's mark is a ping, and its pong is told to the writer, in turn with heartbeats" do
      core = up(:client)
      {core, [:marked, {:send, {:ping, 0, 0}, _}]} = Core.handle(core, :mark)
      {core, _} = Core.handle(core, {:heartbeat, 100})
      {core, [:marked, {:send, {:ping, 0, 0}, _}]} = Core.handle(core, :mark)
      # Only the heartbeat's is counted as one.
      assert %{unanswered_pings: 1, rtt_ms: nil} = Core.info(core, 100)

      {core, effects} = Core.handle(core, data({:pong, 0, 0}, 110))
      assert landed(effects) != []
      assert %{unanswered_pings: 1, rtt_ms: nil} = Core.info(core, 110)

      {core, effects} = Core.handle(core, data({:pong, 0, 0}, 150))
      assert landed(effects) == []
      assert %{unanswered_pings: 0, rtt_ms: 50} = Core.info(core, 150)

      {core, effects} = Core.handle(core, data({:pong, 0, 0}, 160))
      assert landed(effects) != []
      {_core, effects} = Core.handle(core, data({:pong, 0, 0}, 170))
      assert landed(effects) == []
    end

    # How many bytes came since each mark answered.
    defp landed(effects), do: for({:landed, heard} <- effects, do: heard)

    test "a mark says the casts sent before it, and one for a connection that ended is nothing" do
      core = up(:client)
      {core, _} = Core.handle(core, {:request, :a, {:cast, Codec.encode(:one), 5_000}, 0})
      assert {core, [:marked, {:send, {:ping, 1, 0}, _}]} = Core.handle(core, :mark)
      {core, _} = Core.handle(core, {:link_down, :closed})
      assert {_, []} = Core.handle(core, :mark)
    end

    test "a ping is answered, and a count that does not match is a gap" do
      {core, effects} = Core.handle(up(:server), data({:ping, 0, 0}))
      assert [{:send, {:pong, 0, 0}, _}, {:read_next, false}] = effects

      {_, effects} = Core.handle(core, data({:ping, 1, 0}))
      assert ended(effects) == [down: :gap]

      {_, effects} = Core.handle(core, data({:pong, 0, 5}))
      assert ended(effects) == [down: :bad_ack]
    end

    test "nothing heard for dead_after: the connection is down, noticed at a heartbeat" do
      {core, _} = Core.handle(up(:client), data({:pong, 0, 0}, 50))
      assert {%{status: :up}, _} = Core.handle(core, {:heartbeat, 350})
      {core, effects} = Core.handle(core, {:heartbeat, 351})
      assert [{:start_timer, :heartbeat, 100}, :close | _] = effects
      assert ended(effects) == [down: :silent]
      assert Core.phase(core) == :backing_off
    end

    test "bytes of a frame still on their way count as heard; nothing else is done" do
      {core, _} = Core.handle(up(:client), data({:pong, 0, 0}, 50))
      assert {core, []} = Core.handle(core, {:progress, 300})
      assert {%{status: :up}, _} = Core.handle(core, {:heartbeat, 600})
      {_, effects} = Core.handle(core, {:heartbeat, 601})
      assert ended(effects) == [down: :silent]

      # With no link, there is nothing to have heard.
      {core, _} = Core.handle(new(:client), :start)
      assert {^core, []} = Core.handle(core, {:progress, 300})
    end

    test "the backoff starts again only after a whole heartbeat up" do
      {core, _} =
        go(new(:client), [
          :start,
          {:not_connected, :x},
          :connect,
          {:connected, @done},
          {:armed, 1_000}
        ])

      assert core.attempt == 1
      assert {%{attempt: 1}, _} = Core.handle(core, {:heartbeat, 1_099})
      assert {%{attempt: 0}, _} = Core.handle(core, {:heartbeat, 1_100})
    end

    test "a frame that is not a term, or not an envelope, ends the connection" do
      for {bytes, reason} <- [
            {<<1, 2, 3>>, :not_a_term},
            {Codec.frame(:hello), :not_an_envelope},
            {Codec.frame({:call, :x, {:grant, "h"}, nil}), :not_an_envelope},
            {Codec.frame({:call, 0, {:grant, "h"}, -1}), :not_an_envelope}
          ] do
        {core, effects} = Core.handle(up(:server), {:data, bytes, 0})
        assert ended(effects) == [down: reason]
        assert List.last(effects) == :stop_soon
        assert core.status == :down
      end
    end

    test "a big frame that is not a flat tuple ends the connection undecoded (#48)" do
      bomb = :erlang.term_to_binary(List.duplicate([], 100_000))
      {core, effects} = Core.handle(up(:server), {:data, bomb, 0})
      assert ended(effects) == [down: :not_an_envelope]
      assert core.status == :down
    end

    test "a big frame is collected after it is handled" do
      big = String.duplicate("x", 70_000)

      {_, effects} =
        Core.handle(up(:server, max_cast_bytes: 100_000), data({:cast, 1, {:note, big}}))

      assert List.last(effects) == {:read_next, true}
    end
  end

  describe "the connection ending" do
    test "a client: every waiting caller is told once, casts are handed back oldest first, then :down" do
      {core, _} =
        go(up(:client), [
          {:watch, {:w, :tag}, :w},
          call(:a, {:grant, "h"}, 1_000),
          call(:b, {:grant, "h"}, :infinity),
          cast(:c, {:note, "one"}),
          cast(:c, {:note, "two"}),
          sync(:s, 500)
        ])

      {core, effects} = Core.handle(core, {:link_down, :closed})

      assert [
               :close,
               :kill_inbox,
               :kill_writer,
               {:cancel_timer, {:call_timeout, 0}},
               {:demonitor, {:call, 0}},
               {:reply, {:a, :tag}, {:error, :interrupted}},
               {:telemetry, :call, _, [:grant, 0, _, {:error, :interrupted}]},
               {:demonitor, {:call, 1}},
               {:reply, {:b, :tag}, {:error, :interrupted}},
               {:telemetry, :call, _, [:grant, 1, _, {:error, :interrupted}]},
               {:log, :debug, "tether: demo: connection ended: :closed"},
               {:cancel_timer, {:sync_timeout, 0}},
               {:demonitor, {:sync, 0}},
               {:reply, {:s, :tag}, {:error, :interrupted}},
               {:tell, [:w], {:unacknowledged, [{:note, "one"}, {:note, "two"}]}},
               {:telemetry, :unacknowledged, _, [2]},
               {:tell, [:w], :down},
               {:telemetry, :connection, %{version: 1}, [:down, :closed]},
               {:start_timer, :connect, _}
             ] = effects

      assert replies(effects) |> Enum.sort() ==
               [a: {:error, :interrupted}, b: {:error, :interrupted}, s: {:error, :interrupted}]

      assert Core.phase(core) == :backing_off

      assert Core.info(core, 0) |> Map.take([:pending, :unacknowledged, :send_queue, :version]) ==
               %{pending: 0, unacknowledged: 0, send_queue: 0, version: nil}

      assert core.syncs == %{}
      # Numbers go on: an answer to an old call can't be taken for a new one's.
      assert core.calls.next == 2
      # What comes late from the connection that ended finds nothing.
      assert {^core, []} = Core.handle(core, {:call_timeout, 0})
      assert {^core, []} = Core.handle(core, data({:reply, 0, {:granted, 1}}))
      assert {^core, []} = Core.handle(core, {:written, 10, 0})
      assert {^core, []} = Core.handle(core, {:link_down, :closed})
    end

    test "a server: its handlers are stopped and forgotten, and it stops" do
      {core, _} =
        go(up(:server), [
          data({:call, 0, {:grant, "h"}, nil}),
          data({:call, 1, {:grant, "h"}, 100}),
          data({:cast, 1, {:note, "one"}})
        ])

      {core, effects} = Core.handle(core, {:send_failed, :timeout})

      assert [
               :close,
               :kill_inbox,
               :kill_writer,
               {:cancel_timer, {:handler_timeout, 0}},
               {:kill_handler, 0},
               {:cancel_timer, {:handler_timeout, 1}},
               {:kill_handler, 1},
               {:log, :debug, _},
               {:tell, [], :down},
               {:telemetry, :connection, _, [:down, {:send, :timeout}]},
               {:cancel_timer, {:cast_timeout, 0}},
               :stop_soon
             ] = effects

      assert Core.phase(core) == :stopping
      assert Core.info(core, 0).running == 0
      # An answer that slips out of a handler already stopped is dropped.
      assert {^core, []} =
               Core.handle(core, {:answer, 0, {:reply, 0, Codec.encode({:granted, 1})}, nil})

      assert {^core, []} = Core.handle(core, {:handler_down, 1})
      assert {^core, []} = Core.handle(core, {:handler_timeout, 1})
      assert {_, [{:stop, :normal}]} = Core.handle(core, :stop)
    end

    test "for any reason the peer hears of" do
      for {event, reason} <- [
            {{:link_down, :closed}, :closed},
            {{:send_failed, :closed}, {:send, :closed}},
            {{:writer_exit, :boom}, {:writer, :boom}},
            {{:inbox_exit, :boom}, {:inbox, :boom}},
            {:outbox_over, :overloaded}
          ] do
        {core, effects} = Core.handle(up(:client), event)
        assert ended(effects) == [down: reason]
        assert core.status == :down
      end
    end

    test "what must be sent anyway, past twice the send queue, ends it" do
      {core, effects} = Core.handle(up(:server, max_send_queue: 5), data({:ping, 0, 0}))
      assert [{:send, {:pong, 0, 0}, _}, :outbox_over, {:read_next, false}] = effects
      assert core.status == :up
      {core, _} = Core.handle(core, {:written, 5, 0})
      assert Core.info(core, 0).send_queue > 0
      assert {%{status: :down}, [{:log, :warning, _} | _]} = Core.handle(core, :outbox_over)
    end
  end

  describe "replaced" do
    test "a server says so under proof, keeps its link and writer to get it out, and lingers" do
      {core, _} =
        go(up(:server), [{:watch, {:w, :tag}, :w}, data({:call, 0, {:grant, "h"}, nil})])

      {core, effects} = Core.handle(core, :replaced)
      assert [{:log, :debug, _}, :prove_replaced] = effects
      assert core.status == :up

      {core, effects} = Core.handle(core, {:replaced_proof, {:replaced, "proof"}})

      assert [
               {:send, {:replaced, "proof"}, _},
               :kill_inbox,
               {:cancel_timer, {:handler_timeout, 0}},
               {:kill_handler, 0},
               {:log, :debug, _},
               {:tell, [:w], :down},
               {:telemetry, :connection, _, [:down, :replaced]},
               {:start_timer, :stop, 1_000}
             ] = effects

      assert Core.phase(core) == :lingering
      assert core.status == :down
      # What the client sends meanwhile is dropped unread; told again, nothing.
      assert {^core, [{:read_next, false}]} = Core.handle(core, data({:ping, 0, 0}))
      assert {^core, []} = Core.handle(core, :replaced)
      # The client closed, or the linger is over: it stops.
      assert {_, [{:stop, :normal}]} = Core.handle(core, {:link_down, :closed})
      assert {_, [{:stop, :normal}]} = Core.handle(core, :stop)

      # Stopped in order while it lingers: the writer is flushed, then all of it goes.
      {core, effects} = Core.handle(core, {:terminate, :normal})
      assert effects == [{:flush, 500}, :close, :kill_writer]
      assert Core.phase(core) == :stopped
    end

    test "a proof no one asked for is nothing" do
      core = up(:server)
      assert {^core, []} = Core.handle(core, {:replaced_proof, {:replaced, "proof"}})
      client = up(:client)
      assert {^client, []} = Core.handle(client, {:replaced_verified, true})
    end

    test "a client believes it only under the server's proof, and then waits to dial again" do
      {core, effects} = Core.handle(up(:client), data({:replaced, "mac"}))
      # Nothing more is read until the peer has checked the proof.
      assert effects == [{:verify_replaced, "mac"}]

      {proven, effects} = Core.handle(core, {:replaced_verified, true})
      assert {:start_timer, :connect, _} = List.last(effects)
      assert {:telemetry, :connection, _, [:replaced, :replaced]} = Enum.at(effects, -2)
      assert {:tell, [], :replaced} = Enum.at(effects, -3)
      assert Core.phase(proven) == :replaced
      assert {_, [:dial]} = Core.handle(proven, :connect)

      {bare, effects} = Core.handle(core, {:replaced_verified, false})
      assert ended(effects) == [down: :not_an_envelope]
      assert {:start_timer, :connect, _} = List.last(effects)
      assert Core.phase(bare) == :backing_off
    end

    test "a server takes :replaced from no one" do
      {core, effects} = Core.handle(up(:server), data({:replaced, "mac"}))
      assert ended(effects) == [down: :not_an_envelope]
      assert core.status == :down
    end
  end

  describe "stopping" do
    test "in order: handlers get shutdown_grace, their answers go, then everything else does" do
      {core, _} =
        go(up(:server), [
          {:watch, {:w, :tag}, :w},
          data({:call, 0, {:grant, "h"}, nil}),
          data({:call, 1, {:grant, "h"}, nil})
        ])

      {core, effects} = Core.handle(core, {:terminate, :shutdown})
      assert effects == [{:drain, 5_000}]
      assert Core.phase(core) == :draining

      {core, effects} =
        Core.handle(core, {:answer, 0, {:reply, 0, Codec.encode({:granted, 1})}, nil})

      assert [{:cancel_timer, {:handler_timeout, 0}}, {:send, {:reply, 0, _}, _}] = effects
      assert [{:reply, 0, {:granted, 1}}] = sent(effects)

      {core, effects} = Core.handle(core, :drained)

      assert [
               {:flush, 500},
               {:tell, [:w], :down},
               {:telemetry, :connection, _, [:down, :shutdown]},
               :kill_inbox,
               {:cancel_timer, {:handler_timeout, 1}},
               {:kill_handler, 1},
               :close,
               :kill_writer
             ] = effects

      assert Core.phase(core) == :stopped
      # Stopped: nothing more is taken.
      assert {^core, []} = Core.handle(core, {:answer, 1, {:reply, 1, {:granted, 1}}, nil})
      # But a request, which never left.
      assert {^core, [{:reply, {:a, :tag}, {:error, :disconnected}}]} =
               Core.handle(core, call(:a, {:grant, "h"}))
    end

    test "with nothing running there is no grace to wait" do
      assert {_, [{:flush, 500}, {:tell, [], :down}, _, :kill_inbox, :close, :kill_writer]} =
               Core.handle(up(:client), {:terminate, {:shutdown, :bye}})
    end

    test "not in order: no grace and no flush, and casts not acknowledged are still handed back" do
      {core, _} =
        go(up(:client), [{:watch, {:w, :tag}, :w}, cast(:a, {:note, "one"}), sync(:s, 500)])

      {core, effects} = Core.handle(core, {:terminate, :boom})

      assert [
               {:cancel_timer, {:sync_timeout, 0}},
               {:demonitor, {:sync, 0}},
               {:reply, {:s, :tag}, {:error, :interrupted}},
               {:tell, [:w], {:unacknowledged, [{:note, "one"}]}},
               {:telemetry, :unacknowledged, _, [1]},
               {:tell, [:w], :down},
               {:telemetry, :connection, _, [:down, :boom]},
               :kill_inbox,
               :close,
               :kill_writer
             ] = effects

      assert Core.phase(core) == :stopped
    end

    test "before it was ever up there is nothing to say or stop" do
      {core, _} = Core.handle(new(:client), :start)
      assert {%{stopped: true}, []} = Core.handle(core, {:terminate, :shutdown})
    end

    test "a supervisor that is gone stops the peer" do
      assert {_, [{:stop, {:supervisor_down, :killed}}]} =
               Core.handle(up(:client), {:supervisor_down, :killed})
    end
  end

  describe "arriving (since handshake revision 4)" do
    # A server whose handshake is done: its client has its :ready.
    defp arriving(over \\ []) do
      new(:server, over)
      |> go([:start, {:accepted, :socket}, {:handshaken, {:ok, @done}}, {:armed, 0}])
      |> elem(0)
    end

    test "a server whose handshake is done is not up: it waits for :here, under the same deadline" do
      {core, _} = go(new(:server), [:start, {:accepted, :socket}, {:watch, {:w, :tag}, :w}])
      {core, effects} = Core.handle(core, {:handshaken, {:ok, @done}})
      assert effects == [:arm]
      assert {core, []} = Core.handle(core, {:armed, 0})

      assert Core.phase(core) == :arriving
      assert core.status == :down
      assert Core.info(core, 0).status == :down
      # No handler, no answer, no frame: it has not arrived.
      assert {^core, [{:reply, {:a, :tag}, {:error, :disconnected}}]} =
               Core.handle(core, cast(:a, {:revoke, "h"}))

      assert {_, [{:start_timer, :heartbeat, _}]} = Core.handle(core, {:heartbeat, 50})

      # Not there by the deadline: closed, and no one was told anything.
      {stopped, effects} = Core.handle(core, :handshake_timeout)
      assert [{:log, :debug, _}, {:stop, :normal}] = effects
      assert {_, [:close]} = Core.handle(stopped, {:terminate, :normal})
    end

    test ":here is when it registers, and registered it is up" do
      {core, _} = Core.handle(arriving(), {:watch, {:w, :tag}, :w})
      {core, effects} = Core.handle(core, data(:here, 5))
      assert effects == [:register]
      assert core.status == :down

      {core, effects} = Core.handle(core, {:registered, :ok, 6})

      assert [
               {:cancel_timer, :handshake_timeout},
               :open,
               {:tell, [:w], :up},
               {:telemetry, :connection, _, [:up, nil]},
               {:read_next, false}
             ] = effects

      assert Core.phase(core) == :up
      assert core.up_at == 6
      assert sent(effects) == []
      # Up: the deadline's timer, had it gone off, does nothing.
      assert {^core, []} = Core.handle(core, :handshake_timeout)
      # And :here is said once: again, it is no envelope.
      {_, effects} = Core.handle(core, data(:here))
      assert ended(effects) == [down: :not_an_envelope]
    end

    test "any frame but :here first closes it, having run nothing" do
      for frame <- [
            {:call, 0, {:grant, "h"}, nil},
            {:cast, 1, {:note, "x"}},
            {:ping, 0, 0},
            {:here}
          ] do
        {core, effects} = Core.handle(arriving(), data(frame))

        assert [{:telemetry, :refused, _, [:hello, :not_here]}, :close, :stop_soon] = effects,
               inspect(frame)

        assert Core.phase(core) == :stopping
      end

      {_, effects} = Core.handle(arriving(), {:data, <<1, 2, 3>>, 0})
      assert [{:telemetry, :refused, _, [:hello, :not_here]}, :close, :stop_soon] = effects
    end

    test "turned away when it registers as a run already replaced, it says so under proof and lingers" do
      {core, _} = Core.handle(arriving(), data(:here))
      {core, effects} = Core.handle(core, {:registered, {:error, :replaced}, 0})

      assert [
               {:cancel_timer, :handshake_timeout},
               {:telemetry, :refused, _, [:hello, :replaced]},
               :open_writer,
               :prove_replaced
             ] = effects

      {core, effects} = Core.handle(core, {:replaced_proof, {:replaced, "proof"}})
      assert [{:send, {:replaced, "proof"}, _}, {:start_timer, :stop, 1_000}] = effects
      assert Core.phase(core) == :lingering
      assert {_, [{:stop, :normal}]} = Core.handle(core, {:link_down, :closed})
      assert {_, [{:flush, 500}, :close, :kill_writer]} = Core.handle(core, {:terminate, :normal})
    end

    test "overtaken by another connection under its id, or with no listener to register with, it is closed" do
      for reason <- [:overtaken, :closing] do
        {core, _} = Core.handle(arriving(), data(:here))
        {core, effects} = Core.handle(core, {:registered, {:error, reason}, 0})
        assert [{:telemetry, :refused, _, [:hello, ^reason]}, :close, :stop_soon] = effects
        assert Core.phase(core) == :stopping
      end

      # Told so by the listener before it said :here.
      {core, effects} = Core.handle(arriving(), :overtaken)
      assert [{:telemetry, :refused, _, [:hello, :overtaken]}, :close, :stop_soon] = effects
      assert Core.phase(core) == :stopping
      # One that is up takes it from no one.
      up = up(:server)
      assert {^up, []} = Core.handle(up, :overtaken)
    end

    test "a link that goes while it arrives ends it, with no one told" do
      {core, effects} = Core.handle(arriving(), {:link_down, :closed})
      assert effects == [:close, :stop_soon]
      assert Core.phase(core) == :stopping
    end

    test "a client is up once its link is armed, and :here is the first thing it sends" do
      {core, _} = go(new(:client), [:start, {:connected, @done}])
      {core, effects} = Core.handle(core, {:armed, 7})

      assert [
               :open,
               {:send, :here, _},
               {:tell, [], :up},
               {:telemetry, :connection, _, [:up, nil]}
             ] =
               effects

      {_, effects} = Core.handle(core, call(:a, {:grant, "h"}))
      assert [{:call, 0, {:grant, "h"}, 1_000}] = sent(effects)
    end

    test "a client takes :here from no one" do
      {_, effects} = Core.handle(up(:client), data(:here))
      assert ended(effects) == [down: :not_an_envelope]
    end
  end

  describe "found by the refactor" do
    test "a call with nothing left of its caller's time is late: never sent, as a sync is" do
      {_, effects} = Core.handle(up(:client), call(:a, {:grant, "h"}, 100, 100))
      assert effects == [{:reply, {:a, :tag}, {:error, :timeout}}]
    end

    test "a call that arrives with nothing left is not run, and nothing is said of it" do
      {core, effects} = Core.handle(up(:server), data({:call, 0, {:grant, "h"}, 0}))
      assert effects == [{:read_next, false}]
      assert Core.info(core, 0).running == 0
      # Its number is taken all the same.
      {_, effects} = Core.handle(core, data({:call, 0, {:grant, "h"}, nil}))
      assert [{:fail, 0, :refused}] = sent(effects)
    end

    test "stopped in order, every call still waiting is told :interrupted, once, with its telemetry" do
      {core, _} =
        go(up(:client), [call(:a, {:grant, "h"}), call(:b, {:grant, "i"}, :infinity)])

      {core, effects} = Core.handle(core, {:terminate, :shutdown})

      assert replies(effects) == [a: {:error, :interrupted}, b: {:error, :interrupted}]
      assert {:cancel_timer, {:call_timeout, 0}} in effects
      assert {:demonitor, {:call, 0}} in effects and {:demonitor, {:call, 1}} in effects

      assert [[:grant, 0, _, {:error, :interrupted}], [:grant, 1, _, {:error, :interrupted}]] =
               for({:telemetry, :call, _, args} <- effects, do: args)

      # They were handed to the writer, and it is flushed first.
      assert hd(effects) == {:flush, 500}
      assert Core.info(core, 0).pending == 0
    end

    test "stopped any other way, they are told too" do
      {core, _} = Core.handle(up(:client), call(:a, {:grant, "h"}))
      {_, effects} = Core.handle(core, {:terminate, :boom})
      assert replies(effects) == [a: {:error, :interrupted}]
    end

    test "a request that reaches a peer that has stopped never left: :disconnected" do
      {core, _} = Core.handle(up(:client), {:terminate, :shutdown})

      for request <- [call(:a, {:grant, "h"}), cast(:a, {:note, "x"}), sync(:a, 100)] do
        assert {^core, [{:reply, {:a, :tag}, {:error, :disconnected}}]} =
                 Core.handle(core, request)
      end
    end

    test "a client told :replaced while it dials stops its connector, and does not come up on it" do
      {core, _} = go(new(:client), [:start, {:watch, {:w, :tag}, :w}])
      {core, effects} = Core.handle(core, :replaced)

      assert [
               :kill_connector,
               {:start_timer, :connect, _},
               {:tell, [:w], :replaced},
               {:telemetry, :connection, _, [:replaced, :replaced]}
             ] = effects

      assert Core.phase(core) == :replaced
      assert core.status == :replaced

      # The dial it had under way, had it finished: its link is closed.
      {core, effects} = Core.handle(core, {:connected, @done})
      assert effects == [:close]
      assert {core, []} = Core.handle(core, {:armed, 0})
      assert Core.phase(core) == :replaced
      assert {^core, []} = Core.handle(core, {:not_connected, :closed})
      # Its wait over, it dials again.
      assert {_, [:dial]} = Core.handle(core, :connect)
    end

    test "a client told :replaced while it waits to dial again waits, then dials" do
      {core, _} = go(new(:client), [:start, {:not_connected, :econnrefused}])
      {core, effects} = Core.handle(core, :replaced)
      refute :kill_connector in effects
      assert Core.phase(core) == :replaced
      assert {_, [:dial]} = Core.handle(core, :connect)
    end
  end

  describe "watchers and info" do
    test "a watcher is monitored once, told where the connection is, and forgotten when it goes" do
      {core, effects} = Core.handle(up(:client), {:watch, {:x, :tag}, :w})

      assert effects == [
               {:monitor, {:watcher, :w}, :w},
               {:tell, [:w], :up},
               {:reply, {:x, :tag}, :ok}
             ]

      {core, effects} = Core.handle(core, {:watch, {:x, :tag}, :w})
      assert effects == [{:tell, [:w], :up}, {:reply, {:x, :tag}, :ok}]

      {core, []} = Core.handle(core, {:gone, {:watcher, :w}})
      {_, effects} = Core.handle(core, {:link_down, :closed})
      assert {:tell, [], :down} in effects
    end

    test "info says where it is" do
      {core, _} = go(up(:client), [call(:a, {:grant, "h"}), cast(:a, {:note, "one"})])

      assert %{
               status: :up,
               role: :client,
               id: nil,
               protocol: "demo",
               version: 1,
               hello: %{},
               pending: 1,
               running: 0,
               unacknowledged: 1,
               send_queue: queue,
               quiet_ms: 40
             } = Core.info(core, 40)

      assert queue > 0
      {core, _} = Core.handle(core, {:written, queue, 40})
      assert Core.info(core, 40).send_queue == 0
      assert sent([]) == []
    end

    test "info says what the connection holds, and how its life has gone" do
      {core, _} = go(up(:client), [cast(:a, {:note, "one"}), data({:cast, 1, {:note, "x"}}, 5)])
      info = Core.info(core, 40)

      assert %{
               phase: :up,
               unhandled: 1,
               unacknowledged: 1,
               cast_window: %{casts: 4, bytes: 10_000},
               syncs: 0,
               running_bytes: 0,
               up_ms: 40,
               rtt_ms: nil,
               connections: 1,
               failed_dials: 0,
               last_down: nil,
               dial_error: nil
             } = info

      assert info.unacknowledged_bytes > 0
      assert info.bytes_in > 0 and info.bytes_out > info.unacknowledged_bytes

      {core, _} = Core.handle(core, {:link_down, :closed})

      assert %{
               phase: :backing_off,
               up_ms: nil,
               cast_window: nil,
               unhandled: 0,
               last_down: :closed,
               connections: 1
             } = Core.info(core, 50)

      {core, _} = go(core, [:connect, {:connected, @done}, {:armed, 60}])
      assert %{connections: 2, bytes_in: 0, last_down: :closed} = Core.info(core, 60)
    end

    test "a kick ends the connection as a dropped one: a client dials again, a server stops" do
      kick = {:request, {:k, :tag}, :kick, 0}
      {core, effects} = Core.handle(up(:client), kick)
      assert [{:reply, {:k, :tag}, :ok} | _] = effects
      assert ended(effects) == [down: :kicked]
      assert Core.phase(core) == :backing_off
      assert %{last_down: :kicked} = Core.info(core, 0)

      {_, effects} = Core.handle(up(:server), kick)
      assert ended(effects) == [down: :kicked]
      assert :stop_soon in effects

      # Not up: nothing to kick.
      assert {_, [{:reply, {:k, :tag}, {:error, :disconnected}}]} = Core.handle(core, kick)
    end
  end
end
