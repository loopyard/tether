defmodule Tether.PeerCorePropertyTest do
  @moduledoc """
  `Tether.Peer.Core.handle/2` under any sequence of events a peer
  could give it. The test plays the peer: it keeps what the peer would
  keep (which timers run, who is monitored, which handlers live, whether
  there is a link, an inbox, a writer), gives the core only events that
  peer could have (a timer that was started goes off, a handler that was
  started answers, a frame comes while there is a link, ...), and answers
  what an effect asks back at once, as the peer does.

  After every event:

    * nothing raised;
    * a timer is never started twice without going off or being
      cancelled between, and only a running one is cancelled; the same
      for monitors;
    * a handler is started once, stopped at most once, and never while
      gone; no more than `max_calls` run; every one the core holds lives;
    * a frame is sent only by a connection that was up when the event
      came, and only while there is a writer; but for the two frames
      that are said as a connection changes: a client's `:here`, as it
      comes up, and `{:replaced, proof}` from a server turned away as it
      arrived;
    * a server is up only once its client has said `:here` and the
      listener has taken it (`:register`, asked once), and until then it
      runs nothing and answers no one but with `:disconnected`;
    * every caller is answered at most once, and the callers not yet
      answered are exactly those the core still holds (calls waiting,
      syncs waiting), so when a connection is down none is left without
      an answer;
    * what the writer holds is never past twice `max_send_queue` unless
      the core has said so (`:outbox_over`);
    * the link is closed once, the inbox and the writer stopped once, and
      nothing is asked of one that is not there;
    * once stopped, nothing is left: no link, no inbox, no writer, no
      handler running, no call or sync waiting: every caller was told.
  """
  use ExUnit.Case, async: true
  use ExUnitProperties

  alias Tether.{Calls, Codec, Outbox, Running}
  alias Tether.Peer.Core

  @done %{
    version: 1,
    their_hello: %{},
    window: {4, 400},
    revision: 5,
    max_frame_bytes: 1_048_576,
    id: :shop,
    assigns: %{}
  }
  @some %{@done | version: 2}

  defp config(role, a) do
    %{
      role: role,
      name: "demo",
      handler: if(rem(a, 9) == 0, do: nil, else: :a_handler),
      assigns: %{},
      now: 0,
      rand: :rand.seed_s(:exsss, {a, 2, 3}),
      max_waiting: 3,
      max_calls: 2,
      max_call_bytes: 1_000_000,
      max_casts: 3,
      max_cast_bytes: 200,
      max_send_queue: 30,
      call_timeout: 50,
      cast_timeout: 70,
      heartbeat: 100,
      dead_after: 300,
      backoff: {10, 100},
      shutdown_grace: 50,
      handshake_timeout: 500,
      linger: 100,
      flush: 5,
      big_frame: 65_536,
      max_frame: 1_048_576
    }
  end

  # ---- the peer the test plays ----

  defp peer(role) do
    %{
      role: role,
      now: 0,
      timers: MapSet.new(),
      # tag => the caller monitored under it (nil for a watcher).
      monitors: %{},
      watchers: MapSet.new(),
      # Handlers started and not yet gone, and those of them stopped.
      handlers: MapSet.new(),
      started: MapSet.new(),
      killed: MapSet.new(),
      # Those that gave their answer: each ends on its own.
      finished: MapSet.new(),
      link: false,
      inbox: false,
      writer: false,
      dialing: false,
      handshaking: false,
      # A server: it has asked the listener for its id.
      registered: false,
      # The listener's answer to :register, while it has not come.
      answer: nil,
      # Messages the peer sent itself, not yet taken.
      mail: [],
      # Callers not yet answered, and those answered.
      asked: MapSet.new(),
      answered: MapSet.new(),
      callers: 0,
      # What must be the next events: answers to what an effect asked.
      forced: [],
      done: false
    }
  end

  # The event for one generated command, or nil when the peer could not
  # have it now. `a` and `b` pick among what there is.
  defp event({:timer, a, _}, _core, peer) do
    case Enum.sort(peer.timers) do
      [] ->
        nil

      timers ->
        case Enum.at(timers, rem(a, length(timers))) do
          :heartbeat -> {:timer, :heartbeat, {:heartbeat, peer.now}}
          {:cast_timeout, clock} = tag -> {:timer, tag, {:cast_timeout, clock, :note}}
          tag -> {:timer, tag, tag}
        end
    end
  end

  defp event({:mail, a, _}, _core, %{mail: [_ | _] = mail}),
    do: {:mail, Enum.at(mail, rem(a, length(mail)))}

  defp event({:request, a, b}, _core, peer) do
    by = if rem(b, 7) == 0, do: :infinity, else: peer.now + b - 30

    request =
      case rem(a, 8) do
        # A message comes as its bytes, as `Tether.call/3` hands it.
        0 -> {:call, Codec.encode({:grant, "h"}), by}
        1 -> {:call, Codec.encode({:slow, 1}), by}
        # Not bytes (not through `Tether`): never sent.
        2 -> {:call, {:grant, self()}, by}
        3 -> {:cast, Codec.encode({:note, "n"}), if(by == :infinity, do: peer.now + 10, else: by)}
        4 -> {:cast, Codec.encode({:revoke, "h"}), peer.now + 10}
        5 -> {:cast, Codec.encode({:note, String.duplicate("x", 300)}), peer.now + 10}
        _ -> {:sync, by}
      end

    {:ask, {:request, {{:caller, peer.callers}, :tag}, request, peer.now}}
  end

  defp event({:watch, a, _}, _core, peer),
    do: {:ask, {:watch, {{:caller, peer.callers}, :tag}, {:watcher, rem(a, 3)}}}

  defp event({:connector, a, _}, _core, %{dialing: true}) do
    case rem(a, 6) do
      0 -> {:connector, {:not_connected, :econnrefused}}
      1 -> {:connector, {:not_connected, {:refused, :replaced}}}
      2 -> {:connector, {:connected, @some}}
      _ -> {:connector, {:connected, @done}}
    end
  end

  defp event({:connector, _, _}, core, %{role: :server, handshaking: false, link: false})
       when core.deadline,
       do: {:plain, {:accepted, :socket}}

  defp event({:connector, a, _}, _core, %{handshaking: true}) do
    case rem(a, 6) do
      0 -> {:handshaker, {:handshaken, {:refused, :bad_proof}}}
      1 -> {:handshaker, {:handshaken, {:error, :closed}}}
      2 -> {:handshaker, :handshaker_down}
      _ -> {:handshaker, {:handshaken, {:ok, @done}}}
    end
  end

  # Arriving: mostly what a real client says first, :here; now and then
  # anything else.
  defp event({:frame, a, b}, %{arriving: true}, %{link: true} = peer) do
    envelope =
      if rem(a, 5) == 0,
        do: Enum.at([{:call, 0, {:grant, "h"}, nil}, {:ping, 0, 0}, {:here}, :hello], rem(b, 4)),
        else: :here

    {:plain, {:data, Codec.frame(envelope), peer.now}}
  end

  defp event({:frame, a, b}, core, %{link: true} = peer) do
    received = if core.receiving, do: core.receiving.received, else: 0
    sent = if core.sending, do: core.sending.next, else: 0
    theirs = if peer.role == :server, do: {:note, "n"}, else: {:revoke, "h"}

    # Mostly what an honest peer says; now and then what ends a connection.
    envelope =
      case rem(a, 40) do
        n when n in 0..4 ->
          {:call, core.running.highest + 1, {:grant, "h"}, nil}

        n when n in 5..7 ->
          {:call, core.running.highest + 1, {:grant, "h"}, rem(b, 80)}

        n when n in 8..9 ->
          {:call, rem(b, 6), {:slow, 1}, rem(b, 80)}

        10 ->
          {:call, core.running.highest + 1, {:nope, 1}, nil}

        n when n in 11..13 ->
          {:cancel, rem(b, 6)}

        n when n in 14..17 ->
          {:reply, rem(b, 6), {:granted, 1}}

        18 ->
          {:reply, rem(b, 6), :nonsense}

        n when n in 19..21 ->
          {:fail, rem(b, 6), Enum.at([:busy, :raised, :timeout, :weird], rem(b, 4))}

        n when n in 22..27 ->
          {:cast, received + 1, theirs}

        28 ->
          {:cast, received + 1, {:nope, 1}}

        29 ->
          {:cast, rem(b, 5), theirs}

        n when n in 30..32 ->
          {:ack, rem(b, sent + 1)}

        33 ->
          {:ack, rem(b, sent + 2)}

        n when n in 34..37 ->
          {if(rem(b, 2) == 0, do: :ping, else: :pong), received, rem(b, sent + 1)}

        38 ->
          Enum.at(
            [{:replaced, "mac"}, :hello, {:call, :x, 1, 2}, {:ack}, {:cast, 1}, :here],
            rem(b, 6)
          )

        39 ->
          {:ping, rem(b, 4), rem(b, sent + 2)}
      end

    bytes = if rem(a, 40) == 38 and rem(b, 7) == 6, do: <<1, 2, 3>>, else: Codec.frame(envelope)
    {:plain, {:data, bytes, peer.now}}
  end

  defp event({:link, a, _}, _core, %{link: true} = peer) do
    case rem(a, 4) do
      0 -> {:plain, {:link_down, :closed}}
      1 -> {:plain, {:link_down, :etimedout}}
      2 -> {:plain, {:send_failed, :closed}}
      3 -> {:plain, {:progress, peer.now}}
    end
  end

  defp event({:helper, a, b}, core, peer) do
    cond do
      rem(a, 4) == 0 and peer.inbox ->
        {:plain, {:inbox_exit, if(rem(b, 2) == 0, do: :boom, else: {:shutdown, :x})}}

      rem(a, 4) == 1 and peer.writer ->
        {:plain, {:writer_exit, :boom}}

      peer.writer and core.outbox != nil and Outbox.pending(core.outbox) > 0 ->
        {:plain, {:written, 1 + rem(b, Outbox.pending(core.outbox)), peer.now}}

      true ->
        nil
    end
  end

  # The inbox handled the cast it was on.
  defp event({:handled, a, _}, %{status: :up, receiving: r}, %{inbox: true})
       when r.handled < r.received do
    complaint =
      case rem(a, 5) do
        0 -> {:cast, :note, :raised, {:error, %RuntimeError{}, []}}
        1 -> {:cast, :note, :not_understood, nil}
        _ -> nil
      end

    {:plain, {:handled, r.handled + 1, complaint}}
  end

  defp event({:handler, a, b}, _core, peer) do
    case Enum.sort(peer.handlers) do
      [] ->
        nil

      handlers ->
        handler = Enum.at(handlers, rem(a, length(handlers)))

        case rem(b, 5) do
          0 ->
            {:handler_down, handler}

          4 ->
            {:plain,
             {:answer, handler, {:fail, 0, :not_understood},
              {:call, :grant, :not_understood, nil}}}

          1 ->
            {:plain, {:answer, handler, {:fail, 0, :bad_reply}, {:call, :grant, :bad_reply, :no}}}

          _ ->
            {:plain, {:answer, handler, {:reply, 0, Codec.encode({:granted, 1})}, nil}}
        end
    end
  end

  defp event({:gone, a, _}, _core, peer) do
    case Enum.sort(Map.keys(peer.monitors)) do
      [] -> nil
      tags -> {:gone, Enum.at(tags, rem(a, length(tags)))}
    end
  end

  # The listener's answer, when it did not come at once: now, late, or
  # more than once (only the first is one the core still waits for).
  defp event({:replaced, a, _}, _core, %{role: :server, answer: answer} = peer)
       when answer != nil and rem(a, 3) == 1,
       do: {:plain, {:registered, answer, peer.now}}

  defp event({:replaced, a, _}, _core, %{role: :server}),
    do: {:plain, if(rem(a, 3) == 0, do: :overtaken, else: :replaced)}

  # Told so by anyone at all: a client is replaced, wherever it is.
  defp event({:replaced, a, _}, _core, %{role: :client}) when rem(a, 4) == 0,
    do: {:plain, :replaced}

  defp event({:supervisor, _, _}, _core, _peer), do: {:plain, {:supervisor_down, :killed}}

  defp event({:terminate, a, _}, _core, _peer),
    do: {:plain, {:terminate, Enum.at([:normal, :shutdown, {:shutdown, :x}, :boom], rem(a, 4))}}

  defp event({:tick, a, _}, _core, _peer), do: {:tick, a}
  defp event(_command, _core, _peer), do: nil

  # What the peer does before the core hears: the timer is no longer
  # running, the caller is one more to answer, and so on.
  defp before({:timer, tag, event}, peer),
    do: {event, %{peer | timers: MapSet.delete(peer.timers, tag)}}

  defp before({:mail, event}, peer), do: {event, %{peer | mail: peer.mail -- [event]}}

  defp before({:ask, event}, peer) do
    from = elem(event, 1)
    {event, %{peer | callers: peer.callers + 1, asked: MapSet.put(peer.asked, from)}}
  end

  defp before({:connector, {:connected, _} = event}, peer),
    do: {event, %{peer | dialing: false, link: true}}

  defp before({:connector, event}, peer), do: {event, %{peer | dialing: false}}

  defp before({:handshaker, {:handshaken, {:ok, _}} = event}, peer),
    do: {event, %{peer | handshaking: false, link: true}}

  defp before({:handshaker, event}, peer), do: {event, %{peer | handshaking: false}}

  defp before({:handler_down, handler}, peer),
    do: {{:handler_down, handler}, %{peer | handlers: MapSet.delete(peer.handlers, handler)}}

  # The one monitored is gone: if it waited on a call or a sync, no one
  # is left to answer.
  defp before({:gone, tag}, peer) do
    {caller, monitors} = Map.pop(peer.monitors, tag)

    peer =
      case tag do
        {:watcher, _} -> %{peer | watchers: MapSet.delete(peer.watchers, elem(tag, 1))}
        _ -> %{peer | asked: MapSet.delete(peer.asked, {caller, :tag})}
      end

    {{:gone, tag}, %{peer | monitors: monitors}}
  end

  defp before({:plain, {:answer, handler, _, _} = event}, peer),
    do: {event, %{peer | finished: MapSet.put(peer.finished, handler)}}

  defp before({:plain, event}, peer), do: {event, peer}

  # ---- one event, its effects, and what must hold ----

  defp step(core, peer, event) do
    {next, effects} = Core.handle(core, event)
    peer = Enum.reduce(effects, peer, &effect(&1, &2, core, event))
    holds!(next, peer, event, effects)
    {next, peer}
  end

  defp effect({:send, envelope, bytes}, peer, before, event) do
    assert peer.writer, "sent with no writer: #{inspect(envelope)}"

    case {envelope, event} do
      # A client's first frame, as it comes up.
      {:here, {:armed, _}} ->
        assert before.role == :client and before.status in [:down, :replaced]

      # A server turned away as it arrived, or replaced while up.
      {{:replaced, _}, {:replaced_proof, _}} ->
        assert before.role == :server

      _ ->
        assert before.status == :up, "sent on a connection that was not up, at #{inspect(event)}"
    end

    # What the core frames, a message or reply in it as its bytes.
    assert bytes == Codec.encode(envelope)
    peer
  end

  defp effect(:outbox_over, peer, _, _), do: %{peer | mail: [:outbox_over | peer.mail]}

  defp effect({:reply, from, _answer}, peer, _, _) do
    assert from in peer.asked, "#{inspect(from)} answered, and it does not wait"
    refute from in peer.answered, "#{inspect(from)} answered twice"
    %{peer | asked: MapSet.delete(peer.asked, from), answered: MapSet.put(peer.answered, from)}
  end

  defp effect({:start_timer, tag, ms}, peer, _, _) do
    refute tag in peer.timers, "timer #{inspect(tag)} started while it runs"
    assert is_integer(ms) and ms >= 0
    %{peer | timers: MapSet.put(peer.timers, tag)}
  end

  defp effect({:cancel_timer, tag}, peer, _, _) do
    assert tag in peer.timers, "timer #{inspect(tag)} cancelled, and it does not run"
    %{peer | timers: MapSet.delete(peer.timers, tag)}
  end

  defp effect({:monitor, tag, who}, peer, _, _) do
    refute is_map_key(peer.monitors, tag), "#{inspect(tag)} monitored twice"

    case tag do
      {:watcher, pid} ->
        %{
          peer
          | monitors: Map.put(peer.monitors, tag, nil),
            watchers: MapSet.put(peer.watchers, pid)
        }

      _ ->
        %{peer | monitors: Map.put(peer.monitors, tag, who)}
    end
  end

  defp effect({:demonitor, tag}, peer, _, _) do
    assert is_map_key(peer.monitors, tag), "#{inspect(tag)} demonitored, and it is not monitored"
    %{peer | monitors: Map.delete(peer.monitors, tag)}
  end

  defp effect({:start_handler, handler, ref, _name, _message}, peer, _, _) do
    refute handler in peer.started, "handler #{handler} started twice"
    assert is_integer(ref)

    %{
      peer
      | handlers: MapSet.put(peer.handlers, handler),
        started: MapSet.put(peer.started, handler)
    }
  end

  defp effect({:kill_handler, handler}, peer, _, _) do
    assert handler in peer.started, "handler #{handler} stopped, and it never was"
    refute handler in peer.killed, "handler #{handler} stopped twice"
    %{peer | killed: MapSet.put(peer.killed, handler)}
  end

  defp effect({:inbox, {kind, seq, _}}, peer, _, _) when kind == :cast and is_integer(seq),
    do: tap(peer, &assert(&1.inbox, "a cast for an inbox that is not there"))

  defp effect({:inbox, {:skip, seq}}, peer, _, _) when is_integer(seq),
    do: tap(peer, &assert(&1.inbox, "a cast for an inbox that is not there"))

  defp effect({:tell, pids, _what}, peer, _, _) do
    assert Enum.all?(pids, &(&1 in peer.watchers)), "told someone who does not watch"
    peer
  end

  defp effect(:dial, peer, _, _) do
    refute peer.dialing, "dialed while dialing"
    %{peer | dialing: true}
  end

  defp effect({:handshake, :socket}, peer, _, _) do
    refute peer.handshaking
    %{peer | handshaking: true}
  end

  # Answered at once: the link is ready, or it failed.
  defp effect(:arm, peer, _, _) do
    assert peer.link

    answer =
      if rem(peer.callers + MapSet.size(peer.timers), 5) == 0,
        do: {:link_down, :einval},
        else: {:armed, peer.now}

    %{peer | forced: peer.forced ++ [answer]}
  end

  defp effect(:open, peer, _, _) do
    assert peer.link and not peer.inbox and not peer.writer
    %{peer | inbox: true, writer: true}
  end

  defp effect(:open_writer, peer, before, _) do
    assert peer.link and not peer.inbox and not peer.writer
    assert before.arriving, "a writer alone for a connection that was not arriving"
    %{peer | writer: true}
  end

  # Asked once, by a server that has read :here. The peer does not wait
  # for the answer: mostly it comes at once, taken or now and then turned
  # away; sometimes later, among whatever else happens meanwhile, or never.
  defp effect(:register, peer, before, event) do
    assert before.role == :server and before.arriving and before.status == :down
    assert match?({:data, _, _}, event)
    refute peer.registered, "registered twice"

    result =
      case rem(peer.callers + MapSet.size(peer.timers), 7) do
        0 -> {:error, :replaced}
        1 -> {:error, :overtaken}
        2 -> {:error, :closing}
        _ -> :ok
      end

    if rem(peer.callers + peer.now, 4) == 0,
      do: %{peer | registered: true, answer: result},
      else: %{peer | registered: true, forced: peer.forced ++ [{:registered, result, peer.now}]}
  end

  defp effect(:kill_connector, peer, _, _) do
    assert peer.dialing, "stopped a connector that is not there"
    %{peer | dialing: false}
  end

  defp effect(:close, peer, _, _) do
    assert peer.link, "closed a link that is not there"
    %{peer | link: false}
  end

  defp effect(:kill_inbox, peer, _, _) do
    assert peer.inbox, "stopped an inbox that is not there"
    %{peer | inbox: false}
  end

  defp effect(:kill_writer, peer, _, _) do
    assert peer.writer, "stopped a writer that is not there"
    %{peer | writer: false}
  end

  defp effect({:read_next, big?}, peer, _, _) when is_boolean(big?),
    do: tap(peer, &assert(&1.link, "read from a link that is not there"))

  defp effect({:verify_replaced, mac}, peer, _, _),
    do: %{
      peer
      | forced: peer.forced ++ [{:replaced_verified, mac == "mac" and rem(peer.callers, 2) == 0}]
    }

  defp effect(:prove_replaced, peer, _, _),
    do: %{peer | forced: peer.forced ++ [{:replaced_proof, {:replaced, "proof"}}]}

  defp effect({:log, level, text}, peer, _, _) when level in [:debug, :warning, :error] do
    assert is_binary(text)
    peer
  end

  defp effect({:telemetry, event, %{name: "demo", role: _, id: _, version: _}, args}, peer, _, _) do
    Code.ensure_loaded!(Tether.Telemetry)
    assert function_exported?(Tether.Telemetry, event, length(args) + 1)
    peer
  end

  defp effect(:stop_soon, peer, _, _), do: %{peer | mail: [:stop | peer.mail]}

  # The peer stops: terminate/2 is what comes next.
  defp effect({:stop, reason}, peer, _, _), do: %{peer | forced: [{:terminate, reason}]}

  # The grace: some handlers answer or go, and then it is over.
  defp effect({:drain, ms}, peer, _, _) when is_integer(ms) do
    ending =
      for handler <- Enum.sort(peer.handlers),
          handler not in peer.killed,
          rem(handler, 2) == 0,
          do: {:answer, handler, {:reply, 0, Codec.encode({:granted, 1})}, nil}

    finished = for {:answer, handler, _, _} <- ending, into: peer.finished, do: handler
    %{peer | forced: ending ++ [:drained], finished: finished}
  end

  defp effect({:flush, ms}, peer, _, _) when is_integer(ms),
    do: tap(peer, &assert(&1.writer, "flushed a writer that is not there"))

  defp holds!(core, peer, event, effects) do
    at = "after #{inspect(event)} (effects #{inspect(effects, limit: 12)})"

    assert Core.phase(core) in ~w(connecting backing_off waiting handshaking arriving up
                                  lingering replaced stopping draining stopped)a

    # A server is up only by way of :here and the listener; arriving, it
    # is not up, and has its link and its deadline.
    if core.role == :server and core.status == :up,
      do: assert(peer.registered, "a server up that never registered, #{at}")

    if core.arriving do
      assert core.role == :server and core.status == :down and core.link and core.deadline

      # (Its deadline just passed: it is stopping, and terminate/2 is next.)
      assert :handshake_timeout in peer.timers or event == :handshake_timeout,
             "arriving with no deadline, #{at}"

      refute peer.inbox or peer.writer, "arriving with an inbox or a writer, #{at}"
    end

    # A client replaced is never inert: it dials, has a link coming up, or
    # waits to dial.
    if Core.phase(core) == :replaced,
      do:
        assert(
          core.dialing or core.link or :connect in peer.timers,
          "replaced, and never dialing again, #{at}"
        )

    running = for {handler, _} <- Running.handlers(core.running), do: handler
    assert length(running) <= core.running.limit, "more than max_calls run, #{at}"

    for handler <- running do
      assert handler in peer.handlers, "the core holds handler #{handler}, which is gone, #{at}"
      refute handler in peer.killed, "the core holds handler #{handler}, which it stopped, #{at}"

      assert {:handler_timeout, handler} in peer.timers,
             "handler #{handler} has no deadline, #{at}"
    end

    # Whoever waits is held, and whoever is held waits.
    held =
      for({_ref, {_who, {from, _, _, _}}} <- core.calls.waiting, do: from) ++
        for {_id, {from, _, _}} <- core.syncs, do: from

    assert Enum.sort(held) == Enum.sort(peer.asked),
           "callers waiting and callers held differ, #{at}"

    # No timer outlives what it times.
    unless core.stopped do
      for tag <- peer.timers do
        case tag do
          {:handler_timeout, handler} ->
            assert handler in running,
                   "a deadline for handler #{handler}, which does not run, #{at}"

          {:call_timeout, ref} ->
            assert match?(%{^ref => {_, {_, _, true, _}}}, core.calls.waiting),
                   "a timer for call #{ref}, which does not wait, #{at}"

          {:sync_timeout, id} ->
            assert match?(%{^id => {_, _, true}}, core.syncs), "a timer for a sync gone, #{at}"

          {:cast_timeout, clock} ->
            assert match?({_seq, ^clock}, core.cast_clock), "a clock for no cast, #{at}"

          tag ->
            assert tag in [:heartbeat, :connect, :handshake_timeout, :stop]
        end
      end
    end

    assert Calls.size(core.calls) <= core.calls.limit
    assert map_size(core.syncs) <= core.limits.max_waiting

    if core.status == :up do
      assert core.link and core.writer and core.sending != nil and core.receiving != nil
      assert peer.link and peer.inbox and peer.writer, "up without its link or helpers, #{at}"
    else
      assert held == [], "callers left waiting on a connection that is down, #{at}"

      assert running == [], "handlers kept by a connection that is down, #{at}"

      # Nothing outlives its connection: every handler was stopped, or
      # had given its answer and ends on its own.
      left = peer.handlers |> MapSet.difference(peer.killed) |> MapSet.difference(peer.finished)
      assert MapSet.size(left) == 0, "handlers #{inspect(left)} outlive their connection, #{at}"
      assert core.receiving == nil and core.cast_clock == nil
      # Its sender is made when the handshake is done, a step before it is up.
      assert core.sending == nil or (core.link and not core.lingering)
      refute peer.inbox, "an inbox on a connection that is down, #{at}"
    end

    assert core.link == peer.link, "the core and the peer differ on the link, #{at}"
    assert core.writer == peer.writer, "the core and the peer differ on the writer, #{at}"
    assert core.writer == (core.outbox != nil)

    if core.outbox != nil and Outbox.over?(core.outbox) do
      assert :outbox_over in peer.mail or :outbox_over in effects or core.status != :up,
             "past twice max_send_queue, and not said, #{at}"
    end

    if core.stopped do
      refute peer.link or peer.inbox or peer.writer, "stopped with something left, #{at}"
      assert core.syncs == %{}
    end
  end

  # Every command in turn, and after each whatever its effects asked back.
  defp run(role, a, commands) do
    core = Core.new(config(role, a))
    {core, peer} = step(core, peer(role), :start)

    Enum.reduce_while(commands, {core, peer}, fn command, {core, peer} ->
      {core, peer} =
        case event(command, core, peer) do
          nil ->
            {core, peer}

          {:tick, ms} ->
            {core, %{peer | now: peer.now + ms}}

          chosen ->
            {event, peer} = before(chosen, peer)
            forced(step(core, peer, event))
        end

      if core.stopped, do: {:halt, {core, peer}}, else: {:cont, {core, peer}}
    end)
  end

  defp forced({core, %{forced: []} = peer}), do: {core, peer}

  defp forced({core, %{forced: [event | rest]} = peer}) do
    if core.stopped,
      do: {core, %{peer | forced: []}},
      else: forced(step(core, %{peer | forced: rest}, event))
  end

  defp commands do
    kind =
      frequency([
        {6, constant(:timer)},
        {2, constant(:mail)},
        {8, constant(:request)},
        {1, constant(:watch)},
        {6, constant(:connector)},
        {12, constant(:frame)},
        {1, constant(:link)},
        {2, constant(:helper)},
        {4, constant(:handled)},
        {5, constant(:handler)},
        {2, constant(:gone)},
        {1, constant(:replaced)},
        {1, constant(:supervisor)},
        {1, constant(:terminate)},
        {4, constant(:tick)}
      ])

    list_of(tuple({kind, integer(0..200), integer(0..200)}), max_length: 200)
  end

  property "any life of a connection keeps its books straight" do
    check all(
            role <- member_of([:client, :server]),
            a <- integer(0..50),
            commands <- commands(),
            max_runs: 1_000
          ) do
      {core, peer} = run(role, a, commands)
      # However it went, it can be stopped, and then nothing is left.
      {core, _peer} = forced(step(core, peer, {:terminate, :shutdown}))
      assert core.stopped
    end
  end

  property "the same events give the same connection and effects: nothing comes from outside" do
    check all(
            role <- member_of([:client, :server]),
            a <- integer(0..50),
            commands <- commands(),
            max_runs: 50
          ) do
      assert run(role, a, commands) == run(role, a, commands)
    end
  end
end
