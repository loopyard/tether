defmodule Tether.Test.Simulation do
  @moduledoc """
  A deterministic simulation of one client and the server peers it
  connects to, as their cores (`Tether.Peer.Core.handle/2`), over a
  simulated network, under virtual time. Nothing here is a process, a
  socket or a clock: one seed gives one run, event for event, so a run
  that breaks a promise is replayed with its seed alone.

  What it plays, in place of `Tether.Peer`, the listener and the
  network:

    * the shell (`Tether.Peer`): each effect done as the peer does it,
      timers that fire after they are cancelled when their message is in
      the mailbox already, a frame read only after `{:read_next, _}`, a
      process that is paused, so its mailbox fills;
    * the listener: `Tether.Listener.Registry` and
      `Tether.Listener.Admission`, the pure rules it runs by, for who
      holds the id and who is overtaken;
    * the network: each connection is two one-way byte streams, in
      order, with a latency, a rate in bytes per millisecond (a frame
      takes as long as its bytes do, and while it arrives the reader
      hears `{:progress, now}`), and faults: one way or both ways
      blackholed for a while (bytes held, not lost, as TCP does), a
      reset, a frame lost outright (a link that is not TCP), a peer
      paused, the server peer stopped, a connection kicked;
    * the callers: calls, casts and syncs from both ends at random, with
      handlers that answer, are slow, raise, answer what is not plain
      data, hang, are killed, or have no clause; callers that die; and a
      caller's own wait (`Tether.call/3` gives up a second past its
      timeout).

  At the end the faults stop, the client must come back up and answer a
  call, and everything is stopped. The run is then held to the same
  ledger `test/whole_test.exs` uses (`Tether.Test.Whole.Ledger`: C1-C5,
  L1, L5, F2), and to what only a simulation can see: no caller answered
  twice, at most `max_calls` handlers at once, a sender never past the
  cast window it was given, no honest sender closed as overloaded, every
  cast and sync answered, every peer stopped.

  `run/2` gives `%{seed:, violations:, stats:, trace:}`; `report/1`
  says a failed run as its seed, its violations and the end of its
  trace.
  """

  alias Tether.Listener.{Admission, Registry}
  alias Tether.Running
  alias Tether.Test.Whole.Ledger

  @id :shop
  @run "a run"
  @max_steps 3_000_000

  # ---- running ----

  @doc """
  One run. `opts`: `impl:` the core (default `Tether.Peer.Core`; a
  mutant to see the checks catch it), `length:` the virtual milliseconds
  of work and faults (default 20 000).
  """
  def run(seed, opts \\ []) do
    w = world(seed, Keyword.get(opts, :impl, Tether.Peer.Core), Keyword.get(opts, :length))
    w = loop(w)
    w = finish(w)

    %{
      seed: seed,
      violations: Enum.reverse(w.problems),
      stats: w.stats,
      trace: w.trace,
      config: w.cfg
    }
  end

  @doc "A failed run, as it is to be read: its seed, what broke, and how it got there."
  def report(result, lines \\ 250) do
    tail = result.trace |> Enum.take(lines) |> Enum.reverse() |> Enum.map_join("\n", &line/1)

    """
    seed #{result.seed} broke #{length(result.violations)} promise(s):
      #{Enum.map_join(Enum.take(result.violations, 20), "\n  ", & &1)}

    replay: SIM_SEED=#{result.seed} mix test test/simulation_test.exs
    config: #{inspect(shown_config(result.config), limit: :infinity)}

    the last #{lines} steps (ms, who, what came, what was done):
    #{tail}
    """
  end

  defp shown_config(cfg),
    do: %{cfg | client: Map.delete(cfg.client, :rand), server: Map.delete(cfg.server, :rand)}

  # ---- the world ----

  defp world(seed, impl, length) do
    w = %{
      seed: seed,
      impl: impl,
      rand: :rand.seed_s(:exsss, {seed, 51, 2026}),
      now: 0,
      seq: 0,
      steps: 0,
      queue: :gb_trees.empty(),
      cfg: nil,
      net: %{latency: 5, rate: %{c2s: :infinity, s2c: :infinity}, hole: %{c2s: 0, s2c: 0}},
      lose: %{c2s: false, s2c: false},
      peers: %{},
      labels: %{},
      servers: 0,
      conns: %{},
      conn_seq: 0,
      frame_seq: 0,
      # Each writer's messages in parts, not yet written: {pid, cid} to
      # a queue of their parts, as the writer goes through them.
      going: %{},
      timer_seq: 0,
      timer_due: %{},
      cancelled: MapSet.new(),
      registry: Registry.new(),
      admission: Admission.new(1_000),
      # What the callers asked, and what came back.
      n: 0,
      ledger: Ledger.new(),
      casts: %{},
      syncs: %{},
      froms: %{},
      replied: MapSet.new(),
      dead_callers: MapSet.new(),
      events: [],
      rows: [],
      order: 0,
      handled: MapSet.new(),
      probe: nil,
      settled: false,
      problems: [],
      stats: %{},
      trace: []
    }

    {cfg, w} = configure(w, length)
    w = %{w | cfg: cfg, net: %{w.net | latency: cfg.latency}}

    client = pid(9_000)
    w = add_peer(w, client, :client, "client")
    w = top(w, client, :start)
    w = top(w, client, {:watch, {watcher(), :w}, watcher()})

    w
    |> schedule(0, :work)
    |> schedule(0, :fault)
    |> schedule(cfg.length, :heal)
  end

  # What this run is made of: limits and times for each side, the network,
  # and how busy it is. Small limits, so they are reached.
  defp configure(w, length) do
    {heartbeat, w} = pick(w, [30, 60, 150, 400])
    {beats, w} = pick(w, [2, 3, 5])
    {call_timeout, w} = pick(w, [100, 400, 2_000])
    {backoff_min, w} = pick(w, [5, 30, 150])
    {backoff_max, w} = pick(w, [300, 1_500])
    {handshake_timeout, w} = pick(w, [300, 1_000, 4_000])
    {linger, w} = pick(w, [50, 400])
    {grace, w} = pick(w, [0, 100, 500])
    # At rest, a round trip and a heartbeat fit well within dead_after: a
    # link slower than that is never up for long, however correct.
    {latency, w} = pick(w, Enum.filter([1, 5, 20, 60], &(4 * &1 < heartbeat * beats)))
    # Long enough for a handshake on the network as it is at rest (four
    # crossings); a fault that slows it can still make a dial give up.
    {connect_timeout, w} = pick(w, Enum.filter([150, 1_000, 5_000], &(&1 > 5 * latency)))
    {work_gap, w} = pick(w, [4, 15, 50])
    {fault_gap, w} = pick(w, [150, 600, 2_500])
    {lossy, w} = chance(w, 0.2)

    shared = %{
      heartbeat: heartbeat,
      dead_after: heartbeat * beats,
      call_timeout: call_timeout,
      backoff: {backoff_min, backoff_max},
      handshake_timeout: handshake_timeout,
      linger: linger,
      shutdown_grace: grace,
      flush: 50,
      big_frame: 65_536,
      max_frame: 1_048_576
    }

    {client, w} = side(w, shared, :client)
    {server, w} = side(w, shared, :server)

    {%{
       client: client,
       server: server,
       latency: latency,
       connect_timeout: connect_timeout,
       work_gap: work_gap,
       fault_gap: fault_gap,
       lossy: lossy,
       length: length || 20_000,
       settle: 60_000
     }, w}
  end

  defp side(w, shared, role) do
    {max_calls, w} = pick(w, [1, 2, 4])
    {max_waiting, w} = pick(w, [2, 4, 8])
    {max_casts, w} = pick(w, [1, 3, 6])
    {max_cast_bytes, w} = pick(w, [400, 5_000, 200_000, 1_000_000])
    {max_send_queue, w} = pick(w, [3_000, 100_000, 1_000_000])
    {cast_timeout, w} = pick(w, [150, 1_000, 5_000])
    {seed, w} = between(w, 1, 1_000_000)

    {Map.merge(shared, %{
       role: role,
       name: :sim,
       handler: :a_handler,
       assigns: %{},
       now: 0,
       rand: :rand.seed_s(:exsss, {seed, 1, 1}),
       max_waiting: max_waiting,
       max_calls: max_calls,
       max_call_bytes: 1_000_000,
       max_casts: max_casts,
       max_cast_bytes: max_cast_bytes,
       max_send_queue: max_send_queue,
       cast_timeout: cast_timeout,
       max_frame_bytes: 1_048_576
     }), w}
  end

  defp pid(k), do: :erlang.list_to_pid(~c"<0.#{k}.0>")
  defp watcher, do: pid(8_999)

  defp add_peer(w, pid, role, label) do
    config = Map.fetch!(w.cfg, role)

    peer = %{
      role: role,
      label: label,
      cfg: config,
      core: w.impl.new(%{config | now: w.now}),
      dead: false,
      terminating: false,
      draining: false,
      link: nil,
      reading: false,
      writer: nil,
      inbox: nil,
      inbox_gen: 0,
      timers: %{},
      monitors: %{},
      handlers: %{},
      racing: MapSet.new(),
      connector: nil,
      next: [],
      stop: nil,
      flush_until: -1,
      paused_until: 0
    }

    %{w | peers: Map.put(w.peers, pid, peer), labels: Map.put(w.labels, pid, label)}
  end

  # ---- the queue ----

  defp schedule(w, at, item) do
    at = max(at, w.now)
    %{w | seq: w.seq + 1, queue: :gb_trees.insert({at, w.seq}, item, w.queue)}
  end

  defp loop(w) when w.steps > @max_steps,
    do: problem(w, "the run did not end within #{@max_steps} events")

  defp loop(w) do
    if :gb_trees.is_empty(w.queue) do
      w
    else
      {{at, seq}, item, queue} = :gb_trees.take_smallest(w.queue)
      w = %{w | now: at, queue: queue, steps: w.steps + 1}

      case safely(w, seq, item) do
        {:ok, w} -> loop(w)
        {:raised, w} -> w
      end
    end
  end

  # A core that raises ends the run, said as what broke.
  defp safely(w, seq, item) do
    {:ok, dispatch(w, seq, item)}
  rescue
    e ->
      {:raised,
       problem(
         w,
         "#{inspect(item, limit: 8)} raised: #{Exception.format(:error, e, __STACKTRACE__)}"
       )}
  end

  # Whose mailbox an item is in: a paused peer takes it when it wakes, in
  # the order it came, a
  # dead one never (a request to it is answered as Tether.call/3 does
  # for a process that is gone).
  defp dispatch(w, seq, item) do
    case owner(item) do
      nil ->
        act(w, item)

      pid ->
        peer = Map.fetch!(w.peers, pid)

        cond do
          peer.dead ->
            gone(w, item)

          # Kept in the order it came, however often it waits.
          peer.paused_until > w.now ->
            %{w | queue: :gb_trees.insert({peer.paused_until, seq}, item, w.queue)}

          peer.draining and not draining?(item) ->
            gone(w, item)

          true ->
            w |> act(item) |> settle(pid)
        end
    end
  end

  defp owner({:event, pid, _}), do: pid
  defp owner({:request, pid, _, _}), do: pid
  defp owner({:timer, pid, _, _}), do: pid
  defp owner({:try_read, pid}), do: pid
  defp owner({:progress, pid, _, _, _}), do: pid
  defp owner({:written, pid, _, _}), do: pid
  defp owner({:answer, pid, _, _}), do: pid
  defp owner({:inbox_done, pid, _, _, _}), do: pid
  defp owner({:down, pid, _, _}), do: pid
  defp owner({:dial_done, pid, _, _}), do: pid
  defp owner({:handshaken, pid, _}), do: pid
  defp owner({:registered, pid, _}), do: pid
  defp owner({:drain_end, pid}), do: pid
  defp owner(_), do: nil

  # While a peer drains (in terminate/2), it hears only its handlers.
  defp draining?({:answer, _, _, _}), do: true
  defp draining?({:drain_end, _}), do: true
  defp draining?(_), do: false

  defp gone(w, {:request, _pid, from, _request}), do: reply(w, from, {:error, :disconnected})
  defp gone(w, _item), do: w

  # After a peer has taken a message: one that said {:stop, reason}
  # terminates.
  defp settle(w, pid) do
    peer = w.peers[pid]

    if peer.stop != nil and not peer.terminating and not peer.dead,
      do: terminate(w, pid, peer.stop),
      else: w
  end

  # ---- a step of a core, and its effects ----

  defp top(w, pid, event), do: w |> step(pid, event) |> settle(pid)

  defp step(w, pid, event) do
    peer = w.peers[pid]
    {core, effects} = w.impl.handle(peer.core, event)
    w = put_in(w.peers[pid].core, core)
    w = %{w | trace: [{w.now, peer.label, event, effects} | w.trace]}
    w = Enum.reduce(effects, w, &effect(&2, pid, &1))
    w = check(w, pid)
    next = w.peers[pid].next
    w = put_in(w.peers[pid].next, [])
    Enum.reduce(Enum.reverse(next), w, &step(&2, pid, &1))
  end

  defp follow(w, pid, event), do: update_in(w.peers[pid].next, &[event | &1])

  defp effect(w, pid, {:send, _envelope, bytes}) do
    peer = w.peers[pid]
    if peer.writer != nil, do: transmit(w, pid, peer.writer, bytes), else: w
  end

  # A message in parts, as Tether.Peer.Writer sends it: its frame in
  # its turn, then a part at a time, with what is sent meanwhile going
  # between them.
  defp effect(w, pid, {:send_parts, envelope, bytes, body}) do
    peer = w.peers[pid]

    if peer.writer != nil do
      w = count(w, {:parts, elem(envelope, 0)})
      cid = peer.writer
      w = transmit(w, pid, cid, bytes)
      queue = Map.get(w.going, {pid, cid}, :queue.new())
      parts = :queue.join(queue, :queue.from_list(split(body)))
      w = %{w | going: Map.put(w.going, {pid, cid}, parts)}
      if :queue.is_empty(queue), do: schedule(w, w.now, {:part, pid, cid}), else: w
    else
      w
    end
  end

  defp effect(w, pid, :outbox_over), do: schedule(w, w.now, {:event, pid, :outbox_over})
  # A reply goes to its caller as its bytes, decoded there, as
  # Tether.call/3 does.
  defp effect(w, _pid, {:reply, from, {:reply, bytes}}) do
    case Tether.Codec.payload(bytes) do
      {:ok, _name, {:echo, n, _pad}} -> reply(w, from, {:ok, {:echo, n}})
      {:ok, _name, reply} -> reply(w, from, {:ok, reply})
      {:error, :not_understood} -> reply(w, from, {:error, :reply_not_understood})
      {:error, :not_plain} -> reply(w, from, {:error, :bad_reply})
    end
  end

  defp effect(w, _pid, {:reply, from, answer}), do: reply(w, from, answer)

  defp effect(w, pid, {:start_timer, tag, ms}) do
    id = w.timer_seq
    w = %{w | timer_seq: id + 1, timer_due: Map.put(w.timer_due, id, w.now + ms)}
    w = put_in(w.peers[pid].timers[tag], id)
    schedule(w, w.now + ms, {:timer, pid, tag, id})
  end

  # A timer whose message is in the mailbox already goes off all the
  # same (Process.cancel_timer/1 does not take it back).
  defp effect(w, pid, {:cancel_timer, tag}) do
    case Map.pop(w.peers[pid].timers, tag) do
      {nil, _} ->
        w

      {id, timers} ->
        w = put_in(w.peers[pid].timers, timers)

        if Map.fetch!(w.timer_due, id) > w.now,
          do: %{w | cancelled: MapSet.put(w.cancelled, id)},
          else: w
    end
  end

  defp effect(w, pid, {:monitor, tag, who}) do
    w = put_in(w.peers[pid].monitors[tag], who)

    if MapSet.member?(w.dead_callers, who),
      do: schedule(w, w.now, {:down, pid, tag, who}),
      else: w
  end

  defp effect(w, pid, {:demonitor, tag}),
    do: update_in(w.peers[pid].monitors, &Map.delete(&1, tag))

  # Its message comes as its bytes, decoded in the handler's process.
  defp effect(w, pid, {:start_handler, handler, ref, _name, bytes}) do
    {:ok, _name, message} = Tether.Codec.payload(bytes)
    start_handler(w, pid, handler, ref, message)
  end

  defp effect(w, pid, {:kill_handler, handler}) do
    peer = w.peers[pid]

    case Map.pop(peer.handlers, handler) do
      {nil, _} ->
        w

      # Its answer may be in the mailbox already: the peer still takes it.
      {due, handlers} ->
        racing =
          if is_integer(due) and due <= w.now,
            do: MapSet.put(peer.racing, handler),
            else: peer.racing

        put_in(w.peers[pid], %{peer | handlers: handlers, racing: racing})
    end
  end

  defp effect(w, pid, {:inbox, what}) do
    case w.peers[pid].inbox do
      nil ->
        problem(w, "#{label(w, pid)} handed a cast to an inbox it does not have")

      inbox ->
        w |> put_in([:peers, pid, :inbox], %{inbox | queue: inbox.queue ++ [what]}) |> pump(pid)
    end
  end

  # Only the test watches; what it is told goes to the ledger, filed
  # under the peer that said it.
  defp effect(w, pid, {:tell, pids, what}) do
    cond do
      pids -- [watcher()] != [] ->
        problem(w, "#{label(w, pid)} told #{inspect(pids)}, who never watched")

      pids == [] ->
        w

      true ->
        %{w | events: [{:tether, pid, what} | w.events]}
    end
  end

  defp effect(w, pid, :dial), do: dial(w, pid)

  defp effect(w, pid, {:handshake, cid}),
    do: schedule(w, Map.fetch!(w.conns, cid).shaken_at, {:handshaken, pid, cid})

  defp effect(w, pid, :arm) do
    w = update_in(w.peers[pid], &%{&1 | reading: true})
    w = follow(w, pid, {:armed, w.now})
    schedule(w, w.now, {:try_read, pid})
  end

  defp effect(w, pid, :open) do
    peer = w.peers[pid]

    w
    |> put_in([:peers, pid, :inbox], %{gen: peer.inbox_gen + 1, queue: [], busy: nil})
    |> put_in([:peers, pid, :inbox_gen], peer.inbox_gen + 1)
    |> effect(pid, :open_writer)
  end

  defp effect(w, pid, :open_writer), do: put_in(w.peers[pid].writer, w.peers[pid].link)

  defp effect(w, pid, :register), do: schedule(w, w.now + 1, {:register, pid})

  defp effect(w, pid, :kill_connector) do
    case w.peers[pid].connector do
      nil -> w
      cid -> w |> put_in([:peers, pid, :connector], nil) |> abandon(cid)
    end
  end

  defp effect(w, pid, :close) do
    case w.peers[pid].link do
      nil -> w
      cid -> w |> close(pid, cid) |> put_in([:peers, pid, :link], nil)
    end
  end

  defp effect(w, pid, :kill_inbox), do: put_in(w.peers[pid].inbox, nil)
  defp effect(w, pid, :kill_writer), do: put_in(w.peers[pid].writer, nil)

  defp effect(w, pid, {:read_next, _big?}) do
    w = put_in(w.peers[pid].reading, true)
    schedule(w, w.now, {:try_read, pid})
  end

  # The other side is honest, and holds the secret.
  defp effect(w, pid, {:verify_replaced, _mac}),
    do: follow(w, pid, {:replaced_verified, true})

  defp effect(w, pid, :prove_replaced),
    do: follow(w, pid, {:replaced_proof, {:replaced, :binary.copy(<<7>>, 32)}})

  defp effect(w, _pid, {:log, :warning, text}) do
    if text =~ "past the window",
      do: problem(w, "an honest sender was closed for going past its cast window: #{text}"),
      else: w
  end

  defp effect(w, _pid, {:log, _level, _text}), do: w

  defp effect(w, _pid, {:telemetry, :connection, _meta, [status, reason]}),
    do: count(w, {:connection, status, reason_kind(reason)})

  defp effect(w, _pid, {:telemetry, :busy, _meta, [what, limit]}),
    do: count(w, {:busy, what, limit})

  defp effect(w, _pid, {:telemetry, :unacknowledged, _meta, [n]}),
    do: count(w, :handed_back, n)

  defp effect(w, _pid, {:telemetry, _event, _meta, _args}), do: w
  defp effect(w, pid, :stop_soon), do: schedule(w, w.now, {:event, pid, :stop})

  defp effect(w, pid, {:stop, reason}), do: put_in(w.peers[pid].stop, reason)

  defp effect(w, pid, {:drain, ms}) do
    w = put_in(w.peers[pid].draining, true)
    schedule(w, w.now + ms, {:drain_end, pid})
  end

  defp effect(w, pid, {:flush, ms}), do: put_in(w.peers[pid].flush_until, w.now + ms)

  defp effect(w, pid, other),
    do:
      problem(
        w,
        "#{label(w, pid)} gave an effect the simulation does not know: #{inspect(other)}"
      )

  # ---- what each item is ----

  defp act(w, :work), do: work(w)
  defp act(w, :fault), do: fault(w)
  defp act(w, :heal), do: heal(w)
  defp act(w, :probe), do: probe(w)
  defp act(w, :shutdown), do: shutdown(w)
  defp act(w, {:unpause, _pid}), do: w

  defp act(w, {:event, pid, event}), do: step(w, pid, event)

  defp act(w, {:request, pid, from, request}),
    do: step(w, pid, {:request, from, request, w.now})

  defp act(w, {:timer, pid, tag, id}) do
    if MapSet.member?(w.cancelled, id) do
      w
    else
      w = update_in(w.peers[pid].timers, &Map.delete(&1, tag))
      step(w, pid, timer_event(w, pid, tag))
    end
  end

  defp act(w, {:try_read, pid}), do: try_read(w, pid)

  defp act(w, {:progress, pid, cid, dir, fid}) do
    peer = w.peers[pid]
    conn = w.conns[cid]
    d = conn.dirs[dir]

    if peer.link == cid and peer.reading and :queue.is_empty(d.buf) and is_map_key(d.flight, fid),
      do: w |> count(:progress) |> step(pid, {:progress, w.now}),
      else: w
  end

  # The next part of a writer's oldest message in parts, once what it
  # wrote before is on its way; then the one after, in turn.
  defp act(w, {:part, pid, cid}) do
    conn = w.conns[cid]
    side = side_of(conn, pid)

    case :queue.out(Map.get(w.going, {pid, cid}, :queue.new())) do
      {{:value, part}, rest} when not conn.dead and :erlang.map_get(side, conn.open) ->
        n = byte_size(part)
        w = transmit(w, pid, cid, Tether.Peer.Writer.part_head(n) <> part, n)
        w = %{w | going: Map.put(w.going, {pid, cid}, rest)}
        free = w.conns[cid].dirs[out_dir(side)].busy_until

        if :queue.is_empty(rest),
          do: %{w | going: Map.delete(w.going, {pid, cid})},
          else: schedule(w, max(free, w.now + 1), {:part, pid, cid})

      _ ->
        %{w | going: Map.delete(w.going, {pid, cid})}
    end
  end

  defp act(w, {:written, pid, cid, bytes}) do
    if w.peers[pid].writer == cid, do: step(w, pid, {:written, bytes, w.now}), else: w
  end

  defp act(w, {:answer, pid, handler, event}) do
    peer = w.peers[pid]

    cond do
      is_map_key(peer.handlers, handler) ->
        w = update_in(w.peers[pid].handlers, &Map.delete(&1, handler))
        w |> step(pid, event) |> drained(pid)

      MapSet.member?(peer.racing, handler) ->
        w = update_in(w.peers[pid].racing, &MapSet.delete(&1, handler))
        w |> step(pid, event) |> drained(pid)

      true ->
        w
    end
  end

  defp act(w, {:inbox_done, pid, gen, seq, complaint}) do
    case w.peers[pid].inbox do
      %{gen: ^gen} = inbox ->
        w = put_in(w.peers[pid].inbox, %{inbox | busy: nil})
        w |> step(pid, {:handled, seq, complaint}) |> pump(pid)

      _ ->
        w
    end
  end

  defp act(w, {:down, pid, tag, who}) do
    case w.peers[pid].monitors do
      %{^tag => ^who} ->
        w = update_in(w.peers[pid].monitors, &Map.delete(&1, tag))
        step(w, pid, {:gone, tag})

      _ ->
        w
    end
  end

  defp act(w, {:accept, cid}), do: accept(w, cid)

  defp act(w, {:dial_done, pid, cid, outcome}) do
    conn = w.conns[cid]

    cond do
      w.peers[pid].connector != cid ->
        # A dial no one waits for: its socket is closed.
        abandon(w, cid)

      outcome == :ok and not conn.dead and not conn.refused ->
        w = update_in(w.peers[pid], &%{&1 | connector: nil, link: cid})
        step(w, pid, {:connected, done(w, :client)})

      true ->
        reason = if outcome == :ok, do: :closed, else: outcome
        w = w |> put_in([:peers, pid, :connector], nil) |> abandon(cid)
        step(w, pid, {:not_connected, reason})
    end
  end

  defp act(w, {:handshaken, pid, cid}) do
    conn = w.conns[cid]

    if conn.dead or not conn.open.client do
      w = put_in(w.conns[cid].refused, true)
      step(w, pid, {:handshaken, {:error, :closed}})
    else
      w = %{w | admission: Admission.arriving(w.admission, pid, @id)}
      w = put_in(w.peers[pid].link, cid)
      step(w, pid, {:handshaken, {:ok, done(w, :server)}})
    end
  end

  defp act(w, {:register, pid}), do: register(w, pid)

  defp act(w, {:registered, pid, result}), do: step(w, pid, {:registered, result, w.now})

  defp act(w, {:drain_end, pid}) do
    if w.peers[pid].draining, do: w |> step(pid, :drained) |> dead(pid), else: w
  end

  defp act(w, {:arrive, cid, dir, fid}) do
    conn = w.conns[cid]
    d = conn.dirs[dir]

    case Map.pop(d.flight, fid) do
      {nil, _} ->
        w

      {_frame, flight} when not :erlang.map_get(:server, conn.open) and dir == :c2s ->
        put_in(w.conns[cid].dirs[dir].flight, flight)

      {_frame, flight} when not :erlang.map_get(:client, conn.open) and dir == :s2c ->
        put_in(w.conns[cid].dirs[dir].flight, flight)

      {%{bytes: bytes}, flight} ->
        d = %{d | flight: flight, buf: :queue.in({:frame, bytes}, d.buf)}
        w = put_in(w.conns[cid].dirs[dir], d)
        wake(w, conn, dir)
    end
  end

  defp act(w, {:fin, cid, dir}) do
    conn = w.conns[cid]

    if conn.open[receiver_side(dir)] do
      w = update_in(w.conns[cid].dirs[dir].buf, &:queue.in(:fin, &1))
      wake(w, conn, dir)
    else
      w
    end
  end

  defp act(w, {:caller_timeout, kind, n}), do: caller_timeout(w, kind, n)

  defp timer_event(w, _pid, :heartbeat), do: {:heartbeat, w.now}
  defp timer_event(_w, _pid, tag) when is_atom(tag), do: tag

  # The cast running is the oldest handed to the inbox and not handled.
  defp timer_event(w, pid, {:cast_timeout, clock}) do
    name =
      case w.peers[pid].inbox do
        %{busy: {_seq, name}} -> name
        _ -> nil
      end

    {:cast_timeout, clock, name}
  end

  defp timer_event(_w, _pid, tag), do: tag

  # ---- ending ----

  defp terminate(w, pid, reason) do
    w = put_in(w.peers[pid].terminating, true)

    w =
      case w.peers[pid].connector do
        nil -> w
        cid -> w |> put_in([:peers, pid, :connector], nil) |> abandon(cid)
      end

    w = step(w, pid, {:terminate, reason})
    if w.peers[pid].draining, do: drained(w, pid), else: dead(w, pid)
  end

  # Draining: every handler has ended.
  defp drained(w, pid) do
    peer = w.peers[pid]

    if peer.draining and Running.size(peer.core.running) == 0,
      do: w |> step(pid, :drained) |> dead(pid),
      else: w
  end

  defp dead(w, pid) do
    peer = w.peers[pid]

    w =
      if peer.core.stopped,
        do: w,
        else: problem(w, "#{label(w, pid)} terminated, and its core did not stop")

    w =
      case peer.link do
        nil -> w
        cid -> close(w, pid, cid)
      end

    w =
      put_in(w.peers[pid], %{
        peer
        | dead: true,
          draining: false,
          link: nil,
          writer: nil,
          inbox: nil,
          handlers: %{},
          racing: MapSet.new()
      })

    if peer.role == :server do
      {registry, _effects} = Registry.down(w.registry, pid)
      w = %{w | registry: registry, admission: Admission.settled(w.admission, pid)}

      # Its handshake, if it was still in one, ends with it.
      case Enum.find(w.conns, fn {_cid, c} -> c.server == pid end) do
        {cid, _} -> put_in(w.conns[cid].refused, true)
        nil -> w
      end
    else
      w
    end
  end

  # ---- the network ----

  defp dial(w, pid) do
    cid = w.conn_seq
    lat = w.net.latency

    conn = %{
      client: pid,
      server: nil,
      open: %{client: true, server: true},
      dead: false,
      refused: false,
      shaken_at: w.now + 3 * lat,
      dirs: %{c2s: dir(), s2c: dir()}
    }

    w = %{w | conn_seq: cid + 1, conns: Map.put(w.conns, cid, conn)}
    w = put_in(w.peers[pid].connector, cid)
    ct = w.cfg.connect_timeout

    cond do
      w.net.hole.c2s > w.now or w.net.hole.s2c > w.now ->
        put_in(w.conns[cid].dead, true)
        |> schedule(w.now + ct, {:dial_done, pid, cid, :timeout})

      4 * lat > ct ->
        w
        |> schedule(w.now + lat, {:accept, cid})
        |> schedule(w.now + ct, {:dial_done, pid, cid, :timeout})

      true ->
        w
        |> schedule(w.now + lat, {:accept, cid})
        |> schedule(w.now + 4 * lat, {:dial_done, pid, cid, :ok})
    end
  end

  defp dir, do: %{busy_until: 0, last: 0, flight: %{}, buf: :queue.new()}

  # The listener's acceptor: a server peer for the connection, in its
  # handshake.
  defp accept(w, cid) do
    k = w.servers + 1
    pid = pid(9_000 + k)
    w = %{w | servers: k} |> add_peer(pid, :server, "server#{k}")
    w = put_in(w.conns[cid].server, pid)
    w = %{w | admission: Admission.admitted(w.admission, pid)}
    w = w |> top(pid, :start) |> top(pid, {:watch, {watcher(), :w}, watcher()})
    top(w, pid, {:accepted, cid})
  end

  # What the handshake gives each side: the other's window and largest
  # frame.
  defp done(w, side) do
    other = if side == :client, do: w.cfg.server, else: w.cfg.client

    %{
      revision: 5,
      version: 1,
      their_hello: %{},
      window: {other.max_casts, other.max_cast_bytes},
      max_frame_bytes: other.max_frame_bytes,
      id: @id,
      assigns: %{}
    }
  end

  defp register(w, pid) do
    peer = w.peers[pid]

    cond do
      Admission.overtaken?(w.admission, pid) ->
        w = %{w | admission: Admission.settled(w.admission, pid)}
        schedule(w, w.now + 1, {:registered, pid, {:error, :overtaken}})

      peer.dead ->
        %{w | admission: Admission.settled(w.admission, pid)}

      true ->
        case Registry.register(w.registry, @id, pid, nil, @run) do
          {:ok, registry, effects} ->
            {others, admission} = Admission.overtaken(w.admission, pid, @id)
            w = %{w | registry: registry, admission: Admission.settled(admission, pid)}
            w = Enum.reduce(others, w, &schedule(&2, &2.now + 1, {:event, &1, :overtaken}))

            w =
              Enum.reduce(effects, w, fn
                {:replace, old, _}, w -> schedule(w, w.now + 1, {:event, old, :replaced})
                _, w -> w
              end)

            schedule(w, w.now + 1, {:registered, pid, :ok})

          {:error, :replaced, _} ->
            w = %{w | admission: Admission.settled(w.admission, pid)}
            schedule(w, w.now + 1, {:registered, pid, {:error, :replaced}})
        end
    end
  end

  defp side_of(conn, pid), do: if(conn.client == pid, do: :client, else: :server)
  defp out_dir(:client), do: :c2s
  defp out_dir(:server), do: :s2c
  defp in_dir(:client), do: :s2c
  defp in_dir(:server), do: :c2s
  defp receiver_side(:c2s), do: :server
  defp receiver_side(:s2c), do: :client

  # A frame's bytes, in order behind those before them, at the link's
  # rate; held while its way is blackholed.
  defp transmit(w, pid, cid, bytes), do: transmit(w, pid, cid, bytes, byte_size(bytes))

  # `counted`: what the writer says it wrote, which for a part is the
  # bytes of the message in it.
  defp transmit(w, pid, cid, bytes, counted) do
    conn = w.conns[cid]
    side = side_of(conn, pid)
    dir = out_dir(side)

    if conn.dead or not conn.open[side] do
      w
    else
      d = conn.dirs[dir]
      size = byte_size(bytes)

      took =
        case w.net.rate[dir] do
          :infinity -> 0
          rate -> div(size, rate)
        end

      start = max(w.now, d.busy_until)
      sent = start + took
      lat = w.net.latency
      at = max(max(sent, w.net.hole[dir]) + lat, d.last)
      fid = w.frame_seq
      w = %{w | frame_seq: fid + 1}

      if w.lose[dir] do
        # Lost on the way (no TCP would): what follows comes, this doesn't.
        w = put_in(w.lose[dir], false)
        w = count(w, :frame_lost)
        w = put_in(w.conns[cid].dirs[dir], %{d | busy_until: sent})
        schedule(w, sent, {:written, pid, cid, counted})
      else
        d = %{
          d
          | busy_until: sent,
            last: at,
            flight: Map.put(d.flight, fid, %{bytes: bytes, start: start})
        }

        w = put_in(w.conns[cid].dirs[dir], d)
        w = schedule(w, sent, {:written, pid, cid, counted})
        w = schedule(w, at, {:arrive, cid, dir, fid})
        receiver = if side == :client, do: conn.server, else: conn.client
        progress(w, receiver, cid, dir, fid, at - took, at)
      end
    end
  end

  defp split(body) when byte_size(body) <= 65_536, do: [body]

  defp split(<<part::binary-size(65_536), rest::binary>>), do: [part | split(rest)]

  # A frame that takes a while to come is heard coming, every 20 ms.
  defp progress(w, nil, _cid, _dir, _fid, _from, _to), do: w

  defp progress(w, receiver, cid, dir, fid, from, to) do
    Enum.reduce(Range.new(from + 20, to - 1, 20) |> Enum.take(200), w, fn at, w ->
      schedule(w, at, {:progress, receiver, cid, dir, fid})
    end)
  end

  # One side closes: what comes to it is gone; what it sent goes, then
  # its end (what it had not yet begun to write goes only if it flushed).
  defp close(w, pid, cid) do
    conn = w.conns[cid]
    side = side_of(conn, pid)

    if conn.dead or not conn.open[side] do
      w
    else
      flush = max(w.peers[pid].flush_until, w.now)
      out = out_dir(side)
      d = conn.dirs[out]
      flight = :maps.filter(fn _fid, f -> f.start <= flush end, d.flight)
      fin = max(max(w.now, w.net.hole[out]) + w.net.latency, d.last)
      w = put_in(w.conns[cid].open[side], false)
      w = put_in(w.conns[cid].dirs[out], %{d | flight: flight, last: fin})
      w = put_in(w.conns[cid].dirs[in_dir(side)], dir())
      schedule(w, fin, {:fin, cid, out})
    end
  end

  # A dial given up: the client's end is closed, if the server ever had
  # one.
  defp abandon(w, cid) do
    conn = w.conns[cid]

    if conn.open.client do
      w = put_in(w.conns[cid].open.client, false)

      if conn.dead,
        do: w,
        else: schedule(w, w.now + w.net.latency, {:fin, cid, :c2s})
    else
      w
    end
  end

  # Whoever reads this way of the connection may have something now.
  defp wake(w, conn, dir) do
    case if(dir == :c2s, do: conn.server, else: conn.client) do
      nil -> w
      pid -> schedule(w, w.now, {:try_read, pid})
    end
  end

  defp try_read(w, pid) do
    peer = w.peers[pid]

    with cid when cid != nil <- peer.link,
         true <- peer.reading,
         conn = w.conns[cid],
         dir = in_dir(side_of(conn, pid)),
         {{:value, got}, buf} <- :queue.out(conn.dirs[dir].buf) do
      w = put_in(w.conns[cid].dirs[dir].buf, buf)
      w = put_in(w.peers[pid].reading, false)

      case got do
        {:frame, bytes} -> step(w, pid, {:data, bytes, w.now})
        :fin -> step(w, pid, {:link_down, :closed})
      end
    else
      _ -> w
    end
  end

  # ---- handlers and the inbox ----

  defp start_handler(w, pid, handler, ref, message) do
    peer = w.peers[pid]
    w = update_in(w.peers[pid].handlers, &Map.put(&1, handler, :hang))
    live = map_size(w.peers[pid].handlers)

    w =
      if live > peer.cfg.max_calls,
        do:
          problem(
            w,
            "#{label(w, pid)} runs #{live} handlers at once, past max_calls #{peer.cfg.max_calls} (L2)"
          ),
        else: w

    {n, how, ms, pad} =
      case message do
        {_ask, n, how, ms, pad} -> {n, how, ms, pad}
        {:odd, n} -> {n, :odd, 0, <<>>}
      end

    w = if how == :odd, do: w, else: %{w | rows: [{{:ran, n}, pid} | w.rows]}

    answer =
      case how do
        :answer ->
          {:answer, handler, {:reply, ref, Tether.Codec.encode({:echo, n})}, nil}

        # A slow one says its message back, so a big reply goes in parts.
        :slow ->
          {:answer, handler, {:reply, ref, Tether.Codec.encode({:echo, n, pad})}, nil}

        :raise ->
          {:answer, handler, {:fail, ref, :raised},
           {:call, :ask, :raised, {:error, %RuntimeError{message: "sim"}, []}}}

        :bad ->
          {:answer, handler, {:fail, ref, :bad_reply}, {:call, :ask, :bad_reply, :not_plain}}

        :odd ->
          {:answer, handler, {:fail, ref, :not_understood}, {:call, :odd, :not_understood, nil}}

        # Killed by a linked process: it ends, having said nothing.
        :die ->
          {:handler_down, handler}

        :hang ->
          nil
      end

    case answer do
      nil ->
        w

      answer ->
        due = w.now + if(how in [:slow, :die], do: ms, else: 0)
        w = put_in(w.peers[pid].handlers[handler], due)
        schedule(w, due, {:answer, pid, handler, answer})
    end
  end

  # The inbox takes one cast at a time, in the order it was given them.
  defp pump(w, pid) do
    case w.peers[pid].inbox do
      %{busy: nil, queue: [next | rest], gen: gen} = inbox ->
        {busy, ms, complaint, w} =
          case next do
            {:skip, seq} ->
              {{seq, nil}, 0, nil, w}

            {:cast, seq, bytes} ->
              {:ok, _name, message} = Tether.Codec.payload(bytes)
              taken(w, pid, seq, message)
          end

        w = put_in(w.peers[pid].inbox, %{inbox | busy: busy, queue: rest})
        schedule(w, w.now + ms, {:inbox_done, pid, gen, elem(busy, 0), complaint})

      _ ->
        w
    end
  end

  # What the inbox does with a cast: how long it takes, and what it says.
  defp taken(w, pid, seq, message) do
    case message do
      {:odd, _n} ->
        {{seq, :odd}, 0, {:cast, :odd, :not_understood, nil}, w}

      {name, n, ms, _pad} ->
        w = %{
          w
          | rows: [{{:handled, n}, pid, w.order} | w.rows],
            order: w.order + 1,
            handled: MapSet.put(w.handled, n)
        }

        {{seq, name}, ms, nil, w}
    end
  end

  # ---- the callers ----

  defp work(w) do
    if w.now >= w.cfg.length do
      w
    else
      {kind, w} =
        weighted(w, [
          {9, :call},
          {9, :cast},
          {2, :sync},
          {1, :invalid},
          {1, :caller_dies},
          {1, :kick}
        ])

      w = ask(w, kind)
      {gap, w} = between(w, 1, 2 * w.cfg.work_gap)
      schedule(w, w.now + gap, :work)
    end
  end

  defp ask(w, kind) when kind in [:call, :cast, :sync, :invalid, :kick] do
    {dir, w} = pick(w, [:c2s, :s2c])

    case target(w, dir) do
      nil -> w
      pid -> ask(w, kind, dir, pid)
    end
  end

  defp ask(w, :caller_dies) do
    waiting =
      Enum.sort(for {n, %{result: :pending, killed?: false}} <- w.ledger.calls, do: n)

    case waiting do
      [] ->
        w

      ns ->
        {n, w} = pick(w, ns)
        caller = {:caller, n}
        w = %{w | dead_callers: MapSet.put(w.dead_callers, caller)}
        w = put_in(w.ledger.calls[n].killed?, true)
        w = count(w, :caller_died)

        Enum.reduce(w.peers, w, fn {pid, peer}, w ->
          Enum.reduce(peer.monitors, w, fn
            {tag, ^caller}, w -> schedule(w, w.now + 1, {:down, pid, tag, caller})
            _, w -> w
          end)
        end)
    end
  end

  defp ask(w, :call, dir, pid) do
    {how, w} =
      weighted(w, [
        {5, :answer},
        {3, :slow},
        {1, :raise},
        {1, :bad},
        {1, :hang},
        {1, :die},
        {1, :odd}
      ])

    {ms, w} = between(w, 0, 2 * w.cfg.client.call_timeout)
    {timeout, w} = pick(w, [0, 50, 300, 300, 1_500, 1_500, :infinity])
    {pad, w} = pad(w)
    {n, w} = number(w)
    tag = if dir == :c2s, do: :ask, else: :ask_back

    message = if how == :odd, do: {:odd, n}, else: {tag, n, how, ms, pad}
    call(w, n, pid, dir, message, ledger_how(how), timeout)
  end

  defp ask(w, :invalid, dir, pid) do
    {n, w} = number(w)
    call(w, n, pid, dir, {:ask, n, :answer, 0, watcher()}, :answer, 300)
  end

  defp ask(w, :cast, dir, pid) do
    {ms, w} = pick(w, [0, 0, 0, 2, 20, 100, 400])
    {pad, w} = pad(w)
    {odd, w} = chance(w, 0.07)
    {n, w} = number(w)
    tag = if dir == :c2s, do: :note, else: :tell
    message = if odd, do: {:odd, n}, else: {tag, n, ms, pad}
    from = {{:caller, n}, {:cast, n}}
    info = %{dir: dir, sender: pid, result: :pending, understood?: not odd, at: w.now}
    w = %{w | casts: Map.put(w.casts, n, info)}
    w = %{w | froms: Map.put(w.froms, from, {:cast, n})}
    w = request(w, pid, from, {:cast, message, w.now + 5_000})
    schedule(w, w.now + 6_000, {:caller_timeout, :cast, n})
  end

  defp ask(w, :sync, _dir, pid) do
    {timeout, w} = pick(w, [100, 1_000])
    {n, w} = number(w)
    from = {{:caller, n}, {:sync, n}}
    w = %{w | syncs: Map.put(w.syncs, n, %{sender: pid, result: :pending})}
    w = %{w | froms: Map.put(w.froms, from, {:sync, n})}
    w = schedule(w, w.now + 1, {:request, pid, from, {:sync, w.now + timeout}})
    schedule(w, w.now + timeout + 1_000, {:caller_timeout, :sync, n})
  end

  defp ask(w, :kick, _dir, pid) do
    {n, w} = number(w)
    from = {{:caller, n}, :kick}
    w = %{w | froms: Map.put(w.froms, from, :kick)}
    schedule(w, w.now + 1, {:request, pid, from, :kick})
  end

  defp call(w, n, pid, dir, message, how, timeout) do
    from = {{:caller, n}, {:call, n}}
    by = if timeout == :infinity, do: :infinity, else: w.now + timeout

    ledger =
      Ledger.call(w.ledger, n, %{
        message: shrink(message),
        how: how,
        timeout: timeout,
        dir: dir,
        peer: pid,
        killed?: false,
        at: w.now
      })

    w = %{w | ledger: ledger, froms: Map.put(w.froms, from, {:call, n})}
    w = request(w, pid, from, {:call, message, by})

    # Tether.call/3 waits a second past the timeout, then says :timeout.
    if timeout == :infinity,
      do: w,
      else: schedule(w, w.now + timeout + 1_000, {:caller_timeout, :call, n})
  end

  # A call or a cast as Tether.call/3 and cast/3 make it: checked and
  # encoded in the caller, and handed to the peer as bytes. One that is
  # not plain data is answered there, and never reaches the peer.
  defp request(w, pid, from, {kind, message, by}) do
    case Tether.Codec.say(message) do
      {:ok, bytes} -> schedule(w, w.now + 1, {:request, pid, from, {kind, bytes, by}})
      {:error, reason} -> reply(w, from, {:error, {:invalid, reason}})
    end
  end

  # A die is a handler that ends without answering: :raised, to the
  # ledger, as one that raises.
  defp ledger_how(:die), do: :raise
  defp ledger_how(:odd), do: :not_understood
  defp ledger_how(how), do: how

  defp pad(w) do
    {size, w} = pick(w, [0, 0, 0, 0, 0, 0, 300, 3_000, 60_000, 300_000])
    {<<0::size(size)-unit(8)>>, w}
  end

  defp number(w), do: {w.n + 1, %{w | n: w.n + 1}}

  # The client, or the server peer holding its id.
  defp target(_w, :c2s), do: pid(9_000)
  defp target(w, :s2c), do: Registry.whereis(w.registry, @id)

  defp reply(w, {_caller, :w}, :ok), do: w

  defp reply(w, from, answer) do
    w =
      if MapSet.member?(w.replied, from),
        do: problem(w, "#{inspect(from)} was answered twice, the second time #{inspect(answer)}"),
        else: %{w | replied: MapSet.put(w.replied, from)}

    case Map.get(w.froms, from) do
      nil ->
        problem(w, "an answer to #{inspect(from)}, who never asked: #{inspect(answer)}")

      {:call, n} ->
        c = w.ledger.calls[n]
        w = count(w, {:call, outcome(answer)})

        # Answered after its caller gave up or died: no one hears it.
        if c.killed? or c.result != :pending,
          do: w,
          else: %{w | ledger: Ledger.answered(w.ledger, n, answer, w.now - c.at)}

      {:cast, n} ->
        w = count(w, {:cast, outcome(answer)})

        case w.casts[n] do
          %{result: :pending} -> put_in(w.casts[n].result, answer)
          _ -> w
        end

      {:sync, n} ->
        w = count(w, {:sync, outcome(answer)})
        synced(w, n, answer)

      :kick ->
        w
    end
  end

  defp synced(w, n, answer) do
    case w.syncs[n] do
      %{result: :pending, sender: sender} ->
        w = put_in(w.syncs[n].result, answer)

        if answer == :ok do
          # The last cast to it said :ok, asked before this sync.
          upto =
            w.casts
            |> Enum.filter(fn {m, c} -> m < n and c.sender == sender and c.result == :ok end)
            |> Enum.map(&elem(&1, 0))
            |> Enum.max(fn -> 0 end)

          %{w | events: [{:whole_synced, sender, upto, w.handled} | w.events]}
        else
          w
        end

      _ ->
        w
    end
  end

  defp caller_timeout(w, :call, n) do
    case w.ledger.calls[n] do
      %{result: :pending, killed?: false} = c ->
        w = count(w, {:call, :caller_gave_up})
        w = %{w | ledger: Ledger.answered(w.ledger, n, {:error, :timeout}, w.now - c.at)}
        put_in(w.ledger.calls[n][:gave_up], true)

      _ ->
        w
    end
  end

  defp caller_timeout(w, :cast, n) do
    case w.casts[n] do
      %{result: :pending} ->
        w |> count({:cast, :caller_gave_up}) |> put_in([:casts, n, :result], {:error, :timeout})

      _ ->
        w
    end
  end

  defp caller_timeout(w, :sync, n) do
    case w.syncs[n] do
      %{result: :pending} -> put_in(w.syncs[n].result, {:error, :timeout})
      _ -> w
    end
  end

  defp outcome({:ok, _}), do: :ok
  defp outcome(:ok), do: :ok
  defp outcome({:error, {:invalid, _}}), do: :invalid
  defp outcome({:error, reason}), do: reason

  # ---- the faults ----

  defp fault(w) do
    if w.now >= w.cfg.length do
      w
    else
      {kind, w} =
        weighted(w, [
          {2, :latency},
          {2, :rate},
          {2, :one_way},
          {1, :partition},
          {1, :reset},
          {2, :pause},
          {if(w.cfg.lossy, do: 1, else: 0), :lose},
          {1, :stop_server}
        ])

      w = w |> count({:fault, kind}) |> apply_fault(kind)
      {gap, w} = between(w, 1, 2 * w.cfg.fault_gap)
      schedule(w, w.now + gap, :fault)
    end
  end

  defp apply_fault(w, :latency) do
    {lat, w} = pick(w, [1, 5, 20, 60, 250])
    w |> note({:latency, lat}) |> put_in([:net, :latency], lat)
  end

  defp apply_fault(w, :rate) do
    {dir, w} = pick(w, [:c2s, :s2c])
    {rate, w} = pick(w, [:infinity, :infinity, 5, 50, 1_000])
    w |> note({:rate, dir, rate}) |> put_in([:net, :rate, dir], rate)
  end

  defp apply_fault(w, :one_way) do
    {dir, w} = pick(w, [:c2s, :s2c])
    {ms, w} = hole_length(w)

    w
    |> note({:blackhole, dir, ms})
    |> put_in([:net, :hole, dir], max(w.net.hole[dir], w.now + ms))
  end

  defp apply_fault(w, :partition) do
    {ms, w} = hole_length(w)
    w = note(w, {:partition, ms})
    w = put_in(w.net.hole.c2s, max(w.net.hole.c2s, w.now + ms))
    put_in(w.net.hole.s2c, max(w.net.hole.s2c, w.now + ms))
  end

  # The connection the client is on ends at once, both ends told.
  defp apply_fault(w, :reset) do
    case w.peers[pid(9_000)].link do
      nil ->
        w

      cid ->
        w = note(w, {:reset, cid})
        conn = w.conns[cid]
        w = put_in(w.conns[cid].dead, true)

        w =
          Enum.reduce([:c2s, :s2c], w, fn dir, w ->
            if conn.open[receiver_side(dir)] do
              w = put_in(w.conns[cid].dirs[dir], %{dir() | buf: :queue.from_list([:fin])})
              schedule(w, w.now + w.net.latency, {:try_read, reader(conn, dir)})
            else
              put_in(w.conns[cid].dirs[dir], dir())
            end
          end)

        w
    end
  end

  defp apply_fault(w, :pause) do
    {who, w} = pick(w, [:client, :server])
    {ms, w} = pick(w, [5, w.cfg.client.heartbeat, w.cfg.client.dead_after + 50])
    pid = if who == :client, do: pid(9_000), else: Registry.whereis(w.registry, @id)

    if pid do
      w = note(w, {:pause, label(w, pid), ms})
      w = update_in(w.peers[pid].paused_until, &max(&1, w.now + ms))
      schedule(w, w.now + ms, {:unpause, pid})
    else
      w
    end
  end

  defp apply_fault(w, :lose) do
    {dir, w} = pick(w, [:c2s, :s2c])
    w |> note({:lose_next_frame, dir}) |> put_in([:lose, dir], true)
  end

  defp apply_fault(w, :stop_server) do
    case Registry.whereis(w.registry, @id) do
      nil -> w
      pid -> w |> note({:stop, label(w, pid)}) |> schedule(w.now, {:event, pid, :stop})
    end
  end

  defp hole_length(w),
    do: pick(w, [30, div(w.cfg.client.dead_after, 2), 3 * w.cfg.client.dead_after])

  defp reader(conn, :c2s), do: conn.server
  defp reader(conn, :s2c), do: conn.client

  # The faults are over: the network is well again.
  defp heal(w) do
    w = note(w, :heal)
    w = put_in(w.net, %{w.net | latency: w.cfg.latency, rate: %{c2s: :infinity, s2c: :infinity}})
    w = put_in(w.net.hole, %{c2s: min(w.net.hole.c2s, w.now), s2c: min(w.net.hole.s2c, w.now)})
    w = %{w | lose: %{c2s: false, s2c: false}}
    schedule(w, w.now + 10, :probe)
  end

  # After the faults: the client comes back up, and a call on it is
  # answered.
  defp probe(w) do
    client = w.peers[pid(9_000)]
    result = if w.probe, do: w.ledger.calls[w.probe].result

    cond do
      match?({:ok, {:echo, _}}, result) ->
        schedule(%{w | settled: true}, w.now, :shutdown)

      w.now > w.cfg.length + w.cfg.settle ->
        w
        |> problem(
          "#{w.cfg.settle} ms after the faults stopped, the client is #{inspect(w.impl.phase(client.core))} " <>
            "and the last call on it said #{inspect(result)}"
        )
        |> schedule(w.now, :shutdown)

      result == :pending ->
        schedule(w, w.now + 20, :probe)

      client.core.status == :up ->
        {n, w} = number(w)
        w = call(w, n, pid(9_000), :c2s, {:ask, n, :answer, 0, ""}, :answer, 2_000)
        schedule(%{w | probe: n}, w.now + 20, :probe)

      true ->
        schedule(w, w.now + 20, :probe)
    end
  end

  defp shutdown(w) do
    w = note(w, :shutdown)

    Enum.reduce(Enum.sort(w.peers), w, fn
      {pid, %{dead: false}}, w -> schedule(w, w.now, {:event, pid, :stop})
      _, w -> w
    end)
  end

  # ---- what is checked ----

  # After every step: the windows and limits a core keeps to.
  defp check(w, pid) do
    peer = w.peers[pid]
    core = peer.core
    other = if peer.role == :client, do: w.cfg.server, else: w.cfg.client

    w =
      case core.sending do
        %{next: next, acked: acked, window: window, bytes: bytes, used: used} ->
          cond do
            window > min(other.max_casts, peer.cfg.max_casts) or
                bytes > min(other.max_cast_bytes, peer.cfg.max_cast_bytes) ->
              problem(
                w,
                "#{label(w, pid)} keeps a cast window of #{window} casts, #{bytes} bytes: more than both sides said"
              )

            next - acked > window ->
              problem(
                w,
                "#{label(w, pid)} has #{next - acked} casts unacknowledged, past its window of #{window} (L5)"
              )

            used > bytes ->
              problem(
                w,
                "#{label(w, pid)} has #{used} cast bytes unacknowledged, past its window of #{bytes} (L5)"
              )

            true ->
              w
          end

        _ ->
          w
      end

    if Running.size(core.running) > peer.cfg.max_calls,
      do:
        problem(
          w,
          "#{label(w, pid)} holds #{Running.size(core.running)} calls running, past max_calls (L2)"
        ),
      else: w
  end

  defp finish(w) do
    events = Enum.reverse(w.events)

    casts =
      w.casts
      |> Enum.sort(:desc)
      |> Enum.map(fn {n, c} -> Map.put(c, :n, n) end)

    ledger = %{w.ledger | casts: casts}

    pending_casts = for {n, %{result: :pending}} <- Enum.sort(w.casts), do: n
    pending_syncs = for {n, %{result: :pending}} <- Enum.sort(w.syncs), do: n
    alive = for {pid, %{dead: false}} <- Enum.sort(w.peers), do: label(w, pid)

    w
    |> then(fn w ->
      Enum.reduce(Ledger.violations(ledger, events, w.rows), w, &problem(&2, &1))
    end)
    |> problem_if(pending_casts != [], "casts never answered: #{inspect(pending_casts)}")
    |> problem_if(pending_syncs != [], "syncs never answered: #{inspect(pending_syncs)}")
    |> problem_if(
      alive != [],
      "peers still running after they were all stopped: #{inspect(alive)}"
    )
    |> problem_if(not w.settled and w.problems == [], "the run ended before the client settled")
    |> count(:runs)
    |> count(:steps, w.steps)
    |> count(:connections, w.conn_seq)
  end

  defp problem(w, text) do
    if length(w.problems) >= 50,
      do: w,
      else: %{w | problems: ["at #{w.now} ms: #{text}" | w.problems]}
  end

  defp problem_if(w, true, text), do: problem(w, text)
  defp problem_if(w, false, _text), do: w

  defp count(w, key, by \\ 1), do: %{w | stats: Map.update(w.stats, key, by, &(&1 + by))}

  defp note(w, what), do: %{w | trace: [{w.now, :net, what, []} | w.trace]}

  defp label(w, pid), do: Map.get(w.labels, pid, inspect(pid))

  defp reason_kind({kind, _}) when is_atom(kind), do: kind
  defp reason_kind(reason) when is_atom(reason), do: reason
  defp reason_kind(_), do: :other

  # ---- the dice ----

  defp between(w, low, high) do
    {x, rand} = :rand.uniform_s(high - low + 1, w.rand)
    {low + x - 1, %{w | rand: rand}}
  end

  defp pick(w, list) do
    {i, w} = between(w, 0, length(list) - 1)
    {Enum.at(list, i), w}
  end

  defp chance(w, p) do
    {x, rand} = :rand.uniform_s(w.rand)
    {x < p, %{w | rand: rand}}
  end

  defp weighted(w, choices) do
    total = choices |> Enum.map(&elem(&1, 0)) |> Enum.sum()
    {x, w} = between(w, 1, total)

    {:found, choice} =
      Enum.reduce_while(choices, x, fn {weight, choice}, left ->
        if left <= weight, do: {:halt, {:found, choice}}, else: {:cont, left - weight}
      end)

    {choice, w}
  end

  # ---- the trace, as it is read ----

  defp line({at, :net, what, _}), do: "#{pad_ms(at)}  network   #{inspect(what)}"

  defp line({at, pid, event, effects}) do
    "#{pad_ms(at)}  #{String.pad_trailing(pid, 9)} #{show(event)}\n#{String.duplicate(" ", 24)}=> #{show(effects)}"
  end

  defp pad_ms(at), do: String.pad_leading(Integer.to_string(at), 8)
  defp show(term), do: inspect(shrink(term), limit: 12, printable_limit: 40, width: 200)

  defp shrink({:send, envelope, bytes}), do: {:send, shrink(envelope), byte_size(bytes)}

  defp shrink({:send_parts, envelope, bytes, body}),
    do: {:send_parts, shrink(envelope), byte_size(bytes) + byte_size(body)}

  defp shrink({:data, bytes, now}), do: {:data, decoded(bytes), now}
  defp shrink(bin) when is_binary(bin) and byte_size(bin) > 40, do: {:bytes, byte_size(bin)}

  defp shrink(tuple) when is_tuple(tuple),
    do: tuple |> Tuple.to_list() |> Enum.map(&shrink/1) |> List.to_tuple()

  defp shrink(list) when is_list(list), do: Enum.map(list, &shrink/1)
  defp shrink(other), do: other

  defp decoded(bytes) do
    case Tether.Codec.decode(bytes) do
      {:ok, envelope} -> shrink(envelope)
      _ -> {:bytes, byte_size(bytes)}
    end
  end
end
