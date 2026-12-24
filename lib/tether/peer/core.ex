defmodule Tether.Peer.Core do
  @moduledoc false
  # What one end of one connection decides, as data: `handle/2` takes what
  # happened (an event) and gives back what the connection is now and what
  # is to be done about it (effects, in order). No process, no clock, no
  # socket, no log: `Tether.Peer` turns each message into an event, and
  # does what the effects say.
  #
  # Time comes in with the events that need it (`now`, in milliseconds).
  # Processes, monitors and timers are never held here: each is named by a
  # tag this module makes up (`{:call_timeout, 7}`, `{:watcher, pid}`, a
  # handler's number), and the peer keeps which real one each tag stands
  # for. The dice for the wait before a redial are a seed handed in at the
  # start (`:rand.uniform_s/1`).
  #
  # It decides by the rules that were already data: `Tether.Calls` (the
  # calls this side waits on), `Tether.Running` (the calls it answers),
  # `Tether.Casts` (casts, each way), `Tether.Outbox` (what the writer
  # holds) and `Tether.Backoff`. It never decodes a message or a reply,
  # nor checks or encodes one: those are done where the message is (the
  # caller, the handler's process, the inbox), and this frames bytes and
  # holds them to every limit.
  #
  # ## Events
  #
  # How a connection comes and goes:
  #
  #   * `:start`: the peer has started.
  #   * `:connect`: the wait before a redial is over.
  #   * `{:connected, done}`: the client's dial and handshake are done.
  #   * `{:not_connected, reason}`: they failed (also a connector that ended
  #     without saying).
  #   * `{:accepted, link}`: a server peer was given its socket.
  #   * `{:handshaken, result}`: the server's handshake ended, with
  #     `{:ok, done}`, `{:refused, reason}` or `{:error, reason}`.
  #   * `:handshaker_down`, `:handshake_timeout`.
  #   * `{:armed, now}`: the link is ready to read. A client is up, and
  #     says `:here` before anything else. A server is not: it is arriving,
  #     and waits for that `:here`.
  #   * `{:registered, result, now}`: the listener's answer to `:register`,
  #     asked when an arriving server read `:here`: `:ok` (it is up, and
  #     whoever held its id before is replaced), `{:error, :replaced}` (a
  #     run the listener has replaced), `{:error, :overtaken}` (another
  #     connection under its id said `:here` first) or `{:error, :closing}`.
  #   * `:overtaken`: the same, said by the listener before this one's
  #     `:here` came.
  #   * `{:link_down, reason}`: the link closed or failed.
  #   * `{:send_failed, reason}`, `:outbox_over`, `{:written, bytes, now}`,
  #     `{:writer_exit, reason}`: from and about the writer.
  #   * `:mark`: the writer has written bulk, and wants to know when it
  #     has arrived: a ping goes after it (`Tether.Pace`), and the writer
  #     is told so first (`:marked`).
  #   * `:replaced`, `{:replaced_proof, frame}`, `{:replaced_verified,
  #     boolean}`: another connection took this one's identity (the proof
  #     is made and checked by the peer: it needs the secret).
  #   * `:stop`, `{:supervisor_down, reason}`, `{:terminate, reason}`,
  #     `:drained`: the peer ending.
  #
  # What is asked of it, and what arrives:
  #
  #   * `{:watch, from, pid}`: `Tether.watch/1`, for the process
  #     (`Tether.Watch`) that watches on a caller's behalf.
  #   * `{:request, from, request, now}`: a call, a cast or a sync
  #     (`{:call, bytes, by}`, `{:cast, bytes, by}`, `{:sync, by}`). A
  #     message comes as its bytes, checked and encoded by its caller
  #     (`Tether.Codec.say/1`); the connection frames them.
  #   * `{:data, bytes, now}`: a frame, as it came.
  #   * `{:progress, now}`: bytes of a frame not yet whole came: the link
  #     is moving, though no frame has ended on it.
  #   * `{:heartbeat, now}`, `{:call_timeout, ref}`, `{:sync_timeout, id}`,
  #     `{:handler_timeout, handler}`, `{:cast_timeout, clock, name}`:
  #     timers.
  #   * `{:answer, handler, frame, complaint}`, `{:handler_down, handler}`:
  #     a handler of the other side's call ended.
  #   * `{:over_budget, {:call, handler}}`, `{:over_budget, :cast}`: a
  #     listener's peer could not hold a call's or a cast's bytes, all its
  #     listener's peers holding `max_listener_bytes:` already
  #     (`Tether.Listener.Budget`), so it started no handler, or handed
  #     the inbox nothing.
  #   * `{:handled, seq, complaint}`, `{:inbox_exit, reason}`: the inbox.
  #   * `{:refused, :reply, reason}`: a caller could not decode its reply.
  #   * `{:gone, tag}`: a process monitored under `tag` is gone.
  #   * A stream's (revision 6, `Tether.Streams`): requests
  #     `{:stream_open, bytes, by}`, `{:stream_send, id, conn, bytes, by}`,
  #     `{:stream_recv, id, conn, by}`, `{:stream_close, id, conn}`,
  #     `{:stream_reset, id, conn, reason}` and `{:stream_owner, id, conn,
  #     pid}`; from revision 7 `{:stream_keep, bytes, key, hello, by}` and
  #     `{:stream_resume, bytes, key, hello, by}` (`Tether.Resume`); and `{:stream_timeout, conn, what, id}`,
  #     `{:stream_owner_down, conn, id, reason}`, `{:stream_decided, conn,
  #     id, {:accept, pid} | {:refuse, bytes}}`, `{:stream_handler_down,
  #     conn, id}`, `{:stream_over_budget, conn, id}`.
  #
  # ## Effects
  #
  # `{:send, envelope, bytes}`, `{:send_parts, envelope, bytes, message}`
  # (the frame that says a message is coming in parts, and the message,
  # for the writer to send in parts after it), `:outbox_over`, `{:landed, heard}`
  # (the oldest `:mark` not yet answered is, `heard` bytes having come
  # since its ping), `:marked` (what is sent next is that ping),
  # `{:reply, from, answer}`,
  # `{:start_timer, tag, ms}`, `{:cancel_timer, tag}`,
  # `{:monitor, tag, pid}`, `{:demonitor, tag}`,
  # `{:start_handler, handler, ref, name, bytes}`,
  # `{:kill_handler, handler}`, `{:inbox, {:cast, seq, bytes} | {:skip,
  # seq}}` (a message as the bytes it came as, decoded and checked by the
  # process it is handed to), `{:tell, pids, what}`, `:dial`, `{:handshake, link}`, `:arm`,
  # `:open` (start the inbox and the writer), `:close`, `:kill_inbox`,
  # `:kill_writer`, `{:read_next, big?}`, `{:verify_replaced, mac}`,
  # `:prove_replaced`, `:register` (ask the listener for this connection's
  # id; answered `{:registered, result, now}`), `:open_writer` (the writer
  # alone), `:kill_connector`, `{:log, level, text}`,
  # `{:telemetry, event, meta, args}`, `:stop_soon`, `{:stop, reason}`,
  # `{:drain, ms}`, `{:flush, ms}`. A stream's: `{:send_stream, id, data,
  # size}` (bytes for the writer to send in the stream's turn),
  # `{:start_stream_handler, conn, id, open, window}`,
  # `{:keep_stream, conn, id, open, window, key, hello}`,
  # `{:resume_stream, conn, id, window, key, hello}`, `{:streams_up, conn}`,
  # `{:kill_stream_handler, conn, id}`, `{:stream_gone, conn, id}`,
  # `{:stream_tell, pid, conn, id, {:closed, why}}`.
  #
  # ## Where it is
  #
  # `phase/1` names it: `:connecting`, `:backing_off` (a client waiting to
  # dial again), `:waiting` (a server, for its socket), `:handshaking`,
  # `:arriving` (a server whose handshake is done, until its client says
  # `:here`: not registered, not up, and nothing of the client's run),
  # `:up`, `:lingering` (a server replaced, until its client has read so),
  # `:replaced` (a client told so: it waits, then dials again as the same
  # run, which the listener turns away while its id is held), `:stopping`,
  # `:draining` (stopping in order, its handlers given their grace), and
  # `:stopped`. `status` is what watchers and `info` are told of that:
  # `:up`, `:down` or `:replaced`.

  alias Tether.{Backoff, Calls, Casts, Codec, Outbox, Running, Streams}

  # A message (a call's, a cast's or a reply) longer than this goes in
  # parts: its frame says how long it is, and its bytes follow in frames
  # of their own, `{:part, bytes}`, that small frames go between.
  @part 65_536
  # How many messages each side may have said are coming in parts and
  # not yet sent whole: a receiver keeps a few words for each.
  @most_in_parts 64
  # The revision of the wire that has streams (`Tether.Stream`), and the
  # most bytes of a stream in one frame: the size of a part.
  @streams 6
  @stream_frame 65_536
  # The revision that has streams which outlive their connection
  # (`Tether.Resume`), and the bytes of one's key and of the hello that
  # each side says as it is carried on.
  @kept_streams 7
  @key 16
  @resume_hello 24
  # The most bytes a reason (a refusal's, a reset's) may be.
  @max_reason 1_024
  # The most of what a stream was opened with, as bytes, that is kept
  # while it is open, for `Tether.streams/1`: at most `max_streams` of
  # them on a connection. A bigger one is known by its name alone.
  @kept_open 1_024

  @doc "How long a message may be and still go in one frame."
  @spec part() :: pos_integer()
  def part, do: @part

  @doc "How many messages may be coming in parts at once, each way."
  @spec most_in_parts() :: pos_integer()
  def most_in_parts, do: @most_in_parts

  @type tag :: term()
  @type handler :: non_neg_integer()
  @type event :: term()
  @type effect :: term()

  @typedoc """
  What `new/1` takes: who this end is, its limits and its times. A config
  that doesn't say `max_streams` or `stream_window` (a model's, a
  trace's) has 32 streams of 1 MB.
  """
  @type config :: %{
          optional(:secret) => boolean(),
          optional(:max_streams) => pos_integer(),
          optional(:stream_window) => pos_integer(),
          role: :client | :server,
          name: term(),
          handler: module() | nil,
          assigns: term(),
          now: integer(),
          rand: :rand.state(),
          max_waiting: pos_integer(),
          max_calls: pos_integer(),
          max_call_bytes: pos_integer(),
          max_casts: pos_integer(),
          max_cast_bytes: pos_integer(),
          max_send_queue: pos_integer(),
          call_timeout: pos_integer(),
          cast_timeout: pos_integer(),
          heartbeat: pos_integer(),
          dead_after: pos_integer(),
          backoff: {pos_integer(), pos_integer()},
          shutdown_grace: non_neg_integer(),
          handshake_timeout: pos_integer(),
          linger: pos_integer(),
          flush: pos_integer(),
          big_frame: pos_integer(),
          max_frame: pos_integer()
        }

  @type t :: map()

  @doc "A connection that has not started. See `t:config/0`."
  @spec new(config()) :: t()
  def new(config) do
    %{
      role: config.role,
      name: config.name,
      # Whether this side proves a secret in the handshake: what a
      # refusal says to check depends on it.
      # A config that doesn't say (a model's, a trace's) has one.
      secret: Map.get(config, :secret, true),
      handler: config.handler,
      # This connection's streams (Tether.Streams): new on each.
      streams:
        Streams.new(
          config.role,
          Map.get(config, :max_streams, 32),
          Map.get(config, :stream_window, 1_048_576)
        ),
      limits:
        Map.take(config, [
          :max_waiting,
          :max_call_bytes,
          :max_casts,
          :max_cast_bytes,
          :max_send_queue,
          :call_timeout,
          :cast_timeout,
          :heartbeat,
          :dead_after,
          :backoff,
          :shutdown_grace,
          :handshake_timeout,
          :linger,
          :flush,
          :big_frame,
          :max_frame
        ]),
      status: :down,
      # A client's dial is under way; a server waits for its handshake
      # (until `deadline`), and it is running.
      dialing: false,
      deadline: false,
      handshaking: false,
      # A server whose handshake is done, and whose client has not said
      # `:here` yet: it holds no id, and has evicted no one.
      arriving: false,
      # There is a link (a socket this peer owns), and a writer on it.
      link: false,
      writer: false,
      # Replaced, and waiting for the client to close.
      lingering: false,
      # Asked of the peer, and not yet answered: :prove, :verify or
      # :register.
      awaiting: nil,
      draining: nil,
      stopped: false,
      # Which connection this is, counted from 1.
      conn: 0,
      # The version of the protocol both sides speak on this connection,
      # as the handshake chose it; nil while there is none.
      version: nil,
      # The revision of the wire both sides speak on this connection, as
      # the handshake chose it; nil while there is none. Kept so that a
      # later revision can be spoken beside this one, frame by frame.
      revision: nil,
      their_hello: nil,
      # The largest frame the other side said it reads (`max_frame_bytes:`
      # there), in the handshake: nothing bigger is sent.
      their_frame: nil,
      # A dial refused for a reason no redial will change (no revision or
      # version in common, another protocol, a hello the other side can't
      # read): which one was last said as a warning. Each is said once
      # while it stays so, and again after the connection has been up.
      warned: nil,
      id: nil,
      assigns: config.assigns,
      # Messages refused on this connection, and handlers of this side's
      # that failed on it: only the first of each is logged.
      refusals: 0,
      failures: 0,
      # The calls this side waits on: who asked each is the tag its caller
      # is monitored under, and what is kept is {from, name, timed?,
      # started}.
      calls: Calls.new(config.max_waiting),
      # The other side's calls this side is answering, by handler number:
      # what is kept is {message name, whether its caller is told when the
      # deadline passes}.
      running: Running.new(config.max_calls),
      # The bytes, as their frames came, of the calls in `running`.
      running_bytes: 0,
      next_handler: 0,
      # The cast being handled, while one is: {seq, clock}, the clock
      # being the number its time limit runs under.
      cast_clock: nil,
      next_clock: 0,
      watchers: %{},
      outbox: nil,
      sending: nil,
      receiving: nil,
      # Messages the other side has said are coming in parts and that are
      # not yet whole, oldest first: only the oldest takes the parts that
      # come. Each is `{what, bytes still to come, parts so far}`.
      parts: :queue.new(),
      # The other side's casts not yet handed to the inbox, in order: each
      # waits for a cast before it that is still coming in parts. And the
      # last one handed.
      due: :queue.new(),
      handed: 0,
      # The other side's calls that hold a slot (`running`) and whose
      # message is still coming in parts: no handler runs them yet.
      bodiless: %{},
      # Callers waiting in sync/2, by number: {from, seq, timed?}.
      syncs: %{},
      next_sync: 0,
      last_heard: config.now,
      up_at: nil,
      attempt: 0,
      # What `info/2` says of the life of this peer: why its last
      # connection ended and its last dial failed, the bytes of frames
      # read and handed to the writer on this connection, when the last
      # ping went (until its pong) and how long the last one took, how
      # many pings have gone with no pong yet, and when the last pong came.
      last_down: nil,
      dial_error: nil,
      bytes_in: 0,
      bytes_out: 0,
      pinged_at: nil,
      rtt: nil,
      unanswered: 0,
      answered_at: nil,
      # What each ping not yet answered was for, oldest first: a :beat, or
      # a :mark of the writer's, with the bytes that had come by then.
      pings: :queue.new(),
      rand: config.rand,
      out: []
    }
  end

  @doc """
  Where the connection is in its life. See "Where it is" in the
  moduledoc.
  """
  @spec phase(t()) ::
          :connecting
          | :backing_off
          | :waiting
          | :handshaking
          | :arriving
          | :up
          | :lingering
          | :replaced
          | :stopping
          | :draining
          | :stopped
  def phase(core) do
    cond do
      core.stopped -> :stopped
      core.draining != nil -> :draining
      core.lingering -> :lingering
      core.status == :up -> :up
      core.status == :replaced -> :replaced
      core.dialing -> :connecting
      core.role == :client -> :backing_off
      core.arriving -> :arriving
      core.handshaking -> :handshaking
      core.deadline -> :waiting
      true -> :stopping
    end
  end

  @doc """
  What `Tether.info/1` says, but for the kind of link: plain data,
  made from what the connection holds already, so it costs no more than
  the map it is.
  """
  @spec info(t(), integer()) :: map()
  def info(core, now) do
    sending = core.sending
    receiving = core.receiving

    %{
      status: core.status,
      phase: phase(core),
      role: core.role,
      id: core.id,
      protocol: core.name,
      version: core.version,
      revision: core.revision,
      hello: core.their_hello,
      # Calls this side waits on, and the other side's it runs.
      pending: Calls.size(core.calls),
      running: Running.size(core.running),
      running_bytes: core.running_bytes,
      syncs: map_size(core.syncs),
      streams: Streams.size(core.streams),
      streams_ending: Streams.ending(core.streams),
      # Casts sent on this connection that the other side has not yet
      # said it handled, and the window they are held to.
      unacknowledged: if(sending, do: sending.next - sending.acked, else: 0),
      unacknowledged_bytes: if(sending, do: sending.used, else: 0),
      cast_window: if(sending, do: %{casts: sending.window, bytes: sending.bytes}),
      # Casts from the other side not yet handled here.
      unhandled: if(receiving, do: receiving.received - receiving.handled, else: 0),
      # Bytes handed to the writer and not yet written.
      send_queue: if(core.outbox, do: Outbox.pending(core.outbox), else: 0),
      bytes_in: core.bytes_in,
      bytes_out: core.bytes_out,
      quiet_ms: now - core.last_heard,
      up_ms: if(core.up_at, do: now - core.up_at),
      rtt_ms: core.rtt,
      answered_ms: if(core.answered_at, do: now - core.answered_at),
      unanswered_pings: core.unanswered,
      connections: core.conn,
      failed_dials: core.attempt,
      last_down: core.last_down,
      dial_error: core.dial_error
    }
  end

  @doc """
  What `Tether.streams/1` says: each open stream, by id, with what it
  was opened with as its bytes.
  """
  @spec streams(t(), integer()) :: [map()]
  def streams(core, now) do
    for {id, %{phase: :open} = stream} <- Streams.all(core.streams),
        do: Streams.describe(id, stream, now)
  end

  @doc """
  What `event` makes of the connection, and what is to be done, in
  order. A connection that has stopped takes nothing more.
  """
  @spec handle(t(), event()) :: {t(), [effect()]}
  # But what is asked of it: that never left.
  def handle(%{stopped: true} = core, {:request, from, _request, _now}),
    do: {core, [{:reply, from, {:error, :disconnected}}]}

  def handle(%{stopped: true} = core, _event), do: {core, []}

  def handle(core, event) do
    core = on(event, core)
    {%{core | out: []}, :lists.reverse(core.out)}
  end

  # ---- coming up ----

  defp on(:start, core) do
    core = emit(core, {:start_timer, :heartbeat, core.limits.heartbeat})

    case core.role do
      :client ->
        dial(core)

      # A server peer waits for its socket, and has until the deadline to
      # be up.
      :server ->
        emit(
          %{core | deadline: true},
          {:start_timer, :handshake_timeout, core.limits.handshake_timeout}
        )
    end
  end

  defp on(:connect, %{status: status, role: :client, dialing: false} = core)
       when status in [:down, :replaced],
       do: dial(core)

  defp on(:connect, core), do: core

  defp on({:connected, done}, %{dialing: true, status: status} = core)
       when status in [:down, :replaced],
       do: linked(%{core | dialing: false}, done)

  # A dial this client no longer waits for (it was told :replaced while
  # it dialed): its link is closed.
  defp on({:connected, _done}, core), do: emit(core, :close)

  defp on({:not_connected, _reason}, %{dialing: false} = core), do: core

  # Turned away as a run already replaced: as if told so, it waits and
  # dials again.
  defp on({:not_connected, {:refused, :replaced}}, core) do
    %{core | dialing: false} |> retry() |> replaced()
  end

  # A dial that failed is dialed again, after the backoff. One refused
  # for a reason no redial will change (one end has to be upgraded, or
  # configured again) is said once as a warning, where whoever runs this
  # side reads it, and dialed again like any other, for when the other
  # end is the one that moves. Any other is said at debug.
  defp on({:not_connected, reason}, core) do
    core = %{core | dialing: false, dial_error: reason}

    core =
      case lasting(reason, core) do
        {kind, text} when kind !== core.warned ->
          log(
            %{core | warned: kind},
            :warning,
            "tether: #{core.name}: could not connect: #{text}"
          )

        _ ->
          log(core, :debug, "tether: #{core.name}: could not connect: #{inspect(reason)}")
      end

    retry(core)
  end

  # The socket, from the acceptor: the handshake starts.
  defp on(
         {:accepted, link},
         %{role: :server, handshaking: false, link: false, deadline: true} = core
       ),
       do: emit(%{core | handshaking: true}, {:handshake, link})

  defp on({:accepted, _link}, core), do: core

  defp on({:handshaken, result}, core) do
    core = %{core | handshaking: false}

    case result do
      # The client has its :ready, and this server is arriving: it has
      # the rest of its deadline to hear the client say :here. Until
      # then it holds no id and is not up.
      {:ok, done} ->
        linked(%{core | arriving: true, id: done.id, assigns: done.assigns}, done)

      {:refused, reason} ->
        %{core | deadline: false} |> telemetry(:refused, [:hello, reason]) |> stop(:normal)

      {:error, _} ->
        stop(%{core | deadline: false}, :normal)
    end
  end

  # A handshake that ended without saying how it went: the connection is
  # over before it began.
  defp on(:handshaker_down, core), do: stop(%{core | handshaking: false}, :normal)

  # Not up by the deadline: the connection is closed, with whatever was
  # running its handshake.
  defp on(:handshake_timeout, %{deadline: true} = core) do
    core
    |> log(:debug, "tether: #{core.name}: a handshake took longer than handshake_timeout")
    |> stop(:normal)
  end

  defp on(:handshake_timeout, core), do: core

  # A server's link is read for one frame, :here; it is up when the
  # listener has taken it (`{:registered, :ok, now}`).
  defp on({:armed, _now}, %{arriving: true} = core), do: core

  # A client is up, and says it is there before anything else: nothing
  # is handed to the writer before this.
  defp on({:armed, now}, %{role: :client, link: true, status: status} = core)
       when status in [:down, :replaced],
       do: went_up(core, now)

  # The listener has this connection under its id (and whoever held it
  # is replaced): it is up.
  defp on({:registered, :ok, now}, %{arriving: true, awaiting: :register} = core) do
    %{core | arriving: false, awaiting: nil, deadline: false}
    |> emit({:cancel_timer, :handshake_timeout})
    |> went_up(now)
    |> emit({:read_next, false})
  end

  # A run the listener has replaced since this one's handshake (a newer
  # run took the id meanwhile): told so under proof, as a connection
  # replaced while up is, and it lingers until the client has read it.
  defp on({:registered, {:error, :replaced}, _now}, %{arriving: true, awaiting: :register} = core) do
    %{
      core
      | arriving: false,
        deadline: false,
        awaiting: :prove,
        writer: true,
        outbox: Outbox.new(core.limits.max_send_queue)
    }
    |> emit({:cancel_timer, :handshake_timeout})
    |> telemetry(:refused, [:hello, :replaced])
    |> emit(:open_writer)
    |> emit(:prove_replaced)
  end

  # Overtaken (another connection under its id said :here first), or
  # the listener is going: closed, having evicted no one.
  defp on({:registered, {:error, reason}, _now}, %{arriving: true, awaiting: :register} = core),
    do: turned_away(core, reason)

  defp on({:registered, _result, _now}, core), do: core

  defp on(:overtaken, %{arriving: true} = core), do: turned_away(core, :overtaken)
  defp on(:overtaken, core), do: core

  defp on({:armed, _now}, core), do: core

  # ---- going down ----

  defp on({:link_down, _reason}, %{lingering: true, link: true} = core), do: stop(core, :normal)
  defp on({:link_down, reason}, %{link: true} = core), do: down(core, reason)
  defp on({:link_down, _reason}, core), do: core

  # A write that failed (timed out, or the socket closed under it) ends the
  # connection it was on, and only that one.
  defp on({:send_failed, reason}, %{link: true} = core), do: down(core, {:send, reason})
  defp on({:send_failed, _reason}, core), do: core

  # The writer has got `bytes` more out.
  # Streams waiting for the writer go on.
  defp on({:written, bytes, now}, %{writer: true, outbox: outbox} = core) when outbox != nil,
    do: pump(%{core | outbox: Outbox.written(outbox, bytes)}, now)

  defp on({:written, _bytes, _now}, core), do: core

  # The ping is made here, after the bulk is written: it says how many
  # casts were sent before it.
  defp on(:mark, %{writer: true, status: :up} = core),
    do: core |> emit(:marked) |> ping({:mark, core.bytes_in})

  defp on(:mark, core), do: core

  # What this side must send (answers, acknowledgements, heartbeats) has
  # piled up past twice `max_send_queue:`: the other side asks and does
  # not read the answers.
  defp on(:outbox_over, %{link: true, status: :up} = core) do
    core
    |> log(
      :warning,
      "tether: #{core.name}: more than twice max_send_queue " <>
        "(#{core.outbox.limit}) waiting to be written; the other side is not reading"
    )
    |> down(:overloaded)
  end

  defp on(:outbox_over, core), do: core

  # The writer ends only after saying its write failed, which ended the
  # connection already; one that ends otherwise takes the connection too.
  defp on({:writer_exit, reason}, %{writer: true, status: :up} = core),
    do: down(core, {:writer, reason})

  defp on({:writer_exit, _reason}, core), do: core

  # The inbox handles this connection's casts; without it, the connection
  # can't go on.
  defp on({:inbox_exit, reason}, %{status: :up} = core), do: down(core, {:inbox, reason})
  defp on({:inbox_exit, _reason}, core), do: core

  defp on(:replaced, core), do: replaced(core)

  # The proof is made (the peer holds the secret): it is said, and this
  # side lingers, reading and dropping whatever comes, until the client
  # closes (as it does on reading the frame) or `linger` passes.
  defp on({:replaced_proof, frame}, %{awaiting: :prove} = core) do
    core = send_frame(%{core | awaiting: nil}, frame)
    core = down(core, :replaced, :linger)
    emit(%{core | lingering: true}, {:start_timer, :stop, core.limits.linger})
  end

  defp on({:replaced_proof, _frame}, core), do: core

  # Believed only under the server's proof over this connection's
  # handshake: this client is :replaced, and stands by (replaced/1).
  # Said bare, by whoever can write to a plain TCP connection, it ends
  # the connection and no more, and the client dials again.
  defp on({:replaced_verified, true}, %{awaiting: :verify} = core),
    do: down(%{core | awaiting: nil}, :replaced)

  defp on({:replaced_verified, _}, %{awaiting: :verify} = core),
    do: down(%{core | awaiting: nil}, :not_an_envelope)

  defp on({:replaced_verified, _}, core), do: core

  defp on(:stop, core), do: stop(core, :normal)

  # The supervisor of this peer's processes (`Tether.Peer.Supervisor`)
  # went (killed by hand, say): they went with it, and this stops too.
  defp on({:supervisor_down, reason}, core), do: stop(core, {:supervisor_down, reason})

  # However this peer ends, whoever watches it hears so, and every process
  # of its goes with it. Stopped in order, calls being answered get
  # `shutdown_grace` to finish, and their answers go.
  defp on({:terminate, reason}, core) do
    if orderly?(reason) and Running.size(core.running) > 0,
      do: emit(%{core | draining: {reason}}, {:drain, core.limits.shutdown_grace}),
      else: finish(core, reason)
  end

  # The grace is over, or every handler has ended.
  defp on(:drained, %{draining: {reason}} = core), do: finish(%{core | draining: nil}, reason)
  defp on(:drained, core), do: core

  # ---- the API, from this side ----

  defp on({:watch, from, pid}, core) do
    core =
      if is_map_key(core.watchers, pid),
        do: core,
        else:
          emit(
            %{core | watchers: Map.put(core.watchers, pid, true)},
            {:monitor, {:watcher, pid}, pid}
          )

    core |> emit({:tell, [pid], core.status}) |> reply(from, :ok)
  end

  defp on({:request, from, _request, _now}, %{status: status} = core) when status != :up,
    do: reply(core, from, {:error, :disconnected})

  # Tether.kick/1: this connection ends, as one the network dropped
  # does. A client dials again; a server peer stops, and its client is
  # free to come back.
  defp on({:request, from, :kick, _now}, core), do: core |> reply(from, :ok) |> down(:kicked)

  # `by` is when the caller stops waiting. A request that waited in the
  # peer's mailbox past it (behind a write to a peer that had stopped
  # reading) is not sent: its caller has been told :timeout and gone, and
  # the other side would run a call no one is waiting on.
  #
  # The message comes as its bytes (`Tether.Codec.say/1`), checked
  # and encoded by its caller: this only frames them, and every limit is
  # held to the frame it makes of them.
  defp on({:request, {caller, _tag} = from, {:call, bytes, by}, now}, core)
       when is_binary(bytes) do
    left = if by == :infinity, do: :infinity, else: by - now

    # Nothing left is late too (as for a sync): a call is never sent
    # with no time for its handler to run in.
    if left != :infinity and left <= 0 do
      reply(core, from, {:error, :timeout})
    else
      # It carries what is left of its caller's time (nil: forever), so
      # the other side stops its handler when no one waits any more.
      with {:ok, ref} <- Calls.next(core.calls),
           {envelope, frame, body, size} =
             framed({:call, ref, bytes, if(left != :infinity, do: left)}),
           :ok <- fits(core, size),
           true <- Outbox.room?(core.outbox, size) do
        core = push(core, envelope, frame, body, size)
        timed? = left != :infinity
        name = Codec.named(bytes)

        core =
          if timed?, do: emit(core, {:start_timer, {:call_timeout, ref}, left}), else: core

        # A caller that goes before its answer comes (one waiting
        # forever, say) is forgotten then, not when the connection ends.
        who = {:call, ref}
        core = emit(core, {:monitor, who, caller})
        kept = {from, name, timed?, now}
        core = %{core | calls: Calls.asked(core.calls, ref, who, kept)}
        telemetry(core, :call_start, [name, ref, now])
      else
        # Bigger than any frame the other side reads: it could never
        # be sent.
        {:error, :too_big} -> reply(core, from, {:error, {:invalid, :too_big}})
        # `max_waiting:` calls wait for answers already, or the writer
        # holds `max_send_queue:` bytes not yet written: not sent.
        {:error, :busy} -> busy(core, from, :call, :max_waiting)
        false -> busy(core, from, :call, :max_send_queue_bytes)
      end
    end
  end

  # Wait until every cast sent so far has been acknowledged, until `by`.
  # A caller is kept no longer than it waits: answered :timeout at `by`
  # (as a call is), and forgotten if it goes first.
  defp on({:request, {caller, _tag} = from, {:sync, by}, now}, core) do
    seq = core.sending.next
    left = if by == :infinity, do: :infinity, else: by - now

    cond do
      Casts.settled?(core.sending, seq) ->
        reply(core, from, :ok)

      left != :infinity and left <= 0 ->
        reply(core, from, {:error, :timeout})

      map_size(core.syncs) >= core.limits.max_waiting ->
        busy(core, from, :sync, :max_waiting)

      true ->
        id = core.next_sync
        timed? = left != :infinity
        core = emit(core, {:monitor, {:sync, id}, caller})
        core = if timed?, do: emit(core, {:start_timer, {:sync_timeout, id}, left}), else: core
        %{core | next_sync: id + 1, syncs: Map.put(core.syncs, id, {from, seq, timed?})}
    end
  end

  # `by` is when the peer stops taking a cast: at it, nothing is left, and
  # it is late (as a call or a sync is). Its caller waits a second past it
  # (Tether.cast/2), so one taken just before is answered :ok in time,
  # and one refused is never sent: told either way, once.
  #
  # The message comes as its bytes (`Tether.Codec.say/1`), as a call's
  # does.
  defp on({:request, from, {:cast, bytes, by}, now}, core) when is_binary(bytes) do
    if by <= now do
      reply(core, from, {:error, :timeout})
    else
      # Framed first: what counts against the window is its size on the
      # wire, the bytes the other side will count as they come (a cast in
      # parts: the frame that says so and the message). Numbered as
      # Casts.next/2 would number it.
      {envelope, frame, body, size} = framed({:cast, core.sending.next + 1, bytes})

      # What is kept until it is acknowledged is its frame (or, in parts,
      # its message), not the term: one copy, shared with the writer
      # while it is queued. A hand-back reads it again.
      with :ok <- fits(core, size),
           {:ok, seq} <- Casts.next(core.sending, size),
           true <- Outbox.room?(core.outbox, size) do
        core = push(core, envelope, frame, body, size)
        kept = if body, do: {:message, body}, else: frame
        reply(%{core | sending: Casts.sent(core.sending, seq, kept, size)}, from, :ok)
      else
        # A whole window sent and not yet handled, in casts or in bytes,
        # or the writer holds `max_send_queue:` bytes not yet written:
        # nothing more is sent until the other side catches up.
        {:error, :busy} -> busy(core, from, :cast, :cast_window)
        false -> busy(core, from, :cast, :max_send_queue_bytes)
        # Bigger than the whole byte window, or than any frame the
        # other side reads: it could never be sent.
        {:error, :too_big} -> reply(core, from, {:error, {:invalid, :too_big}})
      end
    end
  end

  # ---- streams, from this side (Tether.Stream) ----

  # A stream is opened with what it is for, as bytes its caller checked
  # and encoded: the other side's handler decides on it. Never sent to a
  # peer on a revision before streams, past this side's `max_streams`, or
  # bigger than a frame the other side reads.
  defp on({:request, from, {:stream_open, bytes, by}, now}, core) when is_binary(bytes) do
    open_stream(core, from, bytes, by, now, @streams, fn id, window ->
      {:open, id, bytes, window}
    end)
  end

  # The first leg of a stream that is to outlive this connection, and each
  # leg after it (Tether.Resume), asked for by the process that keeps it
  # (Tether.Stream.Keeper). To this connection each is a stream as any
  # other: only how it is opened differs.
  defp on({:request, from, {:stream_keep, bytes, key, hello, by}, now}, core)
       when is_binary(bytes) and byte_size(key) == @key and byte_size(hello) == @resume_hello do
    open_stream(core, from, bytes, by, now, @kept_streams, fn id, window ->
      {:keep, id, bytes, window, key, hello}
    end)
  end

  defp on({:request, from, {:stream_resume, bytes, key, hello, by}, now}, core)
       when is_binary(bytes) and byte_size(key) == @key and byte_size(hello) == @resume_hello do
    open_stream(core, from, bytes, by, now, @kept_streams, fn id, window ->
      {:resume, id, window, key, hello}
    end)
  end

  # Bytes go as the other side has room for them, a frame at a time, and
  # its sender waits for the rest (pump/1) until `by`.
  defp on({:request, from, {:stream_send, id, conn, bytes, by}, now}, core)
       when is_binary(bytes) do
    case mine(core, id, conn) do
      {:ok, stream} ->
        timed? = by != :infinity

        cond do
          stream.reset != nil ->
            reply(core, from, {:error, {:reset, {:said, stream.reset}}})

          stream.out != :open ->
            reply(core, from, {:error, :closed})

          stream.sender != nil ->
            reply(core, from, {:error, :busy})

          bytes == "" ->
            reply(core, from, :ok)

          timed? and by <= now ->
            reply(core, from, {:error, :timeout})

          true ->
            core |> wait_to_send(id, stream, from, bytes, timed? && by - now, now) |> pump(now)
        end

      {:error, why} ->
        reply(core, from, {:error, why})
    end
  end

  defp on({:request, from, {:stream_recv, id, conn, by}, now}, core) do
    case mine(core, id, conn) do
      {:ok, stream} ->
        timed? = by != :infinity

        cond do
          stream.reader != nil ->
            reply(core, from, {:error, :busy})

          stream.unread_bytes > 0 or stream.in != :open or stream.reset != nil ->
            deliver(core, id, stream, from)

          timed? and by <= now ->
            reply(core, from, {:error, :timeout})

          true ->
            core =
              if timed?,
                do: emit(core, {:start_timer, stream_timer(core, :recv, id), by - now}),
                else: core

            put_stream(core, id, %{stream | reader: {from, timed?}})
        end

      {:error, why} ->
        reply(core, from, {:error, why})
    end
  end

  defp on({:request, from, {:stream_close, id, conn}, _now}, core) do
    case mine(core, id, conn) do
      {:ok, stream} ->
        cond do
          stream.reset != nil ->
            reply(core, from, {:error, {:reset, {:said, stream.reset}}})

          stream.out != :open ->
            reply(core, from, :ok)

          # Its bytes are still going: the end would cut them off.
          stream.sender != nil ->
            reply(core, from, {:error, :busy})

          true ->
            core
            |> end_out(id, stream)
            |> reply(from, :ok)
            |> settle(id)
        end

      {:error, why} ->
        reply(core, from, {:error, why})
    end
  end

  # Reset by this side: both directions end now, and its owner, who did
  # it or whose stream it is, is not told.
  defp on({:request, from, {:stream_reset, id, conn, reason}, _now}, core)
       when is_binary(reason) do
    case mine(core, id, conn) do
      {:ok, stream} ->
        core |> reply(from, :ok) |> reset_here(id, stream, reason, :reset, false)

      {:error, :disconnected} ->
        reply(core, from, {:error, :disconnected})

      {:error, _over} ->
        reply(core, from, :ok)
    end
  end

  defp on({:request, {caller, _tag} = from, {:stream_owner, id, conn, pid}, _now}, core)
       when is_pid(pid) do
    case mine(core, id, conn) do
      {:ok, %{owner: ^caller} = stream} ->
        tag = owner(core, id)

        core
        |> emit({:demonitor, tag})
        |> emit({:monitor, tag, pid})
        |> put_stream(id, %{stream | owner: pid})
        |> reply(from, :ok)

      {:ok, _stream} ->
        reply(core, from, {:error, :not_owner})

      {:error, why} ->
        reply(core, from, {:error, why})
    end
  end

  # A request this does not know (a message that is not bytes, from
  # code that did not go through `Tether`): nothing is sent.
  defp on({:request, from, _request, _now}, core),
    do: reply(core, from, {:error, {:invalid, :not_plain}})

  # ---- timers ----

  defp on({:call_timeout, ref}, core) do
    case Calls.answered(core.calls, ref) do
      {{who, {from, name, _timed?, started}}, calls} ->
        %{core | calls: calls}
        |> emit({:demonitor, who})
        |> reply(from, {:error, :timeout})
        |> telemetry(:call, [name, ref, started, {:error, :timeout}])
        # No one waits for it now: its handler on the other side stops.
        |> cancel_call(ref)

      {nil, _} ->
        core
    end
  end

  defp on({:heartbeat, now}, core) do
    heartbeat = core.limits.heartbeat
    core = emit(core, {:start_timer, :heartbeat, heartbeat})

    cond do
      core.status != :up ->
        core

      now - core.last_heard > core.limits.dead_after ->
        down(core, :silent)

      true ->
        core =
          %{ping(core, :beat) | pinged_at: now, unanswered: core.unanswered + 1} |> stats(now)

        # Up for a whole heartbeat: the backoff starts again from the
        # bottom (Tether.Backoff.reset?/3). Counted from when it came
        # up, not from this timer, which runs from when the peer started.
        if Backoff.reset?(core.up_at, now, heartbeat), do: %{core | attempt: 0}, else: core
    end
  end

  # A caller of sync/2 whose time is up: told so, and forgotten.
  defp on({:sync_timeout, id}, core) do
    case Map.pop(core.syncs, id) do
      {nil, _} ->
        core

      {{from, _seq, _timed?}, syncs} ->
        %{core | syncs: syncs}
        |> emit({:demonitor, {:sync, id}})
        |> reply(from, {:error, :timeout})
    end
  end

  # A handler's time is up: the caller's, or `call_timeout:`. It is
  # stopped and its slot freed. Its caller is told `:timeout` only if it
  # may still be waiting (the deadline was this side's, not the caller's):
  # to it, as to any caller, :timeout says the call may have run.
  defp on({:handler_timeout, handler}, core) do
    case Running.expire(core.running, handler) do
      {nil, _} ->
        core

      {{ref, {name, tell?, _size} = kept}, running} ->
        core =
          %{core | running: running}
          |> ran(kept)
          |> emit({:kill_handler, handler})
          |> telemetry(:timeout, [:call, name])
          |> log(
            :debug,
            "tether: #{core.name}: a handler of #{shown(name)} ran past its deadline, and was stopped"
          )

        if tell? and core.status == :up,
          do: send_frame(core, {:fail, ref, :timeout}),
          else: core
    end
  end

  # The cast being handled has run past `cast_timeout:`: the connection
  # ends, so a handler that is stuck is seen, not silently holding every
  # cast after it. Its sender is given back what it didn't hear handled.
  defp on({:cast_timeout, clock, name}, %{cast_clock: {_seq, clock}, status: :up} = core) do
    %{core | cast_clock: nil}
    |> telemetry(:timeout, [:cast, name])
    |> log(
      :warning,
      "tether: #{core.name}: a cast handler (#{inspect(name)}) ran longer than cast_timeout " <>
        "(#{core.limits.cast_timeout} ms); the connection is closed as :stuck"
    )
    |> down(:stuck)
  end

  defp on({:cast_timeout, _clock, _name}, core), do: core

  # ---- this side's handlers ----

  # The inbox has handled a cast: say so when it is due (Tether.Casts).
  defp on({:handled, seq, complaint}, %{status: :up} = core) do
    receiving = Casts.handled(core.receiving, seq)
    core = complain(core, complaint)
    # The next cast, if it came already, starts now.
    core = stop_clock(core)

    core =
      if core.handed > seq,
        do: start_clock(core, seq + 1),
        else: %{core | cast_clock: nil}

    case Casts.due(receiving) do
      {:ack, n, receiving} -> send_frame(%{core | receiving: receiving}, {:ack, n})
      nil -> %{core | receiving: receiving}
    end
  end

  defp on({:handled, _seq, _complaint}, core), do: core

  # A caller could not decode the reply it was given (an atom its code
  # has never loaded): refused, as one decoded here would have been.
  defp on({:refused, :reply, reason}, core), do: refused(core, :reply, reason)

  defp on({:answer, handler, frame, complaint}, core) do
    case Running.finish(core.running, handler) do
      # Cancelled, or past its deadline: no one is told.
      {nil, _} ->
        core

      {{_ref, kept}, running} ->
        core = stop_deadline(ran(%{core | running: running}, kept), handler)
        core = if core.status == :up, do: answer(core, frame), else: core
        complain(core, complaint)
    end
  end

  # All the listener's peers hold as much as it allows: the call is
  # turned away `:busy`, as at this connection's own limits. A cast can't
  # be: the window it came in was given. The connection is closed, as a
  # peer past its window is, and the client is given its casts back.
  defp on({:over_budget, {:call, handler}}, core) do
    case Running.finish(core.running, handler) do
      {nil, _} ->
        core

      {{ref, kept}, running} ->
        core = stop_deadline(ran(%{core | running: running}, kept), handler)

        if core.status == :up,
          do: turned_away_busy(core, ref, :max_listener_bytes),
          else: core
    end
  end

  defp on({:over_budget, :cast}, %{link: true, status: :up} = core) do
    core
    |> log(
      :warning,
      "tether: #{core.name}: a cast came while the listener's peers hold all " <>
        "max_listener_bytes allows; closed, and its casts handed back"
    )
    |> down(:overloaded)
  end

  defp on({:over_budget, :cast}, core), do: core

  # A handler that ended without answering (killed by a linked exit, say)
  # still owes its caller an answer: say it failed, now, rather than let
  # the caller wait out its timeout.
  defp on({:handler_down, handler}, core) do
    case Running.finish(core.running, handler) do
      {nil, _} ->
        core

      {{ref, kept}, running} ->
        # Its answer, if it gave one, came before this, and took it out
        # of running; so it gave none, however it ended. (One stopped for
        # its deadline, or cancelled, was taken out then.)
        core = stop_deadline(ran(%{core | running: running}, kept), handler)
        if core.status == :up, do: send_frame(core, {:fail, ref, :raised}), else: core
    end
  end

  # ---- who went ----

  defp on({:gone, {:watcher, pid}}, core),
    do: %{core | watchers: Map.delete(core.watchers, pid)}

  defp on({:gone, {:sync, id}}, core) do
    case Map.pop(core.syncs, id) do
      {nil, _} ->
        core

      {{_from, _seq, timed?}, syncs} ->
        core = %{core | syncs: syncs}
        if timed?, do: emit(core, {:cancel_timer, {:sync_timeout, id}}), else: core
    end
  end

  # The caller of a call has gone: it waits for nothing, so the call is
  # forgotten. An answer that comes later is dropped, as one after a
  # timeout is.
  defp on({:gone, {:call, _ref} = who}, core) do
    {theirs, calls} = Calls.gone(core.calls, who)

    :lists.foldl(
      fn {ref, {_from, name, timed?, started}}, core ->
        core = if timed?, do: emit(core, {:cancel_timer, {:call_timeout, ref}}), else: core

        core
        |> telemetry(:call, [name, ref, started, {:error, :caller_gone}])
        |> cancel_call(ref)
      end,
      %{core | calls: calls},
      theirs
    )
  end

  defp on({:gone, _tag}, core), do: core

  # ---- streams: timers, owners and handlers ----

  # Each names its connection: one from a connection that has ended is
  # nothing to this one, whose ids start again.
  defp on({:stream_timeout, conn, what, id}, %{conn: conn, status: :up} = core) do
    case {what, Streams.which(core.streams, id)} do
      # No answer in time: told so, and the stream is reset, which stops
      # the other side's handler if it is still deciding.
      {:open, {:open, %{phase: :opening, opener: {from, _}} = stream}} ->
        core
        |> reply(from, {:error, :timeout})
        |> push_frame(id, {:reset, id, Codec.encode(:timeout)})
        |> remove(id, %{stream | opener: nil}, nil)

      # Its bytes did not all go: some may have, so the stream can't be
      # trusted to be whole, and is reset.
      {:send, {:open, %{sender: {from, _bytes, true}} = stream}} ->
        core
        |> reply(from, {:error, :timeout})
        |> reset_here(id, %{stream | sender: nil}, Codec.encode(:timeout), :timeout, true)

      {:recv, {:open, %{reader: {from, true}} = stream}} ->
        core |> reply(from, {:error, :timeout}) |> put_stream(id, %{stream | reader: nil})

      # Its stream was reset, and it did not return: its end gives back
      # the place.
      {:handler, _open_or_over} ->
        emit(core, {:kill_stream_handler, conn, id})

      _ ->
        core
    end
  end

  defp on({:stream_timeout, _conn, _what, _id}, core), do: core

  # A stream's owner has gone. One that ended normally has ended its
  # direction; if the other is still open, no one will read it, and the
  # stream is reset (`:closed`). One that crashed resets it
  # (`:owner_down`), as does the caller of an open that went before the
  # answer came.
  defp on({:stream_owner_down, conn, id, reason}, %{conn: conn, status: :up} = core) do
    # A handler that returned has ended, so its place is free before the
    # other side hears that the stream is over.
    core =
      case Streams.which(core.streams, id) do
        {:open, %{owner: pid, runs: pid}} when pid != nil -> handled(core, id)
        _ -> core
      end

    case Streams.which(core.streams, id) do
      {:open, %{phase: :opening} = stream} ->
        core
        |> emit({:cancel_timer, stream_timer(core, :open, id)})
        |> push_frame(id, {:reset, id, Codec.encode(:owner_down)})
        |> remove(id, %{stream | opener: nil, owner: nil}, nil)

      {:open, %{phase: :open} = stream} ->
        stream = %{stream | owner: nil}

        cond do
          not orderly?(reason) ->
            reset_here(core, id, stream, Codec.encode(:owner_down), :owner_down, false)

          stream.reset != nil ->
            core |> answer_all(id, stream, {:error, :closed}) |> remove_stream(id, :remote_reset)

          true ->
            {core, stream} =
              if stream.out == :open,
                do: {end_out(core, id, stream), get_stream(core, id)},
                else: {core, stream}

            if stream.in == :open,
              do: reset_here(core, id, stream, Codec.encode(:closed), :closed, false),
              else:
                core |> answer_all(id, stream, {:error, :closed}) |> remove_stream(id, :normal)
        end

      _ ->
        core
    end
  end

  defp on({:stream_owner_down, _conn, _id, _reason}, core), do: core

  # This side's handler has decided on a stream the other side opened:
  # `{:accept, pid}` (the handler's process, its owner now) or `{:refuse,
  # reason}` (as bytes it checked, and that fit).
  defp on({:stream_decided, conn, id, decision}, %{conn: conn, status: :up} = core) do
    case {decision, Streams.which(core.streams, id)} do
      {{:accept, pid}, {:open, %{phase: :deciding} = stream}} when is_pid(pid) ->
        core
        |> put_stream(id, %{stream | phase: :open, owner: pid, runs: pid})
        |> emit({:monitor, owner(core, id), pid})
        |> send_frame({:accept, id, stream.window})
        |> telemetry(:stream_open, [id, stream.open, :accepted])

      {{:refuse, reason}, {:open, %{phase: :deciding}}} when is_binary(reason) ->
        refuse_stream(core, id, reason, Codec.named(reason))

      _ ->
        core
    end
  end

  defp on({:stream_decided, _conn, _id, _decision}, core), do: core

  # A handler has ended, on this connection or one before it. If its
  # stream is over, the place is free now. If it never decided (killed by a
  # linked exit, say) the stream is refused, as by one that raised.
  defp on({:stream_handler_down, conn, id}, core) do
    core = emit(core, {:cancel_timer, {:stream_timeout, conn, :handler, id}})
    core = %{core | streams: Streams.handler_ended(core.streams, {conn, id})}

    case core.conn == conn and core.status == :up and Streams.which(core.streams, id) do
      {:open, %{phase: :deciding}} -> refuse_stream(core, id, Codec.encode(:raised), :raised)
      _ -> core
    end
  end

  # A listener's peer could not take the stream's window from what all
  # its listener's peers hold (`max_listener_bytes:`): refused :busy, as
  # at `max_streams`.
  defp on({:stream_over_budget, conn, id}, %{conn: conn, status: :up} = core) do
    case Streams.which(core.streams, id) do
      {:open, %{phase: :deciding}} ->
        core
        |> telemetry(:busy, [:stream_in, :max_listener_bytes])
        |> refuse_stream(id, Codec.encode(:busy), :busy)

      _ ->
        core
    end
  end

  defp on({:stream_over_budget, _conn, _id}, core), do: core

  # ---- what arrives ----

  # Replaced, and waiting for the client to read so and close: what it
  # sends meanwhile is dropped unread.
  defp on({:data, _data, _now}, %{lingering: true, link: true} = core),
    do: emit(core, {:read_next, false})

  # Arriving: the one frame taken is :here, which asks the listener for
  # this connection's id. Anything else, from a client that has its
  # :ready, is no envelope: nothing of it is run, and it is closed.
  defp on({:data, data, _now}, %{arriving: true, awaiting: nil, link: true} = core) do
    case Codec.envelope(data) do
      {:ok, :here} -> emit(%{core | awaiting: :register}, :register)
      _ -> turned_away(core, :not_here)
    end
  end

  defp on({:data, data, now}, %{link: true, status: :up} = core) do
    size = byte_size(data)
    core = %{core | last_heard: now, bytes_in: core.bytes_in + size}

    case Codec.envelope(data) do
      {:ok, envelope} ->
        case arrived(envelope, core, size) do
          # A big frame handled, or the last part of a message: the peer
          # collects what it held, now.
          {:ok, next} -> emit(next, {:read_next, collect?(envelope, size, core, next)})
          {:wait, core} -> core
          {:close, reason, core} -> down(core, reason)
        end

      {:error, reason} ->
        down(core, reason)
    end
  end

  defp on({:data, _data, _now}, core), do: core

  # Part of a frame came: the other side is there and sending, however
  # slowly, and a frame of many megabytes on a slow link is not silence.
  defp on({:progress, now}, %{link: true} = core), do: %{core | last_heard: now}
  defp on({:progress, _now}, core), do: core

  # Nor is a stream's bytes, which are held until they are read.
  defp collect?({:bytes, _id, _bytes}, _size, _before, _now), do: false

  # A part is not worth a collection; the message it ended is.
  defp collect?({:part, _bytes}, _size, before, now),
    do: :queue.len(now.parts) < :queue.len(before.parts)

  defp collect?(_envelope, size, before, _now), do: size > before.limits.big_frame

  # A heartbeat says how many casts its sender has sent and how far it
  # has handled ours: a cast lost on the way shows as a gap even when it
  # was the last one sent, and an acknowledgement lost is said again.
  defp arrived({beat, sent, handled}, core, _size) when beat in [:ping, :pong] do
    with :ok <- Casts.check(core.receiving, sent),
         {:ok, core} <- acknowledged(core, handled) do
      {:ok, if(beat == :ping, do: beat(core, :pong), else: ponged(core))}
    else
      {:error, reason} -> {:close, reason, core}
    end
  end

  defp arrived({:ack, n}, core, _size) do
    case acknowledged(core, n) do
      {:ok, core} -> {:ok, core}
      {:error, reason} -> {:close, reason, core}
    end
  end

  # Whether it is the server's proof is for the peer to say: it holds the
  # secret. Nothing more is read until it has.
  defp arrived({:replaced, mac}, %{role: :client} = core, _size),
    do: {:wait, emit(%{core | awaiting: :verify}, {:verify_replaced, mac})}

  # A call carries what is left of its caller's time, `left` (nil: its
  # caller waits forever); its handler runs no longer than that, nor than
  # `call_timeout:`. A number said before is never run again
  # (Tether.Running): a real peer's only grow.
  #
  # Its message is bytes of its own (`Tether.Codec.frame/1`), and is
  # handed to its handler's process as they are: decoded and checked
  # there, not here. One that is not plain data is refused there, and one
  # this side can't decode (an atom it has never loaded, from a newer
  # build of the other side) is not understood, as one no clause matches
  # is; the connection stays up.
  #
  # A message in parts (its length where its bytes would be) is taken as
  # one that came whole would be, here, in its turn: its number, its slot
  # and its bytes against `max_call_bytes:`. Its handler starts, with its
  # deadline, once the last part has come. One turned away has its parts
  # read and dropped.
  defp arrived({:call, ref, message, left}, core, size)
       when is_integer(ref) and (is_binary(message) or (is_integer(message) and message > 0)) and
              (left == nil or (is_integer(left) and left >= 0)) do
    with {:ok, core, size} <- announced(core, message, size),
         do: {:ok, called(core, ref, message, left, size)}
  end

  # Its caller has stopped waiting (timed out, or gone): its handler is
  # stopped and its slot freed. One not running (never, or not now) is
  # nothing to do.
  defp arrived({:cancel, ref}, core, _size) when is_integer(ref) do
    case Running.cancel(core.running, ref) do
      {nil, _} ->
        {:ok, core}

      {{handler, kept}, running} ->
        {:ok,
         %{core | running: running}
         |> ran(kept)
         |> stop_deadline(handler)
         |> emit({:kill_handler, handler})}
    end
  end

  # Casts come numbered, and are taken only in order and within the
  # window this side gave, in casts and in bytes as the frames came
  # (Tether.Casts): the count alone, at `max_frame:` each, would let a
  # peer park a gigabyte here. One this side won't handle (not plain
  # data, or with no handler) still takes its number, its bytes and
  # its turn in the inbox, so what is acknowledged stays in order. So
  # does one whose message this side can't decode. Its bytes go to the
  # inbox as they came, and are decoded and checked there.
  #
  # A cast in parts is taken here, in its turn: its number, and its bytes
  # against the window from now, the parts still to come included. It
  # goes to the inbox once whole, and the casts after it wait for it.
  defp arrived({:cast, seq, message}, core, size)
       when is_binary(message) or (is_integer(message) and message > 0) do
    with {:ok, core, size} <- announced(core, message, size) do
      case Casts.arrived(core.receiving, seq, size) do
        {:ok, receiving} ->
          {:ok, cast_in(%{core | receiving: receiving}, seq, message)}

        {:error, :overloaded} ->
          {:close, :overloaded,
           log(
             core,
             :warning,
             "tether: #{core.name}: casts are arriving past the window it was given " <>
               "(max_casts #{core.limits.max_casts}, max_cast_bytes #{core.limits.max_cast_bytes})"
           )}

        {:error, :gap} ->
          {:close, :gap,
           log(
             core,
             :warning,
             "tether: #{core.name}: a cast is missing before number #{number(seq)}"
           )}
      end
    end
  end

  # A reply is bytes of its own, as a call's message is, and goes to its
  # caller as they came (`{:reply, bytes}`): the caller decodes and checks
  # it. One it can't decode is :reply_not_understood there (the call was
  # answered, so it ran, and only its answer is lost), and is said back
  # to the connection as a refusal (`{:refused, :reply, reason}`).
  #
  # A reply in parts goes to its caller once whole: until then its call
  # still waits, and may time out, as one whose frame is on its way does.
  defp arrived({:reply, ref, n}, core, size) when is_integer(ref) and is_integer(n) and n > 0 do
    with {:ok, core, _size} <- announced(core, n, size), do: {:ok, expect(core, {:reply, ref}, n)}
  end

  defp arrived({:reply, _ref, reply}, core, _size) when not is_binary(reply),
    do: {:close, :not_an_envelope, core}

  defp arrived({kind, ref, reply}, core, _size)
       when kind in [:reply, :fail] and is_integer(ref) do
    case Calls.answered(core.calls, ref) do
      {{who, {from, name, timed?, started}}, calls} ->
        answer =
          case kind do
            :reply ->
              {:reply, reply}

            # Only the reasons Tether gives: the other side can't make a
            # call look like it timed out or never left.
            # :timeout: its handler ran past the other side's call_timeout
            # and was stopped. As for a call that timed out here, it may
            # have run.
            :fail when reply in [:refused, :not_understood, :raised, :bad_reply, :timeout] ->
              {:error, reply}

            # Its max_calls were running: its word, not this side's
            # knowledge, so not the :busy that says nothing was sent.
            :fail when reply === :busy ->
              {:error, {:remote, :busy}}

            :fail ->
              {:error, :failed}
          end

        core = %{core | calls: calls}
        core = if timed?, do: emit(core, {:cancel_timer, {:call_timeout, ref}}), else: core
        # A reply that came is :ok here, whatever its caller makes of it.
        result = if kind == :reply, do: {:ok, nil}, else: answer

        {:ok,
         core
         |> emit({:demonitor, who})
         |> reply(from, answer)
         |> telemetry(:call, [name, ref, started, result])}

      {nil, _} ->
        # Answered after it timed out here.
        {:ok, core}
    end
  end

  # The next bytes of the oldest message still coming in parts. Tether
  # sends at most 65,536 at a time, and fewer on a slow link; any number
  # from 1 to what is left is taken.
  defp arrived({:part, bytes}, core, _size) when is_binary(bytes) and byte_size(bytes) > 0 do
    case :queue.out(core.parts) do
      {{:value, {what, need, got}}, rest} when byte_size(bytes) < need ->
        got = if what == :drop, do: got, else: [bytes | got]
        {:ok, %{core | parts: :queue.in_r({what, need - byte_size(bytes), got}, rest)}}

      {{:value, {what, need, got}}, rest} when byte_size(bytes) === need ->
        whole(
          %{core | parts: rest},
          what,
          :erlang.iolist_to_binary(:lists.reverse([bytes | got]))
        )

      _ ->
        {:close, :not_an_envelope, core}
    end
  end

  # ---- streams, from the other side (revision 6) ----
  #
  # Each is checked against what this side knows of its id
  # (Tether.Streams): a frame for a stream that is over is on its way
  # from before the other side heard so, and is dropped; one for an id
  # never opened, or that its stream can't be sent now, closes the
  # connection. The open and the reasons are bytes, decoded where they
  # are used: the handler's process, the caller.

  defp arrived({:open, id, open, window}, %{revision: rev} = core, _size)
       when rev >= @streams and is_binary(open) do
    asked(core, id, window, Codec.named(open), open, fn core, ours ->
      {:start_stream_handler, core.conn, id, open, ours}
    end)
  end

  # Revision 7: a stream that is to outlive this connection, and one that
  # has outlived the last. Who keeps it on this side decides, as a
  # handler does (Tether.Stream.Keepers).
  defp arrived({:keep, id, open, window, key, hello}, %{revision: rev} = core, _size)
       when rev >= @kept_streams and is_binary(open) and is_binary(key) and
              byte_size(key) == @key and is_binary(hello) and byte_size(hello) == @resume_hello do
    asked(core, id, window, Codec.named(open), open, fn core, ours ->
      {:keep_stream, core.conn, id, open, ours, key, hello}
    end)
  end

  defp arrived({:resume, id, window, key, hello}, %{revision: rev} = core, _size)
       when rev >= @kept_streams and is_binary(key) and byte_size(key) == @key and
              is_binary(hello) and byte_size(hello) == @resume_hello do
    asked(core, id, window, :resumed, nil, fn core, ours ->
      {:resume_stream, core.conn, id, ours, key, hello}
    end)
  end

  defp arrived({:accept, id, window}, %{revision: rev} = core, _size) when rev >= @streams do
    case Streams.which(core.streams, id) do
      :over ->
        {:ok, core}

      {:open, %{phase: :opening, opener: {from, timed?}} = stream}
      when is_integer(window) and window >= 1 ->
        if window > Streams.max_window() do
          {:close, :not_an_envelope, core}
        else
          core =
            if timed?, do: emit(core, {:cancel_timer, stream_timer(core, :open, id)}), else: core

          {:ok,
           core
           |> put_stream(id, %{stream | phase: :open, credit: window, opener: nil})
           |> reply(from, {:stream, id, core.conn})
           |> telemetry(:stream_open, [id, stream.open, :opened])}
        end

      _ ->
        {:close, :not_an_envelope, core}
    end
  end

  defp arrived({:refuse, id, reason}, %{revision: rev} = core, _size)
       when rev >= @streams and is_binary(reason) and byte_size(reason) <= @max_reason do
    case Streams.which(core.streams, id) do
      :over ->
        {:ok, core}

      {:open, %{phase: :opening, opener: {from, timed?}} = stream} ->
        core =
          if timed?, do: emit(core, {:cancel_timer, stream_timer(core, :open, id)}), else: core

        {:ok,
         core
         |> reply(from, {:error, {:refused, {:said, reason}}})
         |> remove(id, %{stream | opener: nil}, nil)}

      _ ->
        {:close, :not_an_envelope, core}
    end
  end

  defp arrived({:bytes, id, bytes}, %{revision: rev} = core, _size)
       when rev >= @streams and is_binary(bytes) and byte_size(bytes) > 0 and
              byte_size(bytes) <= @stream_frame do
    case Streams.which(core.streams, id) do
      :over ->
        {:ok, core}

      # It reset the stream, and sends on it: dropped, as on one over.
      {:open, %{phase: :open, reset: reset}} when reset != nil ->
        {:ok, core}

      {:open, %{phase: :open, in: :open} = stream} ->
        case Streams.came(stream, bytes) do
          {:ok, stream} ->
            {:ok, wake(core, id, stream)}

          {:error, :overloaded} ->
            {:close, :overloaded,
             log(
               core,
               :warning,
               "tether: #{core.name}: a stream's bytes arrived past the window this side " <>
                 "gave it (stream_window_bytes #{stream.window})"
             )}
        end

      _ ->
        {:close, :not_an_envelope, core}
    end
  end

  defp arrived({:credit, id, n}, %{revision: rev} = core, _size) when rev >= @streams do
    case Streams.which(core.streams, id) do
      :over ->
        {:ok, core}

      {:open, %{phase: :open} = stream} ->
        case Streams.credited(stream, n) do
          {:ok, stream} -> {:ok, core |> put_stream(id, stream) |> pump(core.last_heard)}
          {:error, reason} -> {:close, reason, core}
        end

      _ ->
        {:close, :not_an_envelope, core}
    end
  end

  defp arrived({:end, id}, %{revision: rev} = core, _size) when rev >= @streams do
    case Streams.which(core.streams, id) do
      :over ->
        {:ok, core}

      {:open, %{phase: :open, reset: reset}} when reset != nil ->
        {:ok, core}

      {:open, %{phase: :open, in: :open} = stream} ->
        {:ok, wake(core, id, %{stream | in: :ended})}

      _ ->
        {:close, :not_an_envelope, core}
    end
  end

  defp arrived({:reset, id, reason}, %{revision: rev} = core, _size)
       when rev >= @streams and is_binary(reason) and byte_size(reason) <= @max_reason do
    case Streams.which(core.streams, id) do
      :over ->
        {:ok, core}

      # Its opener gave up before this side's handler decided: it is
      # stopped.
      {:open, %{phase: :deciding} = stream} ->
        {:ok,
         core
         |> emit({:kill_stream_handler, core.conn, id})
         |> handled(id)
         |> remove(id, stream, nil)}

      {:open, %{phase: :opening, opener: {from, timed?}} = stream} ->
        core =
          if timed?, do: emit(core, {:cancel_timer, stream_timer(core, :open, id)}), else: core

        {:ok,
         core
         |> reply(from, {:error, {:refused, {:said, reason}}})
         |> remove(id, %{stream | opener: nil}, nil)}

      # Told its owner now; read by its readers after what came before.
      {:open, %{phase: :open, reset: nil} = stream} ->
        said = {:reset, {:said, reason}}
        {core, stream} = answer_sender(core, id, stream, {:error, said})

        core =
          if stream.owner,
            do: emit(core, {:stream_tell, stream.owner, core.conn, id, {:closed, said}}),
            else: core

        {:ok, core |> put_stream(id, %{stream | reset: reason}) |> was_reset(id) |> settle(id)}

      {:open, %{phase: :open}} ->
        {:ok, core}

      _ ->
        {:close, :not_an_envelope, core}
    end
  end

  defp arrived(_envelope, core, _size), do: {:close, :not_an_envelope, core}

  # A message said to come in parts, `n` bytes of it after the frame of
  # `size` bytes that said so: held to this side's `max_frame_bytes:` as
  # the frame it would have been, and to the messages that may be coming
  # in parts at once. Its size from here on is both together. A message
  # that came whole is its frame's size.
  defp announced(core, message, size) when is_binary(message), do: {:ok, core, size}

  defp announced(core, n, size) do
    cond do
      size + n > core.limits.max_frame -> {:close, :too_big, core}
      :queue.len(core.parts) >= @most_in_parts -> {:close, :overloaded, core}
      true -> {:ok, core, size + n}
    end
  end

  # The other side asks for a stream, `id`, holding `window` of it: refused
  # at a limit or with no handler here, else for `ask`'s effect to decide.
  defp asked(core, id, window, name, open, ask) do
    case Streams.theirs(core.streams, id, window) do
      {:error, reason} ->
        {:close, reason, core}

      {:busy, streams} ->
        {:ok, refuse_stream(%{core | streams: streams}, id, Codec.encode(:busy), :busy)}

      # No handler on this side: nothing here takes a stream.
      {:ok, streams} when core.handler == nil ->
        core = %{core | streams: streams}
        {:ok, refuse_stream(core, id, Codec.encode(:not_understood), :no_handler)}

      {:ok, streams} ->
        ask = ask.(core, streams.window)
        # One kept for its next connection is its keepers' to handle, who
        # count its handler themselves (Tether.Stream.Keepers).
        ours? = elem(ask, 0) == :start_stream_handler

        stream = %{
          Streams.stream(:deciding, name, streams.window, window, core.last_heard)
          | opened_with: open && kept(open),
            handler: if(ours?, do: {core.conn, id})
        }

        core = %{core | streams: Streams.put(streams, id, stream)}
        {:ok, emit(core, ask)}
    end
  end

  # What its parts will make, `n` bytes: a call, a cast, a reply, or
  # (`:drop`) nothing.
  defp expect(core, what, n), do: %{core | parts: :queue.in({what, n, []}, core.parts)}

  # A call, whole (its message) or in parts (its length), taken in its
  # turn. Turned away, it is answered now; in parts, its parts are then
  # read and dropped.
  defp called(core, ref, message, left, size) do
    case Running.seen(core.running, ref) do
      # Nothing left of its caller's time: its number is taken, and it
      # is not run. Its caller has stopped waiting, so nothing is said.
      {:ok, running} when left === 0 ->
        dropped(%{core | running: running}, message)

      {:ok, running} ->
        core = %{core | running: running}

        cond do
          # No handler on this side: nothing here understands a call.
          core.handler == nil ->
            core
            |> send_frame({:fail, ref, :not_understood})
            |> refused(:call, :no_handler)
            |> dropped(message)

          Running.full?(core.running) ->
            core |> turned_away_busy(ref, :max_calls) |> dropped(message)

          # The calls running hold their messages: what they came as
          # is held to `max_call_bytes:`, as casts are to theirs.
          core.running_bytes + size > core.limits.max_call_bytes ->
            core |> turned_away_busy(ref, :max_call_bytes) |> dropped(message)

          is_binary(message) ->
            run(core, ref, Codec.named(message), message, left, size)

          # Its slot and its bytes are taken now; it runs when it is whole.
          true ->
            {core, handler} = take(core, ref, nil, left, size)

            %{core | bodiless: Map.put(core.bodiless, handler, true)}
            |> expect({:call, handler, ref, left}, message)
        end

      {:error, :again} ->
        core
        |> send_frame({:fail, ref, :refused})
        |> refused(:call, :said_again)
        |> dropped(message)
    end
  end

  defp dropped(core, message) when is_binary(message), do: core
  defp dropped(core, n), do: expect(core, :drop, n)

  # A cast taken: handed to the inbox now, or (one in parts, or one after
  # a cast still coming in parts) when its turn comes. One this side has
  # no handler for is skipped there in its turn.
  defp cast_in(core, seq, message) do
    payload = if core.handler == nil, do: :skip, else: message

    core =
      cond do
        is_integer(message) ->
          expect(%{core | due: :queue.in({seq, :parts}, core.due)}, {:cast, seq}, message)

        :queue.is_empty(core.due) ->
          give(core, seq, payload)

        true ->
          %{core | due: :queue.in({seq, payload}, core.due)}
      end

    if core.handler == nil, do: refused(core, :cast, :no_handler), else: core
  end

  # The casts that are whole at the front of those waiting, in order.
  defp give_due(core) do
    case :queue.out(core.due) do
      {{:value, {_seq, :parts}}, _rest} -> core
      {{:value, {seq, payload}}, rest} -> give_due(give(%{core | due: rest}, seq, payload))
      {:empty, _} -> core
    end
  end

  # Handed to the inbox. With nothing before it there, it is handled from
  # now.
  defp give(core, seq, payload) do
    core = if core.receiving.handled + 1 == seq, do: start_clock(core, seq), else: core
    core = %{core | handed: seq}

    case payload do
      :skip -> emit(core, {:inbox, {:skip, seq}})
      bytes -> emit(core, {:inbox, {:cast, seq, bytes}})
    end
  end

  # The last part of a message has come.
  defp whole(core, :drop, _bytes), do: {:ok, core}

  # A call is run now, unless it was cancelled, or the connection's end
  # stopped it, while its parts came.
  defp whole(core, {:call, handler, ref, left}, bytes) do
    core = %{core | bodiless: Map.delete(core.bodiless, handler)}

    if Running.running?(core.running, handler),
      do: {:ok, start(core, handler, ref, Codec.named(bytes), bytes, left)},
      else: {:ok, core}
  end

  # A cast is handed on in its turn, and the casts that waited for it.
  defp whole(core, {:cast, seq}, bytes) do
    {{:value, {^seq, :parts}}, rest} = :queue.out(core.due)
    payload = if core.handler == nil, do: :skip, else: bytes
    {:ok, give_due(%{core | due: :queue.in_r({seq, payload}, rest)})}
  end

  # A reply goes to its caller as one that came whole does.
  defp whole(core, {:reply, ref}, bytes), do: arrived({:reply, ref, bytes}, core, 0)

  # ---- streams: helpers ----

  # A stream opened by this side, for what `bytes` says: `frame` makes the
  # frame that asks for it, of its id and its window. `since` is the first
  # revision that has that frame.
  defp open_stream(core, {caller, _tag} = from, bytes, by, now, since, frame) do
    cond do
      core.revision < since ->
        reply(core, from, {:error, :unsupported})

      by != :infinity and by <= now ->
        reply(core, from, {:error, :timeout})

      true ->
        size = byte_size(Codec.encode(frame.(Streams.max_id(), Streams.max_window())))

        with {:ok, id, streams} <- Streams.next(core.streams),
             :ok <- fits(core, size),
             true <- Outbox.room?(core.outbox, size) do
          window = streams.window
          timed? = by != :infinity

          stream = %{
            Streams.stream(:opening, Codec.named(bytes), window, 0, now)
            | opener: {from, timed?},
              opened_with: kept(bytes),
              owner: caller
          }

          core = %{core | streams: Streams.put(streams, id, stream)}
          # Its caller owns it: one that goes before the answer comes
          # leaves a stream no one holds, which is reset.
          core = emit(core, {:monitor, owner(core, id), caller})

          core =
            if timed?,
              do: emit(core, {:start_timer, stream_timer(core, :open, id), by - now}),
              else: core

          send_frame(core, frame.(id, window))
        else
          {:error, :busy} -> busy(core, from, :stream, :max_streams)
          {:error, :too_big} -> reply(core, from, {:error, {:invalid, :too_big}})
          false -> busy(core, from, :stream, :max_send_queue_bytes)
        end
    end
  end

  # A stream this side's caller holds, on the connection it came from.
  defp mine(%{conn: conn} = core, id, conn) do
    case Streams.which(core.streams, id) do
      {:open, %{phase: :open} = stream} -> {:ok, stream}
      {:open, _not_yet} -> {:error, :closed}
      _over -> {:error, Streams.why(core.streams, id)}
    end
  end

  defp mine(_core, _id, _conn), do: {:error, :disconnected}

  defp get_stream(core, id) do
    {:open, stream} = Streams.which(core.streams, id)
    stream
  end

  defp put_stream(core, id, stream), do: %{core | streams: Streams.put(core.streams, id, stream)}

  defp kept(open) when byte_size(open) <= @kept_open, do: open
  defp kept(_open), do: nil

  # The tags of a stream's owner's monitor and of its timers, which name
  # the connection: ids start again on the next.
  defp owner(core, id), do: {:stream_owner, core.conn, id}
  defp stream_timer(core, what, id), do: {:stream_timeout, core.conn, what, id}

  # `left`: how long it waits, or false for as long as it takes. From
  # `now` it waits for credit, if it has none.
  defp wait_to_send(core, id, stream, from, bytes, left, now) do
    core =
      if left, do: emit(core, {:start_timer, stream_timer(core, :send, id), left}), else: core

    stream = Streams.starved(%{stream | sender: {from, bytes, left != false}, starved: nil}, now)
    put_stream(core, id, stream)
  end

  # Every sender waiting, a frame each in turn, while it has credit and
  # the writer holds less than half of `max_send_queue_bytes:` (the other
  # half is for calls and casts). The writer saying it wrote more, and
  # credit from the other side, start it again. `at` is when, for a
  # sender left with no credit.
  defp pump(core, at) do
    waiting =
      for {id, %{sender: {_, _, _}, credit: credit}} <- Streams.all(core.streams),
          credit > 0,
          do: id

    pump(core, waiting, false, at)
  end

  defp pump(core, [], false, _at), do: core
  defp pump(core, [], true, at), do: pump(core, at)

  defp pump(core, [id | rest], _moved, at) do
    if room_for_streams?(core) do
      stream = get_stream(core, id)
      {from, bytes, timed?} = stream.sender
      {now, more, stream} = Streams.spend(stream, bytes, chunk(core), at)
      head = bytes_head(id, byte_size(now))
      core = push_lane(core, id, [head, now], byte_size(head) + byte_size(now))

      if more == "" do
        core =
          if timed?, do: emit(core, {:cancel_timer, stream_timer(core, :send, id)}), else: core

        core
        |> put_stream(id, %{stream | sender: nil})
        |> reply(from, :ok)
        |> pump(rest, true, at)
      else
        core |> put_stream(id, %{stream | sender: {from, more, timed?}}) |> pump(rest, true, at)
      end
    else
      core
    end
  end

  defp room_for_streams?(%{outbox: nil}), do: false

  defp room_for_streams?(%{outbox: outbox}),
    do: Outbox.pending(outbox) < div(outbox.limit, 2)

  # A frame of a stream's bytes holds at most 64 KB, and fits what the
  # other side reads.
  defp chunk(core), do: min(@stream_frame, max(1, core.their_frame - 32))

  @doc """
  The bytes before a stream's `n` bytes in their frame: `{:bytes, id,
  bytes}` as ETF, written by hand so the bytes are not copied into it.
  """
  @spec bytes_head(pos_integer(), non_neg_integer()) :: binary()
  def bytes_head(id, n) when id < 256, do: <<131, 104, 3, 119, 5, "bytes", 97, id, 109, n::32>>
  def bytes_head(id, n), do: <<131, 104, 3, 119, 5, "bytes", 98, id::32, 109, n::32>>

  # What has come goes to the reader waiting for it, if one is.
  defp wake(core, id, stream) do
    case stream.reader do
      {from, timed?} ->
        core =
          if timed?, do: emit(core, {:cancel_timer, stream_timer(core, :recv, id)}), else: core

        deliver(core, id, %{stream | reader: nil}, from)

      nil ->
        put_stream(core, id, stream)
    end
  end

  # A read, answered: whatever has come, all of it (and credit for it,
  # once half the window is read); else the end, or the reset.
  defp deliver(core, id, stream, from) do
    cond do
      stream.unread_bytes > 0 ->
        {data, stream, credit} = Streams.take(stream)
        core = core |> put_stream(id, stream) |> reply(from, {:ok, data})

        core =
          if credit != nil and stream.in == :open and stream.reset == nil,
            do: send_frame(core, {:credit, id, credit}),
            else: core

        settle(core, id)

      stream.in == :ended ->
        core |> put_stream(id, %{stream | in: :done}) |> reply(from, :eof) |> settle(id)

      stream.in == :done ->
        core |> put_stream(id, stream) |> reply(from, {:error, :closed})

      true ->
        core
        |> put_stream(id, stream)
        |> reply(from, {:error, {:reset, {:said, stream.reset}}})
        |> settle(id)
    end
  end

  # A stream that is done is let go: both directions ended and all of it
  # read, or reset by the other side and all that came before read.
  defp settle(core, id) do
    case Streams.which(core.streams, id) do
      {:open, %{reset: reset, unread_bytes: 0, in: into} = stream}
      when reset != nil and into != :ended ->
        core
        |> answer_all(id, stream, {:error, {:reset, {:said, reset}}})
        |> remove_stream(id, :remote_reset)

      {:open, %{out: :ended, in: :done, unread_bytes: 0, reset: nil} = stream} ->
        core |> answer_all(id, stream, {:error, :closed}) |> remove_stream(id, :normal)

      _ ->
        core
    end
  end

  defp end_out(core, id, stream),
    do: core |> push_frame(id, {:end, id}) |> put_stream(id, %{stream | out: :ended})

  defp answer_sender(core, id, %{sender: {from, _bytes, timed?}} = stream, answer) do
    core = if timed?, do: emit(core, {:cancel_timer, stream_timer(core, :send, id)}), else: core
    {reply(core, from, answer), %{stream | sender: nil}}
  end

  defp answer_sender(core, _id, stream, _answer), do: {core, stream}

  defp answer_reader(core, id, %{reader: {from, timed?}} = stream, answer) do
    core = if timed?, do: emit(core, {:cancel_timer, stream_timer(core, :recv, id)}), else: core
    {reply(core, from, answer), %{stream | reader: nil}}
  end

  defp answer_reader(core, _id, stream, _answer), do: {core, stream}

  defp answer_all(core, id, stream, answer) do
    {core, stream} = answer_sender(core, id, stream, answer)
    {core, stream} = answer_reader(core, id, stream, answer)
    put_stream(core, id, stream)
  end

  # Reset by this side (its owner, its owner's end, or a send that timed
  # out): whoever waits on it is told it is closed, the other side is
  # told why, after the bytes sent before, and its owner is told only if
  # `tell?`.
  defp reset_here(core, id, stream, reason, why, tell?) do
    core = core |> answer_all(id, stream, {:error, :closed}) |> was_reset(id)
    stream = get_stream(core, id)
    core = push_frame(core, id, {:reset, id, reason})

    core =
      if tell? and stream.owner,
        do: emit(core, {:stream_tell, stream.owner, core.conn, id, {:closed, why}}),
        else: core

    remove(core, id, stream, why)
  end

  # Reset by either side: this side's handler of it, if that still runs,
  # is stopped if it does so for long. Counted from the first reset, read
  # or not.
  defp was_reset(core, id) do
    case get_stream(core, id) do
      %{handler: handler, reset?: false} = stream ->
        core = put_stream(core, id, %{stream | reset?: true})

        if handler,
          do:
            emit(core, {:start_timer, stream_timer(core, :handler, id), core.streams.handler_ms}),
          else: core

      _ ->
        core
    end
  end

  # No handler runs for it any more, or none that does anything.
  defp handled(core, id),
    do: %{core | streams: Streams.handler_ended(core.streams, {core.conn, id})}

  # This side's handler, or this side itself (no handler, `max_streams`
  # open), refuses a stream the other side opened. A handler that refused
  # has done all it does.
  defp refuse_stream(core, id, reason, name) do
    core = core |> send_frame({:refuse, id, reason}) |> telemetry(:refused, [:stream, name])

    case Streams.which(core.streams, id) do
      {:open, stream} -> core |> handled(id) |> remove(id, stream, nil)
      _ -> core
    end
  end

  defp remove_stream(core, id, reason), do: remove(core, id, get_stream(core, id), reason)

  # Over: calls on it from now on are told it is closed, or that the
  # other side reset it. `reason` is what telemetry says of a stream that
  # was open (nil: no event).
  defp remove(core, id, stream, reason) do
    why = if stream.reset, do: {:reset, {:said, stream.reset}}, else: :closed

    core =
      core
      |> emit({:demonitor, owner(core, id)})
      |> emit({:stream_gone, core.conn, id})

    core =
      if reason != nil and stream.phase == :open,
        do:
          telemetry(core, :stream_close, [
            id,
            stream.open,
            stream.side,
            stream.at,
            stream.bytes_in,
            stream.bytes_out,
            reason
          ]),
        else: core

    %{core | streams: Streams.delete(core.streams, id, why)}
  end

  # A stream's frame that goes after its bytes (`{:end, id}`, `{:reset,
  # id, reason}`), in its turn with them (Tether.Peer.Writer).
  defp push_frame(core, id, envelope) do
    bytes = Codec.encode(envelope)
    push_lane(core, id, bytes, byte_size(bytes))
  end

  defp push_lane(%{writer: true, outbox: outbox} = core, id, data, size) do
    outbox = Outbox.queued(outbox, size)

    core =
      emit(
        %{core | outbox: outbox, bytes_out: core.bytes_out + size},
        {:send_stream, id, data, size}
      )

    if Outbox.over?(outbox), do: emit(core, :outbox_over), else: core
  end

  defp push_lane(core, _id, _data, _size), do: core

  # The connection has ended, and every stream on it: an open still
  # waiting is :interrupted, whoever waits on one is told :disconnected,
  # and so is its owner, once; this side's handlers of the other side's
  # streams are stopped, as its call handlers are, and those of streams
  # that were reset before. One whose stream had ended well goes on, and
  # has its place on the next connection.
  defp end_streams(core) do
    core =
      :lists.foldl(
        fn {id, stream}, core ->
          core =
            case stream.opener do
              {from, timed?} ->
                core =
                  if timed?,
                    do: emit(core, {:cancel_timer, stream_timer(core, :open, id)}),
                    else: core

                reply(core, from, {:error, :interrupted})

              nil ->
                core
            end

          {core, stream} = answer_sender(core, id, stream, {:error, :disconnected})
          {core, stream} = answer_reader(core, id, stream, {:error, :disconnected})

          core =
            if stream.phase == :open and stream.owner,
              do:
                emit(
                  core,
                  {:stream_tell, stream.owner, core.conn, id, {:closed, :disconnected}}
                ),
              else: core

          core
          |> emit({:kill_stream_handler, core.conn, id})
          |> handled(id)
          |> remove(id, stream, :disconnected)
        end,
        core,
        Streams.all(core.streams)
      )

    core =
      :lists.foldl(
        fn {conn, id}, core -> emit(core, {:kill_stream_handler, conn, id}) end,
        core,
        Streams.stopping(core.streams)
      )

    %{core | streams: Streams.again(core.streams)}
  end

  # ---- the life of a connection ----

  defp dial(core), do: emit(%{core | dialing: true}, :dial)

  # The handshake is done, and the link is this peer's: it comes up once
  # the link is ready to read (`:arm`, answered `{:armed, now}`).
  defp linked(core, done) do
    emit(
      %{
        core
        | link: true,
          conn: core.conn + 1,
          dial_error: nil,
          version: done.version,
          revision: done.revision,
          their_hello: done.their_hello,
          their_frame: done.max_frame_bytes,
          sending: sender(core, done.window)
      },
      :arm
    )
  end

  defp went_up(core, now) do
    core = emit(core, :open)

    %{
      core
      | status: :up,
        up_at: now,
        last_heard: now,
        writer: true,
        outbox: Outbox.new(core.limits.max_send_queue),
        receiving: Casts.receiver(core.limits.max_casts, core.limits.max_cast_bytes),
        parts: :queue.new(),
        due: :queue.new(),
        handed: 0,
        bodiless: %{},
        streams: Streams.again(core.streams),
        refusals: 0,
        failures: 0,
        warned: nil,
        bytes_in: 0,
        bytes_out: 0,
        pinged_at: nil,
        rtt: nil,
        unanswered: 0,
        answered_at: nil,
        pings: :queue.new()
    }
    |> here()
    |> tell(:up)
    |> telemetry(:connection, [:up, nil])
    |> streams_up()
  end

  # Streams waiting for this connection to be made again can be carried on.
  defp streams_up(%{revision: revision} = core) when revision >= @kept_streams,
    do: emit(core, {:streams_up, core.conn})

  defp streams_up(core), do: core

  # The first frame a client sends on a connection: it has the server's
  # :ready, and is there. Only then does the server take its id from
  # whoever held it.
  defp here(%{role: :client} = core), do: send_frame(core, :here)
  defp here(core), do: core

  # An arriving server that does not arrive: closed, with no one evicted
  # and no one told but :telemetry.
  defp turned_away(core, reason),
    do: core |> telemetry(:refused, [:hello, reason]) |> down(reason)

  # A refusal that will be the same at every dial, and what to say of it.
  # The sentences are made here, from what this side knows: nothing the
  # other end wrote is shown as text but numbers.
  defp lasting({:no_common_revision, _theirs, hint}, _core), do: {:no_common_revision, hint}
  defp lasting({:no_common_version, _theirs, hint}, _core), do: {:no_common_version, hint}

  defp lasting({:refused, :wrong_protocol}, core),
    do: {:wrong_protocol, "the server does not speak the protocol #{inspect(core.name)}"}

  # Said of how this side was configured: a side with no secret proves
  # nothing in the handshake, so it is not told to check one.
  defp lasting({:refused, :not_allowed}, %{secret: true}),
    do:
      {:not_allowed,
       "the server did not accept this side's proof, or its authenticate: refused " <>
         "this side's hello. Check the secret, and what the server's authenticate: expects"}

  defp lasting({:refused, :not_allowed}, _core),
    do:
      {:not_allowed,
       "the server's authenticate: refused this side's hello, or the server expects a " <>
         "secret: and this side has none. Check what the server expects"}

  defp lasting({:refused, :not_a_term}, _core),
    do:
      {:hello_not_understood,
       "the server could not decode this side's hello. Most often it names an atom " <>
         "the server's code has never loaded: the server is the older. Upgrade it, " <>
         "or say that value as a string"}

  defp lasting(:hello_not_understood, _core),
    do:
      {:hello_not_understood,
       "this side could not decode the server's hello. Most often it names an atom " <>
         "this side's code has never loaded: this side is the older. Upgrade it"}

  defp lasting(_reason, _core), do: nil

  defp retry(core) do
    {min, max} = core.limits.backoff
    {rand, seed} = :rand.uniform_s(core.rand)
    # Counted from 1, so the first wait after a drop is already spread
    # from `min` to twice it: clients that lost the same server at once
    # do not all come back after exactly `min`.
    wait = Backoff.wait(core.attempt + 1, min, max, rand)
    emit(%{core | attempt: core.attempt + 1, rand: seed}, {:start_timer, :connect, wait})
  end

  defp down(core, reason, after_down \\ :exit) do
    linger? = after_down == :linger
    # A connection replaced lingers with its link and its writer, which
    # gets :replaced out; any other end closes the one and stops the
    # other with whatever it still held.
    core = if core.link and not linger?, do: emit(core, :close), else: core
    core = if core.status == :up, do: emit(core, :kill_inbox), else: core
    writer = linger? and core.writer
    core = if core.writer and not writer, do: emit(core, :kill_writer), else: core
    core = stop_handlers(core)
    core = interrupt(core)
    core = end_streams(core)

    # A client told it was replaced backs off: another run holds its
    # identity now, and fighting it back would only swap them forever.
    status = if core.role == :client and reason == :replaced, do: :replaced, else: :down

    # Wherever it was: a dial under way is stopped, or it would come up
    # at once.
    core =
      if status == :replaced and core.dialing,
        do: emit(%{core | dialing: false}, :kill_connector),
        else: core

    core =
      if core.status == :up do
        %{core | last_down: reason}
        |> log(:debug, "tether: #{core.name}: connection ended: #{inspect(reason)}")
        |> hand_back()
        |> tell(status)
        |> telemetry(:connection, [status, reason])
      else
        core
      end

    # Calls still being answered were asked on that connection; their
    # answers have nowhere to go, so their handlers are stopped. Left
    # running, a client could reconnect and start max_calls more, again
    # and again. Forgetting them also means an answer that slips out is
    # dropped, not sent on the next connection, where its ref could match
    # a different call.
    core = stop_clock(core)

    core = %{
      core
      | status: status,
        up_at: nil,
        link: linger? and core.link,
        arriving: false,
        # An arriving server's deadline was for its :here.
        deadline: core.deadline and not core.arriving,
        awaiting: nil,
        running: Running.new(core.running.limit),
        running_bytes: 0,
        pinged_at: nil,
        unanswered: 0,
        cast_clock: nil,
        writer: writer,
        outbox: if(writer, do: core.outbox),
        sending: nil,
        receiving: nil,
        parts: :queue.new(),
        due: :queue.new(),
        bodiless: %{},
        syncs: %{},
        version: nil,
        revision: nil
    }

    case {core.role, status} do
      {:client, _} -> retry(core)
      {:server, _} when linger? -> core
      {:server, _} -> emit(core, :stop_soon)
    end
  end

  # This peer was replaced by a newer connection under its id: the client
  # is told so, under proof, and the connection ends.
  #
  # The client neither stops nor fights back. It waits, as after any
  # drop (each wait longer, up to backoff's max), and dials again as the
  # same run. While the id is held, and for the grace after it goes, the
  # listener turns that run away (`Tether.Listener.Registry`), and it
  # waits again: so a stale duplicate of a machine stands by instead of
  # evicting the live one, and takes over once the live one has gone; the
  # old release in a rolling deploy waits quietly until it is stopped; and
  # a client whose id was claimed by someone else gets it back when they
  # leave, without a restart.
  defp replaced(%{status: :up, role: :server} = core) do
    core
    |> log(
      :debug,
      "tether: #{core.name}: replaced by a newer connection from #{inspect(core.id)}"
    )
    |> Map.put(:awaiting, :prove)
    |> emit(:prove_replaced)
  end

  # Told again while it lingers: it is already saying so.
  defp replaced(%{lingering: true} = core), do: core

  # A client waiting to dial again keeps the wait it has; its watchers
  # hear it was replaced, once.
  defp replaced(%{role: :client, status: :replaced, dialing: false, link: false} = core),
    do: core

  defp replaced(%{role: :client, status: :down, dialing: false, link: false} = core) do
    %{core | status: :replaced}
    |> tell(:replaced)
    |> telemetry(:connection, [:replaced, :replaced])
  end

  # A client that is not up (dialing, or its link coming up): down/2
  # tells only of a connection that was up, but its watchers must hear
  # it.
  defp replaced(%{role: :client, status: :down} = core) do
    core
    |> down(:replaced)
    |> tell(:replaced)
    |> telemetry(:connection, [:replaced, :replaced])
  end

  defp replaced(core), do: down(core, :replaced)

  defp stop(core, reason), do: emit(core, {:stop, reason})

  defp orderly?(reason), do: reason in [:normal, :shutdown] or match?({:shutdown, _}, reason)

  # The end. Stopped in order, the writer gets what it holds out
  # (:replaced, for one that lingers), within a bound. Calls this side
  # still waits on were handed to the writer, so the other side may have
  # run them: each is told :interrupted, as when a connection drops.
  defp finish(core, reason) do
    core =
      if orderly?(reason) and core.writer,
        do: emit(core, {:flush, core.limits.flush}),
        else: core

    core = interrupt(core)
    core = end_streams(core)

    core =
      if core.status == :up do
        %{core | last_down: reason}
        |> hand_back()
        |> tell(:down)
        |> telemetry(:connection, [:down, reason])
        |> emit(:kill_inbox)
      else
        core
      end

    core = stop_handlers(core)
    core = if core.link, do: emit(core, :close), else: core
    core = if core.writer, do: emit(core, :kill_writer), else: core

    %{
      core
      | stopped: true,
        status: :down,
        arriving: false,
        deadline: false,
        awaiting: nil,
        link: false,
        writer: false,
        outbox: nil,
        sending: nil,
        receiving: nil,
        parts: :queue.new(),
        due: :queue.new(),
        bodiless: %{},
        cast_clock: nil,
        running: Running.new(core.running.limit),
        running_bytes: 0,
        syncs: %{}
    }
  end

  # Every call sent and never answered: the other side may have run it.
  # Each caller is told so, once.
  defp interrupt(core) do
    {waiting, calls} = Calls.ended(core.calls)

    :lists.foldl(
      fn {ref, who, {from, name, timed?, started}}, core ->
        core = if timed?, do: emit(core, {:cancel_timer, {:call_timeout, ref}}), else: core

        core
        |> emit({:demonitor, who})
        |> reply(from, {:error, :interrupted})
        |> telemetry(:call, [name, ref, started, {:error, :interrupted}])
      end,
      %{core | calls: calls},
      waiting
    )
  end

  defp stop_handlers(core) do
    :lists.foldl(
      fn {handler, _}, core ->
        core |> stop_deadline(handler) |> emit({:kill_handler, handler})
      end,
      core,
      Running.handlers(core.running)
    )
  end

  # A handler of the other side's call, started with its deadline.
  defp run(core, ref, name, message, left, size) do
    {core, handler} = take(core, ref, name, left, size)
    start(core, handler, ref, name, message, left)
  end

  # The call's slot and bytes, under the next handler's number.
  defp take(core, ref, name, left, size) do
    handler = core.next_handler
    # Its caller is told at the deadline only if it is this side's: at
    # its own, it has stopped waiting.
    tell? = left == nil or core.limits.call_timeout < left

    {%{
       core
       | next_handler: handler + 1,
         running_bytes: core.running_bytes + size,
         running: Running.start(core.running, ref, handler, {name, tell?, size})
     }, handler}
  end

  defp start(core, handler, ref, name, message, left) do
    core = emit(core, {:start_handler, handler, ref, name, message})
    limit = core.limits.call_timeout
    deadline = if left == nil, do: limit, else: min(left, limit)
    emit(core, {:start_timer, {:handler_timeout, handler}, deadline})
  end

  # A call this side ran, or stopped, is out of `running`: its bytes too.
  defp ran(core, {_name, _tell?, size}), do: %{core | running_bytes: core.running_bytes - size}

  # The other side's call is turned away at `limit`: its caller is told
  # `{:remote, :busy}`.
  defp turned_away_busy(core, ref, limit) do
    core |> send_frame({:fail, ref, :busy}) |> telemetry(:busy, [:call_in, limit])
  end

  # This side's call, cast or sync was not sent, at `limit`.
  defp busy(core, from, what, limit),
    do: core |> reply(from, {:error, :busy}) |> telemetry(:busy, [what, limit])

  # One whose message is still coming in parts has no deadline yet.
  defp stop_deadline(core, handler) when is_map_key(core.bodiless, handler), do: core
  defp stop_deadline(core, handler), do: emit(core, {:cancel_timer, {:handler_timeout, handler}})

  # A call this side made that no one waits for now: the other side is
  # told, and stops its handler.
  defp cancel_call(%{status: :up} = core, ref), do: send_frame(core, {:cancel, ref})
  defp cancel_call(core, _ref), do: core

  defp start_clock(core, seq) do
    clock = core.next_clock

    emit(
      %{core | next_clock: clock + 1, cast_clock: {seq, clock}},
      {:start_timer, {:cast_timeout, clock}, core.limits.cast_timeout}
    )
  end

  defp stop_clock(%{cast_clock: {_seq, clock}} = core),
    do: emit(core, {:cancel_timer, {:cast_timeout, clock}})

  defp stop_clock(core), do: core

  # A handler of this side's failed: the first time on a connection it is
  # logged in full, and every time it is a telemetry event. The other side
  # decides how often that is, as with refused/3.
  defp complain(core, nil), do: core

  # No clause of the handler's matched the message: it was not understood,
  # which is the other side's doing and no failure of this side's. Counted
  # and logged as any message refused.
  defp complain(core, {what, _name, :not_understood, _detail}),
    do: refused(core, what, :not_understood)

  # What came could not be decoded, or was not plain data, where it was
  # decoded (`Tether.Codec.payload/1`, in the handler's process or the
  # inbox): refused, as the other side's doing.
  defp complain(core, {what, _name, :refused, reason}), do: refused(core, what, reason)

  defp complain(core, {what, name, why, detail}) do
    core =
      if core.failures == 0 do
        text =
          case why do
            :bad_reply ->
              "#{shown(name)} gave a reply that is not plain data: #{inspect(detail)}"

            :raised ->
              {kind, reason, stack} = detail
              "#{shown(name)} raised: " <> Exception.format(kind, reason, stack)
          end

        log(
          core,
          :error,
          "tether: #{inspect(core.handler)}: #{text}" <>
            "\n(any more failures on this connection are telemetry events, not logged)"
        )
      else
        core
      end

    core = telemetry(core, :failed, [what, name, why])
    %{core | failures: core.failures + 1}
  end

  # A message as a log names it: by its name, when it has one
  # (`Tether.Codec.name/1`).
  defp shown(nil), do: "a message"
  defp shown(name), do: Atom.to_string(name)

  # A message this side won't take. The other side decides how many
  # of these there are, so only the first on a connection is logged; each
  # one is a telemetry event.
  defp refused(core, what, reason) do
    core =
      if core.refusals == 0,
        do:
          log(
            core,
            :warning,
            "tether: #{core.name}: refused a #{what}: #{inspect(reason)} " <>
              "(any more on this connection are telemetry events, not logged)"
          ),
        else: core

    core = telemetry(core, :refused, [what, reason])
    %{core | refusals: core.refusals + 1}
  end

  # The other side has handled our casts up to `n`: they are let go, and
  # whoever waited on them (sync/2) is told.
  defp acknowledged(core, n) do
    with {:ok, sending} <- Casts.acked(core.sending, n) do
      {done, waiting} = Map.split_with(core.syncs, fn {_id, {_from, seq, _}} -> seq <= n end)
      {:ok, answer_syncs(%{core | sending: sending, syncs: waiting}, done, :ok)}
    end
  end

  defp answer_syncs(core, syncs, answer) do
    :lists.foldl(
      fn {id, {from, _seq, timed?}}, core ->
        core = if timed?, do: emit(core, {:cancel_timer, {:sync_timeout, id}}), else: core
        core |> emit({:demonitor, {:sync, id}}) |> reply(from, answer)
      end,
      core,
      :lists.sort(:maps.to_list(syncs))
    )
  end

  # A cast this side sent, from the frame it went as, or its message.
  defp read_back({:message, bytes}) do
    {:ok, message} = Codec.decode(bytes)
    message
  end

  defp read_back(frame) do
    {:ok, {:cast, _seq, bytes}} = Codec.decode(frame)
    {:ok, message} = Codec.decode(bytes)
    message
  end

  # A pong answers the oldest ping not yet answered: they come one for
  # one, in order. One for no ping is nothing. A heartbeat's says the
  # round trip, the time queued behind other frames, each way, included; a
  # mark's is for the writer.
  defp ponged(core) do
    case :queue.out(core.pings) do
      {:empty, _} ->
        core

      {{:value, {:mark, bytes_in}}, pings} ->
        emit(
          %{core | pings: pings, answered_at: core.last_heard},
          {:landed, core.bytes_in - bytes_in}
        )

      {{:value, :beat}, pings} ->
        core = %{
          core
          | pings: pings,
            unanswered: core.unanswered - 1,
            answered_at: core.last_heard
        }

        case core.pinged_at do
          nil -> core
          at -> %{core | rtt: core.last_heard - at, pinged_at: nil}
        end
    end
  end

  defp ping(core, what), do: beat(%{core | pings: :queue.in(what, core.pings)}, :ping)

  # On each heartbeat of a connection that is up: what it holds now.
  defp stats(core, now), do: telemetry(core, :stats, [info(core, now)])

  defp beat(core, kind) do
    {handled, receiving} = Casts.heartbeat(core.receiving)
    send_frame(%{core | receiving: receiving}, {kind, core.sending.next, handled})
  end

  # The connection is ending. Every cast sent on it and not acknowledged
  # is given to whoever watches, oldest first: the other side may have
  # handled any of them, and it is for the application to say them again
  # or not. Those waiting on them are told too.
  defp hand_back(%{sending: nil} = core), do: core

  defp hand_back(core) do
    core = answer_syncs(core, core.syncs, {:error, :interrupted})

    # Kept as the frames they went as (on({:request, _, {:cast, ...}})):
    # each is read back, as this side wrote it.
    case Casts.unacknowledged(core.sending) do
      [] ->
        core

      frames ->
        casts = :lists.map(&read_back/1, frames)

        core |> tell({:unacknowledged, casts}) |> telemetry(:unacknowledged, [length(casts)])
    end
  end

  # ---- helpers ----

  # This side's casts keep within what the other side said it holds, and
  # within this side's own limits, whatever the other side said.
  defp sender(core, {count, bytes}),
    do: Casts.sender(min(count, core.limits.max_casts), min(bytes, core.limits.max_cast_bytes))

  defp send_frame(core, envelope), do: push(core, envelope, Codec.encode(envelope))

  # A call, a cast or a reply, as it goes: `{envelope, frame, message in
  # parts or nil, size}`. A message longer than @part goes in parts: the
  # frame says its length where the message would be, and it follows. Its
  # size is that frame's and the message's: what the other side's
  # `max_frame`, the cast window, `max_call_bytes:` and the send queue
  # hold it to, as they would the frame it would have been.
  defp framed({:call, ref, bytes, left}) when byte_size(bytes) > @part,
    do: in_parts({:call, ref, byte_size(bytes), left}, bytes)

  defp framed({kind, n, bytes}) when kind in [:cast, :reply] and byte_size(bytes) > @part,
    do: in_parts({kind, n, byte_size(bytes)}, bytes)

  defp framed(envelope) do
    frame = Codec.encode(envelope)
    {envelope, frame, nil, byte_size(frame)}
  end

  defp in_parts(envelope, bytes) do
    frame = Codec.encode(envelope)
    {envelope, frame, bytes, byte_size(frame) + byte_size(bytes)}
  end

  # Whether a frame of `size` bytes is one the other side reads: it said
  # its largest in the handshake.
  defp fits(%{their_frame: most}, size) when is_integer(most) and size > most,
    do: {:error, :too_big}

  defp fits(_core, _size), do: :ok

  # A handler's answer to a call. A reply bigger than any frame its
  # caller reads would close the connection there: the caller is told the
  # reply was a bad one instead, and this side's log says why, once a
  # connection.
  defp answer(core, {:reply, ref, bytes} = envelope) when is_binary(bytes) do
    {envelope, frame, body, size} = framed(envelope)

    case fits(core, size) do
      :ok ->
        push(core, envelope, frame, body, size)

      {:error, :too_big} ->
        core = send_frame(core, {:fail, ref, :bad_reply})

        core =
          if core.failures == 0 do
            log(
              core,
              :error,
              "tether: #{inspect(core.handler)}: a reply of #{size} bytes is more " <>
                "than the other side reads in a frame (its max_frame_bytes: " <>
                "#{core.their_frame}); its caller is told :bad_reply" <>
                "\n(any more failures on this connection are not logged)"
            )
          else
            core
          end

        %{core | failures: core.failures + 1}
    end
  end

  defp answer(core, {:fail, _ref, _reason} = envelope), do: send_frame(core, envelope)

  # Handed to the writer, in the order made: what is on the wire is in the
  # order the peer made it (casts are numbered, and a heartbeat counts
  # them). Queued whatever the limit: a call or cast asks room?/2 first;
  # what must go anyway, past twice the limit, ends the connection.
  #
  # A message in parts is handed over whole, after the frame that says
  # so: the writer sends the frame in its turn and the parts after it, and
  # frames handed over later go between them. Its size counts all of it.
  defp push(core, envelope, bytes), do: push(core, envelope, bytes, nil, byte_size(bytes))

  defp push(%{writer: true, outbox: outbox} = core, envelope, bytes, body, size) do
    outbox = Outbox.queued(outbox, size)
    effect = if body, do: {:send_parts, envelope, bytes, body}, else: {:send, envelope, bytes}
    core = emit(%{core | outbox: outbox, bytes_out: core.bytes_out + size}, effect)
    if Outbox.over?(outbox), do: emit(core, :outbox_over), else: core
  end

  defp push(core, _envelope, _bytes, _body, _size), do: core

  defp tell(core, what), do: emit(core, {:tell, Map.keys(core.watchers), what})

  defp reply(core, from, answer), do: emit(core, {:reply, from, answer})

  defp log(core, level, text), do: emit(core, {:log, level, text})

  # What an event says of the connection it is about, as it was when the
  # event happened: a connection that has ended has let go of its `version`.
  # `up_at` too, for how long a connection that ended was up.
  defp telemetry(core, event, args) do
    meta = %{
      name: core.name,
      role: core.role,
      id: core.id,
      version: core.version,
      revision: core.revision,
      up_at: core.up_at
    }

    emit(core, {:telemetry, event, meta, args})
  end

  # A number the other end sent, for a log line: it chose it, so one that
  # would not fit a line is not printed.
  defp number(n) when is_integer(n) and n >= 0 and n < 0x10000000000000000, do: n
  defp number(_), do: "(not a cast's number)"

  defp emit(core, effect), do: %{core | out: [effect | core.out]}
end
