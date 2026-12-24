defmodule Tether.Peer do
  @moduledoc false
  # One end of one connection: the process you `call`, `cast` and `watch`.
  #
  # A client peer dials, says hello, and when the connection drops dials
  # again, waiting longer each time with some randomness, for as long as it
  # runs. A server peer is started by `Tether.Listener` for each
  # connection it accepts, and ends when the connection does.
  #
  # ## What it decides, and what it does
  #
  # What a connection does when a frame arrives, a timer goes off, a caller
  # asks, the link drops or a handler ends is decided by a pure function,
  # `Tether.Peer.Core.handle/2`: the connection and an event in, the
  # connection and a list of effects out. This process is the shell around
  # it. It turns each message into an event, and does what the effects say,
  # in order: hand a frame to the writer, answer a caller, start or cancel
  # a timer, start or stop a handler, tell the watchers, close the link,
  # dial, log. It also keeps what only a process can: the socket, the
  # secret, and which timer, monitor and handler each of the core's names
  # stands for.
  #
  # Dialing and the handshake are not in the core. They need the socket
  # and the secret and may take as long as a dead network does, so each
  # runs in a process of its own, and the core hears only how it went.
  #
  # ## On the wire
  #
  # The handshake, its frames and its proofs are `Tether.Handshake`'s.
  # Once it is done:
  #
  #     client -> server   :here  (the first frame, and only then: the
  #                        client has its :ready and is there. Until the
  #                        server reads it, it is arriving: it holds no
  #                        id, has replaced no one, is not among the
  #                        listener's peers, and takes no other frame)
  #     either way         {:call, ref, message, left}  (left: ms its caller
  #                        waits still, a non-negative integer, or nil)
  #                        {:cancel, ref}  (its caller stopped waiting)
  #                        {:reply, ref, reply} | {:fail, ref, reason}
  #                        {:cast, seq, message}
  #                        (a message and a reply each as the bytes of
  #                        its own term: Tether.Codec.frame/1; one of
  #                        more than 64 KB as its length, and then:)
  #                        {:part, bytes}  (the next bytes of the oldest
  #                        message coming in parts; other frames go
  #                        between them: Tether.Peer.Writer)
  #                        {:ack, seq}
  #                        {:ping | :pong, sent, handled}
  #                        from revision 6, a stream (Tether.Stream, its
  #                        rules Tether.Streams, docs/wire.md):
  #                        {:open, id, open, window}
  #                        {:accept, id, window} | {:refuse, id, reason}
  #                        {:bytes, id, bytes}  (at most 64 KB; one stream's
  #                        go in order, others' between them)
  #                        {:credit, id, n}  {:end, id}  {:reset, id, reason}
  #     server -> client   {:replaced, proof} (another connection took this identity;
  #                        the client backs off and dials again as the same
  #                        run, which is refused :replaced while the id is
  #                        held, as is one that missed this; known
  #                        by `instance`, random for each run of a client:
  #                        {:refused, :replaced, proof}, believed only
  #                        under the server's proof)
  #
  # Every frame is checked (`Tether.Codec`). A frame that is not a term,
  # or not an envelope, ends the connection: a peer that sends one is broken
  # or hostile. A message or a reply is decoded and checked not here but
  # where it is used (a call's handler task, the inbox, the caller), so
  # this process frames bytes and keeps the books, and a big message holds
  # up no other. A call that is not plain data is answered
  # `{:fail, ref, :refused}`, and one no clause of this side's handler
  # matches, or whose bytes don't decode here (an atom this side never
  # loaded), `{:fail, ref, :not_understood}` (`Tether.Handler`); a cast
  # that is any of these is dropped, and the connection stays up. Only the
  # first refusal on a connection is logged, and only the first of this
  # side's handlers to fail on it; the rest are `:telemetry` events
  # (`Tether.Telemetry`): the other side decides how many there are.
  #
  # With a `secret:`, each side proves it holds it (see
  # `Tether.Handshake`). The server proves itself first, and the client's
  # hello goes only to a server that has. Over plain TCP, someone who can
  # sit in the middle can relay a handshake and then speak on the
  # connection: the proof says who was there when it opened, nothing after.
  # See docs/security.md.
  #
  # Calls are answered each in its own process, at most `max_calls` (100)
  # at once; past that `:busy`. Casts are handled one at a time, in order.
  # Each side says in the handshake how many casts (`max_casts`, 1,000) and
  # how many bytes of them as they come on the wire (`max_cast_bytes`,
  # 16 MB) it holds unhandled; a sender keeps within the smaller of that
  # and its own two limits (`Tether.Casts`), and is told `:busy` at
  # either, so an honest sender is never closed for sending too much. One
  # that sends past them is closed as `:overloaded` rather than letting
  # them pile up.
  #
  # A handler of the other side's call runs until its caller's time is up
  # (`left`), `call_handler_timeout:` (60 s) or a `{:cancel, ref}`, whichever
  # comes first, and is then stopped (`Tether.Running`); only at this
  # side's own limit is the caller told `{:fail, ref, :timeout}`. A cast
  # handler that runs past `cast_handler_timeout:` (60 s) ends the connection as
  # `:stuck`.
  #
  # ## Its processes
  #
  # Besides itself a peer runs a call handler per call, an inbox for
  # casts (`Tether.Peer.Inbox`), a writer (`Tether.Peer.Writer`, once
  # the connection is up: the peer never writes to the socket itself, see
  # `Tether.Outbox`), and a connector (a client, while it dials) or a
  # handshake (a server, until it is up). All of them are under one
  # supervisor of the peer's own (`Tether.Peer.Supervisor`), linked to
  # it, which none outlives:
  #
  #   * The supervisor's parent is the peer: however the peer ends, killed
  #     outright included, the supervisor ends too and kills every child,
  #     whether it traps exits or not (the connector and the handshake do,
  #     user code might). A supervisor that ends without the peer stops it.
  #   * Handlers, the connector and the handshake are tasks under its
  #     `Task.Supervisor`; the writer and the inbox are its children for
  #     as long as a connection is up. The peer monitors each, and what an
  #     end means is the core's to say: nothing is restarted.
  #   * `terminate/2` does what the core says (an orderly stop gives calls
  #     their grace and the writer its last frames), then stops the
  #     supervisor and waits: when a stop returns, nothing is left.
  #   * An `authenticate:` runs in a process of its own
  #     (`Tether.Callback`), which is linked to the connector or the
  #     handshake that runs it, and goes with it.
  #
  # On an orderly stop (`:normal`, `:shutdown`, `{:shutdown, _}`) calls
  # being answered are given `shutdown_grace_ms:` (5 s) to finish, and their
  # answers are sent; then whatever is left is killed. A connection that
  # drops kills its handlers at once: their answers have nowhere to go.
  #
  # A server's handshake (TLS, hello, proof, `authenticate:`, and the
  # client's `:here` after it) is held to `handshake_timeout:` (10 s) in
  # all, counted from when the connection was accepted; past it the
  # connection is closed.
  # Each side pings every `heartbeat_ms:` (15 s); nothing heard for
  # `dead_after_ms:` (45 s) and the connection is dead, noticed at the next
  # heartbeat, so within `dead_after_ms:` plus one `heartbeat_ms:`. Over a
  # link that streams (`Tether.Transport.stream/1`), bytes of a frame
  # still on its way count as heard, so a big frame on a slow link that is
  # moving is not taken for silence. A client that
  # loses its connection dials again after a wait (`Tether.Backoff`),
  # which starts again from the shortest once a connection has stayed up a
  # whole heartbeat. A peer idle for `hibernate_after:` (15 s) hibernates,
  # and one that handled a frame over 64 KB collects its garbage at once,
  # so neither holds a big frame it is done with. A watcher
  # (`Tether.watch/1`) hears the peer stop however it stops: one killed
  # outright is heard by the watch's own monitor, since nothing of the
  # peer's runs to say so.
  use GenServer
  require Logger

  alias Tether.{Codec, Handler, Handshake, Options, Running, Transport}
  alias Tether.Listener.Budget
  alias Tether.Peer.{Core, Inbox, Writer}
  alias Tether.Stream.Keepers
  alias Tether.Transport.Frames

  # How long a server's TLS handshake may take once accepted.
  @hello_ms 5_000
  # How long a server replaced under its id waits for the client to read
  # that it was, and close.
  @linger_ms 1_000
  # The size of a frame after which a peer collects its garbage at once.
  @big_frame 65_536
  # How long a stop waits for the writer to get the last frames out.
  @flush_ms 500

  # ---- starting ----

  @doc false
  # A client: its options checked here, in the caller, before anything
  # is started (Tether.Options).
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts) do
    options = Options.validate!(opts, :client)
    GenServer.start_link(__MODULE__, options, process(options))
  end

  @doc false
  # A listener's peer, with the listener's options, checked as it started.
  # A `secret:` given as a function or `{m, f, a}` is still that here, and
  # is called in init/1.
  @spec start_server(Options.t()) :: GenServer.on_start()
  def start_server(%Options{role: :server} = options),
    do: GenServer.start_link(__MODULE__, options, hibernate(options))

  defp process(options) do
    if options.name, do: [name: options.name] ++ hibernate(options), else: hibernate(options)
  end

  # An idle peer sheds what it no longer holds (a big frame it handled,
  # say) after `hibernate_after:`.
  defp hibernate(options), do: [hibernate_after: options.hibernate_after]

  @doc false
  @spec child_spec(keyword(), module()) :: Supervisor.child_spec()
  def child_spec(opts, module \\ __MODULE__) do
    # Checked now, in whoever builds the supervisor's children; the spec
    # holds the options as given, and start_link/1 checks them again.
    options = Options.validate!(opts, :client)

    %{
      id: options.id || module,
      start: {module, :start_link, [Options.given(opts)]},
      restart: :transient,
      # Its handlers' grace, and a little for itself.
      shutdown: shutdown(options)
    }
  end

  @doc false
  # How long a supervisor gives a peer to stop: its handlers' grace, and
  # a little for itself.
  @spec shutdown(Options.t()) :: pos_integer()
  def shutdown(options), do: options.shutdown_grace_ms + 1_000

  @impl true
  # Started by GenServer.start/3 itself, with options not yet checked:
  # checked here, and a mistake is the start's error.
  def init(opts) when is_list(opts), do: init(Options.validate!(opts, :client))

  def init(%Options{} = options) do
    # What `secret:` and `identity:` were given as is called here, in the
    # process that proves with them, and what it gives is checked. A
    # listener's peer shows the certificate its `identity:` gives now,
    # so one renewed since the listener started is shown.
    opts = Options.resolved!(options)

    role = opts.role

    core =
      Core.new(%{
        role: role,
        name: opts.protocol,
        secret: Handshake.secrets(opts) != [nil],
        handler: opts.handler,
        assigns: opts.assigns,
        now: now(),
        # The dice for the wait before a redial (Tether.Backoff).
        rand: :rand.seed_s(:exsss),
        max_waiting: opts.max_waiting,
        max_calls: opts.max_calls,
        max_call_bytes: opts.max_call_bytes,
        max_casts: opts.max_casts,
        max_cast_bytes: opts.max_cast_bytes,
        max_send_queue: opts.max_send_queue_bytes,
        call_timeout: opts.call_handler_timeout,
        cast_timeout: opts.cast_handler_timeout,
        heartbeat: opts.heartbeat_ms,
        dead_after: opts.dead_after_ms,
        backoff: opts.backoff_ms,
        shutdown_grace: opts.shutdown_grace_ms,
        handshake_timeout: opts.handshake_timeout,
        linger: @linger_ms,
        flush: @flush_ms,
        big_frame: @big_frame,
        max_frame: opts.max_frame_bytes,
        max_streams: opts.max_streams,
        stream_window: opts.stream_window_bytes
      })

    Process.flag(:trap_exit, true)
    # Its processes' supervisor, linked: it goes with this peer however
    # this peer goes, and this peer stops if it goes.
    {:ok, supervisor} = Tether.Peer.Supervisor.start_link()

    # What the connection decides is `core` (Tether.Peer.Core); the rest
    # is what this process holds to do as it says: the socket, its
    # processes, and which timer, monitor and handler each of the core's
    # tags stands for.
    state = %{
      core: core,
      # Orders the connections of one id by when each took it, as the
      # listener says when it registers this one (a client's peer has all
      # of its connections, and the connection's number orders those):
      # which of two is the newer, to what outlives them.
      took: System.unique_integer([:monotonic]),
      opts: opts,
      hello: opts.hello,
      # What this connection's handshake covered, for the one frame after
      # it that is proven: :replaced. And which secret it was proven with:
      # its place in `secret:` (a list may hold several), never the secret
      # itself.
      transcript: nil,
      secret: nil,
      # A server's: which run of its client this connection is from, as
      # the handshake proved it, for the listener when it registers.
      arrival: nil,
      # A server's: its request to the listener to be registered, until
      # the listener has answered it.
      registering: nil,
      transport: nil,
      # What `info/1` says of the link it has now: where the other end
      # is, and a TLS session's version and cipher, read once as it
      # comes (Tether.Transport.far/1, session/1).
      far: nil,
      session: nil,
      # A client's dial, and a server's handshake, each in a process of
      # its own.
      connector: nil,
      handshaker: nil,
      inbox: nil,
      # The connection's writer (Tether.Outbox counts what it holds).
      writer: nil,
      # Over a link that streams, what finds the frames in the bytes
      # (Tether.Transport.Frames); nil while frames come whole.
      frames: nil,
      supervisor: supervisor,
      tasks: Tether.Peer.Supervisor.tasks(supervisor),
      # The writer's and the inbox's ids under the supervisor.
      children: %{},
      # The casts handed to the inbox and not yet handled, oldest first,
      # with their names: the oldest is the one running.
      casting: :queue.new(),
      # Which run of this client a connection is from, so a listener can
      # turn away one it has replaced if it ever comes back.
      instance: :crypto.strong_rand_bytes(16),
      # The core's tags, and what each stands for here. A handler is a
      # task: `handlers` maps its monitor to the core's number for it,
      # `pids` that number to its process.
      timers: %{},
      monitors: %{},
      tags: %{},
      handlers: %{},
      pids: %{},
      # The bytes each handler holds of its listener's budget
      # (Tether.Listener.Budget); a client's peer has no budget.
      held: %{},
      # The handlers of the other side's streams: by monitor, the
      # connection and the stream's id; by those, the process; and the
      # window each stream holds of the listener's budget.
      stream_tasks: %{},
      stream_pids: %{},
      # Legs of kept streams given up before they were decided on, which
      # their keepers have not yet let go.
      letting_go: 0,
      # The monitor of a client's keepers, once it has any.
      keepers_ref: nil,
      stream_held: %{},
      # Events an effect gave rise to, taken once the effects are done;
      # and how the callback that is running is to return.
      next: [],
      stop: nil,
      collect: false
    }

    # Whoever watches this name (`Tether.watch/1`) watches this process
    # now: one started again by its supervisor is heard as the first was.
    Tether.Watch.arrived(if role == :client, do: opts.name)

    {:ok, state, {:continue, :start}}
  end

  # ---- the shell: an event in, its effects done ----

  defp step(state, event) do
    {core, effects} = Core.handle(state.core, event)
    state = Enum.reduce(effects, %{state | core: core}, &effect/2)

    case state.next do
      [] -> state
      events -> Enum.reduce(Enum.reverse(events), %{state | next: []}, &step(&2, &1))
    end
  end

  defp follow(state, event), do: %{state | next: [event | state.next]}

  defp done(%{stop: {reason}} = state), do: {:stop, reason, %{state | stop: nil}}

  # A big frame was handled: what it held goes now.
  defp done(%{collect: true} = state),
    do: {:noreply, %{state | collect: false}, {:continue, :collect}}

  defp done(state), do: {:noreply, state}

  # A timer of the core's went off: it is not held any more.
  defp fired(state, tag), do: %{state | timers: Map.delete(state.timers, tag)}

  # Handed to the writer, in the order made: the peer never writes to the
  # socket itself. A call goes with when its caller stops waiting, past
  # which the writer drops it rather than send it.
  defp effect({:send, envelope, bytes}, %{writer: writer} = state) when writer != nil do
    Writer.write(writer, bytes, deadline(envelope))
    state
  end

  defp effect({:send, _envelope, _bytes}, state), do: state

  # A message in parts: the frame that says so, then the message.
  defp effect({:send_parts, envelope, bytes, body}, %{writer: writer} = state)
       when writer != nil do
    Writer.parts(writer, bytes, body, deadline(envelope))
    state
  end

  defp effect({:send_parts, _envelope, _bytes, _body}, state), do: state

  # A stream's frame, in the stream's lane.
  defp effect({:send_stream, id, data, size}, %{writer: writer} = state) when writer != nil do
    Writer.stream(writer, id, data, size)
    state
  end

  defp effect({:send_stream, _id, _data, _size}, state), do: state

  # The next frame is the ping the writer asked for; and one it asked for
  # is answered.
  defp effect(:marked, %{writer: writer} = state) when writer != nil do
    Writer.marked(writer)
    state
  end

  defp effect(:marked, state), do: state

  defp effect({:landed, heard}, %{writer: writer} = state) when writer != nil do
    Writer.landed(writer, heard)
    state
  end

  defp effect({:landed, _heard}, state), do: state

  # Said to itself, so the connection ends after what is being handled.
  defp effect(:outbox_over, state) do
    send(self(), {:tether_outbox_over, state.transport})
    state
  end

  # A reply's bytes go to its caller to decode, with who to tell if it
  # can't (`Tether.call/3`).
  defp effect({:reply, from, {:reply, bytes}}, state) do
    GenServer.reply(from, {:reply, bytes, self()})
    state
  end

  # A stream accepted: its handle, which names this peer.
  defp effect({:reply, from, {:stream, id, conn}}, state) do
    GenServer.reply(from, {:ok, %Tether.Stream{peer: self(), id: id, conn: conn}})
    state
  end

  defp effect({:reply, from, answer}, state) do
    GenServer.reply(from, answer)
    state
  end

  # Its owner is told a stream ended badly. A reason from the other side
  # is read here: it is at most a kilobyte.
  defp effect({:stream_tell, pid, conn, id, {:closed, why}}, state) do
    why =
      case why do
        {:reset, said} -> {:reset, Tether.Stream.reason(said)}
        why -> why
      end

    send(pid, {:tether_stream, %Tether.Stream{peer: self(), id: id, conn: conn}, {:closed, why}})
    state
  end

  # A handler for the other side's stream, its window taken from the
  # listener's budget first; with none left, the core is told, and
  # refuses it.
  defp effect({:start_stream_handler, conn, id, open, window}, state) do
    case Budget.take(state.opts.budget, window) do
      :ok ->
        {:ok, pid} =
          Task.Supervisor.start_child(state.tasks, decide(state, conn, id, open),
            shutdown: :brutal_kill
          )

        mref = Process.monitor(pid)

        %{
          state
          | stream_tasks: Map.put(state.stream_tasks, mref, {conn, id}),
            stream_pids: Map.put(state.stream_pids, {conn, id}, pid),
            stream_held: Map.put(state.stream_held, {conn, id}, window)
        }

      {:error, :busy} ->
        follow(state, {:stream_over_budget, conn, id})
    end
  end

  defp effect({:kill_stream_handler, conn, id}, state) do
    case state.stream_pids do
      %{{^conn, ^id} => :kept} ->
        Keepers.cancelled(state.opts.keepers, conn, id)
        %{state | letting_go: state.letting_go + 1}

      %{{^conn, ^id} => {:kept, keeper}} ->
        GenServer.cast(keeper, {:cancelled, self(), conn, id})
        state

      %{{^conn, ^id} => pid} ->
        stop_task(state, pid)
        state

      _ ->
        state
    end
  end

  # A leg of a stream that outlives its connection (`Tether.Resume`): not
  # this peer's to run, but its side's keepers' (Tether.Stream.Keepers),
  # who say to it what a handler would. To this peer it is a stream, and
  # its window is taken from the budget as any other's is.
  defp effect({:keep_stream, conn, id, open, window, key, hello}, state) do
    kept(state, :accept, conn, id, window, %{
      open: open,
      key: key,
      hello: hello,
      handler: state.core.handler,
      about: peer(state)
    })
  end

  defp effect({:resume_stream, conn, id, window, key, hello}, state),
    do: kept(state, :resume, conn, id, window, %{key: key, hello: hello})

  defp effect({:streams_up, conn}, state) do
    if state.opts.keepers,
      do: Keepers.up(state.opts.keepers, scope(state), self(), {state.took, conn})

    state
  end

  # A stream is over: what its window held of the budget is given back.
  defp effect({:stream_gone, conn, id}, state) do
    {held, holding} = Map.pop(state.stream_held, {conn, id}, 0)
    :ok = Budget.give(state.opts.budget, held)

    pids =
      case state.stream_pids do
        %{{^conn, ^id} => :kept} -> Map.delete(state.stream_pids, {conn, id})
        %{{^conn, ^id} => {:kept, _}} -> Map.delete(state.stream_pids, {conn, id})
        pids -> pids
      end

    %{state | stream_held: holding, stream_pids: pids}
  end

  defp effect({:start_timer, tag, ms}, state),
    do: %{state | timers: Map.put(state.timers, tag, Process.send_after(self(), tag, ms))}

  defp effect({:cancel_timer, tag}, state) do
    case Map.pop(state.timers, tag) do
      {nil, _} ->
        state

      {timer, timers} ->
        Process.cancel_timer(timer)
        %{state | timers: timers}
    end
  end

  defp effect({:monitor, tag, pid}, state) do
    mref = Process.monitor(pid)
    %{state | monitors: Map.put(state.monitors, mref, tag), tags: Map.put(state.tags, tag, mref)}
  end

  defp effect({:demonitor, tag}, state) do
    case Map.pop(state.tags, tag) do
      {nil, _} ->
        state

      {mref, tags} ->
        Process.demonitor(mref, [:flush])
        %{state | tags: tags, monitors: Map.delete(state.monitors, mref)}
    end
  end

  # Its bytes are taken from the listener's budget first; with none
  # left, the core is told, and turns the call away.
  defp effect({:start_handler, handler, ref, name, bytes}, state) do
    case Budget.take(state.opts.budget, byte_size(bytes)) do
      :ok ->
        task = answer(state, ref, name, bytes)

        %{
          state
          | handlers: Map.put(state.handlers, task.ref, handler),
            pids: Map.put(state.pids, handler, task.pid),
            held: Map.put(state.held, handler, byte_size(bytes))
        }

      {:error, :busy} ->
        follow(state, {:over_budget, {:call, handler}})
    end
  end

  # It is forgotten when it has gone (its :DOWN).
  defp effect({:kill_handler, handler}, state) do
    case state.pids do
      %{^handler => pid} -> stop_task(state, pid)
      _ -> :ok
    end

    state
  end

  # A cast's bytes are taken from the listener's budget as a call's
  # are, and given back when the inbox has handled it.
  defp effect({:inbox, {:cast, seq, bytes}}, state) do
    case Budget.take(state.opts.budget, byte_size(bytes)) do
      :ok ->
        meta = Tether.Telemetry.handler_meta(state.core)
        name = Codec.named(bytes)
        Inbox.cast(state.inbox, seq, name, bytes, peer(state), meta)
        %{state | casting: :queue.in({seq, name, byte_size(bytes)}, state.casting)}

      {:error, :busy} ->
        follow(state, {:over_budget, :cast})
    end
  end

  defp effect({:inbox, {:skip, seq}}, state) do
    Inbox.skip(state.inbox, seq)
    %{state | casting: :queue.in({seq, nil, 0}, state.casting)}
  end

  defp effect({:tell, pids, what}, state) do
    for pid <- pids, do: send(pid, {:tether, self(), what})
    state
  end

  defp effect(:dial, state), do: connect(state)
  defp effect({:handshake, t}, state), do: handshake_server(state, t)

  # The link is this peer's: told the handshake is over (from now on it
  # may carry bytes as they come, and the frames are found here), and
  # asked for what comes first.
  defp effect(:arm, state) do
    case Transport.handshaken(state.transport, state.opts.max_frame_bytes) do
      {:error, reason} ->
        follow(state, {:link_down, reason})

      carries ->
        state = %{state | frames: if(carries == :frames, do: nil, else: elem(carries, 1))}

        case Transport.next(state.transport) do
          :ok -> follow(state, {:armed, now()})
          {:error, reason} -> follow(state, {:link_down, reason})
        end
    end
  end

  defp effect(:open, state) do
    hibernate_after = state.opts.hibernate_after
    spec = Inbox.child_spec({state.core.handler, self(), hibernate_after})
    state = %{start_child(state, :inbox, spec) | casting: :queue.new()}
    effect(:open_writer, state)
  end

  # The writer alone, too: for a connection that never came up, and has
  # one frame to say (:replaced).
  defp effect(:open_writer, state) do
    stream? = state.frames != nil
    %{send_timeout: send_timeout, hibernate_after: hibernate_after} = state.opts
    args = {state.transport, self(), stream?, send_timeout, hibernate_after}
    start_child(state, :writer, Writer.child_spec(args))
  end

  # The client has said :here: the listener is asked for this
  # connection's id, and whoever held it is replaced.
  # It is asked and not waited on: the answer is a message
  # (handle_info/2), so a peer whose listener is busy, or going, still
  # hears everything else, its own stop included.
  defp effect(:register, state) do
    case state.opts.listener do
      nil ->
        follow(state, {:registered, :ok, now()})

      listener ->
        request = {:register, state.core.id, self(), state.arrival}
        %{state | registering: :gen_server.send_request(listener, request)}
    end
  end

  # A dial this client no longer waits for. Its exit is flushed: the
  # core has already been told the dial is over.
  defp effect(:kill_connector, %{connector: nil} = state), do: state

  defp effect(:kill_connector, %{connector: pid} = state) do
    stop_task(state, pid)
    %{state | connector: nil}
  end

  defp effect(:close, state) do
    if state.transport, do: Transport.close(state.transport)
    %{state | transport: nil, frames: nil, far: nil, session: nil}
  end

  # Forgotten before it is stopped: its :DOWN is then no one's.
  # What its casts held is given back.
  defp effect(:kill_inbox, state) do
    held = Enum.sum(for {_seq, _name, bytes} <- :queue.to_list(state.casting), do: bytes)
    :ok = Budget.give(state.opts.budget, held)
    %{stop_child(state, state.inbox) | inbox: nil, casting: :queue.new()}
  end

  defp effect(:kill_writer, state), do: %{stop_child(state, state.writer) | writer: nil}

  # More of the link to read. Over a link that streams, bytes already
  # here may hold the next frame: they are looked at first, in a message
  # of their own, so what else waits is taken in between, as it is
  # between frames from the socket.
  defp effect({:read_next, big?}, %{frames: %Frames{size: size}} = state) when size > 0 do
    send(self(), {:tether_bytes, state.transport})
    %{state | collect: big?}
  end

  # The socket can be gone by now: a send that timed out while the frame
  # was handled closed it.
  defp effect({:read_next, big?}, state) do
    case Transport.next(state.transport) do
      :ok -> %{state | collect: big?}
      {:error, reason} -> follow(state, {:link_down, reason})
    end
  end

  # The proof that this connection was replaced is made, and checked,
  # with the secret, which stays here (Tether.Handshake).
  defp effect({:verify_replaced, mac}, state) do
    proven? = Handshake.replaced?(secret(state), state.transcript, mac)
    follow(state, {:replaced_verified, proven?})
  end

  defp effect(:prove_replaced, state) do
    frame = Handshake.replaced_frame(secret(state), state.transcript)
    follow(state, {:replaced_proof, frame})
  end

  defp effect({:log, :debug, text}, state) do
    Logger.debug(text)
    state
  end

  defp effect({:log, :warning, text}, state) do
    Logger.warning(text)
    state
  end

  defp effect({:log, :error, text}, state) do
    Logger.error(text)
    state
  end

  defp effect({:telemetry, event, meta, args}, state) do
    apply(Tether.Telemetry, event, [meta | args])
    state
  end

  defp effect(:stop_soon, state) do
    send(self(), :stop)
    state
  end

  defp effect({:stop, reason}, state), do: %{state | stop: {reason}}

  # Calls being answered, given until `ms` from now to finish.
  defp effect({:drain, ms}, state), do: drain(state, now() + ms)

  # Waits, up to `ms`, until the writer has written everything handed to
  # it so far: it takes its messages in order.
  defp effect({:flush, _ms}, %{writer: nil} = state), do: state

  defp effect({:flush, ms}, %{writer: writer} = state) do
    ref = make_ref()
    Writer.flush(writer, ref)

    receive do
      {:flushed, ^writer, ^ref} -> state
      {:tether_send_failed, _t, _reason} -> state
    after
      ms -> state
    end
  end

  # Only in terminate/2: the peer is going, and gives the calls it is
  # answering until `by` to finish.
  defp drain(state, by) do
    running = Map.new(Running.handlers(state.core.running))
    handlers = :maps.filter(fn _ref, handler -> is_map_key(running, handler) end, state.handlers)

    if map_size(handlers) == 0 do
      follow(state, :drained)
    else
      receive do
        {ref, {frame, complaint}} when is_map_key(handlers, ref) ->
          state |> answered(ref, frame, complaint) |> drain(by)

        {:DOWN, ref, :process, _pid, _reason} when is_map_key(handlers, ref) ->
          state |> handler_down(ref) |> drain(by)
      after
        max(by - now(), 0) -> follow(state, :drained)
      end
    end
  end

  # ---- the handshake (Tether.Handshake) ----
  #
  # Not in the core: dialing, TLS and the handshake's proofs need the
  # socket and the secret, and run in a process of their own, so this one
  # hears its supervisor, and the deadline, however slow the other side.
  # The core hears how it went.

  @impl true
  def handle_continue(:start, state), do: done(step(state, :start))

  # A big frame was handled: what it held goes now, not at some later
  # collection (a peer that is then idle may not have one for a long time).
  def handle_continue(:collect, state) do
    :erlang.garbage_collect()
    {:noreply, state}
  end

  # Dialing and the handshake happen in a process of their own, so this
  # peer answers `info`, `watch` and `call` (with :disconnected) however
  # long a dead network takes to fail. The socket is handed over when the
  # handshake is done.
  defp connect(state) do
    me = self()
    opts = state.opts
    hello = state.hello
    instance = state.instance

    pid =
      task(state, fn ->
        # Its authenticate's process is linked to it (bound/2); the exit
        # of one that ends or is stopped is only a message here.
        Process.flag(:trap_exit, true)

        case handshake(bound(opts, self()), hello, instance) do
          {:ok, t, done} ->
            # The peer may have stopped while this dialed; then the socket
            # has nowhere to go.
            case Transport.give(t, me) do
              :ok ->
                send(me, {:connected, self(), t, done})

              {:error, reason} ->
                Transport.close(t)
                send(me, {:not_connected, self(), {:handover, reason}})
            end

          {:error, reason} ->
            send(me, {:not_connected, self(), reason})
        end
      end)

    %{state | connector: pid}
  end

  # The client's side: dial, then the handshake, which closes the socket
  # whenever it fails.
  defp handshake(opts, hello, instance) do
    with {:ok, t} <-
           Transport.connect(
             opts.transport,
             opts.host,
             opts.port,
             Options.to_list(opts),
             opts.connect_timeout
           ),
         {:ok, done} <- Handshake.client(t, opts, hello, instance),
         do: {:ok, t, done}
  end

  # `authenticate:` runs in a process of its own (Tether.Callback), which
  # nothing stops if the process that waits on it is killed. Linked to
  # that one, it goes with it.
  defp bound(opts, owner) do
    case opts.authenticate do
      nil -> opts
      fun -> %{opts | authenticate: bound_fun(fun, owner)}
    end
  end

  # Linking to one already gone sends this an exit it doesn't trap: it
  # ends there.
  defp bound_fun(fun, owner) when is_function(fun, 2) do
    fn hello, identity ->
      Process.link(owner)
      fun.(hello, identity)
    end
  end

  defp bound_fun(fun, owner) when is_function(fun, 1) do
    fn hello ->
      Process.link(owner)
      fun.(hello)
    end
  end

  defp bound_fun(other, _owner), do: other

  # The server's side, given the socket: TLS, then the handshake, in a
  # process of its own that hands the socket back when it is done. The
  # handshake sends no refusal itself: it says which, and that process
  # sends it and closes; the core tells :telemetry, and ends.
  defp handshake_server(state, t) do
    me = self()
    opts = state.opts
    hello = state.hello

    # It waits for the socket, handed to it once it is its owner.
    pid =
      task(state, fn ->
        Process.flag(:trap_exit, true)

        receive do
          {:tether_socket, t} -> send(me, {:handshaken, self(), shake(me, t, opts, hello)})
        end
      end)

    case Transport.give(t, pid) do
      :ok ->
        send(pid, {:tether_socket, t})
        %{state | handshaker: pid}

      {:error, _} ->
        Transport.close(t)
        stop_task(state, pid)
        follow(state, :stop)
    end
  end

  defp shake(peer, t, opts, hello) do
    # Only what the link shows: never the secret, which it has no use for.
    shown = Keyword.take(Options.to_list(opts), [:identity])

    with {:ok, t} <- Transport.handshake(t, shown, @hello_ms),
         :ok <- Transport.handshaking(t, opts.max_hello_bytes) do
      callbacks = %{
        authenticate: &authenticate(bound(opts, self()), t, &1),
        admit: &admit(opts, peer, &1, &2)
      }

      case Handshake.server(t, opts, hello, callbacks) do
        {:ok, done} ->
          case Transport.give(t, peer) do
            :ok ->
              {:ok, t, done}

            {:error, reason} ->
              Transport.close(t)
              {:error, reason}
          end

        {:refuse, frame, reason} ->
          Transport.send(t, Codec.encode(frame))
          Transport.close(t)
          {:refused, reason}

        {:error, reason} ->
          Transport.close(t)
          {:error, reason}
      end
    else
      {:error, reason} ->
        Transport.close(t)
        {:error, reason}
    end
  end

  # Run with a time limit, in a process of its own: a slow authenticate
  # refuses the client, and is stopped, instead of holding this slot. One
  # that raises refuses the client too; it doesn't crash this.
  defp authenticate(opts, t, hello) do
    case opts.authenticate do
      nil ->
        {:ok, {:ok, make_ref()}}

      fun ->
        fun
        |> Tether.Callback.identified(t, opts)
        |> Tether.Callback.run(hello, Tether.Callback.timeout(opts), "authenticate")
    end
    |> case do
      {:ok, {:ok, id}} -> {:ok, id, %{}}
      {:ok, {:ok, id, assigns}} -> {:ok, id, assigns}
      _ -> {:error, :not_allowed}
    end
  end

  # Asked before :ready: whether this run may come in under `id` (one
  # the listener has replaced may not). Nothing is registered by it. The
  # listener can be stopping while this handshake finishes; then the
  # client is turned away.
  defp admit(opts, peer, id, instance), do: ask(opts, {:check, id, peer, instance})

  defp ask(opts, request) do
    case opts.listener do
      nil ->
        :ok

      listener ->
        try do
          GenServer.call(listener, request)
        catch
          :exit, _ -> {:error, :closing}
        end
    end
  end

  # ---- the API, from this side ----

  @impl true
  def handle_call({:watch, pid}, from, state), do: done(step(state, {:watch, from, pid}))

  def handle_call(:info, _from, state) do
    info =
      state.core
      |> Core.info(now())
      |> Map.merge(%{link: state.opts.transport, address: state.far, tls: state.session})

    {:reply, info, state}
  end

  def handle_call(:streams, _from, state),
    do: {:reply, {:streams, Core.streams(state.core, now())}, state}

  # Who opens a stream that is to outlive this connection, and with what
  # (`Tether.Stream.open/3`): asked of them by the caller, not here. A
  # peer that speaks no such streams, or a side that keeps none, opens it
  # as any other (`:plain`).
  def handle_call({:stream_keepers, ms}, _from, state) do
    case state.core do
      %{status: :up, revision: revision} when revision >= 7 ->
        case min(ms, resume_ms(state)) do
          0 ->
            {:reply, :plain, state}

          ms ->
            state = keepers(state)
            {:reply, {:keepers, state.opts.keepers, keeping(state, state.core.conn, ms)}, state}
        end

      _ ->
        {:reply, :plain, state}
    end
  end

  # A call, a cast or a sync: the core answers it (`{:reply, from, _}`),
  # now or when its answer comes.
  def handle_call(request, from, state),
    do: done(step(state, {:request, from, request, now()}))

  # Crash reports and :sys.get_status show the state, the last message
  # and the reason; none of them the secret or the identity's key. The
  # secret never travels in a message of Tether's (a handshake says
  # which secret by its place in the list), and whatever else might carry
  # it (a reason that quotes the options, say) is scrubbed here too: any
  # `secret:` or `identity:` in it, and any of the secrets' bytes.
  @impl true
  def format_status(status) do
    hidden =
      case status do
        %{state: %{opts: opts}} when is_list(opts) or is_struct(opts, Options) -> hidden(opts)
        _ -> []
      end

    Map.new(status, fn
      {:state, %{} = state} -> {:state, %{scrub(state, hidden) | secret: :redacted}}
      {key, value} when key in [:message, :reason, :log, :queue] -> {key, scrub(value, hidden)}
      other -> other
    end)
  end

  @secret_keys [:secret, :identity]

  defp hidden(opts) do
    secrets =
      case Options.get(opts, :secret) do
        list when is_list(list) -> list
        secret -> [secret]
      end

    key =
      case Options.get(opts, :identity) do
        %{key: key} -> [key]
        _ -> []
      end

    for value <- secrets ++ key, is_binary(value), do: value
  end

  defp scrub(binary, hidden) when is_binary(binary),
    do: if(binary in hidden, do: :redacted, else: binary)

  defp scrub({key, _value}, _hidden) when key in @secret_keys, do: {key, :redacted}
  defp scrub({:socket, socket}, _hidden), do: {:socket, socket_keys(socket)}

  defp scrub(tuple, hidden) when is_tuple(tuple),
    do: tuple |> Tuple.to_list() |> Enum.map(&scrub(&1, hidden)) |> List.to_tuple()

  defp scrub([head | tail], hidden), do: [scrub(head, hidden) | scrub(tail, hidden)]

  defp scrub(map, hidden) when is_map(map),
    do:
      :maps.map(
        fn
          key, _value when key in @secret_keys -> :redacted
          :socket, socket -> socket_keys(socket)
          :__struct__, struct -> struct
          _key, value -> scrub(value, hidden)
        end,
        map
      )

  defp scrub(other, _hidden), do: other

  # What `socket:` holds can be a key (`key:`, `password:`, `certs_keys:`):
  # which options were given is shown, and none of their values.
  defp socket_keys(socket) when is_list(socket),
    do:
      for(
        option <- socket,
        do: if(is_tuple(option), do: {elem(option, 0), :redacted}, else: option)
      )

  defp socket_keys(_socket), do: :redacted

  # However this peer ends, whoever watches it hears so, and every
  # process of its goes with it (a `:normal` exit doesn't take linked
  # processes along), before this returns. What is said and stopped, and
  # in which order, is the core's (`{:terminate, reason}`): stopped in
  # order, calls being answered get shutdown_grace to finish, and their
  # answers go.
  @impl true
  def terminate(reason, state) do
    for pid <- [state.connector, state.handshaker], pid != nil, do: stop_task(state, pid)
    state = step(%{state | connector: nil, handshaker: nil}, {:terminate, reason})
    # What was asked and not yet taken never left: each is told so.
    unsent(state)
    # Whatever is left goes with the supervisor, before this returns.
    try do
      Supervisor.stop(state.supervisor, :shutdown)
    catch
      :exit, _ -> :ok
    end

    :ok
  end

  # Calls, casts and syncs still in the mailbox as this peer ends: the
  # core, stopped, answers each `{:error, :disconnected}`.
  defp unsent(state) do
    receive do
      {:"$gen_call", from, {kind, _, _} = request} when kind in [:call, :cast] ->
        unsent(step(state, {:request, from, request, now()}))

      {:"$gen_call", from, {:sync, _} = request} ->
        unsent(step(state, {:request, from, request, now()}))
    after
      0 -> :ok
    end
  end

  # ---- what arrives: each message is an event for the core ----

  # The listener's answer to :register, or word that it has gone, comes
  # among the rest.
  @impl true
  def handle_info(message, %{registering: request} = state) when request != nil do
    case :gen_server.check_response(message, request) do
      {:reply, result} -> registered(state, result)
      {:error, _gone} -> registered(state, {:error, :closing})
      :no_reply -> info(message, state)
    end
  end

  def handle_info(message, state), do: info(message, state)

  defp registered(state, {:ok, took}),
    do: done(step(%{state | registering: nil, took: took}, {:registered, :ok, now()}))

  defp registered(state, result),
    do: done(step(%{state | registering: nil}, {:registered, result, now()}))

  defp info(:connect, state), do: state |> fired(:connect) |> step(:connect) |> done()

  defp info({:connected, pid, t, done}, %{connector: pid} = state) do
    state = %{
      state
      | connector: nil,
        transport: t,
        far: Transport.far(t),
        session: Transport.session(t),
        transcript: done.transcript,
        secret: done.secret
    }

    done(step(state, {:connected, done}))
  end

  defp info({:not_connected, pid, reason}, %{connector: pid} = state),
    do: done(step(%{state | connector: nil}, {:not_connected, reason}))

  # From a connector this peer no longer waits for.
  defp info({:connected, _pid, t, _done}, state) do
    Transport.close(t)
    {:noreply, state}
  end

  defp info(:stop, state), do: state |> fired(:stop) |> step(:stop) |> done()

  # The socket, from the acceptor.
  defp info({:tether_go, t}, state), do: done(step(state, {:accepted, t}))

  defp info({:handshaken, pid, result}, %{handshaker: pid} = state) do
    state = %{state | handshaker: nil}

    case result do
      {:ok, t, done} ->
        state = %{
          state
          | transport: t,
            far: Transport.far(t),
            session: Transport.session(t),
            transcript: done.transcript,
            secret: done.secret,
            arrival: done.instance
        }

        done(step(state, {:handshaken, {:ok, done}}))

      other ->
        done(step(state, {:handshaken, other}))
    end
  end

  defp info(:handshake_timeout, state),
    do: state |> fired(:handshake_timeout) |> step(:handshake_timeout) |> done()

  # From the listener: a newer connection has this one's identity.
  defp info(:replaced, state), do: done(step(state, :replaced))

  # From the listener: another connection under this one's id said :here
  # while this one was arriving.
  defp info(:overtaken, state), do: done(step(state, :overtaken))

  defp info(:heartbeat, state),
    do: state |> fired(:heartbeat) |> step({:heartbeat, now()}) |> done()

  defp info({timeout, _} = tag, state)
       when timeout in [:call_timeout, :sync_timeout, :handler_timeout],
       do: state |> fired(tag) |> step(tag) |> done()

  defp info({:stream_timeout, _conn, _what, _id} = tag, state),
    do: state |> fired(tag) |> step(tag) |> done()

  # A handler of the other side's stream has decided.
  defp info({:tether_stream_decided, conn, id, decision}, state),
    do: done(step(state, {:stream_decided, conn, id, decision}))

  # Who keeps a stream that outlives its connection has, on one of its
  # legs. One that was given up meanwhile is told so.
  defp info({:tether_stream_kept, conn, id, decision}, state) do
    state =
      case {decision, state.stream_pids} do
        {{:accept, keeper}, %{{^conn, ^id} => :kept}} ->
          put_in(state.stream_pids[{conn, id}], {:kept, keeper})

        {{:accept, keeper}, _} ->
          GenServer.cast(keeper, {:unheard, self(), conn, id})
          state

        _ ->
          state
      end

    done(step(state, {:stream_decided, conn, id, decision}))
  end

  defp info(:tether_stream_let_go, state),
    do: done(%{state | letting_go: state.letting_go - 1})

  # The cast running is the oldest handed to the inbox and not handled.
  defp info({:cast_timeout, clock} = tag, state) do
    name =
      case :queue.peek(state.casting) do
        {:value, {_seq, name, _bytes}} -> name
        :empty -> nil
      end

    state |> fired(tag) |> step({:cast_timeout, clock, name}) |> done()
  end

  defp info({:handled, inbox, seq, complaint}, %{inbox: inbox} = state),
    do:
      done(
        step(
          %{state | casting: handled(state.casting, seq, state.opts.budget)},
          {:handled, seq, complaint}
        )
      )

  defp info({:handled, _inbox, _seq, _complaint}, state), do: {:noreply, state}

  # A caller of this peer's could not decode its reply (`Tether.call/3`).
  defp info({:tether_refused, :reply, reason}, state),
    do: done(step(state, {:refused, :reply, reason}))

  # A handler's answer, as its task gives it back.
  defp info({ref, {frame, complaint}}, state) when is_map_key(state.handlers, ref),
    do: done(answered(state, ref, frame, complaint))

  defp info({:tether_send_failed, t, reason}, %{transport: t} = state),
    do: done(step(state, {:send_failed, reason}))

  defp info({:tether_send_failed, _t, _reason}, state), do: {:noreply, state}

  defp info({:written, writer, bytes}, %{writer: writer} = state),
    do: done(step(state, {:written, bytes, now()}))

  defp info({:written, _writer, _bytes}, state), do: {:noreply, state}

  # The writer asks for a ping after the bulk it has written.
  defp info({:mark, writer}, %{writer: writer} = state), do: done(step(state, :mark))
  defp info({:mark, _writer}, state), do: {:noreply, state}

  defp info({:flushed, _writer, _ref}, state), do: {:noreply, state}

  # Bytes already here, looked at for the next frame ({:read_next, _}).
  defp info({:tether_bytes, t}, %{transport: t, frames: %Frames{} = frames} = state),
    do: received(state, frames, false)

  defp info({:tether_bytes, _t}, state), do: {:noreply, state}

  defp info({:tether_outbox_over, t}, %{transport: t} = state),
    do: done(step(state, :outbox_over))

  defp info({:tether_outbox_over, _t}, state), do: {:noreply, state}

  defp info({:DOWN, mref, :process, _pid, _reason}, %{keepers_ref: mref} = state),
    do: done(keepers_down(state))

  # A connector says how it went before it ends, and that is taken first.
  # One still waited for when it ends said nothing, however it ended: dial
  # again, or this client would wait for it forever.
  defp info({:DOWN, _mref, :process, pid, reason}, %{connector: pid} = state),
    do: done(step(%{state | connector: nil}, {:not_connected, reason}))

  defp info({:DOWN, _mref, :process, pid, _reason}, %{handshaker: pid} = state),
    do: done(step(%{state | handshaker: nil}, :handshaker_down))

  # The inbox or the writer ended: `:kill_inbox` and `:kill_writer`
  # forget each before stopping it, so this is only ever one that ended on
  # its own (the writer, after saying its write failed; the inbox, by a
  # crash of its own).
  defp info({:DOWN, _mref, :process, pid, reason}, %{inbox: pid} = state) when pid != nil,
    do: done(step(%{state | children: Map.delete(state.children, pid)}, {:inbox_exit, reason}))

  defp info({:DOWN, _mref, :process, pid, reason}, %{writer: pid} = state) when pid != nil,
    do: done(step(%{state | children: Map.delete(state.children, pid)}, {:writer_exit, reason}))

  # Someone the core asked to have watched (a watcher, or the caller of a
  # call or a sync), or a handler.
  defp info({:DOWN, mref, :process, _pid, reason}, state) do
    case state do
      # A stream's owner: how it ended says what becomes of the stream.
      %{monitors: %{^mref => {:stream_owner, conn, id} = tag}} ->
        state = %{
          state
          | monitors: Map.delete(state.monitors, mref),
            tags: Map.delete(state.tags, tag)
        }

        done(step(state, {:stream_owner_down, conn, id, reason}))

      %{stream_tasks: %{^mref => {conn, id}}} ->
        state = %{
          state
          | stream_tasks: Map.delete(state.stream_tasks, mref),
            stream_pids: Map.delete(state.stream_pids, {conn, id})
        }

        done(step(state, {:stream_handler_down, conn, id}))

      %{monitors: %{^mref => tag}} ->
        state = %{
          state
          | monitors: Map.delete(state.monitors, mref),
            tags: Map.delete(state.tags, tag)
        }

        done(step(state, {:gone, tag}))

      %{handlers: %{^mref => _handler}} ->
        done(handler_down(state, mref))

      _ ->
        {:noreply, state}
    end
  end

  # Its supervisor went, and every process of this peer's with it.
  defp info({:EXIT, pid, reason}, %{supervisor: pid} = state),
    do: done(step(state, {:supervisor_down, reason}))

  defp info({:EXIT, _pid, _reason}, state), do: {:noreply, state}

  # Anything else is the link's, if there is one: a frame or bytes of
  # one, or its end.
  defp info(message, %{transport: t} = state) when t != nil do
    case Transport.classify(t, message) do
      {:data, data} when state.frames == nil -> done(step(state, {:data, data, now()}))
      {:data, data} -> received(state, Frames.push(state.frames, data), true)
      :closed -> done(step(state, {:link_down, :closed}))
      {:error, reason} -> done(step(state, {:link_down, reason}))
      :other -> {:noreply, state}
    end
  end

  defp info(_message, state), do: {:noreply, state}

  # Over a link that streams: the next frame, if the bytes here hold it
  # whole. If not, bytes that came are said (`{:progress, now}`: the link
  # is moving), and more are asked for.
  defp received(state, frames, came?) do
    case Frames.take(frames) do
      {:ok, frame, frames} ->
        done(step(%{state | frames: frames}, {:data, frame, now()}))

      {:more, frames} ->
        state = %{state | frames: frames}
        state = if came?, do: step(state, {:progress, now()}), else: state

        case Transport.next(state.transport) do
          :ok -> done(state)
          {:error, reason} -> done(step(state, {:link_down, reason}))
        end

      {:error, reason} ->
        done(step(state, {:link_down, reason}))
    end
  end

  # A handler's task gave its answer: it is forgotten here, and its end
  # with it.
  defp answered(state, ref, frame, complaint) do
    Process.demonitor(ref, [:flush])
    {handler, state} = forget_handler(state, ref)
    step(state, {:answer, handler, frame, complaint})
  end

  defp handler_down(state, ref) do
    {handler, state} = forget_handler(state, ref)
    step(state, {:handler_down, handler})
  end

  # A handler that has ended holds nothing of the budget any more.
  defp forget_handler(state, ref) do
    {handler, handlers} = Map.pop!(state.handlers, ref)
    {held, holding} = Map.pop(state.held, handler, 0)
    :ok = Budget.give(state.opts.budget, held)
    {handler, %{state | handlers: handlers, pids: Map.delete(state.pids, handler), held: holding}}
  end

  # Handed to the inbox in order and handled in order: those up to `seq`
  # are done, and give back what they held.
  defp handled(casting, seq, budget) do
    case :queue.peek(casting) do
      {:value, {done, _name, bytes}} when done <= seq ->
        :ok = Budget.give(budget, bytes)
        handled(:queue.drop(casting), seq, budget)

      _ ->
        casting
    end
  end

  # Answer one call in a task of its own: its message is decoded and
  # checked here, and its reply checked and encoded, not in the peer.
  # What it gives back is the envelope to send (a reply as its bytes),
  # and what went wrong, if anything.
  defp answer(state, ref, name, bytes) do
    handler = state.core.handler
    peer = peer(state)
    meta = Tether.Telemetry.handler_meta(state.core)

    # What went wrong, if anything, goes back with the answer, and the
    # core says what to log of it: the other side decides how often a
    # handler fails, so only the first on a connection is logged.
    Task.Supervisor.async_nolink(
      state.tasks,
      fn ->
        case Codec.payload(bytes) do
          {:ok, _name, message} ->
            run(handler, ref, name, message, peer, meta)

          # Bytes this side can't decode (an atom its code has never
          # loaded): not understood, as one no clause matches is.
          {:error, :not_understood} ->
            {{:fail, ref, :not_understood}, {:call, name, :refused, :undecodable}}

          {:error, :not_plain} ->
            {{:fail, ref, :refused}, {:call, name, :refused, :not_plain}}
        end
      end,
      shutdown: :brutal_kill
    )
  end

  defp run(handler, ref, name, message, peer, meta) do
    result =
      Tether.Telemetry.handler(meta, :call, name, fn ->
        Handler.run(handler, :handle_call, message, peer)
      end)

    case result do
      # No clause of handle_call/2 matched it: said as its own
      # reason, so its caller knows it was not run.
      :not_understood ->
        {{:fail, ref, :not_understood}, {:call, name, :not_understood, nil}}

      {:ok, reply} ->
        case Codec.say(reply) do
          {:ok, bytes} -> {{:reply, ref, bytes}, nil}
          {:error, reason} -> {{:fail, ref, :bad_reply}, {:call, name, :bad_reply, reason}}
        end
    end
  catch
    kind, reason ->
      {{:fail, ref, :raised}, {:call, name, :raised, {kind, reason, __STACKTRACE__}}}
  end

  # ---- streams that outlive a connection (Tether.Stream.Keepers) ----

  # One that opens and gives up without end is refused until what it gave
  # up has been let go.
  defp kept(%{letting_go: n, opts: %{max_streams: most}} = state, _, conn, id, _, _)
       when n >= most,
       do: follow(state, {:stream_decided, conn, id, {:refuse, Codec.encode(:busy)}})

  defp kept(state, what, conn, id, window, asked) do
    case Budget.take(state.opts.budget, window) do
      :ok ->
        state = keepers(state)
        asked = state |> keeping(conn, resume_ms(state)) |> Map.merge(asked) |> Map.put(:id, id)
        Keepers.asked(state.opts.keepers, what, asked)

        %{
          state
          | stream_pids: Map.put(state.stream_pids, {conn, id}, :kept),
            stream_held: Map.put(state.stream_held, {conn, id}, window)
        }

      {:error, :busy} ->
        follow(state, {:stream_over_budget, conn, id})
    end
  end

  # A listener has its keepers from the start, and its peers are given
  # their name: should they crash, the peers are stopped with them. A
  # client's are its own, from the first stream that needs them, and
  # watched (keepers_down/1).
  defp keepers(%{opts: %{keepers: nil}} = state) do
    {:ok, {pid, _id}} =
      Tether.Peer.Supervisor.start(
        state.supervisor,
        Keepers.child_spec({nil, nil, state.opts.hibernate_after})
      )

    %{state | keepers_ref: Process.monitor(pid), opts: %{state.opts | keepers: pid}}
  end

  defp keepers(state), do: state

  # A client's crashed, and the streams they kept with them. The next one
  # that needs them starts others. What these had not decided on they never
  # will, and what they had yet to let go is gone.
  defp keepers_down(state) do
    state = %{state | keepers_ref: nil, letting_go: 0, opts: %{state.opts | keepers: nil}}
    refuse = {:refuse, Codec.encode(:raised)}

    for({{conn, id}, :kept} <- state.stream_pids, do: {:stream_decided, conn, id, refuse})
    |> Enum.reduce(state, &step(&2, &1))
  end

  defp keeping(state, conn, ms) do
    %{
      scope: scope(state),
      peer: self(),
      conn: conn,
      at: {state.took, conn},
      ms: ms,
      window: state.opts.stream_window_bytes,
      limit: state.opts.max_streams,
      budget: state.opts.budget,
      hibernate_after: state.opts.hibernate_after,
      meta: Tether.Telemetry.handler_meta(state.core)
    }
  end

  # Whose a stream is: the id the client proved, on a listener. A client
  # has one server, whoever its handshake says that is.
  defp scope(%{core: %{role: :client}}), do: :server
  defp scope(%{core: core}), do: {:id, core.id}

  # Without `authenticate:` each connection's id is one of its own, and no
  # later one can be known to be the same client.
  defp resume_ms(%{core: %{role: :server, id: id}}) when is_reference(id), do: 0
  defp resume_ms(state), do: state.opts.stream_resume_ms

  defp decide(state, conn, id, open) do
    handler = state.core.handler
    peer = peer(state)
    me = self()
    stream = %Tether.Stream{peer: me, id: id, conn: conn}
    fn -> decide(handler, open, peer, me, stream) end
  end

  @doc false
  # A handler for a stream the other side opened, as its task runs it:
  # the open is decoded and checked here, the handler decides, and what
  # it decided is said to `keeper` (the peer, or the stream's own
  # Tether.Stream.Keeper) before the stream is used. Accepted, the stream
  # is run in this same process, which owns it.
  @spec decide(module(), binary(), map(), pid(), Tether.Stream.t()) :: term()
  def decide(handler, open, peer, keeper, %Tether.Stream{id: id, conn: conn} = stream) do
    case decision(handler, open, peer) do
      {:accept, fun} ->
        send(keeper, {:tether_stream_decided, conn, id, {:accept, self()}})
        fun.(stream)

      {:refuse, reason} ->
        send(keeper, {:tether_stream_decided, conn, id, {:refuse, Codec.encode(reason)}})
    end
  end

  defp decision(handler, open, peer) do
    case Codec.payload(open) do
      {:ok, _name, open} ->
        case Handler.run(handler, :handle_stream, open, peer) do
          {:ok, {:accept, fun}} when is_function(fun, 1) ->
            {:accept, fun}

          {:ok, {:refuse, reason}} ->
            case Codec.say(reason) do
              {:ok, bytes} when byte_size(bytes) <= 1_024 -> {:refuse, reason}
              _ -> {:refuse, :bad_reply}
            end

          {:ok, _other} ->
            {:refuse, :bad_reply}

          :not_understood ->
            {:refuse, :not_understood}
        end

      {:error, _} ->
        {:refuse, :not_understood}
    end
  catch
    _kind, _reason -> {:refuse, :raised}
  end

  # A task under this peer's supervisor (the connector, the handshake),
  # monitored: its end is an event.
  defp task(state, fun) do
    {:ok, pid} = Task.Supervisor.start_child(state.tasks, fun, shutdown: :brutal_kill)
    Process.monitor(pid)
    pid
  end

  defp stop_task(state, pid) do
    _ = Task.Supervisor.terminate_child(state.tasks, pid)
    :ok
  catch
    # Gone with the supervisor already.
    :exit, _ -> :ok
  end

  # The inbox or the writer, under this peer's supervisor, monitored.
  defp start_child(state, key, spec) do
    {:ok, {pid, id}} = Tether.Peer.Supervisor.start(state.supervisor, spec)
    Process.monitor(pid)
    Map.merge(state, %{key => pid, children: Map.put(state.children, pid, id)})
  end

  defp stop_child(state, nil), do: state

  defp stop_child(state, pid) do
    {id, children} = Map.pop(state.children, pid)
    if id, do: Tether.Peer.Supervisor.stop(state.supervisor, id)
    %{state | children: children}
  end

  # ---- helpers ----

  defp peer(%{core: core}) do
    %{
      id: core.id,
      hello: core.their_hello,
      assigns: core.assigns,
      version: core.version,
      pid: self()
    }
  end

  # When the caller of a call stops waiting, as the core worked out `left`
  # from it a moment ago; nil for anything else.
  defp deadline({:call, _ref, _message, left}) when is_integer(left), do: now() + left
  defp deadline(_envelope), do: nil

  # The secret this connection was proven with, by its place in `secret:`.
  defp secret(state), do: Enum.at(Handshake.secrets(state.opts), state.secret || 0)

  defp now, do: System.monotonic_time(:millisecond)
end
