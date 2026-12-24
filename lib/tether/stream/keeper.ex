defmodule Tether.Stream.Keeper do
  @moduledoc false
  # One side of a stream that outlives its connection: the process its
  # `Tether.Stream` names, which answers `send/3`, `recv/2` and the rest
  # as a peer does for any other stream, and which is still there when the
  # connection, or a server's peer with it, is not.
  #
  # What is held, what is said next and what may come is `Tether.Resume`'s,
  # as data. This process has it carried: on each connection by one
  # ordinary stream (a leg), of which it is the owner, and which the peer
  # treats as any other. It asks the peer for the leg's bytes and gives it
  # what to send, one request of each at a time, and waits on neither.
  #
  # The side that opened the stream opens each leg. It hears from
  # `Tether.Stream.Keepers` when a connection is up again; the other side
  # is handed the leg that names its stream's key.
  #
  # When the leg ends with its connection the stream is paused, and its
  # owner told, for at most as long as the two sides agreed. Then it is
  # over, `:disconnected`, as any stream is when its connection ends.
  use GenServer, restart: :temporary

  alias Tether.{Codec, Resume, Telemetry}
  alias Tether.Stream.Keepers

  # How much goes to the peer at once: two frames of a stream.
  @batch 131_072
  # What it was opened with is held as bytes up to this many (as
  # `Tether.streams/1` shows it), and of a bigger one only its name.
  @kept_open 1_024
  # The least time a handler has to return once its stream was reset.
  @least_ms 5_000
  # How long before a leg the other side had no room for is asked for
  # again.
  @again_ms 500

  @spec start_link(map()) :: GenServer.on_start()
  def start_link(args),
    do: GenServer.start_link(__MODULE__, args, hibernate_after: args.hibernate_after)

  @impl true
  def init(args) do
    Process.flag(:trap_exit, true)

    state = %{
      side: args.side,
      keepers: args.keepers,
      tasks: args.tasks,
      key: args.key,
      # What it was opened with, as bytes, and what telemetry says of the
      # connection it was opened on.
      open: brief(args.open),
      meta: args.meta,
      r: Resume.new(args.window, args.ms),
      # Its first leg's id: what the stream's handle says.
      id: Map.get(args, :id, 1),
      owner: nil,
      owner_ref: nil,
      # The handler of an accepted one, until it has returned: the stream
      # has its place for as long, and `lingers` once it was reset, for a
      # time only.
      handler: nil,
      handler_ref: nil,
      lingers: false,
      deciding: false,
      # Whoever waits in open/3, until the first leg is up.
      first: nil,
      reader: nil,
      sender: nil,
      leg: nil,
      # The first leg of an accepted one, until there is another.
      first_leg: nil,
      # Requests to the leg's peer not yet answered: for bytes, with
      # bytes, and for a leg.
      asking: nil,
      telling: nil,
      opening: nil,
      # A leg asked for that is no longer wanted, and its peer: left as
      # soon as it is there.
      leaving: nil,
      # A connection known to be up, to open the next leg on; and the
      # newest this side has had a leg on or heard of.
      up: nil,
      newest: args.at,
      # Until when a paused stream waits, and its timer.
      until: nil,
      timer: nil,
      eof: false,
      # Why it ended, if not cleanly.
      ended: nil,
      over: false,
      drained: false
    }

    {:ok, state, {:continue, {:start, args}}}
  end

  @impl true
  def handle_continue({:start, %{side: :opened} = args}, state) do
    {hello, r} = Resume.hello(state.r)
    request = {:stream_keep, args.open, state.key, hello, args.by}
    wait(:open, args.by)

    state = %{
      own(state, args.owner)
      | r: r,
        first: args.from,
        opening: {:gen_server.send_request(args.peer, request), args.peer, args.at}
    }

    {:noreply, state}
  end

  def handle_continue({:start, %{side: :accepted} = args}, state) do
    case Resume.link(state.r, args.hello) do
      {:ok, r} ->
        me = self()
        stream = handle(state)
        %{handler: handler, open: open, about: about} = args
        fun = fn -> Tether.Peer.decide(handler, open, about, me, stream) end
        {:ok, pid} = Task.Supervisor.start_child(state.tasks, fun, shutdown: :brutal_kill)
        ref = Process.monitor(pid)
        state = %{own(state, pid) | r: r, handler: pid, handler_ref: ref, deciding: true}
        {:noreply, greet(%{state | first_leg: Keepers.leg(args)}, args)}

      {:error, :broken} ->
        decided(state, args, {:refuse, Codec.encode(:not_understood)})
        {:stop, :normal, state}
    end
  end

  # What is held of a stream, what it was opened with and its key are not
  # for a crash report.
  @impl true
  def format_status(status) do
    Map.new(status, fn
      {:state, %{r: _} = state} -> {:state, Map.take(state, [:side, :id, :owner, :ended, :over])}
      {key, _} when key in [:message, :log, :queue] -> {key, :redacted}
      other -> other
    end)
  end

  # It goes with its connection's owner (a client, a listener): whoever
  # holds it is told, as when a connection ends, and also when all of it
  # had come and was not yet read: it goes with this process.
  @impl true
  def terminate(_reason, %{ended: nil} = state) do
    if state.first, do: GenServer.reply(state.first, {:error, :interrupted})
    state = answer_all(%{state | first: nil}, {:error, :disconnected})
    complete? = Resume.complete?(state.r)

    if (complete? or not state.over) and not (complete? and read_out?(state)),
      do: tell(state, {:closed, :disconnected})

    unless state.over do
      if state.leg, do: detach(state)
      stop_handler(state)
      Keepers.gone(state.keepers, self())
    end

    :ok
  end

  def terminate(_reason, _state), do: :ok

  # ---- the API, as a peer answers it (Tether.Stream) ----

  @impl true
  def handle_call({:stream_send, _id, _conn, bytes, by}, from, state) do
    cond do
      state.ended -> {:reply, {:error, state.ended}, state}
      state.r.their_reset != nil -> {:reply, was_reset(state), state}
      state.r.ended or state.r.reset != nil -> {:reply, {:error, :closed}, state}
      state.sender -> {:reply, {:error, :busy}, state}
      bytes == "" -> {:reply, :ok, state}
      late?(by) -> {:reply, {:error, :timeout}, state}
      true -> done(%{state | sender: {from, bytes, wait(:send, by)}})
    end
  end

  def handle_call({:stream_recv, _id, _conn, by}, from, state) do
    cond do
      state.ended -> {:reply, {:error, state.ended}, state}
      state.reader -> {:reply, {:error, :busy}, state}
      late?(by) and not readable?(state) -> {:reply, {:error, :timeout}, state}
      true -> done(%{state | reader: {from, wait(:recv, by)}})
    end
  end

  def handle_call({:stream_close, _id, _conn}, from, state) do
    cond do
      state.ended ->
        {:reply, {:error, state.ended}, state}

      state.r.their_reset != nil ->
        {:reply, was_reset(state), state}

      state.r.reset != nil ->
        {:reply, {:error, :closed}, state}

      # Its bytes are still going: the end would cut them off.
      state.sender ->
        {:reply, {:error, :busy}, state}

      true ->
        GenServer.reply(from, :ok)
        done(%{state | r: Resume.finish(state.r)})
    end
  end

  def handle_call({:stream_reset, _id, _conn, reason}, from, state) do
    if state.ended do
      {:reply, {:error, state.ended}, state}
    else
      GenServer.reply(from, :ok)
      done(reset(state, reason))
    end
  end

  def handle_call({:stream_owner, _id, _conn, pid}, {caller, _tag}, state) do
    cond do
      state.ended ->
        {:reply, {:error, state.ended}, state}

      state.owner != caller ->
        {:reply, {:error, :not_owner}, state}

      true ->
        Process.demonitor(state.owner_ref, [:flush])
        {:reply, :ok, own(state, pid)}
    end
  end

  def handle_call(_request, _from, state), do: {:reply, {:error, {:invalid, :not_plain}}, state}

  # ---- from its keepers ----

  @impl true
  # A connection is up. The side that opened the stream opens its next
  # leg on it, unless the leg it has is on this one or a later.
  def handle_cast({:up, peer, at}, %{side: :opened, ended: nil, over: false} = state) do
    if Resume.stale?(state.newest, at) do
      {:noreply, state}
    else
      state = %{state | up: {peer, at}, newest: at}

      cond do
        state.first -> {:noreply, state}
        match?(%{at: ^at}, state.leg) -> {:noreply, state}
        match?({_, _, ^at}, state.opening) -> {:noreply, state}
        state.leg -> done(lost(state))
        true -> {:noreply, open_leg(state)}
      end
    end
  end

  def handle_cast({:up, _peer, _at}, state), do: {:noreply, state}

  # The next leg, asked for by the other side under this stream's key, by
  # the peer the same id proved itself to.
  def handle_cast({:resume, %{hello: hello} = asked}, state) do
    cond do
      # First: one that ended broken is over too, and did not all arrive.
      state.ended != nil or state.deciding ->
        decided(state, asked, {:refuse, Codec.encode(:gone)})
        {:noreply, state}

      state.over ->
        decided(state, asked, {:refuse, Codec.encode(:done)})
        {:noreply, state}

      # From a connection that has ended, heard after the next one's; or a
      # second on this one, which no honest side asks for.
      Resume.stale?(state.newest, asked.at) ->
        decided(state, asked, {:refuse, Codec.encode(:busy)})
        {:noreply, state}

      true ->
        case Resume.link(state.r, hello) do
          {:ok, r} ->
            # The leg before may not have been heard to end yet.
            state = if state.leg, do: state |> detach() |> pause(), else: state
            decided(state, asked, {:accept, self()})
            state = %{state | r: r, newest: asked.at, first_leg: nil}
            done(resumed(greet(state, asked)))

          {:error, :broken} ->
            decided(state, asked, {:refuse, Codec.encode(:gone)})
            done(finish(state))
        end
    end
  end

  # A leg was accepted once it had been given up: the other side was not
  # told. One that never heard its stream was accepted has none to carry
  # on.
  def handle_cast({:unheard, peer, conn, id}, state) do
    if state.first_leg == {peer, conn, id} and state.ended == nil,
      do: done(finish(state)),
      else: handle_cast({:cancelled, peer, conn, id}, state)
  end

  # The other side has given up on a leg, or its connection has ended.
  def handle_cast({:cancelled, peer, conn, id}, state) do
    case state do
      %{leg: %{peer: ^peer, conn: ^conn, id: ^id}, deciding: true} ->
        {:stop, :normal, give_up(state)}

      %{leg: %{peer: ^peer, conn: ^conn, id: ^id}} ->
        done(lost(state))

      _ ->
        {:noreply, state}
    end
  end

  def handle_cast(:go, state), do: {:stop, :normal, state}

  # ---- what comes ----

  @impl true
  # The handler has decided (Tether.Peer.decide/5).
  def handle_info({:tether_stream_decided, _conn, _id, decision}, %{deciding: true} = state) do
    case decision do
      {:accept, _pid} ->
        decided(state, state.leg, {:accept, self()})
        done(ask(%{state | deciding: false}))

      {:refuse, _reason} ->
        decided(state, state.leg, decision)
        {:stop, :normal, %{state | over: true}}
    end
  end

  def handle_info({:late, :send}, %{sender: {from, _rest, _timer}} = state) do
    # Some of its bytes may have gone, so the stream can't be whole.
    GenServer.reply(from, {:error, :timeout})
    state = reset(%{state | sender: nil}, Codec.encode(:timeout))
    tell(state, {:closed, :timeout})
    done(state)
  end

  def handle_info({:late, :recv}, %{reader: {from, _timer}} = state) do
    GenServer.reply(from, {:error, :timeout})
    {:noreply, %{state | reader: nil}}
  end

  # Whoever opened it waits no longer: accepted, perhaps, by a side that
  # never said hello.
  def handle_info({:late, :open}, %{first: from} = state) when from != nil do
    GenServer.reply(from, {:error, :timeout})
    state = if state.leg, do: detach(state), else: state
    {:stop, :normal, %{state | first: nil, over: true}}
  end

  def handle_info({:late, _what}, state), do: {:noreply, state}

  # It was not carried on in time.
  def handle_info({:give_up, until}, %{until: until, ended: nil} = state),
    do: done(finish(state))

  def handle_info({:give_up, _until}, state), do: {:noreply, state}

  def handle_info(:again, %{leg: nil, opening: nil, ended: nil, over: false} = state),
    do: {:noreply, open_leg(state)}

  def handle_info(:again, state), do: {:noreply, state}

  def handle_info(:stop_handler, state), do: done(stop_handler(state))

  # Its handler has returned, whoever owns the stream now.
  def handle_info({:DOWN, ref, :process, _pid, _reason}, %{handler_ref: ref} = state),
    do: done(%{state | handler: nil, handler_ref: nil})

  def handle_info({:DOWN, ref, :process, _pid, reason}, %{owner_ref: ref} = state),
    do: owner_down(%{state | owner: nil, owner_ref: nil}, reason)

  def handle_info({:DOWN, ref, :process, _pid, _reason}, %{leg: %{mref: ref}} = state) do
    if state.deciding, do: {:stop, :normal, give_up(state)}, else: done(lost(state))
  end

  # The peer's answers, each to a request of this process's. One this no
  # longer waits for (its leg was left) is no one's.
  def handle_info(message, state) do
    with :no_reply <- answered(message, state.asking),
         :no_reply <- answered(message, state.telling),
         :no_reply <- answered(message, state.opening && elem(state.opening, 0)),
         :no_reply <- answered(message, state.leaving && elem(state.leaving, 0)) do
      {:noreply, state}
    else
      {request, answer} ->
        cond do
          request == state.asking ->
            done(asked(%{state | asking: nil}, answer))

          request == state.telling ->
            done(told(%{state | telling: nil}, answer))

          state.leaving != nil and request == elem(state.leaving, 0) ->
            with {:ok, %Tether.Stream{id: id, conn: conn}} <- answer,
                 do: leave(elem(state.leaving, 1), id, conn)

            {:noreply, %{state | leaving: nil}}

          true ->
            {_request, peer, at} = state.opening
            opened(%{state | opening: nil}, answer, peer, at)
        end
    end
  end

  defp answered(_message, nil), do: :no_reply

  defp answered(message, request) do
    case :gen_server.check_response(message, request) do
      :no_reply -> :no_reply
      {:reply, answer} -> {request, answer}
      {:error, _gone} -> {request, {:error, :disconnected}}
    end
  end

  # ---- legs ----

  # A leg was asked for, and answered.
  defp opened(state, {:ok, %Tether.Stream{id: id, conn: conn}}, peer, at) do
    state = if state.first, do: %{state | id: id}, else: state
    done(ask(%{state | leg: %{leg(peer, at, conn, id) | hello: ""}}))
  end

  # The first: whoever opened the stream is told why there is none.
  defp opened(%{first: from} = state, {:error, reason}, _peer, _at) when from != nil do
    GenServer.reply(from, {:error, reason})
    {:stop, :normal, %{state | first: nil, over: true}}
  end

  defp opened(state, {:error, {:refused, {:said, said}}}, _peer, _at) do
    case Tether.Stream.reason(said) do
      # The other side has had everything, and only its word of it was
      # lost.
      :done ->
        case Resume.settled(state.r) do
          {:ok, r} -> done(conclude(%{state | r: r}))
          {:error, :broken} -> done(finish(state))
        end

      :busy ->
        {:noreply, again(state)}

      _gone ->
        done(finish(state))
    end
  end

  defp opened(state, {:error, reason}, peer, at) do
    cond do
      reason == :busy -> {:noreply, again(state)}
      # Another connection has come up since.
      state.up not in [nil, {peer, at}] -> {:noreply, open_leg(state)}
      true -> {:noreply, %{state | up: nil}}
    end
  end

  defp again(state) do
    Process.send_after(self(), :again, @again_ms)
    state
  end

  defp open_leg(%{up: nil} = state), do: state

  defp open_leg(%{up: {peer, at}} = state) do
    {hello, r} = Resume.hello(state.r)
    request = {:stream_resume, state.open, state.key, hello, state.until}
    %{state | r: r, opening: {:gen_server.send_request(peer, request), peer, at}}
  end

  # `hello`: what has come of the other side's, or nil once it has it.
  # `greet`: this side's, until it has gone.
  defp leg(peer, at, conn, id) do
    %{
      peer: peer,
      mref: Process.monitor(peer),
      at: at,
      conn: conn,
      id: id,
      reading: Resume.reading(),
      hello: nil,
      greet: nil,
      closing: false
    }
  end

  # On the leg the other side opened, whose hello this side has.
  defp greet(state, %{peer: peer, at: at, conn: conn, id: id}) do
    {hello, r} = Resume.hello(state.r)
    %{state | r: r, leg: %{leg(peer, at, conn, id) | greet: hello}}
  end

  # Left: nothing more of it is read, and what it was asked is forgotten.
  defp detach(%{leg: leg} = state) do
    Process.demonitor(leg.mref, [:flush])
    leave(leg.peer, leg.id, leg.conn)
    %{state | leg: nil, asking: nil, telling: nil}
  end

  defp leave(peer, id, conn),
    do: :gen_server.send_request(peer, {:stream_reset, id, conn, Codec.encode(:left)})

  # Neither the leg it has nor one it asked for is wanted any more, nor is
  # it waited for.
  defp unlinked(state) do
    state = if state.leg, do: detach(state), else: state
    if state.timer, do: Process.cancel_timer(state.timer)

    leaving =
      case state.opening do
        {request, peer, _at} -> {request, peer}
        nil -> state.leaving
      end

    %{state | opening: nil, leaving: leaving, until: nil, timer: nil}
  end

  # The leg ended with its connection.
  defp lost(%{leg: nil} = state), do: state

  defp lost(%{first: from} = state) when from != nil do
    GenServer.reply(from, {:error, :interrupted})
    %{detach(state) | first: nil, owner: nil, ended: :disconnected}
  end

  defp lost(state) do
    leg = state.leg
    state = detach(state)

    cond do
      # The side that accepted has nothing left to do. The one that opened
      # opens a leg more, so that the other hears this side has it all.
      state.side == :accepted and Resume.over?(state.r) -> conclude(state)
      state.r.ms == 0 -> finish(state)
      true -> state |> pause() |> carry_on(leg)
    end
  end

  defp carry_on(%{side: :opened, up: {_peer, at}} = state, leg) when at != leg.at,
    do: open_leg(state)

  defp carry_on(state, _leg), do: state

  # A leg that ended before both sides had said hello on it carried nothing
  # on: the pause goes on, and so does its time.
  defp pause(%{until: until} = state) when until != nil, do: state

  defp pause(state) do
    until = now() + state.r.ms
    timer = Process.send_after(self(), {:give_up, until}, state.r.ms)

    unless Resume.complete?(state.r) do
      tell(state, :paused)

      Telemetry.stream_pause(
        state.meta,
        Codec.named(state.open),
        side(state),
        Resume.held(state.r)
      )
    end

    %{state | until: until, timer: timer}
  end

  defp resumed(state) do
    if state.timer, do: Process.cancel_timer(state.timer)

    unless Resume.complete?(state.r) do
      tell(state, :resumed)
      paused = state.r.ms - max(state.until - now(), 0)
      Telemetry.stream_resume(state.meta, Codec.named(state.open), side(state), paused)
    end

    ask(%{state | until: nil, timer: nil})
  end

  # ---- a leg's bytes ----

  # One request for them at a time. They are taken as they come: what the
  # other side sends is held to the window by Tether.Resume, not by the
  # leg, so its word that this side's bytes were read is never stuck
  # behind bytes no one has read.
  defp ask(%{leg: %{} = leg, asking: nil} = state) do
    request = {:stream_recv, leg.id, leg.conn, :infinity}
    %{state | asking: :gen_server.send_request(leg.peer, request)}
  end

  defp ask(state), do: state

  defp asked(%{leg: nil} = state, _answer), do: state

  defp asked(state, {:ok, bytes}) do
    bytes = IO.iodata_to_binary(bytes)

    case greeted(state, bytes) do
      {:ok, state, rest} -> state |> came(rest) |> ask()
      {:more, state} -> ask(state)
      :broken -> broken(state)
    end
  end

  defp asked(state, {:error, :disconnected}), do: lost(state)

  # The side that accepted closes the leg once the stream is over for it,
  # and that is its word that it has everything: what this side had yet to
  # say of the other's end or reset needs no saying.
  defp asked(%{side: :opened, leg: %{hello: nil} = leg} = state, :eof) do
    case Resume.settled(state.r) do
      {:ok, r} ->
        _ = :gen_server.send_request(leg.peer, {:stream_close, leg.id, leg.conn})
        left(%{state | r: r})

      {:error, :broken} ->
        broken(state)
    end
  end

  # The leg has ended and its connection has not. If the stream isn't over
  # whoever kept it there has gone.
  defp asked(state, _eof_or_reset),
    do: if(Resume.complete?(state.r), do: left(state), else: broken(state))

  defp left(state) do
    Process.demonitor(state.leg.mref, [:flush])
    conclude(%{state | leg: nil, telling: nil})
  end

  # The first bytes of a leg this side opened are the other side's hello.
  defp greeted(%{leg: %{hello: nil}} = state, bytes), do: {:ok, state, bytes}

  defp greeted(%{leg: %{hello: held} = leg} = state, bytes) do
    size = Resume.hello_bytes()

    case held <> bytes do
      <<hello::binary-size(^size), rest::binary>> ->
        case Resume.link(state.r, hello) do
          {:ok, r} -> {:ok, linked(%{state | r: r, leg: %{leg | hello: nil}}), rest}
          {:error, :broken} -> :broken
        end

      held ->
        {:more, %{state | leg: %{leg | hello: held}}}
    end
  end

  defp linked(%{first: nil} = state), do: resumed(state)

  defp linked(%{first: from} = state) do
    GenServer.reply(from, {:ok, handle(state)})
    %{state | first: nil}
  end

  defp came(%{leg: leg} = state, bytes),
    do: said(state, Resume.more(leg.reading, bytes))

  defp said(state, reading) do
    case Resume.decode(reading) do
      {:more, reading} ->
        put_in(state.leg.reading, reading)

      {:ok, said, reading} ->
        case Resume.came(state.r, said) do
          {:ok, r} ->
            before = state.r.their_reset
            state = %{state | r: r}

            if before == nil and r.their_reset != nil,
              do: tell(state, {:closed, {:reset, Tether.Stream.reason(r.their_reset)}})

            said(state, reading)

          {:error, _reason} ->
            broken(state)
        end

      {:error, :broken} ->
        broken(state)
    end
  end

  # The other side said what an honest one never does, or is not there.
  defp broken(%{first: from} = state) when from != nil, do: lost(state)
  defp broken(%{leg: nil} = state), do: state
  defp broken(state), do: state |> detach() |> finish()

  # What there is to say goes to the peer, one batch at a time.
  defp pump(%{leg: %{hello: nil} = leg, telling: nil, deciding: false} = state) do
    {bytes, r} = batch(state.r, List.wrap(leg.greet), 0)
    state = %{state | r: r}

    cond do
      bytes != [] ->
        request = {:stream_send, leg.id, leg.conn, IO.iodata_to_binary(bytes), :infinity}
        telling = :gen_server.send_request(leg.peer, request)
        %{state | telling: telling, leg: %{leg | greet: nil}}

      state.side == :accepted and Resume.over?(r) and not leg.closing ->
        telling = :gen_server.send_request(leg.peer, {:stream_close, leg.id, leg.conn})
        %{state | telling: telling, leg: %{leg | closing: true}}

      true ->
        state
    end
  end

  defp pump(state), do: state

  defp batch(r, bytes, size) when size < @batch do
    case Resume.next(r, @batch - size) do
      nil ->
        {bytes, r}

      {said, r} ->
        more = Resume.encode(said)
        batch(r, [bytes, more], size + IO.iodata_length(more))
    end
  end

  defp batch(r, bytes, _size), do: {bytes, r}

  # Handed to the connection, or its leg has ended: then the answer to
  # what was asked of it says so too, and that one is acted on.
  defp told(state, {:error, :disconnected}), do: lost(state)
  defp told(state, _answer), do: state

  # ---- after each thing that happened ----

  # Whoever waits is given what there is, the other side what there is to
  # say, and a stream that is done with is let go.
  defp done(%{ended: why} = state) when why != nil, do: drained(state)

  defp done(state) do
    state = state |> feed() |> serve() |> pump() |> linger()
    state = if state.side == :accepted and Resume.over?(state.r), do: over(state), else: state
    drained(state)
  end

  # Reset by either side, its handler may still be running, in something
  # that never looks at the stream: it is stopped after as long as a pause
  # may last. (One whose stream ended cleanly goes on to its own end.)
  defp linger(%{lingers: false, handler: pid, r: r} = state)
       when pid != nil and (r.reset != nil or r.their_reset != nil) do
    Process.send_after(self(), :stop_handler, max(r.ms, @least_ms))
    %{state | lingers: true}
  end

  defp linger(state), do: state

  # Known to be over: the leg may still be closing.
  defp over(%{over: true} = state), do: state

  defp over(state) do
    Keepers.over(state.keepers, self())
    %{state | over: true}
  end

  defp conclude(state), do: state |> unlinked() |> over()

  # The sender's bytes, as far as there is room to hold them.
  defp feed(%{sender: {from, bytes, timer}} = state) do
    cond do
      state.r.their_reset != nil ->
        cancel(timer)
        GenServer.reply(from, was_reset(state))
        %{state | sender: nil}

      true ->
        case Resume.offer(state.r, bytes) do
          {"", r} ->
            cancel(timer)
            GenServer.reply(from, :ok)
            %{state | r: r, sender: nil}

          {rest, r} ->
            %{state | r: r, sender: {from, rest, timer}}
        end
    end
  end

  defp feed(state), do: state

  defp serve(%{reader: {from, timer}} = state) do
    if readable?(state) do
      cancel(timer)
      {answer, state} = read(%{state | reader: nil})
      GenServer.reply(from, answer)
      state
    else
      state
    end
  end

  defp serve(state), do: state

  # Its owner has had all there is, and how it ended.
  defp read_out?(%{r: r} = state),
    do: r.unread_bytes == 0 and (state.eof or r.their_reset != nil or r.reset != nil)

  defp readable?(%{r: r}),
    do: r.unread_bytes > 0 or r.their_end or r.their_reset != nil or r.reset != nil

  defp read(%{r: r} = state) do
    cond do
      r.unread_bytes > 0 ->
        {bytes, r} = Resume.take(r)
        {{:ok, bytes}, %{state | r: r}}

      r.reset != nil or state.eof ->
        {{:error, :closed}, state}

      r.their_end ->
        {:eof, %{state | eof: true}}

      true ->
        {was_reset(state), state}
    end
  end

  # Nothing of it is left to read or to say, and its handler has returned
  # (or a peer that opens and resets would have any number of them
  # running): its place is given back, and
  # it stays a while only to say how it ended (Tether.Stream.Keepers).
  defp drained(state) do
    drained? =
      state.ended != nil or
        (state.over and state.leg == nil and state.handler == nil and
           (state.owner == nil or read_out?(state)))

    cond do
      not drained? ->
        {:noreply, state}

      state.owner == nil ->
        {:stop, :normal, %{state | over: true}}

      state.drained ->
        {:noreply, state}

      true ->
        Keepers.drained(state.keepers, self())
        {:noreply, %{state | drained: true}}
    end
  end

  # ---- how it ends ----

  defp was_reset(state), do: {:error, {:reset, {:said, state.r.their_reset}}}

  # Reset by this side: nothing more is read or taken, and the other side
  # is told after the bytes it was sent before. One that is complete has
  # ended, for both: what is unread is dropped, and nothing said.
  defp reset(%{r: r} = state, reason) do
    state = answer_all(state, {:error, :closed})

    cond do
      r.reset != nil or r.their_reset != nil -> state
      Resume.complete?(r) -> %{state | r: Resume.leave(r), eof: true}
      true -> %{state | r: Resume.abort(r, reason)}
    end
  end

  # As the peer has it for any stream (Tether.Peer.Core): an owner that
  # ended normally has closed its direction, and wants no more of the
  # other; one that crashed resets both. The stream stays until the other
  # side has heard.
  defp owner_down(%{first: from} = state, _reason) when from != nil,
    do: {:stop, :normal, %{state | first: nil, over: true}}

  defp owner_down(%{deciding: true} = state, _reason) do
    decided(state, state.leg, {:refuse, Codec.encode(:raised)})
    {:stop, :normal, %{state | over: true}}
  end

  defp owner_down(%{ended: nil} = state, reason) do
    r = state.r

    cond do
      Resume.complete?(r) or r.reset != nil ->
        done(answer_all(state, {:error, :closed}))

      not orderly?(reason) ->
        done(reset(state, Codec.encode(:owner_down)))

      true ->
        state = answer_all(%{state | r: Resume.finish(r)}, {:error, :closed})
        done(if r.their_end, do: state, else: reset(state, Codec.encode(:closed)))
    end
  end

  defp owner_down(state, _reason), do: {:stop, :normal, state}

  defp orderly?(reason), do: reason in [:normal, :shutdown] or match?({:shutdown, _}, reason)

  # There will be no other leg. A stream that was complete has lost nothing
  # by it, and what came is still there to be read, however the other side
  # took its leave. Any other is over as a stream is whose connection
  # ended: everyone told, a handler stopped, and nothing kept.
  defp finish(state) do
    if Resume.complete?(state.r), do: conclude(state), else: cut_off(unlinked(state))
  end

  defp cut_off(state) do
    state = answer_all(state, {:error, :disconnected})
    tell(state, {:closed, :disconnected})
    state = give_up(state)
    Keepers.gone(state.keepers, self())
    %{state | ended: :disconnected, r: Resume.new(state.r.window, state.r.ms)}
  end

  # Its handler goes with it.
  defp give_up(state), do: %{stop_handler(state) | over: true}

  defp stop_handler(%{handler: nil} = state), do: state

  defp stop_handler(state) do
    Process.demonitor(state.handler_ref, [:flush])

    try do
      Task.Supervisor.terminate_child(state.tasks, state.handler)
    catch
      :exit, _ -> :ok
    end

    %{state | handler: nil, handler_ref: nil}
  end

  defp answer_all(state, answer) do
    with {from, timer} <- state.reader do
      cancel(timer)
      GenServer.reply(from, answer)
    end

    with {from, _bytes, timer} <- state.sender do
      cancel(timer)
      GenServer.reply(from, answer)
    end

    %{state | reader: nil, sender: nil}
  end

  # ---- helpers ----

  # What decides on a leg the other side opened, said to its peer as a
  # handler's word is (Tether.Peer).
  defp decided(state, asked, decision) do
    Keepers.decided(state.keepers, asked)
    Keepers.answer(asked, decision)
  end

  # A binary of its own, not a part of the frame it came in.
  defp brief(open) when byte_size(open) <= @kept_open, do: :binary.copy(open)
  defp brief(open), do: Codec.encode(Codec.named(open))

  defp own(state, pid), do: %{state | owner: pid, owner_ref: Process.monitor(pid)}

  defp handle(state), do: %Tether.Stream{peer: self(), id: state.id, conn: 0}

  defp tell(%{owner: nil}, _what), do: :ok

  defp tell(state, what) do
    send(state.owner, {:tether_stream, handle(state), what})
    :ok
  end

  defp side(state), do: state.side

  defp late?(:infinity), do: false
  defp late?(by), do: by <= now()

  defp wait(_what, :infinity), do: nil
  defp wait(what, by), do: Process.send_after(self(), {:late, what}, max(by - now(), 0))

  defp cancel(nil), do: :ok
  defp cancel(timer), do: Process.cancel_timer(timer)

  defp now, do: System.monotonic_time(:millisecond)
end
