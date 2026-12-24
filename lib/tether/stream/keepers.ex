defmodule Tether.Stream.Keepers do
  @moduledoc false
  # The streams of one side that outlive their connections (`resume:`,
  # `Tether.Stream.open/3`): one process each (`Tether.Stream.Keeper`),
  # started, found and counted here.
  #
  # A client's peer has one of these under its own supervisor, from the
  # first such stream: the peer is there across connections. A listener's
  # peer is not, so a listener has one for all of them, beside its peers.
  # Either way it goes, and every stream and handler of it, when what
  # started it goes.
  #
  # Whose a stream is comes from the handshake. A listener's streams are
  # kept under the id `authenticate:` gave (`scope`), and a leg is matched
  # to a stream only under the same id, by a key of 16 random bytes that
  # only the two ends have seen: another id that says the key is told what
  # one that made it up is, `:gone`.
  #
  # What is held is bounded: `max_streams:` of them to an id, whether or
  # not connected, and on a listener the two windows of each are taken
  # from `max_listener_bytes:`. A stream has its place until its handler
  # has returned.
  #
  # So is what waits here to be done. A peer asks of at most `max_streams:`
  # legs at once, and is told (`:tether_stream_let_go`) when one it no
  # longer wants has been let go, before which it asks no more than as many
  # again (`Tether.Peer`): a client that opens and resets without end is
  # refused `:busy`, and fills no queue.
  use GenServer

  alias Tether.Codec
  alias Tether.Listener.Budget
  alias Tether.Stream.Keeper

  # Streams that ended stay to say how, for whoever still holds one: at
  # most as many as `Tether.Streams` keeps reasons.
  @kept 32
  # Keys of streams that were over, for the other side to be told so if
  # this side's word of it was lost: for each id as many as it may have
  # streams, so that no other can push them out, and for so many ids.
  @kept_scopes 1_024

  @doc false
  @spec child_spec(term()) :: Supervisor.child_spec()
  def child_spec(args) do
    %{
      id: __MODULE__,
      start: {__MODULE__, :start_link, [args]},
      restart: :temporary,
      shutdown: 5_000
    }
  end

  @doc """
  `name` or nil, the process to say it has started (a listener's
  registrar) or nil, and `hibernate_after:`.
  """
  @spec start_link({GenServer.name() | nil, GenServer.server() | nil, timeout()}) ::
          GenServer.on_start()
  def start_link({name, watcher, hibernate_after}) do
    options = [hibernate_after: hibernate_after] ++ if(name, do: [name: name], else: [])
    GenServer.start_link(__MODULE__, watcher, options)
  end

  @doc "A leg the other side opened, for a new stream (`:accept`) or one kept here (`:resume`)."
  @spec asked(GenServer.server(), :accept | :resume, map()) :: :ok
  def asked(keepers, what, asked), do: GenServer.cast(keepers, {what, asked})

  @doc """
  The other side gave up on a leg not yet decided on, or its connection
  ended. The calling peer is sent `:tether_stream_let_go` once that is seen
  to. (Of a leg that was accepted, its peer tells who did.)
  """
  @spec cancelled(GenServer.server(), integer(), pos_integer()) :: :ok
  def cancelled(keepers, conn, id),
    do: GenServer.cast(keepers, {:cancelled, self(), conn, id})

  @doc "What a leg is known by, on this side."
  @spec leg(map()) :: {pid(), integer(), pos_integer()}
  def leg(%{peer: peer, conn: conn, id: id}), do: {peer, conn, id}

  @doc "A keeper has decided on a leg, and says so to its peer itself."
  @spec decided(pid(), map()) :: :ok
  def decided(keepers, asked), do: GenServer.cast(keepers, {:decided, leg(asked)})

  @doc "What was decided on a leg, said to its peer: `{:accept, keeper}` or `{:refuse, reason}`."
  @spec answer(map(), {:accept, pid()} | {:refuse, binary()}) :: :ok
  def answer(%{peer: peer, conn: conn, id: id}, decision) do
    send(peer, {:tether_stream_kept, conn, id, decision})
    :ok
  end

  @doc "A connection to `scope` is up: of two, the one with the greater `at` is the newer."
  @spec up(GenServer.server(), term(), pid(), {integer(), integer()}) :: :ok
  def up(keepers, scope, peer, at), do: GenServer.cast(keepers, {:up, scope, peer, at})

  @doc "A keeper's stream is over: the other side is told so if it asks."
  @spec over(pid(), pid()) :: :ok
  def over(keepers, keeper), do: GenServer.cast(keepers, {:over, keeper})

  @doc "A keeper's stream ended with something not carried."
  @spec gone(pid(), pid()) :: :ok
  def gone(keepers, keeper), do: GenServer.cast(keepers, {:gone, keeper})

  @doc "A keeper holds nothing any more."
  @spec drained(pid(), pid()) :: :ok
  def drained(keepers, keeper), do: GenServer.cast(keepers, {:drained, keeper})

  @impl true
  def init(watcher) do
    Process.flag(:trap_exit, true)
    if watcher, do: send(GenServer.whereis(watcher), {:holds, self()})
    {:ok, tasks} = Task.Supervisor.start_link()
    {:ok, sup} = DynamicSupervisor.start_link(strategy: :one_for_one)

    {:ok,
     %{
       tasks: tasks,
       sup: sup,
       # Each keeper: its stream's scope and key, its side, what it holds
       # of the listener's budget (nothing once not `live`), and whom to
       # tell if it dies before it has answered.
       keepers: %{},
       # And those of each scope.
       scopes: %{},
       # Which keeper is to decide on each leg not yet decided on.
       legs: %{},
       # Those the other side opened, by scope and key.
       keys: %{},
       # The keys of each scope's streams that were over, the last first,
       # and when the last of them was.
       over: %{},
       clock: 0,
       drained: :queue.new()
     }}
  end

  @impl true
  def handle_call({:open, asked}, {owner, _tag} = from, state) do
    asked =
      Map.merge(asked, %{
        side: :opened,
        key: :crypto.strong_rand_bytes(16),
        owner: owner,
        from: from
      })

    case start(state, asked) do
      {:ok, state} -> {:noreply, state}
      {:error, :busy} -> {:reply, {:error, :busy}, state}
    end
  end

  @impl true
  def handle_cast({:accept, asked}, state) do
    asked = Map.put(asked, :side, :accepted)

    with false <- is_map_key(state.keys, {asked.scope, asked.key}),
         {:ok, state} <- start(state, asked) do
      {:noreply, state}
    else
      _ ->
        refuse(asked, :busy)
        {:noreply, state}
    end
  end

  def handle_cast({:resume, %{scope: scope, key: key} = asked}, state) do
    case state.keys do
      %{{^scope, ^key} => pid} ->
        GenServer.cast(pid, {:resume, asked})
        {:noreply, put_in(state.legs[leg(asked)], {pid, :resume})}

      _ ->
        refuse(asked, if(over?(state, scope, key), do: :done, else: :gone))
        {:noreply, state}
    end
  end

  def handle_cast({:cancelled, peer, conn, id} = cancelled, state) do
    {found, legs} = Map.pop(state.legs, {peer, conn, id})
    with {pid, _what} <- found, do: GenServer.cast(pid, cancelled)
    send(peer, :tether_stream_let_go)
    {:noreply, %{state | legs: legs}}
  end

  def handle_cast({:decided, leg}, state),
    do: {:noreply, %{state | legs: Map.delete(state.legs, leg)}}

  def handle_cast({:up, scope, peer, at}, state) do
    for pid <- Map.get(state.scopes, scope, []),
        state.keepers[pid].side == :opened,
        do: GenServer.cast(pid, {:up, peer, at})

    {:noreply, state}
  end

  def handle_cast({:over, pid}, state) do
    case state.keepers do
      %{^pid => %{side: :accepted} = keeper} ->
        {:noreply, state |> forget_key(pid) |> remember(keeper)}

      _ ->
        {:noreply, state}
    end
  end

  def handle_cast({:gone, pid}, state), do: {:noreply, forget_key(state, pid)}

  def handle_cast({:drained, pid}, state) do
    state = give(state, pid)
    drained = :queue.in(pid, state.drained)

    if :queue.len(drained) > @kept do
      {{:value, old}, drained} = :queue.out(drained)
      GenServer.cast(old, :go)
      {:noreply, %{state | drained: drained}}
    else
      {:noreply, %{state | drained: drained}}
    end
  end

  @impl true
  def handle_info({:DOWN, _ref, :process, pid, _reason}, state)
      when is_map_key(state.keepers, pid) do
    keeper = Map.fetch!(state.keepers, pid)
    # One that crashed before it answered: whoever waits is told. One
    # that has answered has been heard, and this is dropped.
    if keeper.from, do: GenServer.reply(keeper.from, {:error, :interrupted})
    {left, legs} = Map.split_with(state.legs, fn {_leg, {of, _what}} -> of == pid end)

    # Legs it had not decided on: its first, if it crashed, or one that
    # came as its stream ended.
    for {{peer, conn, id}, {_pid, what}} <- left do
      why =
        cond do
          what == :accept -> :raised
          over?(state, keeper.scope, keeper.key) -> :done
          true -> :gone
        end

      refuse(%{peer: peer, conn: conn, id: id}, why)
    end

    state = state |> give(pid) |> forget_key(pid)

    scopes =
      case List.delete(state.scopes[keeper.scope], pid) do
        [] -> Map.delete(state.scopes, keeper.scope)
        pids -> Map.put(state.scopes, keeper.scope, pids)
      end

    drained = :queue.filter(&(&1 != pid), state.drained)
    keepers = Map.delete(state.keepers, pid)
    {:noreply, %{state | keepers: keepers, scopes: scopes, legs: legs, drained: drained}}
  end

  # Either supervisor ending takes this, and so every stream, with it.
  def handle_info({:EXIT, pid, reason}, state) when pid in [state.sup, state.tasks],
    do: {:stop, reason, state}

  def handle_info(_message, state), do: {:noreply, state}

  # The keepers first, each telling who holds its stream; then whatever
  # handlers are left.
  @impl true
  def terminate(_reason, state) do
    for sup <- [state.sup, state.tasks] do
      try do
        Supervisor.stop(sup, :shutdown)
      catch
        :exit, _ -> :ok
      end
    end

    for {_pid, %{held: held, budget: budget}} <- state.keepers, do: Budget.give(budget, held)
    :ok
  end

  # Both windows of it are held at most: what came and was not read, and
  # what was sent and not said to be read.
  defp start(state, asked) do
    held = 2 * asked.window
    scope = asked.scope
    ours = Map.get(state.scopes, scope, [])
    open = Enum.count(ours, &state.keepers[&1].live)

    with true <- open < asked.limit,
         :ok <- Budget.take(asked.budget, held) do
      args = Map.merge(asked, %{keepers: self(), tasks: state.tasks})
      {:ok, pid} = DynamicSupervisor.start_child(state.sup, {Keeper, args})
      Process.monitor(pid)

      keeper = %{
        scope: scope,
        key: asked.key,
        side: asked.side,
        limit: asked.limit,
        live: true,
        held: held,
        budget: asked.budget,
        from: Map.get(asked, :from)
      }

      state = %{
        state
        | keepers: Map.put(state.keepers, pid, keeper),
          scopes: Map.put(state.scopes, scope, [pid | ours])
      }

      if asked.side == :accepted do
        keys = Map.put(state.keys, {scope, asked.key}, pid)
        {:ok, %{state | keys: keys, legs: Map.put(state.legs, leg(asked), {pid, :accept})}}
      else
        {:ok, state}
      end
    else
      _ -> {:error, :busy}
    end
  end

  # What a stream held is given back, once.
  defp give(state, pid) do
    case state.keepers do
      %{^pid => %{live: true} = keeper} ->
        :ok = Budget.give(keeper.budget, keeper.held)
        put_in(state.keepers[pid], %{keeper | live: false, held: 0})

      _ ->
        state
    end
  end

  defp forget_key(state, pid) do
    case state.keepers do
      %{^pid => %{side: :accepted, scope: scope, key: key}} ->
        case state.keys do
          %{{^scope, ^key} => ^pid} -> %{state | keys: Map.delete(state.keys, {scope, key})}
          _ -> state
        end

      _ ->
        state
    end
  end

  defp remember(state, %{scope: scope, key: key, limit: limit}) do
    {_when, keys} = Map.get(state.over, scope, {0, []})
    over = Map.put(state.over, scope, {state.clock, Enum.take([key | keys], limit)})

    over =
      if map_size(over) > @kept_scopes do
        {oldest, _} = Enum.min_by(over, fn {_scope, {at, _keys}} -> at end)
        Map.delete(over, oldest)
      else
        over
      end

    %{state | over: over, clock: state.clock + 1}
  end

  defp over?(state, scope, key) do
    case state.over do
      %{^scope => {_when, keys}} -> key in keys
      _ -> false
    end
  end

  defp refuse(asked, reason), do: answer(asked, {:refuse, Codec.encode(reason)})
end
