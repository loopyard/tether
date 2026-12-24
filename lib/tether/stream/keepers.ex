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
  # from `max_listener_bytes:`.
  use GenServer

  alias Tether.Codec
  alias Tether.Listener.Budget
  alias Tether.Stream.Keeper

  # Streams that ended stay to say how, for whoever still holds one: at
  # most as many as `Tether.Streams` keeps reasons.
  @kept 32
  # Keys of streams that were over, for the other side to be told so if
  # this side's word of it was lost.
  @kept_keys 1_024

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

  @doc "`name` or nil, and the process to say it has started (a listener's registrar), or nil."
  @spec start_link({GenServer.name() | nil, GenServer.server() | nil}) :: GenServer.on_start()
  def start_link({name, watcher}),
    do: GenServer.start_link(__MODULE__, watcher, if(name, do: [name: name], else: []))

  @doc "A leg the other side opened, for a new stream (`:accept`) or one kept here (`:resume`)."
  @spec asked(GenServer.server(), :accept | :resume, map()) :: :ok
  def asked(keepers, what, asked), do: GenServer.cast(keepers, {what, asked})

  @doc "The other side gave up on a leg, or its connection ended."
  @spec cancelled(GenServer.server(), pid(), integer(), pos_integer()) :: :ok
  def cancelled(keepers, peer, conn, id),
    do: GenServer.cast(keepers, {:cancelled, peer, conn, id})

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
       # of the listener's budget (nil once it holds nothing), and what to
       # say if it dies before it has answered.
       keepers: %{},
       # Those the other side opened, by scope and key.
       keys: %{},
       over: MapSet.new(),
       over_order: :queue.new(),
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
      %{{^scope, ^key} => pid} -> GenServer.cast(pid, {:resume, asked})
      _ -> refuse(asked, if({scope, key} in state.over, do: :done, else: :gone))
    end

    {:noreply, state}
  end

  def handle_cast({:cancelled, _peer, _conn, _id} = cancelled, state) do
    for {pid, %{side: :accepted}} <- state.keepers, do: GenServer.cast(pid, cancelled)
    {:noreply, state}
  end

  def handle_cast({:up, scope, peer, at}, state) do
    for {pid, %{side: :opened, scope: ^scope}} <- state.keepers,
        do: GenServer.cast(pid, {:up, peer, at})

    {:noreply, state}
  end

  def handle_cast({:over, pid}, state) do
    case state.keepers do
      %{^pid => %{side: :accepted, scope: scope, key: key}} ->
        {:noreply, state |> forget_key(pid) |> remember({scope, key})}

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
    if keeper.leg, do: refuse(keeper.leg, :raised)
    state = state |> give(pid) |> forget_key(pid)
    drained = :queue.filter(&(&1 != pid), state.drained)
    {:noreply, %{state | keepers: Map.delete(state.keepers, pid), drained: drained}}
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
    open = Enum.count(state.keepers, fn {_, k} -> k.scope == scope and k.live end)

    with true <- open < asked.limit,
         :ok <- Budget.take(asked.budget, held) do
      args = Map.merge(asked, %{keepers: self(), tasks: state.tasks})
      {:ok, pid} = DynamicSupervisor.start_child(state.sup, {Keeper, args})
      Process.monitor(pid)

      keeper = %{
        scope: scope,
        key: asked.key,
        side: asked.side,
        live: true,
        held: held,
        budget: asked.budget,
        from: Map.get(asked, :from),
        leg: if(asked.side == :accepted, do: Map.take(asked, [:peer, :conn, :id]))
      }

      keys =
        if asked.side == :accepted,
          do: Map.put(state.keys, {scope, asked.key}, pid),
          else: state.keys

      {:ok, %{state | keepers: Map.put(state.keepers, pid, keeper), keys: keys}}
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

  defp remember(state, key) do
    over = MapSet.put(state.over, key)
    order = :queue.in(key, state.over_order)

    if :queue.len(order) > @kept_keys do
      {{:value, old}, order} = :queue.out(order)
      %{state | over: MapSet.delete(over, old), over_order: order}
    else
      %{state | over: over, over_order: order}
    end
  end

  defp refuse(%{peer: peer, conn: conn, id: id}, reason) do
    send(peer, {:tether_stream_decided, conn, id, {:refuse, Codec.encode(reason)}})
    :ok
  end
end
