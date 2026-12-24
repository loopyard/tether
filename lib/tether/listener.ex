defmodule Tether.Listener do
  @moduledoc """
  The side that listens: accepts connections from clients
  (`Tether.Client`) and starts a server peer for each. Start it under
  your application's supervisor:

      children = [
        {Tether.Listener,
         name: Coffee.Shops,
         protocol: "coffee",
         versions: [1, 2],
         handler: Coffee.Headquarters,
         port: 4100,
         secret: {System, :fetch_env!, ["COFFEE_SECRET"]},
         authenticate: fn hello -> {:ok, hello.shop} end}
      ]

  Its pid or `name:` is what `Tether.broadcast/2`, `Tether.peers/1`,
  `Tether.whereis/2` and `Tether.address/1` take. Each peer it starts is
  the process you `Tether.call/3` and `Tether.cast/2` to talk to that
  client.

  It keeps which peer is which by the id `authenticate:` gave it: when a
  client with an id that is already connected finishes its handshake and
  says `:here`, the older connection is closed. The newest wins, so a hung
  old connection can never speak alongside its replacement; and it wins
  only by being there, so a handshake its client has given up on replaces
  no one.

  ## Its processes

  A listener is a `Supervisor` of four children, `:rest_for_one`,
  started in this order:

    * the registrar (`Tether.Listener.Registrar`), which holds the
      listening socket and carries out what `Tether.Listener.Registry`'s
      and `Tether.Listener.Admission`'s rules say to do;
    * what keeps the streams opened with `resume:` (`Tether.Stream.open/3`)
      while their connections come and go;
    * a `DynamicSupervisor` of the server peers;
    * the acceptor (`Tether.Listener.Acceptor`), which takes each
      connection and asks the registrar for a peer to hand it to.

  So a stop is ordered and waits: the acceptor goes first and nothing new
  comes in; then each peer, its handlers given `shutdown_grace_ms:` to
  finish; then the streams still kept; last the registrar, which closes the listening socket. When the
  stop returns, nothing the listener started is running.

  An acceptor that crashes, or a peers' supervisor, is started again by
  the listener, as any child is. The registrar and the acceptor are
  `significant` (see `Supervisor`'s automatic shutdown): the registrar
  ending, or the acceptor finding the listening socket closed, stops the
  listener as `:shutdown` (the second with a warning saying why), for
  whatever supervises it to start it again.

  Which peer is connected under which id is kept in an Elixir `Registry`,
  under `{listener, id}`, so `Tether.peers/1`, `Tether.whereis/2` and
  `Tether.address/1` read it without asking any of the listener's processes. A peer can be named
  `{:via, Tether.Listener, {listener, id}}`.

  ## Who may connect

  `authenticate:` is `fn hello -> {:ok, id} | {:ok, id, assigns} |
  {:error, reason} end`, called once the client proved the secret. The hello is a map of plain
  data and no more than that: `authenticate:` checks what it reads from
  it. It runs in a process of its own: if it
  raises, or takes longer than `authenticate_timeout:`, the client is
  refused `:not_allowed`, and one that is too slow is killed and logged.
  The id names the peer, and a newer connection under the same id
  replaces the older. The assigns are given to the handler, as
  `peer.assigns`.

  An `authenticate:` that takes two, here or on a client, is also given
  who the link says the other end is: `fn hello, identity`, with
  `identity.certificate` the certificate it presented over TLS (DER, and
  already checked by TLS against your authority when you ask for one with
  `socket: [verify: :verify_peer, fail_if_no_peer_cert: true]`), or nil.
  With an `identity:` of this side's own, `identity.name` is the name in
  that certificate. An id taken from the certificate is one a client
  cannot claim by saying so, which a shared secret alone can't give you.

  ## Options

  #{Tether.Options.docs(:listener)}
  """
  use Supervisor

  import Kernel, except: [send: 2]

  alias Tether.Listener.{Acceptor, Registrar}
  alias Tether.Options

  # Where each listener's registrar and peers' supervisor are found, under
  # `{:registrar, sup}` and `{:peers, sup}`, and each of its peers under
  # `{sup, id}`. `sup` is the listener's own pid.
  @names Tether.Listeners

  @doc """
  Start a listener linked to the caller. Gives `{:ok, pid}` once it is
  listening, so `Tether.address/1` says where.

  The options are checked here, before anything is started: a mistake (a
  misspelled option, one only a client takes, a limit that isn't a
  positive integer, a timeout of `:infinity`) raises `ArgumentError`
  naming it. An address it can't listen at, or a `secret:` or
  `identity:` given as a function that gives something unusable, is
  `{:error, reason}`.
  """
  @spec start_link(keyword()) :: Supervisor.on_start()
  def start_link(opts) do
    # Checked here, in the caller, before anything is started.
    options = Options.validate!(opts, :listener)
    start(options, asked(options), nil, true)
  end

  @doc """
  The child spec `{Tether.Listener, opts}` gives: a `:permanent`
  supervisor, with `id:` (default `Tether.Listener`). The options are
  checked as it is built, as `start_link/1` checks them; the spec holds
  them as given, so a `secret:` given as a function is a function there.
  """
  @spec child_spec(keyword()) :: Supervisor.child_spec()
  def child_spec(opts) do
    # Checked now, in whoever builds the supervisor's children; the spec
    # holds the options as given, and start_link/1 checks them again.
    options = Options.validate!(opts, :listener)

    %{
      id: options.id || __MODULE__,
      start: {__MODULE__, :start_link, [Options.given(opts)]},
      type: :supervisor
    }
  end

  @impl true
  def init(nil),
    do: Supervisor.init([], strategy: :rest_for_one, auto_shutdown: :any_significant)

  # A listener killed outright is started again by its supervisor at
  # once, and what it held (the port, the path, the address) is let go a
  # moment later, when its registrar has noticed and gone. Three quick
  # tries would then be three failures, and a supervisor that gives up.
  # So each registrar says what it was asked to listen at, and under which
  # listener (Tether.Listening); a start that finds its address in use,
  # held by a registrar whose listener is dead, waits for that registrar
  # to go and starts again. It waits on the going itself, not on a clock:
  # a busy machine can take seconds to get round to it. The clock is only
  # the most it will wait. An address anything else holds is an error at
  # once.
  #
  # `until`: nil until a predecessor has been seen going; from then, when
  # to give up. `again`: whether an address found taken by no one going
  # is tried once more: its holder can have been a predecessor that went
  # between the link looking and this looking.
  @address_ms 30_000
  @address_step 10

  defp start(options, asked, until, again) do
    case start_tree(options) do
      # A port or an address says :eaddrinuse; a :local path, {:in_use, path}.
      {:error, reason} = taken
      when reason == :eaddrinuse or (is_tuple(reason) and elem(reason, 0) == :in_use) ->
        now = System.monotonic_time(:millisecond)
        going = going(asked)

        cond do
          going != [] ->
            until = until || now + @address_ms
            gone(going, max(until - now, 0))
            if now < until, do: start(options, asked, until, again), else: taken

          # Its predecessor has gone; what it held follows a moment after.
          until != nil and now < until ->
            Process.sleep(@address_step)
            start(options, asked, until, again)

          again ->
            start(options, asked, until, false)

          true ->
            taken
        end

      started ->
        started
    end
  end

  # Started empty, and its children added one by one: so the
  # options, which may hold a secret given as a value, are neither this
  # supervisor's own argument nor in a child spec it keeps (a supervisor
  # keeps no arguments for a `:temporary` child). Whatever `:sys.get_status/1`
  # or a crash report shows of it, it shows no secret.
  defp start_tree(options) do
    name = if options.name, do: [name: options.name], else: []

    with {:ok, sup} <- Supervisor.start_link(__MODULE__, nil, name) do
      case start_children(sup, options) do
        :ok ->
          {:ok, sup}

        {:error, reason} ->
          # As a supervisor that fails in init/1: the caller is told why,
          # and has no exit to read.
          Process.unlink(sup)
          Supervisor.stop(sup)

          receive do
            {:EXIT, ^sup, _} -> :ok
          after
            0 -> :ok
          end

          {:error, reason}
      end
    end
  end

  # The registrar is `:temporary` (so its arguments, the options, aren't
  # kept), and significant: it holds the listening socket, and the
  # listener ends when it does. The acceptor is started again when it
  # crashes, and ends the listener when it ends on its own: only the
  # listening socket closing does that.
  defp start_children(sup, options) do
    children = [
      %{
        id: Registrar,
        start: {Registrar, :start_link, [{options, sup}]},
        restart: :temporary,
        significant: true
      },
      # Streams that outlive a connection, and so its peer. They stop after
      # the peers do.
      Tether.Stream.Keepers.child_spec(
        {name(sup, :keepers), name(sup, :registrar), options.hibernate_after}
      )
      |> Map.merge(%{restart: :permanent, shutdown: 5_000}),
      %{
        id: :peers,
        start:
          {DynamicSupervisor, :start_link,
           [
             [
               strategy: :one_for_one,
               max_children: options.max_peers,
               name: name(sup, :peers)
             ]
           ]},
        type: :supervisor
      },
      %{
        id: Acceptor,
        start: {Acceptor, :start_link, [sup]},
        restart: :transient,
        significant: true,
        shutdown: :brutal_kill
      }
    ]

    Enum.reduce_while(children, :ok, fn child, :ok ->
      case Supervisor.start_child(sup, child) do
        {:ok, _} -> {:cont, :ok}
        # The reason alone: what comes with it is the child, options and all.
        {:error, {reason, _child}} -> {:halt, {:error, reason}}
      end
    end)
  end

  # The registrars of this BEAM's listeners, asked for the same, that are
  # on their way out: each with its listener dead, and itself not yet.
  defp going(asked) do
    for {registrar, sup} <- Registry.lookup(Tether.Listening, asked),
        not Process.alive?(sup),
        do: registrar
  end

  # Wait for each to be gone, `ms` at most in all.
  defp gone(registrars, ms) do
    until = System.monotonic_time(:millisecond) + ms

    for registrar <- registrars do
      ref = Process.monitor(registrar)

      receive do
        {:DOWN, ^ref, :process, _, _} -> :ok
      after
        max(until - System.monotonic_time(:millisecond), 0) -> Process.demonitor(ref, [:flush])
      end
    end

    :ok
  end

  @doc false
  # What a listener was asked to listen at: two listeners asked for the
  # same can't both have it.
  @spec asked(Options.t()) :: term()
  def asked(options),
    do: {options.transport, options.port, Map.take(options, [:ip, :address, :path])}

  @doc false
  # A part of the listener `sup`, by name.
  @spec name(pid(), :registrar | :peers | :keepers) :: {:via, Registry, {atom(), term()}}
  def name(sup, part), do: {:via, Registry, {@names, {part, sup}}}

  @doc false
  # Tether.address/1.
  @spec port(Tether.listener()) :: Tether.Transport.where() | nil
  def port(listener) do
    case listening(listener) do
      {_sup, where} -> where
      nil -> nil
    end
  end

  @doc false
  # Tether.peers/1.
  @spec peers(Tether.listener()) :: [{term(), Tether.peer()}]
  def peers(listener) do
    case listening(listener) do
      {sup, _where} ->
        Registry.select(@names, [{{{sup, :"$1"}, :_, :"$2"}, [], [{{:"$1", :"$2"}}]}])

      nil ->
        []
    end
  end

  @doc false
  # Tether.whereis/2.
  @spec whereis(Tether.listener(), term()) :: Tether.peer() | nil
  def whereis(listener, id) do
    with {sup, _where} <- listening(listener),
         [{_registrar, pid}] <- Registry.lookup(@names, {sup, id}) do
      pid
    else
      _ -> nil
    end
  end

  @doc false
  # What the registrar says of the listener (Tether.listener_info/1),
  # or nil for one that is not running or too busy to answer in `timeout`.
  @spec info(Tether.listener(), timeout()) :: map() | nil
  def info(listener, timeout) do
    with {sup, _where} <- listening(listener) do
      GenServer.call(name(sup, :registrar), :info, timeout)
    end
  catch
    :exit, _ -> nil
  end

  @doc false
  # Every peer the listener runs, whatever it is doing: in its handshake,
  # up, or lingering after it was replaced. None for a listener that is
  # not running.
  @spec all_peers(Tether.listener()) :: [pid()]
  def all_peers(listener) do
    case listening(listener) do
      {sup, _where} ->
        for {_, pid, _, _} <- DynamicSupervisor.which_children(name(sup, :peers)),
            is_pid(pid),
            do: pid

      nil ->
        []
    end
  catch
    :exit, _ -> []
  end

  @doc false
  # Whether the listener is running: `:ok`, or `{:error, :disconnected}`,
  # as a peer that isn't running answers.
  @spec running(Tether.listener()) :: :ok | {:error, :disconnected}
  def running(listener),
    do: if(listening(listener), do: :ok, else: {:error, :disconnected})

  # The listener's pid and where it listens, while its registrar is
  # there to say; nil for a listener that is gone, or not yet listening.
  # The registrar's entries go a moment after it does, so it is asked
  # whether it is alive.
  defp listening(listener) do
    with sup when is_pid(sup) <- GenServer.whereis(Tether.resolve_registry(listener)),
         [{registrar, where}] when where != nil <- Registry.lookup(@names, {:registrar, sup}),
         true <- Process.alive?(registrar) do
      {sup, where}
    else
      _ -> nil
    end
  end

  # `{:via, Tether.Listener, {listener, id}}` names the peer connected
  # under `id`. A name is given by `authenticate:`, never registered.

  @doc false
  @spec whereis_name({Tether.listener(), term()}) :: pid() | :undefined
  def whereis_name({listener, id}), do: whereis(listener, id) || :undefined

  @doc false
  @spec send({Tether.listener(), term()}, term()) :: pid()
  def send({listener, id} = name, message) do
    case whereis(listener, id) do
      nil ->
        :erlang.error(:badarg, [name, message])

      pid ->
        Kernel.send(pid, message)
        pid
    end
  end

  @doc false
  @spec register_name(term(), pid()) :: :no
  def register_name(_name, _pid), do: :no

  @doc false
  @spec unregister_name(term()) :: :ok
  def unregister_name(_name), do: :ok
end

defmodule Tether.Listener.Registrar do
  @moduledoc false
  # The listener's state: the listening socket, which peer is which (the
  # rules are Tether.Listener.Registry's, as data; this process carries
  # out what they say to do, and keeps the index in Tether.Listeners
  # that Tether.Listener.peers/1 and whereis/2 read), and which peers
  # are still in their handshake (Tether.Listener.Admission's), and
  # how many came from each address (Tether.Listener.Addresses').
  use GenServer

  alias Tether.{Peer, Transport}
  alias Tether.Listener.{Addresses, Admission, Budget, Registry}

  @spec start_link({Tether.Options.t(), pid()}) :: GenServer.on_start()
  def start_link({options, sup}),
    do:
      GenServer.start_link(__MODULE__, {options, sup},
        name: Tether.Listener.name(sup, :registrar)
      )

  # How long an id's replaced runs are remembered once it has gone: as
  # long as its client might take to notice a drop and dial again.
  defp grace(options), do: options.dead_after_ms + options.heartbeat_ms

  @impl true
  def init({given, sup}) do
    Process.flag(:trap_exit, true)

    # What `secret:` and `identity:` were given as is called here, to
    # check what it gives and to listen with it; what this process keeps
    # for its peers is the options as given (each peer calls them too).
    opts = Tether.Options.resolved!(given)

    # Tried once: Tether.Listener.start_link/1 waits for a predecessor
    # that still holds the address, and starts again.
    case Transport.listen(opts.transport, opts.port, Tether.Options.to_list(opts)) do
      {:ok, listen} ->
        # Asked once, while the socket is surely open: where it listens
        # doesn't change, and a socket closing later would answer with an
        # error where a port is expected.
        {:ok, where} = Transport.port(listen)
        key = {:registrar, sup}
        {_, _} = Elixir.Registry.update_value(Tether.Listeners, key, fn _ -> where end)

        {:ok, _} =
          Elixir.Registry.register(Tether.Listening, Tether.Listener.asked(opts), sup)

        # What all its peers hold of their clients' calls and casts,
        # held to max_listener_bytes (Budget). This process owns its
        # table, and gives back what a peer held when it goes.
        budget = Budget.new(opts.max_listener_bytes)

        state = %{
          listen: listen,
          sup: sup,
          grace: grace(opts),
          peer: %{
            given
            | listener: self(),
              role: :server,
              budget: budget,
              keepers: Tether.Listener.name(sup, :keepers)
          },
          budget: budget,
          # A peer is given this long to stop: its handlers' grace, and
          # a little for itself.
          peer_shutdown: Peer.shutdown(opts),
          registry: Registry.new(),
          # Peers started and not yet registered: still in their
          # handshake, and held to max_handshakes.
          admission: Admission.new(opts.max_handshakes),
          addresses: Addresses.new(opts.max_peers_per_address),
          watched: MapSet.new(),
          # What Tether.listener_info/1 says: where, over what, its
          # limits, and how many connections it took and turned away.
          info: %{
            address: where,
            link: opts.transport,
            protocol: opts.protocol,
            max_peers: opts.max_peers,
            max_handshakes: opts.max_handshakes,
            max_peers_per_address: opts.max_peers_per_address,
            max_listener_bytes: opts.max_listener_bytes
          },
          accepted: 0,
          turned_away: 0
        }

        {:ok, state}

      {:error, reason} ->
        {:stop, reason}
    end
  end

  # This state can be printed (`:sys.get_status/1`, a crash report):
  # never with a secret or a key that was given as a value. A TLS
  # listening socket holds the options it listens with, the identity's
  # key among them, so it is shown as which link it is and no more.
  @impl true
  def format_status(status) do
    Map.new(status, fn
      {:state, %{peer: peer, listen: listen} = state} ->
        peer = %{peer | secret: :redacted, identity: :redacted, socket: :redacted}
        {:state, %{state | peer: peer, listen: redact_listen(listen)}}

      other ->
        other
    end)
  end

  defp redact_listen(%Transport{} = listen), do: %{listen | socket: :redacted}
  defp redact_listen(other), do: other

  @impl true
  def handle_call(:listen, _from, state), do: {:reply, state.listen, state}

  # The acceptor has a connection: a peer for it, unless as many as
  # max_handshakes are still in theirs. Those have proven nothing yet, so
  # they are held to a number of their own, apart from max_peers.
  # Whether it may is a rule, as data (Admission.admit/1). Past max_peers
  # it is the supervisor that refuses to start it (`max_children`): that
  # count is the supervisor's own, of the processes it holds.
  def handle_call({:admit, address}, _from, state) do
    with :ok <- Addresses.admit(state.addresses, address),
         :ok <- Admission.admit(state.admission) do
      start_peer(state, address)
    else
      {:error, _} = error -> {:reply, error, %{state | turned_away: state.turned_away + 1}}
    end
  end

  # What it holds now, for Tether.listener_info/1: counted here, from
  # what it keeps already.
  def handle_call(:info, _from, state) do
    info =
      Map.merge(state.info, %{
        peers: MapSet.size(state.watched),
        handshakes: Admission.size(state.admission),
        held_bytes: Budget.used(state.budget),
        accepted: state.accepted,
        turned_away: state.turned_away
      })

    {:reply, info, state}
  end

  # Before a handshake says :ready: a connection from a run of a client
  # this listener has already replaced is turned away. That client missed
  # being told (it was stuck, or the frame was lost) and would otherwise
  # evict its replacement. Nothing is registered: the peer is arriving
  # under its id, still counted among the handshakes, until its client
  # says :here.
  def handle_call({:check, id, pid, instance}, _from, state) do
    case Registry.check(state.registry, id, instance) do
      :ok -> {:reply, :ok, %{state | admission: Admission.arriving(state.admission, pid, id)}}
      {:error, :replaced} = error -> {:reply, error, state}
    end
  end

  # The client has said :here: its connection takes the id, and whoever
  # held it is replaced. Every other connection still arriving under the
  # id is overtaken: what its client said, it said before this one's
  # handshake was done, so it is the older, and may not take the id
  # back. A run replaced since its check is turned away, as at the check.
  #
  # A peer asks and does not wait (it has its own time limit, and must
  # hear its own stop): one that has gone by the time its request is
  # read holds nothing to register, and replaces no one.
  def handle_call({:register, id, pid, instance}, _from, state) do
    cond do
      Admission.overtaken?(state.admission, pid) ->
        {:reply, {:error, :overtaken}, settled(state, pid)}

      not Process.alive?(pid) ->
        {:reply, {:error, :closing}, settled(state, pid)}

      true ->
        register(state, id, pid, instance)
    end
  end

  @impl true
  def handle_info({:DOWN, _ref, :process, pid, _}, state) do
    :ok = Budget.gone(state.budget, pid)

    state = %{
      state
      | watched: MapSet.delete(state.watched, pid),
        admission: Admission.settled(state.admission, pid),
        addresses: Addresses.gone(state.addresses, pid)
    }

    # The id it held, if any: the index changes with it.
    held = Map.fetch(state.registry.pids, pid)
    {registry, effects} = Registry.down(state.registry, pid)
    state = apply_effects(%{state | registry: registry}, effects)

    case held do
      {:ok, {id, _nobody, _instance}} -> {:noreply, index(state, id)}
      :error -> {:noreply, state}
    end
  end

  def handle_info({:forget, id, mark}, state),
    do: {:noreply, %{state | registry: Registry.forget(state.registry, id, mark)}}

  # The process that keeps streams across connections holds some of the
  # budget itself: given back, as a peer's is, however it goes.
  def handle_info({:holds, pid}, state) do
    Process.monitor(pid)
    {:noreply, state}
  end

  # Exits of linked processes (for :memory, the listening socket, which
  # the acceptor finds closed) and anything else.
  def handle_info(_message, state), do: {:noreply, state}

  # The registry's slot for a process to stop the old peer's handlers is
  # left empty: a peer is never stuck in a write (its writer is), so it
  # stops its own handlers as it hears it was replaced.
  defp register(state, id, pid, instance) do
    case Registry.register(state.registry, id, pid, nil, instance) do
      {:ok, registry, effects} ->
        {others, admission} = Admission.overtaken(state.admission, pid, id)
        for other <- others, do: send(other, :overtaken)
        state = settled(%{state | admission: admission, registry: registry}, pid)
        # Which of an id's connections is the newer, for what outlives them
        # (Tether.Stream.Keepers): the order in which they took it.
        at = System.unique_integer([:monotonic])
        {:reply, {:ok, at}, state |> apply_effects(effects) |> index(id)}

      {:error, :replaced, _registry} ->
        {:reply, {:error, :replaced}, settled(state, pid)}
    end
  end

  defp start_peer(state, address) do
    spec = %{
      id: Peer,
      start: {Peer, :start_server, [state.peer]},
      restart: :temporary,
      shutdown: state.peer_shutdown
    }

    case start_child(state.sup, spec) do
      {:ok, pid} ->
        state = watch(state, pid)

        state = %{
          state
          | admission: Admission.admitted(state.admission, pid),
            addresses: Addresses.admitted(state.addresses, pid, address),
            accepted: state.accepted + 1
        }

        {:reply, {:ok, pid}, state}

      {:error, _} = error ->
        {:reply, error, %{state | turned_away: state.turned_away + 1}}
    end
  end

  defp settled(state, pid),
    do: %{state | admission: Admission.settled(state.admission, pid)}

  # The peers' supervisor can be going (the listener killed outright).
  defp start_child(sup, spec) do
    DynamicSupervisor.start_child(Tether.Listener.name(sup, :peers), spec)
  catch
    :exit, reason -> {:error, {:no_peers, reason}}
  end

  defp watch(state, pid) do
    if MapSet.member?(state.watched, pid) do
      state
    else
      Process.monitor(pid)
      %{state | watched: MapSet.put(state.watched, pid)}
    end
  end

  defp apply_effects(state, effects) do
    Enum.reduce(effects, state, fn
      {:replace, old, _nobody}, state ->
        send(old, :replaced)
        state

      {:monitor, pid}, state ->
        watch(state, pid)

      {:forget_after, id, mark}, state ->
        Process.send_after(self(), {:forget, id, mark}, state.grace)
        state
    end)
  end

  # The index the listener's readers use: `{sup, id}` to the peer the
  # rules say holds `id`, written by this process alone, after each
  # change the rules made.
  defp index(state, id) do
    key = {state.sup, id}

    case Registry.whereis(state.registry, id) do
      nil ->
        Elixir.Registry.unregister(Tether.Listeners, key)

      pid ->
        case Elixir.Registry.register(Tether.Listeners, key, pid) do
          {:ok, _} -> :ok
          {:error, {:already_registered, _}} -> put_index(key, pid)
        end
    end

    state
  end

  defp put_index(key, pid) do
    {_, _} = Elixir.Registry.update_value(Tether.Listeners, key, fn _ -> pid end)
    :ok
  end

  # The last of the listener to stop: its peers have gone by now.
  #
  # A `:memory` listening socket is a process linked to this one, which a
  # listener killed outright used to take with it at once. Stopped in
  # order it may first answer every dial queued ahead (a burst); a
  # listener restarted at its address then finds it still held. So unless
  # this stops in order, it is killed: its dialers hear it went.
  @impl true
  def terminate(reason, state) do
    case state.listen do
      %{kind: :memory, socket: {pid, _}}
      when reason not in [:normal, :shutdown] and
             not (is_tuple(reason) and
                      elem(reason, 0) == :shutdown) ->
        Process.exit(pid, :kill)

      listen ->
        Transport.unlisten(listen)
    end

    :ok
  end
end

defmodule Tether.Listener.Acceptor do
  @moduledoc false
  # Takes each connection, and hands it to the peer the registrar starts
  # for it. A plain process, as ranch's acceptors are; the listener
  # starts it again if it crashes. It ends on its own only when the
  # listening socket has closed, and the listener ends with it.
  require Logger

  alias Tether.Transport

  @spec start_link(pid()) :: {:ok, pid()}
  def start_link(sup), do: {:ok, :proc_lib.spawn_link(__MODULE__, :init, [sup])}

  @doc false
  def init(sup) do
    # The registrar is started before this, and answers once it listens.
    registrar = Tether.Listener.name(sup, :registrar)
    listen = GenServer.call(registrar, :listen, :infinity)
    accept(%{listen: listen, registrar: registrar, quiet: {nil, 0}})
  end

  # It waits for each connection in Tether.Transport, which calls
  # accepted/2 back by name with what came: so while it waits, none of
  # this module's code is on its stack, and the module can be loaded
  # again, twice, without the acceptor (and so the listener) being killed
  # with the old code. It runs the newest each time round.
  defp accept(loop),
    do: Transport.accept_then(loop.listen, :infinity, {__MODULE__, :accepted, [loop]})

  @doc false
  @spec accepted({:ok, Transport.t()} | {:error, term()}, map()) :: no_return()
  def accepted({:ok, t}, loop) do
    case GenServer.call(loop.registrar, {:admit, Transport.address(t)}, :infinity) do
      {:ok, pid} ->
        # The peer can be gone already (it waits only so long).
        case Transport.give(t, pid) do
          :ok -> send(pid, {:tether_go, t})
          {:error, _} -> Transport.close(t)
        end

        accept(loop)

      {:error, reason} ->
        Transport.close(t)
        accept(sparingly(loop, "turned a connection away: #{inspect(reason)}"))
    end
  end

  def accepted({:error, reason}, loop) do
    # Only the listening socket closing ends this. Anything else (out of
    # file descriptors, a connection reset before it was taken) is about
    # one connection or a moment: wait a little and go on.
    if Transport.open?(loop.listen) do
      loop =
        if reason in [:closed, :econnaborted],
          do: loop,
          else: sparingly(loop, "could not accept a connection: #{inspect(reason)}")

      Process.sleep(10)
      accept(loop)
    else
      Logger.warning(
        "tether: a listener's listening socket closed (#{inspect(reason)}); the listener stops"
      )

      exit({:shutdown, {:not_accepting, reason}})
    end
  end

  # Whoever connects decides how often these happen, so at most one line
  # every ten seconds, saying how many went unsaid.
  @quiet_ms 10_000

  defp sparingly(%{quiet: {last, unsaid}} = loop, text) do
    now = System.monotonic_time(:millisecond)

    if last == nil or now - last >= @quiet_ms do
      more = if unsaid > 0, do: " (and #{unsaid} more like it since the last line)", else: ""
      Logger.warning("tether: " <> text <> more)
      %{loop | quiet: {now, 0}}
    else
      %{loop | quiet: {last, unsaid + 1}}
    end
  end
end
