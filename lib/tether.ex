defmodule Tether do
  @moduledoc """
  Connect two Elixir or Erlang applications over a single socket.

  Either end can call, cast or watch the connection. Each end controls
  which messages it accepts through a `Tether.Handler`. A call runs in
  its own process. Casts run in order, one at a time per connection.

  A shop asks headquarters to debit a gift card. Headquarters can send
  price changes back over the same connection. Here is the charge handler.

      defmodule Coffee.Headquarters do
        @behaviour Tether.Handler

        @impl true
        def handle_call({:charge, card, cents}, peer)
            when is_binary(card) and byte_size(card) <= 19 and cents in 1..50_000,
            do: Coffee.GiftCards.charge(card, cents, peer)
      end

  Headquarters starts a listener under its supervisor.

      children = [
        {Tether.Listener,
         name: Coffee.Shops, protocol: "coffee", versions: [1, 2],
         handler: Coffee.Headquarters,
         port: 4100, secret: {System, :fetch_env!, ["COFFEE_SECRET"]},
         authenticate: fn
           %{shop: shop} when is_binary(shop) and byte_size(shop) <= 32 -> {:ok, shop}
           _ -> {:error, :unauthorized}
         end}
      ]

  Each shop supervises a client.

      children = [
        {Tether.Client,
         name: Coffee.HQ, protocol: "coffee", versions: [1], handler: Coffee.Shop,
         host: "hq.example", port: 4100,
         secret: {System, :fetch_env!, ["COFFEE_SECRET"]}, hello: %{shop: "Main Street"}}
      ]

      {:ok, {:approved, balance}} = Tether.call(Coffee.HQ, {:charge, card, 450})

  Neither names a `transport:`, so the link is TLS 1.3, and the secret
  proves each end holds it: no certificates to issue. This shop
  speaks version 1 and headquarters 1 and 2, so they speak 1, and
  headquarters' handler is told so (`peer.version`).

  The network does what networks do. A call answers `{:ok, reply}`,
  `{:error, reason}` (not understood, refused, busy, raised),
  `{:error, :timeout}`, `{:error, :interrupted}` or
  `{:error, :disconnected}`; a client reconnects by itself, and `watch/1`
  says when it is up or down.

  ## What an error tells you

  A connection can end between a message leaving and its answer coming
  back, and nothing can then say whether the other side acted on it. So an
  error says which of three things is true:

    * **It never left.** `:disconnected` (the peer was down when asked,
      or no process has that name), `:busy` (this side's window, call
      table or send queue is full), `{:invalid, _}` (it is not plain
      data, or too big). Nothing was sent; asking again is safe.
    * **It was answered.** `:not_understood`, `:refused` and
      `{:remote, :busy}` (the other side says it did not run it),
      `:raised`, `:bad_reply` and `:failed` (it ran, and failed), and
      `:reply_not_understood` (it ran, and its reply names an atom this
      side's code has never loaded: the other side is newer).
    * **It may have happened.** `:timeout` and `:interrupted` (the
      connection, or the peer, ended while the call was waiting). The other
      side may have run it, or may yet. Ask again only if doing it twice is
      harmless, or ask the other side what it did.

  `{:remote, :busy}` is the other side's word, not this side's knowledge:
  it says it ran `max_calls:` already and turned the call away. A peer you
  don't trust can say that of a call it ran.

  ## A name with no process

  A peer given by a name that no process has answers as a peer that is
  down: `{:error, :disconnected}`. This includes the interval while a
  `{:via, Registry, ...}` name's Registry is restarting. A watch by name
  resumes when the supervised client registers again. A typo in a name
  also gives `:disconnected` on every call.

      iex> Tether.call(Coffee.HQQ, {:charge, "6012 0000 0000 0042", 450})
      {:error, :disconnected}

  Check the names your code uses in its tests, with `GenServer.whereis/1`.
  """

  alias Tether.{Client, Codec, Listener, Watch}

  # How many peers a broadcast tells at a time.
  @broadcast_at_once 64

  @typedoc "A peer: one end of one connection (a `Tether.Client`, or one a listener started), by pid or name."
  @type peer :: GenServer.server()
  @typedoc "A listener (`Tether.Listener`), by pid or name."
  @type listener :: GenServer.server()
  @typedoc """
  A message or reply: plain data. Binaries, numbers, atoms, and proper
  lists, tuples and maps of them, at most 16 deep; by custom an atom or a
  tuple that starts with one, as `{:charge, card, cents}`.
  """
  @type message :: term()
  @typedoc """
  Why a call or cast did not happen. It never left: `:disconnected`,
  `:busy` (this side's window, call table or send queue is full),
  `{:invalid, _}`. It was answered, and did not run, by the other side's
  word: `:not_understood` (no clause of its handler matches the message,
  or it has no handler), `:refused` (it was not plain data there),
  `{:remote, :busy}`. It was answered, and may have run part way:
  `:raised`, `:bad_reply` (the reply was not plain data, or was bigger than this side's `max_frame_bytes:`), `:failed`. It ran, and its reply could not be decoded here
  (an atom this side's code has never loaded): `:reply_not_understood`. It may have happened: `:timeout` (here, or the other side's
  `call_handler_timeout:`), `:interrupted`.
  """
  @type reason ::
          :timeout
          | :interrupted
          | :disconnected
          | :refused
          | :busy
          | {:remote, :busy}
          | :raised
          | :bad_reply
          | :failed
          | :not_understood
          | :reply_not_understood
          | {:invalid, term()}
  @typedoc """
  What `info/1` gives of a running peer. Counts and bytes are of the
  connection it has now (0, or nil, when it has none) unless said.

    * `status`: what `watch/1` says. `phase`: where it is in more detail:
      `:connecting`, `:backing_off` (a client waiting to dial again),
      `:waiting` and `:handshaking` (a server before its handshake is
      done), `:arriving` (a server whose client has not yet said it is
      there), `:up`, `:lingering` (a server replaced, until its client
      has read so), `:replaced`, `:stopping`, `:draining`, `:stopped`.
    * `role`, `link`, `id`, `protocol`, `version`, `hello`: who and what.
      `address`: where the other side is, `{ip, port}`, over `:tcp` and
      `:tls`; nil over `:local` and `:memory`, and while not connected.
      `tls`: over `:tls`, the session's protocol version and cipher suite,
      as `%{version: :"tlsv1.3", cipher: "TLS_AES_256_GCM_SHA384"}`; nil
      over any other link.
      `revision`: the revision of Tether's wire the two sides speak, as
      their handshake picked it (nil while not connected). During a
      rollout it says which peers are still on an older one.
    * `pending`: calls this side waits on answers for. `running`: the
      other side's calls this side's handler runs, and `running_bytes`
      their bytes as they came (held to `max_calls:` and
      `max_call_bytes:`). `syncs`: callers waiting in `sync/2`.
    * `streams`: streams open, by either side. `streams_ending`: streams
      that are over and whose handler on this side is still running. The
      two together are held to `max_streams:`.
    * `unacknowledged` and `unacknowledged_bytes`: casts sent and not yet
      said handled by the other side, held to `cast_window` (`%{casts:,
      bytes:}`, the smaller of the two sides' `max_casts:` and
      `max_cast_bytes:`). `unhandled`: the other side's casts not yet
      handled here.
    * `send_queue`: bytes handed to the writer and not yet written (held
      to `max_send_queue_bytes:`).
    * `bytes_in` and `bytes_out`: frames read and written.
    * `quiet_ms`: since the other side was last heard. `up_ms`: since the
      connection came up. `rtt_ms`: how long the last ping took to be
      answered, the time queued behind other frames each way included;
      nil until one has. `answered_ms`: since a ping was last answered
      (nil until one has): the last round trip that finished, where
      `quiet_ms` counts any frame. `unanswered_pings`: heartbeats sent on this
      connection and not yet answered. A ping goes every `heartbeat_ms:`;
      one or two unanswered is a busy or slow link, more is a far end
      that has stopped answering.
    * Over the life of the peer: `connections`, how many it has had (a
      client's reconnects are one less); `failed_dials`, a client's dials
      that failed since it was last up; `last_down`, why the last
      connection ended; `dial_error`, why the last dial failed, until one
      succeeds.
  """
  @type info :: %{
          status: :up | :down | :replaced,
          phase: atom(),
          role: :client | :server,
          link: Tether.Transport.kind(),
          id: term(),
          protocol: String.t(),
          version: pos_integer() | nil,
          revision: pos_integer() | nil,
          hello: map() | nil,
          address: {:inet.ip_address(), :inet.port_number()} | nil,
          tls: %{version: atom(), cipher: String.t()} | nil,
          pending: non_neg_integer(),
          running: non_neg_integer(),
          running_bytes: non_neg_integer(),
          syncs: non_neg_integer(),
          streams: non_neg_integer(),
          streams_ending: non_neg_integer(),
          unacknowledged: non_neg_integer(),
          unacknowledged_bytes: non_neg_integer(),
          cast_window: %{casts: pos_integer(), bytes: pos_integer()} | nil,
          unhandled: non_neg_integer(),
          send_queue: non_neg_integer(),
          bytes_in: non_neg_integer(),
          bytes_out: non_neg_integer(),
          quiet_ms: integer(),
          up_ms: non_neg_integer() | nil,
          rtt_ms: non_neg_integer() | nil,
          answered_ms: non_neg_integer() | nil,
          unanswered_pings: non_neg_integer(),
          connections: non_neg_integer(),
          failed_dials: non_neg_integer(),
          last_down: term(),
          dial_error: term()
        }
  @typedoc """
  What `streams/1` gives of each stream open on a connection
  (`Tether.Stream`).

    * `id`: the stream's id on its connection, as `[:tether, :stream,
      :open | :close]` events say it (`:stream`). `open`: what it was
      opened with, as given to `Tether.Stream.open/3`; whatever it holds
      is returned as given. One of more than 1 KB (as the bytes it goes
      as) is not kept, and is nil here. `name`: the name of what it was
      opened with, as telemetry's `:open` says it. `side`: `:opened` by
      this side, or `:accepted` by it. `open_ms`: since it was opened.
    * `bytes_in` and `bytes_out`: the stream's own bytes, received and
      sent. The other side's `bytes_out` is this side's `bytes_in` once
      all it sent has come.
    * Coming in: `window`, the most of it this side holds unread;
      `unread`, what it holds now; `room`, what the other side may send
      before it is told it may send more.
    * Going out: `credit`, what this side may send before the other side
      says it may send more. `credit_wait_ms`: how long a `send/3`
      waiting on the stream has had no credit, waiting for the other side
      to read (nil when none waits, or the one that waits has credit).
  """
  @type stream_info :: %{
          id: pos_integer(),
          open: term(),
          name: atom(),
          side: :opened | :accepted,
          open_ms: non_neg_integer(),
          bytes_in: non_neg_integer(),
          bytes_out: non_neg_integer(),
          window: pos_integer(),
          unread: non_neg_integer(),
          room: non_neg_integer(),
          credit: non_neg_integer(),
          credit_wait_ms: non_neg_integer() | nil
        }
  @typedoc "What `listener_info/1` gives of a running listener."
  @type listener_info :: %{
          address: Tether.Transport.where(),
          link: Tether.Transport.kind(),
          protocol: String.t(),
          peers: non_neg_integer(),
          handshakes: non_neg_integer(),
          max_peers: pos_integer(),
          max_handshakes: pos_integer(),
          max_peers_per_address: pos_integer(),
          held_bytes: non_neg_integer(),
          max_listener_bytes: pos_integer(),
          accepted: non_neg_integer(),
          turned_away: non_neg_integer()
        }
  @typedoc "What `watch/1` sends, after the reference it gave."
  @type event :: :up | :down | :replaced | {:unacknowledged, [message()]}

  @doc """
  `Tether.Client.start_link/1`, for a script or a shell. In an
  application, start a client under its supervisor with `{Tether.Client,
  opts}` instead; the options are the same.
  """
  @spec connect(keyword()) :: GenServer.on_start()
  def connect(opts), do: Client.start_link(opts)

  @doc """
  `Tether.Listener.start_link/1`, for a script or a shell. In an
  application, start a listener under its supervisor with
  `{Tether.Listener, opts}` instead; the options are the same.
  """
  @spec listen(keyword()) :: Supervisor.on_start()
  def listen(opts), do: Listener.start_link(opts)

  @doc """
  Ask, and wait up to `timeout` for the answer. Never exits: a peer that
  is not running, or a name no process has, answers `{:error,
  :disconnected}` (see "A name with no process" above).

      iex> Tether.call(:nobody, :ping)
      {:error, :disconnected}

  The message is checked and encoded here, in the calling process, and
  its reply decoded here: a big message costs its caller, and holds up no
  other call on the connection. One that is not plain data is
  `{:error, {:invalid, :not_plain}}`, and the peer is never asked.

  `timeout` counts from now, not from when the peer gets to it: a call
  still waiting its turn when its time is up is never sent. What is left
  of it goes with the call, and the other side stops the handler when it
  runs out; a caller that times out or exits first tells the other side
  to stop it at once.

  A call runs as soon as it reaches the other side, in a process of its
  own: it does not wait for casts sent before it to be handled there
  (see `cast/3`). Call `sync/2` first when it must see them.

  `{:error, :busy}` says it was not sent: this side waits on
  `max_waiting:` calls already, or holds `max_send_queue_bytes:` bytes not
  yet written. `{:error, {:remote, :busy}}` says the other side answered
  that it runs `max_calls:` already, and did not run this one.

  The other side stops taking the call at `timeout`; the caller hears
  back within a second after it. A `timeout` that is not a non-negative
  integer or `:infinity` raises `ArgumentError`, as it does for `cast/3`
  and `sync/2`.
  """
  @spec call(peer(), message(), timeout()) :: {:ok, message()} | {:error, reason()}
  def call(peer, message, timeout \\ 5_000) do
    {by, wait} = deadline(timeout)

    # Checked and encoded here, in the caller, and its reply decoded
    # here: the connection's process only frames bytes, so one big
    # message holds up no other caller of it.
    with {:ok, bytes} <- said(message) do
      case request(peer, {:call, bytes, by}, wait) do
        {:reply, reply, pid} -> reply(reply, pid)
        answer -> answer
      end
    end
  end

  # A reply, from the bytes it came as. One this side can't decode is
  # said back to the connection, which counts it as a refusal.
  defp reply(bytes, pid) do
    case Codec.payload(bytes) do
      {:ok, _name, reply} ->
        {:ok, reply}

      {:error, :not_understood} ->
        send(pid, {:tether_refused, :reply, :undecodable})
        {:error, :reply_not_understood}

      {:error, :not_plain} ->
        {:error, :bad_reply}
    end
  end

  defp said(message) do
    case Codec.say(message) do
      {:ok, bytes} -> {:ok, bytes}
      {:error, reason} -> {:error, {:invalid, reason}}
    end
  end

  @doc """
  Tell, without an answer. `:ok` once it is on its way; checked to be
  plain data first. A cast to a peer that is down is not kept for later:
  it answers `{:error, :disconnected}`, and what it said must reach the
  other side some other way (the next time it asks, say).

      iex> Tether.cast(:nobody, :ping)
      {:error, :disconnected}

  `:ok` says it was queued for the connection's writer, not yet that the
  other side handled it. Casts are handled one at a time, in the order
  they were sent; a call is not queued behind them, and can run before a
  cast sent just before it has been handled. `sync/2` first, when a call
  must see the casts before it. What tells you the cast was handled is
  what follows:

    * The receiver acknowledges casts in order, including casts it
      refused or whose handler raised. `sync/2` waits for these
      acknowledgements. Use `call/3` for an application reply.
    * If the connection ends first, every cast sent on it and not
      acknowledged is given back, oldest first, to whoever watches the
      peer (`watch/1`): `{:tether, ref, {:unacknowledged, casts}}`,
      just before `:down`. The other side may have handled any of them
      (the acknowledgement can be what was lost), so say them again only
      if twice is harmless, or ask what it has. Nothing is resent for you.
    * `{:error, :busy}` says a whole window of casts is waiting to be
      handled there, by count or by bytes (the smaller of the two sides'
      `max_casts:` and `max_cast_bytes:`), or that `max_send_queue_bytes:`
      bytes wait to be written. It was not sent; try again when it has
      caught up.
    * `{:error, {:invalid, :too_big}}` says it is bigger, on the wire,
      than the whole byte window, or than the other side's
      `max_frame_bytes:` (said in the handshake): it can never be sent.

  `{:error, :timeout}` says the peer was too busy to take it within
  `timeout`, and it won't be sent later. A cast taken and then not written
  (the connection ended first) is among those given back.
  """
  @spec cast(peer(), message(), timeout()) :: :ok | {:error, reason()}
  def cast(peer, message, timeout \\ 5_000) do
    # The peer takes it only before `by`, and this waits a second past
    # that, as call/3 does: one taken just before `by` and answered a
    # moment later is :ok here, never :timeout and then handed back.
    {by, wait} = deadline(timeout)
    with {:ok, bytes} <- said(message), do: cast_bytes(peer, bytes, by, wait)
  end

  defp cast_bytes(peer, bytes, by, wait),
    do: request(peer, {:cast, bytes, by}, wait)

  @doc """
  Wait for acknowledgement of earlier casts on this connection.
  `:ok` includes casts the receiver dropped or whose handler raised.
  If the connection ends first, `{:error, :interrupted}`
  (and those casts are given back, see `cast/3`); if the peer is down,
  `{:error, :disconnected}`; past `timeout`, `{:error, :timeout}`; with
  `max_waiting:` callers waiting already, `{:error, :busy}`.

      :ok = Tether.cast(hq, {:sale, till, cents})
      :ok = Tether.sync(hq)     # the receiver has advanced past this cast

  As with `call/3`, the peer forgets a caller whose time is up, and a bad
  `timeout` raises `ArgumentError`.
  """
  @spec sync(peer(), timeout()) ::
          :ok | {:error, :interrupted | :disconnected | :timeout | :busy}
  def sync(peer, timeout \\ 5_000) do
    {by, wait} = deadline(timeout)
    request(peer, {:sync, by}, wait)
  end

  @doc """
  Cast `message` to every peer connected to `listener`. Returns
  `{:ok, count}` where `count` is the number of local peers that queued
  the cast. A message that is not plain data goes to none of them and
  returns `{:error, {:invalid, reason}}`, as `cast/3` does.
  Up to 64 peers queue the cast concurrently. Two broadcasts from one
  process reach each peer in the order they were made. A listener that
  is down or stopping returns `{:error, :disconnected}`.
  """
  @spec broadcast(listener(), message()) ::
          {:ok, non_neg_integer()} | {:error, :disconnected | {:invalid, term()}}
  def broadcast(listener, message) do
    with :ok <- Listener.running(listener) do
      # Checked and encoded once, here, for every peer.
      with {:ok, bytes} <- said(message), do: {:ok, cast_all(listener, bytes)}
    end
  end

  defp cast_all(listener, bytes) do
    listener
    |> peers()
    |> Task.async_stream(
      fn {_id, peer} ->
        {by, wait} = deadline(5_000)
        cast_bytes(peer, bytes, by, wait)
      end,
      max_concurrency: @broadcast_at_once,
      ordered: false,
      timeout: :infinity
    )
    |> Enum.count(&(&1 == {:ok, :ok}))
  end

  @doc """
  Stop a peer or a listener, in order, and return once it has stopped:
  a peer's calls being answered get `shutdown_grace_ms:` to finish (their
  answers are sent), and a listener stops its peers so first. `:ok`, and
  `:ok` too for one that is not running:

      iex> Tether.stop(:nobody)
      :ok

  One that ends some other orderly way meanwhile (its supervisor stopped
  it, with `:shutdown`) is stopped too: `:ok`. It exits, as
  `GenServer.stop/3` does, only if the process crashed while stopping, or
  was killed.

  A client stopped this way does not dial again. One started under your
  supervisor is better stopped through it.
  """
  @spec stop(peer() | listener()) :: :ok
  def stop(peer_or_listener) do
    case resolve_registry(peer_or_listener) do
      nil -> :ok
      server -> GenServer.stop(server, :normal, :infinity)
    end
  catch
    :exit, {reason, {GenServer, :stop, _}} = why ->
      if stopped?(reason), do: :ok, else: exit(why)
  end

  # Not running, or it ended in order (as asked, or as its supervisor
  # asked meanwhile).
  defp stopped?({reason, {:sys, :terminate, _}}), do: stopped?(reason)

  defp stopped?(reason),
    do: reason in [:noproc, :normal, :shutdown] or match?({:shutdown, _}, reason)

  @doc """
  Be told whether `peer` is connected, now and whenever that changes. Gives
  a reference, and each message carries it:
  `{:tether, ref, :up | :down | :replaced}`.

      iex> ref = Tether.watch(:nobody)
      iex> receive do
      ...>   {:tether, ^ref, status} -> status
      ...> end
      :down
      iex> Tether.unwatch(ref)
      :ok

  The first message comes at once, with how it is now, so there is one
  place to handle it. After that a message comes only when it changes:
  `:down` never twice in a row. `:replaced` means a newer connection took
  its identity: it is down, and dials again only to be turned away while
  that one holds it (`Tether.Client`).

  A peer that is killed outright is heard as `:down`. A watch by name
  outlives the process it watches: a peer started again under that name
  (by its supervisor, say) is watched again, and its `:up` comes as for
  the first one. A peer watched by pid is gone for good once that process
  is, and its watch ends after `:down`. A watch ends too with the process
  that asked for it, and at `unwatch/1`.

  When a connection ends with casts sent on it and not acknowledged, they
  come first: `{:tether, ref, {:unacknowledged, casts}}`, then the
  change (see `cast/3`).
  """
  @spec watch(peer()) :: reference()
  def watch(peer), do: Watch.start(peer)

  @doc """
  Stop watching: no message with `ref` comes after this returns, and none
  is left in the caller's mailbox. `:ok`, and `:ok` too for a watch that
  has ended already. Call it from the process that called `watch/1`.
  """
  @spec unwatch(reference()) :: :ok
  def unwatch(ref) when is_reference(ref), do: Watch.stop(ref)

  @doc """
  What a running peer knows of itself: `{:ok, info}`, with its status,
  id, its `protocol:` and the `version:` of it the two sides speak (the
  highest both listed; nil while not connected), their hello, `link:`,
  what carries it (`:memory`, `:local`, `:tcp`, `:tls`), and what the
  connection holds: calls waiting and running, casts not acknowledged
  and their window, the send queue, bytes in and out, where the other
  side is and, over TLS, the session's version and cipher, when the
  other side was last heard, the last round trip, when a ping was last
  answered and how many wait for an answer, and how many times it has
  connected and why it last went down. See `t:info/0` for each.

  It is read from what the peer holds already, so it is cheap enough to
  poll; `connections/2` asks every peer of a listener at once.

  A peer that is not running is `{:error, :disconnected}`; one too busy
  to answer within 5 seconds is `{:error, :timeout}`.

      iex> Tether.info(:nobody)
      {:error, :disconnected}
  """
  @spec info(peer()) :: {:ok, info()} | {:error, :disconnected | :timeout}
  def info(peer) do
    case request(peer, :info) do
      {:error, :interrupted} -> {:error, :disconnected}
      {:error, reason} -> {:error, reason}
      info -> {:ok, info}
    end
  end

  @doc """
  The streams open on a peer's connection: `{:ok, streams}`, by id,
  each as `t:stream_info/0` says: its id, what it was opened
  with and by which side, since when, its bytes each way, and how much
  each side may still send. A stream that waits on the other side's
  handler to accept it is not among them yet; a peer that is not
  connected has none.

      {:ok, streams} = Tether.streams(peer)

      for %{id: id, open: open, credit_wait_ms: wait} <- streams,
          is_integer(wait) and wait > 1_000 do
        Logger.warning("stream \#{id} (\#{inspect(open)}) waits on the other side to read")
      end

  Like `info/1` it is read from what the peer holds already. `open` is
  returned as it was given, so it says to whoever calls this whatever
  the opener put in it. A peer that is not running is `{:error,
  :disconnected}`; one too busy to answer within 5 seconds is
  `{:error, :timeout}`.

      iex> Tether.streams(:nobody)
      {:error, :disconnected}
  """
  @spec streams(peer()) :: {:ok, [stream_info()]} | {:error, :disconnected | :timeout}
  def streams(peer) do
    case request(peer, :streams) do
      # What each was opened with comes as its bytes, decoded here.
      {:streams, streams} ->
        {:ok, Enum.map(streams, &%{&1 | open: opened_with(&1.open)})}

      {:error, :interrupted} ->
        {:error, :disconnected}

      {:error, reason} ->
        {:error, reason}
    end
  end

  defp opened_with(nil), do: nil
  defp opened_with(bytes), do: Tether.Stream.reason(bytes)

  @doc """
  Every connection a listener has, and what each knows of itself:
  `[{pid, {:ok, info}}]`, one for each of its peers, whatever it is
  doing (in its handshake, up, or lingering after it was replaced). For
  a page that shows a server's connections, polled:

      for {pid, {:ok, info}} <- Tether.connections(Coffee.Shops) do
        {info.id, info.phase, info.pending, info.send_queue, info.quiet_ms}
      end

  Each peer is asked at once, and none waits on another: the whole takes
  no longer than `timeout` (1 second), however many there are. A peer
  too busy to answer in that time is `{pid, {:error, :timeout}}`, which
  is worth showing: it is the one stuck. One that ended meanwhile is
  left out. None for a listener that is not running; never exits.
  """
  @spec connections(listener(), timeout()) :: [{pid(), {:ok, info()} | {:error, :timeout}}]
  def connections(listener, timeout \\ 1_000) do
    {_by, wait} = deadline(timeout)
    until = if wait == :infinity, do: :infinity, else: {:abs, now() + timeout}

    listener
    |> Listener.all_peers()
    |> Enum.map(&{&1, :gen_server.send_request(&1, :info)})
    |> Enum.flat_map(fn {pid, request} ->
      case :gen_server.receive_response(request, until) do
        {:reply, info} -> [{pid, {:ok, info}}]
        :timeout -> [{pid, {:error, :timeout}}]
        {:error, _gone} -> []
      end
    end)
  end

  @doc """
  What a listener knows of itself: `{:ok, info}`, with where it listens
  (`address:`, as `address/1` gives it) and over what (`link:`), its
  `protocol:`, how many `peers:` it runs now and how many of them are
  in their `handshakes:`, how many bytes of their clients' calls and
  casts its peers hold (`held_bytes:`), its limits (`max_peers:`,
  `max_handshakes:`, `max_peers_per_address:`, `max_listener_bytes:`),
  and how many connections it has `accepted:` and `turned_away:` (at a
  limit) since it started.

  `{:error, :disconnected}` for a listener that is not running, or too
  busy to answer within 5 seconds.

      iex> Tether.listener_info(:no_listener)
      {:error, :disconnected}
  """
  @spec listener_info(listener()) :: {:ok, listener_info()} | {:error, :disconnected}
  def listener_info(listener) do
    case Listener.info(listener, 5_000) do
      nil -> {:error, :disconnected}
      info -> {:ok, info}
    end
  end

  @doc """
  Close `peer`'s connection, as if the network had dropped it, and leave
  it free to come back: a client dials again after its backoff, and a
  listener's peer stops, so its client dials again. What a dropped
  connection does happens: calls waiting are `:interrupted`, casts not
  acknowledged are handed back, watchers hear `:down`, and the
  connection's `:reason` is `:kicked`. To keep it from coming back,
  refuse it in `authenticate:` first (see docs/operations.md).

  `:ok`; `{:error, :disconnected}` for a peer that is not connected, or
  not running. A listener's peer is named by its id as
  `{:via, Tether.Listener, {listener, id}}`:

      iex> Tether.kick({:via, Tether.Listener, {:no_listener, "main-street"}})
      {:error, :disconnected}
  """
  @spec kick(peer()) :: :ok | {:error, :disconnected}
  def kick(peer) do
    case request(peer, :kick) do
      :ok -> :ok
      {:error, _} -> {:error, :disconnected}
    end
  end

  @doc """
  A listener's connected peers: `[{id, pid}]`. None for a listener that
  is not running, or too busy to answer within 5 seconds; never exits.

  A peer is here once its client has said it is on the connection, which
  is the first thing a client does when it comes up: a moment after the
  client's own `:up`, not before it. So a client that has just come up
  may not be in this list yet; its first call or cast is handled only
  once it is.
  """
  @spec peers(listener()) :: [{term(), peer()}]
  defdelegate peers(listener), to: Listener

  @doc """
  The peer connected to a listener under `id`, or nil (as for a listener
  that is not running); never exits.
  """
  @spec whereis(listener(), term()) :: peer() | nil
  defdelegate whereis(listener, id), to: Listener

  @doc """
  Where a listener is: for `:tcp` and `:tls` its port, for `:local` its
  path, for `:memory` its address: what a client is given to dial it.
  nil for a listener that is not running; never exits.

      iex> Tether.address(:no_listener)
      nil
  """
  @spec address(listener()) :: Tether.Transport.where() | nil
  def address(listener), do: Listener.port(listener)

  # A timeout as call/3, cast/3 and sync/2 take it: when the peer stops
  # taking the request (`by`), and how long the caller waits, a second
  # past that, so one taken just before `by` is answered in time.
  # When the peer stops trying (`by`, monotonic milliseconds), and how
  # long the caller waits for it to say so: a second more.
  @doc false
  @spec deadline(timeout()) :: {integer() | :infinity, timeout()}
  def deadline(:infinity), do: {:infinity, :infinity}

  def deadline(timeout) when is_integer(timeout) and timeout >= 0,
    do: {now() + timeout, timeout + 1_000}

  def deadline(timeout) do
    raise ArgumentError,
          "timeout must be a non-negative integer (milliseconds) or :infinity, got: " <>
            inspect(timeout)
  end

  # A Registry lookup raises while the application's Registry is down.
  # Resolve once, before sending anything. Never turn an error after a
  # send into :disconnected, since callers may retry on that result.
  @doc false
  @spec resolve_registry(GenServer.server()) :: GenServer.server() | nil
  def resolve_registry({:via, Registry, {registry, key, _value}}),
    do: resolve_registry({:via, Registry, {registry, key}})

  def resolve_registry({:via, Registry, {registry, _}} = name) when is_atom(registry) do
    GenServer.whereis(name)
  rescue
    error in ArgumentError ->
      if Process.whereis(registry), do: reraise(error, __STACKTRACE__), else: nil
  end

  def resolve_registry(server), do: server

  # A peer that isn't there was never asked. One that ended while this
  # waited may have sent it first.
  @doc false
  @spec request(GenServer.server(), term(), timeout()) :: term()
  def request(peer, message, timeout \\ 5_000) do
    case resolve_registry(peer) do
      nil -> {:error, :disconnected}
      server -> GenServer.call(server, message, timeout)
    end
  catch
    :exit, {:timeout, {GenServer, :call, _}} -> {:error, :timeout}
    :exit, {:noproc, {GenServer, :call, _}} -> {:error, :disconnected}
    :exit, {_reason, {GenServer, :call, _}} -> {:error, :interrupted}
  end

  defp now, do: System.monotonic_time(:millisecond)
end
