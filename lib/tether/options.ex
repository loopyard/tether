defmodule Tether.Options do
  @moduledoc false
  # Every option a client and a listener take, as data: its key, what it must be, its
  # default, which side takes it, and what it means.
  #
  # `validate!/2` checks a keyword list against it in the caller, before
  # anything is started, and gives back `t:t/0`: every option resolved,
  # defaults and derived defaults included. Every other module reads its
  # options from that, so a default lives here and nowhere else. (A link
  # used on its own, without a connection, has a few defaults of its own:
  # `Tether.Transport.Options`.)
  #
  # A mistake is an `ArgumentError` that names the key, says what was
  # wrong, and gives the nearest valid name. A misspelled key would
  # otherwise be ignored (a `secert:` is no secret at all), and a limit
  # that is not a number would compare above every number in Erlang's term
  # order (a `max_calls: "100"` is no limit at all). An option only the
  # other side reads (`max_peers:` on a client) is refused too: taken and
  # ignored, it would look like a setting that is in force. Only the key,
  # and the value of a number or an atom, ever go in a message, never the
  # options, which hold the secret.
  #
  # A timeout of `:infinity` is refused: nothing Tether waits on may wait
  # for ever. (`hibernate_after:` takes `:infinity` for never hibernating,
  # which makes nothing wait.)

  alias Tether.Transport

  @kb 1_024
  @mb 1_048_576

  # The largest window of casts a side may say, in casts and in bytes, as
  # Tether.Handshake takes it.
  @max_window 1_000_000
  @max_window_bytes 1_152_921_504_606_846_976
  # The most a frame's length says on the wire: 32 bits.
  @max_frame 4_294_967_295

  # No more than a timer can wait (2^32 - 1 ms, 49 days).
  @max_ms 4_294_967_295

  # {key, spec}. `side`: :client, :listener or :both. `check`: what the
  # value must be (check/3). `default`: a value, or {:derived, name} for
  # one worked out from the others (derived/3). `internal`: set by
  # Tether itself, never given. `limit`: in docs/operations.md's table.
  @schema [
    # ---- what is said ----
    protocol: %{
      side: :both,
      check: :protocol,
      default: nil,
      group: "What is said",
      doc:
        "the name of what the two applications speak, a string of 1 to 255 bytes such " <>
          "as `\"coffee\"` (an atom is taken as its name); required. Both sides give the " <>
          "same one: a listener refuses a client that names another (`:wrong_protocol`)"
    },
    versions: %{
      side: :both,
      check: :versions,
      default: [1],
      group: "What is said",
      doc:
        "the versions of the protocol this side speaks, positive integers, at most 32 of " <>
          "them. When two sides connect they speak the highest version both list, which " <>
          "`handler:` is told as `peer.version` and `Tether.info/1` as `:version`; with " <>
          "none in common the listener refuses the client (`:no_common_version`)"
    },
    handler: %{
      side: :both,
      check: :handler,
      default: nil,
      group: "What is said",
      doc:
        "the `Tether.Handler` for the messages the other side sends. Without one, a " <>
          "call from the other side is answered `:not_understood` and a cast is dropped"
    },
    hello: %{
      side: :both,
      check: :map,
      default: %{},
      group: "What is said",
      doc: "what the other side sees of this one when they connect: a map of plain data"
    },
    assigns: %{
      side: :both,
      check: :any,
      default: %{},
      group: "What is said",
      doc: "anything, kept on this side and given to the handler as `peer.assigns`"
    },
    # ---- who may say it ----
    secret: %{
      side: :both,
      check: :secret,
      default: nil,
      group: "Who may say it",
      doc:
        "a shared secret, 32 random bytes or more, that both sides prove they hold, or a " <>
          "list of them, the current one first (docs/operations.md). As `:ssl` takes a " <>
          "password, it may be a function of no arguments or `{module, function, " <>
          "arguments}` that gives it, such as `{System, :fetch_env!, [\"RELAY_SECRET\"]}`: " <>
          "called as each process that proves with it starts, so a child spec holds only " <>
          "the function. Given as a value, it is in the child spec of the supervisor above, " <>
          "where `:sys.get_status/1` and a supervisor's report can print it"
    },
    identity: %{
      side: :both,
      check: :identity,
      default: nil,
      group: "Who may say it",
      doc:
        "this machine's certificate and key, as `Tether.Authority.issue/4` gives them " <>
          "(`Tether.Transport.TLS`); a function or `{m, f, a}` as for `secret:`"
    },
    server: %{
      side: :client,
      check: :server,
      default: nil,
      group: "Who may say it",
      doc:
        "with `identity:`, and required with it: the name in the certificate of the server " <>
          "this client means, such as `\"hq\"`. A server whose certificate was issued to " <>
          "another name is refused (`:wrong_server`). `:any` takes every server the root " <>
          "issued a server certificate to"
    },
    authenticate: %{
      side: :both,
      check: :authenticate,
      default: nil,
      group: "Who may say it",
      doc:
        "on a listener, `fn hello -> {:ok, id} | {:ok, id, assigns} | {:error, reason} " <>
          "end`, run once the client proved the secret; its hello is a map of plain data " <>
          "and nothing more, so check what you read from it; " <>
          "on a client, `fn server_hello -> :ok | {:error, reason} end`, to check this is " <>
          "the server meant, before this side's hello goes. Taking two arguments, it is " <>
          "also given who the link says the other end is (`Tether.Listener`)"
    },
    authenticate_timeout: %{
      side: :both,
      check: {:ms, 1},
      default: 5_000,
      group: "Who may say it",
      doc: "how long `authenticate:` may take before it is stopped and the connection refused"
    },
    anyone: %{
      side: :both,
      check: :boolean,
      default: false,
      group: "Who may say it",
      doc:
        "`true` to talk to whoever is at the other end: without it, a side with no way to " <>
          "know the other (no `secret:`, no `identity:`, no certificate it checks) is " <>
          "refused at start"
    },
    # ---- where, and over what ----
    transport: %{
      side: :both,
      check: :transport,
      default: :tls,
      group: "Where, and over what",
      doc:
        "`:tls` between machines; `:local` between programs on one machine (`path:`); " <>
          "`:memory` in one BEAM (`address:`); `:tcp` on loopback, or with " <>
          "`network_encrypts: true`; or a module of your own (`Tether.Transport`)"
    },
    host: %{
      side: :client,
      check: :any,
      default: nil,
      group: "Where, and over what",
      doc: "where to dial, for `:tls`, `:tcp` and a link of your own"
    },
    port: %{
      side: :both,
      check: :port,
      default: {:derived, :port},
      group: "Where, and over what",
      doc: "the port to dial, or to listen on (a listener's default, 0, is any free one)"
    },
    path: %{
      side: :both,
      check: :any,
      default: nil,
      group: "Where, and over what",
      doc: "the socket file, for `:local`"
    },
    address: %{
      side: :both,
      check: :any,
      default: nil,
      group: "Where, and over what",
      doc: "any term, for `:memory`"
    },
    ip: %{
      side: :both,
      check: :any,
      default: nil,
      group: "Where, and over what",
      doc: "the local address to dial from, or to listen at (never in `socket:`)"
    },
    socket: %{
      side: :both,
      check: :keyword,
      default: [],
      group: "Where, and over what",
      doc: "options passed to the socket as they are, such as TLS verification"
    },
    network_encrypts: %{
      side: :both,
      check: :boolean,
      default: false,
      group: "Where, and over what",
      doc:
        "`true` to allow `transport: :tcp` off loopback: a claim that the network " <>
          "encrypts already (WireGuard, Fly's private network)"
    },
    # ---- limits ----
    max_peers: %{
      side: :listener,
      check: {:count, 1, :none},
      default: 1_000,
      limit: true,
      group: "Limits",
      doc: "connections the listener holds; one more is turned away"
    },
    max_peers_per_address: %{
      side: :listener,
      check: {:count, 1, :none},
      default: {:derived, :max_peers_per_address},
      default_text: "`max_peers`",
      limit: true,
      group: "Limits",
      doc:
        "connections the listener holds from one address (TCP and TLS); one more from it " <>
          "is closed as it is accepted. Clients behind one NAT share an address"
    },
    max_handshakes: %{
      side: :listener,
      check: {:count, 1, :none},
      default: 100,
      limit: true,
      group: "Limits",
      doc:
        "connections in their handshake at once, never more than `max_peers:`; one more " <>
          "is closed as it is accepted"
    },
    backlog: %{
      side: :listener,
      check: {:count, 1, :none},
      default: Transport.Options.default(:backlog),
      group: "Limits",
      doc: "connections the kernel queues before they are accepted"
    },
    max_calls: %{
      side: :both,
      check: {:count, 1, :none},
      default: 100,
      limit: true,
      group: "Limits",
      doc: "calls from the other side handled at once; past it they are answered `:busy`"
    },
    max_call_bytes: %{
      side: :both,
      check: {:count, 1, :none},
      default: {:derived, :max_call_bytes},
      default_text: "16 MB, or `max_frame_bytes` if that is more",
      limit: true,
      group: "Limits",
      doc:
        "bytes of the other side's calls, as they came on the wire, handled at once; " <>
          "past it a call is answered `:busy`, as at `max_calls:`. At least `max_frame_bytes:`"
    },
    max_casts: %{
      side: :both,
      check: {:count, 1, @max_window},
      default: 1_000,
      limit: true,
      group: "Limits",
      doc:
        "casts this side holds unhandled; said to the other side in the handshake, and " <>
          "each side's casts keep to the smaller of the two sides'"
    },
    max_cast_bytes: %{
      side: :both,
      check: {:count, 1, @max_window_bytes},
      default: {:derived, :max_cast_bytes},
      default_text: "16 MB, or `max_frame_bytes` if that is more",
      limit: true,
      group: "Limits",
      doc: "bytes of casts, as they come on the wire, this side holds unhandled; as `max_casts:`"
    },
    max_waiting: %{
      side: :both,
      check: {:count, 1, :none},
      default: 10_000,
      limit: true,
      group: "Limits",
      doc: "calls, and `sync/2`s, waiting for answers at once; past it, `{:error, :busy}`"
    },
    max_send_queue_bytes: %{
      side: :both,
      check: {:count, 1, :none},
      default: {:derived, :max_send_queue_bytes},
      default_text: "8 MB, or `max_frame_bytes` if that is more",
      limit: true,
      group: "Limits",
      doc:
        "bytes waiting to be written; past it a call or cast is `{:error, :busy}`, and past " <>
          "twice it the connection is closed as `:overloaded`. At least `max_frame_bytes:`"
    },
    max_listener_bytes: %{
      side: :listener,
      check: {:count, 1, :none},
      default: {:derived, :max_listener_bytes},
      default_text: "1 GB, or `max_call_bytes` + `max_cast_bytes` if that is more",
      limit: true,
      group: "Limits",
      doc:
        "bytes of their clients' calls being handled and casts not yet handled, as they came " <>
          "on the wire, all of a listener's connections hold at once; past it a call is " <>
          "answered `:busy`, as at `max_call_bytes:`, and a connection whose cast would go " <>
          "past it is closed as `:overloaded`, its client given its casts back. " <>
          "At least `max_frame_bytes:`"
    },
    max_streams: %{
      side: :both,
      check: {:count, 1, :none},
      default: 32,
      limit: true,
      group: "Limits",
      doc:
        "streams open on a connection at once, opened by either side, each counted until its " <>
          "handler on this side has ended; past it this side's `Tether.Stream.open/3` is " <>
          "`{:error, :busy}`, and the other side's is refused `:busy`"
    },
    stream_window_bytes: %{
      side: :both,
      check: {:count, 1, 0x7FFFFFFF},
      default: @mb,
      default_text: "1 MB",
      limit: true,
      group: "Limits",
      doc:
        "bytes of each stream this side holds unread; the other side sends no more until " <>
          "they are read. On a listener, each stream a client opens holds its window of " <>
          "`max_listener_bytes:` while it is open"
    },
    stream_resume_ms: %{
      side: :both,
      check: {:ms, 0},
      default: 60_000,
      limit: true,
      group: "Limits",
      doc:
        "the longest this side keeps a stream opened with `resume:` for its connection to " <>
          "be made again (`Tether.Stream.open/3`), whatever the other side asked for; `0` " <>
          "keeps none, and such a stream ends with its connection as any other"
    },
    max_frame_bytes: %{
      side: :both,
      check: {:count, 1, @max_frame},
      default: Transport.Options.default(:max_frame_bytes),
      limit: true,
      group: "Limits",
      doc:
        "the largest frame this side reads once the handshake is done; a bigger one closes " <>
          "the connection. The other side is told it in the handshake and sends nothing bigger: " <>
          "its call or cast is `{:error, {:invalid, :too_big}}` there, and its reply `:bad_reply` here"
    },
    max_hello_bytes: %{
      side: :both,
      check: {:count, 1, :none},
      default: Transport.Options.default(:max_hello_bytes),
      group: "Limits",
      doc: "the largest frame before the handshake is done"
    },
    # ---- time ----
    heartbeat_ms: %{
      side: :both,
      check: {:ms, 1},
      default: 15_000,
      group: "Time",
      doc: "how often each side pings"
    },
    dead_after_ms: %{
      side: :both,
      check: {:ms, 1},
      default: 45_000,
      group: "Time",
      doc:
        "nothing heard for this long and the connection is dead (noticed at the next " <>
          "heartbeat); longer than `heartbeat_ms:`"
    },
    connect_timeout: %{
      side: :client,
      check: {:ms, 1},
      default: 5_000,
      group: "Time",
      doc: "how long a dial, and each step of the handshake, may take"
    },
    handshake_timeout: %{
      side: :listener,
      check: {:ms, 1},
      default: 10_000,
      limit: true,
      group: "Time",
      doc:
        "how long a connection has, TLS, hello, proof, `authenticate:` and the client's " <>
          "`:here` all told, before it is closed"
    },
    send_timeout: %{
      side: :both,
      check: {:ms, 1},
      default: {:derived, :send_timeout},
      default_text: "`dead_after_ms` (45 s)",
      limit: true,
      group: "Time",
      doc: "how long a write may wait on a side that is not reading before the connection ends"
    },
    call_handler_timeout: %{
      side: :both,
      check: {:ms, 1},
      default: 60_000,
      limit: true,
      group: "Time",
      doc:
        "how long a handler of the other side's call may run here; it is stopped then, or " <>
          "sooner when its caller's own time is up or the caller gives up"
    },
    cast_handler_timeout: %{
      side: :both,
      check: {:ms, 1},
      default: 60_000,
      limit: true,
      group: "Time",
      doc: "how long a cast handler may run here; past it the connection ends as `:stuck`"
    },
    shutdown_grace_ms: %{
      side: :both,
      check: {:ms, 0},
      default: 5_000,
      limit: true,
      group: "Time",
      doc:
        "how long calls being answered may take to finish when the peer is stopped in " <>
          "order; then they are killed"
    },
    hibernate_after: %{
      side: :both,
      check: :hibernate,
      default: 15_000,
      group: "Time",
      doc:
        "milliseconds idle before a peer hibernates, as `GenServer`'s option of the same " <>
          "name; `:infinity` for never"
    },
    backoff_ms: %{
      side: :client,
      check: :backoff,
      default: {100, 30_000},
      default_text: "`{100, 30_000}`",
      group: "Time",
      doc:
        "`{min, max}`: the wait before dialing again starts at `min` and grows, with some " <>
          "randomness, to `max`"
    },
    # ---- as a process ----
    name: %{
      side: :both,
      check: :name,
      default: nil,
      group: "As a process",
      doc: "to register it under: an atom, `{:global, term}` or `{:via, module, term}`"
    },
    id: %{
      side: :both,
      check: :any,
      default: nil,
      group: "As a process",
      doc: "its id in a supervisor's children (default: the module)"
    },
    # ---- set by Tether itself, on the peers a listener starts ----
    role: %{side: :both, check: :any, default: :client, internal: true, doc: ""},
    listener: %{side: :both, check: :any, default: nil, internal: true, doc: ""},
    budget: %{side: :both, check: :any, default: nil, internal: true, doc: ""},
    # Who keeps this listener's resumable streams (Tether.Stream.Keepers).
    keepers: %{side: :both, check: :any, default: nil, internal: true, doc: ""},
    # The handshake revisions to speak, in place of this build's own: for
    # tests, to be a build from before a revision.
    revisions: %{side: :both, check: :any, default: nil, internal: true, doc: ""}
  ]

  @keys Keyword.keys(@schema)
  @public for {key, spec} <- @schema, !spec[:internal], do: key
  @specs Map.new(@schema)

  # `inspect/1` of it never shows a secret or a key, nor what `socket:`
  # holds, which can be a key too.
  @derive {Inspect, except: [:secret, :identity, :socket]}
  defstruct @keys ++ [link: []]

  @typedoc """
  The options, checked, with every default resolved. `link` holds the
  options of a link of your own (`c:Tether.Transport.options/0`).
  """
  @type t :: %__MODULE__{}

  @typedoc "Which end: a client, or a listener."
  @type side :: :client | :listener

  # ---- the schema, read ----

  @doc "The options `side` takes, in the order they are documented."
  @spec keys(side()) :: [atom()]
  def keys(side), do: for(key <- @public, @specs[key].side in [side, :both], do: key)

  @doc "The limits in docs/operations.md's table."
  @spec limits() :: [atom()]
  def limits, do: for({key, spec} <- @schema, spec[:limit], do: key)

  @doc "What `key` must be and does, as data."
  @spec spec(atom()) :: map()
  def spec(key), do: Map.fetch!(@specs, key)

  @doc "The default of `key`, as the docs say it: `1,000`, `16 MB`, `45 s`."
  @spec default_text(atom()) :: String.t()
  def default_text(key) do
    spec = spec(key)

    case spec do
      %{default_text: text} -> text
      %{default: value} -> shown(key, value)
    end
  end

  defp shown(key, value) when is_integer(value) do
    cond do
      String.ends_with?(Atom.to_string(key), "_bytes") -> bytes(value)
      match?({:ms, _}, spec(key).check) or key == :hibernate_after -> ms(value)
      true -> count(value)
    end
  end

  defp shown(_key, value), do: "`#{inspect(value)}`"

  defp bytes(n) when rem(n, @mb) == 0, do: "#{div(n, @mb)} MB"
  defp bytes(n) when rem(n, @kb) == 0, do: "#{div(n, @kb)} KB"
  defp bytes(n), do: "#{count(n)} bytes"

  defp ms(n) when rem(n, 1_000) == 0, do: "#{div(n, 1_000)} s"
  defp ms(n), do: "#{n} ms"

  defp count(n),
    do: n |> Integer.to_string() |> String.replace(~r/\B(?=(\d{3})+$)/, ",")

  @doc """
  The options `side` takes, as a Markdown list: generated from the
  schema, for the docs of `Tether.Client` and `Tether.Listener`.
  """
  @spec docs(side()) :: String.t()
  def docs(side) do
    side
    |> keys()
    |> Enum.chunk_by(&@specs[&1].group)
    |> Enum.map_join("\n", fn [first | _] = keys ->
      "### #{@specs[first].group}\n\n" <>
        Enum.map_join(keys, "", fn key ->
          "  * `#{key}:` #{@specs[key].doc}#{default_doc(key)}\n"
        end)
    end)
  end

  defp default_doc(key) do
    case spec(key) do
      %{default_text: text} -> " (default: #{text})"
      %{default: nil} -> ""
      %{default: {:derived, :port}} -> ""
      %{default: value} when value in [%{}, [], false] -> ""
      %{default: _} -> " (default: #{default_text(key)})"
    end
  end

  @doc "The largest `max_cast_bytes:` a side may say: 2^60."
  @spec max_window_bytes() :: pos_integer()
  def max_window_bytes, do: @max_window_bytes

  # ---- checking ----

  @doc """
  `opts` checked for `side`, in the caller, with every default resolved.
  Raises `ArgumentError` naming the key, what was wrong, and the nearest
  valid name.

  `secret:` and `identity:` given as a function or `{m, f, a}` are left
  as given: each process that needs one calls it as it starts
  (`resolve/2`), and checks what it gives (`check_resolved!/1`).
  """
  @spec validate!(term(), side()) :: t()
  def validate!(opts, side) when side in [:client, :listener] do
    unless keyword?(opts), do: raise(ArgumentError, "options must be a keyword list")
    opts = given(opts)

    # A link of your own may take options of its own, which it lists.
    own = links_own(Keyword.get(opts, :transport))
    {link, ours} = Enum.split_with(opts, fn {key, _} -> key in own end)

    for {key, value} <- ours do
      check_key!(key, side)
      check!(key, @specs[key].check, value)
    end

    ours = Enum.map(ours, &as_said/1)

    role = if side == :listener, do: :server, else: :client

    options =
      %__MODULE__{}
      |> Map.merge(Map.new(@schema, fn {key, spec} -> {key, spec.default} end))
      |> Map.merge(Map.new(ours))
      |> Map.merge(%{link: link, role: role})
      |> derive(ours, side)

    check_together!(options, side)
    options
  end

  @doc """
  `opts` as they are read: each key once, the first given (as
  `Keyword.get/2` reads it). What a child spec holds is then what is in
  force. Anything but a keyword list is left as it is, for `validate!/2`
  to refuse.
  """
  @spec given(term()) :: term()
  def given(opts) do
    if keyword?(opts), do: Enum.uniq_by(opts, &elem(&1, 0)), else: opts
  end

  defp keyword?(opts),
    do: is_list(opts) and Enum.all?(opts, &match?({key, _} when is_atom(key), &1))

  # One form for what goes on the wire: a protocol named by an atom is
  # named by its text (a module's without `Elixir.`), and versions go
  # smallest first.
  defp as_said({:protocol, name}) when is_atom(name) and name != nil, do: {:protocol, named(name)}
  defp as_said({:versions, versions}), do: {:versions, Enum.sort(versions)}
  defp as_said(other), do: other

  defp named(name), do: name |> Atom.to_string() |> String.replace_prefix("Elixir.", "")

  defp links_own(link) when is_atom(link) and link not in [nil, :tls, :tcp, :local, :memory] do
    if Code.ensure_loaded?(link) and function_exported?(link, :options, 0),
      do: link.options(),
      else: []
  end

  defp links_own(_link), do: []

  defp check_key!(key, side) do
    cond do
      key not in @public ->
        raise ArgumentError, "unknown option #{key}:" <> suggestion(key)

      @specs[key].side not in [side, :both] ->
        raise ArgumentError,
              "#{key}: is not an option of #{if side == :client, do: "a client", else: "a listener"}"

      true ->
        :ok
    end
  end

  defp suggestion(key) do
    name = Atom.to_string(key)

    {best, score} =
      @public
      |> Enum.map(&{&1, String.jaro_distance(name, Atom.to_string(&1))})
      |> Enum.max_by(&elem(&1, 1))

    if score >= 0.8, do: " (did you mean #{best}:?)", else: ""
  end

  # Defaults worked out from the other options, once those are known.
  defp derive(options, given, side) do
    options =
      for {key, %{default: {:derived, name}}} <- @schema,
          not Keyword.has_key?(given, key),
          reduce: options,
          do: (options -> Map.put(options, key, derived(name, &Map.fetch!(options, &1), side)))

    # Never more slots for handshakes than for peers: each is a peer.
    if side == :listener,
      do: %{options | max_handshakes: min(options.max_handshakes, options.max_peers)},
      else: options
  end

  # With a `max_frame_bytes:` bigger than the usual queue or cast window,
  # the default for each is one frame: or the biggest message allowed
  # could never be sent, and raising one limit would mean knowing of two
  # more.
  defp derived(:max_cast_bytes, get, _side), do: max(16 * @mb, get.(:max_frame_bytes))
  defp derived(:max_call_bytes, get, _side), do: max(16 * @mb, get.(:max_frame_bytes))
  defp derived(:max_peers_per_address, get, _side), do: get.(:max_peers)

  defp derived(:max_listener_bytes, get, _side),
    do: max(1_024 * @mb, get.(:max_call_bytes) + get.(:max_cast_bytes))

  defp derived(:max_send_queue_bytes, get, _side), do: max(8 * @mb, get.(:max_frame_bytes))
  defp derived(:send_timeout, get, _side), do: get.(:dead_after_ms)
  defp derived(:port, _get, :listener), do: 0
  defp derived(:port, _get, _side), do: nil

  # What only the options together or the link can say.
  defp check_together!(o, side) do
    unless o.dead_after_ms > o.heartbeat_ms,
      do: raise(ArgumentError, "dead_after_ms: must be longer than heartbeat_ms:")

    # A frame that could never be queued would be :busy for ever.
    if o.max_send_queue_bytes < o.max_frame_bytes,
      do:
        raise(
          ArgumentError,
          "max_send_queue_bytes: (#{o.max_send_queue_bytes}) must be at least " <>
            "max_frame_bytes: (#{o.max_frame_bytes}): a frame bigger than the queue " <>
            "could never be sent"
        )

    # A call bigger than the bytes calls may hold would be :busy for ever.
    if o.max_call_bytes < o.max_frame_bytes,
      do:
        raise(
          ArgumentError,
          "max_call_bytes: (#{o.max_call_bytes}) must be at least " <>
            "max_frame_bytes: (#{o.max_frame_bytes}): a call bigger than it " <>
            "could never be handled"
        )

    # A call or a cast bigger than all a listener may hold would be
    # refused for ever.
    if side == :listener and o.max_listener_bytes < o.max_frame_bytes,
      do:
        raise(
          ArgumentError,
          "max_listener_bytes: (#{o.max_listener_bytes}) must be at least " <>
            "max_frame_bytes: (#{o.max_frame_bytes}): a call or a cast bigger than it " <>
            "could never be handled"
        )

    kind = o.transport
    if side == :listener, do: private!(o)
    check_said!(o)
    unless deferred?(o), do: secrets!(o.secret)

    if side == :client do
      case kind do
        :memory -> required!(o, :address)
        :local -> required!(o, :path)
        _ -> Enum.each([:host, :port], &required!(o, &1))
      end

      private!(o)
    else
      case kind do
        :memory -> required!(o, :address)
        :local -> required!(o, :path)
        _ -> :ok
      end
    end

    :ok
  end

  # Missing, a key is named alone: never the options, which hold the secret.
  defp required!(o, key) do
    if Map.fetch!(o, key) == nil, do: raise(ArgumentError, "missing option #{key}:")
    :ok
  end

  # The link's own rules, and the secret's: only on what is known now. A
  # `secret:` or `identity:` given as a function is checked by the process
  # that calls it (check_resolved!/1).
  defp private!(o) do
    unless deferred?(o), do: Transport.private!(o.transport, where(o), to_list(o), o.role)

    :ok
  end

  defp where(%{role: :client} = o), do: o.host
  defp where(o), do: o.ip

  defp secrets!(secret) do
    unless Tether.Handshake.secrets?(secret),
      do:
        raise(
          ArgumentError,
          "secret: must be at least 32 random bytes, such as :crypto.strong_rand_bytes(32) " <>
            "(or a list of them, the current one first)"
        )
  end

  defp check_said!(o) do
    if o.protocol == nil, do: raise(ArgumentError, "missing option protocol:")

    case Tether.Codec.hello(o.hello) do
      :ok ->
        :ok

      {:error, _} ->
        raise ArgumentError,
              "hello: must be a map of plain data (binaries, numbers, atoms, and lists, " <>
                "tuples and maps of them), got #{inspect(o.hello)}"
    end

    :ok
  end

  # ---- each value ----

  defp check!(_key, :any, _value), do: :ok

  defp check!(_key, :protocol, nil), do: :ok

  defp check!(key, :protocol, value) do
    {_versions, _version, max} = Tether.Handshake.limits()
    name = if is_atom(value) and not is_boolean(value), do: named(value), else: value

    unless is_binary(name) and name != "" and byte_size(name) <= max,
      do: bad!(key, value, "a string of 1 to #{max} bytes, or an atom")
  end

  defp check!(key, :versions, value) do
    {most, biggest, _name} = Tether.Handshake.limits()

    unless is_list(value) and value != [] and List.improper?(value) == false and
             length(value) <= most and
             Enum.all?(value, &(is_integer(&1) and &1 >= 1 and &1 <= biggest)) and
             Enum.uniq(value) == value,
           do:
             raise(
               ArgumentError,
               "#{key}: must be a list of 1 to #{most} different positive integers, such " <>
                 "as [1, 2], got #{inspect(value)}"
             )
  end

  defp check!(key, :handler, value) do
    unless value == nil or (is_atom(value) and Code.ensure_loaded?(value)),
      do: raise(ArgumentError, "#{key}: must be a module, got #{inspect(value)}")

    unless value == nil or function_exported?(value, :handle_call, 2) or
             function_exported?(value, :handle_cast, 2) or
             function_exported?(value, :handle_stream, 2),
           do:
             raise(
               ArgumentError,
               "#{key}: #{inspect(value)} has none of handle_call/2, handle_cast/2 and " <>
                 "handle_stream/2 (see Tether.Handler)"
             )
  end

  defp check!(key, :map, value) do
    unless is_map(value), do: bad!(key, value, "a map")
  end

  # Socket options can hold key material (`key:`, `password:`), so what
  # is wrong is said by place and kind, never by value: a list printed in
  # an error is a list printed in a crash report.
  defp check!(key, :keyword, value) do
    what = "a list of socket options, each {key, value} with an atom key, or an atom"

    unless is_list(value) and List.improper?(value) == false,
      do: raise(ArgumentError, "#{key}: must be #{what}, got a #{kind(value)}")

    value
    |> Enum.with_index(1)
    |> Enum.each(fn
      {{option, _value}, _at} when is_atom(option) ->
        :ok

      {option, _at} when is_atom(option) ->
        :ok

      {other, at} ->
        raise ArgumentError, "#{key}: must be #{what}; item #{at} is a #{kind(other)}"
    end)
  end

  defp check!(key, :boolean, value) do
    unless is_boolean(value), do: bad!(key, value, "true or false")
  end

  defp check!(key, {:count, least, most}, value) do
    unless is_integer(value) and value >= least and (most == :none or value <= most) do
      what =
        case most do
          :none -> "an integer of at least #{least}"
          @max_window_bytes -> "an integer from #{least} to 2^60"
          _ -> "an integer from #{least} to #{most}"
        end

      bad!(key, value, what)
    end
  end

  defp check!(key, {:ms, least}, value) do
    unless is_integer(value) and value >= least and value <= @max_ms do
      if value == :infinity,
        do:
          raise(
            ArgumentError,
            "#{key}: must be milliseconds, not :infinity: nothing Tether waits on may " <>
              "wait for ever"
          )

      bad!(key, value, "milliseconds, an integer from #{least} to #{@max_ms}")
    end
  end

  defp check!(key, :hibernate, value) do
    unless value == :infinity or (is_integer(value) and value > 0),
      do: bad!(key, value, "milliseconds, at least 1, or :infinity")
  end

  defp check!(key, :backoff, value) do
    case value do
      {min, max}
      when is_integer(min) and is_integer(max) and min > 0 and max >= min and max <= @max_ms ->
        :ok

      _ ->
        bad!(
          key,
          value,
          "{min, max} in milliseconds, both at least 1, min no more than max, max no " <>
            "more than #{@max_ms}"
        )
    end
  end

  defp check!(key, :port, value) do
    unless value == nil or (is_integer(value) and value >= 0 and value <= 65_535),
      do: bad!(key, value, "a port number, 0 to 65535 (0 for any, listening)")
  end

  defp check!(key, :server, value) do
    unless value in [nil, :any] or (is_binary(value) and value != ""),
      do: bad!(key, value, "the server's name, a non-empty string, or :any")
  end

  defp check!(key, :authenticate, value) do
    unless value == nil or is_function(value, 1) or is_function(value, 2),
      do: raise(ArgumentError, "#{key}: must be a function of one or two arguments")
  end

  defp check!(_key, :transport, value) do
    Transport.link!(value)
    :ok
  end

  defp check!(key, :name, value) do
    unless value == nil or is_atom(value) or match?({:global, _}, value) or
             match?({:via, m, _} when is_atom(m), value),
           do: bad!(key, value, "an atom, {:global, term} or {:via, module, term}")
  end

  # What a function gives is checked when it is called.
  defp check!(_key, check, value)
       when check in [:secret, :identity] and
              (is_function(value, 0) or
                 (is_tuple(value) and tuple_size(value) == 3 and is_atom(elem(value, 0)) and
                    is_atom(elem(value, 1)) and is_list(elem(value, 2)))),
       do: :ok

  # A value: checked with the link (check_together!/2).
  defp check!(_key, check, _value) when check in [:secret, :identity], do: :ok

  # The value of a limit is safe to show: it is a limit, never the secret.
  @spec bad!(atom(), term(), String.t()) :: no_return()
  defp bad!(key, value, what) do
    shown = if is_number(value) or is_atom(value), do: inspect(value), else: "a #{kind(value)}"
    raise ArgumentError, "#{key}: must be #{what}, got #{shown}"
  end

  defp kind(value) when is_binary(value), do: "string"
  defp kind(value) when is_list(value), do: "list"
  defp kind(value) when is_tuple(value), do: "tuple"
  defp kind(value) when is_map(value), do: "map"
  defp kind(_value), do: "term"

  # ---- secrets given as functions ----

  @doc "Whether `secret:` or `identity:` is given as a function, to be called."
  @spec deferred?(t()) :: boolean()
  def deferred?(%__MODULE__{secret: secret, identity: identity}),
    do: callable?(secret) or callable?(identity)

  defp callable?(value),
    do:
      is_function(value, 0) or
        match?({m, f, a} when is_atom(m) and is_atom(f) and is_list(a), value)

  @doc """
  `options` with `secret:` and `identity:` (those of `keys` this process
  needs) called, where given as a function, in the process that needs
  what they give. A value is left as it is.
  """
  @spec resolve(t(), [:secret | :identity]) :: t()
  def resolve(%__MODULE__{} = options, keys) do
    Enum.reduce(keys, options, fn key, options ->
      case Map.fetch!(options, key) do
        fun when is_function(fun, 0) ->
          Map.put(options, key, gave!(key, fun.()))

        {m, f, a} when is_atom(m) and is_atom(f) and is_list(a) ->
          Map.put(options, key, gave!(key, apply(m, f, a)))

        _value ->
          options
      end
    end)
  end

  # A function that gives nothing (an environment variable not set) is a
  # mistake, never "no secret": that once turned authentication off.
  defp gave!(key, nil),
    do: raise(ArgumentError, "#{key}: was given as a function, which gave nil")

  defp gave!(_key, value), do: value

  @doc """
  The options with a `secret:` or `identity:` given as a function called
  and checked, in the process that calls this. Options given outright
  come back as they are.
  """
  @spec resolved!(t()) :: t()
  def resolved!(%__MODULE__{} = options) do
    if deferred?(options) do
      resolved = resolve(options, [:secret, :identity])
      check_resolved!(resolved)
      resolved
    else
      options
    end
  end

  @doc """
  What `check_together!/2` could not check while `secret:` or `identity:`
  was a function: called now (`resolve/2`), they are.
  """
  @spec check_resolved!(t()) :: :ok
  def check_resolved!(%__MODULE__{} = o) do
    Transport.private!(o.transport, where(o), to_list(o), o.role)
    secrets!(o.secret)
    :ok
  end

  # ---- read ----

  @doc """
  `options` as the keyword list a link takes (`Tether.Transport`):
  every option that has a value, and a link's own options.
  """
  @spec to_list(t()) :: keyword()
  def to_list(%__MODULE__{} = o) do
    ours =
      Enum.flat_map(@keys, fn key ->
        value = Map.fetch!(o, key)
        if value == nil or callable?(value), do: [], else: [{key, value}]
      end)

    ours ++ o.link
  end

  @doc """
  One option: from `t:t/0`, or from a keyword list (as a test gives
  `Tether.Handshake` one), where a key not given is its default.
  """
  @spec get(t() | keyword(), atom()) :: term()
  def get(%__MODULE__{} = o, key), do: Map.fetch!(o, key)

  def get(opts, key) when is_list(opts) and key in @keys do
    case Keyword.fetch(opts, key) do
      {:ok, value} ->
        value

      :error ->
        case @specs[key].default do
          {:derived, name} ->
            derived(name, &get(opts, &1), :client)

          value ->
            value
        end
    end
  end
end
