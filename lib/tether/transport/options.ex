defmodule Tether.Transport.Options do
  @moduledoc """
  What the links share: the socket options every frame-carrying socket
  starts from, the frame cap, the write timeout, and how a name becomes
  an address. A link of your own may use them, so its sockets behave
  like these.
  """

  # A link's own defaults, for a link used on its own, as a test does.
  # A connection always says each: Tether.Options takes its defaults
  # for these from here, so each is said in one place.
  @defaults [
    max_frame_bytes: 1_048_576,
    max_hello_bytes: 65_536,
    backlog: 1_024,
    send_timeout: 45_000
  ]

  @doc """
  A link's default for `key`: `max_frame_bytes:` (1 MB), `max_hello_bytes:`
  (64 KB), `backlog:` (1,024) and `send_timeout:` (45 s).
  """
  @spec default(:max_frame_bytes | :max_hello_bytes | :backlog | :send_timeout) :: pos_integer()
  def default(key), do: Keyword.fetch!(@defaults, key)

  @doc "Binary, length-prefixed (`packet: 4`), capped at `max_frame_bytes:`, passive."
  @spec base(keyword()) :: keyword()
  def base(opts), do: [:binary, packet: 4, packet_size: max_frame(opts), active: false]

  @doc "How many connections a listener queues before accepting: `backlog:`, 1,024."
  @spec backlog(keyword()) :: keyword()
  def backlog(opts), do: [backlog: Keyword.get(opts, :backlog, default(:backlog))]

  @doc """
  A write that can't finish in `send_timeout:` closes the socket. (A
  connection says it: `dead_after_ms:` unless told otherwise.)
  """
  @spec writes(keyword()) :: keyword()
  def writes(opts),
    do: [
      send_timeout: Keyword.get(opts, :send_timeout, default(:send_timeout)),
      send_timeout_close: true
    ]

  @doc "The largest frame once the handshake is done: `max_frame_bytes:`, 1 MB."
  @spec max_frame(keyword()) :: pos_integer()
  def max_frame(opts), do: Keyword.get(opts, :max_frame_bytes, default(:max_frame_bytes))

  @doc "What `socket:` passes to the socket as it is."
  @spec socket(keyword()) :: keyword()
  def socket(opts), do: Keyword.get(opts, :socket, [])

  @doc "The address for `host`: IPv4 if it has one, else IPv6."
  @spec resolve(Tether.Transport.host()) ::
          {:ok, :inet.ip_address()} | {:error, :inet.posix()}
  def resolve(host) when is_tuple(host), do: {:ok, host}

  def resolve(host) when is_binary(host) or is_list(host) do
    host = to_charlist(host)

    case :inet.parse_address(host) do
      {:ok, address} ->
        {:ok, address}

      {:error, _} ->
        with {:error, _} <- :inet.getaddr(host, :inet), do: :inet.getaddr(host, :inet6)
    end
  end

  @doc "`[:inet6]` for an IPv6 address, else nothing."
  @spec family(:inet.ip_address()) :: [:inet6]
  def family(address) when tuple_size(address) == 8, do: [:inet6]
  def family(_address), do: []

  @doc "The local address a client binds, if it names one (`ip:`)."
  @spec from(Tether.Transport.host() | nil) :: {:ok, keyword()} | {:error, :inet.posix()}
  def from(nil), do: {:ok, []}
  def from(ip), do: with({:ok, address} <- resolve(ip), do: {:ok, [ip: address]})

  @doc "Where a listener binds: `ip:`, resolved, or `default` when there is none."
  @spec bind(Tether.Transport.host() | nil, keyword()) ::
          {:ok, keyword()} | {:error, :inet.posix()}
  def bind(nil, default), do: {:ok, default}

  def bind(ip, _default),
    do: with({:ok, address} <- resolve(ip), do: {:ok, [ip: address] ++ family(address)})

  @doc """
  Raise if a listener's `socket:` says where to bind. Where a listener
  binds is said with `ip:`, which the plaintext rule checks, never in
  `socket:`, which it doesn't (and which the socket would take over `ip:`).
  """
  @spec bind_with_ip!(keyword(), Tether.Transport.role()) :: :ok
  def bind_with_ip!(opts, role) do
    socket = socket(opts)

    if role == :server and (Keyword.has_key?(socket, :ip) or Keyword.has_key?(socket, :ifaddr)),
      do:
        raise(
          ArgumentError,
          "say where to listen with ip:, not in socket: (#{inspect(Keyword.take(socket, [:ip, :ifaddr]))})"
        )

    :ok
  end

  @doc """
  A secret, or a list of them with no gap in it: a nil there would be no
  secret at all for whoever it fell to. The connection checks their
  length too.
  """
  @spec secret?(term()) :: boolean()
  def secret?([_ | _] = secrets), do: Enum.all?(secrets, &is_binary/1)
  def secret?(secret), do: is_binary(secret)

  @doc """
  An option that must be given. Missing, it is named alone:
  `Keyword.fetch!/2` would print every option, the secret too.
  """
  @spec option!(keyword(), atom()) :: term()
  def option!(opts, key) do
    case Keyword.fetch(opts, key) do
      {:ok, value} -> value
      :error -> raise ArgumentError, "missing option #{key}:"
    end
  end
end
