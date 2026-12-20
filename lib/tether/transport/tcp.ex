defmodule Tether.Transport.TCP do
  @moduledoc """
  `transport: :tcp`: plain TCP, on loopback or on a network that already
  encrypts.

  Nothing here encrypts, so what keeps it private is where it runs. To or
  from anything but loopback it is refused unless you say
  `network_encrypts: true`, which is a claim that the network
  encrypts it already (WireGuard; Fly's private network). A listener with
  no `ip:` binds loopback. Any user on the machine can open a port on
  loopback, so a `secret:` is needed there too, on both sides, unless
  you say `anyone: true` (this listener serves anyone who connects; this
  client talks to whoever answers). Prefer `Tether.Transport.Local`
  where both sides can share a folder.
  """

  @behaviour Tether.Transport

  alias Tether.Transport
  alias Tether.Transport.Options

  @impl true
  @spec connect(Transport.host(), :inet.port_number(), keyword(), timeout()) ::
          {:ok, :gen_tcp.socket()} | {:error, Transport.reason()}
  def connect(host, port, opts, timeout), do: dial(:gen_tcp, host, port, [], opts, timeout)

  @impl true
  @spec listen(:inet.port_number(), keyword()) ::
          {:ok, :gen_tcp.socket()} | {:error, Transport.reason()}
  def listen(port, opts), do: bind(:gen_tcp, port, [ip: {127, 0, 0, 1}], [], opts)

  # Each frame goes as soon as it is written: a call, its reply or a
  # small cast never waits on Nagle for the other side's delayed ACK.
  # Accepted sockets take it from the listening one; `socket:` comes
  # after, so `socket: [nodelay: false]` turns it off.
  @nodelay [nodelay: true]

  @doc false
  # What TCP and TLS share: dialing `host` from `ip:`, and binding a
  # listener to `ip:` (or `default`). `extra` goes before `socket:`.
  @spec dial(module(), Transport.host(), :inet.port_number(), keyword(), keyword(), timeout()) ::
          {:ok, term()} | {:error, Transport.reason()}
  def dial(mod, host, port, extra, opts, timeout) do
    with {:ok, address} <- Options.resolve(host),
         {:ok, from} <- Options.from(Keyword.get(opts, :ip)) do
      mod.connect(
        address,
        port,
        Options.base(opts) ++
          Options.writes(opts) ++
          @nodelay ++ Options.family(address) ++ from ++ extra ++ Options.socket(opts),
        timeout
      )
    end
  end

  @doc false
  @spec bind(module(), :inet.port_number(), keyword(), keyword(), keyword()) ::
          {:ok, term()} | {:error, Transport.reason()}
  def bind(mod, port, default, extra, opts) do
    base =
      Options.base(opts) ++
        [reuseaddr: true] ++ @nodelay ++ Options.backlog(opts) ++ Options.writes(opts)

    with {:ok, bind} <- Options.bind(Keyword.get(opts, :ip), default),
         do: mod.listen(port, base ++ bind ++ extra ++ Options.socket(opts))
  end

  @impl true
  @spec accept(:gen_tcp.socket(), timeout()) ::
          {:ok, :gen_tcp.socket()} | {:error, Transport.reason()}
  def accept(listen, timeout), do: :gen_tcp.accept(listen, timeout)

  @impl true
  @spec send(:gen_tcp.socket(), iodata()) :: :ok | {:error, Transport.reason()}
  def send(socket, data), do: :gen_tcp.send(socket, data)

  @impl true
  @spec recv(:gen_tcp.socket(), timeout()) :: {:ok, binary()} | {:error, Transport.reason()}
  def recv(socket, timeout), do: :gen_tcp.recv(socket, 0, timeout)

  @impl true
  @spec close(:gen_tcp.socket()) :: :ok
  def close(socket), do: :gen_tcp.close(socket)

  @impl true
  @spec next(:gen_tcp.socket()) :: :ok | {:error, Transport.reason()}
  def next(socket), do: :inet.setopts(socket, active: :once)

  @impl true
  @spec give(:gen_tcp.socket(), pid()) :: :ok | {:error, Transport.reason()}
  def give(socket, pid), do: :gen_tcp.controlling_process(socket, pid)

  @impl true
  @spec cap(:gen_tcp.socket(), pos_integer()) :: :ok | {:error, Transport.reason()}
  def cap(socket, size), do: :inet.setopts(socket, packet_size: size)

  @impl true
  @spec stream(:gen_tcp.socket()) :: :ok | {:error, Transport.reason()}
  def stream(socket), do: :inet.setopts(socket, packet: :raw)

  @impl true
  @spec port(:gen_tcp.socket()) :: {:ok, :inet.port_number()} | {:error, Transport.reason()}
  def port(listen), do: :inet.port(listen)

  @impl true
  @spec classify(:gen_tcp.socket(), term()) ::
          {:data, binary()} | :closed | {:error, Transport.reason()} | :other
  def classify(socket, {:tcp, socket, data}), do: {:data, data}
  def classify(socket, {:tcp_closed, socket}), do: :closed
  def classify(socket, {:tcp_error, socket, reason}), do: {:error, reason}
  def classify(_socket, _message), do: :other

  @impl true
  @spec private!(Transport.host() | nil, keyword(), Tether.Transport.role()) :: :ok
  def private!(where, opts, role) do
    Options.bind_with_ip!(opts, role)

    cond do
      Keyword.get(opts, :network_encrypts) == true -> :ok
      role == :server and where == nil -> :ok
      Transport.loopback?(where) -> :ok
      true -> raise ArgumentError, unencrypted(role, where)
    end

    unless Options.secret?(Keyword.get(opts, :secret)) or Keyword.get(opts, :anyone) == true,
      do:
        raise(
          ArgumentError,
          "transport: :tcp needs secret: on both sides: any user on this machine (or on the " <>
            "network) can open a port, and with no secret anyone who does is taken. If this " <>
            if(role == :server,
              do: "listener serves anyone who connects",
              else: "client talks to whoever answers"
            ) <> ", say anyone: true"
        )

    :ok
  end

  defp unencrypted(role, where) do
    verb = if role == :server, do: "listen on", else: "dial"

    "plain TCP would #{verb} #{inspect(where)} unencrypted. Use transport: :tls between " <>
      "machines, LAN included, or :local between programs on one machine. If the network " <>
      "itself encrypts (WireGuard, Fly's private network), say network_encrypts: true."
  end
end
