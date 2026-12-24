defmodule Tether.Transport do
  @moduledoc """
  The socket under a peer, and the behaviour every link implements.

  A link carries whole frames, in order, capped in size, from one end to
  the other: a Unix domain socket (`:local`, `Tether.Transport.Local`)
  between two programs on one machine, TLS (`:tls`,
  `Tether.Transport.TLS`) between machines, plain TCP (`:tcp`,
  `Tether.Transport.TCP`) on loopback or a network that already
  encrypts, or processes in one BEAM (`:memory`,
  `Tether.Transport.InMemory`). `transport:` takes one of those atoms
  or any module that implements this behaviour, and is `:tls` when not
  given. Each link's moduledoc says what keeps it private.

  Frames are length-prefixed (`packet: 4`) and capped (`max_frame_bytes:`,
  default 1 MB), so a peer can never send half a message or an endless
  one. Sockets run in `active: :once`: a peer reads one frame, then asks
  for the next, so a flood waits in the kernel instead of in its mailbox.

  Once the handshake is done, a link that implements `c:stream/1` (TCP,
  TLS and `:local` do) carries the same bytes as they come instead of
  whole frames, and the peer finds the frames in them itself. A frame is
  then written a slice of 64 KB at a time, and read as its bytes arrive:
  a big frame on a slow link that is moving is neither cut off by
  `send_timeout:` nor taken for a dead connection. The bytes on the wire
  are the same either way.

  A write that cannot finish in `send_timeout:` (default: `dead_after_ms:`,
  45 s) closes the socket, so a peer whose other end stopped reading is
  not stuck in a write forever. Over a link that streams, that is a limit
  on each slice of a frame, not on the whole frame. A listener queues up
  to `backlog:` (1,024) connections not yet accepted.

  Names resolve to IPv4 when they have an IPv4 address and to IPv6
  otherwise, so a name with only an IPv6 address (Fly's `*.internal`)
  works without saying so. A listener binds to `ip:`, an address or a
  name for one (on Fly, `"fly-local-6pn"` for the private network only),
  or, for plain TCP, to loopback when there is none (TLS: every address).

  ## Which one

  In one BEAM, `:memory`: the whole stack without a socket, trusting the
  BEAM both sides share. On one machine, `:local`: a socket file at
  `path:`, in a folder only its owner can open. Off the machine, `:tls`:
  always, LAN included. Plain `:tcp` to or from anything but loopback is
  refused unless you say `network_encrypts: true`, which is a
  claim that the network encrypts it already (WireGuard; Fly's private
  network).

  ## A link of your own

  A module with `@behaviour Tether.Transport` is a link: pass it as
  `transport:` to a listener and a client. Its callbacks take and return
  its own sockets; this module wraps them. `private!/3` is where it
  refuses options that wouldn't keep the link private, and `options/0`
  lists any options of its own (any other key Tether doesn't know is
  refused). Peers dial a custom link with `host:` and `port:`.
  """

  alias Tether.Transport.{InMemory, Local, TCP, TLS}

  defstruct [:mod, :kind, :socket]

  @typedoc """
  What carries a connection: `:memory`, `:local`, `:tcp`, `:tls`, or a
  module that implements `Tether.Transport`.
  """
  @type kind :: :memory | :local | :tcp | :tls | module()

  @typedoc """
  A link's own socket: a connection, or a listening socket. A `:memory`
  listener's socket is its process and the frame cap of the ends it
  accepts.
  """
  @type socket ::
          :gen_tcp.socket()
          | :ssl.sslsocket()
          | pid()
          | {pid(), pos_integer()}
          | term()

  @typedoc "An open connection or listening socket, with the link that made it."
  @type t :: %__MODULE__{mod: module(), kind: kind(), socket: socket()}

  @typedoc "A side of a connection."
  @type role :: :client | :server

  @typedoc "A name or address to dial or bind."
  @type host :: String.t() | charlist() | :inet.ip_address()

  @typedoc "Where a listener is: a port, a socket file's path, or a `:memory` address."
  @type where :: :inet.port_number() | String.t() | term()

  @typedoc """
  Why a socket operation failed: what `:gen_tcp`, `:ssl` or
  the `:memory` link gave (`:ssl`'s own reasons are any term),
  `:not_tls13`, or for a `:local` listener a tuple naming the path.
  """
  @type reason :: term()

  @typedoc """
  Who the other end is, as the link knows it: the link, and for TLS the
  certificate the other end presented (DER), if it presented one.
  """
  @type identity :: %{link: kind(), certificate: binary() | nil}

  # ---- the behaviour ----

  @doc "Dial. `host` and `port` are the client's `host:` and `port:`; `opts` all its options."
  @callback connect(host() | nil, :inet.port_number() | nil, opts :: keyword(), timeout()) ::
              {:ok, socket()} | {:error, reason()}

  @doc "Listen on `port` (0 for any), with the listener's options."
  @callback listen(:inet.port_number(), opts :: keyword()) ::
              {:ok, socket()} | {:error, reason()}

  @doc "Stop listening, and clean up whatever listening left behind. Default: `close/1`."
  @callback unlisten(listen :: socket()) :: :ok | {:error, reason()}

  @doc "Take the next connection, without waiting on anything the client must do."
  @callback accept(listen :: socket(), timeout()) :: {:ok, socket()} | {:error, reason()}

  @doc """
  Finish accepting, in the process that will own the connection (TLS:
  its handshake), with the options of the peer that will own it (TLS:
  the certificate its `identity:` gives now). Default: nothing to finish.
  """
  @callback handshake(socket(), opts :: keyword(), timeout()) ::
              {:ok, socket()} | {:error, reason()}

  @doc "Write one frame; after `c:stream/1`, the bytes as given."
  @callback send(socket(), iodata()) :: :ok | {:error, reason()}

  @doc "Read one frame, passively."
  @callback recv(socket(), timeout()) :: {:ok, binary()} | {:error, reason()}

  @doc "Close a connection or a listening socket."
  @callback close(socket()) :: :ok | {:error, reason()}

  @doc """
  Deliver the next frame as a message, once (`active: :once`); after
  `c:stream/1`, the next bytes that came, however many.
  """
  @callback next(socket()) :: :ok | {:error, reason()}

  @doc "Make `pid` the process its messages go to."
  @callback give(socket(), pid()) :: :ok | {:error, reason()}

  @doc "Cap the frames it will read at `size` bytes; a larger one is an error."
  @callback cap(socket(), size :: pos_integer()) :: :ok | {:error, reason()}

  @doc "Where a listening socket is: its port, its path, its address."
  @callback port(listen :: socket()) :: {:ok, where()} | {:error, reason()}

  @doc """
  Bytes that only the two ends of this connection share, which the
  handshake's proof is tied to (TLS: exported keying material). Default: `<<>>`.
  """
  @callback binding(socket()) :: binary()

  @doc "The other end's certificate (DER), or nil. Default: nil."
  @callback identity(socket()) :: %{certificate: binary() | nil}

  @doc "What a message to the socket's owner is: a frame, a close, an error, or not its."
  @callback classify(socket(), message :: term()) ::
              {:data, binary()} | :closed | {:error, reason()} | :other

  @doc """
  Raise `ArgumentError` unless `opts` keep the link private. `where` is
  the `host:` dialled, or a listener's `ip:`.
  """
  @callback private!(where :: host() | nil, opts :: keyword(), role()) :: :ok

  @doc """
  The options of its own this link takes, besides Tether's: any other
  key `Tether.Client` or `Tether.Listener` doesn't know is refused as a mistake.
  Default: none.
  """
  @callback options() :: [atom()]

  @doc """
  From now on, carry bytes as they come rather than whole frames
  (`packet: :raw`): `send/2` writes what it is given, and a message
  delivered by `next/1` holds whatever bytes came. Bytes already read and
  not yet delivered are kept, and delivered as bytes. Called once, when
  the handshake is done. A link without it carries whole frames to the
  end, and a frame is then written in one piece.
  """
  @callback stream(socket()) :: :ok | {:error, reason()}

  @optional_callbacks unlisten: 1,
                      handshake: 3,
                      binding: 1,
                      identity: 1,
                      options: 0,
                      stream: 1

  @links %{tcp: TCP, tls: TLS, local: Local, memory: InMemory}

  # ---- the facade ----

  @doc """
  The module that carries `kind`. Raises `ArgumentError` for an atom that
  is neither a link's name nor a module that implements this behaviour.
  """
  @spec link!(kind()) :: module()
  def link!(kind) when is_map_key(@links, kind), do: Map.fetch!(@links, kind)

  def link!(kind) do
    if is_atom(kind) and Code.ensure_loaded?(kind) and __MODULE__ in behaviours(kind),
      do: kind,
      else:
        raise(
          ArgumentError,
          "transport must be :memory, :local, :tls or :tcp, got #{inspect(kind)}"
        )
  end

  defp behaviours(mod),
    do: mod.module_info(:attributes) |> Keyword.get_values(:behaviour) |> List.flatten()

  defp wrap({:ok, socket}, mod, kind),
    do: {:ok, %__MODULE__{mod: mod, kind: kind, socket: socket}}

  defp wrap({:error, reason}, _mod, _kind), do: {:error, redact(reason)}

  @doc """
  A reason a link gave, fit to log, to keep in `Tether.info/1` and to
  return from a start: `:ssl` says which of its options it refused with
  the value it was given (`{:options, {:key, ...}}`), and a value in
  `socket:` can be a key. The option is named; its value is not kept.
  """
  @spec redact(reason()) :: reason()
  def redact({:options, {option, _value}}) when is_atom(option), do: {:options, option}
  def redact({:options, _detail}), do: {:options, :redacted}
  def redact(reason), do: reason

  @doc """
  Dial: `address:` in this BEAM for `:memory`, `path:` on this machine for
  `:local`, else `host:port`. `opts` are passed to the socket.
  """
  @spec connect(kind(), host() | nil, :inet.port_number() | nil, keyword(), timeout()) ::
          {:ok, t()} | {:error, reason()}
  def connect(kind, host, port, opts, timeout) do
    mod = link!(kind)
    wrap(mod.connect(host, port, opts, timeout), mod, kind)
  end

  @doc """
  Listen: for `:local` at `path:`, in a folder only this user can open
  (a socket file left there by a listener that is gone is replaced; one
  that something still answers on is not); else on `port` (0 for any).
  """
  @spec listen(kind(), :inet.port_number(), keyword()) :: {:ok, t()} | {:error, reason()}
  def listen(kind, port, opts) do
    mod = link!(kind)
    wrap(mod.listen(port, opts), mod, kind)
  end

  @doc """
  Stop listening. For `:local`, the socket file goes too, if it is still
  this listener's: one that another listener has since put at the path
  stays, and so do other listeners' in the same process.
  """
  @spec unlisten(t()) :: :ok | {:error, reason()}
  def unlisten(%__MODULE__{mod: mod, socket: s} = t) do
    if exports?(mod, :unlisten, 1), do: mod.unlisten(s), else: close(t)
  end

  @doc """
  Accept the next connection. For TLS this does not do the TLS handshake;
  the process given the connection does that, with `handshake/3`.
  """
  @spec accept(t(), timeout()) :: {:ok, t()} | {:error, reason()}
  def accept(%__MODULE__{mod: mod, kind: kind, socket: listen}, timeout),
    do: wrap(mod.accept(listen, timeout), mod, kind)

  @doc false
  # Accept, then call `m.f(result, args...)` by name. A process that loops
  # through this waits in this module, not its own, so its own can be
  # loaded again while it waits (see Tether.Listener.Acceptor).
  @spec accept_then(t(), timeout(), {module(), atom(), list()}) :: term()
  def accept_then(listen, timeout, {m, f, args}),
    do: apply(m, f, [accept(listen, timeout) | args])

  @doc """
  Finish accepting a connection with the listener's options: for TLS,
  its handshake. Nothing for TCP.
  """
  @spec handshake(t(), keyword(), timeout()) :: {:ok, t()} | {:error, reason()}
  def handshake(%__MODULE__{mod: mod, kind: kind, socket: s} = t, opts, timeout) do
    if exports?(mod, :handshake, 3),
      do: wrap(mod.handshake(s, opts, timeout), mod, kind),
      else: {:ok, t}
  end

  @doc """
  Until the handshake is done, frames are capped at `bytes`
  (`max_hello_bytes:`), so someone who hasn't proven anything can't make
  this side hold much.
  """
  @spec handshaking(t(), pos_integer()) :: :ok | {:error, reason()}
  def handshaking(%__MODULE__{mod: mod, socket: s}, bytes), do: mod.cap(s, bytes)

  @doc """
  The handshake is done. A link that streams (`c:stream/1`) carries
  bytes from now on, and `{:stream, frames}` says so, with what finds
  frames of up to `bytes` (`max_frame_bytes:`) in them. Any other
  carries frames of up to `bytes`, and says `:frames`.
  """
  @spec handshaken(t(), pos_integer()) :: {:stream, term()} | :frames | {:error, reason()}
  def handshaken(%__MODULE__{mod: mod, socket: s}, bytes) do
    if exports?(mod, :stream, 1) do
      with :ok <- mod.stream(s), do: {:stream, Tether.Transport.Frames.new(bytes)}
    else
      with :ok <- mod.cap(s, bytes), do: :frames
    end
  end

  @doc """
  What ties a handshake to this connection: over TLS, keying material
  exported from the TLS session (RFC 5705), which a relay in the middle
  can't share; over TCP or a Unix socket, nothing.
  """
  @spec binding(t()) :: binary()
  def binding(%__MODULE__{mod: mod, socket: s}),
    do: if(exports?(mod, :binding, 1), do: mod.binding(s), else: <<>>)

  @doc """
  Who the other end of a connection is, as the link knows it. Over TLS,
  the certificate it presented (DER), or nil if it presented none (a
  client, unless the server asked for one); nil over every other link.
  """
  @spec identity(t()) :: identity()
  def identity(%__MODULE__{mod: mod, kind: kind, socket: s}) do
    %{certificate: certificate} =
      if exports?(mod, :identity, 1), do: mod.identity(s), else: %{certificate: nil}

    %{link: kind, certificate: certificate}
  end

  @doc "Whether a listening socket is still open."
  @spec open?(t()) :: boolean()
  def open?(t), do: match?({:ok, _}, port(t))

  @doc "Where a listener is: its port, or for `:local` its path."
  @spec port(t()) :: {:ok, where()} | {:error, reason()}
  def port(%__MODULE__{mod: mod, socket: s}), do: mod.port(s)

  @doc "Write one frame."
  @spec send(t(), iodata()) :: :ok | {:error, reason()}
  def send(%__MODULE__{mod: mod, socket: s}, data), do: mod.send(s, data)

  @doc "Read one frame."
  @spec recv(t(), timeout()) :: {:ok, binary()} | {:error, reason()}
  def recv(%__MODULE__{mod: mod, socket: s}, timeout), do: mod.recv(s, timeout)

  @doc "Close a connection or a listening socket."
  @spec close(t()) :: :ok | {:error, reason()}
  def close(%__MODULE__{mod: mod, socket: s}), do: mod.close(s)

  @doc false
  # What was written and has not left is not worth waiting for: the other
  # end has stopped answering. Closing a socket waits seconds for what its
  # driver still holds; after this it doesn't. A link that holds nothing
  # of its own has nothing to forget.
  @spec abandon(t()) :: :ok
  def abandon(%__MODULE__{kind: kind, socket: s}) when kind in [:tcp, :local] do
    _ = :inet.setopts(s, linger: {true, 0})
    :ok
  end

  def abandon(%__MODULE__{kind: :tls, socket: s}) do
    _ = :ssl.setopts(s, linger: {true, 0})
    # Closing also waits 5 s to be told the other end has closed; not so
    # once both ways are shut.
    _ = :ssl.shutdown(s, :read_write)
    :ok
  end

  def abandon(%__MODULE__{}), do: :ok

  @doc "Deliver the next frame as a message, once."
  @spec next(t()) :: :ok | {:error, reason()}
  def next(%__MODULE__{mod: mod, socket: s}), do: mod.next(s)

  @doc "Hand a connection to `pid`."
  @spec give(t(), pid()) :: :ok | {:error, reason()}
  def give(%__MODULE__{mod: mod, socket: s}, pid), do: mod.give(s, pid)

  @doc "What a frame, a close or an error on `transport` looks like as a message."
  @spec classify(t(), term()) :: {:data, binary()} | :closed | {:error, reason()} | :other
  def classify(%__MODULE__{mod: mod, socket: s}, message), do: mod.classify(s, message)

  @doc false
  # The address the other end of an accepted connection comes from, for a
  # listener's `max_peers_per_address:`: TCP's and TLS's; nil for a link
  # with none (`:memory`, `:local`, a link of your own), or for one that
  # closed before it could be read.
  @spec address(t()) :: :inet.ip_address() | nil
  def address(%__MODULE__{kind: :tcp, socket: s}), do: ip(:inet.peername(s))
  def address(%__MODULE__{kind: :tls, socket: s}), do: ip(:ssl.peername(s))
  def address(%__MODULE__{}), do: nil

  defp ip({:ok, {ip, _port}}) when is_tuple(ip), do: ip
  defp ip(_), do: nil

  @doc false
  # Where the other end of a connection is, `{ip, port}`, for TCP and
  # TLS; nil for a link with no address, or one that closed before it
  # could be read.
  @spec far(t()) :: {:inet.ip_address(), :inet.port_number()} | nil
  def far(%__MODULE__{kind: :tcp, socket: s}), do: ip_port(:inet.peername(s))
  def far(%__MODULE__{kind: :tls, socket: s}), do: ip_port(:ssl.peername(s))
  def far(%__MODULE__{}), do: nil

  defp ip_port({:ok, {ip, port}}) when is_tuple(ip) and is_integer(port), do: {ip, port}
  defp ip_port(_), do: nil

  @doc false
  # A TLS connection's session: its protocol version and its cipher suite
  # by its standard name. nil for any other link, or one that closed
  # before it could be read.
  @spec session(t()) :: %{version: atom(), cipher: String.t()} | nil
  def session(%__MODULE__{kind: :tls, socket: s}) do
    case :ssl.connection_information(s, [:protocol, :selected_cipher_suite]) do
      {:ok, [_ | _] = info} ->
        with {:ok, version} <- Keyword.fetch(info, :protocol),
             {:ok, suite} <- Keyword.fetch(info, :selected_cipher_suite) do
          %{version: version, cipher: List.to_string(:ssl.suite_to_str(suite))}
        else
          :error -> nil
        end

      _ ->
        nil
    end
  end

  def session(%__MODULE__{}), do: nil

  defp exports?(mod, fun, arity),
    do: Code.ensure_loaded?(mod) and function_exported?(mod, fun, arity)

  @doc """
  Whether plain TCP between these addresses would cross a network: it
  doesn't when `host` (or a listener's `ip`) is loopback. Names other
  than "localhost" count as crossing one, since a name can point anywhere.
  """
  @spec loopback?(host() | nil) :: boolean()
  def loopback?(nil), do: false
  def loopback?("localhost"), do: true
  def loopback?(~c"localhost"), do: true
  def loopback?({127, _, _, _}), do: true
  def loopback?({0, 0, 0, 0, 0, 0, 0, 1}), do: true
  def loopback?(address) when is_tuple(address), do: false

  def loopback?(host) when is_binary(host) or is_list(host) do
    case :inet.parse_address(to_charlist(host)) do
      {:ok, address} -> loopback?(address)
      {:error, _} -> false
    end
  end

  @doc """
  Raise unless `opts` keep the link private: `:local` and `:tls` do;
  `:tcp` does on loopback, and elsewhere only with
  `network_encrypts: true`; a module of your own says itself.
  `where` is the `host:` dialled, or a listener's `ip:` (nil, for TCP,
  binds loopback).
  """
  @spec private!(kind(), host() | nil, keyword(), role()) :: :ok
  def private!(kind, where, opts, role) do
    link = link!(kind)

    # Only TLS shows and checks certificates. Taken and ignored anywhere
    # else, an identity would look like protection that isn't there.
    if Keyword.has_key?(opts, :identity) and link != Tether.Transport.TLS,
      do: raise(ArgumentError, "identity: needs transport: :tls, which is the default")

    link.private!(where, opts, role)
  end
end
