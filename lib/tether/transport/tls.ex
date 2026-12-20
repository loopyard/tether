defmodule Tether.Transport.TLS do
  @moduledoc """
  `transport: :tls`: TLS between machines, always, LAN included.

  TLS encrypts. Who the server is comes from the `secret:`, from
  `identity:`, or from a certificate you check in `socket:` (then
  against the name dialled, not the address). It is TLS 1.3 only: what
  ties a handshake to its TLS session (`binding/1`) is keying material
  exported from it (RFC 5705), and under TLS 1.2 without the extended
  master secret, which OTP doesn't do, two sessions can be made to share
  that. A `socket:` that offers any other version is refused, and so is
  a session that comes up as anything else (`:not_tls13`).

  ## With no certificates

  Certificates are optional. A listener given none makes its own when it
  starts (a key and a self-signed certificate, kept in memory, new each
  start), and a client given nothing to check a certificate against
  doesn't check it. What proves each end is then `secret:`, which both
  must have: each side's proof covers keying material exported from this
  TLS session, so someone in the middle, who has a different session
  with each side, can pass neither proof along.

  Each end must have a way to know the other, or it is refused at start:
  that would be encryption to whoever is at the other end. A secret does,
  and so does `identity:`. Without either, a client must check the
  server's certificate against an authority (`socket: [cacertfile:]`,
  and no `verify: :verify_none` or `verify_fun:`), and a listener must
  check its clients' (`socket: [verify: :verify_peer,
  fail_if_no_peer_cert: true, cacertfile:]`): its own certificate says
  nothing about who connects. A listener that serves anyone who connects,
  or a client that talks to whoever answers, says so with `anyone: true`.

  Give a listener `socket: [certfile:, keyfile:]` and a client
  `socket: [cacertfile:]` and the certificate is checked as well, in the
  usual way; ask the client for one too (`verify: :verify_peer,
  fail_if_no_peer_cert: true`) and `authenticate:` is given it.

  ## With a certificate for each machine

  `identity:` takes what `Tether.Authority.issue/4` gives: this
  machine's certificate and key, and the root that signed them. Each end
  then shows its certificate, and takes the other's only if the same
  root signed it and it was issued for the other role. No secret is
  needed, and `authenticate:` is given the name in the certificate.
  `identity:` sets everything about certificates, so `socket:` may not.

  A client with `identity:` names the server it means: `server: "hq"`
  takes only a server certificate issued to `"hq"`, and refuses any
  other as `:wrong_server`. `server: :any` takes every server the root
  issued one to, and has to be said.

  A listener shows the certificate its `identity:` gives for each
  connection: given as a function, it is called as each TLS handshake
  starts, so a renewed certificate is shown from the next connection on.

  Accepting a connection does not wait for its TLS handshake: `accept/2`
  takes the connection, and `handshake/3` finishes it, in the process
  that will own it. One client that connects and says nothing holds up
  only itself. A listener with no `ip:` binds every address.
  """

  @behaviour Tether.Transport

  alias Tether.Authority
  alias Tether.Transport
  alias Tether.Transport.{Options, TCP}

  @tls13 [versions: [:"tlsv1.3"]]

  # The wire's name, from when the library was called Hermetic; changing it is a wire change.
  @exporter_label "EXPERIMENTAL-hermetic"

  # The wire's name, from when the library was called Hermetic; changing it is a wire change.
  # (The name in the certificate a listener with no identity makes for itself.)
  @generated_name "hermetic"

  # Options that give a client something to check a certificate against
  # (or say not to), and ones that give a listener a certificate to show.
  @checks [:cacertfile, :cacerts, :verify, :verify_fun]
  @shows [:certfile, :cert, :certs_keys, :sni_fun, :sni_hosts]
  # And the rest of what decides whose certificate is taken, which
  # `identity:` sets and `socket:` then may not.
  @theirs [
    :fail_if_no_peer_cert,
    :server_name_indication,
    :partial_chain,
    :depth,
    :key,
    :keyfile,
    :password,
    :crl_check,
    :crl_cache,
    :customize_hostname_check
  ]

  @impl true
  @spec connect(Transport.host(), :inet.port_number(), keyword(), timeout()) ::
          {:ok, :ssl.sslsocket()} | {:error, Transport.reason()}
  def connect(host, port, opts, timeout) do
    # A server certificate refused for its name is said as that
    # (:wrong_server), not as TLS's alert. The check runs in the TLS
    # connection's process, and tells this one before TLS answers it.
    told = {self(), make_ref()}

    case TCP.dial(:ssl, host, port, @tls13 ++ proving(host, opts, told), opts, timeout) do
      {:ok, socket} -> tls13(socket)
      {:error, reason} -> {:error, refused(told, reason)}
    end
  end

  defp refused({_pid, ref}, reason) do
    receive do
      {^ref, why} -> why
    after
      0 -> reason
    end
  end

  defp proving(host, opts, told) do
    case Keyword.get(opts, :identity) do
      nil ->
        name(host, opts) ++ unchecked(opts)

      identity ->
        [server_name_indication: :disable] ++
          issued(identity, {:server, server(opts), told})
    end
  end

  # The server a client with an identity means. Missing, private!/3 has
  # refused to start; a link used alone without it takes no server.
  defp server(opts), do: Keyword.get(opts, :server) || :none

  # This machine's certificate, and what the other end's must be: signed
  # by the same root, issued for `role`, and, where a name is pinned,
  # issued to that name. `told` hears why one was refused, if anyone does.
  defp issued(
         %{certificate: certificate, key: key, authority: root},
         {_role, _name, _told} = want
       ) do
    [
      certs_keys: [%{cert: certificate, key: {:ECPrivateKey, key}}],
      cacerts: List.wrap(root),
      verify: :verify_peer,
      verify_fun: {&__MODULE__.issued_for/3, want}
    ]
  end

  @doc false
  def issued_for(_certificate, {:bad_cert, reason}, _want), do: {:fail, reason}
  def issued_for(_certificate, {:extension, _}, want), do: {:unknown, want}
  def issued_for(_certificate, :valid, want), do: {:valid, want}

  def issued_for(certificate, :valid_peer, {role, name, told} = want) do
    cond do
      not Authority.for?(certificate, role) -> refuse(told, :wrong_role)
      name != :any and Authority.name(certificate) !== name -> refuse(told, :wrong_server)
      true -> {:valid, want}
    end
  end

  defp refuse(nil, why), do: {:fail, why}

  defp refuse({pid, ref}, why) do
    Kernel.send(pid, {ref, why})
    {:fail, why}
  end

  # TLS checks the certificate against the name dialled, not the address.
  defp name(host, opts) when is_binary(host) do
    cond do
      Keyword.has_key?(Options.socket(opts), :server_name_indication) -> []
      match?({:ok, _}, :inet.parse_address(to_charlist(host))) -> []
      true -> [server_name_indication: String.to_charlist(host)]
    end
  end

  defp name(_host, _opts), do: []

  defp tls13(socket) do
    case :ssl.connection_information(socket, [:protocol]) do
      {:ok, [protocol: :"tlsv1.3"]} ->
        {:ok, socket}

      _ ->
        :ssl.close(socket)
        {:error, :not_tls13}
    end
  end

  @impl true
  @spec listen(:inet.port_number(), keyword()) ::
          {:ok, :ssl.sslsocket()} | {:error, Transport.reason()}
  def listen(port, opts), do: TCP.bind(:ssl, port, [], @tls13 ++ own(opts), opts)

  defp given?(opts, keys), do: Enum.any?(keys, &Keyword.has_key?(Options.socket(opts), &1))

  # Nothing to check the server's certificate against: don't, and let the
  # secret prove the session (private!/3 has seen there is one).
  defp unchecked(opts), do: if(given?(opts, @checks), do: [], else: [verify: :verify_none])

  # No certificate given: one of the listener's own, which nobody checks.
  # TLS 1.3 has no way to go without one, and it carries no trust here,
  # so it names nothing and never runs out.
  defp own(opts) do
    cond do
      identity = Keyword.get(opts, :identity) ->
        shows(identity)

      given?(opts, @shows) ->
        []

      true ->
        generated()
    end
  end

  defp shows(identity),
    do: [fail_if_no_peer_cert: true] ++ issued(identity, {:client, :any, nil})

  defp generated do
    %{certificate: certificate, key: key} = Authority.new(@generated_name)
    [certs_keys: [%{cert: certificate, key: {:ECPrivateKey, key}}]]
  end

  @impl true
  @spec accept(:ssl.sslsocket(), timeout()) ::
          {:ok, :ssl.sslsocket()} | {:error, Transport.reason()}
  def accept(listen, timeout), do: :ssl.transport_accept(listen, timeout)

  # The identity this connection's peer was given is the one shown: the
  # listener's `identity:`, called again for it when it is a function.
  @impl true
  @spec handshake(:ssl.sslsocket(), keyword(), timeout()) ::
          {:ok, :ssl.sslsocket()} | {:error, Transport.reason()}
  def handshake(socket, opts, timeout) do
    showing =
      case Keyword.get(opts, :identity) do
        nil -> []
        identity -> shows(identity)
      end

    with {:ok, socket} <- :ssl.handshake(socket, showing, timeout), do: tls13(socket)
  end

  @impl true
  @spec send(:ssl.sslsocket(), iodata()) :: :ok | {:error, Transport.reason()}
  def send(socket, data), do: :ssl.send(socket, data)

  @impl true
  @spec recv(:ssl.sslsocket(), timeout()) :: {:ok, binary()} | {:error, Transport.reason()}
  def recv(socket, timeout), do: :ssl.recv(socket, 0, timeout)

  @impl true
  @spec close(:ssl.sslsocket()) :: :ok | {:error, Transport.reason()}
  def close(socket), do: :ssl.close(socket)

  @impl true
  @spec next(:ssl.sslsocket()) :: :ok | {:error, Transport.reason()}
  def next(socket), do: :ssl.setopts(socket, active: :once)

  @impl true
  @spec give(:ssl.sslsocket(), pid()) :: :ok | {:error, Transport.reason()}
  def give(socket, pid), do: :ssl.controlling_process(socket, pid)

  @impl true
  @spec cap(:ssl.sslsocket(), pos_integer()) :: :ok | {:error, Transport.reason()}
  def cap(socket, size), do: :ssl.setopts(socket, packet_size: size)

  @impl true
  @spec stream(:ssl.sslsocket()) :: :ok | {:error, Transport.reason()}
  def stream(socket), do: :ssl.setopts(socket, packet: :raw)

  @impl true
  @spec port(:ssl.sslsocket()) :: {:ok, :inet.port_number()} | {:error, Transport.reason()}
  def port(listen), do: with({:ok, {_, port}} <- :ssl.sockname(listen), do: {:ok, port})

  @impl true
  @spec binding(:ssl.sslsocket()) :: binary()
  def binding(socket) do
    # RFC 5705 keeps "EXPORTER" labels for ones registered with IANA; an
    # unregistered label starts "EXPERIMENTAL".
    {:ok, [material]} =
      :ssl.export_key_materials(socket, [@exporter_label], [:no_context], [32])

    material
  end

  @impl true
  @spec identity(:ssl.sslsocket()) :: %{certificate: binary() | nil}
  def identity(socket) do
    case :ssl.peercert(socket) do
      {:ok, der} -> %{certificate: der}
      {:error, _} -> %{certificate: nil}
    end
  end

  @impl true
  @spec classify(:ssl.sslsocket(), term()) ::
          {:data, binary()} | :closed | {:error, Transport.reason()} | :other
  def classify(socket, {:ssl, socket, data}), do: {:data, data}
  def classify(socket, {:ssl_closed, socket}), do: :closed
  def classify(socket, {:ssl_error, socket, reason}), do: {:error, reason}
  def classify(_socket, _message), do: :other

  # Each end must have a way to know the other: a secret, an identity, or
  # a certificate of the other's that TLS checks against an authority.
  # A listener's own certificate says nothing about its clients, and a
  # client that checks no certificate (`verify: :verify_none`, or a
  # `verify_fun` of its own, which can take anything) knows nothing of
  # the server. Either would be encryption to whoever is at the other end,
  # so it takes `anyone: true` to say that is what is meant.
  @impl true
  @spec private!(Transport.host() | nil, keyword(), Tether.Transport.role()) :: :ok
  def private!(_where, opts, role) do
    Options.bind_with_ip!(opts, role)

    identity = Keyword.get(opts, :identity)
    if identity, do: identity!(identity, opts, role)

    if Keyword.has_key?(opts, :server) and identity == nil,
      do:
        raise(
          ArgumentError,
          "server: names the server in the certificate identity: checks; without " <>
            "identity:, the name dialled is what TLS checks the certificate against"
        )

    # Every versions: given, since :ssl takes the last and Keyword.get the first.
    asked = Keyword.get_values(Options.socket(opts), :versions)

    if Enum.any?(asked, &(&1 != [:"tlsv1.3"])),
      do: raise(ArgumentError, "Tether speaks TLS 1.3 only; socket: asks for #{inspect(asked)}")

    unless identity != nil or Options.secret?(Keyword.get(opts, :secret)) or
             Keyword.get(opts, :anyone) == true or checks?(Options.socket(opts), role),
           do:
             raise(
               ArgumentError,
               "transport: :tls needs a way to know the other end: secret:, identity:, or " <>
                 if(role == :server,
                   do:
                     "client certificates checked against your authority (socket: " <>
                       "[verify: :verify_peer, fail_if_no_peer_cert: true, cacertfile: ...]). " <>
                       "A certificate of its own says nothing about who connects. If this " <>
                       "listener serves anyone who connects, say anyone: true",
                   else:
                     "the server's certificate checked against an authority (socket: " <>
                       "[cacertfile: ...], with no verify: :verify_none or verify_fun:). If " <>
                       "this client talks to whoever answers, say anyone: true"
                 )
             )

    :ok
  end

  # Whether TLS itself checks the other end's certificate against an
  # authority given: a listener asks every client for one, and a client
  # checks the server's against the name dialed. Neither has a
  # verify_fun of its own, which could take anything.
  defp checks?(socket, :server) do
    Keyword.get(socket, :verify) == :verify_peer and
      Keyword.get(socket, :fail_if_no_peer_cert) == true and authority?(socket) and
      not Keyword.has_key?(socket, :verify_fun)
  end

  defp checks?(socket, :client) do
    authority?(socket) and Keyword.get(socket, :verify, :verify_peer) == :verify_peer and
      not Keyword.has_key?(socket, :verify_fun) and
      not Keyword.has_key?(socket, :customize_hostname_check) and
      Keyword.get(socket, :server_name_indication) != :disable
  end

  defp authority?(socket),
    do: Keyword.has_key?(socket, :cacertfile) or Keyword.has_key?(socket, :cacerts)

  defp identity!(%{certificate: certificate, key: key, authority: root}, opts, role)
       when is_binary(certificate) and is_binary(key) and (is_binary(root) or is_list(root)) do
    unless Authority.for?(certificate, role),
      do:
        raise(
          ArgumentError,
          "identity: was not issued for a #{role}; issue one with " <>
            "Tether.Authority.issue(authority, name, #{inspect(role)})"
        )

    if given?(opts, @shows ++ @checks ++ @theirs),
      do: raise(ArgumentError, "identity: sets the certificates; socket: may not as well")

    if role == :client and Keyword.get(opts, :server) == nil,
      do:
        raise(
          ArgumentError,
          "identity: needs server:, the name in the certificate of the server this client " <>
            "means, such as server: \"hq\" (or server: :any to take any server the root " <>
            "issued a certificate to)"
        )

    :ok
  end

  defp identity!(_identity, _opts, _role),
    do: raise(ArgumentError, "identity: takes what Tether.Authority.issue/4 gives")
end
