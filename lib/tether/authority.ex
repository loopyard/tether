defmodule Tether.Authority do
  @moduledoc """
  A certificate for each machine, signed by one root you make.

  **Experimental.** This is a small certificate authority of Tether's
  own, and nobody who reviews certificate code for a living has read it. It
  issues from one root only: no intermediates, no revocation lists, no
  OCSP, and none are planned. Where you already run a PKI, give the TLS
  link its certificates (`transport: :tls`) instead.

  A shared `secret:` proves that the other end holds the secret, and
  everyone who holds it looks the same. With an authority each machine
  has a key of its own and a certificate that names it, so `authenticate:`
  is told who is there, by a name the machine cannot choose.

      # Once, where the root's key will live (the server, usually).
      authority = Tether.Authority.new("coffee")

      # One for the server, one for each machine that dials it.
      hq = Tether.Authority.issue(authority, "hq", :server)
      shop = Tether.Authority.issue(authority, "main-street")

      {Tether.Listener, identity: hq, authenticate: fn _hello, %{name: name} -> {:ok, name} end, ...}
      {Tether.Client, identity: shop, server: "hq", ...}

  What is issued is plain data. `to_pem/1` and `from_pem/1` turn it into
  text to store or hand to a machine, and back. An identity holds the
  machine's private key: move it as you would a password.

  ## What is checked

  Each end shows its certificate, and the other accepts it only if this
  root signed it and it was issued for that role: a certificate issued to
  a client is refused as a server's, so one machine cannot stand in for
  the server to another. A client also names the server it means
  (`server: "hq"`), and refuses a server certificate issued to any other
  name (`:wrong_server`), so one server's leaked key does not open every
  client to whoever holds it. The address dialled is not compared with
  anything.

  ## Expiry and taking one back

  A server's certificate lasts 30 days unless you say otherwise
  (`days:`), and is renewed before then (below). Clients cannot refuse a
  server certificate by fingerprint, so a short life is what takes a
  leaked server key back. A root's and a client's do not expire unless
  you ask (`days:`): the server decides about each client on every
  connection, and a fleet that stops at midnight on a date nobody
  remembers is the usual way expiry goes wrong. `days: :never` says no
  expiry for any of them.

  To take a machine back, refuse its name in `authenticate:`, and stop
  its connection if it has one. To take back one certificate and not the
  machine's others (a key that leaked, after it was renewed), refuse its
  `fingerprint`. To take them all back, make a new authority.

  ## Changing certificates with nothing stopping

  One machine's: issue it a new one and start it with that. The old one
  works until you refuse it.

  The server's: issue a new one before the old one's `expires/1`, and
  keep it where the listener's `identity:` function reads it. A listener
  given `identity:` as a function calls it for every connection's TLS
  handshake, so the next connection shows the new certificate and the
  ones already up carry on.

  Without moving a private key: the machine makes a key (`key/0`) and
  sends the public half over the connection it already has, as a call to
  your handler. The server answers with `certify/5` for the name that
  connection was authenticated as, and the machine puts the two together
  with `identity/3`.

  The root's: make the new root, and give every machine both
  (`trust/2`) before anything is issued from the new one. An end that
  trusts both takes certificates from either, so machines move over one
  at a time and the old root is dropped when none are left on it.

  The root's key signs every identity. Whoever has it can be anyone.
  """

  require Record

  @hrl "public_key/include/public_key.hrl"

  for {name, record} <- [
        tbs: :OTPTBSCertificate,
        validity: :Validity,
        spki: :OTPSubjectPublicKeyInfo,
        pk_algo: :PublicKeyAlgorithm,
        sig_algo: :SignatureAlgorithm,
        extension: :Extension,
        basic: :BasicConstraints,
        attr: :AttributeTypeAndValue,
        ec: :ECPrivateKey,
        otp_cert: :OTPCertificate,
        aki: :AuthorityKeyIdentifier
      ] do
    Record.defrecordp(name, record, Record.extract(record, from_lib: @hrl))
  end

  @curve {:namedCurve, :secp256r1}
  @curve_id {:namedCurve, {1, 2, 840, 10_045, 3, 1, 7}}
  @ecdsa_sha256 {1, 2, 840, 10_045, 4, 3, 2}
  @ec_public_key {1, 2, 840, 10_045, 2, 1}
  @common_name {2, 5, 4, 3}
  @basic_constraints {2, 5, 29, 19}
  @key_usage {2, 5, 29, 15}
  @ext_key_usage {2, 5, 29, 37}
  @subject_key_id {2, 5, 29, 14}
  @authority_key_id {2, 5, 29, 35}
  @server_auth {1, 3, 6, 1, 5, 5, 7, 3, 1}
  @client_auth {1, 3, 6, 1, 5, 5, 7, 3, 2}
  @forever ~c"99991231235959Z"
  @server_days 30

  @typedoc "A root: its certificate, and the key that signs. Both DER."
  @type t :: %{certificate: binary(), key: binary()}

  @typedoc """
  One machine's: its certificate and key, and the certificate of the
  root it trusts (or of each, while a root is being changed).
  """
  @type identity :: %{certificate: binary(), key: binary(), authority: binary() | [binary()]}

  @type role :: :server | :client

  @doc "A new root, named `name`. It does not expire unless `days:` says when."
  @spec new(String.t(), keyword()) :: t()
  def new(name, opts \\ []) when is_binary(name) do
    key = :public_key.generate_key(@curve)
    point = public(key)

    certificate =
      sign(name, point, name, key, days(opts, :never), [
        extension(extnID: @basic_constraints, critical: true, extnValue: basic(cA: true)),
        extension(extnID: @key_usage, critical: true, extnValue: [:keyCertSign]),
        extension(extnID: @subject_key_id, critical: false, extnValue: key_id(point))
      ])

    %{certificate: certificate, key: der(key)}
  end

  @doc """
  A certificate and key for the machine named `name`, signed by
  `authority`, to be shown as a `:client` (the default) or a `:server`.

  A server's lasts #{@server_days} days; a client's does not expire.
  `days:` says how many days instead, or `:never`.
  """
  @spec issue(t(), String.t(), role(), keyword()) :: identity()
  def issue(%{certificate: root} = authority, name, role \\ :client, opts \\ [])
      when is_binary(name) and role in [:server, :client] do
    %{key: key, public: public} = key()
    identity(certify(authority, name, public, role, opts), key, root)
  end

  @doc "A new key for a machine: `key`, which stays on it, and `public`, which may travel."
  @spec key() :: %{key: binary(), public: binary()}
  def key do
    ec(publicKey: public) = key = :public_key.generate_key(@curve)
    %{key: der(key), public: public}
  end

  @doc """
  A certificate for the machine named `name`, whose key's public half
  is `public` (from `key/0`), signed by `authority`. The name is yours
  to decide: when the public half came over a connection, use the name
  that connection was authenticated as, never one it asks for. `days:`
  as for `issue/4`.
  """
  @spec certify(t(), String.t(), binary(), role(), keyword()) :: binary()
  def certify(authority, name, public, role \\ :client, opts \\ [])

  def certify(
        %{certificate: root, key: root_key},
        name,
        <<4, _::binary-size(64)>> = public,
        role,
        opts
      )
      when is_binary(name) and role in [:server, :client] do
    on_curve!(public)
    default = if role == :server, do: @server_days, else: :never
    root_key = :public_key.der_decode(:ECPrivateKey, root_key)

    sign(name, public, name(root), root_key, days(opts, default), [
      extension(extnID: @basic_constraints, critical: true, extnValue: basic(cA: false)),
      extension(extnID: @key_usage, critical: true, extnValue: [:digitalSignature]),
      extension(extnID: @ext_key_usage, critical: false, extnValue: [usage(role)]),
      extension(extnID: @subject_key_id, critical: false, extnValue: key_id(public)),
      extension(
        extnID: @authority_key_id,
        critical: false,
        extnValue: aki(keyIdentifier: key_id(public(root_key)))
      )
    ])
  end

  @doc "An identity from its parts: a certificate, the key it was made for, and the root."
  @spec identity(binary(), binary(), binary() | [binary()]) :: identity()
  def identity(certificate, key, authority)
      when is_binary(certificate) and is_binary(key),
      do: %{certificate: certificate, key: key, authority: authority}

  @doc "`identity`, trusting `root` (a root's certificate) as well as the root it has."
  @spec trust(identity(), binary()) :: identity()
  def trust(%{authority: authority} = identity, root) when is_binary(root),
    do: %{identity | authority: Enum.uniq(List.wrap(authority) ++ [root])}

  @doc "The name a certificate was issued to, or nil if it has none."
  @spec name(binary() | tuple()) :: String.t() | nil
  def name(certificate) when is_binary(certificate),
    do: name(:public_key.pkix_decode_cert(certificate, :otp))

  def name(otp_cert(tbsCertificate: tbs(subject: {:rdnSequence, sets}))) do
    Enum.find_value(List.flatten(sets), fn
      attr(type: @common_name, value: {_, value}) ->
        to_string(value)

      attr(type: @common_name, value: value) when is_list(value) or is_binary(value) ->
        to_string(value)

      _ ->
        nil
    end)
  end

  @doc """
  When a certificate stops being taken, or `:never`. Renew a server's
  well before then.
  """
  @spec expires(binary()) :: DateTime.t() | :never
  def expires(certificate) when is_binary(certificate) do
    otp_cert(tbsCertificate: tbs(validity: validity(notAfter: until))) =
      :public_key.pkix_decode_cert(certificate, :otp)

    case until do
      {:generalTime, @forever} -> :never
      {_, time} -> time |> to_string() |> parse_time()
    end
  end

  defp parse_time(<<yy::binary-size(2), rest::binary-size(11)>>) do
    # RFC 5280: a two-digit year of 50 or more is 19xx.
    century = if String.to_integer(yy) >= 50, do: "19", else: "20"
    parse_time(century <> yy <> rest)
  end

  defp parse_time(
         <<y::binary-size(4), mo::binary-size(2), d::binary-size(2), h::binary-size(2),
           mi::binary-size(2), s::binary-size(2), "Z">>
       ) do
    {:ok, at, 0} = DateTime.from_iso8601("#{y}-#{mo}-#{d}T#{h}:#{mi}:#{s}Z")
    at
  end

  @doc "What tells this certificate from every other: the SHA-256 of it, in hex."
  @spec fingerprint(binary()) :: String.t()
  def fingerprint(certificate) when is_binary(certificate),
    do: :crypto.hash(:sha256, certificate) |> Base.encode16(case: :lower)

  @doc "Whether `certificate` was issued for `role`."
  @spec for?(binary() | tuple(), role()) :: boolean()
  def for?(certificate, role) when is_binary(certificate),
    do: for?(:public_key.pkix_decode_cert(certificate, :otp), role)

  def for?(otp_cert(tbsCertificate: tbs(extensions: extensions)), role)
      when is_list(extensions) do
    Enum.any?(extensions, fn
      extension(extnID: @ext_key_usage, extnValue: usages) -> usages == [usage(role)]
      _ -> false
    end)
  end

  def for?(_certificate, _role), do: false

  @doc "An authority or an identity as PEM text, private key included."
  @spec to_pem(t() | identity()) :: binary()
  def to_pem(%{certificate: certificate, key: key} = given) do
    roots = for root <- List.wrap(given[:authority]), do: {:Certificate, root, :not_encrypted}

    :public_key.pem_encode(
      [{:Certificate, certificate, :not_encrypted}, {:ECPrivateKey, key, :not_encrypted}] ++ roots
    )
  end

  @doc "What `to_pem/1` wrote."
  @spec from_pem(binary()) :: {:ok, t() | identity()} | {:error, :not_ours}
  def from_pem(pem) when is_binary(pem) do
    case :public_key.pem_decode(pem) do
      [{:Certificate, certificate, :not_encrypted}, {:ECPrivateKey, key, :not_encrypted}] ->
        {:ok, %{certificate: certificate, key: key}}

      [
        {:Certificate, certificate, :not_encrypted},
        {:ECPrivateKey, key, :not_encrypted},
        {:Certificate, root, :not_encrypted}
      ] ->
        {:ok, %{certificate: certificate, key: key, authority: root}}

      [
        {:Certificate, certificate, :not_encrypted},
        {:ECPrivateKey, key, :not_encrypted}
        | [_, _ | _] = roots
      ] ->
        if Enum.all?(roots, &match?({:Certificate, _, :not_encrypted}, &1)),
          do:
            {:ok, %{certificate: certificate, key: key, authority: Enum.map(roots, &elem(&1, 1))}},
          else: {:error, :not_ours}

      _ ->
        {:error, :not_ours}
    end
  end

  # A public half that is no point on the curve gets no certificate:
  # agreeing a key with it raises.
  defp on_curve!(public) do
    {_public, private} = :crypto.generate_key(:ecdh, :secp256r1)
    :crypto.compute_key(:ecdh, public, private, :secp256r1)
    :ok
  rescue
    _ -> raise ArgumentError, "public: is not a key from Tether.Authority.key/0"
  end

  defp usage(:server), do: @server_auth
  defp usage(:client), do: @client_auth

  defp der(key), do: :public_key.der_encode(:ECPrivateKey, key)

  defp public(ec(publicKey: point)), do: point

  # RFC 5280 4.2.1.2, method 1: the SHA-1 of the public key's bits.
  defp key_id(point), do: :crypto.hash(:sha, point)

  defp days(opts, default) do
    case Keyword.get(opts, :days, default) do
      :never ->
        nil

      days when is_integer(days) and days > 0 ->
        days

      other ->
        raise ArgumentError, "days: must be a positive integer or :never, got #{inspect(other)}"
    end
  end

  defp sign(subject, point, issuer, issuer_key, days, extensions) do
    :public_key.pkix_sign(
      tbs(
        version: :v3,
        serialNumber: :binary.decode_unsigned(:crypto.strong_rand_bytes(16)),
        signature: sig_algo(algorithm: @ecdsa_sha256, parameters: :asn1_NOVALUE),
        issuer: named(issuer),
        validity: validity(notBefore: time(-1), notAfter: until(days)),
        subject: named(subject),
        subjectPublicKeyInfo:
          spki(
            algorithm: pk_algo(algorithm: @ec_public_key, parameters: @curve_id),
            subjectPublicKey: {:ECPoint, point}
          ),
        extensions: extensions
      ),
      issuer_key
    )
  end

  defp named(name), do: {:rdnSequence, [[attr(type: @common_name, value: {:utf8String, name})]]}

  defp until(nil), do: {:generalTime, @forever}
  defp until(days) when is_integer(days) and days > 0, do: time(days)

  # A day back for a start, so a clock a little behind still takes it.
  defp time(days) do
    DateTime.utc_now()
    |> DateTime.add(days * 86_400, :second)
    |> then(fn at ->
      # RFC 5280: dates through 2049 are written with a two-digit year.
      if at.year < 2050,
        do: {:utcTime, at |> Calendar.strftime("%y%m%d%H%M%SZ") |> String.to_charlist()},
        else: {:generalTime, at |> Calendar.strftime("%Y%m%d%H%M%SZ") |> String.to_charlist()}
    end)
  end
end
