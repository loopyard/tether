defmodule Tether.Callback do
  @moduledoc false
  # Your function, run in a process of its own with a time limit: an
  # `authenticate:` that is slow, raises or exits fails the handshake it
  # was part of, and is stopped, instead of holding the connection.

  require Logger

  # Whoever connects decides how often an `authenticate:` fails, so at
  # most one line every ten seconds across the node, saying how many went
  # unsaid. A line says what kind of failure and where, never the
  # arguments: they are the other end's hello.
  @quiet_ms 10_000

  @doc false
  # Made once, as the application starts: when the last line was logged,
  # and how many have gone unsaid since.
  @spec setup() :: :ok
  def setup, do: :persistent_term.put(__MODULE__, :atomics.new(2, signed: true))

  @doc "The time limit `opts` gives `authenticate:` (`authenticate_timeout:`)."
  @spec timeout(Tether.Options.t() | keyword()) :: pos_integer()
  def timeout(opts), do: Tether.Options.get(opts, :authenticate_timeout)

  @doc """
  `fun.(arg)`: `{:ok, result}`, or `{:error, :timeout}` past `timeout`
  (the process running it killed), or `{:error, :raised}` when it raised,
  threw or exited. Failures are logged sparingly, naming the function
  `what` and never its argument.
  """
  @spec run((term() -> term()), term(), timeout(), String.t()) ::
          {:ok, term()} | {:error, :timeout | :raised}
  def run(fun, arg, timeout, what) do
    me = self()
    tag = make_ref()
    {pid, mref} = spawn_monitor(fn -> send(me, {tag, checked(fun, arg, what)}) end)

    receive do
      {^tag, result} ->
        Process.demonitor(mref, [:flush])
        result

      {:DOWN, ^mref, :process, ^pid, reason} ->
        sparingly(:error, "#{what} exited (#{kind_of(reason)})")
        {:error, :raised}
    after
      timeout ->
        Process.exit(pid, :kill)
        Process.demonitor(mref, [:flush])

        # It may have answered as it was killed.
        receive do
          {^tag, _} -> :ok
        after
          0 -> :ok
        end

        sparingly(:warning, "#{what} took longer than #{timeout} ms, and was stopped")
        {:error, :timeout}
    end
  end

  @doc """
  `fun` as a function of the hello alone: one that also takes who the
  link says the other end is (`Tether.Transport.identity/1`) is given
  it, and with it `name:`, the name in the other end's certificate, and
  `fingerprint:`, which tells one certificate from another of the same
  name. Both are there only over TLS when this side has an `identity:`,
  since only then was the certificate checked against a root; otherwise
  they are nil.
  """
  @spec identified(
          (term() -> term()) | (term(), map() -> term()),
          Tether.Transport.t(),
          Tether.Options.t() | keyword()
        ) :: (term() -> term())
  def identified(fun, transport, opts) when is_function(fun, 2) do
    identity = Tether.Transport.identity(transport)

    # Only over TLS with an identity of our own was the certificate checked
    # against a root: anything else, and its name is only what it says.
    checked? =
      identity.link == :tls and Tether.Options.get(opts, :identity) != nil and
        identity.certificate != nil

    identity =
      Map.merge(identity, %{
        name: if(checked?, do: Tether.Authority.name(identity.certificate)),
        fingerprint: if(checked?, do: Tether.Authority.fingerprint(identity.certificate))
      })

    fn hello -> fun.(hello, identity) end
  end

  def identified(fun, _transport, _opts), do: fun

  # The failure is said by the process that waits, which outlives this one.
  defp checked(fun, arg, what) do
    {:ok, fun.(arg)}
  rescue
    error ->
      sparingly(:error, "#{what} raised #{inspect(error.__struct__)}#{where(__STACKTRACE__)}")
      {:error, :raised}
  catch
    kind, _reason ->
      sparingly(:error, "#{what} failed (#{kind})")
      {:error, :raised}
  end

  # The first frame of the stack with its arity, not its arguments.
  defp where([{m, f, a, location} | _]) do
    arity = if is_list(a), do: length(a), else: a
    " in " <> Exception.format_stacktrace_entry({m, f, arity, location})
  end

  defp where(_), do: ""

  # An exit's reason may hold anything: only its name is said.
  defp kind_of(reason) when is_atom(reason), do: inspect(reason)
  defp kind_of({reason, _}) when is_atom(reason), do: inspect(reason)
  defp kind_of(_), do: "see the crash report"

  defp sparingly(level, text) do
    quiet = :persistent_term.get(__MODULE__)
    now = System.monotonic_time(:millisecond)
    last = :atomics.get(quiet, 1)

    # Monotonic time starts anywhere, so 0 is "never": the first line is said.
    if (last == 0 or now - last >= @quiet_ms) and
         :atomics.compare_exchange(quiet, 1, last, now) == :ok do
      unsaid = :atomics.exchange(quiet, 2, 0)
      more = if unsaid > 0, do: " (and #{unsaid} more like it since the last line)", else: ""
      Logger.log(level, "tether: " <> text <> more)
    else
      :atomics.add(quiet, 2, 1)
    end
  end
end
