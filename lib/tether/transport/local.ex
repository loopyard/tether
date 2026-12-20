defmodule Tether.Transport.Local do
  @moduledoc """
  `transport: :local`: a Unix domain socket at `path:`, between two
  programs on one machine.

  The operating system is what keeps it private: the socket file is in a
  folder only its owner can open, so only they can reach it. Nothing is
  encrypted, and nothing leaves the machine. A listener refuses a folder
  that anyone else could reach, or that belongs to another user, and a
  client checks the same before it dials, every time: in a folder
  someone else could write to (or one of theirs), whoever got there first
  could be listening in the listener's place. Such a dial fails, and the
  client tries again after its backoff.

  A listener replaces a socket file nothing answers on, and nothing
  else: not a file of another kind, not one a listener in this BEAM
  holds. (A listener in another program whose queue is full answers like
  nothing at all, so keep `backlog:` generous.) When it stops, the socket
  file goes too, if it is still this listener's.
  """

  @behaviour Tether.Transport

  alias Tether.Transport
  alias Tether.Transport.{Options, TCP}

  @impl true
  @spec connect(Transport.host() | nil, :inet.port_number() | nil, keyword(), timeout()) ::
          {:ok, :gen_tcp.socket()} | {:error, Transport.reason()}
  def connect(_host, _port, opts, timeout) do
    path = Options.option!(opts, :path)
    base = Options.base(opts) ++ Options.writes(opts)

    with :ok <- private(Path.dirname(path)),
         :ok <- mine(Path.dirname(path)),
         do: :gen_tcp.connect({:local, path}, 0, base ++ Options.socket(opts), timeout)
  end

  # The folder belongs to the user this BEAM runs as. (The mode alone
  # leaves one case: root can open another user's private folder.)
  defp mine(dir) do
    case {File.stat(dir), me()} do
      {{:ok, %{uid: uid}}, uid} ->
        :ok

      {{:ok, _}, nil} ->
        {:error, {:not_private, dir, "this BEAM could not tell which user it runs as"}}

      {{:ok, _}, _me} ->
        {:error, {:not_private, dir, "it belongs to another user"}}

      {{:error, reason}, _} ->
        {:error, {reason, dir}}
    end
  end

  # Which user this BEAM runs as. Erlang has no getuid, so: the owner of
  # a file it makes, found once, under a name no one else can guess and
  # make first. nil if it can't make one, and then nothing is dialed.
  defp me do
    with nil <- :persistent_term.get({__MODULE__, :uid}, nil) do
      file =
        Path.join(
          System.tmp_dir() || ".",
          ".tether-" <> Base.url_encode64(:crypto.strong_rand_bytes(16), padding: false)
        )

      uid =
        with :ok <- File.write(file, "", [:exclusive]),
             {:ok, %{uid: uid}} <- File.lstat(file) do
          uid
        else
          _ -> nil
        end

      File.rm(file)
      if uid, do: :persistent_term.put({__MODULE__, :uid}, uid)
      uid
    end
  end

  # One listener at a time, in this BEAM, works out whether a path is free
  # and takes it: otherwise two starting at once can each find it free,
  # and the second remove the first's socket file. A path a listener here
  # holds (its socket file, by inode, is still there) is in use however
  # busy that listener is; a connect alone can't tell a listener whose
  # queue is full from a socket file nothing listens on.
  @impl true
  @spec listen(:inet.port_number(), keyword()) ::
          {:ok, :gen_tcp.socket()} | {:error, Transport.reason()}
  def listen(_port, opts) do
    path = Options.option!(opts, :path)
    key = where(path)
    Tether.Transport.Lock.hold(key, fn -> claim(path, opts) end)
  end

  # The lock is the folder's (its device and inode), so every spelling of
  # a path in it (relative, through a symlink, in another case on a disk
  # that ignores case) waits on the same one. What a listener holds is
  # its socket file, by that file's own device and inode.
  defp where(path) do
    case File.stat(Path.dirname(path)) do
      {:ok, %{major_device: dev, inode: inode}} -> {dev, inode}
      {:error, _} -> {:unknown, Path.expand(Path.dirname(path))}
    end
  end

  defp file(path) do
    case File.lstat(path) do
      {:ok, %{major_device: dev, inode: inode}} -> {:ok, {dev, inode}}
      error -> error
    end
  end

  defp claim(path, opts) do
    base = Options.base(opts) ++ Options.backlog(opts) ++ Options.writes(opts)
    dir = Path.dirname(path)

    with :ok <- private(dir),
         :ok <- held_here(path),
         :ok <- clear(path),
         {:ok, socket} <-
           :gen_tcp.listen(0, [ifaddr: {:local, path}] ++ base ++ Options.socket(opts)) do
      # The socket file is ours; the folder must be too.
      with :ok <- File.chmod(path, 0o600),
           {:ok, %{uid: mine}} <- File.lstat(path),
           {:ok, %{uid: ^mine}} <- File.stat(dir),
           {:ok, id} <- file(path) do
        {:ok, _} = Registry.register(Tether.Local, id, {Path.expand(path), socket})
        {:ok, socket}
      else
        _ ->
          :gen_tcp.close(socket)
          File.rm(path)
          {:error, {:not_private, dir, "it belongs to another user"}}
      end
    end
  end

  # Held by a listener that is still alive: a registration outlives its
  # holder for a moment, until the registry hears it has gone, and a dead
  # holder's socket is closed.
  defp held_here(path) do
    with {:ok, id} <- file(path),
         true <- Enum.any?(Registry.lookup(Tether.Local, id), &Process.alive?(elem(&1, 0))) do
      {:error, {:in_use, path}}
    else
      _ -> :ok
    end
  end

  # Only its owner may open the folder a socket is in: then only they can
  # reach the socket, which is all that keeps it private.
  defp private(dir) do
    case File.stat(dir) do
      {:ok, %File.Stat{type: :directory, mode: mode}} ->
        if Bitwise.band(mode, 0o077) == 0,
          do: :ok,
          else: {:error, {:not_private, dir, "chmod 700 it: others may open it"}}

      {:ok, _} ->
        {:error, {:not_a_directory, dir}}

      {:error, reason} ->
        {:error, {reason, dir}}
    end
  end

  # A socket file left by a listener that is gone is removed. Anything
  # else at the path (a file, a folder, a socket something answers on) is
  # left alone, and the listener doesn't start.
  defp clear(path) do
    case File.lstat(path) do
      {:error, :enoent} ->
        :ok

      {:ok, %File.Stat{type: :other}} ->
        case :gen_tcp.connect({:local, path}, 0, [:binary, active: false], 500) do
          {:ok, socket} ->
            :gen_tcp.close(socket)
            {:error, {:in_use, path}}

          {:error, _} ->
            case File.rm(path) do
              :ok -> :ok
              {:error, :enoent} -> :ok
              {:error, reason} -> {:error, {reason, path}}
            end
        end

      {:ok, _} ->
        {:error, {:not_a_socket, path}}

      {:error, reason} ->
        {:error, {reason, path}}
    end
  end

  @doc """
  Stop listening. The socket file goes too, if it is still this
  listener's: one that another listener has since put at the path stays,
  and so do other listeners' in the same process.
  """
  @impl true
  @spec unlisten(:gen_tcp.socket()) :: :ok
  def unlisten(socket) do
    close(socket)
    me = self()

    for id <- Registry.keys(Tether.Local, me),
        {^me, {path, ^socket}} <- Registry.lookup(Tether.Local, id) do
      with {:ok, ^id} <- file(path), do: File.rm(path)
      Registry.unregister_match(Tether.Local, id, {path, socket})
    end

    :ok
  end

  @impl true
  @spec accept(:gen_tcp.socket(), timeout()) ::
          {:ok, :gen_tcp.socket()} | {:error, Transport.reason()}
  defdelegate accept(listen, timeout), to: TCP

  @impl true
  @spec send(:gen_tcp.socket(), iodata()) :: :ok | {:error, Transport.reason()}
  defdelegate send(socket, data), to: TCP

  @impl true
  @spec recv(:gen_tcp.socket(), timeout()) :: {:ok, binary()} | {:error, Transport.reason()}
  defdelegate recv(socket, timeout), to: TCP

  @impl true
  @spec close(:gen_tcp.socket()) :: :ok
  defdelegate close(socket), to: TCP

  @impl true
  @spec next(:gen_tcp.socket()) :: :ok | {:error, Transport.reason()}
  defdelegate next(socket), to: TCP

  @impl true
  @spec give(:gen_tcp.socket(), pid()) :: :ok | {:error, Transport.reason()}
  defdelegate give(socket, pid), to: TCP

  @impl true
  @spec cap(:gen_tcp.socket(), pos_integer()) :: :ok | {:error, Transport.reason()}
  defdelegate cap(socket, size), to: TCP

  @impl true
  @spec stream(:gen_tcp.socket()) :: :ok | {:error, Transport.reason()}
  defdelegate stream(socket), to: TCP

  @impl true
  @spec port(:gen_tcp.socket()) :: {:ok, String.t()} | {:error, Transport.reason()}
  def port(listen),
    do: with({:ok, {:local, path}} <- :inet.sockname(listen), do: {:ok, to_string(path)})

  @impl true
  @spec classify(:gen_tcp.socket(), term()) ::
          {:data, binary()} | :closed | {:error, Transport.reason()} | :other
  defdelegate classify(socket, message), to: TCP

  @doc "Always private: the folder's permissions are checked when it listens."
  @impl true
  @spec private!(Transport.host() | nil, keyword(), Tether.Transport.role()) :: :ok
  def private!(_where, _opts, _role), do: :ok
end
