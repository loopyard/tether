# Moving a folder from one machine to another, whole or not at all, with
# nothing between them but Tether: docs/moving-a-folder.md walks through
# it, examples/move.exs runs it, and test/move_example_test.exs holds it
# to what the guide says, over TLS, with the link cut on purpose.
#
# A laptop dials a studio's machine. Three things cross:
#
#   a call     {:plan, part, list}          may this come, and what of it
#                                           is there already?
#   a stream   {:move, part, list}          the files the studio lacks
#   a cast     {:verdict, part, verdict}    placed, or not and why
#
# and a second call, {:placed?, part, id}, for the one moment the laptop
# cannot know. A stream ends with its connection. The move carries on
# because the studio keeps every file that arrived whole, and says so.

defmodule Move.Files do
  @moduledoc """
  The list of what a folder holds: what the laptop says it will send, and
  what the studio holds it to. Plain data, in the order a folder is
  walked, a folder before what is in it:

      {:dir, name}
      {:file, name, mode, size, sha}     sha: the SHA-256 of its bytes
      {:link, name, target}

  Names are relative to the folder, with `/` between parts. Not kept:
  times, owners, a folder's own mode, and anything that is not one of
  those three (a socket, a device), which is left out.
  """

  @doc "The list of `folder`. Reads every file once, for its hash. Links are not followed."
  def list(folder), do: folder |> walk("") |> Enum.reverse()

  defp walk(dir, rel, acc \\ []) do
    dir
    |> File.ls!()
    |> Enum.sort()
    |> Enum.reduce(acc, fn child, acc ->
      path = Path.join(dir, child)
      name = if rel == "", do: child, else: rel <> "/" <> child

      case File.lstat!(path) do
        %{type: :directory} -> walk(path, name, [{:dir, name} | acc])
        %{type: :regular} = stat -> [{:file, name, stat.mode, stat.size, sha(path)} | acc]
        %{type: :symlink} -> [{:link, name, File.read_link!(path)} | acc]
        _other -> acc
      end
    end)
  end

  defp sha(path) do
    path
    |> File.stream!(65_536)
    |> Enum.reduce(:crypto.hash_init(:sha256), &:crypto.hash_update(&2, &1))
    |> :crypto.hash_final()
  end

  @doc "One hash for the whole list: the same list gives the same one on either side."
  def id(list) do
    :crypto.hash(
      :sha256,
      Enum.map(list, fn
        {:dir, name} -> [?d, name, 0]
        {:file, name, mode, size, sha} -> [?f, name, 0, <<mode::32, size::64>>, sha]
        {:link, name, target} -> [?l, name, 0, target, 0]
      end)
    )
  end

  @doc "The files of `list` whose bytes are to be had: one for each hash."
  def files(list), do: Enum.uniq_by(for({:file, _, _, _, _} = f <- list, do: f), &elem(&1, 4))

  @doc "The bytes of the files of `list`."
  def bytes(list), do: Enum.sum(for {:file, _name, _mode, size, _sha} <- list, do: size)

  @doc """
  Whether a list from the other side may be unpacked here. Every name is
  relative, with no part empty, `.` or `..`, and comes once; and every
  entry's folder came before it as a folder, so nothing is ever written
  through a link.
  """
  def ok?(list) when is_list(list) do
    seen =
      Enum.reduce_while(list, {MapSet.new(), MapSet.new(["."])}, fn entry, {names, dirs} ->
        name = if is_tuple(entry) and tuple_size(entry) > 1, do: elem(entry, 1)

        if entry?(entry) and name?(name) and name not in names and Path.dirname(name) in dirs do
          dirs = if elem(entry, 0) == :dir, do: MapSet.put(dirs, name), else: dirs
          {:cont, {MapSet.put(names, name), dirs}}
        else
          {:halt, :bad}
        end
      end)

    seen != :bad
  end

  def ok?(_list), do: false

  defp entry?({:dir, _name}), do: true
  defp entry?({:link, _name, target}), do: text?(target)

  defp entry?({:file, _name, mode, size, sha}),
    do:
      is_integer(mode) and is_integer(size) and size >= 0 and is_binary(sha) and
        byte_size(sha) == 32

  defp entry?(_other), do: false

  defp name?(name) do
    text?(name) and
      Enum.all?(String.split(name, "/"), &(&1 not in ["", ".", ".."] and byte_size(&1) <= 255))
  end

  defp text?(text) do
    is_binary(text) and String.valid?(text) and byte_size(text) in 1..4_096 and
      not String.contains?(text, <<0>>)
  end

  @doc "Whether `part` may name a folder moved: one name, not a path, not hidden."
  def part?(part),
    do: name?(part) and not String.contains?(part, "/") and not String.starts_with?(part, ".")
end

defmodule Move.Studio do
  @moduledoc """
  The machine a folder is moved to. Its handler answers the plan, takes
  the stream, and says the verdict. What it needs is in its assigns:

    * `:root`, the folder parts are placed in;
    * `:max_bytes`, the most one part may hold;
    * `:unpacks`, a `Task.Supervisor` of the application's own.

  Beside where `album` is to go it keeps two hidden folders:

      .album.moving/           every file that arrived whole, named by its hash
      .album.placing-3f9c…/    the folder, built from those once all are there

  A file is written under another name and given its hash's only when its
  bytes hash to it, so what is in `.album.moving` is whole, across cuts
  and restarts. The folder is built and renamed into place only when
  every file of the list is there. Until then `:root` holds no `album`.
  """
  @behaviour Tether.Handler

  import Bitwise, only: [band: 2]

  alias Move.Files
  alias Tether.Stream

  # How long a sender may say nothing before it is given up.
  @quiet 30_000

  @impl true
  def handle_call({:plan, part, list}, peer),
    do: with(:ok <- may(part, list, peer), do: ready(part, list, peer))

  # Whether the folder of the list with this id is in place under this
  # name: what a laptop asks when the link died before the verdict came.
  def handle_call({:placed?, part, id}, peer) when is_binary(id) and byte_size(id) == 32 do
    root = peer.assigns.root

    Files.part?(part) and File.exists?(receipt(root, part, id)) and
      File.dir?(Path.join(root, part))
  end

  @impl true
  def handle_stream({:move, part, list}, peer) do
    case may(part, list, peer) do
      :ok -> {:accept, &hand_over(&1, part, list, peer)}
      {:no, why} -> {:refuse, why}
    end
  end

  # The same checks for the plan and the stream: a laptop may skip the plan.
  defp may(part, list, %{assigns: %{root: root, max_bytes: max}}) do
    cond do
      not (Files.part?(part) and Files.ok?(list)) -> {:no, :not_understood}
      File.exists?(Path.join(root, part)) -> {:no, :taken}
      Files.bytes(list) > max -> {:no, :too_big}
      true -> :ok
    end
  end

  # The hashes of the list's files that are here already.
  defp ready(part, list, peer) do
    store = store(peer.assigns.root, part)

    {:ready,
     for({:file, _, _, _, sha} <- Files.files(list), File.regular?(blob(store, sha)), do: sha)}
  end

  # After a reset a handler has 5 seconds, and is then killed where no
  # `after` runs; and it is stopped with its connection. So the handler
  # does nothing but give the stream to a task of the application's own,
  # which is not linked to it, and return. The task hears of a reset or a
  # lost connection from `recv/2`, and tidies up for as long as it takes.
  defp hand_over(stream, part, list, peer) do
    {:ok, pid} =
      Task.Supervisor.start_child(peer.assigns.unpacks, fn ->
        receive do
          :yours -> take(stream, part, list, peer)
        after
          5_000 -> :never_given
        end
      end)

    :ok = Stream.controlling_process(stream, pid)
    send(pid, :yours)
  end

  defp take(stream, part, list, peer) do
    root = peer.assigns.root
    store = store(root, part)
    File.mkdir_p!(store)
    need = for {:file, _name, _mode, size, sha} <- list, into: %{}, do: {sha, size}

    verdict =
      with :ok <- fill(stream, store, need, ""),
           :ok <- place(root, part, list) do
        {:placed, Files.id(list)}
      else
        {:error, why} -> {:not_placed, why}
      end

    # What arrived whole is kept for the next try. A cancel says there
    # will be none.
    if verdict == {:not_placed, :cancelled}, do: File.rm_rf(store)

    # A sender still sending is stopped. The cast is on the wire before
    # this side's end of the stream, so a sender that reads `:eof` has it.
    with {:not_placed, why} <- verdict, do: Stream.reset(stream, why)
    Tether.cast(peer.pid, {:verdict, part, verdict})
  end

  # The stream is files one after another: a file's hash, 32 bytes, then
  # as many bytes as the list says it has.
  defp fill(stream, store, need, buffer) do
    case buffer do
      <<sha::binary-size(32), rest::binary>> when is_map_key(need, sha) ->
        file(stream, store, need, sha, rest)

      <<_sha::binary-size(32), _rest::binary>> ->
        {:error, :not_listed}

      _less ->
        case read(stream) do
          {:ok, bytes} -> fill(stream, store, need, buffer <> bytes)
          :eof when buffer == "" -> :ok
          :eof -> {:error, :cut_short}
          {:error, why} -> {:error, why}
        end
    end
  end

  defp file(stream, store, need, sha, rest) do
    arriving = "#{blob(store, sha)}.#{random()}.part"
    io = File.open!(arriving, [:write, :raw, :binary])
    written = write(stream, io, need[sha], :crypto.hash_init(:sha256), rest)
    File.close(io)

    case written do
      {:ok, ^sha, rest} ->
        File.rename!(arriving, blob(store, sha))
        fill(stream, store, need, rest)

      {:ok, _another, _rest} ->
        File.rm(arriving)
        {:error, :not_what_was_listed}

      {:error, why} ->
        File.rm(arriving)
        {:error, why}
    end
  end

  defp write(_stream, _io, 0, hash, rest), do: {:ok, :crypto.hash_final(hash), rest}

  defp write(stream, io, left, hash, "") do
    case read(stream) do
      {:ok, bytes} -> write(stream, io, left, hash, bytes)
      :eof -> {:error, :cut_short}
      {:error, why} -> {:error, why}
    end
  end

  defp write(stream, io, left, hash, bytes) do
    {mine, rest} = :erlang.split_binary(bytes, min(left, byte_size(bytes)))

    case :file.write(io, mine) do
      :ok -> write(stream, io, left - byte_size(mine), :crypto.hash_update(hash, mine), rest)
      {:error, _why} -> {:error, :disk}
    end
  end

  # `recv/2`, with every way a stream ends badly as an atom to say on.
  defp read(stream) do
    case Stream.recv(stream, @quiet) do
      {:error, {:reset, why}} when is_atom(why) -> {:error, why}
      {:error, why} when is_atom(why) -> {:error, why}
      {:error, _why} -> {:error, :reset}
      bytes_or_eof -> bytes_or_eof
    end
  end

  # Every file of the list is here, or nothing is built. The folder is
  # built beside its place, a receipt is written, and one rename puts it
  # there: a folder is never in place without its receipt, and a receipt
  # without its folder says nothing.
  defp place(root, part, list) do
    store = store(root, part)
    placing = Path.join(root, ".#{part}.placing-#{random()}")
    receipt = receipt(root, part, Files.id(list))

    try do
      with true <- Enum.all?(Files.files(list), &File.regular?(blob(store, elem(&1, 4)))),
           false <- File.exists?(Path.join(root, part)),
           :ok <- File.mkdir(placing),
           :ok <- build(list, store, placing),
           :ok <- File.mkdir_p(Path.dirname(receipt)),
           :ok <- File.write(receipt, ""),
           :ok <- File.rename(placing, Path.join(root, part)) do
        File.rm_rf(store)
        :ok
      else
        false -> {:error, :incomplete}
        true -> {:error, :taken}
        {:error, why} -> {:error, why}
      end
    after
      File.rm_rf(placing)
    end
  end

  # In the list's order, so a folder is there before what is in it. A
  # file's bytes are moved out of the store, or copied when another name
  # further on has the same.
  defp build([], _store, _placing), do: :ok

  defp build([entry | rest], store, placing) do
    made =
      case entry do
        {:dir, name} ->
          File.mkdir(Path.join(placing, name))

        {:link, name, target} ->
          File.ln_s(target, Path.join(placing, name))

        {:file, name, mode, _size, sha} ->
          to = Path.join(placing, name)
          again? = Enum.any?(rest, &match?({:file, _, _, _, ^sha}, &1))
          put = if again?, do: &File.cp/2, else: &File.rename/2
          with :ok <- put.(blob(store, sha), to), do: File.chmod(to, band(mode, 0o777))
      end

    with :ok <- made, do: build(rest, store, placing)
  end

  defp store(root, part), do: Path.join(root, ".#{part}.moving")
  defp blob(store, sha), do: Path.join(store, Base.encode16(sha, case: :lower))

  defp receipt(root, part, id),
    do: Path.join([root, ".moved", part <> "." <> Base.encode16(id, case: :lower)])

  defp random, do: Base.encode16(:crypto.strong_rand_bytes(6), case: :lower)

  @doc """
  Removes the hidden folders of moves nobody carried on: those nothing
  has arrived in for `seconds`. Call it when the studio starts, and now
  and then.
  """
  def sweep(root, seconds) do
    old = System.os_time(:second) - seconds

    for name <- File.ls!(root),
        name =~ ~r/\A\..+\.(moving|placing-[0-9a-f]{12})\z/,
        path = Path.join(root, name),
        File.stat!(path, time: :posix).mtime < old,
        do: File.rm_rf!(path)

    :ok
  end
end

defmodule Move.Laptop do
  @moduledoc """
  The machine a folder is moved from. Its handler understands one
  message, the verdict, and passes it to the process that moves folders,
  `assigns.mover`: the one that calls `Move.push/4`.
  """
  @behaviour Tether.Handler

  @impl true
  def handle_cast({:verdict, part, verdict}, peer) when is_binary(part),
    do: send(peer.assigns.mover, {:verdict, part, verdict})
end

defmodule Move do
  @moduledoc """
  The laptop's side of a move: `push/4` lists the folder, asks what of it
  the studio has, sends the rest in a stream, and waits for the verdict.
  """

  alias Move.Files
  alias Tether.Stream

  @doc """
  Moves `folder` to the other side of `peer`, to be placed as `part`.
  Call it from the process the handler's `assigns.mover` names.

    * `{:ok, moved}`: it is in place, whole. `moved` is the list's `id`,
      the folder's `bytes`, and how many of them were `sent` this time.
    * `{:error, {:refused, why}}`: turned down (`:taken`, `:too_big`,
      `:not_understood`). Nothing was sent.
    * `{:error, :disconnected}`: the link went before the last file had
      left. Nothing is in place. Call it again when the link is back:
      the files that arrived are not sent again.
    * `{:error, {:not_placed, why}}`: the other side says it placed
      nothing, and why.
    * `{:error, :cancelled}`, `{:error, :changed}`, `{:error, :timeout}`:
      this side stopped it. Nothing is in place.
    * `{:error, {:unknown, id}}`: every file left and no verdict came.
      Ask with `placed?/3` before moving it again.

  `timeout:` is how long a send may wait for the other side to read, and
  how long the verdict may take (60 seconds).
  """
  def push(peer, folder, part, opts \\ []) do
    timeout = Keyword.get(opts, :timeout, 60_000)
    list = Files.list(folder)

    with {:ok, {:ready, have}} when is_list(have) <- Tether.call(peer, {:plan, part, list}),
         {:ok, stream} <- Stream.open(peer, {:move, part, list}) do
      have = MapSet.new(have)
      rest = Enum.reject(Files.files(list), &(elem(&1, 4) in have))
      moved = %{id: Files.id(list), bytes: Files.bytes(list), sent: Files.bytes(rest)}
      result = carry(stream, folder, part, rest, moved, timeout)
      forget(stream)
      result
    else
      {:ok, {:no, why}} when is_atom(why) -> {:error, {:refused, why}}
      {:ok, _other} -> {:error, :unexpected_reply}
      {:error, why} -> {:error, why}
    end
  end

  @doc "Stops the move of `part` that `mover` is making: its stream is reset."
  def cancel(mover, part), do: send(mover, {:cancel, part})

  @doc "Whether the folder of the list `id` is in place as `part` on the other side."
  def placed?(peer, part, id) do
    case Tether.call(peer, {:placed?, part, id}) do
      {:ok, placed?} when is_boolean(placed?) -> {:ok, placed?}
      {:ok, _other} -> {:error, :unexpected_reply}
      {:error, why} -> {:error, why}
    end
  end

  defp carry(stream, folder, part, rest, moved, timeout) do
    # Between two pieces, a look for a cancel. `send/3` waits while the
    # other side has a window unread, so this reads the disk no faster
    # than the other side writes its own.
    out = fn bytes ->
      receive do
        {:cancel, ^part} -> {:error, :cancelled}
      after
        0 -> Stream.send(stream, bytes, timeout)
      end
    end

    sent =
      Enum.reduce_while(rest, :ok, fn {:file, name, _mode, size, sha}, :ok ->
        path = Path.join(folder, name)

        with :ok <- out.(sha),
             :ok <- File.open!(path, [:read, :raw, :binary], &copy(out, &1, size)) do
          {:cont, :ok}
        else
          error -> {:halt, error}
        end
      end)

    case sent do
      # The other side builds the folder only once it reads the end of
      # the stream. From `close/1` on, only its verdict says what it did.
      :ok ->
        unknown = {:error, {:unknown, moved.id}}

        with :ok <- Stream.close(stream) do
          case Stream.recv(stream, timeout) do
            :eof -> verdict(part, moved) || unknown
            {:error, {:reset, _why}} -> verdict(part, moved) || unknown
            _other -> unknown
          end
        else
          _error -> unknown
        end

      # The end never left, so nothing can be in place.
      {:error, :disconnected} ->
        {:error, :disconnected}

      # The other side stopped it, and says why.
      {:error, {:reset, why}} ->
        verdict(part, moved) || {:error, {:not_placed, if(is_atom(why), do: why, else: :reset)}}

      # This side stopped it: a cancel, a file that changed, a send that
      # waited too long. The reset tells the other side to let go.
      {:error, why} ->
        Stream.reset(stream, why)
        verdict(part, moved)
        {:error, why}
    end
  end

  defp copy(_out, _io, 0), do: :ok

  defp copy(out, io, left) do
    case :file.read(io, min(left, 65_536)) do
      {:ok, bytes} -> with :ok <- out.(bytes), do: copy(out, io, left - byte_size(bytes))
      _shorter_than_listed -> {:error, :changed}
    end
  end

  # What the other side said of `part`, or nil if it said nothing in time.
  defp verdict(part, moved) do
    id = moved.id

    receive do
      {:verdict, ^part, {:placed, ^id}} -> {:ok, moved}
      {:verdict, ^part, {:not_placed, why}} when is_atom(why) -> {:error, {:not_placed, why}}
    after
      5_000 -> nil
    end
  end

  # A stream that ended badly tells its owner once, unasked. It has been
  # heard of already, by what `send/3` or `recv/2` returned.
  defp forget(stream) do
    receive do
      {:tether_stream, ^stream, _closed} -> :ok
    after
      0 -> :ok
    end
  end
end
