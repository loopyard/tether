# Moving a folder from one machine to another, whole or not at all, with
# nothing between them but Tether: docs/moving-a-folder.md walks through
# it, examples/move.exs runs it, and test/move_example_test.exs holds it
# to what the guide says, over TLS, with the link cut on purpose.
#
# A laptop dials a studio's machine. Three things cross:
#
#   a call     {:plan, part, files, bytes}      may this come, and is there room?
#   a stream   {:move, part}                    the folder, packed; it waits
#                                               out a short cut and carries on
#   a cast     {:verdict, part, verdict}        placed, or not and why
#
# and a second call, {:placed?, part, sha}, for the one moment the laptop
# cannot know.

defmodule Move.Pack do
  @moduledoc """
  A pack as bytes: a folder's entries one after another, with what it
  held and a hash of all of it at the end. Nothing here touches a disk or
  a connection.

      "FOLDER1\\n"
      1  a folder   name
      2  a file     mode::32, size::64, name, then `size` bytes
      3  a link     name, target
      0  the end    files::64, bytes::64, sha::32 bytes

  A name or a target is `length::16` and that many bytes. Names are
  relative to the folder packed, with `/` between parts, and a folder
  comes before what is in it. The end counts the files and links, and the
  bytes of the files; `sha` is the SHA-256 of every byte before the end.
  """

  @magic "FOLDER1\n"
  # More than any entry without its file's bytes can be.
  @most 2 * 65_535 + 16

  def magic, do: @magic
  def dir(name), do: [1, str(name)]
  def file(name, mode, size), do: [<<2, mode::32, size::64>>, str(name)]
  def link(name, target), do: [3, str(name), str(target)]
  def finish(files, bytes, sha), do: <<0, files::64, bytes::64, sha::binary-size(32)>>

  defp str(s), do: [<<byte_size(s)::16>>, s]

  @doc """
  The next entry in `buffer`: `{entry, rest}`, `:more` when it holds less
  than one, or `:bad`. A file's bytes are not part of its entry: they
  follow it.
  """
  def next(<<@magic::binary, rest::binary>>), do: {:magic, rest}
  def next(<<?F, _::binary>> = buffer) when byte_size(buffer) >= 8, do: :bad
  def next(<<1, n::16, name::binary-size(n), rest::binary>>), do: {{:dir, name}, rest}

  def next(<<2, mode::32, size::64, n::16, name::binary-size(n), rest::binary>>),
    do: {{:file, name, mode, size}, rest}

  def next(<<3, n::16, name::binary-size(n), t::16, target::binary-size(t), rest::binary>>),
    do: {{:link, name, target}, rest}

  def next(<<0, files::64, bytes::64, sha::binary-size(32), rest::binary>>),
    do: {{:finish, files, bytes, sha}, rest}

  def next(<<tag, _::binary>>) when tag not in [0, 1, 2, 3, ?F], do: :bad
  def next(buffer) when byte_size(buffer) > @most, do: :bad
  def next(_buffer), do: :more

  @doc """
  Whether `name` may be written under the folder a pack is unpacked into:
  relative, and no part of it empty, `.` or `..`.
  """
  def name?(name) do
    String.valid?(name) and byte_size(name) in 1..4_096 and not String.contains?(name, <<0>>) and
      Enum.all?(String.split(name, "/"), &(&1 not in ["", ".", ".."] and byte_size(&1) <= 255))
  end

  @doc "Whether `part` may name a folder moved: one name, not a path, not hidden."
  def part?(part) do
    is_binary(part) and name?(part) and not String.contains?(part, "/") and
      not String.starts_with?(part, ".")
  end
end

defmodule Move.Folder do
  @moduledoc """
  A folder on a disk: counted (`survey/1`), packed into bytes handed to a
  function (`pack/2`), and unpacked from bytes asked of one (`unpack/3`).
  Nothing here knows of Tether: the functions are the stream's `send/3`
  and `recv/2` in a move, and a list in a test.

  Kept: folders, files with their bytes and mode, links as links. Not
  kept: times, owners, a folder's own mode, and anything that is not one
  of those three (a socket, a device), which is left out.
  """

  alias Move.Pack

  @chunk 65_536

  @doc "How many files and links `folder` holds and the files' bytes. Reads no file."
  def survey(folder) do
    walk(folder, %{files: 0, bytes: 0}, fn
      {:dir, _name, _path, _stat}, acc -> acc
      {:file, _name, _path, stat}, acc -> %{files: acc.files + 1, bytes: acc.bytes + stat.size}
      {:link, _name, _path, _stat}, acc -> %{acc | files: acc.files + 1}
    end)
  end

  # Every folder, file and link under `folder`, a folder before what is
  # in it, in the order of their names. Links are never followed.
  defp walk(folder, acc, fun), do: children(folder, "", acc, fun)

  defp children(dir, rel, acc, fun) do
    dir
    |> File.ls!()
    |> Enum.sort()
    |> Enum.reduce(acc, fn child, acc ->
      path = Path.join(dir, child)
      name = if rel == "", do: child, else: rel <> "/" <> child

      case File.lstat!(path, time: :posix) do
        %{type: :directory} = stat ->
          children(path, name, fun.({:dir, name, path, stat}, acc), fun)

        %{type: :regular} = stat ->
          fun.({:file, name, path, stat}, acc)

        %{type: :symlink} = stat ->
          fun.({:link, name, path, stat}, acc)

        _other ->
          acc
      end
    end)
  end

  @doc """
  Packs `folder`, handing the compressed bytes to `out` as they are made:
  `out.(iodata)` is `:ok`, or `{:error, why}` to stop.

  `{:ok, sent, tail}` once everything but the end has been handed over:
  `sent` is the files, bytes and hash, and `tail` the last bytes, which
  hold them. Until `tail` goes too, whoever unpacks has nothing it can
  take for a whole folder. `{:error, why}` if `out` said so, or
  `{:error, {:changed, name}}` for a file that changed while it was read.
  """
  def pack(folder, out) do
    z = :zlib.open()
    :ok = :zlib.deflateInit(z, 1)
    s = %{z: z, out: out, sha: :crypto.hash_init(:sha256), files: 0, bytes: 0}

    try do
      s = walk(folder, emit(s, Pack.magic()), &entry/2)
      sha = :crypto.hash_final(s.sha)
      tail = :zlib.deflate(z, Pack.finish(s.files, s.bytes, sha), :finish)
      {:ok, %{files: s.files, bytes: s.bytes, sha: sha}, tail}
    catch
      {:stop, why} -> {:error, why}
    after
      :zlib.close(z)
    end
  end

  defp entry({:dir, name, _path, _stat}, s), do: emit(s, Pack.dir(name))

  defp entry({:link, name, path, _stat}, s),
    do: %{emit(s, Pack.link(name, File.read_link!(path))) | files: s.files + 1}

  defp entry({:file, name, path, stat}, s) do
    s = emit(s, Pack.file(name, stat.mode, stat.size))
    s = File.open!(path, [:read, :raw, :binary], &copy(s, &1, stat.size, name))

    # The same size and time as before it was read, or the copy is of
    # nothing that ever was.
    case File.lstat!(path, time: :posix) do
      %{size: size, mtime: mtime} when size == stat.size and mtime == stat.mtime ->
        %{s | files: s.files + 1, bytes: s.bytes + size}

      _changed ->
        throw({:stop, {:changed, name}})
    end
  end

  defp copy(s, _io, 0, _name), do: s

  defp copy(s, io, left, name) do
    case :file.read(io, min(left, @chunk)) do
      {:ok, bytes} -> copy(emit(s, bytes), io, left - byte_size(bytes), name)
      _short -> throw({:stop, {:changed, name}})
    end
  end

  # Into the hash as it is, and to `out` compressed. zlib keeps small
  # pieces until it has something worth handing over.
  defp emit(s, data) do
    packed = :zlib.deflate(s.z, data)

    if IO.iodata_length(packed) > 0 do
      case s.out.(packed) do
        :ok -> :ok
        {:error, why} -> throw({:stop, why})
      end
    end

    %{s | sha: :crypto.hash_update(s.sha, data)}
  end

  @doc """
  Unpacks into the empty folder `into` what `input` gives:
  `input.()` is `{:ok, bytes}`, `:eof` or `{:error, why}`, as
  `Tether.Stream.recv/2` is. At most `max` bytes of files are written.

  `{:ok, got}` (the files, bytes and hash) only when the whole pack came
  and its end says what was counted and hashed here. Anything else is
  `{:error, why}`, an atom, and `into` holds part of a folder: whoever
  called removes it.

  Nothing is trusted: a name that is absolute or has `..` in it, an entry
  whose folder did not come before it (so nothing is ever written through
  a link), a name that comes twice, bytes that are no pack, more than
  `max`, bytes after the end.
  """
  def unpack(input, into, max) do
    z = :zlib.open()
    :ok = :zlib.inflateInit(z, 15, :error)

    s = %{
      z: z,
      into: into,
      max: max,
      sha: :crypto.hash_init(:sha256),
      buf: "",
      started: false,
      file: nil,
      dirs: MapSet.new(["."]),
      files: 0,
      bytes: 0,
      done: nil
    }

    try do
      read(s, input)
    catch
      {:stop, why} -> {:error, why}
    after
      :zlib.close(z)
    end
  end

  defp read(s, input) do
    case input.() do
      {:ok, bytes} -> s |> inflate(bytes) |> read(input)
      :eof when s.done != nil -> {:ok, s.done}
      :eof -> stop(s, :cut_short)
      {:error, {:reset, why}} when is_atom(why) -> stop(s, why)
      {:error, why} when is_atom(why) -> stop(s, why)
      {:error, _why} -> stop(s, :reset)
    end
  end

  # A little at a time: a few bytes can inflate to a great many, and
  # `safeInflate` hands them over in pieces instead of all at once.
  defp inflate(s, bytes) do
    case inflate_some(s, bytes) do
      {:continue, out} -> s |> feed(IO.iodata_to_binary(out)) |> inflate([])
      {:finished, out} -> feed(s, IO.iodata_to_binary(out))
    end
  end

  # zlib says what is no deflate stream by raising.
  defp inflate_some(s, bytes) do
    :zlib.safeInflate(s.z, bytes)
  rescue
    ErlangError -> stop(s, :not_a_pack)
  end

  defp feed(s, ""), do: s
  defp feed(%{done: done} = s, _bytes) when done != nil, do: stop(s, :not_a_pack)

  # In a file: its bytes, to the disk and into the hash.
  defp feed(%{file: {io, left, path, mode}} = s, bytes) do
    take = min(left, byte_size(bytes))
    {mine, rest} = :erlang.split_binary(bytes, take)
    if :file.write(io, mine) != :ok, do: stop(s, :disk)
    s = %{s | sha: :crypto.hash_update(s.sha, mine)}

    if left == take do
      :ok = File.close(io)
      :ok = File.chmod(path, Bitwise.band(mode, 0o777))
      feed(%{s | file: nil}, rest)
    else
      feed(%{s | file: {io, left - take, path, mode}}, rest)
    end
  end

  # Between files: the next entry, once all of it is here.
  defp feed(s, bytes) do
    buffer = s.buf <> bytes

    case Pack.next(buffer) do
      :more ->
        %{s | buf: buffer}

      :bad ->
        stop(s, :not_a_pack)

      {{:finish, _files, _bytes, _sha}, _rest} when not s.started ->
        stop(s, :not_a_pack)

      {{:finish, files, bytes, sha}, rest} ->
        if {files, bytes, sha} == {s.files, s.bytes, :crypto.hash_final(s.sha)},
          do: feed(%{s | buf: "", done: %{files: files, bytes: bytes, sha: sha}}, rest),
          else: stop(s, :not_what_was_sent)

      {entry, rest} ->
        used = binary_part(buffer, 0, byte_size(buffer) - byte_size(rest))
        s = %{s | buf: "", sha: :crypto.hash_update(s.sha, used)}
        s |> make(entry) |> feed(rest)
    end
  end

  defp make(%{started: false} = s, :magic), do: %{s | started: true}
  defp make(%{started: false} = s, _entry), do: stop(s, :not_a_pack)
  defp make(s, :magic), do: stop(s, :not_a_pack)

  defp make(s, {:dir, name}) do
    if File.mkdir(path!(s, name)) != :ok, do: stop(s, :not_a_pack)
    %{s | dirs: MapSet.put(s.dirs, name)}
  end

  defp make(s, {:file, name, mode, size}) do
    path = path!(s, name)
    if s.bytes + size > s.max, do: stop(s, :too_big)

    case File.open(path, [:write, :raw, :binary, :exclusive]) do
      {:ok, io} ->
        empty_file(%{s | file: {io, size, path, mode}, files: s.files + 1, bytes: s.bytes + size})

      {:error, _why} ->
        stop(s, :not_a_pack)
    end
  end

  defp make(s, {:link, name, target}) do
    if File.ln_s(target, path!(s, name)) != :ok, do: stop(s, :not_a_pack)
    %{s | files: s.files + 1}
  end

  # A file of no bytes has none to wait for.
  defp empty_file(%{file: {io, 0, path, mode}} = s) do
    :ok = File.close(io)
    :ok = File.chmod(path, Bitwise.band(mode, 0o777))
    %{s | file: nil}
  end

  defp empty_file(s), do: s

  # Where `name` goes: a good name, in a folder this pack made.
  defp path!(s, name) do
    if Pack.name?(name) and MapSet.member?(s.dirs, Path.dirname(name)),
      do: Path.join(s.into, name),
      else: stop(s, :bad_name)
  end

  defp stop(%{file: {io, _left, _path, _mode}}, why) do
    File.close(io)
    throw({:stop, why})
  end

  defp stop(_s, why), do: throw({:stop, why})
end

defmodule Move.Studio do
  @moduledoc """
  The machine a folder is moved to. Its handler answers the plan, takes
  the stream, and says the verdict. What it needs is in its assigns:

    * `:root`, the folder parts are placed in;
    * `:max_bytes`, the most one part may hold;
    * `:unpacks`, a `Task.Supervisor` of the application's own;
    * `:listener`, the listener's name, to reach a laptop by its id.

  A part is unpacked into a hidden folder beside where it goes, on the
  same disk, and renamed into place only when all of it came and its end
  says what arrived. Anything else removes the hidden folder and leaves
  `:root` as it was.
  """
  @behaviour Tether.Handler

  alias Move.{Folder, Pack}
  alias Tether.Stream

  # How long a pack may say nothing before it is given up: longer than a
  # stream waits for its connection to be made again (`stream_resume_ms:`,
  # 60 seconds), or a pause would be taken for a sender that stopped.
  @quiet 90_000

  @impl true
  def handle_call({:plan, part, files, bytes}, peer)
      when is_binary(part) and is_integer(files) and files >= 0 and is_integer(bytes) and
             bytes >= 0 do
    cond do
      not Pack.part?(part) -> {:no, :bad_name}
      File.exists?(Path.join(peer.assigns.root, part)) -> {:no, :taken}
      bytes > peer.assigns.max_bytes -> {:no, :too_big}
      true -> :ready
    end
  end

  # Whether the pack with this hash is the folder under this name: what a
  # laptop asks when the link died before the verdict came.
  def handle_call({:placed?, part, sha}, peer) when is_binary(part) and byte_size(sha) == 32 do
    root = peer.assigns.root

    Pack.part?(part) and File.exists?(receipt(root, part, sha)) and
      File.dir?(Path.join(root, part))
  end

  @impl true
  def handle_stream({:move, part}, peer) when is_binary(part) do
    if Pack.part?(part),
      do: {:accept, &hand_over(&1, part, peer)},
      else: {:refuse, :bad_name}
  end

  # A handler's process is stopped the moment its connection ends, with
  # no chance to tidy up. So the stream is given to a process of this
  # application's own, which hears of the end as `{:error, :disconnected}`
  # and removes what it wrote.
  defp hand_over(stream, part, peer) do
    {:ok, pid} =
      Task.Supervisor.start_child(peer.assigns.unpacks, fn ->
        receive do
          :yours -> take(stream, part, peer)
        after
          5_000 -> :never_given
        end
      end)

    :ok = Stream.controlling_process(stream, pid)
    send(pid, :yours)
  end

  defp take(stream, part, peer) do
    %{root: root, max_bytes: max} = peer.assigns
    hidden = Path.join(root, ".#{part}.moving-#{random()}")

    verdict =
      try do
        with :ok <- File.mkdir(hidden),
             {:ok, got} <- Folder.unpack(fn -> Stream.recv(stream, @quiet) end, hidden, max),
             :ok <- place(root, part, hidden, got.sha) do
          {:placed, got.sha}
        else
          {:error, why} when is_atom(why) -> {:not_placed, why}
        end
      after
        File.rm_rf(hidden)
      end

    # A sender still sending is stopped by the reset. The verdict goes to
    # the laptop's connection as it is now, found by its id: the one the
    # stream was opened on may be gone, and the stream carried on.
    with {:not_placed, why} <- verdict, do: Stream.reset(stream, why)
    laptop = {:via, Tether.Listener, {peer.assigns.listener, peer.id}}
    Tether.cast(laptop, {:verdict, part, verdict})
  end

  # The receipt first, then one rename: a folder is never in place
  # without its receipt, and a receipt without its folder says nothing.
  defp place(root, part, hidden, sha) do
    receipt = receipt(root, part, sha)

    with false <- File.exists?(Path.join(root, part)),
         :ok <- File.mkdir_p(Path.dirname(receipt)),
         :ok <- File.write(receipt, ""),
         :ok <- File.rename(hidden, Path.join(root, part)) do
      :ok
    else
      true ->
        {:error, :taken}

      {:error, why} ->
        File.rm(receipt)
        {:error, why}
    end
  end

  defp receipt(root, part, sha),
    do: Path.join([root, ".moved", part <> "." <> Base.encode16(sha, case: :lower)])

  defp random, do: Base.encode16(:crypto.strong_rand_bytes(6), case: :lower)

  @doc """
  Removes what an unpack left when the whole program stopped under it.
  Call it before the listener starts, when no unpack can be running.
  """
  def sweep(root) do
    for name <- File.ls!(root), name =~ ~r/\A\..+\.moving-[0-9a-f]{12}\z/ do
      File.rm_rf!(Path.join(root, name))
    end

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
  The laptop's side of a move: `push/4` plans it, packs the folder into a
  stream, and waits for the verdict.
  """

  alias Move.Folder
  alias Tether.Stream

  @doc """
  Moves `folder` to the other side of `peer`, to be placed as `part`.
  Call it from the process the handler's `assigns.mover` names.

    * `{:ok, sent}`: it is in place, whole. `sent` is its files, bytes
      and hash.
    * `{:error, {:refused, why}}`: the plan was turned down (`:taken`,
      `:too_big`, `:bad_name`). Nothing was sent.
    * `{:error, :disconnected}`: the link went before the end of the pack
      left, and stayed away longer than `resume:`. Nothing is in place.
      Move it again.
    * `{:error, {:not_placed, why}}`: the other side says it placed
      nothing, and why.
    * `{:error, :cancelled}`, `{:error, {:changed, name}}`,
      `{:error, :timeout}`: this side stopped it. Nothing is in place.
    * `{:error, {:unknown, sha}}`: the whole pack left, no verdict came,
      and the other side could not be asked. Ask with `placed?/3` before
      moving it again.

  `resume:` is how long the stream waits for a connection that ended to
  be made again, and then carries on from the last byte the other side
  took (60 seconds; 0 ends it with its connection). `timeout:` is how
  long a send may wait for the other side to read, and how long the
  verdict may take (60 seconds).
  """
  def push(peer, folder, part, opts \\ []) do
    timeout = Keyword.get(opts, :timeout, 60_000)
    resume = Keyword.get(opts, :resume, 60_000)
    %{files: files, bytes: bytes} = Folder.survey(folder)

    with {:ok, :ready} <- Tether.call(peer, {:plan, part, files, bytes}),
         {:ok, stream} <- Stream.open(peer, {:move, part}, resume: resume) do
      result = carry(peer, stream, folder, part, timeout)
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

  @doc "Whether the pack `sha` is in place as `part` on the other side."
  def placed?(peer, part, sha) do
    case Tether.call(peer, {:placed?, part, sha}) do
      {:ok, placed?} when is_boolean(placed?) -> {:ok, placed?}
      {:ok, _other} -> {:error, :unexpected_reply}
      {:error, why} -> {:error, why}
    end
  end

  defp carry(peer, stream, folder, part, timeout) do
    # Between two pieces, a look for a cancel. `send/3` waits while the
    # other side has a window unread, so this reads the disk no faster
    # than the other side writes its own. It waits too while the
    # connection is being made again, and then goes on.
    out = fn bytes ->
      receive do
        {:cancel, ^part} -> {:error, :cancelled}
      after
        0 -> Stream.send(stream, bytes, timeout)
      end
    end

    case Folder.pack(folder, out) do
      {:ok, sent, tail} ->
        finish(peer, stream, part, sent, tail, timeout)

      # The end of the pack never left, so nothing can be in place.
      {:error, :disconnected} ->
        {:error, :disconnected}

      # The other side stopped it, and says why.
      {:error, {:reset, why}} ->
        verdict(part, nil) || {:error, {:not_placed, if(is_atom(why), do: why, else: :reset)}}

      # This side stopped it: a cancel, a file that changed, a send that
      # waited too long. The reset tells the other side to let go.
      {:error, why} ->
        Stream.reset(stream, if(is_atom(why), do: why, else: :changed))
        verdict(part, nil)
        {:error, why}
    end
  end

  # From here the other side may have all of it. It ends its side of the
  # stream cleanly only after it placed the folder and said so, and
  # resets it otherwise, so the stream's end says when to stop waiting.
  defp finish(peer, stream, part, sent, tail, timeout) do
    unknown = {:error, {:unknown, sent.sha}}

    with :ok <- Stream.send(stream, tail, timeout),
         :ok <- Stream.close(stream) do
      case Stream.recv(stream, timeout) do
        :eof -> verdict(part, sent) || ask(peer, part, sent)
        {:error, {:reset, _why}} -> verdict(part, sent) || ask(peer, part, sent)
        _other -> unknown
      end
    else
      _error -> unknown
    end
  end

  # What the other side said of `part`, or nil if it said nothing in time.
  defp verdict(part, sent) do
    receive do
      {:verdict, ^part, {:placed, sha}} when sent != nil and sha == sent.sha -> {:ok, sent}
      {:verdict, ^part, {:not_placed, why}} when is_atom(why) -> {:error, {:not_placed, why}}
    after
      5_000 -> nil
    end
  end

  # The stream ended and no verdict came: it was said on a connection
  # that died. The folder is there to be asked about.
  defp ask(peer, part, sent) do
    case placed?(peer, part, sent.sha) do
      {:ok, true} -> {:ok, sent}
      {:ok, false} -> {:error, {:not_placed, :unsaid}}
      {:error, _why} -> {:error, {:unknown, sent.sha}}
    end
  end

  # What a stream tells its owner unasked: that it paused and carried
  # on, or ended badly. Each has been heard of already, by what `send/3`
  # or `recv/2` did.
  defp forget(stream) do
    receive do
      {:tether_stream, ^stream, _told} -> forget(stream)
    after
      0 -> :ok
    end
  end
end
