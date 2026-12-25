Code.require_file("../examples/move.ex", __DIR__)

defmodule Tether.MoveExampleTest.Link do
  @moduledoc """
  The wire between the laptop and the studio, which fails on command. It
  moves bytes and knows nothing of frames, so TLS passes through it as it
  would a real network (`Tether.Test.Proxy` reads Tether's frames, which
  TLS hides).

      link = start_supervised!({Link, to: port})
      the client dials Link.port(link)

      Link.cut(link)                # every connection through it closes now
      Link.mute_after(link, bytes)  # once `bytes` more have gone up, nothing
                                    # more goes up, until the next cut
      Link.deaf_after(link, bytes)  # once `bytes` more have gone up, nothing
                                    # comes down, until the next cut
      Link.down(link)               # a cut, and nobody gets through until
      Link.up(link)
      Link.went_up(link)            # the bytes passed up so far

  "Up" is from the side that dialed. A connection made after a cut passes
  untouched.
  """
  use GenServer

  def start_link(opts), do: GenServer.start_link(__MODULE__, opts)
  def port(link), do: GenServer.call(link, :port)
  def cut(link), do: GenServer.call(link, :cut)
  def mute_after(link, bytes), do: GenServer.call(link, {:after, :mute_after, bytes})
  def down(link), do: GenServer.call(link, :down)
  def up(link), do: GenServer.call(link, :up)
  def went_up(link), do: GenServer.call(link, :went_up)
  def deaf_after(link, bytes), do: GenServer.call(link, {:after, :deaf_after, bytes})

  @impl true
  def init(opts) do
    {:ok, listen} =
      :gen_tcp.listen(0, [:binary, active: false, reuseaddr: true, ip: {127, 0, 0, 1}])

    link = self()
    spawn_link(fn -> accept(listen, link) end)

    {:ok,
     %{
       listen: listen,
       to: Keyword.fetch!(opts, :to),
       up: %{},
       down: %{},
       mute_after: nil,
       mute: false,
       deaf_after: nil,
       deaf: false,
       closed: false,
       went_up: 0
     }}
  end

  defp accept(listen, link) do
    case :gen_tcp.accept(listen) do
      {:ok, socket} ->
        :ok = :gen_tcp.controlling_process(socket, link)
        send(link, {:accepted, socket})
        accept(listen, link)

      {:error, _closed} ->
        :ok
    end
  end

  @impl true
  def handle_call(:port, _from, state), do: {:reply, :inet.port(state.listen) |> elem(1), state}
  def handle_call(:cut, _from, state), do: {:reply, :ok, cut_now(state)}
  def handle_call(:down, _from, state), do: {:reply, :ok, %{cut_now(state) | closed: true}}
  def handle_call(:up, _from, state), do: {:reply, :ok, %{state | closed: false}}
  def handle_call(:went_up, _from, state), do: {:reply, state.went_up, state}

  def handle_call({:after, what, bytes}, _from, state),
    do: {:reply, :ok, %{state | what => bytes}}

  @impl true
  def handle_info({:accepted, client}, %{closed: true} = state) do
    :gen_tcp.close(client)
    {:noreply, state}
  end

  def handle_info({:accepted, client}, state) do
    case :gen_tcp.connect(~c"127.0.0.1", state.to, [:binary, active: :once]) do
      {:ok, server} ->
        :ok = :inet.setopts(client, active: :once)

        {:noreply,
         %{
           state
           | up: Map.put(state.up, client, server),
             down: Map.put(state.down, server, client)
         }}

      {:error, _why} ->
        :gen_tcp.close(client)
        {:noreply, state}
    end
  end

  def handle_info({:tcp, from, bytes}, state) do
    :inet.setopts(from, active: :once)

    case state do
      %{up: %{^from => to}, mute: false} ->
        :gen_tcp.send(to, bytes)

        n = byte_size(bytes)
        state = %{state | went_up: state.went_up + n}
        {:noreply, state |> went_up(:deaf_after, n) |> went_up(:mute_after, n)}

      %{down: %{^from => to}, deaf: false} ->
        :gen_tcp.send(to, bytes)
        {:noreply, state}

      _mute_deaf_or_cut ->
        {:noreply, state}
    end
  end

  def handle_info({:tcp_closed, socket}, state) do
    {a, up} = Map.pop(state.up, socket)
    {b, down} = Map.pop(state.down, socket)
    other = a || b
    if other, do: :gen_tcp.close(other)
    {:noreply, %{state | up: Map.delete(up, other), down: Map.delete(down, other)}}
  end

  def handle_info(_other, state), do: {:noreply, state}

  defp went_up(state, what, n) do
    case Map.fetch!(state, what) do
      nil -> state
      left when left > n -> %{state | what => left - n}
      _reached when what == :mute_after -> %{state | mute_after: nil, mute: true}
      _reached -> %{state | deaf_after: nil, deaf: true}
    end
  end

  defp cut_now(state) do
    Enum.each(state.up, fn {client, server} ->
      :gen_tcp.close(client)
      :gen_tcp.close(server)
    end)

    %{state | up: %{}, down: %{}, mute_after: nil, mute: false, deaf_after: nil, deaf: false}
  end
end

defmodule Tether.MoveExampleTest do
  @moduledoc """
  examples/move.ex, as docs/moving-a-folder.md tells it: a folder moves
  between two Tether peers over TLS on loopback and arrives whole. A
  move the link cut is carried on by the application, sending only what
  had not arrived; and whatever happens, the folder is in place whole or
  not there.
  """
  use ExUnit.Case, async: true
  @moduletag :capture_log

  import Tether.Test.Helpers

  alias Move.Files
  alias Tether.MoveExampleTest.Link
  alias Tether.Test.Listening

  @secret :crypto.strong_rand_bytes(32)

  # How long a test waits for the thing it waits for, on a machine busy
  # with every other test: none of these is a time anything should take.
  @wait 30_000

  @mb 1_000_000

  # A studio listening over TLS, and a laptop that dials it through a
  # `Link`. The test is the laptop's mover.
  defp pair(opts \\ []) do
    root = Path.join(private_dir(), "studio")
    File.mkdir_p!(root)
    unpacks = start_supervised!(Task.Supervisor)
    assigns = %{root: root, max_bytes: Keyword.get(opts, :max_bytes, 64 * @mb), unpacks: unpacks}

    {:ok, studio} =
      Tether.listen(
        protocol: "move",
        handler: Move.Studio,
        transport: :tls,
        secret: @secret,
        ip: "127.0.0.1",
        port: 0,
        authenticate: fn
          %{laptop: name} when is_binary(name) -> {:ok, name, assigns}
          _ -> {:error, :unauthorized}
        end
      )

    on_exit(fn -> Tether.stop(studio) end)
    link = start_supervised!({Link, to: Tether.address(studio)})

    {:ok, laptop} =
      Tether.connect(
        protocol: "move",
        handler: Move.Laptop,
        transport: :tls,
        secret: @secret,
        host: "127.0.0.1",
        port: Link.port(link),
        hello: %{laptop: "field"},
        assigns: %{mover: self()},
        backoff_ms: {20, 200}
      )

    on_exit(fn -> Tether.stop(laptop) end)
    wait_up(laptop, @wait)
    assert {:ok, %{link: :tls}} = Tether.info(laptop)
    %{laptop: laptop, link: link, root: root, studio: studio}
  end

  # A working folder: a little text, an empty file, a script that may be
  # run, a link, an empty folder, and rolls of `roll` bytes each that
  # don't compress. In the order they are sent, the rolls come last.
  defp album(rolls, roll) do
    dir = Path.join(private_dir(), "album")
    File.mkdir_p!(Path.join(dir, "raw/2024"))
    File.mkdir_p!(Path.join(dir, "out"))
    File.write!(Path.join(dir, "notes.txt"), String.duplicate("Crop the third one.\n", 50))
    File.write!(Path.join(dir, ".keep"), "")
    File.write!(Path.join(dir, "export.sh"), "#!/bin/sh\necho exporting\n")
    File.chmod!(Path.join(dir, "export.sh"), 0o755)
    File.ln_s!("raw/2024/roll-1.bin", Path.join(dir, "latest"))

    for n <- 1..rolls//1,
        do: File.write!(Path.join(dir, "raw/2024/roll-#{n}.bin"), :crypto.strong_rand_bytes(roll))

    dir
  end

  # Everything under `dir`: each name with what it is, and a file's mode
  # and bytes or a link's target.
  defp tree(dir, rel \\ "") do
    for name <- dir |> Path.join(rel) |> File.ls!() |> Enum.sort(),
        at = Path.join(rel, name),
        path = Path.join(dir, at),
        stat = File.lstat!(path),
        entry <-
          (case stat.type do
             :directory -> [{at, :dir} | tree(dir, at)]
             :regular -> [{at, Bitwise.band(stat.mode, 0o777), File.read!(path)}]
             :symlink -> [{at, :link, File.read_link!(path)}]
           end),
        do: entry
  end

  # What the studio keeps of `album` while it is on its way: the files
  # that arrived whole, and those still arriving.
  defp kept(root) do
    case File.ls(Path.join(root, ".album.moving")) do
      {:ok, names} -> Enum.split_with(names, &(not String.ends_with?(&1, ".part")))
      {:error, _none} -> {[], []}
    end
  end

  # A move of four rolls of 1 MB, cut once the three small files and two
  # of the rolls have arrived whole and some of the third roll is
  # written. Gives the folder.
  defp cut_mid_stream(%{laptop: laptop, link: link, root: root}) do
    folder = album(4, @mb)
    Link.mute_after(link, 2_500_000)

    cutter =
      Task.async(fn ->
        seen =
          eventually(
            fn ->
              with {[_, _, _, _, _], [arriving]} <- kept(root),
                   {:ok, %{size: size}} when size > 0 <-
                     File.stat(Path.join([root, ".album.moving", arriving])),
                   do: true,
                   else: (_ -> false)
            end,
            @wait
          )

        Link.cut(link)
        seen
      end)

    assert Move.push(laptop, folder, "album") == {:error, :disconnected}
    assert Task.await(cutter, @wait)

    # Nothing is in place: only what the studio keeps to carry on from.
    # The file that was half written is gone, and the whole ones stay.
    assert eventually(fn -> match?({[_, _, _, _, _], []}, kept(root)) end, @wait)
    assert File.ls!(root) == [".album.moving"]
    wait_up(laptop, @wait)
    folder
  end

  describe "a folder moves whole" do
    test "over TLS: the plan, one stream, the verdict; and the same name twice is refused" do
      %{laptop: laptop, root: root} = pair()
      folder = album(3, @mb)

      assert {:ok, moved} = Move.push(laptop, folder, "album")
      assert moved.bytes == Files.bytes(Files.list(folder))
      assert moved.sent == moved.bytes

      assert tree(Path.join(root, "album")) == tree(folder)
      assert Enum.sort(File.ls!(root)) == [".moved", "album"]
      assert Bitwise.band(File.stat!(Path.join(root, "album/export.sh")).mode, 0o111) == 0o111

      # What is there is asked for by its list's id; and nothing is
      # unpacked over a folder that is there.
      assert Move.placed?(laptop, "album", moved.id) == {:ok, true}
      assert Move.placed?(laptop, "album", :crypto.hash(:sha256, "another")) == {:ok, false}
      assert Move.push(laptop, folder, "album") == {:error, {:refused, :taken}}
      refute_received {:tether_stream, _, _}
    end

    test "two files with the same bytes are sent once and arrive as two" do
      %{laptop: laptop, root: root} = pair()
      folder = album(1, 100_000)
      File.cp!(Path.join(folder, "raw/2024/roll-1.bin"), Path.join(folder, "out/copy.bin"))

      assert {:ok, moved} = Move.push(laptop, folder, "album")
      assert moved.bytes - moved.sent == 100_000
      assert tree(Path.join(root, "album")) == tree(folder)
    end

    test "what the studio has no room for, or can't make sense of, is refused before a byte is sent" do
      %{laptop: laptop, root: root} = pair(max_bytes: 100_000)
      folder = album(1, 300_000)

      assert Move.push(laptop, folder, "album") == {:error, {:refused, :too_big}}
      assert Move.push(laptop, folder, "../album") == {:error, {:refused, :not_understood}}

      # A laptop that skips the plan and opens the stream anyway.
      for {open, why} <- [
            {{:move, "album", Files.list(folder)}, :too_big},
            {{:move, ".hidden", []}, :not_understood},
            {{:move, "album", [{:file, "../above", 0o644, 0, :crypto.hash(:sha256, "")}]},
             :not_understood}
          ] do
        assert {:error, {:refused, ^why}} = Tether.Stream.open(laptop, open)
      end

      assert File.ls!(root) == []
    end
  end

  describe "the link is cut mid-stream" do
    test "nothing is placed; the move made again sends only what had not arrived", ctx do
      ctx = Map.merge(ctx, pair())
      folder = cut_mid_stream(ctx)

      # Two rolls and the small files arrived whole. Two rolls are left.
      before = Link.went_up(ctx.link)
      assert {:ok, moved} = Move.push(ctx.laptop, folder, "album")
      assert moved.sent == 2 * @mb
      assert moved.bytes > 4 * @mb
      assert Link.went_up(ctx.link) - before < 2_200_000

      assert tree(Path.join(ctx.root, "album")) == tree(folder)
      assert Enum.sort(File.ls!(ctx.root)) == [".moved", "album"]
      assert Move.placed?(ctx.laptop, "album", moved.id) == {:ok, true}
    end

    test "a file changed on the laptop meanwhile is sent again, and the folder is the one listed now",
         ctx do
      ctx = Map.merge(ctx, pair())
      folder = cut_mid_stream(ctx)

      # One that had arrived whole is changed, and the notes grow.
      File.write!(Path.join(folder, "raw/2024/roll-1.bin"), :crypto.strong_rand_bytes(@mb))
      File.write!(Path.join(folder, "notes.txt"), "Crop the fourth one too.\n", [:append])
      notes = File.stat!(Path.join(folder, "notes.txt")).size

      # The roll that arrived and did not change is the only one not sent.
      assert {:ok, moved} = Move.push(ctx.laptop, folder, "album")
      assert moved.sent == 3 * @mb + notes

      assert tree(Path.join(ctx.root, "album")) == tree(folder)
      assert Enum.sort(File.ls!(ctx.root)) == [".moved", "album"]
    end
  end

  describe "the link is cut after the last byte, before the verdict" do
    # The studio hears the laptop and the laptop no longer hears the
    # studio: the files arrive and the folder is placed, the verdict is
    # lost, and then the link goes.
    #
    # The folder is small, 9 KB: bulk bytes are let out a little at a time
    # as the other side's pongs come back (streams.md, decision 4), and a
    # connection's first 16 KB need none.
    test "unknown, until the studio is asked" do
      %{laptop: laptop, link: link, root: root} = pair()
      folder = album(1, 8_000)
      Link.deaf_after(link, 4_000)

      cutter =
        Task.async(fn ->
          placed = eventually(fn -> File.dir?(Path.join(root, "album")) end, @wait)
          Link.cut(link)
          placed
        end)

      assert {:error, {:unknown, id}} = Move.push(laptop, folder, "album")
      assert Task.await(cutter, @wait)

      wait_up(laptop, @wait)
      assert Move.placed?(laptop, "album", id) == {:ok, true}
      assert tree(Path.join(root, "album")) == tree(folder)
    end
  end

  describe "a move is stopped" do
    test "a cancel resets the stream: the studio keeps nothing, and its handler is long gone",
         ctx do
      ctx = Map.merge(ctx, pair())
      folder = cut_mid_stream(ctx)

      # Waiting for the mover when its first bytes are ready to go.
      Move.cancel(self(), "album")
      assert Move.push(ctx.laptop, folder, "album") == {:error, :cancelled}

      # Not what had arrived before the cut either.
      assert eventually(fn -> File.ls!(ctx.root) == [] end, @wait)
      refute_received {:verdict, "album", _}

      # The handler gave the stream away and returned, so no handler was
      # running when the reset came, and none holds a stream's place.
      [{_id, peer}] = Listening.peers(ctx.studio)
      assert {:ok, %{streams: 0, streams_ending: 0}} = Tether.info(peer)

      # The connection is as good as before.
      assert {:ok, moved} = Move.push(ctx.laptop, folder, "album")
      assert moved.sent == moved.bytes
    end

    test "what the studio makes of a reset, of bytes that are not what was listed, and of a short stream" do
      %{laptop: laptop, root: root} = pair()
      sha = :crypto.hash(:sha256, "pictures")
      list = [{:file, "one", 0o644, 8, sha}]
      open = fn -> Tether.Stream.open(laptop, {:move, "album", list}) end

      assert {:ok, stream} = open.()
      :ok = Tether.Stream.reset(stream, :cancelled)
      assert_receive {:verdict, "album", {:not_placed, :cancelled}}, @wait

      for {bytes, why} <- [
            {[sha, "pictured"], :not_what_was_listed},
            {[:crypto.hash(:sha256, "another"), "pictures"], :not_listed},
            {[sha, "pict"], :cut_short},
            {[], :incomplete}
          ] do
        assert {:ok, stream} = open.()
        :ok = Tether.Stream.send(stream, bytes)
        :ok = Tether.Stream.close(stream)
        assert_receive {:verdict, "album", {:not_placed, ^why}}, @wait
      end

      # None of it is kept as a file that arrived whole, and nothing is placed.
      assert eventually(fn -> kept(root) == {[], []} end, @wait)
      refute File.exists?(Path.join(root, "album"))

      assert {:ok, stream} = open.()
      :ok = Tether.Stream.send(stream, [sha, "pictures"])
      :ok = Tether.Stream.close(stream)
      assert_receive {:verdict, "album", {:placed, id}}, @wait
      assert id == Files.id(list)
      assert File.read!(Path.join(root, "album/one")) == "pictures"
    end

    test "the hidden folders of moves nobody carried on are swept by age" do
      root = private_dir()

      for name <- [".album.moving", ".album.placing-0123456789ab", ".moved", "album"],
          do: File.mkdir_p!(Path.join(root, name))

      assert Move.Studio.sweep(root, 3_600) == :ok
      assert length(File.ls!(root)) == 4

      assert Move.Studio.sweep(root, -1) == :ok
      assert Enum.sort(File.ls!(root)) == [".moved", "album"]
    end
  end

  describe "a list from the other side" do
    test "is what a folder's own list is" do
      assert Files.ok?(Files.list(album(1, 10)))
      assert Files.ok?([])
    end

    test "is refused a name that leaves the folder, comes twice, or goes through a link" do
      sha = :crypto.hash(:sha256, "")
      file = &{:file, &1, 0o644, 0, sha}

      for bad <- [
            [file.("../above")],
            [file.("/tmp/above")],
            [{:dir, "a/.."}],
            [file.("unmade/inside")],
            [{:link, "out", "/tmp"}, file.("out/above")],
            [file.("out"), file.("out/inside")],
            [file.("twice"), file.("twice")],
            [{:dir, "twice"}, {:link, "twice", "x"}],
            [{:file, "short", 0o644, 0, "not a hash"}],
            [{:file, "less", 0o644, -1, sha}],
            [{:link, "nowhere", ""}],
            [{:socket, "s"}],
            [:nonsense],
            %{not: "a list"}
          ] do
        refute Files.ok?(bad), inspect(bad)
      end
    end

    test "has one id for the same folder, and another when anything in it differs" do
      folder = album(1, 10)
      list = Files.list(folder)
      assert Files.id(list) == Files.id(Files.list(folder))

      File.chmod!(Path.join(folder, "notes.txt"), 0o600)
      refute Files.id(Files.list(folder)) == Files.id(list)
    end
  end
end
