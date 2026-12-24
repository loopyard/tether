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
  link cut for a moment is carried on over; and when it stays away, the
  plan is refused or the move cancelled, the receiving side's folder is
  as it was.
  """
  use ExUnit.Case, async: true
  @moduletag :capture_log

  import Tether.Test.Helpers

  alias Move.{Folder, Pack}
  alias Tether.MoveExampleTest.Link

  @secret :crypto.strong_rand_bytes(32)

  # How long a test waits for the thing it waits for, on a machine busy
  # with every other test: none of these is a time anything should take.
  @wait 30_000

  # A studio listening over TLS, and a laptop that dials it through a
  # `Link`. The test is the laptop's mover. Gives the laptop's client, the
  # link, and the folder the studio places parts in.
  defp pair(opts \\ []) do
    root = Path.join(private_dir(), "studio")
    File.mkdir_p!(root)
    unpacks = start_supervised!(Task.Supervisor)
    name = :"studio-#{System.unique_integer([:positive])}"

    assigns = %{
      root: root,
      max_bytes: Keyword.get(opts, :max_bytes, 64_000_000),
      unpacks: unpacks,
      listener: name
    }

    {:ok, studio} =
      Tether.listen(
        name: name,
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
    {laptop, link, root}
  end

  # A working folder: text, an empty file, a script that may be run, a
  # link, an empty folder, and `raw` bytes that don't compress.
  defp album(raw) do
    dir = Path.join(private_dir(), "album")
    File.mkdir_p!(Path.join(dir, "raw/2024"))
    File.mkdir_p!(Path.join(dir, "out"))
    File.write!(Path.join(dir, "notes.txt"), String.duplicate("Crop the third one.\n", 500))
    File.write!(Path.join(dir, ".keep"), "")
    File.write!(Path.join(dir, "raw/2024/roll.bin"), :crypto.strong_rand_bytes(raw))
    File.write!(Path.join(dir, "export.sh"), "#!/bin/sh\necho exporting\n")
    File.chmod!(Path.join(dir, "export.sh"), 0o755)
    File.ln_s!("raw/2024/roll.bin", Path.join(dir, "latest"))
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

  # A pack of `folder` in memory, and the same read back piece by piece.
  defp packed(folder) do
    {:ok, pieces} = Agent.start_link(fn -> [] end)
    {:ok, sent, tail} = Folder.pack(folder, &Agent.update(pieces, fn had -> [&1 | had] end))
    bytes = IO.iodata_to_binary([Enum.reverse(Agent.get(pieces, & &1)), tail])
    Agent.stop(pieces)
    {sent, bytes}
  end

  defp unpack(bytes, max \\ 64_000_000) do
    into = Path.join(private_dir(), "into")
    File.mkdir_p!(into)

    {:ok, left} =
      Agent.start_link(fn -> for <<piece::binary-size(1_000) <- bytes>>, do: piece end)

    rest =
      binary_part(
        bytes,
        byte_size(bytes) - rem(byte_size(bytes), 1_000),
        rem(byte_size(bytes), 1_000)
      )

    Agent.update(left, &(&1 ++ [rest]))

    input = fn ->
      Agent.get_and_update(left, fn
        [] -> {:eof, []}
        [piece | more] -> {{:ok, piece}, more}
      end)
    end

    {Folder.unpack(input, into, max), into}
  end

  describe "a folder moves whole" do
    test "over TLS: the plan, one stream, the verdict; and the same name twice is refused" do
      {laptop, _link, root} = pair()
      folder = album(3_000_000)

      assert {:ok, sent} = Move.push(laptop, folder, "album")
      assert %{files: 5, bytes: bytes} = sent
      assert Folder.survey(folder) == %{files: 5, bytes: bytes}

      assert tree(Path.join(root, "album")) == tree(folder)
      assert Enum.sort(File.ls!(root)) == [".moved", "album"]
      assert Bitwise.band(File.stat!(Path.join(root, "album/export.sh")).mode, 0o111) == 0o111

      # What is there is asked for by its hash; and nothing is unpacked
      # over a folder that is there.
      assert Move.placed?(laptop, "album", sent.sha) == {:ok, true}
      assert Move.placed?(laptop, "album", :crypto.hash(:sha256, "another")) == {:ok, false}
      assert Move.push(laptop, folder, "album") == {:error, {:refused, :taken}}
      refute_received {:tether_stream, _, _}
    end

    test "a part the studio has no room for is refused by the plan, and stopped without one" do
      {laptop, _link, root} = pair(max_bytes: 100_000)
      folder = album(300_000)

      assert Move.push(laptop, folder, "album") == {:error, {:refused, :too_big}}
      assert Move.push(laptop, folder, "../album") == {:error, {:refused, :bad_name}}

      # A laptop that skips the plan and opens the stream anyway.
      assert {:ok, stream} = Tether.Stream.open(laptop, {:move, "album"})
      _ = Folder.pack(folder, &Tether.Stream.send(stream, &1))
      assert_receive {:verdict, "album", {:not_placed, :too_big}}, 5_000
      assert eventually(fn -> File.ls!(root) == [] end, @wait)

      assert {:error, {:refused, :bad_name}} = Tether.Stream.open(laptop, {:move, ".hidden"})
    end
  end

  # Waits until the studio has written some of the big file into its
  # hidden folder, does `then` to the link, and gives what the studio's
  # folder held at that moment.
  defp once_half_written(root, then) do
    Task.async(fn ->
      written =
        eventually(
          fn ->
            case Path.wildcard(Path.join(root, ".album.moving-*/raw/2024/roll.bin"),
                   match_dot: true
                 ) do
              [half] -> File.stat!(half).size > 0 and File.ls!(root)
              [] -> false
            end
          end,
          @wait
        )

      then.()
      written
    end)
  end

  describe "the link is cut mid-stream" do
    test "and is back soon: the stream carries on, and the folder arrives whole" do
      {laptop, link, root} = pair()
      folder = album(6_000_000)

      # Half of the pack crosses and no more. Once the studio has written
      # some of it, the link is cut. The client dials again by itself.
      before = Link.went_up(link)
      Link.mute_after(link, 3_000_000)
      cutter = once_half_written(root, fn -> Link.cut(link) end)

      assert {:ok, sent} = Move.push(laptop, folder, "album", resume: 30_000)
      assert [".album.moving-" <> _] = Task.await(cutter, @wait)

      assert tree(Path.join(root, "album")) == tree(folder)
      assert Enum.sort(File.ls!(root)) == [".moved", "album"]
      assert Move.placed?(laptop, "album", sent.sha) == {:ok, true}

      # It carried on and did not start again: a second start would have
      # put the first half through the link twice, 9 MB and more.
      assert Link.went_up(link) - before < 7_500_000
      refute_received {:tether_stream, _, _}
    end

    test "and stays away longer than the stream waits: the laptop is told, and nothing is placed" do
      {laptop, link, root} = pair()
      folder = album(4_000_000)

      Link.mute_after(link, 1_500_000)
      cutter = once_half_written(root, fn -> Link.down(link) end)

      assert Move.push(laptop, folder, "album", resume: 300) == {:error, :disconnected}
      assert [".album.moving-" <> _] = Task.await(cutter, @wait)

      # Not the folder, not half of it, not the hidden folder it was
      # being written into.
      assert eventually(fn -> File.ls!(root) == [] end, @wait)

      # The same move, made again once the link is back, arrives whole.
      Link.up(link)
      wait_up(laptop, @wait)
      assert {:ok, _sent} = Move.push(laptop, folder, "album")
      assert tree(Path.join(root, "album")) == tree(folder)
    end

    test "on a stream that does not wait: told at once, nothing placed, and made again" do
      {laptop, link, root} = pair()
      folder = album(4_000_000)

      Link.mute_after(link, 1_500_000)
      cutter = once_half_written(root, fn -> Link.cut(link) end)

      assert Move.push(laptop, folder, "album", resume: 0) == {:error, :disconnected}
      assert [".album.moving-" <> _] = Task.await(cutter, @wait)
      assert eventually(fn -> File.ls!(root) == [] end, @wait)

      wait_up(laptop, @wait)
      assert {:ok, _sent} = Move.push(laptop, folder, "album", resume: 0)
      assert tree(Path.join(root, "album")) == tree(folder)
    end
  end

  describe "the link is cut after the last byte, before the verdict" do
    # The studio hears the laptop and the laptop no longer hears the
    # studio: the pack arrives and is placed, the verdict is lost, and
    # then the link goes.
    #
    # The pack is small, 8 KB: bulk bytes are let out a little at a time
    # as the other side's pongs come back (streams.md, decision 4), and a
    # connection's first 16 KB need none.
    defp lose_the_verdict(link, root) do
      Link.deaf_after(link, 3_000)

      Task.async(fn ->
        placed = eventually(fn -> File.dir?(Path.join(root, "album")) end, @wait)
        Link.cut(link)
        placed
      end)
    end

    test "a stream that waits carries on to its end, and the laptop asks by itself" do
      {laptop, link, root} = pair()
      folder = album(8_000)
      cutter = lose_the_verdict(link, root)

      assert {:ok, sent} = Move.push(laptop, folder, "album")
      assert Task.await(cutter, @wait)
      assert Move.placed?(laptop, "album", sent.sha) == {:ok, true}
      assert tree(Path.join(root, "album")) == tree(folder)
    end

    test "a stream that does not wait: unknown, until the studio is asked" do
      {laptop, link, root} = pair()
      folder = album(8_000)
      cutter = lose_the_verdict(link, root)

      assert {:error, {:unknown, sha}} = Move.push(laptop, folder, "album", resume: 0)
      assert Task.await(cutter, @wait)

      wait_up(laptop, @wait)
      assert Move.placed?(laptop, "album", sha) == {:ok, true}
      assert tree(Path.join(root, "album")) == tree(folder)
    end
  end

  describe "a move is stopped" do
    test "a cancel resets the stream: the studio lets go and says so" do
      {laptop, _link, root} = pair()
      folder = album(2_000_000)

      # Waiting for the mover when its first bytes are ready to go.
      Move.cancel(self(), "album")
      assert Move.push(laptop, folder, "album") == {:error, :cancelled}

      assert eventually(fn -> File.ls!(root) == [] end, @wait)
      refute_received {:verdict, "album", _}

      # What the studio makes of a reset, seen without `push/4` in between.
      assert {:ok, stream} = Tether.Stream.open(laptop, {:move, "album"})
      :ok = Tether.Stream.reset(stream, :cancelled)
      assert_receive {:verdict, "album", {:not_placed, :cancelled}}, 5_000
      assert eventually(fn -> File.ls!(root) == [] end, @wait)

      # The connection is as good as before.
      assert {:ok, _sent} = Move.push(laptop, folder, "album")
    end

    test "what a stopped program left behind is swept before the listener starts" do
      root = private_dir()
      File.mkdir_p!(Path.join(root, ".album.moving-0123456789ab/raw"))
      File.mkdir_p!(Path.join(root, ".moved"))
      File.mkdir_p!(Path.join(root, "album"))

      assert Move.Studio.sweep(root) == :ok
      assert Enum.sort(File.ls!(root)) == [".moved", "album"]
    end
  end

  describe "a pack, without a connection" do
    test "unpacks to the folder it was made from" do
      folder = album(100_000)
      {sent, bytes} = packed(folder)

      assert {{:ok, ^sent}, into} = unpack(bytes)
      assert tree(into) == tree(folder)
    end

    test "is not taken for whole when it is cut short, changed, too big or followed by more" do
      {_sent, bytes} = packed(album(100_000))

      assert {{:error, :cut_short}, _} = unpack(binary_part(bytes, 0, byte_size(bytes) - 40))
      assert {{:error, :cut_short}, _} = unpack(binary_part(bytes, 0, 50_000))
      assert {{:error, :too_big}, _} = unpack(bytes, 50_000)
      assert {{:error, :not_a_pack}, _} = unpack(bytes <> "more")
      assert {{:error, :not_a_pack}, _} = unpack("FOLDER1\nnot deflated")

      # One byte of a file's, changed on the way: where zlib does not
      # notice, the hash at the end does.
      <<before::binary-size(60_000), byte, rest::binary>> = bytes

      assert {{:error, why}, _} = unpack(<<before::binary, Bitwise.bxor(byte, 1), rest::binary>>)
      assert why in [:not_a_pack, :not_what_was_sent]
    end

    test "is refused a name that leaves the folder, comes twice, or goes through a link" do
      sha = :crypto.hash(:sha256, "")
      pack = fn entries -> :zlib.compress([Pack.magic(), entries, Pack.finish(0, 0, sha)]) end

      for {entries, why} <- [
            {Pack.file("../above", 0o644, 0), :bad_name},
            {Pack.file("/tmp/above", 0o644, 0), :bad_name},
            {Pack.dir("a/.."), :bad_name},
            {Pack.file("unmade/inside", 0o644, 0), :bad_name},
            {[Pack.link("out", "/tmp"), Pack.file("out/above", 0o644, 0)], :bad_name},
            {[Pack.file("twice", 0o644, 0), Pack.file("twice", 0o644, 0)], :not_a_pack},
            {[Pack.dir("twice"), Pack.dir("twice")], :not_a_pack}
          ] do
        assert {{:error, ^why}, _into} = unpack(pack.(entries))
      end

      # The end has to say what came: these are whole, and their counts are wrong.
      assert {{:error, :not_what_was_sent}, _} = unpack(pack.(Pack.file("one", 0o644, 0)))
      assert {{:error, :not_a_pack}, _} = unpack(:zlib.compress(Pack.finish(0, 0, sha)))
    end
  end
end
