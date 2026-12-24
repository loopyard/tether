# A laptop moves a folder to the studio's machine, in one script.
#
#     elixir examples/move.exs
#
# Both ends run here, over TLS on loopback. The code that does the work
# is examples/move.ex, and docs/moving-a-folder.md walks through it.

Mix.install([{:tether, path: Path.expand("..", __DIR__)}])
Code.require_file("move.ex", __DIR__)

# Somewhere to work: the laptop's folder, and the studio's disk.
work = Path.join(System.tmp_dir!(), "tether-move-#{System.unique_integer([:positive])}")
album = Path.join(work, "laptop/album")
root = Path.join(work, "studio")
File.mkdir_p!(Path.join(album, "raw"))
File.mkdir_p!(root)
File.write!(Path.join(album, "notes.txt"), String.duplicate("Crop the third one.\n", 2_000))
File.write!(Path.join(album, "raw/roll.bin"), :crypto.strong_rand_bytes(8_000_000))
File.ln_s!("raw/roll.bin", Path.join(album, "latest"))

System.put_env("MOVE_SECRET", Base.encode64(:crypto.strong_rand_bytes(32)))

# The studio: whatever a stopped run left is swept, then the supervisor
# its unpacks run under, and the listener.
:ok = Move.Studio.sweep(root)

{:ok, _studio} =
  Supervisor.start_link(
    [
      {Task.Supervisor, name: Move.Unpacks},
      {Tether.Listener,
       name: Move.Laptops,
       protocol: "move",
       versions: [1],
       handler: Move.Studio,
       port: 4200,
       ip: "127.0.0.1",
       secret: {System, :fetch_env!, ["MOVE_SECRET"]},
       authenticate: fn
         %{laptop: name} when is_binary(name) and byte_size(name) <= 32 ->
           {:ok, name,
            %{root: root, max_bytes: 1_000_000_000, unpacks: Move.Unpacks, listener: Move.Laptops}}

         _ ->
           {:error, :unauthorized}
       end}
    ],
    strategy: :one_for_one
  )

# The laptop: one client. This process moves the folders, so it is the
# one verdicts are passed to.
{:ok, _laptop} =
  Supervisor.start_link(
    [
      {Tether.Client,
       name: Move.Studio.Link,
       protocol: "move",
       versions: [1],
       handler: Move.Laptop,
       host: "127.0.0.1",
       port: 4200,
       secret: {System, :fetch_env!, ["MOVE_SECRET"]},
       hello: %{laptop: "field"},
       assigns: %{mover: self()}}
    ],
    strategy: :one_for_one
  )

studio = Tether.watch(Move.Studio.Link)

receive do
  {:tether, ^studio, :down} -> receive do: ({:tether, ^studio, :up} -> :ok)
  {:tether, ^studio, :up} -> :ok
end

Tether.unwatch(studio)

%{files: files, bytes: bytes} = Move.Folder.survey(album)
IO.puts("laptop: album holds #{files} files, #{bytes} bytes")

{:ok, sent} = Move.push(Move.Studio.Link, album, "album")
IO.puts("laptop: moved, #{sent.files} files, #{sent.bytes} bytes")
IO.puts("studio: #{inspect(Enum.sort(File.ls!(Path.join(root, "album"))))}")

IO.puts("laptop: the same name again: #{inspect(Move.push(Move.Studio.Link, album, "album"))}")

IO.puts("laptop: is it in place? #{inspect(Move.placed?(Move.Studio.Link, "album", sent.sha))}")

File.rm_rf!(work)
