defmodule Tether.RevisionsTest do
  @moduledoc """
  Every revision of the wire this build speaks, byte for byte (#95).

  Peers are upgraded one at a time, so a build speaks the revision before
  its newest too, and the two pick the highest both speak. That only
  keeps an older peer working if a revision, once shipped, never changes:
  a frame that moved under the same number reads as the old one to a
  peer that still speaks it, and fails in ways nobody is told about. That
  happened once (#95).

  So each revision's frames are written down in `test/revisions/N.txt`,
  as the real code makes them: the handshake from `Tether.Handshake`'s
  own client and server, everything after it from `Tether.Peer.Core` and
  the writer. A change that alters any of them fails here. The way out is
  a new revision, with a file of its own, never an edit of a file that
  exists.

  What is random in a frame (a nonce, a proof) is written as zeros; the
  proofs' bytes are pinned by `formal/handshake/vectors.json`
  (`test/handshake_model_test.exs`). A new revision's file is written
  once, by `WRITE_REVISION=N mix test test/revisions_test.exs`, and only
  if it is not there.
  """
  use ExUnit.Case, async: true

  alias Tether.{Codec, Handshake, Transport}
  alias Tether.Peer.{Core, Writer}
  alias Tether.Test.ScriptedLink

  @dir Path.expand("revisions", __DIR__)
  @secret String.duplicate("k", 32)

  test "each revision this build speaks makes the frames it made when it was written down" do
    for revision <- Handshake.revisions() do
      path = Path.join(@dir, "#{revision}.txt")
      made = frames(revision)

      if System.get_env("WRITE_REVISION") == "#{revision}" and not File.exists?(path),
        do: File.write!(path, written(revision, made))

      assert File.exists?(path),
             "revision #{revision} has no #{Path.relative_to_cwd(path)}: write it once with " <>
               "WRITE_REVISION=#{revision} mix test test/revisions_test.exs, and read it"

      pinned = read(path)

      for {name, bytes} <- made do
        assert Map.has_key?(pinned, name),
               "revision #{revision} makes a frame, #{name}, that #{Path.basename(path)} " <>
                 "doesn't have. A frame added is a wire change: it is a new revision"

        assert hex(bytes) == pinned[name],
               "revision #{revision}'s #{name} is not what it was:\n  now    #{hex(bytes)}\n" <>
                 "  pinned #{pinned[name]}\nA peer on revision #{revision} would misread it. " <>
                 "Put it back, or make the change a new revision (docs/evolving.md)"
      end

      for name <- Map.keys(pinned) -- Enum.map(made, &elem(&1, 0)) do
        flunk("revision #{revision} no longer makes #{name}: a peer on it still may")
      end
    end
  end

  test "a build speaks its newest revision and the one before it" do
    written =
      for file <- File.ls!(@dir),
          [n] = Regex.run(~r/^(\d+)\.txt$/, file, capture: :all_but_first),
          do: String.to_integer(n)

    newest = Enum.sort(written) |> Enum.take(-2)

    assert Enum.take(Handshake.revisions(), -length(newest)) == newest,
           "this build speaks #{inspect(Handshake.revisions())}; a peer one release behind " <>
             "speaks #{inspect(newest)}, and must still connect"
  end

  # ---- what a revision says, made by the code ----

  # [{name, bytes}], in the order made.
  defp frames(revision), do: handshake(revision) ++ connection(revision)

  defp handshake(revision) do
    {ok, said} = pair(client(revision), server(revision))
    {{:ok, client_done}, {:ok, _server_done}} = ok
    [hello, proof] = said.client
    [welcome, ready] = said.server

    {_, refused_handshake} = pair(client([revision + 1_000]), server(revision))
    {_, no_version} = pair(client(revision, versions: [2]), server(revision))
    {_, wrong_protocol} = pair(client(revision, protocol: "other"), server(revision))

    {_, not_allowed} =
      pair(client(revision), server(revision, authenticate: {:error, :not_allowed}))

    {_, replaced} = pair(client(revision), server(revision, admit: {:error, :replaced}))

    [
      {"hello", zero(hello, [5])},
      {"welcome", zero(welcome, [7, 8])},
      {"proof", zero(proof, [1])},
      {"ready", zero(ready, [2])},
      {"refused.handshake", only(refused_handshake.server)},
      {"refused.no_common_version", only(no_version.server)},
      {"refused.wrong_protocol", only(wrong_protocol.server)},
      {"refused.not_allowed", List.last(not_allowed.server)},
      {"refused.replaced", zero(List.last(replaced.server), [2])},
      {"replaced",
       zero(Codec.encode(Handshake.replaced_frame(@secret, client_done.transcript)), [1])}
    ]
  end

  defp only([frame]), do: frame

  # A frame with the fields at `at` (from 0, the tag) made zeros: what is
  # random in it, a nonce or a proof.
  defp zero(frame, at) do
    {:ok, term} = Codec.decode(frame)

    at
    |> Enum.reduce(term, fn i, t -> put_elem(t, i, :binary.copy(<<0>>, byte_size(elem(t, i)))) end)
    |> Codec.encode()
  end

  defp client(revision, opts \\ [])
  defp client(revision, opts) when is_integer(revision), do: client([revision], opts)

  defp client(revisions, opts) do
    opts =
      Keyword.merge(
        [secret: @secret, protocol: "golden", versions: [1], connect_timeout: 2_000],
        opts
      )

    fn t -> Handshake.client(t, opts, %{"id" => "c"}, :binary.copy(<<0x44>>, 16), revisions) end
  end

  defp server(revision, opts \\ []) do
    {authenticate, opts} = Keyword.pop(opts, :authenticate, :ok)
    {admit, opts} = Keyword.pop(opts, :admit, :ok)
    opts = Keyword.merge([secret: @secret, protocol: "golden", versions: [1]], opts)

    callbacks = %{
      authenticate: fn hello ->
        if authenticate == :ok, do: {:ok, hello["id"], %{}}, else: authenticate
      end,
      admit: fn _id, _instance -> admit end
    }

    fn t ->
      result = Handshake.server(t, opts, %{"site" => "s"}, callbacks, [revision])
      with {:refuse, frame, _} <- result, do: Transport.send(t, Codec.encode(frame))
      result
    end
  end

  # The two at each other over a link with no socket: both results, and
  # the frames each side wrote, as bytes.
  defp pair(client, server) do
    tap = self()
    cin = make_ref()
    sin = make_ref()

    side = fn fun ->
      Task.async(fn ->
        receive do
          {:socket, socket} ->
            fun.(%Transport{mod: ScriptedLink, kind: ScriptedLink, socket: socket})
        end
      end)
    end

    c = side.(client)
    s = side.(server)
    send(c.pid, {:socket, %{to: s.pid, out: sin, in: cin, tap: tap, side: :client, binding: ""}})
    send(s.pid, {:socket, %{to: c.pid, out: cin, in: sin, tap: tap, side: :server, binding: ""}})
    results = {Task.await(c, 30_000), Task.await(s, 30_000)}
    {results, tapped(%{client: [], server: []})}
  end

  defp tapped(acc) do
    receive do
      {:tap, side, bytes} -> tapped(Map.update!(acc, side, &(&1 ++ [bytes])))
    after
      0 -> acc
    end
  end

  # Everything after the handshake, each way, as the core and the writer
  # make it.
  defp connection(revision) do
    done = %{
      version: 1,
      their_hello: %{},
      window: {1_000, 16_777_216},
      revision: revision,
      max_frame_bytes: 1_048_576,
      id: "c",
      assigns: %{}
    }

    small = Codec.encode({:echo, "hi"})
    big = :binary.copy(<<7>>, 100_000)

    {client, said} =
      go(core(:client), [:start, {:connected, done}, {:armed, 0}])

    {client, calls} =
      go(client, [
        {:request, {self(), :a}, {:call, small, 5_000}, 0},
        {:request, {self(), :b}, {:call, big, 5_000}, 0},
        {:call_timeout, 0},
        {:request, {self(), :c}, {:cast, Codec.encode({:note, 7}), 5_000}, 0},
        {:request, {self(), :d}, {:cast, big, 5_000}, 0}
      ])

    {client, beat} = go(client, [{:heartbeat, 15_000}])

    {server, _} =
      go(core(:server), [
        :start,
        {:accepted, :link},
        {:handshaken, {:ok, done}},
        {:armed, 0},
        {:data, Codec.encode(:here), 0},
        {:registered, :ok, 0}
      ])

    {server, answers} =
      go(server, [
        {:data, Codec.encode({:call, 0, small, 5_000}), 0},
        {:data, Codec.encode({:call, 1, small, 5_000}), 0},
        {:data, Codec.encode({:call, 2, small, 5_000}), 0}
      ])

    handlers = for {:start_handler, handler, _ref, _name, _bytes} <- answers, do: handler

    {server, replies} =
      go(server, [
        {:answer, Enum.at(handlers, 0), {:reply, 0, small}, nil},
        {:answer, Enum.at(handlers, 1), {:reply, 1, big}, nil},
        {:answer, Enum.at(handlers, 2), {:fail, 2, :raised}, nil},
        {:data, Codec.encode({:cast, 1, Codec.encode({:note, 7})}), 0},
        {:handled, 1, nil},
        {:data, Codec.encode({:ping, 1, 0}), 0}
      ])

    sent(said ++ calls ++ beat ++ replies ++ streams(revision, client, server)) ++
      [{"part", Writer.part_head(3) <> <<1, 2, 3>>}]
  end

  # Revision 6 on: a stream the client opens and the server accepts,
  # bytes, credit, an end and a reset on it, and one refused.
  defp streams(revision, _client, _server) when revision < 6, do: []

  defp streams(revision, client, server) do
    open = Codec.encode({:file, "a"})

    {client, opened} =
      go(client, [{:request, {self(), :e}, {:stream_open, open, 5_000}, 0}])

    {server, accepted} =
      go(server, [
        {:data, Codec.encode({:open, 1, open, 4}), 0},
        {:stream_decided, 1, 1, {:accept, self()}}
      ])

    {server, refused} =
      go(server, [
        {:data, Codec.encode({:open, 3, open, 4}), 0},
        {:stream_decided, 1, 3, {:refuse, Codec.encode(:busy)}}
      ])

    {_client, sending} =
      go(client, [
        {:data, Codec.encode({:accept, 1, 4}), 0},
        {:request, {self(), :f}, {:stream_send, 1, 1, "abc", 5_000}, 0},
        {:request, {self(), :g}, {:stream_close, 1, 1}, 0}
      ])

    {_server, reading} =
      go(server, [
        {:data, Codec.encode({:bytes, 1, "abc"}), 0},
        {:request, {self(), :h}, {:stream_recv, 1, 1, 5_000}, 0},
        {:request, {self(), :i}, {:stream_reset, 1, 1, Codec.encode(:enough)}, 0}
      ])

    opened ++ accepted ++ refused ++ sending ++ reading ++ kept(revision, client)
  end

  # Revision 7 on: a stream that is to outlive its connection, and the
  # next leg of one.
  defp kept(revision, _client) when revision < 7, do: []

  defp kept(_revision, client) do
    {key, hello} = {:binary.copy(<<0x55>>, 16), :binary.copy(<<0x66>>, 24)}
    open = Codec.encode({:file, "a"})
    client = %{client | streams: Tether.Streams.new(:client, 2, 4)}

    {client, keep} =
      go(client, [{:request, {self(), :j}, {:stream_keep, open, key, hello, 5_000}, 0}])

    {_client, resume} =
      go(client, [{:request, {self(), :k}, {:stream_resume, open, key, hello, 5_000}, 0}])

    keep ++ resume
  end

  # The first frame of each kind, named by its tag (and `.parts` for one
  # whose message follows in parts).
  defp sent(effects) do
    effects
    |> Enum.flat_map(fn
      {:send, envelope, bytes} -> [{name(envelope), bytes}]
      {:send_parts, envelope, bytes, _message} -> [{name(envelope) <> ".parts", bytes}]
      {:send_stream, _id, data, _size} -> [lane(IO.iodata_to_binary(data))]
      _ -> []
    end)
    |> Enum.uniq_by(&elem(&1, 0))
  end

  defp lane(bytes) do
    {:ok, envelope} = Codec.decode(bytes)
    {name(envelope), bytes}
  end

  defp name(tag) when is_atom(tag), do: Atom.to_string(tag)
  defp name(envelope), do: envelope |> elem(0) |> Atom.to_string()

  defp core(role) do
    Core.new(%{
      role: role,
      name: "golden",
      handler: :a_handler,
      assigns: %{},
      now: 0,
      rand: :rand.seed_s(:exsss, {1, 2, 3}),
      max_waiting: 10,
      max_calls: 10,
      max_call_bytes: 16_777_216,
      max_casts: 1_000,
      max_cast_bytes: 16_777_216,
      max_send_queue: 16_777_216,
      call_timeout: 60_000,
      cast_timeout: 60_000,
      heartbeat: 15_000,
      dead_after: 45_000,
      backoff: {100, 1_000},
      shutdown_grace: 5_000,
      handshake_timeout: 10_000,
      linger: 1_000,
      flush: 500,
      big_frame: 65_536,
      max_frame: 1_048_576,
      max_streams: 1,
      stream_window: 4
    })
  end

  defp go(core, events) do
    Enum.reduce(events, {core, []}, fn event, {core, done} ->
      {core, effects} = Core.handle(core, event)
      {core, done ++ effects}
    end)
  end

  # ---- the files ----

  defp written(revision, made) do
    "# Tether wire revision #{revision}, as the code made it when this was written.\n" <>
      "# Never edit a line: a change to any of these is a new revision (test/revisions_test.exs).\n" <>
      Enum.map_join(made, "", fn {name, bytes} -> "#{name} #{hex(bytes)}\n" end)
  end

  defp read(path) do
    for line <- String.split(File.read!(path), "\n", trim: true),
        not String.starts_with?(line, "#"),
        [name, hex] = String.split(line, " "),
        into: %{},
        do: {name, hex}
  end

  defp hex(bytes), do: Base.encode16(bytes, case: :lower)
end
