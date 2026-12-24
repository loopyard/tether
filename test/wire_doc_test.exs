defmodule Tether.WireDocTest.Link do
  @moduledoc false
  # A link with no socket: each frame sent goes to `to` as {:wire, side,
  # bytes}, and to `tap` too when there is one. recv takes the other
  # side's.
  @behaviour Tether.Transport

  @impl true
  def connect(_host, _port, _opts, _timeout), do: {:error, :scripted}
  @impl true
  def listen(_port, _opts), do: {:error, :scripted}
  @impl true
  def accept(_listen, _timeout), do: {:error, :scripted}

  @impl true
  def send(s, data) do
    bytes = IO.iodata_to_binary(data)
    Kernel.send(s.to, {:wire, s.side, bytes})
    if s.tap, do: Kernel.send(s.tap, {:tap, s.side, bytes})
    :ok
  end

  @impl true
  def recv(s, timeout) do
    other = if s.side == :client, do: :server, else: :client

    receive do
      {:wire, ^other, bytes} -> {:ok, bytes}
    after
      timeout -> {:error, :timeout}
    end
  end

  @impl true
  def close(_s), do: :ok
  @impl true
  def next(_s), do: :ok
  @impl true
  def give(_s, _pid), do: :ok
  @impl true
  def cap(_s, _size), do: :ok
  @impl true
  def port(_s), do: {:error, :scripted}
  @impl true
  def binding(s), do: s.binding
  @impl true
  def identity(_s), do: %{certificate: nil}
  @impl true
  def classify(_s, _message), do: :other
  @impl true
  def private!(_where, _opts, _role), do: :ok
end

defmodule Tether.WireDocTest do
  @moduledoc """
  docs/wire.md against the code. Every ```vector block on the page is
  computed here from the real code, every frame in its tables is made or
  taken by the real handshake and `Tether.Peer.Core`, and the reasons
  it lists are the ones the code gives. When the wire changes, this fails
  until the page does too.
  """
  use ExUnit.Case, async: true

  @moduletag :capture_log

  alias Tether.{Canonical, Codec, Handshake, Transport}
  alias Tether.Peer.Core
  alias Tether.WireDocTest.Link

  @root Path.expand("..", __DIR__)
  @page Path.join(@root, "docs/wire.md")
  @core Path.join(@root, "lib/tether/peer/core.ex")
  @json Path.join(@root, "formal/handshake/vectors.json")
  @external_resource @page

  @secret String.duplicate("k", 32)

  defp page, do: File.read!(@page)
  defp hex(bytes), do: Base.encode16(bytes, case: :lower)
  defp unhex(text), do: Base.decode16!(text, case: :lower)

  # ```vector name ... ``` blocks: name => value, whitespace removed.
  defp vectors do
    for [_, name, value] <- Regex.scan(~r/^```vector ([\w.\-]+)\n(.*?)^```/ms, page()),
        into: %{},
        do: {name, String.replace(value, ~r/\s/, "")}
  end

  # The rows of the table after `<!-- marker -->`, as lists of cells.
  defp table(marker) do
    [_, rest] = String.split(page(), "<!-- #{marker} -->\n", parts: 2)

    rest
    |> String.split("\n")
    |> Enum.take_while(&String.starts_with?(&1, "|"))
    |> Enum.drop(2)
    |> Enum.map(fn line ->
      line
      |> String.trim()
      |> String.trim("|")
      |> String.split(~r/(?<!\\)\|/)
      |> Enum.map(&String.trim/1)
    end)
  end

  defp code(cell), do: cell |> String.split("`") |> Enum.at(1)

  defp decode!(bytes) do
    {:ok, term} = Codec.decode(bytes)
    term
  end

  # A frame as the page writes it, `{:call, ref, message, left}`: its tag
  # (nil when it has none) and its arity (0 for a bare atom).
  defp shape(text) do
    case Code.string_to_quoted!(text) do
      atom when is_atom(atom) -> {atom, 0}
      {:{}, _, [tag | _] = items} -> {literal(tag), length(items)}
      {tag, _} -> {literal(tag), 2}
    end
  end

  defp literal(atom) when is_atom(atom), do: atom
  defp literal(_), do: nil

  defp shape_of(term) when is_atom(term), do: {term, 0}
  defp shape_of(term) when is_tuple(term), do: {literal(elem(term, 0)), tuple_size(term)}

  defp atoms(marker), do: for([cell | _] <- table(marker), do: shape(code(cell)) |> elem(0))

  # ------------------------------------------------------------- vectors

  defp computed do
    %{
      "canonical.example" =>
        hex(Canonical.encode({:ok, -1, "hi", [1.5], %{"b" => true, "a" => nil}})),
      "versions.example" => hex(pack([1, 2])),
      "revisions.example" => hex(pack(Handshake.revisions())),
      "frame.hello" =>
        hex(
          Codec.encode({:hello, pack([5]), "tiny", pack([1, 2]), <<1_048_576::32>>, nonce(0x11)})
        ),
      "frame.refused.handshake" => hex(Codec.encode({:refused, :handshake, pack([5, 6, 7])}))
    }
  end

  # A list of versions as the page says it travels.
  defp pack(versions), do: for(v <- versions, into: <<>>, do: <<v::32>>)
  defp unpack(bytes), do: for(<<v::32 <- bytes>>, do: v)

  defp nonce(byte), do: :binary.copy(<<byte>>, 32)

  test "every vector on the page is a vector this test checks" do
    checked =
      Map.keys(computed()) ++
        ~w(frame.call frame.cast tls.exporter.label tls.exporter.length frame.hello.later) ++
        ~w(frame.cast.parts frame.part) ++
        ~w(hs.transcript hs.mac.welcome hs.mac.proof hs.mac.ready hs.mac.refused hs.mac.replaced)

    assert Enum.sort(Map.keys(vectors())) == Enum.sort(checked)
  end

  test "the canonical bytes, the versions and the hello are the code's" do
    on_page = vectors()

    for {name, value} <- computed(),
        do: assert(on_page[name] == value, "docs/wire.md: vector #{name} is not the code's")
  end

  test "what the page calls plain data is what the code takes" do
    [_, rest] = String.split(page(), "## What may be said: plain data", parts: 2)
    [section | _] = String.split(rest, "\n## ", parts: 2)
    assert section =~ "at most 16 levels"

    deep = fn levels -> Enum.reduce(1..levels, 0, fn _, inner -> [inner] end) end

    for plain <- ["hi", 1, 1.5, :ok, nil, [1, "a"], {:echo, "hi"}, %{"a" => %{b: 1}}, deep.(16)] do
      assert {:ok, _} = Codec.message(plain), inspect(plain)
    end

    for not_plain <- [
          <<1::3>>,
          [1 | 2],
          self(),
          make_ref(),
          fn -> :ok end,
          %URI{},
          {:in, [%{a: self()}]},
          deep.(17)
        ] do
      assert {:error, :not_plain} = Codec.message(not_plain), inspect(not_plain)
    end

    # A hello is a map as well.
    assert :ok = Codec.hello(%{shop: "Main Street"})
    assert {:error, :bad_hello} = Codec.hello([])
    assert {:error, :bad_hello} = Codec.hello(%{pid: self()})
  end

  test "the handshake vectors are formal/handshake/vectors.json's, and its formula's" do
    on_page = vectors()
    json = @json |> File.read!() |> JSON.decode!()
    [tcp | _] = json["cases"]
    assert tcp["case"] == "tcp, one version"
    assert json["revision"] == 5

    assert on_page["hs.transcript"] == tcp["transcript"]

    for {frame, mac} <- tcp["macs"],
        do: assert(on_page["hs.mac.#{frame}"] == mac, "hs.mac.#{frame}")

    input =
      Map.new(tcp["inputs"], fn {k, v} ->
        {k, if(is_binary(v) and k != "name", do: unhex(v), else: v)}
      end)

    t =
      Canonical.encode(
        {input["revision"], input["crevisions"], input["srevisions"], input["name"],
         input["cversions"], input["sversions"], input["version"], input["cframe"],
         input["sframe"], input["cnonce"], input["snonce"], input["binding"]}
      )

    assert hex(t) == on_page["hs.transcript"]
    labels = labels()

    for {frame, bytes} <- [
          welcome: input["welcome_bytes"],
          proof: input["proof_bytes"],
          ready: input["ready_bytes"],
          refused: "replaced",
          replaced: ""
        ] do
      assert hex(mac(input["secret"], labels[frame], t, bytes)) == on_page["hs.mac.#{frame}"]
    end
  end

  # The labels from the page's table of proofs, by frame.
  defp labels do
    for [frame, label | _] <- table("macs"), into: %{} do
      text = code(frame)

      name =
        if String.starts_with?(text, "{"),
          do: text |> shape() |> elem(0),
          else: String.to_existing_atom(text)

      {name, code(label)}
    end
  end

  # The proof as the page writes it.
  defp mac(secret, label, t, bytes),
    do:
      :crypto.mac(:hmac, :sha256, secret, [
        "tether ",
        label,
        0,
        <<byte_size(t)::32>>,
        t,
        bytes
      ])

  # ----------------------------------------------------------- handshake

  defp transport(socket), do: %Transport{mod: Link, kind: Link, socket: socket}

  defp callbacks(admit \\ :ok),
    do: %{authenticate: fn _hello -> {:ok, :shop, %{}} end, admit: fn _id, _instance -> admit end}

  # The real client and server at each other: their results, and each
  # side's frames in order.
  defp pair(binding, client, server) do
    side = fn fun ->
      Task.async(fn ->
        receive do
          {:socket, socket} -> fun.(transport(socket))
        end
      end)
    end

    c = side.(client)
    s = side.(server)
    tap = self()
    send(c.pid, {:socket, %{to: s.pid, tap: tap, side: :client, binding: binding}})
    send(s.pid, {:socket, %{to: c.pid, tap: tap, side: :server, binding: binding}})
    results = {Task.await(c, 10_000), Task.await(s, 10_000)}
    {results, taps(%{client: [], server: []})}
  end

  defp taps(acc) do
    receive do
      {:tap, side, bytes} -> taps(Map.update!(acc, side, &(&1 ++ [bytes])))
    after
      0 -> acc
    end
  end

  # The real server, with this test as its client: gives what the server
  # gave back, after `frames` (a function of what it sent so far).
  defp serve(opts, callbacks, frames) do
    task =
      Task.async(fn ->
        receive do
          {:socket, socket} ->
            Handshake.server(transport(socket), [protocol: "tiny"] ++ opts, %{}, callbacks)
        end
      end)

    flush()
    send(task.pid, {:socket, %{to: self(), tap: nil, side: :server, binding: <<>>}})

    for frame <- frames do
      bytes = if is_function(frame), do: frame.(next_from_server()), else: frame
      send(task.pid, {:wire, :client, bytes})
    end

    Task.await(task, 10_000)
  end

  defp flush do
    receive do
      {:wire, :server, _bytes} -> flush()
    after
      0 -> :ok
    end
  end

  defp next_from_server do
    receive do
      {:wire, :server, bytes} -> bytes
    after
      5_000 -> flunk("the server sent nothing")
    end
  end

  defp hello(over \\ []) do
    {:hello, Keyword.get(over, :revisions, pack([5])), Keyword.get(over, :name, "tiny"),
     Keyword.get(over, :versions, pack([1])), Keyword.get(over, :max_frame, <<1_048_576::32>>),
     nonce(0x11)}
    |> Codec.encode()
  end

  defp proof(payload, mac \\ nil), do: Codec.encode({:proof, mac, payload})

  defp payload(over \\ []) do
    Codec.encode(
      {Keyword.get(over, :hello, %{}), <<1::128>>,
       Keyword.get(over, :window, {1_000, 16_777_216})}
    )
  end

  test "the handshake's frames, payloads and proofs are what the real client and server send" do
    binding = :binary.copy(<<0x33>>, 32)
    instance = :crypto.strong_rand_bytes(16)

    {{{:ok, client}, {:ok, server}}, frames} =
      pair(
        binding,
        &Handshake.client(
          &1,
          [secret: @secret, protocol: "tiny", versions: [1, 2]],
          %{},
          instance
        ),
        &Handshake.server(
          &1,
          [secret: @secret, protocol: "tiny", versions: [2, 3], max_frame_bytes: 2_097_152],
          %{},
          callbacks()
        )
      )

    [hello, proof] = Enum.map(frames.client, &decode!/1)
    [welcome, ready] = Enum.map(frames.server, &decode!/1)

    # Each is a frame of the page's handshake table, from the side it says.
    documented =
      for [frame, from | _] <- table("frames: handshake"),
          into: %{},
          do: {shape(code(frame)), from}

    for {frame, from} <- [
          {hello, "client"},
          {proof, "client"},
          {welcome, "server"},
          {ready, "server"}
        ] do
      assert documented[shape_of(frame)] == from, "#{inspect(shape_of(frame))} from #{from}"
    end

    {:hello, crevisions, "tiny", cversions, <<cframe::32>>, cnonce} = hello

    {:welcome, revision, srevisions, version, sversions, <<sframe::32>>, server_hello, snonce,
     welcome_mac} = welcome

    # Each side's revisions as the page packs them, and the pick; and
    # the largest frame each reads, 4 bytes.
    assert crevisions == pack([5, 6, 7]) and srevisions == pack([5, 6, 7]) and revision == 7
    assert client.revision == 7 and server.revision == 7
    assert cframe == 1_048_576 and sframe == 2_097_152
    assert client.max_frame_bytes == sframe and server.max_frame_bytes == cframe
    {:proof, proof_mac, proof_bytes} = proof
    {:ready, ready_bytes, ready_mac} = ready
    assert byte_size(cnonce) == 32 and byte_size(snonce) == 32

    # Each side's versions as the page packs them, and the pick: the
    # highest in both.
    assert cversions == pack([1, 2]) and sversions == pack([2, 3])
    assert version == 2
    assert client.version == 2 and server.version == 2

    # The payloads: their arity as the page writes them, and windows
    # where it says.
    [proof_payload, ready_payload] = for [cell | _] <- table("payloads"), do: shape(code(cell))
    theirs = decode!(proof_bytes)
    ours = decode!(ready_bytes)
    assert {nil, tuple_size(theirs)} == proof_payload
    assert {nil, tuple_size(ours)} == ready_payload
    assert {%{}, instance, {1_000, 16_777_216}} == theirs
    assert {1_000, 16_777_216} == ours

    # T and every proof, by the page's formula and labels.
    t =
      Canonical.encode(
        {revision, unpack(crevisions), unpack(srevisions), "tiny", unpack(cversions),
         unpack(sversions), version, cframe, sframe, cnonce, snonce, binding}
      )

    assert client.transcript == t and server.transcript == t
    labels = labels()
    assert mac(@secret, labels.welcome, t, server_hello) == welcome_mac
    assert mac(@secret, labels.proof, t, proof_bytes) == proof_mac
    assert mac(@secret, labels.ready, t, ready_bytes) == ready_mac

    assert Handshake.replaced_frame(@secret, t) ==
             {:replaced, mac(@secret, labels.replaced, t, "")}

    # Refused as replaced, under the label the page gives.
    assert {:refuse, {:refused, :replaced, refused_mac} = frame, :replaced} =
             serve([secret: @secret], callbacks({:error, :replaced}), [
               hello(),
               fn welcome ->
                 {:welcome, 5, _, 1, _, _, _server_hello, snonce, _} = decode!(welcome)

                 t =
                   Canonical.encode(
                     {5, [5], [5, 6, 7], "tiny", [1], [1], 1, 1_048_576, 1_048_576, nonce(0x11),
                      snonce, ""}
                   )

                 send(self(), {:t, t})
                 bytes = payload()
                 proof(bytes, mac(@secret, labels.proof, t, bytes))
               end
             ])

    assert documented[shape_of(frame)] == "server"
    assert_received {:t, t}
    assert mac(@secret, labels.refused, t, "replaced") == refused_mac
  end

  test "the server takes the page's hello, byte for byte" do
    bytes = unhex(vectors()["frame.hello"])

    assert {:ok, %{version: 2, revision: 5, max_frame_bytes: 1_048_576}} =
             serve([versions: [1, 2, 3]], callbacks(), [
               bytes,
               fn _welcome -> proof(payload()) end
             ])
  end

  test "the server takes the page's hello of a later revision too, and reads this revision's fields" do
    bytes = unhex(vectors()["frame.hello.later"])

    assert {:hello, <<5::32, 8::32>>, "tiny", _, _, _, "more"} = decode!(bytes)

    assert {:ok, %{version: 2, revision: 5}} =
             serve([versions: [1, 2, 3]], callbacks(), [
               bytes,
               fn _welcome -> proof(payload()) end
             ])
  end

  test "the refusals on the page are the ones the server gives" do
    refused = fn opts, callbacks, frames ->
      case serve(opts, callbacks, frames) do
        {:refuse, {:refused, reason}, reason} -> reason
        {:refuse, {:refused, :replaced, _mac}, :replaced} -> :replaced
        {:refuse, {:refused, :handshake, _revisions}, :handshake} -> :handshake
        {:refuse, {:refused, :no_common_version, _versions}, reason} -> reason
      end
    end

    welcome_then = fn bytes -> fn _welcome -> bytes end end

    given = [
      refused.([], callbacks(), [
        :erlang.term_to_binary({:hello, 5, String.duplicate("a", 1_000)}, compressed: 9)
      ]),
      refused.([], callbacks(), [hello(revisions: pack([8]))]),
      refused.([], callbacks(), [Codec.encode({:nope})]),
      refused.([], callbacks(), [hello(name: "other")]),
      refused.([], callbacks(), [hello(versions: pack([2, 3]))]),
      refused.([secret: @secret], callbacks(), [
        hello(),
        welcome_then.(proof(payload(), :binary.copy(<<0>>, 32)))
      ]),
      refused.([], callbacks(), [hello(), welcome_then.(proof("not a term"))]),
      refused.([], callbacks(), [hello(), welcome_then.(proof(payload(window: {0, 0})))]),
      refused.([], callbacks({:error, :replaced}), [hello(), welcome_then.(proof(payload()))]),
      refused.([], callbacks({:error, :closing}), [hello(), welcome_then.(proof(payload()))])
    ]

    assert Enum.sort(given) == Enum.sort(atoms("refused-reasons"))

    # With no revision in common the server says its own, in the frame
    # the page gives, byte for byte.
    assert {:refuse, none, :handshake} = serve([], callbacks(), [hello(revisions: pack([8, 9]))])
    assert hex(Codec.encode(none)) == vectors()["frame.refused.handshake"]

    assert "server" ==
             Map.new(table("frames: handshake"), fn [f, from | _] -> {code(f), from} end)[
               "{:refused, :handshake, revisions}"
             ]

    # Revision 4's own hello, of another form, is no hello; nor is what
    # the page says is no list of revisions or of versions, or no frame
    # size.
    assert {:refuse, {:refused, :not_a_hello}, :not_a_hello} ==
             serve([], callbacks(), [
               Codec.encode({:hello, 4, "tiny", "C7o9-pyOVlT4w05K", nonce(0x11)})
             ])

    for revisions <- [<<>>, <<5::24>>, pack([0]), pack([6, 5]), pack(Enum.to_list(5..13))] do
      assert :not_a_hello == refused.([], callbacks(), [hello(revisions: revisions)]),
             inspect(revisions)
    end

    for max_frame <- [<<0::32>>, <<1::24>>, <<1::40>>] do
      assert :not_a_hello == refused.([], callbacks(), [hello(max_frame: max_frame)]),
             inspect(max_frame)
    end

    for versions <- [
          <<>>,
          <<1::24>>,
          pack([0]),
          pack([2, 1]),
          pack([1, 1]),
          pack([0x80000000]),
          pack(Enum.to_list(1..33))
        ] do
      assert :not_a_hello == refused.([], callbacks(), [hello(versions: versions)]),
             inspect(versions)
    end

    assert {:ok, %{version: 32}} =
             serve([versions: [32]], callbacks(), [
               hello(versions: pack(Enum.to_list(1..32))),
               welcome_then.(proof(payload()))
             ])

    # A hello that is not a map of plain data.
    for bad <- [[], %{pid: self()}] do
      assert :bad_hello ==
               refused.([], callbacks(), [hello(), welcome_then.(proof(payload(hello: bad)))])
    end

    # Each said as {:refused, reason}, a frame of the page's.
    assert ["{:refused, reason}", "server"] in for(
             [f, from | _] <- table("frames: handshake"),
             do: [code(f), from]
           )
  end

  # ------------------------------------------------- after the handshake

  @done %{
    version: 1,
    their_hello: %{},
    window: {1_000, 16_777_216},
    revision: 7,
    max_frame_bytes: 1_048_576,
    id: :shop,
    assigns: %{}
  }

  defp new(role, over) do
    Map.merge(
      %{
        role: role,
        name: :wire_doc,
        handler: :a_handler,
        assigns: %{},
        now: 0,
        rand: :rand.seed_s(:exsss, {1, 2, 3}),
        max_waiting: 10,
        max_calls: 2,
        max_call_bytes: 1_000_000,
        max_casts: 1_000,
        max_cast_bytes: 16_777_216,
        max_send_queue: 1_000_000,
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
        max_frame: 1_048_576
      },
      Map.new(over)
    )
    |> Core.new()
  end

  defp go(core, events) do
    Enum.reduce(events, {core, []}, fn event, {core, done} ->
      {core, effects} = Core.handle(core, event)
      {core, done ++ effects}
    end)
  end

  defp up(role, over \\ [])

  defp up(:client, over),
    do: new(:client, over) |> go([:start, {:connected, @done}, {:armed, 0}])

  defp up(:server, over) do
    new(:server, over)
    |> go([
      :start,
      {:accepted, :socket},
      {:handshaken, {:ok, @done}},
      {:armed, 0},
      {:data, Codec.encode(:here), 0},
      {:registered, :ok, 0}
    ])
  end

  defp sent(effects), do: for({:send, envelope, bytes} <- effects, do: {envelope, bytes})

  defp closed(effects),
    do: for({:telemetry, :connection, _meta, [:down, reason]} <- effects, do: reason)

  defp data(envelope), do: {:data, Codec.frame(envelope), 0}

  defp caller, do: {:caller, :tag}

  # Every frame the core reads once up, from its own source: the clauses
  # of arrived/3, by tag and arity.
  defp read_by_core do
    @core
    |> File.read!()
    |> Code.string_to_quoted!()
    |> Macro.prewalk([], fn
      {:defp, _, [{:when, _, [{:arrived, _, [pattern | _]}, guard]} | _]} = node, acc ->
        {node, heads(pattern, guard) ++ acc}

      {:defp, _, [{:arrived, _, [pattern | _]} | _]} = node, acc ->
        {node, heads(pattern, nil) ++ acc}

      node, acc ->
        {node, acc}
    end)
    |> elem(1)
    |> Enum.uniq()
  end

  defp heads({:{}, _, [tag | _] = items}, guard), do: tags(tag, guard, length(items))
  defp heads({tag, _}, guard), do: tags(tag, guard, 2)
  defp heads(_pattern, _guard), do: []

  defp tags(tag, _guard, arity) when is_atom(tag), do: [{tag, arity}]

  defp tags({var, _, _}, guard, arity) do
    {_, found} =
      Macro.prewalk(guard, [], fn
        {:in, _, [{^var, _, _}, list]} = node, acc when is_list(list) -> {node, list ++ acc}
        node, acc -> {node, acc}
      end)

    for tag <- found, do: {tag, arity}
  end

  test "the frames after the handshake are the ones the core reads, and :here" do
    documented = for [frame | _] <- table("frames: connection"), do: shape(code(frame))
    assert Enum.sort(documented) == Enum.sort([{:here, 0} | read_by_core()])
  end

  test "the call and cast vectors are what the core sends, and the core takes them" do
    on_page = vectors()
    {client, _} = up(:client)

    {client, effects} =
      Core.handle(client, {:request, caller(), {:call, Codec.encode({:echo, "hi"}), 5_000}, 0})

    # The message is handed over as its bytes (`Tether.call/3` encodes
    # it), and goes in the frame as they are.
    assert [{{:call, 0, message, 5_000}, call}] = sent(effects)
    assert message == Codec.encode({:echo, "hi"})
    assert hex(call) == on_page["frame.call"]

    {_client, effects} =
      Core.handle(client, {:request, caller(), {:cast, Codec.encode({:note, 7}), 1_000}, 0})

    assert [{{:cast, 1, message}, cast}] = sent(effects)
    assert message == Codec.encode({:note, 7})
    assert hex(cast) == on_page["frame.cast"]

    # What the page says of their sizes.
    assert page() =~ "preceded by its length, `#{hex(<<byte_size(call)::32>>)}`"
    assert page() =~ "This cast counts #{byte_size(cast)} bytes"

    {server, _} = up(:server)
    {server, effects} = Core.handle(server, {:data, call, 0})

    # Handed on as the bytes they came as, to decode where they are run.
    assert [{:start_handler, _, 0, :echo, message}] =
             for({:start_handler, _, _, _, _} = e <- effects, do: e)

    assert message == Codec.encode({:echo, "hi"})

    {_server, effects} = Core.handle(server, {:data, cast, 0})
    assert {:inbox, {:cast, 1, Codec.encode({:note, 7})}} in effects
  end

  test "the parts vectors are what the core and its writer send, and the core takes them" do
    on_page = vectors()
    message = Codec.encode({:note, :binary.copy("x", 99_986)})
    assert byte_size(message) == 100_000
    {client, _} = up(:client)
    {client, effects} = Core.handle(client, {:request, caller(), {:cast, message, 1_000}, 0})
    assert [{:send_parts, {:cast, 1, 100_000}, frame, ^message}] = effects -- replies(effects)
    assert hex(frame) == on_page["frame.cast.parts"]
    assert page() =~ "It counts #{(byte_size(frame) + 100_000) |> group()} bytes"
    assert client.sending.used == byte_size(frame) + 100_000

    part = <<1, 2, 3>>
    assert hex(Tether.Peer.Writer.part_head(3) <> part) == on_page["frame.part"]
    assert Codec.encode({:part, part}) == unhex(on_page["frame.part"])

    # A server takes the frame, then the two parts the page says.
    {server, _} = up(:server, max_cast_bytes: 1_000_000)
    {server, effects} = Core.handle(server, {:data, frame, 0})
    assert for({:inbox, _} = e <- effects, do: e) == []
    <<one::binary-size(65_536), two::binary>> = message
    assert byte_size(two) == 34_464
    assert page() =~ "of 65,536 bytes and of 34,464"

    {_server, effects} =
      go(server, [data({:part, one}), data({:part, two})])

    assert {:inbox, {:cast, 1, message}} in effects
  end

  defp replies(effects), do: for({:reply, _, _} = e <- effects, do: e)

  defp group(n) do
    n
    |> Integer.to_string()
    |> String.reverse()
    |> String.replace(~r/(\d{3})(?=\d)/, "\\1,")
    |> String.reverse()
  end

  test "every frame on the page is one the core sends, and one it takes without closing" do
    documented =
      for [frame, from | _] <- table("frames: connection"),
          into: %{},
          do: {shape(code(frame)), from}

    # Made by the code.
    {client, effects} = up(:client)
    made = [{:here, sent(effects)}]

    {client, effects} =
      Core.handle(client, {:request, caller(), {:call, Codec.encode({:echo, "hi"}), 5_000}, 0})

    made = [{:call, sent(effects)} | made]
    {_, effects} = Core.handle(client, {:call_timeout, 0})
    made = [{:cancel, sent(effects)} | made]
    {_, effects} = Core.handle(client, {:heartbeat, 1})
    made = [{:ping, sent(effects)} | made]

    {server, _} = up(:server, max_calls: 1, call_timeout: 1_000)
    {server, effects} = go(server, [data({:cast, 1, {:note, 7}}), {:handled, 1, nil}])
    made = [{:ack, sent(effects)}, {:cast, []} | made]
    {server, effects} = Core.handle(server, data({:ping, 1, 0}))
    made = [{:pong, sent(effects)} | made]
    {server, _} = Core.handle(server, data({:call, 0, {:echo, "hi"}, 5_000}))
    {server, busy} = Core.handle(server, data({:call, 1, {:echo, "hi"}, 5_000}))
    # A number said before is refused.
    {server, refused} = Core.handle(server, data({:call, 0, {:echo, "hi"}, 5_000}))
    {_server, timeout} = Core.handle(server, {:handler_timeout, 0})

    {_, no_handler} =
      up(:server, handler: nil) |> elem(0) |> Core.handle(data({:call, 0, {:echo, "hi"}, nil}))

    fails =
      for {{:fail, _, reason}, _} <- sent(busy ++ refused ++ timeout ++ no_handler),
          do: reason

    assert Enum.sort(fails) == [:busy, :not_understood, :refused, :timeout]

    made = [
      {:fail, sent(busy)},
      {:replaced, [{Handshake.replaced_frame(@secret, "t"), nil}]} | made
    ]

    # One that is to outlive the connection, and one carried on.
    {key, hello} = {<<0::128>>, <<0::192>>}
    ask = {:stream_keep, Codec.encode(:echo), key, hello, 5_000}
    {_, effects} = Core.handle(client, {:request, caller(), ask, 0})
    made = [{:keep, sent(effects)} | made]
    ask = {:stream_resume, Codec.encode(:echo), key, hello, 5_000}
    {_, effects} = Core.handle(client, {:request, caller(), ask, 0})
    made = [{:resume, sent(effects)} | made]

    # A stream, each side: this side opens one, and the other accepts
    # one, refuses one (over its max_streams), sends, credits, ends and
    # resets.
    {_client, effects} = Core.handle(client, open_request())
    made = [{:open, sent(effects)} | made]
    {server, _} = up(:server, max_streams: 1, stream_window: 8)
    {server, effects} = Core.handle(server, data({:open, 1, Codec.encode(:echo), 4}))

    [{:start_stream_handler, conn, 1, _, _}] =
      for {:start_stream_handler, _, _, _, _} = e <- effects, do: e

    {server, effects} = Core.handle(server, {:stream_decided, conn, 1, {:accept, self()}})
    made = [{:accept, sent(effects)} | made]
    {server, effects} = Core.handle(server, data({:open, 3, Codec.encode(:echo), 4}))
    made = [{:refuse, sent(effects)} | made]
    {server, _} = Core.handle(server, data({:credit, 1, 4}))

    {server, effects} =
      Core.handle(server, {:request, caller(), {:stream_send, 1, conn, "abcd", :infinity}, 0})

    made = [{:bytes, lane(effects)} | made]
    {server, _} = Core.handle(server, data({:bytes, 1, "wxyz"}))

    {server, effects} =
      Core.handle(server, {:request, caller(), {:stream_recv, 1, conn, :infinity}, 0})

    made = [{:credit, sent(effects)} | made]
    {server, effects} = Core.handle(server, {:request, caller(), {:stream_close, 1, conn}, 0})
    made = [{:end, lane(effects)} | made]

    {_server, effects} =
      Core.handle(server, {:request, caller(), {:stream_reset, 1, conn, Codec.encode(:no)}, 0})

    made = [{:reset, lane(effects)} | made]

    for tag <- [:keep, :resume, :open, :accept, :refuse, :bytes, :credit, :end, :reset] do
      assert made[tag] != [], "no #{tag} was made"
    end

    for {tag, frames} <- made, {envelope, _bytes} <- frames do
      assert Map.has_key?(documented, shape_of(envelope)),
             "#{inspect(envelope)} (#{tag}) is not on the page"
    end

    # Taken by the code, from the side the page says.
    samples = %{
      {:here, 0} => :here,
      {:call, 4} => {:call, 0, {:echo, "hi"}, 5_000},
      {:cancel, 2} => {:cancel, 0},
      {:reply, 3} => {:reply, 0, {:said, "hi"}},
      {:fail, 3} => {:fail, 0, :busy},
      {:cast, 3} => {:cast, 1, {:note, 7}},
      {:ack, 2} => {:ack, 0},
      {:ping, 3} => {:ping, 0, 0},
      {:pong, 3} => {:pong, 0, 0},
      {:replaced, 2} => {:replaced, :binary.copy(<<0>>, 32)},
      {:part, 2} => {:part, "x"},
      {:open, 4} => {:open, :theirs, Codec.encode(:echo), 65_536},
      {:keep, 6} => {:keep, :theirs, Codec.encode(:echo), 65_536, <<0::128>>, <<0::192>>},
      {:resume, 5} => {:resume, :theirs, 65_536, <<0::128>>, <<0::192>>},
      {:accept, 3} => {:accept, :mine, 65_536},
      {:refuse, 3} => {:refuse, :mine, Codec.encode(:busy)},
      {:bytes, 3} => {:bytes, :open, "x"},
      {:credit, 3} => {:credit, :open, 1},
      {:end, 2} => {:end, :open},
      {:reset, 3} => {:reset, :open, Codec.encode(:no)}
    }

    assert Enum.sort(Map.keys(samples)) == Enum.sort(Map.keys(documented))

    for {shape, from} <- documented do
      sample = samples[shape]

      receivers =
        case from do
          "client" -> [:server]
          "server" -> [:client]
          "either" -> [:client, :server]
        end

      for role <- receivers do
        effects = take(role, sample)
        assert closed(effects) == [], "#{inspect(sample)} to a #{role} closed it"
      end
    end

    # And one the page doesn't list closes it.
    assert closed(take(:client, {:bogus, 1})) == [:not_an_envelope]
    assert closed(take(:server, {:replaced, <<0::256>>})) == [:not_an_envelope]
  end

  test "the pieces of a stream that outlives its connection are the ones on the page" do
    alias Tether.Resume

    made =
      for said <- [
            {:bytes, "x"},
            {:taken, 1},
            :end,
            {:reset, "r"},
            {:done, :end},
            {:done, :reset}
          ] do
        bytes = IO.iodata_to_binary(Resume.encode(said))
        assert {:ok, ^said, _} = Resume.decode(Resume.more(Resume.reading(), bytes))
        hex(binary_part(bytes, 0, 1))
      end

    documented = for [_, bytes | _] <- table("pieces"), do: code(bytes)
    assert documented == made
    assert IO.iodata_to_binary(Resume.encode({:bytes, "xyz"})) == <<0, 3::32, "xyz">>
    assert IO.iodata_to_binary(Resume.encode({:reset, "no"})) == <<3, 2::16, "no">>
    assert Resume.encode({:taken, 5}) == <<1, 5::64>>
    assert {<<0::64, 0::64, 9::32, 7::32>>, _} = Resume.hello(Resume.new(9, 7))
  end

  # `envelope` arriving: :here at a server still arriving, a reply or a
  # fail at a client waiting on call 0, anything else at one up.
  defp take(:server, :here) do
    {core, _} =
      new(:server, [])
      |> go([:start, {:accepted, :socket}, {:handshaken, {:ok, @done}}, {:armed, 0}])

    {_, effects} = Core.handle(core, data(:here))
    assert :register in effects
    effects
  end

  defp take(:client, {kind, 0, _} = envelope) when kind in [:reply, :fail] do
    {client, _} = up(:client)

    {client, _} =
      Core.handle(client, {:request, caller(), {:call, Codec.encode({:echo, "hi"}), 5_000}, 0})

    {_, effects} = Core.handle(client, data(envelope))
    assert [{:reply, _, _}] = for({:reply, _, _} = e <- effects, do: e)
    effects
  end

  # A part, at one that waits for the last byte of a cast in parts.
  defp take(role, {:part, _} = envelope) do
    {core, _} = up(role)
    {core, _} = Core.handle(core, {:data, Codec.encode({:cast, 1, 1}), 0})
    {_, effects} = Core.handle(core, data(envelope))
    assert {:inbox, {:cast, 1, "x"}} in effects
    effects
  end

  # A stream's frames: an open with an id of the other side's, an
  # accept or a refusal of one this side opened, and the rest on one
  # this side opened and the other accepted.
  defp take(role, envelope) when elem(envelope, 1) in [:theirs, :mine, :open] do
    mine = if role == :client, do: 1, else: 2
    theirs = if role == :client, do: 2, else: 1
    {core, _} = up(role)
    {core, _} = Core.handle(core, open_request())

    core =
      case elem(envelope, 1) do
        :open -> core |> Core.handle(data({:accept, mine, 65_536})) |> elem(0)
        _ -> core
      end

    id = if elem(envelope, 1) == :theirs, do: theirs, else: mine
    {_, effects} = Core.handle(core, data(put_elem(envelope, 1, id)))
    effects
  end

  defp take(role, envelope) do
    {core, _} = up(role)
    {_, effects} = Core.handle(core, data(envelope))
    effects
  end

  defp open_request, do: {:request, caller(), {:stream_open, Codec.encode(:echo), 5_000}, 0}

  # What went in a stream's lane, as {envelope, bytes}.
  defp lane(effects) do
    for {:send_stream, _id, data, _size} <- effects do
      bytes = IO.iodata_to_binary(data)
      {Codec.decode(bytes) |> elem(1), bytes}
    end
  end

  test "the fail reasons on the page are the ones a caller takes" do
    source = File.read!(@core)
    [_, list] = Regex.run(~r/:fail when reply in \[([^\]]+)\]/, source)
    {taken, _} = Code.eval_string("[" <> list <> "]")
    # :busy is taken too, and given to the caller as {:remote, :busy}.
    busy = if source =~ ":fail when reply === :busy", do: [:busy], else: []
    assert Enum.sort(atoms("fail-reasons")) == Enum.sort(taken ++ busy)
  end

  # ------------------------------------------------------------------ TLS

  # OTP gives the exporter once per session, so the server exports by the
  # page's label and length, and the client by Tether's own binding/1.
  test "the TLS exporter is the page's label and length, over TLS 1.3" do
    on_page = vectors()
    label = on_page["tls.exporter.label"]
    length = String.to_integer(on_page["tls.exporter.length"])

    {:ok, listen} = Transport.listen(:tls, 0, ip: "127.0.0.1", anyone: true)
    {:ok, port} = Transport.port(listen)

    server =
      Task.async(fn ->
        {:ok, t} = Transport.accept(listen, 5_000)
        {:ok, t} = Transport.handshake(t, [], 5_000)
        {:ok, [exported]} = :ssl.export_key_materials(t.socket, [label], [:no_context], [length])
        Transport.close(t)
        exported
      end)

    {:ok, client} = Transport.connect(:tls, "127.0.0.1", port, [anyone: true], 5_000)
    assert {:ok, [protocol: :"tlsv1.3"]} = :ssl.connection_information(client.socket, [:protocol])
    binding = Transport.binding(client)
    assert Task.await(server) == binding
    assert byte_size(binding) == length
    Transport.close(client)
    Transport.unlisten(listen)
  end
end
