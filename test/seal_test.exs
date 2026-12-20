defmodule Tether.SealTest do
  @moduledoc """
  The seal: only plain data crosses, and nothing from the peer becomes an
  atom. What is not plain data (a function, a process id, a reference, a
  struct, an improper list, a term too deep) is never sent, and is
  refused before a handler sees it if it comes. A reply that is not plain
  data is an error to its caller. A hello is a map of plain data, checked
  before `authenticate` sees it. A frame that is not a term, not an
  envelope, compressed, over the size limit, or naming an atom that does
  not exist ends the connection without being decoded.
  """
  use ExUnit.Case, async: true

  import ExUnit.CaptureLog
  import Tether.Test.Helpers

  alias Tether.Codec
  alias Tether.Test.{Peers, ServerHandler, Wire}

  @events [[:tether, :refused], [:tether, :handler, :failed]]

  # Each test has a name of its own, and hears only the events of
  # connections that speak it.
  setup do
    test = self()
    name = "seal_test_#{System.unique_integer([:positive])}"
    id = make_ref()
    :telemetry.attach_many(id, @events, &__MODULE__.heard/4, {test, name})
    on_exit(fn -> :telemetry.detach(id) end)
    %{name: name}
  end

  @doc false
  def heard(event, _measurements, meta, {test, name}) do
    if meta.name == name, do: send(test, {:event, event, meta})
  end

  # A listener speaking "demo" unless `protocol:` says otherwise, whose
  # handlers find this test in their assigns.
  defp listen(opts) do
    test = self()

    {:ok, listener} =
      Tether.listen(
        opts ++
          [
            protocol: "demo",
            handler: ServerHandler,
            transport: :tcp,
            anyone: true,
            port: 0,
            authenticate: fn hello -> {:ok, hello[:id] || make_ref(), %{test: test}} end
          ]
      )

    on_exit(fn -> Tether.stop(listener) end)
    listener
  end

  # A client of `listener`, up.
  defp connect(listener, name) do
    {:ok, client} =
      Tether.connect(
        protocol: name,
        transport: :tcp,
        anyone: true,
        host: "127.0.0.1",
        port: Tether.address(listener),
        hello: %{id: "c"},
        backoff_ms: {10, 30}
      )

    on_exit(fn -> Tether.stop(client) end)
    wait_up(client)
  end

  # A client by hand (see Tether.Test.Wire): says "demo", version 1,
  # unless told otherwise, proves nothing, and gives the socket and what
  # the server said last.
  defp raw(listener, opts \\ []), do: Wire.handshake(Tether.address(listener), opts)

  defp ask(s, term) do
    :ok = Wire.send_term(s, term)

    case answer(s) do
      {:ok, term} -> term
      error -> error
    end
  end

  # The next frame a by-hand peer is sent that isn't a heartbeat or an ack.
  defp answer(s) do
    case Wire.recv_term(s, 2_000) do
      {:ok, term} -> if Wire.unasked?(term), do: answer(s), else: {:ok, term}
      other -> other
    end
  end

  describe "what is not plain data is never sent" do
    test "what is not plain data is never sent: {:invalid, :not_plain}", %{name: name} do
      client = connect(listen(protocol: name), name)

      for hostile <- [
            self(),
            make_ref(),
            fn -> :ok end,
            %URI{},
            <<1::3>>,
            [1 | 2],
            {:grant, self()},
            %{self() => 1},
            [[[%{key: {make_ref()}}]]]
          ] do
        assert {:error, {:invalid, :not_plain}} = Tether.call(client, hostile)
        assert {:error, {:invalid, :not_plain}} = Tether.cast(client, hostile)
      end

      # Nothing went, so nothing is waiting to be acknowledged or refused.
      assert %{unacknowledged: 0, pending: 0} = Peers.info(client)
      refute_received {:event, _, _}

      # Plain data of every kind does go, whatever it is: no clause
      # matches it, which is another thing.
      capture_log(fn ->
        for plain <- [1, 1.5, "text", nil, [], {}, %{"a" => [1, {2, :three}]}, [a: 1]] do
          assert {:error, :not_understood} = Tether.call(client, plain)
        end
      end)
    end

    test "what is not plain data is never sent", %{name: name} do
      peer = connect(listen(protocol: name), name)

      deep = Enum.reduce(1..17, :leaf, fn _, acc -> [acc] end)

      for evil <- [self(), make_ref(), fn -> :ok end, %URI{}, deep, [1 | 2], <<1::3>>] do
        assert {:error, {:invalid, :not_plain}} = Tether.call(peer, {:grant, evil})
        assert {:error, {:invalid, :not_plain}} = Tether.cast(peer, {:note, evil})
      end

      assert {:ok, {:granted, 1}} = Tether.call(peer, {:grant, "a"})
    end

    test "an improper list is refused, not raised on" do
      assert {:error, :not_plain} = Codec.message({:note, [1 | 2]})
      refute Codec.plain?([1 | 2])
      refute Codec.plain?(Enum.reduce(1..100, :x, &[&2, &1]))
    end
  end

  describe "what is not plain data does not get through" do
    test "by hand: a call or cast that is not plain data is refused, and never reaches the handler",
         %{name: name} do
      listener = listen(protocol: name)
      {s, {:ready, 1}} = raw(listener, protocol: name)

      capture_log(fn ->
        :ok = Wire.send_term(s, {:call, 0, {:grant, self()}, nil})
        assert {:ok, {:fail, 0, :refused}} = answer(s)

        :ok = Wire.send_term(s, {:cast, 1, {:note, make_ref()}})
        :ok = Wire.send_term(s, {:cast, 2, {:note, "fine"}})
        assert_receive {:note, "fine"}, 2_000

        # Seventeen deep is one too many.
        deep = Enum.reduce(1..17, "x", fn _, acc -> [acc] end)
        :ok = Wire.send_term(s, {:call, 1, {:grant, deep}, nil})
        assert {:ok, {:fail, 1, :refused}} = answer(s)
      end)

      assert_receive {:event, [:tether, :refused],
                      %{role: :server, what: :call, reason: :not_plain}}

      assert_receive {:event, [:tether, :refused],
                      %{role: :server, what: :cast, reason: :not_plain}}

      refute_received {:note, _}
      :gen_tcp.close(s)
    end

    test "a function, a process id or a reference never gets through" do
      {s, {:ready, 1}} = raw(listen([]))

      capture_log(fn ->
        # Each its own number: one said again is refused for that alone.
        for {evil, ref} <-
              Enum.with_index([fn -> :ok end, self(), make_ref(), %{__struct__: URI}]) do
          assert {:fail, ^ref, :refused} = ask(s, {:call, ref, {:grant, evil}, nil})
        end
      end)
    end
  end

  describe "a reply that is not plain data" do
    test "a reply that is not plain data is :bad_reply to its caller, and a failure of the handler",
         %{name: name} do
      client = connect(listen(protocol: name), name)

      capture_log(fn ->
        assert {:error, :bad_reply} = Tether.call(client, :lie)
      end)

      assert_receive {:event, [:tether, :handler, :failed],
                      %{role: :server, what: :call, message: :lie, reason: :bad_reply}}

      assert {:ok, {:granted, 9}} = Tether.call(client, {:grant, "a.example"})
    end

    test "a handler that raises, or answers what is not plain data, is an error to the caller",
         %{name: name} do
      peer = connect(listen(protocol: name), name)

      capture_log(fn ->
        assert {:error, :raised} = Tether.call(peer, :boom)
        assert {:error, :bad_reply} = Tether.call(peer, :lie)
      end)

      assert {:ok, {:granted, 1}} = Tether.call(peer, {:grant, "a"})
    end
  end

  describe "a frame that is not plain data" do
    test "a frame that is not a term, or not an envelope, ends the connection" do
      listener = listen([])

      {s, _} = raw(listener)
      :ok = :gen_tcp.send(s, "this is not a term")
      assert {:error, :closed} = answer(s)

      {s, _} = raw(listener)
      :ok = :gen_tcp.send(s, :erlang.term_to_binary({:please, :run, "rm -rf /"}))
      assert {:error, :closed} = answer(s)
    end

    test "a term naming an atom that does not exist is not decoded" do
      {s, _} = raw(listen([]))

      # Built by hand: term_to_binary of an atom no node has ever seen.
      name = "tether_never_an_atom_#{System.unique_integer([:positive])}"
      frame = <<131, 104, 2, 119, 4, "cast", 119, byte_size(name)>> <> name
      :ok = :gen_tcp.send(s, frame)
      assert {:error, :closed} = answer(s)
      assert_raise ArgumentError, fn -> String.to_existing_atom(name) end
    end

    test "a frame over the size limit ends the connection" do
      {s, _} = raw(listen(max_frame_bytes: 1_000))

      :ok =
        :gen_tcp.send(
          s,
          :erlang.term_to_binary({:cast, 1, {:note, String.duplicate("x", 5_000)}})
        )

      assert {:error, :closed} = answer(s)
    end

    test "a compressed frame is refused before it is inflated" do
      bomb = :erlang.term_to_binary(:binary.copy(<<0>>, 50_000_000), compressed: 9)
      assert byte_size(bomb) < 100_000
      assert {:error, :compressed} = Codec.decode(bomb)
    end

    test "a compressed hello is refused and the connection closed, uninflated" do
      s = Wire.open(Tether.address(listen(protocol: "greeting")))

      hello =
        {:hello, <<5::32>>, "greeting", :binary.copy(<<0>>, 10_000_000), <<1_048_576::32>>,
         <<0::256>>}

      :ok = :gen_tcp.send(s, :erlang.term_to_binary(hello, compressed: 9))
      assert {:ok, frame} = :gen_tcp.recv(s, 0, 1_000)
      assert {:refused, :compressed} = :erlang.binary_to_term(frame)
      assert {:error, :closed} = :gen_tcp.recv(s, 0, 1_000)
    end
  end

  describe "the hello" do
    test "is a map of plain data, checked before authenticate sees it" do
      assert :ok = Codec.hello(%{id: "a"})
      assert :ok = Codec.hello(%{})
      assert :ok = Codec.hello(%{id: "a", anything: [1, {2.0, :three}]})
      assert {:error, :bad_hello} = Codec.hello(id: "a")
      assert {:error, :bad_hello} = Codec.hello(%{id: self()})
      assert {:error, :bad_hello} = Codec.hello(%URI{})
      assert {:error, :bad_hello} = Codec.hello("a")
    end

    test "a hello is any map of plain data, and nothing else", %{name: name} do
      listener = listen(protocol: name)

      for hello <- [%{}, %{id: "x", tags: ["a", {1, 2}], n: 1.5}, %{"id" => "y"}] do
        assert {_s, {:ready, 1}} = raw(listener, protocol: name, hello: hello)
      end

      for hello <- [%{id: self()}, [id: "x"], "x", nil, %URI{}] do
        assert {_s, {:refused, :bad_hello}} = raw(listener, protocol: name, hello: hello)
      end

      assert_raise ArgumentError, ~r/hello: must be a map of plain data/, fn ->
        Tether.Options.validate!(
          [
            protocol: name,
            transport: :tcp,
            anyone: true,
            host: "h",
            port: 1,
            hello: %{at: self()}
          ],
          :client
        )
      end
    end

    test "a hello that is not one is never sent, and is refused if it comes" do
      assert_raise ArgumentError, ~r/hello: must be a map of plain data/, fn ->
        Tether.Peer.init(
          protocol: "greeting",
          transport: :tcp,
          anyone: true,
          host: "127.0.0.1",
          port: 1,
          hello: %{id: self()}
        )
      end

      listener =
        listen(
          protocol: "greeting",
          authenticate: fn _ -> flunk("authenticate saw a bad hello") end
        )

      assert {_, {:refused, :bad_hello}} =
               raw(listener, protocol: "greeting", hello: %{id: make_ref()})
    end

    test "a hello that isn't one is refused" do
      listener = listen([])
      nonce = <<0::256>>

      assert {_, {:refused, :not_a_hello}} =
               raw(listener, first: {:hello, <<5::32>>, "demo", 123, <<1_048_576::32>>, nonce})

      # Versions out of order, none, or more than 32 of them.
      assert {_, {:refused, :not_a_hello}} =
               raw(listener,
                 first: {:hello, <<5::32>>, "demo", <<2::32, 1::32>>, <<1_048_576::32>>, nonce}
               )

      assert {_, {:refused, :not_a_hello}} =
               raw(listener, first: {:hello, <<5::32>>, "demo", <<>>, <<1_048_576::32>>, nonce})

      assert {_, {:refused, :not_a_hello}} =
               raw(listener,
                 first:
                   {:hello, <<5::32>>, "demo", Wire.pack(Enum.to_list(1..33)), <<1_048_576::32>>,
                    nonce}
               )

      assert {_, {:refused, :not_a_hello}} = raw(listener, first: {:hello, 1, "demo", [], nonce})
      # Revision 4's hello: a name, a fingerprint and a nonce.
      assert {_, {:refused, :not_a_hello}} =
               raw(listener, first: {:hello, 4, "demo", <<1::128>>, nonce})
    end
  end
end
