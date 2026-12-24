defmodule Tether.FuzzTest.Catch do
  @moduledoc false
  # A handler with a clause for everything: whatever gets as far as a
  # handler is shown to the test, which checks it is plain data.
  @behaviour Tether.Handler

  @impl true
  def handle_call(:me, peer), do: {:you, peer.id, peer.assigns.tier}

  def handle_call(message, peer) do
    send(peer.assigns.test, {:reached, message})
    :ok
  end

  @impl true
  def handle_cast(message, peer), do: send(peer.assigns.test, {:reached, message})
end

defmodule Tether.FuzzTest do
  @moduledoc """
  Real sockets, hostile frames. Each property opens connections to a live
  listener and sends what a broken or hostile peer might, at each step of
  the handshake: before the hello, in place of the proof, and once the
  connection is up. Whatever it sends, the listener lives, no atom is
  made, no process is left behind, and an honest client is still served.
  """
  use ExUnit.Case, async: false
  use ExUnitProperties

  @moduletag timeout: :infinity

  import StreamData

  import Tether.Test.Helpers

  alias Tether.Test.Greeter

  @secret :crypto.strong_rand_bytes(32)
  @fast [heartbeat_ms: 100, dead_after_ms: 2_000, backoff_ms: {20, 100}]
  @fast_listener Keyword.delete(@fast, :backoff_ms)
  @runs String.to_integer(System.get_env("FUZZ_RUNS", "150"))

  defp listen(opts) do
    defaults = [
      protocol: "greeting",
      handler: Greeter,
      transport: :tcp,
      anyone: true,
      port: 0,
      hello: %{site: "here"},
      authenticate: fn hello -> {:ok, hello.id, %{tier: :paid}} end
    ]

    listener =
      start_supervised!({Tether.Listener, Keyword.merge(defaults ++ @fast_listener, opts)},
        id: make_ref()
      )

    {listener, Tether.address(listener)}
  end

  defp dial(port, opts) do
    defaults = [
      protocol: "greeting",
      transport: :tcp,
      anyone: true,
      host: "127.0.0.1",
      port: port,
      hello: %{id: "honest"}
    ]

    id = make_ref()
    pid = start_supervised!({Tether.Peer, Keyword.merge(defaults ++ @fast, opts)}, id: id)
    {id, pid}
  end

  defp open(port) do
    {:ok, s} = :gen_tcp.connect(~c"127.0.0.1", port, [:binary, packet: 4, active: false])
    s
  end

  defp hello, do: Tether.Test.Wire.hello("greeting")

  defp proof(id \\ "fuzz"),
    do: {:proof, nil, :erlang.term_to_binary(Tether.Test.Wire.said(%{id: id}))}

  # Send each frame, reading whatever comes back, until the server closes
  # or the frames run out. Every answer must be one Tether is allowed to
  # give; a crash on the far side shows up as a close with no refusal,
  # which is fine, but a listener that dies is not.
  defp spray(s, frames) do
    Enum.reduce_while(frames, :open, fn frame, _ ->
      case :gen_tcp.send(s, frame) do
        :ok -> {:cont, drain(s)}
        {:error, _} -> {:halt, :closed}
      end
    end)
  end

  defp drain(s) do
    case :gen_tcp.recv(s, 0, 30) do
      {:ok, frame} ->
        assert allowed?(Tether.Test.Wire.term(frame)), "unexpected frame from server"
        drain(s)

      {:error, :timeout} ->
        :open

      {:error, _} ->
        :closed
    end
  end

  defp allowed?({:ping, sent, handled}) when is_integer(sent) and is_integer(handled), do: true
  defp allowed?({:pong, sent, handled}) when is_integer(sent) and is_integer(handled), do: true
  defp allowed?({:ack, n}) when is_integer(n), do: true
  defp allowed?({:ready, _window, _proof}), do: true
  defp allowed?({:refused, _}), do: true
  defp allowed?({:welcome, _, _, _, _, _, _, _, _}), do: true
  defp allowed?({:reply, _, _}), do: true
  defp allowed?({:fail, _, _}), do: true
  defp allowed?(:replaced), do: true
  defp allowed?(_), do: false

  ## Generators

  # Atoms that already exist, plus names that never will: a `[:safe]`
  # decode must refuse those rather than make them.
  defp atom_name,
    do:
      member_of([:hello, :proof, :call, :cast, :reply, :ping, :me, :shout, :greeting, nil, true])

  defp leaf do
    one_of([
      atom_name(),
      integer(),
      float(),
      binary(max_length: 64),
      constant(self()),
      constant(make_ref()),
      constant(fn -> :ok end),
      constant(%URI{})
    ])
  end

  defp any_term do
    tree(leaf(), fn child ->
      one_of([
        list_of(child, max_length: 6),
        list_of(child, max_length: 6) |> map(&List.to_tuple/1),
        map_of(child, child, max_length: 4),
        tuple({child, child}) |> map(fn {a, b} -> [a | b] end)
      ])
    end)
  end

  # Envelopes shaped like Tether's, with hostile insides.
  defp envelope do
    one_of([
      any_term(),
      tuple({constant(:hello), any_term(), any_term(), any_term(), any_term()}),
      tuple({constant(:hello), constant(1), constant(:greeting), any_term(), binary(length: 32)}),
      # This revision's, with versions that are and are not a list of them.
      tuple(
        {constant(:hello), constant(5), constant("greeting"), binary(max_length: 140),
         binary(length: 32)}
      ),
      tuple(
        {constant(:hello), constant(5), any_term(), list_of(integer(), max_length: 40),
         binary(length: 32)}
      ),
      tuple({constant(:hello), integer(), any_term(), any_term(), any_term()}),
      tuple({constant(:proof), any_term()}),
      tuple({constant(:proof), any_term(), binary(max_length: 64)}),
      tuple({constant(:proof), binary(length: 32), map(any_term(), &:erlang.term_to_binary/1)}),
      tuple({constant(:call), any_term(), any_term()}),
      tuple({constant(:call), integer(), tuple({constant(:me)})}),
      tuple({constant(:call), integer(), any_term()}),
      tuple({constant(:call), integer(), any_term(), one_of([constant(nil), integer()])}),
      # This revision's shape: the message its own encoded bytes. Some of
      # these reach the handler, as anything a client sends may.
      tuple(
        {constant(:call), integer(0..1_000), map(any_term(), &:erlang.term_to_binary/1),
         one_of([constant(nil), integer(1..5_000)])}
      ),
      tuple({constant(:cast), constant(1), map(any_term(), &:erlang.term_to_binary/1)}),
      tuple({constant(:cancel), any_term()}),
      constant(:here),
      tuple({constant(:cast), any_term()}),
      tuple({constant(:cast), integer(), any_term()}),
      tuple({constant(:cast), constant(1), tuple({constant(:shout), any_term()})}),
      tuple({constant(:ack), any_term()}),
      tuple({constant(:ack), integer()}),
      tuple({constant(:reply), integer(), any_term()}),
      # Bare, as heartbeats once were: now not an envelope.
      constant(:ping),
      constant(:pong),
      tuple({member_of([:ping, :pong]), any_term(), any_term()}),
      tuple({member_of([:ping, :pong]), integer(), integer()})
    ])
  end

  # Bytes that decode to an atom no one has made yet.
  defp new_atom do
    binary(min_length: 1, max_length: 40)
    |> map(fn name -> "zz_fuzz_" <> Base.encode16(name) end)
    |> map(fn name ->
      Process.put(:fuzz_atoms, [name | Process.get(:fuzz_atoms, [])])
      <<131, 118, byte_size(name)::16, name::binary>>
    end)
  end

  defp frame do
    frequency([
      {6, map(envelope(), &Tether.Codec.frame/1)},
      {2, map(envelope(), &mutate/1)},
      # A call, a cast or a reply whose own bytes are anything, an atom
      # no one has made included: refused alone, the connection kept.
      {1, map(raw_payload(), &:erlang.term_to_binary/1)},
      {1, new_atom()},
      {1, binary(max_length: 200)},
      {1, map(envelope(), &:erlang.term_to_binary(&1, compressed: 6))}
    ])
  end

  defp raw_payload do
    payload = one_of([binary(max_length: 60), new_atom()])

    one_of([
      tuple({constant(:call), integer(0..1_000), payload, constant(nil)}),
      tuple({constant(:cast), constant(1), payload}),
      tuple({constant(:reply), integer(0..1_000), payload})
    ])
  end

  # A valid frame with some bytes flipped or cut short.
  defp mutate(term) do
    bytes = Tether.Codec.frame(term)

    case :rand.uniform(3) do
      1 -> binary_part(bytes, 0, :rand.uniform(byte_size(bytes)))
      2 -> flip(bytes, :rand.uniform(4))
      3 -> bytes <> :crypto.strong_rand_bytes(:rand.uniform(8))
    end
  end

  defp flip(bytes, 0), do: bytes

  defp flip(bytes, n) do
    at = :rand.uniform(byte_size(bytes)) - 1
    <<head::binary-size(^at), _, rest::binary>> = bytes
    flip(<<head::binary, :rand.uniform(256) - 1, rest::binary>>, n - 1)
  end

  ## Invariants

  defp baseline(listener) do
    Process.put(:fuzz_atoms, [])
    %{listener: listener}
  end

  defp exists?(name) do
    _ = String.to_existing_atom(name)
    true
  rescue
    ArgumentError -> false
  end

  defp still_sound(%{listener: listener}, port, opts) do
    assert Process.alive?(listener), "the listener died"
    sent = Process.get(:fuzz_atoms, [])
    assert sent != [], "the fuzzer sent no unknown atoms"
    assert Enum.filter(sent, &exists?/1) == [], "an atom was made from the wire"

    assert eventually(fn ->
             Tether.peers(listener) |> Enum.reject(fn {id, _} -> id == "honest" end) == []
           end),
           "a hostile connection was left behind: #{inspect(Tether.peers(listener))}"

    {id, honest} = dial(port, opts)

    assert eventually(fn -> Tether.Test.Peers.info(honest).status == :up end),
           "an honest client was not served"

    assert {:ok, {:you, "honest", :paid}} = Tether.call(honest, :me)
    stop_supervised!(id)
  end

  # Make the atoms the code below makes once, lazily, so counting them
  # afterwards counts only what the wire made.
  defp warm(listener, port, opts) do
    {id, honest} = dial(port, opts)
    assert eventually(fn -> Tether.Test.Peers.info(honest).status == :up end)
    {:ok, _} = Tether.call(honest, :me)
    s = open(port)

    spray(s, [
      <<131, 100>>,
      :erlang.term_to_binary(:x, compressed: 6),
      :erlang.term_to_binary(hello())
    ])

    :gen_tcp.close(s)

    # And a hand-made session that gets as far as a call, where it can.
    s = open(port)
    :ok = :gen_tcp.send(s, :erlang.term_to_binary(hello()))
    {:ok, _welcome} = :gen_tcp.recv(s, 0, 1_000)

    unless opts[:secret] do
      :ok = :gen_tcp.send(s, :erlang.term_to_binary(proof()))
      {:ok, _ready} = :gen_tcp.recv(s, 0, 1_000)
      :ok = :gen_tcp.send(s, :erlang.term_to_binary(:here))

      spray(
        s,
        Enum.map(
          [{:call, 1, {:me}, nil}, {:call, 2, {:nope}, 100}, {:cast, 1, :me}],
          &:erlang.term_to_binary/1
        )
      )
    end

    :gen_tcp.close(s)
    stop_supervised!(id)

    assert eventually(fn -> Tether.peers(listener) == [] end),
           "left: #{inspect(Tether.peers(listener))}"
  end

  ## Properties

  describe "before the hello" do
    property "any frames, from a stranger" do
      {listener, port} = listen(secret: @secret)
      warm(listener, port, secret: @secret)
      base = baseline(listener)

      check all(frames <- list_of(frame(), min_length: 1, max_length: 5), max_runs: @runs) do
        s = open(port)
        spray(s, frames)
        :gen_tcp.close(s)
      end

      still_sound(base, port, secret: @secret)
    end
  end

  describe "after the hello, in place of the proof" do
    property "a client that says hello and then anything" do
      {listener, port} = listen(secret: @secret)
      warm(listener, port, secret: @secret)
      base = baseline(listener)

      check all(frames <- list_of(frame(), min_length: 1, max_length: 5), max_runs: @runs) do
        s = open(port)
        :ok = :gen_tcp.send(s, :erlang.term_to_binary(hello()))
        {:ok, welcome} = :gen_tcp.recv(s, 0, 1_000)

        assert {:welcome, 7, <<5::32, 6::32, 7::32>>, 1, <<1::32>>, <<1_048_576::32>>, theirs, _,
                _} =
                 :erlang.binary_to_term(welcome)

        assert :erlang.binary_to_term(theirs) == %{site: "here"}

        # Nothing it sends can be the proof: it does not hold the secret.
        assert spray(s, frames) == :closed or ready_never_came(s)
        :gen_tcp.close(s)
      end

      still_sound(base, port, secret: @secret)
    end
  end

  defp ready_never_came(s) do
    case :gen_tcp.recv(s, 0, 50) do
      {:ok, frame} -> not match?({:ready, _, _}, :erlang.binary_to_term(frame))
      {:error, _} -> true
    end
  end

  describe "once the connection is up" do
    # No secret, so a hand-made client can finish the handshake and reach
    # the handler, where its own clauses and plain data are all that stand
    # in the way.
    property "an authenticated client that sends anything" do
      test = self()

      {listener, port} =
        listen(
          handler: Tether.FuzzTest.Catch,
          authenticate: fn hello -> {:ok, hello.id, %{tier: :paid, test: test}} end
        )

      warm(listener, port, [])
      base = baseline(listener)

      check all(frames <- list_of(frame(), min_length: 1, max_length: 8), max_runs: @runs) do
        s = open(port)
        :ok = :gen_tcp.send(s, :erlang.term_to_binary(hello()))
        {:ok, _welcome} = :gen_tcp.recv(s, 0, 1_000)
        :ok = :gen_tcp.send(s, :erlang.term_to_binary(proof()))
        {:ok, ready} = :gen_tcp.recv(s, 0, 1_000)
        assert {:ready, window, _} = :erlang.binary_to_term(ready)
        assert {count, bytes} = :erlang.binary_to_term(window)
        assert is_integer(count) and count > 0 and is_integer(bytes) and bytes > 0
        # It is there: what it sends from now on is read.
        :ok = :gen_tcp.send(s, :erlang.term_to_binary(:here))

        spray(s, frames)
        :gen_tcp.close(s)
      end

      still_sound(base, port, [])

      # Whatever reached the handler was plain data, and something did.
      reached = reached([])
      assert reached != [], "nothing the fuzzer sent reached a handler"

      for message <- reached,
          do: assert(Tether.Codec.plain?(message), "not plain: #{inspect(message)}")
    end
  end

  # Handlers run in their own processes, after the frame is read: the
  # first may come a moment after the fuzzer is done, on a slow machine.
  defp reached(acc) do
    receive do
      {:reached, message} -> reached([message | acc])
    after
      if(acc == [], do: 5_000, else: 0) -> acc
    end
  end

  describe "many at once" do
    property "connections that interleave hostile frames" do
      {listener, port} = listen(secret: @secret)
      warm(listener, port, secret: @secret)
      base = baseline(listener)

      check all(
              batches <- list_of(list_of(frame(), max_length: 4), min_length: 2, max_length: 20),
              max_runs: div(@runs, 5) + 1
            ) do
        batches
        |> Task.async_stream(
          fn frames ->
            s = open(port)
            :gen_tcp.send(s, :erlang.term_to_binary(hello()))
            spray(s, frames)
            :gen_tcp.close(s)
          end,
          # Bursts past the listen backlog are their own finding
          # (findings_test.exs); here, a handful at a time.
          max_concurrency: 4
        )
        |> Stream.run()
      end

      still_sound(base, port, secret: @secret)
    end
  end
end
