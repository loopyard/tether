defmodule Tether.InfoTest do
  @moduledoc """
  What `Tether.info/1` says of the link under a connection: where the
  other side is, the TLS session it runs in, and whether its pings are
  answered.
  """
  use ExUnit.Case, async: true

  import Tether.Test.Helpers

  alias Tether.Test.{Greeter, Listening}

  @moduletag :capture_log

  @fast [heartbeat_ms: 100, dead_after_ms: 5_000]
  @secret :crypto.strong_rand_bytes(32)

  # A listener, a client over `transport`, and the listener's peer for
  # that client.
  defp pair(transport) do
    {listen_at, dial_at} = where(transport)

    {:ok, listener} =
      Tether.listen(
        listen_at ++
          [protocol: "greeting", handler: Greeter, authenticate: fn _ -> {:ok, "c", %{}} end] ++
          @fast
      )

    on_exit(fn -> Tether.stop(listener) end)

    {:ok, client} =
      Tether.connect(dial_at.(listener) ++ [protocol: "greeting", backoff_ms: {20, 200}] ++ @fast)

    on_exit(fn -> Tether.stop(client) end)
    wait_up(client)
    {listener, client, Listening.peers(listener) |> hd() |> elem(1)}
  end

  defp where(:tls) do
    {[transport: :tls, secret: @secret, ip: "127.0.0.1", port: 0],
     &[transport: :tls, secret: @secret, host: "127.0.0.1", port: Tether.address(&1)]}
  end

  defp where(:tcp) do
    {[transport: :tcp, anyone: true, ip: "127.0.0.1", port: 0],
     &[transport: :tcp, anyone: true, host: "127.0.0.1", port: Tether.address(&1)]}
  end

  defp where(:local) do
    path = Path.join(private_dir(), "s.sock")

    {[transport: :local, anyone: true, path: path],
     fn _ -> [transport: :local, anyone: true, path: path] end}
  end

  defp where(:memory) do
    at = {:info, make_ref()}

    {[transport: :memory, anyone: true, address: at],
     fn _ -> [transport: :memory, anyone: true, address: at] end}
  end

  describe "the other side's address and the TLS session" do
    test "over TLS: each side has the other's address, and both the same session" do
      {listener, client, server} = pair(:tls)
      {:ok, c} = Tether.info(client)
      {:ok, s} = Tether.info(server)

      assert {{127, 0, 0, 1}, port} = c.address
      assert port == Tether.address(listener)
      assert {{127, 0, 0, 1}, client_port} = s.address
      assert is_integer(client_port) and client_port != port

      assert %{version: :"tlsv1.3", cipher: "TLS_" <> _} = c.tls
      assert s.tls == c.tls
    end

    test "over TCP: the address, and no session" do
      {_listener, client, server} = pair(:tcp)
      assert {:ok, %{address: {{127, 0, 0, 1}, _}, tls: nil}} = Tether.info(client)
      assert {:ok, %{address: {{127, 0, 0, 1}, _}, tls: nil}} = Tether.info(server)
    end

    test "over a Unix socket or in memory: neither" do
      for transport <- [:local, :memory] do
        {_listener, client, server} = pair(transport)
        assert {:ok, %{address: nil, tls: nil}} = Tether.info(client), "#{transport}"
        assert {:ok, %{address: nil, tls: nil}} = Tether.info(server), "#{transport}"
      end
    end

    test "are forgotten when the connection ends" do
      {listener, client, _server} = pair(:tls)
      :ok = Tether.stop(listener)
      assert eventually(fn -> match?({:ok, %{status: :down}}, Tether.info(client)) end)
      assert {:ok, %{address: nil, tls: nil}} = Tether.info(client)
    end
  end

  describe "pings" do
    test "count up unanswered while the other side is stopped, and back to none when it answers" do
      {_listener, client, server} = pair(:tcp)

      # A ping each heartbeat, each answered.
      assert eventually(fn -> answered(client) != nil end)
      assert {:ok, %{unanswered_pings: n}} = Tether.info(client)
      assert n in [0, 1]

      # The other side stops: pings go on and none is answered, though it
      # is still within dead_after_ms.
      :sys.suspend(server)

      try do
        assert eventually(fn -> unanswered(client) >= 3 end)
        answered = answered(client)
        assert eventually(fn -> answered(client) > answered end)
      after
        :sys.resume(server)
      end

      # It answers every one it was sent, and the count goes back down.
      assert eventually(fn -> unanswered(client) <= 1 and answered(client) < 100 end)
      assert {:ok, %{status: :up, connections: 1}} = Tether.info(client)
    end
  end

  defp answered(peer) do
    {:ok, %{answered_ms: ms}} = Tether.info(peer)
    ms
  end

  defp unanswered(peer) do
    {:ok, %{unanswered_pings: n}} = Tether.info(peer)
    n
  end
end
