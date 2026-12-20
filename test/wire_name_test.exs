defmodule Tether.WireNameTest do
  @moduledoc """
  The wire's own names: the prefix of every handshake proof's label, the
  TLS exporter label and the name in the certificate a listener with no
  identity makes for itself. Two peers that differ in one can't talk, so
  these are pinned here byte for byte. Changing one is a wire change
  (see .claude/skills/wire-change).
  """
  use ExUnit.Case, async: true

  alias Tether.{Authority, Handshake, Transport}

  @root Path.expand("..", __DIR__)
  @vectors Path.join(@root, "formal/handshake/vectors.json")

  # vectors.json as it is: the golden
  # vectors test/handshake_model_test.exs checks the code against.
  @vectors_sha256 "d0fd0aa1de64fa6ab3b54fcf6c55930ee15c49ac23de1e5cb9d46d869435d6d0"

  test "a proof's label starts \"tether \"" do
    secret = :crypto.strong_rand_bytes(32)
    t = :crypto.strong_rand_bytes(40)
    mac = :crypto.mac(:hmac, :sha256, secret, ["tether replaced", 0, <<byte_size(t)::32>>, t])
    assert Handshake.replaced_frame(secret, t) == {:replaced, mac}
    assert Handshake.replaced?(secret, t, mac)
  end

  test "the handshake's golden vectors are unchanged" do
    sha = :crypto.hash(:sha256, File.read!(@vectors)) |> Base.encode16(case: :lower)
    assert sha == @vectors_sha256
  end

  test "the TLS exporter label is EXPERIMENTAL-tether, and a generated certificate is named tether" do
    {:ok, listen} = Transport.listen(:tls, 0, ip: "127.0.0.1", anyone: true)
    {:ok, port} = Transport.port(listen)

    server =
      Task.async(fn ->
        {:ok, t} = Transport.accept(listen, 5_000)
        {:ok, t} = Transport.handshake(t, [], 5_000)

        {:ok, [exported]} =
          :ssl.export_key_materials(t.socket, ["EXPERIMENTAL-tether"], [:no_context], [32])

        Transport.close(t)
        exported
      end)

    {:ok, client} = Transport.connect(:tls, "127.0.0.1", port, [anyone: true], 5_000)
    {:ok, certificate} = :ssl.peercert(client.socket)
    assert Authority.name(certificate) == "tether"
    binding = Transport.binding(client)
    assert Task.await(server) == binding
    Transport.close(client)
    Transport.unlisten(listen)
  end
end
