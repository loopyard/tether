defmodule Tether.Test.ScriptedLink do
  @moduledoc false
  # A link with no socket under it, for driving Tether.Handshake's own
  # client/4 and server/4 at each other (or at a side written by hand)
  # inside one test, with a binding the test chooses. Every frame either
  # side sends is copied to the test process, so it sees the wire.
  # test/handshake_model_test.exs and test/revisions_test.exs use it.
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
    Kernel.send(s.tap, {:tap, s.side, bytes})
    Kernel.send(s.to, {:scripted, s.out, bytes})
    :ok
  end

  @impl true
  def recv(%{in: ref}, timeout) do
    receive do
      {:scripted, ^ref, bytes} -> {:ok, bytes}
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
