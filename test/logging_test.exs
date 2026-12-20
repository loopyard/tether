defmodule Tether.LoggingTest.Handler do
  @moduledoc false
  # The listener's side: calls and casts that fail, every time.
  @behaviour Tether.Handler

  @impl true
  def handle_call(:boom, _peer), do: raise("boom on purpose")
  # Not plain data: its caller is told :bad_reply.
  def handle_call(:lie, _peer), do: {:not_plain, self()}

  @impl true
  def handle_cast(:crash, _peer), do: raise("crash on purpose")
end

defmodule Tether.LoggingTest do
  @moduledoc """
  How much a peer that misbehaves can make the other side log: the other
  side decides how many of its messages fail or are refused, so it must
  not decide how many lines are written. A connection logs one line for
  each kind of trouble, however many times it comes.
  """
  # The tests count the lines capture_log hears, and it hears every
  # test's: nothing else may log meanwhile.
  use ExUnit.Case, async: false

  import ExUnit.CaptureLog
  import Tether.Test.Helpers

  alias Tether.LoggingTest.Handler
  alias Tether.Test.{ServerHandler, Wire}

  @secret "SUPERSECRET-" <> String.duplicate("x", 30)

  defp listen(opts) do
    {:ok, listener} = Tether.listen(opts ++ [transport: :tcp, port: 0])
    on_exit(fn -> Tether.stop(listener) end)
    listener
  end

  defp connect(listener, opts) do
    {:ok, client} =
      Tether.connect(
        opts ++
          [
            transport: :tcp,
            host: "127.0.0.1",
            port: Tether.address(listener),
            backoff_ms: {20, 100}
          ]
      )

    on_exit(fn -> Tether.stop(client) end)
    wait_up(client)
  end

  # The connection closing, or the first answer to an honest call.
  defp until_closed(s) do
    case Wire.recv_term(s, 1_000) do
      {:ok, {:fail, _, reason}} when reason in [:refused, :not_understood] -> until_closed(s)
      {:ok, term} -> if Wire.unasked?(term), do: until_closed(s), else: {:ok, term}
      other -> other
    end
  end

  test "50 raising calls, bad replies or raising casts: one line each connection" do
    for {what, line} <- [
          boom: "raised",
          lie: "reply that is not plain data",
          crash: "raised"
        ] do
      l = listen(protocol: "logging", handler: Handler, secret: @secret)
      c = connect(l, protocol: "logging", secret: @secret)

      log =
        capture_log(fn ->
          for _ <- 1..50 do
            case what do
              :crash -> :ok = Tether.cast(c, :crash)
              call -> {:error, _} = Tether.call(c, call)
            end
          end

          :ok = Tether.sync(c)
          # Lets time pass, so a second line would be written if one were.
          Process.sleep(100)
        end)

      lines = log |> String.split("\n") |> Enum.count(&(&1 =~ line and &1 =~ "[error]"))
      assert lines == 1, "#{what}: #{lines} lines\n#{log}"
    end
  end

  test "a peer that keeps sending what is refused is logged once" do
    listener = listen(protocol: "demo", handler: ServerHandler, anyone: true)
    {s, {:ready, 1}} = Wire.handshake(Tether.address(listener), protocol: "demo")

    log =
      capture_log(fn ->
        for n <- 1..50, do: :ok = Wire.send_term(s, {:call, n, {:launch, :missiles}, nil})
        for n <- 1..50, do: :ok = Wire.send_term(s, {:cast, n, {:launch, self()}})
        :ok = Wire.send_term(s, {:call, 51, {:grant, "a"}, nil})
        assert {:ok, {:reply, 51, _}} = until_closed(s)
      end)

    assert length(String.split(log, "refused a")) == 2, log
  end

  # Whoever connects decides how often authenticate: fails and what it
  # is given: the log gets a line now and then, and never the hello.
  describe "an authenticate that keeps failing" do
    test "is logged once with a count to follow, and never with the hello" do
      listener =
        listen(
          protocol: "demo",
          anyone: true,
          authenticate: fn %{id: id} -> {:ok, id} end
        )

      # The last line said, by any test before this one, is forgotten.
      :atomics.put(:persistent_term.get(Tether.Callback), 1, 0)

      log =
        capture_log(fn ->
          for _ <- 1..5 do
            assert {s, {:refused, :not_allowed}} =
                     Wire.handshake(Tether.address(listener),
                       protocol: "demo",
                       hello: %{password: "hunter2-from-peer"}
                     )

            :gen_tcp.close(s)
          end
        end)

      assert [_, said] = String.split(log, "authenticate raised FunctionClauseError")
      refute said =~ "authenticate raised"
      refute log =~ "hunter2"
    end
  end
end
