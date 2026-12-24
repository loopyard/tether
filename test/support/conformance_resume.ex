defmodule Tether.Conformance.Resume do
  @moduledoc """
  Replays one trace of formal/tla/Resume.tla (through ResumeTrace.tla)
  through `Tether.Resume`, or a module with its functions: both sides of
  one stream, and what is on its way between them as real bytes.

  Each action of the model is the call below. What a side says must be
  what the model has it say, and the bytes themselves must arrive in
  order. After every step the abstraction (`side/1`) of each side must
  equal the model's.
  """

  import Tether.Conformance, only: [walk: 3, same: 4]

  # The byte at offset `at` of what a side sends: no two alike.
  @letters %{"o" => ?a, "a" => ?A}

  def replay(trace, constants, impl) do
    new = %{
      "o" => impl.new(constants["WinO"], 1_000),
      "a" => impl.new(constants["WinA"], 1_000)
    }

    # `newest`: the leg `a` had last. `late`: the hellos of legs cut
    # before `a` read them.
    acc = %{r: new, net: %{"o" => "", "a" => ""}, newest: 0, late: %{}}

    walk(trace, acc, fn action, before, now, acc ->
      with {:ok, acc} <- act(impl, action, before, now, acc), do: check(now, acc)
    end)
  end

  # ---- the actions ----

  defp act(_impl, %{"a" => "Init"}, nil, _now, acc), do: {:ok, acc}

  defp act(impl, %{"a" => "Open"}, _before, _now, acc) do
    {hello, r} = impl.hello(acc.r["o"])
    {:ok, acc |> put("o", r) |> send_to("a", hello)}
  end

  defp act(impl, %{"a" => "Accept"}, _before, now, acc) do
    with {:ok, acc} <- same("Resume.over?/1 of a", false, impl.over?(acc.r["a"]), acc),
         {:ok, acc} <- same("Resume.stale?/2", false, impl.stale?(acc.newest, now["n"]), acc),
         {:ok, acc} <- link(impl, "a", %{acc | newest: now["n"]}) do
      {hello, r} = impl.hello(acc.r["a"])
      {:ok, acc |> put("a", r) |> send_to("o", hello)}
    end
  end

  defp act(impl, %{"a" => "Greeted"}, _before, _now, acc), do: link(impl, "o", acc)

  # `a` ends the leg with nothing more to say on it, or refuses one.
  defp act(impl, %{"a" => "Close"}, _before, _now, acc) do
    with {:ok, acc} <- same("Resume.over?/1 of a", true, impl.over?(acc.r["a"]), acc),
         do: same("Resume.next/2 of a", nil, impl.next(acc.r["a"], 1), acc)
  end

  defp act(impl, %{"a" => "Refused"}, _before, _now, acc) do
    acc = %{acc | net: %{"o" => "", "a" => ""}}
    same("Resume.over?/1 of a", true, impl.over?(acc.r["a"]), acc)
  end

  defp act(impl, %{"a" => "Settled"}, _before, _now, acc) do
    with {:ok, acc} <- same("what o has yet to read of the leg", "", acc.net["o"], acc) do
      case impl.settled(acc.r["o"]) do
        {:ok, r} -> {:ok, put(%{acc | net: %{"o" => "", "a" => ""}}, "o", r)}
        other -> {:error, "Resume.settled/1", {:ok, :_}, other}
      end
    end
  end

  defp act(_impl, %{"a" => "Cut"}, before, now, acc) do
    late =
      if now["late"] != before["late"],
        do: Map.put(acc.late, now["n"], acc.net["a"]),
        else: acc.late

    {:ok, %{acc | net: %{"o" => "", "a" => ""}, late: late}}
  end

  # The hello of a leg that is gone. The keeper leaves alone one for a
  # stream that is over, and one from before the newest leg.
  defp act(impl, %{"a" => "Late", "n" => n}, _before, now, acc) do
    {hello, late} = Map.pop!(acc.late, n)
    acc = %{acc | late: late}

    if impl.over?(acc.r["a"]) or impl.stale?(acc.newest, n) do
      same("the newest leg a has had", now["newest"], acc.newest, acc)
    else
      with {:ok, r} <- impl.link(acc.r["a"], hello) do
        {_hello, r} = impl.hello(r)
        same("the newest leg a has had", now["newest"], n, put(%{acc | newest: n}, "a", r))
      end
    end
  end

  defp act(impl, %{"a" => "Offer", "side" => s}, before, _now, acc) do
    byte = <<letter(s, before["r"][s]["takenIn"])>>

    case impl.offer(acc.r[s], byte) do
      {"", r} -> {:ok, put(acc, s, r)}
      {rest, _r} -> {:error, "what Resume.offer/2 has no room for", "", rest}
    end
  end

  defp act(impl, %{"a" => "Finish", "side" => s}, _before, _now, acc),
    do: {:ok, put(acc, s, impl.finish(acc.r[s]))}

  defp act(impl, %{"a" => "Abort", "side" => s}, _before, _now, acc) do
    with {:ok, acc} <- same("Resume.complete?/1", false, impl.complete?(acc.r[s]), acc),
         do: {:ok, put(acc, s, impl.abort(acc.r[s], "why"))}
  end

  # What is read is the other side's bytes, in order, from the first.
  defp act(impl, %{"a" => "Take", "side" => s}, before, now, acc) do
    {bytes, r} = impl.take(acc.r[s])

    expected =
      for at <- before["r"][s]["read"]..(now["r"][s]["read"] - 1)//1,
          into: "",
          do: <<letter(other(s), at)>>

    same("what Resume.take/1 gives", expected, IO.iodata_to_binary(bytes), put(acc, s, r))
  end

  defp act(impl, %{"a" => "Say", "side" => s}, _before, now, acc) do
    model = List.last(now["net"][other(s)])

    case impl.next(acc.r[s], 1) do
      {said, r} ->
        acc = acc |> put(s, r) |> send_to(other(s), impl.encode(said))
        same("what Resume.next/2 says", said(model, s), said, acc)

      nil ->
        {:error, "what Resume.next/2 says", said(model, s), nil}
    end
  end

  defp act(impl, %{"a" => "Came", "side" => s}, before, _now, acc) do
    model = said(hd(before["net"][s]), other(s))

    with {:ok, said, {rest, 0}} <- impl.decode(impl.more(impl.reading(), acc.net[s])),
         {:ok, acc} <- same("what Resume.decode/1 reads", model, said, acc),
         {:ok, r} <- impl.came(acc.r[s], said) do
      {:ok, put(%{acc | net: Map.put(acc.net, s, rest)}, s, r)}
    else
      {:error, _what, _expected, _actual} = error -> error
      other -> {:error, "Resume.came/2 of #{inspect(model)}", {:ok, :_}, other}
    end
  end

  defp act(_impl, action, _before, _now, _acc),
    do: {:error, "an action this replay does not know", "a known action", action}

  defp link(impl, s, acc) do
    size = impl.hello_bytes()
    <<hello::binary-size(^size), rest::binary>> = acc.net[s]

    case impl.link(acc.r[s], hello) do
      {:ok, r} -> {:ok, put(%{acc | net: Map.put(acc.net, s, rest)}, s, r)}
      other -> {:error, "Resume.link/2 at #{s}", {:ok, :_}, other}
    end
  end

  defp said(%{"t" => "byte", "at" => at}, from), do: {:bytes, <<letter(from, at)>>}
  defp said(%{"t" => "taken", "read" => read}, _from), do: {:taken, read}
  defp said(%{"t" => "end"}, _from), do: :end
  defp said(%{"t" => "reset"}, _from), do: {:reset, "why"}
  defp said(%{"t" => "done", "what" => what}, _from), do: {:done, atom(what)}

  defp put(acc, s, r), do: %{acc | r: Map.put(acc.r, s, r)}

  defp send_to(acc, s, bytes),
    do: %{acc | net: Map.update!(acc.net, s, &(&1 <> IO.iodata_to_binary(bytes)))}

  defp other("o"), do: "a"
  defp other("a"), do: "o"

  defp letter(s, at), do: @letters[s] + at

  defp atom("end"), do: :end
  defp atom("reset"), do: :reset

  # ---- the abstraction ----

  defp check(now, acc) do
    with {:ok, acc} <- same("side o, abstracted", model(now["r"]["o"]), side(acc.r["o"]), acc),
         do: same("side a, abstracted", model(now["r"]["a"]), side(acc.r["a"]), acc)
  end

  defp model(r) do
    %{
      window: r["window"],
      agreed: r["agreed"],
      taken_in: r["takenIn"],
      written: r["written"],
      furthest: r["furthest"],
      held_from: r["heldFrom"],
      # What is held, by the queue it is in.
      carried: r["written"] - r["heldFrom"],
      waiting: r["takenIn"] - r["written"],
      upto: r["upto"],
      ended: r["ended"],
      reset: r["reset"],
      said: set(r["said"]),
      ever: set(r["ever"]),
      acked: set(r["acked"]),
      got: r["got"],
      read: r["read"],
      unread: r["got"] - r["read"],
      told: r["told"],
      their_end: r["theirEnd"],
      their_reset: r["theirReset"],
      heard: MapSet.new(r["heard"], &heard/1),
      owes: Enum.map(r["owes"], &atom/1),
      answered: set(r["answered"])
    }
  end

  defp side(r) do
    r
    |> Map.take([
      :window,
      :agreed,
      :taken_in,
      :written,
      :furthest,
      :held_from,
      :upto,
      :ended,
      :got,
      :read,
      :told,
      :their_end,
      :owes
    ])
    |> Map.merge(%{
      carried: held(r.carried),
      waiting: held(r.waiting),
      reset: r.reset != nil,
      their_reset: r.their_reset != nil,
      unread: r.unread_bytes,
      said: MapSet.new(r.said),
      ever: MapSet.new(r.ever),
      acked: MapSet.new(r.acked),
      heard: MapSet.new(r.heard),
      answered: MapSet.new(r.answered)
    })
  end

  defp heard([what]), do: atom(what)
  defp heard(["done", what]), do: {:done, atom(what)}

  defp set(list), do: MapSet.new(list, &atom/1)
  defp held(queue), do: queue |> :queue.to_list() |> IO.iodata_length()
end
