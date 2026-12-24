defmodule Tether.Conformance.Mutants do
  @moduledoc """
  Copies of `Tether.Casts` and `Tether.Calls` with one deliberate
  mistake each, for test/conformance_mutants_test.exs: the replay of the
  model's traces must catch every one, or it is not tying the model to
  the code.
  """

  defmodule CastsDue do
    @moduledoc "Acknowledges at more than half a window handled, not at half (an off-by-one)."
    defdelegate sender(w, b), to: Tether.Casts
    defdelegate next(s, size), to: Tether.Casts
    defdelegate sent(s, seq, m, size), to: Tether.Casts
    defdelegate acked(s, n), to: Tether.Casts
    defdelegate unacknowledged(s), to: Tether.Casts
    defdelegate settled?(s, seq), to: Tether.Casts
    defdelegate receiver(w, b), to: Tether.Casts
    defdelegate arrived(r, seq, size), to: Tether.Casts
    defdelegate check(r, sent), to: Tether.Casts
    defdelegate handled(r, seq), to: Tether.Casts
    defdelegate heartbeat(r), to: Tether.Casts

    def due(%{handled: handled, told: told, received: received, window: window} = r) do
      if handled > told and (handled == received or handled - told > max(div(window, 2), 1)),
        do: {:ack, handled, %{r | told: handled}},
        else: nil
    end
  end

  defmodule CastsWindow do
    @moduledoc "Busy only past a whole window, one cast late (an off-by-one)."
    defdelegate sender(w, b), to: Tether.Casts
    defdelegate sent(s, seq, m, size), to: Tether.Casts
    defdelegate acked(s, n), to: Tether.Casts
    defdelegate unacknowledged(s), to: Tether.Casts
    defdelegate settled?(s, seq), to: Tether.Casts
    defdelegate receiver(w, b), to: Tether.Casts
    defdelegate arrived(r, seq, size), to: Tether.Casts
    defdelegate check(r, sent), to: Tether.Casts
    defdelegate handled(r, seq), to: Tether.Casts
    defdelegate due(r), to: Tether.Casts
    defdelegate heartbeat(r), to: Tether.Casts

    def next(%{next: next, acked: acked, window: window, bytes: bytes, used: used}, size) do
      cond do
        size > bytes -> {:error, :too_big}
        next - acked > window or used + size > bytes -> {:error, :busy}
        true -> {:ok, next + 1}
      end
    end
  end

  defmodule CastsAckBytes do
    @moduledoc "Lets the casts acknowledged go, but not their bytes: the byte window never drains."
    defdelegate sender(w, b), to: Tether.Casts
    defdelegate next(s, size), to: Tether.Casts
    defdelegate sent(s, seq, m, size), to: Tether.Casts
    defdelegate unacknowledged(s), to: Tether.Casts
    defdelegate settled?(s, seq), to: Tether.Casts
    defdelegate receiver(w, b), to: Tether.Casts
    defdelegate arrived(r, seq, size), to: Tether.Casts
    defdelegate check(r, sent), to: Tether.Casts
    defdelegate handled(r, seq), to: Tether.Casts
    defdelegate due(r), to: Tether.Casts
    defdelegate heartbeat(r), to: Tether.Casts

    def acked(s, n) do
      with {:ok, acked} <- Tether.Casts.acked(s, n), do: {:ok, %{acked | used: s.used}}
    end
  end

  defmodule CastsArrivedBytes do
    @moduledoc "Weighs a cast's bytes only once it is past the window: one too many is taken."
    defdelegate sender(w, b), to: Tether.Casts
    defdelegate next(s, size), to: Tether.Casts
    defdelegate sent(s, seq, m, size), to: Tether.Casts
    defdelegate acked(s, n), to: Tether.Casts
    defdelegate unacknowledged(s), to: Tether.Casts
    defdelegate settled?(s, seq), to: Tether.Casts
    defdelegate receiver(w, b), to: Tether.Casts
    defdelegate check(r, sent), to: Tether.Casts
    defdelegate handled(r, seq), to: Tether.Casts
    defdelegate due(r), to: Tether.Casts
    defdelegate heartbeat(r), to: Tether.Casts

    def arrived(r, seq, size) do
      if seq === r.received + 1 and r.received - r.handled < r.window and r.used < r.bytes,
        do: {:ok, %{r | received: seq, used: r.used + size, sizes: :queue.in(size, r.sizes)}},
        else: Tether.Casts.arrived(r, seq, size)
    end
  end

  defmodule CastsCheck do
    @moduledoc "Trusts a heartbeat's count without looking: a lost last cast is never found."
    defdelegate sender(w, b), to: Tether.Casts
    defdelegate next(s, size), to: Tether.Casts
    defdelegate sent(s, seq, m, size), to: Tether.Casts
    defdelegate acked(s, n), to: Tether.Casts
    defdelegate unacknowledged(s), to: Tether.Casts
    defdelegate settled?(s, seq), to: Tether.Casts
    defdelegate receiver(w, b), to: Tether.Casts
    defdelegate arrived(r, seq, size), to: Tether.Casts
    defdelegate handled(r, seq), to: Tether.Casts
    defdelegate due(r), to: Tether.Casts
    defdelegate heartbeat(r), to: Tether.Casts

    def check(_r, _sent), do: :ok
  end

  defmodule CallsLimit do
    @moduledoc "Lets one more than the limit wait (an off-by-one)."
    defdelegate new(limit), to: Tether.Calls
    defdelegate answered(c, ref), to: Tether.Calls
    defdelegate gone(c, who), to: Tether.Calls
    defdelegate ended(c), to: Tether.Calls
    defdelegate size(c), to: Tether.Calls

    def next(%{next: next, waiting: waiting, limit: limit}),
      do: if(map_size(waiting) <= limit, do: {:ok, next}, else: {:error, :busy})

    def asked(%{next: ref, waiting: waiting} = calls, ref, who, kept),
      do: %{calls | next: ref + 1, waiting: Map.put(waiting, ref, {who, kept})}
  end

  defmodule CallsEnded do
    @moduledoc "Starts numbering again from 0 when a connection ends: refs reused."
    defdelegate new(limit), to: Tether.Calls
    defdelegate next(c), to: Tether.Calls
    defdelegate asked(c, ref, who, kept), to: Tether.Calls
    defdelegate answered(c, ref), to: Tether.Calls
    defdelegate gone(c, who), to: Tether.Calls
    defdelegate size(c), to: Tether.Calls

    def ended(calls) do
      {taken, calls} = Tether.Calls.ended(calls)
      {taken, %{calls | next: 0}}
    end
  end

  defmodule CoreForgetsCall do
    @moduledoc "When a connection ends, one of the calls waiting on it is told nothing."
    defdelegate new(config), to: Tether.Peer.Core
    defdelegate phase(core), to: Tether.Peer.Core

    def handle(core, event) do
      {next, effects} = Tether.Peer.Core.handle(core, event)

      case Enum.find_index(effects, &match?({:reply, _, {:error, :interrupted}}, &1)) do
        nil -> {next, effects}
        i -> {next, List.delete_at(effects, i)}
      end
    end
  end

  defmodule CoreCallsWhileDown do
    @moduledoc "Takes a call while there is no connection, to send on the next: a call that left, told as nothing."
    defdelegate new(config), to: Tether.Peer.Core
    defdelegate phase(core), to: Tether.Peer.Core

    def handle(%{status: :down} = core, {:request, {caller, _} = from, {:call, _, _}, now}) do
      ref = core.calls.next
      who = {:call, ref}
      kept = {from, %{name: :ask}, false, now}

      {%{core | calls: Tether.Calls.asked(core.calls, ref, who, kept)}, [{:monitor, who, caller}]}
    end

    def handle(core, event), do: Tether.Peer.Core.handle(core, event)
  end

  defmodule CoreKeepsHandlers do
    @moduledoc "Keeps the handlers of a connection that ended, as the peer once did."
    defdelegate new(config), to: Tether.Peer.Core
    defdelegate phase(core), to: Tether.Peer.Core

    def handle(core, event) do
      {next, effects} = Tether.Peer.Core.handle(core, event)

      if core.status == :up and next.status != :up and not next.stopped,
        do:
          {%{next | running: core.running}, Enum.reject(effects, &match?({:kill_handler, _}, &1))},
        else: {next, effects}
    end
  end

  defmodule CoreRegistersAtReady do
    @moduledoc "Asks the listener for the id as the handshake ends, before the client has said :here: the bug of revision 3."
    defdelegate new(config), to: Tether.Peer.Core
    defdelegate phase(core), to: Tether.Peer.Core

    def handle(core, {:handshaken, {:ok, _}} = event) do
      {next, effects} = Tether.Peer.Core.handle(core, event)
      {next, effects ++ [:register]}
    end

    def handle(core, event), do: Tether.Peer.Core.handle(core, event)
  end

  defmodule CoreUpAtReady do
    @moduledoc "Is up as soon as its handshake is done, without waiting for :here."
    defdelegate new(config), to: Tether.Peer.Core
    defdelegate phase(core), to: Tether.Peer.Core

    def handle(%{arriving: true, status: :down} = core, {:armed, now}) do
      {core, asks} = Tether.Peer.Core.handle(core, {:data, Tether.Codec.frame(:here), now})
      {core, up} = Tether.Peer.Core.handle(core, {:registered, :ok, now})
      {core, (asks -- [:register]) ++ up}
    end

    def handle(core, event), do: Tether.Peer.Core.handle(core, event)
  end

  defmodule CoreSilentClient do
    @moduledoc "A client that is up and never says :here."
    defdelegate new(config), to: Tether.Peer.Core
    defdelegate phase(core), to: Tether.Peer.Core

    def handle(core, event) do
      {next, effects} = Tether.Peer.Core.handle(core, event)
      {next, Enum.reject(effects, &match?({:send, :here, _}, &1))}
    end
  end

  defmodule CoreAnswersLate do
    @moduledoc "Sends a handler's answer even when its call was cancelled or its connection is gone."
    defdelegate new(config), to: Tether.Peer.Core
    defdelegate phase(core), to: Tether.Peer.Core

    def handle(%{status: :up, running: running} = core, {:answer, handler, frame, _} = event)
        when not is_map_key(running.handlers, handler) do
      {next, effects} = Tether.Peer.Core.handle(core, event)
      {next, effects ++ [{:send, frame, Tether.Codec.encode(frame)}]}
    end

    def handle(core, event), do: Tether.Peer.Core.handle(core, event)
  end

  # Tether.Resume, but for the functions a mutant has of its own.
  defmodule ResumeCopy do
    @moduledoc false
    defmacro __using__(but: names) do
      for {name, arity} <- Tether.Resume.__info__(:functions), name not in names do
        args = Macro.generate_arguments(arity, __MODULE__)

        quote do
          def unquote(name)(unquote_splicing(args)),
            do: Tether.Resume.unquote(name)(unquote_splicing(args))
        end
      end
    end
  end

  defmodule ResumeFromRead do
    @moduledoc "Sends from what the other side has read, not from what it got: bytes come twice."
    use ResumeCopy, but: [:link]

    def link(r, <<_got::64, read::64, rest::binary>>),
      do: Tether.Resume.link(r, <<read::64, read::64, rest::binary>>)
  end

  defmodule ResumeToldLate do
    @moduledoc "Takes what was read while a leg was opening as told: the other side waits for ever."
    use ResumeCopy, but: [:link]

    def link(r, hello) do
      with {:ok, r} <- Tether.Resume.link(r, hello), do: {:ok, %{r | told: r.read}}
    end
  end

  defmodule ResumeEndOnce do
    @moduledoc "Doesn't say an end again on the next leg: one lost with its connection is never heard."
    use ResumeCopy, but: [:link]

    def link(r, hello) do
      with {:ok, next} <- Tether.Resume.link(r, hello), do: {:ok, %{next | said: r.said}}
    end
  end

  defmodule ResumeAnyLeg do
    @moduledoc "Takes the hello of a leg that is gone, after a newer one: the bug a slow machine found."
    use ResumeCopy, but: [:stale?]
    def stale?(_newest, _at), do: false
  end

  defmodule ResumeForgetsDone do
    @moduledoc "Doesn't say again that it has the other side's end or reset."
    use ResumeCopy, but: [:link]

    def link(r, hello) do
      with {:ok, r} <- Tether.Resume.link(r, hello), do: {:ok, %{r | owes: []}}
    end
  end

  defmodule ResumeEchoes do
    @moduledoc "Answers an end it has answered on this leg: the other side takes the second for a lie."
    use ResumeCopy, but: [:came]

    def came(r, :end) do
      with {:ok, r} <- Tether.Resume.came(r, :end), do: {:ok, %{r | owes: [:end]}}
    end

    def came(r, said), do: Tether.Resume.came(r, said)
  end

  defmodule ResumeUndone do
    @moduledoc "Takes a reset that comes once everything has crossed."
    use ResumeCopy, but: [:came]

    def came(r, {:reset, reason} = said) do
      with {:ok, r} <- Tether.Resume.came(r, said),
           do: {:ok, %{r | their_reset: r.their_reset || reason}}
    end

    def came(r, said), do: Tether.Resume.came(r, said)
  end

  defmodule ResumeOverEarly do
    @moduledoc "Is over once both have ended, before the other side is known to have it all."
    use ResumeCopy, but: [:came]

    def came(r, :end) do
      with {:ok, r} <- Tether.Resume.came(r, :end),
           do: {:ok, if(r.ended, do: %{r | acked: [:end | r.acked]}, else: r)}
    end

    def came(r, said), do: Tether.Resume.came(r, said)
  end
end
