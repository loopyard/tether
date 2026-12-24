defmodule Tether.Resume do
  @moduledoc false
  # One side of a stream that outlives its connection (`Tether.Stream.open/3`
  # with `resume:`), as data: what it has sent that the other side may not
  # have, what it has got and not read, and what to say next. Pure:
  # `Tether.Stream.Keeper` asks, and does what is to be done.
  #
  # Such a stream crosses on one ordinary stream after another, a *leg*
  # each, one on every connection. Each byte has an offset, counted from
  # the stream's first, which means the same on every leg.
  #
  # A leg starts with a hello from each side: `got`, the bytes it has
  # received in all, and `read`, how many of those were read. The other
  # side then sends from `got`: nothing is lost, for it holds every byte
  # past `read` until it is told it was read, and nothing is repeated, for
  # `got` is exact: what was on its way when the last leg ended never
  # arrives, since no one reads that leg any more.
  #
  # What a side holds here is bounded: at most `window` bytes got and not
  # read, and at most `window` bytes sent that the other side has not said
  # were read, the smaller of the two sides' windows both times. (The leg
  # has a window of its own, held by its peer while there is a connection:
  # not here.)
  #
  # An end (`close/1`) and a reset are said again on each leg until the
  # other side says it has them (`{:done, _}`), so neither is lost with
  # the leg it was said on. A stream is complete (`complete?/1`) for a side
  # that knows everything has crossed, both ways, and over (`over?/1`) once
  # it has also said so on the leg it is on. What is said after it was
  # complete changes nothing: a reset then would undo a clean end.
  #
  # ## On the wire, inside a leg (docs/wire.md)
  #
  #     hello              got::64, read::64, window::32, ms::32
  #     {:bytes, bytes}    0, size::32, bytes
  #     {:taken, read}     1, read::64
  #     :end               2
  #     {:reset, reason}   3, size::16, reason
  #     {:done, :end}      4
  #     {:done, :reset}    5

  @max_window 0x7FFFFFFF
  @max_offset 0xFFFFFFFFFFFFFFFF
  @max_reason 1_024
  @hello_bytes 24
  # The most bytes of small sends held as one.
  @joined 4_096

  @type t :: map()
  @type what :: :end | :reset
  @type said ::
          {:bytes, binary()}
          | {:taken, non_neg_integer()}
          | :end
          | {:reset, binary()}
          | {:done, what()}

  @doc "A stream not yet on a leg: this side's window, and how long it would wait."
  @spec new(pos_integer(), non_neg_integer()) :: t()
  def new(window, ms) do
    %{
      window: window,
      ms: ms,
      # Whether the two sides have settled on both (the first hello).
      agreed: false,
      # ---- what this side sends ----
      # Taken from its sender, to this offset; written on this leg, to
      # this one; and the furthest written on any.
      taken_in: 0,
      written: 0,
      furthest: 0,
      # Held from `held_from`: first what this leg has carried, then what
      # it has not.
      held_from: 0,
      carried: :queue.new(),
      waiting: :queue.new(),
      # The offset the other side lets this one send to.
      upto: 0,
      ended: false,
      reset: nil,
      # Which of :end and :reset were said on this leg, which on any, and
      # which the other side has said it has.
      said: [],
      ever: [],
      acked: [],
      # ---- what the other side sends ----
      got: 0,
      read: 0,
      # What this side last said it had read.
      told: 0,
      # One binary, appended to: a piece may be a byte, and a list of a
      # window of those would be many windows.
      unread: "",
      unread_bytes: 0,
      their_end: false,
      their_reset: nil,
      # Which of :end, :reset and {:done, _} the other side said on this
      # leg, each once at most.
      heard: [],
      # The other side's :end or :reset, to be told they came, and which
      # it was told of on this leg.
      owes: [],
      answered: []
    }
  end

  @doc """
  What this side says first on a leg, and the stream once it is said: the
  `read` in it is the last the other side was told, whatever is read
  before the leg is up.
  """
  @spec hello(t()) :: {binary(), t()}
  def hello(r), do: {<<r.got::64, r.read::64, r.window::32, r.ms::32>>, %{r | told: r.read}}

  @doc """
  Whether a leg on connection `at` is no newer than the last this side has
  had, on connection `newest`: a connection carries one leg of a stream.
  Each connection of a listener's client has a
  process of its own there, so one that has ended can still have its last
  frame to say after the next is up: acted on, it would take the stream
  back to a leg that is gone.
  """
  @spec stale?(at, at) :: boolean() when at: term()
  def stale?(newest, at), do: at <= newest

  @doc "The bytes of a hello."
  @spec hello_bytes() :: pos_integer()
  def hello_bytes, do: @hello_bytes

  @doc """
  On a leg whose other side said `hello`: what this side sends starts
  from what the other has got. `{:error, :broken}` for a hello that can't
  be true of this stream.
  """
  @spec link(t(), binary()) :: {:ok, t()} | {:error, :broken}
  def link(r, <<got::64, read::64, window::32, ms::32>>) do
    if agrees?(r, window, ms) and possible?(r, got, read) do
      r = if r.agreed, do: r, else: %{r | window: min(r.window, window), ms: min(r.ms, ms)}
      all = :queue.join(r.carried, r.waiting)
      # Past what it has got only when it reset the stream, and what it
      # hadn't got was let go: there is nothing left to send it.
      from = max(got, r.held_from)

      {:ok,
       %{
         r
         | agreed: true,
           held_from: from,
           written: from,
           carried: :queue.new(),
           waiting: drop(all, from - r.held_from),
           upto: read + r.window,
           said: [],
           heard: [],
           owes: owed(r),
           answered: []
       }}
    else
      {:error, :broken}
    end
  end

  def link(_r, _hello), do: {:error, :broken}

  # Settled once, on the first leg, and the same on every other.
  defp agrees?(%{agreed: true} = r, window, ms), do: window == r.window and ms == r.ms
  defp agrees?(_r, window, _ms), do: window >= 1 and window <= @max_window

  # It has at least what it was known to have, and no more than was
  # written to it; and it has read no less than it said.
  defp possible?(r, got, read) do
    (r.their_reset != nil or got >= r.held_from) and got <= r.furthest and read <= got and
      (not r.agreed or read >= r.upto - r.window)
  end

  defp owed(r) do
    if(r.their_end, do: [:end], else: []) ++ if(r.their_reset != nil, do: [:reset], else: [])
  end

  # ---- what this side sends ----

  @doc "How many more bytes this side may take from its sender now."
  @spec room(t()) :: non_neg_integer()
  def room(r), do: max(r.upto - r.taken_in, 0)

  @doc """
  Takes what there is room for of `bytes`, to be held until the other side
  has read them: `{rest, r}`.
  """
  @spec offer(t(), binary()) :: {binary(), t()}
  def offer(r, bytes) do
    n = min(byte_size(bytes), room(r))

    if n == 0 do
      {bytes, r}
    else
      <<now::binary-size(^n), rest::binary>> = bytes
      {rest, %{r | taken_in: r.taken_in + n, waiting: join(r.waiting, now)}}
    end
  end

  # Small sends one after another are held as one, not as many.
  defp join(waiting, now) do
    case :queue.out_r(waiting) do
      {{:value, last}, rest} when byte_size(last) + byte_size(now) <= @joined ->
        :queue.in(<<last::binary, now::binary>>, rest)

      _ ->
        :queue.in(now, waiting)
    end
  end

  @doc "This side sends no more: said after every byte before it."
  @spec finish(t()) :: t()
  def finish(r), do: %{r | ended: true}

  @doc """
  This side resets the stream: said after every byte taken before it. What
  the other side sent and no one read is dropped, and so is what comes.
  """
  @spec abort(t(), binary()) :: t()
  def abort(r, reason), do: leave(%{r | reset: reason})

  @doc """
  What to say next on this leg, at most `most` bytes of the stream in it:
  `{said, r}`, or nil with nothing to say.
  """
  @spec next(t(), pos_integer()) :: {said(), t()} | nil
  def next(r, most) do
    cond do
      r.owes != [] -> {{:done, hd(r.owes)}, answer(r, hd(r.owes))}
      # It reset the stream: it wants nothing more.
      r.their_reset != nil -> nil
      tell?(r) -> {{:taken, r.read}, %{r | told: r.read}}
      not :queue.is_empty(r.waiting) -> carry(r, most)
      r.ended and unsaid?(r, :end) -> {:end, say(r, :end)}
      r.reset != nil and unsaid?(r, :reset) -> {{:reset, r.reset}, say(r, :reset)}
      true -> nil
    end
  end

  defp answer(r, what), do: %{r | owes: tl(r.owes), answered: [what | r.answered]}

  # Once half the window has been read since it was last said.
  defp tell?(r), do: not r.their_end and r.read - r.told >= max(1, div(r.window, 2))

  defp unsaid?(r, what), do: not :lists.member(what, r.said) and not :lists.member(what, r.acked)

  defp say(r, what) do
    ever = if :lists.member(what, r.ever), do: r.ever, else: [what | r.ever]
    %{r | said: [what | r.said], ever: ever}
  end

  defp carry(r, most) do
    {{:value, bytes}, waiting} = :queue.out(r.waiting)

    {now, waiting} =
      if byte_size(bytes) <= most do
        {bytes, waiting}
      else
        <<now::binary-size(^most), rest::binary>> = bytes
        {now, :queue.in_r(rest, waiting)}
      end

    written = r.written + byte_size(now)

    {{:bytes, now},
     %{
       r
       | waiting: waiting,
         carried: :queue.in(now, r.carried),
         written: written,
         furthest: max(r.furthest, written)
     }}
  end

  # ---- what the other side sends ----

  @doc """
  The other side said this on the leg. `{:error, reason}` for what an
  honest one never says: `:overloaded` for bytes past the window, else
  `:broken`.
  """
  @spec came(t(), said()) :: {:ok, t()} | {:error, :overloaded | :broken}
  def came(r, {:bytes, bytes}) do
    n = byte_size(bytes)

    cond do
      r.their_end or r.their_reset != nil -> {:error, :broken}
      r.got + n > r.told + r.window -> {:error, :overloaded}
      # This side reset it: no one will read them.
      r.reset != nil -> {:ok, %{r | got: r.got + n, read: r.got + n}}
      true -> {:ok, kept(r, bytes, n)}
    end
  end

  def came(r, {:taken, read}) do
    if read >= r.upto - r.window and read <= r.written,
      do: {:ok, let_go(%{r | upto: read + r.window}, read)},
      else: {:error, :broken}
  end

  # Said again on each leg until it is acknowledged, and once on each: a
  # second is no honest side's.
  def came(r, :end) do
    with {:ok, r} <- hear(r, :end), do: {:ok, owe(%{r | their_end: true}, :end)}
  end

  # One that comes when both have the other's end was sent by a side that
  # hadn't heard so: it is told that it came, and nothing is undone.
  def came(r, {:reset, reason}) do
    with {:ok, r} <- hear(r, :reset) do
      if complete?(r),
        do: {:ok, owe(r, :reset)},
        else: {:ok, let_go(owe(%{r | their_reset: reason}, :reset), r.taken_in)}
    end
  end

  # It has this side's end, and so every byte before it. It may have had
  # it on an earlier leg, and say so before this side has said it again.
  def came(r, {:done, what} = done) do
    if :lists.member(what, r.ever) do
      with {:ok, r} <- hear(r, done) do
        acked = if :lists.member(what, r.acked), do: r.acked, else: [what | r.acked]
        {:ok, let_go(%{r | acked: acked}, r.taken_in)}
      end
    else
      {:error, :broken}
    end
  end

  defp hear(r, what) do
    if :lists.member(what, r.heard),
      do: {:error, :broken},
      else: {:ok, %{r | heard: [what | r.heard]}}
  end

  # The other side is told once on each leg that its end or reset came.
  defp owe(r, what) do
    if :lists.member(what, r.owes) or :lists.member(what, r.answered),
      do: r,
      else: %{r | owes: r.owes ++ [what]}
  end

  defp kept(r, bytes, n) do
    unread = <<r.unread::binary, bytes::binary>>
    %{r | got: r.got + n, unread: unread, unread_bytes: r.unread_bytes + n}
  end

  # Holds nothing before the offset `to` any more.
  defp let_go(r, to) when to <= r.held_from, do: r

  defp let_go(r, to) when to <= r.written,
    do: %{r | held_from: to, carried: drop(r.carried, to - r.held_from)}

  defp let_go(r, to),
    do: %{
      r
      | held_from: to,
        written: to,
        carried: :queue.new(),
        waiting: drop(r.waiting, to - r.written)
    }

  # The queue without its first `n` bytes. Once for each `:taken`, so once
  # for each half a window, whatever sizes the bytes were sent in.
  defp drop(queue, 0), do: queue
  defp drop(queue, n), do: :queue.from_list(skip(:queue.to_list(queue), n))

  defp skip([bytes | rest], n) when byte_size(bytes) <= n, do: skip(rest, n - byte_size(bytes))

  defp skip([bytes | rest], n) do
    <<_gone::binary-size(^n), left::binary>> = bytes
    [left | rest]
  end

  defp skip([], 0), do: []

  @doc "All that came and was not read, taken: `{bytes, r}`."
  @spec take(t()) :: {binary(), t()}
  def take(r), do: {r.unread, %{r | unread: "", unread_bytes: 0, read: r.got}}

  @doc "Bytes this side holds that the other may not have read."
  @spec held(t()) :: non_neg_integer()
  def held(r), do: r.taken_in - r.held_from

  @doc """
  Whether everything has crossed, and this side knows: each has the
  other's end, or one of them the other's reset. The other side may not
  know yet.
  """
  @spec complete?(t()) :: boolean()
  def complete?(r) do
    r.their_reset != nil or :lists.member(:reset, r.acked) or
      (r.their_end and :lists.member(:end, r.acked))
  end

  @doc "Whether it is complete, and the other side has been told so on this leg."
  @spec over?(t()) :: boolean()
  def over?(r), do: r.owes == [] and complete?(r)

  @doc "What came and was not read is dropped: no one will."
  @spec leave(t()) :: t()
  def leave(r), do: %{r | unread: "", unread_bytes: 0, read: r.got}

  @doc """
  The other side says it is over, by ending the leg or by having forgotten
  the stream: so it has all that this side sent, and this side all of its.
  `{:error, :broken}` if this side has not ended it either way.
  """
  @spec settled(t()) :: {:ok, t()} | {:error, :broken}
  def settled(r) do
    if r.their_reset != nil or r.reset != nil or (r.ended and r.their_end),
      do: {:ok, let_go(%{r | owes: [], acked: [:end, :reset]}, r.taken_in)},
      else: {:error, :broken}
  end

  # ---- the bytes of it ----

  @doc "What was said, as it goes on the leg."
  @spec encode(said()) :: iodata()
  def encode({:bytes, bytes}), do: [<<0, byte_size(bytes)::32>>, bytes]
  def encode({:taken, read}), do: <<1, read::64>>
  def encode(:end), do: <<2>>
  def encode({:reset, reason}), do: [<<3, byte_size(reason)::16>>, reason]
  def encode({:done, :end}), do: <<4>>
  def encode({:done, :reset}), do: <<5>>

  @typedoc "What of a leg's bytes is not yet whole: some bytes, and how many are left of a piece."
  @type reading :: {binary(), non_neg_integer()}

  @doc "Nothing read of a leg yet."
  @spec reading() :: reading()
  def reading, do: {"", 0}

  @doc """
  The next thing said in a leg's bytes: `{:ok, said, reading}`, `{:more,
  reading}` when the rest has not come, or `{:error, :broken}`. A piece of
  the stream is given as it comes, not held until it is whole.
  """
  @spec decode(reading()) :: {:ok, said(), reading()} | {:more, reading()} | {:error, :broken}
  def decode({"", left}), do: {:more, {"", left}}

  def decode({bytes, left}) when left > 0 do
    n = min(left, byte_size(bytes))
    <<now::binary-size(^n), rest::binary>> = bytes
    {:ok, {:bytes, now}, {rest, left - n}}
  end

  def decode({<<0, 0::32, _::binary>>, 0}), do: {:error, :broken}
  def decode({<<0, n::32, rest::binary>>, 0}), do: decode({rest, n})

  def decode({<<1, read::64, rest::binary>>, 0}) when read <= @max_offset,
    do: {:ok, {:taken, read}, {rest, 0}}

  def decode({<<2, rest::binary>>, 0}), do: {:ok, :end, {rest, 0}}

  def decode({<<3, n::16, _::binary>>, 0}) when n > @max_reason, do: {:error, :broken}

  def decode({<<3, n::16, reason::binary-size(n), rest::binary>>, 0}),
    do: {:ok, {:reset, reason}, {rest, 0}}

  def decode({<<4, rest::binary>>, 0}), do: {:ok, {:done, :end}, {rest, 0}}
  def decode({<<5, rest::binary>>, 0}), do: {:ok, {:done, :reset}, {rest, 0}}
  def decode({<<tag, _::binary>>, 0}) when tag > 5, do: {:error, :broken}
  def decode(reading), do: {:more, reading}

  @doc "`bytes` more of the leg came."
  @spec more(reading(), binary()) :: reading()
  def more({"", left}, bytes), do: {bytes, left}
  def more({held, left}, bytes), do: {held <> bytes, left}
end
