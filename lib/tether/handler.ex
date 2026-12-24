defmodule Tether.Handler do
  @moduledoc """
  What one side does with the messages the other side sends: a module with
  `handle_call/2` and `handle_cast/2`, matched in function heads as a
  `GenServer`'s are.

      defmodule Coffee.Headquarters do
        @behaviour Tether.Handler

        @impl true
        def handle_call({:charge, card, cents}, peer) when is_binary(card) and cents in 1..50_000,
          do: Coffee.GiftCards.charge(card, cents, peer)

        @impl true
        def handle_cast({:sale, till, cents}, peer) when is_integer(cents),
          do: Coffee.Ledger.record(peer.id, till, cents)
      end

  Give it to a client or a listener as `handler:`. What `handle_call/2`
  returns is the reply the caller gets as `{:ok, reply}`; what
  `handle_cast/2` returns is ignored.

  ## A message no clause matches is refused

  The function heads are the list of what this side understands. A
  message none of them matches is not a crash: a call is answered
  `{:error, :not_understood}`, a cast is dropped, and each is a
  `[:tether, :refused]` telemetry event with `reason: :not_understood`.
  So an older side simply does not understand a newer side's new message,
  and says so.

  The same holds for a message naming an atom this side's code has never
  loaded, which can't be decoded here at all: a call is answered
  `{:error, :not_understood}`, a cast is dropped, and each is a
  `[:tether, :refused]` event with `reason: :undecodable`. Each message
  travels as bytes of its own, so only that message fails and the
  connection stays up. A reply this side can't decode is
  `{:error, :reply_not_understood}` to its caller.

  That holds for the `FunctionClauseError` of `handle_call/2` or
  `handle_cast/2` itself. One raised by a function they call is a failure
  of the handler like any other: the caller gets `{:error, :raised}`.

  ## Check what you are given

  The other side is not trusted, and nothing describes a message but the
  clause that matches it. Tether promises only that a message is plain
  data: binaries, numbers, atoms that already exist on this machine, and
  proper lists, tuples and maps of them, at most 16 deep and no bigger
  than `max_frame_bytes:`. Never a process id, a reference, a port, a
  function or a struct. Whether a field is a string, how long it is, and
  whether a number is in range is for the guards in the function head:

      def handle_call({:charge, card, cents}, _peer)
          when is_binary(card) and byte_size(card) <= 19 and cents in 1..50_000

  ## No state, and its own process

  Each call runs in a process of its own, at most `max_calls:` at a time,
  and is stopped at its caller's deadline or `call_handler_timeout:`, and
  when its connection ends: hand work that must not stop halfway to a
  process of your own. Casts
  run one at a time, in the order they were sent. Nothing is kept between
  one message and the next: a handler that needs to remember sends the
  message to a process of yours that does.

  ## A call doesn't wait for the casts before it

  Casts wait their turn; calls don't. A call starts as soon as it
  arrives, so it can run before a cast that the same process sent just
  before it has been handled, unlike two messages to one `GenServer`.
  To order a call after earlier casts on the same connection, wait
  for `Tether.sync/2` first. The receiver also acknowledges casts it
  refused or whose handler raised.

  ## The peer

  The second argument says who sent the message (`t:peer/0`): `:id` (what
  `authenticate:` gave, on a listener), `:hello` (what the other side
  said when it connected), `:assigns` (this side's own), `:version` (the
  version of the protocol the two sides agreed on when they connected)
  and `:pid` (the connection's process, to call or cast back on).

      def handle_call({:charge, card, cents}, %{version: 1}), do: ...
      def handle_call({:charge, card, cents, currency}, %{version: 2}), do: ...
  """

  @typedoc """
  The peer a message came from: its id (from `authenticate:` on a
  listener), the other side's hello, this side's `assigns:`, the version
  of the protocol both sides speak on this connection, and the
  connection's pid.
  """
  @type peer :: %{
          id: term(),
          hello: map() | nil,
          assigns: term(),
          version: pos_integer(),
          pid: pid()
        }

  @doc """
  Answers a call. What it returns is the caller's `{:ok, reply}`, and has
  to be plain data and fit in a frame the caller reads (its
  `max_frame_bytes:`), or the caller gets `{:error, :bad_reply}`.
  """
  @callback handle_call(message :: term(), peer()) :: term()

  @doc "Takes a cast. What it returns is ignored."
  @callback handle_cast(message :: term(), peer()) :: term()

  @doc """
  Decides on a stream the other side opened (`Tether.Stream.open/3`),
  from what it said the stream is for, `open`. It runs in a process of
  its own, as a call's handler does.

  `{:accept, fun}` accepts it: `fun` is run with the stream in the same
  process, which owns it, and when `fun` returns this side's direction is
  closed. `{:refuse, reason}` refuses it, and the opener is given
  `{:error, {:refused, reason}}`; `reason` is plain data of at most 1 KB.
  No clause for `open`, or no `handle_stream/2` at all, is a refusal
  `:not_understood`; one that raises is `:raised`, and anything else it
  returns `:bad_reply`.

  The stream counts in `max_streams:` until `fun` has returned. Once the
  stream is reset, by either side, `fun` has 5 seconds to return, and its
  process is then killed (one opened with `resume:` has its pause's time,
  if that is longer). That can't be trapped, and no `after` block runs:
  cleanup that may take longer belongs in a process that is not linked to
  this one and monitors it. A handler that gave its stream away with
  `Tether.Stream.controlling_process/2` is not told of the reset, and is
  killed all the same.
  """
  @callback handle_stream(open :: term(), peer()) ::
              {:accept, (Tether.Stream.t() -> term())} | {:refuse, reason :: term()}

  @optional_callbacks handle_call: 2, handle_cast: 2, handle_stream: 2

  @doc false
  # Runs `handler.fun(message, peer)`: `{:ok, result}`, or
  # `:not_understood` when the handler has no such function or no clause
  # of it matches `message`. Anything else it raises goes on to the caller.
  #
  # "No clause matched" is the function's own `:function_clause`: the top
  # of the stack is that function, called with these two arguments. One
  # raised by a function it calls has that function on top, and is a
  # failure like any other.
  @spec run(module(), :handle_call | :handle_cast | :handle_stream, term(), peer()) ::
          {:ok, term()} | :not_understood
  def run(handler, fun, message, peer) do
    if function_exported?(handler, fun, 2) do
      try do
        {:ok, apply(handler, fun, [message, peer])}
      rescue
        error in FunctionClauseError ->
          case {error, __STACKTRACE__} do
            {%{module: ^handler, function: ^fun, arity: 2}, [{^handler, ^fun, top, _} | _]}
            when top == 2 or top == [message, peer] ->
              :not_understood

            _ ->
              reraise error, __STACKTRACE__
          end
      end
    else
      :not_understood
    end
  end
end
