defmodule Tether.Telemetry do
  @moduledoc """
  What Tether tells `:telemetry`, for watching it in production.

    * `[:tether, :connection, :up | :down | :replaced]`: a peer
      connected or disconnected. Measurements: `%{}` for up; for a
      connection that ended, `:duration`, how long it was up (native time
      units). Metadata: `:name` (the protocol's), `:role`, `:id`,
      `:version` (the version of the protocol the two sides speak; nil
      when there is no connection), `:revision` (the revision of
      Tether's wire they speak, likewise; every event that has
      `:version` has it too), `:reason` (for down: `:closed`,
      `:silent`, `:overloaded`, `:kicked` by `Tether.kick/1`, and so on).
    * `[:tether, :connection, :stats]`: at every heartbeat of a
      connection that is up (`heartbeat_ms:`, 15 s), what it holds, as
      `Tether.info/1` says it. Measurements: `:pending`, `:running`,
      `:running_bytes`, `:syncs`, `:unacknowledged`,
      `:unacknowledged_bytes`, `:unhandled`, `:send_queue`, `:bytes_in`
      and `:bytes_out` (on this connection so far), `:quiet_ms`, `:up_ms`,
      `:unanswered_pings`, and `:rtt_ms` and `:answered_ms` once a ping
      has been answered. Metadata: `:name`,
      `:role`, `:id`, `:version`. A gauge per connection: chart the send
      queue or the round trip from it without polling.
    * `[:tether, :busy]`: something was turned away at a limit.
      Measurements: `%{count: 1}`. Metadata: `:name`, `:role`, `:id`,
      `:version`, `:what` and `:limit`: this side's `:call`, `:cast` or
      `:sync` was not sent (`{:error, :busy}`), at `:max_waiting`,
      `:cast_window` (the casts not yet acknowledged, by count or bytes)
      or `:max_send_queue_bytes`; or the other side's call was answered
      busy (`:call_in`), at `:max_calls`, `:max_call_bytes` or (all of a
      listener's connections together) `:max_listener_bytes`; or this
      side's `Tether.Stream.open/3` was not sent (`:stream`), at
      `:max_streams` or `:max_send_queue_bytes`; or the other side's
      stream was refused `:busy` (`:stream_in`) at `:max_listener_bytes`.
    * `[:tether, :call, :start | :stop]`: a call this side made was
      sent, and then answered, failed, timed out, was cut off, or its
      caller went away. The pair is the one `:telemetry.span/3` gives,
      emitted by the connection's process (the call leaves and its answer
      comes back there, not in the caller's), and joined by
      `:telemetry_span_context`. Start measurements: `:monotonic_time`,
      `:system_time`. Stop measurements: `:monotonic_time`, `:duration`
      (both native time units). Metadata: `:name`, `:role`, `:id`,
      `:version`, `:message` (its name: the atom it is, or the atom its
      tuple starts with, or nil), `:telemetry_span_context`, and on stop
      `:result` (`:ok` when a reply came, or the error the caller was
      given; `:caller_gone` when the caller went before it). The caller
      decodes the reply after this; one it can't decode is a
      `[:tether, :refused]` event with `what: :reply`, and is
      `{:error, :reply_not_understood}` to it. A call refused before it is sent
      (`:busy`, `:disconnected`, invalid) has no events.
      There is no `:exception`: a call does not raise.
    * `[:tether, :cast, :unacknowledged]`: a connection ended with casts
      sent on it and not acknowledged. Measurements: `%{count: n}`.
      Metadata: `:name`, `:role`, `:id`.
    * `[:tether, :refused]`: something the other side sent was refused.
      Measurements: `%{count: 1}`. Metadata: `:name`, `:role`, `:id`, `:version`,
      `:what` (`:hello`, `:call`, `:cast`, `:reply` or `:stream`),
      `:reason`: for a hello, why the handshake refused it; for a stream
      the other side opened, the name of the reason it was refused (the
      handler's, or `:busy`, `:raised`, `:bad_reply`, `:not_understood`,
      `:no_handler`); `:said_again` for a call's
      number repeated; `:not_plain`
      for a message that is not plain data, `:undecodable` for one whose
      bytes this side can't decode (an atom its code has never loaded,
      most often: the other side's code is newer), `:not_understood` for
      one no clause of this side's handler matched, `:no_handler` on a
      side with none.
    * `[:tether, :stream, :open]`: a stream was accepted
      (`Tether.Stream`). Measurements: `%{count: 1}`. Metadata: `:name`,
      `:role`, `:id`, `:version`, `:stream` (the stream's id on its
      connection, as `Tether.streams/1` gives it, which pairs this event
      with its `:close`), `:open` (the name of what it was opened with,
      as a message's), `:side` (`:opened` by this side, or `:accepted`
      by it).
    * `[:tether, :stream, :close]`: a stream that was open is over.
      Measurements: `:duration` (native time units), `:bytes_in`,
      `:bytes_out` (of the stream's own bytes). Metadata as for
      `:open`, and `:reason`: `:normal` (both directions closed and
      read), `:reset` (by this side), `:remote_reset`, `:closed` (its
      owner ended, the other direction still open), `:owner_down`,
      `:timeout` (a send waited too long) or `:disconnected`. A stream
      opened with `resume:` has an `:open` and a `:close` for each
      connection it crosses, and two more of its own:
    * `[:tether, :stream, :pause]`: its connection ended, and it waits
      for another. Measurements: `:held`, the bytes sent and not known to
      be read. Metadata: `:name`, `:role`, `:id`, `:version`, `:open` and
      `:side`.
    * `[:tether, :stream, :resume]`: it carries on. Measurements:
      `:duration`, how long it waited (native time units). Metadata as
      for `:pause`.
    * `[:tether, :handler, :start | :stop | :exception]`: a handler of
      this side's ran, in the process it runs in, through
      `:telemetry.span/3`. Metadata: `:name`, `:role`, `:id`, `:what`
      (`:call` or `:cast`), `:message`, `:telemetry_span_context`, and on
      exception `:kind`, `:reason`, `:stacktrace`. Measurements are
      `:telemetry.span/3`'s. A handler stopped at its time has neither
      `:stop` nor `:exception`; it has `[:tether, :handler, :timeout]`.
    * `[:tether, :handler, :failed]`: a handler of this side's raised,
      or a call's gave a reply that is not plain data. Only the
      first on a connection is logged; every one is an event.
      Measurements: `%{count: 1}`. Metadata: `:name`, `:role`, `:id`,
      `:what` (`:call` or `:cast`), `:message`, `:reason` (`:raised` or
      `:bad_reply`).
    * `[:tether, :handler, :timeout]`: a handler of this side's ran past
      its time and was stopped: a call's past its caller's deadline or
      `call_handler_timeout:`, a cast's past `cast_handler_timeout:` (which also closes
      the connection as `:stuck`). Measurements: `%{count: 1}`.
      Metadata: `:name`, `:role`, `:id`, `:what` (`:call` or `:cast`),
      `:message`.
  """

  # What `[:tether, :connection, :stats]` measures: numbers of
  # `Tether.info/1`'s.
  @stats [
    :pending,
    :running,
    :running_bytes,
    :syncs,
    :unacknowledged,
    :unacknowledged_bytes,
    :unhandled,
    :send_queue,
    :bytes_in,
    :bytes_out,
    :quiet_ms,
    :up_ms,
    :rtt_ms,
    :answered_ms,
    :unanswered_pings
  ]

  # The event's `:duration`, for a connection that ended, is how long it
  # was up: from `up_at` in what the core said (monotonic milliseconds, as
  # it read its clock) to now.
  @doc false
  @spec connection(map(), :up | :down | :replaced, term()) :: :ok
  def connection(state, status, reason) do
    measurements =
      case state do
        %{up_at: at} when is_integer(at) and status != :up ->
          %{
            duration:
              System.monotonic_time() - System.convert_time_unit(at, :millisecond, :native)
          }

        _ ->
          %{}
      end

    :telemetry.execute(
      [:tether, :connection, status],
      measurements,
      meta(state, %{reason: reason})
    )
  end

  @doc false
  @spec stats(map(), map()) :: :ok
  def stats(state, info) do
    measurements =
      info
      |> Map.take(@stats)
      |> Map.reject(fn {_key, value} -> value == nil end)

    :telemetry.execute([:tether, :connection, :stats], measurements, meta(state, %{}))
  end

  @doc false
  @spec busy(map(), :call | :cast | :sync | :call_in | :stream | :stream_in, atom()) :: :ok
  def busy(state, what, limit) do
    :telemetry.execute(
      [:tether, :busy],
      %{count: 1},
      meta(state, %{what: what, limit: limit})
    )
  end

  # Both events of a call are emitted in the connection's process, and
  # are joined by the call's number on it: no state is kept here. `at` is
  # when the call was sent, as the core read its clock (monotonic
  # milliseconds).
  @doc false
  @spec call_start(map(), atom(), non_neg_integer(), integer()) :: :ok
  def call_start(state, message, ref, at) do
    :telemetry.execute(
      [:tether, :call, :start],
      %{
        monotonic_time: System.convert_time_unit(at, :millisecond, :native),
        system_time: System.system_time()
      },
      meta(state, %{message: message, telemetry_span_context: {self(), ref}})
    )
  end

  @doc false
  @spec call(map(), atom(), non_neg_integer(), integer(), {:ok, term()} | {:error, term()}) ::
          :ok
  def call(state, message, ref, at, answer) do
    stopped = System.monotonic_time()
    started = System.convert_time_unit(at, :millisecond, :native)

    result =
      case answer do
        {:ok, _} -> :ok
        {:error, reason} -> reason
      end

    :telemetry.execute(
      [:tether, :call, :stop],
      %{monotonic_time: stopped, duration: stopped - started},
      meta(state, %{message: message, result: result, telemetry_span_context: {self(), ref}})
    )
  end

  # Runs one handler of this side's, in its own process. `meta` is
  # `handler_meta/1`'s. Raises, throws and exits go on, after the
  # `:exception` event, to whoever catches them now.
  @doc false
  @spec handler(map(), :call | :cast, atom(), (-> result)) :: result when result: term()
  def handler(meta, what, message, fun) do
    meta = Map.merge(meta, %{what: what, message: message})
    :telemetry.span([:tether, :handler], meta, fn -> {fun.(), meta} end)
  end

  # What a handler's events say of its connection, taken in the
  # connection's process and handed to the handler's.
  @doc false
  @spec handler_meta(map()) :: map()
  def handler_meta(state), do: Map.take(state, [:name, :role, :id])

  # A stream accepted, by this side's handler or the other side's.
  @doc false
  @spec stream_open(map(), pos_integer(), atom(), :opened | :accepted) :: :ok
  def stream_open(state, stream, open, side) do
    :telemetry.execute(
      [:tether, :stream, :open],
      %{count: 1},
      meta(state, %{stream: stream, open: open, side: side})
    )
  end

  # A stream over: how long it was open (from `at`, as the core read its
  # clock, in milliseconds), its bytes each way, and why it ended.
  @doc false
  @spec stream_close(
          map(),
          pos_integer(),
          atom(),
          :opened | :accepted,
          integer(),
          non_neg_integer(),
          non_neg_integer(),
          atom()
        ) :: :ok
  def stream_close(state, stream, open, side, at, bytes_in, bytes_out, reason) do
    duration = System.monotonic_time() - System.convert_time_unit(at, :millisecond, :native)

    :telemetry.execute(
      [:tether, :stream, :close],
      %{duration: duration, bytes_in: bytes_in, bytes_out: bytes_out},
      meta(state, %{stream: stream, open: open, side: side, reason: reason})
    )
  end

  # A stream that outlives its connection (`Tether.Stream.open/3`'s
  # `resume:`) waits for the next: `held` bytes are kept to send again.
  @doc false
  @spec stream_pause(map(), atom(), :opened | :accepted, non_neg_integer()) :: :ok
  def stream_pause(meta, open, side, held) do
    :telemetry.execute(
      [:tether, :stream, :pause],
      %{held: held},
      Map.merge(meta, %{open: open, side: side})
    )
  end

  # And is carried on, having waited `ms`.
  @doc false
  @spec stream_resume(map(), atom(), :opened | :accepted, non_neg_integer()) :: :ok
  def stream_resume(meta, open, side, ms) do
    :telemetry.execute(
      [:tether, :stream, :resume],
      %{duration: System.convert_time_unit(ms, :millisecond, :native)},
      Map.merge(meta, %{open: open, side: side})
    )
  end

  @doc false
  @spec unacknowledged(map(), pos_integer()) :: :ok
  def unacknowledged(state, count) do
    :telemetry.execute([:tether, :cast, :unacknowledged], %{count: count}, meta(state, %{}))
  end

  @doc false
  @spec refused(map(), :hello | :call | :cast | :reply | :stream, term()) :: :ok
  def refused(state, what, reason) do
    :telemetry.execute(
      [:tether, :refused],
      %{count: 1},
      meta(state, %{what: what, reason: reason})
    )
  end

  @doc false
  @spec failed(map(), :call | :cast, atom(), :raised | :bad_reply) :: :ok
  def failed(state, what, message, reason) do
    :telemetry.execute(
      [:tether, :handler, :failed],
      %{count: 1},
      meta(state, %{what: what, message: message, reason: reason})
    )
  end

  @doc false
  @spec timeout(map(), :call | :cast, atom() | nil) :: :ok
  def timeout(state, what, message) do
    :telemetry.execute(
      [:tether, :handler, :timeout],
      %{count: 1},
      meta(state, %{what: what, message: message})
    )
  end

  defp meta(state, extra) do
    Map.merge(
      %{
        name: state.name,
        role: state.role,
        id: state.id,
        version: state.version,
        revision: state.revision
      },
      extra
    )
  end
end
