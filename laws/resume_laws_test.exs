defmodule Tether.ResumeLawsTest do
  use ExUnit.Case, async: false
  use Lynx.Case

  alias Tether.Resume

  @moduletag timeout: :infinity

  # Tether.Resume as data: one side of a stream that outlives its
  # connection, from any well-formed one: a map whose offsets are
  # integers, with 0 <= told <= read <= got, unread_bytes the bytes
  # between read and got, none once this side has reset it, and a window
  # of at least 1 (other keys allowed).
  #
  # Proved: whatever bytes come, they are taken only when they fit the
  # window counted from what this side last said it had read, so it never
  # holds more than a window unread, and what it says it has got grows by
  # exactly their number; the other side's word that it has read less
  # than it said before, or more than it was sent, is refused; and there
  # is room for exactly the bytes up to what the other side lets it send,
  # and never less than none.
  #
  # Left out: which bytes they are. That none is lost
  # and none comes twice across legs is the model's (formal/tla/Resume.tla),
  # checked over every order of a few bytes and replayed through this code,
  # and test/resume_test.exs's over many; and what
  # Tether.Stream.Keeper does with the answers is held by tests.
  def side?(%{
        got: got,
        read: read,
        told: told,
        window: window,
        unread_bytes: unread_bytes,
        unread: unread,
        their_end: their_end,
        their_reset: _,
        reset: reset
      })
      when is_integer(got) and is_integer(read) and is_integer(told) and is_integer(window) and
             is_integer(unread_bytes) and is_boolean(their_end) and is_binary(unread) and
             0 <= told and told <= read and
             read <= got and unread_bytes === got - read and window >= 1 and
             (reset === nil or read === got),
      do: true

  def side?(_), do: false

  def sender?(%{taken_in: taken_in, upto: upto, written: written, window: window})
      when is_integer(taken_in) and is_integer(upto) and is_integer(written) and
             is_integer(window),
      do: true

  def sender?(_), do: false

  def got(%{got: got}), do: got
  def told(%{told: told}), do: told
  def window(%{window: window}), do: window
  def unread(%{unread_bytes: unread_bytes}), do: unread_bytes
  def upto(%{upto: upto}), do: upto
  def written(%{written: written}), do: written
  def taken_in(%{taken_in: taken_in}), do: taken_in

  def came_ok?(r, size, {:ok, t}),
    do:
      side?(t) and got(t) === got(r) + size and got(t) <= told(r) + window(r) and
        unread(t) <= window(r) and told(t) === told(r) and window(t) === window(r)

  def came_ok?(_r, _size, {:error, reason}), do: reason === :broken or reason === :overloaded
  def came_ok?(_r, _size, _), do: false

  def room_ok?(r, room),
    do:
      room >= 0 and
        ((room === 0 and upto(r) <= taken_in(r)) or taken_in(r) + room === upto(r))

  laws "resume" do
    postlude("resume_lean")

    # Bytes are taken only within the window, and counted exactly.
    law(bytes_in_window(r, bytes),
      requires: side?(r) and is_binary(bytes),
      ensures: came_ok?(r, byte_size(bytes), Resume.came(r, {:bytes, bytes})),
      proof: ~LEAN"exact t_bytes_in_window r bytes requires"
    )

    # The other side can't have read less than it said, or more than it was sent.
    law(taken_refused(r, read),
      requires:
        sender?(r) and is_integer(read) and
          (read < upto(r) - window(r) or read > written(r)),
      ensures: Resume.came(r, {:taken, read}) === {:error, :broken},
      proof: ~LEAN"exact t_taken_refused r read requires"
    )

    # What a side may take from its sender: up to what it may send.
    law(room_exact(r),
      requires: sender?(r),
      ensures: room_ok?(r, Resume.room(r)),
      proof: ~LEAN"exact t_room_exact r requires"
    )
  end
end
