defmodule Tether.AheadLawsTest do
  use ExUnit.Case, async: false
  use Lynx.Case

  alias Tether.Ahead

  @moduletag timeout: :infinity

  # Tether.Ahead as data, from any well-formed one: a map with integer
  # sent, landed and limit, 0 <= landed <= sent and limit >= 16,384, an
  # alone that is nil or an integer, and other keys that may be anything,
  # which new/0 makes and wrote/2 and settle/3 keep.
  #
  # Proved: a piece is at least one byte and at most an eighth of the
  # limit, and is written only while it leaves no more than the limit
  # ahead; with nothing ahead and no ping to go alone first there is
  # always room, so bulk never waits for an answer that is not coming;
  # wrote/2 adds exactly what it is given; and settle/3, with which
  # landed/3 ends whatever it made of the answer, takes off exactly what
  # the ping covers and never puts the limit under 16,384 bytes.
  #
  # Left out: Tether.Peer.Writer. That it asks room?/1 before each piece,
  # and for an answer whenever there is no room, is held by tests, not
  # proved here. Nor is anything said of how well the limit follows a
  # link: that is test/ahead_test.exs, over simulated ones.
  def ahead?(%{sent: sent, landed: landed, limit: limit, alone: alone})
      when is_integer(sent) and is_integer(landed) and is_integer(limit) and
             (alone === nil or is_integer(alone)) and
             0 <= landed and landed <= sent and limit >= 16_384,
      do: true

  def ahead?(_), do: false

  def lim(%{limit: limit}), do: limit
  def landed(%{landed: landed}), do: landed
  def alone(%{alone: alone}), do: alone

  def wrote_ok?(p, n, t),
    do: ahead?(t) and Ahead.bytes(t) === Ahead.bytes(p) + n and lim(t) === lim(p)

  def piece_ok?(p, piece),
    do: piece >= 1 and piece <= 65_536 and 8 * piece <= lim(p)

  def bytes_ok?(p, t), do: Ahead.bytes(t) <= lim(p)

  def settled_ok?(p, sent, t),
    do: ahead?(t) and landed(t) === sent and Ahead.bytes(t) <= Ahead.bytes(p)

  laws "ahead" do
    postlude("ahead_lean")

    # Writing n >= 0 bytes keeps it well-formed and puts exactly n more ahead.
    law(wrote_grows(p, n),
      requires: ahead?(p) and is_integer(n) and n >= 0,
      ensures: wrote_ok?(p, n, Ahead.wrote(p, n)),
      proof: ~LEAN"exact t_wrote_grows p n canonical_p requires"
    )

    # A piece is 1 to 65,536 bytes, and at most an eighth of the limit.
    law(piece_small(p),
      requires: ahead?(p),
      ensures: piece_ok?(p, Ahead.piece(p)),
      proof: ~LEAN"exact t_piece_small p canonical_p requires"
    )

    # Once room?/1 says yes, a piece more leaves at most the limit
    # ahead.
    law(room_bound(p),
      requires: ahead?(p) and Ahead.room?(p),
      ensures: bytes_ok?(p, Ahead.wrote(p, Ahead.piece(p))),
      proof: ~LEAN"exact t_room_bound p canonical_p requires"
    )

    # With nothing ahead, and no ping to go alone first, there is room.
    law(room_when_landed(p),
      requires: ahead?(p) and Ahead.bytes(p) === 0 and is_integer(alone(p)),
      ensures: Ahead.room?(p) === true,
      proof: ~LEAN"exact t_room_when_landed p canonical_p requires"
    )

    # An answer for bulk sent and not yet landed takes off what it covers;
    # the limit stays at 16,384 or more, whatever the link was found to do.
    law(settle_exact(p, sent, limit),
      requires:
        ahead?(p) and is_integer(sent) and sent >= landed(p) and
          sent <= landed(p) + Ahead.bytes(p) and is_integer(limit),
      ensures: settled_ok?(p, sent, Ahead.settle(p, sent, limit)),
      proof: ~LEAN"exact t_settle_exact p sent limit canonical_p requires"
    )
  end
end
