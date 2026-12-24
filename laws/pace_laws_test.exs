defmodule Tether.PaceLawsTest do
  use ExUnit.Case, async: false
  use Lynx.Case

  alias Tether.Pace

  @moduletag timeout: :infinity

  # Tether.Pace as data, from any well-formed pace: a map with integer
  # sent, landed and limit, 0 <= landed <= sent and limit >= 16,384, a
  # boolean probe, and a from and other keys that may be anything, which
  # new/1 makes and wrote/3 and settle/4 keep.
  #
  # Proved: a piece is at least one byte and at most an eighth of the
  # limit, and is written only while it leaves no more than the limit
  # ahead; with nothing ahead and no ping to go alone first there is
  # always room, so bulk never waits for an answer that is not coming;
  # wrote/3 adds exactly what it is given; and settle/4, with which
  # landed/4 ends whatever it made of the answer, takes off exactly what
  # the ping covers, never puts the limit under 16,384 bytes, and never
  # more than doubles it, whatever the link was found to move.
  #
  # Left out: Tether.Peer.Writer. That it asks room?/1 before each piece,
  # and for an answer whenever there is no room, is held by tests, not
  # proved here. Nor is anything said of how well the limit follows a
  # link: that is test/pace_test.exs, over simulated ones.
  def pace?(%{sent: sent, landed: landed, limit: limit, probe: probe, from: _from})
      when is_integer(sent) and is_integer(landed) and is_integer(limit) and
             (probe === true or probe === false) and
             0 <= landed and landed <= sent and limit >= 16_384,
      do: true

  def pace?(_), do: false

  def lim(%{limit: limit}), do: limit
  def landed(%{landed: landed}), do: landed
  def probe(%{probe: probe}), do: probe

  def new_ok?(p), do: pace?(p) and Pace.ahead(p) === 0

  def wrote_ok?(p, bytes, t),
    do: pace?(t) and Pace.ahead(t) === Pace.ahead(p) + bytes and lim(t) === lim(p)

  def piece_ok?(p, piece),
    do: piece >= 1 and piece <= 65_536 and 8 * piece <= lim(p)

  def ahead_ok?(p, t), do: Pace.ahead(t) <= lim(p)

  def settled_ok?(p, sent, t),
    do:
      pace?(t) and landed(t) === sent and Pace.ahead(t) <= Pace.ahead(p) and
        lim(t) <= 2 * lim(p)

  laws "pace" do
    postlude("pace_lean")

    # A new pace is well-formed, with nothing ahead.
    law(new_empty(now),
      requires: is_integer(now),
      ensures: new_ok?(Pace.new(now)),
      proof: ~LEAN"exact t_new_empty now requires"
    )

    # Writing b >= 0 bytes keeps it well-formed and puts exactly b more ahead.
    law(wrote_grows(p, bytes, at),
      requires: pace?(p) and is_integer(bytes) and bytes >= 0 and is_integer(at),
      ensures: wrote_ok?(p, bytes, Pace.wrote(p, bytes, at)),
      proof: ~LEAN"exact t_wrote_grows p bytes «at» canonical_p requires"
    )

    # A piece is 1 to 65,536 bytes, and at most an eighth of the limit.
    law(piece_small(p),
      requires: pace?(p),
      ensures: piece_ok?(p, Pace.piece(p)),
      proof: ~LEAN"exact t_piece_small p canonical_p requires"
    )

    # Once room?/1 says yes, a piece more leaves at most the limit
    # ahead.
    law(room_bound(p, at),
      requires: pace?(p) and is_integer(at) and Pace.room?(p),
      ensures: ahead_ok?(p, Pace.wrote(p, Pace.piece(p), at)),
      proof: ~LEAN"exact t_room_bound p «at» canonical_p requires"
    )

    # With nothing ahead, and no ping to go alone first, there is room.
    law(room_when_landed(p),
      requires: pace?(p) and Pace.ahead(p) === 0 and probe(p) === false,
      ensures: Pace.room?(p) === true,
      proof: ~LEAN"exact t_room_when_landed p canonical_p requires"
    )

    # An answer for bulk sent and not yet landed takes off what it covers;
    # the limit stays at 16,384 or more, and at most doubles.
    law(settle_exact(p, sent, fits, from),
      requires:
        pace?(p) and is_integer(sent) and sent >= landed(p) and
          sent <= landed(p) + Pace.ahead(p) and is_integer(fits),
      ensures: settled_ok?(p, sent, Pace.settle(p, sent, fits, from)),
      proof: ~LEAN"exact t_settle_exact p sent fits «from» canonical_p requires"
    )
  end
end
