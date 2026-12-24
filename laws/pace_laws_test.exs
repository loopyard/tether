defmodule Tether.PaceLawsTest do
  use ExUnit.Case, async: false
  use Lynx.Case

  alias Tether.Pace

  @moduletag timeout: :infinity

  # Tether.Pace as data, from any well-formed pace: a map with integer
  # sent, landed and limit, 0 <= landed <= sent and limit >= 16,384, and
  # integers for the speeds (>= 0) and the times, `least` nil or an
  # integer (other keys allowed), which new/1 makes and wrote/3 and
  # landed/3 keep.
  #
  # Proved: bulk is written only while less than the limit is ahead, and
  # a piece is at most a quarter of the limit and at least one byte, so
  # what is ahead after it is never more than the limit and a quarter;
  # with nothing ahead there is always room, so bulk never waits for an
  # answer that is not coming; wrote/3 adds exactly what it is given; and
  # an answer takes off exactly what its mark covers, never puts the limit
  # under 16,384 bytes, and never more than doubles it.
  #
  # Left out: Tether.Peer.Writer. That it asks room?/1 before each piece,
  # and for an answer whenever there is no room, is held by tests, not
  # proved here. Nor is anything said of how well the limit follows a
  # link: that is test/pace_test.exs, over simulated ones.
  def pace?(%{
        sent: sent,
        landed: landed,
        limit: limit,
        least: least,
        best: best,
        before: before,
        since: since,
        from: from
      })
      when is_integer(sent) and is_integer(landed) and is_integer(limit) and
             (least === nil or is_integer(least)) and is_integer(best) and is_integer(before) and
             is_integer(since) and is_integer(from) and
             0 <= landed and landed <= sent and limit >= 16_384 and best >= 0 and before >= 0,
      do: true

  def pace?(_), do: false

  def lim(%{limit: limit}), do: limit
  def landed(%{landed: landed}), do: landed

  def new_ok?(p), do: pace?(p) and Pace.ahead(p) === 0

  def wrote_ok?(p, bytes, t),
    do: pace?(t) and Pace.ahead(t) === Pace.ahead(p) + bytes and lim(t) === lim(p)

  def piece_ok?(p, piece),
    do: piece >= 1 and piece <= 65_536 and 4 * piece <= lim(p)

  def ahead_ok?(p, t), do: 4 * Pace.ahead(t) <= 5 * lim(p)

  def landed_ok?(p, sent, t),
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

    # A piece is 1 to 65,536 bytes, and at most a quarter of the limit.
    law(piece_small(p),
      requires: pace?(p),
      ensures: piece_ok?(p, Pace.piece(p)),
      proof: ~LEAN"exact t_piece_small p canonical_p requires"
    )

    # Once room?/1 says yes, a piece more leaves at most the limit and a
    # quarter ahead.
    law(room_bound(p, at),
      requires: pace?(p) and is_integer(at) and Pace.room?(p),
      ensures: ahead_ok?(p, Pace.wrote(p, Pace.piece(p), at)),
      proof: ~LEAN"exact t_room_bound p «at» canonical_p requires"
    )

    # With nothing ahead there is room.
    law(room_when_landed(p),
      requires: pace?(p) and Pace.ahead(p) === 0,
      ensures: Pace.room?(p) === true,
      proof: ~LEAN"exact t_room_when_landed p canonical_p requires"
    )

    # An answer for bulk sent and not yet landed takes off what it covers;
    # the limit stays at 16,384 or more, and at most doubles.
    law(landed_exact(p, sent, ahead, from, at, now),
      requires:
        pace?(p) and is_integer(sent) and sent >= landed(p) and
          sent <= landed(p) + Pace.ahead(p) and is_integer(ahead) and ahead >= 0 and
          is_integer(from) and is_integer(at) and is_integer(now),
      ensures: landed_ok?(p, sent, Pace.landed(p, {sent, ahead, from, at}, now)),
      proof: ~LEAN"exact t_landed_exact p sent ahead «from» «at» now canonical_p requires"
    )
  end
end
