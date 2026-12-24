defmodule Tether.ConformanceResumeTest do
  @moduledoc """
  formal/tla/Resume.tla, tied to lib/tether/resume.ex: every trace in
  formal/tla/traces/ResumeTrace*.json (TLC's simulation of the model,
  formal/tla/traces.sh) is replayed through two of `Tether.Resume`, one
  for each side, and the code must do at each step what the model did.
  See `Tether.Conformance.Resume` for the mapping and the abstraction.
  """
  use ExUnit.Case, async: true

  alias Tether.Conformance

  @actions ~w(Init Open Accept Greeted Close Refused Settled Cut Late Offer Finish Abort Take Say Came)

  @files Conformance.files("ResumeTrace")

  test "there are traces, made from the model as it is now" do
    assert @files != [], "no traces: run formal/tla/traces.sh"

    for file <- @files do
      {header, _} = Conformance.load(file)

      assert Conformance.stale(header) == [],
             "#{file} was made from an older #{Enum.join(Conformance.stale(header), ", ")}: run formal/tla/traces.sh"
    end
  end

  test "Tether.Resume does what Resume.tla does, at every step of every trace" do
    result = Conformance.replay_all(@files, Conformance.Resume, Tether.Resume)

    assert result.failures == [],
           Enum.map_join(result.failures, "\n", &Conformance.describe/1)

    assert result.traces > 0
    assert @actions -- MapSet.to_list(result.actions) == [], "actions no trace took"
    IO.puts("\n  Resume.tla: #{result.traces} traces, #{result.steps} steps replayed")
  end
end
