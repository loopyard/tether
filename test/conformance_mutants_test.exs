defmodule Tether.ConformanceMutantsTest do
  @moduledoc """
  The replays in conformance_casts_test.exs, conformance_calls_test.exs,
  conformance_core_test.exs and conformance_resume_test.exs have teeth:
  each copy of the code with one deliberate mistake
  (`Tether.Conformance.Mutants`) must disagree with the model somewhere.
  """
  use ExUnit.Case, async: true

  alias Tether.Conformance
  alias Tether.Conformance.Mutants

  for {mutant, replayer, prefix} <- [
        {Mutants.CastsDue, Conformance.Casts, "CastsTrace"},
        {Mutants.CastsWindow, Conformance.Casts, "CastsTrace"},
        {Mutants.CastsCheck, Conformance.Casts, "CastsTrace"},
        {Mutants.CastsAckBytes, Conformance.Casts, "CastsTrace"},
        {Mutants.CastsArrivedBytes, Conformance.Casts, "CastsTrace"},
        {Mutants.CallsLimit, Conformance.Calls, "PeerTrace"},
        {Mutants.CallsEnded, Conformance.Calls, "PeerTrace"},
        {Mutants.CoreForgetsCall, Conformance.Core, "PeerTrace"},
        {Mutants.CoreCallsWhileDown, Conformance.Core, "PeerTrace"},
        {Mutants.CoreKeepsHandlers, Conformance.Core, "PeerTrace"},
        {Mutants.CoreAnswersLate, Conformance.Core, "PeerTrace"},
        {Mutants.CoreRegistersAtReady, Conformance.Core, "PeerTrace"},
        {Mutants.CoreUpAtReady, Conformance.Core, "PeerTrace"},
        {Mutants.CoreSilentClient, Conformance.Core, "PeerTrace"},
        {Mutants.ResumeFromRead, Conformance.Resume, "ResumeTrace"},
        {Mutants.ResumeToldLate, Conformance.Resume, "ResumeTrace"},
        {Mutants.ResumeEndOnce, Conformance.Resume, "ResumeTrace"},
        {Mutants.ResumeAnyLeg, Conformance.Resume, "ResumeTrace"},
        {Mutants.ResumeForgetsDone, Conformance.Resume, "ResumeTrace"},
        {Mutants.ResumeEchoes, Conformance.Resume, "ResumeTrace"},
        {Mutants.ResumeUndone, Conformance.Resume, "ResumeTrace"},
        {Mutants.ResumeOverEarly, Conformance.Resume, "ResumeTrace"}
      ] do
    test "#{inspect(mutant)} is caught" do
      result =
        Conformance.replay_all(
          Conformance.files(unquote(prefix)),
          unquote(replayer),
          unquote(mutant)
        )

      assert result.failures != [], "#{inspect(unquote(mutant))} passed every trace"
    end
  end
end
