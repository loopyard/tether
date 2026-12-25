module

public import Lynx
public import Elixir.Tether.AheadLawsTest

/-! Lemmas for the laws in `ahead_laws_test.exs`. `WF es s d l` says a map's
entries `es` hold sent `s`, landed `d` and limit `l`, with `0 ≤ d ≤ s` and `16384 ≤ l`, and an `alone` that is nil or an integer
(more keys allowed). -/

@[expose] public section

set_option linter.unusedSimpArgs false

namespace Elixir.Tether.AheadLawsTest
open Lynx

def WF (es : List (Term × Term)) (s d l : Int) : Prop :=
  Term.mapLookup es (.atom "sent") = some (.integer s) ∧
  Term.mapLookup es (.atom "landed") = some (.integer d) ∧
  Term.mapLookup es (.atom "limit") = some (.integer l) ∧
  (∃ a, Term.mapLookup es (.atom "alone") = some a ∧ (a = .atom "nil" ∨ ∃ n : Int, a = .integer n)) ∧
  0 ≤ d ∧ d ≤ s ∧ 16384 ≤ l

theorem andAlso_true {a b : Except Exception Term} {bb : Bool}
    (h : Except.andAlso a b bb = .ok (.atom "true")) :
    a = .ok (.atom "true") ∧ b = .ok (.atom "true") := by
  rcases a with e | v
  · simp [Except.andAlso, bind, Except.bind] at h
  · simp only [Except.andAlso, bind, Except.bind] at h
    split at h
    · exact ⟨rfl, h⟩
    · simp at h
    · simp at h

theorem int_of (x : Term) (h : Erlang.erlang.«is_integer/1» x = .ok (.atom "true")) :
    ∃ n : Int, x = .integer n := by
  cases x <;> simp [Erlang.erlang.«is_integer/1»] at h ⊢

theorem guard_body {c : Except Exception Term} {body : Unit → Except Exception Term}
    (h : Except.guard c body (fun _ => pure (Term.atom "false")) = .ok (.atom "true")) :
    c = .ok (.atom "true") ∧ body () = .ok (.atom "true") := by
  rcases c with e | v
  · cases e <;> simp [Except.tryWith] at h <;> simp_all [pure, Except.pure]
  · simp [Except.tryWith] at h
    split at h
    · exact ⟨rfl, h⟩
    · simp [pure, Except.pure] at h

theorem ahead_shape (p : Term) (h : «ahead?/1» p = .ok (.atom "true")) :
    ∃ es s d l, p = .map es ∧ WF es s d l := by
  unfold «ahead?/1» at h
  simp only at h
  split at h
  · rename_i alone landed limit sent hk
    obtain ⟨es, rfl, -, hl⟩ := Term.getMapKeys_eq_cons hk
    simp only [List.zip, List.zipWith, List.mem_cons, List.not_mem_nil, forall_eq_or_imp] at hl
    obtain ⟨h1, h2, h3, h4, -⟩ := hl
    obtain ⟨a1, -⟩ := guard_body h
    obtain ⟨i1, a2⟩ := andAlso_true a1; obtain ⟨i2, a3⟩ := andAlso_true a2
    obtain ⟨i3, a4⟩ := andAlso_true a3; obtain ⟨pa, a5⟩ := andAlso_true a4
    obtain ⟨g1, a6⟩ := andAlso_true a5; obtain ⟨g2, g3⟩ := andAlso_true a6
    clear h hk a1 a2 a3 a4 a5 a6
    obtain ⟨s, rfl⟩ := int_of _ i1; obtain ⟨d, rfl⟩ := int_of _ i2
    obtain ⟨l, rfl⟩ := int_of _ i3
    simp [Term.true, Term.false] at g1 g2 g3
    refine ⟨es, s, d, l, rfl, h4, h2, h3, ⟨_, h1, ?_⟩, g1, g2, g3⟩
    cases alone with
    | integer n => exact .inr ⟨n, rfl⟩
    | atom a =>
      by_cases e : a = "nil"
      · exact .inl (by rw [e])
      · simp [Except.orElse, Erlang.erlang.«=:=/2», Erlang.erlang.«is_integer/1», Term.true,
          Term.false, Term.nil, e, bind, Except.bind] at pa
    | _ =>
      simp [Except.orElse, Erlang.erlang.«=:=/2», Erlang.erlang.«is_integer/1», Term.true,
        Term.false, Term.nil, bind, Except.bind] at pa
  · simp at h

theorem ahead_true {es : List (Term × Term)} {s d l : Int} (T : WF es s d l) :
    «ahead?/1» (.map es) = .ok Term.true := by
  obtain ⟨h1, h2, h3, ⟨a, h4, ha⟩, g1, g2, g3⟩ := T
  rcases ha with rfl | ⟨n, rfl⟩ <;>
    simp [«ahead?/1», Term.getMapKeys_map, h1, h2, h3, h4, g1, g2, g3, Term.true, Term.false,
      Except.orElse, Erlang.erlang.«=:=/2», bind, Except.bind]

theorem bytes_of {es : List (Term × Term)} {s d l : Int} (T : WF es s d l) :
    Elixir.Tether.Ahead.«bytes/1» (.map es) = .ok (.integer (s - d)) := by
  obtain ⟨h1, h2, -⟩ := T
  simp [Elixir.Tether.Ahead.«bytes/1», Term.getMapKeys_map, h1, h2]

theorem lim_of {es : List (Term × Term)} {s d l : Int} (T : WF es s d l) :
    «lim/1» (.map es) = .ok (.integer l) := by
  obtain ⟨-, -, h3, -⟩ := T
  simp [«lim/1», Term.getMapKeys_map, h3]

theorem landed_of {es : List (Term × Term)} {s d l : Int} (T : WF es s d l) :
    «landed/1» (.map es) = .ok (.integer d) := by
  obtain ⟨-, h2, -⟩ := T
  simp [«landed/1», Term.getMapKeys_map, h2]

theorem max_int (a b : Int) :
    Erlang.erlang.«max/2» (.integer a) (.integer b) = .ok (.integer (max a b)) := by
  simp only [Erlang.erlang.«max/2», Term.compare]
  by_cases h : b ≤ a
  · have e : (compare a b).isGE = true := by simp [Int.isGE_compare, h]
    simp [e, Int.max_eq_left h]
  · have e : compare a b = .lt := Int.compare_eq_lt.mpr (by omega)
    simp [e, Int.max_eq_right (Int.le_of_not_le h)]

theorem min_int (a b : Int) :
    Erlang.erlang.«min/2» (.integer a) (.integer b) = .ok (.integer (min a b)) := by
  simp only [Erlang.erlang.«min/2», Term.compare]
  by_cases h : a ≤ b
  · have e : (compare a b).isLE = true := by simp [Int.isLE_compare, h]
    simp [e, Int.min_eq_left h]
  · have e : compare a b = .gt := Int.compare_eq_gt.mpr (by omega)
    simp [e, Int.min_eq_right (Int.le_of_not_le h)]

theorem upd {es : List (Term × Term)} {k v : Term} (x : Term) (h : Term.mapLookup es k = some v) :
    Erlang.maps.«update/3» k x (.map es) = .ok (.map (Term.mapPut k x es)) :=
  Erlang.maps.update_of_getMapKeys (found := v) (by simp [Term.getMapKeys_single, h])

theorem wrote_eq {es : List (Term × Term)} {s d l : Int} (T : WF es s d l) (b : Int)
    (hb : 0 ≤ b) :
    ∃ es', Elixir.Tether.Ahead.«wrote/2» (.map es) (.integer b) = .ok (.map es') ∧
      WF es' (s + b) d l := by
  obtain ⟨h1, h2, h3, ⟨t, h4, ht⟩, g1, g2, g3⟩ := T
  refine ⟨Term.mapPut (.atom "sent") (.integer (s + b)) es, ?_, ?_⟩
  · simp [Elixir.Tether.Ahead.«wrote/2», Term.getMapKeys_map, h1, hb, upd _ h1]
  · refine ⟨?_, ?_, ?_, ⟨t, ?_, ht⟩, g1, by omega, g3⟩ <;> simp [h1, h2, h3, h4]

theorem t_wrote_grows (p n : Term) (cp : Term.Canonical p)
    (requires : «wrote_grows:requires/2» p n = .ok Term.true) :
    «wrote_grows:ensures/2» p n = .ok Term.true := by
  obtain ⟨g, hb⟩ := andAlso_true requires
  obtain ⟨hp, i⟩ := andAlso_true g
  obtain ⟨b, rfl⟩ := int_of _ i
  simp [Term.true, Term.false] at hb
  obtain ⟨es, s, d, l, rfl, T⟩ := ahead_shape _ hp
  obtain ⟨es', e, T'⟩ := wrote_eq T b hb
  simp [«wrote_grows:ensures/2», e, «wrote_ok?/3», ahead_true T', bytes_of T, bytes_of T', lim_of T,
    lim_of T', Term.true]
  omega

theorem piece_eq {es : List (Term × Term)} {s d l : Int} (T : WF es s d l) :
    Elixir.Tether.Ahead.«piece/1» (.map es) = .ok (.integer (min 65536 (l.tdiv 8))) := by
  obtain ⟨-, -, h3, -⟩ := T
  simp [Elixir.Tether.Ahead.«piece/1», Term.getMapKeys_map, h3, Erlang.erlang.«div/2», min_int]

theorem eighth {l : Int} (h : 16384 ≤ l) : 2048 ≤ l.tdiv 8 ∧ 8 * l.tdiv 8 ≤ l := by
  rw [Int.tdiv_eq_ediv_of_nonneg (by omega)]
  omega

theorem t_piece_small (p : Term) (cp : Term.Canonical p)
    (requires : «piece_small:requires/1» p = .ok Term.true) :
    «piece_small:ensures/1» p = .ok Term.true := by
  obtain ⟨es, s, d, l, rfl, T⟩ := ahead_shape _ requires
  obtain ⟨q1, q2⟩ := eighth T.2.2.2.2.2.2
  have k1 : 1 ≤ min 65536 (l.tdiv 8) := by omega
  have k2 : min 65536 (l.tdiv 8) ≤ 65536 := by omega
  have k3 : 8 * min 65536 (l.tdiv 8) ≤ l := by omega
  simp only [«piece_small:ensures/1», piece_eq T, «piece_ok?/2», lim_of T, bind, Except.bind]
  simp [k1, k2, k3, Term.true]

theorem room_eq {es : List (Term × Term)} {s d l n : Int} (T : WF es s d l)
    (hn : Term.mapLookup es (.atom "alone") = some (.integer n)) :
    Elixir.Tether.Ahead.«room?/1» (.map es) =
      .ok (if s - d + min 65536 (l.tdiv 8) ≤ l then Term.true else Term.false) := by
  have h3 := T.2.2.1
  by_cases k : s - d + min 65536 (l.tdiv 8) ≤ l <;>
    simp [Elixir.Tether.Ahead.«room?/1», Term.getMapKeys_map, h3, hn, bytes_of T, piece_eq T, k,
      Term.true, Term.false]

theorem t_room_bound (p : Term) (cp : Term.Canonical p)
    (requires : «room_bound:requires/1» p = .ok Term.true) :
    «room_bound:ensures/1» p = .ok Term.true := by
  obtain ⟨hp, hr⟩ := andAlso_true requires
  obtain ⟨es, s, d, l, rfl, T⟩ := ahead_shape _ hp
  obtain ⟨a, ha, h'⟩ := T.2.2.2.1
  have room : s - d + min 65536 (l.tdiv 8) ≤ l := by
    rcases h' with rfl | ⟨n, rfl⟩
    · simp [Elixir.Tether.Ahead.«room?/1», Term.getMapKeys_map, ha, Term.true, Term.false] at hr
    · by_cases h : s - d + min 65536 (l.tdiv 8) ≤ l
      · exact h
      · simp [room_eq T ha, h, Term.true, Term.false] at hr
  obtain ⟨q1, q2⟩ := eighth T.2.2.2.2.2.2
  obtain ⟨es', e, T'⟩ := wrote_eq T (min 65536 (l.tdiv 8)) (by omega)
  have k : s + min 65536 (l.tdiv 8) - d ≤ l := by omega
  simp only [«room_bound:ensures/1», piece_eq T, e, «bytes_ok?/2», bytes_of T', lim_of T, bind,
    Except.bind]
  simp [k, Term.true]

theorem t_room_when_landed (p : Term) (cp : Term.Canonical p)
    (requires : «room_when_landed:requires/1» p = .ok Term.true) :
    «room_when_landed:ensures/1» p = .ok Term.true := by
  obtain ⟨g, hf⟩ := andAlso_true requires
  obtain ⟨hp, h0⟩ := andAlso_true g
  obtain ⟨es, s, d, l, rfl, T⟩ := ahead_shape _ hp
  simp [bytes_of T, Term.true, Term.false] at h0
  have h : s - d + min 65536 (l.tdiv 8) ≤ l := by
    obtain ⟨q1, q2⟩ := eighth T.2.2.2.2.2.2
    omega
  obtain ⟨a, ha, h'⟩ := T.2.2.2.1
  rcases h' with rfl | ⟨n, rfl⟩
  · simp [«alone/1», Term.getMapKeys_map, ha, Erlang.erlang.«is_integer/1», Term.true,
      Term.false] at hf
  · simp [«room_when_landed:ensures/1», room_eq T ha, h, Term.true]

theorem settle_eq {es : List (Term × Term)} {s d l : Int} (T : WF es s d l) (x f : Int)
    (h1 : d ≤ x) (h2 : x ≤ s) :
    ∃ es', Elixir.Tether.Ahead.«settle/3» (.map es) (.integer x) (.integer f) = .ok (.map es') ∧
      WF es' s x (max 16384 f) := by
  obtain ⟨k1, k2, k3, ⟨b, k4, hb⟩, g1, g2, g3⟩ := T
  refine ⟨Term.mapPut (.atom "limit") (.integer (max 16384 f))
    (Term.mapPut (.atom "landed") (.integer x) es), ?_, ?_⟩
  · have k : Term.getMapKeys [.atom "landed", .atom "sent"] (.map es) =
        [.integer d, .integer s] := by simp [Term.getMapKeys_map, k1, k2]
    simp only [Elixir.Tether.Ahead.«settle/3», k]
    simp [h1, h2, max_int, bind, Except.bind]
    rw [upd _ k2]; simp only [bind, Except.bind]
    rw [upd (v := .integer l) _ (by simp [k3])]
  · refine ⟨?_, ?_, ?_, ⟨b, ?_, hb⟩, by omega, h2, by omega⟩ <;> simp [k1, k4]

theorem t_settle_exact (p sent limit : Term) (cp : Term.Canonical p)
    (requires : «settle_exact:requires/3» p sent limit = .ok Term.true) :
    «settle_exact:ensures/3» p sent limit = .ok Term.true := by
  obtain ⟨g, i2⟩ := andAlso_true requires
  obtain ⟨g, hs⟩ := andAlso_true g
  obtain ⟨g, hd⟩ := andAlso_true g
  obtain ⟨hp, i1⟩ := andAlso_true g
  obtain ⟨x, rfl⟩ := int_of _ i1
  obtain ⟨f, rfl⟩ := int_of _ i2
  obtain ⟨es, s, d, l, rfl, T⟩ := ahead_shape _ hp
  simp [landed_of T, Term.true, Term.false] at hd
  simp [landed_of T, bytes_of T, Term.true, Term.false] at hs
  obtain ⟨es', e, T'⟩ := settle_eq T x f hd (by omega)
  have k1 : s - x ≤ s - d := by omega
  simp [«settle_exact:ensures/3», e, «settled_ok?/3», ahead_true T', landed_of T', bytes_of T,
    bytes_of T', k1, Term.true]

end Elixir.Tether.AheadLawsTest
