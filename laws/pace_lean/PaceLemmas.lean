module

public import Lynx
public import Elixir.Tether.PaceLawsTest

/-! Lemmas for the laws in `pace_laws_test.exs`. `WF es s d l` says a map's
entries `es` hold a well-formed pace: sent `s`, landed `d`, limit `l`,
with `0 ≤ d ≤ s` and `16384 ≤ l`, and the other fields it needs (more keys
allowed). -/

@[expose] public section

set_option linter.unusedSimpArgs false

namespace Elixir.Tether.PaceLawsTest
open Lynx

def WF (es : List (Term × Term)) (s d l : Int) : Prop :=
  Term.mapLookup es (.atom "sent") = some (.integer s) ∧
  Term.mapLookup es (.atom "landed") = some (.integer d) ∧
  Term.mapLookup es (.atom "limit") = some (.integer l) ∧
  (∃ t, Term.mapLookup es (.atom "least") = some t ∧ (t = .atom "nil" ∨ ∃ n : Int, t = .integer n)) ∧
  (∃ b : Int, Term.mapLookup es (.atom "best") = some (.integer b) ∧ 0 ≤ b) ∧
  (∃ b : Int, Term.mapLookup es (.atom "before") = some (.integer b) ∧ 0 ≤ b) ∧
  (∃ n : Int, Term.mapLookup es (.atom "since") = some (.integer n)) ∧
  (∃ n : Int, Term.mapLookup es (.atom "from") = some (.integer n)) ∧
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

theorem nil_or_int (x : Term) (h : Except.orElse (Erlang.erlang.«=:=/2» x (.atom "nil"))
    (Erlang.erlang.«is_integer/1» x) = .ok (.atom "true")) :
    x = .atom "nil" ∨ ∃ n : Int, x = .integer n := by
  cases x with
  | atom a =>
    by_cases e : a = "nil"
    · exact .inl (by rw [e])
    · simp [Erlang.erlang.«is_integer/1», Erlang.erlang.«=:=/2», Except.orElse, bind, Except.bind,
        Term.true, Term.false, e] at h
  | integer n => exact .inr ⟨n, rfl⟩
  | _ =>
    simp [Erlang.erlang.«is_integer/1», Erlang.erlang.«=:=/2», Except.orElse, bind, Except.bind,
      Term.true, Term.false] at h

theorem int_least (n : Int) (b : Term) (hb : b = .atom "true" ∨ b = .atom "false") :
    Except.orElse (Erlang.erlang.«=:=/2» (.integer n) (.atom "nil")) (.ok b) = .ok b := by
  rcases hb with rfl | rfl <;>
    simp [Erlang.erlang.«=:=/2», Except.orElse, bind, Except.bind, Term.true, Term.false]

theorem guard_body {c : Except Exception Term} {body : Unit → Except Exception Term}
    (h : Except.guard c body (fun _ => pure (Term.atom "false")) = .ok (.atom "true")) :
    c = .ok (.atom "true") ∧ body () = .ok (.atom "true") := by
  rcases c with e | v
  · cases e <;> simp [Except.tryWith] at h <;> simp_all [pure, Except.pure]
  · simp [Except.tryWith] at h
    split at h
    · exact ⟨rfl, h⟩
    · simp [pure, Except.pure] at h

theorem pace_shape (p : Term) (h : «pace?/1» p = .ok (.atom "true")) :
    ∃ es s d l, p = .map es ∧ WF es s d l := by
  unfold «pace?/1» at h
  simp only at h
  split at h
  · rename_i before best from_ landed least limit sent since hk
    obtain ⟨es, rfl, -, hl⟩ := Term.getMapKeys_eq_cons hk
    simp only [List.zip, List.zipWith, List.mem_cons, List.not_mem_nil, forall_eq_or_imp] at hl
    obtain ⟨h1, h2, h3, h4, h5, h6, h7, h8, -⟩ := hl
    obtain ⟨a1, -⟩ := guard_body h
    obtain ⟨i1, a2⟩ := andAlso_true a1; obtain ⟨i2, a3⟩ := andAlso_true a2
    obtain ⟨i3, a4⟩ := andAlso_true a3; obtain ⟨lt, a5⟩ := andAlso_true a4
    obtain ⟨i5, a6⟩ := andAlso_true a5; obtain ⟨i6, a7⟩ := andAlso_true a6
    obtain ⟨i7, a8⟩ := andAlso_true a7; obtain ⟨i8, a9⟩ := andAlso_true a8
    obtain ⟨g1, b1⟩ := andAlso_true a9; obtain ⟨g2, b2⟩ := andAlso_true b1
    obtain ⟨g3, b3⟩ := andAlso_true b2; obtain ⟨g4, g5⟩ := andAlso_true b3
    clear h hk a1 a2 a3 a4 a5 a6 a7 a8 a9 b1 b2 b3
    obtain ⟨s, rfl⟩ := int_of _ i1; obtain ⟨d, rfl⟩ := int_of _ i2
    obtain ⟨l, rfl⟩ := int_of _ i3; obtain ⟨b, rfl⟩ := int_of _ i5
    obtain ⟨f, rfl⟩ := int_of _ i6; obtain ⟨c, rfl⟩ := int_of _ i7
    obtain ⟨r, rfl⟩ := int_of _ i8
    simp [Term.true, Term.false] at g1 g2 g3 g4 g5
    exact ⟨es, s, d, l, rfl, h7, h4, h6, ⟨_, h5, nil_or_int _ lt⟩, ⟨b, h2, g4⟩, ⟨f, h1, g5⟩,
      ⟨c, h8⟩, ⟨r, h3⟩, g1, g2, g3⟩
  · simp at h

theorem pace_true {es : List (Term × Term)} {s d l : Int} (T : WF es s d l) :
    «pace?/1» (.map es) = .ok Term.true := by
  obtain ⟨h1, h2, h3, ⟨t, h4, ht⟩, ⟨b, h5, hb⟩, ⟨f, h6, hf⟩, ⟨c, h7⟩, ⟨r, h8⟩, g1, g2, g3⟩ := T
  rcases ht with rfl | ⟨n, rfl⟩
  · simp [«pace?/1», Term.getMapKeys_map, h1, h2, h3, h4, h5, h6, h7, h8, g1, g2, g3, hb, hf,
      Term.true]
  · have e := int_least n (.atom "true") (.inl rfl)
    simp only [Term.true] at *
    simp [«pace?/1», Term.getMapKeys_map, h1, h2, h3, h4, h5, h6, h7, h8, g1, g2, g3, hb, hf, e]

theorem ahead_of {es : List (Term × Term)} {s d l : Int} (T : WF es s d l) :
    Elixir.Tether.Pace.«ahead/1» (.map es) = .ok (.integer (s - d)) := by
  obtain ⟨h1, h2, -⟩ := T
  simp [Elixir.Tether.Pace.«ahead/1», Term.getMapKeys_map, h1, h2]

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

theorem t_new_empty (now : Term) (requires : «new_empty:requires/1» now = .ok Term.true) :
    «new_empty:ensures/1» now = .ok Term.true := by
  obtain ⟨n, rfl⟩ := int_of _ requires
  have T : WF [(Term.atom "sent", Term.integer 0), (Term.atom "landed", Term.integer 0),
        (Term.atom "limit", Term.integer 16384), (Term.atom "least", Term.atom "nil"),
        (Term.atom "best", Term.integer 0), (Term.atom "before", Term.integer 0),
        (Term.atom "since", .integer n), (Term.atom "from", .integer n)] 0 0 16384 := by
    refine ⟨by rfl, by rfl, by rfl, ⟨_, by rfl, .inl rfl⟩, ⟨0, by rfl, by omega⟩,
      ⟨0, by rfl, by omega⟩, ⟨n, by rfl⟩, ⟨n, by rfl⟩, by omega, by omega, by omega⟩
  simp [«new_empty:ensures/1», Elixir.Tether.Pace.«new/1», «new_ok?/1», pace_true T, ahead_of T,
    Term.true]

theorem wrote_eq {es : List (Term × Term)} {s d l : Int} (T : WF es s d l) (b a : Int)
    (hb : 0 ≤ b) :
    ∃ es', Elixir.Tether.Pace.«wrote/3» (.map es) (.integer b) (.integer a) = .ok (.map es') ∧
      WF es' (s + b) d l := by
  obtain ⟨h1, h2, h3, ⟨t, h4, ht⟩, ⟨x, h5, hx⟩, ⟨f, h6, hf⟩, ⟨c, h7⟩, ⟨r, h8⟩, g1, g2, g3⟩ := T
  have h8' : Term.mapLookup (Term.mapPut (.atom "sent") (.integer (s + b)) es) (.atom "from")
      = some (.integer r) := by simp [h8]
  refine ⟨Term.mapPut (.atom "from") (.integer (if s = d then a else r))
    (Term.mapPut (.atom "sent") (.integer (s + b)) es), ?_, ?_⟩
  · have k : Term.getMapKeys [.atom "from", .atom "landed", .atom "sent"] (.map es) =
        [.integer r, .integer d, .integer s] := by simp [Term.getMapKeys_map, h1, h2, h8]
    simp only [Elixir.Tether.Pace.«wrote/3», k]
    by_cases e : s = d <;> simp [hb, e, upd _ h1, upd _ h8']
    · subst e
      simp [upd _ h1, upd _ h8']
  · refine ⟨?_, ?_, ?_, ⟨t, ?_, ht⟩, ⟨x, ?_, hx⟩, ⟨f, ?_, hf⟩, ⟨c, ?_⟩,
      ⟨if s = d then a else r, ?_⟩, g1, by omega, g3⟩ <;> simp [h1, h2, h3, h4, h5, h6, h7]

theorem t_wrote_grows (p bytes at_ : Term) (cp : Term.Canonical p)
    (requires : «wrote_grows:requires/3» p bytes at_ = .ok Term.true) :
    «wrote_grows:ensures/3» p bytes at_ = .ok Term.true := by
  obtain ⟨g, ia⟩ := andAlso_true requires
  obtain ⟨g, hb⟩ := andAlso_true g
  obtain ⟨hp, i⟩ := andAlso_true g
  obtain ⟨b, rfl⟩ := int_of _ i
  obtain ⟨a, rfl⟩ := int_of _ ia
  simp [Term.true, Term.false] at hb
  obtain ⟨es, s, d, l, rfl, T⟩ := pace_shape _ hp
  obtain ⟨es', e, T'⟩ := wrote_eq T b a hb
  simp [«wrote_grows:ensures/3», e, «wrote_ok?/3», pace_true T', ahead_of T, ahead_of T', lim_of T,
    lim_of T', Term.true]
  omega

theorem piece_eq {es : List (Term × Term)} {s d l : Int} (T : WF es s d l) :
    Elixir.Tether.Pace.«piece/1» (.map es) = .ok (.integer (min 65536 (l.tdiv 4))) := by
  obtain ⟨-, -, h3, -⟩ := T
  simp [Elixir.Tether.Pace.«piece/1», Term.getMapKeys_map, h3, Erlang.erlang.«div/2», min_int]

theorem quarter {l : Int} (h : 16384 ≤ l) : 4096 ≤ l.tdiv 4 ∧ 4 * l.tdiv 4 ≤ l := by
  rw [Int.tdiv_eq_ediv_of_nonneg (by omega)]
  omega

theorem t_piece_small (p : Term) (cp : Term.Canonical p)
    (requires : «piece_small:requires/1» p = .ok Term.true) :
    «piece_small:ensures/1» p = .ok Term.true := by
  obtain ⟨es, s, d, l, rfl, T⟩ := pace_shape _ requires
  obtain ⟨q1, q2⟩ := quarter T.2.2.2.2.2.2.2.2.2.2
  have k1 : 1 ≤ min 65536 (l.tdiv 4) := by omega
  have k2 : min 65536 (l.tdiv 4) ≤ 65536 := by omega
  have k3 : 4 * min 65536 (l.tdiv 4) ≤ l := by omega
  simp only [«piece_small:ensures/1», piece_eq T, «piece_ok?/2», lim_of T, bind, Except.bind]
  simp [k1, k2, k3, Term.true]

theorem room_eq {es : List (Term × Term)} {s d l : Int} (T : WF es s d l) :
    Elixir.Tether.Pace.«room?/1» (.map es) =
      .ok (if s - d < l then Term.true else Term.false) := by
  have h3 := T.2.2.1
  by_cases h : s - d < l <;>
    simp [Elixir.Tether.Pace.«room?/1», Term.getMapKeys_map, h3, ahead_of T, h, Term.true, Term.false]

theorem t_room_bound (p at_ : Term) (cp : Term.Canonical p)
    (requires : «room_bound:requires/2» p at_ = .ok Term.true) :
    «room_bound:ensures/2» p at_ = .ok Term.true := by
  obtain ⟨g, hr⟩ := andAlso_true requires
  obtain ⟨hp, ia⟩ := andAlso_true g
  obtain ⟨a, rfl⟩ := int_of _ ia
  obtain ⟨es, s, d, l, rfl, T⟩ := pace_shape _ hp
  have room : s - d < l := by
    by_cases h : s - d < l
    · exact h
    · simp [room_eq T, h, Term.true, Term.false] at hr
  obtain ⟨q1, q2⟩ := quarter T.2.2.2.2.2.2.2.2.2.2
  obtain ⟨es', e, T'⟩ := wrote_eq T (min 65536 (l.tdiv 4)) a (by omega)
  have k : 4 * (s + min 65536 (l.tdiv 4) - d) ≤ 5 * l := by omega
  simp only [«room_bound:ensures/2», piece_eq T, e, «ahead_ok?/2», ahead_of T', lim_of T, bind,
    Except.bind]
  simp [k, Term.true]

theorem t_room_when_landed (p : Term) (cp : Term.Canonical p)
    (requires : «room_when_landed:requires/1» p = .ok Term.true) :
    «room_when_landed:ensures/1» p = .ok Term.true := by
  obtain ⟨hp, h0⟩ := andAlso_true requires
  obtain ⟨es, s, d, l, rfl, T⟩ := pace_shape _ hp
  simp [ahead_of T, Term.true, Term.false] at h0
  have g3 : 16384 ≤ l := T.2.2.2.2.2.2.2.2.2.2
  have h : s - d < l := by omega
  simp [«room_when_landed:ensures/1», room_eq T, h, Term.true]

theorem epoch_eq {es : List (Term × Term)} {s d l : Int} (T : WF es s d l) (n : Int) :
    ∃ b f c : Int, Elixir.Tether.Pace.«epoch/2» (.map es) (.integer n) =
      .ok (.tuple #[.integer b, .integer f, .integer c]) ∧ 0 ≤ b ∧ 0 ≤ f := by
  obtain ⟨-, -, -, -, ⟨b, h5, hb⟩, ⟨f, h6, hf⟩, ⟨c, h7⟩, -⟩ := T
  by_cases e1 : n - c < 2000
  · exact ⟨b, f, c, by simp [Elixir.Tether.Pace.«epoch/2», Term.getMapKeys_map, h5, h6, h7, e1], hb, hf⟩
  · by_cases e2 : n - c < 4000
    · exact ⟨0, b, n, by simp [Elixir.Tether.Pace.«epoch/2», Term.getMapKeys_map, h5, h6, h7, e1, e2],
        by omega, hb⟩
    · exact ⟨0, 0, n, by simp [Elixir.Tether.Pace.«epoch/2», Term.getMapKeys_map, h5, h6, h7, e1, e2],
        by omega, by omega⟩

theorem landed_eq {es : List (Term × Term)} {s d l : Int} (T : WF es s d l) (x a f t n : Int)
    (h1 : d ≤ x) (h2 : x ≤ s) (ha : 0 ≤ a) :
    ∃ es' l', Elixir.Tether.Pace.«landed/3» (.map es)
        (.tuple #[.integer x, .integer a, .integer f, .integer t]) (.integer n) = .ok (.map es') ∧
      WF es' s x l' ∧ l' ≤ 2 * l := by
  obtain ⟨b, h, c, ep, hb, hh⟩ := epoch_eq T n
  obtain ⟨k1, k2, k3, ⟨w, k4, hw⟩, ⟨b0, k5, -⟩, ⟨h0, k6, -⟩, ⟨c0, k7⟩, ⟨r0, k8⟩, g1, g2, g3⟩ := T
  have k : Term.getMapKeys [.atom "landed", .atom "least", .atom "limit", .atom "sent"] (.map es) =
      [.integer d, w, .integer l, .integer s] := by simp [Term.getMapKeys_map, k1, k2, k3, k4]
  -- Whatever the quickest answer and the speed come to, they are integers.
  have fin : ∀ m v fits : Int, 0 ≤ v →
      WF (Term.mapPut (.atom "from") (.integer n) (Term.mapPut (.atom "since") (.integer c)
        (Term.mapPut (.atom "before") (.integer h) (Term.mapPut (.atom "best") (.integer v)
        (Term.mapPut (.atom "least") (.integer m) (Term.mapPut (.atom "limit")
        (.integer (max 16384 (min fits (2 * l)))) (Term.mapPut (.atom "landed") (.integer x) es)))))))
        s x (max 16384 (min fits (2 * l))) := by
    intro m v fits hv
    refine ⟨?_, ?_, ?_, ⟨_, ?_, .inr ⟨m, rfl⟩⟩, ⟨v, ?_, hv⟩, ⟨h, ?_, hh⟩, ⟨c, ?_⟩, ⟨n, ?_⟩,
      by omega, h2, by omega⟩ <;> simp [k1]
  have put : ∀ m v z : Int, (do
      let e1 ← Erlang.maps.«update/3» (.atom "landed") (.integer x) (.map es)
      let e2 ← Erlang.maps.«update/3» (.atom "limit") (.integer z) e1
      let e3 ← Erlang.maps.«update/3» (.atom "least") (.integer m) e2
      let e4 ← Erlang.maps.«update/3» (.atom "best") (.integer v) e3
      let e5 ← Erlang.maps.«update/3» (.atom "before") (.integer h) e4
      let e6 ← Erlang.maps.«update/3» (.atom "since") (.integer c) e5
      Erlang.maps.«update/3» (.atom "from") (.integer n) e6) =
      .ok (.map (Term.mapPut (.atom "from") (.integer n) (Term.mapPut (.atom "since") (.integer c)
        (Term.mapPut (.atom "before") (.integer h) (Term.mapPut (.atom "best") (.integer v)
        (Term.mapPut (.atom "least") (.integer m) (Term.mapPut (.atom "limit")
        (.integer z) (Term.mapPut (.atom "landed") (.integer x) es)))))))) := by
    intro m v z
    rw [upd _ k2]; simp only [bind, Except.bind]
    rw [upd (v := .integer l) _ (by simp [k3])]; simp only [bind, Except.bind]
    rw [upd (v := w) _ (by simp [k4])]; simp only [bind, Except.bind]
    rw [upd (v := .integer b0) _ (by simp [k5])]; simp only [bind, Except.bind]
    rw [upd (v := .integer h0) _ (by simp [k6])]; simp only [bind, Except.bind]
    rw [upd (v := .integer c0) _ (by simp [k7])]; simp only [bind, Except.bind]
    rw [upd (v := .integer r0) _ (by simp [k8])]
  have nz : max (n - f) 1 ≠ 0 := by omega
  -- The quickest answer, whichever branch it came from.
  have go : ∃ m : Int, ∃ v fits : Int, 0 ≤ v ∧
      Elixir.Tether.Pace.«landed/3» (.map es)
        (.tuple #[.integer x, .integer a, .integer f, .integer t]) (.integer n) =
      .ok (.map (Term.mapPut (.atom "from") (.integer n) (Term.mapPut (.atom "since") (.integer c)
        (Term.mapPut (.atom "before") (.integer h) (Term.mapPut (.atom "best") (.integer v)
        (Term.mapPut (.atom "least") (.integer m) (Term.mapPut (.atom "limit")
        (.integer (max 16384 (min fits (2 * l)))) (Term.mapPut (.atom "landed") (.integer x) es)))))))) := by
    simp only [Elixir.Tether.Pace.«landed/3», k]
    rcases hw with rfl | ⟨w, rfl⟩
    · refine ⟨max (n - t) 1, max b ((a * 1000).tdiv (max (n - f) 1)),
        (max (max b ((a * 1000).tdiv (max (n - f) 1))) h *
          (max (n - t) 1 + max 100 ((max (n - t) 1).tdiv 2))).tdiv 1000, by omega, ?_⟩
      simp [h1, h2, ha, max_int, min_int, ep, nz, put]
    · by_cases q : a ≤ 20480
      · refine ⟨max (n - t) 1, max b ((a * 1000).tdiv (max (n - f) 1)),
          (max (max b ((a * 1000).tdiv (max (n - f) 1))) h *
          (max (n - t) 1 + max 100 ((max (n - t) 1).tdiv 2))).tdiv 1000, by omega, ?_⟩
        simp [h1, h2, ha, max_int, min_int, ep, nz, put, q, int_least w (.atom "true") (.inl rfl)]
      · refine ⟨min w (max (n - t) 1), max b ((a * 1000).tdiv (max (n - f) 1)),
          (max (max b ((a * 1000).tdiv (max (n - f) 1))) h *
          (min w (max (n - t) 1) + max 100 ((min w (max (n - t) 1)).tdiv 2))).tdiv 1000, by omega, ?_⟩
        simp [h1, h2, ha, max_int, min_int, ep, nz, put, q, int_least w (.atom "false") (.inr rfl)]
  obtain ⟨m, v, fits, hv, e⟩ := go
  exact ⟨_, _, e, fin m v fits hv, by omega⟩

theorem t_landed_exact (p sent ahead from_ at_ now : Term) (cp : Term.Canonical p)
    (requires : «landed_exact:requires/6» p sent ahead from_ at_ now = .ok Term.true) :
    «landed_exact:ensures/6» p sent ahead from_ at_ now = .ok Term.true := by
  obtain ⟨g, i5⟩ := andAlso_true requires
  obtain ⟨g, i4⟩ := andAlso_true g
  obtain ⟨g, i3⟩ := andAlso_true g
  obtain ⟨g, ha⟩ := andAlso_true g
  obtain ⟨g, i2⟩ := andAlso_true g
  obtain ⟨g, hs⟩ := andAlso_true g
  obtain ⟨g, hd⟩ := andAlso_true g
  obtain ⟨hp, i1⟩ := andAlso_true g
  obtain ⟨x, rfl⟩ := int_of _ i1
  obtain ⟨a, rfl⟩ := int_of _ i2
  obtain ⟨f, rfl⟩ := int_of _ i3
  obtain ⟨t, rfl⟩ := int_of _ i4
  obtain ⟨n, rfl⟩ := int_of _ i5
  obtain ⟨es, s, d, l, rfl, T⟩ := pace_shape _ hp
  simp [Term.true, Term.false] at ha
  simp [landed_of T, Term.true, Term.false] at hd
  simp [landed_of T, ahead_of T, Term.true, Term.false] at hs
  obtain ⟨es', l', e, T', k⟩ := landed_eq T x a f t n hd (by omega) ha
  have k1 : s - x ≤ s - d := by omega
  simp [«landed_exact:ensures/6», e, «landed_ok?/3», pace_true T', landed_of T', ahead_of T,
    ahead_of T', lim_of T, lim_of T', k, k1, Term.true]

end Elixir.Tether.PaceLawsTest
