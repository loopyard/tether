module

public import Lynx
public import Elixir.Tether.PaceLawsTest

/-! Lemmas for the laws in `pace_laws_test.exs`. `WF es s d l` says a map's
entries `es` hold a well-formed pace: sent `s`, landed `d`, limit `l`,
with `0 ≤ d ≤ s` and `16384 ≤ l`, a boolean `probe` and a `from` (more keys
allowed). -/

@[expose] public section

set_option linter.unusedSimpArgs false

namespace Elixir.Tether.PaceLawsTest
open Lynx

def WF (es : List (Term × Term)) (s d l : Int) : Prop :=
  Term.mapLookup es (.atom "sent") = some (.integer s) ∧
  Term.mapLookup es (.atom "landed") = some (.integer d) ∧
  Term.mapLookup es (.atom "limit") = some (.integer l) ∧
  (∃ b, Term.mapLookup es (.atom "probe") = some b ∧ (b = .atom "true" ∨ b = .atom "false")) ∧
  (∃ f, Term.mapLookup es (.atom "from") = some f) ∧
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

theorem true_or_false (x : Term)
    (h : Except.ok (ε := Exception) (x.isMember [.atom "true", .atom "false"]) = .ok (.atom "true")) :
    x = .atom "true" ∨ x = .atom "false" := by
  cases x with
  | atom a =>
    by_cases e : a = "true"
    · exact .inl (by rw [e])
    · by_cases f : a = "false"
      · exact .inr (by rw [f])
      · simp [Term.isMember, Term.true, Term.false, e, f] at h
  | _ => simp [Term.isMember, Term.true, Term.false] at h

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
  · rename_i from_ landed limit probe sent hk
    obtain ⟨es, rfl, -, hl⟩ := Term.getMapKeys_eq_cons hk
    simp only [List.zip, List.zipWith, List.mem_cons, List.not_mem_nil, forall_eq_or_imp] at hl
    obtain ⟨h1, h2, h3, h4, h5, -⟩ := hl
    obtain ⟨a1, -⟩ := guard_body h
    obtain ⟨i1, a2⟩ := andAlso_true a1; obtain ⟨i2, a3⟩ := andAlso_true a2
    obtain ⟨i3, a4⟩ := andAlso_true a3; obtain ⟨pb, a5⟩ := andAlso_true a4
    obtain ⟨g1, a6⟩ := andAlso_true a5; obtain ⟨g2, g3⟩ := andAlso_true a6
    clear h hk a1 a2 a3 a4 a5 a6
    obtain ⟨s, rfl⟩ := int_of _ i1; obtain ⟨d, rfl⟩ := int_of _ i2
    obtain ⟨l, rfl⟩ := int_of _ i3
    simp [Term.true, Term.false] at g1 g2 g3
    exact ⟨es, s, d, l, rfl, h5, h2, h3, ⟨_, h4, true_or_false _ pb⟩, ⟨_, h1⟩, g1, g2, g3⟩
  · simp at h

theorem pace_true {es : List (Term × Term)} {s d l : Int} (T : WF es s d l) :
    «pace?/1» (.map es) = .ok Term.true := by
  obtain ⟨h1, h2, h3, ⟨b, h4, hb⟩, ⟨f, h5⟩, g1, g2, g3⟩ := T
  rcases hb with rfl | rfl <;>
    simp [«pace?/1», Term.getMapKeys_map, h1, h2, h3, h4, h5, g1, g2, g3, Term.true, Term.false,
      Except.orElse, Erlang.erlang.«=:=/2», bind, Except.bind]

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
  simp [«new_empty:ensures/1», Elixir.Tether.Pace.«new/1», «new_ok?/1», «pace?/1»,
    Elixir.Tether.Pace.«ahead/1», Term.getMapKeys_map, Term.mapLookup, Term.true, Term.false,
    Except.orElse, Erlang.erlang.«=:=/2», bind, Except.bind]

theorem wrote_eq {es : List (Term × Term)} {s d l : Int} (T : WF es s d l) (b a : Int)
    (hb : 0 ≤ b) :
    ∃ es', Elixir.Tether.Pace.«wrote/3» (.map es) (.integer b) (.integer a) = .ok (.map es') ∧
      WF es' (s + b) d l := by
  obtain ⟨h1, h2, h3, ⟨t, h4, ht⟩, ⟨r, h8⟩, g1, g2, g3⟩ := T
  have h8' : Term.mapLookup (Term.mapPut (.atom "sent") (.integer (s + b)) es) (.atom "from")
      = some r := by simp [h8]
  refine ⟨Term.mapPut (.atom "from") (if s = d then .tuple #[.integer a, .integer a] else r)
    (Term.mapPut (.atom "sent") (.integer (s + b)) es), ?_, ?_⟩
  · have k : Term.getMapKeys [.atom "from", .atom "landed", .atom "sent"] (.map es) =
        [r, .integer d, .integer s] := by simp [Term.getMapKeys_map, h1, h2, h8]
    simp only [Elixir.Tether.Pace.«wrote/3», k]
    by_cases e : s = d <;> simp [hb, e, upd _ h1, upd _ h8']
    · subst e
      simp [upd _ h1, upd _ h8']
  · refine ⟨?_, ?_, ?_, ⟨t, ?_, ht⟩, ⟨if s = d then .tuple #[.integer a, .integer a] else r, ?_⟩,
      g1, by omega, g3⟩ <;> simp [h1, h2, h3, h4]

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
    Elixir.Tether.Pace.«piece/1» (.map es) = .ok (.integer (min 65536 (l.tdiv 8))) := by
  obtain ⟨-, -, h3, -⟩ := T
  simp [Elixir.Tether.Pace.«piece/1», Term.getMapKeys_map, h3, Erlang.erlang.«div/2», min_int]

theorem eighth {l : Int} (h : 16384 ≤ l) : 2048 ≤ l.tdiv 8 ∧ 8 * l.tdiv 8 ≤ l := by
  rw [Int.tdiv_eq_ediv_of_nonneg (by omega)]
  omega

theorem t_piece_small (p : Term) (cp : Term.Canonical p)
    (requires : «piece_small:requires/1» p = .ok Term.true) :
    «piece_small:ensures/1» p = .ok Term.true := by
  obtain ⟨es, s, d, l, rfl, T⟩ := pace_shape _ requires
  obtain ⟨q1, q2⟩ := eighth T.2.2.2.2.2.2.2
  have k1 : 1 ≤ min 65536 (l.tdiv 8) := by omega
  have k2 : min 65536 (l.tdiv 8) ≤ 65536 := by omega
  have k3 : 8 * min 65536 (l.tdiv 8) ≤ l := by omega
  simp only [«piece_small:ensures/1», piece_eq T, «piece_ok?/2», lim_of T, bind, Except.bind]
  simp [k1, k2, k3, Term.true]

theorem room_eq {es : List (Term × Term)} {s d l : Int} (T : WF es s d l) (b : String)
    (hb : Term.mapLookup es (.atom "probe") = some (.atom b)) (h : b = "true" ∨ b = "false") :
    Elixir.Tether.Pace.«room?/1» (.map es) =
      .ok (if b = "false" ∧ s - d + min 65536 (l.tdiv 8) ≤ l then Term.true else Term.false) := by
  have h3 := T.2.2.1
  by_cases k : s - d + min 65536 (l.tdiv 8) ≤ l <;> rcases h with rfl | rfl <;>
    simp [Elixir.Tether.Pace.«room?/1», Term.getMapKeys_map, h3, hb, ahead_of T, piece_eq T, k,
      Term.true, Term.false]

theorem probe_of {es : List (Term × Term)} {s d l : Int} (T : WF es s d l) :
    ∃ b, Term.mapLookup es (.atom "probe") = some (.atom b) ∧ (b = "true" ∨ b = "false") := by
  obtain ⟨-, -, -, ⟨b, hb, h⟩, -⟩ := T
  rcases h with rfl | rfl
  · exact ⟨_, hb, .inl rfl⟩
  · exact ⟨_, hb, .inr rfl⟩

theorem t_room_bound (p at_ : Term) (cp : Term.Canonical p)
    (requires : «room_bound:requires/2» p at_ = .ok Term.true) :
    «room_bound:ensures/2» p at_ = .ok Term.true := by
  obtain ⟨g, hr⟩ := andAlso_true requires
  obtain ⟨hp, ia⟩ := andAlso_true g
  obtain ⟨a, rfl⟩ := int_of _ ia
  obtain ⟨es, s, d, l, rfl, T⟩ := pace_shape _ hp
  obtain ⟨b, hb, h'⟩ := probe_of T
  have room : s - d + min 65536 (l.tdiv 8) ≤ l := by
    by_cases h : s - d + min 65536 (l.tdiv 8) ≤ l
    · exact h
    · simp [room_eq T b hb h', h, Term.true, Term.false] at hr
  obtain ⟨q1, q2⟩ := eighth T.2.2.2.2.2.2.2
  obtain ⟨es', e, T'⟩ := wrote_eq T (min 65536 (l.tdiv 8)) a (by omega)
  have k : s + min 65536 (l.tdiv 8) - d ≤ l := by omega
  simp only [«room_bound:ensures/2», piece_eq T, e, «ahead_ok?/2», ahead_of T', lim_of T, bind,
    Except.bind]
  simp [k, Term.true]

theorem t_room_when_landed (p : Term) (cp : Term.Canonical p)
    (requires : «room_when_landed:requires/1» p = .ok Term.true) :
    «room_when_landed:ensures/1» p = .ok Term.true := by
  obtain ⟨g, hf⟩ := andAlso_true requires
  obtain ⟨hp, h0⟩ := andAlso_true g
  obtain ⟨es, s, d, l, rfl, T⟩ := pace_shape _ hp
  simp [ahead_of T, Term.true, Term.false] at h0
  have g3 : 16384 ≤ l := T.2.2.2.2.2.2.2
  have h : s - d + min 65536 (l.tdiv 8) ≤ l := by
    obtain ⟨q1, q2⟩ := eighth g3
    omega
  obtain ⟨b, hb, h'⟩ := probe_of T
  rcases h' with rfl | rfl
  · simp [«probe/1», Term.getMapKeys_map, hb, Erlang.erlang.«=:=/2», Term.true, Term.false] at hf
  · simp [«room_when_landed:ensures/1», room_eq T _ hb (.inr rfl), h, Term.true]

theorem settle_eq {es : List (Term × Term)} {s d l : Int} (T : WF es s d l) (x f : Int) (r : Term)
    (h1 : d ≤ x) (h2 : x ≤ s) :
    ∃ es', Elixir.Tether.Pace.«settle/4» (.map es) (.integer x) (.integer f) r = .ok (.map es') ∧
      WF es' s x (max 16384 (min f (2 * l))) := by
  obtain ⟨k1, k2, k3, ⟨b, k4, hb⟩, ⟨r0, k5⟩, g1, g2, g3⟩ := T
  refine ⟨Term.mapPut (.atom "from") r (Term.mapPut (.atom "limit")
    (.integer (max 16384 (min f (2 * l)))) (Term.mapPut (.atom "landed") (.integer x) es)), ?_, ?_⟩
  · have k : Term.getMapKeys [.atom "landed", .atom "limit", .atom "sent"] (.map es) =
        [.integer d, .integer l, .integer s] := by simp [Term.getMapKeys_map, k1, k2, k3]
    simp only [Elixir.Tether.Pace.«settle/4», k]
    simp [h1, h2, max_int, min_int, bind, Except.bind]
    rw [upd _ k2]; simp only [bind, Except.bind]
    rw [upd (v := .integer l) _ (by simp [k3])]; simp only [bind, Except.bind]
    rw [upd (v := r0) _ (by simp [k5])]
  · refine ⟨?_, ?_, ?_, ⟨b, ?_, hb⟩, ⟨r, ?_⟩, by omega, h2, by omega⟩ <;> simp [k1, k4]

theorem t_settle_exact (p sent fits from_ : Term) (cp : Term.Canonical p)
    (requires : «settle_exact:requires/4» p sent fits from_ = .ok Term.true) :
    «settle_exact:ensures/4» p sent fits from_ = .ok Term.true := by
  obtain ⟨g, i2⟩ := andAlso_true requires
  obtain ⟨g, hs⟩ := andAlso_true g
  obtain ⟨g, hd⟩ := andAlso_true g
  obtain ⟨hp, i1⟩ := andAlso_true g
  obtain ⟨x, rfl⟩ := int_of _ i1
  obtain ⟨f, rfl⟩ := int_of _ i2
  obtain ⟨es, s, d, l, rfl, T⟩ := pace_shape _ hp
  simp [landed_of T, Term.true, Term.false] at hd
  simp [landed_of T, ahead_of T, Term.true, Term.false] at hs
  obtain ⟨es', e, T'⟩ := settle_eq T x f from_ hd (by omega)
  have g3 : 16384 ≤ l := T.2.2.2.2.2.2.2
  have k1 : s - x ≤ s - d := by omega
  have k : max 16384 (min f (2 * l)) ≤ 2 * l := by omega
  simp [«settle_exact:ensures/4», e, «settled_ok?/3», pace_true T', landed_of T', ahead_of T,
    ahead_of T', lim_of T, lim_of T', k, k1, Term.true]

end Elixir.Tether.PaceLawsTest
