module

public import Lynx
public import Elixir.Tether.ResumeLawsTest

/-! Lemmas for the laws in `resume_laws_test.exs`. `WF es g r d w` says a
map's entries `es` hold a well-formed side: got `g`, read `r`, told `d`,
window `w`, with `0 ≤ d ≤ r ≤ g` and `1 ≤ w`, and the other fields it needs
(more keys allowed). -/

@[expose] public section

set_option linter.unusedSimpArgs false

namespace Elixir.Tether.ResumeLawsTest
open Lynx

def WF (es : List (Term × Term)) (g r d w : Int) (e : Bool) (z : Term) : Prop :=
  Term.mapLookup es (.atom "got") = some (.integer g) ∧
  Term.mapLookup es (.atom "read") = some (.integer r) ∧
  Term.mapLookup es (.atom "told") = some (.integer d) ∧
  Term.mapLookup es (.atom "window") = some (.integer w) ∧
  Term.mapLookup es (.atom "unread_bytes") = some (.integer (g - r)) ∧
  Term.mapLookup es (.atom "their_end") = some (.atom (if e then "true" else "false")) ∧
  Term.mapLookup es (.atom "reset") = some z ∧
  (∃ b v, Term.mapLookup es (.atom "unread") = some (.bitstring b 0 v)) ∧
  (∃ t, Term.mapLookup es (.atom "their_reset") = some t) ∧
  0 ≤ d ∧ d ≤ r ∧ r ≤ g ∧ 1 ≤ w ∧ (z = .atom "nil" ∨ r = g)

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

theorem bool_of (x : Term) (h : Erlang.erlang.«is_boolean/1» x = .ok (.atom "true")) :
    ∃ b : Bool, x = .atom (if b then "true" else "false") := by
  cases x with
  | atom a =>
    by_cases h1 : a = "true"
    · exact ⟨true, by simp [h1]⟩
    · by_cases h2 : a = "false"
      · exact ⟨false, by simp [h2]⟩
      · simp [Erlang.erlang.«is_boolean/1», h1, h2] at h
  | _ => simp [Erlang.erlang.«is_boolean/1»] at h

theorem bin_of (x : Term) (h : Erlang.erlang.«is_binary/1» x = .ok (.atom "true")) :
    ∃ b v, x = .bitstring b 0 v := by
  cases x with
  | bitstring b l v =>
    by_cases k : l = 0
    · subst k; exact ⟨b, v, rfl⟩
    · simp [Erlang.erlang.«is_binary/1», k] at h
  | _ => simp [Erlang.erlang.«is_binary/1»] at h

theorem whole (b : ByteArray) : Term.Bitstring.bitSize b 0 % 8 = 0 := by
  simp only [Term.Bitstring.bitSize]
  split <;> simp

theorem ne_nil (x : Term) :
    (x = .atom "nil" ∧ Erlang.erlang.«/=/2» x (.atom "nil") = .ok (.atom "false")) ∨
    (x ≠ .atom "nil" ∧ Erlang.erlang.«/=/2» x (.atom "nil") = .ok (.atom "true")) := by
  cases x with
  | atom a =>
    by_cases e : a = "nil"
    · exact .inl ⟨by rw [e], by simp [Erlang.erlang.«/=/2», e]⟩
    · exact .inr ⟨by simp [e], by simp [Erlang.erlang.«/=/2», e]⟩
  | _ => exact .inr ⟨by simp, by simp [Erlang.erlang.«/=/2»]⟩

theorem ne_atom (a b : String) :
    Erlang.erlang.«/=/2» (.atom a) (.atom b) =
      .ok (.atom (if a = b then "false" else "true")) := by
  by_cases e : a = b <;> simp [Erlang.erlang.«/=/2», e]

theorem eq_nil (x : Term) (n m : Int)
    (h : Except.orElse (Erlang.erlang.«=:=/2» x (.atom "nil"))
      (Erlang.erlang.«=:=/2» (.integer n) (.integer m)) = .ok (.atom "true")) :
    x = .atom "nil" ∨ n = m := by
  by_cases e : n = m
  · exact .inr e
  · left
    cases x with
    | atom a =>
      by_cases k : a = "nil"
      · rw [k]
      · simp [Erlang.erlang.«=:=/2», Except.orElse, bind, Except.bind, Term.true, Term.false, k, e] at h
    | _ => simp [Erlang.erlang.«=:=/2», Except.orElse, bind, Except.bind, Term.true, Term.false, e] at h

theorem nil_eq (x : Term) (n m : Int) (h : x = .atom "nil" ∨ n = m) :
    Except.orElse (Erlang.erlang.«=:=/2» x (.atom "nil"))
      (Erlang.erlang.«=:=/2» (.integer n) (.integer m)) = .ok (.atom "true") := by
  rcases h with rfl | rfl
  · simp [Erlang.erlang.«=:=/2», Except.orElse, bind, Except.bind, Term.true, Term.false]
  · cases x with
    | atom a =>
      by_cases k : a = "nil" <;>
        simp [Erlang.erlang.«=:=/2», Except.orElse, bind, Except.bind, Term.true, Term.false, k]
    | _ => simp [Erlang.erlang.«=:=/2», Except.orElse, bind, Except.bind, Term.true, Term.false]

theorem guard_body {c : Except Exception Term} {body : Unit → Except Exception Term}
    (h : Except.guard c body (fun _ => pure (Term.atom "false")) = .ok (.atom "true")) :
    c = .ok (.atom "true") ∧ body () = .ok (.atom "true") := by
  rcases c with e | v
  · cases e <;> simp [Except.tryWith] at h <;> simp_all [pure, Except.pure]
  · simp [Except.tryWith] at h
    split at h
    · exact ⟨rfl, h⟩
    · simp [pure, Except.pure] at h

theorem side_shape (p : Term) (h : «side?/1» p = .ok (.atom "true")) :
    ∃ es g r d w e z, p = .map es ∧ WF es g r d w e z := by
  unfold «side?/1» at h
  simp only at h
  split at h
  · rename_i got read reset their_end their_reset told unread unread_bytes window hk
    obtain ⟨es, rfl, -, hl⟩ := Term.getMapKeys_eq_cons hk
    simp only [List.zip, List.zipWith, List.mem_cons, List.not_mem_nil, forall_eq_or_imp] at hl
    obtain ⟨h1, h2, h3, h4, h5, h6, h7, h8, h9, -⟩ := hl
    obtain ⟨a1, -⟩ := guard_body h
    obtain ⟨i1, a2⟩ := andAlso_true a1; obtain ⟨i2, a3⟩ := andAlso_true a2
    obtain ⟨i3, a4⟩ := andAlso_true a3; obtain ⟨i4, a5⟩ := andAlso_true a4
    obtain ⟨i5, a6⟩ := andAlso_true a5; obtain ⟨i6, a7⟩ := andAlso_true a6
    obtain ⟨i7, a7⟩ := andAlso_true a7
    obtain ⟨g1, a8⟩ := andAlso_true a7; obtain ⟨g2, a9⟩ := andAlso_true a8
    obtain ⟨g3, b1⟩ := andAlso_true a9
    clear h hk a1 a2 a3 a4 a5 a6 a7 a8 a9
    obtain ⟨g, rfl⟩ := int_of _ i1; obtain ⟨r, rfl⟩ := int_of _ i2
    obtain ⟨d, rfl⟩ := int_of _ i3; obtain ⟨w, rfl⟩ := int_of _ i4
    obtain ⟨u, rfl⟩ := int_of _ i5; obtain ⟨e, rfl⟩ := bool_of _ i6
    obtain ⟨ub, uv, rfl⟩ := bin_of _ i7
    simp only [Erlang.erlang.«-/2», bind, Except.bind] at b1
    obtain ⟨g4, b2⟩ := andAlso_true b1; obtain ⟨g5, b3⟩ := andAlso_true b2
    have g6 := eq_nil _ _ _ b3
    simp [Term.true, Term.false] at g1 g2 g3 g4 g5
    subst g4
    exact ⟨es, g, r, d, w, e, reset, rfl, h1, h2, h6, h9, h8, h4, h3, ⟨_, _, h7⟩, ⟨_, h5⟩,
      g1, g2, g3, g5, g6⟩
  · simp at h

theorem side_true {es : List (Term × Term)} {g r d w : Int} {e : Bool} {z : Term}
    (T : WF es g r d w e z) : «side?/1» (.map es) = .ok (.atom "true") := by
  obtain ⟨h1, h2, h3, h4, h5, h6, h7, ⟨a, _, h8⟩, ⟨b, h9⟩, g1, g2, g3, g4, g5⟩ := T
  have k := nil_eq z r g g5
  simp at k
  rcases k with k | ⟨k, k'⟩ <;> cases e <;>
    simp [«side?/1», Term.getMapKeys_map, h1, h2, h3, h4, h5, h6, h7, h8, h9, g1, g2, g3, g4, k,
      Erlang.erlang.«is_boolean/1», Erlang.erlang.«is_binary/1», Except.orElse, bind, Except.bind] <;>
    simp [k']

theorem upd {es : List (Term × Term)} {k v : Term} (x : Term) (h : Term.mapLookup es k = some v) :
    Erlang.maps.«update/3» k x (.map es) = .ok (.map (Term.mapPut k x es)) :=
  Erlang.maps.update_of_getMapKeys (found := v) (by simp [Term.getMapKeys_single, h])

theorem size_of (b : Term) (h : Erlang.erlang.«is_binary/1» b = .ok (.atom "true")) :
    ∃ n : Nat, Erlang.erlang.«byte_size/1» b = .ok (.integer n) := by
  cases b with
  | bitstring bytes l v => exact ⟨_, by simp [Erlang.erlang.«byte_size/1»]; rfl⟩
  | _ => simp [Erlang.erlang.«is_binary/1»] at h

theorem got_of {es : List (Term × Term)} {g r d w : Int} {e : Bool} {z : Term}
    (T : WF es g r d w e z) : «got/1» (.map es) = .ok (.integer g) := by
  simp [«got/1», Term.getMapKeys_map, T.1]

theorem told_of {es : List (Term × Term)} {g r d w : Int} {e : Bool} {z : Term}
    (T : WF es g r d w e z) : «told/1» (.map es) = .ok (.integer d) := by
  simp [«told/1», Term.getMapKeys_map, T.2.2.1]

theorem window_of {es : List (Term × Term)} {g r d w : Int} {e : Bool} {z : Term}
    (T : WF es g r d w e z) : «window/1» (.map es) = .ok (.integer w) := by
  simp [«window/1», Term.getMapKeys_map, T.2.2.2.1]

theorem unread_of {es : List (Term × Term)} {g r d w : Int} {e : Bool} {z : Term}
    (T : WF es g r d w e z) : «unread/1» (.map es) = .ok (.integer (g - r)) := by
  simp [«unread/1», Term.getMapKeys_map, T.2.2.2.2.1]

/-- What `came/2` gives for `n` bytes: refused, or taken within the window. -/
theorem came_eq {es : List (Term × Term)} {g r d w : Int} {e : Bool} {z : Term}
    (T : WF es g r d w e z) (bytes : Term) (n : Nat)
    (hb : ∃ b v, bytes = .bitstring b 0 v)
    (hn : Erlang.erlang.«byte_size/1» bytes = .ok (.integer n)) :
    (∃ why, (why = "broken" ∨ why = "overloaded") ∧
      Elixir.Tether.Resume.«came/2» (.map es) (.tuple #[.atom "bytes", bytes]) =
        .ok (.tuple #[.atom "error", .atom why])) ∨
    (∃ es' r', g + n ≤ d + w ∧ WF es' (g + n) r' d w e z ∧
      Elixir.Tether.Resume.«came/2» (.map es) (.tuple #[.atom "bytes", bytes]) =
        .ok (.tuple #[.atom "ok", .map es'])) := by
  obtain ⟨h1, h2, h3, h4, h5, h6, h7, ⟨a, av, h8⟩, ⟨x, h9⟩, g1, g2, g3, g4, g5⟩ := T
  cases e with
  | true =>
    left; refine ⟨"broken", .inl rfl, ?_⟩
    simp only [ite_true] at h6
    simp [Elixir.Tether.Resume.«came/2», ne_atom, hn, Term.getMapKeys_map, h6]
  | false =>
    simp only [Bool.false_eq_true, ite_false] at h6
    rcases ne_nil x with ⟨rfl, -⟩ | ⟨-, hx⟩
    case inr =>
      left; refine ⟨"broken", .inl rfl, ?_⟩
      simp [Elixir.Tether.Resume.«came/2», ne_atom, hn, Term.getMapKeys_map, h6, h9, hx]
    by_cases fits : g + n ≤ d + w
    case neg =>
      left; refine ⟨"overloaded", .inr rfl, ?_⟩
      have c : d + w < g + n := by omega
      simp [Elixir.Tether.Resume.«came/2», ne_atom, hn, Term.getMapKeys_map, h1, h3, h4, h6, h9, c]
    right
    have c : ¬ d + w < g + n := by omega
    rcases ne_nil z with ⟨rfl, -⟩ | ⟨hz, hz'⟩
    · obtain ⟨b, bv, rfl⟩ := hb
      refine ⟨Term.mapPut (.atom "unread_bytes") (.integer (g - r + n))
        (Term.mapPut (.atom "unread") (.bitstring (a ++ b) 0 (Term.Bitstring.valid_aligned _))
          (Term.mapPut (.atom "got") (.integer (g + n)) es)), r, fits, ?_, ?_⟩
      · have u : g + n - r = g - r + n := by omega
        refine ⟨?_, ?_, ?_, ?_, ?_, ?_, ?_, ⟨a ++ b, Term.Bitstring.valid_aligned _, ?_⟩, ⟨.atom "nil", ?_⟩,
          g1, g2, by omega, g4, .inl rfl⟩ <;>
          simp [h1, h2, h3, h4, h6, h7, h8, h9, u]
      · simp [Elixir.Tether.Resume.«came/2», ne_atom, Elixir.Tether.Resume.«kept/3», hn,
          Term.getMapKeys_map, h1, h3, h4, h5, h6, h7, h8, h9, c, Term.Bitstring.binarySegment,
          Term.Bitstring.append, whole]
        rw [upd _ h1]; simp only [bind, Except.bind, and_self, ↓reduceIte]
        rw [upd (v := .bitstring a 0 av) _ (by simp [h8])]; simp only [bind, Except.bind]
        rw [upd (v := .integer (g - r)) _ (by simp [h5])]
    · refine ⟨Term.mapPut (.atom "read") (.integer (g + n))
        (Term.mapPut (.atom "got") (.integer (g + n)) es), g + n, fits, ?_, ?_⟩
      · have e : r = g := by rcases g5 with h | h; exact absurd h hz; exact h
        refine ⟨?_, ?_, ?_, ?_, ?_, ?_, ?_, ⟨a, av, ?_⟩, ⟨.atom "nil", ?_⟩, g1, by omega, by omega, g4,
          .inr rfl⟩ <;> simp [h1, h2, h3, h4, h5, h6, h7, h8, h9, e]
      · simp [Elixir.Tether.Resume.«came/2», ne_atom, hn, Term.getMapKeys_map, h1, h3, h4, h6, h7, h9, c, hz']
        rw [upd _ h1]; simp only [bind, Except.bind]
        rw [upd (v := .integer r) _ (by simp [h2])]

theorem t_bytes_in_window (r bytes : Term)
    (requires : «bytes_in_window:requires/2» r bytes = .ok Term.true) :
    «bytes_in_window:ensures/2» r bytes = .ok Term.true := by
  obtain ⟨hs, hb⟩ := andAlso_true requires
  obtain ⟨n, hn⟩ := size_of _ hb
  obtain ⟨es, g, rd, d, w, e, z, rfl, T⟩ := side_shape _ hs
  rcases came_eq T bytes n (bin_of _ hb) hn with ⟨why, hw, h⟩ | ⟨es', r', fits, T', h⟩
  · rcases hw with rfl | rfl <;>
      simp [«bytes_in_window:ensures/2», hn, h, «came_ok?/3», Term.true]
  · have small : g + n - r' ≤ w := by
      have := T'.2.2.2.2.2.2.2.2.2.2.1
      omega
    simp [«bytes_in_window:ensures/2», hn, h, «came_ok?/3», side_true T', got_of T', got_of T,
      told_of T', told_of T, window_of T', window_of T, unread_of T', fits, small, Term.true]

theorem sender_shape (p : Term) (h : «sender?/1» p = .ok (.atom "true")) :
    ∃ es, ∃ t u v w : Int, p = .map es ∧
      Term.mapLookup es (.atom "taken_in") = some (.integer t) ∧
      Term.mapLookup es (.atom "upto") = some (.integer u) ∧
      Term.mapLookup es (.atom "written") = some (.integer v) ∧
      Term.mapLookup es (.atom "window") = some (.integer w) := by
  unfold «sender?/1» at h
  simp only at h
  split at h
  · rename_i taken_in upto window written hk
    obtain ⟨es, rfl, -, hl⟩ := Term.getMapKeys_eq_cons hk
    simp only [List.zip, List.zipWith, List.mem_cons, List.not_mem_nil, forall_eq_or_imp] at hl
    obtain ⟨h1, h2, h3, h4, -⟩ := hl
    obtain ⟨a1, -⟩ := guard_body h
    obtain ⟨i1, a2⟩ := andAlso_true a1; obtain ⟨i2, a3⟩ := andAlso_true a2
    obtain ⟨i3, i4⟩ := andAlso_true a3
    obtain ⟨t, rfl⟩ := int_of _ i1; obtain ⟨u, rfl⟩ := int_of _ i2
    obtain ⟨v, rfl⟩ := int_of _ i3; obtain ⟨w, rfl⟩ := int_of _ i4
    exact ⟨es, t, u, v, w, rfl, h1, h2, h4, h3⟩
  · simp at h

theorem t_taken_refused (r read : Term)
    (requires : «taken_refused:requires/2» r read = .ok Term.true) :
    «taken_refused:ensures/2» r read = .ok Term.true := by
  obtain ⟨g, hr⟩ := andAlso_true requires
  obtain ⟨hs, hi⟩ := andAlso_true g
  obtain ⟨n, rfl⟩ := int_of _ hi
  obtain ⟨es, t, u, v, w, rfl, h1, h2, h3, h4⟩ := sender_shape _ hs
  have out : n < u - w ∨ v < n := by
    by_cases c1 : n < u - w
    · exact .inl c1
    · by_cases c2 : v < n
      · exact .inr c2
      · simp [«upto/1», «window/1», «written/1», Term.getMapKeys_map, h2, h3, h4, c1, c2,
          Except.orElse, bind, Except.bind, Term.true, Term.false] at hr
  rcases out with c | c
  · have c' : ¬ u - w ≤ n := by omega
    simp [«taken_refused:ensures/2», Elixir.Tether.Resume.«came/2», Term.getMapKeys_map, h2, h3, h4,
      c', Term.true]
  · have c' : ¬ n ≤ v := by omega
    by_cases c'' : u - w ≤ n <;>
      simp [«taken_refused:ensures/2», Elixir.Tether.Resume.«came/2», Term.getMapKeys_map, h2, h3,
        h4, c', c'', Term.true]

theorem max_int (a b : Int) :
    Erlang.erlang.«max/2» (.integer a) (.integer b) = .ok (.integer (max a b)) := by
  simp only [Erlang.erlang.«max/2», Term.compare]
  by_cases h : b ≤ a
  · have e : (compare a b).isGE = true := by simp [Int.isGE_compare, h]
    simp [e, Int.max_eq_left h]
  · have e : compare a b = .lt := Int.compare_eq_lt.mpr (by omega)
    simp [e, Int.max_eq_right (Int.le_of_not_le h)]

theorem t_room_exact (r : Term) (requires : «room_exact:requires/1» r = .ok Term.true) :
    «room_exact:ensures/1» r = .ok Term.true := by
  obtain ⟨es, t, u, v, w, rfl, h1, h2, h3, h4⟩ := sender_shape _ requires
  have room : Elixir.Tether.Resume.«room/1» (.map es) = .ok (.integer (max (u - t) 0)) := by
    simp [Elixir.Tether.Resume.«room/1», Term.getMapKeys_map, h1, h2, max_int]
  by_cases c : u ≤ t
  · have m : max (u - t) 0 = 0 := by omega
    simp [«room_exact:ensures/1», room, m, «room_ok?/2», «upto/1», «taken_in/1»,
      Term.getMapKeys_map, h1, h2, c, Except.orElse, bind, Except.bind, Term.true, Term.false]
  · have m : max (u - t) 0 = u - t := by omega
    have p : 0 ≤ u - t := by omega
    have q : ¬ u - t = 0 := by omega
    have s : t + (u - t) = u := by omega
    simp [«room_exact:ensures/1», room, m, p, q, s, «room_ok?/2», «upto/1», «taken_in/1»,
      Term.getMapKeys_map, h1, h2, Except.orElse, bind, Except.bind, Term.true, Term.false]
    omega

end Elixir.Tether.ResumeLawsTest
