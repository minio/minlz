import Minlz.Go.Simd.Split
import Minlz.Go.Simd.Advance
import Minlz.Go.Simd.Ents
/-! # `runEnt`

It has three parts: Go code that runs the first operations, the loops, and Go code that runs the rest. `Mid` is what each of the first two leaves to the next. What each part does is a disjunction over the
paths through it, in the form in which `vcgen +jp` gives it. -/
open Go2Lean Std.WP
namespace minlz
variable {c : simdChunk} {s0 : Slice Int64} {dst cont lits d : Slice UInt8} {book : Option dictPhrases} {st : Option (Slice Int64)} {k n hd : Int64} {cur : Slice Int64}
theorem movedEnt.refl {k : Int64} {c : Option simdChunk} {s : Slice Int64} : movedEnt (some s) (some s) c k k := ⟨s, s, rfl, rfl, by omega, by omega, by omega⟩
theorem movedEnt.trans {st2 st1 st0 : Option (Slice Int64)} {c : Option simdChunk} {i k n : Int64} (h : movedEnt st1 st0 c i k) (h' : movedEnt st2 st1 c k n) : movedEnt st2 st0 c i n := by
  obtain ⟨s, s0, rfl, rfl, h1, h2, h3⟩ := h; obtain ⟨s2, _, rfl, e, g1, g2, g3⟩ := h'; cases e
  exact ⟨_, _, rfl, rfl, by omega, by omega, by omega⟩
/-- Hides `p` from omega, which would go through its cases. -/
structure Stash (p : Prop) : Prop where out : p
/-- After the first `k` operations of `c`, unless one had an error. -/
structure Mid (c : simdChunk) (s0 : Slice Int64) (dst cont d : Slice UInt8) (st : Option (Slice Int64)) (k : Int64) (cur : Slice Int64) : Prop where
  size : (d.data.size : Int) = dst.data.size
  has : four st
  k0 : 0 ≤ k.toInt
  k1 : k.toInt ≤ c.tok.data.size
  run : (st.getD default).data[3]!.toInt = 0 → lastOk st ∧ movedEnt st (Option.some s0) (Option.some c) 0 k ∧ (st.getD default).data[0]!.toInt ≤ cont.data.size + d.data.size ∧ (k.toInt < c.tok.data.size → «at» (Option.some c) k cur)
theorem ent_head {p} (hn : n.toInt = c.tok.data.size) (l : lastOk (some s0)) (r : s0.data[0]!.toInt ≤ cont.data.size + dst.data.size)
    (H : Stash ((s0.data[(Int64.toInt 0).toNat]! < hd ∧ ∃ (a : Int64) (a_1 : Slice Int64) (a_2 : Slice UInt8) (b : Option (Slice Int64)), ((((a_2.data.size : Int) = dst.data.size ∧ Int64.toInt 0 ≤ a.toInt) ∧ a.toInt ≤ n.toInt) ∧ four b ∧
      ((b.getD default).data[3]!.toInt = 0 → (((lastOk b ∧ movedEnt b (some s0) (some c) 0 a) ∧ (b.getD default).data[0]!.toInt ≤ cont.data.size + a_2.data.size) ∧ «at» (some c) a a_1) ∧
        (a.toInt = n.toInt ∨ hd.toInt ≤ (b.getD default).data[0]!.toInt))) ∧ d = a_2 ∧ st = b ∧ k = a ∧ cur = a_1) ∨
      ¬s0.data[(Int64.toInt 0).toNat]! < hd ∧ d = dst ∧ st = some s0 ∧ k = 0 ∧ cur = Slice.ofList (List.replicate 4 0) p)) :
    Mid c s0 dst cont d st k cur ∧ ((st.getD default).data[3]!.toInt = 0 → k.toInt = n.toInt ∨ hd.toInt ≤ (st.getD default).data[0]!.toInt) := by
  rcases H.out with ⟨-, a, a1, a2, b, ⟨⟨⟨h1, h2⟩, h3⟩, h4, h5⟩, rfl, rfl, rfl, rfl⟩ | ⟨h, rfl, rfl, rfl, rfl⟩
  · exact ⟨⟨h1, h4, h2, by omega, fun z => have ⟨⟨⟨⟨q1, q2⟩, q3⟩, q4⟩, _⟩ := h5 z; ⟨q1, q2, q3, fun _ => q4⟩⟩, fun z => (h5 z).2⟩
  · refine ⟨⟨rfl, ⟨_, rfl, lastOk.size l⟩, Int.le_refl _, Int.natCast_nonneg _, fun _ => ⟨l, movedEnt.refl, r, fun _ => at_zero⟩⟩, fun _ => .inr ?_⟩
    rw [Int64.lt_iff_toInt_lt] at h; exact Int.not_lt.1 h
/-- `g` says whether the next part runs: operations are left, and none had an error. -/
structure Goes (n k : Int64) (st : Option (Slice Int64)) (g : Bool) : Prop where
  yes : g = true → k < n ∧ ∃ a, st = some a ∧ a.data[3]! = 0
  no : ¬g = true → ¬k < n ∨ ∃ a, st = some a ∧ ¬a.data[3]! = 0
theorem Goes.of {σ : Type} {g : Bool} (H : (k < n ∧ ∃ a, st = some a ∧ ∃ _ : σ, g = decide (a.data[(Int64.toInt 3).toNat]! = 0)) ∨ ¬k < n ∧ g = false) : Goes n k st g := by
  rcases H with ⟨h, a, rfl, -, rfl⟩ | ⟨h, rfl⟩
  · exact ⟨fun z => ⟨h, a, rfl, of_decide_eq_true z⟩, fun z => .inr ⟨a, rfl, fun e => z (decide_eq_true e)⟩⟩
  · exact ⟨fun h => absurd h Bool.false_ne_true, fun _ => .inl h⟩
theorem ent_go {g : Bool} (M : Mid c s0 dst cont d st k cur) (hn : n.toInt = c.tok.data.size) (H : Goes n k st g) :
    (g = true → k.toInt < n.toInt ∧ (st.getD default).data[3]!.toInt = 0 ∧ lastOk st ∧ movedEnt st (some s0) (some c) 0 k ∧ (st.getD default).data[0]!.toInt ≤ cont.data.size + d.data.size ∧ «at» (some c) k cur) ∧
      (¬g = true → k.toInt = n.toInt ∨ ¬(st.getD default).data[3]!.toInt = 0) := by
  have k1 := M.k1
  refine ⟨fun z => ?_, fun z => ?_⟩
  · obtain ⟨h, a, rfl, z⟩ := H.yes z
    rw [Int64.lt_iff_toInt_lt] at h
    have z : ((some a).getD default).data[3]!.toInt = 0 := congrArg Int64.toInt z
    obtain ⟨q1, q2, q3, q4⟩ := M.run z
    exact ⟨h, z, q1, q2, q3, q4 (by omega)⟩
  · rcases H.no z with h | ⟨a, rfl, h⟩
    · rw [Int64.lt_iff_toInt_lt] at h; exact .inl (by omega)
    · exact .inr fun e => h (Int64.toInt_inj.1 e)
theorem ent_loops {g : Bool} {c' : Option simdChunk} {d' cont' lits' : Slice UInt8} {book' : Option dictPhrases} {st' : Option (Slice Int64)} {q k' nEnt ce e : Int64} {cur' : Slice Int64} {w w' : World}
    (M : Mid c s0 dst cont d st k cur) (hn : n.toInt = c.tok.data.size) (G : Goes n k st g)
    (H : Stash (g = true ∧ ((nEnt = 0 ∧ ∃ (a : Int64) (b : Slice Int64), (((0 ≤ a.toInt ∧ a.toInt ≤ (((some c).getD default).tok.data.size : Int)) ∧ «at» (some c) a b) ∧ (a.toInt = 0 ∨ ce.toInt - lenAll (some c) + lenTo (some c) a + 64 ≤ e.toInt)) ∧
          ((k < a ∧ ∃ (a_1 : Int64) (a_2 a_3 a_4 : Slice UInt8) (a_5 : Option simdChunk) (a_6 : Option dictPhrases) (b_1 : Option (Slice Int64)) (s : World),
              ((((((((a_2.data.size : Int) = d.data.size ∧ same a_3 cont) ∧ same a_4 lits) ∧ kept a_5 (some c)) ∧ keptBook a_6 book) ∧ k.toInt ≤ a_1.toInt) ∧ a_1.toInt ≤ a.toInt) ∧ four b_1 ∧
                ((b_1.getD default).data[3]!.toInt = 0 → ((lastOk b_1 ∧ movedEnt b_1 st a_5 k a_1) ∧ (b_1.getD default).data[0]!.toInt ≤ a_3.data.size + a_2.data.size) ∧
                  (True → a_1.toInt = a.toInt ∨ a_1.toInt = k.toInt ∧ movedEnt b_1 st a_5 k k))) ∧
              ((a_1 = a ∧ c' = a_5 ∧ d' = a_2 ∧ cont' = a_3 ∧ lits' = a_4 ∧ book' = a_6 ∧ st' = b_1 ∧ q = a - k ∧ k' = a ∧ cur' = b ∧ w = s) ∨
                ¬a_1 = a ∧ c' = a_5 ∧ d' = a_2 ∧ cont' = a_3 ∧ lits' = a_4 ∧ book' = a_6 ∧ st' = b_1 ∧ q = 0 ∧ k' = k ∧ cur' = cur ∧ w = s)) ∨
            ¬k < a ∧ c' = some c ∧ d' = d ∧ cont' = cont ∧ lits' = lits ∧ book' = book ∧ st' = st ∧ q = 0 ∧ k' = k ∧ cur' = cur ∧ w = w')) ∨
        ¬nEnt = 0 ∧ ∃ (_ : PUnit) (x : Int64) (x_1 : World), (x_1 = w' ∧ (ce + 64 + 64 * nEnt ≤ e ∧ x = 4611686018427387904 ∨ ¬ce + 64 + 64 * nEnt ≤ e ∧ x = e)) ∧
          ∃ (a : Int64) (a_1 a_2 a_3 : Slice UInt8) (a_4 : Option simdChunk) (a_5 : Option dictPhrases) (b : Option (Slice Int64)) (s : World),
            ((((((((a_1.data.size : Int) = d.data.size ∧ same a_2 cont) ∧ same a_3 lits) ∧ kept a_4 (some c)) ∧ keptBook a_5 book) ∧ k.toInt ≤ a.toInt) ∧ a.toInt ≤ n.toInt) ∧ four b ∧
              ((b.getD default).data[3]!.toInt = 0 → ((lastOk b ∧ movedEnt b st a_4 k a) ∧ (b.getD default).data[0]!.toInt ≤ a_2.data.size + a_1.data.size) ∧
                (x.toInt = 4611686018427387904 → a.toInt = n.toInt ∨ a.toInt = k.toInt ∧ movedEnt b st a_4 k k))) ∧
            ((k < a ∧ ∃ (_ : PUnit) (x : Option simdChunk) (x_2 : Slice Int64) (x_3 : World),
                ((a < n ∧ ∃ (a_6 : Slice Int64) (b : Option simdChunk) (s : World), («at» b a a_6 ∧ kept b a_4) ∧ x = b ∧ x_2 = a_6 ∧ x_3 = s) ∨ ¬a < n ∧ x = a_4 ∧ x_2 = cur ∧ x_3 = s) ∧
                c' = x ∧ d' = a_1 ∧ cont' = a_2 ∧ lits' = a_3 ∧ book' = a_5 ∧ st' = b ∧ q = a - k ∧ k' = a ∧ cur' = x_2 ∧ w = x_3) ∨
              ¬k < a ∧ c' = a_4 ∧ d' = a_1 ∧ cont' = a_2 ∧ lits' = a_3 ∧ book' = a_5 ∧ st' = b ∧ q = 0 ∧ k' = k ∧ cur' = cur ∧ w = s)) ∨
      ¬g = true ∧ c' = some c ∧ d' = d ∧ cont' = cont ∧ lits' = lits ∧ book' = book ∧ st' = st ∧ q = 0 ∧ k' = k ∧ cur' = cur ∧ w = w')) :
    (c' = some c ∧ cont' = cont ∧ lits' = lits ∧ book' = book) ∧ Mid c s0 dst cont d' st' k' cur' := by
  have k0 := M.k0; have k1 := M.k1; have sz := M.size
  have G := ent_go M hn G
  rcases H.out with ⟨g, H⟩ | ⟨-, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩
  · obtain ⟨g1, g2, g3, g4, g5, g6⟩ := G.1 g
    rcases H with ⟨-, a, b, ⟨⟨⟨p1, p2⟩, p3⟩, -⟩, H⟩ | ⟨-, -, x, -, -, a, a1, a2, a3, a4, a5, b, s, ⟨⟨⟨⟨⟨⟨⟨m1, m2⟩, m3⟩, m4⟩, m5⟩, m6⟩, m7⟩, m8, m9⟩, H⟩
    · rcases H with ⟨q, a1, a2, a3, a4, a5, a6, b1, s, ⟨⟨⟨⟨⟨⟨⟨m1, m2⟩, m3⟩, m4⟩, m5⟩, m6⟩, m7⟩, m8, m9⟩, H⟩ | ⟨-, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩
      · cases (m2 : _ = _); cases (m3 : _ = _); cases (m4 : _ = _); cases (m5 : _ = _)
        rcases H with ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩ | ⟨ne, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩
        · exact ⟨⟨rfl, rfl, rfl, rfl⟩, by omega, m8, by omega, p2, fun z => have ⟨⟨⟨h1, h2⟩, h3⟩, _⟩ := m9 z; ⟨h1, g4.trans h2, h3, fun _ => p3⟩⟩
        · refine ⟨⟨rfl, rfl, rfl, rfl⟩, by omega, m8, k0, k1, fun z => ?_⟩
          obtain ⟨⟨⟨h1, h2⟩, h3⟩, h4⟩ := m9 z
          rcases h4 (by decide) with h4 | ⟨-, h4⟩
          · exact absurd (Int64.toInt_inj.1 h4) ne
          · exact ⟨h1, g4.trans h4, h3, fun _ => g6⟩
      · exact ⟨⟨rfl, rfl, rfl, rfl⟩, M⟩
    · cases (m2 : _ = _); cases (m3 : _ = _); cases (m4 : _ = _); cases (m5 : _ = _)
      rcases H with ⟨-, -, x, y, z, H, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩ | ⟨h, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩
      · have key : c' = some c ∧ (k'.toInt < n.toInt → «at» (some c) k' cur') := by
          rcases H with ⟨-, a6, b, s, ⟨e1, e2⟩, rfl, rfl, rfl⟩ | ⟨h, rfl, rfl, rfl⟩
          · cases (e2 : _ = _); exact ⟨rfl, fun _ => e1⟩
          · rw [Int64.lt_iff_toInt_lt] at h; exact ⟨rfl, fun q => absurd q h⟩
        exact ⟨⟨key.1, rfl, rfl, rfl⟩, by omega, m8, by omega, by omega, fun z => have ⟨⟨⟨h1, h2⟩, h3⟩, _⟩ := m9 z; ⟨h1, g4.trans h2, h3, fun q => key.2 (by omega)⟩⟩
      · rw [Int64.lt_iff_toInt_lt] at h
        obtain rfl : k' = a := Int64.toInt_inj.1 (by omega)
        exact ⟨⟨rfl, rfl, rfl, rfl⟩, by omega, m8, k0, k1, fun z => have ⟨⟨⟨h1, h2⟩, h3⟩, _⟩ := m9 z; ⟨h1, g4.trans h2, h3, fun _ => g6⟩⟩
  · exact ⟨⟨rfl, rfl, rfl, rfl⟩, M⟩
theorem ent_tail {g : Bool} {d' : Slice UInt8} {st' : Option (Slice Int64)} (M : Mid c s0 dst cont d st k cur) (hn : n.toInt = c.tok.data.size) (r : (cont.data.size : Int) + dst.data.size ≤ 1099511627776)
    (G : Goes n k st g)
    (H : Stash ((g = true ∧ ∃ (a : Int64) (a_1 : Slice Int64) (a_2 : Slice UInt8) (b : Option (Slice Int64)), ((((a_2.data.size : Int) = d.data.size ∧ k.toInt ≤ a.toInt) ∧ a.toInt ≤ n.toInt) ∧ four b ∧
        ((b.getD default).data[3]!.toInt = 0 → (((lastOk b ∧ movedEnt b st (some c) k a) ∧ (b.getD default).data[0]!.toInt ≤ cont.data.size + a_2.data.size) ∧ «at» (some c) a a_1) ∧
          (a.toInt = n.toInt ∨ Int64.toInt 9223372036854775807 ≤ (b.getD default).data[0]!.toInt))) ∧ d' = a_2 ∧ st' = b) ∨ ¬g = true ∧ d' = d ∧ st' = st)) :
    (d'.data.size : Int) = dst.data.size ∧ four st' ∧ ((st'.getD default).data[3]!.toInt = 0 → lastOk st' ∧ movedEntAll st' (some s0) (some c) ∧ (st'.getD default).data[0]!.toInt ≤ cont.data.size + d'.data.size) := by
  have sz := M.size; have G := ent_go M hn G
  have all : ∀ {st' : Option (Slice Int64)} {a : Int64}, a.toInt = n.toInt → movedEnt st' (some s0) (some c) 0 a → movedEntAll st' (some s0) (some c) := fun {st' a} e h => by
    obtain rfl : a = c.tok.len := Int64.toInt_inj.1 (by rw [e, hn, len_toInt])
    obtain ⟨s, s0, rfl, e, h1, h2, h3⟩ := h; cases e
    have a := ents_all (d := c); have z := ents_at (d := c) 0
    exact ⟨_, _, rfl, rfl, by omega, by omega, by omega⟩
  rcases H.out with ⟨g, a, a1, a2, b, ⟨⟨⟨h1, h2⟩, h3⟩, h4, h5⟩, rfl, rfl⟩ | ⟨g, rfl, rfl⟩
  · obtain ⟨g1, g2, g3, g4, g5, g6⟩ := G.1 g
    refine ⟨by omega, h4, fun z => ?_⟩
    obtain ⟨⟨⟨⟨q1, q2⟩, q3⟩, q4⟩, q5⟩ := h5 z
    have m : Int64.toInt 9223372036854775807 = 9223372036854775807 := by decide
    exact ⟨q1, all (by omega) (g4.trans q2), q3⟩
  · refine ⟨sz, M.has, fun z => ?_⟩
    obtain ⟨q1, q2, q3, -⟩ := M.run z
    exact ⟨q1, all ((G.2 g).resolve_right (fun h => h z)) q2, q3⟩
/-! The numbers that `runEnt` starts from. -/
theorem Hs_le (d : simdChunk) (i : Nat) : Hs d i ≤ i := Nat.le_trans List.countP_le_length (Nat.le_of_eq List.length_range)
theorem ents_tok (d : simdChunk) : entsAll (some d) ≤ d.tok.data.size := by
  show entsTo (some d) _ ≤ _
  rw [entsTo_eq, show (Int64.ofNat d.tok.data.size).toInt.toNat = d.tok.data.size by rw [Int64.toInt_ofNat_of_lt d.tok.size_lt, Int.toNat_natCast]]; exact Int.ofNat_le.2 (Hs_le d _)
theorem ent_end {a b : Slice UInt8} (h : (a.data.size : Int) + b.data.size ≤ 1099511627776) : (a.len + b.len).toInt = a.data.size + b.data.size := by
  rw [Int64.toInt_add, show a.len.toInt = _ from Int64.toInt_ofNat_of_lt a.size_lt, show b.len.toInt = _ from Int64.toInt_ofNat_of_lt b.size_lt, bm (by omega) (by omega)]
theorem ent_flat {f : Bool} {x : Int64} (h : f = true ∧ x = 32 ∨ ¬f = true ∧ x = 1) : 1 ≤ x.toInt ∧ (f = true → 32 ≤ x.toInt) := by
  rcases h with ⟨h, rfl⟩ | ⟨h, rfl⟩
  · exact ⟨by decide, fun _ => by decide⟩
  · exact ⟨by decide, fun q => absurd q h⟩
theorem ent_ce {s : Slice Int64} {out : Int64} (h : 0 ≤ s.data[0]!.toInt + out.toInt) (h' : s.data[0]!.toInt + out.toInt ≤ 1099511627776) :
    (s.data[(Int64.toInt 0).toNat]! + out).toInt = s.data[0]!.toInt + out.toInt := (Int64.toInt_add _ _).trans (bm (x := s.data[0]!.toInt + out.toInt) (by omega) (by omega))
/-- What the end that the loops get says. -/
theorem ent_lim {x n e ce : Int64} (h : ce + 64 + 64 * n ≤ e ∧ x = 4611686018427387904 ∨ ¬ce + 64 + 64 * n ≤ e ∧ x = e) (n0 : 0 ≤ n.toInt) (n1 : n.toInt ≤ 65535) (c0 : 0 ≤ ce.toInt) (c1 : ce.toInt ≤ 1099511627776) :
    x.toInt = 4611686018427387904 ∧ ce.toInt + 64 + 64 * n.toInt ≤ e.toInt ∨ x.toInt = e.toInt := by
  rcases h with ⟨h, rfl⟩ | ⟨-, rfl⟩
  · rw [Int64.le_iff_toInt_le, Int64.toInt_add, Int64.toInt_add, Int64.toInt_mul] at h
    simp only [show (64 : Int64).toInt = 64 from rfl] at h
    rw [bm (x := 64 * _) (by omega) (by omega), bm (x := _ + 64) (by omega) (by omega), bm (by omega) (by omega)] at h
    exact .inl ⟨by decide, h⟩
  · exact .inr rfl
set_option linter.defProp false in
def movedEnt.ats {st st0 : Option (Slice Int64)} {k n : Int64} (_ : movedEnt st st0 (some c) k n) := ents_at (d := c) n
set_option linter.defProp false in
def at_ats {k : Int64} {v : Slice Int64} (_ : «at» (some c) k v) := ents_at (d := c) k
set_option maxHeartbeats 4000000 in
theorem simdChunk.runEnt.correct : simdChunk.runEnt.spec := by
  intro c dst cont lits book out nEnt st
  vcgen +jp [simdChunk.runEnt]
  all_goals clear_jp
  all_goals go_split_ands
  all_goals (try ((with_reducible rename (_ = true ∧ ((_ ∧ ∃ (_ : Int64) (_ : Slice Int64), _) ∨ _) ∨ _) => L); revert L; intro L; replace L : Stash _ := ⟨L⟩))
  all_goals (try ((with_reducible rename ((_ ∧ ∃ (_ : Int64) (_ : Slice Int64) (_ : Slice UInt8) (_ : Option (Slice Int64)), _) ∨ _) => DX); revert DX; intro DX; replace DX : Stash _ := ⟨DX⟩))
  all_goals (try ((with_reducible rename ((_ ∧ ∃ (_ : Int64) (_ : Slice Int64) (_ : Slice UInt8) (_ : Option (Slice Int64)), _) ∨ _) => DY); revert DY; intro DY; replace DY : Stash _ := ⟨DY⟩))
  all_goals (try ((with_reducible rename ((_ ∧ ∃ (_ : Slice Int64), _) ∨ _ ∧ _ = false) => GX); replace GX := Goes.of GX))
  all_goals (try ((with_reducible rename ((_ ∧ ∃ (_ : Slice Int64), _) ∨ _ ∧ _ = false) => GY); replace GY := Goes.of GY))
  all_goals try with_reducible assumption
  all_goals (try (repeat ((with_reducible rename (some _ = some _) => E); cases E)))
  all_goals (try (repeat ((with_reducible rename (_ = some _) => E); subst E)))
  all_goals (try exact Option.some_ne_none _)
  all_goals (with_reducible rename simdChunk => c)
  all_goals (try simp only [Go2Lean.natCast_eq_cast, Option.getD_some, show (Int64.toInt 0).toNat = 0 from rfl, show (Int64.toInt 1).toNat = 1 from rfl, show (Int64.toInt 3).toNat = 3 from rfl, show Int.toNat 0 = 0 from rfl, show Int.toNat 1 = 1 from rfl, show Int.toNat 3 = 3 from rfl,
    show Int64.toInt 0 = 0 from rfl, show Int64.toInt 3 = 3 from rfl, show Int64.toInt 4611686018427387904 = 4611686018427387904 from rfl] at *)
  all_goals try omega
  all_goals (have N : n.toInt = c.tok.data.size := len_toInt; have A0 := all_le c; have A1 := ents_tok c; have An := ents_at (d := c) n)
  all_goals (try ((with_reducible rename lastOk (some _) => S0); have S4 := lastOk.size S0))
  all_goals (try have CE : chunkEnd.toInt = _ := ent_ce (by omega) (by omega))
  all_goals (try have EN : «end».toInt = _ := ent_end (by omega))
  all_goals (try ((with_reducible rename (_ = true ∧ _ = 32 ∨ _) => F); have FL := ent_flat F; clear F))
  all_goals (try (rename nEnt = _ => E; have NE : nEnt.toInt = 0 := by rw [E]; rfl))
  all_goals (try ((with_reducible rename (_ + 64 + 64 * _ ≤ _ ∧ _ = 4611686018427387904 ∨ _) => E); have LM := ent_lim E (by omega) (by omega) (by omega) (by omega); clear E))
  -- the head
  all_goals (try ((with_reducible rename Stash ((_ < _ ∧ ∃ (_ : Int64) (_ : Slice Int64) (_ : Slice UInt8) (_ : Option (Slice Int64)), _) ∨ _) => D); have M1 := ent_head N S0 (by omega) D; clear D; obtain ⟨M1, H1⟩ := M1))
  -- the loops
  all_goals (try ((with_reducible rename Stash (_ = true ∧ ((_ ∧ ∃ (_ : Int64) (_ : Slice Int64), _) ∨ _) ∨ _) => L); have L1 := ent_loops M1 N (by assumption) L; clear L; obtain ⟨⟨e1, e2, e3, e4⟩, M2⟩ := L1; subst e1 e2 e3 e4))
  -- the operations that are left
  all_goals (try ((with_reducible rename Stash ((_ = true ∧ ∃ (_ : Int64) (_ : Slice Int64) (_ : Slice UInt8) (_ : Option (Slice Int64)), _) ∨ _) => T); have T := ent_tail M2 N (by omega) (by assumption) T; obtain ⟨T1, T2, T3⟩ := T))
  -- where the next part starts
  all_goals (try (first | (have E := (ent_go M2 N (by assumption)).1 (by assumption); obtain ⟨K, Z, O, V, R, P⟩ := E) | (have E := (ent_go M1 N (by assumption)).1 (by assumption); obtain ⟨K, Z, O, V, R, P⟩ := E; have D1 := H1 Z)))
  all_goals (try (have V1 := V.facts; have V2 := V.ats))
  all_goals (try (have k0 := M1.k0; have k1 := M1.k1; have sz := M1.size))
  all_goals (try (have k2 := M2.k0; have k3 := M2.k1; have s2 := M2.size))
  all_goals (repeat ((with_reducible rename kept _ _ => KE); replace KE : _ = _ := KE; subst KE))
  all_goals (repeat ((with_reducible rename same _ _ => KE); replace KE : _ = _ := KE; subst KE))
  all_goals (repeat ((with_reducible rename keptBook _ _ => KE); replace KE : _ = _ := KE; subst KE))
  all_goals (repeat ((with_reducible rename «at» _ _ _ => P); have := at_ats P; revert P))
  all_goals intros
  all_goals (try simp only [Go2Lean.natCast_eq_cast, Option.getD_some, within, Int64.lt_iff_toInt_lt, Int64.le_iff_toInt_le, true_and] at *)
  all_goals try with_reducible assumption
  all_goals try exact rfl
  all_goals try exact at_zero
  all_goals try omega
  all_goals try exact M2.has.some
  all_goals try exact M1.has.some
  all_goals try exact lastOk.some (by with_reducible assumption)
  all_goals try exact four.some T2
  all_goals (try (have F1 := FL.2 (by with_reducible assumption); omega))
  all_goals (try (have := M2.has.size; omega))
  all_goals (try (have := M1.has.size; omega))
  all_goals try exact plain.of (by with_reducible assumption) (by omega)
  all_goals try exact (T3 (by with_reducible assumption)).1
  all_goals try exact (T3 (by with_reducible assumption)).2.1
  all_goals try exact (T3 (by with_reducible assumption)).2.2
go_spec simdChunk.runEnt.correct
end minlz
