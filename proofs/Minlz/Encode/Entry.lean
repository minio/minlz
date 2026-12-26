import Minlz.Encode.State
import Minlz.Encode.Cost
/-! What the encoders with a phrase book have besides: the calls of the two routines that look for an entry, and the operation that is written for one. -/
namespace Minlz.Encode
open Minlz.Asm
set_option maxHeartbeats 1000000
variable {W : World} {src : Bytes} {w N B D e last : Nat} {K : Nat → List Byte}

/-- Entry `q` of the phrase book has `n` bytes, and is what the source has from byte `x` on. -/
structure Ent (src : Bytes) (K : Nat → List Byte) (x q n : Nat) : Prop where
  num : q < 65536
  len : (K q).length = n
  six : 6 ≤ n
  fit : x + n ≤ src.length
  eq : (src.drop x).take n = K q
theorem Found.ent {m : Nat → Byte} {b : Bytes} (E : Env W src w N) (M : Mem W src w N m B b) {x q n : Nat} (f : Found W m K x q n) : Ent src K x q n := by
  have := f.fit; have := E.len
  refine ⟨f.num, f.len, f.six, by omega, ?_⟩
  rw [← M.stretch (S := W.slo + x) rfl (by omega)]
  refine List.ext_getElem (by rw [stretch_length, f.len]) fun j h1 h2 => ?_
  rw [stretch_length] at h1
  have a := stretch_getD (m := m) (S := W.slo + x) h1
  rw [f.eq j h2, List.getD_eq_getElem?_getD, List.getElem?_eq_getElem (by rw [stretch_length]; exact h1), Option.getD_some] at a
  exact a

/-- The result's slot is no register. -/
theorem Same.rt {keep : List R} {s t : St} {n : Nat} : Same keep s { t with rt := n } ↔ Same keep s t := by
  induction keep with
  | nil => exact Iff.rfl
  | cons r rs ih => exact and_congr (by rw [show ({ t with rt := n } : St).get r = t.get r from get_m t t.m n r]) ih

section
variable {L : Type} {code : L → List (Ln L)} {ρ : Ren} {Q : St → Prop} {a : Arch}
theorem Phrase.call {v : Phrase.Sh} {d k : Nat} {f : Phrase.Lab → L} (C : Emb2 (Phrase.code d k v a) code f ρ Phrase.ends) (E : Env W src w N) (s : St)
    (H : Blk W src w N s.m B D e last) (hK : ∀ m, W.given m → Book W m K (W.args d) (W.args k)) {x : Nat} (hS : s.get (ρ.to .si) = W.slo) (hx : s.get (ρ.to .bx) = x)
    (h8 : x + 8 ≤ src.length) (hr : s.get (ρ.to (raw v a)) < 65536)
    (none : ∀ u : St, Same ((keep v a).map ρ.to) s u → u.m = s.m → Run code W Q (code (f .none)) u)
    (eq : ∀ u : St, Same ((keep v a).map ρ.to) s u → u.m = s.m → Ent src K x (u.get (ρ.to (num a))) (u.get (ρ.to .r10)) → Run code W Q (code (f .eq)) u) :
    Run code W Q (code (f .start)) s := by
  have ⟨_, _, _, M⟩ := H
  have l := E.len; have t := E.top
  subst hx
  refine C.call .start rfl s (P := fun v' => Same (keep v a) (s.ren ρ.to) v' ∧ v'.m = s.m ∧
      (v'.rt = 0 ∨ v'.rt = 1 ∧ Found W s.m K (s.get (ρ.to .bx)) (v'.get (num a)) (v'.get .r10)))
    (Phrase.run v a _ (hK _ M.given) hS (by omega) (by show W.slo + s.get (ρ.to .bx) + 8 ≤ _; omega) (by rw [get_ren]; exact hr)
      ⟨fun t h m => ⟨Same.rt.mpr h, m, .inl rfl⟩, fun t h m n g => ⟨Same.rt.mpr h, m, .inr ⟨rfl, ?_⟩⟩⟩) ?_
  · have e : ∀ r, ({ t with rt := 1 } : St).get r = t.get r := fun r => get_m t t.m 1 r
    rw [e, e, n]; exact g
  · intro l n hl u ⟨h, m, r⟩
    have e : ∀ r, ({ u.ren ρ.to with rt := n } : St).get r = u.get (ρ.to r) := fun r => (get_m (u.ren ρ.to) u.m n r).trans (get_ren _ _ _)
    cases l <;> cases hl
    · exact none u (Same.rt.mp h).ren m
    · obtain r | ⟨_, g⟩ := r
      · cases r
      rw [e, e] at g
      exact eq u (Same.rt.mp h).ren m (g.ent E M)
theorem Cost.call {v : Cost.Sh} {f : Cost.Lab → L} (C : Emb (Cost.code v a) code f ρ .exit) (s : St)
    (k : ∀ u : St, Same ((keep v a).map ρ.to) s u → u.m = s.m → u.get (ρ.to (also v a)) = s.get (ρ.to (Phrase.num a)) → Run code W Q (code (f .exit)) u) :
    Run code W Q (code (f .start)) s :=
  C.call .start (fun h => nomatch h) s (P := fun u => Same (keep v a) (s.ren ρ.to) u ∧ u.m = s.m ∧ u.get (also v a) = s.get (ρ.to (Phrase.num a)))
    (Cost.run v a _ fun t h m n => ⟨h, m, by rw [n, get_ren]⟩) fun u ⟨h, m, n⟩ => k u h.ren m (by rwa [get_ren] at n)
end

/-! ### A block that needs the phrase book, and one that does not yet -/
/-- What a block can be decoded with, before the first entry and behind it. -/
def books (K : Nat → List Byte) : Bool → List (Option Block.Book) | false => [none, some K] | true => [some K]
/-- The same buffers, for a block with an entry, or without one so far. -/
@[reducible] def _root_.Minlz.Asm.World.booked (W : World) (K : Nat → List Byte) (f : Bool) : World := { W with bks := books K f }
theorem Blk.with {x : List (Option Block.Book)} {m : Nat → Byte} (H : Blk W src w N m B D e last) (h : ∀ k, k ∈ x → k ∈ W.bks) : Blk { W with bks := x } src w N m B D e last := by
  obtain ⟨b, g, d, M⟩ := H
  exact ⟨b, g.sub h, d, M.src, M.has, M.tab, M.given⟩
/-- An entry behind `k` literals, in one operation. From here on the block needs the phrase book. -/
theorem Blk.en {m m' : Nat → Byte} (E : Env W src w N) (hw : 0 < w) (H : Blk W src w N m B D e last) (hb : some K ∈ W.bks) {k q n D' : Nat}
    (hk : k = 0 ∨ k ≤ 4 ∧ q < 16384) (h : Ent src K (e + k) q n) (o : Wrote W m m' D (enB k q ++ (src.drop e).take k)) (hD : D' = D + (enB k q).length + k) :
    Blk (W.booked K true) src w N m' B D' (e + k + n) last := by
  obtain ⟨b, g, d, M⟩ := H.with (x := [some K]) (by intro k hk; rw [List.mem_singleton.mp hk]; exact hb)
  have := h.fit; have := h.num
  refine ⟨_, g.en (k := k) (n := q) (by omega) (by rw [h.len]) h.fit (by rw [h.len]; exact h.eq), ?_, Mem.wrote (W := W.booked K true) (E.bks _) M hw d ⟨o.new, o.same⟩⟩
  dsimp only at d ⊢; simp only [List.length_append, List.length_take, List.length_drop]; omega

/-- What such an encoder returns: 0, or the length of the block, and 2^32 more if the block needs the phrase book. If it does not, it is also a block for a decoder without one. -/
def Out (W : World) (src : Bytes) (K : Nat → List Byte) (u : St) : Prop :=
  u.rt = 0 ∨ ∃ f b, (∀ k, k ∈ books K f → Enc k (src.take W.s0) W.r0 (src.drop W.s0) b) ∧ W.lo + b.length ≤ W.hi ∧ u.rt = b.length + 4294967296 * f.toNat ∧ Has u.m W.lo b
theorem Blk.out {u : St} {f : Bool} (E : Env W src w N) (hf : W.bks = books K f) (h : Blk W src w N u.m B D src.length last) (hl : D ≤ W.lo + blen W src) (hi : D ≤ W.hi)
    (hr : u.rt = D - W.lo + 4294967296 * f.toNat) : Out W src K u := by
  obtain ⟨b, g, d, m⟩ := h
  have := E.s0
  exact .inr ⟨f, b, fun k hk => g.done (by omega) (by omega) (hf ▸ hk), by omega, by omega, m.has⟩
/-- What the slots have: the shift for the table of the content, if there is one, and whether the block needs the phrase book. -/
def Slot (W : World) (c : Prop) (f : Bool) (g h : Nat) : Prop := (c → Look W 7 8 g) ∧ h = f.toNat
theorem Slot.of {c : Prop} {f : Bool} {g h g' h' : Nat} (s : Slot W c f g h) (e : g' = g ∧ h' = h) : Slot W c f g' h' := by rw [e.1, e.2]; exact s
theorem World.booked_eq {f : Bool} (h : W.bks = books K f) : W.booked K f = W := by cases W; cases h; rfl
/-- A length and the flag above it, as the end of the code puts them together. -/
theorem or_flag {n : Nat} {f : Bool} (h : n < 4294967296) : n ||| f.toNat * 4294967296 % 18446744073709551616 = n + 4294967296 * f.toNat := by
  cases f
  · simp
  · rw [Bool.toNat_true, Nat.or_comm, show 1 * 4294967296 % 18446744073709551616 = 2 ^ 32 * 1 from rfl, ← Nat.two_pow_add_eq_or_of_lt h]; omega

/-! ### What else such an encoder has -/
/-- A repeat of 26 to 29 bytes in two parts, as its own form would be an entry. -/
theorem Blk.two {m m' : Nat → Byte} (E : Env W src w N) (hw : 0 < w) (H : Blk W src w N m B D e last) {n D' e' : Nat} (h1 : 26 ≤ n ∧ n < 30) (hr : e + n ≤ src.length)
    (o : last ≤ e) (q : Rpt src e last n) (h : Wrote W m m' D (repB 22 ++ repB (n - 22))) (hD : D' = D + 2) (he : e' = e + n) : Blk W src w N m' B D' e' last := by
  obtain ⟨b, g, d, M⟩ := H
  have g1 := g.rep (n := 22) (.inr (.inl (by omega))) (by omega) (by omega) (by omega) o fun i hi => q i (by omega)
  have g2 := g1.rep (n := n - 22) (.inr (.inl (by omega))) (by omega) (by omega) (by omega) (by omega) fun i hi => by
    have := q (22 + i) (by omega)
    rw [← Nat.add_assoc] at this; exact this
  rw [List.append_assoc, show e + 22 + (n - 22) = e' by omega] at g2
  refine ⟨_, g2, ?_, M.wrote E hw d h⟩
  rw [repB_1 (by omega), repB_1 (by omega)]; simp only [List.length_append, bytesOf_length]; omega
/-- The table with what may be an entry for each hash, which argument `t` points to: 8 bytes for each of `N`, and any numbers. -/
structure Pt (W : World) (t N : Nat) : Prop where
  top : W.args t + 8 * N < 281474976710656
  ro : ∀ i, i < N → W.ro (W.args t + 8 * i) 8
theorem _root_.Minlz.Asm.Run.pld {Lab} {code : Lab → List (Ln Lab)} {Q c} {s : St} {d q r : R} {t : Nat} (P : Pt W t N) (hq : s.get q = W.args t) (hx : s.get r < N)
    (g : ∀ v, v < W64 → Run code W Q c (s.set d v)) : Run code W Q (.i (.ld 8 d ⟨q, some r, 0, 0, .x8⟩) :: c) s := by
  have := P.top
  have e : s.ea ⟨q, some r, 0, 0, .x8⟩ = W.args t + 8 * s.get r := by simp only [St.ea, St.idx, Sc.mul, hq]; omega
  exact .i (.inr (.inr (by rw [e]; exact P.ro _ hx))) (g _ (Nat.lt_of_lt_of_eq (le_lt _ _ 8) (by decide)))
end Minlz.Encode
