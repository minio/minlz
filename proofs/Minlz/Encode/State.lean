import Minlz.Encode.Lit
import Minlz.Encode.Rep
import Minlz.Encode.MatchLen
import Minlz.Embed
/-! What holds between the steps of an encoder: the source is as it was, `dst` has a good block so far, and the table points
backwards. Then the instructions that need more than omega, and the calls of the routines. -/
namespace Minlz.Encode
open Minlz.Asm
open Minlz.Block (Encodes)
open Minlz.Decode (Bytes)
set_option maxHeartbeats 1000000

/-- Where everything is. `lim` is how much of `dst` an encoder may fill before it gives up, `N` is how many entries of `w` bytes the
table has, and no position reaches `top`. -/
structure Env (W : World) (src : Bytes) (w N : Nat) : Prop where
  len : W.shi = W.slo + src.length
  dst : W.lo + src.length ≤ W.hi + 3
  tab : W.thi = W.tlo + w * N
  big : 16 < src.length
  small : src.length ≤ 8388608
  ds : W.hi ≤ W.slo ∨ W.shi ≤ W.lo
  dt : W.hi ≤ W.tlo ∨ W.thi ≤ W.lo
  st : W.shi ≤ W.tlo ∨ W.thi ≤ W.slo
  top : W.hi < 281474976710656 ∧ W.shi < 281474976710656 ∧ W.thi < 281474976710656

/-- The bytes of the source by position. -/
def at' (src : Bytes) (i : Nat) : Byte := src.getD i 0
/-- Memory: the source, the block so far, `b`, and a table whose entries are all below `B`. -/
structure Mem (W : World) (src : Bytes) (w N : Nat) (m : Nat → Byte) (B : Nat) (b : Bytes) : Prop where
  src : ∀ i, i < src.length → m (W.slo + i) = at' src i
  has : Has m W.lo b
  tab : ∀ i, i < N → le m (W.tlo + w * i) w < B

variable {W : World} {src b : Bytes} {w N B e last : Nat} {m m' : Nat → Byte}

theorem le_congr {m m' : Nat → Byte} {x y w : Nat} (h : ∀ j, j < w → m (x + j) = m' (y + j)) : le m x w = le m' y w := by
  induction w generalizing x y with
  | zero => rfl
  | succ w ih =>
    simp only [le]
    rw [show m x = m' y from h 0 (by omega), ih fun j hj => by
      have := h (j + 1) (by omega); rwa [show x + (j + 1) = x + 1 + j by omega, show y + (j + 1) = y + 1 + j by omega] at this]
theorem le_num {m : Nat → Byte} {x w v : Nat} (h : ∀ j, j < w → m (x + j) = byteOf v j) : le m x w = v % 256 ^ w := by
  induction w generalizing x v with
  | zero => simp [le, Nat.mod_one]
  | succ w ih =>
    simp only [le]
    rw [show m x = byteOf v 0 from h 0 (by omega), ih (v := v / 256) fun j hj => by
      have := h (j + 1) (by omega); rw [show x + (j + 1) = x + 1 + j by omega] at this
      rw [this]; simp only [byteOf, Nat.pow_succ, Nat.div_div_eq_div_mul, Nat.mul_comm]]
    rw [byteOf_zero, Nat.pow_succ, Nat.mul_comm (256 ^ w), Nat.mod_mul]
theorem Mem.le (h : Mem W src w N m B b) {x k : Nat} (hx : x + k ≤ src.length) : le m (W.slo + x) k = le (at' src) x k :=
  le_congr fun j hj => by rw [Nat.add_assoc]; exact h.src _ (by omega)
theorem Mem.up (h : Mem W src w N m B b) {B' : Nat} (k : B ≤ B') : Mem W src w N m B' b := { h with tab := fun i hi => Nat.lt_of_lt_of_le (h.tab i hi) k }
/-- A store into the table. -/
theorem Mem.put (E : Env W src w N) (h : Mem W src w N m B b) {i v : Nat} (hi : i < N) (hw : 0 < w) (hb : W.lo + b.length ≤ W.hi) {B' : Nat} (hv : v < B') (hB : B ≤ B') :
    Mem W src w N (put m (W.tlo + w * i) w (byteOf v)) B' b := by
  have ⟨e1, e2, e3, e4, e5, e6, e7, e8, e9⟩ := E
  have a1 : w * i + w ≤ w * N := by rw [← Nat.mul_succ]; exact Nat.mul_le_mul_left _ hi
  refine ⟨fun j hj => ?_, h.has.skip (by omega), fun j hj => ?_⟩
  · simp only [Asm.put]; rw [ite_eq_right (by omega)]; exact h.src j hj
  · by_cases c : j = i
    · subst c
      rw [le_num (v := v) fun k hk => by simp only [Asm.put]; rw [ite_eq_left (by omega)]; congr 1; omega]
      exact Nat.lt_of_le_of_lt (Nat.mod_le _ _) hv
    · have : w * j + w ≤ w * i ∨ w * i + w ≤ w * j := by
        rcases Nat.lt_or_gt_of_ne c with c | c
        · left; rw [← Nat.mul_succ]; exact Nat.mul_le_mul_left _ c
        · right; rw [← Nat.mul_succ]; exact Nat.mul_le_mul_left _ c
      rw [le_congr (m' := m) (y := W.tlo + w * j) fun k hk => by simp only [Asm.put]; rw [ite_eq_right (by omega)]]
      exact Nat.lt_of_lt_of_le (h.tab j hj) hB
/-- An operation was written behind the block so far. -/
theorem Mem.wrote (E : Env W src w N) (h : Mem W src w N m B b) {D : Nat} {cs : Bytes} (hw : 0 < w) (hD : D = W.lo + b.length) (k : Wrote W m m' D cs) :
    Mem W src w N m' B (b ++ cs) := by
  subst hD
  have ⟨e1, e2, e3, e4, e5, e6, e7, e8, e9⟩ := E
  refine ⟨fun j hj => (k.same _ (by omega)).trans (h.src j hj), (h.has.of fun i h1 h2 => k.same i (by omega)).app k.new, fun j hj => ?_⟩
  have : w * j + w ≤ w * N := by rw [← Nat.mul_succ]; exact Nat.mul_le_mul_left _ hj
  rw [le_congr (m' := m) (y := W.tlo + w * j) fun i hi => k.same _ (by omega)]
  exact h.tab j hj

/-! ### Matches -/
/-- `n` bytes at position `x` are what is `off` before. -/
def Rpt (src : Bytes) (x off n : Nat) : Prop := ∀ i, i < n → at' src (x + i) = at' src (x + i - off)
theorem Rpt.of_le {x y off k : Nat} (h : le (at' src) x k = le (at' src) y k) (hy : y + off = x) : Rpt src x off k := by
  intro i hi
  have := le_bytes h i hi
  rw [this]; congr 1; omega
theorem Rpt.app {x off n k : Nat} (h : Rpt src x off n) (h' : Rpt src (x + n) off k) : Rpt src x off (n + k) := by
  intro i hi
  by_cases c : i < n
  · exact h i c
  · have := h' (i - n) (by omega)
    rwa [show x + n + (i - n) = x + i by omega] at this
theorem Mem.at_eq {k : Nat} (h : Mem W src w N m B b) {x y n off : Nat} (a : MatchLen.At W m (W.slo + x) (W.slo + y) n k) (hx : x + n ≤ src.length)
    (hy : y + off = x) : Rpt src x off k := by
  intro i hi
  have := a.eq i hi; have := a.le
  rw [Nat.add_assoc, Nat.add_assoc, h.src _ (by omega), h.src _ (by omega)] at *
  rw [‹at' src (x + i) = _›]; congr 1; omega
theorem Mem.stretch (h : Mem W src w N m B b) {S x n : Nat} (hS : S = W.slo + x) (hx : x + n ≤ src.length) : stretch m S n = (src.drop x).take n := by
  subst hS
  apply List.ext_getElem (by simp [Encode.stretch]; omega)
  intro i h1 h2
  rw [stretch_length] at h1
  have a := stretch_getD (m := m) (S := W.slo + x) h1
  rw [Nat.add_assoc, h.src _ (by omega)] at a
  simpa [List.getD_eq_getElem?_getD, at', h1, List.getElem?_eq_getElem, show x + i < src.length by omega, Encode.stretch] using a

/-- The block so far ends at `D`, holds the first `e` bytes of the source, and would repeat `last`. -/
def Blk (W : World) (src : Bytes) (w N : Nat) (m : Nat → Byte) (B D e last : Nat) : Prop :=
  ∃ b, Good src b e last ∧ D = W.lo + b.length ∧ Mem W src w N m B b
variable {D : Nat}
theorem Blk.lo (h : Blk W src w N m B D e last) : W.lo ≤ D := by obtain ⟨b, _, rfl, _⟩ := h; omega
theorem Blk.pos (h : Blk W src w N m B D e last) : 0 < last := h.choose_spec.1.pos
theorem Blk.up (h : Blk W src w N m B D e last) {B' : Nat} (k : B ≤ B') : Blk W src w N m B' D e last := by
  obtain ⟨b, g, d, m⟩ := h; exact ⟨b, g, d, m.up k⟩

/-! ### Lengths of operations -/
theorem litB_length {n : Nat} (h : n < 65566) : (litB n).length ≤ 3 := by
  simp only [litB, lenX, width, List.length_cons]; (repeat' split) <;> simp [bytesOf_length] <;> omega
theorem lenX_length {a b c n : Nat} : (lenX a b c n).length ≤ 3 := by
  simp only [lenX, width]; (repeat' split) <;> simp [bytesOf_length]
theorem repB_length {n : Nat} : (repB n).length ≤ 4 := by have := lenX_length (a := 29) (b := 1) (c := 30) (n := n); simp only [repB, List.length_cons]; omega
theorem copyB_length {off n : Nat} : (copyB off n).length ≤ 7 := by
  have := lenX_length (a := 61) (b := 4) (c := 64) (n := n); have := repB_length (n := n - 18)
  unfold copyB; (repeat' split) <;> simp only [c1B, c2B, List.length_cons, List.length_append, bytesOf_length] <;> (repeat' split) <;>
    (try simp only [List.length_cons, List.length_nil]) <;> omega

/-! ### Copies of the routines -/
/-- `f` is where a copy of the routine `sub` is in `code`, with the registers `ρ.to`. It ends at `x`. -/
structure Emb {S L : Type} (sub : S → List (Ln S)) (code : L → List (Ln L)) (f : S → L) (ρ : Ren) (x : S) : Prop where
  hx : sub x = [.ret]
  hc : ∀ l, l = x ∨ code (f l) = (sub l).map (.ren ρ.to f)
  hr : ∀ l, l = x ∨ (sub l).all Ln.goes = true
macro "emb" : tactic => `(tactic| exact ⟨rfl, by intro l; cases l <;> first | exact .inl rfl | exact .inr rfl,
  by intro l; cases l <;> first | exact .inl rfl | exact .inr rfl⟩)
theorem Emb.call {S L : Type} {sub : S → List (Ln S)} {code : L → List (Ln L)} {f : S → L} {ρ : Ren} {x : S} (C : Emb sub code f ρ x) {P Q : St → Prop} (l : S)
    (hl : l ≠ x) (s : St) (h : Run sub W P (sub l) (s.ren ρ.to)) (k : ∀ u : St, P (u.ren ρ.to) → Run code W Q (code (f x)) u) : Run code W Q (code (f l)) s :=
  .call ρ x C.hx C.hc C.hr l hl s h k
theorem _root_.Minlz.Asm.Same.ren {ρ : R → R} {keep : List R} {s t : St} (h : Same keep (s.ren ρ) (t.ren ρ)) : Same (keep.map ρ) s t := by
  induction keep with
  | nil => trivial
  | cons r rs ih => exact ⟨by simpa only [get_ren] using h.1, ih h.2⟩

section
variable {L : Type} {code : L → List (Ln L)} {ρ : Ren} {Q : St → Prop} {a : Arch}
theorem Lit.call {f : Lit.Lab → L} (C : Emb (Lit.code a) code f ρ .exit) (E : Env W src w N) (hw : 0 < w) {n : Nat} (s : St) (cx : ρ.to .cx = .cx)
    (H : Blk W src w N s.m B s.cx e last) (hS : s.get (ρ.to (base a)) = W.slo + e) (hn : s.get (ρ.to .si) = n) (h1 : 1 ≤ n) (h2 : n < 65566)
    (hi : s.cx + n + 19 ≤ W.hi) (hr : e + n ≤ src.length) (hr' : e + 16 ≤ src.length)
    (k : ∀ u : St, Same ((keep a).map ρ.to) s u → Blk W src w N u.m B u.cx (e + n) last → u.cx ≤ s.cx + n + 3 → Run code W Q (code (f .exit)) u) :
    Run code W Q (code (f .start)) s := by
  have ⟨e1, e2, e3, e4, e5, e6, e7, e8, e9⟩ := E
  have lo := H.lo
  have c1 : ∀ s : St, (s.ren ρ.to).cx = s.cx := fun s => by show s.get (ρ.to .cx) = _; rw [cx]
  have hl := litB_length h2
  refine C.call .start (fun h => nomatch h) s (P := fun v => Same (keep a) (s.ren ρ.to) v ∧ v.cx = s.cx + (litB n).length + n ∧
    Wrote W s.m v.m s.cx (litB n ++ stretch s.m (W.slo + e) n))
    (Lit.run a (S := W.slo + e) _ ((get_ren _ _ _).trans hS) (by exact hn) (by rw [c1]; exact ⟨lo, hi, by omega, h1, h2, by omega, by omega, by omega⟩)
      fun t h1 h2 h3 => ⟨h1, by rw [h2, c1], by rw [c1] at h3; exact h3⟩) fun u ⟨p1, h2, h3⟩ => ?_
  rw [c1] at h2
  refine k u p1.ren ?_ (by omega)
  obtain ⟨b, g, d, m⟩ := H
  rw [m.stretch rfl hr] at h3
  exact ⟨_, g.lit h1 (by omega) hr, by simp only [List.length_append, List.length_take, List.length_drop]; omega, m.wrote E hw d h3⟩
theorem LitEnd.call {f : LitEnd.Lab → L} (C : Emb (LitEnd.code a) code f ρ .exit) (E : Env W src w N) (hw : 0 < w) {n : Nat} (s : St) (cx : ρ.to .cx = .cx)
    (H : Blk W src w N s.m B s.cx e last) (hS : s.get (ρ.to (base a)) = W.slo + e) (hn : s.get (ρ.to .ax) = n) (h1 : 1 ≤ n) (h2 : n < 65566)
    (hi : s.cx + n + 19 ≤ W.hi) (hr : e + n ≤ src.length)
    (k : ∀ u : St, Same (keep.map ρ.to) s u → Blk W src w N u.m B u.cx (e + n) last → u.cx ≤ s.cx + n + 3 → Run code W Q (code (f .exit)) u) :
    Run code W Q (code (f .start)) s := by
  have ⟨e1, e2, e3, e4, e5, e6, e7, e8, e9⟩ := E
  have lo := H.lo
  have c1 : ∀ s : St, (s.ren ρ.to).cx = s.cx := fun s => by show s.get (ρ.to .cx) = _; rw [cx]
  have hl := litB_length h2
  refine C.call .start (fun h => nomatch h) s (P := fun v => Same keep (s.ren ρ.to) v ∧ v.cx = s.cx + (litB n).length + n ∧
    Wrote W s.m v.m s.cx (litB n ++ stretch s.m (W.slo + e) n))
    (LitEnd.run a (S := W.slo + e) _ ((get_ren _ _ _).trans hS) (by exact hn) (by rw [c1]; exact ⟨lo, hi, by omega, h1, h2, by omega, by omega, by omega⟩)
      fun t h1 h2 h3 => ⟨h1, by rw [h2, c1], by rw [c1] at h3; exact h3⟩) fun u ⟨p1, h2, h3⟩ => ?_
  rw [c1] at h2
  refine k u p1.ren ?_ (by omega)
  obtain ⟨b, g, d, m⟩ := H
  rw [m.stretch rfl hr] at h3
  exact ⟨_, g.lit h1 (by omega) hr, by simp only [List.length_append, List.length_take, List.length_drop]; omega, m.wrote E hw d h3⟩
theorem MatchLen.call {f : MatchLen.Lab → L} (C : Emb (MatchLen.code a) code f ρ .exit) (E : Env W src w N) (x y off n : Nat) (s : St)
    (H : Blk W src w N s.m B D e last) (h9 : s.get (ρ.to .r9) = W.slo + x) (hsi : s.get (ρ.to .si) = W.slo + y) (h8 : s.get (ρ.to .r8) = n)
    (hx : x + n ≤ src.length) (hy : y + off = x)
    (k : ∀ u : St, Same (keep.map ρ.to) s u → u.m = s.m → Rpt src x off (u.get (ρ.to .r11)) → u.get (ρ.to .r11) ≤ n → Run code W Q (code (f .exit)) u) :
    Run code W Q (code (f .start)) s := by
  have ⟨e1, e2, e3, e4, e5, e6, e7, e8, e9⟩ := E
  refine C.call .start (fun h => nomatch h) s (P := fun v => Same keep (s.ren ρ.to) v ∧ v.m = s.m ∧
    At W s.m (W.slo + x) (W.slo + y) n v.r11)
    (MatchLen.run a _ h9 hsi h8 ⟨by omega, by omega, by omega, by omega, by omega, fun i hi => by omega⟩
      fun t h1 h2 h3 => ⟨h1, h2, h3⟩) fun u ⟨h1, h2, h3⟩ => ?_
  obtain ⟨b, g, d, m⟩ := H
  exact k u h1.ren h2 (m.at_eq h3 hx hy) h3.le
theorem Rep.call {f : Rep.Lab → L} (C : Emb (Rep.code a) code f ρ .exit) (E : Env W src w N) (hw : 0 < w) {n : Nat} (s : St) (cx : ρ.to .cx = .cx)
    (H : Blk W src w N s.m B s.cx e last) (hn : s.get (ρ.to .si) = n) (h1 : 1 ≤ n) (hi : s.cx + 5 ≤ W.hi) (hr : e + n ≤ src.length)
    (o : last ≤ e) (q : Rpt src e last n)
    (k : ∀ u : St, Same (keep.map ρ.to) s u → Blk W src w N u.m B u.cx (e + n) last → u.cx ≤ s.cx + 4 → Run code W Q (code (f .exit)) u) :
    Run code W Q (code (f .start)) s := by
  have ⟨e1, e2, e3, e4, e5, e6, e7, e8, e9⟩ := E
  have lo := H.lo
  have c1 : ∀ s : St, (s.ren ρ.to).cx = s.cx := fun s => by show s.get (ρ.to .cx) = _; rw [cx]
  have hl := repB_length (n := n)
  refine C.call .start (fun h => nomatch h) s (P := fun v => Same keep (s.ren ρ.to) v ∧ v.cx = s.cx + (repB n).length ∧
    Wrote W s.m v.m s.cx (repB n))
    (Rep.run a _ (by exact hn) h1 (by omega) (by rw [c1]; exact lo) (by rw [c1]; exact hi) (by omega)
      fun t h1 h2 h3 => ⟨h1, by rw [h2, c1], by rw [c1] at h3; exact h3⟩) fun u ⟨p1, h2, h3⟩ => ?_
  rw [c1] at h2
  refine k u p1.ren ?_ (by omega)
  obtain ⟨b, g, d, m⟩ := H
  exact ⟨_, g.rep h1 (by omega) hr o q, by simp only [List.length_append]; omega, m.wrote E hw d h3⟩
theorem Copy12.call {f : Copy12.Lab → L} (C : Emb (Copy12.code a) code f ρ .exit) (E : Env W src w N) (hw : 0 < w) {n : Nat} (o : Nat) (s : St) (cx : ρ.to .cx = .cx)
    (H : Blk W src w N s.m B s.cx e last) (hn : s.get (ρ.to .r11) = n) (ho : s.get (ρ.to (off a)) = o) (h1 : 4 ≤ n) (hi : s.cx + 7 ≤ W.hi)
    (hr : e + n ≤ src.length) (o0 : 0 < o) (o1 : o ≤ e) (o2 : o < 65600) (q : Rpt src e o n)
    (k : ∀ u : St, Same (keep.map ρ.to) s u → Blk W src w N u.m B u.cx (e + n) o → u.cx ≤ s.cx + 7 → Run code W Q (code (f .exit)) u) :
    Run code W Q (code (f .start)) s := by
  have ⟨e1, e2, e3, e4, e5, e6, e7, e8, e9⟩ := E
  have lo := H.lo
  have c1 : ∀ s : St, (s.ren ρ.to).cx = s.cx := fun s => by show s.get (ρ.to .cx) = _; rw [cx]
  have hl := copyB_length (off := o) (n := n)
  refine C.call .start (fun h => nomatch h) s (P := fun v => Same keep (s.ren ρ.to) v ∧ v.cx = s.cx + (copyB o n).length ∧
    Wrote W s.m v.m s.cx (copyB o n))
    (Copy12.run a _ (by exact hn) (by rw [get_ren]; exact ho) h1 (by omega) o0 o2 (by rw [c1]; exact lo) (by rw [c1]; exact hi) (by omega)
      fun t h1 h2 h3 => ⟨h1, by rw [h2, c1], by rw [c1] at h3; exact h3⟩) fun u ⟨p1, h2, h3⟩ => ?_
  rw [c1] at h2
  refine k u p1.ren ?_ (by omega)
  obtain ⟨b, g, d, m⟩ := H
  exact ⟨_, g.copy h1 (by omega) hr o0 o1 o2 q, by simp only [List.length_append]; omega, m.wrote E hw d h3⟩
end

/-! ### Instructions -/
/-- A hash: a number of 64 bits, less all but its highest bits. -/
theorem _root_.Minlz.Asm.Run.hash {Lab} {code : Lab → List (Ln Lab)} {Q c} {s : St} {d n : R} {k : Nat} (hk : W64 ≤ N * 2 ^ k) (h : s.get n < W64)
    (g : ∀ v, v < N → Run code W Q c ((s.set d v).fl none none)) : Run code W Q (.i (.shr .q d n k) :: c) s :=
  .i trivial (g _ (Nat.div_lt_of_lt_mul (by rw [Nat.mul_comm]; exact Nat.lt_of_lt_of_le h hk)))
/-- A product goes only into a hash, so its value does not matter. Lean would also try to compute with it. -/
theorem _root_.Minlz.Asm.Run.mul_any {Lab} {code : Lab → List (Ln Lab)} {Q c} {s : St} {d n m : R}
    (g : ∀ v, v < W64 → Run code W Q c ((s.set d v).fl none none)) : Run code W Q (.i (.mul d n m) :: c) s :=
  .i trivial (g _ (Nat.mod_lt _ (by decide)))
theorem _root_.Minlz.Asm.Run.skip {Lab} {code : Lab → List (Ln Lab)} {Q c} {s : St} {d n : R} {k : Nat}
    (g : ∀ v, v ≤ s.get n % W32 → Run code W Q c ((s.set d v).fl none none)) : Run code W Q (.i (.shr .d d n k) :: c) s :=
  .i trivial (g _ (Nat.div_le_self _ _))
/-- A load from the table, of entry `x`. -/
theorem _root_.Minlz.Asm.Run.tld {Lab} {code : Lab → List (Ln Lab)} {Q c} {s : St} {d : R} {a : Adr} (x : Nat) (E : Env W src w N) (H : Blk W src w N s.m B D e last)
    (hx : x < N) (ha : s.ea a = W.tlo + w * x) (hw : 0 < w) (g : ∀ v, v < B → Run code W Q c (s.set d v)) : Run code W Q (.i (.ld w d a) :: c) s := by
  have a1 : w * x + w ≤ w * N := by rw [← Nat.mul_succ]; exact Nat.mul_le_mul_left _ hx
  have := E.tab
  obtain ⟨b, _, _, h⟩ := H
  exact .i (.inl (.inr (by omega))) (g _ (by rw [ha]; exact h.tab x hx))
theorem _root_.Minlz.Asm.Run.tst {Lab} {code : Lab → List (Ln Lab)} {Q c} {s : St} {n : R} {a : Adr} (x B' : Nat) (E : Env W src w N) (H : Blk W src w N s.m B D e last)
    (hx : x < N) (ha : s.ea a = W.tlo + w * x) (hw : 0 < w) (hb : D ≤ W.hi) (hv : s.get n < B') (hB : B ≤ B')
    (g : ∀ m, Blk W src w N m B' D e last → Run code W Q c { s with m := m }) : Run code W Q (.i (.st w a n) :: c) s := by
  have a1 : w * x + w ≤ w * N := by rw [← Nat.mul_succ]; exact Nat.mul_le_mul_left _ hx
  have := E.tab
  obtain ⟨b, h1, h2, h⟩ := H
  exact .i (.inr (by omega)) (g _ ⟨b, h1, h2, by rw [ha]; exact h.put E hx hw (by omega) hv hB⟩)
/-- A load from the source, and a compare with it. -/
theorem _root_.Minlz.Asm.Run.sld {Lab} {code : Lab → List (Ln Lab)} {Q c} {s : St} {k : Nat} {d : R} {a : Adr} (E : Env W src w N) (H : Blk W src w N s.m B D e last)
    (ha : W.slo ≤ s.ea a) (hx : s.ea a + k ≤ W.slo + src.length)
    (g : Run code W Q c (s.set d (le (at' src) (s.ea a - W.slo) k))) : Run code W Q (.i (.ld k d a) :: c) s := by
  have := E.len
  obtain ⟨b, _, _, h⟩ := H
  have q := h.le (x := s.ea a - W.slo) (k := k) (by omega)
  rw [Nat.add_sub_cancel' ha] at q
  exact .i (.inr (by omega)) (by dsimp only [next]; rw [q]; exact g)
theorem _root_.Minlz.Asm.Run.scmp {Lab} {code : Lab → List (Ln Lab)} {Q c} {s : St} {k : Nat} {d : R} {a : Adr} (E : Env W src w N) (H : Blk W src w N s.m B D e last)
    (ha : W.slo ≤ s.ea a) (hx : s.ea a + k ≤ W.slo + src.length)
    (g : Run code W Q c (s.fl (some (decide (s.get d % 256 ^ k = le (at' src) (s.ea a - W.slo) k)))
      (some (decide (le (at' src) (s.ea a - W.slo) k < s.get d % 256 ^ k))))) : Run code W Q (.i (.cmpm k d a) :: c) s := by
  have := E.len
  obtain ⟨b, _, _, h⟩ := H
  have q := h.le (x := s.ea a - W.slo) (k := k) (by omega)
  rw [Nat.add_sub_cancel' ha] at q
  exact .i (.inr (by omega)) (by dsimp only [next]; rw [q]; exact g)
/-- `Run.tld` and `Run.tst` for entries of 2 bytes, with entry `x` in a register. -/
theorem _root_.Minlz.Asm.Run.tld2 {Lab} {code : Lab → List (Ln Lab)} {Q c} {s : St} {d q r : R} (E : Env W src 2 N) (H : Blk W src 2 N s.m B D e last)
    (hq : s.get q = W.tlo) (hx : s.get r < N) (g : ∀ v, v < B → Run code W Q c (s.set d v)) : Run code W Q (.i (.ld 2 d ⟨q, some r, 0, 0, .x2⟩) :: c) s := by
  have := E.tab; have := E.top
  exact .tld (s.get r) E H hx (by simp only [St.ea, St.idx, Sc.mul, hq]; omega) (by decide) g
theorem _root_.Minlz.Asm.Run.tst2 {Lab} {code : Lab → List (Ln Lab)} {Q c} {s : St} {n q r : R} (E : Env W src 2 N) (H : Blk W src 2 N s.m B D e last)
    (hq : s.get q = W.tlo) (hx : s.get r < N) (hb : D ≤ W.hi)
    (g : ∀ m, Blk W src 2 N m (max B (s.get n + 1)) D e last → Run code W Q c { s with m := m }) : Run code W Q (.i (.st 2 ⟨q, some r, 0, 0, .x2⟩ n) :: c) s := by
  have := E.tab; have := E.top
  exact .tst (s.get r) _ E H hx (by simp only [St.ea, St.idx, Sc.mul, hq]; omega) (by decide) hb (by omega) (by omega) g

theorem le_mod4 {m : Nat → Byte} {a : Nat} : le m a 4 % W32 = le m a 4 := Nat.mod_eq_of_lt (le_lt m a 4)
theorem le_mod8 {m : Nat → Byte} {a : Nat} : le m a 8 % W64 = le m a 8 := Nat.mod_eq_of_lt (le_lt m a 8)
macro "ds" : tactic => `(tactic| (dsimp only [next, St.set, St.get, St.setx, St.getx, St.src, St.fl, St.idx, Sc.mul, St.ea, Sz.opd, Sz.res, World.arg]
                                  try simp only [Nat.reducePow, le_mod4, le_mod8]
                                  nw))
macro "od" : tactic => `(tactic| ((try dsimp only [St.set, St.get, St.src, St.fl, St.idx, Sc.mul, St.ea]); nw; omega))
set_option hygiene false in
/-- One instruction of an encoder. `E` is its `Env`, `H` the `Blk` of the memory, and `hN` the size of the table. -/
macro "xe1" : tactic => `(tactic|
  first
  | (refine Run.mul_any ?_; intro v hv; ds)
  | (refine Run.hash hN (by od) ?_; intro v hv; ds)
  | (refine Run.skip ?_; intro v hv; ds; try dsimp only [St.get] at hv)
  | (refine Run.tld2 E H (by od) (by od) ?_; intro v hv; ds)
  | (refine Run.tst2 E H (by od) (by od) (by od) ?_; intro m H; ds; try dsimp only [St.get] at H)
  | (refine Run.scmp E H (by od) (by od) ?_; ds)
  | (refine Run.sld E H (by od) (by od) ?_; ds)
  | x1)
macro "xe" : tactic => `(tactic| repeat xe1)

theorem le_split {m : Nat → Byte} {x k n : Nat} (h : k ≤ n) : le m x n % 256 ^ k = le m x k := (le_num fun j hj => (byte_le m x (by omega)).symm).symm
/-- A compare that found the same bytes. -/
theorem Rpt.of {x y X off k : Nat} (h : le (at' src) x k = le (at' src) y k) (hx : x = X) (hy : y + off = X) : Rpt src X off k := by
  subst hx; exact Rpt.of_le h hy
theorem Rpt.of4 {x y X off : Nat} (h : le (at' src) x 8 / 256 % W32 = le (at' src) y 4 % W32) (hx : x + 1 = X) (hy : y + off = X) : Rpt src X off 4 := by
  refine Rpt.of ?_ hx hy
  rw [le_mod4] at h
  rw [← h, ← le_split (k := 4) (n := 7) (by decide)]
  have := (at' src x).isLt
  rw [show le (at' src) x 8 = (at' src x).toNat + 256 * le (at' src) (x + 1) 7 from rfl]; omega
theorem Blk.le (h : Blk W src w N m B D e last) : e ≤ src.length := h.choose_spec.1.le

/-- What an encoder gives back: 0, or the length of a block of `src` that it wrote to `dst`. -/
def Fin (W : World) (src : Bytes) (u : St) : Prop := u.rt = 0 ∨ ∃ b, Encodes src b ∧ W.lo + b.length ≤ W.hi ∧ u.rt = b.length ∧ Has u.m W.lo b
theorem Blk.fin {u : St} (h : Blk W src w N u.m B D src.length last) (hl : D ≤ W.lo + src.length) (hi : D ≤ W.hi) (hr : u.rt = D - W.lo) : Fin W src u := by
  obtain ⟨b, g, d, m⟩ := h
  exact .inr ⟨b, g.done (by omega), by omega, by omega, m.has⟩
end Minlz.Encode
