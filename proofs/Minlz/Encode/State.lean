import Minlz.Encode.Lit
import Minlz.Encode.Rep
import Minlz.Encode.MatchLen
import Minlz.Embed
import Minlz.LinkBits
import Minlz.Spare
/-! What holds between the steps of an encoder: the source is as it was, `dst` has a good block so far, and the table points
backwards. Then the instructions that need more than omega, and the calls of the routines. -/
namespace Minlz.Encode
open Minlz.Asm
set_option maxHeartbeats 1000000

/-- How long the block is: what is in `src` before it is the content of a dictionary. -/
def blen (W : World) (src : Bytes) : Nat := src.length - W.s0
/-- Where everything is. `lim` is how much of `dst` an encoder may fill before it gives up, `N` is how many entries of `w` bytes the
table has, and no position reaches `top`. -/
structure Env (W : World) (src : Bytes) (w N : Nat) : Prop where
  len : W.shi = W.slo + src.length
  dst : W.lo + blen W src ≤ W.hi + 3
  tab : W.thi = W.tlo + w * N
  big : 16 < blen W src
  small : src.length ≤ 8519680
  ds : W.hi ≤ W.slo ∨ W.shi ≤ W.lo
  dt : W.hi ≤ W.tlo ∨ W.thi ≤ W.lo
  st : W.shi ≤ W.tlo ∨ W.thi ≤ W.slo
  top : W.hi < 281474976710656 ∧ W.shi < 281474976710656 ∧ W.thi < 281474976710656
  s0 : blen W src + W.s0 = src.length
  r0 : 0 < W.r0 ∧ W.r0 ≤ max W.s0 1
  /-- What is known of a dictionary does not depend on what is written. -/
  given : ∀ m m', (∀ a, ¬ (W.lo ≤ a ∧ a < W.hi) → ¬ (W.tlo ≤ a ∧ a < W.thi) → m' a = m a) → W.given m → W.given m'

/-- The bytes of the source by position. -/
def at' (src : Bytes) (i : Nat) : Byte := src.getD i 0
/-- Memory: the source, the block so far, `b`, a table whose entries are all below `B`, and what is known of a dictionary. -/
structure Mem (W : World) (src : Bytes) (w N : Nat) (m : Nat → Byte) (B : Nat) (b : Bytes) : Prop where
  src : ∀ i, i < src.length → m (W.slo + i) = at' src i
  has : Has m W.lo b
  tab : ∀ i, i < N → le m (W.tlo + w * i) w < B
  given : W.given m

variable {W : World} {src b : Bytes} {w N B e last : Nat} {m m' : Nat → Byte}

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
  have ⟨e1, e2, e3, e4, e5, e6, e7, e8, e9, e10, _, _⟩ := E
  have a1 : w * i + w ≤ w * N := by rw [← Nat.mul_succ]; exact Nat.mul_le_mul_left _ hi
  refine ⟨fun j hj => ?_, h.has.skip (by omega), fun j hj => ?_, E.given m _ (fun a h1 h2 => ?_) h.given⟩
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
  · simp only [Asm.put]; rw [ite_eq_right (by omega)]
/-- An operation was written behind the block so far. -/
theorem Mem.wrote (E : Env W src w N) (h : Mem W src w N m B b) {D : Nat} {cs : Bytes} (hw : 0 < w) (hD : D = W.lo + b.length) (k : Wrote W m m' D cs) :
    Mem W src w N m' B (b ++ cs) := by
  subst hD
  have ⟨e1, e2, e3, e4, e5, e6, e7, e8, e9, e10, _, _⟩ := E
  refine ⟨fun j hj => (k.same _ (by omega)).trans (h.src j hj), (h.has.of fun i h1 h2 => k.same i (by omega)).app k.new, fun j hj => ?_, E.given m _ (fun a h1 _ => k.same a (by omega)) h.given⟩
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
  ∃ b, Good W.bks W.s0 W.r0 src b e last ∧ D = W.lo + b.length ∧ Mem W src w N m B b
variable {D : Nat}
theorem Blk.lo (h : Blk W src w N m B D e last) : W.lo ≤ D := by obtain ⟨b, _, rfl, _⟩ := h; omega
theorem Blk.pos (h : Blk W src w N m B D e last) : 0 < last := h.choose_spec.1.pos
theorem Blk.s0 (h : Blk W src w N m B D e last) : W.s0 ≤ e := h.choose_spec.1.behind
theorem Blk.up (h : Blk W src w N m B D e last) {B' : Nat} (k : B ≤ B') : Blk W src w N m B' D e last := by
  obtain ⟨b, g, d, m⟩ := h; exact ⟨b, g, d, m.up k⟩

/-- One byte more, before the first. -/
theorem Rpt.back {x off n x' : Nat} (h : Rpt src x off n) (hx : x' + 1 = x) (b : at' src x' = at' src (x' - off)) (ho : off ≤ x') : Rpt src x' off (n + 1) := by
  intro i hi
  by_cases c : i = 0
  · subst c; exact b
  · have := h (i - 1) (by omega)
    rwa [show x + (i - 1) = x' + i by omega] at this
theorem Rpt.to {x x' off off' n n' : Nat} (h : Rpt src x off n) (hx : x' = x) (ho : off' = off) (hn : n' ≤ n) : Rpt src x' off' n' := by
  subst hx ho; exact fun i hi => h i (by omega)
/-- The first bytes of a longer match. -/
theorem Rpt.first {x off n : Nat} (h : Rpt src x off n) (y : Nat) (hy : y ≤ n) : Rpt src x off y := fun i hi => h i (by omega)

/-! ### Operations with literals inside -/
theorem Has.lits {m : Nat → Byte} {a a' x e k : Nat} (ha : a' = a) (hx : x = e) (hk : k ≤ 4) (he : e + 4 ≤ src.length) :
    Has (put m a 4 (byteOf (Asm.le (at' src) x 4))) a' ((src.drop e).take k) := by
  subst ha hx
  intro j hj
  simp only [List.length_take, List.length_drop] at hj
  simp only [Asm.put]; rw [ite_eq_left (by omega), Nat.add_sub_cancel_left, byte_le _ _ (by omega)]
  simp only [at', List.getD_eq_getElem?_getD]
  rw [List.getElem?_take_of_lt (by omega), List.getElem?_drop]
theorem Blk.fu (E : Env W src w N) (hw : 0 < w) (H : Blk W src w N m B D e last) {k n o D' : Nat} (k1 : 1 ≤ k) (k2 : k ≤ 4) (h1 : 4 ≤ n) (h2 : n ≤ 11)
    (h3 : e + k + n ≤ src.length) (o0 : 64 ≤ o) (o1 : o ≤ e + k) (o2 : o < 65600) (q : Rpt src (e + k) o n)
    (h : Wrote W m m' D (fuB k o n ++ (src.drop e).take k)) (hD : D' = D + 3 + k) : Blk W src w N m' B D' (e + k + n) o := by
  obtain ⟨b, g, d, m⟩ := H
  refine ⟨_, g.fu k1 k2 h1 h2 h3 o0 o1 o2 q, ?_, m.wrote E hw d h⟩
  simp only [fuB, List.length_append, List.length_cons, bytesOf_length, List.length_take, List.length_drop]; omega
theorem Blk.c3 (E : Env W src w N) (hw : 0 < w) (H : Blk W src w N m B D e last) {k n o D' : Nat} (k2 : k ≤ 3) (h1 : 4 ≤ n) 
    (h3 : e + k + n ≤ src.length) (o0 : 65536 ≤ o) (o1 : o ≤ e + k) (o2 : o < 2162688) (q : Rpt src (e + k) o n)
    (h : Wrote W m m' D (c3B k o n ++ (src.drop e).take k)) (hD : D' = D + (c3B k o n).length + k) : Blk W src w N m' B D' (e + k + n) o := by
  obtain ⟨b, g, d, m⟩ := H
  have := E.small
  refine ⟨_, g.c3 k2 h1 (by omega) h3 o0 o1 o2 q, ?_, m.wrote E hw d h⟩
  simp only [List.length_append, List.length_take, List.length_drop]; omega

/-! ### Lengths of operations -/
theorem litB_length {n h : Nat} (b : 4 ≤ h ∨ (n < 65566 ∧ 3 ≤ h)) : (litB n).length ≤ h := by
  simp only [litB, lenX, width, List.length_cons]; (repeat' split) <;> simp [bytesOf_length] <;> omega
theorem lenX_length {a b c n : Nat} : (lenX a b c n).length ≤ 3 := by
  simp only [lenX, width]; (repeat' split) <;> simp [bytesOf_length]
theorem repB_length {n : Nat} : (repB n).length ≤ 4 := by have := lenX_length (a := 29) (b := 1) (c := 30) (n := n); simp only [repB, List.length_cons]; omega
theorem copyB_length {off n : Nat} : (copyB off n).length ≤ 7 := by
  have := lenX_length (a := 61) (b := 4) (c := 64) (n := n); have := repB_length (n := n - 18)
  unfold copyB; (repeat' split) <;> simp only [c1B, c2B, c3B, List.length_cons, List.length_append, bytesOf_length] <;> (repeat' split) <;>
    (try simp only [List.length_cons, List.length_nil]) <;> omega

/-- For encoders whose blocks have no phrase book. -/
class NoBook (W : World) : Prop where
  bks : ∀ K, K ∈ W.bks → K = none
/-- The same buffers, for blocks that may be decoded with each of `x`. -/
theorem Env.bks (E : Env W src w N) (x : List (Option Block.Book)) : Env { W with bks := x } src w N :=
  ⟨E.len, E.dst, E.tab, E.big, E.small, E.ds, E.dt, E.st, E.top, E.s0, E.r0, E.given⟩

/-! ### Copies of the routines -/
/-! No routine writes a slot. -/
theorem Lit.spares (v : Lit.Sh) (a : Arch) : ∀ l, (Lit.code v a l).all (Ln.spares R.slot) = true := by cases v <;> cases a <;> spares
theorem LitEnd.spares (v : LitEnd.Sh) (a : Arch) : ∀ l, (LitEnd.code v a l).all (Ln.spares R.slot) = true := by cases v <;> cases a <;> spares
theorem MatchLen.spares (a : Arch) : ∀ l, (MatchLen.code a l).all (Ln.spares R.slot) = true := by cases a <;> spares
theorem Rep.spares (a : Arch) : ∀ l, (Rep.code a l).all (Ln.spares R.slot) = true := by cases a <;> spares
theorem Copy.spares (v : Copy.Sh) (a : Arch) : ∀ l, (Copy.code v a l).all (Ln.spares R.slot) = true := by cases v <;> cases a <;> spares

theorem _root_.Minlz.Asm.Same.ren {ρ : R → R} {keep : List R} {s t : St} (h : Same keep (s.ren ρ) (t.ren ρ)) : Same (keep.map ρ) s t := by
  induction keep with
  | nil => trivial
  | cons r rs ih => exact ⟨by simpa only [get_ren] using h.1, ih h.2⟩

section
variable {L : Type} {code : L → List (Ln L)} {ρ : Ren} {Q : St → Prop} {a : Arch}
theorem Lit.call {v : Lit.Sh} {f : Lit.Lab → L} (C : Emb (Lit.code v a) code f ρ .exit) (E : Env W src w N) (hw : 0 < w) {n : Nat} (h x : Nat) (hx : v.pad ≤ x) (s : St) (hD : s.get (ρ.to .cx) = D)
    (H : Blk W src w N s.m B D e last) (hS : s.get (ρ.to (base a)) = W.slo + e) (hn : s.get (ρ.to .si) = n) (h1 : 1 ≤ n)
    (big : (v.big = true ∧ h = 4) ∨ (n < 65566 ∧ h = 3)) (hi : D + h + max n x ≤ W.hi) (hr : e + n ≤ src.length) (hr' : e + x ≤ src.length)
    (k : ∀ u : St, Same ((keep a).map ρ.to) s u → Blk W src w N u.m B (u.get (ρ.to .cx)) (e + n) last → u.get (ρ.to .cx) ≤ D + n + h → Slots ρ.to s u → Run code W Q (code (f .exit)) u) :
    Run code W Q (code (f .start)) s := by
  have ⟨e1, e2, e3, e4, e5, e6, e7, e8, e9, e10, _, _⟩ := E
  have lo := H.lo
  have c1 : ∀ s : St, (s.ren ρ.to).cx = s.get (ρ.to .cx) := fun _ => rfl
  have hl := litB_length (n := n) (h := h) (by omega)
  refine C.calls (Lit.spares v a) .start (fun h => nomatch h) s (P := fun v => Same (keep a) (s.ren ρ.to) v ∧ v.cx = D + (litB n).length + n ∧
    Wrote W s.m v.m D (litB n ++ stretch s.m (W.slo + e) n))
    (Lit.run v a (S := W.slo + e) (h := h) hx _ ((get_ren _ _ _).trans hS) (by first | exact hn | exact (get_ren _ _ _).trans hn)
      (by rw [c1, hD]; exact ⟨lo, hi, ⟨hl, by omega⟩, by omega, h1, by omega, by omega, by omega, by omega⟩) (big.imp And.left And.left)
      fun t h1 h2 h3 => ⟨h1, by rw [h2, c1, hD], by rw [c1, hD] at h3; exact h3⟩) fun u ⟨p1, h2, h3⟩ sl => ?_
  rw [c1] at h2
  refine k u p1.ren ?_ (by omega) sl
  obtain ⟨b, g, d, m⟩ := H
  rw [m.stretch rfl hr] at h3
  exact ⟨_, g.lit h1 (by omega) hr, by simp only [List.length_append, List.length_take, List.length_drop]; omega, m.wrote E hw d h3⟩
theorem LitEnd.call {v : LitEnd.Sh} {f : LitEnd.Lab → L} (C : Emb (LitEnd.code v a) code f ρ .exit) (E : Env W src w N) (hw : 0 < w) {n : Nat} (h : Nat) (s : St) (hD : s.get (ρ.to .cx) = D)
    (H : Blk W src w N s.m B D e last) (hS : s.get (ρ.to (base a)) = W.slo + e) (hn : s.get (ρ.to (num v)) = n) (h1 : 1 ≤ n)
    (big : (v.big = true ∧ h = 4) ∨ (n < 65566 ∧ h = 3)) (hi : D + h + n ≤ W.hi) (hr : e + n ≤ src.length) 
    (k : ∀ u : St, Same (keep.map ρ.to) s u → Blk W src w N u.m B (u.get (ρ.to .cx)) (e + n) last → u.get (ρ.to .cx) ≤ D + n + h → Slots ρ.to s u → Run code W Q (code (f .exit)) u) :
    Run code W Q (code (f .start)) s := by
  have ⟨e1, e2, e3, e4, e5, e6, e7, e8, e9, e10, _, _⟩ := E
  have lo := H.lo
  have c1 : ∀ s : St, (s.ren ρ.to).cx = s.get (ρ.to .cx) := fun _ => rfl
  have hl := litB_length (n := n) (h := h) (by omega)
  refine C.calls (LitEnd.spares v a) .start (fun h => nomatch h) s (P := fun v => Same keep (s.ren ρ.to) v ∧ v.cx = D + (litB n).length + n ∧
    Wrote W s.m v.m D (litB n ++ stretch s.m (W.slo + e) n))
    (LitEnd.run v a (S := W.slo + e) (h := h) _ ((get_ren _ _ _).trans hS) (by first | exact hn | exact (get_ren _ _ _).trans hn)
      (by rw [c1, hD]; exact ⟨lo, hi, ⟨hl, by omega⟩, by omega, h1, by omega, by omega, by omega, by omega⟩) (big.imp And.left And.left)
      fun t h1 h2 h3 => ⟨h1, by rw [h2, c1, hD], by rw [c1, hD] at h3; exact h3⟩) fun u ⟨p1, h2, h3⟩ sl => ?_
  rw [c1] at h2
  refine k u p1.ren ?_ (by omega) sl
  obtain ⟨b, g, d, m⟩ := H
  rw [m.stretch rfl hr] at h3
  exact ⟨_, g.lit h1 (by omega) hr, by simp only [List.length_append, List.length_take, List.length_drop]; omega, m.wrote E hw d h3⟩
theorem MatchLen.call {f : MatchLen.Lab → L} (C : Emb (MatchLen.code a) code f ρ .exit) (E : Env W src w N) (x y off n : Nat) (s : St)
    (H : Blk W src w N s.m B D e last) (h9 : s.get (ρ.to .r9) = W.slo + x) (hsi : s.get (ρ.to .si) = W.slo + y) (h8 : s.get (ρ.to .r8) = n)
    (hx : x + n ≤ src.length) (hy : y + off = x)
    (k : ∀ u : St, Same (keep.map ρ.to) s u → u.m = s.m → Rpt src x off (u.get (ρ.to .r11)) → u.get (ρ.to .r11) ≤ n →
      (∀ j, j ≤ n → Rpt src x off j → j ≤ u.get (ρ.to .r11)) → Slots ρ.to s u → Run code W Q (code (f .exit)) u) :
    Run code W Q (code (f .start)) s := by
  have ⟨e1, e2, e3, e4, e5, e6, e7, e8, e9, e10, _, _⟩ := E
  refine C.calls (MatchLen.spares a) .start (fun h => nomatch h) s (P := fun v => Same keep (s.ren ρ.to) v ∧ v.m = s.m ∧
    At W s.m (W.slo + x) (W.slo + y) n v.r11 ∧ Cap 1 (n - v.r11) s.m (W.slo + x + v.r11) (W.slo + y + v.r11))
    (MatchLen.run a _ h9 hsi h8 ⟨fun a w _ _ => .inr (.inl (by omega)), fun a w _ _ => .inr (.inl (by omega)), by omega, by omega, by omega, fun i hi => by omega⟩
      fun t h1 h2 h3 h4 => ⟨h1, h2, h3, h4⟩) fun u ⟨h1, h2, h3, h4⟩ sl => ?_
  obtain ⟨b, g, d, m⟩ := H
  refine k u h1.ren h2 (m.at_eq h3 hx hy) h3.le (fun j hj q => ?_) sl
  have l : (u.ren ρ.to).r11 = u.get (ρ.to .r11) := rfl
  rw [← l]
  refine Nat.le_of_not_lt fun c => ?_
  rcases h4 with h4 | ⟨i, h4, h5⟩
  · omega
  · obtain rfl : i = 0 := by omega
    refine h5 ?_
    rw [Nat.add_zero, Nat.add_zero, Nat.add_assoc, Nat.add_assoc, m.src _ (by omega), m.src _ (by omega), q _ c]
    congr 1; omega
theorem Rep.call {f : Rep.Lab → L} (C : Emb (Rep.code a) code f ρ .exit) (E : Env W src w N) (hw : 0 < w) {n : Nat} (s : St) (hD : s.get (ρ.to .cx) = D)
    (H : Blk W src w N s.m B D e last) (nb : (∀ K, K ∈ W.bks → K = none) ∨ n < 26 ∨ 30 ≤ n) (hn : s.get (ρ.to .si) = n) (h1 : 1 ≤ n) (hi : D + 5 ≤ W.hi) (hr : e + n ≤ src.length)
    (o : last ≤ e) (q : Rpt src e last n)
    (k : ∀ u : St, Same (keep.map ρ.to) s u → Blk W src w N u.m B (u.get (ρ.to .cx)) (e + n) last → u.get (ρ.to .cx) ≤ D + 4 → Slots ρ.to s u → Run code W Q (code (f .exit)) u) :
    Run code W Q (code (f .start)) s := by
  have ⟨e1, e2, e3, e4, e5, e6, e7, e8, e9, e10, _, _⟩ := E
  have lo := H.lo
  have c1 : ∀ s : St, (s.ren ρ.to).cx = s.get (ρ.to .cx) := fun _ => rfl
  have hl := repB_length (n := n)
  refine C.calls (Rep.spares a) .start (fun h => nomatch h) s (P := fun v => Same keep (s.ren ρ.to) v ∧ v.cx = D + (repB n).length ∧
    Wrote W s.m v.m D (repB n))
    (Rep.run a _ (by exact hn) h1 (by omega) (by rw [c1, hD]; exact lo) (by rw [c1, hD]; exact hi) (by omega)
      fun t h1 h2 h3 => ⟨h1, by rw [h2, c1, hD], by rw [c1, hD] at h3; exact h3⟩) fun u ⟨p1, h2, h3⟩ sl => ?_
  rw [c1] at h2
  refine k u p1.ren ?_ (by omega) sl
  obtain ⟨b, g, d, m⟩ := H
  exact ⟨_, g.rep nb h1 (by omega) hr o q, by simp only [List.length_append]; omega, m.wrote E hw d h3⟩
theorem Copy.call {v : Copy.Sh} {f : Copy.Lab → L} (C : Emb (Copy.code v a) code f ρ .exit) (E : Env W src w N) (hw : 0 < w) {n : Nat} (o : Nat) (s : St)
    (hD : s.get (ρ.to .cx) = D) (H : Blk W src w N s.m B D e last) (hn : s.get (ρ.to .r11) = n) (ho : s.get (ρ.to .si) = o) (h1 : 4 ≤ n) (hi : D + 8 ≤ W.hi)
    (hr : e + n ≤ src.length) (o0 : 0 < o) (o1 : o ≤ e) (o2 : o < 2162688) (far : v.far = true ∨ o < 65600) (q : Rpt src e o n)
    (k : ∀ u : St, Same (keep.map ρ.to) s u → Blk W src w N u.m B (u.get (ρ.to .cx)) (e + n) o → u.get (ρ.to .cx) ≤ D + 7 → Slots ρ.to s u → Run code W Q (code (f .exit)) u) :
    Run code W Q (code (f .start)) s := by
  have ⟨e1, e2, e3, e4, e5, e6, e7, e8, e9, e10, _, _⟩ := E
  have lo := H.lo
  have c1 : ∀ s : St, (s.ren ρ.to).cx = s.get (ρ.to .cx) := fun _ => rfl
  have hl := copyB_length (off := o) (n := n)
  refine C.calls (Copy.spares v a) .start (fun h => nomatch h) s (P := fun v => Same keep (s.ren ρ.to) v ∧ v.cx = D + (copyB o n).length ∧
    Wrote W s.m v.m D (copyB o n))
    (Copy.run v a _ (by exact hn) (by exact ho) h1 (by omega) o0 o2 far (by rw [c1, hD]; exact lo) (by rw [c1, hD]; exact hi) (by omega)
      fun t h1 h2 h3 => ⟨h1, by rw [h2, c1, hD], by rw [c1, hD] at h3; exact h3⟩) fun u ⟨p1, h2, h3⟩ sl => ?_
  rw [c1] at h2
  refine k u p1.ren ?_ (by omega) sl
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
/-- An entry of a table of a dictionary: it may be read, and it is a position in the content, or 0. -/
@[reducible] def Entry (W : World) (a : Nat) : Prop := W.ro a 4 ∧ ∀ m, W.given m → le m a 4 < max W.s0 1
/-- What the loop knows of a table of a dictionary, which argument `t` points to and argument `n` has the length of: there is none, or it has `K` entries of 4 bytes, and a hash
of 64 bits that is shifted by `g` is one of them. -/
def Look (W : World) (t n g : Nat) : Prop :=
  W.args n = 0 ∨ ∃ K, (∀ h, h < W64 → h / 2 ^ (g % 64) < K) ∧ W.args t + 4 * K < 281474976710656 ∧ ∀ i, i < K → Entry W (W.args t + 4 * i)
/-- A table of a dictionary, which has `2^k` entries. -/
def Lookup (W : World) (t n : Nat) : Prop :=
  ∃ k, 1 ≤ k ∧ k ≤ 32 ∧ W.args n = 2 ^ k ∧ W.args t + 4 * 2 ^ k < 281474976710656 ∧ ∀ i, i < 2 ^ k → Entry W (W.args t + 4 * i)
theorem Lookup.log {t n : Nat} (h : Lookup W t n) : 1 ≤ W.args n ∧ Nat.log2 (W.args n) ≤ 32 ∧ W.args n ≤ 4294967296 := by
  obtain ⟨k, k1, k2, e, _⟩ := h
  rw [e, Nat.log2_two_pow]
  exact ⟨Nat.pow_pos (by decide), k2, Nat.pow_le_pow_right (n := 2) (by decide) k2⟩
theorem Lookup.look {t n g : Nat} (h : Lookup W t n) (hg : g = 64 - Nat.log2 (W.args n)) : Look W t n g := by
  obtain ⟨k, k1, k2, e, hT, hR⟩ := h
  rw [e, Nat.log2_two_pow] at hg
  refine .inr ⟨2 ^ k, fun x hx => ?_, hT, hR⟩
  refine Nat.div_lt_of_lt_mul (Nat.lt_of_lt_of_eq hx ?_)
  rw [← Nat.pow_add, show g % 64 + k = 64 by omega]
/-- How arm64 counts the bits of such a length. -/
theorem clz_log2 {v : Nat} (h : 1 ≤ v) (h' : v ≤ 4294967296) : clz v ^^^ 63 = Nat.log2 v := by
  have b := (Nat.log2_lt (n := v) (k := 64) (by omega)).mpr (by omega)
  have c := bsr_clz (x := BitVec.ofNat 64 v) (fun e => by have := congrArg BitVec.toNat e; simp at this; omega)
  rw [clz_link, BitVec.toNat_ofNat, Nat.mod_eq_of_lt (by omega)] at c
  rw [c]
  exact (by decide : ∀ l, l < 64 → (63 - l) ^^^ 63 = l) _ b
theorem Look.of {t n g g' : Nat} (h : Look W t n g) (e : g' = g) : Look W t n g' := e ▸ h
/-- The shift for such a table. -/
theorem _root_.Minlz.Asm.Run.dhash {Lab} {code : Lab → List (Ln Lab)} {Q c} {s : St} {d n m : R} {K g : Nat} (hk : ∀ h, h < W64 → h / 2 ^ (g % 64) < K) (hg : s.get m = g)
    (h : s.get n < W64) (k : ∀ v, v < K → Run code W Q c ((s.set d v).fl none none)) : Run code W Q (.i (.shrv d n m) :: c) s :=
  .i trivial (by dsimp only [next]; rw [hg]; exact k _ (hk _ h))
/-- A load from it. What is there is below `M`, which is behind the content. -/
theorem _root_.Minlz.Asm.Run.dld {Lab} {code : Lab → List (Ln Lab)} {Q c} {s : St} {d q r : R} {K M t : Nat} (H : Blk W src w N s.m B D e last)
    (ht : W.args t + 4 * K < 281474976710656) (hr : ∀ i, i < K → Entry W (W.args t + 4 * i)) (hM : max W.s0 1 ≤ M) (hq : s.get q = W.args t) (hx : s.get r < K)
    (g : ∀ v, v < M → Run code W Q c (s.set d v)) : Run code W Q (.i (.ld 4 d ⟨q, some r, 0, 0, .x4⟩) :: c) s := by
  obtain ⟨b, _, _, h⟩ := H
  have e : s.ea ⟨q, some r, 0, 0, .x4⟩ = W.args t + 4 * s.get r := by simp only [St.ea, St.idx, Sc.mul, hq]; omega
  exact .i (.inr (.inr (by rw [e]; exact (hr _ hx).1))) (g _ (by rw [e]; exact Nat.lt_of_lt_of_le ((hr _ hx).2 _ h.given) hM))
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
theorem _root_.Minlz.Asm.Run.sldlo {Lab} {code : Lab → List (Ln Lab)} {Q c} {s : St} {k : Nat} {d : R} {a : Adr} (E : Env W src w N) (H : Blk W src w N s.m B D e last)
    (ha : W.slo ≤ s.ea a) (hx : s.ea a + k ≤ W.slo + src.length)
    (g : Run code W Q c (s.set d (lower k (s.get d) (le (at' src) (s.ea a - W.slo) k)))) : Run code W Q (.i (.ldlo k d a) :: c) s := by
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

/-- The same for entries of 4 bytes. -/
theorem _root_.Minlz.Asm.Run.tld4 {Lab} {code : Lab → List (Ln Lab)} {Q c} {s : St} {d q r : R} (E : Env W src 4 N) (H : Blk W src 4 N s.m B D e last)
    (hq : s.get q = W.tlo) (hx : s.get r < N) (g : ∀ v, v < B → Run code W Q c (s.set d v)) : Run code W Q (.i (.ld 4 d ⟨q, some r, 0, 0, .x4⟩) :: c) s := by
  have := E.tab; have := E.top
  exact .tld (s.get r) E H hx (by simp only [St.ea, St.idx, Sc.mul, hq]; omega) (by decide) g
theorem _root_.Minlz.Asm.Run.tst4 {Lab} {code : Lab → List (Ln Lab)} {Q c} {s : St} {n q r : R} (E : Env W src 4 N) (H : Blk W src 4 N s.m B D e last)
    (hq : s.get q = W.tlo) (hx : s.get r < N) (hb : D ≤ W.hi)
    (g : ∀ m, Blk W src 4 N m (max B (s.get n + 1)) D e last → Run code W Q c { s with m := m }) : Run code W Q (.i (.st 4 ⟨q, some r, 0, 0, .x4⟩ n) :: c) s := by
  have := E.tab; have := E.top
  exact .tst (s.get r) _ E H hx (by simp only [St.ea, St.idx, Sc.mul, hq]; omega) (by decide) hb (by omega) (by omega) g
/-- An older candidate `x` is moved up to `K` before the position `p`, which is in `l`. If that is before the start, `l` is negative. -/
theorem _root_.Minlz.Asm.Run.clamp {Lab} {code : Lab → List (Ln Lab)} {Q c} {s : St} {x l : R} (K p : Nat) (hK : K < 1073741824) (hx : s.get x < 1073741824) (hp : p < 1073741824)
    (hl : Back K p (s.get l))
    (g : ∀ v z c' l', (v = s.get x ∧ p < v + K) ∨ (v + K = p ∧ s.get x + K ≤ p) → Run code W Q c ((s.fl z c' l').set x v)) :
    Run code W Q (.i (.cmp .d x (.r l)) :: .i (.csel .le .d x l x) :: c) s := by
  unfold Back at hl
  have e : ∀ (z c' l') (r : R), (s.fl z c' l').get r = s.get r := fun _ _ _ r => by cases r <;> rfl
  refine .i trivial (.i (by exact Option.some_ne_none _) ?_)
  refine g _ _ _ _ ?_
  simp only [holds, Option.bind_some, Option.map_some, e, Option.some.injEq, Bool.or_eq_true, decide_eq_true_eq, Sz.opd, St.src]
  split <;> omega

theorem le_mod4 {m : Nat → Byte} {a : Nat} : le m a 4 % W32 = le m a 4 := Nat.mod_eq_of_lt (le_lt m a 4)
theorem le_mod8 {m : Nat → Byte} {a : Nat} : le m a 8 % W64 = le m a 8 := Nat.mod_eq_of_lt (le_lt m a 8)
macro "ds" : tactic => `(tactic| (run_next
                                  try simp only [Nat.reducePow, le_mod4, le_mod8]
                                  nw))
macro "od" : tactic => `(tactic| ((try dsimp only [St.set, St.get, St.src, St.fl, St.idx, Sc.mul, St.ea]); nw; first | omega | (simp only [Fin.isValue, Fin.reduceEq, ↓reduceIte] <;> omega)))
set_option hygiene false in
/-- One instruction of an encoder. `E` is its `Env`, `H` the `Blk` of the memory, and `hN` the size of the table. -/
macro "xe1" : tactic => `(tactic|
  first
  | (refine Run.mul_any ?_; intro v hv; ds)
  | (refine Run.hash hN ?_ ?_; od; intro v hv; ds)
  | (refine Run.skip ?_; intro v hv; ds; try dsimp only [St.get] at hv)
  | (refine Run.tld2 E H ?_ ?_ ?_; od; od; intro v hv; ds)
  | (refine Run.tst2 E H ?_ ?_ ?_ ?_; od; od; od; intro m H; ds; try dsimp only [St.get] at H)
  | (refine Run.tld4 E H ?_ ?_ ?_; od; od; intro v hv; ds)
  | (refine Run.tst4 E H ?_ ?_ ?_ ?_; od; od; od; intro m H; ds; try dsimp only [St.get] at H)
  | (refine Run.scmp E H ?_ ?_ ?_; od; od; ds)
  | (refine Run.sld E H ?_ ?_ ?_; od; od; ds)
  | (refine Run.sldlo E H ?_ ?_ ?_; od; od; ds)
  | x1)
macro "xe" : tactic => `(tactic| repeat xe1)
set_option hygiene false in
/-- One instruction of an encoder that limits offsets. -/
macro "xb1" : tactic => `(tactic|
  first
  | (refine Run.lea_back (K := 2162685) ?_ ?_; (dsimp only [St.get]; omega); intro l hl; dsimp only [St.get, Back] at hl; dsimp only [St.set, St.get])
  | (refine Run.sub_back (K := 2162685) ?_ ?_; (dsimp only [St.get]; omega); intro l hl; dsimp only [St.get, Back] at hl; dsimp only [St.set, St.get, St.fl])
  | (refine Run.lea_back (K := 2162687) ?_ ?_; (dsimp only [St.get]; omega); intro l hl; dsimp only [St.get, Back] at hl; dsimp only [St.set, St.get])
  | (refine Run.sub_back (K := 2162687) ?_ ?_; (dsimp only [St.get]; omega); intro l hl; dsimp only [St.get, Back] at hl; dsimp only [St.set, St.get, St.fl])
  | xe1)
macro "xb" : tactic => `(tactic| repeat xb1)

theorem le_split {m : Nat → Byte} {x k n : Nat} (h : k ≤ n) : le m x n % 256 ^ k = le m x k := (le_num fun j hj => (byte_le m x (by omega)).symm).symm
/-- A compare that found the same bytes. -/
theorem Rpt.of {x y X off k : Nat} (h : le (at' src) x k = le (at' src) y k) (hx : x = X) (hy : y + off = X) : Rpt src X off k := by
  subst hx; exact Rpt.of_le h hy
theorem Rpt.of4 {x y X off : Nat} (h : le (at' src) x 8 / 256 % W32 = le (at' src) y 4 % W32) (hx : x + 1 = X) (hy : y + off = X) : Rpt src X off 4 := by
  refine Rpt.of ?_ hx hy
  rw [le_mod4] at h
  rw [← h, ← le_split (k := 4) (n := 7) (by decide)]
  have := (at' src x).isLt
  rw [show le (at' src) x 8 = (at' src x).toNat + 256 * le (at' src) (x + 1) 7 from le_succ ..]; omega
/-- The bytes after the first of what was loaded. -/
theorem le_div8 {m : Nat → Byte} {x : Nat} : le m x 8 / 256 = le m (x + 1) 7 := by
  have := (m x).isLt
  rw [show le m x 8 = (m x).toNat + 256 * le m (x + 1) 7 from le_succ ..]; omega
theorem le_div7 {m : Nat → Byte} {x : Nat} : le m x 7 / 256 = le m (x + 1) 6 := by
  have := (m x).isLt
  rw [show le m x 7 = (m x).toNat + 256 * le m (x + 1) 6 from le_succ ..]; omega
theorem le_div16 {m : Nat → Byte} {x : Nat} : le m x 8 / 65536 = le m (x + 1 + 1) 6 := by
  rw [← le_div7, ← le_div8]; omega
/-- A compare of the low 4 of `n` bytes at `x`. -/
theorem Rpt.lo {x y X off n : Nat} (h : le (at' src) x n % W32 = le (at' src) y 4 % W32) (hn : 4 ≤ n) (hx : x = X) (hy : y + off = X) : Rpt src X off 4 := by
  refine Rpt.of ?_ hx hy
  rw [le_mod4, show W32 = 256 ^ 4 from rfl, le_split hn] at h; exact h
/-- A compare of two bytes, as amd64 and arm64 do it. -/
theorem byte_eq {x y d d' : Nat} (h : lower 1 d (le (at' src) x 1) % 256 = lower 1 d' (le (at' src) y 1) % 256) : at' src x = at' src y := by
  rw [lower1, lower1, le_mod1, le_mod1] at h
  simp only [le, Nat.mul_zero, Nat.add_zero] at h
  exact BitVec.eq_of_toNat_eq h
theorem Blk.le (h : Blk W src w N m B D e last) : e ≤ src.length := h.choose_spec.1.le

/-- What an encoder gives back: 0, or the length of a block that it wrote to `dst`, of what follows the content in `src`. -/
def Fin (W : World) (src : Bytes) (u : St) : Prop := u.rt = 0 ∨ ∃ b, (∀ K, K ∈ W.bks → Enc K (src.take W.s0) W.r0 (src.drop W.s0) b) ∧ W.lo + b.length ≤ W.hi ∧ u.rt = b.length ∧ Has u.m W.lo b
/-- The same for one without a phrase book. -/
def Plain (W : World) (src : Bytes) (u : St) : Prop :=
  u.rt = 0 ∨ ∃ b, Block.DictEncodes (src.take W.s0) W.r0 (src.drop W.s0) b ∧ W.lo + b.length ≤ W.hi ∧ u.rt = b.length ∧ Has u.m W.lo b
instance : NoBook { W with bks := [none] } := ⟨fun _ h => List.mem_singleton.mp h⟩
theorem Fin.plain {Lab : Type} {code : Lab → List (Ln Lab)} {c : List (Ln Lab)} {s : St} (h : Run code { W with bks := [none] } (Fin { W with bks := [none] } src) c s) :
    Run code W (Plain W src) c s :=
  h.ghost.mono fun _ h => h.imp id fun ⟨b, e, h⟩ => ⟨b, (e none (List.mem_singleton.mpr rfl)).plain, h⟩
theorem Blk.fin {u : St} (E : Env W src w N) (h : Blk W src w N u.m B D src.length last) (hl : D ≤ W.lo + blen W src) (hi : D ≤ W.hi) (hr : u.rt = D - W.lo) : Fin W src u := by
  obtain ⟨b, g, d, m⟩ := h
  have := E.s0
  exact .inr ⟨b, fun _ => g.done (by omega) (by omega), by omega, by omega, m.has⟩
end Minlz.Encode
