import Minlz.Simd.Encode.Step
import Minlz.Bits
/-! The routines that make a match longer, at its end and at its beginning. -/
namespace Minlz.SimdEnc
open Minlz.Asm
open Minlz.Simd (Match)
open Minlz.Encode (at')
set_option maxHeartbeats 1000000

/-- What `ctz` of a difference says: the bytes below are the same. -/
theorem sub_bytes {a b j : Nat} (ha : a < W64) (hb : b < W64) (h : j < ctz (((a : Int) - b) % W64).toNat / 8) : byteOf a j = byteOf b j := by
  generalize hd : (((a : Int) - b) % W64).toNat = d at h
  have dl : d < 2 ^ 64 := by simp only [Nat.reducePow]; omega
  by_cases z : d = 0
  · rw [show a = b by omega]
  have t : ctz d = tz 64 d := by rw [ctz, shut_eq]
  have t64 := tz_lt dl z
  have dv := Nat.dvd_of_mod_eq_zero (tz_dvd 64 d)
  rw [t] at h
  have k1 : 256 ^ j * 256 ∣ d := by
    refine Nat.dvd_trans ?_ dv
    rw [← Nat.pow_succ, show 256 = 2 ^ 8 from rfl, ← Nat.pow_mul]; exact Nat.pow_dvd_pow 2 (by omega)
  have k2 : 256 ^ j * 256 ∣ W64 := by
    rw [← Nat.pow_succ, show 256 = 2 ^ 8 from rfl, ← Nat.pow_mul, show W64 = 2 ^ 64 from rfl]; exact Nat.pow_dvd_pow 2 (by omega)
  have e : a % (256 ^ j * 256) = b % (256 ^ j * 256) := by
    obtain ⟨x, hx⟩ := k1; obtain ⟨y, hy⟩ := k2
    generalize 256 ^ j * 256 = M at *
    have : (a : Int) = b + M * (x + y * (((a : Int) - b) / W64)) := by
      have h1 := Int.emod_add_mul_ediv ((a : Int) - b) W64
      have h2 : (((a : Int) - b) % W64) = (d : Int) := by omega
      have h3 : (W64 : Int) = (M : Int) * y := by rw [← Int.natCast_mul, ← hy]; rfl
      have h5 : (d : Int) = (M : Int) * x := by rw [← Int.natCast_mul, ← hx]
      rw [h2, h5] at h1
      generalize ((a : Int) - b) / W64 = q at *
      rw [h3] at h1
      rw [Int.mul_add, ← Int.mul_assoc]; omega
    have h4 : (a : Int) % M = b % M := by rw [this, Int.add_mul_emod_self_left]
    exact_mod_cast h4
  apply BitVec.eq_of_toNat_eq
  simp only [byteOf, BitVec.toNat_ofNat, show 2 ^ 8 = 256 from rfl]
  rw [← Nat.mod_mul_right_div_self, ← Nat.mod_mul_right_div_self, e]
theorem sub_tz {a b : Nat} (ha : a < W64) (hb : b < W64) (h : a ≠ b) : ctz (((a : Int) - b) % W64).toNat / 8 < 8 := by
  have t := tz_lt (k := 64) (v := (((a : Int) - b) % W64).toNat) (by simp only [Nat.reducePow]; omega) (by omega)
  rw [ctz, shut_eq]; omega

/-- And the byte after them is not. -/
theorem sub_byte {m : Nat → Byte} {A B : Nat} (h : le m A 8 ≠ le m B 8) :
    m (A + ctz (((le m A 8 : Int) - le m B 8) % W64).toNat / 8) ≠ m (B + ctz (((le m A 8 : Int) - le m B 8) % W64).toNat / 8) := fun e => by
  have ha := le_lt m A 8; have hb := le_lt m B 8
  simp only [Nat.reducePow] at ha hb
  have j8 := sub_tz ha hb h
  have eqs : ∀ j, j < ctz (((le m A 8 : Int) - le m B 8) % W64).toNat / 8 + 1 → m (A + j) = m (B + j) := fun j hj => by
    by_cases c : j < ctz (((le m A 8 : Int) - le m B 8) % W64).toNat / 8
    · rw [← byte_le m A (by omega : j < 8), sub_bytes ha hb c, byte_le m B (by omega)]
    · rw [show j = ctz (((le m A 8 : Int) - le m B 8) % W64).toNat / 8 by omega]; exact e
  have md : le m A 8 % 256 ^ (ctz (((le m A 8 : Int) - le m B 8) % W64).toNat / 8 + 1) = le m B 8 % 256 ^ (ctz (((le m A 8 : Int) - le m B 8) % W64).toNat / 8 + 1) := by
    rw [Encode.le_split (x := A) (by omega), Encode.le_split (x := B) (by omega)]; exact Asm.le_congr eqs
  generalize hd : (((le m A 8 : Int) - le m B 8) % W64).toNat = d at *
  generalize le m A 8 = a at *; generalize le m B 8 = b at *
  have dl : d < 2 ^ 64 := by simp only [Nat.reducePow]; omega
  have d0 : d ≠ 0 := by omega
  have tb := tz_bit dl d0
  have t : ctz d = tz 64 d := by rw [ctz, shut_eq]
  rw [t] at j8 md
  have k2 : ((256 ^ (tz 64 d / 8 + 1) : Nat) : Int) ∣ (W64 : Int) := by
    rw [show (W64 : Int) = ((2 ^ 64 : Nat) : Int) from rfl, show 256 = 2 ^ 8 from rfl, ← Nat.pow_mul]; exact Int.natCast_dvd_natCast.2 (Nat.pow_dvd_pow 2 (by omega))
  have dm : d % 256 ^ (tz 64 d / 8 + 1) = 0 := by
    have : ((d : Int)) % ((256 ^ (tz 64 d / 8 + 1) : Nat) : Int) = 0 := by
      rw [show (d : Int) = ((a : Int) - b) % W64 by omega, Int.emod_emod_of_dvd _ k2, Int.sub_emod, ← Int.natCast_emod, ← Int.natCast_emod, md, Int.sub_self, Int.zero_emod]
    exact_mod_cast this
  obtain ⟨q, hq⟩ := Nat.dvd_of_mod_eq_zero dm
  rw [show 256 = 2 ^ 8 from rfl, ← Nat.pow_mul] at hq
  have : (2 ^ (8 * (tz 64 d / 8 + 1)) * q).testBit (tz 64 d) = false := by
    rw [Nat.testBit_two_pow_mul]; simp only [Bool.and_eq_false_iff, decide_eq_false_iff_not]; left; omega
  rw [← hq, tb] at this; cases this

/-- From `x` up to `y`, the source is what it is `o` before. -/
def Rp (src : Bytes) (o x y : Nat) : Prop := ∀ i, x ≤ i → i < y → at' src i = at' src (i - o)
theorem Rp.join {src : Bytes} {o x y y' : Nat} (h : Rp src o x y) (h' : Rp src o y y') : Rp src o x y' := fun i a b => by
  by_cases c : i < y
  · exact h i a c
  · exact h' i (by omega) b
/-- It is not so from `y` on, unless there are fewer than `k` bytes left. -/
def Stop (src : Bytes) (o k y : Nat) : Prop := y + k ≤ src.length → at' src y ≠ at' src (y - o)
/-- So a match that goes to `y` stops behind all that is known to be the same. -/
theorem Stop.le {src : Bytes} {o k x y y' : Nat} (h : Stop src o k y) (r : Rp src o x y') (hx : x ≤ y) (hy : y' + k ≤ src.length + 1) : y' ≤ y := by
  by_cases c : y' ≤ y
  · exact c
  · exact absurd (r y hx (by omega)) (h (by omega))
theorem Rp.app {src : Bytes} {o x y y' : Nat} (h : Rp src o x y) (h' : ∀ j, j < y' - y → at' src (y + j) = at' src (y + j - o)) : Rp src o x y' := fun i a b => by
  by_cases c : i < y
  · exact h i a c
  · have := h' (i - y) (by omega); rwa [show y + (i - y) = i by omega] at this
theorem Rp.back {src : Bytes} {o x x' y : Nat} (h : Rp src o x y) (hx : x' + 1 = x) (e : at' src x' = at' src (x' - o)) : Rp src o x' y := fun i a b => by
  by_cases c : i = x'
  · subst c; exact e
  · exact h i (by omega) b
theorem Rp.cut {src : Bytes} {o x x' y y' : Nat} (h : Rp src o x y) (hx : x ≤ x') (hy : y' ≤ y) : Rp src o x' y' := fun i a b => h i (by omega) (by omega)
theorem Rp.mt {src : Bytes} {o x y n b : Nat} (h : Rp src o x y) (hb : b = x) (hn : b + n = y) (h0 : 0 < n) (ho : 0 < o ∧ o ≤ x) (hy : y ≤ src.length) : Match src b n o := by
  subst hb; exact ⟨h0, ho, by omega, fun i hi => h _ (by omega) (by omega)⟩
/-- `k` bytes that two loads found the same. -/
theorem Rp.of {src : Bytes} {o x x' y k : Nat} (h : le (at' src) x k = le (at' src) y k) (hy : y + o = x) (hx : x' = x + k) : Rp src o x x' := fun i a b => by
  have := le_bytes h (i - x) (by omega)
  rwa [show x + (i - x) = i by omega, show y + (i - x) = i - o by omega] at this

/-- The source is in memory. -/
structure Srcd (W : World) (src : Bytes) (m : Nat → Byte) : Prop where
  len : W.shi = W.slo + src.length
  top : W.shi < 281474976710656
  small : 16 ≤ src.length ∧ src.length ≤ 8388608
  arg : W.args 2 = src.length
  src : ∀ i, i < src.length → m (W.slo + i) = at' src i
theorem Mm.srcd {W : World} {src : Bytes} {H : Nat → Byte} {w N B : Nat} {m : Nat → Byte} {z} (h : Mm W src H w N m B z) (E : Env W src H w N) : Srcd W src m :=
  ⟨E.len, E.top.2.1, ⟨E.big, E.small⟩, E.args.2.2.1, h.src⟩
theorem Srcd.eq {W : World} {src : Bytes} {m : Nat → Byte} (S : Srcd W src m) {A B x o k : Nat} (h : ∀ j, j < k → m (A + j) = m (B + j)) (ha : A = W.slo + x) (hb : B + o = A)
    (ho : W.slo ≤ B) (hx : x + k ≤ src.length) : ∀ j, j < k → at' src (x + j) = at' src (x + j - o) := fun j hj => by
  have e := h j hj
  subst ha
  rw [show W.slo + x + j = W.slo + (x + j) by omega, show B + j = W.slo + (x + j - o) by omega, S.src _ (by omega), S.src _ (by omega)] at e; exact e

namespace Ext
variable {a : Arch} {W : World} {src : Bytes} {P : St → Prop} {o : Nat}
/-- Where the bytes to compare with are, and what the routine leaves alone. -/
@[reducible] def cand : Sh → St → Nat | .s0, s => s.r9 | .s1, s => s.r11
@[reducible] def keep : Sh → List R
  | .s0 => [.ax, .cx, .dx, .si, .di, .r8, .r11, .r12, .r13, .r14, .r15, .f0, .f1, .f2, .f3, .f4, .g 0, .g 1, .g 2, .g 3, .g 4, .g 5, .g 6, .g 12, .g 13, .g 14, .g 15, .g 19]
  | .s1 => [.ax, .cx, .dx, .si, .di, .r8, .r9, .r10, .r12, .f0, .f1, .f2, .f3, .f4, .g 0, .g 1, .g 2, .g 3, .g 4, .g 5, .g 6, .g 12, .g 13, .g 14, .g 15, .g 19]
/-- One looks at 8 bytes at a time, and the other then at each byte. -/
@[reducible] def gap : Sh → Nat | .s0 => 8 | .s1 => 1
/-- What it is given, and that it goes on right from everything that it may leave. -/
structure In (v : Sh) (W : World) (src : Bytes) (P : St → Prop) (o : Nat) (s : St) : Prop where
  S : Srcd W src s.m
  ax : s.ax = W.slo
  dx : s.dx = src.length - 8
  l : s.bx ≤ src.length
  c : cand v s + o = s.bx
  k : ∀ t, Same (keep v) s t → t.m = s.m → s.bx ≤ t.bx → t.bx ≤ src.length → Rp src o s.bx t.bx → Stop src o (gap v) t.bx → P { t with rt := 0 }
theorem In.on {v : Sh} {s s' : St} (h : In v W src P o s) (hs : Same (keep v) s s') (hm : s'.m = s.m) (l : s.bx ≤ s'.bx) (l' : s'.bx ≤ src.length) (c : cand v s' + o = s'.bx)
    (r : ∀ j, j < s'.bx - s.bx → at' src (s.bx + j) = at' src (s.bx + j - o)) : In v W src P o s' := by
  obtain ⟨S, ax, dx, _, _, k⟩ := h
  refine ⟨hm ▸ S, ?_, ?_, l', c, fun t h1 h2 h3 h4 h5 h6 => k t ?_ (h2.trans hm) (by omega) h4 (fun i hi hi' => ?_) h6⟩
  · cases v <;> (simp only [Same, St.get] at hs; omega)
  · cases v <;> (simp only [Same, St.get] at hs; omega)
  · cases v <;> (simp only [Same, St.get, and_true] at hs h1 ⊢; simp only [hs, h1, and_self])
  · by_cases c : i < s'.bx
    · have := r (i - s.bx) (by omega); rwa [show s.bx + (i - s.bx) = i by omega] at this
    · exact h5 i (by omega) hi'
theorem fin {v : Sh} {s s' : St} (h : In v W src P o s) (hs : Same (keep v) s s') (hm : s'.m = s.m) (l : s.bx ≤ s'.bx) (l' : s'.bx ≤ src.length)
    (r : ∀ j, j < s'.bx - s.bx → at' src (s.bx + j) = at' src (s.bx + j - o)) (st : Stop src o (gap v) s'.bx) : Run (code v a) W P (code v a .x0) s' := by
  have := h.k s' hs hm l l' (fun i hi hi' => by have := r (i - s.bx) (by omega); rwa [show s.bx + (i - s.bx) = i by omega] at this) st
  cases v <;> cases a <;> exact .i trivial (.ret this)
theorem tail (s : St) (h : In .s1 W src P o s) (h13 : s.r13 = src.length) : Run (code .s1 a) W P (code .s1 a .ext_tail_loop) s := by
  generalize hj : src.length - s.bx = j
  induction j using Nat.strongRecOn generalizing s with
  | _ j ih =>
  have ⟨⟨s1, s2, ⟨s3, s4⟩, s5, s6⟩, ax, dx, l, c, _⟩ := h
  have b1 := le_lt s.m (s.ax + s.bx) 1
  have b2 := le_lt s.m (s.ax + s.r11) 1
  dsimp only [cand] at c
  cases a <;>
  · uc; xs; xj c1
    · exact fin h (by same) rfl (Nat.le_refl _) l (fun j hj => by dsimp only at hj; omega) fun h => by dsimp only [gap] at h; omega
    have c1 : s.bx < src.length := by omega
    xs; xj c2
    · refine fin h (by same) rfl (Nat.le_refl _) l (fun j hj => by dsimp only at hj; omega) fun _ e => c2 ?_
      dsimp only at e
      simp only [Asm.le]
      rw [ax, s6 _ (by omega), show W.slo + s.r11 = W.slo + (s.bx - o) by omega, s6 _ (by omega), e]
    have e := h.S.eq (x := s.bx) (o := o) (le_bytes c2) (by omega) (by omega) (by omega) (by omega)
    xs
    refine .jmp (ih _ ?_ _ (h.on (by same) rfl (by om) (by om) (by dsimp only [cand]; omega) fun j hj => e j (by dsimp only at hj; omega)) (by om) rfl)
    om
/-- The first of 8 bytes that is different. -/
theorem In.diff {v : Sh} {s : St} (h : In v W src P o s) (l : s.bx + 8 ≤ src.length) (ne : ¬ le s.m (s.ax + s.bx) 8 = le s.m (s.ax + cand v s) 8) :
    ctz (((Asm.le s.m (s.ax + s.bx) 8 : Int) - le s.m (s.ax + cand v s) 8) % W64).toNat / 8 < 8 ∧
    (∀ j, j < ctz (((Asm.le s.m (s.ax + s.bx) 8 : Int) - le s.m (s.ax + cand v s) 8) % W64).toNat / 8 → at' src (s.bx + j) = at' src (s.bx + j - o)) ∧
    ∀ k, Stop src o k (s.bx + ctz (((Asm.le s.m (s.ax + s.bx) 8 : Int) - le s.m (s.ax + cand v s) 8) % W64).toNat / 8) := by
  have b1 := le_lt s.m (s.ax + s.bx) 8
  have b2 := le_lt s.m (s.ax + cand v s) 8
  simp only [Nat.reducePow] at b1 b2
  have := h.ax; have := h.c
  have t := sub_tz b1 b2 ne
  have n := sub_byte ne
  refine ⟨t, ?_, fun k hl => ?_⟩
  rotate_left
  · generalize ctz (((Asm.le s.m (s.ax + s.bx) 8 : Int) - le s.m (s.ax + cand v s) 8) % W64).toNat / 8 = j at *
    have := h.S.src (s.bx + j) (by omega)
    have := h.S.src (s.bx + j - o) (by omega)
    rw [show s.ax + s.bx + j = W.slo + (s.bx + j) by omega, show s.ax + cand v s + j = W.slo + (s.bx + j - o) by omega] at n
    simp_all
  exact h.S.eq (A := s.ax + s.bx) (B := s.ax + cand v s) (x := s.bx) (o := o) (fun j hj => by
    have := sub_bytes b1 b2 hj
    rw [byte_le _ _ (by omega), byte_le _ _ (by omega)] at this; exact this) (by omega) (by omega) (by omega) (by omega)
theorem run (v : Sh) (s : St) (h : In v W src P o s) : Run (code v a) W P (code v a .start) s := by
  generalize hj : src.length - s.bx = j
  induction j using Nat.strongRecOn generalizing s with
  | _ j ih =>
  have ⟨⟨s1, s2, ⟨s3, s4⟩, s5, s6⟩, ax, dx, l, c, _⟩ := h
  cases v <;> dsimp only [cand] at c <;> cases a <;>
  · uc; xs; xj c1
    · first
      | exact fin h (by same) rfl (Nat.le_refl _) l (fun j hj => by dsimp only at hj; omega) fun h => by dsimp only [gap] at h; omega
      | (uc; xs; exact .jmp (tail _ (h.on (by same) rfl (Nat.le_refl _) l (by dsimp only [cand]; omega) fun j hj => by dsimp only at hj; omega) (by om)))
    have c1 : s.bx + 8 ≤ src.length := by omega
    have b1 := le_lt s.m (s.ax + s.bx) 8
    try have b2 := le_lt s.m (s.ax + s.r9) 8
    try have b3 := le_lt s.m (s.ax + s.r11) 8
    simp only [Nat.reducePow] at b1 b2 b3
    xs; xj c2
    · have e := h.S.eq (x := s.bx) (o := o) (le_bytes c2) (by omega) (by omega) (by omega) (by omega)
      uc; xs
      refine .jmp (ih _ ?_ _ (h.on (by same) rfl (by om) (by om) (by dsimp only [cand]; omega) fun j hj => e j (by dsimp only at hj; omega)) rfl)
      om
    · have ⟨t, e, st⟩ := h.diff c1 c2
      dsimp only [cand] at t e st
      first
      | (xs; exact .jmp (fin h (by same) rfl (by om) (by om) (fun j hj => e j (by dsimp only at hj; omega)) (st _)))
      | (rw [← tz_rbit (by omega)] at t e st
         xs; exact .jmp (fin h (by same) rfl (by om) (by om) (fun j hj => e j (by dsimp only at hj; omega)) (st _)))
end Ext

/-! ### Backwards -/
namespace MBack
variable {a : Arch} {W : World} {src : Bytes} {P : St → Prop} {o : Nat}
/-- Where it stops: arm64 has the slot in a register. -/
@[reducible] def lim : Arch → St → Nat | .amd64, s => s.cx | .arm64, s => s.f1
@[reducible] def keep : List R := [.ax, .cx, .dx, .si, .di, .r11, .r12, .r13, .r14, .r15, .f0, .f1, .f2, .f3, .f4, .g 0, .g 1, .g 2, .g 3, .g 4, .g 5, .g 6, .g 12, .g 13, .g 14, .g 15, .g 19]
/-- `y` is where the match is known to go. -/
theorem run (s : St) (S : Srcd W src s.m) (ax : s.ax = W.slo) (l : s.bx ≤ src.length) (e : lim a s ≤ s.bx) (c : s.r9 + o = s.bx) {y : Nat} (r : Rp src o s.bx y)
    (k : ∀ t, Same keep s t → t.m = s.m → t.bx ≤ s.bx → lim a s ≤ t.bx → t.r9 + o = t.bx → Rp src o t.bx y → P { t with rt := 0 }) :
    Run (code .s0 a) W P (code .s0 a .start) s := by
  generalize hj : s.bx = j
  induction j generalizing s with
  | zero =>
    have ⟨s1, s2, ⟨s3, s4⟩, s5, s6⟩ := S
    cases a <;>
    · uc; xs; xj c1
      · exact .i trivial (.ret (k _ (by same) rfl (Nat.le_refl _) e c r))
      · omega
  | succ j ih =>
  have ⟨s1, s2, ⟨s3, s4⟩, s5, s6⟩ := S
  have b1 := le_lt s.m (s.ax + s.r9 - 1) 1
  have b2 := le_lt s.m (s.ax + s.bx - 1) 1
  cases a <;> dsimp only [lim] at e k ih <;>
  · uc; xs; xj c1
    · exact .i trivial (.ret (k _ (by same) rfl (Nat.le_refl _) e c r))
    have c1 : 0 < s.r9 := by omega
    xs; xj c2
    · exact .i trivial (.ret (k _ (by same) rfl (Nat.le_refl _) e c r))
    xs; xj c3
    · exact .i trivial (.ret (k _ (by same) rfl (Nat.le_refl _) e c r))
    have q := S.eq (x := s.bx - 1) (o := o) (le_bytes c3.symm) (by omega) (by omega) (by omega) (by omega) 0 (by omega)
    xs
    refine .jmp (ih _ S ax (by om) (by om) (by om) (r.back (by om) q) (fun t h1 h2 h3 h4 h5 h6 => k t ?_ h2 (by dsimp only at h3; omega) h4 h5 h6) (by om))
    simp only [Same, St.get, and_true] at h1 ⊢; simp only [h1, and_self]
end MBack
namespace RBack
variable {a : Arch} {W : World} {src : Bytes} {P : St → Prop} {o : Nat}
@[reducible] def lim : Arch → St → Nat | .amd64, s => s.r9 | .arm64, s => s.f1
@[reducible] def keep : List R := [.ax, .bx, .dx, .si, .di, .r8, .r9, .r13, .r14, .r15, .f0, .f1, .f2, .f3, .f4, .g 0, .g 1, .g 2, .g 3, .g 4, .g 5, .g 6, .g 12, .g 13, .g 14, .g 15, .g 19]
theorem run (s : St) (S : Srcd W src s.m) (ax : s.ax = W.slo) (l : s.cx ≤ src.length) (e : lim a s ≤ s.cx) (c : s.r10 + o = s.cx) {y : Nat} (r : Rp src o s.cx y)
    (k : ∀ t, Same keep s t → t.m = s.m → t.cx ≤ s.cx → lim a s ≤ t.cx → t.r10 + o = t.cx → Rp src o t.cx y → P { t with rt := 0 }) :
    Run (code .s0 a) W P (code .s0 a .start) s := by
  generalize hj : s.cx = j
  induction j generalizing s with
  | zero =>
    have ⟨s1, s2, ⟨s3, s4⟩, s5, s6⟩ := S
    cases a <;> dsimp only [lim] at e <;>
    · uc; xs; xj c1
      · exact .i trivial (.ret (k _ (by same) rfl (Nat.le_refl _) e c r))
      · omega
  | succ j ih =>
  have ⟨s1, s2, ⟨s3, s4⟩, s5, s6⟩ := S
  have b1 := le_lt s.m (s.ax + s.r10 - 1) 1
  have b2 := le_lt s.m (s.ax + s.cx - 1) 1
  cases a <;> dsimp only [lim] at e k ih <;>
  · uc; xs; xj c1
    · exact .i trivial (.ret (k _ (by same) rfl (Nat.le_refl _) e c r))
    xs; xj c2
    · exact .i trivial (.ret (k _ (by same) rfl (Nat.le_refl _) e c r))
    have c2 : 0 < s.r10 := by omega
    xs; xj c3
    · exact .i trivial (.ret (k _ (by same) rfl (Nat.le_refl _) e c r))
    have q := S.eq (x := s.cx - 1) (o := o) (le_bytes c3.symm) (by omega) (by omega) (by omega) (by omega) 0 (by omega)
    xs
    refine .jmp (ih _ S ax (by om) (by om) (by om) (r.back (by om) q) (fun t h1 h2 h3 h4 h5 h6 => k t ?_ h2 (by dsimp only at h3; omega) h4 h5 h6) (by om))
    simp only [Same, St.get, and_true] at h1 ⊢; simp only [h1, and_self]
end RBack
end Minlz.SimdEnc
