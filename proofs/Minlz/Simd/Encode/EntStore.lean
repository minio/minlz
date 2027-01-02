import Minlz.Simd.Encode.Core
import Minlz.Simd.Encode.Offset
/-! What an operation that copies an entry of the phrase book leaves: its raw bits and its token. -/
namespace Minlz.SimdEnc
open Minlz.Asm
open Minlz.Simd (Streams)
open Minlz.Encode (at')
-- Lean's own `omega`, which takes less time for the goals here.
attribute [-tactic] Minlz.Near.omega
set_option maxHeartbeats 4000000
variable {W : World} {src : Bytes} {H : Nat → Byte} {w N B : Nat} {m : Nat → Byte} {z : Streams}

/-- `k` more raw bits. -/
theorem Mm.raws (E : Env W src H w N) (h : Mm W src H w N m B z) {b x v k : Nat} (hb : b = W.lo + 163945 + z.nRaw) (hr : z.nRaw ≤ 131000)
    (hn : z.nTok ≤ 32768 ∧ z.nLL ≤ 32768 ∧ z.nSym ≤ 32768 ∧ z.nEsc ≤ 65536 ∧ W.xlo + z.nLits ≤ W.xhi) (hx : x = z.acc + v * 2 ^ z.nacc) (b32 : z.nacc + k < 64) :
    Mm W src H w N (Asm.put m b 4 (byteOf x)) B (z.raws v k) := by
  have e2 := E.st
  have k' := h.put E (a := b) (k := 4) (v := byteOf x) (by unfold Free; omega)
  subst hb
  refine { k' with raw := fun i hi => ?_ }
  change i < z.nRaw + 4 * ((z.nacc + k) / 32) at hi
  show _ = (if z.nRaw ≤ i ∧ i < z.nRaw + 4 then byteOf (z.acc + v * 2 ^ z.nacc) (i - z.nRaw) else z.raw i)
  split
  · next c => rw [show W.lo + 163945 + i = W.lo + 163945 + z.nRaw + (i - z.nRaw) by omega, put_at (by omega), hx]
  · next c => exact k'.raw i (by omega)
/-- With an entry as with a match, there is room for the next operation. -/
theorem Room.ent (R : Room W src z) (lt : z.nTok < 32768) {l e n : Nat} (he : e < 65535) (hp : z.pos + l + n ≤ src.length) : Room W src (z.ent src l e n) := by
  obtain ⟨r1, r2, r3, r4, r5, r6, r7⟩ := R
  have a := Simd.Ent.ent_at (s := z) (src := src) (l := l) (e := e) (n := n)
  simp only [Streams.at, Simd.Pos.mk.injEq] at a
  obtain ⟨a1, a2, a3, a4, a5, a6, a7⟩ := a
  have t : (z.ent src l e n).nTok = z.nTok + 1 := rfl
  have := (Simd.Ent.log_ok he).1
  constructor
  · omega
  · rw [a1, t]; split <;> omega
  · rw [a2, t]; omega
  · rw [a3, t]; split <;> omega
  · rw [a4, t]; omega
  · rw [a5, a7]; omega
  · rw [a7]; omega
theorem xor_top {x b : Nat} (h : 2 ^ b ≤ x) (h' : x < 2 * 2 ^ b) : x ^^^ 2 ^ b = x - 2 ^ b := by
  have p : 0 < 2 ^ b := Nat.pow_pos (by decide)
  have d : x / 2 ^ b = 1 := by rw [Nat.div_eq_iff p]; omega
  have e := Nat.div_add_mod (x ^^^ 2 ^ b) (2 ^ b)
  have f := Nat.div_add_mod x (2 ^ b)
  rw [Nat.xor_div_two_pow, d, Nat.div_self p, Nat.xor_mod_two_pow, Nat.mod_self, Nat.xor_zero, Nat.xor_self, Nat.mul_zero, Nat.zero_add] at e
  rw [d] at f; omega
variable {l : L} {v : V} {a : Arch} {d : Nat} {z0 : Streams}
set_option hygiene false in
/-- The code from the literals of an entry to its token. The names are those of `ent_code`. -/
macro "ent_run" : tactic => `(tactic|
  (y1; y1
   first
   | (rw [ue, hk])
   | (rw [ue]; y1; rw [lz]; y1; y1; rw [ite_eq_left (by simp)])
   iterate 3 y1
   first
   | refine Run.shlv' b q (by rfl) (by omega) (by dsimp only [St.get]; rw [Nat.one_mul]; exact hq) (by omega) ?_
   | (y1; refine Run.shlv' b q (by rfl) (by omega) (by dsimp only [St.get]; rw [Nat.one_mul]; exact hq) (by omega) ?_)
   dsimp only [St.set, St.get, St.fl]; (try gs)
   y1; rw [xt]
   y1; y1
   first
   | refine Run.shlv' z.nacc X (by dsimp only [St.get]; gm) (by omega) (by exact hX) (by omega) ?_
   | (y1; refine Run.shlv' z.nacc X (by dsimp only [St.get]; gm) (by omega) (by exact hX) (by omega) ?_)
   dsimp only [St.set, St.get, St.fl]; (try gs)
   y1; rw [q7, orr]
   first
   | (y1; y1; rw [q6, a3]; refine Run.shrv' (32 * ((z.nacc + b) / 32)) (by rfl) (by omega) ?_)
   | (y1; y1; y1; y1; rw [q6, a3]; refine Run.shrv' (32 * ((z.nacc + b) / 32)) (by rfl) (by omega) ?_)
   dsimp only [St.set, St.get, St.fl]; (try gs)
   ys
   xj full
   · exact (go _ (by same) (by dsimp only; exact put_congr (put_congr rfl (by gm) rfl) (by gm) (tok _ (by gm))) (by gm) (by gm) (by gm) (by gm) (by gm) (by gm)).1 (by omega)
   · exact (go _ (by same) (by dsimp only; exact put_congr (put_congr rfl (by gm) rfl) (by gm) (tok _ (by gm))) (by gm) (by gm) (by gm) (by gm) (by gm) (by gm)).2 (by omega)))
/-- The code from the literals of entry `e` to the end of its operation: its raw bits, and its token behind them. -/
theorem ent_code {Q : St → Prop} (hb : l.book = true) (E : Env W src H w N) (R : Room W src z) (acc : z.nacc < 32 ∧ z.acc < 2 ^ z.nacc) (lt : z.nTok < 32768) (u : St) (q1 : u.f3 = z.nTok)
    (q4 : u.g 1 = W.lo + 163945 + z.nRaw) (q6 : u.g 3 = z.nacc) (q7 : u.g 5 = z.acc) {c e : Nat} (ue : u.r9 = e) (he : e < 65535) (cx1 : u.cx = if c = 0 then 0 else 1)
    (go : ∀ t : St, Same [.ax, .bx, .dx, .si, .di, .f0, .f2, .f4, .g 0, .g 2, .g 4, .g 19] u t →
      t.m = Asm.put (Asm.put u.m (u.g 1) 4 (byteOf (z.acc + (e + 1 - 2 ^ Nat.log2 (e + 1)) * 2 ^ z.nacc))) (W.lo + z.nTok + 105) 1 (byteOf (Simd.Ent.tokOf c e)) →
      t.f3 = z.nTok + 1 → t.f1 = u.bx → t.g 1 = u.g 1 + 4 * ((z.nacc + Nat.log2 (e + 1)) / 32) → t.g 3 = (z.nacc + Nat.log2 (e + 1)) % 32 →
      t.g 5 = (z.acc + (e + 1 - 2 ^ Nat.log2 (e + 1)) * 2 ^ z.nacc) / 2 ^ (32 * ((z.nacc + Nat.log2 (e + 1)) / 32)) → t.g 6 = (u.g 6 + 1) % W64 →
      (z.nTok + 1 = 32768 → Run (code l v a) W Q (code l v a (Mtch.to l .copy .x1)) t) ∧ (z.nTok + 1 < 32768 → Run (code l v a) W Q (code l v a (Mtch.to l .copy .x0)) t)) :
    Run (code l v a) W Q (code l v a .join_ent) u := by
  have a1 := E.args.1; have st := E.st; have ⟨_, _, _, _⟩ := E.top
  have ⟨r1, r2, r3, r4, r5, r6, r7⟩ := R
  have ⟨L1, L2, L3⟩ := Simd.Ent.log_ok he
  have tok : ∀ y, y = 2 * u.cx + 4 * Nat.log2 (e + 1) + 136 → y = Simd.Ent.tokOf c e := fun y h => by rw [h, cx1]; unfold Simd.Ent.tokOf; omega
  have cx2 : u.cx ≤ 1 := by rw [cx1]; split <;> omega
  have lz : clz (e + 1) ^^^ 63 = Nat.log2 (e + 1) := clz_log (by omega) (by omega)
  have xt := xor_top (x := e + 1) (b := Nat.log2 (e + 1)) L2 (by omega)
  have L4 : 2 ^ Nat.log2 (e + 1) ≤ 2 ^ 15 := Nat.pow_le_pow_right (by decide) L1
  have a32 : 2 ^ z.nacc ≤ 2 ^ 31 := Nat.pow_le_pow_right (by decide) (by omega)
  simp only [Nat.reducePow] at L4 a32
  have x46 : (e + 1 - 2 ^ Nat.log2 (e + 1)) * 2 ^ z.nacc ≤ 32768 * 2147483648 := Nat.mul_le_mul (by omega) a32
  have orr : (e + 1 - 2 ^ Nat.log2 (e + 1)) * 2 ^ z.nacc ||| z.acc = z.acc + (e + 1 - 2 ^ Nat.log2 (e + 1)) * 2 ^ z.nacc := by
    rw [Nat.mul_comm, ← Nat.two_pow_add_eq_or_of_lt acc.2, Nat.add_comm]
  have a3 := Offs.and32 (x := z.nacc + Nat.log2 (e + 1)) (by omega)
  generalize hX : (e + 1 - 2 ^ Nat.log2 (e + 1)) * 2 ^ z.nacc = X at *
  generalize hr : e + 1 - 2 ^ Nat.log2 (e + 1) = r at *
  generalize hq : 2 ^ Nat.log2 (e + 1) = q at *
  generalize hk : Nat.log2 (e + 1) = b at *
  cases l <;> first
  | (cases hb; done)
  | (cases v <;> cases a <;>
    each_goal
      uc; ent_run)
end Minlz.SimdEnc
