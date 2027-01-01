import Minlz.Simd.Encode.Core
import Minlz.Simd.Encode.Sites.Token
/-! From the end of a match to the next search: the checks, the offset, the literals, and the token. -/
namespace Minlz.SimdEnc
open Minlz.Asm
open Minlz.Simd (Streams Match)
set_option maxHeartbeats 2000000
variable {l : L} {v : V} {a : Arch} {c : C} {W : World} {Q : St → Prop} {src : Bytes} {H : Nat → Byte} {w N B : Nat} {z z0 : Streams}

theorem Enough.k {any : Bool} {n o k : Nat} (h : Fits.Enough any n o k) : n ≤ 32 ∨ (32 ≤ o ∧ n ≤ 288 * k) ∨ (o < 32 ∧ n ≤ 32 * k) := h.k
/-- The token, and the escapes of a long match. `x` is where the offset and the literals are written. -/
theorem emit_end (h : Here l c) (E : Env W src H w N) {s x : St} (C : Core W src H w N B z s) {zh : Streams} {n o M : Nat} {r : Bool} (mm : Mm W src H w N x.m B zh) (G : Regs W zh x)
    (hf : Half W src z zh z n o r M) (hM : s.bx = z.pos + n + M) (bx : x.bx = s.bx) (hl : x.get (ln l c) = M) (cx : x.get (tk l c) = Mtch.low n r) (en : Fits.Enough l.any M o (32768 - z.nTok))
    (r8 : l.any = true → x.get (off l c) = o) (ov : x.g 4 = s.g 4) (hs : Same [.ax, .dx, .si, .di, .f0, .g 6, .g 12, .g 13, .g 14, .g 15, .g 19] s x) (f2 : (x.f2 + o) % W64 = W.slo + 1 ∧ x.f2 < W64)
    (next : ∀ u z', Next W src H w N B z s u z' → z'.nTok < 32768 → Run (code l v a) W Q (code l v a (Mtch.to l c .x0)) u)
    (full : ∀ u z', Next W src H w N B z s u z' → z'.nTok = 32768 → Run (code l v a) W Q (code l v a (Mtch.to l c .x1)) u) : Run (code l v a) W Q (code l v a (.mtch c .start)) x := by
  have ax := C.ax; have dx := C.dx; have f0 := C.f0; have e := hf.mt.back; have p := hf.mt.pos; have e6 := E.len; have ⟨_, _, _, _⟩ := E.top
  simp only [Same, St.get, and_true] at hs
  refine mtch_site h E x (z := z) (z0 := z) (n := n) (o := o) (M := M) (r := r) (B := B) mm G hf hl (by omega) cx en r8 (ov.trans C.ov) fun u z' x1 x2 x3 x4 x5 x6 x7 x8 x9 x10 => ?_
  simp only [Same, St.get, and_true] at x1
  have nx : Next W src H w N B z s u z' := ⟨⟨x2, x3, x8, x9, x4, by omega, by omega, by omega, x5, by rw [x7, x1.2.2.2.2.2.2.1]; exact f2, by omega⟩, x10, by omega, by omega, by omega, by omega, by omega, by omega⟩
  exact ⟨next u z' nx, full u z' nx⟩
set_option hygiene false in
/-- `Slow`, from what the checks leave when they say no. -/
macro "slow_of" : tactic => `(tactic| exact slow _ ⟨p1.sub, p2, p3⟩)
end Minlz.SimdEnc
