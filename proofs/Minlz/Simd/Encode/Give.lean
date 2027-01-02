import Minlz.Simd.Encode.EntOk
/-! What an encoder does with an entry of the phrase book that it has chosen: it writes it, or leaves it to Go code. -/
namespace Minlz.SimdEnc
open Minlz.Asm
open Minlz.Simd (Streams Match)
open Minlz.Encode (at')
set_option maxHeartbeats 8000000
-- One proof at a time: together they need more than 4 GB of memory.
set_option Elab.async false
variable {l : L} {v : V} {a : Arch} {W : World} {src : Bytes} {H : Nat → Byte} {w N B d : Nat} {z z0 : Streams}

/-! ### One that is chosen -/
/-- The own code cannot write it, and leaves it to Go code. -/
theorem give_ok (hb : l.book = true) (E : Env W src H w N) (s : St) (C : Core W src H w N B z s) (K : Since l W src H z0 z (s.g 6)) (lt : z.nTok < 32768) (gv : Booked l v W) {x n : Nat} (cx : s.cx = x) (bx : s.bx = x + n)
    (e : Encode.Ent src W.book x s.r9 n) (l1 : z.pos ≤ x) (hB : B ≤ x + n) : Run (code l v a) W (Post l W src H w N z0) (code l v a .exit4) s := by
  core E, C
  have e2 := E.st; have a1 := E.args.1; have x1 := e.fit; have x2 := e.six; have x3 := e.num
  have he : s.r9 < 65535 := entry_lt gv e
  obtain ⟨n', hn⟩ : ∃ n, n = site l .copy := ⟨_, rfl⟩
  cases l <;> first
  | (cases hb; done)
  | (cv v <;> cases a <;>
    each_goal
      uc; ys
      left (⟨4, n', s.cx, s.bx - s.cx, s.r9⟩)
      · exact .inr ⟨rfl, rfl, lt, he, by dsimp only; omega, by dsimp only; omega, by dsimp only; omega, by dsimp only; rw [cx, show s.bx - x = n by omega]; exact e.eq.symm⟩
      · rfl
      · subst hn; stored
      · stored
      · stored
      · stored
      · intro _; simp only [Simd.Answer.next]; rw [ite_eq_left (by decide)]; omega
      · subst hn; first | exact Nat.le_refl 1 | exact Nat.zero_le 1
      · intro _; simp only [Simd.Answer.next]; rw [ite_eq_left (by decide)]; omega)
section
variable (hb : l.book = true) (E : Env W src H (ew l v) (size l v)) (s : St) (I : Walk l v W src H z0 z B s) {x n : Nat}
include hb E I
/-- Entry `r9` is what comes next, and goes into the streams, or to Go code. -/
theorem chosen_ok (cx : s.cx = x) (bx : s.bx = x + n) (e : Encode.Ent src W.book x s.r9 n) (tabs : l.top = false → s.si = W.tlo) (l1 : z.pos ≤ x) (hB : B ≤ x + n) (hd : d < x + n) (k : Goes l v a W src H z0 d) :
    Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a .exit4) s ∧
    (s.get (nr l .ent) = x - z.pos → x ≤ z.pos + 288 → z.pos + 32 ≤ src.length → Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a (.lits .ent .start)) s) :=
  ⟨give_ok hb E s I.core I.keep I.lt (I.bk hb) cx bx e l1 hB, fun h1 h2 h3 => ent_ok hb E s I tabs cx bx e l1 hB hd h1 h2 h3 k⟩
end
end Minlz.SimdEnc
