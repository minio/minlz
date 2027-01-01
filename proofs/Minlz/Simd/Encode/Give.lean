import Minlz.Simd.Encode.EntStore
/-! What an encoder does with an entry of the phrase book that it has chosen: it writes it, or leaves it to Go code. -/
namespace Minlz.SimdEnc
open Minlz.Asm
open Minlz.Simd (Streams Match)
open Minlz.Encode (at')
set_option maxHeartbeats 8000000
-- One proof at a time: together they need more than 4 GB of memory.
set_option Elab.async false
variable {l : L} {v : V} {a : Arch} {W : World} {src : Bytes} {H : Nat → Byte} {w N B d : Nat} {z z0 : Streams}

theorem _root_.Minlz.Encode.Found.simd {m : Nat → Byte} {K : Nat → List Byte} {x q n : Nat} (E : Env W src H w N) (M : Mm W src H w N m B z) (f : Encode.Found W m K x q n) : Encode.Ent src K x q n := by
  have h := f.fit; have l := E.len
  have hn : x + n ≤ src.length := by omega
  refine ⟨f.num, f.len, f.six, hn, List.ext_getElem (by rw [List.length_take, List.length_drop, f.len]; omega) fun j h1 h2 => ?_⟩
  have h3 : x + j < src.length := by rw [f.len] at h2; omega
  have a := f.eq j h2
  rw [Nat.add_assoc, M.src _ h3] at a
  rw [List.getElem_take, List.getElem_drop, ← a]
  simp [Minlz.Encode.at', List.getD_eq_getElem?_getD, h3]
/-- What the slots say of an entry for position `x`: there is none, or it is one that fits. -/
def Fine (W : World) (src : Bytes) (x : Nat) (s : St) : Prop := s.g 8 = 0 ∨ Encode.Ent src W.book x (s.g 7) (s.g 8)

section
variable {Lab : Type} {code : Lab → List (Ln Lab)} {Q : St → Prop} {c : List (Ln Lab)} {s : St}
/-- What two numbers differ in is only compared with 0. -/
theorem _root_.Minlz.Asm.Run.xorm_any {d : R} {a : Adr} (h : Rd W (s.ea a) 8) (g : ∀ v z, Run code W Q c ((s.set d v).fl (some z) none)) : Run code W Q (.i (.xorm d a) :: c) s := .i h (g _ _)
end
set_option hygiene false in
/-- One instruction of the code around an entry: `E` is its `Env`, and `M` the `Mm`. -/
macro "xw1" : tactic => `(tactic| (first
  | pl
  | (refine Run.xorm_any ?_ ?_; (run_ok; (try gs); nw; exact .inr (.inl (by omega))); intro v _; ds)
  | xq1
  | y1) <;> try gs)
macro "xw" : tactic => `(tactic| repeat xw1)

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
