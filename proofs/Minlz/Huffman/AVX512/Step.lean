import Minlz.Huffman.AMD64.Tac
import Minlz.Huffman.Steps
import Minlz.Huffman.AVX512.Code
import Minlz.Elements
/-! The Huffman decoder with AVX-512: how a step begins and ends. -/
namespace Minlz.Huffman.AVX512
open Minlz.Asm
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {P : Prog} {ops : List Op} {n k : Nat} {m0 m : Nat → Byte} {Q : St → Prop} {o : Op}

/-- One instruction, whose bounds `omega` proves. -/
macro "z1" : tactic => `(tactic|
  (refine Run.i ?_ ?_
   · first | exact trivial | (dsimp only [ok, Z.ok, Y.ok, Wr, Rd, St.set, St.get, St.setz, St.setk, St.src, St.fl, St.idx, Sc.mul, St.ea]; nw; omega)
   dsimp only [next, Z.next, Y.next, St.set, St.get, St.setz, St.setk, St.src, St.fl, St.idx, Sc.mul, St.ea, Sz.opd, Sz.res]
   nw))
/-- One instruction, of which `h` says that it is allowed. -/
macro "zo" h:term : tactic => `(tactic|
  (refine Run.i ?_ ?_
   · dsimp only [ok, Z.ok, Y.ok, Wr, Rd, St.set, St.get, St.setz, St.setk, St.src, St.fl, St.idx, Sc.mul, St.ea]; nw; exact $h
   dsimp only [next, Z.next, Y.next, St.set, St.get, St.setz, St.setk, St.src, St.fl, St.idx, Sc.mul, St.ea, Sz.opd, Sz.res]
   nw))
/-- One load, from a buffer that is only read. -/
macro "zr" h:term : tactic => `(tactic| zo Or.inr (Or.inr $h))

/-- The registers that all steps leave alone. -/
structure Fixed (A : Adrs) (P : Prog) (n k : Nat) (s : St) : Prop where
  di : s.di = A.args
  bx : s.bx = A.ops + 32 * k
  r13 : s.r13 = A.arena
  r8 : s.r8 = A.ops + 32 * n
  r10 : s.r10 = P.room
/-- What `Fixed` says of a state holds of a later one, too. -/
macro "fixed" F:term:max : term => `(⟨($F).di, ($F).bx, ($F).r13, ($F).r8, ($F).r10⟩)
abbrev Goes (W : World) (Q : St → Prop) (A : Adrs) (P : Prog) (n k : Nat) (m' : Nat → Byte) : Prop := Huffman.Goes code W Q .advance (Fixed A P n k) m'
abbrev Did (W : World) (Q : St → Prop) (A : Adrs) (P : Prog) (n k : Nat) (m : Nat → Byte) (o : Op) : Prop := Huffman.Did code W Q .advance (Fixed A P n k) A P m o
abbrev Fails (W : World) (Q : St → Prop) (A : Adrs) (P : Prog) (n k : Nat) (m0 : Nat → Byte) (o : Op) : Prop := Huffman.Fails code W Q .fail (Fixed A P n k) P m0 o

/-- The registers once the kind of the step is known. -/
structure Begun (A : Adrs) (P : Prog) (n k : Nat) (m : Nat → Byte) (o : Op) (s : St) : Prop where
  F : Fixed A P n k s
  dx : s.dx = o.at A
  cx : s.cx = o.k
  si : s.si = A.blk
  r9 : s.r9 = P.blockLen
  r14 : s.r14 = o.bm
  m : s.m = m
/-- Where the code for a kind of step is. -/
def at_ : Nat → Lab | 0 => .vv | 1 => .cv | 2 => .cc | 3 => .v512 | 4 => .v128 | 5 => .nat | 6 => .copy | _ => .fail

theorem next_ok (E : Env W A P ops m0) (K : Kept W m0 m) (hk : k < ops.length) (R : Rec m0 (A.ops + 32 * k) o) (b : Fails W Q A P ops.length k m0 o)
    (h : o.Fits P → o.kind < 7 → ∀ u, Begun A P ops.length k m o u → Run code W Q (code (at_ o.kind)) u) {s : St} (F : Fixed A P ops.length k s) (hm : s.m = m) :
    Run code W Q (code .next) s := by
  have top := E.top; have bx := F.bx; have di := F.di; have r8 := F.r8; have r10 := F.r10; have r13 := F.r13; have lt := R.lt
  have ar := E.sep _ _ (E.argsro A.args 104 (by omega) (by omega)) (by decide)
  have aD := E.dst; have aA := E.arena; have rl : P.room ≤ P.arenaLen := Nat.sub_le ..
  subst hm
  have a1 := E.argf K E.args.2.2.2.2.2.2.1 (y := s.di + 72) (by decide) (by omega); have a2 := E.argf K E.args.2.2.2.2.2.2.2.1 (y := s.di + 80) (by decide) (by omega)
  have a3 := E.argf K E.args.2.2.1 (y := s.di + 24) (by decide) (by omega); have a4 := E.argf K E.args.2.2.2.1 (y := s.di + 32) (by decide) (by omega)
  have d1 := E.fld K hk R.flags (y := s.bx + 1) (by decide) (by omega); have d2 := E.fld K hk R.k (y := s.bx + 8) (by decide) (by omega); have d3 := E.fld K hk R.out (y := s.bx + 20) (by decide) (by omega)
  have d4 := E.fld K hk R.bm (y := s.bx + 16) (by decide) (by omega); have d5 := E.fld K hk (i := 0) R.kind (y := s.bx) (by decide) (by omega)
  uc; x1; xj c
  · omega
  · xr d1.1; rw [d1.2]; xr d2.1; rw [d2.2]; xr d3.1; rw [d3.2]
    x1; x1; y1
    yo ⟨.inr (.inr a1.1), Option.some_ne_none _⟩; rw [a1.2]
    yo ⟨.inr (.inr a2.1), Option.some_ne_none _⟩; rw [a2.2]
    simp only [holds, Option.map_some, Option.some.injEq, Bool.not_eq_true', decide_eq_false_iff_not, and_one]
    have e1 : (if ¬ o.flags % 2 = 0 then A.dst else s.r13) + o.out = o.at A := by unfold Op.at; rw [r13]; split <;> split <;> omega
    have e2 : (if ¬ o.flags % 2 = 0 then P.dstLen else s.r10) = if o.flags % 2 = 1 then P.dstLen else P.room := by rw [r10]; split <;> split <;> omega
    have l1 : (if ¬ o.flags % 2 = 0 then A.dst else s.r13) < 281474976710656 := by split <;> omega
    rw [e2]; generalize (if ¬ o.flags % 2 = 0 then A.dst else s.r13) = z at *
    x1; x1; xj h1
    · exact b (fun f => by have := f.1; omega) _ (fixed F) K
    · have fits : o.Fits P := by unfold Op.Fits; omega
      x1; xr a3.1; rw [a3.2]; xr a4.1; rw [a4.2]; xr d4.1; rw [d4.2]; xr d5.1; rw [d5.2]
      have go := h fits
      generalize hkd : o.kind = kd at *
      iterate 7
        x1; xj c
        · subst c; exact go (by decide) _ ⟨fixed F, by dsimp only; omega, rfl, rfl, rfl, rfl, rfl⟩
      refine .jmp (b (fun f => ?_) _ (fixed F) K)
      have := f.2; rw [hkd] at this
      split at this <;> first | omega | exact this
/-- A step is refused: the result is its number. -/
theorem fail_ok (E : Env W A P ops m0) {s : St} (K : Kept W m0 s.m) (hk : k < ops.length) (F : Fixed A P ops.length k s) (h : ∀ u : St, u.m = s.m → u.rt = k → Q u) : Run code W Q (code .fail) s := by
  have top := E.top; have bx := F.bx; have di := F.di
  have ar := E.sep _ _ (E.argsro A.args 104 (by omega) (by omega)) (by decide)
  have a1 := E.argf K (i := 0) E.args.1 (y := s.di) (by decide) (by omega)
  uc; z1; xr a1.1; rw [a1.2]
  x1; y1; x1
  refine .ret (h _ rfl ?_)
  dsimp only; omega
/-- All steps are done. -/
theorem done_ok (E : Env W A P ops m0) {s : St} (F : Fixed A P ops.length ops.length s) (h : ∀ u : St, u.m = s.m → u.rt = 18446744073709551615 → Q u) : Run code W Q (code .next) s := by
  have bx := F.bx; have r8 := F.r8; have top := E.top
  uc; x1; xj c
  · uc; z1; x1; x1; exact .ret (h _ rfl rfl)
  · omega
theorem more_ok (E : Env W A P ops m0) {s : St} (hk : k < ops.length) (F : Fixed A P ops.length k s) (h : ∀ u, Fixed A P ops.length (k + 1) u → u.m = s.m → Run code W Q (code .next) u) : Run code W Q (code .advance) s := by
  have bx := F.bx; have top := E.top
  uc; x1
  exact .jmp (h _ ⟨F.di, by dsimp only; omega, F.r13, F.r8, F.r10⟩ rfl)
end Minlz.Huffman.AVX512
