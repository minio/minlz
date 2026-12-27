import Minlz.Embed
import Minlz.Huffman.AMD64.Exact
import Minlz.Huffman.AMD64.Rank
import Minlz.Huffman.AMD64.Code
/-! The Huffman decoder on amd64: how a step begins and ends, and the step that copies. -/
namespace Minlz.Huffman.AMD64
open Minlz.Asm
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {P : Prog} {ops : List Op} {n k : Nat} {m0 m : Nat → Byte} {Q : St → Prop} {o : Op}

/-- The registers that all steps leave alone. -/
structure Fixed (W : World) (A : Adrs) (P : Prog) (n k : Nat) (s : St) : Prop where
  di : s.di = A.args
  bx : s.bx = A.ops + 32 * k
  r13 : s.r13 = A.arena
  r8 : s.r8 = W.glob 0
  f0 : s.f0 = A.ops + 32 * n
  f1 : s.f1 = P.room
/-- What `Fixed` says of a state holds of a later one, too. -/
macro "fixed" F:term:max : term => `(⟨($F).di, ($F).bx, ($F).r13, ($F).r8, ($F).f0, ($F).f1⟩)
theorem Fixed.same {W : World} {A : Adrs} {P : Prog} {n k : Nat} {s u : St} (F : Fixed W A P n k s) (S : Same s u) : Fixed W A P n k u := ⟨S.di.trans F.di, S.bx.trans F.bx, S.r13.trans F.r13, S.r8.trans F.r8, S.f0.trans F.f0, S.f1.trans F.f1⟩
abbrev Goes (W : World) (Q : St → Prop) (A : Adrs) (P : Prog) (n k : Nat) (m' : Nat → Byte) : Prop := Huffman.Goes code W Q .advance (Fixed W A P n k) m'
abbrev Did (W : World) (Q : St → Prop) (A : Adrs) (P : Prog) (n k : Nat) (m : Nat → Byte) (o : Op) : Prop := Huffman.Did code W Q .advance (Fixed W A P n k) A P m o
abbrev Fails (W : World) (Q : St → Prop) (A : Adrs) (P : Prog) (n k : Nat) (m0 : Nat → Byte) (o : Op) : Prop := Huffman.Fails code W Q .fail (Fixed W A P n k) P m0 o

/-- The registers once the kind of the step is known. -/
structure Begun (W : World) (A : Adrs) (P : Prog) (n k : Nat) (m : Nat → Byte) (o : Op) (s : St) : Prop where
  F : Fixed W A P n k s
  dx : s.dx = o.at A
  cx : s.cx = o.k
  si : s.si = A.blk
  r9 : s.r9 = P.blockLen
  r14 : s.r14 = o.bm
  m : s.m = m
/-- Where the code for a kind of step is. -/
def at_ : Nat → Lab | 0 => .vv | 1 => .cv | 2 => .cc | 3 => .v512 | 4 => .v128 | 5 => .nat | 6 => .copy | _ => .fail

theorem next_ok (E : Env W A P ops m0) (K : Kept W m0 m) (hk : k < ops.length) (R : Rec m0 (A.ops + 32 * k) o) (b : Fails W Q A P ops.length k m0 o)
    (h : o.Fits P → o.kind < 7 → ∀ u, Begun W A P ops.length k m o u → Run code W Q (code (at_ o.kind)) u) {s : St} (F : Fixed W A P ops.length k s) (hm : s.m = m) :
    Run code W Q (code .next) s := by
  have top := E.top; have bx := F.bx; have di := F.di; have f0 := F.f0; have f1 := F.f1; have r13 := F.r13; have lt := R.lt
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
    have e2 : (if ¬ o.flags % 2 = 0 then P.dstLen else s.f1) = if o.flags % 2 = 1 then P.dstLen else P.room := by rw [f1]; split <;> split <;> omega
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
theorem fail_ok (E : Env W A P ops m0) {s : St} (K : Kept W m0 s.m) (hk : k < ops.length) (F : Fixed W A P ops.length k s) (h : ∀ u : St, u.m = s.m → u.rt = k → Q u) : Run code W Q (code .fail) s := by
  have top := E.top; have bx := F.bx; have di := F.di
  have ar := E.sep _ _ (E.argsro A.args 104 (by omega) (by omega)) (by decide)
  have a1 := E.argf K (i := 0) E.args.1 (y := s.di) (by decide) (by omega)
  uc; x1; xr a1.1; rw [a1.2]
  x1; y1; x1
  refine .ret (h _ rfl ?_)
  dsimp only; omega
/-- All steps are done. -/
theorem done_ok (E : Env W A P ops m0) {s : St} (F : Fixed W A P ops.length ops.length s) (h : ∀ u : St, u.m = s.m → u.rt = 18446744073709551615 → Q u) : Run code W Q (code .next) s := by
  have bx := F.bx; have f0 := F.f0; have top := E.top
  uc; x1; xj c
  · uc; x1; x1; x1; exact .ret (h _ rfl rfl)
  · omega
theorem more_ok (E : Env W A P ops m0) {s : St} (hk : k < ops.length) (F : Fixed W A P ops.length k s) (h : ∀ u, Fixed W A P ops.length (k + 1) u → u.m = s.m → Run code W Q (code .next) u) : Run code W Q (code .advance) s := by
  have bx := F.bx; have top := E.top
  uc; x1
  exact .jmp (h _ ⟨F.di, by dsimp only; omega, F.r13, F.r8, F.f0, F.f1⟩ rfl)

/-! ### The copy -/
variable {a c z S : Nat} {f : Nat → Byte}
/-- The bytes `f` are copied from `S` up to `c`, and `cx` are left. -/
structure Copying (W : World) (A : Adrs) (P : Prog) (n k : Nat) (m : Nat → Byte) (a S c z : Nat) (f : Nat → Byte) (s : St) : Prop where
  F : Fixed W A P n k s
  dx : s.dx = a + c
  si : s.si = S + c
  cx : c + s.cx = z
  m : s.m = put m a c f
theorem copytail_ok (E : Env W A P ops m0) (T : Tab W m0) (K : Kept W m0 m) (H : Source W m a S z f) (g : Goes W Q A P n k (put m a z f)) {s : St} (L : Copying W A P n k m a S c z f s) (lt : s.cx < 16) :
    Run code W Q (code .copytail) s := by
  obtain ⟨F, dx, si, cx, hm⟩ := L
  have top := H.top; have K' : Kept W m0 s.m := by rw [hm]; exact H.out.kept K (by omega)
  uc; x1; xj h
  · exact g _ (fixed F) (by dsimp only; rw [hm, show c = z by omega])
  · refine dec_load (code := code) (n := .cx) (u := .r9) (w := .r10) (l8 := .copyld16lt8) (ld := .copyld16done) E T (by decide) ⟨rfl, rfl, rfl, rfl⟩ (by exact K') (by exact F.r8) (fun x w h1 h2 => H.ro x w (by simp only at h1; omega) (by dsimp only [St.get] at h2; omega))
      (by simp only; omega) (by dsimp only [St.get]; omega) fun a1 b1 X Y z1 c1 l1 hX => ?_
    dsimp only [St.get] at hX
    refine dec_store (code := code) (n := .cx) (q := .r10) (x := .x0) (t := .x1) (l8 := .copyst17lt8) (ld := .copyst17done) E T (by decide) ⟨rfl, rfl, rfl⟩ (by exact K') (by exact F.r8) ?_
      (by dsimp only [St.get, St.set]; omega) (by exact Nat.le_of_lt lt) fun a2 b2 Y2 z2 c2 l2 m' hm' => ?_
    · rcases H.out with o | o
      · exact .inl ⟨by dsimp only [St.set]; omega, by dsimp only [St.set, St.get]; omega⟩
      · exact .inr ⟨by dsimp only [St.set]; omega, by dsimp only [St.set, St.get]; omega⟩
    · dsimp only [St.set, St.get, St.getx] at hm'
      refine .jmp (g _ (fixed F) ?_)
      dsimp only [St.set, St.setx]
      rw [hm', hm, dx, put_app fun x hx => ?_, cx]
      rw [hX x (by omega), ite_eq_left hx, hm, si]; exact H.at (by omega) (by omega)
theorem copy16_ok (E : Env W A P ops m0) (T : Tab W m0) (K : Kept W m0 m) (H : Source W m a S z f) (g : Goes W Q A P n k (put m a z f)) :
    ∀ (r : Nat) {c : Nat} {s : St}, s.cx = r → Copying W A P n k m a S c z f s → Run code W Q (code .copy16) s := by
  intro r
  induction r using Nat.strongRecOn with
  | _ r ih =>
  intro c s hr L
  have ⟨F, dx, si, cx, hm⟩ := L; have top := H.top
  uc; x1; xj h
  · exact copytail_ok E T K H g ⟨fixed F, dx, si, cx, hm⟩ (by exact h)
  · xr (H.ro s.si 16 (by omega) (by omega))
    yo (H.out.wr (a := s.dx) (w := 16) (by omega) (by omega) (by decide))
    x1; x1; y1
    refine .jmp (ih (r - 16) (by omega) (c := c + 16) (by dsimp only; omega) ⟨fixed F, by dsimp only; omega, by dsimp only; omega, by dsimp only; omega, ?_⟩)
    dsimp only
    rw [hm, dx, si, put_app fun x hx => ?_]
    rw [ite_eq_left hx]; exact H.at (by omega) (by omega)
theorem copy64_ok (E : Env W A P ops m0) (T : Tab W m0) (K : Kept W m0 m) (H : Source W m a S z f) (g : Goes W Q A P n k (put m a z f)) :
    ∀ (r : Nat) {c : Nat} {s : St}, s.cx = r → 64 ≤ r → Copying W A P n k m a S c z f s → Run code W Q (code .copy64) s := by
  intro r
  induction r using Nat.strongRecOn with
  | _ r ih =>
  intro c s hr r64 L
  have ⟨F, dx, si, cx, hm⟩ := L; have top := H.top
  uc
  xr (H.ro s.si 32 (by omega) (by omega))
  xr (H.ro (s.si + 32) 32 (by omega) (by omega))
  yo (H.out.wr (a := s.dx) (w := 32) (by omega) (by omega) (by decide))
  yo (H.out.wr (a := s.dx + 32) (w := 32) (by omega) (by omega) (by decide))
  x1; x1; y1; x1
  have next : ∀ u : St, Fixed W A P n k u → u.dx = s.dx + 64 → u.si = s.si + 64 → u.cx = s.cx - 64 → u.m = put (put s.m s.dx 32 fun j => s.m (s.si + j)) (s.dx + 32) 32 (fun j => s.m (s.si + 32 + j)) →
      Copying W A P n k m a S (c + 64) z f u := fun u F e1 e2 e3 e4 => by
    refine ⟨F, by omega, by omega, by omega, ?_⟩
    rw [e4, hm, dx, si, put_app fun x hx => H.at (by omega) (by omega), Nat.add_assoc a c 32, put_app fun x hx => ?_]
    exact (congrArg _ (by omega)).trans ((H.at (c := c) (j := 32 + x) (by omega) (by omega)).trans (congrArg f (by omega)))
  xj h
  · exact ih (r - 64) (by omega) (c := c + 64) (by dsimp only; omega) (by omega) (next _ (fixed F) rfl rfl rfl rfl)
  · exact .jmp (copy16_ok E T K H g _ rfl (next _ (fixed F) rfl rfl rfl rfl))
theorem copy_ok (E : Env W A P ops m0) (T : Tab W m0) (K : Kept W m0 m) (hk : k < ops.length) (R : Rec m0 (A.ops + 32 * k) o) (fits : o.Fits P) (kd : o.kind = 6)
    (g : Did W Q A P ops.length k m o) (b : Fails W Q A P ops.length k m0 o) {s : St} (B : Begun W A P ops.length k m o s) : Run code W Q (code .copy) s := by
  obtain ⟨F, dx, cx, si, r9, r14, hm⟩ := B
  have lt := R.lt; have top := E.top; have bx := F.bx
  have fine : o.Fine P ↔ o.d = 8 ∧ o.bm + o.k ≤ P.blockLen := by
    unfold Op.Fine; rw [kd]; exact ⟨fun h => h.2, fun h => ⟨fits, h⟩⟩
  subst hm
  have d := E.fld K hk R.d (y := s.bx + 2) (by decide) (by omega)
  have out := E.out fits; have ot := E.outTop fits
  uc; xr d.1; rw [d.2]
  x1; xj h
  · exact b (by rw [fine]; omega) _ (fixed F) K
  · x1; x1; xj h2
    · exact b (by rw [fine]; omega) _ (fixed F) K
    · have H : Source W s.m (o.at A) (A.blk + o.bm) o.k (fun j => P.block (o.bm + j)) := ⟨out, ⟨ot, by omega⟩, fun x w h1 h2 => E.blk x w (by omega) (by omega), fun j hj => by
          rw [E.block, ← Nat.add_assoc]; exact E.byte K (E.blk (A.blk + o.bm + j) 1 (by omega) (by omega)) (j := 0) (by decide), by
        by_cases z : o.k = 0
        · exact .inl z
        · have := E.sep _ _ (E.blk (A.blk + o.bm) o.k (by omega) (by omega)) (by omega)
          rcases out with h | h <;> omega⟩
      have g := g (fine.mpr ⟨by omega, by omega⟩) (fun j => P.block (o.bm + j)) fun _ j _ => by simp only [Op.val, kd, Op.region]
      have cp : ∀ u : St, Fixed W A P ops.length k u → u.dx = s.dx → u.si = s.si + s.r14 → u.cx = s.cx → u.m = s.m → Copying W A P ops.length k s.m (o.at A) (A.blk + o.bm) 0 o.k (fun j => P.block (o.bm + j)) u :=
        fun u F e1 e2 e3 e4 => ⟨F, by omega, by omega, by omega, by rw [e4, put_nil]⟩
      x1; x1; xj h3
      · exact copy16_ok E T K H g _ rfl (cp _ (fixed F) rfl rfl rfl rfl)
      · exact .jmp (copy64_ok E T K H g _ rfl (by dsimp only; omega) (cp _ (fixed F) rfl rfl rfl rfl))
end Minlz.Huffman.AMD64
