import Minlz.Huffman.ARM64.Copy
/-! The Huffman decoder: how a step begins and ends. -/
namespace Minlz.Huffman.ARM64
open Minlz.Asm
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {P : Prog} {ops : List Op} {k : Nat} {m0 m : Nat → Byte} {Q : St → Prop} {o : Op}

/-- The registers once the kind of the step is known. -/
structure Begun (A : Adrs) (P : Prog) (n k : Nat) (m : Nat → Byte) (o : Op) (s : St) : Prop where
  F : Fixed A P n k s
  ax : s.ax = o.at A
  g0 : s.g 0 = o.k
  cx : s.cx = A.blk
  r11 : s.r11 = P.blockLen
  r12 : s.r12 = o.bm
  m : s.m = m

/-- One of the step's numbers, where the code loads it. -/
theorem fld (E : Env W A P ops m0) (K : Kept W m0 m) (hk : k < ops.length) {n i w v y : Nat} {s : St} (F : Fixed A P n k s) (h : le m0 (A.ops + 32 * k + i) w = v)
    (hi : i + w ≤ 32) (hy : y = s.f4 + i) : W.ro y w ∧ le m y w = v :=
  E.fld K hk h hi (by rw [hy, F.f4])

/-- The step with the values that are in the block. -/
theorem copy_ok (E : Env W A P ops m0) (K : Kept W m0 m) (hk : k < ops.length) (R : Rec m0 (A.ops + 32 * k) o) (fits : o.Fits P) (kd : o.kind = 6)
    (g : Did W Q A P ops.length k m o) (b : Fails W Q A P ops.length k m0 o) {s : St} (B : Begun A P ops.length k m o s) : Run code W Q (code .copy) s := by
  obtain ⟨F, ax, g0, cx, r11, r12, hm⟩ := B
  have lt := R.lt; have top := E.top; have f4 := F.f4
  have fine : o.Fine P ↔ o.d = 8 ∧ o.bm + o.k ≤ P.blockLen := by
    unfold Op.Fine; rw [kd]; exact ⟨fun h => h.2, fun h => ⟨fits, h⟩⟩
  subst hm
  have d := fld E K hk F R.d (by decide) rfl
  uc; xr d.1; rw [d.2]
  x1; xj h
  · exact b (by rw [fine]; omega) _ ⟨F.f1, F.f4, F.g1, F.g2, F.t1⟩ K
  · x1; x1; xj h2
    · exact b (by rw [fine]; omega) _ ⟨F.f1, F.f4, F.g1, F.g2, F.t1⟩ K
    · x1
      have out := E.out fits
      refine .jmp (copy64_ok (S := A.blk + o.bm) (a := o.at A) (c := 0) (z := o.k) (f := fun j => P.block (o.bm + j)) (m := s.m) ⟨out, ⟨E.outTop fits, by omega⟩,
        fun x w h1 h2 => E.blk x w (by omega) (by omega), fun j hj => ?_, ?_⟩ (g (fine.mpr ⟨by omega, by omega⟩) _ fun _ j _ => ?_) o.k g0 (by omega) (by omega) ⟨F.f1, F.f4, F.g1, F.g2, F.t1⟩ ax ?_ put_nil.symm)
      · rw [E.block, ← Nat.add_assoc]; exact E.byte K (E.blk (A.blk + o.bm + j) 1 (by omega) (by omega)) (j := 0) (by decide)
      · by_cases z : o.k = 0
        · exact .inl z
        · have := E.sep _ _ (E.blk (A.blk + o.bm) o.k (by omega) (by omega)) (by omega)
          rcases out with h | h <;> omega
      · simp only [Op.val, kd, Op.region]
      · dsimp only; omega

/-- One of the numbers in Go's record of the arguments, where the code loads it. -/
theorem argf (E : Env W A P ops m0) (K : Kept W m0 m) {n i v y : Nat} {s : St} (F : Fixed A P n k s) (h : le m0 (A.args + i) 8 = v)
    (hi : i + 8 ≤ 104) (hy : y = s.f1 + i) : W.ro y 8 ∧ le m y 8 = v :=
  E.argf K h hi (by rw [hy, F.f1])
/-- Where the code for a kind of step is. -/
def at_ : Nat → Lab | 0 => .vv | 1 => .cv | 2 => .cc | 3 => .v512 | 4 => .v128 | 5 => .nat | 6 => .copy | _ => .fail

theorem outarena_ok (E : Env W A P ops m0) (K : Kept W m0 m) (hk : k < ops.length) (R : Rec m0 (A.ops + 32 * k) o) (b : Fails W Q A P ops.length k m0 o)
    (h : o.Fits P → o.kind < 7 → ∀ u, Begun A P ops.length k m o u → Run code W Q (code (at_ o.kind)) u) {s : St} (F : Fixed A P ops.length k s) (hm : s.m = m)
    (ax : s.ax = o.out) (g0 : s.g 0 = o.k) (r9 : s.r9 + o.out = o.at A) (r10 : s.r10 = if o.flags % 2 = 1 then P.dstLen else P.room) : Run code W Q (code .outarena) s := by
  have lt := R.lt; have top := E.top; have f4 := F.f4; have f1 := F.f1
  have ar := E.sep _ _ (E.argsro A.args 104 (by omega) (by omega)) (by decide)
  have aD := E.dst; have aA := E.arena
  subst hm
  have nofit : ¬ o.Fits P → ¬ o.Fine P := fun a b => a b.1
  have a1 := argf E K F E.args.2.2.1 (by decide) rfl; have a2 := argf E K F E.args.2.2.2.1 (by decide) rfl
  have d1 := fld E K hk F R.bm (by decide) rfl; have d2 := fld E K hk (i := 0) (y := s.f4) F R.kind (by decide) rfl
  have b9 : s.r9 < 281474976710656 := by unfold Op.at at r9; split at r9 <;> omega
  uc; x1; x1; xj h1
  · exact b (nofit (by unfold Op.Fits; omega)) _ ⟨F.f1, F.f4, F.g1, F.g2, F.t1⟩ K
  · have fits : o.Fits P := by unfold Op.Fits; omega
    x1; xr a1.1; rw [a1.2]; xr a2.1; rw [a2.2]; xr d1.1; rw [d1.2]; xr d2.1; rw [d2.2]
    have go := h fits
    generalize hkd : o.kind = kd at *
    iterate 7
      x1; xj c
      · subst c; exact go (by decide) _ ⟨⟨F.f1, F.f4, F.g1, F.g2, F.t1⟩, by dsimp only; omega, g0, rfl, rfl, rfl, rfl⟩
    refine .jmp (b (fun f => ?_) _ ⟨F.f1, F.f4, F.g1, F.g2, F.t1⟩ K)
    have := f.2; rw [hkd] at this
    split at this <;> first | omega | exact this

/-- From the beginning of step `k` to the code for its kind. -/
theorem next_ok (E : Env W A P ops m0) (K : Kept W m0 m) (hk : k < ops.length) (R : Rec m0 (A.ops + 32 * k) o) (b : Fails W Q A P ops.length k m0 o)
    (h : o.Fits P → o.kind < 7 → ∀ u, Begun A P ops.length k m o u → Run code W Q (code (at_ o.kind)) u) {s : St} (F : Fixed A P ops.length k s) (hm : s.m = m) :
    Run code W Q (code .next) s := by
  have top := E.top; have f4 := F.f4; have f1 := F.f1; have g1 := F.g1
  have ar := E.sep _ _ (E.argsro A.args 104 (by omega) (by omega)) (by decide)
  subst hm
  have a1 := argf E K F E.args.2.2.2.2.2.2.1 (by decide) rfl; have a2 := argf E K F E.args.2.2.2.2.2.2.2.1 (by decide) rfl
  have d1 := fld E K hk F R.flags (by decide) rfl; have d2 := fld E K hk F R.k (by decide) rfl; have d3 := fld E K hk F R.out (by decide) rfl
  uc; x1; xj c
  · omega
  · xr d1.1; rw [d1.2]; xr d2.1; rw [d2.2]; xr d3.1; rw [d3.2]
    x1; x1; x1
    simp only [and_one]
    xj c2
    · refine outarena_ok E K hk R b h ⟨F.f1, F.f4, ?_, ?_, F.t1⟩ rfl rfl ?_ ?_ ?_
      · exact F.g1
      · exact F.g2
      · simp only [ite_true]
      · dsimp only; simp only [Op.at, show ¬ o.flags % 2 = 1 by omega, ite_false]; exact congrArg (· + o.out) (show s.g 2 = A.arena from F.g2)
      · dsimp only; rw [ite_eq_right (by omega)]; exact F.t1
    · xr a1.1; rw [a1.2]; xr a2.1; rw [a2.2]
      refine .jmp (outarena_ok E K hk R b h ⟨F.f1, F.f4, ?_, ?_, F.t1⟩ rfl rfl ?_ ?_ ?_)
      · exact F.g1
      · exact F.g2
      · simp only [ite_true]
      · dsimp only; unfold Op.at; rw [ite_eq_left (by omega)]
      · dsimp only; rw [ite_eq_left (by omega)]
/-- A step is refused: the result is its number. -/
theorem fail_ok (E : Env W A P ops m0) (K : Kept W m0 m) (hk : k < ops.length) {s : St} (F : Fixed A P ops.length k s) (hm : s.m = m)
    (h : ∀ u : St, u.m = m → u.rt = k → Q u) : Run code W Q (code .fail) s := by
  have top := E.top; have f4 := F.f4; have f1 := F.f1
  have ar := E.sep _ _ (E.argsro A.args 104 (by omega) (by omega)) (by decide)
  subst hm
  have a1 := argf E K (i := 0) (y := s.f1) F E.args.1 (by decide) rfl
  uc; xr a1.1; rw [a1.2]
  xs
  xo (show (32 : Nat) ≠ 0 by decide)
  xs
  refine .ret (h _ rfl ?_)
  dsimp only; omega
/-- All steps are done. -/
theorem done_ok (E : Env W A P ops m0) {s : St} (F : Fixed A P ops.length ops.length s) (h : ∀ u : St, u.m = s.m → u.rt = 18446744073709551615 → Q u) : Run code W Q (code .next) s := by
  have f4 := F.f4; have g1 := F.g1; have top := E.top
  uc; x1; xj c
  · uc; xs; exact .ret (h _ rfl rfl)
  · omega
theorem more_ok (E : Env W A P ops m0) {s : St} (hk : k < ops.length) (F : Fixed A P ops.length k s) (h : ∀ u, Fixed A P ops.length (k + 1) u → u.m = s.m → Run code W Q (code .next) u) : Run code W Q (code .advance) s := by
  have f4 := F.f4; have top := E.top
  uc; x1
  exact .jmp (h _ ⟨F.f1, by dsimp only; omega, F.g1, F.g2, F.t1⟩ rfl)
end Minlz.Huffman.ARM64
