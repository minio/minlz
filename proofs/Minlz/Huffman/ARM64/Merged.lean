import Minlz.Huffman.ARM64.Merges
/-! The Huffman decoder: the loops of the two kinds of merges, and their ends. -/
namespace Minlz.Huffman.ARM64
open Minlz.Asm
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {P : Prog} {ops : List Op} {k : Nat} {m0 m : Nat → Byte} {Q : St → Prop} {o : Op} {c : Nat}

/-! ### The counts -/
/-- 64 bits of the map, and how many ones there are among the first 16, 32, 48 and 64. -/
def cntI : List (Ln Lab) := [.i (.ld 8 .r10 ⟨.cx, none, 0, 0, .x1⟩), .i (.neon (.ldd .x0 .cx 8)), .i (.neon (.cnt .x0 .x0)), .i (.movrx .r11 .x0), .i (.mul .r11 .r11 .r9),
  .i (.bfx .f2 .r11 8 8), .i (.bfx .f3 .r11 24 8), .i (.bfx .f0 .r11 40 8)]
theorem cnt_ok (H : Merge W A P ops m0 m o) {s : St} (L : Loop W A P ops.length k m o c s) (z : 64 ≤ s.g 0)
    {c' : List (Ln Lab)} (g : ∀ u, Grp W A P ops.length k m o 64 c 0 u → Run code W Q c' u) : Run code W Q (cntI ++ c') s := by
  obtain ⟨C, ax, cx, g0, c16, bx, dx, st⟩ := L
  have M := H.mapE; have mt := M.top; have K := H.kept st (by omega)
  have ro := M.ro s.cx 8 (by omega) (by omega)
  have by' : ∀ i, i < 8 → s.m (s.cx + i) = o.region P (c / 8 + i) := fun i hi => by rw [cx, Nat.add_assoc]; exact M.byte H.E K (by omega)
  have b : Bits (o.region P) c 64 (le s.m s.cx 8) := bits_le (n := 8) (by omega) by'
  have lt := le_lt s.m s.cx 8
  unfold cntI; simp only [List.cons_append, List.nil_append]
  xr ro
  xo (Or.inr (Or.inr ro))
  xo trivial
  xs
  have q := count64 (m := s.m) (a := s.cx) (X := fun j => if j < 8 then BitVec.ofNat 8 (pop 8 (if j < 8 then s.m (s.cx + j) else 0).toNat) else 0) fun j hj => by simp only [hj, ite_true]
  dsimp only at q
  rw [← C.r9] at q
  exact g _ ⟨const C, ax, by dsimp only; omega, g0, c16, z, b, lt, bx, dx, fun _ => q, st⟩
/-- How many of 16 bits are ones. -/
def popI : List (Ln Lab) := [.i (.movd .x0 .r10), .i (.neon (.cnt .x0 .x0)), .i (.neon (.sum8 .x0 .x0)), .i (.neon (.low .r11 .x0))]
theorem pop_ok {s : St} (h : s.r10 < 65536) {c' : List (Ln Lab)} (g : ∀ X, Run code W Q c' { s with x0 := X, r11 := pop 16 s.r10 }) : Run code W Q (popI ++ c') s := by
  unfold popI; simp only [List.cons_append, List.nil_append]
  x1
  iterate 3 xo trivial
  have e := count16 (X := fun j => if j < 8 then BitVec.ofNat 8 (pop 8 (if j < 4 then byteOf s.r10 j else 0).toNat) else 0) h fun j hj => by simp only [hj, ite_true]
  have l := pop_le (n := 16) (v := s.r10)
  rw [le_of (v := pop 16 s.r10) fun j hj => ?_, Nat.mod_eq_of_lt (by omega)]
  · exact g _
  · rw [Nat.zero_add]; split
    · rw [e]
    · have : j = 2 ∨ j = 3 := by omega
      rcases this with rfl | rfl <;> simp [byteOf, Nat.div_eq_of_lt (show pop 16 s.r10 < 65536 by omega), Nat.div_eq_of_lt (show pop 16 s.r10 < 16777216 by omega)]

/-! ### The loops -/
theorem vvloop64_ok (H : Merge W A P ops m0 m o) (k0 : o.kind = 0) (g : ∀ c u, Loop W A P ops.length k m o c u → u.g 0 < 64 → Run code W Q (code .vvloop16) u) :
    ∀ (r : Nat) {c : Nat} {s : St}, s.g 0 = r → Loop W A P ops.length k m o c s → Run code W Q (code .vvloop64) s := by
  intro r
  induction r using Nat.strongRecOn with
  | _ r ih =>
  intro c s hr ⟨C, ax, cx, g0, c16, bx, dx, st⟩
  have kl := H.lt
  uc; x1; xj h
  · refine g c _ ?_ ?_
    · exact ⟨const C, ax, cx, g0, c16, bx, dx, st⟩
    · dsimp only; omega
  · refine cnt_ok (c' := vvgrp 0 ++ (vvgrp 16 ++ (vvgrp 32 ++ (vvgrp 48 ++ [.i (.shr .q .r11 .r11 56), .i (.add .q .bx .bx (.r .r11)), .i (.sub .dx .dx (.r .r11)), .i (.add .q .dx .dx (.i 64)),
      .i (.sub (.g 0) (.g 0) (.i 64)), .jmp .vvloop64])))) H (k := k) (c := c) ?_ ?_ fun u G => ?_
    · exact ⟨const C, ax, cx, g0, c16, bx, dx, st⟩
    · dsimp only; omega
    refine vvgrp_ok H k0 (by decide) (.inl rfl) G fun u G => ?_
    refine vvgrp_ok H k0 (by decide) (.inr ⟨by decide, .inl rfl⟩) G fun u G => ?_
    refine vvgrp_ok H k0 (by decide) (.inr ⟨by decide, .inr (.inl rfl)⟩) G fun u G => ?_
    refine vvgrp_ok H k0 (by decide) (.inr ⟨by decide, .inr (.inr rfl)⟩) G fun u G => ?_
    obtain ⟨C, ax, cx, g0, c16, z, w, lt, bx, dx, n16, st⟩ := G
    have q := (n16 (by decide)).2.2.2; have pi := pop_le (n := 64) (v := u.r10)
    have rR := H.rdR (w := 16) (c := c) (by omega); have rL := H.rdL (w := 16) (c := c) k0 (by omega); have d := dx k0
    have mv := moves (a := A.arena + o.r) (l := A.arena + o.l) w (Nat.le_refl 64)
    have lL : lf A P o (c + 64) < 18446744073709551616 := by have := mv.2; unfold lf at *; omega
    x1; rw [q]
    x1; x1; x1; x1
    refine .jmp (ih (r - 64) (by omega) (c := c + 64) (by simp only [ite_true]; omega) ⟨const C, by dsimp only; omega, by dsimp only; omega, by simp only [ite_true]; omega, by omega, ?_, fun _ => ?_, st⟩)
    · dsimp only; rw [bx]; exact mv.1.symm
    · dsimp only; rw [d]; exact wrap pi mv.2 lL
theorem cvloop64_ok (H : Merge W A P ops m0 m o) (k1 : o.kind = 1) (g : ∀ c u, Loop W A P ops.length k m o c u → u.g 0 < 64 → Run code W Q (code .cvloop16) u) :
    ∀ (r : Nat) {c : Nat} {s : St}, s.g 0 = r → Loop W A P ops.length k m o c s → Run code W Q (code .cvloop64) s := by
  intro r
  induction r using Nat.strongRecOn with
  | _ r ih =>
  intro c s hr ⟨C, ax, cx, g0, c16, bx, dx, st⟩
  have kl := H.lt
  uc; x1; xj h
  · refine g c _ ?_ ?_
    · exact ⟨const C, ax, cx, g0, c16, bx, dx, st⟩
    · dsimp only; omega
  · refine cnt_ok (c' := cvgrp 0 ++ (cvgrp 16 ++ (cvgrp 32 ++ (cvgrp 48 ++ [.i (.addr .bx .bx .r11 56), .i (.sub (.g 0) (.g 0) (.i 64)), .jmp .cvloop64])))) H (k := k) (c := c) ?_ ?_ fun u G => ?_
    · exact ⟨const C, ax, cx, g0, c16, bx, dx, st⟩
    · dsimp only; omega
    refine cvgrp_ok H k1 (by decide) (.inl rfl) G fun u G => ?_
    refine cvgrp_ok H k1 (by decide) (.inr ⟨by decide, .inl rfl⟩) G fun u G => ?_
    refine cvgrp_ok H k1 (by decide) (.inr ⟨by decide, .inr (.inl rfl)⟩) G fun u G => ?_
    refine cvgrp_ok H k1 (by decide) (.inr ⟨by decide, .inr (.inr rfl)⟩) G fun u G => ?_
    obtain ⟨C, ax, cx, g0, c16, z, w, lt, bx, dx, n16, st⟩ := G
    have q := (n16 (by decide)).2.2.2; have pi := pop_le (n := 64) (v := u.r10)
    have rR := H.rdR (w := 16) (c := c) (by omega)
    have mv := moves (a := A.arena + o.r) (l := 0) w (Nat.le_refl 64)
    refine Run.i (by run_ok) ?_
    run_next; simp only [Nat.reducePow]; rw [q]; nw
    x1
    refine .jmp (ih (r - 64) (by omega) (c := c + 64) (by simp only [ite_true]; omega) ⟨const C, by dsimp only; omega, by dsimp only; omega, by simp only [ite_true]; omega, by omega, ?_, fun _ => by omega, st⟩)
    dsimp only; rw [bx]; exact mv.1.symm
/-- 16 bits, before the values. -/
theorem ld16_ok (H : Merge W A P ops m0 m o) {s : St} (L : Loop W A P ops.length k m o c s) (z : 16 ≤ s.g 0)
    {c' : List (Ln Lab)} (g : ∀ u, Grp W A P ops.length k m o 16 c 0 u → Run code W Q c' u) : Run code W Q (.i (.ldp 2 .r10 .cx 2) :: c') s := by
  obtain ⟨C, ax, cx, g0, c16, bx, dx, st⟩ := L
  have M := H.mapE; have mt := M.top; have K := H.kept st (by omega)
  have ro := M.ro s.cx 2 (by omega) (by omega)
  have b : Bits (o.region P) c 16 (le s.m s.cx 2) := bits_le (n := 2) (by omega) fun i hi => by rw [cx, Nat.add_assoc]; exact M.byte H.E K (by omega)
  refine Run.i ?_ ?_
  · run_ok; nw; exact Or.inr (Or.inr ro)
  run_next; nw
  exact g _ ⟨const C, ax, by dsimp only; omega, g0, c16, z, b, le_lt s.m s.cx 2, bx, dx, fun h => absurd rfl h, st⟩
theorem vvloop16_ok (H : Merge W A P ops m0 m o) (k0 : o.kind = 0) (g : ∀ c u, Loop W A P ops.length k m o c u → u.g 0 < 16 → Run code W Q (code .vvtail) u) :
    ∀ (r : Nat) {c : Nat} {s : St}, s.g 0 = r → Loop W A P ops.length k m o c s → Run code W Q (code .vvloop16) s := by
  intro r
  induction r using Nat.strongRecOn with
  | _ r ih =>
  intro c s hr ⟨C, ax, cx, g0, c16, bx, dx, st⟩
  have kl := H.lt
  uc; x1; xj h
  · refine g c _ ?_ ?_
    · exact ⟨const C, ax, cx, g0, c16, bx, dx, st⟩
    · dsimp only; omega
  · refine ld16_ok (c' := vvgrp 0 ++ (popI ++ [.i (.add .q .bx .bx (.r .r11)), .i (.sub .dx .dx (.r .r11)), .i (.add .q .dx .dx (.i 16)), .i (.sub (.g 0) (.g 0) (.i 16)), .jmp .vvloop16]))
      H (k := k) (c := c) ?_ ?_ fun u G => ?_
    · exact ⟨const C, ax, cx, g0, c16, bx, dx, st⟩
    · dsimp only; omega
    refine vvgrp_ok H k0 (by decide) (.inl rfl) G fun u G => ?_
    obtain ⟨C, ax, cx, g0, c16, z, w, lt, bx, dx, -, st⟩ := G
    refine pop_ok lt fun X => ?_
    have pi := pop_le (n := 16) (v := u.r10)
    have rR := H.rdR (w := 16) (c := c) (by omega); have rL := H.rdL (w := 16) (c := c) k0 (by omega); have d := dx k0
    have mv := moves (a := A.arena + o.r) (l := A.arena + o.l) w (Nat.le_refl 16)
    have lL : lf A P o (c + 16) < 18446744073709551616 := by have := mv.2; unfold lf at *; omega
    x1; x1; x1; x1
    refine .jmp (ih (r - 16) (by omega) (c := c + 16) (by simp only [ite_true]; omega) ⟨const C, by dsimp only; omega, by dsimp only; omega, by simp only [ite_true]; omega, by omega, ?_, fun _ => ?_, st⟩)
    · dsimp only; rw [bx]; exact mv.1.symm
    · dsimp only; rw [d]; exact wrap pi mv.2 lL
theorem cvloop16_ok (H : Merge W A P ops m0 m o) (k1 : o.kind = 1) (g : ∀ c u, Loop W A P ops.length k m o c u → u.g 0 < 16 → Run code W Q (code .cvtail) u) :
    ∀ (r : Nat) {c : Nat} {s : St}, s.g 0 = r → Loop W A P ops.length k m o c s → Run code W Q (code .cvloop16) s := by
  intro r
  induction r using Nat.strongRecOn with
  | _ r ih =>
  intro c s hr ⟨C, ax, cx, g0, c16, bx, dx, st⟩
  have kl := H.lt
  uc; x1; xj h
  · refine g c _ ?_ ?_
    · exact ⟨const C, ax, cx, g0, c16, bx, dx, st⟩
    · dsimp only; omega
  · refine ld16_ok (c' := cvgrp 0 ++ (popI ++ [.i (.add .q .bx .bx (.r .r11)), .i (.sub (.g 0) (.g 0) (.i 16)), .jmp .cvloop16])) H (k := k) (c := c) ?_ ?_ fun u G => ?_
    · exact ⟨const C, ax, cx, g0, c16, bx, dx, st⟩
    · dsimp only; omega
    refine cvgrp_ok H k1 (by decide) (.inl rfl) G fun u G => ?_
    obtain ⟨C, ax, cx, g0, c16, z, w, lt, bx, dx, -, st⟩ := G
    refine pop_ok lt fun X => ?_
    have pi := pop_le (n := 16) (v := u.r10)
    have rR := H.rdR (w := 16) (c := c) (by omega)
    have mv := moves (a := A.arena + o.r) (l := 0) w (Nat.le_refl 16)
    x1; x1
    refine .jmp (ih (r - 16) (by omega) (c := c + 16) (by simp only [ite_true]; omega) ⟨const C, by dsimp only; omega, by dsimp only; omega, by simp only [ite_true]; omega, by omega, ?_, fun _ => by omega, st⟩)
    dsimp only; rw [bx]; exact mv.1.symm

/-! ### The end -/
/-- The step is refused if the right child has another number of values than the map has ones. Otherwise the last values are stored. -/
theorem check_ok (H : Merge W A P ops m0 m o) (hk : k < ops.length) (R : Rec m0 (A.ops + 32 * k) o) (g : Did W Q A P ops.length k m o) (b : Fails W Q A P ops.length k m0 o)
    {s : St} (C : Const W A P ops.length k o s) (ax : s.ax = o.at A + c) (g0 : c + s.g 0 = o.k) (lt : s.g 0 < 16) (bx : s.bx = rt A P o o.k) (st : Stored A P m o c s.m)
    (x3 : ∀ v, s.m = put m (o.at A) c v → o.Clear P → ∀ j, j < s.g 0 → s.x3 j = o.val P (inner A m) (c + j)) : Run code W Q (code .mergecheck) s := by
  have K := H.kept st (by omega); have F := C.F; have si := C.si; have f4 := F.f4; have top := H.E.top; have ar := H.E.arena; have r := H.r
  have ol := ones_le (f := o.region P) (n := o.k)
  have d := fld H.E K hk F R.kr (by decide) rfl
  unfold rt at bx; unfold Prog.room at r
  uc; x1; xr d.1; rw [d.2]
  x1; xj h
  · refine b (fun f => ?_) _ ⟨F.f1, F.f4, F.g1, F.g2, F.t1⟩ K
    have q : ones (o.region P) o.k = o.kr := by
      have := f.2; rcases H.kd with kd | kd <;> rw [kd] at this
      · exact this.2.2.2
      · exact this.2.2
    omega
  · have f : o.Fine P := by
      refine ⟨H.fits, ?_⟩
      rcases H.kd with kd | kd <;> rw [kd]
      · exact ⟨H.map, H.l kd, H.r, by omega⟩
      · exact ⟨H.map, H.r, by omega⟩
    obtain ⟨v, hv, e⟩ := st
    refine .jmp (tailstore_ok (c := c) (z := o.k) (f := fun j => if j < c then v j else s.x3 (j - c)) (m := m) (a := o.at A) (H.E.out H.fits) (H.E.outTop H.fits) (g f _ fun D j hj => ?_) ⟨F.f1, F.f4, F.g1, F.g2, F.t1⟩ ax g0 lt
      (fun j hj => ?_) ?_)
    · split
      · exact hv D j ‹_›
      · rw [x3 v e D _ (by omega), show c + (j - c) = j by omega]
    · rw [ite_eq_right (by omega), Nat.add_sub_cancel_left]
    · exact e.trans (put_vals fun x hx => (ite_eq_left hx).symm)
theorem mergepop_ok (H : Merge W A P ops m0 m o) (hk : k < ops.length) (R : Rec m0 (A.ops + 32 * k) o) (g : Did W Q A P ops.length k m o) (b : Fails W Q A P ops.length k m0 o)
    {s : St} (C : Const W A P ops.length k o s) (ax : s.ax = o.at A + c) (g0 : c + s.g 0 = o.k) (lt : s.g 0 < 16) (bx : s.bx = rt A P o c) (st : Stored A P m o c s.m)
    (w : Bits (o.region P) c (s.g 0) s.r10) (w2 : s.r10 < 2 ^ s.g 0)
    (x3 : ∀ v, s.m = put m (o.at A) c v → o.Clear P → ∀ j, j < s.g 0 → s.x3 j = o.val P (inner A m) (c + j)) : Run code W Q (code .mergepop) s := by
  have p2 : 2 ^ s.g 0 < 65536 := show 2 ^ s.g 0 < 2 ^ 16 from Nat.pow_lt_pow_right (by decide) lt
  have e := pop_rest w2 (by omega)
  have mv := moves (a := A.arena + o.r) (l := 0) w (Nat.le_refl _)
  have pi := pop_le (n := s.g 0) (v := s.r10)
  have ol := ones_le (f := o.region P) (n := c); have top := H.E.top; have ar := H.E.arena; have r := H.r
  have bb : s.bx + 16 < 18446744073709551616 := by rw [bx]; unfold rt; unfold Prog.room at r; omega
  refine pop_ok (c' := [.i (.add .q .bx .bx (.r .r11)), .jmp .mergecheck]) (by omega) fun X => ?_
  rw [e]
  x1
  refine .jmp (check_ok H hk R g b (c := c) ?_ ax g0 lt ?_ st x3)
  · exact const C
  · dsimp only; rw [bx, ← g0]; exact mv.1.symm

theorem vvtail_ok (H : Merge W A P ops m0 m o) (k0 : o.kind = 0) (hk : k < ops.length) (R : Rec m0 (A.ops + 32 * k) o) (g : Did W Q A P ops.length k m o) (b : Fails W Q A P ops.length k m0 o)
    {s : St} (L : Loop W A P ops.length k m o c s) (lt : s.g 0 < 16) : Run code W Q (code .vvtail) s := by
  obtain ⟨C, ax, cx, g0, c16, bx, dx, st⟩ := L
  uc; xj h
  · exact check_ok H hk R g b (c := c) (const C) ax g0 lt (by rw [bx, show c = o.k by omega]) st fun _ _ _ j hj => by omega
  · have K := H.kept st (by omega)
    refine rest_ok (c' := ixI 0 ++ (.i (.vop .sub 16 .x2 (.v 25) .x1) :: .i (.neon (.ldm [.x5] .dx 0)) :: .i (.neon (.ldm [.x4] .bx 0)) :: (takeI .x3 .x5 ++ [.jmp .mergepop])))
      H.E K H.mapE cx (by omega) g0 (by omega) lt fun a a2 zf cf lf' ha hb => ?_
    refine ix_ok H.E H.T ?_ ?_ ?_ 0 fun a3 a4 X Y zf cf lf' hX => ?_
    · exact K
    · exact C.di
    · exact C.r8
    dsimp only at hX; rw [Nat.pow_zero, Nat.div_one] at hX
    have rR := H.rdR (w := 16) (c := c) (by omega); have rL := H.rdL (w := 16) (c := c) k0 (by omega); have d := dx k0
    rw [← bx] at rR; rw [← d] at rL
    x1
    xo rL.1
    xo rR.1
    refine take_ok (d := .x3) (l := .x5) (.inr ⟨rfl, rfl⟩) (w := a) (c' := [.jmp .mergepop]) ?_ ?_ fun Z hZ => ?_
    · exact hX
    · exact fun j hj => (ite_eq_left hj).trans (congrArg (· - X j) (C.c25 k0 j))
    · dsimp only at hZ
      refine .jmp (mergepop_ok H hk R g b (c := c) ?_ ax g0 lt bx st hb ha fun v e D j hj => ?_)
      · exact const C
      · dsimp only at hj e ⊢
        rw [hZ j (by omega)]
        exact H.value (N := 16) D hb (by omega) (fun i _ => by rw [bx, e]) (fun _ i _ => by rw [d, e]) (fun k1 => by omega) hj (by omega)
theorem cvtail_ok (H : Merge W A P ops m0 m o) (k1 : o.kind = 1) (hk : k < ops.length) (R : Rec m0 (A.ops + 32 * k) o) (g : Did W Q A P ops.length k m o) (b : Fails W Q A P ops.length k m0 o)
    {s : St} (L : Loop W A P ops.length k m o c s) (lt : s.g 0 < 16) : Run code W Q (code .cvtail) s := by
  obtain ⟨C, ax, cx, g0, c16, bx, dx, st⟩ := L
  uc; xj h
  · exact check_ok H hk R g b (c := c) (const C) ax g0 lt (by rw [bx, show c = o.k by omega]) st fun _ _ _ j hj => by omega
  · have K := H.kept st (by omega)
    refine rest_ok (c' := ixI 0 ++ (.i (.neon (.ldm [.x4] .bx 0)) :: (overI .x3 ++ [.jmp .mergepop])))
      H.E K H.mapE cx (by omega) g0 (by omega) lt fun a a2 zf cf lf' ha hb => ?_
    refine ix_ok H.E H.T ?_ ?_ ?_ 0 fun a3 a4 X Y zf cf lf' hX => ?_
    · exact K
    · exact C.di
    · exact C.r8
    dsimp only at hX; rw [Nat.pow_zero, Nat.div_one] at hX
    have rR := H.rdR (w := 16) (c := c) (by omega)
    rw [← bx] at rR
    xo rR.1
    refine over_ok (d := .x3) (.inr rfl) (w := a) (b := BitVec.ofNat 8 o.p) (c' := [.jmp .mergepop]) ?_ ?_ fun Z hZ => ?_
    · exact hX
    · exact C.c9 k1
    · dsimp only at hZ
      refine .jmp (mergepop_ok H hk R g b (c := c) ?_ ax g0 lt bx st hb ha fun v e D j hj => ?_)
      · exact const C
      · dsimp only at hj e ⊢
        rw [hZ j (by omega)]
        exact H.value (N := 16) D hb (by omega) (fun i _ => by rw [bx, e]) (fun k0 => by omega) (fun _ _ => rfl) hj (by omega)

/-! ### The beginning -/
theorem vv_ok (E : Env W A P ops m0) (T : Tab W m0) (K : Kept W m0 m) (hk : k < ops.length) (R : Rec m0 (A.ops + 32 * k) o) (fits : o.Fits P) (kd : o.kind = 0)
    (g : Did W Q A P ops.length k m o) (b : Fails W Q A P ops.length k m0 o) {s : St} (B : Begun A P ops.length k m o s) : Run code W Q (code .vv) s := by
  obtain ⟨F, ax, g0, cx, r11, r12, hm⟩ := B
  have lt := R.lt; have top := E.top; have f4 := F.f4; have t1 := F.t1; have g2 := F.g2; have ar := E.arena; have gl := E.sep _ _ (T.ro1 255 (by decide)) (by decide)
  have fine : o.Fine P ↔ o.bm + (o.k + 7) / 8 ≤ P.blockLen ∧ o.l + o.k ≤ P.room ∧ o.r + o.k ≤ P.room ∧ ones (o.region P) o.k = o.kr := by
    unfold Op.Fine; rw [kd]; exact ⟨fun h => h.2, fun h => ⟨fits, h⟩⟩
  subst hm
  have d1 := fld E K hk F R.l (by decide) rfl; have d2 := fld E K hk F R.r (by decide) rfl
  have rl : P.room ≤ P.arenaLen := by unfold Prog.room; omega
  uc; x1; x1; x1; xj h
  · exact b (by rw [fine]; omega) _ ⟨F.f1, F.f4, F.g1, F.g2, F.t1⟩ K
  · x1; xr d1.1; rw [d1.2]; xr d2.1; rw [d2.2]
    x1; x1; xj h2
    · exact b (by rw [fine]; omega) _ ⟨F.f1, F.f4, F.g1, F.g2, F.t1⟩ K
    · x1; x1; x1; xj h3
      · exact b (by rw [fine]; omega) _ ⟨F.f1, F.f4, F.g1, F.g2, F.t1⟩ K
      · have H : Merge W A P ops m0 s.m o := ⟨⟨E, K, fits, .inl kd, by omega, by omega, fun _ => by omega, by omega⟩, T⟩
        x1; x1; x1; x1; x1; x1
        refine .jmp (vvloop64_ok H (k := k) kd (fun c u L z => vvloop16_ok H kd (fun c u L z => vvtail_ok H kd hk R g b L z) _ rfl L) o.k (c := 0) g0
          ⟨⟨⟨F.f1, F.f4, F.g1, F.g2, F.t1⟩, rfl, rfl, rfl, ?_, fun _ _ => rfl, fun k1 => by omega⟩, by exact ax, ?_, ?_, rfl, ?_, fun _ => ?_, .zero⟩)
        · dsimp only; omega
        · dsimp only; omega
        · dsimp only; omega
        · dsimp only; unfold rt; rw [ones]; omega
        · dsimp only; unfold lf; omega
theorem cv_ok (E : Env W A P ops m0) (T : Tab W m0) (K : Kept W m0 m) (hk : k < ops.length) (R : Rec m0 (A.ops + 32 * k) o) (fits : o.Fits P) (kd : o.kind = 1)
    (g : Did W Q A P ops.length k m o) (b : Fails W Q A P ops.length k m0 o) {s : St} (B : Begun A P ops.length k m o s) : Run code W Q (code .cv) s := by
  obtain ⟨F, ax, g0, cx, r11, r12, hm⟩ := B
  have lt := R.lt; have top := E.top; have f4 := F.f4; have t1 := F.t1; have g2 := F.g2; have ar := E.arena; have gl := E.sep _ _ (T.ro1 255 (by decide)) (by decide)
  have fine : o.Fine P ↔ o.bm + (o.k + 7) / 8 ≤ P.blockLen ∧ o.r + o.k ≤ P.room ∧ ones (o.region P) o.k = o.kr := by
    unfold Op.Fine; rw [kd]; exact ⟨fun h => h.2, fun h => ⟨fits, h⟩⟩
  subst hm
  have d1 := fld E K hk F R.r (by decide) rfl; have d2 := fld E K hk F R.p (by decide) rfl
  have rl : P.room ≤ P.arenaLen := by unfold Prog.room; omega
  uc; x1; x1; x1; xj h
  · exact b (by rw [fine]; omega) _ ⟨F.f1, F.f4, F.g1, F.g2, F.t1⟩ K
  · x1; xr d1.1; rw [d1.2]
    x1; x1; xj h2
    · exact b (by rw [fine]; omega) _ ⟨F.f1, F.f4, F.g1, F.g2, F.t1⟩ K
    · have H : Merge W A P ops m0 s.m o := ⟨⟨E, K, fits, .inr kd, by omega, by omega, fun _ => by omega, by omega⟩, T⟩
      x1; x1; x1; x1; x1
      xr d2.1; rw [d2.2]
      xo trivial
      refine .jmp (cvloop64_ok H (k := k) kd (fun c u L z => cvloop16_ok H kd (fun c u L z => cvtail_ok H kd hk R g b L z) _ rfl L) o.k (c := 0) g0
        ⟨⟨⟨F.f1, F.f4, F.g1, F.g2, F.t1⟩, rfl, rfl, rfl, ?_, fun _ => by omega, fun _ j => ?_⟩, by exact ax, ?_, ?_, rfl, ?_, fun _ => by omega, .zero⟩)
      · dsimp only; omega
      · simp [byteOf, Nat.mod_one]
      · dsimp only; omega
      · dsimp only; omega
      · dsimp only; unfold rt; rw [ones]; omega
end Minlz.Huffman.ARM64
