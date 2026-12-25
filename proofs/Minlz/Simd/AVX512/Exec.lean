import Minlz.Simd.AVX512.Batched
/-! Which of its two loops copies a batch: if no offset is larger than what is there before the batch, none has to be clamped. -/
namespace Minlz.Simd.AVX512
open Minlz.Asm Minlz.AMD64
set_option maxHeartbeats 1000000
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {m0 : Nat → Byte} {Q : St → Prop} {c : Chunk} {N k n nr : Nat} {p : Pos} {f d : Bool} {e : Esc} {ρ : Bool}

/-! ### The largest of 16 numbers -/
theorem el_low {len w i : Nat} {x : BitVec 512} (h : w * i + w ≤ len) (h' : len ≤ 512) : el w (low len x) i = el w x i := by
  apply BitVec.eq_of_getLsbD_eq; intro j hj
  simp only [el, low, BitVec.getLsbD_extractLsb', BitVec.getLsbD_setWidth, hj, show w * i + j < 512 by omega, show w * i + j < len by omega, decide_true, Bool.true_and]
theorem max_low {x y : BitVec 512} {len i : Nat} (h : 32 * i + 32 ≤ len) (h' : len ≤ 512) :
    (el 32 x i).toNat ≤ (el 32 (bin .maxud len x y) i).toNat ∧ (el 32 y i).toNat ≤ (el 32 (bin .maxud len x y) i).toNat := by
  have e : el 32 (bin .maxud len x y) i = el 32 (bin .maxud 512 x y) i := by rw [bin, bin, el_low h h', el_low (by omega) (by decide)]
  rw [e, el_maxud (by omega)]; split <;> omega
theorem el_part {x : BitVec 512} {len i g : Nat} (h : 32 * i + 32 ≤ len) (h' : len ≤ 512) (e : len = 32 * g) : el 32 ((el len x 1).setWidth 512) i = el 32 x (g + i) := by
  subst e
  apply BitVec.eq_of_getLsbD_eq; intro j hj
  simp only [el, BitVec.getLsbD_extractLsb', BitVec.getLsbD_setWidth, hj, show 32 * i + j < 512 by omega, show 32 * i + j < 32 * g by omega, decide_true, Bool.true_and]; congr 1; omega
def maxI (fl : Bool) : List V :=
  [⟨.extract 256 1, 13, v fl 17, 0, 0⟩, ⟨.bin .maxud 256, 13, v fl 17, 13, 0⟩, ⟨.extract 128 1, vl fl, 13, 0, 0⟩, ⟨.bin .maxud 128, vl fl, 13, vl fl, 0⟩, ⟨.shufd 78, 13, vl fl, 0, 0⟩,
   ⟨.bin .maxud 128, vl fl, vl fl, 13, 0⟩, ⟨.shufd 177, 13, vl fl, 0, 0⟩, ⟨.bin .maxud 128, vl fl, vl fl, 13, 0⟩]
theorem max_ok {fl : Bool} {z : Zs} {l : Nat} (hl : l < 16) : (el 32 (z.z (v fl 17)) l).toNat ≤ (el 32 ((runs (maxI fl) z).z (vl fl)) 0).toNat := by
  have key : ∀ O : Ops, let y := O.bin .maxud 256 (z.z (v fl 17)) (O.extract 256 1 (z.z (v fl 17))); let w := O.bin .maxud 128 y (O.extract 128 1 y); let u := O.bin .maxud 128 w (O.shufd 78 w)
      (runsO O (maxI fl) z).z (vl fl) = O.bin .maxud 128 u (O.shufd 177 u) := by intro O; cases fl <;> rfl
  have key := key std
  names at key
  rw [show runsO std (maxI fl) z = runs (maxI fl) z from rfl] at key
  rw [key]; clear key
  generalize z.z (v fl 17) = x
  generalize hy : bin .maxud 256 x _ = y
  generalize hw : bin .maxud 128 y _ = w
  generalize hu : bin .maxud 128 w _ = u
  have s78 : ∀ i, i < 2 → el 32 (AMD64.shufd 78 w) i = el 32 w (2 + i) := fun i hi => by
    rw [AMD64.shufd, el_els (by decide) (by decide) (by omega)]; congr 1; exact (by decide : ∀ i : Fin 2, (78 : BitVec 8).toNat / 4 ^ i.val % 4 = 2 + i.val) ⟨i, hi⟩
  have s177 : el 32 (AMD64.shufd 177 u) 0 = el 32 u 1 := by rw [AMD64.shufd, el_els (by decide) (by decide) (by omega)]; rfl
  have a1 : ∀ i, i < 8 → (el 32 x i).toNat ≤ (el 32 y i).toNat ∧ (el 32 x (8 + i)).toNat ≤ (el 32 y i).toNat := fun i hi => by
    have := max_low (x := x) (y := (el 256 x 1).setWidth 512) (len := 256) (i := i) (by omega) (by decide)
    rwa [hy, el_part (g := 8) (by omega) (by decide) rfl] at this
  have a2 : ∀ i, i < 4 → (el 32 y i).toNat ≤ (el 32 w i).toNat ∧ (el 32 y (4 + i)).toNat ≤ (el 32 w i).toNat := fun i hi => by
    have := max_low (x := y) (y := (el 128 y 1).setWidth 512) (len := 128) (i := i) (by omega) (by decide)
    rwa [hw, el_part (g := 4) (by omega) (by decide) rfl] at this
  have a3 : ∀ i, i < 2 → (el 32 w i).toNat ≤ (el 32 u i).toNat ∧ (el 32 w (2 + i)).toNat ≤ (el 32 u i).toNat := fun i hi => by
    have := max_low (x := w) (y := AMD64.shufd 78 w) (len := 128) (i := i) (by omega) (by decide)
    rwa [hu, s78 i hi] at this
  have a4 := max_low (x := u) (y := AMD64.shufd 177 u) (len := 128) (i := 0) (by decide) (by decide)
  rw [s177] at a4
  -- Lane `l` goes to `l % 8`, then `l % 4`, then `l % 2`.
  have b1 : (el 32 x l).toNat ≤ (el 32 y (l % 8)).toNat := by
    have := a1 (l % 8) (by omega)
    by_cases h : l < 8
    · rw [show l % 8 = l by omega] at this ⊢; exact this.1
    · rw [show 8 + l % 8 = l by omega] at this; exact this.2
  have b2 : (el 32 y (l % 8)).toNat ≤ (el 32 w (l % 4)).toNat := by
    have := a2 (l % 4) (by omega)
    by_cases h : l % 8 < 4
    · rw [show l % 8 = l % 4 by omega]; exact this.1
    · rw [show l % 8 = 4 + l % 4 by omega]; exact this.2
  have b3 : (el 32 w (l % 4)).toNat ≤ (el 32 u (l % 2)).toNat := by
    have := a3 (l % 2) (by omega)
    by_cases h : l % 4 < 2
    · rw [show l % 4 = l % 2 by omega]; exact this.1
    · rw [show l % 4 = 2 + l % 2 by omega]; exact this.2
  have b4 : (el 32 u (l % 2)).toNat ≤ (el 32 (bin .maxud 128 u (AMD64.shufd 177 u)) 0).toNat := by
    by_cases h : l % 2 = 0
    · rw [h]; exact a4.1
    · rw [show l % 2 = 1 by omega]; exact a4.2
  omega

/-! ### The copies -/
/-- The register with the number of the operation in the batch. -/
@[reducible] def ix (dl : Bool) (s : St) : Nat := match dl with | true => s.r8 | false => s.si
/-- Before operation `i` of a batch of `n` from `k` on, which begins at `p`: the registers, the slots for the next batch, and the arrays. -/
structure Copy (mn fl dl : Bool) (W : World) (A : Adrs) (c : Chunk) (N k n : Nat) (p : Pos) (nr i : Nat) (s : St) : Prop where
  ax : s.ax = n
  bx : s.bx = A.tok + k
  cx : s.cx = W.lo
  dx : s.dx = A.lit + (go c k i p).lit
  di : s.di = (go c k i p).len
  ix : ix dl s = i
  si : dl = true → s.si = (go c k i p).last
  f4 : s.f4 = A.tok + N
  g0 : s.g 0 = (go c k n p).bit
  g2 : s.g 2 = A.ll + (go c k n p).ll
  g3 : s.g 3 = A.sym + (go c k n p).sym
  g4 : s.g 4 = A.raw
  g5 : s.g 5 = nr
  rt : s.rt = A.esc + (go c k (if mn then n else i) p).esc
  const : Const fl s.zs.z
  last : ∀ i, i < 16 → el 32 (s.zs.z 0) i = BitVec.ofNat 32 (go c k n p).last
  arr : ∀ i, i < n → le s.zs.a (64 + 4 * i) 4 = offv fl c k p i
  lens : Lens mn c k n p s.zs.a
/-- The first block of the loop that clamps, or of the one that does not. -/
@[reducible] def loopl (cl : Bool) : Lab := if cl then .c_loop else .loop
def execI (d fl : Bool) : List (Ln Lab) := (maxI fl).map V.ln ++ [.i (.avx (.low 4 (rg d 1) (vl fl))), .i (.cmp .q (rg d 1) (.r .di)), .jcc .a .execc, .i (.zero .q (rg d 1)), .jmp .loop]
theorem code_exec : ∀ (ρ : Bool) (f d : Bool) (e : Esc), code ρ f d e .exec = execI d (fla f d) ∧ code ρ f d e .execc = [.i (.zero .q (rg d 1)), .jmp .c_loop] := by
  intro ρ f d e; cases ρ <;> cases e <;> cases f <;> cases d <;> exact ⟨rfl, rfl⟩
theorem exec_ok {s0 s : St} (B : Batched (many e) (fla f d) d A c N k n p nr s0 s) (n64 : n ≤ 64) (cx : s0.cx = W.lo) (dx : s0.dx = A.lit + p.lit) (di : s0.di = p.len) (si : d = true → s0.si = p.last)
    (next : ∀ cl t, Copy (many e) (fla f d) d W A c N k n p nr 0 t → t.m = s0.m → (cl = false → ∀ i, i ≤ n → (go c k i p).last ≤ p.len) → Asm.Run (code ρ f d e) W Q (code ρ f d e (loopl cl)) t) :
    Asm.Run (code ρ f d e) W Q (code ρ f d e .exec) s := by
  obtain ⟨b1, b2, b3, b4, b5, b6, b7, b8, b9, b10, b11, b12, b13, b14, C, G, L⟩ := B
  rw [(code_exec ρ f d e).1]
  generalize fla f d = fl at *
  unfold execI
  refine vs_ok _ ?_
  have hm : ∀ i, i ≤ n → (go c k i p).last ≤ ((runs (maxI fl) s.zs).z (vl fl)).toNat % 256 ^ 4 := fun i hi => by
    obtain ⟨l, hl, h⟩ := G.most i (by omega)
    have := max_ok (fl := fl) (z := s.zs) hl
    rw [el_nat (w := 32) (i := 0)] at this; simp only [Nat.mul_zero, Nat.pow_zero, Nat.div_one] at this
    exact Nat.le_trans h this
  have K := fun r h => runs_keep (K := fun r => decide (r = 0) || (decide (1 ≤ r.val) && (decide (r.val < 13) || (fl && decide (r.val = 14))))) (l := maxI fl) (z := s.zs) (r := r) (by cases fl <;> rfl) h
  have ⟨kk, ka⟩ := runs_ka (maxI fl) s.zs
  generalize runs (maxI fl) s.zs = z at *
  have hl : ∀ i, i < 16 → el 32 (z.z 0) i = BitVec.ofNat 32 (go c k n p).last := fun i hi => by rw [K 0 rfl, G.last i hi, show min (16 * 4) n = n by omega]
  have C' : Const fl z.z := C.of fun r h1 h2 => K r (by simp [h1, h2])
  have mk : ∀ cl t, t = { s with si := t.si, r8 := t.r8, zf := t.zf, cf := t.cf, lf := t.lf, zs := z } → ix d t = 0 → (d = true → t.si = s.si) →
      (cl = false → (z.z (vl fl)).toNat % 256 ^ 4 ≤ s.di) → Asm.Run (code ρ f d e) W Q (code ρ f d e (loopl cl)) t := by
    intro cl t ht h0 hs hc
    refine next cl t ⟨by rw [ht]; exact b1, by rw [ht]; exact b2, by rw [ht]; exact b3.trans cx, by rw [ht]; exact b4.trans dx, by rw [ht]; exact b5.trans di, h0, fun h => (hs h).trans ((b6 h).trans (si h)),
      by rw [ht]; exact b7, by rw [ht]; exact b8, by rw [ht]; exact b9, by rw [ht]; exact b10, by rw [ht]; exact b11, by rw [ht]; exact b12, ?_, by rw [ht]; exact C', by rw [ht]; exact hl,
      by rw [ht]; show ∀ i, i < n → le z.a _ 4 = _; rw [ka]; exact fun i hi => G.arr i (by omega), by rw [ht]; show Lens _ _ _ _ _ z.a; rw [ka]; exact L⟩ (by rw [ht]; exact b14) (fun h i hi => ?_)
    · rw [ht]; refine b13.trans ?_; cases many e <;> rfl
    · have := hm i hi; have := hc h; omega
  revert mk
  cases d <;>
  · intro mk
    simp only [rg]
    z1; z1; xj h
    · rw [(code_exec ρ _ _ _).2]
      simp only [rg]
      z1
      exact .jmp (mk true _ rfl rfl (fun h => by first | rfl | cases h) (fun h => by cases h))
    · z1
      exact .jmp (mk false _ rfl rfl (fun h => by first | rfl | cases h) (fun _ => by omega))
end Minlz.Simd.AVX512
