import Minlz.Simd.AVX512.Streams
/-! The rest of a batch: the symbols, where the raw bits begin, and the offsets of up to four groups of 16 operations. -/
namespace Minlz.Simd.AVX512
open Minlz.Asm Minlz.AMD64
set_option maxHeartbeats 1000000
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {m0 : Nat → Byte} {Q : St → Prop} {code : Lab → List (Ln Lab)} {c' : List (Ln Lab)} {fl en : Bool} {dl : Rs} {b : Bat} {n : Nat}

/-! ### States that differ in scratch registers -/
section
variable {s : St} {a b c1 a' b' c2 : Nat} {zf cf lf zf' cf' lf' : Option Bool} {zs zs' : Zs}
theorem scr_scr : scr dl (scr dl s a b c1 zf cf lf zs) a' b' c2 zf' cf' lf' zs' = scr dl s a' b' c2 zf' cf' lf' zs' := by cases dl <;> rfl
theorem scr_g : (scr dl s a b c1 zf cf lf zs).g = s.g := by cases dl <;> rfl
theorem scr_m : (scr dl s a b c1 zf cf lf zs).m = s.m := by cases dl <;> rfl
theorem scr_ax : (scr dl s a b c1 zf cf lf zs).ax = s.ax := by cases dl <;> rfl
theorem scr_setg {j : Fin 16} {x : Nat} : scr dl (setg (scr dl s a b c1 zf cf lf zs) j x) a' b' c2 zf' cf' lf' zs' = scr dl (setg s j x) a' b' c2 zf' cf' lf' zs' := by cases dl <;> rfl
end
/-- Registers that hold no constant. -/
theorem Const.setz {z : Zs} (h : Const fl z.z) {d : Fin 32} {x : BitVec 512} (hd : 13 ≤ d.val ∧ (fl = true → d.val ≠ 14)) : Const fl (z.setz d x).z := h.of fun r a b => by
  refine ite_eq_right fun e => ?_
  subst e; rcases b with b | ⟨b, b'⟩
  · omega
  · exact hd.2 b b'
theorem Got.all {a0 : Nat → Byte} {g : Nat} {zs : Zs} (h : Got fl en b n a0 g zs) (ok : b.Ok n) (hn : n ≤ 16 * g) (hg : g ≤ 4) : Got fl en b n a0 4 zs := by
  obtain ⟨h1, h2, h3, h5, h4, h6⟩ := h
  have e : min (16 * g) n = min (16 * 4) n := by omega
  rw [← ok.off, e, ok.off] at h1; rw [e] at h2 h3 h5; exact ⟨h1, h2, h3, h5, h4, h6⟩

/-- A group after the first, if there are operations for it. -/
def nextI (dl : Rs) (fl en : Bool) (g : Nat) : List (Ln Lab) := .i (.cmp .q .ax (.i (16 * g))) :: .jcc .be .exec :: .i (.avx (.kshr 1 2 (16 * g))) :: groupI dl fl en g
theorem next_ok {R nr g : Nat} {a0 : Nat → Byte} {s : St} (P : Pre b n R nr W s.m) (h4 : s.g 4 = R) (h5 : s.g 5 = nr) (hx : s.ax = n) (hg : 1 ≤ g ∧ g < 4) (harr : room en ≤ 8 * W.arr)
    (ex : ∀ a b' c1 zf cf lf zs, Const fl zs.z → Got fl en b n a0 4 zs → Asm.Run code W Q (code .exec) (scr dl s a b' c1 zf cf lf zs))
    (next : ∀ a b' c1 zf cf lf zs, Const fl zs.z → (g < 3 → Src fl en b zs) → Got fl en b n a0 (g + 1) zs → Asm.Run code W Q c' (scr dl s a b' c1 zf cf lf zs))
    {a b' c1 zf cf lf zs} (C : Const fl zs.z) (S : Src fl en b zs) (G : Got fl en b n a0 g zs) : Asm.Run code W Q (nextI dl fl en g ++ c') (scr dl s a b' c1 zf cf lf zs) := by
  have go' : ∀ zf cf lf zs', zs' = zs.setk 1 (zs.k 2 >>> (16 * g)) → Asm.Run code W Q (groupI dl fl en g ++ c') (scr dl s a b' c1 zf cf lf zs') := by
    intro zf cf lf zs' h
    have e : (scr dl s a b' c1 zf cf lf zs').zs = zs' := scr_zs
    have ez : zs'.z = zs.z := by rw [h]; rfl
    have ea : zs'.a = zs.a := by rw [h]; rfl
    have e2 : ∀ r, r ≠ 1 → zs'.k r = zs.k r := fun r hr => by rw [h]; exact ite_eq_right hr
    have e1 : zs'.k 1 = zs.k 2 >>> (16 * g) := by rw [h]; rfl
    refine group_ok (by rw [scr_m]; exact P) (by rw [scr_g]; exact h4) (by rw [scr_g]; exact h5) hg.2 (by rw [e, ez]; exact C) (by rw [e]; exact S.of (fun r _ => by rw [ez]) e2)
      (a0 := a0) (by rw [e]; exact ⟨by rw [ez]; exact G.last, by rw [ez]; exact G.most, by rw [ea]; exact G.arr, by rw [ea]; exact G.nums, by rw [ea]; exact G.rest, by rw [e2 3 (by decide)]; exact G.ents⟩) (fun i hi => ?_) harr fun a b' c1 zf cf lf zs C S G => ?_
    · rw [e, ite_eq_right (by omega), e1, BitVec.getLsbD_ushiftRight]; exact S.mask _ (by omega)
    · rw [scr_scr]; exact next _ _ _ _ _ _ _ C S G
  have p64 := P.n64
  simp only [nextI, List.cons_append]
  revert ex go'
  cases dl <;>
  · intro ex go'
    z1
    by_cases h : n ≤ 16 * g
    · refine .taken ?_ (ex _ _ _ _ _ _ _ C (G.all P.ok h (by omega)))
      simp only [holds, Option.bind_some, Option.map_some, Option.some.injEq, Bool.or_eq_true, decide_eq_true_eq]; omega
    · refine .not ?_ (Run.i trivial (go' _ _ _ _ rfl))
      simp only [holds, Option.bind_some, Option.map_some, Option.some.injEq, Bool.or_eq_false_iff, decide_eq_false_iff_not]; omega

/-- All of them. -/
def groupsI (dl : Rs) (fl en : Bool) : List (Ln Lab) := groupI dl fl en 0 ++ (nextI dl fl en 1 ++ (nextI dl fl en 2 ++ (nextI dl fl en 3 ++ [.jmp .exec])))
theorem groups_ok {R nr : Nat} {a0 : Nat → Byte} {s : St} (P : Pre b n R nr W s.m) (h4 : s.g 4 = R) (h5 : s.g 5 = nr) (hx : s.ax = n) (harr : room en ≤ 8 * W.arr)
    (ex : ∀ a b' c1 zf cf lf zs, Const fl zs.z → Got fl en b n a0 4 zs → Asm.Run code W Q (code .exec) (scr dl s a b' c1 zf cf lf zs))
    {a b' c1 zf cf lf zs} (C : Const fl zs.z) (S : Src fl en b zs) (hl : ∀ i, i < 16 → el 32 (zs.z 0) i = BitVec.ofNat 32 b.last) (hv : zs.z (v fl 17) = zs.z 0) (ha : zs.a = a0) :
    Asm.Run code W Q (groupsI dl fl en) (scr dl s a b' c1 zf cf lf zs) := by
  have p64 := P.n64
  unfold groupsI
  refine group_ok (a0 := a0) (by rw [scr_m]; exact P) (by rw [scr_g]; exact h4) (by rw [scr_g]; exact h5) (by decide) (by rw [scr_zs]; exact C) (by rw [scr_zs]; exact S)
    (by rw [scr_zs]; exact ⟨fun i hi => by rw [hl i hi]; rfl, fun i hi => ⟨0, by decide, by
        rw [show i = 0 by omega, hv, hl 0 (by decide), BitVec.toNat_ofNat]; exact Nat.le_of_eq (Nat.mod_eq_of_lt (P.small 0)).symm⟩, fun i hi => by omega, fun _ i hi => by omega, fun x _ _ => by rw [ha], S.ents⟩)
    (fun i hi => by rw [scr_zs, Nat.mul_zero, Nat.zero_add]; exact S.mask _ (by omega)) harr fun a b' c1 zf cf lf zs C S G => ?_
  rw [scr_scr]
  refine next_ok P h4 h5 hx (by decide) harr ex (fun a b' c1 zf cf lf zs C S G => ?_) C (S (by decide)) G
  refine next_ok P h4 h5 hx (by decide) harr ex (fun a b' c1 zf cf lf zs C S G => ?_) C (S (by decide)) G
  refine next_ok P h4 h5 hx (by decide) harr ex (fun a b' c1 zf cf lf zs C S G => ?_) C (S (by decide)) G
  exact .jmp (ex _ _ _ _ _ _ _ C G)
end Minlz.Simd.AVX512
