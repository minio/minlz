import Minlz.TCB.Go.Simd
import Minlz.Go.Simd.Kept
import Minlz.Go.Simd.Words
import Minlz.AMD64.Count
import Minlz.ARM64.Count
/-! # The functions that count, as Go calls them

go2lean assumes the contracts of `simdCountTok` to `simdCountEsc`. Here they are proved, from what is proved of the assembly and what is **trusted** in their place: that a
call in Go is a run of the machine code (`simdCountTok.IsAsm` and the others), and how Go keeps a chunk in memory (`Rec`). -/
open Go2Lean Std.WP
open VG (Mem Addr)
open Minlz (Cpu)

namespace Minlz
open Simd (Part)
open Simd.Count
theorem CountRan.done {g : Part} {c b : Addr} {len : Nat} {m m' : Mem} (r : CountRan g c b len m m') : Record.Done g m m' c b len := by
  cases r with
  | avx2 p s e => exact (e _ (AMD64.simdCount_vg _ _ _ _ _ p s)).1
  | avx512 p s e => exact (e _ (AMD64.simdCountAVX512_vg _ _ _ _ _ p s)).1
  | neon p s e => exact (e _ (ARM64.simdCount_vg _ _ _ _ _ p s)).1
end Minlz

namespace minlz
open Minlz.Simd (Part Tally total one TokOk LLOk SymOk)
open Minlz.Simd.Count.Record (nums nums_eq)
/-! ### The counts -/
section
variable {f : Nat → Minlz.Block.Byte} {s : Slice UInt8} {n : Nat}
theorem total_eq (g : Nat → Nat) (h : ∀ i, i < n → f i = (s.data[i]!).toBitVec) : total g f n = ((List.range n).map fun k => g (s.data[k]!).toNat).sum := by
  induction n with
  | zero => rfl
  | succ n ih => rw [total, ih fun i hi => h i (by omega), h n (by omega), List.range_succ]; simp
theorem count_eq (q : Nat → Bool) (h : ∀ i, i < n → f i = (s.data[i]!).toBitVec) : total (one q) f n = (List.range n).countP fun k => q (s.data[k]!).toNat := by
  induction n with
  | zero => rfl
  | succ n ih => rw [total, ih fun i hi => h i (by omega), h n (by omega), countP_succ]; rfl
theorem total_le {g : Nat → Nat} {b : Nat} (hg : ∀ x, x < 256 → g x ≤ b) : total g f n ≤ b * n := by
  induction n with
  | zero => simp [total]
  | succ n ih => have := hg _ (f n).isLt; rw [total, Nat.mul_succ]; omega
theorem sum_cast (f : Nat → Nat) (L : List Nat) : (((L.map f).sum : Nat) : Int) = (L.map fun k => (f k : Int)).sum := by induction L with
  | nil => rfl
  | cons a L ih => simp [ih]
theorem one_le (q : Nat → Bool) : ∀ x, x < 256 → one q x ≤ 1 := fun x _ => by unfold one; split <;> omega
end
/-! ### The contracts -/
section
variable {d d' : simdChunk}
/-- What a call leaves, with everything that the contracts say in terms of the chunks. -/
theorem CountsBy.does {g : Part} {f : Option simdChunk → GoM (Option simdChunk)} (h : CountsBy g f) (ft : Fits d) : ∃ d', f (some d) = .ok (some d') ∧
    ((d'.tok = d.tok ∧ d'.ll = d.ll ∧ d'.offc = d.offc ∧ d'.esc = d.esc ∧ d'.raw = d.raw ∧ d'.delta = d.delta ∧ d'.flat = d.flat) ∧ (∀ k ∈ fields, k ∉ g.sets → d'.num k = d.num k) ∧
      ((∀ k ∈ [232, 240, 248, 256], d'.num k = d.num k) → d'.cut = d.cut)) ∧
    ∃ (F : Nat → Minlz.Block.Byte) (r r' : Nat → Nat), (∀ i, i < (d.of g).data.size → F i = ((d.of g).data[i]!).toBitVec) ∧ (∀ k ∈ fields, r k = (d.num k).toBitVec.toNat) ∧
      (∀ k ∈ fields, r' k = (d'.num k).toBitVec.toNat) ∧ r 8 = d.tok.data.size ∧
      if (g = .tok ∨ r 224 = g.before) ∧ r g.need ≤ (d.of g).data.size then Tally F (r g.need) r r' g else r' 224 = 0 := by
  obtain ⟨p, m, m', d', ran, r, e, r'⟩ := h d ft
  have D := ran.done
  refine ⟨d', e, ?_, fun i => m (p.of g + BitVec.ofNat 64 i), nums m p.c, nums m' p.c, fun i hi => ?_, r.num, r'.num, r.tok.len, D.counts⟩
  · have o : Only m m' p d g.sets := fun a _ => D.frame a
    have q := r.eq r' o (by cases g <;> decide)
    exact ⟨q.1, q.2, cut_eq r r'⟩
  · cases g <;> first | exact r.tok.bytes i hi | exact r.ll.bytes i hi | exact r.offc.bytes i hi | exact r.esc.bytes i hi
theorem ran_triple {f : Option simdChunk → GoM (Option simdChunk)} {Q : Option simdChunk → Prop} (h : ∃ d', f (some d) = .ok (some d') ∧ Q (some d')) : ⦃ some d ≠ none ⦄ f (some d) ⦃ fun c => Q c ⦄ := by
  obtain ⟨d', e, q⟩ := h
  exact Go2Lean.Std.triple_of fun _ => ⟨_, e, q⟩
/-- The contract of `simdCountTok`, for every chunk that Go can have in memory. -/
theorem simdCountTok.contract (h : simdCountTok.IsAsm) (ft : Fits d) : ⦃ some d ≠ none ⦄ simdCountTok (some d) ⦃ fun c => ranTok c (some d) ⦄ := by
  obtain ⟨d', e, ⟨⟨s1, s2, s3, s4, s5, s6, s7⟩, nk, ck⟩, F, r, r', hF, hr, hr', r8, T⟩ := CountsBy.does h ft
  have z : d.tok.data.size ≤ 2 ^ 40 := ft.2 _ (by simp)
  refine ran_triple ⟨d', e, d', d, rfl, rfl, ?_, ?_⟩
  · have n120 : d'.nLL = d.nLL := nk 120 (by decide) (by decide)
    have n128 : d'.nOff = d.nOff := nk 128 (by decide) (by decide)
    have n136 : d'.nEsc = d.nEsc := nk 136 (by decide) (by decide)
    have n144 : d'.bits = d.bits := nk 144 (by decide) (by decide)
    have n192 : d'.cLLEsc = d.cLLEsc := nk 192 (by decide) (by decide)
    have n200 : d'.cSumLL = d.cSumLL := nk 200 (by decide) (by decide)
    have n208 : d'.cSumEsc = d.cSumEsc := nk 208 (by decide) (by decide)
    have n216 : d'.cBits = d.cBits := nk 216 (by decide) (by decide)
    have c := ck fun k hk => nk k (by revert k; decide) (by revert k; decide)
    rw [← s1, ← s2, ← s3, ← s4, ← s5, ← s6, ← s7, ← n120, ← n128, ← n136, ← n144, ← n192, ← n200, ← n208, ← n216, ← c]
  · rw [ite_eq_left ⟨.inl rfl, by rw [show Part.tok.need = 8 from rfl, r8]; exact Nat.le_refl _⟩, show Part.tok.need = 8 from rfl, r8] at T
    obtain ⟨t1, t2, t3, t4, t5⟩ := T
    simp only [simdChunk.of] at hF
    rw [hr' _ (by decide)] at t1 t2 t3 t4 t5
    by_cases ok : TokOk F d.tok.data.size
    · refine .inr ⟨?_, ?_, ?_, ?_, ?_, ?_⟩
      · rw [ite_eq_left ok] at t5; exact num_eq t5
      · rw [s1]; intro k hk; have a := ok k hk; rw [hF k hk] at a; exact Nat.lt_succ_of_le a
      · rw [s1]; refine (to_int t1.symm (by have := total_le (n := d.tok.data.size) (f := F) (show ∀ x, x < 256 → x / 4 ≤ 64 by omega); omega)).trans ?_
        rw [matchIn, nat_len, total_eq _ hF]
        refine congrArg _ (congrArg _ (List.map_congr_left fun k hk => ?_))
        have a := ok k (List.mem_range.1 hk); rw [hF k (List.mem_range.1 hk)] at a
        exact (ite_eq_left (Nat.lt_succ_of_le a)).symm
      · rw [s1]; refine (to_int t2.symm (by have := total_le (n := d.tok.data.size) (f := F) (one_le (· / 2 % 2 = 1)); omega)).trans ?_
        rw [litsIn, nat_len, count_eq _ hF]
      · rw [s1]; refine (to_int t3.symm (by have := total_le (n := d.tok.data.size) (f := F) (one_le (· % 2 = 0)); omega)).trans ?_
        rw [offsIn, nat_len, count_eq _ hF]
        refine congrArg _ (List.countP_congr fun k hk => ?_)
        have a := ok k (List.mem_range.1 hk); rw [hF k (List.mem_range.1 hk)] at a
        have a : (d.tok.data[k]!).toNat ≤ 135 := a
        simp only [decide_eq_true_eq]; omega
      · rw [s1]; have t4 := t4 ok; refine (to_int t4.symm (by have := total_le (n := d.tok.data.size) (f := F) (one_le (· / 4 = 33)); omega)).trans ?_
        rw [escsIn, nat_len, count_eq _ hF]
    · rw [ite_eq_right ok] at t5; exact .inl (num_eq t5)
/-- The contract of `simdCountLL`. -/
theorem simdCountLL.contract (h : simdCountLL.IsAsm) (ft : Fits d) : ⦃ some d ≠ none ⦄ simdCountLL (some d) ⦃ fun c => ranLL c (some d) ⦄ := by
  obtain ⟨d', e, ⟨⟨s1, s2, s3, s4, s5, s6, s7⟩, nk, ck⟩, F, r, r', hF, hr, hr', -, T⟩ := CountsBy.does h ft
  have z : d.ll.data.size ≤ 2 ^ 40 := ft.2 _ (by simp)
  have k1 : d'.cLit = d.cLit := nk 168 (by decide) (by decide)
  refine ran_triple ⟨d', e, d', d, rfl, rfl, ?_, ?_⟩
  · have n120 : d'.nLL = d.nLL := nk 120 (by decide) (by decide)
    have n128 : d'.nOff = d.nOff := nk 128 (by decide) (by decide)
    have n136 : d'.nEsc = d.nEsc := nk 136 (by decide) (by decide)
    have n144 : d'.bits = d.bits := nk 144 (by decide) (by decide)
    have n160 : d'.cOut = d.cOut := nk 160 (by decide) (by decide)
    have n176 : d'.cOff = d.cOff := nk 176 (by decide) (by decide)
    have n208 : d'.cSumEsc = d.cSumEsc := nk 208 (by decide) (by decide)
    have n216 : d'.cBits = d.cBits := nk 216 (by decide) (by decide)
    have c := ck fun k hk => nk k (by revert k; decide) (by revert k; decide)
    rw [← s1, ← s2, ← s3, ← s4, ← s5, ← s6, ← s7, ← n120, ← n128, ← n136, ← n144, ← n160, ← n176, ← n208, ← n216, ← k1, ← c]
  · simp only [simdChunk.of, show Part.ll.need = 168 from rfl, show Part.ll.before = 1 from rfl, reduceCtorEq, false_or, hr 224 (by decide), hr 168 (by decide)] at T hF
    split at T
    · next g =>
      obtain ⟨t1, t2, t3, t4⟩ := T
      rw [hr' _ (by decide)] at t1 t2 t3 t4
      rw [hr 184 (by decide)] at t3
      simp only [simdChunk.num] at t1 t2 t3 t4 g
      have hF := fun i (hi : i < d.cLit.toBitVec.toNat) => hF i (by omega)
      have c : d.cLit.toInt = d.cLit.toBitVec.toNat := to_int rfl (by omega)
      have b2 := total_le (n := d.cLit.toBitVec.toNat) (f := F) (one_le (· = 33))
      by_cases ok : LLOk F d.cLit.toBitVec.toNat
      · rw [ite_eq_left ok] at t4
        have l : lengths d.ll d.cLit := fun k hk => by have a := ok k (by omega); rw [hF k (by omega)] at a; exact a
        have q2 : d'.cLLEsc.toInt = longIn d.ll d.cLit := by
          refine (to_int t2.symm (by omega)).trans ?_
          rw [longIn, c, Int.toNat_natCast, count_eq _ hF]
          refine congrArg _ (List.countP_congr fun k hk => ?_)
          have a : _ ≤ 33 := (l k (by have := List.mem_range.1 hk; omega)).2
          simp only [decide_eq_true_eq]; omega
        refine .inr ⟨num_eq t4, num_eq g.1, by rw [s2, k1]; exact l, ?_, by rw [s2, k1]; exact q2, num_eq ?_⟩
        · rw [s2, k1]; refine (to_int t1.symm (by have := total_le (n := d.cLit.toBitVec.toNat) (f := F) (show ∀ x, x < 256 → id x ≤ 256 from fun _ h => Nat.le_of_lt h); omega)).trans ?_
          rw [sumIn, c, Int.toNat_natCast, total_eq _ hF]; rfl
        · rw [t3, ← t2, Int64.toBitVec_add, BitVec.toNat_add]
      · rw [ite_eq_right ok] at t4; exact .inl (num_eq t4)
    · rw [hr' _ (by decide)] at T; exact .inl (num_eq T)
/-- The contract of `simdCountOffc`. -/
theorem simdCountOffc.contract (h : simdCountOffc.IsAsm) (ft : Fits d) : ⦃ some d ≠ none ⦄ simdCountOffc (some d) ⦃ fun c => ranOffc c (some d) ⦄ := by
  obtain ⟨d', e, ⟨⟨s1, s2, s3, s4, s5, s6, s7⟩, nk, ck⟩, F, r, r', hF, hr, hr', -, T⟩ := CountsBy.does h ft
  have z : d.offc.data.size ≤ 2 ^ 40 := ft.2 _ (by simp)
  have k1 : d'.cOff = d.cOff := nk 176 (by decide) (by decide)
  refine ran_triple ⟨d', e, d', d, rfl, rfl, ?_, ?_⟩
  · have n120 : d'.nLL = d.nLL := nk 120 (by decide) (by decide)
    have n128 : d'.nOff = d.nOff := nk 128 (by decide) (by decide)
    have n136 : d'.nEsc = d.nEsc := nk 136 (by decide) (by decide)
    have n144 : d'.bits = d.bits := nk 144 (by decide) (by decide)
    have n160 : d'.cOut = d.cOut := nk 160 (by decide) (by decide)
    have n168 : d'.cLit = d.cLit := nk 168 (by decide) (by decide)
    have n184 : d'.cEsc = d.cEsc := nk 184 (by decide) (by decide)
    have n192 : d'.cLLEsc = d.cLLEsc := nk 192 (by decide) (by decide)
    have n200 : d'.cSumLL = d.cSumLL := nk 200 (by decide) (by decide)
    have n208 : d'.cSumEsc = d.cSumEsc := nk 208 (by decide) (by decide)
    have c := ck fun k hk => nk k (by revert k; decide) (by revert k; decide)
    rw [← s1, ← s2, ← s3, ← s4, ← s5, ← s6, ← s7, ← n120, ← n128, ← n136, ← n144, ← n160, ← n168, ← n184, ← n192, ← n200, ← n208, ← k1, ← c]
  · simp only [simdChunk.of, show Part.off.need = 176 from rfl, show Part.off.before = 3 from rfl, reduceCtorEq, false_or, hr 224 (by decide), hr 176 (by decide)] at T hF
    split at T
    · next g =>
      obtain ⟨t1, t2⟩ := T
      rw [hr' _ (by decide)] at t1 t2
      simp only [simdChunk.num] at t1 t2 g
      have hF := fun i (hi : i < d.cOff.toBitVec.toNat) => hF i (by omega)
      have c : d.cOff.toInt = d.cOff.toBitVec.toNat := to_int rfl (by omega)
      by_cases ok : SymOk F d.cOff.toBitVec.toNat
      · rw [ite_eq_left ok] at t2
        have l : symbols d.offc d.cOff := fun k hk => by have a := ok k (by omega); rw [hF k (by omega)] at a; exact a
        refine .inr ⟨num_eq t2, num_eq g.1, by rw [s3, k1]; exact l, ?_⟩
        rw [s3, k1]; refine (to_int t1.symm (by have := total_le (n := d.cOff.toBitVec.toNat) (f := F) (g := Minlz.Simd.symBits) (b := 64) (fun x _ => by unfold Minlz.Simd.symBits; split <;> omega); omega)).trans ?_
        rw [symBitsIn, c, Int.toNat_natCast, total_eq _ hF, sum_cast]
        refine congrArg _ (List.map_congr_left fun k hk => ?_)
        exact symBits_eq (l k (by have := List.mem_range.1 hk; omega)).2
      · rw [ite_eq_right ok] at t2; exact .inl (num_eq t2)
    · rw [hr' _ (by decide)] at T; exact .inl (num_eq T)
/-- The contract of `simdCountEsc`. -/
theorem simdCountEsc.contract (h : simdCountEsc.IsAsm) (ft : Fits d) : ⦃ some d ≠ none ⦄ simdCountEsc (some d) ⦃ fun c => ranEsc c (some d) ⦄ := by
  obtain ⟨d', e, ⟨⟨s1, s2, s3, s4, s5, s6, s7⟩, nk, ck⟩, F, r, r', hF, hr, hr', -, T⟩ := CountsBy.does h ft
  have z : d.esc.data.size ≤ 2 ^ 40 := ft.2 _ (by simp)
  have k1 : d'.cEsc = d.cEsc := nk 184 (by decide) (by decide)
  refine ran_triple ⟨d', e, d', d, rfl, rfl, ?_, fun a0 a1 a2 => ?_⟩
  · have n120 : d'.nLL = d.nLL := nk 120 (by decide) (by decide)
    have n128 : d'.nOff = d.nOff := nk 128 (by decide) (by decide)
    have n136 : d'.nEsc = d.nEsc := nk 136 (by decide) (by decide)
    have n144 : d'.bits = d.bits := nk 144 (by decide) (by decide)
    have n160 : d'.cOut = d.cOut := nk 160 (by decide) (by decide)
    have n168 : d'.cLit = d.cLit := nk 168 (by decide) (by decide)
    have n176 : d'.cOff = d.cOff := nk 176 (by decide) (by decide)
    have n184 : d'.cEsc = d.cEsc := nk 184 (by decide) (by decide)
    have n192 : d'.cLLEsc = d.cLLEsc := nk 192 (by decide) (by decide)
    have n200 : d'.cSumLL = d.cSumLL := nk 200 (by decide) (by decide)
    have n216 : d'.cBits = d.cBits := nk 216 (by decide) (by decide)
    have c := ck fun k hk => nk k (by revert k; decide) (by revert k; decide)
    rw [← s1, ← s2, ← s3, ← s4, ← s5, ← s6, ← s7, ← n120, ← n128, ← n136, ← n144, ← n160, ← n168, ← n176, ← n184, ← n192, ← n200, ← n216, ← c]
  · rw [k1] at a1 a2
    rw [s4] at a2
    have c := toInt_nonneg a1
    simp only [simdChunk.of, show Part.esc.need = 184 from rfl, show Part.esc.before = 7 from rfl, reduceCtorEq, false_or, hr 224 (by decide), hr 184 (by decide)] at T hF
    have g : (d.num 224).toBitVec.toNat = 7 := by show d.counted.toBitVec.toNat = 7; rw [a0]; rfl
    rw [ite_eq_left ⟨g, by show d.cEsc.toBitVec.toNat ≤ _; omega⟩] at T
    obtain ⟨t1, t2⟩ := T
    rw [hr' _ (by decide)] at t1 t2
    simp only [simdChunk.num] at t1 t2
    refine ⟨num_eq t2, ?_⟩
    rw [s4, k1]; refine (to_int t1.symm (by have := total_le (n := d.cEsc.toBitVec.toNat) (f := F) (show ∀ x, x < 256 → id x ≤ 256 from fun _ h => Nat.le_of_lt h); omega)).trans ?_
    rw [sumIn, c, Int.toNat_natCast, total_eq _ fun i hi => hF i (by omega)]; rfl
end
/-- The four contracts are these, but for chunks that Go can have in memory only. -/
example : simdCountTok.spec = ∀ c, ⦃ c ≠ none ⦄ simdCountTok c ⦃ fun c' => ranTok c' c ⦄ := rfl
example : simdCountLL.spec = ∀ c, ⦃ c ≠ none ⦄ simdCountLL c ⦃ fun c' => ranLL c' c ⦄ := rfl
example : simdCountOffc.spec = ∀ c, ⦃ c ≠ none ⦄ simdCountOffc c ⦃ fun c' => ranOffc c' c ⦄ := rfl
example : simdCountEsc.spec = ∀ c, ⦃ c ≠ none ⦄ simdCountEsc c ⦃ fun c' => ranEsc c' c ⦄ := rfl
end minlz
