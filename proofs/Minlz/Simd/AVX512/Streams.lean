import Minlz.Simd.AVX512.Sixteen
/-! The beginning of a batch: the tokens of 64 operations, which of them have literals and an offset, and what the streams have for those. -/
namespace Minlz.Simd.AVX512
open Minlz.Asm Minlz.AMD64
set_option maxHeartbeats 1000000
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {m0 : Nat → Byte} {Q : St → Prop} {code : Lab → List (Ln Lab)} {c' : List (Ln Lab)} {fl dl : Bool} {c : Chunk} {k n : Nat} {p : Pos}

theorem cnt_cut (f : Nat → Bool) (n j : Nat) : cnt (fun i => decide (i < n) && f i) j = cnt f (min j n) := by
  induction j with
  | zero => rw [Nat.zero_min]; rfl
  | succ j ih =>
    rw [cnt, sum, ← cnt, ih]
    by_cases h : j < n
    · rw [show min (j + 1) n = min j n + 1 by omega, show min j n = j by omega]; simp only [cnt, sum, h, decide_true, Bool.true_and]
    · rw [show min (j + 1) n = min j n by omega]; simp [h]
theorem ofNat_nat {k : BitVec 64} : BitVec.ofNat 64 k.toNat = k := by simp

/-- How many tokens there are, 64 at most, and a mask of as many places; the tokens; and masks of those with literals, and with an offset. -/
def tokI (dl fl : Bool) : List (Ln Lab) :=
  [V.ln ⟨.mov, v fl 17, 0, 0, 0⟩, .i (.mov .q .ax (.r .f4)), .i (.subs .ax .ax (.r .bx)), .i (.mov .d (rg dl 1) (.i 64)), .i (.cmp .q .ax (.r (rg dl 1))), .i (.csel .gt .q .ax (rg dl 1) .ax),
   .i (.mov .q (rg dl 1) (.i 18446744073709551615)), .i (.bzhi (rg dl 1) (rg dl 1) .ax), .i (.avx (.kset 8 2 (rg dl 1))), .i (.avx (.ldk 13 2 ⟨.bx, none, 0, 0, .x1⟩)),
   .i (.avx (.cmp .testm 1 none 13 4)), .i (.avx (.cmp .testnm 2 (some 2) 13 3))]
theorem tok_ok {T N : Nat} {s : St} (C : Const fl s.zs.z) (hf : s.f4 = T + N) (hb : s.bx = T + k) (hn : n = min (N - k) 64) (hk : k ≤ N) (top : T + N < 281474976710656)
    (ro : ∀ i, i < N → W.ro (T + i) 1) (ht : ∀ i, i < N → s.m (T + i) = c.tok i)
    (next : ∀ a b c1 zf cf lf zs, Const fl zs.z → zs.z 0 = s.zs.z 0 → zs.z (v fl 17) = s.zs.z 0 → zs.a = s.zs.a → Has 8 64 (zs.z 13) (toks c k n) →
      (∀ i, i < 64 → (zs.k 1).getLsbD i = (decide (i < n) && hasLit c k i)) → (∀ i, i < 64 → (zs.k 2).getLsbD i = offs c k n i) →
      Asm.Run code W Q c' (scr dl { s with ax := n } a b c1 zf cf lf zs)) :
    Asm.Run code W Q (tokI dl fl ++ c') s := by
  have n64 : n ≤ 64 := by omega
  have B := fun i (hi : i < 64) => mask_bits hi n64
  generalize hk1 : BitVec.ofNat 64 (18446744073709551615 % 2 ^ (n % 256) % 256 ^ 8) = k1 at B
  have hz : ∀ {z : Fin 32 → BitVec 512} {x y : BitVec 512}, z = (fun r => if r = 13 then x else if r = v fl 17 then y else s.zs.z r) → Const fl z ∧ z 0 = s.zs.z 0 ∧ z (v fl 17) = y ∧ z 13 = x := fun h => by
    subst h
    refine ⟨C.of fun r a b => ?_, ?_, ?_, rfl⟩
    · have a1 : r ≠ 13 := fun h => by
        have : r.val = 13 := congrArg Fin.val h
        omega
      have a2 : r ≠ v fl 17 := fun h => by
        have : r.val = 17 ∨ r.val = 19 := by subst h; cases fl; exact .inl rfl; exact .inr rfl
        omega
      rw [ite_eq_right a1, ite_eq_right a2]
    · cases fl <;> rfl
    · cases fl <;> rfl
  have num : N - k < 9223372036854775808 := by omega
  -- The tokens that the masked load leaves.
  have hd : ∀ (b : Nat) (g : Nat → Bool), b = T + k → (∀ i, i < 64 → g i = decide (i < n)) → ∀ i, i < 64 → el 8 (els 8 (fun i => if g i = true then s.m (b + i) else 0) 64) i = if i < n then c.tok (k + i) else 0 := by
    intro b g hb hg i hi
    rw [el_els (by decide) (by decide) hi, hg i hi]; simp only [decide_eq_true_eq]
    split
    · rw [hb, Nat.add_assoc]; exact ht _ (by omega)
    · rfl
  have fin : ∀ (d : BitVec 512) (zs : Zs), (∀ i, i < 64 → el 8 d i = if i < n then c.tok (k + i) else 0) → zs.z = (fun r => if r = 13 then d else if r = v fl 17 then s.zs.z 0 else s.zs.z r) →
      zs.a = s.zs.a → zs.k 1 = cmpb .testm (BitVec.allOnes 64) d (s.zs.z 4) → zs.k 2 = cmpb .testnm k1 d (s.zs.z 3) → ∀ a b c1 zf cf lf, Asm.Run code W Q c' (scr dl { s with ax := n } a b c1 zf cf lf zs) := by
    intro d zs hd h1 h2 h3 h4 a b c1 zf cf lf
    obtain ⟨g1, g2, g3, g4⟩ := hz h1
    refine next a b c1 zf cf lf zs g1 g2 g3 h2 (fun i hi => ?_) (fun i hi => ?_) (fun i hi => ?_)
    · rw [g4, hd i hi, toks]; split
      · simp
      · rfl
    · rw [h3]; exact mask_lit C.z4 hd hi
    · rw [h4]; exact mask_off C.z3 B hd hi
  revert fin
  cases dl <;>
  · intro fin
    simp only [tokI, rg, V.ln, List.cons_append, List.nil_append]
    z1; z1; z1
    rw [show s.f4 - s.bx = N - k by omega]
    iterate 3 z1
    simp only [holds]
    rw [if_64 num rfl, ← hn]
    iterate 3 z1
    rw [hk1]
    refine Run.i ?_ ?_
    · intro i hi hb
      have hb : k1.getLsbD i = true := hb
      rw [B i hi, decide_eq_true_eq] at hb
      zr_ok
      refine .inr (.inr ?_)
      rw [show ((((s.bx + 0 + 0 : Nat) : Int) - (0 : Nat)) % W64).toNat + i = T + (k + i) by omega]
      exact ro _ (by omega)
    zr_next; nw
    refine Run.i trivial ?_
    zr_next
    refine Run.i trivial ?_
    zr_next
    refine fin (els 8 (fun i => if k1.getLsbD i = true then s.m (s.bx + i) else 0) 64) _ ?_ ?_ ?_ ?_ ?_ _ _ _ _ _ _
    · exact hd _ (fun i => k1.getLsbD i) (by omega) B
    · cases fl <;> rfl
    · rfl
    · cases fl <;> rfl
    · cases fl <;> rfl

/-- The next bytes of a stream, to the places of mask `m`, and over them. Slot `j` has where the stream is read. -/
def takeI (dl : Bool) (d : Fin 32) (m j : Fin 8) : List (Ln Lab) :=
  [.i (.avx (.kget (rg dl 1) m)), .i (.avx (.popcnt (rg dl 1) (rg dl 1))), .i (.mov .q (rg dl 2) (.r (.g j))), .i (.avx (.expand d m ⟨rg dl 2, none, 0, 0, .x1⟩)),
   .i (.add .q (rg dl 2) (rg dl 2) (.r (rg dl 1))), .i (.mov .q (.g j) (.r (rg dl 2)))]
@[reducible] def setg (s : St) (j : Fin 8) (x : Nat) : St := { s with g := fun r => if r = j then x else s.g r }
theorem take_ok {d : Fin 32} {m j : Fin 8} {B q : Nat} {f : Nat → Byte} {h : Nat → Bool} {s : St} (n64 : n ≤ 64) (hs : s.g j = B + q) (hm : ∀ i, i < 64 → (s.zs.k m).getLsbD i = (decide (i < n) && h i))
    (top : B + (q + cnt h n) < 281474976710656) (ro : ∀ i, i < cnt h n → W.ro (B + (q + i)) 1) (hf : ∀ i, i < cnt h n → s.m (B + (q + i)) = f (q + i))
    (next : ∀ a b c1 zf cf lf x, (∀ i, i < 64 → el 8 x i = if i < n ∧ h i = true then f (q + cnt h i) else 0) →
      Asm.Run code W Q c' (scr dl (setg s j (B + (q + cnt h n))) a b c1 zf cf lf (s.zs.setz d x))) :
    Asm.Run code W Q (takeI dl d m j ++ c') s := by
  have o : ∀ i, i ≤ 64 → ones (s.zs.k m) i = cnt h (min i n) := fun i hi => by rw [ones_eq, cnt_congr fun j hj => hm j (by omega), cnt_cut]
  have o64 : ones (s.zs.k m) 64 = cnt h n := by rw [o 64 (Nat.le_refl _), Nat.min_eq_right n64]
  have le := cnt_le h n
  have mono : ∀ i, i < n → h i = true → cnt h i < cnt h n := fun i hi e => by
    have := sum_mono (fun j => if h j then 1 else 0) (show i + 1 ≤ n from hi)
    rw [sum, e] at this; exact this
  have val : ∀ i, i < 64 → el 8 (els 8 (fun i => if (s.zs.k m).getLsbD i = true then s.m (s.g j + ones (s.zs.k m) i) else 0) 64) i = if i < n ∧ h i = true then f (q + cnt h i) else 0 := fun i hi => by
    rw [el_els (by decide) (by decide) hi, hm i hi]
    simp only [Bool.and_eq_true, decide_eq_true_eq]
    by_cases c : i < n ∧ h i = true
    · rw [ite_eq_left c, ite_eq_left c, o i (by omega), Nat.min_eq_left (by omega), hs, Nat.add_assoc]; exact hf _ (mono i c.1 c.2)
    · rw [ite_eq_right c, ite_eq_right c]
  cases dl <;>
  · simp only [takeI, rg, List.cons_append, List.nil_append]
    z1; z1; z1
    refine Run.i ?_ ?_
    · intro i hi
      have hi : i < ones (s.zs.k m) 64 := hi
      zr_ok
      refine .inr (.inr ?_)
      rw [show ((((s.g j + 0 + 0 : Nat) : Int) - (0 : Nat)) % W64).toNat + i = B + (q + i) by omega]
      exact ro i (by omega)
    zr_next; nw
    z1; z1
    rw [ofNat_nat, show s.g j + ones (s.zs.k m) 64 = B + (q + cnt h n) by omega, Nat.mod_eq_of_lt (show B + (q + cnt h n) < W64 by omega)]
    exact next _ _ _ _ _ _ _ val

/-- A vector is no mask, and not in the arrays. -/
theorem setz_k {z : Zs} {r : Fin 32} {x : BitVec 512} : (z.setz r x).k = z.k := (rfl)
theorem setz_a {z : Zs} {r : Fin 32} {x : BitVec 512} : (z.setz r x).a = z.a := (rfl)
theorem setz_same {z : Zs} {r : Fin 32} {x : BitVec 512} : (z.setz r x).z r = x := ite_eq_left rfl
theorem setz_ne {z : Zs} {r q : Fin 32} {x : BitVec 512} (h : q ≠ r) : (z.setz r x).z q = z.z q := ite_eq_right h
theorem setk_z {z : Zs} {r : Fin 8} {x : BitVec 64} : (z.setk r x).z = z.z := (rfl)
theorem setk_a {z : Zs} {r : Fin 8} {x : BitVec 64} : (z.setk r x).a = z.a := (rfl)
theorem setk_same {z : Zs} {r : Fin 8} {x : BitVec 64} : (z.setk r x).k r = x := ite_eq_left rfl
theorem setk_ne {z : Zs} {r q : Fin 8} {x : BitVec 64} (h : q ≠ r) : (z.setk r x).k q = z.k q := ite_eq_right h
/-- What is in a register, a mask or the arrays after others are set. -/
macro "regs" "[" h:Lean.Parser.Tactic.simpLemma,* "]" : tactic => `(tactic| simp (decide := true) only [setz_k, setz_a, setz_same, setz_ne, setk_z, setk_a, setk_same, setk_ne, ne_eq, not_false_eq_true, $h,*])
def addI (fl : Bool) : List V := [⟨.bin .addq 512, v fl 16, v fl 16, v fl 18, 0⟩, ⟨.align 64 7, v fl 18, v fl 19, v fl 19, 0⟩]
/-- Where the raw bits of each operation begin, and over all of them. -/
def posI (dl fl : Bool) : List (Ln Lab) :=
  (sumsI fl).map V.ln ++ (.i (.avx (.bcast 8 (v fl 18) (.g 0))) :: ((addI fl).map V.ln ++ [.i (.avx (.low 8 (rg dl 1) (v fl 18))), .i (.add .q (.g 0) (.g 0) (.r (rg dl 1)))]))
theorem low_el {x : BitVec 512} : x.toNat % 256 ^ 8 = (el 64 x 0).toNat := by rw [el_nat]; simp
theorem pos_ok {s : St} (n64 : n ≤ 64) (C : Const fl s.zs.z) (h : Has 8 64 (s.zs.z (v fl 13)) (syms c k n p)) (s176 : ∀ i, i < n → symOf c k p i < 176)
    (hk : ∀ i, i < 64 → (s.zs.k 2).getLsbD i = offs c k n i) (tok : fl = true → Has 8 64 (s.zs.z 13) (toks c k n)) (h0 : s.g 0 = p.bit) (top : bitOf c k p n < W64)
    (next : ∀ a b c1 zf cf lf zs, Const fl zs.z → Src fl c k n p zs → zs.z 0 = s.zs.z 0 → zs.z (v fl 17) = s.zs.z (v fl 17) → zs.a = s.zs.a →
      Asm.Run code W Q c' (scr dl (setg s 0 (bitOf c k p n)) a b c1 zf cf lf zs)) :
    Asm.Run code W Q (posI dl fl ++ c') s := by
  have s1 : ∀ i, syms c k n p i < 176 := fun i => by rw [syms]; split
                                                     · next h => exact s176 i h
                                                     · decide
  have ⟨h14, h15, h16, h19⟩ := sums_ok C h fun i _ => s1 i
  have kp := fun r h => runs_keep (K := fun r => ((decide (1 ≤ r.val) && decide (r.val < 13)) || (fl && (decide (r = 13) || decide (r = 14)))) || decide (r = 0) || decide (r = v fl 17) || decide (r = v fl 13))
    (l := sumsI fl) (z := s.zs) (r := r) (by cases fl <;> rfl) h
  have ⟨hk', ha'⟩ := runs_ka (sumsI fl) s.zs
  simp only [posI, List.append_assoc]
  refine vs_ok _ ?_
  generalize runs (sumsI fl) s.zs = z at *
  have all : p.bit + sum (fun i => symBits (syms c k n p i)) 64 = bitOf c k p n := by rw [syms_zero n64]; exact syms_bit (Nat.le_refl _)
  have l64 : (align 64 7 (z.z (v fl 19)) (z.z (v fl 19))).toNat % 256 ^ 8 = sum (fun i => symBits (syms c k n p i)) 64 := by
    rw [low_el, el_align (n := 8) rfl (by decide) (by decide), ite_eq_left (by decide), h19 _ (by decide), BitVec.toNat_ofNat]
    show sum _ 64 % _ = _
    exact Nat.mod_eq_of_lt (by omega)
  generalize sum (fun i => symBits (syms c k n p i)) 64 = S at all l64
  have fin : ∀ zs : Zs, zs.k = z.k → zs.a = z.a → zs.z (v fl 16) = bin .addq 512 (z.z (v fl 16)) (AMD64.all 64 (BitVec.ofNat 64 (s.g 0))) → (∀ r, r ≠ v fl 16 → r ≠ v fl 18 → zs.z r = z.z r) →
      ∀ a b c1 zf cf lf, Asm.Run code W Q c' (scr dl (setg s 0 (bitOf c k p n)) a b c1 zf cf lf zs) := by
    intro zs e1 e2 e3 e4 a b c1 zf cf lf
    have e5 : ∀ r, ((decide (1 ≤ r.val) && decide (r.val < 13)) || (fl && (decide (r = 13) || decide (r = 14)))) = true ∨ r = 0 ∨ r = v fl 17 ∨ r = v fl 13 → zs.z r = s.zs.z r := fun r h => by
      have t := List.all_eq_true.1 (show ((List.finRange 32).all fun r => !((decide (1 ≤ r.val) && decide (r.val < 13)) || (fl && (decide (r = 13) || decide (r = 14))) || decide (r = 0) || decide (r = v fl 17) || decide (r = v fl 13)) ||
        (!decide (r = v fl 16) && !decide (r = v fl 18))) = true by cases fl <;> rfl) r (List.mem_finRange r)
      have u : ((decide (1 ≤ r.val) && decide (r.val < 13)) || (fl && (decide (r = 13) || decide (r = 14))) || decide (r = 0) || decide (r = v fl 17) || decide (r = v fl 13)) = true := by
        rcases h with h | h | h | h <;> simp [h]
      rw [u, Bool.not_true, Bool.false_or, Bool.and_eq_true] at t
      exact (e4 r (by simpa using t.1) (by simpa using t.2)).trans (kp r u)
    have ns : ∀ m, m = 14 ∨ m = 15 → v fl m ≠ v fl 16 ∧ v fl m ≠ v fl 18 := fun m h => by rcases h with rfl | rfl <;> cases fl <;> decide
    refine next a b c1 zf cf lf zs (C.base (g := 3) fun r h => e5 r (.inl ?_)) ⟨?_, ?_, ?_, fun i hi => ?_, fun i hi => ?_, fun f => ?_⟩ (e5 0 (by simp)) (e5 _ (by simp)) (e2.trans ha')
    · simpa [base] using h
    · rw [e5 _ (by simp)]; exact h
    · rw [e4 _ (ns _ (.inl rfl)).1 (ns _ (.inl rfl)).2]; exact h14
    · rw [e4 _ (ns _ (.inr rfl)).1 (ns _ (.inr rfl)).2]; exact h15
    · rw [e3, el_bin (w := 64) (n := 8) rfl rfl (by decide) hi, h16 i hi, el_all (n := 8) (by decide) rfl hi, h0]
      show _ + _ = _
      rw [← BitVec.ofNat_add, Nat.add_comm]
    · rw [e1, hk']; exact hk i hi
    · subst f; rw [e5 13 (.inl rfl)]; exact tok rfl
  simp only [List.cons_append, List.append_assoc]
  refine Run.i trivial ?_
  zr_next
  refine vs_ok _ ?_
  dsimp only
  generalize hz1 : z.setz (v fl 18) (AMD64.all (8 * 8) (BitVec.ofNat (8 * 8) (s.g 0))) = z1
  have ⟨u16, u18, u19⟩ : z1.z (v fl 16) = z.z (v fl 16) ∧ z1.z (v fl 18) = AMD64.all 64 (BitVec.ofNat 64 (s.g 0)) ∧ z1.z (v fl 19) = z.z (v fl 19) := by
    subst hz1; cases fl <;> exact ⟨rfl, rfl, rfl⟩
  have key : ∀ O : Ops, (runsO O (addI fl) z1).z (v fl 16) = O.bin .addq 512 (z1.z (v fl 16)) (z1.z (v fl 18)) ∧ (runsO O (addI fl) z1).z (v fl 18) = O.align 64 7 (z1.z (v fl 19)) (z1.z (v fl 19)) := by
    intro O; cases fl <;> exact ⟨rfl, rfl⟩
  have key := key std
  names at key
  rw [show runsO std (addI fl) z1 = runs (addI fl) z1 from rfl] at key
  obtain ⟨w16, w18⟩ := key
  rw [u16, u18] at w16; rw [u19] at w18
  have ⟨kk, ka⟩ := runs_ka (addI fl) z1
  have kz : ∀ r, r ≠ v fl 16 → r ≠ v fl 18 → (runs (addI fl) z1).z r = z.z r := fun r a b => by
    refine (runs_same _ r z1 ?_).trans ?_
    · simp [addI, a, b]
    · subst hz1; exact ite_eq_right b
  generalize runs (addI fl) z1 = z2 at *
  have fin := fin z2 (by rw [kk, ← hz1, setz_k]) (by rw [ka, ← hz1, setz_a]) w16 kz
  rw [← w18] at l64
  revert fin
  cases dl <;>
  · intro fin
    simp only [rg, List.cons_append, List.nil_append]
    z1
    rw [l64]
    z1
    rw [show s.g 0 + S = bitOf c k p n by omega]
    exact fin _ _ _ _ _ _
end Minlz.Simd.AVX512
