import Minlz.Simd.AVX512.Window
/-! The code of a batch that finds the offsets of a group of 16 operations. -/
namespace Minlz.Simd.AVX512
open Minlz.Asm Minlz.AMD64
set_option maxHeartbeats 1000000
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {m0 : Nat → Byte} {Q : St → Prop} {code : Lab → List (Ln Lab)} {c' : List (Ln Lab)} {fl dl : Bool} {c : Chunk} {k n : Nat} {p : Pos}

/-! ### Vectors in memory -/
/-- The bytes of a vector as a number. -/
theorem le_el {x : BitVec 512} (a w : Nat) : le (el 8 x) a w = x.toNat / 2 ^ (8 * a) % 256 ^ w := by
  refine le_of fun j _ => ?_
  rw [ofNat_el, byteOf, show (256 : Nat) = 2 ^ 8 from rfl, ← Nat.pow_mul, Nat.div_div_eq_div_mul, ← Nat.pow_add, Nat.mul_add]
theorem el_nat {w : Nat} {x : BitVec 512} {i : Nat} : (el w x i).toNat = x.toNat / 2 ^ (w * i) % 2 ^ w := by rw [el, BitVec.extractLsb'_toNat, Nat.shiftRight_eq_div_pow]
/-- What a store of a vector leaves for a load of one of its elements, and what it leaves alone. -/
theorem le_sta {a : Nat → Byte} {x : BitVec 512} {o b w : Nat} (h : o ≤ b) (h' : b + w ≤ o + 64) : le (put a o 64 (el 8 x)) b w = x.toNat / 2 ^ (8 * (b - o)) % 256 ^ w := by
  rw [← le_el]; refine le_congr fun j hj => ?_
  simp only [put]; rw [ite_eq_left (by omega)]; congr 1; omega
theorem le_sta_off {a : Nat → Byte} {f : Nat → Byte} {o b w : Nat} (h : b + w ≤ o ∨ o + 64 ≤ b) : le (put a o 64 f) b w = le a b w :=
  le_congr fun j hj => by simp only [put]; rw [ite_eq_right (by omega)]

/-! ### What is known -/
/-- The tokens, with zeros after the `n` operations. -/
def toks (c : Chunk) (k n i : Nat) : Nat := if i < n then (c.tok (k + i)).toNat else 0
/-- What the registers say of the `n` operations from `k` on, which begin at `p`. -/
structure Src (fl : Bool) (c : Chunk) (k n : Nat) (p : Pos) (zs : Zs) : Prop where
  sym : Has 8 64 (zs.z (v fl 13)) (syms c k n p)
  nb : Has 8 64 (zs.z (v fl 14)) fun i => symBits (syms c k n p i)
  ofs : Has 8 64 (zs.z (v fl 15)) fun j => sum (fun i => symBits (syms c k n p (j / 8 * 8 + i))) (j % 8)
  pos : Has 64 8 (zs.z (v fl 16)) fun i => p.bit + sum (fun i => symBits (syms c k n p i)) (8 * i)
  mask : ∀ i, i < 64 → (zs.k 2).getLsbD i = offs c k n i
  tok : fl = true → Has 8 64 (zs.z 13) (toks c k n)
theorem Src.of {zs zs' : Zs} (h : Src fl c k n p zs) (e : ∀ r, base fl 0 r = true → zs'.z r = zs.z r) (e' : zs'.k 2 = zs.k 2) : Src fl c k n p zs' := by
  obtain ⟨h1, h2, h3, h4, h5, h6⟩ := h
  refine ⟨?_, ?_, ?_, ?_, e' ▸ h5, fun f => ?_⟩
  · rw [e _ (by cases fl <;> rfl)]; exact h1
  · rw [e _ (by cases fl <;> rfl)]; exact h2
  · rw [e _ (by cases fl <;> rfl)]; exact h3
  · rw [e _ (by cases fl <;> rfl)]; exact h4
  · subst f; rw [e 13 rfl]; exact h6 rfl
/-- The offset that the array has for operation `i`: in a flat block it is at least as large as the match is long, or 32. -/
def offv (fl : Bool) (c : Chunk) (k : Nat) (p : Pos) (i : Nat) : Nat :=
  if fl then max (min ((c.tok (k + i)).toNat / 4) 32) (go c k (i + 1) p).last else (go c k (i + 1) p).last
/-- What the first `g` groups have left: the last offset, one that is not less than any, nor than the last one before the batch, and all of them in the array. -/
structure Got (fl : Bool) (c : Chunk) (k n : Nat) (p : Pos) (a0 : Nat → Byte) (g : Nat) (zs : Zs) : Prop where
  last : ∀ i, i < 16 → el 32 (zs.z 0) i = BitVec.ofNat 32 (go c k (min (16 * g) n) p).last
  most : ∀ i, i ≤ min (16 * g) n → ∃ l, l < 16 ∧ (go c k i p).last ≤ (el 32 (zs.z (v fl 17)) l).toNat
  arr : ∀ i, i < min (16 * g) n → le zs.a (64 + 4 * i) 4 = offv fl c k p i
  rest : ∀ x, ¬ (64 ≤ x ∧ x < 320) → zs.a x = a0 x
/-- What Go has checked of the operations. -/
structure Pre (c : Chunk) (k n : Nat) (p : Pos) (R nr : Nat) (W : World) (m : Nat → Byte) : Prop where
  n64 : n ≤ 64
  s176 : ∀ i, i < n → symOf c k p i < 176
  small : ∀ i, i ≤ n → (go c k i p).last < W32
  room : bitOf c k p n ≤ 8 * nr
  top : R + nr < 281474976710656
  ro : ∀ a, R ≤ a → a < R + nr → W.ro a 1
  raw : ∀ i, i < nr → m (R + i) = c.raw i

/-! ### The code -/
theorem scr_zs {s : St} {a b c1 : Nat} {zf cf lf : Option Bool} {z : Zs} : (scr dl s a b c1 zf cf lf z).zs = z := by cases dl <;> rfl
theorem scr_set {s : St} {a b c1 : Nat} {zf cf lf : Option Bool} {z z' : Zs} : { scr dl s a b c1 zf cf lf z with zs := z' } = scr dl s a b c1 zf cf lf z' := by cases dl <;> rfl
def storeI (fl : Bool) (g : Nat) : List (Ln Lab) := (if fl then flatI g else []).map V.ln ++ [.i (.avx (.sta (64 + 64 * g) (if fl then 0 else 18))), V.ln ⟨.permd, 0, 8, v fl 18, 0⟩]
def groupI (dl fl : Bool) (g : Nat) : List (Ln Lab) :=
  (lastsI fl (if g = 0 then 2 else 1)).map V.ln ++ ((partsI fl g).map V.ln ++ (windowI dl fl g ++ ((coreI fl g).map V.ln ++ storeI fl g)))

theorem group_ok {R nr g : Nat} {a0 : Nat → Byte} {s : St} (P : Pre c k n p R nr W s.m) (h4 : s.g 4 = R) (h5 : s.g 5 = nr) (hg : g < 4) (C : Const fl s.zs.z) (S : Src fl c k n p s.zs)
    (G : Got fl c k n p a0 g s.zs) (hk : ∀ i, i < 16 → (s.zs.k (if g = 0 then 2 else 1)).getLsbD i = offs c k n (16 * g + i)) (harr : 64 + 64 * g + 64 ≤ 8 * W.arr)
    (next : ∀ a b c1 zf cf lf zs, Const fl zs.z → (g < 3 → Src fl c k n p zs) → Got fl c k n p a0 (g + 1) zs → Asm.Run code W Q c' (scr dl s a b c1 zf cf lf zs)) :
    Asm.Run code W Q (groupI dl fl g ++ c') s := by
  obtain ⟨n64, s176, small, room, top, ro, raw⟩ := P
  -- Which registers the parts leave alone.
  have all : ∀ {P : Nat → Prop}, P 0 → P 1 → P 2 → P 3 → P g := fun a b c d => by
    rcases (by omega : g = 0 ∨ g = 1 ∨ g = 2 ∨ g = 3) with rfl | rfl | rfl | rfl <;> assumption
  have all' : ∀ {P : Bool → Nat → Bool}, (([false, true].all fun f => P f 0 && P f 1 && P f 2 && P f 3)) = true → P fl g = true := fun h => by
    simp only [List.all_cons, List.all_nil, Bool.and_eq_true, Bool.and_true] at h
    cases fl
    · exact all (P := fun g => _ = true) h.1.1.1.1 h.1.1.1.2 h.1.1.2 h.1.2
    · exact all (P := fun g => _ = true) h.2.1.1.1 h.2.1.1.2 h.2.1.2 h.2.2
  simp only [groupI, List.append_assoc]
  refine vs_ok _ ?_
  have L := lasts_ok C hk
  have e1 := fun r h => runs_keep (K := fun r => base fl 0 r || decide (r = 0) || decide (r = v fl 17)) (l := lastsI fl (if g = 0 then 2 else 1)) (z := s.zs) (r := r)
    (all' (P := fun fl g => keeps (fun r => base fl 0 r || decide (r = 0) || decide (r = v fl 17)) (lastsI fl (if g = 0 then 2 else 1))) rfl) h
  have ⟨k1, a1⟩ := runs_ka (lastsI fl (if g = 0 then 2 else 1)) s.zs
  generalize runs (lastsI fl (if g = 0 then 2 else 1)) s.zs = z1 at *
  refine vs_ok _ ?_
  have ⟨p19, p20, p21, pq⟩ := parts_ok (fl := fl) (z := z1) hg
  have e2 := fun r h => runs_keep (K := fun r => base fl g r || decide (r = 0) || decide (r = v fl 17) || decide (r = v fl 18)) (l := partsI fl g) (z := z1) (r := r)
    (all' (P := fun fl g => keeps (fun r => base fl g r || decide (r = 0) || decide (r = v fl 17) || decide (r = v fl 18)) (partsI fl g)) rfl) h
  have ⟨k2, a2⟩ := runs_ka (partsI fl g) z1
  dsimp only at p19 p20 p21 pq ⊢
  generalize runs (partsI fl g) z1 = z2 at *
  have b0 : ∀ r, base fl g r = true → base fl 0 r = true := fun r h => by
    simp only [base, Bool.or_eq_true, Bool.and_eq_true] at h ⊢; rcases h with h | h
    · exact .inl h
    · exact .inr ⟨rfl, h.2⟩
  have e12 : ∀ r, base fl g r = true ∨ r = 0 ∨ r = v fl 17 → z2.z r = s.zs.z r := fun r h => by
    refine (e2 r ?_).trans (e1 r ?_)
    · rcases h with h | h | h <;> simp [h]
    · rcases h with h | h | h
      · simp [b0 r h]
      · simp [h]
      · simp [h]
  obtain ⟨sy, nb, ofs, pos, mask, tok⟩ := S
  rw [e1 (v fl 13) (by cases fl <;> rfl)] at p19; rw [e1 (v fl 14) (by cases fl <;> rfl)] at p20; rw [e1 (v fl 15) (by cases fl <;> rfl), e1 10 (by cases fl <;> rfl), e1 (v fl 16) (by cases fl <;> rfl)] at p21
  rw [e1 (v fl 16) (by cases fl <;> rfl)] at pq
  -- Where the raw bits of the group begin.
  have rm := room; rw [← syms_bit (Nat.le_refl n)] at rm
  have le : p.bit + sum (fun i => symBits (syms c k n p i)) (16 * g) ≤ 8 * nr := by
    by_cases h : 16 * g ≤ n
    · have := sum_mono (fun i => symBits (syms c k n p i)) h; omega
    · rw [syms_zero (by omega)]; omega
  have hP : (z2.z (gq fl g)).toNat % 256 ^ 8 = p.bit + sum (fun i => symBits (syms c k n p i)) (16 * g) := by
    have : (el 64 (z2.z (gq fl g)) 0).toNat = p.bit + sum (fun i => symBits (syms c k n p i)) (16 * g) := by
      rw [pq, el_align (n := 8) rfl (by decide) (by decide), ite_eq_left (by omega), Nat.zero_add, pos _ (by omega), BitVec.toNat_ofNat]
      dsimp only
      rw [show 8 * (2 * g) = 16 * g by omega]
      exact Nat.mod_eq_of_lt (by omega)
    rw [el_nat] at this; simpa using this
  refine window_ok (s := { s with zs := z2 }) h4 h5 hP (by omega) top ro raw fun a b c1 zf cf lf kk w22 w23 h22 h23 => ?_
  generalize hz3 : ((z2.setk 1 kk).setz (gr fl g 22) w22).setz (gr fl g 23) w23 = z3
  have n22 : gr fl g 22 ≠ gr fl g 23 := by
    have := all' (P := fun fl g => !decide (gr fl g 22 = gr fl g 23)) rfl
    simpa using this
  have e3 : ∀ r, r ≠ gr fl g 22 → r ≠ gr fl g 23 → z3.z r = z2.z r := fun r a b => by
    rw [← hz3]; simp only [Zs.setz, Zs.setk]; rw [ite_eq_right b, ite_eq_right a]
  have r22 : z3.z (gr fl g 22) = w22 := by
    rw [← hz3]; show (if _ then _ else if _ then _ else _) = _; rw [ite_eq_right n22, ite_eq_left rfl]
  have r23 : z3.z (gr fl g 23) = w23 := by rw [← hz3]; show (if _ then _ else _) = _; rw [ite_eq_left rfl]
  have k3 : z3.k 2 = z2.k 2 := by rw [← hz3]; rfl
  have a3 : z3.a = z2.a := by rw [← hz3]; rfl
  have ne : ∀ r, base fl g r = true ∨ r = 0 ∨ r = v fl 17 ∨ r = v fl 18 ∨ r = gr fl g 19 ∨ r = gr fl g 20 ∨ r = gr fl g 21 → z3.z r = z2.z r := fun r h => by
    have := all' (P := fun fl g => (List.finRange 32).all fun r => !(base fl g r || decide (r = 0) || decide (r = v fl 17) || decide (r = v fl 18) || decide (r = gr fl g 19) || decide (r = gr fl g 20) ||
      decide (r = gr fl g 21)) || (!decide (r = gr fl g 22) && !decide (r = gr fl g 23))) rfl
    have := List.all_eq_true.1 this r (List.mem_finRange r)
    have t : (base fl g r || decide (r = 0) || decide (r = v fl 17) || decide (r = v fl 18) || decide (r = gr fl g 19) || decide (r = gr fl g 20) || decide (r = gr fl g 21)) = true := by
      rcases h with h | h | h | h | h | h | h <;> simp [h]
    rw [t, Bool.not_true, Bool.false_or, Bool.and_eq_true] at this
    exact e3 r (by simpa using this.1) (by simpa using this.2)
  have e123 : ∀ r, base fl g r = true ∨ r = 0 ∨ r = v fl 17 → z3.z r = s.zs.z r := fun r h =>
    (ne r (by rcases h with h | h | h <;> simp [h])).trans (e12 r h)
  have C3 : Const fl z3.z := C.base (g := g) fun r h => e123 r (.inl h)
  refine vs_ok _ ?_
  rw [scr_zs, scr_set]
  have ⟨c18, c17⟩ := core_ok (fl := fl) (z := z3) hg
  have e4 := fun r h => runs_keep (K := fun r => base fl g r || decide (r = 0)) (l := coreI fl g) (z := z3) (r := r)
    (all' (P := fun fl g => keeps (fun r => base fl g r || decide (r = 0)) (coreI fl g)) rfl) h
  have ⟨k4, a4⟩ := runs_ka (coreI fl g) z3
  generalize runs (coreI fl g) z3 = z4 at *
  rw [ne (gr fl g 21) (by simp), p21, ne (gr fl g 19) (by simp), p19, ne (gr fl g 20) (by simp), p20, r22, r23, ne (v fl 18) (by simp), e2 (v fl 18) (by simp), e123 0 (by simp)] at c18
  rw [e123 (v fl 17) (by simp)] at c17
  have O : ∀ i, i < 16 → el 32 (z4.z (v fl 18)) i = BitVec.ofNat 32 (go c k (min (16 * g + (i + 1)) n) p).last := fun i hi => by
    rw [c18, ← e123 10 (.inl (by cases fl <;> rfl))]
    exact group16_ok hg n64 sy s176 nb ofs pos C3.z10 rfl h23 h22 room C3.z12 C3.z11 C3.z6 C3.z7 C3.z2 L G.last hi
  clear c18
  have e14 : ∀ r, base fl g r = true ∨ r = 0 → z4.z r = s.zs.z r := fun r h => (e4 r (by rcases h with h | h <;> simp [h])).trans (e123 r (by rcases h with h | h <;> simp [h]))
  have C4 : Const fl z4.z := C.base (g := g) fun r h => e14 r (.inl h)
  have o32 : ∀ i, (go c k (min (16 * g + (i + 1)) n) p).last < W32 := fun i => small _ (Nat.min_le_right ..)
  simp only [storeI, List.append_assoc]
  refine vs_ok _ ?_
  rw [scr_zs, scr_set]
  generalize hz5 : runs (if fl = true then flatI g else []) z4 = z5
  have ⟨k5, a5⟩ : z5.k = z4.k ∧ z5.a = z4.a := hz5 ▸ runs_ka _ z4
  have e5 : ∀ r, base fl g r = true ∨ r = v fl 17 ∨ r = v fl 18 → z5.z r = z4.z r := fun r h => by
    rw [← hz5]
    refine runs_keep (K := fun r => base fl g r || decide (r = v fl 17) || decide (r = v fl 18))
      (all' (P := fun fl g => keeps (fun r => base fl g r || decide (r = v fl 17) || decide (r = v fl 18)) (if fl = true then flatI g else [])) rfl) ?_
    rcases h with h | h | h <;> simp [h]
  -- What goes into the array.
  have val : ∀ i, i < 16 → 16 * g + i < n → (el 32 (z5.z (if fl then 0 else 18)) i).toNat = offv fl c k p (16 * g + i) := fun i hi lt => by
    have o := o32 i
    rw [show min (16 * g + (i + 1)) n = 16 * g + i + 1 by omega] at o
    cases fl with
    | false =>
      rw [← hz5]
      refine (congrArg BitVec.toNat (O i hi)).trans ?_
      rw [BitVec.toNat_ofNat, show min (16 * g + (i + 1)) n = 16 * g + i + 1 by omega]; exact Nat.mod_eq_of_lt o
    | true =>
      rw [← hz5]
      have t := (c.tok (k + (16 * g + i))).isLt
      have := flat_ok (g := g) (z := z4) (f := toks c k n) C4 hg (by rw [e14 13 (.inl rfl)]; exact tok rfl) (fun i _ => by unfold toks; split <;> omega) (fun i hi => ⟨O i hi, o32 i⟩) hi
      refine (congrArg BitVec.toNat this).trans ?_
      rw [BitVec.toNat_ofNat, toks, ite_eq_left lt, show min (16 * g + (i + 1)) n = 16 * g + i + 1 by omega]
      exact Nat.mod_eq_of_lt (by omega)
  generalize (if fl then 0 else 18 : Fin 32) = R5 at *
  simp only [List.cons_append, List.nil_append, V.ln]
  refine .i (by cases dl <;> (zr_ok; omega)) ?_
  have st1 : Asm.next W (scr dl s a b c1 zf cf lf z5) (.avx (.sta (64 + 64 * g) R5)) = scr dl s a b c1 zf cf lf { z5 with a := put z5.a (64 + 64 * g) 64 (el 8 (z5.z R5)) } := by cases dl <;> rfl
  rw [st1]
  refine .i trivial ?_
  have st2 : ∀ z, Asm.next W (scr dl s a b c1 zf cf lf z) (.avx (.reg .permd 0 8 (v fl 18) 0)) = scr dl s a b c1 zf cf lf (z.setz 0 (perm 32 16 (z.z 8) (z.z (v fl 18)))) := by intro z; cases dl <;> rfl
  rw [st2]
  have n0 : ∀ r, base fl g r = true ∨ r = v fl 17 → r ≠ 0 := fun r h => by
    have := List.all_eq_true.1 (all' (P := fun fl g => (List.finRange 32).all fun r => !(base fl g r || decide (r = v fl 17)) || !decide (r = 0)) rfl) r (List.mem_finRange r)
    have t : (base fl g r || decide (r = v fl 17)) = true := by rcases h with h | h <;> simp [h]
    rw [t] at this; simpa using this
  have C5 : Const fl z5.z := C4.base (g := g) fun r h => e5 r (.inl h)
  have keep : ∀ r, base fl g r = true → (if r = 0 then perm 32 16 (z5.z 8) (z5.z (v fl 18)) else z5.z r) = s.zs.z r := fun r h => by
    rw [ite_eq_right (n0 r (.inl h)), e5 r (.inl h), e14 r (.inl h)]
  refine next _ _ _ _ _ _ _ (C.base (g := g) keep) (fun lt => ?_) ⟨fun i hi => ?_, fun i hi => ?_, fun i hi => ?_, fun x hx => ?_⟩
  · refine Src.of ⟨sy, nb, ofs, pos, mask, tok⟩ (fun r h => keep r ?_) ?_
    · simp only [base, Bool.or_eq_true, Bool.and_eq_true] at h ⊢; rcases h with h | h
      · exact .inl h
      · exact .inr ⟨decide_eq_true lt, h.2⟩
    · show z5.k 2 = _
      rw [k5, k4, k3, k2, k1]
  · show el 32 (perm 32 16 (z5.z 8) (z5.z (v fl 18))) i = _
    rw [perm, el_els (by decide) (by decide) hi, C5.z8 i hi, e5 (v fl 18) (by simp), O 15 (by decide)]; rfl
  · show ∃ l, l < 16 ∧ _ ≤ (el 32 (if v fl 17 = 0 then _ else z5.z (v fl 17)) l).toNat
    rw [ite_eq_right (n0 _ (.inr rfl)), e5 (v fl 17) (by simp), c17]
    by_cases old : i ≤ min (16 * g) n
    · obtain ⟨l, hl, h⟩ := G.most i old
      refine ⟨l, hl, ?_⟩
      rw [el_maxud hl]; split <;> omega
    · refine ⟨i - 1 - 16 * g, by omega, ?_⟩
      have o := o32 (i - 1 - 16 * g)
      have w := congrArg BitVec.toNat (O (i - 1 - 16 * g) (by omega))
      rw [show min (16 * g + (i - 1 - 16 * g + 1)) n = i by omega] at w o
      rw [BitVec.toNat_ofNat, Nat.mod_eq_of_lt o] at w
      rw [el_maxud (by omega), ← w]; split <;> omega
  · show Asm.le (put z5.a (64 + 64 * g) 64 (el 8 (z5.z R5))) (64 + 4 * i) 4 = _
    by_cases old : i < min (16 * g) n
    · rw [le_sta_off (by omega), a5, a4, a3, a2, a1]; exact G.arr i old
    · have := val (i - 16 * g) (by omega) (by omega)
      rw [el_nat, show 16 * g + (i - 16 * g) = i by omega] at this
      rw [le_sta (by omega) (by omega), ← this, show 8 * (64 + 4 * i - (64 + 64 * g)) = 32 * (i - 16 * g) by omega]
  · show put z5.a (64 + 64 * g) 64 (el 8 (z5.z R5)) x = _
    simp only [put]; rw [ite_eq_right (by omega), a5, a4, a3, a2, a1]; exact G.rest x hx
end Minlz.Simd.AVX512
