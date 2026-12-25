import Minlz.Simd.AVX512.Window
/-! The code of a batch that finds the offsets of a group of 16 operations. -/
namespace Minlz.Simd.AVX512
open Minlz.Asm Minlz.AMD64
set_option maxHeartbeats 1000000
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {m0 : Nat → Byte} {Q : St → Prop} {code : Lab → List (Ln Lab)} {c' : List (Ln Lab)} {fl en : Bool} {dl : Rs} {b : Bat} {n : Nat}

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
/-- What the registers say of the operations, up to 64. -/
structure Src (fl en : Bool) (b : Bat) (zs : Zs) : Prop where
  sym : Has 8 64 (zs.z (v fl 13)) b.S
  nb : Has 8 64 (zs.z (v fl 14)) b.B
  ofs : Has 8 64 (zs.z (v fl 15)) fun j => sum (fun i => b.B (j / 8 * 8 + i)) (j % 8)
  pos : Has 64 8 (zs.z (v fl 16)) fun i => b.bit + sum b.B (8 * i)
  mask : ∀ i, i < 64 → (zs.k 2).getLsbD i = b.O i
  ents : ∀ i, i < 64 → (en && (zs.k 3).getLsbD i) = b.E i
  tok : fl = true → Has 8 64 (zs.z 13) b.T
theorem Src.of {zs zs' : Zs} (h : Src fl en b zs) (e : ∀ r, base fl 0 r = true → zs'.z r = zs.z r) (e' : ∀ r, r ≠ 1 → zs'.k r = zs.k r) : Src fl en b zs' := by
  obtain ⟨h1, h2, h3, h4, h5, h7, h6⟩ := h
  refine ⟨?_, ?_, ?_, ?_, e' 2 (by decide) ▸ h5, e' 3 (by decide) ▸ h7, fun f => ?_⟩
  · rw [e _ (by cases fl <;> rfl)]; exact h1
  · rw [e _ (by cases fl <;> rfl)]; exact h2
  · rw [e _ (by cases fl <;> rfl)]; exact h3
  · rw [e _ (by cases fl <;> rfl)]; exact h4
  · subst f; rw [e 13 rfl]; exact h6 rfl
/-- What the first `g` groups have left: the last offset, one that is not less than any, nor than the last one before the batch, and all of them in the array. With a phrase book, the numbers of the
entries are in another one, and a third one has zeros. -/
structure Got (fl en : Bool) (b : Bat) (n : Nat) (a0 : Nat → Byte) (g : Nat) (zs : Zs) : Prop where
  last : ∀ i, i < 16 → el 32 (zs.z 0) i = BitVec.ofNat 32 (b.off (16 * g))
  most : ∀ i, i ≤ min (16 * g) n → ∃ l, l < 16 ∧ b.off i ≤ (el 32 (zs.z (v fl 17)) l).toNat
  arr : ∀ i, i < min (16 * g) n → le zs.a (64 + 4 * i) 4 = b.arr fl i
  nums : en = true → ∀ i, i < min (16 * g) n → le zs.a (832 + 4 * i) 4 = b.val i ∧ le zs.a (576 + 4 * i) 4 = 0
  rest : ∀ x, ¬ (64 ≤ x ∧ x < 320) → ¬ (en = true ∧ 576 ≤ x ∧ x < 1088) → zs.a x = a0 x
  ents : ∀ i, i < 64 → (en && (zs.k 3).getLsbD i) = b.E i
/-- What Go has checked of the operations. -/
structure Pre (b : Bat) (n R nr : Nat) (W : World) (m : Nat → Byte) : Prop where
  ok : b.Ok n
  n64 : n ≤ 64
  small : ∀ i, b.off i < W32
  room : b.pos n ≤ 8 * nr
  top : R + nr < 281474976710656
  ro : ∀ a, R ≤ a → a < R + nr → W.ro a 1
  raw : ∀ i, i < nr → m (R + i) = b.raw i
/-- How much of the arrays the batch needs. -/
@[reducible] def room (en : Bool) : Nat := if en then 1088 else 320

/-! ### The code -/
theorem scr_zs {s : St} {a b c1 : Nat} {zf cf lf : Option Bool} {z : Zs} : (scr dl s a b c1 zf cf lf z).zs = z := by cases dl <;> rfl
theorem scr_set {s : St} {a b c1 : Nat} {zf cf lf : Option Bool} {z z' : Zs} : { scr dl s a b c1 zf cf lf z with zs := z' } = scr dl s a b c1 zf cf lf z' := by cases dl <;> rfl
def storeI (fl en : Bool) (g : Nat) : List (Ln Lab) := (if fl then flatI g else []).map V.ln ++ ((if en then [.i (.avx (.sta (832 + 64 * g) (gr fl g 22))), .i (.avx (.sta (576 + 64 * g) 1))] else []) ++
  [.i (.avx (.sta (64 + 64 * g) (if fl then 0 else 18))), V.ln ⟨.permd, 0, 8, v fl 18, 0⟩])
/-- The mask for the group of those that copy an entry. -/
def entsI (en : Bool) (g : Nat) : List (Ln Lab) := if en && !decide (g = 0) then [.i (.avx (.kshr 1 3 (16 * g)))] else []
def groupI (dl : Rs) (fl en : Bool) (g : Nat) : List (Ln Lab) :=
  (lastsI fl (if g = 0 then 2 else 1)).map V.ln ++ ((partsI fl g).map V.ln ++ (windowI dl fl g ++ ((coreI fl en g).map V.ln ++ (entsI en g ++ ((lastI fl en g).map V.ln ++ storeI fl en g)))))
theorem ents_ok {g a b' c1 : Nat} {zf cf lf : Option Bool} {s : St} {z : Zs} {c2 : List (Ln Lab)} (hg : g < 4) (he : ∀ i, i < 64 → (en && (z.k 3).getLsbD i) = b.E i)
    (h : ∀ k', (∀ i, i < 16 → (en && (k' (gk g)).getLsbD i) = b.E (16 * g + i)) → (∀ r, r ≠ 1 → k' r = z.k r) → Asm.Run code W Q c2 (scr dl s a b' c1 zf cf lf { z with k := k' })) :
    Asm.Run code W Q (entsI en g ++ c2) (scr dl s a b' c1 zf cf lf z) := by
  have h0 := h z.k
  have ez : ({ z with k := z.k } : Zs) = z := rfl
  rw [ez] at h0
  unfold entsI
  cases en with
  | false => exact h0 (fun i hi => he _ (by omega)) fun _ _ => rfl
  | true =>
    by_cases g0 : g = 0
    · subst g0
      exact h0 (fun i hi => by rw [show 16 * 0 + i = i by omega]; exact he _ (by omega)) fun _ _ => rfl
    · rw [show (true && !decide (g = 0)) = true by simp [g0], ite_eq_left rfl]
      refine .i trivial ?_
      have st : Asm.next W (scr dl s a b' c1 zf cf lf z) (.avx (.kshr 1 3 (16 * g))) = scr dl s a b' c1 zf cf lf { z with k := fun r => if r = 1 then z.k 3 >>> (16 * g) else z.k r } := by cases dl <;> rfl
      rw [st]
      refine h _ (fun i hi => ?_) fun r hr => ite_eq_right hr
      rw [show gk g = 1 from ite_eq_right g0]
      show (_ && (if (1 : Fin 8) = 1 then z.k 3 >>> (16 * g) else _).getLsbD i) = _
      rw [ite_eq_left rfl, BitVec.getLsbD_ushiftRight]; exact he _ (by omega)

theorem group_ok {R nr g : Nat} {a0 : Nat → Byte} {s : St} (P : Pre b n R nr W s.m) (h4 : s.g 4 = R) (h5 : s.g 5 = nr) (hg : g < 4) (C : Const fl s.zs.z) (S : Src fl en b s.zs)
    (G : Got fl en b n a0 g s.zs) (hk : ∀ i, i < 16 → (s.zs.k (if g = 0 then 2 else 1)).getLsbD i = b.O (16 * g + i)) (harr : room en ≤ 8 * W.arr)
    (next : ∀ a b' c1 zf cf lf zs, Const fl zs.z → (g < 3 → Src fl en b zs) → Got fl en b n a0 (g + 1) zs → Asm.Run code W Q c' (scr dl s a b' c1 zf cf lf zs)) :
    Asm.Run code W Q (groupI dl fl en g ++ c') s := by
  obtain ⟨ok, n64, small, room, top, ro, raw⟩ := P
  -- Which registers the parts leave alone.
  have all : ∀ {P : Nat → Prop}, P 0 → P 1 → P 2 → P 3 → P g := fun a b c d => by
    rcases (by omega : g = 0 ∨ g = 1 ∨ g = 2 ∨ g = 3) with rfl | rfl | rfl | rfl <;> assumption
  have all' : ∀ {P : Bool → Nat → Bool}, (([false, true].all fun f => P f 0 && P f 1 && P f 2 && P f 3)) = true → P fl g = true := fun h => by
    simp only [List.all_cons, List.all_nil, Bool.and_eq_true, Bool.and_true] at h
    cases fl
    · exact all (P := fun g => _ = true) h.1.1.1.1 h.1.1.1.2 h.1.1.2 h.1.2
    · exact all (P := fun g => _ = true) h.2.1.1.1 h.2.1.1.2 h.2.1.2 h.2.2
  have allE : ∀ {P : Bool → Bool → Nat → Bool}, (([false, true].all fun e => [false, true].all fun f => P f e 0 && P f e 1 && P f e 2 && P f e 3)) = true → P fl en g = true := fun {P} h => by
    refine all' (P := fun f g => P f en g) ?_
    simp only [List.all_cons, List.all_nil, Bool.and_true, Bool.and_eq_true] at h ⊢
    cases en
    · exact h.1
    · exact h.2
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
  obtain ⟨sy, nb, ofs, pos, mask, ents, tok⟩ := S
  rw [e1 (v fl 13) (by cases fl <;> rfl)] at p19; rw [e1 (v fl 14) (by cases fl <;> rfl)] at p20; rw [e1 (v fl 15) (by cases fl <;> rfl), e1 10 (by cases fl <;> rfl), e1 (v fl 16) (by cases fl <;> rfl)] at p21
  rw [e1 (v fl 16) (by cases fl <;> rfl)] at pq
  -- Where the raw bits of the group begin.
  have le : b.pos (16 * g) ≤ 8 * nr := Nat.le_trans (ok.pos _) room
  have hP : (z2.z (gq fl g)).toNat % 256 ^ 8 = b.pos (16 * g) := by
    have : (el 64 (z2.z (gq fl g)) 0).toNat = b.pos (16 * g) := by
      rw [pq, el_align (n := 8) rfl (by decide) (by decide), ite_eq_left (by omega), Nat.zero_add, pos _ (by omega), BitVec.toNat_ofNat]
      unfold Bat.pos at le ⊢
      dsimp only
      rw [show 8 * (2 * g) = 16 * g by omega]
      exact Nat.mod_eq_of_lt (by omega)
    rw [el_nat] at this; simpa using this
  refine window_ok (s := { s with zs := z2 }) h4 h5 hP (by omega) top ro raw fun a b' c1 zf cf lf kk w22 w23 h22 h23 => ?_
  generalize hz3 : ((z2.setk 1 kk).setz (gr fl g 22) w22).setz (gr fl g 23) w23 = z3
  have n22 : gr fl g 22 ≠ gr fl g 23 := by
    have := all' (P := fun fl g => !decide (gr fl g 22 = gr fl g 23)) rfl
    simpa using this
  have e3 : ∀ r, r ≠ gr fl g 22 → r ≠ gr fl g 23 → z3.z r = z2.z r := fun r a b => by
    rw [← hz3]; simp only [Zs.setz, Zs.setk]; rw [ite_eq_right b, ite_eq_right a]
  have r22 : z3.z (gr fl g 22) = w22 := by
    rw [← hz3]; show (if _ then _ else if _ then _ else _) = _; rw [ite_eq_right n22, ite_eq_left rfl]
  have r23 : z3.z (gr fl g 23) = w23 := by rw [← hz3]; show (if _ then _ else _) = _; rw [ite_eq_left rfl]
  have k3 : ∀ r, r ≠ 1 → z3.k r = z2.k r := fun r h => by rw [← hz3]; exact ite_eq_right h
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
  -- The mask of those that copy an entry.
  have e4 := fun r h => runs_keep (K := fun r => base fl g r || decide (r = 0) || decide (r = v fl 17) || decide (r = v fl 18)) (l := coreI fl en g) (z := z3) (r := r)
    (allE (P := fun fl en g => keeps (fun r => base fl g r || decide (r = 0) || decide (r = v fl 17) || decide (r = v fl 18)) (coreI fl en g)) rfl) h
  have ⟨k4, a4⟩ := runs_ka (coreI fl en g) z3
  generalize hz4 : runs (coreI fl en g) z3 = z4 at e4 k4 a4
  have old : ∀ r, r ≠ 1 → z4.k r = s.zs.k r := fun r hr => by rw [k4, k3 r hr, k2, k1]
  refine ents_ok hg (fun i hi => by rw [old 3 (by decide)]; exact ents i hi) fun k' hk' kk' => ?_
  have kk' : ∀ r, r ≠ 1 → k' r = s.zs.k r := fun r hr => (kk' r hr).trans (old r hr)
  refine vs_ok _ ?_
  rw [scr_zs, scr_set]
  have ⟨c22, c18, c17⟩ := core_ok (en := en) (k := k') hg hz4
  clear hz4
  have e6 := fun r h => runs_keep (K := fun r => base fl g r || decide (r = 0)) (l := lastI fl en g) (z := { z4 with k := k' }) (r := r)
    (allE (P := fun fl en g => keeps (fun r => base fl g r || decide (r = 0)) (lastI fl en g)) rfl) h
  have ⟨k6, a6⟩ := runs_ka (lastI fl en g) { z4 with k := k' }
  have e4 : ∀ r, base fl g r = true ∨ r = 0 → (runs (lastI fl en g) { z4 with k := k' }).z r = z3.z r := fun r h =>
    (e6 r (by rcases h with h | h <;> simp [h])).trans (e4 r (by rcases h with h | h <;> simp [h]))
  clear e6
  have k6 : ∀ r, r ≠ 1 → (runs (lastI fl en g) { z4 with k := k' }).k r = s.zs.k r := fun r h => by rw [k6]; exact kk' r h
  have a6 : (runs (lastI fl en g) { z4 with k := k' }).a = s.zs.a := by rw [a6]; show z4.a = _; rw [a4, a3, a2, a1]
  generalize runs (lastI fl en g) { z4 with k := k' } = z4 at c22 c18 c17 e4 k6 a6 ⊢
  rw [ne (gr fl g 21) (by simp), p21, ne (gr fl g 19) (by simp), p19, ne (gr fl g 20) (by simp), p20, r22, r23] at c22
  rw [ne (v fl 18) (by simp), e2 (v fl 18) (by simp), e123 0 (by simp)] at c18
  rw [e123 (v fl 17) (by simp)] at c17
  have O := group16_ok (en := en) (k := k' (gk g)) ok hg sy nb ofs pos C3.z10 hk' rfl h23 h22 room C3.z12 C3.z11 C3.z6 C3.z7 C3.z2 L G.last
  dsimp only at O
  rw [← e123 10 (.inl (by cases fl <;> rfl))] at c22
  rw [← c22, ← c18] at O
  have N : ∀ i, i < 16 → el 32 (z4.z (gr fl g 22)) i = BitVec.ofNat 32 (b.val (16 * g + i)) := fun i hi => (O i hi).1
  have O : ∀ i, i < 16 → el 32 (z4.z (v fl 18)) i = BitVec.ofNat 32 (b.off (16 * g + (i + 1))) := fun i hi => (O i hi).2
  clear c18 c22
  have e14 : ∀ r, base fl g r = true ∨ r = 0 → z4.z r = s.zs.z r := fun r h => (e4 r h).trans (e123 r (by rcases h with h | h <;> simp [h]))
  have C4 : Const fl z4.z := C.base (g := g) fun r h => e14 r (.inl h)
  have o32 : ∀ i, b.off (16 * g + (i + 1)) < W32 := fun i => small _
  simp only [storeI, List.append_assoc]
  refine vs_ok _ ?_
  rw [scr_zs, scr_set]
  generalize hz5 : runs (if fl = true then flatI g else []) z4 = z5
  have ⟨k5, a5⟩ : z5.k = z4.k ∧ z5.a = z4.a := hz5 ▸ runs_ka _ z4
  have e5 : ∀ r, base fl g r = true ∨ r = v fl 17 ∨ r = v fl 18 ∨ r = gr fl g 22 → z5.z r = z4.z r := fun r h => by
    rw [← hz5]
    refine runs_keep (K := fun r => base fl g r || decide (r = v fl 17) || decide (r = v fl 18) || decide (r = gr fl g 22))
      (all' (P := fun fl g => keeps (fun r => base fl g r || decide (r = v fl 17) || decide (r = v fl 18) || decide (r = gr fl g 22)) (if fl = true then flatI g else [])) rfl) ?_
    rcases h with h | h | h | h <;> simp [h]
  -- What goes into the array.
  have val : ∀ i, i < 16 → (el 32 (z5.z (if fl then 0 else 18)) i).toNat = b.arr fl (16 * g + i) := fun i hi => by
    have o := o32 i
    cases fl with
    | false =>
      rw [← hz5]
      refine (congrArg BitVec.toNat (O i hi)).trans ?_
      rw [BitVec.toNat_ofNat]; exact Nat.mod_eq_of_lt o
    | true =>
      rw [← hz5]
      have := flat_ok (g := g) (z := z4) (f := b.T) C4 hg (by rw [e14 13 (.inl rfl)]; exact tok rfl) (fun i _ => ok.tok i) (fun i hi => ⟨O i hi, o32 i⟩) hi
      refine (congrArg BitVec.toNat this).trans ?_
      rw [BitVec.toNat_ofNat]
      exact Nat.mod_eq_of_lt (by omega)
  have num : ∀ i, i < 16 → (el 32 (z5.z (gr fl g 22)) i).toNat = b.val (16 * g + i) := fun i hi => by
    rw [e5 _ (by simp), N i hi, BitVec.toNat_ofNat]; exact Nat.mod_eq_of_lt (ok.val_lt _)
  generalize (if fl then 0 else 18 : Fin 32) = R5 at *
  have C5 : Const fl z5.z := C4.base (g := g) fun r h => e5 r (.inl h)
  have harr2 : 64 + 64 * g + 64 ≤ 8 * W.arr := by revert harr; cases en <;> (intro harr; simp only [AVX512.room, ite_true, ite_false, Bool.false_eq_true] at harr; omega)
  have a5 : z5.a = s.zs.a := by rw [a5, a6]
  -- The arrays that only loops with a phrase book have.
  have more : ∀ c2, (∀ a', (en = true → ∀ i, i < 16 → Asm.le a' (832 + 4 * (16 * g + i)) 4 = b.val (16 * g + i) ∧ Asm.le a' (576 + 4 * (16 * g + i)) 4 = 0) →
        (∀ x, ¬ (en = true ∧ (832 + 64 * g ≤ x ∧ x < 832 + 64 * g + 64 ∨ 576 + 64 * g ≤ x ∧ x < 576 + 64 * g + 64)) → a' x = s.zs.a x) → Asm.Run code W Q c2 (scr dl s a b' c1 zf cf lf { z5 with a := a' })) →
      Asm.Run code W Q ((if en then [.i (.avx (.sta (832 + 64 * g) (gr fl g 22))), .i (.avx (.sta (576 + 64 * g) 1))] else []) ++ c2) (scr dl s a b' c1 zf cf lf z5) := by
    intro c2 h
    cases en with
    | false => exact h z5.a (fun h => by cases h) fun x _ => by rw [a5]
    | true =>
      simp only [AVX512.room, ite_true, List.cons_append, List.nil_append] at harr ⊢
      refine .i (by cases dl <;> (zr_ok; omega)) (.i (by cases dl <;> (zr_ok; omega)) ?_)
      have st : Asm.next W (Asm.next W (scr dl s a b' c1 zf cf lf z5) (.avx (.sta (832 + 64 * g) (gr fl g 22)))) (.avx (.sta (576 + 64 * g) 1)) =
          scr dl s a b' c1 zf cf lf { z5 with a := put (put z5.a (832 + 64 * g) 64 (el 8 (z5.z (gr fl g 22)))) (576 + 64 * g) 64 (el 8 (z5.z 1)) } := by cases dl <;> rfl
      rw [st]
      refine h _ (fun _ i hi => ⟨?_, ?_⟩) fun x hx => ?_
      · rw [le_sta_off (by omega), le_sta (by omega) (by omega), ← num i hi, el_nat, show 8 * (832 + 4 * (16 * g + i) - (832 + 64 * g)) = 32 * i by omega]
      · rw [le_sta (by omega) (by omega), C5.z1]; simp
      · simp only [put]; rw [ite_eq_right (by simp only [true_and] at hx; omega), ite_eq_right (by simp only [true_and] at hx; omega), a5]
  refine more _ fun a' nums rest' => ?_
  simp only [List.cons_append, List.nil_append, V.ln]
  refine .i (by cases dl <;> (zr_ok; omega)) ?_
  have st1 : Asm.next W (scr dl s a b' c1 zf cf lf { z5 with a := a' }) (.avx (.sta (64 + 64 * g) R5)) = scr dl s a b' c1 zf cf lf { z5 with a := put a' (64 + 64 * g) 64 (el 8 (z5.z R5)) } := by cases dl <;> rfl
  rw [st1]
  refine .i trivial ?_
  have st2 : ∀ z, Asm.next W (scr dl s a b' c1 zf cf lf z) (.avx (.reg .permd 0 8 (v fl 18) 0)) = scr dl s a b' c1 zf cf lf (z.setz 0 (perm 32 16 (z.z 8) (z.z (v fl 18)))) := by intro z; cases dl <;> rfl
  rw [st2]
  have n0 : ∀ r, base fl g r = true ∨ r = v fl 17 → r ≠ 0 := fun r h => by
    have := List.all_eq_true.1 (all' (P := fun fl g => (List.finRange 32).all fun r => !(base fl g r || decide (r = v fl 17)) || !decide (r = 0)) rfl) r (List.mem_finRange r)
    have t : (base fl g r || decide (r = v fl 17)) = true := by rcases h with h | h <;> simp [h]
    rw [t] at this; simpa using this
  have keep : ∀ r, base fl g r = true → (if r = 0 then perm 32 16 (z5.z 8) (z5.z (v fl 18)) else z5.z r) = s.zs.z r := fun r h => by
    rw [ite_eq_right (n0 r (.inl h)), e5 r (.inl h), e14 r (.inl h)]
  have elsewhere : ∀ o w, o + w ≤ 64 + 64 * g → Asm.le a' o w = Asm.le s.zs.a o w := fun o w h => le_congr fun j hj => rest' _ (by omega)
  refine next _ _ _ _ _ _ _ (C.base (g := g) keep) (fun lt => ?_) ⟨fun i hi => ?_, fun i hi => ?_, fun i hi => ?_, fun en1 i hi => ?_, fun x hx hx' => ?_, fun i hi => ?_⟩
  · refine Src.of ⟨sy, nb, ofs, pos, mask, ents, tok⟩ (fun r h => keep r ?_) fun r hr => ?_
    · simp only [base, Bool.or_eq_true, Bool.and_eq_true] at h ⊢; rcases h with h | h
      · exact .inl h
      · exact .inr ⟨decide_eq_true lt, h.2⟩
    · show z5.k r = _
      rw [k5, k6 r hr]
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
      rw [show 16 * g + (i - 1 - 16 * g + 1) = i by omega] at w o
      rw [BitVec.toNat_ofNat, Nat.mod_eq_of_lt o] at w
      rw [el_maxud (by omega), ← w]; split <;> omega
  · show Asm.le (put a' (64 + 64 * g) 64 (el 8 (z5.z R5))) (64 + 4 * i) 4 = _
    by_cases old : i < min (16 * g) n
    · rw [le_sta_off (by omega), elsewhere _ _ (by omega)]; exact G.arr i old
    · have := val (i - 16 * g) (by omega)
      rw [el_nat, show 16 * g + (i - 16 * g) = i by omega] at this
      rw [le_sta (by omega) (by omega), ← this, show 8 * (64 + 4 * i - (64 + 64 * g)) = 32 * (i - 16 * g) by omega]
  · show Asm.le (put a' (64 + 64 * g) 64 (el 8 (z5.z R5))) (832 + 4 * i) 4 = _ ∧ Asm.le (put a' (64 + 64 * g) 64 (el 8 (z5.z R5))) (576 + 4 * i) 4 = _
    rw [le_sta_off (by omega), le_sta_off (by omega)]
    by_cases old : i < min (16 * g) n
    · rw [le_congr (m := a') (m' := s.zs.a) (x := 832 + 4 * i) fun j hj => rest' _ (by omega), le_congr (m := a') (m' := s.zs.a) (x := 576 + 4 * i) fun j hj => rest' _ (by omega)]
      exact G.nums en1 i old
    · have := nums en1 (i - 16 * g) (by omega)
      rwa [show 16 * g + (i - 16 * g) = i by omega] at this
  · show put a' (64 + 64 * g) 64 (el 8 (z5.z R5)) x = _
    simp only [put]; rw [ite_eq_right (by omega), rest' _ (fun h => hx' ⟨h.1, by omega⟩)]; exact G.rest x hx hx'
  · show (en && (z5.k 3).getLsbD i) = _
    rw [k5, k6 3 (by decide)]; exact ents i hi
end Minlz.Simd.AVX512
