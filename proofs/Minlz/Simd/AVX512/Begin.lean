import Minlz.Simd.AVX512.Groups
/-! A whole batch of up to 64 operations, up to the copies: what it leaves in the arrays and the slots. -/
namespace Minlz.Simd.AVX512
open Minlz.Asm Minlz.AMD64
set_option maxHeartbeats 1000000
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {m0 : Nat → Byte} {Q : St → Prop} {code : Lab → List (Ln Lab)} {c' : List (Ln Lab)} {fl : Bool} {dl : Rs} {c : Chunk} {k n : Nat} {p : Pos}

/-! ### Blocks without a phrase book -/
/-- What Go has checked of the operations. -/
structure Reads (c : Chunk) (k n : Nat) (p : Pos) (R nr : Nat) (W : World) (m : Nat → Byte) : Prop where
  n64 : n ≤ 64
  s176 : ∀ i, i < n → symOf c k p i < 176
  small : ∀ i, i ≤ n → (go c k i p).last < W32
  room : bitOf c k p n ≤ 8 * nr
  top : R + nr < 281474976710656
  ro : ∀ a, R ≤ a → a < R + nr → W.ro a 1
  raw : ∀ i, i < nr → m (R + i) = c.raw i
theorem Reads.pre {R nr : Nat} {m : Nat → Byte} (P : Reads c k n p R nr W m) : Pre (ofPlain c k n p) n R nr W m :=
  ⟨plain_ok P.s176, P.n64, fun i => by rw [plain_off]; exact P.small _ (Nat.min_le_right ..), by rw [plain_pos (Nat.le_refl n)]; exact P.room, P.top, P.ro, P.raw⟩
/-- The offset that the array has for operation `i`: in a flat block it is at least as large as the match is long, or 32. -/
def offv (fl : Bool) (c : Chunk) (k : Nat) (p : Pos) (i : Nat) : Nat :=
  if fl then max (min ((c.tok (k + i)).toNat / 4) 32) (go c k (i + 1) p).last else (go c k (i + 1) p).last
/-- What all groups have left. -/
structure Ends (fl : Bool) (c : Chunk) (k n : Nat) (p : Pos) (a0 : Nat → Byte) (zs : Zs) : Prop where
  last : ∀ i, i < 16 → el 32 (zs.z 0) i = BitVec.ofNat 32 (go c k n p).last
  most : ∀ i, i ≤ n → ∃ l, l < 16 ∧ (go c k i p).last ≤ (el 32 (zs.z (v fl 17)) l).toNat
  arr : ∀ i, i < n → le zs.a (64 + 4 * i) 4 = offv fl c k p i
  rest : ∀ x, ¬ (64 ≤ x ∧ x < 320) → zs.a x = a0 x
theorem Got.ends {a0 : Nat → Byte} {zs : Zs} (G : Got fl false (ofPlain c k n p) n a0 4 zs) (n64 : n ≤ 64) : Ends fl c k n p a0 zs := by
  refine ⟨fun i hi => ?_, fun i hi => ?_, fun i hi => ?_, fun x hx => G.rest x hx (fun h => by cases h.1)⟩
  · rw [G.last i hi, plain_off, show min (16 * 4) n = n by omega]
  · have := G.most i (by omega); rwa [plain_off, show min i n = i by omega] at this
  · rw [G.arr i (by omega), Bat.arr, offv, plain_off, show min (i + 1) n = i + 1 by omega]
    show (if fl then max (min (toks c k n i / 4) 32) _ else _) = _
    rw [toks, ite_eq_left hi]

/-! ### From the symbols to the offsets -/
def offsI (dl : Rs) (fl : Bool) : List (Ln Lab) := takeI dl (v fl 13) 2 3 ++ ((bitsI fl).map V.ln ++ (posI dl fl ++ groupsI dl fl false))
/-- The slots after a batch: where the next one reads its raw bits and its symbols. -/
@[reducible] def slots (s : St) (sy bit : Nat) : St := setg (setg s 3 sy) 0 bit
theorem offs_ok {B R nr : Nat} {a0 : Nat → Byte} {s : St} (P : Reads c k n p R nr W s.m) (h4 : s.g 4 = R) (h5 : s.g 5 = nr) (hx : s.ax = n) (harr : 320 ≤ 8 * W.arr)
    (h3 : s.g 3 = B + p.sym) (h0 : s.g 0 = p.bit) (top : B + (p.sym + cnt (hasOff c k) n) < 281474976710656)
    (ro : ∀ i, i < cnt (hasOff c k) n → W.ro (B + (p.sym + i)) 1) (hf : ∀ i, i < cnt (hasOff c k) n → s.m (B + (p.sym + i)) = c.sym (p.sym + i))
    (ex : ∀ a b c1 zf cf lf zs, Const fl zs.z → Ends fl c k n p a0 zs →
      Asm.Run code W Q (code .exec) (scr dl (slots s (B + (p.sym + cnt (hasOff c k) n)) (bitOf c k p n)) a b c1 zf cf lf zs))
    {a b c1 zf cf lf zs} (C : Const fl zs.z) (hk : ∀ i, i < 64 → (zs.k 2).getLsbD i = offs c k n i) (tok : fl = true → Has 8 64 (zs.z 13) (toks c k n))
    (hl : ∀ i, i < 16 → el 32 (zs.z 0) i = BitVec.ofNat 32 p.last) (hv : zs.z (v fl 17) = zs.z 0) (ha : zs.a = a0) :
    Asm.Run code W Q (offsI dl fl) (scr dl s a b c1 zf cf lf zs) := by
  have n64 := P.n64
  have room := P.room; have top' := P.top
  unfold offsI
  have d13 : 13 ≤ (v fl 13).val ∧ (fl = true → (v fl 13).val ≠ 14) := by cases fl <;> decide
  have ne : fl = true → (13 : Fin 32) ≠ v fl 13 := fun h => by subst h; decide
  have ne0 : (0 : Fin 32) ≠ v fl 13 := by cases fl <;> decide
  have ne17 : v fl 17 ≠ v fl 13 := by cases fl <;> decide
  have pn := plain_pos (c := c) (k := k) (p := p) (Nat.le_refl n)
  refine take_ok (B := B) (q := p.sym) (f := c.sym) (h := hasOff c k) n64 (by rw [scr_g]; exact h3) (by rw [scr_zs]; exact hk) top ro (by rw [scr_m]; exact hf) fun a b c1 zf cf lf x hx' => ?_
  rw [scr_setg, scr_zs]
  refine vs_ok _ ?_
  rw [scr_zs, scr_set]
  have C1 := C.setz (d := v fl 13) (x := x) d13
  have sy : Has 8 64 ((zs.setz (v fl 13) x).z (v fl 13)) (syms c k n p) := by
    intro i hi
    show el 8 (if v fl 13 = v fl 13 then x else _) i = _
    rw [ite_eq_left rfl, hx' i hi, syms, symOf]
    by_cases h : i < n
    · rw [ite_eq_left h]
      by_cases h' : hasOff c k i = true
      · rw [ite_eq_left ⟨h, h'⟩, ite_eq_left h']; simp
      · rw [ite_eq_right (fun x => h' x.2), ite_eq_right h']; rfl
    · rw [ite_eq_right (fun x => h x.1), ite_eq_right h]; rfl
  have nb := bits_ok C1 sy fun i _ => P.pre.ok.s176 i
  have kp := fun r h => runs_keep (K := fun r => ((decide (1 ≤ r.val) && decide (r.val < 13)) || (fl && (decide (r = 13) || decide (r = 14)))) || decide (r = 0) || decide (r = v fl 17) || decide (r = v fl 13))
    (l := bitsI fl) (z := zs.setz (v fl 13) x) (r := r) (by cases fl <;> rfl) h
  have ⟨kk, ka⟩ := runs_ka (bitsI fl) (zs.setz (v fl 13) x)
  generalize runs (bitsI fl) (zs.setz (v fl 13) x) = z1 at *
  have C2 : Const fl z1.z := C1.base (g := 3) fun r h => kp r (by
      have h : ((decide (1 ≤ r.val) && decide (r.val < 13)) || (fl && (decide (r = 13) || decide (r = 14)))) = true := by simpa [base] using h
      rw [h]; rfl)
  refine pos_ok (en := false) (b := ofPlain c k n p) (n := n) P.pre.ok n64 (by rw [scr_zs]; exact C2) (by rw [scr_zs, kp _ (by simp)]; exact sy) (by rw [scr_zs]; exact nb) (by rw [scr_zs, kk, setz_k]; exact hk) (fun _ _ => rfl)
    (fun h => by rw [scr_zs, kp 13 (by simp [h])]; show Has 8 64 (if (13 : Fin 32) = v fl 13 then x else zs.z 13) _; rw [ite_eq_right (ne h)]; exact tok h)
    (by rw [scr_g]; exact h0) (by omega) fun a b c1 zf cf lf zs' C' S e0 e17 ea => ?_
  rw [scr_setg, pn]
  refine groups_ok (en := false) (s := slots s (B + (p.sym + cnt (hasOff c k) n)) (bitOf c k p n)) (R := R) (nr := nr) (a0 := a0) P.pre h4 h5 hx harr
    (fun a b c1 zf cf lf zs C G => ex a b c1 zf cf lf zs C (G.ends n64)) C' S (fun i hi => ?_) (by rw [e17, e0, scr_zs, kp _ (by simp), kp 0 (by simp), setz_ne ne17, setz_ne ne0]; exact hv) ?_
  · rw [e0, scr_zs, kp 0 (by simp)]; show el 32 (if (0 : Fin 32) = v fl 13 then x else zs.z 0) i = _
    rw [ite_eq_right ne0]; exact hl i hi
  · rw [ea, scr_zs, ka, setz_a]; exact ha

/-! ### The literal lengths, and all of a batch -/
/-- What a batch leaves for the copies of `n` operations: what `Got` says, and for each operation the code of its literal length, or in loops for many
escapes, the lengths themselves. -/
structure Lens (mn : Bool) (c : Chunk) (k n : Nat) (p : Pos) (a : Nat → Byte) : Prop where
  code : mn = false → ∀ i, i < n → le a i 1 = llc c (c.tok (k + i)).toNat (go c k i p)
  lit : mn = true → ∀ i, i < n → le a (320 + 2 * i) 2 = (litLen c (c.tok (k + i)).toNat (go c k i p)).1
  mat : mn = true → ∀ i, i < n → le a (448 + 2 * i) 2 = (matchLen c (c.tok (k + i)).toNat (go c k i p)).1
theorem Lens.of {mn : Bool} {a a' : Nat → Byte} (h : Lens mn c k n p a) (n64 : n ≤ 64) (e : ∀ x, ¬ (64 ≤ x ∧ x < 320) → a' x = a x) : Lens mn c k n p a' :=
  ⟨fun m i hi => (le_congr fun j hj => e _ (by omega)).trans (h.code m i hi), fun m i hi => (le_congr fun j hj => e _ (by omega)).trans (h.lit m i hi),
    fun m i hi => (le_congr fun j hj => e _ (by omega)).trans (h.mat m i hi)⟩

/-- Before a batch: the slots have where the streams are read, and register 0 the last offset. -/
structure Ready (fl : Bool) (A : Adrs) (N k : Nat) (p : Pos) (nr : Nat) (s : St) : Prop where
  bx : s.bx = A.tok + k
  f4 : s.f4 = A.tok + N
  g0 : s.g 0 = p.bit
  g2 : s.g 2 = A.ll + p.ll
  g3 : s.g 3 = A.sym + p.sym
  g4 : s.g 4 = A.raw
  g5 : s.g 5 = nr
  const : Const fl s.zs.z
  last : ∀ i, i < 16 → el 32 (s.zs.z 0) i = BitVec.ofNat 32 p.last

def codesI (dl : Rs) (fl : Bool) : List (Ln Lab) := takeI dl (v fl 13) 1 2 ++ [.i (.avx (.sta 0 (v fl 13)))]
def batchI (dl : Rs) (fl : Bool) : List (Ln Lab) := tokI dl fl ++ (codesI dl fl ++ offsI dl fl)
/-- The state after a batch, but for the scratch registers. -/
@[reducible] def after (s : St) (A : Adrs) (n : Nat) (q : Pos) : St := slots (setg { s with ax := n } 2 (A.ll + q.ll)) (A.sym + q.sym) q.bit
theorem batch_ok {N nr : Nat} {F : Pos} {s : St} (E : Env W A N F) (H : A.Has m0 c) (K : Kept W m0 s.m) (P : Reads c k n p A.raw nr W s.m) (harr : 320 ≤ 8 * W.arr) (hn : n = min (N - k) 64) (hk : k ≤ N)
    (le : Le (go c k n p) F) (R : Ready fl A N k p nr s)
    (ex : ∀ a b c1 zf cf lf zs, Const fl zs.z → Ends fl c k n p zs.a zs → Lens false c k n p zs.a →
      Asm.Run code W Q (code .exec) (scr dl (after s A n (go c k n p)) a b c1 zf cf lf zs)) :
    Asm.Run code W Q (batchI dl fl) s := by
  have n64 := P.n64
  obtain ⟨bx, f4, g0, g2, g3, g4, g5, C, hl⟩ := R
  obtain ⟨e1, e2, e3, e4⟩ := go_batch c k p n
  simp only [after, e1, e2, e3] at ex
  have l1 := le.ll; have l2 := le.sym
  rw [e1] at l1; rw [e2] at l2
  have r1 : ∀ i, i < N → W.ro (A.tok + i) 1 := fun i hi => E.tok _ _ (by omega) (by omega)
  have r2 : ∀ i, i < F.ll → W.ro (A.ll + i) 1 := fun i hi => E.ll _ _ (by omega) (by omega)
  have r3 : ∀ i, i < F.sym → W.ro (A.sym + i) 1 := fun i hi => E.sym _ _ (by omega) (by omega)
  have b1 := E.bnd (E.tok (A.tok + N) 8 (by omega) (by omega)) (by decide)
  have b2 := E.bnd (E.ll (A.ll + F.ll) 8 (by omega) (by omega)) (by decide)
  have b3 := E.bnd (E.sym (A.sym + F.sym) 8 (by omega) (by omega)) (by decide)
  have d13 : 13 ≤ (v fl 13).val ∧ (fl = true → (v fl 13).val ≠ 14) := by cases fl <;> decide
  have ne0 : (0 : Fin 32) ≠ v fl 13 := by cases fl <;> decide
  unfold batchI
  refine tok_ok (c := c) (k := k) C f4 bx hn hk (by omega) r1 (fun i hi => (E.byte (i := 0) K (r1 i hi) (by decide)).trans (H.tok i)) fun a b c1 zf cf lf zs C1 z0 z17 za tk m1 m2 => ?_
  unfold codesI
  rw [List.append_assoc]
  refine take_ok (B := A.ll) (q := p.ll) (f := c.ll) (h := hasLit c k) n64 (by rw [scr_g]; exact g2) (by rw [scr_zs]; exact m1) (by omega) (fun i hi => r2 _ (by omega))
    (fun i hi => by rw [scr_m]; exact (E.byte (i := 0) K (r2 _ (by omega)) (by decide)).trans (H.ll _)) fun a b c1 zf cf lf x hx => ?_
  rw [scr_setg, scr_zs]
  refine Run.i (by cases dl <;> (zr_ok; omega)) ?_
  have st1 : ∀ z, Asm.next W (scr dl (setg { s with ax := n } 2 (A.ll + (p.ll + cnt (hasLit c k) n))) a b c1 zf cf lf z) (.avx (.sta 0 (v fl 13))) =
    scr dl (setg { s with ax := n } 2 (A.ll + (p.ll + cnt (hasLit c k) n))) a b c1 zf cf lf { z with a := put z.a 0 64 (el 8 (z.z (v fl 13))) } := by intro z; cases dl <;> rfl
  rw [st1]
  have x13 : (zs.setz (v fl 13) x).z (v fl 13) = x := by show (if _ then _ else _) = _; exact ite_eq_left rfl
  rw [x13]
  refine offs_ok (s := setg { s with ax := n } 2 (A.ll + (p.ll + cnt (hasLit c k) n))) (zs := { zs.setz (v fl 13) x with a := put zs.a 0 64 (el 8 x) }) (B := A.sym) (R := A.raw) (nr := nr) (a0 := put zs.a 0 64 (el 8 x)) P g4 g5 rfl harr g3 g0 (by omega) (fun i hi => r3 _ (by omega))
    (fun i hi => (E.byte (i := 0) K (r3 _ (by omega)) (by decide)).trans (H.sym _)) (fun a b c1 zf cf lf z C G => ?_) (C1.setz d13) m2 (fun h => ?_) (fun i hi => ?_) (by
      show (zs.setz _ _).z _ = (zs.setz _ _).z _
      rw [setz_ne (by cases fl <;> decide), setz_ne ne0, z17, z0]) rfl
  · have L : Lens false c k n p (put zs.a 0 64 (el 8 x)) := by
      refine ⟨fun _ i hi => ?_, fun h => absurd h (by decide), fun h => absurd h (by decide)⟩
      rw [le_one, llc_batch, put, ite_eq_left (by omega), Nat.sub_zero, hx i (by omega)]
      by_cases h : hasLit c k i = true
      · rw [ite_eq_left ⟨hi, h⟩, ite_eq_left h]
      · rw [ite_eq_right (fun x => h x.2), ite_eq_right h]; rfl
    exact ex a b c1 zf cf lf z C ⟨G.last, G.most, G.arr, fun _ _ => rfl⟩ (L.of n64 G.rest)
  · subst h; exact tk
  · show el 32 (if (0 : Fin 32) = v fl 13 then x else zs.z 0) i = _
    rw [ite_eq_right ne0, z0]; exact hl i hi
end Minlz.Simd.AVX512
