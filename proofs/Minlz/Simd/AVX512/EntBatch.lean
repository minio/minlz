import Minlz.Simd.AVX512.Words
import Minlz.Simd.AVX512.EntBat
/-! A whole batch of the loops for blocks with a phrase book, up to the copies: what it leaves in the arrays and the slots. -/
namespace Minlz.Simd.AVX512
open Minlz.Asm Minlz.AMD64
open Minlz.Simd.Ent (Book isE pl pl_plain pl_ent bat numBits)
set_option maxHeartbeats 1000000
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {m0 : Nat → Byte} {Q : St → Prop} {code : Lab → List (Ln Lab)} {c' : List (Ln Lab)} {dl : Rs} {b : Book} {c : Chunk} {k n : Nat} {p : Pos}

/-- The table of the constants for the tokens for entries: 64 bytes each of the first such token, of what is taken from its code for the number of raw bits, and of the bits of a code. -/
structure Tab (W : World) (m : Nat → Byte) : Prop where
  ro : ∀ a, W.glob 4 ≤ a → a + 64 ≤ W.glob 4 + 192 → W.ro a 64
  t0 : ∀ i, i < 64 → m (W.glob 4 + i) = 136
  t1 : ∀ i, i < 64 → m (W.glob 4 + 64 + i) = 34
  t2 : ∀ i, i < 64 → m (W.glob 4 + 128 + i) = 63
theorem el_v64 {f : Nat → Byte} {i : Nat} (hi : i < 64) : el 8 (vec 64 f) i = f i := by rw [vec, el_els (by decide) (by decide) hi, ite_eq_left hi]
theorem hasLit_pl : hasLit (pl c) k = hasLit c k := by
  funext j; unfold hasLit
  by_cases h : (c.tok (k + j)).toNat < 136
  · rw [pl_plain h]
  · rw [(pl_ent h).2.1]
theorem hasOff_pl (j : Nat) : hasOff (pl c) k j = (hasOff c k j && !isE c k j) := by
  unfold hasOff isE
  by_cases h : (c.tok (k + j)).toNat < 136
  · rw [pl_plain h, decide_eq_false (show ¬ 136 ≤ _ by omega)]; simp
  · rw [decide_eq_true (show 136 ≤ (c.tok (k + j)).toNat by omega), decide_eq_false (by have := (pl_ent h).1; omega)]; simp

/-! ### The tokens -/
/-- The tokens, which of them have literals and an offset, and which are for entries: those are 0 in what the array gets. -/
def tokE (dl : Rs) (d : Bool) : List (Ln Lab) :=
  V.ln ⟨.mov, 17, 0, 0, 0⟩ :: ((if d then [] else [.i (.avx (.stv 4 1160 0))]) ++
  [.i (.mov .q .ax (.r .f4)), .i (.subs .ax .ax (.r .bx)), .i (.mov .d (rg dl 1) (.i 64)), .i (.cmp .q .ax (.r (rg dl 1))), .i (.csel .gt .q .ax (rg dl 1) .ax),
   .i (.mov .q (rg dl 1) (.i 18446744073709551615)), .i (.bzhi (rg dl 1) (rg dl 1) .ax), .i (.avx (.kset 8 3 (rg dl 1))), .i (.avx (.ldk 16 3 ⟨.bx, none, 0, 0, .x1⟩)),
   .i (.avx (.cmp .testm 1 none 16 4)), .i (.avx (.cmp .testnm 2 (some 3) 16 3)), .i (.avx (.cmpg .geu 3 (some 3) 16 4 0)), .i (.avx (.kandn 2 3 2)), .i (.avx (.knot 4 3)),
   V.ln ⟨.movb true, 13, 16, 0, 4⟩, .i (.avx (.sta 1088 13))])
@[reducible] def keepl (d : Bool) (a : Nat → Byte) (z : BitVec 512) : Nat → Byte := if d then a else put a 1160 4 (el 8 z)
theorem tokE_ok {d : Bool} {T N : Nat} {s : St} (X : Tab W s.m) (C : Const false s.zs.z) (hf : s.f4 = T + N) (hb : s.bx = T + k) (hn : n = min (N - k) 64) (hk : k ≤ N) (top : T + N < 281474976710656)
    (ro : ∀ i, i < N → W.ro (T + i) 1) (ht : ∀ i, i < N → s.m (T + i) = c.tok i) (harr : 1168 ≤ 8 * W.arr)
    (next : ∀ a b c1 zf cf lf zs, Const false zs.z → zs.z 0 = s.zs.z 0 → zs.z 17 = s.zs.z 0 → (∀ i, i < 64 → el 8 (zs.z 16) i = if i < n then c.tok (k + i) else 0) →
      (∀ i, i < 64 → el 8 (zs.z 13) i = if i < n ∧ isE c k i = false then c.tok (k + i) else 0) → zs.a = put (keepl d s.zs.a (s.zs.z 0)) 1088 64 (el 8 (zs.z 13)) →
      (∀ i, i < 64 → (zs.k 1).getLsbD i = (decide (i < n) && hasLit (pl c) k i)) → (∀ i, i < 64 → (zs.k 2).getLsbD i = offs (pl c) k n i) →
      (∀ i, i < 64 → (zs.k 3).getLsbD i = (decide (i < n) && isE c k i)) →
      Asm.Run code W Q c' (scr dl { s with ax := n } a b c1 zf cf lf zs)) :
    Asm.Run code W Q (tokE dl d ++ c') s := by
  have n64 : n ≤ 64 := by omega
  have B := fun i (hi : i < 64) => mask_bits hi n64
  generalize hk1 : BitVec.ofNat 64 (18446744073709551615 % 2 ^ (n % 256) % 256 ^ 8) = k1 at B
  have num : N - k < 9223372036854775808 := by omega
  have ro4 := X.ro (W.glob 4 + 0) (by omega) (by omega)
  have fin : ∀ (y : BitVec 512) (zs : Zs), (∀ i, i < 64 → el 8 y i = if i < n then c.tok (k + i) else 0) →
      zs.k 3 = cmpb .geu k1 y (vec 64 fun i => s.m (W.glob 4 + 0 + i)) → zs.k 1 = cmpb .testm (BitVec.allOnes 64) y (s.zs.z 4) →
      zs.k 2 = ~~~ cmpb .geu k1 y (vec 64 fun i => s.m (W.glob 4 + 0 + i)) &&& cmpb .testnm k1 y (s.zs.z 3) →
      zs.z 13 = pick 8 (~~~ cmpb .geu k1 y (vec 64 fun i => s.m (W.glob 4 + 0 + i))) y 0 → zs.z 16 = y → zs.z 17 = s.zs.z 0 → (∀ r, r ≠ 13 → r ≠ 16 → r ≠ 17 → zs.z r = s.zs.z r) →
      zs.a = put (keepl d s.zs.a (s.zs.z 0)) 1088 64 (el 8 (pick 8 (~~~ cmpb .geu k1 y (vec 64 fun i => s.m (W.glob 4 + 0 + i))) y 0)) → ∀ a b c1 zf cf lf, Asm.Run code W Q c' (scr dl { s with ax := n } a b c1 zf cf lf zs) := by
    intro y zs hy h3 h1 h2 g13 g16 g17 gr ha a b c1 zf cf lf
    rw [← h3] at h2 g13 ha
    have g3 : ∀ i, i < 64 → (zs.k 3).getLsbD i = (decide (i < n) && isE c k i) := fun i hi => by
      rw [h3, cmpb, bits_bit hi, B i hi, el_v64 hi, Nat.add_zero, X.t0 i hi, hy i hi]
      show (decide (136 ≤ (if i < n then c.tok (k + i) else 0 : BitVec 8).toNat) && _) = _
      by_cases h : i < n
      · rw [ite_eq_left h, Bool.and_comm]; rfl
      · rw [decide_eq_false h, Bool.and_false, Bool.false_and]
    refine next a b c1 zf cf lf zs (C.of fun r a b => ?_) (gr 0 (by decide) (by decide) (by decide)) g17 (fun i hi => ?_) (fun i hi => ?_) (by rw [g13]; exact ha) (fun i hi => ?_) (fun i hi => ?_) g3
    · have a1 : ∀ j : Fin 32, 13 ≤ j.val → r ≠ j := fun j hj h => by
        subst h; rcases b with b | b
        · omega
        · exact absurd b.1 (by decide)
      exact gr r (a1 13 (by decide)) (a1 16 (by decide)) (a1 17 (by decide))
    · rw [g16]; exact hy i hi
    · rw [g13, pick, el_els (by decide) (by decide) hi, BitVec.getLsbD_not, g3 i hi, hy i hi]
      by_cases h : i < n <;> cases e : isE c k i <;> simp [h, hi, el]
    · rw [h1, mask_lit C.z4 hy hi, hasLit_pl]; rfl
    · rw [h2, BitVec.getLsbD_and, BitVec.getLsbD_not, g3 i hi, mask_off C.z3 B hy hi, offs, hasOff_pl]
      show _ = (decide (i < n) && (decide ((c.tok (k + i)).toNat % 2 = 0) && _))
      by_cases h : i < n <;> simp [h, hi, Bool.and_comm]
  have hy : ∀ (x : Nat) (g : Nat → Bool), x = T + k → (∀ i, i < 64 → g i = decide (i < n)) → ∀ i, i < 64 → el 8 (els 8 (fun i => if g i = true then s.m (x + i) else 0) 64) i = if i < n then c.tok (k + i) else 0 := by
    intro x g hb hg i hi
    rw [el_els (by decide) (by decide) hi, hg i hi]; simp only [decide_eq_true_eq]
    split
    · rw [hb, Nat.add_assoc]; exact ht _ (by omega)
    · rfl
  revert fin
  cases dl <;> cases d <;>
  each_goal
    intro fin
    simp only [tokE, rg, V.ln, List.cons_append, List.nil_append, ite_true, ite_false, Bool.false_eq_true]
    refine Run.i trivial ?_
    zr_next
    first
      | (refine Run.i (by zr_ok; omega) ?_; zr_next; z1)
      | z1
    z1; z1
    rw [show s.f4 - s.bx = N - k by omega]
    iterate 2 z1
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
    iterate 2 (refine Run.i trivial ?_; zr_next)
    refine Run.i (.inr (.inr ro4)) ?_
    zr_next
    iterate 3 (refine Run.i trivial ?_; zr_next)
    refine Run.i (by zr_ok; omega) ?_
    zr_next
    dsimp only [Zf.op]
    simp only [ite_true]
    refine fin (els 8 (fun i => if k1.getLsbD i = true then s.m (s.bx + i) else 0) 64) _ ?_ ?_ ?_ ?_ ?_ ?_ ?_ ?_ ?_ _ _ _ _ _ _
    · exact hy _ (fun i => k1.getLsbD i) (by omega) B
    · regs []
    · regs []
    · regs []
    · regs []
    · regs []
    · regs []
    · intro r r1 r2 r3; regs [r1, r2, r3]
    · regs [keepl, ite_true, ite_false, Bool.false_eq_true]

/-! ### The number of raw bits of an entry -/
def mergeI : List (Ln Lab) := [V.ln ⟨.shi .srlw 2, 15, 16, 0, 0⟩, .i (.avx (.bing .andd 15 15 4 128)), .i (.avx (.bing .subb 15 15 4 64)), V.ln ⟨.movb false, 14, 15, 0, 3⟩]
theorem el8_srlw2 {x : BitVec 512} {j : Nat} (hj : j < 64) : el 8 (shi .srlw x 2) j &&& 63 = BitVec.ofNat 8 ((el 8 x j).toNat / 4) := by
  have a := el_el (w := 16) (v := 8) (i := j / 2) (j := j % 2) (x := shi .srlw x 2) (by omega)
  have s : el 16 (shi .srlw x 2) (j / 2) = el 16 x (j / 2) >>> 2 := el_shi (w := 16) (n := 32) rfl rfl (by decide) (by omega)
  have e : el 8 (shi .srlw x 2) j = (shi .srlw x 2).extractLsb' (16 * (j / 2) + 8 * (j % 2)) 8 := by rw [el]; congr 1; omega
  rw [e, ← a, s]
  apply BitVec.eq_of_getLsbD_eq; intro k hk
  have m63 : (63 : BitVec 8).getLsbD k = decide (k < 6) := (by decide : ∀ k : Fin 8, (63 : BitVec 8).getLsbD k = decide (k.val < 6)) ⟨k, hk⟩
  rw [BitVec.getLsbD_and, m63, BitVec.getLsbD_ofNat, show (4 : Nat) = 2 ^ 2 from rfl, Nat.testBit_div_two_pow]
  simp only [el, BitVec.getLsbD_extractLsb', BitVec.getLsbD_ushiftRight, hk, decide_true, Bool.true_and]
  show _ = (BitVec.extractLsb' (8 * j) 8 x).getLsbD (k + 2)
  rw [BitVec.getLsbD_extractLsb']
  by_cases c : k < 6
  · simp only [c, decide_true, Bool.and_true, show 2 + (8 * (j % 2) + k) < 16 by omega, show k + 2 < 8 by omega, Bool.true_and]; congr 1; omega
  · simp [c, show ¬ k + 2 < 8 by omega]
theorem merge_ok {s : St} (X : Tab W s.m) (hn : ∀ i, i < n → (c.tok (k + i)).toNat ≤ 199) (h16 : ∀ i, i < 64 → el 8 (s.zs.z 16) i = if i < n then c.tok (k + i) else 0)
    (h14 : Has 8 64 (s.zs.z 14) fun i => symBits (syms (pl c) k n p i)) (h3 : ∀ i, i < 64 → (s.zs.k 3).getLsbD i = (decide (i < n) && isE c k i))
    (next : ∀ zs, Has 8 64 (zs.z 14) (bat c k n p).B → (∀ r, r ≠ 14 → r ≠ 15 → zs.z r = s.zs.z r) → zs.k = s.zs.k → zs.a = s.zs.a → Asm.Run code W Q c' { s with zs := zs }) :
    Asm.Run code W Q (mergeI ++ c') s := by
  have r1 := X.ro (W.glob 4 + 128) (by omega) (by omega); have r2 := X.ro (W.glob 4 + 64) (by omega) (by omega)
  simp only [mergeI, V.ln, List.cons_append, List.nil_append]
  refine .i trivial (.i (.inr (.inr r1)) (.i (.inr (.inr r2)) (.i trivial ?_)))
  refine next _ (fun i hi => ?_) (fun r a b => ?_) rfl rfl
  · show el 8 (pick 8 (s.zs.k 3) (bin .subb 512 (bin .andd 512 (shi .srlw (s.zs.z 16) 2) (vec 64 fun i => s.m (W.glob 4 + 128 + i))) (vec 64 fun i => s.m (W.glob 4 + 64 + i))) (s.zs.z 14)) i = _
    rw [pick, el_els (by decide) (by decide) hi, h3 i hi]
    show _ = BitVec.ofNat 8 (if decide (i < n) && isE c k i then _ else _)
    by_cases h : (decide (i < n) && isE c k i) = true
    · rw [ite_eq_left h, ite_eq_left h]
      simp only [Bool.and_eq_true, decide_eq_true_eq, isE] at h
      rw [el_bin (w := 8) (n := 64) rfl rfl (by decide) hi, andd_at hi, el_v64 hi, el_v64 hi, X.t1 i hi, X.t2 i hi, el8_srlw2 hi, h16 i hi, ite_eq_left h.1]
      have := hn i h.1; have := h.2
      show BitVec.ofNat 8 _ - 34 = _
      exact (by decide : ∀ v : Fin 50, 34 ≤ v.val → BitVec.ofNat 8 v.val - 34 = BitVec.ofNat 8 (v.val - 34)) ⟨(c.tok (k + i)).toNat / 4, by omega⟩ (by dsimp only; omega)
    · rw [ite_eq_right h, ite_eq_right h]; exact h14 i hi
  · show (if r = 14 then _ else if r = 15 then _ else if r = 15 then _ else if r = 15 then _ else s.zs.z r) = _
    simp only [ite_eq_right a, ite_eq_right b]

/-! ### All of a batch -/
theorem ofNat_nat8' {x : BitVec 8} : BitVec.ofNat 8 x.toNat = x := by simp
/-- The lowest bytes of a vector, stored and read again. -/
theorem le_put_el {a : Nat → Byte} {x : BitVec 512} {o w : Nat} : le (put a o w (el 8 x)) o w = x.toNat % 256 ^ w := by
  rw [show le (put a o w (el 8 x)) o w = le (el 8 x) 0 w from le_congr fun j hj => by simp only [put]; rw [ite_eq_left (by omega)]; congr 1; omega, le_el]; simp
/-- How many escapes the batch has read. -/
def usedI (dl : Rs) : List (Ln Lab) := [.i (.mov .q (rg dl 1) (.r .f0)), .i (.avx (.subs (rg dl 1) 1152)), .i (.avx (.sts 8 1152 (rg dl 1)))]
theorem used_ok {s : St} {a b' c1 B e : Nat} {zf cf lf : Option Bool} {zs : Zs} (h : 1160 ≤ 8 * W.arr) (h1 : s.f0 = B + e) (h2 : le zs.a 1152 8 = B)
    (next : ∀ a b' c1 zf cf lf, Asm.Run code W Q c' (scr dl s a b' c1 zf cf lf { zs with a := put zs.a 1152 8 (byteOf e) })) (lt : B + e < 281474976710656) :
    Asm.Run code W Q (usedI dl ++ c') (scr dl s a b' c1 zf cf lf zs) := by
  cases dl <;>
  each_goal
    simp only [usedI, rg, List.cons_append, List.nil_append]
    z1
    refine Run.i (by zr_ok; omega) ?_
    zr_next
    rw [show (((s.f0 : Int) - (le zs.a 1152 8 : Nat)) % W64).toNat = e by rw [h1, h2]; omega]
    refine Run.i (by zr_ok; omega) ?_
    zr_next
    exact next ..

def batE (dl : Rs) (d : Bool) : List (Ln Lab) :=
  tokE dl d ++ (manyI dl false true ++ (usedI dl ++ (takeI dl 13 2 3 ++ ((bitsI false).map V.ln ++ (mergeI ++ (posI dl false ++ groupsI dl false true))))))
/-- What Go has checked of the raw bits. -/
structure EReads (A : Adrs) (c : Chunk) (nr bit : Nat) (W : World) (m : Nat → Byte) : Prop where
  room : bit ≤ 8 * nr
  top : A.raw + nr < 281474976710656
  ro : ∀ a, A.raw ≤ a → a < A.raw + nr → W.ro a 1
  raw : ∀ i, i < nr → m (A.raw + i) = c.raw i
/-- Before a batch: the slots have where the streams are read, and register 0 the last offset. -/
structure EReady (A : Adrs) (N k : Nat) (p : Pos) (nr : Nat) (s : St) : Prop where
  bx : s.bx = A.tok + k
  f4 : s.f4 = A.tok + N
  f0 : s.f0 = A.esc + p.esc
  g0 : s.g 0 = p.bit
  g2 : s.g 2 = A.ll + p.ll
  g3 : s.g 3 = A.sym + p.sym
  g4 : s.g 4 = A.raw
  g5 : s.g 5 = nr
  const : Const false s.zs.z
  last : ∀ i, i < 16 → el 32 (s.zs.z 0) i = BitVec.ofNat 32 p.last
/-- What a batch leaves in the arrays for the copies of `n` operations. -/
structure EArr (d : Bool) (b : Book) (c : Chunk) (k n : Nat) (p : Pos) (a : Nat → Byte) : Prop where
  off : ∀ i, i < n → le a (64 + 4 * i) 4 = (Ent.go b c k (i + 1) p).last
  num : ∀ i, i < n → ¬ (c.tok (k + i)).toNat < 136 → le a (832 + 4 * i) 4 = Ent.num c (c.tok (k + i)).toNat (Ent.go b c k i p)
  zero : ∀ i, i < n → le a (576 + 4 * i) 4 = 0
  lit : ∀ i, i < n → le a (320 + 2 * i) 2 = (litLen c (c.tok (k + i)).toNat (Ent.go b c k i p)).1
  mat : ∀ i, i < n → le a (448 + 2 * i) 2 = if (c.tok (k + i)).toNat < 136 then (matchLen c (c.tok (k + i)).toNat (Ent.go b c k i p)).1 else 0
  tok : ∀ i, i < n → le a (1088 + i) 1 = if (c.tok (k + i)).toNat < 136 then (c.tok (k + i)).toNat else 0
  used : le a 1152 8 + p.esc = (Ent.go b c k n p).esc
  last : d = false → le a 1160 4 = p.last
/-- The state after a batch, but for the scratch registers. -/
@[reducible] def eafter (dl : Rs) (s : St) (A : Adrs) (n : Nat) (q : Pos) (x y : Nat) : St :=
  setg (setg (wid dl (sete true (setg { s with ax := n } 2 (A.ll + q.ll)) (A.esc + q.esc)) x y) 3 (A.sym + q.sym)) 0 q.bit
theorem batE_ok {d : Bool} {N nr : Nat} {F : Pos} {s : St} (E : Env W A N F) (H : A.Has m0 c) (K : Kept W m0 s.m) (X : Tab W s.m) (P : EReads A c nr (Ent.go b c k n p).bit W s.m) (harr : 1168 ≤ 8 * W.arr)
    (hg : ∀ i, i < n → Ent.Good c (k + i) (Ent.go b c k i p)) (small : ∀ i, i ≤ n → (Ent.go b c k i p).last < W32) (hn : n = min (N - k) 64) (hk : k ≤ N) (le' : (Ent.go b c k n p).ll ≤ F.ll ∧ (Ent.go b c k n p).sym ≤ F.sym ∧ (Ent.go b c k n p).esc ≤ F.esc) (R : EReady A N k p nr s)
    (ex : ∀ x y a b' c1 zf cf lf zs, Const false zs.z → (∀ i, i < 16 → el 32 (zs.z 0) i = BitVec.ofNat 32 (Ent.go b c k n p).last) →
      (∀ i, i ≤ n → ∃ l, l < 16 ∧ (Ent.go b c k i p).last ≤ (el 32 (zs.z 17) l).toNat) → (∀ i, i < 64 → (zs.k 3).getLsbD i = (decide (i < n) && isE c k i)) → EArr d b c k n p zs.a →
      Asm.Run code W Q (code .exec) (scr dl (eafter dl s A n (Ent.go b c k n p) x y) a b' c1 zf cf lf zs)) :
    Asm.Run code W Q (batE dl d) s := by
  have n64 : n ≤ 64 := by omega
  obtain ⟨bx, f4, f0, g0, g2, g3, g4, g5, C, hl⟩ := R
  have S := Ent.go_same b c k p n
  obtain ⟨e1, e2, -, -⟩ := go_batch (pl c) k p n
  obtain ⟨l1, l2, l3⟩ := le'
  have e0 : p.esc ≤ (Ent.go b c k n p).esc := (Ent.go_le b c k n p).esc
  have b1 := E.bnd (E.tok (A.tok + N) 8 (by omega) (by omega)) (by decide)
  have b3 := E.bnd (E.sym (A.sym + F.sym) 8 (by omega) (by omega)) (by decide)
  have b4 := E.bnd (E.esc (A.esc + F.esc) 8 (by omega) (by omega)) (by decide)
  have r1 : ∀ i, i < N → W.ro (A.tok + i) 1 := fun i hi => E.tok _ _ (by omega) (by omega)
  have r3 : ∀ i, i < F.sym → W.ro (A.sym + i) 1 := fun i hi => E.sym _ _ (by omega) (by omega)
  have cs : p.sym + cnt (hasOff (pl c) k) n = (Ent.go b c k n p).sym := e2.symm.trans S.sym.symm
  have pos := fun i (hi : i ≤ n) => Ent.bat_pos b c k n p hi
  have ok := Ent.bat_ok (b := b) (p := p) hg
  have small' : ∀ i, (bat c k n p).off i < W32 := fun i => by
    rw [← ok.off, ← (pos _ (Nat.min_le_right i n)).2]; exact small _ (Nat.min_le_right i n)
  unfold batE
  refine tokE_ok X C f4 bx hn hk (by omega) r1 (fun i hi => (E.byte (i := 0) K (r1 i hi) (by decide)).trans (H.tok i)) harr fun a b' c1 zf cf lf zs C1 z0 z17 z16 z13 za m1 m2 m3 => ?_
  refine many_ok (c := pl c) (en := true) (p := p) (s := { s with ax := n }) (F := F) E H.ll H.esc K n64 (by omega) (fun _ => by omega) (fun i hi => Ent.good_pl (hg i hi)) (S.ll ▸ l1) (S.esc ▸ l3) g2 f0 C1
    (fun i hi => ?_) m1 fun x y a b' c1 zf cf lf zs2 C2 z02 z172 k2 _ z162 L o => ?_
  · rw [z13 i hi, toks]
    by_cases h : i < n
    · by_cases h' : (c.tok (k + i)).toNat < 136
      · rw [ite_eq_left ⟨h, decide_eq_false (by omega)⟩, ite_eq_left h, pl_plain h']
      · rw [ite_eq_right (fun q => by have := of_decide_eq_false q.2; omega), ite_eq_left h, (pl_ent h').2.2.1]; rfl
    · rw [ite_eq_right (fun q => h q.1), ite_eq_right h]; rfl
  have k2' := k2.2 rfl; have k2 := k2.1; have z162 := z162 rfl rfl
  rw [← S.ll, ← S.esc]
  have u0 : le zs2.a 1152 8 = A.esc + p.esc := by
    rw [le_congr fun j hj => o _ (by omega)]
    show le (put zs.a 1152 8 (byteOf s.f0)) 1152 8 = _
    rw [le_put, f0]; exact Nat.mod_eq_of_lt (show _ < 18446744073709551616 by omega)
  have fs : (wid dl (sete true (setg { s with ax := n } 2 (A.ll + (Ent.go b c k n p).ll)) (A.esc + (Ent.go b c k n p).esc)) x y).f0 = A.esc + p.esc + ((Ent.go b c k n p).esc - p.esc) := by
    rw [show ∀ S : St, (wid dl S x y).f0 = S.f0 from fun S => by cases dl <;> rfl]
    show A.esc + _ = _; omega
  refine used_ok (by omega) fs u0 (fun a b' c1 zf cf lf => ?_) (by omega)
  generalize ha3 : put zs2.a 1152 8 (byteOf ((Ent.go b c k n p).esc - p.esc)) = a3
  have wm : ∀ S : St, (wid dl S x y).m = S.m ∧ (wid dl S x y).g = S.g ∧ (wid dl S x y).ax = S.ax := fun S => by cases dl <;> exact ⟨rfl, rfl, rfl⟩
  refine take_ok (B := A.sym) (q := p.sym) (f := c.sym) (h := hasOff (pl c) k) n64 (by rw [scr_g, (wm _).2.1]; exact g3) (by rw [scr_zs]; exact fun i hi => by rw [show ({ zs2 with a := a3 } : Zs).k 2 = zs.k 2 from k2]; exact m2 i hi)
    (by omega) (fun i hi => r3 _ (by omega)) (fun i hi => by rw [scr_m, (wm _).1]; exact (E.byte (i := 0) K (r3 _ (by omega)) (by decide)).trans (H.sym _)) fun a b' c1 zf cf lf w hw => ?_
  rw [scr_setg, scr_zs, cs]
  refine vs_ok _ ?_
  rw [scr_zs, scr_set]
  generalize hz4 : ({ zs2 with a := a3 } : Zs).setz 13 w = z4
  have C4 : Const false z4.z := by rw [← hz4]; exact Const.setz (z := { zs2 with a := a3 }) C2 (by decide)
  have f13 : z4.z 13 = w := by rw [← hz4]; exact setz_same
  have f4' : ∀ r, r ≠ 13 → z4.z r = zs2.z r := fun r h => by rw [← hz4]; exact setz_ne h
  have ka4 : z4.k = zs2.k ∧ z4.a = a3 := by rw [← hz4]; exact ⟨rfl, rfl⟩
  have sy : Has 8 64 (z4.z 13) (syms (pl c) k n p) := by
    intro i hi
    rw [f13, hw i hi, syms, symOf]
    by_cases h : i < n
    · rw [ite_eq_left h]
      by_cases h' : hasOff (pl c) k i = true
      · rw [ite_eq_left ⟨h, h'⟩, ite_eq_left h']; exact ofNat_nat8'.symm
      · rw [ite_eq_right (fun x => h' x.2), ite_eq_right h']; rfl
    · rw [ite_eq_right (fun x => h x.1), ite_eq_right h]; rfl
  have nb := bits_ok (fl := false) C4 sy fun i _ => ok.s176 i
  have kp := fun r h => runs_keep (K := fun r => !decide (r = 14) && !decide (r = 15)) (l := bitsI false) (z := z4) (r := r) rfl h
  have ⟨kk, ka⟩ := runs_ka (bitsI false) z4
  generalize runs (bitsI false) z4 = z5 at *
  have C5 : Const false z5.z := C4.of fun r h1 h2 => kp r (by
    have : r.val < 13 := by rcases h2 with h | h; exact h; exact absurd h.1 (by decide)
    simp only [Bool.and_eq_true, Bool.not_eq_true', decide_eq_false_iff_not]
    exact ⟨fun h => by subst h; exact absurd this (by decide), fun h => by subst h; exact absurd this (by decide)⟩)
  refine merge_ok (n := n) (p := p) (k := k) (c := c) (by rw [scr_m, show ∀ S : St, (setg S 3 (A.sym + (Ent.go b c k n p).sym)).m = S.m from fun _ => rfl, (wm _).1]; exact X) (fun i hi => (hg i hi).tok)
    (fun i hi => by rw [scr_zs, kp 16 rfl, f4' 16 (by decide), z162]; exact z16 i hi) (by rw [scr_zs]; exact nb) (fun i hi => by rw [scr_zs, kk, ka4.1, k2']; exact m3 i hi) fun z6 nb6 z6r z6k z6a => ?_
  rw [scr_zs] at z6r z6k z6a
  rw [scr_set]
  have C6 : Const false z6.z := C5.of fun r h1 h2 => by
    have : r.val < 13 := by rcases h2 with h | h; exact h; exact absurd h.1 (by decide)
    exact z6r r (fun h => by subst h; exact absurd this (by decide)) (fun h => by subst h; exact absurd this (by decide))
  have K2 : ∀ i, i < 64 → (z6.k 2).getLsbD i = (bat c k n p).O i := fun i hi => by rw [z6k, kk, ka4.1, k2]; exact m2 i hi
  have K3 : ∀ i, i < 64 → (true && (z6.k 3).getLsbD i) = (bat c k n p).E i := fun i hi => by rw [z6k, kk, ka4.1, k2', Bool.true_and]; exact m3 i hi
  have top := P.top; have room := P.room
  have pn := (pos n (Nat.le_refl n)).1
  refine pos_ok (en := true) (b := bat c k n p) (n := n) ok n64 (by rw [scr_zs]; exact C6) (by rw [scr_zs, show v false 13 = 13 from rfl, z6r 13 (by decide) (by decide), kp 13 rfl]; exact sy) (by rw [scr_zs]; exact nb6) (by rw [scr_zs]; exact K2)
    (by rw [scr_zs]; exact K3) (fun h => by cases h) (by rw [scr_g]; show (setg _ 3 _).g 0 = _; rw [show ∀ (S : St) q, (setg S 3 q).g 0 = S.g 0 from fun _ _ => rfl, (wm _).2.1]; exact g0) (by omega) fun a b' c1 zf cf lf zs7 C7 S7 e70 e717 ea7 => ?_
  rw [scr_zs] at e70 e717 ea7
  rw [scr_setg, ← pn]
  have z60 : ∀ r : Fin 32, r = 0 ∨ r = 17 → z6.z r = s.zs.z 0 := fun r h => by
    rcases h with rfl | rfl
    · rw [z6r 0 (by decide) (by decide), kp 0 rfl, f4' 0 (by decide), z02, z0]
    · rw [z6r 17 (by decide) (by decide), kp 17 rfl, f4' 17 (by decide), show zs2.z 17 = zs.z 17 from z172, z17]
  have gs : ∀ j : Fin 26, j ≠ 0 → j ≠ 2 → j ≠ 3 → (eafter dl s A n (Ent.go b c k n p) x y).g j = s.g j := fun j h0 h2 h3 => by
    show (if j = 0 then _ else if j = 3 then _ else (wid dl _ x y).g j) = _
    rw [ite_eq_right h0, ite_eq_right h3, (wm _).2.1]; exact ite_eq_right h2
  refine groups_ok (en := true) (s := eafter dl s A n (Ent.go b c k n p) x y) (R := A.raw) (nr := nr) (a0 := a3) (b := bat c k n p) (n := n) ⟨ok, n64, small', pn ▸ room, top, P.ro, ?_⟩ ((gs 4 (by decide) (by decide) (by decide)).trans g4)
    ((gs 5 (by decide) (by decide) (by decide)).trans g5) (by show (wid dl _ x y).ax = n; exact (wm _).2.2) (by show 1088 ≤ _; omega) (fun a b' c1 zf cf lf z8 C8 G => ?_) C7 S7 (fun i hi => by rw [e70, z60 0 (.inl rfl)]; exact hl i hi)
    (by rw [e717, e70, z60 0 (.inl rfl)]; exact z60 17 (.inr rfl)) (by rw [ea7, z6a, ka, ka4.2])
  · show ∀ i, i < nr → (wid dl _ x y).m (A.raw + i) = c.raw i
    rw [(wm _).1]; exact P.raw
  have mn : min (16 * 4) n = n := by omega
  -- What other steps have left in the arrays.
  have r8 : ∀ x, ¬ (64 ≤ x ∧ x < 320) → ¬ (576 ≤ x ∧ x < 1088) → z8.a x = a3 x := fun x h1 h2 => G.rest x h1 fun h => h2 h.2
  have r2 : ∀ x, ¬ (1152 ≤ x ∧ x < 1160) → a3 x = zs2.a x := fun x h => by rw [← ha3]; simp only [put]; exact ite_eq_right (by omega)
  have r0 : ∀ x, ¬ (320 ≤ x ∧ x < 576) → ¬ (1152 ≤ x ∧ x < 1160) → zs2.a x = zs.a x := fun x h h' => by rw [o x h]; simp only [sava, ite_true, put]; exact ite_eq_right (by omega)
  refine ex x y a b' c1 zf cf lf z8 C8 (fun i hi => ?_) (fun i hi => ?_) (fun i hi => ?_) ⟨fun i hi => ?_, fun i hi h => ?_, fun i hi => ?_, fun i hi => ?_, fun i hi => ?_, fun i hi => ?_, ?_, fun h => ?_⟩
  · rw [G.last i hi, ← ok.off, mn, ← (pos n (Nat.le_refl n)).2]
  · have := G.most i (by omega); rwa [← (pos i hi).2] at this
  · have := G.ents i hi; rwa [Bool.true_and] at this
  · rw [G.arr i (by omega)]; show (bat c k n p).off (i + 1) = _; exact (pos (i + 1) hi).2.symm
  · rw [(G.nums rfl i (by omega)).1]; exact Ent.bat_num b p hi h
  · exact (G.nums rfl i (by omega)).2
  · rw [le_congr fun j hj => (r8 _ (by omega) (by omega)).trans (r2 _ (by omega)), L.lit rfl i hi]; exact Ent.lits_pl b c k i p
  · rw [le_congr fun j hj => (r8 _ (by omega) (by omega)).trans (r2 _ (by omega)), L.mat rfl i hi]; exact Ent.mats_pl b c k i p
  · rw [le_one, r8 _ (by omega) (by omega), r2 _ (by omega), r0 _ (by omega) (by omega), za, put, ite_eq_left (by omega), Nat.add_sub_cancel_left, z13 i (by omega)]
    by_cases h' : (c.tok (k + i)).toNat < 136
    · rw [ite_eq_left ⟨hi, decide_eq_false (by omega)⟩, ite_eq_left h']
    · rw [ite_eq_right (fun q => by have := of_decide_eq_false q.2; omega), ite_eq_right h']; rfl
  · rw [le_congr fun j hj => r8 _ (by omega) (by omega), ← ha3, le_put, Nat.mod_eq_of_lt (show _ < 18446744073709551616 by omega)]; omega
  · subst h
    have := small 0 (Nat.zero_le _)
    rw [le_congr fun j hj => (r8 _ (by omega) (by omega)).trans ((r2 _ (by omega)).trans (r0 _ (by omega) (by omega))), za, le_sta_off (by omega)]
    have q := el_nat (w := 32) (x := s.zs.z 0) (i := 0)
    rw [hl 0 (by decide), BitVec.toNat_ofNat] at q
    simp only [keepl, Bool.false_eq_true, ite_false]
    rw [le_put_el]; simp only [Nat.mul_zero, Nat.pow_zero, Nat.div_one] at q
    rw [show (256 : Nat) ^ 4 = 2 ^ 32 from rfl, ← q]; exact Nat.mod_eq_of_lt this
end Minlz.Simd.AVX512
