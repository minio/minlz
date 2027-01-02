import Minlz.AMD64.SimY
import Minlz.AMD64.SimZ
/-! What the vectors of `Minlz.Avx512` have in each lane of 128 bits: what Verified Garbage's operations on lanes give. -/
set_option linter.unusedSimpArgs false
namespace Minlz.AMD64
open VG hiding Byte
open VG.X86_64 hiding Src Cond

/-! ### Lanes and their elements -/
theorem lane_ext {w n : Nat} {x y : BitVec 128} (hw : 0 < w) (h : w * n = 128) (e : ∀ j, j < n → x.extractLsb' (w * j) w = y.extractLsb' (w * j) w) : x = y := by
  apply BitVec.eq_of_getLsbD_eq; intro j hj
  have d : j / w < n := by rw [Nat.div_lt_iff_lt_mul hw, Nat.mul_comm]; omega
  have := congrArg (·.getLsbD (j % w)) (e _ d)
  simp only [BitVec.getLsbD_extractLsb', Nat.mod_lt _ hw, decide_true, Bool.true_and, Nat.div_add_mod] at this
  exact this
theorem el_lane {w m i j : Nat} {x : BitVec 512} (h : w * m = 128) (hj : j < m) : (el 128 x i).extractLsb' (w * j) w = el w x (m * i + j) := by
  have a : w * j + w ≤ 128 := by rw [← Nat.mul_succ, ← h]; exact Nat.mul_le_mul_left _ hj
  rw [el_el a, el]; congr 1; rw [Nat.mul_add, ← Nat.mul_assoc, h]
/-- A lane of a vector that is made element by element. -/
theorem of_els {w m n i : Nat} {f : Nat → BitVec w} {l : BitVec 128} (hw : 0 < w) (h : w * m = 128) (hn : n = 4 * m) (hi : i < 4)
    (e : ∀ j, j < m → l.extractLsb' (w * j) w = f (m * i + j)) : l = el 128 (els w f n) i := by
  have wn : w * n = 512 := by rw [hn, Nat.mul_left_comm, h]
  refine lane_ext hw h fun j hj => ?_
  rw [e j hj, el_lane h hj, el_els hw (by omega)]
  have : m * i + m ≤ m * 4 := by rw [← Nat.mul_succ]; exact Nat.mul_le_mul_left _ hi
  omega
theorem byte_el {x : BitVec 512} {i j : Nat} (hj : j < 16) : byte (el 128 x i) j = el 8 x (16 * i + j) := el_lane (w := 8) (m := 16) (by decide) hj
theorem word_el {x : BitVec 512} {i j : Nat} (hj : j < 8) : word (el 128 x i) j = el 16 x (8 * i + j) := el_lane (w := 16) (m := 8) (by decide) hj
theorem dword_el {x : BitVec 512} {i j : Nat} (hj : j < 4) : dword (el 128 x i) j = el 32 x (4 * i + j) := el_lane (w := 32) (m := 4) (by decide) hj
theorem qword_el {x : BitVec 512} {i j : Nat} (hj : j < 2) : qword (el 128 x i) j = el 64 x (2 * i + j) := el_lane (w := 64) (m := 2) (by decide) hj
theorem word_of {f : Nat → BitVec 16} {j : Nat} (hj : j < 8) : word (ofWords f) j = f j := by
  obtain h | h | h | h | h | h | h | h : j = 0 ∨ j = 1 ∨ j = 2 ∨ j = 3 ∨ j = 4 ∨ j = 5 ∨ j = 6 ∨ j = 7 := by omega
  all_goals
    subst h
    simp only [word, ofWords]
    repeat rw [BitVec.extractLsb'_append_eq_of_le (by decide)]
    try rw [BitVec.extractLsb'_append_eq_of_add_le (by decide)]
    exact BitVec.extractLsb'_eq_self
theorem dword_of {f : Nat → BitVec 32} {j : Nat} (hj : j < 4) : dword (ofDwords (f 0) (f 1) (f 2) (f 3)) j = f j := by
  obtain h | h | h | h : j = 0 ∨ j = 1 ∨ j = 2 ∨ j = 3 := by omega
  all_goals
    subst h
    simp only [dword, ofDwords]
    repeat rw [BitVec.extractLsb'_append_eq_of_le (by decide)]
    try rw [BitVec.extractLsb'_append_eq_of_add_le (by decide)]
    exact BitVec.extractLsb'_eq_self
theorem qword_of {f : Nat → BitVec 64} {j : Nat} (hj : j < 2) : qword (f 1 ++ f 0) j = f j := by
  obtain h | h : j = 0 ∨ j = 1 := by omega
  · subst h; exact BitVec.extractLsb'_append_eq_right
  · subst h; exact BitVec.extractLsb'_append_eq_left

/-! The same four times, for each size of an element. -/
theorem of8 {f g : Nat → BitVec 8} {i : Nat} (hi : i < 4) (e : ∀ j, j < 16 → g j = f (16 * i + j)) : ofBytes g = el 128 (els 8 f 64) i :=
  of_els (m := 16) (by decide) (by decide) rfl hi fun j hj => (byte_ofBytes hj).trans (e j hj)
theorem of16 {f g : Nat → BitVec 16} {i : Nat} (hi : i < 4) (e : ∀ j, j < 8 → g j = f (8 * i + j)) : ofWords g = el 128 (els 16 f 32) i :=
  of_els (m := 8) (by decide) (by decide) rfl hi fun j hj => (word_of hj).trans (e j hj)
theorem of32 {f : Nat → BitVec 32} (g : Nat → BitVec 32) {i : Nat} (hi : i < 4) (e : ∀ j, j < 4 → g j = f (4 * i + j)) : ofDwords (g 0) (g 1) (g 2) (g 3) = el 128 (els 32 f 16) i :=
  of_els (m := 4) (by decide) (by decide) rfl hi fun j hj => (dword_of hj).trans (e j hj)
theorem of64 {f : Nat → BitVec 64} (g : Nat → BitVec 64) {i : Nat} (hi : i < 4) (e : ∀ j, j < 2 → g j = f (2 * i + j)) : g 1 ++ g 0 = el 128 (els 64 f 8) i :=
  of_els (m := 2) (by decide) (by decide) rfl hi fun j hj => (qword_of hj).trans (e j hj)
theorem low512 {x : BitVec 512} : low 512 x = x := by simp [low]

/-! ### Two sources -/
attribute [local irreducible] els
set_option maxHeartbeats 2000000
/-- The name of an operation in Verified Garbage, for those that it does lane by lane as SSE does. -/
def Bin.sse : Bin → Option XBinOp
  | .addb => some .paddb | .addw => some .paddw | .addd => some .paddd | .addq => some .paddq | .subb => some .psubb | .subd => some .psubd | .subq => some .psubq
  | .subusb => some .psubusb | .andd => some .pand | .andnd => some .pandn | .xord => some .pxor | .maxud => some .pmaxud | .minud => some .pminud
  | .andq => some .pand | .xorq => some .pxor | .ord => some .por | .maxub => some .pmaxub | .maddubsw => some .pmaddubsw | .maddwd => some .pmaddwd
  | .maxsd | .sllvd | .srlvd | .sllvq => none
theorem mulw (x y : BitVec 16) : mulWordsSigned x y = BitVec.ofInt 32 (x.toInt * y.toInt) := by rw [mulWordsSigned, BitVec.ofInt_mul]; rfl
theorem half_el {x : BitVec 512} {i k : Nat} (h : k < 2) : (el 32 x i).extractLsb' (16 * k) 16 = el 16 x (2 * i + k) := by
  rw [el_el (by omega), el]; congr 1; omega
theorem byte_el2 {x : BitVec 512} {i k : Nat} (h : k < 2) : (el 16 x i).extractLsb' (8 * k) 8 = el 8 x (2 * i + k) := by
  rw [el_el (by omega), el]; congr 1; omega
theorem bin_lane {op : Bin} {o : XBinOp} (h : op.sse = some o) {x y : BitVec 512} {i : Nat} (hi : i < 4) : o.eval (el 128 x i) (el 128 y i) = el 128 (bin op 512 x y) i := by
  rw [bin, low512]
  cases op <;> cases h <;> dsimp only [XBinOp.eval, Bin.op, Nat.reduceDiv]
  case addb => exact of8 hi fun j hj => by simp only [byte_el hj]
  case addw => exact of16 hi fun j hj => by simp only [word_el hj]
  case addd => exact of32 (fun j => dword (el 128 x i) j + dword (el 128 y i) j) hi fun j hj => by simp only [dword_el hj]
  case addq => exact of64 (fun j => qword (el 128 x i) j + qword (el 128 y i) j) hi fun j hj => by simp only [qword_el hj]
  case subb => exact of8 hi fun j hj => by simp only [byte_el hj]
  case subd => exact of32 (fun j => dword (el 128 x i) j - dword (el 128 y i) j) hi fun j hj => by simp only [dword_el hj]
  case subq => exact of64 (fun j => qword (el 128 x i) j - qword (el 128 y i) j) hi fun j hj => by simp only [qword_el hj]
  case subusb => exact of8 hi fun j hj => by simp only [byte_el hj, BitVec.ult, decide_eq_true_eq]
  case andd => exact of_els (m := 4) (by decide) (by decide) rfl hi fun j hj => by simp only [BitVec.extractLsb'_and, el_lane (w := 32) (m := 4) rfl hj]
  case andnd =>
    exact of_els (m := 4) (by decide) (by decide) rfl hi fun j hj => by
      simp only [BitVec.extractLsb'_and, el_lane (w := 32) (m := 4) rfl hj]
      rw [show (~~~el 128 x i).extractLsb' (32 * j) 32 = ~~~(el 128 x i).extractLsb' (32 * j) 32 by
        apply BitVec.eq_of_getLsbD_eq; intro k hk
        simp only [BitVec.getLsbD_extractLsb', BitVec.getLsbD_not, hk, show 32 * j + k < 128 by omega, decide_true, Bool.true_and], el_lane (w := 32) (m := 4) rfl hj]
  case xord => exact of_els (m := 4) (by decide) (by decide) rfl hi fun j hj => by simp only [BitVec.extractLsb'_xor, el_lane (w := 32) (m := 4) rfl hj]
  case maxud =>
    exact of32 (fun j => if (dword (el 128 y i) j).ult (dword (el 128 x i) j) then dword (el 128 x i) j else dword (el 128 y i) j) hi fun j hj => by
      simp only [dword_el hj, BitVec.ult, decide_eq_true_eq]
  case minud =>
    exact of32 (fun j => if (dword (el 128 x i) j).ult (dword (el 128 y i) j) then dword (el 128 x i) j else dword (el 128 y i) j) hi fun j hj => by
      simp only [dword_el hj, BitVec.ult, decide_eq_true_eq]
  case andq => exact of_els (m := 2) (by decide) (by decide) rfl hi fun j hj => by simp only [BitVec.extractLsb'_and, el_lane (w := 64) (m := 2) rfl hj]
  case xorq => exact of_els (m := 2) (by decide) (by decide) rfl hi fun j hj => by simp only [BitVec.extractLsb'_xor, el_lane (w := 64) (m := 2) rfl hj]
  case ord => exact of_els (m := 4) (by decide) (by decide) rfl hi fun j hj => by simp only [BitVec.extractLsb'_or, el_lane (w := 32) (m := 4) rfl hj]
  case maxub => exact of8 hi fun j hj => by simp only [byte_el hj, BitVec.ult, decide_eq_true_eq]
  case maddubsw =>
    show XBinOp.eval .pmaddubsw (el 128 x i) (el 128 y i) = _
    rw [ev_mad]
    exact of16 hi fun j hj => by
      have e : ∀ {z : BitVec 512}, byte (el 128 z i) (2 * j) = (el 16 z (8 * i + j)).extractLsb' 0 8 ∧ byte (el 128 z i) (2 * j + 1) = (el 16 z (8 * i + j)).extractLsb' 8 8 := fun {z} =>
        ⟨(byte_el (by omega)).trans ((congrArg (el 8 z) (by omega)).trans (byte_el2 (k := 0) (by decide)).symm),
          (byte_el (by omega)).trans ((congrArg (el 8 z) (by omega)).trans (byte_el2 (k := 1) (by decide)).symm)⟩
      simp only [e]
  case maddwd =>
    refine of32 (fun j => mulWordsSigned (word (el 128 x i) (2 * j)) (word (el 128 y i) (2 * j)) + mulWordsSigned (word (el 128 x i) (2 * j + 1)) (word (el 128 y i) (2 * j + 1))) hi fun j hj => ?_
    have e : ∀ {z : BitVec 512}, word (el 128 z i) (2 * j) = (el 32 z (4 * i + j)).extractLsb' 0 16 ∧ word (el 128 z i) (2 * j + 1) = (el 32 z (4 * i + j)).extractLsb' 16 16 := fun {z} =>
      ⟨(word_el (by omega)).trans ((congrArg (el 16 z) (by omega)).trans (half_el (k := 0) (by decide)).symm),
        (word_el (by omega)).trans ((congrArg (el 16 z) (by omega)).trans (half_el (k := 1) (by decide)).symm)⟩
    simp only [e, mulw, ← BitVec.ofInt_add]
theorem var_lane {x y : BitVec 512} {i : Nat} (hi : i < 4) : VVarOp.eval .vpsllvd (el 128 x i) (el 128 y i) = el 128 (bin .sllvd 512 x y) i ∧
    VVarOp.eval .vpsrlvd (el 128 x i) (el 128 y i) = el 128 (bin .srlvd 512 x y) i ∧ VVarOp.eval .vpsllvq (el 128 x i) (el 128 y i) = el 128 (bin .sllvq 512 x y) i := by
  have big : ∀ {a : BitVec 32} {n : Nat}, ¬ n < 32 → a <<< n = 0 ∧ a >>> n = 0 := fun h => ⟨BitVec.shiftLeft_eq_zero (by omega), BitVec.ushiftRight_eq_zero (by omega)⟩
  refine ⟨?_, ?_, ?_⟩ <;> rw [bin, low512] <;> dsimp only [VVarOp.eval, Bin.op, Nat.reduceDiv]
  · refine of32 (fun j => if (dword (el 128 y i) j).toNat < 32 then dword (el 128 x i) j <<< (dword (el 128 y i) j).toNat else 0) hi fun j hj => ?_
    simp only [dword_el hj]; split
    · rfl
    · next c => exact (big c).1.symm
  · refine of32 (fun j => if (dword (el 128 y i) j).toNat < 32 then dword (el 128 x i) j >>> (dword (el 128 y i) j).toNat else 0) hi fun j hj => ?_
    simp only [dword_el hj]; split
    · rfl
    · next c => exact (big c).2.symm
  · refine of64 (fun j => if (qword (el 128 y i) j).toNat < 64 then qword (el 128 x i) j <<< (qword (el 128 y i) j).toNat else 0) hi fun j hj => ?_
    simp only [qword_el hj]

/-! ### Shifts by a number -/
def Shi.sse : Shi → XShiftOp
  | .sllq => .psllq | .srld => .psrld | .srlw => .psrlw | .sllw => .psllw | .slld => .pslld | .srlq => .psrlq
theorem shi_lane {op : Shi} {x : BitVec 512} {n : BitVec 8} (hn : n.toNat < op.op.1) {i : Nat} (hi : i < 4) : op.sse.eval (el 128 x i) n = el 128 (shi op x n.toNat) i := by
  rw [shi]
  cases op <;> simp only [Shi.op] at hn <;> dsimp only [Shi.sse, XShiftOp.eval, Shi.op, Nat.reduceDiv]
  case sllq => rw [ite_eq_right (by omega)]; exact of64 (fun j => qword (el 128 x i) j <<< n.toNat) hi fun j hj => by simp only [qword_el hj]
  case srlq => rw [ite_eq_right (by omega)]; exact of64 (fun j => qword (el 128 x i) j >>> n.toNat) hi fun j hj => by simp only [qword_el hj]
  case srld => rw [ite_eq_right (by omega)]; exact of32 (fun j => dword (el 128 x i) j >>> n.toNat) hi fun j hj => by simp only [dword_el hj]
  case slld => rw [ite_eq_right (by omega)]; exact of32 (fun j => dword (el 128 x i) j <<< n.toNat) hi fun j hj => by simp only [dword_el hj]
  case srlw => rw [ite_eq_right (by omega)]; exact of16 hi fun j hj => by simp only [word_el hj]
  case sllw => rw [ite_eq_right (by omega)]; exact of16 hi fun j hj => by simp only [word_el hj]

/-! ### The others -/
theorem msb_bit (b : BitVec 8) : b.msb = b.getLsbD 7 := rfl
theorem shufb_lane {x c : BitVec 512} {i : Nat} (hi : i < 4) : XBinOp.eval .pshufb (el 128 x i) (el 128 c i) = el 128 (shufb x c) i := by
  dsimp only [XBinOp.eval, shufb]
  exact of8 hi fun j hj => by
    have lt : ∀ c : BitVec 8, (c.extractLsb' 0 4).toNat = c.toNat % 16 := fun c => by simp
    simp only [byte_el hj, lt, msb_bit]; rw [byte_el (Nat.mod_lt _ (by decide)), show (16 * i + j) / 16 * 16 = 16 * i by omega]
theorem sum8 (f : Nat → Nat) : ((List.range 8).map f).sum = f 0 + f 1 + f 2 + f 3 + f 4 + f 5 + f 6 + f 7 := by
  simp [List.range_succ, Nat.add_assoc]
theorem sad_lane {x y : BitVec 512} {i : Nat} (hi : i < 4) : XBinOp.eval .psadbw (el 128 x i) (el 128 y i) = el 128 (sadbw x y) i := by
  rw [ev_sad, sadbw]; simp only [sum8]
  let d j := ((byte (el 128 x i) j).toNat - (byte (el 128 y i) j).toNat) + ((byte (el 128 y i) j).toNat - (byte (el 128 x i) j).toNat)
  refine of64 (fun k => BitVec.ofNat 64 (d (8 * k) + d (8 * k + 1) + d (8 * k + 2) + d (8 * k + 3) + d (8 * k + 4) + d (8 * k + 5) + d (8 * k + 6) + d (8 * k + 7))) hi fun k hk => ?_
  have e : ∀ m, m < 8 → d (8 * k + m) = ((el 8 x (8 * (2 * i + k) + m)).toNat - (el 8 y (8 * (2 * i + k) + m)).toNat) + ((el 8 y (8 * (2 * i + k) + m)).toNat - (el 8 x (8 * (2 * i + k) + m)).toNat) := fun m hm => by
    simp only [d, byte_el (show 8 * k + m < 16 by omega), show 16 * i + (8 * k + m) = 8 * (2 * i + k) + m by omega]
  have e0 := e 0 (by decide); rw [Nat.add_zero] at e0
  simp only [e0, e 1 (by decide), e 2 (by decide), e 3 (by decide), e 4 (by decide), e 5 (by decide), e 6 (by decide), e 7 (by decide)]

/-- A lane of the low 128 or 256 bits. -/
theorem low_lane {x : BitVec 512} {k i : Nat} (hi : i < 4) : el 128 (low (128 * k) x) i = if i < k then el 128 x i else 0 := by
  apply BitVec.eq_of_getLsbD_eq; intro j hj
  simp only [low, el, BitVec.getLsbD_extractLsb', BitVec.getLsbD_setWidth, hj, decide_true, Bool.true_and, show 128 * i + j < 512 by omega]
  split
  · next c => rw [decide_eq_true (show 128 * i + j < 128 * k by omega), Bool.true_and, BitVec.getLsbD_extractLsb', decide_eq_true hj, Bool.true_and]
  · next c => rw [decide_eq_false (by omega), Bool.false_and]; exact BitVec.getLsbD_zero.symm
/-- A lane of a vector that has fewer elements: `k` lanes of them. -/
theorem of_few {w m k i : Nat} {f : Nat → BitVec w} (hw : 0 < w) (h : w * m = 128) (hk : k ≤ 4) (hi : i < 4) :
    el 128 (els w f (k * m)) i = if i < k then el 128 (els w f (4 * m)) i else 0 := by
  have b : w * (k * m) ≤ 512 := by rw [Nat.mul_left_comm, h]; omega
  have b' : w * (4 * m) = 512 := by rw [Nat.mul_left_comm, h]
  refine lane_ext hw h fun j hj => ?_
  have m1 : i < k → m * i + j < k * m := fun c => by
    have : m * i + m ≤ m * k := by rw [← Nat.mul_succ]; exact Nat.mul_le_mul_left _ c
    rw [Nat.mul_comm k m]; omega
  have m2 : ¬ i < k → k * m ≤ m * i + j := fun c => by
    have : m * k ≤ m * i := Nat.mul_le_mul_left _ (by omega)
    rw [Nat.mul_comm k m]; omega
  have m3 : m * i + j < 4 * m := by
    have : m * i + m ≤ m * 4 := by rw [← Nat.mul_succ]; exact Nat.mul_le_mul_left _ hi
    omega
  rw [el_lane h hj]; split
  · next c => rw [el_lane h hj, el_els hw b (m1 c), el_els hw (by omega) m3]
  · next c => rw [el_els_far hw b (m2 c)]; simp
/-- Byte `j` of the 64. -/
theorem zbyte_el {x : BitVec 512} {a : Nat → BitVec 128} (h : ∀ i, i < 4 → a i = el 128 x i) {j : Nat} (hj : j < 64) : zbyteOf a j = el 8 x j := by
  rw [zbyteOf, h _ (by omega), byte_el (Nat.mod_lt _ (by decide)), Nat.div_add_mod]
theorem perm_lane {c x : BitVec 512} {a : Nat → BitVec 128} (h : ∀ i, i < 4 → a i = el 128 x i) {n i : Nat} (hi : i < 4) (n0 : 0 < n) (hn : n ≤ 64) :
    ofBytes (fun j => zbyteOf a ((byte (el 128 c i) j).toNat % n)) = el 128 (els 8 (fun j => el 8 x ((el 8 c j).toNat % n)) 64) i :=
  of8 hi fun j hj => by simp only [byte_el hj]; rw [zbyte_el h (Nat.lt_of_lt_of_le (Nat.mod_lt _ n0) hn)]
theorem permd_lane {c x : BitVec 512} {i : Nat} (hi : i < 4) (f : Nat → BitVec 32) (e : ∀ j, j < 16 → f j = el 32 x ((el 32 c j).toNat % 16)) : dwordLane f i = el 128 (perm 32 16 c x) i :=
  of32 (fun j => f (4 * i + j)) hi fun j hj => e _ (by omega)
theorem permi2d_lane {c x y : BitVec 512} {i : Nat} (hi : i < 4) (f : Nat → BitVec 32)
    (e : ∀ j, j < 16 → f j = let k := (el 32 c j).toNat % 32; if k < 16 then el 32 x k else el 32 y (k - 16)) : dwordLane f i = el 128 (permi2d c x y) i :=
  of32 (fun j => f (4 * i + j)) hi fun j hj => e _ (by omega)
theorem permi2b_lane {c x y : BitVec 512} {a b : Nat → BitVec 128} (ha : ∀ i, i < 4 → a i = el 128 x i) (hb : ∀ i, i < 4 → b i = el 128 y i) {i : Nat} (hi : i < 4) :
    ofBytes (fun j => let k := (byte (el 128 c i) j).toNat % 128; if k < 64 then zbyteOf a k else zbyteOf b (k - 64)) = el 128 (permi2b c x y) i :=
  of8 hi fun j hj => by
    simp only [byte_el hj]; split
    · next c => rw [zbyte_el ha c]
    · next c => rw [zbyte_el hb (by omega)]
theorem tern_bit : ∀ (n : BitVec 8) (a b c : Bool), (List.range 8).foldl (fun acc m => if n.getLsbD m then acc || ((if m.testBit 2 then a else !a) && (if m.testBit 1 then b else !b) &&
    (if m.testBit 0 then c else !c)) else acc) false = n.getLsbD (4 * a.toNat + 2 * b.toNat + c.toNat) := by decide +kernel
theorem ternlog_bit (a b c : BitVec 128) (n : BitVec 8) {i : Nat} (hi : i < 128) :
    (X86_64.ternlog a b c n).getLsbD i = n.getLsbD (4 * (a.getLsbD i).toNat + 2 * (b.getLsbD i).toNat + (c.getLsbD i).toNat) := by
  rw [← tern_bit, X86_64.ternlog]
  have key : ∀ (l : List Nat) (v : BitVec 128), (l.foldl (fun acc m => if n.getLsbD m then acc ||| ((if m.testBit 2 then a else ~~~a) &&& (if m.testBit 1 then b else ~~~b) &&&
      (if m.testBit 0 then c else ~~~c)) else acc) v).getLsbD i = l.foldl (fun acc m => if n.getLsbD m then acc || ((if m.testBit 2 then a.getLsbD i else !a.getLsbD i) &&
      (if m.testBit 1 then b.getLsbD i else !b.getLsbD i) && (if m.testBit 0 then c.getLsbD i else !c.getLsbD i)) else acc) (v.getLsbD i) := by
    intro l; induction l with
    | nil => intro v; rfl
    | cons m l ih =>
      intro v; rw [List.foldl_cons, List.foldl_cons, ih]; congr 1
      have q : ∀ (t : Bool) (x : BitVec 128), (if t then x else ~~~x).getLsbD i = if t then x.getLsbD i else !x.getLsbD i := fun t x => by cases t <;> simp [hi]
      split
      · rw [BitVec.getLsbD_or, BitVec.getLsbD_and, BitVec.getLsbD_and, q, q, q]
      · rfl
  exact (key _ _).trans (by rw [show (0 : BitVec 128).getLsbD i = false from BitVec.getLsbD_zero])
theorem tern_lane {n : BitVec 8} {z x y : BitVec 512} {i : Nat} (hi : i < 4) : X86_64.ternlog (el 128 z i) (el 128 x i) (el 128 y i) n = el 128 (AMD64.ternlog n z x y) i := by
  apply BitVec.eq_of_getLsbD_eq; intro j hj
  rw [ternlog_bit _ _ _ _ hj]
  simp only [el, BitVec.getLsbD_extractLsb', hj, decide_true, Bool.true_and, AMD64.ternlog]
  rw [els_bit 1 _ (by decide) 512 _ (by decide)]
  simp [show 128 * i + j < 512 by omega, Nat.mod_one]
theorem alignd_lane {x y : BitVec 512} {n : BitVec 8} (hn : n.toNat < 16) {i : Nat} (hi : i < 4) (a b : Nat → BitVec 32) (ha : ∀ j, j < 16 → a j = el 32 x j) (hb : ∀ j, j < 16 → b j = el 32 y j) :
    dwordLane (alignElts 16 a b n) i = el 128 (align 32 n.toNat x y) i :=
  of32 (fun j => alignElts 16 a b n (4 * i + j)) hi fun j hj => by
    simp only [alignElts, Nat.mod_eq_of_lt hn, Nat.reduceDiv]; split
    · next c => exact hb _ c
    · next c => exact ha _ (by omega)
theorem alignq_lane {x y : BitVec 512} {n : BitVec 8} (hn : n.toNat < 8) {i : Nat} (hi : i < 4) (a b : Nat → BitVec 64) (ha : ∀ j, j < 8 → a j = el 64 x j) (hb : ∀ j, j < 8 → b j = el 64 y j) :
    alignElts 8 a b n (2 * i + 1) ++ alignElts 8 a b n (2 * i) = el 128 (align 64 n.toNat x y) i :=
  of64 (fun j => alignElts 8 a b n (2 * i + j)) hi fun j hj => by
    simp only [alignElts, Nat.mod_eq_of_lt hn, Nat.reduceDiv]; split
    · next c => exact hb _ c
    · next c => exact ha _ (by omega)
theorem zxbd_lane {x : BitVec 512} {a : BitVec 128} (h : a = el 128 x 0) {i : Nat} (hi : i < 4) : dwordLane (fun j => (byte a j).setWidth 32) i = el 128 (zx 32 x) i :=
  of32 (fun j => (byte a (4 * i + j)).setWidth 32) hi fun j hj => by rw [h, byte_el (by omega)]; simp
theorem zxbw_lane {x : BitVec 512} {a : Nat → BitVec 128} (h : ∀ i, i < 4 → a i = el 128 x i) {i : Nat} (hi : i < 4) : ofWords (fun k => (byte (a (i / 2)) (8 * (i % 2) + k)).setWidth 16) = el 128 (zx 16 x) i :=
  of16 hi fun j hj => by rw [h _ (by omega), byte_el (by omega)]; congr 2; omega
theorem zxbq_lane {x : BitVec 512} {i : Nat} (hi : i < 4) : (x.extractLsb' (8 * (2 * i + 1)) 8).setWidth 64 ++ (x.extractLsb' (8 * (2 * i)) 8).setWidth 64 = el 128 (zx 64 x) i :=
  of64 (fun j => (x.extractLsb' (8 * (2 * i + j)) 8).setWidth 64) hi fun j hj => rfl
theorem shufd_lane {x : BitVec 512} {n : BitVec 8} : shufDwords (el 128 x 0) n = el 128 (shufd n x) 0 := by
  have e : ∀ i, i < 4 → (n.extractLsb' (2 * i) 2).toNat = n.toNat / 4 ^ i % 4 := fun i hi => by
    rw [BitVec.extractLsb'_toNat, Nat.shiftRight_eq_div_pow, Nat.pow_mul]
  rw [shufDwords, shufd, show (4 : Nat) = 1 * 4 by rfl, of_few (m := 4) (k := 1) (by decide) (by decide) (by decide) (by decide), ite_eq_left (by decide)]
  refine of32 (fun j => dword (el 128 x 0) (n.extractLsb' (2 * j) 2).toNat) (by decide) fun j hj => ?_
  have := Nat.mod_lt (n.toNat / 4 ^ j) (show 4 > 0 by decide)
  show dword (el 128 x 0) (n.extractLsb' (2 * j) 2).toNat = el 32 x (n.toNat / 4 ^ (4 * 0 + j) % 4)
  rw [e j hj, dword_el this, Nat.mul_zero, Nat.zero_add, Nat.zero_add]
theorem pick_byte {w k : Nat} {m : BitVec 64} {x y : BitVec 512} (hk : 0 < k) (hw : w = 8 * k) (h : 64 % k = 0) {j : Nat} (hj : j < 64) : el 8 (pick w m x y) j = if m.getLsbD (j / k) then el 8 x j else el 8 y j := by
  have d : 8 * k * (64 / k) = 512 := by rw [Nat.mul_assoc, Nat.mul_div_cancel' (Nat.dvd_of_mod_eq_zero h)]
  have dv : 512 / w = 64 / k := by rw [hw, ← d, Nat.mul_div_cancel_left _ (by omega)]
  have lt : j / k < 64 / k := Nat.div_lt_div_of_lt_of_dvd (Nat.dvd_of_mod_eq_zero h) hj
  have r := Nat.mod_lt j hk
  have e : ∀ {z : BitVec 512}, el 8 z j = (el w z (j / k)).extractLsb' (8 * (j % k)) 8 := fun {z} => by
    rw [el_el (by omega), el]; congr 1; rw [hw, Nat.mul_assoc, ← Nat.mul_add, Nat.div_add_mod]
  rw [e, pick, el_els (by omega) (by rw [dv, hw, d]; exact Nat.le_refl _) (by rw [dv]; exact lt)]
  split <;> exact e.symm
/-- A lane under a mask of elements of `k` bytes. -/
theorem mask_lane {k : Nat} {m : BitVec 64} {x y : BitVec 512} (hk : 0 < k) (h : 64 % k = 0) {i : Nat} (hi : i < 4) : maskLane k m (el 128 x i) (el 128 y i) i = el 128 (pick (8 * k) m x y) i :=
  lane_ext (w := 8) (n := 16) (by decide) rfl fun j hj => by
    rw [el_lane (w := 8) (m := 16) rfl hj, pick_byte hk rfl h (by omega)]
    exact (byte_ofBytes hj).trans (by simp only [byte_el hj])
theorem ofBits8_bit (f : Nat → Bool) (k : Nat) (hk : k < 8) : (VG.X86_64.ofBits8 f).getLsbD k = f k := by
  have g : ∀ a0 a1 a2 a3 a4 a5 a6 a7 : Bool, ∀ k : Fin 8, (BitVec.ofNat 8 (0 + (if a0 then 2 ^ 0 else 0) + (if a1 then 2 ^ 1 else 0) + (if a2 then 2 ^ 2 else 0) + (if a3 then 2 ^ 3 else 0) +
    (if a4 then 2 ^ 4 else 0) + (if a5 then 2 ^ 5 else 0) + (if a6 then 2 ^ 6 else 0) + (if a7 then 2 ^ 7 else 0))).getLsbD k = [a0, a1, a2, a3, a4, a5, a6, a7][k.val] := by decide +kernel
  refine (g (f 0) (f 1) (f 2) (f 3) (f 4) (f 5) (f 6) (f 7) ⟨k, hk⟩).trans ?_
  obtain h | h | h | h | h | h | h | h : k = 0 ∨ k = 1 ∨ k = 2 ∨ k = 3 ∨ k = 4 ∨ k = 5 ∨ k = 6 ∨ k = 7 := by omega
  all_goals subst h; rfl
theorem multi_lane {c x : BitVec 512} {i : Nat} (hi : i < 4) :
    ofBytes (fun j => VG.X86_64.ofBits8 fun k => (qword (el 128 x i) (j / 8)).getLsbD (((byte (el 128 c i) j).toNat % 64 + k) % 64)) = el 128 (multishift c x) i := by
  refine of8 hi fun j hj => ?_
  apply BitVec.eq_of_getLsbD_eq; intro k hk
  have := Nat.mod_lt (el 8 c (16 * i + j)).toNat (show 64 > 0 by decide)
  rw [ofBits8_bit _ _ hk, qword_el (show j / 8 < 2 by omega), byte_el hj, show (16 * i + j) / 8 = 2 * i + j / 8 by omega]
  simp only [BitVec.getLsbD_setWidth, hk, decide_true, Bool.true_and]
  rw [BitVec.getLsbD_rotateRight, Nat.mod_eq_of_lt this]
  by_cases d : k < 64 - (el 8 c (16 * i + j)).toNat % 64
  · rw [ite_eq_left d, Nat.mod_eq_of_lt (by omega)]
  · rw [ite_eq_right d, show ((el 8 c (16 * i + j)).toNat % 64 + k) % 64 = k - (64 - (el 8 c (16 * i + j)).toNat % 64) by omega]
    simp [show k < 64 by omega]
theorem popb_lane {x : BitVec 512} {i : Nat} (hi : i < 4) : ofBytes (fun j => BitVec.ofNat 8 ((List.range 8).countP fun k => (byte (el 128 x i) j).getLsbD k)) = el 128 (popb x) i :=
  of8 hi fun j hj => by simp only [byte_el hj]
theorem ones_eq (k : BitVec 64) (i : Nat) : onesBelow k i = ones k i := rfl
theorem spread_lane {k : BitVec 64} {d x : BitVec 512} {a : Nat → BitVec 128} (h : ∀ i, i < 4 → a i = el 128 x i) {i : Nat} (hi : i < 4) :
    ofBytes (fun j => if k.getLsbD (16 * i + j) then zbyteOf a (onesBelow k (16 * i + j)) else byte (el 128 d i) j) = el 128 (spread k d x) i :=
  of8 hi fun j hj => by
    simp only [byte_el hj, ones_eq]; split
    · next c => rw [zbyte_el h (Nat.lt_of_lt_of_le (ones_lt (j := 16 * i + j + 1) (by omega) c) (Nat.le_trans List.countP_le_length (by simp; omega)))]
    · rfl
theorem squeeze_lane {k : BitVec 64} {d x : BitVec 512} {a : Nat → BitVec 128} (h : ∀ i, i < 4 → a i = el 128 x i) {i : Nat} (hi : i < 4) :
    ofBytes (fun j => ((((List.range 64).filter fun n => k.getLsbD n).map (zbyteOf a))[16 * i + j]?).getD (byte (el 128 d i) j)) = el 128 (squeeze k d x) i :=
  of8 hi fun j hj => by
    simp only [byte_el hj, List.getElem?_map]
    rw [show (List.range 64).filter (fun n => k.getLsbD n) = places k 64 from rfl]
    cases e : (places k 64)[16 * i + j]? with
    | none => rfl
    | some n => exact zbyte_el h (List.mem_range.mp (List.mem_filter.mp (List.mem_of_getElem? e)).1)
theorem parity : ∀ t : BitVec 8, (t.getLsbD 0 ^^ t.getLsbD 1 ^^ t.getLsbD 2 ^^ t.getLsbD 3 ^^ t.getLsbD 4 ^^ t.getLsbD 5 ^^ t.getLsbD 6 ^^ t.getLsbD 7) = ((List.range 8).countP t.getLsbD % 2 == 1) := by decide +kernel
theorem affine_lane {x m : BitVec 512} {i : Nat} (hi : i < 4) : affineBytes (el 128 x i) (el 128 m i) 0 = el 128 (affine x m) i :=
  of8 hi fun j hj => by
    have swap : ∀ a b : BitVec 8, a &&& b = b &&& a := fun a b => BitVec.and_comm a b
    simp only [byte_el hj, parity]
    apply BitVec.eq_of_getLsbD_eq; intro k hk
    rw [ofBits8_bit _ _ hk, affine.els8, BitVec.getLsbD_setWidth, els_bit 1 _ (by decide) 8 _ (by decide)]
    have b0 : (0 : BitVec 8).getLsbD k = false := BitVec.getLsbD_zero
    simp only [b0, Bool.xor_false, hk, Nat.one_mul, decide_true, Bool.true_and, Nat.div_one, Nat.mod_one]
    rw [byte_el (show 8 * (j / 8) + (7 - k) < 16 by omega), show 16 * i + (8 * (j / 8) + (7 - k)) = (16 * i + j) / 8 * 8 + (7 - k) by omega, swap]
    simp
theorem all_lane : (∀ v : BitVec 8, ∀ i, i < 4 → ofBytes (fun _ => v) = el 128 (all 8 v) i) ∧ (∀ v : BitVec 16, ∀ i, i < 4 → ofWords (fun _ => v) = el 128 (all 16 v) i) ∧
    (∀ v : BitVec 32, ∀ i, i < 4 → ofDwords v v v v = el 128 (all 32 v) i) ∧ (∀ v : BitVec 64, ∀ i, i < 4 → v ++ v = el 128 (all 64 v) i) ∧ ∀ v : BitVec 128, ∀ i, i < 4 → v = el 128 (all 128 v) i :=
  ⟨fun _ _ hi => of8 hi fun _ _ => rfl, fun _ _ hi => of16 hi fun _ _ => rfl, fun v _ hi => of32 (fun _ => v) hi fun _ _ => rfl, fun v _ hi => of64 (fun _ => v) hi fun _ _ => rfl,
    fun v i hi => (el_els (w := 128) (n := 4) (f := fun _ => v) (by decide) (by decide) hi).symm⟩

/-! ### Masks -/
theorem bits_bit {f : Nat → Bool} {i : Nat} (hi : i < 64) : (bits f).getLsbD i = f i := by
  rw [bits, BitVec.getLsbD_setWidth, els_bit 1 _ (by decide) 64 _ (by decide)]; simp [hi, Nat.mod_one]
theorem bits64 (f : Nat → Bool) : ofBits64 f = bits f := by
  have key : ∀ n, (List.range n).foldl (fun acc j => if f j then acc + 2 ^ j else acc) 0 < 2 ^ n ∧
      ∀ i, ((List.range n).foldl (fun acc j => if f j then acc + 2 ^ j else acc) 0).testBit i = (decide (i < n) && f i) := by
    intro n; induction n with
    | zero => exact ⟨by simp, fun i => by simp⟩
    | succ n ih =>
      obtain ⟨a, b⟩ := ih
      rw [List.range_succ, List.foldl_append, List.foldl_cons, List.foldl_nil]
      split
      · next c =>
        refine ⟨by rw [Nat.pow_succ]; omega, fun i => ?_⟩
        have o := Nat.two_pow_add_eq_or_of_lt a 1
        rw [Nat.mul_one] at o
        rw [Nat.add_comm, o, Nat.testBit_or, Nat.testBit_two_pow, b]
        by_cases e : i = n
        · subst e; simp [c]
        · rw [show decide (i < n + 1) = decide (i < n) from decide_eq_decide.mpr (by omega), decide_eq_false (fun h => e h.symm), Bool.false_or]
      · next c =>
        refine ⟨by rw [Nat.pow_succ]; omega, fun i => ?_⟩
        rw [b]; by_cases e : i = n
        · subst e; simp [c]
        · rw [show decide (i < n + 1) = decide (i < n) from decide_eq_decide.mpr (by omega)]
  apply BitVec.eq_of_getLsbD_eq; intro i hi
  rw [bits_bit hi, ofBits64, BitVec.getLsbD_ofNat, (key 64).2]; simp [hi]
theorem cmp_mask {op : Cmp} {o : KCmpOp} (h : ∀ a b, o.eval a b = op.op a b) {m : BitVec 64} {x y : BitVec 512} {a b : Nat → BitVec 128} (ha : ∀ i, i < 4 → a i = el 128 x i) (hb : ∀ i, i < 4 → b i = el 128 y i) :
    o.mask m a b = cmpb op m x y := by
  rw [KCmpOp.mask, bits64, cmpb]
  apply BitVec.eq_of_getLsbD_eq; intro i hi
  rw [bits_bit hi, bits_bit hi, h, zbyte_el ha hi, zbyte_el hb hi, Bool.and_comm]
theorem tops_mask {x : BitVec 512} {a : Nat → BitVec 128} (ha : ∀ i, i < 4 → a i = el 128 x i) : (ofBits64 fun j => (zbyteOf a j).getLsbD 7) = tops x := by
  rw [bits64, tops]
  apply BitVec.eq_of_getLsbD_eq; intro i hi
  rw [bits_bit hi, bits_bit hi, zbyte_el ha hi]
theorem pdep_eq (v k : BitVec 64) : pdep64 v k = pdep v k := by rw [pdep64, bits64]; rfl
end Minlz.AMD64
