import Minlz.Spec.Histogram
import Minlz.Huffman.AVX512.Split
/-! `histAsm`, which counts bytes: what its vector instructions do to values. It takes the low 6 bits of each byte as a number `q`, whose bits are in another
order, and makes of it the bit `q` of a quadword. It adds such bits up in full adders, one for each place, and turns the 8 quadwords into 64 bytes. -/
namespace Minlz.Huffman
theorem cnt_zero {p : Nat → Bool} : cnt p 0 = 0 := rfl
theorem cnt_succ {p : Nat → Bool} {n : Nat} : cnt p (n + 1) = cnt p n + (p n).toNat := by
  simp only [cnt, List.range_succ, List.countP_append, List.countP_singleton]; cases p n <;> rfl
theorem cnt_congr {p r : Nat → Bool} : ∀ {n : Nat}, (∀ i, i < n → p i = r i) → cnt p n = cnt r n
  | 0, _ => rfl
  | n + 1, h => by rw [cnt_succ, cnt_succ, cnt_congr fun i hi => h i (by omega), h n (by omega)]
theorem cnt_add {p : Nat → Bool} {a : Nat} : ∀ {b : Nat}, cnt p (a + b) = cnt p a + cnt (fun i => p (a + i)) b
  | 0 => rfl
  | b + 1 => by rw [← Nat.add_assoc, cnt_succ, cnt_succ, cnt_add]; omega
theorem cnt_le {p : Nat → Bool} : ∀ {n : Nat}, cnt p n ≤ n
  | 0 => Nat.le_refl _
  | n + 1 => by rw [cnt_succ]; have := cnt_le (p := p) (n := n); cases p n <;> simp <;> omega
theorem cnt_none {p : Nat → Bool} {n : Nat} (h : ∀ i, i < n → p i = false) : cnt p n = 0 := by
  rw [cnt_congr h]; induction n with | zero => rfl | succ n ih => rw [cnt_succ, ih fun i hi => h i (by omega)]; rfl
end Minlz.Huffman

namespace Minlz.Huffman.AVX512
open Minlz.Asm
open _root_.Minlz.AMD64 (el els el_els els_bit el_vec)
set_option linter.unusedSimpArgs false

/-! ### Bytes that a mask picks -/
/-- Counting in the bytes that `VPCOMPRESSB` leaves is counting at the places of the mask. -/
theorem squeeze_cnt {k : BitVec 64} {d x : BitVec 512} {p : Byte → Bool} : ∀ {n : Nat}, n ≤ 64 → cnt (fun i => p (el 8 (AMD64.squeeze k d x) i)) (AMD64.ones k n) = cnt (fun j => k.getLsbD j && p (el 8 x j)) n
  | 0, _ => rfl
  | n + 1, h => by
    rw [ones_succ, cnt_succ, ← squeeze_cnt (d := d) (by omega)]
    cases b : k.getLsbD n with
    | false => simp
    | true => rw [ite_eq_left rfl, cnt_succ, squeeze_at (by omega) b]; simp

/-! ### The numbers -/
/-- The number of a byte: its bits 5, 4, 0, 1, 2 and 3, from the lowest up. -/
def num6 (x : Nat) : Nat := x / 32 % 2 + 2 * (x / 16 % 2) + 4 * (x % 16)
theorem num6_lt {x : Nat} : num6 x < 64 := by unfold num6; omega
/-- With its top two bits it gives the byte back. -/
theorem num6_inj {x y : Nat} : x = y ↔ x / 64 = y / 64 ∧ num6 x = num6 y := by
  refine ⟨fun h => by subst h; exact ⟨rfl, rfl⟩, fun ⟨h, e⟩ => ?_⟩
  have parts : ∀ {a b c a' b' c' : Nat}, a < 2 → b < 2 → a' < 2 → b' < 2 → a + 2 * b + 4 * c = a' + 2 * b' + 4 * c' → a = a' ∧ b = b' ∧ c = c' := by omega
  have sum : ∀ x : Nat, x = 64 * (x / 64) + 32 * (x / 32 % 2) + 16 * (x / 16 % 2) + x % 16 := by omega
  obtain ⟨a, b, c⟩ := parts (Nat.mod_lt _ (by decide)) (Nat.mod_lt _ (by decide)) (Nat.mod_lt _ (by decide)) (Nat.mod_lt _ (by decide)) e
  rw [sum x, sum y, h, a, b, c]
/-- The byte whose number is `q`, of those with the top bits `t`. -/
def byte6 (t q : Nat) : Nat := 64 * t + 32 * (q % 2) + 16 * (q / 2 % 2) + q / 4
theorem byte6_ok {t q : Nat} (h : q < 64) : byte6 t q / 64 = t ∧ num6 (byte6 t q) = q := by
  have : ∀ q, q < 64 → byte6 0 q < 64 ∧ num6 (byte6 0 q) = q := by decide
  obtain ⟨a, b⟩ := this q h
  have e : byte6 t q = 64 * t + byte6 0 q := by unfold byte6; omega
  rw [e]; refine ⟨by omega, Eq.trans ?_ b⟩
  unfold num6; rw [show (64 * t + byte6 0 q) / 32 % 2 = byte6 0 q / 32 % 2 by omega, show (64 * t + byte6 0 q) / 16 % 2 = byte6 0 q / 16 % 2 by omega, show (64 * t + byte6 0 q) % 16 = byte6 0 q % 16 by omega]
theorem all_el {v : BitVec 64} {j : Nat} (hj : j < 64) : el 8 (AMD64.all 64 v) j = v.extractLsb' (8 * (j % 8)) 8 := by
  have a := AMD64.el_el (w := 64) (v := 8) (i := j / 8) (j := j % 8) (x := AMD64.all 64 v) (by omega)
  rw [show el 64 (AMD64.all 64 v) (j / 8) = v from el_els (by decide) (by decide) (by omega)] at a
  rw [a, el]; congr 1; omega
theorem aff_byte : ∀ x : BitVec 8, (AMD64.affine.els8 fun i => (List.range 8).countP (x &&& (0x2010010204080000#64).extractLsb' (8 * ((7 - i) % 8)) 8).getLsbD % 2 == 1).toNat = num6 x.toNat := by decide +kernel
theorem els8_congr {f g : Nat → Bool} (h : ∀ i, i < 8 → f i = g i) : AMD64.affine.els8 f = AMD64.affine.els8 g := by
  unfold AMD64.affine.els8; congr 1
  refine BitVec.eq_of_getLsbD_eq fun i _ => ?_
  rw [els_bit 1 _ (by decide) 8 _ (by decide), els_bit 1 _ (by decide) 8 _ (by decide)]
  by_cases c : i < 1 * 8
  · rw [h (i / 1) (by omega)]
  · simp only [c, decide_false, Bool.false_and]
theorem aff_ok {x : BitVec 512} {j : Nat} (hj : j < 64) : (el 8 (AMD64.affine x (AMD64.all 64 0x2010010204080000#64)) j).toNat = num6 (el 8 x j).toNat := by
  rw [AMD64.affine, el_els (by decide) (by decide) hj, ← aff_byte]
  refine congrArg BitVec.toNat (els8_congr fun i hi => ?_)
  rw [all_el (by omega), show (j / 8 * 8 + (7 - i)) % 8 = (7 - i) % 8 by omega]

/-! ### Adding up bits -/
/-- Bit `p`, as a number. -/
def bt (x : BitVec 512) (p : Nat) : Nat := (x.getLsbD p).toNat
theorem logic_bit {n : BitVec 8} {z x y : BitVec 512} {p : Nat} (hp : p < 512) :
    (AMD64.ternlog n z x y).getLsbD p = n.getLsbD (4 * (z.getLsbD p).toNat + 2 * (x.getLsbD p).toNat + (y.getLsbD p).toNat) := by
  rw [AMD64.ternlog, els_bit 1 _ (by decide) 512 _ (by decide), Nat.div_one, Nat.mod_one]; simp [hp]
/-- A full adder: the sum goes to `z`, and then the carry to `x`. -/
theorem adder {z x y s c : BitVec 512} (hs : s = AMD64.ternlog 150 z x y) (hc : c = AMD64.ternlog 178 x s y) {p : Nat} (hp : p < 512) : bt s p + 2 * bt c p = bt z p + bt x p + bt y p := by
  subst hc; subst hs; unfold bt
  rw [logic_bit hp, logic_bit hp, logic_bit hp]
  have : ∀ a b c : Bool, ((150#8).getLsbD (4 * a.toNat + 2 * b.toNat + c.toNat)).toNat + 2 * ((178#8).getLsbD (4 * b.toNat + 2 * ((150#8).getLsbD (4 * a.toNat + 2 * b.toNat + c.toNat)).toNat + c.toNat)).toNat = a.toNat + b.toNat + c.toNat := by decide
  exact this _ _ _

/-! ### From quadwords to bytes -/
/-- How many of the 8 quadwords have bit `j`. -/
def lanes (x : BitVec 512) (j : Nat) : Nat := cnt (fun l => x.getLsbD (64 * l + j)) 8
theorem lanes_eq {x : BitVec 512} {j : Nat} : lanes x j = bt x (64 * 0 + j) + bt x (64 * 1 + j) + bt x (64 * 2 + j) + bt x (64 * 3 + j) + bt x (64 * 4 + j) + bt x (64 * 5 + j) + bt x (64 * 6 + j) + bt x (64 * 7 + j) := by
  simp only [lanes, cnt_succ, cnt_zero, bt, Nat.zero_add]
/-- `histTranspose`. -/
def turn (i : Nat) : Byte := BitVec.ofNat 8 (i % 8 * 8 + i / 8)
theorem gf_bit : ∀ (x : BitVec 8) (j : Nat), j < 8 → ((List.range 8).countP ((0x8040201008040201#64).extractLsb' (8 * j) 8 &&& x).getLsbD % 2 == 1) = x.getLsbD j := by decide +kernel
theorem pop_bits : ∀ x : BitVec 8, (List.range 8).countP x.getLsbD = cnt (fun l => x.getLsbD (7 - l)) 8 := by decide +kernel
theorem el_bit {x : BitVec 512} {i b : Nat} (h : b < 8) : (el 8 x i).getLsbD b = x.getLsbD (8 * i + b) := by rw [el, BitVec.getLsbD_extractLsb', decide_eq_true h, Bool.true_and]
theorem els8_bit {f : Nat → Bool} {i : Nat} (h : i < 8) : (AMD64.affine.els8 f).getLsbD i = f i := by
  rw [AMD64.affine.els8, BitVec.getLsbD_setWidth, els_bit 1 _ (by decide) 8 _ (by decide), Nat.div_one, Nat.mod_one]; simp [h]
theorem pops_ok {x tp : BitVec 512} (ht : ∀ i, i < 64 → el 8 tp i = turn i) {j : Nat} (hj : j < 64) :
    el 8 (AMD64.popb (AMD64.affine (AMD64.all 64 0x8040201008040201#64) (AMD64.perm 8 64 tp x))) j = BitVec.ofNat 8 (lanes x j) := by
  rw [AMD64.popb, el_els (by decide) (by decide) hj, pop_bits]
  refine congrArg _ (cnt_congr fun l hl => ?_)
  rw [AMD64.affine, el_els (by decide) (by decide) hj, els8_bit (by omega), all_el hj, gf_bit _ _ (by omega), AMD64.perm, el_els (by decide) (by decide) (by omega), ht _ (by omega), el_bit (by omega)]
  refine congrArg _ ?_; unfold turn; rw [BitVec.toNat_ofNat, show (j / 8 * 8 + (7 - (7 - l))) % 8 = l by omega, show (j / 8 * 8 + (7 - (7 - l))) / 8 = j / 8 by omega]; omega

/-! ### 64 bytes -/
theorem one_bit {v p : Nat} (hp : p < 64) : ((1#64) <<< v).getLsbD p = (v == p) := by
  rw [BitVec.getLsbD_shiftLeft, BitVec.getLsbD_one, decide_eq_true hp]
  by_cases c : v = p
  · subst c; simp
  · rw [beq_eq_false_iff_ne.mpr c]; by_cases d : p < v
    · simp [d]
    · simp [d]; omega
/-- What `VPMOVZXBQ` and `VPSLLVQ` make of 8 bytes: in each quadword the bit whose number is the byte, or none if there is none such. -/
theorem flag_ok {f : Nat → Byte} {l j : Nat} (hl : l < 8) (hj : j < 64) :
    (AMD64.bin .sllvq 512 (AMD64.all 64 1#64) (AMD64.zx 64 (vec 8 f))).getLsbD (64 * l + j) = ((f l).toNat == j) := by
  have e : ∀ x : BitVec 512, x.getLsbD (64 * l + j) = (el 64 x l).getLsbD j := fun x => by rw [el, BitVec.getLsbD_extractLsb', decide_eq_true hj, Bool.true_and]
  have lo : ∀ x : BitVec 512, AMD64.low 512 x = x := fun x => by simp [AMD64.low]
  have a : el 64 (AMD64.all 64 1#64) l = 1#64 := el_els (n := 512 / 64) (by decide) (by decide) hl
  have z : el 64 (AMD64.zx 64 (vec 8 f)) l = (f l).setWidth 64 := (el_els (n := 512 / 64) (by decide) (by decide) hl).trans (by rw [el_vec (by omega), ite_eq_left hl])
  have b : ∀ X Z : BitVec 512, el 64 (AMD64.bin .sllvq 512 X Z) l = if (el 64 Z l).toNat < 64 then el 64 X l <<< (el 64 Z l).toNat else 0 := fun X Z => by
    rw [AMD64.bin, lo]; exact el_els (w := 64) (n := 8) (f := fun i => if (el 64 Z i).toNat < 64 then el 64 X i <<< (el 64 Z i).toNat else 0) (by decide) (by decide) hl
  rw [e, b]
  rw [a, z, show ((f l).setWidth 64).toNat = (f l).toNat from by have := (f l).isLt; simp; omega]
  split
  · exact one_bit hj
  · rw [beq_eq_false_iff_ne.mpr (by omega)]; exact BitVec.getLsbD_zero
theorem flags_ok {f : Nat → Byte} {j : Nat} (hj : j < 64) : lanes (AMD64.bin .sllvq 512 (AMD64.all 64 1#64) (AMD64.zx 64 (vec 8 f))) j = times f 8 j :=
  cnt_congr fun _ hl => flag_ok hl hj
/-- 64 bytes are 8 times 8. -/
theorem times8 {f : Nat → Byte} {j : Nat} : times f 64 j = times f 8 j + times (fun i => f (8 + i)) 8 j + times (fun i => f (16 + i)) 8 j + times (fun i => f (24 + i)) 8 j + times (fun i => f (32 + i)) 8 j +
    times (fun i => f (40 + i)) 8 j + times (fun i => f (48 + i)) 8 j + times (fun i => f (56 + i)) 8 j := by
  have h : ∀ n, times f (n + 8) j = times f n j + times (fun i => f (n + i)) 8 j := fun n => cnt_add
  have h1 : times f 16 j = _ := h 8; have h2 : times f 24 j = _ := h 16; have h3 : times f 32 j = _ := h 24; have h4 : times f 40 j = _ := h 32
  have h5 : times f 48 j = _ := h 40; have h6 : times f 56 j = _ := h 48; have h7 : times f 64 j = _ := h 56
  omega
theorem adder_lanes {z x y s c : BitVec 512} (hs : s = AMD64.ternlog 150 z x y) (hc : c = AMD64.ternlog 178 x s y) {j : Nat} (hj : j < 64) : lanes s j + 2 * lanes c j = lanes z j + lanes x j + lanes y j := by
  have a := fun l (hl : l < 8) => adder hs hc (p := 64 * l + j) (by omega)
  have a0 := a 0 (by decide); have a1 := a 1 (by decide); have a2 := a 2 (by decide); have a3 := a 3 (by decide)
  have a4 := a 4 (by decide); have a5 := a 5 (by decide); have a6 := a 6 (by decide); have a7 := a 7 (by decide)
  simp only [lanes_eq]; omega
/-- The adders of the inner loop. `o`, `t` and `f` are what is carried on, of weight 1, 2 and 4, and `e` is what comes out, of weight 8. -/
theorem tree {o t f a b c d g h i k s1 c1 s2 c2 o1 c3 o' c4 s5 c5 t' c6 f' e : BitVec 512}
    (h1 : s1 = AMD64.ternlog 150 c b a) (h2 : c1 = AMD64.ternlog 178 b s1 a) (h3 : s2 = AMD64.ternlog 150 h g d) (h4 : c2 = AMD64.ternlog 178 g s2 d)
    (h5 : o1 = AMD64.ternlog 150 o k i) (h6 : c3 = AMD64.ternlog 178 k o1 i) (h7 : o' = AMD64.ternlog 150 o1 s2 s1) (h8 : c4 = AMD64.ternlog 178 s2 o' s1)
    (h9 : s5 = AMD64.ternlog 150 c3 c2 c1) (h10 : c5 = AMD64.ternlog 178 c2 s5 c1) (h11 : t' = AMD64.ternlog 150 t c4 s5) (h12 : c6 = AMD64.ternlog 178 c4 t' s5)
    (h13 : f' = AMD64.ternlog 150 f c5 c6) (h14 : e = AMD64.ternlog 178 c5 f' c6) {j : Nat} (hj : j < 64) :
    lanes o' j + 2 * lanes t' j + 4 * lanes f' j + 8 * lanes e j = lanes o j + 2 * lanes t j + 4 * lanes f j + (lanes a j + lanes b j + lanes c j + lanes d j + lanes g j + lanes h j + lanes i j + lanes k j) := by
  have := adder_lanes h1 h2 hj; have := adder_lanes h3 h4 hj; have := adder_lanes h5 h6 hj; have := adder_lanes h7 h8 hj; have := adder_lanes h9 h10 hj; have := adder_lanes h11 h12 hj; have := adder_lanes h13 h14 hj
  omega
theorem lanes_le {x : BitVec 512} {j : Nat} : lanes x j ≤ 8 := cnt_le
end Minlz.Huffman.AVX512
