import Minlz.Huffman.AVX512.NatGroup
import Minlz.Huffman.AVX512.VertPack
/-! The Huffman encoder with AVX-512: the code of `packAsm` for codes that follow each other, of 2 to 8 bits: 64 at a time, and then those that are left, by a mask. -/
namespace Minlz.Huffman.AVX512.Pack
open Minlz.Asm Packs
open _root_.Minlz.AMD64 (el els el_els els_bit el_vec)
set_option linter.unusedSimpArgs false
variable {W : World} {Q : St → Prop} {c' : List (Ln Lab)} {m0 : Nat → Byte} {D S n d base q : Nat} {c : Nat → Byte}

/-! ### Tables and constants -/
/-- The tables `packMasks`, `packShufD2`, `packShufD4`, `packCompact` and `packD3`: how long they are, and what is in them. -/
def tabLen : Nat → Nat | 0 => 64 | 1 => 256 | 2 => 128 | 3 => 256 | _ => 64
def tabAt : Nat → Nat → Byte
  | 0, i => maskByte (decide (i / 4 < 8)) (i / 4 % 8)
  | 1, i => every 2 (i / 64) (i % 64)
  | 2, i => every 4 (i / 64) (i % 64)
  | 3, i => compact ([3, 5, 6, 7].getD (i / 64) 0) (i % 64)
  | _, i => three i
/-- They are there, and apart from the `Z` bytes at `D`. -/
structure Tabs (W : World) (m0 : Nat → Byte) (D Z : Nat) : Prop where
  ro : ∀ t, t < 5 → ∀ i w, i + w ≤ tabLen t → W.ro (W.glob t + i) w
  val : ∀ t, t < 5 → ∀ i, i < tabLen t → m0 (W.glob t + i) = tabAt t i
  apart : ∀ t, t < 5 → W.glob t + tabLen t ≤ D ∨ D + Z ≤ W.glob t
/-- Less the lowest rank. -/
def Neg (base : Nat) (z : Fin 32 → BitVec 512) : Prop := ∀ j, j < 64 → el 8 (z 0) j = BitVec.ofNat 8 (256 - base)
/-- What stays in registers for `d` bits. -/
structure Regs (d base : Nat) (z : Fin 32 → BitVec 512) : Prop where
  z0 : Neg base z
  h2 : d = 2 → ∀ j, j < 64 → el 8 (z 1) j = every 2 0 j ∧ el 8 (z 2) j = every 2 1 j ∧ el 8 (z 3) j = every 2 2 j ∧ el 8 (z 4) j = every 2 3 j
  h3 : d = 3 → ∀ j, j < 64 → (el 8 (z 1) j = three (8 * 0 + j % 8) ∧ el 8 (z 2) j = three (32 + 8 * 0 + j % 8)) ∧ (el 8 (z 3) j = three (8 * 1 + j % 8) ∧ el 8 (z 4) j = three (32 + 8 * 1 + j % 8)) ∧
    (el 8 (z 5) j = three (8 * 2 + j % 8) ∧ el 8 (z 6) j = three (32 + 8 * 2 + j % 8)) ∧ (el 8 (z 7) j = three (8 * 3 + j % 8) ∧ el 8 (z 8) j = three (32 + 8 * 3 + j % 8)) ∧ el 8 (z 9) j = compact 3 j
  h4 : d = 4 → ∀ j, j < 64 → el 8 (z 1) j = every 4 0 j ∧ el 8 (z 2) j = every 4 1 j
  h5 : 5 ≤ d → d ≤ 7 → ∀ j, j < 64 → el 8 (z 1) j = mulTab d 0 j ∧ el 8 (z 2) j = mulTab d 1 j ∧ el 8 (z 3) j = mulTab d 2 j ∧ el 8 (z 4) j = compact d j
/-- The register for the codes. The constants are in those before. -/
def cb : Nat → Fin 32 | 2 => 5 | 3 => 10 | 4 => 3 | 8 => 1 | _ => 5
theorem Regs.of {z z' : Fin 32 → BitVec 512} (h2 : 2 ≤ d) (h8 : d ≤ 8) (R : Regs d base z) (h : ∀ r : Fin 32, r.val < (cb d).val → z' r = z r) : Regs d base z' := by
  obtain ⟨r0, r2, r3, r4, r5⟩ := R
  obtain rfl | rfl | rfl | rfl | rfl | rfl | rfl : d = 2 ∨ d = 3 ∨ d = 4 ∨ d = 5 ∨ d = 6 ∨ d = 7 ∨ d = 8 := by omega
  all_goals
    refine ⟨?_, ?_, ?_, ?_, ?_⟩
    · unfold Neg; rw [h 0 (by decide)]; exact r0
    all_goals first
      | (intro e; exact absurd e (by decide))
      | (intro e e'; exact absurd e (by decide))
      | (intro e e'; exact absurd e' (by decide))
      | (rw [h 1 (by decide), h 2 (by decide), h 3 (by decide), h 4 (by decide), h 5 (by decide), h 6 (by decide), h 7 (by decide), h 8 (by decide), h 9 (by decide)]; assumption)
      | (rw [h 1 (by decide), h 2 (by decide), h 3 (by decide), h 4 (by decide)]; assumption)
      | (rw [h 1 (by decide), h 2 (by decide)]; assumption)

/-! ### 64 codes -/
/-- The code for 64 codes, in the loop and for the last ones. These two have the results in other registers. -/
def groupI (d : Nat) (last : Bool) : List (Ln Lab) := match d with
  | 2 => let (a, b, c, e) : Fin 32 × Fin 32 × Fin 32 × Fin 32 := if last then (0, 1, 2, 3) else (6, 7, 8, 5)
    [.i (.avx (.reg .permb a 1 5 0)), .i (.avx (.reg .permb b 2 5 0)), .i (.avx (.reg (.shi .slld 2) b b 0 0)), .i (.avx (.reg .permb c 3 5 0)), .i (.avx (.reg (.shi .slld 4) c c 0 0)), .i (.avx (.reg .permb e 4 5 0)),
      .i (.avx (.reg (.shi .slld 6) e e 0 0)), .i (.avx (.reg (.ternlog 254) a b c 0)), .i (.avx (.reg (.bin .ord 512) a a e 0))]
  | 3 => let (a, b, c, e) : Fin 32 × Fin 32 × Fin 32 × Fin 32 := if last then (0, 1, 2, 3) else (11, 12, 13, 10)
    [.i (.avx (.reg (.bin .andq 512) a 10 1 0)), .i (.avx (.reg .multishift a 2 a 0)), .i (.avx (.reg (.bin .andq 512) b 10 3 0)), .i (.avx (.reg .multishift b 4 b 0)), .i (.avx (.reg (.bin .andq 512) c 10 5 0)),
      .i (.avx (.reg .multishift c 6 c 0)), .i (.avx (.reg (.bin .andq 512) e 10 7 0)), .i (.avx (.reg .multishift e 8 e 0)), .i (.avx (.reg (.ternlog 254) a b c 0)), .i (.avx (.reg (.bin .ord 512) a a e 0)), .i (.avx (.reg .permb a 9 a 0))]
  | 4 => let (a, b) : Fin 32 × Fin 32 := if last then (0, 1) else (4, 3)
    [.i (.avx (.reg .permb a 1 3 0)), .i (.avx (.reg .permb b 2 3 0)), .i (.avx (.reg (.shi .slld 4) b b 0 0)), .i (.avx (.reg (.bin .ord 512) a a b 0))]
  | 8 => []
  | _ => let (a, b) : Fin 32 × Fin 32 := if last then (0, 1) else (5, 6)
    [.i (.avx (.reg (.bin .maddubsw 512) a 1 5 0)), .i (.avx (.reg (.bin .maddwd 512) a 2 a 0)), .i (.avx (.reg (.shi .srlq (32 - 4 * d)) b a 0 0)), .i (.avx (.reg (.ternlogq 228) a b 3 0)), .i (.avx (.reg .permb a 4 a 0))]
def outR (d : Nat) (last : Bool) : Fin 32 := if d = 8 then 1 else if last then 0 else match d with | 2 => 6 | 3 => 11 | 4 => 4 | _ => 5
theorem group_ok (h2 : 2 ≤ d) (h8 : d ≤ 8) {last : Bool} {s : St} (R : Regs d base s.zs.z) (hC : ∀ j, j < 64 → el 8 (s.zs.z (cb d)) j = c j) (hc : ∀ j, j < 64 → (c j).toNat < 2 ^ d)
    (g : ∀ zs, zs.k = s.zs.k → (last = false → ∀ r : Fin 32, r.val < (cb d).val → zs.z r = s.zs.z r) → (∀ i, i < 8 * d → el 8 (zs.z (outR d last)) i = nbyte d c i) → Run code W Q c' { s with zs := zs }) : Run code W Q (groupI d last ++ c') s := by
  have low : ∀ {k : Nat} {r x : Fin 32}, r.val < k → k ≤ x.val → r ≠ x := fun h1 h2 e => by subst e; omega
  obtain rfl | rfl | rfl | rfl | rfl | rfl | rfl : d = 2 ∨ d = 3 ∨ d = 4 ∨ d = 5 ∨ d = 6 ∨ d = 7 ∨ d = 8 := by omega
  · have h := R.h2 rfl
    have v := fun i hi => two2_ok (j := i) hC hc (fun j hj => (h j hj).1) (fun j hj => (h j hj).2.1) (fun j hj => (h j hj).2.2.1) (fun j hj => (h j hj).2.2.2) hi
    cases last
    all_goals
      iterate 9 refine .i trivial ?_
      refine g _ rfl ?_ fun i hi => ?_
      · first
          | (intro e; exact absurd e (by decide))
          | (intro _ r hr; have := fun x hx => low (x := x) hr hx; simp only [next, Z.next, St.setz, z_setz, this 5 (by decide), this 6 (by decide), this 7 (by decide), this 8 (by decide), ite_false])
      · refine Eq.trans ?_ (v i hi)
        simp only [next, Z.next, St.setz, AMD64.Zf.op]; dsimp only [outR]; zv; rfl
  · have h := R.h3 rfl
    have v := fun i hi => threes_ok (j := i) hC (fun j hj => (h j hj).1) (fun j hj => (h j hj).2.1) (fun j hj => (h j hj).2.2.1) (fun j hj => (h j hj).2.2.2.1) (fun j hj => (h j hj).2.2.2.2) hi
    cases last
    all_goals
      iterate 11 refine .i trivial ?_
      refine g _ rfl ?_ fun i hi => ?_
      · first
          | (intro e; exact absurd e (by decide))
          | (intro _ r hr; have := fun x hx => low (x := x) hr hx; simp only [next, Z.next, St.setz, z_setz, this 10 (by decide), this 11 (by decide), this 12 (by decide), this 13 (by decide), ite_false])
      · refine Eq.trans ?_ (v i hi)
        simp only [next, Z.next, St.setz, AMD64.Zf.op]; dsimp only [outR]; zv; rfl
  · have h := R.h4 rfl
    have v := fun i hi => two4_ok (j := i) hC hc (fun j hj => (h j hj).1) (fun j hj => (h j hj).2) hi
    cases last
    all_goals
      iterate 4 refine .i trivial ?_
      refine g _ rfl ?_ fun i hi => ?_
      · first
          | (intro e; exact absurd e (by decide))
          | (intro _ r hr; have := fun x hx => low (x := x) hr hx; simp only [next, Z.next, St.setz, z_setz, this 3 (by decide), this 4 (by decide), ite_false])
      · refine Eq.trans ?_ (v i hi)
        simp only [next, Z.next, St.setz, AMD64.Zf.op]; dsimp only [outR]; zv; rfl
  iterate 3
    · have h := R.h5 (by decide) (by decide)
      have v := fun i hi => muls_ok (j := i) (q := 32 - 4 * _) (by decide) (by decide) hC hc (fun j hj => (h j hj).1) (fun j hj => (h j hj).2.1) (fun j hj => (h j hj).2.2.1) (fun j hj => (h j hj).2.2.2) rfl hi
      cases last
      all_goals
        iterate 5 refine .i trivial ?_
        refine g _ rfl ?_ fun i hi => ?_
        · first
            | (intro e; exact absurd e (by decide))
            | (intro _ r hr; have := fun x hx => low (x := x) hr hx; simp only [next, Z.next, St.setz, z_setz, this 5 (by decide), this 6 (by decide), ite_false])
        · refine Eq.trans ?_ (v i hi)
          simp only [next, Z.next, St.setz, AMD64.Zf.op]; dsimp only [outR]; zv; rfl
  · exact g s.zs rfl (fun _ _ _ => rfl) fun i hi => by rw [nbyte8]; exact hC i hi

/-! ### The code -/
/-- Stores of 16, 32 and 64 bytes need no mask. -/
def Whole8 (d : Nat) : Prop := d = 2 ∨ d = 4 ∨ d = 8
instance : Decidable (Whole8 d) := inferInstanceAs (Decidable (_ ∨ _))
def storeI (d : Nat) : Ln Lab := if Whole8 d then .i (.avx (.st (8 * d) ⟨.ax, none, 0, 0, .x1⟩ (outR d false))) else .i (.avx (.stk ⟨.ax, none, 0, 0, .x1⟩ 1 (outR d false)))
def loadsI : Nat → List (Ln Lab)
  | 2 => [.i (.avx (.ldgo 64 1 1 0)), .i (.avx (.ldgo 64 2 1 64)), .i (.avx (.ldgo 64 3 1 128)), .i (.avx (.ldgo 64 4 1 192))]
  | 3 => [.i (.avx (.bcgo 8 1 4 0)), .i (.avx (.bcgo 8 2 4 32)), .i (.avx (.bcgo 8 3 4 8)), .i (.avx (.bcgo 8 4 4 40)), .i (.avx (.bcgo 8 5 4 16)), .i (.avx (.bcgo 8 6 4 48)), .i (.avx (.bcgo 8 7 4 24)), .i (.avx (.bcgo 8 8 4 56)), .i (.avx (.ldgo 64 9 3 0))]
  | 4 => [.i (.avx (.ldgo 64 1 2 0)), .i (.avx (.ldgo 64 2 2 64))]
  | 8 => []
  | d => [.i (.mov .d .bx (.i (2 ^ d * 256 + 1))), .i (.avx (.bcast 2 1 .bx)), .i (.mov .d .bx (.i (2 ^ (2 * d) * 65536 + 1))), .i (.avx (.bcast 4 2 .bx)), .i (.mov .q .bx (.i (2 ^ (4 * d) - 1))), .i (.avx (.bcast 8 3 .bx)), .i (.avx (.ldgo 64 4 3 (64 * (d - 4))))]
/-- The labels: the start, the loop, the last codes, and the end. -/
def nl : Nat → Lab × Lab × Lab × Lab
  | 2 => (.packd2vertend, .packd2nat, .packd2nattail, .packd2natend) | 3 => (.packd3vertend, .packd3nat, .packd3nattail, .packd3natend) | 4 => (.packd4vertend, .packd4nat, .packd4nattail, .packd4natend)
  | 5 => (.packd5vertend, .packd5nat, .packd5nattail, .packd5natend) | 6 => (.packd6vertend, .packd6nat, .packd6nattail, .packd6natend) | 7 => (.packd7vertend, .packd7nat, .packd7nattail, .packd7natend)
  | _ => (.packd8, .packd8nat, .packd8nattail, .packd8natend)
def maskI (n x : Asm.R) : List (Ln Lab) := [.i (.mov .q x (.i 18446744073709551615)), .i (.bzhi x x n), .i (.avx (.kset 8 1 x))]
def lastI (d : Nat) : List (Ln Lab) := if d = 8 then [] else .i (.avx2 (.muli .cx .dx d)) :: .i (.add .q .cx .cx (.i 7)) :: .i (.avx2 (.shr .cx 3)) :: maskI .cx .dx
structure NatCode (d : Nat) (st l t en : Lab) : Prop where
  st : code st = .i (.tst .q .dx) :: .jcc .e en :: (loadsI d ++ .i (.avx2 (.subs .dx 64)) :: .jcc .b t :: ((if Whole8 d then [] else [.i (.mov .q .bx (.i (2 ^ (8 * d) - 1))), .i (.avx (.kset 8 1 .bx))]) ++ [.jmp l]))
  l : code l = .i (.avx (.binm .addb 64 (cb d) 0 ⟨.cx, none, 0, 0, .x1⟩)) :: (groupI d false ++ storeI d :: .i (.add .q .cx .cx (.i 64)) :: .i (.add .q .ax .ax (.i (8 * d))) :: .i (.avx2 (.subs .dx 64)) :: .jcc .ae l :: [.jmp t])
  t : code t = .i (.avx2 (.addz .dx 64)) :: .jcc .e en :: (maskI .dx .bx ++ .i (.avx (.ldk (cb d) 1 ⟨.cx, none, 0, 0, .x1⟩)) :: .i (.avx (.reg (.bink .addb true) (cb d) (cb d) 0 1)) ::
    (groupI d true ++ (lastI d ++ .i (.avx (.stk ⟨.ax, none, 0, 0, .x1⟩ 1 (outR d true))) :: [.jmp en])))
  en : code en = [.jmp .packdone]
theorem natCode (h2 : 2 ≤ d) (h8 : d ≤ 8) : NatCode d (nl d).1 (nl d).2.1 (nl d).2.2.1 (nl d).2.2.2 := by
  obtain rfl | rfl | rfl | rfl | rfl | rfl | rfl : d = 2 ∨ d = 3 ∨ d = 4 ∨ d = 5 ∨ d = 6 ∨ d = 7 ∨ d = 8 := by omega
  all_goals exact ⟨rfl, rfl, rfl, rfl⟩

/-! ### The loop -/
/-- `64 q` codes are done, and the register that counts is 64 behind. -/
structure NAt (m0 : Nat → Byte) (D S n d base q : Nat) (s : St) : Prop where
  ax : s.ax = D + q * (8 * d)
  cx : s.cx = S + 64 * q
  dx : 64 * q + (s.dx + 64) % 18446744073709551616 = n ∧ s.dx < 18446744073709551616
  regs : Regs d base s.zs.z
  out : ∀ i, i < q * (8 * d) → s.m (D + i) = nbyte d (codz m0 S n base) i
  keep : ∀ a, a < D ∨ D + (n * d + 7) / 8 ≤ a → s.m a = m0 a
theorem from64 (h : 0 < d) {c : Nat → Byte} {i : Nat} : nbyte d (fun j => c (64 * q + j)) i = nbyte d c (q * (8 * d) + i) := by
  have := nbyte_from (q := 4 * q) (i := i) (c := c) h
  rw [show q * (8 * d) = 2 * (4 * q * d) by rw [Nat.mul_left_comm, Nat.mul_assoc]; omega, ← this]
  exact congrArg (fun f => nbyte d f i) (funext fun j => congrArg c (by omega))
theorem codz_out {j : Nat} (h : n ≤ j) : codz m0 S n base j = 0 := ite_eq_right (by omega)
variable {st l t en : Lab}
theorem en_ok (N : NatCode d st l t en) (g : ∀ s, NEnd m0 D S n d base s.m → Run code W Q (code .packdone) s) {s : St} (E : NEnd m0 D S n d base s.m) : Run code W Q (code en) s := by rw [N.en]; exact .jmp (g s E)
/-- `w` more bytes are stored. -/
theorem more_out {m : Nat → Byte} {v : Nat → Byte} {a w : Nat} (d0 : 0 < d) (ha : a = D + q * (8 * d)) (out : ∀ i, i < q * (8 * d) → m (D + i) = nbyte d (codz m0 S n base) i) (hv : ∀ i, i < w → v i = nbyte d (fun j => codz m0 S n base (64 * q + j)) i) :
    ∀ i, i < q * (8 * d) + w → put m a w v (D + i) = nbyte d (codz m0 S n base) i := fun i hi => by
  subst ha
  by_cases c : i < q * (8 * d)
  · rw [put_out (by omega)]; exact out i c
  · obtain ⟨k, rfl⟩ : ∃ k, i = q * (8 * d) + k := ⟨i - q * (8 * d), by omega⟩
    unfold put; rw [ite_eq_left (by omega), show D + (q * (8 * d) + k) - (D + q * (8 * d)) = k by omega, hv k (by omega), from64 d0]
theorem tail_ok (I : Ranks W m0 D S n d base) (N : NatCode d st l t en) (g : ∀ s, NEnd m0 D S n d base s.m → Run code W Q (code .packdone) s) {s : St} (A : NAt m0 D S n d base q s) (h : (s.dx + 64) % 18446744073709551616 < 64) : Run code W Q (code t) s := by
  obtain ⟨h2, h8⟩ := I.hd; have top := I.top; have ap := I.apart; have buf := I.buf
  obtain ⟨ax, cx, ⟨dx, -⟩, regs, out, keep⟩ := A
  have nd : n * d = 8 * (q * (8 * d)) + (s.dx + 64) % 18446744073709551616 * d := by
    conv => lhs; rw [← dx]
    rw [Nat.add_mul, show 64 * q * d = 8 * (q * (8 * d)) by rw [Nat.mul_left_comm q 8 d, Nat.mul_assoc 64]; omega]
  rw [N.t]
  refine .i trivial ?_
  dsimp only [next, Y.next, St.set, St.get, St.fl]
  generalize hr : (s.dx + 64) % 18446744073709551616 = r at *
  have rd : r * d ≤ 63 * d := Nat.mul_le_mul_right d (by omega)
  refine Run.br _ rfl (fun c => ?_) fun c => ?_
  · have c : r = 0 := of_decide_eq_true c
    subst c
    exact en_ok N g ⟨fun i hi => out i (by omega), keep⟩
  have r0 : r ≠ 0 := of_decide_eq_false c
  have lo : Low (BitVec.ofNat 64 (18446744073709551615 % 2 ^ r)) r := low_ok
  unfold maskI; simp only [List.cons_append, List.nil_append]
  z1; z1; z1
  rw [Nat.mod_eq_of_lt (show r < 256 by omega), kset8]
  zo fun i hi hb => I.rd _ _ (by omega) (by have := of_decide_eq_true ((lo i hi).symm.trans hb); omega)
  z1
  refine group_ok (c := fun j => codz m0 S n base (64 * q + j)) h2 h8 (regs.of h2 h8 fun r hr => ?_) (fun j hj => ?_) (fun j _ => codz_lt I _) fun zs hk _ hv => ?_
  · have ne : r ≠ cb d := fun e => by subst e; omega
    simp only [z_setz, z_setk, ne, ite_false]
  · have z0 : (0 : Fin 32) ≠ cb d := by unfold cb; split <;> decide
    have bytes : ∀ k x y, AMD64.pick AMD64.Bin.addb.op.1 k x y = AMD64.pick 8 k x y := fun _ _ _ => rfl
    simp only [z_setz, k_setz, k_setk, z_setk, z0, ite_true, ite_false, AMD64.Zf.op, bytes]; simp only [AMD64.pick]
    rw [el_els (by decide) (by decide) hj, lo j hj]
    by_cases c : j < r
    · rw [ite_eq_left (decide_eq_true c), show AMD64.bin .addb 512 = AMD64.bin .addb (8 * 64) from rfl, add_at (by decide) hj, regs.z0 j hj, el_els (by decide) (by decide) hj, lo j hj, ite_eq_left (decide_eq_true c), show s.m (s.cx + j) = m0 (S + (64 * q + j)) from (keep _ (by omega)).trans (congrArg m0 (by omega)), codz, ite_eq_left (show 64 * q + j < n by omega)]
      exact (BitVec.add_comm _ _).trans (less I.bs (I.codes (64 * q + j) (by omega)).1)
    · rw [ite_eq_right (by simpa using c), codz_out (by omega)]; simp [el]
  dsimp only at hk hv ⊢
  -- The store, of `w` bytes.
  have fin : ∀ (u : St) (w : Nat), w = (r * d + 7) / 8 → Low (u.zs.k 1) w → u.zs.z = zs.z → u.ax = s.ax → u.m = s.m → Run code W Q (.i (.avx (.stk ⟨.ax, none, 0, 0, .x1⟩ 1 (outR d true))) :: [.jmp en]) u := fun u w hw lw hz uax um => by
    have w64 : w ≤ 64 := by omega
    zo fun i hi hb => .inl (by rw [lw i hi] at hb; have := of_decide_eq_true hb; omega)
    refine .jmp (en_ok N g ?_)
    dsimp only
    rw [putk_low lw w64 (fun _ _ => rfl), hz, um]
    refine ⟨fun i hi => more_out (q := q) (by omega) (by omega) out (fun i hi => hv i (by omega)) i (by omega), fun a ha => (put_out (by omega)).trans (keep a ha)⟩
  unfold lastI
  by_cases d8 : d = 8
  · rw [ite_eq_left d8]
    refine fin _ r (by subst d8; omega) ?_ rfl rfl rfl
    show Low (zs.k 1) r
    rw [hk]; exact lo
  · rw [ite_eq_right d8]
    unfold maskI; simp only [List.cons_append, List.nil_append]
    z1; z1; z1; z1; z1; z1
    refine fin _ ((r * d + 7) / 8) rfl ?_ rfl rfl rfl
    intro i hi
    rw [show ∀ (z : Zs) (v : BitVec 64), (z.setk 1 v).k 1 = v from fun _ _ => rfl, kset8, Nat.mod_eq_of_lt (show (r * d + 7) / 2 ^ 3 < 256 by omega)]
    exact low_ok i hi
theorem loop_ok (I : Ranks W m0 D S n d base) (N : NatCode d st l t en) (g : ∀ s, NEnd m0 D S n d base s.m → Run code W Q (code .packdone) s) : ∀ (μ : Nat) {q : Nat} {s : St}, n - 64 * q = μ → NAt m0 D S n d base q s → 64 * (q + 1) ≤ n →
    (¬ Whole8 d → Low (s.zs.k 1) (8 * d)) → Run code W Q (code l) s := by
  intro μ
  induction μ using Nat.strongRecOn with
  | _ μ ih =>
  intro q s hμ A le hk
  obtain ⟨h2, h8⟩ := I.hd; have top := I.top; have ap := I.apart; have buf := I.buf
  obtain ⟨ax, cx, ⟨dx, dx'⟩, regs, out, keep⟩ := A
  have room : q * (8 * d) + 8 * d ≤ (n * d + 7) / 8 := by
    have := Nat.mul_le_mul_right d le
    rw [show 64 * (q + 1) * d = 8 * (q * (8 * d) + 8 * d) by rw [Nat.mul_left_comm q 8 d, Nat.mul_assoc 64, Nat.add_mul]; omega] at this; omega
  rw [N.l]
  zo I.rd _ _ (by omega) (by omega)
  refine group_ok (c := fun j => codz m0 S n base (64 * q + j)) h2 h8 (regs.of h2 h8 fun r hr => ?_) (fun j hj => ?_) (fun j _ => codz_lt I _) fun zs hk' low hv => ?_
  · have ne : r ≠ cb d := fun e => by subst e; omega
    simp only [z_setz, ne, ite_false]
  · simp only [z_setz, ite_true]
    rw [show AMD64.bin .addb 512 = AMD64.bin .addb (8 * 64) from rfl, add_at (by decide) hj, regs.z0 j hj, el_vec hj, ite_eq_left hj, show s.m (s.cx + j) = m0 (S + (64 * q + j)) from (keep _ (by omega)).trans (congrArg m0 (by omega)), codz, ite_eq_left (show 64 * q + j < n by omega)]
    exact less I.bs (I.codes (64 * q + j) (by omega)).1
  dsimp only at hk' low hv ⊢
  have regs' : Regs d base zs.z := regs.of h2 h8 fun r hr => by
    have ne : r ≠ cb d := fun e => by subst e; omega
    rw [low rfl r hr]; simp only [z_setz, ne, ite_false]
  have fin : ∀ u : St, u.ax = s.ax → u.cx = s.cx → u.dx = s.dx → u.zs = zs → u.m = put s.m s.ax (8 * d) (el 8 (zs.z (outR d false))) →
      Run code W Q (.i (.add .q .cx .cx (.i 64)) :: .i (.add .q .ax .ax (.i (8 * d))) :: .i (.avx2 (.subs .dx 64)) :: .jcc .ae l :: [.jmp t]) u := fun u uax ucx udx uz um => by
    have e1 : (q + 1) * (8 * d) = q * (8 * d) + 8 * d := Nat.succ_mul ..
    refine .i trivial (.i trivial (.i trivial ?_))
    have B : ∀ v : St, v.ax = s.ax + 8 * d → v.cx = s.cx + 64 → v.dx = (s.dx + 18446744073709551616 - 64) % 18446744073709551616 → v.zs = zs → v.m = u.m → NAt m0 D S n d base (q + 1) v := fun v vax vcx vdx vz vm =>
      ⟨by omega, by omega, by omega, by rw [vz]; exact regs', fun i hi => by rw [vm, um]; exact more_out (by omega) ax out hv i (by omega), fun a ha => by rw [vm, um, put_out (by omega)]; exact keep a ha⟩
    refine Run.br (!decide (s.dx < 64)) (by dsimp only [holds, next, Y.next, St.set, St.get, St.src, St.fl]; rw [udx]; rfl) (fun c => ?_) fun c => .jmp ?_
    · have c : 64 ≤ s.dx := by simpa using c
      refine ih (n - 64 * (q + 1)) (by omega) rfl (B _ ?_ ?_ ?_ ?_ rfl) (by omega) fun h => ?_
      · dsimp only [next, Y.next, St.set, St.get, St.src, St.fl, Sz.res, Sz.opd]; omega
      · dsimp only [next, Y.next, St.set, St.get, St.src, St.fl, Sz.res, Sz.opd]; omega
      · dsimp only [next, Y.next, St.set, St.get, St.src, St.fl, Sz.res, Sz.opd]; omega
      · exact uz
      · show Low (u.zs.k 1) (8 * d); rw [uz, hk']; exact hk h
    · have c : s.dx < 64 := by simpa using c
      refine tail_ok I N g (q := q + 1) (B _ ?_ ?_ ?_ ?_ rfl) ?_
      · dsimp only [next, Y.next, St.set, St.get, St.src, St.fl, Sz.res, Sz.opd]; omega
      · dsimp only [next, Y.next, St.set, St.get, St.src, St.fl, Sz.res, Sz.opd]; omega
      · dsimp only [next, Y.next, St.set, St.get, St.src, St.fl, Sz.res, Sz.opd]; omega
      · exact uz
      · dsimp only [next, Y.next, St.set, St.get, St.src, St.fl, Sz.res, Sz.opd]; omega
  unfold storeI
  by_cases w : Whole8 d
  · rw [ite_eq_left w]
    zo .inl (by omega)
    exact fin _ rfl rfl rfl rfl rfl
  · rw [ite_eq_right w]
    have lw : Low (zs.k 1) (8 * d) := by rw [hk']; exact hk w
    zo fun i hi hb => .inl (by have := of_decide_eq_true ((lw i hi).symm.trans hb); omega)
    exact fin _ rfl rfl rfl rfl (putk_low lw (by omega) fun _ _ => rfl)

/-! ### The start -/
theorem Tabs.get {Z : Nat} (T : Tabs W m0 D Z) {m : Nat → Byte} (H : ∀ a, a < D ∨ D + Z ≤ a → m a = m0 a) {t i : Nat} (ht : t < 5) (hi : i < tabLen t) : m (W.glob t + i) = tabAt t i := by
  have := T.apart t ht; rw [H _ (by omega), T.val t ht i hi]
theorem mul_rows : ∀ d, d < 8 → 5 ≤ d → ∀ j, j < 64 → byteOf (2 ^ d * 256 + 1) (j % 2) = mulTab d 0 j ∧ byteOf (2 ^ (2 * d) * 65536 + 1) (j % 4) = mulTab d 1 j ∧ byteOf (2 ^ (4 * d) - 1) (j % 8) = mulTab d 2 j := by decide +kernel
theorem loads_ok (h2 : 2 ≤ d) (h8 : d ≤ 8) {s : St} (z0 : Neg base s.zs.z) (R : ∀ t, t < 5 → ∀ i w, i + w ≤ tabLen t → W.ro (W.glob t + i) w) (V : ∀ t, t < 5 → ∀ i, i < tabLen t → s.m (W.glob t + i) = tabAt t i)
    (g : ∀ b zs, Regs d base zs.z → Run code W Q c' { s with bx := b, zs := zs }) : Run code W Q (loadsI d ++ c') s := by
  have ld : ∀ {m : Nat → Byte} {t o j : Nat}, m = s.m → t < 5 → o + 64 ≤ tabLen t → j < 64 → el 8 (vec 64 fun i => m (W.glob t + o + i)) j = tabAt t (o + j) := fun hm ht ho hj => by
    subst hm; rw [el_vec hj, ite_eq_left hj, Nat.add_assoc]; exact V _ ht _ (by omega)
  have bc : ∀ {m : Nat → Byte} {o j : Nat}, m = s.m → o + 8 ≤ 64 → j < 64 → el 8 (AMD64.all (8 * 8) (BitVec.ofNat (8 * 8) (le m (W.glob 4 + o) 8))) j = three (o + j % 8) := fun hm ho hj => by
    subst hm; rw [all8 hj, Nat.add_assoc]; exact V 4 (by decide) _ (by show _ < 64; omega)
  have M : 5 ≤ d → d ≤ 7 → ∀ j, j < 64 → (byteOf (2 ^ d * 256 + 1) (j % 2) = mulTab d 0 j ∧ byteOf (2 ^ (2 * d) * 65536 + 1) (j % 4) = mulTab d 1 j ∧ byteOf (2 ^ (4 * d) - 1) (j % 8) = mulTab d 2 j) ∧ tabAt 3 (64 * (d - 4) + j) = compact d j := fun h5 h7 j hj => by
    refine ⟨mul_rows d (by omega) h5 j hj, ?_⟩
    show compact ([3, 5, 6, 7].getD ((64 * (d - 4) + j) / 64) 0) ((64 * (d - 4) + j) % 64) = _
    rw [show (64 * (d - 4) + j) / 64 = d - 4 by omega, show (64 * (d - 4) + j) % 64 = j by omega]
    obtain rfl | rfl | rfl : d = 5 ∨ d = 6 ∨ d = 7 := by omega
    all_goals rfl
  obtain rfl | rfl | rfl | rfl | rfl | rfl | rfl : d = 2 ∨ d = 3 ∨ d = 4 ∨ d = 5 ∨ d = 6 ∨ d = 7 ∨ d = 8 := by omega
  · iterate 4 refine .i (.inr (.inr (R 1 (by decide) _ 64 (by decide)))) ?_
    have q : ∀ k, k < 4 → ∀ j, j < 64 → el 8 (vec 64 fun i => s.m (W.glob 1 + 64 * k + i)) j = every 2 k j := fun k hk j hj => by
      rw [ld rfl (by decide) (by show 64 * k + 64 ≤ 256; omega) hj]; show every 2 ((64 * k + j) / 64) ((64 * k + j) % 64) = _
      rw [show (64 * k + j) / 64 = k by omega, show (64 * k + j) % 64 = j by omega]
    refine g s.bx _ ⟨?_, fun _ j hj => ?_, fun e => absurd e (by decide), fun e => absurd e (by decide), fun e => absurd e (by decide)⟩
    · intro j hj; dsimp only [next, Z.next, St.setz]; zv; exact z0 j hj
    · dsimp only [next, Z.next, St.setz]; zv; exact ⟨q 0 (by decide) j hj, q 1 (by decide) j hj, q 2 (by decide) j hj, q 3 (by decide) j hj⟩
  · iterate 8 refine .i (.inr (.inr (R 4 (by decide) _ 8 (by decide)))) ?_
    refine .i (.inr (.inr (R 3 (by decide) _ 64 (by decide)))) ?_
    refine g s.bx _ ⟨?_, fun e => absurd e (by decide), fun _ j hj => ?_, fun e => absurd e (by decide), fun e => absurd e (by decide)⟩
    · intro j hj; dsimp only [next, Z.next, St.setz]; zv; exact z0 j hj
    · dsimp only [next, Z.next, St.setz]; zv
      refine ⟨⟨bc rfl (by decide) hj, bc rfl (by decide) hj⟩, ⟨bc rfl (by decide) hj, bc rfl (by decide) hj⟩, ⟨bc rfl (by decide) hj, bc rfl (by decide) hj⟩, ⟨bc rfl (by decide) hj, bc rfl (by decide) hj⟩, ?_⟩
      rw [ld rfl (by decide) (by decide) hj]; show compact ([3, 5, 6, 7].getD ((0 + j) / 64) 0) ((0 + j) % 64) = _
      rw [show (0 + j) / 64 = 0 by omega, show (0 + j) % 64 = j by omega]; rfl
  · iterate 2 refine .i (.inr (.inr (R 2 (by decide) _ 64 (by decide)))) ?_
    have q : ∀ k, k < 2 → ∀ j, j < 64 → el 8 (vec 64 fun i => s.m (W.glob 2 + 64 * k + i)) j = every 4 k j := fun k hk j hj => by
      rw [ld rfl (by decide) (by show 64 * k + 64 ≤ 128; omega) hj]; show every 4 ((64 * k + j) / 64) ((64 * k + j) % 64) = _
      rw [show (64 * k + j) / 64 = k by omega, show (64 * k + j) % 64 = j by omega]
    refine g s.bx _ ⟨?_, fun e => absurd e (by decide), fun e => absurd e (by decide), fun _ j hj => ?_, fun e => absurd e (by decide)⟩
    · intro j hj; dsimp only [next, Z.next, St.setz]; zv; exact z0 j hj
    · dsimp only [next, Z.next, St.setz]; zv; exact ⟨q 0 (by decide) j hj, q 1 (by decide) j hj⟩
  iterate 3
    · iterate 6 refine .i trivial ?_
      refine .i (.inr (.inr (R 3 (by decide) _ 64 (by decide)))) ?_
      refine g _ _ ⟨?_, fun e => absurd e (by decide), fun e => absurd e (by decide), fun e => absurd e (by decide), fun _ _ j hj => ?_⟩
      · intro j hj; dsimp only [next, Z.next, St.setz]; zv; exact z0 j hj
      · dsimp only [next, Z.next, St.setz, St.set, St.get, St.src, Sz.opd]; zv
        obtain ⟨⟨M0, M1, M2⟩, M3⟩ := M (by decide) (by decide) j hj
        refine ⟨?_, ?_, ?_, ?_⟩
        · exact (all_byte (k := 2) (n := 32) (by decide) (by decide) (by decide) hj).trans M0
        · exact (all_byte (k := 4) (n := 16) (by decide) (by decide) (by decide) hj).trans M1
        · exact (all_byte (k := 8) (n := 8) (by decide) (by decide) (by decide) hj).trans M2
        · exact (ld rfl (by decide) (by decide) hj).trans M3
  · exact g s.bx s.zs ⟨z0, fun e => absurd e (by decide), fun e => absurd e (by decide), fun e => absurd e (by decide), fun _ e => absurd e (by decide)⟩
theorem nat_ok (I : Ranks W m0 D S n d base) {L : Nat} (T : Tabs W m0 D L) (g : ∀ s, NEnd m0 D S n d base s.m → Run code W Q (code .packdone) s) {s : St} (ax : s.ax = D) (cx : s.cx = S) (dx : s.dx = n) (z0 : Neg base s.zs.z) (hm : s.m = m0) :
    Run code W Q (code (nl d).1) s := by
  obtain ⟨h2, h8⟩ := I.hd; have top := I.top
  have N := natCode h2 h8
  generalize (nl d).1 = st, (nl d).2.1 = l, (nl d).2.2.1 = t, (nl d).2.2.2 = en at *
  subst hm
  rw [N.st]
  refine .i trivial ?_
  dsimp only [next, St.fl, St.get, Sz.opd]
  refine Run.br _ rfl (fun c => ?_) fun c => ?_
  · have c : s.dx = 0 := of_decide_eq_true c
    refine en_ok N g ⟨fun i hi => ?_, fun a _ => rfl⟩
    rw [show n = 0 by omega, Nat.zero_mul] at hi; omega
  have c : s.dx ≠ 0 := of_decide_eq_false c
  refine loads_ok h2 h8 z0 T.ro T.val fun b zs R => ?_
  have A : ∀ v : St, v.ax = s.ax → v.cx = s.cx → v.dx = (s.dx + 18446744073709551616 - 64) % 18446744073709551616 → Regs d base v.zs.z → v.m = s.m → NAt s.m D S n d base 0 v := fun v vax vcx vdx vz vm =>
    ⟨by omega, by omega, by omega, vz, fun i hi => absurd hi (by omega), fun a _ => by rw [vm]⟩
  refine .i trivial (Run.br (decide (s.dx < 64)) rfl (fun c => ?_) fun c => ?_)
  · have c : s.dx < 64 := of_decide_eq_true c
    refine tail_ok I N g (q := 0) (A _ rfl rfl ?_ R rfl) ?_
    · dsimp only [next, Y.next, St.set, St.get, St.fl]; omega
    · dsimp only [next, Y.next, St.set, St.get, St.fl]; omega
  have c : 64 ≤ s.dx := by have := of_decide_eq_false c; omega
  by_cases w : Whole8 d
  · rw [ite_eq_left w]
    refine .jmp (loop_ok I N g _ rfl (q := 0) (A _ rfl rfl ?_ R rfl) (by omega) fun h => absurd w h)
    dsimp only [next, Y.next, St.set, St.get, St.fl]; omega
  · rw [ite_eq_right w]
    refine .i trivial (.i trivial (.jmp (loop_ok I N g _ rfl (q := 0) (A _ rfl rfl ?_ R rfl) (by omega) fun _ => ?_)))
    · dsimp only [next, Z.next, Y.next, St.set, St.get, St.src, St.fl, Sz.opd]; omega
    · dsimp only [next, Z.next, Y.next, St.set, St.get, St.src, St.fl, Sz.opd, St.setk]
      rw [show ∀ (z : Zs) (v : BitVec 64), (z.setk 1 v).k 1 = v from fun _ _ => rfl, kset8]
      exact low_all
end Minlz.Huffman.AVX512.Pack
