import Minlz.Elements
/-! Steps through code with AVX-512, and what the registers and masks are after them. -/
namespace Minlz.Asm
open _root_.Minlz.AMD64 (el els el_els els_bit el_vec)
set_option linter.unusedSimpArgs false
variable {Lab : Type} {code : Lab → List (Ln Lab)} {W : World} {Q : St → Prop} {c' : List (Ln Lab)}

/-- One instruction, whose bounds `omega` proves. -/
macro "z1" : tactic => `(tactic|
  (refine Run.i ?_ ?_
   · first | exact trivial | (dsimp only [ok, Z.ok, Y.ok, Wr, Rd, St.set, St.get, St.setz, St.setk, St.src, St.fl, St.idx, Sc.mul, St.ea]; nw; omega)
   dsimp only [next, Z.next, Y.next, St.set, St.get, St.setz, St.setk, St.src, St.fl, St.idx, Sc.mul, St.ea, Sz.opd, Sz.res]
   nw))
/-- One instruction, of which `h` says that it is allowed. -/
macro "zo" h:term : tactic => `(tactic|
  (refine Run.i ?_ ?_
   · dsimp only [ok, Z.ok, Y.ok, Wr, Rd, St.set, St.get, St.setz, St.setk, St.src, St.fl, St.idx, Sc.mul, St.ea]; nw; exact $h
   dsimp only [next, Z.next, Y.next, St.set, St.get, St.setz, St.setk, St.src, St.fl, St.idx, Sc.mul, St.ea, Sz.opd, Sz.res]
   nw))
/-- One load, from a buffer that is only read. -/
macro "zr" h:term : tactic => `(tactic| zo Or.inr (Or.inr $h))

/-! ### Registers -/
theorem bits_bit {f : Nat → Bool} {i : Nat} (h : i < 64) : (AMD64.bits f).getLsbD i = f i := by
  rw [AMD64.bits, BitVec.getLsbD_setWidth, els_bit 1 _ (by decide) 64 _ (by decide), Nat.div_one, Nat.mod_one]; simp [h]
theorem z_setz {z : Zs} {r x : Fin 32} {v : BitVec 512} : (z.setz r v).z x = if x = r then v else z.z x := rfl
theorem k_setk {z : Zs} {r x : Fin 8} {v : BitVec 64} : (z.setk r v).k x = if x = r then v else z.k x := rfl
theorem z_setk {z : Zs} {r : Fin 8} {v : BitVec 64} : (z.setk r v).z = z.z := rfl
theorem k_setz {z : Zs} {r : Fin 32} {v : BitVec 512} : (z.setz r v).k = z.k := rfl
/-- What vectors and masks are after several steps. -/
macro "zv" : tactic => `(tactic| simp only [z_setz, k_setk, z_setk, k_setz, Fin.isValue, Fin.reduceEq, reduceIte])
theorem all_at {j : Nat} (hj : j < 64) (h : (BitVec.allOnes 64).getLsbD j = false) {p : Prop} : p := by
  rw [BitVec.getLsbD_allOnes, decide_eq_true hj] at h; cases h
theorem low_512 {x : BitVec 512} : AMD64.low 512 x = x := by simp [AMD64.low]
/-- One instruction on registers, whose result gets a name. -/
theorem reg_ok {f : AMD64.Zf} {d x y : Fin 32} {k : Fin 8} {s : St} (g : ∀ v, v = f.op (s.zs.z d) (s.zs.z x) (s.zs.z y) (s.zs.k k) → Run code W Q c' { s with zs := s.zs.setz d v }) :
    Run code W Q (.i (.avx (.reg f d x y k)) :: c') s := .i trivial (g _ rfl)
macro "zg" v:ident h:ident : tactic => `(tactic| (refine reg_ok fun $v $h => ?_; simp only [AMD64.Zf.op, z_setz, k_setk, z_setk, k_setz, Fin.isValue, Fin.reduceEq, reduceIte] at $h:ident))
theorem same_trans {s t u : St} : ∀ {l : List R}, Same l s t → Same l t u → Same l s u
  | [], _, _ => trivial
  | _ :: _, ⟨a, b⟩, ⟨c, d⟩ => ⟨c.trans a, same_trans b d⟩
/-- The smaller one of two, as `CMOVLT` picks it. -/
theorem slt_min {a b : Nat} (ha : a < 9223372036854775808) (hb : b < 9223372036854775808) : (if (a + 9223372036854775808) % W64 < (b + 9223372036854775808) % W64 then a else b) = min a b := by split <;> omega

/-! ### Masks -/
theorem kset8 {v : Nat} : BitVec.ofNat 64 (v % 256 ^ 8) = BitVec.ofNat 64 v := by
  apply BitVec.eq_of_toNat_eq; rw [BitVec.toNat_ofNat, BitVec.toNat_ofNat]; omega
/-- A mask with the low `z` bits. -/
def Low (k : BitVec 64) (z : Nat) : Prop := ∀ i, i < 64 → k.getLsbD i = decide (i < z)
theorem low_ok {z : Nat} : Low (BitVec.ofNat 64 (18446744073709551615 % 2 ^ z)) z := fun i hi => by
  rw [BitVec.getLsbD_ofNat, show 18446744073709551615 = 2 ^ 64 - 1 from rfl, Nat.testBit_mod_two_pow, Nat.testBit_two_pow_sub_one]; simp [hi]
theorem cmp_bit {op : AMD64.Cmp} {k : BitVec 64} {x y : BitVec 512} {j : Nat} (hj : j < 64) : (AMD64.cmpb op k x y).getLsbD j = (op.op (el 8 x j) (el 8 y j) && k.getLsbD j) := bits_bit hj
end Minlz.Asm
