import Minlz.TCB.Helpers
import Minlz.Huffman.Jobs
import Minlz.Encode.HelperLits2
import Minlz.Encode.HelperLit
/-! The contracts of amd64's functions that write one operation for the encoders in Go, and of `matchLen`: what each is called with, and what it does. -/
namespace Minlz.Encode.Helper
open Minlz.Asm
open Minlz.Huffman (Job buf flat_buf)
open Minlz.Block (op shortOp)
open VG (Mem Addr)

/-! ### The functions
`z` bytes at `dst` may be written, and `r ≤ z` of them are the result. Lengths and capacities that a function does not look at may be anything. -/
/-! ### What is written is that -/
variable {n k off : Nat} {ls : Bytes}
theorem stretch_has {m : Nat → Byte} {D : Nat} {cs : Bytes} (h : Has m D cs) : stretch m D cs.length = cs := by
  apply List.ext_getElem (by rw [stretch_length])
  intro i h1 h2
  have := (stretch_getD (m := m) (S := D) h2).trans (h i h2)
  simpa [List.getD_eq_getElem?_getD, h1, h2] using this
theorem reads_lit (h1 : 0 < n) (h2 : n < 16777216) : Reads (litB n) n id 0 := fun l _ => litB_op h1 h2 l
theorem reads_rep (h1 : 0 < n) (h2 : n < 16777216) : Reads (repB n) 0 id n := fun l _ => repB_op h1 h2 l
theorem copies_copy (h1 : 4 ≤ n) (h2 : n < 16777216) (o1 : 1 ≤ off) (o2 : off < 2162688) : Copies (copyB off n) [] off n := by
  have one : ∀ {b : Bytes}, Reads b 0 (fun _ => off) n → Copies b [] off n := fun {b} h => ⟨b, [], n, by simp, h, .inl ⟨rfl, rfl⟩⟩
  unfold copyB; split
  · exact one fun l _ => c3B_op (by omega) h1 h2 (by omega) o2 l
  split
  · exact one fun l _ => c2B_op h1 h2 (by omega) (by omega) l
  split
  · exact one fun l _ => c1B_op h1 (by omega) o1 (by omega) l
  · exact ⟨c1B off 18, repB (n - 18), 18, by simp, fun l _ => c1B_op (by omega) (by omega) o1 (by omega) l, .inr ⟨n - 18, by omega, reads_rep (by omega) (by omega)⟩⟩
theorem copies_lits2 (hk : ls.length = k) (k1 : 1 ≤ k) (k4 : k ≤ 4) (h1 : 4 ≤ n) (h2 : n < 16777216) (o1 : 64 ≤ off) (o2 : off < 65600) :
    Copies (EmitCopyLits2.bytes k off n ls) ls off n := by
  refine ⟨_, _, min n 11, rfl, fun l _ => by rw [hk]; exact fuB_op k1 k4 (by omega) (by omega) o1 o2 l, ?_⟩
  by_cases c : n - 11 = 0
  · exact .inl ⟨ite_eq_left c, by omega⟩
  · rw [ite_eq_right c]; exact .inr ⟨n - 11, by omega, reads_rep (by omega) (by omega)⟩
theorem copies_lits3 (hk : ls.length = k) (k3 : k ≤ 3) (h1 : 4 ≤ n) (h2 : n < 16777216) (o1 : 65536 ≤ off) (o2 : off < 2162688) : Copies (c3B k off n ++ ls) ls off n :=
  ⟨c3B k off n, [], n, by simp, fun l _ => by rw [hk]; exact c3B_op k3 h1 h2 o1 o2 l, .inl ⟨rfl, rfl⟩⟩
end Minlz.Encode.Helper
