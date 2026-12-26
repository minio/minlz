import Minlz.Huffman.Jobs
import Minlz.Encode.HelperLits2
import Minlz.Encode.HelperLit
/-! The contracts of amd64's functions that write one operation for the encoders in Go, and of `matchLen`: what each is called with, and what it does. -/
namespace Minlz.Encode.Helper
open Minlz.Asm
open Minlz.Huffman (Job buf flat_buf)
open Minlz.Block (op shortOp)
open VG (Mem Addr)

/-- The bytes `b`, whatever follows them, are read as one operation: `k` literals, which come next, and then `n` bytes from `off last` back, where `last` is the
offset of the copy before it. Its length has its shortest form. -/
def Reads (b : Bytes) (k : Nat) (off : Nat → Nat) (n : Nat) : Prop := ∀ last rest, op last (b ++ rest) = some (⟨k, off last, n⟩, rest) ∧ shortOp (b ++ rest) = true
/-- `w` is an operation with the literals `ls` and a copy from `off` back, and maybe a repeat. Together they copy `n` bytes. -/
def Copies (w ls : Bytes) (off n : Nat) : Prop :=
  ∃ h t i, w = h ++ ls ++ t ∧ Reads h ls.length (fun _ => off) i ∧ (t = [] ∧ i = n ∨ ∃ j, i + j = n ∧ Reads t 0 id j)

/-! ### The functions
`z` bytes at `dst` may be written, and `r ≤ z` of them are the result. Lengths and capacities that a function does not look at may be anything. -/
/-- `n` literals. Without any it writes nothing. -/
def emitLiteral (dst lit : Addr) (z n : Nat) (x y w : BitVec 64) : Job where
  args := [dst, x, y, lit, BitVec.ofNat 64 n, w]
  out := true
  writes := [(dst, z)]
  reads := [(lit, n)]
  fine _ := n < 16777216 ∧ (1 ≤ n → (litB n).length + n ≤ z)
  does mem m r := r ≤ z ∧ (n = 0 → r = 0) ∧ (1 ≤ n → ∃ h, stretch m dst.toNat r = h ++ stretch (flat mem) lit.toNat n ∧ Reads h n id 0)
/-- A repeat of `n` bytes. The code writes a length of 3 bytes with 4, so `dst` needs room for one more byte. -/
def emitRepeat (dst : Addr) (z n : Nat) (x y : BitVec 64) : Job where
  args := [dst, x, y, BitVec.ofNat 64 n]
  out := true
  writes := [(dst, z)]
  reads := []
  fine _ := (1 ≤ n ∧ n < 16777216) ∧ (repB n).length + 1 ≤ z
  does _ m r := r ≤ z ∧ Reads (stretch m dst.toNat r) 0 id n
/-- A copy of `n` bytes from `off` back. -/
def emitCopy (dst : Addr) (z off n : Nat) (x y : BitVec 64) : Job where
  args := [dst, x, y, BitVec.ofNat 64 off, BitVec.ofNat 64 n]
  out := true
  writes := [(dst, z)]
  reads := []
  fine _ := (4 ≤ n ∧ n < 16777216) ∧ (1 ≤ off ∧ off < 2162688) ∧ (copyB off n).length + 1 ≤ z
  does _ m r := r ≤ z ∧ Copies (stretch m dst.toNat r) [] off n
/-- `k` literals, 1 to 4, and a copy. Go's comment allows an offset from 1, but the operation can hold only those from 64. The Go code calls it only for these. -/
def emitCopyLits2 (dst lits : Addr) (z k off n : Nat) (x y w : BitVec 64) : Job where
  args := [dst, x, y, lits, BitVec.ofNat 64 k, w, BitVec.ofNat 64 off, BitVec.ofNat 64 n]
  out := true
  writes := [(dst, z)]
  reads := [(lits, k)]
  fine mem := (1 ≤ k ∧ k ≤ 4) ∧ (4 ≤ n ∧ n < 16777216) ∧ (64 ≤ off ∧ off < 65600) ∧ (EmitCopyLits2.bytes k off n (stretch (flat mem) lits.toNat k)).length + 1 ≤ z
  does mem m r := r ≤ z ∧ Copies (stretch m dst.toNat r) (stretch (flat mem) lits.toNat k) off n
/-- The same for 1 to 3 literals and offsets from 65536. Here too Go's comment allows less. -/
def emitCopyLits3 (dst lits : Addr) (z k off n : Nat) (x y w : BitVec 64) : Job where
  args := [dst, x, y, lits, BitVec.ofNat 64 k, w, BitVec.ofNat 64 off, BitVec.ofNat 64 n]
  out := true
  writes := [(dst, z)]
  reads := [(lits, k)]
  fine _ := (1 ≤ k ∧ k ≤ 3) ∧ (4 ≤ n ∧ n < 16777216) ∧ (65536 ≤ off ∧ off < 2162688) ∧ (c3B k off n).length + k + 1 ≤ z
  does mem m r := r ≤ z ∧ Copies (stretch m dst.toNat r) (stretch (flat mem) lits.toNat k) off n
/-- In how many bytes from their start `a`, which has `n`, and `b`, which has no fewer, agree. It writes nothing: the buffer in `writes` is empty. -/
def matchLen (a b : Addr) (n : Nat) (x y w : BitVec 64) : Job where
  args := [a, BitVec.ofNat 64 n, x, b, y, w]
  out := true
  writes := [(0, 0)]
  reads := [(a, n), (b, n)]
  fine _ := n < 2147483648
  does mem _ r := r ≤ n ∧ (∀ i, i < r → buf mem a i = buf mem b i) ∧ (r < n → buf mem a r ≠ buf mem b r)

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
