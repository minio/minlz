import Minlz.TCB.EncodePhrases
import Minlz.TCB.Jobs
/-! What the functions do that write one operation of a plain block, and `matchLen`. How long an operation is says how much room it needs. -/
namespace Minlz.Encode
open Minlz.Block (length)
open Minlz.Asm (Bytes)
/-- `w` bytes of `x`, little-endian. -/
def bytesOf : Nat → Nat → Bytes
  | 0, _ => []
  | w + 1, x => BitVec.ofNat 8 x :: bytesOf w (x / 256)
/-- How many bytes the number `x` that follows a tag takes: 1, 2 or 3. -/
def width (x : Nat) : Nat := if x < 256 then 1 else if x < 65536 then 2 else 3
/-- What a tag holds for a length `n`, and the bytes that follow. A tag holds values below `ext`, which are `n - least`.
Otherwise what follows is `n - more`. -/
def lenV (ext least more n : Nat) : Nat := if n < least + ext then n - least else ext - 1 + width (n - more)
def lenX (ext least more n : Nat) : Bytes := if n < least + ext then [] else bytesOf (width (n - more)) (n - more)

/-- A tag. -/
def tag (v : Nat) : BitVec 8 := BitVec.ofNat 8 v
/-- `n` literals, less the literals themselves. -/
def litB (n : Nat) : Bytes := tag (8 * lenV 29 1 30 n) :: lenX 29 1 30 n
/-- `n` bytes from the last offset. -/
def repB (n : Nat) : Bytes := tag (8 * lenV 29 1 30 n + 4) :: lenX 29 1 30 n
/-- `n` bytes from `off` back, `off` at most 1024 and `n` at most 273. -/
def c1B (off n : Nat) : Bytes :=
  tag ((off - 1) % 4 * 64 + 4 * (if n < 19 then n - 4 else 15) + 1) :: tag ((off - 1) / 4) :: if n < 19 then [] else [tag (n - 18)]
/-- `n` bytes from `off` back, `off` from 64 to 65599. -/
def c2B (off n : Nat) : Bytes := tag (4 * lenV 61 4 64 n + 2) :: (bytesOf 2 (off - 64) ++ lenX 61 4 64 n)
/-- 1 to 4 literals, less the literals themselves, and then 4 to 11 bytes from `off` back. -/
def fuB (k off n : Nat) : Bytes := tag (3 + 8 * (k - 1) + 32 * (n - 4)) :: bytesOf 2 (off - 64)
/-- Up to 3 literals, less the literals themselves, and then `n` bytes from `off` back, `off` from 65536. -/
def c3B (k off n : Nat) : Bytes := bytesOf 4 (7 + 8 * k + 32 * lenV 61 4 64 n + 2048 * (off - 65536)) ++ lenX 61 4 64 n

end Minlz.Encode

namespace Minlz.Encode
open Minlz.Asm
/-- A copy of `n` bytes from `off` back, as `emitCopy` writes it: a long one from near is a Copy1 of 18 bytes and a repeat. -/
def copyB (off n : Nat) : Bytes :=
  if 65599 < off then c3B 0 off n else if 1024 < off then c2B off n else if n < 274 then c1B off n else c1B off 18 ++ repB (n - 18)
end Minlz.Encode

namespace Minlz.Encode
open Minlz.Asm
/-- `n` bytes of memory from `S`. -/
def stretch (m : Nat → Byte) (S n : Nat) : Bytes := (List.range n).map fun i => m (S + i)
end Minlz.Encode

namespace Minlz.Encode.Helper
open Minlz.Asm
namespace EmitCopyLits2
/-- `k` literals and a copy of `n` bytes from `off` back: what is left after 11 is a repeat. -/
def bytes (k off n : Nat) (ls : Bytes) : Bytes := fuB k off (min n 11) ++ ls ++ if n - 11 = 0 then [] else repB (n - 11)
end EmitCopyLits2
end Minlz.Encode.Helper

namespace Minlz.Encode.Helper
open Minlz.Asm
open Minlz.Huffman (Job buf)
open Minlz.Block (op shortOp)
open VG (Addr)
/-- The bytes `b`, whatever follows them, are read as one operation: `k` literals, which come next, and then `n` bytes from `off last` back, where `last` is the
offset of the copy before it. Its length has its shortest form. -/
def Reads (b : Bytes) (k : Nat) (off : Nat → Nat) (n : Nat) : Prop := ∀ last rest, op last (b ++ rest) = some (⟨k, off last, n⟩, rest) ∧ shortOp (b ++ rest) = true
/-- `w` is an operation with the literals `ls` and a copy from `off` back, and maybe a repeat. Together they copy `n` bytes. -/
def Copies (w ls : Bytes) (off n : Nat) : Prop :=
  ∃ h t i, w = h ++ ls ++ t ∧ Reads h ls.length (fun _ => off) i ∧ (t = [] ∧ i = n ∨ ∃ j, i + j = n ∧ Reads t 0 id j)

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

end Minlz.Encode.Helper
