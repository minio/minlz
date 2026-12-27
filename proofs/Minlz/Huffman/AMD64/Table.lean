import Minlz.TCB.HuffmanTables
import Minlz.Huffman.Steps
/-! The table `avx2DecTab` of amd64's Huffman decoder. -/
namespace Minlz.Huffman.AMD64
open Minlz.Asm

/-- The table is in memory. -/
structure Tab (W : World) (m0 : Nat → Byte) : Prop where
  ro : ∀ i w, i + w ≤ 9568 → W.ro (W.glob 0 + i) w
  val : ∀ i, i < 9568 → m0 (W.glob 0 + i) = decTab i
variable {W : World} {A : Adrs} {P : Prog} {ops : List Op} {m0 m : Nat → Byte}
theorem Tab.rd (T : Tab W m0) {a w : Nat} (i : Nat) (e : a = W.glob 0 + i) (h : i + w ≤ 9568) : W.ro a w := e ▸ T.ro i w h
theorem Tab.at (T : Tab W m0) (E : Env W A P ops m0) (K : Kept W m0 m) {a : Nat} (i : Nat) (e : a = W.glob 0 + i) {j : Nat} (h : i + j < 9568) : m (a + j) = decTab (i + j) := by
  rw [← T.val _ h, e, Nat.add_assoc]; exact E.byte K (T.ro (i + j) 1 (by omega)) (j := 0) (by decide)
theorem Tab.top (T : Tab W m0) (E : Env W A P ops m0) : W.glob 0 + 9568 < 281474976710656 := (E.sep _ _ (T.ro 0 9568 (by decide)) (by decide)).2.2
end Minlz.Huffman.AMD64
