import Minlz.Link
/-! What the encoders and the decoders of blocks with a phrase book are given of it. -/
namespace Minlz
open Minlz.Asm
open VG (Mem Addr)

/-- What Go's `parseDictPhrases` makes of the phrase book `ent`: for each number, the directory has where the entry begins and, in the top byte, its length, which is at most
64. The entry is there in the `blen` bytes of the book, and 64 bytes from where it begins are. -/
def Phrases (mem : Mem) (ent : Nat → List Byte) (dir book : Addr) (blen : Nat) : Prop :=
  ∀ e, e < 65536 → ∃ o, (mem.readW (dir + BitVec.ofNat 64 (4 * e)) 32).toNat = o + 2 ^ 24 * (ent e).length ∧ (ent e).length ≤ 64 ∧ o < 2 ^ 24 ∧
    o + 64 ≤ blen ∧ bytes mem (book + BitVec.ofNat 64 o) (ent e).length = ent e

/-- The same for the memory of the proof's machine, with the addresses as numbers. -/
@[reducible] def Listed (m : Nat → Byte) (ent : Nat → List Byte) (dir book blen : Nat) : Prop :=
  ∀ e, e < 65536 → ∃ o, le m (dir + e * 4) 4 = o + 2 ^ 24 * (ent e).length ∧ (ent e).length ≤ 64 ∧ o < 2 ^ 24 ∧ o + 64 ≤ blen ∧ ∀ i (h : i < (ent e).length), m (book + o + i) = (ent e)[i]
theorem Phrases.listed {mem : Mem} {ent : Nat → List Byte} {dir book : Addr} {blen : Nat} (p : Phrases mem ent dir book blen) (hd : dir.toNat + 262144 < 2 ^ 48) :
    Listed (flat mem) ent dir.toNat book.toNat blen := by
  intro e he
  obtain ⟨o, h1, h2, h3, h4, h5⟩ := p e he
  refine ⟨o, Eq.trans ?_ h1, h2, h3, h4, fun i hi => ?_⟩
  · rw [Mem.readW, BitVec.setWidth_eq, show dir + BitVec.ofNat 64 (4 * e) = BitVec.ofNat 64 (dir.toNat + e * 4) by bv_omega]
    exact (read_le _ _ _ _ _ fun j _ => by simp only [flat, BitVec.ofNat_add]).symm
  · have q := bytes_getD (m := mem) (a := book + BitVec.ofNat 64 o) hi
    rw [h5, List.getD_eq_getElem?_getD, List.getElem?_eq_getElem hi, Option.getD_some] at q
    rw [q]; simp [flat, BitVec.ofNat_add]
end Minlz
