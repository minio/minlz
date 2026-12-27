import Minlz.TCB.Run
/-! What the encoders and the decoders of blocks with a phrase book are given of it. -/
namespace Minlz
open Minlz.Asm
open VG (Mem Addr)

/-- What Go's `parseDictPhrases` makes of the phrase book `ent`: for each number, the directory has where the entry begins and, in the top byte, its length, which is at most
64. The entry is there in the `blen` bytes of the book, and 64 bytes from where it begins are. -/
def Phrases (mem : Mem) (ent : Nat → List Byte) (dir book : Addr) (blen : Nat) : Prop :=
  ∀ e, e < 65536 → ∃ o, (mem.readW (dir + BitVec.ofNat 64 (4 * e)) 32).toNat = o + 2 ^ 24 * (ent e).length ∧ (ent e).length ≤ 64 ∧ o < 2 ^ 24 ∧
    o + 64 ≤ blen ∧ bytes mem (book + BitVec.ofNat 64 o) (ent e).length = ent e
end Minlz
