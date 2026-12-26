import Minlz.Search.Job
import Minlz.Search.PackBits
import Minlz.ARM64.Cpu
/-! `packBits` for arm64, proved on Verified Garbage's arm64 machine. -/
namespace Minlz.ARM64
open Minlz.Asm Minlz.Huffman Minlz.Search
open VG (Mem Addr)

/-- It has no frame. -/
@[reducible] def packBitsLay : Lay := encLay 0 8 0 16 6 false fun _ => none
variable (v : cpu.State)
theorem packBitsNEON_vg (dst src : Addr) (n : Nat) (c c' : BitVec 64) : (packBits 128 dst src n c c').Done cpu (packBitsLay) NEON.code .entry v := fun p f hsp => by
  have all : link.Whole (packBitsLay) NEON.code := by whole
  have h0 := p.hi (dst, n / 8) (by simp [packBits]); have h1 := p.hi (src, n) (by simp [packBits]); have s0 := p.sep (dst, n / 8) (by simp [packBits]) (src, n) (by simp [packBits])
  dsimp only [Simd.Apart] at h0 h1 s0
  have en : (BitVec.ofNat 64 n).toNat = n := Nat.mod_eq_of_lt (by omega)
  refine p.runs link (slots := 0) (sp := 8) (arr := 0) (vec := 16) rfl (by simp [packBits]) all hsp (tab := fun _ => 0) (fun _ _ h => by cases h) (fun s h => ?_) (encLay_ok (by simp [packBits]) (by decide) (by decide) (by decide) (by decide))
  refine (neon_ok (D := dst.toNat) (S := src.toNat) (n := n)
    ⟨⟨p.arg (k := 0) (by simp [packBits]), p.arg (k := 3) (by simp [packBits]), (p.arg (k := 4) (by simp [packBits])).trans en⟩, ⟨rfl, rfl⟩, by omega, fun a w h1 h2 => ⟨(src, n), by simp [packBits], h1, h2⟩, by omega, f.1,
      fun i hi => by dsimp only; rw [flat_buf]; exact f.2 i hi⟩ h).mono fun u q => ?_
  dsimp only [Left] at q; simp only [flat_buf] at q; exact q
#print axioms packBitsNEON_vg
end Minlz.ARM64
