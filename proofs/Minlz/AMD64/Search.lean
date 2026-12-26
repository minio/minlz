import Minlz.Search.Job
import Minlz.Search.PackBits
import Minlz.AMD64.Cpu
/-! `packBits` for amd64, proved on Verified Garbage's x86-64 machine. -/
namespace Minlz.AMD64
open Minlz.Asm Minlz.Huffman Minlz.Search
open VG (Mem Addr)

/-- They have no frame, and vectors of `vec` bytes. -/
@[reducible] def packBitsLay (vec : Nat) : Lay := encLay 0 8 0 vec 6 false fun _ => none
variable (v : cpu.State)
theorem packBitsSSE2_vg (dst src : Addr) (n : Nat) (c c' : BitVec 64) : (packBits 256 dst src n c c').Done cpu (packBitsLay 16) SSE2.code .entry v := fun p f hsp => by
  have all : link.Whole (packBitsLay 16) SSE2.code := by whole
  have h0 := p.hi (dst, n / 8) (by simp [packBits]); have h1 := p.hi (src, n) (by simp [packBits]); have s0 := p.sep (dst, n / 8) (by simp [packBits]) (src, n) (by simp [packBits])
  dsimp only [Simd.Apart] at h0 h1 s0
  have en : (BitVec.ofNat 64 n).toNat = n := Nat.mod_eq_of_lt (by omega)
  refine p.runs link (slots := 0) (sp := 8) (arr := 0) (vec := 16) rfl (by simp [packBits]) all hsp (tab := fun _ => 0) (fun _ _ h => by cases h) (fun s h => ?_) (encLay_ok (by simp [packBits]) (by decide) (by decide) (by decide) (by decide))
  refine (sse2_ok (D := dst.toNat) (S := src.toNat) (n := n)
    ⟨⟨p.arg (k := 0) (by simp [packBits]), p.arg (k := 3) (by simp [packBits]), (p.arg (k := 4) (by simp [packBits])).trans en⟩, ⟨rfl, rfl⟩, by omega, fun a w h1 h2 => ⟨(src, n), by simp [packBits], h1, h2⟩, by omega, f.1,
      fun i hi => by dsimp only; rw [flat_buf]; exact f.2 i hi⟩ h).mono fun u q => ?_
  dsimp only [Left] at q; simp only [flat_buf] at q; exact q
#print axioms packBitsSSE2_vg
theorem packBitsAVX2_vg (dst src : Addr) (n : Nat) (c c' : BitVec 64) : (packBits 256 dst src n c c').Done cpu (packBitsLay 32) AVX2.code .entry v := fun p f hsp => by
  have all : link.Whole (packBitsLay 32) AVX2.code := by whole
  have h0 := p.hi (dst, n / 8) (by simp [packBits]); have h1 := p.hi (src, n) (by simp [packBits]); have s0 := p.sep (dst, n / 8) (by simp [packBits]) (src, n) (by simp [packBits])
  dsimp only [Simd.Apart] at h0 h1 s0
  have en : (BitVec.ofNat 64 n).toNat = n := Nat.mod_eq_of_lt (by omega)
  refine p.runs link (slots := 0) (sp := 8) (arr := 0) (vec := 32) rfl (by simp [packBits]) all hsp (tab := fun _ => 0) (fun _ _ h => by cases h) (fun s h => ?_) (encLay_ok (by simp [packBits]) (by decide) (by decide) (by decide) (by decide))
  refine (avx2_ok (D := dst.toNat) (S := src.toNat) (n := n)
    ⟨⟨p.arg (k := 0) (by simp [packBits]), p.arg (k := 3) (by simp [packBits]), (p.arg (k := 4) (by simp [packBits])).trans en⟩, ⟨rfl, rfl⟩, by omega, fun a w h1 h2 => ⟨(src, n), by simp [packBits], h1, h2⟩, by omega, f.1,
      fun i hi => by dsimp only; rw [flat_buf]; exact f.2 i hi⟩ h).mono fun u q => ?_
  dsimp only [Left] at q; simp only [flat_buf] at q; exact q
#print axioms packBitsAVX2_vg
end Minlz.AMD64
