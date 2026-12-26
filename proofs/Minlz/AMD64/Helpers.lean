import Minlz.Encode.HelperJobs
import Minlz.AMD64.Cpu
/-! amd64's functions that write one operation for the encoders in Go, and `matchLen`, proved on Verified Garbage's x86-64 machine. -/
namespace Minlz.AMD64
open Minlz.Asm Minlz.Huffman Minlz.Encode Minlz.Encode.Helper
open VG (Mem Addr)
variable (v : cpu.State)

/-- None has a frame. -/
@[reducible] def helpLay (n : Nat) : Lay := encLay 0 8 0 16 n true fun _ => none
theorem emitLiteral_vg (dst lit : Addr) (z n : Nat) (x y w : BitVec 64) : (emitLiteral dst lit z n x y w).Done cpu (helpLay 6) EmitLiteral.code .entry v := fun p f hsp => by
  have all : link.Whole (helpLay 6) EmitLiteral.code := by whole
  obtain ⟨small, room⟩ := f
  have h0 := p.hi (dst, z) (by simp [emitLiteral]); have h1 := p.hi (lit, n) (by simp [emitLiteral])
  have a1 := p.sep (dst, z) (by simp [emitLiteral]) (lit, n) (by simp [emitLiteral])
  dsimp only [Simd.Apart] at h0 h1 a1
  have ha := fun k (hk : k < 6) => p.arg (tab := fun _ => 0) (arr := 0) (k := k) hk
  have en : (BitVec.ofNat 64 n).toNat = n := Nat.mod_eq_of_lt (by omega)
  refine p.runs link (slots := 0) (sp := 8) (arr := 0) (vec := 16) rfl (by simp [emitLiteral]) all hsp (tab := fun _ => 0) (fun _ _ h => by cases h) (fun s h => ?_) (encLay_ok (by simp [emitLiteral]) (by decide) (by decide) (by decide) (by decide))
  by_cases c : n = 0
  · refine (EmitLiteral.none s ((ha 4 (by decide)).trans (en.trans c))).mono fun u q => ?_
    exact ⟨by rw [q.1]; exact Nat.zero_le _, fun _ => q.1, fun h => by omega⟩
  · have room := room (by omega)
    refine (EmitLiteral.run (D := dst.toNat) (S := lit.toNat) (n := n) s (ha 0 (by decide)) (ha 3 (by decide)) ((ha 4 (by decide)).trans en) ⟨Nat.le_refl _, Nat.add_le_add_left room _, ⟨Nat.le_refl _, Nat.le_refl _⟩, by omega, small, a1.symm, ⟨h0, h1⟩⟩).mono fun u q => ?_
    obtain ⟨q1, q2⟩ := q
    refine ⟨by rw [q1, List.length_append, stretch_length]; exact room, fun h => absurd h c, fun _ => ⟨litB n, ?_, reads_lit (by omega) small⟩⟩
    rw [q1, stretch_has q2.new, h]
#print axioms emitLiteral_vg
theorem emitRepeat_vg (dst : Addr) (z n : Nat) (x y : BitVec 64) : (emitRepeat dst z n x y).Done cpu (helpLay 4) EmitRepeat.code .entry v := fun p f hsp => by
  have all : link.Whole (helpLay 4) EmitRepeat.code := by whole
  obtain ⟨⟨n1, n2⟩, room⟩ := f
  have h0 := p.hi (dst, z) (by simp [emitRepeat]); dsimp only at h0
  have ha := fun k (hk : k < 4) => p.arg (tab := fun _ => 0) (arr := 0) (k := k) hk
  have en : (BitVec.ofNat 64 n).toNat = n := Nat.mod_eq_of_lt (by omega)
  refine p.runs link (slots := 0) (sp := 8) (arr := 0) (vec := 16) rfl (by simp [emitRepeat]) all hsp (tab := fun _ => 0) (fun _ _ h => by cases h) (fun s h => ?_) (encLay_ok (by simp [emitRepeat]) (by decide) (by decide) (by decide) (by decide))
  refine (EmitRepeat.run (D := dst.toNat) (n := n) s (ha 0 (by decide)) ((ha 3 (by decide)).trans en) n1 n2 (Nat.le_refl _) (Nat.add_le_add_left room _) h0).mono fun u ⟨q1, q2⟩ => ?_
  refine ⟨by omega, ?_⟩
  rw [q1, stretch_has q2.new]; exact reads_rep n1 n2
#print axioms emitRepeat_vg
theorem emitCopy_vg (dst : Addr) (z off n : Nat) (x y : BitVec 64) : (emitCopy dst z off n x y).Done cpu (helpLay 5) EmitCopy.code .entry v := fun p f hsp => by
  have all : link.Whole (helpLay 5) EmitCopy.code := by whole
  obtain ⟨⟨n1, n2⟩, ⟨o1, o2⟩, room⟩ := f
  have h0 := p.hi (dst, z) (by simp [emitCopy]); dsimp only at h0
  have ha := fun k (hk : k < 5) => p.arg (tab := fun _ => 0) (arr := 0) (k := k) hk
  have en : ∀ k, k < 16777216 → (BitVec.ofNat 64 k).toNat = k := fun k hk => Nat.mod_eq_of_lt (by omega)
  refine p.runs link (slots := 0) (sp := 8) (arr := 0) (vec := 16) rfl (by simp [emitCopy]) all hsp (tab := fun _ => 0) (fun _ _ h => by cases h) (fun s h => ?_) (encLay_ok (by simp [emitCopy]) (by decide) (by decide) (by decide) (by decide))
  refine (EmitCopy.run (D := dst.toNat) (off := off) (n := n) s (ha 0 (by decide)) ((ha 3 (by decide)).trans (en off (by omega))) ((ha 4 (by decide)).trans (en n n2)) n1 n2 o1 o2 (Nat.le_refl _) (Nat.add_le_add_left room _) h0).mono fun u ⟨q1, q2⟩ => ?_
  refine ⟨by omega, ?_⟩
  rw [q1, stretch_has q2.new]; exact copies_copy n1 n2 o1 o2
#print axioms emitCopy_vg
theorem emitCopyLits2_vg (dst lits : Addr) (z k off n : Nat) (x y w : BitVec 64) : (emitCopyLits2 dst lits z k off n x y w).Done cpu (helpLay 8) EmitCopyLits2.code .entry v := fun p f hsp => by
  have all : link.Whole (helpLay 8) EmitCopyLits2.code := by whole
  obtain ⟨⟨k1, k4⟩, ⟨n1, n2⟩, ⟨o1, o2⟩, room⟩ := f
  have h0 := p.hi (dst, z) (by simp [emitCopyLits2]); have h1 := p.hi (lits, k) (by simp [emitCopyLits2])
  have a1 := p.sep (dst, z) (by simp [emitCopyLits2]) (lits, k) (by simp [emitCopyLits2])
  dsimp only [Simd.Apart] at h0 h1 a1
  have ha := fun k (hk : k < 8) => p.arg (tab := fun _ => 0) (arr := 0) (k := k) hk
  have en : ∀ k, k < 16777216 → (BitVec.ofNat 64 k).toNat = k := fun k hk => Nat.mod_eq_of_lt (by omega)
  refine p.runs link (slots := 0) (sp := 8) (arr := 0) (vec := 16) rfl (by simp [emitCopyLits2]) all hsp (tab := fun _ => 0) (fun _ _ h => by cases h) (fun s h => ?_) (encLay_ok (by simp [emitCopyLits2]) (by decide) (by decide) (by decide) (by decide))
  rw [← h] at room
  refine (EmitCopyLits2.run (D := dst.toNat) (L := lits.toNat) (k := k) (off := off) (n := n) s (ha 0 (by decide)) (ha 3 (by decide)) ((ha 4 (by decide)).trans (en k (by omega))) ((ha 6 (by decide)).trans (en off (by omega))) ((ha 7 (by decide)).trans (en n n2))
    k1 k4 n1 n2 o1 o2 (Nat.le_refl _) (Nat.add_le_add_left room _) ⟨Nat.le_refl _, Nat.le_refl _⟩ a1.symm ⟨h0, h1⟩).mono fun u ⟨q1, q2⟩ => ?_
  refine ⟨by rw [q1]; exact Nat.le_of_succ_le room, ?_⟩
  rw [q1, stretch_has q2.new, h]; exact copies_lits2 stretch_length k1 k4 n1 n2 o1 o2
#print axioms emitCopyLits2_vg
theorem emitCopyLits3_vg (dst lits : Addr) (z k off n : Nat) (x y w : BitVec 64) : (emitCopyLits3 dst lits z k off n x y w).Done cpu (helpLay 8) EmitCopyLits3.code .entry v := fun p f hsp => by
  have all : link.Whole (helpLay 8) EmitCopyLits3.code := by whole
  obtain ⟨⟨k1, k3⟩, ⟨n1, n2⟩, ⟨o1, o2⟩, room⟩ := f
  have h0 := p.hi (dst, z) (by simp [emitCopyLits3]); have h1 := p.hi (lits, k) (by simp [emitCopyLits3])
  have a1 := p.sep (dst, z) (by simp [emitCopyLits3]) (lits, k) (by simp [emitCopyLits3])
  dsimp only [Simd.Apart] at h0 h1 a1
  have ha := fun k (hk : k < 8) => p.arg (tab := fun _ => 0) (arr := 0) (k := k) hk
  have en : ∀ k, k < 16777216 → (BitVec.ofNat 64 k).toNat = k := fun k hk => Nat.mod_eq_of_lt (by omega)
  refine p.runs link (slots := 0) (sp := 8) (arr := 0) (vec := 16) rfl (by simp [emitCopyLits3]) all hsp (tab := fun _ => 0) (fun _ _ h => by cases h) (fun s h => ?_) (encLay_ok (by simp [emitCopyLits3]) (by decide) (by decide) (by decide) (by decide))
  refine (EmitCopyLits3.run (D := dst.toNat) (L := lits.toNat) (k := k) (off := off) (n := n) s (ha 0 (by decide)) (ha 3 (by decide)) ((ha 4 (by decide)).trans (en k (by omega))) ((ha 6 (by decide)).trans (en off (by omega))) ((ha 7 (by decide)).trans (en n n2))
    k1 k3 n1 n2 o1 o2 (Nat.le_refl _) (Nat.add_le_add_left room _) ⟨Nat.le_refl _, Nat.le_refl _⟩ a1.symm ⟨h0, h1⟩).mono fun u ⟨q1, q2⟩ => ?_
  refine ⟨by rw [q1, List.length_append, stretch_length]; exact Nat.le_of_succ_le room, ?_⟩
  rw [q1, stretch_has q2.new, h]; exact copies_lits3 stretch_length k3 n1 n2 o1 o2
#print axioms emitCopyLits3_vg
theorem matchLen_vg (a b : Addr) (n : Nat) (x y w : BitVec 64) : (matchLen a b n x y w).Done cpu (helpLay 6) Helper.MatchLen.code .entry v := fun p f hsp => by
  have all : link.Whole (helpLay 6) Helper.MatchLen.code := by whole
  have small : n < 2147483648 := f
  have h0 := p.hi (a, n) (by simp [matchLen]); have h1 := p.hi (b, n) (by simp [matchLen]); dsimp only at h0 h1
  have ha := fun k (hk : k < 6) => p.arg (tab := fun _ => 0) (arr := 0) (k := k) hk
  have en : (BitVec.ofNat 64 n).toNat = n := Nat.mod_eq_of_lt (by omega)
  refine p.runs link (slots := 0) (sp := 8) (arr := 0) (vec := 16) rfl (by simp [matchLen]) all hsp (tab := fun _ => 0) (fun _ _ h => by cases h) (fun s h => ?_) (encLay_ok (by simp [matchLen]) (by decide) (by decide) (by decide) (by decide))
  refine (Helper.MatchLen.run (A := a.toNat) (B := b.toNat) (n := n) s (ha 0 (by decide)) ((ha 1 (by decide)).trans en) (ha 3 (by decide)) (fun i w h1 h2 => .inr (.inr ⟨(a, n), by simp [matchLen], h1, h2⟩))
    (fun i w h1 h2 => .inr (.inr ⟨(b, n), by simp [matchLen], h1, h2⟩)) ⟨h0, h1⟩ small).mono fun u q => ?_
  rw [h] at q; simp only [flat_buf] at q; exact q.2
#print axioms matchLen_vg
end Minlz.AMD64
