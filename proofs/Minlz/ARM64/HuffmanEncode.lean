import Minlz.Huffman.Jobs
import Minlz.Huffman.ARM64.Gather
import Minlz.Huffman.ARM64.PartFull
import Minlz.Huffman.ARM64.PartRight
import Minlz.Huffman.ARM64.PartNone
import Minlz.Huffman.ARM64.VertPack
import Minlz.Huffman.ARM64.NatPack
import Minlz.ARM64.Cpu
/-! The NEON functions that encode Huffman blocks, proved on Verified Garbage's arm64 machine. They have no frame, so the arguments begin at 8(SP). -/
namespace Minlz.ARM64
open Minlz.Asm Minlz.Huffman Minlz.Huffman.ARM64
open VG (Mem Addr)

/-- The names of the tables. check/check.py checks that those of Go hold what `P16Ok`, `CtabOk` and `packTab` say. -/
def fullSym : Nat → Option String | 0 => some "p16A" | 1 => some "p16B" | _ => none
def rightSym : Nat → Option String | 0 => some "ctab" | _ => none
def packSym : Nat → Option String | 0 => some "natPackTab" | _ => none
def PackOk (t : Nat → Byte) : Prop := ∀ e, e < 8 → 2 ≤ e → ∀ q, q < 5 → ∀ i, i < 16 → t (80 * e + (16 * q + i)) = packTab e q i
instance (t : Nat → Byte) : Decidable (PackOk t) := inferInstanceAs (Decidable (∀ e, e < 8 → _))
/-- They have no frame, and `n` arguments. -/
@[reducible] def neonLay (n : Nat) (out : Bool) (sym : Nat → Option String) : Lay := encLay 0 8 0 16 n out sym
variable (v : cpu.State)

theorem gatherNEON_vg (ranks src s2r : Addr) (n : Nat) : (gather 16 ranks src s2r n).Done cpu (neonLay 4 true fun _ => none) Gather.code .entry v := fun p f hsp => by
  have all : link.Whole (neonLay 4 true (fun _ => none)) Gather.code := by whole
  have h0 := p.hi (ranks, n) (by simp [gather]); have h1 := p.hi (src, n) (by simp [gather]); have h2 := p.hi (s2r, 256) (by simp [gather])
  have a1 := p.sep (ranks, n) (by simp [gather]) (src, n) (by simp [gather]); have a2 := p.sep (ranks, n) (by simp [gather]) (s2r, 256) (by simp [gather])
  dsimp only [Simd.Apart] at h0 h1 h2 a1 a2
  have en : (BitVec.ofNat 64 n).toNat = n := Nat.mod_eq_of_lt (by omega)
  refine p.runs link (slots := 0) (sp := 8) (arr := 0) (vec := 16) rfl (by simp [gather]) (by simp [gather]) all hsp (tab := fun _ => 0) (fun _ _ h => by cases h) (fun s h => ?_) (encLay_ok (by simp [gather]) (by decide) (by decide) (by decide) (by decide))
  refine (Gather.gather_ok (D := ranks.toNat) (S := src.toNat) (T := s2r.toNat) (n := n)
    ⟨⟨p.arg (k := 0) (by simp [gather]), p.arg (k := 1) (by simp [gather]), (p.arg (k := 2) (by simp [gather])).trans en, p.arg (k := 3) (by simp [gather])⟩, ⟨rfl, rfl⟩, by omega,
      fun a w h1 h2 => ⟨(src, n), by simp [gather], h1, h2⟩, fun a w h1 h2 => ⟨(s2r, 256), by simp [gather], h1, h2⟩, by omega, f.2⟩ f.1 h).mono fun u q => ?_
  dsimp only [Gather.Left] at q; simp only [flat_buf] at q; exact q
#print axioms gatherNEON_vg

theorem partFullNEON_vg (ranks right bm : Addr) (n thr : Nat) (w : BitVec 64) :
    (partFull ranks right bm n n (n / 8) thr w [(v.syms "p16A", 4096), (v.syms "p16B", 8192)] fun mem => (n % 64 = 0 ∧ 0 < n) ∧ P16Ok (buf mem (v.syms "p16A")) (buf mem (v.syms "p16B"))).Done cpu (neonLay 5 true fullSym) PartFull.code .entry v := fun p f hsp => by
  have all : link.Whole (neonLay 5 true (fullSym)) PartFull.code := by whole
  obtain ⟨hw, ⟨n64, n0⟩, T⟩ := f
  have h0 := p.hi (ranks, n) (by simp [partFull]); have h1 := p.hi (right, n) (by simp [partFull]); have h2 := p.hi (bm, n / 8) (by simp [partFull])
  have ap := p.apart
  simp only [partFull, List.pairwise_cons, List.mem_cons, List.not_mem_nil, or_false, forall_eq_or_imp, forall_eq, List.Pairwise.nil, and_true, false_implies, implies_true, Simd.Apart] at ap
  dsimp only at h0 h1 h2
  have en : (BitVec.ofNat 64 n).toNat = n := Nat.mod_eq_of_lt (by omega)
  refine p.runs link (slots := 0) (sp := 8) (arr := 0) (vec := 16) rfl (by simp [partFull]) (by simp [partFull]) all hsp (tab := fun k => if k = 0 then v.syms "p16A" else v.syms "p16B") (fun | 0, _, h => by cases h; rfl | 1, _, h => by cases h; rfl) (fun s h => ?_) (encLay_ok (by simp [partFull]) (by decide) (by decide) (by decide) (by decide))
  refine (PartFull.full_ok (R := ranks.toNat) (Rt := right.toNat) (B := bm.toNat) (n := n) (thr := thr)
    ⟨⟨p.arg (k := 0) (by simp [partFull]), p.arg (k := 1) (by simp [partFull]), p.arg (k := 2) (by simp [partFull]), (p.arg (k := 3) (by simp [partFull])).trans en, (congrArg (· % 256) (p.arg (k := 4) (by simp [partFull]))).trans hw⟩,
      ⟨rfl, rfl, rfl, rfl, rfl, rfl⟩, by omega, ⟨ap.1.1, ap.1.2, ap.2, by omega⟩, ⟨n64, n0⟩, fun a w h1 h2 => ⟨(v.syms "p16A", 4096), by simp [partFull], h1, h2⟩,
      fun a w h1 h2 => ⟨(v.syms "p16B", 8192), by simp [partFull], h1, h2⟩, ?_, fun a w ⟨b, hb, h3, h4⟩ h5 => ?_⟩ h).mono fun u q => ?_
  · simp only [ite_true, Nat.one_ne_zero, ite_false, flat_buf]; exact T
  · have s0 := p.sep (ranks, n) (by simp [partFull]) b hb; have s1 := p.sep (right, n) (by simp [partFull]) b hb; have s2 := p.sep (bm, n / 8) (by simp [partFull]) b hb
    have := p.hi b (List.mem_append_right _ hb)
    dsimp only [Simd.Apart] at s0 s1 s2; simp only [partFull, List.getD_cons_zero, List.getD_cons_succ]; omega
  · unfold PartFull.Done PartFull.ranks at q; simp only [flat_buf] at q; exact q
#print axioms partFullNEON_vg

theorem partRightNEON_vg (ranks right bm : Addr) (n thr : Nat) (w : BitVec 64) : (partRight ranks right bm n n (n / 8) thr w [(v.syms "ctab", 4096)] fun mem => n % 8 = 0 ∧ CtabOk (buf mem (v.syms "ctab"))).Done cpu (neonLay 5 true rightSym) PartRight.code .entry v := fun p f hsp => by
  have all : link.Whole (neonLay 5 true (rightSym)) PartRight.code := by whole
  obtain ⟨hw, n8, T⟩ := f
  have h0 := p.hi (ranks, n) (by simp [partRight]); have h1 := p.hi (right, n) (by simp [partRight]); have h2 := p.hi (bm, n / 8) (by simp [partRight]); have h3 := p.hi (v.syms "ctab", 4096) (by simp [partRight])
  have ap := p.apart
  simp only [partRight, List.pairwise_cons, List.mem_cons, List.not_mem_nil, or_false, forall_eq_or_imp, forall_eq, List.Pairwise.nil, and_true, false_implies, implies_true, Simd.Apart] at ap
  have s0 := p.sep (right, n) (by simp [partRight]) (ranks, n) (by simp [partRight]); have s1 := p.sep (right, n) (by simp [partRight]) (v.syms "ctab", 4096) (by simp [partRight])
  have s2 := p.sep (bm, n / 8) (by simp [partRight]) (ranks, n) (by simp [partRight]); have s3 := p.sep (bm, n / 8) (by simp [partRight]) (v.syms "ctab", 4096) (by simp [partRight])
  dsimp only [Simd.Apart] at h0 h1 h2 h3 s0 s1 s2 s3
  have en : (BitVec.ofNat 64 n).toNat = n := Nat.mod_eq_of_lt (by omega)
  refine p.runs link (slots := 0) (sp := 8) (arr := 0) (vec := 16) rfl (by simp [partRight]) (by simp [partRight]) all hsp (tab := fun _ => v.syms "ctab") (fun | 0, _, h => by cases h; rfl) (fun s h => ?_) (encLay_ok (by simp [partRight]) (by decide) (by decide) (by decide) (by decide))
  refine (PartRight.right64_ok (R := ranks.toNat) (Rt := right.toNat) (B := bm.toNat) (n := n) (thr := thr)
    ⟨⟨p.arg (k := 0) (by simp [partRight]), p.arg (k := 1) (by simp [partRight]), p.arg (k := 2) (by simp [partRight]), (p.arg (k := 3) (by simp [partRight])).trans en, (congrArg (· % 256) (p.arg (k := 4) (by simp [partRight]))).trans hw⟩,
      ⟨rfl, rfl, rfl, rfl⟩, by dsimp only; omega, n8, fun a w h1 h2 => ⟨(ranks, n), by simp [partRight], h1, h2⟩, ⟨by omega, by omega, ap, by omega⟩,
      fun a w h1 h2 => ⟨(v.syms "ctab", 4096), by simp [partRight], h1, h2⟩, ?_, by dsimp only; omega⟩ h).mono fun u q => ?_
  · simp only [flat_buf]; exact T
  · unfold PartRight.Done at q; simp only [flat_buf] at q; exact q
#print axioms partRightNEON_vg

theorem partNoneNEON_vg (ranks bm : Addr) (n thr : Nat) (w : BitVec 64) : (partNone ranks bm n (n / 8) thr w [] fun _ => n % 8 = 0).Done cpu (neonLay 4 true fun _ => none) PartNone.code .entry v := fun p f hsp => by
  have all : link.Whole (neonLay 4 true (fun _ => none)) PartNone.code := by whole
  have h0 := p.hi (ranks, n) (by simp [partNone]); have h2 := p.hi (bm, n / 8) (by simp [partNone]); have s0 := p.sep (bm, n / 8) (by simp [partNone]) (ranks, n) (by simp [partNone])
  dsimp only [Simd.Apart] at h0 h2 s0
  have en : (BitVec.ofNat 64 n).toNat = n := Nat.mod_eq_of_lt (by omega)
  refine p.runs link (slots := 0) (sp := 8) (arr := 0) (vec := 16) rfl (by simp [partNone]) (by simp [partNone]) all hsp (tab := fun _ => 0) (fun _ _ h => by cases h) (fun s h => ?_) (encLay_ok (by simp [partNone]) (by decide) (by decide) (by decide) (by decide))
  refine (PartNone.none_ok (R := ranks.toNat) (B := bm.toNat) (n := n) (thr := thr)
    ⟨⟨p.arg (k := 0) (by simp [partNone]), p.arg (k := 1) (by simp [partNone]), (p.arg (k := 2) (by simp [partNone])).trans en, (congrArg (· % 256) (p.arg (k := 3) (by simp [partNone]))).trans f.1⟩, ⟨rfl, rfl⟩, by omega, f.2,
      fun a w h1 h2 => ⟨(ranks, n), by simp [partNone], h1, h2⟩, by omega⟩ h).mono fun u q => ?_
  unfold PartNone.Done at q; simp only [flat_buf] at q; exact q
#print axioms partNoneNEON_vg

theorem vertPackNEON_vg (dst ranks : Addr) (n ln d base : Nat) (w : BitVec 64) : (vertPack dst ranks n ln d base w).Done cpu (neonLay 5 false fun _ => none) VertPack.code .entry v := fun p f hsp => by
  have all : link.Whole (neonLay 5 false (fun _ => none)) VertPack.code := by whole
  obtain ⟨hl, hd, hn, w0, w1, c⟩ := f
  have h0 := p.hi (ranks, n) (by simp [vertPack]); have h2 := p.hi (dst, n * d / 8) (by simp [vertPack]); have s0 := p.sep (dst, n * d / 8) (by simp [vertPack]) (ranks, n) (by simp [vertPack])
  dsimp only [Simd.Apart] at h0 h2 s0
  have en : (BitVec.ofNat 64 n).toNat = n := Nat.mod_eq_of_lt (by omega)
  have el : (BitVec.ofNat 64 ln).toNat = ln := Nat.mod_eq_of_lt (by omega)
  have aw := p.arg (tab := fun _ => 0) (arr := 0) (k := 4) (by simp [vertPack])
  refine p.runs link (slots := 0) (sp := 8) (arr := 0) (vec := 16) rfl (by simp [vertPack]) (by simp [vertPack]) all hsp (tab := fun _ => 0) (fun _ _ h => by cases h) (fun s h => ?_) (encLay_ok (by simp [vertPack]) (by decide) (by decide) (by decide) (by decide))
  refine (VertPack.vert_ok (D := dst.toNat) (S := ranks.toNat) (n := n) (w := ln) (d := d) (base := base)
    ⟨⟨p.arg (k := 0) (by simp [vertPack]), p.arg (k := 1) (by simp [vertPack]), (p.arg (k := 2) (by simp [vertPack])).trans en, (p.arg (k := 3) (by simp [vertPack])).trans el, (congrArg (· % 256) aw).trans w0, (congrArg (· / 256 % 256) aw).trans w1⟩,
      ⟨rfl, rfl⟩, by omega, hl, hd, hn, fun a w h1 h2 => ⟨(ranks, n), by simp [vertPack], h1, h2⟩, by omega, fun j hj => by rw [flat_buf]; exact c j hj⟩ h).mono fun u q => ?_
  simp only [flat_buf] at q; exact q
#print axioms vertPackNEON_vg

theorem natPackNEON_vg (dst ranks : Addr) (n z d base : Nat) (w : BitVec 64) : (natPack dst ranks n z d base w (v.syms "natPackTab")).Done cpu (neonLay 5 true packSym) NatPack.code .entry v := fun p f hsp => by
  have all : link.Whole (neonLay 5 true (packSym)) NatPack.code := by whole
  obtain ⟨hd, hz, ⟨w0, w1, c⟩, T⟩ := f
  have h0 := p.hi (ranks, n) (by simp [natPack]); have h2 := p.hi (dst, z) (by simp [natPack]); have h3 := p.hi (v.syms "natPackTab", 640) (by simp [natPack])
  have s0 := p.sep (dst, z) (by simp [natPack]) (ranks, n) (by simp [natPack])
  dsimp only [Simd.Apart] at h0 h2 h3 s0
  have en : (BitVec.ofNat 64 n).toNat = n := Nat.mod_eq_of_lt (by omega)
  have ez : (BitVec.ofNat 64 z).toNat = z := Nat.mod_eq_of_lt (by omega)
  have aw := p.arg (tab := fun _ => v.syms "natPackTab") (arr := 0) (k := 4) (by simp [natPack])
  refine p.runs link (slots := 0) (sp := 8) (arr := 0) (vec := 16) rfl (by simp [natPack]) (by simp [natPack]) all hsp (tab := fun _ => v.syms "natPackTab") (fun | 0, _, h => by cases h; rfl) (fun s h => ?_) (encLay_ok (by simp [natPack]) (by decide) (by decide) (by decide) (by decide))
  refine (NatPack.nat_ok (D := dst.toNat) (S := ranks.toNat) (n := n) (z := z) (d := d) (base := base)
    ⟨⟨p.arg (k := 0) (by simp [natPack]), p.arg (k := 1) (by simp [natPack]), (p.arg (k := 2) (by simp [natPack])).trans en, (p.arg (k := 3) (by simp [natPack])).trans ez, (congrArg (· % 256) aw).trans w0, (congrArg (· / 256 % 256) aw).trans w1⟩,
      ⟨rfl, rfl⟩, by omega, hd, hz, fun a w h1 h2 => ⟨(ranks, n), by simp [natPack], h1, h2⟩, by omega, fun j hj => by rw [flat_buf]; exact c j hj,
      fun a w h1 h2 => ⟨(v.syms "natPackTab", 640), by simp [natPack], h1, h2⟩, h3, fun e q i h2 h7 hq hi => by rw [Nat.add_assoc, flat_buf]; exact T e q i h2 h7 hq hi⟩ h).mono fun u q => ?_
  unfold NatPack.Left at q; simp only [flat_buf] at q; exact q
#print axioms natPackNEON_vg
end Minlz.ARM64
