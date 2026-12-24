import Minlz.Huffman.Jobs
import Minlz.Huffman.AMD64.Gather
import Minlz.Huffman.AMD64.PartFull
import Minlz.Huffman.AMD64.PartRight
import Minlz.Huffman.AMD64.PartNone
import Minlz.Huffman.AMD64.Pack
import Minlz.Huffman.AVX512.Gather
import Minlz.Huffman.AVX512.PartFull
import Minlz.Huffman.AVX512.PartRight
import Minlz.Huffman.AVX512.PartNone
import Minlz.Huffman.AVX512.Pack
import Minlz.Huffman.AVX512.HistWhole
import Minlz.AMD64.Cpu
/-! The functions for AVX2 and AVX-512 that encode Huffman blocks, proved on Verified Garbage's x86-64 machine. -/
namespace Minlz.AMD64
open Minlz.Asm Minlz.Huffman Minlz.Huffman.AMD64
open VG (Mem Addr)
variable (v : cpu.State)

/-- Its frame of 512 bytes is an array. Go saves BP above it, so that the arguments begin at 528(SP). -/
@[reducible] def gatherLay : Lay := encLay 64 528 64 32 4 true fun _ => none
theorem gatherAVX2_vg (ranks src s2r : Addr) (n : Nat) : (gather 1 ranks src s2r n).Done cpu gatherLay Gather.code .entry v := fun p f hsp => by
  have all : link.Whole gatherLay Gather.code := by whole
  have h0 := p.hi (ranks, n) (by simp [gather]); have h1 := p.hi (src, n) (by simp [gather]); have h2 := p.hi (s2r, 256) (by simp [gather])
  have a1 := p.sep (ranks, n) (by simp [gather]) (src, n) (by simp [gather]); have a2 := p.sep (ranks, n) (by simp [gather]) (s2r, 256) (by simp [gather])
  dsimp only [Simd.Apart] at h0 h1 h2 a1 a2
  have en : (BitVec.ofNat 64 n).toNat = n := Nat.mod_eq_of_lt (by omega)
  refine p.runs link (slots := 64) (sp := 528) (arr := 64) (vec := 32) rfl (by simp [gather]) all hsp (tab := fun _ => 0) (fun _ _ h => by cases h) (fun s h => ?_) (encLay_ok (by simp [gather]) (by decide) (by decide) (by decide) (by decide))
  refine (Gather.gather_ok (D := ranks.toNat) (S := src.toNat) (T := s2r.toNat) (n := n)
    ⟨⟨p.arg (k := 0) (by simp [gather]), p.arg (k := 1) (by simp [gather]), (p.arg (k := 2) (by simp [gather])).trans en, p.arg (k := 3) (by simp [gather])⟩, ⟨rfl, rfl⟩, by omega,
      fun a w h1 h2 => ⟨(src, n), by simp [gather], h1, h2⟩, fun a w h1 h2 => ⟨(s2r, 256), by simp [gather], h1, h2⟩, by omega, f.2⟩ rfl h).mono fun u q => ?_
  dsimp only [Gather.Left] at q; simp only [flat_buf] at q; exact q
#print axioms gatherAVX2_vg
/-- The splits have no frame. check/check.py checks that Go's table holds what `TabOk` says. -/
def encSym : Nat → Option String | 0 => some "avx2EncTab" | _ => none
@[reducible] def partLay (n : Nat) : Lay := encLay 0 8 0 32 n true encSym
theorem partFullAVX2_vg (ranks right bm : Addr) (n thr : Nat) (w : BitVec 64) : (partFull ranks right bm n (n + 15) ((n + 7) / 8 + 1) thr w [(v.syms "avx2EncTab", 54688)] fun mem => 0 < n ∧ Partition.TabOk (buf mem (v.syms "avx2EncTab"))).Done cpu (partLay 5) PartFull.code .entry v := fun p f hsp => by
  have all : link.Whole (partLay 5) PartFull.code := by whole
  obtain ⟨hw, n0, tab⟩ := f
  obtain ⟨T, hT⟩ : ∃ T, T = v.syms "avx2EncTab" := ⟨_, rfl⟩
  rw [← hT] at p tab
  have h0 := p.hi (ranks, n) (by simp [partFull])
  have h1 := p.hi (right, n + 15) (by simp [partFull])
  have h2 := p.hi (bm, (n + 7) / 8 + 1) (by simp [partFull])
  have h3 := p.hi (T, 54688) (by simp [partFull])
  have s0 := p.sep (ranks, n) (by simp [partFull]) (T, 54688) (by simp [partFull])
  have s1 := p.sep (right, n + 15) (by simp [partFull]) (T, 54688) (by simp [partFull])
  have s2 := p.sep (bm, (n + 7) / 8 + 1) (by simp [partFull]) (T, 54688) (by simp [partFull])
  have ap := p.apart
  simp only [partFull, List.pairwise_cons, List.mem_cons, List.not_mem_nil, or_false, forall_eq_or_imp, forall_eq, List.Pairwise.nil, and_true, false_implies, implies_true, Simd.Apart] at ap
  dsimp only [Simd.Apart] at h0 h1 h2 h3 s0 s1 s2
  have en : (BitVec.ofNat 64 n).toNat = n := Nat.mod_eq_of_lt (by omega)
  refine p.runs link (slots := 0) (sp := 8) (arr := 0) (vec := 32) rfl (by simp [partFull]) all hsp (tab := fun _ => T) (fun | 0, _, h => by cases h; exact hT.symm) (fun s h => ?_) (encLay_ok (by simp [partFull]) (by decide) (by decide) (by decide) (by decide))
  refine (PartFull.part_ok (R := ranks.toNat) (B := bm.toNat) (T := T.toNat) (n := n) (nb := (n + 7) / 8 + 1) (thr := thr)
    ⟨fun a w h1 h2 => by exact .inl (.inl ⟨h1, h2⟩), fun a w h1 h2 h3 => by exact .inr (.inr ⟨h1, h2, Nat.lt_of_lt_of_le (Nat.lt_add_of_pos_right h3) h2⟩), by omega, by omega, n0, by omega, fun a w h1 h2 => by exact ⟨(T, 54688), (by simp [partFull]), h1, h2⟩, by simp only [flat_buf]; exact tab, by simp only [partFull, List.getD_cons_zero, List.getD_cons_succ]; omega⟩
    (Rt := right.toNat) (nr := n + 15) ⟨⟨by omega, by omega, by omega, by omega⟩, fun a w h1 h2 h3 => by exact .inr (.inl ⟨h1, h2, Nat.lt_of_lt_of_le (Nat.lt_add_of_pos_right h3) h2⟩), by omega, by omega⟩ (fun a w h1 h2 => by exact .inl ⟨h1, h2⟩) ⟨p.arg (k := 0) (by simp [partFull]), p.arg (k := 1) (by simp [partFull]), p.arg (k := 2) (by simp [partFull]), (p.arg (k := 3) (by simp [partFull])).trans en, (congrArg (· % 256) (p.arg (k := 4) (by simp [partFull]))).trans hw⟩ rfl h).mono fun u q => ?_
  unfold PartFull.Done at q; simp only [flat_buf] at q; exact q
#print axioms partFullAVX2_vg
theorem partRightAVX2_vg (ranks right bm : Addr) (n thr : Nat) (w : BitVec 64) : (partRight ranks right bm n (n + 15) ((n + 7) / 8 + 1) thr w [(v.syms "avx2EncTab", 54688)] fun mem => 0 < n ∧ Partition.TabOk (buf mem (v.syms "avx2EncTab"))).Done cpu (partLay 5) PartRight.code .entry v := fun p f hsp => by
  have all : link.Whole (partLay 5) PartRight.code := by whole
  obtain ⟨hw, n0, tab⟩ := f
  obtain ⟨T, hT⟩ : ∃ T, T = v.syms "avx2EncTab" := ⟨_, rfl⟩
  rw [← hT] at p tab
  have h0 := p.hi (right, n + 15) (by simp [partRight])
  have h1 := p.hi (bm, (n + 7) / 8 + 1) (by simp [partRight])
  have h2 := p.hi (ranks, n) (by simp [partRight])
  have h3 := p.hi (T, 54688) (by simp [partRight])
  have s0 := p.sep (right, n + 15) (by simp [partRight]) (ranks, n) (by simp [partRight])
  have s1 := p.sep (right, n + 15) (by simp [partRight]) (T, 54688) (by simp [partRight])
  have s2 := p.sep (bm, (n + 7) / 8 + 1) (by simp [partRight]) (ranks, n) (by simp [partRight])
  have s3 := p.sep (bm, (n + 7) / 8 + 1) (by simp [partRight]) (T, 54688) (by simp [partRight])
  have ap := p.apart
  simp only [partRight, List.pairwise_cons, List.mem_cons, List.not_mem_nil, or_false, forall_eq, List.Pairwise.nil, and_true, false_implies, implies_true, Simd.Apart] at ap
  dsimp only [Simd.Apart] at h0 h1 h2 h3 s0 s1 s2 s3
  have en : (BitVec.ofNat 64 n).toNat = n := Nat.mod_eq_of_lt (by omega)
  refine p.runs link (slots := 0) (sp := 8) (arr := 0) (vec := 32) rfl (by simp [partRight]) all hsp (tab := fun _ => T) (fun | 0, _, h => by cases h; exact hT.symm) (fun s h => ?_) (encLay_ok (by simp [partRight]) (by decide) (by decide) (by decide) (by decide))
  refine (PartRight.part_ok (R := ranks.toNat) (B := bm.toNat) (T := T.toNat) (n := n) (nb := (n + 7) / 8 + 1) (thr := thr)
    ⟨fun a w h1 h2 => by exact .inr (.inr ⟨(ranks, n), (by simp [partRight]), h1, h2⟩), fun a w h1 h2 h3 => by exact .inr (.inl ⟨h1, h2, Nat.lt_of_lt_of_le (Nat.lt_add_of_pos_right h3) h2⟩), by omega, by omega, n0, by omega, fun a w h1 h2 => by exact ⟨(T, 54688), (by simp [partRight]), h1, h2⟩, by simp only [flat_buf]; exact tab, by simp only [partRight, List.getD_cons_zero, List.getD_cons_succ, List.getD_nil, show (0 : Addr).toNat = 0 from rfl]; omega⟩
    (Rt := right.toNat) (nr := n + 15) ⟨⟨by omega, by omega, by omega, by omega⟩, fun a w h1 h2 h3 => by exact .inl ⟨h1, h2⟩, by omega, by omega⟩ ⟨p.arg (k := 0) (by simp [partRight]), p.arg (k := 1) (by simp [partRight]), p.arg (k := 2) (by simp [partRight]), (p.arg (k := 3) (by simp [partRight])).trans en, (congrArg (· % 256) (p.arg (k := 4) (by simp [partRight]))).trans hw⟩ rfl h).mono fun u q => ?_
  unfold PartRight.Done at q; simp only [flat_buf] at q; exact q
#print axioms partRightAVX2_vg
theorem partNoneAVX2_vg (ranks bm : Addr) (n thr : Nat) (w : BitVec 64) : (partNone ranks bm n ((n + 7) / 8 + 1) thr w [(v.syms "avx2EncTab", 54688)] fun mem => 0 < n ∧ Partition.TabOk (buf mem (v.syms "avx2EncTab"))).Done cpu (partLay 4) PartNone.code .entry v := fun p f hsp => by
  have all : link.Whole (partLay 4) PartNone.code := by whole
  obtain ⟨hw, n0, tab⟩ := f
  obtain ⟨T, hT⟩ : ∃ T, T = v.syms "avx2EncTab" := ⟨_, rfl⟩
  rw [← hT] at p tab
  have h0 := p.hi (bm, (n + 7) / 8 + 1) (by simp [partNone])
  have h1 := p.hi (ranks, n) (by simp [partNone])
  have h2 := p.hi (T, 54688) (by simp [partNone])
  have s0 := p.sep (bm, (n + 7) / 8 + 1) (by simp [partNone]) (ranks, n) (by simp [partNone])
  have s1 := p.sep (bm, (n + 7) / 8 + 1) (by simp [partNone]) (T, 54688) (by simp [partNone])
  dsimp only [Simd.Apart] at h0 h1 h2 s0 s1
  have en : (BitVec.ofNat 64 n).toNat = n := Nat.mod_eq_of_lt (by omega)
  refine p.runs link (slots := 0) (sp := 8) (arr := 0) (vec := 32) rfl (by simp [partNone]) all hsp (tab := fun _ => T) (fun | 0, _, h => by cases h; exact hT.symm) (fun s h => ?_) (encLay_ok (by simp [partNone]) (by decide) (by decide) (by decide) (by decide))
  refine (PartNone.none_ok (R := ranks.toNat) (B := bm.toNat) (T := T.toNat) (n := n) (nb := (n + 7) / 8 + 1) (thr := thr)
    ⟨fun a w h1 h2 => by exact .inr (.inr ⟨(ranks, n), (by simp [partNone]), h1, h2⟩), fun a w h1 h2 h3 => by exact .inl ⟨h1, h2⟩, by omega, by omega, n0, by omega, fun a w h1 h2 => by exact ⟨(T, 54688), (by simp [partNone]), h1, h2⟩, by simp only [flat_buf]; exact tab, by simp only [partNone, List.getD_cons_zero, List.getD_cons_succ, List.getD_nil, show (0 : Addr).toNat = 0 from rfl]; omega⟩
    (by omega) ⟨p.arg (k := 0) (by simp [partNone]), p.arg (k := 1) (by simp [partNone]), (p.arg (k := 2) (by simp [partNone])).trans en, (congrArg (· % 256) (p.arg (k := 3) (by simp [partNone]))).trans hw⟩ rfl h).mono fun u q => ?_
  unfold PartNone.Done at q; simp only [flat_buf] at q; exact q
#print axioms partNoneAVX2_vg
/-- `dst` must not be one of the first 12 addresses of memory, as the code subtracts up to 12 from it. -/
theorem packAVX2_vg (dst ranks : Addr) (n a b d base : Nat) (w : BitVec 64) :
    (pack dst ranks n a b d base w [(v.syms "avx2EncTab", 54688)] fun mem => 12 ≤ dst.toNat ∧ Pack.PackOk (buf mem (v.syms "avx2EncTab"))).Done cpu (encLay 0 8 0 32 6 false encSym) Pack.code .entry v := fun p f hsp => by
  have all : link.Whole (encLay 0 8 0 32 6 false encSym) Pack.code := by whole
  obtain ⟨hd, parts, ⟨c1, c2, c3⟩, lo, tab⟩ := f
  obtain ⟨T, hT⟩ : ∃ T, T = v.syms "avx2EncTab" := ⟨_, rfl⟩
  rw [← hT] at p tab
  have h0 := p.hi (dst, (n * d + 7) / 8) (by simp [pack])
  have h1 := p.hi (ranks, n) (by simp [pack])
  have h2 := p.hi (T, 54688) (by simp [pack])
  have s0 := p.sep (dst, (n * d + 7) / 8) (by simp [pack]) (ranks, n) (by simp [pack])
  have s1 := p.sep (dst, (n * d + 7) / 8) (by simp [pack]) (T, 54688) (by simp [pack])
  dsimp only [Simd.Apart] at h0 h1 h2 s0 s1
  have en : ∀ k, k ≤ n → (BitVec.ofNat 64 k).toNat = k := fun k hk => Nat.mod_eq_of_lt (by omega)
  have ha := fun k (hk : k < 6) => p.arg (tab := fun _ => T) (arr := 0) (k := k) hk
  refine p.runs link (slots := 0) (sp := 8) (arr := 0) (vec := 32) rfl (by simp [pack]) all hsp (tab := fun _ => T) (fun | 0, _, h => by cases h; exact hT.symm) (fun s h => ?_) (encLay_ok (by simp [pack]) (by decide) (by decide) (by decide) (by decide))
  refine (Pack.pack_ok (D := dst.toNat) (S := ranks.toNat) (T := T.toNat) (n := n) (a := a) (b := b) (d := d) (base := base)
    ⟨⟨ha 0 (by decide), ha 1 (by decide), (ha 2 (by decide)).trans (en n (Nat.le_refl _)), (ha 3 (by decide)).trans (en a (by omega)), (ha 4 (by decide)).trans (en b (by omega)),
      (congrArg (· % 256) (ha 5 (by decide))).trans c1, (congrArg (· / 256 % 256) (ha 5 (by decide))).trans c2, rfl⟩,
      ⟨⟨hd, fun a w h1 h2 => .inr (.inr ⟨(ranks, n), by simp [pack], h1, h2⟩), ⟨Nat.le_refl _, Nat.le_refl _⟩, by omega, by omega, by omega, fun j hj => by rw [flat_buf]; exact c3 j hj⟩,
        by omega, lo, by omega, fun i w h => ⟨(T, 54688), by simp [pack], by dsimp only; omega, by dsimp only; omega⟩, by simp only [flat_buf]; exact tab⟩, parts⟩ h).mono fun u q => ?_
  dsimp only [Packs.Left] at q; simp only [flat_buf] at q; exact q
#print axioms packAVX2_vg

/-! ### AVX-512 -/
/-- None of them has a frame. -/
@[reducible] def encLay512 (n : Nat) (out : Bool) (sym : Nat → Option String) : Lay := encLay 0 8 0 0 n out sym
theorem gatherAVX512_vg (ranks src s2r : Addr) (n : Nat) : (gather 1 ranks src s2r n).Done cpu (encLay512 4 true fun _ => none) AVX512.Gather.code .entry v := fun p f hsp => by
  have all : link.Whole (encLay512 4 true fun _ => none) AVX512.Gather.code := by whole
  have h0 := p.hi (ranks, n) (by simp [gather]); have h1 := p.hi (src, n) (by simp [gather]); have h2 := p.hi (s2r, 256) (by simp [gather])
  have a1 := p.sep (ranks, n) (by simp [gather]) (src, n) (by simp [gather]); have a2 := p.sep (ranks, n) (by simp [gather]) (s2r, 256) (by simp [gather])
  dsimp only [Simd.Apart] at h0 h1 h2 a1 a2
  have en : (BitVec.ofNat 64 n).toNat = n := Nat.mod_eq_of_lt (by omega)
  refine p.runs link (slots := 0) (sp := 8) (arr := 0) (vec := 0) rfl (by simp [gather]) all hsp (tab := fun _ => 0) (fun _ _ h => by cases h) (fun s h => ?_) (encLay_ok (by simp [gather]) (by decide) (by decide) (by decide) (by decide))
  refine (AVX512.Gather.gather_ok (D := ranks.toNat) (S := src.toNat) (T := s2r.toNat) (n := n)
    ⟨⟨p.arg (k := 0) (by simp [gather]), p.arg (k := 1) (by simp [gather]), (p.arg (k := 2) (by simp [gather])).trans en, p.arg (k := 3) (by simp [gather])⟩, ⟨rfl, rfl⟩, by omega,
      fun a w h1 h2 => ⟨(src, n), by simp [gather], h1, h2⟩, fun a w h1 h2 => ⟨(s2r, 256), by simp [gather], h1, h2⟩, by omega, f.2⟩ h).mono fun u q => ?_
  dsimp only [Gather.Left] at q; simp only [flat_buf] at q; exact q
#print axioms gatherAVX512_vg
/-- The splits may write 63 bytes more than `n` at `right`, and 7 more than the bitmap has. -/
theorem partFullAVX512_vg (ranks right bm : Addr) (n thr : Nat) (w : BitVec 64) : (partFull ranks right bm n (n + 63) ((n + 7) / 8 + 7) thr w [] fun _ => True).Done cpu (encLay512 5 true fun _ => none) AVX512.PartFull.code .entry v := fun p f hsp => by
  have all : link.Whole (encLay512 5 true fun _ => none) AVX512.PartFull.code := by whole
  have h0 := p.hi (ranks, n) (by simp [partFull])
  have h1 := p.hi (right, n + 63) (by simp [partFull])
  have h2 := p.hi (bm, (n + 7) / 8 + 7) (by simp [partFull])
  have ap := p.apart
  simp only [partFull, List.pairwise_cons, List.mem_cons, List.not_mem_nil, or_false, forall_eq_or_imp, forall_eq, List.Pairwise.nil, and_true, false_implies, implies_true, Simd.Apart] at ap
  dsimp only at h0 h1 h2
  have en : (BitVec.ofNat 64 n).toNat = n := Nat.mod_eq_of_lt (by omega)
  refine p.runs link (slots := 0) (sp := 8) (arr := 0) (vec := 0) rfl (by simp [partFull]) all hsp (tab := fun _ => 0) (fun _ _ h => by cases h) (fun s h => ?_) (encLay_ok (by simp [partFull]) (by decide) (by decide) (by decide) (by decide))
  refine (AVX512.PartFull.full_ok (R := ranks.toNat) (B := bm.toNat) (A := right.toNat) (n := n) (nr := n + 63) (nb := (n + 7) / 8 + 7) (thr := thr)
    ⟨fun a w h1 h2 => .inl (.inl ⟨h1, h2⟩), fun a w h1 h2 h3 => .inr (.inr ⟨h1, h2, Nat.lt_of_lt_of_le (Nat.lt_add_of_pos_right h3) h2⟩), by omega, by have := f.1; omega⟩
    (.inl ⟨Nat.le_refl _, Nat.le_refl _⟩) (.inr ⟨Nat.le_refl _, Nat.le_refl _⟩) (by omega)
    ⟨by omega, fun A e => by cases e; omega, Nat.le_refl _, Nat.le_refl _⟩
    ⟨p.arg (k := 0) (by simp [partFull]), p.arg (k := 1) (by simp [partFull]), p.arg (k := 2) (by simp [partFull]), (p.arg (k := 3) (by simp [partFull])).trans en, (congrArg (· % 256) (p.arg (k := 4) (by simp [partFull]))).trans f.1⟩ h).mono fun u q => ?_
  unfold AVX512.Done at q; simp only [flat_buf] at q; exact q
#print axioms partFullAVX512_vg
theorem partRightAVX512_vg (ranks right bm : Addr) (n thr : Nat) (w : BitVec 64) : (partRight ranks right bm n (n + 63) ((n + 7) / 8 + 7) thr w [] fun _ => True).Done cpu (encLay512 5 true fun _ => none) AVX512.PartRight.code .entry v := fun p f hsp => by
  have all : link.Whole (encLay512 5 true fun _ => none) AVX512.PartRight.code := by whole
  have h0 := p.hi (right, n + 63) (by simp [partRight])
  have h1 := p.hi (bm, (n + 7) / 8 + 7) (by simp [partRight])
  have h2 := p.hi (ranks, n) (by simp [partRight])
  have s0 := p.sep (right, n + 63) (by simp [partRight]) (ranks, n) (by simp [partRight])
  have s1 := p.sep (bm, (n + 7) / 8 + 7) (by simp [partRight]) (ranks, n) (by simp [partRight])
  have ap := p.apart
  simp only [partRight, List.pairwise_cons, List.mem_cons, List.not_mem_nil, or_false, forall_eq, List.Pairwise.nil, and_true, false_implies, implies_true, Simd.Apart] at ap
  dsimp only [Simd.Apart] at h0 h1 h2 s0 s1
  have en : (BitVec.ofNat 64 n).toNat = n := Nat.mod_eq_of_lt (by omega)
  refine p.runs link (slots := 0) (sp := 8) (arr := 0) (vec := 0) rfl (by simp [partRight]) all hsp (tab := fun _ => 0) (fun _ _ h => by cases h) (fun s h => ?_) (encLay_ok (by simp [partRight]) (by decide) (by decide) (by decide) (by decide))
  refine (AVX512.PartRight.right_ok (R := ranks.toNat) (B := bm.toNat) (A := right.toNat) (n := n) (nr := n + 63) (nb := (n + 7) / 8 + 7) (thr := thr)
    ⟨fun a w h1 h2 => by exact .inr (.inr ⟨(ranks, n), by simp [partRight], h1, h2⟩), fun a w h1 h2 h3 => .inr (.inl ⟨h1, h2, Nat.lt_of_lt_of_le (Nat.lt_add_of_pos_right h3) h2⟩), by omega, by have := f.1; omega⟩
    (.inl ⟨Nat.le_refl _, Nat.le_refl _⟩) (by omega) ⟨by omega, fun A e => by cases e; omega, Nat.le_refl _, Nat.le_refl _⟩
    ⟨p.arg (k := 0) (by simp [partRight]), p.arg (k := 1) (by simp [partRight]), p.arg (k := 2) (by simp [partRight]), (p.arg (k := 3) (by simp [partRight])).trans en, (congrArg (· % 256) (p.arg (k := 4) (by simp [partRight]))).trans f.1⟩ h).mono fun u q => ?_
  unfold AVX512.Done at q; simp only [flat_buf] at q; exact q
#print axioms partRightAVX512_vg
theorem partNoneAVX512_vg (ranks bm : Addr) (n thr : Nat) (w : BitVec 64) : (partNone ranks bm n ((n + 7) / 8 + 7) thr w [] fun _ => True).Done cpu (encLay512 4 true fun _ => none) AVX512.PartNone.code .entry v := fun p f hsp => by
  have all : link.Whole (encLay512 4 true fun _ => none) AVX512.PartNone.code := by whole
  have h0 := p.hi (bm, (n + 7) / 8 + 7) (by simp [partNone])
  have h1 := p.hi (ranks, n) (by simp [partNone])
  have s0 := p.sep (bm, (n + 7) / 8 + 7) (by simp [partNone]) (ranks, n) (by simp [partNone])
  dsimp only [Simd.Apart] at h0 h1 s0
  have en : (BitVec.ofNat 64 n).toNat = n := Nat.mod_eq_of_lt (by omega)
  refine p.runs link (slots := 0) (sp := 8) (arr := 0) (vec := 0) rfl (by simp [partNone]) all hsp (tab := fun _ => 0) (fun _ _ h => by cases h) (fun s h => ?_) (encLay_ok (by simp [partNone]) (by decide) (by decide) (by decide) (by decide))
  refine (AVX512.PartNone.none_ok (R := ranks.toNat) (B := bm.toNat) (n := n) (nb := (n + 7) / 8 + 7) (thr := thr)
    ⟨fun a w h1 h2 => by exact .inr (.inr ⟨(ranks, n), by simp [partNone], h1, h2⟩), fun a w h1 h2 h3 => .inl ⟨h1, h2⟩, by omega, by have := f.1; omega⟩
    ⟨by omega, fun A e => by (cases e), Nat.le_refl _, Nat.le_refl _⟩
    ⟨p.arg (k := 0) (by simp [partNone]), p.arg (k := 1) (by simp [partNone]), (p.arg (k := 2) (by simp [partNone])).trans en, (congrArg (· % 256) (p.arg (k := 3) (by simp [partNone]))).trans f.1⟩ h).mono fun u q => ?_
  unfold AVX512.Done at q; simp only [flat_buf] at q; exact q
#print axioms partNoneAVX512_vg

/-- The names of the tables for packing. `tabAt` says what they hold, and check/check.py checks this of the tables that the assembly has. -/
def packSym512 : Nat → Option String | 0 => some "packMasks" | 1 => some "packShufD2" | 2 => some "packShufD4" | 3 => some "packCompact" | 4 => some "packD3" | _ => none
def packTab512 (v : cpu.State) (k : Nat) : Addr := v.syms ((packSym512 k).getD "")
@[reducible] def packTabs512 (v : cpu.State) : List (Addr × Nat) := (List.range 5).map fun k => (packTab512 v k, AVX512.Pack.tabLen k)
def PackTabOk512 (t : Nat → Nat → Byte) : Prop := ∀ k, k < 5 → ∀ i, i < AVX512.Pack.tabLen k → t k i = AVX512.Pack.tabAt k i
instance (t : Nat → Nat → Byte) : Decidable (PackTabOk512 t) := by unfold PackTabOk512; infer_instance
theorem packAVX512_vg (dst ranks : Addr) (n a b d base : Nat) (w : BitVec 64) :
    (pack dst ranks n a b d base w (packTabs512 v) fun mem => PackTabOk512 fun k => buf mem (packTab512 v k)).Done cpu (encLay512 6 false packSym512) AVX512.Pack.code .entry v := fun p f hsp => by
  have all : link.Whole (encLay512 6 false packSym512) AVX512.Pack.code := by whole
  obtain ⟨hd, parts, ⟨c1, c2, c3⟩, tab⟩ := f
  have h0 := p.hi (dst, (n * d + 7) / 8) (by simp [pack])
  have h1 := p.hi (ranks, n) (by simp [pack])
  have s0 := p.sep (dst, (n * d + 7) / 8) (by simp [pack]) (ranks, n) (by simp [pack])
  have mt : ∀ k, k < 5 → (packTab512 v k, AVX512.Pack.tabLen k) ∈ packTabs512 v := fun k hk => List.mem_map.2 ⟨k, List.mem_range.2 hk, rfl⟩
  have s1 := fun k hk => p.sep (dst, (n * d + 7) / 8) (by simp [pack]) _ (List.mem_cons_of_mem _ (mt k hk))
  dsimp only [Simd.Apart] at h0 h1 s0 s1
  have en : ∀ k, k ≤ n → (BitVec.ofNat 64 k).toNat = k := fun k hk => Nat.mod_eq_of_lt (by omega)
  have ha := fun k (hk : k < 6) => p.arg (tab := packTab512 v) (arr := 0) (k := k) hk
  refine p.runs link (slots := 0) (sp := 8) (arr := 0) (vec := 0) rfl (by simp [pack]) all hsp (tab := packTab512 v) (fun k n h => by show v.syms n = v.syms ((packSym512 k).getD ""); rw [h]; rfl) (fun s h => ?_) (encLay_ok (by simp [pack]) (by decide) (by decide) (by decide) (by decide))
  refine (AVX512.Pack.pack_ok (D := dst.toNat) (S := ranks.toNat) (n := n) (a := a) (b := b) (d := d) (base := base)
    ⟨⟨ha 0 (by decide), ha 1 (by decide), (ha 2 (by decide)).trans (en n (Nat.le_refl _)), (ha 3 (by decide)).trans (en a (by omega)), (ha 4 (by decide)).trans (en b (by omega)),
      (congrArg (· % 256) (ha 5 (by decide))).trans c1, (congrArg (· / 256 % 256) (ha 5 (by decide))).trans c2⟩,
      ⟨hd, fun a w h1 h2 => .inr (.inr ⟨(ranks, n), by simp [pack], h1, h2⟩), ⟨Nat.le_refl _, Nat.le_refl _⟩, by omega, by omega, by omega, fun j hj => by rw [flat_buf]; exact c3 j hj⟩,
      ⟨fun t ht i w h => ⟨_, List.mem_cons_of_mem _ (mt t ht), by dsimp only; omega, by dsimp only; omega⟩, fun t ht i hi => flat_buf.trans (tab t ht i hi), fun t ht => by have := s1 t ht; dsimp only; omega⟩, parts⟩ h).mono fun u q => ?_
  dsimp only [Packs.Left] at q; simp only [flat_buf] at q; exact q
#print axioms packAVX512_vg

/-! ### Counting bytes -/
def histSym : Nat → Option String | 0 => some "histTranspose" | _ => none
/-- What the table of `histAsm` holds: which byte goes where when 8 quadwords are turned into 64 bytes. -/
def HistTabOk (t : Nat → Byte) : Prop := ∀ i, i < 64 → t i = AVX512.turn i
instance (t : Nat → Byte) : Decidable (HistTabOk t) := by unfold HistTabOk; infer_instance
/-- Its frame of 584 bytes is at the stack pointer. Go saves BP above it, so that the arguments begin at 600(SP). -/
@[reducible] def histLay : Lay := encLay 0 600 0 0 4 false histSym
theorem histAVX512_vg (h src scratch : Addr) (n : Nat) :
    (hist h src scratch (v.gpr .rsp) n [(v.syms "histTranspose", 64)] fun mem => HistTabOk (buf mem (v.syms "histTranspose"))).Done cpu histLay AVX512.Hist.code .entry v := fun p f hsp => by
  have all : link.Whole histLay AVX512.Hist.code := by whole
  obtain ⟨n0, tab⟩ := f
  obtain ⟨U, hU⟩ : ∃ U, U = v.syms "histTranspose" := ⟨_, rfl⟩
  obtain ⟨F, hF⟩ : ∃ F, F = v.gpr .rsp := ⟨_, rfl⟩
  rw [← hU, ← hF] at p; rw [← hU] at tab
  have h0 := p.hi (h, 1024) (by simp [hist]); have h1 := p.hi (scratch, 65600) (by simp [hist]); have h2 := p.hi (F, 584) (by simp [hist]); have h3 := p.hi (src, n) (by simp [hist]); have h4 := p.hi (U, 64) (by simp [hist])
  have s0 := p.sep (h, 1024) (by simp [hist]) (src, n) (by simp [hist]); have s1 := p.sep (scratch, 65600) (by simp [hist]) (src, n) (by simp [hist]); have s2 := p.sep (F, 584) (by simp [hist]) (src, n) (by simp [hist])
  have s3 := p.sep (F, 584) (by simp [hist]) (U, 64) (by simp [hist])
  have ap := p.apart
  simp only [hist, List.pairwise_cons, List.mem_cons, List.not_mem_nil, or_false, forall_eq_or_imp, forall_eq, List.Pairwise.nil, and_true, false_implies, implies_true, Simd.Apart] at ap
  dsimp only [Simd.Apart] at h0 h1 h2 h3 h4 s0 s1 s2 s3
  have en : (BitVec.ofNat 64 n).toNat = n := Nat.mod_eq_of_lt (by omega)
  have ha := fun k (hk : k < 4) => p.arg (tab := fun _ => U) (arr := 0) (k := k) hk
  rw [← hU, ← hF]
  refine p.runsSp link (slots := 0) (sp := 600) (arr := 0) (vec := 0) rfl (by simp [hist]) all hsp (tab := fun _ => U) (fun | 0, _, h => by cases h; exact hU.symm) (fun s hm t2 => ?_) (encLay_ok (by simp [hist]) (by decide) (by decide) (by decide) (by decide))
  refine AVX512.Hist.hist_ok (T := 64 * ((scratch.toNat + 63) / 64)) (P := F.toNat) (D := h.toNat) (A := src.toNat) (n := n) (X := scratch.toNat) (m0 := flat v.mem)
    ⟨ha 0 (by decide), ha 1 (by decide), (ha 2 (by decide)).trans en, ha 3 (by decide), rfl, n0,
      ⟨fun a w h1 h2 h3 => .inr (.inl (by simp only [hist, List.getD_cons_zero, List.getD_cons_succ]; omega)), fun a w h1 h2 h3 => .inr (.inr ⟨h1, h2, Nat.lt_of_lt_of_le (Nat.lt_add_of_pos_right h3) h2⟩), by omega, by omega⟩,
      ⟨fun a w h1 h2 h3 => .inl ⟨h1, h2⟩, by omega, by omega, h0⟩, fun a w h1 h2 h3 => .inr (.inr ⟨(src, n), by simp [hist], h1, h2⟩), by omega, by omega, by omega, h3,
      .inr (.inr ⟨(U, 64), by simp [hist], Nat.le_refl _, Nat.le_refl _⟩), fun i hi => flat_buf.trans (tab i hi), s3.symm⟩ hm ((t2 rfl).trans (by rw [hF]; rfl)) fun u q => ?_
  intro c hc
  have e := q c hc
  simp only [flat_buf] at e
  refine (le_congr fun j _ => ?_).trans (e.trans (congrArg (fun z => (z + _) % W32) (le_congr fun j _ => ?_)))
  · rw [Nat.add_assoc]
  · rw [Nat.add_assoc]; exact flat_buf
#print axioms histAVX512_vg
end Minlz.AMD64
