import Minlz.Simd.Encode.EmitEnt
/-! Streams that are the same as far as they are filled are right for the same source. -/
namespace Minlz.Simd
open Minlz.Asm
variable {c c' : Chunk} {n k : Nat} {p : Pos} {s s' : Streams} {src : Bytes}
/-- The values stay in their ranges. -/
theorem goods_congr (e : Agree c c' (k + n) (go c k n p)) (good : ∀ i, i < n → Good c (k + i) (go c k i p)) {i : Nat} (hi : i < n) : Good c' (k + i) (go c' k i p) := by
  have q : ∀ (x y : Nat) (r : Pos), go c k (x + y) r = go c (k + x) y (go c k x r) := by
    intro x y r
    induction y with
    | zero => rfl
    | succ y ih => rw [← Nat.add_assoc, go_snoc, ih, go_snoc, Nat.add_assoc]
  have A : Agree c c' (k + (i + 1)) (go c k (i + 1) p) := by
    have := go_le c (k + (i + 1)) (n - (i + 1)) (go c k (i + 1) p)
    refine e.to ?_ (by omega)
    rw [← q, show i + 1 + (n - (i + 1)) = n by omega] at this; exact this
  have g := (go_congr (A.to (by rw [go_snoc]; exact adv_le ..) (by omega : k + i ≤ _))).1
  have o := good i hi
  rw [g]
  have T := A.tok (k + i) (by omega)
  rw [go_snoc] at A
  refine ⟨by rw [T]; exact o.tok, fun h => ?_, fun h => ?_⟩
  · rw [T] at h; rw [A.ll _ (by simp only [adv]; omega)]; exact o.ll h
  · rw [T] at h; rw [A.sym _ (by simp only [adv]; rw [ite_eq_right (by omega)]; omega)]; exact o.sym h
/-- Streams that are the same as far as they are filled. -/
structure Like (s s' : Streams) : Prop where
  num : s'.nTok = s.nTok ∧ s'.nLL = s.nLL ∧ s'.nSym = s.nSym ∧ s'.nEsc = s.nEsc ∧ s'.nRaw = s.nRaw ∧ s'.nLits = s.nLits ∧ s'.nacc = s.nacc ∧ s'.acc = s.acc ∧ s'.pos = s.pos ∧ s'.rep = s.rep
  ov : s'.overlap = s.overlap
  tok : ∀ i, i < s.nTok → s'.tok i = s.tok i
  ll : ∀ i, i < s.nLL → s'.ll i = s.ll i
  sym : ∀ i, i < s.nSym → s'.sym i = s.sym i
  esc : ∀ i, i < s.nEsc → s'.esc i = s.esc i
  raw : ∀ i, i < s.nRaw → s'.raw i = s.raw i
  lits : ∀ i, i < s.nLits → s'.lits i = s.lits i
/-- What the operations read is then the same. -/
theorem Like.ext (h : Like s s') : Ext s s' ∧ s'.at = s.at := by
  obtain ⟨⟨n1, n2, n3, n4, n5, n6, n7, n8, n9, n10⟩, ov, t, l, y, x, r, i⟩ := h
  refine ⟨⟨rfl, rfl, t, l, y, x, i, fun j _ => ?_⟩, by simp only [Streams.at, n2, n3, n4, n5, n6, n7, n9, n10]⟩
  simp only [Streams.chunk]; rw [n5, n8]; split
  · next c => rw [r _ c]
  · rfl
theorem Codes.like (H : Codes src k p s) (h : Like s s') : Codes src k p s' := by
  have ⟨e, at'⟩ := h.ext
  obtain ⟨⟨n1, n2, n3, n4, n5, n6, n7, n8, n9, n10⟩, ov, _⟩ := h
  obtain ⟨le, out, all, good, flat, bits, rep⟩ := H
  have kn : k + (s.nTok - k) = s.nTok := by omega
  have e0 : Agree (s.chunk false) (s'.chunk false) (k + (s.nTok - k)) (go (s.chunk false) k (s.nTok - k) p) := by rw [all, kn]; exact e
  have g0 := go_congr e0
  have g1 := go_congr (c := s.chunk true) (c' := s'.chunk true) (k := k) (n := s.nTok - k) (p := p) (by rw [go_flat, all, kn]; exact e.flat true)
  refine ⟨by rw [n1, n9]; exact le, by rw [n1, n9, g0.2]; exact out, by rw [n1, g0.1, all, at'], fun i hi => ?_, fun h => ?_, by rw [n7, n8]; exact bits, by rw [n10]; exact rep⟩
  · rw [n1] at hi; exact goods_congr e0 good hi
  · rw [n1, n9, g1.2]; exact flat (ov ▸ h)
theorem Ent.Codes.like {b : Ent.Book} (H : Ent.Codes b src k p s) (h : Like s s') : Ent.Codes b src k p s' := by
  have ⟨e, at'⟩ := h.ext
  obtain ⟨⟨n1, n2, n3, n4, n5, n6, n7, n8, n9, n10⟩, ov, _⟩ := h
  obtain ⟨le, out, all, good, flat, bits, rep⟩ := H
  have kn : k + (s.nTok - k) = s.nTok := by omega
  have e0 : Agree (s.chunk false) (s'.chunk false) (k + (s.nTok - k)) (Ent.go b (s.chunk false) k (s.nTok - k) p) := by rw [all, kn]; exact e
  have g0 := Ent.go_congr e0
  have g1 := Ent.go_congr (b := b) (c := s.chunk true) (c' := s'.chunk true) (k := k) (n := s.nTok - k) (p := p) (by rw [Ent.go_flat, all, kn]; exact e.flat true)
  refine ⟨by rw [n1, n9]; exact le, by rw [n1, n9, g0.2]; exact out, by rw [n1, g0.1, all, at'], fun i hi => ?_, fun h => ?_, by rw [n7, n8]; exact bits, by rw [n10]; exact rep⟩
  · rw [n1] at hi; exact Ent.goods_congr e0 good hi
  · rw [n1, n9, g1.2]; exact flat (ov ▸ h)
end Minlz.Simd
