import Minlz.Go.Simd.OffBase
/-! # `simdOffBits`

The table that it reads is filled when a program starts. The model of the Go code for arm64 has another table that is filled then, so what is proved of the first one has two forms. -/
open Go2Lean Std.WP
namespace minlz
theorem zeros_size' : (Slice.ofList (List.replicate 256 (0 : UInt64))).data.size = 256 := by
  show (List.replicate 256 (0 : UInt64)).toArray.size = 256; rw [List.size_toArray, List.length_replicate]
set_option maxRecDepth 20000 in
set_option maxHeartbeats 2000000 in
theorem simdOffTab_bits : Bits simdOffTab := by
  first
  | (have h1 : ∀ t : Slice UInt32, ⦃ t.data.size = 256 ⦄ init_1 t ⦃ fun r => Bits r ⦄ := by
       intro t
       vcgen [init_1]
       off_table
     have ⟨r, h, b⟩ := GoM.ok_of_triple (h1 (Slice.ofList (List.replicate 256 0))) zeros_size
     have e : initVars = .ok r := by unfold initVars; rw [h]
     unfold simdOffTab; rw [GoM.valueD_eq_of e]; exact b)
  | (have h1 : ∀ (t : Slice UInt32) (u : Slice UInt64), ⦃ t.data.size = 256 ⦄ init_1 t u ⦃ fun r => Bits r.1 ∧ r.2 = u ⦄ := by
       intro t u
       vcgen [init_1]
       off_table
     have h2 : ∀ (t : Slice UInt32) (u : Slice UInt64), ⦃ t.data.size = 256 ∧ u.data.size = 256 ⦄ init_2 t u ⦃ fun r => r.1 = t ⦄ := by
       intro t u
       vcgen [init_2]
       all_goals go_norm
       all_goals go_split_ands
       all_goals try omega
       all_goals try assumption
     have ⟨r, h, b, z⟩ := GoM.ok_of_triple (h1 (Slice.ofList (List.replicate 256 0)) (Slice.ofList (List.replicate 256 0))) zeros_size
     have ⟨q, h', e'⟩ := GoM.ok_of_triple (h2 r.1 r.2) ⟨b.1, z ▸ zeros_size'⟩
     have e : initVars = .ok (q.1, q.2) := by unfold initVars; show (init_1 _ _ >>= fun r1 => init_2 r1.1 r1.2 >>= fun r2 => pure (r2.1, r2.2)) = _; rw [h]; show (init_2 r.1 r.2 >>= _) = _; rw [h']; rfl
     unfold simdOffTab; rw [GoM.valueD_eq_of e]; show Bits q.1; rw [e']; exact b)
theorem simdOffBits.correct : simdOffBits.spec := by
  intro s
  have ⟨b0, b1, b2⟩ := simdOffTab_bits
  vcgen [simdOffBits]
  all_goals go_norm
  all_goals try omega
  rw [Int.toNat_natCast]; unfold offBits; split
  · next h => have := b1 _ h.1 h.2; omega
  · next h => have := b2 s.toNat (by omega) (by omega); omega
go_spec simdOffBits.correct
end minlz
