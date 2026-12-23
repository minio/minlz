import Minlz.Encode.Fast.Match
/-! `encodeFastBlockAsm64K` to `encodeFastBlockAsm1K`, for up to 64 KB at the fastest level: the search for a match. -/
namespace Minlz.Encode.Fast
open Minlz.Asm
open Minlz.Decode (Bytes)
set_option maxHeartbeats 2000000
variable {p : Par} {a : Arch} {W : World} {src : Bytes} {N B d e last : Nat}

theorem search (E : Env W src 2 N) (hN : W64 ≤ N * 2 ^ p.k1) (h33 : 32 < src.length) (h64 : src.length ≤ 65536) (s : St) (I : Srch W src N s e last)
    (k : Next p a W src N s.dx) : Runs p a W src .search_loop s := by
  obtain ⟨⟨ax, bx, f0, f1, f3⟩, f2, H, ⟨l1, l2, l3⟩, cx⟩ := I
  facts E, H
  cases a <;>
  · uc; xe; xj c
    · exact remainder E h33 h64 _ ⟨by om, by om, by om, by om, by om⟩ (by om) H (by om)
    xe; xj c1
    · exact no_repeat E h64 k _ ⟨by om, by om, by om, by om, by om⟩ (by om) H (by om) (by om) (by om) (by om) ⟨by om, by om⟩ (by om) (by om) (by om)
        (by dsimp only; congr 1; omega) (by om)
    have q : Rpt src (s.dx + 1) last 4 := Rpt.of4 c1 (by omega) (by omega)
    xe; xj c2
    · uc; xs; xj c3
      · omega
      xs
      refine .jmp (Lit.call e0 E (by decide) (n := s.dx + 1 - e) (e := e) (last := last) _ rfl (by exact H) (by rn) (by rn)
        (by omega) (by omega) (by om) (by omega) (by omega) fun v hv H' cx' => ?_)
      simp only [List.map, Same, St.get, c0.ren, Lit.keep, and_true] at hv
      dsimp only at H' cx'
      refine repeat_ext E k _ ⟨by omega, by omega, by omega, by omega, by omega⟩ (last := last)
        (by rw [show v.dx + 1 = e + (s.dx + 1 - e) by omega]; exact H') (by omega) (by omega) (by omega) (by omega) (by omega) (by rw [show v.dx = s.dx by omega]; exact q) (by omega)
    · xs; exact .ret (.inl rfl)
end Minlz.Encode.Fast
