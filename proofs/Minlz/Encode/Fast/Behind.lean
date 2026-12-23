import Minlz.Encode.Fast.Match
/-! `encodeFastBlockAsm64K` to `encodeFastBlockAsm1K`, for up to 64 KB at the fastest level: right after a copy. -/
namespace Minlz.Encode.Fast
open Minlz.Asm
open Minlz.Decode (Bytes)
set_option maxHeartbeats 2000000
variable {p : Par} {a : Arch} {W : World} {src : Bytes} {N B d e last : Nat}

theorem behind (E : Env W src 2 N) (hN : W64 ≤ N * 2 ^ p.k1) (h33 : 32 < src.length) (h64 : src.length ≤ 65536) (s : St) (I : Behind W src N s last)
    (k : Next p a W src N s.dx) : Runs p a W src .match_nolit_emitcopy_end s := by
  obtain ⟨⟨ax, bx, f0, f1, f3⟩, f2, H, ⟨l1, l2⟩, cx⟩ := I
  facts E, H
  have b8 := le_lt (at' src) s.dx 8
  cases a <;>
  · uc; xe; xj c
    · exact remainder E h33 h64 _ ⟨by om, by om, by om, by om, by om⟩ (by om) H (by om)
    xe; xj c1
    · uc; xe; xj c2
      · exact k.search _ _ last ⟨⟨by om, by om, by om, by om, by om⟩, by om, H.up (by om), ⟨by om, by om, by om⟩, by om⟩ (by om)
      xe; xj c3
      · uc; xs
        have q : Rpt src s.dx (s.dx - v) 8 := by same_bytes c2
        refine .jmp (MatchLen.call e6 E (s.dx + 8) (v + 8) (s.dx - v) (src.length - (s.dx + 8)) _ (by exact H) (by rn) (by rn) (by rn) (by omega) (by omega)
          fun u hu hm q' hq => ?_)
        simp only [List.map, Same, St.get, c6.ren, and_true] at hu
        dsimp only [St.get, c6.ren] at q' hq
        have q := q.app q'
        dsimp only at hm
        rw [← hm] at H
        uc; xs
        refine .jmp (copy_ok E h64 k _ ⟨by om, by om, by om, by om, by om⟩ rfl (by rn) (e := s.dx) (last := s.dx - v) (last' := last)
          (by dsimp only; rw [show u.cx = s.cx by omega]; exact H) (by om) (by om) (by om) (by om) (by om) (by dsimp only; rw [Nat.add_comm u.r11]; exact q) (by omega) (by omega) (by om))
      · xs; exact .ret (.inl rfl)
    · xs; exact .ret (.inl rfl)
end Minlz.Encode.Fast
