import Minlz.Encode.Fast.Inv
/-! `encodeFastBlockAsm64K` to `encodeFastBlockAsm1K`, for up to 64 KB at the fastest level: a match, from finding it to its copy. -/
namespace Minlz.Encode.Fast
open Minlz.Asm
open Minlz.Decode (Bytes)
set_option maxHeartbeats 2000000
variable {p : Par} {a : Arch} {W : World} {src : Bytes} {N B d e last : Nat}

/-- The copy, with all before it written: `r11` bytes from `f3` back. -/
theorem copy_ok (E : Env W src 2 N) (h64 : src.length ≤ 65536) (k : Next p a W src N d) (s : St) (R : Reg W src s last) (f2 : s.f2 = s.dx)
    (o : s.get (Copy12.off a) = last) {last' : Nat} (H : Blk W src 2 N s.m B s.cx e last') (hB : B ≤ s.dx) (hd : d < s.dx) (n4 : 8 ≤ s.r11) (hn : e + s.r11 = s.dx)
    (hl : s.dx ≤ src.length) (q : Rpt src e last s.r11) (o0 : 0 < last) (o1 : last ≤ e) (cx : s.cx < s.f0) : Runs p a W src (c5.to .start) s := by
  obtain ⟨ax, bx, f0, f1, f3⟩ := R
  facts E, H
  have c := Copy12.call (Q := Fin W src) (ρ := c5.ren a) (e5 (p := p)) E (by decide) (e := e) (last := last') (n := s.r11) last s (by cases a <;> rfl) H (by cases a <;> rfl)
    (by cases a <;> exact o) (by omega) (by omega) (by omega) o0 o1 (by omega) q
  refine c fun u hu H' cx' => ?_
  have hu : u.ax = s.ax ∧ u.bx = s.bx ∧ u.dx = s.dx ∧ u.f0 = s.f0 ∧ u.f1 = s.f1 ∧ u.f2 = s.f2 ∧ u.f3 = s.f3 := by
    cases a <;> simp only [List.map, Same, St.get, c5.ren, and_true] at hu <;> simp only [hu, and_self]
  refine k.behind _ last ⟨⟨by omega, by omega, by omega, by omega, by omega⟩, by omega, ?_, by omega, by omega⟩ (by omega)
  rw [show e + s.r11 = u.dx by omega] at H'
  exact H'.up (by omega)

/-- A match was found: 8 bytes at `dx` are also at `si`. -/
theorem candidate (E : Env W src 2 N) (h64 : src.length ≤ 65536) (k : Next p a W src N d) (s : St) (R : Reg W src s last) (f2 : s.f2 = e)
    (H : Blk W src 2 N s.m B s.cx e last) (hB : B ≤ s.dx + 2) (hd : d ≤ s.dx) (he : e ≤ s.dx) (hl : s.dx + 17 ≤ src.length) (lt : s.si < s.dx)
    (q : Rpt src s.dx (s.dx - s.si) 8) (cx : s.cx ≤ s.f0 + 7) : Runs p a W src .candidate_match s := by
  obtain ⟨ax, bx, f0, f1, f3⟩ := R
  facts E, H
  cases a <;>
  · uc; xs; xj c
    · uc; xs
      refine .jmp (MatchLen.call e3 E (s.dx + 8) (s.si + 8) (s.dx - s.si) (src.length - (s.dx + 8)) _ (by exact H) (by rn) (by rn) (by rn) (by omega) (by omega)
        fun u hu hm q' hq => ?_)
      simp only [List.map, Same, St.get, c3.ren, and_true] at hu
      dsimp only [St.get, c3.ren] at q' hq
      have q := q.app q'
      dsimp only at hm
      rw [← hm] at H
      uc; xs; xj c1
      · obtain rfl : e = s.dx := by omega
        refine copy_ok E h64 k _ ⟨by om, by om, by om, by om, by om⟩ rfl (by rn) (e := s.dx) (last := s.dx - s.si) (last' := last) (B := B)
          (by (try dsimp only); rw [show u.cx = s.cx by omega]; exact H) (by om) (by om) (by om) (by om) (by om) (by dsimp only; rw [Nat.add_comm u.r11]; exact q) (by omega) (by omega) (by om)
      xs; xj c2
      · refine Lit.call e4 E (by decide) (n := s.dx - e) (e := e) (last := last) _ rfl (by (try dsimp only); rw [show u.cx = s.cx by omega]; exact H) (by rn) (by rn)
          (by omega) (by omega) (by om) (by omega) (by omega) fun v hv H' cx' => ?_
        simp only [List.map, Same, St.get, c4.ren, Lit.keep, and_true] at hv
        dsimp only at H' cx'
        rw [show e + (s.dx - e) = s.dx by omega] at H'
        refine copy_ok E h64 k _ ⟨by omega, by omega, by omega, by omega, by omega⟩ (by omega) (by dsimp only [Copy12.off, St.get]; omega) (e := s.dx) (last := s.dx - s.si) (last' := last) (B := B)
          H' (by omega) (by omega) (by omega) (by omega) (by omega) (by rw [show v.r11 = 8 + u.r11 by omega]; exact q) (by omega) (by omega) (by omega)
      · xs; exact .ret (.inl rfl)
    · xs; exact .ret (.inl rfl)

/-- No repeat: look at what the table has for `dx`, `dx + 1` and `dx + 2`. -/
theorem no_repeat (E : Env W src 2 N) (h64 : src.length ≤ 65536) (k : Next p a W src N d) (s : St) (R : Reg W src s last) (f2 : s.f2 = e)
    (H : Blk W src 2 N s.m B s.cx e last) (hB : B ≤ s.dx + 2) (hd : d ≤ s.dx) (he : e ≤ s.dx) (hl : last ≤ s.dx) (f4 : s.dx + 4 ≤ s.f4 ∧ s.f4 < s.f1)
    (si : s.si < s.dx) (r8 : s.r8 ≤ s.dx) (r10 : s.r10 < N) (di : s.di = le (at' src) s.dx 8) (cx : s.cx ≤ s.f0 + 7) : Runs p a W src .no_repeat_found s := by
  obtain ⟨ax, bx, f0, f1, f3⟩ := R
  facts E, H
  have b8 := le_lt (at' src) s.dx 8
  cases a <;>
  · uc; xe; xj c
    · exact candidate E h64 k _ ⟨by om, by om, by om, by om, by om⟩ (by om) H (by om) (by om) (by om) (by om) (by om)
        (by first | same_bytes (di.symm.trans c) | same_bytes (c.trans di)) (by om)
    xe; xj c1
    · uc; xe
      refine .jmp (candidate E h64 k _ ⟨by om, by om, by om, by om, by om⟩ (by om) H (by om) (by om) (by om) (by om) (by om)
        (by same_bytes c1) (by om))
    xe; xj c2
    · uc; xe
      refine .jmp (candidate E h64 k _ ⟨by om, by om, by om, by om, by om⟩ (by om) H (by om) (by om) (by om) (by om) (by om)
        (by same_bytes c2) (by om))
    xe
    exact .jmp (k.search _ _ last ⟨⟨by om, by om, by om, by om, by om⟩, by om, H.up (by om), ⟨by om, by om, by om⟩, by om⟩ (by om))
end Minlz.Encode.Fast
