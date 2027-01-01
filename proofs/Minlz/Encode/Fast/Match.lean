import Minlz.Encode.Fast.Inv
/-! The fastest level: a match, from finding it to its copy. -/
namespace Minlz.Encode.Fast
open Minlz.Asm
set_option maxHeartbeats 2000000
variable {p : Par} {v : V} {a : Arch} {W : World} [NoBook W] {src : Bytes} {N B d e last : Nat}

/-- The copy, with all before it written: `r11` bytes from `f3` back. -/
theorem copy_ok (E : Env W src v.w N) (h64 : Fits v W src) (k : Next p v a W src N d) (s : St) (R : Reg (cap W src) (Shift W) W src s last) (f2 : s.f2 = s.dx)
    (o : s.get (v.off a) = last) {last' : Nat} (H : Blk W src v.w N s.m B s.cx e last') (hB : B ≤ s.dx) (hd : d < s.dx) (n4 : 8 ≤ s.r11) (hn : e + s.r11 = s.dx)
    (hl : s.dx ≤ src.length) (q : Rpt src e last s.r11) (o0 : 0 < last) (o1 : last ≤ e) (o2 : last < 2162688) (cx : s.cx < s.f0) : Runs p v a W src (c5.to .start) s := by
  obtain ⟨ax, bx, f0, f1, f3, look⟩ := R
  have hc : cap W src = blen W src - 17 - blen W src / 8 := rfl
  facts E, H
  exact k.copy (e5 (p := p)) rfl (by cases v <;> cases a <;> rfl) (fun s u h => by cases v <;> cases a <;> renamed at h <;> simp only [Same, St.get, h, and_self]) (by cases v <;> cases a <;> exact ⟨rfl, rfl⟩) E V.w_pos s ⟨ax, bx, f0, f1, f3, look⟩ f2 H
    (by cases v <;> cases a <;> rfl) (by cases v <;> cases a <;> exact o) (by omega) (by omega) hn hl o0 o1 o2 (by cases v <;> first | exact .inl rfl | (dsimp only [Fits, V.top] at h64; omega)) q hB hd (by omega)

/-- A match was found: 8 bytes at `dx` are also at `si`. -/
theorem candidate (E : Env W src v.w N) (h64 : Fits v W src) (k : Next p v a W src N d) (s : St) (R : Reg (cap W src) (Shift W) W src s last) (f2 : s.f2 = e)
    (H : Blk W src v.w N s.m B s.cx e last) (hB : B ≤ s.dx + 3) (hd : d ≤ s.dx) (he : e ≤ s.dx) (hl : s.dx + 17 ≤ src.length) (lt : s.si < s.dx)
    (q : Rpt src s.dx (s.dx - s.si) 8) (o2 : s.dx < s.si + 2162688) (cx : s.cx ≤ s.f0 + 7) : Runs p v a W src .candidate_match s := by
  obtain ⟨ax, bx, f0, f1, f3, look⟩ := R
  have hc : cap W src = blen W src - 17 - blen W src / 8 := rfl
  facts E, H
  have h64' := h64
  cases v <;> cases a <;> (try dsimp only [V.w, V.top, Fits] at *) <;>
  each_goal
    uc; xs; xj c
    · uc; xs
      refine .jmp (MatchLen.call e3 E (s.dx + 8) (s.si + 8) (s.dx - s.si) (src.length - (s.dx + 8)) _ (by exact H) (by rn) (by rn) (by rn) (by omega) (by omega)
        fun u hu hm q' hq _ _ => ?_)
      renamed at hu
      dsimp only [St.get, rens] at q' hq
      have q := q.app q'
      dsimp only at hm
      rw [← hm] at H
      uc; xs; xj c1
      · obtain rfl : e = s.dx := by omega
        refine copy_ok E h64' k _ ⟨by om, by om, by om, by om, by om, look.of (by om)⟩ rfl (by rn) (e := s.dx) (last := s.dx - s.si) (last' := last) (B := B)
          (by (try dsimp only); rw [show u.cx = s.cx by omega]; exact H) (by om) (by om) (by om) (by om) (by om) (by dsimp only; rw [Nat.add_comm u.r11]; exact q) (by omega) (by omega) (by omega) (by om)
      xs; xj c2
      · refine Lit.at e4 rfl E (by decide) (s.dx - e) _ 16 (by decide) _ (by (try dsimp only); rw [show u.cx = s.cx by omega]; exact H) (by rn) (by rn)
          (by omega) (by head_fits) (by rn) (by omega) (by omega) fun v hv H' cx' _ => ?_
        renamed at hv
        dsimp only at H' cx'
        rw [show e + (s.dx - e) = s.dx by omega] at H'
        refine copy_ok E h64' k _ ⟨by omega, by omega, by omega, by omega, by omega, look.of (by omega)⟩ (by omega) (by dsimp only [V.off, St.get]; omega) (e := s.dx) (last := s.dx - s.si) (last' := last) (B := B)
          H' (by omega) (by omega) (by omega) (by omega) (by omega) (by rw [show v.r11 = 8 + u.r11 by omega]; exact q) (by omega) (by omega) (by omega) (by omega)
      · xs; exact .ret (.inl rfl)
    · xs; exact .ret (.inl rfl)

set_option hygiene false in
/-- What an encoder without a dictionary looks at. -/
macro "probes" : tactic => `(tactic|
  (try have hb := cs.2.2.2
   uc; xl; xj c
   · exact candidate E h64' k _ ⟨by om, by om, by om, by om, by om, look.of (by om)⟩ (by om) H (by om) (by om) (by om) (by om) (by om)
       (by first | same_bytes (di.symm.trans c) | same_bytes (c.trans di)) (by om) (by om)
   xl; xj c1
   · uc; xl
     refine .jmp (candidate E h64' k _ ⟨by om, by om, by om, by om, by om, look.of (by om)⟩ (by om) H (by om) (by om) (by om) (by om) (by om)
       (by same_bytes c1) (by om) (by om))
   xl; xj c2
   · uc; xl
     refine .jmp (candidate E h64' k _ ⟨by om, by om, by om, by om, by om, look.of (by om)⟩ (by om) H (by om) (by om) (by om) (by om) (by om)
       (by same_bytes c2) (by om) (by om))))
set_option maxHeartbeats 8000000 in
/-- No repeat: look at what the table has for `dx`, `dx + 1` and `dx + 2`. -/
theorem no_repeat (E : Env W src v.w N) (h33 : 18 < blen W src) (h64 : Fits v W src) (k : Next p v a W src N d) (s : St) (R : Reg (cap W src) (Shift W) W src s last) (f2 : s.f2 = e)
    (H : Blk W src v.w N s.m B s.cx e last) (hB : B ≤ s.dx + 2) (hd : d ≤ s.dx) (he : e ≤ s.dx) (hl : last ≤ s.dx) (f4 : s.dx + 4 ≤ s.f4 ∧ s.f4 < s.f1)
    (cs : Cands v.far N s) (di : s.di = le (at' src) s.dx 8) (cx : s.cx ≤ s.f0 + 7) : Runs p v a W src .no_repeat_found s := by
  obtain ⟨ax, bx, f0, f1, f3, look⟩ := R
  have hc : cap W src = blen W src - 17 - blen W src / 8 := rfl
  facts E, H
  replace hc : cap W src + 17 + blen W src / 8 = blen W src := by omega
  have b8 := le_lt (at' src) s.dx 8
  have h64' := h64
  have look0 := look
  cases v
  case b =>
    rcases look0 with h0 | ⟨K, hK, hT, hR⟩
    · dsimp only [Fits] at h64; omega
    have hM : max W.s0 1 ≤ s.dx := by omega
    cases a <;> dsimp only [V.w, V.top, Fits] at * <;> dsimp only [Cands] at cs <;>
    each_goal
      probes
      xd s.dx; xj c3
      · exact candidate E h64' k _ ⟨by om, by om, by om, by om, by om, look.of (by om)⟩ (by om) H (by om) (by om) (by om) (by om) (by om)
          (by same_bytes c3) (by om) (by om)
      xd s.dx; xj c4
      · uc; xd s.dx
        refine .jmp (candidate E h64' k _ ⟨by om, by om, by om, by om, by om, look.of (by om)⟩ (by om) H (by om) (by om) (by om) (by om) (by om)
          (by same_bytes c4) (by om) (by om))
      xd s.dx
      exact .jmp (k.search _ _ last ⟨⟨by om, by om, by om, by om, by om, look.of (by om)⟩, by om, H.up (by om), ⟨by om, by om, by om⟩, by om⟩ (by om))
  all_goals
    cases a <;> dsimp only [V.w, V.top, Fits] at * <;> dsimp only [Cands] at cs <;>
    each_goal
      probes
      xl
      exact .jmp (k.search _ _ last ⟨⟨by om, by om, by om, by om, by om, look.of (by om)⟩, by om, H.up (by om), ⟨by om, by om, by om⟩, by om⟩ (by om))
end Minlz.Encode.Fast
