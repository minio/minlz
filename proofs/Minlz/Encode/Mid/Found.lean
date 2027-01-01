import Minlz.Encode.Mid.WithLits
/-! The middle level: a match, from finding it to its copy. -/
namespace Minlz.Encode.Mid
open Minlz.Asm
set_option maxHeartbeats 4000000
variable {p : Par} {v : V} {a : Arch} {W : World} [NoBook W] {src : Bytes} {N B d e last : Nat}

/-- Literals and then the copy: `r8` literals at `di`, and `r11` bytes that end at `dx`. -/
theorem lits_copy (E : Env W src v.w N) (h64 : Fits v W src) (k : Next p v a W src N d) (s : St) (R : Reg (cap W src) (Shift W) W src s last) (f2 : s.f2 = s.dx)
    (o : s.get (v.off a) = last) {last' : Nat} (H : Blk W src v.w N s.m B s.cx e last') (hB : B ≤ s.dx) (hd : d < s.dx) (n4 : 4 ≤ s.r11) (k1 : 1 ≤ s.r8)
    (hn : e + s.r8 + s.r11 = s.dx) (hl : s.dx ≤ src.length) (h16 : e + s.r8 + 16 ≤ src.length) (di : s.di = W.slo + e) (q : Rpt src (e + s.r8) last s.r11)
    (o0 : 0 < last) (o1 : last ≤ e + s.r8) (o2 : last < 2162688) (cx : s.cx < s.f0) : Runs p v a W src .match_emit_lits_copy s := by
  obtain ⟨ax, bx, f0, f1, f3, look⟩ := R
  have hc := cap_add E.big
  have := E.big
  facts E, H
  have h64' := h64
  cases v <;> cases a <;> dsimp only [V.off, St.get] at o <;> (try dsimp only [V.w, V.top, Fits] at *) <;>
  each_goal
    uc; xs; xj c
    · refine Lit.at e5 rfl E (by decide) s.r8 _ 16 (by decide) _ (by exact H) (by rn) rfl k1 (by head_fits) (by om) (by omega) (by omega) fun u hu H' cx' _ => ?_
      renamed at hu
      dsimp only at cx'
      refine copy_ok E h64' k _ ⟨by omega, by omega, by omega, by omega, by omega, look.of (by omega)⟩ (by omega) (by dsimp only [V.off, St.get]; omega) (e := e + s.r8) (last := last) (last' := last') (B := B)
        H' (by omega) (by omega) (by omega) (by omega) (by omega) (by rw [show u.r11 = s.r11 by omega]; exact q) o0 o1 o2 (by omega)
    · xs; exact .ret (.inl rfl)

/-- Where a match from `r8` to `dx + r11` is written, in the shortest way for its literals and its offset. -/
theorem nolit_end (E : Env W src v.w N) (h64 : Fits v W src) (k : Next p v a W src N d) (s : St) (R : Reg (cap W src) (Shift W) W src s last) (f2 : s.f2 = e)
    {last' : Nat} (H : Blk W src v.w N s.m B s.cx e last') (hB : B ≤ s.dx + s.r11) (hd : d < s.dx + s.r11) (hdx : s.r8 + 4 = s.dx) (he : e ≤ s.r8)
    (hl : s.dx + s.r11 ≤ src.length) (h17 : s.r8 + 17 ≤ src.length) (q : Rpt src s.r8 last (4 + s.r11))
    (o0 : 0 < last) (o1 : last ≤ s.r8) (o2 : last < 2162688) (cx : s.cx < s.f0) : Runs p v a W src .match_nolit_end s := by
  obtain ⟨ax, bx, f0, f1, f3, look⟩ := R
  have hc := cap_add E.big
  have := E.big
  facts E, H
  have L : ∀ t : St, Same [.ax, .bx, .cx, .f0, .f1, .f3, .g 0] s t → t.m = s.m → t.dx = s.dx + s.r11 → t.f2 = s.dx + s.r11 → t.r11 = s.r11 + 4 → t.r8 = s.r8 - e → t.di = W.slo + e →
      t.get (v.off a) = last → e < s.r8 → Runs p v a W src .match_emit_lits_copy t := by
    intro t hu hm h1 h2 h3 h4 h5 h6 h7
    simp only [Same, St.get, and_true] at hu
    refine lits_copy E h64 k t ⟨by omega, by omega, by omega, by omega, by omega, look.of (by omega)⟩ (by omega) h6 (e := e) (last' := last') (B := B)
      (by rw [hm, show t.cx = s.cx by omega]; exact H) (by omega) (by omega) (by omega) (by omega) (by omega) (by omega) (by omega) h5
      (by rw [show e + t.r8 = s.r8 by omega, h3, Nat.add_comm s.r11]; exact q) o0 (by omega) o2 (by omega)
  have F : ∀ t : St, Same [.ax, .bx, .cx, .f0, .f1, .f3, .g 0] s t → t.m = s.m → t.dx = s.dx + s.r11 → t.f2 = s.dx + s.r11 → t.r11 = s.r11 + 4 → t.r8 = s.r8 - e → t.di = le (at' src) e 4 →
      t.get (v.off a) = last → e < s.r8 → s.r8 - e ≤ 3 → Fused a v W src N B d t e last last' := by
    intro t hu hm h1 h2 h3 h4 h5 h6 h7 h8
    simp only [Same, St.get, and_true] at hu
    refine ⟨⟨by omega, by omega, by omega, by omega, by omega, look.of (by omega)⟩, by omega, ?_, by omega, by omega, by omega, by omega, by omega, by omega, ?_, by omega, o2, h6, h5, by omega, by omega⟩
    · rw [hm, show t.cx = s.cx by omega]; exact H
    · rw [show e + t.r8 = s.r8 by omega, h3, Nat.add_comm s.r11]; exact q
  have h64' := h64
  cases v <;> cases a <;> (try dsimp only [V.w, V.top, Fits] at *) <;>
  each_goal
    uc; xs; xj c
    · refine copy_ok E h64' k _ ⟨by om, by om, by om, by om, by om, look.of (by om)⟩ rfl (by dsimp only [V.off, St.get]; exact f3) (e := s.r8) (last := last) (last' := last') (B := B)
        (by rw [show s.r8 = e by omega]; exact H) (by om) (by om) (by om) (by om) (by om) (by dsimp only; rw [Nat.add_comm s.r11]; exact q) (by omega) (by omega) (by omega) (by om)
    xs; xj c1
    · exact L _ (by same) rfl rfl rfl (by om) (by om) (by om) (by dsimp only [V.off, St.get]; exact f3) (by omega)
    xs; xj c2
    · exact L _ (by same) rfl rfl rfl (by om) (by om) (by om) (by dsimp only [V.off, St.get]; exact f3) (by omega)
    xe1
    first
    | exact fused2 E k _ (F _ (by same) rfl rfl rfl (by om) (by om) (by dsimp only; congr 1; omega) (by dsimp only [V.off, St.get]; exact f3) (by omega) (by omega)) (by omega) (by omega)
    | (xs; xj c3
       · exact fused2 E k _ (F _ (by same) rfl rfl rfl (by om) (by om) (by dsimp only; congr 1; omega) (by dsimp only [V.off, St.get]; exact f3) (by omega) (by omega)) (by omega) (by omega)
       · exact fused3 E k _ (F _ (by same) rfl rfl rfl (by om) (by om) (by dsimp only; congr 1; omega) (by dsimp only [V.off, St.get]; exact f3) (by omega) (by omega)) (nofun) (by omega))

/-- A match at `dx`, extended backwards; it is known up to `X`. -/
theorem ext_end (E : Env W src v.w N) (h64 : Fits v W src) (k : Next p v a W src N d) (s : St) (R : Reg (cap W src) (Shift W) W src s last) (f2 : s.f2 = e)
    (H : Blk W src v.w N s.m B s.cx e last) {X o : Nat} (hB : B ≤ X) (hd : d < X) (he : e ≤ s.dx) (hX : s.dx + 4 ≤ X ∧ X ≤ src.length)
    (h17 : s.dx + 17 ≤ src.length) (si : s.si + o = s.dx) (o0 : 0 < o) (o2 : o < 2162688) (q : Rpt src s.dx o (X - s.dx)) (cx : s.cx ≤ s.f0 + 9) :
    Runs p v a W src .match_extend_back_end s := by
  obtain ⟨ax, bx, f0, f1, f3, look⟩ := R
  have hc := cap_add E.big
  have := E.big
  facts E, H
  have h64' := h64
  cases v <;> cases a <;> (try dsimp only [V.w, V.top, Fits] at *) <;>
  each_goal
    uc; xs; xj c
    · uc; xs
      refine .jmp (MatchLen.call e3 E (s.dx + 4) (s.si + 4) o (src.length - (s.dx + 4)) _ (by exact H) (by rn) (by rn) (by rn) (by omega) (by omega)
        fun u hu hm q' hq mx _ => ?_)
      renamed at hu
      dsimp only [St.get, rens] at q' hq mx
      have m4 := mx (X - (s.dx + 4)) (by omega) ((q.to (n' := 4 + (X - (s.dx + 4))) rfl rfl (by omega)).tail rfl)
      have q := (q.first 4 (by omega)).app q'
      dsimp only at hm
      rw [← hm] at H
      exact nolit_end E h64' k u ⟨by omega, by omega, by omega, by omega, by omega, look.of (by omega)⟩ (by omega) (e := e) (last := o) (last' := last) (B := B)
        (by rw [show u.cx = s.cx by omega]; exact H) (by omega) (by omega) (by omega) (by omega) (by omega) (by omega)
        (by rw [show u.r8 = s.dx by omega]; exact q) o0 (by omega) o2 (by omega)
    · xs; exact .ret (.inl rfl)

/-- A match was found: 4 bytes at `dx` are also at `si`. -/
theorem candidate (E : Env W src v.w N) (h64 : Fits v W src) (k : Next p v a W src N d) (s : St) (R : Reg (cap W src) (Shift W) W src s last) (f2 : s.f2 = e)
    (H : Blk W src v.w N s.m B s.cx e last) (hB : B ≤ s.dx + 4) (hd : d ≤ s.dx) (he : e ≤ s.dx) (hl : s.dx + 17 ≤ src.length) (lt : s.si < s.dx)
    (q : Rpt src s.dx (s.dx - s.si) 4) (o2 : s.dx < s.si + 2162688) (cx : s.cx ≤ s.f0 + 9) : Runs p v a W src .candidate_match s := by
  obtain ⟨ax, bx, f0, f1, f3, look⟩ := R
  facts E, H
  have h64' := h64
  cases v <;> cases a <;> (try dsimp only [V.w, V.top, Fits] at *) <;>
  each_goal
    uc; xs; xj c
    · exact ext_end E h64' k _ ⟨by om, by om, by om, by om, by om, look.of (by om)⟩ (by om) (X := s.dx + 4) (o := s.dx - s.si) (by exact H) (by om) (by om) (by om) (by om) (by om)
        (by om) (by om) (by om) (by exact q.to rfl rfl (by om)) (by om)
    · refine .jmp (back2 E _ (by exact H) (by om) (by om) (fun h => by first | (cases h; done) | om) (o := s.dx - s.si) (by om) (by om) (by om) (by om)
        (X := s.dx + 4) (by om) (by exact q.to rfl rfl (by om)) fun t hu hm h1 h2 h3 q' => ?_)
      simp only [Same, St.get, and_true] at hu
      dsimp only at hm h2
      rw [← hm] at H
      exact ext_end E h64' k t (e := e) (last := last) ⟨by omega, by omega, by omega, by omega, by omega, look.of (by omega)⟩ (by omega) (X := s.dx + 4) (o := s.dx - s.si)
        (by rw [show t.cx = s.cx by omega]; exact H) (by omega) (by omega) (by omega) (by omega) (by omega) (by omega) (by omega) (by omega) q' (by omega)
end Minlz.Encode.Mid
