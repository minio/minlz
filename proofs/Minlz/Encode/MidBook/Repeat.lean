import Minlz.Encode.MidBook.Take
/-! The middle level with a phrase book: what is written for a repeat. -/
namespace Minlz.Encode.MidBook
open Minlz.Asm
open Mid (Fits cap cap_add)
set_option Elab.async false
set_option maxHeartbeats 4000000
variable {p : Par} {v : V} {a : Arch} {W : World} {src : Bytes} {N B d e last : Nat} {K : Nat → List Byte} {f : Bool}

/-- How many bytes more a repeat has. -/
@[reducible] def more : V → R | .b => .r10 | _ => .r11
/-- A repeat of `n` bytes from `e` on, all before it written. -/
theorem repeat_end (E : Env W src v.w N) (k : Own p v a W src K N d f) (s : St) (R : Reg v f W src s last) {j n : Nat} (hj : s.get (more v) = j) (he : s.get (pos v) = e)
    (H : Blk W src v.w N s.m B s.cx e last) (hn : e + n = s.dx + j) (n1 : 1 ≤ n) (hB : B ≤ s.dx + j) (hd : d < s.dx + j) (hl : last ≤ e) (hr : s.dx + j ≤ src.length)
    (q : Rpt src e last n) (cx : s.cx ≤ s.f0 + 4) : Runs p v a W src K .repeat_extend_forward_end s := by
  have hc := cap_add E.big
  have := E.big
  have fin : ∀ t : St, Reg v f W src t last → Blk W src v.w N t.m B t.cx t.dx last → t.dx = s.dx + j → t.cx ≤ t.f0 + 9 → Runs p v a W src K .repeat_end_emit t := by
    intro t ⟨ax, bx, f0, f1, f3, look⟩ H h1 h2
    cases v <;> cases a <;>
    each_goal
      uc; xs
      exact .jmp (k.search _ _ last ⟨⟨ax, bx, f0, f1, f3, look⟩, rfl, H.up (by om), ⟨Nat.le_refl _, by om, by om⟩, h2⟩ (by om))
  obtain ⟨ax, bx, f0, f1, f3, look⟩ := R
  facts E, H
  cases v <;> cases a <;> (try dsimp only [Mid.V.w, Mid.V.top, more, pos, St.get] at *) <;>
  each_goal
    uc; xs; xj c
    · refine Rep.call e2 E (by decide) (D := s.cx) (n := n) (e := e) (last := last) (B := B) _ rfl (by exact H) (.inr (by omega)) (by rn) (by omega) (by om) (by omega) hl q
        fun u hu H' cx' sl => ?_
      renamed at hu
      dsimp only [St.get, rens] at H' cx'
      have g0 : u.g 0 = s.g 0 := sl 0
      have g1 : u.g 1 = s.g 1 := sl 1
      have dx : u.dx = s.dx + j := by omega
      refine fin u ⟨by omega, by omega, by omega, by omega, by omega, look.of ⟨g0, g1⟩⟩ ?_ dx (by omega)
      rw [dx, ← hn]; exact H'
    · xs; rw [or_num (c := n - 23) 3 (by omega) (by omega)]
      refine .jmp (fin _ ⟨ax, bx, f0, f1, f3, look⟩ ?_ (by om) (by om))
      refine H.two E (by decide) (n := n) ⟨by omega, by omega⟩ (by omega) hl q ⟨?_, by same_mem⟩ rfl (by om)
      rw [repB_1 (by omega), repB_1 (by omega)]; dsimp only; refine Has.app ?_ ?_ <;> has

/-- A repeat from `e` on, for at least the 5 bytes less one to `dx + 5`; the literals before it are written. -/
theorem repeat_ext (E : Env W src v.w N) (h64 : Fits v W src) (k : Own p v a W src K N d f) (s : St) (R : Reg v f W src s last) (he : s.get (pos v) = e)
    (H : Blk W src v.w N s.m B s.cx e last) (hB : B ≤ s.dx + 2) (hd : d ≤ s.dx) (hl : last ≤ e) (di : e ≤ s.dx + 1)
    (h5 : s.dx + 5 ≤ src.length) (q : Rpt src e last (s.dx + 5 - e)) (cx : s.cx ≤ s.f0 + 4) : Runs p v a W src K .repeat_emit_lits_end s := by
  obtain ⟨ax, bx, f0, f1, f3, look⟩ := R
  have hc := cap_add E.big
  have := E.big
  facts E, H
  cases v <;> cases a <;> (try dsimp only [Mid.V.w, Mid.V.top, Fits, pos, St.get] at *) <;>
  each_goal
    uc; xs
    refine .jmp (MatchLen.call e1 E (s.dx + 5) (s.dx + 5 - last) last (src.length - (s.dx + 5)) _ (by exact H) (by rn) (by rn) (by rn) (by omega) (by omega)
      fun u hu hm q' hq _ sl => ?_)
    renamed at hu
    dsimp only [St.get, rens] at q' hq
    have g0 : u.g 0 = s.g 0 := sl 0
    have g1 : u.g 1 = s.g 1 := sl 1
    have q := q.app (q'.to (by omega) rfl (Nat.le_refl _))
    dsimp only at hm
    rw [← hm] at H
    exact repeat_end E k u (last := last) (B := B) ⟨by omega, by omega, by omega, by omega, by omega, look.of ⟨g0, g1⟩⟩ rfl (e := e) (by dsimp only [pos, St.get]; omega)
      (by rw [show u.cx = s.cx by omega]; exact H) (by dsimp only [more, St.get]; omega) (by omega) (by dsimp only [more, St.get]; omega) (by dsimp only [more, St.get]; omega)
      hl (by dsimp only [more, St.get]; omega) q (by omega)

/-- A repeat, extended backwards to `x`: its literals are written, then the repeat. -/
theorem repeat_back (E : Env W src v.w N) (h64 : Fits v W src) (k : Own p v a W src K N d f) (s : St) (R : Reg v f W src s last) (f2 : s.f2 = e) {x : Nat}
    (hx : s.get (pos v) = x) (H : Blk W src v.w N s.m B s.cx e last) (hB : B ≤ s.dx + 2) (hd : d ≤ s.dx) (h1 : e ≤ x) (h2 : x ≤ s.dx + 1) (h3 : last ≤ x)
    (h17 : s.dx + 17 ≤ src.length) (q : Rpt src x last (s.dx + 5 - x)) (cx : s.cx ≤ s.f0 + 9) : Runs p v a W src K .repeat_extend_back_end s := by
  obtain ⟨ax, bx, f0, f1, f3, look⟩ := R
  have hc := cap_add E.big
  facts E, H
  have h64' := h64
  cases v <;> cases a <;> (try dsimp only [Mid.V.w, Mid.V.top, Fits, pos, St.get] at *) <;>
  each_goal
    uc; xs; xj c
    · uc; xs; xj c1
      · obtain rfl : x = e := by omega
        exact repeat_ext E h64' k _ ⟨ax, bx, f0, f1, f3, look⟩ hx (by exact H) hB hd h3 h2 (by om) q (by om)
      xs
      refine .jmp (Lit.at e0 rfl E (by decide) (x - e) _ 16 (by decide) _ (by exact H) (by rn) (by rn) (by omega) (by head_fits) (by om) (by omega) (by omega)
        fun u hu H' cx' sl => ?_)
      renamed at hu
      dsimp only at H' cx'
      have g0 : u.g 0 = s.g 0 := sl 0
      have g1 : u.g 1 = s.g 1 := sl 1
      exact repeat_ext E h64' k u (last := last) (B := B) ⟨by omega, by omega, by omega, by omega, by omega, look.of ⟨g0, g1⟩⟩ (e := x) (by dsimp only [pos, St.get]; omega)
        (by rw [show x = e + (x - e) by omega]; exact H') (by omega) (by omega) h3 (by omega) (by omega) (by rw [show u.dx = s.dx by omega]; exact q) (by omega)
    · xs; exact .ret (.inl rfl)

end Minlz.Encode.MidBook
