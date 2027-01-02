import Minlz.Encode.Better.Each
import Minlz.Encode.BetterBook.Match
import Minlz.Encode.MidBook.Take
/-! The better level with a phrase book: a short copy with its literals in one operation. -/
namespace Minlz.Encode.BetterBook
open Minlz.Asm
open Better (Fits Looks)
set_option Elab.async false
set_option maxHeartbeats 8000000
variable {p : Par} {v : V} {a : Arch} {W : World} {src : Bytes} {N N0 N1 B d e last o : Nat} {K : Nat → List Byte} {f : Bool}

/-- Whose listing has the end of `dict_match_copy` as `v` has it: `b` uses another register for a constant, and the others are the same there. -/
@[reducible] def cp : V → V | .b => .b | _ => .l
/-- A copy of up to 11 bytes from up to 65599 back, with literals, and what is left as a repeat: the end of `dict_match_copy`. -/
abbrev Fused2 (v : V) (a : Arch) : Prop := ∀ {p : Par} {W : World} {src : Bytes} {N0 N1 B d e last o : Nat} {K : Nat → List Byte} {f : Bool}
    (c : Ctx p v a W src K N0 N1 d f) (s : St) (F : Hit v f W src (N0 + N1) B d s e last o o) (r8 : s.r8 = e) (si : s.si = s.bx - e) (h1 : 1 ≤ s.si) (h4 : s.si ≤ 4)
       (near : 64 ≤ o) (far : o < 65600) (ax : s.ax + s.si + v.head < s.f0),
    Run (code p v a) W (Out W src K) ((code p (cp v) a .dict_match_copy).drop 11) s
set_option hygiene false in
/-- Its proof, for any one listing. -/
macro "fused2_proof" : tactic => `(tactic| (
  intro p W src N0 N1 B d e last o K f c s F r8 si h1 h4 near far ax
  obtain ⟨⟨dx, li, f1, f3, look, g1⟩, H, hB, hd, hx, he, hl, l1, q, ⟨o0, o1, o2⟩, di⟩ := F
  have E := c.E
  have := E.big
  facts E, H
  have h64' := c.h64
  have L : le (at' src) (s.dx + s.r8 - W.slo) 4 = le (at' src) e 4 := by congr 1; omega
  replace q : Rpt src (e + s.si) o (4 + s.r11) := q.to (by omega) rfl (Nat.le_refl _)
  dsimp only [Better.V.w, Better.V.top, Fits, Better.V.head, Better.V.back, Better.V.free, Better.V.pad, St.get] at *
  · uc; xe1; rw [L]; xc; xj c0
    · over _
      rw [show s.cx + s.r11 = e + s.si + (s.r11 + 4) by omega]
      refine (H.fu E (by decide) (n := s.r11 + 4) (o := o) h1 h4 (by omega) (by omega) (by omega) near (by omega) far (q.to rfl rfl (by omega))
        ⟨.app (by rw [fuB_1]; dsimp only; refine Has.app ?_ ?_ <;> has) ?_, by same_mem⟩ (by og)).up (by og)
      dsimp only; exact Has.lits (by simp only [fuB_1, List.length_append, bytesOf_length]) rfl (by omega) (by omega)
    have H1 : ∀ m, _ → Blk W src _ (N0 + N1) m B (s.ax + 3 + s.si) (e + s.si + 11) o := fun m w =>
      H.fu E (by decide) (n := 11) (o := o) h1 h4 (by omega) (by omega) (by omega) near (by omega) far (q.first 11 (by omega)) (m' := m) w rfl
    have q2 : Rpt src (e + s.si + 11) o (s.r11 + 4 - 11) := (q.to (n' := 11 + (s.r11 + 4 - 11)) rfl rfl (by omega)).tail rfl
    xs; xj c2
    · refine Rep.call e12 E (by decide) (D := s.ax + 3 + s.si) (n := s.r11 + 4 - 11) (e := e + s.si + 11) (last := o) (B := B) _ rfl ?_
        (.inr (by omega)) (by rn) (by omega) (by omega) (by omega) (by omega) q2 fun u hu H' cx' sl => ?_
      · refine H1 _ ⟨.app (by rw [fuB_1]; dsimp only; refine Has.app ?_ ?_ <;> has) ?_, by same_mem⟩
        dsimp only; exact Has.lits (by simp only [fuB_1, List.length_append, bytesOf_length]) rfl (by omega) (by omega)
      · renamed at hu
        dsimp only [St.get, rens] at H' cx'
        rw [show e + s.si + 11 + (s.r11 + 4 - 11) = u.cx by omega] at H'
        refine c.behind u (last := o) ⟨⟨by og, by og, by og, by og, look.of (sl 0), (sl 1).trans g1⟩, by og, ?_, ⟨by og, by og⟩, by og⟩ (by og)
        exact H'.up (by omega)
    · xs; rw [or_num (c := s.r11 + 4 - 11 - 23) 3 (by omega) (by omega)]
      have H3 : ∀ m D' e', Wrote W s.m m s.ax _ → Has m (s.ax + 3 + s.si) (repB 22 ++ repB (s.r11 + 4 - 11 - 22)) → D' = s.ax + 3 + s.si + 2 → e' = e + s.si + 11 + (s.r11 + 4 - 11) →
          Blk W src _ (N0 + N1) m B D' e' o := fun m D' e' w h h1 h2 =>
        Blk.two E (by decide) (n := s.r11 + 4 - 11) (H1 m w) ⟨by omega, by omega⟩ (by omega) (by omega) q2 ⟨h, fun _ _ => rfl⟩ h1 h2
      refine .jmp ?_
      over _
      refine (H3 _ _ (s.cx + s.r11) ⟨.app (by rw [fuB_1]; dsimp only; refine Has.app ?_ ?_ <;> has) ?_, by same_mem⟩ ?_ (by om) (by omega)).up (by og)
      · dsimp only; past; exact Has.lits (by simp only [fuB_1, List.length_append, bytesOf_length]) rfl (by omega) (by omega)
      · rw [repB_1 (by omega), repB_1 (by omega)]; dsimp only; refine Has.app ?_ ?_ <;> has))
end Minlz.Encode.BetterBook
