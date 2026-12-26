import Minlz.Encode.Better.Each
import Minlz.Encode.Better.Match
/-! The better level: a short copy with its literals in one operation. -/
namespace Minlz.Encode.Better
open Minlz.Asm
set_option Elab.async false
set_option maxHeartbeats 8000000
variable {p : Par} {v : V} {a : Arch} {W : World} [NoBook W] {src : Bytes} {N N0 N1 B d e last : Nat}

/-- A copy of up to 11 bytes from up to 65599 back, with literals, and what is left as a repeat: the end of `match_length_ok`. -/
abbrev Fused2 (v : V) (a : Arch) : Prop := ∀ {p : Par} {W : World} [NoBook W] {src : Bytes} {N0 N1 B d e last o : Nat}
    (E : Env W src v.w (N0 + N1)) (h64 : Fits v W src) (T : Tabs p v N0 N1) (k : Next p v a W src (N0 + N1) d) (s : St)
       (F : Hit v a W src (N0 + N1) B d s e last o) (r8 : s.r8 = e) (si : s.si = s.bx - e) (h1 : 1 ≤ s.si) (h4 : s.si ≤ 4) (near : 64 ≤ o) (far : o < 65600)
       (ax : s.ax + s.si + v.head < s.get (lim a)),
    Run (code p v a) W (Fin W src) ((code p .l a .match_length_ok).drop 11) s
set_option hygiene false in
/-- Its proof, for any one listing. -/
macro "fused2_proof" : tactic => `(tactic| (
  intro p W _ src N0 N1 B d e last o E h64 T k s F r8 si h1 h4 near far ax
  obtain ⟨⟨dx, li, f1, f3, look⟩, H, hB, hd, hx, he, hl, l1, q, ⟨o0, o1, o2⟩, di⟩ := F
  have := E.big
  facts E, H
  have h64' := h64
  have L : le (at' src) (s.dx + s.r8 - W.slo) 4 = le (at' src) e 4 := by congr 1; omega
  replace q : Rpt src (e + s.si) o (4 + s.r11) := q.to (by omega) rfl (Nat.le_refl _)
  dsimp only [V.w, V.top, Fits, V.head, V.back, V.free, V.pad, lim, stop, nxt, St.get] at *
  · uc; xe1; rw [L]; xc; xj c
    · over _
      rw [show s.cx + s.r11 = e + s.si + (s.r11 + 4) by omega]
      refine (H.fu E (by decide) (n := s.r11 + 4) (o := o) h1 h4 (by omega) (by omega) (by omega) near (by omega) far (q.to rfl rfl (by omega))
        ⟨.app (by rw [fuB_1]; dsimp only; refine Has.app ?_ ?_ <;> has) ?_, by same_mem⟩ (by og)).up (by og)
      dsimp only; exact Has.lits (by simp only [fuB_1, List.length_append, bytesOf_length]) rfl (by omega) (by omega)
    · refine .jmp (Rep.call e4 E (by decide) (D := s.ax + 3 + s.si) (n := s.r11 + 4 - 11) (e := e + s.si + 11) (last := o) (B := B) _ rfl ?_
        (.inl NoBook.bks) (by rn) (by omega) (by omega) (by omega) (by omega) ((q.to (n' := 11 + (s.r11 + 4 - 11)) rfl rfl (by omega)).tail rfl) fun u hu H' cx' _ => ?_)
      · refine H.fu E (by decide) (n := 11) (o := o) h1 h4 (by omega) (by omega) (by omega) near (by omega) far (q.first 11 (by omega))
          ⟨.app (by rw [fuB_1]; dsimp only; refine Has.app ?_ ?_ <;> has) ?_, by same_mem⟩ (by og)
        dsimp only; exact Has.lits (by simp only [fuB_1, List.length_append, bytesOf_length]) rfl (by omega) (by omega)
      · renamed at hu
        dsimp only [St.get, rens] at H' cx'
        rw [show e + s.si + 11 + (s.r11 + 4 - 11) = u.cx by omega] at H'
        over u
        exact H'.up (by omega)))
end Minlz.Encode.Better
