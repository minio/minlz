import Minlz.Encode.Better.Each
import Minlz.Encode.BetterBook.Match
/-! The better level with a phrase book: a far copy with its literals in one operation. -/
namespace Minlz.Encode.BetterBook
open Minlz.Asm
open Better (Fits Looks)
set_option Elab.async false
set_option maxHeartbeats 8000000
variable {p : Par} {v : V} {a : Arch} {W : World} {src : Bytes} {N N0 N1 B d e last o : Nat} {K : Nat → List Byte} {f : Bool}

set_option hygiene false in
/-- The end of a Copy3 with literals, whose header is as `e` says. `hg` names the difference of its offset and 65536. -/
macro "with3" e:term : tactic => `(tactic|
  (uc; xs; refine .jmp ?_
   over _
   rw [show s.cx + s.r11 = e + s.si + (s.r11 + 4) by omega]
   refine (H.c3 E (by decide) (k := s.si) (n := s.r11 + 4) (o := o) (by omega) (by omega) (by omega) (by omega) (by omega) o2 (q.to rfl rfl (by omega))
     ⟨.app (by rw [← hg, $e:term]; try dsimp only; (repeat' refine Has.app ?_ ?_) <;> has) ?_, by same_mem⟩
     (by rw [← hg, $e:term] <;> simp only [bytesOf_length, List.length_append] <;> om)).up (by og)
   try dsimp only
   exact Has.lits (by rw [← hg, $e:term] <;> simp only [bytesOf_length, List.length_append]) rfl (by omega) (by omega)))
/-- A copy from 65600 or more back, with up to 3 literals. -/
abbrev Fused3 (v : V) (a : Arch) : Prop := ∀ {p : Par} {W : World} {src : Bytes} {N0 N1 B d e last o : Nat} {K : Nat → List Byte} {f : Bool}
    (c : Ctx p v a W src K N0 N1 d f) (hv : v ≠ .s) (s : St) (F : Hit v f W src (N0 + N1) B d s e last o o) (f2 : s.f2 = e) (r8 : s.r8 = e) (si : s.si = s.bx - e)
       (h1 : 1 ≤ s.si) (far : 65600 ≤ o) (ax : s.ax + s.si + v.head < s.f0),
    Runs p v a W src K .match_emit_copy3 s
set_option hygiene false in
/-- Its proof, for any one listing. -/
macro "fused3_proof" : tactic => `(tactic| (
  intro p W src N0 N1 B d e last o K f c hv s F f2 r8 si h1 far ax
  have F' := F
  obtain ⟨⟨dx, li, f1, f3, look, g1⟩, H, hB, hd, hx, he, hl, l1, q, ⟨o0, o1, o2⟩, di⟩ := F
  have E := c.E
  have := E.big
  facts E, H
  have h64' := c.h64
  have L : le (at' src) (s.dx + s.f2 - W.slo) 4 = le (at' src) e 4 := by congr 1; omega
  replace q : Rpt src (e + s.si) o (4 + s.r11) := q.to (by omega) rfl (Nat.le_refl _)
  first | exact absurd rfl hv | skip
  all_goals dsimp only [Better.V.w, Better.V.top, Fits, Better.V.head, Better.V.back, Better.V.free, Better.V.pad, St.get] at *
  all_goals
    uc; xs; xj c0
    · exact lits c _ (e := e) (last := last) (o := o) (B := B) ⟨⟨by og, by og, by og, by og, look.of (by om), g1⟩, by exact H, by og, by og, by og, by og, by og, by og, F'.q, by og, by og⟩ (by og) (by og) (by og) (by og)
    xe1; xe1; rw [L]
    xf hg; replace hg := hg.trans di; xj c4
    · uc; xs; rw [or_add (by omega) (by omega) (by omega)]; refine .jmp ?_
      with3 (c3B_1 (by omega))
    xs; xj c1
    · uc; xs; refine .jmp ?_
      with3 (c3B_2 (by omega) (by omega))
    xs; xj c2
    · uc; xs; refine .jmp ?_
      with3 (c3B_3 (by omega) (by omega))
    · xs; refine .jmp ?_
      with3 (c3B_4 (by omega))))
end Minlz.Encode.BetterBook
