import Minlz.Encode.Mid.Match
/-! The middle level: copies that take the literals before them along. -/
namespace Minlz.Encode.Mid
open Minlz.Asm
open Minlz.Decode (Bytes)
set_option maxHeartbeats 4000000
variable {p : Par} {v : V} {a : Arch} {W : World} {src : Bytes} {N B d e last : Nat}

/-- A copy of up to 11 bytes from up to 65599 back, with literals, and what is left as a repeat. -/
theorem fused2 (E : Env W src v.w N) (k : Next p v a W src N d) (s : St) {last' : Nat} (F : Fused a v W src N B d s e last last')
    (near : 64 ≤ last) (far : last < 65600) : Run (code p v a) W (Fin W src) (code p .l a .match_emit_copy2lits) s := by
  have G := F
  obtain ⟨⟨ax, bx, f0, f1, f3⟩, f2, H, hB, hd, n4, ⟨k1, k3⟩, hn, hl, q, o1, _, o, lits, l4, cx⟩ := G
  have hc : cap src = src.length - 17 - src.length / 32 := rfl
  have := E.big
  facts E, H
  cases v <;> cases a <;> dsimp only [Copy.off, St.get] at o <;> (try dsimp only [V.w, V.top] at *) <;>
  · uc; xc; xj c
    · refine F.behind E k (by same) (by om) ?_
      refine H.fu E (by decide) (n := s.r11) (o := last) k1 (by omega) (by omega) (by omega) (by omega) near o1 far q
        ⟨.app (by rw [fuB_1]; dsimp only; refine Has.app ?_ ?_ <;> has) ?_, by same_mem⟩ (by om)
      dsimp only; rw [lits]; exact Has.lits (by simp only [fuB_1, List.length_append, bytesOf_length]) rfl (by omega) l4
    · refine .jmp (Rep.call e4 E (by decide) (D := s.cx + 3 + s.r8) (n := s.r11 - 11) (e := e + s.r8 + 11) (last := last) (B := B) _ rfl ?_
        (by rn) (by omega) (by omega) (by omega) (by omega) ((q.to (n' := 11 + (s.r11 - 11)) rfl rfl (by omega)).tail rfl) fun u hu H' cx' => ?_)
      · refine H.fu E (by decide) (n := 11) (o := last) k1 (by omega) (by omega) (by omega) (by omega) near o1 far (q.first 11 (by omega))
          ⟨.app (by rw [fuB_1]; dsimp only; refine Has.app ?_ ?_ <;> has) ?_, by same_mem⟩ (by om)
        dsimp only; rw [lits]; exact Has.lits (by simp only [fuB_1, List.length_append, bytesOf_length]) rfl (by omega) l4
      · simp only [List.map, Same, St.get, c4.ren, and_true] at hu
        dsimp only [St.get, c4.ren] at H' cx'
        rw [show e + s.r8 + 11 + (s.r11 - 11) = e + s.r8 + s.r11 by omega] at H'
        exact F.behind E k (by simp only [Same, St.get, and_true]; and_intros <;> omega) (by omega) H'
set_option hygiene false in
/-- The end of a Copy3 with literals, whose header is as `e` says. `hg` names the difference of its offset and 65536. -/
macro "with3" e:term : tactic => `(tactic|
  (uc; xs
   refine .jmp (F.behind E k (by same) (by om) ?_)
   refine H.c3 E (by decide) (k := s.r8) (n := s.r11) (o := last) k3 n4 (by omega) (by omega) o1 o2 q
     ⟨.app (by rw [← hg, $e:term]; dsimp only; (repeat' refine Has.app ?_ ?_) <;> has) ?_, by same_mem⟩
     (by rw [← hg, $e:term] <;> simp only [bytesOf_length, List.length_append] <;> om)
   dsimp only; rw [lits]
   exact Has.lits (by rw [← hg, $e:term] <;> simp only [bytesOf_length, List.length_append]) rfl (by omega) l4))
/-- A copy from 65600 or more back, with literals: the rest of `match_nolit_end`. -/
theorem fused3 (E : Env W src v.w N) (k : Next p v a W src N d) (s : St) {last' : Nat} (F : Fused a v W src N B d s e last last') (hv : v ≠ .s)
    (far : 65600 ≤ last) : Run (code p v a) W (Fin W src) ((code p .l a .match_nolit_end).drop 15) s := by
  have G := F
  obtain ⟨⟨ax, bx, f0, f1, f3⟩, f2, H, hB, hd, n4, ⟨k1, k3⟩, hn, hl, q, o1, o2, o, lits, l4, cx⟩ := G
  have hc : cap src = src.length - 17 - src.length / 32 := rfl
  have := E.big
  facts E, H
  cases v <;> (first | exact absurd rfl hv | skip) <;> cases a <;> dsimp only [Copy.off, St.get] at o <;> (try dsimp only [V.w, V.top] at *) <;>
  · uc; xf hg; replace hg := hg.trans o; xj c
    · uc; xs; rw [or_add (by omega) (by omega) (by omega)]; refine .jmp ?_
      with3 (c3B_1 (by omega))
    xs; xj c1
    · uc; xs; refine .jmp ?_
      with3 (c3B_2 (by omega) (by omega))
    xs; xj c2
    · uc; xs; refine .jmp ?_
      with3 (c3B_3 (by omega) (by omega))
    · xs; refine .jmp ?_
      with3 (c3B_4 (by omega))
end Minlz.Encode.Mid
