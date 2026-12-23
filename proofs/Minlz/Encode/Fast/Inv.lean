import Minlz.Encode.Level
import Minlz.Encode.Fast.Code
/-! The fastest level: what the main loop keeps, the end of the block, and repeats. -/
namespace Minlz.Encode.Fast
open Minlz.Asm
open Minlz.Decode (Bytes)
set_option maxHeartbeats 2000000
variable {p : Par} {v : V} {a : Arch} {W : World} {src : Bytes} {N B d e last : Nat}

/-- How many bytes an entry of the table has, how long a source can be, and how long the header of literals. -/
@[reducible] def V.w : V → Nat | .s => 2 | _ => 4
@[reducible] def V.top : V → Nat | .s => 65536 | .l => 2097152 | .x => 8388608
@[reducible] def V.head : V → Nat | .s => 3 | _ => 4
/-- Whether a source can be longer than the furthest offset. -/
@[reducible] def V.far : V → Bool | .x => true | _ => false
theorem V.w_pos : 0 < v.w := by cases v <;> decide

theorem e0 : Emb (Lit.code (c0.sh v) a) (code p v a) c0.to (c0.ren v a) .exit := by cases v <;> cases a <;> emb
theorem e1 : Emb (MatchLen.code a) (code p v a) c1.to (c1.ren v a) .exit := by cases v <;> cases a <;> emb
theorem e2 : Emb (Rep.code a) (code p v a) c2.to (c2.ren v a) .exit := by cases v <;> cases a <;> emb
theorem e3 : Emb (MatchLen.code a) (code p v a) c3.to (c3.ren v a) .exit := by cases v <;> cases a <;> emb
theorem e4 : Emb (Lit.code (c4.sh v) a) (code p v a) c4.to (c4.ren v a) .exit := by cases v <;> cases a <;> emb
theorem e5 : Emb (Copy.code (c5.sh v) a) (code p v a) c5.to (c5.ren v a) .exit := by cases v <;> cases a <;> emb
theorem e6 : Emb (MatchLen.code a) (code p v a) c6.to (c6.ren v a) .exit := by cases v <;> cases a <;> emb
theorem e7 : Emb (LitEnd.code (c7.sh v) a) (code p v a) c7.to (c7.ren v a) .exit := by cases v <;> cases a <;> emb

/-- Where the encoder gives up, and how far behind that it may be when it notices. -/
def cap (src : Bytes) : Nat := src.length - 17 - src.length / 8
abbrev Runs (p : Par) (v : V) (a : Arch) (W : World) (src : Bytes) (l : Lab) (s : St) : Prop := Run (code p v a) W (Fin W src) (code p v a l) s
abbrev Next (p : Par) (v : V) (a : Arch) (W : World) (src : Bytes) (N d : Nat) : Prop :=
  Encode.Next (code p v a) .search_loop .match_nolit_emitcopy_end (cap src) 7 v.w W src N d

/-- An operand of a copied routine, by the name that the copy has for it. -/
macro "rn" : tactic => `(tactic| ((try dsimp only [V.head, c0.ren, c1.ren, c2.ren, c3.ren, c4.ren, c5.ren, c6.ren, c7.ren, c0.sh, c4.sh, c5.sh, c7.sh, Lit.base, LitEnd.base, LitEnd.num, Copy.off, St.get]); omega))

theorem remainder (E : Env W src v.w N) (h33 : 32 < src.length) (h64 : src.length ≤ v.top) (s : St) (R : Reg (cap src) W src s last) (f2 : s.f2 = e)
    (H : Blk W src v.w N s.m B s.cx e last) (cx : s.cx ≤ s.f0 + 7) : Runs p v a W src .emit_remainder s := by
  obtain ⟨ax, bx, f0, f1, f3⟩ := R
  have hc : cap src = src.length - 17 - src.length / 8 := rfl
  facts E, H
  have h64' := h64; cases v <;> cases a <;> (try dsimp only [V.w, V.top] at *) <;>
  · uc; xs; xj c
    · obtain rfl : e = src.length := by omega
      uc; xs
      exact .ret (Blk.fin H (by omega) (by omega) (by om))
    xs; xj c1
    · refine LitEnd.at e7 rfl E (by decide) (src.length - e) _ _ (by exact H) (by rn) (by rn) (by omega) (by head_fits) (by om) (by om) fun u _ H' hu => ?_
      dsimp only at H' hu
      rw [show e + (src.length - e) = src.length by omega] at H'
      have := H'.lo
      uc; xs
      exact .ret (Blk.fin H' (by omega) (by omega) (by om))
    · xs; exact .ret (.inl rfl)

/-- A repeat was found one byte ahead, the literals before it are written, and it goes on for at least 4 bytes. -/
theorem repeat_ext (E : Env W src v.w N) (k : Next p v a W src N d) (s : St) (R : Reg (cap src) W src s last)
    (H : Blk W src v.w N s.m B s.cx (s.dx + 1) last) (hB : B ≤ s.dx + 2) (hd : d ≤ s.dx) (di : s.di = s.dx + 1) (hl : last ≤ s.dx)
    (h5 : s.dx + 5 ≤ src.length) (q : Rpt src (s.dx + 1) last 4) (cx : s.cx < s.f0) : Runs p v a W src .repeat_emit_lits_end s := by
  obtain ⟨ax, bx, f0, f1, f3⟩ := R
  have hc : cap src = src.length - 17 - src.length / 8 := rfl
  facts E, H
  cases v <;> cases a <;> (try dsimp only [V.w, V.top] at *) <;>
  · uc; xs
    refine .jmp (MatchLen.call e1 E (s.dx + 5) (s.dx + 5 - last) last (src.length - (s.dx + 5)) _ (by exact H) (by rn) (by rn) (by rn) (by omega) (by omega)
      fun u hu hm q' hq _ => ?_)
    simp only [List.map, Same, St.get, c1.ren, and_true] at hu
    dsimp only [St.get, c1.ren] at q' hq
    rw [show s.dx + 5 = s.dx + 1 + 4 by omega] at q'
    have q := q.app q'
    dsimp only at hm
    rw [← hm] at H
    uc; xs
    refine .jmp (Rep.call e2 E (by decide) (D := u.cx) (n := 4 + u.r11) (e := s.dx + 1) (last := last) _ rfl (by (try dsimp only); rw [show u.cx = s.cx by omega]; exact H) (by rn) (by om) (by om) (by om)
      (by om) q fun v hv H' cx' => ?_)
    simp only [List.map, Same, St.get, c2.ren, and_true] at hv
    dsimp only [St.get, c2.ren] at H' cx'
    uc; xs
    refine .jmp (k.search _ _ last ⟨⟨by om, by om, by om, by om, by om⟩, rfl, ?_, ⟨by om, by om, by om⟩, by om⟩ (by om))
    dsimp only
    rw [show s.dx + 1 + (4 + u.r11) = v.dx by omega] at H'
    exact H'.up (by omega)
end Minlz.Encode.Fast
