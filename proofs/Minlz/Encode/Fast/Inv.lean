import Minlz.Encode.Level
import Minlz.Encode.Fast.Code
/-! The fastest level: what the main loop keeps, the end of the block, and repeats. -/
namespace Minlz.Encode.Fast
open Minlz.Asm
set_option maxHeartbeats 2000000
variable {p : Par} {v : V} {a : Arch} {W : World} {src : Bytes} {N B d e last : Nat}

/-- How many bytes an entry of the table has, how long a source can be, and how long the header of literals. -/
@[reducible] def V.w : V → Nat | .s => 2 | _ => 4
@[reducible] def V.top : V → Nat | .s => 65536 | .l => 2097152 | .x => 8519680
@[reducible, rens] def V.head : V → Nat | .s => 3 | _ => 4
/-- Whether a source can be longer than the furthest offset. -/
@[reducible] def V.far : V → Bool | .x => true | _ => false
theorem V.w_pos : 0 < v.w := by cases v <;> decide

/-- Where the encoder gives up, and how far behind that it may be when it notices. -/
def cap (W : World) (src : Bytes) : Nat := blen W src - 17 - blen W src / 8
abbrev Runs (p : Par) (v : V) (a : Arch) (W : World) (src : Bytes) (l : Lab) (s : St) : Prop := Run (code p v a) W (Fin W src) (code p v a l) s
abbrev Next (p : Par) (v : V) (a : Arch) (W : World) (src : Bytes) (N d : Nat) : Prop :=
  Encode.Next (code p v a) .search_loop .match_nolit_emitcopy_end (cap W src) 7 v.w W src N d

theorem remainder (E : Env W src v.w N) (h33 : 32 < blen W src) (h64 : src.length ≤ v.top) (s : St) (R : Reg (cap W src) W src s last) (f2 : s.f2 = e)
    (H : Blk W src v.w N s.m B s.cx e last) (cx : s.cx ≤ s.f0 + 7) : Runs p v a W src .emit_remainder s := by
  obtain ⟨ax, bx, f0, f1, f3⟩ := R
  have hc : cap W src = blen W src - 17 - blen W src / 8 := rfl
  facts E, H
  have h64' := h64; cases v <;> cases a <;> (try dsimp only [V.w, V.top] at *) <;>
  rest_ok e7

/-- A repeat was found one byte ahead, the literals before it are written, and it goes on for at least 4 bytes. -/
theorem repeat_ext (E : Env W src v.w N) (k : Next p v a W src N d) (s : St) (R : Reg (cap W src) W src s last)
    (H : Blk W src v.w N s.m B s.cx (s.dx + 1) last) (hB : B ≤ s.dx + 2) (hd : d ≤ s.dx) (di : s.di = s.dx + 1) (hl : last ≤ s.dx)
    (h5 : s.dx + 5 ≤ src.length) (q : Rpt src (s.dx + 1) last 4) (cx : s.cx < s.f0) : Runs p v a W src .repeat_emit_lits_end s := by
  obtain ⟨ax, bx, f0, f1, f3⟩ := R
  have hc : cap W src = blen W src - 17 - blen W src / 8 := rfl
  facts E, H
  cases v <;> cases a <;> (try dsimp only [V.w, V.top] at *) <;>
  · uc; xs
    refine .jmp (MatchLen.call e1 E (s.dx + 5) (s.dx + 5 - last) last (src.length - (s.dx + 5)) _ (by exact H) (by rn) (by rn) (by rn) (by omega) (by omega)
      fun u hu hm q' hq _ => ?_)
    renamed at hu
    dsimp only [St.get, rens] at q' hq
    rw [show s.dx + 5 = s.dx + 1 + 4 by omega] at q'
    have q := q.app q'
    dsimp only at hm
    rw [← hm] at H
    uc; xs
    refine .jmp (Rep.call e2 E (by decide) (D := u.cx) (n := 4 + u.r11) (e := s.dx + 1) (last := last) _ rfl (by (try dsimp only); rw [show u.cx = s.cx by omega]; exact H) (by rn) (by om) (by om) (by om)
      (by om) q fun v hv H' cx' => ?_)
    renamed at hv
    dsimp only [St.get, rens] at H' cx'
    uc; xs
    refine .jmp (k.search _ _ last ⟨⟨by om, by om, by om, by om, by om⟩, rfl, ?_, ⟨by om, by om, by om⟩, by om⟩ (by om))
    dsimp only
    rw [show s.dx + 1 + (4 + u.r11) = v.dx by omega] at H'
    exact H'.up (by omega)
end Minlz.Encode.Fast
