import Minlz.Encode.Level
import Minlz.Encode.Fast.Code
/-! The fastest level: what the main loop keeps, the end of the block, and repeats. -/
namespace Minlz.Encode.Fast
open Minlz.Asm
set_option maxHeartbeats 2000000
variable {p : Par} {v : V} {a : Arch} {W : World} [NoBook W] {src : Bytes} {N B d e last : Nat}

/-- How many bytes an entry of the table has, how long a source can be, and how long the header of literals. -/
@[reducible] def V.w : V → Nat | .s => 2 | _ => 4
@[reducible] def V.top : V → Nat | .s => 65536 | .b => 196608 | .l => 2097152 | .x => 8519680
@[reducible, rens] def V.head : V → Nat | .s | .b => 3 | _ => 4
/-- Whether a source can be longer than the furthest offset. -/
@[reducible] def V.far : V → Bool | .x => true | _ => false
/-- Where the offset is that `emitCopy` gets. -/
@[reducible, rens] def V.off : V → Arch → R | .b, _ => .si | _, .amd64 => .si | _, .arm64 => .f4
/-- How many tables of a dictionary an encoder uses. The one that does is only for blocks with a dictionary. -/
@[reducible] def V.dict : V → Nat | .b => 1 | _ => 0
/-- What an encoder takes. With a dictionary, the block has a limit of its own. -/
@[reducible] def Fits (v : V) (W : World) (src : Bytes) : Prop := match v with
  | .b => src.length ≤ 196608 ∧ blen W src ≤ 65536 ∧ 1 ≤ W.args 8
  | _ => src.length ≤ v.top
/-- What the block of such an encoder can have at most. -/
@[reducible] def V.most : V → Nat | .b => 65536 | v => v.top
theorem Fits.of {W : World} {src : Bytes} (h : src.length ≤ v.top) (h' : blen W src ≤ v.most) (d : Tables W v.dict) : Fits v W src := by
  cases v
  case b => exact ⟨h, h', d.1.log.1⟩
  all_goals exact h
theorem V.w_pos : 0 < v.w := by cases v <;> decide

/-- Where the encoder gives up, and how far behind that it may be when it notices. -/
def cap (W : World) (src : Bytes) : Nat := blen W src - 17 - blen W src / 8
abbrev Runs (p : Par) (v : V) (a : Arch) (W : World) (src : Bytes) (l : Lab) (s : St) : Prop := Run (code p v a) W (Fin W src) (code p v a l) s
abbrev Next (p : Par) (v : V) (a : Arch) (W : World) (src : Bytes) (N d : Nat) : Prop :=
  Encode.Next (code p v a) .search_loop .match_nolit_emitcopy_end (cap W src) 7 v.w (Shift W) (Fin W src) W src N d

theorem remainder (E : Env W src v.w N) (h33 : 18 < blen W src) (h64 : Fits v W src) (s : St) (R : Reg (cap W src) (Shift W) W src s last) (f2 : s.f2 = e)
    (H : Blk W src v.w N s.m B s.cx e last) (cx : s.cx ≤ s.f0 + 7) : Runs p v a W src .emit_remainder s := by
  obtain ⟨ax, bx, f0, f1, f3, look⟩ := R
  have hc : cap W src = blen W src - 17 - blen W src / 8 := rfl
  facts E, H
  have h64' := h64; cases v <;> cases a <;> (try dsimp only [V.w, V.top, Fits] at *) <;>
  rest_ok e7

/-- A repeat was found one byte ahead, the literals before it are written, and it goes on for at least 4 bytes. -/
theorem repeat_ext (E : Env W src v.w N) (k : Next p v a W src N d) (s : St) (R : Reg (cap W src) (Shift W) W src s last)
    (H : Blk W src v.w N s.m B s.cx (s.dx + 1) last) (hB : B ≤ s.dx + 2) (hd : d ≤ s.dx) (di : s.di = s.dx + 1) (hl : last ≤ s.dx)
    (h5 : s.dx + 5 ≤ src.length) (q : Rpt src (s.dx + 1) last 4) (cx : s.cx < s.f0) : Runs p v a W src .repeat_emit_lits_end s := by
  obtain ⟨ax, bx, f0, f1, f3, look⟩ := R
  have hc : cap W src = blen W src - 17 - blen W src / 8 := rfl
  facts E, H
  cases v <;> cases a <;> (try dsimp only [V.w, V.top, Fits] at *) <;>
  · uc; xs
    refine .jmp (MatchLen.call e1 E (s.dx + 5) (s.dx + 5 - last) last (src.length - (s.dx + 5)) _ (by exact H) (by rn) (by rn) (by rn) (by omega) (by omega)
      fun u hu hm q' hq _ _ => ?_)
    renamed at hu
    dsimp only [St.get, rens] at q' hq
    rw [show s.dx + 5 = s.dx + 1 + 4 by omega] at q'
    have q := q.app q'
    dsimp only at hm
    rw [← hm] at H
    uc; xs
    refine .jmp (Rep.call e2 E (by decide) (D := u.cx) (n := 4 + u.r11) (e := s.dx + 1) (last := last) _ rfl (by (try dsimp only); rw [show u.cx = s.cx by omega]; exact H) (.inl NoBook.bks) (by rn) (by om) (by om) (by om)
      (by om) q fun v hv H' cx' _ => ?_)
    renamed at hv
    dsimp only [St.get, rens] at H' cx'
    uc; xs
    refine .jmp (k.search _ _ last ⟨⟨by om, by om, by om, by om, by om, look.of (by om)⟩, rfl, ?_, ⟨by om, by om, by om⟩, by om⟩ (by om))
    dsimp only
    rw [show s.dx + 1 + (4 + u.r11) = v.dx by omega] at H'
    exact H'.up (by omega)
end Minlz.Encode.Fast
