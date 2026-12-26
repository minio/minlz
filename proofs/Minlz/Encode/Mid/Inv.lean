import Minlz.Encode.Level
import Minlz.Encode.Fused
import Minlz.Encode.Mid.Code
/-! The middle level: the end of the block, and the loops that extend a match backwards. -/
namespace Minlz.Encode.Mid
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
omit [NoBook W] in
theorem Fits.of {W : World} {src : Bytes} (h : src.length ≤ v.top) (h' : blen W src ≤ v.most) (d : Tables W v.dict) : Fits v W src := by
  cases v
  case b => exact ⟨h, h', d.1.log.1⟩
  all_goals exact h
theorem V.w_pos : 0 < v.w := by cases v <;> decide

/-- Where the encoder gives up. -/
def cap (W : World) (src : Bytes) : Nat := blen W src - 17 - blen W src / 32
omit [NoBook W] in
theorem cap_add (h : 16 < blen W src) : cap W src + 17 + blen W src / 32 = blen W src := by unfold cap; omega
abbrev Runs (p : Par) (v : V) (a : Arch) (W : World) (src : Bytes) (l : Lab) (s : St) : Prop := Run (code p v a) W (Fin W src) (code p v a l) s
abbrev Next (p : Par) (v : V) (a : Arch) (W : World) (src : Bytes) (N d : Nat) : Prop :=
  Encode.Next (code p v a) .search_loop .match_nolit_emitcopy_end (cap W src) 9 v.w (Shift W) (Fin W src) W src N d

theorem remainder (E : Env W src v.w N) (h64 : Fits v W src) (s : St) (R : Reg (cap W src) (Shift W) W src s last) (f2 : s.f2 = e)
    (H : Blk W src v.w N s.m B s.cx e last) (cx : s.cx ≤ s.f0 + 9) : Runs p v a W src .emit_remainder s := by
  obtain ⟨ax, bx, f0, f1, f3, look⟩ := R
  have hc := cap_add E.big
  have := E.big
  facts E, H
  have h64' := h64; cases v <;> cases a <;> (try dsimp only [V.w, V.top, Fits] at *) <;>
  rest_ok e8

/-! ### Backwards -/
abbrev kept : List R := [.ax, .bx, .cx, .dx, .f0, .f1, .f2, .f3, .f4, .g 0]
/-- A repeat is extended backwards at `di`, up to the first byte not yet written. -/
theorem back1 (E : Env W src v.w N) (s : St) (H : Blk W src v.w N s.m B D e last) (bx : s.bx = W.slo) (f2 : s.f2 = e) (si : a = .amd64 → s.si = e)
    (r8 : s.r8 + last = s.di) (r0 : 0 < s.r8) (le : e ≤ s.di) {X : Nat} (hX : s.di ≤ X ∧ X ≤ src.length) (q : Rpt src s.di last (X - s.di))
    (k : ∀ t, Same kept s t → t.m = s.m → e ≤ t.di → t.di ≤ s.di → last ≤ t.di → Rpt src t.di last (X - t.di) → Runs p v a W src .repeat_extend_back_end t) :
    Runs p v a W src .repeat_extend_back_loop s := by
  facts E, H
  generalize hj : s.di = j
  induction j using Nat.strongRecOn generalizing s with
  | _ j ih =>
  cases v <;> cases a <;> (try dsimp only [V.w, V.top, Fits] at *) <;>
  · try have si := si rfl
    ext_back s.di
abbrev kept2 : List R := [.ax, .bx, .cx, .f0, .f1, .f2, .f3, .f4, .g 0]
/-- The same for a match at `dx`, which is `o` behind its candidate `si`. -/
theorem back2 (E : Env W src v.w N) (s : St) (H : Blk W src v.w N s.m B D e last) (bx : s.bx = W.slo) (f2 : s.f2 = e) (di : a = .amd64 → s.di = e) {o : Nat}
    (si : s.si + o = s.dx) (r0 : 0 < s.si) (o0 : 0 < o) (le : e ≤ s.dx) {X : Nat} (hX : s.dx ≤ X ∧ X ≤ src.length) (q : Rpt src s.dx o (X - s.dx))
    (k : ∀ t, Same kept2 s t → t.m = s.m → e ≤ t.dx → t.dx ≤ s.dx → t.si + o = t.dx → Rpt src t.dx o (X - t.dx) → Runs p v a W src .match_extend_back_end t) :
    Runs p v a W src .match_extend_back_loop s := by
  facts E, H
  generalize hj : s.dx = j
  induction j using Nat.strongRecOn generalizing s with
  | _ j ih =>
  cases v <;> cases a <;> (try dsimp only [V.w, V.top, Fits] at *) <;>
  · try have di := di rfl
    ext_back s.dx
end Minlz.Encode.Mid
