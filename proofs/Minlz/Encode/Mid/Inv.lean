import Minlz.Encode.Level
import Minlz.Encode.Fused
import Minlz.Encode.Mid.Code
/-! The middle level: the end of the block, and the loops that extend a match backwards. -/
namespace Minlz.Encode.Mid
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
theorem e4 : Emb (Rep.code a) (code p v a) c4.to (c4.ren v a) .exit := by cases v <;> cases a <;> emb
theorem e5 : Emb (Lit.code (c5.sh v) a) (code p v a) c5.to (c5.ren v a) .exit := by cases v <;> cases a <;> emb
theorem e6 : Emb (Copy.code (c6.sh v) a) (code p v a) c6.to (c6.ren v a) .exit := by cases v <;> cases a <;> emb
theorem e7 : Emb (MatchLen.code a) (code p v a) c7.to (c7.ren v a) .exit := by cases v <;> cases a <;> emb
theorem e8 : Emb (LitEnd.code (c8.sh v) a) (code p v a) c8.to (c8.ren v a) .exit := by cases v <;> cases a <;> emb

/-- Where the encoder gives up. -/
def cap (src : Bytes) : Nat := src.length - 17 - src.length / 32
abbrev Runs (p : Par) (v : V) (a : Arch) (W : World) (src : Bytes) (l : Lab) (s : St) : Prop := Run (code p v a) W (Fin W src) (code p v a l) s
abbrev Next (p : Par) (v : V) (a : Arch) (W : World) (src : Bytes) (N d : Nat) : Prop :=
  Encode.Next (code p v a) .search_loop .match_nolit_emitcopy_end (cap src) 9 v.w W src N d

/-- An operand of a copied routine, by the name that the copy has for it. -/
macro "rn" : tactic => `(tactic| ((try dsimp only [V.head, c0.ren, c1.ren, c2.ren, c3.ren, c4.ren, c5.ren, c6.ren, c7.ren, c8.ren, c0.sh, c5.sh, c6.sh, c8.sh, Lit.base, LitEnd.base, LitEnd.num, Copy.off, St.get]); omega))

theorem remainder (E : Env W src v.w N) (h64 : src.length ≤ v.top) (s : St) (R : Reg (cap src) W src s last) (f2 : s.f2 = e)
    (H : Blk W src v.w N s.m B s.cx e last) (cx : s.cx ≤ s.f0 + 9) : Runs p v a W src .emit_remainder s := by
  obtain ⟨ax, bx, f0, f1, f3⟩ := R
  have hc : cap src = src.length - 17 - src.length / 32 := rfl
  have := E.big
  facts E, H
  have h64' := h64; cases v <;> cases a <;> (try dsimp only [V.w, V.top] at *) <;>
  · uc; xs; xj c
    · obtain rfl : e = src.length := by omega
      uc; xs
      exact .ret (Blk.fin H (by omega) (by omega) (by om))
    xs; xj c1
    · refine LitEnd.at e8 rfl E (by decide) (src.length - e) _ _ (by exact H) (by rn) (by rn) (by omega) (by head_fits) (by om) (by om) fun u _ H' hu => ?_
      dsimp only at H' hu
      rw [show e + (src.length - e) = src.length by omega] at H'
      have := H'.lo
      uc; xs
      exact .ret (Blk.fin H' (by omega) (by omega) (by om))
    · xs; exact .ret (.inl rfl)

/-! ### Backwards -/
abbrev kept : List R := [.ax, .bx, .cx, .dx, .f0, .f1, .f2, .f3, .f4]
/-- A repeat is extended backwards at `di`, up to the first byte not yet written. -/
theorem back1 (E : Env W src v.w N) (s : St) (H : Blk W src v.w N s.m B D e last) (bx : s.bx = W.slo) (f2 : s.f2 = e) (si : a = .amd64 → s.si = e)
    (r8 : s.r8 + last = s.di) (r0 : 0 < s.r8) (le : e ≤ s.di) {X : Nat} (hX : s.di ≤ X ∧ X ≤ src.length) (q : Rpt src s.di last (X - s.di))
    (k : ∀ t, Same kept s t → t.m = s.m → e ≤ t.di → t.di ≤ s.di → last ≤ t.di → Rpt src t.di last (X - t.di) → Runs p v a W src .repeat_extend_back_end t) :
    Runs p v a W src .repeat_extend_back_loop s := by
  facts E, H
  generalize hj : s.di = j
  induction j using Nat.strongRecOn generalizing s with
  | _ j ih =>
  cases v <;> cases a <;> (try dsimp only [V.w, V.top] at *) <;>
  · try have si := si rfl
    ext_back s.di
abbrev kept2 : List R := [.ax, .bx, .cx, .f0, .f1, .f2, .f3, .f4]
/-- The same for a match at `dx`, which is `o` behind its candidate `si`. -/
theorem back2 (E : Env W src v.w N) (s : St) (H : Blk W src v.w N s.m B D e last) (bx : s.bx = W.slo) (f2 : s.f2 = e) (di : a = .amd64 → s.di = e) {o : Nat}
    (si : s.si + o = s.dx) (r0 : 0 < s.si) (o0 : 0 < o) (le : e ≤ s.dx) {X : Nat} (hX : s.dx ≤ X ∧ X ≤ src.length) (q : Rpt src s.dx o (X - s.dx))
    (k : ∀ t, Same kept2 s t → t.m = s.m → e ≤ t.dx → t.dx ≤ s.dx → t.si + o = t.dx → Rpt src t.dx o (X - t.dx) → Runs p v a W src .match_extend_back_end t) :
    Runs p v a W src .match_extend_back_loop s := by
  facts E, H
  generalize hj : s.dx = j
  induction j using Nat.strongRecOn generalizing s with
  | _ j ih =>
  cases v <;> cases a <;> (try dsimp only [V.w, V.top] at *) <;>
  · try have di := di rfl
    ext_back s.dx
end Minlz.Encode.Mid
