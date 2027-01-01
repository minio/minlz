import Minlz.Simd.AVX512.Copies
/-! The copies of the loops with AVX-512: the literals after the first 32 or 64. -/
namespace Minlz.Simd.AVX512
open Minlz.Asm Minlz.AMD64
set_option maxHeartbeats 1000000
set_option linter.unusedSimpArgs false
variable {q : Par} {m0 m : Nat → Byte} {Q : St → Prop} {p : Pos} {f d mn tk cl : Bool} {e : Esc} {ρ : Bool} {F : Pos} {x o t X w : Nat} {s : St}

/-- `w` bytes are written of the literals of an operation at `p`; `x` is in the register for their number, `o` in the one for the offset, and if `tk`, `t` in the one for the token. -/
structure LitB (d mn tk : Bool) (q : Par) (p : Pos) (m : Nat → Byte) (x o t X w : Nat) (s : St) : Prop where
  R : RgS d mn q p.lit p.len x X s
  lr : s.get (LR d mn) = x
  or : s.get (OR d mn) = o
  mr : tk = true → s.get (MR d) = t
  P : Agb True m s.m (lit q.W q.c p m) (q.W.lo + p.len) q.W.hi (q.W.lo + p.len + w)

/-- After the first 32 literals, nothing is added to them. -/
theorem lit_src (E : Env q.W q.A q.N F) (H : q.A.Has m0 q.c) (k1 : Kept q.W m0 m) {b : Prop} {m' : Nat → Byte} {y o w S D : Nat} (P : Agb b m m' (lit q.W q.c p m) (q.W.lo + p.len) q.W.hi y)
    (ho : 32 ≤ o) (hS : S = q.A.lit + p.lit + o) (hD : D = q.W.lo + p.len + o) (room : p.lit + o + w ≤ F.lit + 64) : ∀ j, j < w → m' (S + j) = lit q.W q.c p m (D + j) := by
  intro j hj
  subst hS hD
  have top := E.top; have r := E.room
  rw [lit_far (by omega), (E.byte (k1.trans (P.1.kept (by omega) (Nat.le_refl _))) (E.lit _ _ (by omega) (by omega)) hj), Nat.add_assoc, Nat.add_assoc, H.lit]
  congr 1; omega

/-! ### With a long length in the stream of escapes -/
@[reducible] def two (a b : Nat → Adr) (c : L) : L := mvI 32 (a 0) (b 0) (mvI 32 (a 32) (b 32) c)
@[reducible] def litloopF (cl : Bool) : L := two (a1 .r12 ·) (a2 .cx .r13 ·)
  [.i (.add .q .r12 .r12 (.i 64)), .i (.add .q .r13 .r13 (.i 64)), .i (.subs .r11 .r11 (.i 64)), .jcc .a (cq cl .litloop), .jmp (cq cl .litback)]
@[reducible] def litlongF (d cl : Bool) : L :=
  [.i (.saved (LR d false)), .i (.ld 1 .r11 (a1 (LR d false))), .i (.inc .q (LR d false)), .i (.result (.r (LR d false))), .i (.lea .q (LR d false) (a1 .r11 33)),
   .i (.lea .q .r12 (a1 .dx 32)), .i (.lea .q .r13 (a1 .di 32))] ++ two (a1 .r12 ·) (a2 .cx .r13 ·)
  [.i (.subs .r11 .r11 (.i 63)), .jcc .be (cq cl .litback), .i (.add .q .r12 .r12 (.i 64)), .i (.add .q .r13 .r13 (.i 64)), .jmp (cq cl .litloop)]
theorem code_litF : ∀ ρ f d cl, code ρ f d .few (cq cl .litlong) = litlongF d cl ∧ code ρ f d .few (cq cl .litloop) = litloopF cl := by
  intro ρ f d cl; cases ρ <;> cases f <;> cases d <;> cases cl <;> exact ⟨rfl, rfl⟩

theorem litlongF_ok (E : Env q.W q.A q.N F) (H : q.A.Has m0 q.c) (k1 : Kept q.W m0 m) (h1 : p.lit + (33 + (q.c.esc p.esc).toNat) ≤ F.lit) (h2 : p.len + (33 + (q.c.esc p.esc).toNat) ≤ F.len)
    (h3 : p.esc < F.esc) (B : LitB d false true q p m 33 o t p.esc 32 s)
    (g : ∀ u, LitB d false true q p m (33 + (q.c.esc p.esc).toNat) o t (p.esc + 1) (33 + (q.c.esc p.esc).toNat) u → Asm.Run (code ρ f d .few) q.W Q (code ρ f d .few (cq cl .litback)) u) :
    Asm.Run (code ρ f d .few) q.W Q (code ρ f d .few (cq cl .litlong)) s := by
  have top := E.top; have room := E.room
  have bl := E.bnd (E.lit (q.A.lit + F.lit) 64 (by omega) (by omega)) (by decide)
  have ge := E.esc (q.A.esc + p.esc) 1 (by omega) (by omega)
  have be := E.bnd ge (by decide)
  have b1 := (q.c.esc p.esc).isLt
  have src := @lit_src q m0 m p F E H k1 True
  generalize hb : (q.c.esc p.esc).toNat = b at *
  have L := rounds (code' := code ρ f d .few) (W := q.W) (Q := Q) (l := cq cl .litloop) (l' := cq cl .litback) (fun j s => LitB d false true q p m (33 + b) o t (p.esc + 1) (96 + 64 * j) s ∧
    (j < b / 64 → s.r11 = b - 63 - 64 * j) ∧ s.r12 = q.A.lit + p.lit + (96 + 64 * j) ∧ s.r13 = p.len + (96 + 64 * j)) (b / 64) (fun j s hj ⟨⟨R, lr, or, mr, P⟩, h11, h12, h13⟩ g => ?_)
    (fun u ⟨⟨R, lr, or, mr, P⟩, _⟩ => g u ⟨R, lr, or, mr, P.to (by omega)⟩)
  rotate_left
  · rw [(code_litF ρ f d cl).2]
    have cx := R.cx
    have h11 := h11 hj
    refine mv_ok (S := q.A.lit + p.lit + (96 + 64 * j)) (D' := q.W.lo + p.len + (96 + 64 * j)) (g := 32) (by ad) (by ad) (by decide) (by decide) (.inr (.inr (E.lit _ _ (by omega) (by omega)))) P (by omega) (by omega) (by omega) (by omega)
      (fun _ _ => src P (by omega) rfl rfl (by omega)) fun m1 y1 P => ?_
    refine mv_ok (S := q.A.lit + p.lit + (128 + 64 * j)) (D' := q.W.lo + p.len + (128 + 64 * j)) (g := 32) (by ad) (by ad) (by decide) (by decide) (.inr (.inr (E.lit _ _ (by omega) (by omega)))) P (by omega) (by omega) (by omega) (by omega)
      (fun _ _ => src P (by omega) rfl rfl (by omega)) fun m2 y2 P => ?_
    x1; x1; x1; xj h
    · rw [ite_eq_left (by omega)] at g
      exact g _ ⟨⟨R.z13.z13, by cases d <;> exact lr, by cases d <;> exact or, by cases d <;> exact mr, P.to (by omega)⟩, fun _ => by og, by og, by og⟩
    · rw [ite_eq_right (by omega)] at g
      exact .jmp (g _ ⟨⟨R.z13.z13, by cases d <;> exact lr, by cases d <;> exact or, by cases d <;> exact mr, P.to (by omega)⟩, fun _ => by og, by og, by og⟩)
  obtain ⟨R, lr, or, mr, P⟩ := B
  rw [(code_litF ρ f d cl).1]
  have ⟨ax, bx, cx, dx, di, ix', si, f4, g0, g2, g3, g4, g5, rt, C, hl, arr, len⟩ := R
  simp only [Bool.false_eq_true, ite_false] at rt
  cases d <;>
  each_goal
    rn
    simp only [List.cons_append, List.nil_append]
    x1
    xr (by rw [rt]; exact ge)
    rw [show s.rt = _ from rt, E.le (k1.trans (P.1.kept (by omega) (Nat.le_refl _))) ge, le_one, H.esc, hb]
    iterate 5 x1
    refine mv_ok (S := q.A.lit + p.lit + 32) (D' := q.W.lo + p.len + 32) (g := 32) (by ad) (by ad) (by decide) (by decide) (.inr (.inr (E.lit _ _ (by omega) (by omega)))) P (by omega) (by omega) (by omega) (by omega)
      (fun _ _ => src P (by omega) rfl rfl (by omega)) fun m1 y1 P => ?_
    refine mv_ok (S := q.A.lit + p.lit + 64) (D' := q.W.lo + p.len + 64) (g := 32) (by ad) (by ad) (by decide) (by decide) (.inr (.inr (E.lit _ _ (by omega) (by omega)))) P (by omega) (by omega) (by omega) (by omega)
      (fun _ _ => src P (by omega) rfl rfl (by omega)) fun m2 y2 P => ?_
    x1; xj h
    · refine g _ ⟨R.z13.z13.to dx di (fun h => by first | (cases h; done) | og) (by (try dsimp only); simp only [Bool.false_eq_true, ite_false]; omega), by og, or, mr, P.to (by omega)⟩
    · x1; x1
      refine .jmp (L (b / 64) 0 _ (by omega) (by omega) ⟨⟨R.z13.z13.to dx di (fun h => by first | (cases h; done) | og) (by (try dsimp only); simp only [Bool.false_eq_true, ite_false]; omega), by og, or, mr, P.to (by omega)⟩,
        fun _ => by og, by og, by og⟩)

/-! ### Where the lengths are known -/
@[reducible] def litloopM (f d cl : Bool) : L := mvI 64 (a1 (SL f d)) (a2 .cx (DL f d))
  [.i (.add .q (SL f d) (SL f d) (.i 64)), .i (.add .q (DL f d) (DL f d) (.i 64)), .i (.dec .q (CL f d)), .jcc .ne (cq cl .litloop), .jmp (cq cl .litback)]
@[reducible] def litlongM (f d cl : Bool) : L :=
  [.i (.lea .q (CL f d) ⟨LR d true, none, 0, 1, .x1⟩), .i (.shr .q (CL f d) (CL f d) 6), .i (.lea .q (SL f d) (a1 .dx 64)), .i (.lea .q (DL f d) (a1 .di 64)), .jmp (cq cl .litloop)]
theorem code_litM : ∀ ρ f d cl, code ρ f d .many (cq cl .litlong) = litlongM f d cl ∧ code ρ f d .many (cq cl .litloop) = litloopM f d cl := by
  intro ρ f d cl; cases ρ <;> cases f <;> cases d <;> cases cl <;> exact ⟨rfl, rfl⟩

theorem litlongM_ok (E : Env q.W q.A q.N F) (H : q.A.Has m0 q.c) (k1 : Kept q.W m0 m) (h1 : p.lit + x ≤ F.lit) (h2 : p.len + x ≤ F.len) (hx : 64 < x) (B : LitB d true (f && d) q p m x o t X 64 s)
    (g : ∀ u, LitB d true (f && d) q p m x o t X x u → Asm.Run (code ρ f d .many) q.W Q (code ρ f d .many (cq cl .litback)) u) :
    Asm.Run (code ρ f d .many) q.W Q (code ρ f d .many (cq cl .litlong)) s := by
  have top := E.top; have room := E.room
  have bl := E.bnd (E.lit (q.A.lit + F.lit) 64 (by omega) (by omega)) (by decide)
  have src := @lit_src q m0 m p F E H k1 True
  have L := rounds (code' := code ρ f d .many) (W := q.W) (Q := Q) (l := cq cl .litloop) (l' := cq cl .litback) (fun j s => LitB d true (f && d) q p m x o t X (64 + 64 * j) s ∧
    s.get (CL f d) = (x - 1) / 64 - j ∧ s.get (SL f d) = q.A.lit + p.lit + (64 + 64 * j) ∧ s.get (DL f d) = p.len + (64 + 64 * j)) ((x - 1) / 64) (fun j s hj ⟨⟨R, lr, or, mr, P⟩, h11, h12, h13⟩ g => ?_)
    (fun u ⟨⟨R, lr, or, mr, P⟩, _⟩ => g u ⟨R, lr, or, mr, P.to (by omega)⟩)
  rotate_left
  · rw [(code_litM ρ f d cl).2]
    have cx := R.cx
    cases f <;> cases d <;>
    each_goal
      rn
      refine mv_ok (S := q.A.lit + p.lit + (64 + 64 * j)) (D' := q.W.lo + p.len + (64 + 64 * j)) (g := 64) (by ad) (by ad) (by decide) (by decide) (.inr (.inr (E.lit _ _ (by omega) (by omega)))) P (by omega) (by omega) (by omega) (by omega)
        (fun _ _ => src P (by omega) rfl rfl (by omega)) fun m1 y1 P => ?_
      x1; x1; x1; xj h
      · rw [ite_eq_left (by omega)] at g
        exact g _ ⟨⟨R.z13, lr, or, by first | exact mr | (intro h; cases h; done), P.to (by omega)⟩, by og, by og, by og⟩
      · rw [ite_eq_right (by omega)] at g
        exact .jmp (g _ ⟨⟨R.z13, lr, or, by first | exact mr | (intro h; cases h; done), P.to (by omega)⟩, by og, by og, by og⟩)
  obtain ⟨R, lr, or, mr, P⟩ := B
  rw [(code_litM ρ f d cl).1]
  have dx := R.dx; have di := R.di
  cases f <;> cases d <;>
  each_goal
    rn
    xs
    exact .jmp (L ((x - 1) / 64) 0 _ (by omega) (by omega) ⟨⟨R, lr, or, by first | exact mr | (intro h; cases h; done), P⟩, by og, by og, by og⟩)
end Minlz.Simd.AVX512
