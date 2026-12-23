import Minlz.Simd.Env
import Minlz.Simd.AMD64.Code
/-! The AVX2 loops of SIMD blocks: the parts that all of them have, and the registers. -/
namespace Minlz.Simd.AMD64
open Minlz.Asm
set_option maxHeartbeats 1000000
set_option linter.unusedSimpArgs false

/-- The registers between two parts of an operation: `d` is where its token is, and `p` how far the streams are read. -/
structure Regs (W : World) (A : Adrs) (N : Nat) (d : Nat) (p : Pos) (s : St) : Prop where
  ax : s.ax = W.lo
  cx : s.cx = A.lit + p.lit
  dx : s.dx = A.tok + d
  bx : s.bx = A.ll + p.ll
  si : s.si = A.sym + p.sym
  di : s.di = A.raw
  r8 : s.r8 = A.tok + N
  r9 : s.r9 = p.last
  r10 : s.r10 = p.len
  r11 : s.r11 = p.bit
  rt : s.rt = A.esc + p.esc

/-- The two tables: `simdOffTab`, whose symbol 0 is never asked for, and `simdPatternTab`, whose rows have for each of 32 bytes the byte that it copies. -/
structure Tabs (W : World) (m0 : Nat → Byte) : Prop where
  off : ∀ s, s < 256 → W.ro (W.glob 0 + 4 * s) 4
  offv : ∀ s, 1 ≤ s → s ≤ 175 → le m0 (W.glob 0 + 4 * s) 4 = symBase s + symBits s * 16777216
  pat : ∀ r, r ≤ 32 → W.ro (W.glob 1 + 32 * r) 32
  patv : ∀ r j, r ≤ 32 → j < 32 → (m0 (W.glob 1 + 32 * r + j)).toNat = 128 ∧ j = ix r j ∨
    (m0 (W.glob 1 + 32 * r + j)).toNat < 16 ∧ (m0 (W.glob 1 + 32 * r + j)).toNat = ix r j

/-- One load, from another buffer than `dst`. -/
macro "xr" h:term : tactic => `(tactic|
  (refine Run.i (by dsimp only [ok, Rd, St.set, St.get, St.setx, St.getx, St.src, St.fl, St.idx, Sc.mul, St.ea]; nw; exact Or.inr (Or.inr $h)) ?_
   dsimp only [next, St.set, St.get, St.setx, St.getx, St.src, St.fl, St.idx, Sc.mul, St.ea, Sz.opd, Sz.res, World.arg]
   nw))

abbrev L := List (Ln Lab)
/-- The code for the number of literals, to `r13`. -/
def lenI : L := [.i (.ld 1 .r13 ⟨.bx, none, 0, 0, .x1⟩), .i (.mov .q .r14 (.r .r12)), .i (.shr .q .r14 .r14 1), .i (.lows .q .r14 .r14 1),
  .i (.add .q .bx .bx (.r .r14)), .i (.neg .r14 .r14), .i (.and .q .r13 .r13 .r14)]
/-- Over the literals, whose number is in `r13`. -/
def addI : L := [.i (.add .q .r10 .r10 (.r .r13)), .i (.add .q .cx .cx (.r .r13))]
/-- The offset, to `r9` and `r13`. -/
def offI : L := [.i (.ld 1 .r13 ⟨.si, none, 0, 0, .x1⟩), .i (.glob .r14 0), .i (.ld 4 .r13 ⟨.r14, some .r13, 0, 0, .x4⟩), .i (.mov .q .r14 (.r .r12)),
  .i (.lows .q .r14 .r14 1), .i (.xori .r14 .r14 1), .i (.add .q .si .si (.r .r14)), .i (.mov .q .r15 (.r .r11)), .i (.shr .q .r15 .r15 3),
  .i (.ld 8 .r15 ⟨.di, some .r15, 0, 0, .x1⟩), .i (.mov .q .bp (.r .r11)), .i (.lows .q .bp .bp 3), .i (.shrv .r15 .r15 .bp),
  .i (.mov .d .bp (.r .r13)), .i (.shr .d .bp .bp 24), .i (.bzhi .r15 .r15 .bp), .i (.lows .d .r13 .r13 24), .i (.add .q .r13 .r13 (.r .r15)),
  .i (.neg .r14 .r14), .i (.and .q .bp .bp .r14), .i (.add .q .r11 .r11 (.r .bp)), .i (.tst .q .r14), .i (.csel .ne .q .r9 .r13 .r9),
  .i (.mov .q .r13 (.r .r9))]
/-- To the match, with the offset in `r13`. -/
def endI (flat : Bool) : L := if flat then [.i (.shr .q .r12 .r12 2), .i (.cmp .q .r13 (.r .r12)), .jcc .b .raise, .jmp .raised]
  else [.i (.cmp .q .r13 (.r .r10)), .jcc .a .clamp, .jmp .clamped]
/-- What follows `lenI`. -/
def finI (flat esc : Bool) : L := if esc then [.i (.cmp .q .r13 (.i 33)), .jcc .e .litlong, .jmp .litback] else addI ++ (offI ++ endI flat)
/-- What follows the first literals. -/
def litI (flat esc : Bool) : L := .i (.sty ⟨.ax, some .r10, 0, 0, .x1⟩ .x0) :: (lenI ++ finI flat esc)
theorem litback_eq (f d) : code f d true .litback = addI ++ (offI ++ endI f) := by cases f <;> cases d <;> rfl
theorem loop_plain (f e) : code f false e .loop = .i (.ld 1 .r12 ⟨.dx, none, 0, 0, .x1⟩) :: .i (.ldy .x0 ⟨.cx, none, 0, 0, .x1⟩) :: litI f e := by
  cases f <;> cases e <;> rfl
/-- With literals that are differences: the offset of what they are added to. -/
theorem loop_delta (e) : code false true e .loop = [.i (.ld 1 .r12 ⟨.dx, none, 0, 0, .x1⟩), .i (.ldy .x0 ⟨.cx, none, 0, 0, .x1⟩), .i (.mov .q .r13 (.r .r9)),
    .i (.cmp .q .r13 (.r .r10)), .i (.csel .a .q .r13 .r10 .r13), .i (.mov .q .r14 (.r .r10)), .i (.subs .r14 .r14 (.r .r13)), .i (.cmp .q .r13 (.i 32)),
    .jcc .b .dpattern, .i (.ldy .x1 ⟨.ax, some .r14, 0, 0, .x1⟩), .jmp .dadd] := by cases e <;> rfl
theorem dadd_eq (e) : code false true e .dadd = .i (.vadd .x0 .x0 .x1) :: litI false e := by cases e <;> rfl
theorem loop_flat_delta (e) : code true true e .loop = [.i (.ld 1 .r12 ⟨.dx, none, 0, 0, .x1⟩), .i (.ldy .x0 ⟨.cx, none, 0, 0, .x1⟩), .i (.mov .q .r13 (.r .r9)),
    .i (.mov .d .r14 (.i 32)), .i (.cmp .q .r13 (.r .r14)), .i (.csel .b .q .r13 .r14 .r13),
    .i (.cmp .q .r13 (.r .r10)), .i (.csel .a .q .r13 .r10 .r13), .i (.mov .q .r14 (.r .r10)), .i (.subs .r14 .r14 (.r .r13)),
    .i (.ldy .x1 ⟨.ax, some .r14, 0, 0, .x1⟩), .i (.vadd .x0 .x0 .x1)] ++ litI true e := by cases e <;> rfl

theorem and_ones {x : Nat} (h : x < W64) : x &&& 18446744073709551615 = x := by
  rw [show (18446744073709551615 : Nat) = 2 ^ 64 - 1 from rfl, Nat.and_two_pow_sub_one_eq_mod]; exact Nat.mod_eq_of_lt h
theorem neg_and {x b : Nat} (h : x < W64) (hb : b = 0 ∨ b = 1) : x &&& ((((0 : Nat) : Int) - (b : Nat)) % W64).toNat = if b = 1 then x else 0 := by
  rcases hb with rfl | rfl
  · simp
  · exact and_ones h

variable {W : World} {A : Adrs} {N : Nat} {F : Pos} {m0 : Nat → Byte} {Q : St → Prop} {c' : L} {f d e : Bool} {c : Chunk}

theorem len_ok {k t : Nat} {p : Pos} {s : St} (E : Env W A N F) (H : A.Has m0 c) (C : Cur c N F k p) (ht : (c.tok k).toNat = t) (h12 : s.r12 = t)
    (hs : s.bx = A.ll + p.ll) (K : Kept W m0 s.m)
    (g : ∀ a b x z cf l, a = llc c t p → b = A.ll + (p.ll + t / 2 % 2) → Run (code f d e) W Q c' { s with r13 := a, bx := b, r14 := x, zf := z, cf := cf, lf := l }) :
    Run (code f d e) W Q (lenI ++ c') s := by
  have t256 : t < 256 := ht ▸ (c.tok k).isLt
  have l1 := C.le.ll; simp only [adv, ht] at l1
  have r := E.ll (A.ll + p.ll) 1 (by omega) (by omega)
  have b := E.bnd r (by decide)
  unfold lenI; simp only [List.cons_append, List.nil_append]
  xr (by rw [hs]; exact r)
  have v : le s.m s.bx 1 = (c.ll p.ll).toNat := by rw [hs, E.le K r, le_one, H.ll]
  have := (c.ll p.ll).isLt
  rw [v]
  xs
  refine g _ _ _ _ _ _ ?_ ?_
  · rw [neg_and (by omega) (by omega)]; unfold llc; rw [h12]
  · omega

/-- `addI` and `offI`, from the position after the literals but for their number, which is in `r13`. -/
theorem off_ok {k t : Nat} {p : Pos} {s : St} (E : Env W A N F) (H : A.Has m0 c) (T : Tabs W m0) (C : Cur c N F k p) (ht : (c.tok k).toNat = t) (h12 : s.r12 = t)
    (R : Regs W A N k { litd c t p with lit := p.lit, len := p.len } s) (h13 : s.r13 = (litLen c t p).1) (K : Kept W m0 s.m)
    (_ : p.last < W64)
    (g : ∀ u : St, Regs W A N k (offd c t p) u → u.r12 = t → u.r13 = offset c t p → u.m = s.m → Run (code f d e) W Q c' u) :
    Run (code f d e) W Q (addI ++ (offI ++ c')) s := by
  obtain ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt⟩ := R
  dsimp only [litd] at *
  have t256 : t < 256 := ht ▸ (c.tok k).isLt
  have l1 := C.le.sym; have l2 := C.le.bit; have l3 := C.le.lit; have l4 := C.le.len
  simp only [adv, ht] at l1 l2 l3 l4
  have top := E.top; have room := E.room
  have rs : W.ro (A.sym + p.sym) 1 := E.sym _ _ (by omega) (by split at l1 <;> omega)
  have rr : W.ro (A.raw + p.bit / 8) 8 := E.raw _ _ (by omega) (by split at l2 <;> omega)
  have b1 := E.bnd rs (by decide); have b2 := E.bnd rr (by decide)
  have b3 := E.bnd (E.lit (A.lit + F.lit) 1 (by omega) (by omega)) (by decide)
  have vb := (c.sym p.sym).isLt
  have ro := T.off _ vb
  have b4 := E.bnd ro (by decide)
  have vs : le s.m (A.sym + p.sym) 1 = (c.sym p.sym).toNat := by rw [E.le K rs, le_one, H.sym]
  have vr := E.le K rr
  have vo := E.le K ro
  have v32 : le m0 (W.glob 0 + 4 * (c.sym p.sym).toNat) 4 < W32 := le_lt ..
  have v64 : le m0 (A.raw + p.bit / 8) 8 < W64 := le_lt ..
  unfold addI offI; simp only [List.cons_append, List.nil_append]
  xs
  xr (by rw [si]; exact rs)
  rw [show s.si = A.sym + p.sym from si, vs]
  xs
  xr (by rw [show W.glob 0 + (c.sym p.sym).toNat * 4 = W.glob 0 + 4 * (c.sym p.sym).toNat by omega]; exact ro)
  rw [show W.glob 0 + (c.sym p.sym).toNat * 4 = W.glob 0 + 4 * (c.sym p.sym).toNat by omega, vo]
  generalize hv : le m0 (W.glob 0 + 4 * (c.sym p.sym).toNat) 4 = v at *
  xs
  have e11 : s.r11 = p.bit := r11
  xr (by rw [di, e11]; exact rr)
  rw [show s.di + s.r11 / 2 ^ 3 = A.raw + p.bit / 8 by rw [di, e11], vr]
  generalize hw : le m0 (A.raw + p.bit / 8) 8 = w at *
  xs
  have o1 : offset c t p = if t % 2 = 1 then p.last else symBase (c.sym p.sym).toNat + w / 2 ^ (p.bit % 8) % 2 ^ symBits (c.sym p.sym).toNat := by
    unfold offset; split
    · rfl
    · next n =>
      have q := symBase_lt (C.good.sym (by omega)).2
      rw [H.raw, bits_le _ _ _ _ (by omega), hw]
  have n0 : (((0 : Nat) : Int) - (0 : Nat)) % 18446744073709551616 = 0 := by decide
  have n1 : (((0 : Nat) : Int) - (1 : Nat)) % 18446744073709551616 = 18446744073709551615 := by decide
  by_cases o : t % 2 = 1
  · have x : s.r12 % 2 ^^^ 1 = 0 := by rw [h12, o]; rfl
    rw [ite_eq_left o] at o1
    refine g _ ⟨ax, by dsimp only; omega, dx, bx, ?_, di, r8, ?_, by dsimp only; omega, ?_, rt⟩ h12 ?_ rfl <;>
      simp only [offd, litd, adv, x, n0, holds, Int.toNat_zero, Nat.and_zero, Nat.add_zero, ite_eq_left o, decide_true, Option.map_some, Bool.not_true, Option.some.injEq,
        Bool.false_eq_true, ite_false, o1, r9, e11]
    · omega
    · omega
  · have x : s.r12 % 2 ^^^ 1 = 1 := by rw [h12, show t % 2 = 0 by omega]; rfl
    have q := C.good.sym (by rw [ht]; omega)
    have q1 := symBase_lt q.2
    have q2 := Nat.pow_le_pow_right (show 2 > 0 by decide) q1.2
    have hv' := T.offv _ q.1 q.2
    have ev : v / 16777216 = symBits (c.sym p.sym).toNat := by omega
    have eb : v % 16777216 = symBase (c.sym p.sym).toNat := by omega
    have q3 := Nat.mod_lt (w / 2 ^ (p.bit % 8)) (Nat.pow_pos (n := symBits (c.sym p.sym).toNat) (show 0 < 2 by decide))
    rw [ite_eq_right o] at o1 l1 l2
    refine g _ ⟨ax, by dsimp only; omega, dx, bx, ?_, di, r8, ?_, by dsimp only; omega, ?_, rt⟩ h12 ?_ rfl <;>
      simp only [offd, litd, adv, x, n1, holds, ite_eq_right o, Option.map_some, o1, e11, ev, eb, show (18446744073709551615 : Int).toNat = 18446744073709551615 from rfl,
        show p.bit % 8 % 64 = p.bit % 8 by omega, show symBits (c.sym p.sym).toNat % 256 = symBits (c.sym p.sym).toNat by omega,
        show decide ((18446744073709551615 : Nat) = 0) = false from rfl, Bool.not_false, ite_true, and_ones (show symBits (c.sym p.sym).toNat < W64 by omega)] <;> omega
end Minlz.Simd.AMD64
