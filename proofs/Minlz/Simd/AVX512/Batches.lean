import Minlz.Simd.AVX512.Operation
import Minlz.Simd.AMD64.Whole
/-! The loops with AVX-512: batch after batch. -/
namespace Minlz.Simd.AVX512
open Minlz.Asm Minlz.AMD64
set_option maxHeartbeats 1000000
set_option linter.unusedSimpArgs false
variable {m0 m : Nat → Byte} {Q : St → Prop} {p : Pos} {f d cl : Bool} {e : Esc} {ρ : Bool} {F : Pos} {t : Nat} {s : St} {W : World} {A : Adrs} {c : Chunk} {N k n nr : Nat}

/-- A new offset has at most 25 bits. -/
theorem last_small (g : Goods c k n p) (h : p.last < W32) : ∀ i, i ≤ n → (go c k i p).last < W32 := by
  intro i
  induction i with
  | zero => intro _; exact h
  | succ i ih =>
    intro hi
    have := ih (by omega)
    rw [go_snoc]
    show offset _ _ _ < _
    unfold offset; split
    · exact this
    · have g := (g i (by omega)).1.sym (by omega)
      have a := symBase_lt g.2
      have := bits_lt c.raw (go c k i p).bit (symBits (c.sym (go c k i p).sym).toNat)
      have := Nat.pow_le_pow_right (show 2 > 0 by decide) a.2
      omega
theorem pre_ok (E : Env W A N F) (H : A.Has m0 c) (K : Kept W m0 m) (g : Goods c k n p) (le : Le (go c k n p) F) (n64 : n ≤ 64) (h : p.last < W32) (hb : F.bit ≤ 8 * nr) (top : A.raw + nr < 281474976710656)
    (ro : ∀ a, A.raw ≤ a → a < A.raw + nr → W.ro a 1) : Reads c k n p A.raw nr W m := by
  refine ⟨n64, fun i hi => ?_, last_small g h, ?_, top, ro, fun i hi => ?_⟩
  · rw [symOf]; split
    · next x =>
      have g := (g i hi).1.sym (of_decide_eq_true x)
      rw [(go_batch c k p i).2.1] at g; omega
    · omega
  · rw [← (go_batch c k p n).2.2.1]; exact Nat.le_trans le.bit hb
  · rw [H.raw]; exact E.byte (i := 0) K (ro (A.raw + i) (by omega) (by omega)) (by decide)

/-- Operations after others. -/
theorem run_add (c : Chunk) (a b : Nat) : ∀ (k : Nat) (p : Pos) (o : Bytes), run c k (a + b) p o = (run c k a p o).bind (run c (k + a) b (go c k a p)) := by
  induction a with
  | zero => intro k p o; rw [Nat.zero_add]; rfl
  | succ a ih =>
    intro k p o
    rw [Nat.add_right_comm, run, run, Option.bind_assoc]
    congr 1; funext o'
    rw [ih, show k + 1 + a = k + (a + 1) by omega]; rfl
theorem _root_.Minlz.Simd.Opds.app {a b : Nat} {m1 m2 : Nat → Byte} (x : Opds W c k a p m m1) (y : Opds W c (k + a) b (go c k a p) m1 m2) : Opds W c k (a + b) p m m2 := by
  refine ⟨fun out h => ?_, fun h => y.keep (x.keep h)⟩
  have x := x.out out h
  rw [run_add, go_add]
  cases e : run c k a p out with
  | none => rw [e] at x; exact y.keep x
  | some o =>
    rw [e] at x
    have y := y.out o x.1
    simp only [Option.bind_some]
    cases e' : run c (k + a) b (go c k a p) o with
    | none => rw [e'] at y; exact y
    | some o' => rw [e'] at y; exact ⟨y.1, y.2.trans x.2⟩

/-- Before a batch. -/
structure Rdy (f d : Bool) (W : World) (A : Adrs) (N k : Nat) (p : Pos) (nr : Nat) (s : St) : Prop where
  R : Ready (fla f d) A N k p nr s
  cx : s.cx = W.lo
  dx : s.dx = A.lit + p.lit
  di : s.di = p.len
  si : d = true → s.si = p.last
  rt : s.rt = A.esc + p.esc
/-- What the loop does after the last batch. One that checks the room itself has a record, and a result. -/
@[reducible] def endI (ρ f d : Bool) : L := [.i (.arg .ax (.p (stArg ρ f))), .i (.st 8 (a1 .ax) .di), .i (.arg .cx (.p (if ρ then 3 else 1))), .i (.subs .dx .dx (.r .cx)), .i (.st 8 (a1 .ax 8) .dx)] ++
  (if d then [.i (.st 8 (a1 .ax 16) .si)] else [.i (.avx (.low 4 .cx 0)), .i (.st 8 (a1 .ax 16) .cx)]) ++
  if ρ then [.i (.arg .ax (.p 6)), .i (.subm .bx (a1 .ax)), .i (.result (.r .bx)), .i (.avx .vzero), .ret] else [.i (.avx .vzero), .jmp .ret]
theorem code_bend : ∀ ρ f d e, code ρ f d e .bend = .i (.add .q .bx .bx (.r .ax)) :: .i (.cmp .q .bx (.r .f4)) :: .jcc .b .batch :: endI ρ f d := by
  intro ρ f d e; cases ρ <;> cases e <;> cases f <;> cases d <;> rfl
theorem code_ret : ∀ f d e, code false f d e .ret = [.ret] := by
  intro f d e; cases e <;> cases f <;> cases d <;> rfl

/-- What all batches need. -/
structure All (ρ : Bool) (W : World) (A : Adrs) (c : Chunk) (N : Nat) (F : Pos) (m0 : Nat → Byte) (f d : Bool) (e : Esc) (nr : Nat) : Prop where
  E : Env W A N F
  H : A.Has m0 c
  T : Tabs W m0
  arr : (if many e then 576 else 320) ≤ 8 * W.arr
  st : f = false → W.args (stArg ρ false) = W.tlo
  flat : c.flat = f
  delta : c.delta = d
  hb : F.bit ≤ 8 * nr
  top : A.raw + nr < 281474976710656
  ro : ∀ a, A.raw ≤ a → a < A.raw + nr → W.ro a 1

theorem batches_ok (B : All ρ W A c N F m0 f d e nr) : ∀ (x k : Nat) (p : Pos) (s : St), k + x = N → 0 < x → Goods c k x p → F = go c k x p → (f = true → 32 ≤ p.len) → p.last < W32 ∧ 0 < p.last → (e = .no → F.esc = p.esc) →
    (d = true → p.len = 0 → s.m W.lo = 0) → Kept W m0 s.m → Rdy f d W A N k p nr s →
    (∀ v, v.bx = A.tok + N → v.di = F.len → v.dx = A.lit + F.lit → (d = true → v.si = F.last) → el 32 (v.zs.z 0) 0 = BitVec.ofNat 32 F.last → F.last < W32 → Kept W m0 v.m → Opds W c k x p s.m v.m → Asm.Run (code ρ f d e) W Q (endI ρ f d) v) →
    Asm.Run (code ρ f d e) W Q (code ρ f d e .batch) s := by
  intro x
  induction x using Nat.strongRecOn with
  | _ x ih =>
  intro k p s hx x0 good hF h32 hl ne zero K R g
  have ⟨E, H, T, arr, st, flat, delta, hb, top, ro⟩ := B
  generalize hn : min x 64 = n
  have good' : Goods c k n p := fun i hi => good i (by omega)
  have e1 : go c k x p = go c (k + n) (x - n) (go c k n p) := by rw [← go_add]; congr 1; omega
  have le : Le (go c k n p) F := by rw [hF, e1]; exact go_le ..
  have P := pre_ok (n := n) (nr := nr) E H K good' le (by omega) hl.1 hb top ro
  refine batched_ok E H K P arr (fun i hi => (good' i hi).1) (by omega) (by omega) le R.R R.rt fun u Bu => ?_
  refine exec_ok Bu P.n64 R.cx R.dx R.di R.si fun cl v Cv em ncl => ?_
  have L : Lot ρ W A c N F m0 f d cl e k n p := ⟨E, H, T, good', le, by omega, by omega, arr, st, flat, delta, h32, ⟨by omega, hl.2⟩, ne, ncl⟩
  refine copies_ok L (by omega) (em ▸ K) (em ▸ zero) Cv fun w Rw Kw lw os => ?_
  rw [em] at os
  rw [code_bend]
  have ax := Rw.ax; have bx := Rw.bx; have f4 := Rw.f4
  have bt := E.bnd (E.tok (A.tok + N) 8 (by omega) (by omega)) (by decide)
  dsimp only at ax bx f4
  have small := P.small n (Nat.le_refl _)
  x1; x1; xj h
  · have mono : Le p (go c k n p) := go_le ..
    have pos : 0 < (go c k n p).len := by
      have g0 := good 0 x0
      have a := len_pos g0.1 g0.2
      have b := (go_le c (k + 1) (n - 1) (adv c (c.tok k).toNat p)).len
      rw [show go c (k + 1) (n - 1) (adv c (c.tok k).toNat p) = go c k n p by show go c k (n - 1 + 1) p = _; rw [show n - 1 + 1 = n by omega]] at b
      exact Nat.lt_of_lt_of_le a b
    refine ih (x - n) (by omega) (k + n) (go c k n p) _ (by omega) (by omega) (fun i hi => ?_) (by rw [hF, e1]) (fun h => Nat.le_trans (h32 h) mono.len) ⟨small, lw.2⟩ (fun h => ?_) (fun h z => ?_) Kw ?_ fun y y1 y2 y3 y4 y5 y6 Ky o =>
      g y y1 y2 y3 y4 y5 y6 Ky ?_
    · have := good (n + i) (by omega); rw [go_add, ← Nat.add_assoc] at this; exact this
    · have := ne h; have := mono.esc; have := le.esc; omega
    · omega
    · refine ⟨⟨by dsimp only; omega, Rw.f4, Rw.g0, Rw.g2, Rw.g3, Rw.g4, Rw.g5, Rw.const, Rw.last⟩, Rw.cx, Rw.dx, Rw.di, Rw.si, ?_⟩
      have := Rw.rt; dsimp only at this ⊢; rw [this]; split <;> rfl
    · have := os.app o; rwa [show n + (x - n) = x by omega] at this
  · obtain rfl : x = n := by omega
    subst hF
    exact g _ (by dsimp only; omega) Rw.di Rw.dx Rw.si (Rw.last 0 (by decide)) small Kw os

/-- The end: where the streams are goes to `st`. The number of the operation is the result, if there is one. -/
theorem end_ok {C B : Nat} (hst : W.thi = W.tlo + 32) (ap : W.hi ≤ W.tlo ∨ W.thi ≤ W.lo) (top : W.hi < 281474976710656 ∧ W.thi < 281474976710656) (room : W.lo + (go c 0 N p).len ≤ W.hi) (bl : A.lit + (go c 0 N p).lit < W64) (bt : A.tok + N < W64)
    (a8 : W.args (stArg ρ f) = W.tlo) (a3 : W.args (if ρ then 3 else 1) = A.lit) (rec : ρ = true → Simd.AMD64.Rec W A m0 C B) (K : Kept W m0 s.m) (o : Opds W c 0 N p m0 s.m) (bx : s.bx = A.tok + N) (di : s.di = (go c 0 N p).len) (dx : s.dx = A.lit + (go c 0 N p).lit)
    (si : d = true → s.si = (go c 0 N p).last) (z0 : el 32 (s.zs.z 0) 0 = BitVec.ofNat 32 (go c 0 N p).last) (hl : (go c 0 N p).last < W32) :
    Asm.Run (code ρ f d e) W (Simd.AMD64.Post ρ W c N p m0 B) (endI ρ f d) s := by
  have fin := fun m => o.fin (m := m) hst ap room ⟨by omega, by omega⟩ K (by omega)
  generalize hF : go c 0 N p = F at *
  have ld : ρ = true → ∀ v w x : Nat, le (put (put (put s.m W.tlo 8 (byteOf v)) (W.tlo + 8) 8 (byteOf w)) (W.tlo + 16) 8 (byteOf x)) C 8 = le m0 C 8 := fun h v w x => le_congr fun j hj => by
    obtain ⟨c1, c2, c3, c4, c5, c6⟩ := rec h
    simp only [put]; rw [ite_eq_right (by omega), ite_eq_right (by omega), ite_eq_right (by omega)]; exact K _ (by omega) (by omega)
  have z : (s.zs.z 0).toNat % 256 ^ 4 = F.last := by
    have := congrArg BitVec.toNat z0
    rw [el_nat, BitVec.toNat_ofNat] at this
    simp only [Nat.mul_zero, Nat.pow_zero, Nat.div_one] at this
    rw [show (256 : Nat) ^ 4 = 2 ^ 32 from rfl, this]; omega
  cases ρ <;> cases d <;>
  each_goal
    simp only [endI, Bool.false_eq_true, ite_false, ite_true, List.cons_append, List.nil_append] at a3 ⊢
    x1; rw [a8]
    x1; x1; rw [a3]
    x1; x1
    first | (z1; simp only [Nat.reducePow] at z; rw [z]) | skip
    x1
    first
    | obtain ⟨c1, c2, c3, c4, c5, c6⟩ := rec rfl
      x1; rw [c1]
      refine Run.i ?_ ?_
      · run_ok; nw; exact .inl (.inr (.inr c2))
      run_next
      nw
      rw [ld rfl]
      x1
      z1
      refine .ret ⟨fin _ ?_, fun _ => by dsimp only; omega⟩
      dsimp only
      rw [di, show s.dx - A.lit = F.lit by omega]
      try rw [si rfl]
    | z1
      refine .jmp ?_
      rw [code_ret]
      refine .ret ⟨fin _ ?_, fun h => by cases h⟩
      dsimp only
      rw [di, show s.dx - A.lit = F.lit by omega]
      try rw [si rfl]
end Minlz.Simd.AVX512
