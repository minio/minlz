import Minlz.Simd.AVX512.Loops
import Minlz.Simd.Abi
/-! The loops with AVX-512, whole, that rely on Go code to have checked the room. -/
namespace Minlz.Simd.AVX512
open Minlz.Asm Minlz.AMD64
set_option maxHeartbeats 1000000
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {c : Chunk} {N nr bit : Nat} {p : Pos} {m0 : Nat → Byte} {f d : Bool} {e : Esc}

/-- Before the constants. -/
@[reducible] def headI (f d : Bool) : L := [.i (.arg .ax (.p 8)), .i (.tst .q .ax), .jcc .e .ret, .i (.arg .cx (.p 0)), .i (.arg .dx (.p 1)), .i (.arg .bx (.p 2)), .i (.arg .si (.p (stArg false f))),
  .i (.ld 8 .di (a1 .si)), .i (.addm .dx (a1 .si 8)), .i (.avx (.bcm 4 0 (a1 .si 16)))] ++ (if d then [.i (.ld 8 .si (a1 .si 16))] else []) ++ [.i (.add .q .ax .ax (.r .bx)), .i (.mov .q .f4 (.r .ax)),
  if f then .i (.arg .ax (.p 9)) else .i (.zero .q .ax), .i (.mov .q (.g 0) (.r .ax))]
theorem code_entry : ∀ f d e, code false f d e .entry = headI f d ++ (constI (fla f d) ++ [.jmp .batch]) := by
  intro f d e; cases e <;> cases f <;> cases d <;> rfl

/-- **The loops do the operations.** They read no more than 32 bits of the last offset. Four arguments are slots: where the lengths, the offsets and the raw bits
are, and how many bytes the raw bits have. -/
theorem run (E : Env W A N (go c 0 N p)) (H : A.Has m0 c) (T : Tabs W m0) (G : Args512 W A N f bit) (S : Sound c N p (m0 W.lo)) (arr : (if many e then 576 else 320) ≤ 8 * W.arr)
    (hf : c.flat = f) (hd : c.delta = d) (p0 : p.ll = 0 ∧ p.sym = 0 ∧ p.esc = 0) (hb : p.bit = bit) (b0 : f = false → bit = 0) (ne : e = .no → (go c 0 N p).esc = 0)
    (st : le m0 W.tlo 8 = p.len ∧ le m0 (W.tlo + 8) 8 = p.lit ∧ le m0 (W.tlo + 16) 8 = p.last) (rep : p.last < W32)
    (hr : (go c 0 N p).bit ≤ 8 * nr) (top : A.raw + nr < 281474976710656) (ro : ∀ a, A.raw ≤ a → a < A.raw + nr → W.ro a 1)
    (s : St) (hm : s.m = m0) (hrt : s.rt = A.esc) (g2 : s.g 2 = A.ll) (g3 : s.g 3 = A.sym) (g4 : s.g 4 = A.raw) (g5 : s.g 5 = nr) :
    Asm.Run (code false f d e) W (fun t => Final W c N p m0 t.m) (code false f d e .entry) s := by
  have l := go_le c 0 N p
  obtain ⟨p1, p2, p3⟩ := p0; obtain ⟨st1, st2, st3⟩ := st
  have top' := E.top; have room := E.room; have hst := E.st
  have bl := E.bnd (E.lit (A.lit + (go c 0 N p).lit) 64 (by omega) (by omega)) (by decide)
  have bt := E.bnd (E.tok (A.tok + N) 8 (by omega) (by omega)) (by decide)
  have l1 := l.lit
  obtain ⟨a0, a1, a2, a8, ast, apos⟩ := G
  have ast : W.args (stArg false f) = W.tlo := by cases f <;> exact ast
  have l4 : le m0 (W.tlo + 16) 4 = p.last := by
    rw [le_of (m := m0) (w := 4) (v := le m0 (W.tlo + 16) 8) fun j hj => (byte_le _ _ (by omega)).symm, st3]; exact Nat.mod_eq_of_lt rep
  rw [code_entry]
  have key : 0 < N → ∀ v : St, v.m = m0 → v.rt = A.esc → v.bx = A.tok → v.f4 = A.tok + N → v.g 0 = bit → v.g 2 = A.ll → v.g 3 = A.sym → v.g 4 = A.raw → v.g 5 = nr → v.cx = W.lo → v.dx = A.lit + p.lit →
      v.di = p.len → (d = true → v.si = p.last) → v.zs.z 0 = all 32 (BitVec.ofNat 32 p.last) → Asm.Run (code false f d e) W (fun t => Final W c N p m0 t.m) (constI (fla f d) ++ [.jmp .batch]) v := by
    intro n0 v e0 e1 e2 e3 e4 e5 e6 e7 e8 e9 e10 e11 e12 e13
    refine consts_ok T (fun a w i h h' => by rw [e0]) fun a zs Cz z0 => .jmp ?_
    refine batches_ok (ρ := false) (Q := fun t => Final W c N p m0 t.m) (nr := nr) (N := N) (m0 := m0) ⟨E, H, T, arr, fun h => by subst h; exact ast, hf, hd, hr, top, ro⟩ N 0 p _ (Nat.zero_add _) n0 S.goods rfl
      (fun h => S.flat (hf.trans h)) ⟨rep, S.last.2⟩ (fun h => (ne h).trans p3.symm) (fun h h' => by dsimp only; rw [e0]; exact S.zero (hd.trans h) h') (fun _ _ _ => by dsimp only; rw [e0])
      ⟨⟨by dsimp only; omega, by dsimp only; omega, by dsimp only; omega, by dsimp only; omega, by dsimp only; omega, e7, e8, Cz, fun i hi => by dsimp only; rw [z0, e13]; exact el_all (by decide) rfl hi⟩, e9, e10, e11, e12, by dsimp only; omega⟩
      fun y y1 y2 y3 y4 y5 y6 Ky o => ?_
    dsimp only at o
    rw [e0] at o
    exact (end_ok (ρ := false) (f := f) (d := d) (e := e) (A := A) (N := N) (C := 0) (B := 0) hst E.apart top' (by omega) (by omega) (by omega) ast a1 (fun h => by cases h) Ky o y1 y2 y3 y4 y5 y6).mono fun t h => h.1
  simp only [headI, List.cons_append, List.nil_append, List.append_assoc]
  x1; rw [a8]
  x1; xj h
  · have : N = 0 := by omega
    subst this
    rw [code_ret]
    exact .ret ⟨fun _ _ _ => by dsimp only; rw [hm], by dsimp only; rw [hm]; exact st1, by dsimp only; rw [hm]; exact st2, by dsimp only; rw [hm]; exact st3, fun out h => by dsimp only; rw [hm]; exact ⟨h, rfl⟩⟩
  · have key := key (by omega)
    iterate 4 x1
    rw [a0, a1, a2, ast]
    x1; rw [hm, st1]
    x1; rw [st2]
    refine Run.i ?_ ?_
    · zr_ok; nw; exact .inl (.inr (.inl ⟨by omega, by omega⟩))
    zr_next; nw; rw [l4]
    cases d <;> cases f <;> simp only [Bool.false_eq_true, ite_true, ite_false, List.cons_append, List.nil_append]
    all_goals
      try (x1; rw [st3])
      x1; x1
      first | (rw [show bit = 0 from b0 rfl] at key; x1) | (x1; rw [apos rfl])
      x1
      refine key _ ?_ hrt rfl ?_ rfl g2 g3 g4 g5 rfl ?_ rfl (fun h => by first | rfl | cases h) rfl
      all_goals first | rfl | (dsimp only; omega)
end Minlz.Simd.AVX512
