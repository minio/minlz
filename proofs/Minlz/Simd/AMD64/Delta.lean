import Minlz.Simd.AMD64.Lits
/-! The AVX2 loops of SIMD blocks: from the beginning of an operation to its first literals, and what is added to them. -/
namespace Minlz.Simd.AMD64
open Minlz.Asm
set_option maxHeartbeats 1000000
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {N : Nat} {F : Pos} {m0 : Nat → Byte} {Q : St → Prop} {ρ f d e : Bool} {c : Chunk}

/-- What a shuffle by a row of the table and a blend leave: the byte that the row says, of those from `S` on. -/
theorem pat_val {T m : Nat → Byte} {S r j : Nat} (h : (T j).toNat = 128 ∧ j = ix r j ∨ (T j).toNat < 16 ∧ (T j).toNat = ix r j) :
    (if (T j).toNat < 128 then (if (T j).toNat < 128 then m (S + (j / 16 * 16 + (T j).toNat % 16) % 16) else 0) else m (S + j)) = m (S + ix r j) := by
  rcases h with ⟨a, b⟩ | ⟨a, b⟩
  · rw [ite_eq_right (by omega), ← b]
  · rw [ite_eq_left (by omega), ite_eq_left (by omega)]; congr 1; omega

/-- What the loop knows between two operations. -/
structure At (W : World) (A : Adrs) (N : Nat) (m0 : Nat → Byte) (d : Bool) (k : Nat) (p : Pos) (s : St) : Prop where
  R : Regs W A N k p s
  K : Kept W m0 s.m
  last : p.last < W64 ∧ 0 < p.last
  zero : d = true → p.len = 0 → s.m W.lo = 0

theorem if_max {a b : Nat} : (if some (decide (a < b)) = some true then b else a) = max a b := by simp only [Option.some.injEq, decide_eq_true_eq]; split <;> omega
theorem if_min {a b : Nat} : (if some (!(decide (a < b) || decide (a = b))) = some true then b else a) = min a b := by
  simp only [Option.some.injEq, Bool.not_eq_true', Bool.or_eq_false_iff, decide_eq_false_iff_not]; split <;> omega
theorem start_plain {k t : Nat} {p : Pos} {s : St} (E : Env W A N F) (H : A.Has m0 c) (T : Tabs W m0) (C : Cur c N F k p) (ht : (c.tok k).toNat = t)
    (S : At W A N m0 false k p s) (hd : c.delta = false) (ne : e = false → llc c t p ≠ 33)
    (g : ∀ u : St, Regs W A N k (offd c t p) u → u.r12 = t → u.r13 = offset c t p → Litd W c p (litLen c t p).1 s.m u.m → Kept W m0 u.m → bad W u.m = bad W s.m →
      Run (code ρ f false e) W Q (endI f) u) : Run (code ρ f false e) W Q (code ρ f false e .loop) s := by
  obtain ⟨R, K, ⟨hl, h0⟩, z⟩ := S
  have ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt⟩ := R
  have lt := C.lt; have l3 := C.le.lit; simp only [adv, ht] at l3
  have gt := E.tok (A.tok + k) 1 (by omega) (by omega)
  have gl := E.lit (A.lit + p.lit) 32 (by omega) (by omega)
  have bt := E.bnd gt (by decide); have bl := E.bnd gl (by decide)
  rw [loop_plain]
  xr (by rw [dx]; exact gt)
  xr (by rw [cx]; exact gl)
  refine lit_ok E H T C ht (by dsimp only; rw [dx, E.le K gt, le_one, H.tok, ht]) ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt⟩ (fun j hj => ?_) K hl ne g
  dsimp only
  rw [cx, E.byte K gl hj, lit, Nat.add_sub_cancel_left, refm, ite_eq_left (.inl hd), Nat.add_assoc, H.lit]; simp

theorem start_flat {k t : Nat} {p : Pos} {s : St} (E : Env W A N F) (H : A.Has m0 c) (T : Tabs W m0) (C : Cur c N F k p) (ht : (c.tok k).toNat = t)
    (S : At W A N m0 true k p s) (hd : c.delta = true) (hf : c.flat = true) (h32 : 32 ≤ p.len) (ne : e = false → llc c t p ≠ 33)
    (g : ∀ u : St, Regs W A N k (offd c t p) u → u.r12 = t → u.r13 = offset c t p → Litd W c p (litLen c t p).1 s.m u.m → Kept W m0 u.m → bad W u.m = bad W s.m →
      Run (code ρ true true e) W Q (endI true) u) : Run (code ρ true true e) W Q (code ρ true true e .loop) s := by
  obtain ⟨R, K, ⟨hl, h0⟩, z⟩ := S
  have ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt⟩ := R
  have lt := C.lt; have l3 := C.le.lit; have l4 := C.le.len; simp only [adv, ht] at l3 l4
  have top := E.top; have room := E.room
  have gt := E.tok (A.tok + k) 1 (by omega) (by omega)
  have gl := E.lit (A.lit + p.lit) 32 (by omega) (by omega)
  have bt := E.bnd gt (by decide); have bl := E.bnd gl (by decide)
  rw [loop_flat_delta]
  simp only [List.cons_append, List.nil_append]
  xr (by rw [dx]; exact gt)
  xr (by rw [cx]; exact gl)
  iterate 4 x1
  simp only [holds, if_max]
  iterate 2 x1
  simp only [holds, Option.bind_some, Option.map_some, if_min]
  rw [r9, r10]
  have hr : min (max p.last 32) p.len = min (if c.flat then max p.last 32 else p.last) p.len := by rw [hf]; rfl
  have h1 : 32 ≤ min (max p.last 32) p.len ∧ min (max p.last 32) p.len ≤ p.len := by omega
  generalize min (max p.last 32) p.len = r at *
  have h12 : le s.m s.dx 1 = t := by rw [dx, E.le K gt, le_one, H.tok, ht]
  iterate 4 x1
  refine lit_ok E H T C ht (by exact h12) ⟨ax, cx, dx, bx, si, di, r8, by first | rfl | exact r9, by first | rfl | exact r10, r11, rt⟩ (fun j hj => ?_) K hl ne g
  dsimp only
  rw [cx, E.byte K gl hj, lit, Nat.add_sub_cancel_left, refm_ix hd hr h0 (z rfl) hj, Nat.add_assoc A.lit, H.lit, ax]
  congr 2; simp only [ix]; rw [ite_eq_right (by omega), Nat.mod_eq_of_lt (by omega)]; omega

theorem start_delta {k t : Nat} {p : Pos} {s : St} (E : Env W A N F) (H : A.Has m0 c) (T : Tabs W m0) (C : Cur c N F k p) (ht : (c.tok k).toNat = t)
    (S : At W A N m0 true k p s) (hd : c.delta = true) (hf : c.flat = false) (ne : e = false → llc c t p ≠ 33)
    (g : ∀ u : St, Regs W A N k (offd c t p) u → u.r12 = t → u.r13 = offset c t p → Litd W c p (litLen c t p).1 s.m u.m → Kept W m0 u.m → bad W u.m = bad W s.m →
      Run (code ρ false true e) W Q (endI false) u) : Run (code ρ false true e) W Q (code ρ false true e .loop) s := by
  obtain ⟨R, K, ⟨hl, h0⟩, z⟩ := S
  have ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt⟩ := R
  have lt := C.lt; have l3 := C.le.lit; have l4 := C.le.len; simp only [adv, ht] at l3 l4
  have top := E.top; have room := E.room
  have gt := E.tok (A.tok + k) 1 (by omega) (by omega)
  have gl := E.lit (A.lit + p.lit) 32 (by omega) (by omega)
  have bt := E.bnd gt (by decide); have bl := E.bnd gl (by decide)
  rw [loop_delta]
  xr (by rw [dx]; exact gt)
  xr (by rw [cx]; exact gl)
  iterate 3 x1
  simp only [holds, Option.bind_some, Option.map_some, if_min]
  rw [r9, r10]
  have hr : min p.last p.len = min (if c.flat then max p.last 32 else p.last) p.len := by rw [hf]; rfl
  have h1 : min p.last p.len ≤ p.len := by omega
  generalize min p.last p.len = r at *
  have h12 : le s.m s.dx 1 = t := by rw [dx, E.le K gt, le_one, H.tok, ht]
  have fin : ∀ u : St, Regs W A N k p u → u.r12 = t → u.m = s.m → (∀ j, u.x0 j = s.m (s.cx + j)) → (∀ j, j < 32 → u.x1 j = s.m (W.lo + p.len - r + ix r j)) →
      Run (code ρ false true e) W Q (code ρ false true e .dadd) u := by
    intro u R' u12 um u0 u1
    rw [dadd_eq]
    have ⟨ax', cx', dx', bx', si', di', r8', r9', r10', r11', rt'⟩ := R'
    x1
    refine lit_ok E H T C ht u12 ⟨ax', cx', dx', bx', si', di', r8', r9', r10', r11', rt'⟩ (fun j hj => ?_) (um ▸ K) hl ne (um ▸ g)
    dsimp only
    rw [u0, u1 j hj, um, cx, E.byte K gl hj, lit, Nat.add_sub_cancel_left, refm_ix hd hr h0 (z rfl) hj, Nat.add_assoc A.lit, H.lit]
  xs; xj h
  · rw [show code ρ false true e .dpattern = code false false true true .dpattern by cases ρ <;> cases e <;> rfl]
    uc
    have gp := T.pat r (by omega)
    have bp := E.bnd gp (by decide)
    xs
    xr (by rw [show W.glob 1 + r * 32 = W.glob 1 + 32 * r by omega]; exact gp)
    xs
    refine .jmp (fin _ ⟨ax, cx, dx, bx, si, di, r8, by first | rfl | exact r9, by first | rfl | exact r10, r11, rt⟩ h12 rfl (fun _ => rfl) (fun j hj => ?_))
    dsimp only
    have e : s.m (W.glob 1 + r * 32 + j) = m0 (W.glob 1 + 32 * r + j) := by rw [show W.glob 1 + r * 32 = W.glob 1 + 32 * r by omega]; exact E.byte K gp hj
    simp only [e]
    rw [show s.ax + (p.len - r) = W.lo + p.len - r by omega]
    exact pat_val (T := fun j => m0 (W.glob 1 + 32 * r + j)) (T.patv r j (by omega) hj)
  · xs
    refine .jmp (fin _ ⟨ax, cx, dx, bx, si, di, r8, by first | rfl | exact r9, by first | rfl | exact r10, r11, rt⟩ h12 rfl (fun _ => rfl) (fun j hj => ?_))
    dsimp only
    congr 1; simp only [ix]; rw [ite_eq_right (by omega), Nat.mod_eq_of_lt (by omega)]; omega
end Minlz.Simd.AMD64
