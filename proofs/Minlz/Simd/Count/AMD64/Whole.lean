import Minlz.Simd.Count.Sums
import Minlz.Simd.Count.AMD64.Code
/-! The AVX2 functions that count what the streams of a SIMD block use, on the proof's machine. -/
namespace Minlz.Simd.Count.AMD64
open Minlz.Asm Minlz.Simd
set_option linter.unusedSimpArgs false
variable {W : World} {m0 : Nat → Byte} {B N : Nat} {Q : St → Prop}

/-- All bytes of a register are `c`. -/
def All (x : Nat → Byte) (c : Byte) : Prop := ∀ j, j < 32 → x j = c
theorem zeros {x : Nat → Byte} : All (fun j => if j < 32 then Vop.op x x .eor j else 0) 0 := fun j hj => by dsimp only; rw [ite_eq_left hj]; exact BitVec.xor_self
theorem ones {x : Nat → Byte} : All (fun j => if j < 32 then Vop.op x x .eq j else 0) 255 := fun j hj => by dsimp only; rw [ite_eq_left hj]; simp only [Vop.op, ite_true]
theorem tot_zero {x : Nat → Byte} (h : All x 0) : tot 8 4 x = 0 := by
  have : ∀ i, i < 4 → lane 8 x i = 0 := fun i hi => (lane_congr (y := fun _ => 0) (i' := 0) fun j hj => h _ (by omega)).trans (by decide +kernel)
  simp only [tot, sum, this 0 (by decide), this 1 (by decide), this 2 (by decide), this 3 (by decide)]
theorem flag_zero {P : Nat → Prop} {y : Nat → Byte} (h : All y 255) : Flag P y 0 := fun j hj => .inl ⟨h j hj, fun r hr => absurd hr (by omega)⟩

/-- One byte that says whether all is as it should be. -/
theorem flag_byte {d : Nat} {c : Prop} [Decidable c] : lower 1 d (if some (decide c) = some true then 1 else 0) % 256 = if c then 1 else 0 := by
  rw [lower, Nat.pow_one, Nat.mul_comm, Nat.mul_add_mod]; by_cases h : c <;> simp [h]
/-- The instructions that add up the four lanes of `x`. -/
def sumI (x : X) : List I := [.high .x0 x, .vop .addq 16 .x0 x .x0, .swap .x1 .x0, .vop .addq 16 .x0 .x0 .x1, .movrx .ax .x0]
theorem sum_ok {Lab : Type} {code : Lab → List (Ln Lab)} {c : List (Ln Lab)} (x : X) (hx : x ≠ .x0 ∧ x ≠ .x1) {s : St} {S : Nat} (h : tot 8 4 (s.getx x) = S) (hS : S < W64)
    (k : ∀ a b, Run code W Q c { s with x0 := a, x1 := b, ax := S }) : Run code W Q ((sumI x).map .i ++ c) s := by
  subst h
  have f := four hS
  dsimp only at f
  simp only [sumI, List.map_cons, List.map_nil, List.cons_append, List.nil_append]
  cases x
  case x0 => exact absurd rfl hx.1
  case x1 => exact absurd rfl hx.2
  all_goals
    dsimp only [St.getx] at f k
    iterate 5 xv
    rw [f]; exact k _ _
/-- The end of each function: whether all bytes are as they should be. -/
def okI (k : Nat) : List I := [.mask .ax .x1, .cmp .d .ax (.i 4294967295), .setb .e .ax, .res 1 k .ax]
theorem ok_ok {Lab : Type} {code : Lab → List (Ln Lab)} {c : List (Ln Lab)} (k : Nat) {s : St} {P : Nat → Prop} {A : Prop} [Decidable A] (h : Flag P s.x1 N) (hA : A ↔ ∀ k, k < 32 * N → P k) (hr : W.xhi = W.xlo + (k + 1))
    (g : ∀ a z b l m, le m (W.xlo + k) 1 = (if A then 1 else 0) → Run code W Q c { s with ax := a, zf := z, cf := b, lf := l, m := m }) : Run code W Q ((okI k).map .i ++ c) s := by
  have q := h.all; have lt := h.lt
  simp only [okI, List.map_cons, List.map_nil, List.cons_append, List.nil_append]
  iterate 2 xv
  refine Run.i (Option.some_ne_none _) ?_; run_next
  refine Run.i (by dsimp only [ok, World.More]; omega) ?_; run_next
  refine g _ _ _ _ _ ?_
  rw [le_put1]; dsimp only [holds]; rw [flag_byte]
  have b : sum (fun j => (s.x1 j).toNat / 128 * 2 ^ j) 32 % 4294967296 = 4294967295 % 4294967296 ↔ A := by rw [hA, ← q]; omega
  by_cases a : A
  · rw [ite_eq_left a, ite_eq_left (b.2 a)]
  · rw [ite_eq_right a, ite_eq_right fun x => a (b.1 x)]

/-- What the functions count of a byte: 4 if bits 7 and 2 of a token are set. -/
def escBits (t : Nat) : Nat := if t / 128 % 2 = 1 ∧ t / 4 % 2 = 1 then 4 else 0
theorem escBits_byte (x : Nat → Byte) (j : Nat) : (srlw 5 x j &&& x j &&& 4#8).toNat = escBits (x j).toNat := by
  have a := srlw_byte (k := 5) (.inr (.inr rfl)) x j
  have e : srlw 5 x j &&& x j &&& 4#8 = (srlw 5 x j &&& 7#8) &&& x j &&& 4#8 := by
    apply BitVec.eq_of_getLsbD_eq; intro i hi
    simp only [BitVec.getLsbD_and]
    have : ∀ i : Fin 8, (4#8).getLsbD i = ((7#8).getLsbD i && (4#8).getLsbD i) := by decide
    have := this ⟨i, hi⟩; dsimp only at this
    rw [this]; cases (srlw 5 x j).getLsbD i <;> cases (x j).getLsbD i <;> cases (7#8).getLsbD i <;> cases (4#8).getLsbD i <;> rfl
  have q : srlw 5 x j &&& 7#8 = BitVec.ofNat 8 ((x j).toNat / 32) := by
    apply BitVec.eq_of_toNat_eq
    rw [show (7#8) = BitVec.ofNat 8 7 from rfl, and_low (n := 3) rfl (by decide), BitVec.toNat_ofNat]
    have := (x j).isLt; simp only [show 8 - 5 = 3 from rfl, show 2 ^ 5 = 32 from rfl] at a; omega
  rw [e, q]
  generalize x j = b; revert b; decide +kernel
/-- Up to 135 both are set only in the tokens with length code 33. -/
theorem escBits_ok {f : Nat → Byte} : ∀ {n : Nat}, TokOk f n → total escBits f n = 4 * total (one (· / 4 = 33)) f n
  | 0, _ => rfl
  | n + 1, h => by
    have a : ∀ b : Byte, b.toNat ≤ 135 → escBits b.toNat = 4 * one (· / 4 = 33) b.toNat := by decide +kernel
    rw [total, total, escBits_ok fun i hi => h i (by omega), a _ (h n (by omega))]; omega

/-- The next 32 bytes in a sum: `x` is what the code adds to `y`, and `g` what it is to count. -/
theorem more {y x z : Nat → Byte} {g : Nat → Nat} {f : Nat → Byte} {i : Nat} (h : tot 8 4 y = total g f (32 * i)) (hz : All z 0)
    (e : ∀ j, j < 32 → (x j).toNat = g (f (32 * i + j)).toNat) (hg : ∀ b : Byte, g b.toNat ≤ 255) (hi : 32 * i < 281474976710656) :
    tot 8 4 (fun j => if j < 32 then Vop.op y (fun j => if j < 32 then Vop.op x z .sad j else 0) .addq j else 0) = total g f (32 * (i + 1)) := by
  rw [Nat.mul_succ, total_more]; have := room g f hg (32 * i); exact acc h hz e (by omega)

/-! ### Literal lengths and offset symbols
The two functions have the same loop, but for what they count. -/
/-- What the functions leave: the sum of `g` of the bytes, how many have `z`, and whether all are from 1 to `h`. -/
structure Res2 (g z : Nat → Nat) (A : Prop) [Decidable A] (W : World) (f : Nat → Byte) (n : Nat) (t : St) : Prop where
  sum : t.rt = total g f n
  cnt : le t.m W.xlo 8 = total z f n
  ok : le t.m (W.xlo + 8) 1 = if A then 1 else 0

structure Inv2 (g z : Nat → Nat) (h : Nat) (hb : Byte) (m0 : Nat → Byte) (B N i : Nat) (s : St) : Prop where
  ax : s.ax = B + 32 * i
  cx : s.cx = B + 32 * N
  m : s.m = m0
  x0 : All s.x0 0
  x4 : All s.x4 1
  x5 : All s.x5 hb
  x1 : Flag (fun k => 1 ≤ (m0 (B + k)).toNat ∧ (m0 (B + k)).toNat ≤ h) s.x1 i
  x2 : tot 8 4 s.x2 = total g (fun k => m0 (B + k)) (32 * i)
  x3 : tot 8 4 s.x3 = total z (fun k => m0 (B + k)) (32 * i)

/-- The end of both. -/
theorem end2 {Lab : Type} {code : Lab → List (Ln Lab)} {g z : Nat → Nat} {A : Prop} [Decidable A] {P : Nat → Prop} {f : Nat → Byte} {s : St} (hg : ∀ b : Byte, g b.toNat ≤ 255) (hz : ∀ b : Byte, z b.toNat ≤ 255) (hN : 32 * N < 281474976710656)
    (hx : W.xhi = W.xlo + 9) (hA : A ↔ ∀ k, k < 32 * N → P k)
    (x1 : Flag P s.x1 N) (x2 : tot 8 4 s.x2 = total g f (32 * N)) (x3 : tot 8 4 s.x3 = total z f (32 * N)) :
    Run code W (Res2 g z A W f (32 * N)) ((okI 8).map .i ++ ((sumI .x2).map .i ++ (.i (.result (.r .ax)) :: ((sumI .x3).map .i ++ [.i (.res 8 0 .ax), .i .vzero, .ret])))) s := by
  have r2 := room g f hg (32 * N); have r3 := room z f hz (32 * N)
  refine ok_ok 8 x1 hA hx fun _ _ _ _ m hk => ?_
  refine sum_ok .x2 (by decide) (S := total g f (32 * N)) x2 (by omega) fun _ _ => ?_
  refine Run.i trivial ?_; run_next
  refine sum_ok .x3 (by decide) (S := total z f (32 * N)) x3 (by omega) fun _ _ => ?_
  refine Run.i (by dsimp only [ok, World.More]; omega) ?_; run_next
  refine Run.i trivial ?_; run_next
  refine .ret ⟨rfl, ?_, ?_⟩
  · dsimp only; exact le_put8 (by omega)
  · dsimp only; rw [le_off (by omega)]; exact hk

macro "load32" E:ident : tactic => `(tactic| (
  refine Run.i (by run_ok; nw; have := ($E).slo; have := ($E).shi; exact .inr (.inl ⟨by omega, by omega⟩)) ?_
  run_next; nw))

theorem ll_loop (E : Env W B (32 * N) 9) : ∀ (d i : Nat) (s : St), N - i = d → i < N → Inv2 id (one (· = 33)) 33 33 m0 B N i s →
    Run (code .ll) W (Res2 id (one (· = 33)) (LLOk (fun k => m0 (B + k)) (32 * N)) W (fun k => m0 (B + k)) (32 * N)) (code .ll .loop) s := by
  have top := E.top
  intro d
  induction d with
  | zero => intro i s h h'; omega
  | succ d ih =>
  intro i s hd hi ⟨ax, cx, hm, x0, x4, x5, x1, x2, x3⟩
  uc
  load32 E
  have ld : ∀ j, (fun j => s.m (s.ax + j)) j = m0 (B + (32 * i + j)) := fun j => by dsimp only; rw [hm, ax]; congr 1; omega
  generalize (fun j => s.m (s.ax + j)) = v at ld ⊢
  iterate 10 xv
  -- What the loop has done to the registers.
  have n1 := x1.step (x := fun j => if j < 32 then Vop.op (fun j => if j < 32 then Vop.op (fun j => if j < 32 then Vop.op v s.x4 .maxu j else 0) s.x5 .minu j else 0) v .eq j else 0) fun j hj => by
    simp only [hj, ite_true, Vop.op, x4 j hj, x5 j hj, ld j]
    generalize m0 (B + (32 * i + j)) = b
    revert b; decide +kernel
  have n2 := more (x := v) x2 x0 (fun j _ => by rw [ld]; rfl) (by decide +kernel) (by omega)
  have n3 := more (x := fun j => if j < 32 then Vop.op (fun j => if j < 32 then Vop.op v s.x5 .eq j else 0) s.x4 .and j else 0) x3 x0 (fun j hj => by
    simp only [hj, ite_true, Vop.op, x4 j hj, x5 j hj, ld j]
    generalize m0 (B + (32 * i + j)) = b
    revert b; decide +kernel) (by decide +kernel) (by omega)
  xs; xj h
  · exact ih (i + 1) _ (by omega) (by omega) ⟨by dsimp only; omega, cx, hm, x0, x4, x5, n1, n2, n3⟩
  · obtain rfl : N = i + 1 := by omega
    exact end2 (by decide +kernel) (by decide +kernel) (by omega) E.res Iff.rfl n1 n2 n3

theorem off_loop (E : Env W B (32 * N) 9) : ∀ (d i : Nat) (s : St), N - i = d → i < N → Inv2 (· / 8) (one (· / 8 = 0)) 175 175 m0 B N i s → All (s.v 0) 31 →
    Run (code .off) W (Res2 (· / 8) (one (· / 8 = 0)) (SymOk (fun k => m0 (B + k)) (32 * N)) W (fun k => m0 (B + k)) (32 * N)) (code .off .loop) s := by
  have top := E.top
  intro d
  induction d with
  | zero => intro i s h h'; omega
  | succ d ih =>
  intro i s hd hi ⟨ax, cx, hm, x0, x4, x5, x1, x2, x3⟩ v0
  uc
  load32 E
  have ld : ∀ j, (fun j => s.m (s.ax + j)) j = m0 (B + (32 * i + j)) := fun j => by dsimp only; rw [hm, ax]; congr 1; omega
  generalize (fun j => s.m (s.ax + j)) = v at ld ⊢
  iterate 12 xv
  have n1 := x1.step (x := fun j => if j < 32 then Vop.op (fun j => if j < 32 then Vop.op (fun j => if j < 32 then Vop.op v s.x4 .maxu j else 0) s.x5 .minu j else 0) v .eq j else 0) fun j hj => by
    simp only [hj, ite_true, Vop.op, x4 j hj, x5 j hj, ld j]
    generalize m0 (B + (32 * i + j)) = b
    revert b; decide +kernel
  have q : ∀ j, j < 32 → (srlw 3 v j &&& s.v 0 j).toNat = (m0 (B + (32 * i + j))).toNat / 8 := fun j hj => by rw [v0 j hj, ← ld j]; exact eighth_byte v j
  have n2 := more (x := fun j => if j < 32 then Vop.op (srlw 3 v) (s.v 0) .and j else 0) x2 x0 (fun j hj => by
    simp only [hj, ite_true, Vop.op]; exact q j hj) (by decide +kernel) (by omega)
  have n3 := more (x := fun j => if j < 32 then Vop.op (fun j => if j < 32 then Vop.op (fun j => if j < 32 then Vop.op (srlw 3 v) (s.v 0) .and j else 0) s.x0 .eq j else 0) s.x4 .and j else 0) x3 x0 (fun j hj => by
    have q := q j hj
    simp only [hj, ite_true, Vop.op, x4 j hj, x0 j hj]
    change ((if srlw 3 v j &&& s.v 0 j = 0 then (255 : Byte) else 0) &&& 1).toNat = _
    generalize srlw 3 v j &&& s.v 0 j = u at q ⊢
    generalize (m0 (B + (32 * i + j))).toNat = b at q ⊢
    have e : u = 0 ↔ b / 8 = 0 := ⟨fun h => by rw [← q, h]; rfl, fun h => BitVec.eq_of_toNat_eq (q.trans h)⟩
    by_cases h : b / 8 = 0
    · rw [ite_eq_left (e.2 h), one, ite_eq_left (by simpa using h)]; rfl
    · rw [ite_eq_right fun x => h (e.1 x), one, ite_eq_right (by simpa using h)]; rfl) (by decide +kernel) (by omega)
  xs; xj h
  · exact ih (i + 1) _ (by omega) (by omega) ⟨by dsimp only; omega, cx, hm, x0, x4, x5, n1, n2, n3⟩ v0
  · obtain rfl : N = i + 1 := by omega
    exact end2 (by decide +kernel) (by decide +kernel) (by omega) E.res Iff.rfl n1 n2 n3

/-! ### Tokens -/
structure Inv4 (m0 : Nat → Byte) (B N i : Nat) (s : St) : Prop where
  ax : s.ax = B + 32 * i
  cx : s.cx = B + 32 * N
  m : s.m = m0
  x0 : All s.x0 0
  v0 : All (s.v 0) 63
  v1 : All (s.v 1) 4
  v2 : All (s.v 2) 2
  v3 : All (s.v 3) 1
  v4 : All (s.v 4) 135
  x1 : Flag (fun k => (m0 (B + k)).toNat ≤ 135) s.x1 i
  x2 : tot 8 4 s.x2 = total (· / 4) (fun k => m0 (B + k)) (32 * i)
  x3 : tot 8 4 s.x3 = total (· / 2 % 2 * 2) (fun k => m0 (B + k)) (32 * i)
  x4 : tot 8 4 s.x4 = total (· % 2) (fun k => m0 (B + k)) (32 * i)
  x5 : tot 8 4 s.x5 = total escBits (fun k => m0 (B + k)) (32 * i)

/-- What the function leaves. -/
structure Res4 (W : World) (f : Nat → Byte) (n : Nat) (t : St) : Prop where
  sum : t.rt = total (· / 4) f n
  lit : le t.m W.xlo 8 = total (· / 2 % 2 * 2) f n
  rep : le t.m (W.xlo + 8) 8 = total (· % 2) f n
  esc : le t.m (W.xlo + 16) 8 = total escBits f n
  ok : le t.m (W.xlo + 24) 1 = if TokOk f n then 1 else 0

theorem tok_loop (E : Env W B (32 * N) 25) : ∀ (d i : Nat) (s : St), N - i = d → i < N → Inv4 m0 B N i s →
    Run (code .tok) W (Res4 W (fun k => m0 (B + k)) (32 * N)) (code .tok .loop) s := by
  have top := E.top; have hx := E.res
  intro d
  induction d with
  | zero => intro i s h h'; omega
  | succ d ih =>
  intro i s hd hi ⟨ax, cx, hm, x0, v0, v1, v2, v3, v4, x1, x2, x3, x4, x5⟩
  uc
  load32 E
  have ld : ∀ j, (fun j => s.m (s.ax + j)) j = m0 (B + (32 * i + j)) := fun j => by dsimp only; rw [hm, ax]; congr 1; omega
  generalize (fun j => s.m (s.ax + j)) = v at ld ⊢
  iterate 18 xv
  have n1 := x1.step (x := fun j => if j < 32 then Vop.op (fun j => if j < 32 then Vop.op v (s.v 4) .minu j else 0) v .eq j else 0) fun j hj => by
    simp only [hj, ite_true, Vop.op, v4 j hj, ld j]
    generalize m0 (B + (32 * i + j)) = b
    revert b; decide +kernel
  have n2 := more (x := fun j => if j < 32 then Vop.op (srlw 2 v) (s.v 0) .and j else 0) x2 x0 (fun j hj => by
    simp only [hj, ite_true, Vop.op, v0 j hj, ← ld j]; exact quarter_byte v j) (by decide +kernel) (by omega)
  have n3 := more (x := fun j => if j < 32 then Vop.op v (s.v 2) .and j else 0) x3 x0 (fun j hj => by
    simp only [hj, ite_true, Vop.op, v2 j hj, ← ld j]; exact lit_byte (v j)) (by decide +kernel) (by omega)
  have n4 := more (x := fun j => if j < 32 then Vop.op v (s.v 3) .and j else 0) x4 x0 (fun j hj => by
    simp only [hj, ite_true, Vop.op, v3 j hj, ← ld j]; exact rep_byte (v j)) (by decide +kernel) (by omega)
  have n5 := more (x := fun j => if j < 32 then Vop.op (fun j => if j < 32 then Vop.op (srlw 5 v) v .and j else 0) (s.v 1) .and j else 0) x5 x0 (fun j hj => by
    simp only [hj, ite_true, Vop.op, v1 j hj, ← ld j]; exact escBits_byte v j) (by decide +kernel) (by omega)
  xs; xj h
  · exact ih (i + 1) _ (by omega) (by omega) ⟨by dsimp only; omega, cx, hm, x0, v0, v1, v2, v3, v4, n1, n2, n3, n4, n5⟩
  · obtain rfl : N = i + 1 := by omega
    have r2 := room (· / 4) (fun k => m0 (B + k)) (by decide +kernel) (32 * (i + 1)); have r3 := room (· / 2 % 2 * 2) (fun k => m0 (B + k)) (by decide +kernel) (32 * (i + 1))
    have r4 := room (· % 2) (fun k => m0 (B + k)) (by decide +kernel) (32 * (i + 1)); have r5 := room escBits (fun k => m0 (B + k)) (by decide +kernel) (32 * (i + 1))
    refine ok_ok 24 (A := TokOk (fun k => m0 (B + k)) (32 * (i + 1))) n1 Iff.rfl hx fun _ _ _ _ m hk => ?_
    refine sum_ok .x2 (by decide) (S := total (· / 4) (fun k => m0 (B + k)) (32 * (i + 1))) n2 (by omega) fun _ _ => ?_
    refine Run.i trivial ?_; run_next
    refine sum_ok .x3 (by decide) (S := total (· / 2 % 2 * 2) (fun k => m0 (B + k)) (32 * (i + 1))) n3 (by omega) fun _ _ => ?_
    refine Run.i (by dsimp only [ok, World.More]; omega) ?_; run_next
    refine sum_ok .x4 (by decide) (S := total (· % 2) (fun k => m0 (B + k)) (32 * (i + 1))) n4 (by omega) fun _ _ => ?_
    refine Run.i (by dsimp only [ok, World.More]; omega) ?_; run_next
    refine sum_ok .x5 (by decide) (S := total escBits (fun k => m0 (B + k)) (32 * (i + 1))) n5 (by omega) fun _ _ => ?_
    refine Run.i (by dsimp only [ok, World.More]; omega) ?_; run_next
    refine Run.i trivial ?_; run_next
    refine .ret ⟨rfl, ?_, ?_, ?_, ?_⟩ <;> dsimp only
    · rw [le_off (by omega), le_off (by omega)]; exact le_put8 (by omega)
    · rw [le_off (by omega)]; exact le_put8 (by omega)
    · exact le_put8 (by omega)
    · rw [le_off (by omega), le_off (by omega), le_off (by omega)]; exact hk

/-! ### The whole functions -/
/-- How amd64 gives its counts. -/
def form : Form := ⟨2, 4, true⟩
/-- A constant in all bytes, as the entry block makes it. -/
theorem const {n : Nat} : All (fun _ => (if 0 < 4 then byteOf n 0 else 0)) (BitVec.ofNat 8 n) := fun j _ => by
  apply BitVec.eq_of_toNat_eq; rw [ite_eq_left (by decide), byteOf_zero, BitVec.toNat_ofNat]

theorem run (g : Fn) (E : Env W B (32 * N) (8 * (g.outs form - 1) + 1)) (s : St) (hm : s.m = m0) :
    Run (code g) W (Post form g W (fun k => m0 (B + k)) (32 * N)) (code g .entry) s := by
  have a0 := E.a0; have a1 := E.a1; have top := E.top; have pos : 0 < N := by have := E.pos; omega
  cases g
  case tok =>
    refine mono (P := Res4 W (fun k => m0 (B + k)) (32 * N)) (fun t ⟨a, b, c, d, e⟩ => ⟨a, b.trans (twice _ _), c.trans (odds _ _), fun h => d.trans (escBits_ok h), e⟩) ?_
    uc
    iterate 24 xv
    rw [a0, a1]; nw
    refine .jmp (tok_loop E _ 0 _ rfl pos ⟨rfl, by dsimp only; omega, hm, zeros, const, const, const, const, const, flag_zero ones, tot_zero zeros, tot_zero zeros, tot_zero zeros, tot_zero zeros⟩)
  case ll =>
    refine mono (P := Res2 id (one (· = 33)) (LLOk (fun k => m0 (B + k)) (32 * N)) W (fun k => m0 (B + k)) (32 * N)) (fun t ⟨a, b, c⟩ => ⟨a, b, c⟩) ?_
    uc
    iterate 13 xv
    rw [a0, a1]; nw
    exact .jmp (ll_loop E _ 0 _ rfl pos ⟨rfl, by dsimp only; omega, hm, zeros, const, const, flag_zero ones, tot_zero zeros, tot_zero zeros⟩)
  case off =>
    refine mono (P := Res2 (· / 8) (one (· / 8 = 0)) (SymOk (fun k => m0 (B + k)) (32 * N)) W (fun k => m0 (B + k)) (32 * N)) (fun t ⟨a, b, c⟩ => ⟨by
      have := bits_sum (fun k => m0 (B + k)) (32 * N)
      change t.rt + le t.m W.xlo 8 = _; omega, c⟩) ?_
    uc
    iterate 16 xv
    rw [a0, a1]; nw
    exact .jmp (off_loop E _ 0 _ rfl pos ⟨rfl, by dsimp only; omega, hm, zeros, const, const, flag_zero ones, tot_zero zeros, tot_zero zeros⟩ const)
end Minlz.Simd.Count.AMD64
