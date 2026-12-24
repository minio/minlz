import Minlz.Simd.Count.Sums
import Minlz.Simd.Count.ARM64.Code
/-! The NEON functions that count what the streams of a SIMD block use, on the proof's machine. They take blocks of up to 126 rows of 16
bytes, count in lanes of one and two bytes, and add these up after each block. -/
namespace Minlz.Simd.Count.ARM64
open Minlz.Asm Minlz.Simd
set_option linter.unusedSimpArgs false
variable {W : World} {m0 : Nat → Byte} {B N K : Nat}

/-- `xv`, after which what is known of the vector registers is found by their numbers. -/
macro "xw" : tactic => `(tactic| (xv; try simp only [Fin.isValue, Fin.reduceEq, ite_true, ite_false]))

/-- The first 16 bytes of a register are `c`. -/
def All (x : Nat → Byte) (c : Byte) : Prop := ∀ j, j < 16 → x j = c
theorem zeros {x : Nat → Byte} : All (fun j => if j < 16 then Vop.op x x .eor j else 0) 0 := fun j hj => by dsimp only; rw [ite_eq_left hj]; exact BitVec.xor_self
theorem const {n : Nat} : All (fun _ => BitVec.ofNat 8 n) (BitVec.ofNat 8 n) := fun _ _ => rfl

/-- What is the same in all three functions, at row `i` of a block of `l` rows that begins at row `a`: `q` is what the code compares with
the limit, and `g` what it adds up in lanes of two bytes. -/
structure Row (m0 : Nat → Byte) (q : Nat → Byte) (g : Nat → Nat) (B N a l i : Nat) (s : St) : Prop where
  ax : s.ax = B + 16 * (a + i)
  bx : s.bx + 16 * i = 16 * l
  cx : s.cx + 16 * (a + l) = 16 * N
  il : i < l
  l : l ≤ 126
  m : s.m = m0
  si : s.si = total g (fun k => m0 (B + k)) (16 * a)
  v8 : All (s.v 8) 1
  v1 : Max q (a + i) (s.v 1)
  v2 : Wide g (fun k => m0 (B + k)) a i (s.v 2)
/-- And at the start of a block. -/
structure Blk (m0 : Nat → Byte) (q : Nat → Byte) (g : Nat → Nat) (B N a : Nat) (s : St) : Prop where
  ax : s.ax = B + 16 * a
  cx : s.cx + 16 * a = 16 * N
  lt : a < N
  m : s.m = m0
  si : s.si = total g (fun k => m0 (B + k)) (16 * a)
  v8 : All (s.v 8) 1
  v1 : Max q a (s.v 1)

/-- The load of a row. -/
macro "row" E:ident H:ident : tactic => `(tactic| (
  refine Run.i (by have := ($E).slo; have := ($E).shi; have := ($H).ax; have := ($H).cx; have := ($H).il; run_ok; exact .inr (.inl ⟨by omega, by omega⟩)) ?_
  run_next))

/-- The last instructions of each function: whether no byte is above `t`. -/
def okI (t k : Nat) : List I := [.vimm (.v 0) t, .vop .minu 16 (.v 0) (.v 1) (.v 0), .vop .eq 16 (.v 0) (.v 1) (.v 0), .movl 8 0 .dx (.v 0), .movl 8 1 .bx (.v 0),
  .and .q .dx .dx .bx, .cmp .q .dx (.i 18446744073709551615), .cset .e .dx, .res 1 k .dx]
theorem ok_ok {Lab : Type} {code : Lab → List (Ln Lab)} {Q : St → Prop} {q : Nat → Byte} {t k : Nat} {s : St} {A : Prop} [Decidable A] (h : Max q N (s.v 1)) (ht : t < 256)
    (hA : A ↔ ∀ k, k < 16 * N → (q k).toNat ≤ t) (hr : W.xhi = W.xlo + (k + 1))
    (g : ∀ u : St, u.rt = s.rt → le u.m (W.xlo + k) 1 = (if A then 1 else 0) → (∀ a n, a + n ≤ W.xlo + k → le u.m a n = le s.m a n) → Q u) :
    Run code W Q ((okI t k).map .i ++ [.ret]) s := by
  have o := (h.ok ht).trans hA.symm
  simp only [okI, List.map_cons, List.map_nil, List.cons_append, List.nil_append]
  iterate 7 xw
  refine Run.i (Option.some_ne_none _) ?_; run_next
  refine Run.i (by dsimp only [ok, World.More]; omega) ?_; run_next
  refine .ret (g _ rfl ?_ fun a n ha => ?_)
  · dsimp only; rw [le_put1]; dsimp only [holds, Sz.opd]
    by_cases a : A
    · rw [ite_eq_left a, ite_eq_left (by rw [decide_eq_true (o.2 a)])]
    · rw [ite_eq_right a, ite_eq_right fun x => a (o.1 (of_decide_eq_true (Option.some.inj x)))]
  · dsimp only; exact le_off (by omega)

/-- The start of a block, which is the same in all three functions. -/
theorem block {q : Nat → Byte} {g : Nat → Nat} {a : Nat} {s : St} {Lab : Type} {code : Lab → List (Ln Lab)} {Q : St → Prop} {loop : Lab} (E : Env W B (16 * N) K) (H : Blk m0 q g B N a s)
    (k : ∀ (l : Nat) (t : St), Row m0 q g B N a l 0 t → (∀ j, j < 16 → t.v 3 j = 0 ∧ t.v 4 j = 0 ∧ t.v 5 j = 0) → t.di = s.di → t.r8 = s.r8 → t.r9 = s.r9 → t.g = s.g → t.v 7 = s.v 7 → t.v 9 = s.v 9 →
      Run code W Q (code loop) t) :
    Run code W Q ([.vop .eor 16 (.v 2) (.v 2) (.v 2), .vop .eor 16 (.v 3) (.v 3) (.v 3), .vop .eor 16 (.v 4) (.v 4) (.v 4), .vop .eor 16 (.v 5) (.v 5) (.v 5),
      .mov .q .bx (.i 2016), .cmp .q .cx (.r .bx), .csel .b .q .bx .cx .bx, .sub .cx .cx (.r .bx)].map .i ++ [.jmp loop]) s := by
  obtain ⟨ax, cx, ha, hm, si, v8, v1⟩ := H
  have top := E.top
  simp only [List.map_cons, List.map_nil, List.cons_append, List.nil_append]
  iterate 6 xw
  refine Run.i (Option.some_ne_none _) ?_; run_next
  xw
  refine .jmp (k (min (s.cx / 16) 126) _ ⟨?_, ?_, ?_, ?_, ?_, hm, si, v8, v1, Wide.zero zeros⟩ (fun j hj => ⟨zeros j hj, zeros j hj, zeros j hj⟩) rfl rfl rfl rfl rfl rfl)
  · exact ax
  all_goals (try dsimp only [holds]); (try simp only [Option.some.injEq, decide_eq_true_eq]); (try split) <;> omega

/-! ### What a row does -/
/-- How arm64 gives its counts. -/
def form : Form := ⟨1, 1, false⟩
/-- The byte less 1, where 0 becomes 255. -/
abbrev less (m0 : Nat → Byte) (B k : Nat) : Byte := m0 (B + k) - 1
theorem shr_byte {x : Nat → Byte} {k j : Nat} : (lanes 1 (fun i => lane 1 x i / 2 ^ k) j).toNat = (x j).toNat / 2 ^ k := by
  rw [lanes, Nat.div_one, Nat.mod_one, lane_one, byteOf_zero]; exact Nat.mod_eq_of_lt (Nat.lt_of_le_of_lt (Nat.div_le_self ..) (BitVec.isLt _))
/-- The registers after a row, for the next one; and the row after which there is none. -/
theorem Row.more {q : Nat → Byte} {g : Nat → Nat} {a l i : Nat} {s t : St} (E : Env W B (16 * N) K) (H : Row m0 q g B N a l i s) (hn : s.bx ≠ 16) (ax : t.ax = (s.ax + 16) % W64)
    (bx : t.bx = (((s.bx : Int) - (16 : Nat)) % W64).toNat) (cx : t.cx = s.cx) (m : t.m = s.m) (si : t.si = s.si) (v8 : t.v 8 = s.v 8) (v1 : Max q (a + (i + 1)) (t.v 1)) (v2 : Wide g (fun k => m0 (B + k)) a (i + 1) (t.v 2)) :
    Row m0 q g B N a l (i + 1) t := by
  obtain ⟨h1, h2, h3, h4, h5, h6, h7, h8, h9, h10⟩ := H; have top := E.top
  exact ⟨by omega, by omega, by omega, by omega, h5, m.trans h6, si.trans h7, v8 ▸ h8, v1, v2⟩
theorem Row.last {q : Nat → Byte} {g : Nat → Nat} {a l i : Nat} {s : St} (E : Env W B (16 * N) K) (H : Row m0 q g B N a l i s) (hn : s.bx = 16) : l = i + 1 ∧ (s.ax + 16) % W64 = B + 16 * (a + l) := by
  have := H.ax; have := H.bx; have := H.cx; have := H.il; have top := E.top; omega
/-- An addition to a sum, which stays small. -/
theorem add_sum {g : Nat → Nat} {f : Nat → Byte} {n n' x y : Nat} (h : ∀ b : Byte, g b.toNat ≤ 255) (hn : n' < 281474976710656) (hx : x = total g f n) (hy : y + total g f n = total g f n') :
    (x + y) % W64 = total g f n' := by
  have := room g f h n'; omega

/-! ### Literal lengths -/
theorem ll_loop (E : Env W B (16 * N) 9) {a l : Nat}
    (hb : a + l < N → ∀ s, Blk m0 (less m0 B) id B N (a + l) s → s.di = total (one (· = 33)) (fun k => m0 (B + k)) (16 * (a + l)) → All (s.v 9) 33 →
      Run (code .ll) W (Post form .ll W (fun k => m0 (B + k)) (16 * N)) (code .ll .block) s) :
    ∀ (d i : Nat) (s : St), l - i = d → Row m0 (less m0 B) id B N a l i s → s.di = total (one (· = 33)) (fun k => m0 (B + k)) (16 * a) → All (s.v 9) 33 →
      Narrow (one (· = 33)) 1 (fun k => m0 (B + k)) a i (s.v 3) → Run (code .ll) W (Post form .ll W (fun k => m0 (B + k)) (16 * N)) (code .ll .loop) s := by
  have top := E.top; have hx := E.res
  intro d
  induction d with
  | zero => intro i s h H; have := H.il; omega
  | succ d ih =>
  intro i s hd H di v9 v3
  have il := H.il; have l126 := H.l; have v8 := H.v8
  uc
  row E H
  have ld : ∀ j, (fun j => s.m (s.ax + j)) j = m0 (B + (16 * (a + i) + j)) := fun j => by dsimp only; rw [H.m, H.ax]; congr 1; omega
  generalize (fun j => s.m (s.ax + j)) = v at ld ⊢
  iterate 7 xw
  have n1 := H.v1.step (x := fun j => if j < 16 then Vop.op v (s.v 8) .sub j else 0) fun j hj => by
    simp only [hj, ite_true, Vop.op, v8 j hj, ld j, less]
  have n2 := H.v2.step (x := v) (fun j _ => by rw [ld]; rfl) (by omega)
  have n3 := v3.step (z := fun j => if j < 16 then Vop.op (s.v 3) (fun j => if j < 16 then Vop.op v (s.v 9) .eq j else 0) .sub j else 0) (fun j hj => by
    have := v3.2 j hj
    simp only [hj, ite_true, Vop.op, v9 j hj, ld j]; rw [sub_mask (by omega), one]; congr 1
    generalize m0 (B + (16 * (a + i) + j)) = b
    revert b; decide +kernel) (by decide +kernel)
  xj h
  · exact ih (i + 1) _ (by omega) (H.more E h rfl rfl rfl rfl rfl rfl n1 n2) di v9 n3
  · obtain ⟨rfl, ax⟩ := H.last E h
    have o2 := n2.out (by omega); have o3 := n3.out (by omega)
    have cx := H.cx
    iterate 6 xw
    rw [add_sum (g := id) (by decide +kernel) (by omega) H.si o2, add_sum (g := one (· = 33)) (by decide +kernel) (by omega) di o3]
    xj h
    · exact hb (by omega) _ ⟨ax, cx, by omega, H.m, rfl, v8, n1⟩ rfl v9
    · obtain rfl : N = a + (i + 1) := by omega
      have r := room (one (· = 33)) (fun k => m0 (B + k)) (by decide +kernel) (16 * (a + (i + 1)))
      xw
      refine Run.i (by dsimp only [ok, World.More]; omega) ?_; run_next
      refine ok_ok (t := 32) (k := 8) (A := LLOk (fun k => m0 (B + k)) (16 * (a + (i + 1)))) n1 (by decide) ?_ hx fun u rt ok kept => ⟨rt, ?_, ok⟩
      · exact forall_congr' fun k => forall_congr' fun _ => (wrap_byte (h := 32) (by decide) _).symm
      · exact (kept W.xlo 8 (by omega)).trans (le_put8 (by omega))
theorem ll_block (E : Env W B (16 * N) 9) : ∀ (d a : Nat) (s : St), N - a ≤ d → Blk m0 (less m0 B) id B N a s → s.di = total (one (· = 33)) (fun k => m0 (B + k)) (16 * a) → All (s.v 9) 33 →
    Run (code .ll) W (Post form .ll W (fun k => m0 (B + k)) (16 * N)) (code .ll .block) s
  | 0, a, s, hd, H, _, _ => by have := H.lt; omega
  | d + 1, a, s, hd, H, di, v9 => block E H fun l t R z e1 _ _ _ _ e9 =>
      ll_loop E (fun _ s H => ll_block E d (a + l) s (by have := R.il; omega) H) _ 0 t rfl R (e1.trans di) (e9 ▸ v9) (Narrow.zero fun j hj => (z j hj).1)

/-! ### Offset symbols -/
theorem off_loop (E : Env W B (16 * N) 1) {a l : Nat}
    (hb : a + l < N → ∀ s, Blk m0 (less m0 B) (fun s => max (s / 8) 1) B N (a + l) s → s.g 0 = 16 * N →
      Run (code .off) W (Post form .off W (fun k => m0 (B + k)) (16 * N)) (code .off .block) s) :
    ∀ (d i : Nat) (s : St), l - i = d → Row m0 (less m0 B) (fun s => max (s / 8) 1) B N a l i s → s.g 0 = 16 * N →
      Run (code .off) W (Post form .off W (fun k => m0 (B + k)) (16 * N)) (code .off .loop) s := by
  have top := E.top; have hx := E.res
  intro d
  induction d with
  | zero => intro i s h H; have := H.il; omega
  | succ d ih =>
  intro i s hd H g0
  have il := H.il; have l126 := H.l; have v8 := H.v8
  uc
  row E H
  have ld : ∀ j, (fun j => s.m (s.ax + j)) j = m0 (B + (16 * (a + i) + j)) := fun j => by dsimp only; rw [H.m, H.ax]; congr 1; omega
  generalize (fun j => s.m (s.ax + j)) = v at ld ⊢
  iterate 7 xw
  have n1 := H.v1.step (x := fun j => if j < 16 then Vop.op v (s.v 8) .sub j else 0) fun j hj => by
    simp only [hj, ite_true, Vop.op, v8 j hj, ld j, less]
  have n2 := H.v2.step (x := fun j => if j < 16 then Vop.op (lanes 1 fun i => lane 1 v i / 2 ^ 3) (s.v 8) .maxu j else 0) (fun j hj => by
    have := shr_byte (x := v) (k := 3) (j := j)
    rw [ld] at this
    simp only [hj, ite_true, Vop.op, v8 j hj]
    split <;> (simp only [show (1 : Byte).toNat = 1 from rfl] at *; omega)) (by omega)
  xj h
  · exact ih (i + 1) _ (by omega) (H.more E h rfl rfl rfl rfl rfl rfl n1 n2) g0
  · obtain ⟨rfl, ax⟩ := H.last E h
    have o2 := n2.out (by omega)
    have cx := H.cx
    iterate 3 xw
    rw [add_sum (g := fun s => max (s / 8) 1) (by decide +kernel) (by omega) H.si o2]
    xj h
    · exact hb (by omega) _ ⟨ax, cx, by omega, H.m, rfl, v8, n1⟩ g0
    · obtain rfl : N = a + (i + 1) := by omega
      have r := room (fun s => max (s / 8) 1) (fun k => m0 (B + k)) (by decide +kernel) (16 * (a + (i + 1)))
      have b := bits_max (fun k => m0 (B + k)) (16 * (a + (i + 1)))
      iterate 2 xw
      refine ok_ok (t := 174) (k := 0) (A := SymOk (fun k => m0 (B + k)) (16 * (a + (i + 1)))) n1 (by decide) ?_ hx fun u rt ok kept => ⟨rt.trans ?_, ok⟩
      · exact forall_congr' fun k => forall_congr' fun _ => (wrap_byte (h := 174) (by decide) _).symm
      · dsimp only; rw [g0]; omega
theorem off_block (E : Env W B (16 * N) 1) : ∀ (d a : Nat) (s : St), N - a ≤ d → Blk m0 (less m0 B) (fun s => max (s / 8) 1) B N a s → s.g 0 = 16 * N →
    Run (code .off) W (Post form .off W (fun k => m0 (B + k)) (16 * N)) (code .off .block) s
  | 0, a, s, hd, H, _ => by have := H.lt; omega
  | d + 1, a, s, hd, H, g0 => block E H fun l t R z _ _ _ eg _ _ =>
      off_loop E (fun _ s H => off_block E d (a + l) s (by have := R.il; omega) H) _ 0 t rfl R (eg ▸ g0)

/-! ### Tokens -/
/-- What the registers have besides, at the start of a block. -/
structure Tok (m0 : Nat → Byte) (B a : Nat) (s : St) : Prop where
  di : s.di = total (· / 2 % 2 * 2) (fun k => m0 (B + k)) (16 * a)
  r8 : s.r8 = total (· % 2) (fun k => m0 (B + k)) (16 * a)
  r9 : s.r9 = total (one (· / 4 = 33)) (fun k => m0 (B + k)) (16 * a)
  v7 : All (s.v 7) 33
  v9 : All (s.v 9) 2
theorem tok_loop (E : Env W B (16 * N) 25) {a l : Nat}
    (hb : a + l < N → ∀ s, Blk m0 (fun k => m0 (B + k)) (· / 4) B N (a + l) s → Tok m0 B (a + l) s →
      Run (code .tok) W (Post form .tok W (fun k => m0 (B + k)) (16 * N)) (code .tok .block) s) :
    ∀ (d i : Nat) (s : St), l - i = d → Row m0 (fun k => m0 (B + k)) (· / 4) B N a l i s → Tok m0 B a s →
      Narrow (· / 2 % 2 * 2) 2 (fun k => m0 (B + k)) a i (s.v 3) → Narrow (· % 2) 1 (fun k => m0 (B + k)) a i (s.v 4) → Narrow (one (· / 4 = 33)) 1 (fun k => m0 (B + k)) a i (s.v 5) →
      Run (code .tok) W (Post form .tok W (fun k => m0 (B + k)) (16 * N)) (code .tok .loop) s := by
  have top := E.top; have hx := E.res
  intro d
  induction d with
  | zero => intro i s h H; have := H.il; omega
  | succ d ih =>
  intro i s hd H ⟨di, r8, r9, v7, v9⟩ v3 v4 v5
  have il := H.il; have l126 := H.l; have v8 := H.v8
  uc
  row E H
  have ld : ∀ j, (fun j => s.m (s.ax + j)) j = m0 (B + (16 * (a + i) + j)) := fun j => by dsimp only; rw [H.m, H.ax]; congr 1; omega
  generalize (fun j => s.m (s.ax + j)) = v at ld ⊢
  iterate 11 xw
  have sh : ∀ j, (lanes 1 (fun i => lane 1 v i / 2 ^ 2) j).toNat = (m0 (B + (16 * (a + i) + j))).toNat / 4 := fun j => by rw [shr_byte, ld]
  have n1 := H.v1.step (x := v) fun j hj => ld j
  have n2 := H.v2.step (x := lanes 1 fun i => lane 1 v i / 2 ^ 2) (fun j _ => sh j) (by omega)
  have n3 := v3.step (z := fun j => s.v 3 j + if j < 16 then Vop.op v (s.v 9) .and j else 0) (fun j hj => by
    have := v3.2 j hj; have e := lit_byte (v j)
    rw [← ld j]; simp only [hj, ite_true, Vop.op, v9 j hj]
    rw [add_byte (by rw [show (2 : Byte) = 2#8 from rfl, e]; omega)]; congr 1) (by decide +kernel)
  have n4 := v4.step (z := fun j => s.v 4 j + if j < 16 then Vop.op v (s.v 8) .and j else 0) (fun j hj => by
    have := v4.2 j hj; have e := rep_byte (v j)
    rw [← ld j]; simp only [hj, ite_true, Vop.op, v8 j hj]
    rw [add_byte (by rw [show (1 : Byte) = 1#8 from rfl, e]; omega)]; congr 1) (by decide +kernel)
  have n5 := v5.step (z := fun j => if j < 16 then Vop.op (s.v 5) (fun j => if j < 16 then Vop.op (lanes 1 fun i => lane 1 v i / 2 ^ 2) (s.v 7) .eq j else 0) .sub j else 0) (fun j hj => by
    have := v5.2 j hj
    simp only [hj, ite_true, Vop.op, v7 j hj]; rw [sub_mask (by omega), one]; congr 1
    refine ite_congr (propext ?_) (fun _ => rfl) fun _ => rfl
    rw [decide_eq_true_eq, ← sh j]; exact ⟨fun h => by rw [h]; rfl, fun h => BitVec.eq_of_toNat_eq h⟩) (by decide +kernel)
  xj h
  · exact ih (i + 1) _ (by omega) (H.more E h rfl rfl rfl rfl rfl rfl n1 n2) ⟨di, r8, r9, v7, v9⟩ n3 n4 n5
  · obtain ⟨rfl, ax⟩ := H.last E h
    have o2 := n2.out (by omega); have o3 := n3.out (by omega); have o4 := n4.out (by omega); have o5 := n5.out (by omega)
    have cx := H.cx
    iterate 12 xw
    rw [add_sum (g := (· / 4)) (by decide +kernel) (by omega) H.si o2, add_sum (g := (· / 2 % 2 * 2)) (by decide +kernel) (by omega) di o3,
      add_sum (g := (· % 2)) (by decide +kernel) (by omega) r8 o4, add_sum (g := one (· / 4 = 33)) (by decide +kernel) (by omega) r9 o5]
    xj h
    · exact hb (by omega) _ ⟨ax, cx, by omega, H.m, rfl, v8, n1⟩ ⟨rfl, rfl, rfl, v7, v9⟩
    · obtain rfl : N = a + (i + 1) := by omega
      have r3 := room (· / 2 % 2 * 2) (fun k => m0 (B + k)) (by decide +kernel) (16 * (a + (i + 1))); have t := twice (fun k => m0 (B + k)) (16 * (a + (i + 1)))
      have r4 := room (· % 2) (fun k => m0 (B + k)) (by decide +kernel) (16 * (a + (i + 1))); have r5 := room (one (· / 4 = 33)) (fun k => m0 (B + k)) (by decide +kernel) (16 * (a + (i + 1)))
      iterate 2 xw
      iterate 3 (refine Run.i (by dsimp only [ok, World.More]; omega) ?_; run_next)
      refine ok_ok (t := 135) (k := 24) (A := TokOk (fun k => m0 (B + k)) (16 * (a + (i + 1)))) n1 (by decide) Iff.rfl hx fun u rt ok kept => ⟨rt, ?_, ?_, fun _ => ?_, ok⟩
      · refine (kept W.xlo 8 (by omega)).trans ?_
        dsimp only; rw [le_off (by omega), le_off (by omega)]; exact (le_put8 (by omega)).trans (by simp only [form]; omega)
      · refine (kept (W.xlo + 8) 8 (by omega)).trans ?_
        dsimp only; rw [le_off (by omega)]; exact (le_put8 (by omega)).trans (odds _ _)
      · refine (kept (W.xlo + 16) 8 (by omega)).trans ?_
        dsimp only; exact (le_put8 (by omega)).trans (by simp only [form]; omega)
theorem tok_block (E : Env W B (16 * N) 25) : ∀ (d a : Nat) (s : St), N - a ≤ d → Blk m0 (fun k => m0 (B + k)) (· / 4) B N a s → Tok m0 B a s →
    Run (code .tok) W (Post form .tok W (fun k => m0 (B + k)) (16 * N)) (code .tok .block) s
  | 0, a, s, hd, H, _ => by have := H.lt; omega
  | d + 1, a, s, hd, H, ⟨di, r8, r9, v7, v9⟩ => block E H fun l t R z e1 e2 e3 _ e7 e9 =>
      tok_loop E (fun _ s H => tok_block E d (a + l) s (by have := R.il; omega) H) _ 0 t rfl R ⟨e1.trans di, e2.trans r8, e3.trans r9, e7 ▸ v7, e9 ▸ v9⟩
        (Narrow.zero fun j hj => (z j hj).1) (Narrow.zero fun j hj => (z j hj).2.1) (Narrow.zero fun j hj => (z j hj).2.2)

theorem run (g : Fn) (E : Env W B (16 * N) (8 * (g.outs form - 1) + 1)) (s : St) (hm : s.m = m0) :
    Run (code g) W (Post form g W (fun k => m0 (B + k)) (16 * N)) (code g .entry) s := by
  have a0 := E.a0; have a1 := E.a1; have pos : 0 < N := by have := E.pos; omega
  cases g <;> uc
  case tok => iterate 10 xw
              exact .jmp (tok_block E _ 0 _ (Nat.le_refl _) ⟨a0, a1, pos, hm, rfl, const, Max.zero zeros⟩ ⟨rfl, rfl, rfl, const, const⟩)
  case ll => iterate 9 xw
             exact .jmp (ll_block E _ 0 _ (Nat.le_refl _) ⟨a0, a1, pos, hm, rfl, const, Max.zero zeros⟩ rfl const)
  case off => iterate 9 xw
              exact .jmp (off_block E _ 0 _ (Nat.le_refl _) ⟨a0, a1, pos, hm, rfl, const, Max.zero zeros⟩ a1)
end Minlz.Simd.Count.ARM64
