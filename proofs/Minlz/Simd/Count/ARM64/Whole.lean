import Minlz.Simd.Count.ARM64.Rows
import Minlz.Simd.Count.ARM64.Code
/-! The NEON functions that count what the streams of a SIMD block use, on the proof's machine. They take blocks of up to 126 rows of 16
bytes, count in lanes of one and two bytes, and add these up after each block. -/
namespace Minlz.Simd.Count.ARM64
open Minlz.Asm Minlz.Simd
set_option linter.unusedSimpArgs false
variable {W : World} {f : Nat → Byte} {B N K : Nat} {V : Nat → Nat → St → Prop} {g : Nat → Nat}

/-- What is the same in all functions, at row `i` of a block of `l` rows that begins at row `a`, for the stream `f` at `B`: `g` is what the
code adds up in lanes of two bytes, and `V` what it has in vector registers. -/
structure Row (V : Nat → Nat → St → Prop) (f : Nat → Byte) (g : Nat → Nat) (B N a l i : Nat) (s : St) : Prop where
  ax : s.ax = B + 16 * (a + i)
  bx : s.bx + 16 * i = 16 * l
  cx : s.cx + 16 * (a + l) = 16 * N
  il : i < l
  l : l ≤ 126
  m : ∀ k, s.m (B + k) = f k
  si : s.si = total g f (16 * a)
  v : V a i s
/-- And at the start of a block. -/
structure Blk (V : Nat → Nat → St → Prop) (f : Nat → Byte) (g : Nat → Nat) (B N a : Nat) (s : St) : Prop where
  ax : s.ax = B + 16 * a
  cx : s.cx + 16 * a = 16 * N
  lt : a < N
  m : ∀ k, s.m (B + k) = f k
  si : s.si = total g f (16 * a)
  v : ∀ t, Cleared s t → V a 0 t

/-- The last instructions of each function: whether no byte is above `t`. -/
def flagI (t : Nat) : List I := [.vimm (.v 0) t, .vop .minu 16 (.v 0) (.v 1) (.v 0), .vop .eq 16 (.v 0) (.v 1) (.v 0), .movl 8 0 .dx (.v 0), .movl 8 1 .bx (.v 0),
  .and .q .dx .dx .bx, .cmp .q .dx (.i 18446744073709551615), .cset .e .dx]
theorem flag_ok {Lab : Type} {code : Lab → List (Ln Lab)} {Q : St → Prop} {c : List (Ln Lab)} {q : Nat → Byte} {t : Nat} {s : St} {A : Prop} [Decidable A] (h : Max q N (s.v 1)) (ht : t < 256)
    (hA : A ↔ ∀ k, k < 16 * N → (q k).toNat ≤ t) (g : ∀ u : St, u.dx = (if A then 1 else 0) → u.rt = s.rt → u.m = s.m → (∀ k, k ≠ 0 → u.v k = s.v k) → Run code W Q c u) :
    Run code W Q ((flagI t).map .i ++ c) s := by
  have o := (h.ok ht).trans hA.symm
  simp only [flagI, List.map_cons, List.map_nil, List.cons_append, List.nil_append]
  iterate 7 xw
  refine Run.i (Option.some_ne_none _) ?_; run_next
  refine g _ ?_ rfl rfl fun k hk => ?_
  · dsimp only [holds, Sz.opd]
    by_cases a : A
    · rw [ite_eq_left a, ite_eq_left (by rw [decide_eq_true (o.2 a)])]
    · rw [ite_eq_right a, ite_eq_right fun x => a (o.1 (of_decide_eq_true (Option.some.inj x)))]
  · dsimp only; repeat rw [ite_eq_right hk]
theorem ok_ok {Lab : Type} {code : Lab → List (Ln Lab)} {Q : St → Prop} {q : Nat → Byte} {t k : Nat} {s : St} {A : Prop} [Decidable A] (h : Max q N (s.v 1)) (ht : t < 256)
    (hA : A ↔ ∀ k, k < 16 * N → (q k).toNat ≤ t) (hr : W.xhi = W.xlo + (k + 1))
    (g : ∀ u : St, u.rt = s.rt → le u.m (W.xlo + k) 1 = (if A then 1 else 0) → (∀ a n, a + n ≤ W.xlo + k → le u.m a n = le s.m a n) → Q u) :
    Run code W Q ((flagI t).map .i ++ [.i (.res 1 k .dx), .ret]) s := by
  refine flag_ok h ht hA fun u dx rt m _ => ?_
  refine Run.i (by dsimp only [ok, World.More]; omega) ?_; run_next
  refine .ret (g _ rt ?_ fun a n ha => ?_)
  · dsimp only; rw [le_put1, dx]; split <;> rfl
  · dsimp only; rw [m]; exact le_off (by omega)

/-- The start of a block, which is the same in all functions. -/
theorem block {a : Nat} {s : St} {Lab : Type} {code : Lab → List (Ln Lab)} {Q : St → Prop} {c : List (Ln Lab)} (E : Env W B (16 * N) K) (H : Blk V f g B N a s)
    (k : ∀ (l : Nat) (t : St), Row V f g B N a l 0 t → t.di = s.di → t.r8 = s.r8 → t.r9 = s.r9 → t.g = s.g → t.r11 = s.r11 → t.r12 = s.r12 → Run code W Q c t) :
    Run code W Q ([.vop .eor 16 (.v 2) (.v 2) (.v 2), .vop .eor 16 (.v 3) (.v 3) (.v 3), .vop .eor 16 (.v 4) (.v 4) (.v 4), .vop .eor 16 (.v 5) (.v 5) (.v 5),
      .mov .q .bx (.i 2016), .cmp .q .cx (.r .bx), .csel .b .q .bx .cx .bx, .sub .cx .cx (.r .bx)].map .i ++ c) s := by
  obtain ⟨ax, cx, ha, hm, si, v⟩ := H
  have top := E.top
  simp only [List.map_cons, List.map_nil, List.cons_append, List.nil_append]
  iterate 6 xw
  refine Run.i (Option.some_ne_none _) ?_; run_next
  xw
  refine k (min (s.cx / 16) 126) _ ⟨?_, ?_, ?_, ?_, ?_, hm, si, v _ ⟨fun j hj => ⟨zeros j hj, zeros j hj, zeros j hj, zeros j hj⟩, rfl, rfl, rfl, rfl, fun k hk => far hk⟩⟩ rfl rfl rfl rfl rfl rfl
  · exact ax
  all_goals (try dsimp only [holds]); (try simp only [Option.some.injEq, decide_eq_true_eq]); (try split) <;> omega

/-- How arm64 gives its counts. -/
def form : Form := ⟨1, 1, false⟩
/-- The load of a row, after which `row` is what the function does with it; `k` goes on from there. -/
theorem Row.load {a l i : Nat} {s : St} {Lab : Type} {code : Lab → List (Ln Lab)} {Q : St → Prop} {c : List (Ln Lab)} (E : Env W B (16 * N) K) (H : Row V f g B N a l i s)
    (k : ∀ t, t = { s with x0 := fun j => s.m (s.ax + j), ax := s.ax + 16 } → (∀ j, j < 16 → t.x0 j = f (16 * (a + i) + j)) → Run code W Q c t) : Run code W Q (.i (.ldxp .x0 .ax 16) :: c) s := by
  have slo := E.slo; have shi := E.shi; have ax := H.ax; have cx := H.cx; have il := H.il; have top := E.top
  refine Run.i (by run_ok; exact .inr (.inl ⟨by omega, by omega⟩)) ?_
  run_next; nw
  refine k _ rfl fun j _ => ?_
  dsimp only; rw [ax, Nat.add_assoc, H.m]
/-- The registers after a row, for the next one; and the row after which there is none. -/
theorem Row.more {a l i : Nat} {s t : St} (E : Env W B (16 * N) K) (H : Row V f g B N a l i s) (hn : s.bx ≠ 16) (ax : t.ax = s.ax + 16)
    (bx : t.bx = (((s.bx : Int) - (16 : Nat)) % W64).toNat) (cx : t.cx = s.cx) (m : t.m = s.m) (si : t.si = s.si) (v : V a (i + 1) t) : Row V f g B N a l (i + 1) t := by
  obtain ⟨h1, h2, h3, h4, h5, h6, h7, _⟩ := H; have top := E.top
  exact ⟨by omega, by omega, by omega, by omega, h5, fun k => by rw [m, h6], si.trans h7, v⟩
theorem Row.last {a l i : Nat} {s : St} (E : Env W B (16 * N) K) (H : Row V f g B N a l i s) (hn : s.bx = 16) : l = i + 1 ∧ s.ax + 16 = B + 16 * (a + l) := by
  have := H.ax; have := H.bx; have := H.cx; have := H.il; have top := E.top; omega
/-- An addition to a sum, which stays small. -/
theorem add_sum {n n' x y : Nat} (h : ∀ b : Byte, g b.toNat ≤ 255) (hn : n' < 281474976710656) (hx : x = total g f n) (hy : y + total g f n = total g f n') :
    (x + y) % W64 = total g f n' := by
  have := room g f h n'; omega
/-- What a block's loop leaves alone. -/
structure Fix (s t : St) : Prop where
  cx : t.cx = s.cx
  si : t.si = s.si
  di : t.di = s.di
  r8 : t.r8 = s.r8
  r9 : t.r9 = s.r9
  g : t.g = s.g
  m : t.m = s.m
  r11 : t.r11 = s.r11
  r12 : t.r12 = s.r12
/-- The loop over the rows of a block, given what the function does with one row, and what follows the last one. -/
theorem loop_ok {Lab : Type} {code : Lab → List (Ln Lab)} {Q : St → Prop} {loop : Lab} {rowI : List I} {c : List (Ln Lab)} {a l : Nat} {s0 : St} (E : Env W B (16 * N) K)
    (hl : code loop = .i (.ldxp .x0 .ax 16) :: (rowI.map .i ++ .i (.subs .bx .bx (.i 16)) :: .jcc .ne loop :: c))
    (row : ∀ {a i s c}, V a i s → i < 127 → (∀ j, j < 16 → s.x0 j = f (16 * (a + i) + j)) → (∀ t, V a (i + 1) t → Same s t → Run code W Q c t) → Run code W Q (rowI.map .i ++ c) s)
    (same : ∀ {a i s t}, V a i s → t.v = s.v → V a i t)
    (last : ∀ t, Fix s0 t → t.ax = B + 16 * (a + l) → V a l t → Run code W Q c t) :
    ∀ (d i : Nat) (s : St), l - i = d → Fix s0 s → Row V f g B N a l i s → Run code W Q (code loop) s := by
  intro d
  induction d with
  | zero => intro i s h _ H; have := H.il; omega
  | succ d ih =>
  intro i s hd F H
  have il := H.il; have l126 := H.l; have bx := H.bx; have top := E.top
  rw [hl]
  refine H.load E fun t0 e0 ld => ?_
  refine row (same H.v (by rw [e0])) (by omega) ld fun t v e => ?_
  have rt := e.r; have m := e.m; rw [e0] at rt m
  have e1 := rt .ax; have e2 := rt .bx; have e3 := rt .cx; have e4 := rt .si; have e5 := rt .di; have e6 := rt .r8; have e7 := rt .r9; have e9 := rt .r11; have e10 := rt .r12
  have e8 : t.g = s.g := funext fun n => rt (.g n)
  dsimp only [St.get] at e1 e2 e3 e4 e5 e6 e7 e9 e10 m
  have F' : Fix s0 t := ⟨e3.trans F.cx, e4.trans F.si, e5.trans F.di, e6.trans F.r8, e7.trans F.r9, e8.trans F.g, m.trans F.m, e9.trans F.r11, e10.trans F.r12⟩
  refine Run.i trivial ?_; run_next
  xj h
  · exact ih (i + 1) _ (by omega) ⟨F'.cx, F'.si, F'.di, F'.r8, F'.r9, F'.g, F'.m, F'.r11, F'.r12⟩ (H.more E (by omega) e1 (by dsimp only; rw [e2]) e3 m e4 (same v rfl))
  · obtain ⟨rfl, ax⟩ := H.last E (by omega)
    exact last _ ⟨F'.cx, F'.si, F'.di, F'.r8, F'.r9, F'.g, F'.m, F'.r11, F'.r12⟩ (e1.trans ax) (same v rfl)

/-! ### Literal lengths -/
theorem ll_block (E : Env W B (16 * N) 9) : ∀ (d a : Nat) (s : St), N - a ≤ d → Blk (LL f) f id B N a s → s.di = total (one (· = 33)) f (16 * a) →
    Run (code .ll) W (Post form .ll W f (16 * N)) (code .ll .block) s
  | 0, a, s, hd, H, _ => by have := H.lt; omega
  | d + 1, a, s, hd, H, di => by
    have top := E.top; have hx := E.res
    refine block (code := code .ll) (c := [.jmp .loop]) E H fun l t R e1 _ _ _ _ _ => .jmp ?_
    refine loop_ok (rowI := llI) (s0 := t) E rfl (fun H hi ld k => H.row hi ld k) (fun v e => ⟨e ▸ v.v1, e ▸ v.v2, e ▸ v.v3, e ▸ v.v8, e ▸ v.v9⟩) (fun u F ax v => ?_) _ 0 t rfl ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩ R
    have cx := R.cx; have l126 := R.l; have ucx := F.cx; have il := R.il
    iterate 6 xw
    rw [add_sum (g := id) (n := 16 * a) (by decide +kernel) (by omega) (F.si.trans R.si) (v.v2.out (by omega)),
      add_sum (g := one (· = 33)) (n := 16 * a) (by decide +kernel) (by omega) (F.di.trans (e1.trans di)) (v.v3.out (by omega))]
    xj h
    · exact ll_block E d (a + l) _ (by omega) ⟨ax, by dsimp only; omega, by omega, fun k => by dsimp only; rw [F.m, R.m], rfl, fun _ c => .zero c v.v1 v.v8 v.v9⟩ rfl
    · obtain rfl : N = a + l := by omega
      have r := room (one (· = 33)) f (by decide +kernel) (16 * (a + l))
      xw
      refine Run.i (by dsimp only [ok, World.More]; omega) ?_; run_next
      refine ok_ok (t := 32) (k := 8) (A := LLOk f (16 * (a + l))) v.v1 (by decide) ?_ hx fun u rt ok kept => ⟨rt, ?_, ok⟩
      · exact forall_congr' fun k => forall_congr' fun _ => (wrap_byte (h := 32) (by decide) _).symm
      · exact (kept W.xlo 8 (by omega)).trans (le_put8 (by omega))

/-! ### Offset symbols -/
theorem off_block (E : Env W B (16 * N) 1) : ∀ (d a : Nat) (s : St), N - a ≤ d → Blk (Off f) f (fun s => max (s / 8) 1) B N a s → s.g 0 = 16 * N →
    Run (code .off) W (Post form .off W f (16 * N)) (code .off .block) s
  | 0, a, s, hd, H, _ => by have := H.lt; omega
  | d + 1, a, s, hd, H, g0 => by
    have top := E.top; have hx := E.res
    refine block (code := code .off) (c := [.jmp .loop]) E H fun l t R _ _ _ eg _ _ => .jmp ?_
    refine loop_ok (rowI := offI) (s0 := t) E rfl (fun H hi ld k => H.row hi ld k) (fun v e => ⟨e ▸ v.v1, e ▸ v.v2, e ▸ v.v8⟩) (fun u F ax v => ?_) _ 0 t rfl ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩ R
    have cx := R.cx; have l126 := R.l; have ucx := F.cx; have il := R.il
    have ug : u.g 0 = 16 * N := by rw [F.g, eg, g0]
    iterate 3 xw
    rw [add_sum (g := fun s => max (s / 8) 1) (n := 16 * a) (by decide +kernel) (by omega) (F.si.trans R.si) (v.v2.out (by omega))]
    xj h
    · exact off_block E d (a + l) _ (by omega) ⟨ax, by dsimp only; omega, by omega, fun k => by dsimp only; rw [F.m, R.m], rfl, fun _ c => .zero c v.v1 v.v8⟩ ug
    · obtain rfl : N = a + l := by omega
      have r := room (fun s => max (s / 8) 1) f (by decide +kernel) (16 * (a + l))
      have b := bits_max f (16 * (a + l))
      iterate 2 xw
      refine ok_ok (t := 174) (k := 0) (A := SymOk f (16 * (a + l))) v.v1 (by decide) ?_ hx fun u rt ok kept => ⟨rt.trans ?_, ok⟩
      · exact forall_congr' fun k => forall_congr' fun _ => (wrap_byte (h := 174) (by decide) _).symm
      · dsimp only; rw [ug]; omega

/-! ### Tokens -/
/-- The other three sums. -/
structure TokSums (f : Nat → Byte) (a : Nat) (s : St) : Prop where
  di : s.di = total (· / 2 % 2 * 2) f (16 * a)
  r8 : s.r8 = total (· % 2) f (16 * a)
  r9 : s.r9 = total (one (· / 4 = 33)) f (16 * a)
theorem tok_block (E : Env W B (16 * N) 25) : ∀ (d a : Nat) (s : St), N - a ≤ d → Blk (Tok f) f (· / 4) B N a s → TokSums f a s →
    Run (code .tok) W (Post form .tok W f (16 * N)) (code .tok .block) s
  | 0, a, s, hd, H, _ => by have := H.lt; omega
  | d + 1, a, s, hd, H, ⟨di, r8, r9⟩ => by
    have top := E.top; have hx := E.res
    refine block (code := code .tok) (c := [.jmp .loop]) E H fun l t R e1 e2 e3 _ _ _ => .jmp ?_
    refine loop_ok (rowI := tokI) (s0 := t) E rfl (fun H hi ld k => H.row hi ld k) (fun v e => ⟨e ▸ v.v1, e ▸ v.v2, e ▸ v.v3, e ▸ v.v4, e ▸ v.v5, e ▸ v.v7, e ▸ v.v8, e ▸ v.v9⟩) (fun u F ax v => ?_) _ 0 t rfl ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩ R
    have cx := R.cx; have l126 := R.l; have ucx := F.cx; have il := R.il
    iterate 12 xw
    rw [add_sum (g := (· / 4)) (n := 16 * a) (by decide +kernel) (by omega) (F.si.trans R.si) (v.v2.out (by omega)),
      add_sum (g := (· / 2 % 2 * 2)) (n := 16 * a) (by decide +kernel) (by omega) (F.di.trans (e1.trans di)) (v.v3.out (by omega)),
      add_sum (g := (· % 2)) (n := 16 * a) (by decide +kernel) (by omega) (F.r8.trans (e2.trans r8)) (v.v4.out (by omega)),
      add_sum (g := one (· / 4 = 33)) (n := 16 * a) (by decide +kernel) (by omega) (F.r9.trans (e3.trans r9)) (v.v5.out (by omega))]
    xj h
    · exact tok_block E d (a + l) _ (by omega) ⟨ax, by dsimp only; omega, by omega, fun k => by dsimp only; rw [F.m, R.m], rfl, fun _ c => .zero c v.v1 v.v7 v.v8 v.v9⟩ ⟨rfl, rfl, rfl⟩
    · obtain rfl : N = a + l := by omega
      have r3 := room (· / 2 % 2 * 2) f (by decide +kernel) (16 * (a + l)); have t := twice f (16 * (a + l))
      have r4 := room (· % 2) f (by decide +kernel) (16 * (a + l)); have r5 := room (one (· / 4 = 33)) f (by decide +kernel) (16 * (a + l))
      iterate 2 xw
      iterate 3 (refine Run.i (by dsimp only [ok, World.More]; omega) ?_; run_next)
      refine ok_ok (t := 135) (k := 24) (A := TokOk f (16 * (a + l))) v.v1 (by decide) Iff.rfl hx fun u rt ok kept => ⟨rt, ?_, ?_, fun _ => ?_, ok⟩
      · refine (kept W.xlo 8 (by omega)).trans ?_
        dsimp only; rw [le_off (by omega), le_off (by omega)]; exact (le_put8 (by omega)).trans (by simp only [form]; omega)
      · refine (kept (W.xlo + 8) 8 (by omega)).trans ?_
        dsimp only; rw [le_off (by omega)]; exact (le_put8 (by omega)).trans (odds _ _)
      · refine (kept (W.xlo + 16) 8 (by omega)).trans ?_
        dsimp only; exact (le_put8 (by omega)).trans (by simp only [form]; omega)

/-! ### Tokens of a block with a phrase book -/
/-- The other two sums. -/
structure EntSums (f : Nat → Byte) (a : Nat) (s : St) : Prop where
  tok : TokSums f a s
  r11 : s.r11 = total (one (136 ≤ ·)) f (16 * a)
  r12 : s.r12 = total entCode f (16 * a)
/-- What is known of the vectors before a block clears the last two. -/
structure Ent0 (f : Nat → Byte) (a i : Nat) (s : St) : Prop where
  tok : Tok f a i s
  v18 : Nul (fun k => 136 ≤ (f k).toNat → (f k).toNat % 2 = 0) (a + i) (s.v 18)
  v24 : All (s.v 24) 136
theorem Ent0.zero {s t : St} {a : Nat} (c : Cleared s t) (v1 : Max f a (s.v 1)) (v7 : All (s.v 7) 33) (v8 : All (s.v 8) 1) (v9 : All (s.v 9) 2)
    (v18 : Nul (fun k => 136 ≤ (f k).toNat → (f k).toNat % 2 = 0) a (s.v 18)) (v24 : All (s.v 24) 136) : Ent0 f a 0 t :=
  ⟨.zero c v1 v7 v8 v9, c.hi 18 (by decide) ▸ v18, c.hi 24 (by decide) ▸ v24⟩
/-- Both conditions on the tokens. -/
theorem ent_all {n : Nat} : EntOk f n ↔ (∀ k, k < n → (f k).toNat ≤ 199) ∧ ∀ k, k < n → 136 ≤ (f k).toNat → (f k).toNat % 2 = 0 :=
  ⟨fun h => ⟨fun k hk => (h k hk).1, fun k hk => (h k hk).2⟩, fun h k hk => ⟨h.1 k hk, h.2 k hk⟩⟩
theorem both {A C D E : Prop} [Decidable A] [Decidable C] [Decidable D] (hc : C ↔ ¬ E) (hd : D ↔ A ∧ E) : (if C then 0 else if A then 1 else 0) % 256 = if D then 1 else 0 := by
  by_cases a : A <;> by_cases e : E <;> simp [a, e, hc, hd]
theorem ent_block (E : Env W B (16 * N) 41) : ∀ (d a : Nat) (s : St), N - a ≤ d → Blk (Ent0 f) f (· / 4) B N a s → EntSums f a s →
    Run (code .ent) W (Post form .ent W f (16 * N)) (code .ent .block) s
  | 0, a, s, hd, H, _ => by have := H.lt; omega
  | d + 1, a, s, hd, H, ⟨⟨di, r8, r9⟩, r11, r12⟩ => by
    have top := E.top; have hx := E.res
    refine block (code := code .ent) (c := [.i (.vop .eor 16 (.v 19) (.v 19) (.v 19)), .i (.vop .eor 16 (.v 20) (.v 20) (.v 20)), .jmp .loop]) E H fun l t0 R0 e1 e2 e3 _ e4 e5 => ?_
    have v0 := R0.v
    xw; xw
    refine .jmp ?_
    generalize ht : ({ t0 with v := _ } : St) = t
    have R : Row (Ent f) f (· / 4) B N a l 0 t := by
      subst ht
      exact ⟨R0.ax, R0.bx, R0.cx, R0.il, R0.l, R0.m, R0.si, ⟨v0.tok.v1, v0.tok.v2, v0.tok.v3, v0.tok.v4, v0.tok.v5, v0.tok.v7, v0.tok.v8, v0.tok.v9⟩, v0.v18, .zero zeros, .zero zeros, v0.v24⟩
    replace e1 : t.di = s.di := by subst ht; exact e1
    replace e2 : t.r8 = s.r8 := by subst ht; exact e2
    replace e3 : t.r9 = s.r9 := by subst ht; exact e3
    replace e4 : t.r11 = s.r11 := by subst ht; exact e4
    replace e5 : t.r12 = s.r12 := by subst ht; exact e5
    clear ht v0 R0
    refine loop_ok (rowI := tokI ++ entI) (s0 := t) E rfl (fun H hi ld k => H.row hi ld k)
      (fun ⟨v, a, b, c, d⟩ e => ⟨⟨e ▸ v.v1, e ▸ v.v2, e ▸ v.v3, e ▸ v.v4, e ▸ v.v5, e ▸ v.v7, e ▸ v.v8, e ▸ v.v9⟩, e ▸ a, e ▸ b, e ▸ c, e ▸ d⟩) (fun u F ax ⟨v, v18, v19, v20, v24⟩ => ?_) _ 0 t rfl ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩ R
    have cx := R.cx; have l126 := R.l; have ucx := F.cx; have il := R.il
    iterate 18 xw
    rw [add_sum (g := (· / 4)) (n := 16 * a) (by decide +kernel) (by omega) (F.si.trans R.si) (v.v2.out (by omega)),
      add_sum (g := (· / 2 % 2 * 2)) (n := 16 * a) (by decide +kernel) (by omega) (F.di.trans (e1.trans di)) (v.v3.out (by omega)),
      add_sum (g := (· % 2)) (n := 16 * a) (by decide +kernel) (by omega) (F.r8.trans (e2.trans r8)) (v.v4.out (by omega)),
      add_sum (g := one (· / 4 = 33)) (n := 16 * a) (by decide +kernel) (by omega) (F.r9.trans (e3.trans r9)) (v.v5.out (by omega)),
      add_sum (g := one (136 ≤ ·)) (n := 16 * a) (by decide +kernel) (by omega) (F.r11.trans (e4.trans r11)) (v19.out (by omega)),
      add_sum (g := entCode) (n := 16 * a) (by decide +kernel) (by omega) (F.r12.trans (e5.trans r12)) (v20.out (by omega))]
    xj h
    · exact ent_block E d (a + l) _ (by omega) ⟨ax, by dsimp only; omega, by omega, fun k => by dsimp only; rw [F.m, R.m], rfl, fun _ c => .zero c v.v1 v.v7 v.v8 v.v9 v18 v24⟩ ⟨⟨rfl, rfl, rfl⟩, rfl, rfl⟩
    · obtain rfl : N = a + l := by omega
      have r3 := room (· / 2 % 2 * 2) f (by decide +kernel) (16 * (a + l)); have t2 := twice f (16 * (a + l))
      have r4 := room (· % 2) f (by decide +kernel) (16 * (a + l)); have r5 := room (one (· / 4 = 33)) f (by decide +kernel) (16 * (a + l))
      have r6 := room (one (136 ≤ ·)) f (by decide +kernel) (16 * (a + l)); have r7 := room entCode f (by decide +kernel) (16 * (a + l))
      xw
      iterate 5 (refine Run.i (by dsimp only [ok, World.More]; omega) ?_; run_next)
      refine flag_ok (t := 199) (A := ∀ k, k < 16 * (a + l) → (f k).toNat ≤ 199) v.v1 (by decide) Iff.rfl fun u dx rt m hv => ?_
      have z := v18.all
      iterate 4 xw
      refine Run.i (Option.some_ne_none _) ?_; dsimp only [next, N.next, St.set, St.get]
      refine Run.i (by dsimp only [ok, World.More]; omega) ?_; run_next
      refine .ret ⟨rt, ?_, ?_, ?_, ?_, ?_, ?_⟩ <;> dsimp only
      · rw [le_off (by omega), m]; dsimp only; rw [le_off (by omega), le_off (by omega), le_off (by omega), le_off (by omega)]; exact (le_put8 (by omega)).trans t2
      · rw [le_off (by omega), m]; dsimp only; rw [le_off (by omega), le_off (by omega), le_off (by omega)]; exact (le_put8 (by omega)).trans (odds _ _)
      · rw [le_off (by omega), m]; dsimp only; rw [le_off (by omega), le_off (by omega)]; exact le_put8 (by omega)
      · rw [le_off (by omega), m]; dsimp only; rw [le_off (by omega)]; exact le_put8 (by omega)
      · rw [le_off (by omega), m]; exact le_put8 (by omega)
      · refine le_put1.trans ?_
        rw [hv 18 (by decide), dx]
        dsimp only [holds, Sz.opd]
        refine both (E := ∀ k, k < 16 * (a + l) → 136 ≤ (f k).toNat → (f k).toNat % 2 = 0) ?_ ent_all
        refine Iff.trans ?_ (not_congr z)
        simp only [Fin.isValue, Fin.reduceEq, ite_false, Option.map_some, Option.some.injEq, Bool.not_eq_true', decide_eq_false_iff_not]

theorem run {m0 : Nat → Byte} (g : Fn) (E : Env W B (16 * N) (8 * (g.outs form - 1) + 1)) (s : St) (hm : s.m = m0) :
    Run (code g) W (Post form g W (fun k => m0 (B + k)) (16 * N)) (code g .entry) s := by
  have a0 := E.a0; have a1 := E.a1; have pos : 0 < N := by have := E.pos; omega
  have m : ∀ k, s.m (B + k) = m0 (B + k) := fun k => by rw [hm]
  cases g <;> uc
  case tok => iterate 10 xw
              exact .jmp (tok_block E _ 0 _ (Nat.le_refl _) ⟨a0, a1, pos, m, rfl, fun _ c => .zero c (.zero zeros) const const const⟩ ⟨rfl, rfl, rfl⟩)
  case ll => iterate 9 xw
             exact .jmp (ll_block E _ 0 _ (Nat.le_refl _) ⟨a0, a1, pos, m, rfl, fun _ c => .zero c (.zero zeros) const const⟩ rfl)
  case ent => iterate 14 xw
              exact .jmp (ent_block E _ 0 _ (Nat.le_refl _) ⟨a0, a1, pos, m, rfl, fun _ c => .zero c (.zero zeros) const const const (.zero zeros) const⟩ ⟨⟨rfl, rfl, rfl⟩, rfl, rfl⟩)
  case off => iterate 9 xw
              exact .jmp (off_block E _ 0 _ (Nat.le_refl _) ⟨a0, a1, pos, m, rfl, fun _ c => .zero c (.zero zeros) const⟩ a1)
end Minlz.Simd.Count.ARM64
