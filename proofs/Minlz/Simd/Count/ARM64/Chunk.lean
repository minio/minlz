import Minlz.Simd.Count.Record
import Minlz.Simd.Count.ARM64.Blocks
/-! The four NEON functions that count the streams of a chunk and leave the numbers in its record, on the proof's machine. -/
namespace Minlz.Simd.Count.ARM64.Record
open Minlz.Asm Minlz.Simd
set_option linter.unusedSimpArgs false

variable {W : World} {Q : St → Prop} {code : Lab → List (Ln Lab)} {m0 : Nat → Byte} {g : Part} {C B len n M : Nat} {f : Nat → Byte}

/-! ### Rows and sums -/
/-- What a sum has after `a` rows, `K` less than it counted, modulo 2^64. -/
def Less (g : Nat → Nat) (f : Nat → Byte) (K a x : Nat) : Prop := x = (total g f (16 * a) + (W64 - K)) % W64
theorem Less.add {g : Nat → Nat} {K a i x y : Nat} (hx : Less g f K a x) (hy : y + total g f (16 * a) = total g f (16 * (a + i))) : Less g f K (a + i) ((x + y) % W64) := by
  simp only [Less] at *; omega
theorem Less.nat {g : Nat → Nat} {a x : Nat} (h : ∀ b : Byte, g b.toNat ≤ 255) (hx : Less g f 0 a x) (ha : 16 * a < 281474976710700) : x = total g f (16 * a) := by
  have := room g f h (16 * a); simp only [Less] at hx; omega
theorem Less.zero {g : Nat → Nat} : Less g f 0 0 0 := by simp only [Less, Nat.mul_zero, total]

structure TokS (f : Nat → Byte) (a : Nat) (s : St) : Prop where
  si : Less (· / 4) f 0 a s.si
  di : Less (· / 2 % 2 * 2) f 0 a s.di
  r8 : Less (· % 2) f 0 a s.r8
  r9 : Less (one (· / 4 = 33)) f 0 a s.r9
def tokS : List I := [.addv 2 (.v 6) (.v 2), .movl 4 0 .r10 (.v 6), .add .q .si .si (.r .r10), .addv 1 (.v 6) (.v 3), .movl 2 0 .r10 (.v 6), .add .q .di .di (.r .r10),
  .addv 1 (.v 6) (.v 4), .movl 2 0 .r10 (.v 6), .add .q .r8 .r8 (.r .r10), .addv 1 (.v 6) (.v 5), .movl 2 0 .r10 (.v 6), .add .q .r9 .r9 (.r .r10)]
theorem tok_does : Does W Q code tokI tokS f M (ARM64.Tok f) (TokS f) where
  row H hi ld k := H.row hi ld k
  sum {a i s c} H T hi _ k := by
    simp only [tokS, List.map_cons, List.map_nil, List.cons_append, List.nil_append]
    iterate 12 xw
    exact k _ (funext fun n => by dsimp only; split <;> rfl) ⟨T.si.add (H.v2.out hi), T.di.add (H.v3.out (by omega)), T.r8.add (H.v4.out (by omega)), T.r9.add (H.v5.out (by omega))⟩ rfl rfl ⟨rfl, rfl, rfl, rfl⟩
  zero H c := .zero c H.v1 H.v7 H.v8 H.v9
  same H e := ⟨e 1 (by decide) ▸ H.v1, e 2 (by decide) ▸ H.v2, e 3 (by decide) ▸ H.v3, e 4 (by decide) ▸ H.v4, e 5 (by decide) ▸ H.v5, e 7 (by decide) ▸ H.v7, e 8 (by decide) ▸ H.v8, e 9 (by decide) ▸ H.v9⟩
  sums H e1 e2 e3 e4 := ⟨e1 ▸ H.si, e2 ▸ H.di, e3 ▸ H.r8, e4 ▸ H.r9⟩

structure LLS (f : Nat → Byte) (K a : Nat) (s : St) : Prop where
  si : Less id f K a s.si
  di : Less (one (· = 33)) f 0 a s.di
def llS : List I := [.addv 2 (.v 6) (.v 2), .movl 4 0 .r10 (.v 6), .add .q .si .si (.r .r10), .addv 1 (.v 6) (.v 3), .movl 2 0 .r10 (.v 6), .add .q .di .di (.r .r10)]
theorem ll_does {K : Nat} : Does W Q code llI llS f M (ARM64.LL f) (LLS f K) where
  row H hi ld k := H.row hi ld k
  sum {a i s c} H T hi _ k := by
    simp only [llS, List.map_cons, List.map_nil, List.cons_append, List.nil_append]
    iterate 6 xw
    exact k _ (funext fun n => by dsimp only; split <;> rfl) ⟨T.si.add (H.v2.out hi), T.di.add (H.v3.out (by omega))⟩ rfl rfl ⟨rfl, rfl, rfl, rfl⟩
  zero H c := .zero c H.v1 H.v8 H.v9
  same H e := ⟨e 1 (by decide) ▸ H.v1, e 2 (by decide) ▸ H.v2, e 3 (by decide) ▸ H.v3, e 8 (by decide) ▸ H.v8, e 9 (by decide) ▸ H.v9⟩
  sums H e1 e2 e3 e4 := ⟨e1 ▸ H.si, e2 ▸ H.di⟩

/-- The sum that offset symbols and escapes have. -/
def oneS : List I := [.addv 2 (.v 6) (.v 2), .movl 4 0 .r10 (.v 6), .add .q .si .si (.r .r10)]
theorem off_does {K : Nat} : Does W Q code offI oneS f M (ARM64.Off f) (fun a s => Less (fun s => max (s / 8) 1) f K a s.si) where
  row H hi ld k := H.row hi ld k
  sum {a i s c} H T hi _ k := by
    simp only [oneS, List.map_cons, List.map_nil, List.cons_append, List.nil_append]
    iterate 3 xw
    exact k _ (funext fun n => by dsimp only; split <;> rfl) (T.add (H.v2.out hi)) rfl rfl ⟨rfl, rfl, rfl, rfl⟩
  zero H c := .zero c H.v1 H.v8
  same H e := ⟨e 1 (by decide) ▸ H.v1, e 2 (by decide) ▸ H.v2, e 8 (by decide) ▸ H.v8⟩
  sums H e1 e2 e3 e4 := e1 ▸ H
theorem esc_does : Does W Q code escI oneS f M (fun a i s => Wide id f a i (s.v 2)) (fun a s => Less id f 0 a s.si) where
  row H hi ld k := esc_row H hi ld k
  sum {a i s c} H T hi _ k := by
    simp only [oneS, List.map_cons, List.map_nil, List.cons_append, List.nil_append]
    iterate 3 xw
    exact k _ (funext fun n => by dsimp only; split <;> rfl) (T.add (H.out hi)) rfl rfl ⟨rfl, rfl, rfl, rfl⟩
  zero _ c := .zero fun j hj => (c.z j hj).1
  same H e := e 2 (by decide) ▸ H
  sums H e1 e2 e3 e4 := e1 ▸ H

/-! ### The ends -/
/-- The load of a number of the record, or a store. -/
macro "xf" h:ident : tactic => `(tactic| (
  refine Run.i ?_ ?_
  · run_ok; nw; first | exact .inl (.inr (.inr ⟨by omega, by omega, by omega⟩)) | exact .inr (.inr ⟨by omega, by omega, by omega⟩)
  run_next; nw; try simp only [$h:ident]))
/-- The last instructions of three functions: `counted` becomes `b` if no byte is above `t`, and otherwise 0. -/
def belowI (t b : Nat) : List I := [.vimm (.v 0) t, .vop .minu 16 (.v 0) (.v 1) (.v 0), .vop .eq 16 (.v 0) (.v 1) (.v 0), .movl 8 0 .dx (.v 0), .movl 8 1 .bx (.v 0), .and .q .dx .dx .bx,
  .mov .q .bx (.i b), .mov .q (.g 0) (.i 0), .cmp .q .dx (.i 18446744073709551615), .csel .e .q .dx .bx (.g 0), .st 8 ⟨.f2, none, 224, 0, .x1⟩ .dx]
theorem below_ok {q : Nat → Byte} {t b : Nat} {s : St} {A : Prop} [Decidable A] (x1 : W.xlo = C) (x2 : W.xhi = C + 264) (top : C + 264 < 281474976710656) (f2 : s.f2 = C) (h : Max q M (s.v 1)) (ht : t < 256)
    (hA : A ↔ ∀ k, k < 16 * M → (q k).toNat ≤ t) (k : ∀ u : St, u.rt = s.rt → u.m = put s.m (C + 224) 8 (byteOf (if A then b else 0)) → Q u) : Run code W Q ((belowI t b).map .i ++ [.ret]) s := by
  have o := (h.ok ht).trans hA.symm
  simp only [belowI, List.map_cons, List.map_nil, List.cons_append, List.nil_append]
  iterate 9 xw
  refine Run.i (Option.some_ne_none _) ?_; run_next
  xf f2
  refine .ret (k _ rfl ?_)
  dsimp only [holds, Sz.opd]
  congr 2
  by_cases a : A
  · rw [ite_eq_left a, ite_eq_left (by rw [decide_eq_true (o.2 a)])]
  · rw [ite_eq_right a, ite_eq_right fun x => a (o.1 (of_decide_eq_true (Option.some.inj x)))]; rfl

/-- Each number that is stored has its place, and is below 2^64. -/
macro "stored" : tactic => `(tactic| exact ⟨by simp [Part.sets], by dsimp only, by dsimp only; first | omega | (split <;> decide)⟩)

theorem tok_end {s : St} {r : Nat} (hr : s.rt = r) (E : Record.Env W m0 .tok C B len) {a i : Nat} (hi : a + i = rows len) (f2 : s.f2 = C) (g3 : s.g 3 = len) (hm : s.m = put m0 (C + 224) 8 (byteOf 0))
    (V : ARM64.Tok (padded (fun k => m0 (B + k)) len 0) a i s) (T : TokS (padded (fun k => m0 (B + k)) len 0) (rows len) s) :
    Run (Record.code .tok) W (fun t => Record.Final m0 .tok C B len t.m ∧ t.rt = r) (Record.code .tok .end) s := by
  have x1 := E.xlo; have x2 := E.xhi; have ct := E.ctop; have top := E.top
  have b16 : 16 * rows len < 281474976710700 := by have := pad_le (n := len); simp only [rows]; omega
  have hn : Record.num m0 .tok C = len := E.size
  have t1 := T.si.nat (by decide +kernel) b16; have t2 := T.di.nat (by decide +kernel) b16; have t3 := T.r8.nat (by decide +kernel) b16; have t4 := T.r9.nat (by decide +kernel) b16
  rw [padded_total] at t1 t2 t3 t4
  generalize hf : (fun k => m0 (B + k)) = f at *
  have ev := evens f len; have od := odds f len; have tw := twice f len
  have b2 := room (one (· / 2 % 2 = 1)) f (by decide +kernel) len
  have b1 := room (· / 4) f (by decide +kernel) len; have b4 := room (one (· / 4 = 33)) f (by decide +kernel) len
  simp only [show (0 : Byte).toNat = 0 from rfl, show one (· / 4 = 33) 0 = 0 from rfl, Nat.zero_div, Nat.zero_mod, Nat.zero_mul, Nat.mul_zero, Nat.add_zero] at t1 t2 t3 t4
  have v1 := V.v1; rw [hi] at v1
  uc
  xf f2
  refine Run.i trivial ?_; run_next
  xf f2
  refine Run.i trivial ?_; run_next
  xf f2
  xf f2
  refine below_ok (code := Record.code .tok) (t := 135) (b := 1) (A := TokOk f len) x1 x2 ct rfl v1 (by decide) (padded_all (P := fun b => b.toNat ≤ 135) (by decide)).symm fun u rt um => ⟨?_, rt.trans hr⟩
  refine Record.Final.of (L := [(224, if TokOk f len then 1 else 0), (184, total (one (· / 4 = 33)) f len), (176, total (one (· % 2 = 0)) f len), (168, total (one (· / 2 % 2 = 1)) f len), (160, total (· / 4) f len), (224, 0)])
    ⟨.inl rfl, by rw [hn]; exact Nat.le_refl _⟩ ?_ ?_ ?_
  · rw [um]; simp only [puts, hm, ite_true, g3]
    rw [t1, t4, show s.di / 2 = total (one (· / 2 % 2 = 1)) f len by omega, show len - s.r8 = total (one (· % 2 = 0)) f len by omega]
  · intro p hp; simp only [List.mem_cons, List.not_mem_nil, or_false] at hp; rcases hp with rfl | rfl | rfl | rfl | rfl | rfl <;> stored
  · rw [hf, hn]; exact ⟨rfl, rfl, rfl, fun _ => rfl, rfl⟩

theorem ll_end {s : St} {r : Nat} (hr : s.rt = r) (E : Record.Env W m0 .ll C B len) (hg : Record.goes m0 .ll C len) {a i : Nat} (hi : a + i = rows n) (hn : Record.num m0 .ll C = n) (f2 : s.f2 = C) (hm : s.m = m0)
    (V : ARM64.LL (padded (fun k => m0 (B + k)) n 1) a i s) (T : LLS (padded (fun k => m0 (B + k)) n 1) (pad n * (16 - n % 16)) (rows n) s) :
    Run (Record.code .ll) W (fun t => Record.Final m0 .ll C B len t.m ∧ t.rt = r) (Record.code .ll .end) s := by
  have x1 := E.xlo; have x2 := E.xhi; have ct := E.ctop; have top := E.top
  have nl : n ≤ len := hn ▸ hg.2
  have p1 := pad_le (n := n)
  have b16 : 16 * rows n < 281474976710700 := by simp only [rows]; omega
  have t1 := T.si; have t2 := T.di.nat (by decide +kernel) b16
  simp only [Less] at t1
  rw [padded_total] at t1 t2
  generalize hf : (fun k => m0 (B + k)) = f at *
  have b1 := room id f (by decide +kernel) n; have b2 := room (one (· = 33)) f (by decide +kernel) n
  have e184 := le_lt m0 (C + 184) 8
  simp only [show id (1 : Byte).toNat = 1 from rfl, show one (· = 33) (1 : Byte).toNat = 0 from rfl, Nat.mul_zero, Nat.add_zero, Nat.mul_one] at t1 t2
  have k16 : pad n * (16 - n % 16) ≤ 1 * 16 := Nat.mul_le_mul p1 (by omega)
  have t1 : s.si = total id f n := by omega
  have v1 := V.v1; rw [hi] at v1
  uc
  iterate 3 xf f2
  refine Run.i trivial ?_; run_next
  xf f2
  refine below_ok (code := Record.code .ll) (t := 32) (b := 3) (A := LLOk f n) x1 x2 ct rfl v1 (by decide)
    (Iff.trans (forall_congr' fun k => forall_congr' fun _ => (wrap_byte (h := 32) (by decide) (f k)).symm) (padded_all (P := fun b => (b - 1#8).toNat ≤ 32) (by decide)).symm) fun u rt um => ⟨?_, rt.trans hr⟩
  refine Record.Final.of (L := [(224, if LLOk f n then 3 else 0), (184, (le m0 (C + 184) 8 + total (one (· = 33)) f n) % W64), (192, total (one (· = 33)) f n), (200, total id f n)]) hg ?_ ?_ ?_
  · rw [um]; simp only [puts, hm]
    rw [t1, t2, le_off (by omega), le_off (by omega)]
  · intro p hp; simp only [List.mem_cons, List.not_mem_nil, or_false] at hp; rcases hp with rfl | rfl | rfl | rfl <;> stored
  · rw [hf, hn]; exact ⟨rfl, rfl, rfl, rfl⟩

theorem off_end {s : St} {r : Nat} (hr : s.rt = r) (E : Record.Env W m0 .off C B len) (hg : Record.goes m0 .off C len) {a i : Nat} (hi : a + i = rows n) (hn : Record.num m0 .off C = n) (f2 : s.f2 = C) (hm : s.m = m0)
    (V : ARM64.Off (padded (fun k => m0 (B + k)) n 1) a i s) (T : Less (fun s => max (s / 8) 1) (padded (fun k => m0 (B + k)) n 1) (16 * rows n) (rows n) s.si) :
    Run (Record.code .off) W (fun t => Record.Final m0 .off C B len t.m ∧ t.rt = r) (Record.code .off .end) s := by
  have x1 := E.xlo; have x2 := E.xhi; have ct := E.ctop; have top := E.top
  have nl : n ≤ len := hn ▸ hg.2
  have p1 := pad_le (n := n)
  have b16 : 16 * rows n < 281474976710700 := by simp only [rows]; omega
  have k16 : n + pad n * (16 - n % 16) = 16 * rows n := by
    have := Nat.mod_lt n (show 0 < 16 by decide)
    simp only [rows, pad]; split <;> omega
  simp only [Less] at T
  rw [padded_total] at T
  generalize hf : (fun k => m0 (B + k)) = f at *
  have b1 := room (fun s => max (s / 8) 1) f (by decide +kernel) n; have b2 := bits_max f n
  simp only [show max ((1 : Byte).toNat / 8) 1 = 1 from rfl, Nat.mul_one] at T
  have t1 : s.si = total symBits f n := by omega
  have v1 := V.v1; rw [hi] at v1
  uc
  xf f2
  refine below_ok (code := Record.code .off) (t := 174) (b := 7) (A := SymOk f n) x1 x2 ct rfl v1 (by decide)
    (Iff.trans (forall_congr' fun k => forall_congr' fun _ => (wrap_byte (h := 174) (by decide) (f k)).symm) (padded_all (P := fun b => (b - 1#8).toNat ≤ 174) (by decide)).symm) fun u rt um => ⟨?_, rt.trans hr⟩
  refine Record.Final.of (L := [(224, if SymOk f n then 7 else 0), (216, total symBits f n)]) hg ?_ ?_ ?_
  · rw [um]; simp only [puts, hm, t1]
  · intro p hp; simp only [List.mem_cons, List.not_mem_nil, or_false] at hp; rcases hp with rfl | rfl <;> stored
  · rw [hf, hn]; exact ⟨rfl, rfl⟩

theorem esc_end {s : St} {r : Nat} (hr : s.rt = r) (E : Record.Env W m0 .esc C B len) (hg : Record.goes m0 .esc C len) (hn : Record.num m0 .esc C = n) (f2 : s.f2 = C) (hm : s.m = m0) (T : s.si = total id (fun k => m0 (B + k)) n) :
    Run (Record.code .esc) W (fun t => Record.Final m0 .esc C B len t.m ∧ t.rt = r) (Record.code .esc .end) s := by
  have x1 := E.xlo; have x2 := E.xhi; have ct := E.ctop; have top := E.top
  have nl : n ≤ len := hn ▸ hg.2
  have b1 := room id (fun k => m0 (B + k)) (by decide +kernel) n
  uc
  xf f2
  refine Run.i trivial ?_; run_next
  xf f2
  refine .ret ⟨Record.Final.of (L := [(224, 15), (208, total id (fun k => m0 (B + k)) n)]) hg ?_ ?_ ?_, hr⟩
  · simp only [puts, hm, T]
  · intro p hp; simp only [List.mem_cons, List.not_mem_nil, or_false] at hp; rcases hp with rfl | rfl <;> stored
  · rw [hn]; exact ⟨rfl, rfl⟩

/-! ### The whole functions -/
theorem bad_ok {s : St} {r : Nat} (hr : s.rt = r) (E : Record.Env W m0 g C B len) (h : g ≠ .tok) (hg : ¬ Record.goes m0 g C len) (f2 : s.f2 = C) (hm : s.m = m0) :
    Run (Record.code g) W (fun t => Record.Final m0 g C B len t.m ∧ t.rt = r) (Record.code g .bad) s := by
  have x1 := E.xlo; have x2 := E.xhi; have ct := E.ctop
  have e : Record.code g .bad = [.i (.mov .q .r15 (.i 0)), .i (.st 8 ⟨.f2, none, 224, 0, .x1⟩ .r15), .ret] := by cases g <;> first | exact absurd rfl h | rfl
  rw [e]
  refine Run.i trivial ?_; run_next
  xf f2
  exact .ret ⟨.no hg (by cases g <;> simp [Part.sets]) (by rw [hm]), hr⟩
/-- What the later three functions begin with: whether the function goes on, and then its stream and how many bytes to count. -/
theorem open_ok {s : St} {r : Nat} (hr : s.rt = r) {c : List (Ln Lab)} (E : Record.Env W m0 g C B len) (h : g ≠ .tok) (hm : s.m = m0)
    (k : ∀ t, Record.goes m0 g C len → t.f2 = C → t.m = m0 → t.ax = B → t.cx = Record.num m0 g C → t.rt = r → Run (Record.code g) W (fun t => Record.Final m0 g C B len t.m ∧ t.rt = r) c t) :
    Run (Record.code g) W (fun t => Record.Final m0 g C B len t.m ∧ t.rt = r) (.i (.arg .f2 (.p 0)) :: .i (.ld 8 .r15 ⟨.f2, none, 224, 0, .x1⟩) :: .i (.cmp .q .r15 (.i g.before)) :: .jcc .ne .bad ::
      .i (.ld 8 .ax ⟨.f2, none, g.at, 0, .x1⟩) :: .i (.ld 8 .r15 ⟨.f2, none, g.at + 8, 0, .x1⟩) :: .i (.ld 8 .cx ⟨.f2, none, g.need, 0, .x1⟩) :: .i (.cmp .q .cx (.r .r15)) :: .jcc .a .bad :: c) s := by
  have x1 := E.xlo; have x2 := E.xhi; have ct := E.ctop; have arg := E.arg
  have a72 : g.at ≤ 72 := by cases g <;> decide
  have n184 : g.need ≤ 184 := by cases g <;> decide
  refine Run.i trivial ?_; run_next
  rw [arg]
  xf hm
  refine Run.i trivial ?_; run_next
  xj h1
  · exact bad_ok hr E h (fun a => h1 (a.1.resolve_left h)) rfl rfl
  xf hm
  xf hm
  xf hm
  rw [E.base, E.size]
  refine Run.i trivial ?_; run_next
  xj h2
  · exact bad_ok hr E h (fun a => by have := a.2; simp only [Record.num] at this; omega) rfl rfl
  exact k _ ⟨.inr h1, by simp only [Record.num]; omega⟩ rfl rfl rfl rfl hr

/-- Nothing but the split of the first row comes before the loads. -/
theorem no_extra {S : Nat → St → Prop} {t : St} {c : List (Ln Lab)} (h : S 0 t) (k : ∀ u, S 0 u → u.ax = t.ax → u.bx = t.bx → u.cx = t.cx → u.g = t.g → u.v = t.v → Kept t u → Run code W Q c u) : Run code W Q (([] : List I).map .i ++ c) t :=
  k t h rfl rfl rfl rfl rfl .refl
theorem and_rows {x : Nat} (h : x < W64) : x &&& 18446744073709551600 = 16 * (x / 16) := by
  have a := Nat.and_div_two_pow (a := x) (b := 18446744073709551600) (n := 4)
  have b := Nat.and_mod_two_pow (a := x) (b := 18446744073709551600) (n := 4)
  rw [show 18446744073709551600 / 2 ^ 4 = 2 ^ 60 - 1 from rfl, Nat.and_two_pow_sub_one_eq_mod] at a
  rw [show 18446744073709551600 % 2 ^ 4 = 0 from rfl, Nat.and_zero] at b
  omega
theorem tok_ok {s : St} {r : Nat} (hr : s.rt = r) (E : Record.Env W m0 .tok C B len) (hm : s.m = m0) : Run (Record.code .tok) W (fun t => Record.Final m0 .tok C B len t.m ∧ t.rt = r) (Record.code .tok .entry) s := by
  have slo := E.slo; have shi := E.shi; have top := E.top; have ct := E.ctop; have x1 := E.xlo; have x2 := E.xhi; have ap := E.apart
  have b0 := E.base; have b8 := E.size; dsimp only [Part.at] at b0 b8
  uc
  refine Run.i trivial ?_; run_next
  rw [E.arg]
  refine Run.i trivial ?_; run_next
  xf hm
  xf hm
  xf hm
  rw [le_off (by omega), le_off (by omega), show C = C + 0 from rfl, b0, b8]
  iterate 13 xw
  refine stream_ok (b := false) (extra := []) (f := fun k => m0 (B + k)) (V := ARM64.Tok (padded (fun k => m0 (B + k)) len 0)) (S := TokS (padded (fun k => m0 (B + k)) len 0))
    ⟨rfl, rfl, rfl, rfl⟩ ⟨rfl, rfl⟩ tok_does slo (by omega) (by omega) (fun k _ => ?_) ⟨Max.zero zeros, Wide.zero zeros, Narrow.zero zeros, Narrow.zero zeros, Narrow.zero zeros, const, const, const⟩ rfl rfl
    (fun _ => ⟨.zero, .zero, .zero, .zero⟩) (fun t c _ _ e1 e2 e3 e4 k => no_extra ⟨e1 ▸ .zero, e2 ▸ .zero, e3 ▸ .zero, e4 ▸ .zero⟩ k) ?_
  · dsimp only; rw [put, ite_eq_right (by omega)]
  · intro a i t hi V T K
    exact tok_end (K.rt.trans hr) E hi K.f2 K.g3 K.m V T
theorem off_ok {s : St} {r : Nat} (hr : s.rt = r) (E : Record.Env W m0 .off C B len) (hm : s.m = m0) : Run (Record.code .off) W (fun t => Record.Final m0 .off C B len t.m ∧ t.rt = r) (Record.code .off .entry) s := by
  have slo := E.slo; have shi := E.shi; have top := E.top
  refine open_ok hr E (by decide) hm fun t hg f2 hm ax cx hr => ?_
  have nl := hg.2
  iterate 9 xw
  have si : ∀ F, Less (fun s => max (s / 8) 1) F (16 * rows (Record.num m0 .off C)) 0 (((((0 : Nat) : Int) - ((t.cx + 15) % W64 &&& 18446744073709551600 : Nat)) % W64).toNat) := fun F => by
    rw [and_rows (by omega), cx, Less]; simp only [Nat.mul_zero, total, rows, pad]; split <;> omega
  refine stream_ok (b := true) (extra := []) (f := fun k => m0 (B + k)) (V := ARM64.Off (padded (fun k => m0 (B + k)) (Record.num m0 .off C) 1)) (S := fun a s => Less (fun s => max (s / 8) 1) (padded (fun k => m0 (B + k)) (Record.num m0 .off C) 1) (16 * rows (Record.num m0 .off C)) a s.si)
    ⟨rfl, rfl, rfl, rfl⟩ ⟨rfl, rfl⟩ off_does slo (by omega) (by omega) (fun k _ => by dsimp only; rw [hm]) ⟨Max.zero zeros, Wide.zero zeros, const⟩ ax cx (fun _ => si _) (fun t c _ _ e1 _ _ _ k => ?_) ?_
  · exact k t (by dsimp only at e1 ⊢; rw [e1]; exact si _) rfl rfl rfl rfl rfl .refl
  · intro a i t hi V T K
    exact off_end (K.rt.trans hr) E hg hi rfl (K.f2.trans f2) (K.m.trans hm) V T
theorem esc_ok {s : St} {r : Nat} (hr : s.rt = r) (E : Record.Env W m0 .esc C B len) (hm : s.m = m0) : Run (Record.code .esc) W (fun t => Record.Final m0 .esc C B len t.m ∧ t.rt = r) (Record.code .esc .entry) s := by
  have slo := E.slo; have shi := E.shi; have top := E.top
  refine open_ok hr E (by decide) hm fun t hg f2 hm ax cx hr => ?_
  have nl := hg.2
  refine Run.i trivial ?_; run_next
  xj h
  · exact esc_end hr E hg rfl f2 hm (by dsimp only; rw [← cx, h]; rfl)
  iterate 4 xw
  refine stream_ok (b := false) (extra := []) (f := fun k => m0 (B + k)) (V := fun a i s => Wide id (padded (fun k => m0 (B + k)) (Record.num m0 .esc C) 0) a i (s.v 2)) (S := fun a s => Less id (padded (fun k => m0 (B + k)) (Record.num m0 .esc C) 0) 0 a s.si)
    ⟨rfl, rfl, rfl, rfl⟩ ⟨rfl, rfl⟩ esc_does slo (by omega) (by omega) (fun k _ => by dsimp only; rw [hm]) (Wide.zero zeros) ax cx (fun _ => .zero) (fun t c _ _ e1 _ _ _ k => ?_) ?_
  · exact k t (by dsimp only at e1 ⊢; rw [e1]; exact .zero) rfl rfl rfl rfl rfl .refl
  · intro a i t hi V T K
    refine esc_end (K.rt.trans hr) E hg rfl (K.f2.trans f2) (K.m.trans hm) ?_
    have p1 := pad_le (n := Record.num m0 .esc C)
    rw [T.nat (by decide +kernel) (by simp only [rows]; omega), padded_total]; rfl
theorem ll_ok {s : St} {r : Nat} (hr : s.rt = r) (E : Record.Env W m0 .ll C B len) (hm : s.m = m0) : Run (Record.code .ll) W (fun t => Record.Final m0 .ll C B len t.m ∧ t.rt = r) (Record.code .ll .entry) s := by
  have slo := E.slo; have shi := E.shi; have top := E.top
  refine open_ok hr E (by decide) hm fun t hg f2 hm ax cx hr => ?_
  have nl := hg.2
  iterate 9 xw
  refine stream_ok (b := true) (extra := [.sub .si (.g 0) (.i 16)]) (f := fun k => m0 (B + k)) (V := ARM64.LL (padded (fun k => m0 (B + k)) (Record.num m0 .ll C) 1)) (S := LLS (padded (fun k => m0 (B + k)) (Record.num m0 .ll C) 1) (pad (Record.num m0 .ll C) * (16 - Record.num m0 .ll C % 16)))
    ⟨rfl, rfl, rfl, rfl⟩ ⟨rfl, rfl⟩ ll_does slo (by omega) (by omega) (fun k _ => by dsimp only; rw [hm]) ⟨Max.zero zeros, Wide.zero zeros, Narrow.zero zeros, const, const⟩ ax cx (fun h => ⟨?_, .zero⟩) ?_ ?_
  · dsimp only; rw [Less, pad, ite_eq_left h]; simp only [Nat.mul_zero, Nat.zero_mul, total]
  · intro t c h0 g0 e1 e2 _ _ k
    dsimp only at e1 e2
    refine Run.i trivial ?_; run_next
    refine k _ ⟨?_, by dsimp only; rw [e2]; exact .zero⟩ rfl rfl rfl rfl rfl ⟨rfl, rfl, rfl, rfl⟩
    dsimp only; rw [Less, g0]; simp only [Nat.mul_zero, total, pad]; rw [ite_eq_right h0]; omega
  · intro a i t hi V T K
    exact ll_end (K.rt.trans hr) E hg hi rfl (K.f2.trans f2) (K.m.trans hm) V T
theorem run (g : Part) (E : Record.Env W m0 g C B len) (s : St) (hm : s.m = m0) : Run (Record.code g) W (fun t => Record.Final m0 g C B len t.m ∧ t.rt = s.rt) (Record.code g .entry) s := by
  cases g
  · exact tok_ok rfl E hm
  · exact ll_ok rfl E hm
  · exact off_ok rfl E hm
  · exact esc_ok rfl E hm
end Minlz.Simd.Count.ARM64.Record
