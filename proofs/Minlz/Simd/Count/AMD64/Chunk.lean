import Minlz.Simd.Count.Record
import Minlz.Simd.Count.AMD64.Blocks
/-! The four AVX2 functions that count the streams of a chunk and leave the numbers in its record, on the proof's machine. -/
namespace Minlz.Simd.Count.AMD64.Record
open Minlz.Asm Minlz.Simd
set_option linter.unusedSimpArgs false

variable {W : World} {Q : St → Prop} {code : Lab → List (Ln Lab)} {m0 : Nat → Byte} {g : Part} {C B len n : Nat} {f : Nat → Byte}

/-! ### Rows -/
/-- A row of the two registers with the last bytes, one of 16 bytes, and either with its high half filled up. -/
theorem packed {a r d : Nat} (h : ∀ j, j < 8 → byteOf r j = f (a + j) ∧ byteOf d j = f (a + (8 + j))) : ∀ j, j < 16 →
    (fun j => if j < 16 then Vop.op (fun j => if j < 8 then byteOf r j else 0) (fun j => if j < 8 then byteOf d j else 0) .pack j else 0) j = f (a + j) := by
  intro j hj
  simp only [hj, ite_true, Vop.op]
  by_cases c : j < 8
  · simp only [c, ite_true]; exact (h j c).1
  · simp only [c, ite_false]; rw [ite_eq_left (by omega), (h _ (by omega)).2]; congr 1; omega
theorem filled {a : Nat} {x : Nat → Byte} (h : ∀ j, j < 16 → (fun j => if j < 16 then x j else 0) j = f (a + j)) (h' : ∀ j, j < 16 → f (a + (16 + j)) = 0) : ∀ j, j < 32 → (fun j => if j < 16 then x j else 0) j = f (a + j) := by
  intro j hj
  by_cases c : j < 16
  · exact h j c
  · have := h' (j - 16) (by omega); rw [show a + (16 + (j - 16)) = a + j by omega] at this
    dsimp only; rw [ite_eq_right c, this]
theorem joined {a : Nat} {x o : Nat → Byte} (h : ∀ j, j < 16 → x j = f (a + j)) (ho : All o 1) (h' : ∀ j, j < 16 → f (a + (16 + j)) = 1) : ∀ j, j < 32 → (fun j => if j < 32 then Vop.op x o .join j else 0) j = f (a + j) := by
  intro j hj
  simp only [hj, ite_true, Vop.op]
  by_cases c : j < 16
  · rw [ite_eq_left c]; exact h j c
  · have := h' (j - 16) (by omega); rw [show a + (16 + (j - 16)) = a + j by omega] at this
    rw [ite_eq_right c, this, ho _ (by omega)]
/-- Only vector registers have changed. -/
macro "vecs" : tactic => `(tactic| exact ⟨fun r => by cases r <;> rfl, rfl, rfl⟩)
/-- A load of a row. -/
macro "xl" h:ident : tactic => `(tactic| (refine Run.i ?_ ?_
                                          · run_ok; nw; exact $h
                                          run_next; nw))

def pairT : List I := [.movxr (.v 5) .r8, .movxr (.v 6) .di, .vop .pack 16 (.v 5) (.v 5) (.v 6)]
theorem tok_does : Does W Q code false pairT [.ldz (.v 5) ⟨.cx, none, 0, 0, .x1⟩] (.ldy (.v 5) ⟨.cx, none, 0, 0, .x1⟩) tokI f (TokV f) (fun i s => TokV f i s ∧ ∀ j, j < 32 → s.v 5 j = f (32 * i + j)) where
  pair H h h' k := by
    simp only [pairT, List.map_cons, List.map_nil, List.cons_append, List.nil_append]
    iterate 3 xv
    exact k _ ⟨⟨H.x0, H.v0, H.v1, H.v2, H.v3, H.v4, H.x1, H.x2, H.x3, H.x4, H.x5⟩, filled (packed h) h'⟩ (by vecs)
  half H o lt h h' k := by
    simp only [List.map_cons, List.map_nil, List.cons_append, List.nil_append]
    xl o
    exact k _ ⟨⟨H.x0, H.v0, H.v1, H.v2, H.v3, H.v4, H.x1, H.x2, H.x3, H.x4, H.x5⟩, filled (fun j hj => (ite_eq_left hj).trans (h j hj)) h'⟩ (by vecs)
  load H o lt h k := by
    xl o
    exact k _ ⟨⟨H.x0, H.v0, H.v1, H.v2, H.v3, H.v4, H.x1, H.x2, H.x3, H.x4, H.x5⟩, h⟩ (by vecs)
  row H hi k := H.1.row hi H.2 k
  same H e := ⟨e.x0 ▸ H.x0, e.v ▸ H.v0, e.v ▸ H.v1, e.v ▸ H.v2, e.v ▸ H.v3, e.v ▸ H.v4, e.x1 ▸ H.x1, e.x2 ▸ H.x2, e.x3 ▸ H.x3, e.x4 ▸ H.x4, e.x5 ▸ H.x5⟩
  same' H e := ⟨⟨e.x0 ▸ H.1.x0, e.v ▸ H.1.v0, e.v ▸ H.1.v1, e.v ▸ H.1.v2, e.v ▸ H.1.v3, e.v ▸ H.1.v4, e.x1 ▸ H.1.x1, e.x2 ▸ H.1.x2, e.x3 ▸ H.1.x3, e.x4 ▸ H.1.x4, e.x5 ▸ H.1.x5⟩, e.v ▸ H.2⟩

/-- What literal lengths and offset symbols have in common: the registers of a row, and that it is filled up with the byte 1 in `o`. -/
def pairO (o : X) : List I := [.movxr (.v 0) .r8, .movxr (.v 1) .di, .vop .pack 16 (.v 0) (.v 0) (.v 1), .vop .join 32 (.v 0) (.v 0) o]
def halfO (o : X) : List I := [.ldz (.v 0) ⟨.cx, none, 0, 0, .x1⟩, .vop .join 32 (.v 0) (.v 0) o]
theorem ll_does : Does W Q code true (pairO .x4) (halfO .x4) (.ldy (.v 0) ⟨.cx, none, 0, 0, .x1⟩) llI f (LLV f) (fun i s => LLV f i s ∧ ∀ j, j < 32 → s.v 0 j = f (32 * i + j)) where
  pair H h h' k := by
    simp only [pairO, List.map_cons, List.map_nil, List.cons_append, List.nil_append]
    iterate 4 xv
    exact k _ ⟨⟨H.x0, H.x4, H.x5, H.x1, H.x2, H.x3⟩, joined (packed h) H.x4 h'⟩ (by vecs)
  half H o lt h h' k := by
    simp only [halfO, List.map_cons, List.map_nil, List.cons_append, List.nil_append]
    xl o
    xv
    exact k _ ⟨⟨H.x0, H.x4, H.x5, H.x1, H.x2, H.x3⟩, joined (fun j hj => (ite_eq_left hj).trans (h j hj)) H.x4 h'⟩ (by vecs)
  load H o lt h k := by
    xl o
    exact k _ ⟨⟨H.x0, H.x4, H.x5, H.x1, H.x2, H.x3⟩, h⟩ (by vecs)
  row H hi k := H.1.row hi H.2 k
  same H e := ⟨e.x0 ▸ H.x0, e.x4 ▸ H.x4, e.x5 ▸ H.x5, e.x1 ▸ H.x1, e.x2 ▸ H.x2, e.x3 ▸ H.x3⟩
  same' H e := ⟨⟨e.x0 ▸ H.1.x0, e.x4 ▸ H.1.x4, e.x5 ▸ H.1.x5, e.x1 ▸ H.1.x1, e.x2 ▸ H.1.x2, e.x3 ▸ H.1.x3⟩, e.v ▸ H.2⟩
theorem off_does : Does W Q code true (pairO .x3) (halfO .x3) (.ldy (.v 0) ⟨.cx, none, 0, 0, .x1⟩) offcI f (OffcV f) (fun i s => OffcV f i s ∧ ∀ j, j < 32 → s.v 0 j = f (32 * i + j)) where
  pair H h h' k := by
    simp only [pairO, List.map_cons, List.map_nil, List.cons_append, List.nil_append]
    iterate 4 xv
    exact k _ ⟨⟨H.x0, H.x3, H.x4, H.x5, H.x1, H.x2⟩, joined (packed h) H.x3 h'⟩ (by vecs)
  half H o lt h h' k := by
    simp only [halfO, List.map_cons, List.map_nil, List.cons_append, List.nil_append]
    xl o
    xv
    exact k _ ⟨⟨H.x0, H.x3, H.x4, H.x5, H.x1, H.x2⟩, joined (fun j hj => (ite_eq_left hj).trans (h j hj)) H.x3 h'⟩ (by vecs)
  load H o lt h k := by
    xl o
    exact k _ ⟨⟨H.x0, H.x3, H.x4, H.x5, H.x1, H.x2⟩, h⟩ (by vecs)
  row H hi k := H.1.row hi H.2 k
  same H e := ⟨e.x0 ▸ H.x0, e.x3 ▸ H.x3, e.x4 ▸ H.x4, e.x5 ▸ H.x5, e.x1 ▸ H.x1, e.x2 ▸ H.x2⟩
  same' H e := ⟨⟨e.x0 ▸ H.1.x0, e.x3 ▸ H.1.x3, e.x4 ▸ H.1.x4, e.x5 ▸ H.1.x5, e.x1 ▸ H.1.x1, e.x2 ▸ H.1.x2⟩, e.v ▸ H.2⟩

def pairE : List I := [.movxr .x2 .r8, .movxr .x3 .di, .vop .pack 16 .x2 .x2 .x3]
theorem esc_does : Does W Q code false pairE [.ldz .x2 ⟨.cx, none, 0, 0, .x1⟩] (.ldy .x2 ⟨.cx, none, 0, 0, .x1⟩) escI f (EscV f) (fun i s => EscV f i s ∧ ∀ j, j < 32 → s.x2 j = f (32 * i + j)) where
  pair H h h' k := by
    simp only [pairE, List.map_cons, List.map_nil, List.cons_append, List.nil_append]
    iterate 3 xv
    exact k _ ⟨⟨H.x0, H.x1⟩, filled (packed h) h'⟩ (by vecs)
  half H o lt h h' k := by
    simp only [List.map_cons, List.map_nil, List.cons_append, List.nil_append]
    xl o
    exact k _ ⟨⟨H.x0, H.x1⟩, filled (fun j hj => (ite_eq_left hj).trans (h j hj)) h'⟩ (by vecs)
  load H o lt h k := by
    xl o
    exact k _ ⟨⟨H.x0, H.x1⟩, h⟩ (by vecs)
  row H hi k := H.1.row hi H.2 k
  same H e := ⟨e.x0 ▸ H.x0, e.x1 ▸ H.x1⟩
  same' H e := ⟨⟨e.x0 ▸ H.1.x0, e.x1 ▸ H.1.x1⟩, e.x2 ▸ H.2⟩

/-! ### The ends -/
/-- The last instructions of three functions: `counted` becomes `b` if all bytes are as they should be, and otherwise 0. -/
def flagI (b : Nat) : List I := [.mask .dx .x1, .mov .q .cx (.i b), .zero .q .bx, .cmp .d .dx (.i 4294967295), .csel .ne .q .cx .bx .cx, .st 8 ⟨.ax, none, 224, 0, .x1⟩ .cx, .vzero]
theorem pick {p A : Prop} [Decidable p] [Decidable A] (o : p ↔ A) (b : Nat) : Sz.q.opd (if (some (decide p)).map (!·) = some true then 0 else b) = if A then b else 0 := by
  by_cases a : A
  · rw [ite_eq_left a, decide_eq_true (o.2 a)]; rfl
  · rw [ite_eq_right a, decide_eq_false fun x => a (o.1 x)]; rfl
theorem flag_ok {N b : Nat} {s : St} {P : Nat → Prop} {A : Prop} [Decidable A] (x1 : W.xlo = C) (x2 : W.xhi = C + 264) (top : C + 264 < 281474976710656) (ax : s.ax = C) (h : Flag P s.x1 N) (hA : A ↔ ∀ k, k < 32 * N → P k)
    (k : ∀ u : St, u.rt = s.rt → u.m = put s.m (C + 224) 8 (byteOf (if A then b else 0)) → Q u) : Run code W Q ((flagI b).map .i ++ [.ret]) s := by
  have o := h.mask hA
  simp only [flagI, List.map_cons, List.map_nil, List.cons_append, List.nil_append]
  generalize hv : sum (fun j => (s.x1 j).toNat / 128 * 2 ^ j) 32 = v at o
  refine Run.i trivial ?_; run_next; rw [hv]
  iterate 3 xv
  refine Run.i (Option.some_ne_none _) ?_; run_next
  have e := pick o b
  dsimp only [holds, Sz.opd] at e ⊢
  rw [e]
  xf ax
  xv
  exact .ret (k _ rfl rfl)

theorem rows32_le : n ≤ 32 * rows32 n ∧ 32 * rows32 n ≤ n + 47 := by unfold rows32 pad; split <;> omega
/-- What a sum over the rows is, if a byte counts for at most 255. -/
theorem sum_le' {h : Nat → Nat} (hh : ∀ b : Byte, h b.toNat ≤ 255) (hn : n < 281474976710656) (F : Nat → Byte) : total h F (32 * rows32 n) < 281474976710703 * 255 := by
  have := room h F hh (32 * rows32 n); have := rows32_le (n := n); omega

theorem tok_end {t : St} {r : Nat} (trt : t.rt = r) (E : Record.Env W m0 .tok C B len) (ta : t.ax = C) (tm : t.m = m0) (V : TokV (wide (fun k => m0 (B + k)) len 0) (rows32 len) t) :
    Run (Record.code .tok) W (fun t => Record.Final m0 .tok C B len t.m ∧ t.rt = r) (Record.code .tok .sums) t := by
  have x1 := E.xlo; have x2 := E.xhi; have ct := E.ctop; have top : len < 281474976710656 := by have := E.top; omega
  have hn : Record.num m0 .tok C = len := E.size
  have t1 := V.x2; have t2 := V.x3; have t3 := V.x4; have t4 := V.x5
  have l1 := sum_le' (h := (· / 4)) (by decide +kernel) top (wide (fun k => m0 (B + k)) len 0); have l2 := sum_le' (h := (· / 2 % 2 * 2)) (by decide +kernel) top (wide (fun k => m0 (B + k)) len 0)
  have l3 := sum_le' (h := (· % 2)) (by decide +kernel) top (wide (fun k => m0 (B + k)) len 0); have l4 := sum_le' (h := escBits) (by decide +kernel) top (wide (fun k => m0 (B + k)) len 0)
  rw [wide_total] at t1 t2 t3 t4 l1 l2 l3 l4
  have v1 := V.x1
  generalize hf : (fun k => m0 (B + k)) = f at *
  have hA := (wide_all (n := len) (f := f) (c := 0) (P := fun b => b.toNat ≤ 135) (by decide)).symm
  have ev := evens f len; have od := odds f len; have tw := twice f len
  simp only [show (0 : Byte).toNat = 0 from rfl, show escBits 0 = 0 from rfl, Nat.zero_div, Nat.zero_mod, Nat.zero_mul, Nat.mul_zero, Nat.add_zero] at t1 t2 t3 t4 l1 l2 l3 l4
  have b8 := E.size; dsimp only [Part.at] at b8
  uc
  refine sum_ok .x2 .x2 .cx (by decide) (.inr rfl) t1 (by omega) fun _ _ => ?_
  refine sum_ok .x3 .x2 .dx (by decide) (.inr rfl) t2 (by omega) fun _ _ => ?_
  refine sum_ok .x4 .x2 .bx (by decide) (.inr rfl) t3 (by omega) fun _ _ => ?_
  refine sum_ok .x5 .x2 .si (by decide) (.inr rfl) t4 (by omega) fun _ _ => ?_
  dsimp only [St.set, St.setx]
  xf ta
  refine Run.i trivial ?_; run_next
  xf ta
  xf ta
  rw [le_off (by omega), le_off (by omega), tm, b8]
  refine Run.i trivial ?_; run_next
  xf ta
  refine Run.i trivial ?_; run_next
  xf ta
  refine flag_ok (code := Record.code .tok) (b := 1) (A := TokOk f len) x1 x2 ct rfl v1 hA fun u rt um => ⟨?_, rt.trans trt⟩
  refine Record.tok_final hn hf top (e := total escBits f len / 4) (pre := []) (.inl rfl) (fun h => by rw [escBits_ok h]; omega) (by omega) ?_
  rw [um]; simp only [puts, List.cons_append, List.nil_append]
  rw [show total (· / 2 % 2 * 2) f len / 2 = total (one (· / 2 % 2 = 1)) f len by omega, show len - total (· % 2) f len = total (one (· % 2 = 0)) f len by omega]

theorem ll_end {t : St} {r : Nat} (trt : t.rt = r) (E : Record.Env W m0 .ll C B len) (hg : Record.goes m0 .ll C len) (hn : Record.num m0 .ll C = n) (ta : t.ax = C) (tm : t.m = m0)
    (V : LLV (wide (fun k => m0 (B + k)) n 1) (rows32 n) t) (N : Neg true (32 * rows32 n - n) t) :
    Run (Record.code .ll) W (fun t => Record.Final m0 .ll C B len t.m ∧ t.rt = r) (Record.code .ll .sums) t := by
  have x1 := E.xlo; have x2 := E.xhi; have ct := E.ctop; have nl : n ≤ len := hn ▸ hg.2; have top : n < 281474976710656 := by have := E.top; omega
  have bx := N rfl; have rl := rows32_le (n := n)
  have t1 := V.x2; have t2 := V.x3
  have l1 := sum_le' (h := id) (by decide +kernel) top (wide (fun k => m0 (B + k)) n 1); have l2 := sum_le' (h := one (· = 33)) (by decide +kernel) top (wide (fun k => m0 (B + k)) n 1)
  rw [wide_total] at t1 t2 l1 l2
  have v1 := V.x1
  generalize hf : (fun k => m0 (B + k)) = f at *
  have hA := (wide_all (n := n) (f := f) (c := 1) (P := fun b => 1 ≤ b.toNat ∧ b.toNat ≤ 33) (by decide)).symm
  have e184 := le_lt m0 (C + 184) 8
  simp only [show id (1 : Byte).toNat = 1 from rfl, show one (· = 33) (1 : Byte).toNat = 0 from rfl, Nat.mul_zero, Nat.add_zero, Nat.mul_one] at t1 t2 l1 l2
  uc
  refine sum_ok .x2 .x2 .cx (by decide) (.inr rfl) t1 (by omega) fun _ _ => ?_
  refine sum_ok .x3 .x2 .dx (by decide) (.inr rfl) t2 (by omega) fun _ _ => ?_
  dsimp only [St.set, St.setx]
  refine Run.i trivial ?_; run_next
  rw [bx, show (total id f n + (32 * rows32 n - n) + (W64 - (32 * rows32 n - n)) % W64) % W64 = total id f n by omega]
  iterate 4 xf ta
  rw [le_off (by omega), le_off (by omega), tm]
  refine flag_ok (code := Record.code .ll) (b := 3) (A := LLOk f n) x1 x2 ct rfl v1 hA fun u rt um => ⟨?_, rt.trans trt⟩
  refine Record.ll_final hg hn hf top ?_
  rw [um]; simp only [puts]
  rw [Nat.add_comm (le m0 (C + 184) 8)]

theorem off_end {t : St} {r : Nat} (trt : t.rt = r) (E : Record.Env W m0 .off C B len) (hg : Record.goes m0 .off C len) (hn : Record.num m0 .off C = n) (ta : t.ax = C) (tm : t.m = m0)
    (V : OffcV (wide (fun k => m0 (B + k)) n 1) (rows32 n) t) (N : Neg true (32 * rows32 n - n) t) :
    Run (Record.code .off) W (fun t => Record.Final m0 .off C B len t.m ∧ t.rt = r) (Record.code .off .sums) t := by
  have x1 := E.xlo; have x2 := E.xhi; have ct := E.ctop; have nl : n ≤ len := hn ▸ hg.2; have top : n < 281474976710656 := by have := E.top; omega
  have bx := N rfl; have rl := rows32_le (n := n)
  have t1 := V.x2
  have l1 := sum_le' (h := fun s => max (s / 8) 1) (by decide +kernel) top (wide (fun k => m0 (B + k)) n 1)
  rw [wide_total] at t1 l1
  have v1 := V.x1
  generalize hf : (fun k => m0 (B + k)) = f at *
  have hA := (wide_all (n := n) (f := f) (c := 1) (P := fun b => 1 ≤ b.toNat ∧ b.toNat ≤ 175) (by decide)).symm
  have b2 := bits_max f n
  simp only [show max ((1 : Byte).toNat / 8) 1 = 1 from rfl, Nat.mul_one] at t1 l1
  have n176 : le m0 (C + 176) 8 = n := hn
  uc
  refine sum_ok .x2 .x2 .cx (by decide) (.inr rfl) t1 (by omega) fun _ _ => ?_
  dsimp only [St.set, St.setx]
  refine Run.i trivial ?_; run_next
  rw [bx, show (total (fun s => max (s / 8) 1) f n + (32 * rows32 n - n) + (W64 - (32 * rows32 n - n)) % W64) % W64 = total symBits f n + n by omega]
  xf ta
  rw [tm, n176, show (((total symBits f n + n : Nat) - (n : Nat) : Int) % W64).toNat = total symBits f n by omega]
  xf ta
  refine flag_ok (code := Record.code .off) (b := 7) (A := SymOk f n) x1 x2 ct rfl v1 hA fun u rt um => ⟨?_, rt.trans trt⟩
  refine Record.off_final hg hn hf top ?_
  rw [um]; simp only [puts]

theorem esc_end {t : St} {r : Nat} (trt : t.rt = r) (E : Record.Env W m0 .esc C B len) (hg : Record.goes m0 .esc C len) (hn : Record.num m0 .esc C = n) (ta : t.ax = C) (tm : t.m = m0)
    (V : EscV (wide (fun k => m0 (B + k)) n 0) (rows32 n) t) :
    Run (Record.code .esc) W (fun t => Record.Final m0 .esc C B len t.m ∧ t.rt = r) (Record.code .esc .sums) t := by
  have x1 := E.xlo; have x2 := E.xhi; have ct := E.ctop; have nl : n ≤ len := hn ▸ hg.2; have top : n < 281474976710656 := by have := E.top; omega
  have t1 := V.x1
  have l1 := sum_le' (h := id) (by decide +kernel) top (wide (fun k => m0 (B + k)) n 0)
  rw [wide_total] at t1 l1
  simp only [show id (0 : Byte).toNat = 0 from rfl, Nat.mul_zero, Nat.add_zero] at t1 l1
  uc
  refine sum_ok .x1 .x1 .cx (by decide) (.inl rfl) t1 (by omega) fun _ _ => ?_
  dsimp only [St.set, St.setx]
  xf ta
  refine Run.i trivial ?_; run_next
  xf ta
  refine Run.i trivial ?_; run_next
  exact .ret ⟨Record.esc_final hg hn rfl top (by simp only [puts, tm]), trt⟩

/-! ### The whole functions -/
theorem bad_ok {s : St} {r : Nat} (hr : s.rt = r) (E : Record.Env W m0 g C B len) (h : g ≠ .tok) (hg : ¬ Record.goes m0 g C len) (ax : s.ax = C) (hm : s.m = m0) :
    Run (Record.code g) W (fun t => Record.Final m0 g C B len t.m ∧ t.rt = r) (Record.code g .bad) s := by
  have x1 := E.xlo; have x2 := E.xhi; have ct := E.ctop
  have e : Record.code g .bad = [.i (.stn ⟨.ax, none, 224, 0, .x1⟩ 0), .ret] := by cases g <;> first | exact absurd rfl h | rfl
  rw [e]
  xf ax
  exact .ret ⟨.no hg (by cases g <;> simp [Part.sets]) (by rw [hm]), hr⟩
/-- What the later three functions begin with: whether the function goes on, and then its stream and how many bytes to count. -/
theorem open_ok {s : St} {r : Nat} (hr : s.rt = r) {c : List (Ln Lab)} (E : Record.Env W m0 g C B len) (h : g ≠ .tok) (hm : s.m = m0)
    (k : ∀ t, Record.goes m0 g C len → t.ax = C → t.m = m0 → t.cx = B → t.dx = Record.num m0 g C → t.rt = r → Run (Record.code g) W (fun t => Record.Final m0 g C B len t.m ∧ t.rt = r) c t) :
    Run (Record.code g) W (fun t => Record.Final m0 g C B len t.m ∧ t.rt = r) (.i (.arg .ax (.p 0)) :: .i (.cmpmi ⟨.ax, none, 224, 0, .x1⟩ g.before) :: .jcc .ne .bad :: .i (.ld 8 .dx ⟨.ax, none, g.need, 0, .x1⟩) ::
      .i (.cmpr8 .dx ⟨.ax, none, g.at + 8, 0, .x1⟩) :: .jcc .a .bad :: .i (.ld 8 .cx ⟨.ax, none, g.at, 0, .x1⟩) :: c) s := by
  have x1 := E.xlo; have x2 := E.xhi; have ct := E.ctop; have arg := E.arg
  have a72 : g.at ≤ 72 := by cases g <;> decide
  have n184 : g.need ≤ 184 := by cases g <;> decide
  refine Run.i trivial ?_; run_next
  rw [arg]
  xf hm
  xj h1
  · exact bad_ok hr E h (fun a => h1 (a.1.resolve_left h)) rfl rfl
  xf hm
  xf hm
  rw [E.size]
  xj h2
  · exact bad_ok hr E h (fun a => by have := a.2; simp only [Record.num] at this; omega) rfl rfl
  xf hm
  rw [E.base]
  exact k _ ⟨.inr h1, by simp only [Record.num]; omega⟩ rfl rfl rfl rfl hr

theorem tok_ok {s : St} {r : Nat} (hr : s.rt = r) (E : Record.Env W m0 .tok C B len) (hm : s.m = m0) : Run (Record.code .tok) W (fun t => Record.Final m0 .tok C B len t.m ∧ t.rt = r) (Record.code .tok .entry) s := by
  have x1 := E.xlo; have x2 := E.xhi; have ct := E.ctop
  have b0 := E.base; have b8 := E.size; dsimp only [Part.at] at b0 b8; rw [Nat.add_zero] at b0
  uc
  refine Run.i trivial ?_; run_next
  rw [E.arg]
  xf hm
  xf hm
  rw [b0, b8]
  iterate 21 xv
  refine stream_ok (b := false) (f := fun k => m0 (B + k)) ⟨rfl, rfl, rfl, rfl, rfl, rfl⟩ tok_does E.slo (by rw [E.shi]; exact Nat.le_refl _) E.top (fun _ _ => rfl)
    ⟨zeros, const, const, const, const, const, flag_zero ones, tot_zero zeros, tot_zero zeros, tot_zero zeros, tot_zero zeros⟩ rfl rfl (fun x => by cases x) fun t V K _ => tok_end (K.rt.trans hr) E K.ax K.m V
theorem ll_ok {s : St} {r : Nat} (hr : s.rt = r) (E : Record.Env W m0 .ll C B len) (hm : s.m = m0) : Run (Record.code .ll) W (fun t => Record.Final m0 .ll C B len t.m ∧ t.rt = r) (Record.code .ll .entry) s := by
  have shi := E.shi; have top := E.top
  refine open_ok hr E (by decide) hm fun t hg ax hm cx dx hr => ?_
  have nl := hg.2
  iterate 11 xv
  exact stream_ok (b := true) (f := fun k => m0 (B + k)) ⟨rfl, rfl, rfl, rfl, rfl, rfl⟩ ll_does E.slo (by omega) (by omega) (fun k _ => by dsimp only; rw [hm])
    ⟨zeros, const, const, flag_zero ones, tot_zero zeros, tot_zero zeros⟩ cx dx (fun _ => rfl) fun t V K N => ll_end (K.rt.trans hr) E hg rfl (K.ax.trans ax) (K.m.trans hm) V N
theorem off_ok {s : St} {r : Nat} (hr : s.rt = r) (E : Record.Env W m0 .off C B len) (hm : s.m = m0) : Run (Record.code .off) W (fun t => Record.Final m0 .off C B len t.m ∧ t.rt = r) (Record.code .off .entry) s := by
  have shi := E.shi; have top := E.top
  refine open_ok hr E (by decide) hm fun t hg ax hm cx dx hr => ?_
  have nl := hg.2
  iterate 13 xv
  exact stream_ok (b := true) (f := fun k => m0 (B + k)) ⟨rfl, rfl, rfl, rfl, rfl, rfl⟩ off_does E.slo (by omega) (by omega) (fun k _ => by dsimp only; rw [hm])
    ⟨zeros, const, const, const, flag_zero ones, tot_zero zeros⟩ cx dx (fun _ => rfl) fun t V K N => off_end (K.rt.trans hr) E hg rfl (K.ax.trans ax) (K.m.trans hm) V N
theorem esc_ok {s : St} {r : Nat} (hr : s.rt = r) (E : Record.Env W m0 .esc C B len) (hm : s.m = m0) : Run (Record.code .esc) W (fun t => Record.Final m0 .esc C B len t.m ∧ t.rt = r) (Record.code .esc .entry) s := by
  have shi := E.shi; have top := E.top
  refine open_ok hr E (by decide) hm fun t hg ax hm cx dx hr => ?_
  have nl := hg.2
  iterate 2 xv
  exact stream_ok (b := false) (f := fun k => m0 (B + k)) ⟨rfl, rfl, rfl, rfl, rfl, rfl⟩ esc_does E.slo (by omega) (by omega) (fun k _ => by dsimp only; rw [hm])
    ⟨zeros, tot_zero zeros⟩ cx dx (fun x => by cases x) fun t V K _ => esc_end (K.rt.trans hr) E hg rfl (K.ax.trans ax) (K.m.trans hm) V
theorem run (g : Part) (E : Record.Env W m0 g C B len) (s : St) (hm : s.m = m0) : Run (Record.code g) W (fun t => Record.Final m0 g C B len t.m ∧ t.rt = s.rt) (Record.code g .entry) s := by
  cases g
  · exact tok_ok rfl E hm
  · exact ll_ok rfl E hm
  · exact off_ok rfl E hm
  · exact esc_ok rfl E hm
end Minlz.Simd.Count.AMD64.Record
