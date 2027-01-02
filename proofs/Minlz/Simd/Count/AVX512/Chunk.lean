import Minlz.Embed
import Minlz.Simd.Count.AVX512.Values
import Minlz.Simd.Count.AVX512.RecordCode
/-! The four AVX-512 functions that count the streams of a chunk and leave the numbers in its record, on the proof's machine. -/
namespace Minlz.Simd.Count.AVX512.Record
open Minlz.Asm Minlz.Simd
open _root_.Minlz.AMD64 (el els el_els el_vec bin shi sadbw)
open _root_.Minlz.Simd.Count.AMD64 (escBits escBits_ok)
set_option linter.unusedSimpArgs false
variable {co : Lab → List (Ln Lab)} {W : World} {Q : St → Prop} {m0 : Nat → Byte} {C B len n i : Nat} {f F : Nat → Byte} {s : St} {c' : List (Ln Lab)}

/-! ### The ends -/
def flagI (b : Nat) : List (Ln Lab) := [.i (.mov .q .cx (.i b)), .i (.zero .q .dx), .i (.avx (.ktst 1 1)), .i (.csel .ne .q .cx .dx .cx), .i (.st 8 ⟨.ax, none, 224, 0, .x1⟩ .cx), .i (.avx .vzero), .ret]
theorem flag_ok {b : Nat} {A : Prop} [Decidable A] (hb : b < 256) (x1 : W.xlo = C) (x2 : W.xhi = C + 264) (top : C + 264 < 281474976710656) (ax : s.ax = C) (h : s.zs.k 1 = 0 ↔ A)
    (k : ∀ u : St, u.rt = s.rt → u.m = put s.m (C + 224) 8 (byteOf (if A then b else 0)) → Q u) : Run co W Q (flagI b) s := by
  unfold flagI
  z1; z1; z1
  refine Run.i (Option.some_ne_none _) ?_; run_next
  have e : (if (some (s.zs.k 1 ||| s.zs.k 1 == 0)).map (!·) = some true then 0 else b) = if A then b else 0 := by
    rw [BitVec.or_self]
    by_cases a : A
    · rw [ite_eq_left a, h.2 a]; rfl
    · rw [ite_eq_right a, ite_eq_left]; simpa using fun x => a (h.1 x)
  dsimp only [holds]
  nw
  rw [e]
  have : (if A then b else 0) < 256 := by split <;> omega
  xf ax
  refine Run.i trivial ?_
  exact .ret (k _ rfl rfl)
section
variable {m0 : Nat → Byte} {r N : Nat} {t : St}
theorem tok_end (trt : t.rt = r) (E : Record.Env W m0 .tok C B len) (tm : t.m = m0) (hN : len ≤ 64 * N) (ta : t.ax = C) (V : TokV 8 5 6 7 (ext (fun k => m0 (B + k)) len) N t.zs) :
    Run (code .tok) W (fun t => Record.Final m0 .tok C B len t.m ∧ t.rt = r) (code .tok .sums) t := by
  have x1 := E.xlo; have x2 := E.xhi; have ct := E.ctop; have top : len < 281474976710656 := by have := E.top; omega
  have hn : Record.num m0 .tok C = len := E.size
  have b8 := E.size; dsimp only [Part.at] at b8
  obtain ⟨-, -, -, -, -, -, k1, t1, t2, t3, t4⟩ := V
  rw [ext_total (by decide) hN] at t1 t2 t3 t4
  generalize hf : (fun k => m0 (B + k)) = f at *
  have l1 := room (· / 4) f (by decide +kernel) len; have l2 := room (· / 2 % 2 * 2) f (by decide +kernel) len; have l3 := room (· % 2) f (by decide +kernel) len; have l4 := room escBits f (by decide +kernel) len
  have hA : t.zs.k 1 = 0 ↔ TokOk f len := k1.trans (ext_all (P := fun b => b.toNat ≤ 135) (by decide) hN)
  have ev := evens f len; have od := odds f len; have tw := twice f len
  change Run _ _ _ (sumI .cx 1 ++ (sumI .dx 2 ++ (sumI .bx 3 ++ (sumI .si 4 ++ (_ :: _ :: _ :: _ :: _ :: _ :: _ :: _ :: flagI 1))))) t
  refine sum_run (.inl rfl) t1 (by omega) fun za a1 a2 => ?_
  refine sum_run (S := total (· / 2 % 2 * 2) f len) (.inr (.inl rfl)) ((congrArg quads (a1 2 (by decide) (by decide))).trans t2) (by omega) fun zb b1 b2 => ?_
  refine sum_run (S := total (· % 2) f len) (.inr (.inr (.inl rfl))) ((congrArg quads ((b1 3 (by decide) (by decide)).trans (a1 3 (by decide) (by decide)))).trans t3) (by omega) fun zc c1 c2 => ?_
  refine sum_run (S := total escBits f len) (.inr (.inr (.inr rfl))) ((congrArg quads ((c1 4 (by decide) (by decide)).trans ((b1 4 (by decide) (by decide)).trans (a1 4 (by decide) (by decide))))).trans t4) (by omega) fun zd d1 d2 => ?_
  have kk : zd.k 1 = t.zs.k 1 := congrFun (d2.trans (c2.trans (b2.trans a2))) 1
  dsimp only [St.set]
  xf ta
  z1
  xf ta
  xf ta
  rw [le_off (by omega), le_off (by omega), tm, b8]
  z1
  xf ta
  z1
  xf ta
  refine flag_ok (b := 1) (A := TokOk f len) (by decide) x1 x2 ct rfl (by dsimp only; rw [kk]; exact hA) fun u rt um => ⟨?_, rt.trans trt⟩
  refine Record.tok_final hn hf top (e := total escBits f len / 4) (pre := []) (.inl rfl) (fun h => by rw [escBits_ok h]; omega) (by omega) ?_
  rw [um]; simp only [puts, List.cons_append, List.nil_append]
  rw [show total (· / 2 % 2 * 2) f len / 2 = total (one (· / 2 % 2 = 1)) f len by omega, show len - total (· % 2) f len = total (one (· % 2 = 0)) f len by omega]

theorem ll_end (trt : t.rt = r) (E : Record.Env W m0 .ll C B len) (hg : Record.goes m0 .ll C len) (hn : Record.num m0 .ll C = n) (tm : t.m = m0) (hN : n ≤ 64 * N) (ta : t.ax = C) (V : LLV (fun k => m0 (B + k)) n N t.zs t.bx) :
    Run (code .ll) W (fun t => Record.Final m0 .ll C B len t.m ∧ t.rt = r) (code .ll .sums) t := by
  have x1 := E.xlo; have x2 := E.xhi; have ct := E.ctop; have nl : n ≤ len := hn ▸ hg.2; have top : n < 281474976710656 := by have := E.top; omega
  obtain ⟨bx, -, -, k1, t1⟩ := V
  rw [ext_total (by decide) hN] at t1 bx
  generalize hf : (fun k => m0 (B + k)) = f at *
  have l1 := room id f (by decide +kernel) n; have l2 := room (one (· = 33)) f (by decide +kernel) n
  have hA : t.zs.k 1 = 0 ↔ LLOk f n := k1.trans (in_all hN)
  have e184 := le_lt m0 (C + 184) 8
  change Run _ _ _ (sumI .cx 1 ++ (_ :: _ :: _ :: _ :: flagI 3)) t
  refine sum_run (.inl rfl) t1 (by omega) fun za a1 a2 => ?_
  dsimp only [St.set]
  iterate 4 xf ta
  rw [le_off (by omega), le_off (by omega), tm, bx]
  refine flag_ok (b := 3) (A := LLOk f n) (by decide) x1 x2 ct rfl (by dsimp only; rw [a2]; exact hA) fun u rt um => ⟨?_, rt.trans trt⟩
  refine Record.ll_final hg hn hf top ?_
  rw [um]; simp only [puts]
  rw [Nat.add_comm (le m0 (C + 184) 8)]

theorem off_end (trt : t.rt = r) (E : Record.Env W m0 .off C B len) (hg : Record.goes m0 .off C len) (hn : Record.num m0 .off C = n) (tm : t.m = m0) (hN : n ≤ 64 * N) (ta : t.ax = C) (V : OffV 2 3 (fun k => m0 (B + k)) n N t.zs t.bx) :
    Run (code .off) W (fun t => Record.Final m0 .off C B len t.m ∧ t.rt = r) (code .off .sums) t := by
  have x1 := E.xlo; have x2 := E.xhi; have ct := E.ctop; have nl : n ≤ len := hn ▸ hg.2; have top : n < 281474976710656 := by have := E.top; omega
  obtain ⟨bx, -, -, -, k1, t1⟩ := V
  rw [ext_total (by decide) hN] at t1
  rw [small_total hN] at bx
  generalize hf : (fun k => m0 (B + k)) = f at *
  have l1 := room (· / 8) f (by decide +kernel) n; have l2 := room (one (· / 8 = 0)) f (by decide +kernel) n
  have hA : t.zs.k 1 = 0 ↔ SymOk f n := k1.trans (in_all hN)
  have b2 := bits_sum f n
  have n176 : le m0 (C + 176) 8 = n := hn
  change Run _ _ _ (sumI .cx 1 ++ (_ :: _ :: _ :: flagI 7)) t
  refine sum_run (.inl rfl) t1 (by omega) fun za a1 a2 => ?_
  dsimp only [St.set]
  z1
  rw [bx]
  xf ta
  rw [tm, n176]
  rw [show (((total (· / 8) f n + total (one (· / 8 = 0)) f n : Nat) - (n : Nat) : Int) % W64).toNat = total symBits f n by omega]
  xf ta
  refine flag_ok (b := 7) (A := SymOk f n) (by decide) x1 x2 ct rfl (by dsimp only; rw [a2]; exact hA) fun u rt um => ⟨?_, rt.trans trt⟩
  refine Record.off_final hg hn hf top ?_
  rw [um]; simp only [puts]

theorem esc_end (trt : t.rt = r) (E : Record.Env W m0 .esc C B len) (hg : Record.goes m0 .esc C len) (hn : Record.num m0 .esc C = n) (tm : t.m = m0) (hN : n ≤ 64 * N) (ta : t.ax = C) (V : EscV (ext (fun k => m0 (B + k)) n) N t.zs) :
    Run (code .esc) W (fun t => Record.Final m0 .esc C B len t.m ∧ t.rt = r) (code .esc .sums) t := by
  have x1 := E.xlo; have x2 := E.xhi; have ct := E.ctop; have nl : n ≤ len := hn ▸ hg.2; have top : n < 281474976710656 := by have := E.top; omega
  obtain ⟨-, k1, t1⟩ := V
  rw [ext_total (by decide) hN] at t1
  have l1 := room id (fun k => m0 (B + k)) (by decide +kernel) n
  change Run _ _ _ (sumI .cx 1 ++ (_ :: flagI 15)) t
  refine sum_run (.inl rfl) t1 (by omega) fun za a1 a2 => ?_
  dsimp only [St.set]
  xf ta
  refine flag_ok (b := 15) (A := True) (by decide) x1 x2 ct rfl (by dsimp only; rw [a2, k1]; exact ⟨fun _ => trivial, fun _ => rfl⟩) fun u rt um => ⟨?_, rt.trans trt⟩
  exact Record.esc_final hg hn rfl top (by rw [um]; simp only [puts, tm, ite_true])

/-! ### The whole functions -/
/-- The end of the first block, and the loop. -/
theorem stream_ok {co : Lab → List (Ln Lab)} {a b : R} {v : Fin 32} {l : List R} {rowI : List (Ln Lab)} {V : Nat → St → Prop} (R : Regs .cx .dx a b) (hl : .ax ∉ l ∧ .cx ∉ l ∧ .dx ∉ l)
    (e : co .loop = loadI .cx .dx a b v ++ (rowI ++ (nextI .cx .dx .loop ++ [.jmp .sums]))) (top : B + n < 281474976710656) (rd : ∀ k, k < n → Rd W (B + k) 1) (hm : ∀ k, k < n → s.m (B + k) = f k) (cx : s.cx = B) (dx : s.dx = n) (v0 : V 0 s)
    (same : ∀ {i s t}, V i s → t.zs = s.zs → (∀ r, r ≠ .cx → r ≠ .dx → t.get r = s.get r) → V i t)
    (row : ∀ {i s u c''}, 64 * i < n → V i s → Loaded f n i a b v s u → (∀ t, V (i + 1) t → Kept l u t → Run co W Q c'' t) → Run co W Q (rowI ++ c'') u)
    (done : ∀ N t, n ≤ 64 * N → V N t → t.ax = s.ax → t.m = s.m → t.rt = s.rt → Run co W Q (co .sums) t) : Run co W Q [.i (.tst .q .dx), .jcc .e .sums, .jmp .loop] s := by
  have na : a ≠ .ax ∧ b ≠ .ax := by rcases R with ⟨-, -, ⟨rfl, rfl⟩ | ⟨rfl, rfl⟩⟩ | ⟨h, -⟩ <;> first | decide | cases h
  z1
  xj h
  · exact done 0 _ (by omega) (same v0 rfl fun r _ _ => by cases r <;> rfl) rfl rfl rfl
  · refine .jmp ?_
    refine loop_ok (p := .cx) (c := .dx) (i := 0) (V := fun i t => V i t ∧ t.ax = s.ax) (m := s.m) (rt := s.rt) R e top rd hm (fun H z g => ⟨same H.1 z g, (g .ax (by decide) (by decide)).trans H.2⟩)
      (fun lt H L k => row lt H.1 L fun t V' K => k t ⟨V', (K.r .ax hl.1).trans ((L.r .ax na.1.symm na.2.symm).trans H.2)⟩ (K.r .cx hl.2.1) (K.r .dx hl.2.2) K.m K.rt)
      (fun N t h1 _ h3 h4 h5 => .jmp (done N t h1 h3.1 h3.2 h4 h5)) _ rfl (by omega) ⟨cx, dx, rfl, rfl, same v0 rfl fun r _ _ => by cases r <;> rfl, rfl⟩
theorem tok_ok (hr : s.rt = r) (E : Record.Env W m0 .tok C B len) (hm : s.m = m0) : Run (code .tok) W (fun t => Record.Final m0 .tok C B len t.m ∧ t.rt = r) (code .tok .entry) s := by
  have x1 := E.xlo; have x2 := E.xhi; have ct := E.ctop; have shi := E.shi; have slo := E.slo; have top := E.top
  have b0 := E.base; have b8 := E.size; dsimp only [Part.at] at b0 b8; rw [Nat.add_zero] at b0
  uc
  refine Run.i trivial ?_; run_next
  rw [E.arg]
  xf hm
  xf hm
  rw [b0, b8]
  iterate 16 z1
  exact stream_ok (f := fun k => m0 (B + k)) (a := .bx) (b := .si) (v := 10) (l := []) (rowI := tokI 8 5 6 7) (V := fun i t => TokV 8 5 6 7 (ext (fun k => m0 (B + k)) len) i t.zs) (.inl ⟨rfl, rfl, .inl ⟨rfl, rfl⟩⟩) (by decide) rfl top
    (fun k hk => .inr (.inl ⟨by omega, by omega⟩)) (fun k _ => rfl) rfl rfl ⟨by z0, by c4, by c4, by c4, by c4, by c4, by k0, by q0, by q0, by q0, by q0⟩ (fun H z _ => z ▸ H)
    (fun lt H L k => H.row (.inl ⟨rfl, rfl, rfl, rfl⟩) lt (by omega) L.z (L.k 1 (by decide)) L.x k) fun N t h1 V ax tm rt => tok_end (rt.trans hr) E tm h1 ax V
theorem ll_ok (hr : s.rt = r) (E : Record.Env W m0 .ll C B len) (hm : s.m = m0) : Run (code .ll) W (fun t => Record.Final m0 .ll C B len t.m ∧ t.rt = r) (code .ll .entry) s := by
  have shi := E.shi; have slo := E.slo; have top := E.top
  refine Record.open_ok (bad := Lab.bad) rfl hr E (by decide) hm fun t hg ax hm cx dx hr => ?_
  have nl := hg.2
  iterate 6 z1
  exact stream_ok (f := fun k => m0 (B + k)) (a := .si) (b := .di) (v := 3) (l := [.bx, .si]) (rowI := llI true) (V := fun i t => LLV (fun k => m0 (B + k)) (Record.num m0 .ll C) i t.zs t.bx) (.inl ⟨rfl, rfl, .inr ⟨rfl, rfl⟩⟩) (by decide) rfl (by omega)
    (fun k hk => .inr (.inl ⟨by omega, by omega⟩)) (fun k _ => by dsimp only; rw [hm]) cx dx ⟨rfl, by z0, by c4, by k0, by q0⟩ (fun H z g => by have e := g .bx (by decide) (by decide); dsimp only [St.get] at e ⊢; rw [z, e]; exact H)
    (fun lt H L k => LLV.row (r := true) lt (by omega) H (L.r .bx (by decide) (by decide)) L.z (L.k 1 (by decide)) L.mask L.x k) fun N t h1 V ta tm rt => ll_end (rt.trans hr) E hg rfl (tm.trans hm) h1 (ta.trans ax) V
theorem off_ok (hr : s.rt = r) (E : Record.Env W m0 .off C B len) (hm : s.m = m0) : Run (code .off) W (fun t => Record.Final m0 .off C B len t.m ∧ t.rt = r) (code .off .entry) s := by
  have shi := E.shi; have slo := E.slo; have top := E.top
  refine Record.open_ok (bad := Lab.bad) rfl hr E (by decide) hm fun t hg ax hm cx dx hr => ?_
  have nl := hg.2
  iterate 8 z1
  exact stream_ok (f := fun k => m0 (B + k)) (a := .si) (b := .di) (v := 4) (l := [.bx, .si]) (rowI := offI true) (V := fun i t => OffV 2 3 (fun k => m0 (B + k)) (Record.num m0 .off C) i t.zs t.bx) (.inl ⟨rfl, rfl, .inr ⟨rfl, rfl⟩⟩) (by decide) rfl (by omega)
    (fun k hk => .inr (.inl ⟨by omega, by omega⟩)) (fun k _ => by dsimp only; rw [hm]) cx dx ⟨rfl, by z0, by c4, by c4, by k0, by q0⟩ (fun H z g => by have e := g .bx (by decide) (by decide); dsimp only [St.get] at e ⊢; rw [z, e]; exact H)
    (fun lt H L k => OffV.row (r := true) lt (by omega) H (L.r .bx (by decide) (by decide)) L.z (L.k 1 (by decide)) L.mask L.x k) fun N t h1 V ta tm rt => off_end (rt.trans hr) E hg rfl (tm.trans hm) h1 (ta.trans ax) V
theorem esc_ok (hr : s.rt = r) (E : Record.Env W m0 .esc C B len) (hm : s.m = m0) : Run (code .esc) W (fun t => Record.Final m0 .esc C B len t.m ∧ t.rt = r) (code .esc .entry) s := by
  have shi := E.shi; have slo := E.slo; have top := E.top
  refine Record.open_ok (bad := Lab.bad) rfl hr E (by decide) hm fun t hg ax hm cx dx hr => ?_
  have nl := hg.2
  iterate 3 z1
  exact stream_ok (f := fun k => m0 (B + k)) (a := .bx) (b := .si) (v := 2) (l := []) (rowI := escI) (V := fun i t => EscV (ext (fun k => m0 (B + k)) (Record.num m0 .esc C)) i t.zs) (.inl ⟨rfl, rfl, .inl ⟨rfl, rfl⟩⟩) (by decide) rfl (by omega)
    (fun k hk => .inr (.inl ⟨by omega, by omega⟩)) (fun k _ => by dsimp only; rw [hm]) cx dx ⟨by z0, by zv; exact BitVec.xor_self, by q0⟩ (fun H z _ => z ▸ H)
    (fun lt H L k => H.row lt (by omega) L.z (L.k 1 (by decide)) L.x k) fun N t h1 V ta tm rt => esc_end (rt.trans hr) E hg rfl (tm.trans hm) h1 (ta.trans ax) V
end
theorem run {m0 : Nat → Byte} (g : Part) (E : Record.Env W m0 g C B len) (s : St) (hm : s.m = m0) : Run (code g) W (fun t => Record.Final m0 g C B len t.m ∧ t.rt = s.rt) (code g .entry) s := by
  cases g
  · exact tok_ok rfl E hm
  · exact ll_ok rfl E hm
  · exact off_ok rfl E hm
  · exact esc_ok rfl E hm
end Minlz.Simd.Count.AVX512.Record
