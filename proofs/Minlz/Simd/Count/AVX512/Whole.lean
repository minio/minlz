import Minlz.Embed
import Minlz.Simd.Count.AVX512.Values
import Minlz.Simd.Count.AVX512.Code
import Minlz.Simd.Count.AMD64.Whole
/-! The three older AVX-512 functions, which count what the streams of a SIMD block use and give the numbers as results, on the proof's machine. -/
namespace Minlz.Simd.Count.AVX512
open Minlz.Asm Minlz.Simd
open _root_.Minlz.Simd.Count.AMD64 (escBits form Res2 Res4 flag_byte)
set_option linter.unusedSimpArgs false
variable {co : Lab → List (Ln Lab)} {W : World} {Q : St → Prop} {m0 : Nat → Byte} {B n N : Nat} {f : Nat → Byte} {s : St} {c' : List (Ln Lab)}

/-! ### The ends -/
def okI (k : Nat) : List (Ln Lab) := [.i (.avx (.ktst 1 1)), .i (.setb .e .ax), .i (.res 1 k .ax)]
theorem ok_ok (k : Nat) {A : Prop} [Decidable A] (h : s.zs.k 1 = 0 ↔ A) (hr : W.xhi = W.xlo + (k + 1))
    (g : ∀ u : St, u.zs = s.zs → u.dx = s.dx → le u.m (W.xlo + k) 1 = (if A then 1 else 0) → (∀ a n, a + n ≤ W.xlo + k → le u.m a n = le s.m a n) → Run co W Q c' u) : Run co W Q (okI k ++ c') s := by
  simp only [okI, List.cons_append, List.nil_append]
  z1
  refine Run.i (Option.some_ne_none _) ?_; run_next
  refine Run.i (by dsimp only [ok, World.More]; omega) ?_; run_next
  refine g _ rfl rfl ?_ fun a n ha => by dsimp only; exact le_off (by omega)
  rw [le_put1]; dsimp only [holds]
  have e : (s.zs.k 1 ||| s.zs.k 1 == 0) = decide A := by
    rw [BitVec.or_self]
    by_cases a : A
    · rw [decide_eq_true a, h.2 a]; rfl
    · rw [decide_eq_false a]; simpa using fun x => a (h.1 x)
  rw [e, flag_byte]
/-- The end of the functions that count literal lengths and offset symbols. -/
def endI : List (Ln Lab) := okI 8 ++ (sumI .ax 1 ++ [.i (.result (.r .ax)), .i (.res 8 0 .dx), .i (.avx .vzero), .ret])
theorem end2 {g z : Nat → Nat} {A : Prop} [Decidable A] (hg : ∀ b : Byte, g b.toNat ≤ 255) (hz : ∀ b : Byte, z b.toNat ≤ 255) (top : n < 281474976710656) (hx : W.xhi = W.xlo + 9) (hA : s.zs.k 1 = 0 ↔ A)
    (h1 : quads (s.zs.z 1) = total g f n) (h2 : s.dx = total z f n) : Run co W (Res2 g z A W f n) endI s := by
  have r1 := room g f hg n; have r2 := room z f hz n
  refine ok_ok 8 hA hx fun u uz ud hk _ => ?_
  refine sum_run (S := total g f n) (.inl rfl) (by rw [uz]; exact h1) (by omega) fun z' _ _ => ?_
  dsimp only [St.set]
  refine Run.i trivial ?_; run_next
  refine Run.i (by dsimp only [ok, World.More]; omega) ?_; run_next
  refine Run.i trivial ?_
  refine .ret ⟨rfl, ?_, ?_⟩
  · dsimp only [next, Z.next]; rw [ud, h2]; exact le_put8 (by omega)
  · dsimp only [next, Z.next]; rw [le_off (by omega)]; exact hk
theorem end4 (top : n < 281474976710656) (hx : W.xhi = W.xlo + 25) (hN : n ≤ 64 * N) (V : TokV 5 7 8 6 (ext f n) N s.zs) :
    Run co W (Res4 W f n) (okI 24 ++ (sumI .ax 1 ++ (.i (.result (.r .ax)) :: (sumI .ax 2 ++ (.i (.res 8 0 .ax) :: (sumI .ax 3 ++ (.i (.res 8 8 .ax) :: (sumI .ax 4 ++ [.i (.res 8 16 .ax), .i (.avx .vzero), .ret])))))))) s := by
  obtain ⟨-, -, -, -, -, -, k1, t1, t2, t3, t4⟩ := V
  rw [ext_total (by decide) hN] at t1 t2 t3 t4
  have l1 := room (· / 4) f (by decide +kernel) n; have l2 := room (· / 2 % 2 * 2) f (by decide +kernel) n; have l3 := room (· % 2) f (by decide +kernel) n; have l4 := room escBits f (by decide +kernel) n
  refine ok_ok 24 (A := TokOk f n) (k1.trans (ext_all (P := fun b => b.toNat ≤ 135) (by decide) hN)) hx fun u uz _ hk _ => ?_
  rw [← uz] at t1 t2 t3 t4
  refine sum_run (.inl rfl) t1 (by omega) fun za a1 _ => ?_
  refine Run.i trivial ?_; dsimp only [St.set]; run_next
  refine sum_run (S := total (· / 2 % 2 * 2) f n) (.inr (.inl rfl)) ((congrArg quads (a1 2 (by decide) (by decide))).trans t2) (by omega) fun zb b1 _ => ?_
  refine Run.i (by dsimp only [ok, World.More]; omega) ?_; dsimp only [St.set]; run_next
  refine sum_run (S := total (· % 2) f n) (.inr (.inr (.inl rfl))) ((congrArg quads ((b1 3 (by decide) (by decide)).trans (a1 3 (by decide) (by decide)))).trans t3) (by omega) fun zc c1 _ => ?_
  refine Run.i (by dsimp only [ok, World.More]; omega) ?_; dsimp only [St.set]; run_next
  refine sum_run (S := total escBits f n) (.inr (.inr (.inr rfl))) ((congrArg quads ((c1 4 (by decide) (by decide)).trans ((b1 4 (by decide) (by decide)).trans (a1 4 (by decide) (by decide))))).trans t4) (by omega) fun zd _ _ => ?_
  refine Run.i (by dsimp only [ok, World.More]; omega) ?_; dsimp only [St.set]; run_next
  refine Run.i trivial ?_
  refine .ret ⟨rfl, ?_, ?_, ?_, ?_⟩ <;> dsimp only [next, Z.next]
  · rw [le_off (by omega), le_off (by omega)]; exact le_put8 (by omega)
  · rw [le_off (by omega)]; exact le_put8 (by omega)
  · exact le_put8 (by omega)
  · rw [le_off (by omega), le_off (by omega), le_off (by omega)]; exact hk

theorem end6 (top : n < 281474976710656) (hx : W.xhi = W.xlo + 41) (hN : n ≤ 64 * N) (V : EntV (ext f n) N s.zs s.dx s.bx) :
    Run co W (Post form .ent W f n) (.i (.res 8 16 .dx) :: .i (.res 8 24 .bx) :: (okI 40 ++ (sumI .ax 1 ++ (.i (.result (.r .ax)) :: (sumI .ax 2 ++ (.i (.res 8 0 .ax) ::
      (sumI .ax 3 ++ (.i (.res 8 8 .ax) :: (sumI .ax 4 ++ [.i (.res 8 32 .ax), .i (.avx .vzero), .ret]))))))))) s := by
  obtain ⟨v, w, -, -, -, -, -, -, -, k1, t1, t2, t3, t4⟩ := V
  rw [ext_total (by decide) hN] at v w t1 t2 t3 t4
  have l1 := room (· / 4) f (by decide +kernel) n; have l2 := room (· / 2 % 2 * 2) f (by decide +kernel) n; have l3 := room (· % 2) f (by decide +kernel) n; have l4 := room entCode f (by decide +kernel) n
  have l5 := room (one (· / 4 = 33)) f (by decide +kernel) n; have l6 := room (one (136 ≤ ·)) f (by decide +kernel) n
  refine Run.i (by dsimp only [ok, World.More]; omega) ?_; run_next
  refine Run.i (by dsimp only [ok, World.More]; omega) ?_; run_next
  refine ok_ok 40 (A := EntOk f n) (k1.trans (ext_all (P := fun b => b.toNat ≤ 199 ∧ (136 ≤ b.toNat → b.toNat % 2 = 0)) (by decide) hN)) hx fun u uz _ hk hm => ?_
  have m3 := (hm (W.xlo + 16) 8 (by omega)).trans ((le_off (by omega)).trans (le_put8 (by omega)))
  have m4 := (hm (W.xlo + 24) 8 (by omega)).trans (le_put8 (by omega))
  dsimp only at uz
  rw [← uz] at t1 t2 t3 t4
  refine sum_run (.inl rfl) t1 (by omega) fun za a1 _ => ?_
  refine Run.i trivial ?_; dsimp only [St.set]; run_next
  refine sum_run (S := total (· / 2 % 2 * 2) f n) (.inr (.inl rfl)) ((congrArg quads (a1 2 (by decide) (by decide))).trans t2) (by omega) fun zb b1 _ => ?_
  refine Run.i (by dsimp only [ok, World.More]; omega) ?_; dsimp only [St.set]; run_next
  refine sum_run (S := total (· % 2) f n) (.inr (.inr (.inl rfl))) ((congrArg quads ((b1 3 (by decide) (by decide)).trans (a1 3 (by decide) (by decide)))).trans t3) (by omega) fun zc c1 _ => ?_
  refine Run.i (by dsimp only [ok, World.More]; omega) ?_; dsimp only [St.set]; run_next
  refine sum_run (S := total entCode f n) (.inr (.inr (.inr rfl))) ((congrArg quads ((c1 4 (by decide) (by decide)).trans ((b1 4 (by decide) (by decide)).trans (a1 4 (by decide) (by decide))))).trans t4) (by omega) fun zd _ _ => ?_
  refine Run.i (by dsimp only [ok, World.More]; omega) ?_; dsimp only [St.set]; run_next
  refine Run.i trivial ?_
  refine .ret ⟨rfl, ?_, ?_, ?_, ?_, ?_, ?_⟩ <;> dsimp only [next, Z.next]
  · rw [le_off (by omega), le_off (by omega)]; exact (le_put8 (by omega)).trans (twice _ _)
  · rw [le_off (by omega)]; exact (le_put8 (by omega)).trans (odds _ _)
  · rw [le_off (by omega), le_off (by omega), le_off (by omega)]; exact m3.trans v
  · rw [le_off (by omega), le_off (by omega), le_off (by omega)]; exact m4.trans w
  · exact le_put8 (by omega)
  · change le _ (W.xlo + 40) 1 = _; rw [le_off (by omega), le_off (by omega), le_off (by omega)]; exact hk

/-! ### The whole functions -/
/-- The loop of each function. `n` is above 0, so that it runs once at least. -/
theorem loop_run {a b : R} {v : Fin 32} {l : List R} {rowI e : List (Ln Lab)} {V : Nat → St → Prop} (R : Regs .ax .cx a b) (hl : .ax ∉ l ∧ .cx ∉ l) (h : co .loop = loadI .ax .cx a b v ++ (rowI ++ (nextI .ax .cx .loop ++ e)))
    (E : Env W B n N) (ax : s.ax = B) (cx : s.cx = n) (hm : ∀ k, k < n → s.m (B + k) = f k) (v0 : V 0 s) (same : ∀ {i s t}, V i s → t.zs = s.zs → (∀ r, r ≠ .ax → r ≠ .cx → t.get r = s.get r) → V i t)
    (row : ∀ {i s u c''}, 64 * i < n → V i s → Loaded f n i a b v s u → (∀ t, V (i + 1) t → Kept l u t → Run co W Q c'' t) → Run co W Q (rowI ++ c'') u)
    (done : ∀ N t, n ≤ 64 * N → V N t → Run co W Q e t) : Run co W Q (co .loop) s := by
  have pos := E.pos; have slo := E.slo; have shi := E.shi
  exact loop_ok (p := .ax) (c := .cx) (i := 0) (V := V) (m := s.m) (rt := s.rt) R h E.top (fun k hk => .inr (.inl ⟨by omega, by omega⟩)) hm same (fun lt H L k => row lt H L fun t V' K => k t V' (K.r .ax hl.1) (K.r .cx hl.2) K.m K.rt)
    (fun N t h1 _ h3 _ _ => done N t h1 h3) _ rfl (by omega) ⟨ax, cx, rfl, rfl, v0⟩
theorem run (g : Fn) (E : Env W B n (8 * (g.outs form - 1) + 1)) (s : St) (hm : s.m = m0) : Run (code g) W (Post form g W (fun k => m0 (B + k)) n) (code g .entry) s := by
  have a0 := E.a0; have a1 := E.a1; have top := E.top; have hx := E.res
  cases g
  case tok =>
    refine mono (fun _ => Res4.post) ?_
    uc
    iterate 2 xv
    rw [a0, a1]
    iterate 16 z1
    refine .jmp ?_
    exact loop_run (a := .dx) (b := .bx) (v := 10) (l := []) (rowI := tokI 5 7 8 6) (V := fun i t => TokV 5 7 8 6 (ext (fun k => m0 (B + k)) n) i t.zs) (.inr ⟨rfl, rfl, .inl ⟨rfl, rfl⟩⟩) (by decide) rfl E rfl rfl (fun k _ => by dsimp only; rw [hm])
      ⟨by z0, by c4, by c4, by c4, by c4, by c4, by k0, by q0, by q0, by q0, by q0⟩ (fun H z _ => z ▸ H) (fun lt H L k => H.row (.inr ⟨rfl, rfl, rfl, rfl⟩) lt (by omega) L.z (L.k 1 (by decide)) L.x k) fun N t h1 V => end4 (by omega) hx h1 V
  case ll =>
    refine mono (fun _ => Res2.ll) ?_
    uc
    iterate 2 xv
    rw [a0, a1]
    iterate 6 z1
    refine .jmp ?_
    exact loop_run (a := .bx) (b := .si) (v := 3) (l := [.dx, .bx]) (rowI := llI false) (V := fun i t => LLV (fun k => m0 (B + k)) n i t.zs t.dx) (.inr ⟨rfl, rfl, .inr (.inl ⟨rfl, rfl⟩)⟩) (by decide) rfl E rfl rfl (fun k _ => by dsimp only; rw [hm])
      ⟨rfl, by z0, by c4, by k0, by q0⟩ (fun H z g => by have e := g .dx (by decide) (by decide); dsimp only [St.get] at e ⊢; rw [z, e]; exact H) (fun lt H L k => LLV.row (r := false) lt (by omega) H (L.r .dx (by decide) (by decide)) L.z (L.k 1 (by decide)) L.mask L.x k)
      fun N t h1 V => end2 (by decide +kernel) (by decide +kernel) (by omega) hx (V.k1.trans (in_all h1)) (V.z1.trans (ext_total rfl h1)) (V.v.trans (ext_total (by decide) h1))
  case off =>
    refine mono (fun _ => Res2.off) ?_
    uc
    iterate 2 xv
    rw [a0, a1]
    iterate 8 z1
    refine .jmp ?_
    exact loop_run (a := .bx) (b := .si) (v := 4) (l := [.dx, .bx]) (rowI := offI false) (V := fun i t => OffV 3 2 (fun k => m0 (B + k)) n i t.zs t.dx) (.inr ⟨rfl, rfl, .inr (.inl ⟨rfl, rfl⟩)⟩) (by decide) rfl E rfl rfl (fun k _ => by dsimp only; rw [hm])
      ⟨rfl, by z0, by c4, by c4, by k0, by q0⟩ (fun H z g => by have e := g .dx (by decide) (by decide); dsimp only [St.get] at e ⊢; rw [z, e]; exact H) (fun lt H L k => OffV.row (r := false) lt (by omega) H (L.r .dx (by decide) (by decide)) L.z (L.k 1 (by decide)) L.mask L.x k)
      fun N t h1 V => end2 (by decide +kernel) (by decide +kernel) (by omega) hx (V.k1.trans (in_all h1)) (V.z1.trans (ext_total rfl h1)) (V.v.trans (small_total h1))
  case ent =>
    uc
    iterate 2 xv
    rw [a0, a1]
    iterate 20 z1
    refine .jmp ?_
    exact loop_run (a := .si) (b := .di) (v := 11) (l := [.dx, .bx, .si]) (rowI := entI) (V := fun i t => EntV (ext (fun k => m0 (B + k)) n) i t.zs t.dx t.bx) (.inr ⟨rfl, rfl, .inr (.inr ⟨rfl, rfl⟩)⟩) (by decide) rfl E rfl rfl (fun k _ => by dsimp only; rw [hm])
      ⟨rfl, rfl, by z0, by c4, by c4, by c4, by c4, by c4, by c4, by k0, by q0, by q0, by q0, by q0⟩
      (fun H z g => by have e := g .dx (by decide) (by decide); have e' := g .bx (by decide) (by decide); dsimp only [St.get] at e e' ⊢; rw [z, e, e']; exact H)
      (fun lt H L k => EntV.row lt (by omega) H (L.r .dx (by decide) (by decide)) (L.r .bx (by decide) (by decide)) L.z (L.k 1 (by decide)) L.x k) fun N t h1 V => end6 (by omega) hx h1 V
end Minlz.Simd.Count.AVX512
