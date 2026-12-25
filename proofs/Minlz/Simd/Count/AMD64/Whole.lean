import Minlz.Simd.Count.AMD64.Rows
import Minlz.Simd.Count.AMD64.Code
/-! The AVX2 functions that count what the streams of a SIMD block use, on the proof's machine. -/
namespace Minlz.Simd.Count.AMD64
open Minlz.Asm Minlz.Simd
set_option linter.unusedSimpArgs false
variable {W : World} {m0 : Nat → Byte} {B N : Nat} {Q : St → Prop}

/-- One byte that says whether all is as it should be. -/
theorem flag_byte {d : Nat} {c : Prop} [Decidable c] : lower 1 d (if some (decide c) = some true then 1 else 0) % 256 = if c then 1 else 0 := by
  rw [lower, Nat.pow_one, Nat.mul_comm, Nat.mul_add_mod]; by_cases h : c <;> simp [h]
/-- The end of each function: whether all bytes are as they should be. -/
def okI (k : Nat) : List I := [.mask .ax .x1, .cmp .d .ax (.i 4294967295), .setb .e .ax, .res 1 k .ax]
theorem ok_ok {Lab : Type} {code : Lab → List (Ln Lab)} {c : List (Ln Lab)} (k : Nat) {s : St} {P : Nat → Prop} {A : Prop} [Decidable A] (h : Flag P s.x1 N) (hA : A ↔ ∀ k, k < 32 * N → P k) (hr : W.xhi = W.xlo + (k + 1))
    (g : ∀ a z b l m, le m (W.xlo + k) 1 = (if A then 1 else 0) → Run code W Q c { s with ax := a, zf := z, cf := b, lf := l, m := m }) : Run code W Q ((okI k).map .i ++ c) s := by
  simp only [okI, List.map_cons, List.map_nil, List.cons_append, List.nil_append]
  iterate 2 xv
  refine Run.i (Option.some_ne_none _) ?_; run_next
  refine Run.i (by dsimp only [ok, World.More]; omega) ?_; run_next
  refine g _ _ _ _ _ ?_
  rw [le_put1]; dsimp only [holds]; rw [flag_byte]
  have b := h.mask hA
  by_cases a : A
  · rw [ite_eq_left a, ite_eq_left (b.2 a)]
  · rw [ite_eq_right a, ite_eq_right fun x => a (b.1 x)]

/-! ### Literal lengths and offset symbols
The two functions have the same loop, but for what they count. -/
/-- What the functions leave: the sum of `g` of the bytes, how many have `z`, and whether all are from 1 to `h`. -/
structure Res2 (g z : Nat → Nat) (A : Prop) [Decidable A] (W : World) (f : Nat → Byte) (n : Nat) (t : St) : Prop where
  sum : t.rt = total g f n
  cnt : le t.m W.xlo 8 = total z f n
  ok : le t.m (W.xlo + 8) 1 = if A then 1 else 0

/-- The end of both. -/
theorem end2 {Lab : Type} {code : Lab → List (Ln Lab)} {g z : Nat → Nat} {A : Prop} [Decidable A] {P : Nat → Prop} {f : Nat → Byte} {s : St} (hg : ∀ b : Byte, g b.toNat ≤ 255) (hz : ∀ b : Byte, z b.toNat ≤ 255) (hN : 32 * N < 281474976710656)
    (hx : W.xhi = W.xlo + 9) (hA : A ↔ ∀ k, k < 32 * N → P k)
    (x1 : Flag P s.x1 N) (x2 : tot 8 4 s.x2 = total g f (32 * N)) (x3 : tot 8 4 s.x3 = total z f (32 * N)) :
    Run code W (Res2 g z A W f (32 * N)) ((okI 8).map .i ++ ((sumI .x1 .ax .x2).map .i ++ (.i (.result (.r .ax)) :: ((sumI .x1 .ax .x3).map .i ++ [.i (.res 8 0 .ax), .i .vzero, .ret])))) s := by
  have r2 := room g f hg (32 * N); have r3 := room z f hz (32 * N)
  refine ok_ok 8 x1 hA hx fun _ _ _ _ m hk => ?_
  refine sum_ok .x2 .x1 .ax (by decide) (.inl rfl) (S := total g f (32 * N)) x2 (by omega) fun _ _ => ?_
  refine Run.i trivial ?_; run_next
  refine sum_ok .x3 .x1 .ax (by decide) (.inl rfl) (S := total z f (32 * N)) x3 (by omega) fun _ _ => ?_
  refine Run.i (by dsimp only [ok, World.More]; omega) ?_; run_next
  refine Run.i trivial ?_; run_next
  refine .ret ⟨rfl, ?_, ?_⟩
  · dsimp only; exact le_put8 (by omega)
  · dsimp only; rw [le_off (by omega)]; exact hk

/-- Where the loops are before row `i`. -/
structure At (m0 : Nat → Byte) (B N i : Nat) (s : St) : Prop where
  ax : s.ax = B + 32 * i
  cx : s.cx = B + 32 * N
  m : s.m = m0
theorem ll_loop (E : Env W B (32 * N) 9) : ∀ (d i : Nat) (s : St), N - i = d → i < N → At m0 B N i s → LLV (fun k => m0 (B + k)) i s →
    Run (code .ll) W (Res2 id (one (· = 33)) (LLOk (fun k => m0 (B + k)) (32 * N)) W (fun k => m0 (B + k)) (32 * N)) (code .ll .loop) s := by
  have top := E.top; have slo := E.slo; have shi := E.shi
  intro d
  induction d with
  | zero => intro i s h h'; omega
  | succ d ih =>
  intro i s hd hi ⟨ax, cx, hm⟩ v
  show Run (code .ll) _ _ (.i (.ldy (.v 0) ⟨.ax, none, 0, 0, .x1⟩) :: (llI.map .i ++ .i (.add .q .ax .ax (.i 32)) :: .i (.cmp .q .ax (.r .cx)) :: .jcc .b .loop :: _)) s
  refine Run.i (by run_ok; nw; exact .inr (.inl ⟨by omega, by omega⟩)) ?_
  run_next; nw
  refine LLV.row (f := fun k => m0 (B + k)) (i := i) (⟨v.x0, v.x4, v.x5, v.x1, v.x2, v.x3⟩) (by omega) (fun j hj => by simp only [ite_true]; rw [hm, ax]; congr 1; omega) fun t v' e => ?_
  have e1 := e.r .ax; have e3 := e.r .cx; have em := e.m; dsimp only [St.get] at e1 e3 em
  x1; x1; xj h
  · exact ih (i + 1) _ (by omega) (by omega) ⟨by dsimp only; omega, by dsimp only; omega, em.trans hm⟩ (⟨v'.x0, v'.x4, v'.x5, v'.x1, v'.x2, v'.x3⟩)
  · obtain rfl : N = i + 1 := by omega
    exact end2 (by decide +kernel) (by decide +kernel) (by omega) E.res Iff.rfl v'.x1 v'.x2 v'.x3

theorem off_loop (E : Env W B (32 * N) 9) : ∀ (d i : Nat) (s : St), N - i = d → i < N → At m0 B N i s → OffV (fun k => m0 (B + k)) i s →
    Run (code .off) W (Res2 (· / 8) (one (· / 8 = 0)) (SymOk (fun k => m0 (B + k)) (32 * N)) W (fun k => m0 (B + k)) (32 * N)) (code .off .loop) s := by
  have top := E.top; have slo := E.slo; have shi := E.shi
  intro d
  induction d with
  | zero => intro i s h h'; omega
  | succ d ih =>
  intro i s hd hi ⟨ax, cx, hm⟩ v
  show Run (code .off) _ _ (.i (.ldy (.v 1) ⟨.ax, none, 0, 0, .x1⟩) :: (offI.map .i ++ .i (.add .q .ax .ax (.i 32)) :: .i (.cmp .q .ax (.r .cx)) :: .jcc .b .loop :: _)) s
  refine Run.i (by run_ok; nw; exact .inr (.inl ⟨by omega, by omega⟩)) ?_
  run_next; nw
  refine OffV.row (f := fun k => m0 (B + k)) (i := i) (⟨v.x0, v.x4, v.x5, v.v0, v.x1, v.x2, v.x3⟩) (by omega) (fun j hj => by simp only [ite_true]; rw [hm, ax]; congr 1; omega) fun t v' e => ?_
  have e1 := e.r .ax; have e3 := e.r .cx; have em := e.m; dsimp only [St.get] at e1 e3 em
  x1; x1; xj h
  · exact ih (i + 1) _ (by omega) (by omega) ⟨by dsimp only; omega, by dsimp only; omega, em.trans hm⟩ (⟨v'.x0, v'.x4, v'.x5, v'.v0, v'.x1, v'.x2, v'.x3⟩)
  · obtain rfl : N = i + 1 := by omega
    exact end2 (by decide +kernel) (by decide +kernel) (by omega) E.res Iff.rfl v'.x1 v'.x2 v'.x3

/-! ### Tokens -/
/-- What the function leaves. -/
structure Res4 (W : World) (f : Nat → Byte) (n : Nat) (t : St) : Prop where
  sum : t.rt = total (· / 4) f n
  lit : le t.m W.xlo 8 = total (· / 2 % 2 * 2) f n
  rep : le t.m (W.xlo + 8) 8 = total (· % 2) f n
  esc : le t.m (W.xlo + 16) 8 = total escBits f n
  ok : le t.m (W.xlo + 24) 1 = if TokOk f n then 1 else 0

theorem tok_loop (E : Env W B (32 * N) 25) : ∀ (d i : Nat) (s : St), N - i = d → i < N → At m0 B N i s → TokV (fun k => m0 (B + k)) i s →
    Run (code .tok) W (Res4 W (fun k => m0 (B + k)) (32 * N)) (code .tok .loop) s := by
  have top := E.top; have slo := E.slo; have shi := E.shi
  intro d
  induction d with
  | zero => intro i s h h'; omega
  | succ d ih =>
  intro i s hd hi ⟨ax, cx, hm⟩ v
  show Run (code .tok) _ _ (.i (.ldy (.v 5) ⟨.ax, none, 0, 0, .x1⟩) :: (tokI.map .i ++ .i (.add .q .ax .ax (.i 32)) :: .i (.cmp .q .ax (.r .cx)) :: .jcc .b .loop :: _)) s
  refine Run.i (by run_ok; nw; exact .inr (.inl ⟨by omega, by omega⟩)) ?_
  run_next; nw
  refine TokV.row (f := fun k => m0 (B + k)) (i := i) (⟨v.x0, v.v0, v.v1, v.v2, v.v3, v.v4, v.x1, v.x2, v.x3, v.x4, v.x5⟩) (by omega) (fun j hj => by simp only [ite_true]; rw [hm, ax]; congr 1; omega) fun t v' e => ?_
  have e1 := e.r .ax; have e3 := e.r .cx; have em := e.m; dsimp only [St.get] at e1 e3 em
  x1; x1; xj h
  · exact ih (i + 1) _ (by omega) (by omega) ⟨by dsimp only; omega, by dsimp only; omega, em.trans hm⟩ (⟨v'.x0, v'.v0, v'.v1, v'.v2, v'.v3, v'.v4, v'.x1, v'.x2, v'.x3, v'.x4, v'.x5⟩)
  · obtain rfl : N = i + 1 := by omega
    have hx := E.res
    have r2 := room (· / 4) (fun k => m0 (B + k)) (by decide +kernel) (32 * (i + 1)); have r3 := room (· / 2 % 2 * 2) (fun k => m0 (B + k)) (by decide +kernel) (32 * (i + 1))
    have r4 := room (· % 2) (fun k => m0 (B + k)) (by decide +kernel) (32 * (i + 1)); have r5 := room escBits (fun k => m0 (B + k)) (by decide +kernel) (32 * (i + 1))
    refine ok_ok 24 (A := TokOk (fun k => m0 (B + k)) (32 * (i + 1))) v'.x1 Iff.rfl E.res fun _ _ _ _ m hk => ?_
    refine sum_ok .x2 .x1 .ax (by decide) (.inl rfl) (S := total (· / 4) (fun k => m0 (B + k)) (32 * (i + 1))) v'.x2 (by omega) fun _ _ => ?_
    refine Run.i trivial ?_; run_next
    refine sum_ok .x3 .x1 .ax (by decide) (.inl rfl) (S := total (· / 2 % 2 * 2) (fun k => m0 (B + k)) (32 * (i + 1))) v'.x3 (by omega) fun _ _ => ?_
    refine Run.i (by dsimp only [ok, World.More]; omega) ?_; run_next
    refine sum_ok .x4 .x1 .ax (by decide) (.inl rfl) (S := total (· % 2) (fun k => m0 (B + k)) (32 * (i + 1))) v'.x4 (by omega) fun _ _ => ?_
    refine Run.i (by dsimp only [ok, World.More]; omega) ?_; run_next
    refine sum_ok .x5 .x1 .ax (by decide) (.inl rfl) (S := total escBits (fun k => m0 (B + k)) (32 * (i + 1))) v'.x5 (by omega) fun _ _ => ?_
    refine Run.i (by dsimp only [ok, World.More]; omega) ?_; run_next
    refine Run.i trivial ?_; run_next
    refine .ret ⟨rfl, ?_, ?_, ?_, ?_⟩ <;> dsimp only
    · rw [le_off (by omega), le_off (by omega)]; exact le_put8 (by omega)
    · rw [le_off (by omega)]; exact le_put8 (by omega)
    · exact le_put8 (by omega)
    · rw [le_off (by omega), le_off (by omega), le_off (by omega)]; exact hk

/-! ### Tokens of a block with a phrase book -/
theorem ent_loop (E : Env W B (32 * N) 41) (T : EntTab W m0) : ∀ (d i : Nat) (s : St), N - i = d → i < N → At m0 B N i s → EntV (fun k => m0 (B + k)) i s →
    Run (code .ent) W (Post ⟨2, 4, true⟩ .ent W (fun k => m0 (B + k)) (32 * N)) (code .ent .loop) s := by
  have top := E.top; have slo := E.slo; have shi := E.shi
  intro d
  induction d with
  | zero => intro i s h h'; omega
  | succ d ih =>
  intro i s hd hi ⟨ax, cx, hm⟩ v
  show Run (code .ent) _ _ (.i (.ldy (.v 2) ⟨.ax, none, 0, 0, .x1⟩) :: (entI.map .i ++ .i (.add .q .ax .ax (.i 32)) :: .i (.cmp .q .ax (.r .cx)) :: .jcc .b .loop :: _)) s
  refine Run.i (by run_ok; nw; exact .inr (.inl ⟨by omega, by omega⟩)) ?_
  run_next; nw
  refine EntV.row (f := fun k => m0 (B + k)) (i := i) (by dsimp only; rw [hm]; exact T) (⟨v.x0, v.x1, v.x2, v.x3, v.x4, v.x5, v.v0, v.v1⟩) (by omega) (fun j hj => by simp only [ite_true]; rw [hm, ax]; congr 1; omega) fun t v' e => ?_
  have e1 := e.r .ax; have e3 := e.r .cx; have em := e.m; dsimp only [St.get] at e1 e3 em
  x1; x1; xj h
  · exact ih (i + 1) _ (by omega) (by omega) ⟨by dsimp only; omega, by dsimp only; omega, em.trans hm⟩ (⟨v'.x0, v'.x1, v'.x2, v'.x3, v'.x4, v'.x5, v'.v0, v'.v1⟩)
  · obtain rfl : N = i + 1 := by omega
    have hx := E.res
    have r2 := room (· / 4) (fun k => m0 (B + k)) (by decide +kernel) (32 * (i + 1)); have r3 := room (· / 2 % 2 * 2) (fun k => m0 (B + k)) (by decide +kernel) (32 * (i + 1))
    have r4 := room (· % 2) (fun k => m0 (B + k)) (by decide +kernel) (32 * (i + 1)); have r5 := room (one (· / 4 = 33)) (fun k => m0 (B + k)) (by decide +kernel) (32 * (i + 1))
    have r6 := room (one (136 ≤ ·)) (fun k => m0 (B + k)) (by decide +kernel) (32 * (i + 1)); have r7 := room entCode (fun k => m0 (B + k)) (by decide +kernel) (32 * (i + 1))
    refine ok_ok 40 (A := EntOk (fun k => m0 (B + k)) (32 * (i + 1))) v'.x1 Iff.rfl E.res fun _ _ _ _ m hk => ?_
    refine sum_ok .x2 .x1 .ax (by decide) (.inl rfl) (S := total (· / 4) (fun k => m0 (B + k)) (32 * (i + 1))) v'.x2 (by omega) fun _ _ => ?_
    refine Run.i trivial ?_; run_next
    refine sum_ok .x3 .x1 .ax (by decide) (.inl rfl) (S := total (· / 2 % 2 * 2) (fun k => m0 (B + k)) (32 * (i + 1))) v'.x3 (by omega) fun _ _ => ?_
    refine Run.i (by dsimp only [ok, World.More]; omega) ?_; run_next
    refine sum_ok .x4 .x1 .ax (by decide) (.inl rfl) (S := total (· % 2) (fun k => m0 (B + k)) (32 * (i + 1))) v'.x4 (by omega) fun _ _ => ?_
    refine Run.i (by dsimp only [ok, World.More]; omega) ?_; run_next
    refine sum_ok .x5 .x1 .ax (by decide) (.inl rfl) (S := total (one (· / 4 = 33)) (fun k => m0 (B + k)) (32 * (i + 1))) v'.x5 (by omega) fun _ _ => ?_
    refine Run.i (by dsimp only [ok, World.More]; omega) ?_; run_next
    refine sum_ok (.v 0) .x1 .ax (by decide) (.inl rfl) (S := total (one (136 ≤ ·)) (fun k => m0 (B + k)) (32 * (i + 1))) v'.v0 (by omega) fun _ _ => ?_
    refine Run.i (by dsimp only [ok, World.More]; omega) ?_; run_next
    refine sum_ok (.v 1) .x1 .ax (by decide) (.inl rfl) (S := total entCode (fun k => m0 (B + k)) (32 * (i + 1))) v'.v1 (by omega) fun _ _ => ?_
    refine Run.i (by dsimp only [ok, World.More]; omega) ?_; run_next
    refine Run.i trivial ?_; run_next
    refine .ret ⟨rfl, ?_, ?_, ?_, ?_, ?_, ?_⟩ <;> dsimp only
    · rw [le_off (by omega), le_off (by omega), le_off (by omega), le_off (by omega)]; exact (le_put8 (by omega)).trans (twice _ _)
    · rw [le_off (by omega), le_off (by omega), le_off (by omega)]; exact (le_put8 (by omega)).trans (odds _ _)
    · rw [le_off (by omega), le_off (by omega)]; exact le_put8 (by omega)
    · rw [le_off (by omega)]; exact le_put8 (by omega)
    · exact le_put8 (by omega)
    · change le _ (W.xlo + 40) 1 = _; rw [le_off (by omega), le_off (by omega), le_off (by omega), le_off (by omega), le_off (by omega)]; exact hk

/-! ### The whole functions -/
/-- How amd64 gives its counts. -/
def form : Form := ⟨2, 4, true⟩
theorem Res4.post {f : Nat → Byte} {n : Nat} {t : St} (h : Res4 W f n t) : Post form .tok W f n t := ⟨h.sum, h.lit.trans (twice _ _), h.rep.trans (odds _ _), fun o => h.esc.trans (escBits_ok o), h.ok⟩
theorem Res2.ll {f : Nat → Byte} {n : Nat} {t : St} (h : Res2 id (one (· = 33)) (LLOk f n) W f n t) : Post form .ll W f n t := ⟨h.sum, h.cnt, h.ok⟩
theorem Res2.off {f : Nat → Byte} {n : Nat} {t : St} (h : Res2 (· / 8) (one (· / 8 = 0)) (SymOk f n) W f n t) : Post form .off W f n t := ⟨by
  have := bits_sum f n; have := h.sum; have := h.cnt
  change t.rt + le t.m W.xlo 8 = _; omega, h.ok⟩
theorem run (g : Fn) (E : Env W B (32 * N) (8 * (g.outs form - 1) + 1)) (T : g = .ent → EntTab W m0) (s : St) (hm : s.m = m0) :
    Run (code g) W (Post form g W (fun k => m0 (B + k)) (32 * N)) (code g .entry) s := by
  have a0 := E.a0; have a1 := E.a1; have top := E.top; have pos : 0 < N := by have := E.pos; omega
  cases g
  case tok =>
    refine mono (P := Res4 W (fun k => m0 (B + k)) (32 * N)) (fun _ => Res4.post) ?_
    uc
    iterate 24 xv
    rw [a0, a1]; nw
    refine .jmp (tok_loop E _ 0 _ rfl pos ⟨rfl, by dsimp only; omega, hm⟩ ⟨zeros, const, const, const, const, const, flag_zero ones, tot_zero zeros, tot_zero zeros, tot_zero zeros, tot_zero zeros⟩)
  case ent =>
    uc
    iterate 11 xv
    rw [a0, a1]; nw
    exact .jmp (ent_loop E (T rfl) _ 0 _ rfl pos ⟨rfl, by dsimp only; omega, hm⟩ ⟨zeros, flag_zero ones, tot_zero zeros, tot_zero zeros, tot_zero zeros, tot_zero zeros, tot_zero zeros, tot_zero zeros⟩)
  case ll =>
    refine mono (P := Res2 id (one (· = 33)) (LLOk (fun k => m0 (B + k)) (32 * N)) W (fun k => m0 (B + k)) (32 * N)) (fun _ => Res2.ll) ?_
    uc
    iterate 13 xv
    rw [a0, a1]; nw
    exact .jmp (ll_loop E _ 0 _ rfl pos ⟨rfl, by dsimp only; omega, hm⟩ ⟨zeros, const, const, flag_zero ones, tot_zero zeros, tot_zero zeros⟩)
  case off =>
    refine mono (P := Res2 (· / 8) (one (· / 8 = 0)) (SymOk (fun k => m0 (B + k)) (32 * N)) W (fun k => m0 (B + k)) (32 * N)) (fun _ => Res2.off) ?_
    uc
    iterate 16 xv
    rw [a0, a1]; nw
    exact .jmp (off_loop E _ 0 _ rfl pos ⟨rfl, by dsimp only; omega, hm⟩ ⟨zeros, const, const, const, flag_zero ones, tot_zero zeros, tot_zero zeros⟩)
end Minlz.Simd.Count.AMD64
