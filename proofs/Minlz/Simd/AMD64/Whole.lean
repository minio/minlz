import Minlz.Simd.AMD64.Match
/-! The AVX2 loops of SIMD blocks, whole. -/
namespace Minlz.Simd.AMD64
open Minlz.Asm
set_option maxHeartbeats 1000000
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {N : Nat} {F : Pos} {m0 : Nat → Byte} {Q : St → Prop} {ρ f d e : Bool} {c : Chunk}

/-- From the offset to the next operation. -/
theorem match_ok {k t : Nat} {p : Pos} {m : Nat → Byte} (E : Env W A N F) (H : A.Has m0 c) (T : Tabs W m0) (C : Cur c N F k p) (ht : (c.tok k).toNat = t) (hs : f = false → W.args 8 = W.tlo)
    (hf : c.flat = f) (h32 : f = true → 32 ≤ p.len) (hl : p.last < W64 ∧ 0 < p.last) (ne : e = false → t / 4 ≠ 33)
    (g : ∀ v, Regs W A N (k + 1) (adv c t p) v → Kept W m0 v.m → Opd W c t p m v.m → Run (code ρ f d e) W Q (code ρ f d e (if k + 1 < N then .loop else .done)) v)
    (s : St) (R : Regs W A N k (offd c t p) s) (r12 : s.r12 = t) (r13 : s.r13 = offset c t p) (L : Litd W c p (litLen c t p).1 m s.m) (K : Kept W m0 s.m) (hb : bad W s.m = bad W m) :
    Run (code ρ f d e) W Q (endI f) s := by
  have l4 : (offd c t p).len + (matchLen c t p).1 ≤ F.len := by have := C.le.len; rwa [ht] at this
  refine first32_ok (hasMatch ρ f d e) (hasClamp ρ f d e) E T C ht (by omega) hf h32 hl s R r12 r13 (E.still K) fun u R' h12 _ h14 hP => ?_
  refine after_ok E H C ht hs ⟨back_pos C ht hl _, Nat.min_le_right ..⟩ (fun x y => ?_) ne K
    (fun v R2 M => g v R2 (K.trans M.kept) ((show Matd W (W.lo + p.len + (litLen c t p).1) _ _ s.m v.m by rw [Nat.add_assoc]; exact M).opd rfl rfl rfl L hb)) u R' h12 h14 hP
  have : 32 ≤ p.len + (litLen c t p).1 := Nat.le_trans (h32 x) (Nat.le_add_right ..)
  simp only [back, hf, x, ite_true]; omega

/-- One operation. -/
theorem op_ok {k : Nat} {p : Pos} {s : St} (E : Env W A N F) (H : A.Has m0 c) (T : Tabs W m0) (hs : f = false → W.args 8 = W.tlo) (hf : c.flat = f) (hd : c.delta = d)
    (C : Cur c N F k p) (h32 : f = true → 32 ≤ p.len) (ne : e = false → F.esc = p.esc) (S : At W A N m0 d k p s)
    (g : ∀ v, Regs W A N (k + 1) (adv c (c.tok k).toNat p) v → Kept W m0 v.m → Opd W c (c.tok k).toNat p s.m v.m → Run (code ρ f d e) W Q (code ρ f d e (if k + 1 < N then .loop else .done)) v) :
    Run (code ρ f d e) W Q (code ρ f d e .loop) s := by
  have l5 := C.le.esc; simp only [adv] at l5
  have a1 := litLen_le c (c.tok k).toNat p
  have a2 : (litLen c (c.tok k).toNat p).2 ≤ (matchLen c (c.tok k).toNat p).2 := length_le ..
  have n1 : e = false → llc c (c.tok k).toNat p ≠ 33 := fun x y => by
    have := ne x
    rw [litLen_eq, length, y] at a2; simp only [Nat.lt_irrefl, ite_false] at a2; omega
  have n2 : e = false → (c.tok k).toNat / 4 ≠ 33 := fun x y => by
    have := ne x
    rw [matchLen, length, y] at l5; simp only [Nat.lt_irrefl, ite_false] at l5; omega
  have go' : ∀ u : St, Regs W A N k (offd c (c.tok k).toNat p) u → u.r12 = (c.tok k).toNat → u.r13 = offset c (c.tok k).toNat p → Litd W c p (litLen c (c.tok k).toNat p).1 s.m u.m →
      Kept W m0 u.m → bad W u.m = bad W s.m → Run (code ρ f d e) W Q (endI f) u := fun u R r12 r13 L K b => match_ok E H T C rfl hs hf h32 S.last n2 g u R r12 r13 L K b
  have l3 := C.le.lit; have l4 := C.le.len; simp only [adv] at l3 l4
  rw [loop_eq]
  refine x0_ok E H T C.lt (by omega) (by omega) rfl S.R (E.still S.K) S.last S.zero hf hd h32 (fun x y => by subst x; subst y; exact hasDelta ρ e) fun u R r12 em hx => ?_
  exact lit_ok E H T C rfl r12 R hx (em ▸ S.K) n1 (em ▸ go')

/-- `n + 1` operations, from `k` on. -/
theorem loop_ok (E : Env W A N F) (H : A.Has m0 c) (T : Tabs W m0) (hs : f = false → W.args 8 = W.tlo) (hf : c.flat = f) (hd : c.delta = d)
    (n : Nat) : ∀ (k : Nat) (p : Pos) (s : St), k + (n + 1) = N → Goods c k (n + 1) p → F = go c k (n + 1) p → (f = true → 32 ≤ p.len) → (e = false → F.esc = p.esc) →
    At W A N m0 d k p s →
    (∀ v, Regs W A N N F v → Kept W m0 v.m → F.last < W64 → Opds W c k (n + 1) p s.m v.m → Run (code ρ f d e) W Q (code ρ f d e .done) v) →
    Run (code ρ f d e) W Q (code ρ f d e .loop) s := by
  induction n with
  | zero =>
    intro k p s hk hg hF h32 ne S g
    have g0 := hg 0 (by omega)
    have C : Cur c N F k p := ⟨by omega, g0.1, hF ▸ go_le c (k + 1) 0 _, g0.2⟩
    refine op_ok E H T hs hf hd C h32 ne S fun v R K o => ?_
    rw [ite_eq_right (by omega)]
    exact g v (by rw [show N = k + 1 by omega, hF]; rw [show N = k + 1 by omega] at R; exact R) K (hF ▸ (offset_lt C S.last).1) (.cons o .nil)
  | succ n ih =>
    intro k p s hk hg hF h32 ne S g
    have g0 := hg 0 (by omega)
    have C : Cur c N F k p := ⟨by omega, g0.1, hF ▸ go_le c (k + 1) (n + 1) _, g0.2⟩
    refine op_ok E H T hs hf hd C h32 ne S fun v R K o => ?_
    rw [ite_eq_left (by omega)]
    have l := adv_le c (c.tok k).toNat p
    have lp : 0 < (adv c (c.tok k).toNat p).len := len_pos g0.1 g0.2
    refine ih (k + 1) _ v (by omega) hg.tail hF (fun x => Nat.le_trans (h32 x) l.len) (fun x => ?_) ⟨R, K, offset_lt C S.last, fun _ z => by omega⟩ fun u R' K' q o' => g u R' K' q (.cons o o')
    have := C.le.esc; have := l.esc; have := ne x; omega

/-- Where Go's record of the chunk is, for a loop that takes one: its first number is where the tokens begin, `B` before those that the loop is to run. -/
structure Rec (W : World) (A : Adrs) (m0 : Nat → Byte) (C B : Nat) : Prop where
  arg : W.args 6 = C
  rd : W.More C 8
  dst : W.hi ≤ C ∨ C + 8 ≤ W.lo
  st : W.thi ≤ C ∨ C + 8 ≤ W.tlo
  top : C + 8 < 281474976710656
  tok : le m0 C 8 + B = A.tok
/-- What holds at the end. A loop that takes a record returns the number of the operation that it stops at. -/
def Post (ρ : Bool) (W : World) (c : Chunk) (N : Nat) (p : Pos) (m0 : Nat → Byte) (B : Nat) (t : St) : Prop := Final W c N p m0 t.m ∧ (ρ = true → t.rt = B + N)

/-- The end: `st` and the literals are arguments, in two places. -/
theorem done_ok {C B : Nat} {p : Pos} (hst : W.thi = W.tlo + 32) (ap : W.hi ≤ W.tlo ∨ W.thi ≤ W.lo) (top : W.hi < 281474976710656 ∧ W.thi < 281474976710656)
    (room : W.lo + (go c 0 N p).len ≤ W.hi) (bl : A.lit + (go c 0 N p).lit < W64) (bt : A.tok + N < W64) (a8 : W.args (if f && !ρ then 9 else 8) = W.tlo) (a1 : W.args (if ρ then 3 else 1) = A.lit)
    (rec : ρ = true → Rec W A m0 C B) (s : St) (R : Regs W A N N (go c 0 N p) s) (K : Kept W m0 s.m)
    (hl : (go c 0 N p).last < W64) (o : Opds W c 0 N p m0 s.m) : Run (code ρ f d e) W (Post ρ W c N p m0 B) (code ρ f d e .done) s := by
  obtain ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩ := R
  have fin := fun m => o.fin (m := m) hst ap room ⟨by omega, by omega⟩ K hl
  generalize hF : go c 0 N p = F at *
  rw [show code ρ f d e .done = code ρ f false false .done by cases ρ <;> cases f <;> cases d <;> cases e <;> rfl]
  cases ρ with
  | false =>
    cases f <;>
    each_goal
      simp only [Bool.false_eq_true, Bool.not_false, Bool.and_true, Bool.and_false, ite_false, ite_true] at a8 a1
      uc
      iterate 2 x1
      rw [a8]
      iterate 2 x1
      rw [a1]
      xs
      refine .ret ⟨fin _ ?_, fun h => by cases h⟩
      dsimp only
      rw [r10, show s.cx - A.lit = F.lit by omega, r9]
  | true =>
    obtain ⟨c1, c2, c3, c4, c5, c6⟩ := rec rfl
    simp only [Bool.not_true, Bool.and_false, Bool.false_eq_true, ite_false, ite_true] at a8 a1
    rw [show code true f false false .done = code true false false false .done by cases f <;> rfl]
    uc
    iterate 2 x1
    rw [a8]
    iterate 2 x1
    rw [a1]
    iterate 4 x1
    rw [c1]
    refine Run.i ?_ ?_
    · run_ok; nw; exact .inl (.inr (.inr c2))
    run_next
    have ld : ∀ v w x : Nat, le (put (put (put s.m W.tlo 8 (byteOf v)) (W.tlo + 8) 8 (byteOf w)) (W.tlo + 16) 8 (byteOf x)) C 8 = le m0 C 8 := fun v w x => le_congr fun j hj => by
      simp only [put]; rw [ite_eq_right (by omega), ite_eq_right (by omega), ite_eq_right (by omega)]; exact K _ (by omega) (by omega)
    nw
    rw [ld]
    x1
    refine .ret ⟨fin _ ?_, fun _ => by dsimp only; omega⟩
    dsimp only
    rw [r10, show s.cx - A.lit = F.lit by omega, r9]

/-- What comes before the first operation, with all registers set. -/
def startI : L := [.i (.cmp .q .dx (.r .r8)), .jcc .ae .done, .jmp .loop]
theorem begin_ok {C B : Nat} {p : Pos} (E : Env W A N (go c 0 N p)) (H : A.Has m0 c) (T : Tabs W m0) (hs : f = false → W.args 8 = W.tlo) (a8 : W.args (if f && !ρ then 9 else 8) = W.tlo)
    (a1 : W.args (if ρ then 3 else 1) = A.lit) (rec : ρ = true → Rec W A m0 C B) (S : Sound c N p (m0 W.lo)) (hf : c.flat = f) (hd : c.delta = d) (ne : e = false → (go c 0 N p).esc = p.esc)
    (u : St) (R : Regs W A N 0 p u) (em : u.m = m0) : Run (code ρ f d e) W (Post ρ W c N p m0 B) startI u := by
  have top := E.top; have room := E.room; have hst := E.st; have ap := E.apart
  have bl := E.bnd (E.lit (A.lit + (go c 0 N p).lit) 64 (by omega) (by omega)) (by decide)
  have bt := E.bnd (E.tok (A.tok + N) 8 (by omega) (by omega)) (by decide)
  have ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩ := R
  unfold startI
  x1; xj h
  · have : N = 0 := by omega
    subst this
    exact done_ok hst ap top (by omega) (by omega) (by omega) a8 a1 rec _ ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩ (em ▸ fun _ _ _ => rfl) S.last.1 (em ▸ .nil)
  · obtain ⟨n, rfl⟩ : ∃ n, N = n + 1 := ⟨N - 1, by omega⟩
    refine .jmp (loop_ok E H T hs hf hd n 0 p _ (by omega) S.goods rfl (fun x => S.flat (hf.trans x)) ne
      ⟨⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩, em ▸ fun _ _ _ => rfl, S.last, fun x z => (congrFun em _).trans (S.zero (hd.trans x) z)⟩ fun v R' K q o => ?_)
    exact done_ok hst ap top (by omega) (by omega) (by omega) a8 a1 rec v R' K q (em ▸ o)

/-- Before the first operation. -/
def headI (f : Bool) : L := [.i (.arg .ax (.p 0)), .i (.arg .cx (.p 1)), .i (.arg .dx (.p 2)), .i (.arg .bx (.p 3)), .i (.arg .si (.p 4)), .i (.arg .di (.p 5)), .i (.arg .r8 (.p 7)),
  .i (.add .q .r8 .r8 (.r .dx)), .i (.arg .r9 (.p (if f then 9 else 8))), .i (.ld 8 .r10 ⟨.r9, none, 0, 0, .x1⟩), .i (.addm .cx ⟨.r9, none, 8, 0, .x1⟩), .i (.ld 8 .r9 ⟨.r9, none, 16, 0, .x1⟩),
  if f then .i (.arg .r11 (.p 8)) else .i (.zero .q .r11)]
theorem entry_eq (f d e) : code false f d e .entry = headI f ++ startI := by cases f <;> cases d <;> cases e <;> rfl

/-- **The loops do the operations.** -/
theorem run {bit : Nat} {p : Pos} (E : Env W A N (go c 0 N p)) (H : A.Has m0 c) (T : Tabs W m0) (G : Args W A N f bit) (S : Sound c N p (m0 W.lo)) (hf : c.flat = f) (hd : c.delta = d)
    (p0 : p.ll = 0 ∧ p.sym = 0 ∧ p.esc = 0) (hb : p.bit = bit) (b0 : f = false → bit = 0)
    (ne : e = false → (go c 0 N p).esc = 0) (st : le m0 W.tlo 8 = p.len ∧ le m0 (W.tlo + 8) 8 = p.lit ∧ le m0 (W.tlo + 16) 8 = p.last)
    (hk : ∀ g a b, W.keep g a b) (s : St) (hm : s.m = m0) (hrt : s.rt = A.esc) : Run (code false f d e) W (fun t => Final W c N p m0 t.m) (code false f d e .entry) s := by
  have l := go_le c 0 N p
  obtain ⟨p1, p2, p3⟩ := p0; obtain ⟨st1, st2, st3⟩ := st
  have top := E.top; have room := E.room; have hst := E.st
  have bl := E.bnd (E.lit (A.lit + (go c 0 N p).lit) 64 (by omega) (by omega)) (by decide)
  have bt := E.bnd (E.tok (A.tok + N) 8 (by omega) (by omega)) (by decide)
  have l1 := l.lit
  have fin := fun u R em => (begin_ok (ρ := false) (C := 0) (B := 0) E H T (fun x => by have := G.st; rwa [x] at this) (by have := G.st; simpa using this) G.lit (fun h => by cases h) S hf hd (fun x => (ne x).trans p3.symm) u R em).mono fun _ h => h.1
  obtain ⟨g0, g1, g2, g3, g4, g5, g7, g8, g9⟩ := G
  rw [entry_eq]
  cases f with
  | false =>
    have b0 := b0 rfl
    simp only [Bool.false_eq_true, ite_false] at g8
    simp only [headI, Bool.false_eq_true, ite_false, List.cons_append, List.nil_append]
    iterate 7 x1
    rw [g0, g1, g2, g3, g4, g5, g7]
    iterate 2 x1
    rw [g8]
    x1; rw [hm, st1]
    x1; rw [st2]
    x1; rw [st3]
    x1
    refine fin _ ⟨rfl, ?_, ?_, ?_, ?_, rfl, ?_, rfl, rfl, ?_, ?_, hk _ _ _⟩ rfl <;> dsimp only <;> omega
  | true =>
    have g9 := g9 rfl
    simp only [ite_true] at g8
    simp only [headI, ite_true, List.cons_append, List.nil_append]
    iterate 7 x1
    rw [g0, g1, g2, g3, g4, g5, g7]
    iterate 2 x1
    rw [g8]
    x1; rw [hm, st1]
    x1; rw [st2]
    x1; rw [st3]
    x1; rw [g9]
    refine fin _ ⟨rfl, ?_, ?_, ?_, ?_, rfl, ?_, rfl, rfl, ?_, ?_, hk _ _ _⟩ rfl <;> dsimp only <;> omega
end Minlz.Simd.AMD64
