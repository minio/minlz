import Minlz.Simd.AMD64.Match
/-! The AVX2 loops of SIMD blocks, whole. -/
namespace Minlz.Simd.AMD64
open Minlz.Asm
set_option maxHeartbeats 1000000
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {N : Nat} {F : Pos} {m0 : Nat → Byte} {Q : St → Prop} {f d e : Bool} {c : Chunk}

/-- From the offset to the next operation. -/
theorem match_ok {k t bit : Nat} {p : Pos} {m : Nat → Byte} (E : Env W A N F) (H : A.Has m0 c) (T : Tabs W m0) (C : Cur c N F k p) (ht : (c.tok k).toNat = t) (G : Args W A N f bit)
    (hf : c.flat = f) (h32 : f = true → 32 ≤ p.len) (hl : p.last < W64 ∧ 0 < p.last) (ne : e = false → t / 4 ≠ 33)
    (g : ∀ v, Regs W A N (k + 1) (adv c t p) v → Kept W m0 v.m → Opd W c t p m v.m → Run (code f d e) W Q (code f d e (if k + 1 < N then .loop else .done)) v)
    (s : St) (R : Regs W A N k (offd c t p) s) (r12 : s.r12 = t) (r13 : s.r13 = offset c t p) (L : Litd W c p (litLen c t p).1 m s.m) (K : Kept W m0 s.m) (hb : bad W s.m = bad W m) :
    Run (code f d e) W Q (endI f) s := by
  have t135 := C.good.tok; rw [ht] at t135
  have l4 : (offd c t p).len + (matchLen c t p).1 ≤ F.len := by have := C.le.len; rwa [ht] at this
  have hr := back_pos C ht hl (matchLen c t p).1
  have hr' : back c (offset c t p) (matchLen c t p).1 (offd c t p).len ≤ (offd c t p).len := Nat.min_le_right ..
  have top := E.top; have room := E.room
  have olt := offset_lt C hl; rw [ht] at olt
  have h32' : f = true → 32 ≤ (offd c t p).len := fun x => Nat.le_trans (h32 x) (Nat.le_add_right ..)
  have ml : (t / 4 < 33 ∧ (matchLen c t p).1 = t / 4) ∨ (t / 4 = 33 ∧ 33 ≤ (matchLen c t p).1) := by
    rw [matchLen, length]; split <;> dsimp only <;> omega
  -- With the match in memory.
  have fin : ∀ u : St, Regs W A N k (offd c t p) u → u.r12 = t / 4 → u.r14 = (offd c t p).len - back c (offset c t p) (matchLen c t p).1 (offd c t p).len →
      Ag s.m u.m (spec s.m (W.lo + (offd c t p).len) (back c (offset c t p) (matchLen c t p).1 (offd c t p).len)) (W.lo + (offd c t p).len) W.hi (W.lo + (offd c t p).len + min (t / 4) 32) →
      Run (code f d e) W Q (afterI e) u := by
    intro u R' h12 h14 hP
    refine after_ok E H C ht G ⟨hr, hr'⟩ (fun x y => ?_) ne K (fun v R2 M => g v R2 (K.trans M.kept) ((show Matd W (W.lo + p.len + (litLen c t p).1) _ _ s.m v.m by rw [Nat.add_assoc]; exact M).opd rfl rfl rfl L hb)) u R' h12 h14 hP
    have : 32 ≤ p.len + (litLen c t p).1 := h32' x
    simp only [back, hf, x, ite_true]; omega
  generalize hrr : back c (offset c t p) (matchLen c t p).1 (offd c t p).len = r at *
  have go32 : ∀ j, j < min (t / 4) 32 → min (t / 4) 32 ≤ r → s.m (W.lo + ((offd c t p).len - r) + j) = spec s.m (W.lo + (offd c t p).len) r (W.lo + (offd c t p).len + j) := by
    intro j h1 h2
    rw [spec_mod hr (by omega), Nat.mod_eq_of_lt (by omega)]; congr 1; omega
  have start : Ag s.m s.m (spec s.m (W.lo + (offd c t p).len) r) (W.lo + (offd c t p).len) W.hi (W.lo + (offd c t p).len) := .start
  have ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt⟩ := R
  have hoff : s.r13 < W64 := r13 ▸ olt.1
  have e10 : s.r10 = (offd c t p).len := r10
  cases f with
  | true =>
    have h32 := h32' rfl
    have hr2 : min (max s.r13 (min (matchLen c t p).1 32)) s.r10 = r := by rw [r13, e10, ← hrr]; simp only [back, hf, ite_true]
    have cl : ∀ u : St, Regs W A N k (offd c t p) u → u.r12 = t / 4 → u.r13 = r → u.m = s.m → Run (code true d e) W Q (code true d e .clamped) u := by
      intro u R' h12 h13 em
      have ⟨ax', cx', dx', bx', si', di', r8', r9', r10', r11', rt'⟩ := R'
      have e10' : u.r10 = (offd c t p).len := r10'
      rw [show code true d e .clamped = [.i (.mov .q .r14 (.r .r10)), .i (.subs .r14 .r14 (.r .r13)), .i (.ldy .x0 ⟨.ax, some .r14, 0, 0, .x1⟩),
        .i (.sty ⟨.ax, some .r10, 0, 0, .x1⟩ .x0)] ++ afterI e by cases d <;> cases e <;> rfl]
      simp only [List.cons_append, List.nil_append]
      rw [← em] at start fin go32
      iterate 4 x1
      refine fin _ ⟨ax', cx', dx', bx', si', di', r8', r9', r10', r11', rt'⟩ h12 (by dsimp only; rw [e10', h13]) ?_
      dsimp only
      refine start.stgq (min (t / 4) 32) (by rw [ax', e10']) (by omega) (by omega) (by omega) (by omega) (fun j hj => ?_)
      rw [ax', e10', h13]; exact go32 j hj (by omega)
    have rs : ∀ u : St, Regs W A N k (offd c t p) u → u.r12 = t / 4 → u.r13 = max s.r13 (min (matchLen c t p).1 32) → u.m = s.m → Run (code true d e) W Q (code true d e .raised) u := by
      intro u R' h12 h13 em
      have ⟨ax', cx', dx', bx', si', di', r8', r9', r10', r11', rt'⟩ := R'
      have e10' : u.r10 = (offd c t p).len := r10'
      rw [show code true d e .raised = code true false false .raised by cases d <;> cases e <;> rfl]
      uc; x1; xj h
      · rw [show code true d e .clamp = code true false false .clamp by cases d <;> cases e <;> rfl]
        uc; xs; exact .jmp (cl _ ⟨ax', cx', dx', bx', si', di', r8', r9', r10', r11', rt'⟩ h12 (by dsimp only; omega) em)
      · exact .jmp (cl _ ⟨ax', cx', dx', bx', si', di', r8', r9', r10', r11', rt'⟩ h12 (by dsimp only; omega) em)
    unfold endI; simp only [ite_true]
    xs; xj h
    · rw [show code true d e .raise = code true false false .raise by cases d <;> cases e <;> rfl]
      uc; x1; xj h1
      · rw [show code true d e .raiseml = code true false false .raiseml by cases d <;> cases e <;> rfl]
        uc; xs; exact .jmp (rs _ ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt⟩ (by dsimp only; omega) (by dsimp only; omega) rfl)
      · x1; xj h2
        · exact rs _ ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt⟩ (by dsimp only; omega) (by dsimp only; omega) rfl
        · xs; exact .jmp (rs _ ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt⟩ (by dsimp only; omega) (by dsimp only; omega) rfl)
    · exact .jmp (rs _ ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt⟩ (by dsimp only; omega) (by dsimp only; omega) rfl)
  | false =>
    have hr2 : min s.r13 s.r10 = r := by rw [r13, e10, ← hrr]; simp only [back, hf]; rfl
    have cl : ∀ u : St, Regs W A N k (offd c t p) u → u.r12 = t → u.r13 = r → u.m = s.m → Run (code false d e) W Q (code false d e .clamped) u := by
      intro u R' h12 h13 em
      have ⟨ax', cx', dx', bx', si', di', r8', r9', r10', r11', rt'⟩ := R'
      have e10' : u.r10 = (offd c t p).len := r10'
      rw [show code false d e .clamped = code false false false .clamped by cases d <;> cases e <;> rfl]
      rw [← em] at start fin go32 K
      have ce : code false d e .check = afterI e := by cases d <;> cases e <;> rfl
      uc; iterate 4 x1
      xj h
      · rw [show code false d e .pattern = code false false false .pattern by cases d <;> cases e <;> rfl]
        have gp := T.pat r (by omega)
        have bp := E.bnd gp (by decide)
        uc; iterate 4 x1
        xr (by rw [h13, show W.glob 1 + r * 32 = W.glob 1 + 32 * r by omega]; exact gp)
        iterate 3 x1
        refine .jmp ?_
        rw [ce]
        refine fin _ ⟨ax', cx', dx', bx', si', di', r8', r9', r10', r11', rt'⟩ (by dsimp only; omega) (by dsimp only; rw [e10', h13]) ?_
        dsimp only
        refine start.stgq (min (t / 4) 32) (by rw [ax', e10']) (by omega) (by omega) (by omega) (by omega) (fun j hj' => ?_)
        have hj : j < 32 := by omega
        have et : u.m (W.glob 1 + u.r13 * 32 + j) = m0 (W.glob 1 + 32 * r + j) := by
          rw [h13, show W.glob 1 + r * 32 = W.glob 1 + 32 * r by omega]; exact E.byte K gp hj
        rw [ax', e10', spec_mod hr (by omega)]
        simp only [et]
        rw [show W.lo + ((offd c t p).len - u.r13) = W.lo + (offd c t p).len - r by omega]
        have := pat_val (m := u.m) (S := W.lo + (offd c t p).len - r) (T := fun j => m0 (W.glob 1 + 32 * r + j)) (T.patv r j (by omega) hj)
        rw [this, ix, ite_eq_right (by omega)]
      · iterate 2 x1
        refine .jmp ?_
        rw [ce]
        refine fin _ ⟨ax', cx', dx', bx', si', di', r8', r9', r10', r11', rt'⟩ (by dsimp only; omega) (by dsimp only; rw [e10', h13]) ?_
        dsimp only
        refine start.stgq (min (t / 4) 32) (by rw [ax', e10']) (by omega) (by omega) (by omega) (by omega) (fun j hj => ?_)
        rw [ax', e10', h13]; exact go32 j hj (by omega)
    unfold endI; simp only [Bool.false_eq_true, ite_false]
    x1; xj h
    · rw [show code false d e .clamp = code false false false .clamp by cases d <;> cases e <;> rfl]
      uc; xs; exact .jmp (cl _ ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt⟩ r12 (by dsimp only; omega) rfl)
    · exact .jmp (cl _ ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt⟩ r12 (by dsimp only; omega) rfl)

/-- One operation. -/
theorem op_ok {k bit : Nat} {p : Pos} {s : St} (E : Env W A N F) (H : A.Has m0 c) (T : Tabs W m0) (G : Args W A N f bit) (hf : c.flat = f) (hd : c.delta = d)
    (C : Cur c N F k p) (h32 : f = true → 32 ≤ p.len) (ne : e = false → F.esc = p.esc) (S : At W A N m0 d k p s)
    (g : ∀ v, Regs W A N (k + 1) (adv c (c.tok k).toNat p) v → Kept W m0 v.m → Opd W c (c.tok k).toNat p s.m v.m → Run (code f d e) W Q (code f d e (if k + 1 < N then .loop else .done)) v) :
    Run (code f d e) W Q (code f d e .loop) s := by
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
      Kept W m0 u.m → bad W u.m = bad W s.m → Run (code f d e) W Q (endI f) u := fun u R r12 r13 L K b => match_ok E H T C rfl G hf h32 S.last n2 g u R r12 r13 L K b
  cases d with
  | false => exact start_plain E H T C rfl S hd n1 go'
  | true =>
    cases f with
    | false => exact start_delta E H T C rfl S hd hf n1 go'
    | true => exact start_flat E H T C rfl S hd hf (h32 rfl) n1 go'

/-- `n + 1` operations, from `k` on. -/
theorem loop_ok {bit : Nat} (E : Env W A N F) (H : A.Has m0 c) (T : Tabs W m0) (G : Args W A N f bit) (hf : c.flat = f) (hd : c.delta = d)
    (n : Nat) : ∀ (k : Nat) (p : Pos) (s : St), k + (n + 1) = N → Goods c k (n + 1) p → F = go c k (n + 1) p → (f = true → 32 ≤ p.len) → (e = false → F.esc = p.esc) →
    At W A N m0 d k p s →
    (∀ v, Regs W A N N F v → Kept W m0 v.m → F.last < W64 → Opds W c k (n + 1) p s.m v.m → Run (code f d e) W Q (code f d e .done) v) →
    Run (code f d e) W Q (code f d e .loop) s := by
  induction n with
  | zero =>
    intro k p s hk hg hF h32 ne S g
    have g0 := hg 0 (by omega)
    have C : Cur c N F k p := ⟨by omega, g0.1, hF ▸ go_le c (k + 1) 0 _, g0.2⟩
    refine op_ok E H T G hf hd C h32 ne S fun v R K o => ?_
    rw [ite_eq_right (by omega)]
    exact g v (by rw [show N = k + 1 by omega, hF]; rw [show N = k + 1 by omega] at R; exact R) K (hF ▸ (offset_lt C S.last).1) (.cons o .nil)
  | succ n ih =>
    intro k p s hk hg hF h32 ne S g
    have g0 := hg 0 (by omega)
    have C : Cur c N F k p := ⟨by omega, g0.1, hF ▸ go_le c (k + 1) (n + 1) _, g0.2⟩
    refine op_ok E H T G hf hd C h32 ne S fun v R K o => ?_
    rw [ite_eq_left (by omega)]
    have l := adv_le c (c.tok k).toNat p
    have lp : 0 < (adv c (c.tok k).toNat p).len := len_pos g0.1 g0.2
    refine ih (k + 1) _ v (by omega) hg.tail hF (fun x => Nat.le_trans (h32 x) l.len) (fun x => ?_) ⟨R, K, offset_lt C S.last, fun _ z => by omega⟩ fun u R' K' q o' => g u R' K' q (.cons o o')
    have := C.le.esc; have := l.esc; have := ne x; omega

theorem done_ok {bit : Nat} {p : Pos} (E : Env W A N (go c 0 N p)) (G : Args W A N f bit) (s : St) (R : Regs W A N N (go c 0 N p) s) (K : Kept W m0 s.m)
    (hl : (go c 0 N p).last < W64) (o : Opds W c 0 N p m0 s.m) : Run (code f d e) W (fun t => Final W c N p m0 t.m) (code f d e .done) s := by
  obtain ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt⟩ := R
  have top := E.top; have room := E.room; have st := E.st; have ap := E.apart
  have bl := E.bnd (E.lit (A.lit + (go c 0 N p).lit) 64 (by omega) (by omega)) (by decide)
  have a8 := G.st; have a1 := G.lit
  generalize hF : go c 0 N p = F at *
  have fin := fun m => o.fin (m := m) st ap (by rw [hF]; omega) (by rw [hF]; omega) K (by rw [hF]; exact hl)
  rw [hF] at fin
  rw [show code f d e .done = code f false false .done by cases f <;> cases d <;> cases e <;> rfl]
  cases f <;>
  · simp only [Bool.false_eq_true, ite_false, ite_true] at a8
    uc
    iterate 2 x1
    rw [a8]
    iterate 2 x1
    rw [a1]
    xs
    refine .ret (fin _ ?_)
    dsimp only
    rw [r10, show s.cx - A.lit = F.lit by omega, r9]

/-- **The loops do the operations.** -/
theorem run {bit : Nat} {p : Pos} (E : Env W A N (go c 0 N p)) (H : A.Has m0 c) (T : Tabs W m0) (G : Args W A N f bit) (S : Sound c N p (m0 W.lo)) (hf : c.flat = f) (hd : c.delta = d)
    (p0 : p.ll = 0 ∧ p.sym = 0 ∧ p.esc = 0) (hb : p.bit = bit) (b0 : f = false → bit = 0)
    (ne : e = false → (go c 0 N p).esc = 0) (st : le m0 W.tlo 8 = p.len ∧ le m0 (W.tlo + 8) 8 = p.lit ∧ le m0 (W.tlo + 16) 8 = p.last)
    (s : St) (hm : s.m = m0) (hrt : s.rt = A.esc) : Run (code f d e) W (fun t => Final W c N p m0 t.m) (code f d e .entry) s := by
  have l := go_le c 0 N p
  obtain ⟨p1, p2, p3⟩ := p0; obtain ⟨st1, st2, st3⟩ := st
  have top := E.top; have room := E.room; have hst := E.st; have ap := E.apart
  have bl := E.bnd (E.lit (A.lit + (go c 0 N p).lit) 64 (by omega) (by omega)) (by decide)
  have bt := E.bnd (E.tok (A.tok + N) 8 (by omega) (by omega)) (by decide)
  have l1 := l.lit
  have fin : ∀ u : St, Regs W A N 0 p u → u.m = m0 → (0 < N → Run (code f d e) W (fun t => Final W c N p m0 t.m) (code f d e .loop) u) ∧
      (N = 0 → Run (code f d e) W (fun t => Final W c N p m0 t.m) (code f d e .done) u) := by
    intro u R em
    refine ⟨fun h => ?_, fun h => ?_⟩
    · obtain ⟨n, rfl⟩ : ∃ n, N = n + 1 := ⟨N - 1, by omega⟩
      refine loop_ok E H T G hf hd n 0 p u (by omega) S.goods rfl (fun x => S.flat (hf.trans x)) (fun x => (ne x).trans p3.symm)
        ⟨R, em ▸ fun _ _ _ => rfl, S.last, fun x z => em ▸ S.zero (hd.trans x) z⟩ fun v R' K q o => done_ok E G v R' K q (em ▸ o)
    · subst h
      exact done_ok E G u R (em ▸ fun _ _ _ => rfl) S.last.1 (em ▸ .nil)
  have finD := fun u R e z => (fin u R e).2 z
  have finL := fun u R e z => (fin u R e).1 z
  clear fin
  obtain ⟨g0, g1, g2, g3, g4, g5, g7, g8, g9⟩ := G
  rw [show code f d e .entry = code f false false .entry by cases f <;> cases d <;> cases e <;> rfl]
  cases f with
  | false =>
    have b0 := b0 rfl
    simp only [Bool.false_eq_true, ite_false] at g8
    uc
    iterate 7 x1
    rw [g0, g1, g2, g3, g4, g5, g7]
    iterate 2 x1
    rw [g8]
    x1; rw [hm, st1]
    x1; rw [st2]
    x1; rw [st3]
    xs; xj h
    · refine finD _ ⟨rfl, ?_, ?_, ?_, ?_, rfl, ?_, rfl, rfl, ?_, ?_⟩ rfl (by omega) <;> dsimp only <;> omega
    · refine .jmp (finL _ ⟨rfl, ?_, ?_, ?_, ?_, rfl, ?_, rfl, rfl, ?_, ?_⟩ rfl (by omega)) <;> dsimp only <;> omega
  | true =>
    have g9 := g9 rfl
    simp only [ite_true] at g8
    uc
    iterate 7 x1
    rw [g0, g1, g2, g3, g4, g5, g7]
    iterate 2 x1
    rw [g8]
    x1; rw [hm, st1]
    x1; rw [st2]
    x1; rw [st3]
    x1; rw [g9]
    xs; xj h
    · refine finD _ ⟨rfl, ?_, ?_, ?_, ?_, rfl, ?_, rfl, rfl, ?_, ?_⟩ rfl (by omega) <;> dsimp only <;> omega
    · refine .jmp (finL _ ⟨rfl, ?_, ?_, ?_, ?_, rfl, ?_, rfl, rfl, ?_, ?_⟩ rfl (by omega)) <;> dsimp only <;> omega
end Minlz.Simd.AMD64
