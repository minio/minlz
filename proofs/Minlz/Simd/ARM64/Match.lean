import Minlz.Simd.ARM64.Lits
/-! The NEON loops of SIMD blocks: the match of an operation. -/
namespace Minlz.Simd.ARM64
open Minlz.Asm
set_option maxHeartbeats 1000000
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {N : Nat} {F : Pos} {m0 : Nat → Byte} {Q : St → Prop} {ρ f d : Bool} {c : Chunk} {o : O} {b : St} {κ : Lab → L}

/-- After a match of `n` bytes, `q` of them written. `mb` is the memory from before, but for the word that says that a match is refused. -/
structure Mid (W : World) (A : Adrs) (b : St) (p : Pos) (r n q : Nat) (h : Prop) (mb : Nat → Byte) (s : St) : Prop where
  R : Regs W A b p s
  r13 : s.r13 / 2 ^ 2 = n
  P : Agb h mb s.m (spec mb (W.lo + p.len) r) (W.lo + p.len) W.hi (W.lo + p.len + q)

set_option hygiene false in
/-- After a store of 32 bytes that were loaded `r` back. -/
macro "cut32" : tactic => `(tactic|
  (refine Run.cutb (Agb.st hP ?_ ?_ ?_ ?_) ?_
   · omega
   · omega
   · omega
   · intro b hP j hj; try dsimp only
     rw [ld2_eq]
     have hk : Mul r r := .one
     have hr0 : 0 < r := by omega
     back hk
   intro m1 hP; try dsimp only))
/-- Two such loads and their stores. -/
macro "copy64" : tactic => `(tactic|
  (iterate 2
    x1
    x1
    cut32))

theorem longloop_ok {r n : Nat} {p : Pos} {mb : Nat → Byte} (E : Env W A N F) (h2 : p.len + n ≤ F.len) (hr : 0 < r ∧ r ≤ p.len)
    (g : ∀ u, Mid W A b p r n n (32 ≤ r) mb u → Run (code ρ f d) W Q (code ρ f d (.next o)) u) :
    ∀ (x q : Nat) (s : St), s.t1 = x → 0 < x → Mid W A b p r n q (32 ≤ r) mb s → 32 ≤ q → q + x = n → s.r15 = W.lo + p.len + q - r → s.t2 = W.lo + p.len + q →
      Run (code ρ f d) W Q (code ρ f d (.longloop o)) s := by
  intro x
  induction x using Nat.strongRecOn with
  | _ x ih =>
  intro q s h13 h0 L h32 hx h14 h15
  obtain ⟨⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩, r13, hP⟩ := L
  have top := E.top; have room := E.room
  uc
  copy64
  xs; xj h
  · refine ih (x - 64) (by omega) (q + 64) _ ?_ (by omega) ⟨⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩, r13, hP.to (by omega)⟩ (by omega) (by omega) ?_ ?_ <;>
      dsimp only <;> omega
  · refine .jmp ?_
    exact g _ ⟨⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩, r13, hP.to (by omega)⟩

/-- Where the rest of a long match begins. -/
def longl (f : Bool) (o : O) : Lab := if f then .long o else .longok o
theorem longok_ok {r : Nat} {p : Pos} {mb : Nat → Byte} (E : Env W A N F) (H : A.Has m0 c) (h2 : p.len + (33 + (c.esc p.esc).toNat) ≤ F.len) (h3 : p.esc < F.esc)
    (k1 : Kept W m0 mb) (hr : 0 < r ∧ r ≤ p.len)
    (g : ∀ u, Mid W A b { p with esc := p.esc + 1 } r (33 + (c.esc p.esc).toNat) (33 + (c.esc p.esc).toNat) (32 ≤ r) mb u → Run (code ρ f d) W Q (code ρ f d (.next o)) u)
    (s : St) (R : Regs W A b p s) (h15 : s.r15 = W.lo + p.len - r)
    (hP : Agb (32 ≤ r) mb s.m (spec mb (W.lo + p.len) r) (W.lo + p.len) W.hi (W.lo + p.len + 32)) : Run (code ρ f d) W Q (code ρ f d (longl f o)) s := by
  obtain ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ := R
  have top := E.top; have room := E.room
  have ge := E.esc (A.esc + p.esc) 1 (by omega) (by omega)
  have be := E.bnd ge (by decide)
  have b1 := (c.esc p.esc).isLt
  rw [show code ρ f d (longl f o) = code ρ false false (.longok o) by cases f <;> cases d <;> rfl]
  uc
  xr (by rw [di]; exact ge)
  rw [show le s.m s.di 1 = (c.esc p.esc).toNat by rw [di, E.le (k1.trans (hP.1.kept (by omega) (Nat.le_refl _))) ge, le_one, H.esc]]
  generalize (c.esc p.esc).toNat = b at *
  iterate 2 x1
  copy64
  xs; xj h
  · exact g _ ⟨⟨ax, cx, si, by dsimp only; omega, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩, by dsimp only; omega, hP.to (by dsimp only; omega)⟩
  · xs
    refine .jmp (longloop_ok (n := 33 + b) (p := { p with esc := p.esc + 1 }) E h2 hr g (b - 63) 96 _ ?_ (by omega)
      ⟨⟨ax, cx, si, by dsimp only; omega, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩, by dsimp only; omega, hP.to (by dsimp only; omega)⟩ (by omega) (by omega) ?_ ?_) <;> dsimp only <;> omega

/-- After the first 32 bytes of the match. -/
def afterI (o : O) : L := [.i (.cmp .q .r13 (.i 132)), .jcc .ae (.long o), .jmp (.next o)]
/-- The first 32 bytes are copied: what is left is the rest of a long match. -/
theorem after_ok {k t r : Nat} {p : Pos} {m1 : Nat → Byte} (E : Env W A N F) (H : A.Has m0 c) (C : Cur c N F k p) (ht : (c.tok k).toNat = t) (hs : f = false → W.args 8 = W.tlo)
    (hr : 0 < r ∧ r ≤ (offd c t p).len) (hf : f = true → 32 < (matchLen c t p).1 → 32 ≤ r) (k1 : Kept W m0 m1)
    (g : ∀ v, Regs W A b { offd c t p with esc := (matchLen c t p).2 } v → v.r13 / 2 ^ 2 = (matchLen c t p).1 → Matd W (W.lo + (offd c t p).len) (matchLen c t p).1 r m1 v.m →
      Run (code ρ f d) W Q (code ρ f d (.next o)) v)
    (s : St) (R : Regs W A b (offd c t p) s) (r13 : s.r13 = t) (r15 : s.r15 = W.lo + (offd c t p).len - r)
    (hP : Ag m1 s.m (spec m1 (W.lo + (offd c t p).len) r) (W.lo + (offd c t p).len) W.hi (W.lo + (offd c t p).len + min (t / 4) 32)) :
    Run (code ρ f d) W Q (afterI o) s := by
  have t135 := C.good.tok; rw [ht] at t135
  have l4 := C.le.len; have l5 := C.le.esc; simp only [adv, ht] at l4 l5
  have hP0 : ∀ q, q ≤ W.lo + (offd c t p).len + min (t / 4) 32 → ∀ b, Agb b m1 s.m (spec m1 (W.lo + (offd c t p).len) r) (W.lo + (offd c t p).len) W.hi q :=
    fun q hq b => ⟨hP.to (by omega), fun _ => hP.to hq⟩
  have ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ := R
  -- What is left of the match says it all.
  have nx : ∀ (n : Nat) (mb : Nat → Byte) (h : Prop) (u : St), n = (matchLen c t p).1 → Kept W m1 mb → (Bad n r → bad W mb = 1) → (¬ Bad n r → mb = m1) → (¬ Bad n r → n ≤ 32 ∨ 32 ≤ r) →
      ((n ≤ 32 ∨ 32 ≤ r) → h) → Mid W A b { offd c t p with esc := (matchLen c t p).2 } r n n h mb u → Run (code ρ f d) W Q (code ρ f d (.next o)) u := by
    intro n mb h u hn h1 hbad hok hn' hh M
    subst hn
    have room := E.room
    exact g u M.R M.r13 (M.P.matd E (by dsimp only; omega) h1 hbad fun x => ⟨hok x, hh (hn' x)⟩)
  unfold afterI
  x1; xj h
  · have z : t / 4 = 33 := by omega
    have e1 : matchLen c t p = (33 + (c.esc (offd c t p).esc).toNat, (offd c t p).esc + 1) := by rw [matchLen, length, ite_eq_right (by omega)]
    rw [e1] at nx l4 l5 hf
    dsimp only at nx l4 l5 hf
    have fin : ∀ mb u, Regs W A b (offd c t p) u → u.r15 = W.lo + (offd c t p).len - r → Kept W m1 mb → (Bad (33 + (c.esc (offd c t p).esc).toNat) r → bad W mb = 1) →
        (¬ Bad (33 + (c.esc (offd c t p).esc).toNat) r → mb = m1) →
        Agb (32 ≤ r) mb u.m (spec mb (W.lo + (offd c t p).len) r) (W.lo + (offd c t p).len) W.hi (W.lo + (offd c t p).len + 32) →
        Run (code ρ f d) W Q (code ρ f d (longl f o)) u := by
      intro mb u R' h15 kb b1 b2 P'
      refine longok_ok E H l4 (show (litLen c t p).2 < F.esc by omega) (k1.trans kb) hr (fun v M => ?_) u R' h15 P'
      refine nx _ mb _ v rfl kb b1 b2 (fun x => ?_) (fun x => ?_) M
      · simp only [Bad] at x; omega
      · omega
    have o32 : W.lo + (offd c t p).len + 32 ≤ W.lo + (offd c t p).len + min (t / 4) 32 := by omega
    cases f with
    | true =>
      exact fin m1 _ ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ r15 (fun _ _ _ => rfl) (fun x => by simp only [Bad] at x; have := hf rfl (by omega); omega) (fun _ => rfl) (hP0 _ o32 _)
    | false =>
      have top := E.top; have room := E.room; have st := E.st
      have l4' : (offd c t p).len + (33 + (c.esc (offd c t p).esc).toNat) ≤ F.len := l4
      have e10 : s.r10 = W.lo + (offd c t p).len := r10
      rw [show code ρ false d (.long o) = code ρ false false (.long o) by cases d <;> rfl]
      uc
      xs; xj h'
      · exact fin m1 _ ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ r15 (fun _ _ _ => rfl) (fun x => by simp only [Bad] at x; omega) (fun _ => rfl) (hP0 _ o32 _)
      · have a8 := hs rfl
        x1; x1
        rw [a8]
        x1
        have ⟨r1, r2, r3⟩ := Agb.refuse E hP (h := 32 ≤ r) (by omega)
        exact .jmp (fin (put m1 (W.tlo + 24) 8 (byteOf 1)) _ ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ r15 r1 (fun _ => r2) (fun x => absurd (.inl ⟨by omega, by omega⟩) x) (r3 _))
  · have e1 : matchLen c t p = (t / 4, (litLen c t p).2) := by rw [matchLen, length, ite_eq_left (by omega)]
    rw [e1] at nx
    refine .jmp ?_
    exact nx (t / 4) m1 True _ rfl (fun _ _ _ => rfl) (fun x => by simp only [Bad] at x; omega) (fun _ => rfl) (fun _ => .inl (by omega)) (fun _ => trivial)
      ⟨⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩, by dsimp only; omega, hP0 _ (by dsimp only; omega) _⟩

/-- The blocks that find where a match copies from, in chunks without overlap. -/
structure HasFlat (κ : Lab → L) (o : O) : Prop where
  clampcheck : κ (.clampcheck o) = code false true false (.clampcheck o)
  clamp : κ (.clamp o) = code false true false (.clamp o)
  raise : κ (.raise o) = code false true false (.raise o)
  raised : κ (.raised o) = code false true false (.raised o)
/-- The blocks for the first 32 bytes of a match. -/
structure HasMatch (κ : Lab → L) (e f : Bool) (o : O) : Prop where
  flat : f = true → HasFlat κ o
  copy : f = true → κ (.copy o) = .i (.ld2 .x2 .x3 ⟨.r15, none, 0, 0, .x1⟩) :: .i (.st2 ⟨.r10, none, 0, 0, .x1⟩ .x2 .x3) :: afterI o
  check : f = false → κ (.check o) = afterI o
  clampcopy : f = false → κ (.clampcopy o) = [.i (.st2 ⟨.r10, none, 0, 0, .x1⟩ .x2 .x3), .jmp (.check o)]
  clamp : f = false → κ (.clamp o) = [.i (.mov .q .r15 (.r .ax)), .i (.sub .t2 .r10 (.r .ax)), .i (.ld2 .x2 .x3 ⟨.r15, none, 0, 0, .x1⟩), .i (.cmpr .t2 .r13 2), .jcc .ae (.clampcopy o)] ++
    (rowI e .t1 .t2 ++ [.i (.tbl .x2 .x2 .x3 .x4), .i (.tbl .x3 .x2 .x3 .x5), .jmp (.clampcopy o)])
  pattern : f = false → κ (.pattern o) = .i (.ld2 .x2 .x3 ⟨.r15, none, 0, 0, .x1⟩) :: (rowI e (if e then .t2 else .t1) .r11 ++
    [.i (.tbl (.v 0) .x2 .x3 .x4), .i (.tbl (.v 1) .x2 .x3 .x5), .i (.st2 ⟨.r10, none, 0, 0, .x1⟩ (.v 0) (.v 1)), .jmp (.check o)])
theorem hasMatch (ρ f d o) : HasMatch (code ρ f d) false f o := by
  constructor
  · intro h; subst h; constructor <;> cases ρ <;> cases d <;> cases o <;> rfl
  all_goals intro h; subst h; cases ρ <;> cases d <;> cases o <;> rfl

/-- From the offset to where the match copies from, in a chunk without overlap. -/
theorem flat_ok {F' : Pos} {k t D : Nat} {p : Pos} (B' : HasFlat κ o) (C : Cur c N F' k p) (ht : (c.tok k).toNat = t) (hD : D + (offd c t p).len < W64) (hf : c.flat = true) (h32 : 32 ≤ p.len)
    (hl : p.last < W64 ∧ 0 < p.last) (s : St) (R : Regs (W.at D) A b (offd c t p) s) (r13 : s.r13 = t)
    (cp : ∀ u : St, Regs (W.at D) A b (offd c t p) u → u.r13 = t → u.r15 = D + (offd c t p).len - back c (offset c t p) (matchLen c t p).1 (offd c t p).len → u.m = s.m → Run κ W Q (κ (.copy o)) u) :
    Run κ W Q (endI true o) s := by
  have t135 := C.good.tok; rw [ht] at t135
  have hr := back_pos C ht hl (matchLen c t p).1
  have hr' : back c (offset c t p) (matchLen c t p).1 (offd c t p).len ≤ (offd c t p).len := Nat.min_le_right ..
  have olt := offset_lt C hl; rw [ht] at olt
  have h32 : 32 ≤ (offd c t p).len := Nat.le_trans h32 (Nat.le_add_right ..)
  have ml : (t / 4 < 33 ∧ (matchLen c t p).1 = t / 4) ∨ (t / 4 = 33 ∧ 33 ≤ (matchLen c t p).1) := by
    rw [matchLen, length]; split <;> dsimp only <;> omega
  generalize hrr : back c (offset c t p) (matchLen c t p).1 (offd c t p).len = r at *
  have ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ := R
  have ax : s.ax = D := ax
  have e10 : s.r10 = D + (offd c t p).len := r10
  have e11 : s.r11 = offset c t p := r11
  have hr2 : min (max s.r11 (min (matchLen c t p).1 32)) (offd c t p).len = r := by rw [e11, ← hrr]; simp only [back, hf, ite_true]
  have cc : ∀ u : St, Regs (W.at D) A b (offd c t p) u → u.r13 = t → u.m = s.m → min s.r11 (offd c t p).len = r → Run κ W Q (κ (.clampcheck o)) u := by
    intro u R' h13 em hh
    have ⟨ax', cx', si', di', r10', r11', r12', f2', f3', dx', bx', r8', r9', f0', f1', f4', hg'⟩ := R'
    have ax' : u.ax = D := ax'
    have e10' : u.r10 = D + (offd c t p).len := r10'
    have e11' : u.r11 = offset c t p := r11'
    rw [B'.clampcheck]
    uc
    iterate 2 x1
    xj h
    · rw [B'.clamp]
      uc; x1
      refine .jmp (cp _ ⟨ax', cx', si', di', r10', r11', r12', f2', f3', dx', bx', r8', r9', f0', f1', f4', hg'⟩ h13 ?_ em)
      dsimp only; split at h <;> simp at * <;> omega
    · refine .jmp (cp _ ⟨ax', cx', si', di', r10', r11', r12', f2', f3', dx', bx', r8', r9', f0', f1', f4', hg'⟩ h13 ?_ em)
      dsimp only; split at h <;> simp at * <;> omega
  unfold endI; simp only [ite_true]
  x1; xj h
  · rw [B'.raise]
    have rs : ∀ u : St, Regs (W.at D) A b (offd c t p) u → u.r13 = t → u.m = s.m → D + (offd c t p).len - u.t2 = D + (offd c t p).len - r → u.t2 ≤ D + (offd c t p).len →
        Run κ W Q (κ (.raised o)) u := by
      intro u R' h13 em h2 h2'
      have ⟨ax', cx', si', di', r10', r11', r12', f2', f3', dx', bx', r8', r9', f0', f1', f4', hg'⟩ := R'
      have ax' : u.ax = D := ax'
      have e10' : u.r10 = D + (offd c t p).len := r10'
      rw [B'.raised]
      uc; x1
      exact .jmp (cp _ ⟨ax', cx', si', di', r10', r11', r12', f2', f3', dx', bx', r8', r9', f0', f1', f4', hg'⟩ h13 (by dsimp only; rw [e10', h2]) em)
    uc; iterate 2 x1
    xj h1
    · exact rs _ ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ r13 rfl (by dsimp only; omega) (by dsimp only; omega)
    · x1; xj h2
      · exact cc _ ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ r13 rfl (by omega)
      · x1
        exact .jmp (rs _ ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ r13 rfl (by dsimp only; omega) (by dsimp only; omega))
  · exact .jmp (cc _ ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ r13 rfl (by omega))

/-- From the offset to the first 32 bytes of the match. -/
theorem first32_ok {e : Bool} {F' : Pos} {k t : Nat} {p : Pos} (B : HasMatch κ e f o) (E : Env W A N F) (T : Tabs W m0) (C : Cur c N F' k p) (ht : (c.tok k).toNat = t)
    (l4 : (offd c t p).len ≤ F.len) (hf : c.flat = f) (h32 : f = true → 32 ≤ p.len) (hl : p.last < W64 ∧ 0 < p.last) (cst : Cst e f d W b)
    (s : St) (R : Regs W A b (offd c t p) s) (r13 : s.r13 = t) (K : Still W m0 s.m)
    (fin : ∀ u : St, Regs W A b (offd c t p) u → u.r13 = t → u.r15 = W.lo + (offd c t p).len - back c (offset c t p) (matchLen c t p).1 (offd c t p).len →
      Ag s.m u.m (spec s.m (W.lo + (offd c t p).len) (back c (offset c t p) (matchLen c t p).1 (offd c t p).len)) (W.lo + (offd c t p).len) W.hi (W.lo + (offd c t p).len + min (t / 4) 32) →
      Run κ W Q (afterI o) u) : Run κ W Q (endI f o) s := by
  have t135 := C.good.tok; rw [ht] at t135
  have hr := back_pos C ht hl (matchLen c t p).1
  have hr' : back c (offset c t p) (matchLen c t p).1 (offd c t p).len ≤ (offd c t p).len := Nat.min_le_right ..
  have top := E.top; have room := E.room
  have olt := offset_lt C hl; rw [ht] at olt
  have h32₀ := h32
  have h32' : f = true → 32 ≤ (offd c t p).len := fun x => Nat.le_trans (h32 x) (Nat.le_add_right ..)
  have ml : (t / 4 < 33 ∧ (matchLen c t p).1 = t / 4) ∨ (t / 4 = 33 ∧ 33 ≤ (matchLen c t p).1) := by
    rw [matchLen, length]; split <;> dsimp only <;> omega
  have hoffset : (offd c t p).last = offset c t p := rfl
  have hlen : (offd c t p).len = p.len + (litLen c t p).1 := rfl
  generalize hrr : back c (offset c t p) (matchLen c t p).1 (offd c t p).len = r at *
  have go32 : ∀ j, j < min (t / 4) 32 → min (t / 4) 32 ≤ r → s.m (W.lo + (offd c t p).len - r + j) = spec s.m (W.lo + (offd c t p).len) r (W.lo + (offd c t p).len + j) := by
    intro j h1 h2
    rw [spec_mod hr (by omega), Nat.mod_eq_of_lt (by omega)]
  have start : Ag s.m s.m (spec s.m (W.lo + (offd c t p).len) r) (W.lo + (offd c t p).len) W.hi (W.lo + (offd c t p).len) := .start
  have ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ := R
  have e10 : s.r10 = W.lo + (offd c t p).len := r10
  have e11 : s.r11 = offset c t p := r11
  cases f with
  | true =>
    have h32 := h32' rfl
    have hr2 : min (max s.r11 (min (matchLen c t p).1 32)) (offd c t p).len = r := by rw [e11, ← hrr]; simp only [back, hf, ite_true]
    refine flat_ok (D := W.lo) (B.flat rfl) C ht (by omega) hf (h32₀ rfl) hl s R r13 fun u R' h13 h15 em => ?_
    · rw [hrr] at h15
      have ⟨ax', cx', si', di', r10', r11', r12', f2', f3', dx', bx', r8', r9', f0', f1', f4', hg'⟩ := R'
      have e10' : u.r10 = W.lo + (offd c t p).len := r10'
      rw [B.copy rfl]
      rw [← em] at start fin go32
      iterate 2 x1
      refine fin _ ⟨ax', cx', si', di', r10', r11', r12', f2', f3', dx', bx', r8', r9', f0', f1', f4', hg'⟩ h13 h15 ?_
      dsimp only
      refine start.stgq (min (t / 4) 32) (by rw [e10']) (by omega) (by omega) (by omega) (by omega) (fun j hj => ?_)
      rw [ld2_eq, e10', h15]; exact go32 j hj (by omega)
  | false =>
    have hr2 : min s.r11 (offd c t p).len = r := by rw [e11, ← hrr]; simp only [back, hf]; rfl
    -- The bytes that a row of the table picks.
    have tb : ∀ (a r' j : Nat), r' = r → r ≤ 32 → a = W.glob 1 → j < 32 → (s.m (a + r' * 2 ^ 5 + j)).toNat = ix r j := by
      intro a r' j e h ea hj
      subst e; rw [ea, Nat.mul_comm, K.byte (T.pat r' h) hj]; exact T.patv r' j h hj
    have gl : ∀ j, j < 32 → s.m (W.lo + (offd c t p).len - r + ix r j) = spec s.m (W.lo + (offd c t p).len) r (W.lo + (offd c t p).len + j) := by
      intro j _; rw [spec_mod hr (by omega), ix, ite_eq_right (by omega)]
    unfold endI; simp only [Bool.false_eq_true, ite_false]
    iterate 2 x1
    xj h
    · have hc : (offd c t p).len = r ∧ (offd c t p).len ≤ s.r11 := by
        split at h <;> simp at * <;> omega
      -- The pair that is written last.
      have cc : ∀ u : St, Regs W A b (offd c t p) u → u.r13 = t → u.r15 = W.lo → u.m = s.m →
          (∀ j, j < min (t / 4) 32 → (if j < 16 then u.x2 j else u.x3 (j - 16)) = spec s.m (W.lo + (offd c t p).len) r (W.lo + (offd c t p).len + j)) →
          Run κ W Q (κ (.clampcopy o)) u := by
        intro u R' h13 h15 em hx
        have ⟨ax', cx', si', di', r10', r11', r12', f2', f3', dx', bx', r8', r9', f0', f1', f4', hg'⟩ := R'
        have e10' : u.r10 = W.lo + (offd c t p).len := r10'
        rw [← em] at start fin
        rw [B.clampcopy rfl]
        x1
        refine .jmp ?_
        rw [B.check rfl]
        refine fin _ ⟨ax', cx', si', di', r10', r11', r12', f2', f3', dx', bx', r8', r9', f0', f1', f4', hg'⟩ h13 (by dsimp only; omega) ?_
        dsimp only
        refine start.stgq (min (t / 4) 32) (by rw [e10']) (by omega) (by omega) (by omega) (by omega) (fun j hj => ?_)
        rw [hx j hj, em, e10']
      rw [B.clamp rfl]; simp only [List.cons_append, List.nil_append]
      iterate 4 x1
      xj h1
      · refine cc _ ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ r13 ax rfl fun j hj => ?_
        dsimp only
        rw [ld2_eq, ← go32 j hj (by omega)]; congr 1; omega
      · have e2 : s.r10 - s.ax = r := by omega
        refine row_ok (v := r) (.inl ⟨rfl, .inr rfl⟩) E T e2 (by omega) (fun x => f3.trans (cst.f3 x)) fun a1 a2 z1 z2 z3 _ => ?_
        iterate 2 x1
        refine .jmp (cc _ ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ r13 ax rfl fun j hj => ?_)
        dsimp only
        have t1 := fun i hi => tb (W.glob 1) r i rfl (by omega) rfl hi
        rw [← gl j (by omega), show W.lo + (offd c t p).len - r = s.ax by omega]
        simp only [Nat.reducePow] at t1 ⊢
        by_cases q : j < 16
        · rw [ite_eq_left q, tbl_val (t1 j (by omega)) (by omega)]
        · rw [ite_eq_right q]
          have e5 : (s.m (W.glob 1 + r * 32 + 16 + (j - 16))).toNat = ix r j := by rw [sh16 q]; exact t1 j (by omega)
          have lr : ix r j < r := by rw [ix, ite_eq_right (by omega)]; exact Nat.mod_lt _ hr
          rw [e5]
          by_cases q1 : ix r j < 16
          · rw [ite_eq_left q1, tbl_val (t1 _ (by omega)) (by omega), ix_low lr]
          · rw [ite_eq_right q1, ite_eq_left (by omega), sh16 q1]
    · have hc : s.r11 = r ∧ (((s.r10 : Int) - (s.r11 : Nat)) % W64).toNat = W.lo + (offd c t p).len - r := by split at h <;> simp at * <;> omega
      rw [hc.2]
      x1; xj h1
      · rw [B.pattern rfl]
        x1
        refine row_ok (v := r) (by cases e <;> simp) E T hc.1 (by omega) (fun x => f3.trans (cst.f3 x)) fun a1 a2 z1 z2 z3 _ => ?_
        iterate 3 x1
        refine .jmp ?_
        rw [B.check rfl]
        refine fin _ ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ r13 rfl ?_
        dsimp only
        refine start.stgq (min (t / 4) 32) (by rw [e10]) (by omega) (by omega) (by omega) (by omega) (fun j hj => ?_)
        rw [e10, ← gl j (by omega)]
        have t1 := fun i hi => tb (W.glob 1) r i rfl (by omega) rfl hi
        simp only [ite_true, show ((0 : Fin 26) = 1) = False from by decide, ite_false, Nat.reducePow, hc.1] at t1 ⊢
        by_cases q : j < 16
        · rw [ite_eq_left q, tbl_val (t1 j (by omega)) (by omega)]
        · rw [ite_eq_right q]; exact tbl_val (by rw [sh16 q]; exact t1 j (by omega)) (by omega)
      · iterate 2 x1
        refine .jmp ?_
        rw [B.check rfl]
        refine fin _ ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ r13 rfl ?_
        dsimp only
        refine start.stgq (min (t / 4) 32) (by rw [e10]) (by omega) (by omega) (by omega) (by omega) (fun j hj => ?_)
        rw [ld2_eq, e10]; exact go32 j hj (by omega)

/-- From the offset to the next operation. -/
theorem match_ok {k t : Nat} {p : Pos} {m : Nat → Byte} (E : Env W A N F) (H : A.Has m0 c) (T : Tabs W m0) (C : Cur c N F k p) (ht : (c.tok k).toNat = t) (hs : f = false → W.args 8 = W.tlo)
    (hf : c.flat = f) (h32 : f = true → 32 ≤ p.len) (hl : p.last < W64 ∧ 0 < p.last) (cst : Cst false f d W b)
    (g : ∀ v, Regs W A b { offd c t p with esc := (matchLen c t p).2 } v → v.r13 / 2 ^ 2 = (matchLen c t p).1 → Kept W m0 v.m → Opd W c t p m v.m → Run (code ρ f d) W Q (code ρ f d (.next o)) v)
    (s : St) (R : Regs W A b (offd c t p) s) (r13 : s.r13 = t) (L : Litd W c p (litLen c t p).1 m s.m) (K : Kept W m0 s.m) (hb : bad W s.m = bad W m) :
    Run (code ρ f d) W Q (endI f o) s := by
  refine first32_ok (hasMatch ρ f d o) E T C ht (C.offd ht).len hf h32 hl cst s R r13 (E.still K) fun u R' h13 h15 hP => ?_
  refine after_ok E H C ht hs ⟨back_pos C ht hl _, Nat.min_le_right ..⟩ (fun x y => ?_) K (fun v R2 h M => g v R2 h (K.trans M.kept) ((show Matd W (W.lo + p.len + (litLen c t p).1) _ _ s.m v.m by rw [Nat.add_assoc]; exact M).opd rfl rfl rfl L hb)) u R' h13 h15 hP
  have : 32 ≤ p.len + (litLen c t p).1 := Nat.le_trans (h32 x) (Nat.le_add_right ..)
  simp only [back, hf, x, ite_true]; omega
end Minlz.Simd.ARM64
