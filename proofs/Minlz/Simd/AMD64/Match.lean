import Minlz.Simd.AMD64.Delta
/-! The AVX2 loops of SIMD blocks: the match of an operation. -/
namespace Minlz.Simd.AMD64
open Minlz.Asm
set_option maxHeartbeats 1000000
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {N : Nat} {F : Pos} {m0 : Nat → Byte} {Q : St → Prop} {ρ f d e : Bool} {c : Chunk}

/-- On to the next operation. -/
def nextI : L := [.i (.add .q .r10 .r10 (.r .r12)), .i (.inc .q .dx), .i (.cmp .q .dx (.r .r8)), .jcc .b .loop, .jmp .done]
/-- After the first 32 bytes of the match. -/
def afterI (e : Bool) : L := if e then [.i (.cmp .q .r12 (.i 33)), .jcc .e .long, .jmp .next] else nextI

/-- A match that overlaps: its bytes by a row of `simdPatternTab`. The loops for blocks with a phrase book keep `r13`. -/
def patI (x : Bool) : L := .i (.glob .r15 1) :: ((if x then [.i (.mov .q .bp (.r .r13)), .i (.shl .q .bp .bp 5)] else [.i (.shl .q .r13 .r13 5)]) ++
  [.i (.ldy .x0 ⟨.ax, some .r14, 0, 0, .x1⟩), .i (.bcast .x1 ⟨.ax, some .r14, 0, 0, .x1⟩), .i (.ldy .x2 ⟨.r15, some (if x then .bp else .r13), 0, 0, .x1⟩), .i (.shuf .x1 .x1 .x2),
    .i (.blend .x0 .x2 .x1 .x0), .i (.sty ⟨.ax, some .r10, 0, 0, .x1⟩ .x0), .jmp .check])
/-- The blocks that raise and clamp the offset. -/
structure HasClamp (κ : Lab → L) (f : Bool) : Prop where
  clamp : κ .clamp = [.i (.mov .q .r13 (.r .r10)), .jmp .clamped]
  raised : f = true → κ .raised = [.i (.cmp .q .r13 (.r .r10)), .jcc .a .clamp, .jmp .clamped]
  raise : f = true → κ .raise = [.i (.cmp .q .r12 (.i 33)), .jcc .ne .raiseml, .i (.cmp .q .r13 (.i 32)), .jcc .ae .raised, .i (.mov .q .r13 (.i 32)), .jmp .raised]
  raiseml : f = true → κ .raiseml = [.i (.mov .q .r13 (.r .r12)), .jmp .raised]
/-- The blocks for the first 32 bytes of a match, which go on at `aft`. -/
structure HasMatch (κ : Lab → L) (f x : Bool) (aft : L) : Prop where
  clamped : κ .clamped = .i (.mov .q .r14 (.r .r10)) :: .i (.subs .r14 .r14 (.r .r13)) ::
    if f then .i (.ldy .x0 ⟨.ax, some .r14, 0, 0, .x1⟩) :: .i (.sty ⟨.ax, some .r10, 0, 0, .x1⟩ .x0) :: aft
    else [.i (.shr .q .r12 .r12 2), .i (.cmp .q .r13 (.r .r12)), .jcc .b .pattern, .i (.ldy .x0 ⟨.ax, some .r14, 0, 0, .x1⟩), .i (.sty ⟨.ax, some .r10, 0, 0, .x1⟩ .x0), .jmp .check]
  check : f = false → κ .check = aft
  pattern : f = false → κ .pattern = patI x
theorem hasClamp (ρ f d e) : HasClamp (code ρ f d e) f := by
  constructor <;> cases f <;> first | (intro h; cases h; done) | (try intro _) <;> cases ρ <;> cases d <;> cases e <;> rfl
theorem hasMatch (ρ f d e) : HasMatch (code ρ f d e) f false (afterI e) := by
  constructor <;> cases f <;> first | (intro h; cases h; done) | (try intro _) <;> cases ρ <;> cases d <;> cases e <;> rfl

/-- From the offset to how far back the match copies from. -/
theorem clamp_ok {κ : Lab → L} {F' : Pos} {k t B : Nat} {p : Pos} (H : HasClamp κ f) (C : Cur c N F' k p) (ht : (c.tok k).toNat = t) (hf : c.flat = f) (hl : p.last < W64 ∧ 0 < p.last)
    (s : St) (R : Regs (W.at B) A N k (offd c t p) s) (r12 : s.r12 = t) (r13 : s.r13 = offset c t p)
    (g : ∀ u : St, Regs (W.at B) A N k (offd c t p) u → u.r12 = (if f then t / 4 else t) → u.r13 = back c (offset c t p) (matchLen c t p).1 (offd c t p).len → u.m = s.m → Run κ W Q (κ .clamped) u) :
    Run κ W Q (endI f) s := by
  have t135 := C.good.tok; rw [ht] at t135
  have olt := offset_lt C hl; rw [ht] at olt
  have ml : (t / 4 < 33 ∧ (matchLen c t p).1 = t / 4) ∨ (t / 4 = 33 ∧ 33 ≤ (matchLen c t p).1) := by
    rw [matchLen, length]; split <;> dsimp only <;> omega
  have ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩ := R
  have hoff : s.r13 < W64 := r13 ▸ olt.1
  have e10 : s.r10 = (offd c t p).len := r10
  cases f with
  | true =>
    have hr2 : min (max s.r13 (min (matchLen c t p).1 32)) s.r10 = back c (offset c t p) (matchLen c t p).1 (offd c t p).len := by rw [r13, e10]; simp only [back, hf, ite_true]
    generalize back c (offset c t p) (matchLen c t p).1 (offd c t p).len = r at *
    simp only [ite_true] at g
    have rs : ∀ u : St, Regs (W.at B) A N k (offd c t p) u → u.r12 = t / 4 → u.r13 = max s.r13 (min (matchLen c t p).1 32) → u.m = s.m → Run κ W Q (κ .raised) u := by
      intro u R' h12 h13 em
      have ⟨ax', cx', dx', bx', si', di', r8', r9', r10', r11', rt', kp'⟩ := R'
      have e10' : u.r10 = (offd c t p).len := r10'
      rw [H.raised rfl]
      x1; xj h
      · rw [H.clamp]
        xs; exact .jmp (g _ ⟨ax', cx', dx', bx', si', di', r8', r9', r10', r11', rt', kp'⟩ h12 (by dsimp only; omega) em)
      · exact .jmp (g _ ⟨ax', cx', dx', bx', si', di', r8', r9', r10', r11', rt', kp'⟩ h12 (by dsimp only; omega) em)
    unfold endI; simp only [ite_true]
    xs; xj h
    · rw [H.raise rfl]
      x1; xj h1
      · rw [H.raiseml rfl]
        xs; exact .jmp (rs _ ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩ (by dsimp only; omega) (by dsimp only; omega) rfl)
      · x1; xj h2
        · exact rs _ ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩ (by dsimp only; omega) (by dsimp only; omega) rfl
        · xs; exact .jmp (rs _ ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩ (by dsimp only; omega) (by dsimp only; omega) rfl)
    · exact .jmp (rs _ ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩ (by dsimp only; omega) (by dsimp only; omega) rfl)
  | false =>
    have hr2 : min s.r13 s.r10 = back c (offset c t p) (matchLen c t p).1 (offd c t p).len := by rw [r13, e10]; simp only [back, hf]; rfl
    generalize back c (offset c t p) (matchLen c t p).1 (offd c t p).len = r at *
    simp only [Bool.false_eq_true, ite_false] at g
    unfold endI; simp only [Bool.false_eq_true, ite_false]
    x1; xj h
    · rw [H.clamp]
      xs; exact .jmp (g _ ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩ r12 (by dsimp only; omega) rfl)
    · exact .jmp (g _ ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩ r12 (by dsimp only; omega) rfl)

/-- From the offset to the first 32 bytes of the match. -/
theorem first32_ok {κ : Lab → L} {aft : L} {x : Bool} {F' : Pos} {k t : Nat} {p : Pos} (B : HasMatch κ f x aft) (H : HasClamp κ f) (E : Env W A N F) (T : Tabs W m0) (C : Cur c N F' k p) (ht : (c.tok k).toNat = t)
    (l4 : (offd c t p).len ≤ F.len) (hf : c.flat = f) (h32 : f = true → 32 ≤ p.len) (hl : p.last < W64 ∧ 0 < p.last)
    (s : St) (R : Regs W A N k (offd c t p) s) (r12 : s.r12 = t) (r13 : s.r13 = offset c t p) (K : Still W m0 s.m)
    (g : ∀ u : St, Regs W A N k (offd c t p) u → u.r12 = t / 4 → (x = true → u.r13 = back c (offset c t p) (matchLen c t p).1 (offd c t p).len) →
      u.r14 = (offd c t p).len - back c (offset c t p) (matchLen c t p).1 (offd c t p).len →
      Ag s.m u.m (spec s.m (W.lo + (offd c t p).len) (back c (offset c t p) (matchLen c t p).1 (offd c t p).len)) (W.lo + (offd c t p).len) W.hi (W.lo + (offd c t p).len + min (t / 4) 32) →
      Run κ W Q aft u) : Run κ W Q (endI f) s := by
  have t135 := C.good.tok; rw [ht] at t135
  have hr := back_pos C ht hl (matchLen c t p).1
  have hr' : back c (offset c t p) (matchLen c t p).1 (offd c t p).len ≤ (offd c t p).len := Nat.min_le_right ..
  have top := E.top; have room := E.room
  have h32' : f = true → 32 ≤ (offd c t p).len := fun x => Nat.le_trans (h32 x) (Nat.le_add_right ..)
  have ml : (t / 4 < 33 ∧ (matchLen c t p).1 = t / 4) ∨ (t / 4 = 33 ∧ 33 ≤ (matchLen c t p).1) := by
    rw [matchLen, length]; split <;> dsimp only <;> omega
  generalize hrr : back c (offset c t p) (matchLen c t p).1 (offd c t p).len = r at *
  have go32 : ∀ j, j < min (t / 4) 32 → min (t / 4) 32 ≤ r → s.m (W.lo + ((offd c t p).len - r) + j) = spec s.m (W.lo + (offd c t p).len) r (W.lo + (offd c t p).len + j) := by
    intro j h1 h2
    rw [spec_mod hr (by omega), Nat.mod_eq_of_lt (by omega)]; congr 1; omega
  have start : Ag s.m s.m (spec s.m (W.lo + (offd c t p).len) r) (W.lo + (offd c t p).len) W.hi (W.lo + (offd c t p).len) := .start
  refine clamp_ok H C ht hf hl s R r12 r13 fun u R' h12 h13 em => ?_
  have R' : Regs W A N k (offd c t p) u := R'
  rw [hrr] at h13
  cases f with
  | true =>
    have h32 := h32' rfl
    simp only [ite_true] at h12
    have r32 : min (t / 4) 32 ≤ r := by rw [← hrr, back, ite_eq_left hf]; omega
    have ⟨ax', cx', dx', bx', si', di', r8', r9', r10', r11', rt', kp'⟩ := R'
    have e10' : u.r10 = (offd c t p).len := r10'
    rw [B.clamped]; simp only [ite_true]
    rw [← em] at start g go32
    iterate 4 x1
    refine g _ ⟨ax', cx', dx', bx', si', di', r8', r9', r10', r11', rt', kp'⟩ h12 (fun _ => h13) (by dsimp only; rw [e10', h13]) ?_
    dsimp only
    refine start.stgq (min (t / 4) 32) (by rw [ax', e10']) (by omega) (by omega) (by omega) (by omega) (fun j hj => ?_)
    rw [ax', e10', h13]; exact go32 j hj (by omega)
  | false =>
    simp only [Bool.false_eq_true, ite_false] at h12
    have ⟨ax', cx', dx', bx', si', di', r8', r9', r10', r11', rt', kp'⟩ := R'
    have e10' : u.r10 = (offd c t p).len := r10'
    rw [B.clamped]; simp only [Bool.false_eq_true, ite_false]
    rw [← em] at start g go32 K
    have ce := B.check rfl
    iterate 4 x1
    xj h
    · rw [B.pattern rfl]
      have gp := T.pat r (by omega)
      have bp := E.bnd gp (by decide)
      have et : ∀ j, j < 32 → u.m (W.glob 1 + r * 32 + j) = m0 (W.glob 1 + 32 * r + j) := fun j hj => by
        rw [show W.glob 1 + r * 32 = W.glob 1 + 32 * r by omega]; exact K.byte gp hj
      have val : ∀ j, j < min (t / 4) 32 → (if (m0 (W.glob 1 + 32 * r + j)).toNat < 128 then
          (if (m0 (W.glob 1 + 32 * r + j)).toNat < 128 then u.m (W.lo + (offd c t p).len - r + (j / 16 * 16 + (m0 (W.glob 1 + 32 * r + j)).toNat % 16) % 16) else 0)
          else u.m (W.lo + (offd c t p).len - r + j)) = spec u.m (W.lo + (offd c t p).len) r (W.lo + (offd c t p).len + j) := fun j hj => by
        rw [pat_val (m := u.m) (S := W.lo + (offd c t p).len - r) (T := fun j => m0 (W.glob 1 + 32 * r + j)) (T.patv r j (by omega) (by omega)), spec_mod hr (by omega), ix, ite_eq_right (by omega)]
      unfold patI
      cases x <;> simp only [Bool.false_eq_true, ite_false, ite_true, List.cons_append, List.nil_append]
      iterate 4 x1
      rotate_left
      iterate 5 x1
      all_goals
        xr (by rw [h13, show W.glob 1 + r * 32 = W.glob 1 + 32 * r by omega]; exact gp)
        iterate 3 x1
        refine .jmp ?_
        rw [ce]
        refine g _ ⟨ax', cx', dx', bx', si', di', r8', r9', r10', r11', rt', kp'⟩ (by dsimp only; omega) (fun h => by first | (cases h; done) | exact h13) (by dsimp only; rw [e10', h13]) ?_
        dsimp only
        refine start.stgq (min (t / 4) 32) (by rw [ax', e10']) (by omega) (by omega) (by omega) (by omega) (fun j hj => ?_)
        rw [ax', e10', h13]
        simp only [et j (by omega)]
        rw [show W.lo + ((offd c t p).len - r) = W.lo + (offd c t p).len - r by omega]
        exact val j hj
    · iterate 2 x1
      refine .jmp ?_
      rw [ce]
      refine g _ ⟨ax', cx', dx', bx', si', di', r8', r9', r10', r11', rt', kp'⟩ (by dsimp only; omega) (fun _ => h13) (by dsimp only; rw [e10', h13]) ?_
      dsimp only
      refine start.stgq (min (t / 4) 32) (by rw [ax', e10']) (by omega) (by omega) (by omega) (by omega) (fun j hj => ?_)
      rw [ax', e10', h13]; exact go32 j hj (by omega)

/-- After a match of `n` bytes, `q` of them written. `mb` is the memory from before, but for the word that says that a match is refused. -/
structure Mid (W : World) (A : Adrs) (N k : Nat) (p : Pos) (r n q : Nat) (b : Prop) (mb : Nat → Byte) (s : St) : Prop where
  R : Regs W A N k p s
  r12 : s.r12 = n
  P : Agb b mb s.m (spec mb (W.lo + p.len) r) (W.lo + p.len) W.hi (W.lo + p.len + q)

set_option hygiene false in
/-- A load of 32 bytes from `r` back, and their store. -/
macro "copy32" : tactic => `(tactic|
  (x1
   x1
   refine Run.cutb (Agb.st hP ?_ ?_ ?_ ?_) ?_
   · omega
   · omega
   · omega
   · intro b hP j hj; try dsimp only
     have hk : Mul r r := .one
     have hr0 : 0 < r := by omega
     back hk
   intro m1 hP; try dsimp only))
macro "copy64" : tactic => `(tactic| (copy32; copy32))

theorem longloop_ok {k r n : Nat} {p : Pos} {mb : Nat → Byte} (E : Env W A N F) (h2 : p.len + n ≤ F.len) (hr : 0 < r ∧ r ≤ p.len)
    (g : ∀ u, Mid W A N k p r n n (32 ≤ r) mb u → Run (code ρ f d true) W Q (code ρ f d true .next) u) :
    ∀ (x q : Nat) (s : St), s.r13 = x → 0 < x → Mid W A N k p r n q (32 ≤ r) mb s → 32 ≤ q → q + x = n → s.r14 = p.len + q - r → s.r15 = p.len + q →
      Run (code ρ f d true) W Q (code ρ f d true .longloop) s := by
  intro x
  induction x using Nat.strongRecOn with
  | _ x ih =>
  intro q s h13 h0 L h32 hx h14 h15
  obtain ⟨⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩, r12, hP⟩ := L
  have top := E.top; have room := E.room
  rw [show code ρ f d true .longloop = code false false false true .longloop by cases ρ <;> cases f <;> cases d <;> rfl]
  uc
  copy64
  xs; xj h
  · refine ih (x - 64) (by omega) (q + 64) _ ?_ (by omega) ⟨⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩, r12, hP.to (by omega)⟩ (by omega) (by omega) ?_ ?_ <;>
      dsimp only <;> omega
  · exact .jmp (g _ ⟨⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩, r12, hP.to (by omega)⟩)

/-- Where the rest of a long match begins. -/
def longl (f : Bool) : Lab := if f then .long else .longok
theorem longok_ok {k r : Nat} {p : Pos} {mb : Nat → Byte} (E : Env W A N F) (H : A.Has m0 c) (h2 : p.len + (33 + (c.esc p.esc).toNat) ≤ F.len) (h3 : p.esc < F.esc)
    (k1 : Kept W m0 mb) (hr : 0 < r ∧ r ≤ p.len)
    (g : ∀ u, Mid W A N k { p with esc := p.esc + 1 } r (33 + (c.esc p.esc).toNat) (33 + (c.esc p.esc).toNat) (32 ≤ r) mb u → Run (code ρ f d true) W Q (code ρ f d true .next) u)
    (s : St) (R : Regs W A N k p s) (h14 : s.r14 = p.len - r)
    (hP : Agb (32 ≤ r) mb s.m (spec mb (W.lo + p.len) r) (W.lo + p.len) W.hi (W.lo + p.len + 32)) : Run (code ρ f d true) W Q (code ρ f d true (longl f)) s := by
  obtain ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩ := R
  have top := E.top; have room := E.room
  have ge := E.esc (A.esc + p.esc) 1 (by omega) (by omega)
  have be := E.bnd ge (by decide)
  have b1 := (c.esc p.esc).isLt
  rw [show code ρ f d true (longl f) = code false false false true .longok by cases ρ <;> cases f <;> cases d <;> rfl]
  uc
  x1
  xr (by rw [rt]; exact ge)
  rw [show s.rt = _ from rt, E.le (k1.trans (hP.1.kept (by omega) (Nat.le_refl _))) ge, le_one, H.esc]
  generalize (c.esc p.esc).toNat = b at *
  iterate 5 x1
  copy64
  xs; xj h
  · exact g _ ⟨⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, by dsimp only; omega, kp⟩, by dsimp only; omega, hP.to (by dsimp only; omega)⟩
  · xs
    refine .jmp (longloop_ok (n := 33 + b) (p := { p with esc := p.esc + 1 }) E h2 hr g (b - 63) 96 _ rfl (by omega)
      ⟨⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, by dsimp only; omega, kp⟩, by dsimp only; omega, hP.to (by dsimp only; omega)⟩ (by omega) (by omega) ?_ ?_) <;> dsimp only <;> omega

theorem next_ok {k r n : Nat} {p q : Pos} {mb m1 : Nat → Byte} (E : Env W A N F) (lt : k < N)
    (hq : { q with len := q.len + n } = p) (h2 : q.len + n ≤ F.len)
    (h1 : Kept W m1 mb) (hbad : Bad n r → bad W mb = 1) (hok : ¬ Bad n r → mb = m1) (hn : ¬ Bad n r → n ≤ 32 ∨ 32 ≤ r) (b : Prop) (hbb : b ↔ (n ≤ 32 ∨ 32 ≤ r))
    (g : ∀ v, Regs W A N (k + 1) p v → Matd W (W.lo + q.len) n r m1 v.m → Run (code ρ f d e) W Q (code ρ f d e (if k + 1 < N then .loop else .done)) v)
    (s : St) (M : Mid W A N k q r n n b mb s) : Run (code ρ f d e) W Q nextI s := by
  obtain ⟨⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩, r12, hP⟩ := M
  have top := E.top; have room := E.room
  have bt := E.bnd (E.tok (A.tok + k) 8 (by omega) (by omega)) (by decide)
  have G : ∀ v, Regs W A N (k + 1) p v → v.m = s.m → Run (code ρ f d e) W Q (code ρ f d e (if k + 1 < N then .loop else .done)) v := fun v R' em => by
    exact g v R' (em ▸ hP.matd E (by omega) h1 hbad fun x => ⟨hok x, hbb.2 (hn x)⟩)
  subst hq
  unfold nextI
  have e8 : s.r8 = A.tok + N := r8
  xs; xj h
  · rw [ite_eq_left (show k + 1 < N by omega)] at G
    exact G _ ⟨ax, cx, by dsimp only; omega, bx, si, di, r8, r9, by dsimp only; omega, r11, rt, kp⟩ rfl
  · rw [ite_eq_right (show ¬ k + 1 < N by omega)] at G
    exact .jmp (G _ ⟨ax, cx, by dsimp only; omega, bx, si, di, r8, r9, by dsimp only; omega, r11, rt, kp⟩ rfl)

/-- The first 32 bytes are copied: what is left is the rest of a long match. -/
theorem after_ok {k t r : Nat} {p : Pos} {m1 : Nat → Byte} (E : Env W A N F) (H : A.Has m0 c) (C : Cur c N F k p) (ht : (c.tok k).toNat = t) (hs : f = false → W.args 8 = W.tlo)
    (hr : 0 < r ∧ r ≤ (offd c t p).len) (hf : f = true → 32 < (matchLen c t p).1 → 32 ≤ r) (ne : e = false → t / 4 ≠ 33) (k1 : Kept W m0 m1)
    (g : ∀ v, Regs W A N (k + 1) (adv c t p) v → Matd W (W.lo + (offd c t p).len) (matchLen c t p).1 r m1 v.m →
      Run (code ρ f d e) W Q (code ρ f d e (if k + 1 < N then .loop else .done)) v)
    (s : St) (R : Regs W A N k (offd c t p) s) (r12 : s.r12 = t / 4) (r14 : s.r14 = (offd c t p).len - r)
    (hP : Ag m1 s.m (spec m1 (W.lo + (offd c t p).len) r) (W.lo + (offd c t p).len) W.hi (W.lo + (offd c t p).len + min (t / 4) 32)) :
    Run (code ρ f d e) W Q (afterI e) s := by
  have t135 := C.good.tok; rw [ht] at t135
  have l4 := C.le.len; have l5 := C.le.esc; simp only [adv, ht] at l4 l5
  have hP0 : ∀ q, q ≤ W.lo + (offd c t p).len + min (t / 4) 32 → ∀ b, Agb b m1 s.m (spec m1 (W.lo + (offd c t p).len) r) (W.lo + (offd c t p).len) W.hi q :=
    fun q hq b => ⟨hP.to (by omega), fun _ => hP.to hq⟩
  have short : t / 4 ≠ 33 → ∀ u, Regs W A N k (offd c t p) u → u.r12 = t / 4 → u.m = s.m → Run (code ρ f d e) W Q nextI u := by
    intro z u R r12 em
    have e1 : matchLen c t p = (t / 4, (litLen c t p).2) := by rw [matchLen, length, ite_eq_left (by omega)]
    rw [e1] at g l4 l5 hf
    refine next_ok (r := r) (q := offd c t p) (mb := m1) (m1 := m1) (n := t / 4) E C.lt (p := adv c t p) (by simp only [offd, litd, adv, e1]) l4 (fun _ _ _ => rfl) (fun x => ?_) (fun _ => rfl) (fun _ => .inl (by omega)) True
      (by simp; omega) g u ⟨R, r12, em ▸ hP0 _ (by omega) _⟩
    simp only [Bad] at x; omega
  cases e with
  | false => exact short (ne rfl) _ R r12 rfl
  | true =>
    unfold afterI; simp only [ite_true]
    x1; xj h
    · have z : t / 4 = 33 := by omega
      have e1 : matchLen c t p = (33 + (c.esc (offd c t p).esc).toNat, (offd c t p).esc + 1) := by rw [matchLen, length, ite_eq_right (by omega)]
      rw [e1] at g l4 l5 hf
      dsimp only at g l4 l5 hf
      have fin : ∀ mb u, Regs W A N k (offd c t p) u → u.r14 = (offd c t p).len - r → Kept W m1 mb → (Bad (33 + (c.esc (offd c t p).esc).toNat) r → bad W mb = 1) →
          (¬ Bad (33 + (c.esc (offd c t p).esc).toNat) r → mb = m1) →
          Agb (32 ≤ r) mb u.m (spec mb (W.lo + (offd c t p).len) r) (W.lo + (offd c t p).len) W.hi (W.lo + (offd c t p).len + 32) →
          Run (code ρ f d true) W Q (code ρ f d true (longl f)) u := by
        intro mb u R' h14 kb b1 b2 P'
        refine longok_ok E H l4 (show (litLen c t p).2 < F.esc by omega) (k1.trans kb) hr (fun v M => ?_) u R' h14 P'
        rw [show code ρ f d true .next = nextI by cases ρ <;> cases f <;> cases d <;> rfl]
        refine next_ok (r := r) (q := { offd c t p with esc := (offd c t p).esc + 1 }) (mb := mb) (m1 := m1) (n := 33 + (c.esc (offd c t p).esc).toNat) E C.lt (p := adv c t p)
          (by simp only [offd, litd, adv, e1]) l4 kb b1 b2 (fun x => ?_) (32 ≤ r) (by omega) g v M
        simp only [Bad] at x; omega
      have o32 : W.lo + (offd c t p).len + 32 ≤ W.lo + (offd c t p).len + min (t / 4) 32 := by omega
      have ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩ := R
      have e14 : s.r14 + r = s.r10 := by rw [show s.r10 = (offd c t p).len from r10, r14]; exact Nat.sub_add_cancel hr.2
      cases f with
      | true =>
        exact fin m1 _ ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩ r14 (fun _ _ _ => rfl) (fun x => by simp only [Bad] at x; have := hf rfl (by omega); omega) (fun _ => rfl) (hP0 _ o32 _)
      | false =>
        have r48 : s.r10 < 281474976710656 := by
          have l4' : (offd c t p).len + (33 + (c.esc (offd c t p).esc).toNat) ≤ F.len := l4
          rw [show s.r10 = (offd c t p).len from r10]; have := E.top; have := E.room; omega
        have top := E.top; have room := E.room; have st := E.st
        rw [show code ρ false d true .long = code false false false true .long by cases ρ <;> cases d <;> rfl]
        uc
        xs; xj h'
        · exact fin m1 _ ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩ r14 (fun _ _ _ => rfl) (fun x => by simp only [Bad] at x; omega) (fun _ => rfl) (hP0 _ o32 _)
        · have a8 : W.args 8 = W.tlo := hs rfl
          x1
          rw [a8]
          x1
          have ⟨r1, r2, r3⟩ := Agb.refuse E hP (h := 32 ≤ r) (by omega)
          exact .jmp (fin (put m1 (W.tlo + 24) 8 (byteOf 1)) _ ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩ r14 r1 (fun _ => r2) (fun x => absurd (.inl ⟨by omega, by omega⟩) x) (r3 _))
    · refine .jmp ?_
      rw [show code ρ f d true .next = nextI by cases ρ <;> cases f <;> cases d <;> rfl]
      have ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩ := R
      exact short (by omega) _ ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt, kp⟩ r12 rfl
end Minlz.Simd.AMD64
