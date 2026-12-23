import Minlz.Simd.AMD64.Delta
/-! The AVX2 loops of SIMD blocks: the match of an operation. -/
namespace Minlz.Simd.AMD64
open Minlz.Asm
set_option maxHeartbeats 1000000
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {N : Nat} {F : Pos} {m0 : Nat → Byte} {Q : St → Prop} {f d e : Bool} {c : Chunk}

/-- On to the next operation. -/
def nextI : L := [.i (.add .q .r10 .r10 (.r .r12)), .i (.inc .q .dx), .i (.cmp .q .dx (.r .r8)), .jcc .b .loop, .jmp .done]
/-- After the first 32 bytes of the match. -/
def afterI (e : Bool) : L := if e then [.i (.cmp .q .r12 (.i 33)), .jcc .e .long, .jmp .next] else nextI

/-- After a match of `n` bytes, `q` of them written. `mb` is the memory from before, but for the word that says that a match is refused. -/
structure Mid (W : World) (A : Adrs) (N k : Nat) (p : Pos) (r n q : Nat) (b : Prop) (mb : Nat → Byte) (s : St) : Prop where
  R : Regs W A N k p s
  r12 : s.r12 = n
  P : Agb b mb s.m (spec mb (W.lo + p.len) r) (W.lo + p.len) W.hi (W.lo + p.len + q)

set_option hygiene false in
/-- Two loads of 32 bytes from `r` back, and their stores. -/
macro "copy64" : tactic => `(tactic|
  (iterate 2
    x1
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

theorem longloop_ok {k r n : Nat} {p : Pos} {mb : Nat → Byte} (E : Env W A N F) (h2 : p.len + n ≤ F.len) (hr : 0 < r ∧ r ≤ p.len)
    (g : ∀ u, Mid W A N k p r n n (32 ≤ r) mb u → Run (code f d true) W Q (code f d true .next) u) :
    ∀ (x q : Nat) (s : St), s.r13 = x → 0 < x → Mid W A N k p r n q (32 ≤ r) mb s → 32 ≤ q → q + x = n → s.r14 = p.len + q - r → s.r15 = p.len + q →
      Run (code f d true) W Q (code f d true .longloop) s := by
  intro x
  induction x using Nat.strongRecOn with
  | _ x ih =>
  intro q s h13 h0 L h32 hx h14 h15
  obtain ⟨⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt⟩, r12, hP⟩ := L
  have top := E.top; have room := E.room
  rw [show code f d true .longloop = code false false true .longloop by cases f <;> cases d <;> rfl]
  uc
  copy64
  xs; xj h
  · refine ih (x - 64) (by omega) (q + 64) _ ?_ (by omega) ⟨⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt⟩, r12, hP.to (by omega)⟩ (by omega) (by omega) ?_ ?_ <;>
      dsimp only <;> omega
  · exact .jmp (g _ ⟨⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt⟩, r12, hP.to (by omega)⟩)

/-- Where the rest of a long match begins. -/
def longl (f : Bool) : Lab := if f then .long else .longok
theorem longok_ok {k r : Nat} {p : Pos} {mb : Nat → Byte} (E : Env W A N F) (H : A.Has m0 c) (h2 : p.len + (33 + (c.esc p.esc).toNat) ≤ F.len) (h3 : p.esc < F.esc)
    (k1 : Kept W m0 mb) (hr : 0 < r ∧ r ≤ p.len)
    (g : ∀ u, Mid W A N k { p with esc := p.esc + 1 } r (33 + (c.esc p.esc).toNat) (33 + (c.esc p.esc).toNat) (32 ≤ r) mb u → Run (code f d true) W Q (code f d true .next) u)
    (s : St) (R : Regs W A N k p s) (h14 : s.r14 = p.len - r)
    (hP : Agb (32 ≤ r) mb s.m (spec mb (W.lo + p.len) r) (W.lo + p.len) W.hi (W.lo + p.len + 32)) : Run (code f d true) W Q (code f d true (longl f)) s := by
  obtain ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt⟩ := R
  have top := E.top; have room := E.room
  have ge := E.esc (A.esc + p.esc) 1 (by omega) (by omega)
  have be := E.bnd ge (by decide)
  have b1 := (c.esc p.esc).isLt
  rw [show code f d true (longl f) = code false false true .longok by cases f <;> cases d <;> rfl]
  uc
  x1
  xr (by rw [rt]; exact ge)
  rw [show s.rt = _ from rt, E.le (k1.trans (hP.1.kept (by omega) (Nat.le_refl _))) ge, le_one, H.esc]
  generalize (c.esc p.esc).toNat = b at *
  iterate 5 x1
  copy64
  xs; xj h
  · exact g _ ⟨⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, by dsimp only; omega⟩, by dsimp only; omega, hP.to (by dsimp only; omega)⟩
  · xs
    refine .jmp (longloop_ok (n := 33 + b) (p := { p with esc := p.esc + 1 }) E h2 hr g (b - 63) 96 _ rfl (by omega)
      ⟨⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, by dsimp only; omega⟩, by dsimp only; omega, hP.to (by dsimp only; omega)⟩ (by omega) (by omega) ?_ ?_) <;> dsimp only <;> omega

theorem next_ok {k r n : Nat} {p q : Pos} {mb m1 : Nat → Byte} (E : Env W A N F) (lt : k < N)
    (hq : { q with len := q.len + n } = p) (h2 : q.len + n ≤ F.len)
    (h1 : Kept W m1 mb) (hbad : Bad n r → bad W mb = 1) (hok : ¬ Bad n r → mb = m1) (hn : ¬ Bad n r → n ≤ 32 ∨ 32 ≤ r) (b : Prop) (hbb : b ↔ (n ≤ 32 ∨ 32 ≤ r))
    (g : ∀ v, Regs W A N (k + 1) p v → Matd W (W.lo + q.len) n r m1 v.m → Run (code f d e) W Q (code f d e (if k + 1 < N then .loop else .done)) v)
    (s : St) (M : Mid W A N k q r n n b mb s) : Run (code f d e) W Q nextI s := by
  obtain ⟨⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt⟩, r12, hP⟩ := M
  have top := E.top; have room := E.room
  have bt := E.bnd (E.tok (A.tok + k) 64 (by omega) (by omega)) (by decide)
  have G : ∀ v, Regs W A N (k + 1) p v → v.m = s.m → Run (code f d e) W Q (code f d e (if k + 1 < N then .loop else .done)) v := fun v R' em => by
    refine g v R' (em ▸ ⟨h1.trans (hP.1.kept (by omega) (Nat.le_refl _)), fun x => (E.bad hP.1 (by omega) (Nat.le_refl _)).trans (hbad x),
      fun x => (E.bad hP.1 (by omega) (Nat.le_refl _)).trans (by rw [hok x]), fun x i a l => ?_⟩)
    have := (hP.2 (hbb.2 (hn x))).low (x := i) (by omega)
    rw [this, hok x]
  subst hq
  unfold nextI
  have e8 : s.r8 = A.tok + N := r8
  xs; xj h
  · rw [ite_eq_left (show k + 1 < N by omega)] at G
    exact G _ ⟨ax, cx, by dsimp only; omega, bx, si, di, r8, r9, by dsimp only; omega, r11, rt⟩ rfl
  · rw [ite_eq_right (show ¬ k + 1 < N by omega)] at G
    exact .jmp (G _ ⟨ax, cx, by dsimp only; omega, bx, si, di, r8, r9, by dsimp only; omega, r11, rt⟩ rfl)

/-- The first 32 bytes are copied: what is left is the rest of a long match. -/
theorem after_ok {k t r bit : Nat} {p : Pos} {m1 : Nat → Byte} (E : Env W A N F) (H : A.Has m0 c) (C : Cur c N F k p) (ht : (c.tok k).toNat = t) (G : Args W A N f bit)
    (hr : 0 < r ∧ r ≤ (offd c t p).len) (hf : f = true → 32 < (matchLen c t p).1 → 32 ≤ r) (ne : e = false → t / 4 ≠ 33) (k1 : Kept W m0 m1)
    (g : ∀ v, Regs W A N (k + 1) (adv c t p) v → Matd W (W.lo + (offd c t p).len) (matchLen c t p).1 r m1 v.m →
      Run (code f d e) W Q (code f d e (if k + 1 < N then .loop else .done)) v)
    (s : St) (R : Regs W A N k (offd c t p) s) (r12 : s.r12 = t / 4) (r14 : s.r14 = (offd c t p).len - r)
    (hP : Ag m1 s.m (spec m1 (W.lo + (offd c t p).len) r) (W.lo + (offd c t p).len) W.hi (W.lo + (offd c t p).len + min (t / 4) 32)) :
    Run (code f d e) W Q (afterI e) s := by
  have t135 := C.good.tok; rw [ht] at t135
  have l4 := C.le.len; have l5 := C.le.esc; simp only [adv, ht] at l4 l5
  have hP0 : ∀ q, q ≤ W.lo + (offd c t p).len + min (t / 4) 32 → ∀ b, Agb b m1 s.m (spec m1 (W.lo + (offd c t p).len) r) (W.lo + (offd c t p).len) W.hi q :=
    fun q hq b => ⟨hP.to (by omega), fun _ => hP.to hq⟩
  have short : t / 4 ≠ 33 → ∀ u, Regs W A N k (offd c t p) u → u.r12 = t / 4 → u.m = s.m → Run (code f d e) W Q nextI u := by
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
          Run (code f d true) W Q (code f d true (longl f)) u := by
        intro mb u R' h14 kb b1 b2 P'
        refine longok_ok E H l4 (show (litLen c t p).2 < F.esc by omega) (k1.trans kb) hr (fun v M => ?_) u R' h14 P'
        rw [show code f d true .next = nextI by cases f <;> cases d <;> rfl]
        refine next_ok (r := r) (q := { offd c t p with esc := (offd c t p).esc + 1 }) (mb := mb) (m1 := m1) (n := 33 + (c.esc (offd c t p).esc).toNat) E C.lt (p := adv c t p)
          (by simp only [offd, litd, adv, e1]) l4 kb b1 b2 (fun x => ?_) (32 ≤ r) (by omega) g v M
        simp only [Bad] at x; omega
      have o32 : W.lo + (offd c t p).len + 32 ≤ W.lo + (offd c t p).len + min (t / 4) 32 := by omega
      have ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt⟩ := R
      have e14 : s.r14 + r = s.r10 := by rw [show s.r10 = (offd c t p).len from r10, r14]; exact Nat.sub_add_cancel hr.2
      cases f with
      | true =>
        exact fin m1 _ ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt⟩ r14 (fun _ _ _ => rfl) (fun x => by simp only [Bad] at x; have := hf rfl (by omega); omega) (fun _ => rfl) (hP0 _ o32 _)
      | false =>
        have r48 : s.r10 < 281474976710656 := by
          have l4' : (offd c t p).len + (33 + (c.esc (offd c t p).esc).toNat) ≤ F.len := l4
          rw [show s.r10 = (offd c t p).len from r10]; have := E.top; have := E.room; omega
        have top := E.top; have room := E.room; have st := E.st
        rw [show code false d true .long = code false false true .long by cases d <;> rfl]
        uc
        xs; xj h'
        · exact fin m1 _ ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt⟩ r14 (fun _ _ _ => rfl) (fun x => by simp only [Bad] at x; omega) (fun _ => rfl) (hP0 _ o32 _)
        · have a8 : W.args 8 = W.tlo := G.st
          have ap := E.apart
          x1
          rw [a8]
          x1
          refine .jmp (fin (put m1 (W.tlo + 24) 8 (byteOf 1)) _ ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt⟩ r14 ?_ (fun _ => le_put) (fun x => absurd (.inl ⟨by omega, by omega⟩) x) ⟨?_, fun x => by omega⟩)
          · intro i _ x; simp only [put]; rw [ite_eq_right (by omega)]
          · refine ⟨fun _ _ _ => by omega, fun i hi => ?_⟩
            simp only [put]; split
            · rfl
            · exact hP.same i hi
    · refine .jmp ?_
      rw [show code f d true .next = nextI by cases f <;> cases d <;> rfl]
      have ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt⟩ := R
      exact short (by omega) _ ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt⟩ r12 rfl
end Minlz.Simd.AMD64
