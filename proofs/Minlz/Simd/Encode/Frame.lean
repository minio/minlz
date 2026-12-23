import Minlz.Simd.Encode.Tables
/-! Where a call begins and ends: `simdStreams` in memory, its fields into registers, and back. -/
namespace Minlz.SimdEnc
open Minlz.Asm
open Minlz.Simd (Streams Match Answer)
open Minlz.Encode (at')
set_option maxHeartbeats 4000000
variable {l : L} {v : V} {a : Arch} {c : C} {W : World} {src : Bytes} {H : Nat → Byte} {w N B : Nat} {z z0 : Streams}

/-- The fields of the struct. Its arrays are in `Mm`. -/
structure Held (W : World) (m : Nat → Byte) (z : Streams) : Prop where
  tok : Asm.le m W.lo 8 = z.nTok
  ll : Asm.le m (W.lo + 8) 8 = z.nLL
  sym : Asm.le m (W.lo + 16) 8 = z.nSym
  raw : Asm.le m (W.lo + 32) 8 = z.nRaw
  lits : Asm.le m (W.lo + 40) 8 = z.nLits
  nacc : Asm.le m (W.lo + 48) 8 = z.nacc
  acc : Asm.le m (W.lo + 56) 8 = z.acc
  pos : Asm.le m (W.lo + 64) 8 = z.pos
  rep : Asm.le m (W.lo + 72) 8 = z.rep
  ov : Asm.le m (W.lo + 104) 1 = Mtch.bit z.overlap
/-- What a call leaves for Go code besides the streams. -/
structure Told (W : World) (m : Nat → Byte) (r : Nat) (A : Answer) : Prop where
  code : r = A.code
  site : Asm.le m (W.lo + 295024) 8 = A.site
  base : 2 ≤ A.code → Asm.le m (W.lo + 295032) 8 = A.base ∧ Asm.le m (W.lo + 295040) 8 = A.len
  off : A.code = 2 → Asm.le m (W.lo + 295048) 8 = A.off
/-- Where the next call goes on, once Go code has done what it was told. -/
def _root_.Minlz.Simd.Answer.next (A : Answer) (z : Streams) : Nat := if 2 ≤ A.code then A.base + A.len else z.pos
/-- The end of a call. -/
def Post (W : World) (src : Bytes) (H : Nat → Byte) (w N : Nat) (z0 : Streams) (t : St) : Prop :=
  ∃ z A B, Held W t.m z ∧ Mm W src H w N t.m B z ∧ Room src z ∧ (z.nacc < 32 ∧ z.acc < 2 ^ z.nacc) ∧ (0 < z.rep ∧ z.rep ≤ max z.pos 1) ∧ Simd.Call.Right src z0 z A ∧ Told W t.m t.rt A ∧
    (A.code ≠ 0 → B ≤ max (A.next z) 1) ∧ A.site ≤ 1 ∧ (A.site = 1 → 2 ≤ A.next z)
theorem le_put_ne {m : Nat → Byte} {x k y n : Nat} {f : Nat → Byte} (h : y + n ≤ x ∨ x + k ≤ y) : Asm.le (Asm.put m x k f) y n = Asm.le m y n :=
  Encode.le_congr fun j hj => put_same (by omega)
theorem le_put_eq {m : Nat → Byte} {x v : Nat} (h : v < W64) : Asm.le (Asm.put m x 8 (byteOf v)) x 8 = v := by
  rw [Encode.le_num (v := v) fun j hj => put_at hj]; exact Nat.mod_eq_of_lt h
theorem le_put_1 {m : Nat → Byte} {x v : Nat} (h : v < 256) : Asm.le (Asm.put m x 1 (byteOf v)) x 1 = v := by
  rw [Encode.le_num (v := v) fun j hj => put_at hj]; exact Nat.mod_eq_of_lt h
theorem put_congr {m m' : Nat → Byte} {x x' k v v' : Nat} (h : m = m') (hx : x = x') (hv : v = v') : Asm.put m x k (byteOf v) = Asm.put m' x' k (byteOf v') := by subst h hx hv; rfl
theorem bit_lt {b : Bool} : Mtch.bit b < 2 := by cases b <;> decide

section
variable {Lab : Type} {code : Lab → List (Ln Lab)} {Q : St → Prop} {cs : List (Ln Lab)} {s : St} {d n : R}
/-- A constant less. Lean's kernel would count down from it if it were in the state. -/
theorem _root_.Minlz.Asm.Run.subk {k : Nat} (h : k ≤ s.get n) (h' : s.get n < W64) (g : ∀ v z c, v = s.get n - k → Run code W Q cs ((s.set d v).fl z c)) : Run code W Q (.i (.subs d n (.i k)) :: cs) s :=
  .i trivial (g _ _ _ (sub_nw h' h))
theorem _root_.Minlz.Asm.Run.subk' {k : Nat} (h : k ≤ s.get n) (h' : s.get n < W64) (g : ∀ v z c, v = s.get n - k → Run code W Q cs ((s.set d v).fl z c)) : Run code W Q (.i (.sub d n (.i k)) :: cs) s :=
  .i trivial (g _ _ _ (sub_nw h' h))
end
macro "zs" : tactic => `(tactic| repeat first
  | ((first | refine Run.subk ?_ ?_ fun v _ _ hv => ?_ | refine Run.subk' ?_ ?_ fun v _ _ hv => ?_)
     · (dsimp only [St.get]; (try gs); omega)
     · (dsimp only [St.get]; (try gs); omega)
     dsimp only [St.get] at hv; (try simp only [Fin.isValue, Fin.reduceEq, reduceIte] at hv)
     dsimp only [St.set, St.get, St.fl]; (try gs))
  | y1)
/-- The block that stores all fields and returns. The encoders have three forms of it, and it has no jumps, so whose code is around it does not matter. -/
theorem ret_block {A : Answer} {code' : Lab → List (Ln Lab)} {c : List (Ln Lab)} (hc : c = code .fast .w4 .amd64 .return ∨ c = code .fast .w4 .arm64 .return ∨ c = code .mid .w4 .arm64 .return) (E : Env W src H w N) (s : St) (mm : Mm W src H w N s.m B z) (G : Regs W z s) (room : Room src z) (acc : z.nacc < 32 ∧ z.acc < 2 ^ z.nacc)
    (ov : s.g 4 = Mtch.bit z.overlap) (f1 : s.f1 = z.pos) (f2 : (s.f2 + z.rep) % W64 = W.slo + 1 ∧ s.f2 < W64) (rep : 0 < z.rep ∧ z.rep ≤ max z.pos 1) (K : Simd.Call.Right src z0 z A) (T : Told W s.m s.rt A)
    (hB : A.code ≠ 0 → B ≤ max (A.next z) 1) (hs : A.site ≤ 1) (hs1 : A.site = 1 → 2 ≤ A.next z) :
    Run code' W (Post W src H w N z0) c s := by
  have ⟨e1, e2, e3, e4, e5, e6, e7, e8, e9, e10, e11, e12, e13, e14, a1, a2, _⟩ := E
  have ⟨g1, g2, g3, g4, g5, g6, g7⟩ := G
  have ⟨r1, r2, r3, r4, r5, r6, r7⟩ := room
  have hp : Asm.le s.m (W.lo + 80) 8 = W.xlo := by rw [← e7]; exact Encode.le_congr fun j hj => mm.hdr (80 + j) (by omega) (by omega) ▸ by rw [Nat.add_assoc]
  have bl := bit_lt (b := z.overlap)
  have a31 : z.acc < 2147483648 := by
    have := Nat.pow_le_pow_right (show 2 > 0 by decide) (show z.nacc ≤ 31 by omega); simp only [Nat.reducePow] at this; omega
  have done : ∀ t : St, t.rt = s.rt → t.m = Asm.put (Asm.put (Asm.put (Asm.put (Asm.put (Asm.put (Asm.put (Asm.put (Asm.put (Asm.put s.m (W.lo) 8 (byteOf z.nTok))
      (W.lo + 8) 8 (byteOf z.nLL)) (W.lo + 16) 8 (byteOf z.nSym)) (W.lo + 32) 8 (byteOf z.nRaw)) (W.lo + 56) 8 (byteOf z.acc)) (W.lo + 48) 8 (byteOf z.nacc)) (W.lo + 64) 8 (byteOf z.pos))
      (W.lo + 72) 8 (byteOf z.rep)) (W.lo + 40) 8 (byteOf z.nLits)) (W.lo + 104) 1 (byteOf (Mtch.bit z.overlap)) → Post W src H w N z0 t := by
    intro t h1 h2
    unfold Post; rw [h1, h2]
    have F : ∀ m x k f, Mm W src H w N m B z → ((W.lo ≤ x ∧ x + k ≤ W.lo + 24) ∨ (W.lo + 32 ≤ x ∧ x + k ≤ W.lo + 80) ∨ (x = W.lo + 104 ∧ k = 1)) → Mm W src H w N (Asm.put m x k f) B z :=
      fun m x k f h i => h.put E (by unfold Free; omega)
    refine ⟨z, A, B, ?_, ?_, room, acc, rep, K, ?_, hB, hs, hs1⟩
    · constructor <;> (repeat first | rw [le_put_eq (by omega)] | rw [le_put_1 (by omega)] | rw [le_put_ne (by omega)])
    · refine F _ _ _ _ (F _ _ _ _ (F _ _ _ _ (F _ _ _ _ (F _ _ _ _ (F _ _ _ _ (F _ _ _ _ (F _ _ _ _ (F _ _ _ _ (F _ _ _ _ mm ?_) ?_) ?_) ?_) ?_) ?_) ?_) ?_) ?_) ?_ <;> omega
    · obtain ⟨t1, t2, t3, t4⟩ := T
      refine ⟨t1, ?_, fun h => ?_, fun h => ?_⟩
      · repeat rw [le_put_ne (by omega)]
        exact t2
      · have := t3 h
        constructor
        · repeat rw [le_put_ne (by omega)]
          exact this.1
        · repeat rw [le_put_ne (by omega)]
          exact this.2
      · repeat rw [le_put_ne (by omega)]
        exact t4 h
  clear hB hs hs1 K T mm acc
  rcases hc with rfl | rfl | rfl <;>
  · uc; zs
    simp (disch := omega) only [a1, a2, le_put_ne, hp]
    nw; zs
    refine .ret (done _ rfl ?_)
    dsimp only
    refine put_congr (put_congr (put_congr (put_congr (put_congr (put_congr (put_congr (put_congr (put_congr (put_congr rfl ?_ ?_) ?_ ?_) ?_ ?_) ?_ ?_) ?_ ?_) ?_ ?_) ?_ ?_) ?_ ?_) ?_ ?_) ?_ ?_ <;> omega
theorem ret_ok {A : Answer} (E : Env W src H w N) (s : St) (mm : Mm W src H w N s.m B z) (G : Regs W z s) (room : Room src z) (acc : z.nacc < 32 ∧ z.acc < 2 ^ z.nacc)
    (ov : s.g 4 = Mtch.bit z.overlap) (f1 : s.f1 = z.pos) (f2 : (s.f2 + z.rep) % W64 = W.slo + 1 ∧ s.f2 < W64) (rep : 0 < z.rep ∧ z.rep ≤ max z.pos 1) (K : Simd.Call.Right src z0 z A) (T : Told W s.m s.rt A)
    (hB : A.code ≠ 0 → B ≤ max (A.next z) 1) (hs : A.site ≤ 1) (hs1 : A.site = 1 → 2 ≤ A.next z) :
    Run (code l v a) W (Post W src H w N z0) (code l v a .return) s :=
  ret_block (by cases l <;> cases v <;> cases a <;> first | exact .inl rfl | exact .inr (.inl rfl) | exact .inr (.inr rfl)) E s mm G room acc ov f1 f2 rep K T hB hs hs1

/-! ### The ways to end a call -/
set_option hygiene false in
/-- What memory and the registers have once the answer is stored. -/
macro "left" A:term : tactic => `(tactic|
  (refine .jmp (ret_ok E _ (z := z) (B := B) (A := $A) ?_ (by regs_of C.G) C.room C.acc (by exact C.ov) (by exact C.f1) (by exact C.f2) C.rep ⟨K.codes, ⟨K.pos, K.tok, C.room.tok⟩, ?_⟩ ⟨?_, ?_, fun h => ⟨?_, ?_⟩, fun h => ?_⟩ ?_ ?_ ?_)
   · repeat first | exact C.mm | refine Mm.put E ?_ (by unfold Free; omega)))
set_option hygiene false in
macro "stored" : tactic => `(tactic| (dsimp only; (try simp only [a1]); repeat first | rw [le_put_eq (by omega)] | rw [le_put_ne (by omega)]))
/-- The source ends. -/
theorem done_ok (E : Env W src H w N) (s : St) (C : Core W src H w N B z s) (K : Keeps src z0 z) : Run (code l v a) W (Post W src H w N z0) (code l v a .done) s := by
  core E, C
  have e2 := E.st; have a1 := E.args.1
  cases l <;> cases v <;> cases a <;>
  · uc; ys
    left (⟨0, 0, 0, 0, 0⟩)
    · trivial
    · rfl
    · stored
    · cases h
    · cases h
    · cases h
    · exact fun h => absurd rfl h
    · decide
    · intro h; cases h
/-- Where the next call goes on. -/
@[reducible] def site : L → C → Nat | .better, _ => 0 | _, .rep => 0 | _, _ => 1
/-- The chunk is full. -/
theorem full_ok (h : Here l c) (E : Env W src H w N) (s : St) (C : Core W src H w N B z s) (K : Keeps src z0 z) (full : z.nTok = 32768) (hB : B ≤ z.pos) (h2 : 2 ≤ z.pos) :
    Run (code l v a) W (Post W src H w N z0) (code l v a (Mtch.to l c .x1)) s := by
  core E, C
  have e2 := E.st; have a1 := E.args.1
  obtain ⟨n, hn⟩ : ∃ n, n = site l c := ⟨_, rfl⟩
  cases l <;> cases c <;> first | exact h.elim | (cases a <;> cases v)
  all_goals
    uc; ys
    left (⟨1, n, 0, 0, 0⟩)
    · exact full
    · rfl
    · subst hn; stored
    · subst hn; exact absurd h (by decide)
    · subst hn; exact absurd h (by decide)
    · cases h
    · intro _; exact Nat.le_trans hB (Nat.le_max_left _ _)
    · subst hn; decide
    · intro _; exact h2
/-- An operation that is left to Go code. -/
theorem slow_ok (h : Here l c) (E : Env W src H w N) (s : St) (C : Core W src H w N B z s) (K : Keeps src z0 z) (l1 : z.pos ≤ s.cx)
    (m : Match src s.cx (s.bx - s.cx) (match c with | .rep => z.rep | _ => s.r8)) (hB : B ≤ s.bx) (h2 : 2 ≤ s.bx) :
    Run (code l v a) W (Post W src H w N z0) (code l v a (Fits.to l c .x1)) s := by
  core E, C
  have e2 := E.st; have a1 := E.args.1
  obtain ⟨n, hn⟩ : ∃ n, n = site l c := ⟨_, rfl⟩
  obtain ⟨k, hk⟩ : ∃ k, k = (match c with | .rep => 3 | _ => 2) := ⟨_, rfl⟩
  have m1 := m.le; have m2 := m.back; have m3 := m.pos
  cases l <;> cases c <;> first | exact h.elim | (cases a <;> cases v)
  all_goals
    dsimp only at m1 m2 m3
    uc; ys
    left (⟨k, n, s.cx, s.bx - s.cx, s.r8⟩)
    · subst hk; exact ⟨l1, m⟩
    · exact hk.symm
    · subst hn; stored
    · stored
    · stored
    · first | (stored; done) | (subst hk; cases h)
    · intro _; simp only [Simd.Answer.next]; rw [ite_eq_left (by subst hk; dsimp only; omega)]; omega
    · subst hn; first | (dsimp only; done) | (dsimp only; decide)
    · intro _; simp only [Simd.Answer.next]; rw [ite_eq_left (by subst hk; dsimp only; omega)]; omega
end Minlz.SimdEnc
