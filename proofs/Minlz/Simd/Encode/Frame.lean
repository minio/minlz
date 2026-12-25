import Minlz.Simd.Encode.Tables
/-! Where a call begins and ends: `simdStreams` in memory, its fields into registers, and back. -/
namespace Minlz.SimdEnc
open Minlz.Asm
open Minlz.Simd (Streams Match Answer)
open Minlz.Encode (at')
set_option maxHeartbeats 4000000
-- One proof at a time: together they need more than 6 GB of memory.
set_option Elab.async false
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
  ∃ z A B, Held W t.m z ∧ Mm W src H w N t.m B z ∧ Room W src z ∧ (z.nacc < 32 ∧ z.acc < 2 ^ z.nacc) ∧ (0 < z.rep ∧ z.rep ≤ max z.pos 1) ∧ Simd.Call.Right src z0 z A ∧ Told W t.m t.rt A ∧
    (A.code ≠ 0 → B ≤ max (A.next z) 1) ∧ A.site ≤ 1 ∧ (A.site = 1 → 2 ≤ A.next z)
theorem le_put_ne {m : Nat → Byte} {x k y n : Nat} {f : Nat → Byte} (h : y + n ≤ x ∨ x + k ≤ y) : Asm.le (Asm.put m x k f) y n = Asm.le m y n :=
  Asm.le_congr fun j hj => put_same (by omega)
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
/-- All fields, once they are stored. -/
theorem ret_done {A : Answer} (E : Env W src H w N) (s : St) (mm : Mm W src H w N s.m B z) (G : Regs W z s) (room : Room W src z) (acc : z.nacc < 32 ∧ z.acc < 2 ^ z.nacc)
    (ov : s.g 4 = Mtch.bit z.overlap) (f1 : s.f1 = z.pos) (f2 : (s.f2 + z.rep) % W64 = W.slo + 1 ∧ s.f2 < W64) (rep : 0 < z.rep ∧ z.rep ≤ max z.pos 1) (K : Simd.Call.Right src z0 z A) (T : Told W s.m s.rt A)
    (hB : A.code ≠ 0 → B ≤ max (A.next z) 1) (hs : A.site ≤ 1) (hs1 : A.site = 1 → 2 ≤ A.next z)
    {t : St} (h1 : t.rt = s.rt) (h2 : t.m = Asm.put (Asm.put (Asm.put (Asm.put (Asm.put (Asm.put (Asm.put (Asm.put (Asm.put (Asm.put s.m (W.lo) 8 (byteOf z.nTok))
      (W.lo + 8) 8 (byteOf z.nLL)) (W.lo + 16) 8 (byteOf z.nSym)) (W.lo + 32) 8 (byteOf z.nRaw)) (W.lo + 56) 8 (byteOf z.acc)) (W.lo + 48) 8 (byteOf z.nacc)) (W.lo + 64) 8 (byteOf z.pos))
      (W.lo + 72) 8 (byteOf z.rep)) (W.lo + 40) 8 (byteOf z.nLits)) (W.lo + 104) 1 (byteOf (Mtch.bit z.overlap))) : Post W src H w N z0 t := by
  have ⟨e1, e2, e3, e4, e5, e6, e7, e8, e9, e10, e11, e12, e13, e14, er, a1, a2, _⟩ := E
  have ⟨g1, g2, g3, g4, g5, g6, g7⟩ := G
  have ⟨r1, r2, r3, r4, r5, r6, r7⟩ := room
  have hp : Asm.le s.m (W.lo + 80) 8 = W.xlo := by rw [← e7]; exact Asm.le_congr fun j hj => mm.hdr (80 + j) (by omega) (by omega) ▸ by rw [Nat.add_assoc]
  have bl := bit_lt (b := z.overlap)
  have a31 : z.acc < 2147483648 := by
    have := Nat.pow_le_pow_right (show 2 > 0 by decide) (show z.nacc ≤ 31 by omega); simp only [Nat.reducePow] at this; omega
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
/-- That code `c` stores all fields and returns. It has no jumps, so whose code is around it does not matter. -/
def Stores (c : List (Ln SimdEnc.Lab)) : Prop :=
  ∀ (code' : SimdEnc.Lab → List (Ln SimdEnc.Lab)) (Q : St → Prop) {W : World} {src : Bytes} {H : Nat → Byte} {w N : Nat} {z : Streams} (_ : Env W src H w N) (s : St) (_ : Regs W z s) (_ : Room W src z)
    (_ : z.nacc < 32 ∧ z.acc < 2 ^ z.nacc) (_ : s.g 4 = Mtch.bit z.overlap) (_ : s.f1 = z.pos) (_ : (s.f2 + z.rep) % W64 = W.slo + 1 ∧ s.f2 < W64) (_ : 0 < z.rep ∧ z.rep ≤ max z.pos 1)
    (_ : Asm.le s.m (W.lo + 80) 8 = W.xlo)
    (_ : ∀ t : St, t.rt = s.rt → t.m = Asm.put (Asm.put (Asm.put (Asm.put (Asm.put (Asm.put (Asm.put (Asm.put (Asm.put (Asm.put s.m (W.lo) 8 (byteOf z.nTok))
      (W.lo + 8) 8 (byteOf z.nLL)) (W.lo + 16) 8 (byteOf z.nSym)) (W.lo + 32) 8 (byteOf z.nRaw)) (W.lo + 56) 8 (byteOf z.acc)) (W.lo + 48) 8 (byteOf z.nacc)) (W.lo + 64) 8 (byteOf z.pos))
      (W.lo + 72) 8 (byteOf z.rep)) (W.lo + 40) 8 (byteOf z.nLits)) (W.lo + 104) 1 (byteOf (Mtch.bit z.overlap)) → Q t), Run code' W Q c s
set_option hygiene false in
macro "stores" : tactic => `(tactic|
  (intro code' Q W src H w N z E s G room acc ov f1 f2 rep hp done
   have ⟨e1, e2, e3, e4, e5, e6, e7, e8, e9, e10, e11, e12, e13, e14, er, a1, a2, _⟩ := E
   have ⟨g1, g2, g3, g4, g5, g6, g7⟩ := G
   have ⟨r1, r2, r3, r4, r5, r6, r7⟩ := room
   have bl := bit_lt (b := z.overlap)
   have a31 : z.acc < 2147483648 := by
     have := Nat.pow_le_pow_right (show 2 > 0 by decide) (show z.nacc ≤ 31 by omega); simp only [Nat.reducePow] at this; omega
   clear acc
   uc; zs
   simp (disch := omega) only [a1, a2, le_put_ne, hp]
   nw; zs
   refine .ret (done _ rfl ?_)
   dsimp only
   refine put_congr (put_congr (put_congr (put_congr (put_congr (put_congr (put_congr (put_congr (put_congr (put_congr rfl ?_ ?_) ?_ ?_) ?_ ?_) ?_ ?_) ?_ ?_) ?_ ?_) ?_ ?_) ?_ ?_) ?_ ?_) ?_ ?_ <;> omega))
end Minlz.SimdEnc
