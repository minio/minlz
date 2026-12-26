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
/-- The phrase book of a call, which is empty if there is none. -/
def _root_.Minlz.Asm.World.book (W : World) : Simd.Ent.Book := match W.bks with | some K :: _ => K | _ => fun _ => []
/-- What has been added since the call began with `z0`. A level with a phrase book has the count of entries in `g`: it goes on from the one in the struct. -/
def Since (l : L) (W : World) (src : Bytes) (H : Nat → Byte) (z0 z : Streams) (g : Nat) : Prop :=
  ∃ n, Simd.Ent.Kept W.book src z0 z n ∧ (l.book = true → g = (Asm.le H 295056 8 + n) % W64 ∧ W.lo + 295064 ≤ W.hi) ∧ (l.book = false → n = 0)
theorem Since.rfl {g : Nat} (h : l.book = true → g = Asm.le H 295056 8 ∧ W.lo + 295064 ≤ W.hi) : Since l W src H z z g :=
  ⟨0, .rfl, fun b => ⟨by rw [(h b).1, Nat.add_zero, Nat.mod_eq_of_lt (Nat.lt_of_lt_of_eq (le_lt _ _ 8) (by decide))], (h b).2⟩, fun _ => Eq.refl _⟩
theorem Since.pos {g : Nat} (h : Since l W src H z0 z g) : z0.pos ≤ z.pos := by obtain ⟨_, k, _⟩ := h; exact k.grow.le.len
/-- Operations without an entry. -/
theorem Since.add {g g' : Nat} {z' : Streams} (h : Since l W src H z0 z g) (k : Keeps src z z') (le : z.pos ≤ src.length) (bits : z.nacc < 32 ∧ z.acc < 2 ^ z.nacc) (rep : 0 < z.rep) (e : g' = g) :
    Since l W src H z0 z' g' := by
  obtain ⟨n, k1, c, d⟩ := h
  subst e
  exact ⟨n, k1.trans (Simd.Ent.Kept.of k.codes k.grow le bits rep), c, d⟩
/-- One that copies an entry. -/
theorem Since.ent {g g' : Nat} {z' : Streams} (h : Since l W src H z0 z g) (b : l.book = true) (k : Simd.Ent.Kept W.book src z z' 1) (e : g' = (g + 1) % W64) : Since l W src H z0 z' g' := by
  obtain ⟨n, k1, c, _⟩ := h
  exact ⟨n + 1, k1.trans k, fun b => ⟨by have := (c b).1; omega, (c b).2⟩, fun x => by rw [b] at x; cases x⟩
/-- What the answer of a call means. -/
def Says (l : L) (W : World) (src : Bytes) (z : Streams) (A : Answer) : Prop :=
  A.Ok src z ∨ (l.book = true ∧ A.code = 4 ∧ z.nTok < 32768 ∧ A.off < 65535 ∧ z.pos ≤ A.base ∧ 0 < A.len ∧ A.base + A.len ≤ src.length ∧ W.book A.off = (src.drop A.base).take A.len)
/-- What a call leaves for Go code besides the streams. -/
structure Told (W : World) (m : Nat → Byte) (r : Nat) (A : Answer) : Prop where
  code : r = A.code
  site : Asm.le m (W.lo + 295024) 8 = A.site
  base : 2 ≤ A.code → Asm.le m (W.lo + 295032) 8 = A.base ∧ Asm.le m (W.lo + 295040) 8 = A.len
  off : A.code = 2 ∨ A.code = 4 → Asm.le m (W.lo + 295048) 8 = A.off
/-- Where the next call goes on, once Go code has done what it was told. -/
def _root_.Minlz.Simd.Answer.next (A : Answer) (z : Streams) : Nat := if 2 ≤ A.code then A.base + A.len else z.pos
/-- The end of a call. -/
def Post (l : L) (W : World) (src : Bytes) (H : Nat → Byte) (w N : Nat) (z0 : Streams) (t : St) : Prop :=
  ∃ z A B, Held W t.m z ∧ Mm W src H w N t.m B z ∧ Room W src z ∧ (z.nacc < 32 ∧ z.acc < 2 ^ z.nacc) ∧ (0 < z.rep ∧ z.rep ≤ max z.pos 1) ∧
    (Since l W src H z0 z (Asm.le t.m (W.lo + 295056) 8) ∧ Says l W src z A) ∧ Told W t.m t.rt A ∧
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
/-- Memory with all fields of the struct stored. Those with a phrase book, `b`, also store the count of entries, `g`. -/
@[reducible] def written (b : Bool) (W : World) (z : Streams) (g : Nat) (m : Nat → Byte) : Nat → Byte :=
  let m := Asm.put (Asm.put (Asm.put (Asm.put (Asm.put (Asm.put (Asm.put m (W.lo) 8 (byteOf z.nTok))
    (W.lo + 8) 8 (byteOf z.nLL)) (W.lo + 16) 8 (byteOf z.nSym)) (W.lo + 32) 8 (byteOf z.nRaw)) (W.lo + 56) 8 (byteOf z.acc)) (W.lo + 48) 8 (byteOf z.nacc)) (W.lo + 64) 8 (byteOf z.pos)
  Asm.put (Asm.put (Asm.put (cond b (Asm.put m (W.lo + 295056) 8 (byteOf g)) m) (W.lo + 72) 8 (byteOf z.rep)) (W.lo + 40) 8 (byteOf z.nLits)) (W.lo + 104) 1 (byteOf (Mtch.bit z.overlap))
/-- All fields, once they are stored. -/
theorem ret_done {A : Answer} (E : Env W src H w N) (s : St) (mm : Mm W src H w N s.m B z) (G : Regs W z s) (room : Room W src z) (acc : z.nacc < 32 ∧ z.acc < 2 ^ z.nacc)
    (ov : s.g 4 = Mtch.bit z.overlap) (f1 : s.f1 = z.pos) (f2 : (s.f2 + z.rep) % W64 = W.slo + 1 ∧ s.f2 < W64) (rep : 0 < z.rep ∧ z.rep ≤ max z.pos 1) (K : Since l W src H z0 z (s.g 6)) (S : Says l W src z A) (T : Told W s.m s.rt A)
    (hB : A.code ≠ 0 → B ≤ max (A.next z) 1) (hs : A.site ≤ 1) (hs1 : A.site = 1 → 2 ≤ A.next z)
    {t : St} (h1 : t.rt = s.rt) (h2 : t.m = written l.book W z (s.g 6) s.m) : Post l W src H w N z0 t := by
  have ⟨e1, e2, e3, e4, e5, e6, e7, e8, e9, e10, e11, e12, e13, e14, er, a1, a2, _⟩ := E
  have ⟨g1, g2, g3, g4, g5, g6, g7⟩ := G
  have ⟨r1, r2, r3, r4, r5, r6, r7⟩ := room
  have hp : Asm.le s.m (W.lo + 80) 8 = W.xlo := by rw [← e7]; exact Asm.le_congr fun j hj => mm.hdr (80 + j) (by omega) (by omega) ▸ by rw [Nat.add_assoc]
  have bl := bit_lt (b := z.overlap)
  have a31 : z.acc < 2147483648 := by
    have := Nat.pow_le_pow_right (show 2 > 0 by decide) (show z.nacc ≤ 31 by omega); simp only [Nat.reducePow] at this; omega
  unfold Post; rw [h1, h2]
  have F : ∀ m x k f, Mm W src H w N m B z → ((W.lo ≤ x ∧ x + k ≤ W.lo + 24) ∨ (W.lo + 32 ≤ x ∧ x + k ≤ W.lo + 80) ∨ (x = W.lo + 104 ∧ k = 1) ∨ (x = W.lo + 295056 ∧ k = 8 ∧ W.lo + 295064 ≤ W.hi)) → Mm W src H w N (Asm.put m x k f) B z :=
    fun m x k f h i => h.put E (by unfold Free; omega)
  have g64 : l.book = true → s.g 6 < W64 ∧ W.lo + 295064 ≤ W.hi := fun b => by obtain ⟨n, _, c, _⟩ := K; have := c b; omega
  have S' : ∀ g, (l.book = true → g = s.g 6) → Since l W src H z0 z g := fun g e => by
    obtain ⟨n, k1, c, d⟩ := K
    exact ⟨n, k1, fun b => by rw [e b]; exact c b, d⟩
  obtain ⟨t1, t2, t3, t4⟩ := T
  clear K
  cases hb : l.book <;> simp only [written, cond_true, cond_false] <;>
  · refine ⟨z, A, B, ?_, ?_, room, acc, rep, ⟨S' _ fun b => ?_, S⟩, ⟨t1, ?_, fun h => ⟨?_, ?_⟩, fun h => ?_⟩, hB, hs, hs1⟩
    · constructor <;> (repeat first | rw [le_put_eq (by omega)] | rw [le_put_1 (by omega)] | rw [le_put_ne (by omega)])
    · (repeat' refine F _ _ _ _ ?_ (by first | omega | exact .inr (.inr (.inr ⟨rfl, rfl, (g64 hb).2⟩))))
      exact mm
    · first
      | (rw [hb] at b; cases b; done)
      | (have := (g64 hb).1
         repeat first | rw [le_put_eq (by omega)] | rw [le_put_ne (by omega)])
    · repeat rw [le_put_ne (by omega)]
      exact t2
    · repeat rw [le_put_ne (by omega)]
      exact (t3 h).1
    · repeat rw [le_put_ne (by omega)]
      exact (t3 h).2
    · repeat rw [le_put_ne (by omega)]
      exact t4 h
/-- That code `c` stores all fields and returns. It has no jumps, so whose code is around it does not matter. -/
def Stores (b : Bool) (c : List (Ln SimdEnc.Lab)) : Prop :=
  ∀ (code' : SimdEnc.Lab → List (Ln SimdEnc.Lab)) (Q : St → Prop) {W : World} {src : Bytes} {H : Nat → Byte} {w N : Nat} {z : Streams} (_ : Env W src H w N) (s : St) (_ : Regs W z s) (_ : Room W src z)
    (_ : z.nacc < 32 ∧ z.acc < 2 ^ z.nacc) (_ : s.g 4 = Mtch.bit z.overlap) (_ : s.f1 = z.pos) (_ : (s.f2 + z.rep) % W64 = W.slo + 1 ∧ s.f2 < W64) (_ : 0 < z.rep ∧ z.rep ≤ max z.pos 1)
    (_ : Asm.le s.m (W.lo + 80) 8 = W.xlo) (_ : b = true → W.lo + 295064 ≤ W.hi)
    (_ : ∀ t : St, t.rt = s.rt → t.m = written b W z (s.g 6) s.m → Q t), Run code' W Q c s
set_option hygiene false in
macro "stores" : tactic => `(tactic|
  (intro code' Q W src H w N z E s G room acc ov f1 f2 rep hp hi done
   first | replace hi := hi rfl | clear hi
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
   simp only [written, cond_true, cond_false]
   first
   | refine put_congr (put_congr (put_congr (put_congr (put_congr (put_congr (put_congr (put_congr (put_congr (put_congr (put_congr rfl ?_ ?_) ?_ ?_) ?_ ?_) ?_ ?_) ?_ ?_) ?_ ?_) ?_ ?_) ?_ ?_) ?_ ?_) ?_ ?_) ?_ ?_ <;> omega
   | refine put_congr (put_congr (put_congr (put_congr (put_congr (put_congr (put_congr (put_congr (put_congr (put_congr rfl ?_ ?_) ?_ ?_) ?_ ?_) ?_ ?_) ?_ ?_) ?_ ?_) ?_ ?_) ?_ ?_) ?_ ?_) ?_ ?_ <;> omega))
end Minlz.SimdEnc
