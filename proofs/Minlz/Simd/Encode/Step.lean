import Minlz.Simd.Encode.State
import Minlz.Simd.Encode.EmitEnt
/-! What each store of an encoder of SIMD blocks leaves: the streams with one value more. Then one operation, in the middle of it and after it. -/
namespace Minlz.SimdEnc
open Minlz.Asm
open Minlz.Simd (Streams Codes Match rawBits upd raws_acc rawBits_lt)
open Minlz.Encode (at' le_num)
set_option maxHeartbeats 1000000
variable {W : World} {src : Bytes} {H : Nat → Byte} {w N B : Nat} {m : Nat → Byte} {z z' : Streams}

theorem ofNat8 (v : Nat) : byteOf v 0 = BitVec.ofNat 8 v := by simp [byteOf]
theorem put_at0 {a k : Nat} {v : Nat → Byte} (h : 0 < k) : Asm.put m a k v a = v 0 := by simp only [Asm.put]; rw [ite_eq_left (by omega), Nat.sub_self]
theorem upd_at {f : Nat → Byte} {i v n : Nat} (h : i < n + 1) (g : i < n → m (B + i) = f i) (e : m (B + n) = BitVec.ofNat 8 v) : m (B + i) = upd f n v i := by
  unfold upd; split
  · next c => subst c; exact e
  · next c => exact g (by omega)
/-- What is stored right behind the values of a stream. -/
theorem Mm.tk (E : Env W src H w N) (h : Mm W src H w N m B z) {a v t : Nat} (ha : a = W.lo + 105 + z.nTok) (f : Free W z a 1) (hv : v % 256 = t % 256) :
    Mm W src H w N (Asm.put m a 1 (byteOf v)) B (z.tk t) := by
  have k := h.put E (v := byteOf v) f
  subst ha
  refine { k with tok := fun i hi => upd_at hi (k.tok i) ?_ }
  rw [put_at0 (by decide), ofNat8]
  apply BitVec.eq_of_toNat_eq; simpa using hv
theorem Mm.ll1 (E : Env W src H w N) (h : Mm W src H w N m B z) {a v : Nat} (ha : a = W.lo + 32873 + z.nLL) (f : Free W z a 1) :
    Mm W src H w N (Asm.put m a 1 (byteOf v)) B { z with ll := upd z.ll z.nLL v, nLL := z.nLL + 1 } := by
  have k := h.put E (v := byteOf v) f
  subst ha
  refine { k with ll := fun i hi => upd_at hi (k.ll i) ?_ }
  rw [put_at0 (by decide), ofNat8]
theorem Mm.escd (E : Env W src H w N) (h : Mm W src H w N m B z) {a v b n : Nat} (ha : a = W.lo + 98409 + z.nEsc) (f : Free W z a 1) (hb : b = W.lo + 24) (hn : n = z.nEsc + 1) :
    Mm W src H w N (Asm.put (Asm.put m a 1 (byteOf v)) b 8 (byteOf n)) B (z.escd v) := by
  have k := h.put E (v := byteOf v) f
  obtain ⟨f1, f2, f3, f4, f5, f6, f7, f8⟩ := f
  have ⟨e1, e2, e3, e4, e5, e6, e7, e8, e9, e10, e11, e12, e13, e14, er, _⟩ := E
  subst ha hb hn
  refine ⟨fun i hi => ?_, fun i hi => ?_, fun i hi => ?_, fun i hi => ?_, fun i hi => ?_, fun i hi => ?_, fun i hi => ?_, fun i hi => ?_, ?_, fun i h1 h2 => ?_, E.given _ _ (fun a h1 h2 h3 => put_same (by omega)) k.given⟩
  · rw [put_same (by omega)]; exact k.src i hi
  · have : w * i + w ≤ w * N := by rw [← Nat.mul_succ]; exact Nat.mul_le_mul_left _ hi
    rw [le_congr (m' := Asm.put m _ 1 (byteOf v)) (y := W.tlo + w * i) fun j hj => put_same (by omega)]; exact k.tab i hi
  · rw [put_same (by omega)]; exact k.tok i hi
  · rw [put_same (by omega)]; exact k.ll i hi
  · rw [put_same (by omega)]; exact k.sym i hi
  · refine upd_at hi (fun hi => ?_) ?_
    · rw [put_same (by omega)]; exact k.esc i hi
    · rw [put_same (by omega), put_at0 (by decide), ofNat8]
  · rw [put_same (by omega)]; exact k.raw i hi
  · change i < z.nLits at hi; rw [put_same (by omega)]; exact k.lits i hi
  · show _ = z.nEsc + 1
    rw [le_num (v := z.nEsc + 1) fun j hj => put_at hj]; exact Nat.mod_eq_of_lt (by omega)
  · rw [put_same (by omega)]; exact k.hdr i h1 h2
/-- An offset's symbol, and then its raw bits. -/
theorem Mm.offs (E : Env W src H w N) (h : Mm W src H w N m B z) {a b o x y : Nat} (ha : a = W.lo + 65641 + z.nSym) (f : Free W z a 1) (hb : b = W.lo + 163945 + z.nRaw)
    (hr : z.nRaw ≤ 131000) (hs : z.nSym < 32768) (hy : y % 256 = (o / 2 ^ rawBits o + rawBits o * 8) % 256) (hx : x = z.acc + o % 2 ^ rawBits o * 2 ^ z.nacc) (b32 : z.nacc + rawBits o < 64) :
    Mm W src H w N (Asm.put (Asm.put m a 1 (byteOf y)) b 4 (byteOf x)) B (z.offs o) := by
  have k := h.put E (v := byteOf y) f
  obtain ⟨f1, f2, f3, f4, f5, f6, f7, f8⟩ := f
  have ⟨e1, e2, e3, e4, e5, e6, e7, e8, e9, e10, e11, e12, e13, e14, er, _⟩ := E
  have k' := k.put E (a := b) (k := 4) (v := byteOf x) (by unfold Free; omega)
  subst ha hb
  refine { k' with sym := fun i hi => upd_at hi (k'.sym i) ?_, raw := fun i hi => ?_ }
  · rw [put_same (by omega), put_at0 (by decide), ofNat8]
    apply BitVec.eq_of_toNat_eq; simpa using hy
  · change i < z.nRaw + 4 * ((z.nacc + rawBits o) / 32) at hi
    show _ = (if z.nRaw ≤ i ∧ i < z.nRaw + 4 then byteOf (z.acc + o % 2 ^ rawBits o * 2 ^ z.nacc) (i - z.nRaw) else z.raw i)
    split
    · next c => rw [show W.lo + 163945 + i = W.lo + 163945 + z.nRaw + (i - z.nRaw) by omega, put_at (by omega), hx]
    · next c => exact k'.raw i (by omega)
/-- `l` literals are behind the others, and the memory is otherwise as before. -/
theorem Mm.lits' (h : Mm W src H w N m B z) (E : Env W src H w N) {m' : Nat → Byte} {l : Nat} (hp : z.pos + l ≤ src.length) (hl : z.nLits + W.s0 ≤ z.pos)
    (new : ∀ i, i < l → m' (W.xlo + z.nLits + i) = m (W.slo + z.pos + i)) (old : ∀ i, ¬ (W.xlo + z.nLits ≤ i ∧ i < W.xhi) → m' i = m i)
    {z' : Streams} (hz : z' = { z with lits := fun i => if z.nLits ≤ i ∧ i < z.nLits + l then src.getD (z.pos + (i - z.nLits)) 0 else z.lits i, nLits := z.nLits + l })
    (h1 : z.nTok ≤ 32768 ∧ z.nLL ≤ 32768 ∧ z.nSym ≤ 32768 ∧ z.nEsc ≤ 65536 ∧ z.nRaw ≤ 131000) :
    Mm W src H w N m' B z' := by
  have ⟨e1, e2, e3, e4, e5, e6, e7, e8, e9, e10, e11, e12, e13, e14, er, _⟩ := E
  subst hz
  refine ⟨fun i hi => ?_, fun i hi => ?_, fun i hi => ?_, fun i hi => ?_, fun i hi => ?_, fun i hi => ?_, fun i hi => ?_, fun i hi => ?_, ?_, fun i h1 h2 => ?_, E.given m _ (fun a h1 h2 h3 => old _ (by omega)) h.given⟩
  · rw [old _ (by omega)]; exact h.src i hi
  · have : w * i + w ≤ w * N := by rw [← Nat.mul_succ]; exact Nat.mul_le_mul_left _ hi
    rw [le_congr (m' := m) (y := W.tlo + w * i) fun j hj => old _ (by omega)]; exact h.tab i hi
  · change i < z.nTok at hi; rw [old _ (by omega)]; exact h.tok i hi
  · change i < z.nLL at hi; rw [old _ (by omega)]; exact h.ll i hi
  · change i < z.nSym at hi; rw [old _ (by omega)]; exact h.sym i hi
  · change i < z.nEsc at hi; rw [old _ (by omega)]; exact h.esc i hi
  · change i < z.nRaw at hi; rw [old _ (by omega)]; exact h.raw i hi
  · change i < z.nLits + l at hi; dsimp only; split
    · next c =>
      have := new (i - z.nLits) (by omega)
      rw [show W.xlo + z.nLits + (i - z.nLits) = W.xlo + i by omega, Nat.add_assoc, h.src _ (by omega)] at this; exact this
    · next c => rw [old _ (by omega)]; exact h.lits i (by omega)
  · rw [le_congr (m' := m) (y := W.lo + 24) fun j hj => old _ (by omega)]; exact h.nEsc
  · rw [old _ (by omega)]; exact h.hdr i h1 h2

/-! ### Operations -/
/-- Whatever `z` was right for, `z'` is too, and it is no shorter. -/
structure Keeps (src : Bytes) (z z' : Streams) : Prop where
  codes : ∀ k p, Codes src k p z → Codes src k p z'
  pos : z.pos ≤ z'.pos
  tok : z.nTok ≤ z'.nTok
  grow : Simd.Ent.Grow z z'
theorem Keeps.rfl : Keeps src z z := ⟨fun _ _ h => h, Nat.le_refl _, Nat.le_refl _, .rfl⟩
theorem Keeps.trans {z0 : Streams} (h : Keeps src z0 z) (h' : Keeps src z z') : Keeps src z0 z' :=
  ⟨fun k p c => h'.codes k p (h.codes k p c), Nat.le_trans h.pos h'.pos, Nat.le_trans h.tok h'.tok, h.grow.trans h'.grow⟩
/-- An operation of `l` literals and a match of `M` bytes, or the first part of it, after `z`. `zh` has everything but the token and the rest of the match. -/
structure Half (W : World) (src : Bytes) (z0 zh z : Streams) (l o : Nat) (r : Bool) (M : Nat) : Prop where
  eq : zh = (if r then z else z.offs o).lit src l
  keep : Keeps src z0 z
  l288 : l ≤ 288
  far : r = true → o = z.rep
  near : r = false → o < 16777216
  mt : Match src (z.pos + l) M o
  room : Room W src z
  lt : z.nTok < 32768
  acc : z.nacc < 32 ∧ z.acc < 2 ^ z.nacc
theorem _root_.Minlz.Simd.Match.first {b M o n : Nat} (h : Match src b M o) (h0 : 0 < n) (hn : n ≤ M) : Match src b n o :=
  ⟨h0, h.back, by have := h.le; omega, fun i hi => h.eq i (by omega)⟩
theorem _root_.Minlz.Simd.Match.rest {b M o n b' M' : Nat} (h : Match src b M o) (hn : n < M) (hb : b' = b + n) (hM : M' = M - n) : Match src b' M' o := by
  subst hb hM
  refine ⟨by omega, ⟨h.back.1, by have := h.back; omega⟩, by have := h.le; omega, fun i hi => ?_⟩
  rw [Nat.add_assoc]; exact h.eq (n + i) (by omega)
/-- The rest of an operation: its token, and what is behind it. -/
def fins (zh : Streams) (t l n o : Nat) : Streams := ((if 32 < n then zh.escd (n - 33) else zh).tk t).fin (l + n) o n
theorem Room.op (R : Room W src z) (lt : z.nTok < 32768) {l n o : Nat} {r : Bool} (hp : z.pos + l + n ≤ src.length) (hr : r = false → o < 16777216) : Room W src (z.op src l n o r) := by
  obtain ⟨r1, r2, r3, r4, r5, r6, r7⟩ := R
  have a := Simd.op_at (s := z) (src := src) (l := l) (n := n) (o := o) (r := r)
  have t := Simd.op_nTok (s := z) (src := src) (l := l) (n := n) (o := o) (r := r)
  simp only [Streams.at, Simd.Pos.mk.injEq] at a
  obtain ⟨a1, a2, a3, a4, a5, a6, a7⟩ := a
  have b : (if r then 0 else rawBits o) ≤ 20 := by cases r; exact rawBits_lt (hr rfl); exact Nat.zero_le _
  constructor
  · omega
  · rw [a1, t]; split <;> omega
  · rw [a2, t]; split <;> omega
  · rw [a3, t]; (repeat' split) <;> omega
  · rw [a4, t]; omega
  · rw [a5, a7]; omega
  · rw [a7]; omega
theorem Half.op_eq {z0 zh : Streams} {l o M : Nat} {r : Bool} (h : Half W src z0 zh z l o r M) (n t : Nat) (ht : t = 2 * (if l = 0 then 0 else 1) + (if r then 1 else 0) + 4 * min n 33) :
    fins zh t l n o = z.op src l n o r := by
  rw [h.eq]; subst ht; simp only [fins, Streams.op, Streams.tokOf]
  rw [show 2 * (if l = 0 then 0 else 1) + (if r then 1 else 0) + 4 * min n 33 = 4 * min n 33 + 2 * (if l = 0 then 0 else 1) + if r then 1 else 0 by omega]
theorem Half.op {z0 zh : Streams} {l o M : Nat} {r : Bool} (h : Half W src z0 zh z l o r M) {n : Nat} (h0 : 0 < n) (hn : n ≤ M) (h288 : n ≤ 288) (h32 : 32 < n → 32 ≤ o) :
    Keeps src z0 (z.op src l n o r) ∧ Room W src (z.op src l n o r) :=
  ⟨⟨fun k p c => (h.keep.codes k p c).op h.l288 h288 (h.mt.first h0 hn) h.far h.near h32,
    Nat.le_trans h.keep.pos (by
      have a := Simd.op_at (s := z) (src := src) (l := l) (n := n) (o := o) (r := r)
      simp only [Streams.at, Simd.Pos.mk.injEq] at a; omega),
    Nat.le_trans h.keep.tok (by rw [Simd.op_nTok]; omega), h.keep.grow.trans (Simd.Ent.op_grow (by have := h.mt.pos; omega) (by omega) fun e => by have := rawBits_lt (h.near e); have := h.acc; omega)⟩, h.room.op h.lt (by have := h.mt.le; omega) h.near⟩
theorem op_acc' {l n o : Nat} {r : Bool} (h : z.nacc < 32 ∧ z.acc < 2 ^ z.nacc) : (z.op src l n o r).nacc < 32 ∧ (z.op src l n o r).acc < 2 ^ (z.op src l n o r).nacc := by
  rw [Simd.op_acc.1, Simd.op_acc.2]
  cases r with
  | true => exact h
  | false => exact ⟨Nat.mod_lt _ (by decide), raws_acc h.2 (Nat.mod_lt _ (Nat.pow_pos (by decide)))⟩
/-- After the first `n` bytes of a match: the rest is a repeat. -/
theorem Half.next {z0 zh : Streams} {l o M : Nat} {r : Bool} (h : Half W src z0 zh z l o r M) {n M' : Nat} (h0 : 0 < n) (hn : n < M) (h288 : n ≤ 288) (h32 : 32 < n → 32 ≤ o)
    (lt : z.nTok + 1 < 32768) (hM : M' = M - n) : Half W src z0 ((z.op src l n o r).lit src 0) (z.op src l n o r) 0 o true M' := by
  have k := h.op h0 (by omega) h288 h32
  have a := Simd.op_at (s := z) (src := src) (l := l) (n := n) (o := o) (r := r)
  simp only [Streams.at, Simd.Pos.mk.injEq] at a
  exact ⟨rfl, k.1, by omega, fun _ => a.2.2.2.2.2.1.symm, (fun h => nomatch h), h.mt.rest hn (by rw [a.2.2.2.2.2.2]; omega) hM, k.2, by rw [Simd.op_nTok]; exact lt, op_acc' h.acc⟩
theorem Mm.lit0 (h : Mm W src H w N m B z) : Mm W src H w N m B (z.lit src 0) :=
  { h with
    ll := fun i hi => by
      have hi : i < z.nLL := hi
      show _ = upd z.ll z.nLL _ i
      rw [Simd.upd_ne (by omega)]; exact h.ll i hi
    lits := fun i hi => by
      have hi : i < z.nLits := hi
      show _ = if z.nLits ≤ i ∧ i < z.nLits + 0 then _ else z.lits i
      rw [ite_eq_right (by omega)]; exact h.lits i hi }
theorem Regs.lit0 {s : St} (h : Regs W z s) : Regs W (z.lit src 0) s := ⟨h.tok, h.ll, h.sym, h.raw, h.lits, h.nacc, h.acc⟩
theorem _root_.Minlz.Asm.Run.keep {Lab} {code : Lab → List (Ln Lab)} {W Q c} {s : St} (P : (Nat → Byte) → Prop) (h : P s.m)
    (k : ∀ m, P m → Run code W Q c { s with m := m }) : Run code W Q c s := k s.m h
end Minlz.SimdEnc
namespace Minlz.Asm
/-- Reads a slot after stores to others. -/
macro "gs" : tactic => `(tactic| simp only [Fin.isValue, Fin.reduceEq, reduceIte])
/-- `x1`, for code that writes to slots. -/
macro "y1" : tactic => `(tactic|
  (refine Run.i ?_ ?_
   · first | exact trivial | exact Option.some_ne_none _ | (run_ok; (try gs); nw; omega)
   run_next
   (try gs)
   nw))
/-- A flag as a number. -/
theorem Run.setb' {Lab} {code : Lab → List (Ln Lab)} {W : World} {Q : St → Prop} {c : List (Ln Lab)} {s : St} {k : Cond} {d : R} (b : Bool) (h : holds s k = some b) (hd : s.get d = 0)
    (g : ∀ v, v = (if b = true then 1 else 0) → Run code W Q c (s.set d v)) : Run code W Q (.i (.setb k d) :: c) s := by
  refine .i (by dsimp only [ok]; rw [h]; exact Option.some_ne_none _) (g _ ?_)
  rw [h, hd]; cases b <;> simp [lower]
theorem Run.cset' {Lab} {code : Lab → List (Ln Lab)} {W : World} {Q : St → Prop} {c : List (Ln Lab)} {s : St} {k : Cond} {d : R} (b : Bool) (h : holds s k = some b)
    (g : ∀ v, v = (if b = true then 1 else 0) → Run code W Q c (s.set d v)) : Run code W Q (.i (.cset k d) :: c) s := by
  refine .i (by dsimp only [ok]; rw [h]; exact Option.some_ne_none _) (g _ ?_)
  rw [h]; cases b <;> simp
macro "ys" : tactic => `(tactic| repeat y1)
macro "gm" : tactic => `(tactic| first | omega | (dsimp only; done) | (dsimp only; omega) | (dsimp only; gs; done) | (dsimp only; gs; omega) | (gs; done) | (gs; omega))
end Minlz.Asm
