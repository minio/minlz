import Minlz.Simd.Encode.Emit
import Minlz.Simd.Encode.Copies
import Minlz.Encode.Level
/-! What holds between the steps of an encoder of SIMD blocks: where its buffers are, and which streams memory and the registers have.
`H` is a part of the encoder's struct that no code changes. -/
namespace Minlz.SimdEnc
open Minlz.Asm
open Minlz.Simd (Streams Codes rawBits)
open Minlz.Encode (at' le_num)
set_option maxHeartbeats 1000000

/-- Where everything is. `dst` is the struct, the table has `N` entries of `w` bytes, and the additional buffer is the literals: it has room for all that is behind the
content of a dictionary, which `src` begins with. -/
structure Env (W : World) (src : Bytes) (H : Nat → Byte) (w N : Nat) : Prop where
  len : W.shi = W.slo + src.length
  st : W.hi = W.lo + 295056
  lits : W.xlo + src.length ≤ W.xhi + W.s0
  tab : W.thi = W.tlo + w * N
  big : 16 ≤ src.length
  small : src.length ≤ 8388608
  ptr : le H 80 8 = W.xlo
  ss : W.hi ≤ W.slo ∨ W.shi ≤ W.lo
  sl : W.hi ≤ W.xlo ∨ W.xhi ≤ W.lo
  st' : W.hi ≤ W.tlo ∨ W.thi ≤ W.lo
  rl : W.shi ≤ W.xlo ∨ W.xhi ≤ W.slo
  rt : W.shi ≤ W.tlo ∨ W.thi ≤ W.slo
  lt : W.xhi ≤ W.tlo ∨ W.thi ≤ W.xlo
  top : W.hi < 281474976710656 ∧ W.shi < 281474976710656 ∧ W.thi < 281474976710656 ∧ W.xhi < 281474976710656
  /-- The tables of a dictionary, which are only read. -/
  ro : ∀ a, W.ro a 4 → (a + 4 ≤ W.lo ∨ W.hi ≤ a) ∧ (a + 4 ≤ W.xlo ∨ W.xhi ≤ a) ∧ (a + 4 ≤ W.tlo ∨ W.thi ≤ a)
  args : W.args 0 = W.lo ∧ W.args 1 = W.slo ∧ W.args 2 = src.length ∧ W.args 4 = W.tlo

/-- Memory: the source, a table whose entries are all below `B`, the streams `z`, and the tables of a dictionary, which have only positions in its content. -/
structure Mm (W : World) (src : Bytes) (H : Nat → Byte) (w N : Nat) (m : Nat → Byte) (B : Nat) (z : Streams) : Prop where
  src : ∀ i, i < src.length → m (W.slo + i) = at' src i
  tab : ∀ i, i < N → le m (W.tlo + w * i) w < B
  tok : ∀ i, i < z.nTok → m (W.lo + 105 + i) = z.tok i
  ll : ∀ i, i < z.nLL → m (W.lo + 32873 + i) = z.ll i
  sym : ∀ i, i < z.nSym → m (W.lo + 65641 + i) = z.sym i
  esc : ∀ i, i < z.nEsc → m (W.lo + 98409 + i) = z.esc i
  raw : ∀ i, i < z.nRaw → m (W.lo + 163945 + i) = z.raw i
  lits : ∀ i, i < z.nLits → m (W.xlo + i) = z.lits i
  nEsc : le m (W.lo + 24) 8 = z.nEsc
  hdr : ∀ i, 80 ≤ i → i < 104 → m (W.lo + i) = H i
  ro : ∀ a, W.ro a 4 → le m a 4 < max W.s0 1
/-- How much of its arrays the struct has filled. The content of a dictionary, `W.s0` bytes, is never copied to the literals. -/
structure Room (W : World) (src : Bytes) (z : Streams) : Prop where
  tok : z.nTok ≤ 32768
  ll : z.nLL ≤ z.nTok
  sym : z.nSym ≤ z.nTok
  esc : z.nEsc ≤ 2 * z.nTok
  raw : 8 * z.nRaw + z.nacc ≤ 20 * z.nTok + 32
  lits : z.nLits + W.s0 ≤ z.pos
  pos : z.pos ≤ src.length
/-- The slots that point into the streams. -/
structure Regs (W : World) (z : Streams) (s : St) : Prop where
  tok : s.f3 = z.nTok
  ll : s.f4 = W.lo + 32873 + z.nLL
  sym : s.g 0 = W.lo + 65641 + z.nSym
  raw : s.g 1 = W.lo + 163945 + z.nRaw
  lits : s.g 2 = W.xlo + z.nLits
  nacc : s.g 3 = z.nacc
  acc : s.g 5 = z.acc

variable {W : World} {src : Bytes} {H : Nat → Byte} {w N B : Nat} {m : Nat → Byte} {z z' : Streams}
theorem Mm.up (h : Mm W src H w N m B z) {B' : Nat} (k : B ≤ B') : Mm W src H w N m B' z := { h with tab := fun i hi => Nat.lt_of_lt_of_le (h.tab i hi) k }
theorem Mm.le (h : Mm W src H w N m B z) {x k : Nat} (hx : x + k ≤ src.length) : le m (W.slo + x) k = le (at' src) x k :=
  le_congr fun j hj => by rw [Nat.add_assoc]; exact h.src _ (by omega)
/-- Two streams that are the same as far as they are filled. -/
theorem Mm.eqv (h : Mm W src H w N m B z) (a : Minlz.Simd.Ext z z') (n : z'.nTok = z.nTok) (e : z'.at = z.at) (r : ∀ i, i < z.nRaw → z'.raw i = z.raw i) (rr : z'.nRaw = z.nRaw) : Mm W src H w N m B z' := by
  simp only [Streams.at, Minlz.Simd.Pos.mk.injEq] at e
  obtain ⟨e1, e2, e3, _, e5, _, _⟩ := e
  exact ⟨h.src, h.tab, fun i hi => (h.tok i (by omega)).trans (a.tok i (by omega)).symm, fun i hi => (h.ll i (by omega)).trans (a.ll i (by simp only [Streams.at]; omega)).symm,
    fun i hi => (h.sym i (by omega)).trans (a.sym i (by simp only [Streams.at]; omega)).symm, fun i hi => (h.esc i (by omega)).trans (a.esc i (by simp only [Streams.at]; omega)).symm,
    fun i hi => (h.raw i (by omega)).trans (r i (by omega)).symm, fun i hi => (h.lits i (by omega)).trans (a.lits i (by simp only [Streams.at]; omega)).symm,
    h.nEsc.trans e3.symm, h.hdr, h.ro⟩

/-! ### Stores -/
/-- `k` bytes at `a` are in the struct, where the streams `z` are not. -/
def Free (W : World) (z : Streams) (a k : Nat) : Prop :=
  W.lo ≤ a ∧ a + k ≤ W.hi ∧ (a + k ≤ W.lo + 24 ∨ (W.lo + 32 ≤ a ∧ a + k ≤ W.lo + 80) ∨ (W.lo + 105 + z.nTok ≤ a ∧ a + k ≤ W.lo + 32873) ∨
    (W.lo + 32873 + z.nLL ≤ a ∧ a + k ≤ W.lo + 65641) ∨ (W.lo + 65641 + z.nSym ≤ a ∧ a + k ≤ W.lo + 98409) ∨ (W.lo + 98409 + z.nEsc ≤ a ∧ a + k ≤ W.lo + 163945) ∨
    W.lo + 163945 + z.nRaw ≤ a ∨ (a = W.lo + 104 ∧ k = 1)) ∧ z.nTok ≤ 32768 ∧ z.nLL ≤ 32768 ∧ z.nSym ≤ 32768 ∧ z.nEsc ≤ 65536 ∧ W.xlo + z.nLits ≤ W.xhi
theorem put_same {a k i : Nat} {v : Nat → Byte} (h : i < a ∨ a + k ≤ i) : put m a k v i = m i := by simp only [put]; exact ite_eq_right (by omega)
theorem put_at {a k j : Nat} {v : Nat → Byte} (h : j < k) : put m a k v (a + j) = v j := by simp only [put]; rw [ite_eq_left (by omega)]; congr 1; omega
theorem Mm.put (E : Env W src H w N) (h : Mm W src H w N m B z) {a k : Nat} {v : Nat → Byte} (f : Free W z a k) : Mm W src H w N (put m a k v) B z := by
  have ⟨e1, e2, e3, e4, e5, e6, e7, e8, e9, e10, e11, e12, e13, e14, er, _⟩ := E
  obtain ⟨f1, f2, f3, f4, f5, f6, f7, f8⟩ := f
  refine ⟨fun i hi => ?_, fun i hi => ?_, fun i hi => ?_, fun i hi => ?_, fun i hi => ?_, fun i hi => ?_, fun i hi => ?_, fun i hi => ?_, ?_, fun i h1 h2 => ?_, fun a ha => ?_⟩
  · rw [put_same (by omega)]; exact h.src i hi
  · have : w * i + w ≤ w * N := by rw [← Nat.mul_succ]; exact Nat.mul_le_mul_left _ hi
    rw [le_congr (m' := m) (y := W.tlo + w * i) fun j hj => put_same (by omega)]; exact h.tab i hi
  · rw [put_same (by omega)]; exact h.tok i hi
  · rw [put_same (by omega)]; exact h.ll i hi
  · rw [put_same (by omega)]; exact h.sym i hi
  · rw [put_same (by omega)]; exact h.esc i hi
  · rw [put_same (by omega)]; exact h.raw i hi
  · rw [put_same (by omega)]; exact h.lits i hi
  · rw [le_congr (m' := m) (y := W.lo + 24) fun j hj => put_same (by omega)]; exact h.nEsc
  · rw [put_same (by omega)]; exact h.hdr i h1 h2
  · have := E.ro a ha
    rw [le_congr (m' := m) (y := a) fun j hj => put_same (by omega)]; exact h.ro a ha
end Minlz.SimdEnc
