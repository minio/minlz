import Minlz.Simd.Op
import Minlz.Spec.SimdEncode
import Minlz.Encode.Spec
/-! An encoder's operations, on streams rather than on memory: what one operation adds to them, and that they still give the source. -/
namespace Minlz.Simd
open Minlz.Asm
open Minlz.Block (copy)

/-! ### What the operations read -/
/-- Two chunks that have the same first `n` operations, and the same values for them up to `q`. -/
structure Agree (c c' : Chunk) (n : Nat) (q : Pos) : Prop where
  delta : c'.delta = c.delta
  flat : c'.flat = c.flat
  tok : ∀ i, i < n → c'.tok i = c.tok i
  ll : ∀ i, i < q.ll → c'.ll i = c.ll i
  sym : ∀ i, i < q.sym → c'.sym i = c.sym i
  esc : ∀ i, i < q.esc → c'.esc i = c.esc i
  lits : ∀ i, i < q.lit → c'.lits i = c.lits i
  raw : ∀ i, i < q.bit → (c'.raw (i / 8)).toNat / 2 ^ (i % 8) % 2 = (c.raw (i / 8)).toNat / 2 ^ (i % 8) % 2
variable {c c' : Chunk} {n m k t : Nat} {p q : Pos}
theorem Agree.to (h : Agree c c' n q) (l : Le p q) (hm : m ≤ n) : Agree c c' m p :=
  ⟨h.delta, h.flat, fun i a => h.tok i (by omega), fun i a => h.ll i (Nat.lt_of_lt_of_le a l.ll), fun i a => h.sym i (Nat.lt_of_lt_of_le a l.sym),
    fun i a => h.esc i (Nat.lt_of_lt_of_le a l.esc), fun i a => h.lits i (Nat.lt_of_lt_of_le a l.lit), fun i a => h.raw i (Nat.lt_of_lt_of_le a l.bit)⟩
theorem length_congr {code e : Nat} (h : ∀ i, i < (length c code e).2 → c'.esc i = c.esc i) : length c' code e = length c code e := by
  unfold length at *; split
  · rfl
  · next x => rw [ite_eq_right x] at h; rw [h e (by dsimp only; omega)]
theorem litLen_congr (h : Agree c c' n (adv c t p)) : litLen c' t p = litLen c t p := by
  unfold litLen; split
  · next x =>
    have a : p.ll < (adv c t p).ll := by simp only [adv]; omega
    rw [h.ll _ a]
    refine length_congr fun i hi => h.esc i (Nat.lt_of_lt_of_le hi ?_)
    refine Nat.le_trans ?_ (length_le c (t / 4) (litLen c t p).2)
    unfold litLen; rw [ite_eq_left x]; exact Nat.le_refl _
  · rfl
theorem matchLen_congr (h : Agree c c' n (adv c t p)) : matchLen c' t p = matchLen c t p := by
  unfold matchLen; rw [litLen_congr h]; exact length_congr h.esc
theorem bits_congr {r r' : Nat → Byte} {i : Nat} (h : ∀ j, i ≤ j → j < i + n → (r' (j / 8)).toNat / 2 ^ (j % 8) % 2 = (r (j / 8)).toNat / 2 ^ (j % 8) % 2) :
    bits r' i n = bits r i n := by
  induction n generalizing i with
  | zero => rfl
  | succ n ih => rw [bits, bits, h i (Nat.le_refl _) (by omega), ih fun j a b => h j (by omega) (by omega)]
theorem offset_congr (h : Agree c c' n (adv c t p)) : offset c' t p = offset c t p := by
  unfold offset; split
  · rfl
  · next x =>
    have a : p.sym < (adv c t p).sym := by simp only [adv, x, ite_false]; omega
    rw [h.sym _ a, bits_congr fun j _ hj => h.raw j (by simp only [adv, x, ite_false]; exact hj)]
theorem adv_congr (h : Agree c c' n (adv c t p)) : adv c' t p = adv c t p := by
  simp only [adv, litLen_congr h, matchLen_congr h, offset_congr h]
  split
  · rfl
  · next x => rw [h.sym _ (by simp only [adv, x, ite_false]; omega)]
theorem step_congr (h : Agree c c' n (adv c t p)) (out : Bytes) : step c' t p out = step c t p out := by
  have e : (List.range (litLen c t p).1).map (fun j => c'.lits (p.lit + j) + ref c' p.last out j) =
      (List.range (litLen c t p).1).map fun j => c.lits (p.lit + j) + ref c p.last out j := by
    refine List.map_congr_left fun j hj => ?_
    have hj := List.mem_range.1 hj
    rw [h.lits _ (by simp only [adv]; omega)]; simp only [ref, h.delta, h.flat]
  have hb : back c' = back c := by funext x y z; simp only [back, h.flat]
  simp only [step, litLen_congr h, matchLen_congr h, offset_congr h, e, hb]
theorem go_congr {p : Pos} (h : Agree c c' (k + n) (go c k n p)) : go c' k n p = go c k n p ∧ ∀ out, run c' k n p out = run c k n p out := by
  induction n generalizing k p with
  | zero => exact ⟨rfl, fun _ => rfl⟩
  | succ n ih =>
    have a : Agree c c' (k + (n + 1)) (adv c (c.tok k).toNat p) := h.to (go_le c (k + 1) n _) (Nat.le_refl _)
    have b := ih (k := k + 1) (p := adv c (c.tok k).toNat p) (by rw [show k + 1 + n = k + (n + 1) by omega]; exact h)
    refine ⟨?_, fun out => ?_⟩
    · rw [go, go, h.tok k (by omega), adv_congr a]; exact b.1
    · rw [run, run, h.tok k (by omega), adv_congr a, step_congr a, funext b.2]
theorem go_snoc (c : Chunk) (k n : Nat) (p : Pos) : go c k (n + 1) p = adv c (c.tok (k + n)).toNat (go c k n p) := by
  induction n generalizing k p with
  | zero => rfl
  | succ n ih => rw [go, ih, show k + 1 + n = k + (n + 1) by omega]; rfl
theorem run_snoc (c : Chunk) (k n : Nat) (p : Pos) (out : Bytes) :
    run c k (n + 1) p out = (run c k n p out).bind (step c (c.tok (k + n)).toNat (go c k n p)) := by
  induction n generalizing k p out with
  | zero =>
    simp only [run, go, Nat.add_zero, Option.bind_some]
    generalize step c (c.tok k).toNat p out = o; cases o <;> rfl
  | succ n ih =>
    rw [run, run]
    cases step c (c.tok k).toNat p out with
    | none => rfl
    | some o => simp only [Option.bind_some]; rw [ih, show k + 1 + n = k + (n + 1) by omega]; rfl

/-! ### One operation more -/
variable {s s' : Streams} {src : Bytes}
theorem go_flat (f : Bool) (k n : Nat) (p : Pos) : go (s.chunk f) k n p = go (s.chunk false) k n p := by
  induction n generalizing k p with
  | zero => rfl
  | succ n ih => rw [go, go]; exact ih _ _
/-- The streams of `s` go on in `s'`. -/
def Ext (s s' : Streams) : Prop := Agree (s.chunk false) (s'.chunk false) s.nTok s.at
theorem Ext.flat (h : Ext s s') (f : Bool) : Agree (s.chunk f) (s'.chunk f) s.nTok s.at := { h with flat := rfl }
/-- What was right stays right if the streams only go on. -/
theorem Codes.snoc (H : Codes src k p s) (e : Ext s s') (n1 : s'.nTok = s.nTok + 1) (le : s'.pos ≤ src.length) (ov : s'.overlap = false → s.overlap = false)
    (st : ∀ f, (f = true → s'.overlap = false) → step (s'.chunk f) (s'.tok s.nTok).toNat s.at (src.take s.pos) = some (src.take s'.pos))
    (ad : adv (s'.chunk false) (s'.tok s.nTok).toNat s.at = s'.at) (gd : Good (s'.chunk false) s.nTok s.at)
    (b : s'.nacc < 32 ∧ s'.acc < 2 ^ s'.nacc) (r : 0 < s'.rep) : Codes src k p s' := by
  obtain ⟨⟨a1, a2, a3⟩, out, all, good, flat, bits, rep⟩ := H
  have kn : k + (s.nTok - k) = s.nTok := by omega
  have g0 := go_congr (c := s.chunk false) (c' := s'.chunk false) (k := k) (n := s.nTok - k) (p := p) (by rw [all, kn]; exact e)
  have g1 := go_congr (c := s.chunk true) (c' := s'.chunk true) (k := k) (n := s.nTok - k) (p := p) (by rw [go_flat, all, kn]; exact e.flat true)
  have nn : s'.nTok - k = s.nTok - k + 1 := by omega
  have ll : s.pos ≤ s'.pos := by
    have := (adv_le (s'.chunk false) (s'.tok s.nTok).toNat s.at).len; rw [ad] at this; exact this
  refine ⟨⟨by omega, by omega, le⟩, ?_, ?_, fun i hi => ?_, fun h => ?_, b, r⟩
  · rw [nn, run_snoc, g0.2, out, g0.1, all, kn]; exact st false (by simp)
  · rw [nn, go_snoc, g0.1, all, kn]; exact ad
  · by_cases c : i = s.nTok - k
    · subst c; rw [kn, g0.1, all]; exact gd
    · have A : Agree (s.chunk false) (s'.chunk false) (k + (i + 1)) (go (s.chunk false) k (i + 1) p) := by
        have := go_le (s.chunk false) (k + (i + 1)) (s.nTok - k - (i + 1)) (go (s.chunk false) k (i + 1) p)
        refine e.to ?_ (by omega)
        have q : ∀ (x y : Nat) (r : Pos), go (s.chunk false) k (x + y) r = go (s.chunk false) (k + x) y (go (s.chunk false) k x r) := by
          intro x y r
          induction y with
          | zero => rfl
          | succ y ih => rw [← Nat.add_assoc, go_snoc, ih, go_snoc, Nat.add_assoc]
        rw [← q, show i + 1 + (s.nTok - k - (i + 1)) = s.nTok - k by omega, all] at this; exact this
      have g := (go_congr (A.to (go_le_snoc ..) (by omega : k + i ≤ _))).1
      have o := good i (by omega)
      rw [g]
      have T := A.tok (k + i) (by omega)
      rw [go_snoc] at A
      refine ⟨by rw [T]; exact o.tok, fun h => ?_, fun h => ?_⟩
      · rw [T] at h; rw [A.ll _ (by simp only [adv]; omega)]; exact o.ll h
      · rw [T] at h; rw [A.sym _ (by simp only [adv]; rw [ite_eq_right (by omega)]; omega)]; exact o.sym h
  · rw [nn, run_snoc, g1.2, flat (ov h), g1.1, go_flat, all, kn]; exact st true fun _ => h
where
  go_le_snoc {c : Chunk} {k i : Nat} {p : Pos} : Le (go c k i p) (go c k (i + 1) p) := by rw [go_snoc]; exact adv_le ..

/-! ### What an encoder adds to the streams -/
def upd (f : Nat → Byte) (i v : Nat) : Nat → Byte := fun j => if j = i then BitVec.ofNat 8 v else f j
/-- How many raw bits an offset has. -/
def rawBits (o : Nat) : Nat := Nat.log2 (o / 8 ||| 1)
namespace Streams
/-- `n` raw bits, `v`. Four bytes are written whether they are complete or not. -/
def raws (s : Streams) (v n : Nat) : Streams :=
  { s with
    raw := fun i => if s.nRaw ≤ i ∧ i < s.nRaw + 4 then byteOf (s.acc + v * 2 ^ s.nacc) (i - s.nRaw) else s.raw i
    nRaw := s.nRaw + 4 * ((s.nacc + n) / 32)
    acc := (s.acc + v * 2 ^ s.nacc) / 2 ^ (32 * ((s.nacc + n) / 32))
    nacc := (s.nacc + n) % 32 }
/-- The offset `o`. -/
def offs (s : Streams) (o : Nat) : Streams :=
  { s.raws (o % 2 ^ rawBits o) (rawBits o) with sym := upd s.sym s.nSym (o / 2 ^ rawBits o + rawBits o * 8), nSym := s.nSym + 1 }
def escd (s : Streams) (v : Nat) : Streams := { s with esc := upd s.esc s.nEsc v, nEsc := s.nEsc + 1 }
/-- `l` literals, from `pos`. -/
def lit (s : Streams) (src : Bytes) (l : Nat) : Streams :=
  { s with
    ll := upd s.ll s.nLL (min l 33), nLL := s.nLL + if l = 0 then 0 else 1
    esc := if 32 < l then upd s.esc s.nEsc (l - 33) else s.esc, nEsc := s.nEsc + if 32 < l then 1 else 0
    lits := fun i => if s.nLits ≤ i ∧ i < s.nLits + l then src.getD (s.pos + (i - s.nLits)) 0 else s.lits i, nLits := s.nLits + l }
/-- The token of `l` literals and a match of `n` bytes, at the offset for a repeat if `r`. -/
def tokOf (l n : Nat) (r : Bool) : Nat := 4 * min n 33 + 2 * (if l = 0 then 0 else 1) + if r then 1 else 0
def tk (s : Streams) (t : Nat) : Streams := { s with tok := upd s.tok s.nTok t, nTok := s.nTok + 1 }
/-- After the operation. -/
def fin (s : Streams) (d o n : Nat) : Streams := { s with pos := s.pos + d, rep := o, overlap := s.overlap || decide (o < min n 32) }
/-- One operation: `l` literals, and `n` bytes from `o` back. -/
def op (s : Streams) (src : Bytes) (l n o : Nat) (r : Bool) : Streams :=
  let s := (if r then s else s.offs o).lit src l
  ((if 32 < n then s.escd (n - 33) else s).tk (tokOf l n r)).fin (l + n) o n
end Streams

/-! ### Raw bits -/
/-- Bit `b` of a stream of raw bits. -/
abbrev rb (r : Nat → Byte) (b : Nat) : Nat := (r (b / 8)).toNat / 2 ^ (b % 8) % 2
theorem byte_bit (x j m : Nat) (h : m < 8) : (byteOf x j).toNat / 2 ^ m % 2 = x / 2 ^ (8 * j + m) % 2 := by
  have e : 2 ^ (8 - m) = 2 * 2 ^ (7 - m) := by rw [show 8 - m = 7 - m + 1 by omega, Nat.pow_succ, Nat.mul_comm]
  rw [byteOf, BitVec.toNat_ofNat, show 2 ^ 8 = 2 ^ m * 2 ^ (8 - m) by rw [← Nat.pow_add]; congr 1; omega, Nat.mod_mul_right_div_self, e,
    Nat.mod_mul_right_mod, Nat.div_div_eq_div_mul, show 256 ^ j = 2 ^ (8 * j) by rw [Nat.pow_mul], ← Nat.pow_add]
theorem rb_lo {b : Nat} (h : b < 8 * s.nRaw) (f : Bool) : rb (s.chunk f).raw b = rb s.raw b := by
  simp only [rb, Streams.chunk]; rw [ite_eq_left (by omega)]
theorem rb_hi {b : Nat} (h : 8 * s.nRaw ≤ b) (f : Bool) : rb (s.chunk f).raw b = s.acc / 2 ^ (b - 8 * s.nRaw) % 2 := by
  simp only [rb, Streams.chunk]; rw [ite_eq_right (by omega)]
  exact (byte_bit _ _ _ (by omega)).trans (by congr 3; omega)
theorem raws_hi {v n b : Nat} (h1 : s.nacc + n < 64) (h : 8 * s.nRaw ≤ b) (f : Bool) :
    rb ((s.raws v n).chunk f).raw b = (s.acc + v * 2 ^ s.nacc) / 2 ^ (b - 8 * s.nRaw) % 2 := by
  by_cases c : s.nacc + n < 32
  · have z : (s.nacc + n) / 32 = 0 := by omega
    have := rb_hi (s := s.raws v n) (b := b) (by simp only [Streams.raws, z]; omega) f
    rw [this]; simp only [Streams.raws, z, Nat.mul_zero, Nat.pow_zero, Nat.div_one, Nat.add_zero]
  · have z : (s.nacc + n) / 32 = 1 := by omega
    by_cases d : b < 8 * (s.nRaw + 4)
    · rw [rb_lo (by simp only [Streams.raws, z]; omega)]
      simp only [rb, Streams.raws]; rw [ite_eq_left (by omega)]
      exact (byte_bit _ _ _ (by omega)).trans (by congr 3; omega)
    · rw [rb_hi (by simp only [Streams.raws, z]; omega)]
      simp only [Streams.raws, z, Nat.div_div_eq_div_mul, ← Nat.pow_add]; congr 3; omega
theorem raws_lo {v n b : Nat} (h1 : s.nacc + n < 64) (h : b < 8 * s.nRaw + s.nacc) (f : Bool) : rb ((s.raws v n).chunk f).raw b = rb (s.chunk f).raw b := by
  by_cases c : b < 8 * s.nRaw
  · rw [rb_lo (by simp only [Streams.raws]; omega), rb_lo c]
    simp only [rb, Streams.raws]; rw [ite_eq_right (by omega)]
  · rw [raws_hi h1 (by omega), rb_hi (by omega)]
    obtain ⟨d, e⟩ : ∃ d, s.nacc = (b - 8 * s.nRaw) + (d + 1) := ⟨s.nacc - (b - 8 * s.nRaw) - 1, by omega⟩
    generalize b - 8 * s.nRaw = j at *
    rw [e, Nat.pow_add, Nat.mul_left_comm, Nat.add_mul_div_left _ _ (Nat.pow_pos (by decide)), Nat.pow_succ, ← Nat.mul_assoc, Nat.add_mul_mod_self_right]
theorem bits_val {r : Nat → Byte} {i v : Nat} (h : ∀ j, j < n → rb r (i + j) = v / 2 ^ j % 2) : bits r i n = v % 2 ^ n := by
  induction n generalizing i v with
  | zero => simp [bits, Nat.mod_one]
  | succ n ih =>
    rw [bits, ih (v := v / 2) fun j hj => by
      have := h (j + 1) (by omega)
      rw [show i + (j + 1) = i + 1 + j by omega] at this; rw [this, Nat.div_div_eq_div_mul, Nat.pow_succ, Nat.mul_comm]]
    have := h 0 (by omega)
    simp only [Nat.add_zero, Nat.pow_zero, Nat.div_one] at this
    show rb r i + _ = _
    rw [this, Nat.pow_succ, Nat.mul_comm (2 ^ n), Nat.mod_mul]
theorem raws_bits {v n : Nat} (h1 : s.nacc + n < 64) (ha : s.acc < 2 ^ s.nacc) (hv : v < 2 ^ n) (f : Bool) :
    bits ((s.raws v n).chunk f).raw (8 * s.nRaw + s.nacc) n = v := by
  rw [bits_val (v := v) fun j _ => ?_, Nat.mod_eq_of_lt hv]
  rw [raws_hi h1 (by omega), show 8 * s.nRaw + s.nacc + j - 8 * s.nRaw = s.nacc + j by omega, Nat.pow_add, ← Nat.div_div_eq_div_mul,
    Nat.add_mul_div_right _ _ (Nat.pow_pos (by decide)), Nat.div_eq_of_lt ha, Nat.zero_add]

/-! ### Offsets -/
theorem rawBits_lt {o : Nat} (h : o < 16777216) : rawBits o ≤ 20 := by
  have h2 : o / 8 ||| 1 < 2 ^ 21 := Nat.or_lt_two_pow (by omega) (by decide)
  have := (Nat.log2_lt (n := o / 8 ||| 1) (k := 21) (by intro e; simp at e)).2 h2
  unfold rawBits; omega
/-- An offset is its symbol's first offset and the raw bits. -/
theorem sym_ok {o : Nat} (h0 : 0 < o) (h : o < 16777216) : let y := o / 2 ^ rawBits o + rawBits o * 8
    1 ≤ y ∧ y ≤ 175 ∧ symBits y = rawBits o ∧ symBase y + o % 2 ^ rawBits o = o := by
  have b20 := rawBits_lt h
  have nz : o / 8 ||| 1 ≠ 0 := by intro e; simp at e
  have l1 := Nat.log2_self_le nz
  have l2 := Nat.lt_log2_self (n := o / 8 ||| 1)
  have or1 : o / 8 ||| 1 = o / 8 + (1 - o / 8 % 2) := by
    apply Nat.eq_of_testBit_eq; intro i
    rw [Nat.testBit_or]
    cases i with
    | zero => simp only [Nat.testBit_zero]; rcases Nat.mod_two_eq_zero_or_one (o / 8) with e | e <;> simp <;> omega
    | succ i => simp only [Nat.testBit_succ]; rw [show (1 : Nat) / 2 = 0 from rfl, Nat.zero_testBit, Bool.or_false]; congr 1; omega
  change 2 ^ rawBits o ≤ _ at l1; change _ < 2 ^ (rawBits o + 1) at l2
  dsimp only
  have dm := Nat.div_add_mod o (2 ^ rawBits o)
  by_cases z : rawBits o = 0
  · have l2' : o / 8 ||| 1 < 2 := by rw [z] at l2; exact l2
    rw [z] at l2 ⊢; simp only [Nat.pow_zero, Nat.div_one, Nat.mod_one, Nat.zero_add, Nat.pow_one] at *
    have : o / 8 < 2 := by rw [or1] at l2'; omega
    have : o < 16 := by omega
    simp only [symBits, symBase, show o + 0 * 8 = o by omega, this, ite_true]; exact ⟨by omega, by omega, trivial, trivial⟩
  · obtain ⟨b, e⟩ : ∃ b, rawBits o = b + 1 := ⟨rawBits o - 1, by omega⟩
    have p : 0 < 2 ^ b := Nat.pow_pos (by decide)
    rw [e] at l1 l2 dm ⊢
    simp only [Nat.pow_succ] at l1 l2 dm ⊢
    have h8 : 8 ≤ o / (2 ^ b * 2) := (Nat.le_div_iff_mul_le (by omega)).2 (by omega)
    have h16 : o / (2 ^ b * 2) < 16 := Nat.div_lt_of_lt_mul (by omega)
    generalize o / (2 ^ b * 2) = q at *
    have s1 : symBits (q + (b + 1) * 8) = b + 1 := by simp only [symBits]; rw [ite_eq_right (by omega)]; omega
    refine ⟨by omega, by omega, s1, ?_⟩
    simp only [symBase]; rw [ite_eq_right (by omega), s1, show 8 + (q + (b + 1) * 8 + 16) % 8 = q by omega, Nat.pow_succ, Nat.mul_comm q]
    exact dm

/-! ### An operation of an encoder is right -/
theorem toNat8 {x : Nat} (h : x < 256) : (BitVec.ofNat 8 x).toNat = x := by rw [BitVec.toNat_ofNat]; exact Nat.mod_eq_of_lt h
theorem upd_eq {f : Nat → Byte} {i v : Nat} : upd f i v i = BitVec.ofNat 8 v := by simp [upd]
theorem upd_ne {f : Nat → Byte} {i j v : Nat} (h : j ≠ i) : upd f i v j = f j := by simp [upd, h]
section
variable {l o : Nat} {r : Bool}
theorem op_ll : (s.op src l n o r).ll = upd s.ll s.nLL (min l 33) := by cases r <;> simp only [Streams.op, Streams.fin, Streams.tk, Streams.lit, Streams.offs, Streams.raws, Streams.escd] <;> split <;> rfl
theorem op_sym (h : r = false) : (s.op src l n o r).sym = upd s.sym s.nSym (o / 2 ^ rawBits o + rawBits o * 8) := by
  subst h; simp only [Streams.op, Streams.fin, Streams.tk, Streams.lit, Streams.offs, Streams.raws, Streams.escd] <;> split <;> rfl
theorem op_sym' {i : Nat} (h : i < s.nSym) : (s.op src l n o r).sym i = s.sym i := by
  cases r
  · rw [op_sym rfl, upd_ne (by omega)]
  · simp only [Streams.op, Streams.fin, Streams.tk, Streams.lit, Streams.escd]; split <;> rfl
theorem op_esc : (s.op src l n o r).esc = (if 32 < n then upd (if 32 < l then upd s.esc s.nEsc (l - 33) else s.esc) (s.nEsc + if 32 < l then 1 else 0) (n - 33)
    else if 32 < l then upd s.esc s.nEsc (l - 33) else s.esc) := by
  cases r <;> simp only [Streams.op, Streams.fin, Streams.tk, Streams.lit, Streams.offs, Streams.raws, Streams.escd] <;> split <;> rfl
theorem op_tok : (s.op src l n o r).tok = upd s.tok s.nTok (Streams.tokOf l n r) := by
  cases r <;> simp only [Streams.op, Streams.fin, Streams.tk, Streams.lit, Streams.offs, Streams.raws, Streams.escd] <;> split <;> rfl
theorem op_lits : (s.op src l n o r).lits = fun i => if s.nLits ≤ i ∧ i < s.nLits + l then src.getD (s.pos + (i - s.nLits)) 0 else s.lits i := by
  cases r <;> simp only [Streams.op, Streams.fin, Streams.tk, Streams.lit, Streams.offs, Streams.raws, Streams.escd] <;> split <;> rfl
theorem op_raw (f : Bool) : ((s.op src l n o r).chunk f).raw = ((if r then s else s.raws (o % 2 ^ rawBits o) (rawBits o)).chunk f).raw := by
  cases r <;> simp only [Streams.op, Streams.fin, Streams.tk, Streams.lit, Streams.offs, Streams.escd] <;> split <;> rfl
/-- How many values there are of each stream afterwards. -/
theorem op_at : (s.op src l n o r).at = ⟨s.nLL + (if l = 0 then 0 else 1), s.nSym + (if r then 0 else 1),
    s.nEsc + (if 32 < l then 1 else 0) + (if 32 < n then 1 else 0), 8 * s.nRaw + s.nacc + (if r then 0 else rawBits o), s.nLits + l, o, s.pos + (l + n)⟩ := by
  have e : ∀ x y, 8 * (s.nRaw + 4 * ((x + y) / 32)) + (x + y) % 32 = 8 * s.nRaw + x + y := fun x y => by omega
  cases r <;> simp only [Streams.op, Streams.fin, Streams.tk, Streams.lit, Streams.offs, Streams.raws, Streams.escd, Streams.at] <;> split <;> simp [e]
theorem op_nTok : (s.op src l n o r).nTok = s.nTok + 1 := by
  cases r <;> simp only [Streams.op, Streams.fin, Streams.tk, Streams.lit, Streams.offs, Streams.raws, Streams.escd] <;> split <;> rfl
theorem op_ov : (s.op src l n o r).overlap = (s.overlap || decide (o < min n 32)) := by
  cases r <;> simp only [Streams.op, Streams.fin, Streams.tk, Streams.lit, Streams.offs, Streams.raws, Streams.escd] <;> split <;> rfl
theorem op_acc : (s.op src l n o r).nacc = (if r then s else s.raws (o % 2 ^ rawBits o) (rawBits o)).nacc ∧
    (s.op src l n o r).acc = (if r then s else s.raws (o % 2 ^ rawBits o) (rawBits o)).acc := by
  cases r <;> simp only [Streams.op, Streams.fin, Streams.tk, Streams.lit, Streams.offs, Streams.escd] <;> split <;> exact ⟨rfl, rfl⟩
theorem raws_acc {v n : Nat} (ha : s.acc < 2 ^ s.nacc) (hv : v < 2 ^ n) : (s.raws v n).acc < 2 ^ (s.raws v n).nacc := by
  simp only [Streams.raws]
  apply Nat.div_lt_of_lt_mul
  rw [← Nat.pow_add, show 32 * ((s.nacc + n) / 32) + (s.nacc + n) % 32 = s.nacc + n by omega, Nat.pow_add]
  have : v * 2 ^ s.nacc + 2 ^ s.nacc ≤ 2 ^ n * 2 ^ s.nacc := by rw [← Nat.succ_mul]; exact Nat.mul_le_mul_right _ hv
  rw [Nat.mul_comm (2 ^ s.nacc)]; omega

/-- **The operation gives the next `l + n` bytes of the source.** -/
theorem Codes.op (H : Codes src k p s) (hl : l ≤ 288) (hn : n ≤ 288) (hm : Match src (s.pos + l) n o) (far : r = true → o = s.rep)
    (near : r = false → o < 16777216) (h32 : 32 < n → 32 ≤ o) : Codes src k p (s.op src l n o r) := by
  obtain ⟨n0, ⟨o0, o1⟩, le, eq⟩ := hm
  have ⟨b1, b2⟩ := H.bits
  have at' := op_at (s := s) (src := src) (l := l) (n := n) (o := o) (r := r)
  have ps : (s.op src l n o r).pos = s.pos + (l + n) := congrArg Pos.len at'
  -- The token.
  have t0 : Streams.tokOf l n r < 256 := by unfold Streams.tokOf; (repeat' split) <;> omega
  have T : ((s.op src l n o r).tok s.nTok).toNat = Streams.tokOf l n r := by rw [op_tok, upd_eq, toNat8 t0]
  have t4 : Streams.tokOf l n r / 4 = min n 33 := by unfold Streams.tokOf; (repeat' split) <;> omega
  have t2 : Streams.tokOf l n r / 2 % 2 = if l = 0 then 0 else 1 := by unfold Streams.tokOf; (repeat' split) <;> omega
  have t1 : Streams.tokOf l n r % 2 = 1 ↔ r = true := by unfold Streams.tokOf; cases r <;> simp <;> omega
  have bn : r = false → rawBits o ≤ 20 := fun h => rawBits_lt (near h)
  have v1 : o % 2 ^ rawBits o < 2 ^ rawBits o := Nat.mod_lt _ (Nat.pow_pos (by decide))
  -- What the operation reads.
  have L : ∀ f, litLen ((s.op src l n o r).chunk f) (Streams.tokOf l n r) s.at = (l, s.nEsc + if 32 < l then 1 else 0) := by
    intro f
    simp only [litLen, t2, Streams.at, Streams.chunk, op_ll, upd_eq, toNat8 (show min l 33 < 256 by omega), op_esc, length]
    by_cases c : l = 0
    · subst c; rfl
    · by_cases d : 32 < l
      · have q : (if 32 < n then upd (upd s.esc s.nEsc (l - 33)) (s.nEsc + 1) (n - 33) else upd s.esc s.nEsc (l - 33)) s.nEsc = BitVec.ofNat 8 (l - 33) := by
          split
          · rw [upd_ne (by omega), upd_eq]
          · rw [upd_eq]
        simp only [c, d, ite_true, ite_false, show ¬ min l 33 < 33 by omega, q, toNat8 (show l - 33 < 256 by omega), show 33 + (l - 33) = l by omega]
      · simp only [c, d, ite_true, ite_false, show min l 33 = l by omega, show l < 33 by omega, Nat.add_zero]
  have M : ∀ f, matchLen ((s.op src l n o r).chunk f) (Streams.tokOf l n r) s.at = (n, s.nEsc + (if 32 < l then 1 else 0) + if 32 < n then 1 else 0) := by
    intro f
    unfold matchLen; rw [L, t4]; simp only [length, Streams.chunk, op_esc]
    by_cases d : 32 < n
    · simp only [d, ite_true, ite_false, show ¬ min n 33 < 33 by omega, upd_eq, toNat8 (show n - 33 < 256 by omega), show 33 + (n - 33) = n by omega]
    · simp only [d, ite_true, ite_false, show min n 33 = n by omega, show n < 33 by omega, Nat.add_zero]
  have S : r = false → (((s.op src l n o r).chunk false).sym s.nSym).toNat = o / 2 ^ rawBits o + rawBits o * 8 := fun h => by
    have := (sym_ok o0 (near h)).2.1
    show ((s.op src l n o r).sym s.nSym).toNat = _
    rw [op_sym h, upd_eq, toNat8 (by omega)]
  have O : ∀ f, offset ((s.op src l n o r).chunk f) (Streams.tokOf l n r) s.at = o := by
    intro f
    unfold offset
    by_cases c : r = true
    · rw [ite_eq_left (t1.2 c)]; exact (far c).symm
    · have c' : r = false := by simpa using c
      have := sym_ok o0 (near c')
      have := bn c'
      rw [ite_eq_right (fun h => c (t1.1 h)), op_raw]
      show symBase (((s.op src l n o r).chunk false).sym s.nSym).toNat + Simd.bits _ (8 * s.nRaw + s.nacc) (symBits (((s.op src l n o r).chunk false).sym s.nSym).toNat) = o
      rw [S c', (sym_ok o0 (near c')).2.2.1, c']
      simp only [Bool.false_eq_true, ite_false]
      rw [raws_bits (by omega) b2 v1]; exact (sym_ok o0 (near c')).2.2.2
  have A : adv ((s.op src l n o r).chunk false) (Streams.tokOf l n r) s.at = (s.op src l n o r).at := by
    rw [at']; simp only [adv, L, M, O, t2, Pos.mk.injEq, true_and]
    cases r with
    | true => simp only [t1.2 rfl, ite_true, Streams.at, and_true, Nat.add_zero, Nat.add_assoc]
    | false =>
      have nt : ¬ Streams.tokOf l n false % 2 = 1 := fun h => by simp at t1; omega
      have := S rfl
      simp only [Streams.at, nt, ite_false, Bool.false_eq_true, this, (sym_ok o0 (near rfl)).2.2.1, and_true, true_and, Nat.add_assoc]
  have R : ∀ b, b < 8 * s.nRaw + s.nacc → rb ((s.op src l n o r).chunk false).raw b = rb (s.chunk false).raw b := by
    intro b hb; rw [op_raw]
    cases r with
    | true => rfl
    | false => exact raws_lo (by have := bn rfl; omega) hb false
  refine H.snoc (s' := s.op src l n o r) ⟨rfl, rfl, fun i hi => ?_, fun i hi => ?_, fun i hi => op_sym' hi, fun i hi => ?_, fun i hi => ?_, R⟩ op_nTok (by rw [ps]; omega)
    (fun h => by rw [op_ov] at h; simp at h; exact h.1) (fun f hf => ?_) (by rw [T]; exact A) ⟨?_, fun h => ?_, fun h => ?_⟩ ?_ (by rw [show (s.op src l n o r).rep = o from congrArg Pos.last at']; exact o0)
  · show (s.op src l n o r).tok i = _; rw [op_tok, upd_ne (by omega)]; rfl
  · show (s.op src l n o r).ll i = _; rw [op_ll, upd_ne (by simp only [Streams.at] at hi; omega)]; rfl
  · simp only [Streams.at] at hi
    show (s.op src l n o r).esc i = s.esc i
    rw [op_esc]
    split
    · rw [upd_ne (by omega)]; split
      · rw [upd_ne (by omega)]
      · rfl
    · split
      · rw [upd_ne (by omega)]
      · rfl
  · simp only [Streams.at] at hi
    show (s.op src l n o r).lits i = s.lits i
    rw [op_lits]; exact ite_eq_right (by omega)
  · rw [T]
    have lt : (src.take s.pos).length = s.pos := by simp; omega
    have E : (src.take s.pos ++ (List.range l).map fun j => ((s.op src l n o r).chunk f).lits (s.at.lit + j) + ref ((s.op src l n o r).chunk f) s.at.last (src.take s.pos) j) =
        src.take (s.pos + l) := by
      rw [List.take_add]; congr 1
      apply List.ext_getElem (by simp; omega)
      intro i h1 h2
      have hi : i < l := by simpa using h1
      simp only [List.getElem_map, List.getElem_range, ref, Streams.chunk, true_or, ite_true, List.getElem_take, List.getElem_drop, Streams.at, op_lits]
      rw [ite_eq_left (by omega), Nat.add_sub_cancel_left]
      simp [List.getD_eq_getElem?_getD, show s.pos + i < src.length by omega]
    have hb : back ((s.op src l n o r).chunk f) o n (s.pos + l) = o := by
      simp only [back, Streams.chunk]
      by_cases c : f = true
      · have := hf c; rw [op_ov] at this; simp at this
        simp only [c, ite_true]; omega
      · simp only [Bool.not_eq_true] at c; simp only [c, Bool.false_eq_true, ite_false]; omega
    simp only [step, L, M, O, E, show (src.take (s.pos + l)).length = s.pos + l by simp; omega, hb]
    rw [ite_eq_right (by omega), Encode.copy_take o0 (by omega) le eq, ps, Nat.add_assoc]
  · show ((s.op src l n o r).tok s.nTok).toNat ≤ 135
    rw [T]; unfold Streams.tokOf; (repeat' split) <;> omega
  · change ((s.op src l n o r).tok s.nTok).toNat / 2 % 2 = 1 at h
    rw [T, t2] at h
    have : l ≠ 0 := by intro e; simp [e] at h
    show 1 ≤ ((s.op src l n o r).ll s.nLL).toNat ∧ ((s.op src l n o r).ll s.nLL).toNat ≤ 33
    rw [op_ll, upd_eq, toNat8 (by omega)]; omega
  · change ((s.op src l n o r).tok s.nTok).toNat % 2 = 0 at h
    rw [T] at h
    have c' : r = false := by
      cases r
      · rfl
      · have := t1.2 rfl; omega
    have := S c'
    show 1 ≤ (((s.op src l n o r).chunk false).sym s.nSym).toNat ∧ (((s.op src l n o r).chunk false).sym s.nSym).toNat ≤ 175
    rw [this]; exact ⟨(sym_ok o0 (near c')).1, (sym_ok o0 (near c')).2.1⟩
  · rw [op_acc.1, op_acc.2]
    cases r with
    | true => exact ⟨b1, b2⟩
    | false => exact ⟨Nat.mod_lt _ (by decide), raws_acc b2 v1⟩
end
end Minlz.Simd
