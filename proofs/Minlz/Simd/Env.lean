import Minlz.Simd.Op
/-! What the loops of SIMD blocks are given, for both architectures. -/
namespace Minlz.Simd
open Minlz.Asm

/-- Where the streams and the literals begin. -/
structure Adrs where
  (tok ll sym esc raw lit : Nat)
/-- The chunk that is there. -/
@[reducible] def Adrs.chunk (A : Adrs) (flat delta : Bool) (m : Nat → Byte) : Chunk :=
  { delta, flat, tok := fun i => m (A.tok + i), ll := fun i => m (A.ll + i), sym := fun i => m (A.sym + i), esc := fun i => m (A.esc + i)
    raw := fun i => m (A.raw + i), lits := fun i => m (A.lit + i) }

structure Adrs.Has (A : Adrs) (m : Nat → Byte) (c : Chunk) : Prop where
  tok : ∀ i, m (A.tok + i) = c.tok i
  ll : ∀ i, m (A.ll + i) = c.ll i
  sym : ∀ i, m (A.sym + i) = c.sym i
  esc : ∀ i, m (A.esc + i) = c.esc i
  raw : c.raw = fun i => m (A.raw + i)
  lit : ∀ i, m (A.lit + i) = c.lits i
theorem Adrs.has (A : Adrs) (flat delta : Bool) (m : Nat → Byte) : A.Has m (A.chunk flat delta m) :=
  ⟨fun _ => rfl, fun _ => rfl, fun _ => rfl, fun _ => rfl, rfl, fun _ => rfl⟩

/-- Of `N` operations, the last ends at `F`. There are 64 bytes to read after what they read of each stream, and 64 to write after what
they write. `st`, from `tlo` to `thi`, is what tells where to begin, and is told where they end. -/
structure Env (W : World) (A : Adrs) (N : Nat) (F : Pos) : Prop where
  top : W.hi < 281474976710656 ∧ W.thi < 281474976710656
  st : W.thi = W.tlo + 32
  apart : W.hi ≤ W.tlo ∨ W.thi ≤ W.lo
  sep : ∀ a w, W.ro a w → 0 < w → a + w < 281474976710656 ∧ (a + w ≤ W.lo ∨ W.hi ≤ a) ∧ (a + w ≤ W.tlo ∨ W.thi ≤ a)
  room : W.lo + F.len + 64 ≤ W.hi
  tok : ∀ a w, A.tok ≤ a → a + w ≤ A.tok + N + 64 → W.ro a w
  ll : ∀ a w, A.ll ≤ a → a + w ≤ A.ll + F.ll + 64 → W.ro a w
  sym : ∀ a w, A.sym ≤ a → a + w ≤ A.sym + F.sym + 64 → W.ro a w
  esc : ∀ a w, A.esc ≤ a → a + w ≤ A.esc + F.esc + 64 → W.ro a w
  raw : ∀ a w, A.raw ≤ a → a + w ≤ A.raw + F.bit / 8 + 64 → W.ro a w
  lit : ∀ a w, A.lit ≤ a → a + w ≤ A.lit + F.lit + 64 → W.ro a w

/-- The arguments, by their order. -/
structure Args (W : World) (A : Adrs) (N : Nat) (f : Bool) (bit : Nat) : Prop where
  dst : W.args 0 = W.lo
  lit : W.args 1 = A.lit
  tok : W.args 2 = A.tok
  ll : W.args 3 = A.ll
  sym : W.args 4 = A.sym
  raw : W.args 5 = A.raw
  n : W.args 7 = N
  st : W.args (if f then 9 else 8) = W.tlo
  pos : f = true → W.args 8 = bit

/-- Nothing has changed but `dst` and `st`. -/
def Kept (W : World) (m0 m : Nat → Byte) : Prop := ∀ a, ¬ (W.lo ≤ a ∧ a < W.hi) → ¬ (W.tlo ≤ a ∧ a < W.thi) → m a = m0 a

variable {W : World} {A : Adrs} {N : Nat} {F : Pos} {m0 m m' : Nat → Byte}
theorem Kept.trans (h : Kept W m0 m) (h' : Kept W m m') : Kept W m0 m' := fun a x y => (h' a x y).trans (h a x y)
theorem Env.byte (E : Env W A N F) (k : Kept W m0 m) {a w i : Nat} (h : W.ro a w) (hi : i < w) : m (a + i) = m0 (a + i) := by
  have := E.sep a w h (by omega); exact k _ (by omega) (by omega)
theorem Env.le (E : Env W A N F) (k : Kept W m0 m) {a w : Nat} (h : W.ro a w) : le m a w = le m0 a w := le_congr fun _ hj => E.byte k h hj
theorem Env.bnd (E : Env W A N F) {a w : Nat} (h : W.ro a w) (hw : 0 < w) : a + w < 281474976710656 := (E.sep a w h hw).1

/-- The operation `k`, at `p`, of those that the loop does. -/
structure Cur (c : Chunk) (N : Nat) (F : Pos) (k : Nat) (p : Pos) : Prop where
  lt : k < N
  good : Good c k p
  le : Le (adv c (c.tok k).toNat p) F
  /-- The first operation of a block has literals. -/
  first : p.len = 0 → (c.tok k).toNat / 2 % 2 = 1

/-- The code for the number of literals. -/
def llc (c : Chunk) (t : Nat) (p : Pos) : Nat := if t / 2 % 2 = 1 then (c.ll p.ll).toNat else 0
theorem litLen_eq (c : Chunk) (t : Nat) (p : Pos) : litLen c t p = length c (llc c t p) p.esc := by
  unfold litLen llc; split <;> rfl
/-- The positions after the literals, and after the offset. -/
@[reducible] def litd (c : Chunk) (t : Nat) (p : Pos) : Pos :=
  { p with ll := p.ll + t / 2 % 2, esc := (litLen c t p).2, lit := p.lit + (litLen c t p).1, len := p.len + (litLen c t p).1 }
@[reducible] def offd (c : Chunk) (t : Nat) (p : Pos) : Pos :=
  { litd c t p with sym := (adv c t p).sym, bit := (adv c t p).bit, last := offset c t p }

theorem le_one (m : Nat → Byte) (a : Nat) : Asm.le m a 1 = (m a).toNat := by simp [Asm.le]
theorem symBase_lt {s : Nat} (h : s ≤ 175) : symBase s < 16777216 ∧ symBits s ≤ 20 := by
  have : ∀ s : Fin 176, symBase s < 16777216 ∧ symBits s ≤ 20 := by decide +kernel
  exact this ⟨s, by omega⟩
theorem symBase_pos {s : Nat} (h : 1 ≤ s) (h' : s ≤ 175) : 0 < symBase s := by
  have : ∀ s : Fin 176, 1 ≤ s.val → 0 < symBase s := by decide +kernel
  exact this ⟨s, by omega⟩ h
theorem offset_lt {c : Chunk} {N k : Nat} {p : Pos} (C : Cur c N F k p) (h : p.last < 18446744073709551616 ∧ 0 < p.last) :
    offset c (c.tok k).toNat p < 18446744073709551616 ∧ 0 < offset c (c.tok k).toNat p := by
  unfold offset; split
  · exact h
  · have g := C.good.sym (by omega)
    have a := symBase_lt g.2; have b := symBase_pos g.1 g.2
    have := bits_lt c.raw p.bit (symBits (c.sym p.sym).toNat)
    have := Nat.pow_le_pow_right (show 2 > 0 by decide) a.2
    omega

/-! ### Memory from the literals on -/
theorem _root_.Minlz.Asm.Ag.kept {G : Nat → Byte} {D e q : Nat} (h : Ag m m' G D e q) (l : W.lo ≤ D) (l' : e ≤ W.hi) : Kept W m m' :=
  fun _ x _ => h.same _ (by omega)
theorem Env.bad (E : Env W A N F) {G : Nat → Byte} {D e q : Nat} (h : Ag m m' G D e q) (l : W.lo ≤ D) (l' : e ≤ W.hi) : bad W m' = bad W m := by
  have a := E.apart; have b := E.st
  exact le_congr fun _ hj => h.same _ (by omega)
theorem _root_.Minlz.Asm.Ag.stgq {m0 m G : Nat → Byte} {D e q a w q' : Nat} {v : Nat → Byte} (h : Ag m0 m G D e q) (g : Nat) (e' : q' = a + g) (h1 : D ≤ a) (h2 : a + w ≤ e)
    (h3 : a ≤ q) (h4 : g ≤ w) (hv : ∀ j, j < g → v j = G (a + j)) : Ag m0 (put m a w v) G D e q' := e' ▸ h.stg g h1 h2 h3 h4 hv
/-- Memory in the middle of a copy that is right if `b` holds, and in any case changes nothing before `D`. -/
def Agb (b : Prop) (m0 m G : Nat → Byte) (D e q : Nat) : Prop := Ag m0 m G D e D ∧ (b → Ag m0 m G D e q)
theorem Agb.st {b : Prop} {m0 m G : Nat → Byte} {D e q a w : Nat} {v : Nat → Byte} (h : Agb b m0 m G D e q) (h1 : D ≤ a) (h2 : a + w ≤ e) (h3 : a ≤ q)
    (hv : b → Ag m0 m G D e q → ∀ j, j < w → v j = G (a + j)) : Agb b m0 (put m a w v) G D e (max q (a + w)) :=
  ⟨⟨fun _ _ _ => by omega, fun i hi => by simp only [put]; rw [ite_eq_right (by omega)]; exact h.1.same i hi⟩, fun x => (h.2 x).st h1 h2 h3 (hv x (h.2 x))⟩
theorem Agb.to {b : Prop} {m0 m G : Nat → Byte} {D e q q' : Nat} (h : Agb b m0 m G D e q) (k : q' ≤ q) : Agb b m0 m G D e q' := ⟨h.1, fun x => (h.2 x).to k⟩
theorem _root_.Minlz.Asm.Run.cutb {Lab} {code : Lab → List (Ln Lab)} {W : World} {Q c} {s : St} {b : Prop} {m0 G D e q} (h : Agb b m0 s.m G D e q)
    (k : ∀ m, Agb b m0 m G D e q → Run code W Q c { s with m := m }) : Run code W Q c s := k s.m h

/-- What the literals of the operation at `p` should leave, by address. -/
def lit (W : World) (c : Chunk) (p : Pos) (m : Nat → Byte) (i : Nat) : Byte :=
  c.lits (p.lit + (i - (W.lo + p.len))) + refm c p.last p.len m (W.lo + p.len) (i - (W.lo + p.len))
theorem lit_far {c : Chunk} {p : Pos} {i : Nat} (h : W.lo + p.len + 32 ≤ i) : lit W c p m i = c.lits (p.lit + (i - (W.lo + p.len))) := by
  unfold lit refm; rw [ite_eq_left (.inr (.inl (by omega)))]; simp
theorem _root_.Minlz.Asm.Ag.litd {c : Chunk} {p : Pos} {n q : Nat} (h : Ag m m' (lit W c p m) (W.lo + p.len) W.hi q) (l : W.lo + p.len + n ≤ q) : Litd W c p n m m' :=
  ⟨fun i _ b => h.same i (by omega), fun j hj => by rw [h.new _ (by omega) (by omega), lit, Nat.add_sub_cancel_left]⟩

/-- Which of the `r` bytes before a copy its byte `j` is. -/
def ix (r j : Nat) : Nat := if r = 0 then 0 else j % r
/-- `r` bytes back, of which there are 32 to read, is what is added to the literals. -/
theorem refm_ix {c : Chunk} {p : Pos} {m : Nat → Byte} {r j : Nat} (hd : c.delta = true) (hr : r = min (if c.flat then max p.last 32 else p.last) p.len) (h0 : 0 < p.last)
    (z : p.len = 0 → m W.lo = 0) (hj : j < 32) : refm c p.last p.len m (W.lo + p.len) j = m (W.lo + p.len - r + ix r j) := by
  simp only [refm, ix, ← hr, hd]
  by_cases h : r = 0
  · have : p.len = 0 := by split at hr <;> omega
    rw [ite_eq_left (.inr (.inr h)), h, this, ite_eq_left rfl]; exact (z this).symm
  · rw [ite_eq_right (by simp; omega), ite_eq_right h]

/-- What a store leaves for a load. -/
theorem le_of {m : Nat → Byte} {a w v : Nat} (h : ∀ j, j < w → m (a + j) = byteOf v j) : le m a w = v % 256 ^ w := by
  induction w generalizing a v with
  | zero => simp [le, Nat.mod_one]
  | succ w ih =>
    have h0 := h 0 (by omega)
    rw [le, ih (a := a + 1) (v := v / 256) fun j hj => by
      rw [show a + 1 + j = a + (j + 1) by omega, h _ (by omega)]; simp only [byteOf]; rw [Nat.pow_succ, Nat.mul_comm, Nat.div_div_eq_div_mul]]
    simp only [Nat.add_zero] at h0
    rw [h0, byteOf_zero, Nat.pow_succ, Nat.mul_comm (256 ^ w), Nat.mod_mul]
theorem le_put {m : Nat → Byte} {a w v : Nat} : le (put m a w (byteOf v)) a w = v % 256 ^ w :=
  le_of fun j hj => by simp only [put]; rw [ite_eq_left (by omega), Nat.add_sub_cancel_left]

/-! ### The match -/
/-- What a match of `n` bytes from `r` back leaves of `m1`. -/
structure Matd (W : World) (D n r : Nat) (m1 m2 : Nat → Byte) : Prop where
  kept : Kept W m1 m2
  refused : Bad n r → bad W m2 = 1
  same : ¬ Bad n r → bad W m2 = bad W m1
  new : ¬ Bad n r → ∀ i, W.lo ≤ i → i < D + n → m2 i = spec m1 D r i
theorem Matd.opd {c : Chunk} {t n r l : Nat} {p : Pos} {m m1 m2 : Nat → Byte} (M : Matd W (W.lo + p.len + l) n r m1 m2) (hl : (litLen c t p).1 = l) (hn : (matchLen c t p).1 = n)
    (hr : back c (offset c t p) n (p.len + l) = r) (L : Litd W c p l m m1) (e : bad W m1 = bad W m) : Opd W c t p m m2 :=
  .of hl hn hr L e M.refused fun h => ⟨M.same h, fun _ => M.new h, fun z i a b => by rw [M.new h i a (by omega), spec_old b]⟩
/-- The memory after a match of `n` bytes, that began as `mb`: `m1`, or if the match is refused, `m1` with the word that says so. -/
theorem Agb.matd (E : Env W A N F) {D n r : Nat} {h : Prop} {m1 mb m2 : Nat → Byte} (hP : Agb h mb m2 (spec mb (W.lo + D) r) (W.lo + D) W.hi (W.lo + D + n)) (hD : W.lo + D ≤ W.hi)
    (k : Kept W m1 mb) (hbad : Bad n r → bad W mb = 1) (hok : ¬ Bad n r → mb = m1 ∧ h) : Matd W (W.lo + D) n r m1 m2 := by
  refine ⟨k.trans (hP.1.kept (by omega) (Nat.le_refl _)), fun x => (E.bad hP.1 (by omega) (Nat.le_refl _)).trans (hbad x),
    fun x => (E.bad hP.1 (by omega) (Nat.le_refl _)).trans (by rw [(hok x).1]), fun x i a l => ?_⟩
  have := (hP.2 (hok x).2).low (x := i) (by omega)
  rw [this, (hok x).1]
/-- A match is refused after some of it is written. -/
theorem Agb.refuse (E : Env W A N F) {D q r : Nat} {m1 m2 : Nat → Byte} (hP : Ag m1 m2 (spec m1 (W.lo + D) r) (W.lo + D) W.hi q) {h : Prop} (no : ¬ h) :
    Kept W m1 (put m1 (W.tlo + 24) 8 (byteOf 1)) ∧ bad W (put m1 (W.tlo + 24) 8 (byteOf 1)) = 1 ∧
    ∀ q', Agb h (put m1 (W.tlo + 24) 8 (byteOf 1)) (put m2 (W.tlo + 24) 8 (byteOf 1)) (spec (put m1 (W.tlo + 24) 8 (byteOf 1)) (W.lo + D) r) (W.lo + D) W.hi q' := by
  have st := E.st
  refine ⟨fun i _ x => ?_, le_put, fun _ => ⟨⟨fun _ _ _ => by omega, fun i hi => ?_⟩, fun x => absurd x no⟩⟩
  · simp only [put]; rw [ite_eq_right (by omega)]
  · simp only [put]; split
    · rfl
    · exact hP.same i hi
/-- How long the match is, and how far back it copies from: at least 1, and at least 32 for a long match, or it is refused. -/
theorem back_pos {c : Chunk} {N k t : Nat} {p : Pos} (C : Cur c N F k p) (ht : (c.tok k).toNat = t) (h : p.last < W64 ∧ 0 < p.last) (n : Nat) :
    0 < back c (offset c t p) n (offd c t p).len := by
  have a := offset_lt C h
  have b : 0 < (offd c t p).len := by
    dsimp only [offd, litd]
    by_cases z : p.len = 0
    · have q := C.first z
      have := (C.good.ll q).1
      rw [← ht, litLen_eq, llc, ite_eq_left q, length]; split <;> dsimp only <;> omega
    · omega
  rw [ht] at a; unfold back; split <;> omega

/-! ### All operations -/
/-- What Go code has checked of `n` operations of a chunk, that begin at `p`, when the first byte of `dst` is `z`. -/
structure Sound (c : Chunk) (n : Nat) (p : Pos) (z : Byte) : Prop where
  good : ∀ i, i < n → Good c i (go c 0 i p)
  /-- The first operation of a block has literals, and if they are differences, the first byte of `dst` is 0. -/
  first : p.len = 0 → 0 < n → (c.tok 0).toNat / 2 % 2 = 1
  zero : c.delta = true → p.len = 0 → z = 0
  last : p.last < 18446744073709551616 ∧ 0 < p.last
  flat : c.flat = true → 32 ≤ p.len

/-- The same from operation `k` on, whatever comes first. -/
def Goods (c : Chunk) (k n : Nat) (p : Pos) : Prop := ∀ i, i < n → Good c (k + i) (go c k i p) ∧ ((go c k i p).len = 0 → (c.tok (k + i)).toNat / 2 % 2 = 1)
theorem Goods.tail {c : Chunk} {k n : Nat} {p : Pos} (h : Goods c k (n + 1) p) : Goods c (k + 1) n (adv c (c.tok k).toNat p) := fun i hi => by
  have := h (i + 1) (by omega); rwa [show k + (i + 1) = k + 1 + i by omega] at this
theorem len_pos {c : Chunk} {k : Nat} {p : Pos} (g : Good c k p) (h : p.len = 0 → (c.tok k).toNat / 2 % 2 = 1) : 0 < (adv c (c.tok k).toNat p).len := by
  simp only [adv]
  by_cases z : p.len = 0
  · have := (g.ll (h z)).1
    rw [litLen_eq, llc, ite_eq_left (h z), length]; split <;> dsimp only <;> omega
  · omega
theorem Sound.goods {c : Chunk} {n : Nat} {p : Pos} {z : Byte} (h : Sound c n p z) : Goods c 0 n p := fun i hi => by
  rw [Nat.zero_add]
  refine ⟨h.good i hi, fun z => ?_⟩
  cases i with
  | zero => exact h.first z hi
  | succ i =>
    have a : 0 < (adv c (c.tok 0).toNat p).len := len_pos (h.good 0 (by omega)) fun q => h.first q (by omega)
    have b := (go_le c 1 i (adv c (c.tok 0).toNat p)).len
    rw [show go c 0 (i + 1) p = go c 1 i (adv c (c.tok 0).toNat p) from rfl] at z
    omega

/-- What `n` operations do to memory. -/
structure Opds (W : World) (c : Chunk) (k n : Nat) (p : Pos) (m m' : Nat → Byte) : Prop where
  out : ∀ out, Out W m p.len out → match run c k n p out with
    | some o => Out W m' (go c k n p).len o ∧ bad W m' = bad W m
    | none => bad W m' = 1
  keep : bad W m = 1 → bad W m' = 1
theorem Opds.nil {c : Chunk} {k : Nat} {p : Pos} : Opds W c k 0 p m m := ⟨fun _ h => ⟨h, rfl⟩, id⟩
theorem Opds.cons {c : Chunk} {k n : Nat} {p : Pos} {m1 m2 : Nat → Byte} (a : Opd W c (c.tok k).toNat p m m1) (b : Opds W c (k + 1) n (adv c (c.tok k).toNat p) m1 m2) :
    Opds W c k (n + 1) p m m2 := by
  refine ⟨fun out h => ?_, fun h => b.keep (a.keep h)⟩
  have x := a.out out h
  rw [run]
  cases e : step c (c.tok k).toNat p out with
  | none => rw [e] at x; exact b.keep x
  | some o =>
    rw [e] at x
    have y := b.out o x.1
    simp only [Option.bind_some]
    cases e' : run c (k + 1) n (adv c (c.tok k).toNat p) o with
    | none => rw [e'] at y; exact y
    | some o' => rw [e'] at y; exact ⟨y.1, y.2.trans x.2⟩

/-- What holds when a loop returns. -/
structure Final (W : World) (c : Chunk) (N : Nat) (p : Pos) (m m' : Nat → Byte) : Prop where
  kept : Kept W m m'
  len : le m' W.tlo 8 = (go c 0 N p).len
  lit : le m' (W.tlo + 8) 8 = (go c 0 N p).lit
  last : le m' (W.tlo + 16) 8 = (go c 0 N p).last
  out : ∀ out, Out W m p.len out → match run c 0 N p out with
    | some o => Out W m' (go c 0 N p).len o ∧ bad W m' = bad W m
    | none => bad W m' = 1
/-- What the last instructions store. -/
theorem Opds.fin {c : Chunk} {p : Pos} {m1 : Nat → Byte} (o : Opds W c 0 N p m0 m1) (E : Env W A N (go c 0 N p)) (K : Kept W m0 m1) (hl : (go c 0 N p).last < W64)
    (hm : m = put (put (put m1 W.tlo 8 (byteOf (go c 0 N p).len)) (W.tlo + 8) 8 (byteOf (go c 0 N p).lit)) (W.tlo + 16) 8 (byteOf (go c 0 N p).last)) : Final W c N p m0 m := by
  have top := E.top; have room := E.room; have st := E.st; have ap := E.apart
  have bl := E.bnd (E.lit (A.lit + (go c 0 N p).lit) 64 (by omega) (by omega)) (by decide)
  generalize hF : go c 0 N p = F at *
  have same : ∀ i, ¬ (W.tlo ≤ i ∧ i < W.tlo + 24) → m i = m1 i := fun i hi => by
    rw [hm]; simp only [put]; rw [ite_eq_right (by omega), ite_eq_right (by omega), ite_eq_right (by omega)]
  have eb : bad W m = bad W m1 := le_congr fun j hj => same _ (by omega)
  have eo : ∀ n o, n ≤ F.len → Out W m1 n o → Out W m n o := fun n o hn h => ⟨h.len, fun i hi => by rw [same _ (by omega)]; exact h.bytes i hi⟩
  have wr : ∀ x : Nat, x < W64 → x % 256 ^ 8 = x := fun x h => Nat.mod_eq_of_lt h
  refine ⟨fun a x y => (same a (by omega)).trans (K a x y), ?_, ?_, ?_, fun out h => ?_⟩
  · rw [hF, ← wr F.len (by omega), hm]
    exact le_of fun j hj => by simp only [put]; rw [ite_eq_right (by omega), ite_eq_right (by omega), ite_eq_left (by omega), Nat.add_sub_cancel_left]
  · rw [hF, ← wr F.lit (by omega), hm]
    exact le_of fun j hj => by simp only [put]; rw [ite_eq_right (by omega), ite_eq_left (by omega), Nat.add_sub_cancel_left]
  · rw [hF, ← wr F.last hl, hm]; exact le_put
  · have := o.out out h
    split at this
    · rw [hF] at this ⊢; exact ⟨eo _ _ (Nat.le_refl _) this.1, eb.trans this.2⟩
    · exact eb.trans this
end Minlz.Simd
