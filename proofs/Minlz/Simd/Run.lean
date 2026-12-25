import Minlz.Embed
import Minlz.Simd.Env
import Minlz.Simd.Count.Record
import Minlz.Simd.Count.Room
/-! Loops that find out themselves whether there is room for the operations. They are given Go's record of a chunk, with the counts that the
functions of `Count/Record.lean` left there, and slices. They run the operations from `k0` on, to the last one that ends early enough, and say
which one that is. This is what the proofs for both architectures share: what a loop is given, what it does, and how its counts follow the operations. -/
namespace Minlz.Simd
open Minlz.Asm
variable {c : Chunk}

/-! ### Operations from some number on -/
/-- `p` and `q` have read the same of the streams. -/
structure Strm (p q : Pos) : Prop where
  ll : p.ll = q.ll
  sym : p.sym = q.sym
  esc : p.esc = q.esc
  bit : p.bit = q.bit
theorem adv_strm {t : Nat} {p q : Pos} (h : Strm p q) :
    Strm (adv c t p) (adv c t q) ∧ (adv c t p).len + q.len = (adv c t q).len + p.len ∧ (adv c t p).lit + q.lit = (adv c t q).lit + p.lit := by
  obtain ⟨h1, h2, h3, h4⟩ := h
  have e1 : litLen c t p = litLen c t q := by simp only [litLen, h1, h3]
  have e2 : matchLen c t p = matchLen c t q := by simp only [matchLen, e1]
  refine ⟨⟨?_, ?_, ?_, ?_⟩, ?_, ?_⟩ <;> simp only [adv, e1, e2, h1, h2, h4] <;> omega
/-- How long operations are does not depend on how long the output is already. -/
theorem go_strm {n : Nat} : ∀ {k : Nat} {p q : Pos}, Strm p q →
    Strm (go c k n p) (go c k n q) ∧ (go c k n p).len + q.len = (go c k n q).len + p.len ∧ (go c k n p).lit + q.lit = (go c k n q).lit + p.lit := by
  induction n with
  | zero => intro k p q h; exact ⟨h, Nat.add_comm .., Nat.add_comm ..⟩
  | succ n ih =>
    intro k p q h
    obtain ⟨a1, a2, a3⟩ := adv_strm (c := c) (t := (c.tok k).toNat) h
    obtain ⟨b1, b2, b3⟩ := ih (k := k + 1) a1
    exact ⟨b1, by simp only [go]; omega, by simp only [go]; omega⟩
theorem Good.strm {k : Nat} {p q : Pos} (h : Strm p q) (g : Good c k p) : Good c k q := ⟨g.tok, h.ll ▸ g.ll, h.sym ▸ g.sym⟩

theorem go_from {k j n : Nat} : ∀ {p : Pos}, go (c.from k) j n p = go c (k + j) n p := by
  induction n generalizing j with
  | zero => intro p; rfl
  | succ n ih => intro p; exact ih (j := j + 1)
theorem run_from {k j n : Nat} : ∀ {p : Pos} {o : Bytes}, Simd.run (c.from k) j n p o = Simd.run c (k + j) n p o := by
  induction n generalizing j with
  | zero => intro p o; rfl
  | succ n ih => intro p o; simp only [Simd.run]; exact congrArg (Option.bind _) (funext fun o => ih (j := j + 1))
theorem adv_lens {t : Nat} {p : Pos} : (adv c t p).len = p.len + (litLen c t p).1 + (matchLen c t p).1 := rfl

/-- How far the first `i` operations read, and how much they output. -/
abbrev upto (c : Chunk) (i : Nat) : Pos := go c 0 i nil
theorem upto_succ (c : Chunk) (i : Nat) : upto c (i + 1) = adv c (c.tok i).toNat (upto c i) := by rw [upto, go_snoc, Nat.zero_add]
/-- What operation `i` reads and outputs. -/
theorem upto_step (c : Chunk) (i : Nat) : let t := (c.tok i).toNat; let q := upto c i; let q' := upto c (i + 1)
    q'.ll = q.ll + t / 2 % 2 ∧ q'.sym = (if t % 2 = 1 then q.sym else q.sym + 1) ∧ q'.esc = (matchLen c t q).2 ∧
    q'.bit = (if t % 2 = 1 then q.bit else q.bit + symBits (c.sym q.sym).toNat) ∧ q'.len = q.len + (litLen c t q).1 + (matchLen c t q).1 ∧ q'.lit = q.lit + (litLen c t q).1 := by
  intro t q q'; have e : q' = adv c t q := upto_succ c i
  rw [e]; exact ⟨rfl, rfl, rfl, rfl, rfl, rfl⟩
theorem upto_le {i j : Nat} (h : i ≤ j) : Le (upto c i) (upto c j) := by
  obtain ⟨n, rfl⟩ := Nat.exists_eq_add_of_le h; rw [upto, upto, go_add]; exact go_le ..
/-- Operations `k` to `K`, from a position that has read what those before `k` read. -/
theorem between {k K : Nat} (h : k ≤ K) (len lit last : Nat) : let F := go (c.from k) 0 (K - k) (start c k len lit last)
    Strm F (upto c K) ∧ F.len + (upto c k).len = (upto c K).len + len ∧ F.lit + (upto c k).lit = (upto c K).lit + lit := by
  have := go_strm (c := c) (n := K - k) (k := k) (p := start c k len lit last) (q := upto c k) ⟨rfl, rfl, rfl, rfl⟩
  rw [show go c k (K - k) (upto c k) = upto c K by rw [upto, upto, show K = k + (K - k) by omega, go_add, Nat.zero_add, Nat.add_sub_cancel_left]] at this
  rw [go_from]; exact this
theorem Valid.sound {n k K len lit last : Nat} {z : Byte} (v : Valid c n) (h : k ≤ K) (h' : K ≤ n) (first : len = 0 → k < K → (c.tok k).toNat / 2 % 2 = 1)
    (zero : c.delta = true → len = 0 → z = 0) (hl : last < W64 ∧ 0 < last) (flat : c.flat = true → 32 ≤ len) : Sound (c.from k) (K - k) (start c k len lit last) z := by
  refine ⟨fun i hi => ?_, fun a b => first a (by omega), zero, hl, flat⟩
  have g := v.goods (p := nil) ⟨rfl, rfl, rfl, rfl⟩ (show k + i < n by omega)
  have s := (between (c := c) (k := k) (K := k + i) (by omega) len lit last).1
  rw [Nat.add_sub_cancel_left] at s
  exact ⟨g.tok, fun x => s.ll ▸ g.ll x, fun x => s.sym ▸ g.sym x⟩

/-! ### What an operation adds to the counts -/
theorem litLen_cases {i : Nat} {q : Pos} (g : Good c i q) : let t := (c.tok i).toNat
    (t / 2 % 2 ≠ 1 ∧ litLen c t q = (0, q.esc)) ∨ (t / 2 % 2 = 1 ∧ (c.ll q.ll).toNat ≠ 33 ∧ litLen c t q = ((c.ll q.ll).toNat, q.esc)) ∨
      (t / 2 % 2 = 1 ∧ (c.ll q.ll).toNat = 33 ∧ litLen c t q = (33 + (c.esc q.esc).toNat, q.esc + 1)) := by
  dsimp only
  by_cases l : (c.tok i).toNat / 2 % 2 = 1
  · have := (g.ll l).2
    by_cases h : (c.ll q.ll).toNat = 33
    · exact .inr (.inr ⟨l, h, by rw [litLen, ite_eq_left l, length, ite_eq_right (by omega)]⟩)
    · exact .inr (.inl ⟨l, h, by rw [litLen, ite_eq_left l, length, ite_eq_left (by omega)]⟩)
  · exact .inl ⟨l, by rw [litLen, ite_eq_right l]⟩
theorem matchLen_cases {t : Nat} {q : Pos} (h : t ≤ 135) :
    (t < 132 ∧ matchLen c t q = (t / 4, (litLen c t q).2)) ∨ (132 ≤ t ∧ matchLen c t q = (t / 4 + (c.esc (litLen c t q).2).toNat, (litLen c t q).2 + 1)) := by
  by_cases l : t < 132
  · exact .inl ⟨l, by rw [matchLen, length, ite_eq_left (by omega)]⟩
  · exact .inr ⟨by omega, by rw [matchLen, length, ite_eq_right (by omega), show t / 4 = 33 by omega]⟩

/-! ### Chunks that agree -/
/-- `c'` has the same `n` tokens as `c`, and the same values of the other streams as far as `F`. -/
structure Alike (c c' : Chunk) (n : Nat) (F : Pos) : Prop where
  delta : c'.delta = c.delta
  flat : c'.flat = c.flat
  tok : ∀ i, i < n → c'.tok i = c.tok i
  ll : ∀ i, i < F.ll → c'.ll i = c.ll i
  sym : ∀ i, i < F.sym → c'.sym i = c.sym i
  esc : ∀ i, i < F.esc → c'.esc i = c.esc i
  raw : ∀ i, 8 * i < F.bit → c'.raw i = c.raw i
  lits : ∀ i, i < F.lit → c'.lits i = c.lits i
theorem Le.trans {p q r : Pos} (h : Le p q) (h' : Le q r) : Le p r :=
  ⟨Nat.le_trans h.ll h'.ll, Nat.le_trans h.sym h'.sym, Nat.le_trans h.esc h'.esc, Nat.le_trans h.bit h'.bit, Nat.le_trans h.lit h'.lit, Nat.le_trans h.len h'.len⟩
section
variable {c' : Chunk} {n : Nat} {F : Pos}
theorem Alike.length (a : Alike c c' n F) {code e : Nat} (h : (length c code e).2 ≤ F.esc) : length c' code e = length c code e := by
  unfold Simd.length at *; split
  · rfl
  · next g => rw [ite_eq_right g] at h; rw [a.esc e (by dsimp only at h; omega)]
theorem bits_agree {raw raw' : Nat → Byte} {m i b : Nat} (h : ∀ j, 8 * j < b → raw' j = raw j) (hb : i + m ≤ b) : bits raw' i m = bits raw i m := by
  induction m generalizing i with
  | zero => rfl
  | succ m ih => rw [bits, bits, ih (by omega), h (i / 8) (by omega)]
theorem Alike.adv (a : Alike c c' n F) {t : Nat} {p : Pos} (h : Le (adv c t p) F) : litLen c' t p = litLen c t p ∧ Simd.adv c' t p = Simd.adv c t p := by
  have h1 := h.ll; have h2 := h.sym; have h3 := h.esc; have h4 := h.bit
  simp only [Simd.adv] at h1 h2 h3 h4
  have le : (litLen c t p).2 ≤ (matchLen c t p).2 := length_le ..
  have e1 : litLen c' t p = litLen c t p := by
    by_cases l : t / 2 % 2 = 1
    · have e : litLen c t p = Simd.length c (c.ll p.ll).toNat p.esc := by rw [litLen, ite_eq_left l]
      rw [e] at le ⊢; rw [litLen, ite_eq_left l, a.ll _ (by omega)]; exact a.length (by omega)
    · rw [litLen, litLen, ite_eq_right l, ite_eq_right l]
  have e2 : matchLen c' t p = matchLen c t p := by rw [matchLen, e1]; exact a.length h3
  have e3 : t % 2 ≠ 1 → c'.sym p.sym = c.sym p.sym := fun x => by rw [ite_eq_right x] at h2; exact a.sym _ (by omega)
  have e4 : offset c' t p = offset c t p := by
    unfold offset; split
    · rfl
    · next x => rw [ite_eq_right x] at h4; rw [e3 x, bits_agree a.raw h4]
  refine ⟨e1, ?_⟩
  simp only [Simd.adv, e1, e2, e4]
  congr 1
  split
  · rfl
  · next x => rw [e3 x]
theorem Alike.step (a : Alike c c' n F) {t : Nat} {p : Pos} {out : Bytes} (h : Le (Simd.adv c t p) F) : step c' t p out = step c t p out := by
  obtain ⟨e1, e2⟩ := a.adv h
  have e3 : (matchLen c' t p).1 = (matchLen c t p).1 := by
    have := congrArg Pos.len e2; simp only [Simd.adv, e1] at this; omega
  have e4 : offset c' t p = offset c t p := congrArg Pos.last e2
  have h5 := h.lit; simp only [Simd.adv] at h5
  have e5 : (List.range (litLen c' t p).1).map (fun j => c'.lits (p.lit + j) + ref c' p.last out j) = (List.range (litLen c t p).1).map fun j => c.lits (p.lit + j) + ref c p.last out j := by
    rw [e1]; refine List.map_congr_left fun j hj => ?_
    rw [a.lits _ (by have := List.mem_range.mp hj; omega)]; simp only [ref, a.delta, a.flat]
  have e6 : ∀ l, back c' l = back c l := fun l => by funext n p; simp only [back, a.flat]
  simp only [Simd.step, e5, e3, e4, e6]
theorem Alike.go (a : Alike c c' n F) {m : Nat} : ∀ {k : Nat} {p : Pos}, k + m ≤ n → Le (go c k m p) F → Simd.go c' k m p = Simd.go c k m p ∧ ∀ out, run c' k m p out = run c k m p out := by
  induction m with
  | zero => intro k p _ _; exact ⟨rfl, fun _ => rfl⟩
  | succ m ih =>
    intro k p hk h
    have l : Le (Simd.adv c (c.tok k).toNat p) F := (go_le c (k + 1) m _).trans h
    obtain ⟨g1, g2⟩ := ih (k := k + 1) (p := Simd.adv c (c.tok k).toNat p) (by omega) h
    have t := a.tok k (by omega)
    refine ⟨by rw [Simd.go, Simd.go, t, (a.adv l).2, g1], fun out => ?_⟩
    rw [Simd.run, Simd.run, t, a.step l, (a.adv l).2]
    exact congrArg (Option.bind _) (funext g2)
theorem Alike.sound (a : Alike c c' n F) {p : Pos} {z : Byte} (hF : F = Simd.go c 0 n p) (S : Sound c n p z) : Sound c' n p z := by
  refine ⟨fun i hi => ?_, fun h h' => by rw [a.tok 0 h']; exact S.first h h', a.delta ▸ S.zero, S.last, a.flat ▸ S.flat⟩
  have g := S.good i hi
  have l := go_le c (0 + (i + 1)) (n - (i + 1)) (Simd.go c 0 (i + 1) p)
  rw [← go_add, show i + 1 + (n - (i + 1)) = n by omega, ← hF] at l
  rw [go_snoc, Nat.zero_add] at l
  rw [(a.go (by omega) ((adv_le ..).trans l)).1]
  have h1 := l.ll; have h2 := l.sym; simp only [Simd.adv] at h1 h2
  refine ⟨a.tok i hi ▸ g.tok, fun x => ?_, fun x => ?_⟩
  · rw [a.tok i hi] at x; rw [a.ll _ (by omega)]; exact g.ll x
  · rw [a.tok i hi] at x; rw [ite_eq_right (by omega)] at h2; rw [a.sym _ (by omega)]; exact g.sym x
theorem Alike.final (a : Alike c c' n F) {W : World} {p : Pos} {m m' : Nat → Byte} (hF : F = Simd.go c 0 n p) (h : Final W c' n p m m') : Final W c n p m m' := by
  obtain ⟨g1, g2⟩ := a.go (k := 0) (m := n) (p := p) (by omega) (hF ▸ ⟨Nat.le_refl _, Nat.le_refl _, Nat.le_refl _, Nat.le_refl _, Nat.le_refl _, Nat.le_refl _⟩)
  obtain ⟨h1, h2, h3, h4, h5⟩ := h
  rw [g1] at h2 h3 h4
  exact ⟨h1, h2, h3, h4, fun out ho => by have := h5 out ho; rw [g1, g2] at this; exact this⟩
end

/-! ### Memory -/
namespace Run
/-- How many bytes there are to read: of the streams, and of the literals. -/
structure Lens where
  (tok ll sym esc raw lit : Nat)
/-- The numbers of the record at `C`, by their offsets. -/
abbrev num (m : Nat → Byte) (C k : Nat) : Nat := le m (C + k) 8
/-- `dst` is from `lo` to `hi`, `st` from `tlo` to `thi`, and the record from `xlo` to `xhi`. The record has where the streams are and how long
they are, and `n` operations. -/
structure Env (W : World) (m0 : Nat → Byte) (A : Adrs) (L : Lens) (C n k0 : Nat) : Prop where
  top : W.hi < 281474976710656 ∧ W.thi < 281474976710656 ∧ C + 264 < 281474976710656
  dst : W.lo ≤ W.hi
  st : W.thi = W.tlo + 32
  record : W.xlo = C ∧ W.xhi = C + 264
  apart : W.hi ≤ W.tlo ∨ W.thi ≤ W.lo
  dc : W.hi ≤ C ∨ C + 264 ≤ W.lo
  sc : W.thi ≤ C ∨ C + 264 ≤ W.tlo
  sep : ∀ a w, W.ro a w → 0 < w → a + w < 281474976710656 ∧ (a + w ≤ W.lo ∨ W.hi ≤ a) ∧ (a + w ≤ W.tlo ∨ W.thi ≤ a) ∧ (a + w ≤ C ∨ C + 264 ≤ a)
  tok : ∀ a w, A.tok ≤ a → a + w ≤ A.tok + L.tok → W.ro a w
  ll : ∀ a w, A.ll ≤ a → a + w ≤ A.ll + L.ll → W.ro a w
  sym : ∀ a w, A.sym ≤ a → a + w ≤ A.sym + L.sym → W.ro a w
  esc : ∀ a w, A.esc ≤ a → a + w ≤ A.esc + L.esc → W.ro a w
  raw : ∀ a w, A.raw ≤ a → a + w ≤ A.raw + L.raw → W.ro a w
  lit : ∀ a w, A.lit ≤ a → a + w ≤ A.lit + L.lit → W.ro a w
  ends : A.tok + L.tok < 281474976710656 ∧ A.ll + L.ll < 281474976710656 ∧ A.sym + L.sym < 281474976710656 ∧ A.esc + L.esc < 281474976710656 ∧
    A.raw + L.raw < 281474976710656 ∧ A.lit + L.lit < 281474976710656
  len : n ≤ L.tok
  base : num m0 C 0 = A.tok ∧ num m0 C 24 = A.ll ∧ num m0 C 48 = A.sym ∧ num m0 C 72 = A.esc ∧ num m0 C 96 = A.raw
  size : num m0 C 8 = n ∧ num m0 C 16 = L.tok ∧ num m0 C 32 = L.ll ∧ num m0 C 56 = L.sym ∧ num m0 C 80 = L.esc ∧ num m0 C 104 = L.raw
  args : W.args 0 = W.lo ∧ W.args 1 = W.hi - W.lo ∧ W.args 3 = A.lit ∧ W.args 4 = L.lit ∧ W.args 6 = C ∧ W.args 7 = k0 ∧ W.args 8 = W.tlo
  keep : ∀ g a b, W.keep g a b

/-- Memory that differs only where the record has the positions that are left. -/
def Cut (C : Nat) (m0 m1 : Nat → Byte) : Prop := ∀ a, ¬ (C + 232 ≤ a ∧ a < C + 264) → m1 a = m0 a
section
variable {W : World} {m0 m1 : Nat → Byte} {A : Adrs} {L : Lens} {C n k0 : Nat} (E : Env W m0 A L C n k0) (h : Cut C m0 m1)
include h
include E in
theorem Env.byte {a w i : Nat} (r : W.ro a w) (hi : i < w) : m1 (a + i) = m0 (a + i) := h _ (by have := (E.sep a w r (by omega)).2.2.2; omega)
theorem Cut.num {k : Nat} (hk : k + 8 ≤ 232) : Run.num m1 C k = Run.num m0 C k := le_congr fun j hj => h _ (by omega)
include E in
/-- What a loop reads after the record has changed is the chunk still. -/
theorem Env.agree {N : Nat} {F : Pos} {f d : Bool} (hN : k0 + N ≤ L.tok) (h1 : F.ll ≤ L.ll) (h2 : F.sym ≤ L.sym) (h3 : F.esc ≤ L.esc) (h4 : F.bit ≤ 8 * L.raw) (h5 : F.lit ≤ L.lit) :
    Alike ((A.chunk f d m0).from k0) ({ A with tok := A.tok + k0 }.chunk f d m1) N F := by
  refine ⟨rfl, rfl, fun i hi => ?_, fun i hi => ?_, fun i hi => ?_, fun i hi => ?_, fun i hi => ?_, fun i hi => ?_⟩
  · show m1 (A.tok + k0 + i) = m0 (A.tok + (k0 + i))
    rw [Nat.add_assoc]; exact E.byte h (E.tok _ L.tok (Nat.le_refl _) (Nat.le_refl _)) (by omega)
  · exact E.byte h (E.ll _ L.ll (Nat.le_refl _) (Nat.le_refl _)) (by omega)
  · exact E.byte h (E.sym _ L.sym (Nat.le_refl _) (Nat.le_refl _)) (by omega)
  · exact E.byte h (E.esc _ L.esc (Nat.le_refl _) (Nat.le_refl _)) (by omega)
  · exact E.byte h (E.raw _ L.raw (Nat.le_refl _) (Nat.le_refl _)) (by omega)
  · exact E.byte h (E.lit _ L.lit (Nat.le_refl _) (Nat.le_refl _)) (by omega)
end

/-- Where the operations begin, by `st`. -/
def from_ (W : World) (c : Chunk) (k0 : Nat) (m0 : Nat → Byte) : Pos := start c k0 (le m0 W.tlo 8) (le m0 (W.tlo + 8) 8) (le m0 (W.tlo + 16) 8)
/-- What is in memory at the end, and what a loop returns: `K`, up to which it ran the operations, or -1 if it ran none. If any are left, the record
has how far they have read. -/
def Final (W : World) (c : Chunk) (C n k0 : Nat) (m0 m : Nat → Byte) (K : Nat) : Prop :=
  (K = 18446744073709551615 ∧ m = m0) ∨
  (k0 ≤ K ∧ K ≤ n ∧ W.lo + (go (c.from k0) 0 (K - k0) (from_ W c k0 m0)).len ≤ W.hi ∧ ∃ m1, Cut C m0 m1 ∧
    (K < n → num m1 C 232 = (upto c K).ll ∧ num m1 C 240 = (upto c K).sym ∧ num m1 C 248 = (upto c K).esc ∧ num m1 C 256 = (upto c K).bit) ∧
    Simd.Final W (c.from k0) (K - k0) (from_ W c k0 m0) m1 m)

/-- What the counts say, with the numbers that a loop works with. -/
structure Sums (c : Chunk) (n : Nat) (r : Nat → Nat) : Prop where
  valid : Valid c n
  ll : r 168 = (upto c n).ll
  sym : r 176 = (upto c n).sym
  esc : r 184 = (upto c n).esc
  bit : r 216 = (upto c n).bit
  len : r 160 + r 200 + r 208 = (upto c n).len
  lit : (upto c n).lit ≤ r 200 + min (r 208) (255 * r 192)
  small : (upto c n).ll ≤ n ∧ (upto c n).sym ≤ n ∧ (upto c n).esc ≤ 2 * n ∧ (upto c n).bit ≤ 255 * n ∧ r 192 ≤ n ∧ r 160 ≤ 255 * n ∧ r 200 ≤ 255 * n ∧ r 208 ≤ 510 * n
theorem one_le (p : Nat → Bool) (f : Nat → Byte) (n : Nat) : total (one p) f n ≤ n := by
  induction n with
  | zero => exact Nat.le_refl _
  | succ n ih => have : one p (f n).toNat ≤ 1 := by unfold one; split <;> omega
                 rw [total]; omega
theorem _root_.Minlz.Simd.Counted.sums {n : Nat} {r : Nat → Nat} (h : Counted c n r) : Sums c n r := by
  obtain ⟨⟨t1, t2, t3⟩, h1, h2, h3, h4, h5, h6, h7, h8⟩ := h
  have v : Valid c n := ⟨t1, by rw [h2] at t2; exact t2, by rw [h3] at t3; exact t3⟩
  have e := v.end (p := nil) ⟨rfl, rfl, rfl, rfl⟩
  have b1 := one_le (· / 2 % 2 = 1) c.tok n; have b2 := one_le (· % 2 = 0) c.tok n; have b3 := one_le (· / 4 = 33) c.tok n
  have b4 := one_le (· = 33) c.ll (r 168)
  have b5 := Count.room (· / 4) c.tok (fun b => by have := b.isLt; omega) n
  have b6 := Count.room id c.ll (fun b => by have := b.isLt; simp only [id]; omega) (r 168)
  have b7 := Count.room id c.esc (fun b => by have := b.isLt; simp only [id]; omega) (r 184)
  have b8 := Count.room symBits c.sym (fun b => by unfold symBits; have := b.isLt; split <;> omega) (r 176)
  dsimp only at e
  rw [show lits c n = r 168 from h2.symm, show news c n = r 176 from h3.symm, show escM c n + escL c (r 168) = r 184 from h4.symm, show escL c (r 168) = r 192 from h5.symm, ← h1, ← h6, ← h7, ← h8,
    show (nil : Pos).len = 0 from rfl, show (nil : Pos).lit = 0 from rfl] at e
  rw [← h2] at b1; rw [← h3] at b2; rw [← h5] at b4 h4; rw [← h1] at b5; rw [← h6] at b6; rw [← h7] at b7; rw [← h8] at b8
  obtain ⟨e1, e2, e3, e4, e5, e6⟩ := e
  exact ⟨v, e1.symm, e2.symm, e3.symm, e4.symm, by rw [upto, e5]; omega, by rw [upto]; omega, by simp only [upto]; omega⟩

/-- What the counts say of the room. -/
structure Fits (L : Lens) (c : Chunk) (n : Nat) : Prop where
  tok : n + 8 ≤ L.tok
  ll : (upto c n).ll + 8 ≤ L.ll
  sym : (upto c n).sym + 8 ≤ L.sym
  esc : (upto c n).esc + 8 ≤ L.esc
  raw : (upto c n).bit / 8 + 8 ≤ L.raw
/-- What a loop is given besides, which makes the operations sound. -/
structure Ok (W : World) (c : Chunk) (lits n k0 : Nat) (m0 : Nat → Byte) (p : Pos) : Prop where
  start : p = from_ W c k0 m0
  k : k0 ≤ n
  len : p.len ≤ W.hi - W.lo
  lit : p.lit ≤ lits
  last : p.last < W64 ∧ 0 < p.last
  first : p.len = 0 → 0 < n → (c.tok k0).toNat / 2 % 2 = 1
  zero : c.delta = true → p.len = 0 → m0 W.lo = 0
  flat : c.flat = true → 32 ≤ p.len

/-- The operations from `k0` to `K`, which fit, as all those of a chunk whose tokens begin at the first of them. `m1` is memory when they begin. -/
structure Begin (W : World) (A : Adrs) (c c' : Chunk) (C n k0 K : Nat) (m0 m1 : Nat → Byte) (p : Pos) : Prop where
  sound : Sound c' (K - k0) p (m1 W.lo)
  len : (go c' 0 (K - k0) p).len ≤ W.hi - W.lo
  env : (go c' 0 (K - k0) p).len + 64 ≤ W.hi - W.lo → Simd.Env W { A with tok := A.tok + k0 } (K - k0) (go c' 0 (K - k0) p)
  none : ¬ (go c' 0 (K - k0) p).len + 64 ≤ W.hi - W.lo → K = k0
  ll : p.ll = (upto c k0).ll
  sym : p.sym = (upto c k0).sym
  esc : p.esc = (upto c k0).esc
  bit : p.bit = (upto c k0).bit
  esc' : (go c' 0 (K - k0) p).esc = (upto c K).esc
  bit' : (go c' 0 (K - k0) p).bit = (upto c K).bit
  start : p = from_ W c k0 m0
  final : ∀ m, Simd.Final W c' (K - k0) p m1 m → Run.Final W c C n k0 m0 m K
theorem Env.begin {W : World} {A : Adrs} {L : Lens} {C n k0 K : Nat} {m0 m1 : Nat → Byte} {f d : Bool} {p : Pos} (E : Env W m0 A L C n k0) (Z : Fits L (A.chunk f d m0) n) (hp : p = from_ W (A.chunk f d m0) k0 m0) (hk : k0 ≤ K) (hK : K ≤ n)
    (len : p.len ≤ W.hi - W.lo) (room : K = k0 ∨ (upto (A.chunk f d m0) K).len + p.len + 64 ≤ W.hi - W.lo + (upto (A.chunk f d m0) k0).len)
    (lit : p.lit + (upto (A.chunk f d m0) K).lit + 64 ≤ L.lit + (upto (A.chunk f d m0) k0).lit)
    (S : Sound ((A.chunk f d m0).from k0) (K - k0) p (m0 W.lo)) (M : Cut C m0 m1)
    (cut : K < n → num m1 C 232 = (upto (A.chunk f d m0) K).ll ∧ num m1 C 240 = (upto (A.chunk f d m0) K).sym ∧ num m1 C 248 = (upto (A.chunk f d m0) K).esc ∧
      num m1 C 256 = (upto (A.chunk f d m0) K).bit) :
    Begin W A (A.chunk f d m0) ({ A with tok := A.tok + k0 }.chunk f d m1) C n k0 K m0 m1 p := by
  have e := E.agree M (N := K - k0) (F := go ((A.chunk f d m0).from k0) 0 (K - k0) p) (f := f) (d := d)
  have ⟨b1, b2, b3⟩ := between (c := A.chunk f d m0) hk (le m0 W.tlo 8) (le m0 (W.tlo + 8) 8) (le m0 (W.tlo + 16) 8)
  rw [show start (A.chunk f d m0) k0 _ _ _ = p from hp.symm] at b1 b2 b3
  rw [show le m0 W.tlo 8 = p.len by rw [hp]; rfl] at b2
  rw [show le m0 (W.tlo + 8) 8 = p.lit by rw [hp]; rfl] at b3
  have p1 : p.ll = (upto (A.chunk f d m0) k0).ll := by rw [hp]; rfl
  have p2 : p.sym = (upto (A.chunk f d m0) k0).sym := by rw [hp]; rfl
  have p3 : p.esc = (upto (A.chunk f d m0) k0).esc := by rw [hp]; rfl
  have p4 : p.bit = (upto (A.chunk f d m0) k0).bit := by rw [hp]; rfl
  have u := upto_le (c := A.chunk f d m0) hK
  have v := upto_le (c := A.chunk f d m0) hk
  obtain ⟨s1, s2, s3, s4⟩ := b1
  obtain ⟨z1, z2, z3, z4, z5⟩ := Z
  have u1 := u.ll; have u2 := u.sym; have u3 := u.esc; have u4 := u.bit
  have v5 := v.lit; have v6 := v.len
  have top : (go ((A.chunk f d m0).from k0) 0 (K - k0) p).len ≤ W.hi - W.lo := by
    rcases room with rfl | room
    · rw [Nat.sub_self]; exact len
    · omega
  generalize hF : go ((A.chunk f d m0).from k0) 0 (K - k0) p = F at *
  have e := e (by omega) (by omega) (by omega) (by omega) (by omega) (by omega)
  have g := (e.go (k := 0) (m := K - k0) (p := p) (by omega) (hF ▸ ⟨Nat.le_refl _, Nat.le_refl _, Nat.le_refl _, Nat.le_refl _, Nat.le_refl _, Nat.le_refl _⟩)).1.trans hF
  obtain ⟨t1, t2, t3⟩ := E.top; have rc := E.record; have t6 := E.dst; have t9 := E.dc; have t5 := E.st
  refine ⟨?_, by rw [g]; exact top, fun hr => ?_, fun hr => ?_, p1, p2, p3, p4, by rw [g]; exact s3, by rw [g]; exact s4, hp, fun m h => ?_⟩
  · rw [M W.lo (by omega)]; exact e.sound hF.symm S
  · rw [g] at hr ⊢
    refine ⟨⟨t1, t2⟩, E.st, E.apart, fun a w r h => ?_, by omega, fun a w h h' => E.tok a w ?_ ?_, fun a w h h' => E.ll a w h ?_, fun a w h h' => E.sym a w h ?_, fun a w h h' => E.esc a w h ?_, fun a w h h' => E.raw a w h ?_, fun a w h h' => E.lit a w h ?_⟩
    · have := E.sep a w r h; exact ⟨this.1, this.2.1, this.2.2.1⟩
    all_goals dsimp only at h h'; omega
  · rw [g] at hr; omega
  · unfold Run.Final; rw [← hp, hF]
    exact .inr ⟨hk, hK, by omega, m1, M, cut, e.final hF.symm h⟩

theorem at_byte {m m0 : Nat → Byte} {a B i : Nat} {v : Byte} (hm : m = m0) (h : a = B + i) (hv : m0 (B + i) = v) : le m a 1 = v.toNat := by rw [hm, h, le_one, hv]
/-- The load of a byte of a stream, or of a number of the table: the address is in a buffer, and `v` is what is there. -/
macro "xq" r:term "," v:term : tactic => `(tactic| (
  refine Run.i ?_ ?_
  · run_ok; try simp only [Fin.isValue, Fin.reduceEq, ite_true, ite_false]
    nw; exact .inr (.inr $r)
  run_next; try simp only [Fin.isValue, Fin.reduceEq, ite_true, ite_false]
  nw; rw [$v:term]))
/-- The load of a number of the record, or a compare with it. -/
macro "xc" h:term : tactic => `(tactic| (
  refine Run.i ?_ ?_
  · run_ok; nw; exact .inl (.inr (.inr ⟨by omega, by omega, by omega⟩))
  run_next; nw; rw [$h:term]))
end Run

/-! ### What the result's slot has -/
/-- Whether an instruction leaves the result alone. -/
def leaves : I → Bool | .result _ | .resb _ => false | _ => true
/-- Whether code from the labels `S` never writes the result, and stays there. -/
def quiet {L : Type} (S : L → Bool) : Ln L → Bool
  | .i i => leaves i | .jcc _ l | .jmp l => S l | .ret => true
theorem set_rt (s : St) (d : R) (v : Nat) : (s.set d v).rt = s.rt := (set_same s d v).2.2.2.2.1
theorem setx_rt (s : St) (d : X) (v : Nat → Byte) : (s.setx d v).rt = s.rt := by cases d <;> rfl
theorem next_rt (W : World) (s : St) (i : I) (h : leaves i = true) : (next W s i).rt = s.rt := by
  cases i
  case result x => cases h
  case resb r => cases h
  case dec z d => cases z <;> exact set_rt ..
  case neon o =>
    have l : ∀ (m : Nat → Byte) (x : List X) (s : St) (a : Nat), (s.ldm m x a).rt = s.rt := fun m x => by
      induction x with | nil => intro _ _; rfl | cons _ _ ih => intro s a; exact (ih _ _).trans (setx_rt ..)
    cases o <;> simp only [next, N.next, set_rt, setx_rt, l]
  case avx z => cases z <;> first | rfl | exact set_rt ..
  case avx2 o => cases o <;> simp only [next, Y.next, set_rt, setx_rt]
  all_goals simp only [next, set_rt, setx_rt]
theorem _root_.Minlz.Asm.Run.still {L : Type} {code : L → List (Ln L)} {S : L → Bool} (hS : ∀ l, S l = true → (code l).all (quiet S) = true) {W : World} {Q : St → Prop} {c t} (h : Asm.Run code W Q c t) :
    c.all (quiet S) = true → Asm.Run code W (fun u => Q u ∧ u.rt = t.rt) c t := by
  induction h with
  | ret h => intro _; exact .ret ⟨h, rfl⟩
  | i o _ ih =>
    intro a; simp only [List.all_cons, Bool.and_eq_true] at a
    have := ih a.2
    rw [next_rt _ _ _ a.1] at this
    exact .i o this
  | jmp _ ih => intro a; simp only [List.all_cons, Bool.and_eq_true] at a; exact .jmp (ih (hS _ a.1))
  | taken o _ ih => intro a; simp only [List.all_cons, Bool.and_eq_true] at a; exact .taken o (ih (hS _ a.1))
  | not o _ ih => intro a; simp only [List.all_cons, Bool.and_eq_true] at a; exact .not o (ih a.2)
end Minlz.Simd
