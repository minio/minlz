import Minlz.Huffman.PackVertical
import Minlz.Spec.HuffmanEncode
/-! The encoder of Huffman blocks on amd64: what its two functions that pack codes share. Both have the same loops around blocks of 512 and of 128 codes, and
differ in what makes one block, and in the codes that are not in blocks. -/
namespace Minlz.Huffman.Packs
open Minlz.Asm
set_option linter.unusedSimpArgs false
variable {Lab : Type} {code : Lab → List (Ln Lab)} {W : World} {Q : St → Prop} {K : St → Prop} {m0 m : Nat → Byte} {D S n w d base p a b : Nat}

/-- A rank less the lowest one; and zeros after the last one. -/
abbrev cod (m0 : Nat → Byte) (S base j : Nat) : Byte := BitVec.ofNat 8 ((m0 (S + j)).toNat - base)
def codz (m0 : Nat → Byte) (S n base j : Nat) : Byte := if j < n then cod m0 S base j else 0
/-- `n` ranks at `S`, from `base` on and `2^d` of them, and room for their codes at `D`. `m0` is the memory before. -/
structure Ranks (W : World) (m0 : Nat → Byte) (D S n d base : Nat) : Prop where
  hd : 2 ≤ d ∧ d ≤ 8
  rd : ∀ a l, S ≤ a → a + l ≤ S + n → Rd W a l
  buf : W.lo ≤ D ∧ D + (n * d + 7) / 8 ≤ W.hi
  top : S + n < 281474976710656 ∧ D + (n * d + 7) / 8 < 281474976710656
  apart : S + n ≤ D ∨ D + (n * d + 7) / 8 ≤ S
  bs : base < 256
  codes : ∀ j, j < n → base ≤ (m0 (S + j)).toNat ∧ (m0 (S + j)).toNat < base + 2 ^ d
theorem Ranks.wr (I : Ranks W m0 D S n d base) (a l : Nat) (h1 : D ≤ a) (h2 : a + l ≤ D + (n * d + 7) / 8) (_ : 0 < l) : Wr W a l := by have := I.buf; exact .inl (by omega)
theorem Ranks.at (I : Ranks W m0 D S n d base) (H : ∀ i, i < D ∨ D + (n * d + 7) / 8 ≤ i → m i = m0 i) (i : Nat) (h : i < n) : m (S + i) = m0 (S + i) := by
  have := I.apart; exact H _ (by omega)
theorem split8 (h : p % 8 = 0) (le : p ≤ n) : p * d / 8 + ((n - p) * d + 7) / 8 = (n * d + 7) / 8 := by
  obtain ⟨q, rfl⟩ : ∃ q, p = 8 * q := ⟨p / 8, by omega⟩
  obtain ⟨r, rfl⟩ : ∃ r, n = 8 * q + r := ⟨n - 8 * q, by omega⟩
  rw [Nat.add_sub_cancel_left, Nat.add_mul, Nat.mul_assoc]; omega
/-- After the first `p` ranks. -/
theorem Ranks.more (I : Ranks W m0 D S n d base) (h : p % 8 = 0) (le : p ≤ n) (H : ∀ i, i < D ∨ D + p * d / 8 ≤ i → m i = m0 i) : Ranks W m (D + p * d / 8) (S + p) (n - p) d base := by
  have e := split8 (d := d) h le
  have at' := I.at fun i hi => H i (by omega)
  obtain ⟨hd, rd, buf, top, ap, bs, codes⟩ := I
  exact ⟨hd, fun a l h1 h2 => rd a l (by omega) (by omega), by omega, by omega, by omega, bs, fun j hj => by rw [Nat.add_assoc, at' _ (by omega)]; exact codes _ (by omega)⟩
/-- The codes that are packed are the ranks less `base`. -/
theorem cod_ok (I : Ranks W m0 D S n d base) {j : Nat} (h : j < n) : (cod m0 S base j).toNat = (m0 (S + j)).toNat - base ∧ (cod m0 S base j).toNat < 2 ^ d := by
  have := I.codes j h; have := (m0 (S + j)).isLt; have := Nat.two_pow_pos d
  rw [BitVec.toNat_ofNat, Nat.mod_eq_of_lt (by omega)]; omega
theorem codz_lt (I : Ranks W m0 D S n d base) (j : Nat) : (codz m0 S n base j).toNat < 2 ^ d := by
  unfold codz; split
  · next h => exact (cod_ok I h).2
  · exact Nat.two_pow_pos d

/-! ### Rows of codes, bit by bit -/
theorem bt_get {b : Byte} {t : Nat} : bt b t = (b.getLsbD t).toNat := bt_test
theorem bt_or {a b : Byte} {t : Nat} : bt (a ||| b) t = if bt a t = 0 then bt b t else 1 := by
  simp only [bt_get, BitVec.getLsbD_or]; cases a.getLsbD t <;> simp
def maskByte (left : Bool) (k : Nat) : Byte := BitVec.ofNat 8 (if left then 255 * 2 ^ k else 255 / 2 ^ k)
def Masked (left : Bool) (k : Nat) : Prop := 0 < k ∧ k < if left then 8 else 7
instance {l k} : Decidable (Masked l k) := inferInstanceAs (Decidable (_ ∧ _))
theorem mask_bit : ∀ l k t, k < 8 → t < 8 → (maskByte l k).getLsbD t = if l then decide (k ≤ t) else decide (t + k < 8) := by
  intro l k t hk ht; revert l; revert t; revert k; decide
/-- For each register and bit of a lane, the row and the bit that it is a copy of. Row 8 has zeros, and of row 9 nothing is known. -/
abbrev Tags := Nat → Nat → Nat × Nat
/-- `X x j` is byte `j` of register `x`, and `C` has the rows. -/
def Rep (z : Nat) (C : Nat → Nat → Byte) (T : Tags) (X : Nat → Nat → Byte) : Prop := ∀ x j t, x < 32 → j < z → t < 8 → (T x t).1 < 9 → bt (X x j) t = bt (C (T x t).1 j) (T x t).2
/-- The rows of `z` lanes, from code `a` on. -/
def rowsAt (m0 : Nat → Byte) (S w base a r j : Nat) : Byte := if r < 8 then cod m0 S base (a + r * w + j) else 0
/-- Registers with the right copies have the output. -/
theorem Rep.out {b di i j z : Nat} {T : Tags} {X : Nat → Nat → Byte} (R : Rep z (rowsAt m0 S w base (b * (8 * w) + di)) T X) (hw : Fits w z) (h2 : 2 ≤ d) (h7 : d ≤ 7) (dz : di % z = 0) (lt : di < w) {o : Nat} (ho : o < 32) (hi : i < d)
    (tg : ∀ t, t < 8 → T o t = ((8 * i + t) / d, (8 * i + t) % d)) (hj : j < z) : X o j = vbyte w d (cod m0 S base) (b * (w * d) + di + i * w + j) := by
  have r := at_row (b := b) hw h2 h7 dz lt hi hj
  refine bt_ext fun t ht => ?_
  have tg := tg t ht
  have l : (8 * i + t) / d < 8 := by rw [Nat.div_lt_iff_lt_mul (by omega)]; omega
  have q := R o j t ho hj ht (by rw [tg]; dsimp only; omega)
  rw [q, tg, vbyte, bt_by ht (by exact bt_lt), vcode, r.1, r.2.1, r.2.2, rowsAt]
  dsimp only; rw [ite_eq_left l]
  exact congrArg (fun k => bt (cod m0 S base k) _) (by omega)

/-! ### Blocks -/
/-- Whole blocks, of `8 w` codes each. -/
structure Whole (n w d : Nat) : Prop where
  hw : w = 16 ∨ w = 64
  hd : 2 ≤ d ∧ d ≤ 7
  hn : n % (8 * w) = 0
/-- `b` blocks are done. `s0` is the state before, and `c` counts the blocks that are left. `K` is what the registers for the constants have. -/
structure At (K : St → Prop) (m0 : Nat → Byte) (D S n w d base : Nat) (c : Asm.R) (s0 : St) (b : Nat) (s : St) : Prop where
  ax : s.ax = D + b * (w * d)
  cx : s.cx = S + b * (8 * w)
  const : K s
  left : (s.get c + b) * (8 * w) = n ∧ 0 < s.get c
  out : ∀ i, i < b * (w * d) → s.m (D + i) = vbyte w d (cod m0 S base) i
  keep : ∀ i, i < D ∨ D + n * d / 8 ≤ i → s.m i = m0 i
  rest : ∀ r, r ≠ .ax → r ≠ .cx → r ≠ c → s.get r = s0.get r
/-- All blocks are done. -/
structure Ended (K : St → Prop) (m0 : Nat → Byte) (D S n w d base : Nat) (c : Asm.R) (s0 s : St) : Prop where
  ax : s.ax = D + n * d / 8
  cx : s.cx = S + n
  const : K s
  out : ∀ i, i < n * d / 8 → s.m (D + i) = vbyte w d (cod m0 S base) i
  keep : ∀ i, i < D ∨ D + n * d / 8 ≤ i → s.m i = m0 i
  rest : ∀ r, r ≠ .ax → r ≠ .cx → r ≠ c → s.get r = s0.get r
/-- `K` does not say anything of what the loops count with. -/
def Steady (K : St → Prop) : Prop := ∀ u t : St, K u → (∀ r, r ≠ .ax → r ≠ .cx → r ≠ .bx → r ≠ .si → t.get r = u.get r) → t.x0 = u.x0 → t.zs = u.zs → K t
/-- The code `body` makes one block, and leaves all registers for numbers alone. -/
def Makes (code : Lab → List (Ln Lab)) (W : World) (Q : St → Prop) (K : St → Prop) (m0 : Nat → Byte) (D S n w d base : Nat) (body : List (Ln Lab)) : Prop :=
  ∀ {b : Nat} {s : St} {c' : List (Ln Lab)}, b * (8 * w) + 8 * w ≤ n → s.ax = D + b * (w * d) → s.cx = S + b * (8 * w) → K s → (∀ i, i < b * (w * d) → s.m (D + i) = vbyte w d (cod m0 S base) i) →
    (∀ i, i < D ∨ D + n * d / 8 ≤ i → s.m i = m0 i) → (∀ u, (∀ r, u.get r = s.get r) → K u → (∀ i, i < (b + 1) * (w * d) → u.m (D + i) = vbyte w d (cod m0 S base) i) →
      (∀ i, i < D ∨ D + n * d / 8 ≤ i → u.m i = m0 i) → Run code W Q c' u) → Run code W Q (body ++ c') s
def endI (d w : Nat) (c : Asm.R) (l le : Lab) : List (Ln Lab) := [.i (.add .q .cx .cx (.i (8 * w))), .i (.add .q .ax .ax (.i (w * d))), .i (.dec .q c), .jcc .ne l, .jmp le]
theorem in_out (V : Whole n w d) (hb : b * (8 * w) + 8 * w ≤ n) : (b + 1) * (w * d) ≤ n * d / 8 := by
  have := Nat.mul_le_mul_right d hb
  rw [← Nat.succ_mul, show (b + 1) * (8 * w) * d = 8 * ((b + 1) * (w * d)) by simp only [Nat.mul_assoc, Nat.mul_left_comm]] at this; omega
theorem loop_ok (V : Whole n w d) (top : S + n < 281474976710656 ∧ D + n * d / 8 < 281474976710656) (KS : Steady K) {c : Asm.R} (hc : c = .bx ∨ c = .si) {body : List (Ln Lab)} {l le : Lab} (hl : code l = body ++ endI d w c l le)
    (B : Makes code W Q K m0 D S n w d base body) {s0 : St} (g : ∀ s, Ended K m0 D S n w d base c s0 s → Run code W Q (code le) s) :
    ∀ (μ : Nat) {b : Nat} {s : St}, s.get c = μ → At K m0 D S n w d base c s0 b s → Run code W Q (code l) s := by
  intro μ
  induction μ using Nat.strongRecOn with
  | _ μ ih =>
  intro b s hμ A
  obtain ⟨ax, cx, const, ⟨left, pos⟩, out, keep, rest⟩ := A
  have w0 : 0 < w := by have := V.hw; omega
  have hb : b * (8 * w) + 8 * w ≤ n := by
    have := Nat.mul_le_mul_right (8 * w) (show b + 1 ≤ s.get c + b by omega); rw [left, Nat.succ_mul] at this; exact this
  rw [hl]
  refine B hb ax cx const out keep fun u hr const dn keep => ?_
  have ax := (hr .ax).trans ax; have cx := (hr .cx).trans cx; have rest := fun r a b c => (hr r).trans (rest r a b c)
  rw [← hr c] at left pos hμ
  dsimp only [St.get] at ax cx
  have e1 : (b + 1) * (w * d) = b * (w * d) + w * d := Nat.succ_mul ..
  have e2 : (b + 1) * (8 * w) = b * (8 * w) + 8 * w := Nat.succ_mul ..
  have hz := in_out V hb
  have step : ∀ t : St, t.ax = u.ax + w * d → t.cx = u.cx + 8 * w → t.x0 = u.x0 → t.zs = u.zs → t.m = u.m → t.get c + 1 = u.get c → (∀ r, r ≠ .ax → r ≠ .cx → r ≠ c → t.get r = u.get r) →
      (0 < t.get c → Run code W Q (code l) t) ∧ (t.get c = 0 → Run code W Q (code le) t) := fun t hax hcx hx hzs hm hct hr => by
    have const := KS u t const (fun r h1 h2 h3 h4 => hr r h1 h2 (by rcases hc with rfl | rfl <;> assumption)) hx hzs
    refine ⟨fun p => ih (t.get c) (by omega) rfl (b := b + 1) ⟨by omega, by omega, const, ⟨by rw [← left]; congr 1; omega, p⟩, by rw [hm]; exact dn, by rw [hm]; exact keep, fun r a b c => (hr r a b c).trans (rest r a b c)⟩, fun p => g t ?_⟩
    have n' : (b + 1) * (8 * w) = n := by rw [← left]; congr 1; omega
    have z' : n * d / 8 = (b + 1) * (w * d) := by
      rw [← n', show (b + 1) * (8 * w) * d = 8 * ((b + 1) * (w * d)) by simp only [Nat.mul_assoc, Nat.mul_left_comm]]; exact Nat.mul_div_cancel_left _ (by decide)
    exact ⟨by omega, by omega, const, fun i hi => by rw [hm]; exact dn i (by omega), by rw [hm]; exact keep, fun r a b c => (hr r a b c).trans (rest r a b c)⟩
  have small : u.get c ≤ n := by
    have := Nat.le_mul_of_pos_right (u.get c + b) (show 0 < 8 * w by omega); omega
  unfold endI
  clear out dn keep rest ih g B hr KS
  rcases hc with rfl | rfl <;> dsimp only [St.get] at pos left small
  all_goals
    x1; x1; x1
    refine Run.br _ rfl (fun c => ?_) fun c => .jmp ?_
    · simp only [Bool.not_eq_true', decide_eq_false_iff_not] at c
      refine (step _ ?_ ?_ ?_ ?_ ?_ ?_ ?_).1 ?_
      all_goals first
        | exact rfl
        | (dsimp only [St.get]; omega)
        | (intro r a b c; cases r <;> first | rfl | exact absurd rfl a | exact absurd rfl b | exact absurd rfl c)
    · simp only [Bool.not_eq_false', decide_eq_true_eq] at c
      refine (step _ ?_ ?_ ?_ ?_ ?_ ?_ ?_).2 ?_
      all_goals first
        | exact rfl
        | (dsimp only [St.get]; omega)
        | (intro r a b c; cases r <;> first | rfl | exact absurd rfl a | exact absurd rfl b | exact absurd rfl c)
/-- The blocks of one size, if there are any. -/
theorem blocks_ok (V : Whole p w d) (top : S + p < 281474976710656 ∧ D + p * d / 8 < 281474976710656) (KS : Steady K) {c : Asm.R} (hc : c = .bx ∧ w = 64 ∨ c = .si ∧ w = 16) {body : List (Ln Lab)} {l le : Lab}
    (hl : code l = body ++ endI d w c l le) (B : Makes code W Q K m0 D S p w d base body) {s : St} (ax : s.ax = D) (cx : s.cx = S) (cp : s.get c = p) (const : K s) (hm : s.m = m0)
    (g : ∀ u, Ended K m0 D S p w d base c s u → Run code W Q (code le) u) : Run code W Q [.i (.avx2 (.shr c (if w = 64 then 9 else 7))), .jcc .e le, .jmp l] s := by
  have cw : 2 ^ (if w = 64 then 9 else 7) = 8 * w := by rcases hc with ⟨_, rfl⟩ | ⟨_, rfl⟩ <;> rfl
  have w0 : 0 < 8 * w := by have := V.hw; omega
  have pe : p / (8 * w) * (8 * w) = p := Nat.div_mul_cancel (Nat.dvd_of_mod_eq_zero V.hn)
  refine .i trivial ?_
  dsimp only [next, Y.next]; rw [cw, cp]
  have F : ∀ u : St, u = ((s.set c (p / (8 * w))).fl (some (decide (p / (8 * w) = 0))) none) → u.ax = D ∧ u.cx = S ∧ u.get c = p / (8 * w) ∧ u.m = m0 ∧ K u ∧ ∀ r, r ≠ .ax → r ≠ .cx → r ≠ c → u.get r = s.get r := fun u hu => by
    have rs : ∀ r, r ≠ c → u.get r = s.get r := fun r h => by subst hu; rcases hc with ⟨rfl, _⟩ | ⟨rfl, _⟩ <;> cases r <;> first | rfl | exact absurd rfl h
    refine ⟨(rs .ax (by rcases hc with ⟨rfl, _⟩ | ⟨rfl, _⟩ <;> decide)).trans ax, (rs .cx (by rcases hc with ⟨rfl, _⟩ | ⟨rfl, _⟩ <;> decide)).trans cx, ?_, ?_, KS s u const (fun r _ _ h3 h4 => rs r (by rcases hc with ⟨rfl, _⟩ | ⟨rfl, _⟩ <;> assumption)) ?_ ?_, fun r _ _ h => rs r h⟩
    all_goals subst hu; rcases hc with ⟨rfl, _⟩ | ⟨rfl, _⟩ <;> first | rfl | exact hm
  refine Run.br (decide (p / (8 * w) = 0)) rfl ?_ ?_
  all_goals
    intro q
    obtain ⟨uax, ucx, uc', um, uk, ur⟩ := F _ rfl
    generalize ((s.set c (p / (8 * w))).fl (some (decide (p / (8 * w) = 0))) none) = u at *
  · have q : p / (8 * w) = 0 := of_decide_eq_true q
    have p0 : p = 0 := by rw [q, Nat.zero_mul] at pe; exact pe.symm
    subst p0
    exact g u ⟨by rw [uax, Nat.zero_mul]; rfl, ucx, uk, fun i hi => by rw [Nat.zero_mul] at hi; exact absurd hi (Nat.not_lt_zero _), fun i _ => by rw [um], ur⟩
  · have q : p / (8 * w) ≠ 0 := of_decide_eq_false q
    exact .jmp (loop_ok V top KS (hc.imp And.left And.left) hl B g _ (b := 0) rfl ⟨by rw [uax, Nat.zero_mul, Nat.add_zero], by rw [ucx, Nat.zero_mul, Nat.add_zero], uk, ⟨by rw [uc', Nat.add_zero]; exact pe, by rw [uc']; exact Nat.pos_of_ne_zero q⟩,
      fun i hi => by rw [Nat.zero_mul] at hi; exact absurd hi (Nat.not_lt_zero _), fun i _ => by rw [um], ur⟩)

/-! ### All of it -/
/-- All `n` codes are done that follow each other, and bits after them are zeros. -/
structure NEnd (m0 : Nat → Byte) (D S n d base : Nat) (m : Nat → Byte) : Prop where
  out : ∀ i, i < (n * d + 7) / 8 → m (D + i) = nbyte d (codz m0 S n base) i
  keep : ∀ a, a < D ∨ D + (n * d + 7) / 8 ≤ a → m a = m0 a
/-- What it leaves, of `n` ranks: `a` in blocks of 512, `b` in blocks of 128. -/
abbrev Left (m0 m : Nat → Byte) (D S n a b d base : Nat) : Prop := FlatCodes d base n a b (fun j => m0 (S + j)) fun i => m (D + i)
/-- Codes of 8 bits are never in blocks. -/
def Parts (n a b d : Nat) : Prop := a % 512 = 0 ∧ b % 128 = 0 ∧ a + b ≤ n ∧ (d = 8 → a = 0 ∧ b = 0)
theorem Left.of (ha : a % 512 = 0) (v512 : Packed (fun i => m (D + i)) (vert 64 d) d base a fun j => m0 (S + j)) (v128 : Packed (fun i => m (D + a * d / 8 + i)) (vert 16 d) d base b fun j => m0 (S + a + j)) {m1 : Nat → Byte}
    (I : Ranks W m1 (D + a * d / 8 + b * d / 8) (S + a + b) (n - a - b) d base) (E : NEnd m1 (D + a * d / 8 + b * d / 8) (S + a + b) (n - a - b) d base m) (same : ∀ j, j < n - a - b → m1 (S + a + b + j) = m0 (S + a + b + j)) (hb : b % 8 = 0) : Left m0 m D S n a b d base := by
  have e : (a + b) * d / 8 = a * d / 8 + b * d / 8 := by
    obtain ⟨q, rfl⟩ : ∃ q, a = 8 * q := ⟨a / 8, by omega⟩
    rw [Nat.add_mul, Nat.mul_assoc]; omega
  have nat : Packed (fun i => m (D + a * d / 8 + b * d / 8 + i)) (natural d) d base (n - a - b) fun j => m0 (S + a + b + j) :=
    natural_all I.hd.1 E.out fun j hj => by unfold codz; rw [ite_eq_left hj, ← same j hj]; exact cod_ok I hj
  have un := fun i => natural_rest (i := i) I.hd.1 E.out fun j hj => ite_eq_right (by omega)
  refine ⟨v512, ?_, ?_, ?_⟩
  all_goals simp only [e, ← Nat.sub_sub, ← Nat.add_assoc]; assumption
theorem packed_of (I : Ranks W m0 D S n d base) (V : Whole p w d) (le : p ≤ n) {m' : Nat → Byte} {r : Nat → Byte} (o : ∀ i, i < p * d / 8 → m' i = vbyte w d (cod m0 S base) i) (e : ∀ j, j < p → r j = m0 (S + j)) :
    Packed m' (vert w d) d base p r := vert_packed V.hw V.hd.1 V.hd.2 V.hn o fun j hj => by rw [e j hj]; exact cod_ok I (by omega)
/-- No blocks. -/
theorem Left.none (I : Ranks W m0 D S n d base) (E : NEnd m0 D S n d base m) : Left m0 m D S n 0 0 d base :=
  .of (W := W) (m1 := m0) rfl (fun j hj => absurd hj (Nat.not_lt_zero _)) (fun j hj => absurd hj (Nat.not_lt_zero _)) (by simpa using I) (by simpa using E) (fun _ _ => rfl) rfl
/-- Blocks of 512, blocks of 128, and then the others, which the code at `l3` packs. -/
theorem all_ok (I : Ranks W m0 D S n d base) (P : Parts n a b d) (h7 : d ≤ 7) (KS : Steady K) {b1 b2 : List (Ln Lab)} {l1 l3 v1 v2 : Lab}
    (c1 : code l1 = b1 ++ endI d 64 .bx l1 v1) (c2 : code v1 = [.i (.avx2 (.shr .si 7)), .jcc .e l3, .jmp v2]) (c3 : code v2 = b2 ++ endI d 16 .si v2 l3)
    (B1 : Makes code W Q K m0 D S a 64 d base b1) (B2 : ∀ m, (∀ i, i < D ∨ D + a * d / 8 ≤ i → m i = m0 i) → Makes code W Q K m (D + a * d / 8) (S + a) b 16 d base b2) {s : St} (dx : s.dx = n - a - b)
    (nat : ∀ (m : Nat → Byte) (u : St), Ranks W m (D + a * d / 8 + b * d / 8) (S + a + b) (n - a - b) d base → (∀ i, i < D ∨ D + (a * d / 8 + b * d / 8) ≤ i → m i = m0 i) → u.ax = D + a * d / 8 + b * d / 8 → u.cx = S + a + b → u.dx = n - a - b → K u → u.m = m →
      (∀ r, r ≠ .ax → r ≠ .cx → r ≠ .bx → r ≠ .si → u.get r = s.get r) → (∀ v : St, NEnd m (D + a * d / 8 + b * d / 8) (S + a + b) (n - a - b) d base v.m → Left m0 v.m D S n a b d base) → Run code W Q (code l3) u)
    (ax : s.ax = D) (cx : s.cx = S) (bx : s.bx = a) (si : s.si = b) (const : K s) (hm : s.m = m0) : Run code W Q [.i (.avx2 (.shr .bx 9)), .jcc .e v1, .jmp l1] s := by
  obtain ⟨ha, hb, hab, -⟩ := P
  have hd := I.hd; have top := I.top
  have V1 : Whole a 64 d := ⟨.inr rfl, ⟨hd.1, h7⟩, by omega⟩
  have V2 : Whole b 16 d := ⟨.inl rfl, ⟨hd.1, h7⟩, by omega⟩
  have z1 := split8 (d := d) (p := a) (n := n) (by omega) (by omega)
  have z2 := split8 (d := d) (p := b) (n := n - a) (by omega) (by omega)
  refine blocks_ok V1 (by omega) KS (.inl ⟨rfl, rfl⟩) c1 B1 ax cx bx const hm fun u1 E1 => ?_
  have I1 := I.more (m := u1.m) (p := a) (by omega) (by omega) E1.keep
  rw [c2]
  refine blocks_ok V2 (by omega) KS (.inr ⟨rfl, rfl⟩) c3 (B2 _ E1.keep) E1.ax E1.cx ((E1.rest .si (by decide) (by decide) (by decide)).trans si) E1.const rfl fun u2 E2 => ?_
  have I2 := I1.more (m := u2.m) (p := b) (by omega) (by omega) E2.keep
  have r1 := I.at (m := u1.m) fun i hi => E1.keep i (by omega)
  have r2 := I1.at (m := u2.m) fun i hi => E2.keep i (by omega)
  refine nat _ u2 I2 (fun i hi => (E2.keep i (by omega)).trans (E1.keep i (by omega))) E2.ax E2.cx ((E2.rest .dx (by decide) (by decide) (by decide)).trans ((E1.rest .dx (by decide) (by decide) (by decide)).trans dx)) E2.const rfl
    (fun r h1 h2 h3 h4 => (E2.rest r h1 h2 h4).trans (E1.rest r h1 h2 h3)) fun v E => ?_
  refine .of (by omega) (packed_of I V1 (by omega) (fun i hi => ?_) fun j _ => rfl) (packed_of I1 V2 (by omega) (fun i hi => ?_) fun j hj => ?_) I2 E (fun j hj => ?_) (by omega)
  · rw [E.keep _ (by omega), E2.keep _ (by omega)]; exact E1.out i hi
  · rw [E.keep _ (by omega)]; exact E2.out i hi
  · rw [Nat.add_assoc, r1 _ (by omega)]
  · rw [show S + a + b + j = S + a + (b + j) by omega, r2 _ (by omega), Nat.add_assoc, r1 _ (by omega)]
end Minlz.Huffman.Packs
