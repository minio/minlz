import Minlz.Elements
import Minlz.Simd.Count.Sums
/-! Sums and maxima of all elements up to each, as the AVX-512 loops make them: by shifts of 1, 2, 4 and 8 elements. The maxima are of places:
they say which operation was the last one that has an offset. -/
namespace Minlz.AMD64
open Minlz.Asm (sum)
open Minlz.Simd (sum_add sum_le sum_congr sum_rows)

/-- `f i`, `f (i - 1)`, ... together, `m` of them, or as many as there are. -/
def win {α : Type} (op : α → α → α) (e : α) (f : Nat → α) : Nat → Nat → α
  | 0, _ => e
  | m + 1, i => op (win op e f m i) (if m ≤ i then f (i - m) else e)
theorem win_add {α : Type} {op : α → α → α} {e : α} (assoc : ∀ a b c, op (op a b) c = op a (op b c)) (id : ∀ a, op a e = a) (f : Nat → α) (m n i : Nat) :
    win op e f (m + n) i = op (win op e f m i) (if m ≤ i then win op e f n (i - m) else e) := by
  induction n with
  | zero => simp [win, id]
  | succ n ih =>
    rw [← Nat.add_assoc, win, ih, assoc]; congr 1
    by_cases h : m ≤ i
    · rw [ite_eq_left h, ite_eq_left h, win]; congr 1
      by_cases h' : m + n ≤ i
      · rw [ite_eq_left h', ite_eq_left (by omega), show i - (m + n) = i - m - n by omega]
      · rw [ite_eq_right h', ite_eq_right (by omega)]
    · rw [ite_eq_right h, ite_eq_right h, ite_eq_right (by omega), id]
theorem win_sum (f : Nat → Nat) (m i : Nat) (h : i < m) : win (· + ·) 0 f m i = sum f (i + 1) := by
  have k : ∀ m i, m ≤ i + 1 → win (· + ·) 0 f m i + sum f (i + 1 - m) = sum f (i + 1) := by
    intro m; induction m with
    | zero => intro i _; simp [win]
    | succ m ih =>
      intro i h; rw [win, ite_eq_left (by omega), ← ih i (by omega), show i + 1 - m = (i - m) + 1 by omega, sum]
      rw [show i + 1 - (m + 1) = i - m by omega]; omega
  obtain ⟨d, rfl⟩ : ∃ d, m = i + 1 + d := ⟨m - (i + 1), by omega⟩
  induction d with
  | zero => have := k (i + 1) i (by omega); simpa [sum] using this
  | succ d ih => rw [← Nat.add_assoc, win, ih (by omega), ite_eq_right (by omega)]; rfl
theorem sum_mono (f : Nat → Nat) {m n : Nat} (h : m ≤ n) : sum f m ≤ sum f n := by
  obtain ⟨d, rfl⟩ : ∃ d, n = m + d := ⟨n - m, by omega⟩
  rw [sum_add]; omega

/-! ### Elements -/
theorem el_bin {op : Bin} {w n i : Nat} {x y : BitVec 512} (hw : op.op.1 = w) (hn : w * n = 512) (h0 : 0 < w) (hi : i < n) :
    el w (bin op 512 x y) i = (hw ▸ op.op.2 : BitVec w → BitVec w → BitVec w) (el w x i) (el w y i) := by
  subst hw
  have e : 512 / op.op.1 = n := by rw [← hn, Nat.mul_div_cancel_left _ h0]
  have l : ∀ v : BitVec 512, low 512 v = v := fun v => by simp [low]
  rw [bin, l, e, el_els h0 (by omega) hi]
theorem el_shi {op : Shi} {w n i k : Nat} {x : BitVec 512} (hw : op.op.1 = w) (hn : w * n = 512) (h0 : 0 < w) (hi : i < n) :
    el w (shi op x k) i = (hw ▸ op.op.2 : BitVec w → Nat → BitVec w) (el w x i) k := by
  subst hw
  have e : 512 / op.op.1 = n := by rw [← hn, Nat.mul_div_cancel_left _ h0]
  rw [shi, e, el_els h0 (by omega) hi]
theorem el_align {w n i k : Nat} {x y : BitVec 512} (hn : w * n = 512) (h0 : 0 < w) (hi : i < n) :
    el w (align w k x y) i = if i + k < n then el w y (i + k) else el w x (i + k - n) := by
  have e : 512 / w = n := by rw [← hn, Nat.mul_div_cancel_left _ h0]
  rw [align, e, el_els h0 (by omega) hi]
/-- Bytes of a quadword shifted by whole bytes. -/
theorem el_shl8 {x : BitVec 512} {m j : Nat} (hj : j < 64) : el 8 (shi .sllq x (8 * m)) j = if j % 8 < m then 0 else el 8 x (j - m) := by
  have a := el_el (w := 64) (v := 8) (i := j / 8) (j := j % 8) (x := shi .sllq x (8 * m)) (by omega)
  have s : el 64 (shi .sllq x (8 * m)) (j / 8) = el 64 x (j / 8) <<< (8 * m) := el_shi (w := 64) (n := 8) rfl rfl (by decide) (by omega)
  have e : el 8 (shi .sllq x (8 * m)) j = (shi .sllq x (8 * m)).extractLsb' (64 * (j / 8) + 8 * (j % 8)) 8 := by rw [el]; congr 1; omega
  rw [e, ← a, s]
  apply BitVec.eq_of_getLsbD_eq; intro k hk
  split
  · next c => simp [hk, show 8 * (j % 8) + k < 8 * m by omega]
  · next c =>
    simp only [el, BitVec.getLsbD_extractLsb', BitVec.getLsbD_shiftLeft, hk, decide_true, Bool.true_and, show 8 * (j % 8) + k < 64 by omega,
      show ¬ 8 * (j % 8) + k < 8 * m by omega, decide_false, Bool.not_false, show 8 * (j % 8) + k - 8 * m < 64 by omega]
    congr 1; omega

/-! ### Sums -/
/-- `v` has the numbers `f`, modulo the size of an element, in its first `n` elements. -/
def Has (w n : Nat) (v : BitVec 512) (f : Nat → Nat) : Prop := ∀ i, i < n → el w v i = BitVec.ofNat w (f i)
theorem Has.congr {w n : Nat} {v : BitVec 512} {f g : Nat → Nat} (h : Has w n v f) (e : ∀ i, i < n → f i = g i) : Has w n v g := fun i hi => by rw [h i hi, e i hi]
theorem Has.toNat {w n : Nat} {v : BitVec 512} {f : Nat → Nat} (h : Has w n v f) {i : Nat} (hi : i < n) (b : f i < 2 ^ w) : (el w v i).toNat = f i := by
  rw [h i hi, BitVec.toNat_ofNat, Nat.mod_eq_of_lt b]
/-- Within each quadword, sums of bytes: one step. -/
theorem sum8 {f : Nat → Nat} {m : Nat} {x : BitVec 512} (h : Has 8 64 x fun j => win (· + ·) 0 (fun i => f (j / 8 * 8 + i)) m (j % 8)) :
    Has 8 64 (bin .addb 512 x (shi .sllq x (8 * m))) fun j => win (· + ·) 0 (fun i => f (j / 8 * 8 + i)) (m + m) (j % 8) := by
  intro j hj
  rw [el_bin (w := 8) (n := 64) rfl rfl (by decide) hj, el_shl8 hj]
  show el 8 x j + _ = _
  rw [h j hj]; dsimp only; rw [win_add (fun _ _ _ => Nat.add_assoc ..) (fun _ => rfl), BitVec.ofNat_add]; congr 1
  split
  · next c => rw [ite_eq_right (by omega)]; rfl
  · next c => rw [h _ (by omega), ite_eq_left (by omega)]; simp only [show (j - m) / 8 = j / 8 by omega, show (j - m) % 8 = j % 8 - m by omega]
/-- The sum of the bytes before each in its quadword. -/
theorem sums8 {f : Nat → Nat} {x : BitVec 512} (h : Has 8 64 x f) : let a := bin .addb 512 x (shi .sllq x 8); let b := bin .addb 512 a (shi .sllq a 16); let c := bin .addb 512 b (shi .sllq b 32)
    Has 8 64 (bin .subb 512 c x) fun j => sum (fun i => f (j / 8 * 8 + i)) (j % 8) := by
  intro a b c j hj
  have h1 : Has 8 64 x fun j => win (· + ·) 0 (fun i => f (j / 8 * 8 + i)) 1 (j % 8) := h.congr fun j _ => by simp [win]; congr 1; omega
  have h2 := sum8 (m := 1) h1; have h3 := sum8 (m := 2) h2; have h4 := sum8 (m := 4) h3
  have e : el 8 (bin .subb 512 c x) j = el 8 c j - el 8 x j := el_bin (w := 8) (n := 64) rfl rfl (by decide) hj
  rw [e, h4 j hj, h j hj]; dsimp only; rw [win_sum _ _ _ (by omega), sum, show j / 8 * 8 + j % 8 = j by omega, BitVec.ofNat_add, BitVec.add_sub_cancel]
/-- Sums of quadwords: one step. -/
theorem sum64 {f : Nat → Nat} {m : Nat} {x z : BitVec 512} (hz : z = 0) (hm : m ≤ 8) (h : Has 64 8 x fun j => win (· + ·) 0 f m j) :
    Has 64 8 (bin .addq 512 x (align 64 (8 - m) x z)) fun j => win (· + ·) 0 f (m + m) j := by
  intro j hj
  rw [el_bin (w := 64) (n := 8) rfl rfl (by decide) hj, el_align (n := 8) rfl (by decide) hj]
  show el 64 x j + _ = _
  rw [h j hj]; dsimp only; rw [win_add (fun _ _ _ => Nat.add_assoc ..) (fun _ => rfl), BitVec.ofNat_add]; congr 1
  split
  · next c => rw [ite_eq_right (by omega), hz]; simp [el]
  · next c => rw [h _ (by omega), ite_eq_left (by omega)]; congr 2; omega
/-- The sum of the quadwords up to each. -/
theorem sums64 {f : Nat → Nat} {x z : BitVec 512} (hz : z = 0) (h : Has 64 8 x f) : let a := bin .addq 512 x (align 64 7 x z); let b := bin .addq 512 a (align 64 6 a z)
    Has 64 8 (bin .addq 512 b (align 64 4 b z)) fun j => sum f (j + 1) := by
  intro a b
  have h1 : Has 64 8 x fun j => win (· + ·) 0 f 1 j := h.congr fun j _ => by simp [win]
  have h2 := sum64 (m := 1) hz (by decide) h1; have h3 := sum64 (m := 2) hz (by decide) h2; have h4 := sum64 (m := 4) hz (by decide) h3
  exact h4.congr fun j hj => win_sum _ _ _ (by omega)
theorem sadbw_sum {f : Nat → Nat} {x z : BitVec 512} (hz : z = 0) (h : Has 8 64 x f) (b : ∀ j, j < 64 → f j < 256) : Has 64 8 (sadbw z x) fun i => sum (fun j => f (8 * i + j)) 8 := by
  intro i hi
  rw [sadbw, el_els (by decide) (by decide) hi]
  have e : ∀ j, j < 8 → (el 8 x (8 * i + j)).toNat = f (8 * i + j) := fun j hj => h.toNat (by omega) (b _ (by omega))
  have z0 : ∀ j, (el 8 z j).toNat = 0 := fun j => by rw [hz]; simp [el]
  simp only [z0, show List.range 8 = [0, 1, 2, 3, 4, 5, 6, 7] from rfl, List.map_cons, List.map_nil, List.sum_cons, List.sum_nil, sum]
  rw [e 0 (by decide), e 1 (by decide), e 2 (by decide), e 3 (by decide), e 4 (by decide), e 5 (by decide), e 6 (by decide), e 7 (by decide)]
  congr 1; omega

/-! ### The last place -/
/-- One more than the last place below `n` where `k` holds, or 0. -/
def last (k : Nat → Bool) : Nat → Nat
  | 0 => 0
  | n + 1 => if k n then n + 1 else last k n
theorem last_le (k : Nat → Bool) (n : Nat) : last k n ≤ n := by
  induction n with
  | zero => exact Nat.le_refl _
  | succ n ih => unfold last; split <;> omega
theorem win_max (k : Nat → Bool) (m i : Nat) (h : i < m) : win Nat.max 0 (fun i => if k i then i + 1 else 0) m i = last k (i + 1) := by
  have a : ∀ m i, m ≤ i + 1 → Nat.max (win Nat.max 0 (fun i => if k i then i + 1 else 0) m i) (last k (i + 1 - m)) = last k (i + 1) := by
    intro m; induction m with
    | zero => intro i _; simp [win]
    | succ m ih =>
      intro i h; rw [win, ite_eq_left (by omega), ← ih i (by omega), show i + 1 - m = (i - m) + 1 by omega, show i + 1 - (m + 1) = i - m by omega]
      have := last_le k (i - m)
      rw [last]; simp only [Nat.max_def]; split <;> split <;> split <;> (try split) <;> (try split) <;> omega
  obtain ⟨d, rfl⟩ : ∃ d, m = i + 1 + d := ⟨m - (i + 1), by omega⟩
  induction d with
  | zero => have := a (i + 1) i (by omega); simpa [last] using this
  | succ d ih => rw [← Nat.add_assoc, win, ih (by omega), ite_eq_right (by omega)]; simp

/-- `v` has the numbers `f`, less 1, in its 32-bit elements. -/
def Pred (v : BitVec 512) (f : Nat → Nat) : Prop := ∀ i, i < 16 → el 32 v i = BitVec.ofNat 32 (f i) - 1 ∧ f i ≤ 16
theorem max_pred {a b : Nat} (ha : a ≤ 16) (hb : b ≤ 16) :
    (if (BitVec.ofNat 32 b - 1).toInt < (BitVec.ofNat 32 a - 1).toInt then BitVec.ofNat 32 a - 1 else BitVec.ofNat 32 b - 1) = BitVec.ofNat 32 (Nat.max a b) - 1 := by
  have : ∀ a b : Fin 17, (if (BitVec.ofNat 32 b - 1).toInt < (BitVec.ofNat 32 a - 1).toInt then BitVec.ofNat 32 a - 1 else BitVec.ofNat 32 b.val - 1) = BitVec.ofNat 32 (Nat.max a b) - 1 := by
    decide +kernel
  exact this ⟨a, by omega⟩ ⟨b, by omega⟩
theorem max32 {f : Nat → Nat} {m : Nat} {x o : BitVec 512} (ho : ∀ i, i < 16 → el 32 o i = BitVec.allOnes 32) (hm : m ≤ 16) (h : Pred x (win Nat.max 0 f m)) :
    Pred (bin .maxsd 512 x (align 32 (16 - m) x o)) (win Nat.max 0 f (m + m)) := by
  intro j hj
  rw [win_add (fun a b c => Nat.max_assoc a b c) (fun a => Nat.max_zero a)]
  have e : el 32 (align 32 (16 - m) x o) j = BitVec.ofNat 32 (if m ≤ j then win Nat.max 0 f m (j - m) else 0) - 1 ∧ (if m ≤ j then win Nat.max 0 f m (j - m) else 0) ≤ 16 := by
    rw [el_align (n := 16) rfl (by decide) hj]
    split
    · next c => rw [ite_eq_right (by omega), ho _ (by omega)]; exact ⟨by decide, by decide⟩
    · next c => rw [ite_eq_left (by omega), show j + (16 - m) - 16 = j - m by omega]; exact h _ (by omega)
  have a := h j hj
  rw [el_bin (w := 32) (n := 16) rfl rfl (by decide) hj, a.1, e.1]
  exact ⟨max_pred a.2 e.2, Nat.max_le.2 ⟨a.2, e.2⟩⟩
theorem maxs32 {k : Nat → Bool} {x o : BitVec 512} (ho : ∀ i, i < 16 → el 32 o i = BitVec.allOnes 32) (h : Pred x fun i => if k i then i + 1 else 0) :
    let a := bin .maxsd 512 x (align 32 15 x o); let b := bin .maxsd 512 a (align 32 14 a o); let c := bin .maxsd 512 b (align 32 12 b o)
    Pred (bin .maxsd 512 c (align 32 8 c o)) fun j => last k (j + 1) := by
  intro a b c
  have h1 : Pred x (win Nat.max 0 (fun i => if k i then i + 1 else 0) 1) := fun i hi => by simpa [win] using h i hi
  have h2 := max32 (m := 1) ho (by decide) h1; have h3 := max32 (m := 2) ho (by decide) h2; have h4 := max32 (m := 4) ho (by decide) h3
  have h5 := max32 (m := 8) ho (by decide) h4
  intro j hj; have := h5 j hj; rwa [win_max _ _ _ (by omega)] at this
theorem el_permi2d {c x y : BitVec 512} {g : Nat → Nat} {f : Nat → BitVec 32} {l : BitVec 32} (hc : Pred c g) (hx : ∀ i, i < 16 → el 32 x i = f i) (hy : ∀ i, i < 16 → el 32 y i = l) {j : Nat} (hj : j < 16) :
    el 32 (permi2d c x y) j = if g j = 0 then l else f (g j - 1) := by
  rw [permi2d, el_els (by decide) (by decide) hj, (hc j hj).1]
  have b := (hc j hj).2
  split
  · next z => rw [z]; exact hy 15 (by decide)
  · next z =>
    have e : (BitVec.ofNat 32 (g j) - 1).toNat = g j - 1 := by bv_omega
    rw [e, Nat.mod_eq_of_lt (by omega)]; dsimp only; rw [ite_eq_left (by omega)]; exact hx _ (by omega)
end Minlz.AMD64
