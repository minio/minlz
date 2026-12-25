import Minlz.Decode.Tac
/-! What holds between operations, and how it changes: when some of the block is read, after literals, and after a copy. -/
namespace Minlz.Decode
open Minlz.Asm
/-! ### Between operations -/
/-- What Go guarantees, and what the theorem assumes, of `dst` and `src`. -/
structure Bufs (W : World) : Prop where
  lo : 20 ≤ W.lo
  slo : 20 ≤ W.slo
  dst : W.lo ≤ W.hi
  src : W.slo ≤ W.shi
  hi : W.hi < 281474976710656
  shi : W.shi < 281474976710656
  size : W.hi - W.lo < W32
  apart : W.hi ≤ W.slo ∨ W.shi ≤ W.lo
  args : W.args 0 = W.lo ∧ W.args 1 = W.hi - W.lo ∧ W.args 3 = W.slo ∧ W.args 4 = W.shi - W.slo

/-- Where the phrase book is, and the directory of its entries. -/
def Dct.base (dc : Dct) : Arch → Nat | .amd64 => dc.fr.f0 | .arm64 => dc.fr.f2
def Dct.dir (dc : Dct) : Arch → Nat | .amd64 => dc.fr.f1 | .arm64 => dc.fr.f3
/-- An entry of the phrase book is `len` bytes at `at'`, and 64 bytes from there may be read. -/
structure EntOk (W : World) (M : Nat → Byte) (e : Bytes) (at' : Nat) : Prop where
  len : e.length ≤ 64
  has : ∀ i, i < e.length → M (at' + i) = e.getD i 0
  ro : ∀ k w, k + w ≤ 64 → W.ro (at' + k) w
  off : at' + 64 ≤ W.lo ∨ W.hi ≤ at'
  top : at' + 64 < 281474976710656
/-- What Go guarantees of the phrase book: the directory has the offset of each entry, and its length times 2^24. -/
structure BookOk (dc : Dct) (a : Arch) (W : World) (M : Nat → Byte) : Prop where
  ro : ∀ e, e < 65536 → W.ro (dc.dir a + e * 4) 4
  off : ∀ e, e < 65536 → dc.dir a + e * 4 + 4 ≤ W.lo ∨ W.hi ≤ dc.dir a + e * 4
  top : dc.dir a + 262144 < 281474976710656
  ent : ∀ e, e < 65536 → ∃ o, o < 16777216 ∧ le M (dc.dir a + e * 4) 4 = o + 16777216 * (dc.ent e).length ∧ EntOk W M (dc.ent e) (dc.base a + o)

/-- Between operations: `r` is left of the block, `out` is written, and `last` is the offset for a repeat. `M` is memory at
the start. -/
structure Inv (dc : Dct) (W : World) (M : Nat → Byte) (last : Nat) (r out : Bytes) (s : St) : Prop where
  ax : s.ax = W.hi
  cx : s.cx = W.shi
  si : s.si = W.lo + out.length
  hi : W.lo + out.length ≤ W.hi
  di : s.di = out.length
  r9 : s.r9 = last
  last : 0 < last ∧ last < W32
  r8 : s.r8 + r.length = W.shi
  slo : W.slo ≤ s.r8
  src : ∀ i, i < r.length → M (s.r8 + i) = r.getD i 0
  keep : ∀ a, ¬ (W.lo ≤ a ∧ a < W.hi) → s.m a = M a
  out : ∀ i, i < out.length → s.m (W.lo + i) = out.getD i 0
  fr : Same [.f0, .f1, .f2, .f3] dc.fr s

/-- What the function returns and leaves. -/
def Post (W : World) (M : Nat → Byte) (o : Option Bytes) (s : St) : Prop :=
  (∀ a, ¬ (W.lo ≤ a ∧ a < W.hi) → s.m a = M a) ∧
  match o with
  | some out => s.rt = 0 ∧ ∀ i, i < out.length → s.m (W.lo + i) = out.getD i 0
  | none => s.rt = 1

/-- The code from `l` on does what `o` says. -/
abbrev Does (dc : Dct) (a : Arch) (W : World) (M : Nat → Byte) (o : Option Bytes) (l : Lab) (s : St) : Prop :=
  Run (code dc.kind a) W (Post W M o) (code dc.kind a l) s

variable {dc : Dct} {a : Arch} {W : World} {M : Nat → Byte} {last : Nat} {r out : Bytes} {s t : St}

/-- `uc`, for `Does`. -/
macro "ud" : tactic => `(tactic| (show Run _ _ _ _ _; uc))

/-- The number in the first `w` bytes of `r`, little-endian. -/
def num' : Nat → Bytes → Nat
  | 0, _ => 0
  | _ + 1, [] => 0
  | w + 1, b :: r => b.toNat + 256 * num' w r

theorem num'_lt (w : Nat) (r : Bytes) : num' w r < 256 ^ w := by
  induction w generalizing r with
  | zero => simp [num']
  | succ w ih =>
    cases r with
    | nil => exact Nat.pow_pos (by decide)
    | cons b r => have := ih r; have := b.isLt; rw [Nat.pow_succ]; simp only [num']; omega

/-- A load from the block, `k` bytes on. -/
theorem Inv.ld (h : Inv dc W M last r out s) (B : Bufs W) {w k x : Nat} (hx : x = s.r8 + k) (hw : k + w ≤ r.length) :
    le s.m x w = num' w (r.drop k) := by
  induction w generalizing k x with
  | zero => simp only [le]; rfl
  | succ w ih =>
    have := h.r8; have := h.slo; have := B.apart
    have e := List.drop_eq_getElem_cons (show k < r.length by omega)
    rw [e, le, num', ih (k := k + 1) (by omega) (by omega), h.keep _ (by omega), hx, h.src k (by omega)]
    simp [List.getD_eq_getElem?_getD, List.getElem?_eq_getElem (show k < r.length by omega)]

/-- What is left begins with a tag, which is what a load of a byte gives. -/
theorem Inv.tag (h : Inv dc W M last r out s) (B : Bufs W) (hr : r ≠ []) : ∃ b r', r = b :: r' ∧ le s.m s.r8 1 = b.toNat := by
  cases r with
  | nil => exact absurd rfl hr
  | cons b r' => exact ⟨b, r', rfl, h.ld B (w := 1) (k := 0) rfl (by simp)⟩
/-- `k` bytes of the block are read. -/
theorem Inv.adv (h : Inv dc W M last r out s) (k l : Nat) (hk : k ≤ r.length) (r8 : t.r8 = s.r8 + k) (r9 : t.r9 = l) (hl : 0 < l ∧ l < W32)
    (e : Same [.ax, .cx, .si, .di, .f0, .f1, .f2, .f3] s t) (m : t.m = s.m) : Inv dc W M l (r.drop k) out t := by
  obtain ⟨ax, cx, si, di, fr⟩ := e
  dsimp only [St.get] at *
  have := h.r8; have := h.slo
  refine ⟨ax.trans h.ax, cx.trans h.cx, si.trans h.si, h.hi, di.trans h.di, r9, hl, ?_, by omega, ?_, ?_, ?_, h.fr.trans fr⟩
  · simp only [List.length_drop]; omega
  · intro i hi; simp only [List.length_drop] at hi
    rw [r8, Nat.add_assoc, h.src _ (by omega)]; simp [List.getD_eq_getElem?_getD]
  · rw [m]; exact h.keep
  · rw [m]; exact h.out

/-- `n` literals are copied. -/
theorem Inv.lits (h : Inv dc W M last r out s) (B : Bufs W) {n : Nat} {m : Nat → Byte} (hn : n ≤ r.length) (hs : s.si + n ≤ W.hi)
    (c : Cpd W s.m m s.si s.r8 n) (e : Same [.ax, .cx, .r9, .f0, .f1, .f2, .f3] s t) (hm : t.m = m) (r8 : t.r8 = s.r8 + n) (si : t.si = s.si + n)
    (di : t.di = s.di + n) : Inv dc W M last (r.drop n) (out ++ r.take n) t := by
  obtain ⟨ax, cx, r9, fr⟩ := e
  dsimp only [St.get] at *
  have h8 := h.r8; have hsl := h.slo; have hsi := h.si; have hdi := h.di; have := B.apart
  have hl : (out ++ r.take n).length = out.length + n := by simp; omega
  refine ⟨ax.trans h.ax, cx.trans h.cx, by omega, by omega, by omega, r9.trans h.r9, h.last, ?_, by omega, ?_, ?_, ?_, h.fr.trans fr⟩
  · simp only [List.length_drop]; omega
  · intro i hi; simp only [List.length_drop] at hi
    rw [r8, Nat.add_assoc, h.src _ (by omega)]; simp [List.getD_eq_getElem?_getD]
  · intro x hx; rw [hm, c.keep x hx]; exact h.keep x hx
  · intro i hi
    rw [hm, getD_app]; split
    · next q => rw [c.old _ (by omega) (by omega)]; exact h.out i q
    · next q =>
      have := c.new (i - out.length) (by omega)
      rw [show s.si + (i - out.length) = W.lo + i by omega] at this
      rw [this, h.keep _ (by omega), h.src _ (by omega)]
      simp [List.getD_eq_getElem?_getD, show i - out.length < n by omega]

/-- An entry of the phrase book is copied. -/
theorem Inv.enter (h : Inv dc W M last r out s) {e : Bytes} {A : Nat} (E : EntOk W M e A) (hs : s.si + e.length ≤ W.hi)
    (c : Cpd W s.m t.m s.si A e.length) (q : Same [.ax, .cx, .r8, .r9, .f0, .f1, .f2, .f3] s t) (si : t.si = s.si + e.length) (di : t.di = s.di + e.length) :
    Inv dc W M last r (out ++ e) t := by
  obtain ⟨ax, cx, r8, r9, fr⟩ := q
  dsimp only [St.get] at *
  have h8 := h.r8; have hsl := h.slo; have hsi := h.si; have hdi := h.di; have := E.len; have := E.off
  have hl : (out ++ e).length = out.length + e.length := List.length_append
  refine ⟨ax.trans h.ax, cx.trans h.cx, by omega, by omega, by omega, r9.trans h.r9, h.last, by omega, by omega, by rw [r8]; exact h.src, ?_, ?_, h.fr.trans fr⟩
  · intro x hx; rw [c.keep x hx]; exact h.keep x hx
  · intro i hi
    rw [getD_app]; split
    · next q => rw [c.old _ (by omega) (by omega)]; exact h.out i q
    · next q =>
      have := c.new (i - out.length) (by omega)
      rw [show s.si + (i - out.length) = W.lo + i by omega] at this
      rw [this, h.keep _ (by omega), E.has _ (by omega)]

/-- `n` bytes are copied from `last` back. -/
theorem Inv.copy (h : Inv dc W M last r out s) {n : Nat} {m : Nat → Byte} (ho : last ≤ out.length) (hs : s.si + n ≤ W.hi)
    (c : Mtd W s.m m s.si last n) (e : Same [.ax, .cx, .r8, .r9, .f0, .f1, .f2, .f3] s t) (hm : t.m = m) (si : t.si = s.si + n)
    (di : t.di = s.di + n) : Inv dc W M last r (Block.copy last n out) t := by
  obtain ⟨ax, cx, r8, r9, fr⟩ := e
  dsimp only [St.get] at *
  have h8 := h.r8; have hsl := h.slo; have hsi := h.si; have hdi := h.di
  have hl := Block.copy_length last n out
  refine ⟨ax.trans h.ax, cx.trans h.cx, by omega, by omega, by omega, r9.trans h.r9, h.last, by omega, by omega, ?_, ?_, ?_, h.fr.trans fr⟩
  · rw [r8]; exact h.src
  · intro x hx; rw [hm, c.keep x hx]; exact h.keep x hx
  · intro i hi
    rw [hm, c.new _ (by omega) (by omega), hsi]; exact spec_copy h.out h.last.1 ho n i (by omega)

theorem corrupt (h : ∀ x, ¬ (W.lo ≤ x ∧ x < W.hi) → s.m x = M x) : Does dc a W M none .corrupt s := by
  cases a <;> (ud; xs; exact .ret ⟨h, rfl⟩)
theorem Inv.none_ {o : Option Bytes} (h : Inv dc W M last r out s) (ho : o = none) (m : t.m = s.m) : Does dc a W M o .corrupt t := by
  subst ho; exact corrupt (m ▸ h.keep)

theorem take6 (r : Bytes) (h : 6 ≤ r.length) : ∃ b1 b2 b3 b4 b5 b6 r', r = b1 :: b2 :: b3 :: b4 :: b5 :: b6 :: r' := by
  match r, h with
  | b1 :: b2 :: b3 :: b4 :: b5 :: b6 :: r', _ => exact ⟨_, _, _, _, _, _, _, rfl⟩
end Minlz.Decode
