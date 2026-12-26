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

/-- Where the content's length is, and its end less the start of `dst`, if it is in a buffer of its own. -/
def lenR : Arch → R | .amd64 => .f2 | .arm64 => .f0
def endR : Arch → R | .amd64 => .f3 | .arm64 => .f1
/-- What Go guarantees of the content in a buffer of its own: 64 bytes that follow it can be read too. -/
structure ContOk (dc : Dct) (a : Arch) (W : World) (M : Nat → Byte) : Prop where
  lo : dc.cont.length ≤ dc.cend
  rds : Rds W (dc.cend - dc.cont.length) (dc.cont.length + 64)
  has : ∀ i, i < dc.cont.length → M (dc.cend - dc.cont.length + i) = dc.cont.getD i 0
  off : dc.cend + 64 ≤ W.lo ∨ W.hi ≤ dc.cend - dc.cont.length
  top : dc.cend + 64 < 281474976710656
  len : dc.fr.get (lenR a) = dc.cont.length
  end' : dc.fr.get (endR a) = (((dc.cend : Int) - (W.lo : Int)) % W64).toNat

/-- What there is of the output at the start. -/
def Kind.before (k : Kind) (cont : Bytes) : Bytes := match k.rel with | true => [] | false => cont
/-- How much that is. -/
abbrev Dct.had (dc : Dct) : Nat := (dc.kind.before dc.cont).length
/-- The output `out` still begins with the `n` bytes that were there at the start. -/
def Kept (W : World) (M : Nat → Byte) (n : Nat) (out : Bytes) : Prop := n ≤ out.length ∧ ∀ i, i < n → out.getD i 0 = M (W.lo + i)
theorem Kept.on {W : World} {M : Nat → Byte} {n : Nat} {o o' : Bytes} (h : Kept W M n o) (l : o.length ≤ o'.length) (e : ∀ i, i < o.length → o'.getD i 0 = o.getD i 0) :
    Kept W M n o' := ⟨Nat.le_trans h.1 l, fun i hi => (e i (Nat.lt_of_lt_of_le hi h.1)).trans (h.2 i hi)⟩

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
  was : Kept W M dc.had out
  out : ∀ i, i < out.length → s.m (W.lo + i) = out.getD i 0
  fr : Same [.f0, .f1, .f2, .f3] dc.fr s

/-- What the function returns and leaves. The first `n` bytes of the output, which were there at the start, stay as they were. -/
def Post (n : Nat) (W : World) (M : Nat → Byte) (o : Option Bytes) (s : St) : Prop :=
  (∀ a, ¬ (W.lo ≤ a ∧ a < W.hi) → s.m a = M a) ∧ (∀ i, i < n → s.m (W.lo + i) = M (W.lo + i)) ∧
  match o with
  | some out => s.rt = 0 ∧ ∀ i, i < out.length → s.m (W.lo + i) = out.getD i 0
  | none => s.rt = 1

/-- The code from `l` on does what `o` says. -/
abbrev Does (dc : Dct) (a : Arch) (W : World) (M : Nat → Byte) (o : Option Bytes) (l : Lab) (s : St) : Prop :=
  Run (code .fast dc.kind a) W (Post dc.had W M o) (code .fast dc.kind a l) s
/-- The same by the names of the exact loop. -/
abbrev DoesE (dc : Dct) (a : Arch) (W : World) (M : Nat → Byte) (o : Option Bytes) (l : Lab) (s : St) : Prop :=
  Run (code .exact dc.kind a) W (Post dc.had W M o) (code .exact dc.kind a l) s

variable {dc : Dct} {a : Arch} {W : World} {M : Nat → Byte} {last : Nat} {r out : Bytes} {s t : St}

/-- What was there at the start still is. -/
theorem Inv.still (h : Inv dc W M last r out s) : ∀ i, i < dc.had → s.m (W.lo + i) = M (W.lo + i) :=
  fun i hi => (h.out i (Nat.lt_of_lt_of_le hi h.was.1)).trans (h.was.2 i hi)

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
  refine ⟨ax.trans h.ax, cx.trans h.cx, si.trans h.si, h.hi, di.trans h.di, r9, hl, ?_, by omega, ?_, ?_, h.was, ?_, h.fr.trans fr⟩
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
  refine ⟨ax.trans h.ax, cx.trans h.cx, by omega, by omega, by omega, r9.trans h.r9, h.last, ?_, by omega, ?_, ?_,
    h.was.on (by rw [hl]; exact Nat.le_add_right ..) fun i q => by rw [getD_app, ite_eq_left q], ?_, h.fr.trans fr⟩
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
  refine ⟨ax.trans h.ax, cx.trans h.cx, by omega, by omega, by omega, r9.trans h.r9, h.last, by omega, by omega, by rw [r8]; exact h.src, ?_,
    h.was.on (by rw [hl]; exact Nat.le_add_right ..) fun i q => by rw [getD_app, ite_eq_left q], ?_, h.fr.trans fr⟩
  · intro x hx; rw [c.keep x hx]; exact h.keep x hx
  · intro i hi
    rw [getD_app]; split
    · next q => rw [c.old _ (by omega) (by omega)]; exact h.out i q
    · next q =>
      have := c.new (i - out.length) (by omega)
      rw [show s.si + (i - out.length) = W.lo + i by omega] at this
      rw [this, h.keep _ (by omega), E.has _ (by omega)]

/-- After `n` bytes were copied from `off` back to the end of the output `out`, `m'` has the longer output. -/
structure Grown (dt : Dict) (W : World) (m m' : Nat → Byte) (off n : Nat) (out : Bytes) : Prop where
  new : ∀ i, i < out.length + n → m' (W.lo + i) = (grow dt off n out).getD i 0
  keep : ∀ i, ¬ (W.lo ≤ i ∧ i < W.hi) → m' i = m i
theorem Inv.grown (h : Inv dc W M last r out s) {n : Nat} {m : Nat → Byte} (ho : last ≤ out.length) (c : Mtd W s.m m s.si last n) : Grown dc.dict W s.m m last n out := by
  refine ⟨fun i hi => ?_, c.keep⟩
  have hsi := h.si
  rw [c.new _ (by omega) (by omega), hsi, grow_near h.last.1 ho i hi]; exact spec_copy h.out h.last.1 ho n i (by omega)
/-- `n` bytes are copied from `last` back. -/
theorem Inv.copy (h : Inv dc W M last r out s) {n : Nat} {m : Nat → Byte} (hs : s.si + n ≤ W.hi)
    (c : Grown dc.dict W s.m m last n out) (e : Same [.ax, .cx, .r8, .r9, .f0, .f1, .f2, .f3] s t) (hm : t.m = m) (si : t.si = s.si + n)
    (di : t.di = s.di + n) : Inv dc W M last r (grow dc.dict last n out) t := by
  obtain ⟨ax, cx, r8, r9, fr⟩ := e
  dsimp only [St.get] at *
  have h8 := h.r8; have hsl := h.slo; have hsi := h.si; have hdi := h.di
  have hl := grow_length (dt := dc.dict) (off := last) (n := n) (out := out)
  refine ⟨ax.trans h.ax, cx.trans h.cx, by omega, by omega, by omega, r9.trans h.r9, h.last, by omega, by omega, ?_, ?_,
    h.was.on (by rw [hl]; exact Nat.le_add_right ..) fun i q => grow_lt q, ?_, h.fr.trans fr⟩
  · rw [r8]; exact h.src
  · intro x hx; rw [hm, c.keep x hx]; exact h.keep x hx
  · intro i hi; rw [hm]; exact c.new i (by omega)

/-- Where a copy of `n` bytes from `off` back to `D`, the end of the output `out`, reads: from `S` on, in the output, or in the content if that is in a buffer
of its own, and has them all. -/
def Src (dc : Dct) (off n : Nat) (out : Bytes) (S D : Nat) : Prop :=
  (off ≤ out.length ∧ S + off = D) ∨ (dc.kind.rel = true ∧ out.length + n ≤ off ∧ off ≤ dc.cont.length + out.length ∧ S + off = dc.cend + out.length)
theorem Src.cp {off n S w : Nat} (g : Src dc off n out S s.si) (h : Inv dc W M off r out s) (B : Bufs W) (K : dc.kind.rel = true → ContOk dc a W M)
    (n0 : 0 < n) (nw : n ≤ w) (hw : s.si + w ≤ W.hi) (h1 : n ≤ 16 ∨ w ≤ off) (h2 : w ≤ 64 ∨ w = n) : Cp W s.si S n w := by
  have := h.si; have := B.hi; have := h.last
  rcases g with ⟨g1, g2⟩ | ⟨g0, g1, g2, g3⟩
  · exact ⟨by omega, by omega, by omega, by omega, .inl (by omega), by omega, by omega⟩
  · have K := K g0
    have k1 := K.lo; have k2 := K.off; have k3 := K.top
    exact ⟨by omega, by omega, by omega, by omega, .inr (.inr fun x k a b => K.rds x k (by omega) (by omega)), by omega, by omega⟩
theorem Src.grown {off n S : Nat} {m : Nat → Byte} (g : Src dc off n out S s.si) (h : Inv dc W M off r out s) (K : dc.kind.rel = true → ContOk dc a W M)
    (h1 : n ≤ off) (c : Cpd W s.m m s.si S n) : Grown dc.dict W s.m m off n out := by
  have hsi := h.si; have o0 := h.last.1
  rcases g with ⟨g1, g2⟩ | ⟨g0, g1, g2, g3⟩
  · exact h.grown g1 (Cpd.mtd (by rw [show s.si - off = S by omega]; exact c) o0 (by omega) h1)
  · have K := K g0
    have k1 := K.lo; have k2 := K.off
    have hc := Dct.has_cont g0
    refine ⟨fun i hi => ?_, c.keep⟩
    by_cases q : i < out.length
    · rw [c.old _ (by omega) (by omega), grow_lt q]; exact h.out i q
    · obtain ⟨j, rfl⟩ : ∃ j, i = out.length + j := ⟨i - out.length, by omega⟩
      have := c.new j (by omega)
      rw [show s.si + j = W.lo + (out.length + j) by omega] at this
      rw [this, h.keep _ (by omega), grow_cont (by rw [hc]; exact g2) (by omega) (by omega), hc, ← K.has _ (by omega)]; congr 1; omega

theorem corrupt {v : Loop} {k : Kind} {n : Nat} (h : ∀ x, ¬ (W.lo ≤ x ∧ x < W.hi) → s.m x = M x) (h' : ∀ i, i < n → s.m (W.lo + i) = M (W.lo + i)) :
    Run (code v k a) W (Post n W M none) (code v k a .corrupt) s := by
  cases a <;> cases v <;> (uc; xs; exact .ret ⟨h, h', rfl⟩)
theorem Inv.none_ {v : Loop} {k : Kind} {o : Option Bytes} (h : Inv dc W M last r out s) (ho : o = none) (m : t.m = s.m) :
    Run (code v k a) W (Post dc.had W M o) (code v k a .corrupt) t := by
  subst ho; exact corrupt (m ▸ h.keep) (m ▸ h.still)

theorem take6 (r : Bytes) (h : 6 ≤ r.length) : ∃ b1 b2 b3 b4 b5 b6 r', r = b1 :: b2 :: b3 :: b4 :: b5 :: b6 :: r' := by
  match r, h with
  | b1 :: b2 :: b3 :: b4 :: b5 :: b6 :: r', _ => exact ⟨_, _, _, _, _, _, _, rfl⟩
end Minlz.Decode
