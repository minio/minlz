import Minlz.Simd.Virt
import Minlz.Simd.Ent
/-! A dictionary's content that is in a buffer of its own, for both architectures: where it is, and what the loops copy from it, by positions in the output. -/
namespace Minlz.Simd
open Minlz.Asm
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {N cl ct B r : Nat} {m0 mb : Nat → Byte} {rel : Bool} {c : Chunk} {F p : Pos}

/-- The content: `cl` bytes at `ct`, and 64 more that may be read. `B` is where the output would begin if the content were before `dst`. A loop that has a content has
a buffer of 64 bytes on the stack too. -/
structure Cont (W : World) (rel : Bool) (cl ct B : Nat) : Prop where
  base : B + cl = W.lo
  none : rel = false → cl = 0
  some : rel = true → 0 < cl
  ro : rel = true → ∀ a w, ct ≤ a → a + w ≤ ct + cl + 64 → W.ro a w
  buf : rel = true → W.xhi = W.xlo + 64 ∧ W.xhi < 281474976710656 ∧ (W.xhi ≤ W.lo ∨ W.hi ≤ W.xlo) ∧ (W.xhi ≤ W.tlo ∨ W.thi ≤ W.xlo)
  sep : rel = true → ∀ a w, W.ro a w → 0 < w → a + w ≤ W.xlo ∨ W.xhi ≤ a
theorem Cont.lies (K : Cont W rel cl ct B) (E : Env W A N F) : Lies W cl ct := by
  have room := E.room
  refine ⟨E.st, by omega, E.apart, ?_, ?_⟩ <;> cases rel
  · exact .inl (K.none rfl)
  · have := K.some rfl
    exact .inr (E.sep ct cl (K.ro rfl ct cl (Nat.le_refl _) (by omega)) this).2.1
  · exact .inl (K.none rfl)
  · have := K.some rfl
    exact .inr (E.sep ct cl (K.ro rfl ct cl (Nat.le_refl _) (by omega)) this).2.2
/-- What is in the buffer on the stack does not matter for the output, -/
theorem Cont.vw_buf (K : Cont W rel cl ct B) (E : Env W A N F) (hr : rel = true) {m m1 : Nat → Byte} (h : ∀ i, ¬ (W.xlo ≤ i ∧ i < W.xhi) → m1 i = m i) : vw W cl ct m1 = vw W cl ct m := by
  have ⟨x1, x2, x3, x4⟩ := K.buf hr; have st := E.st; have room := E.room; have pos := K.some hr
  have := K.sep hr ct cl (K.ro hr ct cl (Nat.le_refl _) (by omega)) pos
  funext i; unfold vw
  split
  · exact h _ (by omega)
  · split
    · exact h _ (by omega)
    · split
      · exact h _ (by omega)
      · rfl
/-- nor for what is read. -/
theorem Cont.still_buf (K : Cont W rel cl ct B) (hr : rel = true) {m m1 : Nat → Byte} (h : ∀ i, ¬ (W.xlo ≤ i ∧ i < W.xhi) → m1 i = m i) (k : Still W m0 m) : Still W m0 m1 := fun a w i r hi => by
  have := K.sep hr a w r (by omega)
  exact (h _ (by omega)).trans (k a w i r hi)
/-- A store to `st` changes no buffer that is only read. -/
theorem Still.st {m : Nat → Byte} (k : Still W m0 m) (E : Env W A N F) {j : Nat} {v : Nat → Byte} (h : j + 8 ≤ 32) : Still W m0 (put m (W.tlo + j) 8 v) := fun a w i r hi => by
  have := E.sep a w r (by omega); have st := E.st
  simp only [put]; rw [ite_eq_right (by omega)]; exact k a w i r hi

/-! ### What a match copies from -/
/-- `w` bytes at `Y` are those from byte `q` on that a match at `D` copies from `r` back: all in the content, or none. -/
def From (cl ct B D r q w Y : Nat) : Prop := (Y = ct + (D - r) + q ∧ D - r + q + w ≤ cl) ∨ (Y = B + (D - r) + q ∧ cl ≤ D - r + q)
theorem Cont.rd (C : Cont W rel cl ct B) {D q w Y : Nat} (h : From cl ct B D r q w Y) (hw : 0 < w) (up : B + (D - r) + q + w ≤ W.hi) : Rd W Y w := by
  have base := C.base
  rcases h with ⟨rfl, h⟩ | ⟨rfl, h⟩
  · cases rel
    · have := C.none rfl; omega
    · exact .inr (.inr (C.ro rfl _ _ (by omega) (by omega)))
  · exact .inl (.inl ⟨by omega, by omega⟩)
/-- They are what is right for the match, if what is copied already is. -/
theorem src_ok {D q q' w Y : Nat} {m : Nat → Byte} (Li : Lies W cl ct) (hB : B + cl = W.lo) (hr : 0 < r ∧ r ≤ D) (cD : cl ≤ D) (hP : Ag mb m (copv W cl ct B D r mb) (B + D) W.hi (B + D + q'))
    (hq : B + D + q' ≤ W.hi) (h : q + w ≤ q' + r) (src : From cl ct B D r q w Y) : ∀ j, j < w → m (Y + j) = copv W cl ct B D r mb (B + D + q + j) := by
  intro j hj
  obtain ⟨st, dl, ap, cd, cs⟩ := Li
  have e : copv W cl ct B D r mb (B + D + q + j) = vw W cl ct mb (D - r + (q + j) % r) := by rw [Nat.add_assoc (B + D)]; exact copv_mod hr.1 hr.2
  rw [e]
  rcases src with ⟨rfl, h1⟩ | ⟨rfl, h1⟩
  · rw [Nat.mod_eq_of_lt (by omega), vw_cont (by omega), hP.same _ (by omega)]; congr 1; omega
  · by_cases z : q + j < r
    · rw [Nat.mod_eq_of_lt z, vw_dst hB (by omega) (by omega), hP.same _ (by omega)]; congr 1; omega
    · have := hP.new (B + D + (q + j - r)) (by omega) (by omega)
      rw [show B + (D - r) + q + j = B + D + (q + j - r) by omega, this, Nat.mod_eq_sub_mod (by omega)]
      exact copv_mod hr.1 hr.2

/-! ### Across the end of the content -/
/-- In the buffer are 32 bytes of the output from position `i` on: `n` of the content, and the others from the start of `dst`. -/
def Gathered (W : World) (cl ct i : Nat) (m m2 : Nat → Byte) : Prop :=
  (∀ j, j < 32 → m2 (W.xlo + j) = vw W cl ct m (i + j)) ∧ ∀ i, ¬ (W.xlo ≤ i ∧ i < W.xhi) → m2 i = m i
theorem Cont.gather (C : Cont W true cl ct B) {m : Nat → Byte} {i n a1 a2 a3 : Nat} (h : i + n = cl) (hn : n ≤ 32) (hd : W.lo + 32 ≤ W.hi) (h1 : a1 = W.xlo) (h2 : a2 = W.xlo + n) (h3 : a3 = W.lo) :
    Gathered W cl ct i m (put (put m a1 32 fun j => m (ct + i + j)) a2 32 fun j => put m a1 32 (fun j => m (ct + i + j)) (a3 + j)) := by
  subst h1 h2 h3
  have ⟨x1, x2, x3, x4⟩ := C.buf rfl
  refine ⟨fun j hj => ?_, fun i hi => ?_⟩
  · rw [← vw_cross h hd hj]
    simp only [put]
    by_cases z : n ≤ j
    · rw [ite_eq_left z, ite_eq_left (by omega), ite_eq_right (by omega)]; congr 1; omega
    · rw [ite_eq_right z, ite_eq_right (by omega), ite_eq_left (by omega)]; congr 1; omega
  · simp only [put]; rw [ite_eq_right (by omega), ite_eq_right (by omega)]

/-- 32 bytes at `a` are in the buffer. -/
theorem Cont.more (C : Cont W true cl ct B) {a w : Nat} (h1 : W.xlo ≤ a) (h2 : a + w ≤ W.xlo + 64) (h3 : 0 < w) : Wr W a w := by
  have ⟨x1, _⟩ := C.buf rfl
  exact .inr (.inr ⟨h1, by omega, by omega⟩)
/-! ### A match, by positions -/
/-- `mb` is `m1`, but for the buffer, or if the match is refused, for the word that says so. -/
theorem matdv {h : Prop} {D n r : Nat} {m1 mb m2 : Nat → Byte} (hP : Agb h mb m2 (copv W cl ct B D r mb) (B + D) W.hi (B + D + n)) (Li : Lies W cl ct) (hB : B + cl = W.lo) (cD : cl ≤ D)
    (top : B + D + n ≤ W.hi) (hv : ¬ Bad n r → vw W cl ct mb = vw W cl ct m1 ∧ h) (hbad : Bad n r → bad W mb = 1) : Matd (W.virt cl) (0 + D) n r (vw W cl ct m1) (vw W cl ct m2) := by
  have eb : bad W m2 = bad W mb := le_congr fun j hj => hP.1.same _ (by have := Li.apart; have := Li.st; omega)
  refine ⟨vw_kept, fun x => (vw_bad.trans eb).trans (hbad x), fun x => (vw_bad.trans eb).trans (vw_bad.symm.trans (congrArg (bad (W.virt cl)) (hv x).1)), fun x i _ hi => ?_⟩
  have := ((hP.2 (hv x).2).vw (G' := spec (vw W cl ct mb) (0 + D) r) Li hB cD top fun i _ _ => by show spec _ _ _ (B + i - B) = _; rw [Nat.add_sub_cancel_left]).low (x := i) (by omega)
  rw [this, (hv x).1]

/-! ### Literals, by positions -/
/-- With all of the output in `dst`, the literals are what they should be in memory. -/
theorem litv_lo {m : Nat → Byte} {j : Nat} (h : W.lo + p.len ≤ W.hi) : litv W 0 ct W.lo c p m (W.lo + p.len + j) = lit W c p m (W.lo + p.len + j) := by
  show lit (W.virt 0) c p (vw W 0 ct m) (W.lo + p.len + j - W.lo) = _
  rw [lit, lit, show W.lo + p.len + j - W.lo - ((W.virt 0).lo + p.len) = j by first | omega | (dsimp only; omega), Nat.add_sub_cancel_left]
  congr 1
  simp only [refm]
  have l := Nat.min_le_right (if c.flat then max p.last 32 else p.last) p.len
  generalize min (if c.flat then max p.last 32 else p.last) p.len = r at *
  by_cases z : c.delta = false ∨ 32 ≤ j ∨ r = 0
  · rw [ite_eq_left z, ite_eq_left z]
  · have := Nat.mod_lt j (show 0 < r by omega)
    rw [ite_eq_right z, ite_eq_right z, vw_dst (B := W.lo) rfl (Nat.zero_le _) (by omega)]; congr 1; omega

/-- The literals of an operation, by positions. -/
theorem litdv {m m1 : Nat → Byte} {n : Nat} (Li : Lies W cl ct) (base : B + cl = W.lo) (cD : cl ≤ p.len) (h : B + p.len + n ≤ W.hi) (hP : Ag m m1 (litv W cl ct B c p m) (B + p.len) W.hi (B + p.len + n)) :
    Litd (W.virt cl) c p n (vw W cl ct m) (vw W cl ct m1) :=
  (hP.vw (G' := lit (W.virt cl) c p (vw W cl ct m)) Li base cD h fun i _ _ => by show lit _ _ _ _ (B + i - B) = _; rw [Nat.add_sub_cancel_left]).litd (by show 0 + p.len + n ≤ _; omega)
/-! ### For the code -/
theorem _root_.Minlz.Asm.Run.keepm {Lab : Type} {κ : Lab → List (Ln Lab)} {Q : St → Prop} {c' : List (Ln Lab)} {s : St} (P : (Nat → Byte) → Prop) (h : P s.m) (k : ∀ m, P m → Run κ W Q c' { s with m := m }) :
    Run κ W Q c' s := k s.m h
set_option hygiene false in
/-- A load from the buffer, or a store to it. -/
macro "xb" : tactic => `(tactic|
  (refine Run.i ?_ ?_
   · run_ok; nw; first | exact .inl (C.more (by omega) (by omega) (by decide)) | exact C.more (by omega) (by omega) (by decide)
   run_next
   nw))
/-- How far back the first 32 bytes of a match are copied from. -/
abbrev bk32 (c : Chunk) (t : Nat) (p : Pos) : Nat := back c (offset c t p) (matchLen c t p).1 (offd c t p).len

/-- Where a match at `D` copies from, `r` back: `X`, in the content or in `dst`. -/
def Src (cl ct B D r X : Nat) : Prop := (D - r < cl ∧ X = ct + (D - r)) ∨ (cl ≤ D - r ∧ X = B + (D - r))
/-- What the code finds that compares with the start of `dst`. `y` is where the source would be if the content were before `dst`. -/
theorem src_if {D x y z : Nat} (hy : y = B + (D - r)) (hx : x = W.lo) (hz : z = (ct + 18446744073709551616 - B) % 18446744073709551616) (base : B + cl = W.lo) (cb : cl = 0 ∨ ct + cl < 281474976710656) (hD : B + D < 281474976710656) :
    Src cl ct B D r (if y < x then (y + z) % 18446744073709551616 else y) := by
  unfold Src; subst hx hy hz; split <;> omega
theorem Src.from {D q w X : Nat} (h : Src cl ct B D r X) (nc : ¬ (D - r < cl ∧ cl < D - r + q + w)) : From cl ct B D r q w (X + q) := by
  unfold Src at h; unfold From; omega
/-- The first `w` bytes there, if they are all in one of the two. 32 can be read. -/
theorem Cont.first (C : Cont W rel cl ct B) {D w X : Nat} (h : Src cl ct B D r X) (nc : ¬ (D - r < cl ∧ cl < D - r + w)) (hw : w ≤ 32) (hh : B + D + 32 ≤ W.hi) :
    Rd W X 32 ∧ ∀ (m : Nat → Byte) j, j < w → m (X + j) = vw W cl ct m (D - r + j) := by
  have base := C.base
  rcases h with ⟨a, rfl⟩ | ⟨a, rfl⟩
  · cases rel
    · have := C.none rfl; omega
    · exact ⟨.inr (.inr (C.ro rfl _ _ (by omega) (by omega))), fun m j hj => vw_in (w := w) (by omega) hj⟩
  · refine ⟨.inl (.inl ⟨by omega, by omega⟩), fun m j hj => ?_⟩
    rw [vw_dst base (by omega) (by omega)]; congr 1; omega

/-! ### An entry of the phrase book -/
/-- After the literals the code copies 64 bytes from where the entry is. -/
theorem entry_ok {bk dir t : Nat} {b : Ent.Book} {m mv : Nat → Byte} (E : Env W A N F) (Li : Lies W cl ct) (base : B + cl = W.lo) (lib : Ent.Lib W m0 b bk dir) (t199 : t ≤ 199) (t136 : ¬ t < 136) (K1 : Still W m0 mv)
    (cD : cl ≤ p.len) (D : p.len + (litLen c t p).1 + 64 ≤ W.hi - W.lo + cl) (L1 : Litd (W.virt cl) c p (litLen c t p).1 (vw W cl ct m) (vw W cl ct mv)) (B1 : bad W mv = bad W m) (m2 : Nat → Byte)
    (em : m2 = put (put mv (B + (p.len + (litLen c t p).1)) 32 fun j => m0 (bk + le m0 (dir + 4 * Ent.num c t p) 4 % 16777216 + j))
      (B + (p.len + (litLen c t p).1) + 32) 32 (fun j => m0 (bk + le m0 (dir + 4 * Ent.num c t p) 4 % 16777216 + (32 + j)))) :
    Still W m0 m2 ∧ Ent.Opd (W.virt cl) b c t p (vw W cl ct m) (vw W cl ct m2) := by
  have room := E.room; have st := E.st; have ap := E.apart
  have nl := Ent.num_lt (c := c) (p := p) t199
  have a2 := (lib.len _ nl).2
  have byt := fun j => lib.byte _ j nl
  have e2 : ∀ i, ¬ (B + (p.len + (litLen c t p).1) ≤ i ∧ i < W.hi) → m2 i = mv i := fun i hi => by
    rw [em]; simp only [put]; rw [ite_eq_right (by omega), ite_eq_right (by omega)]
  refine ⟨fun a w i r hi => ?_, Ent.Opd.entry t136 L1 (vw_bad.trans (B1.trans vw_bad.symm)) (vw_bad.trans (.trans ?_ vw_bad.symm)) (fun i hi => ?_) fun j hj => ?_⟩
  · have := E.sep a w r (by omega); exact (e2 _ (by omega)).trans (K1 a w i r hi)
  · exact le_congr fun j hj => e2 _ (by omega)
  · show vw W cl ct m2 (0 + i) = vw W cl ct mv (0 + i)
    exact vw_same Li base (by omega) e2 (.inl (by omega))
  · have := byt j hj
    show vw W cl ct m2 (0 + (p.len + (litLen c t p).1) + j) = _
    rw [← this, vw_dst base (by omega) (by omega), em]; simp only [put]
    by_cases h : j < 32
    · rw [ite_eq_right (by omega), ite_eq_left (by omega)]; congr 2; omega
    · rw [ite_eq_left (by omega)]; congr 2; omega

/-! ### The end -/
/-- The last stores, by positions. -/
theorem vw_puts {m : Nat → Byte} {x y z : Nat → Byte} (Li : Lies W cl ct) : vw W cl ct (put (put (put m W.tlo 8 x) (W.tlo + 8) 8 y) (W.tlo + 16) 8 z) =
    put (put (put (vw W cl ct m) (W.virt cl).tlo 8 x) ((W.virt cl).tlo + 8) 8 y) ((W.virt cl).tlo + 16) 8 z := by
  rw [vw_put Li (by decide), vw_put Li (by decide)]
  have : vw W cl ct (put m W.tlo 8 x) = put (vw W cl ct m) (W.virt cl).tlo 8 x := vw_put (k := 0) Li (by decide)
  rw [this]

end Minlz.Simd
