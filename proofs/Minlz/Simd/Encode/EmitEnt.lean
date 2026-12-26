import Minlz.Simd.Ent
import Minlz.Simd.Encode.Emit
import Minlz.Spec.SimdEncodePhrases
/-! An encoder's operations where a decoder has a phrase book, on streams rather than on memory: all that is right for a decoder without one is right for it too, and
an operation can copy an entry. -/
namespace Minlz.Simd.Ent
open Minlz.Asm
variable {b : Book} {c c' : Chunk} {k n m t : Nat} {p q : Pos} {s s' s1 : Streams} {src : Bytes}

/-! ### What the operations read -/
theorem litLen_congr (h1 : ∀ i, i < p.ll + t / 2 % 2 → c'.ll i = c.ll i) (h2 : ∀ i, i < (litLen c t p).2 → c'.esc i = c.esc i) : litLen c' t p = litLen c t p := by
  unfold litLen at *; split
  · next x => rw [ite_eq_left x] at h2; rw [h1 _ (by omega)]; exact length_congr h2
  · rfl
theorem num_congr (h : Agree c c' n (adv b c t p)) (ht : ¬ t < 136) : num c' t p = num c t p := by
  unfold num; rw [bits_congr fun j _ hj => h.raw j ?_]
  simp only [adv, ite_eq_right ht]; exact hj
theorem lits_congr (h : Agree c c' n (adv b c t p)) (ht : ¬ t < 136) : litLen c' t p = litLen c t p :=
  litLen_congr (fun i hi => h.ll i (by simp only [adv, ite_eq_right ht]; exact hi)) fun i hi => h.esc i (by simp only [adv, ite_eq_right ht]; exact hi)
theorem adv_congr (h : Agree c c' n (adv b c t p)) : adv b c' t p = adv b c t p := by
  by_cases x : t < 136
  · rw [adv_plain x] at h ⊢; rw [adv_plain x]; exact Simd.adv_congr h
  · simp only [adv, ite_eq_right x, lits_congr h x, num_congr h x]
theorem step_congr (h : Agree c c' n (adv b c t p)) (out : Bytes) : step b c' t p out = step b c t p out := by
  by_cases x : t < 136
  · rw [adv_plain x] at h; simp only [step, ite_eq_left x]; exact Simd.step_congr h out
  · have e : (List.range (litLen c t p).1).map (fun j => c'.lits (p.lit + j) + ref c' p.last out j) =
        (List.range (litLen c t p).1).map fun j => c.lits (p.lit + j) + ref c p.last out j := by
      refine List.map_congr_left fun j hj => ?_
      have hj := List.mem_range.1 hj
      rw [h.lits _ (by simp only [adv, ite_eq_right x]; omega)]; simp only [ref, h.delta, h.flat]
    simp only [step, ite_eq_right x, lits_congr h x, num_congr h x, e]
theorem go_congr {p : Pos} (h : Agree c c' (k + n) (go b c k n p)) : go b c' k n p = go b c k n p ∧ ∀ out, run b c' k n p out = run b c k n p out := by
  induction n generalizing k p with
  | zero => exact ⟨rfl, fun _ => rfl⟩
  | succ n ih =>
    have a : Agree c c' (k + (n + 1)) (adv b c (c.tok k).toNat p) := h.to (go_le b c (k + 1) n _) (Nat.le_refl _)
    have g := ih (k := k + 1) (p := adv b c (c.tok k).toNat p) (by rw [show k + 1 + n = k + (n + 1) by omega]; exact h)
    refine ⟨?_, fun out => ?_⟩
    · rw [go, go, h.tok k (by omega), adv_congr a]; exact g.1
    · rw [run, run, h.tok k (by omega), adv_congr a, step_congr a, funext g.2]
theorem bind_id {α : Type} (o : Option α) : (o.bind fun x => some x) = o := by cases o <;> rfl
theorem run_add (b : Book) (c : Chunk) (k a n : Nat) (p : Pos) (out : Bytes) :
    run b c k (a + n) p out = (run b c k a p out).bind (run b c (k + a) n (go b c k a p)) := by
  induction n with
  | zero => exact (bind_id _).symm
  | succ n ih =>
    rw [← Nat.add_assoc, run_snoc, ih, Option.bind_assoc]
    congr 1; funext o
    rw [run_snoc, go_add, Nat.add_assoc]
theorem goods_congr (e : Agree c c' (k + n) (go b c k n p)) (good : ∀ i, i < n → Good c (k + i) (go b c k i p)) {i : Nat} (hi : i < n) : Good c' (k + i) (go b c' k i p) := by
  have A : Agree c c' (k + (i + 1)) (go b c k (i + 1) p) := by
    have := go_le b c (k + (i + 1)) (n - (i + 1)) (go b c k (i + 1) p)
    refine e.to ?_ (by omega)
    rw [← go_add, show i + 1 + (n - (i + 1)) = n by omega] at this; exact this
  have sn : go b c k (i + 1) p = adv b c (c.tok (k + i)).toNat (go b c k i p) := by rw [go_add]; rfl
  rw [sn] at A
  have g := (go_congr (A.to (adv_le ..) (by omega : k + i ≤ _))).1
  have o := good i hi
  have T := A.tok (k + i) (by omega)
  have L := (litd_le b c (c.tok (k + i)).toNat (go b c k i p)).ll
  rw [g]
  refine ⟨by rw [T]; exact o.tok, by rw [T]; exact o.ent, fun h => ?_, fun h1 h2 => ?_⟩
  · rw [T] at h; rw [A.ll _ (by dsimp only at L; omega)]; exact o.ll h
  · rw [T] at h1 h2; rw [A.sym _ (by rw [adv_plain h1]; simp only [Simd.adv]; rw [ite_eq_right (by omega)]; omega)]; exact o.sym h1 h2
theorem go_flat (b : Book) (f : Bool) (k n : Nat) (p : Pos) : go b (s.chunk f) k n p = go b (s.chunk false) k n p := by
  induction n generalizing k p with
  | zero => rfl
  | succ n ih => rw [go, go]; exact ih _ _

/-! ### Without entries -/
theorem go_plain (h : ∀ i, i < n → (c.tok (k + i)).toNat < 136) (p : Pos) : go b c k n p = Simd.go c k n p ∧ ∀ out, run b c k n p out = Simd.run c k n p out := by
  induction n generalizing k p with
  | zero => exact ⟨rfl, fun _ => rfl⟩
  | succ n ih =>
    have h0 : (c.tok k).toNat < 136 := h 0 (by omega)
    have g := ih (k := k + 1) (fun i hi => by have := h (i + 1) (by omega); rwa [show k + (i + 1) = k + 1 + i by omega] at this) (Simd.adv c (c.tok k).toNat p)
    refine ⟨?_, fun out => ?_⟩
    · rw [go, Simd.go, adv_plain h0]; exact g.1
    · rw [run, Simd.run, adv_plain h0, step, ite_eq_left h0, funext g.2]
/-- What is right for a decoder without a phrase book is right for one that has any. -/
theorem Codes.of (H : Simd.Codes src k p s) : Codes b src k p s := by
  obtain ⟨le, out, all, good, flat, bits, rep⟩ := H
  have t : ∀ f i, i < s.nTok - k → ((s.chunk f).tok (k + i)).toNat < 136 := fun f i hi => by have := (good i hi).tok; exact Nat.lt_succ_of_le this
  have g := fun f => go_plain (b := b) (t f) p
  refine ⟨le, by rw [(g false).2]; exact out, by rw [(g false).1]; exact all, fun i hi => ?_, fun h => by rw [(g true).2]; exact flat h, bits, rep⟩
  have o := good i hi
  rw [(go_plain (b := b) (fun j hj => t false j (by omega)) p).1]
  exact ⟨by have := o.tok; omega, fun h => by have := o.tok; omega, o.ll, fun _ => o.sym⟩

/-! ### More operations -/
/-- The streams of `s` go on in `s'`. -/
structure Grow (s s' : Streams) : Prop where
  ext : Simd.Ext s s'
  le : Le s.at s'.at
  tok : s.nTok ≤ s'.nTok
  ov : s'.overlap = false → s.overlap = false
  grows : Simd.Grows s s'
theorem Grow.rfl : Grow s s :=
  ⟨⟨Eq.refl _, Eq.refl _, fun _ _ => Eq.refl _, fun _ _ => Eq.refl _, fun _ _ => Eq.refl _, fun _ _ => Eq.refl _, fun _ _ => Eq.refl _, fun _ _ => Eq.refl _⟩,
    ⟨Nat.le_refl _, Nat.le_refl _, Nat.le_refl _, Nat.le_refl _, Nat.le_refl _, Nat.le_refl _⟩, Nat.le_refl _, id, fun _ h h' => absurd h' (Nat.not_lt.2 h), Nat.le_of_eq (Nat.add_comm ..)⟩
theorem Grow.trans (h : Grow s s1) (h' : Grow s1 s') : Grow s s' := by
  have a := h.ext; have a' := h'.ext.to h.le h.tok
  refine ⟨⟨Eq.refl _, Eq.refl _, fun i hi => (a'.tok i hi).trans (a.tok i hi), fun i hi => (a'.ll i hi).trans (a.ll i hi), fun i hi => (a'.sym i hi).trans (a.sym i hi),
    fun i hi => (a'.esc i hi).trans (a.esc i hi), fun i hi => (a'.lits i hi).trans (a.lits i hi), fun i hi => (a'.raw i hi).trans (a.raw i hi)⟩,
    h.le.trans h'.le, Nat.le_trans h.tok h'.tok, fun x => h.ov (h'.ov x), fun i h1 h2 => ?_, by have := h.grows.all; have := h'.grows.all; omega⟩
  by_cases c : i < s1.nTok
  · have e : s'.tok i = s1.tok i := h'.ext.tok i c
    rw [e]; exact h.grows.each i h1 c
  · exact h'.grows.each i (by omega) h2
/-- Operations that are right from where `s` ends. -/
theorem Codes.trans (H : Codes b src k p s) (g : Grow s s') (h : Codes b src s.nTok s.at s') : Codes b src k p s' := by
  obtain ⟨⟨a1, a2, a3⟩, out, all, good, flat, _, _⟩ := H
  obtain ⟨e, l, t, ov⟩ := g
  have kn : k + (s.nTok - k) = s.nTok := by omega
  have nn : s'.nTok - k = (s.nTok - k) + (s'.nTok - s.nTok) := by omega
  have g0 := go_congr (b := b) (c := s.chunk false) (c' := s'.chunk false) (k := k) (n := s.nTok - k) (p := p) (by rw [all, kn]; exact e)
  have g1 := go_congr (b := b) (c := s.chunk true) (c' := s'.chunk true) (k := k) (n := s.nTok - k) (p := p) (by rw [go_flat, all, kn]; exact e.flat true)
  have sp : s.pos ≤ s'.pos := l.len
  refine ⟨⟨by omega, by omega, h.le.2.2⟩, ?_, ?_, fun i hi => ?_, fun x => ?_, h.bits, h.rep⟩
  · rw [nn, run_add, g0.2, out, g0.1, all, kn]; exact h.out
  · rw [nn, go_add, g0.1, all, kn]; exact h.all
  · by_cases x : i < s.nTok - k
    · exact goods_congr (by rw [all, kn]; exact e) good x
    · obtain ⟨j, rfl⟩ := Nat.exists_eq_add_of_le (Nat.le_of_not_lt x)
      rw [go_add, g0.1, all, ← Nat.add_assoc, kn]; exact h.good j (by omega)
  · rw [nn, run_add, g1.2, flat (ov x), g1.1, go_flat, all, kn]; exact h.flat x
/-- Where `s` ends, nothing is yet to be right. -/
theorem base (h : s.pos ≤ src.length) (bits : s.nacc < 32 ∧ s.acc < 2 ^ s.nacc) (rep : 0 < s.rep) : Simd.Codes src s.nTok s.at s := by
  refine ⟨⟨Nat.le_refl _, Nat.le_refl _, h⟩, ?_, ?_, fun i hi => absurd hi (by omega), fun _ => ?_, bits, rep⟩ <;> rw [Nat.sub_self] <;> rfl
/-- An operation that copies a match leaves what was there. -/
theorem op_grow {l o : Nat} {r : Bool} (n0 : 0 < n) (hn : n ≤ 288) (h : r = false → s.nacc + rawBits o < 64) : Grow s (s.op src l n o r) := by
  have at' := op_at (s := s) (src := src) (l := l) (n := n) (o := o) (r := r)
  refine ⟨⟨rfl, rfl, fun i hi => ?_, fun i hi => ?_, fun i hi => op_sym' hi, fun i hi => ?_, fun i hi => ?_, fun j hj => ?_⟩, by rw [at']; constructor <;> simp only [Streams.at] <;> omega,
    by rw [op_nTok]; omega, fun h => by rw [op_ov] at h; simp at h; exact h.1, fun i h1 h2 => ?_, ?_⟩
  rotate_right 2
  · rw [op_nTok] at h2
    obtain rfl : i = s.nTok := by omega
    rw [op_tok, upd_eq]; unfold Streams.tokOf
    rw [toNat8 (by split <;> split <;> omega)]; omega
  · rw [op_nTok]; simp only [Streams.at, Pos.mk.injEq] at at'; omega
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
  · show rb ((s.op src l n o r).chunk false).raw j = rb (s.chunk false).raw j
    rw [op_raw]
    cases r with
    | true => rfl
    | false => exact raws_lo (h rfl) hj false

/-! ### An entry -/
/-- The token of `l` literals and entry `e`. -/
def tokOf (l e : Nat) : Nat := 136 + 2 * (if l = 0 then 0 else 1) + 4 * Nat.log2 (e + 1)
/-- One operation: `l` literals, and entry `e`, of `n` bytes. -/
def _root_.Minlz.Simd.Streams.ent (s : Streams) (src : Bytes) (l e n : Nat) : Streams :=
  { ((s.lit src l).raws (e + 1 - 2 ^ Nat.log2 (e + 1)) (Nat.log2 (e + 1))).tk (tokOf l e) with pos := s.pos + (l + n) }
section
variable {l e : Nat}
theorem log_ok (h : e < 65535) : Nat.log2 (e + 1) ≤ 15 ∧ 2 ^ Nat.log2 (e + 1) ≤ e + 1 ∧ e + 1 - 2 ^ Nat.log2 (e + 1) < 2 ^ Nat.log2 (e + 1) := by
  have l1 := Nat.log2_self_le (n := e + 1) (by omega)
  have l2 := Nat.lt_log2_self (n := e + 1)
  have := (Nat.log2_lt (n := e + 1) (k := 16) (by omega)).2 (by simp only [Nat.reducePow]; omega)
  rw [Nat.pow_succ] at l2
  exact ⟨by omega, l1, by omega⟩
theorem ent_at : (s.ent src l e n).at = ⟨s.nLL + (if l = 0 then 0 else 1), s.nSym, s.nEsc + (if 32 < l then 1 else 0), 8 * s.nRaw + s.nacc + Nat.log2 (e + 1), s.nLits + l, s.rep, s.pos + (l + n)⟩ := by
  simp only [Streams.ent, Streams.tk, Streams.raws, Streams.lit, Streams.at, Pos.mk.injEq, true_and, and_true]; omega
theorem ent_raw (f : Bool) : ((s.ent src l e n).chunk f).raw = ((s.raws (e + 1 - 2 ^ Nat.log2 (e + 1)) (Nat.log2 (e + 1))).chunk f).raw := rfl
theorem ent_grow (n0 : 0 < n) (h : e < 65535) (h1 : s.nacc < 32) : Grow s (s.ent src l e n) := by
  have at' := ent_at (s := s) (src := src) (l := l) (e := e) (n := n)
  have := (log_ok h).1
  refine ⟨⟨rfl, rfl, fun i hi => upd_ne (by show i ≠ s.nTok; omega), fun i hi => upd_ne (by show i ≠ s.nLL; simp only [Streams.at] at hi; omega), fun i _ => rfl, fun i hi => ?_, fun i hi => ?_, fun j hj => ?_⟩,
    by rw [at']; constructor <;> simp only [Streams.at] <;> omega, Nat.le_succ _, id, fun i h1 h2 => ?_, by show s.nTok + 1 + s.pos ≤ s.pos + (l + n) + s.nTok; omega⟩
  rotate_right
  · change i < s.nTok + 1 at h2
    obtain rfl : i = s.nTok := by omega
    show 4 ≤ (upd s.tok s.nTok (tokOf l e) s.nTok).toNat
    rw [upd_eq]; unfold tokOf; rw [toNat8 (by split <;> omega)]; omega
  · simp only [Streams.at] at hi
    show (if 32 < l then upd s.esc s.nEsc (l - 33) else s.esc) i = s.esc i
    split
    · rw [upd_ne (by omega)]
    · rfl
  · simp only [Streams.at] at hi
    show (if s.nLits ≤ i ∧ i < s.nLits + l then _ else s.lits i) = s.lits i
    exact ite_eq_right (by omega)
  · show rb ((s.ent src l e n).chunk false).raw j = rb (s.chunk false).raw j
    rw [ent_raw]; exact raws_lo (by omega) hj false

/-- **An entry gives the next `l + n` bytes of the source.** -/
theorem ent_codes (bits : s.nacc < 32 ∧ s.acc < 2 ^ s.nacc) (rep : 0 < s.rep) (hl : l ≤ 288) (he : e < 65535) (hn : (b e).length = n) (le : s.pos + l + n ≤ src.length)
    (eq : (src.drop (s.pos + l)).take n = b e) : Codes b src s.nTok s.at (s.ent src l e n) := by
  obtain ⟨b1, b2⟩ := bits
  have ⟨g1, g2, g3⟩ := log_ok he
  have at' := ent_at (s := s) (src := src) (l := l) (e := e) (n := n)
  have t0 : tokOf l e < 256 := by unfold tokOf; split <;> omega
  have T : ∀ f, (((s.ent src l e n).chunk f).tok s.nTok).toNat = tokOf l e := fun f => by
    show (upd s.tok s.nTok (tokOf l e) s.nTok).toNat = _; rw [upd_eq, toNat8 t0]
  have t4 : numBits (tokOf l e) = Nat.log2 (e + 1) := by unfold numBits tokOf; split <;> omega
  have t2 : tokOf l e / 2 % 2 = if l = 0 then 0 else 1 := by unfold tokOf; split <;> omega
  have t1 : ¬ tokOf l e < 136 := by unfold tokOf; omega
  have L : ∀ f, litLen ((s.ent src l e n).chunk f) (tokOf l e) s.at = (l, s.nEsc + if 32 < l then 1 else 0) := by
    intro f
    show (if _ then length ((s.ent src l e n).chunk f) (upd s.ll s.nLL (min l 33) s.nLL).toNat s.nEsc else (0, s.nEsc)) = _
    rw [t2, upd_eq, toNat8 (show min l 33 < 256 by omega)]
    by_cases c : l = 0
    · subst c; rfl
    · rw [ite_eq_right c, ite_eq_left rfl]
      unfold length
      by_cases d : 32 < l
      · rw [ite_eq_right (by omega), ite_eq_left d]
        show (33 + ((if 32 < l then upd s.esc s.nEsc (l - 33) else s.esc) s.nEsc).toNat, _) = _
        rw [ite_eq_left d, upd_eq, toNat8 (by omega)]; congr 1; omega
      · rw [ite_eq_left (by omega), ite_eq_right d]; congr 1; omega
  have N : ∀ f, num ((s.ent src l e n).chunk f) (tokOf l e) s.at = e := by
    intro f
    unfold num; rw [t4, ent_raw]
    show _ + Simd.bits _ (8 * s.nRaw + s.nacc) _ = _
    rw [raws_bits (by omega) b2 g3]; omega
  have A : adv b ((s.ent src l e n).chunk false) (tokOf l e) s.at = (s.ent src l e n).at := by
    unfold adv; rw [at', ite_eq_right t1, L, N, hn, t2, t4]; simp only [Streams.at, Nat.add_assoc]
  have S : ∀ f, step b ((s.ent src l e n).chunk f) (tokOf l e) s.at (src.take s.pos) = some (src.take (s.pos + (l + n))) := by
    intro f
    simp only [step, ite_eq_right t1, L, N]
    have E : (src.take s.pos ++ (List.range l).map fun j => ((s.ent src l e n).chunk f).lits (s.at.lit + j) + ref ((s.ent src l e n).chunk f) s.at.last (src.take s.pos) j) =
        src.take (s.pos + l) := by
      rw [List.take_add]; congr 1
      apply List.ext_getElem (by simp; omega)
      intro i h1 h2
      have hi : i < l := by simpa using h1
      simp only [List.getElem_map, List.getElem_range, ref, Streams.chunk, true_or, ite_true, List.getElem_take, List.getElem_drop, Streams.at, Streams.ent, Streams.tk, Streams.raws, Streams.lit]
      rw [ite_eq_left (by omega), Nat.add_sub_cancel_left]
      simp [List.getD_eq_getElem?_getD, show s.pos + i < src.length by omega]
    rw [E, ← eq, ← List.take_add, Nat.add_assoc]
  have one : (s.ent src l e n).nTok - s.nTok = 1 := by show s.nTok + 1 - s.nTok = 1; omega
  refine ⟨⟨Nat.le_succ _, by show s.pos ≤ s.pos + (l + n); omega, by show s.pos + (l + n) ≤ _; omega⟩, ?_, ?_, fun i hi => ?_, fun _ => ?_, ?_, rep⟩
  · rw [one]; simp only [run, T]; exact (bind_id _).trans (S false)
  · rw [one]; simp only [go, T]; exact A
  · obtain rfl : i = 0 := by omega
    simp only [go, Nat.add_zero]
    refine ⟨by rw [T]; unfold tokOf; split <;> omega, fun _ => by rw [T]; unfold tokOf; omega, fun h => ?_, fun h => by rw [T] at h; exact absurd h t1⟩
    rw [T, t2] at h
    have : l ≠ 0 := by intro e; simp [e] at h
    show 1 ≤ (upd s.ll s.nLL (min l 33) s.nLL).toNat ∧ (upd s.ll s.nLL (min l 33) s.nLL).toNat ≤ 33
    rw [upd_eq, toNat8 (by omega)]; omega
  · rw [one]; simp only [run, T]; exact (bind_id _).trans (S true)
  · exact ⟨Nat.mod_lt _ (by decide), raws_acc (s := s) b2 g3⟩
end

/-! ### Both kinds -/
theorem entries_add (f : Nat → Byte) (k a n : Nat) : entries f k (a + n) = entries f k a + entries f (k + a) n := by
  unfold entries
  rw [List.range_add, List.countP_append, List.countP_map]
  congr 2; funext i; simp only [Function.comp, Nat.add_assoc]
theorem entries_congr {f g : Nat → Byte} (h : ∀ i, k ≤ i → i < k + n → f i = g i) : entries f k n = entries g k n := by
  unfold entries
  refine List.countP_congr fun i hi => ?_
  rw [h (k + i) (by omega) (by have := List.mem_range.1 hi; omega)]
/-- Whatever `s` was right for, `s'` is too, with `n` entries more. -/
structure Kept (b : Book) (src : Bytes) (s s' : Streams) (n : Nat) : Prop where
  codes : ∀ k p, Codes b src k p s → Codes b src k p s'
  plain : n = 0 → ∀ k p, Simd.Codes src k p s → Simd.Codes src k p s'
  count : entries s'.tok s.nTok (s'.nTok - s.nTok) = n
  grow : Grow s s'
theorem Kept.rfl : Kept b src s s 0 := ⟨fun _ _ h => h, fun _ _ _ h => h, by rw [Nat.sub_self]; exact Eq.refl _, .rfl⟩
theorem Kept.trans (h : Kept b src s s1 n) (h' : Kept b src s1 s' m) : Kept b src s s' (n + m) := by
  have t := h.grow.tok; have t' := h'.grow.tok
  refine ⟨fun k p x => h'.codes k p (h.codes k p x), fun z k p x => h'.plain (by omega) k p (h.plain (by omega) k p x), ?_, h.grow.trans h'.grow⟩
  rw [show s'.nTok - s.nTok = (s1.nTok - s.nTok) + (s'.nTok - s1.nTok) by omega, entries_add, show s.nTok + (s1.nTok - s.nTok) = s1.nTok by omega, h'.count,
    entries_congr (f := s'.tok) (g := s1.tok) fun i _ hi => h'.grow.ext.tok i (by omega), h.count]
/-- Operations that copy only matches. -/
theorem Kept.of (h : ∀ k p, Simd.Codes src k p s → Simd.Codes src k p s') (g : Grow s s') (le : s.pos ≤ src.length) (bits : s.nacc < 32 ∧ s.acc < 2 ^ s.nacc) (rep : 0 < s.rep) :
    Kept b src s s' 0 := by
  have B := h _ _ (base le bits rep)
  refine ⟨fun k p H => H.trans g (.of B), fun _ => h, ?_, g⟩
  unfold entries
  rw [List.countP_eq_zero]
  intro i hi
  have := (B.good i (List.mem_range.1 hi)).tok
  change (s'.tok (s.nTok + i)).toNat ≤ 135 at this
  simp only [decide_eq_true_eq]; omega
/-- One that copies an entry. -/
theorem Kept.ent {l e : Nat} (n0 : 0 < n) (bits : s.nacc < 32 ∧ s.acc < 2 ^ s.nacc) (rep : 0 < s.rep) (hl : l ≤ 288) (he : e < 65535) (hn : (b e).length = n) (le : s.pos + l + n ≤ src.length)
    (eq : (src.drop (s.pos + l)).take n = b e) : Kept b src s (s.ent src l e n) 1 := by
  have g := ent_grow (src := src) (l := l) (n := n) n0 he bits.1
  refine ⟨fun k p H => H.trans g (ent_codes bits rep hl he hn le eq), fun z => absurd z (by decide), ?_, g⟩
  have t0 : tokOf l e < 256 := by have := (log_ok he).1; unfold tokOf; split <;> omega
  rw [show (s.ent src l e n).nTok - s.nTok = 1 by show s.nTok + 1 - s.nTok = 1; omega]
  show (List.range 1).countP (fun i => 136 ≤ (upd s.tok s.nTok (tokOf l e) (s.nTok + i)).toNat) = 1
  simp only [List.range_one, List.countP_singleton, Nat.add_zero, upd_eq, toNat8 t0]
  rw [ite_eq_left]; simp only [decide_eq_true_eq]; unfold tokOf; omega
end Minlz.Simd.Ent
