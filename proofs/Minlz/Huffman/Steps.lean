import Minlz.Huffman.Run
/-! The Huffman decoder: what the proofs about a step share, and the run over all steps, whichever CPU runs them. -/
namespace Minlz.Huffman
open Minlz.Asm
variable {W : World} {A : Adrs} {P : Prog} {ops : List Op} {k : Nat} {m0 m : Nat → Byte} {Q : St → Prop} {o : Op}

theorem byteOf_shr {v i j : Nat} : byteOf (v / 256 ^ i) j = byteOf v (i + j) := by
  simp only [byteOf, Nat.div_div_eq_div_mul, ← Nat.pow_add]

theorem and_one {n : Nat} : n &&& 1 = n % 2 := by simp [Nat.and_one_is_mod]
/-- Bounds of a step's numbers. -/
theorem Rec.lt {m : Nat → Byte} {x : Nat} (R : Rec m x o) :
    o.kind < 256 ∧ o.flags < 256 ∧ o.d < 256 ∧ o.p < 256 ∧ o.q < 256 ∧ o.k < 4294967296 ∧ o.bm < 4294967296 ∧ o.out < 4294967296 ∧ o.l < 4294967296 ∧ o.r < 4294967296 := by
  have a := fun x => le_lt m x 1; have b := fun x => le_lt m x 4
  have := R.kind ▸ a _; have := R.flags ▸ a _; have := R.d ▸ a _; have := R.p ▸ a _; have := R.q ▸ a _
  have := R.k ▸ b _; have := R.bm ▸ b _; have := R.out ▸ b _; have := R.l ▸ b _; have := R.r ▸ b _
  omega

/-- A part of a place that a step writes. -/
theorem Out.sub {a z b w : Nat} (h : Out W a z) (h1 : a ≤ b) (h2 : b + w ≤ a + z) : Out W b w := by
  rcases h with h | h
  · exact .inl (by omega)
  · exact .inr (by omega)
/-- One of the step's numbers, where the code loads it. -/
theorem Env.fld (E : Env W A P ops m0) (K : Kept W m0 m) (hk : k < ops.length) {i w v y : Nat} (h : Asm.le m0 (A.ops + 32 * k + i) w = v) (hi : i + w ≤ 32) (hy : y = A.ops + 32 * k + i) :
    W.ro y w ∧ Asm.le m y w = v := by
  have q : W.ro y w := E.opsro _ _ (by omega) (by omega)
  exact ⟨q, by rw [E.le K q, hy]; exact h⟩
/-- One of the numbers in Go's record of the arguments, where the code loads it. -/
theorem Env.argf (E : Env W A P ops m0) (K : Kept W m0 m) {i v y : Nat} (h : Asm.le m0 (A.args + i) 8 = v) (hi : i + 8 ≤ 104) (hy : y = A.args + i) : W.ro y 8 ∧ Asm.le m y 8 = v := by
  have q : W.ro y 8 := E.argsro _ _ (by omega) (by omega)
  exact ⟨q, by rw [E.le K q, hy]; exact h⟩
/-- The region of a step's bitmap, in memory. -/
structure Map (W : World) (S n : Nat) (m0 : Nat → Byte) (f : Nat → Byte) : Prop where
  ro : ∀ x w, S ≤ x → x + w ≤ S + (n + 7) / 8 → W.ro x w
  val : ∀ i, m0 (S + i) = f i
  top : S + (n + 7) / 8 < 281474976710656
theorem Env.map (E : Env W A P ops m0) (h : o.bm + (o.k + 7) / 8 ≤ P.blockLen) : Map W (A.blk + o.bm) o.k m0 (o.region P) :=
  ⟨fun x w h1 h2 => E.blk x w (by omega) (by omega), fun i => by rw [Op.region, E.block, Nat.add_assoc], by have := E.top; omega⟩
theorem Map.byte {S n : Nat} {f : Nat → Byte} (M : Map W S n m0 f) (E : Env W A P ops m0) (K : Kept W m0 m) {i : Nat} (h : i < (n + 7) / 8) : m (S + i) = f i := by
  rw [← M.val]; exact E.byte K (M.ro (S + i) 1 (by omega) (by omega)) (j := 0) (by decide)

/-- What is copied. -/
structure Source (W : World) (m : Nat → Byte) (a S z : Nat) (f : Nat → Byte) : Prop where
  out : Out W a z
  top : a + z < 281474976710656 ∧ S + z < 281474976710656
  ro : ∀ x w, S ≤ x → x + w ≤ S + z → W.ro x w
  val : ∀ j, j < z → m (S + j) = f j
  apart : z = 0 ∨ S + z ≤ a ∨ a + z ≤ S
theorem Source.at (h : Source W m a S z f) {c j : Nat} (hj : c + j < z) (hc : c ≤ z) : put m a c f (S + c + j) = f (c + j) := by
  have := h.apart
  rw [put_out (by omega), Nat.add_assoc, h.val _ hj]


/-! ### All steps -/
section
variable {Lab : Type} (code : Lab → List (Ln Lab)) (W : World) (Q : St → Prop) (l : Lab) (I : St → Prop)
/-- The code goes on at `l` with the memory `m'`, where `I` says what is in the registers. -/
abbrev Goes (m' : Nat → Byte) : Prop := ∀ u, I u → u.m = m' → Run code W Q (code l) u
/-- What comes after a step, which the code may only go on from if it is fine: it wrote its values, and these are right if its children were out of the way. -/
abbrev Did (A : Adrs) (P : Prog) (m : Nat → Byte) (o : Op) : Prop :=
  o.Fine P → ∀ v, (o.Clear P → ∀ j, j < o.k → v j = o.val P (inner A m) j) → Goes code W Q l I (put m (o.at A) o.k v)
/-- What comes after a step that is not. -/
abbrev Fails (P : Prog) (m0 : Nat → Byte) (o : Op) : Prop := ¬ o.Fine P → ∀ u, I u → Kept W m0 u.m → Run code W Q (code l) u
end
/-- One step after the other. `I k` says what is in the registers before step `k`. The code begins a step at `nx`, goes on after it at `ad`, and refuses it at `fl`. -/
theorem steps_ok {Lab : Type} {code : Lab → List (Ln Lab)} {nx ad fl : Lab} {I : Nat → St → Prop} (E : Env W A P ops m0)
    (one : ∀ {k : Nat} {m : Nat → Byte} {o : Op}, Kept W m0 m → k < ops.length → Rec m0 (A.ops + 32 * k) o → Did code W Q ad (I k) A P m o → Fails code W Q fl (I k) P m0 o →
      ∀ {s}, I k s → s.m = m → Run code W Q (code nx) s)
    (more : ∀ {k : Nat} {s : St}, k < ops.length → I k s → (∀ u, I (k + 1) u → u.m = s.m → Run code W Q (code nx) u) → Run code W Q (code ad) s)
    (fail : ∀ {k : Nat} {s : St}, Kept W m0 s.m → k < ops.length → I k s → (∀ u : St, u.m = s.m → u.rt = k → Q u) → Run code W Q (code fl) s)
    (ok : ∀ {s : St}, I ops.length s → (∀ u : St, u.m = s.m → u.rt = 18446744073709551615 → Q u) → Run code W Q (code nx) s) :
    ∀ (l : List Op) {k : Nat} {m : Nat → Byte} {b : Bufs} {s : St}, ops.drop k = l → k + l.length = ops.length → Kept W m0 m →
    ∀ (C : Prop), (C → Holds A P m b) → (∀ u, Kept W m0 u.m → (u.rt = match bad P l with | none => 18446744073709551615 | some i => k + i) →
      (bad P l = none → C → (∀ o ∈ l, o.Clear P) → Holds A P u.m (run P l b)) → Q u) → I k s → s.m = m → Run code W Q (code nx) s
  | [], k, m, b, s, _, hl, K, C, H, q, F, hm => by
    simp only [List.length_nil, Nat.add_zero] at hl; subst hl
    exact ok F fun u h1 h2 => q u (by rw [h1, hm]; exact K) h2 fun _ c _ => by rw [h1, hm]; exact H c
  | o :: l, k, m, b, s, hd, hl, K, C, H, q, F, hm => by
    simp only [List.length_cons] at hl
    have hk : k < ops.length := by omega
    obtain ⟨e1, e2⟩ := List.cons.inj ((List.drop_eq_getElem_cons hk).symm.trans hd)
    have R := E.recs k hk; rw [e1] at R
    refine one K hk R (fun fine v hv u F' hm' => ?_) (fun nf u F K => fail K hk F fun t h1 h2 => ?_) F hm
    · have e : bad P (o :: l) = (bad P l).map (· + 1) := by simp only [bad]; rw [ite_eq_left fine]
      refine more hk F' fun u' F' hm'' => steps_ok E one more fail ok l (k := k + 1) (b := o.next P b) e2 (by omega) ((E.out fine.1).kept K (Nat.le_refl _)) (C ∧ o.Clear P)
        (fun c => (H c.1).next E fine (hv c.2)) (fun t K r H' => q t K ?_ fun h c cl => ?_) F' (hm''.trans hm')
      · rw [e, r]; cases bad P l with
        | none => rfl
        | some i => exact Nat.add_right_comm .. |>.trans (Nat.add_assoc ..)
      · rw [e, Option.map_eq_none_iff] at h
        exact H' h ⟨c, cl o (List.mem_cons_self ..)⟩ fun x hx => cl x (List.mem_cons_of_mem _ hx)
    · have e : bad P (o :: l) = some 0 := by simp only [bad]; rw [ite_eq_right nf]
      exact q t (by rw [h1]; exact K) (by rw [e]; exact h2) fun h => by rw [e] at h; cases h
/-- The comparison of the size of the scratch buffer with what is spare in it. -/
theorem slt128 {n : Nat} (h : n < 281474976710656) : Sz.q.slt n 128 = some (decide (n < 128)) := by
  refine congrArg some (decide_eq_decide.mpr ?_); omega
end Minlz.Huffman
