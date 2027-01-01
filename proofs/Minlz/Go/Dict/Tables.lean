import Minlz.Go.Book
/-! # The hash tables of an assembly encoder with a dictionary

Each entry is a position before the end of what `insertBytes` is given, or what it was before. So a table of zeros, or one of positions in the content, only has positions that an encoder may read. -/
open Go2Lean Std.WP
namespace minlz
/-- An entry of `w` bytes. -/
def ent (w : Nat) (s : Slice UInt8) (i : Nat) : Nat := Binary.leValue ((List.range w).map fun j => s.at! (w * i + j))
theorem ent_congr {w : Nat} {s t : Slice UInt8} {i : Nat} (h : ∀ j, j < w → s.at! (w * i + j) = t.at! (w * i + j)) : ent w s i = ent w t i := by
  unfold ent; congr 1; exact List.map_congr_left fun j hj => h j (List.mem_range.1 hj)
/-- What a store of `w` bytes at entry `k` leaves. -/
theorem ent_store {w : Nat} {s r t : Slice UInt8} {x : Int} {k v i : Nat} (hx : x = (w * k : Nat)) (h0 : (r.size : Int) = s.size - x) (hw : w * (k + 1) ≤ s.size)
    (hr : r.data.toList.take w = Binary.leBytes w v)
    (h2 : ∀ j : Nat, w ≤ j → j < r.size → r.at! j = s.at! (x.toNat + j))
    (h1 : ∀ j : Nat, t.at! j = if x.toNat ≤ j ∧ j < s.size then r.at! (j - x.toNat) else s.at! j) (hi : w * (i + 1) ≤ s.size) :
    ent w t i = if i = k then v % 256 ^ w else ent w s i := by
  subst hx
  have a1 : w * (k + 1) = w * k + w := Nat.mul_succ w k; have a2 : w * (i + 1) = w * i + w := Nat.mul_succ w i
  rw [Int.toNat_natCast] at *
  split
  · next e =>
    subst e
    have : (List.range w).map (fun j => t.at! (w * i + j)) = Binary.leBytes w v := by
      rw [← hr]
      refine List.ext_getElem (by simp; have : r.data.size = r.size := rfl; omega) fun j b1 b2 => ?_
      have b1 : j < w := by simpa using b1
      have hj : j < r.data.size := by have : r.data.size = r.size := rfl; omega
      simp only [List.getElem_map, List.getElem_range, List.getElem_take, Array.getElem_toList]
      rw [h1, ite_eq_left ⟨by omega, by omega⟩, Nat.add_sub_cancel_left]
      show r.data[j]! = _
      rw [getElem!_pos r.data j hj]
    unfold ent; rw [this]
    simp [Binary.valueOf, Binary.bytesOf]
  · next e =>
    refine ent_congr fun j hj => ?_
    rw [h1]
    rcases Nat.lt_or_gt_of_ne e with g | g
    · have := Nat.mul_le_mul_left w (show i + 1 ≤ k from g)
      rw [ite_eq_right (by omega)]
    · have := Nat.mul_le_mul_left w (show k + 1 ≤ i from g)
      split
      · next c => rw [h2 _ (by omega) (by omega), show w * k + (w * i + j - w * k) = w * i + j by omega]
      · rfl

theorem dictHasher.«at».correct : dictHasher.«at».spec := by
  intro h b p
  vcgen [dictHasher.«at»]
  all_goals first | assumption | omega | (go_split_ands <;> first | assumption | omega)
go_spec dictHasher.«at».correct

/-- How many bytes an entry has. -/
def wd (d : dictClass) : Nat := if d.kind = 3 then 2 else 4
theorem before_iff {d : dictClass} {i off : Int64} : before (some d) i off ↔ (i.toInt = 0 → off.toInt = 0) ∧ (i.toInt = 1 → (d.tabs.at! 0).bits ≠ 0 ∧ off.toInt = (wd d : Int) * 2 ^ (d.tabs.at! 0).bits.toNat) := by
  constructor
  · rintro ⟨_, h, k⟩; cases h; unfold wd; split at k <;> split <;> first | contradiction | exact k
  · intro k; refine ⟨d, rfl, ?_⟩; unfold wd at k; split at k <;> split <;> first | contradiction | exact k
theorem written_iff {d : dictClass} {t t0 : Slice UInt8} {to : Int64} :
    written (some d) t t0 to ↔ t.data.size = t0.data.size ∧ ∀ i : Nat, wd d * (i + 1) ≤ t.data.size → ent (wd d) t i = ent (wd d) t0 i ∨ (ent (wd d) t i : Int) < to.toInt := by
  constructor
  · rintro ⟨_, h, k⟩; cases h; exact k
  · exact fun k => ⟨d, rfl, k⟩
theorem written_refl {d : dictClass} {t : Slice UInt8} {to : Int64} : written (some d) t t to := written_iff.2 ⟨rfl, fun _ _ => .inl rfl⟩
/-- What a loop knows of the table that it has come to. `o` is the number of its first entry. -/
theorem place {d : dictClass} {tab : Slice UInt8} {i off : Int64} (S : sized (some d) tab) (B : before (some d) i off) (i0 : 0 ≤ i.toInt) (i2 : i.toInt < 2)
    (nz : ¬ (d.tabs.data[i.toInt.toNat]!).bits = 0) : ∃ o : Nat, off.toInt = (wd d * o : Nat) ∧ wd d * (o + 2 ^ (d.tabs.data[i.toInt.toNat]!).bits.toNat) ≤ tab.data.size ∧ o ≤ 2 ^ 17 ∧
      4 ≤ (d.tabs.data[i.toInt.toNat]!).hash.toNat ∧ (d.tabs.data[i.toInt.toNat]!).hash.toNat ≤ 8 ∧ 8 ≤ (d.tabs.data[i.toInt.toNat]!).bits.toNat ∧ (d.tabs.data[i.toInt.toNat]!).bits.toNat ≤ 17 := by
  obtain ⟨_, h, n2, k, ts, size⟩ := S; cases h
  obtain ⟨b0, b1⟩ := before_iff.1 B
  have size : tab.data.size = wd d * (2 ^ (d.tabs.at! 0).bits.toNat + if (d.tabs.at! 1).bits = 0 then 0 else 2 ^ (d.tabs.at! 1).bits.toNat) := by
    unfold wd; split at size <;> split <;> first | contradiction | (split at size <;> split <;> first | contradiction | (show tab.size = _; exact_mod_cast size))
  rcases (show i.toInt = 0 ∨ i.toInt = 1 by omega) with e | e
  · have z := b0 e; rw [e] at nz ⊢
    refine ⟨0, by rw [z]; simp, ?_, by omega, ts _ (.inl rfl)⟩
    rw [size, Nat.zero_add]; exact Nat.mul_le_mul_left _ (Nat.le_add_right ..)
  · obtain ⟨_, z⟩ := b1 e; rw [e] at nz ⊢
    have t0 := ts _ (.inl rfl)
    refine ⟨2 ^ (d.tabs.at! 0).bits.toNat, by rw [z]; simp, ?_, Nat.pow_le_pow_right (by omega) t0.2.2.2, ts _ (.inr ⟨rfl, nz⟩)⟩
    rw [size, ite_eq_right (show ¬ (d.tabs.at! 1).bits = 0 from nz)]; exact Nat.le_refl _
/-- The offset of an entry, as Go computes it. -/
theorem entry_at {d : dictClass} {off r x : Int64} {o K n w : Nat} (hw : w = wd d) (h : off.toInt = (wd d * o : Nat)) (m : o ≤ 2 ^ 17) (r0 : 0 ≤ r.toInt) (r1 : r.toInt < (K : Int)) (kl : K ≤ 2 ^ 17) (e : wd d * (o + K) ≤ n)
    (hx : x = off + Int64.ofNat w * r) : ∃ k : Nat, x.toInt = (wd d * k : Nat) ∧ wd d * (k + 1) ≤ n ∧ k ≤ 2 ^ 18 := by
  obtain ⟨j, hj⟩ := Int.eq_ofNat_of_zero_le r0
  rw [hj] at r1
  have r1 : j < K := by exact_mod_cast r1
  have z : (Int64.ofNat w).toInt = w := by subst hw; unfold wd; split <;> rfl
  have le : wd d * (o + j + 1) ≤ wd d * (o + K) := Nat.mul_le_mul_left _ (by omega)
  have w4 : w = 2 ∨ w = 4 := by subst hw; unfold wd; split <;> simp
  refine ⟨o + j, ?_, by omega, by omega⟩
  subst hx
  have g1 : Int.bmod ((w : Int) * (j : Nat)) (2 ^ 64) = w * (j : Nat) := by rcases w4 with q | q <;> (rw [q]; exact Int.bmod_eq_of_le (by omega) (by omega))
  rw [Int64.toInt_add, Int64.toInt_mul, h, hj, z, ← hw, g1]
  have g2 : ((w * o : Nat) : Int) + w * (j : Nat) = (w * (o + j) : Nat) := by rw [Nat.mul_add]; push_cast; rfl
  rw [g2]; rcases w4 with q | q <;> (rw [q]; exact Int.bmod_eq_of_le (by omega) (by omega))
/-- A store of a position below `to` keeps what is known of all entries. -/
theorem written_put' {d : dictClass} {s e r t t0 : Slice UInt8} {to : Int64} {y : Int} {k v : Nat} (W : written (some d) s t0 to) (hx : y = (wd d * k : Nat)) (hk : wd d * (k + 1) ≤ s.data.size) (hv : ((v % 256 ^ wd d : Nat) : Int) < to.toInt)
    (e0 : (e.data.size : Int) = (s.data.size : Int) - y) (e1 : ∀ j : Nat, j < e.data.size → e.data[j]! = s.data[y.toNat + j]!) (r0 : r.data.size = e.data.size) (r1 : r.data.toList = Binary.bytesOf false (wd d) v ++ e.data.toList.drop (wd d))
    (h0 : t.data.size = s.data.size) (h1 : ∀ j : Nat, t.data[j]! = if y.toNat ≤ j ∧ j < (s.data.size : Int).toNat then r.data[j - y.toNat]! else s.data[j]!) : written (some d) t t0 to := by
  obtain ⟨w0, w1⟩ := written_iff.1 W
  refine written_iff.2 ⟨h0.trans w0, fun i hi => ?_⟩
  have hi' : wd d * (i + 1) ≤ s.size := by rw [← show t.data.size = s.size from h0]; exact hi
  have q := ent_store (w := wd d) (s := s) (r := r) (t := t) (i := i) (v := v) hx (by rw [show r.size = e.data.size from r0]; exact e0) hk (by rw [r1]; simp [Binary.bytesOf]) (fun j j1 j2 => ?_) (fun j => h1 j) hi'
  · rw [q]; split
    · exact .inr hv
    · exact w1 i hi'
  · have l2 : j < e.data.size := Nat.lt_of_lt_of_eq j2 r0
    show r.data[j]! = s.data[_]!
    rw [← e1 j l2, getElem!_pos r.data j j2, getElem!_pos e.data j l2, ← Array.getElem_toList, ← Array.getElem_toList]
    simp only [r1]
    rw [List.getElem_append_right (by simpa using j1)]; simp; congr 1; omega
theorem conv16 (p : Int64) (h : 0 ≤ p.toInt) : ((conv p : UInt16).toNat : Int) = p.toInt % 65536 := by
  have := p.toInt_lt; show ((UInt16.ofInt p.toInt).toNat : Int) = _; simp [UInt16.ofInt]; omega
theorem conv32 (p : Int64) (h : 0 ≤ p.toInt) : ((conv p : UInt32).toNat : Int) = p.toInt % 4294967296 := by
  have := p.toInt_lt; show ((UInt32.ofInt p.toInt).toNat : Int) = _; simp [UInt32.ofInt]; omega
theorem shl2 : ∀ k : Nat, k ≤ 17 → 8 ≤ k → ((2 : Int64) <<< Int64.ofNat k).toInt = 2 * (2 : Int) ^ k := by decide
theorem shl4 : ∀ k : Nat, k ≤ 17 → 8 ≤ k → ((4 : Int64) <<< Int64.ofNat k).toInt = 4 * (2 : Int) ^ k := by decide
/-- The next table starts behind this one. -/
theorem before_next {d : dictClass} {i off y : Int64} (B : i.toInt < 2 → before (some d) i off) (i0 : 0 ≤ i.toInt) (i2 : (i.toInt + 1).bmod (2 ^ 64) < 2) (nz : ¬ (d.tabs.data[i.toInt.toNat]!).bits = 0) (i3 : i.toInt < 2)
    (hy : y.toInt = (wd d : Int) * 2 ^ (d.tabs.data[i.toInt.toNat]!).bits.toNat) : before (some d) (i + 1) (off + y) := by
  have e : (i + 1).toInt = i.toInt + 1 := by rw [Int64.toInt_add]; exact Int.bmod_eq_of_le (by show _ ≤ i.toInt + 1; omega) (by show i.toInt + 1 < _; omega)
  obtain ⟨b0, _⟩ := before_iff.1 (B i3)
  rw [← Int64.toInt_one, ← Int64.toInt_add] at i2
  have z : i.toInt = 0 := by omega
  have o := b0 z
  rw [z] at nz hy
  refine before_iff.2 ⟨fun h => by omega, fun _ => ⟨nz, ?_⟩⟩
  have l := y.toInt_lt; have g := y.le_toInt
  rw [Int64.toInt_add, o, Int.zero_add, Int.bmod_eq_of_le (by simpa using g) (by simpa using l)]; exact hy

/-- `written`, with what it says of the size as a fact of its own. -/
def Wr (d : dictClass) (t t0 : Slice UInt8) (to : Int64) : Prop := written (some d) t t0 to
theorem wr_iff {d : dictClass} {t t0 : Slice UInt8} {to : Int64} : written (some d) t t0 to ↔ t.data.size = t0.data.size ∧ Wr d t t0 to := ⟨fun w => ⟨(written_iff.1 w).1, w⟩, fun w => w.2⟩
/-- All that a loop knows of its table: of the table's number, its hashes, and where an entry is. -/
theorem known {d : dictClass} {tab : Slice UInt8} {i off : Int64} (S : sized (some d) tab) (nz : ¬ (d.tabs.data[i.toInt.toNat]!).bits = 0) (i0 : 0 ≤ i.toInt) (i1 : i.toInt < (d.tabs.data.size : Int))
    (B : i.toInt < 2 → before (some d) i off) :
    d.tabs.data.size = 2 ∧ (i.toInt + 1).bmod (2 ^ 64) = i.toInt + 1 ∧ ((d.kind = 3 ∧ wd d = 2) ∨ (¬ d.kind = 3 ∧ wd d = 4)) ∧
      4 ≤ (d.tabs.data[i.toInt.toNat]!).hash.toNat ∧ (d.tabs.data[i.toInt.toNat]!).hash.toNat ≤ 8 ∧ 8 ≤ (d.tabs.data[i.toInt.toNat]!).bits.toNat ∧ (d.tabs.data[i.toInt.toNat]!).bits.toNat ≤ 17 ∧
      ∀ (h : UInt8) (r : Int64), (h.toNat : Int) = 64 - ((d.tabs.data[i.toInt.toNat]!).bits.toNat : Int) → 0 ≤ r.toInt → r.toInt < hashes h →
        ∃ k : Nat, (off.toInt + ((wd d : Int) * r.toInt).bmod (2 ^ 64)).bmod (2 ^ 64) = (wd d * k : Nat) ∧ wd d * (k + 1) ≤ tab.data.size := by
  have n2 : d.tabs.data.size = 2 := by obtain ⟨_, e, n, _⟩ := S; cases e; exact n
  have i2 : i.toInt < 2 := by rw [n2] at i1; exact i1
  obtain ⟨o, o1, o2, o3, t1, t2, t3, t4⟩ := place S (B i2) i0 i2 nz
  refine ⟨n2, Int.bmod_eq_of_le (by omega) (by omega), ?_, t1, t2, t3, t4, fun h r sh r0 r1 => ?_⟩
  · unfold wd; split
    · next q => exact .inl ⟨q, rfl⟩
    · next q => exact .inr ⟨q, rfl⟩
  · have K : hashes h = ((2 ^ (d.tabs.data[i.toInt.toNat]!).bits.toNat : Nat) : Int) := by
      show (2 : Int) ^ (64 - h.toNat) = _
      rw [show 64 - h.toNat = (d.tabs.data[i.toInt.toNat]!).bits.toNat by omega]; simp
    rw [K] at r1
    obtain ⟨k, k1, k2, _⟩ := entry_at (w := wd d) rfl o1 o3 r0 r1 (Nat.pow_le_pow_right (by omega) t4) o2 rfl
    refine ⟨k, ?_, k2⟩
    rw [← k1, Int64.toInt_add, Int64.toInt_mul]
    congr 3; unfold wd; split <;> rfl
theorem two_tabs {d : dictClass} {tab : Slice UInt8} (S : sized (some d) tab) : d.tabs.data.size = 2 := by obtain ⟨_, e, n, _⟩ := S; cases e; exact n

theorem succ_i {i : Int64} (i0 : 0 ≤ i.toInt) (h : i.toInt < 2) : (i.toInt + 1).bmod (2 ^ 64) = i.toInt + 1 := Int.bmod_eq_of_le (by omega) (by omega)
/-- Only the second table can be missing. -/
theorem last_tab {d : dictClass} {tab : Slice UInt8} {i : Int64} (S : sized (some d) tab) (z : (d.tabs.data[i.toInt.toNat]!).bits = 0) (i0 : 0 ≤ i.toInt) (i1 : i.toInt < (d.tabs.data.size : Int)) :
    d.tabs.data.size = 2 ∧ i.toInt = 1 := by
  have n2 := two_tabs S
  refine ⟨n2, ?_⟩
  obtain ⟨_, e, _, _, t, _⟩ := S; cases e
  rcases (show i.toInt = 0 ∨ i.toInt = 1 by omega) with e | e
  · rw [e] at z; have := (t _ (.inl rfl)).2.2.1
    rw [show (d.tabs.at! 0).bits = 0 from z] at this; exact absurd this (by decide)
  · exact e
/-- The stores of the two loops, as Go computes the place `y`. -/
theorem put16 {d : dictClass} {s e r t t0 : Slice UInt8} {p to : Int64} {y : Int} {k : Nat}
    (h1 : ∀ j : Nat, t.data[j]! = if y.toNat ≤ j ∧ j < (s.data.size : Int).toNat then r.data[j - y.toNat]! else s.data[j]!)
    (h0 : t.data.size = s.data.size) (w : wd d = 2) (_ : d.kind = 3) (sz : s.data.size = t0.data.size) (W : Wr d s t0 to) (hy : y = (2 * k : Nat)) (hk : 2 * (k + 1) ≤ s.data.size)
    (r0 : r.data.size = e.data.size) (r1 : r.data.toList = Binary.bytesOf false 2 (conv p : UInt16).toNat ++ e.data.toList.drop 2)
    (e0 : (e.data.size : Int) = (s.data.size : Int) - y) (e1 : ∀ j : Nat, j < e.data.size → e.data[j]! = s.data[y.toNat + j]!)
    (p0 : 0 ≤ p.toInt) (p1 : p.toInt < to.toInt) : Wr d t t0 to := by
  have v := conv16 p p0
  exact written_put' W (by rw [w]; exact hy) (by rw [w]; exact hk) (v := (conv p : UInt16).toNat) (by rw [w]; omega) e0 e1 r0 (by rw [w]; exact r1) h0 h1
theorem put32 {d : dictClass} {s e r t t0 : Slice UInt8} {p to : Int64} {y : Int} {k : Nat}
    (h1 : ∀ j : Nat, t.data[j]! = if y.toNat ≤ j ∧ j < (s.data.size : Int).toNat then r.data[j - y.toNat]! else s.data[j]!)
    (h0 : t.data.size = s.data.size) (w : wd d = 4) (sz : s.data.size = t0.data.size) (W : Wr d s t0 to) (hy : y = (4 * k : Nat)) (hk : 4 * (k + 1) ≤ s.data.size)
    (r0 : r.data.size = e.data.size) (r1 : r.data.toList = Binary.bytesOf false 4 (conv p : UInt32).toNat ++ e.data.toList.drop 4)
    (e0 : (e.data.size : Int) = (s.data.size : Int) - y) (e1 : ∀ j : Nat, j < e.data.size → e.data[j]! = s.data[y.toNat + j]!)
    (p0 : 0 ≤ p.toInt) (p1 : p.toInt < to.toInt) : Wr d t t0 to := by
  have v := conv32 p p0
  exact written_put' W (by rw [w]; exact hy) (by rw [w]; exact hk) (v := (conv p : UInt32).toNat) (by rw [w]; omega) e0 e1 r0 (by rw [w]; exact r1) h0 h1

macro "tidy" : tactic => `(tactic| (
  go_norm <;> (try simp only [Lean.Order.meet_apply, Lean.Order.CompleteLattice.ofProp_apply,
    Lean.Order.CompleteLattice.ofProp_prop_eq, Lean.Order.meet_prop_eq_and, Option.some.injEq] at *) <;> (try subst_vars) <;> (try simp only [wr_iff] at *) <;> go_split_ands <;> (try subst_vars)))
/-- What is left of the loops. -/
macro "tables" : tactic => `(tactic| (
  have S := ‹sized (some _) _›
  have N := two_tabs S
  first
  | (exfalso; omega)
  | exact ⟨trivial, written_refl⟩
  | (constructor <;> assumption)
  | exact ⟨_, rfl, fun _ => rfl, fun h => absurd h (by decide)⟩
  | (have z := ‹dictTab.bits _ = 0›
     obtain ⟨n2, i1⟩ := last_tab S z (by assumption) (by assumption)
     have := succ_i ‹0 ≤ Int64.toInt _› (by omega)
     first
     | omega
     | (refine absurd ‹Int64.toInt _ < 2› ?_; go_norm; omega))
  | (have nz := ‹¬ dictTab.bits _ = 0›
     obtain ⟨_, _, h3, h4, h5, h6, h7, h8⟩ := known S nz (by assumption) (by assumption) (by assumption)
     rcases h3 with ⟨h3, h9⟩ | ⟨h3, h9⟩
     all_goals first
       | contradiction
       | ((repeat' apply And.intro) <;> first
         | with_reducible assumption
         | omega
         | assumption
         | exact before_next (by assumption) (by assumption) (by assumption) nz (by omega) (by rw [ite_eq_left (by omega), h9]; first | exact shl2 _ h7 h6 | exact shl4 _ h7 h6)
         | (have rh := ‹Int64.toInt _ < hashes _›
            obtain ⟨k, k1, k2⟩ := h8 _ _ (by assumption) (by assumption) rh; rw [h9] at k1 k2; simp only [Int.cast_ofNat_Int] at k1
            first
            | omega
            | exact put16 (by assumption) (by assumption) h9 h3 (by assumption) (by assumption) k1 (by omega) (by assumption) (by assumption) (by assumption) (by assumption) (by omega) (by assumption)
            | exact put32 (by assumption) (by assumption) h9 (by assumption) (by assumption) k1 (by omega) (by assumption) (by assumption) (by assumption) (by assumption) (by omega) (by assumption))))))
set_option maxHeartbeats 4000000 in
theorem dictClass.insertBytes.correct : dictClass.insertBytes.spec := by
  intro c tab buf lo hi
  vcgen [dictClass.insertBytes]
  all_goals tidy
  all_goals try first
    | go_nodeep assumption
    | exact rfl
    | exact ⟨rfl, written_refl⟩
    | go_nodeep omega
  case vc1 => intro h; subst h; obtain ⟨_, e, _⟩ := ‹sized none _›; cases e
  all_goals try tables
end minlz
