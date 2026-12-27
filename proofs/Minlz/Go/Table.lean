import Minlz.Go.Simd.Ints
/-! # The table of a search, with a byte for each entry

Each entry that Go sets is in the table, and each entry is 0 or 255, which `packBits` needs. All reads and writes that Go does not check are inside their slices. -/
open Go2Lean Std.WP
namespace minlz
theorem hashValue1.correct : hashValue1.spec := by
  intro v
  go_verify [hashValue1]
go_spec hashValue1.correct
theorem hashValue2Full.correct : hashValue2Full.spec := by
  intro v
  go_verify [hashValue2Full]
go_spec hashValue2Full.correct
theorem readLE64Pad.correct : readLE64Pad.spec := by
  intro b
  go_verify [readLE64Pad]
go_spec readLE64Pad.correct

theorem conv_uint8_uint64 (x : UInt8) : (conv x : UInt64).toNat = x.toNat := by
  have := x.toNat_lt
  show (UInt64.ofInt (x.toNat : Int)).toNat = _
  simp only [UInt64.ofInt, UInt64.toNat_ofNat']
  omega
/-- A 32-bit hash has `ts` bits. -/
theorem hash32 (x : UInt32) {ts : UInt8} (h : 8 ≤ ts.toNat) (h' : ts.toNat ≤ 23) :
    ((if ((32 : UInt8) - ts).toNat < 32 then x >>> UInt32.ofNat ((32 : UInt8) - ts).toNat else 0).toNat : Int) < entries ts := by
  have e : ((32 : UInt8) - ts).toNat = 32 - ts.toNat := by rw [UInt8.toNat_sub_of_le _ _ (by simp [UInt8.le_iff_toNat_le]; omega)]; rfl
  rw [e, ite_eq_left (by omega), UInt32.toNat_shiftRight, UInt32.toNat_ofNat_of_lt' (by simp [UInt32.size]; omega), Nat.mod_eq_of_lt (by omega), Nat.shiftRight_eq_div_pow]
  have b := x.toNat_lt
  have : x.toNat / 2 ^ (32 - ts.toNat) < 2 ^ ts.toNat := by
    rw [Nat.div_lt_iff_lt_mul (Nat.two_pow_pos _), ← Nat.pow_add, show ts.toNat + (32 - ts.toNat) = 32 by omega]; exact b
  show (_ : Int) < (2 : Int) ^ ts.toNat
  exact_mod_cast this
/-- A 64-bit one too. -/
theorem hash64 (x : UInt64) {ts : UInt8} (h : 8 ≤ ts.toNat) (h' : ts.toNat ≤ 23) :
    ((conv (if ((64 : UInt64) - (conv ts : UInt64)).toNat < 64 then x >>> UInt64.ofNat ((64 : UInt64) - (conv ts : UInt64)).toNat else 0) : UInt32).toNat : Int) < entries ts := by
  have c : (conv ts : UInt64).toNat = ts.toNat := conv_uint8_uint64 ts
  have e : ((64 : UInt64) - (conv ts : UInt64)).toNat = 64 - ts.toNat := by
    rw [UInt64.toNat_sub_of_le _ _ (by rw [UInt64.le_iff_toNat_le, c]; show ts.toNat ≤ 64; omega), c]; rfl
  have b := x.toNat_lt
  have k : x.toNat / 2 ^ (64 - ts.toNat) < 2 ^ ts.toNat := by
    rw [Nat.div_lt_iff_lt_mul (Nat.two_pow_pos _), ← Nat.pow_add, show ts.toNat + (64 - ts.toNat) = 64 by omega]; exact b
  have l : (2 : Nat) ^ ts.toNat ≤ 2 ^ 23 := Nat.pow_le_pow_right (by omega) h'
  have g (y : UInt64) (hy : y.toNat < 2 ^ 32) : (conv y : UInt32).toNat = y.toNat := by simp [go_simp]; omega
  have v : (x >>> UInt64.ofNat (64 - ts.toNat)).toNat = x.toNat / 2 ^ (64 - ts.toNat) := by
    rw [UInt64.toNat_shiftRight, UInt64.toNat_ofNat_of_lt' (by simp [UInt64.size]; omega), Nat.mod_eq_of_lt (by omega), Nat.shiftRight_eq_div_pow]
  rw [e, ite_eq_left (by omega), g _ (by rw [v]; omega), v]
  show (_ : Int) < (2 : Int) ^ ts.toNat
  exact_mod_cast k
theorem hashValue2.correct : hashValue2.spec := by
  intro v ts
  vcgen [hashValue2]
  next h => exact hash32 _ h.1 h.2.1
go_spec hashValue2.correct
theorem hashValue3.correct : hashValue3.spec := by
  intro v ts
  vcgen [hashValue3]
  next h => exact hash32 _ h.1 h.2.1
go_spec hashValue3.correct
theorem hashValue4.correct : hashValue4.spec := by
  intro v ts
  vcgen [hashValue4]
  next h => exact hash32 _ h.1 h.2.1
go_spec hashValue4.correct
theorem hashValue5.correct : hashValue5.spec := by
  intro v ts
  vcgen [hashValue5]
  next h => exact hash64 _ h.1 h.2.1
go_spec hashValue5.correct
theorem hashValue6.correct : hashValue6.spec := by
  intro v ts
  vcgen [hashValue6]
  next h => exact hash64 _ h.1 h.2.1
go_spec hashValue6.correct
theorem hashValue7.correct : hashValue7.spec := by
  intro v ts
  vcgen [hashValue7]
  next h => exact hash64 _ h.1 h.2.1
go_spec hashValue7.correct
theorem hashValue8.correct : hashValue8.spec := by
  intro v ts
  vcgen [hashValue8]
  next h => exact hash64 _ h.1 h.2.1
go_spec hashValue8.correct
/-- Storing 255 keeps every entry 0 or 255. -/
theorem marks_set {t t' : Slice UInt8} {i : Int} (m : marks t) (z : (t'.size : Int) = t.size) (h : ((t'.at! i.toNat).toNat : Int) = (255 : UInt8).toNat)
    (k : ∀ k : Int, ((0 ≤ k ∧ k < t'.size) ∧ k ≠ i) → ((t'.at! k.toNat).toNat : Int) = (t.at! k.toNat).toNat) : marks t' := by
  intro j hj
  by_cases c : (j : Int) = i
  · subst c; exact .inr (UInt8.toNat_inj.1 (Int.ofNat_inj.1 h))
  · have e := k j ⟨⟨by omega, Int.ofNat_lt.2 hj⟩, c⟩
    have e : t'.data[j]! = t.data[j]! := UInt8.toNat_inj.1 (Int.ofNat_inj.1 e)
    rw [e]; exact m j (by have : (t'.data.size : Int) = t.data.size := z; omega)
theorem entries_lt {ts m : UInt8} (b : buildable ts m) : entries ts ≤ 8388608 := by
  have : (2 : Nat) ^ ts.toNat ≤ 2 ^ 23 := Nat.pow_le_pow_right (by omega) b.2.1
  show (2 : Int) ^ ts.toNat ≤ _
  have e : ((2 ^ ts.toNat : Nat) : Int) = (2 : Int) ^ ts.toNat := by simp
  omega
theorem same_rfl {b : Slice UInt8} : same b b := rfl
/-- What is left of a loop that stores 255 at hashes. -/
macro "fill" : tactic => `(tactic| (
  (try subst_vars) <;> go_norm <;> (try simp only [Lean.Order.meet_apply, Lean.Order.CompleteLattice.ofProp_apply,
    Lean.Order.CompleteLattice.ofProp_prop_eq, Lean.Order.meet_prop_eq_and] at *) <;> go_split_ands <;> (try subst_vars) <;> first
    | go_nodeep assumption
    | (show _ ∧ _ ∧ _ ∧ _; go_nodeep decide)
    | ((repeat' apply And.intro) <;> first
      | go_nodeep assumption
      | exact .inr trivial
      | exact same_rfl
      | (go_nodeep (refine marks_set ‹marks _› ‹_› ‹_› ‹_›); done)
      | go_nodeep omega
      | (have := entries_lt ‹buildable _ _›; go_nodeep omega)
      | fail "fill")))
theorem buildML2Byte.correct : buildML2Byte.spec := by
  intro table data n ts
  vcgen [buildML2Byte]
  all_goals fill
go_spec buildML2Byte.correct
theorem buildML3Byte.correct : buildML3Byte.spec := by
  intro table data n ts
  vcgen [buildML3Byte]
  all_goals fill
go_spec buildML3Byte.correct
theorem buildML4Byte.correct : buildML4Byte.spec := by
  intro table data n ts
  vcgen [buildML4Byte]
  all_goals fill
go_spec buildML4Byte.correct
theorem buildML5Byte.correct : buildML5Byte.spec := by
  intro table data n ts
  vcgen [buildML5Byte]
  all_goals fill
go_spec buildML5Byte.correct
theorem buildML6Byte.correct : buildML6Byte.spec := by
  intro table data n ts
  vcgen [buildML6Byte]
  all_goals fill
go_spec buildML6Byte.correct
theorem buildML7Byte.correct : buildML7Byte.spec := by
  intro table data n ts
  vcgen [buildML7Byte]
  all_goals fill
go_spec buildML7Byte.correct
theorem buildML8Byte.correct : buildML8Byte.spec := by
  intro table data n ts
  vcgen [buildML8Byte]
  all_goals fill
go_spec buildML8Byte.correct

theorem small_entries {ts m : UInt8} (b : buildable ts m) : 256 ≤ entries ts := by
  have : (2 : Nat) ^ 8 ≤ 2 ^ ts.toNat := Nat.pow_le_pow_right (by omega) b.1
  show _ ≤ (2 : Int) ^ ts.toNat
  have e : ((2 ^ ts.toNat : Nat) : Int) = (2 : Int) ^ ts.toNat := by simp
  omega
theorem mid_entries {ts : UInt8} (h : 16 ≤ ts.toNat) : 65536 ≤ entries ts := by
  have : (2 : Nat) ^ 16 ≤ 2 ^ ts.toNat := Nat.pow_le_pow_right (by omega) h
  show _ ≤ (2 : Int) ^ ts.toNat
  have e : ((2 ^ ts.toNat : Nat) : Int) = (2 : Int) ^ ts.toNat := by simp
  omega
theorem mask8 (v : UInt64) : (conv (v &&& 0xff) : UInt32).toNat < 256 := by
  have h : (v &&& 0xff).toNat ≤ 255 := by rw [UInt64.toNat_and]; exact Nat.and_le_right
  rw [conv_uint64_uint32]; omega
theorem mask16 (v : UInt64) : (conv (v &&& 0xffff) : UInt32).toNat < 65536 := by
  have h : (v &&& 0xffff).toNat ≤ 65535 := by rw [UInt64.toNat_and]; exact Nat.and_le_right
  rw [conv_uint64_uint32]; omega
theorem hashValue.correct : hashValue.spec := by
  intro v ts ml
  vcgen [hashValue]
  all_goals have b := ‹buildable ts ml›
  all_goals have e := small_entries b
  case vc1 => exact Int.lt_of_lt_of_le (Int.ofNat_lt.2 (mask8 v)) (small_entries ‹buildable ts ml›)
  case vc2 h _ => exact Int.lt_of_lt_of_le (Int.ofNat_lt.2 (mask16 v)) (mid_entries (by simpa using UInt8.le_iff_toNat_le.1 ‹16 ≤ ts›))
  case vc3 => exact hash32 _ b.1 b.2.1
  case vc4 => exact hash32 _ b.1 b.2.1
  case vc5 => exact hash32 _ b.1 b.2.1
  case vc6 => exact hash64 _ b.1 b.2.1
  case vc7 => exact hash64 _ b.1 b.2.1
  case vc8 => exact hash64 _ b.1 b.2.1
  case vc9 => exact hash64 _ b.1 b.2.1
  case vc10 => simp; omega
go_spec hashValue.correct
/-- What `buildTableNoPrefixByte` knows of `mainEnd`: 8 bytes can be read before it. -/
theorem main_end (data : Slice UInt8) (n : Int64) (h : (data.data.size : Int) < 281474976710656) :
    ((min n (max 0 (data.len - 7))).toInt ≤ 0 ∨ (min n (max 0 (data.len - 7))).toInt + 7 ≤ data.data.size) ∧
      (min n (max 0 (data.len - 7))).toInt ≤ n.toInt ∧ (0 ≤ n.toInt → 0 ≤ (min n (max 0 (data.len - 7))).toInt) := by
  have e : (data.len - 7).toInt = data.data.size - 7 := by go_norm
  have z : (0 : Int64).toInt = 0 := rfl
  rw [min_toInt, max_toInt, e, z]
  omega

/-- How many positions a table is made of. -/
theorem count_le (np : Int64) (ml : UInt8) {l : Nat} (h0 : 0 ≤ np.toInt) (h : np.toInt ≤ l) (l0 : (l : Int) < 281474976710656) (m : 1 ≤ ml.toNat) :
    (np - conv ml + 1).toInt ≤ l := by
  have hm := ml.toNat_lt
  have c : (conv ml : Int64).toInt = ml.toNat := by simp [go_simp]
  have a : (np - conv ml).toInt = np.toInt - ml.toNat := by
    rw [Int64.toInt_sub, c]; exact Int.bmod_eq_of_le (by omega) (by omega)
  rw [Int64.toInt_add, a, show (1 : Int64).toInt = 1 from rfl, Int.bmod_eq_of_le (by omega) (by omega)]; omega

set_option maxHeartbeats 0 in
theorem buildTableNoPrefixByte.correct : buildTableNoPrefixByte.spec := by
  intro table data np ts ml
  vcgen [buildTableNoPrefixByte]
  all_goals
    have pre := ‹((buildable ts ml ∧ _) ∧ _) ∧ _›
    have b := pre.1.1.1
    have eb := small_entries b
    try have em := mid_entries (ts := ts) (by simpa using UInt8.le_iff_toNat_le.1 ‹16 ≤ ts›)
    try have hn : n.toInt ≤ data.data.size := count_le np ml pre.2.1.1 pre.2.1.2 pre.2.2 b.2.2.1
    try have me : (mainEnd.toInt ≤ 0 ∨ mainEnd.toInt + 7 ≤ data.data.size) ∧ mainEnd.toInt ≤ n.toInt ∧ (0 ≤ n.toInt → 0 ≤ mainEnd.toInt) := main_end data n pre.2.2
    clear pre
    try clear_value mainEnd
    try clear_value safeEnd
    try clear_value n
  all_goals first
    | (fill; done)
go_spec buildTableNoPrefixByte.correct

theorem toNat_min (a b : UInt8) : (min a b).toNat = min a.toNat b.toNat := by
  show (if a ≤ b then a else b).toNat = _
  split <;> rename_i h <;> rw [UInt8.le_iff_toNat_le] at h <;> omega
theorem toNat_max (a b : UInt8) : (max a b).toNat = max a.toNat b.toNat := by
  show (if a ≤ b then b else a).toNat = _
  split <;> rename_i h <;> rw [UInt8.le_iff_toNat_le] at h <;> omega
theorem log2_range (x : UInt8) : 8 ≤ (min (23 : UInt8) (max 8 x)).toNat ∧ (min (23 : UInt8) (max 8 x)).toNat ≤ 23 := by
  rw [toNat_min, toNat_max, show (23 : UInt8).toNat = 23 from rfl, show (8 : UInt8).toNat = 8 from rfl]; omega
theorem autoTableSize.correct : autoTableSize.spec := by
  intro n
  vcgen [autoTableSize]
  · exact Int.ofNat_le.2 (log2_range _).1
  · exact Int.ofNat_le.2 (log2_range _).2

/-- `packBits` takes 256 entries at a time. -/
theorem entries_mod {ts m : UInt8} (b : buildable ts m) : (entries ts).tmod 256 = 0 := by
  show ((2 : Int) ^ ts.toNat).tmod 256 = 0
  obtain ⟨k, hk⟩ : ∃ k, ts.toNat = k + 8 := ⟨ts.toNat - 8, by have := b.1; omega⟩
  rw [hk, Int.pow_add]; exact Int.mul_tmod_left _ _
theorem table_mod {ts m : UInt8} (b : buildable ts m) {x : Int} (h : x = entries ts) : x.tmod 256 = 0 := h ▸ entries_mod b
theorem marks_zero {b b' : Slice UInt8} (h : b'.data.size = b.data.size ∧ ∀ k : Nat, k < b.data.size → b'.data[k]! = 0) : marks b' :=
  fun k hk => .inl (h.2 k (by omega))
macro "splits" : tactic => `(tactic| (
  (try subst_vars) <;> go_norm <;> (try simp only [Lean.Order.meet_apply, Lean.Order.CompleteLattice.ofProp_apply,
    Lean.Order.CompleteLattice.ofProp_prop_eq, Lean.Order.meet_prop_eq_and, Go2Lean.natCast_eq_cast] at *) <;> go_split_ands <;> (try subst_vars)))
set_option maxHeartbeats 4000000 in
theorem SearchTableConfig.buildThroughBytes.correct : SearchTableConfig.buildThroughBytes.spec := by
  intro c table bt block overlap
  vcgen [SearchTableConfig.buildThroughBytes]
  all_goals first
    | exact marks_zero ‹_›
    | (fill; done)
    | (splits <;> first
        | go_nodeep assumption
        | (have b := (‹buildable _ _› : _ ∧ _ ∧ _ ∧ _).2.2.2; go_nodeep omega)
        | fail "splits")
    | (refine table_mod (‹((_ ∧ buildable _ _) ∧ _) ∧ _›).1.1.2 ?_
       splits <;> go_nodeep omega)

end minlz
