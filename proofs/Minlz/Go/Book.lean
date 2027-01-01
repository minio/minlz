import Minlz.Quiet
import minlz_gen
/-! # The phrase book of a dictionary

What Go reads of a dictionary is a directory that `Phrases` allows, or an error, and no entry is number 65535. -/
open Go2Lean Std.WP
namespace minlz
/-- A byte as an `int`. -/
theorem conv8 (x : UInt8) : (conv x : Int64).toInt = x.toNat := by
  have := x.toNat_lt
  simp [go_simp]
theorem newDictHasher.correct : newDictHasher.spec := by
  intro hash bits
  vcgen [newDictHasher]
  all_goals
    have p := ‹((_ ∧ _) ∧ _) ∧ _›
    have a : hash.toNat ≤ 8 := Int.ofNat_le.1 p.1.1.2
    have b : bits.toNat ≤ 17 := Int.ofNat_le.1 p.2
  · rw [conv8]; omega
  · rw [conv8]; show ((hash.toNat : Nat) : Int) < ((9 : Nat) : Int); omega
  · show ((((64 : UInt8) - bits).toNat : Nat) : Int) = 64 - ((bits.toNat : Nat) : Int)
    rw [UInt8.toNat_sub_of_le _ _ (by rw [UInt8.le_iff_toNat_le]; show bits.toNat ≤ 64; omega)]
    show ((64 - bits.toNat : Nat) : Int) = _
    omega
go_spec newDictHasher.correct

/-- A 64-bit hash has `64 - s` bits. -/
theorem shifted (x : UInt64) {s : UInt8} (h : 47 ≤ s.toNat) (h' : s.toNat ≤ 56) :
    0 ≤ (conv (x >>> UInt64.ofNat s.toNat) : Int64).toInt ∧ (conv (x >>> UInt64.ofNat s.toNat) : Int64).toInt < hashes s := by
  have v : (x >>> UInt64.ofNat s.toNat).toNat = x.toNat / 2 ^ s.toNat := by
    rw [UInt64.toNat_shiftRight, UInt64.toNat_ofNat_of_lt' (by simp [UInt64.size]; omega), Nat.mod_eq_of_lt (by omega), Nat.shiftRight_eq_div_pow]
  have k : x.toNat / 2 ^ s.toNat < 2 ^ (64 - s.toNat) := by
    rw [Nat.div_lt_iff_lt_mul (Nat.two_pow_pos _), ← Nat.pow_add, show 64 - s.toNat + s.toNat = 64 by omega]; exact x.toNat_lt
  have l : (2 : Nat) ^ (64 - s.toNat) ≤ 2 ^ 17 := Nat.pow_le_pow_right (by omega) (by omega)
  have g (y : UInt64) (hy : y.toNat < 2 ^ 62) : (conv y : Int64).toInt = y.toNat := by
    simp [go_simp]; exact Int.bmod_eq_of_le (by omega) (by omega)
  rw [g _ (by rw [v]; omega), v]
  refine ⟨by omega, ?_⟩
  show (_ : Int) < (2 : Int) ^ (64 - s.toNat)
  exact_mod_cast k

theorem dictHasher.hash.correct : dictHasher.hash.spec := by
  intro h u
  vcgen [dictHasher.hash]
  all_goals (
    have p := ‹_ ∧ _›
    have a : 47 ≤ h.shr.toNat := Int.ofNat_le.1 p.1
    have b : h.shr.toNat ≤ 56 := Int.ofNat_le.1 p.2
    have m : (h.shr &&& (63 : UInt8)).toNat = h.shr.toNat := by
      rw [UInt8.toNat_and, show (63 : UInt8).toNat = 2 ^ 6 - 1 from rfl, Nat.and_two_pow_sub_one_eq_mod]; omega
    rw [m, ite_eq_left (by omega)])
  · exact (shifted _ a b).1
  · exact (shifted _ a b).2
go_spec dictHasher.hash.correct

theorem slot_count {b : UInt8} (h : 8 ≤ b.toNat) (h' : b.toNat ≤ 17) :
    (if b.toNat < 64 then ((1 : Int64) <<< Int64.ofNat b.toNat) else 0).toInt = slots b ∧ 256 ≤ slots b := by
  have : ∀ k : Nat, k ≤ 17 → 8 ≤ k → ((1 : Int64) <<< Int64.ofNat k).toInt = (2 : Int) ^ k ∧ 256 ≤ (2 : Int) ^ k := by decide
  rw [ite_eq_left (by omega)]; exact this _ h' h
theorem hash_slots {s b : UInt8} (h : (s.toNat : Int) = 64 - b.toNat) (h' : b.toNat ≤ 17) : hashes s = slots b := by
  show (2 : Int) ^ (64 - s.toNat) = (2 : Int) ^ b.toNat
  rw [show 64 - s.toNat = b.toNat by omega]
theorem low24n (e : UInt32) : (e &&& (16777215 : UInt32)).toNat = e.toNat % 2 ^ 24 := by
  rw [UInt32.toNat_and, show (16777215 : UInt32).toNat = 2 ^ 24 - 1 from rfl, Nat.and_two_pow_sub_one_eq_mod]

/-- An entry is in the book, with 8 bytes to read. -/
theorem entry_ok {buf : Slice UInt8} {d : Slice UInt32} {i count : Int64}
    (en : ∀ e : Nat, e < 65536 → (d.data[e]!).toNat / 2 ^ 24 ≤ 64 ∧ (d.data[e]!).toNat % 2 ^ 24 + 64 ≤ buf.data.size)
    (h0 : 0 ≤ i.toInt) (h1 : i.toInt < count.toInt) (c1 : count.toInt ≤ 65535) :
    ((d.data[i.toInt.toNat]! &&& (16777215 : UInt32)).toNat : Int) + 8 ≤ (buf.data.size : Int) := by
  rw [low24n]; have := (en i.toInt.toNat (by omega)).2; omega
/-- Splits the hypotheses of a loop. -/
macro "split_loop" : tactic => `(tactic| (
  go_norm <;> (try simp only [Lean.Order.meet_apply, Lean.Order.CompleteLattice.ofProp_apply,
    Lean.Order.CompleteLattice.ofProp_prop_eq, Lean.Order.meet_prop_eq_and, Go2Lean.natCast_eq_cast] at *) <;> go_split_ands <;> (try subst_vars)))

set_option maxHeartbeats 4000000 in
theorem newPhraseSlots.correct : newPhraseSlots.spec := by
  intro buf dir count hash b
  vcgen [newPhraseSlots]
  all_goals (
    have pre := ‹(((phrases buf dir count ∧ _) ∧ _) ∧ _) ∧ _›
    have ph := pre.1.1.1.1
    have b8 : 8 ≤ b.toNat := Int.ofNat_le.1 pre.1.2
    have b17 : b.toNat ≤ 17 := Int.ofNat_le.1 pre.2
    have sc := slot_count b8 b17
    obtain ⟨d, hd, ds, d0, c0, c1, en⟩ := ph
    have ph := pre.1.1.1.1)
  all_goals first
    | (split_loop <;> first
        | go_nodeep assumption
        | (show _ ∧ _ ∧ _ ∧ _; go_nodeep decide)
        | (refine entry_ok en ?_ ?_ c1 <;> first | go_nodeep assumption | go_nodeep omega)
        | (have hs := hash_slots ‹_› b17; go_nodeep omega)
        | ((repeat' apply And.intro) <;> first
          | go_nodeep assumption
          | exact .inr trivial
          | go_nodeep omega
          | fail "fill"))
go_spec newPhraseSlots.correct

theorem listed_new (n : Int64) : listed (some (Slice.ofList (List.replicate 65536 0) : Slice UInt32)) 0 n := by
  have z : (Slice.ofList (List.replicate 65536 0) : Slice UInt32).data.size = 65536 := by
    show (List.replicate 65536 (0 : UInt32)).toArray.size = 65536
    rw [List.size_toArray, List.length_replicate]
  refine ⟨_, rfl, z, ?_, ?_⟩
  · intro e he; have : (0 : Int64).toInt = 0 := rfl; omega
  · intro e _ he
    rw [getElem!_pos _ _ (by omega)]
    show (List.replicate 65536 (0 : UInt32)).toArray[e]'(by rw [List.size_toArray, List.length_replicate]; omega) = 0
    rw [List.getElem_toArray, List.getElem_replicate]
theorem conv_int64_uint32 (x : Int64) : (conv x : UInt32).toNat = (x.toInt % 4294967296).toNat := by
  show (UInt32.ofInt x.toInt).toNat = _
  simp only [UInt32.ofInt, UInt32.toNat_ofNat']
  omega
theorem conv_uint8_uint32 (x : UInt8) : (conv x : UInt32).toNat = x.toNat := by
  have := x.toNat_lt
  show (UInt32.ofInt (x.toNat : Int)).toNat = _
  simp only [UInt32.ofInt, UInt32.toNat_ofNat']
  omega
/-- The loop adds an entry of at most 64 bytes. -/
theorem listed_set {v v' : Slice UInt32} {i i' off off' : Int64} {l : UInt8} (h : listed (some v) i off) (hi : 0 ≤ i.toInt)
    (hi' : i'.toInt = i.toInt + 1) (z : v'.data.size = v.data.size) (o : 0 ≤ off.toInt) (o' : off.toInt < 2 ^ 24) (hl : l.toNat ≤ 64)
    (e : off'.toInt = off.toInt + l.toNat)
    (s : ∀ k : Nat, v'.data[k]! = if k = i.toInt.toNat then (conv off : UInt32) ||| ((conv l : UInt32) <<< 24) else v.data[k]!) :
    listed (some v') i' off' := by
  obtain ⟨d, hd, ds, lo, hi2⟩ := h
  cases hd
  have c : (conv off : UInt32).toNat = off.toInt.toNat := by rw [conv_int64_uint32]; omega
  have c' : (conv l : UInt32).toNat = l.toNat := conv_uint8_uint32 l
  have sh : ((conv l : UInt32) <<< 24).toNat = 2 ^ 24 * l.toNat := by
    rw [UInt32.toNat_shiftLeft, c']; show (l.toNat <<< 24) % 2 ^ 32 = _; rw [Nat.shiftLeft_eq]; omega
  have w : ((conv off : UInt32) ||| ((conv l : UInt32) <<< 24)).toNat = off.toInt.toNat + 2 ^ 24 * l.toNat := by
    rw [UInt32.toNat_or, sh, c, Nat.or_comm, ← Nat.two_pow_add_eq_or_of_lt (by omega), Nat.add_comm]
  refine ⟨v', rfl, by omega, ?_, ?_⟩
  · intro k hk
    rw [s k]
    by_cases c : k = i.toInt.toNat
    · rw [ite_eq_left c, w]; omega
    · rw [ite_eq_right c]; have := lo k (by omega); omega
  · intro k hk hk'
    rw [s k, ite_eq_right (by omega)]; exact hi2 k (by omega) hk'
theorem succ_int {i : Int64} (h : 0 ≤ i.toInt) (h' : i.toInt < 65535) : (i + 1).toInt = i.toInt + 1 := by
  rw [Int64.toInt_add]; exact Int.bmod_eq_of_le (by show _ ≤ i.toInt + 1; omega) (by show i.toInt + 1 < _; omega)
theorem add_byte {i : Int64} {l : UInt8} (h : 0 ≤ i.toInt) (h' : i.toInt < 2 ^ 24) : (i + conv l).toInt = i.toInt + l.toNat := by
  have := l.toNat_lt
  rw [Int64.toInt_add, conv8]; exact Int.bmod_eq_of_le (by omega) (by omega)
/-- The loop stops before it sets entry `i`. -/
theorem listed_skip {dir : Option (Slice UInt32)} {i off : Int64} (h : listed dir i off) (h0 : 0 ≤ i.toInt) (h1 : i.toInt < 65535)
    (o : 0 ≤ off.toInt) : listed dir (i + 1) off := by
  obtain ⟨d, hd, ds, lo, hi⟩ := h
  have e := succ_int h0 h1
  refine ⟨d, hd, ds, fun k hk => ?_, fun k hk hk' => hi k (by omega) hk'⟩
  by_cases c : (k : Int) < i.toInt
  · exact lo k c
  · rw [hi k (by omega) (by omega)]; exact ⟨by simpa using o, by simp⟩
theorem listed_some {dir : Option (Slice UInt32)} {i off : Int64} (h : listed dir i off) : ¬ dir = none := by
  obtain ⟨d, hd, _⟩ := h; simp [hd]
theorem listed_size {v : Slice UInt32} {i off : Int64} (h : listed (some v) i off) : v.data.size = 65536 := by
  obtain ⟨d, hd, ds, _⟩ := h; cases hd; exact ds
theorem listed_book {b : Slice UInt8} {dir : Option (Slice UInt32)} {count off : Int64} (h : listed dir count off) (c0 : 0 ≤ count.toInt)
    (c1 : count.toInt ≤ 65535) (o : off.toInt + 64 = b.data.size) (o' : 0 ≤ off.toInt) : phrases b dir count := by
  obtain ⟨d, hd, ds, lo, hi⟩ := h
  refine ⟨d, hd, ds, hi 65535 (by omega) (by omega), c0, c1, fun e he => ?_⟩
  by_cases c : (e : Int) < count.toInt
  · have := lo e c; omega
  · rw [hi e (by omega) he]; simp; omega

/-- The book of a dictionary: the count is the `uint16` that starts it. -/
theorem listed_dict {b : Slice UInt8} {dir : Option (Slice UInt32)} {i off : Int64} {c : UInt16} (h : listed dir i off)
    (e : i.toInt = c.toNat) (o : off.toInt + 64 = b.data.size) (o' : 0 ≤ off.toInt) : phrases b dir (conv c) := by
  have k : (conv c : Int64).toInt = c.toNat := by have := c.toNat_lt; simp [go_simp]
  have l := c.toNat_lt
  obtain rfl : i = conv c := Int64.toInt_inj.1 (by rw [k, e])
  exact listed_book h (by omega) (by omega) o o'

set_option maxHeartbeats 4000000 in
theorem dictPhraseDir.correct : dictPhraseDir.spec := by
  intro b
  vcgen [dictPhraseDir]
  all_goals split_loop
  all_goals try simp only [forall_const, true_implies] at *
  all_goals go_split_ands
  all_goals first
        | go_nodeep assumption
        | go_nodeep omega
        | (apply listed_new; done)
        | exact listed_some ‹listed _ _ _›
        | (have := listed_size ‹listed _ _ _›; go_nodeep omega)
        | (rw [Int.bmod_eq_of_le (by go_nodeep omega) (by go_nodeep omega)]; go_nodeep omega)
        | (refine listed_skip ‹listed _ _ _› ?_ ?_ ?_ <;> go_nodeep omega)
        | (refine listed_set ‹listed _ _ _› ?_ (succ_int ?_ ?_) ‹_› ?_ ?_ ?_ (add_byte ?_ ?_) ‹_› <;> go_nodeep omega)
        | (refine listed_dict ‹listed _ _ _› ?_ ?_ ?_ <;> go_nodeep omega)
        | (simp_all; done)

end minlz
