import Minlz.Go.Simd.Moves
/-! # The parts of `ops` that count what the streams of a chunk have

Each uses the assembly functions that leave the counts with the chunk, or those that only return them. -/
open Go2Lean Std.WP
namespace minlz
variable {a d : simdChunk}
/-- Without entries, the counts for them are 0. -/
theorem ents_none {s : Slice UInt8} (m : «matches» s) : entCounts s 0 0 := by
  have h : ∀ k, k ∈ List.range (Int64.ofNat s.data.size).toInt.toNat → ¬ 136 ≤ (s.data[k]!).toNat := fun k hk => by
    rw [Int64.toInt_ofNat_of_lt s.size_lt, Int.toNat_natCast] at hk; exact Nat.not_le.2 (m k (List.mem_range.1 hk))
  refine ⟨?_, ?_⟩
  · simp only [entsIn]; rw [List.countP_eq_zero.2 fun k hk => by simpa using Nat.not_le.1 (h k hk)]; rfl
  · simp only [entBitsIn]; rw [List.map_congr_left (g := fun _ => 0) fun k hk => ite_eq_right (h k hk), List.map_const', List.sum_replicate_nat, Nat.mul_zero]; rfl
theorem matches.tokens {s : Slice UInt8} (m : «matches» s) : tokens s := fun k hk => by have := m k hk; omega
macro "counts_differ" h:ident : tactic => `(tactic| (rcases a with ⟨⟩; rcases d with ⟨⟩; simp only [simdChunk.mk.injEq] at $h:ident ⊢; simp_all))
/-- What the first of the functions leaves, if it accepts the tokens. -/
theorem ranTok.use (h : ranTok (some a) (some d)) : recounted (some a) (some d) ∧ (¬ (a.counted &&& 1).toInt = 0 → tallyTok (some a) ∧ tokens a.tok ∧ «matches» a.tok ∧ tokCounts a.tok a.cOut a.cLit a.cOff a.cEsc ∧ entCounts a.tok 0 0) := by
  obtain ⟨_, _, e1, e2, h, q⟩ := h; cases e1; cases e2
  refine ⟨⟨_, _, rfl, rfl, ?_⟩, fun c => ?_⟩
  · clear q; counts_differ h
  · rcases q with q | ⟨q, m, q1, q2, q3, q4⟩
    · rw [q] at c; exact absurd rfl c
    · exact ⟨⟨_, rfl, q, m, q1, q2, q3, q4⟩, m.tokens, m, ⟨q1, q2, q3, q4⟩, ents_none m⟩
theorem countP_range (p : Nat → Bool) (n : Nat) : (List.range n).countP p ≤ n := Nat.le_trans List.countP_le_length (Nat.le_of_eq List.length_range)
/-- What the second leaves, for the `n` lengths that the tokens ask for. -/
theorem ranLL.use {n : Int64} (h : ranLL (some a) (some d)) (t : tallyTok (some d) ∧ d.cLit.toInt = n.toInt) (z : (d.tok.data.size : Int) ≤ 65535) (z1 : n.toInt ≤ 131070) : recounted (some a) (some d) ∧
    (¬ (a.counted &&& 2).toInt = 0 → tallyLL (some a) ∧ lengths a.ll n ∧ a.cSumLL.toInt = sumIn a.ll n ∧ a.cLLEsc.toInt = longIn a.ll n) := by
  obtain ⟨_, _, e1, e2, h, q⟩ := h; cases e1; cases e2
  obtain ⟨⟨_, e, t⟩, t'⟩ := t; cases e
  refine ⟨⟨_, _, rfl, rfl, ?_⟩, fun c => ?_⟩
  · clear q t t'; counts_differ h
  · rcases q with q | ⟨q, -, l, q1, q2, q3⟩
    · rw [q] at c; exact absurd rfl c
    · obtain ⟨-, m, m1, m2, m3, m4⟩ := t
      have h1 : a.tok = d.tok := (congrArg simdChunk.tok h :)
      have h2 : a.cOut = d.cOut := (congrArg simdChunk.cOut h :)
      have h3 : a.cLit = d.cLit := (congrArg simdChunk.cLit h :)
      have h4 : a.cOff = d.cOff := (congrArg simdChunk.cOff h :)
      obtain rfl : d.cLit = n := Int64.toInt_inj.1 t'
      rw [h3] at l q1 q2
      have b1 : 0 ≤ longIn a.ll d.cLit ∧ longIn a.ll d.cLit ≤ d.cLit.toInt.toNat := ⟨Int.natCast_nonneg _, Int.ofNat_le.2 (countP_range _ _)⟩
      have b2 : 0 ≤ escsIn d.tok (Int64.ofNat d.tok.data.size) ∧ escsIn d.tok (Int64.ofNat d.tok.data.size) ≤ (Int64.ofNat d.tok.data.size).toInt.toNat := ⟨Int.natCast_nonneg _, Int.ofNat_le.2 (countP_range _ _)⟩
      rw [Int64.toInt_ofNat_of_lt d.tok.size_lt, Int.toNat_natCast] at b2
      refine ⟨⟨a, rfl, ?_⟩, l, q1, q2⟩
      rw [h1, h2, h3, h4]
      refine ⟨q, m, m1, m2, m3, l, ?_, q2, q1⟩
      rw [q3, Int64.toInt_add, bm (by omega) (by omega)]; omega
theorem ranOffc.use {n : Int64} (h : ranOffc (some a) (some d)) (t : tallyLL (some d) ∧ d.cOff.toInt = n.toInt) :
    (¬ (a.counted &&& 4).toInt = 0 → symbols a.offc n ∧ a.cBits.toInt = symBitsIn a.offc n) ∧ ∀ b : Int64, recounted (some { a with bits := b }) (some d) ∧ (¬ (a.counted &&& 4).toInt = 0 → tallyOff (some { a with bits := b })) := by
  obtain ⟨_, _, e1, e2, h, q⟩ := h; cases e1; cases e2
  obtain ⟨⟨_, e, t⟩, t'⟩ := t; cases e
  obtain rfl : d.cOff = n := Int64.toInt_inj.1 t'
  have h4 : a.cOff = d.cOff := (congrArg simdChunk.cOff h :)
  rw [h4] at q
  refine ⟨fun c => ?_, fun b => ⟨⟨_, _, rfl, rfl, ?_⟩, fun c => ?_⟩⟩
  · rcases q with q | ⟨q, -, l, q1⟩
    · rw [q] at c; exact absurd rfl c
    · exact ⟨l, q1⟩
  · clear q t t'; counts_differ h
  · rcases q with q | ⟨q, -, l, q1⟩
    · rw [q] at c; exact absurd rfl c
    · obtain ⟨-, m⟩ := t
      refine ⟨_, rfl, q, ?_⟩
      have h1 : a.tok = d.tok := (congrArg simdChunk.tok h :)
      have h2 : a.cOut = d.cOut := (congrArg simdChunk.cOut h :)
      have h3 : a.cLit = d.cLit := (congrArg simdChunk.cLit h :)
      have h5 : a.ll = d.ll := (congrArg simdChunk.ll h :)
      have h6 : a.cEsc = d.cEsc := (congrArg simdChunk.cEsc h :)
      have h7 : a.cLLEsc = d.cLLEsc := (congrArg simdChunk.cLLEsc h :)
      have h8 : a.cSumLL = d.cSumLL := (congrArg simdChunk.cSumLL h :)
      dsimp only
      rw [h1, h2, h3, h4, h5, h6, h7, h8]
      obtain ⟨m0, m1, m2, m3, m4, m5, m6, m7⟩ := m
      exact ⟨m0, m1, m2, m3, m4, m5, m6, m7, l, q1⟩
theorem ranEsc.use {n : Int64} (h : ranEsc (some a) (some d)) (t : tallyOff (some d) ∧ d.cEsc.toInt = n.toInt) (z : 0 ≤ n.toInt) (z1 : n.toInt ≤ d.esc.data.size) :
    recounted (some a) (some d) ∧ a.bits = d.bits ∧ a.cSumEsc.toInt = sumIn a.esc n ∧ tallied (some a) := by
  obtain ⟨_, _, e1, e2, h, q⟩ := h; cases e1; cases e2
  obtain ⟨⟨_, e, t⟩, t'⟩ := t; cases e
  obtain rfl : d.cEsc = n := Int64.toInt_inj.1 t'
  have h6 : a.cEsc = d.cEsc := (congrArg simdChunk.cEsc h :)
  have h9 : a.esc = d.esc := (congrArg simdChunk.esc h :)
  rw [h6, h9] at q
  obtain ⟨-, q⟩ := q t.1 z z1
  have h1 : a.tok = d.tok := (congrArg simdChunk.tok h :)
  have h2 : a.cOut = d.cOut := (congrArg simdChunk.cOut h :)
  have h3 : a.cLit = d.cLit := (congrArg simdChunk.cLit h :)
  have h4 : a.cOff = d.cOff := (congrArg simdChunk.cOff h :)
  have h5 : a.ll = d.ll := (congrArg simdChunk.ll h :)
  have h7 : a.cLLEsc = d.cLLEsc := (congrArg simdChunk.cLLEsc h :)
  have h8 : a.cSumLL = d.cSumLL := (congrArg simdChunk.cSumLL h :)
  have h10 : a.offc = d.offc := (congrArg simdChunk.offc h :)
  have h11 : a.cBits = d.cBits := (congrArg simdChunk.cBits h :)
  refine ⟨⟨_, _, rfl, rfl, ?_⟩, (congrArg simdChunk.bits h :), by rw [h9]; exact q, ⟨_, rfl, ?_⟩⟩
  · clear q t t'; counts_differ h
  · obtain ⟨-, m0, m1, m2, m3, m4, m5, m6, m7, m8, m9⟩ := t
    rw [h1, h2, h3, h4, h5, h6, h7, h8, h9, h10, h11]
    exact ⟨m0, m4, m8, m1, m2, m3, m5, m6, m7, q, m9⟩
set_option maxHeartbeats 4000000 in
theorem tokensCopy.correct : tokensCopy.spec := by
  intro c ent
  vcgen [tokensCopy]
  all_goals go_norm
  all_goals go_split_ands
  all_goals try with_reducible assumption
  all_goals (try (obtain _ | c := c; · exact absurd rfl (by assumption)))
  all_goals (try (rename ranTok _ _ => R; try (obtain ⟨_, _, rfl, _⟩ := R; exact Option.some_ne_none _)))
  all_goals (try (rename ranTok _ _ => R; obtain ⟨R1, R2⟩ := R.use; first | exact R1 | exact (R2 (by assumption)).1 | exact (R2 (by assumption)).2.1 | exact (R2 (by assumption)).2.2.1 | exact (R2 (by assumption)).2.2.2.1 | exact (R2 (by assumption)).2.2.2.2))
  all_goals (try (repeat (rename same _ _ => K; replace K : _ = _ := K; first | subst K | clear K)))
  all_goals try exact ⟨_, _, rfl, rfl, rfl⟩
  all_goals (try (rename _ = true → «matches» _ ∧ _ => R; obtain ⟨R1, R2⟩ := R (by assumption); first | exact R1.tokens | exact R1 | exact R2 | exact ents_none R1))
  all_goals (try simp_all; done)
go_spec tokensCopy.correct
theorem size_eq {s : Slice UInt8} {n : Int64} (z : (s.data.size : Int) = n.toInt - 0) : n = Int64.ofNat s.data.size := Int64.toInt_inj.1 (by rw [Int64.toInt_ofNat_of_lt s.size_lt]; omega)
/-- What a count of the first `n` values of a stream says of the stream. -/
theorem llCounts.use {s l : Slice UInt8} {n sum esc : Int64} {ok : Bool} (h : llCounts s sum esc ok) (z : (s.data.size : Int) = n.toInt - 0) (e : ∀ k : Nat, k < s.data.size → s.data[k]! = l.data[Int.toNat 0 + k]!) :
    sum.toInt = sumIn l n ∧ (ok = true → lengths l n ∧ esc.toInt = longIn l n) := by
  obtain rfl := size_eq z
  have e : ∀ k, k < s.data.size → s.data[k]! = l.data[k]! := fun k hk => (e k hk).trans (congrArg (l.data[·]!) (Nat.zero_add k))
  have r : ∀ k, k ∈ List.range (Int64.ofNat s.data.size).toInt.toNat → k < s.data.size := fun k hk => by rw [Int64.toInt_ofNat_of_lt s.size_lt, Int.toNat_natCast] at hk; exact List.mem_range.1 hk
  obtain ⟨h1, h2, -⟩ := h
  refine ⟨?_, fun q => ⟨fun k hk => ?_, ?_⟩⟩
  · rw [h1]; simp only [sumIn]; rw [List.map_congr_left fun k hk => congrArg UInt8.toNat (e k (r k hk))]
  · have := (h2 q).1 k hk; rwa [e k (by rw [Int64.toInt_ofNat_of_lt s.size_lt] at hk; omega)] at this
  · rw [(h2 q).2]; simp only [longIn]; rw [List.countP_congr fun k hk => by rw [e k (r k hk)]]
theorem offCounts.use {s l : Slice UInt8} {n b : Int64} {ok : Bool} (h : offCounts s b ok) (z : (s.data.size : Int) = n.toInt - 0) (e : ∀ k : Nat, k < s.data.size → s.data[k]! = l.data[Int.toNat 0 + k]!) :
    ok = true → symbols l n ∧ b.toInt = symBitsIn l n := by
  obtain rfl := size_eq z
  have e : ∀ k, k < s.data.size → s.data[k]! = l.data[k]! := fun k hk => (e k hk).trans (congrArg (l.data[·]!) (Nat.zero_add k))
  have r : ∀ k, k ∈ List.range (Int64.ofNat s.data.size).toInt.toNat → k < s.data.size := fun k hk => by rw [Int64.toInt_ofNat_of_lt s.size_lt, Int.toNat_natCast] at hk; exact List.mem_range.1 hk
  refine fun q => ⟨fun k hk => ?_, ?_⟩
  · have := (h.1 q).1 k hk; rwa [e k (by rw [Int64.toInt_ofNat_of_lt s.size_lt] at hk; omega)] at this
  · rw [(h.1 q).2]; simp only [symBitsIn]; rw [List.map_congr_left fun k hk => congrArg offBits (e k (r k hk))]
/-- What the three proofs below share: the case in which the chunk doesn't keep the counts, whose function gets a part of the stream and leaves it as it was. -/
macro "streams" : tactic => `(tactic| (
  go_norm
  all_goals go_split_ands
  all_goals try with_reducible assumption
  all_goals try omega
  all_goals (try (rename (_ : Bool) = true => p; rename (_ : Bool) = false => q; rw [p] at q; cases q))
  all_goals (try (repeat (rename same _ _ => K; replace K : _ = _ := K; first | subst K | clear K)))
  all_goals try omega
  all_goals (try (
    rename ∀ k : Nat, _ = @ite UInt8 (_ ∧ _) _ _ _ => h
    rename Array.size _ = Array.size _ => z
    have e := splice_same z h (by assumption) (by omega) (by omega) (by omega)
    clear h z; subst e))
  all_goals (try (rename _ = false → _ => T; exact T (by assumption)))
  all_goals try exact ⟨_, _, rfl, rfl, rfl⟩
  all_goals (try (rename llCounts _ _ _ _ => L; have L := L.use (by assumption) (by assumption); first | exact L.1 | exact (L.2 (by assumption)).1 | exact (L.2 (by assumption)).2))
  all_goals (try (rename offCounts _ _ _ => L; have L := L.use (by assumption) (by assumption) (by assumption); first | exact L.1 | exact L.2))))
set_option maxHeartbeats 4000000 in
theorem lengthsCopy.correct : lengthsCopy.spec := by
  intro c counts n
  vcgen [lengthsCopy]
  all_goals streams
  all_goals (try (rename ranLL _ _ => R; obtain ⟨_, _, rfl, _⟩ := R; exact Option.some_ne_none _))
  all_goals (obtain _ | c := c; · exact absurd rfl (by assumption))
  all_goals simp only [Option.getD_some] at *
  all_goals (rename _ = true → _ ∧ _ => T; rename ranLL _ _ => R; obtain ⟨R1, R2⟩ := R.use (T (by assumption)) (by omega) (by omega))
  all_goals first | exact R1 | exact (R2 (by assumption)).1 | exact (R2 (by assumption)).2.1 | exact (R2 (by assumption)).2.2.1 | exact (R2 (by assumption)).2.2.2
go_spec lengthsCopy.correct
set_option maxHeartbeats 4000000 in
theorem symbolsCopy.correct : symbolsCopy.spec := by
  intro c counts n
  vcgen [symbolsCopy]
  all_goals streams
  all_goals (try (rename ranOffc _ _ => R; obtain ⟨_, _, rfl, _⟩ := R; exact Option.some_ne_none _))
  all_goals (obtain _ | c := c; · exact absurd rfl (by assumption))
  all_goals simp only [Option.getD_some] at *
  all_goals (rename _ = true → _ ∧ _ => T; rename ranOffc _ _ => R; obtain ⟨R1, R2⟩ := R.use (T (by assumption)))
  all_goals first | exact (R2 _).1 | exact (R2 _).2 (by assumption) | exact (R1 (by assumption)).1 | exact (R1 (by assumption)).2
go_spec symbolsCopy.correct
set_option maxHeartbeats 4000000 in
theorem escapesCopy.correct : escapesCopy.spec := by
  intro c counts n
  vcgen [escapesCopy]
  all_goals streams
  all_goals (try (rename ranEsc _ _ => R; obtain ⟨_, _, rfl, _⟩ := R; exact Option.some_ne_none _))
  all_goals (obtain _ | c := c; · exact absurd rfl (by assumption))
  all_goals simp only [Option.getD_some] at *
  all_goals (rename _ = true → _ ∧ _ => T; rename ranEsc _ _ => R; obtain ⟨R1, R2, R3, R4⟩ := R.use (T (by assumption)) (by omega) (by omega))
  all_goals first | exact R1 | exact R4 | exact R3 | exact congrArg Int64.toInt R2
go_spec escapesCopy.correct
end minlz
