import Minlz.Encode.MidBook.Inv
/-! The middle level with a phrase book: what is written for an entry. From here on the block needs the phrase book. -/
namespace Minlz.Encode
open Minlz.Asm
/-! The operation for an entry, in the numbers that an encoder stores. -/
theorem enB_1 {q : Nat} (h : q < 256) : enB 0 q = bytesOf 1 212 ++ bytesOf 1 q := by unfold enB; rw [ite_eq_left rfl, ite_eq_left h]; rfl
theorem enB_2 {q : Nat} (h : 256 ≤ q) : enB 0 q = bytesOf 1 228 ++ bytesOf 2 q := by unfold enB; rw [ite_eq_left rfl, ite_eq_right (by omega)]; rfl
theorem enB_3 {k q : Nat} (k1 : 1 ≤ k) (h : q < 64) : enB k q = bytesOf 1 204 ++ bytesOf 1 (q + 64 * (k - 1)) := by
  unfold enB; rw [ite_eq_right (by omega), ite_eq_left h]; rfl
theorem enB_4 {k q : Nat} (k1 : 1 ≤ k) (h : 64 ≤ q) : enB k q = bytesOf 1 220 ++ bytesOf 2 (q + 16384 * (k - 1)) := by
  unfold enB; rw [ite_eq_right (by omega), ite_eq_right (by omega)]; rfl
/-- The number of the entry goes below that of the literals. -/
theorem or_num {x q c : Nat} (i : Nat) (h : x = 2 ^ i * c) (hq : q < 2 ^ i) : x ||| q = q + 2 ^ i * c := by
  subst h; rw [← Nat.two_pow_add_eq_or_of_lt hq]; omega
end Minlz.Encode
namespace Minlz.Encode.MidBook
open Minlz.Asm
open Mid (Fits cap cap_add)
set_option maxHeartbeats 4000000
variable {p : Par} {v : V} {a : Arch} {W : World} {src : Bytes} {N B d e last : Nat} {K : Nat → List Byte} {f : Bool}

theorem has_book (hf : W.bks = books K f) : some K ∈ W.bks := by rw [hf]; cases f <;> simp [books]
/-- The operation is written: the main loop goes on behind the entry. -/
theorem entry_done (E : Env W src v.w N) (k : ∀ f, Next p v a W src K N d f) (s : St) (R : Reg v f W src s last)
    (H : Blk (W.booked K true) src v.w N s.m B s.cx (s.dx + s.g 3) last) (hB : B ≤ s.dx + s.g 3) (hd : d < s.dx + s.g 3) (hl : last ≤ s.dx) (n4 : 4 ≤ s.g 3)
    (cx : s.cx ≤ s.f0 + 9) : Runs p v a W src K .dictb5_entry_done_41 s := by
  obtain ⟨ax, bx, f0, f1, f3, look, g1⟩ := R
  have := E.small; have := H.le
  cases v <;> cases a <;>
  each_goal
    uc; xs
    refine .jmp (Run.ghost (x := books K true) ((k true).behind _ last ⟨⟨ax, bx, f0, f1, f3, look, rfl⟩, rfl, ?_, ⟨by om, by om⟩, by om⟩ (by om)))
    exact H.up hB

/-- An entry with nothing before it. -/
theorem entry_op (E : Env W src v.w N) (h64 : Fits v W src) (hf : W.bks = books K f) (k : ∀ f, Next p v a W src K N d f) (s : St) (R : Reg v f W src s last)
    (H : Blk W src v.w N s.m B s.cx s.dx last) (h : Ent src K s.dx (s.g 2) (s.g 3)) (hB : B ≤ s.dx + s.g 3) (hd : d < s.dx + s.g 3) (hl : last ≤ s.dx)
    (cx : s.cx ≤ s.f0 + 6) : Runs p v a W src K .dictb5_entry_op_40 s := by
  obtain ⟨ax, bx, f0, f1, f3, look, g1⟩ := R
  have hc := cap_add E.big
  have := E.big; have := h.num; have := h.six; have := h.fit
  facts E, H
  have hb := has_book hf
  have h64' := h64
  cases v <;> cases a <;> (try dsimp only [Mid.V.w, Mid.V.top, Fits] at *) <;>
  each_goal
    uc; xs; xj c
    · uc; xs
      refine .jmp (entry_done (f := f) E k _ ⟨ax, bx, f0, f1, f3, look, g1⟩ ?_ hB hd hl (by om) (by om))
      refine H.en E (by decide) hb (k := 0) (.inl rfl) h ⟨?_, by same_mem⟩ ?_
      · rw [enB_2 (by omega), List.take_zero, List.append_nil]; dsimp only; refine Has.app ?_ ?_ <;> has
      · rw [enB_2 (by omega)]; simp only [List.length_append, bytesOf_length]
    · xs
      refine .jmp (entry_done (f := f) E k _ ⟨ax, bx, f0, f1, f3, look, g1⟩ ?_ hB hd hl (by om) (by om))
      refine H.en E (by decide) hb (k := 0) (.inl rfl) h ⟨?_, by same_mem⟩ ?_
      · rw [enB_1 (by omega), List.take_zero, List.append_nil]; dsimp only; refine Has.app ?_ ?_ <;> has
      · rw [enB_1 (by omega)]; simp only [List.length_append, bytesOf_length]

/-- An entry behind `si` literals that are written on their own. -/
theorem entry_lits (E : Env W src v.w N) (h64 : Fits v W src) (hf : W.bks = books K f) (k : ∀ f, Next p v a W src K N d f) (s : St) (R : Reg v f W src s last) (f2 : s.f2 = e)
    (si : e + s.si = s.dx) (H : Blk W src v.w N s.m B s.cx e last) (h : Ent src K s.dx (s.g 2) (s.g 3)) (hB : B ≤ s.dx + s.g 3) (hd : d < s.dx + s.g 3) (hl : last ≤ s.dx)
    (h16 : s.dx + 16 ≤ src.length) (cx : s.cx + s.si + v.head < s.f0) : Runs p v a W src K .dictb5_entry_unfused_39 s := by
  obtain ⟨ax, bx, f0, f1, f3, look⟩ := R
  have hc := cap_add E.big
  have := E.big
  facts E, H
  have h64' := h64
  cases v <;> cases a <;> (try dsimp only [Mid.V.w, Mid.V.top, Mid.V.head, Fits] at *) <;>
  each_goal
    uc; xs; xj c
    · obtain rfl : e = s.dx := by omega
      exact entry_op E h64' hf k _ ⟨ax, bx, f0, f1, f3, look⟩ H h hB hd hl (by om)
    · xs
      refine .jmp (Lit.at e16 rfl E (by decide) s.si _ 16 (by decide) _ (by exact H) (by rn) rfl (by omega) (by head_fits) (by om) (by omega) (by omega) fun u hu H' cx' sl => ?_)
      renamed at hu
      dsimp only at H' cx'
      have g0 : u.g 0 = s.g 0 := sl 0
      have g1 : u.g 1 = s.g 1 := sl 1
      have g2 : u.g 2 = s.g 2 := sl 2
      have g3 : u.g 3 = s.g 3 := sl 3
      have dx : u.dx = s.dx := by omega
      exact entry_op E h64' hf k u (last := last) (B := B) ⟨by omega, by omega, by omega, by omega, by omega, look.of ⟨g0, g1⟩⟩ (by rw [dx, ← si]; exact H') (by rw [dx, g2, g3]; exact h) (by omega) (by omega) (by omega) (by omega)

/-- **An entry of the phrase book is taken for the source at `dx`,** with all from `e` on before it as literals. -/
theorem take_ok (E : Env W src v.w N) (h64 : Fits v W src) (hf : W.bks = books K f) (k : ∀ f, Next p v a W src K N d f) (s : St) (R : Reg v f W src s last) (f2 : s.f2 = e)
    (H : Blk W src v.w N s.m B s.cx e last) (h : Ent src K s.dx (s.g 2) (s.g 3)) (hB : B ≤ s.dx + s.g 3) (hd : d < s.dx + s.g 3) (he : e ≤ s.dx) (hl : last ≤ s.dx)
    (h16 : s.dx + 16 ≤ src.length) (cx : s.cx ≤ s.f0 + 9) : Runs p v a W src K .dict_entry s := by
  obtain ⟨ax, bx, f0, f1, f3, look, g1⟩ := R
  have hc := cap_add E.big
  have := E.big; have := h.num; have := h.six; have := h.fit
  facts E, H
  have hb := has_book hf
  have h' : Ent src K (e + (s.dx - e)) (s.g 2) (s.g 3) := by rw [Nat.add_sub_cancel' he]; exact h
  have h64' := h64
  cases v <;> cases a <;> (try dsimp only [Mid.V.w, Mid.V.top, Fits] at *) <;>
  each_goal
    uc; xs; xj c
    · uc; xs; xj c1
      · exact entry_lits E h64' hf k _ ⟨ax, bx, f0, f1, f3, look, g1⟩ (by om) (by om) H h hB hd hl h16 (by dsimp only [Mid.V.head]; omega)
      xs; xj c2
      · exact entry_lits E h64' hf k _ ⟨ax, bx, f0, f1, f3, look, g1⟩ (by om) (by om) H h hB hd hl h16 (by dsimp only [Mid.V.head]; omega)
      xe; xj c3
      · uc; xs; rw [or_num (c := s.dx - e - 1) 14 (by omega) (by omega)]
        refine .jmp (entry_done (f := f) E k _ ⟨ax, bx, f0, f1, f3, look, g1⟩ ?_ hB hd hl (by om) (by om))
        rw [show s.dx + s.g 3 = e + (s.dx - e) + s.g 3 by omega]
        refine H.en E (by decide) hb (.inr ⟨by omega, by omega⟩) h' ⟨.app ?_ ?_, by same_mem⟩ ?_
        · rw [enB_4 (by omega) (by omega)]; dsimp only; refine Has.app ?_ ?_ <;> has
        · dsimp only; exact Has.lits (by rw [enB_4 (by omega) (by omega)]; simp only [List.length_append, bytesOf_length] <;> omega) (by omega) (by omega) (by omega)
        · rw [enB_4 (by omega) (by omega)]; simp only [List.length_append, bytesOf_length]; omega
      · xs; rw [or_num (c := s.dx - e - 1) 6 (by omega) (by omega)]
        refine .jmp (entry_done (f := f) E k _ ⟨ax, bx, f0, f1, f3, look, g1⟩ ?_ hB hd hl (by om) (by om))
        rw [show s.dx + s.g 3 = e + (s.dx - e) + s.g 3 by omega]
        refine H.en E (by decide) hb (.inr ⟨by omega, by omega⟩) h' ⟨.app ?_ ?_, by same_mem⟩ ?_
        · rw [enB_3 (by omega) (by omega)]; dsimp only; refine Has.app ?_ ?_ <;> has
        · dsimp only; exact Has.lits (by rw [enB_3 (by omega) (by omega)]; simp only [List.length_append, bytesOf_length] <;> omega) (by omega) (by omega) (by omega)
        · rw [enB_3 (by omega) (by omega)]; simp only [List.length_append, bytesOf_length]; omega
    · xs; exact .ret (.inl rfl)
end Minlz.Encode.MidBook
