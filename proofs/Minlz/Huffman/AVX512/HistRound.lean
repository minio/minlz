import Minlz.Huffman.AVX512.HistRows
/-! `histAsm`: a round. It takes as many rows at a time as every bin has room for, and empties the bins that are nearly full. -/
namespace Minlz.Huffman.AVX512.Hist
open Minlz.Asm
open _root_.Minlz.AMD64 (el els el_els els_bit el_vec)
set_option linter.unusedSimpArgs false
variable {W : World} {Q : St → Prop} {T P B N K X k r t : Nat} {m m' m0 : Nat → Byte} {U0 : Nat → Nat → Nat} {s u : St}

/-! ### Emptying the bins -/
theorem le_put {a v : Nat} (h : v < W64) : le (put m a 8 (byteOf v)) a 8 = v := by
  rw [le_of (v := v) fun j hj => by unfold put; rw [ite_eq_left (by omega)]; exact congrArg _ (by omega)]; exact Nat.mod_eq_of_lt h
theorem le_out {a c w v : Nat} {f : Nat → Byte} (h : a + w ≤ c ∨ c + v ≤ a) : le (put m c v f) a w = le m a w := le_congr fun j hj => put_out (by omega)
theorem flush_ok (I : Own W T P) (M : Mid W T P B N K X m0 U0 k 0 s) (r8 : s.r8 = t) (ht : 0 < t ∧ t < W64) (hU : ∀ b q, U0 b q + 64 * K < 65536)
    (g : ∀ u, Mid W T P B N K X m0 U0 k 0 u → u.r8 = t → (∀ b, b < 4 → cnts u b < t) → Run code W Q ((code .histflushnext).drop 7) u) : Run code W Q (code .histflush) s := by
  have top := I.top; have ap := I.apart; have dx := M.dx; have t2 := M.t2; have di := M.di
  have rm0 : s.cx + 64 * 0 ≤ 16384 := M.room 0 (by decide)
  have rm1 : s.r9 + 64 * 0 ≤ 16384 := M.room 1 (by decide)
  have rm2 : s.r10 + 64 * 0 ≤ 16384 := M.room 2 (by decide)
  have rm3 : s.r11 + 64 * 0 ≤ 16384 := M.room 3 (by decide)
  uc
  zo I.frm _ 8 (by omega) (by omega) (by decide)
  zo I.frm _ 8 (by omega) (by omega) (by decide)
  zo I.frm _ 8 (by omega) (by omega) (by decide)
  zo I.frm _ 8 (by omega) (by omega) (by decide)
  x1
  rw [t2]
  generalize hm : put (put (put (put s.m (P + 512) 8 (byteOf s.cx)) (P + 520) 8 (byteOf s.r9)) (P + 528) 8 (byteOf s.r10)) (P + 536) 8 (byteOf s.r11) = m1
  have k1 : ∀ i, ¬ (P + 512 ≤ i ∧ i < P + 544) → m1 i = s.m i := fun i hi => by rw [← hm, put_out (by omega), put_out (by omega), put_out (by omega), put_out (by omega)]
  have S : Slots P (cnts s) m1 := four (by rw [← hm]; show le _ (P + 512) 8 = s.cx; rw [le_out (by omega), le_out (by omega), le_out (by omega), le_put (by omega)])
    (by rw [← hm]; show le _ (P + 520) 8 = s.r9; rw [le_out (by omega), le_out (by omega), le_put (by omega)]) (by rw [← hm]; show le _ (P + 528) 8 = s.r10; rw [le_out (by omega), le_put (by omega)])
    (by rw [← hm]; show le _ (P + 536) 8 = s.r11; rw [le_put (by omega)])
  have BB : Bins T P (cnts s) (fun b q => U0 b q + times (fun i => m0 (B + i)) (64 * k) (byte6 b q)) m1 := fun b hb => by
    obtain ⟨h1, h2⟩ := M.bins b hb
    exact ⟨h1, fun q hq => by rw [← h2 q hq, ctr_congr hq fun i a1 a2 => k1 i (by omega), times_congr fun i hi => k1 _ (by omega)]⟩
  refine .jmp (bins_ok I ht (fun b hb q hq => ?_) 4 (b := 0) (n := cnts s) rfl (by decide) rfl r8 dx rfl M.C S BB fun v n' K' C' S' B' h' kp => ?_)
  · have := hU b q; have : times (fun i => m0 (B + i)) (64 * k) (byte6 b q) ≤ 64 * k := cnt_le; omega
  · obtain ⟨ka, kb, kd, ks, ki, k8, kt, _⟩ := K'
    have vt : v.t2 = P := kt
    have n1 : ∀ x, x < 4 → n' x < t ∧ n' x ≤ 16384 := fun x hx => by have := h' x hx; have := (M.bins x hx).1; split at * <;> omega
    have c0 := S' 0 (by decide); have c1 := S' 1 (by decide); have c2 := S' 2 (by decide); have c3 := S' 3 (by decide)
    uc
    zo .inl (I.frm _ 8 (by omega) (by omega) (by decide)); rw [vt, show le v.m (P + 512) 8 = n' 0 from c0]
    zo .inl (I.frm _ 8 (by omega) (by omega) (by decide)); rw [show le v.m (P + 520) 8 = n' 1 from c1]
    zo .inl (I.frm _ 8 (by omega) (by omega) (by decide)); rw [show le v.m (P + 528) 8 = n' 2 from c2]
    zo .inl (I.frm _ 8 (by omega) (by omega) (by decide)); rw [show le v.m (P + 536) 8 = n' 3 from c3]
    refine g _ ⟨kd.trans dx, rfl, ks.trans M.si, kb.trans M.bx, by dsimp only; rw [show v.ax = s.ax from ka]; exact M.ax, by dsimp only; rw [show v.di = s.di from ki]; exact di, C', ?_, ?_, ?_⟩ (k8.trans r8) (four (n1 0 (by decide)).1 (n1 1 (by decide)).1 (n1 2 (by decide)).1 (n1 3 (by decide)).1)
    · exact four (B' 0 (by decide)) (B' 1 (by decide)) (B' 2 (by decide)) (B' 3 (by decide))
    · exact four (n1 0 (by decide)).2 (n1 1 (by decide)).2 (n1 2 (by decide)).2 (n1 3 (by decide)).2
    · exact fun i h1 h2 => (kp i h1 h2).trans ((k1 i (by omega)).trans (M.kept i h1 h2))

/-! ### All rows -/
/-- Only registers that `Mid` does not name are different. -/
macro "mid" M:term:max : term => `(⟨($M).dx, ($M).t2, ($M).si, ($M).bx, ($M).ax, ($M).di, ($M).C, ($M).bins, ($M).room, ($M).kept⟩)
/-- The rows for which there is room now, unless a bin is nearly full. -/
theorem batch_ok (I : Own W T P) (R : Rows W T P B N) (hK : K ≤ N) (M : Mid W T P B N K X m0 U0 k 0 s) (d : 0 < s.di) (f : (∃ b, b < 4 ∧ 16320 ≤ cnts s b) → ∀ u, Mid W T P B N K X m0 U0 k 0 u → Run code W Q (code .histflushmid) u)
    (g : ∀ {k'}, k < k' → k' ≤ K → Goes W Q T P B N K X m0 U0 k') : Run code W Q (code .histrecheck) s := by
  have top := R.top; have di := M.di
  have h0 : s.cx + 64 * 0 ≤ 16384 := M.room 0 (by decide)
  have h1 : s.r9 + 64 * 0 ≤ 16384 := M.room 1 (by decide)
  have h2 : s.r10 + 64 * 0 ≤ 16384 := M.room 2 (by decide)
  have h3 : s.r11 + 64 * 0 ≤ 16384 := M.room 3 (by decide)
  uc; x1; xj c
  · omega
  · x1; x1; x1; simp only [holds]; rw [above]
    obtain ⟨a, ha⟩ : ∃ a, a = if s.cx < s.r9 then s.r9 else s.cx := ⟨_, rfl⟩
    rw [← ha]
    have a1 : s.cx ≤ a ∧ s.r9 ≤ a ∧ (a = s.cx ∨ a = s.r9) := by rw [ha]; split <;> omega
    clear ha
    x1; x1; simp only [holds]; rw [above]
    obtain ⟨b, hb⟩ : ∃ b, b = if a < s.r10 then s.r10 else a := ⟨_, rfl⟩
    rw [← hb]
    have b1 : a ≤ b ∧ s.r10 ≤ b ∧ (b = a ∨ b = s.r10) := by rw [hb]; split <;> omega
    clear hb
    x1; x1; simp only [holds]; rw [above]
    obtain ⟨e, he⟩ : ∃ e, e = if b < s.r11 then s.r11 else b := ⟨_, rfl⟩
    rw [← he]
    have e1 : b ≤ e ∧ s.r11 ≤ e ∧ (e = b ∨ e = s.r11) := by rw [he]; split <;> omega
    clear he
    x1; xj c'
    · refine f ?_ _ (mid M)
      have : 16320 ≤ s.cx ∨ 16320 ≤ s.r9 ∨ 16320 ≤ s.r10 ∨ 16320 ≤ s.r11 := by omega
      rcases this with h | h | h | h
      · exact ⟨0, by decide, h⟩
      · exact ⟨1, by decide, h⟩
      · exact ⟨2, by decide, h⟩
      · exact ⟨3, by decide, h⟩
    · x1; x1; z1; x1; x1; x1
      simp only [holds, Option.some.injEq, decide_eq_true_eq]
      rw [slt_min (by omega) (by omega)]
      obtain ⟨r, hr⟩ : ∃ r, r = min s.di ((16320 - e) / 64 + 1) := ⟨_, rfl⟩
      rw [show min s.di ((16320 - e) / 2 ^ 6 + 1) = r from hr.symm]
      x1
      have M' : ∀ u : St, u.dx = s.dx → u.t2 = s.t2 → u.si = s.si → u.bx = s.bx → u.ax = s.ax → u.di = s.di - r → u.zs = s.zs → u.cx = s.cx → u.r9 = s.r9 → u.r10 = s.r10 → u.r11 = s.r11 → u.m = s.m → Mid W T P B N K X m0 U0 k r u := fun u h1 h2 h3 h4 h5 h6 h7 a0 a1 a2 a3 e => by
        have ec : cnts u = cnts s := by funext b; unfold cnts; split <;> assumption
        exact ⟨h1.trans M.dx, h2.trans M.t2, h3.trans M.si, h4.trans M.bx, by rw [h5]; exact M.ax, by omega, by rw [h7]; exact M.C, by rw [ec, e]; exact M.bins, by rw [ec]; exact four (by show s.cx + _ ≤ _; omega) (by show s.r9 + _ ≤ _; omega) (by show s.r10 + _ ≤ _; omega) (by show s.r11 + _ ≤ _; omega), by rw [e]; exact M.kept⟩
      exact .jmp (row1_ok I R hK (row2_ok I R hK (fun h => row4_ok I R hK _ h) _) r (by omega) (M' _ rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl) rfl (g (by omega) (by omega)))
/-- **All rows of a round**: at its end the bins are empty, and the counters of 2 bytes have what was in the rows. -/
theorem rows_ok (I : Own W T P) (R : Rows W T P B N) (hK : K ≤ N) (hU : ∀ b q, U0 b q + 64 * K < 65536) (g : ∀ u, Mid W T P B N K X m0 U0 K 0 u → (∀ b, b < 4 → cnts u b = 0) → Run code W Q ((code .histflushnext).drop 9) u) :
    ∀ (n : Nat) {k : Nat} {s : St}, K - k = n → Mid W T P B N K X m0 U0 k 0 s → Run code W Q (code .histrecheck) s := by
  intro n
  induction n using Nat.strongRecOn with
  | _ n ih =>
  intro k s hn M
  have di := M.di
  by_cases d : s.di = 0
  · obtain rfl : k = K := by omega
    uc; x1; xj c
    · uc; x1
      refine .jmp (flush_ok I (t := 1) (mid M) rfl (by decide) hU fun u M' r8 h => ?_)
      uc; x1; xj c
      · omega
      · exact g _ (mid M') fun b hb => by have := h b hb; show cnts u b = 0; omega
    · omega
  · have go : ∀ {k'}, k < k' → k' ≤ K → Goes W Q T P B N K X m0 U0 k' := fun h1 h2 u M' => ih (K - _) (by omega) rfl M'
    refine batch_ok I R hK M (by omega) (fun _ u M' => ?_) go
    uc; x1
    refine .jmp (flush_ok I (t := 16320) (mid M') rfl (by decide) hU fun v M'' r8 h => ?_)
    uc; x1; xj c
    · exact batch_ok I R hK (mid M'') (by have := M''.di; dsimp only; omega) (fun ⟨b, hb, h'⟩ => absurd (h b hb) (by have h' : 16320 ≤ cnts v b := h'; omega)) go
    · omega
end Minlz.Huffman.AVX512.Hist
