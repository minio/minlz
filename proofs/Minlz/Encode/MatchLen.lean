import Minlz.Encode.Routines
import Minlz.Bits
/-! How long two stretches of the source agree: `matchLen`. -/
namespace Minlz.Encode.MatchLen
open Minlz.Asm
set_option maxHeartbeats 1000000
variable {a : Arch} {W : World} {P : St → Prop}

/-- What the routine leaves alone. -/
abbrev keep : List R := [.ax, .bx, .cx, .dx, .si, .di, .r9, .r13, .r14, .r15, .bp, .f0, .f1, .f2, .f3, .f4]
/-- Of the `n` bytes at `A` and at `B`, the first `k` agree. -/
structure At (W : World) (m : Nat → Byte) (A B n k : Nat) : Prop where
  a : W.slo ≤ A ∧ A + n ≤ W.shi
  b : W.slo ≤ B ∧ B + n ≤ W.shi
  top : W.shi < 281474976710656
  small : n < 2147483648
  le : k ≤ n
  eq : ∀ i, i < k → m (A + i) = m (B + i)
/-- With `s.r8` bytes left. -/
def Here (W : World) (n : Nat) (s : St) : Prop := At W s.m s.r9 s.si n s.r11 ∧ s.r11 + s.r8 = n
/-- What it says at the end. -/
def Ends (P : St → Prop) (W : World) (n : Nat) (s : St) : Prop := ∀ t, Same keep s t → t.m = s.m → At W s.m s.r9 s.si n t.r11 → P t

theorem At.more {m A B n k} (h : At W m A B n k) (j : Nat) (hj : k + j ≤ n) (e : ∀ i, i < j → m (A + k + i) = m (B + k + i)) : At W m A B n (k + j) :=
  { h with
    le := hj
    eq := fun i hi => by
      by_cases c : i < k
      · exact h.eq i c
      · have := e (i - k) (by omega)
        rwa [show A + k + (i - k) = A + i by omega, show B + k + (i - k) = B + i by omega] at this }
theorem At.to {m A B n k k'} (h : At W m A B n k) (e : k' = k) : At W m A B n k' := e ▸ h

theorem exit_ok {n} {s t : St} (k : Ends P W n s) (e : Same keep s t) (m : t.m = s.m) (h : At W s.m s.r9 s.si n t.r11) : Run (code a) W P (code a .exit) t := by
  cases a <;> exact .ret (k t e m h)

theorem match1 {n} (s : St) (h : Here W n s) (h1 : 1 ≤ s.r8) (k : Ends P W n s) : Run (code a) W P (code a .matchlen_match1) s := by
  obtain ⟨h, l⟩ := h
  have ⟨h2, h3, h4, h5, _, _⟩ := h
  have b := le_lt s.m (s.r9 + s.r11) 1
  cases a <;>
  · uc; xs; xj c
    · exact exit_ok k (by same) rfl h
    · xs; refine .jmp (exit_ok k (by same) rfl ?_)
      refine h.more 1 (by omega) (le_bytes ?_)
      simp only [lower_mod b] at c
      omega

theorem match2 {n} (s : St) (h : Here W n s) (k : Ends P W n s) : Run (code a) W P (code a .matchlen_match2) s := by
  obtain ⟨h, l⟩ := h
  have ⟨h2, h3, h4, h5, _, _⟩ := h
  have b := le_lt s.m (s.r9 + s.r11) 2
  cases a <;>
  · uc; xs; xj c
    · exact match1 _ ⟨h, l⟩ (by om) k
    xj c
    · exact exit_ok k (by same) rfl h
    xs; xj c
    · exact match1 _ ⟨by exact h, l⟩ (by om) k
    simp only [lower_mod b] at c
    have h' := h.more 2 (by omega) (le_bytes (w := 2) (by omega))
    xs; xj c
    · exact exit_ok k (by same) rfl h'
    · refine .jmp (match1 _ ⟨h', by om⟩ (by om) k)

theorem match4 {n} (s : St) (h : Here W n s) (k : Ends P W n s) : Run (code a) W P (code a .matchlen_match4) s := by
  obtain ⟨h, l⟩ := h
  have ⟨h2, h3, h4, h5, _, _⟩ := h
  have b := le_lt s.m (s.r9 + s.r11) 4
  have b' := le_lt s.m (s.si + s.r11) 4
  cases a <;>
  · uc; xs; xj c
    · exact match2 _ ⟨h, l⟩ k
    xs; xj c
    · exact match2 _ ⟨by exact h, l⟩ k
    have h' := h.more 4 (by omega) (le_bytes (w := 4) (by omega))
    xs
    refine .jmp (match2 _ ⟨h', by om⟩ k)

/-- 8 bytes differ, and `r10` is their `xor`. -/
theorem bsf_8 {n} (s : St) (h : Here W n s) (h1 : 8 ≤ s.r8) (hx : s.r10 = le s.m (s.r9 + s.r11) 8 ^^^ le s.m (s.si + s.r11) 8)
    (c : le s.m (s.r9 + s.r11) 8 ≠ le s.m (s.si + s.r11) 8) (k : Ends P W n s) : Run (code a) W P (code a .matchlen_bsf_8) s := by
  obtain ⟨h, l⟩ := h
  have ⟨h2, h3, h4, h5, _, _⟩ := h
  have z := xor_tz (le_lt _ _ 8) (le_lt _ _ 8) c
  have h' := h.more _ (by omega) fun i hi => le_diff i (by omega) hi
  have nz : s.r10 ≠ 0 := fun e => c (xor_eq.mp (hx ▸ e))
  have q := tz_rbit (v := s.r10) (by rw [hx]; exact xor_lt (le_lt _ _ 8) (le_lt _ _ 8))
  rw [← hx] at z h' 
  cases a <;>
  · uc; xs; first | rw [q] | skip
    xs; refine .jmp (exit_ok k (by same) rfl (h'.to (by om)))
theorem bsf_16 {n} (s : St) (h : Here W n s) (h1 : 16 ≤ s.r8) (hx : s.r12 = le s.m (s.r9 + (s.r11 + 8)) 8 ^^^ le s.m (s.si + (s.r11 + 8)) 8)
    (e : le s.m (s.r9 + s.r11) 8 = le s.m (s.si + s.r11) 8)
    (c : le s.m (s.r9 + (s.r11 + 8)) 8 ≠ le s.m (s.si + (s.r11 + 8)) 8) (k : Ends P W n s) : Run (code a) W P (code a .matchlen_bsf_16) s := by
  obtain ⟨h, l⟩ := h
  have ⟨h2, h3, h4, h5, _, _⟩ := h
  have z := xor_tz (le_lt _ _ 8) (le_lt _ _ 8) c
  have h' := (h.more 8 (by omega) (le_bytes e)).more _ (by omega) fun i hi => le_diff i (by omega) hi
  have nz : s.r12 ≠ 0 := fun e => c (xor_eq.mp (hx ▸ e))
  have q := tz_rbit (v := s.r12) (by rw [hx]; exact xor_lt (le_lt _ _ 8) (le_lt _ _ 8))
  rw [← hx] at z h'
  cases a <;>
  · uc; xs; first | rw [q] | skip
    xs; refine .jmp (exit_ok k (by same) rfl (h'.to (by om)))

theorem match8 {n} (s : St) (h : Here W n s) (k : Ends P W n s) : Run (code a) W P (code a .matchlen_match8) s := by
  obtain ⟨h, l⟩ := h
  have ⟨h2, h3, h4, h5, _, _⟩ := h
  have b := le_lt s.m (s.r9 + s.r11) 8
  have b' := le_lt s.m (s.si + s.r11) 8
  have xl := xor_lt b b'
  cases a <;>
  · uc; xs; xj c
    · exact match4 _ ⟨h, l⟩ k
    xs; xj c' <;> try simp only [xor_eq] at c'
    · exact bsf_8 _ ⟨by exact h, l⟩ (by om) rfl (by exact c') k
    have h' := h.more 8 (by omega) (le_bytes (w := 8) (by exact c'))
    xs
    exact .jmp (match4 _ ⟨h', by om⟩ k)

theorem loop {n} (s : St) (h : Here W n s) (k : Ends P W n s) : Run (code a) W P (code a .matchlen_loop_16_entry) s := by
  generalize hj : s.r8 = j
  induction j using Nat.strongRecOn generalizing s with
  | _ j ih =>
  have ⟨h1, l⟩ := h
  have ⟨h2, h3, h4, h5, _, _⟩ := h1
  have b := le_lt s.m (s.r9 + s.r11) 8
  have b' := le_lt s.m (s.si + s.r11) 8
  have b2 := le_lt s.m (s.r9 + s.r11 + 8) 8
  have b2' := le_lt s.m (s.si + s.r11 + 8) 8
  cases a <;>
  · uc; xs; xj c
    · uc; xs; xj c' <;> try simp only [xor_eq] at c'
      · exact bsf_8 _ ⟨by exact h1, l⟩ (by om) rfl (by exact c') k
      have e := (c' : le s.m (s.r9 + s.r11) 8 = le s.m (s.si + s.r11) 8)
      xs; xj c2 <;> try simp only [xor_eq] at c2
      · exact bsf_16 _ ⟨by exact h1, l⟩ (by om) (by simp only [Nat.add_assoc]) (by exact e) (by simp only [← Nat.add_assoc]; exact c2) k
      have h' := (h1.more 8 (by omega) (le_bytes (w := 8) e)).more 8 (by omega) (le_bytes (w := 8) (by simp only [← Nat.add_assoc]; exact c2))
      xs
      exact .jmp (ih _ (by om) _ ⟨h', by om⟩ k rfl)
    · exact .jmp (match8 _ ⟨h1, l⟩ k)

/-- **`matchLen`.** `r11` comes to be a number of bytes, at most `n`, in which `A` and `B` agree. That it is the largest matters
only for how well an encoder compresses, so it is not said. -/
theorem run (a : Arch) {n A B : Nat} (s : St) (h9 : s.r9 = A) (hsi : s.si = B) (h8 : s.r8 = n) (h : At W s.m A B n 0)
    (k : ∀ t, Same keep s t → t.m = s.m → At W s.m A B n t.r11 → P t) : Run (code a) W P (code a .start) s := by
  subst h9 hsi
  cases a <;>
  · uc; xs
    exact .jmp (loop _ ⟨h, by om⟩ k)
end Minlz.Encode.MatchLen
