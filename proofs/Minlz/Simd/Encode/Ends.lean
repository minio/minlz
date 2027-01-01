import Minlz.Simd.Encode.Emits
import Minlz.Simd.Encode.Tables
import Minlz.Simd.Encode.ReturnAMD64
import Minlz.Simd.Encode.ReturnARM64
/-! The ways to end a call. -/
namespace Minlz.SimdEnc
open Minlz.Asm
open Minlz.Simd (Streams Match Answer)
open Minlz.Encode (at')
set_option maxHeartbeats 4000000
-- One proof at a time: together they need more than 6 GB of memory.
set_option Elab.async false
variable {l : L} {v : V} {a : Arch} {c : C} {W : World} {src : Bytes} {H : Nat → Byte} {w N B : Nat} {z z0 : Streams}

theorem ret_ok {A : Answer} (E : Env W src H w N) (s : St) (mm : Mm W src H w N s.m B z) (G : Regs W z s) (room : Room W src z) (acc : z.nacc < 32 ∧ z.acc < 2 ^ z.nacc)
    (ov : s.g 4 = Mtch.bit z.overlap) (f1 : s.f1 = z.pos) (f2 : (s.f2 + z.rep) % W64 = W.slo + 1 ∧ s.f2 < W64) (rep : 0 < z.rep ∧ z.rep ≤ max z.pos 1) (K : Since l W src H z0 z (s.g 6)) (S : Says l W src z A) (T : Told W s.m s.rt A)
    (hB : A.code ≠ 0 → B ≤ max (A.next z) 1) (hs : A.site ≤ 1) (hs1 : A.site = 1 → 2 ≤ A.next z) :
    Run (code l v a) W (Post l W src H w N z0) (code l v a .return) s := by
  have h : Stores l.book (code l v a .return) := by
    cases l <;> cases v <;> cases a <;> first
    | exact ret_fast_amd64 | exact ret_fast_arm64 | exact ret_mid_arm64 | exact ret_dmid_amd64 _ | exact ret_dmid_arm64 _ | exact ret_dbetter_amd64 _ | exact ret_dbetter_arm64 _
    | exact ret_pmid_amd64 | exact ret_pbetter_amd64 | exact ret_pfast_arm64 | exact ret_pmid_arm64 | exact ret_pbetter_arm64
  have hp : Asm.le s.m (W.lo + 80) 8 = W.xlo := by rw [← E.ptr]; exact Asm.le_congr fun j hj => mm.hdr (80 + j) (by omega) (by omega) ▸ by rw [Nat.add_assoc]
  exact h _ _ E s G room acc ov f1 f2 rep hp (fun b => by obtain ⟨_, _, c, _⟩ := K; exact (c b).2) fun t h1 h2 => ret_done E s mm G room acc ov f1 f2 rep K S T hB hs hs1 h1 h2

set_option hygiene false in
/-- What memory and the registers have once the answer is stored. -/
macro "left" A:term : tactic => `(tactic|
  (refine .jmp (ret_ok E _ (z := z) (B := B) (A := $A) ?_ (by regs_of C.G) C.room C.acc (by exact C.ov) (by exact C.f1) (by exact C.f2) C.rep (by exact K) ?_ ⟨?_, ?_, fun h => ⟨?_, ?_⟩, fun h => ?_⟩ ?_ ?_ ?_)
   · repeat first | exact C.mm | refine Mm.put E ?_ (by unfold Free; omega)))
set_option hygiene false in
macro "stored" : tactic => `(tactic| (dsimp only; (try simp only [a1]); repeat first | rw [le_put_eq (by omega)] | rw [le_off (by omega)]))
/-- The source ends. -/
theorem done_ok (E : Env W src H w N) (s : St) (C : Core W src H w N B z s) (K : Since l W src H z0 z (s.g 6)) : Run (code l v a) W (Post l W src H w N z0) (code l v a .done) s := by
  core E, C
  have e2 := E.st; have a1 := E.args.1
  cases l <;> cv v <;> cases a <;>
  each_goal
    uc; ys
    left (⟨0, 0, 0, 0, 0⟩)
    · exact .inl trivial
    · rfl
    · stored
    · cases h
    · cases h
    · rcases h with h | h <;> cases h
    · exact fun h => absurd rfl h
    · decide
    · intro h; cases h
/-- Where the next call goes on. -/
@[reducible] def site : L → C → Nat | .better, _ | .dbetter _, _ | .pbetter, _ | .pdbetter _, _ => 0 | _, .rep => 0 | _, _ => 1
/-- The chunk is full. -/
theorem full_ok (h : Here l c) (E : Env W src H w N) (s : St) (C : Core W src H w N B z s) (K : Since l W src H z0 z (s.g 6)) (full : z.nTok = 32768) (hB : B ≤ z.pos) (h2 : 2 ≤ z.pos) :
    Run (code l v a) W (Post l W src H w N z0) (code l v a (Mtch.to l c .x1)) s := by
  core E, C
  have e2 := E.st; have a1 := E.args.1
  obtain ⟨n, hn⟩ : ∃ n, n = site l c := ⟨_, rfl⟩
  cases l <;> cases c <;> first | exact h.elim | (cv v <;> cases a)
  all_goals
    uc; ys
    left (⟨1, n, 0, 0, 0⟩)
    · exact .inl full
    · rfl
    · subst hn; stored
    · subst hn; exact absurd h (show ¬2 ≤ 1 by decide)
    · subst hn; exact absurd h (show ¬2 ≤ 1 by decide)
    · rcases h with h | h <;> cases h
    · intro _; exact Nat.le_trans hB (Nat.le_max_left _ _)
    · subst hn; first | exact Nat.le_refl 1 | exact Nat.zero_le 1
    · intro _; exact h2
/-- An operation that is left to Go code. -/
theorem slow_ok (h : Here l c) (E : Env W src H w N) (s : St) (C : Core W src H w N B z s) (K : Since l W src H z0 z (s.g 6)) (lt : z.nTok < 32768) (l1 : z.pos ≤ s.cx)
    (m : Match src s.cx (s.bx - s.cx) (match c with | .rep => z.rep | _ => s.r8)) (hB : B ≤ s.bx) (h2 : 2 ≤ s.bx) :
    Run (code l v a) W (Post l W src H w N z0) (code l v a (Fits.to l c .x1)) s := by
  core E, C
  have e2 := E.st; have a1 := E.args.1
  obtain ⟨n, hn⟩ : ∃ n, n = site l c := ⟨_, rfl⟩
  obtain ⟨k, hk⟩ : ∃ k, k = (match c with | .rep => 3 | _ => 2) := ⟨_, rfl⟩
  have m1 := m.le; have m2 := m.back; have m3 := m.pos
  cases l <;> cases c <;> first | exact h.elim | (cv v <;> cases a)
  all_goals
    dsimp only at m1 m2 m3
    uc; ys
    left (⟨k, n, s.cx, s.bx - s.cx, s.r8⟩)
    · subst hk; exact .inl ⟨lt, l1, m⟩
    · exact hk.symm
    · subst hn; stored
    · stored
    · stored
    · first | (stored; done) | (subst hk; rcases h with h | h <;> cases h)
    · intro _; simp only [Simd.Answer.next]; rw [ite_eq_left (by subst hk; dsimp only; omega)]; omega
    · subst hn; first | exact Nat.le_refl 1 | exact Nat.zero_le 1
    · intro _; simp only [Simd.Answer.next]; rw [ite_eq_left (by subst hk; dsimp only; omega)]; omega
end Minlz.SimdEnc
