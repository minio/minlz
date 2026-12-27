import Minlz.TCB.EncodeAbi
import Minlz.Encode.Fn
import Minlz.Encode.Fast.Whole
import Minlz.Encode.Mid.Whole
import Minlz.Encode.Better.Whole
import Minlz.Encode.MidBook.Whole
import Minlz.Encode.BetterBook.Whole
/-! The encoders of plain blocks, with the sizes of the sources that they take and of their tables. -/
namespace Minlz.Encode
open Minlz.Asm

theorem fast_ok {n p v N} (h : W64 ≤ N * 2 ^ p.h0) (hv : v.dict = 0 ∧ v.most = v.top) : (fastFn n p v N).Right := fun a W _ _ E h1 h2 h3 d s x y z =>
  ends (Fast.run (W := { W with bks := [none] }) _ _ a (E.bks _) h (Nat.le_trans (show 19 ≤ 33 by decide) h1) (.of h2 (hv.2 ▸ h3) (hv.1 ▸ d)) s x y z (hv.1 ▸ d))
theorem mid_ok {n p v N} (h : W64 ≤ N * 2 ^ p.h0) (hv : v.dict = 0 ∧ v.most = v.top) : (midFn n p v N).Right := fun a W _ _ E _ h2 h3 d s x y z =>
  ends (Mid.run (W := { W with bks := [none] }) _ _ a (E.bks _) h (.of h2 (hv.2 ▸ h3) (hv.1 ▸ d)) s x y z (hv.1 ▸ d))
theorem better_ok {n p v N0 N1} (T : Better.Tabs p v N0 N1) (hv : v.dict = 0 ∧ v.most = v.top) : (betterFn n p v N0 N1).Right := fun a W _ _ E _ h2 h3 d s x y z =>
  ends (Better.run (W := { W with bks := [none] }) _ _ a (E.bks _) T (.of h2 (hv.2 ▸ h3) (hv.1 ▸ d)) s x y z (hv.1 ▸ d))
theorem fastOnly_ok {n p N} (h : W64 ≤ N * 2 ^ p.h0) : (fastOnly n p N).Right := fun a W _ _ E h1 h2 h3 d s x y z =>
  Fn.moved regs _ _ _ s (ends (Fast.run (W := { W with bks := [none] }) _ _ a (E.bks _) h h1 (.of (v := .b) h2 h3 d) _ x y z d))
theorem midOnly_ok {n p N} (h : W64 ≤ N * 2 ^ p.h0) : (midOnly n p N).Right := fun a W _ _ E _ h2 h3 d s x y z =>
  Fn.moved regs _ _ _ s (ends (Mid.run (W := { W with bks := [none] }) _ _ a (E.bks _) h (.of (v := .b) h2 h3 d) _ x y z d))
theorem betterOnly_ok {n p N0 N1} (T : Better.Tabs p .b N0 N1) : (betterOnly n p N0 N1).Right := fun a W _ _ E _ h2 h3 d s x y z =>
  Fn.moved betterRegs _ _ _ s (ends (Better.run (W := { W with bks := [none] }) _ _ a (E.bks _) T (.of (v := .b) h2 h3 d) _ x y z d))
theorem midBook_ok {n p v N} (h : W64 ≤ N * 2 ^ p.h0) (hp : p.Flag v) : (midBook n p v N).Right := fun a W src K E _ h2 h3 ⟨l1, _, pt, bk, e1, e2⟩ s x y z =>
  Fn.moved _ _ _ _ s (booked (by exact List.cons_ne_nil _ _) (MidBook.run p v a (K := K) (E.bks _) h
    (by cases v <;> first | exact ⟨h2, h3, (l1 (by exact Nat.succ_pos _)).log.1⟩ | exact h2) hp rfl
    (.at (W := W) (by cases v <;> exact ⟨bk, pt 0 (by exact Nat.succ_pos _)⟩) false) _ x y z (by cases v <;> first | exact ⟨l1 (by exact Nat.succ_pos _), e1, e2⟩ | exact ⟨e1, e2⟩)))
theorem betterBook_ok {n p v N0 N1} (T : BetterBook.Tabs p v N0 N1) (hp : p.Flag) : (betterBook n p v N0 N1).Right := fun a W src K E _ h2 h3 ⟨l1, l2, pt, bk, e1, e2⟩ s x y z =>
  Fn.moved _ _ _ _ s (booked (by exact List.cons_ne_nil _ _) (BetterBook.run p v a (K := K) (E.bks _) T
    (by cases v <;> first | exact ⟨h2, h3, (l1 (by exact Nat.succ_pos _)).log.1⟩ | exact h2) hp rfl
    (.at (W := W) (by cases v <;> exact ⟨bk, pt 0 (by exact Nat.succ_pos _), pt 1 (by exact Nat.lt_succ_self 1)⟩) false) _ x y z (by cases v <;> first | exact ⟨l1 (by exact Nat.succ_pos _), l2 (by exact Nat.lt_succ_self 1), e1, e2⟩ | exact ⟨e1, e2⟩)))
/-- A property of each of the encoders. -/
macro "every" t:tactic : tactic => `(tactic|
  (simp only [encoders, dictOnly, bookOnes, List.forall_mem_cons]
   first
   | refine ⟨?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, fun _ h => absurd h (List.not_mem_nil)⟩ <;> $t
   | refine ⟨?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, fun _ h => absurd h (List.not_mem_nil)⟩ <;> $t
   | refine ⟨?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, fun _ h => absurd h (List.not_mem_nil)⟩ <;> $t))
/-- What an encoder's frame is, by computing it. -/
macro "fine" : tactic => `(tactic| (every exact ⟨by decide, by decide, by decide, by decide⟩))
theorem encoders_ok : ∀ f ∈ encoders, f.Right := by
  every first
    | exact fast_ok (by decide) ⟨rfl, rfl⟩
    | exact mid_ok (by decide) ⟨rfl, rfl⟩
    | exact better_ok ⟨by decide, by decide, rfl⟩ ⟨rfl, rfl⟩
theorem dictOnly_ok : ∀ f ∈ dictOnly, f.Right := by
  every first
    | exact fastOnly_ok (by decide)
    | exact midOnly_ok (by decide)
    | exact betterOnly_ok ⟨by decide, by decide, rfl⟩
theorem bookOnes_ok : ∀ f ∈ bookOnes, f.Right := by
  every first
    | exact midBook_ok (by decide) rfl
    | exact betterBook_ok ⟨by decide, by decide, rfl⟩ rfl
end Minlz.Encode
