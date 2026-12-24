import Minlz.Huffman.Run
import Minlz.Huffman.ARM64.Both
import Minlz.Huffman.ARM64.Merged
import Minlz.Huffman.ARM64.Verticals
import Minlz.Huffman.ARM64.Natural
/-! The Huffman decoder: all steps, one after the other. -/
namespace Minlz.Huffman.ARM64
open Minlz.Asm
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {P : Prog} {ops : List Op} {k : Nat} {m0 m : Nat → Byte} {Q : St → Prop} {o : Op}

/-- The code of any kind of step. -/
theorem kind_ok (E : Env W A P ops m0) (T : Tab W m0) (N : NatTab W m0) (K : Kept W m0 m) (hk : k < ops.length) (R : Rec m0 (A.ops + 32 * k) o) (fits : o.Fits P) (lt : o.kind < 7)
    (g : Did W Q A P ops.length k m o) (b : Fails W Q A P ops.length k m0 o) {s : St} (B : Begun A P ops.length k m o s) : Run code W Q (code (at_ o.kind)) s := by
  have : o.kind = 0 ∨ o.kind = 1 ∨ o.kind = 2 ∨ o.kind = 3 ∨ o.kind = 4 ∨ o.kind = 5 ∨ o.kind = 6 := by omega
  rcases this with h | h | h | h | h | h | h <;> rw [h]
  · exact vv_ok E T K hk R fits h g b B
  · exact cv_ok E T K hk R fits h g b B
  · exact cc_ok E K hk R fits h g b B
  · exact v512_ok E K hk R fits h g b B
  · exact v128_ok E K hk R fits h g b B
  · exact nat_ok E N K hk R fits h g b B
  · exact copy_ok E K hk R fits h g b B

/-- All steps, one after the other. -/
theorem all_ok (E : Env W A P ops m0) (T : Tab W m0) (N : NatTab W m0) {b : Bufs} (H : Holds A P m0 b) {s : St} (hm : s.m = m0) (F : Fixed A P ops.length 0 s) :
    Run code W (Final W A P m0 ops 0 b) (code .next) s :=
  Huffman.steps_ok (code := code) (nx := .next) (ad := .advance) (fl := .fail) (I := Fixed A P ops.length) (Q := Final W A P m0 ops 0 b) E
    (fun K hk R g b _ F hm => next_ok E K hk R b (fun fits lt _ B => kind_ok E T N K hk R fits lt g b B) F hm) (fun hk F h => more_ok E hk F h) (fun K hk F h => fail_ok E K hk F rfl h) (fun F h => done_ok E F h)
    ops (k := 0) (m := m0) (b := b) rfl (Nat.zero_add _) (fun _ _ _ => rfl) True (fun _ => H) (fun _ K r h => ⟨K, r, fun e c => h e trivial c⟩) F hm

theorem slt128 {n : Nat} (h : n < 281474976710656) : Sz.q.slt n 128 = some (decide (n < 128)) := by
  refine congrArg some (decide_eq_decide.mpr ?_); omega
/-- **The arm64 decoder does what the specification says, on the proof's machine.** -/
theorem exec_ok (E : Env W A P ops m0) (T : Tab W m0) (N : NatTab W m0) {b : Bufs} (H : Holds A P m0 b) {s : St} (hm : s.m = m0) :
    Run code W (Final W A P m0 ops 0 b) (code .entry) s := by
  have top := E.top; have ar := E.arena; have arg := E.arg
  have as := E.sep _ _ (E.argsro A.args 104 (by omega) (by omega)) (by decide)
  have rd : ∀ {i v : Nat}, le m0 (A.args + i) 8 = v → i + 8 ≤ 104 → W.ro (A.args + i) 8 := fun _ h => E.argsro _ _ (by omega) (by omega)
  subst hm
  have a := E.args
  uc; x1; rw [arg]
  xr E.argsro _ _ (by omega) (by omega); rw [a.1]
  xr rd a.2.1 (by decide); rw [a.2.1]
  x1
  x1
  xr rd a.2.2.2.2.1 (by decide); rw [a.2.2.2.2.1]
  xr rd a.2.2.2.2.2.1 (by decide); rw [a.2.2.2.2.2.1]
  x1; x1
  refine .jmp (all_ok E T N H rfl ⟨rfl, ?_, ?_, ?_, ?_⟩)
  · dsimp only; omega
  · show A.ops + ops.length * 32 = _; omega
  · rfl
  · dsimp only [Asm.N.next, St.set, St.get, St.fl, holds, Sz.opd]
    simp only [slt128 (n := P.arenaLen) (by omega), Option.some.injEq, decide_eq_true_eq]; unfold Prog.room
    split <;> omega
#print axioms exec_ok
end Minlz.Huffman.ARM64
