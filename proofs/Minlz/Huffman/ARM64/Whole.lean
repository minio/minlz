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

theorem steps_ok (E : Env W A P ops m0) (T : Tab W m0) (N : NatTab W m0) : ∀ (l : List Op) {k : Nat} {m : Nat → Byte} {b : Bufs} {s : St}, ops.drop k = l → k + l.length = ops.length → Kept W m0 m →
    ∀ (C : Prop), (C → Holds A P m b) → (∀ u, Kept W m0 u.m → (u.rt = match bad P l with | none => 18446744073709551615 | some i => k + i) →
      (bad P l = none → C → (∀ o ∈ l, o.Clear P) → Holds A P u.m (run P l b)) → Q u) → Fixed A P ops.length k s → s.m = m → Run code W Q (code .next) s
  | [], k, m, b, s, _, hl, K, C, H, q, F, hm => by
    have f4 := F.f4; have g1 := F.g1; have top := E.top
    simp only [List.length_nil] at hl
    uc; x1; xj c
    · exact done_ok fun u h1 h2 => q u (by rw [h1, hm]; exact K) h2 fun _ c _ => by rw [h1, hm]; exact H c
    · omega
  | o :: l, k, m, b, s, hd, hl, K, C, H, q, F, hm => by
    simp only [List.length_cons] at hl
    have hk : k < ops.length := by omega
    obtain ⟨e1, e2⟩ := List.cons.inj ((List.drop_eq_getElem_cons hk).symm.trans hd)
    have R := E.recs k hk; rw [e1] at R
    have b' : Fails W Q A P ops.length k m0 o := fun nf u F K => fail_ok E K hk F rfl fun t h1 h2 => by
      have e : bad P (o :: l) = some 0 := by simp only [bad]; rw [ite_eq_right nf]
      exact q t (by rw [h1]; exact K) (by rw [e]; exact h2) fun h => by rw [e] at h; cases h
    refine next_ok E K hk R b' (fun fits lt u B => kind_ok E T N K hk R fits lt (fun fine v hv u F' hm' => ?_) b' B) F hm
    have e : bad P (o :: l) = (bad P l).map (· + 1) := by simp only [bad]; rw [ite_eq_left fine]
    have f4 := F'.f4; have top := E.top
    uc; x1
    refine .jmp (steps_ok E T N l (k := k + 1) (b := o.next P b) e2 (by omega) ((E.out fits).kept K (Nat.le_refl _)) (C ∧ o.Clear P)
      (fun c => (H c.1).next E fine (hv c.2)) (fun t K r H' => q t K ?_ fun h c cl => ?_) ⟨F'.f1, ?_, F'.g1, F'.g2, F'.t1⟩ hm')
    · rw [e, r]; cases bad P l with
      | none => rfl
      | some i => exact Nat.add_right_comm .. |>.trans (Nat.add_assoc ..)
    · rw [e, Option.map_eq_none_iff] at h
      exact H' h ⟨c, cl o (List.mem_cons_self ..)⟩ fun x hx => cl x (List.mem_cons_of_mem _ hx)
    · dsimp only; omega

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
  refine .jmp (steps_ok E T N ops (k := 0) (b := b) rfl (by omega) (fun _ _ _ => rfl) True (fun _ => H) (fun u K r h => ⟨K, r, fun e c => h e trivial c⟩) ⟨rfl, ?_, ?_, ?_, ?_⟩ rfl)
  · dsimp only; omega
  · show A.ops + ops.length * 32 = _; omega
  · rfl
  · dsimp only [Asm.N.next, St.set, St.get, St.fl, holds, Sz.opd]
    simp only [slt128 (n := P.arenaLen) (by omega), Option.some.injEq, decide_eq_true_eq]; unfold Prog.room
    split <;> omega
#print axioms exec_ok
end Minlz.Huffman.ARM64
