import Minlz.TCB.DecodeAbi
import Minlz.Embed
import Minlz.Decode.Code
import Minlz.Omega
/-! The registers of the decoders that keep the content of the dictionary in a buffer of its own. avo has given them others than the rest, and arm64's exact
loop has yet others than its fast loop. The listing has the blocks of each loop with the names that they have in the other decoders. Here is what the code of a
decoder is by the names of either loop, which is what the proofs are about, and what it is by those of the machine, which the theorems are about. -/
namespace Minlz.Decode
open Minlz.Asm

/-! ### Renaming and back -/
theorem src_inv {f g : R → R} (h : ∀ r, g (f r) = r) (x : Src) : (x.ren f).ren g = x := by cases x <;> simp only [Src.ren, h]
theorem adr_inv {f g : R → R} (h : ∀ r, g (f r) = r) (x : Adr) : (x.ren f).ren g = x := by obtain ⟨b, x, _, _, _⟩ := x; cases x <;> simp only [Adr.ren, h]
theorem cond_inv {f g : R → R} (h : ∀ r, g (f r) = r) (x : Cond) : (x.ren f).ren g = x := by cases x <;> simp only [Cond.ren, h]
theorem ins_inv {f g : R → R} (h : ∀ r, g (f r) = r) (x : I) : (x.ren f).ren g = x := by
  have a := src_inv h; have b := adr_inv h; have c := cond_inv h
  cases x
  case avx o => cases o <;> simp only [I.ren, Z.ren, h, b]
  case neon o => cases o <;> simp only [I.ren, N.ren, h, b, c]
  case avx2 o => cases o <;> simp only [I.ren, Y.ren, h, b, c]
  all_goals simp only [I.ren, h, a, b, c]
theorem map_inv {L : Type} {f g : R → R} (h : ∀ r, g (f r) = r) (c : List (Ln L)) : (c.map (.ren f id)).map (.ren g id) = c := by
  rw [List.map_map]
  refine (List.map_congr_left fun x _ => ?_).trans (List.map_id c)
  cases x <;> simp only [Function.comp, Ln.ren, ins_inv h, cond_inv h, id]

/-! ### The loops -/
def turn : Ren := ⟨back, forth, by ren_ok⟩
theorem back_forth : ∀ r, back (forth r) = r := by ren_ok
theorem both {l : Lab} (h : l.loop = .both) : l = .corrupt := by cases l <;> first | rfl | cases h
theorem code_back (k : Kind) (a : Arch) (h : k.turns a = true) (l : Lab) : (code .exact k a l).map (.ren back id) = code .fast k a l := by
  unfold code; rw [h]
  split
  · next e _ => cases e
  · next e => rw [e]; exact map_inv back_forth _
  · next n1 n2 =>
    cases e : l.loop
    · exact absurd e (n2 rfl)
    · rfl
    · obtain rfl := both e; cases a <;> rfl
/-- What the exact loop does by its own names, it does by those of the fast loop. -/
theorem Run.enter_exact {k : Kind} {a : Arch} {W : World} {P : St → Prop} {l : Lab} {s : St}
    (h : k.turns a = false → Run (code .exact k a) W P (code .exact k a l) s) (h' : k.turns a = true → Run (code .exact k a) W P (code .exact k a l) (s.ren back))
    (hp : ∀ u, P (u.ren back) → P u) : Run (code .fast k a) W P (code .fast k a l) s := by
  cases e : k.turns a
  · have : code .fast k a = code .exact k a := by
      funext l; unfold code; rw [e]; cases l.loop <;> rfl
    rw [this]; exact h e
  · have m := (Run.moved turn (h' e) s rfl).mono hp
    rwa [show (fun l => (code .exact k a l).map (.ren turn.to id)) = code .fast k a from funext (code_back k a e),
      show (code .exact k a l).map (.ren turn.to id) = code .fast k a l from code_back k a e l] at m

/-! ### The machine -/
/-- Whether a line stays in the blocks that `p` names. -/
def stays {L : Type} (p : L → Bool) : Ln L → Bool | .jmp l | .jcc _ l => p l | _ => true
/-- If no block that `p` names goes to another, the others can be left out. -/
theorem Run.only {L : Type} {code : L → List (Ln L)} {W : World} {P : St → Prop} (p : L → Bool) (h : ∀ l, p l = true → (code l).all (stays p) = true) {c s}
    (r : Run code W P c s) (hc : c.all (stays p) = true) : Run (fun l => bif p l then code l else []) W P c s := by
  have go : ∀ {l s}, p l = true → Run (fun l => bif p l then code l else []) W P (code l) s → Run (fun l => bif p l then code l else []) W P (bif p l then code l else []) s :=
    fun e r => by rw [e]; exact r
  induction r with
  | ret q => exact .ret q
  | i o _ ih => exact .i o (ih (by simpa [stays] using hc))
  | jmp _ ih => have e := ((Bool.and_eq_true _ _).mp hc).1; exact .jmp (go e (ih (h _ e)))
  | taken o _ ih => have e := ((Bool.and_eq_true _ _).mp hc).1; exact .taken o (go e (ih (h _ e)))
  | not o _ ih => exact .not o (ih ((Bool.and_eq_true _ _).mp hc).2)
theorem has_closed (a : Arch) (l : Lab) : ∀ d b r : Bool, Kind.has ⟨d, b, r⟩ l = true →
    ((code .fast ⟨d, b, r⟩ a l).map (.ren (Kind.regs ⟨d, b, r⟩ a).to id)).all (stays (Kind.has ⟨d, b, r⟩)) = true := by
  cases a <;> cases l <;> decide +kernel
theorem Run.real {k : Kind} {a : Arch} {W : World} {P : St → Prop} {l : Lab} {s : St} (hl : k.has l = true) (h : Run (code .fast k a) W P (code .fast k a l) (s.ren (k.regs a).to))
    (hp : ∀ (ρ : R → R) u, P (u.ren ρ) → P u) : Run (real k a) W P (real k a l) s := by
  have C := fun l => has_closed a l k.dict k.booked k.rel
  have r := Run.only k.has C ((Run.moved (k.regs a) h s rfl).mono (hp _)) (C l hl)
  unfold Decode.real; rw [hl]; exact r
end Minlz.Decode
