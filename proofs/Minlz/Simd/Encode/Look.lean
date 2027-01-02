import Minlz.Encode.Cost
import Minlz.Simd.Encode.Fits
/-! Whether an entry of the phrase book fits at a position. Whether it saves something only decides which way an encoder goes, and both ways are right. -/
namespace Minlz.SimdEnc
open Minlz.Asm
open Minlz.Simd (Streams Match)
open Minlz.Encode (at')
set_option maxHeartbeats 8000000
-- One proof at a time: together they need more than 4 GB of memory.
set_option Elab.async false
variable {l : L} {v : V} {a : Arch} {W : World} {src : Bytes} {H : Nat → Byte} {w N B d : Nat} {z z0 : Streams}

/-! ### Whether one fits -/
/-- Where a level looks for one. -/
@[reducible] def P.In : L → P → Prop
  | .pfast, .search2 | .pfast, .copy2 | .pmid, .search2 | .pmid, .copy2 | .pdmid _, .search2 | .pdmid _, .copy2 | .pbetter, .post | .pbetter, .none | .pdbetter _, .post | .pdbetter _, .none => False
  | l, _ => l.book = true
theorem Phrase.at {p : P} (h : P.In l p) : Emb2 (Encode.Phrase.code l.dir l.text (Phrase.sh l p) a) (SimdEnc.code l v a) (Phrase.to l p) (Phrase.ren l p a) Encode.Phrase.ends := by
  cases l <;> cases p <;> first | exact h.elim | (cases h; done) | (cases v <;> cases a <;> emb2)
theorem Cost.at {p : P} (h : P.In l p) : Emb (Encode.Cost.code (Cost.sh l p) a) (SimdEnc.code l v a) (Cost.to l p) (Cost.ren l p a) .exit := by
  cases l <;> cases p <;> first | exact h.elim | (cases h; done) | (cases v <;> cases a <;> emb)
/-- Where the encoder goes on. -/
@[reducible] def P.to : P → SimdEnc.Lab | .search => .looked_search | .search2 => .looked_search2 | .copy => .looked_copy | .copy2 => .looked_copy2 | .post => .looked_post | .none => .looked_none
/-- The register with the position, and the one with the number that the table has, before and after. -/
@[reducible] def P.pos : P → R | .copy | .copy2 | .post => .cx | _ => .bx
@[reducible] def P.raw (l : L) : P → R | .copy | .copy2 => if l.top then .r11 else .r8 | .post => .r8 | _ => if l.top then .cx else .r9
@[reducible] def P.num (l : L) : P → R | .search => if l.top then .cx else .bx | .copy => if l.top then .r11 else .cx | .copy2 | .post => .cx | _ => .bx
/-- The register with its length. -/
@[reducible] def P.len (l : L) : P → R | .copy | .copy2 => if l.top then .r8 else .r11 | .none => .r8 | _ => .r11
/-- What the comparison leaves alone, which depends on where it is. -/
@[reducible] def P.more (l : L) : P → List R
  | .search => if l.top then [.bx, .r12] else [.r8] | .search2 => [.r12] | .copy => if l.top then [.bx, .cx, .r12] else [.bx] | .copy2 => [.bx, .r12] | .post => [.bx] | .none => []
@[reducible] def looks : List R := [.ax, .dx, .f0, .f1, .f2, .f3, .f4, .g 0, .g 1, .g 2, .g 3, .g 4, .g 5, .g 6, .g 10, .g 12, .g 13, .g 14, .g 15, .g 17, .g 19]
/-- The slots that the comparison leaves alone. -/
@[reducible] def kept : Arch → List (Fin 26) | .amd64 => [14, 15, 16, 17, 18, 19] | .arm64 => [12, 14, 15, 16, 17, 18, 19]
theorem look_same {p : P} (h : P.In l p) {s u : St} (k : Same ((Encode.Phrase.keep (Phrase.sh l p) a).map (Phrase.ren l p a).to) s u)
    (sl : ∀ n, (a = .amd64 → n ≠ 12) → u.get ((Phrase.ren l p a).to (.g n)) = s.get ((Phrase.ren l p a).to (.g n))) : Same (.g 7 :: .g 8 :: .g 16 :: (P.more l p ++ looks)) s u := by
  have q := k.append (Same.slots (ρ := (Phrase.ren l p a).to) (ns := kept a) fun n hn => sl n fun e => by subst e; rintro rfl; simp [kept] at hn)
  rcases l with _ | _ | _ | _ | _ | _ | _ | _ | zz | zz <;> cases p <;> first | exact h.elim | (cases h; done) | ((try cases zz) <;> cases a <;> exact q.sub)
theorem cost_same {p : P} (h : P.In l p) {s u : St} (k : Same ((Encode.Cost.keep (Cost.sh l p) a).map (Cost.ren l p a).to) s u) (sl : Slots (Cost.ren l p a).to s u) :
    Same (P.len l p :: .g 7 :: .g 8 :: .g 16 :: (P.more l p ++ looks)) s u := by
  have q := k.append (Same.slots (ρ := (Cost.ren l p a).to) (ns := [14, 15, 16, 17, 18, 19]) fun n _ => sl n)
  rcases l with _ | _ | _ | _ | _ | _ | _ | _ | zz | zz <;> cases p <;> first | exact h.elim | (cases h; done) | ((try cases zz) <;> cases a <;> exact q.sub)
end Minlz.SimdEnc
