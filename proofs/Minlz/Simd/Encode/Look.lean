import Minlz.Simd.Encode.Book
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
theorem look_same {p : P} (h : P.In l p) {s u : St} (k : Same ((Encode.Phrase.keep (Phrase.sh l p) a).map (Phrase.ren l p a).to) s u)
    (sl : ∀ n, (a = .amd64 → n ≠ 12) → u.get ((Phrase.ren l p a).to (.g n)) = s.get ((Phrase.ren l p a).to (.g n))) : Same (.g 7 :: .g 8 :: .g 16 :: (P.more l p ++ looks)) s u := by
  have s12 := sl 12; have s14 := sl 14 (by intro _; decide); have s15 := sl 15 (by intro _; decide); have s16 := sl 16 (by intro _; decide); have s17 := sl 17 (by intro _; decide); have s18 := sl 18 (by intro _; decide)
  have s19 := sl 19 (by intro _; decide)
  clear sl
  cases l <;> cases p <;> first
  | exact h.elim
  | (cases h; done)
  | (cases a
     · clear s12
       simp only [Same, List.map, List.cons_append, List.nil_append, List.append, P.more, Phrase.ren, Phrase.sh, St.get, and_true, reduceIte, Bool.false_eq_true] at k s14 s15 s16 s17 s18 s19 ⊢; simp only [k, s14, s15, s16, s17, s18, s19, and_self]
     · replace s12 := s12 (fun e => nomatch e)
       simp only [Same, List.map, List.cons_append, List.nil_append, List.append, P.more, Phrase.ren, Phrase.sh, St.get, and_true, reduceIte, Bool.false_eq_true] at k s12 s14 s15 s16 s17 s18 s19 ⊢; simp only [k, s12, s14, s15, s16, s17, s18, s19, and_self])
theorem cost_same {p : P} (h : P.In l p) {s u : St} (k : Same ((Encode.Cost.keep (Cost.sh l p) a).map (Cost.ren l p a).to) s u) (sl : Slots (Cost.ren l p a).to s u) :
    Same (P.len l p :: .g 7 :: .g 8 :: .g 16 :: (P.more l p ++ looks)) s u := by
  have s14 := sl 14; have s15 := sl 15; have s16 := sl 16; have s17 := sl 17; have s18 := sl 18; have s19 := sl 19
  clear sl
  cases l <;> cases p <;> first
  | exact h.elim
  | (cases h; done)
  | (cases a <;> (simp only [Same, List.map, List.cons_append, List.nil_append, List.append, P.more, P.len, Cost.ren, Cost.sh, St.get, and_true, reduceIte, Bool.false_eq_true] at k s14 s15 s16 s17 s18 s19 ⊢; simp only [k, s14, s15, s16, s17, s18, s19, and_self]))
end Minlz.SimdEnc
