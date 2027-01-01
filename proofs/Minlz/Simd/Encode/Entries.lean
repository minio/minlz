import Minlz.Simd.Encode.Frame
import Minlz.Simd.Encode.Tables
/-! What an encoder knows of the phrase book and of an entry, and the instructions around one. -/
namespace Minlz.SimdEnc
open Minlz.Asm
open Minlz.Simd (Streams Match)
open Minlz.Encode (at')
set_option maxHeartbeats 4000000
variable {l : L} {v : V} {a : Arch} {W : World} {src : Bytes} {H : Nat → Byte} {w N B d : Nat} {z z0 : Streams}

/-- What is known of the phrase book, if there is one. -/
structure Booked (l : L) (v : V) (W : World) : Prop where
  pts : ∀ t ∈ l.pts v, Encode.Pt W t.1 t.2
  book : ∀ m, W.given m → Encode.Book W m W.book (W.args l.dir) (W.args l.text)
  /-- A token cannot have the number 65535. -/
  last : W.book 65535 = []
/-- A token can have the number of an entry that is not empty. -/
theorem entry_lt (gv : Booked l v W) {x q n : Nat} (e : Encode.Ent src W.book x q n) : q < 65535 := by
  have a := e.len; have b := e.num; have c := e.six
  rcases Nat.lt_or_ge q 65535 with h | h
  · exact h
  · have h' : q = 65535 := by omega
    rw [h', gv.last] at a; rw [← a] at c; exact absurd c (by decide)
theorem _root_.Minlz.Encode.Found.simd {m : Nat → Byte} {K : Nat → List Byte} {x q n : Nat} (E : Env W src H w N) (M : Mm W src H w N m B z) (f : Encode.Found W m K x q n) : Encode.Ent src K x q n := by
  have h := f.fit; have l := E.len
  have hn : x + n ≤ src.length := by omega
  refine ⟨f.num, f.len, f.six, hn, List.ext_getElem (by rw [List.length_take, List.length_drop, f.len]; omega) fun j h1 h2 => ?_⟩
  have h3 : x + j < src.length := by rw [f.len] at h2; omega
  have a := f.eq j h2
  rw [Nat.add_assoc, M.src _ h3] at a
  rw [List.getElem_take, List.getElem_drop, ← a]
  simp [Minlz.Encode.at', List.getD_eq_getElem?_getD, h3]
/-- What the slots say of an entry for position `x`: there is none, or it is one that fits. -/
def Fine (W : World) (src : Bytes) (x : Nat) (s : St) : Prop := s.g 8 = 0 ∨ Encode.Ent src W.book x (s.g 7) (s.g 8)

section
variable {Lab : Type} {code : Lab → List (Ln Lab)} {Q : St → Prop} {c : List (Ln Lab)} {s : St}
/-- What two numbers differ in is only compared with 0. -/
theorem _root_.Minlz.Asm.Run.xorm_any {d : R} {a : Adr} (h : Rd W (s.ea a) 8) (g : ∀ v z, Run code W Q c ((s.set d v).fl (some z) none)) : Run code W Q (.i (.xorm d a) :: c) s := .i h (g _ _)
end
set_option hygiene false in
/-- One instruction of the code around an entry: `E` is its `Env`, and `M` the `Mm`. -/
macro "xw1" : tactic => `(tactic| (first
  | pl
  | (refine Run.xorm_any ?_ ?_; (run_ok; (try gs); nw; exact .inr (.inl (by omega))); intro v _; ds)
  | xq1
  | y1) <;> try gs)
macro "xw" : tactic => `(tactic| repeat xw1)
end Minlz.SimdEnc
