import Minlz.Simd.Encode.LoadPlain
import Minlz.Simd.Encode.LoadBook
/-! The first block of an encoder of SIMD blocks, whole. -/
namespace Minlz.SimdEnc
open Minlz.Asm
open Minlz.Simd (Streams)
open Minlz.Encode (at' Lookup clz_log2)
set_option maxHeartbeats 8000000
variable {l : L} {v : V} {a : Arch} {W : World} {src : Bytes} {H : Nat → Byte} {w N B : Nat} {z : Streams}

/-- `Same`, and the slot for the shift, where a slot has been written. -/
macro "sg" : tactic => `(tactic| ((try simp only [Same, St.get, and_true]); (try dsimp only); (try gs); first | done | omega | trivial))
set_option hygiene false in
/-- `w1`, where `hz` is what `clz_log2` says of the length of a dictionary's tables. -/
macro "wz" : tactic => `(tactic| repeat (w1; try simp only [hz, ↓reduceIte]))
set_option hygiene false in
/-- The search begins at `max pos 1`. -/
macro "rest" : tactic => `(tactic|
  (xi c1
   · exact done_ok E _ (J _ (by sg) (by rfl) (fun _ => by sg)).1 (J _ (by sg) (by rfl) (fun _ => by sg)).2
   wz
   refine .jmp (g.search _ B z ⟨I _ (by sg) rfl (by intro _; sg) (fun _ => by sg), ?_, ⟨by om, by om, by om, by om⟩, ?_⟩ (by om))
   · first | (dsimp only [Tabs, second]; exact ⟨a4, congrArg (· + _) a4⟩) | exact ⟨a4, by have zt := (Z.fit ‹Z›).2.2.2; dsimp only [second]; omega⟩ | exact a4
   · dsimp only; exact (congrArg (Asm.le t.m · 8) (by omega)).trans (M.le (by omega))))
set_option hygiene false in
/-- It looks right behind a match first, if the last call says so. -/
macro "behind" : tactic => `(tactic|
  (xj c0
   · rw [a1] at c0
     have site := site rfl c0
     exact g.behind trivial _ B z ⟨I _ (by sg) rfl (by intro _; sg) (fun _ => by sg), by om, by om⟩ (by om)))
/-- The first block, for all of them. -/
theorem entry_ok (E : Env W src H (ew l v) (size l v)) (s : St) (G : Given l v W src H (ew l v) (size l v) s.m B z)
    (go : ∀ d, Goes l v a W src H z d) : Run (code l v a) W (Post l W src H (ew l v) (size l v) z) (code l v a .entry) s := by
  suffices ∀ t, Core W src H (ew l v) (size l v) B z t → t.m = s.m → t.bx = z.pos → (l.book = true → t.g 6 = Asm.le H 295056 8) →
      Run (code l v a) W (Post l W src H (ew l v) (size l v) z) ((code l v a .entry).drop (loads l a)) t by
    rw [← List.take_append_drop (loads l a) (code l v a .entry)]
    cases hb : l.book
    · refine load_ok (l := l) (v := v) (by
        cases l <;> first | (cases hb; done) | (cases v <;> cases a <;> first
        | exact .inl rfl
        | exact .inr (.inl rfl)
        | exact .inr (.inr (.inl rfl))
        | exact .inr (.inr (.inr (.inl ⟨_, rfl⟩)))
        | exact .inr (.inr (.inr (.inr (.inl ⟨_, rfl⟩))))
        | exact .inr (.inr (.inr (.inr (.inr (.inl ⟨_, rfl⟩)))))
        | exact .inr (.inr (.inr (.inr (.inr (.inr ⟨_, rfl⟩))))))) E s G fun t C hm bx => this t C hm bx fun e => nomatch hb.symm.trans e
    · refine load_book (l := l) (v := v) (by
        cases l <;> first | (cases hb; done) | (cases v <;> cases a <;> first
        | exact .inl rfl
        | exact .inr (.inl rfl)
        | exact .inr (.inr (.inl rfl))
        | exact .inr (.inr (.inr (.inl rfl)))
        | exact .inr (.inr (.inr (.inr rfl))))) hb E s G fun t C hm bx c => this t C hm bx fun _ => c
  intro t C hm bx cnt
  have g := go 0
  have site := G.site; have tab := G.tab; have lt := G.lt; have M := C.mm; have T := G.books; have s0 := G.s0; have bk := G.bk
  rw [← hm] at site
  have dx := C.dx; have ax := C.ax; have a1 := E.args.1; have a4 := E.args.2.2.2; have e1 := E.small; have e2 := E.big; have e4 := E.len; have e5 := E.st; have ⟨_, _, _, _⟩ := E.top; have e7 := E.tab
  have hp := C.room.pos
  have I : ∀ u, Same [.ax, .dx, .f1, .f0, .f2, .f3, .f4, .g 0, .g 1, .g 2, .g 3, .g 4, .g 5] t u → u.m = t.m → (l.books ≠ [] → u.g l.shift = 64 - Nat.log2 (W.args l.blen)) → (l.book = true → u.g 6 = t.g 6) → Walk l v W src H z z B u :=
    fun u h1 h2 h3 h4 => ⟨C.free h1 h2, .rfl fun b => ⟨(h4 b).trans (cnt b), (bk b).2.1⟩, lt, fun b => (bk b).1, Books.of T h3, s0⟩
  have J : ∀ u, Same [.ax, .dx, .f1, .f0, .f2, .f3, .f4, .g 0, .g 1, .g 2, .g 3, .g 4, .g 5] t u → u.m = t.m → (l.book = true → u.g 6 = t.g 6) → Core W src H (ew l v) (size l v) B z u ∧ Since l W src H z z (u.g 6) :=
    fun u h1 h2 h4 => ⟨C.free h1 h2, .rfl fun b => ⟨(h4 b).trans (cnt b), (bk b).2.1⟩⟩
  clear G hm C cnt bk
  have dicts : ∀ zz : Z, l = .dmid zz ∨ l = .dbetter zz ∨ l = .pdmid zz ∨ l = .pdbetter zz → 1 ≤ W.args l.blen ∧ W.args l.blen ≤ 4294967296 ∧ Nat.log2 (W.args l.blen) ≤ 32 ∧ (clz (W.args l.blen) ^^^ 63 = Nat.log2 (W.args l.blen)) := fun zz h => by
    have ⟨n1, n2, n3⟩ : 1 ≤ W.args l.blen ∧ Nat.log2 (W.args l.blen) ≤ 32 ∧ W.args l.blen ≤ 4294967296 := by
      rcases h with rfl | rfl | rfl | rfl <;> exact (T _ (List.mem_cons_self ..)).log
    exact ⟨n1, n3, n2, clz_log2 n1 n3⟩
  cases l
  case better => cases v <;> cases a <;> dsimp only [ew, size] at E M e7 <;> (uc; wz; rest)
  case pbetter => cases v <;> cases a <;> dsimp only [ew, size] at E M e7 <;> (uc; wz; rest)
  case dbetter zz | pdbetter zz =>
    have ⟨n1, n3, n2, hz⟩ := dicts zz (by simp)
    dsimp only [L.blen] at n1 n2 n3 hz I
    cases a <;> dsimp only [ew, size] at E M e7 <;> (uc; wz; rest)
  case dmid zz | pdmid zz =>
    have ⟨n1, n3, n2, hz⟩ := dicts zz (by simp)
    dsimp only [L.blen] at n1 n2 n3 hz I
    cases a <;> dsimp only [ew, size] at E M e7 <;> (uc; wz; behind; wz; rest)
  all_goals cases v <;> cases a <;> dsimp only [ew, size] at E M e7 <;> (uc; wz; behind; wz; rest)
end Minlz.SimdEnc
