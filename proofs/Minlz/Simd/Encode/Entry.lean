import Minlz.Simd.Encode.Walk
/-! The first block of an encoder of SIMD blocks: from the fields of the struct into registers. -/
namespace Minlz.SimdEnc
open Minlz.Asm
open Minlz.Simd (Streams)
open Minlz.Encode (at' Lookup clz_log2)
set_option maxHeartbeats 8000000
variable {l : L} {v : V} {a : Arch} {W : World} {src : Bytes} {H : Nat → Byte} {w N B : Nat} {z : Streams}

/-- What memory has when a call begins. -/
structure Given (l : L) (W : World) (src : Bytes) (H : Nat → Byte) (w N : Nat) (m : Nat → Byte) (B : Nat) (z : Streams) : Prop where
  held : Held W m z
  mm : Mm W src H w N m B z
  room : Room W src z
  acc : z.nacc < 32 ∧ z.acc < 2 ^ z.nacc
  rep : 0 < z.rep ∧ z.rep ≤ max z.pos 1
  lt : z.nTok < 32768
  /-- 1 if it is to look right behind a match first. The highest level does not read it. -/
  site : l.top = false → Asm.le m (W.lo + 295024) 8 = 1 → 2 ≤ z.pos
  tab : B ≤ max z.pos 1
  /-- The tables of a dictionary have as many entries as the argument behind them says, a power of 2, and its content is before all this. -/
  books : ∀ t ∈ l.books, Lookup W t l.blen
  s0 : W.s0 ≤ z.pos

/-- What the loop knows of such tables, once `g` is the shift. -/
theorem Books.of {W : World} {n g : Nat} : ∀ {ts : List Nat}, (∀ t ∈ ts, Lookup W t n) → (ts ≠ [] → g = 64 - Nat.log2 (W.args n)) → ∃ K, Books W ts g K
  | [], _, _ => ⟨W64, fun h hh => Nat.lt_of_le_of_lt (Nat.div_le_self _ _) hh, fun _ h => absurd h (List.not_mem_nil)⟩
  | t :: ts, T, hg => by
    obtain ⟨k, k1, k2, e, _, _⟩ := T t (List.mem_cons_self ..)
    have hg := hg (List.cons_ne_nil _ _)
    rw [e, Nat.log2_two_pow] at hg
    refine ⟨2 ^ k, fun x hx => Nat.div_lt_of_lt_mul (Nat.lt_of_lt_of_eq hx ?_), fun u hu => ?_⟩
    · rw [← Nat.pow_add, show g % 64 + k = 64 by omega]
    · obtain ⟨j, _, _, e', hT, hR⟩ := T u hu
      rw [← e, e']; exact ⟨hT, fun i hi => (hR i hi).1⟩

section
variable {Lab : Type} {code : Lab → List (Ln Lab)} {Q : St → Prop} {cs : List (Ln Lab)} {s : St} {d n : R}
/-- A subtraction that may go below 0. -/
theorem _root_.Minlz.Asm.Run.subw {k : Nat} (h : s.get n < W64) (h' : k < W64) (g : ∀ v, (v + k = s.get n ∨ (s.get n < k ∧ v + k = s.get n + W64)) → Run code W Q cs ((s.set d v).fl none none)) :
    Run code W Q (.i (.sub d n (.i k)) :: cs) s := .i trivial (g _ (by dsimp only [St.src]; omega))
theorem _root_.Minlz.Asm.Run.leaw {k : Nat} (h : s.get n < W64) (h' : k < W64) (g : ∀ v, (v + k = s.get n ∨ (s.get n < k ∧ v + k = s.get n + W64)) → Run code W Q cs (s.set d v)) :
    Run code W Q (.i (.lea .q d ⟨n, none, 0, k, .x1⟩) :: cs) s := .i trivial (g _ (by dsimp only [Sz.opd, St.ea, St.idx, Sc.mul]; omega))
end
macro "w1" : tactic => `(tactic| first
  | ((first | refine Run.subw ?_ ?_ fun v hv => ?_ | refine Run.leaw ?_ ?_ fun v hv => ?_)
     · (dsimp only [St.get]; (try gs); omega)
     · decide
     dsimp only [St.get] at hv; (try simp only [Fin.isValue, Fin.reduceEq, reduceIte] at hv)
     dsimp only [St.set, St.get, St.fl]; (try gs))
  | (refine Run.sel rfl ?_; intro v hv; dsimp only [St.set, St.get]; (try gs)
     simp only [Bool.not_eq_true', Bool.not_eq_false', decide_eq_true_eq, decide_eq_false_iff_not, Sz.opd, St.get] at hv)
  | y1)
macro "ws" : tactic => `(tactic| repeat w1)

set_option hygiene false in
/-- What the arguments and the fields are. -/
macro "fields" : tactic => `(tactic| try simp only [a1, a2, a3, a4, h1, h2, h3, h4, h5, h6, h7, h8, h9, h10, h10', hp])
set_option hygiene false in
/-- `ws` with the fields. The arguments come first, or no address would become simpler. -/
macro "en" : tactic => `(tactic| (y1; y1; fields; repeat (w1; fields)))
/-- How many instructions load the fields. -/
@[reducible] def loads : Arch → Nat | .amd64 => 32 | .arm64 => 28
/-- The instructions that load the fields. The encoders have seven forms of them, without jumps, so what is behind them, `c'`, does not matter. -/
theorem load_ok {code' : Lab → List (Ln Lab)} {Q : St → Prop} {c c' : List (Ln Lab)}
    (hc : c = (code .fast .w4 .amd64 .entry).take 32 ∨ c = (code .fast .w4 .arm64 .entry).take 28 ∨ c = (code .mid .w4 .arm64 .entry).take 28 ∨
      (∃ z, c = (code (.dmid z) .w4 .amd64 .entry).take 32) ∨ (∃ z, c = (code (.dmid z) .w4 .arm64 .entry).take 28) ∨ (∃ z, c = (code (.dbetter z) .w4 .amd64 .entry).take 32) ∨
      ∃ z, c = (code (.dbetter z) .w4 .arm64 .entry).take 28)
    (E : Env W src H w N) (s : St) (G : Given l W src H w N s.m B z) (k : ∀ t, Core W src H w N B z t → t.m = s.m → t.bx = z.pos → Run code' W Q c' t) : Run code' W Q (c ++ c') s := by
  obtain ⟨⟨h1, h2, h3, h4, h5, h6, h7, h8, h9, h10⟩, M, room, acc, rep, lt, site, tab, _, _⟩ := G
  have ⟨r1, r2, r3, r4, r5, r6, r7⟩ := room
  have ⟨a1, a2, a3, a4⟩ := E.args
  have e1 := E.small; have e2 := E.big; have e3 := E.lits; have e4 := E.len; have e5 := E.st; have ⟨_, _, _, _⟩ := E.top; have e7 := E.tab
  have hp : Asm.le s.m (W.lo + 80) 8 = W.xlo := by rw [← E.ptr]; exact Asm.le_congr fun j hj => M.hdr (80 + j) (by omega) (by omega) ▸ by rw [Nat.add_assoc]
  have a31 : z.acc < 2147483648 := by
    have := Nat.pow_le_pow_right (show 2 > 0 by decide) (show z.nacc ≤ 31 by omega); simp only [Nat.reducePow] at this; omega
  have core : ∀ t : St, t.m = s.m → t.ax = W.slo → t.dx = src.length - 8 → (t.f0 + 32 = src.length ∨ (src.length < 32 ∧ t.f0 + 32 = src.length + W64)) → t.f1 = z.pos →
      ((t.f2 + z.rep) % W64 = W.slo + 1 ∧ t.f2 < W64) → t.f3 = z.nTok → t.f4 = W.lo + 32873 + z.nLL → t.g 0 = W.lo + 65641 + z.nSym → t.g 1 = W.lo + 163945 + z.nRaw → t.g 2 = W.xlo + z.nLits →
      t.g 3 = z.nacc → t.g 4 = Mtch.bit z.overlap → t.g 5 = z.acc → Core W src H w N B z t :=
    fun t t1 t2 t3 t4 t5 t6 t7 t8 t9 t10 t11 t12 t13 t14 => ⟨by rw [t1]; exact M, ⟨t7, t8, t9, t10, t11, t12, t14⟩, room, acc, t13, t2, t3, t4, t5, t6, rep⟩
  -- `nw` leaves this address as it is.
  have h10' : Asm.le s.m (((W.lo + 0 + 104 : Nat) - (0 : Nat) : Int) % 18446744073709551616).toNat 1 = Mtch.bit z.overlap := by
    rw [show (((W.lo + 0 + 104 : Nat) - (0 : Nat) : Int) % 18446744073709551616).toNat = W.lo + 104 by omega]; exact h10
  clear M site tab lt
  rcases hc with rfl | rfl | rfl | ⟨_, rfl⟩ | ⟨_, rfl⟩ | ⟨_, rfl⟩ | ⟨_, rfl⟩ <;>
  · conv => arg 4; arg 1; arg 2; whnf
    simp only [List.take_succ_cons, List.take_zero, List.cons_append, List.nil_append]
    en
    exact k _ (core _ rfl (by gm) (by gm) (by gm) (by gm) (by gm) (by gm) (by gm) (by gm) (by gm) (by gm) (by gm) (by gm) (by gm)) rfl rfl
/-- `Same`, and the slot for the shift, where a slot has been written. -/
macro "sg" : tactic => `(tactic| ((try simp only [Same, St.get, and_true]); (try dsimp only); (try gs); first | done | omega | trivial))
set_option hygiene false in
/-- `w1`, where `hz` is what `clz_log2` says of the length of a dictionary's tables. -/
macro "wz" : tactic => `(tactic| repeat (w1; try simp only [hz, ↓reduceIte]))
set_option hygiene false in
/-- The search begins at `max pos 1`. -/
macro "rest" : tactic => `(tactic|
  (xi c1
   · exact done_ok E _ (J _ (by sg) rfl) .rfl
   wz
   refine .jmp (g.search _ B z ⟨I _ (by sg) rfl (by intro _; sg), ?_, ⟨by om, by om, by om, by om⟩, ?_⟩ (by om))
   · first | (dsimp only [Tabs, second]; exact ⟨a4, congrArg (· + _) a4⟩) | exact ⟨a4, by have zt := (Z.fit ‹Z›).2.2.2; dsimp only [second]; omega⟩ | exact a4
   · dsimp only; exact (congrArg (Asm.le t.m · 8) (by omega)).trans (M.le (by omega))))
set_option hygiene false in
/-- It looks right behind a match first, if the last call says so. -/
macro "behind" : tactic => `(tactic|
  (xj c0
   · rw [a1] at c0
     have site := site rfl c0
     exact g.behind trivial _ B z ⟨I _ (by sg) rfl (by intro _; sg), by om, by om⟩ (by om)))
/-- The first block, for all of them. -/
theorem entry_ok (E : Env W src H (ew l v) (size l v)) (s : St) (G : Given l W src H (ew l v) (size l v) s.m B z)
    (go : ∀ d, Goes l v a W src H z d) : Run (code l v a) W (Post W src H (ew l v) (size l v) z) (code l v a .entry) s := by
  rw [← List.take_append_drop (loads a) (code l v a .entry)]
  refine load_ok (l := l) (by
    cases l <;> cases v <;> cases a <;> first
    | exact .inl rfl
    | exact .inr (.inl rfl)
    | exact .inr (.inr (.inl rfl))
    | exact .inr (.inr (.inr (.inl ⟨_, rfl⟩)))
    | exact .inr (.inr (.inr (.inr (.inl ⟨_, rfl⟩))))
    | exact .inr (.inr (.inr (.inr (.inr (.inl ⟨_, rfl⟩)))))
    | exact .inr (.inr (.inr (.inr (.inr (.inr ⟨_, rfl⟩)))))) E s G fun t C hm bx => ?_
  have g := go 0
  have site := G.site; have tab := G.tab; have lt := G.lt; have M := C.mm; have T := G.books; have s0 := G.s0
  rw [← hm] at site
  have dx := C.dx; have ax := C.ax; have a1 := E.args.1; have a4 := E.args.2.2.2; have e1 := E.small; have e2 := E.big; have e4 := E.len; have e5 := E.st; have ⟨_, _, _, _⟩ := E.top; have e7 := E.tab
  have hp := C.room.pos
  have I : ∀ u, Same [.ax, .dx, .f1, .f0, .f2, .f3, .f4, .g 0, .g 1, .g 2, .g 3, .g 4, .g 5] t u → u.m = t.m → (l.books ≠ [] → u.g 6 = 64 - Nat.log2 (W.args l.blen)) → Walk l v W src H z z B u :=
    fun u h1 h2 h3 => ⟨C.free h1 h2, .rfl, lt, Books.of T h3, s0⟩
  have J : ∀ u, Same [.ax, .dx, .f1, .f0, .f2, .f3, .f4, .g 0, .g 1, .g 2, .g 3, .g 4, .g 5] t u → u.m = t.m → Core W src H (ew l v) (size l v) B z u := fun u h1 h2 => C.free h1 h2
  clear G hm C
  cases l
  case better => cases v <;> cases a <;> dsimp only [ew, size] at E M e7 <;> (uc; wz; rest)
  case dbetter zz =>
    have ⟨n1, n2, n3⟩ := (T 7 (List.mem_cons_self ..)).log
    have hz := clz_log2 n1 n3
    dsimp only [L.blen] at n1 n2 n3 hz I
    cases a <;> dsimp only [ew, size] at E M e7 <;> (uc; wz; rest)
  case dmid zz =>
    have ⟨n1, n2, n3⟩ := (T 5 (List.mem_cons_self ..)).log
    have hz := clz_log2 n1 n3
    dsimp only [L.blen] at n1 n2 n3 hz I
    cases a <;> dsimp only [ew, size] at E M e7 <;> (uc; wz; behind; wz; rest)
  all_goals cases v <;> cases a <;> dsimp only [ew, size] at E M e7 <;> (uc; wz; behind; wz; rest)
end Minlz.SimdEnc
