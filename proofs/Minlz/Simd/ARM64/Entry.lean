import Minlz.Simd.ARM64.Fit
import Minlz.Simd.ARM64.Head
/-! The NEON loops that find out themselves whether there is room: the checks at the entry. -/
namespace Minlz.Simd.ARM64
open Minlz.Asm Minlz.Simd.Run
-- Lean's own `omega`, which takes less time for the goals here.
attribute [-tactic] Minlz.Near.omega
set_option maxHeartbeats 1000000
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {L : Lens} {C n k0 : Nat} {m0 : Nat → Byte} {f d : Bool}

/-- What all loops check first: that the streams have as many bytes as the counts say, and the literals before the start. -/
def checkI : List (Ln Lab) := [.i (.arg .f2 (.p 6)), .i (.arg .r9 (.p 8)), .i (.ld 8 .r15 ⟨.f2, none, 224, 0, .x1⟩), .i (.cmp .q .r15 (.i 15)), .jcc .ne .refuse, .i (.ld 8 .r8 ⟨.f2, none, 8, 0, .x1⟩),
  .i (.ld 8 .bx ⟨.f2, none, 168, 0, .x1⟩), .i (.ld 8 (.g 0) ⟨.f2, none, 176, 0, .x1⟩), .i (.ld 8 .di ⟨.f2, none, 184, 0, .x1⟩), .i (.ld 8 .r12 ⟨.f2, none, 216, 0, .x1⟩),
  .i (.ld 8 .r15 ⟨.f2, none, 16, 0, .x1⟩), .i (.add .q .t1 .r8 (.i 8)), .i (.cmp .q .t1 (.r .r15)), .jcc .gt .refuse,
  .i (.ld 8 .r15 ⟨.f2, none, 32, 0, .x1⟩), .i (.add .q .t1 .bx (.i 8)), .i (.cmp .q .t1 (.r .r15)), .jcc .gt .refuse,
  .i (.ld 8 .r15 ⟨.f2, none, 56, 0, .x1⟩), .i (.add .q .t1 (.g 0) (.i 8)), .i (.cmp .q .t1 (.r .r15)), .jcc .gt .refuse,
  .i (.ld 8 .r15 ⟨.f2, none, 80, 0, .x1⟩), .i (.add .q .t1 .di (.i 8)), .i (.cmp .q .t1 (.r .r15)), .jcc .gt .refuse,
  .i (.ld 8 .r15 ⟨.f2, none, 104, 0, .x1⟩), .i (.shr .q .t1 .r12 3), .i (.add .q .t1 .t1 (.i 8)), .i (.cmp .q .t1 (.r .r15)), .jcc .gt .refuse,
  .i (.ld 8 .cx ⟨.r9, none, 8, 0, .x1⟩), .i (.arg .r15 (.p 4)), .i (.cmp .q .cx (.r .r15)), .jcc .a .refuse]
/-- How many bytes and literals the operations have, and how long the output is already. -/
def sumI : List (Ln Lab) := [
  .i (.ld 8 (.g 1) ⟨.f2, none, 208, 0, .x1⟩), .i (.ld 8 .t2 ⟨.f2, none, 192, 0, .x1⟩), .i (.shl .q .t1 .t2 8), .i (.sub .t1 .t1 (.r .t2)), .i (.cmp .q .t1 (.r (.g 1))), .i (.csel .a .q .t1 (.g 1) .t1),
  .i (.ld 8 .t2 ⟨.f2, none, 200, 0, .x1⟩), .i (.add .q .t1 .t1 (.r .t2)), .i (.ld 8 .r10 ⟨.r9, none, 0, 0, .x1⟩), .i (.arg (.g 3) (.p 1)), .i (.cmp .q .r10 (.r (.g 3))), .jcc .a .refuse,
  .i (.sub (.g 3) (.g 3) (.i 64)), .i (.ld 8 (.g 2) ⟨.f2, none, 160, 0, .x1⟩), .i (.add .q (.g 2) (.g 2) (.r .t2)), .i (.add .q (.g 2) (.g 2) (.r (.g 1))), .i (.add .q (.g 2) (.g 2) (.r .r10)),
  .i (.mov .q .t2 (.r .t1)), .i (.ld 8 .dx ⟨.f2, none, 0, 0, .x1⟩)]
/-- And what they do then, but for what comes of an operation that is not the first one. -/
def zeroI (l : Lab) : List (Ln Lab) := [.i (.ld 8 .r11 ⟨.r9, none, 16, 0, .x1⟩), .jcc (.z .r11) .refuse, .i (.glob .si 0), .i (.mov .q .f3 (.i 0)), .i (.mov .q .f0 (.i 0)), .i (.mov .q .f1 (.i 0)), .i (.mov .q .f4 (.i 0)),
  .i (.arg (.g 1) (.p 7)), .jcc (.nz (.g 1)) l, .jmp .headdone]
theorem run_entry (f d) : code true f d .entry = checkI ++ (sumI ++ if f then .i (.cmp .q .r10 (.i 32)) :: .jcc .b .refuse :: zeroI .head else [.jcc (.z .r10) .first, .jmp .firstok]) := by
  cases f <;> cases d <;> rfl

/-- The state after the checks, but for the repeat offset and what the operations before `k0` read. -/
structure Checked (W : World) (A : Adrs) (C n : Nat) (m0 : Nat → Byte) (c : Chunk) (s : St) : Prop where
  f2 : s.f2 = C
  r9 : s.r9 = W.tlo
  dx : s.dx = A.tok
  r10 : s.r10 = le m0 W.tlo 8
  cx : s.cx = le m0 (W.tlo + 8) 8
  g3 : s.g 3 = (W.hi - W.lo + 18446744073709551552) % W64
  r8 : s.r8 = n
  bx : s.bx = (upto c n).ll
  g0 : s.g 0 = (upto c n).sym
  di : s.di = (upto c n).esc
  r12 : s.r12 = (upto c n).bit
  g2 : s.g 2 = (upto c n).len + le m0 W.tlo 8
  t2 : (upto c n).lit ≤ s.t2 ∧ s.t2 < 2305843009213693952
  m : s.m = m0

theorem csel_ok {c' : List (Ln Lab)} {Q : St → Prop} {s : St} (h1 : s.cf = some (decide (s.t1 < s.g 1))) (h2 : s.zf = some (decide (s.t1 = s.g 1)))
    (k : ∀ z, z = min s.t1 (s.g 1) → Asm.Run (code true f d) W Q c' { s with t1 := z }) : Asm.Run (code true f d) W Q (.i (.csel .a .q .t1 (.g 1) .t1) :: c') s := by
  refine .i (by simp only [ok, holds, h1, h2, Option.bind_some, Option.map_some]; exact Option.some_ne_none _) (k _ ?_)
  simp only [holds, h1, h2, Option.bind_some, Option.map_some, St.get, Sz.opd, Option.some.injEq, Bool.not_eq_true', Bool.or_eq_false_iff, decide_eq_false_iff_not]
  split <;> omega

/-- The state between the two. -/
structure Half (W : World) (C n : Nat) (m0 : Nat → Byte) (c : Chunk) (s : St) : Prop where
  f2 : s.f2 = C
  r9 : s.r9 = W.tlo
  cx : s.cx = le m0 (W.tlo + 8) 8
  r8 : s.r8 = n
  bx : s.bx = (upto c n).ll
  g0 : s.g 0 = (upto c n).sym
  di : s.di = (upto c n).esc
  r12 : s.r12 = (upto c n).bit
  m : s.m = m0

theorem check_ok {c' : List (Ln Lab)} {Q : St → Prop} (E : Run.Env W m0 A L C n k0) (counted : num m0 C 224 = 15 → Counted (A.chunk f d m0) n (num m0 C))
    (no : ∀ s : St, s.m = m0 → Asm.Run (code true f d) W Q (code true f d .refuse) s)
    (k : ∀ s, Sums (A.chunk f d m0) n (num m0 C) → Fits L (A.chunk f d m0) n → le m0 (W.tlo + 8) 8 ≤ L.lit → Half W C n m0 (A.chunk f d m0) s → Asm.Run (code true f d) W Q c' s)
    (s : St) (hm : s.m = m0) : Asm.Run (code true f d) W Q (checkI ++ c') s := by
  obtain ⟨t1, t2, t3⟩ := E.top; obtain ⟨w1, w2, w3, w4, w5, w6⟩ := E.ends; have ln := E.len; have rc := E.record; have st := E.st
  obtain ⟨b0, b1, b2, b3, b4, b5⟩ := E.size
  obtain ⟨a0, a1, a3, a4, a6, a7, a8⟩ := E.args
  subst hm
  have ld : ∀ k v, num s.m C k = v → le s.m (C + k) 8 = v := fun _ _ h => h
  simp only [checkI, List.cons_append, List.nil_append]
  x1; rw [a6]
  x1; rw [a8]
  xc ld 224 _ rfl
  x1; xj h
  · exact no _ rfl
  have S := (counted h).sums
  obtain ⟨_, s1, s2, s3, s4, s5, s6, ⟨q1, q2, q3, q4, q5, q6, q7, q8⟩⟩ := id S
  xc ld 8 _ b0
  xc ld 168 _ s1
  xc ld 176 _ s2
  xc ld 184 _ s3
  xc ld 216 _ s4
  xc ld 16 _ b1
  x1; x1; xj h1
  · exact no _ rfl
  xc ld 32 _ b2
  x1; x1; xj h2
  · exact no _ rfl
  xc ld 56 _ b3
  x1; x1; xj h3
  · exact no _ rfl
  xc ld 80 _ b4
  x1; x1; xj h4
  · exact no _ rfl
  xc ld 104 _ b5
  x1; x1; x1; xj h5
  · exact no _ rfl
  x1
  x1; rw [a4]
  x1; xj h6
  · exact no _ rfl
  try simp only [Fin.isValue, Fin.reduceEq, ite_true, ite_false] at h3
  exact k _ S ⟨by omega, by omega, by omega, by omega, by omega⟩ (by omega) ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩

theorem sum_ok {c' : List (Ln Lab)} {Q : St → Prop} {c : Chunk} (E : Run.Env W m0 A L C n k0) (S : Sums c n (num m0 C))
    (no : ∀ s : St, s.m = m0 → Asm.Run (code true f d) W Q (code true f d .refuse) s)
    (k : ∀ s, le m0 W.tlo 8 ≤ W.hi - W.lo → Checked W A C n m0 c s → Asm.Run (code true f d) W Q c' s)
    (s : St) (X : Half W C n m0 c s) : Asm.Run (code true f d) W Q (sumI ++ c') s := by
  obtain ⟨t1, t2, t3⟩ := E.top; obtain ⟨w1, w2, w3, w4, w5, w6⟩ := E.ends; have ln := E.len; have rc := E.record; have st := E.st; have dst := E.dst
  obtain ⟨c0, _⟩ := E.base; obtain ⟨a0, a1, _⟩ := E.args
  obtain ⟨x1', x2, x3, x4, x5, x6, x7, x8, x9⟩ := X
  obtain ⟨_, s1, s2, s3, s4, s5, s6, ⟨q1, q2, q3, q4, q5, q6, q7, q8⟩⟩ := S
  subst x9
  have ld : ∀ k, le s.m (s.f2 + k) 8 = num s.m C k := fun k => by rw [x1']
  have lo : ∀ v, le s.m (C + 0) 8 = v → le s.m C 8 = v := fun _ h => h
  simp only [sumI, List.cons_append, List.nil_append]
  xc ld 208
  xc ld 192
  x1; x1; x1
  -- The smaller of two limits for the escapes that literals have.
  refine csel_ok rfl rfl fun z hz => ?_
  dsimp only at hz ⊢; try simp only [Fin.isValue, Fin.reduceEq, ite_true, ite_false] at hz
  xc ld 200
  x1
  x1
  x1; rw [a1]
  try simp only [Fin.isValue, Fin.reduceEq, ite_true, ite_false]
  x1; xj h7
  · exact no _ rfl
  try simp only [Fin.isValue, Fin.reduceEq, ite_true, ite_false] at h7
  x1
  xc ld 160
  x1; x1; x1; x1
  refine Run.i ?_ ?_
  · run_ok; nw; exact .inl (.inr (.inr ⟨by omega, by omega, by omega⟩))
  run_next
  try simp only [Fin.isValue, Fin.reduceEq, ite_true, ite_false]
  have ad : (((s.f2 + 0 + 0 : Nat) : Int) - ((0 : Nat) : Int)) % 18446744073709551616 = (C : Int) := by omega
  simp only [ad, Int.toNat_natCast, lo _ c0]
  have e10 : le s.m s.r9 8 = le s.m W.tlo 8 := by rw [x2]
  refine k _ (by omega) ⟨x1', x2, rfl, ?_, x3, ?_, x4, x5, ?_, x7, x8, ?_, ?_, rfl⟩
  all_goals dsimp only; try simp only [Fin.isValue, Fin.reduceEq, ite_true, ite_false]
  all_goals omega

theorem zero_ok {C' : Chunk} {l : Lab} (E : Run.Env W m0 A L C n k0) (s : St) (Q : St → Prop) (X : Checked W A C n m0 C' s)
    (no : ∀ s : St, s.m = m0 → Asm.Run (code true f d) W Q (code true f d .refuse) s)
    (k0' : k0 ≠ 0 → ∀ s, 0 < le m0 (W.tlo + 16) 8 → Fx W A C k0 (from_ W C' k0 m0) s → Hd nil s → Tl C' (from_ W C' k0 m0) 0 n s → (upto C' n).lit ≤ s.t2 ∧ s.t2 < 2305843009213693952 → s.m = m0 → Asm.Run (code true f d) W Q (code true f d l) s)
    (k : k0 = 0 → ∀ s, 0 < le m0 (W.tlo + 16) 8 → Fx W A C k0 (from_ W C' k0 m0) s → Hd nil s → Tl C' (from_ W C' k0 m0) 0 n s → (upto C' n).lit ≤ s.t2 ∧ s.t2 < 2305843009213693952 → s.m = m0 → Asm.Run (code true f d) W Q (code true f d .headdone) s) :
    Asm.Run (code true f d) W Q (zeroI l) s := by
  obtain ⟨t1, t2, t3⟩ := E.top; have st := E.st
  obtain ⟨a0, a1, a3, a4, a6, a7, a8⟩ := E.args
  obtain ⟨x1', x2, x3, x4, x5, x6, x7, x8, x9, x10, x11, x12, x13, x14⟩ := X
  have ld : le s.m (s.r9 + 16) 8 = le m0 (W.tlo + 16) 8 := by rw [x14, x2]
  unfold zeroI
  x1; rw [ld]
  xj h
  · exact no _ x14
  iterate 6 x1
  rw [a7]
  have G : (s.g 2 : Nat) + (upto C' 0).len = (upto C' n).len + (from_ W C' k0 m0).len := x12
  xj h1 <;> simp only [Fin.isValue, Fin.reduceEq, ite_true] at h1
  · exact k0' h1 _ (by omega) ⟨x1', rfl, x3, x4, x5, rfl, rfl, x6⟩ ⟨rfl, rfl, rfl, rfl⟩ ⟨x7, x8, x9, x10, x11, G⟩ x13 x14
  · exact .jmp (k (by omega) _ (by omega) ⟨x1', rfl, x3, x4, x5, rfl, rfl, x6⟩ ⟨rfl, rfl, rfl, rfl⟩ ⟨x7, x8, x9, x10, x11, G⟩ x13 x14)

/-- **The loops run the operations that fit**, or none. What they need to know of the first operation and of `st` they find out themselves, but for the first
byte of `dst`: where a block begins, Go code has set it to 0. -/
theorem room_ok (E : Run.Env W m0 A L C n k0) (T : Tabs W m0) (counted : num m0 C 224 = 15 → Counted (A.chunk f d m0) n (num m0 C)) (zero : d = true → le m0 W.tlo 8 = 0 → m0 W.lo = 0)
    (hk : k0 < W64) (s : St) (hm : s.m = m0) : Asm.Run (code true f d) W (fun t => Run.Final W (A.chunk f d m0) C n k0 m0 t.m t.rt) (code true f d .entry) s := by
  have H := A.has f d m0
  obtain ⟨t1, t2, t3⟩ := E.top; have ln := E.len; obtain ⟨w1, _⟩ := E.ends
  rw [run_entry]
  refine check_ok E counted (fun s h => refuse_ok s h) (fun s S Z o4 X => ?_) s hm
  refine sum_ok E S (fun s h => refuse_ok s h) (fun s o3 X => ?_) s X
  have big : (upto (A.chunk f d m0) n).len < 2305843009213693952 := by have := S.len; have := S.small; omega
  cases f with
  | false =>
    have first : ∀ s, Checked W A C n m0 (A.chunk false d m0) s → (le m0 W.tlo 8 = 0 → 0 < n → ((A.chunk false d m0).tok 0).toNat / 2 % 2 = 1) →
        Asm.Run (code true false d) W (fun t => Run.Final W (A.chunk false d m0) C n k0 m0 t.m t.rt) (code true false d .firstok) s := by
      intro s X fst
      refine zero_ok (l := .refuse) E s _ X (fun s h => refuse_ok s h) (fun _ s _ _ _ _ _ h => refuse_ok s h) fun e s z X Y R t2 h => ?_
      subst e
      exact headdone_ok E T S Z ⟨rfl, Nat.zero_le _, o3, o4, ⟨le_lt .., z⟩, fst, zero, fun h => by cases h⟩ s X Y R (Nat.le_trans t2.1 (Nat.le_add_right ..)) t2.2 h
    show Asm.Run (code true false d) _ _ [.jcc (.z .r10) .first, .jmp .firstok] s
    have x2 := X.dx; have x3 := X.r10
    xj h
    · show Asm.Run (code true false d) _ _ [.i (.ld 1 .r15 ⟨.dx, none, 0, 0, .x1⟩), .jcc (.bit false 1 .r15) .refuse, .jmp .firstok] s
      have z := Z.tok
      xq (by exact E.tok _ _ (by omega) (by omega)), at_byte X.m (show s.dx = A.tok + 0 by omega) (H.tok _)
      by_cases b : ((A.chunk false d m0).tok 0).toNat / 2 % 2 = 1
      · refine .not (by simp only [holds, St.get, Nat.pow_one, b]; rfl) (.jmp (first _ ?_ fun _ _ => b))
        exact ⟨X.f2, X.r9, X.dx, X.r10, X.cx, X.g3, X.r8, X.bx, X.g0, X.di, X.r12, X.g2, X.t2, X.m⟩
      · exact .taken (by simp only [holds, St.get, Nat.pow_one, b]; rfl) (refuse_ok _ X.m)
    · exact .jmp (first _ X fun e => absurd (x3.trans e) h)
  | true =>
    show Asm.Run (code true true d) _ _ (.i (.cmp .q .r10 (.i 32)) :: .jcc .b .refuse :: zeroI .head) s
    have x3 := X.r10
    x1; xj h
    · exact refuse_ok _ X.m
    refine zero_ok (l := .head) E _ _ ⟨X.f2, X.r9, X.dx, X.r10, X.cx, X.g3, X.r8, X.bx, X.g0, X.di, X.r12, X.g2, X.t2, X.m⟩ (fun s h => refuse_ok s h) (fun e s z X Y R t2 h => ?_) fun e s z X Y R t2 h => ?_
    · have x1' := X.f2; have g1 := X.g1; have r8 := R.r8
      obtain ⟨c0, c1, c2, c3, c4⟩ := E.base; have rc := E.record
      have ld : ∀ k v, num m0 C k = v → le s.m (s.f2 + k) 8 = v := fun k v h' => by rw [h, x1']; exact h'
      show Asm.Run (code true true d) _ _ [.i (.cmp .q (.g 1) (.r .r8)), .jcc .a .refuse, .i (.mov .q .ax (.i 0)), .i (.ld 8 .r13 ⟨.f2, none, 24, 0, .x1⟩), .i (.ld 8 .r14 ⟨.f2, none, 72, 0, .x1⟩),
        .i (.ld 8 (.g 4) ⟨.f2, none, 48, 0, .x1⟩), .jmp .headloop] s
      x1; xj h2
      · exact refuse_ok _ h
      x1
      xc ld 24 _ c1
      xc ld 72 _ c3
      xc ld 48 _ c2
      refine .jmp (head_ok E H T S.valid Z (by omega) o3 big (B := s.t2) t2.1 t2.2 (fun s X Y R b h => ?_) (k0 - 1) 0 (by omega) _ rfl
        ⟨X.f2, X.si, X.dx, X.r10, X.cx, X.r11, X.g1, X.g3⟩ ⟨Y.f3, Y.f0, Y.f1, Y.f4⟩ ⟨rfl, rfl, rfl⟩ ⟨R.r8, R.bx, R.g0, R.di, R.r12, R.g2⟩ rfl h)
      exact headdone_ok E T S Z ⟨rfl, by omega, o3, o4, ⟨le_lt .., z⟩, fun x => absurd x (by show le m0 W.tlo 8 ≠ 0; omega), zero, fun _ => by show 32 ≤ le m0 W.tlo 8; omega⟩ s X Y R (by omega) (by omega) h
    · subst e
      exact headdone_ok E T S Z ⟨rfl, Nat.zero_le _, o3, o4, ⟨le_lt .., z⟩, fun x => absurd x (by show le m0 W.tlo 8 ≠ 0; omega), zero, fun _ => by show 32 ≤ le m0 W.tlo 8; omega⟩ s X Y R
        (Nat.le_trans t2.1 (Nat.le_add_right ..)) t2.2 h
end Minlz.Simd.ARM64
