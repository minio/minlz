import Minlz.Simd.AMD64.Fit
import Minlz.Simd.AMD64.Head
/-! The check for room of the amd64 loops, from the entry on. -/
namespace Minlz.Simd.AMD64
open Minlz.Asm Minlz.Simd.Run
set_option maxHeartbeats 1000000
set_option linter.unusedSimpArgs false
variable {Lab' : Type} {κ : Lab' → List (Ln Lab')} {γ : Lab → Lab'} {W : World} {A : Adrs} {L : Lens} {C n k0 : Nat} {m0 : Nat → Byte} {f d e : Bool} {c : Chunk} {Q : St → Prop} {c' : List (Ln Lab')}

/-- What all loops check first: that all streams are counted, and that there are no escapes in the loops that cannot read them. -/
def countI {Lab' : Type} (γ : Lab → Lab') (e : Bool) : List (Ln Lab') := [.i (.arg .ax (.p 6)), .i (.cmpmi ⟨.ax, none, 224, 0, .x1⟩ 15), .jcc .ne (γ .refuse)] ++ if e then [] else [.i (.cmpmi ⟨.ax, none, 184, 0, .x1⟩ 0), .jcc .ne (γ .refuse)]
/-- Then, that the streams have as many bytes as the counts say. -/
def sizeI {Lab' : Type} (γ : Lab → Lab') : List (Ln Lab') := [.i (.ld 8 .si ⟨.ax, none, 8, 0, .x1⟩), .i (.lea .q .cx ⟨.si, none, 8, 0, .x1⟩), .i (.cmpr8 .cx ⟨.ax, none, 16, 0, .x1⟩), .jcc .gt (γ .refuse),
  .i (.ld 8 .cx ⟨.ax, none, 168, 0, .x1⟩), .i (.add .q .cx .cx (.i 8)), .i (.cmpr8 .cx ⟨.ax, none, 32, 0, .x1⟩), .jcc .gt (γ .refuse),
  .i (.ld 8 .cx ⟨.ax, none, 176, 0, .x1⟩), .i (.add .q .cx .cx (.i 8)), .i (.cmpr8 .cx ⟨.ax, none, 56, 0, .x1⟩), .jcc .gt (γ .refuse),
  .i (.ld 8 .cx ⟨.ax, none, 184, 0, .x1⟩), .i (.add .q .cx .cx (.i 8)), .i (.cmpr8 .cx ⟨.ax, none, 80, 0, .x1⟩), .jcc .gt (γ .refuse),
  .i (.ld 8 .cx ⟨.ax, none, 216, 0, .x1⟩), .i (.shr .q .cx .cx 3), .i (.add .q .cx .cx (.i 8)), .i (.cmpr8 .cx ⟨.ax, none, 104, 0, .x1⟩), .jcc .gt (γ .refuse)]
/-- How many bytes and literals the operations have. -/
def sumI {Lab' : Type} : List (Ln Lab') := [.i (.ld 8 .cx ⟨.ax, none, 192, 0, .x1⟩), .i (.mov .q .di (.r .cx)), .i (.shl .q .di .di 8), .i (.subs .di .di (.r .cx)), .i (.ld 8 .bx ⟨.ax, none, 208, 0, .x1⟩),
  .i (.cmp .q .di (.r .bx)), .i (.csel .a .q .di .bx .di), .i (.ld 8 .r8 ⟨.ax, none, 160, 0, .x1⟩), .i (.add .q .r8 .r8 (.r .bx)), .i (.ld 8 .bx ⟨.ax, none, 200, 0, .x1⟩),
  .i (.add .q .di .di (.r .bx)), .i (.add .q .r8 .r8 (.r .bx)), .i (.ld 8 .dx ⟨.ax, none, 0, 0, .x1⟩)]
/-- What is there already, by `st`. -/
def fromI {Lab' : Type} (γ : Lab → Lab') : List (Ln Lab') := [.i (.arg .r9 (.p 8)), .i (.ld 8 .cx ⟨.r9, none, 8, 0, .x1⟩), .i (.arg .bx (.p 4)), .i (.cmp .q .cx (.r .bx)), .jcc .a (γ .refuse), .i (.add .q .di .di (.r .cx)),
  .i (.cmpmi ⟨.r9, none, 16, 0, .x1⟩ 0), .jcc .e (γ .refuse), .i (.ld 8 .cx ⟨.r9, none, 0, 0, .x1⟩), .i (.arg .bx (.p 1)), .i (.cmp .q .cx (.r .bx)), .jcc .a (γ .refuse), .i (.add .q .r8 .r8 (.r .cx)), .i (.arg .r9 (.p 7))]
def lastI {Lab' : Type} (γ : Lab → Lab') (f : Bool) : List (Ln Lab') := if f then [.i (.cmp .q .cx (.i 32)), .jcc .b (γ .refuse), .i (.zero .q .r10), .i (.zero .q .r12), .i (.zero .q .r13), .i (.zero .q .r11), .i (.tst .q .r9), .jcc .ne (γ .head), .jmp (γ .headdone)]
  else [.i (.tst .q .r9), .jcc .ne (γ .refuse), .i (.tst .q .cx), .jcc .e (γ .first), .jmp (γ .firstok)]
theorem run_entry (G : Chk κ γ f d e) : κ (γ .entry) = countI γ e ++ (sizeI γ ++ (sumI ++ (fromI γ ++ lastI γ f))) := by
  rw [G _ rfl]; cases f <;> cases d <;> cases e <;> rfl

theorem count_ok (E : Run.Env W m0 A L C n k0) (no : ∀ s : St, s.m = m0 → Asm.Run κ W Q (κ (γ .refuse)) s)
    (k : ∀ s, num m0 C 224 = 15 → (e = false → num m0 C 184 = 0) → s.ax = C → s.m = m0 → Asm.Run κ W Q c' s)
    (s : St) (hm : s.m = m0) : Asm.Run κ W Q (countI γ e ++ c') s := by
  obtain ⟨t1, t2, t3⟩ := E.top; have rc := E.record
  obtain ⟨a0, a1, a3, a4, a6, a7, a8⟩ := E.args
  subst hm
  have ld : ∀ k v, num s.m C k = v → le s.m (C + k) 8 = v := fun _ _ h => h
  cases e <;> simp only [countI, Bool.false_eq_true, ite_true, ite_false, List.cons_append, List.nil_append]
  all_goals
    x1; rw [a6]
    xc ld 224 _ rfl
    xj h
  · exact no _ rfl
  · xc ld 184 _ rfl
    xj h1
    · exact no _ rfl
    · exact k _ h (fun _ => h1) rfl rfl
  · exact no _ rfl
  · exact k _ h (fun x => by cases x) rfl rfl

theorem size_ok (E : Run.Env W m0 A L C n k0) (S : Sums c n (num m0 C)) (no : ∀ s : St, s.m = m0 → Asm.Run κ W Q (κ (γ .refuse)) s)
    (k : ∀ s, Fits L c n → s.ax = C → s.si = n → s.m = m0 → Asm.Run κ W Q c' s)
    (s : St) (ax : s.ax = C) (hm : s.m = m0) : Asm.Run κ W Q (sizeI γ ++ c') s := by
  obtain ⟨t1, t2, t3⟩ := E.top; obtain ⟨w1, w2, w3, w4, w5, w6⟩ := E.ends; have ln := E.len; have rc := E.record
  obtain ⟨b0, b1, b2, b3, b4, b5⟩ := E.size
  obtain ⟨_, s1, s2, s3, s4, s5, s6, ⟨q1, q2, q3, q4, q5, q6, q7, q8⟩⟩ := S
  subst hm
  have ld : ∀ k v, num s.m C k = v → le s.m (s.ax + k) 8 = v := fun _ _ h => by rw [ax]; exact h
  simp only [sizeI, List.cons_append, List.nil_append]
  xc ld 8 _ b0
  x1
  xc ld 16 _ b1
  xj h1
  · exact no _ rfl
  xc ld 168 _ s1
  x1
  xc ld 32 _ b2
  xj h2
  · exact no _ rfl
  xc ld 176 _ s2
  x1
  xc ld 56 _ b3
  xj h3
  · exact no _ rfl
  xc ld 184 _ s3
  x1
  xc ld 80 _ b4
  xj h4
  · exact no _ rfl
  xc ld 216 _ s4
  x1; x1
  xc ld 104 _ b5
  xj h5
  · exact no _ rfl
  exact k _ ⟨by omega, by omega, by omega, by omega, by omega⟩ ax rfl rfl

theorem csel_ok {s : St} (h1 : s.cf = some (decide (s.di < s.bx))) (h2 : s.zf = some (decide (s.di = s.bx)))
    (k : ∀ z, z = min s.di s.bx → Asm.Run κ W Q c' { s with di := z }) : Asm.Run κ W Q (.i (.csel .a .q .di .bx .di) :: c') s := by
  refine .i (by simp only [ok, holds, h1, h2, Option.bind_some, Option.map_some]; exact Option.some_ne_none _) (k _ ?_)
  simp only [holds, h1, h2, Option.bind_some, Option.map_some, St.get, Sz.opd, Option.some.injEq, Bool.not_eq_true', Bool.or_eq_false_iff, decide_eq_false_iff_not]
  split <;> omega

theorem sum_ok (E : Run.Env W m0 A L C n k0) (S : Sums c n (num m0 C))
    (k : ∀ s, s.ax = C → s.si = n → s.dx = A.tok → s.r8 = (upto c n).len → (upto c n).lit ≤ s.di → s.di < 2305843009213693952 → s.m = m0 → Asm.Run κ W Q c' s)
    (s : St) (ax : s.ax = C) (si : s.si = n) (hm : s.m = m0) : Asm.Run κ W Q (sumI ++ c') s := by
  obtain ⟨t1, t2, t3⟩ := E.top; obtain ⟨w1, _⟩ := E.ends; have ln := E.len; have rc := E.record
  obtain ⟨c0, _⟩ := E.base
  obtain ⟨_, s1, s2, s3, s4, s5, s6, ⟨q1, q2, q3, q4, q5, q6, q7, q8⟩⟩ := S
  subst hm
  have ld : ∀ k, le s.m (s.ax + k) 8 = num s.m C k := fun k => by rw [ax]
  have lo : ∀ v, le s.m (C + 0) 8 = v → le s.m C 8 = v := fun _ h => h
  simp only [sumI, List.cons_append, List.nil_append]
  xc ld 192
  x1; x1; x1
  xc ld 208
  x1
  -- The smaller of two limits for the escapes that literals have.
  refine csel_ok rfl rfl fun z hz => ?_
  dsimp only at hz ⊢
  xc ld 160
  x1
  xc ld 200
  x1; x1
  refine Run.i ?_ ?_
  · run_ok; nw; exact .inl (.inr (.inr ⟨by omega, by omega, by omega⟩))
  run_next; nw
  rw [show le s.m s.ax 8 = A.tok by rw [ax]; exact lo _ c0]
  exact k _ ax si rfl (by dsimp only; omega) (by dsimp only; omega) (by dsimp only; omega) rfl

/-- The state after the checks, but for what the operations before `k0` read. -/
structure Checked (W : World) (A : Adrs) (C n k0 : Nat) (m0 : Nat → Byte) (c : Chunk) (s : St) : Prop where
  fx : Fx A C k0 s
  cx : s.cx = le m0 W.tlo 8
  si : s.si = n
  r8 : s.r8 = (upto c n).len + le m0 W.tlo 8
  di : (upto c n).lit + le m0 (W.tlo + 8) 8 ≤ s.di ∧ s.di < 4611686018427387904
  m : s.m = m0

theorem from_ok (E : Run.Env W m0 A L C n k0) (S : Sums c n (num m0 C)) (no : ∀ s : St, s.m = m0 → Asm.Run κ W Q (κ (γ .refuse)) s)
    (k : ∀ s, le m0 W.tlo 8 ≤ W.hi - W.lo → le m0 (W.tlo + 8) 8 ≤ L.lit → 0 < le m0 (W.tlo + 16) 8 → Checked W A C n k0 m0 c s → Asm.Run κ W Q c' s)
    (s : St) (ax : s.ax = C) (si : s.si = n) (dx : s.dx = A.tok) (r8 : s.r8 = (upto c n).len) (di : (upto c n).lit ≤ s.di) (di' : s.di < 2305843009213693952) (hm : s.m = m0) :
    Asm.Run κ W Q (fromI γ ++ c') s := by
  obtain ⟨t1, t2, t3⟩ := E.top; obtain ⟨w1, w2, w3, w4, w5, w6⟩ := E.ends; have ln := E.len; have st := E.st; have dst := E.dst
  obtain ⟨a0, a1, a3, a4, a6, a7, a8⟩ := E.args
  have len := S.len; have small := S.small
  subst hm
  simp only [fromI, List.cons_append, List.nil_append]
  x1; rw [a8]
  x1
  x1; rw [a4]
  x1; xj h1
  · exact no _ rfl
  x1; x1; xj h2
  · exact no _ rfl
  x1
  x1; rw [a1]
  x1; xj h3
  · exact no _ rfl
  x1
  x1; rw [a7]
  exact k _ (by omega) (by omega) (by omega) ⟨⟨ax, dx, rfl⟩, rfl, si, by dsimp only; omega, by dsimp only; omega, rfl⟩

/-- **The loops run the operations that fit**, or none. What they need to know of the first operation and of `st` they find out themselves, but for the first
byte of `dst`: where a block begins, Go code has set it to 0. -/
theorem check_ok (G : Chk κ γ f d e) (go : Starts κ γ W A L C n k0 f d e m0) (E : Run.Env W m0 A L C n k0) (T : OffTab W m0) (counted : num m0 C 224 = 15 → Counted (A.chunk f d m0) n (num m0 C)) (zero : d = true → le m0 W.tlo 8 = 0 → m0 W.lo = 0)
    (hk : k0 < W64) (s : St) (hm : s.m = m0) : Asm.Run κ W (fun t => Run.Final W (A.chunk f d m0) C n k0 m0 t.m t.rt) (κ (γ .entry)) s := by
  have H := A.has f d m0
  obtain ⟨t1, t2, t3⟩ := E.top; have ln := E.len; obtain ⟨w1, _⟩ := E.ends
  rw [run_entry G]
  refine count_ok E (fun s h => refuse_ok G s h) (fun s h15 h0 ax hm => ?_) s hm
  have S := (counted h15).sums
  have ne : e = false → (upto (A.chunk f d m0) n).esc = 0 := fun x => S.esc.symm.trans (h0 x)
  refine size_ok E S (fun s h => refuse_ok G s h) (fun s Z ax si hm => ?_) s ax hm
  refine sum_ok E S (fun s ax si dx r8 di di' hm => ?_) s ax si hm
  refine from_ok E S (fun s h => refuse_ok G s h) (fun s o3 o4 z X => ?_) s ax si dx r8 di di' hm
  have big : (upto (A.chunk f d m0) n).len < 2305843009213693952 := by have := S.len; have := S.small; omega
  obtain ⟨⟨ax, dx, r9⟩, cx, si, r8, ⟨di, di'⟩, hm⟩ := X
  cases f with
  | false =>
    blk
    show Asm.Run κ _ _ [.i (.tst .q .r9), .jcc .ne (γ .refuse), .i (.tst .q .cx), .jcc .e (γ .first), .jmp (γ .firstok)] s
    x1; xj h1
    · exact refuse_ok G _ hm
    have k0' : k0 = 0 := by omega
    subst k0'
    have go : ∀ s : St, Fx A C 0 s → s.si = n → s.r8 = (upto (A.chunk false d m0) n).len + le m0 W.tlo 8 → (upto (A.chunk false d m0) n).lit + le m0 (W.tlo + 8) 8 ≤ s.di → s.di < 4611686018427387904 →
        (le m0 W.tlo 8 = 0 → 0 < n → ((A.chunk false d m0).tok 0).toNat / 2 % 2 = 1) → s.m = m0 →
        Asm.Run κ W (fun t => Run.Final W (A.chunk false d m0) C n 0 m0 t.m t.rt) (κ (γ .firstok)) s := fun s X si r8 di di' fst hm =>
      fit_ok (f := false) G go E T S Z ⟨rfl, Nat.zero_le _, o3, o4, ⟨le_lt .., z⟩, fst, zero, fun h => by cases h⟩ ne (fun _ => rfl) s X (fun h => by cases h) si r8 di di' hm
    x1; xj h2
    · blk
      show Asm.Run κ _ _ [.i (.ld 1 .cx ⟨.dx, none, 0, 0, .x1⟩), .i (.tsti .cx 2), .jcc .e (γ .refuse), .jmp (γ .firstok)] _
      have z := Z.tok
      xq (by exact E.tok _ _ (by omega) (by omega)), at_byte hm (show s.dx = A.tok + 0 by omega) (H.tok _)
      x1; xj h3 <;> rw [and_two] at h3
      · exact refuse_ok G _ hm
      · exact .jmp (go _ ⟨ax, dx, r9⟩ si r8 di di' (fun _ _ => (show ∀ x : Nat, ¬ x / 2 % 2 = 0 → x / 2 % 2 = 1 from fun _ _ => by omega) _ h3) hm)
    · exact .jmp (go _ ⟨ax, dx, r9⟩ si r8 di di' (fun x => absurd (cx.trans x) h2) hm)
  | true =>
    blk
    show Asm.Run κ _ _ [.i (.cmp .q .cx (.i 32)), .jcc .b (γ .refuse), .i (.zero .q .r10), .i (.zero .q .r12), .i (.zero .q .r13), .i (.zero .q .r11), .i (.tst .q .r9), .jcc .ne (γ .head), .jmp (γ .headdone)] s
    x1; xj h1
    · exact refuse_ok G _ hm
    have O : k0 ≤ n → Ok W (A.chunk true d m0) L.lit n k0 m0 (from_ W (A.chunk true d m0) k0 m0) := fun h =>
      ⟨rfl, h, o3, o4, ⟨le_lt .., z⟩, fun x => absurd x (by show le m0 W.tlo 8 ≠ 0; omega), zero, fun _ => by show 32 ≤ le m0 W.tlo 8; omega⟩
    iterate 5 x1
    xj h2
    · blk
      show Asm.Run κ _ _ [.i (.cmp .q .r9 (.r .si)), .jcc .a (γ .refuse), .i (.zero .q .r14), .jmp (γ .headloop)] _
      x1; xj h3
      · exact refuse_ok G _ hm
      x1
      refine .jmp (head_ok (p := from_ W (A.chunk true d m0) k0 m0) G E H T S.valid Z (by omega) o3 big (B := s.di) (by omega) di' (fun s X Y R hm => ?_) (k0 - 1) 0 (by omega) _ rfl
        ⟨ax, dx, r9⟩ ⟨rfl, rfl, rfl, rfl⟩ ⟨si, r8, rfl⟩ hm)
      have b := R.di
      exact fit_ok (f := true) G go E T S Z (O (by omega)) ne (fun h => by cases h) s X (fun _ => Y) R.si R.r8 (by rw [b]; exact di) (by omega) hm
    · have k0' : k0 = 0 := by omega
      subst k0'
      exact .jmp (fit_ok (f := true) G go E T S Z (O (Nat.zero_le _)) ne (fun h => by cases h) _ ⟨ax, dx, r9⟩ (fun _ => ⟨rfl, rfl, rfl, rfl⟩) si r8 di di' hm)
end Minlz.Simd.AMD64
