import Minlz.Simd.Count.Pad
import Minlz.Simd.Count.ARM64.First
/-! The blocks that all four functions have: the first row, the loop over blocks of up to 126 rows, and the sums after each block. What a
function does to a row and how it adds up are its own. -/
namespace Minlz.Simd.Count.ARM64.Record
open Minlz.Asm Minlz.Simd
set_option linter.unusedSimpArgs false

def nextI : List I := [.mov .q .bx (.i 2016), .cmp .q .cx (.r .bx), .csel .b .q .bx .cx .bx, .sub .cx .cx (.r .bx)]
def zeroI : List I := [.vop .eor 16 (.v 2) (.v 2) (.v 2), .vop .eor 16 (.v 3) (.v 3) (.v 3), .vop .eor 16 (.v 4) (.v 4) (.v 4), .vop .eor 16 (.v 5) (.v 5) (.v 5)]
/-- The code of a function, by its own instructions for a row and for the sums. -/
structure Shape (code : Lab → List (Ln Lab)) (rowI sumI : List I) : Prop where
  tail : code .tail = .i (.insd 0 .x0 .r11) :: .i (.insd 1 .x0 .r12) :: (rowI.map .i ++ [.jcc (.z .cx) .sums, .jmp .blocks])
  blocks : code .blocks = .jcc (.z .cx) .sums :: (nextI.map .i ++ [.jmp .loop])
  loop : code .loop = .i (.ldxp .x0 .ax 16) :: (rowI.map .i ++ [.i (.subs .bx .bx (.i 16)), .jcc .ne .loop, .jmp .sums])
  sums : code .sums = sumI.map .i ++ .jcc (.z .cx) .end :: (zeroI.map .i ++ [.jmp .blocks])

/-- What stays the same from the first row to the last block. -/
structure Kept (s t : St) : Prop where
  f2 : t.f2 = s.f2
  g3 : t.g 3 = s.g 3
  m : t.m = s.m
  rt : t.rt = s.rt
theorem Kept.trans {s t u : St} (h : Kept s t) (k : Kept t u) : Kept s u := ⟨k.f2.trans h.f2, k.g3.trans h.g3, k.m.trans h.m, k.rt.trans h.rt⟩
theorem Kept.refl {s : St} : Kept s s := ⟨rfl, rfl, rfl, rfl⟩

/-- What a function has to show of its own instructions. `V a i` is what the vector registers have after `i` rows of a block, `a` rows having
come before it, and `S a` what the sums have after `a` rows. `f` has the bytes of the rows. -/
structure Does (W : World) (Q : St → Prop) (code : Lab → List (Ln Lab)) (rowI sumI : List I) (f : Nat → Byte) (M : Nat) (V : Nat → Nat → St → Prop) (S : Nat → St → Prop) : Prop where
  row : ∀ {a i s c}, V a i s → i < 127 → (∀ j, j < 16 → s.x0 j = f (16 * (a + i) + j)) → (∀ t, V a (i + 1) t → Count.Same s t → Run code W Q c t) → Run code W Q (rowI.map .i ++ c) s
  sum : ∀ {a i s c}, V a i s → S a s → i ≤ 127 → a + i ≤ M → (∀ t, t.v = (fun n => if n = 6 then t.v 6 else s.v n) → S (a + i) t → t.ax = s.ax → t.cx = s.cx → Kept s t → Run code W Q c t) →
    Run code W Q (sumI.map .i ++ c) s
  /-- `V` and `S` are only about their registers. -/
  zero : ∀ {a i s t}, V a i s → Cleared s t → V (a + i) 0 t
  same : ∀ {a i s t}, V a i s → (∀ n, n ≠ 6 → t.v n = s.v n) → V a i t
  sums : ∀ {a s t}, S a s → t.si = s.si → t.di = s.di → t.r8 = s.r8 → t.r9 = s.r9 → S a t

variable {W : World} {Q : St → Prop} {code : Lab → List (Ln Lab)} {rowI sumI : List I} {f : Nat → Byte} {M : Nat} {V : Nat → Nat → St → Prop} {S : Nat → St → Prop}

/-- Where the code is after `a` rows, `p` of which are not in memory, but the row that was filled up: the others are at `B`. -/
structure Place (m0 : Nat → Byte) (f : Nat → Byte) (B M p : Nat) (W : World) : Prop where
  lo : W.slo = B
  hi : B + 16 * (M - p) ≤ W.shi
  top : B + 16 * M < 281474976710700
  one : p ≤ 1
  ld : ∀ k, 16 * p ≤ k → k < 16 * M → f k = m0 (B + (k - 16 * p))

theorem blocks_ok {m0 : Nat → Byte} {B p : Nat} (H : Shape code rowI sumI) (D : Does W Q code rowI sumI f M V S) (P : Place m0 f B M p W) {s0 : St} (hm : s0.m = m0)
    (e : ∀ a i t, a + i = M → V a i t → S M t → Kept s0 t → Run code W Q (code .end) t) :
    ∀ (d a i : Nat) (s : St), M - (a + i) ≤ d → i ≤ 1 → p ≤ a + i → V a i s → S a s → s.cx + 16 * (a + i) = 16 * M → s.ax + 16 * p = B + 16 * (a + i) → Kept s0 s →
      Run code W Q (code .blocks) s := by
  have top := P.top; have hp := P.one
  -- After the last row of a block.
  have sums : ∀ (d a i : Nat) (s : St), (a + i < M → ∀ t, V (a + i) 0 t → S (a + i) t → t.cx = s.cx → t.ax = s.ax → Kept s0 t → Run code W Q (code .blocks) t) → i ≤ 127 → V a i s → S a s →
      s.cx + 16 * (a + i) = 16 * M → Kept s0 s → Run code W Q (code .sums) s := by
    intro d a i s hb hi v S0 cx k
    rw [H.sums]
    refine D.sum v S0 hi (by omega) fun t tv S1 tax tcx k1 => ?_
    have tk := k.trans k1
    have w : ∀ n, n ≠ 6 → t.v n = s.v n := fun n hn => by rw [tv]; exact ite_eq_right hn
    xj h
    · obtain rfl : M = a + i := by omega
      exact e a i _ rfl (D.same v w) S1 tk
    · simp only [zeroI, List.map_cons, List.map_nil, List.cons_append, List.nil_append]
      iterate 4 xw
      refine .jmp (hb (by omega) _ (D.zero v ⟨fun j hj => ⟨zeros j hj, zeros j hj, zeros j hj, zeros j hj⟩, w 1 (by decide), w 7 (by decide), w 8 (by decide), w 9 (by decide), fun k hk => Eq.trans (far hk) (w k (by rintro rfl; exact absurd hk (by decide)))⟩)
        (D.sums S1 rfl rfl rfl rfl) tcx tax ⟨tk.f2, tk.g3, tk.m, tk.rt⟩)
  have loop : ∀ (d a i l : Nat) (s : St), (a + l < M → ∀ t, V (a + l) 0 t → S (a + l) t → t.cx + 16 * (a + l) = 16 * M → t.ax + 16 * p = B + 16 * (a + l) → Kept s0 t → Run code W Q (code .blocks) t) →
      l - i = d → i < l → l ≤ 127 → p ≤ a + i → V a i s → S a s → s.bx + 16 * i = 16 * l → s.cx + 16 * (a + l) = 16 * M → s.ax + 16 * p = B + 16 * (a + i) → Kept s0 s → Run code W Q (code .loop) s := by
    intro d
    induction d with
    | zero => intro a i l s _ hd hi; omega
    | succ d ih =>
    intro a i l s hb hd il l127 pi v S0 bx cx ax k
    rw [H.loop]
    have lo := P.lo; have hi := P.hi
    refine Run.i (by run_ok; exact .inr (.inl ⟨by omega, by omega⟩)) ?_
    run_next
    refine D.row (D.same v fun _ _ => rfl) (by omega) (fun j hj => ?_) fun t v' e => ?_
    · dsimp only; rw [P.ld _ (by omega) (by omega), k.m, hm]; congr 1; omega
    have e1 := e.r .ax; have e2 := e.r .bx; have e3 := e.r .cx; dsimp only [St.get] at e1 e2 e3
    have S1 := D.sums (t := t) S0 (e.r .si) (e.r .di) (e.r .r8) (e.r .r9)
    have k1 : Kept s0 t := k.trans ⟨e.r .f2, e.r (.g 3), e.m, e.rt⟩
    refine Run.i trivial ?_
    run_next
    xj h
    · exact ih a (i + 1) l _ hb (by omega) (by omega) l127 (by omega) (D.same v' fun _ _ => rfl) (D.sums S1 rfl rfl rfl rfl) (by dsimp only; omega) (by dsimp only; omega) (by dsimp only; omega) ⟨k1.f2, k1.g3, k1.m, k1.rt⟩
    · obtain rfl : l = i + 1 := by omega
      exact .jmp (sums d a (i + 1) _ (fun h t v S cx' ax' k => hb h t v S (by dsimp only at cx'; omega) (by dsimp only at ax'; omega) k) l127 (D.same v' fun _ _ => rfl) (D.sums S1 rfl rfl rfl rfl) (by dsimp only; omega) ⟨k1.f2, k1.g3, k1.m, k1.rt⟩)
  intro d
  induction d with
  | zero =>
    intro a i s hd i1 pi v S0 cx ax k
    rw [H.blocks]
    refine .taken (show some (decide (s.cx = 0)) = some true by rw [decide_eq_true (by omega)]) ?_
    exact sums 0 a i s (fun h => absurd h (by omega)) (by omega) v S0 cx k
  | succ d ih =>
    intro a i s hd i1 pi v S0 cx ax k
    rw [H.blocks]
    xj h
    · exact sums 0 a i s (fun h => absurd h (by omega)) (by omega) v S0 cx k
    simp only [nextI, List.map_cons, List.map_nil, List.cons_append, List.nil_append]
    refine Run.i trivial ?_; run_next
    refine Run.i trivial ?_; run_next
    refine Run.i (Option.some_ne_none _) ?_; run_next
    refine Run.i trivial ?_; run_next
    refine .jmp (loop _ a i (i + min (s.cx / 16) 126) _ (fun h t v S cx ax k => ih (a + (i + min (s.cx / 16) 126)) 0 t (by omega) (by omega) (by omega) v S cx ax k) rfl (by omega) (by omega) pi (D.same v fun _ _ => rfl) (D.sums S0 rfl rfl rfl rfl) ?_ ?_ ax ⟨k.f2, k.g3, k.m, k.rt⟩)
    all_goals (try dsimp only [holds]); (try simp only [Option.some.injEq, decide_eq_true_eq]); (try split) <;> omega

/-- How the first row is loaded, by its size. `b` is whether it is filled up with ones. -/
def firstI (b : Bool) (extra : List I) : List (Ln Lab) := .i (.lows .q (.g 0) .cx 4) :: .jcc .e .blocks :: .i (.sub .cx .cx (.r (.g 0))) :: .i (.add .q .bx .cx (.r .ax)) ::
  (extra.map .i ++ .jcc (.bit true 3 (.g 0)) .tail8 :: .jcc (.bit true 2 (.g 0)) .tail4 :: (load1.map .i ++ ((if b then fillL else []).map .i ++ [.jmp .tail])))
structure First (code : Lab → List (Ln Lab)) (b : Bool) : Prop where
  four : code .tail4 = load4.map .i ++ ((if b then fillL else []).map .i ++ [.jmp .tail])
  eight : code .tail8 = load8.map .i ++ ((if b then fillH else []).map .i ++ [.jmp .tail])

/-- From where the first row is split off to the end: all rows have been counted. -/
theorem stream_ok {f : Nat → Byte} {B n : Nat} {b : Bool} {extra : List I} (H : Shape code rowI sumI) (F : First code b)
    (D : Does W Q code rowI sumI (padded f n (if b then 1 else 0)) (rows n) V S)
    (lo : W.slo = B) (hi : B + n ≤ W.shi) (top : B + n < 281474976710656) {s : St} (hf : ∀ k, k < n → s.m (B + k) = f k) (v : V 0 0 s) (ax : s.ax = B) (cx : s.cx = n)
    (S0 : n % 16 = 0 → S 0 s)
    (ex : ∀ t c, n % 16 ≠ 0 → t.g 0 = n % 16 → t.si = s.si → t.di = s.di → t.r8 = s.r8 → t.r9 = s.r9 →
      (∀ u, S 0 u → u.ax = t.ax → u.bx = t.bx → u.cx = t.cx → u.g = t.g → u.v = t.v → Kept t u → Run code W Q c u) → Run code W Q (extra.map .i ++ c) t)
    (e : ∀ a i t, a + i = rows n → V a i t → S (rows n) t → Kept s t → Run code W Q (code .end) t) : Run code W Q (firstI b extra) s := by
  have hp : pad n ≤ 1 := pad_le
  have P : Place s.m (padded f n (if b then 1 else 0)) B (rows n) (pad n) W := by
    refine ⟨lo, ?_, ?_, hp, fun k h h' => ?_⟩
    · simp only [rows]; omega
    · simp only [rows]; omega
    · rw [padded_row h, hf _ (by simp only [rows] at h'; omega)]
  have blocks := blocks_ok H D P (s0 := s) rfl e
  rw [firstI]
  refine Run.i trivial ?_
  run_next
  xj h
  · have p : pad n = 0 := ite_eq_left (by omega)
    refine blocks _ 0 0 _ (Nat.le_refl _) (by omega) (by omega) (D.same v fun _ _ => rfl) (D.sums (S0 (by omega)) rfl rfl rfl rfl) ?_ ?_ ⟨rfl, rfl, rfl, rfl⟩ <;> dsimp only [rows] <;> omega
  have hr : n % 16 ≠ 0 := by omega
  have p : pad n = 1 := ite_eq_right hr
  have r16 := Nat.mod_lt n (show 0 < 16 by decide)
  refine Run.i trivial ?_; run_next
  refine Run.i trivial ?_; run_next
  simp only [ite_true]
  refine ex _ _ hr (by simp only [ite_true, Nat.reducePow]; omega) rfl rfl rfl rfl fun u S1 uax ubx ucx ug uv uk => ?_
  dsimp only at uax ubx ucx ug uv
  have g0 : u.g 0 = n % 16 := by rw [ug]; simp only [ite_true, Nat.reducePow]; omega
  have ubx : u.bx = B + 16 * (n / 16) := by omega
  have ucx : u.cx = 16 * (n / 16) := by omega
  have k0 : Kept s u := ⟨uk.f2, uk.g3.trans rfl, uk.m, uk.rt⟩
  -- With the row in two registers.
  have tail : ∀ t, Tmp u t → Loaded s.m (B + 16 * (n / 16)) (n % 16) (if b then 1 else 0) t.r11 t.r12 → Run code W Q (code .tail) t := by
    intro t T L
    rw [H.tail]
    refine Run.i trivial ?_; run_next
    refine Run.i trivial ?_; run_next
    refine D.row (a := 0) (i := 0) (D.same v fun _ _ => by dsimp only; rw [T.v, uv]) (by omega) (fun j hj => ?_) fun w v' e' => ?_
    · rw [Nat.add_zero, Nat.mul_zero, Nat.zero_add, padded_first hr hj]; dsimp only
      have r : (if j < n % 16 then s.m (B + 16 * (n / 16) + j) else if b then 1 else 0) = if j < n % 16 then f (16 * (n / 16) + j) else if b then 1 else 0 := by
        split
        · rw [Nat.add_assoc, hf _ (by omega)]
        · rfl
      rw [← r]
      by_cases c : j < 8
      · rw [ite_eq_right (by omega), ite_eq_left (by omega), Nat.mod_eq_of_lt c, (L j c).1]
      · rw [ite_eq_left (by omega), (L (j % 8) (by omega)).2, show 8 + j % 8 = j by omega]
    have e1 := e'.r .ax; have e3 := e'.r .cx; dsimp only [St.get] at e1 e3
    have k1 : Kept s w := k0.trans ⟨(e'.r .f2).trans T.f2, (e'.r (.g 3)).trans (congrFun T.g 3), e'.m.trans T.m, e'.rt.trans T.rt⟩
    have go := blocks _ 0 1 w (Nat.le_refl _) (by omega) (by omega) v' (D.sums S1 ((e'.r .si).trans T.si) ((e'.r .di).trans T.di) ((e'.r .r8).trans T.r8) ((e'.r .r9).trans T.r9))
      (by have := T.cx; simp only [rows]; omega) (by have := T.ax; omega) k1
    xj h
    · rw [H.blocks] at go
      cases go with
      | taken _ r => exact r
      | not c _ => rw [show holds w (.z .cx) = some (decide (w.cx = 0)) from rfl, decide_eq_true h] at c; cases c
    · exact .jmp go
  have um : u.m = s.m := uk.m
  xj h8
  · have h8 : 8 ≤ n % 16 := by simp only [g0] at h8; simp at h8; omega
    rw [F.eight]
    refine load8_ok ubx g0 (by omega) (by omega) (by omega) h8 r16 fun t T L => ?_
    rw [um] at L
    cases b
    · exact .jmp (tail t T L)
    · refine fillH_ok ((congrFun T.g 0).trans g0) h8 r16 L fun w T' L => .jmp (tail w ?_ L)
      exact T.trans T'
  xj h4
  · have h4 : 4 ≤ n % 16 ∧ n % 16 < 8 := by simp only [g0] at h8 h4; simp at h8 h4; omega
    rw [F.four]
    refine load4_ok ubx g0 (by omega) (by omega) (by omega) h4.1 h4.2 fun t T L => ?_
    rw [um] at L
    cases b
    · exact .jmp (tail t T L)
    · refine fillL_ok ((congrFun T.g 0).trans g0) h4.2 L fun w T' L => .jmp (tail w ?_ L)
      exact T.trans T'
  · have h4 : n % 16 < 4 := by simp only [g0] at h8 h4; simp at h8 h4; omega
    refine load1_ok ubx g0 (by omega) (by omega) (by omega) (by omega) h4 fun t T L => ?_
    rw [um] at L
    cases b
    · exact .jmp (tail t T L)
    · refine fillL_ok ((congrFun T.g 0).trans g0) (by omega) L fun w T' L => .jmp (tail w ?_ L)
      exact T.trans T'
end Minlz.Simd.Count.ARM64.Record
