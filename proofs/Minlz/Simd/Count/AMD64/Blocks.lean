import Minlz.Embed
import Minlz.Simd.Count.Pad
import Minlz.Simd.Count.Load
import Minlz.Simd.Count.AMD64.Rows
import Minlz.Simd.Count.AMD64.RecordCode
/-! The blocks that all four functions have that leave the counts in the record: the last bytes, the first 16, and the loop over whole rows. What a
function does to a row is its own. -/
namespace Minlz.Simd.Count.AMD64.Record
open Minlz.Asm Minlz.Simd
set_option linter.unusedSimpArgs false

/-- The byte 1 in the places that are left, and in the high half of the row, if the function wants that: `b`. Then `bx` has how many there are, negated. -/
def fillL (b : Bool) : List I := if b then [.mov .q .r9 (.r .si), .shl .q .r9 .r9 3, .shlv .r10 .r11 .r9, .orq .r8 .r8 (.r .r10), .mov .q .di (.r .r11)] else [.zero .q .di]
def fillH (b : Bool) : List I := if b then [.mov .q .r9 (.r .si), .shl .q .r9 .r9 3, .shlv .r10 .r11 .r9, .orq .di .di (.r .r10)] else []
def load1 : List I := [.ld 1 .r8 ⟨.di, none, 0, 0, .x1⟩, .mov .q .r9 (.r .si), .shr .q .r9 .r9 1, .ld 1 .r10 ⟨.di, some .r9, 0, 0, .x1⟩, .shl .q .r9 .r9 3, .shlv .r10 .r10 .r9, .orq .r8 .r8 (.r .r10),
  .ld 1 .r10 ⟨.di, some .si, 0, 1, .x1⟩, .lea .q .r9 ⟨.si, none, 0, 1, .x1⟩, .shl .q .r9 .r9 3, .shlv .r10 .r10 .r9, .orq .r8 .r8 (.r .r10)]
def load4 : List I := [.ld 4 .r8 ⟨.di, none, 0, 0, .x1⟩, .ld 4 .r10 ⟨.di, some .si, 0, 4, .x1⟩, .lea .q .r9 ⟨.si, none, 0, 4, .x1⟩, .shl .q .r9 .r9 3, .shlv .r10 .r10 .r9, .orq .r8 .r8 (.r .r10)]
def load8 : List I := [.ld 8 .r8 ⟨.di, none, 0, 0, .x1⟩, .ld 8 .di ⟨.di, some .si, 0, 8, .x1⟩, .mov .q .r9 (.i 15), .subs .r9 .r9 (.r .si), .shl .q .r9 .r9 3, .shrv .di .di .r9, .shr .q .di .di 8]
/-- From where the last bytes are split off. -/
def firstI (b : Bool) : List (Ln Lab) := .i (.mov .q .si (.r .dx)) :: .i (.lows .q .si .si 4) :: .jcc .e .row16 :: .i (.subs .dx .dx (.r .si)) :: .i (.lea .q .di ⟨.cx, some .dx, 0, 0, .x1⟩) ::
  ((if b then [.lea .q .bx ⟨.si, none, 0, 32, .x1⟩, .mov .q .r11 (.i 72340172838076673)] else []).map .i ++ .i (.cmp .q .si (.i 8)) :: .jcc .ae .tail8 :: .i (.cmp .q .si (.i 4)) :: .jcc .ae .tail4 ::
    (load1.map .i ++ ((fillL b).map .i ++ [.jmp .tail])))
def less (b : Bool) : List I := if b then [.subs .bx .bx (.i 16)] else []
/-- The code of a function, by how it makes a row of the two registers, loads 16 bytes, and 32, and by what it does to a row. -/
structure Shape (code : Lab → List (Ln Lab)) (b : Bool) (pairI halfI : List I) (load : I) (rowI : List I) : Prop where
  four : code .tail4 = load4.map .i ++ ((fillL b).map .i ++ [.jmp .tail])
  eight : code .tail8 = load8.map .i ++ ((fillH b).map .i ++ [.jmp .tail])
  tail : code .tail = pairI.map .i ++ (rowI.map .i ++ [.jmp .row16])
  half : code .row16 = .i (.tsti .dx 16) :: .jcc .e .rows :: (halfI.map .i ++ ((less b).map .i ++ (rowI.map .i ++ [.i (.add .q .cx .cx (.i 16)), .i (.subs .dx .dx (.i 16)), .jmp .rows])))
  rows : code .rows = [.i (.tst .q .dx), .jcc .e .sums, .jmp .loop]
  loop : code .loop = .i load :: (rowI.map .i ++ [.i (.add .q .cx .cx (.i 32)), .i (.subs .dx .dx (.i 32)), .jcc .ne .loop, .jmp .sums])

/-- The byte that fills rows up. -/
abbrev filler (b : Bool) : Byte := if b then 1 else 0
/-- `t` has the vector registers that `s` has. -/
structure Vecs (s t : St) : Prop where
  x0 : t.x0 = s.x0
  x1 : t.x1 = s.x1
  x2 : t.x2 = s.x2
  x3 : t.x3 = s.x3
  x4 : t.x4 = s.x4
  x5 : t.x5 = s.x5
  v : t.v = s.v
/-- What a function has to show of its own instructions. `V i` is what the vector registers have after `i` rows, and `L i` that and row `i` itself. `f` has
the bytes of the rows. -/
structure Does (W : World) (Q : St → Prop) (code : Lab → List (Ln Lab)) (b : Bool) (pairI halfI : List I) (load : I) (rowI : List I) (f : Nat → Byte) (V L : Nat → St → Prop) : Prop where
  pair : ∀ {i s c}, V i s → (∀ j, j < 8 → byteOf s.r8 j = f (32 * i + j) ∧ byteOf s.di j = f (32 * i + (8 + j))) → (∀ j, j < 16 → f (32 * i + (16 + j)) = filler b) →
    (∀ t, L i t → Same s t → Run code W Q c t) → Run code W Q (pairI.map .i ++ c) s
  half : ∀ {i s c}, V i s → Rd W s.cx 16 → s.cx < 281474976710656 → (∀ j, j < 16 → s.m (s.cx + j) = f (32 * i + j)) → (∀ j, j < 16 → f (32 * i + (16 + j)) = filler b) →
    (∀ t, L i t → Same s t → Run code W Q c t) → Run code W Q (halfI.map .i ++ c) s
  load : ∀ {i s c}, V i s → Rd W s.cx 32 → s.cx < 281474976710656 → (∀ j, j < 32 → s.m (s.cx + j) = f (32 * i + j)) →
    (∀ t, L i t → Same s t → Run code W Q c t) → Run code W Q (.i load :: c) s
  row : ∀ {i s c}, L i s → 32 * i ≤ 281474976710656 → (∀ t, V (i + 1) t → Same s t → Run code W Q c t) → Run code W Q (rowI.map .i ++ c) s
  /-- `V` and `L` are only about the vector registers. -/
  same : ∀ {i s t}, V i s → Vecs s t → V i t
  same' : ∀ {i s t}, L i s → Vecs s t → L i t

variable {W : World} {Q : St → Prop} {code : Lab → List (Ln Lab)} {c : List (Ln Lab)} {b : Bool} {pairI halfI rowI : List I} {load : I} {f F : Nat → Byte} {V L : Nat → St → Prop} {B n : Nat}

/-- What stays the same from the last bytes to the sums. -/
structure Kept (s t : St) : Prop where
  ax : t.ax = s.ax
  m : t.m = s.m
  rt : t.rt = s.rt
theorem Kept.trans {s t u : St} (h : Kept s t) (k : Kept t u) : Kept s u := ⟨k.ax.trans h.ax, k.m.trans h.m, k.rt.trans h.rt⟩
theorem _root_.Minlz.Simd.Count.Same.kept {s t : St} (h : Same s t) : Kept s t := ⟨h.r .ax, h.m, h.rt⟩

/-- `bx` is `K` below 0. -/
def Neg (b : Bool) (K : Nat) (s : St) : Prop := b = true → s.bx = (W64 - K) % W64

theorem rows_ok (H : Shape code b pairI halfI load rowI) (D : Does W Q code b pairI halfI load rowI F V L) {s0 : St} {M K : Nat} (lo : W.slo = B) (hi : B + n ≤ W.shi) (top : B + n < 281474976710656) (hM : 32 * M < 281474976710700)
    (e : ∀ t, V M t → Kept s0 t → Neg b K t → Run code W Q (code .sums) t) (ld : ∀ i j, i < M → n = 32 * (M - i) + (n - 32 * (M - i)) → 32 * (M - i) ≤ n → j < 32 → s0.m (B + (n - 32 * (M - i)) + j) = F (32 * i + j)) :
    ∀ (d i : Nat) (s : St), M - i = d → i ≤ M → 32 * (M - i) ≤ n → V i s → s.dx = 32 * (M - i) → s.cx = B + (n - 32 * (M - i)) → Kept s0 s → Neg b K s → Run code W Q (code .rows) s := by
  have loop : ∀ (d i : Nat) (s : St), M - i = d → i < M → 32 * (M - i) ≤ n → V i s → s.dx = 32 * (M - i) → s.cx = B + (n - 32 * (M - i)) → Kept s0 s → Neg b K s → Run code W Q (code .loop) s := by
    intro d
    induction d with
    | zero => intro i s h h'; omega
    | succ d ih =>
    intro i s hd hi' hn v dx cx k g
    rw [H.loop]
    refine D.load v (.inr (.inl ⟨by omega, by omega⟩)) (by omega) (fun j hj => by rw [k.m, cx]; exact ld i j hi' (by omega) hn hj) fun t l e1 => ?_
    refine D.row l (by omega) fun u v' e2 => ?_
    have a1 := (e2.r .dx).trans (e1.r .dx); have a2 := (e2.r .cx).trans (e1.r .cx); have a3 := (e2.r .bx).trans (e1.r .bx); dsimp only [St.get] at a1 a2 a3
    have k' := (k.trans e1.kept).trans e2.kept
    have g' : Neg b K u := fun h => a3.trans (g h)
    x1; x1; xj h
    · exact ih (i + 1) _ (by omega) (by omega) (by omega) (D.same v' ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩) (by dsimp only; omega) (by dsimp only; omega) ⟨k'.ax, k'.m, k'.rt⟩ g'
    · obtain rfl : M = i + 1 := by omega
      exact .jmp (e _ (D.same v' ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩) ⟨k'.ax, k'.m, k'.rt⟩ g')
  intro d i s hd hi' hn v dx cx k g
  rw [H.rows]
  x1; xj h
  · obtain rfl : M = i := by omega
    exact e _ (D.same v ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩) ⟨k.ax, k.m, k.rt⟩ g
  · exact .jmp (loop d i _ hd (by omega) hn (D.same v ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩) dx cx ⟨k.ax, k.m, k.rt⟩ g)

/-- What loading the last bytes changes. -/
structure Tmp (s t : St) : Prop where
  ax : t.ax = s.ax
  cx : t.cx = s.cx
  dx : t.dx = s.dx
  bx : t.bx = s.bx
  si : t.si = s.si
  r11 : t.r11 = s.r11
  v : Vecs s t
  m : t.m = s.m
  rt : t.rt = s.rt
theorem Tmp.trans {s t u : St} (h : Tmp s t) (k : Tmp t u) : Tmp s u :=
  ⟨k.ax.trans h.ax, k.cx.trans h.cx, k.dx.trans h.dx, k.bx.trans h.bx, k.si.trans h.si, k.r11.trans h.r11,
    ⟨k.v.x0.trans h.v.x0, k.v.x1.trans h.v.x1, k.v.x2.trans h.v.x2, k.v.x3.trans h.v.x3, k.v.x4.trans h.v.x4, k.v.x5.trans h.v.x5, k.v.v.trans h.v.v⟩, k.m.trans h.m, k.rt.trans h.rt⟩
macro "tmp" : tactic => `(tactic| exact ⟨rfl, rfl, rfl, rfl, rfl, rfl, ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩, rfl, rfl⟩)
section
variable {s : St} {a r : Nat}
theorem load1_ok (di : s.di = a) (si : s.si = r) (lo : W.slo ≤ a) (hi : a + r ≤ W.shi) (top : a + r < 281474976710656) (h : 1 ≤ r) (h' : r < 4)
    (k : ∀ t, Tmp s t → Loaded s.m a r 0 t.r8 0 → Run code W Q c t) : Run code W Q (load1.map .i ++ c) s := by
  simp only [load1, List.map_cons, List.map_nil, List.cons_append, List.nil_append]
  xs
  exact k _ (by tmp) (by dsimp only; rw [di, si, show a + r - 1 = a + (r - 1) by omega]; exact loaded1 h h' (by omega) (by omega))
theorem load4_ok (di : s.di = a) (si : s.si = r) (lo : W.slo ≤ a) (hi : a + r ≤ W.shi) (top : a + r < 281474976710656) (h : 4 ≤ r) (h' : r < 8)
    (k : ∀ t, Tmp s t → Loaded s.m a r 0 t.r8 0 → Run code W Q c t) : Run code W Q (load4.map .i ++ c) s := by
  simp only [load4, List.map_cons, List.map_nil, List.cons_append, List.nil_append]
  xs
  exact k _ (by tmp) (by dsimp only; rw [di, si, show a + r - 4 = a + (r - 4) by omega]; exact loaded4 h h' (by omega))
theorem load8_ok (di : s.di = a) (si : s.si = r) (lo : W.slo ≤ a) (hi : a + r ≤ W.shi) (top : a + r < 281474976710656) (h : 8 ≤ r) (h' : r < 16)
    (k : ∀ t, Tmp s t → Loaded s.m a r 0 t.r8 t.di → Run code W Q c t) : Run code W Q (load8.map .i ++ c) s := by
  simp only [load8, List.map_cons, List.map_nil, List.cons_append, List.nil_append]
  xs
  exact k _ (by tmp) (by dsimp only; rw [di, si, show a + r - 8 = a + (r - 8) by omega]; exact loaded8 h h' (by omega))
theorem fillL_ok (si : s.si = r) (h : r < 8) (one : b = true → s.r11 = 72340172838076673) {m : Nat → Byte} (l : Loaded m a r 0 s.r8 0)
    (k : ∀ t, Tmp s t → Loaded m a r (filler b) t.r8 t.di → Run code W Q c t) : Run code W Q ((fillL b).map .i ++ c) s := by
  cases b <;> simp only [fillL, Bool.false_eq_true, ite_true, ite_false, List.map_cons, List.map_nil, List.cons_append, List.nil_append] <;> xs
  · exact k _ (by tmp) l
  · exact k _ (by tmp) (by dsimp only; rw [si, one rfl]; exact l.fillL h (by omega))
theorem fillH_ok (si : s.si = r) (h : 8 ≤ r) (h' : r < 16) (one : b = true → s.r11 = 72340172838076673) {m : Nat → Byte} (l : Loaded m a r 0 s.r8 s.di)
    (k : ∀ t, Tmp s t → Loaded m a r (filler b) t.r8 t.di → Run code W Q c t) : Run code W Q ((fillH b).map .i ++ c) s := by
  cases b <;> simp only [fillH, Bool.false_eq_true, ite_true, ite_false, List.map_cons, List.map_nil, List.cons_append, List.nil_append]
  · exact k _ (by tmp) l
  · xs
    exact k _ (by tmp) (by dsimp only; rw [si, one rfl]; exact l.fillH h h' (by omega))
end

/-- From where the last bytes are split off to the sums: all rows have been counted. -/
theorem stream_ok {s : St} (H : Shape code b pairI halfI load rowI) (D : Does W Q code b pairI halfI load rowI (wide f n (filler b)) V L)
    (lo : W.slo = B) (hi : B + n ≤ W.shi) (top : B + n < 281474976710656) (hf : ∀ k, k < n → s.m (B + k) = f k) (v : V 0 s) (cx : s.cx = B) (dx : s.dx = n) (bx : b = true → s.bx = 0)
    (e : ∀ t, V (rows32 n) t → Kept s t → Neg b (32 * rows32 n - n) t → Run code W Q (code .sums) t) : Run code W Q (firstI b) s := by
  have hp : pad n ≤ 1 := pad_le
  have hM : rows32 n = pad n + n / 16 % 2 + n / 32 := rfl
  have np : 16 * (n / 16) + 16 * pad n = n + (16 * pad n - n % 16) ∧ n % 16 ≤ 16 * pad n := by unfold pad; split <;> omega
  -- From the first 16 bytes on.
  have half : ∀ u : St, V (pad n) u → u.cx = B → u.dx = 16 * (n / 16) → Kept s u → Neg b (32 * pad n - n % 16) u → Run code W Q (code .row16) u := by
    intro u v cx dx k g
    have rest := fun t v cx dx k g => rows_ok (s0 := s) (K := 32 * rows32 n - n) (n := 16 * (n / 16)) (M := rows32 n) H D lo (by omega) (by omega) (by omega) e (fun i j h h1 h2 hj => by
      have r := wide_rest (f := f) (n := n) (c := filler b) (32 * (i - (pad n + n / 16 % 2)) + j)
      rw [show 32 * (pad n + n / 16 % 2) + (32 * (i - (pad n + n / 16 % 2)) + j) = 32 * i + j by omega] at r
      rw [r, Nat.add_assoc, hf _ (by omega)]; congr 1; omega) _ (pad n + n / 16 % 2) t rfl (by omega) (by omega) v cx dx k g
    have b16 : 16 * (n / 16) &&& 16 = 0 ↔ n / 16 % 2 = 0 := by
      have h1 : (16 * (n / 16) &&& 16) / 2 ^ 4 = n / 16 % 2 := by rw [Nat.and_div_two_pow, show 16 * (n / 16) / 2 ^ 4 = n / 16 by omega, show 16 / 2 ^ 4 = 1 from rfl, Nat.and_one_is_mod]
      have h2 : (16 * (n / 16) &&& 16) % 2 ^ 4 = 0 := by rw [Nat.and_mod_two_pow, show 16 % 2 ^ 4 = 0 from rfl, Nat.and_zero]
      omega
    rw [H.half]
    x1; xj h <;> rw [dx, b16] at h
    · refine rest _ (by rw [h]; exact D.same v ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩) (by dsimp only; omega) (by dsimp only; omega) ⟨k.ax, k.m, k.rt⟩ fun x => ?_
      have := g x; dsimp only; omega
    have h : n / 16 % 2 = 1 := by omega
    refine D.half (i := pad n) (D.same v ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩) (.inr (.inl ⟨by dsimp only; omega, by dsimp only; omega⟩)) (by dsimp only; omega) (fun j hj => ?_) (fun j hj => ?_) fun t l e1 => ?_
    · dsimp only; rw [wide_half h (by omega), ite_eq_left hj, k.m, cx, hf _ (by omega)]
    · rw [wide_half h (by omega), ite_eq_right (by omega)]
    have a1 := e1.r .dx; have a2 := e1.r .cx; have a3 := e1.r .bx; dsimp only [St.get] at a1 a2 a3
    have k1 : Kept s t := k.trans ⟨e1.r .ax, e1.m, e1.rt⟩
    -- With the change of `bx`.
    have go : ∀ t', Vecs t t' → t'.dx = t.dx → t'.cx = t.cx → Kept t t' → Neg b (32 * (pad n + 1) - n % 16 - 16) t' →
        Run code W Q (rowI.map .i ++ [.i (.add .q .cx .cx (.i 16)), .i (.subs .dx .dx (.i 16)), .jmp .rows]) t' := by
      intro t' vv d1 c1 k2 g'
      refine D.row (D.same' l vv) (by omega) fun u' v' e2 => ?_
      have b1 := e2.r .dx; have b2 := e2.r .cx; have b3 := e2.r .bx; dsimp only [St.get] at b1 b2 b3
      have k3 := (k1.trans k2).trans e2.kept
      x1; x1
      refine .jmp (rest _ (by rw [h]; exact D.same v' ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩) (by dsimp only; omega) (by dsimp only; omega) ⟨k3.ax, k3.m, k3.rt⟩ fun x => ?_)
      have := g' x; dsimp only; omega
    cases b with
    | false =>
      simp only [less, Bool.false_eq_true, ite_false, List.map_nil, List.nil_append]
      exact go t ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩ rfl rfl ⟨rfl, rfl, rfl⟩ fun x => by cases x
    | true =>
      simp only [less, ite_true, List.map_cons, List.map_nil, List.cons_append, List.nil_append]
      refine Run.i trivial ?_; run_next
      refine go _ ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩ rfl rfl ⟨rfl, rfl, rfl⟩ fun x => ?_
      have := g x; dsimp only; omega
  rw [firstI]
  x1; x1; xj h
  · have p : pad n = 0 := ite_eq_left (by omega)
    refine half _ (by rw [p]; exact D.same v ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩) cx (by dsimp only; omega) ⟨rfl, rfl, rfl⟩ fun x => ?_
    have := bx x; dsimp only; omega
  have hr : n % 16 ≠ 0 := by omega
  have p : pad n = 1 := ite_eq_right hr
  have r16 := Nat.mod_lt n (show 0 < 16 by decide)
  x1; x1
  -- With the row in two registers.
  have tail : ∀ t, Vecs s t → Kept s t → t.cx = B → t.dx = 16 * (n / 16) → Neg b (32 - n % 16) t → Loaded s.m (B + 16 * (n / 16)) (n % 16) (filler b) t.r8 t.di → Run code W Q (code .tail) t := by
    intro t vv k cx dx g l
    rw [H.tail]
    have at_ : ∀ j, j < 16 → (if j < n % 16 then s.m (B + 16 * (n / 16) + j) else filler b) = wide f n (filler b) (32 * 0 + j) := fun j hj => by
      rw [Nat.mul_zero, Nat.zero_add, wide_last hr (by omega)]; split
      · rw [Nat.add_assoc, hf _ (by omega)]
      · rfl
    refine D.pair (i := 0) (D.same v vv) (fun j hj => ⟨(l j hj).1.trans (at_ j (by omega)), (l j hj).2.trans (at_ (8 + j) (by omega))⟩) (fun j hj => by
      rw [Nat.mul_zero, Nat.zero_add, wide_last hr (by omega), ite_eq_right (by omega)]) fun t' l' e1 => ?_
    refine D.row l' (by omega) fun u v' e2 => .jmp (half u (by rw [p]; exact v') ?_ ?_ ((k.trans e1.kept).trans e2.kept) fun x => ?_)
    · exact ((e2.r .cx).trans (e1.r .cx)).trans cx
    · exact ((e2.r .dx).trans (e1.r .dx)).trans dx
    · rw [p]; exact ((e2.r .bx).trans (e1.r .bx)).trans (g x)
  have loads : ∀ t, Vecs s t → Kept s t → t.cx = B → t.dx = 16 * (n / 16) → t.di = B + 16 * (n / 16) → t.si = n % 16 → Neg b (32 - n % 16) t → (b = true → t.r11 = 72340172838076673) →
      Run code W Q (.i (.cmp .q .si (.i 8)) :: .jcc .ae .tail8 :: .i (.cmp .q .si (.i 4)) :: .jcc .ae .tail4 :: (load1.map .i ++ ((fillL b).map .i ++ [.jmp .tail]))) t := by
    intro t vv k cx dx di si g one
    have done : ∀ {t' u : St}, Tmp t' u → Vecs s t' → Kept s t' → t'.cx = B → t'.dx = 16 * (n / 16) → Neg b (32 - n % 16) t' → Loaded s.m (B + 16 * (n / 16)) (n % 16) (filler b) u.r8 u.di → Run code W Q (code .tail) u :=
      fun T vv k cx dx g l => tail _ ⟨T.v.x0.trans vv.x0, T.v.x1.trans vv.x1, T.v.x2.trans vv.x2, T.v.x3.trans vv.x3, T.v.x4.trans vv.x4, T.v.x5.trans vv.x5, T.v.v.trans vv.v⟩ (k.trans ⟨T.ax, T.m, T.rt⟩)
        (T.cx.trans cx) (T.dx.trans dx) (fun x => T.bx.trans (g x)) l
    x1; xj h8
    · rw [H.eight]
      refine load8_ok di si (by omega) (by omega) (by omega) (by omega) r16 fun u T l => ?_
      refine fillH_ok (T.si.trans si) (by omega) r16 (fun x => T.r11.trans (one x)) l fun w T' l' => .jmp ?_
      rw [show ({ t with zf := _, cf := _, lf := _ } : St).m = s.m from k.m] at l'
      exact done (T.trans T') ⟨vv.x0, vv.x1, vv.x2, vv.x3, vv.x4, vv.x5, vv.v⟩ ⟨k.ax, k.m, k.rt⟩ cx dx g l'
    x1; xj h4
    · rw [H.four]
      refine load4_ok di si (by omega) (by omega) (by omega) (by omega) (by omega) fun u T l => ?_
      refine fillL_ok (T.si.trans si) (by omega) (fun x => T.r11.trans (one x)) l fun w T' l' => .jmp ?_
      rw [show ({ t with zf := _, cf := _, lf := _ } : St).m = s.m from k.m] at l'
      exact done (T.trans T') ⟨vv.x0, vv.x1, vv.x2, vv.x3, vv.x4, vv.x5, vv.v⟩ ⟨k.ax, k.m, k.rt⟩ cx dx g l'
    · refine load1_ok di si (by omega) (by omega) (by omega) (by omega) (by omega) fun u T l => ?_
      refine fillL_ok (T.si.trans si) (by omega) (fun x => T.r11.trans (one x)) l fun w T' l' => .jmp ?_
      rw [show ({ t with zf := _, cf := _, lf := _ } : St).m = s.m from k.m] at l'
      exact done (T.trans T') ⟨vv.x0, vv.x1, vv.x2, vv.x3, vv.x4, vv.x5, vv.v⟩ ⟨k.ax, k.m, k.rt⟩ cx dx g l'
  cases b with
  | false =>
    simp only [Bool.false_eq_true, ite_false, List.map_nil, List.nil_append]
    exact loads _ ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩ ⟨rfl, rfl, rfl⟩ cx (by dsimp only; omega) (by dsimp only; omega) (by dsimp only; omega) (fun x => by cases x) (fun x => by cases x)
  | true =>
    simp only [ite_true, List.map_cons, List.map_nil, List.cons_append, List.nil_append]
    refine Run.i trivial ?_; run_next
    refine Run.i trivial ?_; run_next
    refine loads _ ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩ ⟨rfl, rfl, rfl⟩ cx (by dsimp only; omega) (by dsimp only; omega) (by dsimp only; omega) (fun _ => by dsimp only; omega) (fun _ => rfl)
end Minlz.Simd.Count.AMD64.Record
