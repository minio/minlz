import Minlz.Simd.AVX512.Exec
import Minlz.Simd.AVX512.Check
/-! The copies of the loops with AVX-512: what holds between their parts, a load and a store, and the loops for what is long. -/
namespace Minlz.Simd.AVX512
open Minlz.Asm Minlz.AMD64
set_option maxHeartbeats 1000000
set_option linter.unusedSimpArgs false

/-! ### Registers -/
/-- What does not change during a batch but for the number `i` of the operation. -/
structure Par where
  (fl : Bool) (W : World) (A : Adrs) (c : Chunk) (N k n : Nat) (p : Pos) (nr i : Nat)
/-- The registers that all parts of an operation keep: `L` literals are read, `D` bytes are written, `S` is the last offset in loops for differences, and
`X` escapes are read, which loops for many of them do not count. It is about numbers, so that it still holds as it is when other registers change. -/
structure Rg (dl mn : Bool) (q : Par) (L D S X : Nat) (ax bx cx dx di x si f4 rt : Nat) (g : Fin 26 → Nat) (zs : Zs) : Prop where
  ax : ax = q.n
  bx : bx = q.A.tok + q.k
  cx : cx = q.W.lo
  dx : dx = q.A.lit + L
  di : di = D
  ix : x = q.i
  si : dl = true → si = S
  f4 : f4 = q.A.tok + q.N
  g0 : g 0 = (go q.c q.k q.n q.p).bit
  g2 : g 2 = q.A.ll + (go q.c q.k q.n q.p).ll
  g3 : g 3 = q.A.sym + (go q.c q.k q.n q.p).sym
  g4 : g 4 = q.A.raw
  g5 : g 5 = q.nr
  rt : rt = q.A.esc + if mn then (go q.c q.k q.n q.p).esc else X
  const : Const q.fl zs.z
  last : ∀ i, i < 16 → el 32 (zs.z 0) i = BitVec.ofNat 32 (go q.c q.k q.n q.p).last
  arr : ∀ i, i < q.n → le zs.a (64 + 4 * i) 4 = offv q.fl q.c q.k q.p i
  lens : Lens mn q.c q.k q.n q.p zs.a
@[reducible] def RgS (dl mn : Bool) (q : Par) (L D S X : Nat) (s : St) : Prop := Rg dl mn q L D S X s.ax s.bx s.cx s.dx s.di (ix dl s) s.si s.f4 s.rt s.g s.zs
section
variable {dl mn : Bool} {q : Par} {L D S X ax bx cx dx di x si f4 rt : Nat} {g : Fin 26 → Nat} {zs : Zs}
theorem Rg.zr (h : Rg dl mn q L D S X ax bx cx dx di x si f4 rt g zs) {r : Fin 32} {y : BitVec 512} (hr : 13 ≤ r.val ∧ (q.fl = true → r.val ≠ 14)) :
    Rg dl mn q L D S X ax bx cx dx di x si f4 rt g (zs.setz r y) :=
  { h with const := h.const.setz hr, last := fun i hi => by rw [setz_ne (show (0 : Fin 32) ≠ r from fun e => by subst e; exact absurd hr.1 (by decide))]; exact h.last i hi }
theorem Rg.z13 (h : Rg dl mn q L D S X ax bx cx dx di x si f4 rt g zs) {y : BitVec 512} : Rg dl mn q L D S X ax bx cx dx di x si f4 rt g (zs.setz 13 y) := h.zr ⟨by decide, fun _ => by decide⟩
/-- Further on in the operation. -/
theorem Rg.to (h : Rg dl mn q L D S X ax bx cx dx di x si f4 rt g zs) {L' D' S' X' dx' di' si' rt' : Nat} (e1 : dx' = q.A.lit + L') (e2 : di' = D') (e3 : dl = true → si' = S')
    (e4 : rt' = q.A.esc + if mn then (go q.c q.k q.n q.p).esc else X') : Rg dl mn q L' D' S' X' ax bx cx dx' di' x si' f4 rt' g zs := { h with dx := e1, di := e2, si := e3, rt := e4 }
end
/-- What the registers are for: the number of literals, the offset, the token and then the length of the match, where the match copies from, and where the pattern table is. -/
@[reducible] def LR : Bool → Bool → R | true, _ => .si | false, false => .r9 | false, true => .r8
@[reducible] def OR : Bool → Bool → R | false, true => .r9 | _, _ => .r10
@[reducible] def MR : Bool → R | true => .r9 | false => .r8
@[reducible] def BR : Bool → Bool → R | true, _ => .r11 | false, false => .r9 | false, true => .r10
/-- The register with the number of the operation. -/
@[reducible] def XR : Bool → R | true => .r8 | false => .si
@[reducible] def TP : Bool → R | true => .r12 | false => .r11

/-- The registers for the number of blocks that are left of a long copy, and for where they come from and go to. -/
@[reducible] def CL : Bool → Bool → R | _, false => .r10 | false, true => .r9 | true, true => .r11
@[reducible] def SL : Bool → Bool → R | true, true => .r12 | _, _ => .r11
@[reducible] def DL : Bool → Bool → R | true, true => .r13 | _, _ => .r12
/-- Shows which registers these are; and `omega` for a goal about them. -/
macro "rn" : tactic => `(tactic| try dsimp only [St.get, ix, LR, OR, MR, BR, TP, XR, CL, SL, DL, Bool.and_true, Bool.and_false] at *)
macro "og" : tactic => `(tactic| ((try dsimp only [St.get, ix, LR, OR, MR, BR, TP, XR, CL, SL, DL]) <;> omega))

/-- The labels of the loop that clamps, or of the one that does not. -/
@[reducible] def cq : Bool → Lab → Lab
  | false, l => l
  | true, .loop => .c_loop | true, .check => .c_check | true, .pattern => .c_pattern | true, .litback => .c_litback | true, .next => .c_next | true, .litlong => .c_litlong
  | true, .litloop => .c_litloop | true, .long => .c_long | true, .longok => .c_longok | true, .longloop => .c_longloop | true, .slow => .c_slow | true, .slowlong => .c_slowlong
  | true, .slowloop => .c_slowloop | true, .dadd => .c_dadd | true, .dpattern => .c_dpattern | true, .raised => .c_raised | true, .raise => .c_raise | true, .raiseml => .c_raiseml
  | true, .stop => .c_stop | true, .longlooplast => .c_longlooplast | true, .slowlooplast => .c_slowlooplast
  | true, l => l
theorem loopl_eq (cl) : loopl cl = cq cl .loop := by cases cl <;> rfl

/-! ### A load and a store -/
abbrev L := List (Ln Lab)
@[reducible] def a1 (b : R) (d : Nat := 0) : Adr := ⟨b, none, d, 0, .x1⟩
@[reducible] def a2 (b x : R) (d : Nat := 0) : Adr := ⟨b, some x, d, 0, .x1⟩
@[reducible] def mvI (w : Nat) (a b : Adr) (c : L) : L := .i (.avx (.ld w 13 a)) :: .i (.avx (.st w b 13)) :: c
variable {W : World} {A : Adrs} {m0 : Nat → Byte} {Q : St → Prop} {code' : Lab → L} {c' : L} {c : Chunk} {N k n nr : Nat} {p : Pos} {f d cl : Bool} {e : Esc} {F : Pos}
/-- A store of `w` bytes, of which the first `g` are right. -/
theorem st_ok {w g D D' x : Nat} {r : Fin 32} {b : Prop} {m G : Nat → Byte} {a : Adr} {s : St} (hd : s.ea a = D') (w64 : w ≤ 64) (gw : g ≤ w)
    (P : Agb b m s.m G D W.hi x) (h0 : W.lo ≤ D) (h1 : D ≤ D') (h2 : D' + w ≤ W.hi) (h3 : D' ≤ x) (hv : b → Ag m s.m G D W.hi x → ∀ j, j < g → el 8 (s.zs.z r) j = G (D' + j))
    (k : ∀ m', Agb b m m' G D W.hi (D' + g) → Asm.Run code' W Q c' { s with m := m' }) : Asm.Run code' W Q (.i (.avx (.st w a r)) :: c') s := by
  refine .i (show Wr W (s.ea a) w by rw [hd]; exact .inl ⟨by omega, h2⟩) (k _ ?_)
  show Agb b m (put s.m (s.ea a) w (el 8 (s.zs.z r))) _ _ _ _
  rw [hd]
  refine ⟨⟨fun _ _ _ => by omega, fun i hi => ?_⟩, fun x => (P.2 x).stg g h1 h2 h3 gw (hv x (P.2 x))⟩
  simp only [put]; rw [ite_eq_right (by omega)]; exact P.1.same i hi
theorem mv_ok {w g S D D' x : Nat} {b : Prop} {m G : Nat → Byte} {a a' : Adr} {s : St} (hs : s.ea a = S) (hd : s.ea a' = D') (w64 : w ≤ 64) (gw : g ≤ w) (r : Rd W S w)
    (P : Agb b m s.m G D W.hi x) (h0 : W.lo ≤ D) (h1 : D ≤ D') (h2 : D' + w ≤ W.hi) (h3 : D' ≤ x) (hv : b → Ag m s.m G D W.hi x → ∀ j, j < g → s.m (S + j) = G (D' + j))
    (k : ∀ m' y, Agb b m m' G D W.hi (D' + g) → Asm.Run code' W Q c' { s with zs := s.zs.setz 13 y, m := m' }) : Asm.Run code' W Q (mvI w a a' c') s := by
  refine .i (show Rd W (s.ea a) w by rw [hs]; exact r) (st_ok (s := s.setz 13 (vec w fun i => s.m (s.ea a + i))) hd w64 gw P h0 h1 h2 h3 (fun x y j hj => ?_) fun m' h => k m' _ h)
  rw [setz_same, el_vec (by omega), ite_eq_left (by omega), hs]; exact hv x y j hj

/-- A loop that ends after `T` rounds. -/
theorem rounds {l l' : Lab} (I : Nat → St → Prop) (T : Nat)
    (body : ∀ j s, j < T → I j s → (∀ u, I (j + 1) u → Asm.Run code' W Q (code' (if j + 1 < T then l else l')) u) → Asm.Run code' W Q (code' l) s)
    (done : ∀ u, I T u → Asm.Run code' W Q (code' l') u) : ∀ x j s, j + x = T → 0 < x → I j s → Asm.Run code' W Q (code' l) s := by
  intro x
  induction x with
  | zero => intro j s _ h; omega
  | succ x ih =>
    intro j s hj _ h
    refine body j s (by omega) h fun u hu => ?_
    by_cases h : j + 1 < T
    · rw [ite_eq_left h]; exact ih (j + 1) u (by omega) (by omega) hu
    · rw [ite_eq_right h]; exact done u (by rw [show T = j + 1 by omega]; exact hu)

/-- The tables: `simdOffTab`, which only the check for room reads, `simdPermTab`, whose rows have for each of 32 bytes the byte that it copies, and two that become constants. -/
structure Tabs (W : World) (m0 : Nat → Byte) : Prop extends Simd.AMD64.OffTab W m0 where
  pat : ∀ r, r ≤ 32 → W.ro (W.glob 1 + 32 * r) 32
  patv : ∀ r j, r ≤ 32 → j < 32 → (m0 (W.glob 1 + 32 * r + j)).toNat = Simd.ix r j
  low : W.ro (W.glob 2) 16
  lowv : ∀ j, j < 16 → m0 (W.glob 2 + j) = BitVec.ofNat 8 (j / 4 * 4)
  iota : W.ro (W.glob 3) 64
  iotav : ∀ i, i < 16 → le m0 (W.glob 3 + 4 * i) 4 = i
/-- A load from a buffer that is only read. -/
macro "zl" h:term : tactic => `(tactic|
  (refine Run.i ?_ ?_
   · zr_ok; nw; exact Or.inr (Or.inr $h)
   zr_next
   nw))
/-- Where a load or a store is. -/
macro "ad" : tactic => `(tactic| (dsimp only [St.ea, St.get, St.idx, Sc.mul]; nw; omega))
/-- 32 bytes that a row of the table picks of the `r` bytes before the output. -/
theorem el_pat {i : BitVec 512} {y : Nat → Byte} {r j : Nat} (hj : j < 32) (hr : r ≤ 32) (h : (el 8 i j).toNat = Simd.ix r j) : el 8 (perm 8 32 i (vec 32 y)) j = y (Simd.ix r j) := by
  have : Simd.ix r j < 32 := by
    unfold Simd.ix; split
    · decide
    · have := Nat.mod_lt j (show 0 < r by omega); omega
  rw [perm, el_els (by decide) (by decide) hj, h, Nat.mod_eq_of_lt this, el_vec (by omega), ite_eq_left this]
end Minlz.Simd.AVX512
