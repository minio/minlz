import Minlz.Simd.AVX512.EntDesc
import Minlz.Simd.AVX512.Matches
import Minlz.Simd.AMD64.Delta
/-! The AVX-512 loops for blocks with a phrase book: the literals of an operation. -/
namespace Minlz.Simd.AVX512
open Minlz.Asm Minlz.AMD64
open Minlz.Simd.Ent (Book isE)
set_option maxHeartbeats 1000000
set_option linter.unusedSimpArgs false

/-! ### Registers -/
/-- What does not change during a batch but for the number `i` of the operation: the batch begins with operation `k`, at `p`, and `lim` is the end less 128. -/
structure EPar where
  (W : World) (A : Adrs) (c : Chunk) (b : Book) (m0 : Nat → Byte) (N k n : Nat) (p : Pos) (nr bk dir lim i : Nat)
/-- What the directory has for the entry of operation `i` of the batch, or 0. -/
def EPar.desc (q : EPar) (i : Nat) : Nat := if isE q.c q.k i then le q.m0 (q.dir + 4 * Ent.num q.c (q.c.tok (q.k + i)).toNat (Ent.go q.b q.c q.k i q.p)) 4 else 0
/-- The arrays, once the entries are looked up. -/
structure Looked (d : Bool) (q : EPar) (a : Nat → Byte) : Prop where
  off : ∀ i, i < q.n → le a (64 + 4 * i) 4 = (Ent.go q.b q.c q.k (i + 1) q.p).last
  desc : ∀ i, i < q.n → le a (576 + 4 * i) 4 = q.desc i
  lit : ∀ i, i < q.n → le a (320 + 2 * i) 2 = (litLen q.c (q.c.tok (q.k + i)).toNat (Ent.go q.b q.c q.k i q.p)).1
  mat : ∀ i, i < q.n → le a (448 + 2 * i) 2 = if (q.c.tok (q.k + i)).toNat < 136 then (matchLen q.c (q.c.tok (q.k + i)).toNat (Ent.go q.b q.c q.k i q.p)).1 else 0
  tok : ∀ i, i < q.n → le a (1088 + i) 1 = if (q.c.tok (q.k + i)).toNat < 136 then (q.c.tok (q.k + i)).toNat else 0
  last : d = false → le a 1160 4 = q.p.last
/-- The number of the operation has no part in it. -/
theorem Looked.at {d : Bool} {q : EPar} {a : Nat → Byte} {i : Nat} (h : Looked d q a) : Looked d { q with i := i } a := ⟨h.off, h.desc, h.lit, h.mat, h.tok, h.last⟩
/-- The slots, the constants, and the arrays, for the next batch and for all operations of this one. -/
structure Slot (d : Bool) (q : EPar) (f0 f3 f4 : Nat) (g : Fin 26 → Nat) (zs : Zs) : Prop where
  f0 : f0 = q.A.esc + (Ent.go q.b q.c q.k q.n q.p).esc
  f3 : f3 = q.W.tlo
  f4 : f4 = q.A.tok + q.N
  g0 : g 0 = (Ent.go q.b q.c q.k q.n q.p).bit
  g1 : g 1 = (q.bk + 18446744073709551616 - q.W.lo) % 18446744073709551616
  g2 : g 2 = q.A.ll + (Ent.go q.b q.c q.k q.n q.p).ll
  g3 : g 3 = q.A.sym + (Ent.go q.b q.c q.k q.n q.p).sym
  g4 : g 4 = q.A.raw
  g5 : g 5 = q.nr
  g6 : g 6 = q.dir
  g7 : g 7 = q.lim
  const : Const false zs.z
  last : ∀ i, i < 16 → el 32 (zs.z 0) i = BitVec.ofNat 32 (Ent.go q.b q.c q.k q.n q.p).last
  arr : Looked d q zs.a
/-- The registers that all parts of an operation keep, `L` literals being read, `D` bytes written, and `S` the last offset in loops for differences. `bo` is how far the phrase book is from `dst`. -/
structure Eg (d : Bool) (q : EPar) (L D S : Nat) (ax bx cx dx di x bo si f0 f3 f4 : Nat) (g : Fin 26 → Nat) (zs : Zs) : Prop where
  ax : ax = q.n
  bx : bx = q.A.tok + q.k
  cx : cx = q.W.lo
  dx : dx = q.A.lit + L
  di : di = D
  ix : x = q.i
  bo : bo = (q.bk + 18446744073709551616 - q.W.lo) % 18446744073709551616
  si : d = true → si = S
  sl : Slot d q f0 f3 f4 g zs
/-- The registers with the number of the operation, and with where the phrase book is. -/
@[reducible] def eX : Bool → R | false => .si | true => .r9
@[reducible] def eB : Bool → R | false => .r9 | true => .r10
@[reducible] def EgS (d : Bool) (q : EPar) (L D S : Nat) (s : St) : Prop := Eg d q L D S s.ax s.bx s.cx s.dx s.di (s.get (eX d)) (s.get (eB d)) s.si s.f0 s.f3 s.f4 s.g s.zs
section
variable {d : Bool} {q : EPar} {L D S ax bx cx dx di x bo si f0 f3 f4 : Nat} {g : Fin 26 → Nat} {zs : Zs}
theorem Slot.zr (h : Slot d q f0 f3 f4 g zs) {r : Fin 32} {y : BitVec 512} (hr : r = 13 ∨ r = 14) : Slot d q f0 f3 f4 g (zs.setz r y) :=
  { h with const := h.const.setz (by rcases hr with rfl | rfl <;> exact ⟨by decide, fun h => by cases h⟩), last := fun i hi => by rw [setz_ne (by rcases hr with rfl | rfl <;> decide)]; exact h.last i hi }
theorem Eg.z13 (h : Eg d q L D S ax bx cx dx di x bo si f0 f3 f4 g zs) {y : BitVec 512} : Eg d q L D S ax bx cx dx di x bo si f0 f3 f4 g (zs.setz 13 y) := { h with sl := h.sl.zr (.inl rfl) }
theorem Eg.z14 (h : Eg d q L D S ax bx cx dx di x bo si f0 f3 f4 g zs) {y : BitVec 512} : Eg d q L D S ax bx cx dx di x bo si f0 f3 f4 g (zs.setz 14 y) := { h with sl := h.sl.zr (.inr rfl) }
theorem Eg.to (h : Eg d q L D S ax bx cx dx di x bo si f0 f3 f4 g zs) {L' D' S' dx' di' si' : Nat} (e1 : dx' = q.A.lit + L') (e2 : di' = D') (e3 : d = true → si' = S') :
    Eg d q L' D' S' ax bx cx dx' di' x bo si' f0 f3 f4 g zs := { h with dx := e1, di := e2, si := e3 }
end
/-- For the number of literals, the offset, where the match copies from, its length and before that the token of a flat block, and what the directory has. -/
@[reducible] def eL : Bool → Bool → R | false, false => .r10 | true, true => .r12 | _, _ => .r11
@[reducible] def eO : Bool → Bool → R | false, false => .r11 | true, true => .r13 | _, _ => .r12
@[reducible] def eS : Bool → Bool → R | false, true => .r13 | true, false => .r11 | _, _ => .r12
@[reducible] def eM : Bool → R | false => .r10 | true => .r11
@[reducible] def eG : Bool → R | false => .r13 | true => .r14
/-- For the source and the destination of a long match, and for a long copy of literals the check for room, the number of blocks that are left, the source and the destination. -/
@[reducible] def sR : Bool → R | false => .r14 | true => .r15
@[reducible] def dR : Bool → R | false => .r15 | true => .bp
@[reducible] def lT : Bool → Bool → R | false, false => .r12 | true, true => .r14 | _, _ => .r13
@[reducible] def lC : Bool → Bool → R | false, false => .r12 | true, false => .r13 | _, true => .si
@[reducible] def lS : Bool → R | false => .r13 | true => .r14
@[reducible] def lD : Bool → R | false => .r14 | true => .r15
/-- Shows which registers these are; and `omega` for a goal about them. -/
macro "rne" : tactic => `(tactic| try dsimp only [St.get, eX, eB, eL, eO, eS, eM, eG, sR, dR, lT, lC, lS, lD, cq] at *)
macro "oge" : tactic => `(tactic| ((try dsimp only [St.get, eX, eB, eL, eO, eS, eM, eG, sR, dR, lT, lC, lS, lD]) <;> omega))

/-! ### The listing -/
@[reducible] def litsE (f d cl : Bool) : L := [.i (.avx (.lda 2 (eL f d) (eX d) .x2 320)), .i (.avx (.lda 4 (eO f d) (eX d) .x4 64)), .i (.cmp .q (eL f d) (.i 64)), .jcc .a (cq cl .litlong), .jmp (cq cl .litback)]
@[reducible] def addE (f cl : Bool) : L := .i (.avx (.reg (.bin .addb 512) 13 13 14 0)) :: .i (.avx (.st 64 (a2 .cx .di) 13)) :: litsE f true cl
@[reducible] def clampE (cl : Bool) (r : R) (c : L) : L := if cl then .i (.cmp .q r (.r .di)) :: .i (.csel .a .q r .di r) :: c else c
@[reducible] def refE (f d cl : Bool) : L := match d, f with
  | false, _ => .i (.avx (.st 64 (a2 .cx .di) 13)) :: litsE f false cl
  | true, false => .i (.mov .q .r11 (.r .si)) :: clampE cl .r11 [.i (.mov .q .r12 (.r .di)), .i (.subs .r12 .r12 (.r .r11)), .i (.cmp .q .r11 (.i 32)), .jcc .b (cq cl .dpattern), .i (.avx (.ld 32 14 (a2 .cx .r12))), .jmp (cq cl .dadd)]
  | true, true => .i (.mov .q .r12 (.r .si)) :: .i (.mov .d .r13 (.i 32)) :: .i (.cmp .q .r12 (.r .r13)) :: .i (.csel .b .q .r12 .r13 .r12) ::
      clampE cl .r12 (.i (.mov .q .r13 (.r .di)) :: .i (.subs .r13 .r13 (.r .r12)) :: .i (.avx (.ld 32 14 (a2 .cx .r13))) :: addE true cl)
@[reducible] def headE (f d cl : Bool) : L := (if f then [.i (.avx (.lda 1 (eM d) (eX d) .x1 1088))] else []) ++ .i (.avx (.ld 64 13 (a1 .dx))) :: refE f d cl
theorem ent_head : ∀ rel f d, ent rel f d .loop = headE f d false ∧ ent rel f d .c_loop = .i (.cmp .q .di (.r (.g 7))) :: .jcc .gt .c_stop :: headE f d true := by
  intro rel f d; cases f <;> cases d <;> exact ⟨rfl, rfl⟩
theorem ent_add : ∀ rel cl, ent rel false true (cq cl .dadd) = addE false cl ∧
    ent rel false true (cq cl .dpattern) = [.i (.glob .r13 1), .i (.shl .q .r11 .r11 5), .i (.avx (.ld 32 14 (a2 .r13 .r11))), .i (.avx (.permbm 14 14 (a2 .cx .r12))), .jmp (cq cl .dadd)] := by
  intro rel cl; cases cl <;> exact ⟨rfl, rfl⟩
@[reducible] def litlongE (f d cl : Bool) : L := [.i (.lea .q (lT f d) ⟨.di, some (eL f d), 0, 64, .x1⟩), .i (.cmp .q (lT f d) (.r (.g 7))), .jcc .gt (cq cl .stop), .i (.lea .q (lC f d) ⟨eL f d, none, 0, 1, .x1⟩),
  .i (.shr .q (lC f d) (lC f d) 6), .i (.lea .q (lS f) (a1 .dx 64)), .i (.lea .q (lD f) (a1 .di 64)), .jmp (cq cl .litloop)]
@[reducible] def litloopE (f d cl : Bool) : L := mvI 64 (a1 (lS f)) (a2 .cx (lD f))
  [.i (.add .q (lS f) (lS f) (.i 64)), .i (.add .q (lD f) (lD f) (.i 64)), .i (.dec .q (lC f d)), .jcc .ne (cq cl .litloop), .jmp (cq cl .litback)]
theorem ent_litlong : ∀ rel f d cl, ent rel f d (cq cl .litlong) = litlongE f d cl ∧ ent rel f d (cq cl .litloop) = litloopE f d cl := by
  intro rel f d cl; cases f <;> cases d <;> cases cl <;> exact ⟨rfl, rfl⟩

/-! ### An operation -/
/-- What is known of operation `i` of a batch, which has the token `t` and begins at `e`. All operations end at `F`. -/
structure Enow (q : EPar) (F : Pos) (top : Nat) (f d cl : Bool) (e : Pos) (t : Nat) : Prop where
  E : Env q.W q.A q.N (Ent.cap q.W F)
  H : q.A.Has q.m0 q.c
  T : Tabs q.W q.m0
  lib : ¬ t < 136 → Ent.Lib q.W q.m0 q.b q.bk q.dir
  good : Ent.Good q.c (q.k + q.i) e
  he : e = Ent.go q.b q.c q.k q.i q.p
  ht : t = (q.c.tok (q.k + q.i)).toNat
  nx : Le (Ent.adv q.b q.c t e) F
  hi : q.i < q.n ∧ q.n ≤ 64
  hk : q.k + q.i < q.N
  arr : 1168 ≤ 8 * q.W.arr
  flat : q.c.flat = f
  delta : q.c.delta = d
  pos : 0 < e.len ∧ (f = true → 32 ≤ e.len)
  last : e.last < W64 ∧ 0 < e.last
  lasts : 0 < (Ent.adv q.b q.c t e).last
  /-- Both loops have made sure of this. -/
  room : e.len + 128 ≤ top
  fits : ∀ x, x ≤ top → x ≤ F.len + 64 → x ≤ q.W.hi - q.W.lo
  lim : q.lim + 128 = top
  tb : top < 4611686018427387905
  ncl : cl = false → e.last ≤ e.len ∧ (Ent.adv q.b q.c t e).last ≤ e.len + (litLen q.c t e).1
variable {q : EPar} {m : Nat → Byte} {Q : St → Prop} {e : Pos} {rel f d cl : Bool} {F : Pos} {x o t w top : Nat} {s : St}
/-- The token in its array. -/
@[reducible] def tkv (t : Nat) : Nat := if t < 136 then t else 0
/-- How much of the literals and of the output there is. -/
theorem Enow.lits (O : Enow q F top f d cl e t) : (litLen q.c t e).1 ≤ 288 ∧ e.lit + (litLen q.c t e).1 ≤ F.lit ∧ e.len + (litLen q.c t e).1 ≤ F.len ∧ t ≤ 199 := by
  have a := O.nx.lit; have b := O.nx.len
  have ld := Ent.litd_le q.b q.c t e
  have d1 : e.len + (litLen q.c t e).1 ≤ (Ent.adv q.b q.c t e).len := ld.len
  have d2 : e.lit + (litLen q.c t e).1 ≤ (Ent.adv q.b q.c t e).lit := ld.lit
  have g := O.good.tok; rw [← O.ht] at g
  refine ⟨?_, by omega, by omega, g⟩
  have b255 := (q.c.esc e.esc).isLt
  rw [litLen_eq, length]; split <;> dsimp only <;> omega

/-- `w` bytes are written of the literals of an operation at `e`; `x` is in the register for their number, `o` in the one for the offset, and in flat blocks the token is in the one for it. -/
structure LitE (f d : Bool) (q : EPar) (e : Pos) (m : Nat → Byte) (x o t w : Nat) (s : St) : Prop where
  R : EgS d q e.lit e.len s.si s
  lr : s.get (eL f d) = x
  or : s.get (eO f d) = o
  mr : f = true → s.get (eM d) = tkv t
  P : Agb True m s.m (lit q.W q.c e m) (q.W.lo + e.len) q.W.hi (q.W.lo + e.len + w)

section
variable (O : Enow q F top f d cl e t) (K : Kept q.W q.m0 s.m)
  (gl : ∀ u, 64 < (litLen q.c t e).1 → LitE f d q e s.m (litLen q.c t e).1 (Ent.adv q.b q.c t e).last t 64 u → (d = true → u.si = e.last) → Asm.Run (ent rel f d) q.W Q (ent rel f d (cq cl .litlong)) u)
  (gb : ∀ u, (litLen q.c t e).1 ≤ 64 → LitE f d q e s.m (litLen q.c t e).1 (Ent.adv q.b q.c t e).last t (litLen q.c t e).1 u → Asm.Run (ent rel f d) q.W Q (ent rel f d (cq cl .litback)) u)
include O K gl gb
omit K in
/-- After the first 64 literals. -/
theorem elits_ok {u : St} (R : EgS d q e.lit e.len e.last u) (mr : f = true → u.get (eM d) = tkv t) (P : Agb True s.m u.m (lit q.W q.c e s.m) (q.W.lo + e.len) q.W.hi (q.W.lo + e.len + 64)) :
    Asm.Run (ent rel f d) q.W Q (litsE f d cl) u := by
  have a1 := R.sl.arr.lit q.i O.hi.1; have a2 := R.sl.arr.off q.i O.hi.1
  rw [← O.ht, ← O.he] at a1
  rw [Ent.go_snoc', ← O.ht, ← O.he] at a2
  have ix' := R.ix; have hi := O.hi; have harr := O.arr; have si := R.si
  cases f <;> cases d <;>
  each_goal
    rne
    rw [show 320 + 2 * q.i = q.i * 2 + 320 by omega, ← ix'] at a1
    rw [show 64 + 4 * q.i = q.i * 4 + 64 by omega, ← ix'] at a2
    z1; z1
    rw [a1, a2]
    x1; xj h
    · exact gl _ (by omega) ⟨R.to R.dx R.di (fun _ => rfl), rfl, rfl, by first | exact mr | (intro h; cases h; done), P⟩ (by first | exact si | (intro h; cases h; done))
    · exact .jmp (gb _ (by omega) ⟨R.to R.dx R.di (fun _ => rfl), rfl, rfl, by first | exact mr | (intro h; cases h; done), P.to (by omega)⟩)

/-- What is added comes from `r` back, and is in register 14. -/
theorem eadd_ok {r : Nat} (hd : d = true) (hr : r = min (if f then max e.last 32 else e.last) e.len) {u : St} (R : EgS d q e.lit e.len e.last u) (em : u.m = s.m) (mr : f = true → u.get (eM d) = tkv t)
    (hz : ∀ j, j < 64 → el 8 (u.zs.z 13) j = q.c.lits (e.lit + j)) (h14 : ∀ j, j < 64 → el 8 (u.zs.z 14) j = if j < 32 then s.m (q.W.lo + e.len - r + Simd.ix r j) else 0) :
    Asm.Run (ent rel f d) q.W Q (addE f cl) u := by
  subst hd
  have cx := R.cx; have di := R.di; have hh := O.fits (e.len + 64) (by have := O.room; omega) (by have := O.lits; omega); have top := O.E.top; have rm := O.E.room
  have pos := O.pos.1
  refine .i trivial (st_ok (s := u.setz 13 _) (D := q.W.lo + e.len) (D' := q.W.lo + e.len) (g := 64) (G := lit q.W q.c e s.m) (x := q.W.lo + e.len) (b := True) (m := s.m) (by ad) (by decide) (by decide)
    ⟨em ▸ .start, fun _ => em ▸ .start⟩ (by omega) (by omega) (by omega) (by omega) (fun _ _ j hj => ?_) fun m1 P => elits_ok O gl gb R.z13 mr P)
  rw [setz_same]
  show el 8 (bin .addb 512 (u.zs.z 13) (u.zs.z 14)) j = _
  rw [el_bin (w := 8) (n := 64) rfl rfl (by decide) hj, lit, Nat.add_sub_cancel_left]
  show el 8 (u.zs.z 13) j + el 8 (u.zs.z 14) j = _
  rw [hz j hj, h14 j hj]
  congr 1
  by_cases h : j < 32
  · rw [ite_eq_left h, refm_ix (r := r) O.delta (by rw [O.flat]; exact hr) O.last.2 (fun z => by omega) h]
  · rw [ite_eq_right h, refm, ite_eq_left (.inr (.inl (by omega)))]

/-- In blocks without differences nothing is added. -/
theorem eplain_ok (hd : d = false) {u : St} (R : EgS d q e.lit e.len e.last u) (em : u.m = s.m) (mr : f = true → u.get (eM d) = tkv t) (hz : ∀ j, j < 64 → el 8 (u.zs.z 13) j = q.c.lits (e.lit + j)) :
    Asm.Run (ent rel f d) q.W Q (refE f d cl) u := by
  subst hd
  have cx := R.cx; have di := R.di; have hh := O.fits (e.len + 64) (by have := O.room; omega) (by have := O.lits; omega); have top := O.E.top; have rm := O.E.room
  refine st_ok (D := q.W.lo + e.len) (D' := q.W.lo + e.len) (g := 64) (G := lit q.W q.c e s.m) (x := q.W.lo + e.len) (b := True) (m := s.m) (by ad) (by decide) (by decide)
    ⟨em ▸ .start, fun _ => em ▸ .start⟩ (by omega) (by omega) (by omega) (by omega) (fun _ _ j hj => ?_) fun m1 P => elits_ok O gl gb R mr P
  rw [hz j hj, lit, Nat.add_sub_cancel_left, refm, ite_eq_left (.inl O.delta)]; simp

/-- From `r` back, for offsets of 32 or more, or by a row of the table. -/
theorem edelta_ok (hd : d = true) (hf : f = false) {u : St} (R : EgS d q e.lit e.len e.last u) (em : u.m = s.m) (hz : ∀ j, j < 64 → el 8 (u.zs.z 13) j = q.c.lits (e.lit + j)) :
    Asm.Run (ent rel f d) q.W Q (refE f d cl) u := by
  subst hd hf
  have E := O.E; have hh := O.fits (e.len + 64) (by have := O.room; omega) (by have := O.lits; omega); have top := E.top; have rm := E.room; have pos := O.pos.1
  have add := fun r hr u => eadd_ok (r := r) O K gl gb rfl hr (u := u)
  have go : ∀ r, r = min e.last e.len → ∀ v, v.r11 = r → EgS true q e.lit e.len e.last v → v.m = s.m → (∀ j, j < 64 → el 8 (v.zs.z 13) j = q.c.lits (e.lit + j)) →
      Asm.Run (ent rel false true) q.W Q [.i (.mov .q .r12 (.r .di)), .i (.subs .r12 .r12 (.r .r11)), .i (.cmp .q .r11 (.i 32)), .jcc .b (cq cl .dpattern), .i (.avx (.ld 32 14 (a2 .cx .r12))), .jmp (cq cl .dadd)] v := by
    intro r hr v hv R em hz
    have cx := R.cx; have di := R.di
    have K' : Kept q.W q.m0 v.m := em ▸ K
    have ad' := fun u => add r hr u
    have z13 : ∀ (zs : Zs) {y : BitVec 512} {j : Nat}, el 8 ((zs.setz 14 y).z 13) j = el 8 (zs.z 13) j := fun zs y j => by rw [setz_ne (by decide)]
    clear add
    rne
    x1; x1; x1; xj h
    · rw [(ent_add rel cl).2]
      have gp := O.T.pat r (by omega)
      have bp := E.bnd gp (by decide)
      x1; x1
      zl (by rw [hv, Nat.mul_comm]; exact gp)
      z1
      refine .jmp ?_
      rw [(ent_add rel cl).1]
      refine ad' _ R.z14.z14 em (fun h => by cases h) (fun j hj => by rw [z13, z13]; exact hz j hj) fun j hj => ?_
      rw [setz_same]
      by_cases h32 : j < 32
      · rw [el_pat (r := r) h32 (by omega) (by rw [setz_same, el_vec (by omega), ite_eq_left h32, hv, Nat.mul_comm r, E.byte K' gp h32]; exact O.T.patv r j (by omega) h32), ite_eq_left h32, em]
        congr 1; omega
      · rw [ite_eq_right h32]; exact el_els_far (by decide) (by decide) (by omega)
    · z1
      refine .jmp ?_
      rw [(ent_add rel cl).1]
      refine ad' _ R.z14 em (fun h => by cases h) (fun j hj => by rw [z13]; exact hz j hj) fun j hj => ?_
      rw [setz_same, el_vec hj, em]
      split
      · congr 1; simp only [Simd.ix]; rw [ite_eq_right (by omega), Nat.mod_eq_of_lt (by omega)]; omega
      · rfl
  have si := R.si rfl; have di := R.di
  cases cl with
  | false =>
    simp only [refE, clampE, Bool.false_eq_true, ite_false]
    x1
    exact go e.last (by have := (O.ncl rfl).1; omega) _ si R em hz
  | true =>
    simp only [refE, clampE, ite_true]
    x1; x1; x1
    simp only [holds, Option.bind_some, Option.map_some, if_min]
    exact go _ rfl _ (by dsimp only; rw [si, di]) R em hz

/-- In flat blocks from `r` back, which is at least 32. -/
theorem eflat_ok (hd : d = true) (hf : f = true) {u : St} (R : EgS d q e.lit e.len e.last u) (em : u.m = s.m) (mr : u.get (eM d) = tkv t) (hz : ∀ j, j < 64 → el 8 (u.zs.z 13) j = q.c.lits (e.lit + j)) :
    Asm.Run (ent rel f d) q.W Q (refE f d cl) u := by
  subst hd hf
  have E := O.E; have hh := O.fits (e.len + 64) (by have := O.room; omega) (by have := O.lits; omega); have top := E.top; have rm := E.room; have h32 := O.pos.2 rfl
  have add := fun r hr u => eadd_ok (r := r) O K gl gb rfl hr (u := u)
  have go : ∀ r, r = min (max e.last 32) e.len → ∀ v, v.r12 = r → EgS true q e.lit e.len e.last v → v.m = s.m → v.r11 = tkv t → (∀ j, j < 64 → el 8 (v.zs.z 13) j = q.c.lits (e.lit + j)) →
      Asm.Run (ent rel true true) q.W Q (.i (.mov .q .r13 (.r .di)) :: .i (.subs .r13 .r13 (.r .r12)) :: .i (.avx (.ld 32 14 (a2 .cx .r13))) :: addE true cl) v := by
    intro r hr v hv R em mr hz
    have cx := R.cx; have di := R.di
    x1; x1; z1
    refine add r (by simpa using hr) _ R.z14 em (fun _ => mr) (fun j hj => by rw [setz_ne (by decide)]; exact hz j hj) fun j hj => ?_
    rw [setz_same, el_vec hj, em]
    split
    · congr 1; simp only [Simd.ix]; rw [ite_eq_right (by omega), Nat.mod_eq_of_lt (by omega)]; omega
    · rfl
  have si := R.si rfl; have di := R.di
  have mr : u.r11 = tkv t := mr
  cases cl with
  | false =>
    simp only [refE, clampE, Bool.false_eq_true, ite_false]
    x1; x1; x1; x1
    simp only [holds, Simd.AMD64.if_max]
    exact go (max e.last 32) (by have := (O.ncl rfl).1; omega) _ (by dsimp only; rw [si]) R em mr hz
  | true =>
    simp only [refE, clampE, ite_true]
    x1; x1; x1; x1
    simp only [holds, Simd.AMD64.if_max]
    x1; x1
    simp only [holds, Option.bind_some, Option.map_some, if_min]
    exact go _ rfl _ (by dsimp only; rw [si, di]) R em mr hz

/-- An operation up to what follows its first 64 literals. -/
theorem ehead_ok (R : EgS d q e.lit e.len e.last s) : Asm.Run (ent rel f d) q.W Q (headE f d cl) s := by
  have E := O.E; have ls := O.lits
  have gl' : q.W.ro (q.A.lit + e.lit) 64 := E.lit _ _ (by omega) (by show _ ≤ q.A.lit + F.lit + 64; omega)
  have bl := E.bnd gl' (by decide)
  have ld : ∀ u, EgS d q e.lit e.len e.last u → u.m = s.m → (f = true → u.get (eM d) = tkv t) → Asm.Run (ent rel f d) q.W Q (.i (.avx (.ld 64 13 (a1 .dx))) :: refE f d cl) u := by
    intro u R' em mr
    have dx := R'.dx
    zl (by rw [dx]; exact gl')
    have hz : ∀ j, j < 64 → el 8 ((u.zs.setz 13 (vec 64 fun i => u.m (u.dx + i))).z 13) j = q.c.lits (e.lit + j) := fun j hj => by
      rw [setz_same, el_vec (by omega), ite_eq_left hj, em, dx, E.byte K gl' hj, Nat.add_assoc, O.H.lit]
    have mr' : f = true → St.get { u with zs := u.zs.setz 13 (vec 64 fun i => u.m (u.dx + i)) } (eM d) = tkv t := fun h => by have := mr h; cases d <;> exact this
    cases hd : d with
    | false => subst hd; exact eplain_ok O K gl gb rfl R'.z13 em mr' hz
    | true =>
      cases hf : f with
      | false => subst hd hf; exact edelta_ok O K gl gb rfl rfl R'.z13 em hz
      | true => subst hd hf; exact eflat_ok O K gl gb rfl rfl R'.z13 em (mr' rfl) hz
  unfold headE
  split
  · next h =>
    have a1 := R.sl.arr.tok q.i O.hi.1
    rw [← O.ht] at a1
    have ix' := R.ix; have hi := O.hi; have harr := O.arr; have t199 := ls.2.2.2
    cases d <;>
    each_goal
      rne
      rw [← ix', Nat.add_comm] at a1
      simp only [List.cons_append, List.nil_append]
      z1
      rw [a1]
      exact ld _ (R.to R.dx R.di R.si) rfl fun _ => rfl
  · next h => exact ld s R rfl fun x => absurd x h
end

/-! ### Many literals -/
theorem elitlong_ok (O : Enow q F top f d cl e t) (K : Kept q.W q.m0 m) (hx : x = (litLen q.c t e).1) (x64 : 64 < x) (B : LitE f d q e m x o t 64 s) (si : d = true → s.si = e.last)
    (gs : top < e.len + x + 64 → ∀ u, EgS d q e.lit e.len e.last u → Ag m u.m (lit q.W q.c e m) (q.W.lo + e.len) q.W.hi (q.W.lo + e.len) → Asm.Run (ent rel f d) q.W Q (ent rel f d (cq cl .stop)) u)
    (g : ∀ u, e.len + x + 64 ≤ top → LitE f d q e m x o t x u → Asm.Run (ent rel f d) q.W Q (ent rel f d (cq cl .litback)) u) : Asm.Run (ent rel f d) q.W Q (ent rel f d (cq cl .litlong)) s := by
  have E := O.E; have ls := O.lits; have etop := E.top; have rm := E.room; have tb := O.tb; have lim := O.lim; have rm' := O.room
  have lF : (Ent.cap q.W F).lit = F.lit := rfl
  have ft := O.fits (e.len + x + 64)
  have bl := E.bnd (E.lit (q.A.lit + F.lit) 64 (by omega) (by omega)) (by decide)
  have src : ∀ {m' : Nat → Byte} {y o w S D : Nat}, Agb True m m' (lit q.W q.c e m) (q.W.lo + e.len) q.W.hi y → 32 ≤ o → S = q.A.lit + e.lit + o → D = q.W.lo + e.len + o → e.lit + o + w ≤ F.lit + 64 →
      ∀ j, j < w → m' (S + j) = lit q.W q.c e m (D + j) := fun P a b c d => lit_src (q := ⟨false, q.W, q.A, q.c, q.N, 0, 0, e, 0, 0⟩) E O.H K P a b c d
  obtain ⟨R, lr, or, mr, P⟩ := B
  have L := fun (ht' : e.len + x + 64 ≤ top) (ht : e.len + x + 64 ≤ q.W.hi - q.W.lo) => rounds (code' := ent rel f d) (W := q.W) (Q := Q) (l := cq cl .litloop) (l' := cq cl .litback) (fun j s => LitE f d q e m x o t (64 + 64 * j) s ∧
    s.get (lC f d) = (x - 1) / 64 - j ∧ s.get (lS f) = q.A.lit + e.lit + (64 + 64 * j) ∧ s.get (lD f) = e.len + (64 + 64 * j)) ((x - 1) / 64) (fun j s hj ⟨⟨R, lr, or, mr, P⟩, h11, h12, h13⟩ g => by
      rw [(ent_litlong rel f d cl).2]
      have cx := R.cx
      cases f <;> cases d <;>
      each_goal
        rne
        refine mv_ok (S := q.A.lit + e.lit + (64 + 64 * j)) (D' := q.W.lo + e.len + (64 + 64 * j)) (g := 64) (by ad) (by ad) (by decide) (by decide) (.inr (.inr (E.lit _ _ (by omega) (by omega)))) P (by omega) (by omega) (by omega) (by omega)
          (fun _ _ => src P (by omega) rfl rfl (by omega)) fun m1 y1 P => ?_
        x1; x1; x1; xj h
        · rw [ite_eq_left (by omega)] at g
          exact g _ ⟨⟨R.z13.to R.dx R.di (fun _ => rfl), lr, or, by first | exact mr | (intro h; cases h; done), P.to (by omega)⟩, by oge, by oge, by oge⟩
        · rw [ite_eq_right (by omega)] at g
          exact .jmp (g _ ⟨⟨R.z13.to R.dx R.di (fun _ => rfl), lr, or, by first | exact mr | (intro h; cases h; done), P.to (by omega)⟩, by oge, by oge, by oge⟩))
    (fun u ⟨⟨R, lr, or, mr, P⟩, _⟩ => g u ht' ⟨R, lr, or, mr, P.to (by omega)⟩)
  rw [(ent_litlong rel f d cl).1]
  have dx := R.dx; have di := R.di; have g7 := R.sl.g7
  cases f <;> cases d <;>
  each_goal
    rne
    x1; x1; xj h
    · exact gs (by omega) _ (R.to R.dx R.di (by first | exact si | (intro h; cases h; done))) P.1
    · have L := L (by omega) (ft (by omega) (by omega))
      xs
      exact .jmp (L ((x - 1) / 64) 0 _ (by omega) (by omega) ⟨⟨R.to R.dx R.di (fun _ => rfl), lr, or, by first | exact mr | (intro h; cases h; done), P⟩, by oge, by oge, by oge⟩)
end Minlz.Simd.AVX512
