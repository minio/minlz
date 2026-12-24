import Minlz.Huffman.AMD64.Partition
/-! The Huffman encoder: `partFullAVX2Asm`, which splits the ranks of an inner node. The smaller ranks stay in the buffer. -/
namespace Minlz.Huffman.AMD64.PartFull
open Minlz.Asm Partition
set_option linter.unusedSimpArgs false
variable {W : World} {Q : St → Prop} {m0 : Nat → Byte} {R Rt B T n nr nb thr k : Nat}

/-! ### 16 ranks -/
/-- The registers of one copy of the code. -/
structure Row where
  (a b p m : Asm.R) (c v : X)
  deriving DecidableEq
def Row.all : List Row := [⟨.r12, .r13, .r14, .r10, .x5, .x3⟩, ⟨.r13, .r14, .r15, .r10, .x3, .x4⟩, ⟨.r11, .r12, .r13, .r10, .x4, .x3⟩, ⟨.bx, .r10, .r11, .ax, .x0, .x2⟩]
/-- The 16 ranks `v`, whose bits are in `m`, from bit 0 or 16 on, with the smaller ones at the front, and the larger ones, the last one first, at the back. -/
def rowI (g : Row) (k1 k2 : Nat) : List (Ln Lab) := [.i (.avx2 (.ror g.a g.m k1)), .i (.avx2 (.andl g.a 4080)), .i (.avx2 (.ror g.b g.m k2)), .i (.avx2 (.andl g.b 8160)), .i (.avx2 (.popc g.p g.a)),
  .i (.add .d g.b g.b (.r g.p)), .i (.ldz g.c ⟨.di, some g.a, 0, 0, .x1⟩), .i (.avx2 (.binm .or 16 g.c g.c ⟨.di, some g.b, 4096, 0, .x1⟩)), .i (.avx2 (.bin .shuf 16 g.c g.v g.c))]
theorem row_ok (I : In W m0 R B T n nb thr) {g : Row} (hg : g ∈ Row.all) {k1 k2 i : Nat} (hk : k1 = 28 ∧ k2 = 3 ∧ i = 0 ∨ k1 = 12 ∧ k2 = 19 ∧ i = 16) {s : St} (K : Kept3 W m0 s.m) (di : s.di = T) (lt : s.get g.m < 4294967296) {c' : List (Ln Lab)}
    (h : ∀ A B' P F z c l, (∀ t, t < 16 → F (spot (s.get g.m / 2 ^ i) t) = s.getx g.v t) → Run code W Q c' { (((s.set g.a A).set g.b B').set g.p P).setx g.c F with zf := z, cf := c, lf := l }) :
    Run code W Q (rowI g k1 k2 ++ c') s := by
  have top := I.top
  have l0 := Nat.mod_lt (s.get g.m / 2 ^ i) (show 256 > 0 by decide); have l1 := Nat.mod_lt (s.get g.m / 2 ^ i / 256) (show 256 > 0 by decide)
  have p8 := pop_le (n := 8) (v := s.get g.m / 2 ^ i)
  have fin : ∀ F : Nat → Byte, (∀ j, j < 16 → F j = Yf.op (s.getx g.v) (fun j => if j < 16 then Yf.op (fun j => if j < 16 then s.m (T + s.get g.m / 2 ^ i % 256 * 16 + j) else 0)
      (fun j => s.m (T + (4096 + (s.get g.m / 2 ^ i / 256 % 256 * 32 + pop 8 (s.get g.m / 2 ^ i))) + j)) .or j else 0) .shuf j) →
      ∀ t, t < 16 → F (spot (s.get g.m / 2 ^ i) t) = s.getx g.v t := fun F e t ht => by
    have r := p16 I.tab.p16 (w := s.get g.m / 2 ^ i) ht
    have j16 := spot_lt (w := s.get g.m / 2 ^ i) ht
    rw [e _ j16, shuf_at (v := t) ?_ (by omega), ite_eq_left (by omega)]
    · exact congrArg _ (by omega)
    · refine (ite_eq_left j16).trans (Eq.trans ?_ r)
      dsimp only [Yf.op]
      rw [ite_eq_left j16, Nat.add_assoc, I.at K (by omega), Nat.add_assoc T, I.at K (by omega)]
      simp only [Nat.add_assoc]
  obtain ⟨x, hx⟩ : ∃ x, x = s.get g.m / 2 ^ i := ⟨_, rfl⟩
  rw [← hx] at l0 l1 p8 fin h
  unfold rowI; simp only [List.cons_append, List.nil_append]
  simp only [Row.all, List.mem_cons, List.not_mem_nil, or_false] at hg
  rcases hk with ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩
  all_goals
    simp only [Nat.reducePow, Nat.div_one] at hx
    rcases hg with rfl | rfl | rfl | rfl
  all_goals
    dsimp only [St.get, St.getx, St.set, St.setx] at hx fin h lt
    refine bits8_ok (j := 4) (v := x % 256 * 16) rfl (by rw [hx]; simp only [St.get, Nat.reduceSub, Nat.reducePow, Nat.mod_eq_of_lt lt, ror_row lt]) ?_
    refine bits8_ok (j := 5) (v := x / 256 % 256 * 32) rfl (by rw [hx]; simp only [St.get, St.set, St.fl, Nat.reduceSub, Nat.reducePow, Nat.mod_eq_of_lt lt, ror_row5 lt]) ?_
    clear hx
    dsimp only [St.set, St.get, St.fl]
    y1; rw [pop_row l0, low_pop (Nat.le_refl 8)]; x1
    yr (I.ro (s.di + x % 256 * 16) 16 (by omega) (by omega))
    yr (I.ro (s.di + (x / 256 % 256 * 32 + pop 8 x) + 4096) 16 (by omega) (by omega))
    rw [show s.di + x % 256 * 16 = T + x % 256 * 16 by omega, show s.di + (x / 256 % 256 * 32 + pop 8 x) + 4096 = T + (4096 + (x / 256 % 256 * 32 + pop 8 x)) by omega]
    y1
    refine h _ _ _ _ _ _ _ ?_
    exact fin (fun j => if j < 16 then Yf.op _ _ .shuf j else 0) fun j hj => ite_eq_left hj
/-- The same bytes, the last one first. -/
theorem back_at {F X1 : Nat → Byte} {V : Nat → Byte} {w : Nat} (x1 : ∀ j, j < 16 → X1 j = BitVec.ofNat 8 (15 - j)) (hF : ∀ t, t < 16 → F (spot w t) = V t) :
    ∀ t, t < 16 → (fun j => if j < 16 then Yf.op F X1 .shuf j else 0 : Nat → Byte) (15 - spot w t) = V t := fun t ht => by
  have l := spot_lt (w := w) ht
  dsimp only
  rw [ite_eq_left (by omega), shuf_at (v := 15 - (15 - spot w t)) (x1 _ (by omega)) (by omega), ite_eq_left (by omega), ← hF t ht]
  exact congrArg F (by omega)

/-! ### The function -/
/-- What it leaves. -/
def Done (R Rt B n thr : Nat) (m0 m : Nat → Byte) (rt : Nat) : Prop :=
  Split thr n (fun j => m0 (R + j)) (fun i => m (B + i)) (some fun i => m (Rt + i)) (some fun i => m (R + i)) ∧ rt = ones (fun i => m (B + i)) n
/-- What it knows after `k` ranks, besides `Common`. -/
structure Upto (m0 : Nat → Byte) (R Rt B T n thr k : Nat) (s : St) : Prop where
  bx : s.bx = B + k / 8
  dx : s.dx = Rt
  di : s.di = T
  r8 : s.r8 = ones (marks thr (rk m0 R n)) k
  r9 : s.r9 = k - ones (marks thr (rk m0 R n)) k
  x0 : Thr thr s
  x1 : ∀ j, j < 16 → s.x1 j = BitVec.ofNat 8 (15 - j)
  mid : Mid R Rt B n thr (rk m0 R n) k k s.m
def regs : LdR := ⟨.di, .ax, .si, .r10, .r11, .x2, .x3, 53248⟩
def endI (z : Nat) : List (Ln Lab) := [.i (.avx2 (.popc .r10 .r10)), .i (.add .q .r8 .r8 (.r .r10)), .i (.subs .r9 .r9 (.r .r10)), .i (.add .q .r9 .r9 (.i z)), .i (.add .q .ax .ax (.i z)), .i (.add .q .bx .bx (.i (z / 8)))]
def body (z : Nat) : List (Ln Lab) := if z = 32 then .i (.ldy .x3 ⟨.ax, none, 0, 0, .x1⟩) :: .i (.ldz .x4 ⟨.ax, none, 16, 0, .x1⟩) :: (maskI 32 (.avx2 (.bin .maxu 32 .x5 .x0 .x3)) .x5 .r10 ++
    (.i (.st 4 ⟨.bx, none, 0, 0, .x1⟩ .r10) :: .i (.ext .r11 .r10 16) :: .i (.avx2 (.popc .r11 .r11)) :: (rowI ⟨.r12, .r13, .r14, .r10, .x5, .x3⟩ 28 3 ++ (.i (.avx2 (.sto 16 ⟨.cx, some .r9, 0, 0, .x1⟩ .x5)) ::
    .i (.avx2 (.bin .shuf 16 .x5 .x5 .x1)) :: .i (.avx2 (.sto 16 ⟨.dx, some .r8, 0, 0, .x1⟩ .x5)) :: .i (.mov .q .r12 (.r .r9)) :: .i (.subs .r12 .r12 (.r .r11)) :: .i (.lea .q .r11 ⟨.r8, some .r11, 0, 0, .x1⟩) ::
    (rowI ⟨.r13, .r14, .r15, .r10, .x3, .x4⟩ 12 19 ++ (.i (.avx2 (.sto 16 ⟨.cx, some .r12, 16, 0, .x1⟩ .x3)) :: .i (.avx2 (.bin .shuf 16 .x3 .x3 .x1)) :: .i (.avx2 (.sto 16 ⟨.dx, some .r11, 0, 0, .x1⟩ .x3)) :: endI 32))))))
  else .i (.ldz .x3 ⟨.ax, none, 0, 0, .x1⟩) :: (maskI 16 (.avx2 (.bin .maxu 16 .x4 .x0 .x3)) .x4 .r10 ++ (.i (.st 2 ⟨.bx, none, 0, 0, .x1⟩ .r10) :: (rowI ⟨.r11, .r12, .r13, .r10, .x4, .x3⟩ 28 3 ++
    (.i (.avx2 (.sto 16 ⟨.cx, some .r9, 0, 0, .x1⟩ .x4)) :: .i (.avx2 (.bin .shuf 16 .x4 .x4 .x1)) :: .i (.avx2 (.sto 16 ⟨.dx, some .r8, 0, 0, .x1⟩ .x4)) :: endI 16))))
theorem names : Names code regs body .go .loop .n16 .tail .ld18lt8 .ld18lt4 .ld18lt2 .ld18one .ld18done .shift .have .done := ⟨rfl, rfl, rfl, rfl, ⟨rfl, rfl, rfl, rfl⟩, rfl, rfl⟩
/-- The registers of the last store to the buffer. -/
def last : StR := ⟨.di, .cx, .bx, .di, .si, .x0, .x2, 53248⟩
theorem stores : Store code last .st19lt8 .st19lt4 .st19lt2 .st19done := ⟨rfl, rfl, rfl⟩

theorem done_ok {s : St} {e : Nat} (he : n ≤ e) (r8 : s.r8 = ones (marks thr (rk m0 R n)) e) (h : Split thr n (rk m0 R n) (fun i => s.m (B + i)) (some fun i => s.m (Rt + i)) (some fun i => s.m (R + i))) :
    Run code W (fun t => Done R Rt B n thr m0 t.m t.rt) (code .done) s := by
  uc
  exact .i trivial (.i trivial (.ret ⟨h.pad, r8.trans (h.count (fun j h => pad_zero h) he)⟩))
theorem sto_at {x : X} {a : Adr} {A : Nat} {c' : List (Ln Lab)} {s : St} (e : s.ea a = A) (o : Wr W A 16) (g : Run code W Q c' { s with m := put s.m A 16 (s.getx x) }) : Run code W Q (.i (.avx2 (.sto 16 a x)) :: c') s := by
  subst e; exact .i o g
/-- Where the buffer is written. -/
abbrev InPlace (W : World) (R n : Nat) : Prop := ∀ a w, R ≤ a → a + w ≤ R + n → Out W a w
theorem InPlace.wr (L : InPlace W R n) {a w : Nat} (h1 : R ≤ a) (h2 : a + w ≤ R + n) (h3 : 0 < w) : Wr W a w := (L a w h1 h2).wr (Nat.le_refl _) (Nat.le_refl _) h3
/-- What `Common` needs of the ranks that are left. -/
theorem rest_of {m : Nat → Byte} (h : Mid R Rt B n thr (rk m0 R n) k k m) : ∀ j, k ≤ j → j < n → m (R + j) = m0 (R + j) := fun j h1 h2 => (h.rest j h1 h2).trans (pad_in (r := fun j => m0 (R + j)) h2)
/-- The next 16 ranks. -/
theorem step16 (I : In W m0 R B T n nb thr) (D : Dst W R Rt B n nr nb) (L : InPlace W R n) {s : St} (C : Common W m0 R T n regs k s) (U : Upto m0 R Rt B T n thr k s) (hk : k + 16 ≤ n) {c' : List (Ln Lab)}
    (g : ∀ v, v.get regs.n = s.get regs.n → Common W m0 R T n regs (k + 16) v → Upto m0 R Rt B T n thr (k + 16) v → Run code W Q c' v) : Run code W Q (body 16 ++ c') s := by
  obtain ⟨ax, cx, tb, k16, last, kept, src⟩ := C
  obtain ⟨bx, dx, di, r8, r9, x0, x1, mid⟩ := U
  obtain ⟨P, wrD, topD, roomD⟩ := D
  have top := I.top; have room := I.room
  have e : body 16 ++ c' = .i (.ldz .x3 ⟨.ax, none, 0, 0, .x1⟩) :: (maskI 16 (.avx2 (.bin .maxu 16 .x4 .x0 .x3)) .x4 .r10 ++ (.i (.st 2 ⟨.bx, none, 0, 0, .x1⟩ .r10) :: (rowI ⟨.r11, .r12, .r13, .r10, .x4, .x3⟩ 28 3 ++
    (.i (.avx2 (.sto 16 ⟨.cx, some .r9, 0, 0, .x1⟩ .x4)) :: .i (.avx2 (.bin .shuf 16 .x4 .x4 .x1)) :: .i (.avx2 (.sto 16 ⟨.dx, some .r8, 0, 0, .x1⟩ .x4)) :: (endI 16 ++ c'))))) := rfl
  rw [e]
  yo (I.rd s.ax 16 (by omega) (by omega))
  have rx : ∀ j, j < 16 → (if j < 16 then s.m (s.ax + j) else 0) = rk m0 R n (k + j) := fun j hj => by
    rw [ite_eq_left hj, ax, Nat.add_assoc, src _ (by omega) (by omega)]; exact (pad_in (n := n) (r := fun j => m0 (R + j)) (by omega)).symm
  refine mask_ok (c := .x4) (m := .r10) (f := .avx2 (.bin .maxu 16 .x4 .x0 .x3)) (r := rk m0 R n) (k := k) (.inr rfl) (by decide) (by exact x0) I.thr trivial (by rfl) (by exact rx) fun Y z cf l => ?_
  have G := Grp.of thr (rk m0 R n) (k := k) (.inr rfl) (by omega)
  have ol := ones_le (f := marks thr (rk m0 R n)) (n := k)
  dsimp only [St.setx, St.set]
  generalize group thr (rk m0 R n) k 16 = w at *
  have le := G.le; have cnt := G.cnt
  have w1 := I.wr s.bx 2 (by omega) (by omega) (by decide)
  yo w1
  refine row_ok I (by decide) (.inl ⟨rfl, rfl, rfl⟩) (by exact kept.put w1) (by exact di) (by exact Nat.lt_of_lt_of_le G.lt (by decide)) fun A B' P' F z cf l hF => ?_
  simp only [Nat.reducePow, Nat.pow_zero, Nat.div_one, St.get, St.getx, St.set, St.setx] at hF ⊢
  have w2 := L.wr (a := s.cx + s.r9) (w := 16) (by omega) (by omega) (by decide)
  yo w2
  y1
  have w3 := wrD (s.dx + s.r8) 16 (by omega) (by omega) (by decide)
  yo w3
  unfold endI; simp only [List.cons_append, List.nil_append]
  y1; rw [G.pop]; x1; x1; x1; x1; x1
  have M : Mid R Rt B n thr (rk m0 R n) (k + 16) (k + 16) (put (put (put s.m s.bx 2 (byteOf w)) (s.cx + s.r9) 16 F) (s.dx + s.r8) 16 fun j => if j < 16 then Yf.op F s.x1 .shuf j else 0) := by
    rw [bx, cx, dx, r8, r9, put_vals G.byte]
    exact (mid.mark (w := 16) P (by omega) rfl hk).step P (Nat.le_refl _) hk G.bits (fun _ _ => rfl) (fun t ht => (hF t ht).trans (rx t ht)) (fun t ht => (back_at x1 hF t ht).trans (rx t ht))
  exact g _ rfl ⟨by dsimp only; omega, cx, di, ⟨by omega, hk⟩, last, ((kept.put w1).put w2).put w3, rest_of M⟩ ⟨by dsimp only; omega, dx, di, by dsimp only; omega, by dsimp only; omega, x0, x1, M⟩
/-- The second half of 32 ranks, and the end of the round. -/
theorem second (I : In W m0 R B T n nb thr) (D : Dst W R Rt B n nr nb) (L : InPlace W R n) {s : St} {w : Nat} (hk : k + 32 ≤ n) (k16 : k % 16 = 0) (G : Grp thr (rk m0 R n) k 32 w) (ax : s.ax = R + k) (cx : s.cx = R) (bx : s.bx = B + k / 8) (dx : s.dx = Rt) (di : s.di = T)
    (r8 : s.r8 = ones (marks thr (rk m0 R n)) k) (r9 : s.r9 = k - ones (marks thr (rk m0 R n)) k) (r10 : s.r10 = w) (r11 : s.r11 = ones (marks thr (rk m0 R n)) (k + 16)) (r12 : s.r12 = (((s.r9 : Int) - (pop 16 w : Nat)) % W64).toNat)
    (mid16 : ones (marks thr (rk m0 R n)) (k + 16) = ones (marks thr (rk m0 R n)) k + pop 16 w) (x0 : Thr thr s) (x1 : ∀ j, j < 16 → s.x1 j = BitVec.ofNat 8 (15 - j)) (x4 : ∀ t, t < 16 → s.x4 t = rk m0 R n (k + 16 + t))
    (last : 16 ≤ n → ∀ j, j < 16 → s.x2 j = m0 (R + (n - 16 + j))) (kept : Kept3 W m0 s.m) (M : Mid R Rt B n thr (rk m0 R n) (k + 32) (k + 16) s.m) {c' : List (Ln Lab)}
    (g : ∀ v, v.get regs.n = s.get regs.n → Common W m0 R T n regs (k + 32) v → Upto m0 R Rt B T n thr (k + 32) v → Run code W Q c' v) :
    Run code W Q (rowI ⟨.r13, .r14, .r15, .r10, .x3, .x4⟩ 12 19 ++ (.i (.avx2 (.sto 16 ⟨.cx, some .r12, 16, 0, .x1⟩ .x3)) :: .i (.avx2 (.bin .shuf 16 .x3 .x3 .x1)) :: .i (.avx2 (.sto 16 ⟨.dx, some .r11, 0, 0, .x1⟩ .x3)) :: (endI 32 ++ c'))) s := by
  obtain ⟨P, wrD, topD, roomD⟩ := D
  have top := I.top; have room := I.room
  have ol := ones_le (f := marks thr (rk m0 R n)) (n := k)
  have ol2 := ones_le (f := marks thr (rk m0 R n)) (n := k + 16)
  have le := G.le; have cnt := G.cnt; have p16 := pop_le (n := 16) (v := w)
  refine row_ok I (by decide) (.inr ⟨rfl, rfl, rfl⟩) kept di (by show s.r10 < _; rw [r10]; exact G.lt) fun A B' P' F z cf l hF => ?_
  simp only [Nat.reducePow, St.get, St.getx, St.set, St.setx, r10] at hF ⊢
  have ea2 : ((((s.cx + s.r12 + 16 : Nat) : Int) - (0 : Nat)) % W64).toNat = R + (k + 16 - ones (marks thr (rk m0 R n)) (k + 16)) := by omega
  have w4 := L.wr (a := R + (k + 16 - ones (marks thr (rk m0 R n)) (k + 16))) (w := 16) (by omega) (by omega) (by decide)
  refine sto_at (A := R + (k + 16 - ones (marks thr (rk m0 R n)) (k + 16))) (by exact ea2) w4 ?_
  dsimp only [St.getx]
  clear ea2 r12
  y1
  have w5 := wrD (s.dx + s.r11) 16 (by omega) (by omega) (by decide)
  yo w5
  unfold endI; simp only [List.cons_append, List.nil_append]
  y1; rw [G.pop]; x1; x1; x1; x1; x1
  have M : Mid R Rt B n thr (rk m0 R n) (k + 32) (k + 16 + 16) (put (put s.m (R + (k + 16 - ones (marks thr (rk m0 R n)) (k + 16))) 16 F) (s.dx + s.r11) 16 fun j => if j < 16 then Yf.op F s.x1 .shuf j else 0) := by
    rw [dx, r11]
    exact M.step P (Nat.le_refl _) hk (G.bits.part 16 (by decide)) (fun _ _ => rfl) (fun t ht => (hF t ht).trans (x4 t ht)) (fun t ht => (back_at x1 hF t ht).trans (x4 t ht))
  exact g _ rfl ⟨by dsimp only; omega, cx, di, ⟨by omega, hk⟩, last, (kept.put w4).put w5, rest_of M⟩ ⟨by dsimp only; omega, dx, di, by dsimp only; omega, by dsimp only; omega, x0, x1, M⟩
set_option maxHeartbeats 400000 in
/-- The next 32. -/
theorem step32 (I : In W m0 R B T n nb thr) (D : Dst W R Rt B n nr nb) (L : InPlace W R n) {s : St} (C : Common W m0 R T n regs k s) (U : Upto m0 R Rt B T n thr k s) (hk : k + 32 ≤ n) {c' : List (Ln Lab)}
    (g : ∀ v, v.get regs.n = s.get regs.n → Common W m0 R T n regs (k + 32) v → Upto m0 R Rt B T n thr (k + 32) v → Run code W Q c' v) : Run code W Q (body 32 ++ c') s := by
  obtain ⟨ax, cx, tb, k16, last, kept, src⟩ := C
  obtain ⟨bx, dx, di, r8, r9, x0, x1, mid⟩ := U
  obtain ⟨P, wrD, topD, roomD⟩ := D
  have top := I.top; have room := I.room
  have e : body 32 ++ c' = .i (.ldy .x3 ⟨.ax, none, 0, 0, .x1⟩) :: .i (.ldz .x4 ⟨.ax, none, 16, 0, .x1⟩) :: (maskI 32 (.avx2 (.bin .maxu 32 .x5 .x0 .x3)) .x5 .r10 ++
    (.i (.st 4 ⟨.bx, none, 0, 0, .x1⟩ .r10) :: .i (.ext .r11 .r10 16) :: .i (.avx2 (.popc .r11 .r11)) :: (rowI ⟨.r12, .r13, .r14, .r10, .x5, .x3⟩ 28 3 ++ (.i (.avx2 (.sto 16 ⟨.cx, some .r9, 0, 0, .x1⟩ .x5)) ::
    .i (.avx2 (.bin .shuf 16 .x5 .x5 .x1)) :: .i (.avx2 (.sto 16 ⟨.dx, some .r8, 0, 0, .x1⟩ .x5)) :: .i (.mov .q .r12 (.r .r9)) :: .i (.subs .r12 .r12 (.r .r11)) :: .i (.lea .q .r11 ⟨.r8, some .r11, 0, 0, .x1⟩) ::
    (rowI ⟨.r13, .r14, .r15, .r10, .x3, .x4⟩ 12 19 ++ (.i (.avx2 (.sto 16 ⟨.cx, some .r12, 16, 0, .x1⟩ .x3)) :: .i (.avx2 (.bin .shuf 16 .x3 .x3 .x1)) :: .i (.avx2 (.sto 16 ⟨.dx, some .r11, 0, 0, .x1⟩ .x3)) :: (endI 32 ++ c'))))))) := rfl
  rw [e]
  yo (I.rd s.ax 32 (by omega) (by omega))
  yo (I.rd (s.ax + 16) 16 (by omega) (by omega))
  have rs : ∀ j, j < 32 → s.m (s.ax + j) = rk m0 R n (k + j) := fun j hj => by
    rw [ax, Nat.add_assoc, src _ (by omega) (by omega)]; exact (pad_in (n := n) (r := fun j => m0 (R + j)) (by omega)).symm
  have rs2 : ∀ t, t < 16 → (if t < 16 then s.m (s.ax + 16 + t) else 0) = rk m0 R n (k + 16 + t) := fun t ht => by
    rw [ite_eq_left ht, Nat.add_assoc, rs (16 + t) (by omega), Nat.add_assoc]
  refine mask_ok (c := .x5) (m := .r10) (f := .avx2 (.bin .maxu 32 .x5 .x0 .x3)) (r := rk m0 R n) (k := k) (.inl rfl) (by decide) (by exact x0) I.thr trivial (by rfl) (by exact rs) fun Y z cf l => ?_
  have G := Grp.of thr (rk m0 R n) (k := k) (.inl rfl) (by omega)
  have ol := ones_le (f := marks thr (rk m0 R n)) (n := k)
  dsimp only [St.setx, St.set]
  generalize group thr (rk m0 R n) k 32 = w at *
  have le := G.le; have cnt := G.cnt
  have lo : Bits (marks thr (rk m0 R n)) k 16 w := fun t ht => G.bits t (by omega)
  have mid16 := lo.ones (j := 16) (Nat.le_refl _)
  have p16 := pop_le (n := 16) (v := w)
  have ol2 := ones_le (f := marks thr (rk m0 R n)) (n := k + 16)
  have w1 := I.wr s.bx 4 (by omega) (by omega) (by decide)
  yo w1
  x1; y1; rw [pop_low]
  refine row_ok I (by decide) (.inl ⟨rfl, rfl, rfl⟩) (by exact kept.put w1) (by exact di) (by exact G.lt) fun A B' P' F z cf l hF => ?_
  simp only [Nat.reducePow, Nat.pow_zero, Nat.div_one, St.get, St.getx, St.set, St.setx] at hF ⊢
  have w2 := L.wr (a := s.cx + s.r9) (w := 16) (by omega) (by omega) (by decide)
  yo w2
  y1
  have w3 := wrD (s.dx + s.r8) 16 (by omega) (by omega) (by decide)
  yo w3
  x1; x1; x1
  have M : Mid R Rt B n thr (rk m0 R n) (k + 32) (k + 16) (put (put (put s.m s.bx 4 (byteOf w)) (s.cx + s.r9) 16 F) (s.dx + s.r8) 16 fun j => if j < 16 then Yf.op F s.x1 .shuf j else 0) := by
    rw [bx, cx, dx, r8, r9, put_vals G.byte]
    exact (mid.mark (w := 32) P (by omega) rfl hk).step P (by omega) hk lo (fun _ _ => rfl) (fun t ht => (hF t ht).trans (rs t (by omega))) (fun t ht => (back_at x1 hF t ht).trans (rs t (by omega)))
  refine second (w := w) I ⟨P, wrD, topD, roomD⟩ L hk k16.1 G ?_ ?_ ?_ ?_ ?_ ?_ ?_ ?_ ?_ ?_ mid16 ?_ ?_ ?_ ?_ ?_ ?_ g
  · exact ax
  · exact cx
  · exact bx
  · exact dx
  · exact di
  · exact r8
  · exact r9
  · with_reducible rfl
  · dsimp only; rw [r8, mid16]
  · with_reducible rfl
  · exact x0
  · exact x1
  · exact rs2
  · exact last
  · exact ((kept.put w1).put w2).put w3
  · exact M
set_option maxHeartbeats 400000 in
/-- 16 lanes, the first of which are the ranks that are left. Only as many of the smaller ones are stored as there are. -/
theorem have_ok (I : In W m0 R B T n nb thr) (D : Dst W R Rt B n nr nb) (L : InPlace W R n) {s : St} (hk : k % 16 = 0 ∧ k < n ∧ n < k + 16) (hn : s.si = n - k) (cx : s.cx = R) (x2 : ∀ j, j < 16 → s.x2 j = rk m0 R n (k + j)) (K : Kept3 W m0 s.m)
    (U : Upto m0 R Rt B T n thr k s) : Run code W (fun t => Done R Rt B n thr m0 t.m t.rt) (code .have) s := by
  obtain ⟨bx, dx, di, r8, r9, x0, x1, mid⟩ := U
  obtain ⟨P, wrD, topD, roomD⟩ := D
  have top := I.top; have room := I.room
  have e : code .have = maskI 16 (.avx2 (.bin .maxu 16 .x3 .x0 .x2)) .x3 .ax ++ (.i (.st 2 ⟨.bx, none, 0, 0, .x1⟩ .ax) :: (rowI ⟨.bx, .r10, .r11, .ax, .x0, .x2⟩ 28 3 ++
    (.i (.avx2 (.popc .bx .ax)) :: .i (.neg .bx .bx) :: .i (.add .q .bx .bx (.r .si)) :: .i (.lea .q .cx ⟨.cx, some .r9, 0, 0, .x1⟩) :: stI PartFull.last .st19lt8 .st19done))) := rfl
  rw [e]
  refine mask_ok (r := rk m0 R n) (k := k) (.inr rfl) (by decide) x0 I.thr trivial rfl x2 fun Y0 z cf l => ?_
  have G := Grp.of thr (rk m0 R n) (k := k) (.inr rfl) (by omega)
  have ol := ones_le (f := marks thr (rk m0 R n)) (n := k)
  have zero : ∀ j, n ≤ j → (rk m0 R n j).toNat = 0 := fun j h => pad_zero h
  dsimp only [St.setx, St.set]
  generalize group thr (rk m0 R n) k 16 = w at *
  have le := G.le; have cnt := G.cnt
  have pq : pop 16 w ≤ n - k := by rw [G.bits.zero (q := n - k) zero (by omega) (by omega)]; exact pop_le
  have w1 := I.wr s.bx 2 (by omega) (by omega) (by decide)
  yo w1
  refine row_ok I (by decide) (.inl ⟨rfl, rfl, rfl⟩) (by exact K.put w1) (by exact di) (by exact Nat.lt_of_lt_of_le G.lt (by decide)) fun A B' P' F z cf l hF => ?_
  simp only [Nat.reducePow, Nat.pow_zero, Nat.div_one, St.get, St.getx, St.set, St.setx] at hF ⊢
  y1; rw [G.pop]
  refine .i trivial (.i trivial (.i trivial ?_))
  dsimp only [next, Y.next, St.set, St.get, St.src, St.fl, St.idx, Sc.mul, St.ea, Sz.res]
  rw [show ((((0 : Nat) : Int) - (pop 16 w : Nat)) % W64).toNat + s.si = (n - k - pop 16 w) + if pop 16 w = 0 then 0 else W64 by split <;> omega,
    show ((n - k - pop 16 w) + if pop 16 w = 0 then 0 else W64) % W64 = n - k - pop 16 w by split <;> omega, show ((((s.cx + s.r9 + 0 : Nat) : Int) - (0 : Nat)) % W64).toNat = s.cx + s.r9 by omega]
  have O := L (s.cx + s.r9) (n - k - pop 16 w) (by omega) (by omega)
  have sep := I.sep
  have ap : s.di + 53248 + 48 ≤ s.cx + s.r9 ∨ s.cx + s.r9 + (n - k - pop 16 w) ≤ s.di + 53248 := by unfold Out at O; omega
  refine store_ok (g := PartFull.last) (by decide) stores (I.shift (K.put w1) (by rw [← di]; rfl)) O ap (by show s.cx + s.r9 < _; omega) (by show n - k - pop 16 w ≤ 16; omega) fun a b Y2 z c l m hm => ?_
  dsimp only [stored, PartFull.last, St.set, St.get, St.setx, St.getx] at hm ⊢
  uc
  y1
  have w3 := wrD (s.dx + s.r8) 16 (by omega) (by omega) (by decide)
  yo w3
  y1; rw [G.pop]; x1
  refine .jmp (done_ok (e := k + 16) (by omega) (by dsimp only; omega) ?_)
  dsimp only; rw [hm, bx, cx, dx, r8, r9, put_vals G.byte]
  exact Mid.last P mid (by omega) ⟨by omega, by omega⟩ ⟨by omega, by omega⟩ zero G.bits (fun t ht => (hF t ht).trans (x2 t ht)) (fun t ht => (back_at x1 hF t ht).trans (x2 t ht))
/-- **It writes the bitmap, the larger ranks, and the smaller ones in place of all of them; and its result is how many the larger ones are.** -/
theorem part_ok (I : In W m0 R B T n nb thr) (D : Dst W R Rt B n nr nb) (L : InPlace W R n) (arg : W.args 0 = R ∧ W.args 1 = Rt ∧ W.args 2 = B ∧ W.args 3 = n ∧ W.args 4 % 256 = thr) (tb : W.glob 0 = T) {s : St} (hs : s.m = m0) :
    Run code W (fun t => Done R Rt B n thr m0 t.m t.rt) (code .entry) s := by
  obtain ⟨a0, a1, a2, a3, a4⟩ := arg
  have top := I.top
  subst hs
  have go : ∀ v : St, Common W s.m R T n regs 0 v → Upto s.m R Rt B T n thr 0 v → v.si = n → Run code W (fun t => Done R Rt B n thr s.m t.m t.rt) (code .go) v := fun v C U hn =>
    go_ok I ⟨by decide, by decide, by decide⟩ names (E := fun k v => Upto s.m R Rt B T n thr k v ∧ v.cx = R)
      ⟨fun K U => ⟨⟨(K.r .bx (by decide) (by decide) (by decide) (by decide)).trans U.1.bx, (K.r .dx (by decide) (by decide) (by decide) (by decide)).trans U.1.dx,
        (K.r .di (by decide) (by decide) (by decide) (by decide)).trans U.1.di, (K.r .r8 (by decide) (by decide) (by decide) (by decide)).trans U.1.r8, (K.r .r9 (by decide) (by decide) (by decide) (by decide)).trans U.1.r9,
        fun j => (congrFun (K.x .x0 (by decide) (by decide)) j).trans (U.1.x0 j), fun j hj => (congrFun (K.x .x1 (by decide) (by decide)) j).trans (U.1.x1 j hj), by rw [K.m]; exact U.1.mid⟩,
        (K.r .cx (by decide) (by decide) (by decide) (by decide)).trans U.2⟩,
      fun hz C U hk g => by
        rcases hz with rfl | rfl
        · exact step32 I D L C U.1 hk fun v h C' U' => g v h C' ⟨U', C'.cx⟩
        · exact step16 I D L C U.1 hk fun v h C' U' => g v h C' ⟨U', C'.cx⟩,
      fun h1 h2 h3 hn x2 K U => have_ok I D L ⟨h1, h2, h3⟩ hn U.2 x2 K U.1, fun h U _ => done_ok (Nat.le_refl _) U.1.r8 (U.1.mid.split (by omega))⟩ C ⟨U, C.cx⟩ hn
  have t : byteOf (W.args 4 / 256 ^ 0 % 256) 0 = BitVec.ofNat 8 thr := dup_arg (j := 0) (by rw [Nat.pow_zero, Nat.div_one]; exact a4)
  uc
  iterate 11 refine .i trivial ?_
  dsimp only [next, St.set, St.get, St.setx, St.getx, St.src, St.fl, Sz.opd, World.arg]
  simp only [a0, a1, a2, a3, tb, Nat.zero_lt_succ, ite_true]
  yr (I.ro (T + 53296) 16 (by omega) (by omega))
  x1
  have back : ∀ j, j < 16 → (if j < 16 then s.m (T + 53296 + j) else 0) = BitVec.ofNat 8 (15 - j) := fun j hj => by rw [ite_eq_left hj, Nat.add_assoc]; exact I.tab.back j hj
  have m0' : ∀ m, (∀ j, j < n → m (R + j) = rk s.m R n j) → Mid R Rt B n thr (rk s.m R n) 0 0 m := fun m h => ⟨fun _ h => absurd h (Nat.not_lt_zero _), fun _ h => absurd h (Nat.not_lt_zero _), fun j _ hj => h j hj, fun _ h => absurd h (Nat.not_lt_zero _)⟩
  have M := m0' s.m fun j hj => (pad_in (r := fun j => s.m (R + j)) hj).symm
  xj c
  · exact go _ ⟨rfl, rfl, rfl, ⟨rfl, Nat.zero_le _⟩, fun h => absurd h (by omega), fun _ _ _ _ => rfl, fun _ _ _ => rfl⟩ ⟨rfl, rfl, rfl, rfl, rfl, fun _ => t, back, M⟩ rfl
  · yo (I.rd (R + n - 16) 16 (by omega) (by omega))
    refine .jmp (go _ ⟨rfl, rfl, rfl, ⟨rfl, Nat.zero_le _⟩, fun h j hj => ?_, fun _ _ _ _ => rfl, fun _ _ _ => rfl⟩ ⟨rfl, rfl, rfl, rfl, rfl, fun _ => t, back, M⟩ rfl)
    exact (ite_eq_left hj).trans (congrArg s.m (by omega))
end Minlz.Huffman.AMD64.PartFull
