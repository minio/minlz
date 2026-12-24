import Minlz.Huffman.AMD64.Partition
/-! The Huffman encoder: `partRightAVX2Asm`, which writes the bitmap of an inner node and its larger ranks. -/
namespace Minlz.Huffman.AMD64.PartRight
open Minlz.Asm Partition
set_option linter.unusedSimpArgs false
variable {W : World} {Q : St → Prop} {m0 : Nat → Byte} {R Rt B T n nr nb thr k : Nat}

/-! ### The larger ones of 16 ranks -/
/-- What the smaller one of the two rows' bytes is, at the place of a rank whose bit is 1: its number. -/
theorem row_ok {f : Nat → Byte} (T : TabOk f) {x t : Nat} (ht : t < 16) (b : x / 2 ^ t % 2 = 1) :
    (if (f (12288 + (x % 256 * 16 + pop t x))).toNat < (f (16384 + (pop 8 x * 4096 + x / 256 % 256 * 16 + pop t x))).toNat then f (12288 + (x % 256 * 16 + pop t x))
      else f (16384 + (pop 8 x * 4096 + x / 256 % 256 * 16 + pop t x))) = BitVec.ofNat 8 t := by
  have p8 := pop_le (n := 8) (v := x); have pt := pop_le (n := t) (v := x)
  have L := T.low (x % 256) (Nat.mod_lt _ (by decide)); have H := T.high (pop 8 x) (by omega) (x / 256 % 256) (Nat.mod_lt _ (by decide))
  by_cases c : t < 8
  · have l := L.1 t c ((low_bit c).trans b); rw [low_pop (by omega)] at l
    have h := H.2 (pop t x) (pop_one c b)
    rw [l, h, BitVec.toNat_ofNat, ite_eq_left (by rw [Nat.mod_eq_of_lt (by omega)]; exact Nat.lt_of_lt_of_le c (by decide))]
  · obtain ⟨j, rfl⟩ : ∃ j, t = 8 + j := ⟨t - 8, by omega⟩
    have e : pop (8 + j) x = pop 8 x + pop j (x / 256) := pop_split
    have d : x / 2 ^ (8 + j) = x / 256 / 2 ^ j := by rw [Nat.pow_add, ← Nat.div_div_eq_div_mul]
    have l := L.2 (pop (8 + j) x) (by omega) (by rw [low_pop (Nat.le_refl 8), e]; exact Nat.le_add_right _ _)
    have h := H.1 j (by omega) ((low_bit (by omega)).trans (d ▸ b)); rw [low_pop (by omega), ← e] at h
    rw [l, h, BitVec.toNat_ofNat, ite_eq_right (by rw [Nat.mod_eq_of_lt (by omega)]; exact Nat.not_lt_of_le (show 8 + j ≤ 128 by omega))]
theorem minu_at {x y : Nat → Byte} {j : Nat} {a b : Byte} (hx : x j = a) (hy : y j = b) : Yf.op x y .minu j = if a.toNat < b.toNat then a else b := by subst hx hy; rfl
/-- The registers of one copy of the code. -/
structure RowR where
  (a b p m : Asm.R) (c v : X)
  deriving DecidableEq
def RowR.all : List RowR := [⟨.r11, .r12, .r13, .r9, .x4, .x2⟩, ⟨.r11, .r12, .r13, .r9, .x2, .x3⟩, ⟨.r10, .r11, .r12, .r9, .x3, .x2⟩, ⟨.cx, .bx, .si, .ax, .x0, .x1⟩]
/-- The larger ones of the 16 ranks `v`, whose bits are in `m`, from bit 0 or 16 on. -/
def rightI (g : RowR) (k1 k2 : Nat) : List (Ln Lab) := [.i (.avx2 (.ror g.a g.m k1)), .i (.avx2 (.andl g.a 4080)), .i (.avx2 (.ror g.b g.m k2)), .i (.avx2 (.andl g.b 4080)), .i (.avx2 (.popc g.p g.a)), .i (.shl .d g.p g.p 12),
  .i (.add .d g.b g.b (.r g.p)), .i (.ldz g.c ⟨.di, some g.a, 12288, 0, .x1⟩), .i (.avx2 (.binm .minu 16 g.c g.c ⟨.di, some g.b, 16384, 0, .x1⟩)), .i (.avx2 (.bin .shuf 16 g.c g.v g.c))]
theorem right_ok (I : In W m0 R B T n nb thr) {g : RowR} (hg : g ∈ RowR.all) {k1 k2 i : Nat} (hk : k1 = 28 ∧ k2 = 4 ∧ i = 0 ∨ k1 = 12 ∧ k2 = 20 ∧ i = 16) {s : St} (K : Kept3 W m0 s.m) (di : s.di = T) (lt : s.get g.m < 4294967296) {c' : List (Ln Lab)}
    (h : ∀ A B' P F z c l, (∀ t, t < 16 → s.get g.m / 2 ^ i / 2 ^ t % 2 = 1 → F (pop t (s.get g.m / 2 ^ i)) = s.getx g.v t) → Run code W Q c' { (((s.set g.a A).set g.b B').set g.p P).setx g.c F with zf := z, cf := c, lf := l }) :
    Run code W Q (rightI g k1 k2 ++ c') s := by
  have top := I.top
  have l0 := Nat.mod_lt (s.get g.m / 2 ^ i) (show 256 > 0 by decide); have l1 := Nat.mod_lt (s.get g.m / 2 ^ i / 256) (show 256 > 0 by decide)
  have p8 := pop_le (n := 8) (v := s.get g.m / 2 ^ i)
  have fin : ∀ F : Nat → Byte, (∀ j, j < 16 → F j = Yf.op (s.getx g.v) (fun j => if j < 16 then Yf.op (fun j => if j < 16 then s.m (T + (12288 + s.get g.m / 2 ^ i % 256 * 16) + j) else 0)
      (fun j => s.m (T + (16384 + (pop 8 (s.get g.m / 2 ^ i) * 4096 + s.get g.m / 2 ^ i / 256 % 256 * 16)) + j)) .minu j else 0) .shuf j) →
      ∀ t, t < 16 → s.get g.m / 2 ^ i / 2 ^ t % 2 = 1 → F (pop t (s.get g.m / 2 ^ i)) = s.getx g.v t := fun F e t ht b => by
    have pt := pop_le (n := t) (v := s.get g.m / 2 ^ i)
    have r := row_ok I.tab ht b
    have j16 : pop t (s.get g.m / 2 ^ i) < 16 := by omega
    rw [e _ j16, shuf_at (v := t) ?_ (by omega), ite_eq_left (by omega)]
    · exact congrArg _ (by omega)
    · refine (ite_eq_left j16).trans ?_
      refine (minu_at ((ite_eq_left j16).trans ?_) ?_).trans r
      · rw [Nat.add_assoc, I.at K (by omega), Nat.add_assoc]
      · rw [Nat.add_assoc, I.at K (by omega), Nat.add_assoc]
  obtain ⟨x, hx⟩ : ∃ x, x = s.get g.m / 2 ^ i := ⟨_, rfl⟩
  rw [← hx] at l0 l1 p8 fin h
  unfold rightI; simp only [List.cons_append, List.nil_append]
  simp only [RowR.all, List.mem_cons, List.not_mem_nil, or_false] at hg
  rcases hk with ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩
  all_goals
    simp only [Nat.reducePow, Nat.div_one] at hx
    rcases hg with rfl | rfl | rfl | rfl
  all_goals
    dsimp only [St.get, St.getx, St.set, St.setx] at hx fin h lt
    refine bits8_ok (j := 4) (v := x % 256 * 16) rfl (by rw [hx]; simp only [St.get, Nat.reduceSub, Nat.reducePow, Nat.mod_eq_of_lt lt, ror_row lt]) ?_
    refine bits8_ok (j := 4) (v := x / 256 % 256 * 16) rfl (by rw [hx]; simp only [St.get, St.set, St.fl, Nat.reduceSub, Nat.reducePow, Nat.mod_eq_of_lt lt, ror_row lt]) ?_
    clear hx
    dsimp only [St.set, St.get, St.fl]
    y1; rw [pop_row l0, low_pop (Nat.le_refl 8)]; x1; x1
    yr (I.ro (s.di + x % 256 * 16 + 12288) 16 (by omega) (by omega))
    yr (I.ro (s.di + (x / 256 % 256 * 16 + pop 8 x * 4096) + 16384) 16 (by omega) (by omega))
    rw [show s.di + x % 256 * 16 + 12288 = T + (12288 + x % 256 * 16) by omega, show s.di + (x / 256 % 256 * 16 + pop 8 x * 4096) + 16384 = T + (16384 + (pop 8 x * 4096 + x / 256 % 256 * 16)) by omega]
    y1
    refine h _ _ _ _ _ _ _ ?_
    exact fin (fun j => if j < 16 then Yf.op _ _ .shuf j else 0) fun j hj => ite_eq_left hj

/-! ### The function -/
/-- What it leaves. -/
def Done (R Rt B n thr : Nat) (m0 m : Nat → Byte) (rt : Nat) : Prop :=
  Split thr n (fun j => m0 (R + j)) (fun i => m (B + i)) (some fun i => m (Rt + i)) none ∧ rt = ones (fun i => m (B + i)) n
/-- What it knows after `k` ranks, besides `Common`. -/
structure Upto (m0 : Nat → Byte) (R Rt B T n thr k : Nat) (s : St) : Prop where
  bx : s.bx = B + k / 8
  dx : s.dx = Rt
  di : s.di = T
  r8 : s.r8 = ones (marks thr (rk m0 R n)) k
  x0 : Thr thr s
  bits : Marked thr (rk m0 R n) B s.m k
  right : Rights (marks thr (rk m0 R n)) (rk m0 R n) Rt s.m k
def regs : LdR := ⟨.di, .ax, .si, .cx, .r9, .x1, .x2, 53248⟩
def endI (z : Nat) : List (Ln Lab) := [.i (.avx2 (.popc .r9 .r9)), .i (.add .q .r8 .r8 (.r .r9)), .i (.add .q .ax .ax (.i z)), .i (.add .q .bx .bx (.i (z / 8)))]
def body (z : Nat) : List (Ln Lab) := if z = 32 then .i (.ldy .x2 ⟨.ax, none, 0, 0, .x1⟩) :: .i (.ldz .x3 ⟨.ax, none, 16, 0, .x1⟩) :: (maskI 32 (.avx2 (.bin .maxu 32 .x4 .x0 .x2)) .x4 .r9 ++
    (.i (.st 4 ⟨.bx, none, 0, 0, .x1⟩ .r9) :: .i (.ext .r10 .r9 16) :: .i (.avx2 (.popc .r10 .r10)) :: (rightI ⟨.r11, .r12, .r13, .r9, .x4, .x2⟩ 28 4 ++ (.i (.avx2 (.sto 16 ⟨.dx, some .r8, 0, 0, .x1⟩ .x4)) ::
    .i (.lea .q .r10 ⟨.r8, some .r10, 0, 0, .x1⟩) :: (rightI ⟨.r11, .r12, .r13, .r9, .x2, .x3⟩ 12 20 ++ (.i (.avx2 (.sto 16 ⟨.dx, some .r10, 0, 0, .x1⟩ .x2)) :: endI 32))))))
  else .i (.ldz .x2 ⟨.ax, none, 0, 0, .x1⟩) :: (maskI 16 (.avx2 (.bin .maxu 16 .x3 .x0 .x2)) .x3 .r9 ++ (.i (.st 2 ⟨.bx, none, 0, 0, .x1⟩ .r9) :: (rightI ⟨.r10, .r11, .r12, .r9, .x3, .x2⟩ 28 4 ++
    (.i (.avx2 (.sto 16 ⟨.dx, some .r8, 0, 0, .x1⟩ .x3)) :: endI 16))))
theorem names : Names code regs body .go .loop .n16 .tail .ld20lt8 .ld20lt4 .ld20lt2 .ld20one .ld20done .shift .have .done := ⟨rfl, rfl, rfl, rfl, ⟨rfl, rfl, rfl, rfl⟩, rfl, rfl⟩
theorem done_ok {s : St} {e : Nat} (he : n ≤ e) (r8 : s.r8 = ones (marks thr (rk m0 R n)) e) (hb : ∀ i, i < (n + 7) / 8 → s.m (B + i) = marks thr (rk m0 R n) i) (hr : Rights (marks thr (rk m0 R n)) (rk m0 R n) Rt s.m e) :
    Run code W (fun t => Done R Rt B n thr m0 t.m t.rt) (code .done) s := by
  uc
  exact .i trivial (.i trivial (.ret ⟨(split_of (G := some Rt) (L := none) (fun j h _ => pad_zero h) hb (fun _ h => by cases h; exact fun j hj => hr j (by omega)) (fun _ h => by cases h)).pad, r8.trans (count_of (fun j h => pad_zero h) he hb)⟩))
/-- 16 lanes, the first of which are the ranks that are left. -/
theorem have_ok (I : In W m0 R B T n nb thr) (D : Dst W R Rt B n nr nb) {s : St} (hk : k % 16 = 0 ∧ k < n ∧ n < k + 16) (x1 : ∀ j, j < 16 → s.x1 j = rk m0 R n (k + j)) (K : Kept3 W m0 s.m) (U : Upto m0 R Rt B T n thr k s) :
    Run code W (fun t => Done R Rt B n thr m0 t.m t.rt) (code .have) s := by
  obtain ⟨bx, dx, di, r8, x0, bits, right⟩ := U
  obtain ⟨⟨p1, p2, p3, p4⟩, wrD, topD, roomD⟩ := D
  have top := I.top; have room := I.room
  have e : code .have = maskI 16 (.avx2 (.bin .maxu 16 .x2 .x0 .x1)) .x2 .ax ++ (.i (.st 2 ⟨.bx, none, 0, 0, .x1⟩ .ax) :: (rightI ⟨.cx, .bx, .si, .ax, .x0, .x1⟩ 28 4 ++
    [.i (.avx2 (.sto 16 ⟨.dx, some .r8, 0, 0, .x1⟩ .x0)), .i (.avx2 (.popc .ax .ax)), .i (.add .q .r8 .r8 (.r .ax)), .jmp .done])) := rfl
  rw [e]
  refine mask_ok (r := rk m0 R n) (k := k) (.inr rfl) (by decide) x0 I.thr trivial rfl x1 fun Y z cf l => ?_
  have G := Grp.of thr (rk m0 R n) (k := k) (.inr rfl) (by omega)
  have ol := ones_le (f := marks thr (rk m0 R n)) (n := k)
  dsimp only [St.setx, St.set]
  generalize group thr (rk m0 R n) k 16 = w at *
  have le := G.le; have cnt := G.cnt
  have w1 := I.wr s.bx 2 (by omega) (by omega) (by decide)
  yo w1
  refine right_ok I (by decide) (.inl ⟨rfl, rfl, rfl⟩) (by exact K.put w1) (by exact di) (by exact Nat.lt_of_lt_of_le G.lt (by decide)) fun A B' P F z cf l hF => ?_
  simp only [Nat.reducePow, Nat.pow_zero, Nat.div_one, St.get, St.getx, St.set, St.setx] at hF ⊢
  yo (wrD (s.dx + s.r8) 16 (by omega) (by omega) (by decide))
  y1; rw [G.pop]; x1
  refine .jmp (done_ok (e := k + 16) (by omega) (by dsimp only; omega) (fun i hi => ?_) ?_)
  · dsimp only; rw [put_vals G.byte, bx]
    exact ((bits.more (w := 16) (by omega) rfl).keep (by omega)) i (by omega)
  · dsimp only; rw [dx, r8]
    exact (right.keep (by omega)).store G.bits fun t ht b => (hF t ht b).trans (x1 t ht)
/-- The next 16 ranks. -/
theorem step16 (I : In W m0 R B T n nb thr) (D : Dst W R Rt B n nr nb) {s : St} (C : Common W m0 R T n regs k s) (U : Upto m0 R Rt B T n thr k s) (hk : k + 16 ≤ n) {c' : List (Ln Lab)}
    (g : ∀ v, v.get regs.n = s.get regs.n → Common W m0 R T n regs (k + 16) v → Upto m0 R Rt B T n thr (k + 16) v → Run code W Q c' v) : Run code W Q (body 16 ++ c') s := by
  obtain ⟨ax, cx, tb, k16, last, kept, src⟩ := C
  obtain ⟨bx, dx, di, r8, x0, bits, right⟩ := U
  obtain ⟨⟨p1, p2, p3, p4⟩, wrD, topD, roomD⟩ := D
  have top := I.top; have room := I.room
  have e : body 16 ++ c' = .i (.ldz .x2 ⟨.ax, none, 0, 0, .x1⟩) :: (maskI 16 (.avx2 (.bin .maxu 16 .x3 .x0 .x2)) .x3 .r9 ++ (.i (.st 2 ⟨.bx, none, 0, 0, .x1⟩ .r9) :: (rightI ⟨.r10, .r11, .r12, .r9, .x3, .x2⟩ 28 4 ++
    (.i (.avx2 (.sto 16 ⟨.dx, some .r8, 0, 0, .x1⟩ .x3)) :: (endI 16 ++ c'))))) := rfl
  rw [e]
  yo (I.rd s.ax 16 (by omega) (by omega))
  have rx : ∀ j, j < 16 → (if j < 16 then s.m (s.ax + j) else 0) = rk m0 R n (k + j) := fun j hj => by
    rw [ite_eq_left hj, ax, Nat.add_assoc, src _ (by omega) (by omega)]; exact (pad_in (n := n) (r := fun j => m0 (R + j)) (by omega)).symm
  refine mask_ok (c := .x3) (m := .r9) (f := .avx2 (.bin .maxu 16 .x3 .x0 .x2)) (r := rk m0 R n) (k := k) (.inr rfl) (by decide) (by exact x0) I.thr trivial (by rfl) (by exact rx) fun Y z cf l => ?_
  have G := Grp.of thr (rk m0 R n) (k := k) (.inr rfl) (by omega)
  have ol := ones_le (f := marks thr (rk m0 R n)) (n := k)
  dsimp only [St.setx, St.set]
  generalize group thr (rk m0 R n) k 16 = w at *
  have le := G.le; have cnt := G.cnt
  have w1 := I.wr s.bx 2 (by omega) (by omega) (by decide)
  yo w1
  refine right_ok I (by decide) (.inl ⟨rfl, rfl, rfl⟩) (by exact kept.put w1) (by exact di) (by exact Nat.lt_of_lt_of_le G.lt (by decide)) fun A B' P F z cf l hF => ?_
  simp only [Nat.reducePow, Nat.pow_zero, Nat.div_one, St.get, St.getx, St.set, St.setx] at hF ⊢
  have w2 := wrD (s.dx + s.r8) 16 (by omega) (by omega) (by decide)
  yo w2
  unfold endI; simp only [List.cons_append, List.nil_append]
  y1; rw [G.pop]; x1; x1; x1
  refine g _ rfl ⟨by dsimp only; omega, cx, di, ⟨by omega, hk⟩, last, (kept.put w1).put w2, fun j h1 h2 => ?_⟩ ⟨by dsimp only; omega, dx, di, by dsimp only; omega, x0, ?_, ?_⟩
  · dsimp only; rw [put_out (by omega), put_out (by omega)]; exact src j (by omega) h2
  · dsimp only; rw [put_vals G.byte, bx]; exact (bits.more (w := 16) (by omega) rfl).keep (by omega)
  · dsimp only; rw [dx, r8]
    exact (right.keep (by omega)).store G.bits fun t ht b => (hF t ht b).trans (rx t ht)
set_option maxHeartbeats 600000 in
/-- The next 32. -/
theorem step32 (I : In W m0 R B T n nb thr) (D : Dst W R Rt B n nr nb) {s : St} (C : Common W m0 R T n regs k s) (U : Upto m0 R Rt B T n thr k s) (hk : k + 32 ≤ n) {c' : List (Ln Lab)}
    (g : ∀ v, v.get regs.n = s.get regs.n → Common W m0 R T n regs (k + 32) v → Upto m0 R Rt B T n thr (k + 32) v → Run code W Q c' v) : Run code W Q (body 32 ++ c') s := by
  obtain ⟨ax, cx, tb, k16, last, kept, src⟩ := C
  obtain ⟨bx, dx, di, r8, x0, bits, right⟩ := U
  obtain ⟨⟨p1, p2, p3, p4⟩, wrD, topD, roomD⟩ := D
  have top := I.top; have room := I.room
  have e : body 32 ++ c' = .i (.ldy .x2 ⟨.ax, none, 0, 0, .x1⟩) :: .i (.ldz .x3 ⟨.ax, none, 16, 0, .x1⟩) :: (maskI 32 (.avx2 (.bin .maxu 32 .x4 .x0 .x2)) .x4 .r9 ++
    (.i (.st 4 ⟨.bx, none, 0, 0, .x1⟩ .r9) :: .i (.ext .r10 .r9 16) :: .i (.avx2 (.popc .r10 .r10)) :: (rightI ⟨.r11, .r12, .r13, .r9, .x4, .x2⟩ 28 4 ++ (.i (.avx2 (.sto 16 ⟨.dx, some .r8, 0, 0, .x1⟩ .x4)) ::
    .i (.lea .q .r10 ⟨.r8, some .r10, 0, 0, .x1⟩) :: (rightI ⟨.r11, .r12, .r13, .r9, .x2, .x3⟩ 12 20 ++ (.i (.avx2 (.sto 16 ⟨.dx, some .r10, 0, 0, .x1⟩ .x2)) :: (endI 32 ++ c'))))))) := rfl
  rw [e]
  yo (I.rd s.ax 32 (by omega) (by omega))
  yo (I.rd (s.ax + 16) 16 (by omega) (by omega))
  have rs : ∀ j, j < 32 → s.m (s.ax + j) = rk m0 R n (k + j) := fun j hj => by
    rw [ax, Nat.add_assoc, src _ (by omega) (by omega)]; exact (pad_in (n := n) (r := fun j => m0 (R + j)) (by omega)).symm
  refine mask_ok (c := .x4) (m := .r9) (f := .avx2 (.bin .maxu 32 .x4 .x0 .x2)) (r := rk m0 R n) (k := k) (.inl rfl) (by decide) (by exact x0) I.thr trivial (by rfl) (by exact rs) fun Y z cf l => ?_
  have G := Grp.of thr (rk m0 R n) (k := k) (.inl rfl) (by omega)
  have ol := ones_le (f := marks thr (rk m0 R n)) (n := k)
  dsimp only [St.setx, St.set]
  generalize group thr (rk m0 R n) k 32 = w at *
  have le := G.le; have cnt := G.cnt
  have lo : Bits (marks thr (rk m0 R n)) k 16 w := fun t ht => G.bits t (by omega)
  have hi : Bits (marks thr (rk m0 R n)) (k + 16) 16 (w / 65536) := fun t ht => by
    have := G.bits (16 + t) (by omega); rwa [Nat.pow_add, ← Nat.div_div_eq_div_mul, ← Nat.add_assoc] at this
  have mid := lo.ones (j := 16) (Nat.le_refl _)
  have p16 := pop_le (n := 16) (v := w)
  have w1 := I.wr s.bx 4 (by omega) (by omega) (by decide)
  yo w1
  x1; y1; rw [pop_low]
  refine right_ok I (by decide) (.inl ⟨rfl, rfl, rfl⟩) (by exact kept.put w1) (by exact di) (by exact G.lt) fun A B' P F z cf l hF => ?_
  simp only [Nat.reducePow, Nat.pow_zero, Nat.div_one, St.get, St.getx, St.set, St.setx] at hF ⊢
  have w2 := wrD (s.dx + s.r8) 16 (by omega) (by omega) (by decide)
  yo w2
  y1
  refine right_ok I (by decide) (.inr ⟨rfl, rfl, rfl⟩) (by exact (kept.put w1).put w2) (by exact di) (by exact G.lt) fun A B' P F2 z cf l hF2 => ?_
  simp only [Nat.reducePow, St.get, St.getx, St.set, St.setx] at hF2 ⊢
  have w3 := wrD (s.dx + (s.r8 + pop 16 w)) 16 (by omega) (by omega) (by decide)
  yo w3
  unfold endI; simp only [List.cons_append, List.nil_append]
  y1; rw [G.pop]; x1; x1; x1
  refine g _ rfl ⟨by dsimp only; omega, cx, di, ⟨by omega, hk⟩, last, ((kept.put w1).put w2).put w3, fun j h1 h2 => ?_⟩ ⟨by dsimp only; omega, dx, di, by dsimp only; omega, x0, ?_, ?_⟩
  · dsimp only; rw [put_out (by omega), put_out (by omega), put_out (by omega)]; exact src j (by omega) h2
  · dsimp only; rw [put_vals G.byte, bx]; exact ((bits.more (w := 32) (by omega) rfl).keep (by omega)).keep (by omega)
  · dsimp only; rw [dx, r8, ← mid]
    refine ((right.keep (by omega)).store lo fun t ht b => (hF t ht b).trans ?_).store hi fun t ht b => (hF2 t ht b).trans ?_
    · exact rs t (by omega)
    · exact (ite_eq_left ht).trans ((congrArg s.m (by omega)).trans ((rs (16 + t) (by omega)).trans (congrArg _ (by omega))))
/-- **It writes the bitmap and the larger ranks, and its result is how many those are.** -/
theorem part_ok (I : In W m0 R B T n nb thr) (D : Dst W R Rt B n nr nb) (arg : W.args 0 = R ∧ W.args 1 = Rt ∧ W.args 2 = B ∧ W.args 3 = n ∧ W.args 4 % 256 = thr) (tb : W.glob 0 = T) {s : St} (hs : s.m = m0) :
    Run code W (fun t => Done R Rt B n thr m0 t.m t.rt) (code .entry) s := by
  obtain ⟨a0, a1, a2, a3, a4⟩ := arg
  have top := I.top
  subst hs
  have go : ∀ v : St, Common W s.m R T n regs 0 v → Upto s.m R Rt B T n thr 0 v → v.si = n → Run code W (fun t => Done R Rt B n thr s.m t.m t.rt) (code .go) v := fun v C U hn =>
    go_ok I ⟨by decide, by decide, by decide⟩ names (E := Upto s.m R Rt B T n thr)
      ⟨fun K U => ⟨(K.r .bx (by decide) (by decide) (by decide) (by decide)).trans U.bx, (K.r .dx (by decide) (by decide) (by decide) (by decide)).trans U.dx,
        (K.r .di (by decide) (by decide) (by decide) (by decide)).trans U.di, (K.r .r8 (by decide) (by decide) (by decide) (by decide)).trans U.r8,
        fun j => (congrFun (K.x .x0 (by decide) (by decide)) j).trans (U.x0 j), by rw [K.m]; exact U.bits, by rw [K.m]; exact U.right⟩,
      fun hz C U hk g => by
        rcases hz with rfl | rfl
        · exact step32 I D C U hk g
        · exact step16 I D C U hk g,
      fun h1 h2 h3 _ x1 K U => have_ok I D ⟨h1, h2, h3⟩ x1 K U, fun h U _ => done_ok (Nat.le_refl _) U.r8 (fun i hi => U.bits i (by omega)) U.right⟩ C U hn
  have t : byteOf (W.args 4 / 256 ^ 0 % 256) 0 = BitVec.ofNat 8 thr := dup_arg (j := 0) (by rw [Nat.pow_zero, Nat.div_one]; exact a4)
  uc
  iterate 12 refine .i trivial ?_
  dsimp only [next, St.set, St.get, St.setx, St.getx, St.src, St.fl, Sz.opd, World.arg]
  simp only [a0, a1, a2, a3, tb, Nat.zero_lt_succ, ite_true]
  have b0 : ∀ m, Marked thr (rk s.m R n) B m 0 := fun _ i h => absurd h (Nat.not_lt_zero _)
  have r0 : ∀ m, Rights (marks thr (rk s.m R n)) (rk s.m R n) Rt m 0 := fun _ i h => absurd h (Nat.not_lt_zero _)
  xj c
  · exact go _ ⟨rfl, rfl, rfl, ⟨rfl, Nat.zero_le _⟩, fun h => absurd h (by omega), fun _ _ _ _ => rfl, fun _ _ _ => rfl⟩ ⟨rfl, rfl, rfl, rfl, fun _ => t, b0 _, r0 _⟩ rfl
  · yo (I.rd (R + n - 16) 16 (by omega) (by omega))
    refine .jmp (go _ ⟨rfl, rfl, rfl, ⟨rfl, Nat.zero_le _⟩, fun h j hj => ?_, fun _ _ _ _ => rfl, fun _ _ _ => rfl⟩ ⟨rfl, rfl, rfl, rfl, fun _ => t, b0 _, r0 _⟩ rfl)
    exact (ite_eq_left hj).trans (congrArg s.m (by omega))
end Minlz.Huffman.AMD64.PartRight
