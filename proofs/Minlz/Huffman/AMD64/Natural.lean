import Minlz.Huffman.AMD64.Verticals
import Minlz.Huffman.Natural
/-! The Huffman decoder on amd64: natural flat codes. Each number of bits has loops for 32 and 16 values, and one for the end of the block. -/
namespace Minlz.Huffman.AMD64
open Minlz.Asm
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {P : Prog} {ops : List Op} {n k : Nat} {m0 m : Nat → Byte} {Q : St → Prop} {o : Op} {c' : List (Ln Lab)} {s : St} {V : Nat → Nat → Byte} {T : Nat → Byte} {d z q : Nat}

/-! ### The codes -/
def natB (d : Nat) : Nat := 8320 + 96 * (d - 2)
def binm (f : Yf) (z d a D : Nat) : Ln Lab := .i (.avx2 (.binm f z (yx d) (yx a) ⟨.r8, none, D, 0, .x1⟩))
theorem binm_ok (E : Env W A P ops m0) (TB : Tab W m0) (K : Kept W m0 m) (r8 : s.r8 = W.glob 0) (hz : z = 32 ∨ z = 16) {f : Yf} (hf : f = .shuf ∨ f = .mul) {d a D : Nat} (hd : d < 32) (ha : a < 32) (lt : D + 32 ≤ 9568)
    (g : ∀ F, (∀ j, j < z → F j = Yf.op (V a) (fun i => decTab (D + i)) f j) → Run code W Q c' (vst s (upd V d F) m)) : Run code W Q (binm f z d a D :: c') (vst s V m) := by
  have tt := TB.top E
  have e : s.r8 + D = W.glob 0 + D := by rw [r8]
  refine .i ?_ ?_
  · dsimp only [ok, Y.ok, Rd, St.get, St.idx, Sc.mul, St.ea]; nw; exact .inr (.inr (TB.rd _ e (by omega)))
  · dsimp only [next, Y.next]; rw [vst_get ha, vst_set hd]
    dsimp only [St.get, St.idx, Sc.mul, St.ea]; nw
    refine g _ fun j hj => ?_
    have v : ∀ i, i < 32 → m (s.r8 + D + i) = decTab (D + i) := fun i hi => TB.at E K _ e (by omega)
    rw [ite_eq_left hj]
    rcases hf with rfl | rfl
    · simp only [Yf.op]; rw [v j (by omega)]
    · simp only [Yf.op, lanes, lane, le]; rw [v _ (by omega), v _ (by omega)]
/-- The table's row `q` for `d` bits, which is there twice. -/
theorem nat_row {i : Nat} (d2 : 2 ≤ d) (d7 : d ≤ 7) (hq : q < 3) (hi : i < 32) : decTab (natB d + 32 * q + i) = nat3 d q (i % 16) := by
  unfold decTab natB
  rw [ite_eq_right (by omega), ite_eq_right (by omega), ite_eq_right (by omega), ite_eq_right (by omega), ite_eq_right (by omega), ite_eq_right (by omega), ite_eq_left (by omega),
    show 2 + (8320 + 96 * (d - 2) + 32 * q + i - 8320) / 96 = d by omega, show (8320 + 96 * (d - 2) + 32 * q + i - 8320) % 96 / 32 = q by omega, show (8320 + 96 * (d - 2) + 32 * q + i) % 16 = i % 16 by omega]
/-- Two bytes of the lanes that an instruction gives. -/
theorem lane_get {f : Nat → Byte} {g : Nat → Nat} {i z : Nat} (h : ∀ j, j < z → f j = lanes 2 g j) (hi : 2 * i + 1 < z) : lane 2 f i = g i % 65536 := by
  have e : lane 2 f i = (f (2 * i)).toNat + 256 * (f (2 * i + 1)).toNat := by simp [lane, le]
  rw [e, h _ (by omega), h _ hi]
  simp only [lanes, byteOf, show 2 * i / 2 = i by omega, show (2 * i + 1) / 2 = i by omega, show 2 * i % 2 = 0 by omega, show (2 * i + 1) % 2 = 1 by omega, BitVec.toNat_ofNat, Nat.pow_zero, Nat.pow_one, Nat.div_one, Nat.reducePow]
  omega
/-- The code goes to the top of two bytes and down again. -/
theorem up_down {x r : Nat} (d7 : d ≤ 7) (hr : r < 8) : x * 2 ^ (16 - d - r) % 65536 / 2 ^ (16 - d) = x / 2 ^ r % 2 ^ d := by
  rw [show 65536 = 2 ^ (16 - d) * 2 ^ d by rw [← Nat.pow_add, show 16 - d + d = 16 by omega], Nat.mod_mul_right_div_self]
  congr 1
  rw [show 2 ^ (16 - d) = 2 ^ r * 2 ^ (16 - d - r) by rw [← Nat.pow_add]; congr 1; omega]
  exact Nat.mul_div_mul_right _ _ (Nat.two_pow_pos _)
def unpackI (d z : Nat) : List (Ln Lab) := [binm .shuf z 1 0 (natB d), binm .shuf z 2 0 (natB d + 32), binm .mul z 1 1 (natB d + 64), binm .mul z 2 2 (natB d + 64), shi false z (16 - d) 1 1, shi false z (16 - d) 2 2, bin .pack z 0 1 2]
/-- 8 codes, which are in lanes of 2 bytes. `q` says which half of the 16. -/
theorem half_lane (d2 : 2 ≤ d) (d7 : d ≤ 7) (hz : z ≤ 32) {X f1 f2 f3 : Nat → Byte} (hq : q < 2) (h1 : ∀ j, j < z → f1 j = Yf.op X (fun i => decTab (natB d + 32 * q + i)) .shuf j)
    (h2 : ∀ j, j < z → f2 j = Yf.op f1 (fun i => decTab (natB d + 64 + i)) .mul j) (h3 : ∀ j, j < z → f3 j = lanes 2 (fun i => lane 2 f2 i / 2 ^ (16 - d)) j) {h i : Nat} (hi : i < 8) (hh : 16 * h + 16 ≤ z) :
    lane 2 f3 (h * 8 + i) = lane16 (fun i => X (h * 16 + i)) d (8 * q + i) := by
  have b7 : (8 * q + i) * d ≤ 15 * 7 := Nat.mul_le_mul (by omega) d7
  have p : ∀ p, p < 2 → f1 (2 * (h * 8 + i) + p) = X (h * 16 + ((8 * q + i) * d / 8 + p)) := fun p hp => by
    have e : decTab (natB d + 32 * q + (2 * (h * 8 + i) + p)) = BitVec.ofNat 8 ((8 * q + i) * d / 8 + p) := by
      rw [nat_row d2 d7 (by omega) (by omega), show (2 * (h * 8 + i) + p) % 16 = 2 * i + p by omega]
      obtain rfl | rfl : q = 0 ∨ q = 1 := by omega
      all_goals simp only [nat3, show (2 * i + p) / 2 = i by omega, show (2 * i + p) % 2 = p by omega, Nat.mul_zero, Nat.zero_add, Nat.mul_one]
    rw [h1 _ (by omega), shuf_at (y := fun i => decTab (natB d + 32 * q + i)) e (by omega), ite_eq_left (by omega)]
    exact congrArg X (by omega)
  have l1 : lane 2 f1 (h * 8 + i) = (X (h * 16 + (8 * q + i) * d / 8)).toNat + 256 * (X (h * 16 + ((8 * q + i) * d / 8 + 1))).toNat := by
    have e : lane 2 f1 (h * 8 + i) = (f1 (2 * (h * 8 + i) + 0)).toNat + 256 * (f1 (2 * (h * 8 + i) + 1)).toNat := by simp [lane, le]
    rw [e, p 0 (by decide), p 1 (by decide), Nat.add_zero]
  have r8 : (8 * q + i) * d % 8 = i * d % 8 := by rw [Nat.add_mul, Nat.mul_assoc]; omega
  have p2 : 2 ^ (16 - d - i * d % 8) ≤ 2 ^ 14 := Nat.pow_le_pow_right (by decide) (by omega)
  have l2 : lane 2 (fun i => decTab (natB d + 64 + i)) (h * 8 + i) = 2 ^ (16 - d - i * d % 8) := by
    have e : ∀ p, p < 2 → decTab (natB d + 64 + (2 * (h * 8 + i) + p)) = byteOf (2 ^ (16 - d - i * d % 8)) p := fun p hp => by
      rw [nat_row (q := 2) d2 d7 (by decide) (by omega), show (2 * (h * 8 + i) + p) % 16 = 2 * i + p by omega]
      simp only [nat3, show (2 * i + p) / 2 = i by omega, show (2 * i + p) % 2 = p by omega]
    have e' : lane 2 (fun i => decTab (natB d + 64 + i)) (h * 8 + i) = (decTab (natB d + 64 + (2 * (h * 8 + i) + 0))).toNat + 256 * (decTab (natB d + 64 + (2 * (h * 8 + i) + 1))).toNat := by simp [lane, le]
    rw [e', e 0 (by decide), e 1 (by decide)]
    generalize 2 ^ (16 - d - i * d % 8) = y at *
    simp only [byteOf, BitVec.toNat_ofNat, Nat.pow_zero, Nat.pow_one, Nat.div_one, Nat.reducePow]
    omega
  rw [lane_get h3 (by omega), lane_get (g := fun i => lane 2 f1 i * lane 2 (fun i => decTab (natB d + 64 + i)) i) (by simpa only [Yf.op] using h2) (by omega), l1, l2, up_down d7 (by omega), lane16, r8]
  refine Nat.mod_eq_of_lt (Nat.lt_of_lt_of_le (Nat.mod_lt _ (Nat.two_pow_pos _)) (Nat.pow_le_pow_right (n := 2) (by decide) (show d ≤ 16 by omega)))
theorem unpack_ok (E : Env W A P ops m0) (TB : Tab W m0) (K : Kept W m0 m) (r8 : s.r8 = W.glob 0) (hz : z = 32 ∨ z = 16) (d2 : 2 ≤ d) (d7 : d ≤ 7)
    (g : ∀ V', (∀ i, 8 ≤ i → V' i = V i) → (∀ j, j < z → (V' 0 j).toNat = lane16 (fun i => V 0 (j / 16 * 16 + i)) d (j % 16)) → Run code W Q c' (vst s V' m)) : Run code W Q (unpackI d z ++ c') (vst s V m) := by
  have nb : natB d + 96 ≤ 9568 := by unfold natB; omega
  unfold unpackI; simp only [List.cons_append, List.nil_append]
  refine binm_ok E TB K r8 hz (.inl rfl) (by decide) (by decide) (by omega) fun f1 h1 => ?_
  refine binm_ok E TB K r8 hz (.inl rfl) (by decide) (by decide) (by omega) fun g1 k1 => ?_
  refine binm_ok E TB K r8 hz (.inr rfl) (by decide) (by decide) (by omega) fun f2 h2 => ?_
  refine binm_ok E TB K r8 hz (.inr rfl) (by decide) (by decide) (by omega) fun g2 k2 => ?_
  refine shi_ok (by decide) (by decide) (shi_ok (by decide) (by decide) (bin_ok (by decide) (by decide) (by decide) (g _ (fun i hi => ?_) fun j hj => ?_)))
  · simp only [upd, show i ≠ 0 by omega, show i ≠ 1 by omega, show i ≠ 2 by omega, ite_false]
  · rw [upd_eq, ite_eq_left hj]
    simp (decide := true) only [upd, ite_false, ite_true] at h2 k1 k2 ⊢
    have a := fun i hi => half_lane (q := 0) (X := V 0) (f3 := fun j => if j < z then lanes 2 (fun i => lane 2 f2 i / 2 ^ (16 - d)) j else 0) d2 d7 (by omega) (by decide) h1 h2 (fun j hj => ite_eq_left hj) (h := j / 16) (i := i) hi (by omega)
    have b := fun i hi => half_lane (q := 1) (X := V 0) (f3 := fun j => if j < z then lanes 2 (fun i => lane 2 g2 i / 2 ^ (16 - d)) j else 0) d2 d7 (by omega) (by decide) k1 k2 (fun j hj => ite_eq_left hj) (h := j / 16) (i := i) hi (by omega)
    have p7 : 2 ^ d ≤ 128 := show 2 ^ d ≤ 2 ^ 7 from Nat.pow_le_pow_right (by decide) d7
    have sat : ∀ v, v < 2 ^ d → (sat8 v).toNat = v := fun v h => by
      unfold sat8; rw [ite_eq_left (by omega), ite_eq_left (by omega), BitVec.toNat_ofNat]; exact Nat.mod_eq_of_lt (by omega)
    simp only [Yf.op]
    by_cases c : j % 16 < 8
    · rw [ite_eq_left c, a _ (Nat.mod_lt _ (by decide)), sat _ lane16_lt]; congr 1; omega
    · rw [ite_eq_right c, b _ (Nat.mod_lt _ (by decide)), sat _ lane16_lt]; congr 1; omega

/-! ### 32 or 16 values, or the last ones -/
/-- The bytes of the next codes. 32 codes have 16 bytes for each half. -/
def winI (d z : Nat) : List (Ln Lab) := .i (.ldz .x0 ⟨.si, none, 0, 0, .x1⟩) :: if z = 32 then [.i (.avx2 (.ins .x0 .x0 ⟨.si, none, 2 * d, 0, .x1⟩))] else []
theorem win_ok (hz : z = 32 ∨ z = 16) (ro : W.ro s.si 16) (ro2 : z = 32 → W.ro (s.si + 2 * d) 16) (lt : s.si + 2 * d < 18446744073709551616)
    (g : ∀ X, (∀ j, j < z → X j = s.m (s.si + (j / 16 * (2 * d) + j % 16))) → Run code W Q c' { s with x0 := X }) : Run code W Q (winI d z ++ c') s := by
  unfold winI; rw [List.cons_append]
  yr ro
  rcases hz with rfl | rfl
  · rw [ite_eq_left rfl]; simp only [List.cons_append, List.nil_append]
    yr (ro2 rfl)
    refine g _ fun j hj => ?_
    by_cases c : j < 16
    · rw [ite_eq_left c, ite_eq_left c]; exact congrArg s.m (by rw [show j / 16 = 0 by omega]; omega)
    · rw [ite_eq_right c]; exact congrArg s.m (by rw [show j / 16 = 1 by omega]; omega)
  · rw [ite_eq_right (by decide)]
    refine g _ fun j hj => ?_
    rw [ite_eq_left hj]; exact congrArg s.m (by rw [show j / 16 = 0 by omega]; omega)
theorem Table.hi (H : Table d T V) (d7 : d ≤ 7) {V' : Nat → Nat → Byte} (h : ∀ i, 8 ≤ i → V' i = V i) : Table d T V' := fun q hq j hj => by
  rw [h _ (by have := tab_le d d7; omega)]; exact H q hq j hj
theorem Table.reg (H : Table d T V) (d7 : d ≤ 7) {u : St} (h : u = vst u V u.m) : Table d T (regsOf u) := fun q hq j hj => by
  rw [show regsOf u (tab d + q) = V (tab d + q) by rw [h]; exact vst_get (by have := tab_le d d7; omega)]; exact H q hq j hj
theorem regs_v {s u : St} (h : u.v = s.v) : ∀ i, 8 ≤ i → regsOf u i = regsOf s i
  | n + 6, _ => by simp only [regsOf, yx, St.getx, h]
/-- After `16 q` values. -/
structure Nt (W : World) (A : Adrs) (P : Prog) (n k : Nat) (m : Nat → Byte) (o : Op) (T : Nat → Byte) (q : Nat) (s : St) : Prop where
  F : Fixed W A P n k s
  dx : s.dx = o.at A + 16 * q
  si : s.si = A.blk + o.bm + 2 * (q * o.d)
  cx : 16 * q + s.cx = o.k
  r10 : s.r10 = A.blk + P.blockLen
  tb : Table o.d T (regsOf s)
  m : s.m = put m (o.at A) (16 * q) (vnat P o T)
/-- The codes and their values, of which `N` are in the block. -/
theorem vals_ok (H : Nats W A P ops m0 m o) (TB : Tab W m0) (hz : z = 32 ∨ z = 16) (K : Kept W m0 s.m) (r8 : s.r8 = W.glob 0) (tb : Table o.d T (regsOf s)) {N : Nat}
    (hX : ∀ h i, h * 16 < N → h * 16 + 16 ≤ z → i < need o.d (N - h * 16) → s.x0 (h * 16 + i) = o.region P (2 * ((q + h) * o.d) + i))
    (g : ∀ V', Table o.d T V' → (∀ j, j < z → j < N → V' 0 j = vnat P o T (16 * q + j)) → Run code W Q c' (vst s V' s.m)) : Run code W Q (unpackI o.d z ++ (lookI o.d z ++ c')) s := by
  have d2 := H.d2; have d7 := H.d7; have tl := tmp_le d7
  have : Run code W Q (unpackI o.d z ++ (lookI o.d z ++ c')) (vst s (regsOf s) s.m) := by
    refine unpack_ok H.E TB K r8 hz d2 d7 fun V1 a1 c1 => ?_
    refine look_ok d2 d7 (by omega) (tb.hi d7 a1) (fun j hj => by rw [c1 j hj]; exact lane16_lt) fun V2 a2 c2 => ?_
    refine g V2 (tb.hi d7 fun i hi => (a2 i (by omega)).trans (a1 i hi)) fun j hj hN => ?_
    have jd : j % 16 * o.d + o.d ≤ min (N - j / 16 * 16) 16 * o.d := by rw [← Nat.succ_mul]; exact Nat.mul_le_mul_right _ (by omega)
    have e := natural_code (f := o.region P) (q := q + j / 16) (j := j % 16) (d := o.d) (X := fun i => regsOf s 0 (j / 16 * 16 + i)) (need := need o.d (N - j / 16 * 16)) (fun i hi => hX (j / 16) i (by omega) (by omega) hi) (by unfold need; omega) (by omega)
    rw [c2 j hj, c1 j hj, ← e, show 16 * (q + j / 16) + j % 16 = 16 * q + j by omega]; rfl
  rwa [vst_self] at this

/-! ### The loops -/
structure NNames (d : Nat) (l l32 l16 ex ld8 ld4 ld2 ld1 ldd st8 st4 st2 std : Lab) : Prop where
  hd : code l = tabsI d (2 ^ (d - 4)) 0 ++ [.i (.cmp .q .cx (.i 32)), .jcc .b l16, .i (.lea .q .ax ⟨.si, none, 2 * d + 16, 0, .x1⟩), .i (.cmp .q .ax (.r .r10)), .jcc .a l16, .jmp l32]
  c32 : code l32 = winI d 32 ++ (unpackI d 32 ++ (lookI d 32 ++ [stv 32 0, .i (.add .q .si .si (.i (4 * d))), .i (.add .q .dx .dx (.i 32)), .i (.avx2 (.subs .cx 32)), .i (.cmp .q .cx (.i 32)), .jcc .b l16,
    .i (.lea .q .ax ⟨.si, none, 2 * d + 16, 0, .x1⟩), .i (.cmp .q .ax (.r .r10)), .jcc .be l32, .jmp l16]))
  c16 : code l16 = .i (.cmp .q .cx (.i 16)) :: .jcc .b ex :: .i (.lea .q .ax ⟨.si, none, 16, 0, .x1⟩) :: .i (.cmp .q .ax (.r .r10)) :: .jcc .a ex ::
    (winI d 16 ++ (unpackI d 16 ++ (lookI d 16 ++ [stv 16 0, .i (.add .q .si .si (.i (2 * d))), .i (.add .q .dx .dx (.i 16)), .i (.avx2 (.subs .cx 16)), .jmp l16])))
  ce : code ex = .i (.tst .q .cx) :: .jcc .e .advance :: .i (.mov .d .ax (.i 16)) :: .i (.cmp .q .cx (.r .ax)) :: .i (.csel .lt .q .ax .cx .ax) :: .i (.avx2 (.muli .r9 .ax d)) :: .i (.add .q .r9 .r9 (.i 7)) :: .i (.avx2 (.shr .r9 3)) :: ldI (decLd .r9 .r14 .r11) ld8 ldd
  ld : Load code (decLd .r9 .r14 .r11) ld8 ld4 ld2 ld1 ldd
  cd : code ldd = unpackI d 16 ++ (lookI d 16 ++ stI (decSt .ax .r14 .x0 .x1) st8 std)
  st : Store code (decSt .ax .r14 .x0 .x1) st8 st4 st2 std
  cs : code std = [.i (.add .q .si .si (.i (2 * d))), .i (.add .q .dx .dx (.i 16)), .i (.avx2 (.subs .cx 16)), .jcc .gt ex, .jmp .advance]
variable {l l32 l16 ex ld8 ld4 ld2 ld1 ldd st8 st4 st2 std : Lab}
/-- After `z` more values. -/
theorem Nt.more (V : Nt W A P n k m o T q s) {u : St} {h : Nat} (F : Fixed W A P n k u) (hh : 16 * h ≤ s.cx) (dx : u.dx = s.dx + 16 * h) (si : u.si = s.si + 2 * h * o.d) (cx : u.cx = s.cx - 16 * h) (r10 : u.r10 = s.r10) (tb : Table o.d T (regsOf u))
    {f : Nat → Byte} (hf : ∀ j, j < 16 * h → f j = vnat P o T (16 * q + j)) (hm : u.m = put s.m s.dx (16 * h) f) : Nt W A P n k m o T (q + h) u := by
  have a := V.dx; have b := V.si; have c := V.cx
  refine ⟨F, by omega, ?_, by omega, r10.trans V.r10, tb, ?_⟩
  · rw [si, b, Nat.add_mul, Nat.mul_add, Nat.mul_assoc 2 h]; omega
  · rw [hm, V.m, a, put_app hf, Nat.mul_add]
theorem Nt.kept (H : Nats W A P ops m0 m o) (V : Nt W A P n k m o T q s) : Kept W m0 s.m := by
  rw [V.m]; exact (H.E.out H.fits).kept H.kp (by have := V.cx; omega)
theorem n32_ok (N : NNames o.d l l32 l16 ex ld8 ld4 ld2 ld1 ldd st8 st4 st2 std) (H : Nats W A P ops m0 m o) (TB : Tab W m0) (g : ∀ {q : Nat} {u : St}, Nt W A P n k m o T q u → Run code W Q (code l16) u) :
    ∀ (r : Nat) {q : Nat} {s : St}, s.cx = r → 32 ≤ r → s.si + (2 * o.d + 16) ≤ s.r10 → Nt W A P n k m o T q s → Run code W Q (code l32) s := by
  intro r
  induction r using Nat.strongRecOn with
  | _ r ih =>
  intro q s hr r32 room V
  have K := V.kept H; have cx := V.cx; have dx := V.dx; have r10 := V.r10; have out := H.E.out H.fits; have top := H.E.outTop H.fits; have bt := H.E.top; have lt := H.lt
  obtain ⟨-, ro, val⟩ := H.next K V.si cx
  have n16 : ∀ N, 16 ≤ N → need o.d N ≤ 16 := fun N _ => Nat.le_trans (need_le H.d7) (by decide)
  rw [N.c32]
  refine win_ok (.inl rfl) (ro _ _ (Nat.le_refl _) (by omega)) (fun _ => ro _ _ (by omega) (by omega)) (by omega) fun X hX => ?_
  refine vals_ok (q := q) (N := 32) H TB (.inl rfl) (by exact K) (by exact V.F.r8) (V.tb.hi H.d7 (regs_v rfl)) (fun h i h1 h2 hi => ?_) fun V' tb' hv => ?_
  · have := n16 (32 - h * 16) (by omega)
    dsimp only; rw [hX _ (by omega), show (h * 16 + i) / 16 = h by omega, show (h * 16 + i) % 16 = i by omega]
    have hd : h * (2 * o.d) ≤ 1 * (2 * o.d) := Nat.mul_le_mul_right _ (by omega)
    rw [val _ (by omega)]; congr 1
    rw [Nat.add_mul, Nat.mul_add, Nat.mul_left_comm h]; omega
  · refine stv_ok (.inl rfl) (out.wr (by dsimp only; omega) (by dsimp only; omega) (by decide)) (by dsimp only; omega) ?_
    dsimp only
    x1; x1; y1
    have next : ∀ u : St, Table o.d T (regsOf u) → Fixed W A P n k u → u.dx = s.dx + 32 → u.si = s.si + 4 * o.d → u.cx = s.cx - 32 → u.r10 = s.r10 → u.m = put s.m (s.dx + 0) 32 (V' 0) → Nt W A P n k m o T (q + 2) u := fun u tb F e1 e2 e3 e4 e5 =>
      V.more F (by omega) e1 e2 e3 e4 tb (fun j hj => hv j hj hj) e5
    x1; xj c1
    · exact g (next _ (tb'.reg H.d7 rfl) (fixed V.F) rfl rfl rfl rfl rfl)
    · x1; x1; xj c2
      · exact ih (s.cx - 32) (by omega) rfl (by omega) (by dsimp only; omega) (next _ (tb'.reg H.d7 rfl) (fixed V.F) rfl rfl rfl rfl rfl)
      · exact .jmp (g (next _ (tb'.reg H.d7 rfl) (fixed V.F) rfl rfl rfl rfl rfl))
theorem n16_ok (N : NNames o.d l l32 l16 ex ld8 ld4 ld2 ld1 ldd st8 st4 st2 std) (H : Nats W A P ops m0 m o) (TB : Tab W m0) (g : ∀ {q : Nat} {u : St}, Nt W A P n k m o T q u → Run code W Q (code ex) u) :
    ∀ (r : Nat) {q : Nat} {s : St}, s.cx = r → Nt W A P n k m o T q s → Run code W Q (code l16) s := by
  intro r
  induction r using Nat.strongRecOn with
  | _ r ih =>
  intro q s hr V
  have K := V.kept H; have cx := V.cx; have dx := V.dx; have r10 := V.r10; have out := H.E.out H.fits; have top := H.E.outTop H.fits; have bt := H.E.top; have lt := H.lt; have d7 := H.d7
  obtain ⟨nx, ro, val⟩ := H.next K V.si cx
  have ex' : ∀ u : St, Fixed W A P n k u → u.dx = s.dx → u.si = s.si → u.cx = s.cx → u.r10 = s.r10 → u.v = s.v → u.m = s.m → Nt W A P n k m o T q u := fun u F e1 e2 e3 e4 e5 e6 =>
    ⟨F, by rw [e1]; exact dx, by rw [e2]; exact V.si, by rw [e3]; exact cx, by rw [e4]; exact r10, V.tb.hi d7 (regs_v e5), by rw [e6]; exact V.m⟩
  rw [N.c16]; x1; xj c1
  · exact g (ex' _ (fixed V.F) rfl rfl rfl rfl rfl rfl)
  · x1; x1; xj c2
    · exact g (ex' _ (fixed V.F) rfl rfl rfl rfl rfl rfl)
    · refine win_ok (.inr rfl) (ro _ _ (Nat.le_refl _) (by dsimp only; omega)) (fun e => absurd e (by decide)) (by dsimp only; omega) fun X hX => ?_
      refine vals_ok (q := q) (N := 16) H TB (.inr rfl) (by exact K) (by exact V.F.r8) (V.tb.hi H.d7 (regs_v rfl)) (fun h i h1 h2 hi => ?_) fun V' tb' hv => ?_
      · have : need o.d (16 - h * 16) ≤ 14 := need_le d7
        obtain rfl : h = 0 := by omega
        dsimp only at hX ⊢; rw [hX _ (by omega), show (0 * 16 + i) / 16 = 0 by omega, show (0 * 16 + i) % 16 = i by omega, Nat.zero_mul, Nat.zero_add]
        exact val _ (by omega)
      · refine stv_ok (.inr rfl) (out.wr (by dsimp only; omega) (by dsimp only; omega) (by decide)) (by dsimp only; omega) ?_
        dsimp only
        x1; x1; y1
        refine .jmp (ih (s.cx - 16) (by omega) (q := q + 1) rfl (V.more (fixed V.F) (by omega) rfl rfl rfl rfl (tb'.reg d7 rfl) (fun j hj => hv j hj hj) rfl))
/-- The end of the block: the code loads the bytes that are there, and stores the values that are left. -/
theorem nex_ok (N : NNames o.d l l32 l16 ex ld8 ld4 ld2 ld1 ldd st8 st4 st2 std) (H : Nats W A P ops m0 m o) (TB : Tab W m0) (g : Goes W Q A P n k (put m (o.at A) o.k (vnat P o T))) :
    ∀ (r : Nat) {q : Nat} {s : St}, s.cx = r → Nt W A P n k m o T q s → Run code W Q (code ex) s := by
  intro r
  induction r using Nat.strongRecOn with
  | _ r ih =>
  intro q s hr V
  have K := V.kept H; have cx := V.cx; have dx := V.dx; have r10 := V.r10; have out := H.E.out H.fits; have top := H.E.outTop H.fits; have bt := H.E.top; have lt := H.lt; have d7 := H.d7; have d2 := H.d2
  obtain ⟨nx, ro, val⟩ := H.next K V.si cx
  rw [N.ce]; x1; xj c1
  · exact g _ (fixed V.F) (by dsimp only; rw [V.m, show 16 * q = o.k by omega])
  · x1; x1
    refine .i ?_ ?_
    · dsimp only [ok, holds, Sz.slt]; exact Option.some_ne_none _
    dsimp only [next, holds, Sz.slt, St.set, St.get, St.src, Sz.opd]
    have mn : (if (some (decide ((s.cx + 9223372036854775808) % 18446744073709551616 < (16 + 9223372036854775808) % 18446744073709551616))) = some true then s.cx else 16) = min s.cx 16 := by
      simp only [Option.some.injEq, decide_eq_true_eq]; split <;> omega
    rw [mn]
    have nl : need o.d s.cx ≤ 14 := need_le d7
    have md : min s.cx 16 * o.d ≤ 16 * 7 := Nat.mul_le_mul (Nat.min_le_right _ _) d7
    y1; x1; y1
    rw [show (min s.cx 16 * o.d + 7) / 8 = need o.d s.cx from rfl]
    refine dec_load H.E TB (by decide) N.ld (by exact K) (by exact V.F.r8) (fun a w h1 h2 => ro a w h1 (by dsimp only [St.get] at h2; omega)) (by dsimp only; omega) (by dsimp only [St.get]; omega) fun p1 p2 X Y z1 cf1 l1 hX => ?_
    dsimp only [St.get] at hX
    rw [N.cd]
    refine vals_ok (q := q) (N := min s.cx 16) H TB (.inr rfl) (by exact K) (by exact V.F.r8) (V.tb.hi d7 (regs_v rfl)) (fun h i h1 h2 hi => ?_) fun V' tb' hv => ?_
    · obtain rfl : h = 0 := by omega
      have e : need o.d (min s.cx 16 - 0 * 16) = need o.d s.cx := by unfold need; rw [show min (min s.cx 16 - 0 * 16) 16 = min s.cx 16 by omega]
      rw [e] at hi
      dsimp only; rw [hX _ (by omega), ite_eq_left (by omega), show 0 * 16 + i = i by omega]
      exact val _ (by omega)
    · refine dec_store H.E TB (by decide) N.st (by exact K) (by exact V.F.r8) ?_ (by dsimp only [St.set, St.setx]; omega) (by dsimp only [St.set, St.setx, St.get]; omega) fun p3 p4 Y2 z2 cf2 l2 m' hm' => ?_
      · exact out.sub (by dsimp only [St.set, St.setx]; omega) (by dsimp only [St.set, St.setx, St.get]; omega)
      · dsimp only [St.set, St.get, St.getx, St.setx] at hm' ⊢
        rw [N.cs]; x1; x1; y1; xj c2
        · have e16 : min s.cx 16 = 16 := by omega
          rw [e16] at hm' hv
          refine ih (s.cx - 16) (by omega) (q := q + 1) (by dsimp only; omega) (V.more (fixed V.F) (by omega) rfl rfl (by dsimp only; omega) rfl ?_ (fun j hj => hv j hj hj) hm')
          exact (tb'.reg (u := vst s V' s.m) d7 rfl).hi d7 (regs_v rfl)
        · refine .jmp (g _ (fixed V.F) ?_)
          dsimp only
          rw [hm', V.m, dx, put_app fun x hx => hv x (by omega) hx, show 16 * q + min s.cx 16 = o.k by omega]
/-- 8 bits: one value after the other. -/
theorem natd8_ok (E : Env W A P ops m0) (K : Kept W m0 m) (fits : o.Fits P) (d8 : o.d = 8) (bm : o.bm + o.k ≤ P.blockLen) (tb : o.table P) (p : o.p < 256) (lt : o.k < 4294967296)
    (g : Goes W Q A P n k (put m (o.at A) o.k (vnat P o (tabOf A o m0)))) :
    ∀ (r : Nat) {c : Nat} {s : St}, s.cx = r → 0 < r → Fixed W A P n k s → s.dx = o.at A + c → s.si = A.blk + o.bm + c → c + s.cx = o.k → s.r12 = A.rank + o.p → s.m = put m (o.at A) c (vnat P o (tabOf A o m0)) → Run code W Q (code .natd8) s := by
  have out := E.out fits; have top := E.outTop fits; have bt := E.top
  intro r
  induction r with
  | zero => intro c s _ h; exact absurd h (Nat.lt_irrefl 0)
  | succ r ih =>
  intro c s hr _ F dx si cx r12 hm
  have K' : Kept W m0 s.m := by rw [hm]; exact out.kept K (by omega)
  have ro := E.blk s.si 1 (by omega) (by omega)
  have b0 : le s.m s.si 1 = (o.region P c).toNat := by
    rw [E.le K' ro, Op.region, E.block, show A.blk + (o.bm + c) = s.si by omega]; simp only [le, Nat.mul_zero, Nat.add_zero]
  have l0 := (o.region P c).isLt
  obtain ⟨ro2, v2, t2⟩ := rank_ro (i := (o.region P c).toNat) (z := 1) E K' tb p (.inr (by rw [d8]; omega))
  uc; xr ro; rw [b0]
  rw [← r12] at ro2 v2 t2
  xr ro2
  yo (out.wr (a := s.dx) (w := 1) (by omega) (by omega) (by decide))
  x1; x1; x1
  have next : ∀ u : St, Fixed W A P n k u → u.dx = s.dx + 1 → u.si = s.si + 1 → u.cx = s.cx - 1 → u.r12 = s.r12 → u.m = put s.m s.dx 1 (byteOf (le s.m (s.r12 + (o.region P c).toNat) 1)) → u.m = put m (o.at A) (c + 1) (vnat P o (tabOf A o m0)) := fun u _ _ _ _ _ e => by
    rw [e, hm, dx]
    refine put_app fun x hx => ?_
    obtain rfl : x = 0 := by omega
    rw [byte_le _ _ (by decide), ← hm, v2 0 (by decide), vnat, d8, Nat.add_zero, code8]; rfl
  xj h
  · exact ih (c := c + 1) (by dsimp only; omega) (by omega) (fixed F) (by dsimp only; omega) (by dsimp only; omega) (by dsimp only; omega) r12 (next _ (fixed F) rfl rfl rfl rfl rfl)
  · refine .jmp (g _ (fixed F) ?_)
    rw [show o.k = c + 1 by omega]; exact next _ (fixed F) rfl rfl rfl rfl rfl

/-! ### The beginning -/
def nlab : Nat → Lab | 2 => .natd2 | 3 => .natd3 | 4 => .natd4 | 5 => .natd5 | 6 => .natd6 | _ => .natd7
set_option maxRecDepth 20000 in
theorem nnames (d2 : 2 ≤ d) (d7 : d ≤ 7) : ∃ l32 l16 ex ld8 ld4 ld2 ld1 ldd st8 st4 st2 std, NNames d (nlab d) l32 l16 ex ld8 ld4 ld2 ld1 ldd st8 st4 st2 std := by
  obtain rfl | rfl | rfl | rfl | rfl | rfl : d = 2 ∨ d = 3 ∨ d = 4 ∨ d = 5 ∨ d = 6 ∨ d = 7 := by omega
  · exact ⟨.natd232, .natd216, .natd2exact, .natd2ld14lt8, .natd2ld14lt4, .natd2ld14lt2, .natd2ld14one, .natd2ld14done, .natd2st15lt8, .natd2st15lt4, .natd2st15lt2, .natd2st15done, ⟨rfl, rfl, rfl, rfl, ⟨rfl, rfl, rfl, rfl⟩, rfl, ⟨rfl, rfl, rfl⟩, rfl⟩⟩
  · exact ⟨.natd332, .natd316, .natd3exact, .natd3ld12lt8, .natd3ld12lt4, .natd3ld12lt2, .natd3ld12one, .natd3ld12done, .natd3st13lt8, .natd3st13lt4, .natd3st13lt2, .natd3st13done, ⟨rfl, rfl, rfl, rfl, ⟨rfl, rfl, rfl, rfl⟩, rfl, ⟨rfl, rfl, rfl⟩, rfl⟩⟩
  · exact ⟨.natd432, .natd416, .natd4exact, .natd4ld10lt8, .natd4ld10lt4, .natd4ld10lt2, .natd4ld10one, .natd4ld10done, .natd4st11lt8, .natd4st11lt4, .natd4st11lt2, .natd4st11done, ⟨rfl, rfl, rfl, rfl, ⟨rfl, rfl, rfl, rfl⟩, rfl, ⟨rfl, rfl, rfl⟩, rfl⟩⟩
  · exact ⟨.natd532, .natd516, .natd5exact, .natd5ld8lt8, .natd5ld8lt4, .natd5ld8lt2, .natd5ld8one, .natd5ld8done, .natd5st9lt8, .natd5st9lt4, .natd5st9lt2, .natd5st9done, ⟨rfl, rfl, rfl, rfl, ⟨rfl, rfl, rfl, rfl⟩, rfl, ⟨rfl, rfl, rfl⟩, rfl⟩⟩
  · exact ⟨.natd632, .natd616, .natd6exact, .natd6ld6lt8, .natd6ld6lt4, .natd6ld6lt2, .natd6ld6one, .natd6ld6done, .natd6st7lt8, .natd6st7lt4, .natd6st7lt2, .natd6st7done, ⟨rfl, rfl, rfl, rfl, ⟨rfl, rfl, rfl, rfl⟩, rfl, ⟨rfl, rfl, rfl⟩, rfl⟩⟩
  · exact ⟨.natd732, .natd716, .natd7exact, .natd7ld4lt8, .natd7ld4lt4, .natd7ld4lt2, .natd7ld4one, .natd7ld4done, .natd7st5lt8, .natd7st5lt4, .natd7st5lt2, .natd7st5done, ⟨rfl, rfl, rfl, rfl, ⟨rfl, rfl, rfl, rfl⟩, rfl, ⟨rfl, rfl, rfl⟩, rfl⟩⟩
set_option maxRecDepth 20000 in
theorem code_nat : code .nat = [.i (.ld 1 .r11 ⟨.bx, none, 2, 0, .x1⟩), .i (.lea .d .ax ⟨.r11, none, 0, 2, .x1⟩), .i (.cmp .d .ax (.i 6)), .jcc .a .fail, .i (.lea .q .r10 ⟨.si, some .r9, 0, 0, .x1⟩),
  .i (.mov .q .ax (.r .cx)), .i (.mul .ax .ax .r11), .i (.add .q .ax .ax (.i 7)), .i (.avx2 (.shr .ax 3))] ++ (rankI .fail ++ (dispI nlab [2, 3, 4, 5, 6, 7] ++ [.i (.tst .q .cx), .jcc .e .advance, .jmp .natd8])) := rfl
theorem nat_ok (E : Env W A P ops m0) (TB : Tab W m0) (K : Kept W m0 m) (hk : k < ops.length) (R : Rec m0 (A.ops + 32 * k) o) (fits : o.Fits P) (kd : o.kind = 5)
    (g : Did W Q A P ops.length k m o) (b : Fails W Q A P ops.length k m0 o) {s : St} (B : Begun W A P ops.length k m o s) : Run code W Q (code .nat) s := by
  obtain ⟨F, dx, cx, si, r9, r14, hm⟩ := B
  have lt := R.lt; have top := E.top; have bx := F.bx
  have fine : o.Fine P ↔ 2 ≤ o.d ∧ o.d ≤ 8 ∧ o.bm + (o.k * o.d + 7) / 8 ≤ P.blockLen ∧ o.table P := by
    unfold Op.Fine; rw [kd]; exact ⟨fun h => h.2, fun h => ⟨fits, h⟩⟩
  subst hm
  have d1 := E.fld K hk R.d (y := s.bx + 2) (by decide) (by omega)
  rw [code_nat]; simp only [List.cons_append, List.nil_append]
  xr d1.1; rw [d1.2]
  x1; x1; xj h1
  · exact b (by rw [fine]; omega) _ (fixed F) K
  · have d2' : 2 ≤ o.d ∧ o.d ≤ 8 := by omega
    have mm : s.cx * o.d ≤ 4294967296 * 8 := Nat.mul_le_mul (by omega) d2'.2
    x1; x1; x1; x1; y1
    refine rank_ok E hk R (by exact K) (by exact F.di) (by exact F.bx) (need := (o.k * o.d + 7) / 8) (by rw [cx] at mm; omega) (by dsimp only; rw [cx]) (by exact si) (by exact r9) (by exact r14) rfl d2'.2
      (fun f u S => b (by rw [fine]; exact fun h => f h.2.2) u ⟨S.di.trans F.di, S.bx.trans F.bx, S.r13.trans F.r13, S.r8.trans F.r8, S.f0.trans F.f0, S.f1.trans F.f1⟩) fun h3 tb p1 q1 z1 cf1 l1 => ?_
    have g := g (fine.mpr ⟨d2'.1, d2'.2, h3, tb⟩)
    have g1 : Goes W Q A P ops.length k (put s.m (o.at A) o.k (vnat P o (tabOf A o m0))) := g _ fun _ j _ => by
      rw [vnat, value_eq E tb code_lt]; simp only [Op.val, kd]
    dsimp only
    refine disp_ok _ (by dsimp only; omega) (by decide) (fun d hd e z cf lf => ?_) fun hn z cf lf => ?_
    · dsimp only at e; subst e
      have d7 : o.d ≤ 7 := by simp only [List.mem_cons, List.not_mem_nil, or_false] at hd; omega
      have H : Nats W A P ops m0 s.m o := ⟨E, K, fits, by omega, d2'.1, d7, h3⟩
      obtain ⟨l32, l16, ex, ld8, ld4, ld2, ld1, ldd, st8, st4, st2, std, N⟩ := nnames d2'.1 d7
      have gx : ∀ {q : Nat} {u : St}, Nt W A P ops.length k s.m o (tabOf A o m0) q u → Run code W Q (code l16) u := fun V => n16_ok N H TB (fun V => nex_ok N H TB g1 _ rfl V) _ rfl V
      rw [N.hd]
      have t2 := (rank_ro (i := 0) (z := 16) E K tb lt.2.2.2.1 (.inl (by decide))).2.2
      have p4 : 2 ^ (o.d - 4) * 16 ≤ 16 ∨ 2 ^ (o.d - 4) * 16 ≤ 2 ^ o.d := (by decide : ∀ d, d ≤ 7 → 2 ^ (d - 4) * 16 ≤ 16 ∨ 2 ^ (d - 4) * 16 ≤ 2 ^ d) o.d d7
      rw [← vst_self (s := { s with ax := p1, r9 := q1, r10 := s.si + s.r9, r11 := o.d, si := A.blk + o.bm, r12 := A.rank + o.p, zf := z, cf := cf, lf := lf })]
      refine tabs_ok (T := tabOf A o m0) d7 (fun i hi => ?_) (by dsimp only; omega) _ (Nat.zero_add _) (fun q' h => absurd h (Nat.not_lt_zero _)) fun V tv => ?_
      · have := rank_ro (i := i) (z := 16) E K tb lt.2.2.2.1 (by omega)
        exact ⟨this.1, this.2.1⟩
      · dsimp only
        have t0 : ∀ u : St, u = vst u V u.m → Fixed W A P ops.length k u → u.dx = s.dx → u.si = A.blk + o.bm → u.cx = s.cx → u.r10 = s.si + s.r9 → u.m = s.m → Nt W A P ops.length k s.m o (tabOf A o m0) 0 u := fun u e F e1 e2 e3 e4 e5 =>
          ⟨F, by omega, by omega, by omega, by rw [e4, si, r9], tv.reg d7 e, by rw [e5]; exact put_nil.symm⟩
        have d14 : 2 * o.d + 16 ≤ 30 := by omega
        x1; xj c1
        · exact gx (t0 _ rfl (fixed F) rfl rfl rfl rfl rfl)
        · x1; x1; xj c2
          · exact gx (t0 _ rfl (fixed F) rfl rfl rfl rfl rfl)
          · exact .jmp (n32_ok N H TB gx _ rfl (by dsimp only; omega) (by dsimp only; omega) (t0 _ rfl (fixed F) rfl rfl rfl rfl rfl))
    · have e : o.d = 8 := by dsimp only at hn; simp only [List.mem_cons, List.not_mem_nil, or_false, forall_eq_or_imp, forall_eq] at hn; omega
      x1; xj c1
      · exact g1 _ (fixed F) (by dsimp only; rw [show o.k = 0 by omega, put_nil])
      · exact .jmp (natd8_ok E K fits e (by rw [e] at h3; omega) tb lt.2.2.2.1 lt.2.2.2.2.2.1 g1 _ (c := 0) rfl (by dsimp only; omega) (fixed F) dx rfl (by dsimp only; omega) rfl put_nil.symm)
end Minlz.Huffman.AMD64
