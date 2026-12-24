import Minlz.Huffman.ARM64.Step
import Minlz.Huffman.Bits
/-! The Huffman decoder: a step that has one of two values for each bit. -/
namespace Minlz.Huffman.ARM64
open Minlz.Asm
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {P : Prog} {ops : List Op} {k : Nat} {m0 m : Nat → Byte} {Q : St → Prop} {o : Op}

/-- The region of a step's bitmap, in memory. -/
structure Map (W : World) (S n : Nat) (m0 : Nat → Byte) (f : Nat → Byte) : Prop where
  ro : ∀ x w, S ≤ x → x + w ≤ S + (n + 7) / 8 → W.ro x w
  val : ∀ i, m0 (S + i) = f i
  top : S + (n + 7) / 8 < 281474976710656
theorem Env.map (E : Env W A P ops m0) (h : o.bm + (o.k + 7) / 8 ≤ P.blockLen) : Map W (A.blk + o.bm) o.k m0 (o.region P) :=
  ⟨fun x w h1 h2 => E.blk x w (by omega) (by omega), fun i => by rw [Op.region, E.block, Nat.add_assoc], by have := E.top; omega⟩
theorem Map.byte {S n : Nat} {f : Nat → Byte} (M : Map W S n m0 f) (E : Env W A P ops m0) (K : Kept W m0 m) {i : Nat} (h : i < (n + 7) / 8) : m (S + i) = f i := by
  rw [← M.val]; exact E.byte K (M.ro (S + i) 1 (by omega) (by omega)) (j := 0) (by decide)

/-- The last bits, fewer than 16. The code loads the last byte twice if there are up to 8 of them. -/
def restI : List (Ln Lab) := [.i (.cmp .q (.g 0) (.i 8)), .i (.neon (.csinc .le .r12 .cx .cx)), .i (.ld 1 .r10 ⟨.cx, none, 0, 0, .x1⟩), .i (.ld 1 .r12 ⟨.r12, none, 0, 0, .x1⟩),
  .i (.orl .r10 .r10 .r12 8), .i (.mov .q .r12 (.i 1)), .i (.shlv .r12 .r12 (.g 0)), .i (.sub .r12 .r12 (.i 1)), .i (.and .q .r10 .r10 .r12)]
theorem rest_ok (E : Env W A P ops m0) {s : St} {S n c : Nat} {f : Nat → Byte} (K : Kept W m0 s.m) (M : Map W S n m0 f) (cx : s.cx = S + c / 8) (c8 : c % 8 = 0) (g0 : c + s.g 0 = n)
    (z0 : 0 < s.g 0) (z16 : s.g 0 < 16) {c' : List (Ln Lab)}
    (g : ∀ a b z cf l, a < 2 ^ s.g 0 → (∀ j, j < s.g 0 → a / 2 ^ j % 2 = bit f (c + j)) → Run code W Q c' { s with r10 := a, r12 := b, zf := z, cf := cf, lf := l }) : Run code W Q (restI ++ c') s := by
  have mt := M.top
  have r0 := M.ro s.cx 1 (by omega) (by omega)
  have b0 : le s.m s.cx 1 = (f (c / 8)).toNat := by rw [← M.byte E K (by omega), ← cx]; simp [le]
  have l0 := (f (c / 8)).isLt
  unfold restI; simp only [List.cons_append, List.nil_append]
  x1
  xo (Option.some_ne_none _)
  have hh : holds (s.fl (some (decide (s.g 0 = 8))) (some (decide (s.g 0 < 8))) (Sz.q.slt (s.g 0) 8)) .le = some (decide (s.g 0 ≤ 8)) := by
    simp only [holds, Option.bind_some, Option.map_some, Option.some.injEq]; rw [← Bool.decide_or]; exact decide_eq_decide.mpr (by omega)
  have q : (if holds (s.fl (some (decide (s.g 0 = 8))) (some (decide (s.g 0 < 8))) (Sz.q.slt (s.g 0) 8)) .le = some true then s.cx else s.cx + 1) = if s.g 0 ≤ 8 then s.cx else s.cx + 1 := by
    rw [hh]; simp only [Option.some.injEq, decide_eq_true_eq]
  rw [q]
  obtain ⟨y, hy, r1, b1⟩ : ∃ y, (if s.g 0 ≤ 8 then s.cx else s.cx + 1) = y ∧ W.ro y 1 ∧ (8 < s.g 0 → le s.m y 1 = (f (c / 8 + 1)).toNat) := by
    split
    · exact ⟨_, rfl, r0, by omega⟩
    · exact ⟨_, rfl, M.ro (s.cx + 1) 1 (by omega) (by omega), fun _ => by rw [← M.byte E K (by omega), show S + (c / 8 + 1) = s.cx + 1 by omega]; simp [le]⟩
  have ry := E.sep _ _ r1 (by decide)
  have l1 := le_lt s.m y 1
  rw [hy]
  xr r0; rw [b0]
  xr r1
  have p2 : 2 ^ s.g 0 < 65536 := show 2 ^ s.g 0 < 2 ^ 16 from Nat.pow_lt_pow_right (by decide) z16
  have p1 := Nat.pow_pos (n := s.g 0) (show 0 < 2 by decide)
  xs
  have e2 : (((1 * 2 ^ (s.g 0 % 64) % 18446744073709551616 : Nat) - (1 : Nat) : Int) % 18446744073709551616).toNat = 2 ^ s.g 0 - 1 := by
    rw [Nat.mod_eq_of_lt (show s.g 0 < 64 by omega), Nat.one_mul, Nat.mod_eq_of_lt (by omega)]; omega
  have e3 : (f (c / 8)).toNat ||| le s.m y 1 * 256 < 2 ^ 16 := Nat.or_lt_two_pow (by omega) (by omega)
  rw [e2, Nat.mod_eq_of_lt (by omega)]
  refine g (rest (f (c / 8)).toNat (le s.m y 1) (s.g 0)) _ _ _ _ rest_lt fun j hj => ?_
  rw [rest_bit l0, ite_eq_left hj, bit_at c8]; split
  · rw [show c / 8 + j / 8 = c / 8 by omega, show j % 8 = j by omega]
  · rw [b1 (by omega), show c / 8 + j / 8 = c / 8 + 1 by omega, show j % 8 = j - 8 by omega]
/-- Before 16 values. -/
structure Two (A : Adrs) (P : Prog) (n k : Nat) (m : Nat → Byte) (o : Op) (c : Nat) (v : Nat → Byte) (s : St) : Prop where
  F : Fixed A P n k s
  ax : s.ax = o.at A + c
  cx : s.cx = A.blk + o.bm + c / 8
  g0 : c + s.g 0 = o.k
  c16 : c % 16 = 0
  p : ∀ j, s.v 24 j = BitVec.ofNat 8 o.p
  q : ∀ j, s.v 8 j = BitVec.ofNat 8 o.q
  bits : ∀ j, j < 16 → s.v 9 j = BitVec.ofNat 8 (2 ^ (j % 8))
  ix : ∀ j, j < 16 → s.v 7 j = BitVec.ofNat 8 (j / 8)
  m : s.m = put m (o.at A) c v

theorem and_bit (b : Byte) {i : Nat} (h : i < 8) : b &&& BitVec.ofNat 8 (2 ^ i) = 0 ↔ b.toNat / 2 ^ i % 2 = 0 := by
  have : ∀ b : BitVec 8, ∀ i < 8, (b &&& BitVec.ofNat 8 (2 ^ i) = 0 ↔ b.toNat / 2 ^ i % 2 = 0) := by decide +kernel
  exact this b i h
/-- One of two bytes, by a bit. -/
theorem sel_bit {b p q x : Byte} {i : Nat} (h : i < 8) (hx : x = if b &&& BitVec.ofNat 8 (2 ^ i) = 0 then 0 else 255) :
    q &&& x ||| p &&& ~~~x = if b.toNat / 2 ^ i % 2 = 1 then q else p := by
  subst hx
  have := and_bit b h
  have ff : ∀ i < 8, (255#8).getLsbD i = true := by decide
  by_cases c : b.toNat / 2 ^ i % 2 = 0
  · rw [ite_eq_left (this.mpr c), ite_eq_right (by omega)]
    apply BitVec.eq_of_getLsbD_eq; intro i hi; have := ff i hi; simp only [BitVec.getLsbD_or, BitVec.getLsbD_and, BitVec.getLsbD_not, hi, this]; simp
  · rw [ite_eq_right fun x => c (this.mp x), ite_eq_left (by omega)]
    apply BitVec.eq_of_getLsbD_eq; intro i hi
    simp [ff i hi]

theorem ccloop_ok (E : Env W A P ops m0) (K : Kept W m0 m) (out : Out W (o.at A) o.k) (top : o.at A + o.k < 281474976710656) (M : Map W (A.blk + o.bm) o.k m0 (o.region P))
    {v : Nat → Byte} (hv : ∀ j, v j = if bit (o.region P) j = 1 then BitVec.ofNat 8 o.q else BitVec.ofNat 8 o.p) (hk : o.k < 4294967296)
    (g : Goes W Q A P ops.length k (put m (o.at A) o.k v)) : ∀ (r : Nat) {c : Nat} {s : St}, s.g 0 = r → Two A P ops.length k m o c v s → Run code W Q (code .ccloop16) s := by
  intro r
  induction r using Nat.strongRecOn with
  | _ r ih =>
  intro c s hr T
  obtain ⟨F, ax, cx, g0, c16, p, q, bits, ix, hm⟩ := T
  have mt := M.top
  have K' : Kept W m0 s.m := by rw [hm]; exact out.kept K (by omega)
  uc; x1; xj h
  · uc; xj z
    · exact g _ ⟨F.f1, F.f4, F.g1, F.g2, F.t1⟩ (by dsimp only; rw [hm, show c = o.k by omega])
    · have z0 : 0 < s.g 0 := by omega
      have z1 : s.g 0 < 16 := by omega
      refine rest_ok (c' := [.i (.neon (.dup 2 .x0 .r10)), .i (.neon (.tbl false .x3 (.v 7) [.x0])), .i (.neon (.tst .x3 .x3 (.v 9))), .i (.neon (.sel .x3 (.v 8) (.v 24))), .jmp .tailstore]) (s := s.fl (some (decide (s.g 0 = 16))) (some (decide (s.g 0 < 16))) (Sz.q.slt (s.g 0) 16)) E K' M (by exact cx) (by omega) (by exact g0) (by exact z0) (by exact z1) fun a b z cf l ha hb => ?_
      dsimp only at ha hb
      iterate 4 xo trivial
      refine .jmp (tailstore_ok (c := c) (f := v) out top g ⟨F.f1, F.f4, F.g1, F.g2, F.t1⟩ ax g0 z1 (fun x hx => ?_) hm)
      dsimp only at hx ⊢
      have hx' : x < 16 := by omega
      have e1 : (s.v 7 x).toNat = x / 8 := by rw [ix x hx', BitVec.toNat_ofNat]; omega
      simp only [e1, show x / 8 / 16 < 0 + 1 by omega, dite_true, show x / 8 / 16 = 0 by omega, List.getElem_cons_zero, show x / 8 % 16 % 2 = x / 8 by omega]
      rw [bits x hx', p, q, sel_bit (i := x % 8) (by omega) rfl, hv, dite_eq_left (show 0 < 0 + 1 by decide), byteOf_bit (by omega), show 8 * (x / 8) + x % 8 = x by omega, hb x hx]
  · xo (Or.inr (Or.inr (M.ro s.cx 2 (by omega) (by omega))))
    iterate 3 xo trivial
    xo (out.wr (a := s.ax) (w := 16) (by omega) (by omega) (by decide))
    x1
    refine .jmp (ih (r - 16) (by omega) (c := c + 16) (by simp only [ite_true]; omega) ⟨⟨F.f1, F.f4, F.g1, F.g2, F.t1⟩, by dsimp only; omega, by dsimp only; omega, by simp only [ite_true]; omega, by omega,
      p, q, bits, ix, ?_⟩)
    dsimp only
    rw [hm, ax, put_app fun x hx => ?_]
    have e1 : (s.v 7 x).toNat = x / 8 := by rw [ix x hx, BitVec.toNat_ofNat]; omega
    have by' : put m (o.at A) c v (s.cx + x / 8) = o.region P (c / 8 + x / 8) := by rw [← hm, cx, Nat.add_assoc]; exact M.byte E K' (by omega)
    rw [dite_eq_left (show x / 16 < 1 by omega)]
    simp only [show x / 16 = 0 by omega, List.getElem_cons_zero, Nat.mod_eq_of_lt hx]
    rw [dite_eq_left (show (s.v 7 x).toNat / 16 < 1 by omega)]
    simp only [e1, show x / 8 / 16 = 0 by omega, List.getElem_cons_zero, show x / 8 % 16 % 2 = x / 8 by omega]
    rw [by', bits x hx, p, q, sel_bit (i := x % 8) (by omega) rfl, hv, bit_at (by omega)]

/-- The step with two values. -/
theorem cc_ok (E : Env W A P ops m0) (K : Kept W m0 m) (hk : k < ops.length) (R : Rec m0 (A.ops + 32 * k) o) (fits : o.Fits P) (kd : o.kind = 2)
    (g : Did W Q A P ops.length k m o) (b : Fails W Q A P ops.length k m0 o) {s : St} (B : Begun A P ops.length k m o s) : Run code W Q (code .cc) s := by
  obtain ⟨F, ax, g0, cx, r11, r12, hm⟩ := B
  have lt := R.lt; have top := E.top; have f4 := F.f4
  have fine : o.Fine P ↔ o.bm + (o.k + 7) / 8 ≤ P.blockLen := by
    unfold Op.Fine; rw [kd]; exact ⟨fun h => h.2, fun h => ⟨fits, h⟩⟩
  subst hm
  have d1 := fld E K hk F R.p (by decide) rfl; have d2 := fld E K hk F R.q (by decide) rfl
  uc
  iterate 3 x1
  xj h
  · exact b (by rw [fine]; omega) _ ⟨F.f1, F.f4, F.g1, F.g2, F.t1⟩ K
  · have M := Env.map E (o := o) (by omega)
    x1; xr d1.1; rw [d1.2]; xr d2.1; rw [d2.2]
    iterate 4 xo trivial
    refine .jmp (ccloop_ok E K (E.out fits) (E.outTop fits) M (v := o.val P (inner A s.m)) (fun j => ?_) lt.2.2.2.2.2.1 (g (fine.mpr (by omega)) _ fun _ _ _ => rfl) o.k g0
      ⟨⟨F.f1, F.f4, F.g1, F.g2, F.t1⟩, by dsimp only; omega, by dsimp only; omega, by dsimp only; omega, rfl, fun j => ?_, fun j => ?_, ?_, ?_, put_nil.symm⟩)
    · simp only [Op.val, kd]; split <;> rfl
    · simp [byteOf, Nat.mod_one]
    · simp [byteOf, Nat.mod_one]
    · have : ∀ j < 16, (if j < 8 then byteOf 9241421688590303745 j else byteOf 9241421688590303745 (j - 8)) = BitVec.ofNat 8 (2 ^ (j % 8)) := by decide +kernel
      exact this
    · have : ∀ j < 16, (if j < 8 then byteOf 0 j else byteOf 72340172838076673 (j - 8)) = BitVec.ofNat 8 (j / 8) := by decide +kernel
      exact this
end Minlz.Huffman.ARM64
