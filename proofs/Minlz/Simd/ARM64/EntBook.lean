import Minlz.Simd.ARM64.EntDelta
/-! The NEON loops for SIMD blocks with a phrase book, or with a content in a buffer of its own: entries of the phrase book. -/
namespace Minlz.Simd.ARM64
open Minlz.Asm
set_option maxHeartbeats 1000000
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {N top bk dir cl ct B : Nat} {m0 : Nat → Byte} {Q : St → Prop} {rel f d : Bool} {b : Ent.Book} {c : Chunk} {p0 : Pos} {F : Pos} {o : O} {r : St} {κ : Lab → L} {c' : L}

/-! ### Entries -/
/-- The number of an entry: `r15` is how many bits it has, and `t2` a mask of them. -/
def numI (o : O) : L := match o with
  | .e _ => [.i (.shr .q .t1 .r12 3), .i (.ld 8 .t1 ⟨.si, some .t1, 0, 0, .x1⟩), .i (.low .q .r13 .r12 3), .i (.shrv .r9 .t1 .r13), .i (.and .q .t1 .r9 .t2), .i (.shrv .r9 .r9 .r15)]
  | .o _ => [.i (.and .q .t1 .r9 .t2)]
  | .t => [.i (.shr .q .f4 .f4 8), .i (.shr .q .t1 .r12 3), .i (.ld 8 .t1 ⟨.si, some .t1, 0, 0, .x1⟩), .i (.low .q .r13 .r12 3), .i (.shrv .t1 .t1 .r13), .i (.and .q .t1 .t1 .t2)]
theorem num_ok {p : Pos} {s : St} {n : Nat} (E : Env W A N F) (H : A.Has m0 c) (K : Still W m0 s.m) (hb : p.bit ≤ F.bit) (si : s.si = A.raw) (r12 : s.r12 = p.bit) (hr : Rw c o p.bit s.r9)
    (r15 : s.r15 = n) (h2 : s.t2 = 2 ^ n - 1) (hn : n ≤ 20)
    (g : ∀ a e x y z cf l, a = bits c.raw p.bit n → y = o.sh s.f4 → Rw' c o (p.bit + n) x → Run κ W Q c' { s with t1 := a, t2 := 2 ^ n - 1, r15 := n, r13 := e, r9 := x, f4 := y, zf := z, cf := cf, lf := l }) :
    Run κ W Q (numI o ++ c') s := by
  have rr : W.ro (A.raw + p.bit / 8) 8 := E.raw _ _ (by omega) (by omega)
  have b2 := E.bnd rr (by decide)
  have vr := K.le rr
  have v64 : le m0 (A.raw + p.bit / 8) 8 < W64 := le_lt ..
  have ea : s.si + s.r12 / 2 ^ 3 = A.raw + p.bit / 8 := by rw [si, r12]
  have em : s.r12 % 2 ^ 3 % 64 = p.bit % 8 := by omega
  have es : s = { s with t2 := 2 ^ n - 1, r15 := n } := by rw [← h2, ← r15]
  rw [es]
  cases o with
  | o i =>
    unfold numI; simp only [List.cons_append, List.nil_append]
    x1; rw [Nat.and_two_pow_sub_one_eq_mod]
    exact g _ s.r13 _ _ _ _ _ (hr i rfl n hn) rfl (fun i h => by cases h)
  | t =>
    unfold numI; simp only [List.cons_append, List.nil_append]
    x1; x1
    xr (by rw [ea]; exact rr)
    rw [ea, vr]
    iterate 3 x1
    rw [em, Nat.and_two_pow_sub_one_eq_mod]
    exact g _ _ _ _ _ _ _ (by rw [H.raw, bits_le _ _ _ _ (by omega)]) rfl (fun i h => by cases h)
  | e i =>
    unfold numI; simp only [List.cons_append, List.nil_append]
    x1
    xr (by rw [ea]; exact rr)
    rw [ea, vr]
    iterate 4 x1
    rw [em, Nat.and_two_pow_sub_one_eq_mod, show n % 64 = n by omega]
    exact g _ _ _ _ _ _ _ (by rw [H.raw, bits_le _ _ _ _ (by omega)]) rfl (fun i _ q hq => by rw [H.raw, bits_le' _ _ _ _ _ (by omega)])

theorem ent_book_eq : ent rel f d (.book o) = [.i (.bfx .r15 .r13 2 6), .i (.sub .r15 .r15 (.i 34)), .i (.mov .q .t2 (.i 1)), .i (.shlv .t2 .t2 .r15), .i (.sub .t2 .t2 (.i 1))] ++ (numI o ++
    [.i (.add .q .t1 .t1 (.r .t2)), .i (.add .q .r12 .r12 (.r .r15)), .i (.arg .t2 (.p 11)), .i (.ld 4 .t1 ⟨.t2, some .t1, 0, 0, .x4⟩), .i (.arg .t2 (.p 10)), .i (.low .q .r15 .t1 24),
      .i (.add .q .t2 .t2 (.r .r15)), .i (.ld2 .x2 .x3 ⟨.t2, none, 0, 0, .x1⟩), .i (.st2 ⟨.r10, none, 0, 0, .x1⟩ .x2 .x3), .i (.ld2 .x2 .x3 ⟨.t2, none, 32, 0, .x1⟩),
      .i (.st2 ⟨.r10, none, 32, 0, .x1⟩ .x2 .x3), .i (.addr .r10 .r10 .t1 24), .jmp (.nxt o)]) := by cases rel <;> cases f <;> cases d <;> cases o <;> rfl
/-- An entry of the phrase book, after the literals. It copies 64 bytes. -/
theorem ent_book {t : Nat} {p : Pos} {m : Nat → Byte} (E : Env W A N F) (H : A.Has m0 c) (C : Cont W rel cl ct B) (lib : Ent.Lib W m0 b bk dir) (I : Again W A N bk dir rel B) (t199 : t ≤ 199) (t136 : ¬ t < 136) {v : St}
    (K1 : Still W m0 v.m) (lb : p.bit + Ent.numBits t ≤ F.bit) (cD : cl ≤ p.len) (D : p.len + (litLen c t p).1 + 64 ≤ W.hi - W.lo + cl)
    (L1 : Litd (W.virt cl) c p (litLen c t p).1 (vw W cl ct m) (vw W cl ct v.m)) (B1 : bad W v.m = bad W m)
    (hr : Rw c o p.bit v.r9) (R1 : Regs (W.at B) A r (litd c t p) v) (r13 : v.r13 = t)
    (g : ∀ r' u, Fix o r r' → Rw' c o (Ent.adv b c t p).bit r'.r9 → Regs (W.at B) A r' (Ent.adv b c t p) u → Still W m0 u.m → Ent.Opd (W.virt cl) b c t p (vw W cl ct m) (vw W cl ct u.m) → (Ent.adv b c t p).len ≤ W.hi - W.lo + cl →
      Run (ent rel f d) W Q (ent rel f d (.nxt o)) u) : Run (ent rel f d) W Q (ent rel f d (.book o)) v := by
  have etop := E.top; have room := E.room; have base := C.base; have Li := C.lies E
  obtain ⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩ := R1
  have nl := Ent.num_lt (c := c) (p := p) t199
  obtain ⟨a1, a2⟩ := lib.len _ nl
  have ad : Ent.adv b c t p = { litd c t p with bit := p.bit + Ent.numBits t, last := p.last, len := p.len + (litLen c t p).1 + (b (Ent.num c t p)).length } := by
    rw [Ent.adv, ite_eq_right t136]
  have nb : Ent.numBits t ≤ 15 := by unfold Ent.numBits; omega
  have rp := lib.ptr _ nl; have re := fun a w => lib.ro _ a w nl
  have b2 := E.bnd rp (by decide); have b3 := E.sep _ _ (re _ 64 (Nat.le_refl _) (Nat.le_refl _)) (by decide)
  have b5 := E.bnd (E.raw (A.raw + F.bit / 8) 1 (by omega) (by omega)) (by decide)
  have hn : Ent.num c t p = 2 ^ Ent.numBits t - 1 + bits c.raw p.bit (Ent.numBits t) := rfl
  have p1 := Nat.pow_pos (n := Ent.numBits t) (show 0 < 2 by decide)
  have p2 : 2 ^ Ent.numBits t ≤ 32768 := show 2 ^ Ent.numBits t ≤ 2 ^ 15 from Nat.pow_le_pow_right (by decide) nb
  have l64 := bits_lt c.raw p.bit (Ent.numBits t)
  have e12 : v.r12 = p.bit := r12
  have e10 : v.r10 = B + (p.len + (litLen c t p).1) := r10
  have en : v.r13 / 2 ^ 2 % 2 ^ 6 - 34 = Ent.numBits t := by rw [r13]; unfold Ent.numBits; omega
  have en' : 34 ≤ v.r13 / 2 ^ 2 % 2 ^ 6 := by omega
  have new := entry_ok E Li base lib t199 t136 K1 cD D L1 B1
  rw [ent_book_eq]
  simp only [List.cons_append, List.nil_append]
  x1; x1
  rw [en]
  generalize hnb : Ent.numBits t = n at *
  x1; x1
  rw [show n % 64 = n by omega, Nat.one_mul]
  x1
  refine num_ok (p := p) (n := n) E H K1 (by omega) si e12 hr rfl rfl (by omega) fun a e x y z cf l ha hy hx => ?_
  dsimp only at hy ⊢
  rw [← ha] at hn l64
  generalize hp2 : 2 ^ n = y2 at *
  generalize he : Ent.num c t p = e' at *
  x1; x1; x1
  rw [I.dir]
  xr (by rw [show dir + (a + (y2 - 1)) * 4 = dir + 4 * e' by omega]; exact rp)
  rw [show dir + (a + (y2 - 1)) * 4 = dir + 4 * e' by omega, K1.le rp]
  have q32 := le_lt m0 (dir + 4 * e') 4
  generalize le m0 (dir + 4 * e') 4 = q at *
  x1
  rw [I.book]
  x1; x1
  xr (re _ _ (by omega) (by omega))
  x1
  xr (re _ _ (by omega) (by omega))
  x1; x1
  have fin : ∀ m2 : Nat → Byte, m2 = put (put v.m (B + (p.len + (litLen c t p).1)) 32 fun j => m0 (bk + q % 16777216 + j)) (B + (p.len + (litLen c t p).1) + 32) 32 (fun j => m0 (bk + q % 16777216 + (32 + j))) →
      ∀ u : St, u.m = m2 → Regs (W.at B) A { r with r9 := x, f4 := y } (Ent.adv b c t p) u → Run (ent rel f d) W Q (ent rel f d (.nxt o)) u := fun m2 em u eu Ru => by
    obtain ⟨n1, n2⟩ := new m2 em
    exact g { r with r9 := x, f4 := y } u ⟨rfl, rfl, rfl, rfl, rfl, by rw [hy, f4], rfl, rfl⟩ (by rw [ad]; exact hx) Ru (eu ▸ n1) (eu ▸ n2) (by rw [ad]; dsimp only; omega)
  refine .jmp (fin _ ?_ _ rfl (by rw [ad]; exact ⟨ax, cx, si, di, by dsimp only; omega, r11, by dsimp only; omega, f2, f3, dx, bx, r8, rfl, f0, f1, rfl, hg⟩))
  dsimp only
  rw [e10]
  simp only [ld2_eq]
  funext i; simp only [put]
  split
  · rw [ite_eq_right (by omega), Nat.add_assoc]
    exact K1 _ 64 _ (re _ _ (by omega) (by omega)) (by omega)
  · split
    · exact K1 _ 64 _ (re _ _ (by omega) (by omega)) (by omega)
    · rfl
end Minlz.Simd.ARM64
