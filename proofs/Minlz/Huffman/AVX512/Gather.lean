import Minlz.Huffman.Gather
import Minlz.Huffman.AVX512.Natural
import Minlz.Huffman.AVX512.Split
/-! The Huffman encoder with AVX-512: `gatherAsm`, which ranks 64 bytes at a time, and keeps the largest rank of each lane. -/
namespace Minlz.Huffman.AVX512.Gather
open Minlz.Asm
open Minlz.Huffman.Gather
open _root_.Minlz.AMD64 (el els el_els els_bit el_vec)
set_option linter.unusedSimpArgs false
variable {W : World} {Q : St → Prop} {D S T n k : Nat} {m0 : Nat → Byte}

/-! ### Ranks of 64 bytes -/
/-- The ranks of the bytes in `x` go to `r`. -/
def rankI (x r : Fin 32) (k : Fin 8) : List (Ln Lab) := [.i (.avx (.b2m k x)), .i (.avx (.reg .mov r x 0 0)), .i (.avx (.reg .permi2b r 0 1 0)), .i (.avx (.reg .permi2b x 2 3 0)), .i (.avx (.reg .blendb r r x k))]
/-- `z0` to `z3` have the table. -/
def Table (T : Nat) (m0 : Nat → Byte) (z : Fin 32 → BitVec 512) : Prop :=
  ∀ j, j < 64 → el 8 (z 0) j = m0 (T + j) ∧ el 8 (z 1) j = m0 (T + (64 + j)) ∧ el 8 (z 2) j = m0 (T + (128 + j)) ∧ el 8 (z 3) j = m0 (T + (192 + j))
theorem rank_ok {c' : List (Ln Lab)} {x r : Fin 32} {k : Fin 8} {s : St} {z : Zs} (hz : s.zs = z) {b : Nat → Byte} (H : Table T m0 z.z) (hb : ∀ j, j < 64 → el 8 (z.z x) j = b j) (hx : 4 ≤ x.val) (hr : 4 ≤ r.val) (ne : x ≠ r)
    (g : ∀ zs, (∀ j, j < 64 → el 8 (zs.z r) j = m0 (T + (b j).toNat)) → (∀ q, q ≠ x → q ≠ r → zs.z q = z.z q) → (∀ q, q ≠ k → zs.k q = z.k q) → Run code W Q c' { s with zs := zs }) :
    Run code W Q (rankI x r k ++ c') s := by
  subst hz
  have x0 : (0 : Fin 32) ≠ x := fun e => by subst e; exact absurd hx (by decide)
  have x1 : (1 : Fin 32) ≠ x := fun e => by subst e; exact absurd hx (by decide)
  have x2 : (2 : Fin 32) ≠ x := fun e => by subst e; exact absurd hx (by decide)
  have x3 : (3 : Fin 32) ≠ x := fun e => by subst e; exact absurd hx (by decide)
  have r0 : (0 : Fin 32) ≠ r := fun e => by subst e; exact absurd hr (by decide)
  have r1 : (1 : Fin 32) ≠ r := fun e => by subst e; exact absurd hr (by decide)
  have r2 : (2 : Fin 32) ≠ r := fun e => by subst e; exact absurd hr (by decide)
  have r3 : (3 : Fin 32) ≠ r := fun e => by subst e; exact absurd hr (by decide)
  refine .i trivial (.i trivial (.i trivial (.i trivial (.i trivial (g _ (fun j hj => ?_) (fun q h1 h2 => ?_) fun q h => ?_)))))
  · dsimp only [next, Z.next, St.setz, St.setk]
    simp only [z_setz, k_setk, z_setk, k_setz, x0, x1, x2, x3, r0, r1, r2, r3, ne, ne.symm, ite_true, ite_false]
    rw [← hb j hj]; exact look8_at (T := fun i => m0 (T + i)) H hj
  · dsimp only [next, Z.next, St.setz, St.setk]; simp only [z_setz, z_setk, h1, h2, ite_false]
  · dsimp only [next, Z.next, St.setz, St.setk]; simp only [k_setk, k_setz, h, ite_false]

/-! ### The largest one -/
theorem max_at {x y : BitVec 512} {w j : Nat} (hj : j < 64) : el 8 (AMD64.bin .maxub (8 * w) x y) j = if j < w then (if (el 8 y j).toNat < (el 8 x j).toNat then el 8 x j else el 8 y j) else 0 := by
  by_cases c : j < w
  · rw [ite_eq_left c, AMD64.bin, low_el c]; exact el_els (n := 64) (by decide) (by decide) hj
  · rw [ite_eq_right c]; apply BitVec.eq_of_getLsbD_eq; intro i hi
    rw [el_bit hi, AMD64.bin, AMD64.low, BitVec.getLsbD_setWidth, BitVec.getLsbD_setWidth, decide_eq_false (show ¬ 8 * j + i < 8 * w by omega)]; simp
/-- The upper half of the first `2 w` bytes. -/
theorem ext_at {x : BitVec 512} {w j : Nat} (h : 8 * j + 8 ≤ 512) : el 8 ((el (8 * w) x 1).setWidth 512) j = if j < w then el 8 x (j + w) else 0 := by
  apply BitVec.eq_of_getLsbD_eq; intro i hi
  rw [el_bit hi, BitVec.getLsbD_setWidth, el, BitVec.getLsbD_extractLsb']
  by_cases c : j < w
  · rw [ite_eq_left c, el_bit hi, decide_eq_true (show 8 * j + i < 512 by omega), decide_eq_true (show 8 * j + i < 8 * w by omega)]; simp only [Bool.true_and]; congr 1; omega
  · rw [ite_eq_right c, decide_eq_false (show ¬ 8 * j + i < 8 * w by omega)]; simp
theorem shrb_at {x : BitVec 512} {q j : Nat} : el 8 (AMD64.low 128 x >>> (8 * q)) j = if j + q < 16 then el 8 x (j + q) else 0 := by
  apply BitVec.eq_of_getLsbD_eq; intro i hi
  rw [el_bit hi, BitVec.getLsbD_ushiftRight, AMD64.low, BitVec.getLsbD_setWidth, BitVec.getLsbD_setWidth]
  by_cases c : j + q < 16
  · rw [ite_eq_left c, el_bit hi, decide_eq_true (show 8 * q + (8 * j + i) < 512 by omega), decide_eq_true (show 8 * q + (8 * j + i) < 128 by omega)]; simp only [Bool.true_and]; congr 1; omega
  · rw [ite_eq_right c, decide_eq_false (show ¬ 8 * q + (8 * j + i) < 128 by omega)]; simp
/-- The larger one of each two, `w` places apart, on vectors of `v` bytes. -/
theorem half_at {r : Nat → Byte} {X E : BitVec 512} {v w w2 : Nat} (h : Best r n 64 (el 8 X) w2) (e2 : w2 = 2 * w) (hw : w2 ≤ 64) (hv : w ≤ v) (e : ∀ j, j < 64 → el 8 E j = 0 ∨ j + w < 64 ∧ el 8 E j = el 8 X (j + w))
    (e' : ∀ j, j < w → el 8 E j = el 8 X (j + w)) : Best r n 64 (el 8 (AMD64.bin .maxub (8 * v) X E)) w :=
  h.half e2 hw (fun j hj => by rw [max_at (by omega), ite_eq_left (by omega), e' j hj]) fun j hj => by
    rw [max_at hj]
    split
    · split
      · exact .inr ⟨j, hj, rfl⟩
      · exact (e j hj).imp_right fun ⟨h1, h2⟩ => ⟨j + w, h1, h2⟩
    · exact .inl rfl

/-! ### The code -/
/-- `k` bytes are ranked. -/
structure Upto (D S T n k : Nat) (m0 : Nat → Byte) (s : St) : Prop where
  ax : s.ax = D
  cx : s.cx = S
  bx : s.bx = k
  kn : k ≤ n
  tab : Table T m0 s.zs.z
  best : Best (rank m0 S T) k 64 (el 8 (s.zs.z 4)) 64
  st : s.m = put m0 D k (rank m0 S T)
/-- The ranks in `Y` count, too. -/
theorem best_more {r : Nat → Byte} {X Y : BitVec 512} (h : Best r k 64 (el 8 X) 64) (hY : ∀ j, j < 64 → el 8 Y j = r (k + j)) : Best r (k + 64) 64 (el 8 (AMD64.bin .maxub (8 * 64) X Y)) 64 := by
  have e := fun j (hj : j < 64) => (max_at (x := X) (y := Y) hj).trans (ite_eq_left hj)
  refine h.more (Nat.le_refl _) (fun i h1 h2 => ⟨i - k, by omega, ?_⟩) (fun j hj => ?_) fun j hj => ?_
  · rw [e _ (by omega), hY _ (by omega), show k + (i - k) = i by omega]; split <;> omega
  · rw [e j hj]; split <;> omega
  · rw [e j hj]; split
    · exact .inl rfl
    · exact .inr ⟨k + j, by omega, (hY j hj).symm⟩
theorem best_two {r : Nat → Byte} {X Y Z : BitVec 512} (h : Best r k 64 (el 8 X) 64) (hY : ∀ j, j < 64 → el 8 Y j = r (k + j)) (hZ : ∀ j, j < 64 → el 8 Z j = r (k + (64 + j))) :
    Best r (k + 128) 64 (el 8 (AMD64.bin .maxub (8 * 64) X (AMD64.bin .maxub (8 * 64) Z Y))) 64 := by
  have e := fun {x y : BitVec 512} j (hj : j < 64) => (max_at (x := x) (y := y) hj).trans (ite_eq_left hj)
  refine h.more (Nat.le_refl _) (fun i h1 h2 => ?_) (fun j hj => ?_) fun j hj => ?_
  · by_cases q : i < k + 64
    · refine ⟨i - k, by omega, ?_⟩; have := hY (i - k) (by omega); rw [show k + (i - k) = i by omega] at this; rw [e _ (by omega), e _ (by omega), this]; split <;> split at * <;> omega
    · refine ⟨i - k - 64, by omega, ?_⟩; have := hZ (i - k - 64) (by omega); rw [show k + (64 + (i - k - 64)) = i by omega] at this; rw [e _ (by omega), e _ (by omega), this]; split <;> split at * <;> omega
  · rw [e j hj]; split <;> omega
  · rw [e j hj]
    have : ∃ i, i < k + 128 ∧ r i = el 8 (AMD64.bin .maxub (8 * 64) Z Y) j := by
      rw [e j hj]; split
      · exact ⟨k + (64 + j), by omega, (hZ j hj).symm⟩
      · exact ⟨k + j, by omega, (hY j hj).symm⟩
    split
    · exact .inl rfl
    · exact .inr this
theorem Table.of {z z' : Fin 32 → BitVec 512} (H : Table T m0 z) (h : ∀ r : Fin 32, r.val < 4 → z' r = z r) : Table T m0 z' := by
  unfold Table at *; rw [h 0 (by decide), h 1 (by decide), h 2 (by decide), h 3 (by decide)]; exact H
theorem src_at (I : Huffman.Gather.In W D S T n) {m : Nat → Byte} (st : m = put m0 D k (rank m0 S T)) (kn : k ≤ n) {i : Nat} (h : i < n) : m (S + i) = m0 (S + i) := by
  have := I.apart; rw [st, put_out (by omega)]
theorem loop_ok (I : Huffman.Gather.In W D S T n) (g : ∀ {k s}, Upto D S T n k m0 s → (s.dx + 128) % 18446744073709551616 = n ∧ s.dx < 18446744073709551616 → n < k + 128 → Run code W Q (code .gatherone) s) :
    ∀ (r : Nat) {k : Nat} {s : St}, n - k = r → Upto D S T n k m0 s → s.dx = n - 128 → k + 128 ≤ n → Run code W Q (code .gatherloop) s := by
  intro r
  induction r using Nat.strongRecOn with
  | _ r ih =>
  intro k s hr U dx hk
  obtain ⟨ax, cx, bx, kn, tab, best, st⟩ := U
  have top := I.top; have lo := I.dst
  have e : code .gatherloop = .i (.avx (.ld 64 5 ⟨.cx, some .bx, 0, 0, .x1⟩)) :: .i (.avx (.ld 64 7 ⟨.cx, some .bx, 64, 0, .x1⟩)) :: (rankI 5 6 1 ++ (rankI 7 5 1 ++
    [.i (.avx (.st 64 ⟨.ax, some .bx, 0, 0, .x1⟩ 6)), .i (.avx (.st 64 ⟨.ax, some .bx, 64, 0, .x1⟩ 5)), .i (.avx (.reg (.bin .maxub 512) 6 5 6 0)), .i (.avx (.reg (.bin .maxub 512) 4 4 6 0)),
     .i (.add .q .bx .bx (.i 128)), .i (.cmp .q .bx (.r .dx)), .jcc .le .gatherloop, .jmp .gatherone])) := rfl
  rw [e]
  zr I.src _ 64 (by omega) (by omega)
  zr I.src _ 64 (by omega) (by omega)
  have h5 : ∀ j, j < 64 → el 8 (vec 64 fun i => s.m (s.cx + s.bx + i)) j = m0 (S + (k + j)) := fun j hj => by
    rw [el_vec hj, ite_eq_left hj, cx, bx, Nat.add_assoc]; exact src_at I st kn (by omega)
  have h7 : ∀ j, j < 64 → el 8 (vec 64 fun i => s.m (s.cx + s.bx + 64 + i)) j = m0 (S + (k + (64 + j))) := fun j hj => by
    rw [el_vec hj, ite_eq_left hj, cx, bx, Nat.add_assoc, Nat.add_assoc]; exact src_at I st kn (by omega)
  generalize vec 64 (fun i => s.m (s.cx + s.bx + i)) = X5 at *
  generalize vec 64 (fun i => s.m (s.cx + s.bx + 64 + i)) = X7 at *
  have t5 : Table T m0 ((s.zs.setz 5 X5).setz 7 X7).z := tab.of fun r hr => by zv; rw [ite_eq_right (by omega), ite_eq_right (by omega)]
  refine rank_ok (x := 5) (r := 6) (b := fun j => m0 (S + (k + j))) rfl t5 (fun j hj => (by zv; exact h5 j hj)) (by decide) (by decide) (by decide) fun z1 a1 b1 _ => ?_
  refine rank_ok (x := 7) (r := 5) (b := fun j => m0 (S + (k + (64 + j)))) rfl (t5.of fun r hr => b1 r (by omega) (by omega)) (fun j hj => (by rw [b1 7 (by decide) (by decide)]; zv; exact h7 j hj)) (by decide) (by decide) (by decide) fun z2 a2 b2 _ => ?_
  have t' : Table T m0 z2.z := t5.of fun r hr => (b2 r (by omega) (by omega)).trans (b1 r (by omega) (by omega))
  have e6 : z2.z 6 = z1.z 6 := b2 6 (by decide) (by decide)
  have e4 : z2.z 4 = s.zs.z 4 := (b2 4 (by decide) (by decide)).trans ((b1 4 (by decide) (by decide)).trans (by zv))
  have B := best_two best (Y := z1.z 6) (Z := z2.z 5) a1 a2
  dsimp only
  zo by omega
  zo by omega
  rw [st, ax, bx, put_app (w := 64) (v := rank m0 S T) fun j hj => by rw [e6]; exact a1 j hj, Nat.add_assoc D, put_app (w := 64) (v := rank m0 S T) fun j hj => by rw [Nat.add_assoc]; exact a2 j hj]
  z1; z1; z1; x1; zv; rw [e4, e6]
  have V : ∀ u : St, u.ax = D → u.cx = S → u.bx = k + 128 → u.zs = ((z2.setz 6 (AMD64.bin .maxub (8 * 64) (z2.z 5) (z1.z 6))).setz 4 (AMD64.bin .maxub (8 * 64) (s.zs.z 4) (AMD64.bin .maxub (8 * 64) (z2.z 5) (z1.z 6)))) → u.m = put m0 D (k + 128) (rank m0 S T) →
      Upto D S T n (k + 128) m0 u := fun u h1 h2 h3 h4 h5 =>
    ⟨h1, h2, h3, by omega, by rw [h4]; exact t'.of fun r hr => by zv; rw [ite_eq_right (by omega), ite_eq_right (by omega)], by rw [h4]; zv; exact B, h5⟩
  xj c
  · exact ih _ (by omega) (k := k + 128) rfl (V _ rfl cx (by om) rfl rfl) dx (by omega)
  · exact .jmp (g (V _ rfl cx (by om) rfl rfl) (by dsimp only; omega) (by omega))
/-- All are ranked. -/
structure All (D S T n : Nat) (m0 : Nat → Byte) (s : St) : Prop where
  best : Best (rank m0 S T) n 64 (el 8 (s.zs.z 4)) 64
  st : s.m = put m0 D n (rank m0 S T)
theorem tail_ok (I : Huffman.Gather.In W D S T n) (g : ∀ {s}, All D S T n m0 s → Run code W Q (code .gatherdone) s) {s : St} (U : Upto D S T n k m0 s) (dx : (s.dx + 64) % 18446744073709551616 = n) (hk : n < k + 64) :
    Run code W Q (code .gathertail) s := by
  obtain ⟨ax, cx, bx, kn, tab, best, st⟩ := U
  have top := I.top; have lo := I.dst
  have e : code .gathertail = .i (.add .q .dx .dx (.i 64)) :: .i (.subs .dx .dx (.r .bx)) :: .jcc .e .gatherdone :: .i (.mov .q .si (.i 18446744073709551615)) :: .i (.bzhi .si .si .dx) :: .i (.avx (.kset 8 1 .si)) ::
    .i (.avx (.ldk 5 1 ⟨.cx, some .bx, 0, 0, .x1⟩)) :: (rankI 5 6 2 ++ [.i (.avx (.reg (.bink .maxub false) 4 4 6 1)), .i (.avx (.stk ⟨.ax, some .bx, 0, 0, .x1⟩ 1 6)), .jmp .gatherdone]) := rfl
  rw [e]
  x1; rw [dx]; x1; xj h
  · obtain rfl : k = n := by omega
    exact g ⟨best, st⟩
  · obtain ⟨z, hz⟩ : ∃ z, n - s.bx = z := ⟨_, rfl⟩
    rw [hz]
    z1; z1; z1
    rw [Nat.mod_eq_of_lt (show z < 256 by omega), kset8]
    have lw : Low (BitVec.ofNat 64 (18446744073709551615 % 2 ^ z)) z := low_ok
    zo fun i hi hb => .inr (.inr (I.src _ 1 (by omega) (by have := of_decide_eq_true ((lw i hi).symm.trans hb); omega)))
    zv
    generalize BitVec.ofNat 64 (18446744073709551615 % 2 ^ z) = K at *
    have h5 : ∀ j, j < 64 → el 8 (els 8 (fun i => if K.getLsbD i = true then s.m (s.cx + s.bx + i) else 0) 64) j = if j < z then m0 (S + (k + j)) else 0 := fun j hj => by
      rw [el_els (by decide) (by decide) hj, lw j hj]
      by_cases q : j < z
      · rw [ite_eq_left (decide_eq_true q), ite_eq_left q, cx, bx, Nat.add_assoc]; exact src_at I st kn (by omega)
      · rw [ite_eq_right (by simpa using q), ite_eq_right q]
    generalize els 8 (fun i => if K.getLsbD i = true then s.m (s.cx + s.bx + i) else 0) 64 = X at *
    have t5 : Table T m0 ((s.zs.setk 1 K).setz 5 X).z := tab.of fun r hr => by zv; rw [ite_eq_right (by omega)]
    refine rank_ok (x := 5) (r := 6) rfl t5 (fun j hj => (by zv; exact h5 j hj)) (by decide) (by decide) (by decide) fun z1 a1 b1 k1 => ?_
    have e4 : z1.z 4 = s.zs.z 4 := (b1 4 (by decide) (by decide)).trans (by zv)
    have e1 : z1.k 1 = K := (k1 1 (by decide)).trans (by zv)
    have a2 : ∀ j, j < z → el 8 (z1.z 6) j = rank m0 S T (k + j) := fun j hj => (a1 j (by omega)).trans (by rw [ite_eq_left hj]; rfl)
    dsimp only
    z1
    refine .i ?_ ?_
    · dsimp only [ok, Z.ok, Wr, St.set, St.get, St.setz, St.idx, Sc.mul, St.ea]; nw; zv; rw [e1]
      have O : Out W (s.ax + s.bx) z := .inl (by omega)
      exact Out.low O lw
    dsimp only [next, Z.next, St.set, St.get, St.setz, St.idx, Sc.mul, St.ea]; nw; zv; rw [e1, e4, putk_low lw (by omega) a2, st, ax, bx, put_app (w := z) (v := rank m0 S T) fun j hj => rfl, show k + z = n by omega]
    have m := fun j (hj : j < 64) => (el_els (w := 8) (n := 512 / 8) (f := fun i => if K.getLsbD i then el 8 (AMD64.bin .maxub 512 (s.zs.z 4) (z1.z 6)) i else el 8 (s.zs.z 4) i) (by decide) (by decide) hj).trans (by rw [lw j hj, max_at (w := 64) hj, ite_eq_left hj])
    refine .jmp (g ⟨?_, rfl⟩)
    · zv
      have B := best.more (d := z) (Y := el 8 (AMD64.pick 8 K (AMD64.bin .maxub 512 (s.zs.z 4) (z1.z 6)) (s.zs.z 4))) (Nat.le_refl _) (fun i h1 h2 => ⟨i - k, by omega, ?_⟩) (fun j hj => ?_) fun j hj => ?_
      · rw [show k + z = n by omega] at B; exact B
      · refine Nat.le_trans ?_ (Nat.le_of_eq (congrArg BitVec.toNat (m _ (by omega))).symm)
        rw [ite_eq_left (decide_eq_true (by omega)), a2 _ (by omega), show k + (i - k) = i by omega]; split <;> omega
      · refine Nat.le_trans ?_ (Nat.le_of_eq (congrArg BitVec.toNat (m _ hj)).symm)
        split
        · split <;> omega
        · omega
      · rw [show el 8 (AMD64.pick 8 K (AMD64.bin .maxub 512 (s.zs.z 4) (z1.z 6)) (s.zs.z 4)) j = _ from m j hj]; split
        · next q =>
          split
          · exact .inl rfl
          · exact .inr ⟨k + j, by have := of_decide_eq_true q; omega, (a2 j (of_decide_eq_true q)).symm⟩
        · exact .inl rfl
theorem one_ok (I : Huffman.Gather.In W D S T n) (g : ∀ {s}, All D S T n m0 s → Run code W Q (code .gatherdone) s) {s : St} (U : Upto D S T n k m0 s) (dx : (s.dx + 128) % 18446744073709551616 = n ∧ s.dx < 18446744073709551616)
    (hk : n < k + 128) : Run code W Q (code .gatherone) s := by
  obtain ⟨ax, cx, bx, kn, tab, best, st⟩ := id U
  have top := I.top; have lo := I.dst
  have e : code .gatherone = .i (.add .q .dx .dx (.i 64)) :: .i (.cmp .q .bx (.r .dx)) :: .jcc .gt .gathertail :: .i (.avx (.ld 64 5 ⟨.cx, some .bx, 0, 0, .x1⟩)) :: (rankI 5 6 1 ++
    [.i (.avx (.reg (.bin .maxub 512) 4 4 6 0)), .i (.avx (.st 64 ⟨.ax, some .bx, 0, 0, .x1⟩ 6)), .i (.add .q .bx .bx (.i 64)), .jmp .gathertail]) := rfl
  rw [e]
  x1; x1; xj h
  · exact tail_ok I g (k := k) ⟨ax, cx, bx, kn, tab, best, st⟩ (by om) (by omega)
  · have hk' : k + 64 ≤ n := by omega
    zr I.src _ 64 (by omega) (by omega)
    have h5 : ∀ j, j < 64 → el 8 (vec 64 fun i => s.m (s.cx + s.bx + i)) j = m0 (S + (k + j)) := fun j hj => by
      rw [el_vec hj, ite_eq_left hj, cx, bx, Nat.add_assoc]; exact src_at I st kn (by omega)
    generalize vec 64 (fun i => s.m (s.cx + s.bx + i)) = X at *
    have t5 : Table T m0 (s.zs.setz 5 X).z := tab.of fun r hr => by zv; rw [ite_eq_right (by omega)]
    refine rank_ok (x := 5) (r := 6) rfl t5 (fun j hj => (by zv; exact h5 j hj)) (by decide) (by decide) (by decide) fun z1 a1 b1 _ => ?_
    have e4 : z1.z 4 = s.zs.z 4 := (b1 4 (by decide) (by decide)).trans (by zv)
    have B := best_more best (Y := z1.z 6) a1
    dsimp only
    z1; zo by omega
    zv; rw [st, ax, bx, put_app (w := 64) (v := rank m0 S T) a1, e4]
    x1
    refine .jmp (tail_ok I g (k := k + 64) ⟨rfl, cx, by om, by omega, tab.of fun r hr => ?_, ?_, rfl⟩ (by om) (by omega))
    · zv; rw [ite_eq_right (by omega), b1 r (by omega) (by omega)]; zv; rw [ite_eq_right (by omega)]
    · zv; exact B

/-! ### The end -/
def extI (w : Nat) (d a : Fin 32) : List (Ln Lab) := [.i (.avx (.reg (.extract (8 * w) 1) d a 0 0)), .i (.avx (.reg (.bin .maxub (8 * w)) d a d 0))]
def shrI (w : Nat) : List (Ln Lab) := [.i (.avx (.reg (.shrb w) 0 1 0 0)), .i (.avx (.reg (.bin .maxub (8 * 16)) 1 1 0 0))]
theorem ext_ok {c' : List (Ln Lab)} {r : Nat → Byte} {w w2 : Nat} {d a : Fin 32} (ne : a ≠ d) (e2 : w2 = 2 * w) (hw : w2 ≤ 64) {s : St} (h : Best r n 64 (el 8 (s.zs.z a)) w2)
    (g : ∀ zs, Best r n 64 (el 8 (zs.z d)) w → Run code W Q c' { s with zs := zs }) : Run code W Q (extI w d a ++ c') s := by
  refine .i trivial (.i trivial (g _ ?_))
  dsimp only [next, Z.next, St.setz]; simp only [z_setz, ne, ite_true, ite_false]
  refine half_at h e2 hw (Nat.le_refl _) (fun j hj => ?_) fun j hj => (ext_at (by omega)).trans (ite_eq_left hj)
  by_cases q : j < w
  · exact .inr ⟨by omega, (ext_at (by omega)).trans (ite_eq_left q)⟩
  · exact .inl ((ext_at (by omega)).trans (ite_eq_right q))
theorem shr_ok {c' : List (Ln Lab)} {r : Nat → Byte} {w w2 : Nat} (e2 : w2 = 2 * w) (hw : w2 ≤ 16) {s : St} (h : Best r n 64 (el 8 (s.zs.z 1)) w2)
    (g : ∀ zs, Best r n 64 (el 8 (zs.z 1)) w → Run code W Q c' { s with zs := zs }) : Run code W Q (shrI w ++ c') s := by
  refine .i trivial (.i trivial (g _ ?_))
  dsimp only [next, Z.next, St.setz]; zv
  refine half_at h e2 (by omega) (by omega) (fun j hj => ?_) fun j hj => shrb_at.trans (ite_eq_left (by omega))
  by_cases q : j + w < 16
  · exact .inr ⟨by omega, shrb_at.trans (ite_eq_left q)⟩
  · exact .inl (shrb_at.trans (ite_eq_right q))
theorem done_ok {s : St} (U : All D S T n m0 s) : Run code W (fun t => Left D S T n m0 t.m t.rt) (code .gatherdone) s := by
  have e : code .gatherdone = extI 32 0 4 ++ (extI 16 1 0 ++ (shrI 8 ++ (shrI 4 ++ (shrI 2 ++ (shrI 1 ++ [.i (.avx (.low 4 .ax 1)), .i (.resb .ax), .i (.avx .vzero), .ret]))))) := rfl
  rw [e]
  refine ext_ok (w2 := 64) (by decide) rfl (by decide) U.best fun z1 h1 => ext_ok (w2 := 32) (by decide) rfl (by decide) h1 fun z2 h2 => shr_ok (w2 := 16) rfl (by decide) h2 fun z3 h3 =>
    shr_ok (w2 := 8) rfl (by decide) h3 fun z4 h4 => shr_ok (w2 := 4) rfl (by decide) h4 fun z5 h5 => shr_ok (w2 := 2) rfl (by decide) h5 fun z6 h6 => ?_
  refine .i trivial (.i trivial (.i trivial (.ret (h6.left (by decide) U.st ?_))))
  dsimp only [next, Z.next, St.set, St.get]
  have b : (el 8 (z6.z 1) 0).toNat = (z6.z 1).toNat % 256 := by rw [AMD64.ofNat_el, BitVec.toNat_ofNat, Nat.mul_zero, Nat.pow_zero, Nat.div_one]
  rw [b, Nat.mod_mod_of_dvd _ (show 256 ∣ 256 ^ 4 by decide)]
  have := low_res (rt := s.rt) (v := (z6.z 1).toNat % 256) (Nat.mod_lt _ (by decide))
  rwa [Nat.mod_mod] at this
theorem xorq_same {x : BitVec 512} {j : Nat} (hj : j < 64) : el 8 (AMD64.bin .xorq 512 x x) j = 0 := by
  apply BitVec.eq_of_getLsbD_eq; intro i hi
  rw [el_bit hi, AMD64.bin, AMD64.low, BitVec.getLsbD_setWidth, BitVec.getLsbD_setWidth, show AMD64.Bin.op .xorq = ⟨64, (· ^^^ ·)⟩ from rfl]
  dsimp only; rw [els_bit 64 _ (by decide) _ _ (by decide), BitVec.xor_self]; simp
/-- **It ranks all bytes, and its result is the largest rank.** -/
theorem gather_ok (I : Huffman.Gather.In W D S T n) {s : St} (hs : s.m = m0) : Run code W (fun t => Left D S T n m0 t.m t.rt) (code .entry) s := by
  obtain ⟨⟨a0, a1, a2, a3⟩, dst, top, src, tab, ap, pos⟩ := id I
  subst hs
  uc
  z1; z1; z1; z1
  dsimp only [World.arg]; simp only [a0, a1, a2, a3]
  zr tab _ 64 (by omega) (by omega)
  zr tab _ 64 (by omega) (by omega)
  zr tab _ 64 (by omega) (by omega)
  zr tab _ 64 (by omega) (by omega)
  z1; z1; z1
  have ld : ∀ (o j : Nat), j < 64 → el 8 (vec 64 fun i => s.m (T + o + i)) j = s.m (T + (o + j)) := fun o j hj => by rw [el_vec hj, ite_eq_left hj, Nat.add_assoc]
  have l0 := ld 0
  simp only [Nat.add_zero, Nat.zero_add] at l0
  have V : ∀ u : St, u.ax = D → u.cx = S → u.bx = 0 → Table T s.m u.zs.z → u.zs.z 4 = AMD64.bin .xorq 512 (s.zs.z 4) (s.zs.z 4) → u.m = s.m → Upto D S T n 0 s.m u := fun u h1 h2 h3 h4 h5 h6 =>
    ⟨h1, h2, h3, Nat.zero_le _, h4, ⟨fun i hi => absurd hi (Nat.not_lt_zero _), fun j hj => .inl (by rw [h5]; exact xorq_same hj)⟩, by rw [h6, put_nil]⟩
  xj c
  · exact one_ok I done_ok (k := 0) (V _ rfl rfl rfl (fun j hj => by zv; exact ⟨l0 j hj, ld 64 j hj, ld 128 j hj, ld 192 j hj⟩) (by zv; rfl) rfl) (by dsimp only; omega) (by omega)
  · exact .jmp (loop_ok I (one_ok I done_ok) _ rfl (V _ rfl rfl rfl (fun j hj => by zv; exact ⟨l0 j hj, ld 64 j hj, ld 128 j hj, ld 192 j hj⟩) (by zv; rfl) rfl) (by dsimp only; omega) (by omega))
end Minlz.Huffman.AVX512.Gather
