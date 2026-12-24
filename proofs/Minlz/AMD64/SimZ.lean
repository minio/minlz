import Minlz.AMD64.Rel
/-! The steps with AVX-512: each is one of Verified Garbage's machine. -/
set_option linter.unusedSimpArgs false
namespace Minlz.AMD64
open Minlz.Asm
open VG hiding Byte
open VG.X86_64 hiding Src Cond

variable {W : World} {L : Lay} {P : Nat} {v0 v : State} {s : St}

theorem zreg_inj {a b : Fin 32} : zreg a = zreg b ↔ a = b := by revert a b; decide
theorem kreg_inj {a b : Fin 8} : kreg a = kreg b ↔ a = b := by revert a b; decide

/-! ### Registers -/
theorem vz_set {d r : VReg} {l0 l1 l2 l3 : BitVec 128} : (v.setVz d l0 l1 l2 l3).vz r 0 = (if r = d then l0 else v.vz r 0) ∧
    (v.setVz d l0 l1 l2 l3).vz r 1 = (if r = d then l1 else v.vz r 1) ∧ (v.setVz d l0 l1 l2 l3).vz r 2 = (if r = d then l2 else v.vz r 2) ∧
    (v.setVz d l0 l1 l2 l3).vz r 3 = if r = d then l3 else v.vz r 3 := by
  have a0 : ∀ x y : BitVec 128, (y ++ x).extractLsb' 0 128 = x := fun x y => BitVec.extractLsb'_append_eq_right
  have a1 : ∀ x y : BitVec 128, (y ++ x).extractLsb' 128 128 = y := fun x y => BitVec.extractLsb'_append_eq_left
  cases d <;> cases r <;> simp only [VReg.lo.injEq, VReg.hi.injEq, reduceCtorEq, ite_false]
  · next d r =>
    by_cases c : r = d
    · subst c; simp only [ite_true]
      refine ⟨ite_eq_left rfl, ite_eq_left rfl, ?_, ?_⟩
      · exact (congrArg (fun x : BitVec 256 => x.extractLsb' 0 128) (ite_eq_left rfl)).trans (a0 _ _)
      · exact (congrArg (fun x : BitVec 256 => x.extractLsb' 128 128) (ite_eq_left rfl)).trans (a1 _ _)
    · simp only [c, ite_false]
      refine ⟨ite_eq_right c, ite_eq_right c, ?_, ?_⟩
      · exact congrArg (fun x : BitVec 256 => x.extractLsb' 0 128) (ite_eq_right c)
      · exact congrArg (fun x : BitVec 256 => x.extractLsb' 128 128) (ite_eq_right c)
  · exact ⟨rfl, rfl, rfl, rfl⟩
  · exact ⟨rfl, rfl, rfl, rfl⟩
  · next d r =>
    by_cases c : r = d
    · subst c; simp only [ite_true]
      refine ⟨?_, ?_, ?_, ?_⟩
      · exact (congrArg (fun x : BitVec 256 => x.extractLsb' 0 128) (ite_eq_left rfl)).trans (a0 _ _)
      · exact (congrArg (fun x : BitVec 256 => x.extractLsb' 128 128) (ite_eq_left rfl)).trans (a1 _ _)
      · exact (congrArg (fun x : BitVec 256 => x.extractLsb' 0 128) (ite_eq_left rfl)).trans (a0 _ _)
      · exact (congrArg (fun x : BitVec 256 => x.extractLsb' 128 128) (ite_eq_left rfl)).trans (a1 _ _)
    · simp only [c, ite_false]
      refine ⟨?_, ?_, ?_, ?_⟩
      · exact congrArg (fun x : BitVec 256 => x.extractLsb' 0 128) (ite_eq_right c)
      · exact congrArg (fun x : BitVec 256 => x.extractLsb' 128 128) (ite_eq_right c)
      · exact congrArg (fun x : BitVec 256 => x.extractLsb' 0 128) (ite_eq_right c)
      · exact congrArg (fun x : BitVec 256 => x.extractLsb' 128 128) (ite_eq_right c)
theorem lanes4 (x : BitVec 512) : el 128 x 3 ++ el 128 x 2 ++ el 128 x 1 ++ el 128 x 0 = x := by
  apply BitVec.eq_of_getLsbD_eq; intro i hi
  simp only [el, BitVec.getLsbD_append, BitVec.getLsbD_extractLsb']
  by_cases a : i < 128
  · simp only [a, ite_true, decide_true, Bool.true_and]; exact congrArg x.getLsbD (by omega)
  by_cases b : i < 256
  · simp only [a, show i - 128 < 128 by omega, ite_true, ite_false, decide_true, Bool.true_and]; exact congrArg x.getLsbD (by omega)
  by_cases c : i < 384
  · simp only [a, show ¬ i - 128 < 128 by omega, show i - 128 - 128 < 128 by omega, ite_true, ite_false, decide_true, Bool.true_and]; exact congrArg x.getLsbD (by omega)
  · simp only [a, show ¬ i - 128 < 128 by omega, show ¬ i - 128 - 128 < 128 by omega, show i - 128 - 128 - 128 < 128 by omega, ite_false, decide_true, Bool.true_and]; exact congrArg x.getLsbD (by omega)
theorem zmm_set {d r : VReg} {x : BitVec 512} : zmm (setZmm v d x) r = if r = d then x else zmm v r := by
  obtain ⟨h0, h1, h2, h3⟩ := vz_set (v := v) (d := d) (r := r) (l0 := el 128 x 0) (l1 := el 128 x 1) (l2 := el 128 x 2) (l3 := el 128 x 3)
  simp only [zmm, setZmm, h0, h1, h2, h3]; split
  · exact lanes4 x
  · rfl
theorem setZmm_same {d : VReg} {x : BitVec 512} : (setZmm v d x).gpr = v.gpr ∧ (setZmm v d x).mem = v.mem ∧ (setZmm v d x).zf = v.zf ∧ (setZmm v d x).cf = v.cf ∧
    (setZmm v d x).sf = v.sf ∧ (setZmm v d x).of = v.of ∧ (setZmm v d x).rd = v.rd ∧ (setZmm v d x).wr = v.wr ∧ (setZmm v d x).syms = v.syms ∧ (setZmm v d x).kreg = v.kreg := by
  cases d <;> exact ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩

/-- New vectors and masks, while the arrays stay. -/
theorem Rel.zs (h : Rel W L P v0 v s) (l0 : L.vec = 0) {v' : State} {z : Zs} (a : z.a = s.zs.a) (e1 : v'.gpr = v.gpr) (e2 : v'.mem = v.mem)
    (e3 : v'.zf = v.zf ∧ v'.cf = v.cf ∧ v'.sf = v.sf ∧ v'.of = v.of) (e4 : v'.rd = v.rd ∧ v'.wr = v.wr ∧ v'.syms = v.syms)
    (hz : ∀ r, zmm v' (zreg r) = z.z r) (hk : ∀ k, v'.kreg (kreg k) = z.k k) : Rel W L P v0 v' { s with zs := z } := by
  have g : ∀ r, ({ s with zs := z } : St).get r = s.get r := fun r => by cases r <;> rfl
  obtain ⟨z1, z2, z3, z4⟩ := e3
  exact ⟨fun {r q} hr => by rw [e1, g]; exact h.g hr, fun x j hj => by omega, by rw [e2]; exact h.mr.slots fun k _ => by simp only [slv, g, a],
    by rw [z1]; exact h.zf, by rw [z2]; exact h.cf, by rw [z3, z4]; exact h.lf, by rw [e1]; exact h.sp, by rw [e4.1, e4.2.1, e1]; exact h.k, by rw [e4.2.2]; exact h.sy,
    fun _ => ⟨hz, hk⟩⟩
theorem Rel.setz (h : Rel W L P v0 v s) (l0 : L.vec = 0) {d : Fin 32} {x y : BitVec 512} (e : x = y) : Rel W L P v0 (setZmm v (zreg d) x) (s.setz d y) := by
  subst e
  obtain ⟨a1, a2, a3, a4, a5, a6, a7, a8, a9, a10⟩ := setZmm_same (v := v) (d := zreg d) (x := x)
  exact h.zs l0 rfl a1 a2 ⟨a3, a4, a5, a6⟩ ⟨a7, a8, a9⟩ (fun r => by rw [zmm_set]; simp only [zreg_inj, Zs.setz, (h.zr l0).1])
    (fun k => by rw [a10]; exact (h.zr l0).2 k)
theorem Rel.setk (h : Rel W L P v0 v s) (l0 : L.vec = 0) {d : Fin 8} {x y : BitVec 64} (e : x = y) : Rel W L P v0 (v.setK (kreg d) x) (s.setk d y) := by
  subst e
  exact h.zs l0 rfl rfl rfl ⟨rfl, rfl, rfl, rfl⟩ ⟨rfl, rfl, rfl⟩ (fun r => (h.zr l0).1 r) (fun k => by simp only [State.setK, kreg_inj, Zs.setk, (h.zr l0).2])

/-! ### Memory -/
theorem rd_lt {rd wr : List Region} (X : Fixed W L P rd wr) {n w : Nat} (o : Rd W n w) (hw : 0 < w) : n + w < 281474976710656 := by
  obtain ⟨t1, t2, t3⟩ := X.hi
  rcases o with (⟨o1, o2⟩ | ⟨o1, o2, o3⟩ | ⟨o1, o2, o3⟩) | ⟨o1, o2⟩ | o1
  · omega
  · omega
  · have := (X.more (by omega)).2.1; omega
  · omega
  · exact (X.ro _ _ o1 hw).2.1
/-- What is read, as a vector. -/
theorem read_vec {m : Mem} {a : Addr} {w : Nat} {f : Nat → Asm.Byte} (hw : w ≤ 64) (e : ∀ j, j < w → f j = m (a + BitVec.ofNat 64 j)) : (m.read a w).setWidth 512 = vec w f := by
  refine ext_el (w := 8) (n := 64) (by decide) (by decide) fun i hi => ?_
  rw [el_vec hi]; split
  · next c =>
    rw [e i c, ← read_byte m a c]; apply BitVec.eq_of_getLsbD_eq; intro j hj
    simp only [el, BitVec.getLsbD_extractLsb', BitVec.getLsbD_setWidth, hj, show 8 * i + j < 512 by omega, decide_true, Bool.true_and]
  · next c =>
    apply BitVec.eq_of_getLsbD_eq; intro j hj
    simp only [el, BitVec.getLsbD_extractLsb', BitVec.getLsbD_setWidth, BitVec.getLsbD_of_ge (m.read a w) (8 * i + j) (by omega), Bool.and_false]
    exact BitVec.getLsbD_zero.symm
theorem ones_succ (k : BitVec 64) (i : Nat) : ones k (i + 1) = ones k i + if k.getLsbD i = true then 1 else 0 := by
  simp only [ones, List.range_succ, List.countP_append, List.countP_cons, List.countP_nil, Nat.zero_add]
theorem ones_mono {k : BitVec 64} {i j : Nat} (h : i ≤ j) : ones k i ≤ ones k j := by
  induction h with
  | refl => exact Nat.le_refl _
  | step _ ih => rw [Nat.succ_eq_add_one, ones_succ]; omega
theorem ones_lt {k : BitVec 64} {i j : Nat} (h : i < j) (b : k.getLsbD i = true) : ones k i < ones k j :=
  Nat.lt_of_lt_of_le (by rw [ones_succ, b]; simp) (ones_mono h)

/-- The bytes of the arrays. -/
theorem Rel.arr (h : Rel W L P v0 v s) (X : Fixed W L P v0.rd v0.wr) {i : Nat} (hi : i < 8 * L.arr) : v.mem (BitVec.ofNat 64 (P - L.low + i)) = s.zs.a i := by
  have l := X.lay.arr
  have e := h.mr.slot (i / 8) (by omega)
  simp only [slv, show i / 8 < L.arr by omega, ite_true] at e
  have a := read_byte v.mem (BitVec.ofNat 64 (P - L.low + 8 * (i / 8))) (show i % 8 < 8 by omega)
  have b := byte_le s.zs.a (8 * (i / 8)) (show i % 8 < 8 by omega)
  rw [← BitVec.ofNat_add, show P - L.low + 8 * (i / 8) + i % 8 = P - L.low + i by omega] at a
  rw [show 8 * (i / 8) + i % 8 = i by omega] at b
  rw [← a, ← b, byteOf_ext e]
/-- A load from them. -/
theorem Rel.lda (h : Rel W L P v0 v s) (X : Fixed W L P v0.rd v0.wr) {i w : Nat} (hi : i + w ≤ 8 * L.arr) (hw : 0 < w) {a : Addr} (e : a.toNat = P - L.low + i) :
    InRegions (v.rd ++ v.wr) a w ∧ (v.mem.read a w).toNat = le s.zs.a i w := by
  have l := X.lay.arr; have := X.top; have := X.low; have := X.lay.slots
  refine ⟨⟨_, List.mem_append_right _ (by rw [h.k.2.1]; exact X.slots (by omega)), by simp only [Region.Contains]; bv_omega⟩, read_le _ _ _ _ _ fun j hj => ?_⟩
  rw [← h.arr X (by omega : i + j < 8 * L.arr)]; congr 1; bv_omega
/-- A store of 64 bytes to them. -/
theorem Rel.sta (h : Rel W L P v0 v s) (l0 : L.vec = 0) (X : Fixed W L P v0.rd v0.wr) {o : Nat} (o8 : o % 8 = 0) (hi : o + 64 ≤ 8 * L.arr) {a : Addr} (e : a.toNat = P - L.low + o) {u : BitVec 512} :
    InRegions v.wr a 64 ∧ Rel W L P v0 { v with mem := v.mem.write a 64 u } { s with zs := { s.zs with a := put s.zs.a o 64 (el 8 u) } } := by
  have l := X.lay.arr; have := X.top; have := X.low; have := X.lay.slots
  have g : ∀ r, ({ s with zs := { s.zs with a := put s.zs.a o 64 (el 8 u) } } : St).get r = s.get r := fun r => by cases r <;> rfl
  refine ⟨⟨_, by rw [h.k.2.1]; exact X.slots (by omega), by simp only [Region.Contains]; bv_omega⟩,
    fun {r q} hr => by rw [g]; exact h.g hr, fun x j hj => by omega, ⟨fun x hx hx' => ?_, h.mr.arg, ?_, fun k hk => ?_⟩, h.zf, h.cf, h.lf, h.sp, h.k, h.sy, h.zr⟩
  · simp only [Mem.write]; rw [ite_eq_right (by bv_omega)]; exact h.mr.bytes x hx hx'
  · rw [← h.mr.rt, read_other (by omega) (by omega) (by omega)]
  · by_cases c : k < L.arr
    · simp only [slv, c, ite_true]
      refine read_le _ _ _ _ _ fun j hj => ?_
      rw [← BitVec.ofNat_add]
      by_cases d : o ≤ 8 * k + j ∧ 8 * k + j < o + 64
      · simp only [put, Mem.write, d, and_self, ite_true]
        rw [show (BitVec.ofNat 64 (P - L.low + 8 * k + j) - a).toNat = 8 * k + j - o by bv_omega, ite_eq_left (by omega)]; rfl
      · simp only [put, Mem.write, d, ite_false]
        rw [ite_eq_right (by bv_omega), ← h.arr X (by omega : 8 * k + j < 8 * L.arr), Nat.add_assoc]
    · rw [show slv L { s with zs := { s.zs with a := put s.zs.a o 64 (el 8 u) } } k = slv L s k by simp only [slv, c, ite_false, g], ← h.mr.slot k hk,
        read_other (by omega) (by omega) (by omega)]

/-! What the instructions with memory do where their loads and stores are allowed. -/
theorem zx_load {k : Nat} {d : VReg} {m : Loc} {x : BitVec 512} (e : loadN v k (m.at v) = some x) : vexec (.avx (.load k d m)) v = some (setZmm v d x) := by
  show (loadN v k (m.at v)).map (setZmm v d) = _; rw [e, Option.map_some]
theorem zx_bcastm {k : Nat} {d : VReg} {m : Loc} {x : BitVec 512} (e : loadN v k (m.at v) = some x) : vexec (.avx (.bcastm k d m)) v = some (setZmm v d (all (8 * k) (x.setWidth (8 * k)))) := by
  show (loadN v k (m.at v)).map (fun x => setZmm v d (all (8 * k) (x.setWidth (8 * k)))) = _; rw [e, Option.map_some]
theorem zx_permbm {d i : VReg} {m : MemOp} {x : BitVec 512} (e : loadN v 32 (v.ea m) = some x) : vexec (.avx (.permbm d i m)) v = some (setZmm v d (perm 8 32 (zmm v i) x)) := by
  show (loadN v 32 (v.ea m)).map (fun x => setZmm v d (perm 8 32 (zmm v i) x)) = _; rw [e, Option.map_some]
theorem zx_store {k : Nat} {m : MemOp} {a : VReg} (e : InRegions v.wr (v.ea m) k) : vexec (.avx (.store k m a)) v = some { v with mem := v.mem.write (v.ea m) k ((zmm v a).setWidth (8 * k)) } :=
  ite_eq_left e
theorem zx_masked {d : VReg} {k : KReg} {m : MemOp} : zexec (.loadk d k m) v = if Masked v (v.kreg k) (v.ea m) then
    some (setZmm v d (els 8 (fun i => if (v.kreg k).getLsbD i then v.mem (v.ea m + BitVec.ofNat 64 i) else 0) 64)) else none := rfl
theorem zx_loadk {d : VReg} {k : KReg} {m : MemOp} (e : ∀ i < 64, (v.kreg k).getLsbD i = true → InRegions (v.rd ++ v.wr) (v.ea m + BitVec.ofNat 64 i) 1) :
    vexec (.avx (.loadk d k m)) v = some (setZmm v d (els 8 (fun i => if (v.kreg k).getLsbD i then v.mem (v.ea m + BitVec.ofNat 64 i) else 0) 64)) := by
  have e : Masked v (v.kreg k) (v.ea m) := e
  rw [show ∀ i, vexec (.avx i) v = zexec i v from fun _ => rfl, zx_masked]; exact if_pos e
theorem zx_expand {d : VReg} {k : KReg} {m : MemOp} (e : ∀ i < ones (v.kreg k) 64, InRegions (v.rd ++ v.wr) (v.ea m + BitVec.ofNat 64 i) 1) :
    vexec (.avx (.expand d k m)) v = some (setZmm v d (els 8 (fun i => if (v.kreg k).getLsbD i then v.mem (v.ea m + BitVec.ofNat 64 (ones (v.kreg k) i)) else 0) 64)) := ite_eq_left e

/-- **The steps with AVX-512.** -/
theorem zsim (X : Fixed W L P v0.rd v0.wr) (gl : ∀ k n, L.sym k = some n → (v0.syms n).toNat = W.glob k) (h : Rel W L P v0 v s) (l0 : L.vec = 0) {i : Z}
    (o : i.ok W s) {j} (t : ztrans L i = some j) : ∃ v', vexec j v = some v' ∧ Rel W L P v0 v' (i.next W s) := by
  have X' : Fixed W L P v.rd v.wr := by rw [h.k.1, h.k.2.1]; exact X
  obtain ⟨hz, hk⟩ := h.zr l0
  have l := X.lay; have l1 := l.slots; have l2 := l.sp; have l3 := l.arr; have lsp := h.sp; have top := X.top; have low := X.low
  -- A load of `w` bytes, as a vector.
  have ld : ∀ {a : Addr} {n w : Nat}, a.toNat = n → Rd W n w → 0 < w → w ≤ 64 → loadN v w a = some (vec w fun i => s.m (n + i)) := fun e o hw hw' => by
    obtain ⟨p, r⟩ := h.mr.ld X' e o hw
    rw [loadN, ite_eq_left p, read_vec hw' r]
  have ldn : ∀ {a : Addr} {n w : Nat}, a.toNat = n → Rd W n w → 0 < w → w ≤ 64 → ∃ x, loadN v w a = some x ∧ x.setWidth (8 * w) = BitVec.ofNat _ (le s.m n w) := fun {a n w} e o hw hw' => by
    refine ⟨_, by rw [loadN, ite_eq_left (h.mr.ld X' e o hw).1], ?_⟩
    rw [← h.mr.le X' e o hw]; apply BitVec.eq_of_toNat_eq
    have := (v.mem.read a w).isLt
    have : 2 ^ (8 * w) ≤ 2 ^ 512 := Nat.pow_le_pow_right (by decide) (by omega)
    simp only [BitVec.toNat_setWidth, BitVec.toNat_ofNat]; rw [Nat.mod_eq_of_lt (a := BitVec.toNat _) (by omega)]
  have one : ∀ {a : Addr} {n i : Nat}, a.toNat = n → Rd W (n + i) 1 → i < 64 → InRegions (v.rd ++ v.wr) (a + BitVec.ofNat 64 i) 1 ∧ v.mem (a + BitVec.ofNat 64 i) = s.m (n + i) := fun {a n i} e o hi => by
    have b := rd_lt X o (by decide)
    obtain ⟨p, r⟩ := h.mr.ld X' (a := a + BitVec.ofNat 64 i) (by bv_omega) o (by decide)
    have := r 0 (by decide); simp only [Nat.add_zero, BitVec.add_zero] at this
    exact ⟨p, this.symm⟩
  cases i with
  | reg f d a b k => cases t; exact ⟨_, rfl, h.setz l0 (by rw [hz, hz, hz, hk])⟩
  | cmp op d k a b =>
    cases t; refine ⟨_, rfl, h.setk l0 ?_⟩
    rw [hz, hz]; cases k <;> simp only [Option.map, hk]
  | kshr d a n => cases t; exact ⟨_, rfl, h.setk l0 (by rw [hk])⟩
  | kset w d n =>
    match w, t with
    | 8, t =>
      simp only [ztrans] at t; untr ⟨q, hq, rfl⟩
      refine ⟨_, rfl, h.setk l0 (BitVec.eq_of_toNat_eq ?_)⟩
      have := (v.gpr q).isLt; rw [BitVec.toNat_ofNat, ← h.g hq]; omega
    | 2, t =>
      simp only [ztrans] at t; untr ⟨q, hq, rfl⟩
      refine ⟨_, rfl, h.setk l0 (BitVec.eq_of_toNat_eq ?_)⟩
      simp only [BitVec.toNat_setWidth, BitVec.toNat_ofNat, h.g hq]
  | kget d a =>
    simp only [ztrans] at t; untr ⟨q, hq, rfl⟩
    exact ⟨_, rfl, h.set hq (by rw [hk])⟩
  | low w d a =>
    match w, t with
    | 4, t =>
      simp only [ztrans] at t; untr ⟨q, hq, rfl⟩
      refine ⟨_, rfl, h.set hq ?_⟩
      rw [hz, el, BitVec.toNat_setWidth, BitVec.extractLsb'_toNat, Nat.mul_zero, Nat.shiftRight_zero]; omega
    | 8, t =>
      simp only [ztrans] at t; untr ⟨q, hq, rfl⟩
      refine ⟨_, rfl, h.set hq ?_⟩
      rw [hz, el, BitVec.extractLsb'_toNat, Nat.mul_zero, Nat.shiftRight_zero]
  | bcast w d n =>
    match w, t with
    | 4, t =>
      simp only [ztrans] at t; untr ⟨q, hq, rfl⟩
      refine ⟨_, rfl, h.setz l0 (congrArg (all 32) (BitVec.eq_of_toNat_eq ?_))⟩
      rw [BitVec.toNat_setWidth, BitVec.toNat_ofNat, h.g hq]
    | 8, t =>
      simp only [ztrans] at t; split at t
      · next k hk =>
        split at t
        · next hs =>
          cases t
          obtain ⟨p, r⟩ := slot_ld h X hs
          refine ⟨_, zx_bcastm (m := .mem _) (ite_eq_left p), h.setz l0 (congrArg (all 64) (BitVec.eq_of_toNat_eq ?_))⟩
          rw [(slot_eq hk).1] at r
          rw [BitVec.toNat_setWidth, BitVec.toNat_setWidth, BitVec.toNat_ofNat, Nat.mod_mod_of_dvd _ (Nat.pow_dvd_pow 2 (by decide))]; exact congrArg (· % 2 ^ 64) r
        · cases t
      · cases t
  | popcnt d n =>
    simp only [ztrans] at t; untr ⟨q, hq, p, hp, rfl⟩
    refine ⟨_, rfl, ?_⟩
    simp only [Z.next]; rw [set_fl]
    refine (h.fl no no).set hq ?_
    have c : ones (BitVec.ofNat 64 (s.get n)) 64 < 2 ^ 64 := Nat.lt_of_le_of_lt (List.countP_le_length) (by simp)
    rw [BitVec.toNat_ofNat, ← h.g hp, BitVec.ofNat_toNat, BitVec.setWidth_eq]
    rw [← h.g hp, BitVec.ofNat_toNat, BitVec.setWidth_eq] at c
    exact Nat.mod_eq_of_lt c
  | pdep d n k =>
    simp only [ztrans] at t; untr ⟨q, hq, p, hp, r, hr, rfl⟩
    refine ⟨_, rfl, h.set hq ?_⟩
    rw [← h.g hp, ← h.g hr]; simp only [BitVec.ofNat_toNat, BitVec.setWidth_eq]
  | ld w d a =>
    simp only [ztrans] at t; split at t
    · next c =>
      untr ⟨m, hm, rfl⟩
      exact ⟨_, zx_load (m := .mem m) (ld (ea_eq h hm) o (by omega) (by omega)), h.setz l0 rfl⟩
    · cases t
  | ldg w d g =>
    simp only [ztrans] at t; split at t
    · next c =>
      subst c
      untr ⟨m, hm, rfl⟩
      exact ⟨_, zx_load (m := .sym m) (ld (a := v.syms m) (by rw [h.sy]; exact gl _ _ hm) o (by omega) (by omega)), h.setz l0 rfl⟩
    · cases t
  | bcm w d a =>
    simp only [ztrans] at t; split at t
    · next c =>
      subst c
      untr ⟨m, hm, rfl⟩
      obtain ⟨x, e, r⟩ := ldn (ea_eq h hm) o (by decide) (by decide)
      exact ⟨_, zx_bcastm (m := .mem m) e, h.setz l0 (congrArg (all _) r)⟩
    · cases t
  | bcg w d g =>
    simp only [ztrans] at t; split at t
    · next c =>
      subst c
      untr ⟨m, hm, rfl⟩
      obtain ⟨x, e, r⟩ := ldn (a := v.syms m) (by rw [h.sy]; exact gl _ _ hm) o (by decide) (by decide)
      exact ⟨_, zx_bcastm (m := .sym m) e, h.setz l0 (congrArg (all _) r)⟩
    · cases t
  | ldk d k a =>
    simp only [ztrans] at t; untr ⟨m, hm, rfl⟩
    have ha := ea_eq h hm
    refine ⟨_, zx_loadk fun i hi b => (one ha (o i hi (hk k ▸ b)) hi).1, h.setz l0 (ext_el (w := 8) (n := 64) (by decide) (by decide) fun i hi => ?_)⟩
    rw [el_els (by decide) (by decide) hi, el_els (by decide) (by decide) hi, hk]; split
    · next b => exact (one ha (o i hi b) hi).2
    · rfl
  | expand d k a =>
    simp only [ztrans] at t; untr ⟨m, hm, rfl⟩
    have ha := ea_eq h hm
    have c : ones (s.zs.k k) 64 ≤ 64 := Nat.le_trans List.countP_le_length (by simp)
    refine ⟨_, zx_expand fun i hi => by rw [hk] at hi; exact (one ha (o i hi) (by omega)).1, h.setz l0 (ext_el (w := 8) (n := 64) (by decide) (by decide) fun i hi => ?_)⟩
    rw [el_els (by decide) (by decide) hi, el_els (by decide) (by decide) hi, hk]; split
    · next b => have := ones_lt hi b; exact (one ha (o _ this) (by omega)).2
    · rfl
  | permbm d i a =>
    simp only [ztrans] at t; untr ⟨m, hm, rfl⟩
    exact ⟨_, zx_permbm (ld (ea_eq h hm) o (by decide) (by decide)), h.setz l0 (by rw [hz])⟩
  | st w a n =>
    simp only [ztrans] at t; split at t
    · next c =>
      untr ⟨m, hm, rfl⟩
      obtain ⟨p, r⟩ := h.mr.st X' (ea_eq h hm) o (by omega)
      refine ⟨_, zx_store p, h.mem (r _ _ fun j hj => ?_)⟩
      rw [hz]; apply BitVec.eq_of_getLsbD_eq; intro i hi
      simp only [el, BitVec.getLsbD_extractLsb', BitVec.getLsbD_setWidth, hi, show 8 * j + i < 8 * w by omega, decide_true, Bool.true_and]
    · cases t
  | lda w d x k o' =>
    simp only [ztrans] at t
    untr ⟨p, hp, t⟩
    split at t
    · cases t
    next c =>
    have lo : L.low = L.sp - L.base := ite_eq_right (by have := X.arr; have : k.mul (s.get x) + o' + w ≤ 8 * W.arr := o; intro z; rw [z] at l3; revert t; match w with | 0 => intro t; cases t | w + 1 => omega)
    have o : k.mul (s.get x) + o' + w ≤ 8 * W.arr := o
    rw [X.arr] at o
    have ea : ∀ (_ : 0 < w), (v.ea ⟨.rsp, some p, k.mul 1, ((L.base + o' : Nat) : Int)⟩).toNat = P - L.low + (k.mul (s.get x) + o') := fun hw => by
      have hx := h.g hp
      simp only [State.ea, BitVec.toNat_add, BitVec.toNat_mul, BitVec.toNat_ofInt, BitVec.toNat_ofNat, hx]
      cases k <;> simp only [Sc.mul] at o ⊢ <;> omega
    match w, t with
    | 1, t | 2, t | 4, t =>
      untr ⟨q, hq, rfl⟩
      obtain ⟨p, r⟩ := h.lda X o (by decide) (ea (by decide))
      first
        | (refine ⟨_, by simp only [vexec, exec, State.load8, p, ite_true]; rfl, h.set hq ?_⟩
           rw [BitVec.toNat_setWidth, ← r]; simp [Mem.read]; omega)
        | (refine ⟨_, by simp only [vexec, exec, readSrc32, State.load16, State.load32, p, ite_true]; rfl, h.set hq ?_⟩
           have l := le_lt s.zs.a (k.mul (s.get x) + o') 2
           have l4 := le_lt s.zs.a (k.mul (s.get x) + o') 4
           simp only [Mem.readW, BitVec.toNat_setWidth]; rw [r]; omega)
  | sta o' n =>
    simp only [ztrans] at t; split at t
    · next c =>
      cases t
      have o : o' + 64 ≤ 8 * W.arr := o
      rw [X.arr] at o
      have lo : L.low = L.sp - L.base := ite_eq_right (by omega)
      obtain ⟨p, r⟩ := h.sta l0 X c o (a := v.ea (spOp (L.base + o'))) (u := zmm v (zreg n)) (by rw [sp_ea h X (by omega), lo]; omega)
      rw [hz] at r
      refine ⟨_, zx_store p, ?_⟩
      rw [hz]; exact r
    · cases t
  | vzero =>
    cases t
    refine ⟨_, rfl, h.zs l0 rfl rfl rfl ⟨rfl, rfl, rfl, rfl⟩ ⟨rfl, rfl, rfl⟩ (fun r => ?_) hk⟩
    have hr := hz r
    have c : ∀ {q : XReg}, zmm { v with ymmHi := fun _ => 0, zmmHi := fun _ => 0 } (.lo q) = ((zmm v (.lo q)).setWidth 128).setWidth 512 := fun {q} => by
      apply BitVec.eq_of_getLsbD_eq; intro i hi
      simp only [zmm, State.vz, State.zlane, State.lane, show ¬ (2 : Nat) < 2 by decide, show ¬ (3 : Nat) < 2 by decide, show (0 : Nat) < 2 by decide, show (1 : Nat) < 2 by decide, ite_true, ite_false, show ¬ (1 : Nat) = 0 by decide,
        BitVec.getLsbD_append, BitVec.getLsbD_setWidth, BitVec.extractLsb'_zero, BitVec.getLsbD_zero]
      by_cases a : i < 128 <;> simp [a, hi]
    have d : ∀ r : Fin 32, (match zreg r with | .lo _ => decide (r.val < 16) | .hi _ => !decide (r.val < 16)) = true := by decide
    have d := d r
    dsimp only; cases e : zreg r with
    | lo q => rw [e] at d hr; rw [ite_eq_left (of_decide_eq_true d), ← hr]; exact c
    | hi q => rw [e] at d hr; rw [ite_eq_right (by simpa using d)]; exact hr
end Minlz.AMD64
