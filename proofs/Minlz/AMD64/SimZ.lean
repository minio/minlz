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

/-! What the instructions with memory do where their loads and stores are allowed. -/
theorem zx_load {k : Nat} {d : VReg} {m : Loc} {x : BitVec 512} (e : loadN v k (m.at v) = some x) : vexec (.avx (.load k d m)) v = some (setZmm v d x) := by
  show (loadN v k (m.at v)).map (setZmm v d) = _; rw [e, Option.map_some]
theorem zx_bcastm {k : Nat} {d : VReg} {m : Loc} {x : BitVec 512} (e : loadN v k (m.at v) = some x) : vexec (.avx (.bcastm k d m)) v = some (setZmm v d (all (8 * k) (x.setWidth (8 * k)))) := by
  show (loadN v k (m.at v)).map (fun x => setZmm v d (all (8 * k) (x.setWidth (8 * k)))) = _; rw [e, Option.map_some]
theorem zx_binm {op : Bin} {n : Nat} {d a : VReg} {m : Loc} {x : BitVec 512} (e : loadN v (n / 8) (m.at v) = some x) : vexec (.avx (.binm op n d a m)) v = some (setZmm v d (bin op n (zmm v a) x)) := by
  show (loadN v (n / 8) (m.at v)).map (fun x => setZmm v d (bin op n (zmm v a) x)) = _; rw [e, Option.map_some]
theorem zx_cmpm {op : Cmp} {d : KReg} {k : Option KReg} {a : VReg} {m : Loc} {x : BitVec 512} (e : loadN v 64 (m.at v) = some x) :
    vexec (.avx (.cmpm op d k a m)) v = some (v.setK d (cmpb op (match k with | none => BitVec.allOnes 64 | some k => v.kreg k) (zmm v a) x)) := by
  show (loadN v 64 (m.at v)).map (fun x => v.setK d (cmpb op _ (zmm v a) x)) = _; rw [e, Option.map_some]; cases k <;> rfl
theorem zx_tern {n : Nat} {i : BitVec 8} {d a : VReg} {m : Loc} {x : BitVec 512} (e : loadN v 4 (m.at v) = some x) :
    vexec (.avx (.ternm n i d a m)) v = some (setZmm v d (low n (ternlog i (zmm v d) (zmm v a) (all 32 (x.setWidth 32))))) := by
  show (loadN v 4 (m.at v)).map (fun x => setZmm v d (low n (ternlog i (zmm v d) (zmm v a) (all 32 (x.setWidth 32))))) = _; rw [e, Option.map_some]
theorem zx_zxbq {d : VReg} {m : MemOp} {x : BitVec 512} (e : loadN v 8 (v.ea m) = some x) : vexec (.avx (.zxbqm d m)) v = some (setZmm v d (zx 64 x)) := by
  show (loadN v 8 (v.ea m)).map (fun x => setZmm v d (zx 64 x)) = _; rw [e, Option.map_some]
theorem zx_loada {d : VReg} {m : MemOp} {x : BitVec 512} (al : (v.ea m).toNat % 64 = 0) (e : loadN v 64 (v.ea m) = some x) : vexec (.avx (.loada d m)) v = some (setZmm v d x) := by
  show (if (v.ea m).toNat % 64 = 0 then (loadN v 64 (v.ea m)).map (setZmm v d) else none) = _; rw [ite_eq_left al, e, Option.map_some]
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

theorem low16 {k : BitVec 64} {i : Nat} : ((k.setWidth 16).setWidth 64).getLsbD i = (decide (i < 16) && k.getLsbD i) := by
  simp only [BitVec.getLsbD_setWidth]; by_cases c : i < 16 <;> simp [c]; omega
theorem zx_loadkx {d : VReg} {k : KReg} {m : MemOp} {x : BitVec 512} (e : loadMasked v 16 (((v.kreg k).setWidth 16).setWidth 64) (v.ea m) = some x) : vexec (.avx (.loadkx d k m)) v = some (setZmm v d x) := by
  show (loadMasked v 16 (((v.kreg k).setWidth 16).setWidth 64) (v.ea m)).map (setZmm v d) = _; rw [e, Option.map_some]
theorem ld_masked {n : Nat} {k : BitVec 64} {a : Addr} (e : Masked v k a) : loadMasked v n k a = some (els 8 (fun i => if k.getLsbD i then v.mem (a + BitVec.ofNat 64 i) else 0) n) := by
  unfold loadMasked; exact ite_eq_left e
theorem st_masked {k : BitVec 64} {a : Addr} {x : BitVec 512} (e : MaskedW v k a) :
    storeMasked v k a x = some { v with mem := fun y => if (y - a).toNat < 64 ∧ k.getLsbD (y - a).toNat = true then el 8 x (y - a).toNat else v.mem y } := by
  unfold storeMasked; exact ite_eq_left e
theorem zx_kload {d : KReg} {m : MemOp} : vexec (.avx (.kload d m)) v = (v.load64 (v.ea m)).map (v.setK d) := rfl
theorem zx_kstore {a : KReg} {m : MemOp} : vexec (.avx (.kstore m a)) v = v.store64 (v.ea m) (v.kreg a) := rfl
theorem zx_storek {m : MemOp} {k : KReg} {a : VReg} (e : ∀ i < 64, (v.kreg k).getLsbD i = true → InRegions v.wr (v.ea m + BitVec.ofNat 64 i) 1) :
    vexec (.avx (.storek m k a)) v = some { v with mem := fun x => if (x - v.ea m).toNat < 64 ∧ (v.kreg k).getLsbD (x - v.ea m).toNat = true then el 8 (zmm v a) (x - v.ea m).toNat else v.mem x } := by
  show storeMasked v (v.kreg k) (v.ea m) (zmm v a) = _
  exact st_masked e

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
  have sy : ∀ {t : Nat} {n : String} {o w : Nat}, L.sym t = some n → Rd W (W.glob t + o) w → 0 < w → ((Loc.symo n o).at v).toNat = W.glob t + o := fun {t n o w} e r hw => by
    have b := rd_lt X r hw; have g := gl _ _ e
    simp only [Loc.at, h.sy, BitVec.toNat_add, BitVec.toNat_ofNat, g]; omega
  have one : ∀ {a : Addr} {n i : Nat}, a.toNat = n → Rd W (n + i) 1 → i < 64 → InRegions (v.rd ++ v.wr) (a + BitVec.ofNat 64 i) 1 ∧ v.mem (a + BitVec.ofNat 64 i) = s.m (n + i) := fun {a n i} e o hi => by
    have b := rd_lt X o (by decide)
    obtain ⟨p, r⟩ := h.mr.ld X' (a := a + BitVec.ofNat 64 i) (by bv_omega) o (by decide)
    have := r 0 (by decide); simp only [Nat.add_zero, BitVec.add_zero] at this
    exact ⟨p, this.symm⟩
  have fr : ∀ {o' w : Nat}, o' + w ≤ 8 * L.arr → 0 < w → o' < 4096 → (v.ea (spOp (L.base + o'))).toNat = P - L.low + o' := fun {o' w} o hw c => by
    have lo : L.low = L.sp - L.base := ite_eq_right (by omega)
    rw [sp_ea h X (by omega), lo]; omega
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
      · untr ⟨q, hq, rfl⟩
        refine ⟨_, rfl, h.setz l0 (congrArg (all 64) (BitVec.eq_of_toNat_eq ?_))⟩
        rw [BitVec.toNat_setWidth, BitVec.toNat_ofNat, h.g hq]
    | 1, t =>
      simp only [ztrans] at t; untr ⟨q, hq, rfl⟩
      refine ⟨_, rfl, h.setz l0 (congrArg (all 8) (BitVec.eq_of_toNat_eq ?_))⟩
      rw [BitVec.toNat_setWidth, BitVec.toNat_ofNat, h.g hq]
    | 2, t =>
      simp only [ztrans] at t; untr ⟨q, hq, rfl⟩
      refine ⟨_, rfl, h.setz l0 (congrArg (all 16) (BitVec.eq_of_toNat_eq ?_))⟩
      rw [BitVec.toNat_setWidth, BitVec.toNat_ofNat, h.g hq]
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
      obtain ⟨p, r⟩ := h.sta X (w := 64) (by decide) (by decide) o (a := v.ea (spOp (L.base + o'))) (u := zmm v (zreg n)) (f := el 8 (zmm v (zreg n))) (by rw [sp_ea h X (by omega), lo]; omega) fun _ _ => rfl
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
  | kandn d a b | kor d a b | kxor d a b => cases t; exact ⟨_, rfl, h.setk l0 (by rw [hk, hk])⟩
  | knot d a => cases t; exact ⟨_, rfl, h.setk l0 (by rw [hk])⟩
  | b2m d a => cases t; exact ⟨_, rfl, h.setk l0 (by rw [hz])⟩
  | ktst a b =>
    cases t; refine ⟨_, rfl, ?_⟩
    rw [hk, hk]; exact h.fl (yes rfl) (yes rfl)
  | negl d =>
    simp only [ztrans] at t; untr ⟨q, hq, rfl⟩
    refine ⟨_, rfl, ?_⟩
    simp only [Z.next]; rw [set_fl]
    refine (h.fl no no).set32 hq ?_
    rw [BitVec.toNat_neg, g32 h hq]
  | kld d a =>
    simp only [ztrans] at t; untr ⟨m, hm, rfl⟩
    have ha := ea_eq h hm
    refine ⟨_, by rw [zx_kload]; simp only [State.load64, (h.mr.ld X' ha o (by decide)).1, ite_true, Option.map_some]; rfl, h.setk l0 ?_⟩
    rw [← h.mr.le X' ha o (by decide)]; simp only [Mem.readW, BitVec.setWidth_eq, BitVec.ofNat_toNat]
  | kst a k =>
    simp only [ztrans] at t; untr ⟨m, hm, rfl⟩
    obtain ⟨p, r⟩ := h.mr.st X' (ea_eq h hm) o (by decide)
    refine ⟨_, by rw [zx_kstore]; simp only [State.store64, p, ite_true]; rfl, h.mem (r _ _ fun j hj => ?_)⟩
    rw [hk]; simp only [BitVec.setWidth_eq]
    apply BitVec.eq_of_toNat_eq
    rw [byteOf, BitVec.toNat_ofNat, BitVec.extractLsb'_toNat, Nat.shiftRight_eq_div_pow, Nat.pow_mul]
  | binm op w d a m =>
    simp only [ztrans] at t; split at t
    · next c =>
      untr ⟨m', hm, rfl⟩
      exact ⟨_, zx_binm (m := .mem m') (by rw [Nat.mul_div_cancel_left _ (by decide : 0 < 8)]; exact ld (ea_eq h hm) o (by omega) (by omega)), h.setz l0 (by rw [hz])⟩
    · cases t
  | tern w n d a g o' =>
    simp only [ztrans] at t; split at t
    · next c =>
      untr ⟨m, hm, rfl⟩
      obtain ⟨x, e, r⟩ := ldn (sy hm o (by decide)) o (by decide) (by decide)
      exact ⟨_, zx_tern (m := .symo m o') e, h.setz l0 (by rw [hz, hz]; exact congrArg (fun x => AMD64.low _ (ternlog _ _ _ (all 32 x))) r)⟩
    · cases t
  | ldgo w d g o' =>
    simp only [ztrans] at t; split at t
    · next c =>
      subst c
      untr ⟨m, hm, rfl⟩
      exact ⟨_, zx_load (m := .symo m o') (ld (sy hm o (by decide)) o (by decide) (by decide)), h.setz l0 rfl⟩
    · cases t
  | bcgo w d g o' =>
    simp only [ztrans] at t; split at t
    · next c =>
      untr ⟨m, hm, rfl⟩
      obtain ⟨x, e, r⟩ := ldn (sy hm o (by omega)) o (by omega) (by omega)
      exact ⟨_, zx_bcastm (m := .symo m o') e, h.setz l0 (congrArg (all _) r)⟩
    · cases t
  | ldkx d k a =>
    simp only [ztrans] at t; untr ⟨m, hm, rfl⟩
    have ha := ea_eq h hm
    refine ⟨_, zx_loadkx (ld_masked fun i hi b => ?_), h.setz l0 (ext_el (w := 8) (n := 64) (by decide) (by decide) fun i hi => ?_)⟩
    · rw [low16, Bool.and_eq_true, decide_eq_true_eq, hk] at b; exact (one ha (o i b.1 b.2) hi).1
    · by_cases c : i < 16
      · rw [el_els (by decide) (by decide) c, el_els (by decide) (by decide) c, low16, decide_eq_true c, Bool.true_and, hk]; split
        · next b => exact (one ha (o i c b) hi).2
        · rfl
      · rw [el_els_far (by decide) (by decide) (by omega), el_els_far (by decide) (by decide) (by omega)]
  | stk a k n =>
    simp only [ztrans] at t; untr ⟨m, hm, rfl⟩
    obtain ⟨p, r⟩ := h.mr.stk X' (k := (s.zs.k k).getLsbD) (ea_eq h hm) o (el 8 (s.zs.z n))
    refine ⟨_, zx_storek (by rw [hk]; exact p), h.mem ?_⟩
    rw [hk, hz]; exact r
  | zxq d a =>
    simp only [ztrans] at t; untr ⟨m, hm, rfl⟩
    exact ⟨_, zx_zxbq (ld (ea_eq h hm) o (by decide) (by decide)), h.setz l0 rfl⟩
  | bing op d a g o' =>
    simp only [ztrans] at t; untr ⟨m, hm, rfl⟩
    exact ⟨_, zx_binm (m := .symo m o') (ld (sy hm o (by decide)) o (by decide) (by decide)), h.setz l0 (by rw [hz])⟩
  | cmpg op d k a g o' =>
    simp only [ztrans] at t; untr ⟨m, hm, rfl⟩
    refine ⟨_, zx_cmpm (m := .symo m o') (ld (sy hm o (by decide)) o (by decide) (by decide)), h.setk l0 ?_⟩
    rw [hz]; cases k <;> simp only [Option.map, hk]
  | lds w d o' =>
    simp only [ztrans] at t
    split at t
    · cases t
    next c =>
    have o : o' + w ≤ 8 * L.arr := X.arr ▸ o
    match w, t with
    | 4, t | 8, t =>
      untr ⟨q, hq, rfl⟩
      obtain ⟨p, r⟩ := h.lda X o (by decide) (a := v.ea (spOp (L.base + o'))) (fr o (by decide) (by omega))
      first
        | (refine ⟨_, by simp only [vexec, exec, readSrc32, State.load32, p, ite_true]; rfl, h.set hq ?_⟩
           have l4 := le_lt s.zs.a o' 4
           simp only [Mem.readW, BitVec.toNat_setWidth]; rw [r]; omega)
        | (refine ⟨_, by simp only [vexec, exec, readSrc, State.load64, p, ite_true]; rfl, h.set hq ?_⟩
           simp only [Mem.readW, BitVec.setWidth_eq]; exact r)
  | sts w o' n =>
    simp only [ztrans] at t; split at t
    · next c =>
      have o : o' + w ≤ 8 * L.arr := X.arr ▸ o
      match w, t with
      | 4, t =>
        untr ⟨q, hq, rfl⟩
        obtain ⟨p, r⟩ := h.sta X (w := 4) (by decide) (by decide) o (a := v.ea (spOp (L.base + o'))) (u := (v.gpr q).setWidth 32) (f := byteOf (s.get n)) (fr o (by decide) (by omega))
          fun j hj => byteOf_low (w := 4) (by rw [BitVec.toNat_setWidth, h.g hq]) hj
        exact ⟨_, by simp only [vexec, exec, State.store32, p, ite_true]; rfl, by simp only [Mem.writeW]; exact r⟩
      | 8, t =>
        untr ⟨q, hq, rfl⟩
        obtain ⟨p, r⟩ := h.sta X (w := 8) (by decide) (by decide) o (a := v.ea (spOp (L.base + o'))) (u := v.gpr q) (f := byteOf (s.get n)) (fr o (by decide) (by omega))
          fun j _ => byteOf_ext (h.g hq)
        exact ⟨_, by simp only [vexec, exec, State.store64, p, ite_true]; rfl, by simp only [Mem.writeW, BitVec.setWidth_eq]; exact r⟩
    · cases t
  | stx w x k o' n =>
    simp only [ztrans] at t
    split at t
    · cases t
    next c =>
    have o : k.mul (s.get x) + o' + w ≤ 8 * W.arr := o
    rw [X.arr] at o
    match w, t with
    | 4, t =>
      untr ⟨p, hp, q, hq, rfl⟩
      have lo : L.low = L.sp - L.base := ite_eq_right (by omega)
      have ea : (v.ea ⟨.rsp, some p, k.mul 1, ((L.base + o' : Nat) : Int)⟩).toNat = P - L.low + (k.mul (s.get x) + o') := by
        have hx := h.g hp
        simp only [State.ea, BitVec.toNat_add, BitVec.toNat_mul, BitVec.toNat_ofInt, BitVec.toNat_ofNat, hx]
        cases k <;> simp only [Sc.mul] at o ⊢ <;> omega
      obtain ⟨p, r⟩ := h.sta X (w := 4) (by decide) (by decide) o (u := (v.gpr q).setWidth 32) (f := byteOf (s.get n)) ea
        fun j hj => byteOf_low (w := 4) (by rw [BitVec.toNat_setWidth, h.g hq]) hj
      exact ⟨_, by simp only [vexec, exec, State.store32, p, ite_true]; rfl, by simp only [Mem.writeW]; exact r⟩
  | stv w o' n =>
    simp only [ztrans] at t; split at t
    · next c =>
      obtain ⟨rfl, c1, c2⟩ := c
      cases t
      have o : o' + 4 ≤ 8 * L.arr := X.arr ▸ o
      obtain ⟨p, r⟩ := h.sta X (w := 4) (by decide) (by decide) o (a := v.ea (spOp (L.base + o'))) (u := (zmm v (zreg n)).setWidth (8 * 4)) (f := el 8 (s.zs.z n)) (fr o (by decide) (by omega))
        fun j hj => by
          rw [hz]; apply BitVec.eq_of_getLsbD_eq; intro i hi
          simp only [el, BitVec.getLsbD_extractLsb', BitVec.getLsbD_setWidth, hi, show 8 * j + i < 8 * 4 by omega, decide_true, Bool.true_and]
      exact ⟨_, zx_store p, r⟩
    · cases t
  | subs d o' =>
    simp only [ztrans] at t; split at t
    · next c =>
      untr ⟨q, hq, rfl⟩
      have o : o' + 8 ≤ 8 * L.arr := X.arr ▸ o
      obtain ⟨p, r⟩ := h.lda X o (by decide) (a := v.ea (spOp (L.base + o'))) (fr o (by decide) (by omega))
      refine ⟨_, by simp only [vexec, exec, execAlu, readSrc, State.load64, p, ite_true, Option.bind_some]; rfl, ?_⟩
      simp only [Z.next]; rw [set_fl]
      refine (h.fl no no).set hq ?_
      have b := (v.gpr q).isLt; have b2 := le_lt s.zs.a o' 8
      simp only [Mem.readW, BitVec.setWidth_eq]
      rw [BitVec.toNat_sub, r, h.g hq] at *; omega
    · cases t
  | bsf d n =>
    simp only [ztrans] at t; untr ⟨q, hq, p, hp, rfl⟩
    have nz : v.gpr p ≠ 0 := fun e => o (by rw [← h.g hp, e]; rfl)
    refine ⟨_, by simp only [vexec, exec, execBitScan]; exact ite_eq_right (by simpa using nz), ?_⟩
    simp only [Z.next]; rw [set_fl]
    exact (h.fl no no).set hq (by rw [ctz_link, h.g hp])
  | ldal d a =>
    simp only [ztrans] at t; untr ⟨m, hm, rfl⟩
    exact ⟨_, zx_loada (by rw [ea_eq h hm]; exact o.2) (ld (ea_eq h hm) o.1 (by decide) (by decide)), h.setz l0 rfl⟩
end Minlz.AMD64
