import Minlz.AMD64.Own
/-! The rest of what `Own.lean` begins: the instructions with memory and with masks, and `VI.op_ok`. -/
set_option linter.unusedSimpArgs false
namespace Minlz.AMD64
open VG hiding Byte
open VG.X86_64 hiding Src Cond
variable {s : State}

/-! ### An operand at a variable -/
theorem setReg_back {t : State} {x : BitVec 64} {r : Reg} (h : t.gpr = s.gpr) : (t.setReg r x).setReg r (s.gpr r) = t := by
  cases t; simp only [State.setReg] at h ⊢; subst h; congr 1; funext q; split
  · next c => rw [c]
  · rfl
/-- An instruction that loads with `ld` and then writes no register but vectors and masks does the same with RAX in the place of a variable. -/
theorem loc_ok {β : Type} {ld : State → Addr → Option β} {f : MemOp → Instr} {w : State → β → State} (m : Loc) (hl : ∀ (u : State) r x a, ld (u.setReg r x) a = ld u a)
    (hf : ∀ (m : MemOp) (u : State), exec (f m) u = (ld u (u.ea m)).map (w u)) (hw : ∀ (u : State) r x v, w (u.setReg r x) v = (w u v).setReg r x)
    (hr : ∀ v, (w s v).gpr = s.gpr) : oexec (m.op f) s = (ld s (m.at s)).map (w s) := by
  have key : ∀ (a : Addr) (n : String) (p : MemOp), (s.setReg .rax (s.syms n)).ea p = a → oexec (.sym (f p) n) s = (ld s a).map (w s) := fun a n p e => by
    show (exec (f p) (s.setReg .rax (s.syms n))).map (fun t => t.setReg .rax (s.gpr .rax)) = _
    rw [hf, e, hl]
    cases ld s a with
    | none => rfl
    | some v => simp only [Option.map_some, hw]; exact congrArg some (setReg_back (hr v))
  cases m with
  | mem m => exact hf m s
  | sym n => exact key _ _ _ (by simp [State.ea, State.setReg, Loc.at])
  | symo n o => exact key _ _ _ (by simp [State.ea, State.setReg, Loc.at, BitVec.ofInt_natCast])
theorem setZmm_reg {u : State} {d : VReg} {r : Reg} {x : BitVec 64} {v : BitVec 512} : setZmm (u.setReg r x) d v = (setZmm u d v).setReg r x := by cases d <;> rfl
theorem zmm_reg {u : State} {a : VReg} {r : Reg} {x : BitVec 64} : zmm (u.setReg r x) a = zmm u a := by cases a <;> rfl
/-- The same, of a load of `k` bytes that gives a vector. -/
theorem locz {k : Nat} {f : MemOp → Instr} {d : VReg} {F : State → BitVec 512 → BitVec 512} (m : Loc) (hf : ∀ (m : MemOp) (u : State), exec (f m) u = (loadN u k (u.ea m)).map fun v => setZmm u d (F u v))
    (hF : ∀ (u : State) r x v, F (u.setReg r x) v = F u v) : oexec (m.op f) s = (loadN s k (m.at s)).map fun v => setZmm s d (F s v) :=
  loc_ok (ld := fun u a => loadN u k a) (w := fun u v => setZmm u d (F u v)) m (fun _ _ _ _ => rfl) hf (fun u r x v => by rw [hF, setZmm_reg]) fun _ => setZmm_same.1

/-! ### Loads -/
theorem loadZ_eq {n : Nat} (h : n = 4 ∨ n = 8 ∨ n = 16 ∨ n = 32 ∨ n = 64) (u : State) (a : Addr) : u.loadZ a n = loadN u n a := by
  have : (u.mem.readW a (8 * n)).setWidth 512 = (u.mem.read a n).setWidth 512 := by
    obtain h | h | h | h | h := h
    all_goals subst h; exact congrArg (BitVec.setWidth 512) (BitVec.setWidth_eq _)
  unfold State.loadZ loadN; rw [this]
theorem load256_eq (u : State) (a : Addr) : u.load256 a = (loadN u 32 a).map (·.setWidth 256) := by
  unfold State.load256 loadN; split
  · exact congrArg some (BitVec.setWidth_setWidth_of_le _ (by decide)).symm
  · rfl
theorem emem_ok {op : EMemOp} {k : Nat} {d : VReg} {F : State → BitVec 512 → BitVec 512} (al : op.align = 1) (b : op.bytes = k) (hk : k = 4 ∨ k = 8 ∨ k = 16 ∨ k = 32 ∨ k = 64)
    (e : ∀ (u : State) v i, i < 4 → op.lane u d v i = el 128 (F u v) i) (m : MemOp) (u : State) : exec (.emem op d m) u = (loadN u k (u.ea m)).map fun v => setZmm u d (F u v) := by
  show (if (u.ea m).toNat % op.align = 0 then (u.loadZ (u.ea m) op.bytes).map _ else none) = _
  rw [al, Nat.mod_one, ite_eq_left rfl, b, loadZ_eq hk]
  exact congrArg (fun g => Option.map g _) (funext fun v => setVz_eq (fun i => op.lane u d v i) (e u v))
theorem ls4 {x : BitVec 512} {i : Nat} (hi : i < 4) : ofDwords (x.setWidth 32) (x.setWidth 32) (x.setWidth 32) (x.setWidth 32) = el 128 (all 32 (x.setWidth 32)) i := all_lane.2.2.1 _ i hi
theorem lane_low {x : BitVec 512} {i : Nat} (hi : i < 4) {l : BitVec 128} (h : l = el 128 x 0) : (if i = 0 then l else 0) = el 128 (low 128 x) i := by
  refine Eq.trans ?_ (low_lane (k := 1) hi).symm
  by_cases c : i = 0
  · subst c; exact h
  · rw [ite_eq_right c, ite_eq_right (by omega)]
theorem ld32_ok {d : VReg} (m : MemOp) (u : State) : exec (.evLoad d m) u = (loadN u 32 (u.ea m)).map fun v => setZmm u d v := by
  show (u.load256 (u.ea m)).map (fun v => u.setVy d v) = _
  rw [load256_eq]; unfold loadN; split
  · refine congrArg some (setVy_eq (fun i hi => ?_) fun i hi c => ?_)
    · apply BitVec.eq_of_getLsbD_eq; intro j hj
      simp only [el, BitVec.getLsbD_extractLsb', BitVec.getLsbD_setWidth, show 128 * i + j < 256 by omega, decide_true, Bool.true_and]
    · apply BitVec.eq_of_getLsbD_eq; intro j hj
      simp only [el, BitVec.getLsbD_extractLsb', BitVec.getLsbD_setWidth, BitVec.getLsbD_of_ge (u.mem.read (u.ea m) 32) (128 * i + j) (by omega), Bool.and_false]
      exact BitVec.getLsbD_zero.symm
  · rfl

/-! ### Stores -/
theorem low_el {w : Nat} {x : BitVec 512} (h : w ≤ 512) : el w x 0 = x.setWidth w := by
  apply BitVec.eq_of_getLsbD_eq; intro j hj; simp [el, hj]
theorem vy_low (r : VReg) : s.vy r = (zmm s r).setWidth 256 := by
  rw [← halves (s.vy r), ← halves ((zmm s r).setWidth 256)]
  have h0 := vy_vz (s := s) r (i := 0) (by decide); have h1 := vy_vz (s := s) r (i := 1) (by decide)
  rw [vz_zmm s r (by decide)] at h0 h1
  have e : ∀ i, i < 2 → el 128 (zmm s r) i = ((zmm s r).setWidth 256).extractLsb' (128 * i) 128 := fun i hi => by
    apply BitVec.eq_of_getLsbD_eq; intro j hj
    simp only [el, BitVec.getLsbD_extractLsb', BitVec.getLsbD_setWidth, show 128 * i + j < 256 by omega, decide_true, Bool.true_and]
  exact congr (congrArg HAppend.hAppend (h1.trans (e 1 (by decide)))) (h0.trans (e 0 (by decide)))
theorem low4 (r : XReg) : X86_64.dword (s.xmm r) 0 = (zmm s (.lo r)).setWidth 32 := by
  have : s.xmm r = el 128 (zmm s (.lo r)) 0 := vz_zmm s (.lo r) (i := 0) (by decide)
  rw [this, dword_el (by decide)]; exact low_el (by decide)
/-- Bytes stored one by one, those whose bit of `k` is 1. -/
theorem fold_store {k : BitVec 64} {a : Addr} {v : BitVec 512} {m : Mem} : ∀ n, n ≤ 64 → ∀ x,
    ((List.range n).filter k.getLsbD).foldl (fun m j => m.writeW (a + BitVec.ofNat 64 j) (v.extractLsb' (8 * j) 8)) m x =
      if (x - a).toNat < n ∧ k.getLsbD (x - a).toNat = true then el 8 v (x - a).toNat else m x := by
  intro n; induction n with
  | zero => intro _ x; simp
  | succ n ih =>
    intro hn x
    rw [List.range_succ, List.filter_append, List.foldl_append]
    have at' : (x - (a + BitVec.ofNat 64 n)).toNat < 1 ↔ (x - a).toNat = n := by
      have := x.isLt; have := a.isLt
      simp only [BitVec.toNat_sub, BitVec.toNat_add, BitVec.toNat_ofNat]; omega
    by_cases b : k.getLsbD n = true
    · rw [List.filter_cons_of_pos b, List.filter_nil, List.foldl_cons, List.foldl_nil]
      show (if (x - (a + BitVec.ofNat 64 n)).toNat < 1 then _ else _) = _
      by_cases c : (x - a).toNat = n
      · rw [ite_eq_left (at'.mpr c), ite_eq_left ⟨by omega, by rw [c]; exact b⟩, c, show (x - (a + BitVec.ofNat 64 n)).toNat = 0 by have := at'.mpr c; omega]
        apply BitVec.eq_of_getLsbD_eq; intro j hj; simp [el, hj]
      · rw [ite_eq_right (fun h => c (at'.mp h)), ih (by omega)]
        exact ite_congr (propext ⟨fun h => ⟨by omega, h.2⟩, fun h => ⟨by omega, h.2⟩⟩) (fun _ => rfl) fun _ => rfl
    · rw [List.filter_cons_of_neg b, List.filter_nil, List.foldl_nil, ih (by omega)]
      refine ite_congr (propext ⟨fun h => ⟨by omega, h.2⟩, fun h => ⟨?_, h.2⟩⟩) (fun _ => rfl) fun _ => rfl
      have : (x - a).toNat ≠ n := fun c => b (c ▸ h.2)
      omega
theorem on_all {k : BitVec 64} {p : Nat → Prop} : (∀ j ∈ State.bOn k, p j) ↔ ∀ i < 64, k.getLsbD i = true → p i := by
  simp only [State.bOn, List.mem_filter, List.mem_range, and_imp]
theorem stk_ok {k : KReg} (h : k ≠ .k0) (m : MemOp) (r : VReg) : exec (.evMaskStore8 m k r) s = storeMasked s (s.kreg k) (s.ea m) (zmm s r) := by
  rw [show exec (.evMaskStore8 m k r) s = s.storeMasked512B (s.ea m) (s.kreg k) (zmm s r) by cases k <;> first | exact absurd rfl h | rfl]
  unfold State.storeMasked512B storeMasked
  refine ite_congr (propext on_all) (fun _ => congrArg some ?_) fun _ => rfl
  rw [show (State.bOn (s.kreg k)).foldl _ s.mem = _ from funext (fold_store 64 (Nat.le_refl _))]

/-! ### Loads with a mask -/
theorem ldk_ok {k : KReg} (h : k ≠ .k0) {wide : Bool} {n : Nat} (hn : n ≤ 64) (d : VReg) (m : MemOp) (far : ∀ i, i < 64 → n ≤ i → (s.vmask8 wide k).getLsbD i = false) :
    exec (.evMaskLoad8 wide d k m) s = (loadMasked s n (s.vmask8 wide k) (s.ea m)).map (setZmm s d) := by
  have e : exec (.evMaskLoad8 wide d k m) s = (s.loadMasked512B (s.ea m) (s.vmask8 wide k)).map (setZmm s d) := by cases k <;> first | exact absurd rfl h | rfl
  rw [e]; refine congrArg (Option.map (setZmm s d)) ?_
  unfold State.loadMasked512B loadMasked
  refine ite_congr (propext on_all) (fun _ => congrArg some ?_) fun _ => rfl
  refine ext_el (w := 8) (n := 64) (by decide) (by decide) fun i hi => ?_
  refine Eq.trans (b := if (s.vmask8 wide k).getLsbD i then s.mem (s.ea m + BitVec.ofNat 64 i) else 0) ?_ ?_
  · have sub : (s.ea m + BitVec.ofNat 64 i - s.ea m).toNat = i := by
      have := (s.ea m).isLt
      simp only [BitVec.toNat_sub, BitVec.toNat_add, BitVec.toNat_ofNat]; omega
    refine Eq.trans ?_ ((Minlz.Asm.read_byte (fun x => if (s.vmask8 wide k).getLsbD (x - s.ea m).toNat then s.mem x else 0) (s.ea m) (n := 64) hi).trans (by simp only [sub]))
    exact congrArg (fun x : BitVec 512 => x.extractLsb' (8 * i) 8) (BitVec.setWidth_eq _)
  · by_cases c : i < n
    · rw [el_els (by decide) (by omega) c]
    · rw [el_els_far (by decide) (by omega) (by omega), far i hi (by omega)]; rfl

attribute [local irreducible] els in
theorem expand_lane {v : BitVec 512} {k : KReg} {f : Nat → BitVec 8} (e : ∀ i < ones (s.kreg k) 64, v.extractLsb' (8 * i) 8 = f i) {j : Nat} (hj : j < 4) :
    EPubLoadOp.lane (.vpexpandb k) s v j = el 128 (els 8 (fun i => if (s.kreg k).getLsbD i then f (ones (s.kreg k) i) else 0) 64) j :=
  of8 (f := fun i => if (s.kreg k).getLsbD i then f (ones (s.kreg k) i) else 0)
    (g := fun n => if (s.kreg k).getLsbD (16 * j + n) then v.extractLsb' (8 * onesBelow (s.kreg k) (16 * j + n)) 8 else 0) hj fun n hn => by
    rw [ones_eq]
    by_cases c : (s.kreg k).getLsbD (16 * j + n) = true
    · rw [ite_eq_left c, ite_eq_left c]; exact e _ (ones_lt (by omega) c)
    · rw [ite_eq_right c, ite_eq_right c]
theorem expand_ok {k : KReg} (h : k ≠ .k0) (d : VReg) (m : MemOp) : exec (.epubLoad (.vpexpandb k) d m) s = zexec (.expand d k m) s := by
  have o : ones (s.kreg k) 64 ≤ 64 := Nat.le_trans List.countP_le_length (by simp)
  have e : ∀ i < ones (s.kreg k) 64, ((s.mem.readW (s.ea m) (8 * ones (s.kreg k) 64)).setWidth 512).extractLsb' (8 * i) 8 = s.mem (s.ea m + BitVec.ofNat 64 i) := fun i hi => by
    refine Eq.trans ?_ (Minlz.Asm.read_byte s.mem (s.ea m) (n := 8 * ones (s.kreg k) 64 / 8) (by omega))
    apply BitVec.eq_of_getLsbD_eq; intro b hb
    have : 8 * i + b < 512 := by omega
    have : 8 * i + b < 8 * ones (s.kreg k) 64 := by omega
    simp only [Mem.readW, BitVec.getLsbD_extractLsb', BitVec.getLsbD_setWidth, *, decide_true, Bool.true_and]
  have q : exec (.epubLoad (.vpexpandb k) d m) s = (s.loadZEach (s.ea m) (ones (s.kreg k) 64)).map fun v =>
      s.setVz d (EPubLoadOp.lane (.vpexpandb k) s v 0) (EPubLoadOp.lane (.vpexpandb k) s v 1) (EPubLoadOp.lane (.vpexpandb k) s v 2) (EPubLoadOp.lane (.vpexpandb k) s v 3) := by
    cases k <;> first | exact absurd rfl h | rfl
  rw [q]; unfold State.loadZEach
  by_cases c : ∀ i < ones (s.kreg k) 64, InRegions (s.rd ++ s.wr) (s.ea m + BitVec.ofNat 64 i) 1
  · rw [ite_eq_left c]
    exact (congrArg some (setVz_eq (fun j => EPubLoadOp.lane (.vpexpandb k) s _ j) fun j hj => expand_lane e hj)).trans (ite_eq_left c).symm
  · rw [ite_eq_right c]; exact (ite_eq_right c).symm

/-! ### All -/
theorem kcmp_eq (op : Cmp) (a b : BitVec 8) : op.kcmp.eval a b = op.op a b := by cases op <;> rfl
theorem kcmpm_ok {op : Cmp} {d k : KReg} {a : VReg} (m : Loc) : oexec (m.op (.kcmpLoad op.kcmp d k a)) s = (loadN s 64 (m.at s)).map fun v => s.setK d (cmpb op (s.wmask k) (zmm s a) v) :=
  loc_ok (ld := fun u a => loadN u 64 a) (w := fun u v => u.setK d (cmpb op (u.wmask k) (zmm u a) v)) m (fun _ _ _ _ => rfl)
    (fun m u => congrArg (fun g => Option.map g (u.load512 (u.ea m))) (funext fun v => congrArg (u.setK d) (cmp_mask (kcmp_eq op) (fun i hi => vz_zmm u a hi) fun _ _ => rfl)))
    (fun u r x v => by rw [zmm_reg]; rfl) fun _ => rfl
theorem Zi.op_ok {i : Zi} {j : Op} (h : i.op = some j) : oexec j s = zexec i s := by
  have V := fun r i (hi : i < 4) => vz_zmm s r hi
  cases i
  case reg f d a b k => obtain ⟨j, e, rfl⟩ := Option.map_eq_some_iff.mp h; exact zf_ok e
  case bcast d a => cases h; exact congrArg some (setVz_eq (fun _ => BcstSize.lane .d (s.gpr a)) fun i hi => all_lane.2.2.1 _ i hi)
  case bcastr w d a =>
    unfold Zi.op at h; split at h <;> try contradiction
    · next e =>
      cases e; cases h; exact congrArg some (setVz_eq (fun _ => BcstSize.lane .b (s.gpr a)) fun i hi => all_lane.1 _ i hi)
    · next e =>
      cases e; cases h; exact congrArg some (setVz_eq (fun _ => BcstSize.lane .w (s.gpr a)) fun i hi => all_lane.2.1 _ i hi)
    · next e =>
      cases e; cases h; exact congrArg some (setVz_eq (fun _ => BcstSize.lane .d (s.gpr a)) fun i hi => all_lane.2.2.1 _ i hi)
    · next e =>
      cases e; cases h; exact congrArg some ((setVz_eq (fun _ => BcstSize.lane .q (s.gpr a)) fun i hi => all_lane.2.2.2.1 _ i hi).trans (by rw [BitVec.setWidth_eq]))
  case bcastm k d m =>
    unfold Zi.op at h; split at h <;> try contradiction
    · next e =>
      cases e; cases h; exact locz (F := fun _ v => all 32 (v.setWidth 32)) m (emem_ok rfl rfl (by decide) fun _ v i hi => ls4 hi) fun _ _ _ _ => rfl
    · next e =>
      cases e; cases h; exact locz (F := fun _ v => all 64 (v.setWidth 64)) m (emem_ok rfl rfl (by decide) fun _ v i hi => all_lane.2.2.2.1 _ i hi) fun _ _ _ _ => rfl
    · next e =>
      cases e; cases h; exact locz (F := fun _ v => all 128 (v.setWidth 128)) m (emem_ok rfl rfl (by decide) fun _ v i hi => all_lane.2.2.2.2 _ i hi) fun _ _ _ _ => rfl
  case load k d m =>
    unfold Zi.op at h; split at h <;> try contradiction
    · next e =>
      cases e; cases h; exact locz (F := fun _ v => v) m (fun m u => congrArg (fun g => Option.map g _) rfl) fun _ _ _ _ => rfl
    · next e =>
      cases e; cases h; exact locz (F := fun _ v => v) m ld32_ok fun _ _ _ _ => rfl
    · next e =>
      cases e; cases h; exact locz (F := fun _ v => v) m (emem_ok rfl rfl (by decide) fun _ v i hi => rfl) fun _ _ _ _ => rfl
  case store k m a =>
    unfold Zi.op at h; split at h <;> try contradiction
    · next e => cases e; cases h; rfl
    · next e => cases e; cases h; show s.store256 (s.ea m) (s.vy a) = _; rw [vy_low]; rfl
    · next e => cases e; cases h; show s.store128 (s.ea m) (s.vz a 0) = _; rw [V a 0 (by decide), low_el (by decide)]; rfl
    · next e =>
      cases e; have t := h; untr ⟨q, hq, rfl⟩
      rw [lo_eq hq]; show s.store32 (s.ea m) (X86_64.dword (s.xmm q) 0) = _; rw [low4]; rfl
  case loadk d k m =>
    have t := h; simp only [Zi.op] at t; untr ⟨q, hq, rfl⟩
    obtain ⟨rfl, k0⟩ := nz_eq hq
    refine (ldk_ok k0 (wide := true) (Nat.le_refl 64) d m fun i a b => by omega).trans ?_
    unfold loadMasked zexec; simp only [State.vmask8, ite_true]; split <;> rfl
  case loadkx d k m =>
    have t := h; simp only [Zi.op] at t; untr ⟨q, hq, rfl⟩
    obtain ⟨rfl, k0⟩ := nz_eq hq
    exact ldk_ok k0 (wide := false) (n := 16) (by decide) d m fun i a b => by
      show ((_ : BitVec 64)).getLsbD i = false; exact low16.trans (by rw [decide_eq_false (by omega)]; rfl)
  case storek m k a =>
    have t := h; simp only [Zi.op] at t; untr ⟨q, hq, rfl⟩
    obtain ⟨rfl, k0⟩ := nz_eq hq
    exact stk_ok k0 m a
  case expand d k m =>
    have t := h; simp only [Zi.op] at t; untr ⟨q, hq, rfl⟩
    obtain ⟨rfl, k0⟩ := nz_eq hq; exact expand_ok k0 d m
  case permbm d i m =>
    cases h
    show (s.loadZ (s.ea m) 32).map (fun v => s.setVz d _ _ _ _) = _
    rw [loadZ_eq (by decide)]
    refine congrArg (fun g => Option.map g (loadN s 32 (s.ea m))) (funext fun v => setVz_eq (fun j => EPubLoadOp.lane (.ypermb i) s v j) fun j hj => ?_)
    simp only [EPubLoadOp.lane, V i j hj, perm]
    refine Eq.trans ?_ (of_few (w := 8) (m := 16) (k := 2) (by decide) rfl (by decide) hj).symm
    split
    · exact of8 hj fun n hn => by simp only [byte_el hn]; rfl
    · rfl
  case cmp op d k a b =>
    have key : ∀ k, exec (.kop (.cmp op.kcmp d k a b)) s = some (s.setK d (cmpb op (s.wmask k) (zmm s a) (zmm s b))) := fun k =>
      congrArg (fun x => some (s.setK d x)) (cmp_mask (kcmp_eq op) (V a) (V b))
    cases k with
    | none => cases h; exact key .k0
    | some k =>
      have t := h; simp only [Zi.op] at t; untr ⟨q, hq, rfl⟩
      obtain ⟨rfl, k0⟩ := nz_eq hq
      refine (key q).trans ?_; rw [State.wmask, ite_eq_right k0]; rfl
  case cmpm op d k a m =>
    cases k with
    | none => cases h; exact kcmpm_ok m
    | some k =>
      have t := h; simp only [Zi.op] at t; untr ⟨q, hq, rfl⟩
      obtain ⟨rfl, k0⟩ := nz_eq hq
      refine (kcmpm_ok m).trans ?_; rw [State.wmask, ite_eq_right k0]; rfl
  case kq => cases h; rfl
  case qk => cases h; rfl
  case kw => cases h; rfl
  case kshr d a n =>
    simp only [Zi.op] at h; split at h <;> cases h
    next c => show some (s.setK d (s.kreg a >>> (BitVec.ofNat 8 n).toNat)) = _; rw [imm c (by decide)]; rfl
  case movd d a =>
    have t := h; simp only [Zi.op] at t; untr ⟨q, hq, rfl⟩
    rw [lo_eq hq]; show some (s.setReg d ((X86_64.dword (s.xmm q) 0).setWidth 64)) = _; rw [low4, ← low_el (by decide)]; rfl
  case movq d a => cases h; show some (s.setReg d (X86_64.qword (s.vz a 0) 0)) = _; rw [V a 0 (by decide), qword_el (by decide)]; rfl
  case pdep => cases h; rw [show ∀ a, zexec a s = zexec a s from fun _ => rfl]; exact congrArg (fun x => some (s.setReg _ x)) (pdep_eq _ _)
  case binm op len d a m =>
    unfold Zi.op at h; split at h <;> try contradiction
    · next e =>
      cases e; split at h
      · next e =>
        cases h
        exact locz (F := fun u v => bin op 512 (zmm u a) v) m (emem_ok rfl rfl (by decide) fun u v i hi => (congrArg (fun x => XBinOp.eval _ x _) (vz_zmm u a hi)).trans (bin_lane (ebin_sse e) hi))
          fun u r x v => by rw [zmm_reg]
      · next e _ =>
        cases h
        exact locz (F := fun u v => bin op 512 (zmm u a) v) m (emem_ok rfl rfl (by decide) fun u v i hi => (congrArg (fun x => XBinOp.eval _ x _) (vz_zmm u a hi)).trans (bin_lane (edbin_sse e) hi))
          fun u r x v => by rw [zmm_reg]
      · cases h
    · next e =>
      cases e; obtain ⟨o, e, rfl⟩ := Option.map_eq_some_iff.mp h
      refine locz (F := fun u v => bin op 128 (zmm u a) v) m (emem_ok rfl rfl (by decide) fun u v i hi => ?_) fun u r x v => by rw [zmm_reg]
      show _ = el 128 (bin op 128 (zmm u a) v) i
      rw [show bin op 128 (zmm u a) v = low 128 (bin op 512 (zmm u a) v) by rw [bin, bin, low512], ← lane_low hi (bin_lane (ebin_sse e) (i := 0) (by decide)), ← vz_zmm u a (i := 0) (by decide)]
      show (if i = 0 then _ else _) = _
      by_cases c : i = 0
      · subst c; rfl
      · rw [ite_eq_right c, ite_eq_right c]
  case ternm len n d a m =>
    unfold Zi.op at h; split at h <;> try contradiction
    · next e =>
      cases e; cases h; refine locz (F := fun u v => low 512 (AMD64.ternlog n (zmm u d) (zmm u a) (all 32 (v.setWidth 32)))) m (emem_ok rfl rfl (by decide) fun u v i hi => ?_) fun u r x v => by rw [zmm_reg, zmm_reg]
      show X86_64.ternlog (u.vz d i) (u.vz a i) _ n = _
      rw [low512, vz_zmm u d hi, vz_zmm u a hi, ls4 hi]; exact tern_lane hi
    · next e =>
      cases e; cases h; refine locz (F := fun u v => low 128 (AMD64.ternlog n (zmm u d) (zmm u a) (all 32 (v.setWidth 32)))) m (emem_ok rfl rfl (by decide) fun u v i hi => ?_) fun u r x v => by rw [zmm_reg, zmm_reg]
      exact lane_low hi (by rw [vz_zmm u d (by decide), vz_zmm u a (by decide), ls4 (i := 0) (by decide)]; exact tern_lane (by decide))
  case loada d m =>
    cases h
    show (if (s.ea m).toNat % 64 = 0 then (s.loadZ (s.ea m) 64).map _ else none) = _
    rw [loadZ_eq (by decide)]; rfl
  case zxbqm d m => cases h; exact emem_ok (op := .vpmovzxbq) (F := fun _ v => zx 64 v) rfl rfl (by decide) (fun _ v i hi => zxbq_lane hi) m s
  case kload => cases h; rfl
  case kstore => cases h; rfl
  case kandn => cases h; rfl
  case knot => cases h; rfl
  case kor => cases h; rfl
  case kxor => cases h; rfl
  case kortest => cases h; rfl
  case b2m d a => cases h; exact congrArg (fun x => some (s.setK d x)) (tops_mask (V a))
/-- **Verified Garbage's instructions do what those of `VI` do.** -/
theorem VI.op_ok {i : VI} {j : Op} (h : i.op = some j) {t : State} (e : vexec i s = some t) : oexec j s = some t := by
  refine Eq.trans ?_ e
  cases i with
  | vg i => cases h; rfl
  | avx i => exact Zi.op_ok h
  | vbinSym op d a n k =>
    cases h
    exact loc_ok (ld := fun u a => u.load256 a) (f := .vbinLoad op .l256 d a)
      (w := fun u v => u.setV .l256 d (op.sse.eval (u.lane a 0) (v.extractLsb' 0 128)) (op.sse.eval (u.lane a 1) (v.extractLsb' 128 128))) (.symo n k)
      (fun _ _ _ _ => rfl) (fun _ _ => rfl) (fun _ _ _ _ => rfl) fun _ => rfl
end Minlz.AMD64
