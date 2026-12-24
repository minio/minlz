import Minlz.Huffman.AVX512.Both
/-! The Huffman decoder with AVX-512: the two kinds of merges. The code has a copy for each kind; `l` says whether the step has a left child. -/
namespace Minlz.Huffman.AVX512
open Minlz.Asm
open _root_.Minlz.AMD64 (el els el_els el_vec)
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {P : Prog} {ops : List Op} {k : Nat} {m0 m : Nat → Byte} {Q : St → Prop} {o : Op} {c : Nat} {l : Bool}

/-! ### Up to 64 values -/
/-- The values, in `r`: the bits are in `a`, and those that are 0 in `b`. -/
def pickI (l : Bool) (r : Fin 32) (a b : Fin 8) : List (Ln Lab) :=
  (if l then [.i (.avx (.reg (.bin .xord 512) r r r 0)), .i (.avx (.ld 64 1 ⟨.r13, some .r11, 0, 0, .x1⟩)), .i (.avx (.reg .spread r 1 0 b))] else [.i (.avx (.reg .mov r 16 0 0))]) ++
  [.i (.avx (.ld 64 2 ⟨.r13, some .r12, 0, 0, .x1⟩)), .i (.avx (.reg .spread r 2 0 a))]
/-- What the registers have between the parts of a merge. -/
structure At (A : Adrs) (P : Prog) (o : Op) (c : Nat) (s : St) : Prop where
  r13 : s.r13 = A.arena
  r12 : s.r12 = o.r + ones (o.region P) c
  r11 : o.kind = 0 → s.r11 = o.l + (c - ones (o.region P) c)
  p : o.kind = 1 → ∀ j, j < 64 → el 8 (s.zs.z 16) j = BitVec.ofNat 8 o.p
theorem spread_at {k : BitVec 64} {d x : BitVec 512} {i : Nat} (h : i < 64) : el 8 (AMD64.spread k d x) i = if k.getLsbD i then el 8 x (AMD64.ones k i) else el 8 d i := el_els (by decide) (by decide) h
theorem els_zero {j : Nat} : el 8 0 j = 0 := by simp [el]
theorem xor_same {x : BitVec 512} : AMD64.bin .xord 512 x x = 0 := by
  apply AMD64.ext_el (w := 32) (n := 16) (by decide) (by decide); intro i hi
  refine Eq.trans (b := el 32 (els 32 (fun i => el 32 x i ^^^ el 32 x i) 16) i) ?_ ?_
  · simp only [AMD64.bin, AMD64.low, BitVec.setWidth_eq]; rfl
  · rw [el_els (by decide) (by decide) hi, BitVec.xor_self]; simp [el]
theorem pick_ok {r : Fin 32} {a b : Fin 8} (hr : r = 0 ∨ r = 3) (H : Merge W A P ops m0 m o) (hl : if l then o.kind = 0 else o.kind = 1) (hc : c < o.k) {s : St} (L : At A P o c s) (st : Stored A P m o c s.m) {w N : Nat}
    (B : Bits (o.region P) c N w) (n64 : N ≤ 64) (ha : s.zs.k a = BitVec.ofNat 64 w) (hb : l = true → ∀ i, i < N → (s.zs.k b).getLsbD i = !(s.zs.k a).getLsbD i) {c' : List (Ln Lab)}
    (g : ∀ zs, zs.k = s.zs.k → (∀ i, 16 ≤ i.val → zs.z i = s.zs.z i) →
      (∀ v, s.m = put m (o.at A) c v → o.Clear P → ∀ j, j < N → c + j < o.k → el 8 (zs.z r) j = o.val P (inner A m) (c + j)) → Run code W Q c' { s with zs := zs }) : Run code W Q (pickI l r a b ++ c') s := by
  have rR := H.rdR hc (w := 64); have r13 := L.r13; have r12 := L.r12; have top := H.E.top; have ar := H.E.arena; have r1 := H.r
  have ol := ones_le (f := o.region P) (n := c)
  have rl : P.room ≤ P.arenaLen := by unfold Prog.room; omega
  have eR : s.r13 + s.r12 = rt A P o c := by unfold rt; omega
  rw [← eR] at rR
  have o0 : ∀ j, j ≤ 64 → AMD64.ones (s.zs.k a) j = pop j w := fun j hj => by rw [ha]; exact ones_pop hj
  unfold pickI
  cases l
  · replace hl : o.kind = 1 := hl
    simp only [Bool.false_eq_true, ite_false, List.cons_append, List.nil_append]
    z1; zo rR.1
    z1
    refine g _ rfl (fun i hi => ?_) fun v e C j hj hk => ?_
    · have h0 : i ≠ 0 := Fin.ne_of_val_ne (by omega); have h1 : i ≠ 1 := Fin.ne_of_val_ne (by omega); have h2 : i ≠ 2 := Fin.ne_of_val_ne (by omega); have h3 : i ≠ 3 := Fin.ne_of_val_ne (by omega)
      rcases hr with rfl | rfl <;> simp only [Zs.setz, h0, h1, h2, h3, ite_false]
    · refine Eq.trans (b := if (s.zs.k a).getLsbD j = true then el 8 (vec 64 fun i => s.m (s.r13 + s.r12 + i)) (AMD64.ones (s.zs.k a) j) else el 8 (s.zs.z 16) j) ?_ ?_
      · rcases hr with rfl | rfl <;> exact spread_at (by omega)
      refine Eq.trans ?_ (H.value (R := fun i => s.m (s.r13 + s.r12 + i)) (L := fun _ => BitVec.ofNat 8 o.p) C B n64 (fun i _ => by rw [eR, e]) (fun k0 => by omega) (fun _ _ => rfl) hj hk)
      have pj := pop_le (n := j) (v := w)
      unfold two; rw [o0 j (by omega), el_vec (by omega), ite_eq_left (show pop j w < 64 by omega), L.p hl j (by omega), ha]
      by_cases b : w / 2 ^ j % 2 = 1
      · rw [ite_eq_left b, ite_eq_left (mask_bit.mpr ⟨by omega, b⟩)]
      · rw [ite_eq_right b, ite_eq_right fun x => b (mask_bit.mp x).2]
  · replace hl : o.kind = 0 := hl
    have rL := H.rdL hl hc (w := 64); have r11 := L.r11 hl; have l1 := H.l hl
    have eL : s.r13 + s.r11 = lf A P o c := by unfold lf; omega
    rw [← eL] at rL
    simp only [ite_true, List.cons_append, List.nil_append]
    z1; zo rL.1
    z1; zo rR.1
    z1
    refine g _ rfl (fun i hi => ?_) fun v e C j hj hk => ?_
    · have h0 : i ≠ 0 := Fin.ne_of_val_ne (by omega); have h1 : i ≠ 1 := Fin.ne_of_val_ne (by omega); have h2 : i ≠ 2 := Fin.ne_of_val_ne (by omega); have h3 : i ≠ 3 := Fin.ne_of_val_ne (by omega)
      rcases hr with rfl | rfl <;> simp only [Zs.setz, h0, h1, h2, h3, ite_false]
    · refine Eq.trans (b := if (s.zs.k a).getLsbD j = true then el 8 (vec 64 fun i => s.m (s.r13 + s.r12 + i)) (AMD64.ones (s.zs.k a) j) else
          if (s.zs.k b).getLsbD j = true then el 8 (vec 64 fun i => s.m (s.r13 + s.r11 + i)) (AMD64.ones (s.zs.k b) j) else 0) ?_ ?_
      · have z : ∀ x : BitVec 512, el 8 (AMD64.bin .xord 512 x x) j = 0 := fun x => by rw [xor_same]; exact els_zero
        rcases hr with rfl | rfl <;> refine (spread_at (by omega)).trans ?_ <;> congr 1 <;> refine (spread_at (by omega)).trans ?_ <;> congr 1 <;> exact z _
      refine Eq.trans ?_ (H.value (R := fun i => s.m (s.r13 + s.r12 + i)) (L := fun i => s.m (s.r13 + s.r11 + i)) C B n64 (fun i _ => by rw [eR, e]) (fun _ i _ => by rw [eL, e]) (fun k1 => by omega) hj hk)
      have pj := pop_le (n := j) (v := w)
      have nt := ones_not (n := j) fun i hi => hb rfl i (by omega)
      rw [o0 j (by omega)] at nt
      unfold two; rw [o0 j (by omega), show AMD64.ones (s.zs.k b) j = j - pop j w by omega, el_vec (by omega), el_vec (by omega), ite_eq_left (show pop j w < 64 by omega), ite_eq_left (show j - pop j w < 64 by omega), hb rfl j hj, ha]
      by_cases b : w / 2 ^ j % 2 = 1
      · rw [ite_eq_left b, ite_eq_left (mask_bit.mpr ⟨by omega, b⟩)]
      · have q : (BitVec.ofNat 64 w).getLsbD j = false := by cases h : (BitVec.ofNat 64 w).getLsbD j; rfl; exact absurd (mask_bit.mp h).2 b
        rw [ite_eq_right b, q]; rfl

theorem last_bit {a b : BitVec 64} {i : Nat} (h : i < 64) (hb : b.getLsbD i = true) : (~~~ a &&& b).getLsbD i = !a.getLsbD i := by simp [h, hb]
/-! ### 64 values -/
theorem not_bit {k : BitVec 64} {i : Nat} (h : i < 64) : (~~~ k).getLsbD i = !k.getLsbD i := by simp [h]
/-- The first or the second 64 values of a round. -/
def grpI (l e : Bool) : List (Ln Lab) :=
  let r : Fin 32 := if e then 3 else 0; let a : Fin 8 := if e then 4 else 1; let b : Fin 8 := if e then 5 else 2
  .i (.ld 8 .ax ⟨.si, none, if e then 8 else 0, 0, .x1⟩) :: .i (.avx (.kset 8 a .ax)) :: ((if l then [.i (.avx (.knot b a))] else []) ++ (pickI l r a b ++
    .i (.avx (.st 64 ⟨.dx, none, if e then 64 else 0, 0, .x1⟩ r)) :: .i (.avx (.popcnt .ax .ax)) ::
    if l then [.i (.mov .d .r14 (.i 64)), .i (.subs .r14 .r14 (.r .ax)), .i (.add .q .r12 .r12 (.r .ax)), .i (.add .q .r11 .r11 (.r .r14))] else [.i (.add .q .r12 .r12 (.r .ax))]))
/-- The first `c` values are stored, and `dx` and `si` are still `d` values behind. -/
structure Loop (A : Adrs) (P : Prog) (n k : Nat) (m : Nat → Byte) (o : Op) (c d : Nat) (s : St) : Prop where
  F : Fixed A P n k s
  cx : s.cx = o.k
  dx : s.dx + d = o.at A + c
  si : s.si + d / 8 = A.blk + o.bm + c / 8
  L : At A P o c s
  st : Stored A P m o c s.m
theorem grp_ok {e : Bool} (H : Merge W A P ops m0 m o) (hl : if l then o.kind = 0 else o.kind = 1) (hc : c + 64 ≤ o.k) (c64 : c % 64 = 0) {s : St} (L : Loop A P ops.length k m o c (if e then 64 else 0) s) {c' : List (Ln Lab)}
    (g : ∀ u, u.r9 = s.r9 → Loop A P ops.length k m o (c + 64) (if e then 128 else 64) u → Run code W Q c' u) : Run code W Q (grpI l e ++ c') s := by
  obtain ⟨F, cx, dx, si, L, st⟩ := L
  have K := H.kept st (by omega); have M := H.mapE; have mt := M.top; have out := H.E.out H.fits; have top := H.E.outTop H.fits; have T := H.E.top; have ar := H.E.arena
  have rR := H.r; have rl : P.room ≤ P.arenaLen := by unfold Prog.room; omega
  have b : Bits (o.region P) c 64 (le s.m (s.si + if e then 8 else 0) 8) := bits_le (n := 8) (by omega) fun i hi => by
    rw [show s.si + (if e then 8 else 0) + i = A.blk + o.bm + (c / 8 + i) by cases e <;> simp only [Bool.false_eq_true, ite_true, ite_false] at * <;> omega]; exact M.byte H.E K (by omega)
  have ro := M.ro (s.si + if e then 8 else 0) 8 (by cases e <;> simp only [Bool.false_eq_true, ite_true, ite_false] at * <;> omega) (by cases e <;> simp only [Bool.false_eq_true, ite_true, ite_false] at * <;> omega)
  have mv := b.ones (Nat.le_refl 64); have p64 := pop_le (n := 64) (v := le s.m (s.si + if e then 8 else 0) 8); have ol := ones_le (f := o.region P) (n := c)
  have r12 := L.r12
  cases e <;> cases l
  · replace hl : o.kind = 1 := hl
    simp only [Bool.false_eq_true, ite_false, ite_true, Nat.add_zero] at dx si ro b g mv p64
    unfold grpI; simp only [Bool.false_eq_true, ite_false, ite_true, List.cons_append, List.nil_append, List.append_assoc]
    zr ro
    generalize le s.m (s.si) 8 = w at *
    z1; rw [kset8]
    refine pick_ok (l := false) (r := 0) (a := 1) (b := 2) (by decide) H hl (c := c) (by omega) (by exact ⟨L.r13, L.r12, L.r11, L.p⟩) (by exact st) b (Nat.le_refl _) (by exact rfl) (fun h => by cases h) fun zs hk hz hv => ?_
    dsimp only at hk hz hv ⊢
    zo (out.wr (a := s.dx) (w := 64) (by omega) (by omega) (by decide))
    z1; rw [ones_pop (by decide)]
    have st' : Stored A P m o (c + 64) (put s.m (s.dx) 64 (el 8 (zs.z 0))) := by
      rw [show s.dx = o.at A + c by omega]; exact st.more fun v e C x hx => hv v e C x hx (by omega)
    x1
    exact g _ rfl ⟨fixed F, cx, by dsimp only; omega, by dsimp only; omega, ⟨L.r13, by dsimp only; omega, fun k0 => by have := L.r11 k0; have := H.l k0; dsimp only; omega, fun k1 j hj => by dsimp only; rw [hz 16 (by decide)]; exact L.p k1 j hj⟩, st'⟩
  · replace hl : o.kind = 0 := hl
    simp only [Bool.false_eq_true, ite_false, ite_true, Nat.add_zero] at dx si ro b g mv p64
    unfold grpI; simp only [Bool.false_eq_true, ite_false, ite_true, List.cons_append, List.nil_append, List.append_assoc]
    zr ro
    generalize le s.m (s.si) 8 = w at *
    z1; z1; rw [kset8]
    refine pick_ok (l := true) (r := 0) (a := 1) (b := 2) (by decide) H hl (c := c) (by omega) (by exact ⟨L.r13, L.r12, L.r11, L.p⟩) (by exact st) b (Nat.le_refl _) (by exact rfl) (fun _ i hi => ?_) fun zs hk hz hv => ?_
    · exact not_bit hi
    dsimp only at hk hz hv ⊢
    zo (out.wr (a := s.dx) (w := 64) (by omega) (by omega) (by decide))
    z1; rw [ones_pop (by decide)]
    have st' : Stored A P m o (c + 64) (put s.m (s.dx) 64 (el 8 (zs.z 0))) := by
      rw [show s.dx = o.at A + c by omega]; exact st.more fun v e C x hx => hv v e C x hx (by omega)
    x1; x1; x1; x1
    exact g _ rfl ⟨fixed F, cx, by dsimp only; omega, by dsimp only; omega, ⟨L.r13, by dsimp only; omega, fun k0 => by have := L.r11 k0; have := H.l k0; dsimp only; omega, fun k1 j hj => by dsimp only; rw [hz 16 (by decide)]; exact L.p k1 j hj⟩, st'⟩
  · replace hl : o.kind = 1 := hl
    simp only [Bool.false_eq_true, ite_false, ite_true, Nat.add_zero] at dx si ro b g mv p64
    unfold grpI; simp only [Bool.false_eq_true, ite_false, ite_true, List.cons_append, List.nil_append, List.append_assoc]
    zr ro
    generalize le s.m (s.si + 8) 8 = w at *
    z1; rw [kset8]
    refine pick_ok (l := false) (r := 3) (a := 4) (b := 5) (by decide) H hl (c := c) (by omega) (by exact ⟨L.r13, L.r12, L.r11, L.p⟩) (by exact st) b (Nat.le_refl _) (by exact rfl) (fun h => by cases h) fun zs hk hz hv => ?_
    dsimp only at hk hz hv ⊢
    zo (out.wr (a := s.dx + 64) (w := 64) (by omega) (by omega) (by decide))
    z1; rw [ones_pop (by decide)]
    have st' : Stored A P m o (c + 64) (put s.m (s.dx + 64) 64 (el 8 (zs.z 3))) := by
      rw [show s.dx + 64 = o.at A + c by omega]; exact st.more fun v e C x hx => hv v e C x hx (by omega)
    x1
    exact g _ rfl ⟨fixed F, cx, by dsimp only; omega, by dsimp only; omega, ⟨L.r13, by dsimp only; omega, fun k0 => by have := L.r11 k0; have := H.l k0; dsimp only; omega, fun k1 j hj => by dsimp only; rw [hz 16 (by decide)]; exact L.p k1 j hj⟩, st'⟩
  · replace hl : o.kind = 0 := hl
    simp only [Bool.false_eq_true, ite_false, ite_true, Nat.add_zero] at dx si ro b g mv p64
    unfold grpI; simp only [Bool.false_eq_true, ite_false, ite_true, List.cons_append, List.nil_append, List.append_assoc]
    zr ro
    generalize le s.m (s.si + 8) 8 = w at *
    z1; z1; rw [kset8]
    refine pick_ok (l := true) (r := 3) (a := 4) (b := 5) (by decide) H hl (c := c) (by omega) (by exact ⟨L.r13, L.r12, L.r11, L.p⟩) (by exact st) b (Nat.le_refl _) (by exact rfl) (fun _ i hi => ?_) fun zs hk hz hv => ?_
    · exact not_bit hi
    dsimp only at hk hz hv ⊢
    zo (out.wr (a := s.dx + 64) (w := 64) (by omega) (by omega) (by decide))
    z1; rw [ones_pop (by decide)]
    have st' : Stored A P m o (c + 64) (put s.m (s.dx + 64) 64 (el 8 (zs.z 3))) := by
      rw [show s.dx + 64 = o.at A + c by omega]; exact st.more fun v e C x hx => hv v e C x hx (by omega)
    x1; x1; x1; x1
    exact g _ rfl ⟨fixed F, cx, by dsimp only; omega, by dsimp only; omega, ⟨L.r13, by dsimp only; omega, fun k0 => by have := L.r11 k0; have := H.l k0; dsimp only; omega, fun k1 j hj => by dsimp only; rw [hz 16 (by decide)]; exact L.p k1 j hj⟩, st'⟩

/-! ### The code -/
/-- What the end of a merge does with the bits. -/
def lastI (l : Bool) : List (Ln Lab) := (if l then [.i (.avx (.kandn 2 1 3))] else []) ++ (pickI l 0 1 2 ++ [.i (.avx (.stk ⟨.dx, none, 0, 0, .x1⟩ 3 0)), .i (.add .q .r12 .r12 (.r .ax))])
structure Names (l : Bool) (loop one tail check : Lab) : Prop where
  loop : code loop = grpI l false ++ (grpI l true ++ [.i (.add .q .si .si (.i 16)), .i (.avx2 (.subs .dx 18446744073709551488)), .i (.dec .q .r9), .jcc .ne loop, .jmp one])
  one : code one = .i (.avx2 (.bit .cx 6)) :: .jcc .ae tail :: (grpI l false ++ [.i (.add .q .si .si (.i 8)), .i (.add .q .dx .dx (.i 64)), .jmp tail])
  tail : code tail = .i (.lows .d .cx .cx 6) :: .jcc .e check :: (restI ++ (lastI l ++ [.jmp check]))
  check : code check = [.i (.ld 4 .ax ⟨.bx, none, 28, 0, .x1⟩), .i (.subs .r12 .r12 (.r .ax)), .i (.ld 4 .ax ⟨.bx, none, 12, 0, .x1⟩), .i (.cmp .q .r12 (.r .ax)), .jcc .ne .fail, .jmp .advance]
theorem vvnames : Names true .vvloop .vvone .vvtail .vvcheck := ⟨rfl, rfl, rfl, rfl⟩
theorem cvnames : Names false .cvloop .cvone .cvtail .cvcheck := ⟨rfl, rfl, rfl, rfl⟩
variable {loop one tail check : Lab}

/-! ### The end -/
/-- The step is refused if the right child has another number of values than the map has ones. -/
theorem check_ok (N : Names l loop one tail check) (H : Merge W A P ops m0 m o) (hk : k < ops.length) (R : Rec m0 (A.ops + 32 * k) o) (g : Did W Q A P ops.length k m o) (b : Fails W Q A P ops.length k m0 o)
    {s : St} (F : Fixed A P ops.length k s) (r12 : s.r12 = o.r + ones (o.region P) o.k) (st : Stored A P m o o.k s.m) : Run code W Q (code check) s := by
  have K := H.kept st (Nat.le_refl _); have bx := F.bx; have top := H.E.top; have ar := H.E.arena; have r := H.r
  have ol := ones_le (f := o.region P) (n := o.k)
  have d1 := H.E.fld K hk R.r (y := s.bx + 28) (by decide) (by omega); have d2 := H.E.fld K hk R.kr (y := s.bx + 12) (by decide) (by omega)
  unfold Prog.room at r
  rw [N.check]; xr d1.1; rw [d1.2]; x1; xr d2.1; rw [d2.2]; x1; xj h
  · refine b (fun f => ?_) _ (fixed F) K
    have q : ones (o.region P) o.k = o.kr := by
      have := f.2; rcases H.kd with kd | kd <;> rw [kd] at this
      · exact this.2.2.2
      · exact this.2.2
    omega
  · have f : o.Fine P := by
      refine ⟨H.fits, ?_⟩
      rcases H.kd with kd | kd <;> rw [kd]
      · exact ⟨H.map, H.l kd, H.r, by omega⟩
      · exact ⟨H.map, H.r, by omega⟩
    obtain ⟨v, hv, e⟩ := st
    exact .jmp (g f v hv _ (fixed F) e)
theorem mtail_ok (N : Names l loop one tail check) (H : Merge W A P ops m0 m o) (hl : if l then o.kind = 0 else o.kind = 1) (hk : k < ops.length) (R : Rec m0 (A.ops + 32 * k) o)
    (g : Did W Q A P ops.length k m o) (b : Fails W Q A P ops.length k m0 o) {s : St} (L : Loop A P ops.length k m o (o.k / 64 * 64) 0 s) : Run code W Q (code tail) s := by
  obtain ⟨F, cx, dx, si, L, st⟩ := L
  have out := H.E.out H.fits; have top := H.E.outTop H.fits; have K := H.kept st (by omega); have T := H.E.top; have ar := H.E.arena
  have rR := H.r; have rl : P.room ≤ P.arenaLen := by unfold Prog.room; omega
  have r12 := L.r12
  rw [N.tail]; x1; xj h
  · have e : o.k / 64 * 64 = o.k := by omega
    rw [e] at r12 st
    exact check_ok N H hk R g b (fixed F) r12 st
  · refine rest_ok H.E (c := o.k / 64 * 64) (n := o.k) (by exact K) H.mapE (by simpa using si) (by omega) (by dsimp only; omega) (by dsimp only; omega) fun a b' zs z cf l1 lt B k1 lo hz p => ?_
    dsimp only at B lo hz p ⊢
    rw [p]
    have O : Out W s.dx (s.cx % 64) := out.sub (by omega) (by omega)
    have mv := B.ones (Nat.le_refl _); have pl := pop_le (n := s.cx % 64) (v := a); have ol := ones_le (f := o.region P) (n := o.k / 64 * 64)
    have fin : ∀ (Z : BitVec 512) u, (∀ v, s.m = put m (o.at A) (o.k / 64 * 64) v → o.Clear P → ∀ j, j < s.cx % 64 → o.k / 64 * 64 + j < o.k → el 8 Z j = o.val P (inner A m) (o.k / 64 * 64 + j)) → Fixed A P ops.length k u →
        u.r12 = s.r12 + pop (s.cx % 64) a → u.m = putk s.m s.dx 64 (zs.k 3).getLsbD (el 8 Z) → Run code W Q (code check) u := fun Z u hv F e1 e2 => by
      refine check_ok N H hk R g b F ?_ ?_
      · rw [e1, r12, Nat.add_assoc, ← mv, show o.k / 64 * 64 + s.cx % 64 = o.k by omega]
      · rw [e2, putk_low lo (by omega) (fun _ _ => rfl), show s.dx = o.at A + o.k / 64 * 64 by omega]
        have := st.more (n := s.cx % 64) (g := el 8 Z) fun v e C x hx => hv v e C x hx (by omega)
        rw [show o.k / 64 * 64 + s.cx % 64 = o.k by omega] at this; exact this
    unfold lastI
    cases l
    · replace hl : o.kind = 1 := hl
      simp only [Bool.false_eq_true, ite_false, ite_true, List.cons_append, List.nil_append, List.append_assoc]
      refine pick_ok (l := false) (r := 0) (a := 1) (b := 2) (.inl rfl) H hl (c := o.k / 64 * 64) (by omega) (by exact ⟨L.r13, r12, L.r11, fun k1 j hj => by dsimp only; exact (congrArg (el 8 · j) (hz 16 (by decide))).trans (L.p k1 j hj)⟩)
        (by exact st) B (by omega) (by exact k1) (fun h => by cases h) fun zs' hk' hz' hv => ?_
      dsimp only at hk' hv ⊢
      have e3 : zs'.k 3 = zs.k 3 := congrFun hk' 3
      zo Out.low O (by rw [e3]; exact lo)
      x1
      exact .jmp (fin _ _ hv (fixed F) (by dsimp only) (by dsimp only; rw [e3]))
    · replace hl : o.kind = 0 := hl
      simp only [Bool.false_eq_true, ite_false, ite_true, List.cons_append, List.nil_append, List.append_assoc]
      z1
      refine pick_ok (l := true) (r := 0) (a := 1) (b := 2) (.inl rfl) H hl (c := o.k / 64 * 64) (by omega) (by exact ⟨L.r13, r12, L.r11, fun k1 j hj => by dsimp only; exact (congrArg (el 8 · j) (hz 16 (by decide))).trans (L.p k1 j hj)⟩)
        (by exact st) B (by omega) (by exact k1) (fun _ i hi => ?_) fun zs' hk' hz' hv => ?_
      · exact last_bit (by omega) ((lo i (by omega)).trans (decide_eq_true hi))
      dsimp only at hk' hv ⊢
      have e3 : zs'.k 3 = zs.k 3 := congrFun hk' 3
      zo Out.low O (by rw [e3]; exact lo)
      x1
      exact .jmp (fin _ _ hv (fixed F) (by dsimp only) (by dsimp only; rw [e3]))

/-! ### The loops -/
/-- The pointers catch up. -/
theorem Loop.up {d : Nat} {s u : St} (L : Loop A P ops.length k m o c d s) (F : Fixed A P ops.length k u) (cx : u.cx = s.cx) (dx : u.dx = s.dx + d) (si : u.si = s.si + d / 8) (r12 : u.r12 = s.r12) (r11 : u.r11 = s.r11)
    (z : u.zs.z 16 = s.zs.z 16) (hm : u.m = s.m) : Loop A P ops.length k m o c 0 u :=
  ⟨F, cx.trans L.cx, by rw [dx]; exact L.dx, by rw [si]; exact L.si, ⟨F.r13, r12.trans L.L.r12, fun k0 => r11.trans (L.L.r11 k0), fun k1 => by rw [z]; exact L.L.p k1⟩, by rw [hm]; exact L.st⟩
theorem one_ok (N : Names l loop one tail check) (H : Merge W A P ops m0 m o) (hl : if l then o.kind = 0 else o.kind = 1)
    (g : ∀ u, Loop A P ops.length k m o (o.k / 64 * 64) 0 u → Run code W Q (code tail) u) {s : St} (L : Loop A P ops.length k m o (o.k / 128 * 128) 0 s) : Run code W Q (code one) s := by
  have cx := L.cx; have top := H.E.outTop H.fits; have mt := H.mapE.top
  rw [N.one]; z1; xj h
  · rw [show o.k / 128 * 128 = o.k / 64 * 64 by omega] at L
    exact g _ (L.up (fixed L.F) rfl rfl rfl rfl rfl rfl rfl)
  · have c2 : o.k / 128 * 128 + 64 = o.k / 64 * 64 := by omega
    refine grp_ok (e := false) (k := k) H hl (c := o.k / 128 * 128) (by omega) (by omega) ?_ fun u _ L => ?_
    · exact L.up (fixed L.F) rfl rfl rfl rfl rfl rfl rfl
    simp only [Bool.false_eq_true, ite_false] at L
    rw [c2] at L
    have dx := L.dx; have si := L.si
    x1; x1
    exact .jmp (g _ (L.up (fixed L.F) rfl rfl rfl rfl rfl rfl rfl))
theorem loop_ok (N : Names l loop one tail check) (H : Merge W A P ops m0 m o) (hl : if l then o.kind = 0 else o.kind = 1)
    (g : ∀ u, Loop A P ops.length k m o (o.k / 128 * 128) 0 u → Run code W Q (code one) u) : ∀ (r : Nat) {c : Nat} {s : St}, s.r9 = r → 0 < r → c + 128 * r = o.k / 128 * 128 → Loop A P ops.length k m o c 0 s →
    Run code W Q (code loop) s := by
  intro r
  induction r with
  | zero => intro c s _ h; exact absurd h (Nat.lt_irrefl 0)
  | succ r ih =>
    intro c s hr _ hc L
    have top := H.E.outTop H.fits; have mt := H.mapE.top; have lt := H.lt
    rw [N.loop]
    refine grp_ok (e := false) H hl (by omega) (by omega) L fun u r1 L => ?_
    simp only [Bool.false_eq_true, ite_false] at L
    refine grp_ok (e := true) H hl (by omega) (by omega) L fun u r2 L => ?_
    simp only [ite_true] at L
    have dx := L.dx; have si := L.si
    x1; z1; x1
    have L' : ∀ v : St, Fixed A P ops.length k v → v.cx = u.cx → v.dx = u.dx + 128 → v.si = u.si + 16 → v.r12 = u.r12 → v.r11 = u.r11 → v.zs.z 16 = u.zs.z 16 → v.m = u.m → Loop A P ops.length k m o (c + 64 + 64) 0 v :=
      fun v F a b c d e f g => L.up F a b c d e f g
    xj h
    · exact ih (c := c + 64 + 64) (by dsimp only; omega) (by omega) (by omega) (L' _ (fixed L.F) rfl (by dsimp only; omega) rfl rfl rfl rfl rfl)
    · refine .jmp (g _ ?_)
      rw [show o.k / 128 * 128 = c + 64 + 64 by omega]; exact L' _ (fixed L.F) rfl (by dsimp only; omega) rfl rfl rfl rfl rfl

/-! ### The beginning -/
theorem merged_ok (N : Names l loop one tail check) (H : Merge W A P ops m0 m o) (hl : if l then o.kind = 0 else o.kind = 1) (hk : k < ops.length) (R : Rec m0 (A.ops + 32 * k) o)
    (g : Did W Q A P ops.length k m o) (b : Fails W Q A P ops.length k m0 o) {s : St} (L : Loop A P ops.length k m o 0 0 s) :
    (o.k / 128 = 0 → Run code W Q (code one) s) ∧ (0 < o.k / 128 → s.r9 = o.k / 128 → Run code W Q (code loop) s) := by
  have h1 : ∀ u, Loop A P ops.length k m o (o.k / 128 * 128) 0 u → Run code W Q (code one) u := fun u L => one_ok N H hl (fun u L => mtail_ok N H hl hk R g b L) L
  exact ⟨fun h => h1 s (by rw [h]; exact L), fun h e => loop_ok N H hl h1 _ rfl (by omega) (by omega) L⟩
theorem vv_ok (E : Env W A P ops m0) (K : Kept W m0 m) (hk : k < ops.length) (R : Rec m0 (A.ops + 32 * k) o) (fits : o.Fits P) (kd : o.kind = 0)
    (g : Did W Q A P ops.length k m o) (b : Fails W Q A P ops.length k m0 o) {s : St} (B : Begun A P ops.length k m o s) : Run code W Q (code .vv) s := by
  obtain ⟨F, dx, cx, si, r9, r14, hm⟩ := B
  have lt := R.lt; have top := E.top; have bx := F.bx; have r13 := F.r13; have r10 := F.r10; have ar := E.arena
  have fine : o.Fine P ↔ o.bm + (o.k + 7) / 8 ≤ P.blockLen ∧ o.l + o.k ≤ P.room ∧ o.r + o.k ≤ P.room ∧ ones (o.region P) o.k = o.kr := by
    unfold Op.Fine; rw [kd]; exact ⟨fun h => h.2, fun h => ⟨fits, h⟩⟩
  subst hm
  have d1 := E.fld K hk R.l (y := s.bx + 24) (by decide) (by omega); have d2 := E.fld K hk R.r (y := s.bx + 28) (by decide) (by omega)
  have rl : P.room ≤ P.arenaLen := by unfold Prog.room; omega
  uc; x1; z1; x1; x1; xj h
  · exact b (by rw [fine]; omega) _ (fixed F) K
  · x1; xr d1.1; rw [d1.2]; xr d2.1; rw [d2.2]
    x1; x1; xj h2
    · exact b (by rw [fine]; omega) _ (fixed F) K
    · x1; x1; xj h3
      · exact b (by rw [fine]; omega) _ (fixed F) K
      · have H : Merge W A P ops m0 s.m o := ⟨E, K, fits, .inl kd, by omega, by omega, fun _ => by omega, by omega⟩
        x1; z1
        have t0 : ∀ u : St, Fixed A P ops.length k u → u.dx = s.dx → u.si = s.si + s.r14 → u.cx = s.cx → u.r11 = o.l → u.r12 = o.r → u.m = s.m → Loop A P ops.length k s.m o 0 0 u :=
          fun u F e1 e2 e3 e5 e6 e7 => ⟨F, by omega, by omega, by omega, ⟨F.r13, by rw [e6, ones]; omega, fun _ => by rw [e5]; omega, fun k1 => by omega⟩, by rw [e7]; exact .zero⟩
        xj h4
        · refine (merged_ok vvnames H kd hk R g b ?_).1 (by omega); exact t0 _ (fixed F) rfl rfl rfl rfl rfl rfl
        · refine .jmp ((merged_ok vvnames H kd hk R g b ?_).2 (by omega) (by dsimp only; omega)); exact t0 _ (fixed F) rfl rfl rfl rfl rfl rfl
theorem cv_ok (E : Env W A P ops m0) (K : Kept W m0 m) (hk : k < ops.length) (R : Rec m0 (A.ops + 32 * k) o) (fits : o.Fits P) (kd : o.kind = 1)
    (g : Did W Q A P ops.length k m o) (b : Fails W Q A P ops.length k m0 o) {s : St} (B : Begun A P ops.length k m o s) : Run code W Q (code .cv) s := by
  obtain ⟨F, dx, cx, si, r9, r14, hm⟩ := B
  have lt := R.lt; have top := E.top; have bx := F.bx; have r13 := F.r13; have r10 := F.r10; have ar := E.arena
  have fine : o.Fine P ↔ o.bm + (o.k + 7) / 8 ≤ P.blockLen ∧ o.r + o.k ≤ P.room ∧ ones (o.region P) o.k = o.kr := by
    unfold Op.Fine; rw [kd]; exact ⟨fun h => h.2, fun h => ⟨fits, h⟩⟩
  subst hm
  have d1 := E.fld K hk R.r (y := s.bx + 28) (by decide) (by omega); have d2 := E.fld K hk R.p (y := s.bx + 3) (by decide) (by omega)
  have rl : P.room ≤ P.arenaLen := by unfold Prog.room; omega
  uc; x1; z1; x1; x1; xj h
  · exact b (by rw [fine]; omega) _ (fixed F) K
  · x1; xr d1.1; rw [d1.2]
    x1; x1; xj h2
    · exact b (by rw [fine]; omega) _ (fixed F) K
    · have H : Merge W A P ops m0 s.m o := ⟨E, K, fits, .inr kd, by omega, by omega, fun _ => by omega, by omega⟩
      xr d2.1; rw [d2.2]; z1; x1; z1
      have t0 : ∀ u : St, Fixed A P ops.length k u → u.dx = s.dx → u.si = s.si + s.r14 → u.cx = s.cx → (∀ j, j < 64 → el 8 (u.zs.z 16) j = BitVec.ofNat 8 o.p) → u.r12 = o.r → u.m = s.m → Loop A P ops.length k s.m o 0 0 u :=
        fun u F e1 e2 e3 e4 e6 e7 => ⟨F, by omega, by omega, by omega, ⟨F.r13, by rw [e6, ones]; omega, fun _ => by omega, fun _ => e4⟩, by rw [e7]; exact .zero⟩
      xj h4
      · refine (merged_ok cvnames H kd hk R g b ?_).1 (by omega); exact t0 _ (fixed F) rfl rfl rfl (fun _ h => bcast_ok h) rfl rfl
      · refine .jmp ((merged_ok cvnames H kd hk R g b ?_).2 (by omega) (by dsimp only; omega)); exact t0 _ (fixed F) rfl rfl rfl (fun _ h => bcast_ok h) rfl rfl
end Minlz.Huffman.AVX512
