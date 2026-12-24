import Minlz.Huffman.AMD64.Merges
/-! The Huffman decoder on amd64: the loops of the two kinds of merges, and their ends. The code has a copy for each kind; `l` says whether the step has a left child. -/
namespace Minlz.Huffman.AMD64
open Minlz.Asm
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {P : Prog} {ops : List Op} {k : Nat} {m0 m : Nat → Byte} {Q : St → Prop} {o : Op} {c : Nat} {l : Bool}

/-! ### Up to 16 values -/
theorem pop32 {w : Nat} (h : w < 65536) : pop 32 w = pop 16 w := by have := pop_low (w := w); rwa [Nat.mod_eq_of_lt h] at this
/-- 16 values, in `x1`. The bits are in `ax`. -/
def halfI (l : Bool) : List (Ln Lab) := ixI .x0 28 4 ++ (.i (.ldz .x1 ⟨.r12, none, 0, 0, .x1⟩) :: .i (.avx2 (.bin .shuf 16 .x1 .x1 .x0)) ::
  if l then [.i (.avx2 (.bin .xor 16 .x0 .x0 (.v 9))), .i (.ldz .x2 ⟨.r11, none, 0, 0, .x1⟩), .i (.avx2 (.bin .shuf 16 .x2 .x2 .x0)), .i (.avx2 (.bin .or 16 .x1 .x1 .x2))]
  else [.i (.avx2 (.blend 16 .x1 .x0 .x1 .x3))])
theorem half_ok (T : Tab W m0) (H : Merge W A P ops m0 m o) (hl : if l then o.kind = 0 else o.kind = 1) (hc : c < o.k) {s : St} (r8 : s.r8 = W.glob 0) (r12 : s.r12 = rt A P o c)
    (r11 : o.kind = 0 → s.r11 = lf A P o c) (v9 : o.kind = 0 → ∀ j, j < 32 → s.v 9 j = 255) (x3 : o.kind = 1 → ∀ j, s.x3 j = BitVec.ofNat 8 o.p) (st : Stored A P m o c s.m) (lt : s.ax < 4294967296) {c' : List (Ln Lab)}
    (g : ∀ p q X Y Z z cf l1, (∀ v, s.m = put m (o.at A) c v → o.Clear P → ∀ n, n ≤ 16 → Bits (o.region P) c n s.ax → ∀ j, j < n → c + j < o.k → Y j = o.val P (inner A m) (c + j)) →
      Run code W Q c' { s with r10 := p, r14 := q, x0 := X, x1 := Y, x2 := Z, zf := z, cf := cf, lf := l1 }) : Run code W Q (halfI l ++ c') s := by
  have K := H.kept st (by omega); have rR := H.rdR hc
  rw [← r12] at rR
  unfold halfI; simp only [List.append_assoc, List.cons_append]
  refine ix_ok H.E T K r8 (.inl ⟨rfl, rfl, rfl, rfl⟩) lt fun p q X z cf l1 hX => ?_
  simp only [Nat.pow_zero, Nat.div_one] at hX
  dsimp only [St.setx]
  yo rR.1
  y1
  cases l
  · replace hl : o.kind = 1 := hl
    simp only [Bool.false_eq_true, ite_false, List.nil_append, List.cons_append]
    y1
    refine g _ _ _ _ _ _ _ _ fun v e C n hn B j hj hk => ?_
    have j16 : j < 16 := by omega
    have := from_one (X := X) (b := s.x3 j) (R := fun i => if i < 16 then s.m (s.r12 + i) else 0) (w := s.ax) (j := j) (by rw [hX j j16, Nat.mod_eq_of_lt j16])
    simp only [Nat.div_eq_of_lt j16, Nat.mod_eq_of_lt j16, Nat.zero_mul, Nat.zero_add] at this
    simp only [ite_eq_left j16]
    rw [this]
    exact H.value C B hn (fun i hi => by rw [ite_eq_left hi, r12, e]) (fun k0 => by omega) (fun k1 _ => x3 k1 j) hj hk
  · replace hl : o.kind = 0 := hl
    have rL := H.rdL hl hc; rw [← r11 hl] at rL
    simp only [ite_true, List.nil_append, List.cons_append]
    y1
    yo rL.1
    y1; y1
    refine g _ _ _ _ _ _ _ _ fun v e C n hn B j hj hk => ?_
    have j16 : j < 16 := by omega
    have := from_two (X := X) (Y := fun j => if j < 16 then Yf.op X (s.v 9) .xor j else 0) (R := fun i => if i < 16 then s.m (s.r12 + i) else 0) (L := fun i => if i < 16 then s.m (s.r11 + i) else 0) (w := s.ax) (j := j)
      (by rw [hX j j16, Nat.mod_eq_of_lt j16]) (by rw [ite_eq_left j16, Yf.op]; dsimp only; rw [v9 hl j (by omega)])
    simp only [Nat.div_eq_of_lt j16, Nat.mod_eq_of_lt j16, Nat.zero_mul, Nat.zero_add] at this
    rw [ite_eq_left j16, Yf.op]; dsimp only; rw [ite_eq_left j16, ite_eq_left j16, this]
    exact H.value C B hn (fun i hi => by rw [ite_eq_left hi, r12, e]) (fun k0 i hi => by rw [ite_eq_left hi, r11 k0, e]) (fun k1 => by omega) hj hk

/-! ### The code -/
/-- `r11` moves on by the number of values, as the count of the ones was taken off it. -/
def fwd (l : Bool) (n : Nat) : List (Ln Lab) := if l then [.i (.add .q .r11 .r11 (.i n))] else []
def back (l : Bool) : List (Ln Lab) := if l then [.i (.subs .r11 .r11 (.r .ax))] else []
structure Names (l : Bool) (loop one six tail two bits s8 s4 s2 done check : Lab) : Prop where
  loop : code loop = grp l 0 ++ (grp l 32 ++ (fwd l 64 ++ [.i (.add .q .si .si (.i 8)), .i (.add .q .dx .dx (.i 64)), .i (.dec .q .r9), .jcc .ne loop, .jmp one]))
  one : code one = .i (.avx2 (.bit .cx 5)) :: .jcc .ae six :: (grp l 0 ++ (fwd l 32 ++ [.i (.add .q .si .si (.i 4)), .i (.add .q .dx .dx (.i 32)), .jmp six]))
  six : code six = .i (.avx2 (.bit .cx 4)) :: .jcc .ae tail :: .i (.ld 2 .ax ⟨.si, none, 0, 0, .x1⟩) :: (halfI l ++ (.i (.avx2 (.sto 16 ⟨.dx, none, 0, 0, .x1⟩ .x1)) :: .i (.avx2 (.popc .ax .ax)) ::
    .i (.add .q .r12 .r12 (.r .ax)) :: (back l ++ (fwd l 16 ++ [.i (.add .q .si .si (.i 2)), .i (.add .q .dx .dx (.i 16)), .jmp tail]))))
  tail : Tail tail two bits check
  bits : code bits = .i (.avx2 (.bzl .ax .ax .cx)) :: (halfI l ++ stI .cx .x1 .x2 s8 done)
  st : Store code .cx .r10 .x1 s8 s4 s2 done
  done : code done = [.i (.avx2 (.popc .ax .ax)), .i (.add .q .r12 .r12 (.r .ax)), .jmp check]
  check : code check = [.i (.subs .r12 .r12 (.r .r13)), .i (.ld 4 .ax ⟨.bx, none, 28, 0, .x1⟩), .i (.subs .r12 .r12 (.r .ax)), .i (.ld 4 .ax ⟨.bx, none, 12, 0, .x1⟩), .i (.cmp .q .r12 (.r .ax)), .jcc .ne .fail, .jmp .advance]
theorem vvnames : Names true .vvloop .vvone .vv16 .vvtail .vvtwo .vvbits .vvst1lt8 .vvst1lt4 .vvst1lt2 .vvst1done .vvcheck := ⟨rfl, rfl, rfl, ⟨rfl, rfl⟩, rfl, ⟨rfl, rfl, rfl⟩, rfl, rfl⟩
theorem cvnames : Names false .cvloop .cvone .cv16 .cvtail .cvtwo .cvbits .cvst2lt8 .cvst2lt4 .cvst2lt2 .cvst2done .cvcheck := ⟨rfl, rfl, rfl, ⟨rfl, rfl⟩, rfl, ⟨rfl, rfl, rfl⟩, rfl, rfl⟩
variable {loop one six tail two bits s8 s4 s2 done check : Lab}

/-! ### The end -/
/-- The step is refused if the right child has another number of values than the map has ones. -/
theorem check_ok (N : Names l loop one six tail two bits s8 s4 s2 done check) (H : Merge W A P ops m0 m o) (hk : k < ops.length) (R : Rec m0 (A.ops + 32 * k) o) (g : Did W Q A P ops.length k m o) (b : Fails W Q A P ops.length k m0 o)
    {s : St} (F : Fixed W A P ops.length k s) (r12 : s.r12 = rt A P o o.k) (st : Stored A P m o o.k s.m) : Run code W Q (code check) s := by
  have K := H.kept st (Nat.le_refl _); have bx := F.bx; have r13 := F.r13; have top := H.E.top; have ar := H.E.arena; have r := H.r
  have ol := ones_le (f := o.region P) (n := o.k)
  have d1 := H.E.fld K hk R.r (y := s.bx + 28) (by decide) (by omega); have d2 := H.E.fld K hk R.kr (y := s.bx + 12) (by decide) (by omega)
  unfold rt at r12; unfold Prog.room at r
  rw [N.check]; x1; xr d1.1; rw [d1.2]; x1; xr d2.1; rw [d2.2]; x1; xj h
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
theorem mtail_ok (N : Names l loop one six tail two bits s8 s4 s2 done check) (T : Tab W m0) (H : Merge W A P ops m0 m o) (hl : if l then o.kind = 0 else o.kind = 1) (hk : k < ops.length) (R : Rec m0 (A.ops + 32 * k) o)
    (g : Did W Q A P ops.length k m o) (b : Fails W Q A P ops.length k m0 o) {r : Nat} {s : St} (L : Loop W A P ops.length k m o r (o.k / 16 * 16) 0 s) : Run code W Q (code tail) s := by
  obtain ⟨C, dx, si, r9, r12, r11, st⟩ := L
  have F := C.F; have out := H.E.out H.fits; have top := H.E.outTop H.fits; have K := H.kept st (by omega)
  refine tail_ok N.tail H.E K H.mapE (by simpa using si) rfl C.cx (fun h z cf l1 => ?_) fun a z cf l1 h0 ha hb => ?_
  · have e : o.k / 16 * 16 = o.k := by omega
    rw [e] at r12 st
    exact check_ok N H hk R g b (fixed F) r12 st
  · have lt : o.k % 16 < 16 := Nat.mod_lt _ (by decide)
    have c2 : o.k / 16 * 16 + o.k % 16 = o.k := by omega
    rw [N.bits]; y1
    rw [Nat.mod_eq_of_lt (show o.k % 16 < 256 by omega)]
    have hb := hb.low; have ha : a % 2 ^ (o.k % 16) < 65536 := Nat.lt_of_le_of_lt (Nat.mod_le ..) ha
    have p32 : pop 32 (a % 2 ^ (o.k % 16)) = pop (o.k % 16) (a % 2 ^ (o.k % 16)) := (pop32 ha).trans (pop_rest (Nat.mod_lt _ (Nat.two_pow_pos _)) (by omega))
    generalize a % 2 ^ (o.k % 16) = w at *
    refine half_ok T H hl (c := o.k / 16 * 16) (by omega) (by exact F.r8) (by exact r12) (fun k0 => by have := r11 k0; dsimp only; omega) (by exact C.v9) (by exact C.x3) (by exact st) (by dsimp only; omega) fun p q X Y Z z cf l1 hY => ?_
    dsimp only at hY ⊢
    refine store_ok (q := .r10) H.E T N.st (.inl ⟨rfl, rfl, .inr ⟨rfl, rfl⟩⟩) (by exact K) (by exact F.r8) ?_ (by dsimp only; omega) (by dsimp only [St.get]; omega) fun a2 b2 Y2 z2 cf2 l2 m' hm' => ?_
    · exact out.sub (by dsimp only; omega) (by dsimp only [St.get]; omega)
    · dsimp only [St.set, St.get, St.getx] at hm'
      rw [N.done]; y1; rw [p32]
      have mv := moves (a := A.arena + o.r) (l := 0) hb (Nat.le_refl _); have pi := pop_le (n := o.k % 16) (v := w)
      have rR := H.rdR (c := o.k / 16 * 16) (by omega)
      rw [c2] at mv
      x1
      refine .jmp (check_ok N H hk R g b (fixed F) ?_ ?_)
      · dsimp only; rw [r12]; exact mv.1.symm
      · dsimp only; rw [hm', show s.dx = o.at A + o.k / 16 * 16 by omega]
        have := st.more (n := o.k % 16) (g := Y) fun v e D x hx => hY v e D _ (by omega) hb x hx (by omega)
        rw [c2] at this; exact this

/-! ### The loops -/
theorem six_ok (N : Names l loop one six tail two bits s8 s4 s2 done check) (T : Tab W m0) (H : Merge W A P ops m0 m o) (hl : if l then o.kind = 0 else o.kind = 1)
    (g : ∀ r u, Loop W A P ops.length k m o r (o.k / 16 * 16) 0 u → Run code W Q (code tail) u) {r : Nat} {s : St} (L : Loop W A P ops.length k m o r (o.k / 32 * 32) 0 s) : Run code W Q (code six) s := by
  obtain ⟨C, dx, si, r9, r12, r11, st⟩ := L
  have F := C.F; have cx := C.cx; have out := H.E.out H.fits; have top := H.E.outTop H.fits; have K := H.kept st (by omega); have M := H.mapE; have mt := M.top
  rw [N.six]; y1; xj h
  · have e : o.k / 32 * 32 = o.k / 16 * 16 := by omega
    rw [e] at dx si r12 r11 st
    exact g r _ ⟨const C, dx, si, r9, r12, r11, st⟩
  · have c2 : o.k / 32 * 32 + 16 = o.k / 16 * 16 := by omega
    have b : Bits (o.region P) (o.k / 32 * 32) 16 (le s.m s.si 2) := bits_le (n := 2) (by omega) fun i hi => by rw [show s.si = A.blk + o.bm + o.k / 32 * 32 / 8 by omega, Nat.add_assoc]; exact M.byte H.E K (by omega)
    have lt : le s.m s.si 2 < 65536 := le_lt s.m s.si 2
    xr (M.ro s.si 2 (by omega) (by omega))
    generalize le s.m s.si 2 = w at *
    refine half_ok T H hl (c := o.k / 32 * 32) (by omega) (by exact F.r8) (by exact r12) (fun k0 => by have := r11 k0; dsimp only; omega) (by exact C.v9) (by exact C.x3) (by exact st) (by dsimp only; omega) fun p q X Y Z z cf l1 hY => ?_
    dsimp only at hY ⊢
    yo (out.wr (a := s.dx) (w := 16) (by omega) (by omega) (by decide))
    y1
    have p32 : pop 32 w = pop 16 w := pop32 lt
    rw [p32]
    have mv := moves (a := A.arena + o.r) (l := A.arena + o.l) b (Nat.le_refl 16); have pi := pop_le (n := 16) (v := w)
    have rR := H.rdR (c := o.k / 32 * 32) (by omega)
    have st' : Stored A P m o (o.k / 32 * 32 + 16) (put s.m s.dx 16 Y) := by
      rw [show s.dx = o.at A + o.k / 32 * 32 by omega]; exact st.more fun v e D x hx => hY v e D _ (Nat.le_refl 16) b x hx (by omega)
    rw [c2] at mv st'
    x1
    cases l
    · replace hl : o.kind = 1 := hl
      simp only [back, fwd, Bool.false_eq_true, ite_false, List.nil_append]
      x1; x1
      exact .jmp (g r _ ⟨const C, by dsimp only; omega, by dsimp only; omega, r9, by dsimp only; rw [r12]; exact mv.1.symm, fun k0 => by omega, st'⟩)
    · replace hl : o.kind = 0 := hl
      have rl := r11 hl; have rL := H.rdL (c := o.k / 32 * 32) hl (by omega)
      have mv2 : lf A P o (o.k / 16 * 16) + pop 16 w = lf A P o (o.k / 32 * 32) + 16 := mv.2
      simp only [back, fwd, ite_true, List.nil_append, List.cons_append]
      x1; x1; x1; x1
      exact .jmp (g r _ ⟨const C, by dsimp only; omega, by dsimp only; omega, r9, by dsimp only; rw [r12]; exact mv.1.symm, fun k0 => by dsimp only; omega, st'⟩)
/-- The pointers catch up. -/
theorem Loop.up {r d n : Nat} {s u : St} (L : Loop W A P ops.length k m o r c d s) (C : Const W A P ops.length k o u) (dx : u.dx = s.dx + d) (si : u.si = s.si + d / 8) (h9 : u.r9 = n) (r12 : u.r12 = s.r12)
    (r11 : o.kind = 0 → u.r11 = (s.r11 + d) % 18446744073709551616) (hm : u.m = s.m) : Loop W A P ops.length k m o n c 0 u :=
  ⟨C, by rw [dx]; exact L.dx, by rw [si]; exact L.si, h9, r12.trans L.r12, fun k0 => by have := L.r11 k0; have := r11 k0; omega, by rw [hm]; exact L.st⟩
theorem one_ok (N : Names l loop one six tail two bits s8 s4 s2 done check) (T : Tab W m0) (H : Merge W A P ops m0 m o) (hl : if l then o.kind = 0 else o.kind = 1)
    (g : ∀ r u, Loop W A P ops.length k m o r (o.k / 32 * 32) 0 u → Run code W Q (code six) u) {r : Nat} {s : St} (L : Loop W A P ops.length k m o r (o.k / 64 * 64) 0 s) : Run code W Q (code one) s := by
  have cx := L.C.cx; have top := H.E.outTop H.fits; have mt := H.mapE.top
  rw [N.one]; y1; xj h
  · rw [show o.k / 64 * 64 = o.k / 32 * 32 by omega] at L
    exact g r _ (L.up (const L.C) rfl rfl L.r9 rfl (fun k0 => by have := L.r11 k0; dsimp only; omega) rfl)
  · have c2 : o.k / 64 * 64 + 32 = o.k / 32 * 32 := by omega
    refine grp_ok (k := k) T H hl (c := o.k / 64 * 64) (r := r) (d := 0) (by omega) (by omega) (.inl rfl) ?_ fun u L => ?_
    · exact L.up (const L.C) rfl rfl L.r9 rfl (fun k0 => by have := L.r11 k0; dsimp only; omega) rfl
    rw [c2] at L
    have dx := L.dx; have si := L.si
    cases l
    · replace hl : o.kind = 1 := hl
      simp only [fwd, Bool.false_eq_true, ite_false, List.nil_append]
      x1; x1
      exact .jmp (g r _ (L.up (const L.C) rfl rfl L.r9 rfl (fun k0 => by omega) rfl))
    · simp only [fwd, ite_true, List.nil_append, List.cons_append]
      x1; x1; x1
      exact .jmp (g r _ (L.up (const L.C) rfl rfl L.r9 rfl (fun k0 => rfl) rfl))
theorem loop_ok (N : Names l loop one six tail two bits s8 s4 s2 done check) (T : Tab W m0) (H : Merge W A P ops m0 m o) (hl : if l then o.kind = 0 else o.kind = 1)
    (g : ∀ r u, Loop W A P ops.length k m o r (o.k / 64 * 64) 0 u → Run code W Q (code one) u) : ∀ (r : Nat) {c : Nat} {s : St}, 0 < r → c + 64 * r = o.k / 64 * 64 → c % 16 = 0 → Loop W A P ops.length k m o r c 0 s →
    Run code W Q (code loop) s := by
  intro r
  induction r with
  | zero => intro c s h; exact absurd h (Nat.lt_irrefl 0)
  | succ r ih =>
    intro c s _ hc c16 L
    have top := H.E.outTop H.fits; have mt := H.mapE.top; have lt := H.lt
    rw [N.loop]
    refine grp_ok T H hl (d := 0) (by omega) c16 (.inl rfl) L fun u L => ?_
    refine grp_ok T H hl (d := 32) (by omega) (by omega) (.inr rfl) L fun u L => ?_
    have dx := L.dx; have si := L.si; have r9 := L.r9
    have next : ∀ v : St, Loop W A P ops.length k m o r (c + 32 + 32) 0 v → (r = 0 → Run code W Q (code one) v) ∧ (0 < r → Run code W Q (code loop) v) := fun v L =>
      ⟨fun h => g r _ (by rw [show o.k / 64 * 64 = c + 32 + 32 by omega]; exact L), fun h => ih h (by omega) (by omega) L⟩
    cases l
    · replace hl : o.kind = 1 := hl
      simp only [fwd, Bool.false_eq_true, ite_false, List.nil_append]
      x1; x1; x1; xj h
      · refine (next _ ?_).2 (by omega); exact L.up (const L.C) rfl rfl (by dsimp only; omega) rfl (fun k0 => by omega) rfl
      · refine .jmp ((next _ ?_).1 (by omega)); exact L.up (const L.C) rfl rfl (by dsimp only; omega) rfl (fun k0 => by omega) rfl
    · simp only [fwd, ite_true, List.nil_append, List.cons_append]
      x1; x1; x1; x1; xj h
      · refine (next _ ?_).2 (by omega); exact L.up (const L.C) rfl rfl (by dsimp only; omega) rfl (fun k0 => rfl) rfl
      · refine .jmp ((next _ ?_).1 (by omega)); exact L.up (const L.C) rfl rfl (by dsimp only; omega) rfl (fun k0 => rfl) rfl

/-! ### The beginning -/
theorem merged_ok (N : Names l loop one six tail two bits s8 s4 s2 done check) (T : Tab W m0) (H : Merge W A P ops m0 m o) (hl : if l then o.kind = 0 else o.kind = 1) (hk : k < ops.length) (R : Rec m0 (A.ops + 32 * k) o)
    (g : Did W Q A P ops.length k m o) (b : Fails W Q A P ops.length k m0 o) {r : Nat} {s : St} (L : Loop W A P ops.length k m o r 0 0 s) :
    (o.k / 64 = 0 → Run code W Q (code one) s) ∧ (0 < o.k / 64 → r = o.k / 64 → Run code W Q (code loop) s) := by
  have h1 : ∀ r u, Loop W A P ops.length k m o r (o.k / 64 * 64) 0 u → Run code W Q (code one) u := fun r u L => one_ok N T H hl (fun r u L => six_ok N T H hl (fun r u L => mtail_ok N T H hl hk R g b L) L) L
  exact ⟨fun h => h1 r s (by rw [h]; exact L), fun h e => loop_ok N T H hl h1 r (by omega) (by omega) rfl L⟩
theorem vv_ok (E : Env W A P ops m0) (T : Tab W m0) (K : Kept W m0 m) (hk : k < ops.length) (R : Rec m0 (A.ops + 32 * k) o) (fits : o.Fits P) (kd : o.kind = 0)
    (g : Did W Q A P ops.length k m o) (b : Fails W Q A P ops.length k m0 o) {s : St} (B : Begun W A P ops.length k m o s) : Run code W Q (code .vv) s := by
  obtain ⟨F, dx, cx, si, r9, r14, hm⟩ := B
  have lt := R.lt; have top := E.top; have bx := F.bx; have r13 := F.r13; have f1 := F.f1; have ar := E.arena
  have fine : o.Fine P ↔ o.bm + (o.k + 7) / 8 ≤ P.blockLen ∧ o.l + o.k ≤ P.room ∧ o.r + o.k ≤ P.room ∧ ones (o.region P) o.k = o.kr := by
    unfold Op.Fine; rw [kd]; exact ⟨fun h => h.2, fun h => ⟨fits, h⟩⟩
  subst hm
  have d1 := E.fld K hk R.l (y := s.bx + 24) (by decide) (by omega); have d2 := E.fld K hk R.r (y := s.bx + 28) (by decide) (by omega)
  have rl : P.room ≤ P.arenaLen := by unfold Prog.room; omega
  uc; x1; y1; x1; x1; xj h
  · exact b (by rw [fine]; omega) _ (fixed F) K
  · x1; xr d1.1; rw [d1.2]; xr d2.1; rw [d2.2]
    x1; x1; xj h2
    · exact b (by rw [fine]; omega) _ (fixed F) K
    · x1; x1; xj h3
      · exact b (by rw [fine]; omega) _ (fixed F) K
      · have H : Merge W A P ops m0 s.m o := ⟨E, K, fits, .inl kd, by omega, by omega, fun _ => by omega, by omega⟩
        y1; x1; x1; x1; y1
        have t0 : ∀ u : St, Fixed W A P ops.length k u → u.dx = s.dx → u.si = s.si + s.r14 → u.cx = s.cx → (∀ j, j < 32 → u.v 9 j = 255) → u.r11 = o.l + s.r13 → u.r12 = o.r + s.r13 → u.m = s.m → u.r9 = s.cx / 64 → Loop W A P ops.length k s.m o (s.cx / 64) 0 0 u :=
          fun u F e1 e2 e3 e4 e5 e6 e7 e8 => ⟨⟨F, by omega, fun _ => e4, fun k1 => by omega⟩, by omega, by omega, e8, by rw [e6, rt, ones]; omega, fun _ => by rw [e5, lf]; omega, by rw [e7]; exact .zero⟩
        xj h4
        · refine (merged_ok (r := s.cx / 64) vvnames T H kd hk R g b ?_).1 (by omega); exact t0 _ (fixed F) rfl rfl rfl (fun j hj => by simp [Yf.op, hj]) rfl rfl rfl rfl
        · refine .jmp ((merged_ok (r := s.cx / 64) vvnames T H kd hk R g b ?_).2 (by omega) (by omega)); exact t0 _ (fixed F) rfl rfl rfl (fun j hj => by simp [Yf.op, hj]) rfl rfl rfl rfl
theorem cv_ok (E : Env W A P ops m0) (T : Tab W m0) (K : Kept W m0 m) (hk : k < ops.length) (R : Rec m0 (A.ops + 32 * k) o) (fits : o.Fits P) (kd : o.kind = 1)
    (g : Did W Q A P ops.length k m o) (b : Fails W Q A P ops.length k m0 o) {s : St} (B : Begun W A P ops.length k m o s) : Run code W Q (code .cv) s := by
  obtain ⟨F, dx, cx, si, r9, r14, hm⟩ := B
  have lt := R.lt; have top := E.top; have bx := F.bx; have r13 := F.r13; have f1 := F.f1; have ar := E.arena
  have fine : o.Fine P ↔ o.bm + (o.k + 7) / 8 ≤ P.blockLen ∧ o.r + o.k ≤ P.room ∧ ones (o.region P) o.k = o.kr := by
    unfold Op.Fine; rw [kd]; exact ⟨fun h => h.2, fun h => ⟨fits, h⟩⟩
  subst hm
  have d1 := E.fld K hk R.r (y := s.bx + 28) (by decide) (by omega); have d2 := E.fld K hk R.p (y := s.bx + 3) (by decide) (by omega)
  have rl : P.room ≤ P.arenaLen := by unfold Prog.room; omega
  uc; x1; y1; x1; x1; xj h
  · exact b (by rw [fine]; omega) _ (fixed F) K
  · x1; xr d1.1; rw [d1.2]
    x1; x1; xj h2
    · exact b (by rw [fine]; omega) _ (fixed F) K
    · have H : Merge W A P ops m0 s.m o := ⟨E, K, fits, .inr kd, by omega, by omega, fun _ => by omega, by omega⟩
      xr d2.1; rw [d2.2]; x1; x1; x1; x1; y1
      have t0 : ∀ u : St, Fixed W A P ops.length k u → u.dx = s.dx → u.si = s.si + s.r14 → u.cx = s.cx → (∀ j, u.x3 j = byteOf o.p 0) → u.r12 = o.r + s.r13 → u.m = s.m → u.r9 = s.cx / 64 → Loop W A P ops.length k s.m o (s.cx / 64) 0 0 u :=
        fun u F e1 e2 e3 e4 e6 e7 e8 => ⟨⟨F, by omega, fun _ => by omega, fun _ j => by rw [e4]; simp [byteOf]⟩, by omega, by omega, e8, by rw [e6, rt, ones]; omega, fun _ => by omega, by rw [e7]; exact .zero⟩
      xj h4
      · refine (merged_ok (r := s.cx / 64) cvnames T H kd hk R g b ?_).1 (by omega); exact t0 _ (fixed F) rfl rfl rfl (fun _ => rfl) rfl rfl rfl
      · refine .jmp ((merged_ok (r := s.cx / 64) cvnames T H kd hk R g b ?_).2 (by omega) (by omega)); exact t0 _ (fixed F) rfl rfl rfl (fun _ => rfl) rfl rfl rfl
end Minlz.Huffman.AMD64
