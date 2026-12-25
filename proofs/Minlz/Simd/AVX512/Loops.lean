import Minlz.Simd.AVX512.Batches
import Minlz.Simd.AMD64.Entry
/-! The loops with AVX-512, whole: they find out themselves whether there is room. -/
namespace Minlz.Simd.AVX512
open Minlz.Asm Minlz.AMD64 Minlz.Simd.Run
set_option maxHeartbeats 1000000
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {L' : Run.Lens} {C n k0 : Nat} {m0 m1 : Nat → Byte} {f d : Bool} {e : Esc} {Q : St → Prop} {s : St}

/-! ### The constants -/
/-- Bytes of a number that is in all places. -/
theorem all4 {v : Nat} {i j : Nat} (hi : i < 16) (hj : j < 4) : el 8 (all 32 (BitVec.ofNat 32 v)) (4 * i + j) = (BitVec.ofNat 32 v).extractLsb' (8 * j) 8 := by
  rw [el8_all (by omega), show (4 * i + j) % 4 = j by omega]
theorem bytes_all {v : Nat} {b : BitVec 8} (h : ∀ j : Fin 4, (BitVec.ofNat 32 v).extractLsb' (8 * j.val) 8 = b) : ∀ i, i < 64 → el 8 (all 32 (BitVec.ofNat 32 v)) i = b := fun i hi => by
  rw [el8_all hi]; exact h ⟨i % 4, by omega⟩
/-- A byte of a number. -/
theorem ofNat_byte {n v j : Nat} (h : 8 * j + 8 ≤ n) : (BitVec.ofNat n v).extractLsb' (8 * j) 8 = byteOf v j := by
  apply BitVec.eq_of_getLsbD_eq; intro i hi
  simp only [BitVec.getLsbD_extractLsb', hi, decide_true, Bool.true_and, BitVec.getLsbD_ofNat, show 8 * j + i < n by omega, byteOf, show (256 : Nat) ^ j = 2 ^ (8 * j) by rw [Nat.pow_mul], Nat.testBit_div_two_pow]
  rw [Nat.add_comm]
/-- An element of four bytes of memory. -/
theorem el_vec32 {f : Nat → Byte} {i v : Nat} (hi : i < 16) (h : le f (4 * i) 4 = v) : el 32 (vec 64 f) i = BitVec.ofNat 32 v := by
  apply BitVec.eq_of_getLsbD_eq; intro j hj
  rw [el32_bit hi hj, el_vec (by omega), ite_eq_left (by omega), ← byte_le f (4 * i) (show j / 8 < 4 by omega), h, ← ofNat_byte (n := 32) (by omega)]
  simp only [BitVec.getLsbD_extractLsb', show j % 8 < 8 by omega, decide_true, Bool.true_and]
  congr 1; omega
theorem ones32 {x : BitVec 512} {i : Nat} (hi : i < 16) : el 32 (ternlog 255 x x x) i = BitVec.allOnes 32 := by
  apply BitVec.eq_of_getLsbD_eq; intro j hj
  rw [el, BitVec.getLsbD_extractLsb', ternlog, els_bit 1 _ (by decide) _ _ (by decide)]
  simp only [hj, show 32 * i + j < 1 * 512 by omega, decide_true, Bool.true_and, Nat.mod_one, Nat.div_one, BitVec.getLsbD_allOnes]
  cases x.getLsbD (32 * i + j) <;> decide
theorem const_ok {fl : Bool} {z : Fin 32 → BitVec 512} {a x : BitVec 512} {m : Nat → Byte} (T : Tabs W m0) (K : ∀ a w i, W.ro a w → i < w → m (a + i) = m0 (a + i))
    (h1 : z 1 = bin .xord 512 a a) (h2 : z 2 = ternlog 255 x x x) (h3 : z 3 = all 32 (BitVec.ofNat 32 16843009)) (h4 : z 4 = all 32 (BitVec.ofNat 32 33686018)) (h5 : z 5 = all 32 (BitVec.ofNat 32 522133279))
    (h6 : z 6 = all 32 (BitVec.ofNat 32 7)) (h7 : z 7 = all 32 (BitVec.ofNat 32 8)) (h8 : z 8 = all 32 (BitVec.ofNat 32 15)) (h9 : z 9 = vec 64 fun i => m (W.glob 3 + i))
    (h10 : z 10 = pick 32 (BitVec.ofNat 64 65280) (z 4) 0) (h11 : z 11 = all 32 (BitVec.ofNat 32 50462976)) (h12 : z 12 = all 128 (BitVec.ofNat 128 (le m (W.glob 2) 16)))
    (h14 : fl = true → z 14 = all 32 (BitVec.ofNat 32 32)) : Const fl z := by
  have a32 : ∀ {v i : Nat}, i < 16 → el 32 (all 32 (BitVec.ofNat 32 v)) i = BitVec.ofNat 32 v := fun hi => el_all (by decide) rfl hi
  refine ⟨?_, fun i hi => ?_, h3 ▸ bytes_all (by decide), h4 ▸ bytes_all (by decide), h5 ▸ bytes_all (by decide), fun i hi => by rw [h6, a32 hi]; rfl, fun i hi => by rw [h7, a32 hi]; rfl, fun i hi => by rw [h8, a32 hi]; rfl,
    fun i hi => ?_, fun i hi => ?_, fun j hj => ?_, fun j hj => ?_, fun h i hi => by rw [h14 h, a32 hi]; rfl⟩
  · rw [h1]; refine ext_el (w := 32) (n := 16) (by decide) rfl fun i hi => ?_
    rw [el_bin (w := 32) (n := 16) rfl rfl (by decide) hi]
    show el 32 a i ^^^ el 32 a i = _
    rw [BitVec.xor_self]; simp [el]
  · rw [h2]; exact ones32 hi
  · rw [h9]; refine el_vec32 hi ?_
    refine Eq.trans (le_congr fun j hj => ?_) (T.iotav i hi)
    rw [K _ _ _ T.iota (by omega), Nat.add_assoc]
  · have b := (by decide : ∀ i : Fin 16, (BitVec.ofNat 64 65280).getLsbD i.val = decide (8 ≤ i.val)) ⟨i, hi⟩
    rw [h10, pick, el_els (by decide) (by decide) hi, h4, a32 hi, b]
    by_cases h : 8 ≤ i
    · rw [ite_eq_left (decide_eq_true h), show i / 8 = 1 by omega]; rfl
    · rw [ite_eq_right (by simpa using h), show i / 8 = 0 by omega]; simp [el]
  · rw [h11, el8_all hj]; exact (by decide : ∀ j : Fin 4, (BitVec.ofNat 32 50462976).extractLsb' (8 * j.val) 8 = BitVec.ofNat 8 j.val) ⟨j % 4, by omega⟩
  · have e : el 8 (all 128 (BitVec.ofNat 128 (le m (W.glob 2) 16))) j = (el 128 (all 128 (BitVec.ofNat 128 (le m (W.glob 2) 16))) (j / 16)).extractLsb' (8 * (j % 16)) 8 := by
      rw [el_el (by omega), el]; congr 1; omega
    rw [h12, e, el_all (w := 128) (n := 4) (by decide) rfl (by omega), ofNat_byte (by omega), byte_le _ _ (by omega), K _ _ _ T.low (by omega), T.lowv _ (by omega)]

/-- The constants. -/
@[reducible] def constI (f : Bool) : L := [.i (.avx (.reg (.bin .xord 512) 1 1 1 0)), .i (.avx (.reg (.ternlog 255) 2 2 2 0)), .i (.mov .d .ax (.i 16843009)), .i (.avx (.bcast 4 3 .ax)),
  .i (.mov .d .ax (.i 33686018)), .i (.avx (.bcast 4 4 .ax)), .i (.mov .d .ax (.i 522133279)), .i (.avx (.bcast 4 5 .ax)), .i (.mov .d .ax (.i 7)), .i (.avx (.bcast 4 6 .ax)), .i (.mov .d .ax (.i 8)),
  .i (.avx (.bcast 4 7 .ax)), .i (.mov .d .ax (.i 15)), .i (.avx (.bcast 4 8 .ax)), .i (.avx (.ldg 64 9 3)), .i (.mov .d .ax (.i 65280)), .i (.avx (.kset 2 1 .ax)), .i (.avx (.reg (.movk true) 10 4 0 1)),
  .i (.mov .d .ax (.i 50462976)), .i (.avx (.bcast 4 11 .ax)), .i (.avx (.bcg 16 12 2))] ++ if f then [.i (.mov .d .ax (.i 32)), .i (.avx (.bcast 4 14 .ax))] else []
/-- What is kept of the registers, and where the last offset comes from. -/
@[reducible] def saveI (d : Bool) : L := [.i (.mov .q (.g 6) (.r .ax)), .i (.mov .q (.g 7) (.r .cx)), .i (.mov .q (.g 1) (.r .dx)), .i (.mov .q (.g 2) (.r .bx)), .i (.mov .q (.g 3) (.r .si)),
  .i (.mov .q (.g 4) (.r .di)), .i (.mov .q .f4 (.r .r8)), .i (.mov .q (.g 0) (.r .r11)), .i (.arg .ax (.p 6)), .i (.mov .q .cx (.r (.g 6))), .i (.mov .q .dx (.r (.g 7))), .i (.mov .q .bx (.r (.g 1))),
  .i (.arg .si (.p 8)), .i (.mov .q .di (.r .r10)), .i (.avx (.bcm 4 0 (a1 .si 16)))] ++ (if d then [.i (.mov .q .si (.r .r9))] else []) ++ [.i (.ld 8 .ax (a1 .ax 104)), .i (.mov .q (.g 5) (.r .ax))]
theorem code_start : ∀ f d e, code true f d e .start = .i (.cmp .q .dx (.r .r8)) :: .jcc .ae .none :: (saveI d ++ (constI (fla f d) ++ [.jmp .batch])) := by
  intro f d e; cases e <;> cases f <;> cases d <;> rfl
theorem code_none : ∀ f d e, code true f d e .none = [.i (.arg .ax (.p 7)), .i (.result (.r .ax)), .ret] := by
  intro f d e; cases e <;> cases f <;> cases d <;> rfl

theorem consts_ok {ρ fl : Bool} {c' : L} (T : Tabs W m0) (K : ∀ a w i, W.ro a w → i < w → s.m (a + i) = m0 (a + i))
    (k : ∀ a zs, Const fl zs.z → zs.z 0 = s.zs.z 0 → Asm.Run (code ρ f d e) W Q c' { s with ax := a, zs := zs }) : Asm.Run (code ρ f d e) W Q (constI fl ++ c') s := by
  cases fl <;> simp only [constI, Bool.false_eq_true, ite_true, ite_false, List.cons_append, List.nil_append]
  all_goals
    z1; z1
    iterate 6 (x1; z1)
    zl T.iota
    x1; z1; z1; x1; z1
    zl T.low
  · refine k _ _ (const_ok (a := s.zs.z 1) (x := s.zs.z 2) T K ?_ ?_ ?_ ?_ ?_ ?_ ?_ ?_ ?_ ?_ ?_ ?_ fun h => by cases h) ?_
    all_goals (regs [] <;> rfl)
  · x1; z1
    refine k _ _ (const_ok (a := s.zs.z 1) (x := s.zs.z 2) T K ?_ ?_ ?_ ?_ ?_ ?_ ?_ ?_ ?_ ?_ ?_ ?_ fun _ => ?_) ?_
    all_goals (regs [] <;> rfl)

/-! ### From the check to the batches -/
theorem Tabs.cut (E : Run.Env W m0 A L' C n k0) (h : Cut C m0 m1) (T : Tabs W m0) : Tabs W m1 :=
  ⟨T.toOffTab.cut E h, T.pat, fun r j a b => by rw [E.byte h (T.pat r a) b]; exact T.patv r j a b, T.low, fun j hj => by rw [E.byte h T.low hj]; exact T.lowv j hj,
    T.iota, fun i hi => (le_congr fun j hj => by rw [Nat.add_assoc]; exact E.byte h T.iota (by omega)).trans (T.iotav i hi)⟩

theorem start_ok (E : Run.Env W m0 A L' C n k0) (T : Tabs W m0) (arr : (if many e then 576 else 320) ≤ 8 * W.arr) (rep : le m0 (W.tlo + 16) 8 < W32) :
    AMD64.Starts (code true f d e) lab W A L' C n k0 f d (e != .no) m0 := by
  intro K m1 p u ⟨B, M, hk, hK, len, lit, raw, ne, R, em⟩
  show Asm.Run (code true f d e) W _ (code true f d e .start) u
  have T' := T.cut E M
  have H' := ({ A with tok := A.tok + k0 } : Adrs).has f d m1
  obtain ⟨t1, t2, t3⟩ := E.top; obtain ⟨t4, t5⟩ := E.record; have t6 := E.dst; have t7 := E.st; have t8 := E.apart; have t9 := E.sc; have t10 := E.dc
  obtain ⟨w1, w2, w3, w4, w5, w6⟩ := E.ends; have ln := E.len
  obtain ⟨c0, _⟩ := E.base; obtain ⟨_, _, _, _, _, z5⟩ := E.size
  obtain ⟨a0, a1, a3, a4, a6, a7, a8⟩ := E.args
  have rcd : AMD64.Rec W { A with tok := A.tok + k0 } m1 C k0 :=
    ⟨a6, ⟨by omega, by omega, by omega⟩, by omega, by omega, by omega, congrArg (· + k0) ((M.num (k := 0) (by decide)).trans c0)⟩
  have hl : p.last < W32 := by rw [B.start]; exact rep
  have hl0 := B.sound.last.2
  have hst : ∀ i, W.tlo ≤ i → i < W.thi → m1 i = m0 i := fun i _ _ => M i (by omega)
  have ld : le m1 (W.tlo + 16) 8 = p.last := by rw [B.start]; exact le_congr fun j hj => hst _ (by omega) (by omega)
  obtain ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt⟩ := R
  dsimp only at dx r8
  rw [code_start]
  x1; xj h
  · have z : K = k0 := by omega
    subst z
    rw [code_none]
    x1; rw [a7]; x1
    refine .ret ?_
    dsimp only
    refine B.final _ ?_
    rw [Nat.sub_self]
    refine ⟨fun _ _ _ => em ▸ rfl, ?_, ?_, em ▸ ld, fun out h => ?_⟩
    · rw [em]; show _ = p.len; rw [B.start]; exact le_congr fun j hj => hst _ (by omega) (by omega)
    · rw [em]; show _ = p.lit; rw [B.start]; exact le_congr fun j hj => hst _ (by omega) (by omega)
    · rw [em]; exact ⟨h, rfl⟩
  · have hr : (go ({ A with tok := A.tok + k0 }.chunk f d m1) 0 (K - k0) p).len + 64 ≤ W.hi - W.lo := by
      false_or_by_contra; rename_i x; have := B.none x; omega
    have E' := B.env hr
    have raw' : le u.m (C + 104) 8 = L'.raw := by rw [em]; exact (M.num (k := 104) (by decide)).trans z5
    have l4 : le u.m (W.tlo + 16) 4 = p.last := by
      rw [le_of (m := u.m) (w := 4) (v := le u.m (W.tlo + 16) 8) fun j hj => (byte_le _ _ (by omega)).symm, em, ld]; exact Nat.mod_eq_of_lt hl
    have key : ∀ v : St, v.m = u.m → v.rt = u.rt → v.bx = u.dx → v.f4 = u.r8 → v.g 0 = u.r11 → v.g 2 = u.bx → v.g 3 = u.si → v.g 4 = u.di → v.g 5 = L'.raw → v.cx = u.ax → v.dx = u.cx → v.di = u.r10 →
        (d = true → v.si = u.r9) → v.zs.z 0 = all 32 (BitVec.ofNat 32 p.last) → Asm.Run (code true f d e) W (fun t => Run.Final W (A.chunk f d m0) C n k0 m0 t.m t.rt) (constI (fla f d) ++ [.jmp .batch]) v := by
      intro v e0 e1 e2 e3 e4 e5 e6 e7 e8 e9 e10 e11 e12 e13
      refine consts_ok T' (fun a w i h h' => by rw [e0, em]) fun a zs Cz z0 => .jmp ?_
      have esc : (go ({ A with tok := A.tok + k0 }.chunk f d m1) 0 (K - k0) p).esc = p.esc ∨ e ≠ .no := by
        by_cases h : e = .no
        · have := ne (by rw [h]; rfl); have := (upto_le (c := A.chunk f d m0) hK).esc; have := (upto_le (c := A.chunk f d m0) hk).esc; exact .inl (by rw [B.esc', B.esc]; omega)
        · exact .inr h
      have hb : (go ({ A with tok := A.tok + k0 }.chunk f d m1) 0 (K - k0) p).bit ≤ 8 * L'.raw := by rw [B.bit']; omega
      refine batches_ok (ρ := true) (Q := fun t => Run.Final W (A.chunk f d m0) C n k0 m0 t.m t.rt) (nr := L'.raw) (N := K - k0) (m0 := m1) ⟨E', H', T', arr, fun _ => a8, rfl, rfl, hb, w5, fun a h h' => E.raw a 1 h (by dsimp only at h'; omega)⟩ (K - k0) 0 p _ (Nat.zero_add _) (by omega) B.sound.goods rfl
        B.sound.flat ⟨hl, hl0⟩ (fun h => esc.resolve_right (fun x => x h)) (fun h h' => by dsimp only; rw [e0, em]; exact B.sound.zero h h') (fun _ _ _ => by dsimp only; rw [e0, em])
        ⟨⟨by dsimp only; omega, by dsimp only; omega, e4.trans r11, e5.trans bx, e6.trans si, e7.trans di, e8, Cz, fun i hi => by dsimp only; rw [z0, e13]; exact el_all (by decide) rfl hi⟩, e9.trans ax, e10.trans cx, e11.trans r10, fun h => (e12 h).trans r9, e1.trans rt⟩
        fun y y1 y2 y3 y4 y5 y6 Ky o => ?_
      have bl := E'.bnd (E'.lit (A.lit + (go ({ A with tok := A.tok + k0 }.chunk f d m1) 0 (K - k0) p).lit) 1 (by dsimp only; omega) (by dsimp only; omega)) (by decide)
      have em' : v.m = m1 := e0.trans em
      dsimp only at o
      rw [em'] at o
      refine (end_ok (ρ := true) (f := f) (d := d) (e := e) (A := { A with tok := A.tok + k0 }) (N := K - k0) t7 t8 ⟨t1, t2⟩ (by omega) (by dsimp only; omega) (by dsimp only; omega) a8 a3 (fun _ => rcd) Ky o y1 y2 y3 y4 y5 y6).mono fun t h => ?_
      rw [h.2 rfl, Nat.add_sub_cancel' hk]; exact B.final _ h.1
    cases d <;> simp only [saveI, Bool.false_eq_true, ite_true, ite_false, List.cons_append, List.nil_append]
    all_goals
      iterate 8 x1
      x1; rw [a6]
      iterate 3 x1
      x1; rw [a8]
      x1
      refine Run.i ?_ ?_
      · zr_ok; nw; exact .inl (.inr (.inl ⟨by omega, by omega⟩))
      zr_next; nw; rw [l4]
    · xc (show _ from raw')
      x1
      exact key _ rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl (fun h => by cases h) rfl
    · x1
      xc (show _ from raw')
      x1
      exact key _ rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl (fun _ => rfl) rfl

/-- **The loops with AVX-512 run the operations that fit**, or none. Go code knows that the offset in `st` is less than 2^32: these loops read only that much of it. -/
theorem room_ok (E : Run.Env W m0 A L' C n k0) (T : Tabs W m0) (arr : (if many e then 576 else 320) ≤ 8 * W.arr) (rep : le m0 (W.tlo + 16) 8 < W32) (counted : num m0 C 224 = 15 → Counted (A.chunk f d m0) n (num m0 C))
    (zero : d = true → le m0 W.tlo 8 = 0 → m0 W.lo = 0) (hk : k0 < W64) (s : St) (hm : s.m = m0) : Asm.Run (code true f d e) W (fun t => Run.Final W (A.chunk f d m0) C n k0 m0 t.m t.rt) (code true f d e .entry) s :=
  AMD64.check_ok chk (start_ok E T arr rep) E T.toOffTab counted zero hk s hm
end Minlz.Simd.AVX512
