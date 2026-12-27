import Minlz.Huffman.AVX512.NatPack
/-! The Huffman encoder with AVX-512: `packAsm`. It packs whole blocks of 512 codes and then of 128 vertically, and the others one after the other. -/
namespace Minlz.Huffman.AVX512.Pack
open Minlz.Asm Packs
open _root_.Minlz.AMD64 (el)
set_option linter.unusedSimpArgs false
variable {W : World} {Q : St → Prop} {c' : List (Ln Lab)} {m0 : Nat → Byte} {D S n d a b base : Nat}
/-- What it is given: `n` ranks, `a` for blocks of 512, `b` for blocks of 128. -/
structure In (W : World) (m0 : Nat → Byte) (D S n a b d base : Nat) : Prop where
  arg : W.args 0 = D ∧ W.args 1 = S ∧ W.args 2 = n ∧ W.args 3 = a ∧ W.args 4 = b ∧ W.args 5 % 256 = d ∧ W.args 5 / 256 % 256 = base
  ranks : Ranks W m0 D S n d base
  tabs : Tabs W m0 D ((n * d + 7) / 8)
  parts : Parts n a b d

/-! ### The masks -/
def masksI : Nat → List (Bool × Nat) → List (Ln Lab)
  | _, [] => []
  | r, q :: l => .i (.avx (.bcgo 4 (rg r) 0 (4 * maskAt q))) :: masksI (r + 1) l
theorem mask_at : ∀ l k, k < 8 → ∀ i, i < 4 → tabAt 0 (4 * maskAt (l, k) + i) = maskByte l k ∧ 4 * maskAt (l, k) + 4 ≤ 64 := by decide
theorem masks_ok (R : ∀ i w, i + w ≤ 64 → W.ro (W.glob 0 + i) w) : ∀ {l : List (Bool × Nat)} {r : Nat} {s : St}, (∀ i, i < 64 → s.m (W.glob 0 + i) = tabAt 0 i) → 0 < r → r + l.length ≤ 32 → (∀ q ∈ l, q.2 < 8) →
    (∀ y, y.k = s.zs.k → (∀ x, x < r → y.z (rg x) = s.zs.z (rg x)) → (∀ i (h : i < l.length) j, j < 64 → el 8 (y.z (rg (r + i))) j = maskByte l[i].1 l[i].2) → Run code W Q c' { s with zs := y }) → Run code W Q (masksI r l ++ c') s
  | [], r, s, _, _, _, _, g => g s.zs rfl (fun _ _ => rfl) fun i h => absurd h (Nat.not_lt_zero _)
  | q :: l, r, s, V, r0, le, lt, g => by
    rw [List.length_cons] at le
    have k8 := lt q (List.mem_cons_self ..)
    refine .i (.inr (.inr (R _ 4 (mask_at q.1 q.2 k8 0 (by decide)).2))) ?_
    refine masks_ok R (r := r + 1) V (by omega) (by omega) (fun q h => lt q (List.mem_cons_of_mem _ h)) fun y hk h1 h2 => ?_
    refine g y hk (fun x hx => (h1 x (by omega)).trans (setz_ne (rg_ne (by omega) (by omega) (by omega)))) fun i h j hj => ?_
    cases i with
    | zero =>
      rw [Nat.add_zero, h1 r (by omega)]
      refine (congrArg (fun v => el 8 v j) setz_same).trans ?_
      refine (all4 hj).trans ?_
      have M := mask_at q.1 q.2 k8 (j % 4) (by omega)
      have k : maskAt q = maskAt (q.1, q.2) := rfl
      have := M.2
      rw [Nat.add_assoc]; exact (V _ (by omega)).trans M.1
    | succ i => rw [show r + (i + 1) = r + 1 + i by omega]; exact h2 i (by rw [List.length_cons] at h; omega) j hj

/-! ### All of it -/
def lab0 : Nat → Lab | 2 => .packd2 | 3 => .packd3 | 4 => .packd4 | 5 => .packd5 | 6 => .packd6 | 7 => .packd7 | _ => .packd8
theorem lab_ok (h2 : 2 ≤ d) (h7 : d ≤ 7) : code (lab0 d) = .i (.mov .q .di (.r .bx)) :: .i (.avx2 (.orz .di .si)) :: .jcc .e (nl d).1 :: (masksI 1 (msks d) ++ [.i (.avx2 (.shr .bx 9)), .jcc .e (lab512 d).2, .jmp (lab512 d).1]) ∧
    code (lab512 d).2 = [.i (.avx2 (.shr .si 7)), .jcc .e (lab128 d).2, .jmp (lab128 d).1] ∧ code (lab128 d).2 = [.jmp (nl d).1] := by
  obtain rfl | rfl | rfl | rfl | rfl | rfl : d = 2 ∨ d = 3 ∨ d = 4 ∨ d = 5 ∨ d = 6 ∨ d = 7 := by omega
  all_goals exact ⟨rfl, rfl, rfl⟩
theorem msks_ok : ∀ d, d < 8 → 1 + (msks d).length ≤ 32 ∧ ∀ q ∈ msks d, q.2 < 8 := by decide
theorem pack_ok (I : In W m0 D S n a b d base) {s : St} (hs : s.m = m0) : Run code W (fun t => Left m0 t.m D S n a b d base) (code .entry) s := by
  obtain ⟨⟨a0, a1, a2, a3, a4, a5, a6⟩, I, T, P⟩ := I
  have hd := I.hd; have top := I.top; have bs := I.bs; have hab := P.2.2.1; have ha := P.1; have hb := P.2.1
  have a5' : W.args 5 / 256 ^ 0 % 256 = d := by rw [Nat.pow_zero, Nat.div_one]; exact a5
  have a6' : W.args 5 / 256 ^ 1 % 256 = base := by rw [Nat.pow_one]; exact a6
  have go : ∀ u : St, u.ax = D → u.cx = S → u.dx = n - a - b → u.bx = a → u.si = b → Neg base u.zs.z → u.m = m0 → Run code W (fun t => Left m0 t.m D S n a b d base) (code (lab0 d)) u := fun u ax cx dx bx si z0 hm => by
    have fin : ∀ {u : St} {m : Nat → Byte}, Left m0 m D S n a b d base → u.m = m → Run code W (fun t => Left m0 t.m D S n a b d base) (code .packdone) u := fun h e => .i trivial (.ret (by subst e; exact h))
    by_cases d8 : d = 8
    · obtain ⟨rfl, rfl⟩ := P.2.2.2 d8
      rw [show lab0 d = (nl d).1 by subst d8; rfl]
      exact nat_ok I T (fun v E => fin (.none I E) rfl) ax cx (by omega) z0 hm
    · have h7 : d ≤ 7 := by omega
      obtain ⟨c0, c1, c2⟩ := lab_ok hd.1 h7
      obtain ⟨m1, m2⟩ := msks_ok d (by omega)
      rw [c0]
      refine .i trivial (.i trivial ?_)
      dsimp only [next, Y.next, St.set, St.get, St.src, St.fl, Sz.opd]
      refine Run.br _ rfl (fun c => ?_) fun c => ?_
      · have c := of_decide_eq_true c
        have e : a = 0 ∧ b = 0 := by rw [bx, si] at c; exact Nat.or_eq_zero_iff.1 c
        obtain ⟨rfl, rfl⟩ := e
        exact nat_ok I T (fun v E => fin (.none I E) rfl) ax cx (by omega) z0 hm
      refine masks_ok (T.ro 0 (by decide)) (fun i hi => (congrFun hm _).trans (T.val 0 (by decide) i hi)) (by decide) m1 m2 fun y _ y0 y1 => ?_
      have K : ∀ v : St, v.zs = y → Const d base v := fun v e => by
        refine ⟨fun j hj => ?_, fun r h0 hr j hj => ?_⟩
        · rw [e]; exact (congrArg (fun v => el 8 v j) (y0 0 (by decide))).trans (z0 j hj)
        · have lt : r - 1 < (msks d).length := by unfold fst at hr; omega
          rw [e, show r = 1 + (r - 1) by omega, y1 (r - 1) lt j hj, mk, show 1 + (r - 1) - 1 = r - 1 by omega, List.getD_eq_getElem?_getD, List.getElem?_eq_getElem lt, Option.getD_some]
      refine all_ok I P h7 const_ok (l3 := (lab128 d).2) (code512 hd.1 h7) c1 (code128 hd.1 h7) (makes_ok I (.inr rfl) h7 (by omega) (by omega))
        (fun m H => makes_ok (I.more (m := m) (p := a) (by omega) (by omega) H) (.inl rfl) h7 (by omega) (by omega)) dx (fun m u I2 H ax cx dx K hm _ g => ?_) ax cx bx si (K _ rfl) hm
      rw [c2]
      have z1 := split8 (d := d) (p := a) (n := n) (by omega) (by omega)
      have z2 := split8 (d := d) (p := b) (n := n - a) (by omega) (by omega)
      refine .jmp (nat_ok I2 (L := ((n - a - b) * d + 7) / 8) ⟨T.ro, fun t ht i hi => ?_, fun t ht => ?_⟩ (fun v E => fin (g v E) rfl) ax cx dx K.1 hm)
      · have := T.apart t ht; rw [H _ (by omega)]; exact T.val t ht i hi
      · have := T.apart t ht; omega
  have e : code .entry = [.i (.arg .ax (.p 0)), .i (.arg .cx (.p 1)), .i (.arg .dx (.p 2)), .i (.arg .bx (.p 3)), .i (.arg .si (.p 4)), .i (.argb .di 5 0), .i (.argb .r8 5 1), .i (.avx (.negl .r8)), .i (.avx (.bcast 1 0 .r8)), .i (.subs .dx .dx (.r .bx)), .i (.subs .dx .dx (.r .si))] ++
      ([2, 3, 4, 5, 6, 7, 8].flatMap (fun k => [.i (.cmp .q .di (.i k)), .jcc .e (lab0 k)]) ++ [.jmp .packdone]) := rfl
  have pick : ∀ (l : List Nat) (u : St), d ∈ l → (∀ k ∈ l, k < 256) → u.di = d → u.ax = D → u.cx = S → u.dx = n - a - b → u.bx = a → u.si = b → Neg base u.zs.z → u.m = m0 →
      Run code W (fun t => Left m0 t.m D S n a b d base) (l.flatMap (fun k => [.i (.cmp .q .di (.i k)), .jcc .e (lab0 k)]) ++ [.jmp .packdone]) u := fun l => by
    induction l with
    | nil => intro u h; exact absurd h List.not_mem_nil
    | cons k l ih =>
      intro u h lt di ax cx dx bx si z0 hm
      have hk := lt k (List.mem_cons_self ..)
      rw [List.flatMap_cons, List.append_assoc]
      refine .i trivial (Run.br (decide (d = k)) (congrArg (fun x => some (decide (x = k))) di) (fun c => ?_) fun c => ?_)
      · have c : d = k := of_decide_eq_true c
        rw [← c]; exact go _ ax cx dx bx si z0 hm
      · have c : d ≠ k := of_decide_eq_false c
        exact ih _ ((List.mem_cons.1 h).resolve_left c) (fun k h => lt k (List.mem_cons_of_mem _ h)) di ax cx dx bx si z0 hm
  rw [e]
  iterate 11 refine .i trivial ?_
  refine pick _ _ (by simp only [List.mem_cons, List.not_mem_nil, or_false]; omega) (by decide) a5' a0 a1 ?_ a3 a4 (fun j hj => ?_) hs
  · dsimp only [next, Z.next, St.set, St.get, St.setz, St.src, St.fl, World.arg]; rw [a2, a3, a4]; omega
  · dsimp only [next, Z.next, St.set, St.get, St.setz, St.src, St.fl, World.arg]
    refine (all_byte (k := 1) (n := 64) (by decide) (by decide) (by decide) hj).trans ?_
    rw [a6', Nat.mod_one, byteOf]; apply BitVec.eq_of_toNat_eq; rw [BitVec.toNat_ofNat, BitVec.toNat_ofNat]; omega
end Minlz.Huffman.AVX512.Pack
