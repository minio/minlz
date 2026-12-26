import Minlz.Huffman.AMD64.NatPack
/-! The Huffman encoder: `packAVX2Asm`. It packs whole blocks of 512 codes and then of 128 vertically, and the others one after the other. -/
namespace Minlz.Huffman.AMD64.Pack
open Minlz.Asm Packs
set_option linter.unusedSimpArgs false
variable {W : World} {Q : St → Prop} {m0 m : Nat → Byte} {D S T n d w z base p a b : Nat}
instance (t : Nat → Byte) : Decidable (NatRows d t) := by unfold NatRows; infer_instance
instance (t : Nat → Byte) : Decidable (PackOk t) :=
  decidable_of_iff ((∀ d, d < 8 → 2 ≤ d → NatRows d t) ∧ (∀ i, i < 48 → t (53248 + i) = shiftTab i) ∧ ∀ k, k < 8 → ∀ l, Masked l k → ∀ i, i < 32 → t (mask l k + i) = maskByte l k) ⟨fun ⟨a, b, c⟩ => ⟨a, b, c⟩, fun ⟨a, b, c⟩ => ⟨a, b, c⟩⟩

/-! ### Parts of the job -/
theorem NIn.tabs (I : NIn W m0 D S T n d base) (H : ∀ i, i < D ∨ D + (n * d + 7) / 8 ≤ i → m i = m0 i) : PackOk fun i => m (T + i) := by
  have ap := I.tapart; have tab := I.tab
  have at' : ∀ i, i < 54688 → m (T + i) = m0 (T + i) := fun i h => H _ (by omega)
  have le : ∀ d, d < 8 → natOff d + 160 ≤ 54688 := natOff_le
  exact ⟨fun d h1 h2 r hr hr' j hj => (at' _ (by have := le d h1; omega)).trans (tab.rows d h1 h2 r hr hr' j hj), fun i hi => (at' _ (by omega)).trans (tab.shift i hi),
    fun k hk l hl i hi => (at' _ (by have := mask_le l k hk; omega)).trans (tab.masks k hk l hl i hi)⟩
/-- After the first `p` ranks. -/
theorem NIn.more (I : NIn W m0 D S T n d base) (h : p % 8 = 0) (le : p ≤ n) (H : ∀ i, i < D ∨ D + p * d / 8 ≤ i → m i = m0 i) : NIn W m (D + p * d / 8) (S + p) T (n - p) d base := by
  have e := split8 (d := d) h le; have ap := I.tapart; have low := I.low
  exact ⟨I.toRanks.more h le H, I.ttop, by omega, by omega, I.ro, I.tabs fun i hi => H i (by omega)⟩
theorem NIn.vert (I : NIn W m0 D S T n d base) (hw : Wide w z) (h7 : d ≤ 7) (h : p % (8 * w) = 0) (le : p ≤ n) : Vert W m0 D S T p w d z base := by
  have e := split8 (n := n) (d := d) (p := p) (by rcases hw.lanes with rfl | rfl <;> omega) le
  have hd := I.hd; have buf := I.buf; have top := I.top; have ttop := I.ttop; have ap := I.apart; have tap := I.tapart
  refine ⟨hw, ⟨hd.1, h7⟩, h, fun a l h1 h2 => I.rd a l h1 (by omega), fun a l h1 h2 h3 => .inl (by omega), by omega, by omega, fun a l h1 h2 => ?_, fun l k hk i hi => ?_, I.bs, fun j hj => (I.codes j (by omega)).2⟩
  · have := I.ro (a - T) l (by omega); rwa [show T + (a - T) = a by omega] at this
  · rw [Nat.add_assoc]; exact I.tab.masks k (by unfold Masked at hk; split at hk <;> omega) l hk i hi

/-! ### All of it -/
/-- What it is given: `n` ranks, `a` for blocks of 512, `b` for blocks of 128. -/
structure In (W : World) (m0 : Nat → Byte) (D S T n a b d base : Nat) : Prop where
  arg : W.args 0 = D ∧ W.args 1 = S ∧ W.args 2 = n ∧ W.args 3 = a ∧ W.args 4 = b ∧ W.args 5 % 256 = d ∧ W.args 5 / 256 % 256 = base ∧ W.glob 0 = T
  nat : NIn W m0 D S T n d base
  parts : Parts n a b d
def lab0 : Nat → Lab | 2 => .packd2 | 3 => .packd3 | 4 => .packd4 | 5 => .packd5 | 6 => .packd6 | 7 => .packd7 | _ => .packd8
theorem lab_ok (h2 : 2 ≤ d) (h7 : d ≤ 7) : code (lab0 d) = [.i (.avx2 (.shr .bx 9)), .jcc .e (lab512 d).2, .jmp (lab512 d).1] ∧ code (lab512 d).2 = [.i (.avx2 (.shr .si 7)), .jcc .e (lab128 d).2, .jmp (lab128 d).1] ∧ (lab128 d).2 = (nl d).st := by
  obtain rfl | rfl | rfl | rfl | rfl | rfl : d = 2 ∨ d = 3 ∨ d = 4 ∨ d = 5 ∨ d = 6 ∨ d = 7 := by omega
  all_goals exact ⟨rfl, rfl, rfl⟩
theorem pack_ok (I : In W m0 D S T n a b d base) {s : St} (hs : s.m = m0) : Run code W (fun t => Left m0 t.m D S n a b d base) (code .entry) s := by
  obtain ⟨⟨a0, a1, a2, a3, a4, a5, a6, a7⟩, I, P⟩ := I
  have hd := I.hd; have top := I.top; have bs := I.bs; have hab := P.2.2.1; have ha := P.1; have hb := P.2.1
  have a5' : W.args 5 / 256 ^ 0 % 256 = d := by rw [Nat.pow_zero, Nat.div_one]; exact a5
  have a6' : W.args 5 / 256 ^ 1 % 256 = base := by rw [Nat.pow_one]; exact a6
  have go : ∀ u : St, u.ax = D → u.cx = S → u.dx = n - a - b → u.bx = a → u.si = b → u.di = T → (∀ j, j < 32 → u.x0 j = BitVec.ofNat 8 base) → u.m = m0 → Run code W (fun t => Left m0 t.m D S n a b d base) (code (lab0 d)) u := fun u ax cx dx bx si di x0 hm => by
    have fin : ∀ {u : St} {m : Nat → Byte}, Left m0 m D S n a b d base → u.m = m → Run code W (fun t => Left m0 t.m D S n a b d base) (code .packdone) u := fun h e => .i trivial (.ret (by subst e; exact h))
    have K : Const T base u := ⟨di, x0⟩
    by_cases d8 : d = 8
    · obtain ⟨rfl, rfl⟩ := P.2.2.2 d8
      rw [show lab0 d = (nl d).st by subst d8; rfl]
      exact nat_ok I (fun v E => fin (.none I.toRanks E) rfl) ax cx di (by omega) x0 hm
    · have h7 : d ≤ 7 := by omega
      obtain ⟨c0, c1, c2⟩ := lab_ok hd.1 h7
      rw [c0]
      have V1 : Vert W m0 D S T a 64 d (width d) base := I.vert (by unfold Wide width; split <;> omega) h7 (by omega) (by omega)
      refine all_ok I.toRanks P h7 const_ok (l3 := (lab128 d).2) (code512 hd.1 h7) c1 (code128 hd.1 h7) (makes_ok V1 (by unfold width; split <;> rfl))
        (fun m H => makes_ok ((I.more (m := m) (p := a) (by omega) (by omega) H).vert (.inl ⟨rfl, rfl⟩) h7 (by omega) (by omega)) (by decide)) dx (fun m u _ H ax cx dx K hm _ g => ?_) ax cx bx si K hm
      rw [c2]
      have I1 := I.more (m := fun i => if i < D ∨ D + a * d / 8 ≤ i then m0 i else m i) (p := a) (by omega) (by omega) fun i hi => ite_eq_left hi
      have I2 := I1.more (m := m) (p := b) (by omega) (by omega) fun i hi => ?_
      · exact nat_ok I2 (fun v E => fin (g v E) rfl) ax cx K.1 dx K.2 hm
      · split
        · next h => exact H i (by omega)
        · rfl
  have e : code .entry = [.i (.arg .ax (.p 0)), .i (.arg .cx (.p 1)), .i (.arg .dx (.p 2)), .i (.arg .bx (.p 3)), .i (.arg .si (.p 4)), .i (.argb .r8 5 0), .i (.argb .di 5 1), .i (.movd .x0 .di), .i (.dupb .x0 .x0), .i (.glob .di 0), .i (.subs .dx .dx (.r .bx)), .i (.subs .dx .dx (.r .si))] ++
      ([2, 3, 4, 5, 6, 7, 8].flatMap (fun k => [.i (.cmp .q .r8 (.i k)), .jcc .e (lab0 k)]) ++ [.jmp .packdone]) := rfl
  have pick : ∀ (l : List Nat) (u : St), d ∈ l → (∀ k ∈ l, k < 256) → u.r8 = d → u.ax = D → u.cx = S → u.dx = n - a - b → u.bx = a → u.si = b → u.di = T → (∀ j, j < 32 → u.x0 j = BitVec.ofNat 8 base) → u.m = m0 →
      Run code W (fun t => Left m0 t.m D S n a b d base) (l.flatMap (fun k => [.i (.cmp .q .r8 (.i k)), .jcc .e (lab0 k)]) ++ [.jmp .packdone]) u := fun l => by
    induction l with
    | nil => intro u h; exact absurd h List.not_mem_nil
    | cons k l ih =>
      intro u h lt r8 ax cx dx bx si di x0 hm
      have hk := lt k (List.mem_cons_self ..)
      rw [List.flatMap_cons, List.append_assoc]
      refine .i trivial (Run.br (decide (d = k)) (congrArg (fun x => some (decide (x = k))) r8) (fun c => ?_) fun c => ?_)
      · have c : d = k := of_decide_eq_true c
        rw [← c]; exact go _ ax cx dx bx si di x0 hm
      · have c : d ≠ k := of_decide_eq_false c
        exact ih _ ((List.mem_cons.1 h).resolve_left c) (fun k h => lt k (List.mem_cons_of_mem _ h)) r8 ax cx dx bx si di x0 hm
  rw [e]
  iterate 12 refine .i trivial ?_
  refine pick _ _ (by simp only [List.mem_cons, List.not_mem_nil, or_false]; omega) (by decide) a5' a0 a1 ?_ a3 a4 a7 (fun j _ => ?_) hs
  · dsimp only [next, St.set, St.get, St.setx, St.src, St.fl, World.arg]; rw [a2, a3, a4]; omega
  · dsimp only [next, St.set, St.get, St.setx, St.src, St.fl, St.getx, World.arg]
    rw [a6']; simp [byteOf]
end Minlz.Huffman.AMD64.Pack
