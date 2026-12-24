import Minlz.Huffman.AMD64.NatPack
/-! The Huffman encoder: `packAVX2Asm`. It packs whole blocks of 512 codes and then of 128 vertically, and the others one after the other. -/
namespace Minlz.Huffman.AMD64.Pack
open Minlz.Asm
set_option linter.unusedSimpArgs false
variable {W : World} {Q : St → Prop} {m0 m : Nat → Byte} {D S T n d w z base p a b : Nat}
instance (t : Nat → Byte) : Decidable (NatRows d t) := by unfold NatRows; infer_instance
instance (t : Nat → Byte) : Decidable (PackOk t) :=
  decidable_of_iff ((∀ d, d < 8 → 2 ≤ d → NatRows d t) ∧ (∀ i, i < 48 → t (53248 + i) = shiftTab i) ∧ ∀ k, k < 8 → ∀ l, Masked l k → ∀ i, i < 32 → t (mask l k + i) = maskByte l k) ⟨fun ⟨a, b, c⟩ => ⟨a, b, c⟩, fun ⟨a, b, c⟩ => ⟨a, b, c⟩⟩

/-! ### Parts of the job -/
theorem NIn.at (I : NIn W m0 D S T n d base) (K : ∀ i, i < D ∨ D + (n * d + 7) / 8 ≤ i → m i = m0 i) : (∀ i, i < n → m (S + i) = m0 (S + i)) ∧ ∀ i, i < 54688 → m (T + i) = m0 (T + i) := by
  have := I.apart; exact ⟨fun i h => K _ (by omega), fun i h => K _ (by omega)⟩
theorem split8 (h : p % 8 = 0) (le : p ≤ n) : p * d / 8 + ((n - p) * d + 7) / 8 = (n * d + 7) / 8 := by
  obtain ⟨q, rfl⟩ : ∃ q, p = 8 * q := ⟨p / 8, by omega⟩
  obtain ⟨r, rfl⟩ : ∃ r, n = 8 * q + r := ⟨n - 8 * q, by omega⟩
  rw [Nat.add_sub_cancel_left, Nat.add_mul, Nat.mul_assoc]; omega
/-- After the first `p` ranks. -/
theorem NIn.more (I : NIn W m0 D S T n d base) (h : p % 8 = 0) (le : p ≤ n) (K : ∀ i, i < D ∨ D + p * d / 8 ≤ i → m i = m0 i) : NIn W m (D + p * d / 8) (S + p) T (n - p) d base := by
  have e := split8 (d := d) h le
  have at' := I.at fun i hi => K i (by omega)
  obtain ⟨hd, rd, buf, top, low, ap, ro, tab, bs, codes⟩ := I
  refine ⟨hd, fun a l h1 h2 => rd a l (by omega) (by omega), by omega, by omega, by omega, by omega, ro, ?_, bs, fun j hj => ?_⟩
  · have le : ∀ d, d < 8 → natOff d + 160 ≤ 54688 := natOff_le
    exact ⟨fun d h1 h2 r hr hr' j hj => (at'.2 _ (by have := le d h1; omega)).trans (tab.rows d h1 h2 r hr hr' j hj), fun i hi => (at'.2 _ (by omega)).trans (tab.shift i hi),
      fun k hk l hl i hi => (at'.2 _ (by have := mask_le l k hk; omega)).trans (tab.masks k hk l hl i hi)⟩
  · rw [Nat.add_assoc, at'.1 _ (by omega)]; exact codes _ (by omega)
theorem NIn.vert (I : NIn W m0 D S T n d base) (hw : Wide w z) (h7 : d ≤ 7) (h : p % (8 * w) = 0) (le : p ≤ n) : Vert W m0 D S T p w d z base := by
  have e := split8 (n := n) (d := d) (p := p) (by rcases hw.lanes with rfl | rfl <;> omega) le
  obtain ⟨hd, rd, buf, top, low, ap, ro, tab, bs, codes⟩ := I
  refine ⟨hw, ⟨hd.1, h7⟩, h, fun a l h1 h2 => rd a l h1 (by omega), fun a l h1 h2 h3 => .inl (by omega), by omega, by omega, fun a l h1 h2 => ?_, fun l k hk i hi => ?_, bs, fun j hj => codes j (by omega)⟩
  · have := ro (a - T) l (by omega); rwa [show T + (a - T) = a by omega] at this
  · rw [Nat.add_assoc]; exact tab.masks k (by unfold Masked at hk; split at hk <;> omega) l hk i hi
/-- The blocks of one size, if there are any. -/
theorem blocks_ok (I : NIn W m0 D S T n d base) (hw : Wide w z) (h7 : d ≤ 7) (h : p % (8 * w) = 0) (le : p ≤ n) {c : Asm.R} (hc : c = .bx ∧ w = 64 ∨ c = .si ∧ w = 16) {l1 l lend : Lab} {k : Nat} (kz : k * z = w)
    (h1 : code l1 = [.i (.avx2 (.shr c (if w = 64 then 9 else 7))), .jcc .e lend, .jmp l]) (hl : code l = lanesI d w z k 0 ++ endI d w c l lend) {s : St} (ax : s.ax = D) (cx : s.cx = S) (di : s.di = T)
    (cp : s.get c = p) (x0 : ∀ j, j < 32 → s.x0 j = BitVec.ofNat 8 base) (hm : s.m = m0) (g : ∀ u, Ended m0 D S T p w d base c s u → Run code W Q (code lend) u) : Run code W Q (code l1) s := by
  have cw : 2 ^ (if w = 64 then 9 else 7) = 8 * w := by rcases hc with ⟨_, rfl⟩ | ⟨_, rfl⟩ <;> rfl
  have w0 : 0 < 8 * w := by have := hw.lanes; omega
  have pe : p / (8 * w) * (8 * w) = p := Nat.div_mul_cancel (Nat.dvd_of_mod_eq_zero h)
  have c1 : c ≠ .ax ∧ c ≠ .cx ∧ c ≠ .di := by rcases hc with ⟨rfl, _⟩ | ⟨rfl, _⟩ <;> decide
  rw [h1]
  refine .i trivial ?_
  dsimp only [next, Y.next]; rw [cw, cp]
  have r : ∀ r, r ≠ c → ((s.set c (p / (8 * w))).fl (some (decide (p / (8 * w) = 0))) none).get r = s.get r := fun r h => get_fl.trans (get_other h)
  have rc : ((s.set c (p / (8 * w))).fl (some (decide (p / (8 * w) = 0))) none).get c = p / (8 * w) := get_fl.trans get_set
  have rx : ((s.set c (p / (8 * w))).fl (some (decide (p / (8 * w) = 0))) none).x0 = s.x0 := (getx_fl (x := .x0)).trans getx_set
  have rm : ((s.set c (p / (8 * w))).fl (some (decide (p / (8 * w) = 0))) none).m = s.m := m_set (s := s)
  refine Run.br (decide (p / (8 * w) = 0)) rfl ?_ ?_
  all_goals
    intro q
    generalize ((s.set c (p / (8 * w))).fl (some (decide (p / (8 * w) = 0))) none) = u at *
    have uax : u.ax = D := (r .ax (Ne.symm c1.1)).trans ax
    have ucx : u.cx = S := (r .cx (Ne.symm c1.2.1)).trans cx
    have udi : u.di = T := (r .di (Ne.symm c1.2.2)).trans di
  · have q : p / (8 * w) = 0 := of_decide_eq_true q
    have p0 : p = 0 := by rw [q, Nat.zero_mul] at pe; exact pe.symm
    subst p0
    exact g u ⟨by rw [uax, Nat.zero_mul]; rfl, ucx, udi, fun j hj => by rw [rx]; exact x0 j hj, fun i hi => by rw [Nat.zero_mul] at hi; exact absurd hi (Nat.not_lt_zero _), fun i _ => by rw [rm, hm], fun r' _ _ h => r r' h⟩
  · have q : p / (8 * w) ≠ 0 := of_decide_eq_false q
    refine .jmp (loop_ok (I.vert hw h7 h le) (s0 := s) (hc.imp And.left And.left) hl kz g _ (b := 0) rfl ⟨by rw [uax, Nat.zero_mul, Nat.add_zero], by rw [ucx, Nat.zero_mul, Nat.add_zero], udi, ⟨by rw [rc, Nat.add_zero]; exact pe, by rw [rc]; exact Nat.pos_of_ne_zero q⟩, fun j hj => by rw [rx]; exact x0 j hj, fun i hi => ?_, fun i _ => by rw [rm, hm], fun r' _ _ h => r r' h⟩)
    unfold Dom at hi; simp only [Nat.not_lt_zero, and_false, or_false, false_or] at hi

/-! ### All of it -/
/-- What it is given: `n` ranks, `a` for blocks of 512, `b` for blocks of 128. Codes of 8 bits are never vertical. -/
structure In (W : World) (m0 : Nat → Byte) (D S T n a b d base : Nat) : Prop where
  arg : W.args 0 = D ∧ W.args 1 = S ∧ W.args 2 = n ∧ W.args 3 = a ∧ W.args 4 = b ∧ W.args 5 % 256 = d ∧ W.args 5 / 256 % 256 = base ∧ W.glob 0 = T
  nat : NIn W m0 D S T n d base
  parts : a % 512 = 0 ∧ b % 128 = 0 ∧ a + b ≤ n ∧ (d = 8 → a = 0 ∧ b = 0)
/-- What it leaves. -/
abbrev Left (m0 m : Nat → Byte) (D S n a b d base : Nat) : Prop := FlatCodes d base n a b (fun j => m0 (S + j)) fun i => m (D + i)
theorem Left.of (ha : a % 512 = 0) (hb : b % 128 = 0) (v512 : Packed (fun i => m (D + i)) (Huffman.vert 64 d) d base a fun j => m0 (S + j)) (v128 : Packed (fun i => m (D + a * d / 8 + i)) (Huffman.vert 16 d) d base b fun j => m0 (S + a + j))
    (nat : Packed (fun i => m (D + a * d / 8 + b * d / 8 + i)) (natural d) d base (n - a - b) fun j => m0 (S + a + b + j))
    (un : ∀ i, (n - a - b) * d ≤ i → i < 8 * (((n - a - b) * d + 7) / 8) → bit (fun i => m (D + a * d / 8 + b * d / 8 + i)) i = 0) : Left m0 m D S n a b d base := by
  have e : (a + b) * d / 8 = a * d / 8 + b * d / 8 := by
    obtain ⟨q, rfl⟩ : ∃ q, a = 8 * q := ⟨a / 8, by omega⟩
    rw [Nat.add_mul, Nat.mul_assoc]; omega
  refine ⟨v512, ?_, ?_, ?_⟩
  all_goals simp only [e, ← Nat.sub_sub, ← Nat.add_assoc]; assumption
def lab0 : Nat → Lab | 2 => .packd2 | 3 => .packd3 | 4 => .packd4 | 5 => .packd5 | 6 => .packd6 | 7 => .packd7 | _ => .packd8
theorem lab_ok (h2 : 2 ≤ d) (h7 : d ≤ 7) : code (lab0 d) = [.i (.avx2 (.shr .bx 9)), .jcc .e (lab512 d).2, .jmp (lab512 d).1] ∧ code (lab512 d).2 = [.i (.avx2 (.shr .si 7)), .jcc .e (lab128 d).2, .jmp (lab128 d).1] ∧ (lab128 d).2 = (nl d).st := by
  obtain rfl | rfl | rfl | rfl | rfl | rfl : d = 2 ∨ d = 3 ∨ d = 4 ∨ d = 5 ∨ d = 6 ∨ d = 7 := by omega
  all_goals exact ⟨rfl, rfl, rfl⟩
/-- The codes that are packed are the ranks less `base`. -/
theorem cod_ok (I : NIn W m0 D S T n d base) {j : Nat} (h : j < n) : (cod m0 S base j).toNat = (m0 (S + j)).toNat - base ∧ (cod m0 S base j).toNat < 2 ^ d := by
  have := I.codes j h; have := (m0 (S + j)).isLt; have := Nat.two_pow_pos d
  rw [BitVec.toNat_ofNat, Nat.mod_eq_of_lt (by omega)]; omega
theorem packed_of (I : NIn W m0 D S T n d base) (h7 : d ≤ 7) (hw : w = 16 ∨ w = 64) (h : p % (8 * w) = 0) (le : p ≤ n) {m' : Nat → Byte} {r : Nat → Byte} (o : ∀ i, i < p * d / 8 → m' i = vbyte w d (cod m0 S base) i) (e : ∀ j, j < p → r j = m0 (S + j)) :
    Packed m' (Huffman.vert w d) d base p r := vert_packed hw I.hd.1 h7 h o fun j hj => by rw [e j hj]; exact cod_ok I (by omega)
/-- The codes that are not vertical. -/
theorem last_ok (I : NIn W m0 D S T n d base) {s : St} (ax : s.ax = D) (cx : s.cx = S) (di : s.di = T) (dx : s.dx = n) (x0 : ∀ j, j < 32 → s.x0 j = BitVec.ofNat 8 base) (hm : s.m = m0)
    (g : ∀ m, Packed (fun i => m (D + i)) (natural d) d base n (fun j => m0 (S + j)) → (∀ i, n * d ≤ i → i < 8 * ((n * d + 7) / 8) → bit (fun i => m (D + i)) i = 0) → (∀ i, i < D ∨ D + (n * d + 7) / 8 ≤ i → m i = m0 i) → ∀ u, u.m = m → Q u) :
    Run code W Q (code (nl d).st) s := by
  refine nat_ok I (fun u E => ?_) ax cx di dx x0 hm
  refine .i trivial (.ret (g u.m (natural_all I.hd.1 E.out fun j hj => ?_) (fun i => natural_rest I.hd.1 E.out fun j hj => ite_eq_right (by omega)) E.keep _ rfl))
  unfold codz; rw [ite_eq_left hj]; exact cod_ok I hj
theorem pack_ok (I : In W m0 D S T n a b d base) {s : St} (hs : s.m = m0) : Run code W (fun t => Left m0 t.m D S n a b d base) (code .entry) s := by
  obtain ⟨⟨a0, a1, a2, a3, a4, a5, a6, a7⟩, I, ⟨ha, hb, hab, h8⟩⟩ := I
  have hd := I.hd; have top := I.top; have bs := I.bs
  have a5' : W.args 5 / 256 ^ 0 % 256 = d := by rw [Nat.pow_zero, Nat.div_one]; exact a5
  have a6' : W.args 5 / 256 ^ 1 % 256 = base := by rw [Nat.pow_one]; exact a6
  have go : ∀ u : St, u.ax = D → u.cx = S → u.dx = n - a - b → u.bx = a → u.si = b → u.di = T → (∀ j, j < 32 → u.x0 j = BitVec.ofNat 8 base) → u.m = m0 → Run code W (fun t => Left m0 t.m D S n a b d base) (code (lab0 d)) u := fun u ax cx dx bx si di x0 hm => by
    by_cases d8 : d = 8
    · obtain ⟨rfl, rfl⟩ := h8 d8
      rw [show lab0 d = (nl d).st by subst d8; rfl]
      refine last_ok I ax cx di (by omega) x0 hm fun m p u' _ v hv => ?_
      subst hv
      refine .of rfl rfl (fun j hj => absurd hj (Nat.not_lt_zero _)) (fun j hj => absurd hj (Nat.not_lt_zero _)) ?_ ?_
      · simp only [Nat.zero_mul, Nat.zero_div, Nat.add_zero, Nat.sub_zero]; exact p
      · simp only [Nat.zero_mul, Nat.zero_div, Nat.add_zero, Nat.sub_zero]; exact u'
    · have h7 : d ≤ 7 := by omega
      obtain ⟨c0, c1, c2⟩ := lab_ok hd.1 h7
      refine blocks_ok (w := 64) (z := width d) (k := 64 / width d) (c := .bx) I (by unfold Wide width; split <;> omega) h7 (by omega) (by omega) (.inl ⟨rfl, rfl⟩) (by unfold width; split <;> rfl) c0 (code512 hd.1 h7) ax cx di bx x0 hm fun u1 E1 => ?_
      have I1 := I.more (m := u1.m) (p := a) (by omega) (by omega) E1.keep
      refine blocks_ok (w := 16) (z := 16) (k := 1) (c := .si) I1 (.inl ⟨rfl, rfl⟩) h7 (by omega) (by omega) (.inr ⟨rfl, rfl⟩) rfl c1 (code128 hd.1 h7) E1.ax E1.cx E1.dii ((E1.rest .si (by decide) (by decide) (by decide)).trans si) E1.x0 rfl fun u2 E2 => ?_
      have I2 := I1.more (m := u2.m) (p := b) (by omega) (by omega) E2.keep
      rw [c2]
      refine last_ok I2 E2.ax E2.cx E2.dii ((E2.rest .dx (by decide) (by decide) (by decide)).trans ((E1.rest .dx (by decide) (by decide) (by decide)).trans dx)) E2.x0 rfl fun m p u' K v hv => ?_
      subst hv
      have r1 := (I.at (m := u1.m) fun i hi => E1.keep i (by have := split8 (d := d) (p := a) (n := n) (by omega) (by omega); omega)).1
      have r2 := (I1.at (m := u2.m) fun i hi => E2.keep i (by have := split8 (d := d) (p := b) (n := n - a) (by omega) (by omega); omega)).1
      refine .of ha hb (packed_of I h7 (.inr rfl) (by omega) (by omega) (fun i hi => ?_) fun j _ => rfl) (packed_of I1 h7 (.inl rfl) (by omega) (by omega) (fun i hi => ?_) fun j hj => ?_) (fun j hj => ?_) u'
      · rw [K _ (by omega), E2.keep _ (by omega)]; exact E1.out i hi
      · rw [K _ (by omega)]; exact E2.out i hi
      · rw [Nat.add_assoc, r1 _ (by omega)]
      · rw [p j hj]; dsimp only
        rw [show S + a + b + j = S + a + (b + j) by omega, r2 _ (by omega), Nat.add_assoc, r1 _ (by omega)]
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
