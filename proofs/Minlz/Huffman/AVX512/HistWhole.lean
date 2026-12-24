import Minlz.Huffman.AVX512.HistPart
import Minlz.Simd.AVX512.Window
/-! `histAsm`, whole: the rounds, and before them how the source is split into rows of 64 bytes, of which the first and the last can have other bytes too. -/
namespace Minlz.Huffman.AVX512.Hist
open Minlz.Asm
open _root_.Minlz.AMD64 (el els el_els els_bit el_vec)
set_option linter.unusedSimpArgs false
variable {W : World} {Q : St → Prop} {T P D B N p A n : Nat} {m m' m0 : Nat → Byte} {a : Nat → Nat} {K : Nat → BitVec 64}

/-! ### The rounds -/
theorem byte_num {c : Nat} : byte6 (c / 64) (num6 c) = c := by obtain ⟨h1, h2⟩ := byte6_ok (t := c / 64) (num6_lt (x := c)); exact num6_inj.mpr ⟨h1, h2⟩
/-- `h` has what it had and what was counted until now; `G` is what it will have. -/
def Due (D B N p : Nat) (a : Nat → Nat) (K : Nat → BitVec 64) (G : Nat → Nat) (m : Nat → Byte) : Prop :=
  ∀ c, c < 256 → (le m (D + 4 * c) 4 + (sum (fun i => masked m (a i) (K i) c) p + times (fun i => m (B + i)) (64 * N) c)) % W32 = G c
theorem rounds_ok (I : Own W T P) (H : Heads W T P D) (hD : W.args 0 = D) {G : Nat → Nat} : ∀ (r : Nat) {N B p : Nat} {a : Nat → Nat} {K : Nat → BitVec 64} {s : St}, N = r → Parts W T P p a K s.m → Rows W T P B N → (0 < N → B + 64 * N ≤ D ∨ D + 1024 ≤ B) →
    s.dx = T → s.t2 = P → s.si = N → s.bx = B → (0 < N → s.ax + 64 = B + 64 * N) → Const s.zs.z → Due D B N p a K G s.m → (∀ u, (∀ c, c < 256 → le u.m (D + 4 * c) 4 = G c) → Q u) → Run code W Q (code .histround) s := by
  have h1 := H.scr; have h2 := H.frm
  intro r
  induction r using Nat.strongRecOn with
  | _ r ih =>
  intro N B p a K s hr S R hB dx t2 si bx ax C due q
  refine round_ok I S R rfl dx t2 si bx ax C fun n u nN n0 ud ut us ub ua C' num k ct => ?_
  refine wide_ok I H hD ut C' fun v ⟨ka, kb, kd, ks, kt, _⟩ C'' wd => ?_
  have us : v.si = N - n := ks.trans us
  have vb : v.bx = B + 64 * n := kb.trans ub
  have grown : ∀ c, c < 256 → le v.m (D + 4 * c) 4 = (le s.m (D + 4 * c) 4 + (sum (fun i => masked s.m (a i) (K i) c) p + times (fun i => s.m (B + i)) (64 * n) c)) % W32 := fun c hc => by
    have e := ct (c / 64) (by omega) (num6 c) num6_lt
    rw [byte_num, ctr_place num6_lt, byte_num] at e
    rw [wd.1 c hc, e, le_congr (m := u.m) (m' := s.m) (y := D + 4 * c) fun j hj => k _ (by unfold Out; omega)]
  have rest : ∀ i, i < 64 * (N - n) → v.m (B + 64 * n + i) = s.m (B + 64 * n + i) := fun i hi => by
    have a1 := R.scr (by omega); have a2 := R.frm (by omega); have a3 := hB (by omega)
    rw [wd.2 _ (by omega), k _ (by unfold Out; omega)]
  have num' : le v.m (P + 576) 8 = 0 := (le_congr fun j hj => wd.2 _ (by omega)).trans num
  have parts : ∀ c, times (fun i => s.m (B + i)) (64 * N) c = times (fun i => s.m (B + i)) (64 * n) c + times (fun i => v.m (B + 64 * n + i)) (64 * (N - n)) c := fun c => by
    rw [show 64 * N = 64 * n + 64 * (N - n) by omega, times_add]; exact congrArg _ (times_congr fun i hi => by rw [rest i hi, Nat.add_assoc])
  have due' : ∀ c, c < 256 → (le v.m (D + 4 * c) 4 + times (fun i => v.m (B + 64 * n + i)) (64 * (N - n)) c) % W32 = G c := fun c hc => by
    rw [← due c hc, grown c hc, parts c]; omega
  uc; x1; xj c
  · refine ih (N - n) (by omega) (N := N - n) (B := B + 64 * n) (p := 0) (a := a) (K := K) rfl ⟨⟨Nat.zero_le _, fun i hi => absurd hi (Nat.not_lt_zero _), fun i hi => absurd hi (Nat.not_lt_zero _)⟩, num'⟩
      ⟨fun x w x1 x2 x3 => R.rd x w (by omega) (by omega) x3, by have := R.al; omega, fun _ => by have := R.scr (by omega); omega, fun _ => by have := R.frm (by omega); omega, by have := R.top; omega⟩
      (fun _ => by have := hB (by omega); omega) (kd.trans ud) (kt.trans ut) us vb (fun _ => by have := ua (by omega); dsimp only; rw [show v.ax = u.ax from ka]; omega) C'' (fun c hc => ?_) q
    rw [show sum (fun i => masked v.m (a i) (K i) c) 0 = 0 from rfl, Nat.zero_add]; exact due' c hc
  · z1
    refine .ret (q _ fun c hc => ?_)
    have := due' c hc
    rw [show N - n = 0 by omega, show times (fun i => v.m (B + 64 * n + i)) (64 * 0) c = 0 from rfl, Nat.add_zero, Nat.mod_eq_of_lt (le_lt v.m _ 4)] at this
    exact this

/-! ### Rows of which only some bytes are of the source -/
/-- What a mask of the places from `l` to `h` picks. -/
theorem masked_range {x l h c : Nat} {k : BitVec 64} (hl : l ≤ h) (hh : h ≤ 64) (hk : ∀ j, j < 64 → k.getLsbD j = decide (l ≤ j ∧ j < h)) : masked m x k c = times (fun i => m (x + l + i)) (h - l) c := by
  unfold masked
  have e : ∀ f : Nat → Bool, cnt f 64 = cnt f l + (cnt (fun i => f (l + i)) (h - l) + cnt (fun i => f (l + (h - l + i))) (64 - h)) := fun f => by
    have := cnt_add (p := f) (a := l) (b := (h - l) + (64 - h)); rw [show l + ((h - l) + (64 - h)) = 64 by omega, cnt_add] at this; exact this
  rw [e, cnt_none (n := l) fun j hj => by rw [hk j (by omega), decide_eq_false (by omega), Bool.false_and],
    cnt_none (n := 64 - h) fun j hj => by rw [hk _ (by omega), decide_eq_false (by omega), Bool.false_and], Nat.zero_add, Nat.add_zero]
  exact cnt_congr fun j hj => by rw [hk _ (by omega), decide_eq_true (by omega), Bool.true_and, ← Nat.add_assoc]
def upd {α : Type} (f : Nat → α) (p : Nat) (v : α) (i : Nat) : α := if i = p then v else f i
theorem upd_same {α : Type} {f : Nat → α} {v : α} : upd f p v p = v := ite_eq_left rfl
theorem upd_ne {α : Type} {f : Nat → α} {v : α} {i : Nat} (h : i < p) : upd f p v i = f i := ite_eq_right (by omega)
theorem sum_congr {f g : Nat → Nat} : ∀ {n : Nat}, (∀ i, i < n → f i = g i) → sum f n = sum g n
  | 0, _ => rfl
  | n + 1, h => by rw [sum_succ, sum_succ, sum_congr fun i hi => h i (by omega), h n (by omega)]
theorem sum_upd {x c : Nat} {k : BitVec 64} : sum (fun i => masked m (upd a p x i) (upd K p k i) c) (p + 1) = sum (fun i => masked m (a i) (K i) c) p + masked m x k c := by
  rw [sum_succ, upd_same, upd_same, sum_congr fun i hi => by rw [upd_ne hi, upd_ne hi]]
/-- One more row in the frame. -/
theorem Ents.push (E : Ents W T P p a K m) (hp : p < 2) {x : Nat} {k : BitVec 64} (hx : x + 64 ≤ 281474976710656)
    (rd : ∀ j, j < 64 → k.getLsbD j = true → Rd W (x + j) 1 ∧ ¬ (T ≤ x + j ∧ x + j < T + 65536) ∧ ¬ (P ≤ x + j ∧ x + j < P + 584)) :
    Ents W T P (p + 1) (upd a p x) (upd K p k) (put (put m (P + 544 + 16 * p) 8 (byteOf x)) (P + 552 + 16 * p) 8 (byteOf k.toNat)) := by
  refine ⟨by omega, fun i hi => ?_, fun i hi => ?_⟩
  · by_cases c : i = p
    · subst c; rw [upd_same, upd_same]; exact ⟨by rw [le_out (by omega), le_put (by omega)], le_put k.isLt, hx⟩
    · rw [upd_ne (by omega), upd_ne (by omega)]
      obtain ⟨h1, h2, h3⟩ := E.row i (by omega)
      exact ⟨by rw [le_out (by omega), le_out (by omega), h1], by rw [le_out (by omega), le_out (by omega), h2], h3⟩
  · by_cases c : i = p
    · subst c; rw [upd_same, upd_same]; exact rd
    · rw [upd_ne (by omega), upd_ne (by omega)]; exact E.rd i (by omega)

/-! ### The beginning -/
/-- What `histAsm` is called with. `X` is the scratch buffer, of which it uses 65536 bytes from the first multiple of 64 on. -/
structure Args (W : World) (T P D A n X : Nat) (m : Nat → Byte) : Prop where
  a0 : W.args 0 = D
  a1 : W.args 1 = A
  a2 : W.args 2 = n
  a3 : W.args 3 = X
  hT : T = 64 * ((X + 63) / 64)
  n0 : 0 < n
  own : Own W T P
  hs : Heads W T P D
  rd : ∀ a w, A ≤ a → a + w ≤ A + n → 0 < w → Rd W a w
  scr : A + n ≤ T ∨ T + 65536 ≤ A
  frm : A + n ≤ P ∨ P + 584 ≤ A
  dst : A + n ≤ D ∨ D + 1024 ≤ A
  top : A + n < 281474976710656
  tab : Rd W (W.glob 0) 64
  tabs : ∀ i, i < 64 → m (W.glob 0 + i) = turn i
  tfrm : W.glob 0 + 64 ≤ P ∨ P + 584 ≤ W.glob 0
/-- The source is what the rows in the frame pick, and `N` whole rows from `B` on. -/
def Split (A n B N p : Nat) (a : Nat → Nat) (K : Nat → BitVec 64) (m : Nat → Byte) : Prop :=
  ∀ c, sum (fun i => masked m (a i) (K i) c) p + times (fun i => m (B + i)) (64 * N) c = times (fun i => m (A + i)) n c
theorem tern_ones {x y z x' y' z' : BitVec 512} : AMD64.ternlog 255 x y z = AMD64.ternlog 255 x' y' z' := by
  apply BitVec.eq_of_getLsbD_eq; intro i hi
  have : ∀ a b c : Bool, (255 : BitVec 8).getLsbD (4 * a.toNat + 2 * b.toNat + c.toNat) = true := by decide
  rw [logic_bit hi, logic_bit hi, this, this]
theorem setup_ok {X : Nat} (G : Args W T P D A n X m0) {s : St} (E : Ents W T P p a K s.m) (k : ∀ i, ¬ (P ≤ i ∧ i < P + 584) → s.m i = m0 i) (sp : Split A n B N p a K m0) (dx : s.dx = T) (t2 : s.t2 = P) (si : s.si = N) (bx : s.bx = B) (r8 : s.r8 = p)
    (al : B % 64 = 0) (top : B < 281474976710656) (hB : 0 < N → A ≤ B ∧ B + 64 * N ≤ A + n) (q : ∀ u, (∀ c, c < 256 → le u.m (D + 4 * c) 4 = (le m0 (D + 4 * c) 4 + times (fun i => m0 (A + i)) n c) % W32) → Q u) :
    Run code W Q (code .histsetup) s := by
  have I := G.own; have H := G.hs; have t := G.top; have topP := I.top; have few := E.few; have f1 := G.scr; have f2 := G.frm; have f3 := G.dst; have h2 := H.frm
  have hN : 64 * N ≤ A + n := by omega
  uc
  zo I.frm _ 8 (by omega) (by omega) (by decide)
  x1; x1; x1; x1; z1; x1; z1; x1; z1; x1; z1
  zo G.tab
  z1
  x1; z1; x1; z1; x1; z1
  rw [t2, r8]
  have k1 : ∀ i, ¬ (P ≤ i ∧ i < P + 584) → put s.m (P + 576) 8 (byteOf p) i = m0 i := fun i hi => by rw [put_out (by omega), k i hi]
  refine .jmp (rounds_ok I H G.a0 N (p := p) (a := a) (K := K) (B := B) rfl ⟨⟨few, fun i hi => ?_, E.rd⟩, le_put (by omega)⟩ ⟨fun x w h1 h2 h3 => G.rd x w (by omega) (by omega) h3, al, fun h => by omega, fun h => by omega, by omega⟩ (fun h => by omega) dx rfl si bx
    (fun h => ?_) ?_ (fun c hc => ?_) q)
  · obtain ⟨x1, x2, x3⟩ := E.row i hi
    exact ⟨by rw [le_out (by omega), x1], by rw [le_out (by omega), x2], x3⟩
  · dsimp only; omega
  · refine ⟨by dsimp only; zv, by dsimp only; zv; exact tern_ones, by dsimp only; zv, by dsimp only; zv, by dsimp only; zv, by dsimp only; zv, by dsimp only; zv, fun i hi => ?_, by dsimp only; zv⟩
    dsimp only; zv
    have := G.tfrm
    rw [el_vec hi, ite_eq_left hi, Nat.add_zero, k1 _ (by omega), G.tabs i hi]
  · dsimp only
    rw [← sp c, le_congr (m' := m0) (y := D + 4 * c) fun j hj => k1 _ (by omega), sum_congr (g := fun i => masked m0 (a i) (K i) c) fun i hi => masked_congr fun j hj h => k1 _ (E.rd i hi j hj h).2.2]
    rw [times_congr (g := fun i => m0 (B + i)) fun i hi => k1 _ (by omega)]
/-- What a mask with all places from `r` up has, and one with those below `t`. -/
theorem low_ok {t i : Nat} (hi : i < 64) : (BitVec.ofNat 64 (2 ^ t - 1)).getLsbD i = decide (i < t) := by
  rw [BitVec.getLsbD_ofNat, Nat.testBit_two_pow_sub_one, decide_eq_true hi, Bool.true_and]
/-- The last row is there, and it may not be whole. `l` bytes are left, from `B` on. -/
theorem last_ok {X l t : Nat} (G : Args W T P D A n X m0) {s : St} (E : Ents W T P p a K s.m) (hp : p < 2) (k : ∀ i, ¬ (P ≤ i ∧ i < P + 584) → s.m i = m0 i) (l0 : 0 < l) (hl : B + l = A + n) (hB : A ≤ B) (al : B % 64 = 0)
    (sp : ∀ c, sum (fun i => masked m0 (a i) (K i) c) p + times (fun i => m0 (B + i)) l c = times (fun i => m0 (A + i)) n c) (dx : s.dx = T) (t2 : s.t2 = P) (si : s.si = (l + 63) / 64) (bx : s.bx = B) (r8 : s.r8 = p)
    (_ht : t = (l - 1) % 64 + 1) (r9 : s.r9 = 2 ^ t - 1) (q : ∀ u, (∀ c, c < 256 → le u.m (D + 4 * c) 4 = (le m0 (D + 4 * c) 4 + times (fun i => m0 (A + i)) n c) % W32) → Q u) : Run code W Q (code .histnohead) s := by
  have I := G.own; have top := G.top; have topP := I.top; have f1 := G.scr; have f2 := G.frm
  have lt : (2 : Nat) ^ t < 2 ^ 64 ∨ t = 64 := by
    rcases Nat.lt_or_ge t 64 with h | h
    · exact .inl (Nat.pow_lt_pow_right (by decide) h)
    · exact .inr (by omega)
  have p0 : 0 < 2 ^ t := Nat.pow_pos (by decide)
  uc; x1; xj c
  · have t64 : t = 64 := by
      rcases lt with h | h
      · rw [r9] at c; have : (2 : Nat) ^ 64 = 18446744073709551616 := by decide
        omega
      · exact h
    exact setup_ok (N := (l + 63) / 64) G E k (fun x => by rw [show 64 * ((l + 63) / 64) = l by omega]; exact sp x) dx t2 si bx r8 al (by omega) (fun _ => by omega) q
  · have t64 : t < 64 := by
      rcases lt with h | h
      · have := Nat.pow_lt_pow_iff_right (a := 2) (n := t) (m := 64) (by decide); omega
      · rw [r9, h] at c; exact absurd rfl c
    obtain ⟨N, hN⟩ : ∃ N, (l + 63) / 64 = N + 1 := ⟨(l + 63) / 64 - 1, by omega⟩
    have hl' : l = 64 * N + t := by omega
    have r9lt : 2 ^ t - 1 < W64 := by have : (2 : Nat) ^ 64 = 18446744073709551616 := by decide
                                      omega
    x1; x1; x1; x1; x1; x1
    zo I.frm _ 8 (by omega) (by omega) (by decide)
    zo I.frm _ 8 (by omega) (by omega) (by decide)
    x1
    have bits : ∀ j, j < 64 → (BitVec.ofNat 64 (2 ^ t - 1)).getLsbD j = decide (0 ≤ j ∧ j < t) := fun j hj => by
      rw [low_ok hj]; exact decide_eq_decide.mpr (by omega)
    have E' := E.push hp (x := B + 64 * N) (k := BitVec.ofNat 64 (2 ^ t - 1)) (by omega) fun j hj h => by
      rw [bits j hj, decide_eq_true_eq] at h
      exact ⟨G.rd _ 1 (by omega) (by omega) (by decide), by omega, by omega⟩
    rw [BitVec.toNat_ofNat, Nat.mod_eq_of_lt (show 2 ^ t - 1 < 2 ^ 64 from r9lt)] at E'
    have em : put (put s.m (P + 544 + 16 * p) 8 (byteOf (B + 64 * N))) (P + 552 + 16 * p) 8 (byteOf (2 ^ t - 1)) =
        put (put s.m (s.t2 + s.r8 * 2 ^ 4 + 544) 8 (byteOf ((s.si - 1) * 2 ^ 6 + s.bx))) (s.t2 + s.r8 * 2 ^ 4 + 552) 8 (byteOf s.r9) := by
      rw [r9, t2, r8, si, bx, hN, show P + p * 2 ^ 4 + 544 = P + 544 + 16 * p by omega, show P + p * 2 ^ 4 + 552 = P + 552 + 16 * p by omega, show (N + 1 - 1) * 2 ^ 6 + B = B + 64 * N by omega]
    rw [em] at E'
    refine .jmp (setup_ok (N := N) (p := p + 1) (a := upd a p (B + 64 * N)) (K := upd K p (BitVec.ofNat 64 (2 ^ t - 1))) G E' (fun i hi => by dsimp only; rw [put_out (by omega), put_out (by omega), k i hi]) (fun x => ?_) dx t2 (by dsimp only; omega) bx (by dsimp only; omega) al (by omega) (fun _ => by omega) q)
    rw [sum_upd, masked_range (Nat.zero_le t) (by omega) bits, ← sp x, hl', times_add]; simp only [Nat.add_zero, Nat.sub_zero, ← Nat.add_assoc]; omega
theorem all_mod {t : Nat} (h : t ≤ 64) : (2 ^ 64 - 1) % 2 ^ t = 2 ^ t - 1 := by
  have e : (2 : Nat) ^ 64 = 2 ^ t * 2 ^ (64 - t) := by rw [← Nat.pow_add]; congr 1; omega
  have p : 0 < 2 ^ t := Nat.pow_pos (by decide)
  have r : 0 < 2 ^ (64 - t) := Nat.pow_pos (by decide)
  obtain ⟨k, hk⟩ : ∃ k, 2 ^ (64 - t) = k + 1 := ⟨2 ^ (64 - t) - 1, by omega⟩
  rw [e, hk, Nat.mul_add, Nat.mul_one, show 2 ^ t * k + 2 ^ t - 1 = (2 ^ t - 1) + 2 ^ t * k by omega, Nat.add_mul_mod_self_left, Nat.mod_eq_of_lt (by omega)]
/-- **`histAsm` adds how often each byte is in the source to `h`.** -/
theorem hist_ok {X : Nat} (G : Args W T P D A n X m0) {s : St} (hm : s.m = m0) (t2 : s.t2 = P) (q : ∀ u, (∀ c, c < 256 → le u.m (D + 4 * c) 4 = (le m0 (D + 4 * c) 4 + times (fun i => m0 (A + i)) n c) % W32) → Q u) :
    Run code W Q (code .entry) s := by
  have I := G.own; have top := G.top; have topP := I.top; have f1 := G.scr; have f2 := G.frm; have hT := G.hT; have n0 := G.n0
  uc
  x1; x1; x1; rw [G.a1, G.a2, G.a3]
  x1; x1; rw [and_top (by omega), ← hT]
  x1; x1; rw [and_top (by omega)]
  x1; x1; x1; z1; x1; x1; x1; x1; x1; x1; x1; x1; x1
  obtain ⟨o, ho⟩ : ∃ o, o = A % 64 := ⟨_, rfl⟩
  obtain ⟨B, hB⟩ : ∃ B, B = 64 * (A / 64) := ⟨_, rfl⟩
  obtain ⟨t, ht⟩ : ∃ t, t = (n + o - 1) % 64 + 1 := ⟨_, rfl⟩
  have oB : A = B + o ∧ o < 64 ∧ B % 64 = 0 := by omega
  have t64 : 0 < t ∧ t ≤ 64 := by omega
  rw [← ho, ← hB, ← ht, Nat.mod_eq_of_lt oB.2.1, Nat.mod_eq_of_lt (show t < 256 by omega), show 18446744073709551615 = 2 ^ 64 - 1 from rfl, all_mod t64.2, show 2 ^ 64 - 1 = 18446744073709551615 from rfl]
  obtain ⟨hm', e1⟩ : ∃ h, h = 18446744073709551615 * 2 ^ o % W64 := ⟨_, rfl⟩
  have hl : hm' < W64 := by rw [e1]; exact Nat.mod_lt _ (by decide)
  have hb : ∀ j, j < 64 → (BitVec.ofNat 64 hm').getLsbD j = decide (o ≤ j) := fun j hj => by
    rw [e1, show BitVec.ofNat 64 (18446744073709551615 * 2 ^ o % W64) = BitVec.ofNat 64 (18446744073709551615 * 2 ^ o) from BitVec.eq_of_toNat_eq (by simp only [BitVec.toNat_ofNat, Nat.reducePow, Nat.mod_mod]), high_ok hj]
  rw [← e1]
  have E0 : Ents W T P 0 (fun _ => 0) (fun _ => 0) s.m := ⟨Nat.zero_le _, fun i hi => absurd hi (Nat.not_lt_zero _), fun i hi => absurd hi (Nat.not_lt_zero _)⟩
  have s0 : ∀ c, sum (fun _ => masked m0 0 0 c) 0 = 0 := fun _ => rfl
  clear e1
  xj c
  · have c1 : ¬ (n + o + 63) / 64 = 1 := c
    uc; x1; xj d
    · have o0 : o = 0 := d
      exact last_ok (l := n) (t := t) (p := 0) G E0 (by decide) (fun i _ => by rw [hm]) n0 (by omega) (by omega) oB.2.2 (fun x => by rw [show A = B by omega]; exact Nat.zero_add _) rfl t2 (by dsimp only; rw [o0]) rfl rfl (by rw [ht, o0]; rfl) rfl q
    · have o0 : o ≠ 0 := d
      zo I.frm _ 8 (by omega) (by omega) (by decide)
      zo I.frm _ 8 (by omega) (by omega) (by decide)
      x1; x1; x1; rw [t2]
      have E1 := E0.push (by decide) (x := B) (k := BitVec.ofNat 64 hm') (by omega) fun j hj h => by
        rw [hb j hj, decide_eq_true_eq] at h
        exact ⟨G.rd _ 1 (by omega) (by omega) (by decide), by omega, by omega⟩
      rw [BitVec.toNat_ofNat, Nat.mod_eq_of_lt (show hm' < 2 ^ 64 from hl)] at E1
      refine .jmp (last_ok (l := n + o - 64) (t := t) (B := B + 64) (p := 0 + 1) G E1 (by decide) (fun i hi => by dsimp only; rw [put_out (by omega), put_out (by omega), hm]) (by omega) (by omega) (by omega) (by omega) (fun x => ?_) rfl rfl (by dsimp only; omega) rfl rfl (by omega) rfl q)
      rw [sum_upd, s0, Nat.zero_add, masked_range (l := o) (h := 64) (by omega) (Nat.le_refl _) (fun j hj => by rw [hb j hj]; exact decide_eq_decide.mpr (by omega)), show n = (64 - o) + (n + o - 64) by omega, times_add, oB.1]
      refine congrArg (fun z => times (fun i => m0 (B + o + i)) (64 - o) x + z) ?_
      rw [show 64 - o + (n + o - 64) + o - 64 = n + o - 64 by omega]
      exact times_congr fun i _ => congrArg _ (by omega)
  · have c1 : (n + o + 63) / 64 = 1 := c
    have tn : t = n + o := by omega
    x1
    zo I.frm _ 8 (by omega) (by omega) (by decide)
    have an : hm' &&& (2 ^ t - 1) < W64 := Nat.lt_of_le_of_lt Nat.and_le_left hl
    zo I.frm _ 8 (by omega) (by omega) (by decide)
    x1; x1; rw [t2]
    have bits : ∀ j, j < 64 → (BitVec.ofNat 64 (hm' &&& (2 ^ t - 1))).getLsbD j = decide (o ≤ j ∧ j < t) := fun j hj => by
      have a := hb j hj; have b := low_ok (t := t) hj
      rw [BitVec.getLsbD_ofNat, decide_eq_true hj, Bool.true_and] at a b
      rw [BitVec.getLsbD_ofNat, decide_eq_true hj, Bool.true_and, Nat.testBit_and, a, b]; exact (Bool.decide_and ..).symm
    have E1 := E0.push (by decide) (x := B) (k := BitVec.ofNat 64 (hm' &&& (2 ^ t - 1))) (by omega) fun j hj h => by
      rw [bits j hj, decide_eq_true_eq] at h
      exact ⟨G.rd _ 1 (by omega) (by omega) (by decide), by omega, by omega⟩
    rw [BitVec.toNat_ofNat, Nat.mod_eq_of_lt (show _ < 2 ^ 64 from an)] at E1
    refine .jmp (setup_ok (N := 0) (B := B) (p := 0 + 1) G E1 (fun i hi => by dsimp only; rw [put_out (by omega), put_out (by omega), hm]) (fun x => ?_) rfl rfl rfl rfl rfl oB.2.2 (by omega) (fun h => absurd h (Nat.lt_irrefl _)) q)
    rw [sum_upd, s0, Nat.zero_add, masked_range (l := o) (h := t) (by omega) t64.2 bits, oB.1, show t - o = n by omega]; rfl
end Minlz.Huffman.AVX512.Hist
