import Minlz.Huffman.AMD64.NatGroup
/-! The Huffman encoder: the code of `packAVX2Asm` for codes that follow each other, of 2 to 8 bits: 32 at a time, then 16, and then those that are left. -/
namespace Minlz.Huffman.AMD64.Pack
open Minlz.Asm
set_option linter.unusedSimpArgs false
variable {W : World} {Q : St → Prop} {c' : List (Ln Lab)} {m0 : Nat → Byte} {D S T n d z base q : Nat} {c : Nat → Byte}

/-! ### The stores -/
/-- The register with the codes. -/
def vreg (d : Nat) : X := if d = 8 then .x1 else .x2
/-- How many bytes may be written for `z` codes. It can be more than they have. -/
def span (d z : Nat) : Nat := if z = 32 then (if d = 4 then 16 else if d = 8 then 32 else 2 * d + 16) else 2 * d
def storeI (d z : Nat) : List (Ln Lab) :=
  if z = 32 then
    if d = 8 then [.i (.sty ⟨.ax, none, 0, 0, .x1⟩ .x1)] else .i (.avx2 (.sto 16 ⟨.ax, none, 0, 0, .x1⟩ .x2)) :: if d = 4 then [] else [.i (.avx2 (.sth ⟨.ax, none, 2 * d, 0, .x1⟩ .x2))]
  else if d = 8 then [.i (.avx2 (.sto 16 ⟨.ax, none, 0, 0, .x1⟩ .x1))] else if d = 4 then [.i (.avx2 (.sto 8 ⟨.ax, none, 0, 0, .x1⟩ .x2))] else if d = 2 then [.i (.avx2 (.sto 4 ⟨.ax, none, 0, 0, .x1⟩ .x2))]
  else let w := if d = 3 then 4 else 8
    [.i (.avx2 (.sto w ⟨.ax, none, 0, 0, .x1⟩ .x2)), .i (.avx2 (.shb (2 * d - w) .x2 .x2)), .i (.avx2 (.sto w ⟨.ax, none, 2 * d - w, 0, .x1⟩ .x2))]
/-- What the code for a group leaves alone. -/
structure Fr (d : Nat) (s u : St) : Prop where
  r : ∀ r, u.get r = s.get r
  x0 : u.x0 = s.x0
  x1 : d ≠ 8 → u.x1 = s.x1
/-- The codes are in memory. -/
structure Sto (d z : Nat) (c : Nat → Byte) (s u : St) : Prop where
  new : ∀ i, i < 2 * d * (z / 16) → u.m (s.ax + i) = nbyte d c i
  keep : ∀ a, a < s.ax ∨ s.ax + span d z ≤ a → u.m a = s.m a
theorem stores_ok (h2 : 2 ≤ d) (h7 : d ≤ 7) (hz : z = 32 ∨ z = 16) {s0 s : St} (f : Fr d s0 s) (fm : s.m = s0.m) (wr : ∀ a l, s0.ax ≤ a → a + l ≤ s0.ax + span d z → 0 < l → Wr W a l) (top : s0.ax + 64 < W64) (M : Made d z c s.x2)
    (g : ∀ u, Fr d s0 u → Sto d z c s0 u → Run code W Q c' u) : Run code W Q (storeI d z ++ c') s := by
  have ax : s.ax = s0.ax := f.r .ax
  have sp : span d z ≤ 64 := by unfold span; repeat' split
                                all_goals omega
  have ea : ∀ (u : St) o, u.ax = s0.ax → o ≤ 16 → u.ea ⟨.ax, none, o, 0, .x1⟩ = s0.ax + o := fun u o h ho => by dsimp only [St.ea, St.get, St.idx, Sc.mul]; omega
  unfold storeI Made at *
  rcases hz with rfl | rfl
  · rw [ite_eq_left rfl, ite_eq_right (by omega)]
    unfold span at wr; rw [ite_eq_left rfl] at wr
    refine .i (by dsimp only [ok, Y.ok]; rw [ea _ _ ax (by omega)]; exact wr _ _ (by omega) (by repeat' split
                                                                                                all_goals omega) (by decide)) ?_
    dsimp only [next, Y.next]; rw [ea _ _ ax (by omega), Nat.add_zero, fm]
    by_cases d4 : d = 4
    · subst d4; rw [ite_eq_left rfl]; rw [ite_eq_left rfl] at M
      refine g _ ⟨fun r => (show _ = s.get r by cases r <;> rfl).trans (f.r r), f.x0, f.x1⟩ ⟨fun i hi => ?_, fun a ha => put_out (by unfold span at ha; simpa using ha)⟩
      have hi : i < 16 := hi
      dsimp only; unfold put; rw [ite_eq_left (by omega), Nat.add_sub_cancel_left]; exact M i hi
    · rw [ite_eq_right d4]; rw [ite_eq_right d4] at M; rw [ite_eq_right d4, ite_eq_right (by omega)] at wr
      refine .i (by dsimp only [ok, Y.ok]; rw [ea _ _ ax (by omega)]; exact wr _ _ (by omega) (by omega) (by decide)) ?_
      dsimp only [next, Y.next]; rw [ea _ _ ax (by omega)]
      refine g _ ⟨fun r => (show _ = s.get r by cases r <;> rfl).trans (f.r r), f.x0, f.x1⟩ ⟨fun i hi => ?_, fun a ha => ?_⟩
      · have hi : i < 4 * d := by omega
        dsimp only
        by_cases q : i < 2 * d
        · rw [put_out (by omega)]; unfold put; rw [ite_eq_left (by omega), Nat.add_sub_cancel_left]
          have := M 0 i (by omega) q; simpa using this
        · unfold put; rw [ite_eq_left (by omega), show 16 + (s0.ax + i - (s0.ax + 2 * d)) = 16 * 1 + (i - 2 * d) by omega]
          exact (M 1 _ (by omega) (by omega)).trans (congrArg _ (by omega))
      · unfold span at ha; rw [ite_eq_left rfl, ite_eq_right d4, ite_eq_right (by omega)] at ha
        dsimp only; rw [put_out (by omega), put_out (by omega)]
  · rw [ite_eq_right (by decide), ite_eq_right (by omega)]
    unfold span at wr; rw [ite_eq_right (by decide)] at wr
    have fin : ∀ w (v : Nat → Byte) (u : St), 2 * d ≤ 16 → w = 2 * d → (∀ i, i < 2 * d → v i = nbyte d c i) → (∀ r, u.get r = s0.get r) → u.x0 = s0.x0 → (d ≠ 8 → u.x1 = s0.x1) → u.m = put s0.m s0.ax w v → Run code W Q c' u := fun w v u _ hw hv h1 h2 h3 hm => by
      subst hw
      refine g u ⟨h1, h2, h3⟩ ⟨fun i hi => ?_, fun a ha => ?_⟩
      · have hi : i < 2 * d := by omega
        rw [hm]; unfold put; rw [ite_eq_left (by omega), Nat.add_sub_cancel_left]; exact hv i hi
      · unfold span at ha; rw [ite_eq_right (by decide)] at ha; rw [hm]; exact put_out (by omega)
    have M' : ∀ i, i < 2 * d → s.x2 i = nbyte d c i := fun i hi => by
      by_cases d4 : d = 4
      · subst d4; rw [ite_eq_left rfl] at M; exact M i hi
      · rw [ite_eq_right d4] at M; have := M 0 i (by omega) hi; simpa using this
    have one : ∀ w, w = 2 * d → Run code W Q ([.i (.avx2 (.sto w ⟨.ax, none, 0, 0, .x1⟩ .x2))] ++ c') s := fun w hw => by
      refine .i (by dsimp only [ok, Y.ok]; rw [ea _ _ ax (by omega)]; exact wr _ _ (by omega) (by omega) (by omega)) ?_
      dsimp only [next, Y.next]; rw [ea _ _ ax (by omega), Nat.add_zero, fm]
      exact fin w s.x2 _ (by omega) hw M' (fun r => (show _ = s.get r by cases r <;> rfl).trans (f.r r)) f.x0 f.x1 rfl
    by_cases d4 : d = 4
    · rw [ite_eq_left d4]; exact one 8 (by omega)
    · rw [ite_eq_right d4]
      by_cases d2 : d = 2
      · rw [ite_eq_left d2]; exact one 4 (by omega)
      · rw [ite_eq_right d2]
        have w4 : (if d = 3 then 4 else 8) ≤ 2 * d ∧ 2 * d ≤ 2 * (if d = 3 then 4 else 8) ∧ 0 < (if d = 3 then 4 else 8) ∧ (if d = 3 then 4 else 8) ≤ 8 := by split <;> omega
        dsimp only
        generalize (if d = 3 then 4 else 8) = w at *
        refine .i (by dsimp only [ok, Y.ok]; rw [ea _ _ ax (by omega)]; exact wr _ _ (by omega) (by omega) (by omega)) (.i trivial ?_)
        dsimp only [next, Y.next, St.setx, St.getx]; rw [ea _ _ ax (by omega), Nat.add_zero, fm]
        refine .i (by dsimp only [ok, Y.ok]; rw [ea _ _ ax (by omega)]; exact wr _ _ (by omega) (by omega) (by omega)) ?_
        dsimp only [next, Y.next, St.setx, St.getx]; rw [ea _ _ ax (by omega)]
        refine fin (2 * d) s.x2 _ (by omega) rfl M' (fun r => (show _ = s.get r by cases r <;> rfl).trans (f.r r)) f.x0 f.x1 ?_
        exact put_two (by omega) (by omega) (fun x hx => rfl) (fun x hx => by rw [ite_eq_left (by omega)]; exact congrArg _ (by omega)) (by omega)

/-! ### The code -/
/-- The labels: the start; the loops for 32 and 16 codes, with the test before the second one; the last codes, with the exact load and store; and the end. -/
structure NL where
  (st n32 n16 lp pt l8 l4 l2 l1 ld s8 s4 s2 sd en : Lab)
def nl : Nat → NL
  | 2 => ⟨.packd2v128end, .packd2nat32, .packd2nat16, .packd2nat16loop, .packd2natpart, .packd2natld22lt8, .packd2natld22lt4, .packd2natld22lt2, .packd2natld22one, .packd2natld22done, .packd2natst23lt8, .packd2natst23lt4, .packd2natst23lt2, .packd2natst23done, .packd2natend⟩
  | 3 => ⟨.packd3v128end, .packd3nat32, .packd3nat16, .packd3nat16loop, .packd3natpart, .packd3natld24lt8, .packd3natld24lt4, .packd3natld24lt2, .packd3natld24one, .packd3natld24done, .packd3natst25lt8, .packd3natst25lt4, .packd3natst25lt2, .packd3natst25done, .packd3natend⟩
  | 4 => ⟨.packd4v128end, .packd4nat32, .packd4nat16, .packd4nat16loop, .packd4natpart, .packd4natld26lt8, .packd4natld26lt4, .packd4natld26lt2, .packd4natld26one, .packd4natld26done, .packd4natst27lt8, .packd4natst27lt4, .packd4natst27lt2, .packd4natst27done, .packd4natend⟩
  | 5 => ⟨.packd5v128end, .packd5nat32, .packd5nat16, .packd5nat16loop, .packd5natpart, .packd5natld28lt8, .packd5natld28lt4, .packd5natld28lt2, .packd5natld28one, .packd5natld28done, .packd5natst29lt8, .packd5natst29lt4, .packd5natst29lt2, .packd5natst29done, .packd5natend⟩
  | 6 => ⟨.packd6v128end, .packd6nat32, .packd6nat16, .packd6nat16loop, .packd6natpart, .packd6natld30lt8, .packd6natld30lt4, .packd6natld30lt2, .packd6natld30one, .packd6natld30done, .packd6natst31lt8, .packd6natst31lt4, .packd6natst31lt2, .packd6natst31done, .packd6natend⟩
  | 7 => ⟨.packd7v128end, .packd7nat32, .packd7nat16, .packd7nat16loop, .packd7natpart, .packd7natld32lt8, .packd7natld32lt4, .packd7natld32lt2, .packd7natld32one, .packd7natld32done, .packd7natst33lt8, .packd7natst33lt4, .packd7natst33lt2, .packd7natst33done, .packd7natend⟩
  | _ => ⟨.packd8, .packd8nat32, .packd8nat16, .packd8nat16loop, .packd8natpart, .packd8natld34lt8, .packd8natld34lt4, .packd8natld34lt2, .packd8natld34one, .packd8natld34done, .packd8natst35lt8, .packd8natst35lt4, .packd8natst35lt2, .packd8natst35done, .packd8natend⟩
/-- Are the stores of 32 codes no longer than the codes? If not, there is a limit, in `bx`. -/
def Tight (d : Nat) : Prop := d = 4 ∨ d = 8
instance : Decidable (Tight d) := inferInstanceAs (Decidable (_ ∨ _))
/-- `z` codes. -/
def groupI (d z : Nat) (c' : List (Ln Lab)) : List (Ln Lab) :=
  (if z = 32 then .i (.ldy (vreg d) ⟨.cx, none, 0, 0, .x1⟩) else .i (.ldz (vreg d) ⟨.cx, none, 0, 0, .x1⟩)) :: .i (.avx2 (.bin .subs z (vreg d) (vreg d) .x0)) ::
    (coreI d z .x3 ++ (storeI d z ++ (.i (.add .q .cx .cx (.i z)) :: .i (.add .q .ax .ax (.i (2 * d * (z / 16)))) :: .i (.avx2 (.subs .dx z)) :: .i (.cmp .q .dx (.i z)) :: c')))
def ldR (d : Nat) : LdR := ⟨.di, .cx, .dx, .bx, .si, vreg d, if d = 8 then .x2 else .x3, 53248⟩
def stR (d : Nat) : StR := ⟨.di, .ax, .cx, .si, .bx, vreg d, .x0, 53248⟩
def cntI (d : Nat) : List (Ln Lab) := if d = 8 then [.i (.mov .q .cx (.r .dx))] else [.i (.avx2 (.muli .cx .dx d)), .i (.add .q .cx .cx (.i 7)), .i (.avx2 (.shr .cx 3))]
structure NatCode (d : Nat) (l : NL) : Prop where
  st : code l.st = .i (.tst .q .dx) :: .jcc .e l.en :: ((if d = 8 then [] else [.i (.ldy .x1 ⟨.di, none, natOff d, 0, .x1⟩)]) ++ .i (.cmp .q .dx (.i 32)) :: .jcc .b l.n16 ::
    ((if Tight d then [] else [.i (.avx2 (.muli .bx .dx d)), .i (.add .q .bx .bx (.i 7)), .i (.avx2 (.shr .bx 3)), .i (.add .q .bx .bx (.r .ax)), .i (.avx2 (.subs .bx (2 * d + 16)))]) ++ [.jmp l.n32]))
  n32 : code l.n32 = (if Tight d then [] else [.i (.cmp .q .ax (.r .bx)), .jcc .a l.n16]) ++ groupI d 32 [.jcc .ae l.n32, .jmp l.n16]
  n16 : code l.n16 = [.i (.cmp .q .dx (.i 16)), .jcc .b l.pt, .jmp l.lp]
  lp : code l.lp = groupI d 16 [.jcc .ae l.lp, .jmp l.pt]
  pt : code l.pt = .i (.tst .q .dx) :: .jcc .e l.en :: AMD64.ldI (ldR d) l.l8 l.ld
  load : Load code (ldR d) l.l8 l.l4 l.l2 l.l1 l.ld
  ld : code l.ld = .i (.avx2 (.bin .subs 16 (vreg d) (vreg d) .x0)) :: (coreI d 16 .x0 ++ (cntI d ++ AMD64.stI (stR d) l.s8 l.sd))
  store : Store code (stR d) l.s8 l.s4 l.s2 l.sd
  sd : code l.sd = [.jmp l.en]
  en : code l.en = [.jmp .packdone]
set_option maxRecDepth 4000 in
theorem natCode (h2 : 2 ≤ d) (h8 : d ≤ 8) : NatCode d (nl d) := by
  obtain rfl | rfl | rfl | rfl | rfl | rfl | rfl : d = 2 ∨ d = 3 ∨ d = 4 ∨ d = 5 ∨ d = 6 ∨ d = 7 ∨ d = 8 := by omega
  all_goals exact ⟨rfl, rfl, rfl, rfl, rfl, ⟨rfl, rfl, rfl, rfl⟩, rfl, ⟨rfl, rfl, rfl⟩, rfl, rfl⟩

/-! ### What is known -/
/-- The codes, and zeros after them. -/
def codz (m0 : Nat → Byte) (S n base j : Nat) : Byte := if j < n then cod m0 S base j else 0
/-- What `avx2EncTab` holds for `packAVX2Asm`: the rows for each number of bits, the table that moves bytes, and the masks for vertical codes. -/
structure PackOk (t : Nat → Byte) : Prop where
  rows : ∀ d, d < 8 → 2 ≤ d → NatRows d t
  shift : ∀ i, i < 48 → t (53248 + i) = shiftTab i
  masks : ∀ k, k < 8 → ∀ l, Masked l k → ∀ i, i < 32 → t (mask l k + i) = maskByte l k
/-- `n` ranks at `S`, from `base` on and `2^d` of them, and room for their codes at `D`, which is not at the very start of memory. -/
structure NIn (W : World) (m0 : Nat → Byte) (D S T n d base : Nat) : Prop where
  hd : 2 ≤ d ∧ d ≤ 8
  rd : ∀ a l, S ≤ a → a + l ≤ S + n → Rd W a l
  buf : W.lo ≤ D ∧ D + (n * d + 7) / 8 ≤ W.hi
  top : S + n < 281474976710656 ∧ D + (n * d + 7) / 8 < 281474976710656 ∧ T + 54688 < 281474976710656
  low : 12 ≤ D
  apart : (S + n ≤ D ∨ D + (n * d + 7) / 8 ≤ S) ∧ (T + 54688 ≤ D ∨ D + (n * d + 7) / 8 ≤ T)
  ro : ∀ i w, i + w ≤ 54688 → W.ro (T + i) w
  tab : PackOk fun i => m0 (T + i)
  bs : base < 256
  codes : ∀ j, j < n → (m0 (S + j)).toNat < base + 2 ^ d
theorem NIn.rows (I : NIn W m0 D S T n d base) (h : d ≠ 8) : NatRows d fun i => m0 (T + i) := I.tab.rows d (by have := I.hd; omega) I.hd.1
theorem NIn.shift (I : NIn W m0 D S T n d base) (i : Nat) (h : i < 48) : m0 (T + 53248 + i) = shiftTab i := by rw [Nat.add_assoc]; exact I.tab.shift i h
theorem NIn.wr (I : NIn W m0 D S T n d base) (a l : Nat) (h1 : D ≤ a) (h2 : a + l ≤ D + (n * d + 7) / 8) (_ : 0 < l) : Wr W a l := by have := I.buf; exact .inl (by omega)
/-- `16 q` codes are done. -/
structure NAt (m0 : Nat → Byte) (D S T n d base q : Nat) (s : St) : Prop where
  ax : s.ax = D + 2 * (q * d)
  cx : s.cx = S + 16 * q
  di : s.di = T
  dx : s.dx + 16 * q = n
  x0 : ∀ j, j < 32 → s.x0 j = BitVec.ofNat 8 base
  x1 : d ≠ 8 → ∀ j, j < 32 → s.x1 j = natTab d 0 j
  out : ∀ i, i < 2 * (q * d) → s.m (D + i) = nbyte d (codz m0 S n base) i
  keep : ∀ a, a < D ∨ D + (n * d + 7) / 8 ≤ a → s.m a = m0 a
theorem NAt.fl {s : St} (h : NAt m0 D S T n d base q s) {z c l : Option Bool} : NAt m0 D S T n d base q { s with zf := z, cf := c, lf := l } := ⟨h.ax, h.cx, h.di, h.dx, h.x0, h.x1, h.out, h.keep⟩
theorem codz_lt (I : NIn W m0 D S T n d base) (j : Nat) : (codz m0 S n base j).toNat < 2 ^ d := by
  have p := Nat.two_pow_pos d
  unfold codz; split
  · next h => have := I.codes j h; rw [BitVec.toNat_ofNat]; exact Nat.lt_of_le_of_lt (Nat.mod_le _ _) (by omega)
  · exact p
/-- The code that makes the bytes, with the register that has the codes. -/
theorem made_ok (I : NIn W m0 D S T n d base) {t : X} (ht : t = .x3 ∨ t = .x0) (hz : z = 32 ∨ z = 16) {s : St} (di : s.di = T) (x1 : d ≠ 8 → ∀ j, j < 32 → s.x1 j = natTab d 0 j) (keep : ∀ i, i < 54688 → s.m (T + i) = m0 (T + i))
    (hx : ∀ j, j < z → s.getx (vreg d) j = codz m0 S n base (16 * q + j))
    (g : ∀ u, (∀ r, u.get r = s.get r) → u.m = s.m → (t = .x3 → u.x0 = s.x0) → (d ≠ 8 → u.x1 = s.x1) → (d = 8 → ∀ i, i < z → u.x1 i = nbyte 8 (fun j => codz m0 S n base (16 * q + j)) i) → (d ≠ 8 → Made d z (fun j => codz m0 S n base (16 * q + j)) u.x2) → Run code W Q c' u) :
    Run code W Q (coreI d z t ++ c') s := by
  have hd := I.hd; have top := I.top
  by_cases d8 : d = 8
  · subst d8
    unfold coreI; rw [ite_eq_left rfl]
    exact g s (fun _ => rfl) rfl (fun _ => rfl) (fun _ => rfl) (fun _ i hi => by rw [nbyte8]; exact hx i hi) fun h => absurd rfl h
  · have hx : ∀ j, j < z → s.x2 j = codz m0 S n base (16 * q + j) := by unfold vreg at hx; rw [ite_eq_right d8] at hx; exact hx
    refine core_ok ht (c := fun j => codz m0 S n base (16 * q + j)) ⟨by omega, hz, by rw [di]; exact I.ro, by omega, fun r hr hr' j hj => ?_, fun j hj => x1 d8 j (by omega), hx, fun j _ => codz_lt I _⟩ fun F R M => ?_
    · dsimp only; rw [di, keep _ (by have := natOff_le d (by omega); omega)]; exact I.rows d8 r hr hr' j hj
    · refine g _ (fun r => get_setx.trans get_setx) (m_setx.trans m_setx) (fun h => by subst h; rfl) (fun _ => by rcases ht with rfl | rfl <;> rfl) (fun h => absurd h d8) fun _ => ?_
      rw [show ((s.setx t F).setx .x2 R).x2 = R from rfl]; exact M
theorem NIn.fits (I : NIn W m0 D S T n d base) {k : Nat} (h : 16 * k ≤ n) : 2 * (k * d) ≤ (n * d + 7) / 8 := by
  have := Nat.mul_le_mul_right d h; rw [Nat.mul_assoc] at this; omega
theorem group_ok (I : NIn W m0 D S T n d base) (hz : z = 32 ∨ z = 16) {s : St} (A : NAt m0 D S T n d base q s) (hn : z ≤ s.dx) (room : 2 * (q * d) + span d z ≤ (n * d + 7) / 8)
    (g : ∀ u, NAt m0 D S T n d base (q + z / 16) u → u.bx = s.bx → u.cf = some (decide (u.dx < z)) → Run code W Q c' u) : Run code W Q (groupI d z c') s := by
  have hd := I.hd; have top := I.top; have ap := I.apart
  obtain ⟨ax, cx, di, dx, x0, x1, out, keep⟩ := A
  have ld : ∀ F : Nat → Byte, (∀ j, j < z → F j = s.m (s.cx + j)) → Run code W Q (.i (.avx2 (.bin .subs z (vreg d) (vreg d) .x0)) ::
    (coreI d z .x3 ++ (storeI d z ++ (.i (.add .q .cx .cx (.i z)) :: .i (.add .q .ax .ax (.i (2 * d * (z / 16)))) :: .i (.avx2 (.subs .dx z)) :: .i (.cmp .q .dx (.i z)) :: c')))) (s.setx (vreg d) F) := fun F hF => by
    have v0 : (s.setx (vreg d) F).getx .x0 = s.x0 := by unfold vreg; split <;> rfl
    refine bin_ok fun G hG => ?_
    rw [setx_setx, getx_setx, v0] at *
    have fr : ∀ r, (s.setx (vreg d) G).get r = s.get r := fun r => get_setx
    have fm : (s.setx (vreg d) G).m = s.m := m_setx
    have f0 : (s.setx (vreg d) G).x0 = s.x0 := by unfold vreg; split <;> rfl
    have f1 : d ≠ 8 → (s.setx (vreg d) G).x1 = s.x1 := fun h => by unfold vreg; rw [ite_eq_right h]
    refine made_ok (q := q) I (.inl rfl) hz ((fr .di).trans di) (fun h => by rw [f1 h]; exact x1 h) (fun i hi => by rw [fm]; exact keep _ (by omega)) (fun j hj => ?_) fun u ur um u0 u1 u8 uM => ?_
    · rw [getx_setx, hG j hj]; dsimp only [Yf.op]
      rw [hF j hj, x0 j (by omega), keep _ (by omega), cx, codz, ite_eq_left (by omega), BitVec.toNat_ofNat, Nat.mod_eq_of_lt I.bs, Nat.add_assoc]
    have wr : ∀ a l, s.ax ≤ a → a + l ≤ s.ax + span d z → 0 < l → Wr W a l := fun a l h1 h2 h3 => I.wr a l (by omega) (by omega) h3
    have F1 : Fr d s u := ⟨fun r => (ur r).trans (fr r), (u0 rfl).trans f0, fun h => (u1 h).trans (f1 h)⟩
    have fin : ∀ w, Fr d s w → Sto d z (fun j => codz m0 S n base (16 * q + j)) s w → Run code W Q (.i (.add .q .cx .cx (.i z)) :: .i (.add .q .ax .ax (.i (2 * d * (z / 16)))) :: .i (.avx2 (.subs .dx z)) :: .i (.cmp .q .dx (.i z)) :: c') w := fun w f st => by
      have wax : w.ax = s.ax := f.r .ax; have wcx : w.cx = s.cx := f.r .cx; have wdx : w.dx = s.dx := f.r .dx; have wdi : w.di = s.di := f.r .di; have wbx : w.bx = s.bx := f.r .bx
      have e1 : (q + z / 16) * d = q * d + (z / 16) * d := Nat.add_mul ..
      have e2 : 2 * d * (z / 16) = 2 * (z / 16 * d) := by rw [Nat.mul_assoc, Nat.mul_comm d]
      have le : 2 * d * (z / 16) ≤ 32 := by rcases hz with rfl | rfl <;> omega
      refine .i trivial (.i trivial (.i trivial (.i trivial ?_)))
      dsimp only [next, Y.next, St.set, St.get, St.src, St.fl, Sz.res, Sz.opd]
      refine g _ ⟨?_, ?_, wdi.trans di, ?_, fun j hj => (congrFun f.x0 j).trans (x0 j hj), fun h j hj => (congrFun (f.x1 h) j).trans (x1 h j hj), fun i hi => ?_, fun a ha => (st.keep a (by omega)).trans (keep a ha)⟩ wbx rfl
      · dsimp only; omega
      · dsimp only; omega
      · dsimp only; omega
      · dsimp only
        by_cases c : i < 2 * (q * d)
        · exact (st.keep _ (by omega)).trans (out i c)
        · obtain ⟨k, rfl⟩ : ∃ k, i = 2 * (q * d) + k := ⟨i - 2 * (q * d), by omega⟩
          rw [← nbyte_from (by omega), ← st.new k (by omega), ax]; exact congrArg w.m (by omega)
    by_cases d8 : d = 8
    · subst d8
      have M := u8 rfl
      have uax : u.ax = s.ax := F1.r .ax
      have ea' : u.ea ⟨.ax, none, 0, 0, .x1⟩ = s.ax := by dsimp only [St.ea, St.get, St.idx, Sc.mul]; omega
      have sp : span 8 z = z := by rcases hz with rfl | rfl <;> rfl
      have le : 2 * 8 * (z / 16) = z := by rcases hz with rfl | rfl <;> rfl
      have fin' : Run code W Q (.i (.add .q .cx .cx (.i z)) :: .i (.add .q .ax .ax (.i (2 * 8 * (z / 16)))) :: .i (.avx2 (.subs .dx z)) :: .i (.cmp .q .dx (.i z)) :: c') { u with m := put s.m s.ax z u.x1 } :=
        fin _ ⟨fun r => (show _ = u.get r by cases r <;> rfl).trans (F1.r r), F1.x0, F1.x1⟩ ⟨fun i hi => by dsimp only; unfold put; rw [ite_eq_left (by omega), Nat.add_sub_cancel_left]; exact M i (by omega), fun a ha => put_out (by omega)⟩
      unfold storeI
      rcases hz with rfl | rfl
      · refine .i (by dsimp only [ok]; rw [ea']; exact wr _ _ (by omega) (by omega) (by decide)) ?_
        dsimp only [next]; rw [ea', um, fm]; exact fin'
      · refine .i (by dsimp only [ok, Y.ok]; rw [ea']; exact wr _ _ (by omega) (by omega) (by decide)) ?_
        dsimp only [next, Y.next]; rw [ea', um, fm]; exact fin'
    · exact stores_ok (by omega) (by omega) hz F1 (um.trans fm) wr (by omega) (uM d8) fin
  unfold groupI
  have rd := I.rd s.cx z (by omega) (by omega)
  have ea : s.ea ⟨.cx, none, 0, 0, .x1⟩ = s.cx := by dsimp only [St.ea, St.get, St.idx, Sc.mul]; omega
  rcases hz with rfl | rfl
  · refine .i (by dsimp only [ok]; rw [ea]; exact rd) ?_
    dsimp only [next]; rw [ea]; exact ld _ fun j hj => rfl
  · refine .i (by dsimp only [ok]; rw [ea]; exact rd) ?_
    dsimp only [next]; rw [ea]; exact ld _ fun j hj => ite_eq_left hj

/-! ### All of them -/
/-- All `n` codes are done, and bits after them are zeros. -/
structure NEnd (m0 : Nat → Byte) (D S n d base : Nat) (m : Nat → Byte) : Prop where
  out : ∀ i, i < (n * d + 7) / 8 → m (D + i) = nbyte d (codz m0 S n base) i
  keep : ∀ a, a < D ∨ D + (n * d + 7) / 8 ≤ a → m a = m0 a
variable {l : NL}
theorem en_ok (N : NatCode d l) (g : ∀ s, NEnd m0 D S n d base s.m → Run code W Q (code .packdone) s) {s : St} (E : NEnd m0 D S n d base s.m) : Run code W Q (code l.en) s := by rw [N.en]; exact .jmp (g s E)
theorem done_ok (I : NIn W m0 D S T n d base) (N : NatCode d l) (g : ∀ s, NEnd m0 D S n d base s.m → Run code W Q (code .packdone) s) {s : St} (A : NAt m0 D S T n d base q s) (h : s.dx = 0) : Run code W Q (code l.en) s := by
  have hd := I.hd; have dx := A.dx
  refine en_ok N g ⟨fun i hi => A.out i ?_, A.keep⟩
  have e : n = 16 * q := by omega
  rw [e, Nat.mul_assoc] at hi; omega
theorem pt_ok (I : NIn W m0 D S T n d base) (N : NatCode d l) (g : ∀ s, NEnd m0 D S n d base s.m → Run code W Q (code .packdone) s) {s : St} (A : NAt m0 D S T n d base q s) (h : s.dx < 16) : Run code W Q (code l.pt) s := by
  have hd := I.hd; have top := I.top; have ap := I.apart
  rw [N.pt]
  refine .i trivial ?_
  dsimp only [next, St.fl, St.get, Sz.opd]
  refine Run.br _ rfl (fun c => done_ok I N g A.fl (of_decide_eq_true c)) fun c => ?_
  have c : s.dx ≠ 0 := of_decide_eq_false c
  have A := A.fl (z := some (decide (s.dx = 0))) (c := none) (l := Sz.q.slt s.dx 0)
  replace h : ({ s with zf := some (decide (s.dx = 0)), cf := none, lf := Sz.q.slt s.dx 0 } : St).dx < 16 := h
  replace c : ({ s with zf := some (decide (s.dx = 0)), cf := none, lf := Sz.q.slt s.dx 0 } : St).dx ≠ 0 := c
  generalize ({ s with zf := some (decide (s.dx = 0)), cf := none, lf := Sz.q.slt s.dx 0 } : St) = s at *
  obtain ⟨ax, cx, di, dx, x0, x1, out, keep⟩ := A
  have sh : Shift W s.m (T + 53248) := ⟨fun i w h => by rw [Nat.add_assoc]; exact I.ro _ _ (by omega), fun i hi => (keep _ (by omega)).trans (I.shift i hi), by omega⟩
  have hg : ldR d ∈ LdR.all := by unfold ldR vreg; split <;> decide
  have nx : (ldR d).t ≠ .x0 ∧ (vreg d) ≠ (ldR d).t := by unfold ldR vreg; split <;> decide
  refine load_ok hg N.load (show Shift W s.m (s.di + 53248) by rw [di]; exact sh) (fun a w h1 h2 => I.rd a w (by have h1 : s.cx ≤ a := h1; omega) (by have h2 : a + w ≤ s.cx + s.dx := h2; omega)) (by show s.cx < _; omega) (by show s.dx ≤ 16; omega) fun a b X Y1 z cf lf hX => ?_
  have hX : ∀ j, j < 16 → X j = if j < s.dx then s.m (s.cx + j) else 0 := hX
  rw [N.ld]
  have u0 : ∀ r, r ≠ .bx → r ≠ .si → (loaded (ldR d) s a b X Y1 z cf lf).get r = s.get r := fun r h1 h2 => get_fl.trans (get_setx.trans (get_setx.trans ((get_other h1).trans (get_other h2))))
  have um : (loaded (ldR d) s a b X Y1 z cf lf).m = s.m := (m_setx (s := (((s.set .si b).set .bx a).setx (vreg d) X)) (d := (ldR d).t) (v := Y1)).trans (m_setx.trans (m_set.trans m_set))
  have ux : (loaded (ldR d) s a b X Y1 z cf lf).getx (vreg d) = X := getx_fl.trans ((getx_other nx.2).trans getx_setx)
  have ux0 : (loaded (ldR d) s a b X Y1 z cf lf).x0 = s.x0 := (getx_fl (x := .x0)).trans ((getx_other nx.1.symm).trans ((getx_other (by unfold ldR vreg; dsimp only; split <;> decide)).trans (getx_set.trans getx_set)))
  have ux1 : d ≠ 8 → (loaded (ldR d) s a b X Y1 z cf lf).x1 = s.x1 := fun h => by unfold loaded ldR vreg; simp only [ite_eq_right h]
  generalize loaded (ldR d) s a b X Y1 z cf lf = u at *
  refine bin_ok fun G hG => ?_
  have hG : ∀ j, j < 16 → G j = codz m0 S n base (16 * q + j) := fun j hj => by
    rw [hG j hj, ux]; dsimp only [Yf.op]
    rw [hX j hj, show u.getx .x0 = u.x0 from rfl, ux0, x0 j (by omega), BitVec.toNat_ofNat, Nat.mod_eq_of_lt I.bs]
    unfold codz
    by_cases q' : j < s.dx
    · rw [ite_eq_left q', ite_eq_left (by omega), keep _ (by omega), cx, Nat.add_assoc]
    · rw [ite_eq_right q', ite_eq_right (by omega), show (0 : Byte).toNat = 0 from rfl, Nat.zero_sub]; rfl
  have wm : (u.setx (vreg d) G).m = s.m := m_setx.trans um
  have wr : ∀ r, r ≠ .bx → r ≠ .si → (u.setx (vreg d) G).get r = s.get r := fun r h1 h2 => get_setx.trans (u0 r h1 h2)
  have w1 : d ≠ 8 → (u.setx (vreg d) G).x1 = s.x1 := fun h => (show _ = u.x1 by unfold vreg; rw [ite_eq_right h]).trans (ux1 h)
  have wv : (u.setx (vreg d) G).getx (vreg d) = G := getx_setx
  generalize (u.setx (vreg d) G) = w at *
  refine made_ok (q := q) I (.inr rfl) (.inr rfl) ((wr .di (by decide) (by decide)).trans di) (fun h => by rw [w1 h]; exact x1 h) (fun i hi => by rw [wm]; exact keep _ (by omega)) (fun j hj => by rw [wv]; exact hG j hj) fun v vr vm _ _ v8 vM => ?_
  have val : ∀ i, i < 2 * d → v.getx (vreg d) i = nbyte d (codz m0 S n base) (2 * (q * d) + i) := fun i hi => by
    rw [← nbyte_from (by omega)]
    unfold vreg
    by_cases d8 : d = 8
    · subst d8; exact v8 rfl i (by omega)
    · rw [ite_eq_right d8]
      have M := vM d8; unfold Made at M
      by_cases d4 : d = 4
      · subst d4; rw [ite_eq_left rfl] at M; exact M i hi
      · rw [ite_eq_right d4] at M; have := M 0 i (by omega) hi; simpa using this
  have vax : v.ax = s.ax := (vr .ax).trans (wr .ax (by decide) (by decide)); have vdx : v.dx = s.dx := (vr .dx).trans (wr .dx (by decide) (by decide)); have vdi : v.di = s.di := (vr .di).trans (wr .di (by decide) (by decide))
  have nd : n * d = 16 * (q * d) + s.dx * d := by rw [← dx, Nat.add_mul, Nat.mul_assoc]; omega
  have rd : s.dx * d ≤ 15 * d := Nat.mul_le_mul_right d (by omega)
  have fin : ∀ y : St, y.ax = v.ax → y.cx = (s.dx * d + 7) / 8 → y.di = v.di → y.m = v.m → y.getx (vreg d) = v.getx (vreg d) → Run code W Q (AMD64.stI (stR d) l.s8 l.sd) y := fun y yax ycx ydi ym yv => by
    have gs : stR d ∈ StR.all := by unfold stR vreg; split <;> decide
    have ym : y.m = s.m := ym.trans (vm.trans wm)
    refine store_ok gs N.store (show Shift W y.m (y.di + 53248) by rw [ym, ydi, vdi, di]; exact sh) ?_ ?_ (show y.ax < _ by omega) (show y.cx ≤ 16 by omega) fun a b Y' z c lf m hm => ?_
    · exact .inl (show W.lo ≤ y.ax ∧ y.ax + y.cx ≤ W.hi by have := I.buf; omega)
    · show y.di + 53248 + 48 ≤ y.ax ∨ y.ax + y.cx ≤ y.di + 53248; omega
    · rw [N.sd]
      refine .jmp (en_ok N g ?_)
      have hm : m = put y.m y.ax y.cx (y.getx (vreg d)) := hm
      show NEnd m0 D S n d base m
      rw [hm, yv, ym]
      refine ⟨fun i hi => ?_, fun a ha => (put_out (by omega)).trans (keep a ha)⟩
      by_cases c : i < 2 * (q * d)
      · rw [put_out (by omega)]; exact out i c
      · obtain ⟨k, rfl⟩ : ∃ k, i = 2 * (q * d) + k := ⟨i - 2 * (q * d), by omega⟩
        unfold put; rw [ite_eq_left (by omega), show D + (2 * (q * d) + k) - y.ax = k by omega]; exact val k (by omega)
  unfold cntI
  by_cases d8 : d = 8
  · subst d8; rw [ite_eq_left rfl]
    refine .i trivial (fin _ rfl ?_ rfl rfl ?_)
    · dsimp only [next, St.set, St.src, St.get, Sz.opd]; omega
    · unfold vreg; rfl
  · rw [ite_eq_right d8]
    refine .i trivial (.i trivial (.i trivial (fin _ rfl ?_ rfl rfl ?_)))
    · dsimp only [next, Y.next, St.set, St.src, St.get, St.fl, Sz.res]; rw [vdx, Nat.mod_eq_of_lt (show s.dx * d < 18446744073709551616 by omega), Nat.mod_eq_of_lt (by omega)]
    · unfold vreg; rw [ite_eq_right d8]
theorem n16_ok (I : NIn W m0 D S T n d base) (N : NatCode d l) (g : ∀ s, NEnd m0 D S n d base s.m → Run code W Q (code .packdone) s) : ∀ (μ : Nat) {q : Nat} {s : St}, s.dx = μ → NAt m0 D S T n d base q s →
    (s.dx < 16 → Run code W Q (code l.pt) s) ∧ (16 ≤ s.dx → Run code W Q (code l.lp) s) := by
  have hd := I.hd; have top := I.top
  intro μ
  induction μ using Nat.strongRecOn with
  | _ μ ih =>
  intro q s hμ A
  refine ⟨pt_ok I N g A, fun h => ?_⟩
  have dx := A.dx
  rw [N.lp]
  have f := I.fits (k := q + 1) (by omega)
  rw [Nat.add_mul] at f
  refine group_ok I (.inr rfl) A h (by unfold span; rw [ite_eq_right (by decide)]; omega) fun u B _ hc => ?_
  have dx' := B.dx
  obtain ⟨i1, i2⟩ := ih u.dx (by omega) rfl B
  refine Run.br (!decide (u.dx < 16)) (by dsimp only [holds]; rw [hc]; rfl) (fun c => ?_) fun c => .jmp ?_
  · exact i2 (by simpa using c)
  · exact i1 (by simpa using c)
theorem n16' (I : NIn W m0 D S T n d base) (N : NatCode d l) (g : ∀ s, NEnd m0 D S n d base s.m → Run code W Q (code .packdone) s) {s : St} (A : NAt m0 D S T n d base q s) : Run code W Q (code l.n16) s := by
  have top := I.top; have dx := A.dx
  rw [N.n16]
  refine .i trivial ?_
  dsimp only [next, St.fl, St.get, St.src, Sz.opd]
  refine Run.br _ rfl (fun c => ?_) fun c => .jmp ?_
  · exact (n16_ok I N g _ rfl A.fl).1 (of_decide_eq_true c)
  · exact (n16_ok I N g _ rfl A.fl).2 (by have := of_decide_eq_false c; dsimp only; omega)
theorem n32_ok (I : NIn W m0 D S T n d base) (N : NatCode d l) (g : ∀ s, NEnd m0 D S n d base s.m → Run code W Q (code .packdone) s) : ∀ (μ : Nat) {q : Nat} {s : St}, s.dx = μ → NAt m0 D S T n d base q s → 32 ≤ s.dx →
    (¬ Tight d → s.bx + (2 * d + 16) = D + (n * d + 7) / 8) → Run code W Q (code l.n32) s := by
  have hd := I.hd; have top := I.top
  intro μ
  induction μ using Nat.strongRecOn with
  | _ μ ih =>
  intro q s hμ A h32 hb
  have dx := A.dx; have ax := A.ax
  rw [N.n32]
  have go : ∀ s : St, s.dx = μ → NAt m0 D S T n d base q s → (¬ Tight d → s.bx + (2 * d + 16) = D + (n * d + 7) / 8) → (¬ Tight d → s.ax ≤ s.bx) → Run code W Q (groupI d 32 [.jcc .ae l.n32, .jmp l.n16]) s := fun s hμ A hb lim => by
    have dx := A.dx; have ax := A.ax
    refine group_ok I (.inl rfl) A (by omega) ?_ fun u B ub hc => ?_
    · unfold span; rw [ite_eq_left rfl]
      by_cases t : Tight d
      · have f := I.fits (k := q + 2) (by omega)
        rw [Nat.add_mul] at f
        rcases t with rfl | rfl <;> simp only [ite_true, show ¬ (8 : Nat) = 4 by decide, ite_false] <;> omega
      · have := hb t; have := lim t; unfold Tight at t; rw [ite_eq_right (by omega), ite_eq_right (by omega)]; omega
    · have dx' := B.dx
      refine Run.br (!decide (u.dx < 32)) (by dsimp only [holds]; rw [hc]; rfl) (fun c => ?_) fun c => .jmp (n16' I N g B)
      exact ih u.dx (by omega) rfl B (by simpa using c) (by rw [ub]; exact hb)
  by_cases t : Tight d
  · rw [ite_eq_left t]; exact go s hμ A hb fun h => absurd t h
  · rw [ite_eq_right t]
    refine .i trivial ?_
    dsimp only [next, St.fl, St.get, St.src, Sz.opd]
    refine Run.br (!(decide (s.ax < s.bx) || decide (s.ax = s.bx))) ?_ (fun c => n16' I N g A.fl) fun c => ?_
    · dsimp only [holds, Option.bind, Option.map]
    · exact go _ hμ A.fl hb fun _ => by simp at c; dsimp only; omega
/-- From the start. -/
theorem nat_ok (I : NIn W m0 D S T n d base) (g : ∀ s, NEnd m0 D S n d base s.m → Run code W Q (code .packdone) s) {s : St} (ax : s.ax = D) (cx : s.cx = S) (di : s.di = T) (dx : s.dx = n) (x0 : ∀ j, j < 32 → s.x0 j = BitVec.ofNat 8 base) (hm : s.m = m0) :
    Run code W Q (code (nl d).st) s := by
  have hd := I.hd; have top := I.top; have low := I.low
  have N := natCode hd.1 hd.2
  generalize nl d = l at *
  rw [N.st]
  refine .i trivial ?_
  dsimp only [next, St.fl, St.get, Sz.opd]
  refine Run.br _ rfl (fun c => ?_) fun c => ?_
  · have c : s.dx = 0 := of_decide_eq_true c
    refine en_ok N g ⟨fun i hi => ?_, fun a _ => by dsimp only; rw [hm]⟩
    rw [show n = 0 by omega, Nat.zero_mul] at hi; omega
  have rest : ∀ s : St, NAt m0 D S T n d base 0 s → Run code W Q (.i (.cmp .q .dx (.i 32)) :: .jcc .b l.n16 ::
    ((if Tight d then [] else [.i (.avx2 (.muli .bx .dx d)), .i (.add .q .bx .bx (.i 7)), .i (.avx2 (.shr .bx 3)), .i (.add .q .bx .bx (.r .ax)), .i (.avx2 (.subs .bx (2 * d + 16)))]) ++ [.jmp l.n32])) s := fun s A => by
    have dx := A.dx; have ax := A.ax
    refine .i trivial ?_
    dsimp only [next, St.fl, St.get, St.src, Sz.opd]
    refine Run.br _ rfl (fun c => n16' I N g A.fl) fun c => ?_
    have c := of_decide_eq_false c
    by_cases t : Tight d
    · rw [ite_eq_left t]; exact .jmp (n32_ok I N g _ rfl A.fl (by dsimp only; omega) fun h => absurd t h)
    · rw [ite_eq_right t]
      have nd : 32 * d ≤ n * d := Nat.mul_le_mul_right d (by omega)
      refine .i trivial (.i trivial (.i trivial (.i trivial (.i trivial (.jmp (n32_ok I N g _ rfl ⟨A.ax, A.cx, A.di, A.dx, A.x0, A.x1, A.out, A.keep⟩ (by show 32 ≤ s.dx; omega) fun _ => ?_))))))
      dsimp only [next, Y.next, St.set, St.src, St.get, St.fl, Sz.res]
      rw [show s.dx = n by omega, show s.ax = D by omega]; unfold Tight at t; omega
  by_cases d8 : d = 8
  · rw [ite_eq_left d8]
    exact rest _ ⟨by show s.ax = _; omega, by show s.cx = _; omega, di, by show s.dx + _ = _; omega, x0, fun h => absurd d8 h, fun i hi => by omega, fun a _ => by dsimp only; rw [hm]⟩
  · rw [ite_eq_right d8]
    have le := natOff_le d (by omega)
    have ea : ∀ u : St, u.di = s.di → u.ea ⟨.di, none, natOff d, 0, .x1⟩ = T + natOff d := fun u h => by dsimp only [St.ea, St.get, St.idx, Sc.mul]; omega
    refine .i (by dsimp only [ok]; rw [ea _ rfl]; exact .inr (.inr (I.ro _ _ (by omega)))) ?_
    dsimp only [next]; rw [ea _ rfl]
    refine rest _ ⟨by show s.ax = _; omega, by show s.cx = _; omega, di, by show s.dx + _ = _; omega, x0, fun _ j hj => ?_, fun i hi => by omega, fun a _ => by show s.m a = _; rw [hm]⟩
    have := I.rows d8 0 (by decide) (fun _ => rfl) j hj
    dsimp only [St.setx]; rw [hm, ← this]; exact congrArg m0 (by omega)
end Minlz.Huffman.AMD64.Pack
