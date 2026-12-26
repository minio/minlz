import Minlz.Huffman.Part
import Minlz.Huffman.AMD64.Exact
import Minlz.Huffman.AMD64.Rotate
import Minlz.Huffman.AMD64.EncodeCode
/-! The Huffman encoder on amd64: what the three functions that split ranks have in common. They take 32 at a time, then 16, and then those that are left, with
zeros after them. -/
namespace Minlz.Huffman.AMD64.Partition
open Minlz.Asm
set_option linter.unusedSimpArgs false
variable {Lab : Type} {code : Lab → List (Ln Lab)} {W : World} {Q : St → Prop} {r m0 m : Nat → Byte} {thr k : Nat}

/-! ### The table -/
/-- What `avx2EncTab` holds for the splits: the rows of `P16Ok`; the numbers of the bits that are 1, of 8, and 128 after them; the same plus 8, `q` places further on,
for each `q` up to 8, with 128 before them; the table that moves bytes; and the numbers from 15 down to 0. -/
structure TabOk (t : Nat → Byte) : Prop where
  p16 : P16Ok t fun i => t (4096 + i)
  low : ∀ b, b < 256 → (∀ j, j < 8 → b / 2 ^ j % 2 = 1 → t (12288 + (b * 16 + pop j b)) = BitVec.ofNat 8 j) ∧ ∀ j, j < 16 → pop 8 b ≤ j → t (12288 + (b * 16 + j)) = 128
  high : ∀ q, q < 9 → ∀ b, b < 256 → (∀ j, j < 8 → b / 2 ^ j % 2 = 1 → t (16384 + (q * 4096 + b * 16 + (q + pop j b))) = BitVec.ofNat 8 (8 + j)) ∧ ∀ j, j < q → t (16384 + (q * 4096 + b * 16 + j)) = 128
  shift : ∀ i, i < 48 → t (53248 + i) = shiftTab i
  back : ∀ i, i < 16 → t (53296 + i) = BitVec.ofNat 8 (15 - i)
instance (t : Nat → Byte) : Decidable (TabOk t) :=
  decidable_of_iff ((P16Ok t fun i => t (4096 + i)) ∧ (∀ b, b < 256 → (∀ j, j < 8 → b / 2 ^ j % 2 = 1 → t (12288 + (b * 16 + pop j b)) = BitVec.ofNat 8 j) ∧ ∀ j, j < 16 → pop 8 b ≤ j → t (12288 + (b * 16 + j)) = 128) ∧
    (∀ q, q < 9 → ∀ b, b < 256 → (∀ j, j < 8 → b / 2 ^ j % 2 = 1 → t (16384 + (q * 4096 + b * 16 + (q + pop j b))) = BitVec.ofNat 8 (8 + j)) ∧ ∀ j, j < q → t (16384 + (q * 4096 + b * 16 + j)) = 128) ∧
    (∀ i, i < 48 → t (53248 + i) = shiftTab i) ∧ ∀ i, i < 16 → t (53296 + i) = BitVec.ofNat 8 (15 - i)) ⟨fun ⟨a, b, c, d, e⟩ => ⟨a, b, c, d, e⟩, fun ⟨a, b, c, d, e⟩ => ⟨a, b, c, d, e⟩⟩
/-- What a function is given: `n` ranks at `R`, the table at `T`, and room for the bitmap at `B`. -/
structure In (W : World) (m0 : Nat → Byte) (R B T n nb thr : Nat) : Prop where
  rd : ∀ a w, R ≤ a → a + w ≤ R + n → Rd W a w
  wr : ∀ a w, B ≤ a → a + w ≤ B + nb → 0 < w → Wr W a w
  top : R + n < 281474976710656 ∧ B + nb < 281474976710656 ∧ T + 54688 < 281474976710656
  room : (n + 7) / 8 < nb
  pos : 0 < n
  thr : thr < 256
  ro : ∀ a w, T ≤ a → a + w ≤ T + 54688 → W.ro a w
  tab : TabOk fun i => m0 (T + i)
  sep : (T + 54688 ≤ W.lo ∨ W.hi ≤ T) ∧ (T + 54688 ≤ W.tlo ∨ W.thi ≤ T) ∧ (T + 54688 ≤ W.xlo ∨ W.xhi ≤ T)
variable {R B T n nb : Nat}
theorem In.at (I : In W m0 R B T n nb thr) (K : Kept3 W m0 m) {i : Nat} (h : i < 54688) : m (T + i) = m0 (T + i) := by
  have := I.sep; exact K _ (by omega) (by omega) (by omega)
theorem In.shift (I : In W m0 R B T n nb thr) (K : Kept3 W m0 m) {G : Nat} (e : G = T + 53248) : Shift W m G := by
  subst e; have := I.top
  exact ⟨fun i w h => I.ro _ _ (by omega) (by omega), fun i hi => by rw [Nat.add_assoc, I.at K (by omega)]; exact I.tab.shift i hi, by omega⟩

/-! ### Which ranks are larger -/
/-- The threshold is in all places of `x0`. -/
def Thr (thr : Nat) (s : St) : Prop := ∀ j, s.x0 j = BitVec.ofNat 8 thr
/-- `f` puts the larger one of each rank and the threshold into `c`, and then the bits go to `m`. -/
def maskI (z : Nat) (f : I) (c : X) (m : Asm.R) : List (Ln Lab) := .i f :: .i (.avx2 (.bin .eq z c c .x0)) ::
  if z = 32 then [.i (.mask m c), .i (.avx2 (.notl m))] else [.i (.avx2 (.mask m c)), .i (.avx2 (.xorl m 65535))]
theorem xor_ones {a : Nat} (h : a < 65536) : a ^^^ 65535 = 65535 - a := by
  apply Nat.eq_of_testBit_eq; intro i
  rw [show 65535 - a = 2 ^ 16 - (a + 1) by omega, Nat.testBit_two_pow_sub_succ (by omega), Nat.testBit_xor, show 65535 = 2 ^ 16 - 1 from rfl, Nat.testBit_two_pow_sub_one]
  by_cases c : i < 16
  · simp [c]
  · simp [c, Nat.testBit_lt_two_pow (Nat.lt_of_lt_of_le h (Nat.pow_le_pow_right (n := 2) (by decide) (show 16 ≤ i by omega)))]
theorem mask_ok {z : Nat} (hz : z = 32 ∨ z = 16) {f : I} {c : X} {m : Asm.R} (c0 : c ≠ .x0) {s : St} (t : Thr thr s) (lt : thr < 256) {x : Nat → Byte} (o : ok W s f)
    (nx : next W s f = s.setx c fun j => if j < z then Yf.op s.x0 x .maxu j else 0) (hx : ∀ j, j < z → x j = r (k + j)) {c' : List (Ln Lab)}
    (g : ∀ Y z' cf l, Run code W Q c' { (s.setx c Y).set m (group thr r k z) with zf := z', cf := cf, lf := l }) : Run code W Q (maskI z f c m ++ c') s := by
  refine .i o (.i trivial ?_)
  rw [nx]; dsimp only [next, Y.next]; rw [getx_setx, setx_setx, getx_other (Ne.symm c0)]
  have e : (BitVec.ofNat 8 thr).toNat = thr := by rw [BitVec.toNat_ofNat]; exact Nat.mod_eq_of_lt lt
  have v : ∀ j, j < z → ((fun j => if j < z then Yf.op (fun j => if j < z then Yf.op s.x0 x .maxu j else 0) s.x0 .eq j else 0 : Nat → Byte) j).toNat / 128 = if thr < (r (k + j)).toNat then 0 else 1 := fun j hj => by
    dsimp only; rw [ite_eq_left hj]
    have q : (if j < z then Yf.op s.x0 x .maxu j else 0) = if (r (k + j)).toNat < thr then BitVec.ofNat 8 thr else r (k + j) := by
      rw [ite_eq_left hj]; dsimp only [Yf.op]; rw [hx j hj, t j, e]
    by_cases d : thr < (r (k + j)).toNat
    · have ne : ¬ (if j < z then Yf.op s.x0 x .maxu j else 0) = s.x0 j := fun h => by rw [q, ite_eq_right (by omega), t j] at h; rw [h, e] at d; omega
      rw [ite_eq_left d]; exact congrArg (fun b : Byte => b.toNat / 128) (ite_eq_right ne)
    · have eq : (if j < z then Yf.op s.x0 x .maxu j else 0) = s.x0 j := by
        rw [q, t j]; split
        · rfl
        · exact BitVec.eq_of_toNat_eq (by rw [e]; omega)
      rw [ite_eq_right d]; exact congrArg (fun b : Byte => b.toNat / 128) (ite_eq_left eq)
  generalize (fun j => if j < z then Yf.op (fun j => if j < z then Yf.op s.x0 x .maxu j else 0) s.x0 .eq j else 0 : Nat → Byte) = V at *
  have s1 := group_not v
  have lt' := group_lt (thr := thr) (r := r) (k := k) (n := z)
  rcases hz with rfl | rfl
  · refine .i trivial (.i trivial ?_)
    dsimp only [next, Y.next]; rw [get_set, set_set, getx_setx, show 4294967296 - 1 - sum (fun i => (V i).toNat / 128 * 2 ^ i) 32 % 4294967296 = group thr r k 32 by omega]; exact g ..
  · refine .i trivial (.i trivial ?_)
    dsimp only [next, Y.next]; rw [get_set, set_set, getx_setx, Nat.mod_eq_of_lt (by omega), xor_ones (by omega), show 65535 - sum (fun i => (V i).toNat / 128 * 2 ^ i) 16 = group thr r k 16 by omega]; exact g ..
/-- What is known of the bits `w` of `z` ranks. -/
structure Grp (thr : Nat) (r : Nat → Byte) (k z w : Nat) : Prop where
  bits : Bits (marks thr r) k z w
  lt : w < 2 ^ z
  cnt : ones (marks thr r) (k + z) = ones (marks thr r) k + pop z w
  le : pop z w ≤ z
  byte : ∀ i, i < z / 8 → byteOf w i = marks thr r (k / 8 + i)
  pop : pop 32 w = pop z w
theorem Grp.of (thr : Nat) (r : Nat → Byte) {k z : Nat} (hz : z = 32 ∨ z = 16) (hk : k % 8 = 0) : Grp thr r k z (group thr r k z) :=
  ⟨group_bits, group_lt, group_bits.ones (Nat.le_refl _), pop_le, fun i hi => group_byte hk (by omega), by
    rcases hz with rfl | rfl
    · with_reducible rfl
    · exact pop32 group_lt⟩

/-! ### The code around the splits -/
/-- The ranks, with zeros after them. -/
abbrev rk (m0 : Nat → Byte) (R n : Nat) : Nat → Byte := pad n fun j => m0 (R + j)
/-- The code of a function, but for what it does with 32 or 16 ranks, `body`, and with the last ones, at `hv`. `g` has the registers: `g.n` counts the ranks that are left, and
`g.x` has the last 16 ranks. -/
structure Names (code : Lab → List (Ln Lab)) (g : LdR) (body : Nat → List (Ln Lab)) (go loop n16 tail l8 l4 l2 l1 ld shift hv done : Lab) : Prop where
  go : code go = [.i (.avx2 (.subs g.n 32)), .jcc .b n16, .jmp loop]
  loop : code loop = body 32 ++ [.i (.avx2 (.subs g.n 32)), .jcc .ae loop, .jmp n16]
  n16 : code n16 = .i (.add .q g.n g.n (.i 32)) :: .i (.cmp .q g.n (.i 16)) :: .jcc .b tail :: (body 16 ++ [.i (.avx2 (.subs g.n 16)), .jmp tail])
  tail : code tail = .i (.tst .q g.n) :: .jcc .e done :: .i (.cmp .q .ax (.r .cx)) :: .jcc .ne shift :: ldI g l8 ld
  load : Load code g l8 l4 l2 l1 ld
  ld : code ld = [.jmp hv]
  shift : code shift = [.i (.mov .q .ax (.r g.n)), .i (.neg .ax .ax), .i (.avx2 (.binm .shuf 16 g.x g.x ⟨g.tb, some .ax, g.o + 32, 0, .x1⟩)), .jmp hv]
/-- Which registers are apart. -/
structure Apart (g : LdR) : Prop where
  mem : g ∈ LdR.all
  p : g.p = .ax ∧ g.o = 53248
  ne : g.n ≠ .ax ∧ .cx ≠ g.n ∧ g.tb ≠ g.n ∧ g.tb ≠ .ax ∧ g.x ≠ g.t ∧ g.n ≠ g.u ∧ g.n ≠ g.w
/-- What the code does not change besides `body` and `hv`. -/
structure Rest (g : LdR) (s t : St) : Prop where
  m : t.m = s.m
  r : ∀ r, r ≠ .ax → r ≠ g.n → r ≠ g.u → r ≠ g.w → t.get r = s.get r
  x : ∀ x, x ≠ g.x → x ≠ g.t → t.getx x = s.getx x
/-- `k` ranks are done. -/
structure Common (W : World) (m0 : Nat → Byte) (R T n : Nat) (g : LdR) (k : Nat) (s : St) : Prop where
  ax : s.ax = R + k
  cx : s.cx = R
  tb : s.get g.tb = T
  k16 : k % 16 = 0 ∧ k ≤ n
  last : 16 ≤ n → ∀ j, j < 16 → s.getx g.x j = m0 (R + (n - 16 + j))
  kept : Kept3 W m0 s.m
  rest : ∀ j, k ≤ j → j < n → s.m (R + j) = m0 (R + j)
variable {g : LdR} {body : Nat → List (Ln Lab)} {go loop n16 tail l8 l4 l2 l1 ld shift hv done : Lab} {E : Nat → St → Prop}
theorem Common.setn (A : Apart g) {s : St} (C : Common W m0 R T n g k s) {b : Nat} {z c l : Option Bool} : Common W m0 R T n g k { s.set g.n b with zf := z, cf := c, lf := l } := by
  have e : ∀ r, r ≠ g.n → ({ s.set g.n b with zf := z, cf := c, lf := l } : St).get r = s.get r := fun r h => get_fl.trans (get_other h)
  have ex : ∀ x, ({ s.set g.n b with zf := z, cf := c, lf := l } : St).getx x = s.getx x := fun x => getx_fl.trans getx_set
  have em : ({ s.set g.n b with zf := z, cf := c, lf := l } : St).m = s.m := m_set (s := s)
  exact ⟨(e .ax (Ne.symm A.ne.1)).trans C.ax, (e .cx A.ne.2.1).trans C.cx, (e _ A.ne.2.2.1).trans C.tb, C.k16, by rw [ex]; exact C.last, by rw [em]; exact C.kept, by rw [em]; exact C.rest⟩
theorem Rest.setn {s : St} {b : Nat} {z c l : Option Bool} : Rest g s { s.set g.n b with zf := z, cf := c, lf := l } :=
  ⟨m_set (s := s), fun _ _ h _ _ => get_fl.trans (get_other h), fun _ _ _ => getx_fl.trans getx_set⟩
theorem getn {s : St} {b : Nat} {z c l : Option Bool} : ({ s.set g.n b with zf := z, cf := c, lf := l } : St).get g.n = b := get_fl.trans get_set
theorem Common.fl {s : St} (C : Common W m0 R T n g k s) {z c l : Option Bool} : Common W m0 R T n g k { s with zf := z, cf := c, lf := l } := ⟨C.ax, C.cx, C.tb, C.k16, C.last, C.kept, C.rest⟩
/-- What a function has to show. `E` is what it knows besides after `k` ranks. -/
structure Parts (code : Lab → List (Ln Lab)) (W : World) (Q : St → Prop) (m0 : Nat → Byte) (R T n : Nat) (g : LdR) (body : Nat → List (Ln Lab)) (hv done : Lab) (E : Nat → St → Prop) : Prop where
  keep : ∀ {k s t}, Rest g s t → E k s → E k t
  step : ∀ {z k s c'}, z = 32 ∨ z = 16 → Common W m0 R T n g k s → E k s → k + z ≤ n → (∀ v, v.get g.n = s.get g.n → Common W m0 R T n g (k + z) v → E (k + z) v → Run code W Q c' v) → Run code W Q (body z ++ c') s
  last : ∀ {k s}, k % 16 = 0 → k < n → n < k + 16 → s.get g.n = n - k → (∀ j, j < 16 → s.getx g.x j = rk m0 R n (k + j)) → Kept3 W m0 s.m → E k s → Run code W Q (code hv) s
  fin : ∀ {s}, n % 16 = 0 → E n s → Kept3 W m0 s.m → Run code W Q (code done) s
theorem Rest.fl {s : St} {z c l : Option Bool} : Rest g s { s with zf := z, cf := c, lf := l } := ⟨rfl, fun _ _ _ _ _ => get_fl, fun _ _ _ => getx_fl⟩
theorem shift_ok (I : In W m0 R B T n nb thr) (A : Apart g) (N : Names code g body go loop n16 tail l8 l4 l2 l1 ld shift hv done) (H : Parts code W Q m0 R T n g body hv done E) {s : St} (C : Common W m0 R T n g k s) (e : E k s)
    (hn : s.get g.n = n - k) (lt : n - k < 16) (hk : 0 < k ∧ k < n) : Run code W Q (code shift) s := by
  have top := I.top; have k16 := C.k16
  have sh := I.shift C.kept (G := s.get g.tb + g.o) (by rw [C.tb, A.p.2])
  have st := sh.top
  rw [N.shift]
  refine .i trivial (.i trivial ?_)
  have e2 : next W (next W s (.mov .q .ax (.r g.n))) (.neg .ax .ax) = { s.set .ax (W64 - (n - k)) with zf := none, cf := none, lf := none } := by
    exact congrArg (fun a => ({ s.set .ax a with zf := none, cf := none, lf := none } : St)) (show ((((0 : Nat) : Int) - (s.get g.n : Nat)) % W64).toNat = W64 - (n - k) by rw [hn]; omega)
  rw [e2]
  have q : ∀ r, r ≠ .ax → ({ s.set .ax (W64 - (n - k)) with zf := none, cf := none, lf := none } : St).get r = s.get r := fun r h => get_fl.trans (get_other h)
  have qx : ∀ x, ({ s.set .ax (W64 - (n - k)) with zf := none, cf := none, lf := none } : St).getx x = s.getx x := fun x => getx_fl
  have qm : ({ s.set .ax (W64 - (n - k)) with zf := none, cf := none, lf := none } : St).m = s.m := rfl
  have qa : ({ s.set .ax (W64 - (n - k)) with zf := none, cf := none, lf := none } : St).get .ax = W64 - (n - k) := rfl
  generalize ({ s.set .ax (W64 - (n - k)) with zf := none, cf := none, lf := none } : St) = u at *
  have ea : u.ea ⟨g.tb, some .ax, g.o + 32, 0, .x1⟩ = s.get g.tb + g.o + (32 - (n - k)) := by
    dsimp only [St.ea, St.idx, Sc.mul]; rw [q _ A.ne.2.2.2.1, qa]; omega
  refine .i ?_ (.jmp ?_)
  · dsimp only [ok, Y.ok]; rw [ea]; exact .inr (.inr (sh.ro _ 16 (by omega)))
  · dsimp only [next, Y.next]; rw [ea, qx, qm]
    refine H.last k16.1 hk.2 (by omega) (get_setx.trans ((q _ A.ne.1).trans hn)) (fun j hj => ?_) (by rw [m_setx, qm]; exact C.kept) (H.keep ⟨m_setx.trans qm, fun r h _ _ _ => get_setx.trans (q r h), fun x h _ => (getx_other h).trans (qx x)⟩ e)
    rw [getx_setx, ite_eq_left hj]
    refine (shift_up (k := 32 - (n - k)) (f := s.getx g.x) sh (by omega) rfl hj).trans ?_
    unfold rk pad
    by_cases q : k + j < n
    · rw [ite_eq_left (by omega), ite_eq_left q, C.last (by omega) _ (by omega)]; exact congrArg m0 (by omega)
    · rw [ite_eq_right (by omega), ite_eq_right q]
theorem tail_ok (I : In W m0 R B T n nb thr) (A : Apart g) (N : Names code g body go loop n16 tail l8 l4 l2 l1 ld shift hv done) (H : Parts code W Q m0 R T n g body hv done E) {s : St} (C : Common W m0 R T n g k s) (e : E k s)
    (hn : s.get g.n = n - k) (lt : n - k < 16) : Run code W Q (code tail) s := by
  have top := I.top; have k16 := C.k16; have cx := C.cx; have ax := C.ax
  rw [N.tail]
  refine .i trivial ?_
  dsimp only [next, St.fl, Sz.opd]
  refine Run.br _ rfl (fun c => ?_) fun c => ?_
  · have c : s.get g.n = 0 := of_decide_eq_true c
    obtain rfl : k = n := by omega
    exact H.fin k16.1 (H.keep .fl e) C.kept
  · have c : s.get g.n ≠ 0 := of_decide_eq_false c
    refine .i trivial ?_
    dsimp only [next, St.fl, Sz.opd, St.src, St.get]
    refine Run.br _ rfl (fun d => ?_) fun d => ?_
    · have d : s.ax ≠ s.cx := by simpa using d
      exact shift_ok I A N H C.fl (H.keep .fl e) (get_fl.trans hn) lt (by omega)
    · have d : s.ax = s.cx := by simpa using d
      obtain rfl : k = 0 := by omega
      have C := C.fl (z := some (decide (s.ax = s.cx))) (c := some (decide (s.ax < s.cx))) (l := Sz.q.slt s.ax s.cx); replace e := H.keep .fl e (t := { s with zf := some (decide (s.ax = s.cx)), cf := some (decide (s.ax < s.cx)), lf := Sz.q.slt s.ax s.cx })
      have hn := (get_fl (z := some (decide (s.ax = s.cx))) (c := some (decide (s.ax < s.cx))) (l := Sz.q.slt s.ax s.cx) (r := g.n)).trans hn
      have ax : ({ s with zf := some (decide (s.ax = s.cx)), cf := some (decide (s.ax < s.cx)), lf := Sz.q.slt s.ax s.cx } : St).get g.p = R := by rw [A.p.1]; exact ax
      generalize ({ s with zf := some (decide (s.ax = s.cx)), cf := some (decide (s.ax < s.cx)), lf := Sz.q.slt s.ax s.cx } : St) = u at *
      refine load_ok A.mem N.load (I.shift C.kept (by rw [C.tb, A.p.2])) (fun a w h1 h2 => I.rd a w (by omega) (by omega)) (by omega) (by omega) fun a b X Y z cf l hX => ?_
      rw [N.ld]
      have em : (loaded g u a b X Y z cf l).m = u.m := m_setx.trans (m_setx.trans (m_set.trans m_set))
      refine .jmp (H.last rfl I.pos (by omega) ?_ (fun j hj => ?_) (by rw [em]; exact C.kept) (H.keep ⟨em, ?_, ?_⟩ e))
      · exact get_fl.trans (get_setx.trans (get_setx.trans ((get_other A.ne.2.2.2.2.2.1).trans ((get_other A.ne.2.2.2.2.2.2).trans hn))))
      · refine (congrFun (getx_fl.trans ((getx_other A.ne.2.2.2.2.1).trans getx_setx)) j).trans ((hX j hj).trans ?_)
        rw [ax]; unfold rk pad
        by_cases q : 0 + j < n
        · rw [ite_eq_left (by omega), ite_eq_left q, Nat.zero_add]; exact C.rest _ (Nat.zero_le _) (by omega)
        · rw [ite_eq_right (by omega), ite_eq_right q]
      · intro r _ _ h3 h4; exact get_fl.trans (get_setx.trans (get_setx.trans ((get_other h3).trans (get_other h4))))
      · intro x h1 h2; exact getx_fl.trans ((getx_other h2).trans ((getx_other h1).trans (getx_set.trans getx_set)))
theorem n16_ok (I : In W m0 R B T n nb thr) (A : Apart g) (N : Names code g body go loop n16 tail l8 l4 l2 l1 ld shift hv done) (H : Parts code W Q m0 R T n g body hv done E) {s : St} (C : Common W m0 R T n g k s) (e : E k s)
    (hn : s.get g.n = (n - k + 18446744073709551584) % 18446744073709551616) (lt : n - k < 32) : Run code W Q (code n16) s := by
  have top := I.top; have k16 := C.k16
  rw [N.n16]
  refine .i trivial (.i trivial ?_)
  dsimp only [next, St.src, St.fl, Sz.res, Sz.opd]
  rw [show (s.get g.n + 32) % 18446744073709551616 = n - k by omega, show St.get _ g.n = n - k from getn]
  refine Run.br _ rfl (fun c => ?_) fun c => ?_
  · exact tail_ok I A N H (C.setn A) (H.keep .setn e) getn (of_decide_eq_true c)
  · refine H.step (.inr rfl) (C.setn A) (H.keep .setn e) (by have := of_decide_eq_false c; omega) fun v vn V e' => ?_
    have vn := vn.trans getn
    refine .i trivial (.jmp ?_)
    dsimp only [next, Y.next, St.fl]
    rw [show ((((v.get g.n : Nat) : Int) - (16 : Nat)) % W64).toNat = n - (k + 16) by have := of_decide_eq_false c; omega]
    exact tail_ok I A N H (V.setn A) (H.keep .setn e') getn (by omega)
theorem loop_ok (I : In W m0 R B T n nb thr) (A : Apart g) (N : Names code g body go loop n16 tail l8 l4 l2 l1 ld shift hv done) (H : Parts code W Q m0 R T n g body hv done E) :
    ∀ (μ : Nat) {k : Nat} {s : St}, n - k = μ → k + 32 ≤ n → Common W m0 R T n g k s → E k s → s.get g.n = n - k - 32 → Run code W Q (code loop) s := by
  intro μ
  induction μ using Nat.strongRecOn with
  | _ μ ih =>
  intro k s hμ hk C e hn
  have top := I.top
  rw [N.loop]
  refine H.step (.inl rfl) C e hk fun v vn V e' => .i trivial ?_
  dsimp only [next, Y.next, St.fl]
  refine Run.br _ rfl (fun c => ?_) fun c => .jmp ?_
  · have c : 32 ≤ v.get g.n := by simpa using c
    exact ih (n - (k + 32)) (by omega) rfl (by omega) (V.setn A) (H.keep .setn e') (getn.trans (by omega))
  · have c : v.get g.n < 32 := by simpa using c
    exact n16_ok I A N H (V.setn A) (H.keep .setn e') (getn.trans (by omega)) (by omega)
/-- All of it, from where the loop is entered. -/
theorem go_ok (I : In W m0 R B T n nb thr) (A : Apart g) (N : Names code g body go loop n16 tail l8 l4 l2 l1 ld shift hv done) (H : Parts code W Q m0 R T n g body hv done E) {s : St} (C : Common W m0 R T n g 0 s) (e : E 0 s)
    (hn : s.get g.n = n) : Run code W Q (code go) s := by
  have top := I.top
  rw [N.go]
  refine .i trivial ?_
  dsimp only [next, Y.next, St.fl]
  refine Run.br _ rfl (fun c => ?_) fun c => .jmp ?_
  · have c : s.get g.n < 32 := by simpa using c
    exact n16_ok I A N H (C.setn A) (H.keep .setn e) (getn.trans (by omega)) (by omega)
  · have c : ¬ s.get g.n < 32 := by simpa using c
    exact loop_ok I A N H _ rfl (by omega) (C.setn A) (H.keep .setn e) (getn.trans (by omega))

/-! ### Where the larger ranks go -/
/-- There is room for them at `Rt`, and for 15 bytes more, as the code always stores 16. -/
structure Dst (W : World) (R Rt B n nr nb : Nat) : Prop where
  P : Places R Rt B n nr nb
  wr : ∀ a w, Rt ≤ a → a + w ≤ Rt + nr → 0 < w → Wr W a w
  top : Rt + nr < 281474976710656
  room : n + 15 ≤ nr
/-- The larger ones of the ranks from `c` to `c + 16`, whose bits are `x`, are stored. -/
theorem _root_.Minlz.Huffman.Rights.store {f F : Nat → Byte} {Rt c x : Nat} (h : Rights f r Rt m c) (b : Bits f c 16 x) (hF : ∀ t, t < 16 → x / 2 ^ t % 2 = 1 → F (pop t x) = r (c + t)) : Rights f r Rt (put m (Rt + ones f c) 16 F) (c + 16) :=
  h.more fun t ht e => by rw [b.ones (by omega), Nat.add_sub_cancel_left]; exact hF t ht ((b t ht).trans e)
end Minlz.Huffman.AMD64.Partition
