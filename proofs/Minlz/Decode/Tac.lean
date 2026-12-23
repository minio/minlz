import Minlz.Decode.Code
import Minlz.Decode.Spec
/-! What the proofs about blocks of code share: what a copy leaves, and the tactics that run the code. A theorem here is about both architectures, and its proof runs the code of each. -/
namespace Minlz.Decode

/-! ### Arithmetic -/
theorem sub_nw {a b : Nat} (h : a < W64) (h' : b ≤ a) : (((a : Int) - (b : Int)) % W64).toNat = a - b := by omega
theorem dec_nw {a : Nat} (h : a < W64) (h' : 1 ≤ a) : (((a : Int) - 1) % W64).toNat = a - 1 := by omega
theorem mod64 {a : Nat} (h : a < W64) : a % W64 = a := Nat.mod_eq_of_lt h
theorem mod32 {a : Nat} (h : a < W32) : a % W32 = a := Nat.mod_eq_of_lt h
/-! ### Bytes -/
theorem byteOf_zero (v : Nat) : (byteOf v 0).toNat = v % 256 := by simp [byteOf]
theorem byte_le (m : Nat → Byte) (a : Nat) {w j : Nat} (h : j < w) : byteOf (le m a w) j = m (a + j) := by
  induction w generalizing a j with
  | zero => omega
  | succ w ih =>
    have b := (m a).isLt
    cases j with
    | zero => apply BitVec.eq_of_toNat_eq; simp only [byteOf, le, BitVec.toNat_ofNat, Nat.pow_zero, Nat.div_one, Nat.add_zero]; omega
    | succ j =>
      have := ih (a + 1) (by omega : j < w)
      rw [show a + (j + 1) = a + 1 + j by omega, ← this]
      simp only [byteOf, le, Nat.pow_succ, Nat.mul_comm (256 ^ j), ← Nat.div_div_eq_div_mul]
      congr 2; omega
theorem le_lt (m : Nat → Byte) (a w : Nat) : le m a w < 256 ^ w := by
  induction w generalizing a with
  | zero => simp [le]
  | succ w ih => have := ih (a + 1); have := (m a).isLt; rw [Nat.pow_succ]; simp only [le]; omega
theorem le_mod1 {m : Nat → Byte} {a} : le m a 1 % 256 = le m a 1 := Nat.mod_eq_of_lt (le_lt m a 1)
theorem le_mod2 {m : Nat → Byte} {a} : le m a 2 % 65536 = le m a 2 := Nat.mod_eq_of_lt (le_lt m a 2)
/-- Drops each `% 2^64` and `% 2^32` that omega shows does nothing. -/
macro "nw" : tactic => `(tactic| try simp (disch := omega) only [sub_nw, dec_nw, mod64, mod32, le_mod1, le_mod2, Nat.add_zero, Nat.sub_zero, Nat.reducePow])

/-! ### Running the code -/
/-- Shows the code of a block. -/
macro "uc" : tactic => `(tactic| conv => arg 4; whnf)
/-- One instruction, whose bounds omega proves from the context. -/
macro "x1" : tactic => `(tactic|
  (refine Run.i (by first | exact trivial | exact Option.some_ne_none _ | (dsimp only [ok, Wr, Rd, St.set, St.get, St.setx, St.getx, St.src, St.fl, St.idx, St.ea]; nw; omega)) ?_
   dsimp only [next, St.set, St.get, St.setx, St.getx, St.src, St.fl, St.idx, St.ea, Sz.opd, Sz.res, World.arg]
   nw))
/-- All instructions up to a jump. -/
macro "xs" : tactic => `(tactic| repeat x1)
theorem Run.br {Lab} {code : Lab → List (Ln Lab)} {W Q s k l c} (b : Bool) (h : holds s k = some b)
    (t : b = true → Run code W Q (code l) s) (f : b = false → Run code W Q c s) : Run code W Q (.jcc k l :: c) s := by
  cases b
  · exact .not h (f rfl)
  · exact .taken h (t rfl)
/-- A conditional jump, as two goals with the condition or its negation. -/
macro "xj" h:ident : tactic => `(tactic|
  (refine Run.br _ rfl ?_ ?_ <;> intro $h:ident <;>
   try simp only [Option.map_some, Option.bind_some, Bool.not_eq_true', Bool.not_eq_false', Bool.or_eq_true, Bool.or_eq_false_iff,
     decide_eq_true_eq, decide_eq_false_iff_not, Bool.not_true, Bool.not_false, St.get] at $h:ident <;>
   try dsimp only))

/-! ### Registers in part -/
/-- The low bytes of a register after a load that keeps the rest. -/
theorem byte_lower {w d v j : Nat} (h : j < w) : byteOf (lower w d v) j = byteOf v j := by
  obtain ⟨k, rfl⟩ : ∃ k, w = j + 1 + k := ⟨w - j - 1, by omega⟩
  apply BitVec.eq_of_toNat_eq
  simp only [byteOf, lower, BitVec.toNat_ofNat, Nat.pow_add, Nat.pow_one]
  generalize d / (256 ^ j * 256 * 256 ^ k) = q
  rw [show q * (256 ^ j * 256 * 256 ^ k) + v = v + 256 ^ j * (256 * (256 ^ k * q)) by
    rw [Nat.add_comm, Nat.mul_comm q, Nat.mul_assoc, Nat.mul_assoc]]
  rw [Nat.add_mul_div_left _ _ (Nat.pow_pos (by decide))]; omega
theorem byte_low {w v j : Nat} (h : j < w) : byteOf (v % 256 ^ w) j = byteOf v j := by
  have := byte_lower (w := w) (d := v) (v := v % 256 ^ w) h
  rw [← this, lower, Nat.mul_comm, Nat.div_add_mod]

/-! ### What a copy leaves -/
/-- The bytes after a copy to `D`: before `D` what was there, and from `D` on each byte is the one `off` before it. -/
def spec (M : Nat → Byte) (D off i : Nat) : Byte :=
  if _h : D ≤ i ∧ 0 < off ∧ off ≤ i then spec M D off (i - off) else M i
termination_by i
decreasing_by omega

def Mul (off k : Nat) : Prop := ∃ q, k = q * off
theorem Mul.one {o} : Mul o o := ⟨1, by omega⟩
theorem Mul.add {o a b} : Mul o a → Mul o b → Mul o (a + b)
  | ⟨p, hp⟩, ⟨q, hq⟩ => ⟨p + q, by rw [Nat.add_mul, hp, hq]⟩
theorem spec_per {M D off k x y} (h0 : 0 < off) (hk : Mul off k) (hx : D ≤ x + off) (e : y = x + k) :
    spec M D off x = spec M D off y := by
  obtain ⟨q, rfl⟩ := hk
  subst e
  induction q with
  | zero => simp
  | succ q ih =>
    have e : x + (q + 1) * off = x + q * off + off := by rw [Nat.add_mul]; omega
    rw [ih, e]; conv => rhs; unfold spec
    rw [dite_eq_left (show D ≤ x + q * off + off ∧ 0 < off ∧ off ≤ x + q * off + off by omega), Nat.add_sub_cancel]
theorem spec_old {M D off i} (h : i < D) : spec M D off i = M i := by unfold spec; rw [dite_eq_right (by omega)]
theorem spec_new {M D off i} (h0 : 0 < off) (h : off ≤ D) (h1 : D ≤ i) (h2 : i < D + off) : spec M D off i = M (i - off) := by
  unfold spec; rw [dite_eq_left (by omega), spec_old (by omega)]

/-- The spec of a copy in memory is the spec on lists. -/
theorem spec_copy {off : Nat} {m : Nat → Byte} {lo : Nat} {out : Bytes} (hb : ∀ i, i < out.length → m (lo + i) = out.getD i 0)
    (h0 : 0 < off) (h1 : off ≤ out.length) (n : Nat) :
    ∀ i, i < out.length + n → spec m (lo + out.length) off (lo + i) = (Block.copy off n out).getD i 0 := by
  intro i
  induction i using Nat.strongRecOn with
  | _ i ih =>
    intro hi
    by_cases c : out.length ≤ i
    · rw [copy_ge n out h0 h1 c hi, ← ih (i - off) (by omega) (by omega)]
      conv => lhs; unfold spec
      rw [dite_eq_left (by omega)]; congr 1; omega
    · rw [spec_old (by omega), copy_lt n out (by omega)]; exact hb i (by omega)

/-- `m'` has `n` bytes copied from `S` to `D`, where nothing overlaps, and differs from `m` only at `D` and up to `W.hi`. -/
structure Cpd (W : World) (m m' : Nat → Byte) (D S n : Nat) : Prop where
  new : ∀ i, i < n → m' (D + i) = m (S + i)
  old : ∀ i, W.lo ≤ i → i < D → m' i = m i
  keep : ∀ i, ¬ (W.lo ≤ i ∧ i < W.hi) → m' i = m i
/-- `m'` has `n` bytes copied to `D` from `off` before it. -/
structure Mtd (W : World) (m m' : Nat → Byte) (D off n : Nat) : Prop where
  new : ∀ i, W.lo ≤ i → i < D + n → m' i = spec m D off i
  keep : ∀ i, ¬ (W.lo ≤ i ∧ i < W.hi) → m' i = m i
theorem Cpd.mtd {W m m' D off n} (h : Cpd W m m' D (D - off) n) (h0 : 0 < off) (h1 : off ≤ D) (hn : n ≤ off) : Mtd W m m' D off n := by
  refine ⟨fun i a b => ?_, h.keep⟩
  by_cases c : i < D
  · rw [spec_old c]; exact h.old i a c
  · rw [spec_new h0 h1 (by omega) (by omega)]
    have := h.new (i - D) (by omega)
    rw [show D + (i - D) = i by omega] at this; rw [this]; congr 1; omega

/-- The registers in `rs` are the same. -/
def Same : List R → St → St → Prop
  | [], _, _ => True
  | r :: rs, s, t => t.get r = s.get r ∧ Same rs s t
macro "same" : tactic => `(tactic| (repeat' first | exact trivial | (refine And.intro ?_ ?_) | rfl | (dsimp only [St.get]; omega)))

/-- Memory in the middle of a copy that began with `m0`: only `D` to `e` has changed, and where `A` holds is what should be
there in the end, `G`. -/
structure Pt (m0 m G : Nat → Byte) (D e : Nat) (A : Nat → Prop) : Prop where
  new : ∀ i, A i → m i = G i
  same : ∀ i, ¬ (D ≤ i ∧ i < e) → m i = m0 i
theorem Pt.start {m0 G D e} : Pt m0 m0 G D e (fun _ => False) := ⟨fun _ h => h.elim, fun _ _ => rfl⟩
theorem Pt.st {m0 m G D e A a w v} (h : Pt m0 m G D e A) (h1 : D ≤ a) (h2 : a + w ≤ e) (hv : ∀ j, j < w → v j = G (a + j)) :
    Pt m0 (put m a w v) G D e (fun i => (a ≤ i ∧ i < a + w) ∨ A i) := by
  refine ⟨fun i hi => ?_, fun i hi => ?_⟩ <;> simp only [put]
  · split
    · next c => rw [hv _ (by omega)]; congr 1; omega
    · next c => exact h.new i (hi.resolve_left c)
  · rw [ite_eq_right (by omega)]; exact h.same i hi
theorem Pt.mono {m0 m G D e A B} (h : Pt m0 m G D e A) (k : ∀ i, B i → A i) : Pt m0 m G D e B := ⟨fun i b => h.new i (k i b), h.same⟩
/-- From here on only this much is known of the memory. -/
theorem Run.cut {Lab} {code : Lab → List (Ln Lab)} {W Q c} {s : St} {m0 G D e A} (h : Pt m0 s.m G D e A)
    (k : ∀ m, Pt m0 m G D e A → Run code W Q c { s with m := m }) : Run code W Q c s := k s.m h

set_option hygiene false in
/-- Bytes that were loaded from the source of a copy, as `G` has them. `v0` to `v3` are what is known of `x0` to `x3`. -/
macro "src_eq" : tactic => `(tactic|
  (intro j hj
   (try rw [byte_lower (by omega)]); (try rw [byte_low (by omega)]); (try rw [byte_le _ _ (by omega)])
   try dsimp only
   first
     | (congr 1; omega)
     | (refine (Pt.same (by assumption) _ (by omega)).trans ?_; congr 1; omega)
     | (rw [v0 j hj]; congr 1; omega) | (rw [v1 j hj]; congr 1; omega) | (rw [v2 j hj]; congr 1; omega) | (rw [v3 j hj]; congr 1; omega)))
set_option hygiene false in
/-- Runs to the next jump, and after each store keeps only what `hP` says of the memory. -/
macro "xm" : tactic => `(tactic|
  repeat (x1; try (refine Run.cut (Pt.st hP ?_ ?_ ?_) ?_
                   · omega
                   · omega
                   · src_eq
                   intro m hP; dsimp only)))

/-! ### Copies of a fixed size -/
/-- `n` bytes, from `S` to `D`, and `w` bytes from each can be used. Up to 16 bytes are all loaded before the first store,
so only a longer copy must not overlap. -/
structure Cp (W : World) (D S n w : Nat) : Prop where
  lo : W.lo ≤ D
  hi : D + w ≤ W.hi
  pos : 0 < n
  le : n ≤ w
  src : Rd W S w
  off : n ≤ 16 ∨ S + w ≤ D ∨ D + w ≤ S
  top : D + w < 281474976710656 ∧ S + w < 281474976710656
theorem Cpd.of {W m m' D S n e A} (h : Pt m m' (fun i => m (i - D + S)) D e A) (l : W.lo ≤ D) (l' : e ≤ W.hi)
    (c : ∀ i, D ≤ i → i < D + n → A i) : Cpd W m m' D S n :=
  ⟨fun i hi => (h.new _ (c _ (by omega) (by omega))).trans (congrArg m (by omega)), fun i _ h2 => h.same i (by omega), fun i h1 => h.same i (by omega)⟩
/-- Nothing is copied yet. -/
theorem Cp.start {W D S n w} (_ : Cp W D S n w) (m : Nat → Byte) :
    Pt m m (fun i => m (i - D + S)) D (D + w) (fun _ => False) := .start
/-- What a copy in the fast loop leaves alone. For literals `r10` is free. -/
abbrev keepL : List R := [.ax, .cx, .dx, .bx, .si, .di, .r8, .r9, .r12]
abbrev keepF : List R := [.ax, .cx, .dx, .bx, .si, .di, .r8, .r9, .r10, .r12]
/-- What a copy in the exact loop leaves alone, one of the literals of a fused copy, and one of the prefix of a pattern. -/
abbrev keepR : List R := [.ax, .cx, .si, .di, .r8, .r9, .dx]
abbrev keepU : List R := [.ax, .cx, .si, .di, .r8, .r9, .dx, .r10]
abbrev keepP : List R := [.ax, .cx, .si, .di, .r8, .r9, .dx, .bx, .r10, .r11]
/-- The code from `l` copies `n` bytes, between `x` and `y`, from `S` to where `si` points, and goes on at `l'`. `keep` are
the registers that it leaves alone. -/
abbrev Copies (a : Arch) (keep : List R) (S n w : St → Nat) (x y : Nat) (l l' : Lab) : Prop :=
  ∀ {W : World} {Q : St → Prop} (s : St), Cp W s.si (S s) (n s) (w s) → x ≤ n s → n s ≤ y →
    (∀ t, Same keep s t → Cpd W s.m t.m s.si (S s) (n s) → Run (code a) W Q (code a l') t) → Run (code a) W Q (code a l) s
set_option hygiene false in
macro "copies" : tactic => `(tactic|
  (intro W Q s c h1 h2 k
   have hP := c.start s.m
   obtain ⟨lo, hi, n0, nw, src, off, top⟩ := c
   dsimp only at *
   cases a <;>
   · uc; xm
     refine .jmp (k _ (by same) (Cpd.of hP lo hi fun i a b => ?_))
     omega))
end Minlz.Decode
