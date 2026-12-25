import Minlz.Decode.Ops
import Minlz.Spec.Encode
/-! The operations that the encoders write, byte by byte, and what each does to a block that is good so far. -/
namespace Minlz.Encode
open Minlz.Block (num length op short shortOp shorts copy dictDecode DictEncodes)
open Minlz.Asm (Bytes)
open Minlz.Decode (lits)

/-! ### Whether all lengths are short, without fuel -/
def sh (b : Bytes) : Bool := shorts b.length b
theorem shorts_fuel : ∀ n b, b.length ≤ n → shorts n b = sh b := by
  intro n
  induction n using Nat.strongRecOn with
  | _ n ih =>
  intro b h
  match b, n, h with
  | [], 0, _ => rfl
  | [], n + 1, _ => rfl
  | t :: b, n + 1, h =>
    simp only [List.length_cons] at h
    simp only [sh, List.length_cons, shorts]
    congr 1
    cases e : op 0 (t :: b) with
    | none => rfl
    | some x =>
      have := Block.op_lt e; simp only [List.length_cons] at this
      dsimp only
      rw [ih n (by omega) _ (by simp; omega)]
      by_cases c : b.length < n + 1
      · rw [ih b.length c _ (by simp; omega)]
      · omega
theorem sh_op {t b o r} (h : op 0 (t :: b) = some (o, r)) (s : shortOp (t :: b) = true) : sh (t :: b) = sh (r.drop o.lits) := by
  have := Block.op_lt h; simp only [List.length_cons] at this
  simp only [sh, List.length_cons, shorts, s, h, Bool.true_and]
  exact shorts_fuel _ _ (by simp; omega)

/-! ### A block that is good so far -/
/-- Behind the first `s0` bytes of `src`, with `r0` as the offset for a repeat, `b` decodes to the first `e`, whatever follows, and `last` is then that offset. -/
structure Good (s0 r0 : Nat) (src b : Bytes) (e last : Nat) : Prop where
  le : e ≤ src.length
  pos : 0 < last
  behind : s0 ≤ e
  dec : ∀ r, Decode.dec .none src.length r0 (b ++ r) (src.take s0) = Decode.dec .none src.length last r (src.take e)
  sh : ∀ r, sh (b ++ r) = sh r

variable {s0 r0 : Nat} {src b p : Bytes} {e e' last last' n k off size : Nat} {r : Bytes} {F : Bytes → Bytes → Option Bytes}

theorem Good.start (h : s0 ≤ src.length) (h' : 0 < r0) : Good s0 r0 src [] s0 r0 := ⟨h, h', Nat.le_refl _, fun r => by simp, fun r => rfl⟩
theorem Good.step (h : Good s0 r0 src b e last) (h0 : e ≤ e') (h1 : e' ≤ src.length) (h2 : 0 < last')
    (hd : ∀ r, Decode.dec .none src.length last (p ++ r) (src.take e) = Decode.dec .none src.length last' r (src.take e'))
    (hs : ∀ r, Encode.sh (p ++ r) = Encode.sh r) : Good s0 r0 src (b ++ p) e' last' :=
  ⟨h1, h2, Nat.le_trans h.behind h0, fun r => by rw [List.append_assoc, h.dec, hd], fun r => by rw [List.append_assoc, h.sh, hs]⟩
theorem Good.done (h : Good s0 r0 src b src.length last) (hs : s0 ≤ src.length) (hl : b.length ≤ src.length - s0) : DictEncodes (src.take s0) r0 (src.drop s0) b := by
  have lt : (src.take s0).length = s0 := by simp; omega
  refine ⟨?_, by simpa using hl, ?_⟩
  · have := h.dec []
    rw [List.append_nil, Decode.dec_nil, List.take_length, ite_eq_left rfl, Decode.dec, Decode.rest, Option.bind_eq_some_iff] at this
    obtain ⟨o, h1, h2⟩ := this
    simp only [Decode.Dict.none, List.nil_append, List.length_nil, Nat.zero_add, List.drop_zero] at h1 h2
    split at h2
    · cases h2
      simp only [dictDecode, lt, List.length_drop, show s0 + (src.length - s0) = src.length by omega, h1, Option.bind_some, ite_true]
    · cases h2
  · have := h.sh []; rw [List.append_nil] at this; exact this

/-! ### Lengths -/
/-- `w` bytes of `x`, little-endian. -/
def bytesOf : Nat → Nat → Bytes
  | 0, _ => []
  | w + 1, x => BitVec.ofNat 8 x :: bytesOf w (x / 256)
theorem num_bytesOf {w x : Nat} (h : x < 256 ^ w) : num w (bytesOf w x ++ r) = some (x, r) := by
  induction w generalizing x with
  | zero => simp only [Nat.pow_zero] at h; simp [bytesOf, num]; omega
  | succ w ih =>
    rw [Nat.pow_succ] at h
    simp only [bytesOf, List.cons_append, num, ih (Nat.div_lt_of_lt_mul (by rw [Nat.mul_comm]; exact h)), Option.map_some, BitVec.toNat_ofNat]
    congr 2; omega

/-- How many bytes the number `x` that follows a tag takes: 1, 2 or 3. -/
def width (x : Nat) : Nat := if x < 256 then 1 else if x < 65536 then 2 else 3
/-- What a tag holds for a length `n`, and the bytes that follow. A tag holds values below `ext`, which are `n - least`.
Otherwise what follows is `n - more`. -/
def lenV (ext least more n : Nat) : Nat := if n < least + ext then n - least else ext - 1 + width (n - more)
def lenX (ext least more n : Nat) : Bytes := if n < least + ext then [] else bytesOf (width (n - more)) (n - more)

theorem width_lt {x : Nat} (h : x < 16777216) : x < 256 ^ width x := by unfold width; (repeat' split) <;> simp <;> omega
theorem width_ge {x : Nat} (h : 1 < width x) : 256 ^ (width x - 1) ≤ x := by
  unfold width at *
  by_cases a : x < 256
  · simp [a] at h
  · by_cases b : x < 65536 <;> simp [a, b] <;> omega
theorem width_pos {x : Nat} : 0 < width x ∧ width x ≤ 3 := by unfold width; (repeat' split) <;> omega
theorem length_enc {ext least more : Nat} (h1 : least ≤ n) (h2 : more ≤ least + ext) (h3 : n < more + 16777216) (h0 : 0 < ext) :
    length (lenV ext least more n) ext least more (lenX ext least more n ++ r) = some (n, r) := by
  unfold lenV lenX length
  have w := width_pos (x := n - more)
  by_cases c : n < least + ext
  · simp only [c, ite_true]; rw [ite_eq_left (by omega)]; simp; omega
  · simp only [c, ite_false]
    rw [ite_eq_right (by omega), show ext - 1 + width (n - more) - ext + 1 = width (n - more) by omega,
      num_bytesOf (width_lt (by omega))]
    simp; omega
theorem short_enc {ext least more : Nat} (h3 : n < more + 16777216) (h0 : 0 < ext) :
    short (lenV ext least more n) ext (lenX ext least more n ++ r) = true := by
  unfold lenV lenX short
  have w := width_pos (x := n - more)
  by_cases c : n < least + ext
  · simp only [c, ite_true, Bool.or_eq_true, decide_eq_true_eq]; left; omega
  · simp only [c, ite_false, Bool.or_eq_true, decide_eq_true_eq]
    by_cases d : width (n - more) = 1
    · left; omega
    · right
      rw [show ext - 1 + width (n - more) - ext + 1 = width (n - more) by omega, num_bytesOf (width_lt (by omega))]
      simp only [decide_eq_true_eq]
      rw [show ext - 1 + width (n - more) - ext = width (n - more) - 1 by omega]
      exact width_ge (by omega)
theorem lenV_lt {ext least more : Nat} (h0 : 0 < ext) : lenV ext least more n < ext + 3 := by
  unfold lenV; have := width_pos (x := n - more); split <;> omega

/-! ### Literals and copies of the source -/
theorem getD_take {i : Nat} (h : i < e) : (src.take e).getD i 0 = src.getD i 0 := by
  simp [List.getD_eq_getElem?_getD, h]
theorem copy_take (h0 : 0 < off) (h1 : off ≤ e) (h2 : e + n ≤ src.length)
    (h : ∀ i, i < n → src.getD (e + i) 0 = src.getD (e + i - off) 0) : copy off n (src.take e) = src.take (e + n) := by
  have l : (src.take e).length = e := by simp; omega
  have l' := Block.copy_length off n (src.take e)
  have key : ∀ i, i < e + n → (copy off n (src.take e)).getD i 0 = src.getD i 0 := by
    intro i
    induction i using Nat.strongRecOn with
    | _ i ih =>
    intro hi
    by_cases c : i < e
    · rw [Asm.copy_lt _ _ (by omega), getD_take c]
    · rw [Asm.copy_ge _ _ h0 (by omega) (by omega) (by omega), ih _ (by omega) (by omega)]
      have := h (i - e) (by omega)
      rw [show e + (i - e) = i by omega] at this; exact this.symm
  apply List.ext_getElem (by simp; omega)
  intro i h1 h2
  have := key i (by omega)
  simpa [List.getD_eq_getElem?_getD, h1, List.getElem?_eq_getElem, show i < src.length by omega] using this
theorem cpy_good (h0 : 0 < off) (h1 : off ≤ e) (h2 : e + n ≤ src.length)
    (h : ∀ i, i < n → src.getD (e + i) 0 = src.getD (e + i - off) 0) :
    Decode.cpy .none src.length n off r (src.take e) = Decode.dec .none src.length off r (src.take (e + n)) := by
  have l : (src.take e).length = e := by simp; omega
  rw [Decode.cpy, ite_eq_right (by omega), show Decode.grow .none off n (src.take e) = copy off n (src.take e) from rfl, copy_take h0 h1 h2 h]
theorem lits_good (h2 : e + k ≤ src.length) :
    lits src.length k ((src.drop e).take k ++ r) (src.take e) F = F r (src.take (e + k)) := by
  have l : (src.take e).length = e := by simp; omega
  have l' : ((src.drop e).take k).length = k := by simp; omega
  rw [lits, ite_eq_right (by simp only [List.length_append]; omega), List.drop_left' l', List.take_left' l', List.take_add]
theorem drop_good (h2 : e + k ≤ src.length) : ((src.drop e).take k ++ r).drop k = r := List.drop_left' (by simp; omega)

/-! ### The operations -/
/-- A tag. -/
def tag (v : Nat) : BitVec 8 := BitVec.ofNat 8 v
theorem tag_toNat {v : Nat} (h : v < 256) : (tag v).toNat = v := by simp [tag]; omega

/-- `n` literals, less the literals themselves. -/
def litB (n : Nat) : Bytes := tag (8 * lenV 29 1 30 n) :: lenX 29 1 30 n
/-- `n` bytes from the last offset. -/
def repB (n : Nat) : Bytes := tag (8 * lenV 29 1 30 n + 4) :: lenX 29 1 30 n
/-- `n` bytes from `off` back, `off` at most 1024 and `n` at most 273. -/
def c1B (off n : Nat) : Bytes :=
  tag ((off - 1) % 4 * 64 + 4 * (if n < 19 then n - 4 else 15) + 1) :: tag ((off - 1) / 4) :: if n < 19 then [] else [tag (n - 18)]
/-- `n` bytes from `off` back, `off` from 64 to 65599. -/
def c2B (off n : Nat) : Bytes := tag (4 * lenV 61 4 64 n + 2) :: (bytesOf 2 (off - 64) ++ lenX 61 4 64 n)
/-- 1 to 4 literals, less the literals themselves, and then 4 to 11 bytes from `off` back. -/
def fuB (k off n : Nat) : Bytes := tag (3 + 8 * (k - 1) + 32 * (n - 4)) :: bytesOf 2 (off - 64)
/-- Up to 3 literals, less the literals themselves, and then `n` bytes from `off` back, `off` from 65536. -/
def c3B (k off n : Nat) : Bytes := bytesOf 4 (7 + 8 * k + 32 * lenV 61 4 64 n + 2048 * (off - 65536)) ++ lenX 61 4 64 n

theorem litB_op (h1 : 0 < n) (h2 : n < 16777216) (l : Nat) :
    op l (litB n ++ r) = some (⟨n, l, 0⟩, r) ∧ shortOp (litB n ++ r) = true := by
  have a := lenV_lt (n := n) (ext := 29) (least := 1) (more := 30) (by decide)
  have t := tag_toNat (v := 8 * lenV 29 1 30 n) (by omega)
  have e := length_enc (n := n) (r := r) (ext := 29) (least := 1) (more := 30) (by omega) (by omega) (by omega) (by decide)
  have s := short_enc (n := n) (r := r) (ext := 29) (least := 1) (more := 30) (by omega) (by decide)
  constructor
  · simp only [litB, List.cons_append, op, t]
    rw [show 8 * lenV 29 1 30 n % 4 = 0 by omega]
    simp only [show 8 * lenV 29 1 30 n / 4 / 2 = lenV 29 1 30 n by omega, show 8 * lenV 29 1 30 n / 4 % 2 = 0 by omega, e]
    rfl
  · simp only [litB, List.cons_append, shortOp, t]
    rw [show 8 * lenV 29 1 30 n % 4 = 0 by omega]
    simp only [show 8 * lenV 29 1 30 n / 4 / 2 = lenV 29 1 30 n by omega, s]
theorem repB_op (h1 : 0 < n) (h2 : n < 16777216) (l : Nat) :
    op l (repB n ++ r) = some (⟨0, l, n⟩, r) ∧ shortOp (repB n ++ r) = true := by
  have a := lenV_lt (n := n) (ext := 29) (least := 1) (more := 30) (by decide)
  have t := tag_toNat (v := 8 * lenV 29 1 30 n + 4) (by omega)
  have e := length_enc (n := n) (r := r) (ext := 29) (least := 1) (more := 30) (by omega) (by omega) (by omega) (by decide)
  have s := short_enc (n := n) (r := r) (ext := 29) (least := 1) (more := 30) (by omega) (by decide)
  constructor
  · simp only [repB, List.cons_append, op, t]
    rw [show (8 * lenV 29 1 30 n + 4) % 4 = 0 by omega]
    simp only [show (8 * lenV 29 1 30 n + 4) / 4 / 2 = lenV 29 1 30 n by omega, show (8 * lenV 29 1 30 n + 4) / 4 % 2 = 1 by omega, e]
    rfl
  · simp only [repB, List.cons_append, shortOp, t]
    rw [show (8 * lenV 29 1 30 n + 4) % 4 = 0 by omega]
    simp only [show (8 * lenV 29 1 30 n + 4) / 4 / 2 = lenV 29 1 30 n by omega, s]
theorem c1B_op (h1 : 4 ≤ n) (h2 : n ≤ 273) (o1 : 0 < off) (o2 : off ≤ 1024) (l : Nat) :
    op l (c1B off n ++ r) = some (⟨0, off, n⟩, r) ∧ shortOp (c1B off n ++ r) = true := by
  have t := tag_toNat (v := (off - 1) % 4 * 64 + 4 * (if n < 19 then n - 4 else 15) + 1) (by split <;> omega)
  have t1 := tag_toNat (v := (off - 1) / 4) (by omega)
  constructor
  · simp only [c1B, List.cons_append, op, t]
    rw [show ((off - 1) % 4 * 64 + 4 * (if n < 19 then n - 4 else 15) + 1) % 4 = 1 by omega]
    simp only [num, Option.map_some, bind, Option.bind_some, t1]
    by_cases c : n < 19
    · simp only [c, ite_true, List.nil_append]
      rw [Decode.len_lt (by omega)]; simp only [Option.bind_some]; congr 3 <;> omega
    · have t2 := tag_toNat (v := n - 18) (by omega)
      simp only [c, ite_false, List.cons_append, List.nil_append]
      rw [Decode.len_ge 1 (by omega) (by decide)]; simp only [num, Option.map_some, Option.bind_some, t2]; congr 3 <;> omega
  · simp only [c1B, List.cons_append, shortOp, t]
    rw [show ((off - 1) % 4 * 64 + 4 * (if n < 19 then n - 4 else 15) + 1) % 4 = 1 by omega]; rfl
theorem c2B_op (h1 : 4 ≤ n) (h2 : n < 16777216) (o1 : 64 ≤ off) (o2 : off < 65600) (l : Nat) :
    op l (c2B off n ++ r) = some (⟨0, off, n⟩, r) ∧ shortOp (c2B off n ++ r) = true := by
  have a := lenV_lt (n := n) (ext := 61) (least := 4) (more := 64) (by decide)
  have t := tag_toNat (v := 4 * lenV 61 4 64 n + 2) (by omega)
  have e := length_enc (n := n) (r := r) (ext := 61) (least := 4) (more := 64) (by omega) (by omega) (by omega) (by decide)
  have s := short_enc (n := n) (r := r) (ext := 61) (least := 4) (more := 64) (by omega) (by decide)
  have m := num_bytesOf (w := 2) (x := off - 64) (r := lenX 61 4 64 n ++ r) (by omega)
  constructor
  · simp only [c2B, List.cons_append, List.append_assoc, op, t]
    rw [show (4 * lenV 61 4 64 n + 2) % 4 = 2 by omega]
    simp only [show (4 * lenV 61 4 64 n + 2) / 4 = lenV 61 4 64 n by omega, m, bind, Option.bind_some, e]
    congr 3; omega
  · simp only [c2B, List.cons_append, List.append_assoc, shortOp, t]
    rw [show (4 * lenV 61 4 64 n + 2) % 4 = 2 by omega]
    simp only [show (4 * lenV 61 4 64 n + 2) / 4 = lenV 61 4 64 n by omega]
    rw [show (bytesOf 2 (off - 64) ++ (lenX 61 4 64 n ++ r)).drop 2 = lenX 61 4 64 n ++ r from rfl]; exact s

/-- An operation that a good block can go on with. -/
theorem Good.lit (h : Good s0 r0 src b e last) (h1 : 0 < n) (h2 : n < 16777216) (h3 : e + n ≤ src.length) :
    Good s0 r0 src (b ++ (litB n ++ (src.drop e).take n)) (e + n) last := by
  refine h.step (by omega) h3 h.pos (fun r => ?_) fun r => ?_
  · have o := (litB_op (r := (src.drop e).take n ++ r) h1 h2 last).1
    rw [List.append_assoc]; simp only [litB, List.cons_append] at o ⊢
    rw [Decode.dec_op (.inl rfl) o, lits_good h3, ite_eq_left rfl]
  · have o := litB_op (r := (src.drop e).take n ++ r) h1 h2 0
    rw [List.append_assoc]; simp only [litB, List.cons_append] at o ⊢
    rw [sh_op o.1 o.2, drop_good h3]
theorem Good.cp (h : Good s0 r0 src b e last) (t : BitVec 8) (q : Bytes) (h1 : 0 < n) (h3 : e + n ≤ src.length) (o0 : 0 < off) (o1 : off ≤ e)
    (o : ∀ r, op last (t :: q ++ r) = some (⟨0, off, n⟩, r)) (o' : ∀ r, ∃ off', op 0 (t :: q ++ r) = some (⟨0, off', n⟩, r))
    (s : ∀ r, shortOp (t :: q ++ r) = true)
    (m : ∀ i, i < n → src.getD (e + i) 0 = src.getD (e + i - off) 0) : Good s0 r0 src (b ++ t :: q) (e + n) off := by
  refine h.step (by omega) h3 o0 (fun r => ?_) fun r => ?_
  · have o := o r
    simp only [List.cons_append] at o ⊢
    rw [Decode.dec_op (.inl rfl) o, Decode.lits_zero (by simp; omega), ite_eq_right (by omega), cpy_good o0 o1 h3 m]
  · obtain ⟨_, o⟩ := o' r
    have s := s r
    simp only [List.cons_append] at o s ⊢
    rw [sh_op o s]; rfl
theorem Good.rep (h : Good s0 r0 src b e last) (h1 : 0 < n) (h2 : n < 16777216) (h3 : e + n ≤ src.length) (o1 : last ≤ e)
    (m : ∀ i, i < n → src.getD (e + i) 0 = src.getD (e + i - last) 0) : Good s0 r0 src (b ++ repB n) (e + n) last :=
  h.cp _ _ h1 h3 h.pos o1 (fun r => (repB_op h1 h2 last).1) (fun r => ⟨_, (repB_op h1 h2 0).1⟩) (fun r => (repB_op h1 h2 0).2) m
theorem Good.c1 (h : Good s0 r0 src b e last) (h1 : 4 ≤ n) (h2 : n ≤ 273) (h3 : e + n ≤ src.length) (o0 : 0 < off) (o1 : off ≤ e) (o2 : off ≤ 1024)
    (m : ∀ i, i < n → src.getD (e + i) 0 = src.getD (e + i - off) 0) : Good s0 r0 src (b ++ c1B off n) (e + n) off :=
  h.cp _ _ (by omega) h3 o0 o1 (fun r => (c1B_op h1 h2 o0 o2 last).1) (fun r => ⟨_, (c1B_op h1 h2 o0 o2 0).1⟩) (fun r => (c1B_op h1 h2 o0 o2 0).2) m
theorem Good.c2 (h : Good s0 r0 src b e last) (h1 : 4 ≤ n) (h2 : n < 16777216) (h3 : e + n ≤ src.length) (o0 : 64 ≤ off) (o1 : off ≤ e) (o2 : off < 65600)
    (m : ∀ i, i < n → src.getD (e + i) 0 = src.getD (e + i - off) 0) : Good s0 r0 src (b ++ c2B off n) (e + n) off :=
  h.cp _ _ (by omega) h3 (by omega) o1 (fun r => (c2B_op h1 h2 o0 o2 last).1) (fun r => ⟨_, (c2B_op h1 h2 o0 o2 0).1⟩) (fun r => (c2B_op h1 h2 o0 o2 0).2) m
end Minlz.Encode
