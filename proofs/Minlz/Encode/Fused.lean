import Minlz.Encode.Mem
/-! Copies that take a few literals along, and copies from far: what they decode to, and their bytes. -/
namespace Minlz.Encode
open Minlz.Asm
open Minlz.Block (num length op short shortOp)
variable {ks : List (Option Block.Book)} {s0 r0 : Nat} {src b : Bytes} {e last n k off : Nat} {r : Bytes}

theorem fuB_op {k : Nat} (k1 : 1 ≤ k) (k2 : k ≤ 4) (h1 : 4 ≤ n) (h2 : n ≤ 11) (o1 : 64 ≤ off) (o2 : off < 65600) (l : Nat) :
    op l (fuB k off n ++ r) = some (⟨k, off, n⟩, r) ∧ shortOp (fuB k off n ++ r) = true := by
  have t := tag_toNat (v := 3 + 8 * (k - 1) + 32 * (n - 4)) (by omega)
  have m := num_bytesOf (w := 2) (x := off - 64) (r := r) (by omega)
  constructor
  · simp only [fuB, List.cons_append, op, t]
    rw [show (3 + 8 * (k - 1) + 32 * (n - 4)) % 4 = 3 by omega]
    simp only [m, bind, Option.bind_some, show (3 + 8 * (k - 1) + 32 * (n - 4)) / 4 % 2 = 0 by omega, ite_true]
    congr 3 <;> omega
  · simp only [fuB, List.cons_append, shortOp, t]
    rw [show (3 + 8 * (k - 1) + 32 * (n - 4)) % 4 = 3 by omega]
    simp only [show (3 + 8 * (k - 1) + 32 * (n - 4)) / 4 % 2 = 0 by omega, decide_true, Bool.true_or]
theorem op_c3 {t : BitVec 8} {r' : Bytes} {l x v k o : Nat} (h : t.toNat % 4 = 3) (h' : t.toNat / 4 % 2 = 1) (m : num 3 r = some (x, r'))
    (v1 : (t.toNat / 4 + 64 * x) / 8 % 64 = v) (v2 : (t.toNat / 4 + 64 * x) / 2 % 4 = k) (v3 : 65536 + (t.toNat / 4 + 64 * x) / 512 = o)
    (e : length v 61 4 64 r' = some (n, b)) (s : short v 61 r' = true) : op l (t :: r) = some (⟨k, o, n⟩, b) ∧ shortOp (t :: r) = true := by
  subst v3 v2 v1
  constructor
  · simp only [op, h, h', m, bind, Option.bind_some, Nat.one_ne_zero, ite_false, e]
  · simp only [shortOp, h, m, s, Bool.or_true]
theorem c3B_op {k : Nat} (k2 : k ≤ 3) (h1 : 4 ≤ n) (h2 : n < 16777216) (o1 : 65536 ≤ off) (o2 : off < 2162688) (l : Nat) :
    op l (c3B k off n ++ r) = some (⟨k, off, n⟩, r) ∧ shortOp (c3B k off n ++ r) = true := by
  have a := lenV_lt (n := n) (ext := 61) (least := 4) (more := 64) (by decide)
  have e := length_enc (n := n) (r := r) (ext := 61) (least := 4) (more := 64) (by omega) (by omega) (by omega) (by decide)
  have s := short_enc (n := n) (r := r) (ext := 61) (least := 4) (more := 64) (by omega) (by decide)
  obtain ⟨w, hw⟩ : ∃ w, w = 7 + 8 * k + 32 * lenV 61 4 64 n + 2048 * (off - 65536) := ⟨_, rfl⟩
  have q : c3B k off n ++ r = BitVec.ofNat 8 w :: (bytesOf 3 (w / 256) ++ (lenX 61 4 64 n ++ r)) := by
    simp only [c3B, ← hw, bytesOf, List.cons_append, List.nil_append]
  rw [q]
  exact op_c3 (x := w / 256) (by rw [BitVec.toNat_ofNat]; omega) (by rw [BitVec.toNat_ofNat]; omega) (num_bytesOf (by omega)) (by rw [BitVec.toNat_ofNat]; omega)
    (by rw [BitVec.toNat_ofNat]; omega) (by rw [BitVec.toNat_ofNat]; omega) e s
/-- The same of an operation that starts with `k` literals. -/
theorem Good.fused {k : Nat} (h : Good ks s0 r0 src b e last) (t : BitVec 8) (q : Bytes) (ne : t.toNat % 8 ≠ 4) (h1 : 0 < n) (h3 : e + k + n ≤ src.length) (o0 : 0 < off) (o1 : off ≤ e + k)
    (o : ∀ l r, op l (t :: q ++ r) = some (⟨k, off, n⟩, r)) (s : ∀ r, shortOp (t :: q ++ r) = true)
    (m : ∀ i, i < n → src.getD (e + k + i) 0 = src.getD (e + k + i - off) 0) : Good ks s0 r0 src (b ++ (t :: q ++ (src.drop e).take k)) (e + k + n) off := by
  have ne : ∀ K : Option Block.Book, K = none ∨ ¬ Block.isEntry t := fun K => Decode.not_entry (.inl ne)
  refine h.step (by omega) h3 o0 (fun K _ r => ?_) fun K _ r => ?_
  · have o := o last ((src.drop e).take k ++ r)
    simp only [List.cons_append, List.append_assoc] at o ⊢
    rw [Decode.dec_op (ne K) o, lits_good (by omega), ite_eq_right (by omega), cpy_good o0 o1 h3 m]
  · have o := o 0 ((src.drop e).take k ++ r)
    have s := s ((src.drop e).take k ++ r)
    simp only [List.cons_append, List.append_assoc] at o s ⊢
    rw [sh_op (ne K) o s]; exact congrArg _ (drop_good (k := k) (by omega))
theorem Good.fu {k : Nat} (h : Good ks s0 r0 src b e last) (k1 : 1 ≤ k) (k2 : k ≤ 4) (h1 : 4 ≤ n) (h2 : n ≤ 11) (h3 : e + k + n ≤ src.length) (o0 : 64 ≤ off)
    (o1 : off ≤ e + k) (o2 : off < 65600) (m : ∀ i, i < n → src.getD (e + k + i) 0 = src.getD (e + k + i - off) 0) :
    Good ks s0 r0 src (b ++ (fuB k off n ++ (src.drop e).take k)) (e + k + n) off :=
  h.fused _ _ (by rw [tag_toNat (by omega)]; omega) (by omega) h3 (by omega) o1 (fun l _ => (fuB_op k1 k2 h1 h2 o0 o2 l).1) (fun _ => (fuB_op k1 k2 h1 h2 o0 o2 0).2) m
theorem c3B_cons {k : Nat} : ∃ t q, c3B k off n = t :: q ∧ t.toNat % 8 ≠ 4 := ⟨_, _, rfl, by rw [BitVec.toNat_ofNat]; omega⟩
theorem Good.c3 {k : Nat} (h : Good ks s0 r0 src b e last) (k2 : k ≤ 3) (h1 : 4 ≤ n) (h2 : n < 16777216) (h3 : e + k + n ≤ src.length) (o0 : 65536 ≤ off)
    (o1 : off ≤ e + k) (o2 : off < 2162688) (m : ∀ i, i < n → src.getD (e + k + i) 0 = src.getD (e + k + i - off) 0) :
    Good ks s0 r0 src (b ++ (c3B k off n ++ (src.drop e).take k)) (e + k + n) off := by
  obtain ⟨t, q, x, ne⟩ := c3B_cons (k := k) (off := off) (n := n)
  have o := fun l r => c3B_op (r := r) k2 h1 h2 o0 o2 l
  rw [x] at o ⊢
  exact h.fused _ _ ne (by omega) h3 (by omega) o1 (fun l r => (o l r).1) (fun r => (o 0 r).2) m

/-! ### In numbers -/
/-- The fields of a Copy3 do not overlap. -/
theorem or_add {a b : Nat} (ha : a % 2048 < 32) (hb : b % 32 = 0) (hb' : b < 2048) : a ||| b = a + b := by
  have e1 := Nat.two_pow_add_eq_or_of_lt (i := 11) (b := a % 2048) (by omega) (a / 2048)
  have e2 := Nat.two_pow_add_eq_or_of_lt (i := 5) (b := a % 2048) (by omega) (b / 32)
  have e3 := Nat.two_pow_add_eq_or_of_lt (i := 11) (b := 2 ^ 5 * (b / 32) + a % 2048) (by omega) (a / 2048)
  have h1 : a = 2 ^ 11 * (a / 2048) + a % 2048 := by omega
  have h2 : b = 2 ^ 5 * (b / 32) := by omega
  calc a ||| b = (2 ^ 11 * (a / 2048) + a % 2048) ||| (2 ^ 5 * (b / 32)) := by rw [← h1, ← h2]
    _ = 2 ^ 11 * (a / 2048) ||| (2 ^ 5 * (b / 32) ||| a % 2048) := by rw [e1, Nat.or_assoc, Nat.or_comm (a % 2048)]
    _ = 2 ^ 11 * (a / 2048) + (2 ^ 5 * (b / 32) + a % 2048) := by rw [e3, e2]
    _ = a + b := by omega
theorem fuB_1 {k : Nat} : fuB k off n = bytesOf 1 (3 + 8 * (k - 1) + 32 * (n - 4)) ++ bytesOf 2 (off - 64) := rfl
macro "c3_cases" : tactic => `(tactic|
  (simp only [c3B, lenV, lenX, width, Nat.add_sub_cancel]
   repeat first | rw [ite_eq_left (by omega)] | rw [ite_eq_right (by omega)]
   try simp only [List.append_nil]
   try congr 2 <;> omega))
theorem c3B_1 {k g : Nat} (h : n < 65) : c3B k (g + 65536) n = bytesOf 4 (7 + 8 * k + 32 * (n - 4) + 2048 * g) := by c3_cases
theorem c3B_2 {k g : Nat} (h : 65 ≤ n) (h' : n < 320) : c3B k (g + 65536) n = bytesOf 4 (7 + 8 * k + 1952 + 2048 * g) ++ bytesOf 1 (n - 64) := by c3_cases
theorem c3B_3 {k g : Nat} (h : 320 ≤ n) (h' : n < 65600) : c3B k (g + 65536) n = bytesOf 4 (7 + 8 * k + 1984 + 2048 * g) ++ bytesOf 2 (n - 64) := by c3_cases
theorem c3B_4 {k g : Nat} (h : 65600 ≤ n) : c3B k (g + 65536) n = bytesOf 4 (7 + 8 * k + 2016 + 2048 * g) ++ bytesOf 3 (n - 64) := by c3_cases

/-! ### Differences from far
Lean's kernel can get lost in a subtraction of a number as large as 65536, so these name the difference instead. -/
section
variable {Lab : Type} {code : Lab → List (Ln Lab)} {W : World} {Q : St → Prop} {c : List (Ln Lab)} {s : St} {d b : R} {K : Nat}
theorem _root_.Minlz.Asm.Run.lea_far (h : K ≤ s.get b ∧ s.get b < W32) (g : ∀ v, v + K = s.get b → Run code W Q c (s.set d v)) :
    Run code W Q (.i (.lea .d d ⟨b, none, 0, K, .x1⟩) :: c) s := by
  refine .i trivial ?_
  simp only [next, Sz.opd, St.ea, St.idx, Sc.mul, Nat.add_zero]
  exact g _ (by omega)
theorem _root_.Minlz.Asm.Run.sub_far (h : K ≤ s.get b ∧ s.get b < W32) (g : ∀ v, v + K = s.get b → Run code W Q c ((s.fl none none).set d v)) :
    Run code W Q (.i (.sub d b (.i K)) :: .i (.mov .d d (.r d)) :: c) s := by
  refine .i trivial (.i trivial ?_)
  have e : ∀ x, (((s.set d x).fl none none).set d ((((s.set d x).fl none none).get d) % W32)) = (s.fl none none).set d (x % W32) := by
    intro x; cases d <;> first | rfl | (simp only [St.set, St.fl, St.get, ite_true]; congr; funext m; split <;> rfl)
  simp only [next, Sz.opd, St.src] at *
  rw [e]
  exact g _ (by omega)
/-- `K` before `p`, or a negative number of 32 bits if there is nothing so far back. -/
@[reducible] def Back (K p v : Nat) : Prop := (K ≤ p ∧ v + K = p) ∨ (p < K ∧ v + K = p + W32)
theorem _root_.Minlz.Asm.Run.lea_back (h : K < W32 ∧ s.get b < W32) (g : ∀ v, Back K (s.get b) v → Run code W Q c (s.set d v)) :
    Run code W Q (.i (.lea .d d ⟨b, none, 0, K, .x1⟩) :: c) s := by
  refine .i trivial ?_
  simp only [next, Sz.opd, St.ea, St.idx, Sc.mul, Nat.add_zero]
  exact g _ (by unfold Back; omega)
theorem _root_.Minlz.Asm.Run.sub_back (h : K < W32 ∧ s.get b < W32) (g : ∀ v, Back K (s.get b) v → Run code W Q c ((s.fl none none).set d v)) :
    Run code W Q (.i (.sub d b (.i K)) :: .i (.mov .d d (.r d)) :: c) s := by
  refine .i trivial (.i trivial ?_)
  have e : ∀ x, (((s.set d x).fl none none).set d ((((s.set d x).fl none none).get d) % W32)) = (s.fl none none).set d (x % W32) := by
    intro x; cases d <;> first | rfl | (simp only [St.set, St.fl, St.get, ite_true]; congr; funext m; split <;> rfl)
  simp only [next, Sz.opd, St.src] at *
  rw [e]
  exact g _ (by unfold Back; omega)
end
/-- All instructions up to a jump, with a name for the difference of an offset and 65536. -/
macro "xf" h:ident : tactic => `(tactic| repeat first
  | (refine Run.lea_far (K := 65536) ?_ ?_; (dsimp only [St.get]; omega); intro g $h:ident; dsimp only [St.get] at $h:ident; dsimp only [St.set, St.get])
  | (refine Run.sub_far (K := 65536) ?_ ?_; (dsimp only [St.get]; omega); intro g $h:ident; dsimp only [St.get] at $h:ident; dsimp only [St.set, St.get, St.fl])
  | x1)
/-- The end of a Copy3 with literals, whose header is as the term says. Each level has its own rule for it. `hg` names the difference of the offset and 65536. -/
syntax "with3 " term : tactic
set_option hygiene false in
/-- A copy from 65600 or more back with its literals, once `hg` is known: a case for each number of bytes that its length takes. -/
macro "far_ends" : tactic => `(tactic|
  (xj c4
   · uc; xs; rw [or_add (by omega) (by omega) (by omega)]; refine .jmp ?_
     with3 (c3B_1 (by omega))
   xs; xj c1
   · uc; xs; refine .jmp ?_
     with3 (c3B_2 (by omega) (by omega))
   xs; xj c2
   · uc; xs; refine .jmp ?_
     with3 (c3B_3 (by omega) (by omega))
   · xs; refine .jmp ?_
     with3 (c3B_4 (by omega))))
/-- One of two registers. -/
theorem _root_.Minlz.Asm.Run.sel {Lab} {code : Lab → List (Ln Lab)} {W : World} {Q : St → Prop} {c} {s : St} {q : Cond} {z : Sz} {d n m : R} {b : Bool} (h : holds s q = some b)
    (g : ∀ v, (b = true ∧ v = z.opd (s.get n)) ∨ (b = false ∧ v = z.opd (s.get m)) → Run code W Q c (s.set d v)) :
    Run code W Q (.i (.csel q z d n m) :: c) s := by
  refine .i (by dsimp only [ok]; rw [h]; exact Option.some_ne_none _) (g _ ?_)
  rw [h]; cases b <;> simp
end Minlz.Encode
