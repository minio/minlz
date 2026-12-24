import Minlz.Huffman.Gather
import Minlz.Huffman.AMD64.Tac
import Minlz.Huffman.AMD64.EncodeCode
/-! The Huffman encoder: `gatherAVX2Asm`, which ranks the bytes one by one, stores the ranks 2 at a time, and then looks for the largest one. -/
namespace Minlz.Huffman.AMD64.Gather
open Minlz.Asm
open Minlz.Huffman.Gather
set_option linter.unusedSimpArgs false
variable {W : World} {Q : St → Prop} {D S T n k : Nat} {m0 f : Nat → Byte}

/-! ### The table in the frame, whose entries are 256 times the ranks -/
def rowI (q : Nat) : List (Ln Lab) := [.i (.avx2 (.wide .x0 ⟨.r11, none, 16 * q, 0, .x1⟩)), .i (.avx2 (.shi true 32 8 .x0 .x0)), .i (.avx2 (.sta (32 * q) .x0))]
def rows (q : Nat) : Nat → List (Ln Lab)
  | 0 => []
  | μ + 1 => rowI q ++ rows (q + 1) μ
/-- The first `c` entries. -/
def Hi (f a : Nat → Byte) (c : Nat) : Prop := ∀ i, i < c → a (2 * i) = 0 ∧ a (2 * i + 1) = f i
theorem Hi.le {a : Nat → Byte} {c i : Nat} (h : Hi f a c) (hi : i < c) : le a (2 * i) 2 = 256 * (f i).toNat := by
  obtain ⟨h1, h2⟩ := h i hi
  simp only [Asm.le, h1, h2, show (0 : Byte).toNat = 0 from rfl]; omega
theorem shl8 {x : Nat → Byte} {v : Byte} {i : Nat} (h0 : x (2 * i) = v) (h1 : x (2 * i + 1) = 0) : lane 2 x i * 2 ^ 8 = 256 * v.toNat := by
  simp only [lane, Asm.le, h0, h1, show (0 : Byte).toNat = 0 from rfl]; omega
theorem row_ok {c' : List (Ln Lab)} {q : Nat} (tab : ∀ a w, T ≤ a → a + w ≤ T + 256 → W.ro a w) (top : T + 256 < 281474976710656) (hq : q < 16) (arr : W.arr = 64) {s : St} (r11 : s.r11 = T)
    (h : Hi (fun i => s.m (T + i)) s.zs.a (16 * q)) (g : ∀ X A, Hi (fun i => s.m (T + i)) A (16 * (q + 1)) → Run code W Q c' { s with x0 := X, zs := { s.zs with a := A } }) : Run code W Q (rowI q ++ c') s := by
  have ea : s.ea ⟨.r11, none, 16 * q, 0, .x1⟩ = T + 16 * q := by dsimp only [St.ea, St.get, St.idx, Sc.mul]; rw [r11]; omega
  refine .i ?_ (.i trivial (.i ?_ (g _ _ fun i hi => ?_)))
  · dsimp only [ok, Y.ok, Rd]; rw [ea]; exact .inr (.inr (tab _ _ (by omega) (by omega)))
  · dsimp only [ok, Y.ok]; omega
  · dsimp only [next, Y.next, St.setx, St.getx]; rw [ea]
    by_cases c : i < 16 * q
    · rw [put_out (by omega), put_out (by omega)]; exact h i c
    · obtain ⟨t, rfl⟩ : ∃ t, i = 16 * q + t := ⟨i - 16 * q, by omega⟩
      have e := shl8 (x := fun j => if j % 2 = 0 then s.m (T + 16 * q + j / 2) else 0) (i := t) (v := s.m (T + (16 * q + t)))
        ((ite_eq_left (by omega)).trans (congrArg s.m (by omega))) (ite_eq_right (by omega))
      have b := (s.m (T + (16 * q + t))).isLt
      constructor
      · unfold put; rw [ite_eq_left (by omega), ite_eq_left (by omega)]; unfold lanes
        rw [show (2 * (16 * q + t) - 32 * q) / 2 = t by omega, show (2 * (16 * q + t) - 32 * q) % 2 = 0 by omega]
        simp only [ite_true]; rw [e]; unfold byteOf
        apply BitVec.eq_of_toNat_eq; rw [BitVec.toNat_ofNat, Nat.pow_zero, Nat.div_one]; exact Nat.mul_mod_right 256 _
      · unfold put; rw [ite_eq_left (by omega), ite_eq_left (by omega)]; unfold lanes
        rw [show (2 * (16 * q + t) + 1 - 32 * q) / 2 = t by omega, show (2 * (16 * q + t) + 1 - 32 * q) % 2 = 1 by omega]
        simp only [ite_true]; rw [e]; unfold byteOf
        apply BitVec.eq_of_toNat_eq; rw [BitVec.toNat_ofNat, Nat.pow_one, Nat.mul_div_cancel_left _ (by decide)]; exact Nat.mod_eq_of_lt b
theorem rows_ok {c' : List (Ln Lab)} (tab : ∀ a w, T ≤ a → a + w ≤ T + 256 → W.ro a w) (top : T + 256 < 281474976710656) (arr : W.arr = 64) : ∀ (μ q : Nat) {s : St}, q + μ = 16 → s.r11 = T →
    Hi (fun i => s.m (T + i)) s.zs.a (16 * q) → (∀ X A, Hi (fun i => s.m (T + i)) A 256 → Run code W Q c' { s with x0 := X, zs := { s.zs with a := A } }) → Run code W Q (rows q μ ++ c') s
  | 0, q, s, e, _, h, g => g s.x0 s.zs.a (by obtain rfl : q = 16 := e; exact h)
  | μ + 1, q, s, e, r, h, g => by
    rw [rows, List.append_assoc]
    exact row_ok tab top (by omega) arr r h fun X A h' => rows_ok tab top arr μ (q + 1) (by omega) r h' fun X' A' h'' => g X' A' h''

/-! ### Two bytes -/
def pairI (a lo hi : R) (o : Nat) : List (Ln Lab) := [.i (.ext lo a 8), .i (.avx2 (.hi hi a)), .i (.ld 1 lo ⟨.r11, some lo, 0, 0, .x1⟩), .i (.avx2 (.addw lo hi .x2 0)), .i (.st 2 ⟨.r8, some .r12, o, 0, .x1⟩ lo)]
/-- What does not change in the loop. -/
structure Base (D S T k : Nat) (m0 : Nat → Byte) (s : St) : Prop where
  r8 : s.r8 = D
  r9 : s.r9 = S
  r11 : s.r11 = T
  r12 : s.r12 = k
  hi : Hi (fun i => m0 (T + i)) s.zs.a 256
theorem pair_ok (I : In W D S T n) (arr : W.arr = 64) {c' : List (Ln Lab)} {a lo hi : R} (h : (a = .ax ∧ lo = .cx ∧ hi = .dx) ∨ (a = .bx ∧ lo = .si ∧ hi = .di)) {o : Nat} {s : St} (B : Base D S T k m0 s)
    (K : ∀ i, i < 256 → s.m (T + i) = m0 (T + i)) (ho : k + o + 2 ≤ n) {b0 b1 : Byte} (h0 : s.get a % 256 = b0.toNat) (h1 : s.get a / 256 % 256 = b1.toNat)
    (g : ∀ x y z c l V, V 0 = m0 (T + b0.toNat) → V 1 = m0 (T + b1.toNat) → Run code W Q c' { ((s.set lo x).set hi y) with m := put s.m (D + k + o) 2 V, zf := z, cf := c, lf := l }) :
    Run code W Q (pairI a lo hi o ++ c') s := by
  obtain ⟨r8, r9, r11, r12, hs⟩ := B
  obtain ⟨arg, dst, top, src, tab, ap, pos⟩ := I
  have l0 := b0.isLt; have l1 := b1.isLt
  have t0 : le s.m (T + b0.toNat) 1 = (m0 (T + b0.toNat)).toNat := by rw [← K _ l0]; simp only [le]; omega
  have t1 := hs.le l1
  have v0 := (m0 (T + b0.toNat)).isLt; have v1 := (m0 (T + b1.toNat)).isLt
  rcases h with ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩
  all_goals
    dsimp only [St.get] at h0 h1
    refine .i trivial (.i trivial ?_)
    dsimp only [next, Y.next, St.set, St.get]
    rw [show (2 : Nat) ^ 8 = 256 from rfl, h0, h1]
    refine .i ?_ ?_
    · dsimp only [ok, Rd, St.ea, St.get, St.idx, Sc.mul]; rw [r11]; nw; exact .inr (.inr (tab _ _ (by omega) (by omega)))
    dsimp only [next, Y.next, St.set, St.get, St.ea, St.idx, Sc.mul]; rw [r11]; nw; rw [t0]
    refine .i ?_ ?_
    · dsimp only [ok, Y.ok, St.get, Sc.mul]; omega
    dsimp only [next, Y.next, St.set, St.get, Sc.mul, St.fl]; rw [Nat.mul_comm b1.toNat 2, Nat.add_zero, t1]
    refine .i ?_ ?_
    · dsimp only [ok, Wr, St.ea, St.get, St.idx, Sc.mul]; rw [r8, r12]; nw; omega
    dsimp only [next, St.ea, St.get, St.idx, Sc.mul]; rw [r8, r12]; nw
    have e := fun j => g ((m0 (T + b0.toNat)).toNat / 65536 * 65536 + ((m0 (T + b0.toNat)).toNat + 256 * (m0 (T + b1.toNat)).toNat) % 65536) b1.toNat none none none j
    dsimp only [St.set] at e; rw [r8, r11, r12] at e
    refine e _ ?_ ?_
    · unfold byteOf; apply BitVec.eq_of_toNat_eq; rw [BitVec.toNat_ofNat]; omega
    · unfold byteOf; apply BitVec.eq_of_toNat_eq; rw [BitVec.toNat_ofNat]; omega
/-- Eight stores of 2 bytes, in the order of the code. -/
theorem eight {m V0 V1 V2 V3 V4 V5 V6 V7 v : Nat → Byte} {A : Nat} (h0 : V0 0 = v 0 ∧ V0 1 = v 1) (h1 : V1 0 = v 8 ∧ V1 1 = v 9) (h2 : V2 0 = v 2 ∧ V2 1 = v 3) (h3 : V3 0 = v 10 ∧ V3 1 = v 11)
    (h4 : V4 0 = v 4 ∧ V4 1 = v 5) (h5 : V5 0 = v 12 ∧ V5 1 = v 13) (h6 : V6 0 = v 6 ∧ V6 1 = v 7) (h7 : V7 0 = v 14 ∧ V7 1 = v 15) :
    put (put (put (put (put (put (put (put m (A + 0) 2 V0) (A + 8) 2 V1) (A + 2) 2 V2) (A + 10) 2 V3) (A + 4) 2 V4) (A + 12) 2 V5) (A + 6) 2 V6) (A + 14) 2 V7 = put m A 16 v := by
  have two : ∀ {V : Nat → Byte} {o i : Nat}, (V 0 = v o ∧ V 1 = v (o + 1)) → A + o ≤ i ∧ i < A + o + 2 → V (i - (A + o)) = v (i - A) := fun {V o i} h c => by
    obtain q | q : i = A + o ∨ i = A + o + 1 := by omega
    · rw [show i - (A + o) = 0 by omega, show i - A = o by omega]; exact h.1
    · rw [show i - (A + o) = 1 by omega, show i - A = o + 1 by omega]; exact h.2
  funext i
  by_cases c : A ≤ i ∧ i < A + 16
  · conv => rhs; unfold put; rw [ite_eq_left c]
    by_cases c7 : A + 14 ≤ i ∧ i < A + 14 + 2
    · unfold put; rw [ite_eq_left c7]; exact two h7 c7
    rw [put_out (by omega)]
    by_cases c6 : A + 6 ≤ i ∧ i < A + 6 + 2
    · unfold put; rw [ite_eq_left c6]; exact two h6 c6
    rw [put_out (by omega)]
    by_cases c5 : A + 12 ≤ i ∧ i < A + 12 + 2
    · unfold put; rw [ite_eq_left c5]; exact two h5 c5
    rw [put_out (by omega)]
    by_cases c4 : A + 4 ≤ i ∧ i < A + 4 + 2
    · unfold put; rw [ite_eq_left c4]; exact two h4 c4
    rw [put_out (by omega)]
    by_cases c3 : A + 10 ≤ i ∧ i < A + 10 + 2
    · unfold put; rw [ite_eq_left c3]; exact two h3 c3
    rw [put_out (by omega)]
    by_cases c2 : A + 2 ≤ i ∧ i < A + 2 + 2
    · unfold put; rw [ite_eq_left c2]; exact two h2 c2
    rw [put_out (by omega)]
    by_cases c1 : A + 8 ≤ i ∧ i < A + 8 + 2
    · unfold put; rw [ite_eq_left c1]; exact two h1 c1
    rw [put_out (by omega)]
    have c0 : A + 0 ≤ i ∧ i < A + 0 + 2 := by omega
    unfold put; rw [ite_eq_left c0]; exact two h0 c0
  · rw [put_out (by omega), put_out (by omega), put_out (by omega), put_out (by omega), put_out (by omega), put_out (by omega), put_out (by omega), put_out (by omega), put_out (by omega)]

/-! ### The loops that rank -/
theorem keep {m V : Nat → Byte} {a w : Nat} (I : In W D S T n) (h : ∀ i, i < 256 → m (T + i) = m0 (T + i)) (h1 : D ≤ a) (h2 : a + w ≤ D + n) : ∀ i, i < 256 → put m a w V (T + i) = m0 (T + i) := fun i hi => by
  have := I.apart; rw [put_out (by omega)]; exact h i hi
theorem bytes8 {m : Nat → Byte} {a j : Nat} (h : j < 8) : le m a 8 / 256 ^ j % 256 = (m (a + j)).toNat := by
  have := congrArg BitVec.toNat (byte_le m a h); rwa [byteOf, BitVec.toNat_ofNat] at this
/-- `k` bytes are ranked. -/
structure Upto (D S T n k : Nat) (m0 : Nat → Byte) (s : St) : Prop extends Base D S T k m0 s where
  r10 : s.r10 = n
  st : s.m = put m0 D k (rank m0 S T)
theorem loop_ok (I : In W D S T n) (arr : W.arr = 64) (g : ∀ {k s}, k ≤ n → Upto D S T n k m0 s → Run code W Q (code .gathertail) s) :
    ∀ (μ : Nat) {k : Nat} {s : St}, n - k = μ → k + 16 ≤ n → Upto D S T n k m0 s → s.r13 = n - 16 → Run code W Q (code .gatherloop) s := by
  intro μ
  induction μ using Nat.strongRecOn with
  | _ μ ih =>
  intro k s hμ hk U r13
  obtain ⟨⟨r8, r9, r11, r12, hs⟩, r10, st⟩ := U
  obtain ⟨arg, dst, top, src, tab, ap, pos⟩ := id I
  have e : code .gatherloop = .i (.ld 8 .ax ⟨.r9, some .r12, 0, 0, .x1⟩) :: .i (.ld 8 .bx ⟨.r9, some .r12, 8, 0, .x1⟩) ::
    (pairI .ax .cx .dx 0 ++ (.i (.avx2 (.shr .ax 16)) :: (pairI .bx .si .di 8 ++ (.i (.avx2 (.shr .bx 16)) ::
    (pairI .ax .cx .dx 2 ++ (.i (.avx2 (.shr .ax 16)) :: (pairI .bx .si .di 10 ++ (.i (.avx2 (.shr .bx 16)) ::
    (pairI .ax .cx .dx 4 ++ (.i (.avx2 (.shr .ax 16)) :: (pairI .bx .si .di 12 ++ (.i (.avx2 (.shr .bx 16)) ::
    (pairI .ax .cx .dx 6 ++ (pairI .bx .si .di 14 ++ [.i (.add .q .r12 .r12 (.i 16)), .i (.cmp .q .r12 (.r .r13)), .jcc .be .gatherloop, .jmp .gathertail])))))))))))))) := rfl
  rw [e]
  have K0 : ∀ i, i < 256 → s.m (T + i) = m0 (T + i) := by rw [st]; exact keep I (fun _ _ => rfl) (Nat.le_refl _) (by omega)
  have b : ∀ (o j : Nat), j < 8 → o + 8 ≤ 16 → le s.m (S + (k + o)) 8 / 256 ^ j % 256 = (m0 (S + (k + (o + j)))).toNat := fun o j hj ho => by
    rw [bytes8 hj, st, put_out (by omega)]; exact congrArg (fun x => (m0 x).toNat) (by omega)
  have a0 := b 0 0 (by decide) (by decide); have a1 := b 0 1 (by decide) (by decide); have a2 := b 0 2 (by decide) (by decide); have a3 := b 0 3 (by decide) (by decide)
  have a4 := b 0 4 (by decide) (by decide); have a5 := b 0 5 (by decide) (by decide); have a6 := b 0 6 (by decide) (by decide); have a7 := b 0 7 (by decide) (by decide)
  have b0 := b 8 0 (by decide) (by decide); have b1 := b 8 1 (by decide) (by decide); have b2 := b 8 2 (by decide) (by decide); have b3 := b 8 3 (by decide) (by decide)
  have b4 := b 8 4 (by decide) (by decide); have b5 := b 8 5 (by decide) (by decide); have b6 := b 8 6 (by decide) (by decide); have b7 := b 8 7 (by decide) (by decide)
  clear b
  simp only [Nat.reducePow, Nat.reduceAdd] at a0 a1 a2 a3 a4 a5 a6 a7 b0 b1 b2 b3 b4 b5 b6 b7
  refine .i ?_ ?_
  · dsimp only [ok, Rd, St.ea, St.get, St.idx, Sc.mul]; rw [r9, r12]; nw; exact .inr (.inr (src _ _ (by omega) (by omega)))
  dsimp only [next, St.ea, St.get, St.set, St.idx, Sc.mul]
  rw [show (((s.r9 + s.r12 + 0 : Nat) : Int) - (0 : Nat)) % W64 = ((S + (k + 0) : Nat) : Int) by omega, Int.toNat_natCast]
  refine .i ?_ ?_
  · dsimp only [ok, Rd, St.ea, St.get, St.idx, Sc.mul]; rw [r9, r12]; nw; exact .inr (.inr (src _ _ (by omega) (by omega)))
  dsimp only [next, St.ea, St.get, St.set, St.idx, Sc.mul]
  rw [show (((s.r9 + s.r12 + 8 : Nat) : Int) - (0 : Nat)) % W64 = ((S + (k + 8) : Nat) : Int) by omega, Int.toNat_natCast]
  generalize le s.m (S + (k + 0)) 8 = p at *
  generalize le s.m (S + (k + 8)) 8 = q at *
  refine pair_ok (k := k) I arr (.inl ⟨rfl, rfl, rfl⟩) ⟨r8, r9, r11, r12, hs⟩ K0 (by omega) (b0 := m0 (S + (k + 0))) (b1 := m0 (S + (k + 1))) (by dsimp only [St.get]; omega) (by dsimp only [St.get]; omega) fun _ _ _ _ _ V0 v0 v0' => ?_
  refine .i trivial ?_; dsimp only [next, Y.next, St.set, St.get, St.fl]
  have K1 := keep (V := V0) I K0 (a := D + k + 0) (w := 2) (by omega) (by omega)
  refine pair_ok (k := k) I arr (.inr ⟨rfl, rfl, rfl⟩) ⟨r8, r9, r11, r12, hs⟩ K1 (by omega) (b0 := m0 (S + (k + 8))) (b1 := m0 (S + (k + 9))) (by dsimp only [St.get]; omega) (by dsimp only [St.get]; omega) fun _ _ _ _ _ V1 v1 v1' => ?_
  refine .i trivial ?_; dsimp only [next, Y.next, St.set, St.get, St.fl]
  have K2 := keep (V := V1) I K1 (a := D + k + 8) (w := 2) (by omega) (by omega)
  refine pair_ok (k := k) I arr (.inl ⟨rfl, rfl, rfl⟩) ⟨r8, r9, r11, r12, hs⟩ K2 (by omega) (b0 := m0 (S + (k + 2))) (b1 := m0 (S + (k + 3))) (by dsimp only [St.get]; omega) (by dsimp only [St.get]; omega) fun _ _ _ _ _ V2 v2 v2' => ?_
  refine .i trivial ?_; dsimp only [next, Y.next, St.set, St.get, St.fl]
  have K3 := keep (V := V2) I K2 (a := D + k + 2) (w := 2) (by omega) (by omega)
  refine pair_ok (k := k) I arr (.inr ⟨rfl, rfl, rfl⟩) ⟨r8, r9, r11, r12, hs⟩ K3 (by omega) (b0 := m0 (S + (k + 10))) (b1 := m0 (S + (k + 11))) (by dsimp only [St.get]; omega) (by dsimp only [St.get]; omega) fun _ _ _ _ _ V3 v3 v3' => ?_
  refine .i trivial ?_; dsimp only [next, Y.next, St.set, St.get, St.fl]
  have K4 := keep (V := V3) I K3 (a := D + k + 10) (w := 2) (by omega) (by omega)
  refine pair_ok (k := k) I arr (.inl ⟨rfl, rfl, rfl⟩) ⟨r8, r9, r11, r12, hs⟩ K4 (by omega) (b0 := m0 (S + (k + 4))) (b1 := m0 (S + (k + 5))) (by dsimp only [St.get]; omega) (by dsimp only [St.get]; omega) fun _ _ _ _ _ V4 v4 v4' => ?_
  refine .i trivial ?_; dsimp only [next, Y.next, St.set, St.get, St.fl]
  have K5 := keep (V := V4) I K4 (a := D + k + 4) (w := 2) (by omega) (by omega)
  refine pair_ok (k := k) I arr (.inr ⟨rfl, rfl, rfl⟩) ⟨r8, r9, r11, r12, hs⟩ K5 (by omega) (b0 := m0 (S + (k + 12))) (b1 := m0 (S + (k + 13))) (by dsimp only [St.get]; omega) (by dsimp only [St.get]; omega) fun _ _ _ _ _ V5 v5 v5' => ?_
  refine .i trivial ?_; dsimp only [next, Y.next, St.set, St.get, St.fl]
  have K6 := keep (V := V5) I K5 (a := D + k + 12) (w := 2) (by omega) (by omega)
  refine pair_ok (k := k) I arr (.inl ⟨rfl, rfl, rfl⟩) ⟨r8, r9, r11, r12, hs⟩ K6 (by omega) (b0 := m0 (S + (k + 6))) (b1 := m0 (S + (k + 7))) (by dsimp only [St.get]; omega) (by dsimp only [St.get]; omega) fun _ _ _ _ _ V6 v6 v6' => ?_
  have K7 := keep (V := V6) I K6 (a := D + k + 6) (w := 2) (by omega) (by omega)
  refine pair_ok (k := k) I arr (.inr ⟨rfl, rfl, rfl⟩) ⟨r8, r9, r11, r12, hs⟩ K7 (by omega) (b0 := m0 (S + (k + 14))) (b1 := m0 (S + (k + 15))) (by dsimp only [St.get]; omega) (by dsimp only [St.get]; omega) fun _ _ _ _ _ V7 v7 v7' => ?_
  dsimp only [St.set]
  rw [eight (v := fun j => rank m0 S T (k + j)) ⟨v0, v0'⟩ ⟨v1, v1'⟩ ⟨v2, v2'⟩ ⟨v3, v3'⟩ ⟨v4, v4'⟩ ⟨v5, v5'⟩ ⟨v6, v6'⟩ ⟨v7, v7'⟩, st, put_app fun _ _ => rfl]
  clear K0 K1 K2 K3 K4 K5 K6 K7 v0 v0' v1 v1' v2 v2' v3 v3' v4 v4' v5 v5' v6 v6' v7 v7' a0 a1 a2 a3 a4 a5 a6 a7 b0 b1 b2 b3 b4 b5 b6 b7
  x1; x1; xj c
  · exact ih (n - (k + 16)) (by omega) rfl (by omega) ⟨⟨r8, r9, r11, by dsimp only; omega, hs⟩, r10, rfl⟩ r13
  · exact .jmp (g (k := k + 16) (by omega) ⟨⟨r8, r9, r11, by dsimp only; omega, hs⟩, r10, rfl⟩)
theorem byte_ok (I : In W D S T n) (g : ∀ {s}, Upto D S T n n m0 s → Run code W Q (code .gathermax) s) :
    ∀ (μ : Nat) {k : Nat} {s : St}, n - k = μ → k < n → Upto D S T n k m0 s → Run code W Q (code .gatherbyte) s := by
  intro μ
  induction μ using Nat.strongRecOn with
  | _ μ ih =>
  intro k s hμ hk U
  obtain ⟨⟨r8, r9, r11, r12, hs⟩, r10, st⟩ := U
  obtain ⟨arg, dst, top, src, tab, ap, pos⟩ := id I
  have l := (m0 (S + k)).isLt
  have e1 : s.m (S + k) = m0 (S + k) := by rw [st, put_out (by omega)]
  have e2 : s.m (T + (m0 (S + k)).toNat) = m0 (T + (m0 (S + k)).toNat) := by rw [st, put_out (by omega)]
  have one : ∀ a, le s.m a 1 = (s.m a).toNat := fun a => by simp only [le]; omega
  uc
  refine .i ?_ ?_
  · dsimp only [ok, Rd, St.ea, St.get, St.idx, Sc.mul]; rw [r9, r12]; nw; exact .inr (.inr (src _ _ (by omega) (by omega)))
  dsimp only [next, St.ea, St.get, St.set, St.idx, Sc.mul]
  rw [show (((s.r9 + s.r12 + 0 : Nat) : Int) - (0 : Nat)) % W64 = ((S + k : Nat) : Int) by omega, Int.toNat_natCast, one, e1]
  refine .i ?_ ?_
  · dsimp only [ok, Rd, St.ea, St.get, St.idx, Sc.mul]; rw [r11]; nw; exact .inr (.inr (tab _ _ (by omega) (by omega)))
  dsimp only [next, St.ea, St.get, St.set, St.idx, Sc.mul]
  rw [show (((s.r11 + (m0 (S + k)).toNat + 0 : Nat) : Int) - (0 : Nat)) % W64 = ((T + (m0 (S + k)).toNat : Nat) : Int) by omega, Int.toNat_natCast, one, e2]
  refine .i ?_ ?_
  · dsimp only [ok, Wr, St.ea, St.get, St.idx, Sc.mul]; rw [r8, r12]; nw; omega
  dsimp only [next, St.ea, St.get, St.set, St.idx, Sc.mul]
  rw [show (((s.r8 + s.r12 + 0 : Nat) : Int) - (0 : Nat)) % W64 = ((D + k : Nat) : Int) by omega, Int.toNat_natCast, st,
    put_app (v := rank m0 S T) (w := 1) fun x hx => by
      obtain rfl : x = 0 := by omega
      unfold byteOf; apply BitVec.eq_of_toNat_eq; rw [BitVec.toNat_ofNat, Nat.pow_zero, Nat.div_one]; exact Nat.mod_eq_of_lt (BitVec.isLt _)]
  x1; x1; xj c
  · exact ih (n - (k + 1)) (by omega) rfl (by omega) ⟨⟨r8, r9, r11, by dsimp only; omega, hs⟩, r10, rfl⟩
  · obtain rfl : n = k + 1 := by omega
    exact .jmp (g ⟨⟨r8, r9, r11, by dsimp only; omega, hs⟩, r10, rfl⟩)
theorem tail_ok (I : In W D S T n) (g : ∀ {s}, Upto D S T n n m0 s → Run code W Q (code .gathermax) s) {s : St} (hk : k ≤ n) (U : Upto D S T n k m0 s) : Run code W Q (code .gathertail) s := by
  have r10 := U.r10; have r12 := U.r12
  uc; x1; xj c
  · obtain rfl : k = n := by omega
    exact g ⟨⟨U.r8, U.r9, U.r11, U.r12, U.hi⟩, U.r10, U.st⟩
  · exact .jmp (byte_ok I g _ rfl (by omega) ⟨⟨U.r8, U.r9, U.r11, U.r12, U.hi⟩, U.r10, U.st⟩)

/-! ### The largest rank -/
/-- `X` has the largest ones of the first `c`, 32 lanes apart. -/
structure Part (r : Nat → Byte) (n : Nat) (X : Nat → Byte) (c : Nat) : Prop where
  up : ∀ i, i < c → (r i).toNat ≤ (X (i % 32)).toNat
  one : ∀ j, j < 32 → X j = 0 ∨ ∃ i, i < n ∧ r i = X j
theorem Part.step {r X Y : Nat → Byte} {c : Nat} (h : Part r n X c) (c32 : c % 32 = 0) (hc : c + 32 ≤ n) (e : ∀ j, j < 32 → Y j = if (r (c + j)).toNat < (X j).toNat then X j else r (c + j)) : Part r n Y (c + 32) := by
  refine ⟨fun i hi => ?_, fun j hj => ?_⟩
  · rw [e _ (by omega)]
    by_cases q : i < c
    · have := h.up i q; split <;> omega
    · rw [show c + i % 32 = i by omega]; split <;> omega
  · rw [e j hj]; split
    · exact h.one j hj
    · exact .inr ⟨c + j, by omega, rfl⟩
theorem Part.last {r X Y : Nat → Byte} {c : Nat} (h : Part r n X c) (hc : n ≤ c + 32) (n32 : 32 ≤ n) (e : ∀ j, j < 32 → Y j = if (r (n - 32 + j)).toNat < (X j).toNat then X j else r (n - 32 + j)) : Best r n 32 Y 32 := by
  refine ⟨fun i hi => ?_, fun j hj => ?_⟩
  · by_cases q : i < c
    · refine ⟨i % 32, by omega, ?_⟩; have := h.up i q; rw [e _ (by omega)]; split <;> omega
    · refine ⟨i - (n - 32), by omega, ?_⟩; rw [e _ (by omega), show n - 32 + (i - (n - 32)) = i by omega]; split <;> omega
  · rw [e j hj]; split
    · exact h.one j hj
    · exact .inr ⟨n - 32 + j, by omega, rfl⟩
/-- The state while it looks. -/
structure Ranks (D S T n : Nat) (m0 : Nat → Byte) (s : St) : Prop where
  r8 : s.r8 = D
  r10 : s.r10 = n
  st : s.m = put m0 D n (rank m0 S T)
theorem Ranks.at {s : St} (h : Ranks D S T n m0 s) {i : Nat} (hi : i < n) : s.m (D + i) = rank m0 S T i := by
  rw [h.st, put, ite_eq_left (by omega), Nat.add_sub_cancel_left]
theorem maxu_at {x y : Nat → Byte} {j : Nat} {b : Byte} (h : y j = b) : Yf.op x y .maxu j = if b.toNat < (x j).toNat then x j else b := by subst h; rfl
def halfI (w : Nat) : List (Ln Lab) := [.i (.avx2 (.shb w .x1 .x0)), .i (.avx2 (.bin .maxu 16 .x0 .x0 .x1))]
theorem half_ok {c' : List (Ln Lab)} {r : Nat → Byte} {w w2 : Nat} (e2 : w2 = 2 * w) (hw : w2 ≤ 16) (w0 : 0 < w) {s : St} (h : Best r n 32 s.x0 w2)
    (g : ∀ X Y, Best r n 32 X w → Run code W Q c' { s with x0 := X, x1 := Y }) : Run code W Q (halfI w ++ c') s := by
  refine .i trivial (.i trivial (g _ _ (h.half e2 (by omega) (fun j hj => ?_) fun j hj => ?_)))
  · dsimp only [next, Y.next, St.setx, St.getx]; rw [ite_eq_left (show j < 16 by omega)]; exact maxu_at (ite_eq_left (by omega))
  · dsimp only [next, Y.next, St.setx, St.getx]
    by_cases c : j < 16
    · rw [ite_eq_left c]; by_cases d : j + w < 16
      · rw [maxu_at (ite_eq_left d)]; split
        · exact .inr ⟨j, by omega, rfl⟩
        · exact .inr ⟨j + w, by omega, rfl⟩
      · rw [maxu_at (ite_eq_right d)]; split
        · exact .inr ⟨j, by omega, rfl⟩
        · exact .inl rfl
    · exact .inl (ite_eq_right c)
theorem low_res {rt v : Nat} (h : v < 256) : lower 1 rt (v % 256) % 256 = v := by
  have := lower_mod (w := 1) (d := rt) (v := v % 256) (by omega); rw [show 256 ^ 1 = 256 from rfl] at this; omega
theorem vmax_ok (I : In W D S T n) (n32 : 32 ≤ n) : ∀ (μ : Nat) {c : Nat} {s : St}, n - c = μ → c % 32 = 0 → c + 32 ≤ n → Ranks D S T n m0 s → s.r12 = c → s.r13 = n - 32 → Part (rank m0 S T) n s.x0 c →
    Run code W (fun t => Left D S T n m0 t.m t.rt) (code .gathervmax) s := by
  intro μ
  induction μ using Nat.strongRecOn with
  | _ μ ih =>
  intro c s hμ c32 hc R r12 r13 P
  obtain ⟨arg, dst, top, src, tab, ap, pos⟩ := id I
  have r8 := R.r8; have r10 := R.r10
  have e : code .gathervmax = .i (.avx2 (.binm .maxu 32 .x0 .x0 ⟨.r8, some .r12, 0, 0, .x1⟩)) :: .i (.add .q .r12 .r12 (.i 32)) :: .i (.cmp .q .r12 (.r .r13)) :: .jcc .be .gathervmax ::
    .i (.avx2 (.binm .maxu 32 .x0 .x0 ⟨.r8, some .r10, 0, 32, .x1⟩)) :: .i (.high .x1 .x0) :: .i (.avx2 (.bin .maxu 16 .x0 .x0 .x1)) ::
    (halfI 8 ++ (halfI 4 ++ (halfI 2 ++ (halfI 1 ++ [.i (.avx2 (.getd .ax .x0)), .i (.resb .ax), .i .vzero, .ret])))) := rfl
  rw [e]
  refine .i ?_ ?_
  · dsimp only [ok, Y.ok, Rd, Wr, St.ea, St.get, St.idx, Sc.mul]; rw [r8, r12]; nw; exact .inl (.inl (by omega))
  dsimp only [next, Y.next, St.setx, St.getx, St.ea, St.get, St.idx, Sc.mul]
  rw [show (((s.r8 + s.r12 + 0 : Nat) : Int) - (0 : Nat)) % W64 = ((D + c : Nat) : Int) by omega, Int.toNat_natCast]
  have P' := P.step (Y := fun j => if j < 32 then Yf.op s.x0 (fun i => s.m (D + c + i)) .maxu j else 0) c32 hc fun j hj => by
    rw [ite_eq_left hj]; exact maxu_at (by rw [Nat.add_assoc, R.at (by omega)])
  generalize (fun j => if j < 32 then Yf.op s.x0 (fun i => s.m (D + c + i)) .maxu j else 0) = X at *
  x1; x1; xj q
  · exact ih (n - (c + 32)) (by omega) rfl (by omega) (by omega) ⟨R.r8, R.r10, R.st⟩ (by dsimp only; omega) r13 P'
  refine .i ?_ ?_
  · dsimp only [ok, Y.ok, Rd, Wr, St.ea, St.get, St.idx, Sc.mul]; rw [r8, r10]; nw; exact .inl (.inl (by omega))
  dsimp only [next, Y.next, St.setx, St.getx, St.ea, St.get, St.idx, Sc.mul]
  rw [show (((s.r8 + s.r10 + 0 : Nat) : Int) - (32 : Nat)) % W64 = ((D + (n - 32) : Nat) : Int) by omega, Int.toNat_natCast]
  have B := P'.last (Y := fun j => if j < 32 then Yf.op X (fun i => s.m (D + (n - 32) + i)) .maxu j else 0) (by omega) n32 fun j hj => by
    rw [ite_eq_left hj]; exact maxu_at (by rw [Nat.add_assoc, R.at (by omega)])
  generalize (fun j => if j < 32 then Yf.op X (fun i => s.m (D + (n - 32) + i)) .maxu j else 0) = Z at *
  refine .i trivial (.i trivial ?_)
  dsimp only [next, Y.next, St.setx, St.getx]
  have B1 := B.half (X' := fun j => if j < 16 then Yf.op Z (fun j => if j < 16 then Z (16 + j) else 0) .maxu j else 0) (w := 16) rfl (Nat.le_refl _)
    (fun j hj => by rw [ite_eq_left hj]; exact maxu_at ((ite_eq_left hj).trans (by rw [Nat.add_comm]))) fun j hj => by
      by_cases c : j < 16
      · rw [ite_eq_left c, maxu_at (ite_eq_left c)]; split
        · exact .inr ⟨j, hj, rfl⟩
        · exact .inr ⟨16 + j, by omega, rfl⟩
      · exact .inl (ite_eq_right c)
  refine half_ok (w2 := 16) rfl (by decide) (by decide) B1 fun X1 Y1 h1 => half_ok (w2 := 8) rfl (by decide) (by decide) h1 fun X2 Y2 h2 => half_ok (w2 := 4) rfl (by decide) (by decide) h2 fun X3 Y3 h3 =>
    half_ok (w2 := 2) rfl (by decide) (by decide) h3 fun X4 Y4 h4 => ?_
  refine .i trivial (.i trivial (.i trivial (.ret ?_)))
  dsimp only [next, Y.next, St.setx, St.getx, St.set, St.get]
  refine h4.left (by decide) R.st ?_
  have b := (X4 0).isLt
  have := lower_mod (w := 1) (d := s.rt) (v := le X4 0 4 % 256) (by omega)
  rw [show 256 ^ 1 = 256 from rfl] at this; rw [this, le]; omega
/-- The larger one of `cx` and `ax`. -/
theorem top_ok {c' : List (Ln Lab)} {s : St} {r : Nat} (cx : s.cx = r) (hr : r < 256) (ax : s.ax < 256) (g : ∀ z c l, Run code W Q c' { s with ax := if s.ax < r then r else s.ax, zf := z, cf := c, lf := l }) :
    Run code W Q (.i (.cmp .d .cx (.r .ax)) :: .i (.csel .a .d .ax .cx .ax) :: c') s := by
  subst cx
  have k : ∀ {z c l A}, A = (if s.ax < s.cx then s.cx else s.ax) → Run code W Q c' { s with ax := A, zf := z, cf := c, lf := l } := fun h => by subst h; exact g _ _ _
  refine .i trivial (.i (Option.some_ne_none _) (k ?_))
  dsimp only [next, holds, St.get, St.src, St.fl, Sz.opd, Option.bind_some, Option.map_some]
  simp only [mod32 (a := s.ax) (by omega), mod32 (a := s.cx) (by omega)]
  by_cases q : s.ax < s.cx
  · rw [ite_eq_left q]; simp [show ¬ s.cx < s.ax by omega, show ¬ s.cx = s.ax by omega]; omega
  · rw [ite_eq_right q]; by_cases p : s.cx = s.ax
    · simp [p]; omega
    · simp [show s.cx < s.ax by omega]; omega
theorem smax_ok (I : In W D S T n) : ∀ (μ : Nat) {c : Nat} {s : St}, n - c = μ → c < n → Ranks D S T n m0 s → s.r12 = c → s.ax < 256 → (∀ i, i < c → (rank m0 S T i).toNat ≤ s.ax) →
    (s.ax = 0 ∨ ∃ i, i < n ∧ (rank m0 S T i).toNat = s.ax) → Run code W (fun t => Left D S T n m0 t.m t.rt) (code .gathersloop) s := by
  intro μ
  induction μ using Nat.strongRecOn with
  | _ μ ih =>
  intro c s hμ hc R r12 ax up one
  obtain ⟨arg, dst, top, src, tab, ap, pos⟩ := id I
  have r8 := R.r8; have r10 := R.r10; have l := (rank m0 S T c).isLt
  have o1 : le s.m (D + c) 1 = (rank m0 S T c).toNat := by rw [← R.at hc]; simp only [le]; omega
  uc
  refine .i ?_ ?_
  · dsimp only [ok, Rd, Wr, St.ea, St.get, St.idx, Sc.mul]; rw [r8, r12]; nw; exact .inl (.inl (by omega))
  dsimp only [next, St.ea, St.get, St.set, St.idx, Sc.mul]
  rw [show (((s.r8 + s.r12 + 0 : Nat) : Int) - (0 : Nat)) % W64 = ((D + c : Nat) : Int) by omega, Int.toNat_natCast, o1]
  refine top_ok rfl l ax fun _ _ _ => ?_
  have up' : ∀ i, i < c + 1 → (rank m0 S T i).toNat ≤ if s.ax < (rank m0 S T c).toNat then (rank m0 S T c).toNat else s.ax := fun i hi => by
    by_cases q : i = c
    · subst q; split <;> omega
    · have := up i (by omega); split <;> omega
  have one' : (if s.ax < (rank m0 S T c).toNat then (rank m0 S T c).toNat else s.ax) = 0 ∨ ∃ i, i < n ∧ (rank m0 S T i).toNat = if s.ax < (rank m0 S T c).toNat then (rank m0 S T c).toNat else s.ax := by
    split
    · exact .inr ⟨c, hc, rfl⟩
    · exact one
  have ax' : (if s.ax < (rank m0 S T c).toNat then (rank m0 S T c).toNat else s.ax) < 256 := by split <;> omega
  generalize (if s.ax < (rank m0 S T c).toNat then (rank m0 S T c).toNat else s.ax) = A at *
  x1; x1; xj q
  · exact ih (n - (c + 1)) (by clear one one' up up'; omega) rfl (by omega) ⟨R.r8, R.r10, R.st⟩ (by dsimp only; omega) ax' up' one'
  · refine .i trivial (.i trivial (.ret ?_))
    dsimp only [next, St.get]
    have cn : c + 1 = n := by omega
    refine Best.left (z := 1) (X := fun _ => BitVec.ofNat 8 A) ⟨fun i hi => ⟨0, by decide, ?_⟩, fun j hj => ?_⟩ (by decide) R.st ?_
    · rw [BitVec.toNat_ofNat, Nat.mod_eq_of_lt (by omega)]; exact up' i (by omega)
    · rcases one' with h | ⟨i, h1, h2⟩
      · left; rw [h]; rfl
      · right; refine ⟨i, h1, ?_⟩; rw [← h2]; exact BitVec.eq_of_toNat_eq (by rw [BitVec.toNat_ofNat]; exact (Nat.mod_eq_of_lt (BitVec.isLt _)).symm)
    · rw [low_res ax', BitVec.toNat_ofNat]; omega
theorem max_ok (I : In W D S T n) {s : St} (U : Upto D S T n n m0 s) : Run code W (fun t => Left D S T n m0 t.m t.rt) (code .gathermax) s := by
  have r10 := U.r10; have pos := I.pos; have top := I.top
  uc; x1; xj c
  · uc; x1; x1
    exact .jmp (smax_ok I _ rfl pos ⟨U.r8, U.r10, U.st⟩ rfl (by dsimp only; omega) (fun i hi => absurd hi (Nat.not_lt_zero _)) (.inl rfl))
  · refine .i trivial ?_
    dsimp only [next, Y.next, St.setx, St.getx]
    x1; x1
    refine .i trivial ?_
    dsimp only [next, Y.next, St.set, St.get, St.fl]
    refine .jmp (vmax_ok I (by omega) _ (c := 0) rfl rfl (by omega) ⟨U.r8, U.r10, U.st⟩ rfl (by dsimp only; omega) ⟨fun i hi => absurd hi (Nat.not_lt_zero _), fun j hj => .inl ?_⟩)
    dsimp only [Yf.op]; rw [ite_eq_left hj]; exact BitVec.xor_self
/-- **It ranks all bytes, and its result is the largest rank.** -/
theorem gather_ok (I : In W D S T n) (arr : W.arr = 64) {s : St} (hs : s.m = m0) : Run code W (fun t => Left D S T n m0 t.m t.rt) (code .entry) s := by
  obtain ⟨⟨a0, a1, a2, a3⟩, dst, top, src, tab, ap, pos⟩ := id I
  subst hs
  have e : code .entry = .i (.arg .r8 (.p 0)) :: .i (.arg .r9 (.p 1)) :: .i (.arg .r10 (.p 2)) :: .i (.arg .r11 (.p 3)) :: (rows 0 16 ++
    [.i (.zero .d .r12), .i (.mov .q .r13 (.r .r10)), .i (.avx2 (.subs .r13 16)), .jcc .b .gathertail, .jmp .gatherloop]) := rfl
  rw [e]
  x1; x1; x1; x1
  simp only [a0, a1, a2, a3]
  refine rows_ok tab top.2.2 arr 16 0 rfl rfl (fun i h => absurd h (Nat.not_lt_zero _)) fun X A h => ?_
  x1; x1
  refine .i trivial ?_
  dsimp only [next, Y.next, St.set, St.get, St.fl]
  have t : ∀ {k u}, k ≤ n → Upto D S T n k s.m u → Run code W (fun t => Left D S T n s.m t.m t.rt) (code .gathertail) u := fun hk U => tail_ok I (max_ok I) hk U
  have U : ∀ {u : St}, u.r8 = D → u.r9 = S → u.r11 = T → u.r12 = 0 → u.r10 = n → u.zs.a = A → u.m = s.m → Upto D S T n 0 s.m u := fun h1 h2 h3 h4 h5 h6 h7 => ⟨⟨h1, h2, h3, h4, by rw [h6]; exact h⟩, h5, by rw [h7, put_nil]⟩
  xj c
  · exact t (Nat.zero_le _) (U rfl rfl rfl rfl rfl rfl rfl)
  · exact .jmp (loop_ok I arr t _ rfl (by omega) (U rfl rfl rfl rfl rfl rfl rfl) (by dsimp only; omega))
end Minlz.Huffman.AMD64.Gather
