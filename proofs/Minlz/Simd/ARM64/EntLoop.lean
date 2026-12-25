import Minlz.Simd.ARM64.EntRun
/-! The NEON loops for SIMD blocks with a phrase book, or with a content in a buffer of its own: eight operations at once, and the whole loop. -/
namespace Minlz.Simd.ARM64
open Minlz.Asm
set_option maxHeartbeats 1000000
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {N top bk dir cl ct B : Nat} {m0 : Nat → Byte} {Q : St → Prop} {rel f d : Bool} {b : Ent.Book} {c : Chunk} {p0 : Pos} {F : Pos} {o : O} {r : St} {κ : Lab → L} {c' : L}

/-! ### Several operations -/
/-- `n + 1` operations of eight, up to the last. -/
theorem ent_batch (G : Ent.Given W A N top m0 b c p0 bk dir cl) (T : Tabs W m0) (C : Cont W rel cl ct B) (I : Again W A N bk dir rel B) (hf : c.flat = f) (hd : c.delta = d) (n : Nat) :
    ∀ (o : O) (k : Nat) (r s : St), o ≠ .t → o.num + (n + 1) = 8 → r.r8 + 8 - o.num + k = N → Hold W top rel ct B r → Upto W A m0 cl ct B b c p0 k r s → Wine b c N p0 o k r → Rw c o (Ent.go b c 0 k p0).bit r.r9 →
    (∀ r' v, r'.dx = r.dx → r'.bx = r.bx → r'.r8 = r.r8 → r'.f3 = r.f3 → r'.g = r.g → Upto W A m0 cl ct B b c p0 (k + (n + 1)) r' v → Run (ent rel f d) W (Ended W cl ct b c N top p0 m0) (ent rel f d .loop) v) →
    Run (ent rel f d) W (Ended W cl ct b c N top p0 m0) (ent rel f d (.op o)) s := by
  induction n with
  | zero =>
    intro o k r s ho hn hl Hd U V hr g
    refine ent_op G T C I hf hd (by omega) Hd (by cases o <;> simp only [O.left, O.num] at * <;> first | omega | exact absurd rfl ho) (by cases o <;> simp only [In] <;> first | omega | exact absurd rfl ho) V hr
      (fun r' v X hr' U' => ?_) s U
    match o, ho, hn with
    | .o i, _, hn =>
      have hi : i.val = 3 := by simp only [O.num] at hn; omega
      show Run _ _ _ [.jmp (O.after (.o i))] v
      rw [show (O.o i).after = .loop by simp only [O.after]; rw [dite_eq_right (by omega)]]
      exact .jmp (g r' v X.dx X.bx X.r8 X.f3 X.g U')
    | .e i, _, hn => simp only [O.num] at hn; omega
  | succ n ih =>
    intro o k r s ho hn hl Hd U V hr g
    refine ent_op G T C I hf hd (by omega) Hd (by cases o <;> simp only [O.left, O.num] at * <;> first | omega | exact absurd rfl ho) (by cases o <;> simp only [In] <;> first | omega | exact absurd rfl ho) V hr
      (fun r' v X hr' U' => ?_) s U
    have fin : ∀ (o1 : O), o1 ≠ .t → o1.num = o.num + 1 → Rw c o1 (Ent.go b c 0 (k + 1) p0).bit r'.r9 → Run (ent rel f d) W (Ended W cl ct b c N top p0 m0) (ent rel f d (.op o1)) v := by
      intro o1 h1 h2 h3
      have x8 := X.r8
      refine ih o1 (k + 1) r' v h1 (by omega) (by omega) (Hd.to X.f3 X.g) U' (V.next X (.inr ⟨ho, h1, h2⟩)) h3 fun r2 w w1 w2 w3 wf w4 S' => ?_
      exact g r2 w (w1.trans X.dx) (w2.trans X.bx) (w3.trans X.r8) (wf.trans X.f3) (w4.trans X.g) (by rw [show k + (n + 1 + 1) = k + 1 + (n + 1) by omega]; exact S')
    match o, ho, hn with
    | .e i, _, hn => exact .jmp (fin (.o i) (by simp) rfl (fun j h => hr' i rfl))
    | .o i, _, hn =>
      have hi : i.val < 3 := by simp only [O.num] at hn; omega
      show Run _ _ _ [.jmp (O.after (.o i))] v
      rw [show (O.o i).after = .op (.e ⟨i.val + 1, by omega⟩) by simp only [O.after]; rw [dite_eq_left hi]]
      exact .jmp (fin _ (by simp) (by simp only [O.num]; omega) (fun j h => by cases h))

/-- One operation less is left. -/
theorem Upto.count {k x : Nat} {s s' : St} (U : Upto W A m0 cl ct B b c p0 k r s) (h : s' = { s with r8 := x, zf := s'.zf, cf := s'.cf, lf := s'.lf }) : Upto W A m0 cl ct B b c p0 k { r with r8 := x } s' := by
  obtain ⟨⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, r8, r9, f0, f1, f4, hg⟩, K, o, room⟩ := U
  rw [h]; exact ⟨⟨ax, cx, si, di, r10, r11, r12, f2, f3, dx, bx, rfl, r9, f0, f1, f4, hg⟩, K, o, room⟩
/-- The last `n + 1` operations. -/
theorem ent_tail (G : Ent.Given W A N top m0 b c p0 bk dir cl) (T : Tabs W m0) (C : Cont W rel cl ct B) (I : Again W A N bk dir rel B) (hf : c.flat = f) (hd : c.delta = d) (n : Nat) :
    ∀ (k : Nat) (r s : St), k + (n + 1) = N → r.r8 = n + 1 → Hold W top rel ct B r → Upto W A m0 cl ct B b c p0 k r s → Wine b c N p0 .t k r →
    Run (ent rel f d) W (Ended W cl ct b c N top p0 m0) (ent rel f d (.op .t)) s := by
  have bt' := G.env.bnd (G.env.tok (A.tok + N) 8 (by omega) (by omega)) (by decide)
  induction n with
  | zero =>
    intro k r s hk h8 Hd U V
    refine ent_op G T C I hf hd (by omega) Hd (by simp only [O.left]; omega) (by simp only [In]; omega) V (fun _ h => by cases h) (fun r' v X _ U' => ?_) s U
    have r8 := U'.R.r8; have x8 := X.r8
    show Run _ _ _ [.i (.subs .r8 .r8 (.i 1)), .jcc .ne (Lab.op .t), .jmp Lab.done] v
    x1; xj h
    · omega
    · exact .jmp (ent_done G C I (by omega) _ (U'.count rfl))
  | succ n ih =>
    intro k r s hk h8 Hd U V
    refine ent_op G T C I hf hd (by omega) Hd (by simp only [O.left]; omega) (by simp only [In]; omega) V (fun _ h => by cases h) (fun r' v X _ U' => ?_) s U
    have r8 := U'.R.r8; have x8 := X.r8
    show Run _ _ _ [.i (.subs .r8 .r8 (.i 1)), .jcc .ne (Lab.op .t), .jmp Lab.done] v
    x1; xj h
    · have V' := V.next X (.inl ⟨rfl, rfl⟩)
      exact ih (k + 1) { r' with r8 := v.r8 - 1 } _ (by omega) (by dsimp only; omega) (Hd.to X.f3 X.g) (U'.count rfl) ⟨V'.tok, V'.ll, V'.sym⟩
    · omega

/-! ### The codes of eight operations -/
abbrev highs : Nat := 8680820740569200760
abbrev tops : Nat := 9259542123273814144
theorem bt_pk (g : Nat → Nat) (n j : Nat) (h : ∀ i, g i < 256) (hj : j < n) : bt (pk g n) j = g j := by
  induction n generalizing g j with
  | zero => omega
  | succ n ih =>
    rw [pk]
    cases j with
    | zero => have := h 0; simp only [bt, Nat.pow_zero, Nat.div_one]; omega
    | succ j =>
      have := ih (fun i => g (i + 1)) j (fun i => h (i + 1)) (by omega)
      rw [← this]; have := h 0
      simp only [bt, Nat.pow_succ, Nat.mul_comm _ 256, ← Nat.div_div_eq_div_mul]
      rw [show (g 0 + 256 * pk (fun i => g (i + 1)) n) / 256 = pk (fun i => g (i + 1)) n by omega]
theorem bt_and (x y j : Nat) : bt (x &&& y) j = bt x j &&& bt y j := by
  simp only [bt, show ∀ j, 256 ^ j = 2 ^ (8 * j) from fun j => by rw [Nat.pow_mul], show (256 : Nat) = 2 ^ 8 from rfl]
  rw [Nat.and_div_two_pow, Nat.and_mod_two_pow]
theorem pk_bt (n x : Nat) (h : x < 256 ^ n) : pk (bt x) n = x := by
  induction n generalizing x with
  | zero => simp at h; subst h; rfl
  | succ n ih =>
    have := ih (x / 256) (by rw [Nat.pow_succ] at h; omega)
    rw [pk, show (fun j => bt x (j + 1)) = bt (x / 256) from funext fun j => by simp only [bt, Nat.pow_succ, Nat.mul_comm _ 256, ← Nat.div_div_eq_div_mul], this]
    simp only [bt, Nat.pow_zero, Nat.div_one]; omega
theorem pk_add (g g' : Nat → Nat) (n : Nat) : pk g n + pk g' n = pk (fun j => g j + g' j) n := by
  induction n generalizing g g' with
  | zero => rfl
  | succ n ih => simp only [pk]; rw [← ih]; omega
theorem pk_lt {g : Nat → Nat} (n : Nat) (h : ∀ i, g i < 256) : pk g n < 256 ^ n := by
  induction n generalizing g with
  | zero => exact Nat.one_pos
  | succ n ih => have := ih fun i => h (i + 1); have := h 0; rw [pk, Nat.pow_succ]; omega
theorem bt_lt (x j : Nat) : bt x j < 256 := Nat.mod_lt _ (by decide)
/-- The top bit of each byte is set for tokens from 136 up. -/
theorem entries_bit (x : Nat) (hx : x < W64) (j : Nat) (hj : j < 8) :
    ((((x &&& highs) + highs) % W64 &&& x &&& tops) / 2 ^ 7) / 256 ^ j % 2 = if 136 ≤ bt x j then 1 else 0 := by
  have e1 : (x &&& highs) = pk (fun j => bt x j &&& 120) 8 := by
    rw [← pk_bt 8 (x &&& highs) (Nat.lt_of_le_of_lt Nat.and_le_left hx)]
    exact pk_congr 8 fun j hj => by rw [bt_and, show bt highs j = 120 from by revert j; decide]
  have l : ∀ i, (bt x i &&& 120) + 120 < 256 := fun i => by have : bt x i &&& 120 ≤ 120 := Nat.and_le_right; omega
  have e2 : ((x &&& highs) + highs) % W64 = pk (fun j => (bt x j &&& 120) + 120) 8 := by
    rw [e1, show pk (fun j => bt x j &&& 120) 8 + highs = pk (fun j => (bt x j &&& 120) + 120) 8 by rw [← pk_add, show pk (fun _ => 120) 8 = highs from by decide]]
    exact Nat.mod_eq_of_lt (pk_lt 8 l)
  have b7 : ∀ y : Nat, y / 2 ^ 7 / 256 ^ j % 2 = bt y j / 128 := fun y => by
    simp only [bt]; rw [Nat.div_div_eq_div_mul, Nat.mul_comm, ← Nat.div_div_eq_div_mul]; omega
  rw [b7, bt_and, bt_and, e2, bt_pk _ 8 j l hj, (by decide : ∀ j, j < 8 → bt tops j = 128) j hj]
  have := (by decide +kernel : ∀ t : Fin 256, ((((t.val &&& 120) + 120) &&& t.val) &&& 128) / 128 = if 136 ≤ t.val then 1 else 0) ⟨bt x j, bt_lt x j⟩
  exact this
theorem or_bit (x y j : Nat) : (x ||| y) / 256 ^ j % 2 = if x / 256 ^ j % 2 = 1 ∨ y / 256 ^ j % 2 = 1 then 1 else 0 := by
  have e : ∀ y : Nat, y / 256 ^ j % 2 = (y.testBit (8 * j)).toNat := fun y => by rw [Nat.toNat_testBit, Nat.pow_mul]
  rw [e, e, e, Nat.testBit_or]
  cases x.testBit (8 * j) <;> cases y.testBit (8 * j) <;> rfl

theorem ent_cnt (b : Ent.Book) (c : Chunk) (k : Nat) (p0 : Pos) (j : Nat) : (Ent.go b c 0 (k + j) p0).ll = (Ent.go b c 0 k p0).ll + cnt (fun j => (c.tok (k + j)).toNat / 2 % 2) j ∧
    (Ent.go b c 0 (k + j) p0).sym = (Ent.go b c 0 k p0).sym + cnt (fun j => if (c.tok (k + j)).toNat % 2 = 1 ∨ 136 ≤ (c.tok (k + j)).toNat then 0 else 1) j := by
  induction j with
  | zero => exact ⟨rfl, rfl⟩
  | succ j ih =>
    rw [← Nat.add_assoc, Ent.go_snoc]
    simp only [cnt]
    rw [← Nat.add_assoc, ← Nat.add_assoc, ← ih.1, ← ih.2]
    unfold Ent.adv
    split
    · simp only [adv]; refine ⟨by first | rfl | trivial, ?_⟩
      split <;> split <;> omega
    · dsimp only [litd]; refine ⟨rfl, ?_⟩
      rw [ite_eq_left (.inr (by omega))]; rfl

/-- From the tokens to a 1 for each that has the code of an offset. `hi` and `ti` are `highs` and `tops`: the kernel takes long if it sees such numbers in a sum. -/
def codedI (hi ti : Nat) : L := [.i (.andi .t1 .r15 hi), .i (.mov .q .t2 (.i hi)), .i (.add .q .t1 .t1 (.r .t2)), .i (.and .q .t1 .t1 .r15), .i (.andi .t1 .t1 ti), .i (.neon (.orsr .t1 .r15 .t1 7)), .i (.bic .t1 .r13 .t1)]
theorem coded_ok {s : St} (hi ti : Nat) (g : ∀ x z cf l, Run κ W Q c' { s with t1 := s.r13 &&& (18446744073709551615 ^^^ (s.r15 ||| (((s.r15 &&& hi) + hi) % W64 &&& s.r15 &&& ti) / 2 ^ 7)), t2 := x, zf := z, cf := cf, lf := l }) :
    Run κ W Q (codedI hi ti ++ c') s := by
  unfold codedI; simp only [List.cons_append, List.nil_append]
  iterate 7 x1
  exact g _ _ _ _

def entI : L := .i (.mov .q .r13 (.i ones)) :: .i (.shr .q .t1 .r15 1) :: .i (.and .q .t1 .t1 .r13) :: (halfI true (.g 1) .bx (.v 2) (.v 3) ++ (codedI highs tops ++ halfI true (.g 2) (.g 0) (.v 4) (.v 5)))
/-- What `entI` leaves: for each operation from `k` on, the codes that it reads. -/
def Expe (b : Ent.Book) (c : Chunk) (p0 : Pos) (k l y : Nat) : Prop := ∀ j, j < 8 → bt l j = llf b c p0 (k + j) ∧ bt y j = syf b c p0 (k + j)
theorem ent_expand {k : Nat} {s : St} (E : Env W A N F) (H : A.Has m0 c) (hll : (Ent.go b c 0 k p0).ll ≤ F.ll) (hsym : (Ent.go b c 0 k p0).sym ≤ F.sym) (hb : s.bx = A.ll + (Ent.go b c 0 k p0).ll)
    (hg : s.g 0 = A.sym + (Ent.go b c 0 k p0).sym) (h15 : ∀ j, j < 8 → bt s.r15 j = (c.tok (k + j)).toNat) (l15 : s.r15 < W64) (K : Still W m0 s.m)
    (g : ∀ u, Frm s u → u.bx = A.ll + (Ent.go b c 0 (k + 8) p0).ll → u.g 0 = A.sym + (Ent.go b c 0 (k + 8) p0).sym → Expe b c p0 k (u.g 1) (u.g 2) → Run κ W Q c' u) :
    Run κ W Q (entI ++ c') s := by
  have r1 := E.ll (A.ll + (Ent.go b c 0 k p0).ll) 8 (by omega) (by omega)
  have r2 := E.sym (A.sym + (Ent.go b c 0 k p0).sym) 8 (by omega) (by omega)
  have b1 := E.bnd r1 (by decide); have b2 := E.bnd r2 (by decide)
  -- Before the numbers of `e2` are there: omega takes long if it sees them.
  have p1 : ∀ j, j < 8 → (fun j => (c.tok (k + j)).toNat / 2 % 2) j ≤ 1 := fun j _ => by dsimp only; omega
  have p2 : ∀ j, j < 8 → (fun j => if (c.tok (k + j)).toNat % 2 = 1 ∨ 136 ≤ (c.tok (k + j)).toNat then 0 else 1) j ≤ 1 := fun j _ => by dsimp only; split <;> omega
  have e1 : s.r15 / 2 ^ 1 &&& ones = pk (fun j => (c.tok (k + j)).toNat / 2 % 2) 8 := by
    rw [and_pk]; exact pk_congr 8 fun j hj => by
      have := h15 j hj; dsimp only [bt] at this ⊢
      rw [← this, Nat.div_div_eq_div_mul, Nat.mul_comm, ← Nat.div_div_eq_div_mul]; omega
  have e2 : ones &&& (18446744073709551615 ^^^ (s.r15 ||| (((s.r15 &&& highs) + highs) % W64 &&& s.r15 &&& tops) / 2 ^ 7)) =
      pk (fun j => if (c.tok (k + j)).toNat % 2 = 1 ∨ 136 ≤ (c.tok (k + j)).toNat then 0 else 1) 8 := by
    rw [Nat.and_comm, and_pk]; exact pk_congr 8 fun j hj => by
      have q := h15 j hj
      rw [not_bit j hj, or_bit, entries_bit _ l15 j hj, q]
      dsimp only [bt] at q
      have z : s.r15 / 256 ^ j % 2 = (c.tok (k + j)).toNat % 2 := by rw [← q]; omega
      rw [z]; split <;> split <;> split at * <;> omega
  obtain ⟨U, V, X, R, h1⟩ := hf p1 e1
  obtain ⟨U', V', X', R', h2⟩ := hf p2 e2
  clear e1 e2
  unfold entI; simp only [List.cons_append, List.append_assoc]
  x1; x1; x1
  refine half1 E h1 rfl rfl hb r1 fun u f r13 r15 bx g0 g2 b1 => ?_
  dsimp only at r13 r15 g0
  have em := f.m
  refine coded_ok highs tops fun _ _ _ _ => ?_
  rw [r13, r15]
  refine half2 E h2 ?_ (by rfl) (by exact g0.trans hg) r2 fun v f' _ _ g0' bx' g1' b2 => ?_
  · rfl
  have cc := ent_cnt b c k p0
  have ld : ∀ {a j : Nat} (_ : W.ro a 8) (_ : j < 8), s.m (a + j) = m0 (a + j) := fun h hj => K.byte h hj
  refine g v ⟨f'.ax.trans f.ax, f'.cx.trans f.cx, f'.dx.trans f.dx, f'.si.trans f.si, f'.di.trans f.di, f'.r8.trans f.r8, f'.r9.trans f.r9, f'.r10.trans f.r10, f'.r11.trans f.r11,
    f'.r12.trans f.r12, f'.f0.trans f.f0, f'.f1.trans f.f1, f'.f2.trans f.f2, f'.f3.trans f.f3, f'.f4.trans f.f4, f'.g3.trans f.g3, f'.g4.trans f.g4, f'.m.trans f.m, f'.rt.trans f.rt⟩
    (by rw [bx', (cc 8).1, ← Nat.add_assoc, ← h1.n.1]; exact bx) (by rw [g0', (cc 8).2, ← Nat.add_assoc, ← h2.n.1]) fun j hj => ⟨?_, ?_⟩
  · rw [g1']; refine (b1 j hj).trans ?_
    dsimp only [llf, llc]; rw [(cc j).1]
    split
    · next q => rw [ld r1 (Nat.lt_of_lt_of_le (cnt_lt hj q) (h1.n.1 ▸ h1.n.2)), Nat.add_assoc, H.ll]
    · rfl
  · rw [b2 j hj]; dsimp only [syf, esye]; rw [(cc j).2]
    by_cases q : (c.tok (k + j)).toNat % 2 = 1 ∨ 136 ≤ (c.tok (k + j)).toNat
    · rw [ite_eq_left q, ite_eq_left q, ite_eq_right (by decide)]
    · have q1 : (fun j => if (c.tok (k + j)).toNat % 2 = 1 ∨ 136 ≤ (c.tok (k + j)).toNat then 0 else 1) j = 1 := ite_eq_right q
      rw [ite_eq_right q, ite_eq_right q, ite_eq_left rfl]
      rw [show u.m = s.m from em, ld r2 (Nat.lt_of_lt_of_le (cnt_lt hj q1) (h2.n.1 ▸ h2.n.2)), Nat.add_assoc, H.sym]

/-! ### The loop -/
/-- What the loop knows when it looks at how many operations are left. -/
structure Lpe (W : World) (A : Adrs) (N top : Nat) (m0 : Nat → Byte) (rel : Bool) (cl ct B : Nat) (b : Ent.Book) (c : Chunk) (p0 : Pos) (k : Nat) (s : St) : Prop where
  U : Upto W A m0 cl ct B b c p0 k s s
  dx : s.dx = A.tok + k
  r8 : s.r8 = N - k
  hold : Hold W top rel ct B s
  more : k < N → s.bx = A.ll + (Ent.go b c 0 (k + 8) p0).ll ∧ s.g 0 = A.sym + (Ent.go b c 0 (k + 8) p0).sym ∧ Expe b c p0 k (s.g 1) (s.g 2)
theorem wine_of {k : Nat} {s : St} (h0 : ∀ j, j < 8 → bt s.f0 j = tokf c (k + j)) (h1 : s.f1 = s.g 1) (h2 : s.f4 = s.g 2) (X : Expe b c p0 k (s.g 1) (s.g 2))
    (ho : o = .e 0 ∨ o = .t ∧ N < k + 8) : Wine b c N p0 o k s := by
  have h8 : ∀ j, In N o k j → o.num + j < 8 ∧ o.num + j = j := by
    intro j hj
    rcases ho with rfl | ⟨rfl, h⟩
    · exact ⟨hj, by simp [O.num]⟩
    · simp only [In, O.num] at hj ⊢; omega
  refine ⟨fun j hj => ?_, fun j hj => ?_, fun j hj => ?_⟩ <;> have ⟨a, e⟩ := h8 j hj <;> rw [e]
  · exact h0 j (by omega)
  · rw [h1]; exact (X j (by omega)).1
  · rw [h2]; exact (X j (by omega)).2
theorem ent_loop_eq : ent rel f d .loop = .i (.cmp .q .r8 (.i 8)) :: .jcc .b Lab.tail :: .i (.ldp 8 .f0 .dx 8) :: .i (.mov .q .f1 (.r (.g 1))) :: .i (.mov .q .f4 (.r (.g 2))) :: .i (.subs .r8 .r8 (.i 8)) ::
    .jcc .e Lab.batch :: .i (.ld 8 .r15 ⟨.dx, none, 0, 0, .x1⟩) :: (entI ++ [.jmp Lab.batch]) := by cases rel <;> cases f <;> cases d <;> rfl

theorem ent_whole (G : Ent.Given W A N top m0 b c p0 bk dir cl) (T : Tabs W m0) (C : Cont W rel cl ct B) (I : Again W A N bk dir rel B) (hf : c.flat = f) (hd : c.delta = d) (n : Nat) :
    ∀ (k : Nat) (s : St), k + n = N → Lpe W A N top m0 rel cl ct B b c p0 k s → Run (ent rel f d) W (Ended W cl ct b c N top p0 m0) (ent rel f d .loop) s := by
  have E := G.env; have H := G.has
  have bt' := E.bnd (E.tok (A.tok + N) 8 (by omega) (by omega)) (by decide)
  induction n using Nat.strongRecOn with
  | _ n ih =>
  intro k s hk ⟨U, dx, r8, Hd, more⟩
  have ⟨⟨ax, cx, si, di, r10, r11, r12, f2, _, _, _, _, _, _, _, _, _⟩, K, Oo, rm⟩ := U
  have tk : ∀ (a j : Nat), a ≤ N → j < 8 → bt (le s.m (A.tok + a) 8) j = (c.tok (a + j)).toNat := fun a j h hj => by
    rw [bt_le hj, K.byte (E.tok (A.tok + a) 8 (by omega) (by omega)) hj, Nat.add_assoc, H.tok]
  rw [ent_loop_eq]
  x1; xj h
  · rw [show ent rel f d .tail = [.jcc (.z .r8) Lab.done, .i (.ld 8 .f0 ⟨.dx, none, 0, 0, .x1⟩), .i (.mov .q .f1 (.r (.g 1))), .i (.mov .q .f4 (.r (.g 2))), .jmp (Lab.op .t)] by cases rel <;> cases f <;> cases d <;> rfl]
    xj h0
    · exact ent_done (r := s) G C I (by omega) _ ⟨⟨ax, cx, si, di, r10, r11, r12, f2, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩, K, Oo, rm⟩
    · obtain ⟨n, rfl⟩ : ∃ n', n = n' + 1 := ⟨n - 1, by omega⟩
      obtain ⟨m1, m2, m3⟩ := more (by omega)
      xr (by rw [dx]; exact E.tok _ _ (by omega) (by omega))
      rw [dx]
      x1; x1
      have tl := fun u : St => ent_tail (n := n) G T C I hf hd k u u hk
      refine .jmp (tl _ ?_ ?_ ?_ ?_)
      · dsimp only; omega
      · exact Hd.to rfl rfl
      · exact ⟨⟨ax, cx, si, di, r10, r11, r12, f2, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩, K, Oo, rm⟩
      · exact wine_of (fun j hj => tk k j (by omega) hj) rfl rfl m3 (.inr ⟨rfl, by omega⟩)
  · obtain ⟨a, rfl⟩ : ∃ a, n = 8 + a := ⟨n - 8, by omega⟩
    obtain ⟨m1, m2, m3⟩ := more (by omega)
    xr (by rw [dx]; exact E.tok _ _ (by omega) (by omega))
    rw [dx]
    iterate 3 x1
    have hle := Ent.upto_le b c p0 (k := k + 8) (n := N) (by omega)
    -- The eight operations, with what the next eight need.
    have fin : ∀ u : St, Upto W A m0 cl ct B b c p0 k u u → (∀ j, j < 8 → bt u.f0 j = tokf c (k + j)) → u.f1 = s.g 1 → u.f4 = s.g 2 → Expe b c p0 k u.f1 u.f4 →
        u.dx = A.tok + (k + 8) → u.r8 = N - (k + 8) → Hold W top rel ct B u →
        (k + 8 < N → u.bx = A.ll + (Ent.go b c 0 (k + 8 + 8) p0).ll ∧ u.g 0 = A.sym + (Ent.go b c 0 (k + 8 + 8) p0).sym ∧ Expe b c p0 (k + 8) (u.g 1) (u.g 2)) →
        Run (ent rel f d) W (Ended W cl ct b c N top p0 m0) (ent rel f d .batch) u := by
      intro u U' u0 u1 u4 X udx u8 ug4 um
      rw [show ent rel f d .batch = [.jmp (.op (.e 0))] by cases rel <;> cases f <;> cases d <;> rfl]
      refine .jmp (ent_batch (n := 7) G T C I hf hd (.e 0) k u u (by simp) (by simp [O.num]) (by simp only [O.num]; simp; omega) ug4 U' ?_ (fun _ h => by cases h) fun r' v w1 w2 w3 wf w4 S' => ?_)
      · refine ⟨fun j hj => ?_, fun j hj => ?_, fun j hj => ?_⟩ <;> simp only [In, O.num] at hj ⊢ <;> rw [show 2 * (0 : Fin 4).val + j = j from Nat.zero_add j] at *
        · exact u0 j hj
        · exact (X j hj).1
        · exact (X j hj).2
      · obtain ⟨R2, K2, O2, rm2⟩ := S'
        have gg := R2.g.trans w4
        exact ih a (by omega) (k + 8) v (by omega) ⟨⟨⟨R2.ax, R2.cx, R2.si, R2.di, R2.r10, R2.r11, R2.r12, R2.f2, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩, K2, O2, rm2⟩, R2.dx.trans (w1.trans udx), R2.r8.trans (w3.trans u8),
          ug4.to (R2.f3.trans wf) gg, by rw [gg, R2.bx, w2]; exact um⟩
    xj h1
    · exact fin _ ⟨⟨ax, cx, si, di, r10, r11, r12, f2, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩, K, Oo, rm⟩ (fun j hj => tk k j (by omega) hj) rfl rfl m3 (by dsimp only; omega) (by dsimp only; omega) (Hd.to rfl rfl) (fun h => by omega)
    · xr (by exact E.tok _ _ (by omega) (by omega))
      refine ent_expand (k := k + 8) (p0 := p0) (b := b) E H hle.ll hle.sym m1 m2 (fun j hj => ?_) (le_lt ..) K fun u X bx g0 X' => ?_
      · dsimp only; rw [Nat.add_assoc]; exact tk (k + 8) j (by omega) hj
      · have em := X.m
        dsimp only at em
        refine .jmp (fin u ⟨⟨X.ax.trans ax, X.cx.trans cx, X.si.trans si, X.di.trans di, X.r10.trans r10, X.r11.trans r11, X.r12.trans r12, X.f2.trans f2, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩, em ▸ K, em ▸ Oo, rm⟩
          (fun j hj => by rw [X.f0]; exact tk k j (by omega) hj) X.f1 X.f4 (by rw [X.f1, X.f4]; exact m3) (by rw [X.dx]; dsimp only; omega) (by rw [X.r8]; dsimp only; omega) ⟨by rw [X.g4]; exact Hd.g4, fun x => by rw [X.f3, X.g3]; exact Hd.rel x⟩ fun _ => ⟨bx, g0, X'⟩)

/-- The first instructions: the arguments, and in a loop with a content where it is. -/
def argsI : L := [.i (.arg .ax (.p 0)), .i (.arg .cx (.p 1)), .i (.arg .dx (.p 2)), .i (.arg .bx (.p 3)), .i (.arg (.g 0) (.p 4)), .i (.arg .si (.p 5)), .i (.arg .di (.p 6)), .i (.arg .r8 (.p 7)), .i (.arg .r12 (.p 8)), .i (.arg .r9 (.p 9))]
def contI : L := [.i (.mov .q (.g 3) (.r .ax)), .i (.arg .r15 (.p 14)), .i (.sub .ax .ax (.r .r15)), .i (.arg .r15 (.p 13)), .i (.sub .f3 .r15 (.r .ax))]
def beginI : L := [.i (.arg .r15 (.p 12)), .i (.sub .r15 .r15 (.i 96)), .i (.add .q (.g 4) .r15 (.r .ax)), .i (.ld 8 .r10 ⟨.r9, none, 0, 0, .x1⟩), .i (.add .q .r10 .r10 (.r .ax)), .i (.ld 8 .r15 ⟨.r9, none, 8, 0, .x1⟩),
    .i (.add .q .cx .cx (.r .r15)), .i (.ld 8 .r11 ⟨.r9, none, 16, 0, .x1⟩), .i (.glob .f2 0)] ++ (.jcc (.z .r8) .done :: .i (.ld 8 .r15 ⟨.dx, none, 0, 0, .x1⟩) :: (entI ++ [.jmp .loop]))
theorem ent_entry : ent rel f d .entry = argsI ++ ((if rel then contI else []) ++ beginI) := by cases rel <;> rfl

/-- **The loops do the operations**, up to one that they may stop at. -/
theorem ent_run (G : Ent.Given W A N top m0 b c p0 bk dir cl) (T : Tabs W m0) (C : Cont W rel cl ct B) (I : Again W A N bk dir rel B)
    (hA : W.args 0 = W.lo ∧ W.args 2 = A.tok ∧ W.args 3 = A.ll ∧ W.args 4 = A.sym ∧ W.args 5 = A.raw ∧ W.args 6 = A.esc ∧ W.args 8 = p0.bit ∧ W.args 12 = top) (hc : rel = true → W.args 13 = ct ∧ W.args 14 = cl)
    (hf : c.flat = f) (hd : c.delta = d) (z : p0.ll = 0 ∧ p0.sym = 0 ∧ p0.esc = 0) (st : le m0 W.tlo 8 = p0.len ∧ le m0 (W.tlo + 8) 8 = p0.lit ∧ le m0 (W.tlo + 16) 8 = p0.last)
    (s : St) (hm : s.m = m0) : Run (ent rel f d) W (Ended W cl ct b c N top p0 m0) (ent rel f d .entry) s := by
  have E := G.env; have l := Ent.go_le b c 0 N p0; have H := G.has; have base := C.base; have Li := C.lies E
  have etop := E.top; have room := E.room; have hst := E.st; have tb := G.top; have lo := I.lo; have start := G.start; have dl := Li.dst
  have bl := E.bnd (E.lit (A.lit + (Ent.go b c 0 N p0).lit) 64 (by omega) (Nat.le_refl _)) (by decide)
  have bt := E.bnd (E.tok (A.tok + N) 8 (by omega) (by omega)) (by decide)
  have l1 := l.lit
  obtain ⟨a0, a2, a3, a4, a5, a6, a8, a12⟩ := hA; obtain ⟨p1, p2, p3⟩ := z; obtain ⟨st1, st2, st3⟩ := st
  subst hm
  have K : Still W s.m s.m := .start
  -- With all registers set.
  have go' : ∀ u : St, Regs (W.at B) A u p0 u → u.m = s.m → u.dx = A.tok → u.bx = A.ll → u.g 0 = A.sym → u.r8 = N → Hold W top rel ct B u →
      Run (ent rel f d) W (Ended W cl ct b c N top p0 s.m) (.jcc (.z .r8) .done :: .i (.ld 8 .r15 ⟨.dx, none, 0, 0, .x1⟩) :: (entI ++ [.jmp .loop])) u := by
    intro u R em udx ubx ug0 u8 Hd
    have ⟨ax, cx, si, di, r10, r11, r12, f2, _, _, _, _, _, _, _, _, _⟩ := R
    have U : Upto W A s.m cl ct B b c p0 0 u u := ⟨R, em ▸ K, em ▸ .nil, start.2⟩
    xj h
    · exact ent_done (r := u) G C I (by omega) _ U
    · have tr := E.tok A.tok 8 (by omega) (by omega)
      xr (by rw [udx]; exact tr)
      refine ent_expand (k := 0) (p0 := p0) (b := b) E H l.ll l.sym (by dsimp only; rw [ubx]; show _ = A.ll + p0.ll; omega) (by dsimp only; rw [ug0]; show _ = A.sym + p0.sym; omega) (fun j hj => ?_) (le_lt ..) (by dsimp only; exact em ▸ K) fun v X bx g0 X' => ?_
      · dsimp only; rw [bt_le hj, udx, em, Nat.zero_add, H.tok]
      · have e2 := X.m
        dsimp only at e2
        refine .jmp (ent_whole G T C I hf hd N 0 v (by omega)
          ⟨⟨⟨X.ax.trans ax, X.cx.trans cx, X.si.trans si, X.di.trans di, X.r10.trans r10, X.r11.trans r11, X.r12.trans r12, X.f2.trans f2, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩, by rw [e2]; exact U.K, by rw [e2]; exact U.o, start.2⟩,
            X.dx.trans udx, X.r8.trans u8, ⟨by rw [X.g4]; exact Hd.g4, fun x => by rw [X.f3, X.g3]; exact Hd.rel x⟩, fun _ => ⟨bx, g0, X'⟩⟩)
  -- With the arguments read.
  have rest : ∀ u : St, u.ax = B → u.cx = A.lit → u.dx = A.tok → u.bx = A.ll → u.g 0 = A.sym → u.si = A.raw → u.di = A.esc → u.r8 = N → u.r12 = p0.bit → u.r9 = W.tlo → u.m = s.m →
      (rel = true → u.f3 = (ct + 18446744073709551616 - B) % 18446744073709551616 ∧ u.g 3 = W.lo) → Run (ent rel f d) W (Ended W cl ct b c N top p0 s.m) beginI u := by
    intro u uax ucx udx ubx ug0 usi udi u8 u12 u9 em ur
    unfold beginI; simp only [List.cons_append, List.nil_append]
    x1; rw [a12]
    have lim : (((((top : Int) - (96 : Nat)) % W64).toNat) + B) % W64 = B + top - 96 := by omega
    iterate 2 x1
    x1; rw [u9, em, st1]
    iterate 2 x1
    rw [st2]
    iterate 2 x1
    rw [st3]
    x1
    refine go' _ ⟨uax, ?_, usi, ?_, ?_, rfl, u12, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩ rfl udx ubx ?_ u8 ⟨?_, fun x => ⟨(ur x).1, ?_⟩⟩
    all_goals try dsimp only
    · omega
    · omega
    · omega
    · simp; exact ug0
    · simp; omega
    · simp; exact (ur x).2
  rw [ent_entry]
  unfold argsI; simp only [List.cons_append, List.nil_append]
  iterate 10 x1
  rw [a0, I.lit, a2, a3, a4, a5, a6, I.n, a8, I.st]
  cases rel with
  | false =>
    obtain rfl := C.none rfl
    obtain rfl : B = W.lo := base
    simp only [Bool.false_eq_true, ite_false, List.nil_append]
    exact rest _ rfl rfl rfl rfl (by simp) rfl rfl rfl rfl rfl rfl (fun h => nomatch h)
  | true =>
    obtain ⟨a13, a14⟩ := hc rfl
    have cs := C.some rfl
    have cb := (E.sep _ _ (C.ro rfl ct cl (Nat.le_refl _) (by omega)) cs).1
    simp only [ite_true, contI, List.cons_append, List.nil_append]
    iterate 2 x1
    rw [a14]
    iterate 2 x1
    rw [a13]
    x1
    refine rest _ ?_ rfl rfl rfl (by simp) rfl rfl rfl rfl rfl rfl (fun _ => ⟨?_, by simp⟩) <;> dsimp only <;> omega
end Minlz.Simd.ARM64
