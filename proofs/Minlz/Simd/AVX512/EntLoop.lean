import Minlz.Simd.AVX512.EntRun
import Minlz.Simd.AVX512.Whole
/-! The AVX-512 loops for SIMD blocks with a phrase book: batch after batch. -/
namespace Minlz.Simd.AVX512
open Minlz.Asm Minlz.AMD64
open Minlz.Simd.Ent (Book isE)
set_option maxHeartbeats 1000000
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {N top bk dir nr lim k n i : Nat} {m0 m : Nat → Byte} {b : Book} {c : Chunk} {p0 : Pos} {rel f d cl : Bool} {s : St} {q : EPar} {Q : St → Prop} {F : Pos}

/-! ### From a batch to its copies -/
/-- After the code that finds the offsets of a batch: all but the arrays, and which registers have the operation and the phrase book. -/
structure Ebat (d : Bool) (q : EPar) (s : St) : Prop where
  ax : s.ax = q.n
  bx : s.bx = q.A.tok + q.k
  cx : s.cx = q.W.lo
  dx : s.dx = q.A.lit + q.p.lit
  di : s.di = q.p.len
  si : d = true → s.si = q.p.last
  f0 : s.f0 = q.A.esc + (Ent.go q.b q.c q.k q.n q.p).esc
  f3 : s.f3 = q.W.tlo
  f4 : s.f4 = q.A.tok + q.N
  g0 : s.g 0 = (Ent.go q.b q.c q.k q.n q.p).bit
  g1 : s.g 1 = (q.bk + 18446744073709551616 - q.W.lo) % 18446744073709551616
  g2 : s.g 2 = q.A.ll + (Ent.go q.b q.c q.k q.n q.p).ll
  g3 : s.g 3 = q.A.sym + (Ent.go q.b q.c q.k q.n q.p).sym
  g4 : s.g 4 = q.A.raw
  g5 : s.g 5 = q.nr
  g6 : s.g 6 = q.dir
  g7 : s.g 7 = q.lim
  const : Const false s.zs.z
  last : ∀ i, i < 16 → el 32 (s.zs.z 0) i = BitVec.ofNat 32 (Ent.go q.b q.c q.k q.n q.p).last
  most : ∀ i, i ≤ q.n → ∃ l, l < 16 ∧ (Ent.go q.b q.c q.k i q.p).last ≤ (el 32 (s.zs.z 17) l).toNat
def descI (d : Bool) : L := (maxI false).map V.ln ++ [.i (.avx (.low 4 (eX d) 14)), .i (.cmp .q (eX d) (.r .di)), .jcc .a .execc, .i (.avx (.lds 8 (eX d) 1152)), .i (.shl .q (eX d) (eX d) 8), .i (.mov .q (eB d) (.r .ax)),
  .i (.shl .q (eB d) (eB d) 7), .i (.add .q (eX d) (eX d) (.r (eB d))), .i (.add .q (eX d) (eX d) (.r .di)), .i (.cmp .q (eX d) (.r (.g 7))), .jcc .gt .execc, .i (.zero .q (eX d)), .i (.mov .q (eB d) (.r (.g 1))), .jmp .loop]
set_option maxRecDepth 4000 in
theorem code_desc : ∀ rel f d, ent rel f d .desc = descI d ∧ ent rel f d .execc = [.i (.zero .q (eX d)), .i (.mov .q (eB d) (.r (.g 1))), .jmp .c_loop] ∧
    ent rel f d .exec = [.i (.avx (.kget (eX d) 3)), .i (.tst .q (eX d)), .jcc .e .desc, .i (.mov .q (dirR d) (.r (.g 6))), .jmp .descloop] ∧ ent rel f d .batch = batE (rgs true d) d := by
  intro rel f d; cases d <;> exact ⟨rfl, rfl, rfl, rfl⟩

/-- Which of its two loops copies the batch. The one that does not clamp and does not check the room is taken if no offset is larger than what is there before the batch, and if
there is room for the most that its operations can output. -/
theorem edesc_ok (hE : (Ent.go q.b q.c q.k q.n q.p).esc < 281474976710656) (n64 : q.n ≤ 64) (hD : q.p.len < 281474976710656) (harr : 1168 ≤ 8 * q.W.arr)
    (lm : (128 ≤ top ∧ q.lim + 128 = top) ∨ (top < 128 ∧ q.lim + 128 = 18446744073709551616 + top)) (tb : top < 4611686018427387905) (B : Ebat d q s) (L : Looked d q s.zs.a)
    (u : le s.zs.a 1152 8 + q.p.esc = (Ent.go q.b q.c q.k q.n q.p).esc)
    (next : ∀ cl t, EgS d { q with i := 0 } q.p.lit q.p.len q.p.last t → t.m = s.m → (cl = false → (∀ i, i ≤ q.n → (Ent.go q.b q.c q.k i q.p).last ≤ q.p.len) ∧
        q.p.len + 128 * q.n + 256 * ((Ent.go q.b q.c q.k q.n q.p).esc - q.p.esc) + 128 ≤ top) → Asm.Run (ent rel f d) q.W Q (ent rel f d (cq cl .loop)) t) :
    Asm.Run (ent rel f d) q.W Q (ent rel f d .desc) s := by
  obtain ⟨b1, b2, b3, b4, b5, b6, b7, b8, b9, b10, b11, b12, b13, b14, b15, b16, b17, C, hl, ms⟩ := B
  rw [(code_desc rel f d).1]
  unfold descI
  refine vs_ok _ ?_
  have hm : ∀ i, i ≤ q.n → (Ent.go q.b q.c q.k i q.p).last ≤ ((runs (maxI false) s.zs).z 14).toNat % 256 ^ 4 := fun i hi => by
    obtain ⟨l, hl, h⟩ := ms i hi
    have := max_ok (fl := false) (z := s.zs) hl
    rw [el_nat (w := 32) (i := 0)] at this; simp only [Nat.mul_zero, Nat.pow_zero, Nat.div_one] at this
    exact Nat.le_trans h this
  have K := fun r h => runs_keep (K := fun r => decide (r = 0) || (decide (1 ≤ r.val) && decide (r.val < 13))) (l := maxI false) (z := s.zs) (r := r) rfl h
  have ⟨kk, ka⟩ := runs_ka (maxI false) s.zs
  generalize runs (maxI false) s.zs = z at *
  have hl' : ∀ i, i < 16 → el 32 (z.z 0) i = BitVec.ofNat 32 (Ent.go q.b q.c q.k q.n q.p).last := fun i hi => by rw [K 0 rfl, hl i hi]
  have C' : Const false z.z := C.of fun r h1 h2 => K r (by
    have : r.val < 13 := by rcases h2 with h | h; exact h; exact absurd h.1 (by decide)
    simp [h1, this])
  rw [← ka] at L u
  have mk : ∀ si, (d = true → si = s.si) → EgS d { q with i := 0 } q.p.lit q.p.len q.p.last { s with si := if d then si else 0, r9 := if d then 0 else s.g 1, r10 := if d then s.g 1 else s.r10, zs := z } := by
    intro si hs
    cases d <;> exact ⟨b1, b2, b3, b4, b5, rfl, b11, (fun h => by first | exact (hs h).trans (b6 h) | cases h), ⟨b7, b8, b9, b10, b11, b12, b13, b14, b15, b16, b17, C', hl', ⟨L.1, L.2, L.3, L.4, L.5, L.6⟩⟩⟩
  cases d <;>
  each_goal
    simp only [Bool.false_eq_true, ite_true, ite_false] at mk
    rne
    z1; z1; xj h
    · rw [(code_desc rel f _).2.1]
      rne
      x1; x1
      exact .jmp (next true _ (by first | exact mk _ (fun _ => rfl) | (have := mk s.si (fun _ => rfl); exact { this with })) rfl (fun h => by cases h))
    · z1
      generalize le z.a 1152 8 = us at *
      iterate 6 x1
      xj h2
      · rw [(code_desc rel f _).2.1]
        rne
        x1; x1
        exact .jmp (next true _ (by first | exact mk _ (fun _ => rfl) | (have := mk s.si (fun _ => rfl); exact { this with })) rfl (fun h => by cases h))
      · x1; x1
        refine .jmp (next false _ (by first | exact mk _ (fun _ => rfl) | (have := mk s.si (fun _ => rfl); exact { this with })) rfl fun _ => ⟨fun i hi => ?_, by omega⟩)
        have := hm i hi; omega

/-- From the first instruction after a batch: the entries are looked up in the directory. -/
theorem eexec_ok (E : Env q.W q.A q.N F) (K : Kept q.W q.m0 s.m) (lib : ∀ i, i < q.n → ¬ (q.c.tok (q.k + i)).toNat < 136 → Ent.Lib q.W q.m0 q.b q.bk q.dir ∧ (q.c.tok (q.k + i)).toNat ≤ 199) (n64 : q.n ≤ 64) (harr : 1168 ≤ 8 * q.W.arr)
    (B : Ebat d q s) (k3 : ∀ i, i < 64 → (s.zs.k 3).getLsbD i = (decide (i < q.n) && isE q.c q.k i)) (a : EArr d q.b q.c q.k q.n q.p s.zs.a)
    (next : ∀ t, Ebat d q t → Looked d q t.zs.a → le t.zs.a 1152 8 + q.p.esc = (Ent.go q.b q.c q.k q.n q.p).esc → t.m = s.m → Asm.Run (ent rel f d) q.W Q (ent rel f d .desc) t) :
    Asm.Run (ent rel f d) q.W Q (ent rel f d .exec) s := by
  rw [(code_desc rel f d).2.2.1]
  have g6 := B.g6
  have tb : ∀ i, ((s.zs.k 3).toNat).testBit i = (decide (i < q.n) && isE q.c q.k i) := fun i => by
    by_cases h : i < 64
    · exact k3 i h
    · rw [Nat.testBit_lt_two_pow (Nat.lt_of_lt_of_le (s.zs.k 3).isLt (Nat.pow_le_pow_right (by decide) (by omega))), decide_eq_false (by omega), Bool.false_and]
  have lt : (s.zs.k 3).toNat < W64 := (s.zs.k 3).isLt
  -- With what is looked up, the arrays have all that the copies need.
  have lk : ∀ a' : Nat → Byte, (∀ i, i < q.n → le a' (576 + 4 * i) 4 = q.desc i) → (∀ y, ¬ (576 ≤ y ∧ y < 832) → a' y = s.zs.a y) → Looked d q a' ∧ le a' 1152 8 + q.p.esc = (Ent.go q.b q.c q.k q.n q.p).esc := by
    intro a' h1 h2
    have e : ∀ x w, (x + w ≤ 576 ∨ 832 ≤ x) → le a' x w = le s.zs.a x w := fun x w h => le_congr fun j hj => h2 _ (by omega)
    refine ⟨⟨fun i hi => ?_, h1, fun i hi => ?_, fun i hi => ?_, fun i hi => ?_, fun h => ?_⟩, ?_⟩
    · rw [e _ _ (by omega)]; exact a.off i hi
    · rw [e _ _ (by omega)]; exact a.lit i hi
    · rw [e _ _ (by omega)]; exact a.mat i hi
    · rw [e _ _ (by omega)]; exact a.tok i hi
    · rw [e _ _ (by omega)]; exact a.last h
    · rw [e _ _ (by omega)]; exact a.used
  have go' : ∀ v x t zf cf lf a', (d = false → True) → Looked d q a' → le a' 1152 8 + q.p.esc = (Ent.go q.b q.c q.k q.n q.p).esc → ∀ s', Ebat d q s' → s'.m = s.m → Asm.Run (ent rel f d) q.W Q (ent rel f d .desc) (dreg d s' v x t zf cf lf a') := by
    intro v x t zf cf lf a' _ L u s' B em
    obtain ⟨b1, b2, b3, b4, b5, b6, b7, b8, b9, b10, b11, b12, b13, b14, b15, b16, b17, C, hl, ms⟩ := B
    refine next _ ?_ (by cases d <;> exact L) (by cases d <;> exact u) (by cases d <;> exact em)
    cases d
    · exact ⟨b1, b2, b3, b4, b5, (fun h => by cases h), b7, b8, b9, b10, b11, b12, b13, b14, b15, b16, b17, C, hl, ms⟩
    · exact ⟨b1, b2, b3, b4, b5, b6, b7, b8, b9, b10, b11, b12, b13, b14, b15, b16, b17, C, hl, ms⟩
  have none_ : (s.zs.k 3).toNat = 0 → Looked d q s.zs.a ∧ le s.zs.a 1152 8 + q.p.esc = (Ent.go q.b q.c q.k q.n q.p).esc := fun z => lk _ (fun i hi => by
    have := tb i; rw [z, Nat.zero_testBit, decide_eq_true hi, Bool.true_and] at this
    rw [a.zero i hi, EPar.desc, ← this]; rfl) fun _ _ => rfl
  have loop := fun s' (B' : Ebat d q s') (em : s'.m = s.m) (hd : s'.get (dirR d) = q.dir) => descloop_ok (rel := rel) (f := f) (d := d) (W := q.W) (Q := Q) (dir := q.dir) (n := q.n) (K := fun i => decide (i < q.n) && isE q.c q.k i)
    (G := fun i => Ent.num q.c (q.c.tok (q.k + i)).toNat (Ent.go q.b q.c q.k i q.p)) (a0 := s.zs.a) (s := s') harr (fun i h => by show (decide _ && _) = _; rw [decide_eq_false (by omega), Bool.false_and]) hd
    (fun i h => by
      simp only [Bool.and_eq_true, decide_eq_true_eq, isE] at h
      obtain ⟨l, h'⟩ := lib i h.1 (by omega)
      have r := l.ptr _ (Ent.num_lt (c := q.c) (p := Ent.go q.b q.c q.k i q.p) h')
      exact ⟨r, by have := E.bnd r (by decide); omega⟩)
    (fun i h => by simp only [Bool.and_eq_true, decide_eq_true_eq, isE] at h; exact a.num i h.1 (by omega))
    (fun v x t zf cf lf a' h1 h2 => by
      obtain ⟨L, u⟩ := lk a' (fun i hi => by
        rw [h1 i hi, EPar.desc, decide_eq_true hi, Bool.true_and]
        by_cases h : isE q.c q.k i = true
        · rw [ite_eq_left h, ite_eq_left h, em]
          have h : 136 ≤ (q.c.tok (q.k + i)).toNat := of_decide_eq_true h
          obtain ⟨l, h'⟩ := lib i hi (by omega)
          exact E.le K (l.ptr _ (Ent.num_lt h'))
        · rw [ite_eq_right h, ite_eq_right h]) h2
      exact go' v x t zf cf lf a' (fun _ => trivial) L u s' B' em) 64 0
  obtain ⟨b1, b2, b3, b4, b5, b6, b7, b8, b9, b10, b11, b12, b13, b14, b15, b16, b17, C, hl, ms⟩ := B
  generalize hv : (s.zs.k 3).toNat = v at *
  have loop := fun s' B' em hd x t zf cf lf (nz : v ≠ 0) => loop s' B' em hd v x t zf cf lf s.zs.a (by omega) nz lt (fun i => by rw [tb, decide_eq_true (Nat.zero_le _), Bool.true_and])
    (fun i hi => by rw [a.zero i hi, decide_eq_false (by omega), Bool.false_and]; rfl) fun _ _ => rfl
  cases d <;>
  each_goal
    rne
    refine .i trivial ?_
    zr_next
    rw [hv]
    x1; xj h
    · obtain ⟨L, u⟩ := none_ h
      exact next _ ⟨b1, b2, b3, b4, b5, (by first | exact b6 | (intro h; cases h; done)), b7, b8, b9, b10, b11, b12, b13, b14, b15, b16, b17, C, hl, ms⟩ L u rfl
    · x1
      refine .jmp ?_
      first
      | exact loop { s with r10 := s.g 6 } ⟨b1, b2, b3, b4, b5, (fun h => by cases h), b7, b8, b9, b10, b11, b12, b13, b14, b15, b16, b17, C, hl, ms⟩ rfl g6 s.r8 s.r9 _ _ _ h
      | exact loop { s with r11 := s.g 6 } ⟨b1, b2, b3, b4, b5, b6, b7, b8, b9, b10, b11, b12, b13, b14, b15, b16, b17, C, hl, ms⟩ rfl g6 s.r8 s.r10 _ _ _ h

/-! ### All batches -/
/-- Before a batch. -/
structure Erdy (d : Bool) (W : World) (A : Adrs) (N k : Nat) (p : Pos) (nr bk dir lim : Nat) (s : St) : Prop where
  R : EReady A N k p nr s
  cx : s.cx = W.lo
  dx : s.dx = A.lit + p.lit
  di : s.di = p.len
  si : d = true → s.si = p.last
  f3 : s.f3 = W.tlo
  g1 : s.g 1 = (bk + 18446744073709551616 - W.lo) % 18446744073709551616
  g6 : s.g 6 = dir
  g7 : s.g 7 = lim

theorem ebatches_ok (B : Eall W A N top m0 b c p0 bk dir nr lim f d) : ∀ (x k : Nat) (s : St), k + x = N → 0 < x → Kept W m0 s.m → Ent.Opds W b c k p0 m0 s.m → (Ent.go b c 0 k p0).len ≤ W.hi - W.lo →
    Erdy d W A N k (Ent.go b c 0 k p0) nr bk dir lim s → Asm.Run (ent rel f d) W (Epost W N top m0 b c p0) (ent rel f d .batch) s := by
  have G := B.G; have E := G.env; have harr := B.arr; have rm := E.room; have etop := E.top
  have bt := E.bnd (E.tok (A.tok + N) 8 (by omega) (by omega)) (by decide)
  have be := E.bnd (E.esc (A.esc + (Ent.go b c 0 N p0).esc) 8 (by omega) (by show _ ≤ A.esc + (Ent.go b c 0 N p0).esc + 8; omega)) (by decide)
  intro x
  induction x using Nat.strongRecOn with
  | _ x ih =>
  intro k s hx x0 K o rmk R
  obtain ⟨n, hn⟩ : ∃ n, n = min (N - k) 64 := ⟨_, rfl⟩
  obtain ⟨R, cx, dx, di, si, f3, g1, g6, g7⟩ := R
  have le' := Ent.upto_le b c p0 (show k + n ≤ N by omega)
  have lk := (Ent.upto_le b c p0 (show k ≤ k + n by omega))
  rw [(code_desc rel f d).2.2.2]
  have ro4 : ∀ a, W.glob 4 ≤ a → a + 64 ≤ W.glob 4 + 192 → W.ro a 64 := B.X.ro
  have tab : ∀ x, x + 64 ≤ 192 → ∀ i, i < 64 → s.m (W.glob 4 + x + i) = m0 (W.glob 4 + x + i) := fun x hx i hi => E.byte K (ro4 _ (by omega) (by omega)) hi
  have X : Tab W s.m := ⟨ro4, fun i hi => (tab 0 (by omega) i hi).trans (B.X.t0 i hi), fun i hi => (tab 64 (by omega) i hi).trans (B.X.t1 i hi), fun i hi => (tab 128 (by omega) i hi).trans (B.X.t2 i hi)⟩
  refine batE_ok (n := n) (nr := nr) (m0 := m0) E G.has K X ⟨by rw [go_at]; exact Nat.le_trans le'.bit B.raw.1, B.raw.2.1, B.raw.2.2, fun i hi => ?_⟩ harr (fun i hi => by rw [go_at]; exact G.good _ (by omega))
    (fun i hi => by rw [go_at]; exact B.small (by omega)) hn (by omega) ?_ R fun x' y a b' c1 zf cf lf zs C hl ms k3 ea => ?_
  · rw [G.has.raw]; exact E.byte (i := 0) K (B.raw.2.2 (A.raw + i) (by omega) (by omega)) (by decide)
  · rw [go_at]; exact ⟨le'.ll, le'.sym, le'.esc⟩
  have Eb : Ebat d (bat0 W A N m0 b c p0 bk dir nr lim k n 0) (scr (rgs true d) (eafter (rgs true d) s A n (Ent.go b c k n (Ent.go b c 0 k p0)) x' y) a b' c1 zf cf lf zs) := by
    cases d <;> exact ⟨rfl, R.bx, cx, dx, di, (by first | exact si | (intro h; cases h; done)), rfl, f3, R.f4, rfl, g1, rfl, rfl, R.g4, R.g5, g6, g7, C, hl, ms⟩
  have em : (scr (rgs true d) (eafter (rgs true d) s A n (Ent.go b c k n (Ent.go b c 0 k p0)) x' y) a b' c1 zf cf lf zs).m = s.m := by cases d <;> rfl
  have ez : (scr (rgs true d) (eafter (rgs true d) s A n (Ent.go b c k n (Ent.go b c 0 k p0)) x' y) a b' c1 zf cf lf zs).zs = zs := by cases d <;> rfl
  generalize scr (rgs true d) _ a b' c1 zf cf lf zs = u at Eb em ez ⊢
  subst ez
  refine eexec_ok (q := bat0 W A N m0 b c p0 bk dir nr lim k n 0) E (em ▸ K) (fun i hi h => ⟨G.lib (k + i) (by dsimp only at hi; omega) h, (G.good (k + i) (by dsimp only at hi; omega)).tok⟩) (by dsimp only; omega) harr Eb k3 ea fun v Ev L us ev => ?_
  refine edesc_ok (q := bat0 W A N m0 b c p0 bk dir nr lim k n 0) (by dsimp only; rw [go_at]; have := le'.esc; omega) (by dsimp only; omega) (by dsimp only; omega) harr B.lim G.top Ev L us fun cl t Et et ncl => ?_
  have emt : t.m = s.m := et.trans (ev.trans em)
  refine elot_ok B (k := k) (n := n) (cl := cl) (by omega) (by omega) (fun h => ?_) (fun v Rv Kv ov rv => ?_) n 0 t (Nat.zero_add _) (by omega) Et (emt ▸ K) (emt ▸ o) rmk
  · have := ncl h
    dsimp only at this
    exact ⟨fun i hi => go_at ▸ this.1 i hi, by have := this.2; rwa [go_at] at this⟩
  have ax := Rv.ax; have bx := Rv.bx; have f4 := Rv.sl.f4
  dsimp only at ax bx f4
  rw [(code_end B rel f d).2.2.2.2]
  x1; x1; xj h
  · have sl := Rv.sl
    refine ih (x - n) (by omega) (k + n) _ (by omega) (by omega) Kv ov rv ⟨⟨by dsimp only; omega, f4, ?_, ?_, ?_, ?_, sl.g4, sl.g5, sl.const, ?_⟩, Rv.cx, Rv.dx, Rv.di, Rv.si, sl.f3, sl.g1, sl.g6, sl.g7⟩
    · have := sl.f0; dsimp only at this; rwa [go_at] at this
    · have := sl.g0; dsimp only at this; rwa [go_at] at this
    · have := sl.g2; dsimp only at this; rwa [go_at] at this
    · have := sl.g3; dsimp only at this; rwa [go_at] at this
    · have := sl.last; dsimp only at this; rwa [go_at] at this
  · have small := B.small (k := k + n) (by omega)
    have f3 := Rv.sl.f3
    cases hd : d with
    | true =>
      subst hd
      simp only [ite_true]
      exact .jmp (eend_at B (k := k + n) (by omega) (.inl (by omega)) f3 (by dsimp only; omega) Rv.di Rv.dx (by simpa using Rv.si rfl) Kv ov rv)
    | false =>
      subst hd
      simp only [Bool.false_eq_true, ite_false]
      z1
      refine .jmp (eend_at B (k := k + n) (by omega) (.inl (by omega)) f3 (by dsimp only; omega) Rv.di Rv.dx ?_ Kv ov rv)
      have l0 := Rv.sl.last 0 (by decide)
      dsimp only at l0
      rw [go_at] at l0
      have q := el_nat (w := 32) (x := v.zs.z 0) (i := 0)
      rw [l0, BitVec.toNat_ofNat] at q
      simp only [Nat.mul_zero, Nat.pow_zero, Nat.div_one] at q
      simp only [Bool.false_eq_true, ite_false]
      rw [le_put_el, show (256 : Nat) ^ 4 = 2 ^ 32 from rfl, ← q]; exact Nat.mod_eq_of_lt small

/-! ### The entry -/
@[reducible] def headR (d : Bool) : L := [.i (.mov .q .ax (.r .f1)), .i (.tst .q .ax), .jcc .e .none, .i (.arg .cx (.p 0)), .i (.arg .dx (.p 1)), .i (.arg .bx (.p 2)), .i (.mov .q .si (.r .f3)), .i (.ld 8 .di (a1 .si)), .i (.addm .dx (a1 .si 8)),
  .i (.avx (.bcm 4 0 (a1 .si 16)))] ++ (if d then [.i (.ld 8 .si (a1 .si 16))] else []) ++ [.i (.mov .q (eX d) (.r (.g 7))), .i (.subs (eX d) (eX d) (.i 128)), .i (.mov .q (.g 7) (.r (eX d))), .i (.mov .q (eX d) (.r (.g 1))),
  .i (.subs (eX d) (eX d) (.r .cx)), .i (.mov .q (.g 1) (.r (eX d))), .i (.add .q .ax .ax (.r .bx)), .i (.mov .q .f4 (.r .ax)), .i (.mov .q .ax (.r .f2)), .i (.mov .q (.g 0) (.r .ax))]
theorem code_entryE : ∀ rel f d, ent rel f d .entry = headR d ++ (constI false ++ [.jmp .batch]) ∧ ent rel f d .none = [.i (.result (.i 0)), .ret] := by
  intro rel f d; cases d <;> exact ⟨rfl, rfl⟩

/-- **The loops do the operations**, up to one that they may stop at. Eleven arguments are slots. -/
theorem erun (B : Eall W A N top m0 b c p0 bk dir nr lim f d) (z : p0.ll = 0 ∧ p0.sym = 0 ∧ p0.esc = 0) (st : le m0 W.tlo 8 = p0.len ∧ le m0 (W.tlo + 8) 8 = p0.lit ∧ le m0 (W.tlo + 16) 8 = p0.last) (hbk : bk < W64)
    (s : St) (hm : s.m = m0) (g2 : s.g 2 = A.ll) (g3 : s.g 3 = A.sym) (g4 : s.g 4 = A.raw) (g5 : s.g 5 = nr) (f0 : s.f0 = A.esc) (f1 : s.f1 = N) (f2 : s.f2 = p0.bit) (f3 : s.f3 = W.tlo) (g1 : s.g 1 = bk) (g6 : s.g 6 = dir) (g7 : s.g 7 = top) :
    Asm.Run (ent rel f d) W (Epost W N top m0 b c p0) (ent rel f d .entry) s := by
  have G := B.G; have E := G.env; have l := Ent.go_le b c 0 N p0
  have etop := E.top; have rm := E.room; have hst := E.st; have tb := G.top; have lm := B.lim
  obtain ⟨p1, p2, p3⟩ := z; obtain ⟨st1, st2, st3⟩ := st; obtain ⟨a0, a1, a2⟩ := B.args
  have bl := E.bnd (E.lit (A.lit + (Ent.go b c 0 N p0).lit) 64 (by omega) (Nat.le_refl _)) (by decide)
  have bt := E.bnd (E.tok (A.tok + N) 8 (by omega) (by omega)) (by decide)
  have l1 := l.lit
  have r0 : p0.len ≤ W.hi - W.lo := by have := G.start.2; omega
  have l4 : le m0 (W.tlo + 16) 4 = p0.last := by
    rw [le_of (m := m0) (w := 4) (v := le m0 (W.tlo + 16) 8) fun j hj => (byte_le _ _ (by omega)).symm, st3]; exact Nat.mod_eq_of_lt B.rep
  rw [(code_entryE rel f d).1]
  have key : 0 < N → ∀ v : St, v.m = m0 → v.f0 = A.esc → v.f3 = W.tlo → v.bx = A.tok → v.f4 = A.tok + N → v.g 0 = p0.bit → v.g 1 = (bk + 18446744073709551616 - W.lo) % 18446744073709551616 → v.g 2 = A.ll → v.g 3 = A.sym → v.g 4 = A.raw →
      v.g 5 = nr → v.g 6 = dir → v.g 7 = lim → v.cx = W.lo → v.dx = A.lit + p0.lit → v.di = p0.len → (d = true → v.si = p0.last) → v.zs.z 0 = all 32 (BitVec.ofNat 32 p0.last) →
      Asm.Run (ent rel f d) W (Epost W N top m0 b c p0) (constI false ++ [.jmp .batch]) v := by
    intro n0 v e0 e1 e2 e3 e4 e5 e6 e7 e8 e9 e10 e11 e12 e13 e14 e15 e16 e17
    refine consts_ok B.T (fun a w i h h' => by rw [e0]) fun a zs Cz z0 => .jmp ?_
    exact ebatches_ok B N 0 _ (Nat.zero_add _) n0 (by dsimp only; rw [e0]; exact fun _ _ _ => rfl) (by dsimp only; rw [e0]; exact .nil) r0
      ⟨⟨by dsimp only; omega, by dsimp only; omega, by dsimp only; show _ = _ + p0.esc; omega, e5, by dsimp only; show _ = _ + p0.ll; omega, by dsimp only; show _ = _ + p0.sym; omega, e9, e10, Cz, fun i hi => by dsimp only; rw [z0, e17]; exact el_all (by decide) rfl hi⟩,
        e13, e14, e15, e16, e2, e6, e11, e12⟩
  simp only [headR, List.cons_append, List.nil_append, List.append_assoc]
  x1; x1; xj h
  · rw [(code_entryE rel f d).2]
    x1
    refine .ret ⟨fun _ _ _ => by dsimp only; rw [hm], Nat.zero_le _, .inr (by show W.lo + p0.len ≤ _; omega), .inr (.inl (by dsimp only; omega)), fun out h => .inl ?_⟩
    dsimp only
    rw [hm]
    exact ⟨rfl, st1, st2, st3, out, rfl, h⟩
  · have key := key (by omega)
    x1; x1; x1; x1
    rw [a0, a1, a2, f3]
    x1; rw [hm, st1]
    x1; rw [st2]
    refine Run.i ?_ ?_
    · zr_ok; nw; exact .inl (.inr (.inl ⟨by omega, by omega⟩))
    zr_next; nw; rw [l4]
    cases d <;> simp only [Bool.false_eq_true, ite_true, ite_false, List.cons_append, List.nil_append] <;> rne
    all_goals
      try (x1; rw [st3])
      iterate 10 x1
      refine key _ rfl f0 rfl rfl ?_ f2 ?_ g2 g3 g4 g5 g6 ?_ rfl ?_ rfl (fun h => by first | rfl | cases h) rfl
      all_goals first | omega | (dsimp only; omega) | (simp <;> omega)
end Minlz.Simd.AVX512
