import Minlz.Huffman.AMD64.Step
import Minlz.Huffman.Merging
/-! The Huffman decoder on amd64: the last bits of a map, and a step that has one of two values for each bit. -/
namespace Minlz.Huffman.AMD64
open Minlz.Asm
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {P : Prog} {ops : List Op} {k : Nat} {m0 m : Nat → Byte} {Q : St → Prop} {o : Op}

/-! ### The last bits -/
/-- The last bits, fewer than 16: the code loads one byte or two of them, at `lb` or by way of `l2`. -/
structure Tail (l l2 lb ld : Lab) : Prop where
  a : code l = [.i (.lows .d .cx .cx 4), .jcc .e ld, .i (.cmp .d .cx (.i 8)), .jcc .a l2, .i (.ld 1 .ax ⟨.si, none, 0, 0, .x1⟩), .jmp lb]
  b : code l2 = [.i (.ld 2 .ax ⟨.si, none, 0, 0, .x1⟩), .jmp lb]
theorem tail_ok {l l2 lb ld : Lab} (C : Tail l l2 lb ld) (E : Env W A P ops m0) {s : St} {S n c : Nat} {f : Nat → Byte} (K : Kept W m0 s.m) (M : Map W S n m0 f) (si : s.si = S + c / 8) (c16 : c = n / 16 * 16)
    (cx : s.cx = n) (g0 : n % 16 = 0 → ∀ z cf lf, Run code W Q (code ld) { s with cx := n % 16, zf := z, cf := cf, lf := lf })
    (g : ∀ a z cf lf, 0 < n % 16 → a < 65536 → Bits f c (n % 16) a → Run code W Q (code lb) { s with cx := n % 16, ax := a, zf := z, cf := cf, lf := lf }) : Run code W Q (code l) s := by
  subst cx; have mt := M.top
  have by' : ∀ i, i < (s.cx + 7) / 8 - c / 8 → s.m (s.si + i) = f (c / 8 + i) := fun i hi => by rw [si, Nat.add_assoc]; exact M.byte E K (by omega)
  rw [C.a]; x1; xj h
  · exact g0 h _ _ _
  · x1; xj h2
    · rw [C.b]
      xr (M.ro s.si 2 (by omega) (by omega))
      have lt : le s.m s.si 2 < 65536 := le_lt s.m s.si 2
      exact .jmp (g _ _ _ _ (by omega) lt fun j hj => bits_le (n := 2) (by omega) (fun i hi => by' i (by omega)) j (by omega))
    · xr (M.ro s.si 1 (by omega) (by omega))
      have lt : le s.m s.si 1 < 256 := le_lt s.m s.si 1
      exact .jmp (g _ _ _ _ (by omega) (by omega) fun j hj => bits_le (n := 1) (by omega) (fun i hi => by' i (by omega)) j (by omega))

/-! ### One of two values -/
def selI (z : Nat) : List (Ln Lab) := [.i (.avx2 (.bin .shuf z .x0 .x0 .x3)), .i (.avx2 (.bin .and z .x0 .x0 .x4)), .i (.avx2 (.bin .eq z .x0 .x0 .x4)), .i (.avx2 (.blend z .x0 .x0 .x1 .x2))]
/-- What the registers have that do not change. -/
structure Sel (o : Op) (s : St) : Prop where
  x1 : ∀ j, s.x1 j = BitVec.ofNat 8 o.p
  x2 : ∀ j, s.x2 j = BitVec.ofNat 8 o.q
  x3 : ∀ j, j < 32 → s.x3 j = BitVec.ofNat 8 (j / 8)
  x4 : ∀ j, j < 32 → s.x4 j = BitVec.ofNat 8 (2 ^ (j % 8))
theorem and_bit (b : Byte) {i : Nat} (h : i < 8) : b &&& BitVec.ofNat 8 (2 ^ i) = BitVec.ofNat 8 (2 ^ i) ↔ b.toNat / 2 ^ i % 2 = 1 := by
  have : ∀ b : BitVec 8, ∀ i < 8, (b &&& BitVec.ofNat 8 (2 ^ i) = BitVec.ofNat 8 (2 ^ i) ↔ b.toNat / 2 ^ i % 2 = 1) := by decide +kernel
  exact this b i h
theorem sel_ok {z : Nat} (hz : z ≤ 32) {s : St} (R : Sel o s) {w : Nat} (h : ∀ j, j < z → s.x0 (j / 16 * 16 + j / 8) = byteOf w (j / 8)) {c' : List (Ln Lab)}
    (g : ∀ X, (∀ j, j < z → X j = if w / 2 ^ j % 2 = 1 then BitVec.ofNat 8 o.q else BitVec.ofNat 8 o.p) → Run code W Q c' { s with x0 := X }) : Run code W Q (selI z ++ c') s := by
  unfold selI; simp only [List.cons_append, List.nil_append]
  iterate 4 y1
  refine g _ fun j hj => ?_
  have e1 : Yf.op s.x0 s.x3 .shuf j = byteOf w (j / 8) := by
    rw [shuf_at (R.x3 j (by omega)) (by omega), ite_eq_left (by omega), Nat.mod_eq_of_lt (by omega)]; exact h j hj
  have e2 : (byteOf w (j / 8) &&& s.x4 j = s.x4 j) ↔ w / 2 ^ j % 2 = 1 := by
    rw [R.x4 j (by omega), and_bit _ (by omega), byteOf_bit (by omega), show 8 * (j / 8) + j % 8 = j by omega]
  simp only [hj, ite_true]
  simp only [Yf.op, hj, ite_true] at e1 ⊢
  rw [e1, R.x1, R.x2]
  by_cases c : w / 2 ^ j % 2 = 1
  · rw [ite_eq_left (e2.mpr c), ite_eq_left c]; rfl
  · rw [ite_eq_right fun x => c (e2.mp x), ite_eq_right c]; rfl

/-- The first `c` values are stored. -/
structure Two (W : World) (A : Adrs) (P : Prog) (n k : Nat) (m : Nat → Byte) (o : Op) (c : Nat) (v : Nat → Byte) (s : St) : Prop where
  F : Fixed W A P n k s
  dx : s.dx = o.at A + c
  si : s.si = A.blk + o.bm + c / 8
  cx : s.cx = o.k
  R : Sel o s
  m : s.m = put m (o.at A) c v
/-- What a step with two values reads and writes. -/
structure Both (W : World) (A : Adrs) (P : Prog) (ops : List Op) (m0 m : Nat → Byte) (o : Op) (v : Nat → Byte) : Prop where
  E : Env W A P ops m0
  T : Tab W m0
  K : Kept W m0 m
  fits : o.Fits P
  M : Map W (A.blk + o.bm) o.k m0 (o.region P)
  v : ∀ j, v j = if bit (o.region P) j = 1 then BitVec.ofNat 8 o.q else BitVec.ofNat 8 o.p
  lt : o.k < 4294967296
variable {v : Nat → Byte}
theorem cctail_ok (H : Both W A P ops m0 m o v) (g : Goes W Q A P ops.length k (put m (o.at A) o.k v)) {s : St} (L : Two W A P ops.length k m o (o.k / 16 * 16) v s) : Run code W Q (code .cctail) s := by
  obtain ⟨F, dx, si, cx, R, hm⟩ := L
  have out := H.E.out H.fits; have top := H.E.outTop H.fits; have K' : Kept W m0 s.m := by rw [hm]; exact out.kept H.K (by omega)
  refine tail_ok (l2 := .cctwo) (lb := .ccbits) (ld := .advance) ⟨rfl, rfl⟩ H.E K' H.M si rfl cx (fun h z cf lf => g _ (fixed F) ?_) fun a z cf lf h0 ha hb => ?_
  · dsimp only; rw [hm, show o.k / 16 * 16 = o.k by omega]
  · uc; y1
    rw [Nat.mod_eq_of_lt (show o.k % 16 < 256 by omega)]
    have hb := hb.low; have ha : a % 2 ^ (o.k % 16) < 65536 := Nat.lt_of_le_of_lt (Nat.mod_le ..) ha
    generalize a % 2 ^ (o.k % 16) = w at *
    x1
    refine sel_ok (o := o) (z := 16) (by decide) (w := w) (c' := stI .cx .x0 .x5 .ccst3lt8 .ccst3done) ?_ (fun j hj => ?_) fun X hX => ?_
    · exact ⟨R.x1, R.x2, R.x3, R.x4⟩
    · dsimp only; rw [show j / 16 * 16 + j / 8 = j / 8 by omega, ite_eq_left (by omega)]
    refine store_ok (q := .r10) (l4 := .ccst3lt4) (l2 := .ccst3lt2) H.E H.T ⟨rfl, rfl, rfl⟩ (.inl ⟨rfl, rfl, .inl ⟨rfl, .inr rfl⟩⟩) (by exact K') (by exact F.r8) ?_ (by dsimp only; omega) (by dsimp only [St.get]; omega) fun a2 b2 Y2 z2 c2 l2 m' hm' => ?_
    · exact out.sub (by dsimp only; omega) (by dsimp only [St.get]; omega)
    · dsimp only [St.set, St.get, St.getx] at hm'
      refine .jmp (g _ (fixed F) ?_)
      dsimp only [St.set, St.setx]
      rw [hm', hm, dx, put_app fun x hx => ?_, show o.k / 16 * 16 + o.k % 16 = o.k by omega]
      rw [hX x (by omega), hb x hx, H.v]
theorem cc16_ok (H : Both W A P ops m0 m o v) (g : Goes W Q A P ops.length k (put m (o.at A) o.k v)) {s : St} (L : Two W A P ops.length k m o (o.k / 32 * 32) v s) : Run code W Q (code .cc16) s := by
  have ⟨F, dx, si, cx, R, hm⟩ := L
  have out := H.E.out H.fits; have top := H.E.outTop H.fits; have K' : Kept W m0 s.m := by rw [hm]; exact out.kept H.K (by omega)
  have mt := H.M.top
  uc; y1; xj h
  · refine cctail_ok H g ⟨fixed F, by dsimp only; omega, by dsimp only; omega, cx, ⟨R.x1, R.x2, R.x3, R.x4⟩, ?_⟩
    dsimp only; rw [hm]; congr 1; omega
  · have b : Bits (o.region P) (o.k / 32 * 32) 16 (le s.m s.si 2) := bits_le (n := 2) (by omega) fun i hi => by rw [si, Nat.add_assoc]; exact H.M.byte H.E K' (by omega)
    xr (H.M.ro s.si 2 (by omega) (by omega))
    x1
    refine sel_ok (o := o) (z := 16) (by decide) (w := le s.m s.si 2) (c' := [.i (.avx2 (.sto 16 ⟨.dx, none, 0, 0, .x1⟩ .x0)), .i (.add .q .si .si (.i 2)), .i (.add .q .dx .dx (.i 16)), .jmp .cctail])
      ?_ (fun j hj => ?_) fun X hX => ?_
    · exact ⟨R.x1, R.x2, R.x3, R.x4⟩
    · dsimp only; rw [show j / 16 * 16 + j / 8 = j / 8 by omega, ite_eq_left (by omega)]
    yo (out.wr (a := s.dx) (w := 16) (by omega) (by omega) (by decide))
    x1; x1
    refine .jmp (cctail_ok H g ⟨fixed F, by dsimp only; omega, by dsimp only; omega, cx, ⟨R.x1, R.x2, R.x3, R.x4⟩, ?_⟩)
    dsimp only
    rw [hm, dx, put_app fun x hx => ?_, show o.k / 32 * 32 + 16 = o.k / 16 * 16 by omega]
    rw [hX x hx, b x hx, H.v]
theorem ccloop_ok (H : Both W A P ops m0 m o v) (g : Goes W Q A P ops.length k (put m (o.at A) o.k v)) : ∀ (r : Nat) {c : Nat} {s : St}, s.r9 = r → 0 < r → c + 32 * r = o.k / 32 * 32 → Two W A P ops.length k m o c v s →
    Run code W Q (code .ccloop) s := by
  intro r
  induction r with
  | zero => intro c s _ h; exact absurd h (Nat.lt_irrefl 0)
  | succ r ih =>
  intro c s hr _ hc L
  have ⟨F, dx, si, cx, R, hm⟩ := L
  have out := H.E.out H.fits; have top := H.E.outTop H.fits; have K' : Kept W m0 s.m := by rw [hm]; exact out.kept H.K (by omega)
  have mt := H.M.top; have lt := H.lt
  have by' : ∀ i, i < 4 → s.m (s.si + i) = o.region P (c / 8 + i) := fun i hi => by rw [si, Nat.add_assoc]; exact H.M.byte H.E K' (by omega)
  have b : Bits (o.region P) c 32 (le s.m s.si 4) := bits_le (n := 4) (by omega) by'
  uc; yr (H.M.ro s.si 4 (by omega) (by omega))
  refine sel_ok (o := o) (z := 32) (by decide) (w := le s.m s.si 4) (c' := [.i (.sty ⟨.dx, none, 0, 0, .x1⟩ .x0), .i (.add .q .si .si (.i 4)), .i (.add .q .dx .dx (.i 32)), .i (.dec .q .r9), .jcc .ne .ccloop, .jmp .cc16])
    ?_ (fun j hj => ?_) fun X hX => ?_
  · exact ⟨R.x1, R.x2, R.x3, R.x4⟩
  · dsimp only; rw [byte_le _ _ (show j / 8 < 4 by omega)]; exact congrArg _ (by omega)
  yo (out.wr (a := s.dx) (w := 32) (by omega) (by omega) (by decide))
  x1; x1; x1
  have T' : ∀ u : St, Fixed W A P ops.length k u → u.dx = s.dx + 32 → u.si = s.si + 4 → u.cx = s.cx → u.x1 = s.x1 → u.x2 = s.x2 → u.x3 = s.x3 → u.x4 = s.x4 → u.m = put s.m s.dx 32 X → Two W A P ops.length k m o (c + 32) v u := fun u F e1 e2 e3 e4 e5 e6 e7 e8 => by
    refine ⟨F, by omega, by omega, by omega, ⟨by rw [e4]; exact R.x1, by rw [e5]; exact R.x2, by rw [e6]; exact R.x3, by rw [e7]; exact R.x4⟩, ?_⟩
    rw [e8, hm, dx, put_app fun x hx => ?_]
    rw [hX x hx, b x hx, H.v]
  xj h
  · exact ih (c := c + 32) (by dsimp only; omega) (by omega) (by omega) (T' _ (fixed F) rfl rfl rfl rfl rfl rfl rfl rfl)
  · refine .jmp (cc16_ok H g ?_)
    rw [show o.k / 32 * 32 = c + 32 by omega]; exact T' _ (fixed F) rfl rfl rfl rfl rfl rfl rfl rfl
theorem decTab_cc {i : Nat} (h : i < 32) : decTab (8192 + i) = BitVec.ofNat 8 (i / 8) ∧ decTab (8224 + i) = BitVec.ofNat 8 (2 ^ (i % 8)) := by
  unfold decTab
  rw [ite_eq_right (by omega), ite_eq_right (by omega), ite_eq_left (by omega), ite_eq_right (by omega), ite_eq_right (by omega), ite_eq_right (by omega), ite_eq_left (by omega)]
  exact ⟨congrArg (fun x => BitVec.ofNat 8 (x / 8)) (by omega), congrArg (fun x => BitVec.ofNat 8 (2 ^ x)) (by omega)⟩
/-- The step with two values. -/
theorem cc_ok (E : Env W A P ops m0) (T : Tab W m0) (K : Kept W m0 m) (hk : k < ops.length) (R : Rec m0 (A.ops + 32 * k) o) (fits : o.Fits P) (kd : o.kind = 2)
    (g : Did W Q A P ops.length k m o) (b : Fails W Q A P ops.length k m0 o) {s : St} (B : Begun W A P ops.length k m o s) : Run code W Q (code .cc) s := by
  obtain ⟨F, dx, cx, si, r9, r14, hm⟩ := B
  have lt := R.lt; have top := E.top; have bx := F.bx; have r8 := F.r8; have tt := T.top E
  have fine : o.Fine P ↔ o.bm + (o.k + 7) / 8 ≤ P.blockLen := by
    unfold Op.Fine; rw [kd]; exact ⟨fun h => h.2, fun h => ⟨fits, h⟩⟩
  subst hm
  have d1 := E.fld K hk R.p (y := s.bx + 3) (by decide) (by omega); have d2 := E.fld K hk R.q (y := s.bx + 4) (by decide) (by omega)
  uc; x1; y1; x1; x1; xj h
  · exact b (by rw [fine]; omega) _ (fixed F) K
  · have M := Env.map E (o := o) (by omega)
    have H : Both W A P ops m0 s.m o (o.val P (inner A s.m)) := ⟨E, T, K, fits, M, fun j => by simp only [Op.val, kd]; split <;> rfl, lt.2.2.2.2.2.1⟩
    have g := g (fine.mpr (by omega)) _ fun _ _ _ => rfl
    x1; xr d1.1; rw [d1.2]; x1; x1; xr d2.1; rw [d2.2]; x1; x1
    yr (T.rd 8192 (by omega) (by decide))
    yr (T.rd 8224 (by omega) (by decide))
    x1; y1
    have t0 : ∀ u : St, Fixed W A P ops.length k u → u.dx = s.dx → u.si = s.si + s.r14 → u.cx = s.cx → (∀ j, u.x1 j = byteOf o.p 0) → (∀ j, u.x2 j = byteOf o.q 0) → (∀ j, u.x3 j = s.m (s.r8 + 8192 + j)) →
        (∀ j, u.x4 j = s.m (s.r8 + 8224 + j)) → u.m = s.m → Two W A P ops.length k s.m o 0 (o.val P (inner A s.m)) u :=
      fun u F e1 e2 e3 x1 x2 x3 x4 e5 => ⟨F, by omega, by omega, by omega, ⟨fun j => by rw [x1]; simp [byteOf], fun j => by rw [x2]; simp [byteOf],
        fun j hj => by rw [x3]; exact (T.at E K 8192 (by omega) (by omega)).trans (decTab_cc hj).1, fun j hj => by rw [x4]; exact (T.at E K 8224 (by omega) (by omega)).trans (decTab_cc hj).2⟩, by rw [e5, put_nil]⟩
    xj h2
    · refine cc16_ok H g ?_
      rw [show o.k / 32 * 32 = 0 by omega]; exact t0 _ (fixed F) rfl rfl rfl (fun _ => rfl) (fun _ => rfl) (fun _ => rfl) (fun _ => rfl) rfl
    · exact .jmp (ccloop_ok H g _ rfl (by dsimp only; omega) (by dsimp only; omega) (t0 _ (fixed F) rfl rfl rfl (fun _ => rfl) (fun _ => rfl) (fun _ => rfl) (fun _ => rfl) rfl))
end Minlz.Huffman.AMD64
