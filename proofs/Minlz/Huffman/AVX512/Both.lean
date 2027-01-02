import Minlz.Huffman.AVX512.Masks
/-! The Huffman decoder with AVX-512: the step that copies, and a step that has one of two values for each bit. -/
namespace Minlz.Huffman.AVX512
open Minlz.Asm
open _root_.Minlz.AMD64 (el els el_els el_vec)
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {P : Prog} {ops : List Op} {n k : Nat} {m0 m : Nat → Byte} {Q : St → Prop} {o : Op}

/-! ### The copy -/
variable {a c z S : Nat} {f : Nat → Byte}
/-- The bytes `f` are copied from `S` up to `c`, and `cx` are left. -/
structure Copying (A : Adrs) (P : Prog) (n k : Nat) (m : Nat → Byte) (a S c z : Nat) (f : Nat → Byte) (s : St) : Prop where
  F : Fixed A P n k s
  dx : s.dx = a + c
  si : s.si = S + c
  cx : c + s.cx = z
  m : s.m = put m a c f
theorem copytail_ok (H : Source W m a S z f) (g : Goes W Q A P n k (put m a z f)) {s : St} (L : Copying A P n k m a S c z f s) (lt : s.cx < 64) : Run code W Q (code .copytail) s := by
  obtain ⟨F, dx, si, cx, hm⟩ := L
  have top := H.top
  uc; x1; xj h
  · exact g _ (fixed F) (by dsimp only; rw [hm, show c = z by omega])
  · z1; z1; z1
    rw [Nat.mod_eq_of_lt (show s.cx < 256 by omega), kset8]
    have lo : Low (BitVec.ofNat 64 (18446744073709551615 % 2 ^ s.cx)) s.cx := low_ok
    have O : Out W s.dx s.cx := H.out.sub (by omega) (by omega)
    zo fun i hi hb => .inr (.inr (H.ro _ 1 (by omega) (by have := of_decide_eq_true ((lo i hi).symm.trans hb); omega)))
    zo Out.low O lo
    refine .jmp (g _ (fixed F) ?_)
    dsimp only
    refine (putk_low (f := fun i => f (c + i)) lo (by omega) fun i hi => ?_).trans ?_
    · refine (el_els (by decide) (by decide) (by omega)).trans ((ite_eq_left ((lo i (by omega)).trans (decide_eq_true hi))).trans ?_)
      rw [hm, si]; exact H.at (by omega) (by omega)
    · rw [hm, dx, put_app fun _ _ => rfl, cx]
theorem Copying.load {s : St} (H : Source W m a S z f) (L : Copying A P n k m a S c z f s) {d i : Nat} (h : d + 64 ≤ s.cx) (hi : i < 64) : el 8 (vec 64 fun j => s.m (s.si + d + j)) i = f (c + d + i) := by
  have := L.cx
  rw [el_vec hi, ite_eq_left hi, L.m, L.si, show S + c + d + i = S + c + (d + i) by omega, Nat.add_assoc c]; exact H.at (by omega) (by omega)
theorem put_more {m' : Nat → Byte} {b w : Nat} {g : Nat → Byte} (e : m' = put m a c f) (hb : b = a + c) (h : ∀ x, x < w → g x = f (c + x)) : put m' b w g = put m a (c + w) f := by
  subst e hb; exact put_app h
theorem copy64_ok (H : Source W m a S z f) (g : Goes W Q A P n k (put m a z f)) : ∀ (r : Nat) {c : Nat} {s : St}, s.cx = r → Copying A P n k m a S c z f s → Run code W Q (code .copy64) s := by
  intro r
  induction r using Nat.strongRecOn with
  | _ r ih =>
  intro c s hr L
  have ⟨F, dx, si, cx, hm⟩ := L; have top := H.top
  uc; x1; xj h
  · exact copytail_ok H g ⟨fixed F, dx, si, cx, hm⟩ (by exact h)
  · zr (H.ro s.si 64 (by omega) (by omega))
    zo (H.out.wr (a := s.dx) (w := 64) (by omega) (by omega) (by decide))
    x1; x1; z1
    refine .jmp (ih (r - 64) (by omega) (c := c + 64) (by dsimp only; omega) ⟨fixed F, by dsimp only; omega, by dsimp only; omega, by dsimp only; omega, ?_⟩)
    exact put_more hm dx fun x hx => L.load H (d := 0) (by omega) hx
theorem copy256_ok (H : Source W m a S z f) (g : Goes W Q A P n k (put m a z f)) : ∀ (r : Nat) {c : Nat} {s : St}, s.cx = r → 256 ≤ r → Copying A P n k m a S c z f s → Run code W Q (code .copy256) s := by
  intro r
  induction r using Nat.strongRecOn with
  | _ r ih =>
  intro c s hr r4 L
  have ⟨F, dx, si, cx, hm⟩ := L; have top := H.top
  have next : ∀ u : St, Fixed A P n k u → u.dx = s.dx + 256 → u.si = s.si + 256 → u.cx = s.cx - 256 → u.m = put m a (c + 256) f → Copying A P n k m a S (c + 256) z f u := fun u F e1 e2 e3 e4 =>
    ⟨F, by rw [e1, dx, Nat.add_assoc], by rw [e2, si, Nat.add_assoc], by omega, e4⟩
  uc
  zr (H.ro s.si 64 (by omega) (by omega))
  zr (H.ro (s.si + 64) 64 (by omega) (by omega))
  zr (H.ro (s.si + 128) 64 (by omega) (by omega))
  zr (H.ro (s.si + 192) 64 (by omega) (by omega))
  zo (H.out.wr (a := s.dx) (w := 64) (by omega) (by omega) (by decide))
  zo (H.out.wr (a := s.dx + 64) (w := 64) (by omega) (by omega) (by decide))
  zo (H.out.wr (a := s.dx + 128) (w := 64) (by omega) (by omega) (by decide))
  zo (H.out.wr (a := s.dx + 192) (w := 64) (by omega) (by omega) (by decide))
  x1; x1; z1; x1
  have M := put_more (put_more (put_more (put_more hm dx (fun x hx => L.load H (d := 0) (by omega) hx)) (b := s.dx + 64) (by omega) (fun x hx => L.load H (d := 64) (by omega) hx))
    (b := s.dx + 128) (by omega) (fun x hx => L.load H (d := 128) (by omega) hx)) (b := s.dx + 192) (by omega) (fun x hx => L.load H (d := 192) (by omega) hx)
  have more : (256 ≤ r - 256 → ∀ u, Copying A P n k m a S (c + 256) z f u → u.cx = r - 256 → Run code W Q (code .copy256) u) := fun h u L e => ih (r - 256) (by omega) e h L
  generalize hc : c + 256 = c' at *
  xj h
  · exact more (by omega) _ (next _ (fixed F) rfl rfl rfl M) (by dsimp only; omega)
  · exact .jmp (copy64_ok H g _ rfl (next _ (fixed F) rfl rfl rfl M))
theorem copy_ok (E : Env W A P ops m0) (K : Kept W m0 m) (hk : k < ops.length) (R : Rec m0 (A.ops + 32 * k) o) (fits : o.Fits P) (kd : o.kind = 6)
    (g : Did W Q A P ops.length k m o) (b : Fails W Q A P ops.length k m0 o) {s : St} (B : Begun A P ops.length k m o s) : Run code W Q (code .copy) s := by
  obtain ⟨F, dx, cx, si, r9, r14, hm⟩ := B
  have lt := R.lt; have top := E.top; have bx := F.bx
  have fine : o.Fine P ↔ o.d = 8 ∧ o.bm + o.k ≤ P.blockLen := by
    unfold Op.Fine; rw [kd]; exact ⟨fun h => h.2, fun h => ⟨fits, h⟩⟩
  subst hm
  have d := E.fld K hk R.d (y := s.bx + 2) (by decide) (by omega)
  have out := E.out fits; have ot := E.outTop fits
  uc; xr d.1; rw [d.2]
  x1; xj h
  · exact b (by rw [fine]; omega) _ (fixed F) K
  · x1; x1; xj h2
    · exact b (by rw [fine]; omega) _ (fixed F) K
    · have H : Source W s.m (o.at A) (A.blk + o.bm) o.k (fun j => P.block (o.bm + j)) := ⟨out, ⟨ot, by omega⟩, fun x w h1 h2 => E.blk x w (by omega) (by omega), fun j hj => by
          rw [E.block, ← Nat.add_assoc]; exact E.byte K (E.blk (A.blk + o.bm + j) 1 (by omega) (by omega)) (j := 0) (by decide), by
        by_cases z : o.k = 0
        · exact .inl z
        · have := E.sep _ _ (E.blk (A.blk + o.bm) o.k (by omega) (by omega)) (by omega)
          rcases out with h | h <;> omega⟩
      have g := g (fine.mpr ⟨by omega, by omega⟩) (fun j => P.block (o.bm + j)) fun _ j _ => by simp only [Op.val, kd, Op.region]
      have cp : ∀ u : St, Fixed A P ops.length k u → u.dx = s.dx → u.si = s.si + s.r14 → u.cx = s.cx → u.m = s.m → Copying A P ops.length k s.m (o.at A) (A.blk + o.bm) 0 o.k (fun j => P.block (o.bm + j)) u :=
        fun u F e1 e2 e3 e4 => ⟨F, by omega, by omega, by omega, by rw [e4, put_nil]⟩
      x1; x1; xj h3
      · exact copy64_ok H g _ rfl (cp _ (fixed F) rfl rfl rfl rfl)
      · exact .jmp (copy256_ok H g _ rfl (by dsimp only; omega) (cp _ (fixed F) rfl rfl rfl rfl))

/-! ### One of two values -/
/-- The value `v` in all bytes, from a register. -/
theorem bcast_ok {v i : Nat} (hi : i < 64) : el 8 (AMD64.all (8 * 1) (BitVec.ofNat (8 * 1) v)) i = BitVec.ofNat 8 v := el_els (by decide) (by decide) hi
/-- The first `c` values are stored. -/
structure Two (A : Adrs) (P : Prog) (n k : Nat) (m : Nat → Byte) (o : Op) (c : Nat) (v : Nat → Byte) (s : St) : Prop where
  F : Fixed A P n k s
  dx : s.dx = o.at A + c
  si : s.si = A.blk + o.bm + c / 8
  cx : s.cx = o.k
  p : ∀ j, j < 64 → el 8 (s.zs.z 16) j = BitVec.ofNat 8 o.p
  q : ∀ j, j < 64 → el 8 (s.zs.z 17) j = BitVec.ofNat 8 o.q
  m : s.m = put m (o.at A) c v
variable {v : Nat → Byte}
/-- The values, by the bits in a mask. -/
theorem sel_ok (H : Both W A P ops m0 m o v) {p q : BitVec 512} (hp : ∀ j, j < 64 → el 8 p j = BitVec.ofNat 8 o.p) (hq : ∀ j, j < 64 → el 8 q j = BitVec.ofNat 8 o.q)
    {c n w : Nat} (B : Bits (o.region P) c n w) (n64 : n ≤ 64) {j : Nat} (hj : j < n) : el 8 (AMD64.pick 8 (BitVec.ofNat 64 w) q p) j = v (c + j) := by
  refine (el_els (by decide) (by decide) (by omega)).trans ?_
  rw [hp j (by omega), hq j (by omega), H.v, ← B j hj]
  by_cases b : w / 2 ^ j % 2 = 1
  · rw [ite_eq_left b, ite_eq_left (mask_bit.mpr ⟨by omega, b⟩)]
  · rw [ite_eq_right b, ite_eq_right fun x => b (mask_bit.mp x).2]
theorem cctail_ok (H : Both W A P ops m0 m o v) (g : Goes W Q A P ops.length k (put m (o.at A) o.k v)) {s : St} (L : Two A P ops.length k m o (o.k / 64 * 64) v s) : Run code W Q (code .cctail) s := by
  obtain ⟨F, dx, si, cx, hp, hq, hm⟩ := L
  have out := H.E.out H.fits; have top := H.E.outTop H.fits; have K' : Kept W m0 s.m := by rw [hm]; exact out.kept H.K (by omega)
  uc; x1; xj h
  · exact g _ (fixed F) (by dsimp only; rw [hm, show o.k / 64 * 64 = o.k by omega])
  · refine rest_ok H.E (c := o.k / 64 * 64) (n := o.k) (c' := [.i (.avx (.reg .blendb 0 16 17 1)), .i (.avx (.stk ⟨.dx, none, 0, 0, .x1⟩ 3 0)), .jmp .advance]) (by exact K') H.M (by exact si) (by omega)
      (by dsimp only; omega) (by dsimp only; omega) fun a b zs z cf l lt B k1 lo hz _ => ?_
    dsimp only at B lo ⊢
    have O : Out W s.dx (s.cx % 64) := out.sub (by omega) (by omega)
    z1; zo Out.low O lo
    refine .jmp (g _ (fixed F) ?_)
    refine (putk_low (f := fun i => v (o.k / 64 * 64 + i)) lo (by omega) fun i hi => ?_).trans ?_
    · refine Eq.trans ?_ (sel_ok H hp hq B (by omega) hi)
      rw [← k1, ← hz 16 (by decide), ← hz 17 (by decide)]; rfl
    · rw [hm, dx, put_app fun _ _ => rfl, show o.k / 64 * 64 + s.cx % 64 = o.k by omega]
theorem ccloop_ok (H : Both W A P ops m0 m o v) (g : Goes W Q A P ops.length k (put m (o.at A) o.k v)) : ∀ (r : Nat) {c : Nat} {s : St}, s.r9 = r → 0 < r → c + 64 * r = o.k / 64 * 64 → Two A P ops.length k m o c v s →
    Run code W Q (code .ccloop) s := by
  intro r
  induction r with
  | zero => intro c s _ h; exact absurd h (Nat.lt_irrefl 0)
  | succ r ih =>
  intro c s hr _ hc L
  have ⟨F, dx, si, cx, hp, hq, hm⟩ := L
  have out := H.E.out H.fits; have top := H.E.outTop H.fits; have K' : Kept W m0 s.m := by rw [hm]; exact out.kept H.K (by omega)
  have mt := H.M.top; have lt := H.lt
  have b : Bits (o.region P) c 64 (le s.m s.si 8) := bits_le (n := 8) (by omega) fun i hi => by rw [si, Nat.add_assoc]; exact H.M.byte H.E K' (by omega)
  uc; zr (H.M.ro s.si 8 (by omega) (by omega))
  z1
  zo (out.wr (a := s.dx) (w := 64) (by omega) (by omega) (by decide))
  x1; x1; x1
  have M := put_more hm dx (g := el 8 (AMD64.pick 8 (BitVec.ofNat 64 (le s.m s.si 8)) (s.zs.z 17) (s.zs.z 16))) fun x hx => sel_ok H hp hq b (Nat.le_refl _) hx
  xj h
  · exact ih (c := c + 64) (by dsimp only; omega) (by omega) (by omega) ⟨fixed F, by dsimp only; omega, by dsimp only; omega, cx, hp, hq, M⟩
  · refine .jmp (cctail_ok H g ?_)
    rw [show o.k / 64 * 64 = c + 64 by omega]; exact ⟨fixed F, by dsimp only; omega, by dsimp only; omega, cx, hp, hq, M⟩
theorem cc_ok (E : Env W A P ops m0) (K : Kept W m0 m) (hk : k < ops.length) (R : Rec m0 (A.ops + 32 * k) o) (fits : o.Fits P) (kd : o.kind = 2)
    (g : Did W Q A P ops.length k m o) (b : Fails W Q A P ops.length k m0 o) {s : St} (B : Begun A P ops.length k m o s) : Run code W Q (code .cc) s := by
  obtain ⟨F, dx, cx, si, r9, r14, hm⟩ := B
  have lt := R.lt; have top := E.top; have bx := F.bx
  have fine : o.Fine P ↔ o.bm + (o.k + 7) / 8 ≤ P.blockLen := by
    unfold Op.Fine; rw [kd]; exact ⟨fun h => h.2, fun h => ⟨fits, h⟩⟩
  subst hm
  have d1 := E.fld K hk R.p (y := s.bx + 3) (by decide) (by omega); have d2 := E.fld K hk R.q (y := s.bx + 4) (by decide) (by omega)
  uc; x1; z1; x1; x1; xj h
  · exact b (by rw [fine]; omega) _ (fixed F) K
  · have M := Env.map E (o := o) (by omega)
    have H : Both W A P ops m0 s.m o (o.val P (inner A s.m)) := ⟨E, K, fits, M, fun j => by simp only [Op.val, kd]; split <;> rfl, lt.2.2.2.2.2.1⟩
    have g := g (fine.mpr (by omega)) _ fun _ _ _ => rfl
    x1; xr d1.1; rw [d1.2]; z1; xr d2.1; rw [d2.2]; z1; x1; z1
    have t0 : ∀ u : St, Fixed A P ops.length k u → u.dx = s.dx → u.si = s.si + s.r14 → u.cx = s.cx → (∀ j, j < 64 → el 8 (u.zs.z 16) j = BitVec.ofNat 8 o.p) → (∀ j, j < 64 → el 8 (u.zs.z 17) j = BitVec.ofNat 8 o.q) →
        u.m = s.m → Two A P ops.length k s.m o 0 (o.val P (inner A s.m)) u := fun u F e1 e2 e3 p q e5 => ⟨F, by omega, by omega, by omega, p, q, by rw [e5, put_nil]⟩
    xj h2
    · refine cctail_ok H g ?_
      rw [show o.k / 64 * 64 = 0 by omega]; exact t0 _ (fixed F) rfl rfl rfl (fun _ h => bcast_ok h) (fun _ h => bcast_ok h) rfl
    · exact .jmp (ccloop_ok H g _ rfl (by dsimp only; omega) (by dsimp only; omega) (t0 _ (fixed F) rfl rfl rfl (fun _ h => bcast_ok h) (fun _ h => bcast_ok h) rfl))
end Minlz.Huffman.AVX512
