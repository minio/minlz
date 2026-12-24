import Minlz.Huffman.AVX512.Split
/-! The Huffman encoder with AVX-512: `partNoneAsm`, which writes only the bitmap of an inner node. -/
namespace Minlz.Huffman.AVX512.PartNone
open Minlz.Asm
open _root_.Minlz.AMD64 (el els)
set_option linter.unusedSimpArgs false
variable {W : World} {Q : St → Prop} {m0 : Nat → Byte} {R B n nb thr c : Nat}

/-- What it knows after `c` ranks. `dx` is 64 less than what is left, and goes around below 0. -/
structure Upto (m0 : Nat → Byte) (R B n thr c : Nat) (s : St) : Prop where
  ax : s.ax = R + c
  cx : s.cx = B + c / 8
  bx : s.bx = ones (marks thr (rk m0 R n)) c
  dx : (s.dx + 64) % 18446744073709551616 = n - c ∧ s.dx < 18446744073709551616
  t : Thr thr s
  c64 : c % 64 = 0 ∧ c ≤ n
  mem : Sofar (rk m0 R n) thr R B n none false c s.m
theorem done_ok {s : St} (bx : s.bx = ones (marks thr (rk m0 R n)) n) (h : Sofar (rk m0 R n) thr R B n none false n s.m) : Run code W (fun t => Parted R B n thr none false m0 t.m t.rt) (code .done) s := by
  uc; exact .i trivial (.i trivial (.ret (h.done bx)))
theorem tail_ok (I : In W R B n nb thr) (P : Room R B n (n + 63) nb none) {s : St} (U : Upto m0 R B n thr c s) (hc : n < c + 64) : Run code W (fun t => Parted R B n thr none false m0 t.m t.rt) (code .tail) s := by
  obtain ⟨ax, cx, bx, dx, t, c64, mem⟩ := U
  have top := I.top; have nb' := P.nb
  uc; z1; rw [dx.1]; xj h
  · obtain rfl : c = n := by omega
    exact done_ok bx mem
  · obtain ⟨z, hz⟩ : ∃ z, n - c = z := ⟨_, rfl⟩
    rw [hz]
    z1; z1; z1
    rw [Nat.mod_eq_of_lt (show z < 256 by omega), kset8]
    have lo : Low (BitVec.ofNat 64 (18446744073709551615 % 2 ^ z)) z := low_ok
    zo fun i hi hb => I.rd _ 1 (by omega) (by have := of_decide_eq_true ((lo i hi).symm.trans hb); omega)
    z1; zv; rw [cmp_num (r := rk m0 R n) (c := c) t (fun j hj => last_at mem.src (by omega) lo ax hj) fun j hj h => low_zero (by omega) lo hj h]
    zo I.wr _ 8 (by omega) (by omega) (by decide)
    z1; z1; zv; rw [group_num, ones_pop (Nat.le_refl _)]
    have o := group_last (m0 := m0) (R := R) (thr := thr) (show c + z = n by omega) (by omega)
    have ol := ones_le (f := marks thr (rk m0 R n)) (n := n)
    x1
    refine .jmp (done_ok (by dsimp only; omega) ?_)
    have M := mem.more (f := fun _ => 0) (g := fun _ => 0) (z := z) P c64.1 (by omega) (fun h => absurd rfl h) fun h => by cases h
    rw [show c + z = n by omega] at M
    dsimp only; rw [cx]; exact M
theorem loop_ok (I : In W R B n nb thr) (P : Room R B n (n + 63) nb none) : ∀ (r : Nat) {c : Nat} {s : St}, n - c = r → Upto m0 R B n thr c s → c + 64 ≤ n → Run code W (fun t => Parted R B n thr none false m0 t.m t.rt) (code .loop) s := by
  intro r
  induction r using Nat.strongRecOn with
  | _ r ih =>
  intro c s hr U hc
  obtain ⟨ax, cx, bx, dx, t, c64, mem⟩ := U
  have top := I.top; have nb' := P.nb
  uc; zo I.rd _ 64 (by omega) (by omega)
  z1; zv; rw [cmp_num (r := rk m0 R n) (c := c) t (fun j hj => load_at mem.src hc ax hj) fun j hj h => all_at hj h]
  zo I.wr _ 8 (by omega) (by omega) (by decide)
  z1; z1; zv; rw [group_num, ones_pop (Nat.le_refl _)]
  have o := group_ones (F := rk m0 R n) (thr := thr) (c := c)
  have ol := ones_le (f := marks thr (rk m0 R n)) (n := c + 64)
  have M := mem.more (f := fun _ => 0) (g := fun _ => 0) (z := 64) P c64.1 (by omega) (fun h => absurd rfl h) fun h => by cases h
  x1; x1; x1; z1
  have U : ∀ u : St, u.ax = s.ax + 64 → u.cx = s.cx + 8 → u.bx = s.bx + pop 64 (group thr (rk m0 R n) c 64) → u.dx = (((s.dx : Int) - 64) % 18446744073709551616).toNat → u.zs.z 0 = s.zs.z 0 →
      u.m = put s.m s.cx 8 (byteOf (group thr (rk m0 R n) c 64)) → Upto m0 R B n thr (c + 64) u := fun u h1 h2 h3 h4 h5 h6 =>
    ⟨by omega, by omega, by omega, by omega, fun j hj => by rw [h5]; exact t j hj, by omega, by rw [h6, cx]; exact M⟩
  xj h
  · exact ih (n - (c + 64)) (by omega) (c := c + 64) rfl (U _ rfl rfl rfl rfl rfl rfl) (by omega)
  · exact .jmp (tail_ok I P (c := c + 64) (U _ rfl rfl rfl rfl rfl rfl) (by omega))
/-- **It writes the bitmap, and its result is how many ones that has.** -/
theorem none_ok (I : In W R B n nb thr) (P : Room R B n (n + 63) nb none) (arg : W.args 0 = R ∧ W.args 1 = B ∧ W.args 2 = n ∧ W.args 3 % 256 = thr) {s : St} (hs : s.m = m0) :
    Run code W (fun t => Parted R B n thr none false m0 t.m t.rt) (code .entry) s := by
  obtain ⟨a0, a1, a2, a3⟩ := arg
  have top := I.top; have nb' := P.nb
  uc
  iterate 7 refine .i trivial ?_
  dsimp only [next, Z.next, Y.next, St.set, St.get, St.setz, St.src, St.fl, World.arg]
  simp only [a0, a1, a2]
  have U : ∀ u : St, u.ax = R → u.cx = B → u.bx = 0 → u.dx = (((n : Int) - 64) % 18446744073709551616).toNat → Thr thr u → u.m = m0 → Upto m0 R B n thr 0 u := fun u h1 h2 h3 h4 h5 h6 =>
    ⟨h1, h2, h3, by omega, h5, ⟨rfl, Nat.zero_le _⟩, by rw [h6]; exact .start⟩
  have t : ∀ u : St, u.zs = s.zs.setz 0 (AMD64.all (8 * 1) (BitVec.ofNat (8 * 1) (W.args 3 / 256 ^ 0 % 256))) → Thr thr u := fun u h j hj => by rw [h]; exact thr_all a3 hj
  xj c
  · exact tail_ok I P (c := 0) (U _ rfl rfl rfl rfl (t _ rfl) hs) (by omega)
  · exact .jmp (loop_ok I P _ (c := 0) rfl (U _ rfl rfl rfl rfl (t _ rfl) hs) (by omega))
end Minlz.Huffman.AVX512.PartNone
