import Minlz.Huffman.AVX512.Split
/-! The Huffman encoder with AVX-512: `partRightAsm`, which writes the bitmap of an inner node and its larger ranks. -/
namespace Minlz.Huffman.AVX512.PartRight
open Minlz.Asm
open _root_.Minlz.AMD64 (el els)
set_option linter.unusedSimpArgs false
variable {W : World} {Q : St → Prop} {m0 : Nat → Byte} {R B A n nb nr thr c : Nat}

/-- What it knows after `c` ranks. `bx` is 64 less than what is left, and goes around below 0. -/
structure Upto (m0 : Nat → Byte) (R B A n thr c : Nat) (s : St) : Prop where
  ax : s.ax = R + c
  cx : s.cx = A
  dx : s.dx = B + c / 8
  si : s.si = ones (marks thr (rk m0 R n)) c
  bx : (s.bx + 64) % 18446744073709551616 = n - c ∧ s.bx < 18446744073709551616
  t : Thr thr s
  c64 : c % 64 = 0 ∧ c ≤ n
  mem : Sofar (rk m0 R n) thr R B n (some A) false c s.m
theorem done_ok {s : St} (si : s.si = ones (marks thr (rk m0 R n)) n) (h : Sofar (rk m0 R n) thr R B n (some A) false n s.m) : Run code W (fun t => Parted R B n thr (some A) false m0 t.m t.rt) (code .done) s := by
  uc; exact .i trivial (.i trivial (.ret (h.done si)))
theorem tail_ok (I : In W R B n nb thr) (O : Out W A nr) (top' : A + nr < 281474976710656) (P : Room R B n nr nb (some A)) {s : St} (U : Upto m0 R B A n thr c s) (hc : n < c + 64) : Run code W (fun t => Parted R B n thr (some A) false m0 t.m t.rt) (code .tail) s := by
  obtain ⟨ax, cx, dx, si, bx, t, c64, mem⟩ := U
  have top := I.top; have nb' := P.nb; have nr' := P.nr
  have oc := ones_le (f := marks thr (rk m0 R n)) (n := c)
  uc; z1; rw [bx.1]; xj h
  · obtain rfl : c = n := by omega
    exact done_ok si mem
  · obtain ⟨z, hz⟩ : ∃ z, n - c = z := ⟨_, rfl⟩
    rw [hz]
    z1; z1; z1
    rw [Nat.mod_eq_of_lt (show z < 256 by omega), kset8]
    have lo : Low (BitVec.ofNat 64 (18446744073709551615 % 2 ^ z)) z := low_ok
    zo fun i hi hb => I.rd _ 1 (by omega) (by have := of_decide_eq_true ((lo i hi).symm.trans hb); omega)
    have hx := fun j (hj : j < 64) => last_at mem.src (by omega) lo ax hj
    z1; zv; rw [cmp_num (r := rk m0 R n) (c := c) t hx fun j hj h => low_zero (by omega) lo hj h]
    zo I.wr _ 8 (by omega) (by omega) (by decide)
    z1; z1; zv; rw [group_num, ones_pop (Nat.le_refl _)]
    z1
    zo O.wr (w := 64) (by omega) (by omega) (by decide)
    have o := group_last (m0 := m0) (R := R) (thr := thr) (show c + z = n by omega) (by omega)
    have ol := ones_le (f := marks thr (rk m0 R n)) (n := n)
    x1
    refine .jmp (done_ok (by dsimp only; omega) ?_)
    dsimp only; zv; rw [cx, dx, si]
    exact (mem.more (z := z) (g := fun _ => 0) P c64.1 (by omega) (fun _ _ ht b => right_at rfl hx ht b) fun h => by cases h).to (by omega)
theorem loop_ok (I : In W R B n nb thr) (O : Out W A nr) (top' : A + nr < 281474976710656) (P : Room R B n nr nb (some A)) : ∀ (r : Nat) {c : Nat} {s : St}, n - c = r → Upto m0 R B A n thr c s → c + 64 ≤ n → Run code W (fun t => Parted R B n thr (some A) false m0 t.m t.rt) (code .loop) s := by
  intro r
  induction r using Nat.strongRecOn with
  | _ r ih =>
  intro c s hr U hc
  obtain ⟨ax, cx, dx, si, bx, t, c64, mem⟩ := U
  have top := I.top; have nb' := P.nb; have nr' := P.nr
  have oc := ones_le (f := marks thr (rk m0 R n)) (n := c)
  uc; zo I.rd _ 64 (by omega) (by omega)
  have hx := fun j (hj : j < 64) => load_at mem.src hc ax hj
  z1; zv; rw [cmp_num (r := rk m0 R n) (c := c) t hx fun j hj h => all_at hj h]
  zo I.wr _ 8 (by omega) (by omega) (by decide)
  z1; z1; zv; rw [group_num, ones_pop (Nat.le_refl _)]
  z1
  zo O.wr (w := 64) (by omega) (by omega) (by decide)
  have o := group_ones (F := rk m0 R n) (thr := thr) (c := c)
  have ol := ones_le (f := marks thr (rk m0 R n)) (n := c + 64)
  have M := fun d => mem.more (z := 64) (g := fun _ => 0) P c64.1 (by omega) (fun _ _ ht b => right_at (d := d) rfl hx ht b) fun h => by cases h
  x1; x1; x1; z1; zv
  xj h
  · exact ih (n - (c + 64)) (by omega) (c := c + 64) rfl ⟨by dsimp only; omega, cx, by dsimp only; omega, by dsimp only; omega, by dsimp only; omega, t, by omega, by dsimp only; rw [cx, dx, si]; exact M _⟩ (by omega)
  · exact .jmp (tail_ok I O top' P (c := c + 64) ⟨by dsimp only; omega, cx, by dsimp only; omega, by dsimp only; omega, by dsimp only; omega, t, by omega, by dsimp only; rw [cx, dx, si]; exact M _⟩ (by omega))
/-- **It writes the bitmap and the larger ranks, and its result is how many they are.** -/
theorem right_ok (I : In W R B n nb thr) (O : Out W A nr) (top' : A + nr < 281474976710656) (P : Room R B n nr nb (some A)) (arg : W.args 0 = R ∧ W.args 1 = A ∧ W.args 2 = B ∧ W.args 3 = n ∧ W.args 4 % 256 = thr) {s : St} (hs : s.m = m0) :
    Run code W (fun t => Parted R B n thr (some A) false m0 t.m t.rt) (code .entry) s := by
  obtain ⟨a0, a1, a2, a3, a4⟩ := arg
  have top := I.top; have nb' := P.nb
  uc
  iterate 8 refine .i trivial ?_
  dsimp only [next, Z.next, Y.next, St.set, St.get, St.setz, St.src, St.fl, World.arg]
  simp only [a0, a1, a2, a3]
  have t : ∀ u : St, u.zs = s.zs.setz 0 (AMD64.all (8 * 1) (BitVec.ofNat (8 * 1) (W.args 4 / 256 ^ 0 % 256))) → Thr thr u := fun u h j hj => by rw [h]; exact thr_all a4 hj
  subst hs
  xj c
  · exact tail_ok I O top' P (c := 0) ⟨rfl, rfl, rfl, rfl, by dsimp only; omega, t _ rfl, ⟨rfl, Nat.zero_le _⟩, .start⟩ (by omega)
  · exact .jmp (loop_ok I O top' P _ (c := 0) rfl ⟨rfl, rfl, rfl, rfl, by dsimp only; omega, t _ rfl, ⟨rfl, Nat.zero_le _⟩, .start⟩ (by omega))
end Minlz.Huffman.AVX512.PartRight
