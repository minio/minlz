import Minlz.Huffman.AVX512.Split
/-! The Huffman encoder with AVX-512: `partRightAsm`, which writes the bitmap of an inner node and its larger ranks. -/
namespace Minlz.Huffman.AVX512.PartFull
open Minlz.Asm
open _root_.Minlz.AMD64 (el els)
set_option linter.unusedSimpArgs false
variable {W : World} {Q : St → Prop} {m0 : Nat → Byte} {R B A n nb nr thr c : Nat}

/-- What it knows after `c` ranks. `si` is 64 less than what is left, and goes around below 0. -/
structure Upto (m0 : Nat → Byte) (R B A n thr c : Nat) (s : St) : Prop where
  ax : s.ax = R + c
  bx : s.bx = B + c / 8
  cx : s.cx = A
  dx : s.dx = R
  di : s.di = ones (marks thr (rk m0 R n)) c
  r8 : s.r8 = c - ones (marks thr (rk m0 R n)) c
  si : (s.si + 64) % 18446744073709551616 = n - c ∧ s.si < 18446744073709551616
  t : Thr thr s
  c64 : c % 64 = 0 ∧ c ≤ n
  mem : Sofar (rk m0 R n) thr R B n (some A) true c s.m
theorem done_ok {s : St} (di : s.di = ones (marks thr (rk m0 R n)) n) (h : Sofar (rk m0 R n) thr R B n (some A) true n s.m) : Run code W (fun t => Parted R B n thr (some A) true m0 t.m t.rt) (code .done) s := by
  uc; exact .i trivial (.i trivial (.ret (h.done di)))
theorem tail_ok (I : In W R B n nb thr) (L : Out W R n) (O : Out W A nr) (top' : A + nr < 281474976710656) (P : Room R B n nr nb (some A)) {s : St} (U : Upto m0 R B A n thr c s) (hc : n < c + 64) :
    Run code W (fun t => Parted R B n thr (some A) true m0 t.m t.rt) (code .tail) s := by
  obtain ⟨ax, bx, cx, dx, di, r8, si, t, c64, mem⟩ := U
  have top := I.top; have nb' := P.nb; have nr' := P.nr
  have oc := ones_le (f := marks thr (rk m0 R n)) (n := c)
  uc; z1; rw [si.1]; xj h
  · obtain rfl : c = n := by omega
    exact done_ok di mem
  · obtain ⟨z, hz⟩ : ∃ z, n - c = z := ⟨_, rfl⟩
    rw [hz]
    z1; z1; z1
    rw [Nat.mod_eq_of_lt (show z < 256 by omega), kset8]
    have lo : Low (BitVec.ofNat 64 (18446744073709551615 % 2 ^ z)) z := low_ok
    zo fun i hi hb => I.rd _ 1 (by omega) (by have := of_decide_eq_true ((lo i hi).symm.trans hb); omega)
    have hx := fun j (hj : j < 64) => last_at mem.src (by omega) lo ax hj
    generalize BitVec.ofNat 64 (18446744073709551615 % 2 ^ z) = K at *
    zv; generalize els 8 (fun i => if K.getLsbD i = true then s.m (s.ax + i) else 0) 64 = X at *
    z1; zv; rw [cmp_num (r := rk m0 R n) (c := c) t hx fun j hj h => low_zero (by omega) lo hj h]
    zo I.wr _ 8 (by omega) (by omega) (by decide)
    z1; z1; zv; rw [group_num, ones_pop (Nat.le_refl _)]
    z1; z1
    zo O.wr (w := 64) (by omega) (by omega) (by decide)
    z1; z1; zv
    have O' : Out W (s.dx + s.r8) z := L.sub (by omega) (by omega)
    zo Out.low O' lo
    zv; rw [putk_low lo (by omega) fun _ _ => rfl]
    have o := group_last (m0 := m0) (R := R) (thr := thr) (show c + z = n by omega) (by omega)
    have ol := ones_le (f := marks thr (rk m0 R n)) (n := n)
    x1; x1; x1
    refine .jmp (done_ok (by dsimp only; omega) ?_)
    dsimp only; rw [bx, cx, dx, di, r8]
    exact (mem.more (z := z) P c64.1 (by omega) (fun _ _ ht b => right_at rfl hx ht b) fun _ _ ht b => left_at (fun j hj => by rw [BitVec.getLsbD_and, BitVec.getLsbD_not, lo j (by omega)]; simp [hj]; omega) (by omega) hx ht b).to (by omega)
theorem loop_ok (I : In W R B n nb thr) (L : Out W R n) (O : Out W A nr) (top' : A + nr < 281474976710656) (P : Room R B n nr nb (some A)) :
    ∀ (r : Nat) {c : Nat} {s : St}, n - c = r → Upto m0 R B A n thr c s → c + 64 ≤ n → Run code W (fun t => Parted R B n thr (some A) true m0 t.m t.rt) (code .loop) s := by
  intro r
  induction r using Nat.strongRecOn with
  | _ r ih =>
  intro c s hr U hc
  obtain ⟨ax, bx, cx, dx, di, r8, si, t, c64, mem⟩ := U
  have top := I.top; have nb' := P.nb; have nr' := P.nr
  have oc := ones_le (f := marks thr (rk m0 R n)) (n := c)
  uc; zo I.rd _ 64 (by omega) (by omega)
  have hx := fun j (hj : j < 64) => load_at mem.src hc ax hj
  generalize vec 64 (fun i => s.m (s.ax + i)) = X at *
  z1; zv; rw [cmp_num (r := rk m0 R n) (c := c) t hx fun j hj h => all_at hj h]
  zo I.wr _ 8 (by omega) (by omega) (by decide)
  z1; z1; zv; rw [group_num, ones_pop (Nat.le_refl _)]
  z1; z1
  zo O.wr (w := 64) (by omega) (by omega) (by decide)
  z1; z1; zv
  zo L.wr (w := 64) (by omega) (by omega) (by decide)
  have o := group_ones (F := rk m0 R n) (thr := thr) (c := c)
  have ol := ones_le (f := marks thr (rk m0 R n)) (n := c + 64)
  have pl := pop_le (n := 64) (v := group thr (rk m0 R n) c 64)
  have M := fun d e => mem.more (z := 64) P c64.1 (by omega) (fun _ _ ht b => right_at (d := d) rfl hx ht b) fun _ _ ht b => left_at (d := e) (k := ~~~ BitVec.ofNat 64 (group thr (rk m0 R n) c 64)) (fun j hj => by rw [BitVec.getLsbD_not]; simp [hj]) (by omega) hx ht b
  x1; x1; x1; x1; x1; z1; zv
  xj h
  · exact ih (n - (c + 64)) (by omega) (c := c + 64) rfl ⟨by dsimp only; omega, by dsimp only; omega, cx, dx, by dsimp only; omega, by dsimp only; omega, by dsimp only; omega, t, by omega, by dsimp only; rw [bx, cx, dx, di, r8]; exact M _ _⟩ (by omega)
  · exact .jmp (tail_ok I L O top' P (c := c + 64) ⟨by dsimp only; omega, by dsimp only; omega, cx, dx, by dsimp only; omega, by dsimp only; omega, by dsimp only; omega, t, by omega, by dsimp only; rw [bx, cx, dx, di, r8]; exact M _ _⟩ (by omega))
/-- **It writes the bitmap and the larger ranks, moves the others together, and its result is how many are larger.** -/
theorem full_ok (I : In W R B n nb thr) (L : Out W R n) (O : Out W A nr) (top' : A + nr < 281474976710656) (P : Room R B n nr nb (some A)) (arg : W.args 0 = R ∧ W.args 1 = A ∧ W.args 2 = B ∧ W.args 3 = n ∧ W.args 4 % 256 = thr)
    {s : St} (hs : s.m = m0) : Run code W (fun t => Parted R B n thr (some A) true m0 t.m t.rt) (code .entry) s := by
  obtain ⟨a0, a1, a2, a3, a4⟩ := arg
  have top := I.top; have nb' := P.nb
  uc
  iterate 10 refine .i trivial ?_
  dsimp only [next, Z.next, Y.next, St.set, St.get, St.setz, St.src, St.fl, Sz.opd, World.arg]
  simp only [a0, a1, a2, a3]
  have t : ∀ u : St, u.zs = s.zs.setz 0 (AMD64.all (8 * 1) (BitVec.ofNat (8 * 1) (W.args 4 / 256 ^ 0 % 256))) → Thr thr u := fun u h j hj => by rw [h]; exact thr_all a4 hj
  subst hs
  xj c
  · exact tail_ok I L O top' P (c := 0) ⟨rfl, rfl, rfl, rfl, rfl, rfl, by dsimp only; omega, t _ rfl, ⟨rfl, Nat.zero_le _⟩, .start⟩ (by omega)
  · exact .jmp (loop_ok I L O top' P _ (c := 0) rfl ⟨rfl, rfl, rfl, rfl, rfl, rfl, by dsimp only; omega, t _ rfl, ⟨rfl, Nat.zero_le _⟩, .start⟩ (by omega))
end Minlz.Huffman.AVX512.PartFull
