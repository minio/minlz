import Minlz.Huffman.AMD64.Partition
/-! The Huffman encoder: `partNoneAVX2Asm`, which writes only the bitmap of an inner node. -/
namespace Minlz.Huffman.AMD64.PartNone
open Minlz.Asm Partition
set_option linter.unusedSimpArgs false
variable {W : World} {Q : St → Prop} {m0 : Nat → Byte} {R B T n nb thr k : Nat}

/-- What it leaves. -/
def Done (R B n thr : Nat) (m0 m : Nat → Byte) (rt : Nat) : Prop :=
  Split thr n (fun j => m0 (R + j)) (fun i => m (B + i)) none none ∧ rt = ones (fun i => m (B + i)) n
/-- What it knows after `k` ranks, besides `Common`. -/
structure Upto (m0 : Nat → Byte) (R B n thr k : Nat) (s : St) : Prop where
  dx : s.dx = B + k / 8
  di : s.di = ones (marks thr (rk m0 R n)) k
  x0 : Thr thr s
  bits : Marked thr (rk m0 R n) B s.m k
def regs : LdR := ⟨.si, .ax, .bx, .cx, .si, .x1, .x2, 53248⟩
def body (z : Nat) : List (Ln Lab) := maskI z (.avx2 (.binm .maxu z .x2 .x0 ⟨.ax, none, 0, 0, .x1⟩)) .x2 .r8 ++
  [.i (.st (z / 8) ⟨.dx, none, 0, 0, .x1⟩ .r8), .i (.avx2 (.popc .r8 .r8)), .i (.add .q .di .di (.r .r8)), .i (.add .q .ax .ax (.i z)), .i (.add .q .dx .dx (.i (z / 8)))]
theorem names : Names code regs body .go .loop .n16 .tail .ld21lt8 .ld21lt4 .ld21lt2 .ld21one .ld21done .shift .have .done := ⟨rfl, rfl, rfl, rfl, ⟨rfl, rfl, rfl, rfl⟩, rfl, rfl⟩

theorem done_ok {s : St} {e : Nat} (he : n ≤ e) (di : s.di = ones (marks thr (rk m0 R n)) e) (hb : ∀ i, i < (n + 7) / 8 → s.m (B + i) = marks thr (rk m0 R n) i) :
    Run code W (fun t => Done R B n thr m0 t.m t.rt) (code .done) s := by
  uc
  exact .i trivial (.i trivial (.ret ⟨(split_of (G := none) (L := none) (fun j h _ => pad_zero h) hb (fun _ h => by cases h) (fun _ h => by cases h)).pad, di.trans (count_of (fun j h => pad_zero h) he hb)⟩))
/-- 16 lanes, the first of which are the ranks that are left. -/
theorem have_ok (I : In W m0 R B T n nb thr) {s : St} (hk : k % 16 = 0 ∧ k < n ∧ n < k + 16) (x1 : ∀ j, j < 16 → s.x1 j = rk m0 R n (k + j)) (U : Upto m0 R B n thr k s) :
    Run code W (fun t => Done R B n thr m0 t.m t.rt) (code .have) s := by
  obtain ⟨dx, di, x0, bits⟩ := U
  have top := I.top; have room := I.room
  have e : code .have = maskI 16 (.avx2 (.bin .maxu 16 .x1 .x0 .x1)) .x1 .ax ++ [.i (.st 2 ⟨.dx, none, 0, 0, .x1⟩ .ax), .i (.avx2 (.popc .ax .ax)), .i (.add .q .di .di (.r .ax)), .jmp .done] := rfl
  rw [e]
  refine mask_ok (r := rk m0 R n) (k := k) (.inr rfl) (by decide) x0 I.thr trivial rfl x1 fun Y z cf l => ?_
  have G := Grp.of thr (rk m0 R n) (k := k) (.inr rfl) (by omega)
  have ol := ones_le (f := marks thr (rk m0 R n)) (n := k)
  dsimp only [St.setx, St.set]
  generalize group thr (rk m0 R n) k 16 = w at *
  have le := G.le; have cnt := G.cnt
  yo (I.wr _ 2 (by omega) (by omega) (by decide))
  y1; rw [G.pop]; x1
  refine .jmp (done_ok (e := k + 16) (by omega) (by dsimp only; omega) fun i hi => ?_)
  dsimp only; rw [put_vals G.byte, dx]
  exact (bits.more (w := 16) (by omega) rfl) i (by omega)
/-- The next `z` ranks, whose bitmap is stored. -/
theorem step_ok (I : In W m0 R B T n nb thr) (ap : R + n ≤ B ∨ B + nb ≤ R) {z : Nat} (hz : z = 32 ∨ z = 16) {s : St} (C : Common W m0 R T n regs k s) (U : Upto m0 R B n thr k s) (hk : k + z ≤ n) {c' : List (Ln Lab)}
    (g : ∀ v, v.get regs.n = s.get regs.n → Common W m0 R T n regs (k + z) v → Upto m0 R B n thr (k + z) v → Run code W Q c' v) : Run code W Q (body z ++ c') s := by
  obtain ⟨ax, cx, si, k16, last, kept, src⟩ := C
  obtain ⟨dx, di, x0, bits⟩ := U
  have top := I.top; have room := I.room
  have ea : s.ea ⟨.ax, none, 0, 0, .x1⟩ = R + k := by dsimp only [St.ea, St.get, St.idx, Sc.mul]; omega
  unfold body; rw [List.append_assoc]
  refine mask_ok (r := rk m0 R n) (k := k) hz (by decide) x0 I.thr (x := fun i => s.m (R + k + i)) (by dsimp only [ok, Y.ok]; rw [ea]; exact I.rd _ _ (by omega) (by omega)) (by dsimp only [next, Y.next]; rw [ea])
    (fun j hj => by rw [Nat.add_assoc, src _ (by omega) (by omega)]; exact (pad_in (n := n) (r := fun j => m0 (R + j)) (by omega)).symm) fun Y zf cf l => ?_
  have G := Grp.of thr (rk m0 R n) (k := k) hz (by omega)
  have ol := ones_le (f := marks thr (rk m0 R n)) (n := k)
  dsimp only [St.setx, St.set]
  generalize group thr (rk m0 R n) k z = w at *
  have le := G.le; have cnt := G.cnt
  have wr := I.wr s.dx (z / 8) (by omega) (by omega) (by omega)
  refine .i (by dsimp only [ok, St.ea, St.get, St.idx, Sc.mul]; nw; exact wr) ?_
  dsimp only [next, St.ea, St.get, St.idx, Sc.mul]; nw
  y1; rw [G.pop]; x1; x1; x1
  refine g _ rfl ⟨by dsimp only; omega, cx, si, ⟨by omega, hk⟩, last, kept.put wr, fun j h1 h2 => ?_⟩ ⟨by dsimp only; omega, by dsimp only; omega, x0, ?_⟩
  · dsimp only; rw [put_out (by omega)]; exact src j (by omega) h2
  · dsimp only; rw [put_vals G.byte, dx]; exact bits.more (by omega) (by omega)
/-- **It writes the bitmap, and its result is how many ones that has.** -/
theorem none_ok (I : In W m0 R B T n nb thr) (ap : R + n ≤ B ∨ B + nb ≤ R) (arg : W.args 0 = R ∧ W.args 1 = B ∧ W.args 2 = n ∧ W.args 3 % 256 = thr) (tb : W.glob 0 = T) {s : St} (hs : s.m = m0) :
    Run code W (fun t => Done R B n thr m0 t.m t.rt) (code .entry) s := by
  obtain ⟨a0, a1, a2, a3⟩ := arg
  have top := I.top
  subst hs
  have go : ∀ v : St, Common W s.m R T n regs 0 v → Upto s.m R B n thr 0 v → v.bx = n → Run code W (fun t => Done R B n thr s.m t.m t.rt) (code .go) v := fun v C U hn =>
    go_ok I ⟨by decide, by decide, by decide⟩ names (E := Upto s.m R B n thr)
      ⟨fun K U => ⟨(K.r .dx (by decide) (by decide) (by decide) (by decide)).trans U.dx, (K.r .di (by decide) (by decide) (by decide) (by decide)).trans U.di,
        fun j => (congrFun (K.x .x0 (by decide) (by decide)) j).trans (U.x0 j), by rw [K.m]; exact U.bits⟩,
      fun hz C U hk g => step_ok I ap hz C U hk g, fun h1 h2 h3 _ x1 _ U => have_ok I ⟨h1, h2, h3⟩ x1 U, fun h U _ => done_ok (Nat.le_refl _) U.di fun i hi => U.bits i (by omega)⟩ C U hn
  have t : byteOf (W.args 3 / 256 ^ 0 % 256) 0 = BitVec.ofNat 8 thr := dup_arg (j := 0) (by rw [Nat.pow_zero, Nat.div_one]; exact a3)
  uc
  iterate 11 refine .i trivial ?_
  dsimp only [next, St.set, St.get, St.setx, St.getx, St.src, St.fl, Sz.opd, World.arg]
  simp only [a0, a1, a2, tb, Nat.zero_lt_succ, ite_true]
  have b0 : ∀ m, Marked thr (rk s.m R n) B m 0 := fun _ i h => absurd h (Nat.not_lt_zero _)
  xj c
  · exact go _ ⟨rfl, rfl, rfl, ⟨rfl, Nat.zero_le _⟩, fun h => absurd h (by omega), fun _ _ _ _ => rfl, fun _ _ _ => rfl⟩ ⟨rfl, rfl, fun _ => t, b0 _⟩ rfl
  · yo (I.rd (R + n - 16) 16 (by omega) (by omega))
    refine .jmp (go _ ⟨rfl, rfl, rfl, ⟨rfl, Nat.zero_le _⟩, fun h j hj => ?_, fun _ _ _ _ => rfl, fun _ _ _ => rfl⟩ ⟨rfl, rfl, fun _ => t, b0 _⟩ rfl)
    exact (ite_eq_left hj).trans (congrArg s.m (by omega))
end Minlz.Huffman.AMD64.PartNone
