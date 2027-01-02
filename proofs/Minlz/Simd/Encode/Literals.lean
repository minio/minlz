import Minlz.Simd.Encode.Step
/-! The literals of an operation: `Lits`. -/
namespace Minlz.SimdEnc.Lits
open Minlz.Asm
open Minlz.Simd (Streams upd)
open Minlz.Encode (at')
set_option maxHeartbeats 1000000
variable {a : Arch} {W : World} {P : St → Prop} {src : Bytes} {H : Nat → Byte} {w N B : Nat} {z : Streams} {m : Nat → Byte}

/-- The first `q` of the literals from `p` on are behind the `n` that were there. -/
def Lt (W : World) (src : Bytes) (n p : Nat) (m : Nat → Byte) (q : Nat) : Prop := ∀ i, i < q → m (W.xlo + n + i) = at' src (p + i)
theorem Lt.put {n p q e k : Nat} {v : Nat → Byte} (h : Lt W src n p m q) (he : e + k ≤ W.lo + 295056) (E : W.lo + 295056 ≤ W.xlo ∨ W.xhi ≤ W.lo) (hl : W.lo ≤ e) (hq : W.xlo + n + q ≤ W.xhi) :
    Lt W src n p (Asm.put m e k v) q := fun i hi => by rw [put_out (by omega)]; exact h i hi
theorem Lt.st {n p q e k q' : Nat} {v : Nat → Byte} (h : Lt W src n p m q) (h1 : W.xlo + n ≤ e) (h2 : e ≤ W.xlo + n + q) (hv : ∀ j, j < k → v j = at' src (p + (e - (W.xlo + n) + j)))
    (hq : q' ≤ max q (e - (W.xlo + n) + k)) : Lt W src n p (Asm.put m e k v) q' := fun i hi => by
  by_cases c : e ≤ W.xlo + n + i ∧ W.xlo + n + i < e + k
  · rw [show W.xlo + n + i = e + (W.xlo + n + i - e) by omega, put_at (by omega), hv _ (by omega)]; congr 1; omega
  · rw [put_out (by omega)]; exact h i (by omega)
/-- A store behind the literals changes nothing that counts. -/
theorem _root_.Minlz.SimdEnc.Mm.putx (E : Env W src H w N) (h : Mm W src H w N m B z) (b1 : z.nTok ≤ 32768 ∧ z.nLL ≤ 32768 ∧ z.nSym ≤ 32768 ∧ z.nEsc ≤ 65536 ∧ z.nRaw ≤ 131000)
    {e k : Nat} {v : Nat → Byte} (h1 : W.xlo + z.nLits ≤ e) (h2 : e + k ≤ W.xhi) : Mm W src H w N (Asm.put m e k v) B z := by
  have ⟨e1, e2, e3, e4, e5, e6, e7, e8, e9, e10, e11, e12, e13, e14, er, _⟩ := E
  refine ⟨fun i hi => ?_, fun i hi => ?_, fun i hi => ?_, fun i hi => ?_, fun i hi => ?_, fun i hi => ?_, fun i hi => ?_, fun i hi => ?_, ?_, fun i h1 h2 => ?_, E.given m _ (fun a h1 h2 h3 => put_out (by omega)) h.given⟩
  · rw [put_out (by omega)]; exact h.src i hi
  · have : w * i + w ≤ w * N := by rw [← Nat.mul_succ]; exact Nat.mul_le_mul_left _ hi
    rw [Asm.le_congr (m' := m) (y := W.tlo + w * i) fun j hj => put_out (by omega)]; exact h.tab i hi
  · rw [put_out (by omega)]; exact h.tok i hi
  · rw [put_out (by omega)]; exact h.ll i hi
  · rw [put_out (by omega)]; exact h.sym i hi
  · rw [put_out (by omega)]; exact h.esc i hi
  · rw [put_out (by omega)]; exact h.raw i hi
  · rw [put_out (by omega)]; exact h.lits i hi
  · rw [Asm.le_congr (m' := m) (y := W.lo + 24) fun j hj => put_out (by omega)]; exact h.nEsc
  · rw [put_out (by omega)]; exact h.hdr i h1 h2
/-- The streams without the literals themselves. -/
def pre (z : Streams) (l : Nat) : Streams :=
  { z with ll := upd z.ll z.nLL (min l 33), nLL := z.nLL + if l = 0 then 0 else 1, esc := if 32 < l then upd z.esc z.nEsc (l - 33) else z.esc, nEsc := z.nEsc + if 32 < l then 1 else 0 }
theorem fin_mm (E : Env W src H w N) {l : Nat} (h : Mm W src H w N m B (pre z l)) (hl : Lt W src z.nLits z.pos m l) : Mm W src H w N m B (z.lit src l) :=
  { h with
    lits := fun i hi => by
      have hi : i < z.nLits + l := hi
      show _ = if z.nLits ≤ i ∧ i < z.nLits + l then src.getD (z.pos + (i - z.nLits)) 0 else z.lits i
      split
      · have := hl (i - z.nLits) (by omega); rwa [show W.xlo + z.nLits + (i - z.nLits) = W.xlo + i by omega] at this
      · exact h.lits i (by show i < z.nLits; omega) }
theorem ll_mm (E : Env W src H w N) (h : Mm W src H w N m B z) (b1 : z.nTok ≤ 32768 ∧ z.nLL < 32768 ∧ z.nSym ≤ 32768 ∧ z.nEsc ≤ 65536 ∧ W.xlo + z.nLits ≤ W.xhi)
    {e v : Nat} (he : e = W.lo + 32873 + z.nLL) (l : Nat) (hv : v = min l 33) :
    Mm W src H w N (Asm.put m e 1 (byteOf v)) B { z with ll := upd z.ll z.nLL (min l 33), nLL := z.nLL + if l = 0 then 0 else 1 } := by
  have f : Free W z e 1 := by have := E.st; have := E.lits; unfold Free; omega
  subst hv
  by_cases c : l = 0
  · have := h.put E (v := byteOf (min l 33)) f
    subst c
    refine { this with ll := fun i hi => ?_ }
    have hi : i < z.nLL := hi
    show _ = upd z.ll z.nLL _ i
    rw [Simd.upd_ne (by omega)]; exact this.ll i hi
  · have := h.ll1 E (v := min l 33) he f
    rw [ite_eq_right c]; exact this
/-- What it leaves as it is. arm64 has no need of `r11`. -/
@[reducible] def keep : Arch → List R
  | .amd64 => [.bp, .ax, .bx, .dx, .si, .di, .r8, .r9, .r10, .f0, .f2, .f3, .g 0, .g 1, .g 3, .g 4, .g 5, .g 6, .g 12, .g 13, .g 14, .g 15, .g 19]
  | .arm64 => [.r11, .ax, .bx, .dx, .si, .di, .r8, .r9, .r10, .f0, .f2, .f3, .g 0, .g 1, .g 3, .g 4, .g 5, .g 6, .g 12, .g 13, .g 14, .g 15, .g 19]
/-- Where a copy reads: arm64 has the slot itself there. -/
@[reducible] def rd : Arch → St → Nat | .amd64, s => s.r11 | .arm64, s => s.f1
/-- What a call is given. -/
structure Giv (a : Arch) (W : World) (src : Bytes) (H : Nat → Byte) (w N B : Nat) (P : St → Prop) (z : Streams) (l : Nat) (s0 : St) : Prop where
  E : Env W src H w N
  G : Regs W z s0
  b1 : z.nTok ≤ 32768 ∧ z.nLL < 32768 ∧ z.nSym ≤ 32768 ∧ z.nEsc < 65536 ∧ z.nRaw ≤ 131000
  l1 : l ≤ 288
  p1 : z.nLits + W.s0 ≤ z.pos ∧ z.pos + 32 ≤ src.length ∧ z.pos + l ≤ src.length
  k : ∀ t, Same (keep a) s0 t → Mm W src H w N t.m B (z.lit src l) → Regs W (z.lit src l) t → t.cx = (if l = 0 then 0 else 1) → P { t with rt := 0 }
/-- In the middle of it: the first `q` literals are there, and `f4` and `cx` are done. -/
structure Mid (a : Arch) (W : World) (src : Bytes) (H : Nat → Byte) (w N B : Nat) (z : Streams) (l : Nat) (s0 s : St) (q : Nat) : Prop where
  same : Same (keep a) s0 s
  M : Mm W src H w N s.m B (pre z l)
  L : Lt W src z.nLits z.pos s.m q
  f4 : s.f4 = s0.f4 + if l = 0 then 0 else 1
  cx : s.cx = if l = 0 then 0 else 1
  g2 : s.g 2 = s0.g 2
  r9 : s.r9 = l
variable {l q : Nat} {s0 : St}
macro "ge" : tactic => `(tactic| (dsimp only [St.ea, St.get, St.idx, Sc.mul]; (try gs); nw; omega))
/-- A store of 16 literals. -/
theorem st16 {code : Lab → List (Ln Lab)} {c : List (Ln Lab)} {s : St} {x : X} {e : Adr} {z1 : Streams} (I : Giv a W src H w N B P z l s0) {q' : Nat}
    (hz : z1.nTok = z.nTok ∧ z1.nLL ≤ 32768 ∧ z1.nSym = z.nSym ∧ z1.nEsc ≤ 65536 ∧ z1.nRaw = z.nRaw ∧ z1.nLits = z.nLits)
    (M : Mm W src H w N s.m B z1) (L : Lt W src z.nLits z.pos s.m q) (h1 : W.xlo + z.nLits ≤ s.ea e) (h2 : s.ea e ≤ W.xlo + z.nLits + q)
    (hx : s.ea e + 16 + W.s0 ≤ W.xlo + src.length) (hv : ∀ j, j < 16 → s.getx x j = at' src (z.pos + (s.ea e - (W.xlo + z.nLits) + j))) (hq : q' ≤ max q (s.ea e - (W.xlo + z.nLits) + 16))
    (g : ∀ m, Mm W src H w N m B z1 → Lt W src z.nLits z.pos m q' → Run code W P c { s with m := m }) : Run code W P (.i (.stx e x) :: c) s := by
  have := I.E.lits; have := I.b1
  exact .i (.inr (.inr ⟨by omega, by omega, by omega⟩)) (g _ (M.putx I.E (by omega) (by omega) (by omega)) (L.st h1 h2 hv hq))
theorem done (s : St) (I : Giv a W src H w N B P z l s0) (D : Mid a W src H w N B z l s0 s l) : Run (code .s0 a) W P (code .s0 a .lits_done) s := by
  obtain ⟨E, ⟨g1, g2, g3, g4, g5, g6, g7⟩, b1, l1, p1, k⟩ := I
  obtain ⟨sm, M, L, f4, cx, g2', r9⟩ := D
  have := E.lits; have ⟨_, _, _, _⟩ := E.top
  cases a <;>
  each_goal
    simp only [Same, St.get, and_true] at sm
    uc; ys
    refine .jmp (.i trivial (.ret (k _ (by simp only [Same, St.get, and_true]; (try gs); simp only [sm, and_self]) (fin_mm E M L) ⟨?_, ?_, ?_, ?_, ?_, ?_, ?_⟩ cx)))
    · simp only [sm]; exact g1
    · dsimp only; rw [f4, g2, Nat.add_assoc]; rfl
    · (try gs); simp only [sm]; exact g3
    · (try gs); simp only [sm]; exact g4
    · (try gs); rw [g2', g5, r9, Nat.add_assoc]; rfl
    · (try gs); simp only [sm]; exact g6
    · (try gs); simp only [sm]; exact g7
/-- The bytes that a load of the source gives. -/
theorem ld16 (M : Mm W src H w N m B z) {e o j : Nat} (he : e = W.slo + o) (h : o + j < src.length) : m (e + j) = at' src (o + j) := by
  subst he; rw [Nat.add_assoc]; exact M.src _ h
theorem loop (s : St) (I : Giv a W src H w N B P z l s0) (D : Mid a W src H w N B z l s0 s (q + 32)) (h1 : rd a s = W.slo + z.pos + q) (h2 : s.r12 = W.xlo + z.nLits + q)
    (h3 : s.r13 + q + 32 = l) (h4 : 0 < s.r13) : Run (code .s0 a) W P (code .s0 a .lits_loop) s := by
  generalize hj : s.r13 = j
  induction j using Nat.strongRecOn generalizing s q with
  | _ j ih =>
  have ⟨E, ⟨g1, g2, g3, g4, g5, g6, g7⟩, b1, l1, p1, k⟩ := I
  have ⟨sm, M, L, f4, cx, g2', r9⟩ := D
  have e0 := E.len; have e00 := E.small; have e1 := E.lits; have ⟨_, _, _, _⟩ := E.top
  have hz : (pre z l).nTok = z.nTok ∧ (pre z l).nLL ≤ 32768 ∧ (pre z l).nSym = z.nSym ∧ (pre z l).nEsc ≤ 65536 ∧ (pre z l).nRaw = z.nRaw ∧ (pre z l).nLits = z.nLits := by
    simp only [pre]; refine ⟨trivial, ?_, trivial, ?_, trivial, trivial⟩ <;> split <;> omega
  cases a <;> dsimp only [rd] at h1 ih <;>
  each_goal
    uc; ys; xj c
    · uc; ys
      refine st16 I hz M L (q' := l - 16) (by ge) (by ge) (by ge) (fun j hj => ?_) (by ge) fun m M L => ?_
      · dsimp only [St.getx, St.ea, St.get, St.idx, Sc.mul]; nw
        exact (ld16 ‹_› (o := z.pos + l - 32) (by omega) (by omega)).trans (by congr 1; omega)
      refine st16 I hz M L (q' := l) (by ge) (by ge) (by ge) (fun j hj => ?_) (by ge) fun m M L => ?_
      · dsimp only [St.getx, St.ea, St.get, St.idx, Sc.mul]; nw
        exact (ld16 D.M (o := z.pos + l - 16) (by omega) (by omega)).trans (by congr 1; omega)
      exact .jmp (done _ I ⟨by exact sm, M, L, f4, cx, g2', r9⟩)
    · ys
      refine st16 I hz M L (q' := q + 48) (by ge) (by ge) (by ge) (fun j hj => ?_) (by ge) fun m M L => ?_
      · dsimp only [St.getx, St.ea, St.get, St.idx, Sc.mul]; nw
        exact (ld16 ‹_› (o := z.pos + q + 32) (by omega) (by omega)).trans (by congr 1; omega)
      refine st16 I hz M L (q' := q + 32 + 32) (by ge) (by ge) (by ge) (fun j hj => ?_) (by ge) fun m M L => ?_
      · dsimp only [St.getx, St.ea, St.get, St.idx, Sc.mul]; nw
        exact (ld16 D.M (o := z.pos + q + 48) (by omega) (by omega)).trans (by congr 1; omega)
      ys
      exact .jmp (ih _ (by om) _ (q := q + 32) ⟨by exact sm, M, L, f4, cx, g2', r9⟩ (by om) (by om) (by om) (by om) rfl)
set_option hygiene false in
macro "lits_head" : tactic => `(tactic|
  (uc; iterate 2 y1
   refine Run.sel rfl ?_; intro v hv
   simp only [Bool.not_eq_true', Bool.not_eq_false', decide_eq_true_eq, decide_eq_false_iff_not, Sz.opd, St.get] at hv
   obtain rfl : v = min l 33 := by omega
   dsimp only [St.set, St.get]))
set_option hygiene false in
macro "lits_tail" : tactic => `(tactic|
  (have L0 : Lt W src z.nLits z.pos m 0 := fun i hi => by omega
   refine st16 I (by omega) M L0 (q' := 16) (by ge) (by ge) (by ge) (fun j hj => ?_) (by ge) fun m1 M1 L => ?_
   · dsimp only [St.getx, St.ea, St.get, St.idx, Sc.mul]; nw
     exact (ld16 ‹_› (o := z.pos) (by omega) (by omega)).trans (by congr 1; omega)
   refine st16 I (by omega) M1 L (q' := 32) (by ge) (by ge) (by ge) (fun j hj => ?_) (by ge) fun m2 M2 L => ?_
   · dsimp only [St.getx, St.ea, St.get, St.idx, Sc.mul]; nw
     exact (ld16 M (o := z.pos + 16) (by omega) (by omega)).trans (by congr 1; omega)
   y1; xj c
   · have e := M2.nEsc
     rw [q1.2.2.2.1] at e
     have f : Free W z1 (W.lo + 98409 + z.nEsc) 1 := by unfold Free; omega
     have M3 := M2.escd E (a := W.lo + 98409 + z.nEsc) (v := l - 33) (b := W.lo + 24) (n := z.nEsc + 1) (by omega) f rfl (by omega)
     have L3 := (L.put (e := W.lo + 98409 + z.nEsc) (k := 1) (v := byteOf (l - 33)) (by omega) (by omega) (by omega) (by omega)).put (e := W.lo + 24) (k := 8)
       (v := byteOf (z.nEsc + 1)) (by omega) (by omega) (by omega) (by omega)
     uc; iterate 3 y1
     rw [a1, e]
     ys
     refine .jmp (loop (q := 0) _ I ⟨by same, ?_, ?_, by dsimp only; omega, cx, rfl, hl⟩ (by dsimp only [rd]; omega) (by dsimp only; omega) (by dsimp only; omega) (by dsimp only; omega))
     · dsimp only
       rw [show pre z l = z1.escd (l - 33) by rw [← hz1]; simp only [pre, Streams.escd, show 32 < l by omega, ite_true], hl, show W.lo + z.nEsc + 98409 = W.lo + 98409 + z.nEsc by omega]; exact M3
     · dsimp only
       rw [hl, show W.lo + z.nEsc + 98409 = W.lo + 98409 + z.nEsc by omega]; exact L3
   · refine .jmp (done _ I ⟨by same, ?_, fun i hi => L i (by omega), by dsimp only; omega, cx, rfl, hl⟩)
     rw [show pre z l = z1 by rw [← hz1]; simp only [pre, show ¬ 32 < l by omega, ite_false, Nat.add_zero]]; exact M2))
theorem run (v : Sh) (s : St) (M : Mm W src H w N s.m B z) (I : Giv a W src H w N B P z s.r9 s) (f1 : s.f1 = z.pos) (ax : s.ax = W.slo) :
    Run (code v a) W P (code v a .start) s := by
  have ⟨E, ⟨g1, g2, g3, g4, g5, g6, g7⟩, b1, l1, p1, k⟩ := I
  have e0 := E.len; have e00 := E.small; have e1 := E.lits; have e2 := E.st; have ⟨_, _, _, _⟩ := E.top
  have ⟨a1, a2, a3, a4⟩ := E.args
  have e3 := E.sl; have e4 := E.ss
  generalize hl : s.r9 = l at *
  have M1 := fun e (h : e = W.lo + 32873 + z.nLL) => ll_mm E M (by omega) h l (v := min l 33) rfl
  generalize hz1 : ({ z with ll := upd z.ll z.nLL (min l 33), nLL := z.nLL + if l = 0 then 0 else 1 } : Streams) = z1 at M1
  have q1 : z1.nTok = z.nTok ∧ z1.nLL ≤ 32768 ∧ z1.nSym = z.nSym ∧ z1.nEsc = z.nEsc ∧ z1.nRaw = z.nRaw ∧ z1.nLits = z.nLits := by
    subst hz1; refine ⟨rfl, ?_, rfl, rfl, rfl, rfl⟩; dsimp only; split <;> omega
  cases v; cases a with
  | amd64 =>
    lits_head; y1; y1
    refine Run.keep (fun m => Mm W src H w N m B z1) (M1 _ (by om)) fun m M => ?_
    y1; y1
    refine Run.setb' _ rfl rfl fun v hv => ?_
    obtain ⟨cx, v1⟩ : (v = if l = 0 then 0 else 1) ∧ v ≤ 1 := by dsimp only [St.get] at hv; rw [hl] at hv; by_cases c : l = 0 <;> simp [c] at hv ⊢ <;> omega
    dsimp only [St.set, St.get]
    iterate 6 y1
    lits_tail
  | arm64 =>
    lits_head; y1
    refine Run.keep (fun m => Mm W src H w N m B z1) (M1 _ (by om)) fun m M => ?_
    y1
    refine Run.cset' _ rfl fun v hv => ?_
    obtain ⟨cx, v1⟩ : (v = if l = 0 then 0 else 1) ∧ v ≤ 1 := by dsimp only [St.get] at hv; rw [hl] at hv; by_cases c : l = 0 <;> simp [c] at hv ⊢ <;> omega
    dsimp only [St.set, St.get]
    iterate 5 y1
    lits_tail
end Minlz.SimdEnc.Lits
