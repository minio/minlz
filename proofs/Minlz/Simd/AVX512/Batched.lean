import Minlz.Simd.AVX512.Words
/-! From the beginning of a batch to its copies, in all twelve loops. -/
namespace Minlz.Simd.AVX512
open Minlz.Asm Minlz.AMD64
set_option maxHeartbeats 1000000
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {m0 : Nat → Byte} {Q : St → Prop} {c : Chunk} {N k n nr : Nat} {p : Pos} {f d : Bool} {e : Esc} {ρ : Bool}

/-- Whether the loop is for blocks with many escapes, and whether it has the registers and the code for flat blocks: one for differences does not. -/
@[reducible] def many : Esc → Bool | .many => true | _ => false
@[reducible] def fla (f d : Bool) : Bool := f && !d
/-- Which argument `st` is: a loop that checks the room itself has others before it, and so does one for flat blocks. -/
def stArg : Bool → Bool → Nat | true, _ => 8 | false, false => 9 | false, true => 10
/-- What a batch of `n` operations from `k` on, which begin at `p`, leaves for its copies. -/
structure Batched (mn fl dl : Bool) (A : Adrs) (c : Chunk) (N k n : Nat) (p : Pos) (nr : Nat) (s0 s : St) : Prop where
  ax : s.ax = n
  bx : s.bx = A.tok + k
  cx : s.cx = s0.cx
  dx : s.dx = s0.dx
  di : s.di = s0.di
  si : dl = true → s.si = s0.si
  f4 : s.f4 = A.tok + N
  g0 : s.g 0 = (go c k n p).bit
  g2 : s.g 2 = A.ll + (go c k n p).ll
  g3 : s.g 3 = A.sym + (go c k n p).sym
  g4 : s.g 4 = A.raw
  g5 : s.g 5 = nr
  rt : s.rt = A.esc + (if mn then go c k n p else p).esc
  m : s.m = s0.m
  const : Const fl s.zs.z
  got : Ends fl c k n p s.zs.a s.zs
  lens : Lens mn c k n p s.zs.a

set_option maxRecDepth 20000 in
theorem code_batch : ∀ (ρ : Bool) (f d : Bool) (e : Esc), code ρ f d e .batch = if many e then batchM d (fla f d) else batchI d (fla f d) := by
  intro ρ f d e; cases ρ <;> cases e <;> cases f <;> cases d <;> rfl
theorem wid_same {dl : Rs} {s : St} {x y : Nat} : (wid dl s x y).m = s.m ∧ (wid dl s x y).g = s.g ∧ (wid dl s x y).ax = s.ax := by cases dl <;> exact ⟨rfl, rfl, rfl⟩
theorem batched_ok {F : Pos} {s : St} (E : Env W A N F) (H : A.Has m0 c) (K : Kept W m0 s.m) (P : Reads c k n p A.raw nr W s.m) (harr : (if many e then 576 else 320) ≤ 8 * W.arr)
    (hg : ∀ i, i < n → Good c (k + i) (go c k i p)) (hn : n = min (N - k) 64) (hk : k ≤ N) (le : Le (go c k n p) F) (R : Ready (fla f d) A N k p nr s) (hrt : s.rt = A.esc + p.esc)
    (ex : ∀ t, Batched (many e) (fla f d) d A c N k n p nr s t → Asm.Run (code ρ f d e) W Q (code ρ f d e .exec) t) : Asm.Run (code ρ f d e) W Q (code ρ f d e .batch) s := by
  rw [code_batch]
  cases hm : many e with
  | false =>
    rw [hm] at ex harr
    refine batch_ok E H K P harr hn hk le R fun a b c1 zf cf lf zs C G L => ex _ ?_
    cases d <;> exact ⟨rfl, R.bx, rfl, rfl, rfl, (fun h => by first | rfl | cases h), R.f4, rfl, rfl, rfl, R.g4, R.g5, hrt, rfl, C, G, L⟩
  | true =>
    rw [hm] at ex harr
    have harr : 576 ≤ 8 * W.arr := harr
    have n64 := P.n64
    obtain ⟨-, e2, e3, -⟩ := go_batch c k p n
    have l2 := le.sym; rw [e2] at l2
    have r1 : ∀ i, i < N → W.ro (A.tok + i) 1 := fun i hi => E.tok _ _ (by omega) (by omega)
    have r3 : ∀ i, i < F.sym → W.ro (A.sym + i) 1 := fun i hi => E.sym _ _ (by omega) (by omega)
    have b1 := E.bnd (E.tok (A.tok + N) 8 (by omega) (by omega)) (by decide)
    have b3 := E.bnd (E.sym (A.sym + F.sym) 8 (by omega) (by omega)) (by decide)
    simp only [ite_true, batchM]
    refine tok_ok (c := c) (k := k) R.const R.f4 R.bx hn hk (by omega) r1 (fun i hi => (E.byte (i := 0) K (r1 i hi) (by decide)).trans (H.tok i)) fun a b c1 zf cf lf zs C1 z0 z17 _ tk m1 m2 => ?_
    refine many_ok (en := false) (s := { s with ax := n }) E H.ll H.esc K n64 harr (fun h => by cases h) hg le.ll le.esc R.g2 hrt C1 (fun i hi => by rw [tk i hi, BitVec.toNat_ofNat, Nat.mod_eq_of_lt (show toks c k n i < 2 ^ 8 by unfold toks; split <;> omega)]) m1
      fun x y a b c1 zf cf lf zs2 C2 z02 z72 k2 z13 _ L _ => ?_
    refine offs_ok (B := A.sym) (R := A.raw) (nr := nr) (a0 := zs2.a)
      (s := wid d { setg { s with ax := n } 2 (A.ll + (go c k n p).ll) with rt := A.esc + (go c k n p).esc } x y) (by rw [wid_same.1]; exact P) (by rw [wid_same.2.1]; exact R.g4) (by rw [wid_same.2.1]; exact R.g5)
      (by rw [wid_same.2.2]) (by omega) (by rw [wid_same.2.1]; exact R.g3) (by rw [wid_same.2.1]; exact R.g0) (by omega) (fun i hi => r3 _ (by omega))
      (fun i hi => (congrFun wid_same.1 _).trans ((E.byte (i := 0) K (r3 _ (by omega)) (by decide)).trans (H.sym _))) (fun a b c1 zf cf lf zs3 C3 G => ex _ ?_)
      C2 (fun i hi => by rw [k2.1]; exact m2 i hi) (fun h => by rw [z13 h]; exact tk) (fun i hi => by rw [z02, z0]; exact R.last i hi) (by rw [z72, z02, z17, z0]) rfl
    rw [← e2, ← e3]
    have G' : Ends (fla f d) c k n p zs3.a zs3 := ⟨G.last, G.most, G.arr, fun _ _ => rfl⟩
    have L' := L.of n64 G.rest
    cases d <;> exact ⟨rfl, R.bx, rfl, rfl, rfl, (fun h => by first | rfl | cases h), R.f4, rfl, rfl, rfl, R.g4, R.g5, rfl, rfl, C3, G', L'⟩
end Minlz.Simd.AVX512
