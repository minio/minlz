import Minlz.TCB.Go.Simd
import Minlz.Go.Simd.CountCalls
import Minlz.AMD64.Simd
import Minlz.AMD64.Simd512
import Minlz.ARM64.Simd
/-! # The loops that check the room themselves, as Go calls them

The contract of `simdRunChunk`, which go2lean assumes, from the theorems about the `simdRun…` loops, and from what is **trusted** in its place: `simdRunChunk.IsAsm`. -/
open Go2Lean Std.WP
open VG (Mem Addr)
open Minlz (Cpu)

namespace Minlz
open Simd
/-- What a call leaves, if Go code has seen to that. -/
theorem RunRan.done {a : Run.Call} {P : Addr} {m m' : Mem} (r : RunRan a P m m') (f : a.Fine m) : ∃ rd wr fr low tabs, Run.Pre m rd wr fr low P a tabs ∧ Run.Done m m' fr P a ∧
    ∀ r ∈ fr, ∀ x : Addr, r.Contains x 1 → P.toNat - low ≤ x.toNat ∧ x.toNat < P.toNat := by
  cases r with
  | avx2 esc l e s p T q => subst l; subst e; exact ⟨_, _, _, _, _, p f, (q _ (AMD64.simdRun_vg _ a esc (p f) T s)).1, frame_low (by unfold AMD64.runLay; split <;> decide) s⟩
  | avx512 esc l e s p T q => subst l; subst e; exact ⟨_, _, _, _, _, p f, (q _ (AMD64.simdRun512_vg _ a esc (p f) T f.2.2 s)).1, frame_low (by cases esc <;> decide) s⟩
  | neon e s p T q => subst e; exact ⟨_, _, _, _, _, p f, (q _ (ARM64.simdRun_vg _ a (p f) T s)).1, fun _ h => by cases h⟩
end Minlz

namespace minlz
open Minlz.Simd (Part Chunk Pos chunkAt upto Alike Le Counted total one TokOk LLOk SymOk)
open Minlz.Simd.Count.Record (nums nums_eq)
/-! ### Positions -/
section
variable {d : simdChunk} {c c' : Chunk} {l : Nat → Minlz.Block.Byte}
/-- Without entries, the operations of a SIMD block with a phrase book are those of one without. -/
theorem plain_go {b : Minlz.Simd.Ent.Book} : ∀ {n k : Nat} {p : Pos}, (∀ j, j < n → (c.tok (k + j)).toNat < 136) → Minlz.Simd.Ent.go b c k n p = Minlz.Simd.go c k n p
  | 0, _, _, _ => rfl
  | n + 1, k, p, h => by
    rw [Minlz.Simd.Ent.go, Minlz.Simd.go, show Minlz.Simd.Ent.adv b c (c.tok k).toNat p = Minlz.Simd.adv c (c.tok k).toNat p from ite_eq_left (h 0 (by omega))]
    exact plain_go fun j hj => by have := h (j + 1) (by omega); rwa [show k + (j + 1) = k + 1 + j by omega] at this
theorem plain_ents (pl : plain (some d)) (k : Int64) (h : k.toInt ≤ d.tok.data.size) : entsTo (some d) k = 0 := by
  rw [entsTo_eq]; refine congrArg _ (List.countP_eq_zero.2 fun j hj => ?_)
  have := plain_at pl (show j < d.tok.data.size by have := List.mem_range.1 hj; omega)
  simp only [decide_eq_true_eq]; omega
/-- Where operation `i` of a chunk without entries is, in numbers of the contracts. -/
theorem upto_words (cn : counted (some d)) (v : valid (some d)) (pl : plain (some d)) (i : Nat) (hi : i ≤ d.tok.data.size) : let q := upto (d.chunk l) i; let k := Int64.ofNat i
    (q.ll : Int) = litsTo (some d) k ∧ (q.sym : Int) = offsTo (some d) k ∧ (q.esc : Int) = escsTo (some d) k ∧ (q.bit : Int) = bitsTo (some d) k ∧ (q.lit : Int) = readTo (some d) k ∧ (q.len : Int) = lenTo (some d) k := by
  have w := words (lits := l) (b := fun _ => []) cn v (fun _ => by simp) 1 i hi
  rw [plain_go fun j hj => by rw [Nat.zero_add]; exact plain_at pl (by omega)] at w
  have e := plain_ents pl (Int64.ofNat i) (by rw [Int64.toInt_ofNat_of_lt (by have := d.tok.size_lt; omega)]; omega)
  obtain ⟨w1, w2, w3, w4, w5, w6, w7⟩ := w
  rw [e, Int.mul_zero, Int.add_zero] at w7
  exact ⟨w1, w2, w3, w4, w5, Int.le_antisymm w7 w6⟩
theorem of_nat {k : Int64} (h : 0 ≤ k.toInt) : Int64.ofNat k.toInt.toNat = k := by
  refine Int64.toInt_inj.1 ?_; rw [Int64.toInt_ofNat_of_lt (by have := Int64.toInt_lt k; omega)]; omega
variable {m : Mem} {p : Place} {pl : Addr}
/-- The chunk that is in memory. -/
abbrev Place.chunk (p : Place) (m : Mem) (d : simdChunk) (pl : Addr) : Chunk := chunkAt m d.flat d.delta p.tok p.ll p.offc p.esc p.raw pl
theorem Rec.alike (r : Rec m p d) (cn : counted (some d)) (v : valid (some d)) (pn : plain (some d)) (z : padded (some d)) :
    Alike (d.chunk (p.chunk m d pl).lits) (p.chunk m d pl) d.tok.data.size (upto (d.chunk (p.chunk m d pl).lits) d.tok.data.size) := by
  have w := upto_words (l := (p.chunk m d pl).lits) cn v pn d.tok.data.size (Nat.le_refl _)
  obtain ⟨_, e, c⟩ := cn; cases e; obtain ⟨_, e, z⟩ := z; cases e
  dsimp only at c w
  exact ⟨rfl, rfl, fun i hi => r.tok.bytes i hi, fun i hi => r.ll.bytes i (by omega), fun i hi => r.offc.bytes i (by omega), fun i hi => r.esc.bytes i (by omega), fun i hi => r.raw.bytes i (by omega), fun _ _ => rfl⟩
theorem Rec.upto (r : Rec m p d) (cn : counted (some d)) (v : valid (some d)) (pn : plain (some d)) (z : padded (some d)) (i : Nat) (hi : i ≤ d.tok.data.size) :
    Minlz.Simd.upto (p.chunk m d pl) i = Minlz.Simd.upto (d.chunk (p.chunk m d pl).lits) i :=
  ((r.alike cn v pn z).go (k := 0) (by omega) (Minlz.Simd.upto_le hi)).1

/-! ### The contract -/
theorem Four.at {m : Mem} {a : Addr} {s : Slice Int64} (h : Four m a s) : s.data.size = 4 ∧ m.readW a 64 = (s.data[0]!).toBitVec ∧ m.readW (a + 8) 64 = (s.data[1]!).toBitVec ∧ m.readW (a + 16) 64 = (s.data[2]!).toBitVec ∧
    m.readW (a + 24) 64 = (s.data[3]!).toBitVec := by
  have h0 := h.2 0 (by decide)
  rw [Nat.mul_zero, BitVec.add_zero] at h0
  exact ⟨h.1, h0, h.2 1 (by decide), h.2 2 (by decide), h.2 3 (by decide)⟩
theorem Good_last {c : Chunk} {k : Nat} {q : Pos} (g : Minlz.Simd.Good c k q) (h : q.last < 2 ^ 32 ∧ 0 < q.last) : (Minlz.Simd.adv c (c.tok k).toNat q).last < 2 ^ 32 ∧ 0 < (Minlz.Simd.adv c (c.tok k).toNat q).last := by
  show Minlz.Simd.offset _ _ _ < _ ∧ 0 < Minlz.Simd.offset _ _ _
  unfold Minlz.Simd.offset; split
  · exact h
  · have g := g.sym (by omega)
    have a := Minlz.Simd.symBase_lt g.2; have b := Minlz.Simd.symBase_pos g.1 g.2
    have := Minlz.Simd.bits_lt c.raw q.bit (Minlz.Simd.symBits (c.sym q.sym).toNat)
    have := Nat.pow_le_pow_right (show 2 > 0 by decide) a.2
    omega
/-- The repeat offset stays one that a loop takes. -/
theorem Goods_last {c : Chunk} : ∀ {n k : Nat} {q : Pos}, (∀ i, i < n → Minlz.Simd.Good c (k + i) (Minlz.Simd.go c k i q)) → q.last < 2 ^ 32 ∧ 0 < q.last →
    (Minlz.Simd.go c k n q).last < 2 ^ 32 ∧ 0 < (Minlz.Simd.go c k n q).last
  | 0, _, _, _, h => h
  | n + 1, k, q, g, h => by
    rw [Minlz.Simd.go]
    exact Goods_last (fun i hi => by have := g (i + 1) (by omega); rwa [show k + (i + 1) = k + 1 + i by omega] at this) (Good_last (g 0 (by omega)) h)
variable {m m' : Mem} {p : Place} {d d' : simdChunk}
theorem word_eq {a : Addr} (ha : a.toNat + 8 < 2 ^ 64) (h : ∀ x : Addr, a.toNat ≤ x.toNat → x.toNat < a.toNat + 8 → m' x = m x) : m'.readW a 64 = m.readW a 64 := by
  refine BitVec.eq_of_toNat_eq ?_
  rw [← Minlz.Asm.flat_arg (mem := m') (A := a) rfl (n := a.toNat) (by simp) rfl, ← Minlz.Asm.flat_arg (mem := m) (A := a) rfl (n := a.toNat) (by simp) rfl]
  exact Minlz.Asm.le_congr fun j hj => h _ (by bv_omega) (by bv_omega)
theorem Ns_le (d : simdChunk) (i : Nat) : Ns d i ≤ 1000 * i := by
  have u : ∀ x : UInt8, x.toNat ≤ 255 := fun x => by have := UInt8.toNat_lt x; omega
  have a := sm_le (f := fun k => if (d.tok.data[k]!).toNat < 136 then (d.tok.data[k]!).toNat / 4 else 0) (b := 33) (fun k => by split <;> omega) i
  have b := sm_le (f := fun k => (d.ll.data[k]!).toNat) (b := 255) (fun k => u _) (Ls d i)
  have c := sm_le (f := fun k => (d.esc.data[k]!).toNat) (b := 255) (fun k => u _) (Gs d i)
  have l := Ls_le (d := d) (i := i)
  have g : Gs d i ≤ i + Ls d i := by
    have x : (List.range i).countP (fun k => (d.tok.data[k]!).toNat / 4 = 33) ≤ i := by simpa using List.countP_le_length (l := List.range i) (p := fun k => decide ((d.tok.data[k]!).toNat / 4 = 33))
    have y : Es d (Ls d i) ≤ Ls d i := by simpa [Es] using List.countP_le_length (l := List.range (Ls d i)) (p := fun k => decide (32 < (d.ll.data[k]!).toNat))
    unfold Gs; omega
  unfold Ns; omega
/-- The counts in the record are what a loop takes them for. -/
theorem Rec.counts (r : Rec m p d) {pl : Addr} (ft : Fits d) (cn : counted (some d)) (t : d.counted.toInt = 15 → tallied (some d)) (h : nums m p.c 224 = 15) :
    Counted (p.chunk m d pl) d.tok.data.size (nums m p.c) := by
  have z1 : d.tok.data.size ≤ 2 ^ 40 := ft.2 _ (by simp)
  have z2 : d.ll.data.size ≤ 2 ^ 40 := ft.2 _ (by simp)
  have z3 : d.offc.data.size ≤ 2 ^ 40 := ft.2 _ (by simp)
  have z4 : d.esc.data.size ≤ 2 ^ 40 := ft.2 _ (by simp)
  have e := r.num 224 (by decide)
  have e15 : d.counted.toInt = 15 := (to_int (n := 15) (by rw [← h, e]; rfl) (by decide))
  obtain ⟨_, q, t1, t2, t3, t4, t5, t6, t7, t8, t9, t10, t11⟩ := t e15; cases q
  obtain ⟨_, q, c1, c2, c3, c4, c5, c6, c7⟩ := cn; cases q
  have N : ∀ k ∈ fields, ∀ x : Nat, (d.num k).toInt = x → nums m p.c k = x := fun k hk x hx => by
    have := toInt_nonneg (x := d.num k) (by omega); rw [r.num k hk]; omega
  have l1 : litsTo (some d) (Int64.ofNat d.tok.data.size) = litsIn d.tok (Int64.ofNat d.tok.data.size) := rfl
  have l2 : offsTo (some d) (Int64.ofNat d.tok.data.size) = offsIn d.tok (Int64.ofNat d.tok.data.size) := rfl
  have l3 : escsTo (some d) (Int64.ofNat d.tok.data.size) = escsIn d.tok (Int64.ofNat d.tok.data.size) + longIn d.ll d.cLit := by rw [longIn, t5]; rfl
  have bt : ∀ i, i < d.tok.data.size → (p.chunk m d pl).tok i = (d.tok.data[i]!).toBitVec := r.tok.bytes
  obtain ⟨L, hL⟩ : ∃ L : Nat, d.cLit.toInt = L := ⟨_, t5⟩
  obtain ⟨O, hO⟩ : ∃ O : Nat, d.cOff.toInt = O := ⟨_, t6⟩
  obtain ⟨E, hE⟩ : ∃ E : Nat, d.cEsc.toInt = E := ⟨d.cEsc.toInt.toNat, by rw [longIn] at t7; rw [escsIn] at t7; omega⟩
  have n168 := N 168 (by decide) L hL; have n176 := N 176 (by decide) O hO; have n184 := N 184 (by decide) E hE
  have bl : ∀ i, i < L → (p.chunk m d pl).ll i = (d.ll.data[i]!).toBitVec := fun i hi => r.ll.bytes i (by omega)
  have bo : ∀ i, i < O → (p.chunk m d pl).sym i = (d.offc.data[i]!).toBitVec := fun i hi => r.offc.bytes i (by omega)
  have be : ∀ i, i < E → (p.chunk m d pl).esc i = (d.esc.data[i]!).toBitVec := fun i hi => r.esc.bytes i (by omega)
  have lg : longIn d.ll d.cLit = (total (one (· = 33)) (p.chunk m d pl).ll L : Nat) := by
    rw [longIn, hL, Int.toNat_natCast, count_eq _ bl]
    refine congrArg _ (List.countP_congr fun k hk => ?_)
    have a := (t2 k (by have := List.mem_range.1 hk; omega)).2
    simp only [decide_eq_true_eq]; omega
  have M : TokOk (p.chunk m d pl).tok d.tok.data.size := fun i hi => by rw [bt i hi]; exact Nat.le_of_lt_succ (t1 i hi)
  refine ⟨⟨M, by rw [n168]; exact fun i hi => by rw [bl i hi]; exact t2 i (by omega), by rw [n176]; exact fun i hi => by rw [bo i hi]; exact t3 i (by omega)⟩, N 160 (by decide) _ ?_, n168.trans ?_, n176.trans ?_, n184.trans ?_,
    (N 192 (by decide) _ (t8.trans lg)).trans (by rw [n168]), (N 200 (by decide) _ ?_).trans rfl, (N 208 (by decide) _ ?_).trans rfl, (N 216 (by decide) _ ?_).trans rfl⟩
  · show d.cOut.toInt = _
    rw [t4, matchIn, nat_len, total_eq _ bt]
    refine congrArg _ (congrArg _ (List.map_congr_left fun k hk => ?_))
    exact ite_eq_left (t1 k (List.mem_range.1 hk))
  · refine Int.ofNat.inj (hL.symm.trans ?_); show d.cLit.toInt = _; rw [t5, litsIn, nat_len, count_eq _ bt]; rfl
  · refine Int.ofNat.inj (hO.symm.trans ?_); show d.cOff.toInt = _; rw [t6, offsIn, nat_len, count_eq _ bt]
    refine congrArg _ (List.countP_congr fun k hk => ?_)
    have a : _ < 136 := t1 k (List.mem_range.1 hk)
    simp only [decide_eq_true_eq]; omega
  · refine Int.ofNat.inj (hE.symm.trans ?_); show d.cEsc.toInt = _; rw [t7, lg, n168, escsIn, nat_len, count_eq _ bt]; rfl
  · show d.cSumLL.toInt = _; rw [t9, sumIn, hL, Int.toNat_natCast, n168, total_eq _ bl]; rfl
  · show d.cSumEsc.toInt = _; rw [t10, sumIn, hE, Int.toNat_natCast, n184, total_eq _ be]; rfl
  · show d.cBits.toInt = _; rw [t11, symBitsIn, hO, Int.toNat_natCast, n176, total_eq _ bo, sum_cast]
    exact congrArg _ (List.map_congr_left fun k hk => (symBits_eq (t3 k (by have := List.mem_range.1 hk; omega)).2).symm)
/-- What a loop writes besides the record is not part of the chunk. -/
theorem Mine.apart {a : Minlz.Simd.Run.Call} {P : Addr} {rd wr fr : List VG.Region} {low : Nat} {tabs : List (Addr × Nat)} (pr : Minlz.Simd.Run.Pre m rd wr fr low P a tabs)
    (hf : ∀ r ∈ fr, ∀ x : Addr, r.Contains x 1 → P.toNat - low ≤ x.toNat ∧ x.toNat < P.toNat) (e : a.c = p.c ∧ a.tok = p.tok ∧ a.ll = p.ll ∧ a.offc = p.offc ∧ a.esc = p.esc ∧ a.raw = p.raw)
    (hc : d.tok.data.size ≤ a.cap.tok ∧ d.ll.data.size ≤ a.cap.ll ∧ d.offc.data.size ≤ a.cap.sym ∧ d.esc.data.size ≤ a.cap.esc ∧ d.raw.data.size ≤ a.cap.raw) {x : Addr} (h : Mine p d x) :
    ¬ (⟨a.dst, a.dlen⟩ : VG.Region).Contains x 1 ∧ ¬ (⟨a.st, 32⟩ : VG.Region).Contains x 1 ∧ ¬ (⟨P + 72, 8⟩ : VG.Region).Contains x 1 ∧ ∀ r ∈ fr, ¬ r.Contains x 1 := by
  obtain ⟨e1, e2, e3, e4, e5, e6⟩ := e
  have dhi := pr.dhi; have shi := pr.shi; have phi := pr.phi; have plo := pr.plo; have dc := pr.dc; have sc := pr.sc; have cP := pr.cP; have chi := pr.chi
  simp only [Minlz.Simd.Apart] at dc sc
  have g : (∀ y ∈ [(x.toNat, x.toNat)], True) → (¬ (a.dst.toNat ≤ x.toNat ∧ x.toNat < a.dst.toNat + a.dlen) ∧ ¬ (a.st.toNat ≤ x.toNat ∧ x.toNat < a.st.toNat + 32) ∧ ¬ (P.toNat - low ≤ x.toNat ∧ x.toNat < P.toNat + 80)) →
      ¬ (⟨a.dst, a.dlen⟩ : VG.Region).Contains x 1 ∧ ¬ (⟨a.st, 32⟩ : VG.Region).Contains x 1 ∧ ¬ (⟨P + 72, 8⟩ : VG.Region).Contains x 1 ∧ ∀ r ∈ fr, ¬ r.Contains x 1 := fun _ ⟨h1, h2, h3⟩ => by
    refine ⟨?_, ?_, ?_, fun r hr hx => ?_⟩
    · simp only [VG.Region.Contains]; bv_omega
    · simp only [VG.Region.Contains]; bv_omega
    · simp only [VG.Region.Contains]; bv_omega
    · have := hf r hr x hx; omega
  refine g (fun _ _ => trivial) ?_
  rcases h with h | ⟨b, hb, h⟩
  · rw [← e1] at h; omega
  · obtain ⟨n, hn, hm⟩ : ∃ n, b.2.data.size ≤ n ∧ (b.1, n) ∈ a.bufs ++ tabs := by
      simp only [List.mem_cons, List.not_mem_nil, or_false] at hb
      rcases hb with rfl | rfl | rfl | rfl | rfl
      · exact ⟨_, hc.1, by simp [Minlz.Simd.Run.Call.bufs, ← e2]⟩
      · exact ⟨_, hc.2.1, by simp [Minlz.Simd.Run.Call.bufs, ← e3]⟩
      · exact ⟨_, hc.2.2.1, by simp [Minlz.Simd.Run.Call.bufs, ← e4]⟩
      · exact ⟨_, hc.2.2.2.1, by simp [Minlz.Simd.Run.Call.bufs, ← e5]⟩
      · exact ⟨_, hc.2.2.2.2, by simp [Minlz.Simd.Run.Call.bufs, ← e6]⟩
    have b1 := pr.bd _ hm; have b2 := pr.bs _ hm; have b3 := pr.bP _ hm
    simp only [Minlz.Simd.Apart] at b1 b2 b3; omega
/-- A chunk after a loop: only `cut` can have changed. -/
theorem Rec.recut (r : Rec m p d) (r' : Rec m' p d') (o : Only m m' p d [232, 240, 248, 256]) : d' = { d with cut := d'.cut } := by
  obtain ⟨⟨s1, s2, s3, s4, s5, s6, s7⟩, nk⟩ := r.eq r' o (by decide)
  have n1 : d'.nLL = d.nLL := nk 120 (by decide) (by decide); have n2 : d'.nOff = d.nOff := nk 128 (by decide) (by decide); have n3 : d'.nEsc = d.nEsc := nk 136 (by decide) (by decide)
  have n4 : d'.bits = d.bits := nk 144 (by decide) (by decide); have n5 : d'.cOut = d.cOut := nk 160 (by decide) (by decide); have n6 : d'.cLit = d.cLit := nk 168 (by decide) (by decide)
  have n7 : d'.cOff = d.cOff := nk 176 (by decide) (by decide); have n8 : d'.cEsc = d.cEsc := nk 184 (by decide) (by decide); have n9 : d'.cLLEsc = d.cLLEsc := nk 192 (by decide) (by decide)
  have n10 : d'.cSumLL = d.cSumLL := nk 200 (by decide) (by decide); have n11 : d'.cSumEsc = d.cSumEsc := nk 208 (by decide) (by decide); have n12 : d'.cBits = d.cBits := nk 216 (by decide) (by decide)
  have n13 : d'.counted = d.counted := nk 224 (by decide) (by decide)
  rw [← s1, ← s2, ← s3, ← s4, ← s5, ← s6, ← s7, ← n1, ← n2, ← n3, ← n4, ← n5, ← n6, ← n7, ← n8, ← n9, ← n10, ← n11, ← n12, ← n13]
/-- The operations `k` to `K` of the chunk in memory: where they end, in numbers of the contracts, that their values are valid, and that the repeat offset stays one that a loop takes. -/
theorem Rec.between (r : Rec m p d) {pl : Addr} (cn : counted (some d)) (v : valid (some d)) (pn : plain (some d)) (z : padded (some d)) {k K : Nat} (hk : k ≤ K) (hK : K ≤ d.tok.data.size) (len lit last : Nat)
    (hl : last < 2 ^ 32 ∧ 0 < last) : let F := Minlz.Simd.go ((p.chunk m d pl).from k) 0 (K - k) (Minlz.Simd.start (p.chunk m d pl) k len lit last)
    (F.len : Int) = len + lenTo (some d) (Int64.ofNat K) - lenTo (some d) (Int64.ofNat k) ∧ (F.lit : Int) = lit + readTo (some d) (Int64.ofNat K) - readTo (some d) (Int64.ofNat k) ∧ (F.last < 2 ^ 32 ∧ 0 < F.last) ∧
      ((F.ll : Int) = litsTo (some d) (Int64.ofNat K) ∧ (F.sym : Int) = offsTo (some d) (Int64.ofNat K) ∧ (F.esc : Int) = escsTo (some d) (Int64.ofNat K) ∧ (F.bit : Int) = bitsTo (some d) (Int64.ofNat K)) ∧
      ∀ i, i < K - k → Minlz.Simd.Good ((p.chunk m d pl).from k) (0 + i) (Minlz.Simd.go ((p.chunk m d pl).from k) 0 i (Minlz.Simd.start (p.chunk m d pl) k len lit last)) := by
  have U := fun i hi => r.upto (pl := pl) cn v pn z i hi
  have W := fun i hi => upto_words (l := (p.chunk m d pl).lits) cn v pn i hi
  have w1 := W k (by omega); have w2 := W K hK
  dsimp only at w1 w2
  rw [← U k (by omega)] at w1; rw [← U K hK] at w2
  obtain ⟨b0, b1, b2⟩ := Minlz.Simd.between (c := p.chunk m d pl) hk len lit last
  have G : ∀ i, i < K - k → Minlz.Simd.Good ((p.chunk m d pl).from k) (0 + i) (Minlz.Simd.go ((p.chunk m d pl).from k) 0 i (Minlz.Simd.start (p.chunk m d pl) k len lit last)) := fun i hi => by
    have s := (Minlz.Simd.between (c := p.chunk m d pl) (k := k) (K := k + i) (by omega) len lit last).1
    rw [Nat.add_sub_cancel_left] at s
    have w := W (k + i) (by omega); have w' := W (k + i + 1) (by omega)
    dsimp only at w w'
    rw [← U (k + i) (by omega)] at w
    obtain ⟨_, q, v1, v2, v3⟩ := v; cases q
    have pt := plain_at pn (show k + i < d.tok.data.size by omega)
    have cn' := cn
    obtain ⟨_, q, c1, c2, c3, c4, c5, c6, c7⟩ := cn'; cases q
    have e : (Int64.ofNat (k + i)).toInt.toNat = k + i := by rw [Int64.toInt_ofNat_of_lt (by have := d.tok.size_lt; omega), Int.toNat_natCast]
    simp only [litsTo_eq, offsTo_eq, e, nat_len] at w c1 c2 c5 c6
    have m1 := Ls_mono (d := d) (show k + i + 1 ≤ d.tok.data.size by omega); have m2 := Os_mono (d := d) (show k + i + 1 ≤ d.tok.data.size by omega)
    have a1 := Ls_succ (d := d) (i := k + i); have a2 := Os_succ (d := d) (i := k + i)
    have T : (p.chunk m d pl).tok (k + i) = (d.tok.data[k + i]!).toBitVec := r.tok.bytes _ (by omega)
    have T' : (((p.chunk m d pl).from k).tok (0 + i)).toNat = (d.tok.data[k + i]!).toNat := by rw [Nat.zero_add]; exact congrArg BitVec.toNat T
    refine ⟨by rw [T']; omega, fun h => ?_, fun h => ?_⟩
    · rw [T'] at h; rw [ite_eq_left h] at a1
      have j : (Minlz.Simd.upto (p.chunk m d pl) (k + i)).ll = Ls d (k + i) := by omega
      have B : (p.chunk m d pl).ll (Ls d (k + i)) = (d.ll.data[Ls d (k + i)]!).toBitVec := r.ll.bytes _ (by omega)
      rw [s.ll, j, show ((p.chunk m d pl).from k).ll = (p.chunk m d pl).ll from rfl, B]; exact v2 _ (by omega)
    · rw [T'] at h; rw [ite_eq_left ⟨h, pt⟩] at a2
      have j : (Minlz.Simd.upto (p.chunk m d pl) (k + i)).sym = Os d (k + i) := by omega
      have B : (p.chunk m d pl).sym (Os d (k + i)) = (d.offc.data[Os d (k + i)]!).toBitVec := r.offc.bytes _ (by omega)
      rw [s.sym, j, show ((p.chunk m d pl).from k).sym = (p.chunk m d pl).sym from rfl, B]; exact v3 _ (by omega)
  exact ⟨by omega, by omega, Goods_last G hl, ⟨by rw [b0.ll]; exact w2.1, by rw [b0.sym]; exact w2.2.1, by rw [b0.esc]; exact w2.2.2.1, by rw [b0.bit]; exact w2.2.2.2.1⟩, G⟩
/-- The contract of `simdRunChunk`, for a chunk and buffers that Go can have in memory. -/
theorem simdRunChunk.contract (h : simdRunChunk.IsAsm) {dst lits : Slice UInt8} {k0 : Int64} {s : Slice Int64} (ft : Fits d) (z1 : dst.data.size ≤ 2 ^ 40) (z2 : lits.data.size ≤ 2 ^ 41) :
    ⦃ simdRunChunk.Asks dst lits d k0 s ⦄
    simdRunChunk dst lits (some d) k0 (some s)
    ⦃ fun (r, dst', c', st') => (dst'.data.size = dst.data.size ∧ lastOk st' ∧ recut c' (some d)) ∧ (r.toInt = -1 ∧ moved st' (some s) c' 0 0 ∨
      (k0.toInt ≤ r.toInt ∧ r.toInt ≤ d.tok.data.size ∧ ((st'.getD default).data[0]!).toInt ≤ dst.data.size ∧ moved st' (some s) c' k0 r) ∧ (r.toInt = d.tok.data.size ∨ «at» c' r (c'.getD default).cut)) ⦄ := by
  refine Go2Lean.Std.triple_of fun ask => ?_
  have H := h dst lits d k0 s ft z1 z2 ask
  obtain ⟨⟨lo, cn, v, pn, z⟩, ⟨k1, k2⟩, tl, dz, d0, l0, l1⟩ := ask
  have zt : d.tok.data.size ≤ 2 ^ 40 := ft.2 _ (by simp)
  obtain ⟨_, q, s4, o1, o2⟩ := lo; cases q
  obtain ⟨p, pd, pl, ps, P, cap, m, m', r, dst', d', s', ran, ⟨R, hd, hl, F⟩, hcap, e, R', z', _, F', hr⟩ := H
  have F0 := F.at; have F1 := F'.at
  have w2 := toInt_nonneg (x := s.data[2]!) (by omega)
  have hz : (m.readW (ps + 16) 64).toNat < 2 ^ 32 ∧ 0 < (m.readW (ps + 16) 64).toNat := by rw [F0.2.2.2.1]; omega
  have fine : (simdRunChunk.call p pd pl ps dst d k0 cap).Fine m := by
    refine ⟨R.counts ft cn tl, fun hd1 h0 => ?_, hz.1⟩
    have h0 : (m.readW ps 64).toNat = 0 := h0
    rw [F0.2.1] at h0
    have q := hd 0 d0
    rw [show pd + BitVec.ofNat 64 0 = pd by simp] at q
    show m pd = 0
    rw [q]; exact BitVec.eq_of_toNat_eq (dz ⟨hd1, by have := to_int (x := s.data[0]!) (n := 0) h0.symm (by decide); omega⟩)
  obtain ⟨rd, wr, fr, low, tabs, pr, dn, hf⟩ := ran.done fine
  have mine := fun x hx => Mine.apart (p := p) (d := d) (x := x) pr hf ⟨rfl, rfl, rfl, rfl, rfl, rfl⟩ hcap hx
  have shi : ps.toNat + 32 < 2 ^ 48 := pr.shi
  have sP : ps.toNat + 32 + low ≤ P.toNat ∨ P.toNat + 80 ≤ ps.toNat := pr.sP
  have phi := pr.phi
  refine ⟨_, e, ?_⟩
  rcases dn with ⟨K, dn⟩ | ⟨hm, hfr⟩
  · have o : Only m m' p d [232, 240, 248, 256] := fun x hx hS => by
      obtain ⟨a1, a2, a3, a4⟩ := mine x hx
      refine dn.frame x a1 a2 ?_ a3 a4
      have t := R.top
      have := hS 232 (by simp); have := hS 240 (by simp); have := hS 248 (by simp); have := hS 256 (by simp)
      show ¬ (⟨p.c + 232, 32⟩ : VG.Region).Contains x 1
      simp only [VG.Region.Contains] at *; bv_omega
    have E := R.recut R' o
    have kK : k0.toInt.toNat ≤ K := dn.from_
    have Kn : K ≤ d.tok.data.size := dn.to
    have rK : r.toInt = K := to_int (by rw [hr, dn.result, BitVec.toNat_ofNat]; omega) (by omega)
    have rK' : Int64.ofNat K = r := by rw [show K = r.toInt.toNat by omega]; exact of_nat (by omega)
    have k0' : Int64.ofNat k0.toInt.toNat = k0 := of_nat k1
    obtain ⟨b1, b2, b3, -, -⟩ := R.between (pl := pl) cn v pn z kK Kn (m.readW ps 64).toNat (m.readW (ps + 8) 64).toNat (m.readW (ps + 16) 64).toNat hz
    rw [rK', k0'] at b1 b2
    have r1 : (m'.readW ps 64).toNat = _ := dn.ran.len
    have r2 : (m'.readW (ps + 8) 64).toNat = _ := dn.ran.lit
    have r3 : (m'.readW (ps + 16) 64).toNat = _ := dn.ran.last
    have rm : _ ≤ dst.data.size := dn.room
    change (m'.readW ps 64).toNat = (Minlz.Simd.go ((p.chunk m d pl).from k0.toInt.toNat) 0 (K - k0.toInt.toNat) (Minlz.Simd.start (p.chunk m d pl) k0.toInt.toNat (m.readW ps 64).toNat (m.readW (ps + 8) 64).toNat (m.readW (ps + 16) 64).toNat)).len at r1
    change (m'.readW (ps + 8) 64).toNat = (Minlz.Simd.go ((p.chunk m d pl).from k0.toInt.toNat) 0 (K - k0.toInt.toNat) (Minlz.Simd.start (p.chunk m d pl) k0.toInt.toNat (m.readW ps 64).toNat (m.readW (ps + 8) 64).toNat (m.readW (ps + 16) 64).toNat)).lit at r2
    change (m'.readW (ps + 16) 64).toNat = (Minlz.Simd.go ((p.chunk m d pl).from k0.toInt.toNat) 0 (K - k0.toInt.toNat) (Minlz.Simd.start (p.chunk m d pl) k0.toInt.toNat (m.readW ps 64).toNat (m.readW (ps + 8) 64).toNat (m.readW (ps + 16) 64).toNat)).last at r3
    change (Minlz.Simd.go ((p.chunk m d pl).from k0.toInt.toNat) 0 (K - k0.toInt.toNat) (Minlz.Simd.start (p.chunk m d pl) k0.toInt.toNat (m.readW ps 64).toNat (m.readW (ps + 8) 64).toNat (m.readW (ps + 16) 64).toNat)).len ≤ dst.data.size at rm
    rw [← r1] at b1 rm; rw [← r2] at b2; rw [← r3] at b3
    clear r1 r2 r3
    rw [F0.2.1, F1.2.1] at b1; rw [F1.2.1] at rm; rw [F0.2.2.1, F1.2.2.1] at b2; rw [F1.2.2.2.1] at b3
    have le := read_le (c := some d) (show k0.toInt ≤ r.toInt by omega)
    have ub : lenTo (some d) r ≤ 1000 * 2 ^ 40 := by rw [lenTo_eq]; have := Ns_le d r.toInt.toNat; omega
    have i0 : (s'.data[0]!).toInt = (s'.data[0]!).toBitVec.toNat := to_int rfl (by omega)
    have i0' : (s.data[0]!).toInt = (s.data[0]!).toBitVec.toNat := to_int rfl (by omega)
    have i1' := toInt_nonneg l0
    have i1 : (s'.data[1]!).toInt = (s'.data[1]!).toBitVec.toNat := to_int rfl (by omega)
    have i2 : (s'.data[2]!).toInt = (s'.data[2]!).toBitVec.toNat := to_int rfl (by omega)
    have dc : d'.cut.data.size = 4 := R'.cut
    refine ⟨⟨z', ⟨s', rfl, F'.1, by omega, by omega⟩, ⟨d', d, rfl, rfl, E⟩⟩, .inr ⟨⟨by omega, by omega, ?_, ⟨s', s, rfl, rfl, ?_, ?_⟩⟩, ?_⟩⟩
    · show (s'.data[0]!).toInt ≤ _; omega
    · rw [E]; show (s'.data[0]!).toInt = (s.data[0]!).toInt + lenTo (some d) r - lenTo (some d) k0; omega
    · rw [E]; show (s'.data[1]!).toInt = (s.data[1]!).toInt + readTo (some d) r - readTo (some d) k0; omega
    · by_cases l : K < d.tok.data.size
      · obtain ⟨u1, u2, u3, u4⟩ := dn.cut l
        have U := R.upto (pl := pl) cn v pn z K Kn
        have W := upto_words (l := (p.chunk m d pl).lits) cn v pn K Kn
        dsimp only at W
        rw [← U, rK'] at W
        have q1 : nums m' p.c 232 = (Minlz.Simd.upto (p.chunk m d pl) K).ll := u1
        have q2 : nums m' p.c 240 = (Minlz.Simd.upto (p.chunk m d pl) K).sym := u2
        have q3 : nums m' p.c 248 = (Minlz.Simd.upto (p.chunk m d pl) K).esc := u3
        have q4 : nums m' p.c 256 = (Minlz.Simd.upto (p.chunk m d pl) K).bit := u4
        have g1 : litsTo (some d) r ≤ 2 ^ 40 := by rw [litsTo_eq]; have := Ls_le (d := d) (i := r.toInt.toNat); omega
        have g2 : offsTo (some d) r ≤ 2 ^ 40 := by rw [offsTo_eq]; have := Os_le (d := d) (i := r.toInt.toNat); omega
        have g3 : escsTo (some d) r ≤ 2 ^ 42 := by
          rw [escsTo_eq]; have := Gs_mono (d := d) (show r.toInt.toNat ≤ d.tok.data.size by omega); have := (ends cn (by omega)).2.2.2.2.2.2.1; have := ft.2 d.esc (by simp); omega
        have g4 : bitsTo (some d) r ≤ 49 * 2 ^ 40 := by rw [bitsTo_eq]; have := Bs_le (d := d) (i := r.toInt.toNat); omega
        right; rw [E]
        show d'.cut.data.size = 4 ∧ (d'.cut.data[0]!).toInt = litsTo (some d) r ∧ (d'.cut.data[1]!).toInt = offsTo (some d) r ∧ (d'.cut.data[2]!).toInt = escsTo (some d) r ∧ (d'.cut.data[3]!).toInt = bitsTo (some d) r
        exact ⟨dc, (to_int (q1.symm.trans (R'.num 232 (by decide))) (by omega)).trans W.1, (to_int (q2.symm.trans (R'.num 240 (by decide))) (by omega)).trans W.2.1,
          (to_int (q3.symm.trans (R'.num 248 (by decide))) (by omega)).trans W.2.2.1, (to_int (q4.symm.trans (R'.num 256 (by decide))) (by omega)).trans W.2.2.2.1⟩
      · left; omega
  · have o : Only m m' p d [232, 240, 248, 256] := fun x hx _ => by
      obtain ⟨-, -, a3, a4⟩ := mine x hx; exact hfr x a3 a4
    have E := R.recut R' o
    have sm : ∀ x : Addr, ps.toNat ≤ x.toNat → x.toNat < ps.toNat + 32 → m' x = m x := fun x x1 x2 => hfr x (by simp only [VG.Region.Contains]; bv_omega) fun g hg hx => by have := hf g hg x hx; omega
    have es : s' = s := by
      refine slice_ext (F1.1.trans F0.1.symm) fun i hi => ?_
      have b : ∀ j, j < 4 → s'.data[j]! = s.data[j]! := fun j hj => Int64.toBitVec_inj.1 (by
        rw [← F.2 j hj, ← F'.2 j hj]; exact word_eq (by bv_omega) fun x x1 x2 => sm x (by bv_omega) (by bv_omega))
      exact b i (by omega)
    subst es
    refine ⟨⟨z', ⟨s', rfl, F'.1, by omega, by omega⟩, ⟨d', d, rfl, rfl, E⟩⟩, .inl ⟨?_, ⟨s', s', rfl, rfl, by omega, by omega⟩⟩⟩
    rw [← Int64.toInt_toBitVec, hr, hm]; rfl
end
end minlz
