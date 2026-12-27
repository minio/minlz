import Minlz.TCB.Go.SimdEncode
import Minlz.Go.Trusted
import Minlz.AMD64.SimdEncode
import Minlz.ARM64.SimdEncode
/-! # The encoders of SIMD blocks, as Go calls them

The contracts of `callAsm` and `callAsmB`, which go2lean assumes, from the theorems about the encoders, and from what is **trusted** in their place:
`callAsm.IsAsm` and `callAsmB.IsAsm`. The second calls those that also read the tables of a dictionary. Both have an encoder that uses the phrase book for each one that does not. -/
open Go2Lean Std.WP
open VG (Mem Addr)
open Minlz (Cpu)

namespace Minlz.SimdEnc
open Minlz.Asm
open Minlz.Simd (Streams Answer Apart)
theorem RanOn.done {C : Cpu} {f : Fn} {a : Args} {P : Addr} {m m' : Mem} (r : RanOn C f a P m m') (E : Encoder C f) (ok : 8 * (f.lay C).slots ≤ (f.lay C).low) (h : a.Fine f m) :
    ∃ rd wr fr low, Pre m rd wr fr low P f.l f.v (ew f.l f.v) f.tlen a ∧ Done m m' wr P f.l (ew f.l f.v) f.tlen a ∧ ∀ r ∈ fr, ∀ x : Addr, r.Contains x 1 → P.toNat - low ≤ x.toNat ∧ x.toNat < P.toNat := by
  obtain ⟨v, t, rfl, rfl, rfl, p, s, q⟩ := r
  exact ⟨_, _, _, _, p h, (q _ (E v a (p h) s)).1, frame_low ok s⟩
theorem by_parser {p : Int → Prop} (h : p 0 ∧ p 1 ∧ p 2 ∧ p 3 ∧ p 4 ∧ p 5) {k : Int} (k0 : 0 ≤ k) (k5 : k ≤ 5) : p k := by
  obtain ⟨h0, h1, h2, h3, h4, h5⟩ := h
  rcases (show k = 0 ∨ k = 1 ∨ k = 2 ∨ k = 3 ∨ k = 4 ∨ k = 5 by omega) with rfl | rfl | rfl | rfl | rfl | rfl <;> assumption
theorem by_class {p : Int → Int → Prop} (h : (p 1 0 ∧ p 1 1 ∧ p 1 2 ∧ p 1 3) ∧ p 2 0 ∧ p 2 1 ∧ p 2 2 ∧ p 2 3) {k c : Int} (k1 : 1 ≤ k) (k2 : k ≤ 2) (c0 : 0 ≤ c) (c3 : c ≤ 3) : p k c := by
  obtain ⟨⟨h0, h1, h2, h3⟩, h4, h5, h6, h7⟩ := h
  rcases (show k = 1 ∨ k = 2 by omega) with rfl | rfl <;> rcases (show c = 0 ∨ c = 1 ∨ c = 2 ∨ c = 3 by omega) with rfl | rfl | rfl | rfl <;> assumption
/-- What is asked of an encoder here: it is one of those that are proved. -/
structure Proved (f : Fn) : Prop where
  mem : f ∈ encoders
  low : 8 * (f.lay AMD64.cpu).slots ≤ (f.lay AMD64.cpu).low ∧ 8 * (f.lay ARM64.cpu).slots ≤ (f.lay ARM64.cpu).low
theorem asmFn_proved {k : Int} (k0 : 0 ≤ k) (k5 : k ≤ 5) : Proved (asmFn k) ∧ Proved (bookFn k) :=
  by_parser (p := fun k => Proved (asmFn k) ∧ Proved (bookFn k)) ⟨⟨⟨List.mem_of_getElem? (i := 0) rfl, by decide⟩, List.mem_of_getElem? (i := 14) rfl, by decide⟩, ⟨⟨List.mem_of_getElem? (i := 2) rfl, by decide⟩, List.mem_of_getElem? (i := 16) rfl, by decide⟩,
    ⟨⟨List.mem_of_getElem? (i := 4) rfl, by decide⟩, List.mem_of_getElem? (i := 18) rfl, by decide⟩, ⟨⟨List.mem_of_getElem? (i := 1) rfl, by decide⟩, List.mem_of_getElem? (i := 15) rfl, by decide⟩,
    ⟨⟨List.mem_of_getElem? (i := 3) rfl, by decide⟩, List.mem_of_getElem? (i := 17) rfl, by decide⟩, ⟨⟨List.mem_of_getElem? (i := 5) rfl, by decide⟩, List.mem_of_getElem? (i := 19) rfl, by decide⟩⟩ k0 k5
theorem dictFn_proved {k c : Int} (k1 : 1 ≤ k) (k2 : k ≤ 2) (c0 : 0 ≤ c) (c3 : c ≤ 3) : Proved (dictFn k c) ∧ Proved (dictBookFn k c) :=
  by_class (p := fun k c => Proved (dictFn k c) ∧ Proved (dictBookFn k c)) ⟨⟨⟨⟨List.mem_of_getElem? (i := 9) rfl, by decide⟩, List.mem_of_getElem? (i := 23) rfl, by decide⟩, ⟨⟨List.mem_of_getElem? (i := 8) rfl, by decide⟩, List.mem_of_getElem? (i := 22) rfl, by decide⟩,
    ⟨⟨List.mem_of_getElem? (i := 7) rfl, by decide⟩, List.mem_of_getElem? (i := 21) rfl, by decide⟩, ⟨⟨List.mem_of_getElem? (i := 6) rfl, by decide⟩, List.mem_of_getElem? (i := 20) rfl, by decide⟩⟩,
    ⟨⟨List.mem_of_getElem? (i := 13) rfl, by decide⟩, List.mem_of_getElem? (i := 27) rfl, by decide⟩, ⟨⟨List.mem_of_getElem? (i := 12) rfl, by decide⟩, List.mem_of_getElem? (i := 26) rfl, by decide⟩,
    ⟨⟨List.mem_of_getElem? (i := 11) rfl, by decide⟩, List.mem_of_getElem? (i := 25) rfl, by decide⟩, ⟨List.mem_of_getElem? (i := 10) rfl, by decide⟩, List.mem_of_getElem? (i := 24) rfl, by decide⟩ k1 k2 c0 c3
theorem Ran.done {f : Fn} (F : Proved f) {a : Args} {P : Addr} {m m' : Mem} (r : Ran f a P m m') (h : a.Fine f m) :
    ∃ rd wr fr low, Pre m rd wr fr low P f.l f.v (ew f.l f.v) f.tlen a ∧ Done m m' wr P f.l (ew f.l f.v) f.tlen a ∧
      ∀ r ∈ fr, ∀ x : Addr, r.Contains x 1 → P.toNat - low ≤ x.toNat ∧ x.toNat < P.toNat := by
  rcases r with r | r
  · exact r.done (AMD64.simdEncoders_vg _ F.mem) F.low.1 h
  · exact r.done (ARM64.simdEncoders_vg _ F.mem) F.low.2 h
theorem read_congr {m m' : Mem} {x : Addr} {w : Nat} (h : ∀ j, j < w → m' (x + BitVec.ofNat 64 j) = m (x + BitVec.ofNat 64 j)) : (m'.read x w).toNat = (m.read x w).toNat := by
  rw [read_le (fun j => m (x + BitVec.ofNat 64 j)) m' w x 0 fun j hj => by rw [Nat.zero_add]; exact (h j hj).symm, read_le (fun j => m (x + BitVec.ofNat 64 j)) m w x 0 fun j _ => by rw [Nat.zero_add]]
/-- What both theorems say of the answer. -/
theorem Done.both {m m' : Mem} {wr : List VG.Region} {P : Addr} {l : L} {w tlen : Nat} {a : Args} (d : Done m m' wr P l w tlen a) :
    ((streams m a.st).pos ≤ (streams m' a.st).pos ∧ (streams m a.st).nTok ≤ (streams m' a.st).nTok ∧ (streams m' a.st).nTok ≤ 32768) ∧ Simd.Grows (streams m a.st) (streams m' a.st) ∧
      ((answer m' P a.st l.ret).Ok (bytes m a.src a.slen) (streams m' a.st) ∨ l.book = true ∧ (answer m' P a.st l.ret).EntOk a.ent (bytes m a.src a.slen) (streams m' a.st)) := by
  cases h : l.book with
  | false => exact ⟨(d.right h).on, (d.right h).grows, .inl (d.right h).answer⟩
  | true => exact ⟨(d.book h).on, (d.book h).grows, .inr ⟨rfl, (d.book h).answer⟩⟩
end Minlz.SimdEnc

namespace minlz
open Minlz.SimdEnc Minlz.Asm
/-! ### Numbers -/
theorem of_int {x : Int64} {w : BitVec 64} (h : w = x.toBitVec) (p : 0 ≤ x.toInt) : (w.toNat : Int) = x.toInt := by
  subst h; rw [← Int64.toInt_toBitVec] at p ⊢; rw [BitVec.toInt_eq_toNat_cond] at p ⊢; have := x.toBitVec.isLt; split <;> omega
theorem word_toInt {x : Int64} {w : BitVec 64} (h : w = x.toBitVec) (p : w.toNat < 2 ^ 63) : (w.toNat : Int) = x.toInt := by
  subst h; rw [← Int64.toInt_toBitVec, BitVec.toInt_eq_toNat_of_lt (by omega)]
theorem leValue_cons (x : UInt8) (l : List UInt8) : Binary.leValue (x :: l) = x.toNat + 256 * Binary.leValue l := by
  simp only [Binary.leValue, Binary.beValue, List.reverse_cons, List.foldl_append, List.foldl_cons, List.foldl_nil]; omega
theorem read_value {m : Mem} (w : Nat) : ∀ (a : Addr) (f : Nat → UInt8), (∀ j, j < w → m (a + BitVec.ofNat 64 j) = (f j).toBitVec) → (m.read a w).toNat = Binary.leValue ((List.range w).map f) := by
  intro a f h
  rw [read_le (fun j => (f j).toBitVec) m w a 0 fun j hj => by rw [Nat.zero_add]; exact (h j hj).symm]
  have : ∀ (w n : Nat), le (fun j => (f j).toBitVec) n w = Binary.leValue ((List.range w).map fun j => f (n + j)) := by
    intro w
    induction w with
    | zero => intro n; simp only [le]; rfl
    | succ w ih =>
      intro n
      rw [le_succ, ih, List.range_succ_eq_map, List.map_cons, leValue_cons, List.map_map]
      simp only [Nat.add_zero, UInt8.toNat_toBitVec]
      congr 4; funext j; simp only [Function.comp, Nat.succ_eq_add_one]; congr 1; omega
  rw [this w 0]; simp only [Nat.zero_add]
/-- What the contract and the theorem say of a table. -/
theorem before_eq {m : Mem} {t : Addr} {tab : Slice UInt8} {k p n : Int64} (h : At m t tab) (k0 : 0 ≤ k.toInt) (k5 : k.toInt ≤ 5) {b : Nat} (e : (b : Int) = max (p.toInt + n.toInt) 1) :
    tabBefore tab k p n ↔ Before m t (ew (asmFn k.toInt).l (asmFn k.toInt).v) tab.data.size b := by
  have w : (if k.toInt < 3 then 4 else 2) = ew (asmFn k.toInt).l (asmFn k.toInt).v := by_parser (p := fun k => (if k < 3 then 4 else 2) = ew (asmFn k).l (asmFn k).v) (by decide) k0 k5
  unfold tabBefore Before
  dsimp only
  rw [w, ← e]
  generalize ew _ _ = w
  refine forall_congr' fun i => imp_congr_right fun hi => ?_
  rw [read_value w _ (fun j => tab.data[w * i + j]!) fun j hj => by rw [BitVec.add_assoc, ← BitVec.ofNat_add]; exact h _ (by omega)]
  exact Int.ofNat_lt
theorem tlen_eq {k : Int64} (k0 : 0 ≤ k.toInt) (k5 : k.toInt ≤ 5) : ((asmFn k.toInt).tlen : Int) = tabSize k := by
  unfold tabSize
  exact by_parser (p := fun k => ((asmFn k).tlen : Int) = (match k with | 0 => 32768 | 1 => 131072 | 2 => 589824 | 3 => 16384 | 4 => 32768 | _ => 147456)) (by decide) k0 k5
/-- The encoder with a phrase book has the same tables of positions. -/
theorem book_same {k : Int} (k0 : 0 ≤ k) (k5 : k ≤ 5) : ew (bookFn k).l (bookFn k).v = ew (asmFn k).l (asmFn k).v ∧ (bookFn k).tlen = (asmFn k).tlen ∧ (asmFn k).l.book = false ∧ (bookFn k).l.book = true :=
  by_parser (p := fun k => ew (bookFn k).l (bookFn k).v = ew (asmFn k).l (asmFn k).v ∧ (bookFn k).tlen = (asmFn k).tlen ∧ (asmFn k).l.book = false ∧ (bookFn k).l.book = true) (by decide) k0 k5
/-! ### The contracts -/
/-- What the two contracts say of the streams before and after a call, for a source of `n` bytes and the result `r`. `T p k` is that every entry of the table is 0 or a position before `p + k`, and `B` that there is a phrase book. -/
def After (s s' : simdStreams) (n : Int) (r : Int64) (T : Int64 → Int64 → Prop) (B : Prop) : Prop :=
  (((counts s' 0 ∧ s.nTok.toInt ≤ s'.nTok.toInt) ∧ s.pos.toInt ≤ s'.pos.toInt) ∧ (s'.rep.toInt ≤ s'.pos.toInt ∨ s'.rep.toInt ≤ 1)) ∧
  (s'.pos.toInt ≤ n ∧ s'.nLits.toInt + n ≤ s'.pos.toInt + (s'.lits.data.size : Int)) ∧ ((0 ≤ r.toInt ∧ r.toInt ≤ 4) ∧ (r.toInt ≠ 1 → r.toInt = 0 ∨ s'.nTok.toInt < 32768)) ∧
  (r.toInt = 1 → (s.pos.toInt < s'.pos.toInt ∧ T s'.pos 0) ∧ (s'.asmSite.toInt = 1 → 2 ≤ s'.pos.toInt)) ∧
  (2 ≤ r.toInt → (s'.pos.toInt ≤ s'.asmBase.toInt ∧ 0 < s'.asmLen.toInt) ∧ s'.asmLen.toInt ≤ n - s'.asmBase.toInt) ∧
  (2 ≤ r.toInt → T s'.asmBase s'.asmLen ∧ (s'.asmSite.toInt = 1 → 2 ≤ s'.asmBase.toInt + s'.asmLen.toInt)) ∧
  (r.toInt = 2 → 0 < s'.asmOff.toInt ∧ s'.asmOff.toInt ≤ s'.asmBase.toInt) ∧ (r.toInt = 3 → s'.rep.toInt ≤ s'.asmBase.toInt) ∧ (r.toInt = 4 → (B ∧ 0 ≤ s'.asmOff.toInt) ∧ s'.asmOff.toInt < 65535)
set_option maxHeartbeats 1000000 in
/-- What an encoder leaves, in the words of the contracts. It changes nothing that it only reads. -/
theorem called {f : Fn} (pf : Proved f) {a : Args} {P b b' : Addr} {m m' : Mem} {r : Int64} {e : asmEncoder} {s' : simdStreams} {src src' : Slice UInt8} {T' : Int64 → Int64 → Prop}
    (ran : Ran f a P m m') (a1 : a.slen = src.data.size) (a2 : a.s0 + e.simdStreams.lits.data.size = src.data.size) (rc : Kept m a.st b e.simdStreams) (b1 : At m a.src src)
    (rc' : Kept m' a.st b' s') (z1 : src'.data.size = src.data.size) (b1' : At m' a.src src') (re : r.toBitVec = m'.readW (P + BitVec.ofNat 64 f.l.ret) 64)
    (ct : counts e.simdStreams 0) (lt : e.simdStreams.nTok.toInt < 32768) (rp : e.simdStreams.rep.toInt ≤ e.simdStreams.pos.toInt ∨ e.simdStreams.rep.toInt ≤ 1)
    (s16 : 16 ≤ (src.data.size : Int)) (s8 : (src.data.size : Int) ≤ 8388608) (ps : e.simdStreams.pos.toInt ≤ src.data.size) (ls : (e.simdStreams.lits.data.size : Int) ≤ src.data.size)
    (nl : e.simdStreams.nLits.toInt + src.data.size ≤ e.simdStreams.pos.toInt + e.simdStreams.lits.data.size) (si : e.simdStreams.asmSite.toInt = 1 → 2 ≤ e.simdStreams.pos.toInt)
    (tb : ∀ x : Nat, (x : Int) = max e.simdStreams.pos.toInt 1 → Before m a.tab (ew f.l f.v) f.tlen x)
    (en : ∀ t ∈ a.tables f.l, ∀ i, i < a.n → (m.read (t.2.base + BitVec.ofNat 64 (4 * i)) 4).toNat < max a.s0 1) (hn : a.tables f.l ≠ [] → ∃ k, 1 ≤ k ∧ k ≤ 32 ∧ a.n = 2 ^ k)
    (bk : f.l.book = true → Minlz.Phrases m a.ent a.dir a.book a.blen ∧ a.ent 65535 = [])
    (hT : ∀ (p n : Int64) (x : Nat), (x : Int) = max (p.toInt + n.toInt) 1 → Before m' a.tab (ew f.l f.v) f.tlen x → T' p n) :
    src' = src ∧ s'.lits.data.size = e.simdStreams.lits.data.size ∧ After e.simdStreams s' src.data.size r T' (f.l.book = true) ∧
      ∀ t ∈ a.only f.l f.v, ∀ i, i < t.2.len → m' (t.2.base + BitVec.ofNat 64 i) = m (t.2.base + BitVec.ofNat 64 i) := by
  obtain ⟨_, _, _, _, _, t0, t1, l0, l1, o0, o1, e0, e1, r0, r1, n0, n1, ac, i0, i1, p0, p1⟩ := ct
  have z0 : (0 : Int64).toInt = 0 := rfl
  rw [z0] at l1 o1 e1 r1
  have W := rc.word; have W' := rc'.word
  simp only [simdStreams.words, List.forall_mem_cons, BitVec.add_zero] at W W'
  obtain ⟨w0, w8, w16, w24, w32, w40, w48, w56, w64, w72, w80, w88, wS, wB, wL, wO, _⟩ := W
  obtain ⟨v0, v8, v16, v24, v32, v40, v48, v56, v64, v72, v80, v88, vS, vB, vL, vO, _⟩ := W'
  -- Before the call.
  have q0 : ((streams m a.st).nTok : Int) = _ := of_int w0 t0
  have q8 : ((streams m a.st).nLL : Int) = _ := of_int w8 l0
  have q16 : ((streams m a.st).nSym : Int) = _ := of_int w16 o0
  have q24 : ((streams m a.st).nEsc : Int) = _ := of_int w24 e0
  have q32 : ((streams m a.st).nRaw : Int) = _ := of_int w32 r0
  have q40 : ((streams m a.st).nLits : Int) = _ := of_int w40 i0
  have q48 : ((streams m a.st).nacc : Int) = _ := of_int w48 n0
  have q56 : (streams m a.st).acc = e.simdStreams.acc.toNat := congrArg BitVec.toNat w56
  have q64 : ((streams m a.st).pos : Int) = _ := of_int w64 p0
  have q72 : ((streams m a.st).rep : Int) = _ := of_int w72 (by omega)
  have F : a.Fine f m := by
    refine ⟨by omega, ⟨by omega, by omega, by omega, by omega, by omega, by omega, by rw [bytes_length]; omega, ⟨by omega, ?_⟩, by omega⟩, by omega, fun g => ?_, ?_, en, hn, bk⟩
    · rw [q56, show (streams m a.st).nacc = e.simdStreams.nacc.toInt.toNat by omega]; exact ac
    · have : e.simdStreams.asmSite.toInt = 1 := by rw [show e.simdStreams.asmSite = 1 from Int64.toBitVec_inj.1 (wS.symm.trans g)]; rfl
      have := si this; omega
    · exact tb _ (by omega)
  obtain ⟨rd, wr, fr, low, pr, dn, fl⟩ := ran.done pf F
  -- After it.
  obtain ⟨f1, f2, f3, f4, f5, f6, f7, ⟨f8, f9⟩, f10, f11⟩ := dn.fit
  obtain ⟨⟨g1, g2, g3⟩, ⟨_, g4⟩, ans⟩ := dn.both
  rw [bytes_length] at f7
  have u0 : ((streams m' a.st).nTok : Int) = _ := word_toInt v0 (Nat.lt_of_le_of_lt f1 (by decide))
  have u8 : ((streams m' a.st).nLL : Int) = _ := word_toInt v8 (Nat.lt_of_le_of_lt (Nat.le_trans f2 f1) (by decide))
  have u16 : ((streams m' a.st).nSym : Int) = _ := word_toInt v16 (Nat.lt_of_le_of_lt (Nat.le_trans f3 f1) (by decide))
  have u24 : ((streams m' a.st).nEsc : Int) = _ := word_toInt v24 (show (streams m' a.st).nEsc < _ by omega)
  have u32 : ((streams m' a.st).nRaw : Int) = _ := word_toInt v32 (show (streams m' a.st).nRaw < _ by omega)
  have u40 : ((streams m' a.st).nLits : Int) = _ := word_toInt v40 (show (streams m' a.st).nLits < _ by omega)
  have u48 : ((streams m' a.st).nacc : Int) = _ := word_toInt v48 (show (streams m' a.st).nacc < _ by omega)
  have u56 : (streams m' a.st).acc = s'.acc.toNat := congrArg BitVec.toNat v56
  have u64 : ((streams m' a.st).pos : Int) = _ := word_toInt v64 (show (streams m' a.st).pos < _ by omega)
  have u72 : ((streams m' a.st).rep : Int) = _ := word_toInt v72 (show (streams m' a.st).rep < _ by omega)
  have lit : s'.lits.data.size = e.simdStreams.lits.data.size := by
    have x := v88.symm.trans ((BitVec.eq_of_toNat_eq ?_).trans w88)
    · have := congrArg BitVec.toNat x; have := rc.lits; have := rc'.lits; simp only [BitVec.toNat_ofNat] at *; omega
    · have dhi := pr.dhi; have us := f.l.used_le.1
      rw [← flat_arg (mem := m') (A := a.st + BitVec.ofNat 64 88) rfl (n := a.st.toNat + 88) (by simp [BitVec.ofNat_add]) rfl, ← flat_arg (mem := m) (A := a.st + BitVec.ofNat 64 88) rfl (n := a.st.toNat + 88) (by simp [BitVec.ofNat_add]) rfl]
      refine le_congr fun j hj => ?_
      have := dn.hdr (8 + j) (by omega)
      simp only [flat, BitVec.ofNat_add, BitVec.ofNat_toNat, BitVec.setWidth_eq, BitVec.add_assoc] at this ⊢
      rw [← BitVec.add_assoc (BitVec.ofNat 64 80)] at this
      exact this
  have keep : ∀ t ∈ a.only f.l f.v, ∀ i, i < t.2.len → m' (t.2.base + BitVec.ofNat 64 i) = m (t.2.base + BitVec.ofNat 64 i) := by
    intro t ht i hi
    have O := pr.only t ht
    refine dn.frame _ fun ⟨x, hx, hc⟩ => ?_
    have h1 := O.ds; have h2 := O.dt; have h3 := O.dl; have h4 := O.dP; have h5 := O.hi; have h6 := pr.phi; have h7 := pr.plo; have h8 := pr.dhi; have h9 := pr.thi; have h10 := pr.lhi
    have ax : (t.2.base + BitVec.ofNat 64 i).toNat = t.2.base.toNat + i := by rw [BitVec.toNat_add, BitVec.toNat_ofNat]; omega
    generalize t.2.base + BitVec.ofNat 64 i = y at *
    rw [pr.wr] at hx
    simp only [List.mem_cons] at hx
    rcases hx with rfl | rfl | rfl | rfl | hx
    · simp only [VG.Region.Contains] at hc; clear h2 h3 h4 h9 h10; bv_omega
    · simp only [VG.Region.Contains] at hc; clear h1 h3 h4 h8 h10; bv_omega
    · simp only [VG.Region.Contains] at hc; clear h1 h2 h4 h8 h9; bv_omega
    · simp only [VG.Region.Contains] at hc; have := f.l.ret_le; clear h1 h2 h3 h8 h9 h10; bv_omega
    · have := fl x hx _ hc; rw [ax] at this; omega
  have same : src' = src := by
    refine slice_ext z1 fun i hi => byte_eq.1 ?_
    rw [← b1' i hi, ← b1 i (by omega)]
    refine dn.frame _ fun ⟨x, hx, hc⟩ => ?_
    have h1 := pr.ds; have h2 := pr.st; have h3 := pr.sl; have h4 := pr.sP; have h5 := pr.shi; have h6 := pr.phi; have h7 := pr.plo; have h8 := pr.dhi; have h9 := pr.thi; have h10 := pr.lhi
    simp only [Minlz.Simd.Apart] at h1 h2 h3
    have ax : (a.src + BitVec.ofNat 64 i).toNat = a.src.toNat + i := by rw [BitVec.toNat_add, BitVec.toNat_ofNat]; omega
    have il : i < a.slen := by omega
    rw [pr.wr] at hx
    simp only [List.mem_cons] at hx
    rcases hx with rfl | rfl | rfl | rfl | hx
    · simp only [VG.Region.Contains] at hc; clear h2 h3 h4 h9 h10; bv_omega
    · simp only [VG.Region.Contains] at hc; clear h1 h3 h4 h8 h10; bv_omega
    · simp only [VG.Region.Contains] at hc; clear h1 h2 h4 h8 h9; bv_omega
    · simp only [VG.Region.Contains] at hc; have := f.l.ret_le; clear h1 h2 h3 h8 h9 h10; bv_omega
    · have := fl x hx _ hc; rw [ax] at this; omega
  subst same
  have cd : (answer m' P a.st f.l.ret).code = r.toBitVec.toNat := congrArg BitVec.toNat re.symm
  generalize hA : answer m' P a.st f.l.ret = A at *
  have sI : s'.asmSite.toInt = 1 → A.site = 1 := fun g => by
    rw [← hA]; show (m'.readW _ 64).toNat = 1; rw [show m'.readW (a.st + 295024) 64 = s'.asmSite.toBitVec from vS, show s'.asmSite = 1 from Int64.toInt_inj.1 g]; rfl
  have aB : A.base = (s'.asmBase.toBitVec).toNat := by rw [← hA]; exact congrArg BitVec.toNat vB
  have aL : A.len = (s'.asmLen.toBitVec).toNat := by rw [← hA]; exact congrArg BitVec.toNat vL
  have aO : A.off = (s'.asmOff.toBitVec).toNat := by rw [← hA]; exact congrArg BitVec.toNat vO
  have T := dn.tab; have S := dn.site
  rw [hA] at T S
  have ct' : counts s' 0 := ⟨rc'.tok, rc'.ll, rc'.offc, rc'.esc, rc'.raw, by omega, by omega, by omega, by rw [z0]; omega, by omega, by rw [z0]; omega, by omega, by rw [z0]; omega, by omega, by rw [z0]; omega, by omega, by omega,
    by rw [← u56, show s'.nacc.toInt.toNat = (streams m' a.st).nacc by omega]; exact f9, by omega, by omega, by omega, by omega⟩
  have tb' : ∀ p n : Int64, 0 < A.code → ((max (A.next (streams m' a.st)) 1 : Nat) : Int) = max (p.toInt + n.toInt) 1 → T' p n := fun p n hc hn => hT _ _ _ hn (T (by omega))
  -- What the answer says, by its number.
  have cases : r.toInt = A.code ∧ (A.code = 0 ∨ (A.code = 1 ∧ (streams m' a.st).nTok = 32768) ∨ (A.code = 2 ∧ (streams m' a.st).nTok < 32768 ∧ (streams m' a.st).pos ≤ A.base ∧ Minlz.Simd.Match (bytes m a.src a.slen) A.base A.len A.off) ∨
      (A.code = 3 ∧ (streams m' a.st).nTok < 32768 ∧ (streams m' a.st).pos ≤ A.base ∧ Minlz.Simd.Match (bytes m a.src a.slen) A.base A.len (streams m' a.st).rep) ∨
      (A.code = 4 ∧ (streams m' a.st).nTok < 32768 ∧ (streams m' a.st).pos ≤ A.base ∧ (0 < A.len ∧ A.base + A.len ≤ a.slen) ∧ f.l.book = true ∧ A.off < 65535)) := by
    have ok : A.Ok (bytes m a.src a.slen) (streams m' a.st) → A.code = 0 ∨ (A.code = 1 ∧ (streams m' a.st).nTok = 32768) ∨ (A.code = 2 ∧ (streams m' a.st).nTok < 32768 ∧ (streams m' a.st).pos ≤ A.base ∧ Minlz.Simd.Match (bytes m a.src a.slen) A.base A.len A.off) ∨
        (A.code = 3 ∧ (streams m' a.st).nTok < 32768 ∧ (streams m' a.st).pos ≤ A.base ∧ Minlz.Simd.Match (bytes m a.src a.slen) A.base A.len (streams m' a.st).rep) := fun ans => by
      unfold Minlz.Simd.Answer.Ok at ans
      split at ans
      · exact .inl (by assumption)
      · exact .inr (.inl ⟨by assumption, ans⟩)
      · exact .inr (.inr (.inl ⟨by assumption, ans⟩))
      · exact .inr (.inr (.inr ⟨by assumption, ans⟩))
      · exact ans.elim
    have all : _ := show A.code = 0 ∨ (A.code = 1 ∧ (streams m' a.st).nTok = 32768) ∨ (A.code = 2 ∧ (streams m' a.st).nTok < 32768 ∧ (streams m' a.st).pos ≤ A.base ∧ Minlz.Simd.Match (bytes m a.src a.slen) A.base A.len A.off) ∨
        (A.code = 3 ∧ (streams m' a.st).nTok < 32768 ∧ (streams m' a.st).pos ≤ A.base ∧ Minlz.Simd.Match (bytes m a.src a.slen) A.base A.len (streams m' a.st).rep) ∨
        (A.code = 4 ∧ (streams m' a.st).nTok < 32768 ∧ (streams m' a.st).pos ≤ A.base ∧ (0 < A.len ∧ A.base + A.len ≤ a.slen) ∧ f.l.book = true ∧ A.off < 65535) from by
      rcases ans with o | ⟨b, o | ⟨c, n, o, p, l, le, _⟩⟩
      · rcases ok o with h | h | h | h
        · exact .inl h
        · exact .inr (.inl h)
        · exact .inr (.inr (.inl h))
        · exact .inr (.inr (.inr (.inl h)))
      · rcases ok o with h | h | h | h
        · exact .inl h
        · exact .inr (.inl h)
        · exact .inr (.inr (.inl h))
        · exact .inr (.inr (.inr (.inl h)))
      · rw [bytes_length] at le; exact .inr (.inr (.inr (.inr ⟨c, n, p, ⟨l, le⟩, b, o⟩)))
    exact ⟨(word_toInt (x := r) rfl (by rcases all with h | ⟨h, _⟩ | ⟨h, _⟩ | ⟨h, _⟩ | ⟨h, _⟩ <;> omega)).symm.trans (by rw [cd]), all⟩
  obtain ⟨re, cases⟩ := cases
  have two : 2 ≤ A.code → (streams m' a.st).pos ≤ A.base ∧ (0 < A.len ∧ A.base + A.len ≤ a.slen) ∧ (A.base : Int) = s'.asmBase.toInt ∧ (A.len : Int) = s'.asmLen.toInt ∧ A.next (streams m' a.st) = A.base + A.len := fun c => by
    have g : (streams m' a.st).pos ≤ A.base ∧ 0 < A.len ∧ A.base + A.len ≤ a.slen := by
      rcases cases with c | ⟨c, _⟩ | ⟨_, _, c, M⟩ | ⟨_, _, c, M⟩ | ⟨_, _, c, l, _⟩
      · omega
      · omega
      · have l := M.le; rw [bytes_length] at l; exact ⟨c, M.pos, l⟩
      · have l := M.le; rw [bytes_length] at l; exact ⟨c, M.pos, l⟩
      · exact ⟨c, l⟩
    exact ⟨g.1, g.2, by rw [aB]; exact word_toInt rfl (by omega), by rw [aL]; exact word_toInt rfl (by omega), ite_eq_left c⟩
  have one : A.code = 1 → A.next (streams m' a.st) = (streams m' a.st).pos := fun c => ite_eq_right (by omega)
  refine ⟨rfl, lit, ⟨⟨⟨⟨ct', by omega⟩, by omega⟩, by omega⟩, ⟨by omega, by rw [lit]; omega⟩, ⟨⟨by omega, by omega⟩, fun c => ?_⟩, fun c => ⟨⟨by omega, ?_⟩, fun g => ?_⟩, fun c => ?_, fun c => ⟨?_, fun g => ?_⟩, fun c => ?_, fun c => ?_, fun c => ?_⟩, keep⟩
  · rcases cases with c | ⟨c, _⟩ | ⟨_, c, _⟩ | ⟨_, c, _⟩ | ⟨_, c, _⟩ <;> omega
  · exact tb' _ _ (by omega) (by rw [one (by omega), z0]; omega)
  · have := S (sI g); rw [one (by omega)] at this; omega
  · obtain ⟨x1, x2, x3, x4, _⟩ := two (by omega); omega
  · obtain ⟨x1, x2, x3, x4, x5⟩ := two (by omega); exact tb' _ _ (by omega) (by rw [x5]; omega)
  · obtain ⟨x1, x2, x3, x4, x5⟩ := two (by omega); have := S (sI g); rw [x5] at this; omega
  · obtain ⟨x1, x2, x3, x4, x5⟩ := two (by omega)
    rcases cases with c | ⟨c, _⟩ | ⟨_, _, _, M⟩ | ⟨c, _⟩ | ⟨c, _⟩
    · omega
    · omega
    · have := M.back; have q : (A.off : Int) = s'.asmOff.toInt := by rw [aO]; exact word_toInt rfl (by omega)
      omega
    · omega
    · omega
  · obtain ⟨x1, x2, x3, x4, x5⟩ := two (by omega)
    rcases cases with c | ⟨c, _⟩ | ⟨c, _⟩ | ⟨_, _, _, M⟩ | ⟨c, _⟩
    · omega
    · omega
    · omega
    · have := M.back; omega
    · omega
  · rcases cases with c | ⟨c, _⟩ | ⟨c, _⟩ | ⟨c, _⟩ | ⟨_, _, _, _, b, o⟩
    · omega
    · omega
    · omega
    · omega
    · have q : (A.off : Int) = s'.asmOff.toInt := by rw [aO]; exact word_toInt rfl (by omega)
      exact ⟨⟨b, by omega⟩, by omega⟩
/-! ### The tables of phrases -/
/-- What the encoder `f` reads of the tables of phrases: as many entries as they have. -/
def Reads (a : Args) (f : Fn) (two : Prop) (pb pbs : Option phraseTab) : Prop := ∀ t, pb = some t → (∃ n, phrases t.buf t.dir n) ∧ (∃ i, (i, (⟨a.pt, 8 * t.t.data.size⟩ : VG.Region)) ∈ a.only f.l f.v) ∧
  (two → ∃ u, pbs = some u ∧ ∃ i, (i, (⟨a.pts, 8 * u.t.data.size⟩ : VG.Region)) ∈ a.only f.l f.v)
section
variable {a : Args} {f : Fn} {two : Prop} {pb pbs pb' pbs' : Option phraseTab} {m m' : Mem}
theorem Reads.none (h : pb = none) : Reads a f two pb pbs := fun t e => by rw [h] at e; cases e
theorem Tables.phrases (T : Tables m m' a two pb pbs pb' pbs') (R : Reads a f two pb pbs) (h : ¬ pb = none) : Minlz.Phrases m a.ent a.dir a.book a.blen ∧ a.ent 65535 = [] := by
  obtain ⟨t, e⟩ := Option.ne_none_iff_exists'.1 h
  obtain ⟨n, ph⟩ := (R t e).1
  obtain ⟨dir, q, z, _⟩ := id ph
  obtain ⟨b, en, S, _⟩ := T.book t dir e q z
  rw [q] at ph
  have B := ph.book S.dir S.text
  rw [b, en]
  exact ⟨B.1, List.length_eq_zero_iff.1 B.2⟩
theorem readW_congr {x : Addr} (h : ∀ j, j < 4 → m' (x + BitVec.ofNat 64 j) = m (x + BitVec.ofNat 64 j)) : m'.readW x 32 = m.readW x 32 := by
  unfold Mem.readW
  exact congrArg _ (BitVec.eq_of_toNat_eq (read_congr h))
/-- Where an entry is in a region that stays as it is. -/
theorem keep_at {x : Addr} {w n i j : Nat} (h : ∀ i, i < w * n → m' (x + BitVec.ofNat 64 i) = m (x + BitVec.ofNat 64 i)) (hi : i < n) (hj : j < w) :
    m' (x + BitVec.ofNat 64 (w * i) + BitVec.ofNat 64 j) = m (x + BitVec.ofNat 64 (w * i) + BitVec.ofNat 64 j) := by
  rw [BitVec.add_assoc, ← BitVec.ofNat_add]
  refine h _ ?_
  have := Nat.mul_le_mul_left w (show i + 1 ≤ n from hi)
  rw [Nat.mul_succ] at this; omega
theorem slots_same {x : Addr} {t t' : Slice UInt64} (h : Slots m x t) (h' : Slots m' x t') (z : t'.data.size = t.data.size) (k : ∀ i, i < 8 * t.data.size → m' (x + BitVec.ofNat 64 i) = m (x + BitVec.ofNat 64 i)) : t' = t :=
  slice_ext z fun i hi => UInt64.toNat_inj.1 (by rw [← h' i hi, ← h i (by omega)]; exact read_congr fun j hj => keep_at k (by omega) hj)
/-- An encoder that writes to nothing that it only reads leaves the tables and the phrase book as they are. -/
theorem Tables.same (T : Tables m m' a two pb pbs pb' pbs') (R : Reads a f two pb pbs) (b : ¬ pb = none → f.l.book = true)
    (keep : ∀ t ∈ a.only f.l f.v, ∀ i, i < t.2.len → m' (t.2.base + BitVec.ofNat 64 i) = m (t.2.base + BitVec.ofNat 64 i)) : pb' = pb ∧ pbs' = pbs := by
  by_cases h : pb = none
  · exact ⟨(T.gone h).trans h.symm, T.one (.inr h)⟩
  obtain ⟨t, e⟩ := Option.ne_none_iff_exists'.1 h
  obtain ⟨⟨n, ph⟩, ⟨_, r1⟩, r2⟩ := R t e
  obtain ⟨dir, q, z, _⟩ := ph
  obtain ⟨bl, _, S, t', dir', e', q', z', y1, y2, S'⟩ := T.book t dir e q z
  have ⟨m1, m2⟩ := a.in_book f.v (b h)
  have k1 := keep _ r1; have k2 := keep _ m1; have k3 := keep _ m2
  dsimp only at k1 k2 k3
  have s1 := slots_same S.tab S'.tab y1 k1
  have s2 : dir' = dir := slice_ext (by omega) fun i hi => UInt32.toBitVec_inj.1 (by
    rw [← S'.dir i (by omega), ← S.dir i (by omega)]; exact readW_congr fun j hj => keep_at (w := 4) (n := 65536) k2 (by omega) hj)
  have s3 : t'.buf = t.buf := slice_ext y2 fun i hi => byte_eq.1 (by rw [← S'.text i hi, ← S.text i (by omega)]; exact k3 i (by omega))
  refine ⟨?_, ?_⟩
  · rw [e', e]; congr 1
    obtain ⟨_, _, _⟩ := t; obtain ⟨_, _, _⟩ := t'
    dsimp only at s1 s2 s3 q q'; subst s1 s2 s3 q q'; rfl
  · by_cases w : two
    · obtain ⟨u, eu, _, r3⟩ := r2 w
      obtain ⟨S2, u', e2, y3, S3⟩ := T.second w t u e eu
      have := slots_same S2 S3 y3 (keep _ r3)
      subst this; rw [e2, eu]
    · exact T.one (.inl w)
end
/-- Goals of `Reads`, for the tables that a level has. -/
macro "reads_ok" : tactic => `(tactic| (
  intro h t e; subst e
  rcases h with h | h
  · cases h
  first
  | (obtain ⟨⟨d, n, q, z, ph⟩, d', n', q', z', _⟩ := h
     cases q; subst q'
     have z := z.trans (show slots _ = ((2 ^ _ : Nat) : Int) from rfl); have z' := z'.trans (show slots _ = ((2 ^ _ : Nat) : Int) from rfl)
     exact ⟨⟨n, ph⟩, ⟨_, by rw [Int.ofNat.inj z]; exact List.mem_append_right _ (List.mem_cons_self ..)⟩, fun _ => ⟨_, rfl, _, by rw [Int.ofNat.inj z']; exact List.mem_append_right _ (List.mem_cons_of_mem _ (List.mem_cons_self ..))⟩⟩)
  | (obtain ⟨d, n, q, z, ph⟩ := h
     cases q
     have z := z.trans (show slots _ = ((2 ^ _ : Nat) : Int) from rfl)
     exact ⟨⟨n, ph⟩, ⟨_, by rw [Int.ofNat.inj z]; exact List.mem_append_right _ (List.mem_cons_self ..)⟩, fun h => absurd h (by decide)⟩)))
theorem indexes.reads {pb pbs : Option phraseTab} {k : Int64} (h : indexes pb pbs k) (k0 : 0 ≤ k.toInt) (k5 : k.toInt ≤ 5) (a : Args) : Reads a (bookFn k.toInt) (k.toInt = 2 ∨ k.toInt = 5) pb pbs := by
  unfold indexes at h
  revert h k0 k5; generalize k.toInt = k; intro h k0 k5; revert h
  refine by_parser (p := fun k => (pb = none ∨ match k with | 0 => indexed pb 13 | 1 => indexed pb 15 | 2 => indexed pb 17 ∧ indexed pbs 14 | 3 => indexed pb 13 | 4 => indexed pb 14 | _ => indexed pb 16 ∧ indexed pbs 13) → Reads a (bookFn k) (k = 2 ∨ k = 5) pb pbs)
    ⟨?_, ?_, ?_, ?_, ?_, ?_⟩ k0 k5 <;> reads_ok
theorem indexesB.reads {pb pbs : Option phraseTab} {k c : Int64} (h : indexesB pb pbs k c) (k1 : 1 ≤ k.toInt) (k2 : k.toInt ≤ 2) (c0 : 0 ≤ c.toInt) (c3 : c.toInt ≤ 3) (a : Args) : Reads a (dictBookFn k.toInt c.toInt) (k.toInt = 2) pb pbs := by
  unfold indexesB at h
  revert h k1 k2 c0 c3; generalize k.toInt = k; generalize c.toInt = c; intro h k1 k2 c0 c3; revert h
  refine by_class (p := fun k c => (pb = none ∨ match k, c with | 1, 0 => indexed pb 9 | 1, 1 => indexed pb 10 | 1, 2 => indexed pb 12 | 1, _ => indexed pb 13 | _, 0 => indexed pb 12 ∧ indexed pbs 9 | _, 1 => indexed pb 13 ∧ indexed pbs 11 | _, 2 => indexed pb 15 ∧ indexed pbs 12 | _, _ => indexed pb 16 ∧ indexed pbs 13) → Reads a (dictBookFn k c) (k = 2) pb pbs)
    ⟨⟨?_, ?_, ?_, ?_⟩, ?_, ?_, ?_, ?_⟩ k1 k2 c0 c3 <;> reads_ok
theorem asmEncoder.callAsm.contract (h : asmEncoder.callAsm.IsAsm) : asmEncoder.callAsm.spec := by
  refine fun e src k tab mo pb pbs => io_triple fun pre w => ?_
  obtain ⟨⟨⟨⟨⟨ne, op⟩, ct⟩, lt⟩, rp⟩, ⟨⟨⟨⟨⟨s16, s8⟩, ps⟩, ls⟩, nl⟩, si⟩, ⟨⟨⟨k0, k5⟩, tz⟩, tb⟩, ix⟩ := pre
  obtain _ | e := e
  · exact absurd rfl ne
  simp only [Option.getD_some, Slice.size] at *
  obtain ⟨a, P, b, b', m, m', r, s', src', tab', pb', pbs', ran, ⟨a1, a2⟩, ⟨rc, b1, b2⟩, eq, ⟨rc', z1, b1', z2, b2', re⟩, T⟩ := h e src k tab mo pb pbs w ⟨op, ct, lt, rp, s16, s8, ps, ls, nl, si⟩ k0 k5 tz tb ix
  have tl := tlen_eq k0 k5
  obtain ⟨y1, y2, y3, y4⟩ := book_same k0 k5
  obtain ⟨F1, F2⟩ := asmFn_proved k0 k5
  have R := ix.reads k0 k5 a
  obtain ⟨n1, n2⟩ := by_parser (p := fun k => a.tables (asmFn k).l = [] ∧ a.tables (bookFn k).l = []) ⟨⟨rfl, rfl⟩, ⟨rfl, rfl⟩, ⟨rfl, rfl⟩, ⟨rfl, rfl⟩, ⟨rfl, rfl⟩, ⟨rfl, rfl⟩⟩ k0 k5
  -- The two encoders have these in common.
  obtain ⟨F, w4, tl, no, bn, R⟩ : let f := if pb = none then asmFn k.toInt else bookFn k.toInt; Proved f ∧ ew f.l f.v = ew (asmFn k.toInt).l (asmFn k.toInt).v ∧ f.tlen = tab.data.size ∧ a.tables f.l = [] ∧
      (f.l.book = true ↔ ¬ pb = none) ∧ Reads a f (k.toInt = 2 ∨ k.toInt = 5) pb pbs := by
    by_cases x : pb = none
    · simp only [ite_eq_left x]; exact ⟨F1, trivial, by omega, n1, by rw [y3]; simp [x], .none x⟩
    · simp only [ite_eq_right x]; exact ⟨F2, y1, by omega, n2, by rw [y4]; simp [x], R⟩
  generalize (if pb = none then asmFn k.toInt else bookFn k.toInt) = f at *
  have z0 : (0 : Int64).toInt = 0 := rfl
  obtain ⟨q1, q2, ⟨c1, c2, c3, c4, c5, c6, c7, c8, c9⟩, q4⟩ := called (T' := tabBefore tab' k) F ran a1 a2 rc b1 rc' z1 b1' re ct lt rp s16 s8 ps ls nl si
    (fun x hx => by rw [tl, w4]; exact (before_eq b2 k0 k5 (by rw [z0]; omega)).1 tb) (fun t ht => by rw [no] at ht; cases ht) (fun h => absurd no h) (fun hb => T.phrases R (bn.1 hb))
    fun p n x hx hb => (before_eq b2' k0 k5 hx).2 (by rw [z2, ← tl, ← w4]; exact hb)
  obtain ⟨t1, t2⟩ := T.same R bn.2 q4
  subst q1 t1 t2
  exact ⟨_, eq, ⟨⟨⟨⟨rfl, by simp only [Slice.size]; rw [z2]⟩, by simp⟩, ⟨s', rfl⟩⟩, by simp only [Option.getD_some, Slice.size]; rw [q2]⟩, c1, c2, c3, c4, c5, c6, c7, c8, fun x => ⟨⟨bn.1 (c9 x).1.1, (c9 x).1.2⟩, (c9 x).2⟩, rfl, rfl⟩

/-! ### With the tables of a dictionary -/
theorem words_before {m : Mem} {a : Addr} {t : Slice UInt32} {p n : Int64} (h : Words m a t) {x : Nat} (e : (x : Int) = max (p.toInt + n.toInt) 1) : wordsBefore t p n ↔ Before m a 4 (4 * t.data.size) x := by
  unfold wordsBefore Before
  constructor
  · intro H i hi
    have := H i (by omega); have := h i (by omega); omega
  · intro H i hi
    have := H i (by omega); have := h i hi; omega
theorem words_same {m m' : Mem} {a : Addr} {t t' : Slice UInt32} (h : Words m a t) (h' : Words m' a t') (z : t'.data.size = t.data.size)
    (k : ∀ i, i < 4 * t.data.size → m' (a + BitVec.ofNat 64 i) = m (a + BitVec.ofNat 64 i)) : t' = t :=
  slice_ext z fun i hi => UInt32.toNat_inj.1 (by rw [← h' i hi, ← h i (by omega)]; exact read_congr fun j hj => keep_at k (by omega) hj)
/-- Which arguments point to the tables of a dictionary. -/
theorem dict_tables {k c : Int} (k1 : 1 ≤ k) (k2 : k ≤ 2) (c0 : 0 ≤ c) (c3 : c ≤ 3) (a : Args) : (∃ i j j', a.tables (dictFn k c).l = (i, ⟨a.dt, 4 * a.n⟩) :: (if k = 1 then [] else [(j, ⟨a.dts, 4 * a.n⟩)]) ∧
    a.tables (dictBookFn k c).l = (j', ⟨a.dt, 4 * a.n⟩) :: (if k = 1 then [] else [(j, ⟨a.dts, 4 * a.n⟩)])) :=
  by_class (p := fun k c => ∃ i j j', a.tables (dictFn k c).l = (i, ⟨a.dt, 4 * a.n⟩) :: (if k = 1 then [] else [(j, ⟨a.dts, 4 * a.n⟩)]) ∧ a.tables (dictBookFn k c).l = (j', ⟨a.dt, 4 * a.n⟩) :: (if k = 1 then [] else [(j, ⟨a.dts, 4 * a.n⟩)]))
    ⟨⟨⟨5, 0, 5, rfl, rfl⟩, ⟨5, 0, 5, rfl, rfl⟩, ⟨5, 0, 5, rfl, rfl⟩, ⟨5, 0, 5, rfl, rfl⟩⟩, ⟨7, 10, 7, rfl, rfl⟩, ⟨7, 10, 7, rfl, rfl⟩, ⟨7, 10, 7, rfl, rfl⟩, ⟨7, 10, 7, rfl, rfl⟩⟩ k1 k2 c0 c3
theorem words_size {k c : Int64} (k1 : 1 ≤ k.toInt) (k2 : k.toInt ≤ 2) (c0 : 0 ≤ c.toInt) (c3 : c.toInt ≤ 3) : ((dictFn k.toInt c.toInt).tlen : Int) = 4 * wordsSize k c ∧ ew (dictFn k.toInt c.toInt).l (dictFn k.toInt c.toInt).v = 4 ∧
    (dictBookFn k.toInt c.toInt).tlen = (dictFn k.toInt c.toInt).tlen ∧ ew (dictBookFn k.toInt c.toInt).l (dictBookFn k.toInt c.toInt).v = 4 ∧ (dictFn k.toInt c.toInt).l.book = false ∧ (dictBookFn k.toInt c.toInt).l.book = true := by
  unfold wordsSize
  exact by_class (p := fun k c => ((dictFn k c).tlen : Int) = 4 * (match k, c with | 1, 0 => 512 | 1, 1 => 1024 | 1, 2 => 4096 | 1, _ => 8192 | _, 0 => 4608 | _, 1 => 10240 | _, 2 => 36864 | _, _ => 73728) ∧ ew (dictFn k c).l (dictFn k c).v = 4 ∧
    (dictBookFn k c).tlen = (dictFn k c).tlen ∧ ew (dictBookFn k c).l (dictBookFn k c).v = 4 ∧ (dictFn k c).l.book = false ∧ (dictBookFn k c).l.book = true) (by decide) k1 k2 c0 c3
theorem asmEncoder.callAsmB.contract (h : asmEncoder.callAsmB.IsAsm) : asmEncoder.callAsmB.spec := by
  refine fun e src k c t dt dts mo pb pbs => io_triple fun pre w => ?_
  obtain ⟨⟨⟨⟨⟨ne, op⟩, ct⟩, lt⟩, rp⟩, ⟨⟨⟨⟨⟨s16, s8⟩, ps⟩, ls⟩, nl⟩, si⟩, ⟨⟨⟨⟨⟨k1, k2⟩, c0⟩, c3⟩, tz⟩, tb⟩, ⟨⟨⟨j, j1, j2, dz⟩, dh⟩, d2⟩, ix⟩ := pre
  obtain _ | e := e
  · exact absurd rfl ne
  simp only [Option.getD_some, Slice.size] at *
  obtain ⟨a, P, b, b', m, m', r, s', src', t', dt', dts', pb', pbs', ran, ⟨a1, a2, a3⟩, ⟨rc, b1, b2, b3, b4⟩, eq, ⟨rc', z1, b1', z2, b2', re⟩, ⟨z3, b3'⟩, hs2, hs1, T⟩ :=
    h e src k c t dt dts mo pb pbs w ⟨op, ct, lt, rp, s16, s8, ps, ls, nl, si⟩ k1 k2 c0 c3 tz tb ⟨⟨j, j1, j2, dz⟩, dh⟩ d2 ix
  obtain ⟨sz, w4, y1, y2, y3, y4⟩ := words_size k1 k2 c0 c3
  obtain ⟨F1, F2⟩ := dictFn_proved k1 k2 c0 c3
  have R := ix.reads k1 k2 c0 c3 a
  obtain ⟨i, i2, i', n1, n2⟩ := dict_tables k1 k2 c0 c3 a
  have z0 : (0 : Int64).toInt = 0 := rfl
  -- The two encoders have these in common.
  obtain ⟨F, w4, sz, ⟨i, ts⟩, bn, R⟩ : let f := if pb = none then dictFn k.toInt c.toInt else dictBookFn k.toInt c.toInt; Proved f ∧ ew f.l f.v = 4 ∧ f.tlen = 4 * t.data.size ∧ (∃ i, a.tables f.l = (i, ⟨a.dt, 4 * a.n⟩) :: (if k.toInt = 1 then [] else [(i2, ⟨a.dts, 4 * a.n⟩)])) ∧
      (f.l.book = true ↔ ¬ pb = none) ∧ Reads a f (k.toInt = 2) pb pbs := by
    by_cases x : pb = none
    · simp only [ite_eq_left x]; exact ⟨F1, w4, by omega, ⟨_, n1⟩, by rw [y3]; simp [x], .none x⟩
    · simp only [ite_eq_right x]; exact ⟨F2, y2, by omega, ⟨_, n2⟩, by rw [y4]; simp [x], R⟩
  generalize (if pb = none then dictFn k.toInt c.toInt else dictBookFn k.toInt c.toInt) = f at *
  have in1 : (i, (⟨a.dt, 4 * a.n⟩ : VG.Region)) ∈ a.tables f.l := by rw [ts]; exact List.mem_cons_self ..
  have in2 : k.toInt = 2 → (i2, (⟨a.dts, 4 * a.n⟩ : VG.Region)) ∈ a.tables f.l := fun g => by rw [ts, ite_eq_right (by omega)]; exact List.mem_cons_of_mem _ (List.mem_cons_self ..)
  obtain ⟨q1, q2, ⟨c1, c2, c3, c4, c5, c6, c7, c8, c9⟩, q4⟩ := called (T' := wordsBefore t') F ran a1 a2 rc b1 rc' z1 b1' re ct lt rp s16 s8 ps ls nl si
    (fun x hx => by rw [sz, w4]; exact (words_before b2 (by rw [z0]; omega)).1 tb)
    (fun u hu i hi => by
      rw [ts] at hu
      rcases List.mem_cons.1 hu with rfl | hu
      · have := dh i (by omega); have := b3 i (by omega); dsimp only; omega
      · split at hu
        · cases hu
        · have g : k.toInt = 2 := by omega
          have D := d2 g
          rw [List.mem_singleton] at hu; subst hu
          have := D.2.2 i (by omega); have := b4 g i (by omega); dsimp only; omega)
    (fun _ => ⟨j, j1, j2, by omega⟩) (fun hb => T.phrases R (bn.1 hb))
    fun p n x hx hb => (words_before b2' hx).2 (by rw [z2, ← sz, ← w4]; exact hb)
  have d1 : dt' = dt := words_same b3 b3' z3 (by rw [← a3]; exact q4 _ (Args.in_tables in1))
  have d3 : dts' = dts := by
    rcases (show k.toInt = 1 ∨ k.toInt = 2 by omega) with g | g
    · exact hs1 g
    · exact words_same (b4 g) (hs2 g).2 (hs2 g).1 (by rw [show dts.data.size = a.n by have := (d2 g).1; omega]; exact q4 _ (Args.in_tables (in2 g)))
  obtain ⟨t1, t2⟩ := T.same R bn.2 q4
  subst q1 d1 d3 t1 t2
  exact ⟨_, eq, ⟨⟨⟨⟨⟨⟨rfl, rfl⟩, rfl⟩, by simp only [Slice.size]; rw [z2]⟩, by simp⟩, ⟨s', rfl⟩⟩, by simp only [Option.getD_some, Slice.size]; rw [q2]⟩, c1, c2, c3, c4, c5, c6, c7, c8, fun x => ⟨⟨bn.1 (c9 x).1.1, (c9 x).1.2⟩, (c9 x).2⟩, rfl, rfl⟩
end minlz
