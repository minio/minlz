import Minlz.TCB.Go.Simd
import Minlz.Go.Simd.ExecCalls
/-! # The loops for blocks with a phrase book or a dictionary's content, as Go calls them

The contract of `simdEntAsm`, which go2lean assumes, from the theorems about the `simdExecEnt…` and `simdExecReloc…` loops for AVX2, AVX-512 and NEON, and from what is **trusted** in
its place: `simdEntAsm.IsAsm`. -/
open Go2Lean Std.WP
open VG (Mem Addr)
open Minlz (Cpu)

namespace Minlz
open Simd
namespace Simd.Ent
theorem EntRan.done {a : Ent.Call} {sz : Run.Lens} {P : Addr} {m m' : Mem} (r : EntRan a sz P m m') (f : a.Fine m sz) : ∃ fr, Done m m' P a fr := by
  cases r with
  | avx2 n e s p T q => subst e; exact ⟨_, (q _ (AMD64.simdExecEnt_vg _ a (p f) T s n)).1⟩
  | avx512 n c e s p T T' q => subst e; exact ⟨_, (q _ (AMD64.simdExecEnt512_vg _ a _ (p f) T T' n c f.last.2 s)).1⟩
  | neon n e s lo p T q => subst e; exact ⟨_, (q _ (ARM64.simdExecEnt_vg _ a (p f) T lo s n)).1⟩

/-! ### Positions, from some value on -/
/-- `p` is where a chunk is whose streams begin at the values `l`, `s` and `e` of the streams that `q` is in. Its literals and its output have other starts too: `R` and `N` are at `L0` and `N0`. -/
structure Up (l s e R N L0 N0 : Nat) (p q : Pos) : Prop where
  ll : q.ll = l + p.ll
  sym : q.sym = s + p.sym
  esc : q.esc = e + p.esc
  bit : q.bit = p.bit
  lit : p.lit + R = L0 + q.lit
  len : p.len + N = N0 + q.len
variable {b b' : Book} {c c' : Chunk} {k l s e R N L0 N0 : Nat} {p q : Pos}
theorem litLen_up {t : Nat} (h : Up l s e R N L0 N0 p q) : litLen (c.shift k l s e) t p = ((litLen c t q).1, (litLen c t q).2 - e) ∧ e ≤ (litLen c t q).2 := by
  refine ⟨?_, by have := litLen_le c t q; have := h.esc; omega⟩
  unfold litLen; split
  · rw [length_up, ← h.esc]; simp only [Chunk.shift, ← h.ll]
  · rw [h.esc]; simp
theorem adv_up {t : Nat} (h : Up l s e R N L0 N0 p q) : Up l s e R N L0 N0 (adv b (c.shift k l s e) t p) (adv b c t q) := by
  obtain ⟨e1, g1⟩ := litLen_up (c := c) (k := k) (t := t) h
  obtain ⟨h1, h2, h3, h4, h5, h7⟩ := h
  unfold adv; split
  · have e2 : matchLen (c.shift k l s e) t p = ((matchLen c t q).1, (matchLen c t q).2 - e) := by
      unfold matchLen; rw [e1, length_up, show e + ((litLen c t q).2 - e) = (litLen c t q).2 by omega]
    have g2 : e ≤ (matchLen c t q).2 := Nat.le_trans g1 (length_le ..)
    have e3 : (c.shift k l s e).sym p.sym = c.sym q.sym := by simp only [Chunk.shift, h2]
    refine ⟨?_, ?_, ?_, ?_, ?_, ?_⟩ <;> simp only [Simd.adv, e1, e2, e3]
    · omega
    · split <;> omega
    · omega
    · rw [h4]
    · omega
    · omega
  · have e4 : num (c.shift k l s e) t p = num c t q := by unfold num; rw [h4]; rfl
    refine ⟨?_, h2, ?_, ?_, ?_, ?_⟩ <;> dsimp only <;> (try simp only [e1, e4]) <;> omega
theorem go_up : ∀ {n j : Nat} {p q : Pos}, Up l s e R N L0 N0 p q → Up l s e R N L0 N0 (go b (c.shift k l s e) j n p) (go b c (k + j) n q)
  | 0, _, _, _, h => h
  | n + 1, j, _, _, h => go_up (n := n) (j := j + 1) (adv_up h)
theorem Good.down {j : Nat} (h : Up l s e R N L0 N0 p q) (g : Good c (k + j) q) : Good (c.shift k l s e) j p :=
  ⟨g.tok, g.ent, fun x => by have := g.ll x; rw [h.ll] at this; exact this, fun x y => by have := g.sym x y; rw [h.sym] at this; exact this⟩
/-- A chunk with the same streams, and a book whose entries are as long, if there are entries, move as far. -/
theorem same_adv {n : Nat} {F : Pos} (a : Alike c c' n F) {t : Nat} (ht : t ≤ 199) (hb : 136 ≤ t → ∀ e, e < 65535 → (b' e).length = (b e).length) (h : Le (adv b c t p) F) : adv b' c' t p = adv b c t p := by
  unfold adv at h ⊢; split
  · next x => rw [ite_eq_left x] at h; exact (a.adv h).2
  · next x =>
    rw [ite_eq_right x] at h
    have h1 := h.ll; have h3 := h.esc; have h4 := h.bit
    dsimp only at h1 h3 h4
    have e1 : litLen c' t p = litLen c t p := by
      by_cases l : t / 2 % 2 = 1
      · have e : litLen c t p = Simd.length c (c.ll p.ll).toNat p.esc := by rw [litLen, ite_eq_left l]
        rw [e] at h3 ⊢; rw [litLen, ite_eq_left l, a.ll _ (by omega)]; exact a.length h3
      · rw [litLen, litLen, ite_eq_right l, ite_eq_right l]
    have e2 : num c' t p = num c t p := by unfold num; rw [bits_agree a.raw h4]
    rw [e1, e2, hb (by omega) _ (num_lt ht)]
theorem same_go {n : Nat} {F : Pos} (a : Alike c c' n F) (ht : ∀ i, i < n → (c.tok i).toNat ≤ 199) (hb : ∀ i, i < n → 136 ≤ (c.tok i).toNat → ∀ e, e < 65535 → (b' e).length = (b e).length) :
    ∀ {m k : Nat} {p : Pos}, k + m ≤ n → Le (go b c k m p) F → go b' c' k m p = go b c k m p
  | 0, _, _, _, _ => rfl
  | m + 1, k, p, hk, h => by
    rw [go, go, a.tok k (by omega), same_adv a (ht k (by omega)) (hb k (by omega)) ((go_le b c (k + 1) m _).trans h)]
    exact same_go a ht hb (by omega) h
/-- The repeat offset stays one that a loop takes. -/
theorem goods_last : ∀ {n k : Nat} {q : Pos}, (∀ i, i < n → Good c (k + i) (go b c k i q)) → q.last < 2 ^ 32 ∧ 0 < q.last → (go b c k n q).last < 2 ^ 32 ∧ 0 < (go b c k n q).last
  | 0, _, _, _, h => h
  | n + 1, k, q, g, h => by
    rw [go]
    refine goods_last (fun i hi => by have := g (i + 1) (by omega); rwa [show k + (i + 1) = k + 1 + i by omega] at this) ?_
    have g0 : Good c k q := g 0 (by omega)
    by_cases x : (c.tok k).toNat < 136
    · rw [adv_plain x]; exact minlz.Good_last (g0.plain x) h
    · unfold adv; rw [ite_eq_right x]; exact h
end Simd.Ent
end Minlz

namespace minlz
open Minlz.Simd (Chunk Pos chunkAt Alike)
open Minlz.Simd.Ent (Book)
/-- The phrase book, as the specification has it. -/
def shelf : Option dictPhrases → Book
  | some b => entry b.buf (b.dir.getD default)
  | none => fun _ => []
theorem shelf_le {book : Option dictPhrases} {c : Option simdChunk} (h : booked book c) (e : Nat) : (shelf book e).length ≤ 64 := by
  cases book with
  | none => exact Nat.zero_le _
  | some b =>
    obtain ⟨dir, q, z, -, -, -, h⟩ := h
    simp only [shelf, entry, q, Option.getD_some, List.length_map, List.length_range]
    by_cases x : e < 65536
    · exact (h e x).1
    · rw [getElem!_neg _ _ (by omega)]; decide
section
variable {d : simdChunk} {m : Mem} {p : Place} {pl pb pr : Addr} {book : Option dictPhrases}
theorem Rec.like (r : Rec m p d) (cn : counted (some d)) (v : valid (some d)) (z : padded (some d)) (bk : booked book (some d)) :
    Alike (d.chunk (p.chunk m d pl).lits) (p.chunk m d pl) d.tok.data.size (d.after (p.chunk m d pl).lits (shelf book) 1 d.tok.data.size) := by
  have w := words (lits := (p.chunk m d pl).lits) cn v (shelf_le bk) 1 d.tok.data.size (Nat.le_refl _)
  obtain ⟨_, e, c⟩ := cn; cases e; obtain ⟨_, e, z⟩ := z; cases e
  dsimp only at c w
  unfold simdChunk.after
  exact ⟨rfl, rfl, fun i hi => r.tok.bytes i hi, fun i hi => r.ll.bytes i (by omega), fun i hi => r.offc.bytes i (by omega), fun i hi => r.esc.bytes i (by omega), fun i hi => r.raw.bytes i (by omega), fun _ _ => rfl⟩
theorem Rec.after (r : Rec m p d) (cn : counted (some d)) (v : valid (some d)) (z : padded (some d)) (bk : booked book (some d)) (sh : ∀ b, book = some b → Shelf m pb pr b) {k j : Nat} (h : k + j ≤ d.tok.data.size) :
    Minlz.Simd.Ent.go (Minlz.Simd.Ent.bookAt m pb pr) (p.chunk m d pl) k j (d.after (p.chunk m d pl).lits (shelf book) 1 k) = d.after (p.chunk m d pl).lits (shelf book) 1 (k + j) := by
  have g := Minlz.Simd.Ent.go_add (shelf book) (d.chunk (p.chunk m d pl).lits) 0 k j ⟨0, 0, 0, 0, 0, 1, 0⟩
  rw [Nat.zero_add] at g
  rw [simdChunk.after, simdChunk.after, g]
  refine (Minlz.Simd.Ent.same_go (r.like (pl := pl) cn v z bk) (fun i hi => ?_) (fun i hi t e he => ?_) h ?_).trans rfl
  · obtain ⟨_, q, vt, -, -⟩ := v; cases q; exact (vt i hi).1
  · cases book with
    | none => obtain ⟨_, q, pn⟩ := bk; cases q; have := pn i hi; have t : 136 ≤ (d.tok.data[i]!).toNat := t; omega
    | some b =>
      obtain ⟨-, dir, q, hd⟩ := sh b rfl
      simp only [Minlz.Simd.Ent.bookAt, Minlz.Simd.Ent.ptrAt, shelf, entry, q, Option.getD_some, List.length_map, List.length_range, hd e (by omega)]; rfl
  · rw [← g]; exact Minlz.Simd.Ent.upto_le _ _ _ h
/-- The contract of `simdEntAsm`, for a chunk and buffers that Go can have in memory. -/
theorem simdEntAsm.contract (h : simdEntAsm.IsAsm) {dst cont lits : Slice UInt8} {k n : Int64} {cur : Slice Int64} {«end» : Int64} {s : Slice Int64} (ft : Fits d) (z1 : dst.data.size ≤ 2 ^ 40)
    (z3 : cont.data.size ≤ 2 ^ 40) (z2 : lits.data.size ≤ 2 ^ 41) :
    ⦃ fun _ => simdEntAsm.Asks dst cont lits d book k n cur «end» s ⦄
    simdEntAsm dst cont lits (some d) book k n cur «end» (some s)
    ⦃ fun (r, dst', cont', lits', c', book', st') _ => (dst'.data.size = dst.data.size ∧ same cont' cont ∧ same lits' lits ∧ kept c' (some d) ∧ keptBook book' book ∧ k.toInt ≤ r.toInt ∧ r.toInt ≤ n.toInt) ∧ four st' ∧
      (((st'.getD default).data[3]!).toInt = 0 → lastOk st' ∧ movedEnt st' (some s) c' k r ∧ ((st'.getD default).data[0]!).toInt ≤ (cont'.data.size : Int) + dst'.data.size ∧
        («end».toInt = 4611686018427387904 → r.toInt = n.toInt ∨ r.toInt = k.toInt ∧ movedEnt st' (some s) c' k k)) ⦄ := by
  refine io_triple fun ask w => ?_
  have H := h dst cont lits d book k n cur «end» s w ft z1 z3 z2 ask
  obtain ⟨⟨lo, cn, v, z, bk⟩, ⟨k0, k1, k2⟩, at', ⟨a0, fl, a1, a2⟩, ⟨b0, b1⟩, ⟨fg, mn, e0, rm⟩⟩ := ask
  have s4 : s.data.size = 4 := by obtain ⟨_, q, s4, -⟩ := lo; cases q; exact s4
  rcases H with e | ⟨p, pd, pl, ps, pb, pr, pc, P, nraw, m, m', r, dst', s', ran, ⟨R, hd, hl, -, F, sh⟩, e, z', -, F', hr⟩
  · have mv : movedEnt (some s) (some s) (some d) k k := ⟨s, s, rfl, rfl, by omega, by omega, by omega⟩
    exact ⟨_, e, ⟨rfl, rfl, rfl, rfl, rfl, Int.le_refl _, k1⟩, ⟨s, rfl, s4⟩, fun _ => ⟨lo, mv, a2, fun _ => .inr ⟨rfl, mv⟩⟩⟩
  obtain ⟨_, q, -, o1, o2⟩ := lo; cases q
  have F0 := F.at; have F1 := F'.at
  have zt : d.tok.data.size ≤ 2 ^ 40 := ft.2 _ (by simp)
  have i0 := toInt_nonneg (x := s.data[0]!) (by omega); have i1 := toInt_nonneg b0; have i2 := toInt_nonneg (x := s.data[2]!) (by omega); have i3 := toInt_nonneg (x := s.data[3]!) (by omega)
  -- what the contract counts, by numbers of operations
  obtain ⟨K, hK⟩ : ∃ K : Nat, k.toInt = K := ⟨k.toInt.toNat, by omega⟩
  obtain ⟨T, hT⟩ : ∃ T : Nat, n.toInt = K + T := ⟨(n.toInt - k.toInt).toNat, by omega⟩
  obtain ⟨E, hE⟩ : ∃ E : Nat, «end».toInt = E := ⟨«end».toInt.toNat, by omega⟩
  have eK : k.toInt.toNat = K := by omega
  have eT : (n.toInt - k.toInt).toNat = T := by omega
  have eN : n.toInt.toNat = K + T := by omega
  have eE : «end».toInt.toNat = E := by omega
  rw [eK, eT, eE] at ran hr
  have vv := v; have cc := cn; have zz := z
  obtain ⟨_, q, v1, v2, v3⟩ := vv; cases q
  obtain ⟨_, q, c⟩ := cc; cases q
  obtain ⟨_, q, p1, p2, p3, p4⟩ := zz; cases q
  obtain ⟨-, t0, t1, t2, t3⟩ := at'
  simp only [litsTo_eq, offsTo_eq, escsTo_eq, bitsTo_eq, readTo_eq, nat_len, eK, eN] at c p4 t0 t1 t2 t3 b1
  obtain ⟨c1, c2, c3, -, c5, c6, c7⟩ := c
  let c := p.chunk m d pl
  let Q : Nat → Pos := fun i => d.after c.lits (shelf book) 1 i
  have W : ∀ i, i ≤ d.tok.data.size → (((Q i).ll = Ls d i ∧ (Q i).sym = Os d i ∧ (Q i).esc = Gs d i ∧ ((Q i).bit : Int) = Bs d i ∧ (Q i).lit = Rs d i) ∧
      ∀ j, j ≤ i → Ns d i + (Q j).len ≤ (Q i).len + Ns d j ∧ (Q i).len + Ns d j + 64 * Hs d j ≤ (Q j).len + Ns d i + 64 * Hs d i) ∧ Ls d i ≤ Ls d d.tok.data.size ∧ Os d i ≤ Os d d.tok.data.size ∧
      Gs d i ≤ Gs d d.tok.data.size ∧ Bs d i ≤ Bs d d.tok.data.size := fun i hi =>
    ⟨words_at (lits := c.lits) v1 (fun k hk => (v2 k (by omega)).2) (fun k hk => (v3 k (by omega)).2) (shelf_le bk) 1 i hi, Ls_mono hi, Os_mono hi, Gs_mono hi, Bs_mono hi⟩
  -- the chunk that the loop sees, and its positions
  let l := (cur.data[0]!).toInt.toNat; let o := (cur.data[1]!).toInt.toNat; let x := (cur.data[2]!).toInt.toNat
  generalize ha : entCall p pd pl ps pb pr pc dst cont d book K T cur E nraw = a at ran hr
  have hc : a.chunk m = c.shift K l o x := by
    subst ha
    simp only [Minlz.Simd.Ent.Call.chunk, entCall, Minlz.Simd.Call.chunk, execCall, c, Place.chunk, chunkAt, Minlz.Simd.Chunk.shift, BitVec.ofNat_add, BitVec.add_assoc]; rfl
  have hn : a.n = T := by subst ha; rfl
  have hp : a.phr m = Minlz.Simd.Ent.bookAt m pb pr := by subst ha; rfl
  have hs : a.st = ps := by subst ha; rfl
  have hdl : a.dlen = dst.data.size := by subst ha; rfl
  have htop : a.top = E := by subst ha; rfl
  have hfl : a.flat = d.flat := by subst ha; rfl
  have hcl : a.cl = cont.data.size := by
    subst ha; simp only [Minlz.Simd.Ent.Call.cl, entCall]; by_cases y : cont.data.size = 0 <;> simp [y]
  have ps0 : (a.pos m).len = (s.data[0]!).toBitVec.toNat ∧ (a.pos m).lit = (s.data[1]!).toBitVec.toNat ∧ (a.pos m).last = (s.data[2]!).toBitVec.toNat := by
    subst ha; rw [← F0.2.1, ← F0.2.2.1, ← F0.2.2.2.1]; exact ⟨rfl, rfl, rfl⟩
  have w0 := W K (by omega)
  have up0 : Minlz.Simd.Ent.Up l o x (Q K).lit (Q K).len (a.pos m).lit (a.pos m).len (a.pos m) (Q K) := by
    have q : (a.pos m).ll = 0 ∧ (a.pos m).sym = 0 ∧ (a.pos m).esc = 0 ∧ (a.pos m).bit = (cur.data[3]!).toInt.toNat := by subst ha; exact ⟨rfl, rfl, rfl, rfl⟩
    exact ⟨by omega, by omega, by omega, by omega, rfl, rfl⟩
  have U : ∀ j, K + j ≤ d.tok.data.size → Minlz.Simd.Ent.Up l o x (Q K).lit (Q K).len (a.pos m).lit (a.pos m).len (Minlz.Simd.Ent.go (a.phr m) (a.chunk m) 0 j (a.pos m)) (Q (K + j)) := fun j hj => by
    have g := Minlz.Simd.Ent.go_up (b := a.phr m) (c := c) (k := K) (n := j) (j := 0) up0
    rw [← hc, Nat.add_zero] at g
    have e := R.after (pl := pl) cn v z bk sh hj
    rw [← hp] at e
    rwa [show Minlz.Simd.Ent.go (a.phr m) c K j (Q K) = Q (K + j) from e] at g
  have big : ∀ i, Ns d i ≤ 1000 * i ∧ Hs d i ≤ i := fun i => ⟨Ns_le d i, by simpa [Hs] using List.countP_le_length (l := List.range i) (p := fun k => decide (136 ≤ (d.tok.data[k]!).toNat))⟩
  have G : ∀ i, i < T → Minlz.Simd.Ent.Good (a.chunk m) i (Minlz.Simd.Ent.go (a.phr m) (a.chunk m) 0 i (a.pos m)) := fun i hi => by
    have u := U i (by omega)
    rw [hc] at u ⊢
    have w := W (K + i) (by omega); have w' := W (K + i + 1) (by omega)
    have a1 := Ls_succ (d := d) (i := K + i); have a2 := Os_succ (d := d) (i := K + i)
    have t := v1 (K + i) (by omega)
    have T0 : (c.tok (K + i)).toNat = (d.tok.data[K + i]!).toNat := congrArg BitVec.toNat (R.tok.bytes _ (by omega))
    refine Minlz.Simd.Ent.Good.down u ⟨by rw [T0]; exact t.1, by rw [T0]; exact t.2, fun h => ?_, fun h h' => ?_⟩
    · rw [T0] at h; rw [ite_eq_left h] at a1
      have B : c.ll (Ls d (K + i)) = (d.ll.data[Ls d (K + i)]!).toBitVec := R.ll.bytes _ (by omega)
      rw [w.1.1.1, B]; exact v2 _ (by omega)
    · rw [T0] at h h'; rw [ite_eq_left ⟨h', h⟩] at a2
      have B : c.sym (Os d (K + i)) = (d.offc.data[Os d (K + i)]!).toBitVec := R.offc.bytes _ (by omega)
      rw [w.1.1.2.1, B]; exact v3 _ (by omega)
  have uT := U T (by omega); have wT := W (K + T) (by omega); have wTK := wT.1.2 K (by omega)
  have hf : a.fin m = Minlz.Simd.Ent.go (a.phr m) (a.chunk m) 0 T (a.pos m) := by rw [Minlz.Simd.Ent.Call.fin, hn]
  have fine : a.Fine m (left lits d K cur) := by
    obtain ⟨f1, f2, f3, f4, f5, f6⟩ := uT
    rw [← hf] at f1 f2 f3 f4 f5 f6
    refine ⟨?_, ?_, ?_, ?_, ?_, ?_, by omega, ?_, by omega, ⟨by omega, fun q => ?_, by omega, by omega⟩, by omega, fun i hi => G i (by omega), ?_⟩
    · show _ ≤ d.ll.data.size - l; omega
    · show _ ≤ d.offc.data.size - o; omega
    · show _ ≤ d.esc.data.size - x; omega
    · show _ ≤ d.raw.data.size; omega
    · show _ ≤ lits.data.size; omega
    · have q : a.phrases = book.map fun b => b.buf.data.size := by subst ha; rfl
      have q' : a.dir = pr := by subst ha; rfl
      rw [q, q', hn]
      cases book with
      | none =>
        intro i hi
        obtain ⟨_, q, pn⟩ := bk; cases q
        rw [hc]; show (c.tok (K + i)).toNat < 136
        rw [show c.tok (K + i) = (d.tok.data[K + i]!).toBitVec from R.tok.bytes _ (by omega)]; exact pn _ (by omega)
      | some b =>
        intro e he
        obtain ⟨dir, q, -, -, -, -, en⟩ := bk; obtain ⟨-, dir', q', hd⟩ := sh b rfl
        rw [q] at q'; cases q'
        have := en e (by omega)
        rw [Minlz.Simd.Ent.ptrAt, hd e (by omega)]; exact ⟨this.2, this.1⟩
    · rcases rm with rm | ⟨-, rm⟩
      · left; omega
      · right
        simp only [within, Option.getD_some, lenTo_eq, entsTo_eq, eK, eN] at rm; omega
    · have := fl (hfl ▸ q); omega
    · rw [hs, F0.2.2.2.2]; exact BitVec.eq_of_toNat_eq (by rw [← Int.ofNat_inj, ← i3, fg]; rfl)
  obtain ⟨fr, dn⟩ := ran.done fine
  have le := dn.le
  obtain ⟨st, wh⟩ := dn.stops
  generalize a.ran m' P = g at st wh hr le
  rw [hn] at le
  have er : r.toInt.toNat = K + g := by omega
  refine ⟨_, e, ⟨z', rfl, rfl, rfl, rfl, by omega, by omega⟩, ⟨s', rfl, F'.1⟩, fun f0 => ?_⟩
  simp only [Option.getD_some] at f0 ⊢
  have fz : m'.readW (a.st + 24) 64 = 0 := by rw [hs, F1.2.2.2.2]; exact congrArg Int64.toBitVec (Int64.toInt_inj.1 (f0.trans (show (0 : Int) = (0 : Int64).toInt by decide)))
  obtain ⟨r1, r2, r3, r4⟩ := wh fz
  rw [hs, F1.2.1] at r1; rw [hs, F1.2.2.1] at r2; rw [hs, F1.2.2.2.1] at r3
  have ug := U g (by omega); have wg := W (K + g) (by omega); have wgK := wg.1.2 K (by omega); have bg := big (K + g)
  have lst := Minlz.Simd.Ent.goods_last (n := g) (k := 0) (q := a.pos m) (fun i hi => by rw [Nat.zero_add]; exact G i (by omega)) (by omega)
  obtain ⟨-, -, -, -, u5, u6⟩ := ug
  have rg := Rs_mono (d := d) (show K + g ≤ K + T by omega); have rK := Rs_mono (d := d) (show K ≤ K + g by omega)
  have j0 : (s'.data[0]!).toInt = (s'.data[0]!).toBitVec.toNat := to_int rfl (by omega)
  have j1 : (s'.data[1]!).toInt = (s'.data[1]!).toBitVec.toNat := to_int rfl (by omega)
  have j2 : (s'.data[2]!).toInt = (s'.data[2]!).toBitVec.toNat := to_int rfl (by omega)
  refine ⟨⟨s', rfl, F'.1, by omega, by omega⟩, ⟨s', s, rfl, rfl, ?_, ?_, ?_⟩, by omega, fun un => .inl ?_⟩
  · simp only [lenTo_eq, er, eK]; omega
  · simp only [lenTo_eq, entsTo_eq, er, eK]; omega
  · simp only [readTo_eq, er, eK]; omega
  · rcases st with ⟨-, -, st⟩ | ⟨st, -⟩
    · rcases st with st | st
      · omega
      · by_cases y : g = T
        · omega
        · have u' := (U (g + 1) (by omega)).len; have w' := (W (K + (g + 1)) (by omega)).1.2 K (by omega); have b' := big (K + (g + 1))
          rw [htop] at st; omega
    · exact absurd fz st
end
end minlz
