import Minlz.TCB.Go.Simd
import Minlz.Go.Simd.RunCalls
/-! # The loops that Go code has checked the room for, as Go calls them

The contracts of `simdExec` and `simdExecFlat`, which go2lean assumes, from the theorems about the `simdExec…` loops for AVX2, AVX-512 and NEON, and from what is **trusted** in their
place: `simdExec.IsAsm` and `simdExecFlat.IsAsm`. Go code of its own runs the operations on a processor without these instructions. It is not covered. -/
open Go2Lean Std.WP
open VG (Mem Addr)
open Minlz (Cpu)

namespace Minlz
open Simd
theorem ExecRan.ran {a : Simd.Call} {sz : Run.Lens} {none : Prop} {m m' : Mem} (r : ExecRan a sz none m m') (f : a.Fine m sz none) : Simd.Ran m m' a.dst a.st (a.chunk m) a.n (a.pos m) := by
  cases r with
  | avx2 esc n e s p T q => exact (q _ (AMD64.simdExec_vg _ a esc (p f) T n (fun h => f.no (e h)) s)).1.ran
  | avx512 esc n e l p' s p T q => subst l; subst p'; exact (q _ (AMD64.simdExec512_vg _ a esc _ (p f) T n (fun h => f.no (e h)) f.last s)).1.ran
  | neon n s p T q => exact (q _ (ARM64.simdExecBatch_vg _ a (p f) T n s)).1.ran

/-! ### Streams from some value on -/
namespace Simd
/-- The chunk whose streams begin at these values of `c`. The raw bits are still counted from their start. -/
def Chunk.shift (c : Chunk) (k l s e : Nat) : Chunk := { c with tok := fun i => c.tok (k + i), ll := fun i => c.ll (l + i), sym := fun i => c.sym (s + i), esc := fun i => c.esc (e + i) }
/-- `q` is `p`, counted from the start of the streams. -/
structure Up (l s e : Nat) (p q : Pos) : Prop where
  ll : q.ll = l + p.ll
  sym : q.sym = s + p.sym
  esc : q.esc = e + p.esc
  rest : q.bit = p.bit ∧ q.lit = p.lit ∧ q.last = p.last ∧ q.len = p.len
variable {c : Chunk} {k l s e : Nat} {p q : Pos}
theorem length_up {code x : Nat} : length (c.shift k l s e) code x = ((length c code (e + x)).1, (length c code (e + x)).2 - e) := by
  unfold length; split
  · simp
  · simp only [Chunk.shift]; congr 1; omega
theorem adv_up {t : Nat} (h : Up l s e p q) : Up l s e (adv (c.shift k l s e) t p) (adv c t q) := by
  obtain ⟨h1, h2, h3, h4, h5, h6, h7⟩ := h
  have e1 : litLen (c.shift k l s e) t p = ((litLen c t q).1, (litLen c t q).2 - e) := by
    unfold litLen; split
    · rw [length_up, ← h3]; simp only [Chunk.shift, ← h1]
    · rw [h3]; simp
  have g1 : e ≤ (litLen c t q).2 := by have := litLen_le c t q; omega
  have e2 : matchLen (c.shift k l s e) t p = ((matchLen c t q).1, (matchLen c t q).2 - e) := by
    unfold matchLen; rw [e1, length_up, show e + ((litLen c t q).2 - e) = (litLen c t q).2 by omega]
  have g2 : e ≤ (matchLen c t q).2 := Nat.le_trans g1 (length_le ..)
  have e3 : (c.shift k l s e).sym p.sym = c.sym q.sym := by simp only [Chunk.shift, h2]
  have e4 : offset (c.shift k l s e) t p = offset c t q := by unfold offset; rw [e3, h4, h6]; rfl
  refine ⟨?_, ?_, ?_, ?_, ?_, ?_, ?_⟩ <;> simp only [adv, e1, e2, e3, e4]
  · omega
  · split <;> omega
  · omega
  · rw [h4]
  · rw [h5]
  · rw [h7]
theorem go_up : ∀ {n j : Nat} {p q : Pos}, Up l s e p q → Up l s e (go (c.shift k l s e) j n p) (go c (k + j) n q)
  | 0, _, _, _, h => h
  | n + 1, j, p, q, h => go_up (n := n) (j := j + 1) (adv_up h)
theorem Good.down {j : Nat} (h : Up l s e p q) (g : Good c (k + j) q) : Good (c.shift k l s e) j p :=
  ⟨g.tok, fun x => by have := g.ll x; rw [h.ll] at this; exact this, fun x => by have := g.sym x; rw [h.sym] at this; exact this⟩
end Simd
end Minlz

namespace minlz
open Minlz.Simd (Chunk Pos chunkAt upto Up Sound)
variable {d : simdChunk}
/-- What a call leaves of `st`, if the operations `k` to `K` fit. -/
theorem ExecAsm.does {f : GoIO (Slice UInt8 × Slice UInt8 × Option simdChunk × Option (Slice Int64))} {dst lits : Slice UInt8} {k K : Nat} {cur s : Slice Int64} (h : ExecAsm f dst lits d k (K - k) cur s)
    (ft : Fits d) (z1 : dst.data.size ≤ 2 ^ 40) (z2 : lits.data.size ≤ 2 ^ 41) (lo : lastOk (some s)) (cn : counted (some d)) (v : valid (some d)) (pn : plain (some d)) (z : padded (some d))
    (hk : k < K) (hK : K ≤ d.tok.data.size) (at' : (cur.data[0]!).toInt = litsTo (some d) (Int64.ofNat k) ∧ (cur.data[1]!).toInt = offsTo (some d) (Int64.ofNat k) ∧ (cur.data[2]!).toInt = escsTo (some d) (Int64.ofNat k) ∧
      (cur.data[3]!).toInt = bitsTo (some d) (Int64.ofNat k)) (fl : d.flat = true → 32 ≤ (s.data[0]!).toInt) (nf : d.flat = false → k = 0) (s0 : 0 ≤ (s.data[0]!).toInt)
    (rm : (s.data[0]!).toInt + lenTo (some d) (Int64.ofNat K) - lenTo (some d) (Int64.ofNat k) + 64 ≤ dst.data.size) (s1 : 0 ≤ (s.data[1]!).toInt)
    (rl : (s.data[1]!).toInt + readTo (some d) (Int64.ofNat K) - readTo (some d) (Int64.ofNat k) + 64 ≤ lits.data.size)
    (z0 : (s.data[0]!).toInt = 0 → (dst.data[0]!).toNat = 0 ∧ k = 0 ∧ litsTo (some d) 1 = 1) (w : World) :
    ∃ dst' s', f w = .ok ((dst', lits, some d, some s'), w) ∧ dst'.data.size = dst.data.size ∧ lastOk (some s') ∧ moved (some s') (some s) (some d) (Int64.ofNat k) (Int64.ofNat K) := by
  obtain ⟨p, pd, pl, ps, nraw, m, m', dst', s', ran, ⟨R, hd, hl, F⟩, e, z', _, F'⟩ := h w
  obtain ⟨_, q, s4, o1, o2⟩ := lo; cases q
  have F0 := F.at; have F1 := F'.at
  have zt : d.tok.data.size ≤ 2 ^ 40 := ft.2 _ (by simp)
  have w2 := toInt_nonneg (x := s.data[2]!) (by omega)
  have hz : (m.readW (ps + 16) 64).toNat < 2 ^ 32 ∧ 0 < (m.readW (ps + 16) 64).toNat := by rw [F0.2.2.2.1]; omega
  have i0 := toInt_nonneg s0; have i1 := toInt_nonneg s1
  obtain ⟨b1, b2, b3, ⟨b4, b5, b6, b7⟩, G⟩ := R.between (pl := pl) cn v pn z (Nat.le_of_lt hk) hK (m.readW ps 64).toNat (m.readW (ps + 8) 64).toNat (m.readW (ps + 16) 64).toNat hz
  rw [Minlz.Simd.go_from] at b1 b2 b3 b4 b5 b6 b7
  -- the chunk that the loop sees, and its positions
  let l := (cur.data[0]!).toInt.toNat; let o := (cur.data[1]!).toInt.toNat; let x := (cur.data[2]!).toInt.toNat
  have hc : (execCall p pd pl ps dst d k (K - k) cur nraw).chunk m = (p.chunk m d pl).shift k l o x := by
    simp only [Minlz.Simd.Call.chunk, execCall, Place.chunk, chunkAt, Minlz.Simd.Chunk.shift, BitVec.ofNat_add, BitVec.add_assoc]; rfl
  have w1 := upto_words (l := (p.chunk m d pl).lits) cn v pn k (by omega)
  dsimp only at w1
  rw [← R.upto (pl := pl) cn v pn z k (by omega)] at w1
  have up : Up l o x ((execCall p pd pl ps dst d k (K - k) cur nraw).pos m) (Minlz.Simd.start (p.chunk m d pl) k (m.readW ps 64).toNat (m.readW (ps + 8) 64).toNat (m.readW (ps + 16) 64).toNat) := by
    obtain ⟨u1, u2, u3, u4, -⟩ := w1
    refine ⟨?_, ?_, ?_, ?_, rfl, rfl, rfl⟩
    · show (upto _ k).ll = l + 0; omega
    · show (upto _ k).sym = o + 0; omega
    · show (upto _ k).esc = x + 0; omega
    · show (upto _ k).bit = (cur.data[3]!).toInt.toNat; omega
  have fu := Minlz.Simd.go_up (c := p.chunk m d pl) (k := k) (n := K - k) (j := 0) up
  rw [← hc] at fu
  change Up l o x ((execCall p pd pl ps dst d k (K - k) cur nraw).fin m) _ at fu
  generalize hF : Minlz.Simd.go (p.chunk m d pl) (k + 0) (K - k) (Minlz.Simd.start (p.chunk m d pl) k (m.readW ps 64).toNat (m.readW (ps + 8) 64).toNat (m.readW (ps + 16) 64).toNat) = E at fu b1 b2 b3 b4 b5 b6 b7
  obtain ⟨f1, f2, f3, f4, f5, f6, f7⟩ := fu
  rw [F0.2.1] at b1; rw [F0.2.2.1] at b2
  have ez : (Int64.ofNat K).toInt.toNat = K := by rw [Int64.toInt_ofNat_of_lt (by omega), Int.toNat_natCast]
  have mono : litsTo (some d) (Int64.ofNat K) ≤ d.nLL.toInt ∧ offsTo (some d) (Int64.ofNat K) ≤ d.nOff.toInt ∧ escsTo (some d) (Int64.ofNat K) ≤ d.nEsc.toInt ∧
      bitsTo (some d) (Int64.ofNat K) ≤ bitsTo (some d) (Int64.ofNat d.tok.data.size) := by
    obtain ⟨n1, n2, n3, -⟩ := ends cn (by omega)
    rw [n1, n2, n3, litsTo_eq, offsTo_eq, escsTo_eq, bitsTo_eq, bitsTo_eq, ez, nat_len]
    have := Ls_mono (d := d) hK; have := Os_mono (d := d) hK; have := Gs_mono (d := d) hK; have := Bs_mono (d := d) hK; omega
  have pd' := z
  obtain ⟨_, q, p1, p2, p3, p4⟩ := pd'; cases q
  have fine : (execCall p pd pl ps dst d k (K - k) cur nraw).Fine m (left lits d k cur) (d.nEsc.toInt = 0) := by
    refine ⟨?_, ?_, ?_, ?_, ?_, ?_, ⟨fun i hi => ?_, fun h0 _ => ?_, fun hd1 h0 => ?_, ?_, fun h => ?_⟩, hz.1, fun h => ?_⟩
    · show _ ≤ d.ll.data.size - l; omega
    · show _ ≤ d.offc.data.size - o; omega
    · show _ ≤ d.esc.data.size - x; omega
    · show _ ≤ d.raw.data.size; omega
    · show _ ≤ lits.data.size; omega
    · show _ ≤ dst.data.size; omega
    · have g := G i hi
      rw [Nat.zero_add, Minlz.Simd.go_from] at g
      have u := Minlz.Simd.go_up (c := p.chunk m d pl) (k := k) (n := i) (j := 0) up
      have g' := Minlz.Simd.Good.down (c := p.chunk m d pl) (k := k) (j := i) u ⟨g.tok, g.ll, g.sym⟩
      rw [← hc] at g'; exact g'
    · have h0 : (m.readW ps 64).toNat = 0 := h0
      rw [F0.2.1] at h0
      obtain ⟨-, k', l1⟩ := z0 (by omega)
      subst k'
      have t : (((execCall p pd pl ps dst d 0 (K - 0) cur nraw).chunk m).tok 0) = (d.tok.data[0]!).toBitVec := by rw [hc]; exact R.tok.bytes 0 (by omega)
      rw [t]
      rw [litsTo_eq, show (1 : Int64).toInt.toNat = 0 + 1 from rfl, Ls_succ, show Ls d 0 = 0 from rfl] at l1
      split at l1
      · assumption
      · omega
    · have h0 : (m.readW ps 64).toNat = 0 := h0
      rw [F0.2.1] at h0
      have q := hd 0 (by omega)
      rw [show pd + BitVec.ofNat 64 0 = pd by simp] at q
      show m pd = 0
      rw [q]; exact BitVec.eq_of_toNat_eq (z0 (by omega)).1
    · show (m.readW (ps + 16) 64).toNat < _ ∧ 0 < (m.readW (ps + 16) 64).toNat; omega
    · show 32 ≤ (m.readW ps 64).toNat; have := fl h; rw [F0.2.1]; omega
    · omega
  have dn := ran.ran fine
  have r1 : (m'.readW ps 64).toNat = ((execCall p pd pl ps dst d k (K - k) cur nraw).fin m).len := dn.len
  have r2 : (m'.readW (ps + 8) 64).toNat = ((execCall p pd pl ps dst d k (K - k) cur nraw).fin m).lit := dn.lit
  have r3 : (m'.readW (ps + 16) 64).toNat = ((execCall p pd pl ps dst d k (K - k) cur nraw).fin m).last := dn.last
  rw [F1.2.1] at r1; rw [F1.2.2.1] at r2; rw [F1.2.2.2.1] at r3
  have j0 : (s'.data[0]!).toInt = (s'.data[0]!).toBitVec.toNat := to_int rfl (by omega)
  have j1 : (s'.data[1]!).toInt = (s'.data[1]!).toBitVec.toNat := to_int rfl (by omega)
  have j2 : (s'.data[2]!).toInt = (s'.data[2]!).toBitVec.toNat := to_int rfl (by omega)
  exact ⟨dst', s', e, z', ⟨s', rfl, F'.1, by omega, by omega⟩, s', s, rfl, rfl, by omega, by omega⟩
/-- The contract of `simdExec`, for a chunk and buffers that Go can have in memory. -/
theorem simdExec.contract (h : simdExec.IsAsm) {dst lits : Slice UInt8} {n : Int64} {s : Slice Int64} (ft : Fits d) (z1 : dst.data.size ≤ 2 ^ 40) (z2 : lits.data.size ≤ 2 ^ 41) :
    ⦃ fun _ => simdExec.Asks dst lits d n s ⦄
    simdExec dst lits (some d) n (some s)
    ⦃ fun (dst', lits', c', st') _ => (dst'.data.size = dst.data.size ∧ same lits' lits ∧ kept c' (some d) ∧ lastOk st') ∧ moved st' (some s) c' 0 n ⦄ := by
  refine io_triple fun ask w => ?_
  have H := h dst lits d n s ft z1 z2 ask
  obtain ⟨⟨lo, cn, v, pn, z⟩, ⟨nf, n0, n1⟩, ⟨a0, a1⟩, ⟨b0, b1⟩, z0⟩ := ask
  have nf : d.flat = false := by simpa using nf
  have s4 : s.data.size = 4 := by obtain ⟨_, q, s4, -⟩ := lo; cases q; exact s4
  have q := of_nat (k := n) (by omega)
  have zz := (to_zero (some d))
  obtain ⟨dst', s', e, r1, r2, r3⟩ := ExecAsm.does (k := 0) (K := n.toInt.toNat) H ft z1 z2 lo cn v pn z (by omega) (by omega)
    ⟨rfl, rfl, by simp only [show Int64.ofNat 0 = 0 from rfl]; rw [escsTo_eq]; rfl, by simp only [show Int64.ofNat 0 = 0 from rfl]; rw [bitsTo_eq]; rfl⟩ (fun f => by rw [nf] at f; cases f) (fun _ => rfl) a0
    (by rw [q, show Int64.ofNat 0 = 0 from rfl, zz.1]; omega) b0 (by rw [q, show Int64.ofNat 0 = 0 from rfl, zz.2]; omega) (fun h => ⟨(z0 h).1, rfl, (z0 h).2⟩) w
  rw [q] at r3
  exact ⟨_, e, ⟨r1, rfl, rfl, r2⟩, r3⟩
/-- The contract of `simdExecFlat`, for a chunk and buffers that Go can have in memory. -/
theorem simdExecFlat.contract (h : simdExecFlat.IsAsm) {dst lits : Slice UInt8} {k0 k : Int64} {cur s : Slice Int64} (ft : Fits d) (z1 : dst.data.size ≤ 2 ^ 40) (z2 : lits.data.size ≤ 2 ^ 41) :
    ⦃ fun _ => simdExecFlat.Asks dst lits d k0 k cur s ⦄
    simdExecFlat dst lits (some d) k0 k cur (some s)
    ⦃ fun (dst', lits', c', st') _ => (dst'.data.size = dst.data.size ∧ same lits' lits ∧ kept c' (some d) ∧ lastOk st') ∧ moved st' (some s) c' k0 k ⦄ := by
  refine io_triple fun ask w => ?_
  have H := h dst lits d k0 k cur s ft z1 z2 ask
  obtain ⟨⟨lo, cn, v, pn, z⟩, ⟨fl, n0, n1, n2⟩, ⟨_, at'⟩, ⟨a0, a1⟩, ⟨b0, b1⟩⟩ := ask
  have s4 : s.data.size = 4 := by obtain ⟨_, q, s4, -⟩ := lo; cases q; exact s4
  have q := of_nat (k := k) (by omega); have q0 := of_nat (k := k0) n0
  rw [show (k.toInt - k0.toInt).toNat = k.toInt.toNat - k0.toInt.toNat by omega] at H
  obtain ⟨dst', s', e, r1, r2, r3⟩ := ExecAsm.does H ft z1 z2 lo cn v pn z (by omega) (by omega) (by rw [q0]; exact at') (fun _ => a0) (fun f => by rw [fl] at f; cases f) (by omega)
    (by rw [q, q0]; exact a1) b0 (by rw [q, q0]; exact b1) (fun h => by omega) w
  rw [q, q0] at r3
  exact ⟨_, e, ⟨r1, rfl, rfl, r2⟩, r3⟩
end minlz
