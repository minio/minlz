import Minlz.Simd.Encode.Walk
import Minlz.Simd.Encode.EntStore
import Minlz.Simd.Encode.Sites.Write
/-! An entry of the phrase book as the next operation, and how the encoder goes on behind it. -/
namespace Minlz.SimdEnc
open Minlz.Asm
open Minlz.Simd (Streams Match)
open Minlz.Encode (at')
-- Lean's own `omega`, which takes less time for the goals here.
attribute [-tactic] Minlz.Near.omega
set_option maxHeartbeats 4000000
variable {W : World} {src : Bytes} {H : Nat → Byte} {B d : Nat} {z z0 : Streams} {l : L} {v : V} {a : Arch}

/-- The operation is written: its literals, its raw bits, and its token. -/
theorem ent_ok (hb : l.book = true) (E : Env W src H (ew l v) (size l v)) (s : St) (I : Walk l v W src H z0 z B s) (tabs : l.top = false → s.si = W.tlo) {x n : Nat} (cx : s.cx = x) (bx : s.bx = x + n)
    (e : Encode.Ent src W.book x s.r9 n) (l1 : z.pos ≤ x) (hB : B ≤ x + n) (hd : d < x + n) (nl : s.get (nr l .ent) = x - z.pos) (c1 : x ≤ z.pos + 288) (c2 : z.pos + 32 ≤ src.length) (k : Goes l v a W src H z0 d) :
    Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a (.lits .ent .start)) s := by
  have hj : Lits.In l .ent := by cases l <;> first | (cases hb; done) | trivial
  have hc : Here l .copy := by cases l <;> trivial
  have C := I.core; have M := C.mm; have lt := I.lt
  have dx := C.dx; have e0 := e.fit; have e2 := e.six; have e3 := e.num
  have he : s.r9 < 65535 := entry_lt (I.bk hb) e
  have K := Simd.Ent.Kept.ent (b := W.book) (src := src) (s := z) (n := n) (l := x - z.pos) (e := s.r9) (by omega) C.acc C.rep.1 (by omega) he e.len (by omega) (by rw [show z.pos + (x - z.pos) = x by omega]; exact e.eq)
  have R' := C.room.ent lt (l := x - z.pos) (n := n) he (by omega)
  have ac := (Simd.Ent.ent_codes (b := W.book) (src := src) (s := z) (n := n) (l := x - z.pos) (e := s.r9) C.acc C.rep.1 (by omega) he e.len (by omega) (by rw [show z.pos + (x - z.pos) = x by omega]; exact e.eq)).bits
  have ⟨L1, L2, L3⟩ := Simd.Ent.log_ok he
  have g6 := fun u g => I.keep.ent (g' := u) hb K g
  have nn := K.count
  core E, C
  have a1 := E.args.1; have st := E.st
  refine lits_site hj E s M C.G nl (by omega) (by omega) (by omega) (by omega) ax fun u p1 _ p3 p4 p5 => ?_
  simp only [Same, St.get, off, ln, and_true] at p1
  have ue : u.r9 = s.r9 := by omega
  generalize hl : x - z.pos = c at *
  -- What memory and the slots have behind it.
  have fin : ∀ t : St, Same [.ax, .bx, .dx, .si, .di, .f0, .f2, .f4, .g 0, .g 2, .g 4, .g 19] u t →
      t.m = Asm.put (Asm.put u.m (u.g 1) 4 (byteOf (z.acc + (s.r9 + 1 - 2 ^ Nat.log2 (s.r9 + 1)) * 2 ^ z.nacc))) (W.lo + z.nTok + 105) 1 (byteOf (Simd.Ent.tokOf c s.r9)) →
      t.f3 = z.nTok + 1 → t.f1 = s.bx → t.g 1 = u.g 1 + 4 * ((z.nacc + Nat.log2 (s.r9 + 1)) / 32) → t.g 3 = (z.nacc + Nat.log2 (s.r9 + 1)) % 32 →
      t.g 5 = (z.acc + (s.r9 + 1 - 2 ^ Nat.log2 (s.r9 + 1)) * 2 ^ z.nacc) / 2 ^ (32 * ((z.nacc + Nat.log2 (s.r9 + 1)) / 32)) → t.g 6 = (s.g 6 + 1) % W64 →
      Core W src H (ew l v) (size l v) B (z.ent src c s.r9 n) t ∧ Since l W src H z0 (z.ent src c s.r9 n) (t.g 6) ∧ (∃ K, Books W l.books (t.g l.shift) K) := fun t t1 t2 t3 t4 t5 t6 t7 t8 => by
    simp only [Same, St.get, and_true] at t1
    have ⟨q1, q2, q3, q4, q5, q6, q7⟩ := p4
    have m1 := p3.raws E (b := u.g 1) (x := z.acc + (s.r9 + 1 - 2 ^ Nat.log2 (s.r9 + 1)) * 2 ^ z.nacc) (v := s.r9 + 1 - 2 ^ Nat.log2 (s.r9 + 1)) (k := Nat.log2 (s.r9 + 1)) q4 (by exact (by omega : z.nRaw ≤ 131000))
      ⟨by exact (by omega : z.nTok ≤ 32768), by exact (by split <;> omega : z.nLL + (if c = 0 then 0 else 1) ≤ 32768), by exact (by omega : z.nSym ≤ 32768), by exact (by split <;> omega : z.nEsc + (if 32 < c then 1 else 0) ≤ 65536),
        by exact (by omega : W.xlo + (z.nLits + c) ≤ W.xhi)⟩ rfl (by exact (by omega : z.nacc + Nat.log2 (s.r9 + 1) < 64))
    have m2 := m1.tk E (a := W.lo + z.nTok + 105) (v := Simd.Ent.tokOf c s.r9) (t := Simd.Ent.tokOf c s.r9) (by show _ = W.lo + 105 + z.nTok; omega)
      ⟨by omega, by omega, .inr (.inr (.inl ⟨by show W.lo + 105 + z.nTok ≤ _; omega, by omega⟩)), by exact (by omega : z.nTok ≤ 32768), by exact (by split <;> omega : z.nLL + (if c = 0 then 0 else 1) ≤ 32768),
        by exact (by omega : z.nSym ≤ 32768), by exact (by split <;> omega : z.nEsc + (if 32 < c then 1 else 0) ≤ 65536), by exact (by omega : W.xlo + (z.nLits + c) ≤ W.xhi)⟩ rfl
    refine ⟨⟨by rw [t2]; exact { m2 with }, ⟨t3, by rw [t1.2.2.2.2.2.2.2.1]; exact q2, by rw [t1.2.2.2.2.2.2.2.2.1]; exact q3, by rw [t5, q4, Nat.add_assoc]; rfl, by rw [t1.2.2.2.2.2.2.2.2.2.1]; exact q5, t6, t7⟩, R', ac, ?_, by omega, by omega, by omega,
      by rw [t4]; show _ = z.pos + (c + n); omega, ?_, ?_⟩, g6 _ t8, ?_⟩
    · show _ = Mtch.bit z.overlap; have := C.ov; omega
    · show (t.f2 + z.rep) % W64 = _ ∧ _; omega
    · show 0 < z.rep ∧ z.rep ≤ max (z.pos + (c + n)) 1; omega
    · by_cases hz : l.books = []
      · rw [hz]; exact ⟨W64, fun h hh => Nat.lt_of_le_of_lt (Nat.div_le_self _ _) hh, fun _ h => absurd h List.not_mem_nil⟩
      · rw [show t.g l.shift = s.g l.shift by cases l <;> first | (exact absurd rfl hz) | (dsimp only [L.shift]; omega) | (cases hb; done)]; exact I.books
  -- Behind it, the encoder goes on as behind a match.
  have go : ∀ t : St, Same [.ax, .bx, .dx, .si, .di, .f0, .f2, .f4, .g 0, .g 2, .g 4, .g 19] u t →
      t.m = Asm.put (Asm.put u.m (u.g 1) 4 (byteOf (z.acc + (s.r9 + 1 - 2 ^ Nat.log2 (s.r9 + 1)) * 2 ^ z.nacc))) (W.lo + z.nTok + 105) 1 (byteOf (Simd.Ent.tokOf c s.r9)) →
      t.f3 = z.nTok + 1 → t.f1 = s.bx → t.g 1 = u.g 1 + 4 * ((z.nacc + Nat.log2 (s.r9 + 1)) / 32) → t.g 3 = (z.nacc + Nat.log2 (s.r9 + 1)) % 32 →
      t.g 5 = (z.acc + (s.r9 + 1 - 2 ^ Nat.log2 (s.r9 + 1)) * 2 ^ z.nacc) / 2 ^ (32 * ((z.nacc + Nat.log2 (s.r9 + 1)) / 32)) → t.g 6 = (s.g 6 + 1) % W64 →
      (z.nTok + 1 = 32768 → Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a (Mtch.to l .copy .x1)) t) ∧
      (z.nTok + 1 < 32768 → Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a (Mtch.to l .copy .x0)) t) := fun t t1 t2 t3 t4 t5 t6 t7 t8 => by
    have ⟨C', K', B'⟩ := fin t t1 t2 t3 t4 t5 t6 t7 t8
    simp only [Same, St.get, and_true] at t1
    have ps : (z.ent src c s.r9 n).pos = x + n := show z.pos + (c + n) = _ by omega
    refine ⟨fun full => full_ok hc E t C' K' full (by omega) (by omega), fun lt' => ?_⟩
    exact after hc E t ⟨C', K', lt', I.bk, B', by rw [ps]; have := I.s0; omega⟩ (fun h => by have := tabs h; omega) (by rw [ps]; omega) (by omega) (by omega) (by omega) k
  clear fin K R' ac g6 nn I
  have e : code l v a (Lits.to l .ent .x0) = code l v a .join_ent := by cases l <;> first | rfl | (cases hb; done)
  rw [e]
  exact ent_code hb E C.room C.acc lt u p4.tok p4.raw p4.nacc p4.acc ue he (by cases l <;> exact p5) fun t t1 t2 t3 t4 t5 t6 t7 t8 =>
    go t t1 t2 t3 (t4.trans p1.2.1) t5 t6 t7 (by rw [t8, show u.g 6 = s.g 6 by omega])
end Minlz.SimdEnc
