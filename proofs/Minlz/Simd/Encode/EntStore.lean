import Minlz.Simd.Encode.Walk
/-! What an operation that copies an entry of the phrase book leaves: its raw bits and its token. -/
namespace Minlz.SimdEnc
open Minlz.Asm
open Minlz.Simd (Streams)
open Minlz.Encode (at')
-- Lean's own `omega`, which takes less time for the goals here.
attribute [-tactic] Minlz.Near.omega
set_option maxHeartbeats 4000000
variable {W : World} {src : Bytes} {H : Nat → Byte} {w N B : Nat} {m : Nat → Byte} {z : Streams}

/-- `k` more raw bits. -/
theorem Mm.raws (E : Env W src H w N) (h : Mm W src H w N m B z) {b x v k : Nat} (hb : b = W.lo + 163945 + z.nRaw) (hr : z.nRaw ≤ 131000)
    (hn : z.nTok ≤ 32768 ∧ z.nLL ≤ 32768 ∧ z.nSym ≤ 32768 ∧ z.nEsc ≤ 65536 ∧ W.xlo + z.nLits ≤ W.xhi) (hx : x = z.acc + v * 2 ^ z.nacc) (b32 : z.nacc + k < 64) :
    Mm W src H w N (Asm.put m b 4 (byteOf x)) B (z.raws v k) := by
  have e2 := E.st
  have k' := h.put E (a := b) (k := 4) (v := byteOf x) (by unfold Free; omega)
  subst hb
  refine { k' with raw := fun i hi => ?_ }
  change i < z.nRaw + 4 * ((z.nacc + k) / 32) at hi
  show _ = (if z.nRaw ≤ i ∧ i < z.nRaw + 4 then byteOf (z.acc + v * 2 ^ z.nacc) (i - z.nRaw) else z.raw i)
  split
  · next c => rw [show W.lo + 163945 + i = W.lo + 163945 + z.nRaw + (i - z.nRaw) by omega, put_at (by omega), hx]
  · next c => exact k'.raw i (by omega)
/-- With an entry as with a match, there is room for the next operation. -/
theorem Room.ent (R : Room W src z) (lt : z.nTok < 32768) {l e n : Nat} (he : e < 65535) (hp : z.pos + l + n ≤ src.length) : Room W src (z.ent src l e n) := by
  obtain ⟨r1, r2, r3, r4, r5, r6, r7⟩ := R
  have a := Simd.Ent.ent_at (s := z) (src := src) (l := l) (e := e) (n := n)
  simp only [Streams.at, Simd.Pos.mk.injEq] at a
  obtain ⟨a1, a2, a3, a4, a5, a6, a7⟩ := a
  have t : (z.ent src l e n).nTok = z.nTok + 1 := rfl
  have := (Simd.Ent.log_ok he).1
  constructor
  · omega
  · rw [a1, t]; split <;> omega
  · rw [a2, t]; omega
  · rw [a3, t]; split <;> omega
  · rw [a4, t]; omega
  · rw [a5, a7]; omega
  · rw [a7]; omega
theorem xor_top {x b : Nat} (h : 2 ^ b ≤ x) (h' : x < 2 * 2 ^ b) : x ^^^ 2 ^ b = x - 2 ^ b := by
  have p : 0 < 2 ^ b := Nat.pow_pos (by decide)
  have d : x / 2 ^ b = 1 := by rw [Nat.div_eq_iff p]; omega
  have e := Nat.div_add_mod (x ^^^ 2 ^ b) (2 ^ b)
  have f := Nat.div_add_mod x (2 ^ b)
  rw [Nat.xor_div_two_pow, d, Nat.div_self p, Nat.xor_mod_two_pow, Nat.mod_self, Nat.xor_zero, Nat.xor_self, Nat.mul_zero, Nat.zero_add] at e
  rw [d] at f; omega
variable {l : L} {v : V} {a : Arch} {d : Nat} {z0 : Streams}
set_option hygiene false in
/-- The code from the literals of an entry to its token. The names are those of `ent_ok`. -/
macro "ent_run" : tactic => `(tactic|
  (y1; y1
   first
   | (rw [ue, hk])
   | (rw [ue]; y1; rw [lz]; y1; y1; rw [ite_eq_left (by simp)])
   iterate 3 y1
   first
   | refine Run.shlv' b q (by rfl) (by omega) (by dsimp only [St.get]; rw [Nat.one_mul]; exact hq) (by omega) ?_
   | (y1; refine Run.shlv' b q (by rfl) (by omega) (by dsimp only [St.get]; rw [Nat.one_mul]; exact hq) (by omega) ?_)
   dsimp only [St.set, St.get, St.fl]; (try gs)
   y1; rw [xt]
   y1; y1
   first
   | refine Run.shlv' z.nacc X (by dsimp only [St.get]; gm) (by omega) (by exact hX) (by omega) ?_
   | (y1; refine Run.shlv' z.nacc X (by dsimp only [St.get]; gm) (by omega) (by exact hX) (by omega) ?_)
   dsimp only [St.set, St.get, St.fl]; (try gs)
   y1; rw [q7, orr]
   first
   | (y1; y1; rw [q6, a3]; refine Run.shrv' (32 * ((z.nacc + b) / 32)) (by rfl) (by omega) ?_)
   | (y1; y1; y1; y1; rw [q6, a3]; refine Run.shrv' (32 * ((z.nacc + b) / 32)) (by rfl) (by omega) ?_)
   dsimp only [St.set, St.get, St.fl]; (try gs)
   ys
   xj full
   · exact (go _ (by same) (by dsimp only; exact put_congr (put_congr rfl (by gm) rfl) (by gm) (tok _ (by gm))) (by gm) (by gm) (by gm) (by gm) (by gm) (by gm)).1 (by omega)
   · exact (go _ (by same) (by dsimp only; exact put_congr (put_congr rfl (by gm) rfl) (by gm) (tok _ (by gm))) (by gm) (by gm) (by gm) (by gm) (by gm) (by gm)).2 (by omega)))
/-- A token can have the number of an entry that is not empty. -/
theorem entry_lt (gv : Booked l v W) {x q n : Nat} (e : Encode.Ent src W.book x q n) : q < 65535 := by
  have a := e.len; have b := e.num; have c := e.six
  rcases Nat.lt_or_ge q 65535 with h | h
  · exact h
  · have h' : q = 65535 := by omega
    rw [h', gv.last] at a; rw [← a] at c; exact absurd c (by decide)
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
  obtain ⟨q1, q2, q3, q4, q5, q6, q7⟩ := p4
  replace q1 : u.f3 = z.nTok := q1
  replace q4 : u.g 1 = W.lo + 163945 + z.nRaw := q4
  replace q6 : u.g 3 = z.nacc := q6
  replace q7 : u.g 5 = z.acc := q7
  have cx1 : u.cx = if c = 0 then 0 else 1 := by cases l <;> exact p5
  have tok : ∀ y, y = 2 * u.cx + 4 * Nat.log2 (s.r9 + 1) + 136 → y = Simd.Ent.tokOf c s.r9 := fun y h => by rw [h, cx1]; unfold Simd.Ent.tokOf; omega
  have cx2 : u.cx ≤ 1 := by rw [cx1]; split <;> omega
  have lz : clz (s.r9 + 1) ^^^ 63 = Nat.log2 (s.r9 + 1) := clz_log (by omega) (by omega)
  have xt := xor_top (x := s.r9 + 1) (b := Nat.log2 (s.r9 + 1)) L2 (by omega)
  have L4 : 2 ^ Nat.log2 (s.r9 + 1) ≤ 2 ^ 15 := Nat.pow_le_pow_right (by decide) L1
  have a32 : 2 ^ z.nacc ≤ 2 ^ 31 := Nat.pow_le_pow_right (by decide) (by omega)
  simp only [Nat.reducePow] at L4 a32
  have x46 : (s.r9 + 1 - 2 ^ Nat.log2 (s.r9 + 1)) * 2 ^ z.nacc ≤ 32768 * 2147483648 := Nat.mul_le_mul (by omega) a32
  have orr : (s.r9 + 1 - 2 ^ Nat.log2 (s.r9 + 1)) * 2 ^ z.nacc ||| z.acc = z.acc + (s.r9 + 1 - 2 ^ Nat.log2 (s.r9 + 1)) * 2 ^ z.nacc := by
    rw [Nat.mul_comm, ← Nat.two_pow_add_eq_or_of_lt acc.2, Nat.add_comm]
  have a3 := Offs.and32 (x := z.nacc + Nat.log2 (s.r9 + 1)) (by omega)
  have e : code l v a (Lits.to l .ent .x0) = code l v a .join_ent := by cases l <;> first | rfl | (cases hb; done)
  rw [e]
  clear p3 p5 C M
  generalize hX : (s.r9 + 1 - 2 ^ Nat.log2 (s.r9 + 1)) * 2 ^ z.nacc = X at *
  generalize hr : s.r9 + 1 - 2 ^ Nat.log2 (s.r9 + 1) = r at *
  generalize hq : 2 ^ Nat.log2 (s.r9 + 1) = q at *
  generalize hk : Nat.log2 (s.r9 + 1) = b at *
  cases l <;> first
  | (cases hb; done)
  | (cases v <;> cases a <;>
    each_goal
      uc; ent_run)
end Minlz.SimdEnc
