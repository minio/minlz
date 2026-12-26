import Minlz.Simd.Encode.Sites
/-! From the end of a match to the next search: the checks, the offset, the literals, and the token. -/
namespace Minlz.SimdEnc
open Minlz.Asm
open Minlz.Simd (Streams Match)
set_option maxHeartbeats 2000000
variable {l : L} {v : V} {a : Arch} {c : C} {W : World} {Q : St → Prop} {src : Bytes} {H : Nat → Byte} {w N B : Nat} {z z0 : Streams}

/-- What the registers have wherever an encoder is between two operations. -/
structure Core (W : World) (src : Bytes) (H : Nat → Byte) (w N B : Nat) (z : Streams) (s : St) : Prop where
  mm : Mm W src H w N s.m B z
  G : Regs W z s
  room : Room W src z
  acc : z.nacc < 32 ∧ z.acc < 2 ^ z.nacc
  ov : s.g 4 = Mtch.bit z.overlap
  ax : s.ax = W.slo
  dx : s.dx = src.length - 8
  f0 : s.f0 + 32 = src.length ∨ (src.length < 32 ∧ s.f0 + 32 = src.length + W64)
  f1 : s.f1 = z.pos
  /-- `src + 1 - rep`, which is below 0 if the source is at a very low address. -/
  f2 : (s.f2 + z.rep) % W64 = W.slo + 1 ∧ s.f2 < W64
  rep : 0 < z.rep ∧ z.rep ≤ max z.pos 1
/-- `s` with more operations, up to where `bx` was. -/
structure Next (W : World) (src : Bytes) (H : Nat → Byte) (w N B : Nat) (z : Streams) (s u : St) (z' : Streams) : Prop where
  core : Core W src H w N B z' u
  keep : Keeps src z z'
  pos : z'.pos = s.bx
  bx : u.bx = s.bx
  si : u.si = s.si
  di : u.di = s.di
  g6 : u.g 6 = s.g 6
  g19 : u.g 19 = s.g 19
/-- Nothing has changed, and the offset is where it was. -/
structure Slow (l : L) (c : C) (s u : St) : Prop where
  same : Same (.ax :: .bx :: .cx :: .dx :: .f1 :: slots) s u
  m : u.m = s.m
  r8 : clob l c = true ∨ u.get (off l c) = s.get (off l c)
/-- The slot for the shift of a dictionary's tables may change. -/
theorem Core.free {s u : St} (C : Core W src H w N B z s) (h : Same [.ax, .dx, .f1, .f0, .f2, .f3, .f4, .g 0, .g 1, .g 2, .g 3, .g 4, .g 5] s u) (m : u.m = s.m) : Core W src H w N B z u := by
  obtain ⟨mm, ⟨g1, g2, g3, g4, g5, g6, g7⟩, room, acc, ov, ax, dx, f0, f1, f2, rep⟩ := C
  simp only [Same, St.get, and_true] at h
  obtain ⟨h1, h2, h3, h4, h5, h6, h7, h8, h9, h10, h11, h12, h13⟩ := h
  exact ⟨by rw [m]; exact mm, ⟨h6.trans g1, h7.trans g2, h8.trans g3, h9.trans g4, h10.trans g5, h11.trans g6, h13.trans g7⟩, room, acc, h12.trans ov, h1.trans ax, h2.trans dx, (by rw [h4]; exact f0),
    h3.trans f1, by rw [h5]; exact f2, rep⟩
theorem Core.of {s u : St} (C : Core W src H w N B z s) (h : Same (.ax :: .dx :: .f1 :: slots) s u) (m : u.m = s.m) : Core W src H w N B z u :=
  C.free (by simp only [Same, St.get, and_true] at h ⊢; simp only [h, and_self]) m
theorem Core.up {B' : Nat} {s : St} (C : Core W src H w N B z s) (h : B ≤ B') : Core W src H w N B' z s := { C with mm := C.mm.up h }

theorem Enough.k {any : Bool} {n o k : Nat} (h : Fits.Enough any n o k) : n ≤ 32 ∨ (32 ≤ o ∧ n ≤ 288 * k) ∨ (o < 32 ∧ n ≤ 32 * k) := h.k
/-- The token, and the escapes of a long match. `x` is where the offset and the literals are written. -/
theorem emit_end (h : Here l c) (E : Env W src H w N) {s x : St} (C : Core W src H w N B z s) {zh : Streams} {n o M : Nat} {r : Bool} (mm : Mm W src H w N x.m B zh) (G : Regs W zh x)
    (hf : Half W src z zh z n o r M) (hM : s.bx = z.pos + n + M) (bx : x.bx = s.bx) (hl : x.get (ln l c) = M) (cx : x.get (tk l c) = Mtch.low n r) (en : Fits.Enough l.any M o (32768 - z.nTok))
    (r8 : l.any = true → x.get (off l c) = o) (ov : x.g 4 = s.g 4) (hs : Same [.ax, .dx, .si, .di, .f0, .g 6, .g 12, .g 13, .g 14, .g 15, .g 19] s x) (f2 : (x.f2 + o) % W64 = W.slo + 1 ∧ x.f2 < W64)
    (next : ∀ u z', Next W src H w N B z s u z' → z'.nTok < 32768 → Run (code l v a) W Q (code l v a (Mtch.to l c .x0)) u)
    (full : ∀ u z', Next W src H w N B z s u z' → z'.nTok = 32768 → Run (code l v a) W Q (code l v a (Mtch.to l c .x1)) u) : Run (code l v a) W Q (code l v a (.mtch c .start)) x := by
  have ax := C.ax; have dx := C.dx; have f0 := C.f0; have e := hf.mt.back; have p := hf.mt.pos; have e6 := E.len; have ⟨_, _, _, _⟩ := E.top
  simp only [Same, St.get, and_true] at hs
  refine mtch_site h E x (z := z) (z0 := z) (n := n) (o := o) (M := M) (r := r) (B := B) mm G hf hl (by omega) cx en r8 (ov.trans C.ov) fun u z' x1 x2 x3 x4 x5 x6 x7 x8 x9 x10 => ?_
  simp only [Same, St.get, and_true] at x1
  have nx : Next W src H w N B z s u z' := ⟨⟨x2, x3, x8, x9, x4, by omega, by omega, by omega, x5, by rw [x7, x1.2.2.2.2.2.2.1]; exact f2, by omega⟩, x10, by omega, by omega, by omega, by omega, by omega, by omega⟩
  exact ⟨next u z' nx, full u z' nx⟩
set_option hygiene false in
/-- The facts that omega needs of what holds before an operation. -/
macro "core" E:term "," C:term : tactic => `(tactic|
  (have e1 := Env.small $E; have e4 := Env.big $E; have e5 := Env.lits $E; have e6 := Env.len $E; have ⟨_, _, _, _⟩ := Env.top $E
   have ⟨r1, r2, r3, r4, r5, r6, r7⟩ := Core.room $C; have acc := Core.acc $C
   have f1 := Core.f1 $C; have f0 := Core.f0 $C; have f2 := Core.f2 $C; have f3 := Regs.tok (Core.G $C); have ax := Core.ax $C; have rp := Core.rep $C))
set_option hygiene false in
/-- `Slow`, from what the checks leave when they say no. -/
macro "slow_of" : tactic => `(tactic| (refine slow _ ⟨?_, p2, p3⟩; simp only [Same, St.get, and_true] at p1 ⊢; simp only [p1, and_self]))
/-- A match with literals before it, and a new offset. -/
theorem emit_copy (E : Env W src H w N) (s : St) (C : Core W src H w N B z s) (lt : z.nTok < 32768) (l1 : z.pos ≤ s.cx) (m : Match src s.cx (s.bx - s.cx) s.r8)
    (next : ∀ u z', Next W src H w N B z s u z' → z'.nTok < 32768 → Run (code l v a) W Q (code l v a (Mtch.to l .copy .x0)) u)
    (full : ∀ u z', Next W src H w N B z s u z' → z'.nTok = 32768 → Run (code l v a) W Q (code l v a (Mtch.to l .copy .x1)) u)
    (slow : ∀ u, Slow l .copy s u → Run (code l v a) W Q (code l v a (Fits.to l .copy .x1)) u) : Run (code l v a) W Q (code l v a (.fits .copy .start)) s := by
  have hh : Here l .copy := by cases l <;> trivial
  have hi : Offs.In l .copy := by cases l <;> trivial
  have hj : Lits.In l .copy := by cases l <;> trivial
  have e0 := m.le; have e2 := m.back; have e3 := m.pos
  core E, C
  refine fits_site hh s (by omega) (by omega) (fun _ => by omega) (by omega) (by omega) (by show s.r8 < _; omega) (fun u p1 p2 p3 p4 p5 p6 => ?_) (fun u p1 p2 p3 => by slow_of)
  simp only [Same, St.get, off, and_true] at p1
  have C' := C.of (u := u) (by simp only [Same, St.get, and_true]; simp only [p1, and_self]) p2
  have p3 : u.r8 = s.r8 := by rcases p3 with h | h; (cases l <;> cases h); exact h
  replace p4 := p4 rfl
  have go : Run (code l v a) W Q (code l v a (.offs .copy .start)) u := by
    refine offs_site hi E u C'.mm C'.G p3 (by omega) (by omega) (by omega) (by omega) acc fun t q1 q2 q5 q3 q4 => ?_
    replace q2 := q2 rfl
    have go : Run (code l v a) W Q (code l v a (.lits .copy .start)) t := by
      simp only [Same, St.get, off, and_true] at q1
      refine lits_site hj E t q3 q4 (n := s.cx - z.pos) (by omega) ⟨by exact (by omega : z.nTok ≤ 32768), by exact (by omega : z.nLL < 32768), by exact (by omega : z.nSym + 1 ≤ 32768), by exact (by omega : z.nEsc < 65536), ?_⟩
        (by omega) (by exact (by omega : z.nLits + W.s0 ≤ z.pos ∧ z.pos + 32 ≤ src.length ∧ z.pos + (s.cx - z.pos) ≤ src.length)) (by exact (by omega : t.f1 = z.pos)) (by omega) fun r t1 t2 t3 t4 t5 => ?_
      · have := Simd.rawBits_lt (o := s.r8) (by omega)
        show z.nRaw + 4 * ((z.nacc + Simd.rawBits s.r8) / 32) ≤ 131000; omega
      simp only [Same, St.get, off, and_true] at t1
      have t2 : r.r8 = s.r8 := by rcases t2 with h | h; (cases l <;> cases h); exact h.trans (q1.2.2.2.2.2.1.trans p3)
      have go : ∀ x : St, Same [.ax, .bx, .dx, .si, .di, .r8, ln l .copy, .f0, .f3, .f4, .g 0, .g 1, .g 2, .g 3, .g 4, .g 5, .g 6, .g 12, .g 13, .g 14, .g 15, .g 19] r x → x.m = r.m → ((x.f2 + s.r8) % W64 = W.slo + 1 ∧ x.f2 < W64) → x.get (tk l .copy) = 2 * r.get (fl l .copy) →
          Run (code l v a) W Q (code l v a (.mtch .copy .start)) x := fun x y1 y2 y3 y4 => by
        simp only [Same, St.get, off, and_true] at y1
        obtain ⟨y5, y6, y7, y8, y9, y10, y11, y12, y13, y14, y15, y16, y17, y18, y19, y20, y21⟩ := y1
        exact emit_end hh E C (n := s.cx - z.pos) (o := s.r8) (M := s.bx - s.cx) (r := false) (by rw [y2]; exact t3)
          ⟨y13.trans t4.tok, y14.trans t4.ll, y15.trans t4.sym, y16.trans t4.raw, y17.trans t4.lits, y18.trans t4.nacc, y20.trans t4.acc⟩
          ⟨rfl, .rfl, by omega, (fun h => nomatch h), fun _ => by omega, by rw [show z.pos + (s.cx - z.pos) = s.cx by omega]; exact m, C.room, lt, acc⟩
          (by omega) (by omega) (y11.trans (t1.2.2.2.2.2.1.trans (q5.trans p5))) (by rw [y4, t5]; unfold Mtch.low; simp) (by rw [← f3]; exact p6) (fun _ => y10.trans t2) (by omega)
          (by simp only [Same, St.get, and_true]; omega) y3 next full
      have e : code l v a (Lits.to l .copy .x0) = code l v a .join_copy := by cases l <;> rfl
      rw [e]
      have cx1 : r.get (fl l .copy) ≤ 1 := by rw [t5]; split <;> omega
      cases l <;> cases v <;> cases a <;>
      · uc; ys
        exact .jmp (go _ (by same) (by dsimp only) (by dsimp only; omega) (by dsimp only [St.get, tk, fl] at cx1 ⊢; omega))
    cases l <;> exact go
  cases l <;> exact go
/-- The same right behind another match, so without literals. -/
theorem emit_post (hh : Here l .post) (E : Env W src H w N) (s : St) (C : Core W src H w N B z s) (lt : z.nTok < 32768) (l1 : z.pos = s.cx) (m : Match src s.cx (s.bx - s.cx) s.r8)
    (next : ∀ u z', Next W src H w N B z s u z' → z'.nTok < 32768 → Run (code l v a) W Q (code l v a (Mtch.to l .post .x0)) u)
    (full : ∀ u z', Next W src H w N B z s u z' → z'.nTok = 32768 → Run (code l v a) W Q (code l v a (Mtch.to l .post .x1)) u)
    (slow : ∀ u, Slow l .post s u → Run (code l v a) W Q (code l v a (Fits.to l .post .x1)) u) : Run (code l v a) W Q (code l v a (.fits .post .start)) s := by
  have hi : Offs.In l .post := by cases l <;> first | trivial | exact hh.elim
  have e0 := m.le; have e2 := m.back; have e3 := m.pos
  core E, C
  refine fits_site hh s (by omega) (by omega) (fun e => by cases e) (by omega) (by omega) (by show s.r8 < _; omega) (fun u p1 p2 p3 p4 p5 p6 => ?_) (fun u p1 p2 p3 => by slow_of)
  simp only [Same, St.get, off, and_true] at p1
  have C' := C.of (u := u) (by simp only [Same, St.get, and_true]; simp only [p1, and_self]) p2
  have p3 : u.r8 = s.r8 := by rcases p3 with h | h; (cases l <;> cases h); exact h
  have go : Run (code l v a) W Q (code l v a (.offs .post .start)) u := by
    refine offs_site hi E u C'.mm C'.G p3 (by omega) (by omega) (by omega) (by omega) acc fun t q1 q2 q5 q3 q4 => ?_
    simp only [Same, St.get, off, and_true] at q1
    have go : ∀ x : St, Same [.ax, .bx, .dx, .si, .di, .r8, ln l .post, .f0, .f3, .f4, .g 0, .g 1, .g 2, .g 3, .g 4, .g 5, .g 6, .g 12, .g 13, .g 14, .g 15, .g 19] t x → x.m = t.m → ((x.f2 + s.r8) % W64 = W.slo + 1 ∧ x.f2 < W64) → x.get (tk l .post) = 0 →
        Run (code l v a) W Q (code l v a (.mtch .post .start)) x := fun x y1 y2 y3 y4 => by
      simp only [Same, St.get, off, and_true] at y1
      obtain ⟨y5, y6, y7, y8, y9, y10, y11, y12, y13, y14, y15, y16, y17, y18, y19, y20, y21⟩ := y1
      exact emit_end hh E C (n := 0) (o := s.r8) (M := s.bx - s.cx) (r := false) (by rw [y2]; exact q3.lit0)
        (Regs.lit0 ⟨y13.trans q4.tok, y14.trans q4.ll, y15.trans q4.sym, y16.trans q4.raw, y17.trans q4.lits, y18.trans q4.nacc, y20.trans q4.acc⟩)
        ⟨rfl, .rfl, by omega, (fun h => nomatch h), fun _ => by omega, by rw [Nat.add_zero, l1]; exact m, C.room, lt, acc⟩
        (by omega) (by omega) (y11.trans (q5.trans p5)) y4 (by rw [← f3]; exact p6) (fun _ => y10.trans (q1.2.2.2.2.2.1.trans p3)) (by omega)
        (by simp only [Same, St.get, and_true]; omega) y3 next full
    cases l <;> first
    | exact hh.elim
    | (cases v <;> cases a <;>
      · refine show Run _ W Q (code _ _ _ .join_post) t from ?_
        uc; ys
        exact .jmp (go _ (by same) (by dsimp only) (by dsimp only; omega) (by dsimp only [St.get, tk])))
  cases l <;> first | exact go | exact hh.elim
/-- A match from the offset for a repeat. -/
theorem emit_rep (E : Env W src H w N) (s : St) (C : Core W src H w N B z s) (lt : z.nTok < 32768) (l1 : z.pos ≤ s.cx) (m : Match src s.cx (s.bx - s.cx) z.rep) (r8 : s.get l.rep = z.rep)
    (next : ∀ u z', Next W src H w N B z s u z' → z'.nTok < 32768 → Run (code l v a) W Q (code l v a (Mtch.to l .rep .x0)) u)
    (full : ∀ u z', Next W src H w N B z s u z' → z'.nTok = 32768 → Run (code l v a) W Q (code l v a (Mtch.to l .rep .x1)) u)
    (slow : ∀ u, Slow l .rep s u → Run (code l v a) W Q (code l v a (Fits.to l .rep .x1)) u) : Run (code l v a) W Q (code l v a (.fits .rep .start)) s := by
  have hh : Here l .rep := by cases l <;> trivial
  have hj : Lits.In l .rep := by cases l <;> trivial
  have e0 := m.le; have e2 := m.back; have e3 := m.pos
  core E, C
  refine fits_site hh s (by omega) (by omega) (fun _ => by omega) (by omega) (by omega) (by show s.get l.rep < _; omega) (fun u p1 p2 p3 p4 p5 p6 => ?_) (fun u p1 p2 p3 => by slow_of)
  simp only [Same, St.get, off, and_true] at p1
  have C' := C.of (u := u) (by simp only [Same, St.get, and_true]; simp only [p1, and_self]) p2
  replace p4 := p4 rfl
  have go : Run (code l v a) W Q (code l v a (.lits .rep .start)) u := by
    refine lits_site hj E u C'.mm C'.G (n := s.cx - z.pos) (by omega) (by omega) (by omega) (by omega) (by omega) (by omega) fun r t1 t2 t3 t4 t5 => ?_
    simp only [Same, St.get, off, and_true] at t1
    have go : ∀ x : St, Same [.ax, .bx, .dx, .si, .di, l.rep, ln l .rep, .f0, .f2, .f3, .f4, .g 0, .g 1, .g 2, .g 3, .g 4, .g 5, .g 6, .g 12, .g 13, .g 14, .g 15, .g 19] r x → x.m = r.m → x.get (tk l .rep) = 2 * r.get (fl l .rep) + 1 →
        Run (code l v a) W Q (code l v a (.mtch .rep .start)) x := fun x y1 y2 y4 => by
      simp only [Same, St.get, off, and_true] at y1
      obtain ⟨y5, y6, y7, y8, y9, y10, y11, y12, yf, y13, y14, y15, y16, y17, y18, y19, y20, y21⟩ := y1
      exact emit_end hh E C (n := s.cx - z.pos) (o := z.rep) (M := s.bx - s.cx) (r := true) (by rw [y2]; exact t3)
        ⟨y13.trans t4.tok, y14.trans t4.ll, y15.trans t4.sym, y16.trans t4.raw, y17.trans t4.lits, y18.trans t4.nacc, y20.trans t4.acc⟩
        ⟨rfl, .rfl, by omega, fun _ => rfl, (fun h => nomatch h), by rw [show z.pos + (s.cx - z.pos) = s.cx by omega]; exact m, C.room, lt, acc⟩
        (by omega) (by omega) (y11.trans (t1.2.2.2.2.2.1.trans p5)) (by rw [y4, t5]; unfold Mtch.low; simp) (by rw [← f3, ← r8]; exact p6)
        (fun e => by
          have : clob l .rep = false := by cases l <;> first | rfl | cases e
          rw [this] at p3 t2; simp only [Bool.false_eq_true, false_or] at p3 t2; exact y10.trans (t2.trans (p3.trans r8))) (by omega)
        (by simp only [Same, St.get, and_true]; omega) (by rw [yf, t1.2.2.2.2.2.2.2.1, show u.f2 = s.f2 by omega]; exact f2) next full
    have e : code l v a (Lits.to l .rep .x0) = code l v a .join_rep := by cases l <;> rfl
    rw [e]
    have cx1 : r.get (fl l .rep) ≤ 1 := by rw [t5]; split <;> omega
    cases l <;> cases v <;> cases a <;>
    · uc; ys
      exact .jmp (go _ (by same) (by dsimp only) (by dsimp only [St.get, tk, fl] at cx1 ⊢; omega))
  cases l <;> exact go
end Minlz.SimdEnc
