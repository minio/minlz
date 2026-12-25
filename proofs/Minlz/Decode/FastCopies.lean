import Minlz.Decode.FastCopy
import Minlz.Decode.Cross
/-! The fast loop's copies, continued: long ones, those that overlap, and the checks before all of them. -/
namespace Minlz.Decode
open Minlz.Asm
set_option maxHeartbeats 1000000
variable {dc : Dct} {a : Arch} {W : World} {M : Nat → Byte} {N last off n : Nat} {r out : Bytes} {s t : St}

theorem fast_no_ol (k : FastOk dc a W M N) (g : Go dc W M off n r out s) (hr : r.length ≤ N) (hn : n ≤ 64) (ho : 64 ≤ off) {l}
    (hl : l = .fast_copy_short_no_ol_memmove_move_8through16 ∧ n ≤ 16 ∨ l = .fast_copy_short_no_ol_memmove_move_17through32 ∧ 16 < n ∧ n ≤ 32 ∨
      l = .fast_copy_short_no_ol_memmove_move_33through64 ∧ 32 < n) :
    Does dc a W M (dec dc.dict W.size off r (grow dc.dict off n out)) l s := by
  have := g.inv.si; have h12 := g.r12; have := g.fits; have := g.n0; have := g.room
  have c16 := g.cp k 16
  have cn := g.cp k s.r12 (by omega) (by omega) (by omega) (by omega)
  have fin := g.fin k hr (by omega)
  rcases hl with ⟨rfl, h⟩ | ⟨rfl, h⟩ | ⟨rfl, h⟩
  · exact fast_copy_short_no_ol_memmove_move_8through16 _ (c16 (by omega) (by omega) (by omega) (by omega)) (by om) (by om) fin
  · exact fast_copy_short_no_ol_memmove_move_17through32 _ cn (by om) (by om) fin
  · exact fast_copy_short_no_ol_memmove_move_33through64 _ cn (by om) (by om) fin

theorem fast_long (k : FastOk dc a W M N) (g : Go dc W M off n r out s) (hr : r.length ≤ N) (hn : 64 ≤ n) (ho : n ≤ off) :
    Does dc a W M (dec dc.dict W.size off r (grow dc.dict off n out)) .fast_copy_long s := by
  have hsi := g.inv.si; have h12 := g.r12; have := g.fits; have ht := k.bufs.hi
  have cn := g.cp k s.r12 (by omega) (by omega) (by omega) (by omega)
  have rd := cn.rds
  have ⟨lo, hi, n0, nw, _, off', top⟩ := cn
  have fin := g.fin k hr ho
  cases a
  · ud; repeat x1s
    xj h
    · exact fast_copy_aligned s.m _ _ cn (by om) (cn.start s.m) (fun i h1 h2 => by dsimp only at h1 h2; omega) (by om)
        (by om) (by om) (fun _ _ => rfl) (fun _ _ => rfl) (fun _ _ => by dsimp only) (fun _ _ => by dsimp only) fin
    · omega
  · ud; xs
    exact .jmp (fast_copy_by32 s.m _ _ (.inr ⟨cn, rfl⟩) lo hi ht (by om) .start (Nat.le_refl _) (by om) rfl (by om)
      fun t e p => fin t e (p.cpd lo hi))

theorem fast_overlap (k : FastOk dc a W M N) (g : Go dc W M off n r out s) (hr : r.length ≤ N) (ho : off < n) :
    Does dc a W M (dec dc.dict W.size off r (grow dc.dict off n out)) .fast_copy_overlap s := by
  have hsi := g.inv.si; have hdi := g.inv.di; have h12 := g.r12; have hf := g.fits
  have ⟨hb, h11⟩ : off ≤ out.length ∧ s.r11 + off = s.si := by rcases g.src with q | ⟨_, q, _⟩ <;> first | exact q | omega
  have ht := k.bufs.hi; have hz := k.bufs.size; have o0 := g.inv.last; have h9 := g.inv.r9; have o1 := o0.1
  have tag : s.r10 < 256 := by
    have := g.r10
    match r, this with
    | [], h => simp only [num'] at h; omega
    | b :: _, h => simp only [num', Nat.mul_zero, Nat.add_zero] at h; have := b.isLt; omega
  have kk := fun (t : St) (e : Same [.ax, .cx, .dx, .bx, .r8, .r9, .r10, .f0, .f1, .f2, .f3] s t) (di : t.di = s.di + n) => after k g hr hb e di
  have P0 : ∀ e, Ag s.m s.m (spec s.m s.si off) s.si e s.si := fun _ => .start
  have old : ∀ x, x < s.si → s.m x = spec s.m s.si off x := fun x h => (spec_old h).symm
  cases a <;>
  · ud; xs; xj h1
    · ud; xs
      exact .jmp (loop_16 (D := s.si) (off := off) (n := n) _ ⟨o0.1, by omega, by omega, ht, P0 _, Nat.le_refl _, by om, tag⟩
        (by om) (by omega) h11 (kk _ (by same) (by om)))
    xs; xj h2
    · ud; xs
      exact .jmp (loop_4 (D := s.si) (off := off) (n := n) _ ⟨o0.1, by omega, by omega, ht, P0 _, Nat.le_refl _, by om, tag⟩
        (by om) (by omega) h11 (kk _ (by same) (by om)))
    xj h3
    · have o3 : off = 3 := by omega
      subst o3
      ud; xs
      refine .jmp (loop_3 (D := s.si) (n := n) _ 0 ⟨o0.1, by omega, by omega, ht, P0 _, Nat.le_refl _, by om, tag⟩
        (by om) h11 rfl ⟨0, by omega⟩ (fun j hj => ?_) (kk _ (by same) (by om)))
      dsimp only; rw [byte_le _ _ (by omega), old _ (by omega)]; exact spec_per o0.1 .one (by omega) (by omega)
    xs; xj h4
    · have o2 : off = 2 := by omega
      subst o2
      have v0 : ∀ j, j < 2 → s.m (s.r11 + j) = spec s.m s.si 2 (s.si + j) :=
        fun j hj => (old _ (by omega)).trans (spec_per o0.1 .one (by omega) (by omega))
      ud; xs; xj h5
      · refine loop_2 (D := s.si) (n := n) _ ⟨o0.1, by omega, by omega, ht, P0 _, Nat.le_refl _, by om, tag⟩
          (by om) (by om) (fun j hj => ?_) (kk _ (by same) (by om))
        dsimp only; rw [byte_lower (by omega), byte_le _ _ (by omega)]; exact v0 j hj
      · have hP := P0 (s.si + n)
        have hk : Mul 2 2 := .one
        xg (first | exact v0 _ (by omega) | back hk)
        refine .jmp (loop_2 (D := s.si) (n := n) _ ⟨o0.1, by omega, by omega, ht, hP.to (by om), by om, by om, tag⟩
          (by om) (by om) (fun j hj => ?_) (kk _ (by same) (by om)))
        dsimp only; rw [byte_lower (by omega), byte_le _ _ (by omega)]; back hk
    · have o1 : off = 1 := by omega
      subst o1
      xs
      refine .jmp (loop_1 (D := s.si) (n := n) _ ⟨o0.1, by omega, by omega, ht, P0 _, Nat.le_refl _, by om, tag⟩
        (by om) (fun x hx => ?_) (kk _ (by same) (by om)))
      dsimp only; rw [byte_lower (by omega), byte_le _ _ (by omega), old _ (by omega)]
      exact spec_per o0.1 (show Mul 1 (x - s.r11) from ⟨x - s.r11, by omega⟩) (by omega) (by omega)

/-- Before the checks: `n` bytes are to be copied from `off` back. -/
structure Ask (dc : Dct) (W : World) (M : Nat → Byte) (off n : Nat) (r out : Bytes) (s : St) : Prop where
  inv : Inv dc W M off r out s
  f : Fm W s
  r12 : s.r12 = n
  n0 : 0 < n
  nh : n < 33554432
  room : s.si + 16 ≤ W.hi
  next : 0 < r.length

set_option hygiene false in
macro "asks" : tactic => `(tactic|
  (have hsi := g.inv.si; have hdi := g.inv.di; have h12 := g.r12; have ht := k.bufs.hi; have hz := k.bufs.size; have hw := g.inv.hi
   have h9 := g.inv.r9; have o0 := g.inv.last; have hax := g.inv.ax; have h8 := g.inv.r8; have h0 := g.next; have hn := g.nh; have hs := k.bufs.shi
   have hsl := g.inv.slo; have hsz : W.size = W.hi - W.lo := rfl; have rm := g.room))
/-! The checks of the offset. Where the content is in a buffer of its own, the code reckons how many bytes before the output the copy begins, less 1, and says that
it reads the content if that is not negative. If it is, the number is near 2^64. -/
theorem csel_ae {x y a b : Nat} (h : b ≤ a) : (if (some (decide (a < b))).map (!·) = some true then x else y) = x := by simp [Nat.not_lt.mpr h]
theorem csel_b {x y a b : Nat} (h : a < b) : (if (some (decide (a < b))).map (!·) = some true then x else y) = y := by simp [h]
/-- What the code reckons, as numbers: the source in the output; and the source in the content, and how far before the output it is. -/
theorem reach_near {off L di : Nat} (h0 : 0 < off) (h1 : off ≤ L) (hd : di = L) (hw : L < W32) :
    ((((off - 1 : Nat) : Int) - (di : Int)) % W64).toNat = off + 18446744073709551615 - L := by omega
theorem reach_far {off L si lo ce e : Nat} (h1 : L < off) (hs : si = lo + L) (h2 : off ≤ ce + L) (hl : lo < 281474976710656) (hc : ce < 281474976710656) (ho : off < W32)
    (he : e = (((ce : Int) - (lo : Int)) % W64).toNat) : ((((si : Int) - (off : Int)) % W64).toNat + e) % W64 = ce + L - off := by omega
theorem Inv.cont (h : Inv dc W M last r out s) (K : ContOk dc a W M) : s.get (lenR a) = dc.cont.length ∧ s.get (endR a) = (((dc.cend : Int) - (W.lo : Int)) % W64).toNat := by
  obtain ⟨f0, f1, f2, f3, _⟩ := h.fr
  cases a
  · exact ⟨f2.trans K.len, f3.trans K.end'⟩
  · exact ⟨f0.trans K.len, f1.trans K.end'⟩

set_option hygiene false in
/-- `Go` of a later state. -/
macro "go" : tactic => `(tactic|
  exact ⟨g.inv.same (by same) rfl, ⟨g.f.dx, g.f.bx⟩, h12, g.n0, hn, by omega, rm, .inl ⟨by omega, by om⟩,
    g.inv.ld k.bufs (w := 1) (k := 0) rfl (by omega)⟩)
set_option hygiene false in
/-- The same of a copy from the content. -/
macro "goc" : tactic => `(tactic|
  exact ⟨g.inv.same (by same) rfl, ⟨g.f.dx, g.f.bx⟩, h12, g.n0, hn, by omega, rm, .inr ⟨rfl, by omega, by om, by om⟩,
    g.inv.ld k.bufs (w := 1) (k := 0) rfl (by omega)⟩)

/-- Runs up to where `t` applies, which is what is left of the block of a copy. -/
macro "run_until" t:tacticSeq : tactic => `(tactic| repeat first | ($t) | x1)
/-- What follows the checks. -/
theorem exec_ok (k : FastOk dc a W M N) (g : Go dc W M off n r out s) (hr : r.length ≤ N) : Run (code .fast dc.kind a) W (Post dc.had W M (dec dc.dict W.size off r (grow dc.dict off n out)))
    [.i (.cmp .d .r9 (.r .r12)), .jcc .b .fast_copy_overlap, .i (.cmp .d .r12 (.i 64)), .jcc .ae .fast_copy_long, .jmp .fast_copy_short] s := by
  have h9 := g.inv.r9; have o0 := g.inv.last; have h12 := g.r12; have hn := g.nh
  have G : ∀ z c l, Go dc W M off n r out { s with zf := z, cf := c, lf := l } := fun _ _ _ => ⟨g.inv.same (by same) rfl, ⟨g.f.dx, g.f.bx⟩, g.r12, g.n0, hn, g.fits, g.room, g.src, g.r10⟩
  xs; xj h3
  · exact fast_overlap k (G _ _ _) hr (by omega)
  xs; xj h4
  · exact fast_long k (G _ _ _) hr (by omega) (by omega)
  · exact .jmp (fast_short k (G _ _ _) hr (by omega) (by omega))
theorem exec_short_ok (k : FastOk dc a W M N) (g : Go dc W M off n r out s) (hr : r.length ≤ N) (hn' : n ≤ 64) :
    Run (code .fast dc.kind a) W (Post dc.had W M (dec dc.dict W.size off r (grow dc.dict off n out))) [.i (.cmp .d .r9 (.r .r12)), .jcc .b .fast_copy_overlap, .jmp .fast_copy_short] s := by
  have h9 := g.inv.r9; have o0 := g.inv.last; have h12 := g.r12; have hn := g.nh
  have G : ∀ z c l, Go dc W M off n r out { s with zf := z, cf := c, lf := l } := fun _ _ _ => ⟨g.inv.same (by same) rfl, ⟨g.f.dx, g.f.bx⟩, g.r12, g.n0, hn, g.fits, g.room, g.src, g.r10⟩
  xs; xj h3
  · exact fast_overlap k (G _ _ _) hr (by omega)
  · exact .jmp (fast_short k (G _ _ _) hr (by omega) (by omega))
theorem no_ol_ok (k : FastOk dc a W M N) (g : Go dc W M off n r out s) (hr : r.length ≤ N) (hn' : n ≤ 64) (ho : 64 ≤ off) :
    Run (code .fast dc.kind a) W (Post dc.had W M (dec dc.dict W.size off r (grow dc.dict off n out))) [.i (.cmp .q .r12 (.i 16)), .jcc .be .fast_copy_short_no_ol_memmove_move_8through16,
      .i (.cmp .q .r12 (.i 32)), .jcc .be .fast_copy_short_no_ol_memmove_move_17through32, .jmp .fast_copy_short_no_ol_memmove_move_33through64] s := by
  have h12 := g.r12
  have G : ∀ z c l, Go dc W M off n r out { s with zf := z, cf := c, lf := l } := fun _ _ _ => ⟨g.inv.same (by same) rfl, ⟨g.f.dx, g.f.bx⟩, g.r12, g.n0, g.nh, g.fits, g.room, g.src, g.r10⟩
  xs; xj h3
  · exact fast_no_ol k (G _ _ _) hr hn' ho (.inl ⟨rfl, by omega⟩)
  xs; xj h4
  · exact fast_no_ol k (G _ _ _) hr hn' ho (.inr (.inl ⟨rfl, by omega⟩))
  · exact .jmp (fast_no_ol k (G _ _ _) hr hn' ho (.inr (.inr ⟨rfl, by omega⟩)))
/-- Where a copy of 64 bytes or more from as far back reads, for the loops, and that they are right. -/
theorem Go.source (g : Go dc W M off n r out s) (k : FastOk dc a W M N) (hr : r.length ≤ N) (w : Nat) (hw : w ≤ off) (_ : 64 ≤ n) : ∃ G, Source W s.m G s.r11 s.si s.r12 w ∧
    ∀ t : St, Same keepF s t → Ag s.m t.m G s.si (s.si + s.r12) (s.si + s.r12) → Does dc a W M (dec dc.dict W.size off r (grow dc.dict off n out)) .fast_copy_done t := by
  have hsi := g.inv.si; have h12 := g.r12; have hf := g.fits
  rcases g.src with q | q
  · refine ⟨_, .inl ⟨off, hw, by omega, q.2, rfl⟩, fun t e p => fast_copy_done_ok k g hr e (g.inv.grown q.1 ?_)⟩
    rw [h12] at p; exact p.mtd (by omega) (by omega)
  · have := q.2.1
    refine ⟨_, .inr ⟨g.cp k s.r12 (by omega) (by omega) (by omega) (by omega), rfl⟩, fun t e p => g.fin k hr (by omega) t e ?_⟩
    exact p.cpd (by omega) (by omega)

/-- A copy that begins in the content and goes on in the output. -/
theorem fast_copy_cross_ok (k : FastOk dc a W M N) (g : Ask dc W M off n r out s) (hr : r.length ≤ N) (f : Far dc off n out s.r11) (h13 : s.r13 + 1 + out.length = off) :
    Does dc a W M (cpy dc.dict W.size n off r out) .fast_copy_cross s := by
  asks
  have K := k.cont f.rel
  have hc := Dct.has_cont f.rel; have fo := f.over; have fl := f.less; have fb := f.back; have f1 := g.f.dx; have f2 := g.f.bx; have k1 := K.top
  have done : ∀ u : St, out.length + n ≤ W.size → u.r11 = s.r11 → u.m = s.m → Same [.ax, .cx, .dx, .bx, .si, .di, .r8, .r9, .f0, .f1, .f2, .f3] s u → u.get (pieceR a) = off - out.length →
      u.get (leftR a) = out.length + n - off → Does dc a W M (cpy dc.dict W.size n off r out) .fast_copy_cross_piece u := by
    intro u hs u11 m e h1 h2
    obtain ⟨ax, cx, dx, bx, si, di, r8, r9, f0, f1', f2', f3, _⟩ := e
    have f' : Far dc off n out u.r11 := by rw [u11]; exact f
    have A := f'.at g.inv k.bufs K (by omega) m si di h1 h2
    rw [cpy_some hs (by rw [hc]; exact fb)]
    refine emb_fast.call (P := Crossed W s.m _ (out.length + n) u) .piece nofun u (cross_ok f'.per _ _ A) fun t c => ?_
    obtain ⟨⟨ax', cx', dx', bx', r8', r9', f0', f1'', f2'', f3', _⟩, csi, cdi, new, keep⟩ := c
    dsimp only [St.get, id] at *
    have I := g.inv.copy (n := n) (m := t.m) (t := t) (by omega) ⟨new, keep⟩ (by exact ⟨ax'.trans ax, cx'.trans cx, r8'.trans r8, r9'.trans r9, f0'.trans f0, f1''.trans f1', f2''.trans f2', f3'.trans f3, trivial⟩) rfl (by omega) (by omega)
    have tag : le t.m t.r8 1 = num' 1 r := I.ld k.bufs (w := 1) (k := 0) rfl (by omega)
    have := num'_lt 1 r
    cases a <;>
    · ud; xs; xj h
      · exact k.nofetch hr (I.same (by same) rfl) ⟨by om, by om⟩ h (by dsimp only; exact tag) (by om)
      · exact .jmp (k.stop (I.same (by same) rfl))
  cases a <;>
  · ud; xs; xj h1
    · exact g.inv.none_ (cpy_none (.inl (by omega))) rfl
    xs
    exact .jmp (done _ (by omega) rfl rfl (by same) (by ox) (by ox))

set_option hygiene false in
/-- The checks where the content is in a buffer of its own. The code is at their first instruction, or at the one after the check that there is room. -/
macro "checks" t:tacticSeq : tactic => `(tactic|
  (xs
   simp only [h9]
   rcases Nat.lt_or_ge out.length off with q | q
   · by_cases q2 : off ≤ cont.length + out.length
     · simp only [reach_far q hsi (show off ≤ cend + out.length by omega) (show W.lo < 281474976710656 by omega) (show cend < 281474976710656 by omega) o0.2 he, csel_ae (show s.di ≤ off - 1 by omega)]
       xj c1
       · omega
       xs; xj c2
       · exact fast_copy_cross_ok k ⟨g.inv.same (by same) rfl, ⟨g.f.dx, g.f.bx⟩, h12, g.n0, hn, rm, h0⟩ hr ⟨rfl, q, by om, q2, by om⟩ (by om)
       · ($t)
     · xj c1
       · exact g.inv.none_ (cpy_none (.inr (by omega))) rfl
       · omega
   · simp only [reach_near o0.1 q hdi (show out.length < W32 by omega), csel_b (show off - 1 < s.di by omega)]
     xj c1
     · omega
     xs; xj c2
     · omega
     · ($t)))
set_option hygiene false in
/-- What is known of the content. -/
macro "conts" : tactic => `(tactic|
  (have K := k.cont rfl
   have ⟨hlen, he⟩ := g.inv.cont K
   have k1 := K.lo; have k2 := K.top; have hc : List.length (Dct.dict ⟨⟨kt, kb, true⟩, ent, fr, cont, cend⟩).cont = cont.length := rfl
   have blo := k.bufs.dst
   dsimp only at k1 k2 hlen he))

theorem fast_copy_exec_ok (k : FastOk dc a W M N) (g : Ask dc W M off n r out s) (hr : r.length ≤ N) :
    Does dc a W M (cpy dc.dict W.size n off r out) .fast_copy_exec s := by
  asks
  obtain ⟨⟨kt, kb, kr⟩, ent, fr, cont, cend⟩ := dc
  cases kr
  · cases a <;>
    · ud; xs; xj h1
      · exact g.inv.none_ (cpy_none (.inr (by have := Dct.no_cont (dc := ⟨⟨kt, kb, false⟩, ent, fr, cont, cend⟩) rfl; omega))) rfl
      xs; xj h2
      · exact g.inv.none_ (cpy_none (.inl (by omega))) rfl
      rw [cpy_some (by omega) (by omega)]
      run_until (refine exec_ok k ?_ hr; go)
  · conts
    cases a <;>
    · dsimp only [St.get, lenR, endR] at hlen he
      ud; xs; xj h2
      · exact g.inv.none_ (cpy_none (.inl (by omega))) rfl
      checks
        rw [cpy_some (by omega) (by omega)]
        run_until (refine exec_ok k ?_ hr; first | go | goc)

theorem fast_copy_exec_short_ok (k : FastOk dc a W M N) (g : Ask dc W M off n r out s) (hr : r.length ≤ N) (hn' : n ≤ 64) :
    Does dc a W M (cpy dc.dict W.size n off r out) .fast_copy_exec_short s := by
  asks
  obtain ⟨⟨kt, kb, kr⟩, ent, fr, cont, cend⟩ := dc
  cases kr
  · cases a <;>
    · ud; xs; xj h1
      · exact g.inv.none_ (cpy_none (.inr (by have := Dct.no_cont (dc := ⟨⟨kt, kb, false⟩, ent, fr, cont, cend⟩) rfl; omega))) rfl
      xs; xj h2
      · exact g.inv.none_ (cpy_none (.inl (by omega))) rfl
      rw [cpy_some (by omega) (by omega)]
      run_until (refine exec_short_ok k ?_ hr hn'; go)
  · conts
    cases a <;>
    · dsimp only [St.get, lenR, endR] at hlen he
      ud; xs; xj h2
      · exact g.inv.none_ (cpy_none (.inl (by omega))) rfl
      checks
        rw [cpy_some (by omega) (by omega)]
        run_until (refine exec_short_ok k ?_ hr hn'; first | go | goc)

theorem fast_copy_short_no_ol_ok (k : FastOk dc a W M N) (g : Ask dc W M off n r out s) (hr : r.length ≤ N) (hn' : n ≤ 64) (ho : 64 ≤ off) :
    Does dc a W M (cpy dc.dict W.size n off r out) .fast_copy_short_no_ol s := by
  asks
  obtain ⟨⟨kt, kb, kr⟩, ent, fr, cont, cend⟩ := dc
  cases kr
  · cases a <;>
    · ud; xs; xj h1
      · exact g.inv.none_ (cpy_none (.inr (by have := Dct.no_cont (dc := ⟨⟨kt, kb, false⟩, ent, fr, cont, cend⟩) rfl; omega))) rfl
      xs; xj h2
      · exact g.inv.none_ (cpy_none (.inl (by omega))) rfl
      rw [cpy_some (by omega) (by omega)]
      run_until (refine no_ol_ok k ?_ hr hn' ho; go)
  · conts
    cases a <;>
    · dsimp only [St.get, lenR, endR] at hlen he
      ud
      checks
        xs; xj h2
        · exact g.inv.none_ (cpy_none (.inl (by omega))) rfl
        rw [cpy_some (by omega) (by omega)]
        run_until (refine no_ol_ok k ?_ hr hn' ho; first | go | goc)

/-- The loops, from where they start. -/
theorem fast_from64 (k : FastOk dc .amd64 W M N) (g : Go dc W M off n r out s) (hr : r.length ≤ N) (hn' : 64 ≤ n) (ho : 64 ≤ off) (h13 : s.r13 = s.r12 / 64)
    (h14 : s.r14 = s.si) (h15 : s.r15 = s.r12) : Does dc .amd64 W M (dec dc.dict W.size off r (grow dc.dict off n out)) .fast_copy_long_longlarge_big_loop_back s := by
  have := g.inv.si; have := g.fits; have := g.r12
  obtain ⟨G, S, fin⟩ := g.source k hr 64 ho hn'
  exact fast_copy_long_by64 s.m s s.r11 G S (by om) (by om) k.bufs.hi (by om) (by dsimp only; rw [h14]; exact .start) (by om) (by om) (by om) (by om)
    (by om) (by om) fin
theorem fast_from32 (k : FastOk dc .arm64 W M N) (g : Go dc W M off n r out s) (hr : r.length ≤ N) (hn' : 64 ≤ n) (ho : 64 ≤ off) (h13 : s.r13 = s.r11)
    (h14 : s.r14 = s.si) (h15 : s.r15 = s.r12) : Does dc .arm64 W M (dec dc.dict W.size off r (grow dc.dict off n out)) .fast_copy_long_longlarge_big_loop_back s := by
  have := g.inv.si; have := g.fits; have := g.r12
  obtain ⟨G, S, fin⟩ := g.source k hr 32 (by omega) hn'
  exact fast_copy_long_by32 s.m s G S (by om) (by om) k.bufs.hi (by om) (by dsimp only; rw [h14]; exact .start) (by om) (by om) (by om) (by om) fin
theorem fast_copy_exec_long_long_ok (k : FastOk dc a W M N) (g : Ask dc W M off n r out s) (hr : r.length ≤ N) (hn' : 64 ≤ n) (ho : 64 ≤ off) :
    Does dc a W M (cpy dc.dict W.size n off r out) .fast_copy_exec_long_long s := by
  asks
  obtain ⟨⟨kt, kb, kr⟩, ent, fr, cont, cend⟩ := dc
  cases kr
  · cases a <;>
    · ud; xs; xj h1
      · exact g.inv.none_ (cpy_none (.inr (by have := Dct.no_cont (dc := ⟨⟨kt, kb, false⟩, ent, fr, cont, cend⟩) rfl; omega))) rfl
      xs; xj h2
      · exact g.inv.none_ (cpy_none (.inl (by omega))) rfl
      rw [cpy_some (by omega) (by omega)]
      xs
      refine .jmp ?_
      first
        | (refine fast_from64 k ?_ hr hn' ho (by om) (by om) (by om); go)
        | (refine fast_from32 k ?_ hr hn' ho (by om) (by om) (by om); go)
  · conts
    cases a <;>
    · dsimp only [St.get, lenR, endR] at hlen he
      ud
      checks
        xs; xj h2
        · exact g.inv.none_ (cpy_none (.inl (by omega))) rfl
        rw [cpy_some (by omega) (by omega)]
        xs
        refine .jmp ?_
        first
          | (refine fast_from64 k ?_ hr hn' ho (by om) (by om) (by om); first | go | goc)
          | (refine fast_from32 k ?_ hr hn' ho (by om) (by om) (by om); first | go | goc)
end Minlz.Decode
