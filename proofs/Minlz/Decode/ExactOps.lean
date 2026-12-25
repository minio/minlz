import Minlz.Decode.ExactCopy
/-! The exact loop, from a tag to the copy. Unlike the fast loop, it checks before each load that the block goes on. -/
namespace Minlz.Decode
open Minlz.Asm
open Minlz.Block (num length)
set_option maxHeartbeats 2000000
variable {dc : Dct} {a : Arch} {W : World} {M : Nat → Byte} {N last off n j : Nat} {r out : Bytes} {s s' : St} {t b1 b2 b3 : Byte}

/-! ### The checks before a copy -/
set_option hygiene false in
macro "askse" : tactic => `(tactic|
  (have hsi := g.inv.si; have hdi := g.inv.di; have h12 := g.dx; have ht := k.bufs.hi; have hz := k.bufs.size; have hw := g.inv.hi
   have h9 := g.inv.r9; have o0 := g.inv.last; have hax := g.inv.ax; have hn := g.nh; have n0 := g.n0
   have hsz : W.size = W.hi - W.lo := rfl))
set_option hygiene false in
macro "goe" : tactic => `(tactic| exact ⟨⟨g.inv.same (by same) rfl, h12, g.n0, hn⟩, by omega, .inl ⟨by omega, by om⟩⟩)
set_option hygiene false in
/-- The same of a copy from the content. -/
macro "goec" : tactic => `(tactic| exact ⟨⟨g.inv.same (by same) rfl, h12, g.n0, hn⟩, by omega, .inr ⟨rfl, by omega, by om, by om⟩⟩)

/-- What follows the checks. -/
theorem exec_okE (k : ExactOk dc a W M N) (g : GoE dc W M off n r out s) (hr : r.length ≤ N) : Run (code .exact dc.kind a) W (Post dc.had W M (dec dc.dict W.size off r (grow dc.dict off n out)))
    [.i (.cmp .d .r9 (.r .dx)), .jcc .b .remain_copy_overlap, .i (.cmp .d .dx (.i 64)), .jcc .ae .remain_copy_long, .jmp .remain_copy_short] s := by
  have h9 := g.inv.r9; have o0 := g.inv.last; have h12 := g.dx; have hn := g.nh
  have G : ∀ z c l, GoE dc W M off n r out { s with zf := z, cf := c, lf := l } := fun _ _ _ => ⟨⟨g.inv.same (by same) rfl, g.dx, g.n0, hn⟩, g.fits, g.src⟩
  xs; xj h3
  · exact remain_overlap k (G _ _ _) hr (by omega)
  xs; xj h4
  · exact remain_long k (G _ _ _) hr (by omega) (by omega)
  · exact .jmp (remain_short k (G _ _ _) hr (by omega) (by omega))
theorem exec_short_okE (k : ExactOk dc a W M N) (g : GoE dc W M off n r out s) (hr : r.length ≤ N) (hn' : n ≤ 64) :
    Run (code .exact dc.kind a) W (Post dc.had W M (dec dc.dict W.size off r (grow dc.dict off n out))) [.i (.cmp .d .r9 (.r .dx)), .jcc .b .remain_copy_overlap, .jmp .remain_copy_short] s := by
  have h9 := g.inv.r9; have o0 := g.inv.last; have h12 := g.dx; have hn := g.nh
  have G : ∀ z c l, GoE dc W M off n r out { s with zf := z, cf := c, lf := l } := fun _ _ _ => ⟨⟨g.inv.same (by same) rfl, g.dx, g.n0, hn⟩, g.fits, g.src⟩
  xs; xj h3
  · exact remain_overlap k (G _ _ _) hr (by omega)
  · exact .jmp (remain_short k (G _ _ _) hr (by omega) (by omega))
theorem no_ol_okE (k : ExactOk dc a W M N) (g : GoE dc W M off n r out s) (hr : r.length ≤ N) (hn' : n ≤ 64) (h4 : 4 ≤ n) (ho : 64 ≤ off) :
    Run (code .exact dc.kind a) W (Post dc.had W M (dec dc.dict W.size off r (grow dc.dict off n out))) [.i (.cmp .q .dx (.i 8)), .jcc .be .remain_copy_short_no_ol_memmove_move_4through8,
      .i (.cmp .q .dx (.i 16)), .jcc .be .remain_copy_short_no_ol_memmove_move_8through16, .i (.cmp .q .dx (.i 32)), .jcc .be .remain_copy_short_no_ol_memmove_move_17through32,
      .jmp .remain_copy_short_no_ol_memmove_move_33through64] s := by
  have h12 := g.dx
  have cn := g.cp k (by omega)
  have fin := g.fin k hr (by omega)
  xs; xj h
  · exact remain_copy_short_no_ol_memmove_move_4through8 _ cn (by om) (by om) fin
  xs; xj h
  · exact remain_copy_short_no_ol_memmove_move_8through16 _ cn (by om) (by om) fin
  xs; xj h
  · exact remain_copy_short_no_ol_memmove_move_17through32 _ cn (by om) (by om) fin
  · exact .jmp (remain_copy_short_no_ol_memmove_move_33through64 _ cn (by om) (by om) fin)
/-- Where a copy of 64 bytes or more from as far back reads, for the loops, and that they are right. -/
theorem GoE.source (g : GoE dc W M off n r out s) (k : ExactOk dc a W M N) (hr : r.length ≤ N) (w : Nat) (hw : w ≤ off) (_ : 64 ≤ n) : ∃ G, Source W s.m G s.bx s.si s.dx w ∧
    ∀ t : St, Same keepR s t → Ag s.m t.m G s.si (s.si + s.dx) (s.si + s.dx) → DoesE dc a W M (dec dc.dict W.size off r (grow dc.dict off n out)) .remain_copy_done t := by
  have hsi := g.inv.si; have h12 := g.dx; have hf := g.fits
  rcases g.src with q | q
  · refine ⟨_, .inl ⟨off, hw, by omega, q.2, rfl⟩, fun t e p => remain_copy_done_ok k g hr e (g.inv.grown q.1 ?_)⟩
    rw [h12] at p; exact p.mtd (by omega) (by omega)
  · have := q.2.1
    refine ⟨_, .inr ⟨g.cp k (by omega), rfl⟩, fun t e p => g.fin k hr (by omega) t e ?_⟩
    exact p.cpd (by omega) (by omega)

/-- `ox`, by the names of the exact loop. -/
macro "oxe" : tactic => `(tactic| first | omega | (dsimp only [pieceR, leftR, exactR, St.get]; done) | (dsimp only [pieceR, leftR, exactR, St.get]; omega))
/-- A copy that begins in the content and goes on in the output. -/
theorem remain_copy_cross_ok (k : ExactOk dc a W M N) (g : AskE dc W M off n r out s) (hr : r.length ≤ N) (f : Far dc off n out s.bx) (h10 : s.r10 + 1 + out.length = off) :
    DoesE dc a W M (cpy dc.dict W.size n off r out) .remain_copy_cross s := by
  askse
  have K := k.cont f.rel
  have hc := Dct.has_cont f.rel; have fo := f.over; have fl := f.less; have fb := f.back; have k1 := K.top
  have done : ∀ u : St, out.length + n ≤ W.size → u.bx = s.bx → u.m = s.m → Same [.ax, .cx, .si, .di, .r8, .r9, .f0, .f1, .f2, .f3] s u →
      (u.ren exactR.to).get (pieceR a) = off - out.length → (u.ren exactR.to).get (leftR a) = out.length + n - off → DoesE dc a W M (cpy dc.dict W.size n off r out) .remain_copy_cross_piece u := by
    intro u hs ubx m e h1 h2
    obtain ⟨ax, cx, si, di, r8, r9, f0, f1', f2', f3, _⟩ := e
    have f' : Far dc off n out (u.ren exactR.to).r11 := by rw [show (u.ren exactR.to).r11 = s.bx from ubx]; exact f
    have A := f'.at (t := u.ren exactR.to) g.inv k.bufs K (by omega) m si di h1 h2
    rw [cpy_some hs (by rw [hc]; exact fb)]
    refine emb_exact.call (P := Crossed W s.m _ (out.length + n) (u.ren exactR.to)) .piece nofun u (cross_ok f'.per _ _ A) fun t c => ?_
    obtain ⟨⟨ax', cx', _, _, r8', r9', f0', f1'', f2'', f3', _⟩, csi, cdi, new, keep⟩ := c
    dsimp only [St.get, exactR] at *
    have I := g.inv.copy (n := n) (m := t.m) (t := t) (by omega) ⟨new, keep⟩ (by exact ⟨ax'.trans ax, cx'.trans cx, r8'.trans r8, r9'.trans r9, f0'.trans f0, f1''.trans f1', f2''.trans f2', f3'.trans f3, trivial⟩) rfl (by omega) (by omega)
    cases a <;> (ud; exact .jmp (k.loop hr I))
  cases a <;>
  · ud; xs; xj h1
    · exact g.inv.none_ (cpy_none (.inl (by omega))) rfl
    xs
    exact .jmp (done _ (by omega) rfl rfl (by same) (by oxe) (by oxe))

set_option hygiene false in
/-- `checks`, by the names of the exact loop. -/
macro "checkse" t:tacticSeq : tactic => `(tactic|
  (xs
   simp only [h9]
   rcases Nat.lt_or_ge out.length off with q | q
   · by_cases q2 : off ≤ cont.length + out.length
     · simp only [reach_far q hsi (show off ≤ cend + out.length by omega) (show W.lo < 281474976710656 by omega) (show cend < 281474976710656 by omega) o0.2 he, csel_ae (show s.di ≤ off - 1 by omega)]
       xj c1
       · omega
       xs; xj c2
       · exact remain_copy_cross_ok k ⟨g.inv.same (by same) rfl, h12, g.n0, hn⟩ hr ⟨rfl, q, by om, q2, by om⟩ (by om)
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

theorem remain_copy_exec_ok (k : ExactOk dc a W M N) (g : AskE dc W M off n r out s) (hr : r.length ≤ N) :
    DoesE dc a W M (cpy dc.dict W.size n off r out) .remain_copy_exec s := by
  askse
  obtain ⟨⟨kt, kb, kr⟩, ent, fr, cont, cend⟩ := dc
  cases kr
  · cases a <;>
    · ud; xs; xj h1
      · exact g.inv.none_ (cpy_none (.inr (by have := Dct.no_cont (dc := ⟨⟨kt, kb, false⟩, ent, fr, cont, cend⟩) rfl; omega))) rfl
      xs; xj h2
      · exact g.inv.none_ (cpy_none (.inl (by omega))) rfl
      rw [cpy_some (by omega) (by omega)]
      run_until (refine exec_okE k ?_ hr; goe)
  · conts
    cases a <;>
    · dsimp only [St.get, lenR, endR] at hlen he
      ud; xs; xj h2
      · exact g.inv.none_ (cpy_none (.inl (by omega))) rfl
      checkse
        rw [cpy_some (by omega) (by omega)]
        run_until (refine exec_okE k ?_ hr; first | goe | goec)

theorem remain_copy_exec_short_ok (k : ExactOk dc a W M N) (g : AskE dc W M off n r out s) (hr : r.length ≤ N) (hn' : n ≤ 64) :
    DoesE dc a W M (cpy dc.dict W.size n off r out) .remain_copy_exec_short s := by
  askse
  obtain ⟨⟨kt, kb, kr⟩, ent, fr, cont, cend⟩ := dc
  cases kr
  · cases a <;>
    · ud; xs; xj h1
      · exact g.inv.none_ (cpy_none (.inr (by have := Dct.no_cont (dc := ⟨⟨kt, kb, false⟩, ent, fr, cont, cend⟩) rfl; omega))) rfl
      xs; xj h2
      · exact g.inv.none_ (cpy_none (.inl (by omega))) rfl
      rw [cpy_some (by omega) (by omega)]
      run_until (refine exec_short_okE k ?_ hr hn'; goe)
  · conts
    cases a <;>
    · dsimp only [St.get, lenR, endR] at hlen he
      ud; xs; xj h2
      · exact g.inv.none_ (cpy_none (.inl (by omega))) rfl
      checkse
        rw [cpy_some (by omega) (by omega)]
        run_until (refine exec_short_okE k ?_ hr hn'; first | goe | goec)

theorem remain_copy_short_no_ol_ok (k : ExactOk dc a W M N) (g : AskE dc W M off n r out s) (hr : r.length ≤ N) (hn' : n ≤ 64) (h4 : 4 ≤ n) (ho : 64 ≤ off) :
    DoesE dc a W M (cpy dc.dict W.size n off r out) .remain_copy_short_no_ol s := by
  askse
  obtain ⟨⟨kt, kb, kr⟩, ent, fr, cont, cend⟩ := dc
  cases kr
  · cases a <;>
    · ud; xs; xj h1
      · exact g.inv.none_ (cpy_none (.inr (by have := Dct.no_cont (dc := ⟨⟨kt, kb, false⟩, ent, fr, cont, cend⟩) rfl; omega))) rfl
      xs; xj h2
      · exact g.inv.none_ (cpy_none (.inl (by omega))) rfl
      rw [cpy_some (by omega) (by omega)]
      run_until (refine no_ol_okE k ?_ hr hn' h4 ho; goe)
  · conts
    cases a <;>
    · dsimp only [St.get, lenR, endR] at hlen he
      ud
      checkse
        xs; xj h2
        · exact g.inv.none_ (cpy_none (.inl (by omega))) rfl
        rw [cpy_some (by omega) (by omega)]
        run_until (refine no_ol_okE k ?_ hr hn' h4 ho; first | goe | goec)

/-- The loops, from where they start. -/
theorem remain_from64 (k : ExactOk dc .amd64 W M N) (g : GoE dc W M off n r out s) (hr : r.length ≤ N) (hn' : 64 ≤ n) (ho : 64 ≤ off) (h13 : s.r10 = s.dx / 64)
    (h14 : s.r11 = s.si) (h15 : s.r12 = s.dx) : DoesE dc .amd64 W M (dec dc.dict W.size off r (grow dc.dict off n out)) .remain_copy_long_longlarge_big_loop_back s := by
  have := g.inv.si; have := g.fits; have := g.dx
  obtain ⟨G, S, fin⟩ := g.source k hr 64 ho hn'
  exact remain_copy_long_by64 s.m s s.bx G S (by om) (by om) k.bufs.hi (by om) (by dsimp only; rw [h14]; exact .start) (by om) (by om) (by om) (by om)
    (by om) (by om) fin
theorem remain_from32 (k : ExactOk dc .arm64 W M N) (g : GoE dc W M off n r out s) (hr : r.length ≤ N) (hn' : 64 ≤ n) (ho : 64 ≤ off) (h13 : s.r10 = s.bx)
    (h14 : s.r11 = s.si) (h15 : s.r12 = s.dx) : DoesE dc .arm64 W M (dec dc.dict W.size off r (grow dc.dict off n out)) .remain_copy_long_longlarge_big_loop_back s := by
  have := g.inv.si; have := g.fits; have := g.dx
  obtain ⟨G, S, fin⟩ := g.source k hr 32 (by omega) hn'
  exact remain_copy_long_by32 s.m s G S (by om) (by om) k.bufs.hi (by om) (by dsimp only; rw [h14]; exact .start) (by om) (by om) (by om) (by om) fin
theorem remain_copy_exec_long_long_ok (k : ExactOk dc a W M N) (g : AskE dc W M off n r out s) (hr : r.length ≤ N) (hn' : 64 ≤ n) (ho : 64 ≤ off) :
    DoesE dc a W M (cpy dc.dict W.size n off r out) .remain_copy_exec_long_long s := by
  askse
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
        | (refine remain_from64 k ?_ hr hn' ho (by om) (by om) (by om); goe)
        | (refine remain_from32 k ?_ hr hn' ho (by om) (by om) (by om); goe)
  · conts
    cases a <;>
    · dsimp only [St.get, lenR, endR] at hlen he
      ud
      checkse
        xs; xj h2
        · exact g.inv.none_ (cpy_none (.inl (by omega))) rfl
        rw [cpy_some (by omega) (by omega)]
        xs
        refine .jmp ?_
        first
          | (refine remain_from64 k ?_ hr hn' ho (by om) (by om) (by om); first | goe | goec)
          | (refine remain_from32 k ?_ hr hn' ho (by om) (by om) (by om); first | goe | goec)

/-! ### Up to 4 literals before a copy -/
theorem fuse2_3 : Copies .exact dc.kind a keepU (·.r8) (·.r10) (·.r10) 3 3 .remain_copy2_fused_lits_move_3 .remain_copy2_fused_lits_done := by copies
theorem fuse2_4 : Copies .exact dc.kind a keepU (·.r8) (·.r10) (·.r10) 4 4 .remain_copy2_fused_lits_move_4 .remain_copy2_fused_lits_done := by copies
theorem fuse3s_3 : Copies .exact dc.kind a keepU (·.r8) (·.r10) (·.r10) 3 3 .remain_copy3s_fused_lits_move_3 .remain_copy3s_fused_lits_done := by copies
theorem fuse3s_4 : Copies .exact dc.kind a keepU (·.r8) (·.r10) (·.r10) 4 4 .remain_copy3s_fused_lits_move_4 .remain_copy3s_fused_lits_done := by copies
theorem fuse3_3 : Copies .exact dc.kind a keepU (·.r8) (·.r10) (·.r10) 3 3 .remain_copy3_fused_lits_move_3 .remain_copy3_fused_lits_done := by copies
theorem fuse3_4 : Copies .exact dc.kind a keepU (·.r8) (·.r10) (·.r10) 4 4 .remain_copy3_fused_lits_move_4 .remain_copy3_fused_lits_done := by copies

/-- `n` bytes are to be copied from `off` back, once `j` literals have been. -/
theorem Inv.askE (h : Inv dc W M off r out s) (B : Bufs W) (hj : j ≤ r.length) (hs : s.si + j ≤ W.hi) (c : Cpd W s.m s'.m s.si s.r8 j)
    (e : Same [.ax, .cx, .r9, .f0, .f1, .f2, .f3] s s') (r8 : s'.r8 = s.r8 + j) (si : s'.si = s.si + j) (di : s'.di = s.di + j) (dx : s'.dx = n) (n0 : 0 < n)
    (nh : n < 33554432) : AskE dc W M off n (r.drop j) (out ++ r.take j) s' :=
  ⟨h.lits B hj hs c e rfl r8 si di, dx, n0, nh⟩

set_option hygiene false in
/-- After the checks: 1 or 2 literals, 3, or 4. `cp` is about the state before, and `fin` goes on. -/
macro "fuse" m3:ident m4:ident : tactic => `(tactic|
  (xs; xj c3
   · exact $m3 _ cp (by om) (by om) fin
   xj c4
   · exact $m4 _ cp (by om) (by om) fin
   have hP := cp.start s.m
   xm
   exact .jmp (fin _ (by same) (Cpd.of hP cp.lo cp.hi (by intro i a b; omega)))))

theorem remain_copy_fused_long_ok (k : ExactOk dc a W M N) (h : Inv dc W M off r out s) (hr : r.length ≤ N) (h10 : s.r10 = j) (j3 : j ≤ 4)
    (h12 : s.dx = n) (hn : 64 ≤ n) (nh : n < 33554432) (ho : 64 ≤ off) :
    DoesE dc a W M (lits W.size j r out (cpy dc.dict W.size n off)) .remain_copy_fused_long s := by
  facts; have ap := k.bufs.apart
  have fin : j ≤ r.length → W.lo + out.length + j ≤ W.hi → ∀ u : St, Same keepU s u → Cpd W s.m u.m s.si s.r8 s.r10 →
      DoesE dc a W M (cpy dc.dict W.size n off (r.drop j) (out ++ r.take j)) .remain_copy3_fused_lits_done u := by
    intro l1 l2 u e c
    obtain ⟨ax, cx, si, di, r8, r9, dx, r10, fr⟩ := e
    dsimp only [St.get] at *
    rw [h10] at c
    cases a <;>
    · ud; xs
      refine .jmp (remain_copy_exec_long_long_ok k ?_ ?_ hn ho)
      · exact h.askE k.bufs l1 (by omega) c (by exact ⟨ax, cx, r9, fr⟩) (by om) (by om) (by om) (by om) (by omega) nh
      · simp only [List.length_drop]; omega
  cases a <;>
  · ud; xs; xj z
    · have z : j = 0 := by omega
      subst z; rw [lits_zero (by omega)]
      exact remain_copy_exec_long_long_ok k ⟨h.same (by same) rfl, h12, by omega, nh⟩ hr hn ho
    xs; xj c1
    · exact h.none_ (lits_none (by omega)) rfl
    xs; xj c2
    · exact h.none_ (lits_none (by omega)) rfl
    rw [lits_some (by omega) (by omega)]
    have fin := fin (by omega) (by omega)
    have cp : Cp W s.si s.r8 s.r10 s.r10 := ⟨by omega, by omega, by omega, by omega, .inr (by omega), by omega, by omega⟩
    fuse fuse3_3 fuse3_4

theorem remain_copy_3_0_extra_ok (k : ExactOk dc a W M N) (h : Inv dc W M off r out s) (hr : r.length ≤ N) (h10 : s.r10 = j) (j3 : j ≤ 4)
    (h12 : s.dx + 4 = n) (hn : n ≤ 64) (ho : 64 ≤ off) :
    DoesE dc a W M (lits W.size j r out (cpy dc.dict W.size n off)) .remain_copy_3_0_extra s := by
  facts; have ap := k.bufs.apart
  have fin : j ≤ r.length → W.lo + out.length + j ≤ W.hi → ∀ u : St, Same keepU { s with dx := s.dx + 4 } u → Cpd W s.m u.m s.si s.r8 s.r10 →
      DoesE dc a W M (cpy dc.dict W.size n off (r.drop j) (out ++ r.take j)) .remain_copy3s_fused_lits_done u := by
    intro l1 l2 u e c
    obtain ⟨ax, cx, si, di, r8, r9, dx, r10, fr⟩ := e
    dsimp only [St.get] at *
    rw [h10] at c
    cases a <;>
    · ud; xs
      refine .jmp (remain_copy_short_no_ol_ok k ?_ ?_ hn (by omega) ho)
      · exact h.askE k.bufs l1 (by omega) c (by exact ⟨ax, cx, r9, fr⟩) (by om) (by om) (by om) (by om) (by omega) (by omega)
      · simp only [List.length_drop]; omega
  cases a <;>
  · ud; xs; xj z
    · have z : j = 0 := by omega
      subst z; rw [lits_zero (by omega)]
      exact remain_copy_short_no_ol_ok k ⟨h.same (by same) rfl, h12, by omega, by omega⟩ hr hn (by omega) ho
    xs; xj c1
    · exact h.none_ (lits_none (by omega)) rfl
    xs; xj c2
    · exact h.none_ (lits_none (by omega)) rfl
    rw [lits_some (by omega) (by omega)]
    have fin := fin (by omega) (by omega)
    have cp : Cp W s.si s.r8 s.r10 s.r10 := ⟨by omega, by omega, by omega, by omega, .inr (by omega), by omega, by omega⟩
    fuse fuse3s_3 fuse3s_4
end Minlz.Decode
