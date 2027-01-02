import Minlz.Decode.FastLit
/-! The exact loop, which decodes the end of the block without reading or writing past anything: its copies. -/
namespace Minlz.Decode
open Minlz.Asm
set_option maxHeartbeats 1000000
variable {dc : Dct} {a : Arch} {W : World} {Q : St → Prop} {M m0 : Nat → Byte} {N last off n D : Nat} {r out : Bytes} {s t : St}

/-- The code does what the spec says from the top of the loop, if at most `N` bytes are left, and from an operation on, if
fewer than `N` follow its tag. -/
structure ExactOk (dc : Dct) (a : Arch) (W : World) (M : Nat → Byte) (N : Nat) : Prop where
  bufs : Bufs W
  book : dc.kind.booked = true → BookOk dc a W M
  cont : dc.kind.rel = true → ContOk dc a W M
  loop : ∀ {r last out s}, r.length ≤ N → Inv dc W M last r out s → DoesE dc a W M (dec dc.dict W.size last r out) .remain_loop s
  op : ∀ {t : Byte} {r last out s}, r.length < N → Inv dc W M last (t :: r) out s → s.bx = t.toNat / 4 →
    (t.toNat % 4 = 0 → DoesE dc a W M (dec dc.dict W.size last (t :: r) out) .remain_lits s) ∧
    (t.toNat % 4 ≠ 0 → s.get (dc.kind.tag a) = t.toNat % 4 → DoesE dc a W M (dec dc.dict W.size last (t :: r) out) .remain_copy s)

/-- `om`, for the register that has the lowest bits of a tag. -/
macro "omt" : tactic => `(tactic| first | omega | (dsimp only [Kind.tag, St.get]; done) | (dsimp only [Kind.tag, St.get]; omega))

/-- Before the checks: `n` bytes are to be copied from `off` back. -/
structure AskE (dc : Dct) (W : World) (M : Nat → Byte) (off n : Nat) (r out : Bytes) (s : St) : Prop where
  inv : Inv dc W M off r out s
  dx : s.dx = n
  n0 : 0 < n
  nh : n < 33554432

/-- After them. -/
structure GoE (dc : Dct) (W : World) (M : Nat → Byte) (off n : Nat) (r out : Bytes) (s : St) : Prop extends AskE dc W M off n r out s where
  fits : W.lo + out.length + n ≤ W.hi
  src : Src dc off n out s.bx s.si

theorem copied_e (k : ExactOk dc a W M N) (g : GoE dc W M off n r out s) (hr : r.length ≤ N) (e : Same [.ax, .cx, .r8, .r9, .f0, .f1, .f2, .f3] s t)
    (si : t.si = s.si + n) (di : t.di = s.di + n) (c : Grown dc.dict W s.m t.m off n out) :
    DoesE dc a W M (dec dc.dict W.size off r (grow dc.dict off n out)) .remain_loop t :=
  k.loop hr (g.inv.copy (by have := g.inv.si; have := g.fits; omega) c e rfl si di)

theorem remain_copy_done_ok (k : ExactOk dc a W M N) (g : GoE dc W M off n r out s) (hr : r.length ≤ N) (e : Same keepR s t)
    (c : Grown dc.dict W s.m t.m off n out) : DoesE dc a W M (dec dc.dict W.size off r (grow dc.dict off n out)) .remain_copy_done t := by
  obtain ⟨ax, cx, si, di, r8, r9, dx, fr⟩ := e
  dsimp only [St.get] at *
  have := g.inv.si; have := g.inv.di; have := g.fits; have := k.bufs.hi; have := k.bufs.size; have := g.dx
  cases a <;>
  each_goal
    ud; xs
    exact .jmp (copied_e k g hr (by exact ⟨ax, cx, r8, r9, fr⟩) (by om) (by om) (by exact c))

theorem GoE.cp (g : GoE dc W M off n r out s) (k : ExactOk dc a W M N) (h2 : n ≤ off) : Cp W s.si s.bx s.dx s.dx := by
  have := g.inv.si; have := g.fits
  rw [g.dx]; exact g.src.cp g.inv k.bufs k.cont g.n0 (Nat.le_refl _) (by omega) (.inr h2) (.inr rfl)
theorem GoE.fin (g : GoE dc W M off n r out s) (k : ExactOk dc a W M N) (hr : r.length ≤ N) (h : n ≤ off) (t : St) (e : Same keepR s t) (c : Cpd W s.m t.m s.si s.bx s.dx) :
    DoesE dc a W M (dec dc.dict W.size off r (grow dc.dict off n out)) .remain_copy_done t :=
  remain_copy_done_ok k g hr e (g.src.grown g.inv k.cont h (g.dx ▸ c))

theorem remain_short (k : ExactOk dc a W M N) (g : GoE dc W M off n r out s) (hr : r.length ≤ N) (hn : n ≤ 64) (ho : n ≤ off) :
    DoesE dc a W M (dec dc.dict W.size off r (grow dc.dict off n out)) .remain_copy_short s := by
  have := g.dx; have := g.n0
  have cn := g.cp k ho
  have fin := g.fin k hr ho
  cases a <;>
  each_goal
    ud; xs; xj h
    · exact remain_copy_short_memmove_move_1or2 _ cn (by om) (by om) fin
    xj h
    · exact remain_copy_short_memmove_move_3 _ cn (by om) (by om) fin
    xs; xj h
    · exact remain_copy_short_memmove_move_4through8 _ cn (by om) (by om) fin
    xs; xj h
    · exact remain_copy_short_memmove_move_8through16 _ cn (by om) (by om) fin
    xs; xj h
    · exact remain_copy_short_memmove_move_17through32 _ cn (by om) (by om) fin
    · exact .jmp (remain_copy_short_memmove_move_33through64 _ cn (by om) (by om) fin)

theorem remain_long (k : ExactOk dc a W M N) (g : GoE dc W M off n r out s) (hr : r.length ≤ N) (hn : 64 ≤ n) (ho : n ≤ off) :
    DoesE dc a W M (dec dc.dict W.size off r (grow dc.dict off n out)) .remain_copy_long s := by
  have hsi := g.inv.si; have h12 := g.dx; have := g.fits; have ht := k.bufs.hi
  have cn := g.cp k ho
  have rd := cn.rds
  have ⟨lo, hi, n0, nw, _, off', top⟩ := cn
  have fin := g.fin k hr ho
  cases a
  · ud; repeat x1s
    xj h
    · exact remain_copy_aligned s.m _ _ cn (by om) (cn.start s.m) (fun i h1 h2 => by dsimp only at h1 h2; omega) (by om)
        (by om) (by om) (fun _ _ => rfl) (fun _ _ => rfl) (fun _ _ => by dsimp only) (fun _ _ => by dsimp only) fin
    · omega
  · ud; xs
    exact .jmp (remain_copy_by32 s.m _ _ (.inr ⟨cn, rfl⟩) lo hi ht (by om) .start (Nat.le_refl _) (by om) rfl (by om)
      fun t e p => fin t e (p.cpd lo hi))

/-! ### Copies that overlap -/
/-- What the code does after one. -/
abbrev AfterE (kd : Kind) (a : Arch) (W : World) (Q : St → Prop) (m0 : Nat → Byte) (D off n : Nat) (s : St) : Prop :=
  ∀ t, Same [.ax, .cx, .r8, .r9, .di, .f0, .f1, .f2, .f3] s t → t.si = D + n → Mtd W m0 t.m D off n → Run (code .exact kd a) W Q (code .exact kd a .remain_loop) t

/-- `dx` bytes to go of the copy that began at `D`, from `p` before `si`, a multiple of `off`. -/
structure OvE (W : World) (m0 : Nat → Byte) (D off n p : Nat) (s : St) : Prop where
  o : 0 < off
  lo : W.lo + off ≤ D
  hi : D + n ≤ W.hi
  top : W.hi < 281474976710656
  P : Ag m0 s.m (spec m0 D off) D W.hi s.si
  d : D ≤ s.si
  left : s.si + s.dx = D + n
  bx : s.bx + p = s.si
  src : D ≤ s.bx + off
  mul : Mul off p

theorem simple_ok {p : Nat} (s : St) (h : OvE W m0 D off n p s) (h0 : 0 < s.dx) (hp : 0 < p) (k : AfterE dc.kind a W Q m0 D off n s) :
    Run (code .exact dc.kind a) W Q (code .exact dc.kind a .remain_copy_overlap_simple) s := by
  generalize hj : s.dx = j
  induction j using Nat.strongRecOn generalizing s with
  | _ j ih =>
  have ⟨o0, lo, hi, top, hP, hD, hl, hb, hs, hk⟩ := h
  cases a <;>
  each_goal
    uc; xg (back hk); xj h'
    · refine ih _ ?_ _ ⟨o0, lo, hi, top, hP.to ?_, ?_, ?_, ?_, ?_, hk⟩ ?_ k rfl <;> dsimp only <;> omega
    · first
        | exact .jmp (k _ (by same) (by om) ((hP.to (by omega)).mtd (by omega) (Nat.le_refl _)))
        | (refine .jmp ?_; uc
           exact .jmp (k _ (by same) (by om) ((hP.to (by omega)).mtd (by omega) (Nat.le_refl _))))

theorem exact16_ok {p : Nat} (s : St) (h : OvE W m0 D off n p s) (h0 : 16 ≤ s.dx) (hp : 16 ≤ p) (k : AfterE dc.kind .amd64 W Q m0 D off n s) :
    Run (code .exact dc.kind .amd64) W Q (code .exact dc.kind .amd64 .remain_copy_overlap_exact16) s := by
  generalize hj : s.dx = j
  induction j using Nat.strongRecOn generalizing s with
  | _ j ih =>
  have ⟨o0, lo, hi, top, hP, hD, hl, hb, hs, hk⟩ := h
  uc; xg (back hk); xj h'
  · refine ih _ ?_ _ ⟨o0, lo, hi, top, hP.to ?_, ?_, ?_, ?_, ?_, hk⟩ ?_ k rfl <;> dsimp only <;> omega
  · xs; xj h2
    · uc
      exact .jmp (k _ (by same) (by om) ((hP.to (by omega)).mtd (by omega) (Nat.le_refl _)))
    · refine .jmp (simple_ok (p := p) _ ⟨o0, lo, hi, top, hP.to ?_, ?_, ?_, ?_, ?_, hk⟩ ?_ (by omega) k) <;> dsimp only <;> omega

/-! ### amd64: from 128 bytes on, what is there of the pattern doubles with each step -/
set_option hygiene false in
macro "copies1" : tactic => `(tactic|
  (intro W Q s c h1 h2 k
   have hP := c.start s.m
   have rd := c.rds
   obtain ⟨lo, hi, n0, nw, _, off, top⟩ := c
   dsimp only at *
   uc; xm
   refine .jmp (k _ (by same) (Cpd.of hP lo hi fun i a b => ?_))
   omega))
theorem prefix_1or2 : Copies .exact dc.kind .amd64 keepP (·.bx) (·.r11) (·.r11) 1 2 .remain_overlap_prefix_memmove_move_1or2 .remain_copy_overlap_prefix_done := by copies1
theorem prefix_3 : Copies .exact dc.kind .amd64 keepP (·.bx) (·.r11) (·.r11) 3 3 .remain_overlap_prefix_memmove_move_3 .remain_copy_overlap_prefix_done := by copies1
theorem prefix_4through8 : Copies .exact dc.kind .amd64 keepP (·.bx) (·.r11) (·.r11) 4 8 .remain_overlap_prefix_memmove_move_4through8 .remain_copy_overlap_prefix_done := by copies1
theorem prefix_8through16 : Copies .exact dc.kind .amd64 keepP (·.bx) (·.r11) (·.r11) 8 16 .remain_overlap_prefix_memmove_move_8through16 .remain_copy_overlap_prefix_done := by copies1
theorem prefix_17through32 : Copies .exact dc.kind .amd64 keepP (·.bx) (·.r11) (·.r11) 17 32 .remain_overlap_prefix_memmove_move_17through32 .remain_copy_overlap_prefix_done := by copies1
theorem prefix_33through64 : Copies .exact dc.kind .amd64 keepP (·.bx) (·.r11) (·.r11) 33 64 .remain_overlap_prefix_memmove_move_33through64 .remain_copy_overlap_prefix_done := by copies1

/-- `c` more bytes are right after they are copied from `p` back, a multiple of `off`. -/
theorem _root_.Minlz.Asm.Ag.grow {m m' p c q} (h : Ag m0 m (spec m0 D off) D W.hi q) (g : Mtd W m m' q p c) (o : 0 < off) (lo : W.lo ≤ D) (hD : D ≤ q)
    (hp : 0 < p) (hc : c ≤ p) (hq : D + p ≤ q + off) (hoff : off ≤ D) (hk : Mul off p) : Ag m0 m' (spec m0 D off) D W.hi (q + c) := by
  refine ⟨fun i h1 h2 => ?_, fun i h1 => ?_⟩
  · rw [g.new i (by omega) h2]
    by_cases c1 : i < q
    · rw [spec_old c1]; exact h.new i h1 c1
    · rw [spec_new hp (by omega) (by omega) (by omega), h.low (by omega)]
      exact spec_per o hk (by omega) (by omega)
  · by_cases c1 : W.lo ≤ i ∧ i < W.hi
    · rw [g.new i c1.1 (by omega), spec_old (by omega)]; exact h.same i h1
    · rw [g.keep i c1]; exact h.same i h1

theorem prefix_ok (s : St) (h : OvE W m0 D off n s.r10 s) (h0 : 0 < s.dx) (h1 : 0 < s.r10) (k : AfterE dc.kind .amd64 W Q m0 D off n s) :
    Run (code .exact dc.kind .amd64) W Q (code .exact dc.kind .amd64 .remain_copy_overlap_prefix_loop) s := by
  generalize hj : s.dx = j
  induction j using Nat.strongRecOn generalizing s with
  | _ j ih =>
  have ⟨o0, lo, hi, top, hP, hD, hl, hb, hs, hk⟩ := h
  have done : ∀ u t : St, u.m = s.m → Same [.ax, .cx, .si, .di, .r8, .r9, .dx, .bx, .r10, .f0, .f1, .f2, .f3] s u → u.r11 ≤ s.r10 → 0 < u.r11 → u.r11 ≤ s.dx →
      (s.r10 ≤ s.dx → u.r11 = s.r10) → (s.dx ≤ s.r10 → u.r11 = s.dx) →
      Same keepP u t → Mtd W u.m t.m u.si u.r10 u.r11 → Run (code .exact dc.kind .amd64) W Q (code .exact dc.kind .amd64 .remain_copy_overlap_prefix_done) t := by
    intro u t um e' u1 u2 u3 u4 u5 e c
    obtain ⟨ax', cx', si', di', r8', r9', dx', bx', r10', fr'⟩ := e'
    obtain ⟨ax, cx, si, di, r8, r9, dx, bx, r10, r11, fr⟩ := e
    dsimp only [St.get] at *
    rw [um, si', r10'] at c
    have hP' := hP.grow c o0 (by omega) hD h1 u1 (by omega) (by omega) hk
    uc; xs; xj h2
    · uc
      exact .jmp (k _ (by exact ⟨ax.trans ax', cx.trans cx', r8.trans r8', r9.trans r9', di.trans di', fr'.trans fr⟩) (by om)
        ((hP'.to (by omega)).mtd (by omega) (Nat.le_refl _)))
    · xs
      have q : t.r10 + t.r11 = s.r10 + s.r10 := by omega
      refine .jmp (ih _ ?_ _ ⟨o0, lo, hi, top, hP'.to ?_, ?_, ?_, ?_, ?_, ?_⟩ ?_ ?_ (fun v e => ?_) rfl) <;> (try dsimp only) <;> try omega
      · rw [q]; exact hk.add hk
      · obtain ⟨a1, a2, a3, a4, a5, fr1⟩ := e
        dsimp only [St.get] at *
        exact k v ⟨a1.trans (ax.trans ax'), a2.trans (cx.trans cx'), a3.trans (r8.trans r8'), a4.trans (r9.trans r9'), a5.trans (di.trans di'), (fr'.trans fr).trans fr1⟩
  have size : ∀ u : St, u.m = s.m → Same [.ax, .cx, .si, .di, .r8, .r9, .dx, .bx, .r10, .f0, .f1, .f2, .f3] s u → u.r11 ≤ s.r10 → 0 < u.r11 → u.r11 ≤ s.dx →
      (s.r10 ≤ s.dx → u.r11 = s.r10) → (s.dx ≤ s.r10 → u.r11 = s.dx) →
      Run (code .exact dc.kind .amd64) W Q (code .exact dc.kind .amd64 .remain_copy_overlap_prefix_size) u := by
    intro u um e' u1 u2 u3 u4 u5
    have done := fun t => done u t um e' u1 u2 u3 u4 u5
    obtain ⟨ax', cx', si', di', r8', r9', dx', bx', r10', fr'⟩ := e'
    dsimp only [St.get] at *
    have cn : Cp W u.si u.bx u.r11 u.r11 := ⟨by omega, by omega, by omega, by omega, .inl (by omega), by omega, by omega⟩
    have fin : ∀ t, Same keepP u t → Cpd W u.m t.m u.si u.bx u.r11 → Run (code .exact dc.kind .amd64) W Q (code .exact dc.kind .amd64 .remain_copy_overlap_prefix_done) t :=
      fun t e c => done t e (Cpd.mtd (by rw [show u.bx = u.si - u.r10 by omega] at c; exact c) (by omega) (by omega) (by omega))
    uc; xs; xj h
    · uc; xs; xj h
      · exact prefix_1or2 _ cn (by om) (by om) fin
      xj h
      · exact prefix_3 _ cn (by om) (by om) fin
      xs; xj h
      · exact prefix_4through8 _ cn (by om) (by om) fin
      xs; xj h
      · exact prefix_8through16 _ cn (by om) (by om) fin
      xs; xj h
      · exact prefix_17through32 _ cn (by om) (by om) fin
      · exact .jmp (prefix_33through64 _ cn (by om) (by om) fin)
    · xs
      exact .jmp (remain_prefix_by64 u.m _ u.bx _ (.inl ⟨s.r10, by om, by om, by om, rfl⟩) (by om) (by om) top (by om) .start (Nat.le_refl _) (by om) (by om) (by om) (by om) (by om)
        fun t e c => done t e (by rw [show u.r10 = s.r10 from r10']; exact c.mtd (by om) (by om)))
  uc; xs; xj h2
  · exact size _ rfl (by same) (by om) (by om) (by om) (by om) (by om)
  · xs
    exact .jmp (size _ rfl (by same) (by om) (by om) (by om) (by om) (by om))

theorem remain_overlap (k : ExactOk dc a W M N) (g : GoE dc W M off n r out s) (hr : r.length ≤ N) (ho : off < n) :
    DoesE dc a W M (dec dc.dict W.size off r (grow dc.dict off n out)) .remain_copy_overlap s := by
  have hsi := g.inv.si; have hdi := g.inv.di; have h12 := g.dx; have hf := g.fits
  have ⟨hb, h11⟩ : off ≤ out.length ∧ s.bx + off = s.si := by rcases g.src with q | ⟨_, q, _⟩ <;> first | exact q | omega
  have ht := k.bufs.hi; have hz := k.bufs.size; have o0 := g.inv.last; have h9 := g.inv.r9; have o1 := o0.1
  have O : ∀ u : St, u.m = s.m → u.si = s.si → u.dx = s.dx → u.bx = s.bx → OvE W s.m s.si off n off u := fun u m si dx bx =>
    ⟨o1, by omega, by omega, ht, by rw [m, si]; exact .start, by omega, by omega, by omega, by omega, .one⟩
  have kk : ∀ u : St, Same [.ax, .cx, .r8, .r9, .f0, .f1, .f2, .f3] s u → u.di = s.di + n → AfterE dc.kind a W (Post dc.had W M (dec dc.dict W.size off r (grow dc.dict off n out))) s.m s.si off n u := by
    intro u e di t e' si c
    obtain ⟨ax, cx, r8, r9, fr⟩ := e
    obtain ⟨ax', cx', r8', r9', di', fr'⟩ := e'
    exact copied_e k g hr ⟨ax'.trans ax, cx'.trans cx, r8'.trans r8, r9'.trans r9, fr.trans fr'⟩ si (di'.trans di) (g.inv.grown hb c)
  cases a
  · ud; xs; xj h
    · uc; xs
      exact .jmp (prefix_ok _ (by rw [show s.r9 = off from h9]; exact O _ rfl rfl rfl rfl) (by om) (by om) (kk _ (by same) (by om)))
    xs; xj h1
    · exact simple_ok _ (O _ rfl rfl rfl rfl) (by om) o1 (kk _ (by same) (by om))
    xs; xj h2
    · exact simple_ok _ (O _ rfl rfl rfl rfl) (by om) o1 (kk _ (by same) (by om))
    · exact .jmp (exact16_ok _ (O _ rfl rfl rfl rfl) (by om) (by omega) (kk _ (by same) (by om)))
  · ud; xs
    exact .jmp (simple_ok _ (O _ rfl rfl rfl rfl) (by om) o1 (kk _ (by same) (by om)))
end Minlz.Decode
