import Minlz.Simd.Encode.Walk
/-! The highest of the levels, `encodeBetterBlockSIMDAsm`, without and with a dictionary: two tables, and positions inside each match go into them. -/
namespace Minlz.SimdEnc
open Minlz.Asm
open Minlz.Simd (Streams Match)
open Minlz.Encode (at')
set_option maxHeartbeats 100000000
variable {l : L} {v : V} {a : Arch} {W : World} {src : Bytes} {H : Nat → Byte} {B d : Nat} {z z0 : Streams}

set_option hygiene false in
/-- A goal for each of these levels, entry sizes and architectures. If there is a dictionary, `zf` is what its size `zz` says. -/
macro "tops" t:tacticSeq : tactic => `(tactic| (rcases l with _ | _ | _ | zz | zz <;>
  first | (cases ht; done) | ((first | have zf := zz.fit | skip); (first | have zt := zf.2.2.2 | skip); cv v <;> cases a <;> ($t))))
/-- A match from `cx` to `bx`, before positions inside it go into the tables. -/
structure Got (l : L) (v : V) (W : World) (src : Bytes) (H : Nat → Byte) (z0 z : Streams) (B d : Nat) (rep : Bool) (s : St) : Prop where
  walk : Walk l v W src H z0 z B s
  tabs : s.r9 = W.tlo ∧ s.r10 = W.tlo + second l v
  l1 : z.pos ≤ s.cx
  m : Match src s.cx (s.bx - s.cx) (if rep then z.rep else s.r8)
  r8 : rep = true → s.get l.rep = z.rep
  b : B ≤ s.bx ∧ 2 ≤ s.bx ∧ d < s.bx ∧ s.cx + 4 ≤ s.bx

/-- The indexing for a new offset: two positions at a time, from the beginning and from the middle. -/
theorem index_copy (ht : l.top = true) (E : Env W src H (ew l v) (size l v)) (s : St) (I : Walk l v W src H z0 z B s) (r9 : s.r9 = W.tlo) (l1 : z.pos ≤ s.cx) (m : Match src s.cx (s.bx - s.cx) s.r8)
    (b : B ≤ s.bx ∧ 2 ≤ s.bx ∧ d < s.bx) (h : s.r11 ≤ s.r10 ∧ s.r12 + 2 ≤ s.bx ∧ s.bx + 8 ≤ src.length ∧ s.r10 ≤ s.bx + 2) (k : Goes l v a W src H z0 d) :
    Run (code l v a) W (Post W src H (ew l v) (size l v) z0) (code l v a .index_loop_copy) s := by
  generalize hj : s.bx + 2 - s.r10 = j
  induction j using Nat.strongRecOn generalizing s B with
  | _ j ih =>
  have mt := m; have C := I.core; have M := C.mm.up b.1; have R := C.room
  core E, C
  have e7 := E.tab
  have go : ∀ t : St, Same (.ax :: .bx :: .cx :: .dx :: .r8 :: .f1 :: slots) s t → t.m = s.m → Run (code l v a) W (Post W src H (ew l v) (size l v) z0) (code l v a (.fits .copy .start)) t := fun t t1 t2 => by
    have I' : Walk l v W src H z0 z B t := I.on (by simp only [Same, St.get, and_true] at t1 ⊢; simp only [t1, and_self]) (by rw [t2]; exact C.mm)
    simp only [Same, St.get, and_true] at t1
    exact copy_ok E t I' (fun h => nomatch ht.symm.trans h) (by omega) (by omega) (by omega) k (by omega) (by rw [t1.2.1, t1.2.2.1, t1.2.2.2.2.1]; exact m)
  tops
    dsimp only [ew, size] at E M e7 <;>
    · uc; xs; xi c
      · exact .jmp (go _ (by same) rfl)
      have c : s.r10 < s.r12 := by omega
      xq
      exact .jmp (ih _ (by om) _ (I.on (by same) M) (by exact r9) (by exact l1) (by exact mt) (by dsimp only; omega) (by dsimp only; omega) rfl)
/-- The indexing for a repeat, from both ends. -/
theorem index_rep (ht : l.top = true) (E : Env W src H (ew l v) (size l v)) (s : St) (I : Walk l v W src H z0 z B s) (tabs : s.r9 = W.tlo ∧ s.r10 = W.tlo + second l v) (l1 : z.pos ≤ s.cx) (m : Match src s.cx (s.bx - s.cx) z.rep)
    (r8 : s.get l.rep = z.rep) (b : B ≤ s.bx ∧ 2 ≤ s.bx ∧ d < s.bx) (h : 1 ≤ s.r11 ∧ cand' l s + 2 ≤ s.bx ∧ s.bx + 8 ≤ src.length ∧ s.r11 ≤ s.bx + 2) (k : Goes l v a W src H z0 d) :
    Run (code l v a) W (Post W src H (ew l v) (size l v) z0) (code l v a .index_loop_rep) s := by
  generalize hj : cand' l s = j
  induction j using Nat.strongRecOn generalizing s B with
  | _ j ih =>
  have mt := m; have C := I.core; have M := C.mm.up b.1; have R := C.room
  core E, C
  have e7 := E.tab
  obtain ⟨r9, r10⟩ := tabs
  have go : ∀ t : St, Same (.ax :: .bx :: .cx :: .dx :: l.rep :: .f1 :: slots) s t → t.m = s.m → Run (code l v a) W (Post W src H (ew l v) (size l v) z0) (code l v a (.fits .rep .start)) t := fun t t1 t2 => by
    have I' : Walk l v W src H z0 z B t := I.on (by simp only [Same, St.get, and_true] at t1 ⊢; simp only [t1, and_self]) (by rw [t2]; exact C.mm)
    have t8 : t.get l.rep = s.get l.rep := t1.2.2.2.2.1
    simp only [Same, St.get, and_true] at t1
    exact rep_copy_ok E t I' (fun h => nomatch ht.symm.trans h) (by omega) (by omega) (by omega) k (by omega) (by rw [t1.2.1, t1.2.2.1]; exact m) (t8.trans r8)
  tops
    dsimp only [ew, size, second] at E M e7 r10 <;> dsimp only [cand'] at h hj ih <;>
    · uc; xs; xi c
      · exact .jmp (go _ (by same) rfl)
      xq
      exact .jmp (ih _ (by om) _ (I.on (by same) M) ⟨by exact r9, by exact r10⟩ (by exact l1) (by exact mt) (by exact r8) (by dsimp only; omega) (by dsimp only [cand']; omega) rfl)

/-- From a match to its operation, if it is not of 33 bytes. -/
theorem cut_copy_ok (ht : l.top = true) (E : Env W src H (ew l v) (size l v)) (s : St) (G : Got l v W src H z0 z B d false s) (k : Goes l v a W src H z0 d) :
    Run (code l v a) W (Post W src H (ew l v) (size l v) z0) (code l v a .cut_back_copy) s := by
  obtain ⟨I, ⟨r9, r10⟩, l1, m, _, b⟩ := G
  have C := I.core; have M := C.mm.up b.1; have R := C.room
  have dx := C.dx
  core E, C
  have e7 := E.tab
  have mle := m.le
  simp only [Bool.false_eq_true, ite_false] at m
  have mt := m
  have go : ∀ t : St, Same (.ax :: .bx :: .cx :: .dx :: .r8 :: .f1 :: slots) s t → t.m = s.m → Run (code l v a) W (Post W src H (ew l v) (size l v) z0) (code l v a (.fits .copy .start)) t := fun t t1 t2 => by
    have I' : Walk l v W src H z0 z B t := I.on (by simp only [Same, St.get, and_true] at t1 ⊢; simp only [t1, and_self]) (by rw [t2]; exact C.mm)
    simp only [Same, St.get, and_true] at t1
    exact copy_ok E t I' (fun h => nomatch ht.symm.trans h) (by omega) (by omega) (by omega) k (by omega) (by rw [t1.2.1, t1.2.2.1, t1.2.2.2.2.1]; exact m)
  tops
    dsimp only [ew, size, second] at E M e7 r10 <;>
    · uc; xs; xi c
      · uc; exact .jmp (go _ (by same) rfl)
      have c : s.bx + 8 < src.length := by omega
      xq
      exact .jmp (index_copy ht E _ (I.on (by same) M) (by exact r9) (by exact l1) (by exact mt) (by dsimp only; omega) (by dsimp only; omega) k)
theorem cut_rep_ok (ht : l.top = true) (E : Env W src H (ew l v) (size l v)) (s : St) (G : Got l v W src H z0 z B d true s) (k : Goes l v a W src H z0 d) :
    Run (code l v a) W (Post W src H (ew l v) (size l v) z0) (code l v a .cut_back_rep) s := by
  obtain ⟨I, ⟨r9, r10⟩, l1, m, r8, b⟩ := G
  have C := I.core; have M := C.mm
  have dx := C.dx
  core E, C
  have mle := m.le
  simp only [ite_true] at m
  have r8 := r8 rfl
  have go : ∀ t : St, Same (.ax :: .bx :: .cx :: .dx :: l.rep :: .f1 :: slots) s t → t.m = s.m → Run (code l v a) W (Post W src H (ew l v) (size l v) z0) (code l v a (.fits .rep .start)) t := fun t t1 t2 => by
    have I' : Walk l v W src H z0 z B t := I.on (by simp only [Same, St.get, and_true] at t1 ⊢; simp only [t1, and_self]) (by rw [t2]; exact C.mm)
    have t8 : t.get l.rep = s.get l.rep := t1.2.2.2.2.1
    simp only [Same, St.get, and_true] at t1
    exact rep_copy_ok E t I' (fun h => nomatch ht.symm.trans h) (by omega) (by omega) (by omega) k (by omega) (by rw [t1.2.1, t1.2.2.1]; exact m) (t8.trans r8)
  tops
    dsimp only [second] at r10 <;>
    · uc; xs; xi c
      · uc; exact .jmp (go _ (by same) rfl)
      have c : s.bx + 8 < src.length := by omega
      xs
      exact .jmp (index_rep ht E _ (I.on (by same) M) ⟨by exact r9, by exact r10⟩ (by exact l1) (by exact m) (by exact r8) (by dsimp only; omega) (by dsimp only [cand']; omega) k)
/-- The same match without its last byte, where that makes it one operation of 32 bytes. -/
theorem Got.cut {rep : Bool} {s : St} (G : Got l v W src H z0 z B d rep s) (h : B < s.bx ∧ 2 < s.bx ∧ d + 1 < s.bx) (c : s.bx = s.cx + 33) (t : St) (hb : t.bx = s.bx - 1) (hm : t.m = s.m)
    (hs : Same (.ax :: .dx :: .cx :: l.rep :: .r8 :: .r9 :: .r10 :: .f1 :: slots) s t) : Got l v W src H z0 z B d rep t := by
  have I := G.walk.on (u := t) (by simp only [Same, St.get, and_true] at hs ⊢; simp only [hs, and_self]) (by rw [hm]; exact G.walk.core.mm)
  obtain ⟨_, ⟨r9, r10⟩, l1, m, r8, b⟩ := G
  have t8 : t.get l.rep = s.get l.rep := hs.2.2.2.1
  simp only [Same, St.get, and_true] at hs
  refine ⟨I, ⟨by omega, by omega⟩, by omega, ?_, fun h => t8.trans (r8 h), by omega⟩
  rw [show t.cx = s.cx by omega, show t.r8 = s.r8 by omega]; exact m.first (by omega) (by omega)
theorem near_ok (ht : l.top = true) (E : Env W src H (ew l v) (size l v)) (s : St) (G : Got l v W src H z0 z B d false s) (h : B < s.bx ∧ 2 < s.bx ∧ d + 1 < s.bx) (k : Goes l v a W src H z0 d) :
    Run (code l v a) W (Post W src H (ew l v) (size l v) z0) (code l v a .near) s := by
  have mle := G.m.le; have small := E.small; have b := G.b
  have go : ∀ t : St, Same (.ax :: .bx :: .dx :: .cx :: .r8 :: .r9 :: .r10 :: .f1 :: slots) s t → t.m = s.m → Run (code l v a) W (Post W src H (ew l v) (size l v) z0) (code l v a .cut_back_copy) t := fun t t1 t2 => by
    refine cut_copy_ok ht E t (z := z) (B := B) ?_ k
    have I := G.walk.on (u := t) (by simp only [Same, St.get, and_true] at t1 ⊢; simp only [t1, and_self]) (by rw [t2]; exact G.walk.core.mm)
    obtain ⟨_, ⟨r9, r10⟩, l1, m, r8, b⟩ := G
    simp only [Same, St.get, and_true] at t1
    refine ⟨I, ⟨by omega, by omega⟩, by omega, ?_, fun h => (by cases h), by omega⟩
    rw [show t.cx = s.cx by omega, show t.r8 = s.r8 by omega, show t.bx = s.bx by omega]; exact m
  tops
  · uc; xs; xi c
    · uc; xs
      exact .jmp (cut_copy_ok ht E _ (G.cut h c _ (by om) rfl (by same)) k)
    · exact .jmp (go _ (by same) rfl)

theorem better_match (ht : l.top = true) (E : Env W src H (ew l v) (size l v)) (s : St) (I : Walk l v W src H z0 z B s) (tabs : s.r9 = W.tlo ∧ s.r10 = W.tlo + second l v) (l1 : z.pos ≤ s.bx) (le : s.bx + 8 ≤ src.length)
    (lt : s.r11 < s.bx) (r : Rp src (s.bx - s.r11) s.bx (s.bx + 4)) (hB : B ≤ s.bx + 2) (hd : d < s.bx + 1) (r12 : s.bx ≤ s.r12 ∧ B ≤ s.r12 + 1 ∧ d ≤ s.r12 ∧ s.r12 ≤ src.length) (k : Goes l v a W src H z0 d) :
    Run (code l v a) W (Post W src H (ew l v) (size l v) z0) (code l v a .match) s := by
  have C := I.core; have M := C.mm; have S := M.srcd E
  core E, C
  obtain ⟨r9, r10⟩ := tabs
  have hc : ∀ t : St, cand l t = t.r11 := fun t => by cases l <;> first | (cases ht; done) | rfl
  have hg : gap l = 1 := by cases l <;> first | (cases ht; done) | rfl
  have go : ∀ t : St, Same main s t → t.m = s.m → t.bx = s.bx → t.r9 = s.r9 → t.r10 = s.r10 → t.r11 = s.r11 → t.r12 = s.r12 → (a = .amd64 → t.cx = t.f1) →
      Run (code l v a) W (Post W src H (ew l v) (size l v) z0) (code l v a (.mBack .copy .start)) t := fun t t1 t2 t3 t4 t5 t6 t7 t8 => by
    simp only [Same, St.get, and_true] at t1
    refine mback_site (o := s.bx - s.r11) (y := s.bx + 4) (by cases l <;> first | (cases ht; done) | trivial) t (by rw [t2]; exact S) (by omega) (by omega) (by omega) t8 (by rw [hc]; omega) (by rw [t3]; exact r) fun u p1 p2 p3 p4 p5 p6 p7 => ?_
    have I' : Walk l v W src H z0 z B u := I.on (by simp only [Same, St.get, and_true] at p1 ⊢; omega) (by rw [p2, t2]; exact M)
    have p3 := p3 ht
    have ax' := I'.core.ax
    simp only [Same, St.get, and_true] at p1
    rw [hc] at p6
    have ext : ∀ x : St, Same main u x → x.m = u.m → x.r9 = u.r9 → x.r10 = u.r10 → x.r12 = u.r12 → x.cx = u.bx → x.r8 = s.bx - s.r11 → x.bx = u.bx + 4 → x.r11 = u.r11 + 4 →
        Run (code l v a) W (Post W src H (ew l v) (size l v) z0) (code l v a (.ext .copy .start)) x := fun x x1 x2 x3 x4 x5 x6 x7 x8 x9 => by
      have I2 : Walk l v W src H z0 z B x := I'.on (by simp only [Same, St.get, and_true] at x1 ⊢; simp only [x1, and_self]) (by rw [x2]; exact I'.core.mm)
      refine ext_site (c := .copy) (o := s.bx - s.r11) (by cases l <;> first | (cases ht; done) | trivial) x (I2.core.mm.srcd E) I2.core.ax I2.core.dx (by omega) (by rw [hc]; omega) fun y q1 q2 q3 q4 q5 q6 q7 => ?_
      have q3 := q3 ht
      have q8 := q3.2.2 rfl
      have I3 : Walk l v W src H z0 z B y := I2.on (by simp only [Same, St.get, and_true] at q1 ⊢; simp only [q1, and_self]) (by rw [q2]; exact I2.core.mm)
      simp only [Same, St.get, and_true] at q1
      have j : Rp src (s.bx - s.r11) u.bx y.bx := (p7.cut (Nat.le_refl _) (by omega)).join (x8 ▸ q6)
      have far : s.bx + 4 ≤ y.bx := q7.le (p7.cut (Nat.le_refl _) (by omega)) (by omega) (by rw [hg]; omega)
      have G : Got l v W src H z0 z B d false y := ⟨I3, ⟨by omega, by omega⟩, by omega, by
        simp only [Bool.false_eq_true, ite_false]
        rw [show y.cx = u.bx by omega, show y.r8 = s.bx - s.r11 by omega]; exact j.mt rfl (by omega) (by omega) (by omega) q5, fun h => (by cases h), by omega⟩
      have e : code l v a (Ext.to l .copy .x0) = code l v a .ext_end_copy := by cases l <;> rfl
      rw [e]
      have near : ∀ t : St, Same (.ax :: .bx :: .dx :: .cx :: .r8 :: .r9 :: .r10 :: .f1 :: slots) y t → t.m = y.m → Run (code l v a) W (Post W src H (ew l v) (size l v) z0) (code l v a .near) t := fun t t1 t2 => by
        have I4 : Walk l v W src H z0 z B t := I3.on (by simp only [Same, St.get, and_true] at t1 ⊢; simp only [t1, and_self]) (by rw [t2]; exact I3.core.mm)
        obtain ⟨_, ⟨r9, r10⟩, l1, m, r8, b⟩ := G
        simp only [Same, St.get, and_true] at t1
        refine near_ok ht E t ⟨I4, ⟨by omega, by omega⟩, by omega, ?_, fun h => (by cases h), by omega⟩ (by omega) k
        rw [show t.cx = y.cx by omega, show t.r8 = y.r8 by omega, show t.bx = y.bx by omega]; exact m
      have five : ∀ t : St, Same (.ax :: .bx :: .dx :: .cx :: .r8 :: .r9 :: .r10 :: .r12 :: .f1 :: slots) y t → t.m = y.m → Run (code l v a) W (Post W src H (ew l v) (size l v) z0) (code l v a .five) t := fun t t1 t2 => by
        have I4 : Walk l v W src H z0 z B t := I3.on (by simp only [Same, St.get, and_true] at t1 ⊢; simp only [t1, and_self]) (by rw [t2]; exact I3.core.mm)
        have near' : ∀ x : St, Same (.ax :: .bx :: .dx :: .cx :: .r8 :: .r9 :: .r10 :: .f1 :: slots) t x → x.m = t.m → Run (code l v a) W (Post W src H (ew l v) (size l v) z0) (code l v a .near) x := fun x x1 x2 =>
          near x (by simp only [Same, St.get, and_true] at t1 x1 ⊢; simp only [t1, x1, and_self]) (x2.trans t2)
        have C := I4.core; have M := C.mm
        have dx := C.dx; have ax := C.ax
        have a4 := E.args.2.2.2; have e7 := E.tab
        simp only [Same, St.get, and_true] at t1
        tops
          dsimp only [ew, size, second] at E M e7 <;>
          · uc; xs; xi c
            · exact near' _ (by same) rfl
            xs; xi c1
            · exact near' _ (by same) rfl
            xs; xi c2
            · exact done_ok E _ (C.on (by same) M) I4.keep
            have c2 : t.r12 + 9 < src.length := by omega
            xq
            refine .jmp (k.search _ _ z ⟨I4.on (by same) M, ⟨by exact a4, by exact congrArg (· + _) a4⟩, ⟨by om, by om, by om, by om⟩, by (try dsimp only); congr 1; omega⟩ (by om))
      tops
      · uc; xs; xi c
        · uc; xs; xi c1
          · exact five _ (by same) rfl
          · xs; exact .jmp (five _ (by same) rfl)
        · exact .jmp (near _ (by same) rfl)
    tops
    · uc; xs
      exact .jmp (ext _ (by same) rfl rfl rfl rfl rfl (by om) rfl rfl)
  tops
  · uc; xs
    exact .jmp (go _ (by same) rfl rfl rfl rfl rfl rfl (by first | (intro e; cases e; done) | (intro _; rfl)))
set_option hygiene false in
/-- `xq`, with the choice of how far to skip, of which only the limit matters. -/
macro "xh" : tactic => `(tactic| repeat first
  | (refine Run.sel rfl ?_; intro v hv; dsimp only [St.set, St.get]
     simp only [Bool.not_eq_true', Bool.not_eq_false', Bool.or_eq_true, Bool.or_eq_false_iff, decide_eq_true_eq, decide_eq_false_iff_not, Sz.opd, St.get] at hv
     simp (disch := omega) only [slt_nw] at hv; replace hv : v ≤ 99 := by omega)
  | xq1)
/-- The search does its work, for one of these levels, one entry size and architecture. -/
def BetterOk (l : L) (v : V) (a : Arch) : Prop :=
  ∀ {W : World} {src : Bytes} {H : Nat → Byte} {B : Nat} {z z0 : Streams}, Env W src H (ew l v) (size l v) → ∀ s : St, Srch l v W src H z0 z B s → Goes l v a W src H z0 s.bx →
    Run (code l v a) W (Post W src H (ew l v) (size l v) z0) (code l v a .search) s

/-- The same offset as before fits one byte further on. -/
theorem better_rep (ht : l.top = true) (E : Env W src H (ew l v) (size l v)) {q : Nat} (t : St) (I : Walk l v W src H z0 z B t) (tabs : t.r9 = W.tlo ∧ t.r10 = W.tlo + second l v) (bx : t.bx = q) (l1 : z.pos ≤ q ∧ 1 ≤ q)
    (hB : B ≤ q + 1) (le : q + 9 ≤ src.length) (r : Rp src z.rep (q + 1) (q + 5)) (k : Goes l v a W src H z0 q) :
    Run (code l v a) W (Post W src H (ew l v) (size l v) z0) (code l v a .repeat) t := by
  subst bx
  refine repeat_ok E t I (by omega) r fun u p1 p2 p3 p4 p5 p6 p7 m => ?_
  have p3 := p3 ht
  simp only [Same, St.get, and_true] at p1
  have I' : Walk l v W src H z0 z B u := I.on (by simp only [Same, St.get, and_true]; omega) (by rw [p2]; exact I.core.mm)
  have G : Got l v W src H z0 z B t.bx true u := ⟨I', ⟨by omega, by omega⟩, p5, by simp only [ite_true]; exact m, fun _ => p7, by omega⟩
  have mle := m.le; have small := E.small
  tops
  · uc; xs; xi c
    · uc; xs
      exact .jmp (cut_rep_ok ht E _ (G.cut (by omega) c _ (by om) rfl (by same)) k)
    · exact .jmp (cut_rep_ok ht E _ ⟨I'.on (by same) I'.core.mm, G.tabs, G.l1, G.m, G.r8, G.b⟩ k)

set_option hygiene false in
/-- The search up to where the levels differ: a match of 8 bytes, a repeat, and one of 4. -/
macro "better_from" : tactic => `(tactic|
  (intro W src H B z z0 E s I k
   obtain ⟨I, ⟨r9, r10⟩, ⟨l1, l2, l3, l4⟩, cx⟩ := I
   have C := I.core; have M := C.mm.up l3; have R := C.room
   have dx := C.dx
   core E, C
   have e7 := E.tab
   have hx := le_lt (at' src) s.bx 8
   rw [← cx] at hx; simp only [Nat.reducePow] at hx
   dsimp only [ew, size, second] at E M e7 r10
   uc; xh; xi c1
   · exact done_ok E _ (C.on (by same) M) I.keep
   have h9 : s.bx + 9 ≤ src.length := by omega
   xh; xj c2
   · exact better_match rfl E _ (I.on (by same) M) ⟨by exact r9, by exact r10⟩ (by om) (by om) (by om) (by dsimp only; found cx, c2) (by om) (by om) (by dsimp only; omega) k
   clear c2
   xh; xj c3
   · exact better_rep rfl E _ (I.on (by same) M) ⟨by exact r9, by exact r10⟩ rfl ⟨l1, by omega⟩ (by om) h9 (by found cx, c3) k
   clear c3
   xh; xj c4
   · exact better_match rfl E _ (I.on (by same) M) ⟨by exact r9, by exact r10⟩ (by om) (by om) (by om) (by dsimp only; found cx, c4) (by om) (by om) (by dsimp only; omega) k
   clear c4))
set_option hygiene false in
/-- A match of the second table, unless the first has one at the next position. -/
macro "better_short" : tactic => `(tactic|
  (xh; xj c5
   · uc; xh; xj c6
     · uc; xh
       exact .jmp (better_match rfl E _ (I.on (by same) M) ⟨by exact r9, by exact r10⟩ (by om) (by om) (by om) (by dsimp only; found cx, c5) (by om) (by om) (by dsimp only; omega) k)
     clear c5
     xh
     exact .jmp (better_match rfl E _ (I.on (by same) M) ⟨by exact r9, by exact r10⟩ (by om) (by om) (by om) (by dsimp only; found cx, c6) (by om) (by om) (by dsimp only; omega) k)
   clear c5))
set_option hygiene false in
/-- It goes on at a later position. -/
macro "better_on" : tactic => `(tactic|
  (xh
   exact .jmp (k.search _ _ z ⟨I.on (by same) M, ⟨by exact r9, by exact r10⟩, ⟨by om, by om, by om, by om⟩, by (try dsimp only); congr 1; omega⟩ (by om))))
set_option hygiene false in
/-- One case of the search. The cases are in files of their own, as each one takes minutes and a gigabyte. -/
macro "better_case" : tactic => `(tactic| (better_from; better_short; better_on))
set_option hygiene false in
/-- One with a dictionary, which has two tables too. -/
macro "dbetter_case" : tactic => `(tactic|
  (better_from
   obtain ⟨K, T⟩ := I.books
   have s0 := I.s0
   dsimp only [L.books] at T
   xh; xj c7
   · exact better_match rfl E _ (I.on (by same) M) ⟨by exact r9, by exact r10⟩ (by om) (by om) (by om) (by dsimp only; found cx, c7) (by om) (by om) (by dsimp only; omega) k
   clear c7
   better_short
   xh; xj c8
   · exact better_match rfl E _ (I.on (by same) M) ⟨by exact r9, by exact r10⟩ (by om) (by om) (by om) (by dsimp only; found cx, c8) (by om) (by om) (by dsimp only; omega) k
   clear c8
   better_on))
end Minlz.SimdEnc
