import Minlz.Simd.Encode.Ends
/-! How an encoder goes on after an operation, for all levels: what holds where it looks for a match, and right behind one. -/
namespace Minlz.SimdEnc
open Minlz.Asm
open Minlz.Simd (Streams Match)
open Minlz.Encode (at')
set_option maxHeartbeats 4000000
variable {l : L} {v : V} {a : Arch} {c : C} {W : World} {src : Bytes} {H : Nat → Byte} {B d : Nat} {z z0 : Streams}

/-- A compare with signs, of two numbers that have none. -/
theorem slt_nw {x y : Nat} (hx : x < 9223372036854775808) (hy : y < 9223372036854775808) : ((x + 9223372036854775808) % W64 < (y + 9223372036854775808) % W64) = (x < y) :=
  propext ⟨fun h => by omega, fun h => by omega⟩
/-- `xj`, for a compare with signs. -/
macro "xi" h:ident : tactic => `(tactic| (xj $h:ident <;> try simp (disch := omega) only [slt_nw, Nat.not_lt] at $h:ident))
/-- The registers that have the tables. -/
@[reducible] def Tabs : L → V → World → St → Prop
  | .better, v, W, s => s.r9 = W.tlo ∧ s.r10 = W.tlo + second .better v
  | .dbetter z, v, W, s => s.r9 = W.tlo ∧ s.r10 = W.tlo + second (.dbetter z) v
  | _, _, W, s => s.si = W.tlo
/-- Between two operations: some have been added since the call began with `z0`, and the chunk has room for more. -/
structure Walk (l : L) (v : V) (W : World) (src : Bytes) (H : Nat → Byte) (z0 z : Streams) (B : Nat) (s : St) : Prop where
  core : Core W src H (ew l v) (size l v) B z s
  keep : Keeps src z0 z
  lt : z.nTok < 32768
  books : ∃ K, Books W l.books (s.g 6) K
  /-- The content of a dictionary is before all this. -/
  s0 : W.s0 ≤ z.pos
/-- Looking for a match at `bx`. The tables have only positions before it. -/
structure Srch (l : L) (v : V) (W : World) (src : Bytes) (H : Nat → Byte) (z0 z : Streams) (B : Nat) (s : St) : Prop where
  walk : Walk l v W src H z0 z B s
  tabs : Tabs l v W s
  pos : z.pos ≤ s.bx ∧ 1 ≤ s.bx ∧ B ≤ s.bx ∧ s.bx + 8 ≤ src.length
  cx : s.cx = le (at' src) s.bx 8
/-- Right behind a match. -/
structure Behind (l : L) (v : V) (W : World) (src : Bytes) (H : Nat → Byte) (z0 z : Streams) (B : Nat) (s : St) : Prop where
  walk : Walk l v W src H z0 z B s
  tabs : s.si = W.tlo
  pos : z.pos = s.bx ∧ 2 ≤ s.bx ∧ B ≤ s.bx
/-- The loop is right from every position behind `d`. -/
structure Goes (l : L) (v : V) (a : Arch) (W : World) (src : Bytes) (H : Nat → Byte) (z0 : Streams) (d : Nat) : Prop where
  search : ∀ s B z, Srch l v W src H z0 z B s → d < s.bx → Run (code l v a) W (Post W src H (ew l v) (size l v) z0) (code l v a .search) s
  behind : Here l .post → ∀ s B z, Behind l v W src H z0 z B s → d < s.bx → Run (code l v a) W (Post W src H (ew l v) (size l v) z0) (code l v a .post) s
/-- By induction on what is left of the source: each step goes on from a later position. -/
theorem Goes.all (h1 : ∀ s B z, Srch l v W src H z0 z B s → Goes l v a W src H z0 s.bx → Run (code l v a) W (Post W src H (ew l v) (size l v) z0) (code l v a .search) s)
    (h2 : Here l .post → ∀ s B z, Behind l v W src H z0 z B s → Goes l v a W src H z0 s.bx → Run (code l v a) W (Post W src H (ew l v) (size l v) z0) (code l v a .post) s)
    (d : Nat) : Goes l v a W src H z0 d := by
  suffices ∀ j d, src.length + 1 ≤ d + j → Goes l v a W src H z0 d from this (src.length + 1) d (by omega)
  intro j
  induction j with
  | zero => exact fun d hd => ⟨fun s B z I h => by have := I.pos; omega, fun _ s B z I h => by have := I.pos; have := I.walk.core.room.pos; omega⟩
  | succ j ih => exact fun d hd => ⟨fun s B z I h => h1 s B z I (ih _ (by omega)), fun h' s B z I h => h2 h' s B z I (ih _ (by omega))⟩

/-- `Core` after instructions that wrote only to the tables. -/
theorem Core.on {w N B' : Nat} {s u : St} (C : Core W src H w N B z s) (h : Same (.ax :: .dx :: .f1 :: slots) s u) (M : Mm W src H w N u.m B' z) : Core W src H w N B' z u := by
  have := C.of (u := { u with m := s.m }) h rfl
  exact { this with mm := M, G := ⟨this.G.tok, this.G.ll, this.G.sym, this.G.raw, this.G.lits, this.G.nacc, this.G.acc⟩ }
theorem Walk.on {B' : Nat} {s u : St} (h : Walk l v W src H z0 z B s) (hs : Same (.ax :: .dx :: .f1 :: slots) s u) (M : Mm W src H (ew l v) (size l v) u.m B' z) : Walk l v W src H z0 z B' u :=
  ⟨h.core.on hs M, h.keep, h.lt, by
    simp only [Same, St.get, and_true] at hs; rw [show u.g 6 = s.g 6 by simp only [hs]]; exact h.books, h.s0⟩

/-- Behind the token of an operation, if the chunk has room for more. -/
theorem after (h : Here l c) (E : Env W src H (ew l v) (size l v)) (s : St) (I : Walk l v W src H z0 z B s) (tabs : l.top = false → s.si = W.tlo) (pos : z.pos = s.bx) (h2 : 2 ≤ s.bx) (hB : B ≤ s.bx)
    (hd : d < s.bx) (k : Goes l v a W src H z0 d) : Run (code l v a) W (Post W src H (ew l v) (size l v) z0) (code l v a (Mtch.to l c .x0)) s := by
  have C := I.core; have M := C.mm
  have dx := C.dx
  core E, C
  have a4 := E.args.2.2.2; have e7 := E.tab
  at_site l c a h (cv v <;> dsimp only [ew, size] at E M e7 <;>
    first
    | exact .jmp (k.behind trivial s B z ⟨I, tabs rfl, pos, h2, hB⟩ hd)
    | (uc; xs; xj c1
       · exact done_ok E _ (C.on (by same) M) I.keep
       have c1 : s.bx + 8 < src.length := by omega
       xq
       refine .jmp (k.search _ B z ?_ ?_)
       · refine ⟨I.on (by same) M, ?_, ⟨by om, by om, by om, by om⟩, by (try dsimp only); congr 1; omega⟩
         first | exact tabs rfl | exact ⟨a4, congrArg (· + _) a4⟩ | (have zt := (Z.fit ‹Z›).2.2.2; exact ⟨a4, by dsimp only [second]; omega⟩)
       · om))

/-! ### Operations, and what is behind them -/
section
variable (E : Env W src H (ew l v) (size l v)) (s : St) (I : Walk l v W src H z0 z B s) (tabs : l.top = false → s.si = W.tlo) (hB : B ≤ s.bx) (h2 : 2 ≤ s.bx) (hd : d < s.bx) (k : Goes l v a W src H z0 d)
include E I tabs hB h2 hd k
theorem next_ok (h : Here l c) {u : St} {z' : Streams} (n : Next W src H (ew l v) (size l v) B z s u z') (lt : z'.nTok < 32768) :
    Run (code l v a) W (Post W src H (ew l v) (size l v) z0) (code l v a (Mtch.to l c .x0)) u := by
  have n1 := n.pos; have n2 := n.bx; have n3 := n.si
  exact after h E u ⟨n.core, I.keep.trans n.keep, lt, by rw [n.g6]; exact I.books, Nat.le_trans I.s0 n.keep.pos⟩ (fun e => n3.trans (tabs e)) (by omega) (by omega) (by omega) (by omega) k
theorem last_ok (h : Here l c) {u : St} {z' : Streams} (n : Next W src H (ew l v) (size l v) B z s u z') (full : z'.nTok = 32768) :
    Run (code l v a) W (Post W src H (ew l v) (size l v) z0) (code l v a (Mtch.to l c .x1)) u := by
  have n1 := n.pos
  exact full_ok h E u n.core (I.keep.trans n.keep) full (by omega) (by omega)
theorem left_ok (h : Here l c) (l1 : z.pos ≤ s.cx) (m : Match src s.cx (s.bx - s.cx) (match c with | .rep => z.rep | _ => s.r8)) {u : St} (n : Slow l c s u) :
    Run (code l v a) W (Post W src H (ew l v) (size l v) z0) (code l v a (Fits.to l c .x1)) u := by
  obtain ⟨n1, n2, n3⟩ := n
  have C := I.core.of (u := u) (by simp only [Same, St.get, and_true] at n1 ⊢; simp only [n1, and_self]) n2
  simp only [Same, St.get, and_true] at n1
  refine slow_ok h E u C I.keep (by omega) ?_ (by omega) (by omega)
  rw [show u.cx = s.cx by omega, show u.bx = s.bx by omega]
  cases c
  case rep => exact m
  all_goals
    have : u.r8 = s.r8 := by rcases n3 with h | h; (cases l <;> cases h); exact h
    dsimp only at m ⊢; rw [this]; exact m
/-- A match from `cx` to `bx`, `r8` back, with literals before it. -/
theorem copy_ok (l1 : z.pos ≤ s.cx) (m : Match src s.cx (s.bx - s.cx) s.r8) : Run (code l v a) W (Post W src H (ew l v) (size l v) z0) (code l v a (.fits .copy .start)) s := by
  have h : Here l .copy := by cases l <;> trivial
  exact emit_copy E s I.core I.lt l1 m (fun u z' n lt => next_ok E s I tabs hB h2 hd k h n lt) (fun u z' n f => last_ok E s I tabs hB h2 hd k h n f) fun u n => left_ok E s I tabs hB h2 hd k h l1 m n
/-- One without. -/
theorem post_copy_ok (h : Here l .post) (l1 : z.pos = s.cx) (m : Match src s.cx (s.bx - s.cx) s.r8) : Run (code l v a) W (Post W src H (ew l v) (size l v) z0) (code l v a (.fits .post .start)) s :=
  emit_post h E s I.core I.lt l1 m (fun u z' n lt => next_ok E s I tabs hB h2 hd k h n lt) (fun u z' n f => last_ok E s I tabs hB h2 hd k h n f) fun u n => left_ok E s I tabs hB h2 hd k h (by omega) m n
/-- One from the offset for a repeat. -/
theorem rep_copy_ok (l1 : z.pos ≤ s.cx) (m : Match src s.cx (s.bx - s.cx) z.rep) (r8 : s.get l.rep = z.rep) : Run (code l v a) W (Post W src H (ew l v) (size l v) z0) (code l v a (.fits .rep .start)) s := by
  have h : Here l .rep := by cases l <;> trivial
  exact emit_rep E s I.core I.lt l1 m r8 (fun u z' n lt => next_ok E s I tabs hB h2 hd k h n lt) (fun u z' n f => last_ok E s I tabs hB h2 hd k h n f) fun u n => left_ok E s I tabs hB h2 hd k h l1 m n
end

/-! ### A match at the offset for a repeat -/
/-- The bytes behind `bx` are the same `rep` before. It begins at `cx`, once it is as long as it can be, and ends at `bx`. -/
theorem repeat_ok (E : Env W src H (ew l v) (size l v)) (s : St) (I : Walk l v W src H z0 z B s) (pos : z.pos ≤ s.bx ∧ 1 ≤ s.bx ∧ B ≤ s.bx + 2 ∧ s.bx + 8 ≤ src.length)
    (r : Rp src z.rep (s.bx + 1) (s.bx + 5))
    (k : ∀ u, Same (main) s u → u.m = s.m → (l.top = true → u.r9 = s.r9 ∧ u.r10 = s.r10) → s.bx + 5 ≤ u.bx → z.pos ≤ u.cx → u.cx ≤ s.bx + 1 → u.get l.rep = z.rep → Match src u.cx (u.bx - u.cx) z.rep →
      Run (code l v a) W (Post W src H (ew l v) (size l v) z0) (code l v a .ext_end_rep) u) :
    Run (code l v a) W (Post W src H (ew l v) (size l v) z0) (code l v a .repeat) s := by
  have C := I.core; have M := C.mm; have S := M.srcd E
  have dx := C.dx
  core E, C
  have r8 : (((W.slo + 1 : Nat) : Int) - s.f2) % W64 = z.rep := by omega
  have fin : ∀ t : St, Same main s t → t.m = s.m → (l.top = true → t.r9 = s.r9 ∧ t.r10 = s.r10) → t.bx = s.bx + 5 → z.pos ≤ t.cx → t.cx ≤ s.bx + 1 → t.get l.rep = z.rep → cand l t + z.rep = t.bx → z.rep ≤ t.cx →
      Rp src z.rep t.cx (s.bx + 5) → Run (code l v a) W (Post W src H (ew l v) (size l v) z0) (code l v a (.ext .rep .start)) t := fun t t1 t2 t3 t4 t5 t6 t7 t8 t9 t10 => by
    have t1' := t1
    simp only [Same, St.get, and_true] at t1
    refine show Run _ W _ (code l v a (.ext .rep .start)) t from ext_site (c := .rep) (by cases l <;> trivial) t (by rw [t2]; exact S) (by omega) (by omega) (by omega) t8 fun u p1 p2 p3 p4 p5 p6 _ => ?_
    have r8 : u.get l.rep = z.rep := p1.2.1.trans t7
    simp only [Same, St.get, off, and_true] at p1
    have e : code l v a (Ext.to l .rep .x0) = code l v a .ext_end_rep := by cases l <;> rfl
    rw [e]
    refine k u (by simp only [Same, St.get, and_true]; omega) (p2.trans t2) (fun h => ⟨(p3 h).1.trans (t3 h).1, (p3 h).2.1.trans (t3 h).2⟩) (by omega) (by omega) (by omega) r8 ?_
    have j := t10.join (t4 ▸ p6)
    exact j.mt (by omega) (by omega) (by omega) (by omega) p5
  cases l <;> cv v <;> cases a <;> dsimp only [ew, size] at E M <;>
  · uc; xs
    refine .jmp (rback_site (o := z.rep) (y := s.bx + 5) trivial _ (by exact S) (by om) (by om) (by om) (by first | (intro e; cases e; done) | (intro _; dsimp only [cand] <;> omega)) (by dsimp only [cand'] <;> omega)
      (by exact r) fun u p1 p2 p3 p4 p5 p6 p7 => ?_)
    simp only [Same, St.get, and_true] at p1
    dsimp only at p1 p2 p4 p5 p6
    uc; xs
    exact .jmp (fin _ (by simp only [Same, St.get, and_true]; omega) p2 (by first | (intro e; cases e; done) | exact p3) (by om) (by om) (by om) (by dsimp only [L.rep, St.get]; omega) (by first | om | (dsimp only [cand] <;> omega)) (by om) (by exact p6))
end Minlz.SimdEnc
