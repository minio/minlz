import Minlz.Simd.Encode.Ends
/-! How an encoder goes on after an operation, for all levels: what holds where it looks for a match, and right behind one. -/
namespace Minlz.SimdEnc
open Minlz.Asm
open Minlz.Simd (Streams Match)
open Minlz.Encode (at')
set_option maxHeartbeats 4000000
-- One proof at a time: together they need more than 6 GB of memory.
set_option Elab.async false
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
  | .pbetter, v, W, s => s.r9 = W.tlo ∧ s.r10 = W.tlo + second .pbetter v
  | .pdbetter z, v, W, s => s.r9 = W.tlo ∧ s.r10 = W.tlo + second (.pdbetter z) v
  | _, _, W, s => s.si = W.tlo
/-- The arguments that point to the tables with what may be an entry for each hash, and how many of them there are: as many as in the table with that hash. -/
@[reducible] def L.pts : L → V → List (Nat × Nat)
  | .pfast, v => [(5, size .pfast v)] | .pmid, v => [(5, size .pmid v)] | .pdmid z, _ => [(8, z.n)]
  | .pbetter, .w4 => [(7, 131072), (10, 16384)] | .pbetter, .w2 => [(7, 65536), (10, 8192)] | .pdbetter z, _ => [(13, z.n1), (16, z.n2)] | _, _ => []
/-- What is known of the phrase book, if there is one. -/
structure Booked (l : L) (v : V) (W : World) : Prop where
  pts : ∀ t ∈ l.pts v, Encode.Pt W t.1 t.2
  book : ∀ m, W.given m → Encode.Book W m W.book (W.args l.dir) (W.args l.text)
  /-- A token cannot have the number 65535. -/
  last : W.book 65535 = []
/-- Between two operations: some have been added since the call began with `z0`, and the chunk has room for more. -/
structure Walk (l : L) (v : V) (W : World) (src : Bytes) (H : Nat → Byte) (z0 z : Streams) (B : Nat) (s : St) : Prop where
  core : Core W src H (ew l v) (size l v) B z s
  keep : Since l W src H z0 z (s.g 6)
  lt : z.nTok < 32768
  bk : l.book = true → Booked l v W
  books : ∃ K, Books W l.books (s.g l.shift) K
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
  search : ∀ s B z, Srch l v W src H z0 z B s → d < s.bx → Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a .search) s
  behind : Here l .post → ∀ s B z, Behind l v W src H z0 z B s → d < s.bx → Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a .post) s
/-- By induction on what is left of the source: each step goes on from a later position. -/
theorem Goes.all (h1 : ∀ s B z, Srch l v W src H z0 z B s → Goes l v a W src H z0 s.bx → Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a .search) s)
    (h2 : Here l .post → ∀ s B z, Behind l v W src H z0 z B s → Goes l v a W src H z0 s.bx → Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a .post) s)
    (d : Nat) : Goes l v a W src H z0 d := by
  suffices ∀ j d, src.length + 1 ≤ d + j → Goes l v a W src H z0 d from this (src.length + 1) d (by omega)
  intro j
  induction j with
  | zero => exact fun d hd => ⟨fun s B z I h => by have := I.pos; omega, fun _ s B z I h => by have := I.pos; have := I.walk.core.room.pos; omega⟩
  | succ j ih => exact fun d hd => ⟨fun s B z I h => h1 s B z I (ih _ (by omega)), fun h' s B z I h => h2 h' s B z I (ih _ (by omega))⟩

/-- The slots with the streams, and with what no operation changes. -/
@[reducible] def held : List R := [.f0, .f2, .f3, .f4, .g 0, .g 1, .g 2, .g 3, .g 4, .g 5, .g 6, .g 19]
/-- `Core` after instructions that wrote only to the tables. -/
theorem Core.on {w N B' : Nat} {s u : St} (C : Core W src H w N B z s) (h : Same (.ax :: .dx :: .f1 :: held) s u) (M : Mm W src H w N u.m B' z) : Core W src H w N B' z u := by
  have := C.free (u := { u with m := s.m }) (by simp only [Same, St.get, and_true] at h ⊢; simp only [h, and_self]) rfl
  exact { this with mm := M, G := ⟨this.G.tok, this.G.ll, this.G.sym, this.G.raw, this.G.lits, this.G.nacc, this.G.acc⟩ }
theorem Walk.on {B' : Nat} {s u : St} (h : Walk l v W src H z0 z B s) (hs : Same (.ax :: .dx :: .f1 :: held) s u) (M : Mm W src H (ew l v) (size l v) u.m B' z) : Walk l v W src H z0 z B' u :=
  ⟨h.core.on hs M, by simp only [Same, St.get, and_true] at hs; rw [show u.g 6 = s.g 6 by simp only [hs]]; exact h.keep, h.lt, h.bk, by
    simp only [Same, St.get, and_true] at hs; rw [show u.g l.shift = s.g l.shift by cases l <;> simp only [hs]]; exact h.books, h.s0⟩

/-- Behind the token of an operation, if the chunk has room for more. -/
theorem after (h : Here l c) (E : Env W src H (ew l v) (size l v)) (s : St) (I : Walk l v W src H z0 z B s) (tabs : l.top = false → s.si = W.tlo) (pos : z.pos = s.bx) (h2 : 2 ≤ s.bx) (hB : B ≤ s.bx)
    (hd : d < s.bx) (k : Goes l v a W src H z0 d) : Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a (Mtch.to l c .x0)) s := by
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
    Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a (Mtch.to l c .x0)) u := by
  have n1 := n.pos; have n2 := n.bx; have n3 := n.si
  exact after h E u ⟨n.core, I.keep.add n.keep I.core.room.pos I.core.acc I.core.rep.1 n.g6, lt, I.bk, by rw [show u.g l.shift = s.g l.shift by cases l <;> first | exact n.g6 | exact n.g19]; exact I.books, Nat.le_trans I.s0 n.keep.pos⟩ (fun e => n3.trans (tabs e)) (by omega) (by omega) (by omega) (by omega) k
theorem last_ok (h : Here l c) {u : St} {z' : Streams} (n : Next W src H (ew l v) (size l v) B z s u z') (full : z'.nTok = 32768) :
    Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a (Mtch.to l c .x1)) u := by
  have n1 := n.pos
  exact full_ok h E u n.core (I.keep.add n.keep I.core.room.pos I.core.acc I.core.rep.1 n.g6) full (by omega) (by omega)
theorem left_ok (h : Here l c) (l1 : z.pos ≤ s.cx) (m : Match src s.cx (s.bx - s.cx) (match c with | .rep => z.rep | _ => s.r8)) {u : St} (n : Slow l c s u) :
    Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a (Fits.to l c .x1)) u := by
  obtain ⟨n1, n2, n3⟩ := n
  have C := I.core.of (u := u) (by simp only [Same, St.get, and_true] at n1 ⊢; simp only [n1, and_self]) n2
  simp only [Same, St.get, and_true] at n1
  refine slow_ok h E u C (by rw [show u.g 6 = s.g 6 by simp only [n1]]; exact I.keep) I.lt (by omega) ?_ (by omega) (by omega)
  rw [show u.cx = s.cx by omega, show u.bx = s.bx by omega]
  cases c
  case rep => exact m
  case ent => cases l <;> exact h.elim
  all_goals
    have : u.r8 = s.r8 := by rcases n3 with h | h; (cases l <;> cases h); exact h
    dsimp only at m ⊢; rw [this]; exact m
/-- A match from `cx` to `bx`, `r8` back, with literals before it. -/
theorem copy_ok (l1 : z.pos ≤ s.cx) (m : Match src s.cx (s.bx - s.cx) s.r8) : Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a (.fits .copy .start)) s := by
  have h : Here l .copy := by cases l <;> trivial
  exact emit_copy E s I.core I.lt l1 m (fun u z' n lt => next_ok E s I tabs hB h2 hd k h n lt) (fun u z' n f => last_ok E s I tabs hB h2 hd k h n f) fun u n => left_ok E s I tabs hB h2 hd k h l1 m n
/-- One without. -/
theorem post_copy_ok (h : Here l .post) (l1 : z.pos = s.cx) (m : Match src s.cx (s.bx - s.cx) s.r8) : Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a (.fits .post .start)) s :=
  emit_post h E s I.core I.lt l1 m (fun u z' n lt => next_ok E s I tabs hB h2 hd k h n lt) (fun u z' n f => last_ok E s I tabs hB h2 hd k h n f) fun u n => left_ok E s I tabs hB h2 hd k h (by omega) m n
/-- One from the offset for a repeat. -/
theorem rep_copy_ok (l1 : z.pos ≤ s.cx) (m : Match src s.cx (s.bx - s.cx) z.rep) (r8 : s.get l.rep = z.rep) : Run (code l v a) W (Post l W src H (ew l v) (size l v) z0) (code l v a (.fits .rep .start)) s := by
  have h : Here l .rep := by cases l <;> trivial
  exact emit_rep E s I.core I.lt l1 m r8 (fun u z' n lt => next_ok E s I tabs hB h2 hd k h n lt) (fun u z' n f => last_ok E s I tabs hB h2 hd k h n f) fun u n => left_ok E s I tabs hB h2 hd k h l1 m n
end

end Minlz.SimdEnc
