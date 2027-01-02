import Minlz.Encode.BetterBook.Found
import Minlz.Encode.BetterBook.Entries
/-! The better level with a phrase book: the search for a match of 4 bytes or an entry. -/
namespace Minlz.Encode.BetterBook
open Minlz.Asm
open Better (Fits Looks)
set_option Elab.async false
set_option maxHeartbeats 16000000
variable {p : Par} {v : V} {a : Arch} {W : World} {src : Bytes} {N N0 N1 B d e last c0 : Nat} {K : Nat → List Byte} {f : Bool}

/-- What the table for the longer hash gave as an entry for `cx`, and for `cx + 1`. -/
@[reducible] def long1 : V → Arch → R | .b, _ => .r10 | _, .amd64 => .si | _, .arm64 => .bp
@[reducible] def long2 : V → R | .b => .r9 | _ => .r10
/-- A match at `cx`, with the candidate `c0`. -/
structure At (v : V) (f : Bool) (W : World) (src : Bytes) (N B d : Nat) (s : St) (e last c0 : Nat) : Prop where
  reg : Reg v f W src s last
  f2 : s.f2 = e
  dst : Blk W src v.w N s.m B s.ax e last
  tab : B ≤ s.cx + 2
  prog : d ≤ s.cx
  he : e ≤ s.cx
  hl : last ≤ s.cx
  l1 : s.cx + v.back ≤ src.length
  hs : s.get (cand v) = c0
  lt : c0 < s.cx
  o2 : s.cx < c0 + 2162688
  q : Rpt src s.cx (s.cx - c0) 4
  n : s.f4 < s.f1 ∧ e ≤ s.f4 ∧ last ≤ s.f4 ∧ d ≤ s.f4 ∧ B ≤ s.f4 + 1
  ax : s.ax ≤ s.f0 + 6
theorem At.met {s : St} (F : At v f W src N B d s e last c0) (M : Marks B d last s) : Cand v f W src N B d (s.cx + 4) s e last (s.cx - c0) := by
  obtain ⟨R, f2, H, hB, hd, he, hl, l1, hs, lt, o2, q, n, ax⟩ := F
  have h8 : 8 ≤ v.back := by cases v <;> decide
  exact ⟨R, f2, H, by omega, by omega, he, ⟨Nat.le_refl _, by omega⟩, l1, by omega, by omega, q.to rfl rfl (by omega), n, ax, M⟩
theorem At.to {s t : St} (F : At v f W src N B d s e last c0) (h : Same [.ax, .cx, .dx, cand v, .f0, .f1, .f2, .f3, .f4, .g 0, .g 1] s t) (m : t.m = s.m) : At v f W src N B d t e last c0 := by
  obtain ⟨⟨dx, li, f1, f3, look, g1⟩, f2, H, hB, hd, he, hl, l1, hs, lt, o2, q, n, ax⟩ := F
  have hc := h.mem (r := BetterBook.cand v) (by simp)
  simp only [Same, St.get, and_true] at h
  obtain ⟨r1, r2, r3, _, r4, r5, r6, r7, r8, r9, r10⟩ := h
  exact ⟨⟨by omega, by omega, by omega, by omega, look.of r9, by omega⟩, by omega, by rw [m, r1]; exact H, by omega, by omega, by omega, by omega, by omega, hc.trans hs, by omega, by omega,
    by rw [r2]; exact q, by omega, by omega⟩
theorem at_s (c : Ctx p v a W src K N0 N1 d f) (s : St) (F : At v f W src (N0 + N1) B d s e last (s.get (cand v))) (h1 : s.get (long1 v a) < W64) (h2 : s.get (shrt v) < W64) :
    Runs p v a W src K .candidate_match_at_s s := by
  have n : Near B d last s.cx := ⟨by have := F.tab; omega, F.prog, F.hl⟩
  cases v <;> cases a <;> dsimp only [long1, shrt, St.get] at h1 h2 <;>
  each_goal
    uc; xs
    exact .jmp (candidate c _ (At.met (F.to (by same) rfl) ⟨h1, n, fun _ => h2, n⟩))
theorem at_s1 (c : Ctx p v a W src K N0 N1 d f) (s : St) (F : At v f W src (N0 + N1) B d s e last (s.get (cand v))) (h1 : s.get (long2 v) < W64) :
    Runs p v a W src K .candidate_match_at_s1 s := by
  have n : Near B d last s.cx := ⟨by have := F.tab; omega, F.prog, F.hl⟩
  have m : Near B d last 18446744073709551615 := by
    have := F.tab; have := F.prog; have := F.hl; have := F.l1; have := c.E.small
    exact ⟨by omega, by omega, by omega⟩
  cases v <;> cases a <;> dsimp only [long2, St.get] at h1 <;>
  each_goal
    uc; xs
    exact .jmp (candidate c _ (At.met (F.to (by same) rfl) ⟨h1, n, fun h => absurd h (by dsimp only; simp only [Fin.isValue, Fin.reduceEq, ↓reduceIte] <;> omega), m⟩))

/-- The other candidate, for the shorter hash, and where the main table is. -/
@[reducible] def cand2 : V → R | .b => .r8 | _ => .r9
@[reducible] def tp : V → R | .b => .bx | _ => .r11
/-- What was loaded at the two candidates for `cx`. Where offsets are limited, `r12` is the limit. -/
def Cands (v : V) (src : Bytes) (s : St) : Prop := match v with
  | .b => s.r13 = le (at' src) s.si 8 ∧ s.r12 = le (at' src) s.r8 8
  | .x => s.r13 = le (at' src) s.r8 8 ∧ s.r14 = le (at' src) s.r9 8 ∧ Back 2162685 s.cx s.r12 ∧ s.cx ≤ s.r8 + 2162685 ∧ s.cx ≤ s.r9 + 2162685
  | _ => s.r12 = le (at' src) s.r8 8 ∧ s.r13 = le (at' src) s.r9 8

set_option hygiene false in
/-- One instruction of the search, with the loads from the tables for entries. -/
macro "xq1" m:term : tactic => `(tactic| first
  | (refine Run.pld gv.pt0 ?_ ?_ ?_; sd; od; intro v hv; ds)
  | (refine Run.pld gv.pt1 ?_ ?_ ?_; sd; od; intro v hv; ds)
  | xt1 $m)
macro "xq" m:term : tactic => `(tactic| repeat xq1 $m)
set_option hygiene false in
/-- The same with a lookup in a table of a dictionary. -/
macro "xqk" m:term : tactic => `(tactic| repeat first
  | (refine Run.dhash hK ?_ ?_ ?_; sd; od; intro v hv; ds)
  | (refine Run.dld (M := $m) H hT hR ?_ ?_ ?_ ?_; omega; sd; od; intro v hv; ds)
  | xq1 $m)
set_option hygiene false in
/-- The facts of `At` here, where `h` found the 4 bytes and `l` says what one side of it is. -/
macro "at_ok" l:term "," h:ident : tactic => `(tactic|
  exact ⟨⟨by og, by og, by og, by og, look.of (by om), g1⟩, by og, H, by og, by og, by og, by og, by og, rfl, by dsimp only [BetterBook.cand, St.get]; og, by dsimp only [BetterBook.cand, St.get]; og,
    by dsimp only [BetterBook.cand, St.get]; four_bytes $l, $h, by og, by og⟩)
/-- A number that a table gave. -/
macro "given_ok" : tactic => `(tactic| (dsimp only [long1, long2, shrt, St.get]; first | assumption | omega))
set_option hygiene false in
/-- The last block of the search: neither candidate has 4 bytes, so the entries are next. -/
macro "entries" : tactic => `(tactic|
  (xt s.cx; xj c8
   · exact short_ok C _ (I _ _ (by same) (by exact H) (by om)) (by given_ok) (.inl rfl)
   xt s.cx
   refine .jmp ?_
   refine go _ _ (fun G => Phrase.call e3 E _ G.dst hk (x := s.cx) (by rn) rfl (by omega) (by rn)
     (fun u hu hm => short_ok C u (G.to hu.sub hm) (by rw [hu.mem (r := shrt _) (by decide)]; given_ok) (.inl (hu.mem (r := .g 3) (by decide)))) fun u hu hm h =>
       Cost.call e4 u fun w hw hm' hn' => ?_) (I _ _ (by same) (by exact H) (by om))
   have b : w.cx = s.cx := (hw.mem (r := .cx) (by decide)).trans (hu.mem (r := .cx) (by decide))
   exact cost6 C w ((G.to hu.sub hm).to hw.sub hm')
     (by rw [hw.mem (r := shrt _) (by decide), hu.mem (r := shrt _) (by decide)]; given_ok) ⟨h.to b hn' (hw.mem (r := .r9) (by decide)), b ▸ G.near⟩))

/-- No repeat, and neither candidate has 8 bytes: look for 4, and then for an entry. -/
theorem no_repeat (c : Ctx p v a W src K N0 N1 d f) (s : St) (R : Reg v f W src s last) (f2 : s.f2 = e)
    (H : Blk W src v.w (N0 + N1) s.m B s.ax e last) (hB : B ≤ s.cx + 1) (hd : d ≤ s.cx) (he : e ≤ s.cx) (hl : last ≤ s.cx) (n : s.cx + 1 ≤ s.f4 ∧ s.f4 < s.f1)
    (bx : s.get (tp v) = W.tlo) (lt : s.get (cand v) < s.cx ∧ s.get (cand2 v) < s.cx) (cs : Cands v src s) (di : s.di = le (at' src) s.cx 8) (ax : s.ax ≤ s.f0 + 6)
    (h1 : s.get (long1 v a) < W64) (h2 : s.get (shrt v) < W64) : Runs p v a W src K .no_repeat_found s := by
  obtain ⟨dx, li, f1, f3, look, g1⟩ := R
  have ⟨hN0, hN1, ht⟩ := c.T
  have E := c.E; have gv := c.gv; have hk := gv.book
  have := E.big
  facts E, H; have := E.tab
  have b8 := le_lt (at' src) s.cx 8
  have h64' := c.h64
  have C := c
  have I : ∀ (t : St) B', Same [.ax, .cx, .dx, .f0, .f1, .f2, .f3, .f4, .g 0, .g 1] s t → Blk W src v.w (N0 + N1) t.m B' s.ax e last → B' ≤ s.cx + 1 → Idle v f W src (N0 + N1) B' d t e last := fun t B' h H' hB' => by
    simp only [Same, St.get, and_true] at h
    obtain ⟨r1, r2, r3, r4, r5, r6, r7, r8, r9, r10⟩ := h
    exact ⟨⟨by omega, by omega, by omega, by omega, look.of r9, by omega⟩, by omega, by rw [r1]; exact H', by omega, by omega, by omega, by omega, by omega⟩
  have go : ∀ {Q : Prop} (t : St) B', (Idle v f W src (N0 + N1) B' d t e last → Q) → Idle v f W src (N0 + N1) B' d t e last → Q := fun _ _ g h => g h
  cases v
  case b =>
    have ⟨look1, look2⟩ := look rfl
    rcases look1 with h0 | ⟨T, hK, hT, hR⟩
    · dsimp only [Fits] at h64'; omega
    rcases look2 with h0 | ⟨T', hK', hT', hR'⟩
    · dsimp only [Fits] at h64'; omega
    have hM : max W.s0 1 ≤ s.cx := by omega
    cases a <;> dsimp only [Better.V.w, Better.V.top, Fits, Better.V.back, Better.V.free, cand, cand2, tp, long1, shrt, St.get] at * <;> dsimp only [Cands] at cs <;>
    each_goal
      have c5 := cs.1; have c6 := cs.2
      have far := h64'.1
      uc; xt s.cx; xj c1
      · rw [c5] at c1
        refine at_s C _ (B := B) (e := e) (last := last) ?_ (by given_ok) (by given_ok); at_ok di, c1
      xqk s.cx; xj c2
      · refine at_s C _ (B := B) (e := e) (last := last) ?_ (by given_ok) (by given_ok); at_ok di, c2
      xqk s.cx; xj c3
      · rw [c6] at c3
        uc; xq s.cx; xj c4
        · exact at_s1 C _ (e := e) (last := last) (by at_ok di, c4) (by given_ok)
        · xt s.cx
          exact .jmp (at_s C _ (e := e) (last := last) (by at_ok di, c3) (by given_ok) (by given_ok))
      clear hK hT hR
      have hK := hK'; have hT := hT'; have hR := hR'
      xqk s.cx; xj c7
      · refine at_s C _ (B := B) (e := e) (last := last) ?_ (by given_ok) (by given_ok); at_ok di, c7
      entries
  all_goals
  cases a <;> dsimp only [Better.V.w, Better.V.top, Fits, Better.V.back, Better.V.free, cand, cand2, tp, long1, shrt, St.get] at * <;> dsimp only [Cands] at cs <;>
  each_goal
    have c5 := cs.1
    first
    | (have c6 := cs.2.1; have hb := cs.2.2.1; have h5 := cs.2.2.2)
    | have c6 := cs.2
    uc; xt s.cx; xj c1
    · rw [c5] at c1
      refine at_s C _ (B := B) (e := e) (last := last) ?_ (by given_ok) (by given_ok); at_ok di, c1
    xt s.cx; xj c3
    · rw [c6] at c3
      uc; xq s.cx; xj c4
      · exact at_s1 C _ (e := e) (last := last) (by at_ok di, c4) (by given_ok)
      · xt s.cx
        exact .jmp (at_s C _ (e := e) (last := last) (by at_ok di, c3) (by given_ok) (by given_ok))
    entries
end Minlz.Encode.BetterBook
