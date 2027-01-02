import Minlz.Encode.MidBook.Match
import Minlz.Encode.MidBook.Cost
/-! The middle level with a phrase book: right after a copy or an entry. -/
namespace Minlz.Encode.MidBook
open Minlz.Asm
open Mid (Fits cap cap_add)
-- Lean's own `omega`, which takes less time for the goals here.
attribute [-tactic] Minlz.Near.omega
set_option Elab.async false
set_option maxHeartbeats 8000000
variable {p : Par} {v : V} {a : Arch} {W : World} {src : Bytes} {N B d e last o : Nat} {K : Nat → List Byte} {f : Bool}

/-- The copy for a match right behind another. -/
theorem post_copy (E : Env W src v.w N) (h64 : Fits v W src) (k : Own p v a W src K N d f) (s : St) (F : Hit v f W src N B d s e last o) (he : e = s.r8) :
    Runs p v a W src K .dict_post_copy s := by
  obtain ⟨⟨ax, bx, f0, f1, f3, look⟩, f2, H, hB, hd, n4, hn, le, hl, h17, q, o0, o1, o2, g5, cx⟩ := F
  cases v <;> cases a <;>
  each_goal
    uc; xs
    exact .jmp (copy_ok E h64 k _ ⟨ax, bx, f0, f1, g5, look⟩ rfl g5 (e := s.r8) (last' := last) (B := B) (by rw [← he]; exact H) hB hd n4 hn hl q o0 o1 o2 (by om))

/-- The match at `r8`, right behind a copy, has 4 bytes and `r11` more. -/
theorem nolit2_end (E : Env W src v.w N) (h64 : Fits v W src) (hf : W.bks = books K f) (gv : Given v W K N) (k : ∀ f, Next p v a W src K N d f) (s : St) (R : Reg v f W src s last)
    (f2 : s.f2 = s.r8) (H : Blk W src v.w N s.m B s.cx s.r8 last) (hB : B ≤ s.r8 + 4) (hd : d ≤ s.r8) (hdx : s.r8 + 4 = s.dx) (l1 : last ≤ s.r8)
    (hl : s.dx + s.r11 ≤ src.length) (h17 : s.r8 + 17 ≤ src.length) (q : Rpt src s.r8 o (4 + s.r11)) (o0 : 0 < o) (o1 : o ≤ s.r8) (o2 : o < 2162688) (g5 : s.g 5 = o)
    (g7 : s.g 7 < W64) (cx : s.cx < s.f0) : Runs p v a W src K .match_nolit2_end s := by
  have hk := gv.book
  obtain ⟨x, hx⟩ : ∃ x, x = s.r8 := ⟨_, rfl⟩
  have copy : Way p v a W src K N B d f x last o x true := fun t F h => post_copy E h64 (Next.own k hf) t F h.symm
  obtain ⟨ax, bx, f0, f1, f3, look⟩ := R
  have := E.small; have := E.len; have ⟨_, _, _⟩ := E.top
  have F : ∀ t : St, Same [.ax, .bx, .cx, .r8, .f0, .f1, .f2, .f3, .g 0, .g 1, .g 5] s t → t.m = s.m → t.dx = s.dx + s.r11 → t.r11 = s.r11 + 4 → Hit v f W src N B d t x last o := by
    intro t hu hm h1 h2
    simp only [Same, St.get, and_true] at hu
    obtain ⟨r1, r2, r3, r4, r5, r6, r7, r8, r9, r10, r11⟩ := hu
    exact ⟨⟨by omega, by omega, by omega, by omega, by omega, look.of ⟨r9, r10⟩⟩, by omega, by rw [hm, r3, hx]; exact H, by omega, by omega, by omega, by omega, by omega, by omega, by omega,
      by rw [r4, h2, Nat.add_comm s.r11]; exact q, o0, by omega, o2, by omega, by omega⟩
  have go : ∀ {Q : Prop} (t : St), (Hit v f W src N B d t x last o → Q) → Hit v f W src N B d t x last o → Q := fun _ g h => g h
  cases v <;> cases a <;> (try dsimp only [Mid.V.w] at *) <;>
  each_goal
    uc; xs; xj c1
    · exact copy _ (F _ (by same) rfl (by om) (by om)) hx.symm
    xs
    refine .jmp ?_
    refine go _ (fun G => Phrase.call e12 E _ G.dst hk (x := s.r8) (by rn) rfl (by omega) (by rn)
      (fun u hu hm => copy u (G.to hu.sub hm) ((hu.mem (r := .r8) (by decide)).trans hx.symm))
      fun u hu hm h => Cost.call e13 u fun w hw hm' hn => ?_) (F _ (by same) rfl (by om) (by om))
    have e1 : w.r8 = s.r8 := (hw.mem (r := .r8) (by decide)).trans (hu.mem (r := .r8) (by decide))
    exact cost_ok (z := true) E h64 hf k copy w ((G.to hu.sub hm).to hw.sub hm')
      (h.to e1 hn (hw.mem (r := .r12) (by decide))) (by omega)

/-- Such a match, where 4 bytes are known, and `o` is in its slot. -/
theorem found (E : Env W src v.w N) (h64 : Fits v W src) (hf : W.bks = books K f) (gv : Given v W K N) (k : ∀ f, Next p v a W src K N d f) (s : St) (R : Reg v f W src s last)
    (f2 : s.f2 = s.r8) (H : Blk W src v.w N s.m B s.cx s.r8 last) (hB : B ≤ s.r8 + 4) (hd : d ≤ s.r8) (hdx : s.dx = s.r8 + 1) (l1 : last ≤ s.r8)
    (h17 : s.r8 + 17 ≤ src.length) {c0 : Nat} (hs : s.get (cand v) = c0) (lt : c0 < s.r8) (q : Rpt src s.r8 (s.r8 - c0) 4) (o2 : s.r8 < c0 + 2162688) (g5 : s.g 5 = s.r8 - c0)
    (g7 : s.g 7 < W64) (cx : s.cx < s.f0) : Runs p v a W src K .dst_size_check_ok_4 s := by
  obtain ⟨ax, bx, f0, f1, f3, look⟩ := R
  have hc := cap_add E.big
  have := E.big
  facts E, H
  have h64' := h64
  cases v <;> cases a <;> (try dsimp only [Mid.V.w, Mid.V.top, Fits, cand, St.get] at *) <;>
  each_goal
    uc; xs
    refine .jmp (MatchLen.call e11 E (s.r8 + 4) (c0 + 4) (s.r8 - c0) (src.length - (s.r8 + 4)) _ (by exact H) (by rn) (by rn) (by rn) (by omega) (by omega)
      fun u hu hm q' hq _ sl => ?_)
    dsimp only [St.get, rens] at q' hq
    have q := q.app q'
    dsimp only at hm
    rw [← hm] at H
    have g0 : u.g 0 = s.g 0 := sl 0
    have g1 : u.g 1 = s.g 1 := sl 1
    have g5' : u.g 5 = s.g 5 := sl 5
    have g7' : u.g 7 = s.g 7 := sl 7
    have dx := hu.mem (r := .dx) (by decide)
    have hu := hu.sub (rs' := [.ax, .bx, .cx, .r8, .f0, .f1, .f2, .f3])
    simp only [Same, St.get, and_true] at hu dx
    have r8 : u.r8 = s.r8 := by omega
    exact nolit2_end E h64' hf gv k u ⟨by omega, by omega, by omega, by omega, by omega, look.of ⟨g0, g1⟩⟩ (by omega) (last := last) (B := B) (o := s.r8 - c0)
      (by rw [show u.cx = s.cx by omega, r8]; exact H) (by omega) (by omega) (by omega) (by omega) (by omega) (by omega)
      (by rw [r8]; exact q) (by omega) (by omega) (by omega) (by omega) (by omega) (by omega)

/-- Nothing in the table for the position right behind the copy, `r8`. What the other table has for it may be an entry. -/
structure Miss (v : V) (f : Bool) (W : World) (src : Bytes) (N B d : Nat) (s : St) (last : Nat) : Prop where
  reg : Reg v f W src s last
  f2 : s.f2 = s.r8
  dst : Blk W src v.w N s.m B s.cx s.r8 last
  B : B ≤ s.r8 + 1
  d : d ≤ s.r8
  dx : s.dx = s.r8 + 1
  last : last ≤ s.r8
  h17 : s.r8 + 17 ≤ src.length
  cx : s.cx ≤ s.f0 + 9
theorem Miss.to {s t : St} (F : Miss v f W src N B d s last) (h : Same [.ax, .bx, .cx, .dx, .r8, .f0, .f1, .f2, .f3, .g 0, .g 1] s t) (m : t.m = s.m) : Miss v f W src N B d t last := by
  obtain ⟨⟨ax, bx, f0, f1, f3, look⟩, f2, H, hB, hd, dx, l1, h17, cx⟩ := F
  simp only [Same, St.get, and_true] at h
  obtain ⟨r1, r2, r3, r4, r5, r6, r7, r8, r9, r10, r11⟩ := h
  exact ⟨⟨by omega, by omega, by omega, by omega, by omega, look.of ⟨r10, r11⟩⟩, by omega, by rw [m, r3, r5]; exact H, by omega, by omega, by omega, by omega, by omega, by omega⟩
theorem Miss.go (k : Own p v a W src K N d f) {s : St} (F : Miss v f W src N B d s last) : Runs p v a W src K .search_loop s := by
  obtain ⟨R, f2, H, hB, hd, dx, l1, h17, cx⟩ := F
  exact k.search _ _ last ⟨R, f2, H.up (by omega), ⟨by omega, by omega, by omega⟩, cx⟩ (by omega)
@[reducible] def len37 : V → R | .b => .r10 | _ => .r11
theorem cost37_ok (E : Env W src v.w N) (h64 : Fits v W src) (hf : W.bks = books K f) (k : ∀ f, Next p v a W src K N d f) (s : St) (F : Miss v f W src N B d s last)
    (h : Ent src K s.r8 (s.get (no a)) (s.get (len37 v))) : Runs p v a W src K .dictb5_cost_37 s := by
  have ⟨⟨ax, bx, f0, f1, f3, look⟩, f2, H, hB, hd, dx, l1, h17, cx⟩ := F
  have := E.small; have := h.six
  cases v <;> cases a <;> dsimp only [no, len37, St.get] at * <;>
  each_goal
    uc; xs; xj c
    · exact Miss.go (Next.own k hf) (F.to (by same) rfl)
    · xs
      exact .jmp (take_ok E h64 hf k _ ⟨ax, bx, f0, f1, f3, look⟩ f2 H h (by om) (by om) (Nat.le_refl _) l1 (by om) cx)
theorem miss_ok (E : Env W src v.w N) (h64 : Fits v W src) (hf : W.bks = books K f) (gv : Given v W K N) (k : ∀ f, Next p v a W src K N d f) (s : St) (F : Miss v f W src N B d s last)
    (pt : s.r9 < W64) : Runs p v a W src K .dict_post_miss s := by
  have hk := gv.book
  have ⟨⟨ax, bx, f0, f1, f3, look⟩, f2, H, hB, hd, dx, l1, h17, cx⟩ := F
  have := E.small; have := E.len; have ⟨_, _, _⟩ := E.top
  have go : ∀ {Q : Prop} (t : St), (Miss v f W src N B d t last → Q) → Miss v f W src N B d t last → Q := fun _ g h => g h
  cases v <;> cases a <;> (try dsimp only [Mid.V.w] at *) <;>
  each_goal
    uc; xs; xj c
    · exact Miss.go (Next.own k hf) (F.to (by same) rfl)
    xs
    refine .jmp ?_
    refine go _ (fun G => Phrase.call e14 E _ G.dst hk (x := s.r8) (by rn) rfl (by omega) (by rn)
      (fun u hu hm => Miss.go (Next.own k hf) (G.to hu.sub hm)) fun u hu hm h => Cost.call e15 u fun w hw hm' hn => ?_) (F.to (by same) rfl)
    exact cost37_ok E h64 hf k w ((G.to hu.sub hm).to hw.sub hm')
      (h.to ((hw.mem (r := .r8) (by decide)).trans (hu.mem (r := .r8) (by decide))) hn (hw.mem (r := len37 _) (by decide)))

set_option hygiene false in
/-- The end of the block that found the candidate, as `h` says. -/
macro "found_here" h:ident : tactic => `(tactic|
  (xs; xj c9
   · exact found E h64' hf gv k _ ⟨ax, bx, f0, f1, f3, look⟩ (by om) (by exact H) (by om) (by om) (by om) (by om) (by om) rfl (by dsimp only [cand, St.get] <;> om)
       (by dsimp only [cand, St.get]; four_bytes trivial, $h) (by dsimp only [cand, St.get] <;> om) (by dsimp only [cand, St.get] <;> om) (by om) (by om)
   · xs; exact .ret (.inl rfl)))
theorem behind (E : Env W src v.w N) (hN : W64 ≤ N * 2 ^ p.h0) (h64 : Fits v W src) (hp : p.Flag v) (hf : W.bks = books K f) (gv : Given v W K N) (s : St)
    (I : Encode.Behind (cap W src) 9 v.w (Slot W (v = .b) f) W src N s last) (k : ∀ f, Next p v a W src K N s.dx f) : Runs p v a W src K .match_nolit_emitcopy_end s := by
  obtain ⟨⟨ax, bx, f0, f1, f3, look⟩, f2, H, ⟨l1, l2⟩, cx⟩ := I
  have := E.big
  facts E, H
  have hc := cap_add E.big
  have b8 := le_lt (at' src) (s.dx - 2) 8
  have h64' := h64
  cases v
  case b =>
    rcases look.1 rfl with h0 | ⟨T, hK, hT, hR⟩
    · dsimp only [Fits] at h64; omega
    have hM : max W.s0 1 ≤ s.dx := by omega
    cases a <;> dsimp only [Mid.V.w, Mid.V.top, Fits] at * <;>
    each_goal
      uc; xe; xj c
      · exact remainder E h64' hp hf _ ⟨ax, bx, f0, f1, f3, look⟩ f2 H cx
      xe; rw [show s.bx + s.dx - 2 - W.slo = s.dx - 2 by omega]; xj c1
      · uc; xw; xj c2
        · uc; found_here c2
        xd s.dx; xj c3
        · exact miss_ok E h64' hf gv k _ ⟨⟨ax, bx, f0, f1, f3, look⟩, by om, by exact H, by om, by om, by om, by om, by om, by om⟩ (by om)
        refine .jmp ?_
        uc; found_here c3
      · xs; exact .ret (.inl rfl)
  case x =>
    cases a <;> dsimp only [Mid.V.w, Mid.V.top, Fits] at * <;>
    each_goal
      uc; xw; xj c
      · exact remainder E h64' hp hf _ ⟨ax, bx, f0, f1, f3, look⟩ f2 H cx
      xw; rw [show s.bx + s.dx - 2 - W.slo = s.dx - 2 by omega]; xj c1
      · uc; xw; xj c4
        · uc; xw; xj c2
          · exact miss_ok E h64' hf gv k _ ⟨⟨ax, bx, f0, f1, f3, look⟩, by om, by exact H, by om, by om, by om, by om, by om, by om⟩ (by om)
          found_here c2
        · exact .jmp (miss_ok E h64' hf gv k _ ⟨⟨ax, bx, f0, f1, f3, look⟩, by om, by exact H, by om, by om, by om, by om, by om, by om⟩ (by om))
      · xs; exact .ret (.inl rfl)
  all_goals
    cases a <;> dsimp only [Mid.V.w, Mid.V.top, Fits] at * <;>
    each_goal
      uc; xw; xj c
      · exact remainder E h64' hp hf _ ⟨ax, bx, f0, f1, f3, look⟩ f2 H cx
      xw; rw [show s.bx + s.dx - 2 - W.slo = s.dx - 2 by omega]; xj c1
      · uc; xw; xj c2
        · exact miss_ok E h64' hf gv k _ ⟨⟨ax, bx, f0, f1, f3, look⟩, by om, by exact H, by om, by om, by om, by om, by om, by om⟩ (by om)
        found_here c2
      · xs; exact .ret (.inl rfl)
end Minlz.Encode.MidBook
