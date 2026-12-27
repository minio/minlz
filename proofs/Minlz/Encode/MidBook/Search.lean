import Minlz.Encode.MidBook.Found
/-! The middle level with a phrase book: the search for a match, a repeat or an entry. -/
namespace Minlz.Encode.MidBook
open Minlz.Asm
open Mid (Fits cap cap_add)
set_option Elab.async false
set_option maxHeartbeats 8000000
variable {p : Par} {v : V} {a : Arch} {W : World} {src : Bytes} {N B d e last o : Nat} {K : Nat → List Byte} {f : Bool}

/-- Nothing was found at `dx`, and the search would go on at `f4`. -/
structure Idle (v : V) (f : Bool) (W : World) (src : Bytes) (N B d : Nat) (s : St) (e last : Nat) : Prop where
  reg : Reg v f W src s last
  f2 : s.f2 = e
  dst : Blk W src v.w N s.m B s.cx e last
  B : B ≤ s.dx + 3
  d : d ≤ s.dx
  le : e ≤ s.dx ∧ last ≤ s.dx
  f4 : s.dx + 3 ≤ s.f4 ∧ s.f4 < s.f1
  cx : s.cx ≤ s.f0 + 9
theorem Idle.to {s t : St} (F : Idle v f W src N B d s e last) (h : Same [.ax, .bx, .cx, .dx, .f0, .f1, .f2, .f3, .f4, .g 0, .g 1] s t) (m : t.m = s.m) :
    Idle v f W src N B d t e last := by
  obtain ⟨⟨ax, bx, f0, f1, f3, look⟩, f2, H, hB, hd, le, f4, cx⟩ := F
  simp only [Same, St.get, and_true] at h
  obtain ⟨r1, r2, r3, r4, r5, r6, r7, r8, r9, r10, r11⟩ := h
  exact ⟨⟨by omega, by omega, by omega, by omega, by omega, look.of ⟨r10, r11⟩⟩, by omega, by rw [m, r3]; exact H, by omega, by omega, by omega, by omega, by omega⟩
theorem none_ok (E : Env W src v.w N) (k : Own p v a W src K N d f) (s : St) (F : Idle v f W src N B d s e last) : Runs p v a W src K .dict_search_none s := by
  obtain ⟨⟨ax, bx, f0, f1, f3, look⟩, f2, H, hB, hd, le, f4, cx⟩ := F
  have := E.small
  cases v <;> cases a <;>
  · uc; xs
    exact .jmp (k.search _ _ last ⟨⟨ax, bx, f0, f1, f3, look⟩, f2, H.up (by om), ⟨by om, by om, by om⟩, cx⟩ (by om))
/-- Where the length of the entry is. -/
@[reducible] def len6 : V → R | .b => .r11 | _ => .r10
/-- An entry fits at `dx`: it is taken if that saves something. -/
theorem cost6_ok (E : Env W src v.w N) (h64 : Fits v W src) (hf : W.bks = books K f) (k : ∀ f, Next p v a W src K N d f) (s : St) (F : Idle v f W src N B d s e last)
    (h : Ent src K s.dx (s.get (no a)) (s.get (len6 v))) : Runs p v a W src K .dictb5_cost_6 s := by
  have ⟨⟨ax, bx, f0, f1, f3, look⟩, f2, H, hB, hd, le, f4, cx⟩ := F
  have := E.small; have := h.six
  cases v <;> cases a <;> dsimp only [no, len6, St.get] at * <;>
  · uc; xs; xj c
    · exact none_ok E (Next.own k hf) _ (F.to (by same) rfl)
    · exact .jmp (take_ok E h64 hf k _ ⟨ax, bx, f0, f1, f3, look⟩ f2 H h (by om) (by om) le.1 le.2 (by om) cx)

/-! ### Matches -/
/-- What was loaded of the table for `dx` and `dx + 1`, and the entry for `dx + 2`. Where offsets are limited, `r9` is the limit. -/
def Cands : V → Nat → St → Prop
  | .x, N, s => s.di < s.dx ∧ s.r10 ≤ s.dx ∧ s.r12 < N ∧ Back 2162685 s.dx s.r9
  | .b, N, s => s.si < s.dx ∧ s.r11 ≤ s.dx ∧ s.r10 < N
  | _, N, s => s.di < s.dx ∧ s.r9 ≤ s.dx ∧ s.r11 < N
/-- The 8 bytes at `dx`, and what the other table has for them. -/
@[reducible] def data : V → R | .b => .r9 | _ => .r8
@[reducible] def ptr : V → Arch → R | .b, _ => .r8 | _, .amd64 => .si | _, .arm64 => .g 7
set_option hygiene false in
/-- One instruction of a search, with the loads from the table for entries. -/
macro "xw1" : tactic => `(tactic| first
  | (refine Run.pld gv.pt ?_ ?_ ?_; sd; od; intro v hv; ds)
  | (refine Run.clamp 2162685 s.dx (by decide) ?_ ?_ ?_ ?_; od; od; (dsimp only [St.get]; assumption); intro v z c l hv; ds; (try dsimp only [St.get] at hv); clamped s.dx)
  | xb1)
macro "xw" : tactic => `(tactic| repeat xw1)
set_option hygiene false in
/-- A candidate for `dx` was found by the compare `h`; the block in between looks up what the other table has there. -/
macro "cand_ok" l:term "," h:ident : tactic => `(tactic|
  (uc; xw
   refine .jmp (candidate E h64' hf gv k _ ⟨ax, bx, f0, f1, f3, look⟩ f2 H (by om) (by om) (by om) (by om) (by om) rfl (by dsimp only [cand, St.get]; om)
     (by dsimp only [cand, St.get]; four_bytes $l, $h) (by dsimp only [cand, St.get]; om) (by om) (by om) (by om))))
set_option hygiene false in
/-- The three candidates of the table. -/
macro "three" : tactic => `(tactic|
  (uc; xw; xj c
   · cand_ok di, c
   xw; xj c1
   · cand_ok di, c1
   xw; xj c2
   · cand_ok di, c2))
set_option hygiene false in
/-- No candidate: what the other table has for `dx` may be an entry. -/
macro "entry6" : tactic => `(tactic|
  (xw; xj c5
   · exact none_ok E (Next.own k hf) _ (I _ _ (by same) (by exact H) (by om))
   xw
   refine .jmp ?_
   refine go _ _ (fun G => Phrase.call e3 E _ G.dst hk (x := s.dx) (by rn) rfl (by omega) (by rn)
     (fun u hu hm => none_ok E (Next.own k hf) u (G.to (hu.sub (by decide)) hm)) fun u hu hm h => Cost.call e4 u fun w hw hm' hn => ?_) (I _ _ (by same) (by exact H) (by om))
   exact cost6_ok E h64' hf k w ((G.to (hu.sub (by decide)) hm).to (hw.sub (by decide)) hm')
     (h.to ((hw.mem (r := .dx) (by decide)).trans (hu.mem (r := .dx) (by decide))) hn (hw.mem (r := len6 _) (by decide)))))
/-- No repeat: look at what the table has for `dx`, `dx + 1` and `dx + 2`, and then at the entry for `dx`. -/
theorem no_repeat (E : Env W src v.w N) (hN : W64 ≤ N * 2 ^ p.h0) (h64 : Fits v W src) (hf : W.bks = books K f) (gv : Given v W K N) (k : ∀ f, Next p v a W src K N d f) (s : St)
    (R : Reg v f W src s last) (f2 : s.f2 = e) (H : Blk W src v.w N s.m B s.cx e last) (hB : B ≤ s.dx + 2) (hd : d ≤ s.dx) (he : e ≤ s.dx) (hl : last ≤ s.dx)
    (f4 : s.dx + 3 ≤ s.f4 ∧ s.f4 < s.f1) (cs : Cands v N s) (di : s.get (data v) = le (at' src) s.dx 8) (pt : s.get (ptr v a) < W64) (cx : s.cx ≤ s.f0 + 9) :
    Runs p v a W src K .no_repeat_found s := by
  obtain ⟨ax, bx, f0, f1, f3, look⟩ := R
  have hc := cap_add E.big
  have hk := gv.book
  facts E, H
  have b8 := le_lt (at' src) s.dx 8
  have h64' := h64
  have I : ∀ (t : St) B', Same [.ax, .bx, .cx, .dx, .f0, .f1, .f2, .f3, .f4, .g 0, .g 1] s t → Blk W src v.w N t.m B' s.cx e last → B' ≤ s.dx + 3 → Idle v f W src N B' d t e last := fun t B' h H' hB' => by
    simp only [Same, St.get, and_true] at h
    obtain ⟨r1, r2, r3, r4, r5, r6, r7, r8, r9, r10, r11⟩ := h
    exact ⟨⟨by omega, by omega, by omega, by omega, by omega, look.of ⟨r10, r11⟩⟩, by omega, by rw [r3]; exact H', by omega, by omega, by omega, by omega, by omega⟩
  have go : ∀ {Q : Prop} (t : St) B', (Idle v f W src N B' d t e last → Q) → Idle v f W src N B' d t e last → Q := fun _ _ g h => g h
  cases v
  case b =>
    rcases look.1 rfl with h0 | ⟨T, hK, hT, hR⟩
    · dsimp only [Fits] at h64; omega
    have hM : max W.s0 1 ≤ s.dx := by omega
    cases a <;> dsimp only [Mid.V.w, Mid.V.top, Fits, data, ptr, Cands, St.get] at * <;>
    · three
      xd s.dx; xj c3
      · cand_ok trivial, c3
      xd s.dx; xj c4
      · cand_ok trivial, c4
      entry6
  all_goals
    cases a <;> dsimp only [Mid.V.w, Mid.V.top, Fits, data, ptr, Cands, St.get] at * <;>
    · try have hb := cs.2.2.2
      three
      entry6

theorem search (E : Env W src v.w N) (hN : W64 ≤ N * 2 ^ p.h0) (h64 : Fits v W src) (hp : p.Flag v) (hf : W.bks = books K f) (gv : Given v W K N) (s : St)
    (I : Srch (cap W src) 9 v.w (Slot W (v = .b) f) W src N s e last) (k : ∀ f, Next p v a W src K N s.dx f) : Runs p v a W src K .search_loop s := by
  obtain ⟨⟨ax, bx, f0, f1, f3, look⟩, f2, H, ⟨l1, l2, l3⟩, cx⟩ := I
  have := E.big
  have hc := cap_add E.big
  facts E, H
  have h64' := h64
  cases v <;> cases a <;> (try dsimp only [Mid.V.w, Mid.V.top, Fits] at *) <;>
  · uc; xw; xj c
    · exact remainder E h64' hp hf _ ⟨ax, bx, f0, f1, f3, look⟩ f2 H cx
    xw; xj c1
    · exact no_repeat E hN h64' hf gv k _ ⟨ax, bx, f0, f1, f3, look⟩ f2 H (by om) (by om) (by om) (by om) ⟨by om, by om⟩ (by dsimp only [Cands]; and_intros <;> first | omega | exact hl)
        (by dsimp only [data, St.get]; congr 1; omega) (by dsimp only [ptr, St.get]; first | assumption | omega | (simp only [↓reduceIte]; assumption)) (by om)
    have q : Rpt src (s.dx + 1) last 4 := Rpt.of4 c1 (by omega) (by omega)
    xe; xj c2
    · exact repeat_back E h64' (Next.own k hf) _ ⟨ax, bx, f0, f1, f3, look⟩ f2 (x := s.dx + 1) (by dsimp only [pos, St.get]) H (by om) (by om) (by om) (by om) (by om) (by om)
        (by exact q.to rfl rfl (by om)) (by om)
    · refine .jmp (back1 E _ H bx (j := s.dx + 1) (by dsimp only [pos, St.get]) (by first | exact f2 | rfl) (by om) (by om) (by om) (X := s.dx + 5) (by om)
        (by exact q.to rfl rfl (by om)) fun t hu hm h1 h2 h3 q' => ?_)
      simp only [kept, Same, St.get, and_true] at hu
      obtain ⟨r1, r2, r3, r4, r5, r6, r7, r8, r9, r10, r11, _⟩ := hu
      dsimp only at hm r1 r2 r3 r4 r5 r6 r7 r8
      exact repeat_back E h64' (Next.own k hf) t (e := e) (last := last) ⟨by omega, by omega, by omega, by omega, by omega, look.of ⟨r10, r11⟩⟩ (by omega) rfl
        (by rw [hm, r3]; exact H) (by omega) (by omega) h1 (by omega) h3 (by omega) (by rw [r4]; exact q') (by omega)
end Minlz.Encode.MidBook
