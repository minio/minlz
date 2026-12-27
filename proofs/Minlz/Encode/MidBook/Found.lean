import Minlz.Encode.MidBook.Match
import Minlz.Encode.Keep
/-! The middle level with a phrase book: a match, from finding it to its copy, or to an entry that is taken for it. -/
namespace Minlz.Encode.MidBook
open Minlz.Asm
open Mid (Fits cap cap_add)
set_option Elab.async false
set_option maxHeartbeats 4000000
variable {p : Par} {v : V} {a : Arch} {W : World} {src : Bytes} {N B d e last o x : Nat} {K : Nat → List Byte} {f : Bool} {z : Bool}

/-- A match of `r11` bytes at `r8`, up to `dx`, with the offset `o` in its slot; from `e` on nothing is written. -/
structure Hit (v : V) (f : Bool) (W : World) (src : Bytes) (N B d : Nat) (s : St) (e last o : Nat) : Prop where
  reg : Reg v f W src s last
  f2 : s.f2 = e
  dst : Blk W src v.w N s.m B s.cx e last
  B : B ≤ s.dx
  d : d < s.dx
  n4 : 4 ≤ s.r11
  n : s.r8 + s.r11 = s.dx
  le : e ≤ s.r8
  l : s.dx ≤ src.length
  h17 : s.r8 + 17 ≤ src.length
  q : Rpt src s.r8 o s.r11
  o0 : 0 < o
  o1 : o ≤ s.r8
  o2 : o < 2162688
  g5 : s.g 5 = o
  cx : s.cx < s.f0
@[reducible] def held : List R := [.ax, .bx, .cx, .dx, .r8, .r11, .f0, .f1, .f2, .f3, .g 0, .g 1, .g 5]
theorem Hit.to {s t : St} (F : Hit v f W src N B d s e last o) (h : Same held s t) (m : t.m = s.m) : Hit v f W src N B d t e last o := by
  obtain ⟨⟨ax, bx, f0, f1, f3, look⟩, f2, H, hB, hd, n4, hn, le, hl, h17, q, o0, o1, o2, g5, cx⟩ := F
  simp only [held, Same, St.get, and_true] at h
  obtain ⟨r1, r2, r3, r4, r5, r6, r7, r8, r9, r10, r11, r12, r13⟩ := h
  exact ⟨⟨by omega, by omega, by omega, by omega, by omega, look.of ⟨r11, r12⟩⟩, by omega, by rw [m, r3]; exact H, by omega, by omega, by omega, by omega, by omega, by omega, by omega,
    by rw [r5, r6]; exact q, o0, by omega, o2, by omega, by omega⟩

/-- The match is written, in the shortest way for its literals and its offset. -/
theorem match_copy (E : Env W src v.w N) (h64 : Fits v W src) (k : Own p v a W src K N d f) (s : St) (F : Hit v f W src N B d s e last o) :
    Runs p v a W src K .dict_match_copy s := by
  obtain ⟨⟨ax, bx, f0, f1, f3, look⟩, f2, H, hB, hd, n4, hn, le, hl, h17, q, o0, o1, o2, g5, cx⟩ := F
  have hc := cap_add E.big
  have := E.big
  facts E, H
  have L : ∀ t : St, Same [.ax, .bx, .cx, .dx, .r11, .f0, .f1, .g 0, .g 1] s t → t.m = s.m → t.f2 = s.dx → t.f3 = o → t.r8 = s.r8 - e → t.di = W.slo + e → t.si = o → e < s.r8 →
      Runs p v a W src K .match_emit_lits_copy t := by
    intro t hu hm h1 h2 h3 h4 h5 h6
    simp only [Same, St.get, and_true] at hu
    obtain ⟨r1, r2, r3, r4, r5, r6, r7, r8, r9⟩ := hu
    exact lits_copy E h64 k t ⟨by omega, by omega, by omega, by omega, by omega, look.of ⟨r8, r9⟩⟩ (by omega) h5 (e := e) (last' := last) (B := B)
      (by rw [hm, r3]; exact H) (by omega) (by omega) (by omega) (by omega) (by omega) (by omega) (by omega) h4
      (by rw [show e + t.r8 = s.r8 by omega, r5]; exact q) o0 (by omega) o2 (by omega)
  have G : ∀ t : St, Same [.ax, .bx, .cx, .dx, .r11, .f0, .f1, .g 0, .g 1] s t → t.m = s.m → t.f2 = s.dx → t.f3 = o → t.r8 = s.r8 - e → t.di = Asm.le (at' src) e 4 → t.si = o → e < s.r8 →
      s.r8 - e ≤ 3 → Fused v f W src N B d t e o last := by
    intro t hu hm h1 h2 h3 h4 h5 h6 h7
    simp only [Same, St.get, and_true] at hu
    obtain ⟨r1, r2, r3, r4, r5, r6, r7, r8, r9⟩ := hu
    refine ⟨⟨by omega, by omega, by omega, by omega, by omega, look.of ⟨r8, r9⟩⟩, by omega, by rw [hm, r3]; exact H, by omega, by omega, by omega, by omega, by omega, by omega, ?_, by omega, o2, h5, h4, by omega, by omega⟩
    rw [show e + t.r8 = s.r8 by omega, r5]; exact q
  have h64' := h64
  cases v <;> cases a <;> (try dsimp only [Mid.V.w, Mid.V.top, Fits] at *) <;>
  · uc; xs; xj c
    · exact copy_ok E h64' k _ ⟨ax, bx, f0, f1, g5, look⟩ rfl g5 (e := s.r8) (last' := last) (B := B) (by rw [show s.r8 = e by omega]; exact H) hB hd n4 hn hl q o0 o1 o2 (by om)
    xs; xj c1
    · exact L _ (by same) rfl rfl g5 (by om) (by om) g5 (by omega)
    xs; xj c2
    · exact L _ (by same) rfl rfl g5 (by om) (by om) g5 (by omega)
    xe1
    first
    | exact fused2 E k _ (G _ (by same) rfl rfl g5 (by om) (by dsimp only; congr 1; omega) g5 (by omega) (by omega)) (by omega) (by omega)
    | (xs; xj c3
       · exact fused2 E k _ (G _ (by same) rfl rfl g5 (by om) (by dsimp only; congr 1; omega) g5 (by omega) (by omega)) (by omega) (by omega)
       · exact fused3 E k _ (G _ (by same) rfl rfl g5 (by om) (by dsimp only; congr 1; omega) g5 (by omega) (by omega)) (nofun) (by omega))

/-! ### Whether the entry costs less
Only which way the encoder goes depends on these numbers, and both ways are right. The code for this is there twice: for a match found by the search, and for one right behind
a copy, if `z`. -/
@[reducible] def lb (z : Bool) (x y : Lab) : Lab := match z with | false => x | true => y
/-- The code at `l` is right, wherever it goes for a match for which the entry in the slots would do as well. -/
def Go (p : Par) (v : V) (a : Arch) (W : World) (src : Bytes) (K : Nat → List Byte) (N B d : Nat) (f : Bool) (e last o x : Nat) (l : Lab) : Prop :=
  ∀ s : St, Hit v f W src N B d s e last o → Ent src K s.r8 (s.g 2) (s.g 3) → (B ≤ s.r8 + 4 ∧ d ≤ s.r8 ∧ last ≤ s.r8 ∧ s.r8 = x) → Runs p v a W src K l s
abbrev Way (p : Par) (v : V) (a : Arch) (W : World) (src : Bytes) (K : Nat → List Byte) (N B d : Nat) (f : Bool) (e last o x : Nat) (z : Bool) : Prop :=
  ∀ s : St, Hit v f W src N B d s e last o → s.r8 = x → Runs p v a W src K (lb z .dict_match_copy .dict_post_copy) s
theorem sized (E : Env W src v.w N) (h64 : Fits v W src) (hf : W.bks = books K f) (k : ∀ f, Next p v a W src K N d f) (copy : Way p v a W src K N B d f e last o x z) :
    Go p v a W src K N B d f e last o x (lb z .dictb5_copy_sized_16 .dictb5_copy_sized_28) := by
  intro s F h ⟨n1, n2, n3, n4⟩
  have ⟨⟨ax, bx, f0, f1, f3, look, g1⟩, f2, H, _, _, _, _, le, _, h17, _, _, _, _, _, cx⟩ := F
  have := h.six; have := h.fit; have := E.small
  cases z <;> cases v <;> cases a <;>
  · uc; xs; xj c
    · exact copy _ (F.to (by same) rfl) n4
    · xs
      exact .jmp (take_ok E h64 hf k _ ⟨ax, bx, f0, f1, f3, look, g1⟩ f2 H h (by om) (by om) le n3 (by om) (by om))
set_option hygiene false in
/-- The code goes on at `g`, with other numbers. The match is `F`, its entry `h`, and what is known of its place `n`. -/
macro "on" g:term : tactic => `(tactic| exact $g _ (F.to (by same) rfl) h n)
theorem two (g : Go p v a W src K N B d f e last o x (lb z .dictb5_copy_sized_16 .dictb5_copy_sized_28)) : Go p v a W src K N B d f e last o x (lb z .dictb5_copy_two_19 .dictb5_copy_two_31) := by
  intro s F h n
  cases z <;> cases v <;> cases a <;>
  · uc; xs; xj c
    · on g
    · xs; refine .jmp ?_; on g
theorem near (g : Go p v a W src K N B d f e last o x (lb z .dictb5_copy_sized_16 .dictb5_copy_sized_28)) : Go p v a W src K N B d f e last o x (lb z .dictb5_copy_near_18 .dictb5_copy_near_30) := by
  intro s F h n
  have t := two g
  cases z <;> cases v <;> cases a <;>
  · uc; xs; xj c
    · on t
    xs; xj c
    · on g
    · xs; refine .jmp ?_; on g
theorem size_add (g : Go p v a W src K N B d f e last o x (lb z .dictb5_copy_sized_16 .dictb5_copy_sized_28)) : Go p v a W src K N B d f e last o x (lb z .dictb5_copy_size_15_add .dictb5_copy_size_27_add) := by
  intro s F h n
  have t := near g
  cases z <;> cases v <;> cases a <;>
  · uc; xs; xj c
    · on t
    xs; xj c
    · on g
    · xs; refine .jmp ?_; on g
theorem size (g : Go p v a W src K N B d f e last o x (lb z .dictb5_copy_sized_16 .dictb5_copy_sized_28)) : Go p v a W src K N B d f e last o x (lb z .dictb5_copy_size_15 .dictb5_copy_size_27) := by
  intro s F h n
  have t := size_add g
  cases z <;> cases v <;> cases a <;>
  · uc; xs; refine .jmp ?_; on t
theorem size_lits (g : Go p v a W src K N B d f e last o x (lb z .dictb5_copy_sized_16 .dictb5_copy_sized_28)) : Go p v a W src K N B d f e last o x (lb z .dictb5_copy_lits_17 .dictb5_copy_lits_29) := by
  intro s F h n
  have t := size_add g
  cases z <;> cases v <;> cases a <;>
  · uc; xs; xj c
    · on t
    xs; xj c
    · on t
    xs; xj c
    · on t
    xs; xj c
    · on t
    · xs; refine .jmp ?_; on t
theorem size_copy3 (g : Go p v a W src K N B d f e last o x (lb z .dictb5_copy_sized_16 .dictb5_copy_sized_28)) :
    Go p v a W src K N B d f e last o x (lb z .dictb5_copy_lits_17_copy3 .dictb5_copy_lits_29_copy3) := by
  intro s F h n
  have t := size g; have t' := size_lits g
  cases z <;> cases v <;> cases a <;>
  · uc; xs; xj c
    · on t
    · refine .jmp ?_; on t'
/-- Where the number of the entry is when its cost is known. -/
@[reducible] def no : Arch → R | .amd64 => .si | .arm64 => .bp
theorem cost_ok (E : Env W src v.w N) (h64 : Fits v W src) (hf : W.bks = books K f) (k : ∀ f, Next p v a W src K N d f) (copy : Way p v a W src K N B d f e last o x z) (s : St)
    (F : Hit v f W src N B d s e last o) (h : Ent src K s.r8 (s.get (no a)) s.r12) (n : B ≤ s.r8 + 4 ∧ d ≤ s.r8 ∧ last ≤ s.r8 ∧ s.r8 = x) :
    Runs p v a W src K (lb z .dictb5_cost_13 .dictb5_cost_25) s := by
  have g := sized E h64 hf k copy
  have t := size g; have t1 := size_lits g; have t2 := size_copy3 g
  cases z <;> cases v <;> cases a <;>
  · uc; xs; xj c
    · exact copy _ (F.to (by same) rfl) n.2.2.2
    xs; xj c
    · on t
    xs; xj c
    · on t1
    xs; xj c
    · on t1
    xs; xj c
    · on t2
    xs; xj c
    · on g
    xs; xj c
    · on g
    · xs; refine .jmp ?_; on g

/-! ### From the candidate to there -/
/-- What the arguments with the phrase book give. -/
structure Given (v : V) (W : World) (K : Nat → List Byte) (N : Nat) : Prop where
  book : ∀ m, W.given m → Book W m K (W.args (c3.d v)) (W.args (c3.k v))
  pt : Pt W (match v with | .b => 10 | _ => 7) N

/-- The match at `r8` has 4 bytes and `r11` more. If the hash table was asked for an entry right there, the encoder compares both. -/
theorem nolit_end (E : Env W src v.w N) (h64 : Fits v W src) (hf : W.bks = books K f) (gv : Given v W K N) (k : ∀ f, Next p v a W src K N d f) (s : St) (R : Reg v f W src s last)
    (f2 : s.f2 = e) (H : Blk W src v.w N s.m B s.cx e last) (hB : B ≤ s.dx + s.r11) (hd : d < s.dx + s.r11) (hdx : s.r8 + 4 = s.dx) (he : e ≤ s.r8)
    (hl : s.dx + s.r11 ≤ src.length) (h17 : s.r8 + 17 ≤ src.length) (q : Rpt src s.r8 o (4 + s.r11)) (o0 : 0 < o) (o1 : o ≤ s.r8) (o2 : o < 2162688) (g5 : s.g 5 = o)
    (g7 : s.g 7 < W64) (g8 : B ≤ s.g 8 + 4 ∧ d ≤ s.g 8 ∧ last ≤ s.g 8) (cx : s.cx < s.f0) : Runs p v a W src K .match_nolit_end s := by
  have hk := gv.book
  have copy : Way p v a W src K N B d f e last o s.r8 false := fun t F _ => match_copy E h64 (Next.own k hf) t F
  obtain ⟨ax, bx, f0, f1, f3, look⟩ := R
  have := E.small; have := E.len; have ⟨_, _, _⟩ := E.top
  have F : ∀ t : St, Same [.ax, .bx, .cx, .r8, .f0, .f1, .f2, .f3, .g 0, .g 1, .g 5] s t → t.m = s.m → t.dx = s.dx + s.r11 → t.r11 = s.r11 + 4 → Hit v f W src N B d t e last o := by
    intro t hu hm h1 h2
    simp only [Same, St.get, and_true] at hu
    obtain ⟨r1, r2, r3, r4, r5, r6, r7, r8, r9, r10, r11⟩ := hu
    exact ⟨⟨by omega, by omega, by omega, by omega, by omega, look.of ⟨r9, r10⟩⟩, by omega, by rw [hm, r3]; exact H, by omega, by omega, by omega, by omega, by omega, by omega, by omega,
      by rw [r4, h2, Nat.add_comm s.r11]; exact q, o0, by omega, o2, by omega, by omega⟩
  -- `cases` puts the variant into this type. A `fun` below would have to find it by itself.
  have go : ∀ {Q : Prop} (t : St), (Hit v f W src N B d t e last o → Q) → Hit v f W src N B d t e last o → Q := fun _ g h => g h
  cases v <;> cases a <;> (try dsimp only [Mid.V.w] at *) <;>
  · uc; xs; xj c
    · exact copy _ (F _ (by same) rfl (by om) (by om)) rfl
    xs; xj c1
    · exact copy _ (F _ (by same) rfl (by om) (by om)) rfl
    xs
    refine .jmp ?_
    refine go _ (fun G => Phrase.call e6 E _ G.dst hk (x := s.r8) (by rn) rfl (by omega) (by rn) (fun u hu hm => copy u (G.to (hu.sub (by decide)) hm) (hu.mem (r := .r8) (by decide)))
      fun u hu hm h => Cost.call e7 u fun w hw hm' hn => ?_) (F _ (by same) rfl (by om) (by om))
    have e1 : w.r8 = s.r8 := (hw.mem (r := .r8) (by decide)).trans (hu.mem (r := .r8) (by decide))
    exact cost_ok (z := false) E h64 hf k copy w ((G.to (hu.sub (by decide)) hm).to (hw.sub (by decide)) hm') (h.to e1 hn (hw.mem (r := .r12) (by decide))) (by omega)

/-- A match at `dx`, extended backwards; it is known up to `X`. -/
theorem ext_end (E : Env W src v.w N) (h64 : Fits v W src) (hf : W.bks = books K f) (gv : Given v W K N) (k : ∀ f, Next p v a W src K N d f) (s : St) (R : Reg v f W src s last)
    (f2 : s.f2 = e) (H : Blk W src v.w N s.m B s.cx e last) {X : Nat} (hB : B ≤ X) (hd : d < X) (he : e ≤ s.dx) (hX : s.dx + 4 ≤ X ∧ X ≤ src.length)
    (h17 : s.dx + 17 ≤ src.length) (si : s.get (cand v) + o = s.dx) (o0 : 0 < o) (o2 : o < 2162688) (q : Rpt src s.dx o (X - s.dx))
    (g7 : s.g 7 < W64) (g8 : B ≤ s.g 8 + 4 ∧ d ≤ s.g 8 ∧ last ≤ s.g 8) (cx : s.cx ≤ s.f0 + 9) : Runs p v a W src K .match_extend_back_end s := by
  obtain ⟨ax, bx, f0, f1, f3, look⟩ := R
  have hc := cap_add E.big
  have := E.big
  facts E, H
  have h64' := h64
  cases v <;> cases a <;> (try dsimp only [Mid.V.w, Mid.V.top, Fits, cand, St.get] at *) <;>
  · uc; xs; xj c
    · uc; xs
      refine .jmp (MatchLen.call e5 E (s.dx + 4) (s.dx - o + 4) o (src.length - (s.dx + 4)) _ (by exact H) (by rn) (by rn) (by rn) (by omega) (by omega)
        fun u hu hm q' hq mx sl => ?_)
      dsimp only [St.get, rens] at q' hq mx
      have m4 := mx (X - (s.dx + 4)) (by omega) ((q.to (n' := 4 + (X - (s.dx + 4))) rfl rfl (by omega)).tail rfl)
      have q := (q.first 4 (by omega)).app q'
      dsimp only at hm
      rw [← hm] at H
      have g0 : u.g 0 = s.g 0 := sl 0
      have g1 : u.g 1 = s.g 1 := sl 1
      have g5 : u.g 5 = o := (sl 5).trans (by first | (simp only [St.get, rens, ↓reduceIte]; omega) | (dsimp only [St.get, rens]; simp only [↓reduceIte]; omega))
      have g7' : u.g 7 = s.g 7 := sl 7
      have g8' : u.g 8 = s.g 8 := sl 8
      have hu := hu.sub (l := [.ax, .bx, .cx, .dx, .r8, .f0, .f1, .f2, .f3]) (by decide)
      simp only [Same, St.get, and_true] at hu
      exact nolit_end E h64' hf gv k u ⟨by omega, by omega, by omega, by omega, by omega, look.of ⟨g0, g1⟩⟩ (by omega) (e := e) (last := last) (B := B)
        (by rw [show u.cx = s.cx by omega]; exact H) (by omega) (by omega) (by omega) (by omega) (by omega) (by omega)
        (by rw [show u.r8 = s.dx by omega]; exact q) o0 (by omega) o2 g5 (by omega) (by omega) (by omega)
    · xs; exact .ret (.inl rfl)

/-- A match was found: 4 bytes at `dx` are also at the candidate. -/
theorem candidate (E : Env W src v.w N) (h64 : Fits v W src) (hf : W.bks = books K f) (gv : Given v W K N) (k : ∀ f, Next p v a W src K N d f) (s : St) (R : Reg v f W src s last)
    (f2 : s.f2 = e) (H : Blk W src v.w N s.m B s.cx e last) (hB : B ≤ s.dx + 4) (hd : d ≤ s.dx) (he : e ≤ s.dx) (hl : last ≤ s.dx) (h17 : s.dx + 17 ≤ src.length) {c0 : Nat}
    (hs : s.get (cand v) = c0) (lt : c0 < s.dx) (q : Rpt src s.dx (s.dx - c0) 4) (o2 : s.dx < c0 + 2162688) (g7 : s.g 7 < W64) (g8 : s.g 8 = s.dx) (cx : s.cx ≤ s.f0 + 9) :
    Runs p v a W src K .candidate_match s := by
  obtain ⟨ax, bx, f0, f1, f3, look⟩ := R
  facts E, H
  have h64' := h64
  cases v <;> cases a <;> (try dsimp only [Mid.V.w, Mid.V.top, Fits, cand, St.get] at *) <;>
  · uc; xs; xj c
    · exact ext_end E h64' hf gv k _ ⟨ax, bx, f0, f1, f3, look⟩ f2 (X := s.dx + 4) (o := s.dx - c0) (by exact H) (by om) (by om) he (by om) h17 (by dsimp only [cand, St.get]; omega)
        (by om) (by om) (by exact q.to rfl rfl (by om)) g7 (by om) cx
    · refine .jmp (back2 E _ (by exact H) bx rfl (by first | exact f2 | rfl) (o := s.dx - c0) (by dsimp only [cand, St.get]; omega) (by dsimp only [cand, St.get]; omega) (by om) he
        (X := s.dx + 4) (by om) (by exact q.to rfl rfl (by om)) fun t hu hm h1 h2 h3 q' => ?_)
      simp only [Same, St.get, and_true] at hu
      obtain ⟨r1, r2, r3, r4, r5, r6, r7, r8, r9, r10, r11, r12⟩ := hu
      dsimp only at hm h2 r1 r2 r3 r4 r5 r6 r7 r8 r9 r10 r11 r12
      rw [← hm] at H
      exact ext_end E h64' hf gv k t (e := e) (last := last) ⟨by omega, by omega, by omega, by omega, by omega, look.of ⟨r9, r10⟩⟩ (by omega) (X := s.dx + 4) (o := s.dx - c0)
        (by rw [r3]; exact H) (by omega) (by omega) h1 (by omega) (by omega) h3 (by omega) (by omega) q' (by omega) (by omega) (by omega)
end Minlz.Encode.MidBook
