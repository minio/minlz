import Minlz.Encode.MidBook.Take
import Minlz.Encode.Keep
import Minlz.Encode.Mid.WithLits
/-! The middle level with a phrase book: what is written for a repeat and for a match. -/
namespace Minlz.Encode.MidBook
open Minlz.Asm
open Mid (Fits cap cap_add)
set_option Elab.async false
set_option maxHeartbeats 4000000
variable {p : Par} {v : V} {a : Arch} {W : World} {src : Bytes} {N B d e last : Nat} {K : Nat → List Byte} {f : Bool}

/-- The main loop, for a block in the state that it is in. -/
abbrev Own (p : Par) (v : V) (a : Arch) (W : World) (src : Bytes) (K : Nat → List Byte) (N d : Nat) (f : Bool) : Prop :=
  Encode.Next (code p v a) .search_loop .match_nolit_emitcopy_end (cap W src) 9 v.w (Slot W (v = .b) f) (Out W src K) W src N d

/-! ### Repeats -/
/-- How many bytes more a repeat has. -/
@[reducible] def more : V → R | .b => .r10 | _ => .r11
/-- A repeat of `n` bytes from `e` on, all before it written. -/
theorem repeat_end (E : Env W src v.w N) (k : Own p v a W src K N d f) (s : St) (R : Reg v f W src s last) {j n : Nat} (hj : s.get (more v) = j) (he : s.get (pos v) = e)
    (H : Blk W src v.w N s.m B s.cx e last) (hn : e + n = s.dx + j) (n1 : 1 ≤ n) (hB : B ≤ s.dx + j) (hd : d < s.dx + j) (hl : last ≤ e) (hr : s.dx + j ≤ src.length)
    (q : Rpt src e last n) (cx : s.cx ≤ s.f0 + 4) : Runs p v a W src K .repeat_extend_forward_end s := by
  have hc := cap_add E.big
  have := E.big
  have fin : ∀ t : St, Reg v f W src t last → Blk W src v.w N t.m B t.cx t.dx last → t.dx = s.dx + j → t.cx ≤ t.f0 + 9 → Runs p v a W src K .repeat_end_emit t := by
    intro t ⟨ax, bx, f0, f1, f3, look⟩ H h1 h2
    cases v <;> cases a <;>
    · uc; xs
      exact .jmp (k.search _ _ last ⟨⟨ax, bx, f0, f1, f3, look⟩, rfl, H.up (by om), ⟨Nat.le_refl _, by om, by om⟩, h2⟩ (by om))
  obtain ⟨ax, bx, f0, f1, f3, look⟩ := R
  facts E, H
  cases v <;> cases a <;> (try dsimp only [Mid.V.w, Mid.V.top, more, pos, St.get] at *) <;>
  · uc; xs; xj c
    · refine Rep.call e2 E (by decide) (D := s.cx) (n := n) (e := e) (last := last) (B := B) _ rfl (by exact H) (.inr (by omega)) (by rn) (by omega) (by om) (by omega) hl q
        fun u hu H' cx' sl => ?_
      renamed at hu
      dsimp only [St.get, rens] at H' cx'
      have g0 : u.g 0 = s.g 0 := sl 0
      have g1 : u.g 1 = s.g 1 := sl 1
      have dx : u.dx = s.dx + j := by omega
      refine fin u ⟨by omega, by omega, by omega, by omega, by omega, look.of ⟨g0, g1⟩⟩ ?_ dx (by omega)
      rw [dx, ← hn]; exact H'
    · xs; rw [or_num (c := n - 23) 3 (by omega) (by omega)]
      refine .jmp (fin _ ⟨ax, bx, f0, f1, f3, look⟩ ?_ (by om) (by om))
      refine H.two E (by decide) (n := n) ⟨by omega, by omega⟩ (by omega) hl q ⟨?_, by same_mem⟩ rfl (by om)
      rw [repB_1 (by omega), repB_1 (by omega)]; dsimp only; refine Has.app ?_ ?_ <;> has

/-- A repeat from `e` on, for at least the 5 bytes less one to `dx + 5`; the literals before it are written. -/
theorem repeat_ext (E : Env W src v.w N) (h64 : Fits v W src) (k : Own p v a W src K N d f) (s : St) (R : Reg v f W src s last) (he : s.get (pos v) = e)
    (H : Blk W src v.w N s.m B s.cx e last) (hB : B ≤ s.dx + 2) (hd : d ≤ s.dx) (hl : last ≤ e) (di : e ≤ s.dx + 1)
    (h5 : s.dx + 5 ≤ src.length) (q : Rpt src e last (s.dx + 5 - e)) (cx : s.cx ≤ s.f0 + 4) : Runs p v a W src K .repeat_emit_lits_end s := by
  obtain ⟨ax, bx, f0, f1, f3, look⟩ := R
  have hc := cap_add E.big
  have := E.big
  facts E, H
  cases v <;> cases a <;> (try dsimp only [Mid.V.w, Mid.V.top, Fits, pos, St.get] at *) <;>
  · uc; xs
    refine .jmp (MatchLen.call e1 E (s.dx + 5) (s.dx + 5 - last) last (src.length - (s.dx + 5)) _ (by exact H) (by rn) (by rn) (by rn) (by omega) (by omega)
      fun u hu hm q' hq _ sl => ?_)
    renamed at hu
    dsimp only [St.get, rens] at q' hq
    have g0 : u.g 0 = s.g 0 := sl 0
    have g1 : u.g 1 = s.g 1 := sl 1
    have q := q.app (q'.to (by omega) rfl (Nat.le_refl _))
    dsimp only at hm
    rw [← hm] at H
    exact repeat_end E k u (last := last) (B := B) ⟨by omega, by omega, by omega, by omega, by omega, look.of ⟨g0, g1⟩⟩ rfl (e := e) (by dsimp only [pos, St.get]; omega)
      (by rw [show u.cx = s.cx by omega]; exact H) (by dsimp only [more, St.get]; omega) (by omega) (by dsimp only [more, St.get]; omega) (by dsimp only [more, St.get]; omega)
      hl (by dsimp only [more, St.get]; omega) q (by omega)

/-- A repeat, extended backwards to `x`: its literals are written, then the repeat. -/
theorem repeat_back (E : Env W src v.w N) (h64 : Fits v W src) (k : Own p v a W src K N d f) (s : St) (R : Reg v f W src s last) (f2 : s.f2 = e) {x : Nat}
    (hx : s.get (pos v) = x) (H : Blk W src v.w N s.m B s.cx e last) (hB : B ≤ s.dx + 2) (hd : d ≤ s.dx) (h1 : e ≤ x) (h2 : x ≤ s.dx + 1) (h3 : last ≤ x)
    (h17 : s.dx + 17 ≤ src.length) (q : Rpt src x last (s.dx + 5 - x)) (cx : s.cx ≤ s.f0 + 9) : Runs p v a W src K .repeat_extend_back_end s := by
  obtain ⟨ax, bx, f0, f1, f3, look⟩ := R
  have hc := cap_add E.big
  facts E, H
  have h64' := h64
  cases v <;> cases a <;> (try dsimp only [Mid.V.w, Mid.V.top, Fits, pos, St.get] at *) <;>
  · uc; xs; xj c
    · uc; xs; xj c1
      · obtain rfl : x = e := by omega
        exact repeat_ext E h64' k _ ⟨ax, bx, f0, f1, f3, look⟩ hx (by exact H) hB hd h3 h2 (by om) q (by om)
      xs
      refine .jmp (Lit.at e0 rfl E (by decide) (x - e) _ 16 (by decide) _ (by exact H) (by rn) (by rn) (by omega) (by head_fits) (by om) (by omega) (by omega)
        fun u hu H' cx' sl => ?_)
      renamed at hu
      dsimp only at H' cx'
      have g0 : u.g 0 = s.g 0 := sl 0
      have g1 : u.g 1 = s.g 1 := sl 1
      exact repeat_ext E h64' k u (last := last) (B := B) ⟨by omega, by omega, by omega, by omega, by omega, look.of ⟨g0, g1⟩⟩ (e := x) (by dsimp only [pos, St.get]; omega)
        (by rw [show x = e + (x - e) by omega]; exact H') (by omega) (by omega) h3 (by omega) (by omega) (by rw [show u.dx = s.dx by omega]; exact q) (by omega)
    · xs; exact .ret (.inl rfl)

/-! ### Copies -/
/-- The copy, with all before it written: `r11` bytes from `last` back. -/
theorem copy_ok (E : Env W src v.w N) (h64 : Fits v W src) (k : Own p v a W src K N d f) (s : St) (R : Reg v f W src s last) (f2 : s.f2 = s.dx)
    (o : s.si = last) {last' : Nat} (H : Blk W src v.w N s.m B s.cx e last') (hB : B ≤ s.dx) (hd : d < s.dx) (n4 : 4 ≤ s.r11) (hn : e + s.r11 = s.dx)
    (hl : s.dx ≤ src.length) (q : Rpt src e last s.r11) (o0 : 0 < last) (o1 : last ≤ e) (o2 : last < 2162688) (cx : s.cx ≤ s.f0 + 1) : Runs p v a W src K (c10.to .start) s := by
  obtain ⟨ax, bx, f0, f1, f3, look⟩ := R
  have hc := cap_add E.big
  have := E.big
  facts E, H
  exact k.copy (e10 (p := p)) rfl (by cases v <;> cases a <;> rfl) (fun s u h => by cases v <;> cases a <;> renamed at h <;> simp only [Same, St.get, h, and_self]) (by cases v <;> cases a <;> exact ⟨rfl, rfl⟩) E Mid.V.w_pos s ⟨ax, bx, f0, f1, f3, look⟩ f2 H
    (by cases v <;> cases a <;> rfl) (by cases v <;> cases a <;> exact o) (by omega) (by omega) hn hl o0 o1 o2 (by cases v <;> first | exact .inl rfl | (dsimp only [Fits, Mid.V.top] at h64; omega)) q hB hd (by omega)

/-- Literals and then the copy: `r8` literals at `di`, and `r11` bytes that end at `dx`. -/
theorem lits_copy (E : Env W src v.w N) (h64 : Fits v W src) (k : Own p v a W src K N d f) (s : St) (R : Reg v f W src s last) (f2 : s.f2 = s.dx)
    (o : s.si = last) {last' : Nat} (H : Blk W src v.w N s.m B s.cx e last') (hB : B ≤ s.dx) (hd : d < s.dx) (n4 : 4 ≤ s.r11) (k1 : 1 ≤ s.r8)
    (hn : e + s.r8 + s.r11 = s.dx) (hl : s.dx ≤ src.length) (h16 : e + s.r8 + 16 ≤ src.length) (di : s.di = W.slo + e) (q : Rpt src (e + s.r8) last s.r11)
    (o0 : 0 < last) (o1 : last ≤ e + s.r8) (o2 : last < 2162688) (cx : s.cx < s.f0) : Runs p v a W src K .match_emit_lits_copy s := by
  obtain ⟨ax, bx, f0, f1, f3, look⟩ := R
  have hc := cap_add E.big
  have := E.big
  facts E, H
  have h64' := h64
  cases v <;> cases a <;> (try dsimp only [Mid.V.w, Mid.V.top, Fits] at *) <;>
  · uc; xs; xj c
    · refine Lit.at e9 rfl E (by decide) s.r8 _ 16 (by decide) _ (by exact H) (by rn) rfl k1 (by head_fits) (by om) (by omega) (by omega) fun u hu H' cx' sl => ?_
      renamed at hu
      dsimp only at cx'
      have g0 : u.g 0 = s.g 0 := sl 0
      have g1 : u.g 1 = s.g 1 := sl 1
      exact copy_ok E h64' k u ⟨by omega, by omega, by omega, by omega, by omega, look.of ⟨g0, g1⟩⟩ (by omega) (by omega) (e := e + s.r8) (last := last) (last' := last') (B := B)
        H' (by omega) (by omega) (by omega) (by omega) (by omega) (by rw [show u.r11 = s.r11 by omega]; exact q) o0 o1 o2 (by omega)
    · xs; exact .ret (.inl rfl)

/-- What a block that writes a copy together with its `r8` literals starts from: the literals are in `di`, the match has `r11` bytes. -/
structure Fused (v : V) (f : Bool) (W : World) (src : Bytes) (N B d : Nat) (s : St) (e last last' : Nat) : Prop where
  reg : Reg v f W src s last
  f2 : s.f2 = s.dx
  dst : Blk W src v.w N s.m B s.cx e last'
  B : B ≤ s.dx
  d : d < s.dx
  n4 : 4 ≤ s.r11
  k1 : 1 ≤ s.r8 ∧ s.r8 ≤ 3
  n : e + s.r8 + s.r11 = s.dx
  l : s.dx ≤ src.length
  q : Rpt src (e + s.r8) last s.r11
  o1 : last ≤ e + s.r8
  o2 : last < 2162688
  o : s.si = last
  lits : s.di = le (at' src) e 4
  l4 : e + 4 ≤ src.length
  cx : s.cx < s.f0
/-- The listing whose blocks for that another one has too: the smallest encoders have them as a part of others. -/
@[reducible] def twin : V → V | .s => .l | v => v
/-- The same after the operation, for the end of a block of code. -/
theorem Fused.behind {s t : St} {last' : Nat} (E : Env W src v.w N) (F : Fused v f W src N B d s e last last') (k : Own p v a W src K N d f)
    (r : Same [.ax, .bx, .dx, .f0, .f1, .f2, .f3, .g 0, .g 1] s t) (cx : t.cx ≤ s.f0 + 9) (H : Blk W src v.w N t.m B t.cx (e + s.r8 + s.r11) last) :
    Runs p v a W src K .match_nolit_emitcopy_end t := by
  obtain ⟨⟨ax, bx, f0, f1, f3, look⟩, f2, _, hB, hd, n4, _, hn, hl, q, o1, _, _, _, _, _⟩ := F
  simp only [Same, St.get, and_true] at r
  obtain ⟨r1, r2, r3, r4, r5, r6, r7, r8, r9⟩ := r
  rw [hn] at H
  refine k.behind _ last ⟨⟨by omega, by omega, by omega, by omega, by omega, look.of ⟨r8, r9⟩⟩, by omega, ?_, by omega, by omega⟩ (by omega)
  rw [show t.dx = s.dx by omega]
  exact H.up hB

set_option hygiene false in
/-- The literals of an operation whose first bytes are as `e` says. -/
macro "lits_of" : tactic => `(tactic| (dsimp only; rw [lits]; exact Has.lits (by simp only [fuB_1, List.length_append, bytesOf_length]) rfl (by omega) l4))
/-- A copy of up to 11 bytes from up to 65599 back, with literals, and what is left as a repeat. -/
theorem fused2 (E : Env W src v.w N) (k : Own p v a W src K N d f) (s : St) {last' : Nat} (F : Fused v f W src N B d s e last last')
    (near : 64 ≤ last) (far : last < 65600) : Run (code p v a) W (Out W src K) (code p (twin v) a .match_emit_copy2lits) s := by
  have G := F
  obtain ⟨⟨ax, bx, f0, f1, f3, look⟩, f2, H, hB, hd, n4, ⟨k1, k3⟩, hn, hl, q, o1, _, o, lits, l4, cx⟩ := G
  have hc := cap_add E.big
  have := E.big
  facts E, H
  cases v <;> cases a <;> (try dsimp only [Mid.V.w, Mid.V.top, Fits] at *) <;>
  · uc; xc; xj c
    · refine F.behind E k (by same) (by om) ?_
      refine H.fu E (by decide) (n := s.r11) (o := last) k1 (by omega) (by omega) (by omega) (by omega) near o1 far q
        ⟨.app (by rw [fuB_1]; dsimp only; refine Has.app ?_ ?_ <;> has) (by lits_of), by same_mem⟩ (by om)
    have H1 : ∀ m, _ → Blk W src _ N m B (s.cx + 3 + s.r8) (e + s.r8 + 11) last := fun m w =>
      H.fu E (by decide) (n := 11) (o := last) k1 (by omega) (by omega) (by omega) (by omega) near o1 far (q.first 11 (by omega)) (m' := m) w rfl
    have q2 : Rpt src (e + s.r8 + 11) last (s.r11 - 11) := (q.to (n' := 11 + (s.r11 - 11)) rfl rfl (by omega)).tail rfl
    xs; xj c2
    · refine Rep.call e8 E (by decide) (D := s.cx + 3 + s.r8) (n := s.r11 - 11) (e := e + s.r8 + 11) (last := last) (B := B) _ rfl ?_
        (.inr (by omega)) (by rn) (by omega) (by omega) (by omega) (by omega) q2 fun u hu H' cx' sl => ?_
      · refine H1 _ ⟨.app (by rw [fuB_1]; dsimp only; refine Has.app ?_ ?_ <;> has) (by lits_of), by same_mem⟩
      · renamed at hu
        dsimp only [St.get, rens] at H' cx'
        have g0 : u.g 0 = s.g 0 := sl 0
        have g1 : u.g 1 = s.g 1 := sl 1
        rw [show e + s.r8 + 11 + (s.r11 - 11) = e + s.r8 + s.r11 by omega] at H'
        exact F.behind E k (by simp only [Same, St.get, and_true]; and_intros <;> first | exact g0 | exact g1 | omega) (by omega) H'
    · xs; rw [or_num (c := s.r11 - 11 - 23) 3 (by omega) (by omega)]
      have H3 : ∀ m D' e', Wrote W s.m m s.cx _ → Has m (s.cx + 3 + s.r8) (repB 22 ++ repB (s.r11 - 11 - 22)) → D' = s.cx + 3 + s.r8 + 2 → e' = e + s.r8 + 11 + (s.r11 - 11) →
          Blk W src _ N m B D' e' last := fun m D' e' w h h1 h2 =>
        Blk.two E (by decide) (n := s.r11 - 11) (H1 m w) ⟨by omega, by omega⟩ (by omega) (by omega) q2 ⟨h, fun _ _ => rfl⟩ h1 h2
      refine .jmp (F.behind E k (by same) (by om) ?_)
      refine H3 _ _ _ ⟨.app (by rw [fuB_1]; dsimp only; refine Has.app ?_ ?_ <;> has) (by dsimp only; rw [lits]; past; exact Has.lits (by simp only [fuB_1, List.length_append, bytesOf_length]) rfl (by omega) l4), by same_mem⟩ ?_ (by om) (by omega)
      rw [repB_1 (by omega), repB_1 (by omega)]; dsimp only; refine Has.app ?_ ?_ <;> has

/-- Where a copy from 65600 or more back, with literals, begins in the block. -/
@[reducible] def cut : Arch → Nat | .amd64 => 15 | .arm64 => 14
theorem fused3 (E : Env W src v.w N) (k : Own p v a W src K N d f) (s : St) {last' : Nat} (F : Fused v f W src N B d s e last last') (hv : v ≠ .s)
    (far : 65600 ≤ last) : Run (code p v a) W (Out W src K) ((code p (twin v) a .dict_match_copy).drop (cut a)) s := by
  have G := F
  obtain ⟨⟨ax, bx, f0, f1, f3, look⟩, f2, H, hB, hd, n4, ⟨k1, k3⟩, hn, hl, q, o1, o2, o, lits, l4, cx⟩ := G
  have hc := cap_add E.big
  have := E.big
  facts E, H
  cases v <;> (first | exact absurd rfl hv | skip) <;> cases a <;> (try dsimp only [Mid.V.w, Mid.V.top, Fits] at *) <;>
  · uc; xf hg; replace hg := hg.trans o; xj c
    · uc; xs; rw [or_add (by omega) (by omega) (by omega)]; refine .jmp ?_
      with3 (c3B_1 (by omega))
    xs; xj c1
    · uc; xs; refine .jmp ?_
      with3 (c3B_2 (by omega) (by omega))
    xs; xj c2
    · uc; xs; refine .jmp ?_
      with3 (c3B_3 (by omega) (by omega))
    · xs; refine .jmp ?_
      with3 (c3B_4 (by omega))
end Minlz.Encode.MidBook
