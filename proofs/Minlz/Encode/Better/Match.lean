import Minlz.Encode.Better.Index
/-! The better level: what is written for a match. -/
namespace Minlz.Encode.Better
open Minlz.Asm
open Minlz.Decode (Bytes)
set_option maxHeartbeats 8000000
variable {p : Par} {v : V} {a : Arch} {W : World} {src : Bytes} {N N0 N1 B d e last : Nat}

/-- `omega`, for a goal that names registers and limits by variant and architecture. -/
macro "og" : tactic => `(tactic| first | omega | (dsimp only [V.w, V.top, V.head, V.back, V.free, V.pad, lim, stop, nxt, St.get]; first | done | omega))

/-- What the blocks that write a match share. It starts at `bx`, `o` behind what it repeats, and has `4 + r11` bytes; `cx` is 4 bytes into it.
Its literals, `si` of them, start at `r8`. -/
structure Hit (v : V) (a : Arch) (W : World) (src : Bytes) (N B d : Nat) (s : St) (e last o : Nat) : Prop where
  reg : Reg v a W src s o
  dst : Blk W src v.w N s.m B s.ax e last
  tab : B ≤ s.cx + s.r11
  prog : d < s.cx + s.r11
  cx : s.cx = s.bx + 4
  he : e ≤ s.bx
  l : s.cx + s.r11 ≤ src.length
  l1 : s.bx + v.back ≤ src.length
  q : Rpt src s.bx o (4 + s.r11)
  ho : 0 < o ∧ o ≤ s.bx ∧ o < 2162688
  di : s.di = o

/-- The copy, with all before it written. -/
theorem nolits (E : Env W src v.w (N0 + N1)) (h64 : src.length ≤ v.top) (T : Tabs p v N0 N1) (k : Next p v a W src (N0 + N1) d) (s : St) {last o : Nat}
    (F : Hit v a W src (N0 + N1) B d s s.bx last o) (ax : s.ax < s.get (lim a)) : Runs p v a W src .match_emit_nolits s := by
  obtain ⟨⟨dx, li, f1, f3⟩, H, hB, hd, hx, he, hl, l1, q, ⟨o0, o1, o2⟩, di⟩ := F
  have := E.big
  facts E, H
  have h64' := h64
  each <;>
  · uc; xs
    refine .jmp (Copy.call e6 E (by decide) (e := s.bx) (last := last) (n := s.r11 + 4) (D := s.ax) o _ rfl (by exact H) rfl
      (by exact di) (by omega) (by og) (by og) o0 o1 o2 (by first | exact .inl rfl | exact .inr (by omega)) (q.to rfl rfl (by omega))
      fun u hu H' cx' => ?_)
    simp only [List.map, Same, St.get, c6.ren, and_true] at hu
    dsimp only [St.get, c6.ren] at H' cx'
    refine behind E h64' T k u (last := o) ⟨⟨by omega, by og, by og, by omega⟩, by omega, ?_, by omega, by og⟩ (by omega)
    rw [show u.cx = s.bx + (s.r11 + 4) by omega]
    exact H'.up (by omega)

/-- Literals, and then the copy. -/
theorem lits (E : Env W src v.w (N0 + N1)) (h64 : src.length ≤ v.top) (T : Tabs p v N0 N1) (k : Next p v a W src (N0 + N1) d) (s : St) {last o : Nat}
    (F : Hit v a W src (N0 + N1) B d s e last o) (r8 : s.r8 = e) (si : s.si = s.bx - e) (h1 : 1 ≤ s.si) (ax : s.ax + s.si + v.head < s.get (lim a)) :
    Runs p v a W src .match_emit_lits s := by
  obtain ⟨⟨dx, li, f1, f3⟩, H, hB, hd, hx, he, hl, l1, q, ho, di⟩ := F
  have := E.big
  facts E, H
  have h64' := h64
  obtain ⟨y, hy⟩ : ∃ y, y = v.pad := ⟨_, rfl⟩
  each <;>
  · uc; xs
    refine .jmp (Lit.call e5 E (by decide) (n := s.si) (D := s.ax) _ y (by subst hy; decide) _ rfl (by exact H) (by rn) rfl h1 (by head_fits) (by og) (by omega) (by omega)
      fun u hu H' cx' => ?_)
    simp only [List.map, Same, St.get, c5.ren, Lit.keep, and_true] at hu
    dsimp only [St.get, c5.ren] at H' cx'
    refine nolits E h64' T k u (B := B) (last := last) (o := o) ⟨⟨by omega, by og, by og, by omega⟩, ?_, by og, by og, by og, by og, by og, by og,
      q.to (by omega) rfl (by omega), by omega, by omega⟩ (by og)
    rw [show u.bx = e + s.si by omega]; exact H'

set_option hygiene false in
/-- After an operation that took the literals along, in the state `t`. -/
macro "over" t:term : tactic => `(tactic|
  refine behind E h64' T k $t (last := o) ⟨⟨by og, by og, by og, by og⟩, by og, ?_, ⟨by og, by og⟩, by og⟩ (by og))
/-- A copy of up to 11 bytes from up to 65599 back, with literals, and what is left as a repeat: the end of `match_length_ok`. -/
theorem fused2 (E : Env W src v.w (N0 + N1)) (h64 : src.length ≤ v.top) (T : Tabs p v N0 N1) (k : Next p v a W src (N0 + N1) d) (s : St) {last o : Nat}
    (F : Hit v a W src (N0 + N1) B d s e last o) (r8 : s.r8 = e) (si : s.si = s.bx - e) (h1 : 1 ≤ s.si) (h4 : s.si ≤ 4) (near : 64 ≤ o) (far : o < 65600)
    (ax : s.ax + s.si + v.head < s.get (lim a)) : Run (code p v a) W (Fin W src) ((code p .l a .match_length_ok).drop 11) s := by
  obtain ⟨⟨dx, li, f1, f3⟩, H, hB, hd, hx, he, hl, l1, q, ⟨o0, o1, o2⟩, di⟩ := F
  have := E.big
  facts E, H
  have h64' := h64
  have L : le (at' src) (s.dx + s.r8 - W.slo) 4 = le (at' src) e 4 := by congr 1; omega
  replace q : Rpt src (e + s.si) o (4 + s.r11) := q.to (by omega) rfl (Nat.le_refl _)
  each <;>
  · uc; xe1; rw [L]; xc; xj c
    · over _
      rw [show s.cx + s.r11 = e + s.si + (s.r11 + 4) by omega]
      refine (H.fu E (by decide) (n := s.r11 + 4) (o := o) h1 h4 (by omega) (by omega) (by omega) near (by omega) far (q.to rfl rfl (by omega))
        ⟨.app (by rw [fuB_1]; dsimp only; refine Has.app ?_ ?_ <;> has) ?_, by same_mem⟩ (by og)).up (by og)
      dsimp only; exact Has.lits (by simp only [fuB_1, List.length_append, bytesOf_length]) rfl (by omega) (by omega)
    · refine .jmp (Rep.call e4 E (by decide) (D := s.ax + 3 + s.si) (n := s.r11 + 4 - 11) (e := e + s.si + 11) (last := o) (B := B) _ rfl ?_
        (by rn) (by omega) (by omega) (by omega) (by omega) ((q.to (n' := 11 + (s.r11 + 4 - 11)) rfl rfl (by omega)).tail rfl) fun u hu H' cx' => ?_)
      · refine H.fu E (by decide) (n := 11) (o := o) h1 h4 (by omega) (by omega) (by omega) near (by omega) far (q.first 11 (by omega))
          ⟨.app (by rw [fuB_1]; dsimp only; refine Has.app ?_ ?_ <;> has) ?_, by same_mem⟩ (by og)
        dsimp only; exact Has.lits (by simp only [fuB_1, List.length_append, bytesOf_length]) rfl (by omega) (by omega)
      · simp only [List.map, Same, St.get, c4.ren, and_true] at hu
        dsimp only [St.get, c4.ren] at H' cx'
        rw [show e + s.si + 11 + (s.r11 + 4 - 11) = u.cx by omega] at H'
        over u
        exact H'.up (by omega)

set_option hygiene false in
/-- The end of a Copy3 with literals, whose header is as `e` says. `hg` names the difference of its offset and 65536. -/
macro "with3" e:term : tactic => `(tactic|
  (uc; xs; refine .jmp ?_
   over _
   rw [show s.cx + s.r11 = e + s.si + (s.r11 + 4) by omega]
   refine (H.c3 E (by decide) (k := s.si) (n := s.r11 + 4) (o := o) (by omega) (by omega) (by omega) (by omega) (by omega) o2 (q.to rfl rfl (by omega))
     ⟨.app (by rw [← hg, $e:term]; try dsimp only; (repeat' refine Has.app ?_ ?_) <;> has) ?_, by same_mem⟩
     (by rw [← hg, $e:term] <;> simp only [bytesOf_length, List.length_append] <;> om)).up (by og)
   try dsimp only
   exact Has.lits (by rw [← hg, $e:term] <;> simp only [bytesOf_length, List.length_append]) rfl (by omega) (by omega)))
/-- A copy from 65600 or more back, with up to 3 literals. -/
theorem fused3 (E : Env W src v.w (N0 + N1)) (h64 : src.length ≤ v.top) (T : Tabs p v N0 N1) (k : Next p v a W src (N0 + N1) d) (hv : v ≠ .s) (s : St) {last o : Nat}
    (F : Hit v a W src (N0 + N1) B d s e last o) (f2 : s.f2 = e) (r8 : s.r8 = e) (si : s.si = s.bx - e) (h1 : 1 ≤ s.si) (far : 65600 ≤ o)
    (ax : s.ax + s.si + v.head < s.get (lim a)) : Runs p v a W src .match_emit_copy3 s := by
  have F' := F
  obtain ⟨⟨dx, li, f1, f3⟩, H, hB, hd, hx, he, hl, l1, q, ⟨o0, o1, o2⟩, di⟩ := F
  have := E.big
  facts E, H
  have h64' := h64
  have L : le (at' src) (s.dx + s.f2 - W.slo) 4 = le (at' src) e 4 := by congr 1; omega
  replace q : Rpt src (e + s.si) o (4 + s.r11) := q.to (by omega) rfl (Nat.le_refl _)
  cases v <;> (first | exact absurd rfl hv | skip) <;> cases a <;> (try dsimp only [V.w, V.top, V.head, V.back, V.free, V.pad, lim, stop, nxt, St.get] at *) <;>
  · uc; xs; xj c0
    · exact lits E h64' T k _ (e := e) (last := last) (o := o) ⟨⟨by og, by og, by og, by og⟩, by exact H, by og, by og, by og, by og, by og, by og, F'.q, by og, by og⟩ (by og) (by og) (by og) (by og)
    xe1; xe1; rw [L]
    xf hg; replace hg := hg.trans di; xj c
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
end Minlz.Encode.Better
