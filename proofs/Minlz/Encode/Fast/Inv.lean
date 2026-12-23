import Minlz.Encode.State
import Minlz.Encode.Fast.Code
/-! `encodeFastBlockAsm64K` to `encodeFastBlockAsm1K`, for up to 64 KB at the fastest level: what the main loop keeps, the end of the block, and repeats. -/
namespace Minlz.Encode.Fast
open Minlz.Asm
open Minlz.Decode (Bytes)
set_option maxHeartbeats 2000000
variable {p : Par} {a : Arch} {W : World} {src : Bytes} {N B d e last : Nat}

theorem e0 : Emb (Lit.code a) (code p a) c0.to (c0.ren a) .exit := by cases a <;> emb
theorem e1 : Emb (MatchLen.code a) (code p a) c1.to (c1.ren a) .exit := by cases a <;> emb
theorem e2 : Emb (Rep.code a) (code p a) c2.to (c2.ren a) .exit := by cases a <;> emb
theorem e3 : Emb (MatchLen.code a) (code p a) c3.to (c3.ren a) .exit := by cases a <;> emb
theorem e4 : Emb (Lit.code a) (code p a) c4.to (c4.ren a) .exit := by cases a <;> emb
theorem e5 : Emb (Copy12.code a) (code p a) c5.to (c5.ren a) .exit := by cases a <;> emb
theorem e6 : Emb (MatchLen.code a) (code p a) c6.to (c6.ren a) .exit := by cases a <;> emb
theorem e7 : Emb (LitEnd.code a) (code p a) c7.to (c7.ren a) .exit := by cases a <;> emb

/-- The registers that the main loop keeps. `f0` is where the encoder gives up, and `f1` how far it looks for matches. -/
structure Reg (W : World) (src : Bytes) (s : St) (last : Nat) : Prop where
  ax : s.ax = W.tlo
  bx : s.bx = W.slo
  f0 : s.f0 = W.lo + (src.length - 17 - src.length / 8)
  f1 : s.f1 = src.length - 17
  f3 : s.f3 = last
/-- Looking for a match at `dx`, with the bytes from `e` not yet written. -/
structure Srch (W : World) (src : Bytes) (N : Nat) (s : St) (e last : Nat) : Prop where
  reg : Reg W src s last
  f2 : s.f2 = e
  blk : Blk W src 2 N s.m s.dx s.cx e last
  le : e ≤ s.dx ∧ last ≤ s.dx ∧ s.dx ≤ src.length + 1
  cx : s.cx ≤ s.f0 + 7
/-- Behind a copy: all up to `dx` is written. -/
structure Behind (W : World) (src : Bytes) (N : Nat) (s : St) (last : Nat) : Prop where
  reg : Reg W src s last
  f2 : s.f2 = s.dx
  blk : Blk W src 2 N s.m s.dx s.cx s.dx last
  le : last ≤ s.dx ∧ 8 ≤ s.dx
  cx : s.cx ≤ s.f0 + 7
abbrev Runs (p : Par) (a : Arch) (W : World) (src : Bytes) (l : Lab) (s : St) : Prop := Run (code p a) W (Fin W src) (code p a l) s
/-- The main loop is right from every position behind `d`. -/
structure Next (p : Par) (a : Arch) (W : World) (src : Bytes) (N d : Nat) : Prop where
  search : ∀ s e last, Srch W src N s e last → d < s.dx → Runs p a W src .search_loop s
  behind : ∀ s last, Behind W src N s last → d < s.dx → Runs p a W src .match_nolit_emitcopy_end s

/-- An operand of a copied routine, by the name that the copy has for it. -/
macro "rn" : tactic => `(tactic| ((try dsimp only [c0.ren, c1.ren, c2.ren, c3.ren, c4.ren, c5.ren, c6.ren, c7.ren, Lit.base, LitEnd.base, Copy12.off, St.get]); omega))
/-- `Rpt` from a compare `h` that found the same bytes, on either side. -/
macro "same_bytes" h:term : tactic => `(tactic| first | exact Rpt.of $h (by om) (by om) | exact Rpt.of (Eq.symm $h) (by om) (by om))
/-- The facts about `Env` and the block, for omega. -/
macro "facts" E:term "," H:term : tactic => `(tactic|
  (have := Env.len $E; have := Env.dst $E; have := Env.small $E; have ⟨_, _, _⟩ := Env.top $E; have := Blk.lo $H; have := Blk.le $H; have := Blk.pos $H))

theorem remainder (E : Env W src 2 N) (h33 : 32 < src.length) (h64 : src.length ≤ 65536) (s : St) (R : Reg W src s last) (f2 : s.f2 = e)
    (H : Blk W src 2 N s.m B s.cx e last) (cx : s.cx ≤ s.f0 + 7) : Runs p a W src .emit_remainder s := by
  obtain ⟨ax, bx, f0, f1, f3⟩ := R
  facts E, H
  cases a <;>
  · uc; xs; xj c
    · obtain rfl : e = src.length := by omega
      uc; xs
      exact .ret (Blk.fin H (by omega) (by omega) (by om))
    xs; xj c1
    · refine LitEnd.call e7 E (by decide) (n := src.length - e) (e := e) (last := last) _ rfl (by exact H) (by rn) (by rn) (by om) (by om) (by om) (by om)
        fun u _ H' hu => ?_
      dsimp only at H' hu
      rw [show e + (src.length - e) = src.length by omega] at H'
      have := H'.lo
      uc; xs
      exact .ret (Blk.fin H' (by omega) (by omega) (by om))
    · xs; exact .ret (.inl rfl)

/-- A repeat was found one byte ahead, the literals before it are written, and it goes on for at least 4 bytes. -/
theorem repeat_ext (E : Env W src 2 N) (k : Next p a W src N d) (s : St) (R : Reg W src s last)
    (H : Blk W src 2 N s.m B s.cx (s.dx + 1) last) (hB : B ≤ s.dx + 2) (hd : d ≤ s.dx) (di : s.di = s.dx + 1) (hl : last ≤ s.dx)
    (h5 : s.dx + 5 ≤ src.length) (q : Rpt src (s.dx + 1) last 4) (cx : s.cx < s.f0) : Runs p a W src .repeat_emit_lits_end s := by
  obtain ⟨ax, bx, f0, f1, f3⟩ := R
  facts E, H
  cases a <;>
  · uc; xs
    refine .jmp (MatchLen.call e1 E (s.dx + 5) (s.dx + 5 - last) last (src.length - (s.dx + 5)) _ (by exact H) (by rn) (by rn) (by rn) (by omega) (by omega)
      fun u hu hm q' hq => ?_)
    simp only [List.map, Same, St.get, c1.ren, and_true] at hu
    dsimp only [St.get, c1.ren] at q' hq
    rw [show s.dx + 5 = s.dx + 1 + 4 by omega] at q'
    have q := q.app q'
    dsimp only at hm
    rw [← hm] at H
    uc; xs
    refine .jmp (Rep.call e2 E (by decide) (n := 4 + u.r11) (e := s.dx + 1) (last := last) _ rfl (by dsimp only; rw [show u.cx = s.cx by omega]; exact H) (by rn) (by om) (by om) (by om)
      (by om) q fun v hv H' cx' => ?_)
    simp only [List.map, Same, St.get, c2.ren, and_true] at hv
    dsimp only at H' cx'
    uc; xs
    refine .jmp (k.search _ _ last ⟨⟨by om, by om, by om, by om, by om⟩, rfl, ?_, ⟨by om, by om, by om⟩, by om⟩ (by om))
    dsimp only
    rw [show s.dx + 1 + (4 + u.r11) = v.dx by omega] at H'
    exact H'.up (by omega)
end Minlz.Encode.Fast
