import Minlz.Encode.State
/-! What the main loop of an encoder keeps, for the levels that hold the same things in the same registers. -/
namespace Minlz.Encode
open Minlz.Asm
variable {Lab : Type}

/-- The registers that a main loop keeps, and two slots, of which `L` says what is known: with a dictionary, the first one has the shift for its table. Limits are written as sums, as `omega` has to look at two cases for each difference. `f0` is where the encoder gives up, `cap` bytes into `dst`, and `f1` how far it looks for matches. -/
structure Reg (cap : Nat) (L : Nat → Nat → Prop) (W : World) (src : Bytes) (s : St) (last : Nat) : Prop where
  ax : s.ax = W.tlo
  bx : s.bx = W.slo
  f0 : s.f0 = W.lo + cap
  f1 : s.f1 + 17 = src.length
  f3 : s.f3 = last
  look : L (s.g 0) (s.g 1)
/-- Looking for a match at `dx`, with the bytes from `e` not yet written. The table has entries of `w` bytes, and the block may have
gone `K` bytes past `f0`. -/
structure Srch (cap K w : Nat) (L : Nat → Nat → Prop) (W : World) (src : Bytes) (N : Nat) (s : St) (e last : Nat) : Prop where
  reg : Reg cap L W src s last
  f2 : s.f2 = e
  dst : Blk W src w N s.m s.dx s.cx e last
  le : e ≤ s.dx ∧ last ≤ s.dx ∧ s.dx ≤ src.length + 1
  cx : s.cx ≤ s.f0 + K
/-- Behind a copy: all up to `dx` is written. -/
structure Behind (cap K w : Nat) (L : Nat → Nat → Prop) (W : World) (src : Bytes) (N : Nat) (s : St) (last : Nat) : Prop where
  reg : Reg cap L W src s last
  f2 : s.f2 = s.dx
  dst : Blk W src w N s.m s.dx s.cx s.dx last
  le : last ≤ s.dx ∧ 4 ≤ s.dx
  cx : s.cx ≤ s.f0 + K
/-- The main loop is right from every position behind `d`: where it looks for a match, at `sl`, and right after a copy, at `bl`. -/
structure Next (code : Lab → List (Ln Lab)) (sl bl : Lab) (cap K w : Nat) (L : Nat → Nat → Prop) (Q : St → Prop) (W : World) (src : Bytes) (N d : Nat) : Prop where
  search : ∀ s e last, Srch cap K w L W src N s e last → d < s.dx → Run code W Q (code sl) s
  behind : ∀ s last, Behind cap K w L W src N s last → d < s.dx → Run code W Q (code bl) s
/-- By induction on what is left of the source: each step goes on from a later position, and maybe in another of the states `i`. -/
theorem Next.all {code : Lab → List (Ln Lab)} {sl bl : Lab} {cap K w N : Nat} {src : Bytes} {ι : Type} {L : ι → Nat → Nat → Prop} {Q : St → Prop} {W : ι → World}
    (h1 : ∀ i s e last, Srch cap K w (L i) (W i) src N s e last → (∀ i, Next code sl bl cap K w (L i) Q (W i) src N s.dx) → Run code (W i) Q (code sl) s)
    (h2 : ∀ i s last, Behind cap K w (L i) (W i) src N s last → (∀ i, Next code sl bl cap K w (L i) Q (W i) src N s.dx) → Run code (W i) Q (code bl) s)
    (d : Nat) : ∀ i, Next code sl bl cap K w (L i) Q (W i) src N d := by
  suffices ∀ j d, src.length + 1 ≤ d + j → ∀ i, Next code sl bl cap K w (L i) Q (W i) src N d from this (src.length + 1) d (by omega)
  intro j
  induction j with
  | zero => exact fun d hd i => ⟨fun s e last I h => by have := I.le; omega, fun s last I h => by have := I.dst.le; omega⟩
  | succ j ih => exact fun d hd i => ⟨fun s e last I h => h1 i s e last I (ih _ (by omega)), fun s last I h => h2 i s last I (ih _ (by omega))⟩
/-- For an encoder that is always in the same state. -/
theorem Next.one {code : Lab → List (Ln Lab)} {sl bl : Lab} {cap K w N : Nat} {W : World} {src : Bytes} {L : Nat → Nat → Prop} {Q : St → Prop}
    (h1 : ∀ s e last, Srch cap K w L W src N s e last → Next code sl bl cap K w L Q W src N s.dx → Run code W Q (code sl) s)
    (h2 : ∀ s last, Behind cap K w L W src N s last → Next code sl bl cap K w L Q W src N s.dx → Run code W Q (code bl) s)
    (d : Nat) : Next code sl bl cap K w L Q W src N d :=
  Next.all (ι := Unit) (fun _ s e last I k => h1 s e last I (k ())) (fun _ s last I k => h2 s last I (k ())) d ()
/-- Before the first instruction of the loop: nothing is written, and the tables have only positions before the start, or zeros. -/
theorem Blk.start {W : World} {src : Bytes} {w N : Nat} {m : Nat → Byte} (E : Env W src w N) (hs : ∀ i, i < src.length → m (W.slo + i) = at' src i)
    (ht : ∀ i, i < N → Asm.le m (W.tlo + w * i) w < max W.s0 1) (hr : W.given m) :
    Blk W src w N m (max W.s0 1) W.lo W.s0 W.r0 :=
  ⟨[], .start (by have := E.s0; omega) E.r0.1, by simp, hs, .nil, ht, hr⟩

/-- What the slots of those encoders have. -/
abbrev Shift (W : World) (g _ : Nat) : Prop := Look W 7 8 g
/-- What an encoder that is only for blocks with a dictionary gets besides: where it starts and the offset for a repeat there, and one or two tables of the positions of the
content, of the same length. The others get none. -/
def Tables (W : World) : Nat → Prop
  | 0 => W.args 8 = 0
  | 1 => Lookup W 7 8 ∧ W.args 10 = W.s0 ∧ W.args 11 = W.r0
  | _ => Lookup W 7 8 ∧ Lookup W 10 8 ∧ W.args 13 = W.s0 ∧ W.args 14 = W.r0
/-! ### Literals, where the copy of the routine has the end of the block in `cx` as well -/
section
variable {code : Lab → List (Ln Lab)} {ρ : Ren} {Q : St → Prop} {a : Arch} {W : World} {src : Bytes} {w N B e last : Nat}
theorem Lit.at {v : Lit.Sh} {f : Lit.Lab → Lab} (C : Emb (Lit.code v a) code f ρ .exit) (hc : ρ.to .cx = .cx) (E : Env W src w N) (hw : 0 < w) (n h x : Nat) (hx : v.pad ≤ x) (s : St)
    (H : Blk W src w N s.m B s.cx e last) (hS : s.get (ρ.to (base a)) = W.slo + e) (hn : s.get (ρ.to .si) = n) (h1 : 1 ≤ n)
    (big : (v.big = true ∧ h = 4) ∨ (n < 65566 ∧ h = 3)) (hi : s.cx + h + max n x ≤ W.hi) (hr : e + n ≤ src.length) (hr' : e + x ≤ src.length)
    (k : ∀ u : St, Same ((keep a).map ρ.to) s u → Blk W src w N u.m B u.cx (e + n) last → u.cx ≤ s.cx + n + h → Slots ρ.to s u → Run code W Q (code (f .exit)) u) :
    Run code W Q (code (f .start)) s := by
  have cx : ∀ s : St, s.get (ρ.to .cx) = s.cx := fun s => by rw [hc]
  refine Lit.call C E hw (n := n) h x hx s (cx s) H hS hn h1 big hi hr hr' fun u hu H' cx' sl => ?_
  rw [cx] at H' cx'; exact k u hu H' cx' sl
theorem LitEnd.at {v : LitEnd.Sh} {f : LitEnd.Lab → Lab} (C : Emb (LitEnd.code v a) code f ρ .exit) (hc : ρ.to .cx = .cx) (E : Env W src w N) (hw : 0 < w) (n h : Nat) (s : St)
    (H : Blk W src w N s.m B s.cx e last) (hS : s.get (ρ.to (base a)) = W.slo + e) (hn : s.get (ρ.to (num v)) = n) (h1 : 1 ≤ n)
    (big : (v.big = true ∧ h = 4) ∨ (n < 65566 ∧ h = 3)) (hi : s.cx + h + n ≤ W.hi) (hr : e + n ≤ src.length)
    (k : ∀ u : St, Same (keep.map ρ.to) s u → Blk W src w N u.m B u.cx (e + n) last → u.cx ≤ s.cx + n + h → Slots ρ.to s u → Run code W Q (code (f .exit)) u) :
    Run code W Q (code (f .start)) s := by
  have cx : ∀ s : St, s.get (ρ.to .cx) = s.cx := fun s => by rw [hc]
  refine LitEnd.call C E hw (n := n) h s (cx s) H hS hn h1 big hi hr fun u hu H' cx' sl => ?_
  rw [cx] at H' cx'; exact k u hu H' cx' sl
end
/-- An operand of a copied routine, by the name that the copy has for it. -/
macro "rn" : tactic => `(tactic| ((try dsimp only [rens, Lit.base, LitEnd.base, LitEnd.num, St.get]) <;> first | omega | (simp only [Fin.isValue, Fin.reduceEq, ↓reduceIte] <;> omega)))
/-- What a copied routine keeps, by those names. -/
macro "renamed" "at" h:ident : tactic => `(tactic| simp only [List.map, Same, St.get, rens, Lit.keep, and_true] at $h:ident)
/-- Which header the literals have: 3 bytes are enough, or the routine knows 4. -/
macro "head_fits" : tactic => `(tactic| first | exact .inl ⟨rfl, rfl⟩ | exact .inr ⟨by omega, rfl⟩)

/-! ### What the levels with `Reg` and `Next` do alike -/
/-- The copy of a match, `n` bytes from `o` back, with all before it written; the main loop goes on behind it. -/
theorem Next.copy {code : Lab → List (Ln Lab)} {ρ : Ren} {a : Arch} {W : World} {src : Bytes} {sl bl : Lab} {cap K w N B d e last o n : Nat} {L : Nat → Nat → Prop} {Q : St → Prop} {v : Copy.Sh} {f : Copy.Lab → Lab}
    (k : Next code sl bl cap K w L Q W src N d) (C : Emb (Copy.code v a) code f ρ .exit) (hb : f .exit = bl) (hc : ρ.to .cx = .cx)
    (keep : ∀ s u, Same (Copy.keep.map ρ.to) s u → Same [.ax, .bx, .dx, .f0, .f1, .f2, .f3] s u) (g : ρ.to (.g 0) = .g 0 ∧ ρ.to (.g 1) = .g 1) (E : Env W src w N) (hw : 0 < w) (s : St) (R : Reg cap L W src s o) (f2 : s.f2 = s.dx)
    (H : Blk W src w N s.m B s.cx e last) (hn : s.get (ρ.to .r11) = n) (ho : s.get (ρ.to .si) = o) (n4 : 4 ≤ n) (hi : s.cx + 8 ≤ W.hi) (en : e + n = s.dx) (hl : s.dx ≤ src.length)
    (o0 : 0 < o) (o1 : o ≤ e) (o2 : o < 2162688) (far : v.far = true ∨ o < 65600) (q : Rpt src e o n) (hB : B ≤ s.dx) (hd : d < s.dx) (cx : s.cx + 7 ≤ s.f0 + K) :
    Run code W Q (code (f .start)) s := by
  obtain ⟨ax, bx, f0, f1, f3, look⟩ := R
  have := H.pos
  refine Copy.call C E hw o s (by rw [hc]) H hn ho n4 hi (by omega) o0 o1 o2 far q fun u hu H' cx' sl => ?_
  have hu := keep s u hu
  have g0 := sl 0; have g1 := sl 1; rw [g.1] at g0; rw [g.2] at g1; dsimp only [St.get] at g0 g1
  simp only [Same, St.get, and_true] at hu
  rw [hc] at H' cx'; dsimp only [St.get] at H' cx'
  rw [hb]
  refine k.behind u o ⟨⟨by omega, by omega, by omega, by omega, by omega, by rw [g0, g1]; exact look⟩, by omega, ?_, by omega, by omega⟩ (by omega)
  rw [show e + n = u.dx by omega] at H'
  exact H'.up (by omega)
set_option hygiene false in
/-- The end of the block, where `C` is the copy of `LitEnd`. -/
macro "rest_ok" C:term : tactic => `(tactic|
  (uc; xs; xj c
   · obtain rfl : e = src.length := by omega
     uc; xs
     exact .ret (Blk.fin E H (by omega) (by omega) (by om))
   xs; xj c1
   · refine LitEnd.at $C rfl E (by decide) (src.length - e) _ _ (by exact H) (by rn) (by rn) (by omega) (by head_fits) (by om) (by om) fun u _ H' hu _ => ?_
     dsimp only at H' hu
     rw [show e + (src.length - e) = src.length by omega] at H'
     have := H'.lo
     uc; xs
     exact .ret (Blk.fin E H' (by omega) (by omega) (by om))
   · xs; exact .ret (.inl rfl)))
set_option hygiene false in
/-- A match of `n` bytes at `x` with the candidate `v`, right behind a copy: `q` says so, and `C` is the copy of `MatchLen` for what follows. -/
macro "found_ok" n:num "," x:term "," v:term "," C:term : tactic => `(tactic|
  (xe; xj c3
   · uc; xs
     refine .jmp (MatchLen.call $C E ($x + $n) ($v + $n) ($x - $v) (src.length - ($x + $n)) _ (by exact H) (by rn) (by rn) (by rn) (by omega) (by omega)
       fun u hu hm q' hq _ _ => ?_)
     renamed at hu
     dsimp only [St.get, rens] at q' hq
     have q := q.app q'
     dsimp only at hm
     rw [← hm] at H
     uc; xs
     refine .jmp (copy_ok E h64' k _ ⟨by om, by om, by om, by om, by om, look.of (by om)⟩ rfl (by rn) (e := $x) (last := $x - $v) (last' := last)
       (by dsimp only; rw [show u.cx = s.cx by omega]; exact H) (by om) (by om) (by om) (by om) (by om) (by dsimp only; rw [Nat.add_comm u.r11]; exact q)
       (by omega) (by omega) (by omega) (by om))
   · xs; exact .ret (.inl rfl)))
set_option hygiene false in
/-- Right behind a copy the table gave the candidate `v` for `dx`. A compare, from which `q` makes a repeat, looks at `n` bytes, and `C` is the copy
of `MatchLen` for what follows. -/
macro "behind_ok" n:num "," q:tactic "," C:term : tactic => `(tactic|
  (xe; xj c2
   · exact k.search _ _ last ⟨⟨by om, by om, by om, by om, by om, look.of (by om)⟩, by om, H.up (by om), ⟨by om, by om, by om⟩, by om⟩ (by om)
   have q : Rpt src s.dx (s.dx - v) $n := by $q:tactic
   found_ok $n, s.dx, v, $C))

/-- A match less its first bytes. -/
theorem Rpt.tail {src : Bytes} {x y off n k : Nat} (h : Rpt src x off (k + n)) (hy : y = x + k) : Rpt src y off n := by
  subst hy; intro i hi; rw [Nat.add_assoc]; exact h (k + i) (by omega)
set_option hygiene false in
/-- One instruction, or a choice between two registers, which leaves `hv` about its result. -/
macro "xc1" : tactic => `(tactic|
  first
  | (refine Run.sel rfl ?_; intro v hv; dsimp only [St.set, St.get]
     simp only [Bool.not_eq_true', Bool.not_eq_false', decide_eq_true_eq, decide_eq_false_iff_not, Sz.opd, St.get] at hv)
  | xe1)
macro "xc" : tactic => `(tactic| repeat xc1)
set_option hygiene false in
/-- One instruction before the loop of such an encoder, which computes the shift for the table. `hz` is what `clz_log2` says. -/
macro "xg1" : tactic => `(tactic| (xc1; try simp only [hz, ↓reduceIte]; nw))

/-- The facts about `Env` and the block, for omega. -/
macro "facts" E:term "," H:term : tactic => `(tactic|
  (have := Env.len $E; have := Env.dst $E; have := Env.small $E; have := Env.s0 $E; have ⟨_, _, _⟩ := Env.top $E; have := Blk.lo $H; have := Blk.le $H; have := Blk.pos $H; have := Blk.s0 $H))
/-- `Rpt` from a compare `h` that found the same bytes, on either side. -/
macro "same_bytes" h:term : tactic => `(tactic| first | exact Rpt.of $h (by om) (by om) | exact Rpt.of (Eq.symm $h) (by om) (by om))
/-! ### Candidates -/
set_option hygiene false in
/-- What `hv` says of the clamped candidate `v` for `p`, without its "or", as `omega` has twice as many cases with each: that it is the old one, if that is
known to be near enough, or else its bounds. -/
macro "clamped" p:term : tactic => `(tactic| try
  (first
   | have v_eq := Or.elim hv (fun h => h.1) (fun h => by omega)
   | (have v_lo : $p ≤ v + 2162685 := by omega
      first | have v_hi : v < $p := by omega | have v_hi : v < $p + 1 := by omega | have v_hi : v < $p + 2 := by omega)
   clear hv))
/-- What was loaded of the table for `dx` and `dx + 1`, and the entry for `dx + 2`. Where offsets are limited, `r8` is the limit. -/
def Cands (far : Bool) (N : Nat) (s : St) : Prop := match far with
  | true => s.si < s.dx ∧ s.r9 ≤ s.dx ∧ s.r11 < N ∧ Back 2162685 s.dx s.r8
  | false => s.si < s.dx ∧ s.r8 ≤ s.dx ∧ s.r10 < N
set_option hygiene false in
macro "xl" : tactic => `(tactic| repeat first
  | (refine Run.clamp 2162685 s.dx (by decide) ?_ ?_ ?_ ?_; od; od; (dsimp only [St.get]; assumption); intro v z c l hv; ds; (try dsimp only [St.get] at hv); clamped s.dx)
  | xe1)
/-- What a register is, where that may be so by definition. -/
macro "sd" : tactic => `(tactic| first | rfl | od)
set_option hygiene false in
/-- One instruction of a lookup in the table of a dictionary, of which `hK`, `hT` and `hR` say what `Look` does, and in which all is below `M`. -/
macro "xd1" M:term : tactic => `(tactic| first
  | (refine Run.dhash hK ?_ ?_ ?_; sd; od; intro v hv; ds)
  | (refine Run.dld (M := $M) H hT hR ?_ ?_ ?_ ?_; omega; sd; od; intro v hv; ds)
  | xe1)
macro "xd" M:term : tactic => `(tactic| repeat xd1 $M)
theorem Rpt.low {src : Bytes} {x y X off n : Nat} (h : le (at' src) x n % W32 = le (at' src) y 4) (hn : 4 ≤ n) (hx : x = X) (hy : y + off = X) : Rpt src X off 4 :=
  Rpt.lo (by rw [le_mod4]; exact h) hn hx hy
/-- `Rpt` from a compare `h` of the low 4 bytes of what was loaded, as `l` says, on either side. -/
macro "low_bytes" l:term "," h:ident : tactic => `(tactic|
  (try rw [$l:term] at $h:ident
   try simp only [le_div16, le_div8, le_div7] at $h:ident
   first | exact Rpt.low $h (by decide) (by om) (by om) | exact Rpt.low (Eq.symm $h) (by decide) (by om) (by om)))
/-- Two loads whose low 4 bytes are the same. -/
theorem Rpt.both {src : Bytes} {x y X off n n' : Nat} (h : le (at' src) x n % W32 = le (at' src) y n' % W32) (hn : 4 ≤ n) (hn' : 4 ≤ n') (hx : x = X) (hy : y + off = X) :
    Rpt src X off 4 := by
  refine Rpt.of ?_ hx hy
  rw [show W32 = 256 ^ 4 from rfl, le_split hn, le_split hn'] at h; exact h
/-- The same for any of the compares that an encoder has: of 4 bytes, of the low 4 of 8, or of 8. -/
macro "four_bytes" l:term "," h:ident : tactic => `(tactic|
  first
  | (low_bytes $l, $h)
  | (try rw [$l:term] at $h:ident
     try simp only [le_div16, le_div8, le_div7] at $h:ident
     first
     | exact Rpt.both $h (by decide) (by decide) (by om) (by om)
     | exact Rpt.both (Eq.symm $h) (by decide) (by decide) (by om) (by om)
     | exact Rpt.first (n := 8) (Rpt.of $h (by om) (by om)) 4 (by decide)
     | exact Rpt.first (n := 8) (Rpt.of (Eq.symm $h) (by om) (by om)) 4 (by decide)))
/-- What a test of `x ^^^ y` with this mask says: bytes 1 to 4 are the same. -/
theorem mask_eq {x y : Nat} (h : 1099511627520 &&& (x ^^^ y) = 0) : x / 256 % W32 = y / 256 % W32 := by
  rw [show W32 = 2 ^ 32 from rfl, show 256 = 2 ^ 8 from rfl]
  apply Nat.eq_of_testBit_eq
  intro i
  rw [Nat.testBit_mod_two_pow, Nat.testBit_mod_two_pow, Nat.testBit_div_two_pow, Nat.testBit_div_two_pow]
  by_cases c : i < 32
  · have b := congrArg (Nat.testBit · (i + 8)) h
    rw [Nat.testBit_and, Nat.testBit_xor, Nat.zero_testBit, show 1099511627520 = 2 ^ 8 * (2 ^ 32 - 1) from rfl, Nat.testBit_two_pow_mul,
      Nat.testBit_two_pow_sub_one, show i + 8 - 8 = i by omega] at b
    simp only [c, decide_true, ge_iff_le, Nat.le_add_left, Bool.true_and, Bool.and_true] at b ⊢
    revert b
    cases x.testBit (i + 8) <;> cases y.testBit (i + 8) <;> simp
  · simp [c]

/-! ### Tables that are addressed in other ways -/
section
variable {code : Lab → List (Ln Lab)} {Q : St → Prop} {c : List (Ln Lab)} {s : St} {W : World} {src : Bytes} {w N B D e last : Nat}
theorem _root_.Minlz.Asm.Run.tldx {d : R} {a : Adr} (E : Env W src w N) (H : Blk W src w N s.m B D e last) (hw : 0 < w) (hx : (s.ea a - W.tlo) / w < N)
    (ha : s.ea a = W.tlo + w * ((s.ea a - W.tlo) / w)) (g : ∀ v, v < B → Run code W Q c (s.set d v)) : Run code W Q (.i (.ld w d a) :: c) s :=
  .tld _ E H hx ha hw g
theorem _root_.Minlz.Asm.Run.tstx {n : R} {a : Adr} (E : Env W src w N) (H : Blk W src w N s.m B D e last) (hw : 0 < w) (hb : D ≤ W.hi) (hx : (s.ea a - W.tlo) / w < N)
    (ha : s.ea a = W.tlo + w * ((s.ea a - W.tlo) / w)) (g : ∀ m, Blk W src w N m (max B (s.get n + 1)) D e last → Run code W Q c { s with m := m }) :
    Run code W Q (.i (.st w a n) :: c) s :=
  .tst _ _ E H hx ha hw hb (by omega) (by omega) g
end
set_option hygiene false in
/-- One instruction of an encoder with two tables, the second behind the first. `hN0` and `hN1` are their sizes, and `p` is the position
from which offsets are limited. -/
macro "xt1" p:term : tactic => `(tactic|
  first
  | (refine Run.mul_any ?_; intro v hv; ds)
  | (refine Run.hash hN0 ?_ ?_; od; intro v hv; ds)
  | (refine Run.hash hN1 ?_ ?_; od; intro v hv; ds)
  | (refine Run.skip ?_; intro v hv; ds; try dsimp only [St.get] at hv)
  | (refine Run.clamp 2162685 $p (by decide) ?_ ?_ ?_ ?_; od; od; (dsimp only [St.get]; assumption); intro v z c l hv; ds; (try dsimp only [St.get] at hv); clamped $p)
  | (refine Run.lea_back (K := 2162685) ?_ ?_; (dsimp only [St.get]; omega); intro l hl; dsimp only [St.get, Back] at hl; dsimp only [St.set, St.get])
  | (refine Run.sub_back (K := 2162685) ?_ ?_; (dsimp only [St.get]; omega); intro l hl; dsimp only [St.get, Back] at hl; dsimp only [St.set, St.get, St.fl])
  | (refine Run.tldx E H (by decide) ?_ ?_ ?_; od; od; intro v hv; ds)
  | (refine Run.tstx E H (by decide) ?_ ?_ ?_ ?_; od; od; od; intro m H; ds; try dsimp only [St.get] at H)
  | (refine Run.scmp E H ?_ ?_ ?_; od; od; ds)
  | (refine Run.sld E H ?_ ?_ ?_; od; od; ds)
  | (refine Run.sldlo E H ?_ ?_ ?_; od; od; ds)
  | x1)
macro "xt" p:term : tactic => `(tactic| repeat xt1 $p)

set_option hygiene false in
/-- The same with a lookup in a table of a dictionary, as in `xd`. -/
macro "xk" M:term : tactic => `(tactic| repeat first
  | (refine Run.dhash hK ?_ ?_ ?_; sd; od; intro v hv; ds)
  | (refine Run.dld (M := $M) H hT hR ?_ ?_ ?_ ?_; omega; sd; od; intro v hv; ds)
  | xt1 $M)

/-! ### Backwards, byte by byte -/
theorem byte_eq' {src : Bytes} {x y X Y d d' : Nat} (h : lower 1 d (Asm.le (at' src) x 1) % 256 = lower 1 d' (Asm.le (at' src) y 1) % 256) (hx : x = X) (hy : y = Y) :
    at' src X = at' src Y := by subst hx hy; exact byte_eq h
set_option hygiene false in
/-- The loop that extends a match at the position `p` backwards, as in `ih`; `k` is about where it ends. -/
macro "ext_back" p:term : tactic => `(tactic|
  (uc; xe; xj c
   · exact k _ (by same) rfl (by om) (by om) (by om) q
   xe; xj c1
   · exact k _ (by same) rfl (by om) (by om) (by om) q
   have q' := q.back (x' := $p - 1) (by omega) ((byte_eq' c1 (by omega) (by omega)).symm) (by omega)
   xe; xj c2 <;>
   first
   | (first | refine ih _ ?_ _ ?_ ?_ ?_ ?_ ?_ ?_ ?_ ?_ ?_ ?_ rfl | refine .jmp (ih _ ?_ _ ?_ ?_ ?_ ?_ ?_ ?_ ?_ ?_ ?_ ?_ rfl)
      · om
      · exact H
      · om
      · om
      · intro h; first | (cases h; done) | om
      · om
      · om
      · om
      · om
      · exact q'.to rfl rfl (by om)
      · exact fun t h1 h2 h3 h4 h5 h6 => k t (Same.trans (by same) h1) h2 h3 (by (try dsimp only at h4); omega) h5 h6)
   | exact k _ (by same) rfl (by om) (by om) (by om) (by exact q'.to rfl rfl (by om))
   | exact .jmp (k _ (by same) rfl (by om) (by om) (by om) (by exact q'.to rfl rfl (by om)))))
end Minlz.Encode
