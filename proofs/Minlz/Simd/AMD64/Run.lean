import Minlz.Simd.Run
import Minlz.Simd.AMD64.Whole
/-! The AVX2 loops that find out themselves whether there is room: all that comes before the operations. -/
namespace Minlz.Simd.AMD64
open Minlz.Asm Minlz.Simd.Run
set_option maxHeartbeats 1000000
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {L : Lens} {C n k0 K : Nat} {m0 m1 : Nat → Byte} {f d e : Bool} {p : Pos}

theorem Tabs.cut (E : Run.Env W m0 A L C n k0) (h : Cut C m0 m1) (T : Tabs W m0) : Tabs W m1 :=
  ⟨T.off, T.top, fun s a b => (le_congr fun j hj => E.byte h (T.off s (by omega)) hj).trans (T.offv s a b), T.pat,
    fun r j a b => by rw [E.byte h (T.pat r a) b]; exact T.patv r j a b⟩

/-- What the registers have from the entry on: where the record and the tokens are, and the start. -/
structure Fx (A : Adrs) (C k0 : Nat) (s : St) : Prop where
  ax : s.ax = C
  dx : s.dx = A.tok
  r9 : s.r9 = k0
/-- How much of the streams the operations before the first one read. -/
structure Hd (q : Pos) (s : St) : Prop where
  r10 : s.r10 = q.ll
  r12 : s.r12 = q.sym
  r13 : s.r13 = q.esc
  r11 : s.r11 = q.bit

/-- From where it is known which operations fit: `k0` to `K`. Only a flat loop can begin at another operation than the first one. -/
theorem fits_ok (E : Run.Env W m0 A L C n k0) (T : Tabs W m0) (Z : Fits L (A.chunk f d m0) n) (hp : p = from_ W (A.chunk f d m0) k0 m0) (hk : k0 ≤ K) (hK : K ≤ n)
    (len : p.len ≤ W.hi - W.lo) (room : K = k0 ∨ (upto (A.chunk f d m0) K).len + p.len + 64 ≤ W.hi - W.lo + (upto (A.chunk f d m0) k0).len)
    (lit : p.lit + (upto (A.chunk f d m0) K).lit + 64 ≤ L.lit + (upto (A.chunk f d m0) k0).lit)
    (S : Sound ((A.chunk f d m0).from k0) (K - k0) p (m0 W.lo)) (M : Cut C m0 m1)
    (cut : K < n → num m1 C 232 = (upto (A.chunk f d m0) K).ll ∧ num m1 C 240 = (upto (A.chunk f d m0) K).sym ∧ num m1 C 248 = (upto (A.chunk f d m0) K).esc ∧
      num m1 C 256 = (upto (A.chunk f d m0) K).bit)
    (ne : e = false → (upto (A.chunk f d m0) n).esc = 0) (k0' : f = false → k0 = 0)
    (s : St) (X : Fx A C k0 s) (H : f = true → Hd (upto (A.chunk f d m0) k0) s) (si : s.si = K) (hm : s.m = m1) :
    Asm.Run (code true f d e) W (fun t => Run.Final W (A.chunk f d m0) C n k0 m0 t.m t.rt) (code true f d e .fits) s := by
  have B := E.begin Z hp hk hK len room lit S M cut
  have T' := T.cut E M
  have H' := ({ A with tok := A.tok + k0 } : Adrs).has f d m1
  obtain ⟨t1, t2, t3⟩ := E.top; obtain ⟨t4, t5⟩ := E.record; have t6 := E.dst; have t7 := E.st; have t8 := E.apart; have t9 := E.sc; have t10 := E.dc
  obtain ⟨w1, w2, w3, w4, w5, w6⟩ := E.ends; have ln := E.len
  have v := upto_le (c := A.chunk f d m0) hk; have u := upto_le (c := A.chunk f d m0) hK
  have v1 := v.ll; have v2 := v.sym; have v3 := v.esc; have v5 := v.lit; have u1 := u.ll; have u2 := u.sym; have u3 := u.esc
  obtain ⟨z1, z2, z3, z4, z5⟩ := Z
  have p1 := B.ll; have p2 := B.sym; have p3 := B.esc; have p4 := B.bit
  obtain ⟨c0, c1, c2, c3, c4⟩ := E.base
  obtain ⟨a0, a1, a3, a4, a6, a7, a8⟩ := E.args
  obtain ⟨x1', x2, x3⟩ := X
  have f1 : ∀ k v, k + 8 ≤ 232 → num m0 C k = v → le s.m (s.ax + k) 8 = v := fun k v h h' => by rw [hm, x1']; exact (M.num h).trans h'
  -- `st` is not in the record.
  have g1 : ∀ k v, k + 8 ≤ 32 → le m0 (W.tlo + k) 8 = v → le s.m (W.tlo + k) 8 = v := fun k v h h' => by rw [hm]; exact (le_congr fun j hj => M _ (by omega)).trans h'
  have l1 : le m0 (W.tlo + 0) 8 = p.len := by rw [hp]; rfl
  have l2 : le m0 (W.tlo + 8) 8 = p.lit := by rw [hp]; rfl
  have l3 : le m0 (W.tlo + 16) 8 = p.last := by rw [hp]; rfl
  have rcd : (true = true) → Rec W { A with tok := A.tok + k0 } m1 C k0 := fun _ =>
    ⟨a6, ⟨by omega, by omega, by omega⟩, by omega, by omega, by omega, congrArg (· + k0) ((M.num (k := 0) (by decide)).trans c0)⟩
  have st : ∀ u : St, Regs W { A with tok := A.tok + k0 } (K - k0) 0 p u → u.m = m1 →
      Asm.Run (code true f d e) W (fun t => Run.Final W (A.chunk f d m0) C n k0 m0 t.m t.rt) startI u := by
    intro u R em
    have post : ∀ t, Post true W ({ A with tok := A.tok + k0 }.chunk f d m1) (K - k0) p m1 k0 t → Run.Final W (A.chunk f d m0) C n k0 m0 t.m t.rt := fun t h => by
      rw [h.2 rfl, Nat.add_sub_cancel' hk]; exact B.final _ h.1
    by_cases hr : (go ({ A with tok := A.tok + k0 }.chunk f d m1) 0 (K - k0) p).len + 64 ≤ W.hi - W.lo
    · refine (begin_ok (ρ := true) (B.env hr) H' T' (fun _ => a8) (by simpa using a8) a3 rcd B.sound rfl rfl (fun x => ?_) u R em).mono post
      have := ne x; have := (upto_le (c := A.chunk f d m0) hK).esc; rw [B.esc']; omega
    · have z : K - k0 = 0 := by have := B.none hr; omega
      have S' := B.sound
      have ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt⟩ := R
      unfold startI
      dsimp only at dx r8
      x1; xj h
      · rw [z] at S' post r8
        refine Asm.Run.mono ?_ post
        exact done_ok (ρ := true) (f := f) (d := d) (e := e) (N := 0) (A := { A with tok := A.tok + k0 }) (p := p) t7 t8 ⟨t1, t2⟩ (by show W.lo + p.len ≤ W.hi; omega) (by show A.lit + p.lit < W64; omega) (by dsimp only; omega) (by simpa using a8) a3 rcd _
          ⟨ax, cx, dx, bx, si, di, r8, r9, r10, r11, rt⟩ (em ▸ fun _ _ _ => rfl) S'.last.1 (em ▸ .nil)
      · omega
  cases f with
  | false =>
    have := k0' rfl
    subst this
    show Asm.Run (code true false d e) _ _ [.i (.lea .q .r8 ⟨.dx, some .si, 0, 0, .x1⟩), .i (.zero .q .r11), .i (.ld 8 .bx ⟨.ax, none, 24, 0, .x1⟩), .i (.ld 8 .si ⟨.ax, none, 48, 0, .x1⟩), .i (.ld 8 .di ⟨.ax, none, 96, 0, .x1⟩),
      .i (.ld 8 .cx ⟨.ax, none, 72, 0, .x1⟩), .i (.result (.r .cx)), .i (.arg .ax (.p 0)), .i (.arg .cx (.p 3)), .i (.arg .r9 (.p 8)), .i (.ld 8 .r10 ⟨.r9, none, 0, 0, .x1⟩), .i (.addm .cx ⟨.r9, none, 8, 0, .x1⟩),
      .i (.ld 8 .r9 ⟨.r9, none, 16, 0, .x1⟩), .jmp .start] s
    x1; x1
    xc f1 24 _ (by omega) c1
    xc f1 48 _ (by omega) c2
    xc f1 96 _ (by omega) c4
    xc f1 72 _ (by omega) c3
    x1
    x1; rw [a0]
    x1; rw [a3]
    x1; rw [a8]
    x1; rw [show le s.m W.tlo 8 = p.len from g1 0 _ (by omega) l1]
    x1; rw [g1 8 _ (by omega) l2]
    x1; rw [g1 16 _ (by omega) l3]
    refine .jmp (st _ ⟨rfl, ?_, ?_, ?_, ?_, rfl, ?_, rfl, rfl, ?_, ?_⟩ hm)
    all_goals first | om | (rw [p1]; rfl) | (rw [p2]; rfl) | (rw [p3]; rfl) | (rw [p4]; rfl)
  | true =>
    obtain ⟨y1, y2, y3, y4⟩ := H rfl
    show Asm.Run (code true true d e) _ _ [.i (.lea .q .r8 ⟨.dx, some .si, 0, 0, .x1⟩), .i (.ld 8 .bx ⟨.ax, none, 24, 0, .x1⟩), .i (.ld 8 .si ⟨.ax, none, 48, 0, .x1⟩), .i (.ld 8 .di ⟨.ax, none, 96, 0, .x1⟩),
      .i (.ld 8 .cx ⟨.ax, none, 72, 0, .x1⟩), .i (.add .q .dx .dx (.r .r9)), .i (.add .q .bx .bx (.r .r10)), .i (.add .q .si .si (.r .r12)), .i (.add .q .cx .cx (.r .r13)), .i (.result (.r .cx)),
      .i (.arg .ax (.p 0)), .i (.arg .cx (.p 3)), .i (.arg .r9 (.p 8)), .i (.ld 8 .r10 ⟨.r9, none, 0, 0, .x1⟩), .i (.addm .cx ⟨.r9, none, 8, 0, .x1⟩),
      .i (.ld 8 .r9 ⟨.r9, none, 16, 0, .x1⟩), .jmp .start] s
    x1
    xc f1 24 _ (by omega) c1
    xc f1 48 _ (by omega) c2
    xc f1 96 _ (by omega) c4
    xc f1 72 _ (by omega) c3
    iterate 5 x1
    x1; rw [a0]
    x1; rw [a3]
    x1; rw [a8]
    x1; rw [show le s.m W.tlo 8 = p.len from g1 0 _ (by omega) l1]
    x1; rw [g1 8 _ (by omega) l2]
    x1; rw [g1 16 _ (by omega) l3]
    refine .jmp (st _ ⟨rfl, ?_, ?_, ?_, ?_, rfl, ?_, rfl, rfl, ?_, ?_⟩ hm)
    all_goals om
end Minlz.Simd.AMD64
