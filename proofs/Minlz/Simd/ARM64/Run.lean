import Minlz.Simd.Run
import Minlz.Simd.ARM64.Whole
/-! The NEON loops that find out themselves whether there is room: all that comes before the operations. -/
namespace Minlz.Simd.ARM64
open Minlz.Asm Minlz.Simd.Run
set_option maxHeartbeats 1000000
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {L : Lens} {C n k0 K : Nat} {m0 m1 : Nat → Byte} {f d : Bool} {p : Pos}

theorem Tabs.cut (E : Run.Env W m0 A L C n k0) (h : Cut C m0 m1) (T : Tabs W m0) : Tabs W m1 := by
  refine ⟨T.off, ?_, fun s a b => ?_, T.pat, fun r j a b => by rw [E.byte h (T.pat r a) b]; exact T.patv r j a b⟩
  · exact (le_congr fun j hj => E.byte h (T.off 0 (by omega)) hj).trans T.off0
  · rw [← T.offv s a b]; exact le_congr fun j hj => E.byte h (T.off s (by omega)) hj

/-- What the registers have from the entry on: where the record and the tables are, the start, and `dst`'s length less 64. -/
structure Fx (W : World) (A : Adrs) (C k0 : Nat) (p : Pos) (s : St) : Prop where
  f2 : s.f2 = C
  si : s.si = W.glob 0
  dx : s.dx = A.tok
  r10 : s.r10 = p.len
  cx : s.cx = p.lit
  r11 : s.r11 = p.last
  g1 : s.g 1 = k0
  g3 : s.g 3 = (W.hi - W.lo + 18446744073709551552) % W64
/-- How much of the streams the operations before the first one read. -/
structure Hd (q : Pos) (s : St) : Prop where
  f3 : s.f3 = q.ll
  f0 : s.f0 = q.sym
  f1 : s.f1 = q.esc
  f4 : s.f4 = q.bit
/-- The blocks of the operations, which do not write the result. -/
def ops : Lab → Bool
  | .loop | .batch | .tail | .done | .op _ | .litback _ | .check _ | .next _ | .litlong _ | .litloop _ | .pattern _ | .clamp _ | .clampcopy _ | .long _ | .longok _ | .longloop _
  | .dstore _ | .dpattern _ | .clampcheck _ | .copy _ | .raise _ | .raised _ => true
  | _ => false
theorem ops_quiet (l : Lab) (h : ops l = true) : (code true f d l).all (quiet ops) = true := by
  cases l <;> first | exact absurd h (by decide) | (cases f <;> cases d <;> first | decide | (rename_i o; cases o <;> first | decide | (rename_i i; revert i; decide)))

/-- From where it is known which operations fit: `k0` to `K`. -/
theorem fits_ok (E : Run.Env W m0 A L C n k0) (T : Tabs W m0) (Z : Fits L (A.chunk f d m0) n) (hp : p = from_ W (A.chunk f d m0) k0 m0) (hk : k0 ≤ K) (hK : K ≤ n)
    (len : p.len ≤ W.hi - W.lo) (room : K = k0 ∨ (upto (A.chunk f d m0) K).len + p.len + 64 ≤ W.hi - W.lo + (upto (A.chunk f d m0) k0).len)
    (lit : p.lit + (upto (A.chunk f d m0) K).lit + 64 ≤ L.lit + (upto (A.chunk f d m0) k0).lit)
    (S : Sound ((A.chunk f d m0).from k0) (K - k0) p (m0 W.lo)) (M : Cut C m0 m1)
    (cut : K < n → num m1 C 232 = (upto (A.chunk f d m0) K).ll ∧ num m1 C 240 = (upto (A.chunk f d m0) K).sym ∧ num m1 C 248 = (upto (A.chunk f d m0) K).esc ∧
      num m1 C 256 = (upto (A.chunk f d m0) K).bit)
    (s : St) (X : Fx W A C k0 p s) (H : Hd (upto (A.chunk f d m0) k0) s) (r8 : s.r8 = K) (hm : s.m = m1) :
    Asm.Run (code true f d) W (fun t => Run.Final W (A.chunk f d m0) C n k0 m0 t.m t.rt) (code true f d .fits) s := by
  have B := E.begin Z hp hk hK len room lit S M cut
  have T' := T.cut E M
  have H' := ({ A with tok := A.tok + k0 } : Adrs).has f d m1
  obtain ⟨t1, t2, t3⟩ := E.top; obtain ⟨t4, t5⟩ := E.record; have t6 := E.dst; have t7 := E.st; have t8 := E.apart
  obtain ⟨w1, w2, w3, w4, w5, w6⟩ := E.ends; have ln := E.len
  have v := upto_le (c := A.chunk f d m0) hk; have u := upto_le (c := A.chunk f d m0) hK
  have v1 := v.ll; have v2 := v.sym; have v3 := v.esc; have v5 := v.lit; have u1 := u.ll; have u2 := u.sym; have u3 := u.esc
  obtain ⟨z1, z2, z3, z4, z5⟩ := Z
  have p1 := B.ll; have p2 := B.sym; have p3 := B.esc; have p4 := B.bit
  obtain ⟨c0, c1, c2, c3, c4⟩ := E.base
  obtain ⟨a0, a1, a3, a4, a6, a7, a8⟩ := E.args
  obtain ⟨x1, x2, x3, x4, x5, x6, x7, x8⟩ := X
  obtain ⟨y1, y2, y3, y4⟩ := H
  have f1 : ∀ k v, k + 8 ≤ 232 → num m0 C k = v → le s.m (s.f2 + k) 8 = v := fun k v h h' => by rw [hm, x1]; exact (M.num h).trans h'
  have st : ∀ u : St, Regs W { A with tok := A.tok + k0 } u p u → u.m = m1 → u.dx = A.tok + k0 → u.bx = A.ll + p.ll → u.g 0 = A.sym + p.sym → u.r8 = K - k0 → u.g 3 = ones → (f = true → d = true → u.g 4 = 32) → u.rt = K →
      Asm.Run (code true f d) W (fun t => Run.Final W (A.chunk f d m0) C n k0 m0 t.m t.rt) (.jcc (.z .r8) .done :: .i (.ld 8 .r15 ⟨.dx, none, 0, 0, .x1⟩) :: (expI ++ [.jmp .loop])) u := by
    intro u R em udx ubx ug0 u8 ug3 ug4 urt
    have ok : Asm.Run (code true f d) W (fun t => Simd.Final W ({ A with tok := A.tok + k0 }.chunk f d m1) (K - k0) p m1 t.m) (.jcc (.z .r8) .done :: .i (.ld 8 .r15 ⟨.dx, none, 0, 0, .x1⟩) :: (expI ++ [.jmp .loop])) u := by
      by_cases hr : (go ({ A with tok := A.tok + k0 }.chunk f d m1) 0 (K - k0) p).len + 64 ≤ W.hi - W.lo
      · exact begin_ok (ρ := true) (B.env hr) H' T' (fun _ => a8) (by simpa using a8) a3 B.sound rfl rfl u R em udx ubx ug0 u8 ug3 ug4
      · have : K - k0 = 0 := by have := B.none hr; omega
        have S' := B.sound
        subst em
        xj h
        · rw [this] at S' ⊢
          exact done_ok (ρ := true) (N := 0) (A := { A with tok := A.tok + k0 }) (b := u) (p := p) t7 t8 ⟨t1, t2⟩ (by show W.lo + p.len ≤ W.hi; omega) (by show A.lit + p.lit < W64; omega) (by simpa using a8) a3 u
            ⟨R, fun _ _ _ => rfl, S'.last, S'.zero⟩ .nil
        · omega
    refine (ok.still (S := ops) ops_quiet (by decide)).mono fun t ⟨h1, h2⟩ => ?_
    rw [h2, urt]; exact B.final _ h1
  have code_eq : code true f d .fits = [.i (.result (.r .r8)), .i (.sub .r8 .r8 (.r (.g 1))), .i (.add .q .dx .dx (.r (.g 1))), .i (.ld 8 .bx ⟨.f2, none, 24, 0, .x1⟩), .i (.add .q .bx .bx (.r .f3)),
      .i (.ld 8 (.g 0) ⟨.f2, none, 48, 0, .x1⟩), .i (.add .q (.g 0) (.g 0) (.r .f0)), .i (.ld 8 .di ⟨.f2, none, 72, 0, .x1⟩), .i (.add .q .di .di (.r .f1)), .i (.mov .q .r12 (.r .f4)),
      .i (.ld 8 .r15 ⟨.f2, none, 96, 0, .x1⟩), .i (.mov .q .f2 (.r .si)), .i (.mov .q .si (.r .r15)), .i (.arg .ax (.p 0)), .i (.add .q .r10 .r10 (.r .ax)), .i (.arg .r15 (.p 3)),
      .i (.add .q .cx .cx (.r .r15)), .i (.glob .f3 1), .i (.mov .q (.g 3) (.i ones))] ++ ((if f && d then [.i (.mov .q (.g 4) (.i 32))] else []) ++
      (.jcc (.z .r8) .done :: .i (.ld 8 .r15 ⟨.dx, none, 0, 0, .x1⟩) :: (expI ++ [.jmp .loop]))) := by cases f <;> cases d <;> rfl
  rw [code_eq]
  simp only [List.cons_append, List.nil_append]
  x1; x1; x1
  xc f1 24 _ (by omega) c1
  x1
  xc f1 48 _ (by omega) c2
  x1
  xc f1 72 _ (by omega) c3
  x1; x1
  xc f1 96 _ (by omega) c4
  iterate 3 x1
  rw [a0]
  iterate 2 x1
  rw [a3]
  iterate 3 x1
  have done : ∀ u : St, Regs W { A with tok := A.tok + k0 } u p u ∧ u.m = m1 ∧ u.dx = A.tok + k0 ∧ u.bx = A.ll + p.ll ∧ u.g 0 = A.sym + p.sym ∧ u.r8 = K - k0 ∧ u.g 3 = ones ∧ (f = true → d = true → u.g 4 = 32) ∧ u.rt = K →
      Asm.Run (code true f d) W (fun t => Run.Final W (A.chunk f d m0) C n k0 m0 t.m t.rt) (.jcc (.z .r8) .done :: .i (.ld 8 .r15 ⟨.dx, none, 0, 0, .x1⟩) :: (expI ++ [.jmp .loop])) u :=
    fun u ⟨h1, h2, h3, h4, h5, h6, h7, h8, h9⟩ => st u h1 h2 h3 h4 h5 h6 h7 h8 h9
  cases f <;> cases d <;> simp only [Bool.and_false, Bool.and_true, Bool.false_eq_true, ite_true, ite_false, List.nil_append, List.cons_append] <;> (try x1) <;>
  · refine done _ ⟨⟨rfl, ?_, rfl, ?_, ?_, ?_, ?_, ?_, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩, hm, ?_, ?_, ?_, ?_, rfl, fun x y => ?_, r8⟩
    all_goals first | (dsimp only; omega) | rfl | (cases x; done) | (cases y; done) | (simp; omega)
end Minlz.Simd.ARM64
