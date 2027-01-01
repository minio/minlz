import Minlz.Simd.Count.AVX512.Rows
import Minlz.Simd.Count.AMD64.Rows
/-! The loop of the AVX-512 functions that count: 64 bytes at a time, and the last ones by a mask. -/
namespace Minlz.Simd.Count.AVX512
open Minlz.Asm Minlz.Simd
open _root_.Minlz.AMD64 (el els el_els el_vec bin shi sadbw)
set_option linter.unusedSimpArgs false
variable {Lab : Type} {code : Lab → List (Ln Lab)} {W : World} {Q : St → Prop} {c' : List (Ln Lab)} {f : Nat → Byte} {B n i : Nat} {s : St}

/-- The registers of a loop: the address, how many bytes are left, and two that it overwrites. -/
def Regs (p c a b : R) : Prop := (p = .cx ∧ c = .dx ∧ (a = .bx ∧ b = .si ∨ a = .si ∧ b = .di)) ∨ (p = .ax ∧ c = .cx ∧ (a = .dx ∧ b = .bx ∨ a = .bx ∧ b = .si ∨ a = .si ∧ b = .di))
def loadI (p c a b : R) (v : Fin 32) : List (Ln Lab) := [.i (.mov .d a (.i 64)), .i (.cmp .q c (.r a)), .i (.csel .lt .q a c a), .i (.mov .q b (.i 18446744073709551615)), .i (.bzhi b b a), .i (.avx (.kset 8 2 b)),
  .i (.avx (.ldk v 2 ⟨p, none, 0, 0, .x1⟩))]
/-- What the load leaves: the mask has a 1 for each byte of the stream, and the vector has these, and 0 elsewhere. -/
structure Loaded (f : Nat → Byte) (n i : Nat) (a b : R) (v : Fin 32) (s u : St) : Prop where
  r : ∀ r, r ≠ a → r ≠ b → u.get r = s.get r
  m : u.m = s.m
  rt : u.rt = s.rt
  z : ∀ r, r ≠ v → u.zs.z r = s.zs.z r
  k : ∀ r, r ≠ 2 → u.zs.k r = s.zs.k r
  mask : ∀ j, j < 64 → (u.zs.k 2).getLsbD j = decide (64 * i + j < n)
  x : ∀ j, j < 64 → el 8 (u.zs.z v) j = ext f n (64 * i + j)
theorem load_ok {p c a b : R} (R : Regs p c a b) {v : Fin 32} (hp : s.get p = B + 64 * i) (hc : s.get c = n - 64 * i) (lt : 64 * i < n) (top : B + n < 281474976710656) (rd : ∀ k, k < n → Rd W (B + k) 1)
    (hm : ∀ k, k < n → s.m (B + k) = f k) (g : ∀ u, Loaded f n i a b v s u → Run code W Q c' u) : Run code W Q (loadI p c a b v ++ c') s := by
  obtain ⟨z, hz⟩ : ∃ z, z = min (n - 64 * i) 64 := ⟨_, rfl⟩
  have lo : Low (BitVec.ofNat 64 (18446744073709551615 % 2 ^ z)) z := low_ok
  have mk : ∀ j, j < 64 → (BitVec.ofNat 64 (18446744073709551615 % 2 ^ z)).getLsbD j = decide (64 * i + j < n) := fun j hj => (lo j hj).trans (by rw [decide_eq_decide]; omega)
  simp only [loadI, List.cons_append, List.nil_append]
  rcases R with ⟨rfl, rfl, ⟨rfl, rfl⟩ | ⟨rfl, rfl⟩⟩ | ⟨rfl, rfl, ⟨rfl, rfl⟩ | ⟨rfl, rfl⟩ | ⟨rfl, rfl⟩⟩ <;> dsimp only [St.get] at hp hc <;>
  each_goal
    z1; z1; x1
    simp only [holds, Option.some.injEq, decide_eq_true_eq]
    rw [hc, show ∀ x : Nat, (if (n - 64 * i + 9223372036854775808) % W64 < (64 + 9223372036854775808) % W64 then n - 64 * i else x) = if (n - 64 * i + 9223372036854775808) % W64 < (64 + 9223372036854775808) % W64 then n - 64 * i else x from fun _ => rfl,
      slt_min (by omega) (by omega), ← hz]
    z1; z1
    rw [Nat.mod_eq_of_lt (show z < 256 by omega)]
    z1; rw [kset8]
    refine Run.i ?_ ?_
    · dsimp only [ok, Z.ok, St.ea, St.get, St.idx, Sc.mul]
      intro j hj hb
      rw [k_setk, ite_eq_left rfl, mk j hj] at hb
      have := of_decide_eq_true hb
      refine (congrArg (fun a => Rd W a 1) ?_).mpr (rd _ this); omega
    · dsimp only [next, Z.next, St.setz, St.ea, St.get, St.idx, Sc.mul]
      refine g _ ⟨fun r h1 h2 => ?_, rfl, rfl, fun r hr => ?_, fun r hr => ?_, fun j hj => ?_, fun j hj => ?_⟩
      · cases r <;> first | rfl | exact absurd rfl h1 | exact absurd rfl h2 | exact hc.symm
      · simp only [z_setz, z_setk, hr, ite_false]
      · simp only [k_setz, k_setk, hr, ite_false]
      · simp only [k_setz, k_setk, ite_true]; exact mk j hj
      · simp only [z_setz, k_setk, ite_true]
        rw [el_els (by decide) (by decide) hj, mk j hj, ext]
        by_cases q : 64 * i + j < n
        · rw [ite_eq_left (decide_eq_true q), ite_eq_left q]; refine (congrArg s.m ?_).trans (hm _ q); omega
        · rw [ite_eq_right (by simpa using q), ite_eq_right q]

/-- What the loop knows after `i` rows. -/
structure At (p c : R) (V : Nat → St → Prop) (B n i : Nat) (m : Nat → Byte) (rt : Nat) (s : St) : Prop where
  p : s.get p = B + 64 * i
  c : s.get c = n - 64 * i
  m : s.m = m
  rt : s.rt = rt
  v : V i s
def nextI (p c : R) (l : Lab) : List (Ln Lab) := [.i (.add .q p p (.i 64)), .i (.avx2 (.subs c 64)), .jcc .gt l]
/-- The loop ends after `N` rows, which have all of the stream. `V` is what is known of the vectors and of the registers other than `p`, `c`, `a` and `b`. -/
theorem loop_ok {p c a b : R} (R : Regs p c a b) {v : Fin 32} {lp : Lab} {rowI : List (Ln Lab)} {V : Nat → St → Prop} {m : Nat → Byte} {rt : Nat} (e : code lp = loadI p c a b v ++ (rowI ++ (nextI p c lp ++ c')))
    (top : B + n < 281474976710656) (rd : ∀ k, k < n → Rd W (B + k) 1) (hm : ∀ k, k < n → m (B + k) = f k)
    (same : ∀ {i s t}, V i s → t.zs = s.zs → (∀ r, r ≠ p → r ≠ c → t.get r = s.get r) → V i t)
    (row : ∀ {i s u c''}, 64 * i < n → V i s → Loaded f n i a b v s u → (∀ t, V (i + 1) t → t.get p = u.get p → t.get c = u.get c → t.m = u.m → t.rt = u.rt → Run code W Q c'' t) → Run code W Q (rowI ++ c'') u)
    (done : ∀ N t, n ≤ 64 * N → 64 * N < n + 64 → V N t → t.m = m → t.rt = rt → Run code W Q c' t) :
    ∀ (r : Nat) {i : Nat} {s : St}, n - 64 * i = r → 64 * i < n → At p c V B n i m rt s → Run code W Q (code lp) s := by
  intro r
  induction r using Nat.strongRecOn with
  | _ r ih =>
  intro i s hr lt A
  obtain ⟨hp, hc, am, art, av⟩ := A
  have pa : p ≠ a ∧ p ≠ b ∧ c ≠ a ∧ c ≠ b := by rcases R with ⟨rfl, rfl, ⟨rfl, rfl⟩ | ⟨rfl, rfl⟩⟩ | ⟨rfl, rfl, ⟨rfl, rfl⟩ | ⟨rfl, rfl⟩ | ⟨rfl, rfl⟩⟩ <;> decide
  rw [e]
  refine load_ok R hp hc lt top rd (fun k hk => by rw [am]; exact hm k hk) fun u L => row lt av L fun t V' tp tc tm trt => ?_
  replace tp := tp.trans ((L.r p pa.1 pa.2.1).trans hp); replace tc := tc.trans ((L.r c pa.2.2.1 pa.2.2.2).trans hc)
  replace tm := tm.trans (L.m.trans am); replace trt := trt.trans (L.rt.trans art)
  have go : 64 < n - 64 * i → ∀ u : St, u.get p = B + 64 * i + 64 → u.get c = n - 64 * i - 64 → u.zs = t.zs → u.m = t.m → u.rt = t.rt → (∀ r, r ≠ p → r ≠ c → u.get r = t.get r) → Run code W Q (code lp) u :=
    fun h u h1 h2 h3 h4 h5 h6 => ih (n - 64 * (i + 1)) (by omega) (i := i + 1) rfl (by omega) ⟨by rw [h1]; omega, by rw [h2]; omega, h4.trans tm, h5.trans trt, same V' h3 h6⟩
  have stop : ¬ 64 < n - 64 * i → ∀ u : St, u.zs = t.zs → u.m = t.m → u.rt = t.rt → (∀ r, r ≠ p → r ≠ c → u.get r = t.get r) → Run code W Q c' u :=
    fun h u h3 h4 h5 h6 => done (i + 1) u (by omega) (by omega) (same V' h3 h6) (h4.trans tm) (h5.trans trt)
  simp only [nextI, List.cons_append, List.nil_append]
  rcases R with ⟨rfl, rfl, -⟩ | ⟨rfl, rfl, -⟩ <;> dsimp only [St.get] at tp tc <;>
  each_goal
    z1; z1
    refine Run.br _ rfl ?_ ?_ <;> intro h <;>
      simp only [Option.map_some, Option.bind_some, Bool.not_eq_true', Bool.not_eq_false', Bool.or_eq_true, Bool.or_eq_false_iff, decide_eq_true_eq, decide_eq_false_iff_not] at h
    · refine go (by omega) _ (by dsimp only [St.get]; omega) (by dsimp only [St.get]; omega) rfl rfl rfl fun r h1 h2 => ?_
      cases r <;> first | rfl | exact absurd rfl h1 | exact absurd rfl h2
    · refine stop (by omega) _ rfl rfl rfl fun r h1 h2 => ?_
      cases r <;> first | rfl | exact absurd rfl h1 | exact absurd rfl h2

/-- The instructions that add up the lanes of `x`, to `r`. -/
def sumI (r : R) (x : Fin 32) : List (Ln Lab) := [.i (.avx (.reg (.extract 256 1) 0 x 0 0)), .i (.avx (.reg (.bin .addq 256) 0 x 0 0)), .i (.avx (.reg (.extract 128 1) 1 0 0 0)), .i (.avx (.reg (.bin .addq 128) 1 0 1 0)),
  .i (.avx (.reg (.shufd 78) 0 1 0 0)), .i (.avx (.reg (.bin .addq 128) 1 1 0 0)), .i (.avx (.low 8 r 1))]
theorem sum_run {r : R} {x : Fin 32} (hx : x = 1 ∨ x = 2 ∨ x = 3 ∨ x = 4) {S : Nat} (h : quads (s.zs.z x) = S) (hS : S < W64)
    (g : ∀ z' : Zs, (∀ y, y ≠ 0 → y ≠ 1 → z'.z y = s.zs.z y) → z'.k = s.zs.k → Run code W Q c' (St.set { s with zs := z' } r S)) : Run code W Q (sumI r x ++ c') s := by
  simp only [sumI, List.cons_append, List.nil_append]
  have x0 : x ≠ 0 := by rcases hx with rfl | rfl | rfl | rfl <;> decide
  refine reg_ok fun a ha => reg_ok fun b hb => reg_ok fun c hc => reg_ok fun d hd => reg_ok fun e he => reg_ok fun f hf => ?_
  simp only [AMD64.Zf.op, z_setz, k_setz, x0, ite_true, ite_false, Fin.isValue, Fin.reduceEq] at ha hb hc hd he hf
  refine Run.i trivial ?_
  dsimp only [next, Z.next]
  simp only [z_setz, ite_true]
  rw [fold_ok h hS ha hb hc hd he hf]
  refine g _ (fun y h0 h1 => ?_) rfl
  simp only [z_setz, h0, h1, ite_false]
end Minlz.Simd.Count.AVX512
