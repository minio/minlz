import Minlz.Huffman.ARM64.Step
import Minlz.Huffman.Unpack
/-! The Huffman decoder: vertical flat codes. Each number of bits has its own loop. They differ only in how they get the codes from the rows. -/
namespace Minlz.Huffman.ARM64
open Minlz.Asm
set_option linter.unusedSimpArgs false
variable {W : World} {A : Adrs} {P : Prog} {ops : List Op} {n k : Nat} {m0 m : Nat → Byte} {Q : St → Prop} {o : Op} {w b di : Nat} {v T : Nat → Byte}

/-! ### Eight stores -/
/-- Stores of 16 bytes, each `w` after the one before. -/
def puts (w : Nat) : List (Nat → Byte) → (Nat → Byte) → Nat → Nat → Byte
  | [], m, _ => m
  | y :: l, m, a => puts w l (put m a 16 y) (a + w)
theorem puts_miss {w : Nat} : ∀ {l : List (Nat → Byte)} {m : Nat → Byte} {a i : Nat}, (∀ t, t < l.length → i < a + t * w ∨ a + t * w + 16 ≤ i) → puts w l m a i = m i
  | [], _, _, _, _ => rfl
  | y :: l, m, a, i, h => by
    have h0 := h 0 (Nat.succ_pos _); rw [Nat.zero_mul, Nat.add_zero] at h0
    rw [puts, puts_miss fun t ht => by have := h (t + 1) (Nat.succ_lt_succ ht); rw [Nat.succ_mul] at this; omega, put_out h0]
theorem puts_hit {w : Nat} (hw : 16 ≤ w) : ∀ {l : List (Nat → Byte)} {m : Nat → Byte} {a t x : Nat} (h : t < l.length), x < 16 → puts w l m a (a + t * w + x) = l[t] x
  | y :: l, m, a, 0, x, _, hx => by
    rw [puts, puts_miss fun t _ => by omega, Nat.zero_mul, Nat.add_zero, put, ite_eq_left (by omega), Nat.add_sub_cancel_left]; rfl
  | y :: l, m, a, t + 1, x, h, hx => by
    rw [puts, Nat.succ_mul, show a + (t * w + w) + x = a + w + t * w + x by omega]; exact puts_hit hw (Nat.lt_of_succ_lt_succ h) hx
def strs (l : List (Fin 26)) : List (Ln Lab) := l.map fun i => .i (.neon (.str (.v i) .r8 .si))
theorem strs_ok {a z : Nat} (O : Out W a z) (top : a + z < 281474976710656) (w16 : 16 ≤ w) (wl : w ≤ 64) {c' : List (Ln Lab)} : ∀ {l : List (Fin 26)} {s : St}, s.si = w → a ≤ s.r8 → s.r8 + l.length * w + 16 ≤ a + z + w →
    (∀ x, Run code W Q c' { s with m := puts w (l.map s.v) s.m s.r8, r8 := x }) → Run code W Q (strs l ++ c') s
  | [], s, _, _, _, g => g s.r8
  | i :: l, s, si, b, h, g => by
    rw [List.length_cons, Nat.succ_mul] at h
    simp only [strs, List.map_cons, List.cons_append]
    xo (O.wr (a := s.r8) (w := 16) (by omega) (by omega) (by decide))
    refine strs_ok O top w16 wl (l := l) (by exact si) (by dsimp only; omega) (by dsimp only; omega) fun x => ?_
    have := g x
    simp only [puts, List.map_cons, si] at this
    simp only [si]
    exact this

/-! ### Table lookups -/
/-- The registers with the codes, and later the values. -/
def regs : List (Fin 26) := [10, 11, 12, 13, 14, 15, 16, 17]
def rg (t : Nat) : Fin 26 := Fin.ofNat 26 (10 + t)
theorem rg_mem : ∀ {t : Nat}, t < 8 → rg t ∈ regs := by decide
theorem rg_at : ∀ {t : Nat} (h : t < regs.length), regs[t] = rg t := by decide
/-- One lookup after the other, where `K i` is the code of one, which may change `v24` too. -/
theorem looks_ok {K : Fin 26 → List (Ln Lab)} {c' : List (Ln Lab)} {tab : Byte → Byte} (s0 : St)
    (hK : ∀ (u : St) (i : Fin 26) (c'' : List (Ln Lab)), i ∈ regs → (∀ x, x ∉ regs → x ≠ 24 → u.v x = s0.v x) →
      (∀ V, (∀ x, x ≠ i → x ≠ 24 → V x = u.v x) → (∀ j, j < 16 → V i j = tab (u.v i j)) → Run code W Q c'' { u with v := V }) → Run code W Q (K i ++ c'') u) :
    ∀ (l : List (Fin 26)) (s : St), l.Nodup → (∀ i, i ∈ l → i ∈ regs) → (∀ x, x ∉ regs → x ≠ 24 → s.v x = s0.v x) →
      (∀ V, (∀ x, x ∉ l → x ≠ 24 → V x = s.v x) → (∀ i, i ∈ l → ∀ j, j < 16 → V i j = tab (s.v i j)) → Run code W Q c' { s with v := V }) → Run code W Q (l.flatMap K ++ c') s
  | [], s, _, _, _, g => g s.v (fun _ _ _ => rfl) fun i h => by cases h
  | i :: l, s, nd, sub, e, g => by
    have ⟨ni, nd'⟩ := List.nodup_cons.mp nd
    rw [List.flatMap_cons, List.append_assoc]
    refine hK s i _ (sub i (List.mem_cons_self ..)) e fun V h1 h2 => ?_
    have r24 : (24 : Fin 26) ∉ regs := by decide
    refine looks_ok s0 hK l _ nd' (fun x h => sub x (List.mem_cons_of_mem _ h)) (fun x h h' => ?_) fun V' h3 h4 => ?_
    · exact (h1 x (fun q => h (q ▸ sub i (List.mem_cons_self ..))) h').trans (e x h h')
    · refine g V' (fun x h h' => ?_) fun x hx j hj => ?_
      · exact (h3 x (fun q => h (List.mem_cons_of_mem _ q)) h').trans (h1 x (fun q => h (q ▸ List.mem_cons_self ..)) h')
      · rcases List.mem_cons.mp hx with rfl | hx'
        · have q := h3 x ni (fun q => r24 (q ▸ sub x (List.mem_cons_self ..)))
          rw [q]; exact h2 j hj
        · have q := h1 x (fun q => ni (q ▸ hx')) (fun q => r24 (q ▸ sub x hx))
          rw [h4 x hx' j hj]; dsimp only; rw [q]

/-! ### The loops -/
/-- All values of the blocks before `b`, and of block `b` those in the first `di` lanes, are in memory. -/
def Filled (A : Adrs) (o : Op) (w b di : Nat) (v m m' : Nat → Byte) : Prop :=
  (∀ j, j < o.k → (j < 8 * w * b ∨ j < 8 * w * b + 8 * w ∧ j % w < di) → m' (o.at A + j) = v j) ∧ ∀ i, i < o.at A ∨ o.at A + o.k ≤ i → m' i = m i
/-- The values of the codes, in 64 bytes or, for 7 bits, in 128. -/
structure Table (d : Nat) (T : Nat → Byte) (V : Fin 26 → Nat → Byte) : Prop where
  v2 : ∀ j, j < 16 → V 2 j = T j
  v3 : ∀ j, j < 16 → V 3 j = T (16 + j)
  v4 : ∀ j, j < 16 → V 4 j = T (32 + j)
  v5 : ∀ j, j < 16 → V 5 j = T (48 + j)
  hi : d = 7 → (∀ j, V 8 j = 64) ∧ (∀ j, j < 16 → V 6 j = T (64 + j)) ∧ (∀ j, j < 16 → V 18 j = T (80 + j)) ∧ (∀ j, j < 16 → V 19 j = T (96 + j)) ∧ ∀ j, j < 16 → V 20 j = T (112 + j)
/-- These registers, and `v9`, which has the mask of a code. -/
def tabs : List (Fin 26) := [9, 2, 3, 4, 5, 8, 6, 18, 19, 20]
theorem tabs_ok : ∀ x, x ∈ tabs → x ∉ regs ∧ x ≠ 24 := by decide
theorem Table.of {d : Nat} {V V' : Fin 26 → Nat → Byte} (H : Table d T V) (a : ∀ x, x ∈ tabs → V' x = V x) : Table d T V' := by
  refine ⟨?_, ?_, ?_, ?_, fun e => ⟨?_, ?_, ?_, ?_, ?_⟩⟩
  · rw [a 2 (by decide)]; exact H.v2
  · rw [a 3 (by decide)]; exact H.v3
  · rw [a 4 (by decide)]; exact H.v4
  · rw [a 5 (by decide)]; exact H.v5
  · rw [a 8 (by decide)]; exact (H.hi e).1
  · rw [a 6 (by decide)]; exact (H.hi e).2.1
  · rw [a 18 (by decide)]; exact (H.hi e).2.2.1
  · rw [a 19 (by decide)]; exact (H.hi e).2.2.2.1
  · rw [a 20 (by decide)]; exact (H.hi e).2.2.2.2
theorem Table.of' {d : Nat} {V V' : Fin 26 → Nat → Byte} (H : Table d T V) (h : ∀ x, x ∉ regs → x ≠ 24 → V' x = V x) : Table d T V' :=
  H.of fun x hx => h x (tabs_ok x hx).1 (tabs_ok x hx).2
/-- Before 16 lanes of a block. -/
structure Vt (A : Adrs) (P : Prog) (n k : Nat) (m : Nat → Byte) (o : Op) (w : Nat) (v T : Nat → Byte) (b di : Nat) (s : St) : Prop where
  F : Fixed A P n k s
  ax : s.ax = o.at A + 8 * w * b
  cx : s.cx = A.blk + o.bm + b * (w * o.d)
  g0 : 8 * w * b + s.g 0 = o.k
  gp : 0 < s.g 0
  si : s.si = w
  dh : s.di = di
  d16 : di % 16 = 0
  lt : di < w
  r10 : s.r10 = w * o.d
  tb : Table o.d T s.v
  v9 : ∀ j, s.v 9 j = BitVec.ofNat 8 (2 ^ o.d - 1)
  st : Filled A o w b di v m s.m
/-- What all vertical steps have in common. `K` is the number of blocks. -/
structure Flat (W : World) (A : Adrs) (P : Prog) (ops : List Op) (m0 m : Nat → Byte) (o : Op) (w K : Nat) : Prop where
  E : Env W A P ops m0
  kp : Kept W m0 m
  fits : o.Fits P
  hw : w = 16 ∨ w = 64
  k : o.k = 8 * w * K
  lt : o.k < 4294967296
  d : o.d < 8
  bm : o.bm + o.k * o.d / 8 ≤ P.blockLen
def endI (L : Lab) : List (Ln Lab) := [.i (.add .q .di .di (.i 16)), .i (.cmp .q .di (.r .si)), .jcc .lt L, .i (.mov .q .di (.i 0)), .i (.add .q .cx .cx (.r .r10)), .i (.adds .ax .ax .si 3),
  .i (.neon (.subsl (.g 0) (.g 0) .si 3)), .jcc .ne L, .jmp .advance]
/-- 8 rows of 16 values are stored. -/
theorem Filled.more {m' : Nat → Byte} {l : List (Nat → Byte)} (hw : w = 16 ∨ w = 64) (F : Filled A o w b di v m m') (hl : l.length = 8) (d16 : di % 16 = 0) (lt : di < w) (hk : 8 * w * b + 8 * w ≤ o.k)
    (h : ∀ t (q : t < l.length) x, x < 16 → l[t] x = v (8 * w * b + t * w + (di + x))) : Filled A o w b (di + 16) v m (puts w l m' (o.at A + 8 * w * b + di)) := by
  refine ⟨fun j hj c => ?_, fun i hi => ?_⟩
  · by_cases c' : 8 * w * b ≤ j ∧ di ≤ j % w
    · obtain ⟨t, x, ht, hx, e⟩ : ∃ t x, t < 8 ∧ x < 16 ∧ j = 8 * w * b + t * w + (di + x) :=
        ⟨(j - 8 * w * b) / w, j % w - di, by rcases hw with rfl | rfl <;> omega, by rcases hw with rfl | rfl <;> omega, by rcases hw with rfl | rfl <;> omega⟩
      rw [e, show o.at A + (8 * w * b + t * w + (di + x)) = o.at A + 8 * w * b + di + t * w + x by omega, puts_hit (by omega) (by omega) hx, h t (by omega) x hx]
    · rw [puts_miss fun t ht => ?_, F.1 j hj (by rcases hw with rfl | rfl <;> omega)]
      rw [hl] at ht; rcases hw with rfl | rfl <;> omega
  · rw [puts_miss fun t ht => ?_, F.2 i hi]
    rw [hl] at ht; rcases hw with rfl | rfl <;> omega
theorem Filled.next {m' : Nat → Byte} (hw : w = 16 ∨ w = 64) (F : Filled A o w b w v m m') : Filled A o w (b + 1) 0 v m m' :=
  ⟨fun j hj c => F.1 j hj (by rcases hw with rfl | rfl <;> omega), F.2⟩
theorem Filled.all {m' : Nat → Byte} (F : Filled A o w b 0 v m m') (h : o.k ≤ 8 * w * b) : m' = put m (o.at A) o.k v := by
  funext i
  by_cases c : i < o.at A ∨ o.at A + o.k ≤ i
  · rw [put_out c, F.2 i c]
  · rw [put, ite_eq_left (by omega), ← F.1 (i - o.at A) (by omega) (.inl (by omega)), show o.at A + (i - o.at A) = i by omega]
/-- The values of 8 rows are in the registers. -/
def Codes (w b di : Nat) (v : Nat → Byte) (V : Fin 26 → Nat → Byte) : Prop := ∀ t x, t < 8 → x < 16 → V (rg t) x = v (8 * w * b + t * w + (di + x))
theorem vloop_ok {K : Nat} (H : Flat W A P ops m0 m o w K) {L : Lab} (g : Goes W Q A P n k (put m (o.at A) o.k v))
    (body : ∀ {b di : Nat} {s : St}, Vt A P n k m o w v T b di s → (∀ u, Vt A P n k m o w v T b di u → u.r8 = u.ax + di → Codes w b di v u.v → Run code W Q (strs regs ++ endI L) u) → Run code W Q (code L) s) :
    ∀ (μ : Nat) {b di : Nat} {s : St}, s.g 0 + (w - di) = μ → Vt A P n k m o w v T b di s → Run code W Q (code L) s := by
  intro μ
  induction μ using Nat.strongRecOn with
  | _ μ ih =>
  intro b di s hμ V
  have hw := H.hw; have hk := H.k; have lt := H.lt; have out := H.E.out H.fits; have top := H.E.outTop H.fits; have bt := H.E.top; have bm := H.bm; have d8 := H.d
  refine body V fun u U r8 c => ?_
  obtain ⟨F, ax, cx, g0, gp, si, dh, d16, dl, r10, tb, v9, st⟩ := U
  have g0' : s.g 0 = u.g 0 := by have := V.g0; omega
  have room : 8 * w * b + 8 * w ≤ o.k := by rcases hw with rfl | rfl <;> omega
  have cb : (b + 1) * (w * o.d) ≤ o.k * o.d / 8 := by
    rw [Nat.le_div_iff_mul_le (by decide)]
    have := Nat.mul_le_mul_right o.d room
    refine Nat.le_trans (Nat.le_of_eq ?_) this
    simp only [Nat.add_mul, Nat.one_mul]
    congr 1 <;> ac_rfl
  rw [Nat.succ_mul] at cb
  refine strs_ok out top (by omega) (by omega) si (by omega) (by simp only [regs, List.length_cons, List.length_nil]; omega) fun r8' => ?_
  have more := st.more hw (l := regs.map u.v) rfl d16 dl room fun t q x hx => by rw [List.getElem_map, rg_at]; exact c t x q hx
  rw [← ax, ← r8] at more
  unfold endI
  x1; x1; xj h
  · refine ih (u.g 0 + (w - (di + 16))) (by omega) (b := b) (di := di + 16) ?_ ?_
    · rfl
    · exact ⟨⟨F.f1, F.f4, F.g1, F.g2, F.t1⟩, ax, cx, g0, gp, si, by dsimp only; omega, by omega, by omega, r10, tb, v9, more⟩
  · have e : di + 16 = w := by rcases hw with rfl | rfl <;> omega
    rw [e] at more; have more := more.next hw
    x1; x1; x1
    xo trivial
    xj h2
    · refine ih (u.g 0 - 8 * w + w) (by omega) (b := b + 1) (di := 0) ?_ ?_
      · simp only [ite_true]; omega
      · exact ⟨⟨F.f1, F.f4, F.g1, F.g2, F.t1⟩, by rcases hw with rfl | rfl <;> (dsimp only; omega), by dsimp only; rw [Nat.succ_mul]; omega, by simp only [ite_true]; rcases hw with rfl | rfl <;> omega,
          by simp only [ite_true]; omega, si, rfl, rfl, by omega, r10, tb, v9, more⟩
    · exact .jmp (g _ ⟨F.f1, F.f4, F.g1, F.g2, F.t1⟩ (more.all (by rcases hw with rfl | rfl <;> omega)))

/-! ### The codes from the rows -/
/-- `a`, moved on by `w` `r` times, as the loads do. -/
def adr (a w : Nat) : Nat → Nat | 0 => a | r + 1 => adr a w r + w
theorem adr_eq {a w : Nat} : ∀ {r : Nat}, adr a w r = a + r * w | 0 => by simp [adr] | r + 1 => by rw [adr, adr_eq, Nat.succ_mul, Nat.add_assoc]
/-- The rows can be read. -/
theorem Flat.rows {K : Nat} {s : St} (H : Flat W A P ops m0 m o w K) (V : Vt A P n k m o w v T b di s) : (s.cx + s.di + 8 * s.si + 16 < 18446744073709551616 ∧ s.ax + s.di < 18446744073709551616) ∧
    ∀ r, r < o.d → W.ro (adr (s.cx + s.di) s.si r) 16 ∧ ∀ j, j < 16 → s.m (adr (s.cx + s.di) s.si r + j) = row (o.region P) w o.d b (di + j) r := by
  obtain ⟨F, ax, cx, g0, gp, si, dh, d16, dl, r10, tb, v9, st⟩ := V
  have hw := H.hw; have hk := H.k; have lt := H.lt; have out := H.E.out H.fits; have bt := H.E.top; have bm := H.bm; have d8 := H.d; have ot := H.E.outTop H.fits
  have room : 8 * w * b + 8 * w ≤ o.k := by rcases hw with rfl | rfl <;> omega
  have cb : (b + 1) * (w * o.d) ≤ o.k * o.d / 8 := by
    rw [Nat.le_div_iff_mul_le (by decide)]
    have := Nat.mul_le_mul_right o.d room
    refine Nat.le_trans (Nat.le_of_eq ?_) this
    simp only [Nat.add_mul, Nat.one_mul]
    congr 1 <;> ac_rfl
  rw [Nat.succ_mul] at cb
  refine ⟨⟨by omega, by omega⟩, fun r hr => ?_⟩
  have rw' : r * w + w ≤ w * o.d := by rw [← Nat.succ_mul, Nat.mul_comm]; exact Nat.mul_le_mul_left w hr
  rw [adr_eq, si, dh, cx]
  have e16 : di + 16 ≤ w := by rcases hw with rfl | rfl <;> omega
  have ro := H.E.blk (A.blk + o.bm + b * (w * o.d) + di + r * w) 16 (by omega) (by omega)
  refine ⟨ro, fun j hj => ?_⟩
  have kept : Kept W m0 s.m := fun i h1 h2 => by rw [st.2 i (by rcases out with h | h <;> omega)]; exact H.kp i h1 h2
  rw [H.E.byte kept ro hj, row, Op.region, H.E.block]
  congr 1; omega
theorem lanes1 {g : Nat → Nat} {j : Nat} : lanes 1 g j = BitVec.ofNat 8 (g j) := by simp [lanes, byteOf, Nat.mod_one]
theorem lane1 {x : Nat → Byte} {j : Nat} : lane 1 x j = (x j).toNat := by simp [lane, le]
theorem masked {a b : Byte} {d : Nat} (h : b = BitVec.ofNat 8 (2 ^ d - 1)) (d8 : d < 8) : (a &&& b).toNat = a.toNat % 2 ^ d := by
  have p := Nat.pow_le_pow_right (n := 2) (by decide) (show d ≤ 8 by omega)
  rw [h, BitVec.toNat_and, BitVec.toNat_ofNat, Nat.mod_eq_of_lt (by omega), Nat.and_two_pow_sub_one_eq_mod]
/-- The value of code `j`. -/
def vals (P : Prog) (o : Op) (w : Nat) (T : Nat → Byte) (j : Nat) : Byte := T (Huffman.code (o.region P) (vert w o.d j) o.d)
/-- The value for a code, where there are `z` of them. -/
def pickT (z : Nat) (T : Nat → Byte) (c : Byte) : Byte := if c.toNat < z then T c.toNat else 0
theorem codes_ok (hw : w = 16 ∨ w = 64) (d16 : di % 16 = 0) (dl : di < w) {z : Nat} (hz : 2 ^ o.d ≤ z) {R : Nat → Nat → Byte} {V V' : Fin 26 → Nat → Byte}
    (hR : ∀ r, r < o.d → ∀ j, j < 16 → R r j = row (o.region P) w o.d b (di + j) r)
    (h : ∀ i, i ∈ regs → ∀ j, j < 16 → V' i j = pickT z T (V i j))
    (cd : ∀ t x, t < 8 → x < 16 → (V (rg t) x).toNat = le (fun r => R r x) 0 o.d / 2 ^ (t * o.d) % 2 ^ o.d) : Codes w b di (vals P o w T) V' := by
  intro t x q8 hx
  have c := cd t x q8 hx
  rw [le_congr (m' := row (o.region P) w o.d b (di + x)) fun r hr => by rw [Nat.zero_add]; exact hR r hr x hx, ← vert_code hw q8 (by rcases hw with rfl | rfl <;> omega)] at c
  have l : Huffman.code (o.region P) (vert w o.d (8 * w * b + t * w + (di + x))) o.d < 2 ^ o.d := by
    rw [vert_code hw q8 (by rcases hw with rfl | rfl <;> omega)]; exact Nat.mod_lt _ (Nat.pow_pos (by decide))
  rw [h _ (rg_mem q8) x hx, pickT, c, ite_eq_left (by omega)]; rfl

/-! ### One loop for each number of bits -/
/-- A lookup in 16, 32 or 64 bytes. -/
def look (l : List X) (i : Fin 26) : List (Ln Lab) := [.i (.neon (.tbl false (.v i) (.v i) l))]
/-- The rest of a loop, once the codes are in the registers. -/
theorem flat_end (hw : w = 16 ∨ w = 64) {K : Fin 26 → List (Ln Lab)} {L : Lab} {z : Nat} (hz : 2 ^ o.d ≤ z) {b di : Nat} {s u : St} (V : Vt A P n k m o w (vals P o w T) T b di s)
    (g : ∀ u, Vt A P n k m o w (vals P o w T) T b di u → u.r8 = u.ax + di → Codes w b di (vals P o w T) u.v → Run code W Q (strs regs ++ endI L) u)
    (hK : ∀ (u : St) (i : Fin 26) (c'' : List (Ln Lab)), i ∈ regs → Table o.d T u.v →
      (∀ V, (∀ x, x ≠ i → x ≠ 24 → V x = u.v x) → (∀ j, j < 16 → V i j = pickT z T (u.v i j)) → Run code W Q c'' { u with v := V }) → Run code W Q (K i ++ c'') u)
    {R : Nat → Nat → Byte} (hR : ∀ r, r < o.d → ∀ j, j < 16 → R r j = row (o.region P) w o.d b (di + j) r)
    (same : u.f1 = s.f1 ∧ u.f4 = s.f4 ∧ u.g = s.g ∧ u.t1 = s.t1 ∧ u.ax = s.ax ∧ u.cx = s.cx ∧ u.si = s.si ∧ u.di = s.di ∧ u.r10 = s.r10 ∧ u.m = s.m ∧ u.r8 = s.ax + s.di)
    (tb : ∀ x, x ∈ tabs → u.v x = s.v x)
    (cd : ∀ t x, t < 8 → x < 16 → (u.v (rg t) x).toNat = le (fun r => R r x) 0 o.d / 2 ^ (t * o.d) % 2 ^ o.d) : Run code W Q (regs.flatMap K ++ (strs regs ++ endI L)) u := by
  obtain ⟨e1, e2, e3, e4, e5, e6, e7, e8, e9, e10, e11⟩ := same
  have T' := V.tb.of tb
  refine looks_ok u (tab := pickT z T) (fun u' i c'' hi h g' => hK u' i c'' hi (T'.of' h) g') regs u (by decide) (fun _ h => h) (fun _ _ _ => rfl) fun V' h1 h2 => ?_
  have F := V.F
  refine g _ ⟨⟨e1.trans F.f1, e2.trans F.f4, by dsimp only; rw [e3]; exact F.g1, by dsimp only; rw [e3]; exact F.g2, e4.trans F.t1⟩, e5.trans V.ax, e6.trans V.cx, by dsimp only; rw [e3]; exact V.g0,
    by dsimp only; rw [e3]; exact V.gp, e7.trans V.si, e8.trans V.dh, V.d16, V.lt, e9.trans V.r10, T'.of' h1, fun j => by dsimp only; rw [h1 9 (by decide) (by decide), tb 9 (by decide)]; exact V.v9 j, by dsimp only; rw [e10]; exact V.st⟩ ?_ (codes_ok hw V.d16 V.lt hz hR h2 cd)
  dsimp only; rw [e11, e5, V.dh]
end Minlz.Huffman.ARM64
