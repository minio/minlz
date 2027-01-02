import Minlz.Embed
import Minlz.Encode.Routines
import Minlz.Spare
import Minlz.Bits
/-! Whether an entry of the phrase book is what comes next in the source. The hash table only proposes a number. The routine compares all bytes, so that no
number that the table may hold makes an encoder wrong. -/
namespace Minlz.Encode
open Minlz.Asm
set_option maxHeartbeats 1000000

/-- The phrase book `K` as Go's `parseDictPhrases` leaves it: for each number, the directory at `D` has where the entry begins behind `B` and, in the top byte, its
length. 64 bytes from where it begins may be read. -/
structure Book (W : World) (m : Nat → Byte) (K : Nat → List Byte) (D B : Nat) : Prop where
  dir : Rds W D 262144
  top : D + 262144 < 281474976710656
  ent : ∀ e, e < 65536 → ∃ o, le m (D + e * 4) 4 = o + 16777216 * (K e).length ∧ (K e).length ≤ 64 ∧ o < 16777216 ∧ (Rds W (B + o) 64 ∧ B + o + 64 < 281474976710656) ∧
    ∀ j (h : j < (K e).length), m (B + o + j) = (K e)[j]
/-- Entry `e`, of `n` bytes, is what the source has from byte `p` on. -/
structure Found (W : World) (m : Nat → Byte) (K : Nat → List Byte) (p e n : Nat) : Prop where
  num : e < 65536
  len : (K e).length = n
  six : 6 ≤ n
  fit : W.slo + p + n ≤ W.shi
  eq : ∀ j (h : j < (K e).length), m (W.slo + p + j) = (K e)[j]

/-- The low `n` bytes agree if nothing is left of the difference when it is shifted up by the others. -/
theorem shl_bytes {m : Nat → Byte} {A B n : Nat} (hn : n ≤ 8) (h : (le m A 8 ^^^ le m B 8) * 2 ^ (64 - 8 * n) % 18446744073709551616 = 0) :
    ∀ i, i < n → m (A + i) = m (B + i) := by
  have e : (le m A 8 ^^^ le m B 8) % 2 ^ (8 * n) = 0 := by
    have p : 18446744073709551616 = 2 ^ (8 * n) * 2 ^ (64 - 8 * n) := by rw [← Nat.pow_add, show 8 * n + (64 - 8 * n) = 64 by omega]
    rw [p, Nat.mul_mod_mul_right] at h
    exact (Nat.mul_eq_zero.mp h).resolve_right (Nat.pos_iff_ne_zero.mp (Nat.pow_pos (by decide)))
  rw [Nat.xor_mod_two_pow, xor_eq, show 2 ^ (8 * n) = 256 ^ n by rw [Nat.pow_mul]] at e
  intro i hi
  rw [← byte_le m A (w := 8) (by omega), ← byte_le m B (w := 8) (by omega), ← byte_low hi, e, byte_low hi]

theorem shl_eq {m : Nat → Byte} {A B A' B' n e : Nat} (h : (le m A 8 ^^^ le m B 8) * 2 ^ e % 18446744073709551616 = 0) (hn : n ≤ 8) (he : e = 64 - 8 * n)
    (hA : A = A') (hB : B = B') : ∀ i, i < n → m (A' + i) = m (B' + i) := by subst he hA hB; exact shl_bytes hn h

namespace Phrase
variable {v : Sh} {a : Arch} {d k : Nat} {W : World} {P : St → Prop} {K : Nat → List Byte}
/-- Where the number comes in, still inverted, and where it goes out. -/
@[reducible] def raw : Sh → Arch → R | .d, _ | .e, _ => .r9 | _, .amd64 => .cx | .a, .arm64 => .f0 | .b, .arm64 => .cx | .c, .arm64 => .f1
@[reducible] def num : Arch → R | .amd64 => .g 12 | .arm64 => .f1
/-- What has the address in the source, if more than 8 bytes are compared. In the shape `d` this is the register that had the position. -/
@[reducible] def ptr : Sh → Arch → R | .d, _ => .bx | .e, .amd64 => .t1 | .e, .arm64 => .f0 | _, _ => .cx
/-- The encoders of SIMD blocks, with the shapes `d` and `e`, have the source's length in another place. -/
def Len (W : World) : Sh → Prop | .d | .e => W.args 2 = W.shi - W.slo | _ => True
/-- What the routine leaves alone. -/
@[reducible] def keep (v : Sh) (a : Arch) : List R :=
  [.ax, .dx, .si, .di, .r12, .r13, .r14, .r15, .bp, .f2, .f3, .f4, .g 0, .g 1, .g 2, .g 3, .g 4, .g 5, .g 6, .g 7, .g 8, .g 9, .g 10, .g 11, .g 13] ++
  match v, a with
  | .d, .amd64 => [.f0, .f1] | .d, .arm64 => [.f0] | _, .amd64 => [.bx, .f0, .f1] | .a, .arm64 | .e, .arm64 => [.bx] | _, .arm64 => [.bx, .f0]
/-- What it says at its two ends. -/
structure Ends (P : St → Prop) (W : World) (K : Nat → List Byte) (v : Sh) (a : Arch) (e : Nat) (s : St) : Prop where
  none : ∀ t, Same (keep v a) s t → t.m = s.m → P { t with rt := 0 }
  eq : ∀ t, Same (keep v a) s t → t.m = s.m → t.get (num a) = e → Found W s.m K s.bx e t.r10 → P { t with rt := 1 }

set_option hygiene false in
/-- `xs`, where `hd`, `hb` and `hs` say that the directory, the entry and the source may be read. -/
macro "xp" : tactic => `(tactic| repeat
  (refine Run.i ?_ ?_
   · first | exact trivial | exact Option.some_ne_none _ | (run_ok; nw; first | exact hd _ _ (by omega) (by omega) | exact hb _ _ (by omega) (by omega) | exact hs _ _ (by omega) (by omega) | omega)
   run_next
   try dsimp only [Y.next, Z.next, St.set, St.get, St.fl]
   nw))

theorem none_ok {e} {s t : St} (E : Ends P W K v a e s) (h : Same (keep v a) s t) (m : t.m = s.m) : Run (code d k v a) W P (code d k v a .none) t := by
  cases v <;> cases a <;> exact .i trivial (.ret (E.none t h m))
theorem eq_ok {e} {s t : St} (E : Ends P W K v a e s) (h : Same (keep v a) s t) (m : t.m = s.m) (n : t.get (num a) = e) (f : Found W s.m K s.bx e t.r10) :
    Run (code d k v a) W P (code d k v a .eq) t := by
  cases v <;> cases a <;> exact .i trivial (.ret (E.eq t h m n f))

/-- Of the entry's `n` bytes at `O`, the first `r11` agree with the source, and more than 8 are left. -/
theorem loop {e n O} {s0 : St} (E : Ends P W K v a e s0) (he : e < 65536) (hl : (K e).length = n) (n0 : 8 < n) (n1 : n ≤ 64) (hO : O + 64 < 281474976710656) (hb : Rds W O 64)
    (hs : Rds W (W.slo + s0.bx) n) (fit : W.slo + s0.bx + n ≤ W.shi) (st : W.shi < 281474976710656) (hK : ∀ j (h : j < (K e).length), s0.m (O + j) = (K e)[j]) :
    ∀ s : St, Same (keep v a) s0 s → s.m = s0.m → s.get (num a) = e → s.get (ptr v a) = W.slo + s0.bx → s.r9 = O → s.r10 = n → s.r11 + 8 < n →
      (∀ i, i < s.r11 → s0.m (W.slo + s0.bx + i) = s0.m (O + i)) → Run (code d k v a) W P (code d k v a .loop) s := by
  intro s; generalize hj : n - s.r11 = j
  induction j using Nat.strongRecOn generalizing s with
  | _ j ih =>
  intro h m hn c9 c1 c2 c3 g
  have hd := hb
  have b := fun x => le_lt s.m x 8
  have x1 := b (s.get (ptr v a) + s.r11); have x2 := b (s.r9 + s.r11); have x3 := b (s.get (ptr v a) + s.r10 - 8); have x4 := b (s.r9 + s.r10 - 8)
  have step : ∀ x, x + 8 ≤ n → le s.m (s.get (ptr v a) + x) 8 = le s.m (s.r9 + x) 8 → ∀ i, i < 8 → s0.m (W.slo + s0.bx + (x + i)) = s0.m (O + (x + i)) := by
    intro x _ q i hi
    have := le_bytes q i hi
    rw [m, c9, c1] at this
    rw [← Nat.add_assoc, ← Nat.add_assoc]; exact this
  cases v <;> cases a <;>
  each_goal
    dsimp only [ptr, St.get] at c9 x1 x3 step
    uc; xp; xj c
    · exact none_ok E (h.trans (by same)) m
    have g' : ∀ i, i < s.r11 + 8 → s0.m (W.slo + s0.bx + i) = s0.m (O + i) := by
      intro i hi
      by_cases q : i < s.r11
      · exact g i q
      · have := step s.r11 (by omega) c (i - s.r11) (by omega)
        rwa [show s.r11 + (i - s.r11) = i by omega] at this
    xp; xj c'
    · exact ih (n - (s.r11 + 8)) (by omega) _ (by dsimp only) (h.trans (by same)) m hn c9 c1 c2 (by om) g'
    xp; xj c'
    · exact none_ok E (h.trans (by same)) m
    refine .jmp (eq_ok E (h.trans (by same)) m hn ⟨he, hl.trans c2.symm, by om, by om, fun j hj => ?_⟩)
    rw [← hK j hj]
    by_cases q : j < s.r11 + 8
    · exact g' j q
    · have := step (s.r10 - 8) (by omega) (by rw [← Nat.add_sub_assoc (by omega), ← Nat.add_sub_assoc (by omega)]; exact c') (j - (s.r10 - 8)) (by omega)
      rwa [show s.r10 - 8 + (j - (s.r10 - 8)) = j by omega] at this

/-- **The comparison.** At the end `eq`, the entry whose number is in `num` is what the source has at `bx`. At the end `none`, nothing is claimed. -/
theorem run (v : Sh) (a : Arch) (s : St) (B : Book W s.m K (W.args d) (W.args k)) (hsi : s.si = W.slo) (st : W.shi < 281474976710656) (hp : W.slo + s.bx + 8 ≤ W.shi)
    (hr : s.get (raw v a) < 65536) (ln : Len W v) (E : Ends P W K v a (s.get (raw v a) ^^^ 65535) s) : Run (code d k v a) W P (code d k v a .start) s := by
  have he : s.get (raw v a) ^^^ 65535 < 65536 := Nat.xor_lt_two_pow (n := 16) hr (by decide)
  obtain ⟨hd, t1, ent⟩ := B
  obtain ⟨o, e1, e2, e3, ⟨hb, t2⟩, e5⟩ := ent _ he
  have hs : Rds W W.slo (W.shi - W.slo) := fun x k h1 h2 => .inr (.inl (by omega))
  have mr : s.get (raw v a) % W32 = s.get (raw v a) := Nat.mod_eq_of_lt (by omega)
  obtain ⟨q, hq⟩ : ∃ q, q = s.get (raw v a) ^^^ 65535 := ⟨_, rfl⟩
  rw [← hq] at he e1 e2 e5 E
  obtain ⟨n, hn⟩ : ∃ n, n = (K q).length := ⟨_, rfl⟩
  rw [← hn] at e1 e2
  have b1 := le_lt s.m (W.slo + s.bx) 8; have b2 := le_lt s.m (W.args k + o) 8
  cases v <;> cases a <;>
  each_goal
    dsimp only [raw, St.get] at mr hq
    dsimp only [Len] at ln
    uc
    refine Run.i trivial ?_
    run_next; dsimp only [Y.next, St.set, St.get, St.fl]; rw [mr, ← hq]
    xp; xj c
    · exact none_ok E (by same) rfl
    xp; xj c'
    · uc; xp; xj c2
      · exact none_ok E (by same) rfl
      xp
      refine .jmp (loop E he hn.symm (by omega) e2 (by omega) hb (fun x k h1 h2 => .inr (.inl (by omega))) (by omega) st e5 _ (by same) rfl rfl (by dsimp only [ptr, St.get]; om) (by om) (by om) (by om) ?_)
      intro i hi; exact absurd hi (Nat.not_lt_zero i)
    xp; xj c2
    · exact none_ok E (by same) rfl
    have z := shl_eq (n := n) (A' := W.args k + o) (B' := W.slo + s.bx) c2 (by omega) (by omega) (by omega) (by omega)
    exact .jmp (eq_ok E (by same) rfl rfl ⟨he, by om, by om, by om, fun j hj => (z j (by omega)).symm.trans (e5 j hj)⟩)

/-- The slots that it leaves alone. On amd64, it keeps a number in one. -/
@[reducible] def spare : Arch → R → Bool | .amd64, .g n => n != 12 | .arm64, .g _ => true | _, _ => false
theorem spares (v : Sh) (a : Arch) : ∀ l, (code d k v a l).all (Ln.spares (spare a)) = true := by cases v <;> cases a <;> spares
/-- A copy of the routine in an encoder. -/
theorem uses {L : Type} {co : L → List (Ln L)} {ρ : Ren} {Q : St → Prop} {f : Lab → L} (C : Emb2 (code d k v a) co f ρ ends) (s : St) (B : Book W s.m K (W.args d) (W.args k))
    (hS : s.get (ρ.to .si) = W.slo) (st : W.shi < 281474976710656) (hp : W.slo + s.get (ρ.to .bx) + 8 ≤ W.shi) (hr : s.get (ρ.to (raw v a)) < 65536) (ln : Len W v)
    (none : ∀ u : St, Same ((keep v a).map ρ.to) s u → u.m = s.m → (∀ n, (a = .amd64 → n ≠ 12) → u.get (ρ.to (.g n)) = s.get (ρ.to (.g n))) → Run co W Q (co (f .none)) u)
    (eq : ∀ u : St, Same ((keep v a).map ρ.to) s u → u.m = s.m → (∀ n, (a = .amd64 → n ≠ 12) → u.get (ρ.to (.g n)) = s.get (ρ.to (.g n))) → Found W s.m K (s.get (ρ.to .bx)) (u.get (ρ.to (num a))) (u.get (ρ.to .r10)) → Run co W Q (co (f .eq)) u) :
    Run co W Q (co (f .start)) s := by
  have R : Run (code d k v a) W (fun v' => Same (keep v a) (s.ren ρ.to) v' ∧ v'.m = s.m ∧
      (v'.rt = 0 ∨ v'.rt = 1 ∧ Found W s.m K (s.get (ρ.to .bx)) (v'.get (num a)) (v'.get .r10))) (code d k v a .start) (s.ren ρ.to) :=
    run v a _ B (by rw [← hS, ← get_ren]) st (by rw [← get_ren] at hp; exact hp) (by rw [get_ren]; exact hr) ln
      ⟨fun t h m => ⟨Same.rt.mpr h, m, .inl rfl⟩, fun t h m n g => ⟨Same.rt.mpr h, m, .inr ⟨rfl, by
        have e : ∀ r, ({ t with rt := 1 } : St).get r = t.get r := fun r => get_m t t.m 1 r
        rw [e, e, n, ← get_ren]; exact g⟩⟩⟩
  refine C.call .start rfl s (R.spare (spare a) (spares v a) _ (spares v a _) fun _ _ => rfl) ?_
  · intro l n hl u ⟨⟨h, m, r⟩, sl⟩
    have e : ∀ r, ({ u.ren ρ.to with rt := n } : St).get r = u.get (ρ.to r) := fun r => (get_m (u.ren ρ.to) u.m n r).trans (get_ren _ _ _)
    have sl' : ∀ n, (a = .amd64 → n ≠ 12) → u.get (ρ.to (.g n)) = s.get (ρ.to (.g n)) := fun n hn => by
      have := sl (.g n) (by cases a <;> simp [spare] at hn ⊢ <;> exact hn); rwa [e, get_ren] at this
    cases l <;> cases hl
    · exact none u (Same.rt.mp h).ren m sl'
    · obtain r | ⟨_, g⟩ := r
      · cases r
      rw [e, e] at g
      exact eq u (Same.rt.mp h).ren m sl' g
theorem use {L : Type} {co : L → List (Ln L)} {ρ : Ren} {Q : St → Prop} {f : Lab → L} (C : Emb2 (code d k v a) co f ρ ends) (s : St) (B : Book W s.m K (W.args d) (W.args k))
    (hS : s.get (ρ.to .si) = W.slo) (st : W.shi < 281474976710656) (hp : W.slo + s.get (ρ.to .bx) + 8 ≤ W.shi) (hr : s.get (ρ.to (raw v a)) < 65536) (ln : Len W v)
    (none : ∀ u : St, Same ((keep v a).map ρ.to) s u → u.m = s.m → Run co W Q (co (f .none)) u)
    (eq : ∀ u : St, Same ((keep v a).map ρ.to) s u → u.m = s.m → Found W s.m K (s.get (ρ.to .bx)) (u.get (ρ.to (num a))) (u.get (ρ.to .r10)) → Run co W Q (co (f .eq)) u) :
    Run co W Q (co (f .start)) s :=
  uses C s B hS st hp hr ln (fun u h m _ => none u h m) fun u h m _ g => eq u h m g
end Minlz.Encode.Phrase
