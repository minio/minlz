import Minlz.Simd.Encode.Hit
/-! The search for a match, for the two fastest levels. -/
namespace Minlz.SimdEnc
open Minlz.Asm
open Minlz.Simd (Streams Match)
open Minlz.Encode (at')
set_option maxHeartbeats 100000000
variable {l : L} {v : V} {a : Arch} {W : World} {src : Bytes} {H : Nat → Byte} {B d : Nat} {z z0 : Streams}

/-- The search does its work, for one level, entry size and architecture. -/
def SearchOk (l : L) (v : V) (a : Arch) : Prop :=
  ∀ {W : World} {src : Bytes} {H : Nat → Byte} {B : Nat} {z z0 : Streams}, Env W src H v.w (size l v) → ∀ s : St, Srch l v W src H z0 z B s → Goes l v a W src H z0 s.bx →
    Run (code l v a) W (Post W src H v.w (size l v) z0) (code l v a .search) s

/-- The same offset as before fits one byte further on. -/
theorem search_rep (hl : l ≠ .better) (E : Env W src H v.w (size l v)) {q : Nat} (t : St) (I : Walk l v W src H z0 z B t) (si : t.si = W.tlo) (bx : t.bx = q) (l1 : z.pos ≤ q ∧ 1 ≤ q) (hB : B ≤ q + 2) (le : q + 12 ≤ src.length)
    (r : Rp src z.rep (q + 1) (q + 5)) (k : Goes l v a W src H z0 q) : Run (code l v a) W (Post W src H v.w (size l v) z0) (code l v a .repeat) t := by
  subst bx
  refine repeat_ok E t I (by omega) r fun u p1 p2 p3 p4 p5 p6 p7 m => ?_
  simp only [Same, St.get, and_true] at p1
  have I' : Walk l v W src H z0 z B u := I.on (by simp only [Same, St.get, and_true]; omega) (by rw [p2]; exact I.core.mm)
  have go := rep_copy_ok E u I' (fun _ => by omega) (by omega) (by omega) (by omega) k p5 m p7
  cases l <;> first | exact absurd rfl hl | (cases v <;> cases a <;> exact .jmp go)

set_option hygiene false in
/-- One case of the search. The cases are theorems of their own because each one takes a minute and a gigabyte. -/
macro "search_case" : tactic => `(tactic|
  (intro W src H B z z0 E s I k
   obtain ⟨I, tabs, ⟨l1, l2, l3, l4⟩, cx⟩ := I
   have C := I.core; have M := C.mm.up l3; have R := C.room
   have dx := C.dx
   core E, C
   have e7 := E.tab
   have hx := le_lt (at' src) s.bx 8
   rw [← cx] at hx; simp only [Nat.reducePow] at hx
   dsimp only [Tabs] at tabs
   dsimp only [V.w, size] at E M e7
   uc; xq; xi c1
   · exact done_ok E _ (C.on (by same) M) I.keep
   have h12 : s.bx + 12 ≤ src.length := by omega
   xq; xj c2
   · exact search_rep (by nofun) E _ (I.on (by same) M) (by exact tabs) rfl ⟨l1, by omega⟩ (by om) h12 (by found cx, c2) k
   clear c2
   xq; xj c3
   · exact hit_ok (by nofun) E _ (I.on (by same) M) (by om) (by om) (by om) (by om) (by dsimp only [L.min]; found cx, c3) (by om) (by om) k
   clear c3
   xq; xj c4
   · uc; xq
     exact .jmp (hit_ok (by nofun) E _ (I.on (by same) M) (by om) (by om) (by om) (by om) (by dsimp only [L.min]; found cx, c4) (by om) (by om) k)
   clear c4
   xq; xj c5
   · uc; xq
     exact .jmp (hit_ok (by nofun) E _ (I.on (by same) M) (by om) (by om) (by om) (by om) (by dsimp only [L.min]; found cx, c5) (by om) (by om) k)
   clear c5
   xq
   exact .jmp (k.search _ _ z ⟨I.on (by same) M, by om, ⟨by om, by om, by om, by om⟩, by (try dsimp only); congr 1; omega⟩ (by om))))

theorem search_fast_w4_amd64 : SearchOk .fast .w4 .amd64 := by search_case
theorem search_fast_w4_arm64 : SearchOk .fast .w4 .arm64 := by search_case
theorem search_fast_w2_amd64 : SearchOk .fast .w2 .amd64 := by search_case
theorem search_fast_w2_arm64 : SearchOk .fast .w2 .arm64 := by search_case
theorem search_mid_w4_amd64 : SearchOk .mid .w4 .amd64 := by search_case
theorem search_mid_w4_arm64 : SearchOk .mid .w4 .arm64 := by search_case
theorem search_mid_w2_amd64 : SearchOk .mid .w2 .amd64 := by search_case
theorem search_mid_w2_arm64 : SearchOk .mid .w2 .arm64 := by search_case

theorem search_ok (hl : l ≠ .better) : SearchOk l v a := by
  cases l
  case better => exact absurd rfl hl
  all_goals cases v <;> cases a
  · exact search_fast_w4_amd64
  · exact search_fast_w4_arm64
  · exact search_fast_w2_amd64
  · exact search_fast_w2_arm64
  · exact search_mid_w4_amd64
  · exact search_mid_w4_arm64
  · exact search_mid_w2_amd64
  · exact search_mid_w2_arm64
end Minlz.SimdEnc
