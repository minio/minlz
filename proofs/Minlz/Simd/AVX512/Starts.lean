import Minlz.Simd.AVX512.Firsts
import Minlz.Simd.AMD64.Delta
/-! The copies of the loops with AVX-512: how an operation begins, and what is added to its literals. -/
namespace Minlz.Simd.AVX512
open Minlz.Asm Minlz.AMD64
set_option maxHeartbeats 1000000
set_option linter.unusedSimpArgs false
variable {q : Par} {m0 m : Nat → Byte} {Q : St → Prop} {p : Pos} {f d mn cl : Bool} {e : Esc} {ρ : Bool} {F : Pos} {S X t : Nat} {s : St}

/-- The register for where the bytes are that are added to the literals. -/
@[reducible] def GR : Bool → R | true => .r9 | false => .r10
@[reducible] def GT : Bool → R | true => .r10 | false => .r11
@[reducible] def clampS (cl : Bool) (c : L) : L := if cl then .i (.cmp .q .si (.r .di)) :: .i (.csel .a .q .si .di .si) :: c else c
@[reducible] def addV (mn : Bool) (c : L) : L := .i (.avx (.reg (.bin .addb (if mn then 512 else 256)) 13 13 14 0)) :: c
@[reducible] def loopI (f d cl : Bool) (e : Esc) : L := tokenI f d (many e) (.i (.avx (.ld (wd (many e)) 13 (a1 .dx))) :: (match d, f with
  | false, _ => firstI f d cl e
  | true, false => clampS cl [.i (.mov .q (GR (many e)) (.r .di)), .i (.subs (GR (many e)) (GR (many e)) (.r .si)), .i (.cmp .q .si (.i 32)), .jcc .b (cq cl .dpattern), .i (.avx (.ld 32 14 (a2 .cx (GR (many e))))), .jmp (cq cl .dadd)]
  | true, true => .i (.mov .d .r10 (.i 32)) :: .i (.cmp .q .si (.r .r10)) :: .i (.csel .b .q .si .r10 .si) :: clampS cl (.i (.mov .q .r10 (.r .di)) :: .i (.subs .r10 .r10 (.r .si)) :: .i (.avx (.ld 32 14 (a2 .cx .r10))) ::
      addV (many e) (firstI f d cl e))))
theorem code_loop : ∀ ρ f d cl e, code ρ f d e (cq cl .loop) = loopI f d cl e := by
  intro ρ f d cl e; cases ρ <;> cases e <;> cases f <;> cases d <;> cases cl <;> rfl
theorem code_dadd : ∀ ρ cl e, code ρ false true e (cq cl .dadd) = addV (many e) (firstI false true cl e) ∧ code ρ false true e (cq cl .dpattern) = [.i (.glob (GT (many e)) 1), .i (.shl .q .si .si 5),
    .i (.avx (.ld 32 14 (a2 (GT (many e)) .si))), .i (.avx (.permbm 14 14 (a2 .cx (GR (many e))))), .jmp (cq cl .dadd)] := by
  intro ρ cl e; cases ρ <;> cases e <;> cases cl <;> exact ⟨rfl, rfl⟩

section
variable (O : Now ρ q F m0 f d cl e p t) (K : Kept q.W m0 s.m)
  (g : ∀ u, LitB d (many e) (!many e || f && d) q p s.m (litLen q.c t p).1 (offv q.fl q.c q.k q.p q.i) t (litLen q.c t p).2 (litLen q.c t p).1 u → Asm.Run (code ρ f d e) q.W Q (litbackI f d cl e) u)
include O K g
/-- The token is read, where it is needed, and then the first literals. -/
theorem head_ok {c' : L} (R : RgS d (many e) q p.lit p.len p.last p.esc s)
    (next : ∀ u, RgS d (many e) q p.lit p.len p.last p.esc u → u.m = s.m → ((!many e || f && d) = true → u.get (MR d) = t) → (∀ j, j < wd (many e) → el 8 (u.zs.z 13) j = q.c.lits (p.lit + j)) → Asm.Run (code ρ f d e) q.W Q c' u) :
    Asm.Run (code ρ f d e) q.W Q (tokenI f d (many e) (.i (.avx (.ld (wd (many e)) 13 (a1 .dx))) :: c')) s := by
  have E := O.E; have top := E.top; have room := E.room
  have lt := O.C.lt; have l3 := O.lens.1
  have gt := E.tok (q.A.tok + (q.k + q.i)) 1 (by omega) (by omega)
  have gl : q.W.ro (q.A.lit + p.lit) (wd (many e)) := E.lit _ _ (by omega) (by simp only [wd]; split <;> omega)
  have w0 : 0 < wd (many e) := by simp only [wd]; split <;> omega
  have w64 : wd (many e) ≤ 64 := by simp only [wd]; split <;> omega
  have bt := E.bnd gt (by decide); have bl := E.bnd gl w0
  have ld : ∀ u, RgS d (many e) q p.lit p.len p.last p.esc u → u.m = s.m → ((!many e || f && d) = true → u.get (MR d) = t) → Asm.Run (code ρ f d e) q.W Q (.i (.avx (.ld (wd (many e)) 13 (a1 .dx))) :: c') u := by
    intro u R' em mr
    have dx := R'.dx
    generalize wd (many e) = w at *
    zl (by rw [dx]; exact gl)
    refine next _ R'.z13 em ?_ fun j hj => ?_
    · intro h; have := mr h; cases d <;> exact this
    · rw [setz_same, el_vec (by omega), ite_eq_left hj, em, dx, E.byte K gl hj, Nat.add_assoc, O.H.lit]
  unfold tokenI
  split
  · next h =>
    have bx := R.bx; have ix' : s.get (XR d) = q.i := by have := R.ix; cases d <;> exact this
    have v : le s.m (s.bx + s.get (XR d)) 1 = t := by rw [bx, ix', Nat.add_assoc, E.le K gt, le_one, O.H.tok, O.ht]
    cases d <;>
    each_goal
      rn
      xr (by rw [bx, ix', Nat.add_assoc]; exact gt)
      rw [v]
      exact ld _ (R.to R.dx R.di R.si R.rt) rfl fun _ => rfl
  · next h => exact ld s R rfl fun x => absurd x h

/-- In blocks without differences nothing is added. -/
theorem plain_ok (hd : d = false) (R : RgS d (many e) q p.lit p.len p.last p.esc s) : Asm.Run (code ρ f d e) q.W Q (loopI f d cl e) s := by
  subst hd
  refine head_ok O K g R fun u R' em mr hz => first_ok O (em ▸ K) R' mr (fun j hj => ?_) (em ▸ g)
  rw [hz j hj, lit, Nat.add_sub_cancel_left, refm, ite_eq_left (.inl O.delta)]; simp

/-- What is added comes from `r` back, and is in register 14. -/
theorem add_ok {r : Nat} (hd : d = true) (hr : r = min (if f then max p.last 32 else p.last) p.len) (zero : p.len = 0 → s.m q.W.lo = 0) {u : St} (R : RgS d (many e) q p.lit p.len S p.esc u) (em : u.m = s.m)
    (mr : (!many e || f && d) = true → u.get (MR d) = t) (hz : ∀ j, j < wd (many e) → el 8 (u.zs.z 13) j = q.c.lits (p.lit + j))
    (h14 : ∀ j, j < 64 → el 8 (u.zs.z 14) j = if j < 32 then s.m (q.W.lo + p.len - r + Simd.ix r j) else 0) : Asm.Run (code ρ f d e) q.W Q (addV (many e) (firstI f d cl e)) u := by
  subst hd
  refine .i trivial (first_ok O (em ▸ K) (S := S) (s := u.setz 13 _) ?_ mr (fun j hj => ?_) (em ▸ g))
  · exact R.z13
  · have ha : el 8 (bin .addb (if many e = true then 512 else 256) (u.zs.z 13) (u.zs.z 14)) j = el 8 (u.zs.z 13) j + el 8 (u.zs.z 14) j := by
      simp only [wd] at hj
      split at hj
      · next h => rw [h, ite_eq_left rfl]; exact el_bin (w := 8) (n := 64) rfl rfl (by decide) hj
      · next h =>
        rw [ite_eq_right h, bin, el_low (by omega) (by decide)]; exact el_els (by decide) (by decide) (show j < 64 by omega)
    have w64 : j < 64 := by simp only [wd] at hj; split at hj <;> omega
    rw [setz_same]
    show el 8 (bin _ _ _ _) j = _
    rw [ha, hz j hj, h14 j w64, lit, Nat.add_sub_cancel_left]
    congr 1
    show _ = refm q.c p.last p.len u.m (q.W.lo + p.len) j
    rw [em]
    by_cases h : j < 32
    · rw [ite_eq_left h, refm_ix (r := r) O.delta (by rw [O.flat]; exact hr) O.last.2 zero h]
    · rw [ite_eq_right h, refm, ite_eq_left (.inr (.inl (by omega)))]

/-- From `r` back, for offsets of 32 or more, or by a row of the table. -/
theorem delta_ok (hd : d = true) (hf : f = false) (zero : p.len = 0 → s.m q.W.lo = 0) (R : RgS d (many e) q p.lit p.len p.last p.esc s) : Asm.Run (code ρ f d e) q.W Q (loopI f d cl e) s := by
  subst hd hf
  have E := O.E; have top := E.top; have room := E.room; have pl : p.len ≤ F.len := by have := O.lens; omega
  refine head_ok O K g R fun u R' em mr hz => ?_
  have add := fun r hr S u => add_ok (r := r) (S := S) O K g rfl hr zero (u := u)
  clear g
  have go : ∀ r, r = min p.last p.len → ∀ v, v.si = r → (∀ S, RgS true (many e) q p.lit p.len S p.esc { v with si := S }) → v.m = s.m → ((!many e || false && true) = true → v.r9 = t) → (∀ j, j < wd (many e) → el 8 (v.zs.z 13) j = q.c.lits (p.lit + j)) →
      Asm.Run (code ρ false true e) q.W Q [.i (.mov .q (GR (many e)) (.r .di)), .i (.subs (GR (many e)) (GR (many e)) (.r .si)), .i (.cmp .q .si (.i 32)), .jcc .b (cq cl .dpattern), .i (.avx (.ld 32 14 (a2 .cx (GR (many e))))), .jmp (cq cl .dadd)] v := by
    intro r hr v si Rv em mr hz
    have cx : v.cx = q.W.lo := (Rv 0).cx; have di : v.di = p.len := (Rv 0).di
    have hr' : r ≤ p.len := by omega
    have R0 := Rv r
    have K' : Kept q.W m0 v.m := em ▸ K
    have ad' := fun S u => add r hr S u
    have fin : ∀ u, RgS true (many e) q p.lit p.len u.si p.esc u → u.m = s.m → ((!many e || false && true) = true → u.r9 = t) → (∀ j, j < wd (many e) → el 8 (u.zs.z 13) j = q.c.lits (p.lit + j)) →
        (∀ j, j < 64 → el 8 (u.zs.z 14) j = if j < 32 then s.m (q.W.lo + p.len - r + Simd.ix r j) else 0) → Asm.Run (code ρ false true e) q.W Q (code ρ false true e (cq cl .dadd)) u := by
      intro u Ru em mr hz h14
      rw [(code_dadd ρ cl e).1]
      exact ad' _ u Ru em mr hz h14
    have hp := (code_dadd ρ cl e).2
    have z13 : ∀ (zs : Zs) {y : BitVec 512} {j : Nat}, el 8 ((zs.setz 14 y).z 13) j = el 8 (zs.z 13) j := fun zs y j => by rw [setz_ne (by decide)]
    have R14 : ∀ {S ax bx cx dx di x si f4 rt : Nat} {g : Fin 26 → Nat} {zs : Zs} {y : BitVec 512}, Rg true (many e) q p.lit p.len S p.esc ax bx cx dx di x si f4 rt g zs →
        Rg true (many e) q p.lit p.len S p.esc ax bx cx dx di x si f4 rt g (zs.setz 14 y) := fun h => h.zr ⟨by decide, fun h => by rw [O.fl] at h; cases h⟩
    clear add ad'
    generalize many e = mn at *
    cases mn <;>
    each_goal
      dsimp only [GR, GT] at *
      x1; x1; x1; xj h
      · rw [hp]
        have gp := O.T.pat r (by omega)
        have bp := E.bnd gp (by decide)
        x1; x1
        zl (by rw [si, Nat.mul_comm]; exact gp)
        z1
        refine .jmp (fin _ (R14 (R14 (Rv _))) em (by first | exact mr | (intro h; cases h; done)) (fun j hj => by rw [z13, z13]; exact hz j hj) fun j hj => ?_)
        rw [setz_same]
        by_cases h32 : j < 32
        · rw [el_pat (r := r) h32 (by omega) (by rw [setz_same, el_vec (by omega), ite_eq_left h32, si, Nat.mul_comm r, E.byte K' gp h32]; exact O.T.patv r j (by omega) h32), ite_eq_left h32, em]
          congr 1; omega
        · rw [ite_eq_right h32]; exact el_els_far (by decide) (by decide) (by omega)
      · z1
        refine .jmp (fin _ (R14 (Rv _)) em (by first | exact mr | (intro h; cases h; done)) (fun j hj => by rw [z13]; exact hz j hj) fun j hj => ?_)
        rw [setz_same, el_vec hj, em]
        split
        · congr 1; simp only [Simd.ix]; rw [ite_eq_right (by omega), Nat.mod_eq_of_lt (by omega)]; omega
        · rfl
  have Rz : ∀ S, RgS true (many e) q p.lit p.len S p.esc { u with si := S } := fun S => R'.to R'.dx R'.di (fun _ => rfl) R'.rt
  have si := R'.si rfl; have di := R'.di
  cases cl with
  | false => exact go p.last (by have := (O.ncl rfl).1; omega) u si (fun S => Rz S) em mr hz
  | true =>
    simp only [clampS, ite_true]
    x1; x1
    simp only [holds, Option.bind_some, Option.map_some, if_min]
    exact go _ rfl _ (by dsimp only; rw [si, di]) (fun S => Rz S) em mr hz

/-- In flat blocks from `r` back, which is at least 32. -/
theorem flatd_ok (hd : d = true) (hf : f = true) (R : RgS d (many e) q p.lit p.len p.last p.esc s) : Asm.Run (code ρ f d e) q.W Q (loopI f d cl e) s := by
  subst hd hf
  have E := O.E; have top := E.top; have room := E.room; have pl : p.len ≤ F.len := by have := O.lens; omega
  have h32 := O.h32 rfl
  refine head_ok O K g R fun u R' em mr hz => ?_
  have add := fun r hr S u => add_ok (r := r) (S := S) O K g rfl hr (fun z => by omega) (u := u)
  clear g
  have R14 : ∀ {S ax bx cx dx di x si f4 rt : Nat} {g : Fin 26 → Nat} {zs : Zs} {y : BitVec 512}, Rg true (many e) q p.lit p.len S p.esc ax bx cx dx di x si f4 rt g zs →
      Rg true (many e) q p.lit p.len S p.esc ax bx cx dx di x si f4 rt g (zs.setz 14 y) := fun h => h.zr ⟨by decide, fun h => by rw [O.fl] at h; cases h⟩
  have Rz : ∀ S, RgS true (many e) q p.lit p.len S p.esc { u with si := S } := fun S => R'.to R'.dx R'.di (fun _ => rfl) R'.rt
  have go : ∀ r, r = min (max p.last 32) p.len → ∀ v, v.si = r → (∀ S, RgS true (many e) q p.lit p.len S p.esc { v with si := S }) → v.m = s.m → ((!many e || true && true) = true → v.r9 = t) → (∀ j, j < wd (many e) → el 8 (v.zs.z 13) j = q.c.lits (p.lit + j)) →
      Asm.Run (code ρ true true e) q.W Q (.i (.mov .q .r10 (.r .di)) :: .i (.subs .r10 .r10 (.r .si)) :: .i (.avx (.ld 32 14 (a2 .cx .r10))) :: addV (many e) (firstI true true cl e)) v := by
    intro r hr v si Rv em mr hz
    have cx : v.cx = q.W.lo := (Rv 0).cx; have di : v.di = p.len := (Rv 0).di
    x1; x1; z1
    refine add r (by simpa using hr) _ _ (R14 (Rv _)) em mr (fun j hj => by rw [setz_ne (by decide)]; exact hz j hj) fun j hj => ?_
    rw [setz_same, el_vec hj, em]
    split
    · congr 1; simp only [Simd.ix]; rw [ite_eq_right (by omega), Nat.mod_eq_of_lt (by omega)]; omega
    · rfl
  have si := R'.si rfl; have di := R'.di
  simp only [clampS]
  x1; x1; x1
  simp only [holds, Simd.AMD64.if_max]
  cases cl with
  | false => exact go (max p.last 32) (by have := (O.ncl rfl).1; omega) _ (by dsimp only; rw [si]) (fun S => Rz S) em mr hz
  | true =>
    simp only [ite_true]
    x1; x1
    simp only [holds, Option.bind_some, Option.map_some, if_min]
    exact go _ rfl _ (by dsimp only; rw [si, di]) (fun S => Rz S) em mr hz
end
end Minlz.Simd.AVX512
