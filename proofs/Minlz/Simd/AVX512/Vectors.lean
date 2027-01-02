import Minlz.Embed
import Minlz.Simd.AVX512.Group
import Minlz.Simd.AVX512.Code
/-! The parts of the AVX-512 loops that work on vector registers alone, and what they leave there. Loops for flat blocks have the registers from
13 up two places higher, as they keep the tokens in register 13 and a constant in register 14. -/
namespace Minlz.Simd.AVX512
open Minlz.Asm Minlz.AMD64
set_option linter.unusedSimpArgs false

abbrev BV := BitVec 512
/-- What instructions do to vectors, as names that stand for nothing: Lean finds what a list of instructions leaves in a register without looking into
them, which would take it minutes. `std` is what they stand for. -/
structure Ops where
  bin : Bin → Nat → BV → BV → BV
  shi : Shi → BV → Nat → BV
  pick : BitVec 64 → BV → BV → BV
  (shufb permb permd sadbw : BV → BV → BV)
  permi2d : BV → BV → BV → BV
  ternlog : BitVec 8 → BV → BV → BV → BV
  align : Nat → Nat → BV → BV → BV
  (zxbd zxbw : BV → BV)
  extract : Nat → Nat → BV → BV
  shufd : BitVec 8 → BV → BV
  zero : BV
  /-- What these loops do not have. -/
  other : Zf → BV → BV → BV → BitVec 64 → BV
def Ops.op (O : Ops) : Zf → (d a b : BV) → (k : BitVec 64) → BV
  | .bin op len, _, a, b, _ => O.bin op len a b
  | .shi op n, _, a, _, _ => O.shi op a n
  | .mov, _, a, _, _ => a
  | .movk zero, d, a, _, k => O.pick k a (if zero then O.zero else d)
  | .shufb, _, a, b, _ => O.shufb a b
  | .permb, _, a, b, _ => O.permb a b
  | .permd, _, a, b, _ => O.permd a b
  | .permi2d, d, a, b, _ => O.permi2d d a b
  | .ternlog n, d, a, b, _ => O.ternlog n d a b
  | .align w n, _, a, b, _ => O.align w n a b
  | .sadbw, _, a, b, _ => O.sadbw a b
  | .zxbd, _, a, _, _ => O.zxbd a
  | .zxbw, _, a, _, _ => O.zxbw a
  | .extract len n, _, a, _, _ => O.extract len n a
  | .shufd n, _, a, _, _ => O.shufd n a
  | f, d, a, b, k => O.other f d a b k
def std : Ops := ⟨AMD64.bin, AMD64.shi, AMD64.pick 32, AMD64.shufb, perm 8 64, perm 32 16, AMD64.sadbw, AMD64.permi2d, AMD64.ternlog, AMD64.align, zx 32, zx 16,
  fun len n x => (el len x n).setWidth 512, AMD64.shufd, 0, Zf.op⟩
theorem std_op (f : Zf) (d a b : BV) (k : BitVec 64) : std.op f d a b k = f.op d a b k := by cases f <;> rfl
section
theorem std_bin : std.bin = AMD64.bin := (rfl)
theorem std_shi : std.shi = AMD64.shi := (rfl)
theorem std_pick : std.pick = AMD64.pick 32 := (rfl)
theorem std_shufb : std.shufb = AMD64.shufb := (rfl)
theorem std_permb : std.permb = perm 8 64 := (rfl)
theorem std_permd : std.permd = perm 32 16 := (rfl)
theorem std_sadbw : std.sadbw = AMD64.sadbw := (rfl)
theorem std_permi2d : std.permi2d = AMD64.permi2d := (rfl)
theorem std_ternlog : std.ternlog = AMD64.ternlog := (rfl)
theorem std_align : std.align = AMD64.align := (rfl)
theorem std_zxbd : std.zxbd = zx 32 := (rfl)
theorem std_zxbw : std.zxbw = zx 16 := (rfl)
theorem std_extract (len n : Nat) (x : BV) : std.extract len n x = (el len x n).setWidth 512 := (rfl)
theorem std_shufd : std.shufd = AMD64.shufd := (rfl)
theorem std_zero : std.zero = 0 := (rfl)
theorem std_other : std.other = Zf.op := (rfl)
end
/-- What the names stand for. -/
macro "names" "at" h:ident : tactic => `(tactic| simp only [std_bin, std_shi, std_pick, std_shufb, std_permb, std_permd, std_sadbw, std_permi2d, std_ternlog, std_align, std_zxbd, std_zxbw,
  std_extract, std_shufd, std_zero, std_other] at $h:ident)

/-- An instruction that has only vectors and a mask for operands. -/
structure V where
  f : Zf
  (d a b : Fin 32)
  k : Fin 8 := 0
def V.ln {L : Type} (v : V) : Ln L := .i (.avx (.reg v.f v.d v.a v.b v.k))
def V.run (O : Ops) (z : Zs) (v : V) : Zs := z.setz v.d (O.op v.f (z.z v.d) (z.z v.a) (z.z v.b) (z.k v.k))
/-- What several of them do. -/
abbrev runsO (O : Ops) (l : List V) (z : Zs) : Zs := l.foldl (V.run O) z
abbrev runs (l : List V) (z : Zs) : Zs := runsO std l z
theorem vs_ok {L : Type} {code : L → List (Ln L)} {W : World} {Q : St → Prop} {c : List (Ln L)} (l : List V) :
    ∀ {s : St}, Asm.Run code W Q c { s with zs := runs l s.zs } → Asm.Run code W Q (l.map V.ln ++ c) s := by
  induction l with
  | nil => intro s h; exact h
  | cons v l ih =>
    intro s h
    refine .i trivial ?_
    have := ih (s := { s with zs := V.run std s.zs v }) h
    rw [V.run, std_op] at this; exact this
theorem runs_same (l : List V) (r : Fin 32) : ∀ (z : Zs), (l.all fun v => !decide (r = v.d)) = true → (runs l z).z r = z.z r := by
  induction l with
  | nil => intro z _; rfl
  | cons v l ih =>
    intro z h
    simp only [List.all_cons, Bool.and_eq_true, Bool.not_eq_true', decide_eq_false_iff_not] at h
    refine (ih _ h.2).trans ?_
    exact ite_eq_right h.1
theorem runs_ka (l : List V) : ∀ (z : Zs), (runs l z).k = z.k ∧ (runs l z).a = z.a := by
  induction l with
  | nil => intro z; exact ⟨rfl, rfl⟩
  | cons v l ih => intro z; exact ih _

/-- Register `n` of the loops for other blocks. -/
@[reducible] def v (fl : Bool) (n : Nat) : Fin 32 := if fl then Fin.ofNat 32 (n + 2) else Fin.ofNat 32 n

/-- The constants, and the two tables, in registers. -/
structure Const (fl : Bool) (z : Fin 32 → BitVec 512) : Prop where
  z1 : z 1 = 0
  z2 : ∀ i, i < 16 → el 32 (z 2) i = BitVec.allOnes 32
  z3 : ∀ i, i < 64 → el 8 (z 3) i = 1
  z4 : ∀ i, i < 64 → el 8 (z 4) i = 2
  z5 : ∀ i, i < 64 → el 8 (z 5) i = 31
  z6 : ∀ i, i < 16 → el 32 (z 6) i = 7
  z7 : ∀ i, i < 16 → el 32 (z 7) i = 8
  z8 : ∀ i, i < 16 → (el 32 (z 8) i).toNat % 16 = 15
  z9 : ∀ i, i < 16 → el 32 (z 9) i = BitVec.ofNat 32 i
  z10 : ∀ i, i < 16 → (el 32 (z 10) i).toNat % 16 = i / 8 * 2
  z11 : ∀ j, j < 64 → el 8 (z 11) j = BitVec.ofNat 8 (j % 4)
  z12 : ∀ j, j < 64 → el 8 (z 12) j = BitVec.ofNat 8 (j % 16 / 4 * 4)
  z14 : fl = true → ∀ i, i < 16 → el 32 (z 14) i = 32
/-- Code that does not write the constants keeps them. -/
theorem Const.of {fl : Bool} {z z' : Fin 32 → BitVec 512} (h : Const fl z) (e : ∀ r : Fin 32, 1 ≤ r.val → r.val < 13 ∨ (fl = true ∧ r.val = 14) → z' r = z r) : Const fl z' := by
  obtain ⟨h1, h2, h3, h4, h5, h6, h7, h8, h9, h10, h11, h12, h14⟩ := h
  refine ⟨?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, fun f => ?_⟩
  all_goals first
    | (rw [e _ (by decide) (.inl (by decide))]; assumption)
    | (rw [e _ (by decide) (.inr ⟨f, rfl⟩)]; exact h14 f)
/-- Whether `l` leaves the registers `K` alone. -/
def keeps (K : Fin 32 → Bool) (l : List V) : Bool := (List.finRange 32).all fun r => !K r || l.all fun v => !decide (r = v.d)
theorem runs_keep {K : Fin 32 → Bool} {l : List V} {z : Zs} (h : keeps K l = true) {r : Fin 32} (hr : K r = true) : (runs l z).z r = z.z r := by
  refine runs_same l r z ?_
  have := List.all_eq_true.1 h r (List.mem_finRange r)
  rwa [hr, Bool.not_true, Bool.false_or] at this
/-- The registers that stay to the end of a batch, up to group `g`: the constants, the tokens of a flat block, and what the groups after it use. -/
def base (fl : Bool) (g : Nat) (r : Fin 32) : Bool := (decide (1 ≤ r.val) && decide (r.val < 13)) || (fl && (decide (r = 13) || decide (r = 14))) ||
  (decide (g < 3) && (decide (r = v fl 13) || decide (r = v fl 14) || decide (r = v fl 15) || decide (r = v fl 16)))
theorem Const.base {fl : Bool} {g : Nat} {z z' : Fin 32 → BitVec 512} (h : Const fl z) (e : ∀ r, base fl g r = true → z' r = z r) : Const fl z' := h.of fun r a b => by
  refine e r ?_
  rcases b with b | ⟨rfl, b⟩
  · simp [AVX512.base, a, b]
  · have : r = 14 := Fin.ext b
    subst this; rfl

/-! ### The positions of the raw bits -/
/-- From the symbols: how many raw bits each has. -/
def bitsI (fl : Bool) : List V := [⟨.shi .srlw 3, v fl 15, v fl 13, 0, 0⟩, ⟨.bin .andd 512, v fl 15, v fl 15, 5, 0⟩, ⟨.bin .subusb 512, v fl 14, v fl 15, 3, 0⟩]
/-- And their sums. -/
def sumsI (fl : Bool) : List V :=
  [⟨.mov, v fl 15, v fl 14, 0, 0⟩,
   ⟨.shi .sllq 8, v fl 18, v fl 15, 0, 0⟩, ⟨.bin .addb 512, v fl 15, v fl 15, v fl 18, 0⟩, ⟨.shi .sllq 16, v fl 18, v fl 15, 0, 0⟩, ⟨.bin .addb 512, v fl 15, v fl 15, v fl 18, 0⟩,
   ⟨.shi .sllq 32, v fl 18, v fl 15, 0, 0⟩, ⟨.bin .addb 512, v fl 15, v fl 15, v fl 18, 0⟩, ⟨.bin .subb 512, v fl 15, v fl 15, v fl 14, 0⟩, ⟨.sadbw, v fl 16, v fl 14, 1, 0⟩,
   ⟨.mov, v fl 19, v fl 16, 0, 0⟩, ⟨.align 64 7, v fl 18, v fl 19, 1, 0⟩, ⟨.bin .addq 512, v fl 19, v fl 19, v fl 18, 0⟩, ⟨.align 64 6, v fl 18, v fl 19, 1, 0⟩,
   ⟨.bin .addq 512, v fl 19, v fl 19, v fl 18, 0⟩, ⟨.align 64 4, v fl 18, v fl 19, 1, 0⟩, ⟨.bin .addq 512, v fl 19, v fl 19, v fl 18, 0⟩, ⟨.bin .subq 512, v fl 16, v fl 19, v fl 16, 0⟩]
theorem sadbw_comm (x y : BitVec 512) : sadbw x y = sadbw y x := by
  simp only [sadbw]; congr 1; funext i; congr 2; refine List.map_congr_left fun j _ => ?_; omega
theorem bits_ok {fl : Bool} {z : Zs} {f : Nat → Nat} (C : Const fl z.z) (h : Has 8 64 (z.z (v fl 13)) f) (hf : ∀ i, i < 64 → f i < 176) :
    Has 8 64 ((runs (bitsI fl) z).z (v fl 14)) fun i => symBits (f i) := by
  have key : ∀ O : Ops, (runsO O (bitsI fl) z).z (v fl 14) = O.bin .subusb 512 (O.bin .andd 512 (O.shi .srlw (z.z (v fl 13)) 3) (z.z 5)) (z.z 3) := by
    intro O; cases fl <;> rfl
  have key := key std
  names at key
  have h1 := nbits_ok C.z5 C.z3 h hf
  rw [nbits, ← key] at h1; exact h1
theorem sums_ok {fl : Bool} {z : Zs} {f : Nat → Nat} (C : Const fl z.z) (h1 : Has 8 64 (z.z (v fl 14)) f) (hf : ∀ i, i < 64 → f i ≤ 20) : let z' := runs (sumsI fl) z
    Has 8 64 (z'.z (v fl 15)) (fun j => sum (fun i => f (j / 8 * 8 + i)) (j % 8)) ∧
    Has 64 8 (z'.z (v fl 16)) (fun i => sum f (8 * i)) ∧ Has 64 8 (z'.z (v fl 19)) (fun i => sum f (8 * (i + 1))) := by
  intro z'
  have key : ∀ O : Ops, let z' := runsO O (sumsI fl) z; let b := z.z (v fl 14)
      let a := O.bin .addb 512 b (O.shi .sllq b 8); let a2 := O.bin .addb 512 a (O.shi .sllq a 16); let q := O.sadbw b (z.z 1)
      let c := O.bin .addq 512 q (O.align 64 7 q (z.z 1)); let c2 := O.bin .addq 512 c (O.align 64 6 c (z.z 1)); let c3 := O.bin .addq 512 c2 (O.align 64 4 c2 (z.z 1))
      z'.z (v fl 15) = O.bin .subb 512 (O.bin .addb 512 a2 (O.shi .sllq a2 32)) b ∧ z'.z (v fl 19) = c3 ∧ z'.z (v fl 16) = O.bin .subq 512 c3 q := by
    intro O; cases fl <;> exact ⟨rfl, rfl, rfl⟩
  have key := key std
  names at key
  obtain ⟨k15, k19, k16⟩ := key
  generalize z.z (v fl 14) = b at *
  have h2 := sums8 h1
  have h3 := sadbw_sum C.z1 h1 fun j hj => by have := hf j hj; omega
  rw [sadbw_comm] at h3
  generalize sadbw b (z.z 1) = q at *
  have h4 := sums64 C.z1 h3
  dsimp only at h2 h4
  rw [← k15] at h2; rw [← k19] at h4 k16
  have h4 := h4.congr fun i _ => (sum_rows f 8 (i + 1)).symm
  refine ⟨h2, fun i hi => ?_, h4⟩
  rw [k16, el_bin (w := 64) (n := 8) rfl rfl (by decide) hi, h4 i hi, h3 i hi]
  show _ - _ = _
  dsimp only
  rw [show 8 * (i + 1) = 8 * i + 8 from rfl, sum_add, BitVec.ofNat_add, BitVec.add_sub_cancel]

/-! ### The offsets of a group -/
/-- The place of the last operation with an offset, up to each. The mask is in `m`. -/
def lastsI (fl : Bool) (m : Fin 8) : List V :=
  [⟨.mov, v fl 18, 2, 0, 0⟩, ⟨.movk false, v fl 18, 9, 0, m⟩, ⟨.align 32 15, v fl 19, v fl 18, 2, 0⟩, ⟨.bin .maxsd 512, v fl 18, v fl 18, v fl 19, 0⟩,
   ⟨.align 32 14, v fl 19, v fl 18, 2, 0⟩, ⟨.bin .maxsd 512, v fl 18, v fl 18, v fl 19, 0⟩, ⟨.align 32 12, v fl 19, v fl 18, 2, 0⟩, ⟨.bin .maxsd 512, v fl 18, v fl 18, v fl 19, 0⟩,
   ⟨.align 32 8, v fl 19, v fl 18, 2, 0⟩, ⟨.bin .maxsd 512, v fl 18, v fl 18, v fl 19, 0⟩]
theorem lasts_ok {fl : Bool} {z : Zs} {m : Fin 8} {f : Nat → Bool} (C : Const fl z.z) (h : ∀ i, i < 16 → (z.k m).getLsbD i = f i) :
    Pred ((runs (lastsI fl m) z).z (v fl 18)) fun j => last f (j + 1) := by
  have key : ∀ O : Ops, let x := O.pick (z.k m) (z.z 9) (z.z 2); let a := O.bin .maxsd 512 x (O.align 32 15 x (z.z 2)); let b := O.bin .maxsd 512 a (O.align 32 14 a (z.z 2))
      let c := O.bin .maxsd 512 b (O.align 32 12 b (z.z 2)); (runsO O (lastsI fl m) z).z (v fl 18) = O.bin .maxsd 512 c (O.align 32 8 c (z.z 2)) := by
    intro O; cases fl <;> rfl
  have key := key std
  names at key
  have := maxs32 C.z2 (iota_ok h C.z2 C.z9)
  dsimp only at this key
  rw [← key] at this; exact this

/-- The registers of group `g`: the last one takes those that it needs no more. -/
@[reducible] def gr (fl : Bool) (g n : Nat) : Fin 32 := if g = 3 then (if n = 23 then v fl 19 else v fl (n - 6)) else v fl n
/-- Where the bit position of the group is. -/
@[reducible] def gq (fl : Bool) (g : Nat) : Fin 32 := if g = 0 ∨ g = 3 then v fl 16 else v fl 22
/-- 16 bytes of each of the three registers that say something of all 64 operations, as numbers of 32 bits: the symbols, the numbers of raw bits, and where
the raw bits begin. -/
def partsI (fl : Bool) (g : Nat) : List V := match g with
  | 0 => [⟨.zxbd, v fl 19, v fl 13, 0, 0⟩, ⟨.zxbd, v fl 20, v fl 14, 0, 0⟩, ⟨.zxbd, v fl 21, v fl 15, 0, 0⟩, ⟨.permd, v fl 22, 10, v fl 16, 0⟩, ⟨.bin .addd 512, v fl 21, v fl 21, v fl 22, 0⟩]
  | g => [⟨.extract 128 g, gr fl g 19, v fl 13, 0, 0⟩, ⟨.zxbd, gr fl g 19, gr fl g 19, 0, 0⟩, ⟨.extract 128 g, gr fl g 20, v fl 14, 0, 0⟩, ⟨.zxbd, gr fl g 20, gr fl g 20, 0, 0⟩,
      ⟨.extract 128 g, gr fl g 21, v fl 15, 0, 0⟩, ⟨.zxbd, gr fl g 21, gr fl g 21, 0, 0⟩, ⟨.align 64 (2 * g), gq fl g, v fl 16, v fl 16, 0⟩, ⟨.permd, gr fl g 23, 10, gq fl g, 0⟩,
      ⟨.bin .addd 512, gr fl g 21, gr fl g 21, gr fl g 23, 0⟩]
theorem quarter0 {x : BitVec 512} : zx 32 x = quarter x 0 := by
  refine ext_el (w := 32) (n := 16) (by decide) rfl fun i hi => ?_
  rw [quarter, zx, zx, el_els (by decide) (by decide) hi, el_els (by decide) (by decide) hi]
  refine congrArg _ ?_
  apply BitVec.eq_of_getLsbD_eq; intro k hk
  simp only [el, BitVec.getLsbD_extractLsb', BitVec.getLsbD_setWidth, hk, show 8 * i + k < 512 by omega, show 8 * i + k < 128 by omega, decide_true, Bool.true_and]; congr 1; omega
theorem align0 {x y : BitVec 512} : align 64 0 x y = y := by
  refine ext_el (w := 64) (n := 8) (by decide) rfl fun i hi => ?_
  rw [el_align (n := 8) rfl (by decide) hi, Nat.add_zero, ite_eq_left hi]
theorem parts_ok {fl : Bool} {g : Nat} {z : Zs} (hg : g < 4) : let z' := runs (partsI fl g) z; let q := align 64 (2 * g) (z.z (v fl 16)) (z.z (v fl 16))
    z'.z (gr fl g 19) = quarter (z.z (v fl 13)) g ∧ z'.z (gr fl g 20) = quarter (z.z (v fl 14)) g ∧
    z'.z (gr fl g 21) = bin .addd 512 (quarter (z.z (v fl 15)) g) (perm 32 16 (z.z 10) q) ∧ z'.z (gq fl g) = q := by
  intro z' q
  have key : ∀ O : Ops, let z' := runsO O (partsI fl g) z
      let q := if g = 0 then z.z (v fl 16) else O.align 64 (2 * g) (z.z (v fl 16)) (z.z (v fl 16)); let h := fun x => if g = 0 then O.zxbd x else O.zxbd (O.extract 128 g x)
      z'.z (gr fl g 19) = h (z.z (v fl 13)) ∧ z'.z (gr fl g 20) = h (z.z (v fl 14)) ∧ z'.z (gr fl g 21) = O.bin .addd 512 (h (z.z (v fl 15))) (O.permd (z.z 10) q) ∧ z'.z (gq fl g) = q := by
    intro O
    match g, hg with
    | 0, _ => cases fl <;> exact ⟨rfl, rfl, rfl, rfl⟩
    | 1, _ => cases fl <;> exact ⟨rfl, rfl, rfl, rfl⟩
    | 2, _ => cases fl <;> exact ⟨rfl, rfl, rfl, rfl⟩
    | 3, _ => cases fl <;> exact ⟨rfl, rfl, rfl, rfl⟩
  have key := key std
  names at key
  have e : ∀ x, (if g = 0 then zx 32 x else zx 32 ((el 128 x g).setWidth 512)) = quarter x g := fun x => by
    split
    · next c => rw [c, quarter0]
    · rfl
  have e' : (if g = 0 then z.z (v fl 16) else align 64 (2 * g) (z.z (v fl 16)) (z.z (v fl 16))) = q := by
    split
    · next c => subst c; exact align0.symm
    · rfl
  simp only [e, e'] at key
  exact key

/-- The register for what the raw bits are added to. Where there is a phrase book, the other one is still in use. -/
@[reducible] def gx (fl en : Bool) (g : Nat) : Fin 32 := if en then gr fl g 23 else gr fl g 21
/-- From there, and 64 bytes of raw bits, to the offsets, and to the largest so far. With a phrase book, a mask has the operations that copy an entry. -/
def coreI (fl en : Bool) (g : Nat) : List V :=
  [⟨.bin .subd 512, gr fl g 23, gr fl g 21, gr fl g 23, 0⟩, ⟨.shi .srld 3, gr fl g 23, gr fl g 23, 0, 0⟩, ⟨.shufb, gr fl g 23, gr fl g 23, 12, 0⟩, ⟨.bin .addb 512, gr fl g 23, gr fl g 23, 11, 0⟩,
   ⟨.permb, gr fl g 22, gr fl g 23, gr fl g 22, 0⟩, ⟨.bin .andd 512, gr fl g 21, gr fl g 21, 6, 0⟩, ⟨.bin .srlvd 512, gr fl g 22, gr fl g 22, gr fl g 21, 0⟩, ⟨.bin .sllvd 512, gr fl g 21, 2, gr fl g 20, 0⟩,
   ⟨.bin .andnd 512, gr fl g 22, gr fl g 21, gr fl g 22, 0⟩, ⟨.bin .minud 512, gx fl en g, gr fl g 19, 7, 0⟩, ⟨.ternlog 216, gx fl en g, gr fl g 19, 6, 0⟩, ⟨.bin .sllvd 512, gx fl en g, gx fl en g, gr fl g 20, 0⟩]
@[reducible] def gk (g : Nat) : Fin 8 := if g = 0 then 3 else 1
def lastI (fl en : Bool) (g : Nat) : List V :=
  (if en then [⟨.bink .andnd false, gx fl en g, gr fl g 21, 2, gk g⟩] else []) ++
  [⟨.bin .addd 512, gr fl g 22, gx fl en g, gr fl g 22, 0⟩, ⟨.permi2d, v fl 18, gr fl g 22, 0, 0⟩, ⟨.bin .maxud 512, v fl 17, v fl 17, v fl 18, 0⟩]
theorem core_ok {fl en : Bool} {g : Nat} {z z4 : Zs} {k : Fin 8 → BitVec 64} (hg : g < 4) (hz : runs (coreI fl en g) z = z4) : let z' := runs (lastI fl en g) { z4 with k := k }
    z'.z (gr fl g 22) = offsets en (k (gk g)) (z.z (gr fl g 21)) (z.z (gr fl g 19)) (z.z (gr fl g 20)) (z.z (gr fl g 22)) (z.z (gr fl g 23)) (z.z 12) (z.z 11) (z.z 6) (z.z 7) (z.z 2) ∧
    z'.z (v fl 18) = permi2d (z.z (v fl 18)) (z'.z (gr fl g 22)) (z.z 0) ∧ z'.z (v fl 17) = bin .maxud 512 (z.z (v fl 17)) (z'.z (v fl 18)) := by
  intro z'
  subst hz
  have key : ∀ O : Ops, let z' := runsO O (lastI fl en g) { runsO O (coreI fl en g) z with k := k }; let P := z.z (gr fl g 21); let S := z.z (gr fl g 19); let B := z.z (gr fl g 20)
      let x := O.bin .addb 512 (O.shufb (O.shi .srld (O.bin .subd 512 P (z.z (gr fl g 23))) 3) (z.z 12)) (z.z 11)
      let y := O.bin .andnd 512 (O.bin .sllvd 512 (z.z 2) B) (O.bin .srlvd 512 (O.permb x (z.z (gr fl g 22))) (O.bin .andd 512 P (z.z 6)))
      let q := O.bin .sllvd 512 (O.ternlog 0xd8 (O.bin .minud 512 S (z.z 7)) S (z.z 6)) B
      z'.z (gr fl g 22) = O.bin .addd 512 (if en then O.other (.bink .andnd false) q (O.bin .sllvd 512 (z.z 2) B) (z.z 2) (k (gk g)) else q) y ∧
      z'.z (v fl 18) = O.permi2d (z.z (v fl 18)) (z'.z (gr fl g 22)) (z.z 0) ∧ z'.z (v fl 17) = O.bin .maxud 512 (z.z (v fl 17)) (z'.z (v fl 18)) := by
    intro O
    match g, hg with
    | 0, _ => cases fl <;> cases en <;> exact ⟨rfl, rfl, rfl⟩
    | 1, _ => cases fl <;> cases en <;> exact ⟨rfl, rfl, rfl⟩
    | 2, _ => cases fl <;> cases en <;> exact ⟨rfl, rfl, rfl⟩
    | 3, _ => cases fl <;> cases en <;> exact ⟨rfl, rfl, rfl⟩
  have key := key std
  names at key
  obtain ⟨k1, k2⟩ := key
  exact ⟨k1, k2⟩

/-- With a flat block, an offset is at least as large as the match is long, or 32: the tokens are still in register 13. -/
def flatI (g : Nat) : List V := (if g = 0 then [⟨.zxbd, 0, 13, 0, 0⟩] else [⟨.extract 128 g, 0, 13, 0, 0⟩, ⟨.zxbd, 0, 0, 0, 0⟩]) ++
  [⟨.shi .srld 2, 0, 0, 0, 0⟩, ⟨.bin .minud 512, 0, 0, 14, 0⟩, ⟨.bin .maxud 512, 0, 0, 20, 0⟩]
theorem flat_ok {g : Nat} {z : Zs} {f x : Nat → Nat} (C : Const true z.z) (hg : g < 4) (h : Has 8 64 (z.z 13) f) (hf : ∀ i, i < 64 → f i < 256)
    (hx : ∀ i, i < 16 → el 32 (z.z 20) i = BitVec.ofNat 32 (x i) ∧ x i < W32) {i : Nat} (hi : i < 16) :
    el 32 ((runs (flatI g) z).z 0) i = BitVec.ofNat 32 (max (min (f (16 * g + i) / 4) 32) (x i)) := by
  have key : ∀ O : Ops, (runsO O (flatI g) z).z 0 = O.bin .maxud 512 (O.bin .minud 512 (O.shi .srld (if g = 0 then O.zxbd (z.z 13) else O.zxbd (O.extract 128 g (z.z 13))) 2) (z.z 14)) (z.z 20) := by
    intro O
    match g, hg with
    | 0, _ => rfl
    | 1, _ => rfl
    | 2, _ => rfl
    | 3, _ => rfl
  have e := key std
  names at e
  have e' : (if g = 0 then zx 32 (z.z 13) else zx 32 ((el 128 (z.z 13) g).setWidth 512)) = quarter (z.z 13) g := by
    split
    · next c => rw [c, quarter0]
    · rfl
  rw [e'] at e
  have b := hf (16 * g + i) (by omega)
  obtain ⟨x1, x2⟩ := hx i hi
  have w : (BitVec.ofNat 32 (f (16 * g + i)) >>> 2).toNat = f (16 * g + i) / 4 := by rw [BitVec.toNat_ushiftRight, BitVec.toNat_ofNat, Nat.shiftRight_eq_div_pow]; omega
  have n32 : (32 : BitVec 32).toNat = 32 := rfl
  have xn : (BitVec.ofNat 32 (x i)).toNat = x i := by rw [BitVec.toNat_ofNat]; omega
  rw [e, el_maxud hi, el_minud hi, el_srld hi, quarter_ok h hf hg hi, C.z14 rfl i hi, x1, w, n32, xn]
  apply BitVec.eq_of_toNat_eq
  rw [BitVec.toNat_ofNat]
  by_cases c : f (16 * g + i) / 4 < 32
  · rw [ite_eq_left c, w]; split <;> simp only [w, xn] <;> omega
  · rw [ite_eq_right c, n32]; split <;> simp only [n32, xn] <;> omega
end Minlz.Simd.AVX512
