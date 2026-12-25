import Minlz.Link
/-! A CPU as the theorems see it, so that each of them is stated and proved once and holds on both: `Minlz.AMD64.cpu` and
`Minlz.ARM64.cpu` are the two. -/
namespace Minlz
open Minlz.Asm
open VG (Mem Addr Region)

/-- What the theorems say of a CPU. -/
structure Cpu where
  arch : Arch
  State : Type
  mem : State → Mem
  /-- What code may read, and what it may read and write. -/
  (rd wr : State → List Region)
  sp : State → Addr
  /-- Where the linker has put a variable. -/
  syms : State → String → Addr
  /-- What Go needs a function to leave as it was. -/
  Kept : State → State → Prop
  /-- `Runs L code Q l v`: from the state `v`, the listing `code` runs from label `l` to its return, without a fault, and `Q` holds there.
  `L` says how the function uses the stack. -/
  Runs : {Lab : Type} → Lay → (Lab → List (Ln Lab)) → (State → Prop) → Lab → State → Prop
  /-- How far the arguments are above the stack pointer after the prologue that Go gives `decodeBlockAsm`, the encoders of plain blocks, and
  those of SIMD blocks. -/
  (dec enc senc : Nat)
  /-- How many slots of 8 bytes the encoders of plain blocks have, from the stack pointer up. -/
  slots : Nat
  /-- Where the slots of the encoders of SIMD blocks begin, and how many those of the fastest level have. The others have 11. -/
  (base few : Nat)

/-- What the proofs know of it: a run of the proof's machine is one of the CPU. -/
structure Cpu.Link (C : Cpu) where
  /-- Each line of the listing is an instruction of the CPU. -/
  Whole : {Lab : Type} → Lay → (Lab → List (Ln Lab)) → Prop
  /-- amd64's code can have the stack pointer as the base of an address, for which `t2` stands, and arguments that are slots. -/
  runUp : ∀ {Lab : Type} {code : Lab → List (Ln Lab)} {L : Lay} {W : World} {P : Addr} {l : Lab} {Q : St → Prop} {v : C.State} {rt : Nat} {sl : Nat → Nat},
    Whole L code → L.slots + L.ups ≤ L.arr + 13 → (C.arch = .arm64 → L.ups = 0) → P = C.sp v + BitVec.ofNat 64 L.sp → (C.sp v).toNat + L.sp < 2 ^ 64 → Fixed W L P.toNat (C.rd v) (C.wr v) →
    MRel W L P.toNat (C.mem v) (flat (C.mem v)) rt sl → (∀ k n, L.sym k = some n → (C.syms v n).toNat = W.glob k) → (∀ k o, L.buf = some (k, o) → W.glob k = P.toNat - L.sp + o) →
    (∀ s : St, s.m = flat (C.mem v) → s.rt = rt → (C.arch = .amd64 → s.t2 = (C.sp v).toNat ∧ (0 < L.ups → s.f4 = sl L.arr ∧ s.g 0 = sl (L.arr + 1) ∧ s.g 2 = sl (L.arr + 2) ∧ s.g 3 = sl (L.arr + 3) ∧ s.g 4 = sl (L.arr + 4) ∧ s.g 5 = sl (L.arr + 5) ∧ s.f0 = sl (L.arr + 6) ∧ s.f1 = sl (L.arr + 7) ∧
        s.f2 = sl (L.arr + 8) ∧ s.f3 = sl (L.arr + 9) ∧ s.g 1 = sl (L.arr + 10) ∧ s.g 6 = sl (L.arr + 11) ∧ s.g 7 = sl (L.arr + 12))) →
      Run code W Q (code l) s) →
    C.Runs L code (fun t => (∃ u sl, (Q u ∧ ∀ a, ¬ Wr W a 1 → u.m a = flat (C.mem v) a) ∧ MRel W L P.toNat (C.mem t) u.m u.rt sl ∧ (C.arch = .amd64 → 0 < L.ups → sl (L.arr + 8) = u.f2)) ∧ C.Kept v t) l v
  mono : ∀ {Lab : Type} {code : Lab → List (Ln Lab)} {L : Lay} {l : Lab} {Q Q' : C.State → Prop} {v : C.State}, (∀ t, Q t → Q' t) → C.Runs L code Q l v → C.Runs L code Q' l v
/-- The same for code whose result is the one in its slot. -/
theorem Cpu.Link.runSp {C : Cpu} (K : C.Link) {Lab : Type} {code : Lab → List (Ln Lab)} {L : Lay} {W : World} {P : Addr} {l : Lab} {Q : St → Prop} {v : C.State} {rt : Nat} {sl : Nat → Nat}
    (all : K.Whole L code) (hs : L.slots + L.ups ≤ L.arr + 13) (hu : C.arch = .arm64 → L.ups = 0) (hP : P = C.sp v + BitVec.ofNat 64 L.sp) (h : (C.sp v).toNat + L.sp < 2 ^ 64) (X : Fixed W L P.toNat (C.rd v) (C.wr v))
    (mr : MRel W L P.toNat (C.mem v) (flat (C.mem v)) rt sl) (gl : ∀ k n, L.sym k = some n → (C.syms v n).toNat = W.glob k)
    (r : ∀ s : St, s.m = flat (C.mem v) → s.rt = rt → (C.arch = .amd64 → s.t2 = (C.sp v).toNat ∧ (0 < L.ups → s.g 2 = sl (L.arr + 2) ∧ s.g 3 = sl (L.arr + 3) ∧ s.g 4 = sl (L.arr + 4) ∧ s.g 5 = sl (L.arr + 5))) →
      Run code W Q (code l) s) (bf : ∀ k o, L.buf = some (k, o) → W.glob k = P.toNat - L.sp + o := by exact fun _ _ h => nomatch h) :
    C.Runs L code (fun t => (∃ u sl, (Q u ∧ ∀ a, ¬ Wr W a 1 → u.m a = flat (C.mem v) a) ∧ MRel W L P.toNat (C.mem t) u.m u.rt sl) ∧ C.Kept v t) l v :=
  K.mono (fun _ ⟨⟨u, sl, q, g, _⟩, e⟩ => ⟨⟨u, sl, q, g⟩, e⟩) (K.runUp all hs hu hP h X mr gl bf fun s a b c => r s a b fun x => ⟨(c x).1, fun y => by
    obtain ⟨_, _, h2, h3, h4, h5, _⟩ := (c x).2 y; exact ⟨h2, h3, h4, h5⟩⟩)
theorem Cpu.Link.run {C : Cpu} (K : C.Link) {Lab : Type} {code : Lab → List (Ln Lab)} {L : Lay} {W : World} {P : Addr} {l : Lab} {Q : St → Prop} {v : C.State} {rt : Nat} {sl : Nat → Nat} (all : K.Whole L code)
    (hs : L.slots ≤ L.arr + 13) (hP : P = C.sp v + BitVec.ofNat 64 L.sp) (h : (C.sp v).toNat + L.sp < 2 ^ 64) (X : Fixed W L P.toNat (C.rd v) (C.wr v)) (mr : MRel W L P.toNat (C.mem v) (flat (C.mem v)) rt sl)
    (gl : ∀ k n, L.sym k = some n → (C.syms v n).toNat = W.glob k) (r : ∀ s : St, s.m = flat (C.mem v) → s.rt = rt → Run code W Q (code l) s) (hu : L.ups = 0 := by rfl)
    (bf : ∀ k o, L.buf = some (k, o) → W.glob k = P.toNat - L.sp + o := by exact fun _ _ h => nomatch h) :
    C.Runs L code (fun t => (∃ u sl, (Q u ∧ ∀ a, ¬ Wr W a 1 → u.m a = flat (C.mem v) a) ∧ MRel W L P.toNat (C.mem t) u.m u.rt sl) ∧ C.Kept v t) l v :=
  K.runSp all (by omega) (fun _ => hu) hP h X mr gl (fun s a b _ => r s a b) bf

/-- The part of the frame that the code uses. -/
def Asm.Lay.frame (L : Lay) (sp : Addr) : List Region := if L.slots = 0 then [] else [⟨sp + BitVec.ofNat 64 L.base, 8 * L.slots⟩]
theorem Asm.Lay.in_frame {L : Lay} {sp P : Addr} (hP : P = sp + BitVec.ofNat 64 L.sp) (hb : L.base ≤ L.sp) (hs : 0 < L.slots) :
    (⟨P - BitVec.ofNat 64 L.low, 8 * L.slots⟩ : Region) ∈ L.frame sp := by
  have : P - BitVec.ofNat 64 L.low = sp + BitVec.ofNat 64 L.base := by
    rw [hP, show L.low = L.sp - L.base from ite_eq_right (by omega)]; bv_omega
  rw [this, frame, ite_eq_right (by omega)]; exact List.mem_cons_self ..
end Minlz
/-- Every line of a listing is an instruction of its CPU. -/
macro "whole" : tactic => `(tactic| (intro l; cases l <;> first
  | decide +kernel
  | (rename_i l; cases l <;> decide +kernel)
  | (rename_i c l; cases c <;> cases l <;> decide +kernel)))
