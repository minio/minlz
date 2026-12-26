import Minlz.Tac
import Minlz.Embed
import VerifiedGarbage.TCB.Mem
/-! What the links to Verified Garbage's two machines share: the rules for jumps, which are trusted, and facts about its memory
and about `Minlz.Machine`. -/
namespace Minlz.Asm
open VG (Mem Addr Region InRegions)

/-! ### Trusted: how code runs -/
/-- A line of code whose instructions are `J` and whose conditions are `C`. -/
inductive Vn (J C Lab : Type) | i (x : J) | jcc (c : C) (l : Lab) | jmp (l : Lab) | ret
/-- A finite run to `RET`, without a fault, to a state in `Q`. `step` and `cond` are the machine's: `none` is a fault. -/
inductive VRun {S J C Lab : Type} (step : J → S → Option S) (cond : C → S → Option Bool) (code : Lab → List (Vn J C Lab))
    (Q : S → Prop) : List (Vn J C Lab) → S → Prop
  | ret {s c} : Q s → VRun step cond code Q (.ret :: c) s
  | i {s s' x c} : step x s = some s' → VRun step cond code Q c s' → VRun step cond code Q (.i x :: c) s
  | jmp {s l c} : VRun step cond code Q (code l) s → VRun step cond code Q (.jmp l :: c) s
  | taken {s k l c} : cond k s = some true → VRun step cond code Q (code l) s → VRun step cond code Q (.jcc k l :: c) s
  | not {s k l c} : cond k s = some false → VRun step cond code Q c s → VRun step cond code Q (.jcc k l :: c) s

/-- The instructions `js` in a row. -/
def many {S J : Type} (step : J → S → Option S) : List J → S → Option S
  | [], s => some s
  | j :: js, s => (step j s).bind (many step js)

/-! ### A run of the proof's machine is one of theirs -/
/-- A line in the instructions of an architecture. Go's assembler makes several of some steps, such as a load of a large constant. -/
def Ln.tr {J C Lab : Type} (tI : I → Option (List J)) (tC : Cond → Option C) : Ln Lab → Option (List (Vn J C Lab))
  | .i x => (tI x).map (·.map .i) | .jcc c l => (tC c).map ([.jcc · l]) | .jmp l => some [.jmp l] | .ret => some [.ret]
/-- Lines in the instructions of an architecture. A line without a translation is left out; `all` says that there is none. -/
def trs {J C Lab : Type} (tI : I → Option (List J)) (tC : Cond → Option C) (c : List (Ln Lab)) : List (Vn J C Lab) :=
  c.flatMap fun x => (x.tr tI tC).getD []

theorem VRun.many {S J C Lab : Type} {step : J → S → Option S} {cond : C → S → Option Bool} {code : Lab → List (Vn J C Lab)} {Q : S → Prop}
    {c : List (Vn J C Lab)} {s' : S} : ∀ {js : List J} {s : S}, Asm.many step js s = some s' → VRun step cond code Q c s' →
      VRun step cond code Q (js.map .i ++ c) s
  | [], s, h, r => by cases h; exact r
  | j :: js, s, h, r => by
    simp only [Asm.many, Option.bind_eq_some_iff] at h
    obtain ⟨t, h1, h2⟩ := h
    exact .i h1 (VRun.many h2 r)

theorem Run.link {S J C Lab : Type} {step : J → S → Option S} {cond : C → S → Option Bool} {tI : I → Option (List J)} {tC : Cond → Option C}
    {W : World} {Q : St → Prop} {R : S → St → Prop}
    (hi : ∀ {v s i js}, R v s → ok W s i → tI i = some js → ∃ v', many step js v = some v' ∧ R v' (next W s i))
    (hc : ∀ {v s k c b}, R v s → holds s k = some b → tC k = some c → cond c v = some b)
    {code : Lab → List (Ln Lab)} (all : ∀ l, ((code l).all fun x => (x.tr tI tC).isSome) = true) {c s} (r : Run code W Q c s) :
    ∀ {v}, R v s → (c.all fun x => (x.tr tI tC).isSome) = true →
      VRun step cond (fun l => trs tI tC (code l)) (fun v' => ∃ s', Q s' ∧ R v' s') (trs tI tC c) v := by
  induction r with
  | ret q => intro v h _; exact .ret ⟨_, q, h⟩
  | @i s x c o _ ih =>
    intro v h a
    simp only [List.all_cons, Bool.and_eq_true] at a
    obtain ⟨a, b⟩ := a
    cases t : tI x with
    | none => simp [Ln.tr, t] at a
    | some js =>
      obtain ⟨v', e, h'⟩ := hi h o t
      rw [trs, List.flatMap_cons, show (Ln.tr tI tC (.i x : Ln Lab)).getD [] = js.map .i by simp [Ln.tr, t]]
      exact .many e (ih h' b)
  | jmp _ ih => intro v h _; exact .jmp (ih h (all _))
  | @taken s k l c o _ ih =>
    intro v h a
    simp only [List.all_cons, Bool.and_eq_true] at a
    cases t : tC k with
    | none => simp [Ln.tr, t] at a
    | some j =>
      rw [trs, List.flatMap_cons, show (Ln.tr tI tC (.jcc k l)).getD [] = [.jcc j l] by simp [Ln.tr, t]]
      exact .taken (hc h o t) (ih h (all _))
  | @not s k l c o _ ih =>
    intro v h a
    simp only [List.all_cons, Bool.and_eq_true] at a
    obtain ⟨a, b⟩ := a
    cases t : tC k with
    | none => simp [Ln.tr, t] at a
    | some j =>
      rw [trs, List.flatMap_cons, show (Ln.tr tI tC (.jcc k l)).getD [] = [.jcc j l] by simp [Ln.tr, t]]
      exact .not (hc h o t) (ih h b)

theorem VRun.mono {S J C Lab : Type} {step : J → S → Option S} {cond : C → S → Option Bool} {code : Lab → List (Vn J C Lab)}
    {P P' : S → Prop} (hp : ∀ t, P t → P' t) {c s} (h : VRun step cond code P c s) : VRun step cond code P' c s := by
  induction h with
  | ret h => exact .ret (hp _ h)
  | i o _ ih => exact .i o ih
  | jmp _ ih => exact .jmp ih
  | taken o _ ih => exact .taken o ih
  | not o _ ih => exact .not o ih

theorem setx_m (s : St) (x : X) (f) : (s.setx x f).m = s.m := by cases x <;> rfl
theorem ldm_m (m : Nat → Byte) (x : List X) : ∀ (s : St) (a : Nat), (s.ldm m x a).m = s.m := by
  induction x with
  | nil => intro s a; rfl
  | cons x l ih => intro s a; simp only [St.ldm, ih, setx_m]
/-- A run changes nothing but `dst`, the table and the additional buffer. -/
theorem next_same {W : World} {s : St} {i : I} (o : ok W s i) {a : Nat} (h : ¬ Wr W a 1) : (next W s i).m a = s.m a := by
  have key : ∀ {b w : Nat} {f}, Wr W b w → put s.m b w f a = s.m a := by
    intro b w f hw; simp only [put]
    refine ite_eq_right fun c => h ?_
    rcases hw with ⟨h1, h2⟩ | ⟨h1, h2, h3⟩ | ⟨h1, h2, h3⟩
    · exact .inl ⟨by omega, by omega⟩
    · exact .inr (.inl ⟨by omega, by omega, by omega⟩)
    · exact .inr (.inr ⟨by omega, by omega, by omega⟩)
  cases i
  case st => exact key o
  case sti => exact key o
  case stx => exact key o
  case stxa => exact key o.1
  case result => rfl
  case resb => rfl
  case stn => exact key o
  case sty => exact key o
  case st2 => exact key o
  case st2p => simp only [next, (set_same _ _ _).2.2.2.1]; exact key o
  case vzero => rfl
  case res => exact key (.inr (.inr o))
  case avx o' =>
    cases o'
    case st => exact key o
    case kst => exact key o
    case stk a' k r =>
      simp only [putk]; refine ite_eq_right fun ⟨c1, c2, c3⟩ => h ?_
      have := o _ (by omega) c3; rwa [Nat.add_sub_cancel' c1] at this
    all_goals simp only [next, Z.next, (set_same _ _ _).2.2.2.1]
  case neon o' =>
    cases o'
    case stm => simp only [next, N.next, (set_same _ _ _).2.2.2.1]; exact key o
    case str => simp only [next, N.next, (set_same _ _ _).2.2.2.1]; exact key o
    case st => simp only [next, N.next, (set_same _ _ _).2.2.2.1]; exact key o
    case std => exact key o
    all_goals simp only [next, N.next, (set_same _ _ _).2.2.2.1, setx_m, ldm_m]
  case avx2 o' =>
    cases o'
    case sto => exact key o
    case sth => exact key o
    all_goals simp only [next, Y.next, (set_same _ _ _).2.2.2.1, setx_m]
  case dec z d => cases z <;> simp only [next, (set_same _ _ _).2.2.2.1]
  all_goals simp only [next, (set_same _ _ _).2.2.2.1, setx_m]
theorem Run.same {Lab : Type} {code : Lab → List (Ln Lab)} {W : World} {Q : St → Prop} {c s} (r : Run code W Q c s) :
    Run code W (fun t => Q t ∧ ∀ a, ¬ Wr W a 1 → t.m a = s.m a) c s := by
  have mono : ∀ {P P' : St → Prop} {c s}, (∀ t, P t → P' t) → Run code W P c s → Run code W P' c s := by
    intro P P' c s hp h
    induction h with
    | ret h => exact .ret (hp _ h)
    | i o _ ih => exact .i o ih
    | jmp _ ih => exact .jmp ih
    | taken o _ ih => exact .taken o ih
    | not o _ ih => exact .not o ih
  induction r with
  | ret h => exact .ret ⟨h, fun _ _ => rfl⟩
  | i o _ ih => exact .i o (mono (fun t ⟨q, h⟩ => ⟨q, fun a ha => (h a ha).trans (next_same o ha)⟩) ih)
  | jmp _ ih => exact .jmp ih
  | taken o _ ih => exact .taken o ih
  | not o _ ih => exact .not o ih

/-! ### Registers and bytes -/
theorem getx_setx (s : St) (d r : X) (f) : (s.setx d f).getx r = if r = d then f else s.getx r := by
  cases d <;> cases r <;> first | rfl | simp only [St.setx, St.getx, X.v.injEq]

/-- A byte of a read. -/
theorem read_byte (m : Mem) (a : Addr) {n j : Nat} (hj : j < n) :
    (m.read a n).extractLsb' (8 * j) 8 = m (a + BitVec.ofNat 64 j) := by
  induction n generalizing a j with
  | zero => omega
  | succ n ih =>
    simp only [Mem.read]
    cases j with
    | zero => ext i hi; simp [BitVec.getLsbD_append, hi]
    | succ j =>
      have : a + BitVec.ofNat 64 (j + 1) = a + 1 + BitVec.ofNat 64 j := by
        rw [BitVec.add_assoc]; congr 1; rw [Nat.add_comm, BitVec.ofNat_add]; rfl
      rw [this, ← ih (a + 1) (by omega)]
      ext i hi
      simp only [BitVec.getElem_extractLsb', BitVec.getLsbD_append, show ¬ (8 * (j + 1) + i < 8) by omega, ite_false]
      congr 1; omega
/-- The number in `w` bytes of a value, from byte `k` on. -/
theorem le_bits {n : Nat} {v : BitVec n} {f : Nat → Byte} : ∀ {w a k : Nat}, (∀ j, j < w → f (a + j) = v.extractLsb' (8 * (k + j)) 8) →
    le f a w = (v.extractLsb' (8 * k) (8 * w)).toNat
  | 0, a, k, _ => by simp only [le]; rw [BitVec.extractLsb'_toNat]; simp [Nat.mod_one]
  | w + 1, a, k, h => by
    have h0 := h 0 (by omega)
    rw [le_succ, le_bits (w := w) (a := a + 1) (k := k + 1) fun j hj => by rw [show a + 1 + j = a + (j + 1) by omega, h _ (by omega)]; congr 1; omega]
    rw [Nat.add_zero, Nat.add_zero] at h0
    rw [h0]; simp only [BitVec.extractLsb'_toNat, Nat.shiftRight_eq_div_pow]
    rw [show 8 * (k + 1) = 8 * k + 8 by omega, Nat.pow_add, ← Nat.div_div_eq_div_mul, show 8 * (w + 1) = 8 + 8 * w by omega, Nat.pow_add 2 8, Nat.mod_mul]
theorem byteOf_ext {n : Nat} {w : BitVec n} {k j : Nat} (e : w.toNat = k) : byteOf k j = w.extractLsb' (8 * j) 8 := by
  apply BitVec.eq_of_toNat_eq
  rw [BitVec.extractLsb'_toNat, e, byteOf, BitVec.toNat_ofNat, Nat.shiftRight_eq_div_pow, Nat.pow_mul]
/-- The bytes that a store of the low `w` bytes of a register writes. -/
theorem byteOf_low {w k j : Nat} {n : BitVec (8 * w)} (e : n.toNat = k % 2 ^ (8 * w)) (hj : j < w) : byteOf k j = n.extractLsb' (8 * j) 8 := by
  apply BitVec.eq_of_toNat_eq
  rw [BitVec.extractLsb'_toNat, e, byteOf, BitVec.toNat_ofNat, Nat.shiftRight_eq_div_pow, Nat.pow_mul, Nat.pow_mul,
    show 2 ^ 8 = 256 from rfl]
  obtain ⟨d, rfl⟩ : ∃ d, w = j + (d + 1) := ⟨w - j - 1, by omega⟩
  rw [Nat.pow_add, Nat.mod_mul_right_div_self, Nat.pow_succ, Nat.mod_mod_of_dvd _ (Nat.dvd_mul_left ..)]
theorem read_le (m : Nat → Byte) (mem : Mem) (w : Nat) : ∀ (a : Addr) (n : Nat),
    (∀ j, j < w → m (n + j) = mem (a + BitVec.ofNat 64 j)) → (mem.read a w).toNat = le m n w := by
  induction w with
  | zero => intros; simp only [le]; rfl
  | succ w ih =>
    intro a n h
    have h0 := h 0 (by omega)
    have := ih (a + 1) (n + 1) fun j hj => by
      rw [show n + 1 + j = n + (j + 1) by omega, h _ (by omega)]; congr 1
      rw [BitVec.add_assoc]; congr 1; rw [Nat.add_comm, BitVec.ofNat_add]; rfl
    simp only [Nat.add_zero, BitVec.add_zero] at h0
    simp only [Mem.read, le, BitVec.toNat_append, this, h0]
    have := (mem a).isLt
    rw [Nat.shiftLeft_eq, Nat.mul_comm, ← Nat.two_pow_add_eq_or_of_lt this]; omega
theorem read_write (m : Mem) (a : Addr) (u : BitVec 64) : (m.write a 8 u).read a 8 = u := by
  apply BitVec.eq_of_getLsbD_eq
  intro i hi
  have q := read_byte (m.write a 8 u) a (show i / 8 < 8 by omega)
  have q2 : (m.write a 8 u) (a + BitVec.ofNat 64 (i / 8)) = u.extractLsb' (8 * (i / 8)) 8 := by
    have z : (a + BitVec.ofNat 64 (i / 8) - a).toNat = i / 8 := by bv_omega
    simp only [Mem.write, z]; rw [ite_eq_left (by omega)]
  have q3 := congrArg (·.getLsbD (i % 8)) (q.trans q2)
  simp only [BitVec.getLsbD_extractLsb', show i % 8 < 8 by omega, decide_true, Bool.true_and,
    show 8 * (i / 8) + i % 8 = i by omega] at q3
  exact q3
/-- A register whose low `k` bits are replaced. -/
theorem low_append {k : Nat} (w : Nat) (hk : k = 8 * w) (hw : k ≤ 64) (g : BitVec 64) (b : BitVec k) :
    (g.extractLsb' k (64 - k) ++ b).toNat = lower w g.toNat b.toNat := by
  subst hk
  have hb := b.isLt; have hg := g.isLt
  have : g.toNat / 2 ^ (8 * w) < 2 ^ (64 - 8 * w) := by
    rw [Nat.div_lt_iff_lt_mul (Nat.pow_pos (by decide)), ← Nat.pow_add, Nat.sub_add_cancel hw]; exact hg
  rw [BitVec.toNat_append, BitVec.extractLsb'_toNat, Nat.shiftRight_eq_div_pow, Nat.mod_eq_of_lt this, Nat.shiftLeft_eq, Nat.mul_comm,
    ← Nat.two_pow_add_eq_or_of_lt hb, lower, show 256 ^ w = 2 ^ (8 * w) by rw [Nat.pow_mul], Nat.mul_comm]

set_option hygiene false in
/-- `t` says what an instruction is translated to: the registers and operands that it has, as `p`. -/
macro "untr" p:Lean.Parser.Tactic.rcasesPatMed : tactic => `(tactic| (simp only [bind, Option.bind_eq_some_iff, Option.some.injEq] at t; obtain $p := t))

/-! ### Memory -/
/-- Go's argument at `off(FP)`, the same on both architectures. -/
def Arg.off : Arg → Nat | .dstBase => 0 | .dstLen => 8 | .srcBase => 24 | .srcLen => 32 | .tmp => 48 | .s0 => 56 | .r0 => 64 | .p k => 8 * k

/-- How a function uses the stack. -/
structure Lay where
  /-- The bytes that the arguments take, and the offset of the result from them. A function that has no result, but writes to an
  argument, has that as its result, and does not read it as an argument. -/
  (args ret : Nat)
  /-- How far the stack pointer is below the arguments. -/
  sp : Nat
  /-- The slots of 8 bytes that the code has, from `base` above the stack pointer up. -/
  slots : Nat
  base : Nat := 0
  /-- How many of the slots, from the first one up, are the arrays of the code. -/
  arr : Nat := 0
  /-- How many bytes of a vector register the code uses, and the names of its tables. It is 0 for code with AVX-512, whose vectors are apart. -/
  vec : Nat := 16
  /-- Whether the arguments are those of `Arg.p`, and not the others. -/
  ptrs : Bool := false
  /-- Whether `dstBase` to `tmp` are arguments then as well. -/
  both : Bool := false
  sym : Nat → Option String := fun _ => none
  /-- Whether amd64 code shifts by a register with SHRX, and not SHR. -/
  shx : Bool := false
  /-- Whether there are more results after the first one. -/
  res : Bool := false
  /-- Whether there is a result at all, or an argument that the function writes to. -/
  out : Bool := true
  /-- Arguments that the code uses as slots, after the others: how many, next to each other, and the offset of the first one. -/
  (ups upa : Nat := 0)
  /-- A buffer in the frame of arm64 code, as the number of a table, and how far it is above the stack pointer. -/
  buf : Option (Nat × Nat) := none
/-- How far slot `k` is above the stack pointer. -/
def Lay.at (L : Lay) (k : Nat) : Nat := if k < L.slots then L.base + 8 * k else L.sp + L.upa + 8 * (k - L.slots)
/-- The arguments, without those that are slots, and one that is the result. -/
@[reducible] def Lay.has (L : Lay) (a : Arg) : Prop := a.off + 8 ≤ L.args ∧ (a.off + 8 ≤ L.ret ∨ L.ret + 8 ≤ a.off) ∧
  (a.off + 8 ≤ L.upa ∨ L.upa + 8 * L.ups ≤ a.off) ∧ (match a with | .p _ => L.ptrs | .s0 | .r0 => !L.ptrs | _ => !L.ptrs || L.both) = true
/-- The bytes below the arguments that the code uses. -/
@[reducible] def Lay.low (L : Lay) : Nat := if L.slots = 0 then 0 else L.sp - L.base
structure Lay.Ok (L : Lay) : Prop where
  args : L.args ≤ 200
  ret : L.ret ≤ 200
  slots : 8 * L.slots ≤ L.low
  sp : 8 ≤ L.sp ∧ L.sp ≤ 4096 ∧ L.sp % 8 = 0
  vec : L.vec = 16 ∨ L.vec = 32 ∨ L.vec = 0 := by decide
  arr : L.arr ≤ L.slots := by exact Nat.zero_le _

/-- What does not change in a run. The arguments are at `P`, and `rd` and `wr` are the regions that may be read, and written. -/
structure Fixed (W : World) (L : Lay) (P : Nat) (rd wr : List Region) : Prop where
  lay : L.Ok
  hi : W.hi < 281474976710656 ∧ W.shi < 281474976710656 ∧ W.thi < 281474976710656
  top : P + L.ret + 8 < 9223372036854775808
  low : L.low ≤ P
  src : W.slo < W.shi → ⟨BitVec.ofNat 64 W.slo, W.shi - W.slo⟩ ∈ rd
  args : ⟨BitVec.ofNat 64 P, L.args⟩ ∈ rd
  dst : ⟨BitVec.ofNat 64 W.lo, W.hi - W.lo⟩ ∈ wr
  tab : W.tlo < W.thi → ⟨BitVec.ofNat 64 W.tlo, W.thi - W.tlo⟩ ∈ wr
  ret : L.out = true → ⟨BitVec.ofNat 64 (P + L.ret), 8⟩ ∈ wr
  slots : 0 < L.slots → ⟨BitVec.ofNat 64 (P - L.low), 8 * L.slots⟩ ∈ wr
  adst : W.hi + L.low ≤ P ∨ (P + L.ret + 8 ≤ W.lo ∧ P + L.args ≤ W.lo)
  asrc : W.shi + L.low ≤ P ∨ (P + L.ret + 8 ≤ W.slo ∧ P + L.args ≤ W.slo)
  atab : W.tlo < W.thi → W.thi + L.low ≤ P ∨ (P + L.ret + 8 ≤ W.tlo ∧ P + L.args ≤ W.tlo)
  ro : ∀ a w, W.ro a w → 0 < w → InRegions rd (BitVec.ofNat 64 a) w ∧ a + w < 281474976710656 ∧ (a + w + L.low ≤ P ∨ (P + L.ret + 8 ≤ a ∧ P + L.args ≤ a))
  more : W.xlo < W.xhi → ⟨BitVec.ofNat 64 W.xlo, W.xhi - W.xlo⟩ ∈ wr ∧ W.xhi < 281474976710656 ∧
    (W.xhi + L.low ≤ P ∨ (P + L.ret + 8 ≤ W.xlo ∧ P + L.args ≤ W.xlo)) := by exact fun h => absurd h (Nat.lt_irrefl 0)
  res : L.res = true → W.xlo = P + L.ret + 8 := by exact fun h => absurd h (by decide)
  arr : W.arr = L.arr := by rfl
  ups : 0 < L.ups → ⟨BitVec.ofNat 64 (P + L.upa), 8 * L.ups⟩ ∈ wr
  upa : L.upa + 8 * L.ups ≤ L.args ∧ (L.upa + 8 * L.ups ≤ L.ret ∨ L.ret + 8 ≤ L.upa)

/-- `m`, and apart from it the result `rt` and the slots `sl`, describe `mem`. -/
structure MRel (W : World) (L : Lay) (P : Nat) (mem : Mem) (m : Nat → Byte) (rt : Nat) (sl : Nat → Nat) : Prop where
  byte : ∀ a : Addr, ¬ (P + L.ret ≤ a.toNat ∧ a.toNat < P + L.ret + 8) → ¬ (P - L.low ≤ a.toNat ∧ a.toNat < P - L.low + 8 * L.slots) →
    ¬ (P + L.upa ≤ a.toNat ∧ a.toNat < P + L.upa + 8 * L.ups) → m a.toNat = mem a
  arg : ∀ a : Arg, L.has a → le m (P + a.off) 8 = W.arg a
  rt : (mem.read (BitVec.ofNat 64 (P + L.ret)) 8).toNat = rt
  slot : ∀ k, k < L.slots → (mem.read (BitVec.ofNat 64 (P - L.low + 8 * k)) 8).toNat = sl k
  up : ∀ k, k < L.ups → (mem.read (BitVec.ofNat 64 (P + L.upa + 8 * k)) 8).toNat = sl (L.slots + k)

variable {W : World} {L : Lay} {P : Nat} {rd wr : List Region} {mem : Mem} {m : Nat → Byte} {rt : Nat} {sl : Nat → Nat}

/-- Without arguments that are slots. -/
theorem MRel.bytes (h : MRel W L P mem m rt sl) (a : Addr) (h1 : ¬ (P + L.ret ≤ a.toNat ∧ a.toNat < P + L.ret + 8)) (h2 : ¬ (P - L.low ≤ a.toNat ∧ a.toNat < P - L.low + 8 * L.slots))
    (u : L.ups = 0 := by rfl) : m a.toNat = mem a := h.byte a h1 h2 (by omega)
/-- A read of 8 bytes elsewhere than a store. -/
theorem read_other {a : Addr} {w n : Nat} {u : BitVec (8 * w)} (h : n + 8 ≤ a.toNat ∨ a.toNat + w ≤ n) (hn : n + 8 < 18446744073709551616)
    (hw : a.toNat + w < 18446744073709551616) : (mem.write a w u).read (BitVec.ofNat 64 n) 8 = mem.read (BitVec.ofNat 64 n) 8 := by
  refine BitVec.eq_of_toNat_eq ?_
  refine (read_le (fun n => mem.write a w u (BitVec.ofNat 64 n)) _ 8 _ n fun j hj => ?_).trans
    ((le_congr fun j hj => ?_).trans (read_le (fun n => mem (BitVec.ofNat 64 n)) _ 8 _ n fun j hj => ?_).symm)
  · simp only [BitVec.ofNat_add]
  · simp only [Mem.write]; rw [ite_eq_right (by bv_omega)]
  · simp only [BitVec.ofNat_add]

/-- A load that the proof's machine allows. -/
theorem MRel.ld (h : MRel W L P mem m rt sl) (X : Fixed W L P rd wr) {a : Addr} {n w : Nat} (e : a.toNat = n) (o : Rd W n w) (hw : 0 < w) :
    InRegions (rd ++ wr) a w ∧ ∀ j, j < w → m (n + j) = mem (a + BitVec.ofNat 64 j) := by
  obtain ⟨⟨l1, l2, l3, l4, -, -⟩, ⟨t1, t2, t3⟩, top, low, x1, x2, x3, x5, x4, x6, a1, a2, a3, a4, a5, -, -, u1, u2⟩ := X
  subst e
  have key : (InRegions (rd ++ wr) a w) ∧ (a.toNat + w < 281474976710656) ∧ (a.toNat + w + L.low ≤ P ∨ (P + L.ret + 8 ≤ a.toNat ∧ P + L.args ≤ a.toNat)) := by
    rcases o with (⟨o1, o2⟩ | ⟨o1, o2, o3⟩ | ⟨o1, o2, o3⟩) | ⟨o1, o2⟩ | o1
    · exact ⟨⟨_, List.mem_append_right _ x3, by simp only [Region.Contains]; bv_omega⟩, by omega, by omega⟩
    · have := a3 (by omega)
      exact ⟨⟨_, List.mem_append_right _ (x5 (by omega)), by simp only [Region.Contains]; bv_omega⟩, by omega, by omega⟩
    · obtain ⟨y1, y2, y3⟩ := a5 (by omega)
      exact ⟨⟨_, List.mem_append_right _ y1, by simp only [Region.Contains]; bv_omega⟩, by omega, by omega⟩
    · exact ⟨⟨_, List.mem_append_left _ (x1 (by omega)), by simp only [Region.Contains]; bv_omega⟩, by omega, by omega⟩
    · obtain ⟨⟨r, y1, y2⟩, y3, y4⟩ := a4 _ _ o1 hw
      rw [BitVec.ofNat_toNat, BitVec.setWidth_eq] at y2
      exact ⟨⟨r, List.mem_append_left _ y1, y2⟩, y3, y4⟩
  refine ⟨key.1, fun j hj => ?_⟩
  have q : (a + BitVec.ofNat 64 j).toNat = a.toNat + j := by bv_omega
  rw [← h.byte _ (by omega) (by omega) (by omega), q]
theorem MRel.le (h : MRel W L P mem m rt sl) (X : Fixed W L P rd wr) {a : Addr} {n w : Nat} (e : a.toNat = n) (o : Rd W n w) (hw : 0 < w) :
    (mem.read a w).toNat = le m n w := read_le _ _ _ _ _ (h.ld X e o hw).2

/-- Where a store is that the proof's machine allows. -/
theorem Fixed.store (X : Fixed W L P rd wr) {a : Addr} {w : Nat} (o : Wr W a.toNat w) (hw : 0 < w) :
    InRegions wr a w ∧ a.toNat + w < 281474976710656 ∧ (a.toNat + w + L.low ≤ P ∨ (P + L.ret + 8 ≤ a.toNat ∧ P + L.args ≤ a.toNat)) := by
  obtain ⟨⟨l1, l2, l3, l4, -, -⟩, ⟨t1, t2, t3⟩, top, low, x1, x2, x3, x5, x4, x6, a1, a2, a3, a4, a5, -, -, u1, u2⟩ := X
  rcases o with ⟨o1, o2⟩ | ⟨o1, o2, o3⟩ | ⟨o1, o2, o3⟩
  · exact ⟨⟨_, x3, by simp only [Region.Contains]; bv_omega⟩, by omega, by omega⟩
  · have := a3 (by omega)
    exact ⟨⟨_, x5 (by omega), by simp only [Region.Contains]; bv_omega⟩, by omega, by omega⟩
  · obtain ⟨y1, y2, y3⟩ := a5 (by omega)
    exact ⟨⟨_, y1, by simp only [Region.Contains]; bv_omega⟩, by omega, by omega⟩
/-- A store that it allows. -/
theorem MRel.st (h : MRel W L P mem m rt sl) (X : Fixed W L P rd wr) {a : Addr} {n w : Nat} (e : a.toNat = n) (o : Wr W n w) (hw : 0 < w) :
    InRegions wr a w ∧ ∀ (u : BitVec (8 * w)) (f : Nat → Byte), (∀ j, j < w → f j = u.extractLsb' (8 * j) 8) →
      MRel W L P (mem.write a w u) (put m n w f) rt sl := by
  subst e
  have key := X.store o hw
  obtain ⟨⟨l1, l2, l3, l4, -, -⟩, ⟨t1, t2, t3⟩, top, low, x1, x2, x3, x5, x4, x6, a1, a2, a3, a4, a5, -, -, u1, u2⟩ := X
  obtain ⟨k1, k2, k3⟩ := key
  refine ⟨k1, fun u f hf => ⟨fun x hx hx' hx2 => ?_, fun g hg => ?_, ?_, fun k hk => ?_, fun k hk => ?_⟩⟩
  · simp only [put, Mem.write]
    by_cases c : a.toNat ≤ x.toNat ∧ x.toNat < a.toNat + w
    · have q : (x - a).toNat = x.toNat - a.toNat := by bv_omega
      rw [ite_eq_left c, ite_eq_left (by omega), q]; exact hf _ (by omega)
    · rw [ite_eq_right c, ite_eq_right (by bv_omega)]; exact h.byte x hx hx' hx2
  · rw [← h.arg g hg]; refine le_congr fun j hj => ?_
    simp only [put]; rw [ite_eq_right (by omega)]
  · rw [← h.rt, read_other (by omega) (by omega) (by omega)]
  · rw [← h.slot k hk, read_other (by omega) (by omega) (by omega)]
  · rw [← h.up k hk, read_other (by omega) (by omega) (by omega)]
/-- A store of those of 64 bytes for which `k` holds. -/
theorem MRel.stk (h : MRel W L P mem m rt sl) (X : Fixed W L P rd wr) {a : Addr} {n : Nat} {k : Nat → Bool} (e : a.toNat = n) (o : ∀ i, i < 64 → k i = true → Wr W (n + i) 1) (f : Nat → Byte) :
    (∀ i < 64, k i = true → InRegions wr (a + BitVec.ofNat 64 i) 1) ∧
      MRel W L P (fun x => if (x - a).toNat < 64 ∧ k (x - a).toNat = true then f (x - a).toNat else mem x) (putk m n 64 k f) rt sl := by
  subst e
  have key : ∀ i < 64, k i = true → (a + BitVec.ofNat 64 i).toNat = a.toNat + i ∧ InRegions wr (a + BitVec.ofNat 64 i) 1 ∧ a.toNat + i + 1 < 281474976710656 ∧
      (a.toNat + i + 1 + L.low ≤ P ∨ (P + L.ret + 8 ≤ a.toNat + i ∧ P + L.args ≤ a.toNat + i)) := fun i hi hk => by
    have b : a.toNat + i < 281474976710656 := by
      obtain ⟨t1, t2, t3⟩ := X.hi
      rcases o i hi hk with ⟨o1, o2⟩ | ⟨o1, o2, o3⟩ | ⟨o1, o2, o3⟩
      · omega
      · omega
      · have := (X.more (by omega)).2.1; omega
    have q : (a + BitVec.ofNat 64 i).toNat = a.toNat + i := by bv_omega
    have := X.store (a := a + BitVec.ofNat 64 i) (w := 1) (by rw [q]; exact o i hi hk) (by decide)
    rw [q] at this; exact ⟨q, this⟩
  -- A byte that is stored is at none of the places that stay.
  have off : ∀ x : Addr, (x - a).toNat < 64 ∧ k (x - a).toNat = true → x.toNat = a.toNat + (x - a).toNat ∧ (x.toNat + 1 + L.low ≤ P ∨ (P + L.ret + 8 ≤ x.toNat ∧ P + L.args ≤ x.toNat)) := fun x hx => by
    obtain ⟨k1, -, k2, k3⟩ := key _ hx.1 hx.2
    have q : x.toNat = a.toNat + (x - a).toNat := by rw [← k1, BitVec.ofNat_toNat, BitVec.setWidth_eq]; congr 1; bv_omega
    exact ⟨q, by omega⟩
  have l := X.lay; have l1 := l.slots; have l3 := l.arr; have l4 := l.args; have top := X.top; have low := X.low; have upa := X.upa
  -- 8 bytes that stay.
  have eight : ∀ n, n + 8 < 18446744073709551616 → (∀ x : Addr, n ≤ x.toNat → x.toNat < n + 8 → ¬ (x.toNat + 1 + L.low ≤ P ∨ (P + L.ret + 8 ≤ x.toNat ∧ P + L.args ≤ x.toNat))) →
      (Mem.read (fun x => if (x - a).toNat < 64 ∧ k (x - a).toNat = true then f (x - a).toNat else mem x) (BitVec.ofNat 64 n) 8) = mem.read (BitVec.ofNat 64 n) 8 := fun n hn hx => by
    refine BitVec.eq_of_toNat_eq ?_
    refine (read_le (fun n => (fun x : Addr => if (x - a).toNat < 64 ∧ k (x - a).toNat = true then f (x - a).toNat else mem x) (BitVec.ofNat 64 n)) _ 8 _ n fun j hj => ?_).trans
      ((le_congr fun j hj => ?_).trans (read_le (fun n => mem (BitVec.ofNat 64 n)) _ 8 _ n fun j hj => ?_).symm)
    · simp only [BitVec.ofNat_add]
    · refine ite_eq_right fun c => hx _ ?_ ?_ (off _ c).2 <;> (rw [BitVec.toNat_ofNat, Nat.mod_eq_of_lt (by omega)]; omega)
    · simp only [BitVec.ofNat_add]
  refine ⟨fun i hi hk => (key i hi hk).2.1, fun x hx hx' hx2 => ?_, fun g hg => ?_, ?_, fun j hj => ?_, fun j hj => ?_⟩
  · simp only [putk]
    by_cases c : (x - a).toNat < 64 ∧ k (x - a).toNat = true
    · have q := (off x c).1
      rw [ite_eq_left c, ite_eq_left ⟨by omega, by omega, by rw [show x.toNat - a.toNat = (x - a).toNat by omega]; exact c.2⟩]; congr 1; omega
    · have c' : ¬ (a.toNat ≤ x.toNat ∧ x.toNat < a.toNat + 64 ∧ k (x.toNat - a.toNat) = true) := fun ⟨c1, c2, c3⟩ => c (by
        have q : (x - a).toNat = x.toNat - a.toNat := by bv_omega
        rw [q]; exact ⟨by omega, c3⟩)
      rw [ite_eq_right c, ite_eq_right c']; exact h.byte x hx hx' hx2
  · rw [← h.arg g hg]; refine le_congr fun j hj => ?_
    simp only [putk]; refine ite_eq_right fun ⟨c1, c2, c3⟩ => ?_
    have := (key _ (by omega) c3).2.2; have := hg.1; omega
  · rw [← h.rt]; exact congrArg BitVec.toNat (eight _ (by omega) fun x h1 h2 => by omega)
  · rw [← h.slot j hj]; exact congrArg BitVec.toNat (eight _ (by omega) fun x h1 h2 => by omega)
  · have : P + L.upa + 8 * j + 8 ≤ P + L.args := by omega
    rw [← h.up j hj]; exact congrArg BitVec.toNat (eight _ (by omega) fun x h1 h2 => by omega)

/-- A load of an argument. -/
theorem MRel.get (h : MRel W L P mem m rt sl) (X : Fixed W L P rd wr) (g : Arg) (hg : L.has g) {a : Addr} (e : a.toNat = P + g.off) :
    InRegions (rd ++ wr) a 8 ∧ (mem.read a 8).toNat = W.arg g := by
  obtain ⟨⟨l1, l2, l3, l4, -, -⟩, ⟨t1, t2, t3⟩, top, low, x1, x2, x3, x5, x4, x6, -, -, -, -, -, -, -, u1, u2⟩ := X
  refine ⟨⟨_, List.mem_append_left _ x2, by simp only [Region.Contains]; bv_omega⟩, ?_⟩
  rw [← h.arg g hg]
  refine read_le _ _ _ _ _ fun j hj => ?_
  have q : (a + BitVec.ofNat 64 j).toNat = P + g.off + j := by bv_omega
  rw [← h.byte _ (by omega) (by omega) (by omega), q]

theorem le_div {m : Nat → Byte} : ∀ {w k a : Nat}, k < w → le m a w / 256 ^ k % 256 = (m (a + k)).toNat := by
  intro w k a h
  have e := congrArg BitVec.toNat (byte_le m a h)
  rwa [byteOf, BitVec.toNat_ofNat] at e
/-- A load of one byte of an argument. -/
theorem MRel.getb (h : MRel W L P mem m rt sl) (X : Fixed W L P rd wr) (g : Arg) (hg : L.has g) {k : Nat} (hk : k < 8) {a : Addr} (e : a.toNat = P + g.off + k) :
    InRegions (rd ++ wr) a 1 ∧ (mem a).toNat = W.arg g / 256 ^ k % 256 := by
  obtain ⟨⟨l1, l2, l3, l4, -, -⟩, ⟨t1, t2, t3⟩, top, low, x1, x2, x3, x5, x4, x6, -, -, -, -, -, -, -, u1, u2⟩ := X
  refine ⟨⟨_, List.mem_append_left _ x2, by simp only [Region.Contains]; bv_omega⟩, ?_⟩
  rw [← h.arg g hg, le_div hk, ← e, h.byte a (by omega) (by omega) (by omega)]

/-- A load of the result. -/
theorem MRel.sav (h : MRel W L P mem m rt sl) (X : Fixed W L P rd wr) (o : L.out = true) {a : Addr} (e : a.toNat = P + L.ret) :
    InRegions (rd ++ wr) a 8 ∧ (mem.read a 8).toNat = rt := by
  have := X.top
  have ea : a = BitVec.ofNat 64 (P + L.ret) := by bv_omega
  exact ⟨⟨_, List.mem_append_right _ (X.ret o), by simp only [Region.Contains]; bv_omega⟩, by rw [ea]; exact h.rt⟩

/-- The store of the result. -/
theorem MRel.ret (h : MRel W L P mem m rt sl) (X : Fixed W L P rd wr) (o : L.out = true) {a : Addr} (e : a.toNat = P + L.ret) (u : BitVec 64) :
    InRegions wr a 8 ∧ MRel W L P (mem.write a 8 u) m u.toNat sl := by
  obtain ⟨⟨l1, l2, l3, l4, -, -⟩, ⟨t1, t2, t3⟩, top, low, x1, x2, x3, x5, x4, x6, -, -, -, -, -, -, -, u1, u2⟩ := X
  have ea : a = BitVec.ofNat 64 (P + L.ret) := by bv_omega
  refine ⟨⟨_, x4 o, by simp only [Region.Contains]; bv_omega⟩, fun x hx hx' hx2 => ?_, h.arg, ?_, fun k hk => ?_, fun k hk => ?_⟩
  · simp only [Mem.write]; rw [ite_eq_right (by bv_omega)]; exact h.byte x hx hx' hx2
  · rw [← ea]; exact congrArg _ (read_write ..)
  · rw [← h.slot k hk, read_other (by omega) (by omega) (by omega)]
  · rw [← h.up k hk, read_other (by omega) (by omega) (by omega)]

/-- The store of a result of one byte. -/
theorem MRel.retb (h : MRel W L P mem m rt sl) (X : Fixed W L P rd wr) (o : L.out = true) {a : Addr} (e : a.toNat = P + L.ret) (u : BitVec (8 * 1)) :
    InRegions wr a 1 ∧ MRel W L P (mem.write a 1 u) m (lower 1 rt u.toNat) sl := by
  obtain ⟨⟨l1, l2, l3, l4, -, -⟩, ⟨t1, t2, t3⟩, top, low, x1, x2, x3, x5, x4, x6, -, -, -, -, -, -, -, u1, u2⟩ := X
  have ea : a = BitVec.ofNat 64 (P + L.ret) := by bv_omega
  refine ⟨⟨_, x4 o, by simp only [Region.Contains]; bv_omega⟩, fun x hx hx' hx2 => ?_, h.arg, ?_, fun k hk => ?_, fun k hk => ?_⟩
  · simp only [Mem.write]; rw [ite_eq_right (by bv_omega)]; exact h.byte x hx hx' hx2
  · rw [← h.rt, read_le (fun n => mem (BitVec.ofNat 64 n)) mem 8 _ (P + L.ret) fun j _ => by simp only [BitVec.ofNat_add],
      read_le (fun n => mem.write a 1 u (BitVec.ofNat 64 n)) (mem.write a 1 u) 8 _ (P + L.ret) fun j _ => by simp only [BitVec.ofNat_add], le_succ, le_succ _ _ 7,
      le_congr (m := fun n => mem.write a 1 u (BitVec.ofNat 64 n)) (m' := fun n => mem (BitVec.ofNat 64 n)) (x := P + L.ret + 1) (y := P + L.ret + 1) (w := 7) fun j hj => by
        simp only [Mem.write]; rw [ite_eq_right (by bv_omega)]]
    have q : (mem.write a 1 u (BitVec.ofNat 64 (P + L.ret))).toNat = u.toNat := by
      rw [← ea]; simp [Mem.write]
    have := (mem (BitVec.ofNat 64 (P + L.ret))).isLt
    rw [q, lower]; omega
  · rw [← h.slot k hk, read_other (by omega) (by omega) (by omega)]
  · rw [← h.up k hk, read_other (by omega) (by omega) (by omega)]

/-- A load of a slot. -/
theorem MRel.sld (h : MRel W L P mem m rt sl) (X : Fixed W L P rd wr) {k : Nat} (hk : k < L.slots) {a : Addr} (e : a.toNat = P - L.low + 8 * k) :
    InRegions (rd ++ wr) a 8 ∧ (mem.read a 8).toNat = sl k := by
  obtain ⟨⟨l1, l2, l3, l4, -, -⟩, ⟨t1, t2, t3⟩, top, low, x1, x2, x3, x5, x4, x6, -, -, -, -, -, -, -, u1, u2⟩ := X
  have ea : a = BitVec.ofNat 64 (P - L.low + 8 * k) := by bv_omega
  exact ⟨⟨_, List.mem_append_right _ (x6 (by omega)), by simp only [Region.Contains]; bv_omega⟩, by rw [ea]; exact h.slot k hk⟩
/-- The low half of a slot. -/
theorem read4 {a : Addr} : (mem.read a 4).toNat = (mem.read a 8).toNat % 4294967296 := by
  have e := fun w => read_le (fun j => mem (a + BitVec.ofNat 64 j)) mem w a 0 fun j _ => by rw [Nat.zero_add]
  rw [e 4, e 8]; simp only [Asm.le]
  omega
theorem region4 {R : List Region} {a : Addr} (h : InRegions R a 8) (ha : a.toNat + 8 < 2 ^ 64) : InRegions R a 4 := by
  obtain ⟨r, h1, h2⟩ := h; exact ⟨r, h1, by simp only [Region.Contains] at *; omega⟩
/-- A store of 4 bytes is one of 8 that puts the upper 4 back. -/
theorem write4 (m : Mem) (a : Addr) (u : BitVec 32) : ∃ w : BitVec 64, m.write a 4 u = m.write a 8 w ∧ w.toNat = lower 4 (m.read a 8).toNat (u.toNat % 256 ^ 4) := by
  have b1 := (m.read a 8).isLt; have b2 := u.isLt
  have e : (BitVec.ofNat 64 (lower 4 (m.read a 8).toNat (u.toNat % 256 ^ 4))).toNat = lower 4 (m.read a 8).toNat (u.toNat % 256 ^ 4) := by
    rw [BitVec.toNat_ofNat]; unfold lower; omega
  refine ⟨_, ?_, e⟩
  funext x
  simp only [Mem.write]
  obtain ⟨i, hi⟩ : ∃ i, i = (x - a).toNat := ⟨_, rfl⟩
  have hx : x = a + BitVec.ofNat 64 i := by rw [hi]; bv_omega
  rw [← hi]
  by_cases c : i < 8
  · have q := congrArg BitVec.toNat (read_byte m a (n := 8) c)
    rw [← hx, BitVec.extractLsb'_toNat, Nat.shiftRight_eq_div_pow] at q
    rw [ite_eq_left c]
    apply BitVec.eq_of_toNat_eq
    rw [BitVec.extractLsb'_toNat, e, Nat.shiftRight_eq_div_pow]
    split
    · next c4 =>
      rw [BitVec.extractLsb'_toNat, Nat.shiftRight_eq_div_pow]; unfold lower
      obtain h | h | h | h : i = 0 ∨ i = 1 ∨ i = 2 ∨ i = 3 := by omega
      all_goals (rw [h]; omega)
    · next c4 =>
      rw [← q]; unfold lower
      obtain h | h | h | h : i = 4 ∨ i = 5 ∨ i = 6 ∨ i = 7 := by omega
      all_goals (rw [h]; omega)
  · rw [ite_eq_right c, ite_eq_right (by omega)]
/-- A store to a slot. -/
theorem MRel.sst (h : MRel W L P mem m rt sl) (X : Fixed W L P rd wr) {k : Nat} (hk : k < L.slots) {a : Addr} (e : a.toNat = P - L.low + 8 * k) (u : BitVec 64) :
    InRegions wr a 8 ∧ MRel W L P (mem.write a 8 u) m rt (fun j => if j = k then u.toNat else sl j) := by
  obtain ⟨⟨l1, l2, l3, l4, -, -⟩, ⟨t1, t2, t3⟩, top, low, x1, x2, x3, x5, x4, x6, -, -, -, -, -, -, -, u1, u2⟩ := X
  have ea : a = BitVec.ofNat 64 (P - L.low + 8 * k) := by bv_omega
  refine ⟨⟨_, x6 (by omega), by simp only [Region.Contains]; bv_omega⟩, fun x hx hx' hx2 => ?_, h.arg, ?_, fun j hj => ?_, fun j hj => ?_⟩
  · simp only [Mem.write]; rw [ite_eq_right (by bv_omega)]; exact h.byte x hx hx' hx2
  · rw [← h.rt, read_other (by omega) (by omega) (by omega)]
  · split
    · next c => subst c; rw [← ea]; exact congrArg _ (read_write ..)
    · rw [← h.slot j hj, read_other (by omega) (by omega) (by omega)]
  · rw [ite_eq_right (by omega), ← h.up j hj, read_other (by omega) (by omega) (by omega)]
/-- A load of an argument that is a slot. -/
theorem MRel.uld (h : MRel W L P mem m rt sl) (X : Fixed W L P rd wr) {k : Nat} (hk : k < L.ups) {a : Addr} (e : a.toNat = P + L.upa + 8 * k) :
    InRegions (rd ++ wr) a 8 ∧ (mem.read a 8).toNat = sl (L.slots + k) := by
  obtain ⟨⟨l1, l2, l3, l4, -, -⟩, ⟨t1, t2, t3⟩, top, low, x1, x2, x3, x5, x4, x6, -, -, -, -, -, -, -, u1, u2⟩ := X
  have ea : a = BitVec.ofNat 64 (P + L.upa + 8 * k) := by bv_omega
  exact ⟨⟨_, List.mem_append_right _ (u1 (by omega)), by simp only [Region.Contains]; bv_omega⟩, by rw [ea]; exact h.up k hk⟩
/-- A store to one. -/
theorem MRel.ust (h : MRel W L P mem m rt sl) (X : Fixed W L P rd wr) {k : Nat} (hk : k < L.ups) {a : Addr} (e : a.toNat = P + L.upa + 8 * k) (u : BitVec 64) :
    InRegions wr a 8 ∧ MRel W L P (mem.write a 8 u) m rt (fun j => if j = L.slots + k then u.toNat else sl j) := by
  obtain ⟨⟨l1, l2, l3, l4, -, -⟩, ⟨t1, t2, t3⟩, top, low, x1, x2, x3, x5, x4, x6, -, -, -, -, -, -, -, u1, u2⟩ := X
  have ea : a = BitVec.ofNat 64 (P + L.upa + 8 * k) := by bv_omega
  refine ⟨⟨_, u1 (by omega), by simp only [Region.Contains]; bv_omega⟩, fun x hx hx' hx2 => ?_, h.arg, ?_, fun j hj => ?_, fun j hj => ?_⟩
  · simp only [Mem.write]; rw [ite_eq_right (by bv_omega)]; exact h.byte x hx hx' hx2
  · rw [← h.rt, read_other (by omega) (by omega) (by omega)]
  · rw [ite_eq_right (by omega), ← h.slot j hj, read_other (by omega) (by omega) (by omega)]
  · split
    · next c => obtain rfl : j = k := by omega
                rw [← ea]; exact congrArg _ (read_write ..)
    · rw [← h.up j hj, read_other (by omega) (by omega) (by omega)]
/-- Both kinds of slots. -/
theorem MRel.ld8 (h : MRel W L P mem m rt sl) (X : Fixed W L P rd wr) (hp : L.sp ≤ P) {k : Nat} (hk : k < L.slots + L.ups) {a : Addr} (e : a.toNat = P - L.sp + L.at k) :
    InRegions (rd ++ wr) a 8 ∧ (mem.read a 8).toNat = sl k := by
  have l := X.lay.slots
  unfold Lay.at at e; split at e
  · next c => have lo : L.low = L.sp - L.base := ite_eq_right (by omega)
              exact h.sld X c (by omega)
  · next c => obtain ⟨j, rfl⟩ : ∃ j, k = L.slots + j := ⟨k - L.slots, by omega⟩
              exact h.uld X (by omega) (by omega)
theorem MRel.st8 (h : MRel W L P mem m rt sl) (X : Fixed W L P rd wr) (hp : L.sp ≤ P) {k : Nat} (hk : k < L.slots + L.ups) {a : Addr} (e : a.toNat = P - L.sp + L.at k) (u : BitVec 64) :
    InRegions wr a 8 ∧ MRel W L P (mem.write a 8 u) m rt (fun j => if j = k then u.toNat else sl j) := by
  have l := X.lay.slots
  unfold Lay.at at e; split at e
  · next c => have lo : L.low = L.sp - L.base := ite_eq_right (by omega)
              exact h.sst X c (by omega) u
  · next c => obtain ⟨j, rfl⟩ : ∃ j, k = L.slots + j := ⟨k - L.slots, by omega⟩
              exact h.ust X (by omega) (by omega) u
/-- A slot is not far above the stack pointer. -/
theorem Fixed.at_le (X : Fixed W L P rd wr) {k : Nat} (hk : k < L.slots + L.ups) : L.at k ≤ 4500 := by
  have l := X.lay; have := l.slots; have := l.sp; have := l.args; have := X.upa
  unfold Lay.at; split
  · next c => have lo : L.low = L.sp - L.base := ite_eq_right (by omega)
              omega
  · omega
theorem MRel.slots (h : MRel W L P mem m rt sl) {sl' : Nat → Nat} (e : ∀ k, k < L.slots + L.ups → sl k = sl' k) : MRel W L P mem m rt sl' :=
  ⟨h.byte, h.arg, h.rt, fun k hk => (h.slot k hk).trans (e k (by omega)), fun k hk => (h.up k hk).trans (e _ (by omega))⟩

/-! ### Arguments -/
/-- `n` bytes of memory from `a`. -/
def bytes (m : Mem) (a : Addr) (n : Nat) : List Byte := (List.range n).map fun i => m (a + BitVec.ofNat 64 i)
theorem bytes_getD {m : Mem} {a : Addr} {n i : Nat} (h : i < n) : (bytes m a n).getD i 0 = m (a + BitVec.ofNat 64 i) := by
  simp [bytes, List.getD_eq_getElem?_getD, h]
theorem bytes_length {m : Mem} {a : Addr} {n : Nat} : (bytes m a n).length = n := by simp [bytes]
/-- The memory of the proof's machine. -/
def flat (mem : Mem) (n : Nat) : Byte := mem (BitVec.ofNat 64 n)
theorem flat_arg {A : Addr} {n k : Nat} {w : BitVec 64} (e : mem.readW A 64 = w) (hA : A = BitVec.ofNat 64 n) (hw : w.toNat = k) :
    le (flat mem) n 8 = k := by
  subst hA
  rw [← hw, ← e, Mem.readW, BitVec.setWidth_eq]
  exact (read_le _ _ _ _ _ fun j _ => by simp only [flat, BitVec.ofNat_add]).symm
end Minlz.Asm
