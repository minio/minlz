import Minlz.Decode.Whole
import VerifiedGarbage.TCB.Mem
/-! What the links to Verified Garbage's two machines share: the rules for jumps, which are trusted, and facts about its memory
and about `Minlz.Decode.Machine`. -/
namespace Minlz.Decode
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

/-! ### A run of the proof's machine is one of theirs -/
def Ln.tr {J C Lab : Type} (tI : I → Option J) (tC : Cond → Option C) : Ln Lab → Option (Vn J C Lab)
  | .i x => (tI x).map .i | .jcc c l => (tC c).map (.jcc · l) | .jmp l => some (.jmp l) | .ret => some .ret

theorem Run.link {S J C Lab : Type} {step : J → S → Option S} {cond : C → S → Option Bool} {tI : I → Option J} {tC : Cond → Option C}
    {W : World} {Q : St → Prop} {R : S → St → Prop}
    (hi : ∀ {v s i j}, R v s → ok W s i → tI i = some j → ∃ v', step j v = some v' ∧ R v' (next W s i))
    (hc : ∀ {v s k c b}, R v s → holds s k = some b → tC k = some c → cond c v = some b)
    {code : Lab → List (Ln Lab)} (all : ∀ l, ((code l).all fun x => (x.tr tI tC).isSome) = true) {c s} (r : Run code W Q c s) :
    ∀ {v}, R v s → (c.all fun x => (x.tr tI tC).isSome) = true →
      VRun step cond (fun l => (code l).filterMap (·.tr tI tC)) (fun v' => ∃ s', Q s' ∧ R v' s') (c.filterMap (·.tr tI tC)) v := by
  induction r with
  | ret q => intro v h _; exact .ret ⟨_, q, h⟩
  | @i s x c o _ ih =>
    intro v h a
    simp only [List.all_cons, Bool.and_eq_true] at a
    obtain ⟨a, b⟩ := a
    cases t : tI x with
    | none => simp [Ln.tr, t] at a
    | some j =>
      obtain ⟨v', e, h'⟩ := hi h o t
      rw [List.filterMap_cons_some (b := .i j) (by simp [Ln.tr, t])]
      exact .i e (ih h' b)
  | jmp _ ih => intro v h _; exact .jmp (ih h (all _))
  | @taken s k l c o _ ih =>
    intro v h a
    simp only [List.all_cons, Bool.and_eq_true] at a
    cases t : tC k with
    | none => simp [Ln.tr, t] at a
    | some j =>
      rw [List.filterMap_cons_some (b := .jcc j l) (by simp [Ln.tr, t])]
      exact .taken (hc h o t) (ih h (all _))
  | @not s k l c o _ ih =>
    intro v h a
    simp only [List.all_cons, Bool.and_eq_true] at a
    obtain ⟨a, b⟩ := a
    cases t : tC k with
    | none => simp [Ln.tr, t] at a
    | some j =>
      rw [List.filterMap_cons_some (b := .jcc j l) (by simp [Ln.tr, t])]
      exact .not (hc h o t) (ih h b)

theorem VRun.mono {S J C Lab : Type} {step : J → S → Option S} {cond : C → S → Option Bool} {code : Lab → List (Vn J C Lab)}
    {P P' : S → Prop} (hp : ∀ t, P t → P' t) {c s} (h : VRun step cond code P c s) : VRun step cond code P' c s := by
  induction h with
  | ret h => exact .ret (hp _ h)
  | i o _ ih => exact .i o ih
  | jmp _ ih => exact .jmp ih
  | taken o _ ih => exact .taken o ih
  | not o _ ih => exact .not o ih

/-- If every line has a translation, none is lost. -/
theorem tr_length {J C Lab : Type} {tI : I → Option J} {tC : Cond → Option C} {c : List (Ln Lab)}
    (h : (c.all fun x => (x.tr tI tC).isSome) = true) : (c.filterMap (·.tr tI tC)).length = c.length := by
  induction c with
  | nil => rfl
  | cons x c ih =>
    simp only [List.all_cons, Bool.and_eq_true, Option.isSome_iff_exists] at h
    obtain ⟨⟨y, hy⟩, b⟩ := h
    rw [List.filterMap_cons_some hy, List.length_cons, List.length_cons, ih b]

/-! ### Registers and bytes -/
theorem get_set (s : St) (d r : R) (n : Nat) : (s.set d n).get r = if r = d then n else s.get r := by
  cases d <;> cases r <;> rfl
theorem getx_setx (s : St) (d r : X) (f) : (s.setx d f).getx r = if r = d then f else s.getx r := by
  cases d <;> cases r <;> rfl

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
  | zero => intros; rfl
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
theorem le_congr {m m' : Nat → Byte} {a w} (h : ∀ j, j < w → m (a + j) = m' (a + j)) : le m a w = le m' a w := by
  induction w generalizing a with
  | zero => rfl
  | succ w ih =>
    simp only [le]; rw [ih (a := a + 1) fun j hj => by rw [show a + 1 + j = a + (j + 1) by omega]; exact h _ (by omega)]
    have := h 0 (by omega); simp only [Nat.add_zero] at this; rw [this]
/-- A register whose low `k` bits are replaced. -/
theorem low_append {k : Nat} (w : Nat) (hk : k = 8 * w) (hw : k ≤ 64) (g : BitVec 64) (b : BitVec k) :
    (g.extractLsb' k (64 - k) ++ b).toNat = lower w g.toNat b.toNat := by
  subst hk
  have hb := b.isLt; have hg := g.isLt
  have : g.toNat / 2 ^ (8 * w) < 2 ^ (64 - 8 * w) := by
    rw [Nat.div_lt_iff_lt_mul (Nat.pow_pos (by decide)), ← Nat.pow_add, Nat.sub_add_cancel hw]; exact hg
  rw [BitVec.toNat_append, BitVec.extractLsb'_toNat, Nat.shiftRight_eq_div_pow, Nat.mod_eq_of_lt this, Nat.shiftLeft_eq, Nat.mul_comm,
    ← Nat.two_pow_add_eq_or_of_lt hb, lower, show 256 ^ w = 2 ^ (8 * w) by rw [Nat.pow_mul], Nat.mul_comm]

/-! ### Memory -/
/-- Go's argument at `off(FP)`, the same on both architectures. The result is at 48(FP). -/
def Arg.off : Arg → Nat | .dstBase => 0 | .dstLen => 8 | .srcBase => 24 | .srcLen => 32

/-- What does not change in a run. The arguments are at `P`, and `rd` and `wr` are the regions that may be read, and written. -/
structure Fixed (W : World) (P : Nat) (rd wr : List Region) : Prop where
  bufs : Bufs W
  top : P + 56 < 9223372036854775808
  src : ⟨BitVec.ofNat 64 W.slo, W.shi - W.slo⟩ ∈ rd
  args : ⟨BitVec.ofNat 64 P, 40⟩ ∈ rd
  dst : ⟨BitVec.ofNat 64 W.lo, W.hi - W.lo⟩ ∈ wr
  ret : ⟨BitVec.ofNat 64 (P + 48), 8⟩ ∈ wr
  adst : W.hi ≤ P ∨ P + 56 ≤ W.lo
  asrc : W.shi ≤ P ∨ P + 56 ≤ W.slo

/-- `m`, and the result `rt` apart from it, describe `mem`. -/
structure MRel (W : World) (P : Nat) (mem : Mem) (m : Nat → Byte) (rt : Nat) : Prop where
  bytes : ∀ a : Addr, ¬ (P + 48 ≤ a.toNat ∧ a.toNat < P + 56) → m a.toNat = mem a
  arg : ∀ a : Arg, le m (P + a.off) 8 = W.arg a
  rt : (mem.read (BitVec.ofNat 64 (P + 48)) 8).toNat = rt

variable {W : World} {P : Nat} {rd wr : List Region} {mem : Mem} {m : Nat → Byte} {rt : Nat}

/-- A load that the proof's machine allows. -/
theorem MRel.ld (h : MRel W P mem m rt) (X : Fixed W P rd wr) {a : Addr} {n w : Nat} (e : a.toNat = n) (o : Rd W n w) :
    InRegions (rd ++ wr) a w ∧ ∀ j, j < w → m (n + j) = mem (a + BitVec.ofNat 64 j) := by
  obtain ⟨⟨b1, b2, b3, b4, b5, b6, b7, b8⟩, top, x1, x2, x3, x4, a1, a2⟩ := X
  subst e
  refine ⟨?_, fun j hj => ?_⟩
  · rcases o with ⟨o1, o2⟩ | ⟨o1, o2⟩
    · exact ⟨_, List.mem_append_right _ x3, by simp only [Region.Contains]; bv_omega⟩
    · exact ⟨_, List.mem_append_left _ x1, by simp only [Region.Contains]; bv_omega⟩
  · have q : (a + BitVec.ofNat 64 j).toNat = a.toNat + j := by rcases o with ⟨o1, o2⟩ | ⟨o1, o2⟩ <;> bv_omega
    rw [← h.bytes _ (by rcases o with ⟨o1, o2⟩ | ⟨o1, o2⟩ <;> omega), q]
theorem MRel.le (h : MRel W P mem m rt) (X : Fixed W P rd wr) {a : Addr} {n w : Nat} (e : a.toNat = n) (o : Rd W n w) :
    (mem.read a w).toNat = le m n w := read_le _ _ _ _ _ (h.ld X e o).2

/-- A store that it allows. -/
theorem MRel.st (h : MRel W P mem m rt) (X : Fixed W P rd wr) {a : Addr} {n w : Nat} (e : a.toNat = n) (o : Wr W n w) :
    InRegions wr a w ∧ ∀ (u : BitVec (8 * w)) (f : Nat → Byte), (∀ j, j < w → f j = u.extractLsb' (8 * j) 8) →
      MRel W P (mem.write a w u) (put m n w f) rt := by
  obtain ⟨⟨b1, b2, b3, b4, b5, b6, b7, b8⟩, top, x1, x2, x3, x4, a1, a2⟩ := X
  obtain ⟨o1, o2⟩ := o
  subst e
  refine ⟨⟨_, x3, by simp only [Region.Contains]; bv_omega⟩, fun u f hf => ⟨fun x hx => ?_, fun g => ?_, ?_⟩⟩
  · simp only [put, Mem.write]
    by_cases c : a.toNat ≤ x.toNat ∧ x.toNat < a.toNat + w
    · have q : (x - a).toNat = x.toNat - a.toNat := by bv_omega
      rw [ite_eq_left c, ite_eq_left (by omega), q]; exact hf _ (by omega)
    · rw [ite_eq_right c, ite_eq_right (by bv_omega)]; exact h.bytes x hx
  · rw [← h.arg g]; refine le_congr fun j hj => ?_
    have : g.off ≤ 32 := by cases g <;> decide
    simp only [put]; rw [ite_eq_right (by omega)]
  · rw [← h.rt]
    refine congrArg _ (BitVec.eq_of_toNat_eq ?_)
    refine (read_le (fun n => mem.write a w u (BitVec.ofNat 64 n)) _ 8 _ (P + 48) fun j hj => ?_).trans
      ((le_congr fun j hj => ?_).trans (read_le (fun n => mem (BitVec.ofNat 64 n)) _ 8 _ (P + 48) fun j hj => ?_).symm)
    · simp only [BitVec.ofNat_add]
    · simp only [Mem.write]; rw [ite_eq_right (by bv_omega)]
    · simp only [BitVec.ofNat_add]

/-- A load of an argument. -/
theorem MRel.get (h : MRel W P mem m rt) (X : Fixed W P rd wr) (g : Arg) {a : Addr} (e : a.toNat = P + g.off) :
    InRegions (rd ++ wr) a 8 ∧ (mem.read a 8).toNat = W.arg g := by
  have ho : g.off ≤ 32 := by cases g <;> decide
  have top := X.top
  refine ⟨⟨_, List.mem_append_left _ X.args, by simp only [Region.Contains]; bv_omega⟩, ?_⟩
  rw [← h.arg g]
  refine read_le _ _ _ _ _ fun j hj => ?_
  have q : (a + BitVec.ofNat 64 j).toNat = P + g.off + j := by bv_omega
  rw [← h.bytes _ (by omega), q]

/-- The store of the result. -/
theorem MRel.ret (h : MRel W P mem m rt) (X : Fixed W P rd wr) {a : Addr} (e : a.toNat = P + 48) (u : BitVec 64) :
    InRegions wr a 8 ∧ MRel W P (mem.write a 8 u) m u.toNat := by
  have top := X.top
  have ea : a = BitVec.ofNat 64 (P + 48) := by bv_omega
  refine ⟨⟨_, X.ret, by simp only [Region.Contains]; bv_omega⟩, fun x hx => ?_, h.arg, ?_⟩
  · simp only [Mem.write]; rw [ite_eq_right (by bv_omega)]; exact h.bytes x hx
  · rw [← ea]; exact congrArg _ (read_write ..)

/-! ### What is proved of either architecture -/
/-- `n` bytes of memory from `a`. -/
def bytes (m : Mem) (a : Addr) (n : Nat) : List Byte := (List.range n).map fun i => m (a + BitVec.ofNat 64 i)
theorem bytes_getD {m : Mem} {a : Addr} {n i : Nat} (h : i < n) : (bytes m a n).getD i 0 = m (a + BitVec.ofNat 64 i) := by
  simp [bytes, List.getD_eq_getElem?_getD, h]
theorem bytes_length {m : Mem} {a : Addr} {n : Nat} : (bytes m a n).length = n := by simp [bytes]

/-- What `decodeBlockAsm(dst, src []byte) int` is given, at its first instruction after Go's prologue. Its arguments are at `P`.
It may read `src` and its arguments, may read and write `dst` and its result, and may touch nothing else, not even its frame. -/
structure Pre (mem : Mem) (rd wr : List Region) (P dst src : Addr) (dlen slen : Nat) : Prop where
  rd : rd = [⟨src, slen⟩, ⟨P, 40⟩]
  wr : wr = [⟨dst, dlen⟩, ⟨P + 48, 8⟩]
  a0 : mem.readW P 64 = dst
  a8 : mem.readW (P + 8) 64 = BitVec.ofNat 64 dlen
  a24 : mem.readW (P + 24) 64 = src
  a32 : mem.readW (P + 32) 64 = BitVec.ofNat 64 slen
  /-- User addresses, and none in the first 20 bytes. -/
  dlo : 20 ≤ dst.toNat
  slo : 20 ≤ src.toNat
  dhi : dst.toNat + dlen < 2 ^ 48
  shi : src.toNat + slen < 2 ^ 48
  phi : P.toNat + 56 < 2 ^ 63
  len : dlen < 2 ^ 32
  /-- `dst`, `src`, and the arguments with the result, are apart. -/
  apart : dst.toNat + dlen ≤ src.toNat ∨ src.toNat + slen ≤ dst.toNat
  apartD : dst.toNat + dlen ≤ P.toNat ∨ P.toNat + 56 ≤ dst.toNat
  apartS : src.toNat + slen ≤ P.toNat ∨ P.toNat + 56 ≤ src.toNat

/-- What holds when it returns. -/
structure Done (mem mem' : Mem) (P dst src : Addr) (dlen slen : Nat) : Prop where
  /-- The result is 0 and `dst` is what the block decodes to, or the result is 1. -/
  result : match Block.decode dlen (bytes mem src slen) with
    | some out => mem'.readW (P + 48) 64 = 0 ∧ bytes mem' dst dlen = out
    | none => mem'.readW (P + 48) 64 = 1
  /-- Nothing has changed but `dst` and the result. -/
  frame : ∀ x : Addr, ¬ (⟨dst, dlen⟩ : Region).Contains x 1 → ¬ (⟨P + 48, 8⟩ : Region).Contains x 1 → mem' x = mem x

theorem decode_length {size : Nat} {r out : Bytes} (h : Block.decode size r = some out) : out.length = size := by
  rw [← dec_decode, dec, Option.bind_eq_some_iff] at h
  obtain ⟨o, _, h⟩ := h
  split at h
  · next c => cases h; exact c
  · cases h

/-- The world of the proof's machine. -/
def world (dst src : Addr) (dlen slen : Nat) : World := ⟨dst.toNat, dst.toNat + dlen, src.toNat, src.toNat + slen⟩
/-- Its memory. -/
def flat (mem : Mem) (n : Nat) : Byte := mem (BitVec.ofNat 64 n)

theorem Pre.fixed {P dst src : Addr} {dlen slen : Nat} (p : Pre mem rd wr P dst src dlen slen) :
    Fixed (world dst src dlen slen) P.toNat rd wr := by
  obtain ⟨rfl, rfl, _, _, _, _, dlo, slo, dhi, shi, phi, len, a1, a2, a3⟩ := p
  refine ⟨⟨dlo, slo, by simp [world], by simp [world], dhi, shi, by simp only [world]; omega, a1⟩, phi, by simp [world], by simp, by simp [world],
    ?_, a2, a3⟩
  rw [show BitVec.ofNat 64 (P.toNat + 48) = P + 48 by bv_omega]; simp

theorem Pre.mrel {P dst src : Addr} {dlen slen : Nat} (p : Pre mem rd wr P dst src dlen slen) :
    MRel (world dst src dlen slen) P.toNat mem (flat mem) ((mem.read (BitVec.ofNat 64 (P.toNat + 48)) 8).toNat) := by
  obtain ⟨_, _, a0, a8, a24, a32, dlo, slo, dhi, shi, phi, len, _⟩ := p
  have key {A : Addr} {n k : Nat} {w : BitVec 64} (e : mem.readW A 64 = w) (hA : A = BitVec.ofNat 64 n) (hw : w.toNat = k) :
      le (flat mem) n 8 = k := by
    subst hA
    rw [← hw, ← e, Mem.readW, BitVec.setWidth_eq]
    exact (read_le _ _ _ _ _ fun j _ => by simp only [flat, BitVec.ofNat_add]).symm
  refine ⟨fun a _ => by simp [flat], fun g => ?_, rfl⟩
  cases g <;> simp only [Arg.off, World.arg, world]
  · exact key a0 (by bv_omega) rfl
  · exact key a8 (by bv_omega) (by rw [BitVec.toNat_ofNat]; omega)
  · exact key a24 (by bv_omega) rfl
  · exact key a32 (by bv_omega) (by rw [BitVec.toNat_ofNat]; omega)

/-- The proof's machine from the start. -/
theorem Pre.run {P dst src : Addr} {dlen slen : Nat} (p : Pre mem rd wr P dst src dlen slen) (a : Arch) (s : St) (hs : s.m = flat mem) :
    Run (code a) (world dst src dlen slen) (Post (world dst src dlen slen) (flat mem) (Block.decode dlen (bytes mem src slen))) (code a .entry) s := by
  have := decode_run a p.fixed.bufs (bytes mem src slen) (by simp [bytes_length, world]) (fun i hi => by
    rw [bytes_length] at hi; rw [bytes_getD hi]; simp [flat, world, BitVec.ofNat_add]) s hs
  rwa [show (world dst src dlen slen).size = dlen by simp [World.size, world]] at this

theorem Pre.done {P dst src : Addr} {dlen slen : Nat} (p : Pre mem rd wr P dst src dlen slen) {mem' : Mem} {t : St}
    (q : Post (world dst src dlen slen) (flat mem) (Block.decode dlen (bytes mem src slen)) t)
    (h : MRel (world dst src dlen slen) P.toNat mem' t.m t.rt) : Done mem mem' P dst src dlen slen := by
  obtain ⟨_, _, _, _, _, _, dlo, slo, dhi, shi, phi, len, _, a2, _⟩ := p
  obtain ⟨q1, q2⟩ := q
  have rt : (mem'.readW (P + 48) 64).toNat = t.rt := by
    rw [← h.rt, Mem.readW, BitVec.setWidth_eq, show P + 48 = BitVec.ofNat 64 (P.toNat + 48) by bv_omega]
  refine ⟨?_, fun x h1 h2 => ?_⟩
  · generalize e : Block.decode _ _ = o at q2 ⊢
    cases o with
    | none => exact BitVec.eq_of_toNat_eq (rt.trans q2)
    | some out =>
      have hl := decode_length e
      refine ⟨BitVec.eq_of_toNat_eq (rt.trans q2.1), ?_⟩
      apply List.ext_getElem (by rw [bytes_length, hl])
      intro i h1 h2
      have := q2.2 i h2
      have e : (dst + BitVec.ofNat 64 i).toNat = dst.toNat + i := by bv_omega
      simp only [bytes, List.getElem_map, List.getElem_range]
      rw [← h.bytes _ (by omega), e]
      simpa [world, List.getD_eq_getElem?_getD, h2] using this
  · simp only [Region.Contains] at h1 h2
    rw [← h.bytes x (by bv_omega), q1 _ (by simp only [world]; bv_omega)]
    simp [flat]
end Minlz.Decode
