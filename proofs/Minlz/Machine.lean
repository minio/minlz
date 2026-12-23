/-! A small machine that runs the amd64 and the arm64 code of the block functions. A means of proof only: the link of each
architecture proves that every step here is what Verified Garbage's model of its instruction does.

Every step is one instruction of either architecture, so an operation has the operands of both: amd64's `ADDQ` is an `add`
whose first two registers are the same. Registers have amd64's names and hold numbers below 2^64. `t1` and `t2` are arm64's
scratch registers, and `f0` to `f4` are amd64's stack slots, which arm64 keeps in registers. Memory is bytes by address. Loads
are allowed from `dst`, `src` and an encoder's table, and stores to `dst` and the table; anything else has no step. The arguments and the result are apart from memory: the frame is in neither buffer. A flag is `none` where the
architectures leave it different, or where nothing reads it, and a branch on it has no step.

The layout follows the small machine of lz4's proofs (pierrec/lz4#353). -/
namespace Minlz.Asm

abbrev Byte := BitVec 8
notation "W32" => 4294967296
notation "W64" => 18446744073709551616

inductive Arch | amd64 | arm64

inductive R | ax | bx | cx | dx | si | di | r8 | r9 | r10 | r11 | r12 | r13 | r14 | r15 | bp | t1 | t2 | f0 | f1 | f2 | f3 | f4
  deriving DecidableEq
inductive X | x0 | x1 | x2 | x3 | x4 | x5
  deriving DecidableEq
/-- A register or an immediate. -/
inductive Src | r (r : R) | i (n : Nat)
/-- What an index is multiplied by. -/
inductive Sc | x1 | x2 | x4 | x8
/-- `(d-n)(b)(x*k)`: of `d`, what is added, and `n`, what is subtracted, at least one is 0. -/
structure Adr where
  b : R
  x : Option R
  (d n : Nat)
  k : Sc
/-- 32 or 64 bits. A 32-bit operation looks at the low half of its operands and clears the high half of its result. -/
inductive Sz | d | q
/-- `odd r` is arm64's `TBNZ` of bit 0, and `even r` its `TBZ`. The others are of flags, and `lt`, `ge`,
`gt` and `le` take numbers of 32 bits as signed. -/
inductive Cond | e | ne | b | ae | a | be | lt | ge | gt | le | odd (r : R) | even (r : R)
/-- The arguments that the code loads. -/
inductive Arg | dstBase | dstLen | srcBase | srcLen | tmp | s0 | r0

inductive I
  | mov (z : Sz) (d : R) (s : Src)
  /-- `d := 0`, by `XORQ d, d` or `XORL d, d`. -/
  | zero (z : Sz) (d : R)
  | lea (z : Sz) (d : R) (a : Adr)
  | add (z : Sz) (d n : R) (s : Src)
  /-- `subs` sets the flags, and `sub` leaves them undefined. -/
  | sub (d n : R) (s : Src) | subs (d n : R) (s : Src)
  /-- The same in 32 bits. -/
  | sub32 (d n : R) (s : Src) | subs32 (d n : R) (s : Src)
  /-- `d := n + m * 2^k` -/
  | adds (d n m : R) (k : Nat)
  /-- `d := n * m` and `d := n xor m`. -/
  | mul (d n m : R) | xor (d n m : R)
  /-- `d := n or m`, in 32 bits. -/
  | or (d n m : R)
  /-- `d := n * 2^k`, and the same in the low byte of `d`, whose other bytes stay. -/
  | shl (z : Sz) (d n : R) (k : Nat) | shlb (d : R) (k : Nat)
  /-- `d := n / 2^k`, of a number that is not negative. -/
  | sar (d n : R) (k : Nat)
  /-- The number of zero bits at the low end, of a number that is not 0, and at the high end; and the bits in reverse. -/
  | ctz (d n : R) | clz (d n : R) | rbit (d n : R)
  /-- `dec` keeps the carry. -/
  | inc (z : Sz) (d : R) | dec (z : Sz) (d : R)
  /-- `d := n / 2^k` -/
  | shr (z : Sz) (d n : R) (k : Nat)
  /-- `d := n % 2^k`. `lows` sets the zero flag, `low` leaves the flags undefined, and `ext` keeps them. The size makes no
  difference to the result, as `k` is below 32. -/
  | low (z : Sz) (d n : R) (k : Nat) | lows (z : Sz) (d n : R) (k : Nat) | ext (d n : R) (k : Nat)
  /-- `cmp a s` sets the flags of `a - s`, and `cmpb` those of the low bytes. `tst a` compares `a` with 0, and `tsts a b` the bits that `a` and `b`
  have in common. -/
  | cmp (z : Sz) (a : R) (s : Src) | cmpb (a b : R) | tst (z : Sz) (a : R) | tsts (a b : R)
  /-- The carry is bit 0 of `n`. -/
  | bt (n : R)
  /-- `d := n` if `c` holds, and `m` if not. -/
  | csel (c : Cond) (z : Sz) (d n m : R)
  /-- `w` bytes, little-endian, zero-extended. -/
  | ld (w : Nat) (d : R) (a : Adr)
  /-- `w` bytes into the low end of `d`, whose other bytes stay: from memory, and from a register. -/
  | ldlo (w : Nat) (d : R) (a : Adr) | bfi (w : Nat) (d n : R)
  | st (w : Nat) (a : Adr) (s : R) | sti (a : Adr) (n : Nat)
  /-- `cmp` of memory with the low `w` bytes of a register, and `d := d xor` 8 bytes of memory, which sets the zero flag. -/
  | cmpm (w : Nat) (r : R) (a : Adr) | xorm (d : R) (a : Adr)
  /-- 16 bytes. `stxa` needs an address that is a multiple of 16. -/
  | ldx (d : X) (a : Adr) | stx (a : Adr) (s : X) | stxa (a : Adr) (s : X)
  | arg (d : R) (a : Arg) | result (s : Src)

inductive Ln (Lab : Type) | i (i : I) | jcc (c : Cond) (l : Lab) | jmp (l : Lab) | ret

/-- What does not change: where `dst`, `src` and an encoder's table begin and end. -/
structure World where
  (lo hi slo shi : Nat)
  (tlo thi : Nat := 0)

/-- An encoder is called without a dictionary, so with `s0` = 0 and `r0` = 1. -/
@[reducible] def World.arg (W : World) : Arg → Nat
  | .dstBase => W.lo | .dstLen => W.hi - W.lo | .srcBase => W.slo | .srcLen => W.shi - W.slo
  | .tmp => W.tlo | .s0 => 0 | .r0 => 1

structure St where
  (ax bx cx dx si di r8 r9 r10 r11 r12 r13 r14 r15 bp t1 t2 f0 f1 f2 f3 f4 : Nat)
  /-- The bytes 0 to 15 of each vector register. -/
  (x0 x1 x2 x3 x4 x5 : Nat → Byte)
  (zf cf : Option Bool)
  /-- Whether the first operand of a compare in 32 bits was less, both taken as signed. -/
  lf : Option Bool
  m : Nat → Byte
  /-- The result's slot. -/
  rt : Nat

namespace St
@[reducible] def get (s : St) : R → Nat
  | .ax => s.ax | .bx => s.bx | .cx => s.cx | .dx => s.dx | .si => s.si | .di => s.di | .r8 => s.r8 | .r9 => s.r9
  | .r10 => s.r10 | .r11 => s.r11 | .r12 => s.r12 | .r13 => s.r13 | .r14 => s.r14 | .r15 => s.r15 | .bp => s.bp
  | .t1 => s.t1 | .t2 => s.t2 | .f0 => s.f0 | .f1 => s.f1 | .f2 => s.f2 | .f3 => s.f3 | .f4 => s.f4
@[reducible] def set (s : St) (r : R) (v : Nat) : St := match r with
  | .ax => { s with ax := v } | .bx => { s with bx := v } | .cx => { s with cx := v } | .dx => { s with dx := v }
  | .si => { s with si := v } | .di => { s with di := v } | .r8 => { s with r8 := v } | .r9 => { s with r9 := v }
  | .r10 => { s with r10 := v } | .r11 => { s with r11 := v } | .r12 => { s with r12 := v } | .r13 => { s with r13 := v }
  | .r14 => { s with r14 := v } | .r15 => { s with r15 := v } | .bp => { s with bp := v } | .t1 => { s with t1 := v }
  | .t2 => { s with t2 := v } | .f0 => { s with f0 := v } | .f1 => { s with f1 := v } | .f2 => { s with f2 := v }
  | .f3 => { s with f3 := v } | .f4 => { s with f4 := v }
@[reducible] def getx (s : St) : X → Nat → Byte
  | .x0 => s.x0 | .x1 => s.x1 | .x2 => s.x2 | .x3 => s.x3 | .x4 => s.x4 | .x5 => s.x5
@[reducible] def setx (s : St) (x : X) (v : Nat → Byte) : St := match x with
  | .x0 => { s with x0 := v } | .x1 => { s with x1 := v } | .x2 => { s with x2 := v } | .x3 => { s with x3 := v }
  | .x4 => { s with x4 := v } | .x5 => { s with x5 := v }
@[reducible] def src (s : St) : Src → Nat | .r r => s.get r | .i n => n
@[reducible] def fl (s : St) (z c : Option Bool) (l : Option Bool := none) : St := { s with zf := z, cf := c, lf := l }
@[reducible] def idx (s : St) : Option R → Nat | some r => s.get r | none => 0
@[reducible] def _root_.Minlz.Asm.Sc.mul : Sc → Nat → Nat | .x1, v => v | .x2, v => v * 2 | .x4, v => v * 4 | .x8, v => v * 8
/-- Effective address, modulo 2^64. -/
@[reducible] def ea (s : St) (a : Adr) : Nat := ((((s.get a.b + a.k.mul (s.idx a.x) + a.d : Nat) : Int) - (a.n : Nat)) % W64).toNat
end St

/-- An operand, and a result. -/
@[reducible] def Sz.opd : Sz → Nat → Nat | .d, v => v % W32 | .q, v => v
@[reducible] def Sz.res : Sz → Nat → Nat | .d, v => v % W32 | .q, v => v % W64

/-- Whether `a` is less than `b`, both signed numbers of 32 bits. No code here asks this of 64. -/
@[reducible] def Sz.slt : Sz → Nat → Nat → Option Bool
  | .d, a, b => some (decide ((a + 2147483648) % W32 < (b + 2147483648) % W32)) | .q, _, _ => none

/-- The little-endian number in `w` bytes at `a`. -/
def le (m : Nat → Byte) (a : Nat) : Nat → Nat
  | 0 => 0
  | w + 1 => (m a).toNat + 256 * le m (a + 1) w
def byteOf (v j : Nat) : Byte := BitVec.ofNat 8 (v / 256 ^ j)
/-- Memory after storing bytes `0 … w-1` of `v` at `a`. -/
@[irreducible] def put (m : Nat → Byte) (a w : Nat) (v : Nat → Byte) : Nat → Byte :=
  fun i => if a ≤ i ∧ i < a + w then v (i - a) else m i
/-- `v` in the low `w` bytes of `d`. -/
@[irreducible] def lower (w d v : Nat) : Nat := d / 256 ^ w * 256 ^ w + v

/-- The zero bits at the low end of the lowest `k` bits of `v`, and the lowest `k` bits in reverse. -/
def tz : Nat → Nat → Nat
  | 0, _ => 0
  | k + 1, v => if v % 2 = 1 then 0 else 1 + tz k (v / 2)
def rev : Nat → Nat → Nat
  | 0, _ => 0
  | k + 1, v => v % 2 * 2 ^ k + rev k (v / 2)
/-- `v`, which Lean's kernel cannot look into: what is inside grows to 2^64 terms when it is unfolded. -/
noncomputable def shut (v : Nat) : Nat := Classical.choose (show ∃ x, x = v from ⟨v, rfl⟩)
theorem shut_eq (v : Nat) : shut v = v := Classical.choose_spec (show ∃ x, x = v from ⟨v, rfl⟩)
/-- In 64 bits. -/
@[irreducible] noncomputable def ctz (v : Nat) : Nat := shut (tz 64 v)
@[irreducible] noncomputable def rbit (v : Nat) : Nat := shut (rev 64 v)
@[irreducible] noncomputable def clz (v : Nat) : Nat := shut (tz 64 (rev 64 v))

/-- Whether a condition holds, if the flags say so. -/
@[reducible] def holds (s : St) : Cond → Option Bool
  | .e => s.zf | .ne => s.zf.map (!·) | .b => s.cf | .ae => s.cf.map (!·)
  | .be => s.cf.bind fun c => s.zf.map (c || ·) | .a => s.cf.bind fun c => s.zf.map fun z => !(c || z)
  | .lt => s.lf | .ge => s.lf.map (!·)
  | .le => s.lf.bind fun l => s.zf.map (l || ·) | .gt => s.lf.bind fun l => s.zf.map fun z => !(l || z)
  | .odd r => some (decide (s.get r % 2 = 1)) | .even r => some (!decide (s.get r % 2 = 1))

/-- What an instruction does where it is allowed. -/
@[reducible] noncomputable def next (W : World) (s : St) : I → St
  | .mov z d x => s.set d (z.opd (s.src x))
  | .zero _ d => (s.set d 0).fl none none
  | .lea z d a => s.set d (z.opd (s.ea a))
  | .add z d n x => (s.set d (z.res (s.get n + s.src x))).fl none none
  | .sub d n x => (s.set d ((((s.get n : Int) - s.src x) % W64).toNat)).fl none none
  | .subs d n x => (s.set d ((((s.get n : Int) - s.src x) % W64).toNat)).fl
      (some (decide (s.get n = s.src x))) (some (decide (s.get n < s.src x)))
  | .sub32 d n x => (s.set d ((((s.get n : Int) - s.src x) % W32).toNat)).fl none none
  | .subs32 d n x => (s.set d ((((s.get n : Int) - s.src x) % W32).toNat)).fl
      (some (decide (s.get n % W32 = s.src x % W32))) (some (decide (s.get n % W32 < s.src x % W32)))
  | .adds d n m k => (s.set d ((s.get n + s.get m * 2 ^ k) % W64)).fl none none
  | .mul d n m => (s.set d (s.get n * s.get m % W64)).fl none none
  | .xor d n m => (s.set d (s.get n ^^^ s.get m)).fl none none
  | .or d n m => (s.set d ((s.get n ||| s.get m) % W32)).fl none none
  | .shl z d n k => (s.set d (z.res (s.get n * 2 ^ k))).fl none none
  | .shlb d k => (s.set d (lower 1 (s.get d) (s.get d * 2 ^ k % 256))).fl none none
  | .sar d n k => (s.set d (s.get n / 2 ^ k)).fl none none
  | .ctz d n => (s.set d (ctz (s.get n))).fl none none
  | .clz d n => s.set d (clz (s.get n))
  | .rbit d n => s.set d (rbit (s.get n))
  | .inc z d => (s.set d (z.res (s.get d + 1))).fl none none
  | .dec .q d => (s.set d ((((s.get d : Int) - 1) % W64).toNat)).fl (some (decide (s.get d = 1))) s.cf
  | .dec .d d => (s.set d ((((s.get d : Int) - 1) % W32).toNat)).fl (some (decide (s.get d % W32 = 1))) s.cf
  | .shr z d n k => (s.set d (z.opd (s.get n) / 2 ^ k)).fl none none
  | .low _ d n k => (s.set d (s.get n % 2 ^ k)).fl none none
  | .lows _ d n k => (s.set d (s.get n % 2 ^ k)).fl (some (decide (s.get n % 2 ^ k = 0))) none
  | .ext d n k => s.set d (s.get n % 2 ^ k)
  | .cmp z a x => s.fl (some (decide (z.opd (s.get a) = z.opd (s.src x)))) (some (decide (z.opd (s.get a) < z.opd (s.src x)))) (z.slt (s.get a) (s.src x))
  | .cmpb a b => s.fl (some (decide (s.get a % 256 = s.get b % 256))) (some (decide (s.get a % 256 < s.get b % 256)))
  | .tst z a => s.fl (some (decide (z.opd (s.get a) = 0))) none
  | .tsts a b => s.fl (some (decide (s.get a &&& s.get b = 0))) none
  | .bt n => s.fl none (some (decide (s.get n % 2 = 1)))
  | .csel c z d n m => s.set d (z.opd (if holds s c = some true then s.get n else s.get m))
  | .ld w d a => s.set d (le s.m (s.ea a) w)
  | .ldlo w d a => s.set d (lower w (s.get d) (le s.m (s.ea a) w))
  | .bfi w d n => s.set d (lower w (s.get d) (s.get n % 256 ^ w))
  | .st w a r => { s with m := put s.m (s.ea a) w (byteOf (s.get r)) }
  | .sti a n => { s with m := put s.m (s.ea a) 1 (byteOf n) }
  | .cmpm w r a => s.fl (some (decide (s.get r % 256 ^ w = le s.m (s.ea a) w))) (some (decide (le s.m (s.ea a) w < s.get r % 256 ^ w)))
  | .xorm d a => (s.set d (s.get d ^^^ le s.m (s.ea a) 8)).fl (some (decide (s.get d = le s.m (s.ea a) 8))) none
  | .ldx x a => s.setx x fun j => s.m (s.ea a + j)
  | .stx a x | .stxa a x => { s with m := put s.m (s.ea a) 16 (s.getx x) }
  | .arg d a => s.set d (W.arg a)
  | .result x => { s with rt := s.src x }

/-- `w` bytes at `a` are inside `dst`, or inside the table. -/
@[reducible] def Wr (W : World) (a w : Nat) : Prop := (W.lo ≤ a ∧ a + w ≤ W.hi) ∨ (W.tlo ≤ a ∧ a + w ≤ W.thi ∧ a < W.thi)
/-- They are there, or inside `src`. -/
@[reducible] def Rd (W : World) (a w : Nat) : Prop := Wr W a w ∨ (W.slo ≤ a ∧ a + w ≤ W.shi)
@[reducible] def ok (W : World) (s : St) : I → Prop
  | .ld w _ a | .ldlo w _ a => Rd W (s.ea a) w
  | .ldx _ a => Rd W (s.ea a) 16
  | .st w a _ => Wr W (s.ea a) w
  | .sti a _ => Wr W (s.ea a) 1
  | .cmpm w _ a => Rd W (s.ea a) w
  | .xorm _ a => Rd W (s.ea a) 8
  | .sar _ n _ => s.get n < 9223372036854775808
  | .ctz _ n => s.get n ≠ 0
  | .stx a _ => Wr W (s.ea a) 16
  | .stxa a _ => Wr W (s.ea a) 16 ∧ s.ea a % 16 = 0
  | .csel c _ _ _ _ => holds s c ≠ none
  | _ => True

/-- Run from here, the code reaches `RET`, never having done what is not allowed, in a state for which `Q` holds. That
includes that it stops. -/
inductive Run {Lab : Type} (code : Lab → List (Ln Lab)) (W : World) (Q : St → Prop) : List (Ln Lab) → St → Prop
  | ret {s c} : Q s → Run code W Q (.ret :: c) s
  | i {s i c} : ok W s i → Run code W Q c (next W s i) → Run code W Q (.i i :: c) s
  | jmp {s l c} : Run code W Q (code l) s → Run code W Q (.jmp l :: c) s
  | taken {s k l c} : holds s k = some true → Run code W Q (code l) s → Run code W Q (.jcc k l :: c) s
  | not {s k l c} : holds s k = some false → Run code W Q c s → Run code W Q (.jcc k l :: c) s

end Minlz.Asm
