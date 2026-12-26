import Minlz.Avx512
/-! A small machine that runs the amd64 and the arm64 code of the block functions. A means of proof only: the link of each
architecture proves that every step here is what Verified Garbage's model of its instruction does.

Every step is one instruction of either architecture, so an operation has the operands of both: amd64's `ADDQ` is an `add`
whose first two registers are the same. Registers have amd64's names and hold numbers below 2^64. `t1` and `t2` are only
arm64's, and `f0` to `f4` and `g` are stack slots where the architecture does not have them in registers. Memory is bytes by address. Loads
are allowed from `dst`, `src`, a table and what `World.ro` names, and stores to `dst`, the table and `World.xlo`; anything else has no step. The
arguments and the result are apart from memory: the frame is in no buffer. A flag is `none` where the
architectures leave it different, or where nothing reads it, and a branch on it has no step.

The layout follows the small machine of lz4's proofs (pierrec/lz4#353). -/
namespace Minlz.Asm

abbrev Byte := BitVec 8
notation "W32" => 4294967296
notation "W64" => 18446744073709551616

inductive Arch | amd64 | arm64

inductive R | ax | bx | cx | dx | si | di | r8 | r9 | r10 | r11 | r12 | r13 | r14 | r15 | bp | t1 | t2 | f0 | f1 | f2 | f3 | f4
  | g (n : Fin 16)
  deriving DecidableEq
inductive X | x0 | x1 | x2 | x3 | x4 | x5 | v (n : Fin 26)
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
/-- `odd r` is arm64's `TBNZ` of bit 0, `even r` its `TBZ`, `z r` its `CBZ`, and `nz r` its `CBNZ`. `bit true k r` is
`TBNZ` of bit `k`, and `bit false k r` its `TBZ`. The others are of flags, and `lt`, `ge`,
`gt` and `le` take numbers of 32 bits as signed. -/
inductive Cond | e | ne | b | ae | a | be | lt | ge | gt | le | odd (r : R) | even (r : R) | z (r : R) | nz (r : R)
  | bit (b : Bool) (k : Nat) (r : R)
/-- The arguments that the code loads. `p k` is argument `k` of a function whose arguments are of 8 bytes each. -/
inductive Arg | dstBase | dstLen | srcBase | srcLen | tmp | s0 | r0 | p (k : Nat)

/-- What makes a vector of two: byte by byte, 8 bytes at a time (`VPADDQ`, and `VPSADBW`, which adds up how far 8 bytes are apart), or
2 bytes at a time, to which `UADDW` adds the low 8 bytes of the second one, and `UADDW2` the high 8. `pack` takes the low 8 bytes of each, and
`join` the low 16. -/
inductive Vop | and | eor | sub | eq | minu | maxu | addq | sad | addwl | addwh | pack | join
  deriving DecidableEq, Repr

/-- What the loops with AVX-512 have besides, which only amd64 has. They have 32 vectors and 8 masks of their own, and arrays in the frame. A
number of bytes comes first. -/
inductive Z
  /-- `d := f d a b k` -/
  | reg (f : AMD64.Zf) (d a b : Fin 32) (k : Fin 8)
  /-- A mask of the bytes for which the compare holds, and whose bit of `k` is 1 if there is one; and `d := a / 2^n` of masks. -/
  | cmp (op : AMD64.Cmp) (d : Fin 8) (k : Option (Fin 8)) (a b : Fin 32) | kshr (d a : Fin 8) (n : Nat)
  /-- A mask from the low 2 or 8 bytes of a register, and the way back; and the low 4 or 8 bytes of a vector. -/
  | kset (w : Nat) (d : Fin 8) (n : R) | kget (d : R) (a : Fin 8) | low (w : Nat) (d : R) (a : Fin 32)
  /-- 4 or 8 bytes of a register in all places. -/
  | bcast (w : Nat) (d : Fin 32) (n : R)
  /-- How many bits are 1; and the low bits of `n`, at the places where `k` has a 1. -/
  | popcnt (d n : R) | pdep (d n k : R)
  /-- `w` bytes of memory, or of table `t`: with zeros above, and in all places. -/
  | ld (w : Nat) (d : Fin 32) (a : Adr) | ldg (w : Nat) (d : Fin 32) (t : Nat) | bcm (w : Nat) (d : Fin 32) (a : Adr) | bcg (w : Nat) (d : Fin 32) (t : Nat)
  /-- The bytes at the places where `k` has a 1; and as many bytes as it has, which go to those places. -/
  | ldk (d : Fin 32) (k : Fin 8) (a : Adr) | expand (d : Fin 32) (k : Fin 8) (a : Adr)
  /-- 32 bytes that `i` picks of 32 bytes of memory. -/
  | permbm (d i : Fin 32) (a : Adr)
  | st (w : Nat) (a : Adr) (s : Fin 32)
  /-- `w` bytes from the arrays, which `x * k + o` numbers, and 64 bytes to them. -/
  | lda (w : Nat) (d x : R) (k : Sc) (o : Nat) | sta (o : Nat) (s : Fin 32)
  /-- Clears the bytes from 16 up of the first 16 vectors. -/
  | vzero
  -- What the functions of Huffman blocks have besides:
  /-- Masks: `b` and not `a`, not `a`, the top bits of the bytes of `a`, and 8 bytes of memory. `ktst` says whether `a or b` is 0, and with the carry, whether it
  has no 0. -/
  | kandn (d a b : Fin 8) | kor (d a b : Fin 8) | kxor (d a b : Fin 8) | knot (d a : Fin 8) | b2m (d : Fin 8) (a : Fin 32) | kld (d : Fin 8) (a : Adr) | kst (a : Adr) (k : Fin 8) | ktst (a b : Fin 8)
  /-- `op` on vectors of `8 * w` bits, whose second source is memory; and `ternlog`, whose third is 4 bytes, `o` bytes after the start of table `t`, in all places. -/
  | binm (op : AMD64.Bin) (w : Nat) (d a : Fin 32) (m : Adr) | tern (w : Nat) (n : BitVec 8) (d a : Fin 32) (t o : Nat)
  /-- `ldg` and `bcg`, `o` bytes after the start of the table. -/
  | ldgo (w : Nat) (d : Fin 32) (t o : Nat) | bcgo (w : Nat) (d : Fin 32) (t o : Nat)
  /-- `ldk` of 16 bytes; a store of the bytes at the places where `k` has a 1; 8 bytes of memory, each in 8 bytes; and 64 bytes, from an address that is a
  multiple of 64. -/
  | ldkx (d : Fin 32) (k : Fin 8) (a : Adr) | stk (a : Adr) (k : Fin 8) (s : Fin 32) | zxq (d : Fin 32) (a : Adr) | ldal (d : Fin 32) (a : Adr)
  /-- `d := -d`, in 32 bits. -/
  | negl (d : R)
  -- What the loops for SIMD blocks with a phrase book have besides:
  /-- `op` of 64 bytes, and a compare, whose second source is `o` bytes after the start of table `t`. -/
  | bing (op : AMD64.Bin) (d a : Fin 32) (t o : Nat) | cmpg (op : AMD64.Cmp) (d : Fin 8) (k : Option (Fin 8)) (a : Fin 32) (t o : Nat)
  /-- `w` bytes of the arrays, from byte `o` on: to a register, from one, and from the low bytes of a vector; and `d := d -` 8 bytes of them. -/
  | lds (w : Nat) (d : R) (o : Nat) | sts (w o : Nat) (n : R) | stv (w o : Nat) (s : Fin 32) | subs (d : R) (o : Nat) | stx (w : Nat) (x : R) (k : Sc) (o : Nat) (n : R)
  /-- The number of the lowest bit that is 1, of which there has to be one. -/
  | bsf (d n : R)

/-- What the Huffman decoder has besides, which only arm64 has. Vectors are of 16 bytes. -/
inductive N
  /-- Bytes of the registers `t` in a row, picked by `i`. Where `i` is too large, the byte of `d` stays if `keep`, and is 0 if not. -/
  | tbl (keep : Bool) (d i : X) (t : List X)
  /-- How many bits are 1 in each of the low 8 bytes, and the sum of these bytes, in 2; with zeros above. -/
  | cnt (d n : X) | sum8 (d n : X)
  /-- `d := n * 2^k`, byte by byte, where the low `k` bits of `d` stay. -/
  | sli (d n : X) (k : Nat)
  /-- `w` bytes at a time, `d := n * 2^m`, or `n / 2^-m`, by the low byte of `m` as a signed number. -/
  | ushl (w : Nat) (d n m : X)
  /-- 255 where `n` and `m` have a bit in common, and 0 elsewhere; `d := n or m`; and `n` where a bit of `d` is 1, `m` where it is 0. -/
  | tst (d n m : X) | orr (d n m : X) | sel (d n m : X)
  /-- The bytes of `n` and then of `m` that have even numbers. -/
  | uzp (d n m : X)
  | mov (d n : X)
  /-- The low `w` bytes of a register in all places, 16 bytes that are in the code, and the low 4 bytes of a vector. -/
  | dup (w : Nat) (d : X) (n : R) | lit (d : X) (lo hi : Nat) | low (d : R) (n : X)
  /-- Loads and stores that then add to the base: registers in a row; one register, adding `k`; its low 8 bytes; and 2 bytes, in all places. -/
  | ldm (x : List X) (b : R) (k : Nat) | stm (x : List X) (b : R) (k : Nat) | ldr (d : X) (b k : R) | str (n : X) (b k : R)
  | ldd (d : X) (b : R) (k : Nat) | ldh (d : X) (b : R) (k : Nat) | st (w : Nat) (n b : R) (k : Nat)
  /-- `n` if `c` holds, and `m + 1` if not; and 0 if `c` holds, and `m` if not. -/
  | csinc (c : Cond) (d n m : R) | czero (c : Cond) (d m : R)
  /-- `d := a + n * m`, and `d := n - m * 2^k`, which sets the flags. `subsi` subtracts a number, and
  sets the flags of signed numbers too. -/
  | madd (d n m a : R) | subsl (d n m : R) (k : Nat) | subsi (d n : R) (k : Nat)
  /-- `d := n`, by adding 0, or by subtracting it if `sub`. -/
  | add0 (sub : Bool) (d n : R)
  /-- `d := n | m / 2^k`. -/
  | orsr (d n m : R) (k : Nat)
  -- What the functions that encode Huffman blocks have besides:
  /-- 255 where `n` is larger than `m`, and 0 elsewhere; the sums of neighbouring bytes, of `n` and then of `m`; and the sum of the low 8 bytes, in
  one, with zeros above. -/
  | gtu (d n m : X) | addp (d n m : X) | sumb (d n : X)
  /-- The 16 bytes from byte `k` on of `n` and then `m`; and the lowest byte of a vector. -/
  | extr (d n m : X) (k : Nat) | getb (d : R) (n : X)
  /-- Stores the low 8 bytes. -/
  | std (a : Adr) (n : X)

/-- What makes a vector of two in amd64's Huffman decoder with AVX2: byte by byte; in each half, the bytes of `x` that the low bits of `y` pick, and zeros
where the top bit of `y` is set; the low halves of products of 2 bytes each; and in each half the numbers of 2 bytes of `x` and then of `y`, as bytes.
The encoders have besides: `x - y`, or 0 if that is negative; the smaller and the larger; the sums of two products next to each other, in 2 bytes, of
bytes of `x` and signed bytes of `y`, where the largest number stands for what is too large; and in 4 bytes, of signed numbers of 2 bytes. -/
inductive Yf | and | or | xor | add | eq | shuf | mul | pack | subs | minu | maxu | mad1 | mad2
  deriving DecidableEq, Repr
/-- What that decoder has besides. Vectors are of `z` bytes, 16 or 32, with zeros above, and `binm` has the second one in memory. -/
inductive Y
  | bin (f : Yf) (z : Nat) (d a b : X) | binm (f : Yf) (z : Nat) (d a : X) (m : Adr)
  /-- 2 bytes at a time, `d := a * 2^k` if `left`, and `a / 2^k` if not. -/
  | shi (left : Bool) (z k : Nat) (d a : X)
  /-- Bytes of `b` where the top bit of `m` is set, and of `a` where not. -/
  | blend (z : Nat) (d m a b : X)
  /-- 8 bytes, with zeros above; a store of the low `w` bytes, 8 or 16; the low half of `a` below 16 bytes of memory; and 4 bytes in all places. -/
  | ldq (d : X) (a : Adr) | sto (w : Nat) (a : Adr) (n : X) | ins (d a : X) (m : Adr) | bcd (d : X) (a : Adr)
  /-- The low 8 bytes. -/
  | getq (d : R) (n : X)
  /-- In 32 bits: the bits of `n`, `k` places further down, where those that fall out come in at the top; how many bits are 1; `d := n % 2^m`, where
  `m` is taken modulo 256; and `d := d and k`. -/
  | ror (d n : R) (k : Nat) | popc (d n : R) | bzl (d n m : R) | andl (d : R) (k : Nat)
  /-- The carry is bit `k` of `n`; and `tst` of the bits that the low `w` bytes of `a` have in common with the number `k`. -/
  | bit (n : R) (k : Nat) | tst (w : Nat) (a : R) (k : Nat)
  /-- `d :=` 8 bytes of memory if `c` holds. They are read if not, too. -/
  | cmov (c : Cond) (d : R) (a : Adr)
  /-- `d := d - k`, which sets the flags of signed numbers too; `d := d + k`, `d := d or n`, `d := d and n` and `d := d / 2^k`, which set the zero flag; and `d := n * k`. -/
  | subs (d : R) (k : Nat) | addz (d : R) (k : Nat) | orz (d n : R) | andz (d n : R) | muli (d n : R) (k : Nat) | shr (d : R) (k : Nat)
  /-- What the encoders have besides. `d := a / 2^k`, 8 bytes at a time; the low 16 bytes, `k` places further down, with zeros above; 8 bytes at a time, those
  whose numbers are the digits of `k` to the base 4; 16 bytes of memory, as numbers of 2 bytes; and a store of the high half. -/
  | shq (z k : Nat) (d a : X) | shb (k : Nat) (d a : X) | perm (k : Nat) (d a : X) | wide (d : X) (m : Adr) | sth (a : Adr) (n : X)
  /-- The low 4 bytes; the top bits of the low 16 bytes; the second lowest byte; and in 32 bits, not `d`, and `d` xor `k`. -/
  | getd (d : R) (n : X) | mask (d : R) (n : X) | hi (d n : R) | notl (d : R) | xorl (d : R) (k : Nat)
  /-- An array in the frame: `d := d +` its 2 bytes at `x * k + o`, in the low 2 bytes of `d`, and a store of 32 bytes. -/
  | addw (d x : R) (k : Sc) (o : Nat) | sta (o : Nat) (n : X)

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
  /-- `saved` reads the result's slot again. -/
  | arg (d : R) (a : Arg) | result (s : Src) | saved (d : R)
  -- What the loops of SIMD blocks have besides:
  /-- `d := d` plus 8 bytes of memory. -/
  | addm (d : R) (a : Adr)
  /-- `d := -n` -/
  | neg (d n : R)
  /-- `d := n and m`, `d := n and not m`, `d := n xor k` and `d := n or m * 2^k`. -/
  | and (z : Sz) (d n m : R) | bic (d n m : R) | xori (d n : R) (k : Nat) | orl (d n m : R) (k : Nat)
  /-- `d := n / 2^m` and `d := n % 2^m`, where `m` is taken modulo 64, and modulo 256. -/
  | shrv (d n m : R) | bzhi (d n m : R)
  /-- `d := n / 2^l % 2^w` -/
  | bfx (d n : R) (l w : Nat)
  /-- `d := n + m / 2^k`; `addrs` sets the zero flag. `cmpr` compares `a` with `m / 2^k`. -/
  | addr (d n m : R) (k : Nat) | addrs (d n m : R) (k : Nat) | cmpr (a m : R) (k : Nat)
  /-- If the last compare was of numbers of which the first was not less, compare `a` with `b`. If it was less, it stays less. -/
  | ccmp (a b : R)
  /-- The address of table `k`. -/
  | glob (d : R) (k : Nat)
  /-- Stores the number `n` in 8 bytes. -/
  | stn (a : Adr) (n : Nat)
  /-- A load and a store that then add to the base: `w` bytes, and two registers of 16 bytes. -/
  | ldp (w : Nat) (d b : R) (k : Nat) | ld2p (x y : X) (b : R) (k : Nat) | st2p (x y : X) (b : R) (k : Nat)
  /-- The same load, of one register of 16 bytes. -/
  | ldxp (x : X) (b : R) (k : Nat)
  /-- Two registers of 16 bytes. -/
  | ld2 (x y : X) (a : Adr) | st2 (a : Adr) (x y : X)
  /-- 8 bytes, with zeros above: from a register, and from memory. `movrx` is the way back. -/
  | movxr (d : X) (n : R) | ldd (d : X) (a : Adr) | movrx (d : R) (n : X)
  /-- Bytes of `t`, picked by `i`: 8 of them, from 16; and 16, from the 32 of `t` and `u`. There are zeros where `i` is too large. -/
  | tbl8 (d t i : X) | tbl (d t u i : X)
  /-- Adds the bytes. -/
  | vadd (d n m : X)
  /-- 32 bytes; and 16 bytes, twice. -/
  | ldy (d : X) (a : Adr) | sty (a : Adr) (s : X) | bcast (d : X) (a : Adr)
  /-- In each half, bytes of the same half of `t`, picked by the low bits of `i`, and zeros where the top bit of `i` is set. -/
  | shuf (d t i : X)
  /-- Bytes of `b` where the top bit of `m` is set, and of `a` where not. -/
  | blend (d m a b : X)
  /-- Clears the bytes from 16 up of all registers. -/
  | vzero
  -- And what the encoders of SIMD blocks have:
  /-- `d := n or s`, and `d := n and k`. -/
  | orq (d n : R) (s : Src) | andi (d n : R) (k : Nat)
  /-- `d := n or k`, in 32 bits. -/
  | ori (d n : R) (k : Nat)
  /-- The place of the highest one bit of a number that is not 0. -/
  | bsr (d n : R)
  /-- `d := n * 2^m`, where `m` is taken modulo 64. -/
  | shlv (d n m : R)
  /-- 1 if `c` holds, and 0 if not: in the low byte of `d`, whose other bytes stay, and in all of it. -/
  | setb (c : Cond) (d : R) | cset (c : Cond) (d : R)
  /-- `d := d` less 8 bytes of memory, which sets the flags. `cmpmi` compares 8 bytes of memory with `n`. -/
  | subm (d : R) (a : Adr) | cmpmi (a : Adr) (n : Nat)
  -- And what the functions that count have:
  /-- In the low `z` bytes, with zeros above. -/
  | vop (o : Vop) (z : Nat) (d n m : X)
  /-- An operation of 32 bytes whose second operand is in table `t`, from byte `k` on. -/
  | vopg (f : Yf) (d n : X) (t k : Nat)
  /-- `d := n / 2^k` in each `w` bytes. -/
  | vsr (w k : Nat) (d n : X)
  /-- The byte `b` in all places; 4 bytes of a register, with zeros above; and the lowest byte in all places. -/
  | vimm (d : X) (b : Nat) | movd (d : X) (n : R) | dupb (d n : X)
  /-- The high 16 bytes of 32, and the low 16 with their halves the other way round, with zeros above. -/
  | high (d n : X) | swap (d n : X)
  /-- The top bits of 32 bytes. -/
  | mask (d : R) (n : X)
  /-- The sum of 16 bytes, in 2, or of 8 times 2 bytes, in 4. -/
  | addv (w : Nat) (d n : X)
  /-- `d :=` the `w` bytes with number `i`. -/
  | movl (w i : Nat) (d : R) (n : X)
  /-- Stores `w` bytes in the result area, `k` bytes after the end of the first result. -/
  | res (w k : Nat) (s : R)
  /-- `d := n - m / 2^k`; and the 8 bytes of `d` with number `i`, from a register, while the others stay. -/
  | subr (d n m : R) (k : Nat) | insd (i : Nat) (d : X) (n : R)
  /-- `tst` of the bits that `a` and the number `k` have in common; `cmp` of a register with 8 bytes of memory; and 16 bytes, with zeros above. -/
  | tsti (a : R) (k : Nat) | cmpr8 (a : R) (m : Adr) | ldz (d : X) (a : Adr)
  /-- Byte `k` of argument `a`, for arguments of one byte; and a result of one byte, the lowest one of the result's slot. -/
  | argb (d : R) (a k : Nat) | resb (r : R)
  | avx (o : Z) | neon (o : N) | avx2 (o : Y)

inductive Ln (Lab : Type) | i (i : I) | jcc (c : Cond) (l : Lab) | jmp (l : Lab) | ret

/-- What does not change: where `dst`, `src` and an encoder's table begin and end. -/
structure World where
  (lo hi slo shi : Nat)
  (tlo thi : Nat := 0)
  /-- One more buffer that may be written. -/
  (xlo xhi : Nat := 0)
  /-- Whether the `w` bytes at `a` are in one of the other buffers that may be read: `ro a w`. -/
  ro : Nat → Nat → Prop := fun _ _ => False
  /-- The arguments that are not a buffer of those, by their order, and where the tables are. -/
  args : Nat → Nat := fun _ => 0
  glob : Nat → Nat := fun _ => 0
  /-- How many numbers of 8 bytes the arrays in the frame have. -/
  arr : Nat := 0
  /-- Where an encoder of plain blocks starts in `src`, which is behind the content of a dictionary, and the offset for a repeat there. -/
  (s0 : Nat := 0)
  (r0 : Nat := 1)
  /-- What a loop keeps in its slots of the stack: in `g`, `f0` and `f1` of the state. -/
  keep : (Fin 16 → Nat) → Nat → Nat → Prop := fun _ _ _ => True
  /-- What a block may be decoded with, each a phrase book or none. No step of the machine depends on it: it is there for what the proofs of an encoder say. -/
  bks : List (Option (Nat → List Byte)) := [none]
  /-- What is known of the memory that is only read, such as the tables of a dictionary. This too is there only for the proofs. -/
  given : (Nat → Byte) → Prop := fun _ => True

/-- `w` bytes at `a` are inside the additional buffer. A definition of its own, so that proofs about code without one never look inside. -/
def World.More (W : World) (a w : Nat) : Prop := W.xlo ≤ a ∧ a + w ≤ W.xhi ∧ a < W.xhi

/-- What an argument is. -/
@[reducible] def World.arg (W : World) : Arg → Nat
  | .dstBase => W.lo | .dstLen => W.hi - W.lo | .srcBase => W.slo | .srcLen => W.shi - W.slo
  | .tmp => W.tlo | .s0 => W.s0 | .r0 => W.r0 | .p k => W.args k

/-- The vectors and masks of AVX-512, and the arrays in the frame, byte by byte. -/
structure Zs where
  z : Fin 32 → BitVec 512
  k : Fin 8 → BitVec 64
  a : Nat → Byte

structure St where
  (ax bx cx dx si di r8 r9 r10 r11 r12 r13 r14 r15 bp t1 t2 f0 f1 f2 f3 f4 : Nat)
  g : Fin 16 → Nat
  /-- The bytes of each vector register, of which there are 32, each of 16 bytes, or 32 where the code uses that many. -/
  (x0 x1 x2 x3 x4 x5 : Nat → Byte)
  v : Fin 26 → Nat → Byte
  (zf cf : Option Bool)
  /-- Whether the first operand of a compare was less, both taken as signed. -/
  lf : Option Bool
  m : Nat → Byte
  /-- The result's slot. -/
  rt : Nat
  zs : Zs

namespace St
@[reducible] def get (s : St) : R → Nat
  | .ax => s.ax | .bx => s.bx | .cx => s.cx | .dx => s.dx | .si => s.si | .di => s.di | .r8 => s.r8 | .r9 => s.r9
  | .r10 => s.r10 | .r11 => s.r11 | .r12 => s.r12 | .r13 => s.r13 | .r14 => s.r14 | .r15 => s.r15 | .bp => s.bp
  | .t1 => s.t1 | .t2 => s.t2 | .f0 => s.f0 | .f1 => s.f1 | .f2 => s.f2 | .f3 => s.f3 | .f4 => s.f4 | .g n => s.g n
@[reducible] def set (s : St) (r : R) (v : Nat) : St := match r with
  | .ax => { s with ax := v } | .bx => { s with bx := v } | .cx => { s with cx := v } | .dx => { s with dx := v }
  | .si => { s with si := v } | .di => { s with di := v } | .r8 => { s with r8 := v } | .r9 => { s with r9 := v }
  | .r10 => { s with r10 := v } | .r11 => { s with r11 := v } | .r12 => { s with r12 := v } | .r13 => { s with r13 := v }
  | .r14 => { s with r14 := v } | .r15 => { s with r15 := v } | .bp => { s with bp := v } | .t1 => { s with t1 := v }
  | .t2 => { s with t2 := v } | .f0 => { s with f0 := v } | .f1 => { s with f1 := v } | .f2 => { s with f2 := v }
  | .f3 => { s with f3 := v } | .f4 => { s with f4 := v } | .g n => { s with g := fun m => if m = n then v else s.g m }
@[reducible] def getx (s : St) : X → Nat → Byte
  | .x0 => s.x0 | .x1 => s.x1 | .x2 => s.x2 | .x3 => s.x3 | .x4 => s.x4 | .x5 => s.x5 | .v n => s.v n
@[reducible] def setx (s : St) (x : X) (v : Nat → Byte) : St := match x with
  | .x0 => { s with x0 := v } | .x1 => { s with x1 := v } | .x2 => { s with x2 := v } | .x3 => { s with x3 := v }
  | .x4 => { s with x4 := v } | .x5 => { s with x5 := v } | .v n => { s with v := fun m => if m = n then v else s.v m }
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

/-- Whether `a` is less than `b`, both signed. -/
@[reducible] def Sz.slt : Sz → Nat → Nat → Option Bool
  | .d, a, b => some (decide ((a + 2147483648) % W32 < (b + 2147483648) % W32))
  | .q, a, b => some (decide ((a + 9223372036854775808) % W64 < (b + 9223372036854775808) % W64))

/-- The little-endian number in `w` bytes at `a`. -/
def le (m : Nat → Byte) (a : Nat) : Nat → Nat
  | 0 => 0
  | w + 1 => (m a).toNat + 256 * le m (a + 1) w
theorem le_succ (m : Nat → Byte) (a w : Nat) : le m a (w + 1) = (m a).toNat + 256 * le m (a + 1) w := by simp only [le]
/-! From here on a load stays closed. To tell whether two numbers are the same, `omega` would unfold it, byte by byte, which takes seconds. -/
attribute [irreducible] le
def byteOf (v j : Nat) : Byte := BitVec.ofNat 8 (v / 256 ^ j)
/-- Memory after storing bytes `0 … w-1` of `v` at `a`. -/
@[irreducible] def put (m : Nat → Byte) (a w : Nat) (v : Nat → Byte) : Nat → Byte :=
  fun i => if a ≤ i ∧ i < a + w then v (i - a) else m i
/-- The same, of the bytes for which `k` holds. -/
@[irreducible] def putk (m : Nat → Byte) (a w : Nat) (k : Nat → Bool) (v : Nat → Byte) : Nat → Byte :=
  fun i => if a ≤ i ∧ i < a + w ∧ k (i - a) = true then v (i - a) else m i
/-- `h 0 + … + h (n - 1)` -/
def sum (h : Nat → Nat) : Nat → Nat
  | 0 => 0
  | n + 1 => sum h n + h n
/-- Lane `i` of `k` bytes, and the vector with the lanes `g`. -/
def lane (k : Nat) (x : Nat → Byte) (i : Nat) : Nat := le x (k * i) k
def lanes (k : Nat) (g : Nat → Nat) (j : Nat) : Byte := byteOf (g (j / k)) (j % k)
def Vop.op (x y : Nat → Byte) : Vop → Nat → Byte
  | .and => fun j => x j &&& y j | .eor => fun j => x j ^^^ y j | .sub => fun j => x j - y j | .eq => fun j => if x j = y j then 255 else 0
  | .minu => fun j => if (x j).toNat < (y j).toNat then x j else y j | .maxu => fun j => if (y j).toNat < (x j).toNat then x j else y j
  | .addq => lanes 8 fun i => lane 8 x i + lane 8 y i
  | .sad => lanes 8 fun i => sum (fun j => ((x (8 * i + j)).toNat - (y (8 * i + j)).toNat) + ((y (8 * i + j)).toNat - (x (8 * i + j)).toNat)) 8
  | .addwl => lanes 2 fun i => lane 2 x i + (y i).toNat | .addwh => lanes 2 fun i => lane 2 x i + (y (8 + i)).toNat
  | .pack => fun j => if j < 8 then x j else y (j - 8) | .join => fun j => if j < 16 then x j else y (j - 16)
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
  | .odd r => some (decide (s.get r % 2 = 1)) | .even r => some (!decide (s.get r % 2 = 1)) | .z r => some (decide (s.get r = 0))
  | .nz r => some (!decide (s.get r = 0)) | .bit b k r => some (decide (s.get r / 2 ^ k % 2 = 1) == b)

/-- Memory as a vector: byte `i` is `f i` for the first `n`, and 0 above. -/
def vec (n : Nat) (f : Nat → Byte) : BitVec 512 := AMD64.els 8 (fun i => if i < n then f i else 0) 64
def Zs.setz (s : Zs) (d : Fin 32) (v : BitVec 512) : Zs := { s with z := fun r => if r = d then v else s.z r }
def Zs.setk (s : Zs) (d : Fin 8) (v : BitVec 64) : Zs := { s with k := fun r => if r = d then v else s.k r }
@[reducible] def St.setz (s : St) (d : Fin 32) (v : BitVec 512) : St := { s with zs := s.zs.setz d v }
@[reducible] def St.setk (s : St) (d : Fin 8) (v : BitVec 64) : St := { s with zs := s.zs.setk d v }
@[reducible] noncomputable def Z.next (W : World) (s : St) : Z → St
  | .reg f d a b k => s.setz d (f.op (s.zs.z d) (s.zs.z a) (s.zs.z b) (s.zs.k k))
  | .cmp op d k a b => s.setk d (AMD64.cmpb op (match k with | none => BitVec.allOnes 64 | some k => s.zs.k k) (s.zs.z a) (s.zs.z b))
  | .kshr d a n => s.setk d (s.zs.k a >>> n)
  | .kset w d n => s.setk d (BitVec.ofNat 64 (s.get n % 256 ^ w))
  | .kget d a => s.set d (s.zs.k a).toNat
  | .low w d a => s.set d ((s.zs.z a).toNat % 256 ^ w)
  | .bcast w d n => s.setz d (AMD64.all (8 * w) (BitVec.ofNat _ (s.get n)))
  | .popcnt d n => (s.set d (AMD64.ones (BitVec.ofNat 64 (s.get n)) 64)).fl none none
  | .pdep d n k => s.set d (AMD64.pdep (BitVec.ofNat 64 (s.get n)) (BitVec.ofNat 64 (s.get k))).toNat
  | .ld w d a => s.setz d (vec w fun i => s.m (s.ea a + i))
  | .ldg w d t => s.setz d (vec w fun i => s.m (W.glob t + i))
  | .bcm w d a => s.setz d (AMD64.all (8 * w) (BitVec.ofNat _ (le s.m (s.ea a) w)))
  | .bcg w d t => s.setz d (AMD64.all (8 * w) (BitVec.ofNat _ (le s.m (W.glob t) w)))
  | .ldk d k a => s.setz d (AMD64.els 8 (fun i => if (s.zs.k k).getLsbD i then s.m (s.ea a + i) else 0) 64)
  | .expand d k a => s.setz d (AMD64.els 8 (fun i => if (s.zs.k k).getLsbD i then s.m (s.ea a + AMD64.ones (s.zs.k k) i) else 0) 64)
  | .permbm d i a => s.setz d (AMD64.perm 8 32 (s.zs.z i) (vec 32 fun i => s.m (s.ea a + i)))
  | .st w a r => { s with m := put s.m (s.ea a) w (AMD64.el 8 (s.zs.z r)) }
  | .lda w d x k o => s.set d (le s.zs.a (k.mul (s.get x) + o) w)
  | .sta o r => { s with zs := { s.zs with a := put s.zs.a o 64 (AMD64.el 8 (s.zs.z r)) } }
  | .vzero => { s with zs := { s.zs with z := fun r => if r.val < 16 then (s.zs.z r).setWidth 128 |>.setWidth 512 else s.zs.z r } }
  | .kandn d a b => s.setk d (~~~ s.zs.k a &&& s.zs.k b)
  | .kor d a b => s.setk d (s.zs.k a ||| s.zs.k b)
  | .kxor d a b => s.setk d (s.zs.k a ^^^ s.zs.k b)
  | .knot d a => s.setk d (~~~ s.zs.k a)
  | .b2m d a => s.setk d (AMD64.tops (s.zs.z a))
  | .kld d a => s.setk d (BitVec.ofNat 64 (le s.m (s.ea a) 8))
  | .kst a k => { s with m := put s.m (s.ea a) 8 (byteOf (s.zs.k k).toNat) }
  | .ktst a b => s.fl (some (s.zs.k a ||| s.zs.k b == 0)) (some (s.zs.k a ||| s.zs.k b == BitVec.allOnes 64))
  | .binm op w d a m => s.setz d (AMD64.bin op (8 * w) (s.zs.z a) (vec w fun i => s.m (s.ea m + i)))
  | .tern w n d a t o => s.setz d (AMD64.low (8 * w) (AMD64.ternlog n (s.zs.z d) (s.zs.z a) (AMD64.all 32 (BitVec.ofNat _ (le s.m (W.glob t + o) 4)))))
  | .ldgo w d t o => s.setz d (vec w fun i => s.m (W.glob t + o + i))
  | .bcgo w d t o => s.setz d (AMD64.all (8 * w) (BitVec.ofNat _ (le s.m (W.glob t + o) w)))
  | .ldkx d k a => s.setz d (AMD64.els 8 (fun i => if (s.zs.k k).getLsbD i then s.m (s.ea a + i) else 0) 16)
  | .stk a k r => { s with m := putk s.m (s.ea a) 64 (s.zs.k k).getLsbD (AMD64.el 8 (s.zs.z r)) }
  | .zxq d a => s.setz d (AMD64.zx 64 (vec 8 fun i => s.m (s.ea a + i)))
  | .ldal d a => s.setz d (vec 64 fun i => s.m (s.ea a + i))
  | .negl d => (s.set d ((W32 - s.get d % W32) % W32)).fl none none
  | .bing op d a t o => s.setz d (AMD64.bin op 512 (s.zs.z a) (vec 64 fun i => s.m (W.glob t + o + i)))
  | .cmpg op d k a t o => s.setk d (AMD64.cmpb op (match k with | none => BitVec.allOnes 64 | some k => s.zs.k k) (s.zs.z a) (vec 64 fun i => s.m (W.glob t + o + i)))
  | .lds w d o => s.set d (le s.zs.a o w)
  | .sts w o n => { s with zs := { s.zs with a := put s.zs.a o w (byteOf (s.get n)) } }
  | .stx w x k o n => { s with zs := { s.zs with a := put s.zs.a (k.mul (s.get x) + o) w (byteOf (s.get n)) } }
  | .stv w o r => { s with zs := { s.zs with a := put s.zs.a o w (AMD64.el 8 (s.zs.z r)) } }
  | .subs d o => (s.set d (((s.get d : Int) - le s.zs.a o 8) % W64).toNat).fl none none
  | .bsf d n => (s.set d (ctz (s.get n))).fl none none

/-- How many of the low `n` bits are 1. -/
def pop : Nat → Nat → Nat
  | 0, _ => 0
  | n + 1, v => v % 2 + pop n (v / 2)
/-- `n * 2^m`, or `n / 2^-m`, in `w` bytes, where `m` is a signed byte. -/
def shs (w n m : Nat) : Nat := if m < 128 then n * 2 ^ m % 256 ^ w else n / 2 ^ (256 - m)
/-- The registers `x`, from memory at `a`. -/
@[reducible] def St.ldm (s : St) (m : Nat → Byte) : List X → Nat → St
  | [], _ => s
  | x :: l, a => St.ldm (s.setx x fun j => m (a + j)) m l (a + 16)
@[reducible] def N.next (s : St) : N → St
  | .tbl keep d i t => s.setx d fun j =>
      if h : (s.getx i j).toNat / 16 < t.length then s.getx t[(s.getx i j).toNat / 16] ((s.getx i j).toNat % 16) else if keep then s.getx d j else 0
  | .cnt d n => s.setx d fun j => if j < 8 then BitVec.ofNat 8 (pop 8 (s.getx n j).toNat) else 0
  | .sum8 d n => s.setx d fun j => if j < 2 then byteOf (sum (fun i => (s.getx n i).toNat) 8) j else 0
  | .sli d n k => s.setx d fun j => BitVec.ofNat 8 ((s.getx n j).toNat * 2 ^ k % 256 + (s.getx d j).toNat % 2 ^ k)
  | .ushl w d n m => s.setx d (lanes w fun i => shs w (lane w (s.getx n) i) (s.getx m (w * i)).toNat)
  | .tst d n m => s.setx d fun j => if s.getx n j &&& s.getx m j = 0 then 0 else 255
  | .orr d n m => s.setx d fun j => s.getx n j ||| s.getx m j
  | .sel d n m => s.setx d fun j => s.getx n j &&& s.getx d j ||| s.getx m j &&& ~~~s.getx d j
  | .uzp d n m => s.setx d fun j => if j < 8 then s.getx n (2 * j) else s.getx m (2 * (j - 8))
  | .mov d n => s.setx d (s.getx n)
  | .dup w d n => s.setx d fun j => byteOf (s.get n) (j % w)
  | .lit d lo hi => s.setx d fun j => if j < 8 then byteOf lo j else byteOf hi (j - 8)
  | .low d n => s.set d (le (s.getx n) 0 4)
  | .ldm x b k => (s.ldm s.m x (s.get b)).set b ((s.get b + k) % W64)
  | .stm x b k => { s with m := put s.m (s.get b) (16 * x.length) fun j => if h : j / 16 < x.length then s.getx x[j / 16] (j % 16) else 0 }.set b ((s.get b + k) % W64)
  | .ldr d b k => (s.setx d fun j => s.m (s.get b + j)).set b ((s.get b + s.get k) % W64)
  | .str n b k => { s with m := put s.m (s.get b) 16 (s.getx n) }.set b ((s.get b + s.get k) % W64)
  | .ldd d b k => (s.setx d fun j => if j < 8 then s.m (s.get b + j) else 0).set b ((s.get b + k) % W64)
  | .ldh d b k => (s.setx d fun j => s.m (s.get b + j % 2)).set b ((s.get b + k) % W64)
  | .st w n b k => { s with m := put s.m (s.get b) w (byteOf (s.get n)) }.set b ((s.get b + k) % W64)
  | .csinc c d n m => s.set d (if holds s c = some true then s.get n else (s.get m + 1) % W64)
  | .czero c d m => s.set d (if holds s c = some true then 0 else s.get m)
  | .madd d n m a => (s.set d ((s.get a + s.get n * s.get m) % W64)).fl none none
  | .subsl d n m k => (s.set d ((((s.get n : Int) - (s.get m * 2 ^ k % W64 : Nat)) % W64).toNat)).fl
      (some (decide (s.get n = s.get m * 2 ^ k % W64))) (some (decide (s.get n < s.get m * 2 ^ k % W64)))
  | .subsi d n k => (s.set d ((((s.get n : Int) - k) % W64).toNat)).fl (some (decide (s.get n = k))) (some (decide (s.get n < k))) (Sz.q.slt (s.get n) k)
  | .add0 _ d n => s.set d (s.get n)
  | .orsr d n m k => (s.set d (s.get n ||| s.get m / 2 ^ k)).fl none none
  | .gtu d n m => s.setx d fun j => if (s.getx m j).toNat < (s.getx n j).toNat then 255 else 0
  | .addp d n m => s.setx d fun j => if j < 8 then s.getx n (2 * j) + s.getx n (2 * j + 1) else s.getx m (2 * (j - 8)) + s.getx m (2 * (j - 8) + 1)
  | .sumb d n => s.setx d fun j => if j < 1 then byteOf (sum (fun i => (s.getx n i).toNat) 8) j else 0
  | .extr d n m k => s.setx d fun j => if j + k < 16 then s.getx n (j + k) else s.getx m (j + k - 16)
  | .getb d n => s.set d (s.getx n 0).toNat
  | .std a n => { s with m := put s.m (s.ea a) 8 (s.getx n) }

/-- A signed number of 2 bytes as a byte, where 0 and 255 stand for what is too small or too large. -/
def sat8 (v : Nat) : Byte := if v < 32768 then (if v < 256 then BitVec.ofNat 8 v else 255) else 0
/-- A signed number in `w` bits; and one of 2 bytes, where the smallest and the largest stand for what is too small or too large. -/
def sgn (w v : Nat) : Int := if v < 2 ^ (w - 1) then v else v - 2 ^ w
def sat16 (v : Int) : Nat := if v < -32768 then 32768 else if 32767 < v then 32767 else (v % 65536).toNat
def Yf.op (x y : Nat → Byte) : Yf → Nat → Byte
  | .and => fun j => x j &&& y j | .or => fun j => x j ||| y j | .xor => fun j => x j ^^^ y j | .add => fun j => x j + y j | .eq => fun j => if x j = y j then 255 else 0
  | .shuf => fun j => if (y j).toNat < 128 then x (j / 16 * 16 + (y j).toNat % 16) else 0
  | .mul => lanes 2 fun i => lane 2 x i * lane 2 y i
  | .pack => fun j => sat8 (lane 2 (if j % 16 < 8 then x else y) (j / 16 * 8 + j % 8))
  | .subs => fun j => BitVec.ofNat 8 ((x j).toNat - (y j).toNat)
  | .minu => fun j => if (x j).toNat < (y j).toNat then x j else y j | .maxu => fun j => if (y j).toNat < (x j).toNat then x j else y j
  | .mad1 => lanes 2 fun i => sat16 ((x (2 * i)).toNat * sgn 8 (y (2 * i)).toNat + (x (2 * i + 1)).toNat * sgn 8 (y (2 * i + 1)).toNat)
  | .mad2 => lanes 4 fun i => ((sgn 16 (lane 2 x (2 * i)) * sgn 16 (lane 2 y (2 * i)) + sgn 16 (lane 2 x (2 * i + 1)) * sgn 16 (lane 2 y (2 * i + 1))) % W32).toNat
/-- The steps that have to do with registers for numbers only, and the flags. The code with AVX-512 has these too. -/
def Y.plain : Y → Bool
  | .ror .. | .popc .. | .bzl .. | .andl .. | .bit .. | .tst .. | .cmov .. | .subs .. | .addz .. | .orz .. | .andz .. | .muli .. | .shr .. | .hi .. | .notl .. | .xorl .. => true
  | _ => false
@[reducible] def Y.next (s : St) : Y → St
  | .bin f z d a b => s.setx d fun j => if j < z then f.op (s.getx a) (s.getx b) j else 0
  | .binm f z d a m => s.setx d fun j => if j < z then f.op (s.getx a) (fun i => s.m (s.ea m + i)) j else 0
  | .shi left z k d a => s.setx d fun j => if j < z then lanes 2 (fun i => if left then lane 2 (s.getx a) i * 2 ^ k else lane 2 (s.getx a) i / 2 ^ k) j else 0
  | .blend z d m a b => s.setx d fun j => if j < z then (if (s.getx m j).toNat < 128 then s.getx a j else s.getx b j) else 0
  | .ldq d a => s.setx d fun j => if j < 8 then s.m (s.ea a + j) else 0
  | .sto w a n => { s with m := put s.m (s.ea a) w (s.getx n) }
  | .ins d a m => s.setx d fun j => if j < 16 then s.getx a j else s.m (s.ea m + (j - 16))
  | .bcd d a => s.setx d fun j => s.m (s.ea a + j % 4)
  | .getq d n => s.set d (le (s.getx n) 0 8)
  | .ror d n k => s.set d ((s.get n % W32 / 2 ^ k + s.get n * 2 ^ (32 - k)) % W32)
  | .popc d n => (s.set d (pop 32 (s.get n))).fl none none
  | .bzl d n m => (s.set d (s.get n % W32 % 2 ^ (s.get m % 256))).fl none none
  | .andl d k => (s.set d (s.get d &&& k)).fl none none
  | .bit n k => s.fl none (some (decide (s.get n / 2 ^ k % 2 = 1)))
  | .tst _ a k => s.fl (some (decide (s.get a &&& k = 0))) none
  | .cmov c d a => s.set d (if holds s c = some true then le s.m (s.ea a) 8 else s.get d)
  | .subs d k => (s.set d ((((s.get d : Int) - k) % W64).toNat)).fl (some (decide (s.get d = k))) (some (decide (s.get d < k))) (Sz.q.slt (s.get d) k)
  | .addz d k => (s.set d ((s.get d + k) % W64)).fl (some (decide ((s.get d + k) % W64 = 0))) none
  | .orz d n => (s.set d (s.get d ||| s.get n)).fl (some (decide (s.get d ||| s.get n = 0))) none
  | .andz d n => (s.set d (s.get d &&& s.get n)).fl (some (decide (s.get d &&& s.get n = 0))) none
  | .muli d n k => (s.set d (s.get n * k % W64)).fl none none
  | .shr d k => (s.set d (s.get d / 2 ^ k)).fl (some (decide (s.get d / 2 ^ k = 0))) none
  | .shq z k d a => s.setx d fun j => if j < z then lanes 8 (fun i => lane 8 (s.getx a) i / 2 ^ k) j else 0
  | .shb k d a => s.setx d fun j => if j + k < 16 then s.getx a (j + k) else 0
  | .perm k d a => s.setx d fun j => s.getx a (8 * (k / 4 ^ (j / 8) % 4) + j % 8)
  | .wide d m => s.setx d fun j => if j % 2 = 0 then s.m (s.ea m + j / 2) else 0
  | .sth a n => { s with m := put s.m (s.ea a) 16 fun j => s.getx n (16 + j) }
  | .getd d n => s.set d (le (s.getx n) 0 4)
  | .mask d n => s.set d (sum (fun i => (s.getx n i).toNat / 128 * 2 ^ i) 16)
  | .hi d n => s.set d (s.get n / 256 % 256)
  | .notl d => s.set d (W32 - 1 - s.get d % W32)
  | .xorl d k => (s.set d (s.get d % W32 ^^^ k)).fl none none
  | .addw d x k o => (s.set d (s.get d / 65536 * 65536 + (s.get d + le s.zs.a (k.mul (s.get x) + o) 2) % 65536)).fl none none
  | .sta o n => { s with zs := { s.zs with a := put s.zs.a o 32 (s.getx n) } }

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
  | .tst z a => s.fl (some (decide (z.opd (s.get a) = 0))) none (z.slt (s.get a) 0)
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
  | .saved d => s.set d s.rt
  | .addm d a => (s.set d ((s.get d + le s.m (s.ea a) 8) % W64)).fl none none
  | .neg d n => (s.set d ((((0 : Nat) : Int) - s.get n) % W64).toNat).fl none none
  | .and z d n m => (s.set d (z.opd (s.get n &&& s.get m))).fl none none
  | .bic d n m => (s.set d (s.get n &&& (18446744073709551615 ^^^ s.get m))).fl none none
  | .xori d n k => (s.set d (s.get n ^^^ k)).fl none none
  | .orl d n m k => (s.set d ((s.get n ||| s.get m * 2 ^ k) % W64)).fl none none
  | .shrv d n m => (s.set d (s.get n / 2 ^ (s.get m % 64))).fl none none
  | .bzhi d n m => (s.set d (s.get n % 2 ^ (s.get m % 256))).fl none none
  | .bfx d n l w => (s.set d (s.get n / 2 ^ l % 2 ^ w)).fl none none
  | .addr d n m k => (s.set d ((s.get n + s.get m / 2 ^ k) % W64)).fl none none
  | .addrs d n m k => (s.set d ((s.get n + s.get m / 2 ^ k) % W64)).fl (some (decide ((s.get n + s.get m / 2 ^ k) % W64 = 0))) none
  | .cmpr a m k => s.fl (some (decide (s.get a = s.get m / 2 ^ k))) (some (decide (s.get a < s.get m / 2 ^ k)))
  | .ccmp a b => s.fl none (some (if s.cf = some false then decide (s.get a < s.get b) else true))
  | .glob d k => s.set d (W.glob k)
  | .stn a n => { s with m := put s.m (s.ea a) 8 (byteOf n) }
  | .ldp w d b k => (s.set d (le s.m (s.get b) w)).set b ((s.get b + k) % W64)
  | .ldxp x b k => (s.setx x fun j => s.m (s.get b + j)).set b ((s.get b + k) % W64)
  | .ld2p x y b k => ((s.setx x fun j => s.m (s.get b + j)).setx y fun j => s.m (s.get b + 16 + j)).set b ((s.get b + k) % W64)
  | .st2p x y b k => { s with m := put s.m (s.get b) 32 fun j => if j < 16 then s.getx x j else s.getx y (j - 16) }.set b ((s.get b + k) % W64)
  | .ld2 x y a => (s.setx x fun j => s.m (s.ea a + j)).setx y fun j => s.m (s.ea a + 16 + j)
  | .st2 a x y => { s with m := put s.m (s.ea a) 32 fun j => if j < 16 then s.getx x j else s.getx y (j - 16) }
  | .movxr d n => s.setx d fun j => if j < 8 then byteOf (s.get n) j else 0
  | .ldd d a => s.setx d fun j => if j < 8 then s.m (s.ea a + j) else 0
  | .movrx d n => s.set d (le (s.getx n) 0 8)
  | .tbl8 d t i => s.setx d fun j => if j < 8 ∧ (s.getx i j).toNat < 16 then s.getx t (s.getx i j).toNat else 0
  | .tbl d t u i => s.setx d fun j =>
      if (s.getx i j).toNat < 16 then s.getx t (s.getx i j).toNat else if (s.getx i j).toNat < 32 then s.getx u ((s.getx i j).toNat - 16) else 0
  | .vadd d n m => s.setx d fun j => s.getx n j + s.getx m j
  | .ldy d a => s.setx d fun j => s.m (s.ea a + j)
  | .sty a x => { s with m := put s.m (s.ea a) 32 (s.getx x) }
  | .bcast d a => s.setx d fun j => s.m (s.ea a + j % 16)
  | .shuf d t i => s.setx d fun j => if (s.getx i j).toNat < 128 then s.getx t (j / 16 * 16 + (s.getx i j).toNat % 16) else 0
  | .blend d m a b => s.setx d fun j => if (s.getx m j).toNat < 128 then s.getx a j else s.getx b j
  | .vzero => { s with
      x0 := fun j => if j < 16 then s.x0 j else 0, x1 := fun j => if j < 16 then s.x1 j else 0, x2 := fun j => if j < 16 then s.x2 j else 0
      x3 := fun j => if j < 16 then s.x3 j else 0, x4 := fun j => if j < 16 then s.x4 j else 0, x5 := fun j => if j < 16 then s.x5 j else 0
      v := fun n j => if j < 16 then s.v n j else 0 }
  | .orq d n x => (s.set d (s.get n ||| s.src x)).fl none none
  | .andi d n k => (s.set d (s.get n &&& k)).fl none none
  | .ori d n k => (s.set d ((s.get n ||| k) % W32)).fl none none
  | .bsr d n => (s.set d (Nat.log2 (s.get n))).fl none none
  | .shlv d n m => (s.set d (s.get n * 2 ^ (s.get m % 64) % W64)).fl none none
  | .setb c d => s.set d (lower 1 (s.get d) (if holds s c = some true then 1 else 0))
  | .cset c d => s.set d (if holds s c = some true then 1 else 0)
  | .subm d a => (s.set d ((((s.get d : Int) - le s.m (s.ea a) 8) % W64).toNat)).fl
      (some (decide (s.get d = le s.m (s.ea a) 8))) (some (decide (s.get d < le s.m (s.ea a) 8)))
  | .cmpmi a n => s.fl (some (decide (le s.m (s.ea a) 8 = n))) (some (decide (le s.m (s.ea a) 8 < n)))
  | .vop o z d n m => s.setx d fun j => if j < z then o.op (s.getx n) (s.getx m) j else 0
  | .vopg f d n t k => s.setx d fun j => if j < 32 then f.op (s.getx n) (fun i => s.m (W.glob t + k + i)) j else 0
  | .vsr w k d n => s.setx d (lanes w fun i => lane w (s.getx n) i / 2 ^ k)
  | .vimm d b => s.setx d fun _ => BitVec.ofNat 8 b
  | .movd d n => s.setx d fun j => if j < 4 then byteOf (s.get n) j else 0
  | .dupb d n => s.setx d fun _ => s.getx n 0
  | .high d n => s.setx d fun j => if j < 16 then s.getx n (16 + j) else 0
  | .swap d n => s.setx d fun j => if j < 16 then s.getx n ((j + 8) % 16) else 0
  | .mask d n => s.set d (sum (fun i => (s.getx n i).toNat / 128 * 2 ^ i) 32)
  | .addv w d n => s.setx d fun j => if j < 2 * w then byteOf (sum (lane w (s.getx n)) (16 / w)) j else 0
  | .movl w i d n => s.set d (lane w (s.getx n) i)
  | .res w k r => { s with m := put s.m (W.xlo + k) w (byteOf (s.get r)) }
  | .subr d n m k => (s.set d ((((s.get n : Int) - (s.get m / 2 ^ k : Nat)) % W64).toNat)).fl none none
  | .insd i d n => s.setx d fun j => if j / 8 = i then byteOf (s.get n) (j % 8) else s.getx d j
  | .tsti a k => s.fl (some (decide (s.get a &&& k = 0))) none
  | .cmpr8 r a => s.fl (some (decide (s.get r = le s.m (s.ea a) 8))) (some (decide (s.get r < le s.m (s.ea a) 8))) (Sz.q.slt (s.get r) (le s.m (s.ea a) 8))
  | .ldz d a => s.setx d fun j => if j < 16 then s.m (s.ea a + j) else 0
  | .argb d a k => s.set d (W.args a / 256 ^ k % 256)
  | .resb r => { s with rt := lower 1 s.rt (s.get r % 256) }
  | .avx o => o.next W s
  | .neon o => o.next s
  | .avx2 o => o.next s

/-- `w` bytes at `a` are inside `dst`, or inside the table or the additional buffer. -/
@[reducible] def Wr (W : World) (a w : Nat) : Prop := (W.lo ≤ a ∧ a + w ≤ W.hi) ∨ (W.tlo ≤ a ∧ a + w ≤ W.thi ∧ a < W.thi) ∨ W.More a w
/-- They are there, or inside `src` or another buffer that may be read. -/
@[reducible] def Rd (W : World) (a w : Nat) : Prop := Wr W a w ∨ (W.slo ≤ a ∧ a + w ≤ W.shi) ∨ W.ro a w
@[reducible] def Z.ok (W : World) (s : St) : Z → Prop
  | .ld w _ a | .bcm w _ a => Rd W (s.ea a) w
  | .ldg w _ t | .bcg w _ t => Rd W (W.glob t) w
  | .ldk _ k a => ∀ i, i < 64 → (s.zs.k k).getLsbD i = true → Rd W (s.ea a + i) 1
  | .expand _ k a => ∀ i, i < AMD64.ones (s.zs.k k) 64 → Rd W (s.ea a + i) 1
  | .permbm _ _ a => Rd W (s.ea a) 32
  | .st w a _ => Wr W (s.ea a) w
  | .lda w _ x k o | .stx w x k o _ => k.mul (s.get x) + o + w ≤ 8 * W.arr
  | .sta o _ => o + 64 ≤ 8 * W.arr
  | .kld _ a | .zxq _ a => Rd W (s.ea a) 8
  | .kst a _ => Wr W (s.ea a) 8
  | .binm _ w _ _ m => Rd W (s.ea m) w
  | .tern _ _ _ _ t o => Rd W (W.glob t + o) 4
  | .ldgo w _ t o | .bcgo w _ t o => Rd W (W.glob t + o) w
  | .ldkx _ k a => ∀ i, i < 16 → (s.zs.k k).getLsbD i = true → Rd W (s.ea a + i) 1
  | .stk a k _ => ∀ i, i < 64 → (s.zs.k k).getLsbD i = true → Wr W (s.ea a + i) 1
  | .ldal _ a => Rd W (s.ea a) 64 ∧ s.ea a % 64 = 0
  | .bing _ _ _ t o | .cmpg _ _ _ _ t o => Rd W (W.glob t + o) 64
  | .lds w _ o | .sts w o _ | .stv w o _ => o + w ≤ 8 * W.arr
  | .subs _ o => o + 8 ≤ 8 * W.arr
  | .bsf _ n => s.get n ≠ 0
  | _ => True
@[reducible] def N.ok (W : World) (s : St) : N → Prop
  | .ldm x b _ => Rd W (s.get b) (16 * x.length)
  | .stm x b _ => Wr W (s.get b) (16 * x.length)
  | .ldr _ b _ => Rd W (s.get b) 16
  | .str _ b _ => Wr W (s.get b) 16
  | .ldd _ b _ => Rd W (s.get b) 8
  | .ldh _ b _ => Rd W (s.get b) 2
  | .st w _ b _ => Wr W (s.get b) w
  | .csinc c _ _ _ | .czero c _ _ => holds s c ≠ none
  | .std a _ => Wr W (s.ea a) 8
  | _ => True
@[reducible] def Y.ok (W : World) (s : St) : Y → Prop
  | .binm _ z _ _ m => Rd W (s.ea m) z
  | .ldq _ a => Rd W (s.ea a) 8
  | .sto w a _ => Wr W (s.ea a) w
  | .ins _ _ m => Rd W (s.ea m) 16
  | .bcd _ a => Rd W (s.ea a) 4
  | .cmov c _ a => Rd W (s.ea a) 8 ∧ holds s c ≠ none
  | .wide _ m => Rd W (s.ea m) 16
  | .sth a _ => Wr W (s.ea a) 16
  | .addw _ x k o => k.mul (s.get x) + o + 2 ≤ 8 * W.arr
  | .sta o _ => o + 32 ≤ 8 * W.arr
  | _ => True
@[reducible] def ok (W : World) (s : St) : I → Prop
  | .ld w _ a | .ldlo w _ a => Rd W (s.ea a) w
  | .ldx _ a | .ldz _ a => Rd W (s.ea a) 16
  | .st w a _ => Wr W (s.ea a) w
  | .sti a _ => Wr W (s.ea a) 1
  | .cmpm w _ a => Rd W (s.ea a) w
  | .xorm _ a | .addm _ a | .subm _ a | .cmpmi a _ | .cmpr8 _ a => Rd W (s.ea a) 8
  | .sar _ n _ => s.get n < 9223372036854775808
  | .ctz _ n | .bsr _ n => s.get n ≠ 0
  | .stx a _ => Wr W (s.ea a) 16
  | .stxa a _ => Wr W (s.ea a) 16 ∧ s.ea a % 16 = 0
  | .csel c _ _ _ _ | .setb c _ | .cset c _ => holds s c ≠ none
  | .ccmp _ _ => s.cf ≠ none
  | .stn a _ => Wr W (s.ea a) 8
  | .ldp w _ b _ => Rd W (s.get b) w
  | .ldxp _ b _ => Rd W (s.get b) 16
  | .ld2p _ _ b _ => Rd W (s.get b) 32
  | .st2p _ _ b _ => Wr W (s.get b) 32
  | .ld2 _ _ a | .ldy _ a => Rd W (s.ea a) 32
  | .st2 a _ _ | .sty a _ => Wr W (s.ea a) 32
  | .ldd _ a => Rd W (s.ea a) 8
  | .bcast _ a => Rd W (s.ea a) 16
  | .res w k _ => W.More (W.xlo + k) w
  | .vopg _ _ _ t k => Rd W (W.glob t + k) 32
  | .avx o => o.ok W s
  | .neon o => o.ok W s
  | .avx2 o => o.ok W s
  | _ => True

/-- Run from here, the code reaches `RET`, never having done what is not allowed, in a state for which `Q` holds. That
includes that it stops. -/
inductive Run {Lab : Type} (code : Lab → List (Ln Lab)) (W : World) (Q : St → Prop) : List (Ln Lab) → St → Prop
  | ret {s c} : Q s → Run code W Q (.ret :: c) s
  | i {s i c} : ok W s i → Run code W Q c (next W s i) → Run code W Q (.i i :: c) s
  | jmp {s l c} : Run code W Q (code l) s → Run code W Q (.jmp l :: c) s
  | taken {s k l c} : holds s k = some true → Run code W Q (code l) s → Run code W Q (.jcc k l :: c) s
  | not {s k l c} : holds s k = some false → Run code W Q c s → Run code W Q (.jcc k l :: c) s

/-- What a block may be decoded with makes no difference to a run. -/
theorem Run.ghost {Lab : Type} {code : Lab → List (Ln Lab)} {W : World} {Q : St → Prop} {x : List (Option (Nat → List Byte))} {c : List (Ln Lab)} {s : St}
    (h : Run code { W with bks := x } Q c s) : Run code W Q c s := by
  induction h with
  | ret q => exact .ret q
  | i o _ ih => exact .i o ih
  | jmp _ ih => exact .jmp ih
  | taken e _ ih => exact .taken e ih
  | not e _ ih => exact .not e ih

end Minlz.Asm
