import Minlz.TCB.Run
import Minlz.Avx512
/-! The terms in which the listings of the assembly are written. A listing says nothing by itself: `trans`, in each `Vg.lean`, says which
instructions of Verified Garbage's CPU a line stands for, and check/check.py compares those with the machine code. -/
namespace Minlz.Asm

inductive R | ax | bx | cx | dx | si | di | r8 | r9 | r10 | r11 | r12 | r13 | r14 | r15 | bp | t1 | t2 | f0 | f1 | f2 | f3 | f4
  | g (n : Fin 26)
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

/-- An index times its scale. -/
@[reducible] def Sc.mul : Sc → Nat → Nat | .x1, v => v | .x2, v => v * 2 | .x4, v => v * 4 | .x8, v => v * 8

/-- The steps that have to do with registers for numbers only, and the flags. The code with AVX-512 has these too. -/
def Y.plain : Y → Bool
  | .ror .. | .popc .. | .bzl .. | .andl .. | .bit .. | .tst .. | .cmov .. | .subs .. | .addz .. | .orz .. | .andz .. | .muli .. | .shr .. | .hi .. | .notl .. | .xorl .. => true
  | _ => false

/-! ### In the instructions of an architecture -/
/-- A line in the instructions of an architecture. Go's assembler makes several of some steps, such as a load of a large constant. -/
def Ln.tr {J C Lab : Type} (tI : I → Option (List J)) (tC : Cond → Option C) : Ln Lab → Option (List (Vn J C Lab))
  | .i x => (tI x).map (·.map .i) | .jcc c l => (tC c).map ([.jcc · l]) | .jmp l => some [.jmp l] | .ret => some [.ret]
/-- Lines in the instructions of an architecture. A line without a translation is left out; `all` says that there is none. -/
def trs {J C Lab : Type} (tI : I → Option (List J)) (tC : Cond → Option C) (c : List (Ln Lab)) : List (Vn J C Lab) :=
  c.flatMap fun x => (x.tr tI tC).getD []

/-- Go's argument at `off(FP)`, the same on both architectures. -/
def Arg.off : Arg → Nat | .dstBase => 0 | .dstLen => 8 | .srcBase => 24 | .srcLen => 32 | .tmp => 48 | .s0 => 56 | .r0 => 64 | .p k => 8 * k
/-- How far slot `k` is above the stack pointer. -/
def Lay.at (L : Lay) (k : Nat) : Nat := if k < L.slots then L.base + 8 * k else L.sp + L.upa + 8 * (k - L.slots)
/-- The arguments, without those that are slots, and one that is the result. -/
@[reducible] def Lay.has (L : Lay) (a : Arg) : Prop := a.off + 8 ≤ L.args ∧ (a.off + 8 ≤ L.ret ∨ L.ret + 8 ≤ a.off) ∧
  (a.off + 8 ≤ L.upa ∨ L.upa + 8 * L.ups ≤ a.off) ∧ (match a with | .p _ => L.ptrs | .s0 | .r0 => !L.ptrs | _ => !L.ptrs || L.both) = true
end Minlz.Asm
