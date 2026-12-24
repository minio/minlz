/-! What the AVX-512 instructions of the loops of SIMD blocks do to values: the part of `Minlz.AMD64.Avx512` that needs no processor state, so
that the proof's machine has the same definitions. Trusted, and quoted from the Intel SDM, Vol. 2. An instruction works on elements of `w` bits,
and `el w v i` is element `i` of `v`: `SRC[w*i+w-1:w*i]` in the manual's words. -/
namespace Minlz.AMD64

def el (w : Nat) (v : BitVec 512) (i : Nat) : BitVec w := v.extractLsb' (w * i) w
/-- The value with the elements `f 0` to `f (n - 1)`, and 0 above them. -/
def els (w : Nat) (f : Nat → BitVec w) : (n : Nat) → BitVec 512
  | 0 => 0
  | n + 1 => els w f n ||| (f n).setWidth 512 <<< (w * n)

/-- "Performs a SIMD operation on the packed integers from the first source operand and second source operand", by its name without `VP`. -/
inductive Bin | addb | addw | addd | addq | subb | subd | subq | subusb | andd | andnd | xord | maxsd | maxud | minud | sllvd | srlvd
  deriving DecidableEq, Repr
/-- The size of an element, and what becomes of two: of the first and the second source, in Intel's order. -/
def Bin.op : Bin → (w : Nat) × (BitVec w → BitVec w → BitVec w)
  | .addb => ⟨8, (· + ·)⟩ | .addw => ⟨16, (· + ·)⟩ | .addd => ⟨32, (· + ·)⟩ | .addq => ⟨64, (· + ·)⟩
  | .subb => ⟨8, (· - ·)⟩ | .subd => ⟨32, (· - ·)⟩ | .subq => ⟨64, (· - ·)⟩
  -- "When an individual byte result is less than zero, the saturated value of 00H is written".
  | .subusb => ⟨8, fun a b => if a.toNat < b.toNat then 0 else a - b⟩
  -- "AND of the inverted second operand with the third operand", for `VPANDND`.
  | .andd => ⟨32, (· &&& ·)⟩ | .andnd => ⟨32, fun a b => ~~~a &&& b⟩ | .xord => ⟨32, (· ^^^ ·)⟩
  | .maxsd => ⟨32, fun a b => if b.toInt < a.toInt then a else b⟩
  | .maxud => ⟨32, fun a b => if b.toNat < a.toNat then a else b⟩
  | .minud => ⟨32, fun a b => if a.toNat < b.toNat then a else b⟩
  -- "If the unsigned integer value specified in the respective data element of the second source operand is greater than [...] 31 (for
  -- doublewords) [...], then the destination data element are written with 0."
  | .sllvd => ⟨32, fun a n => a <<< n.toNat⟩ | .srlvd => ⟨32, fun a n => a >>> n.toNat⟩
/-- Shifts by an immediate. -/
inductive Shi | sllq | srld | srlw
  deriving DecidableEq, Repr
def Shi.op : Shi → (w : Nat) × (BitVec w → Nat → BitVec w)
  | .sllq => ⟨64, (· <<< ·)⟩ | .srld => ⟨32, (· >>> ·)⟩ | .srlw => ⟨16, (· >>> ·)⟩
/-- Compares of bytes into a mask: `VPTESTMB` ("the bitwise logical AND [...] Each bit of the result is set to 1 if the bitwise AND of the
corresponding elements of the first and second src operands is non-zero"), `VPTESTNMB` (if it is zero), `VPCMPEQB`, and `VPCMPUB` with the
predicate 5, NLT. -/
inductive Cmp | testm | testnm | eq | geu
  deriving DecidableEq, Repr
def Cmp.op : Cmp → BitVec 8 → BitVec 8 → Bool
  | .testm, a, b => a &&& b != 0 | .testnm, a, b => a &&& b == 0 | .eq, a, b => a == b | .geu, a, b => decide (b.toNat ≤ a.toNat)


/-- How many bits of `k` below `i` are 1. -/
def ones (k : BitVec 64) (i : Nat) : Nat := (List.range i).countP k.getLsbD
/-- 64 bits. -/
def bits (f : Nat → Bool) : BitVec 64 := (els 1 (fun i => BitVec.ofBool (f i)) 64).setWidth 64
/-- `len` bits, and 0 above. -/
def low (len : Nat) (v : BitVec 512) : BitVec 512 := (v.setWidth len).setWidth 512

/-! What each does to values. -/
def bin (op : Bin) (len : Nat) (x y : BitVec 512) : BitVec 512 := low len (els op.op.1 (fun i => op.op.2 (el _ x i) (el _ y i)) (512 / op.op.1))
def shi (op : Shi) (x : BitVec 512) (n : Nat) : BitVec 512 := els op.op.1 (fun i => op.op.2 (el _ x i) n) (512 / op.op.1)
/-- Elements of `x` where `k` has a 1, and of `y` elsewhere. -/
def pick (w : Nat) (k : BitVec 64) (x y : BitVec 512) : BitVec 512 := els w (fun i => if k.getLsbD i then el w x i else el w y i) (512 / w)
def shufb (x c : BitVec 512) : BitVec 512 := els 8 (fun i => if (el 8 c i).getLsbD 7 then 0 else el 8 x (i / 16 * 16 + (el 8 c i).toNat % 16)) 64
/-- `n` elements of `x`, by the low bits of the elements of `c`. -/
def perm (w n : Nat) (c x : BitVec 512) : BitVec 512 := els w (fun j => el w x ((el w c j).toNat % n)) n
def permi2d (c x y : BitVec 512) : BitVec 512 :=
  els 32 (fun j => let i := (el 32 c j).toNat % 32; if i < 16 then el 32 x i else el 32 y (i - 16)) 16
def ternlog (n : BitVec 8) (z x y : BitVec 512) : BitVec 512 :=
  els 1 (fun i => BitVec.ofBool (n.getLsbD (4 * (z.getLsbD i).toNat + 2 * (x.getLsbD i).toNat + (y.getLsbD i).toNat))) 512
def align (w n : Nat) (x y : BitVec 512) : BitVec 512 := els w (fun i => if i + n < 512 / w then el w y (i + n) else el w x (i + n - 512 / w)) (512 / w)
def sadbw (x y : BitVec 512) : BitVec 512 := els 64 (fun i => BitVec.ofNat 64 ((List.range 8).map fun j =>
  let a := (el 8 x (8 * i + j)).toNat; let b := (el 8 y (8 * i + j)).toNat; (a - b) + (b - a)).sum) 8
/-- Bytes, each to `w` bits. -/
def zx (w : Nat) (x : BitVec 512) : BitVec 512 := els w (fun i => (el 8 x i).setWidth w) (512 / w)
def shufd (n : BitVec 8) (x : BitVec 512) : BitVec 512 := els 32 (fun i => el 32 x (n.toNat / 4 ^ i % 4)) 4
/-- The value `v` in every element. -/
def all (w : Nat) (v : BitVec w) : BitVec 512 := els w (fun _ => v) (512 / w)
def cmpb (op : Cmp) (k : BitVec 64) (x y : BitVec 512) : BitVec 64 := bits fun i => op.op (el 8 x i) (el 8 y i) && k.getLsbD i
def pdep (v k : BitVec 64) : BitVec 64 := bits fun i => k.getLsbD i && v.getLsbD (ones k i)

/-- An instruction whose operands are all registers. `Zf.op f d a b k` is the new value of the destination, from its old one, the two sources
and the mask, as far as `f` has them. -/
inductive Zf
  /-- `len` is the size of the vectors, 128, 256 or 512: the bits above it become 0. -/
  | bin (op : Bin) (len : Nat) | shi (op : Shi) (n : Nat)
  /-- `VMOVDQA64 zmm, zmm` -/
  | mov
  /-- `VMOVDQA32 zmm1 {k1}, zmm2`, and with `{z}`: an element whose bit of `k` is 0 stays, or becomes 0. -/
  | movk (zero : Bool)
  /-- `VPSHUFB zmm1, zmm2, zmm3`: in each 16 bytes, "if the most significant bit (bit[7]) of a byte of the shuffle control mask is set, then
  constant zero is written in the result byte", and otherwise byte `b[3:0]` of `a`. -/
  | shufb
  /-- `VPERMB zmm1, zmm2, zmm3` and `VPERMD`: "copies [...] from the second source operand (the third operand) to the destination operand
  (the first operand) according to the [...] indices in the first source operand", of which the low bits count. -/
  | permb | permd
  /-- `VPERMI2D zmm1, zmm2, zmm3`: the indices are in the destination, and bit 4 chooses `b`, the table after `a`. -/
  | permi2d
  /-- `VPTERNLOGD zmm1, zmm2, zmm3, imm8`: bit `4 * d + 2 * a + b` of the immediate, for each bit. -/
  | ternlog (n : BitVec 8)
  /-- `VALIGND zmm1, zmm2, zmm3, imm8` and `VALIGNQ`: "concatenates and shifts right doubleword/quadword elements of the first source operand
  (the second operand) and the second source operand (the third operand)": `b` is the lower half. -/
  | align (w n : Nat)
  /-- `VPSADBW`: "the absolute differences of packed unsigned bytes [...] summed", 8 of them for each quadword. -/
  | sadbw
  /-- `VPMOVZXBD zmm, xmm` and `VPMOVZXBW zmm, ymm` -/
  | zxbd | zxbw
  /-- `VEXTRACTI32X4 xmm, zmm, imm8` (and `VEXTRACTI128 xmm, ymm, 1`), with `len` 128, and `VEXTRACTI64X4 ymm, zmm, imm8`, with 256. -/
  | extract (len n : Nat)
  /-- `VPSHUFD xmm1, xmm2, imm8` -/
  | shufd (n : BitVec 8)
  deriving DecidableEq, Repr
def Zf.op : Zf → (d a b : BitVec 512) → (k : BitVec 64) → BitVec 512
  | .bin op len, _, a, b, _ => AMD64.bin op len a b
  | .shi op n, _, a, _, _ => AMD64.shi op a n
  | .mov, _, a, _, _ => a
  | .movk zero, d, a, _, k => pick 32 k a (if zero then 0 else d)
  | .shufb, _, a, b, _ => AMD64.shufb a b
  | .permb, _, a, b, _ => perm 8 64 a b
  | .permd, _, a, b, _ => perm 32 16 a b
  | .permi2d, d, a, b, _ => AMD64.permi2d d a b
  | .ternlog n, d, a, b, _ => AMD64.ternlog n d a b
  | .align w n, _, a, b, _ => AMD64.align w n a b
  | .sadbw, _, a, b, _ => AMD64.sadbw a b
  | .zxbd, _, a, _, _ => zx 32 a
  | .zxbw, _, a, _, _ => zx 16 a
  | .extract len n, _, a, _, _ => (el len a n).setWidth 512
  | .shufd n, _, a, _, _ => AMD64.shufd n a
end Minlz.AMD64
