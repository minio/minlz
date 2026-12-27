/-! What the AVX-512 instructions of the loops of SIMD blocks do to values: the part of `Minlz.AMD64.Avx512` that needs no processor state, so
that the proof's machine has the same definitions. `Minlz.AMD64.OwnMem` proves that they do what Verified Garbage says. The quotes are from the Intel SDM, Vol. 2. An instruction works on elements of `w` bits,
and `el w v i` is element `i` of `v`: `SRC[w*i+w-1:w*i]` in the manual's words. -/
namespace Minlz.AMD64

def el (w : Nat) (v : BitVec 512) (i : Nat) : BitVec w := v.extractLsb' (w * i) w
/-- The value with the elements `f 0` to `f (n - 1)`, and 0 above them. -/
def els (w : Nat) (f : Nat → BitVec w) : (n : Nat) → BitVec 512
  | 0 => 0
  | n + 1 => els w f n ||| (f n).setWidth 512 <<< (w * n)

/-- "Performs a SIMD operation on the packed integers from the first source operand and second source operand", by its name without `VP`. -/
inductive Bin | addb | addw | addd | addq | subb | subd | subq | subusb | andd | andnd | xord | maxsd | maxud | minud | sllvd | srlvd
  -- What the functions of Huffman blocks have besides:
  | andq | xorq | ord | maxub | sllvq | maddubsw | maddwd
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
  | .andq => ⟨64, (· &&& ·)⟩ | .xorq => ⟨64, (· ^^^ ·)⟩ | .ord => ⟨32, (· ||| ·)⟩
  | .maxub => ⟨8, fun a b => if b.toNat < a.toNat then a else b⟩
  | .sllvq => ⟨64, fun a n => if n.toNat < 64 then a <<< n.toNat else 0⟩
  -- "Multiplies vertically each unsigned byte of the first source operand [...] with the corresponding signed byte of the second source operand
  -- [...], producing intermediate signed 16-bit integers. Each adjacent pair of signed words is added and the saturated result is packed".
  | .maddubsw => ⟨16, fun a b =>
    let w := (a.extractLsb' 0 8).toNat * (b.extractLsb' 0 8).toInt + (a.extractLsb' 8 8).toNat * (b.extractLsb' 8 8).toInt
    BitVec.ofInt 16 (if w < -32768 then -32768 else if 32767 < w then 32767 else w)⟩
  -- "Multiplies the individual signed words of the first source operand by the corresponding signed words of the second source operand, producing
  -- temporary signed, doubleword results. The adjacent doubleword results are then summed and stored in the destination operand."
  | .maddwd => ⟨32, fun a b => BitVec.ofInt 32 ((a.extractLsb' 0 16).toInt * (b.extractLsb' 0 16).toInt + (a.extractLsb' 16 16).toInt * (b.extractLsb' 16 16).toInt)⟩
/-- Shifts by an immediate. -/
inductive Shi | sllq | srld | srlw | sllw | slld | srlq
  deriving DecidableEq, Repr
def Shi.op : Shi → (w : Nat) × (BitVec w → Nat → BitVec w)
  | .sllq => ⟨64, (· <<< ·)⟩ | .srld => ⟨32, (· >>> ·)⟩ | .srlw => ⟨16, (· >>> ·)⟩
  | .sllw => ⟨16, (· <<< ·)⟩ | .slld => ⟨32, (· <<< ·)⟩ | .srlq => ⟨64, (· >>> ·)⟩
/-- Compares of bytes into a mask: `VPTESTMB` ("the bitwise logical AND [...] Each bit of the result is set to 1 if the bitwise AND of the
corresponding elements of the first and second src operands is non-zero"), `VPTESTNMB` (if it is zero), `VPCMPEQB`, and `VPCMPUB` with the
predicates 5, NLT, and 6, NLE. -/
inductive Cmp | testm | testnm | eq | geu | gtu
  deriving DecidableEq, Repr
def Cmp.op : Cmp → BitVec 8 → BitVec 8 → Bool
  | .testm, a, b => a &&& b != 0 | .testnm, a, b => a &&& b == 0 | .eq, a, b => a == b | .geu, a, b => decide (b.toNat ≤ a.toNat)
  | .gtu, a, b => decide (b.toNat < a.toNat)


/-- How many bits of `k` below `i` are 1. -/
def ones (k : BitVec 64) (i : Nat) : Nat := (List.range i).countP k.getLsbD
theorem ones_succ (k : BitVec 64) (i : Nat) : ones k (i + 1) = ones k i + if k.getLsbD i = true then 1 else 0 := by
  unfold ones; rw [List.range_succ, List.countP_append]; rfl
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
/-- `VPERMI2B`: 128 bytes, of which bit 6 of the index chooses `y`. -/
def permi2b (c x y : BitVec 512) : BitVec 512 :=
  els 8 (fun j => let i := (el 8 c j).toNat % 128; if i < 64 then el 8 x i else el 8 y (i - 64)) 64
/-- `VPMULTISHIFTQB`: byte `j` of each quadword is 8 bits of that quadword of `x`, from the bit on that the low 6 bits of the byte of `c` name, and
going around at its end. -/
def multishift (c x : BitVec 512) : BitVec 512 :=
  els 8 (fun j => let q := el 64 x (j / 8); (q.rotateRight ((el 8 c j).toNat % 64)).setWidth 8) 64
/-- The bytes of `x`, in order, at the places where `k` has a 1, and those of `d` elsewhere. -/
def spread (k : BitVec 64) (d x : BitVec 512) : BitVec 512 := els 8 (fun i => if k.getLsbD i then el 8 x (ones k i) else el 8 d i) 64
/-- The places below `n` where `k` has a 1. -/
def places (k : BitVec 64) (n : Nat) : List Nat := (List.range n).filter k.getLsbD
/-- The bytes of `x` at the places where `k` has a 1, in a row from the lowest place on, and those of `d` above them. -/
def squeeze (k : BitVec 64) (d x : BitVec 512) : BitVec 512 := els 8 (fun i => match (places k 64)[i]? with | some j => el 8 x j | none => el 8 d i) 64
/-- How many bits of each byte are 1. -/
def popb (x : BitVec 512) : BitVec 512 := els 8 (fun i => BitVec.ofNat 8 ((List.range 8).countP (el 8 x i).getLsbD)) 64
/-- `VGF2P8AFFINEQB` with the immediate 0: bit `i` of a byte is the parity of the byte of `x` and byte `7 - i` of the quadword of `m`. -/
def affine (x m : BitVec 512) : BitVec 512 := els 8 (fun j => els8 fun i =>
  (List.range 8).countP (el 8 x j &&& el 8 m (j / 8 * 8 + (7 - i))).getLsbD % 2 == 1) 64
where els8 (f : Nat → Bool) : BitVec 8 := (els 1 (fun i => BitVec.ofBool (f i)) 8).setWidth 8
/-- The top bits of the bytes. -/
def tops (x : BitVec 512) : BitVec 64 := bits fun i => (el 8 x i).getLsbD 7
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
  /-- `VMOVDQU8 zmm1 {k1}, zmm2`, and with `{z}`: the same for bytes. -/
  | movb (zero : Bool)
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
  /-- `VEXTRACTI32X4 xmm, zmm, imm8` (and `VEXTRACTI32X4` and `VEXTRACTI128 xmm, ymm, 1`), with `len` 128, and `VEXTRACTI64X4 ymm, zmm, imm8`, with 256. -/
  | extract (len n : Nat)
  /-- `VPSHUFD xmm1, xmm2, imm8` -/
  | shufd (n : BitVec 8)
  -- What the functions of Huffman blocks have besides:
  /-- `op zmm1 {k1}, zmm2, zmm3`, and with `{z}`: an element of the size that `op` has stays, or becomes 0, where its bit of `k` is 0. -/
  | bink (op : Bin) (zero : Bool)
  /-- `shi`, on vectors of `len` bits; and `VPSRLDQ xmm1, xmm2, imm8`: "shifts the destination operand (first operand) to the right by the number of
  bytes specified in the count operand (second operand)". -/
  | shil (op : Shi) (len n : Nat) | shrb (n : Nat)
  /-- `VPBLENDMB zmm1 {k1}, zmm2, zmm3`: "Blend byte/word integer vector zmm2 and zmm3 using control mask": `b` where the bit is 1, and `a` where not. -/
  | blendb
  /-- `VPERMB` on vectors of `n` bytes. -/
  | permbl (n : Nat)
  /-- `VPERMI2B zmm1, zmm2, zmm3`: the indices are in the destination. -/
  | permi2b
  /-- `VPMULTISHIFTQB zmm1, zmm2, zmm3`: "selects eight unaligned bytes from each input qword element of the second source operand (the third
  operand) [...] based on the control in the first source operand". -/
  | multishift
  /-- `VPEXPANDB zmm1 {k1}, zmm2` and `VPCOMPRESSB zmm1 {k1}, zmm2`, without `{z}`: the other bytes stay. -/
  | spread | squeeze
  /-- `VPOPCNTB zmm1, zmm2`, and `VGF2P8AFFINEQB zmm1, zmm2, zmm3, 0`. -/
  | popb | affine
  /-- `VPTERNLOGD` and `VPTERNLOGQ` do the same without a mask; on vectors of `len` bits. -/
  | ternlogl (len : Nat) (n : BitVec 8) | ternlogq (n : BitVec 8)
  deriving DecidableEq, Repr
def Zf.op : Zf → (d a b : BitVec 512) → (k : BitVec 64) → BitVec 512
  | .bin op len, _, a, b, _ => AMD64.bin op len a b
  | .shi op n, _, a, _, _ => AMD64.shi op a n
  | .mov, _, a, _, _ => a
  | .movk zero, d, a, _, k => pick 32 k a (if zero then 0 else d)
  | .movb zero, d, a, _, k => pick 8 k a (if zero then 0 else d)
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
  | .bink op zero, d, a, b, k => pick op.op.1 k (AMD64.bin op 512 a b) (if zero then 0 else d)
  | .shil op len n, _, a, _, _ => low len (AMD64.shi op a n)
  | .shrb n, _, a, _, _ => low 128 a >>> (8 * n)
  | .blendb, _, a, b, k => pick 8 k b a
  | .permbl n, _, a, b, _ => perm 8 n a b
  | .permi2b, d, a, b, _ => AMD64.permi2b d a b
  | .multishift, _, a, b, _ => AMD64.multishift a b
  | .spread, d, a, _, k => AMD64.spread k d a
  | .squeeze, d, a, _, k => AMD64.squeeze k d a
  | .popb, _, a, _, _ => AMD64.popb a
  | .affine, _, a, b, _ => AMD64.affine a b
  | .ternlogl len n, d, a, b, _ => low len (AMD64.ternlog n d a b)
  | .ternlogq n, d, a, b, _ => AMD64.ternlog n d a b
end Minlz.AMD64
