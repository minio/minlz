# Proofs of the block assembly

These are machine-checked proofs, in [Lean](https://lean-lang.org), that MinLZ's assembly does what the format needs of it, for
every input and not only those that a test or a fuzzer tries. The directory has its own `go.mod` so that `go get` does not
download it.

Proved so far, each for amd64 and for arm64, in `Minlz/AMD64` and `Minlz/ARM64`:

- `decodeBlockAsm`, in `Decode.lean`. It returns, and it reads and writes nothing but the memory it is given: not one byte past `src` or `dst`. If
  the block is valid it returns 0 and `dst` holds what the block decodes to. If not, it returns 1.
- The 21 encoders of plain blocks, in `Encode.lean`: `encodeFastBlockAsm`, `encodeBlockAsm` and `encodeBetterBlockAsm`, and each of them with
  the suffix `2MB`, `512K`, `64K`, `16K`, `4K` and `1K`. They return, and touch nothing but the memory they are given. They return
  0, or the length of a block that decodes to the input, is not larger than it, and has every length in its shortest form. How
  well they compress is not covered: always returning 0 would also satisfy this. The inputs are of 33 bytes or more for the
  fastest level and of 17 or more for the others. The theorems in `Encode.lean` give the largest input of each: 8 MiB for those
  without a suffix, 2 MiB for `2MB`, and 64 KiB for `64K` to `1K`. `512K` takes 2 MiB, but only 512 KiB on the better level.
- The six encoders of SIMD blocks without a dictionary, in `SimdEncode.lean`: `encodeFastBlockSIMDAsm`, `encodeBlockSIMDAsm` and
  `encodeBetterBlockSIMDAsm`, and each with the suffix `64K`. They return, and touch nothing but the memory they are given. If the
  operations written before a call decode to the input up to the current position, so do those after it, with every value in the
  range that the format allows. How well they compress is not covered here either.
- The loops that run the operations of a SIMD block, in `Simd.lean`: for amd64 the eight for AVX2 (`simdExecAVX2`, with `Flat`,
  `Delta` and `NoEsc`), and for arm64 the four batched ones for NEON (`simdExecBatchNEON`, with `Flat` and `Delta`). They return,
  touch nothing but the memory they are given, and leave in `dst` what the operations output, or an error if one is not valid. This is
  only for streams that have passed the checks of the Go code before them.

`check/unproved.txt` names every other assembly function, and `check.py` fails if there is one that it does not name. The ones that
matter most:

- the loops for AVX-512, which run the operations of a SIMD block on an amd64 processor that has it;
- `simdTokStats`, `simdLLStats` and `simdOffStats`, which find out how much the streams of a SIMD block use. The checks that the proofs
  of the loops assume rest on them;
- the functions that decompress those streams, in `internal/pivco`;
- everything about dictionaries, and about searching.

## What to trust

A proof is worth no more than the statement it proves. Lean checks everything else, so these are the parts to read:

- What a block means: `Minlz/Spec/Block.lean`, which follows [SPEC.md](../SPEC.md) 2 to 2.5.2. What an encoder must give back:
  `Encodes`, in `Minlz/Spec/Encode.lean`, and `Call.Right`, in `Minlz/Spec/SimdEncode.lean`. What the operations of a SIMD block output: `run`, in `Minlz/Spec/Simd.lean`, which
  follows [SPEC_SIMD.md](../SPEC_SIMD.md) 4.2 to 4.5.
- What a function is given and promises: `Pre` and `Done`, in the `Abi.lean` of `Minlz/Decode`, `Encode`, `Simd` and `Simd/Encode`. They assume
  that the buffers, the arguments and the stack do not overlap, and that the buffers lie where an operating system puts them, ending
  below 2^48. The decoder's `dst` is shorter than 4 GiB, and neither of its buffers starts in the first 20 bytes. An encoder's table
  is empty, its `dst` is at most 3 bytes shorter than its `src`, and there is no dictionary. The SIMD loops may read 64 bytes past what
  they use of each stream, and their output ends at least 64 bytes before the end of `dst`. `Sound` says what the Go code has checked, and
  `Tables` what is in the tables that the loops read, which `check.py` compares with the real ones. `Fit` says how full the streams of a
  SIMD encoder may be, and its table has only positions that it has passed.
- What the instructions do: the models of x86-64 and arm64 in
  [pyca/verified-garbage](https://github.com/pyca/verified-garbage), which `check.py` fetches at the commit that it names. The
  instructions that they lack (`VI` and `VC`, in the `Vg.lean` of each architecture) and the rules for jumps (`VRun`, in
  `Minlz/Link.lean`) are ours.
- That the proved listing is the assembly: `check/`, which compares it with the machine code that Go links.

Not covered: the Go code that calls the assembly, such as what reads a block's header; the time that anything takes; Go's
assembler for other versions of Go than the one that `check.py` ran with; and faults in Lean or in the processor.

## Checking

    proofs/check/check.py

needs [elan](https://github.com/leanprover/elan) (or the Lean of `lean-toolchain`), Go, and GNU binutils for x86-64 and aarch64.
It fetches Verified Garbage's models, generates the listing from the assembly, has Lean check the proofs twice, allowing only its
three standard axioms, and compares the listing with the linked functions. The second time is `leanchecker`, which catches a proof
that a compiler option let through. Run `check.py` once before opening the proofs in an editor, and again after changing the
assembly: the models and the listing are not in git.

## Changing the assembly

`check.py` generates the listing anew on each run, so it is about the assembly as it is now, and fails when a change breaks a
proof. Repair the proof until Lean accepts it. The statements above must stay as they are, so a change that only makes the code
faster needs no review of its correctness beyond a passing `check.py`. A change to one of the files above does.

`check.py` also fails if the module has an assembly function that is neither proved nor in `check/unproved.txt`.

| Files | About |
|---|---|
| `Minlz/Spec` | What a block means, and what an encoder must give back |
| `Minlz/Machine.lean`, `Tac.lean`, `Loops.lean`, `Embed.lean` | A small model of the instructions, on which each function has one listing and one proof for both architectures, and what the proofs share |
| `Minlz/Decode`, `Minlz/Encode` | Those proofs. A routine that avo puts into many encoders is proved once, in `Minlz/Encode`. `Encode/Fast`, `Mid` and `Better` are the main loops of the three levels, each for all of its sizes, and `Encode/Level.lean` is what they share |
| `Minlz/Link.lean`, `LinkBits.lean`, `Bits.lean` | What the two architectures share: that the small model is a true picture of theirs |
| `Minlz/Simd` | The loops for SIMD blocks. Each architecture has its own proof, as the loops differ, and `Op.lean`, `Env.lean` and `Abi.lean` are what they share. `Simd/Encode` has the encoders of SIMD blocks, with one proof for both architectures |
| `Minlz/AMD64`, `Minlz/ARM64` | That each architecture's instructions do the steps of the small model, and what is proved of them |

The structure follows the proofs of [pierrec/lz4#353](https://github.com/pierrec/lz4/pull/353).
