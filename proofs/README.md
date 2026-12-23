# Proofs of the block assembly

These are machine-checked proofs, in [Lean](https://lean-lang.org), that MinLZ's assembly does what the format needs of it, for
every input and not only those that a test or a fuzzer tries. The directory has its own `go.mod` so that `go get` does not
download it.

Proved so far: `decodeBlockAsm`, for amd64 and for arm64 (`decodeBlock_vg`, in `Minlz/AMD64/Decode.lean` and
`Minlz/ARM64/Decode.lean`). It returns, and it reads and writes nothing but the memory it is given: not one byte past `src` or
`dst`. If the block is valid it returns 0 and `dst` holds what the block decodes to. If not, it returns 1.

`check/unproved.txt` names every other assembly function. Nothing here is about those.

## What to trust

A proof is worth no more than the statement it proves. Lean checks everything else, so these are the parts to read:

- What a block means: `Minlz/Spec/Block.lean`, which follows [SPEC.md](../SPEC.md) 2 to 2.5.2.
- What the function is given and promises: `Pre` and `Done`, in `Minlz/Link.lean`. They assume that `dst`, `src` and the
  arguments do not overlap, that `dst` is shorter than 4 GiB, and that `dst` and `src` lie where an operating system puts them:
  not in the first 20 bytes, and ending below 2^48.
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
| `Minlz/Spec` | What a block means, and what an encoder must give back, on which nothing rests yet |
| `Minlz/Decode` | `decodeBlockAsm`: one listing and one proof for both architectures, on a small model of the instructions (`Machine.lean`) |
| `Minlz/Link.lean` | What the two architectures share: that the small model is a true picture of theirs |
| `Minlz/AMD64`, `Minlz/ARM64` | That each architecture's instructions do the steps of the small model, and what is proved of them |

The structure follows the proofs of [pierrec/lz4#353](https://github.com/pierrec/lz4/pull/353).
