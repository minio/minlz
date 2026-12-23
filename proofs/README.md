# Proofs of the block assembly

This directory is for machine-checked proofs, in [Lean](https://lean-lang.org), that MinLZ's assembly does what the format needs
of it, for every input. It has its own `go.mod` so that `go get` does not download it.

The specification is `Minlz/Spec/Block.lean`: what the operations of a plain block decode to ([SPEC.md](../SPEC.md) 2 to 2.5.2).

`Minlz/Decode/Whole.lean` proves (`decode_run`) that `decodeBlockAsm`, for amd64 and for arm64, stops, touches nothing but its
buffers, and does what the specification says. That is about a small model of the instructions, `Minlz/Decode/Machine.lean`,
which nothing yet compares with an independent model of the processors or with the machine code that Go links. Until then the
model and the listing have to be trusted.

The listing is not in git. To check the proofs, in this directory and with [elan](https://github.com/leanprover/elan):

    python3 -I check/gen_decode.py ../asm_amd64.s ../asm_arm64.s > Minlz/Decode/Code.lean
    lake build
