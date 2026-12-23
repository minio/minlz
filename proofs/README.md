# Proofs of the block assembly

This directory is for machine-checked proofs, in [Lean](https://lean-lang.org), that MinLZ's assembly does what the format needs
of it, for every input. It has its own `go.mod` so that `go get` does not download it.

So far it has only the first specification, `Minlz/Spec/Block.lean`: what the operations of a plain block decode to
([SPEC.md](../SPEC.md) 2 to 2.5.2). Nothing is proved about the assembly yet.

`lake build`, in this directory and with [elan](https://github.com/leanprover/elan), checks it.
