# Proofs of the block assembly

These are machine-checked proofs, in [Lean](https://lean-lang.org), that MinLZ's assembly does what the format needs of it, for
every input and not only those that a test or a fuzzer tries. They are here so that the assembly can be made faster without
fear: a change that breaks what is proved fails `check/check.py`. The directory has its own `go.mod` so that `go get` does not
download it.

## What is proved

Each of these holds for amd64 and for arm64, unless it says otherwise. All of these functions return, and they read and write nothing but the memory that
they are given: not one byte past a buffer.

- **The decoder of plain blocks**, `decodeBlockAsm`. If the block is valid it returns 0 and `dst` holds what the block decodes to.
  If not, it returns 1.
- **The decoders of plain blocks that use a dictionary**: `decodeBlockDictAsm`, whose content Go has put in front of the output, `decodeBlockRelocAsm`, which reads
  the content where it is, and `decodeBlockDictBookAsm` and `decodeBlockRelocBookAsm`, for blocks that use the phrase book too. The output, less the content if that is
  in front, is then what the block decodes to with that dictionary, and the results are the same. A content in front stays as it was, also when the block is not valid.
- **The 21 encoders of plain blocks**: `encodeFastBlockAsm`, `encodeBlockAsm` and `encodeBetterBlockAsm`, and each of them with
  the suffix `2MB`, `512K`, `64K`, `16K`, `4K` and `1K`. They return 0, or the length of a block that decodes to the input, is not
  larger than it, and has every length in its shortest form. `encoders`, in `Minlz/Encode/All.lean`, has the shortest and longest
  input of each. Go code also calls these functions for some blocks with a dictionary, from the end of its content on and with a table that has positions
  of the content. Then the block decodes to the rest of the input with that dictionary.
- **12 encoders of plain blocks that are only for blocks with a dictionary**: `encodeFastBlockDictBAsm`, `encodeBlockDictBAsm` and `encodeBetterBlockDictBAsm`, each with the suffix
  `64K`, `16K`, `4K` and `1K`. They also read one or two tables of the content that the dictionary has, and promise the same. `dictOnly`, in the same file, has their sizes.
- **16 encoders of plain blocks that also use the phrase book of a dictionary**: `encodeBlockDictA5Asm` and `encodeBetterBlockDictA5Asm`, each with the suffix `2MB`, `512K` and `64K` and
  without one, whose table Go has filled, and `encodeBlockDictB5Asm` and `encodeBetterBlockDictB5Asm`, each with `64K`, `16K`, `4K` and `1K`, which read tables that the dictionary has.
  They return 0, or a block that decodes to the rest of the input with that dictionary. The result has 2^32 added to it if the block has entries of the phrase book. If it has not,
  a decoder needs no phrase book for it. `bookOnes`, in the same file, has their sizes.
- **The six small functions for amd64 that the encoders in Go call**: `emitLiteral`, `emitRepeat`, `emitCopy`, `emitCopyLits2`, `emitCopyLits3` and `matchLen`. The first five
  write one operation, or a copy and a repeat, that decodes to what they are asked for and has every length in its shortest form, and return its size. `matchLen` returns in how many bytes from the start two buffers agree.
- **The loops that run the operations of a SIMD block**: for amd64 the eight for AVX2 (`simdExecAVX2`, with `Flat`, `Delta` and
  `NoEsc`) and twelve older ones for AVX-512 (`simdExecAVX512`, with the same and `Esc`), and for arm64 the four batched ones for NEON (`simdExecBatchNEON`, with `Flat` and `Delta`). They leave in `dst` what
  the operations output, or say that one of them is not valid.
- **The loops that run the operations of a SIMD block with a phrase book or a dictionary**: `simdExecEntAVX2`, `simdExecEntAVX512` and `simdExecEntNEON`, and `simdExecRelocAVX2` and `simdExecRelocNEON`,
  which read the content of a dictionary where it is, each with `Delta`, `Flat` and `FlatDelta`. They return how many
  operations they ran, which left in `dst` what they output. If those are not all, the next one ends less than 128 bytes before the end of the output that they are given. Or they
  report an error, which they only do if an operation is not valid or ends after the block's output does.
- **The functions that count what the streams of a SIMD block use**: `simdTokStats`, `simdLLStats`, `simdOffStats` and, for the tokens of a block that
  uses a phrase book, `simdEntStats`, each with the suffix `AVX2`, `AVX512` or `NEON`.
- **The check that there is room**. `simdCountTok`, `simdCountLL`, `simdCountOffc` and `simdCountEsc`, with the suffix `AVX2`, `AVX512` or `NEON`,
  count all that a chunk's streams use. `simdRunAVX2`, with `Flat`, `Delta` and `NoEsc`, `simdRunAVX512`, with the same and `Esc`, and
  `simdRunNEON`, with `Flat` and `Delta`, compare the counts with their slices before they run the operations. They leave out those that end too close to the end of `dst`,
  and run none if something does not fit. No count that Go code adds up or compares can make these loops write outside `dst`.
- **The six encoders of SIMD blocks** that know nothing of a dictionary's own tables: `encodeFastBlockSIMDAsm`, `encodeBlockSIMDAsm` and
  `encodeBetterBlockSIMDAsm`, and each with the suffix `64K`. If the operations written before a call decode to the input up to
  the current position, so do those after it, with every value in the range that the format allows. Each operation that a call adds outputs something, and a chunk has at most 32768. The literals of earlier chunks, and the pointer, length and capacity of the slice that has them, stay as they were. `src` may begin with the content of a dictionary, which is not encoded.
- **Eight encoders of SIMD blocks with a dictionary**: `encodeBlockSIMDDictBAsm` and `encodeBetterBlockSIMDDictBAsm`, each with the suffix `64K`, `16K`, `4K` and `1K`. `src` begins with the
  content, and they also read one or two tables of it that the dictionary has. They promise the same.
- **14 encoders of SIMD blocks that also use the phrase book of a dictionary**: `encodeFastBlockSIMDPhrasesAsm`, `encodeBlockSIMDPhrasesAsm` and `encodeBetterBlockSIMDPhrasesAsm`, and each with the suffix
  `64K`, and `encodeBlockSIMDDictBPhrasesAsm` and `encodeBetterBlockSIMDDictBPhrasesAsm`, each with `64K`, `16K`, `4K` and `1K`. They promise the same for a decoder that has the phrase book,
  and add the number of entries that they have written to the count in `ents`. If a call adds none, what it wrote needs no phrase book. An entry that they leave to Go code is what the input has there.
- **The decoders of Huffman blocks**, `execNEONAsm` for arm64 and `execAVX2Asm` and `execAVX512Asm` for amd64, in `internal/pivco/kernel`. Go code turns a block into a list of steps, and each of
  these runs them. Whatever the list and the block say, they stay inside their buffers. If a step does not fit, or a bitmap has another number of
  ones than the list says, the result is the number of the first such step. Otherwise it is -1, and the output has the values that the steps give.
- **The functions that encode Huffman blocks**, in the same package: `gather`, `partFull`, `partRight` and `partNone`, each with the suffix `NEONAsm` for arm64,
  `AVX2Asm`, or `Asm` for AVX-512, `vertPackNEONAsm`, `natPackNEONAsm`, `packAVX2Asm` and `packAsm`. They look up the rank of each byte, split ranks at a node of the coding tree, and pack
  codes. What they write is what the decoder reads back: its merge of the bitmap and the two halves gives the ranks again, and the codes are where it looks for them.
  The bits of a bitmap's last byte that belong to no rank are 0, as the format wants, and so are those after the last code that `packAVX2Asm` and `packAsm` pack.

- **`histAsm`**, in the same package, which counts with AVX-512 how often each byte occurs. It adds each count to the one that the caller has, modulo 2^32, reads nothing but its input
  and its table, and writes nothing but the counts, its scratch buffer and its frame.
- **The functions that pack the table of a search**: `packBitsSSE2` and `packBitsAVX2` for amd64 and `packBitsNEON` for arm64. They turn a table with a byte for each entry, 0 or 255, into
  one with a bit for each.

How well an encoder compresses is not proved: one that always gives up would satisfy the same statements.

## What is not proved

Four assembly functions have no proof. `check/unproved.txt` names them, and `check.py` fails if there is one that it does not name.
They are the older loops for NEON, `simdExecNEON` and those like it, and are left out on purpose. Only tests run them: Go code calls them if `simdBatchNEON` is false, and nothing but a
test sets it to false.

If a loop for SIMD blocks reports an error, nothing is said of what it leaves in `dst`, not even of a dictionary's content at the start of it. The decoders of plain blocks keep that. We found no Go code that uses either after an error.

The Go code around the assembly is not covered, and neither is searching, except for the functions that pack its table. The Go code reads the header of a block, and writes what the SIMD encoders leave to it.
Before it runs the operations of a SIMD block without a dictionary it has to call the four counting functions in their order, on streams that do not change afterwards. `Counted.of`, in `Minlz/Simd/Counted.lean`, proves that the loops then have the
counts that they assume.

For Huffman blocks, Go code reads the lengths of the codes, finds the regions of the block, and writes the steps. That these steps are the right ones
for a block is not proved, nor that no step writes over a child that a merge still has to read (`Clear`): the output is only proved right if none does. Memory is safe in either case.
The encoder's Go code chooses the lengths of the codes and the layout, ranks and packs what is left after the last whole vectors, and calls the assembly with
what `fine` asks for in `Minlz/Huffman/Jobs.lean`. That is not proved either. The largest part of it is that no rank is too large for its number of bits.

For a block with a dictionary, Go code fills the table of an encoder of plain blocks, or gives it tables of the dictionary. **Memory safety rests on it**: the assembly reads its source at each position that it
finds in a table, without checking it. The theorems assume these conditions, and nothing checks them yet. They are to be proved of the Go code later:

| Condition | Where Go sees to it |
|---|---|
| each entry of the table is 0 or a position before the start of the block | `dictPrepare` copies a table of the content alone, and `insert` adds the last positions of the content |
| the offset for the first repeat is at least 1 and at most the length of the content, or 1 without content | `ParseDict` and `NewDict` |
| the content and the block together are no longer than the encoder takes | the methods of `Dict` in `encode_asm.go` that call the encoders, and `dictBlockFits` |
| each entry of a table that the dictionary has is 0 or a position in the content | `dictBContent` |
| the length of such a table is a power of two, at least 2, and both have the same | `dictBBits`, which gives at least 2^8 and at most 2^16 |

The encoders of SIMD blocks with a dictionary's own tables assume the last two of these too. The encoders with a phrase book assume of it what `parseDictPhrases` makes: `Phrases`, in `Minlz/Phrases.lean`, which the decoders
assume too. The table in which they look for an entry can hold anything, as they compare the entry with the source. It must have as many elements as they index:
`keyTab` in `encode_phrase.go` sees to that. Those of SIMD blocks also assume that the phrase book has no entry 65535, which no token can name: `dictMaxEntries` is 65535, so the last number is 65534. All encoders of SIMD blocks assume that a call goes on behind the content, with no more literals stored than there
are bytes between the two, and that the buffer for literals has a byte for each byte of `src` behind the content: `reset` in `encode-simd.go` starts a block that way.

Of the small functions, `emitCopyLits2` can only write offsets from 64 to 65599 with 1 to 4 literals, and `emitCopyLits3` offsets from 65536 with 1 to 3. Go's comments on them allow smaller
offsets, for which they would write a wrong one. Each caller in Go checks that first, and the theorems assume it, as well as room in `dst` for one byte more than what is written.

These conditions of the Huffman encoder's functions are Go's to check, and the theorems assume them:

| Function | Condition | Where Go sees to it |
|---|---|---|
| all | the buffers are as long as the function reads and writes | the functions that call the assembly slice them to that length, and Go panics if one is shorter |
| `partFullAVX2Asm`, `partRightAVX2Asm` | 15 bytes more than `n` at `right` | the same: `RankSlack` is 64 |
| `partFullAsm`, `partRightAsm` | 63 bytes more than `n` at `right` | the same |
| the three splits for AVX-512 | 7 bytes more than `n` bits need at `bm` | the same |
| the three splits for AVX2 | `n > 0`, and a byte more than `n` bits need at `bm` | the same, and they return before if `n` is 0 |
| `packAVX2Asm`, `packAsm`, `vertPackNEONAsm` | the numbers of codes in blocks of 512 and of 128 are multiples of that, together at most `n`, and 0 for 8 bits | `VertSplit` |
| all that pack | each rank is at least `base` and less than `base + 2^d` | the encoder's choice of regions, which is not proved |
| `histAsm` | `n > 0`, and 65600 bytes of scratch | `histogramAVX512`, which returns before if there is nothing to count, and counts in Go code if the scratch buffer is shorter |
| `packAVX2Asm` | `dst` is not one of the first 12 addresses of memory | no operating system puts a buffer there |

`packBitsSSE2`, `packBitsAVX2` and `packBitsNEON` assume that each entry is 0 or 255, that the number of entries is a multiple of 256, or of 128 for NEON, and that `dst` has a bit for each: `buildSearchTable` in
`search_index.go` writes nothing else, and `searchTableMinLog2` is 8.

## What to trust

A proof is worth no more than the statement it proves. Lean checks everything else. `check/Statements.lean` has the statement of each theorem in full, and `check.py`
fails if a theorem states something else. It does not notice if a definition in a statement changes, so these are the parts to read as well:

- What a block means: `Minlz/Spec/Block.lean`, which follows [SPEC.md](../SPEC.md) 2 to 2.5.2, `Minlz/Spec/Dict.lean`, which adds dictionaries to
  it and follows [SPEC_DICT.md](../SPEC_DICT.md) 2.1 and 2.5, and `Minlz/Spec/Simd.lean`, which
  follows [SPEC_SIMD.md](../SPEC_SIMD.md) 4.2 to 4.5. The operations of a SIMD block with a phrase book: `Minlz/Spec/SimdDict.lean`, which follows SPEC_DICT.md 2.4. What the counting functions count: `Minlz/Spec/Count.lean`, which has the tokens of a phrase book from SPEC_DICT.md 2.4. What the steps of a Huffman block mean: `Minlz/Spec/Huffman.lean`, which follows [SPEC_PIVCO.md](../SPEC_PIVCO.md) 3 and 5, and what its encoder has to leave: `Minlz/Spec/HuffmanEncode.lean`. What `histAsm` counts: `Minlz/Spec/Histogram.lean`. What the table of a search holds: `Minlz/Spec/SearchTable.lean`. What an encoder
  must give back: `Encodes`, in `Minlz/Spec/Encode.lean`, `BookEncodes`, in `Minlz/Spec/EncodePhrases.lean`, and `Call.Right`, in `Minlz/Spec/SimdEncode.lean` and, with a phrase book, in `Minlz/Spec/SimdEncodePhrases.lean`.
- What a function is given and promises: `Given` and `Did` for the decoders with a dictionary, in `Minlz/Decode/Abi.lean`, and `Pre` and `Done`, in the `Abi.lean` of `Minlz/Decode`, `Encode`, `Simd`, `Simd/Encode`
  and `Simd/Count`, in `Simd/Count/Record.lean`, in `Simd/RunAbi.lean`, in `Simd/EntAbi.lean`, in `Huffman/Abi.lean`, and, for the Huffman encoder, `Given` and `Leaves` in `Huffman/EncodeAbi.lean` with the calls in `Huffman/Jobs.lean` and, for the six small functions, in `Encode/HelperJobs.lean`. They assume that the buffers, the arguments and the stack do not overlap, and that the buffers lie where an
  operating system puts them, ending below 2^48. The decoder's `dst` is shorter than 4 GiB, and neither of its buffers starts in
  the first 20 bytes. With a dictionary, Go has checked that the repeat offset is at least 1, and `Phrases` says what `parseDictPhrases` makes of the phrase book:
  no entry is longer than 64 bytes, and 64 bytes can be read from the start of each. A content in a buffer of its own is apart from `dst` and the stack, and 64 bytes after it can
  be read: Go keeps `dictPad` bytes there. An encoder of plain blocks gets a `dst` at most 3 bytes shorter than what it encodes, and an empty table, or with a dictionary one
  that `Given` in `Minlz/Encode/Abi.lean` describes. The SIMD
  loops that do not check the room may read 8 bytes past what they use of each stream, or 64 past the literals, and their output ends at least 64 bytes
  before the end of `dst`; `Sound` says what the Go code has checked before them, and that the numbers it checks are the ones that
  `Counts` describes is not proved. The loops that check it are given slices, may read up to the capacity of each, and assume that all of that is apart from `dst`: Go first
  cuts the capacity of a block to its length. They also assume that the record's counts are right if it says
  that all four streams are counted, and that Go has set the first byte of a block to 0 if its literals are differences. All loops for AVX-512 read 4 bytes of the repeat offset, and
  assume that it is less than 2^32: Go gives them an offset of the block, less than 2^25, or that of a dictionary, at most 128 KB. The older ones and those for blocks with a phrase book also get the length of the raw bits,
  which Go takes from the slice that it has checked. The loops for blocks with a phrase book are given the end of the output, or a number that is out of reach if Go has checked that all
  operations end at least 64 bytes before the end of `dst`. They assume that `dst` has at least 64 bytes, that Go has run the first operations itself, up to position 1, or 32 for `Flat`, and that it has
  checked each value of the streams and set the word for errors in `st` to 0. `simdExecEntNEON` and those like it also assume that `dst` does not begin in the first 96 bytes of memory. The loops
  that read a content where it is assume that it is not empty, that it would not begin below address 0 if it were before `dst`, or for arm64 below 96, and that the stack is below 2^48. The counting functions
  whose names end in `Stats` and the vector size get a whole number of vectors, at least one, and those for AVX-512 at least one byte; Go counts the rest. `Fit`
  says how full the streams of a SIMD encoder may be, and its table has only positions that it has passed.
- What the instructions do: the models of x86-64 and arm64 in [pyca/verified-garbage](https://github.com/pyca/verified-garbage),
  which `check.py` fetches at the commit that it names. That of arm64 lacks five instructions on 32 bits: `ORR` and `EOR` with an immediate, `NEG`, and a
  load and a store at the stack pointer (`VI`, in `Minlz/ARM64/Vg.lean`). We compared ours with a Neoverse N1. That of x86-64 lacks a `NEG` of
  32 bits, `PMOVMSKB` for SSE2, operands for vectors that are a table of the program (both in `VI`, in `Minlz/AMD64/Vg.lean`) and most instructions with AVX-512 (`Minlz/Avx512.lean` and `Minlz/AMD64/Avx512.lean`). Those are ours. We compared the AVX-512 ones with a Xeon 6975P-C, except for operands in memory that
  fault or are not aligned, and `PMOVMSKB` with a Ryzen 5 5600X. Also ours are
  the rules for jumps (`VRun`, in `Minlz/Link.lean`). `cpu`, in each `Cpu.lean`, puts them together. Their model of `TZCNT` is for a processor with BMI1. An older one runs it as `BSF`, which gives the same result for
  any number but 0, and the proofs show that the operand is never 0. What the two do to the flags differs, and no proof uses it.
- That the proved listing is the assembly: `check/`, which compares it with the machine code that Go links. Go puts code before `histAsm` and the plain encoders with a phrase book that has the runtime
  make the stack larger if the frame has no room. `check/` compares that too, but what the runtime does then is not proved. The theorems for amd64 do not say that BP is kept: Go saves it in a function with a frame, and
  `check/` fails if one without a frame uses it.

Not covered: the time that anything takes; Go's assembler for other versions of Go than the one that `check.py` ran with; and
faults in Lean or in the processor.

## Checking

    proofs/check/check.py

needs [elan](https://github.com/leanprover/elan) (or the Lean of `lean-toolchain`), Go, and GNU binutils for x86-64 and aarch64.
It fetches Verified Garbage's models, generates the listings from the assembly, has Lean check the proofs twice, allowing only its
three standard axioms, in every theorem and not only in those that the statements above name, and compares the listings with the
linked functions. The second time is `leanchecker`, which catches a proof that a compiler option let through. Run `check.py` once
before opening the proofs in an editor, and again after changing the assembly: the models and the listings are not in git.

## Changing the assembly

`check.py` generates the listings anew on each run, so they are about the assembly as it is now, and it fails when a change breaks a
proof. Repair the proof until Lean accepts it. The statements above must stay as they are, so a change that only makes the code
faster needs no review of its correctness beyond a passing `check.py`. A change to one of the files above does.

## Where things are

There is one small model of a machine, on which each function has one listing, and, but for the loops for SIMD blocks, one proof for
both architectures. What is specific to an architecture is only that its instructions do what the steps of that model say.

| Files | About |
|---|---|
| `Minlz/Spec` | What a block means, and what an encoder must give back |
| `Minlz/Machine.lean`, `Tac.lean`, `Loops.lean`, `Copied.lean` | The small model, and what the proofs about it share |
| `Minlz/Embed.lean` | Routines that avo writes out in many places: each is proved once, for all of its copies |
| `Minlz/Decode`, `Minlz/Encode` | Plain blocks. The five decoders come from one template and have one proof. avo gives two of them other registers, and `Decode/Roles.lean` says which. `Encode/Fast`, `Mid` and `Better` are the main loops of the three levels, each for all of its sizes, `MidBook` and `BetterBook` those that use a phrase book, and `Encode/Level.lean` is what they share |
| `Minlz/Simd` | The loops for SIMD blocks. Each architecture has its own proof, as the loops differ, and `Op.lean`, `Env.lean`, `Abi.lean` for the check of the room, `Run.lean` and `RunAbi.lean`, and for a phrase book or a dictionary, `Ent.lean`, `EntAbi.lean`, `Virt.lean` and `Cont.lean` are what they share. The last two are about a dictionary's content that is in a buffer of its own |
| `Minlz/Simd/AVX512` | The loops for AVX-512, which work out up to 64 operations at once and then copy. Their check of the room is that of the AVX2 loops, and so is its proof |
| `Minlz/Simd/Count` | The functions that count. AVX2, AVX-512 and NEON have their own loops. `Sums.lean` has the arithmetic on lanes that they share, and `Record.lean` and `Begin.lean` what those that take a chunk's record do |
| `Minlz/Simd/Encode` | The encoders of SIMD blocks: one proof for all levels and sizes and both architectures |
| `Minlz/Huffman` | The Huffman decoder and encoder. What the merges, splits and packed codes are is in `Merge.lean`, `Unpack.lean`, `Part.lean` and `Pack.lean`. The run over all steps of the decoder is in `Steps.lean`, and what its steps read and write in `Merging.lean`, `Vertical.lean` and `Natural.lean`: both architectures share these, and `AMD64` and `ARM64` have the proofs about their code |
| `Minlz/Search` | `packBits`: one proof for each of its three listings |
| `Minlz/Link.lean`, `LinkBits.lean`, `Bits.lean`, `Cpu.lean` | That the small model is a true picture of a CPU: what the two architectures share |
| `Minlz/AMD64`, `Minlz/ARM64` | The rest of that for each architecture, in `Sim.lean`, and the theorems about its functions |

The structure follows the proofs of [pierrec/lz4#353](https://github.com/pierrec/lz4/pull/353).
