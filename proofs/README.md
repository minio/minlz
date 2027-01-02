# Proofs of the block assembly

These are machine-checked proofs, in [Lean](https://lean-lang.org), that MinLZ's assembly does what the format needs of it, for
every input and not only those that a test or a fuzzer tries. They also prove that the format gives a block and a file only one reading. They are here so that the assembly can be made faster without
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
- **Go code that calls some of these**, by way of a model of it in Lean that [go2lean](https://github.com/lizthegrey/go2lean), of which `check.py` names the commit, writes. The contract of each function is in the
  comment that starts with `//lean:`. Each of these is proved, but for those marked `//lean:trusted`, which "What to trust" is about. `check.py` fails if one has no theorem.
  In the model, go2lean also writes a contract for each function that has none in Go. It says no more than that the function ends without a panic. Most of those have no theorem, and nothing here rests on one that has none.
  - The statements of `buildSearchTable` that make the table of a search without a prefix, and what they call: they give `packBits` what that assumes, and `load64` and `store8`, which do not check their index, stay inside
    their slices.
  - `dictPhraseDir`: a phrase book that it accepts is one that the assembly takes, as `Phrases` says, and has no entry 65535.
  - `newPhraseSlots` and the statements of `keyTab`: the table in which the encoders look for an entry has as many elements as they index.
  - `dictBBits`, and the statements of `insert`, `dictMaster`, `dictPrepare` and `dictBContent` that fill the hash tables of a dictionary for the assembly encoders: each entry of a hash table that a plain encoder gets for a dictionary is 0 or a position before the block, or in the content if it
    is the dictionary's own. Such a table has 2^8 to 2^16 entries.
  - The statements of `parseDict` that find the content and the offset for the first repeat: the content has at most 128 KB, and the offset is 1, or at most the length of the content.
  - `run`, `runChecked` and `runEnt`, which run the operations of a chunk of a SIMD block, and `head`, `split` and `advance`, which find positions in its streams: if the counts of the chunk are right, they give the
    loops what these assume of the streams, the literals and the room in `dst`, and Go never panics.
  - The statements of `ops`, which reads the chunks of a SIMD block: whatever the block says, the counts that it adds up are right when it calls `run` or `runEnt`. So a count that is too low can't make a loop write outside `dst`.
  - `parse`, `parseAsm`, `parseDict`, `parseDictB`, `parsePhrases`, `runAsm` and `runAsmB`, which call the encoders of SIMD blocks, and what adds to the streams between two calls: `reset`, `emitLiterals`, `emitCopyLits`, `emitRepeatLits`, `emitEntryLits`, `emitLong`, and what
    `endChunk` does to the counts. Each call gets streams, tables and a buffer for literals that are as the encoder assumes, and Go never panics. With a dictionary, that includes the statements of `dictRun` and `dictBRun` that choose and fill the tables, and with a phrase book, that its tables have as many elements as the encoder reads. This is about memory: that the operations which Go adds decode to the input is not proved.

**The format has one reading.** This is about the format itself and not about code: no block, and no file, can be read in two ways. So two decoders that follow the format give the same output for each file that both accept, if they have the same dictionary for an ID and the file's streams have their end chunks.
[SPEC.md](../SPEC.md) 4.6 lets a decoder accept a stream without one, and nothing is proved about such a file.

- `Block.unique`: a block has at most one output, for a given dictionary. `Body.unique` says the same of a block in a file, which has no indicator byte, and that it has one type.
- `File.unique`: a file has at most one output. That covers the chunks of its streams, the dictionaries that it stores, and streams one after the other.
- `decode_iff`: what the decoders of plain blocks are proved to find is that reading, and they find it whenever there is one.

A definition that allows too little, or somewhat too much, could also have one reading at most. That the definitions say what the format says rests on reading them next to its documents, and on comparing them with Go on blocks and files that were made for it. `check.py` doesn't run that comparison.

How well an encoder compresses is not proved: one that always gives up would satisfy the same statements.

## Where the proofs stop

These parts have no proof. A bug in one of them could have the effect in the last column. If output is wrong, a `Reader` returns `ErrCRC`, unless `ReaderIgnoreCRC` is set, but `Decode` has no checksum to compare.

| No proof of | What a bug there could do |
|---|---|
| the Go code that puts a block together or reads its parts, and the `Reader` and `Writer` | A valid block decodes to other data or gives an error, or an encoder writes a block that does. Most of this code has Go's bounds checks. The loads and stores in `unsafe_enabled.go` have none |
| the encoders in Go, such as those for `LevelSmallest` and `LevelUltra`, and the Go loops that decode SIMD blocks if the assembly can't | The same |
| that streams, tables and `dst` have memory of their own, for the Go code that has proofs | Counts that Go has checked are no longer right, and a loop for SIMD blocks reads or writes outside its buffers |
| which table a plain encoder gets, with or without a dictionary | The assembly reads outside its source, which can crash the program, or the block decodes to other data |
| the sizes that the assembly is given or relies on: the room in `dst` of a plain encoder and of functions like `emitCopy`, the lengths and counts for the Huffman functions, the size of the phrase tables of a plain encoder, and the 64 bytes that can be read after a dictionary's content | The assembly reads or writes outside its buffers, which can crash the program or change other memory |
| that the steps for a Huffman block are the right ones | A valid block decodes to other data. No step reads or writes outside the buffers |
| what the Huffman encoder's Go code does but for giving each region ranks that fit its bits: it chooses the lengths of the codes, lays out the block, and packs what is left after the last whole vectors | The block decodes to other data, or `Encode` panics |
| that the processor has the instructions that a function uses | The program stops with an illegal instruction |
| searching, but for the functions that make and pack its table | A search misses a match, or reports one that is not there |

The rest of this section says more about each, and what the theorems assume of the code around the assembly.

Four assembly functions have no proof. `check/unproved.txt` names them, and `check.py` fails if there is one that it does not name.
They are the older loops for NEON, `simdExecNEON` and those like it, and are left out on purpose. Only tests run them: Go code calls them if `simdBatchNEON` is false, and nothing but a
test sets it to false.

If a loop for SIMD blocks reports an error, nothing is said of what it leaves in `dst`, not even of a dictionary's content at the start of it. The decoders of plain blocks keep that. We found no Go code that uses either after an error.

No theorem says that a whole block, as Go code returns it, decodes to its input. What is proved of the encoders is about each call of the assembly: that the bytes or the values that it writes stand for the input, for a type of block, tables and sizes that Go code has to put into the block as they were.

That a file has one reading says nothing of whether the Go code finds it: `Reader` and `Writer` are not covered. The definitions in `Minlz/TCB/Format` take the checksums and XXH3 as functions that they know nothing of, and a dictionary
that a stream names by its ID as what the application has for that ID. Every stream has to have an end chunk there, as Go's `Reader` asks for, though [SPEC.md](../SPEC.md) lets a decoder accept a stream without one. A file of 0 bytes has no output there, as in `Reader`; SPEC.md doesn't say what such a file is. What is in an index or a search table is not covered, as a decoder skips those chunks, nor are
the sidecar of a stream with a dictionary, and streams of Snappy and S2.

Most of the Go code around the assembly is not covered, and of searching, only the functions that make and pack its table are. The Go code reads the header of a block, and writes what the SIMD encoders leave to it.
Before it runs the operations of a SIMD block without a dictionary it has to call the four counting functions in their order, on streams that do not change afterwards. `opsCopy.correct` proves the order, and `Counted.of`, in
`Minlz/Simd/Counted.lean`, that the loops then have the counts that they assume.

For Huffman blocks, Go code reads the lengths of the codes, finds the regions of the block, and writes the steps. That these steps are the right ones
for a block is not proved, nor that no step writes over a child that a merge still has to read (`Clear`): the output is only proved right if none does. Memory is safe in either case.
The encoder's Go code chooses the lengths of the codes and the layout, ranks and packs what is left after the last whole vectors, and calls the assembly with
what `fine` asks for in `Minlz/Huffman/Jobs.lean`. Of that, `buildCopy.correct` and `encodeCopy.correct` prove the largest part: no rank is too large for its number of bits. `buildCopy` is made from `Table.build`. If it
accepts the lengths, the regions are a tree whose leaves are the ranks, in order, and each symbol has one of these ranks or none. `encodeCopy` and `nodeCopy` are made from `Encoder.Encode` and `encWalk.node`, without what they write.
They start from such a tree, and prove that each region that is packed gets ranks that it has codes for. That `Encode` only runs with a table that `build` has accepted, we read: `valid` asks if `nsched` is 0, and `SetLengths` sets it to 0 first.

For a block with a dictionary, Go code fills the table of an encoder of plain blocks, or gives it tables of the dictionary. **Memory safety rests on it**: the assembly reads its source at each position that it
finds in a table, without checking it. The theorems assume these conditions. The functions in the last column that have a contract are proved to keep them, but not that the encoders are called with what these return: Go keeps the tables in a `sync.Pool`, and makes those of a dictionary once.

| Condition | Where Go sees to it |
|---|---|
| each entry of the table is 0 or a position before the start of the block | with setup A, and with setup B for a level that has no tables for it, proved of `prepareBytes` and `masterBytes`, which are made from `dictPrepare` and `dictMaster`. For the levels that have them, `dictBRun` clears the table, or makes a new one: proved of `dictBWords`, which is made from it, and used in the proof of `asmEncoder.parse`. The encoders of plain blocks call `dictBRun` too, and those calls we only read. The levels that use assembly have no other setup: `check.py` fails if anything but a test sets `dictSetup`, or if the text of `dictSetupFor`, which chooses, changes. `dictSetupF` keeps a table for the next block and also needs `restore` to be right, which is not proved. Only levels in Go have it. The encoders of plain blocks without a dictionary get a table that `encodeBlock` and the two like it clear, which we read too |
| the offset for the first repeat is at least 1 and at most the length of the content, or 1 without content | proved of `parseCopy`, which is made from `parseDict`. `ParseDict`, `NewDict` and `WithComment` all end in that, and nothing else in the package sets the offset: `check.py` looks for that. A caller can make an empty `Dict`, which has none, and what takes a `Dict` rejects one like that. That is not proved |
| the content and the block together are no longer than the encoder takes | the methods of `Dict` in `encode_asm.go` that call the encoders, and `dictBlockFits` |
| each entry of a table that the dictionary has is 0 or a position in the content | proved of `dictBTable`, which is made from `dictBContent` |
| the length of such a table is a power of two, at least 2, and both have the same | proved of `dictBBits` and `dictBTable`: at least 2^8 and at most 2^16. That both tables get the same bits is not |

The encoders of SIMD blocks with a dictionary's own tables assume the last two of these too. The encoders with a phrase book assume of it what `parseDictPhrases` makes: `Phrases`, in `Minlz/Phrases.lean`, which the decoders
assume too: `phrases.book` proves it of what `dictPhraseDir` accepts. The table in which they look for an entry can hold anything, as they compare the entry with the source. It must have as many elements as they index,
which `newPhraseSlots.correct` proves of `newPhraseSlots`, and `keyTabCopy.correct` of the table that `keyTab` makes the first time and returns from then on. That each caller asks for the bits that its encoder has is proved for the encoders of SIMD blocks. For those of plain blocks we read the calls. Those of SIMD blocks also assume that the phrase book has no entry 65535, which no token can name: `phrases.book` proves that too. All encoders of SIMD blocks assume that a call goes on behind the content, with no more literals stored than there
are bytes between the two, and that the buffer for literals has a byte for each byte of `src` behind the content. `asmEncoder.parse.correct` proves that of the Go code.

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
| all that pack | each rank is at least `base` and less than `base + 2^d` | proved of `buildCopy` and `encodeCopy`, which are made from `Table.build` and `Encoder.Encode` |
| `histAsm` | `n > 0`, and 65600 bytes of scratch | `histogramAVX512`, which returns before if there is nothing to count, and counts in Go code if the scratch buffer is shorter |
| `packAVX2Asm` | `dst` is not one of the first 12 addresses of memory | no operating system puts a buffer there |

`packBitsSSE2`, `packBitsAVX2` and `packBitsNEON` assume that each entry is 0 or 255, that the number of entries is a multiple of 256, or of 128 for NEON, and that `dst` has a bit for each. That is proved of the statements in `buildSearchTable`, in `search_index.go`, that call them, if the rest of that function has
done what the contract of `buildThroughBytes` asks for: the configuration is valid, and the two tables have the right lengths.

## What to trust

A proof is worth no more than the statement it proves. Lean checks everything else. `check/Statements.lean` has the statement of each theorem in full. It imports
no proofs, so that no notation, macro or instance in one can change how a statement reads, and Lean compiles it on its own. The exceptions are `Machine.lean`, `Tac.lean` and `Embed.lean`, which the listings of the encoders import for their short proofs. `check/Proved.lean` then has Lean's kernel take each theorem as a proof of its statement, and fails if one
states something else or rests on an axiom that it should not. The definitions that the statements speak of are in `Minlz/TCB`, and in the comments of the Go code that start with `//lean:`. `check/Trusted.lean` follows them from each theorem and
fails if it finds one of ours anywhere else, but for the listings, the notation that they are in, and `vcode`, which has their instructions: `check.py` compares those with the machine code. No check can tell if a definition says what it should, so these are the parts to read:

- What a block means: `Minlz/TCB/Block.lean`, which follows [SPEC.md](../SPEC.md) 2 to 2.5.2, `Minlz/TCB/Dict.lean`, which adds dictionaries to
  it and follows [SPEC_DICT.md](../SPEC_DICT.md) 2.1 and 2.5, and `Minlz/TCB/Simd.lean`, which
  follows [SPEC_SIMD.md](../SPEC_SIMD.md) 4.2 to 4.5. The operations of a SIMD block with a phrase book: `Minlz/TCB/SimdDict.lean`, which follows SPEC_DICT.md 2.4. What the counting functions count: `Minlz/TCB/Count.lean`, which has the tokens of a phrase book from SPEC_DICT.md 2.4. What the steps of a Huffman block mean: `Minlz/TCB/Huffman.lean`, which follows [SPEC_PIVCO.md](../SPEC_PIVCO.md) 3 and 5, and what its encoder has to leave: `Minlz/TCB/HuffmanEncode.lean`. What `histAsm` counts: `Minlz/TCB/Histogram.lean`. What the table of a search holds: `Minlz/TCB/SearchTable.lean`. What an encoder
  must give back: `Encodes`, in `Minlz/TCB/Encode.lean`, `BookEncodes`, in `Minlz/TCB/EncodePhrases.lean`, and `Call.Right`, in `Minlz/TCB/SimdEncode.lean` and, with a phrase book, in `Minlz/TCB/SimdEncodePhrases.lean`.
- What a block and a file can be read as: the six files of `Minlz/TCB/Format`, which only the theorems about the format need. They are written from the four documents of the format, and each part names its section. `read`, in `Minlz/Format/Read.lean`, is a program that reads a block, and `readFile`, in
  `ReadFile.lean`, one that reads a file. `read_iff` and `readFile_iff` prove that they find what the definitions allow and nothing else, if each table of a dictionary that comes from outside is one that a decoder can use. So the definitions can be compared with Go code by running these programs. These two theorems are not in `check/Statements.lean`, so `check.py` would not notice if they said less.
- What a function is given and promises, in the files of `Minlz/TCB` whose names end in `Abi.lean`, and in `Jobs.lean` and `Helpers.lean`: `Given` and `Did` for the plain decoders and encoders with a dictionary, `Pre` and `Done` for those without one and for the loops, encoders and counting functions of
  SIMD blocks, and `Given` and `Leaves` for the Huffman encoder, `packBits` and the six small functions. They assume that the buffers, the arguments and the stack do not overlap, and that the buffers lie where an
  operating system puts them, ending below 2^48. The decoder's `dst` is shorter than 4 GiB, and neither of its buffers starts in
  the first 20 bytes. With a dictionary, Go has checked that the repeat offset is at least 1, and `Phrases` says what `parseDictPhrases` makes of the phrase book:
  no entry is longer than 64 bytes, and 64 bytes can be read from the start of each. A content in a buffer of its own is apart from `dst` and the stack, and 64 bytes after it can
  be read: Go keeps `dictPad` bytes there. An encoder of plain blocks gets a `dst` at most 3 bytes shorter than what it encodes, which `check/pins.txt` covers the Go code for (see below), and an empty table, or with a dictionary one
  that `Given` in `Minlz/TCB/EncodeAbi.lean` describes. The SIMD
  loops that do not check the room may read 8 bytes past what they use of each stream, or 64 past the literals, and their output ends at least 64 bytes
  before the end of `dst`; `Sound` says what the Go code has checked before them, and that the numbers it checks are the ones that
  `Counts` describes is proved of `ops`. The loops that check it are given slices, may read up to the capacity of each, and assume that all of that is apart from `dst`: Go first
  cuts the capacity of a block to its length. They also assume that the record's counts are right if it says
  that all four streams are counted, and that Go has set the first byte of a block to 0 if its literals are differences. All loops for AVX-512 read 4 bytes of the repeat offset, and
  assume that it is less than 2^32: Go gives them an offset of the block, less than 2^25, or that of a dictionary, at most 128 KB. The older ones and those for blocks with a phrase book also get the length of the raw bits,
  which Go takes from the slice that it has checked. The loops for blocks with a phrase book are given the end of the output, or a number that is out of reach if Go has checked that all
  operations end at least 64 bytes before the end of `dst`. They assume that `dst` has at least 64 bytes, that Go has run the first operations itself, up to position 1, or 32 for `Flat`, and that it has
  checked each value of the streams and set the word for errors in `st` to 0. `simdExecEntNEON` and those like it also assume that `dst` does not begin in the first 96 bytes of memory. The loops
  that read a content where it is assume that it is not empty, that it would not begin below address 0 if it were before `dst`, or for arm64 below 96, and that the stack is below 2^48. The counting functions
  whose names end in `Stats` and the vector size get a whole number of vectors, at least one, and those for AVX-512 at least one byte; Go counts the rest. `Fit`
  says how full the streams of a SIMD encoder may be, and its table has only positions that it has passed.
- What the instructions do, on a processor that has them. Go has to see to that before it calls a function: no theorem says so, and the checks, in `internal/cpu` and `internal/pivco/kernel`, are only read (see `check/pins.txt` below). The models are those of x86-64 and arm64 in [pyca/verified-garbage](https://github.com/pyca/verified-garbage),
  which `check.py` fetches at the commit that it names. What it does not say is ours: that an operand relative to RIP is at the address of its variable (`Op.sym`, in `Minlz/TCB/AMD64/Op.lean`).
  `Avx512.lean` and `AMD64/Avx512.lean`, both in `Minlz`, have the AVX-512 instructions in words that suit the proofs. They need no trust: `VI.op_ok`, in `Minlz/AMD64/OwnMem.lean`, proves that Verified Garbage's do the same. Also ours are
  the rules for jumps (`VRun`, in `Minlz/TCB/Run.lean`). `cpu`, in each `Cpu.lean` of `Minlz/TCB`, puts them together. Their model of `TZCNT` is for a processor with BMI1. An older one runs it as `BSF`, which gives the same result for
  any number but 0, and the proofs show that the operand is never 0. What the two do to the flags differs, and no proof uses it.
- For the Go code, go2lean: that its model does what Go does. `check.py` fetches it at the commit that it names, and lists what Lean takes as given in `check/Statements.lean`, after the word `given`: the contracts of `load64` and
  `store8`, which are one line of Go each with `unsafe`, and of `packBits`. That one is proved in `Minlz/Go/Trusted.lean`, from the theorems about its assembly and `packBits.IsAsm`, in `Minlz/TCB/Go/Calls.lean`, which says that a call in Go is a run of that code.
  Nothing checks `IsAsm`. Each says nothing of a call that does not keep to the function's contract, because Go can panic then, or the assembly fault. The contracts of `simdCountTok` to `simdCountEsc`, `simdRunChunk`, `simdExec`, `simdExecFlat` and `simdEntAsm`, which choose or stand for an assembly function, are proved in the same way, in
  `CountCalls.lean`, `RunCalls.lean`, `ExecCalls.lean` and `EntCalls.lean` of `Minlz/Go/Simd`, and those of `callAsm` and `callAsmB`, which call the encoders of SIMD blocks, in `Minlz/Go/Enc/Calls.lean`. Trusted there are the `IsAsm` of each, and how Go keeps things in memory. For the loops that is in `Minlz/TCB/Go/Simd.lean`: `Rec` for a chunk, `Four` for `st` and `Shelf` for a phrase book. For the encoders it is in `Minlz/TCB/Go/SimdEncode.lean`: `Kept` for the streams, with `Slots`, `Shown` and `Tables` for the tables of phrases.
  These proofs are for streams, an output and a content of up to 2^40 bytes each, and up to 2^41 bytes of literals. What go2lean assumes has no such limits. On a processor without the instructions, `simdExec` and `simdExecFlat` run Go code instead, which
  is not covered. The other contracts that are marked `//lean:trusted` are not proved: we only read them next to the code. They are those of
  some Go code with bounds checks, whose contracts say what it returns: `simdTokStats` and the three like it, `simdExecExact` and `simdExecEnt`, of `uvarintOf`, `blockCopy` and `unmade`, which stand for `binary.Uvarint`, `dictSectionBlock` and what a `sync.Once` knows, and of `inGo` in `encode_asm_lean.go`, which stands for the parsers in Go. `classOf`, `classB`, `pooled` and `pooledB` in `contract_lean.go` stand for
  the size classes of a dictionary's tables, which `TestDictParserClasses` checks, and for the `sync.Pool` of each class, from which only a table of that class can come. `words` proves that the counts in these contracts are the positions
  that `Minlz/TCB/SimdDict.lean` has.
  In `internal/pivco/tree`, `gatherCopy`, `partCopy` and `packCopy` stand for the kernels of the Huffman encoder, with the Go code around the assembly.
  Where one of them says that an argument stays as it is, its model already has no write to it, so that part of the contract says nothing. Which bytes the assembly writes is in its own theorems.
  `opsCopy`, in `contract_lean.go`, has the statements of `ops` with the streams, the hash and the buffer for literals replaced: `check.py` makes it from `ops` by a list of substitutions, in `check/gocopy.py`, and fails if it differs. That these keep the
  meaning rests on four things: nothing writes to a stream after it is read, nor to the block or the dictionary while the chunks run, `dst` shares memory with none of them, and the hash only reads.
  **No proof would notice if a change to Go broke one of these.** In go2lean's model each slice is memory of its own, but in Go the streams of a chunk can all be parts of the block, one right behind the other. A write behind the end of one then changes the next, and the model does not
  show it. This can only be checked by reading, in every function that is copied, is called by one of those but not by its copy, is marked `//lean:trusted` or stands behind one that is, calls assembly, uses `unsafe`, a `simdDecoder`, a chunk, an encoder's streams, a dictionary's tables, content or phrase book, or a pool of tables for the assembly,
  gives an encoder of plain blocks or a decoder its `dst`, gives the Huffman coder's assembly its lengths and counts, or says which instructions the processor has, and in the variables and constants that these name.
  `check/pins.txt` has a hash of the text of each, and `check.py` fails if one changes or a new one appears. `check/pins.py` says what to look for before new hashes are written. The functions that these call in other packages than `internal/pivco/kernel` and `internal/cpu`, such as
  `pivco.Decoder.Decode`, have no hash. Nor have the parsers in Go, which `inGo` stands for, and what is called by a function that no copy calls, such as `parseDictTables`. Nor has a new function that gets one of these slices as an argument with a type and a name that `check/pins.py` doesn't look for, but its caller has one, which changes with the call.
  In the same way `insertBytes`, `size`, `masterBytes`, `prepareBytes` and `dictBTable` are made from `insert`, `alloc`, `dictMaster`, `dictPrepare` and `dictBContent` in `encode.go`. `parseCopy` and `sectionCopy` are made from `parseDict` in `dict.go`, and `keyTabCopy` from `keyTab`. `buildCopy` and the functions that it calls, in `internal/pivco/tree`, are made from `Table.build`, and `encodeCopy` and `nodeCopy` as above. The comments on `insertBytes`, `parseCopy` and `keyTabCopy`, and those at the start of the two files for Huffman blocks, say what was changed and why it means the same. The methods of `asmEncoder`, in `encode_asm_lean.go`, are made from those of `simdEncoder`, and the comment on that type says what they leave out.
  `buildThroughBytes` is not a function that runs: it has the same statements as a part of `buildSearchTable`, where a call would cost time, and `check.py` compares the two as text. The words in the contracts are in `contract_lean.go`. There is a model of the files that Linux builds for amd64 and one for arm64, and the proofs hold for both. What the tag `noasm` or another architecture has in their place is not covered.
- That the proved listing is the assembly: `check/`, which compares it with the machine code that Go links. Go puts code before `histAsm` and the plain encoders with a phrase book that has the runtime
  make the stack larger if the frame has no room. `check/` compares that too, but what the runtime does then is not proved. The theorems for amd64 do not say that BP is kept: Go saves it in a function with a frame, and
  `check/` fails if one without a frame uses it.

Not covered: the time that anything takes; Go's assembler for other versions of Go than the one that `check.py` ran with; and
faults in Lean or in the processor.

## Checking

    proofs/check/check.py

needs [elan](https://github.com/leanprover/elan) (or the Lean of `lean-toolchain`), Go, and GNU binutils for x86-64 and aarch64.
It fetches Verified Garbage's models and go2lean, generates the listings from the assembly and the model from the Go code, has Lean check the proofs twice, allowing only its
three standard axioms and the contracts named above, in every theorem and not only in those that the statements above name, and compares the listings with the
linked functions. The second time is `leanchecker`, which catches a proof that a compiler option let through. Run `check.py` once
before opening the proofs in an editor, and again after changing the assembly: the models and the listings are not in git. A change to Go code that has a contract changes the model, so the same holds for it.

On GitHub, four machines first build a part each, with `check.py build` and the name of the part, which also runs `leanchecker` on it. Then `check.py rest` does everything else with what they have built. It runs `leanchecker` again on a file that is not the one that a part checked.

## Changing the assembly

`check.py` generates the listings anew on each run, so they are about the assembly as it is now, and it fails when a change breaks a
proof. Repair the proof until Lean accepts it. The statements above must stay as they are, so a change that only makes the code
faster needs no review of its correctness beyond a passing `check.py`. A change to one of the files above does.

## Where things are

There is one small model of a machine, on which each function has one listing, and, but for the loops for SIMD blocks, one proof for
both architectures. What is specific to an architecture is only that its instructions do what the steps of that model say.

| Files | About |
|---|---|
| `Minlz/TCB` | What has to be trusted: what a block means, what an encoder must give back, what each function is given and promises, how a listing runs on a CPU, and in `TCB/Go` what a call of assembly in Go does. Only these files need a review when a proof changes |
| `Minlz/Syntax.lean`, `Rename.lean`, `Avx512.lean`, and `Vg.lean` in `Minlz/AMD64` and `Minlz/ARM64` | The notation of the listings, and which instructions of a CPU a line of one stands for. `check.py` compares those with the machine code |
| `Minlz/Machine.lean`, `Tac.lean`, `Loops.lean`, `Copied.lean` | The small model, and what the proofs about it share |
| `Minlz/Omega.lean`, `Quiet.lean` | What makes the proofs build faster and in less memory: `omega` with fewer facts to look at, and `each_goal`, which proves each case as a lemma of its own. Lean's kernel checks the proofs that they find as it does any other, and `check/Statements.lean` does not import them |
| `Minlz/Embed.lean` | Routines that avo writes out in many places: each is proved once, for all of its copies |
| `Minlz/Decode`, `Minlz/Encode` | Plain blocks. The five decoders come from one template and have one proof. avo gives two of them other registers, and `Decode/Roles.lean` says which. `Encode/Fast`, `Mid` and `Better` are the main loops of the three levels, each for all of its sizes, `MidBook` and `BetterBook` those that use a phrase book, and `Encode/Level.lean` is what they share |
| `Minlz/Simd` | The loops for SIMD blocks. Each architecture has its own proof, as the loops differ, and `Op.lean`, `Env.lean`, `Abi.lean`, for the check of the room `Run.lean` and `RunAbi.lean`, and for a phrase book or a dictionary, `Ent.lean`, `EntAbi.lean`, `Virt.lean` and `Cont.lean` are what they share. The last two are about a dictionary's content that is in a buffer of its own |
| `Minlz/Simd/AVX512` | The loops for AVX-512, which work out up to 64 operations at once and then copy. Their check of the room is that of the AVX2 loops, and so is its proof |
| `Minlz/Simd/Count` | The functions that count. AVX2, AVX-512 and NEON have their own loops. `Sums.lean` has the arithmetic on lanes that they share, and `Record.lean` and `Begin.lean` what those that take a chunk's record do |
| `Minlz/Simd/Encode` | The encoders of SIMD blocks: one proof for all levels and sizes and both architectures |
| `Minlz/Huffman` | The Huffman decoder and encoder. What the merges, splits and packed codes are is in `Merge.lean`, `Unpack.lean`, `Part.lean` and `Pack.lean`. The run over all steps of the decoder is in `Steps.lean`, and what its steps read and write in `Merging.lean`, `Vertical.lean` and `Natural.lean`: both architectures share these, and `AMD64` and `ARM64` have the proofs about their code |
| `Minlz/Format` | That a block and a file have one reading: `Block.lean` and `File.lean` end in these theorems. `Read.lean` and `ReadFile.lean` are programs that read a block and a file, and the other files prove that they find every reading, and `Only.lean` and `OnlyFile.lean` that they find nothing else |
| `Minlz/Search` | `packBits`: one proof for each of its three listings |
| `Minlz/Go` | The Go code: `Table.lean` for the table of a search, `Book.lean` for the phrase book, `Dict` for the tables of a dictionary, `Simd` for the chunks of SIMD blocks, `Enc` for the encoders of SIMD blocks, `Huffman` for the tree of a table of codes and the encoder's walk over it, and `Trusted.lean` for the contract of `packBits` |
| `Minlz/Link.lean`, `LinkBits.lean`, `Bits.lean`, `Cpu.lean` | That the small model is a true picture of a CPU: what the two architectures share |
| `Minlz/AMD64`, `Minlz/ARM64` | The rest of that for each architecture, in `Sim.lean`, and the theorems about its functions |

The structure follows the proofs of [pierrec/lz4#353](https://github.com/pierrec/lz4/pull/353).
